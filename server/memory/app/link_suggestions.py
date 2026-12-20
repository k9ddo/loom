"""The link and kind suggestions the suggestion pass made, read and decided in the
caller's read scope: the review list and its count (`memory.suggestions`, and the
worklist's `link_suggestion` kind), the pending suggestions naming some keys (the chain
read), and their acceptance or rejection (`memory.suggestion_decide`).

A suggestion names its ends by row id, at the revisions it was made from
(`memory_sha256`, `target_sha256`). It is shown only while the caller can read both ends
at those revisions, each served, or held for review where the caller sees the held row;
any other is counted in `hidden` and never named. An end's held state is its current
status. The list and its count leave out a suggestion whose stored `held` column is set
unless the caller sees every held row, so any other caller lists a kept row's
suggestions once that column is cleared.

A suggestion with a `high` end is listed with neither that end's excerpt nor the
suggestion's reason or quote, which copy or paraphrase its text.

A decision reads each id's ends by id in the caller's read scope before any other check,
so an id naming a row the caller cannot read answers `not_found` whatever its state. A
reject records the refusal, whatever the ends hold now; a fingerprint has no user axis, so
the pair is refused at its keys for every user of the namespace. An accept takes the hash
the reviewer read and both ends at the revisions the suggestion was made from, then writes
as the caller, one write per group: every kind, then the structural links, then the
evidence links, then the status of each hypothesis they touch. A decision that replaces
another retires it last, as `decision.record(supersedes=...)` does, and its link is written
only once the older decision has left. An edge already live is accepted as it stands,
never written again, since writing a live watched edge again settles its note. A link is
accepted only by a token that reads the whole namespace, since an edge has no user axis.
Every decided version blanks the reason and the quote.
A held row's suggestions follow it: dropped when it is rejected in review, listed to
every member once it is kept. A redaction drops the suggestions bound to the redacted
text and deletes every older version that still holds it.

The pass makes them. A coding capture that wrote or adopted rows writes a job naming their
ids (`enqueue_after_capture`), and the worker runs each job (`run_job`) as the writer who
captured it, under that writer's stored read scope: it reads the new rows by id, finds the
stored kind rows nearest each on the capture's line that every reader of every new row may
read, asks the suggestion model once, and stores what survives the validator and the
filters as pending. The model is pinned with its reasoning effort, since the recorded
precision holds for that model alone; with no key for it the pass is off.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from itertools import batched, chain, groupby
from typing import TYPE_CHECKING, Any, Final
from uuid import uuid4

from server.core import tenant_slots
from server.core.background import bounded_gather
from server.core.ch import get_client, own_write_reads
from server.core.cursors import decode_bound_key, encode_bound_key
from server.core.datetimes import as_aware_utc, naive_utc_now, to_naive_utc
from server.core.error_summary import error_summary
from server.core.errors import AuthInsufficientError, IdentityIncompleteError, ValidationError
from server.core.hashing import hash_text
from server.core.instances import every_live_replica_at
from server.core.naming import SENTINEL
from server.core.secrets_at_rest import open_sealed, seal
from server.embedding.documents import fit_inputs
from server.embedding.embedder import get_embedder
from server.identity.app.capture_switches import LINK_SUGGESTIONS
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import (
    ReadFilters,
    read_filters_bound,
    replayed_read_scope,
    row_in_read_scope,
    stored_read_scope,
)
from server.llm import customer, json_text
from server.llm.fake import FakeLLMClient
from server.memory.api.models_graph import MemoryLinkInput
from server.memory.api.models_suggestions import (
    MemorySuggestionDecideInput,
    MemorySuggestionsInput,
    MemorySuggestionsOutput,
    Suggestion,
    SuggestionDecided,
    SuggestionEdge,
)
from server.memory.app import (
    blacklist_guard,
    capture_review,
    decision_supersede,
    extraction_policy,
    kind_records,
    kind_status,
)
from server.memory.app.auto_resolution import Follow, follow_beside_response
from server.memory.app.drops import record_drop
from server.memory.app.extract.line_isolation import capture_line, in_line_rows
from server.memory.app.pipeline_state import WorkflowState
from server.memory.app.provenance import (
    capture_origin,
    deciding_actor,
    session_owner,
    writer_actor,
)
from server.memory.domain import chain_text, fact_scope, memory_stage, record_kinds, trust
from server.memory.domain import link_suggestions as domain
from server.memory.domain import provenance as _prov
from server.memory.domain.edge_relations import canonical_edge
from server.memory.domain.fact_scope import ServeLine
from server.memory.domain.link_suggestions import JobState
from server.memory.domain.memory_types import KIND_TYPES
from server.memory.domain.prompt_fence import new_nonce
from server.memory.domain.search_types import SearchHit
from server.memory.domain.sensitivity import value_reads_high
from server.memory.domain.temporal_sql import PROPOSED_STATUS, SERVED_STATUSES, SUPERSEDED_STATUS
from server.memory.domain.worklist import LINK_SUGGESTION, Caller, Entry
from server.memory.domain.workstream import WORK_TAG_PREFIX, workstream_of
from server.memory.store import link_suggestions as store
from server.memory.store import operator_edges, reads, refusals
from server.memory.store.link_suggestions import Job
from server.memory.store.rows import Identity, MemoryRow
from server.observability import degradations, metrics
from server.observability.genai import llm_stage
from server.settings import settings

if TYPE_CHECKING:
    from server.llm.client import LLMClient, LLMResult

log = logging.getLogger(__name__)

# A cursor's position is sealed: the last suggestion a page examined may be one the caller
# cannot read, and its fingerprint hashes that suggestion's keys.
_POSITION = "suggestions.cursor"


@dataclass(frozen=True, slots=True)
class _Shown:
    """A stored suggestion the caller may be shown, with its ends as read."""

    row: Mapping[str, Any]
    memory: MemoryRow
    target: MemoryRow | None


async def heads_in_scope(
    org: str, namespace: str, ids: Iterable[str], scope: ReadFilters, *, strong: bool = False
) -> dict[str, MemoryRow]:
    """The live head of each of `ids` inside `scope`, by id. A suggestion names its ends by
    id, so another identity's row at the same key never answers for one. A deleted row, a
    row no longer the head of its key and a row outside `scope` are absent."""
    heads = await reads.heads_by_ids(org, namespace, sorted(set(ids)), strong=strong)
    return {
        mid: head
        for mid, head in heads.items()
        if row_in_read_scope(scope, head.user_id, head.session_id)
    }


def _me() -> str | None:
    """The caller as a suggestion's owners name them: the person behind the credential.
    None on a server without sign-in, where every row is the one user's."""
    return session_owner() if settings.auth_actually_required() else None


def _seen(row: MemoryRow | None, held_seen: str | None) -> MemoryRow | None:
    """`row`, unless it is held for a review the caller does not see
    (`capture_review.visible_to`: None sees every held row)."""
    if row is None or (
        row.status == PROPOSED_STATUS and held_seen is not None and row.actor != held_seen
    ):
        return None
    return row


def _bound(row: MemoryRow, sha: str) -> bool:
    """Whether an end still holds the revision its suggestion was made from, served or
    held for review."""
    return row.content_sha256 == sha and (
        row.status in SERVED_STATUSES or row.status == PROPOSED_STATUS
    )


def _target_bound(r: Mapping[str, Any], memory: MemoryRow, target: MemoryRow) -> bool:
    """Whether a link's target still binds its suggestion: as `_bound`, or, for
    `supersedes`, the older decision already superseded behind this suggestion's new
    decision at the bound revision. An accept that failed after the retirement leaves it
    so, and the same accept sent again closes the record and writes the edge."""
    if r["relation"] == domain.SUPERSEDES and target.status == SUPERSEDED_STATUS:
        return (
            target.superseded_by == memory.memory_id and target.content_sha256 == r["target_sha256"]
        )
    return _bound(target, r["target_sha256"])


def _end_ids(rows: Iterable[Mapping[str, Any]]) -> list[str]:
    return [mid for r in rows for mid in (r["memory_id"], r["target_memory_id"]) if mid]


def _visible(
    rows: Sequence[Mapping[str, Any]],
    ends: Mapping[str, MemoryRow],
    held_seen: str | None,
    limit: int | None = None,
) -> tuple[list[_Shown], int]:
    """The rows whose ends may be shown, in order, up to `limit`, and how many rows were
    examined to find them: each end read, at the revision the suggestion was made from,
    and served, or held for review where the caller sees the held row."""
    shown: list[_Shown] = []
    examined = 0
    for r in rows:
        if limit is not None and len(shown) == limit:
            break
        examined += 1
        memory = _seen(ends.get(r["memory_id"]), held_seen)
        target = _seen(ends.get(r["target_memory_id"]), held_seen) if r["type"] == "link" else None
        if (
            memory is not None
            and _bound(memory, r["memory_sha256"])
            and (r["type"] == "kind" or (target is not None and _target_bound(r, memory, target)))
        ):
            shown.append(_Shown(r, memory, target))
    return shown, examined


def _direction(r: Mapping[str, Any]) -> domain.Direction | None:
    """Which way a link runs from the row it is listed under; None for a kind suggestion."""
    if r["type"] == "kind":
        return None
    return "out" if r["memory_key"] == r["from_key"] else "in"


def _required_kinds(r: Mapping[str, Any]) -> list[tuple[str, str]]:
    """The kind each bound row of an evidence link must hold, by row id: the hypothesis it
    settles, and the experiment of `tests`. Empty for a kind suggestion or a structural
    link. By id, since another identity's row at the same key holds its own kind."""
    from_kind, to_kind = domain.EVIDENCE_KINDS.get(r["relation"], ("", ""))
    ends = (r["memory_id"], r["target_memory_id"])
    if _direction(r) == "in":
        ends = ends[::-1]
    return [(end, kind) for end, kind in zip(ends, (from_kind, to_kind), strict=True) if kind]


def _lacking_kinds(s: _Shown) -> list[tuple[MemoryRow, str]]:
    """The bound rows of an evidence link that do not hold the kind its relation joins,
    each with that kind; none for a kind suggestion or a structural link."""
    rows = {end.memory_id: end for end in (s.memory, s.target) if end is not None}
    return [
        (rows[mid], kind) for mid, kind in _required_kinds(s.row) if rows[mid].memory_type != kind
    ]


def _said_by(r: Mapping[str, Any], me: str | None) -> tuple[str, bool]:
    """Who said the rows a suggestion rests on, and whether it was the caller: the caller
    when the caller's session captured them, else, of the capture writers it keeps, the
    one who asked for it least recently; nobody when the assistant alone said them."""
    owners = list(r["owners"])
    if r["said_by"] == "assistant" or not owners:
        return "", False
    if me is not None and me in owners:
        return trust.subject_of(me), True
    return trust.subject_of(owners[0]), False


def _suggestion(s: _Shown, me: str | None, kind_rows: Sequence[Mapping[str, Any]]) -> Suggestion:
    r, memory, target = s.row, s.memory, s.target
    said_by_person, said_by_you = _said_by(r, me)
    # An end labelled `high` after the suggestion was made keeps its revision, so the
    # stored quote and reason may hold its words.
    high = memory.sensitivity == "high" or (target is not None and target.sensitivity == "high")
    state = record_kinds.state_of(target.memory_type, target.tags) if target is not None else None
    return Suggestion(
        id=r["id"],
        content_sha256=domain.content_sha256(r),
        type=r["type"],
        memory_key=r["memory_key"],
        memory_excerpt="" if memory.sensitivity == "high" else domain.excerpt(memory.value),
        suggested_kind=r["suggested_kind"],
        suggested_status=r["suggested_status"],
        relation=r["relation"],
        direction=_direction(r),
        target_key=r["target_key"],
        target_excerpt=""
        if target is None or target.sensitivity == "high"
        else domain.excerpt(target.value),
        target_kind=state.kind if state else "",
        target_status=state.status if state else "",
        target_set_aside=state.set_aside.reason if state and state.set_aside else "",
        reason="" if high else r["reason"],
        quote="" if high else r["quote"],
        said_by=r["said_by"],
        said_by_person=said_by_person,
        said_by_you=said_by_you,
        workstream=r["workstream"],
        held=memory.status == PROPOSED_STATUS,
        # A pending kind suggestion on the very row and revision the link needs a kind on.
        needs_kind=[
            k["id"]
            for end, kind in _lacking_kinds(s)
            for k in kind_rows
            if k["type"] == "kind"
            and k["suggested_kind"] == kind
            and k["memory_id"] == end.memory_id
            and k["memory_sha256"] == end.content_sha256
        ],
        suggested_at=as_aware_utc(r["suggested_at"]),
        expires_at=as_aware_utc(r["expires_at"]),
    )


def _cursor_scope(org: str, namespace: str, scope: ReadFilters) -> tuple[str, ...]:
    """What a cursor of this list is bound to: the op, the namespace and the caller's read
    scope. A cursor sent with other filters reads on from the same point under them."""
    return (
        "memory.suggestions",
        org,
        namespace,
        scope.scope,
        scope.user_id or "",
        scope.session_id or "",
    )


def _cursor(bound: tuple[str, ...], row: Mapping[str, Any]) -> str:
    """The cursor that reads on after `row`: its `suggested_at` and fingerprint, sealed."""
    at = as_aware_utc(row["suggested_at"]).isoformat()
    return encode_bound_key(bound, seal(_POSITION, json.dumps([at, hash_text(row["fingerprint"])])))


def _after(cursor: str, bound: tuple[str, ...]) -> tuple[datetime, str] | None:
    """The position (`suggested_at`, fingerprint) a cursor of this list names. The cursor
    MAC and the seal are both keyed by the root secret, so a position that opens is one
    `_cursor` wrote."""
    if not cursor:
        return None
    try:
        position = open_sealed(_POSITION, decode_bound_key(cursor, bound))
    except ValidationError:
        position = None
    if position is None:
        raise ValidationError(
            "cursor is not one memory.suggestions answered for this request; read the first "
            "page without it",
            reason="bad_cursor",
        )
    at, fingerprint = json.loads(position)
    return to_naive_utc(datetime.fromisoformat(at)), fingerprint


async def _listed(
    org: str, namespace: str, shown: Sequence[_Shown], me: str | None, now: datetime
) -> list[Suggestion]:
    """`shown` as the answer lists them, with `needs_kind` filled from one read of the kind
    suggestions on the ends that lack a kind, whichever keys the caller asked for. No
    statement when no end lacks one."""
    lacking = sorted({end.memory_key for s in shown for end, _ in _lacking_kinds(s)})
    kind_rows = await store.pending_for_keys(org, namespace, lacking, now=now, kinds_only=True)
    return [_suggestion(s, me, kind_rows) for s in shown]


async def _readable_keys(
    org: str, namespace: str, keys: list[str], scope: ReadFilters
) -> list[str]:
    """Those of `keys` that hold a row inside `scope`."""
    anyone = Identity(org=org, namespace=namespace, agent="*", user_id="*", session_id="*")
    return sorted({r.memory_key for r in await reads.get_many_by_keys(anyone, keys, scope=scope)})


async def _scan(
    org: str,
    namespace: str,
    filters: Mapping[str, Any],
    scope: ReadFilters,
    after: tuple[datetime, str] | None = None,
) -> tuple[int, list[dict[str, Any]], dict[str, MemoryRow]]:
    """The whole count of the pending suggestions `filters` keep, at most `LIST_SCAN` of
    them newest first after the cursor position `after`, and their ends as read in
    `scope`, by id."""
    rows = await store.pending_page(org, namespace, **filters, after=after, scan=domain.LIST_SCAN)
    total, ends = await asyncio.gather(
        store.pending_count(org, namespace, **filters),
        heads_in_scope(org, namespace, _end_ids(rows), scope),
    )
    return total, rows, ends


async def list_page(
    org: str, namespace: str, input: MemorySuggestionsInput
) -> MemorySuggestionsOutput:
    """One page of the pending suggestions the filters match, newest first, with their
    whole count; or the count alone. The page scans at most `LIST_SCAN` stored
    suggestions, and its cursor reads on after the last one it examined, so a caller who
    cannot read most ends still moves through the list. Every answer says why the pass
    makes no new suggestions, if it makes none (`paused_reason`)."""
    now = naive_utc_now()
    scope = request_scope()
    me = _me()
    held_seen = await capture_review.visible_to(org, namespace)
    keys: list[str] = []
    if input.memory_keys:
        # A key the caller cannot read counts nothing, as a missing one does.
        keys = await _readable_keys(org, namespace, sorted(set(input.memory_keys)), scope)
        if not keys:
            return MemorySuggestionsOutput(paused_reason=await paused_reason(org, namespace))
    filters: dict[str, Any] = {
        "now": now,
        "owner": me if input.mine else None,
        "since": to_naive_utc(input.since),
        "keys": keys,
        "workstream": input.workstream,
        # A held row's suggestions are read only for who sees every held row.
        "include_held": held_seen is None,
    }
    if input.count_only:
        total, paused = await asyncio.gather(
            store.pending_count(org, namespace, **filters), paused_reason(org, namespace)
        )
        return MemorySuggestionsOutput(total=total, paused_reason=paused)
    bound = _cursor_scope(org, namespace, scope)
    after = _after(input.cursor, bound)
    (total, rows, ends), paused = await asyncio.gather(
        _scan(org, namespace, filters, scope, after), paused_reason(org, namespace)
    )
    shown, examined = _visible(rows, ends, held_seen, input.limit)
    more = examined < len(rows) or len(rows) == domain.LIST_SCAN
    last = rows[examined - 1] if more else None
    return MemorySuggestionsOutput(
        suggestions=await _listed(org, namespace, shown, me, now),
        total=total,
        next_cursor="" if last is None else _cursor(bound, last),
        hidden=examined - len(shown),
        paused_reason=paused,
    )


async def pending_for_keys(org: str, namespace: str, keys: Sequence[str]) -> list[Suggestion]:
    """The live pending suggestions naming one of `keys` at either end that the caller may
    be shown, newest first, as the store's key read answers them. Any other is left out
    uncounted: the chain read counts the rows the caller cannot read itself."""
    now = naive_utc_now()
    rows = await store.pending_for_keys(org, namespace, keys, now=now)
    if not rows:
        return []
    held_seen = await capture_review.visible_to(org, namespace)
    ends = await heads_in_scope(org, namespace, _end_ids(rows), request_scope())
    return await _listed(org, namespace, _visible(rows, ends, held_seen)[0], _me(), now)


def _label(r: Mapping[str, Any]) -> str:
    """A suggestion as a worklist entry names it, with no text of either row: the kind
    with its status, or the link's relation words and the key at its other end."""
    if r["type"] == "kind":
        status = f" ({r['suggested_status']})" if r["suggested_status"] else ""
        return f"{r['suggested_kind']}{status}"
    words, other = chain_text.relation_words(r["relation"]), r["target_key"]
    return f"{words} {other}" if _direction(r) == "out" else f"{other} {words} this"


async def waiting_for_worklist(
    org: str, namespace: str, limit: int, caller: Caller
) -> tuple[int, bool, list[Entry]]:
    """The `link_suggestion` kind of `namespace.worklist`: the pending suggestions as
    `memory.suggestions` counts them, and the first `limit` the caller may be shown, in its
    order. An entry names the suggestion's id, the key it is listed under and a label, from
    the stored suggestion alone: it holds no text of either row, nor the reason or the
    quote. The worklist refuses a token narrowed below the namespace, so the page reads
    the whole namespace."""
    held_seen = await capture_review.visible_to(org, namespace)
    # As `memory.suggestions` reads with no filter.
    filters: dict[str, Any] = {"now": naive_utc_now(), "include_held": held_seen is None}
    if limit == 0:
        return await store.pending_count(org, namespace, **filters), False, []
    total, rows, ends = await _scan(org, namespace, filters, request_scope())
    entries = [
        Entry(
            kind=LINK_SUGGESTION,
            target_kind="memory",
            target_key=s.row["memory_key"],
            agent=SENTINEL,
            # The id `memory.suggestion_decide` takes.
            ref=s.row["id"],
            revision=None,
            state="pending",
            label=_label(s.row),
            waiting_since=s.row["suggested_at"],
        )
        for s in _visible(rows, ends, held_seen, limit)[0]
    ]
    return total, False, entries


def _counted(versions: Iterable[Mapping[str, Any]]) -> None:
    """Count the suggestion versions written, by their state, type and relation: a `stale`
    version counts as dropped."""
    counts = Counter(
        ("dropped" if v["state"] == "stale" else v["state"], v["type"], v["relation"])
        for v in versions
    )
    for (event, type_, relation), n in counts.items():
        metrics.record_link_suggestions(event, type=type_, relation=relation, n=n)


@dataclass
class _Call:
    """One decision: who decides, and the answers and suggestion versions it makes."""

    org: str
    namespace: str
    input: MemorySuggestionDecideInput
    now: datetime
    decider: str
    out: dict[str, SuggestionDecided] = field(default_factory=dict)
    versions: list[dict[str, Any]] = field(default_factory=list)

    def undecided(self, r: Mapping[str, Any], code: str) -> None:
        """Answer that `r` is left as it is, for `code`; nothing is written."""
        self.out[r["id"]] = SuggestionDecided(
            id=r["id"], decided=False, state=str(r["state"]), code=code
        )

    def stale(self, r: Mapping[str, Any]) -> None:
        """Write `r` stale, since a row it names changed, and answer `row_changed`."""
        code = "row_changed"
        self.versions.append(
            store.suggestion_version(
                r, state="stale", now=self.now, decided_at=self.now, decision_code=code
            )
        )
        self.out[r["id"]] = SuggestionDecided(id=r["id"], decided=False, state="stale", code=code)

    def decided(
        self, r: Mapping[str, Any], state: domain.SuggestionState, answer: SuggestionDecided
    ) -> None:
        """Record `r` decided: its version in `state`, naming the decider and the note. A
        decision that names no decider keeps no note, which the user erasure could not
        reach."""
        self.versions.append(
            store.suggestion_version(
                r,
                state=state,
                now=self.now,
                decided_by=self.decider,
                decided_at=self.now,
                decision_note=self.input.note if self.decider else "",
            )
        )
        self.out[r["id"]] = answer


def _picked(
    ids: Sequence[str], stored: Sequence[Mapping[str, Any]], approved: Mapping[str, str]
) -> dict[str, Mapping[str, Any] | None]:
    """The stored suggestion each id names: of two whose fingerprints share the id, the
    one the reviewer's hash names, else the first."""
    by_id: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for r in stored:
        by_id[r["id"]].append(r)
    return {
        sid: next(
            (r for r in by_id[sid] if domain.content_sha256(r) == approved.get(sid)),
            by_id[sid][0] if by_id[sid] else None,
        )
        for sid in ids
    }


def _code(
    r: Mapping[str, Any],
    memory: MemoryRow | None,
    target: MemoryRow | None,
    input: MemorySuggestionDecideInput,
    now: datetime,
    scope: ReadFilters,
) -> str:
    """Why a found suggestion is left as it is, in the codes' order; "" when a reject
    records it or an accept goes on to write it. Every code but `not_found` tells the id
    exists, so the ends are checked first; then the state and the expiry, before the hash,
    which every decided version changes by blanking the text."""
    if memory is None or (r["type"] == "link" and target is None):
        return "not_found"
    if r["state"] != "pending":
        return "not_pending"
    if r["expires_at"] <= now:
        return "expired"
    sha = input.approved_sha256.get(r["id"])
    if input.decision == "reject":
        # A reject refuses the pair, which the fingerprint holds whatever the text. The
        # fingerprint has no user axis either, so a narrowed token's reject refuses the pair
        # at its keys for every user of the namespace: it only stops a suggestion, while an
        # accepted edge is served to every reader of its keys.
        return "changed" if sha is not None and sha != domain.content_sha256(r) else ""
    if sha != domain.content_sha256(r):
        return "changed"
    if not _bound(memory, r["memory_sha256"]) or (
        target is not None and not _target_bound(r, memory, target)
    ):
        return "row_changed"
    if PROPOSED_STATUS in (memory.status, target.status if target else ""):
        return "row_held"
    # An edge has no user axis: it reaches every identity's rows at its keys.
    if r["type"] == "link" and scope.narrowed:
        return "not_permitted"
    if r["type"] == "kind" and not kind_records.may_write(
        memory.user_id, scope=scope, declared_user=input.user_id
    ):
        return "not_permitted"
    return ""


# A suggestion an accept writes, with its row and, for a link, its target.
type _Queued = tuple[Mapping[str, Any], MemoryRow, MemoryRow | None]


async def decide(
    org: str, namespace: str, input: MemorySuggestionDecideInput
) -> list[SuggestionDecided]:
    """Accept or reject each suggestion `input.ids` names, one answer per distinct id in the
    order first sent. The writes are a fixed number whatever the ids, plus one
    `decision_supersede.supersede_keys` call per new decision an accepted `supersedes` link
    names, at most `SUPERSEDE_CALLS`. A reject records the refusal first, so a failed
    version insert leaves the id pending and the pair refused."""
    now, scope = naive_utc_now(), request_scope()
    call = _Call(org, namespace, input, now, decider=deciding_actor())
    held_seen = await capture_review.visible_to(org, namespace)
    ids = list(dict.fromkeys(input.ids))
    # Read sequentially, as every read that decides a write: a retry must see its own
    # earlier decision.
    with own_write_reads():
        picked = _picked(ids, await store.by_ids(org, namespace, ids), input.approved_sha256)
    found = [r for r in picked.values() if r is not None]
    ends = await heads_in_scope(org, namespace, _end_ids(found), scope, strong=True)
    refusals: list[dict[str, Any]] = []
    queue: list[_Queued] = []
    for sid in ids:
        r = picked[sid]
        if r is None:
            call.out[sid] = SuggestionDecided(id=sid, decided=False, code="not_found")
            continue
        memory = _seen(ends.get(r["memory_id"]), held_seen)
        target = _seen(ends.get(r["target_memory_id"]), held_seen) if r["type"] == "link" else None
        code = _code(r, memory, target, input, now, scope)
        if code == "not_found":
            call.out[sid] = SuggestionDecided(id=sid, decided=False, code=code)
        elif code == "row_changed":
            call.stale(r)
        elif code:
            if code == "expired":
                metrics.record_link_suggestions("expired", type=r["type"], relation=r["relation"])
            call.undecided(r, code)
        elif input.decision == "reject":
            call.decided(r, "rejected", SuggestionDecided(id=sid, decided=True, state="rejected"))
            refusals.append(store.rejection_row(r, now=now))
        else:
            assert memory is not None  # `_code` answers not_found without it
            queue.append((r, memory, target))
    if queue:
        await _accept(call, queue, scope)
    await store.put_rejections(refusals)
    await store.put_suggestions(call.versions)
    _counted(call.versions)
    return [call.out[sid] for sid in ids]


def _type_and_relation(q: _Queued) -> tuple[str, str]:
    """A queued suggestion's type and relation, which `domain.accept_group` takes."""
    return q[0]["type"], q[0]["relation"]


@dataclass
class _Accepted:
    """What an accept stands on as its groups write: the kind each bound row holds by id,
    stored then as adopted, each id's answer once its effect stands, and the ids whose
    answer waits on each hypothesis key's status."""

    kind_at: dict[str, str]
    done: dict[str, SuggestionDecided] = field(default_factory=dict)
    recheck: defaultdict[str, list[str]] = field(default_factory=lambda: defaultdict(list))


async def _accept(
    call: _Call,
    queue: Sequence[_Queued],
    scope: ReadFilters,
) -> None:
    """Write the accepted suggestions as the caller, one write per group in
    `domain.accept_group` order (the kinds, the structural links, the evidence links, then
    the decisions replacing others, whose links follow their retirements), then the status
    of every hypothesis they touch. A group whose write fails answers `write_failed` for its
    own ids, and the others stand. The rule `memory.link` and `experiment.record` keep holds
    here too, while the kinds gate is open: a planned experiment neither supports nor
    refutes."""
    writer = writer_actor()
    edges = {r["id"]: _edge(r) for r, _, _ in queue if r["type"] == "link"}
    with own_write_reads():
        live = {
            (e["from_key"], e["to_key"], e["relation"])
            for e in await operator_edges.live_between(
                call.org, call.namespace, list(edges.values())
            )
        }
    acc = _Accepted(
        kind_at={end.memory_id: end.memory_type for _, m, t in queue for end in (m, t) if end}
    )
    gate = (
        any(r["type"] == "kind" or r["relation"] in domain.EVIDENCE for r, _, _ in queue)
        and await kind_records.kinds_open()
    )
    kinds = [(r, m) for r, m, _ in queue if r["type"] == "kind"]
    if gate:
        kinds = await _not_planned_over_outcomes(call, kinds)
    if kinds:
        await _adopt(call, kinds, acc, writer)
    planned = await _planned_sources(call, edges.values(), scope) if gate else set()
    links = [q for q in queue if q[0]["type"] == "link"]
    for group_no, group in groupby(
        domain.order_for_accept(links, _type_and_relation),
        key=lambda q: domain.accept_group(*_type_and_relation(q)),
    ):
        if group_no == domain.accept_group("link", domain.SUPERSEDES):
            await _supersede(call, list(group), edges, live, acc)
        else:
            await _link(call, [r for r, _, _ in group], edges, live, planned, acc)
    rows = {r["id"]: r for r, _, _ in queue}
    if acc.recheck and gate:
        await _recompute(call, acc, rows, writer)
    for sid, answer in acc.done.items():
        call.decided(rows[sid], "accepted", answer)


async def _adopt(
    call: _Call, kinds: list[tuple[Mapping[str, Any], MemoryRow]], acc: _Accepted, writer: str
) -> None:
    """Set the accepted kinds in one write. A row that took another kind or text answers
    `row_changed`; a failed write answers `write_failed` and the links still write."""
    try:
        got = await kind_records.adopt_kinds(
            call.org,
            call.namespace,
            [(m, r["suggested_kind"], r["suggested_status"]) for r, m in kinds],
            actor=writer,
        )
    except Exception as e:  # noqa: BLE001 — the links of this call still write
        log.warning(
            "suggested kinds not adopted in %s/%s: %s", call.org, call.namespace, error_summary(e)
        )
        degradations.partial("memory.suggestion_decide", "kinds_not_adopted", type(e).__name__)
        for r, _ in kinds:
            call.undecided(r, "write_failed")
        return
    for r, m in kinds:
        adopted = got.get(str(m.memory_id))
        if adopted is None or adopted.kind != r["suggested_kind"]:
            call.stale(r)
            continue
        acc.kind_at[m.memory_id] = adopted.kind
        acc.done[r["id"]] = SuggestionDecided(
            id=r["id"], decided=True, state="accepted", recorded_kind=adopted.kind
        )
        if adopted.kind == "hypothesis":
            acc.recheck[m.memory_key].append(r["id"])


async def _link(
    call: _Call,
    group: Sequence[Mapping[str, Any]],
    edges: Mapping[str, tuple[str, str, str]],
    live: set[tuple[str, str, str]],
    planned: set[str],
    acc: _Accepted,
) -> None:
    """Write one group's accepted links in one insert, as `memory.link` writes an edge with
    no live row. A link whose bound row lacks its kind answers `needs_kind`, and an outcome link
    from a planned experiment `planned_has_outcome`. A live edge is accepted as it stands:
    writing it again would settle its note."""
    from server.memory.app.ops import edge_author, edge_row, link_edge

    batch: list[Mapping[str, Any]] = []
    for r in group:
        from_key, _, relation = edges[r["id"]]
        if any(acc.kind_at.get(mid) != kind for mid, kind in _required_kinds(r)):
            call.undecided(r, "needs_kind")
        elif relation in record_kinds.OUTCOME_RELATIONS and from_key in planned:
            call.undecided(r, "planned_has_outcome")
        else:
            batch.append(r)
    if new := [r for r in batch if edges[r["id"]] not in live]:
        author = edge_author()
        try:
            await link_edge(
                *(
                    edge_row(_link_input(call, r, edges[r["id"]]), *edges[r["id"]], author)
                    for r in new
                )
            )
        except Exception as e:  # noqa: BLE001 — one group's write must not undo the others
            log.warning(
                "suggested links not written in %s/%s: %s",
                call.org,
                call.namespace,
                error_summary(e),
            )
            degradations.partial("memory.suggestion_decide", "links_not_written", type(e).__name__)
            for r in new:
                call.undecided(r, "write_failed")
            failed = {r["id"] for r in new}
            batch = [r for r in batch if r["id"] not in failed]
    for r in batch:
        from_key, to_key, relation = edges[r["id"]]
        acc.done[r["id"]] = SuggestionDecided(
            id=r["id"],
            decided=True,
            state="accepted",
            edge=SuggestionEdge(from_key=from_key, to_key=to_key, relation=relation),
        )
        if relation in domain.EVIDENCE:
            acc.recheck[to_key].append(r["id"])


# At most this many new decisions retire older ones in one call: each costs one
# `supersede_keys` call of about 25 sequential statements, which memory.suggestion_decide's
# budget prices. The links of any further new decision answer `write_failed` and are taken
# when sent again.
SUPERSEDE_CALLS: Final = 2  # not a setting: the op's budget prices it


async def _supersede(
    call: _Call,
    group: Sequence[_Queued],
    edges: Mapping[str, tuple[str, str, str]],
    live: set[tuple[str, str, str]],
    acc: _Accepted,
) -> None:
    """Retire the older decisions the accepted `supersedes` links name behind each new
    decision, as `decision.record(supersedes=...)` retires them, then write the links of
    the decisions retired: an edge alone would leave the older one served as current. A
    new decision no longer decided, or an older one no longer a decision, answers
    `row_changed`, and the links of a new decision past the first `SUPERSEDE_CALLS`
    `write_failed`."""
    # Each new decision, with the older decisions its accepted links name and those links.
    by_new: dict[str, tuple[MemoryRow, list[tuple[MemoryRow, Mapping[str, Any]]]]] = {}
    for r, new, old in group:
        assert old is not None  # `_code` answers not_found without it
        decided = new.memory_type == "decision" and memory_stage.row_stage(new) == "decided"
        if decided and old.memory_type == "decision":
            by_new.setdefault(new.memory_id, (new, []))[1].append((old, r))
        else:
            call.stale(r)
    retired: list[Mapping[str, Any]] = []
    for i, (new, olds) in enumerate(by_new.values()):
        if i < SUPERSEDE_CALLS:
            retired += await _retire_behind(call, new, olds)
        else:
            for _, r in olds:
                call.undecided(r, "write_failed")
    if retired:
        await _link(call, retired, edges, live, set(), acc)


async def _retire_behind(
    call: _Call, new: MemoryRow, olds: Sequence[tuple[MemoryRow, Mapping[str, Any]]]
) -> list[Mapping[str, Any]]:
    """The suggestions of `olds` (each older decision with its suggestion) whose decision
    retired behind the decision `new`, in one `supersede_keys` call as `new`'s writer. The
    acceptor read both decisions and chose (`chosen`): only the older decisions the cards
    showed retire, whatever their standing. One left live answers `not_permitted` (another
    person's or session's, pinned or locked, or its key holds another live decision) or
    `not_found` (none the caller can read), and a failed call `write_failed` for every
    one."""
    follows: list[Follow] = []
    try:
        res = await decision_supersede.supersede_keys(
            decision_supersede.Supersession(
                org=call.org,
                namespace=call.namespace,
                agent=new.agent,
                user_id=new.user_id,
                session_id=new.session_id,
                supersedes=[old.memory_key for old, _ in olds],
            ),
            new_key=new.memory_key,
            new_row=new.model_dump(),
            follows=follows,
            chosen={old.memory_id for old, _ in olds},
        )
    except Exception as e:  # noqa: BLE001 — the other decisions' retirements still stand
        log.warning(
            "decisions not superseded in %s/%s: %s", call.org, call.namespace, error_summary(e)
        )
        degradations.partial(
            "memory.suggestion_decide", "decisions_not_superseded", type(e).__name__
        )
        for _, r in olds:
            call.undecided(r, "write_failed")
        return []
    finally:
        follow_beside_response(
            org=call.org,
            namespace=call.namespace,
            pairs=follows,
            op="memory.suggestion_decide",
            agent=new.agent,
            user_id=new.user_id,
        )
    why = {skipped.key: skipped.reason for skipped in res.skipped}
    retired: list[Mapping[str, Any]] = []
    for old, r in olds:
        if old.memory_key in res.superseded_keys:
            retired.append(r)
        else:
            # `unknown`: no live decision the caller can read, which never says one exists.
            code = "not_permitted" if why.get(old.memory_key) == "not_permitted" else "not_found"
            call.undecided(r, code)
    return retired


async def _recompute(
    call: _Call, acc: _Accepted, rows: Mapping[str, Mapping[str, Any]], writer: str
) -> None:
    """Set the status of every hypothesis the accept touched, `EDGE_KEYS` keys a call.
    Edges found live and kinds found adopted count too, so a retry after a failed part
    sets the status; a failed part answers `write_failed` for its own ids."""
    for part in batched(sorted(acc.recheck), operator_edges.EDGE_KEYS):
        try:
            await kind_status.recompute(call.org, call.namespace, part, actor=writer)
        except Exception as e:  # noqa: BLE001 — the edges and kinds stand; their ids stay pending, so a retry recomputes
            log.warning(
                "hypothesis status not set in %s/%s: %s",
                call.org,
                call.namespace,
                error_summary(e),
            )
            degradations.partial("memory.suggestion_decide", "status_not_set", type(e).__name__)
            for sid in chain.from_iterable(acc.recheck[key] for key in part):
                acc.done.pop(sid, None)
                call.undecided(rows[sid], "write_failed")


def _edge(r: Mapping[str, Any]) -> tuple[str, str, str]:
    """A link suggestion's edge as `memory.link` stores it: `(from_key, to_key, relation)`."""
    e = canonical_edge(r["from_key"], r["to_key"], r["relation"])
    return e.from_key, e.to_key, e.relation


def _link_input(call: _Call, r: Mapping[str, Any], edge: tuple[str, str, str]) -> MemoryLinkInput:
    """What `memory.link` takes to write an accepted link with no live edge: keys only,
    never the model's reason, since an edge's text has no user-axis erasure."""
    from_key, to_key, relation = edge
    return MemoryLinkInput(
        org=call.org,
        namespace=call.namespace,
        from_key=from_key,
        to_key=to_key,
        relation=relation,
        label="suggested",
        explanation="",
        evidence=[f"suggestion:{r['id']}", f"capture:{r['capture_id']}"],
        confidence=1.0,
    )


# A kind suggestion of an experiment not run yet.
_PLANNED: Final = ("experiment", "planned")


async def _not_planned_over_outcomes(
    call: _Call, kinds: list[tuple[Mapping[str, Any], MemoryRow]]
) -> list[tuple[Mapping[str, Any], MemoryRow]]:
    """`kinds` but each `experiment (planned)` on a key with a live supports, validates or
    refutes edge out, which answers `planned_has_outcome`, as `experiment.record` refuses
    a planned record over one. No read without such a kind."""
    plans = [(r, m) for r, m in kinds if (r["suggested_kind"], r["suggested_status"]) == _PLANNED]
    if not plans:
        return kinds
    with own_write_reads():
        stored = await operator_edges.edge_rows_out(
            call.org,
            call.namespace,
            sorted({m.memory_key for _, m in plans}),
            relations=record_kinds.OUTCOME_RELATIONS,
        )
    outcomes = {str(e["from_key"]) for e in stored if e["tombstoned_at"] is None}
    refused = {r["id"] for r, m in plans if m.memory_key in outcomes}
    for r, _ in plans:
        if r["id"] in refused:
            call.undecided(r, "planned_has_outcome")
    return [(r, m) for r, m in kinds if r["id"] not in refused]


async def _planned_sources(
    call: _Call, edges: Iterable[tuple[str, str, str]], scope: ReadFilters
) -> set[str]:
    """The `from_key`s of the outcome links among `edges` whose experiment rows the caller
    can read are all planned, as `memory.link` refuses them: a planned kind this call
    adopted included, since the read follows its write. A key with no readable experiment
    row passes, and the read tells nothing of a row the caller cannot read."""
    froms = sorted({f for f, _, rel in edges if rel in record_kinds.OUTCOME_RELATIONS})
    if not froms:
        return set()
    with own_write_reads():
        heads = await reads.kind_heads(call.org, call.namespace, froms, scope=scope)
    experiments = [h for h in heads if h.memory_type == "experiment"]
    done = {
        h.memory_key
        for h in experiments
        if not record_kinds.planned_experiment(h.memory_type, h.tags)
    }
    return {h.memory_key for h in experiments} - done


async def drop_for_rows(org: str, namespace: str, memory_ids: Sequence[str], *, code: str) -> None:
    """Drop the pending suggestions whose new-row end is one of `memory_ids`, for `code`:
    a held row rejected in review, whose suggestions nobody may accept."""
    try:
        # Read sequentially, as every read that decides a write: a version written over a
        # decision this replica has not seen yet would undo it.
        with own_write_reads():
            rows = await store.pending_for_rows(org, namespace, memory_ids)
        now = naive_utc_now()
        dropped = [
            store.suggestion_version(r, state="dropped", now=now, decision_code=code) for r in rows
        ]
        await store.put_suggestions(dropped)
    except Exception as e:  # noqa: BLE001 — a rejected capture stays rejected; the read filter hides its suggestions
        log.warning(
            "suggestions of rejected rows not dropped in %s/%s: %s",
            org,
            namespace,
            error_summary(e),
        )
        degradations.partial("memory.proposal_decide", "suggestions_not_dropped", type(e).__name__)
        return
    _counted(dropped)


async def release_held(org: str, namespace: str, memory_ids: Sequence[str]) -> None:
    """Clear `held` on the pending suggestions whose new-row end is one of `memory_ids`: a
    held row kept in review, whose suggestions every member of the namespace now lists."""
    try:
        # Read sequentially, as `drop_for_rows`: a stale read would undo a reject.
        with own_write_reads():
            rows = [
                r for r in await store.pending_for_rows(org, namespace, memory_ids) if r["held"]
            ]
        now = naive_utc_now()
        await store.put_suggestions(
            [store.suggestion_version(r, state="pending", now=now, held=0) for r in rows]
        )
    except Exception as e:  # noqa: BLE001 — a kept capture stays kept; its suggestions list to whoever sees every held row
        log.warning(
            "suggestions of kept rows not released in %s/%s: %s", org, namespace, error_summary(e)
        )
        degradations.partial("memory.proposal_decide", "suggestions_not_released", type(e).__name__)


async def scrub_redacted(
    org: str, namespace: str, memory_key: str, memory_id: str, sha256: str
) -> int:
    """Drop the pending suggestions bound at either end to the redacted revision `sha256`
    of the row `memory_id` at `memory_key`, with their reason and quote blanked, then
    delete every older version that still holds them, a retry's included; the count
    dropped. Another identity's row at the key keeps its suggestions, whatever its text.
    Raises: a redaction that left the text in place is not done."""
    # Read sequentially, as `drop_for_rows`: a stale read would drop a decided suggestion.
    with own_write_reads():
        rows = await store.pending_naming(org, namespace, memory_key, memory_id, sha256)
    now = naive_utc_now()
    dropped = [
        store.suggestion_version(r, state="dropped", now=now, decision_code="redacted")
        for r in rows
    ]
    await store.put_suggestions(dropped)
    await store.purge_redacted_text(org, namespace, memory_key, memory_id, sha256)
    _counted(dropped)
    return len(dropped)


# The suggestion pass: a coding capture's job (`enqueue_after_capture`), then one model call
# per job in the worker (`run_job`, server/memory/workers/link_suggestions.py).

# The cost events' operation of the pass, whose spend its cap reads.
OPERATION: Final = "worker.link_suggestions"


@dataclass(frozen=True, slots=True)
class JobOutcome:
    """How a job ended, why ("" when nothing needs saying), and what its calls made and
    cost."""

    state: JobState
    reason: str = ""
    n: int = 0
    model: str = ""
    tokens_in: int = 0
    tokens_out: int = 0


class JobFailed(Exception):
    """A job that fails at once, whatever attempts it has left: `parse` (no reply it can
    use) or `scope` (its writer's read scope does not replay)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _model() -> str:
    return settings.memory_link_suggestions_model or settings.llm_model


def _client() -> LLMClient:
    """The suggestion model alone, at the effort its recorded cases were measured at:
    never the fallback model, and never the deployment's effort pin."""
    from server.llm.client import get_llm_client_without_fallback

    return get_llm_client_without_fallback(_model(), reasoning_effort=domain.REASONING_EFFORT)


def model_missing() -> str | None:
    """Why no call can be made, known before any read: LOOM_LLM_PROVIDER=none, where
    building the client would refuse, or no key for the model (the client is the fake
    stand-in). None when a call can be made."""
    if settings.llm_disabled():
        return "LOOM_LLM_PROVIDER=none"
    if isinstance(_client(), FakeLLMClient):
        return f"no key for {_model()}"
    return None


def cap_args() -> dict[str, Any]:
    """The cost cap every check of the pass reads (`server.observability.budget`): its own
    spend against `memory_link_suggestions_cap_share` of the namespace's daily cap, the
    namespace's whole spend against the rest of the cap, which the pass leaves to every
    other caller, and, with no cap, its own spend against
    `memory_link_suggestions_fallback_cap_usd`."""
    share = float(settings.memory_link_suggestions_cap_share)
    return {
        "operation": OPERATION,
        "share": share,
        "reserve": share,
        "fallback_cap": float(settings.memory_link_suggestions_fallback_cap_usd),
    }


async def paused_reason(org: str, namespace: str) -> str | None:
    """Why the pass makes no suggestions in the namespace: `off` (the setting off, no key
    for the model, the namespace's switch off, or the org's model calls off) or `cost_cap`
    (the pass's cap reached); None when it makes them. A failed cost read reads as not
    capped, and an unread model-call switch as on, so the notice does not flap with either
    read; a failed namespace switch read reads off, as the capture's gate does."""
    from server.observability.budget import namespace_over_cap

    if not settings.memory_link_suggestions_enabled or model_missing():
        return "off"
    if not await LINK_SUGGESTIONS.on(org, namespace):
        return "off"
    try:
        if await customer.switched_off(org):
            return "off"
    except customer.SwitchUnread:
        pass  # the pass waits for the read; its jobs stay owed
    if await namespace_over_cap(org, namespace, **cap_args()):
        return "cost_cap"
    return None


def _capture_ids(state: WorkflowState) -> list[str]:
    """The ids of the rows the capture wrote, then of those it adopted, each once."""
    written = [str(w["memory_id"]) for w in state.written if w.get("memory_id")]
    adopted = [str(mid) for _key, mid, _fact in state.adopted_links if mid]
    return list(dict.fromkeys([*written, *adopted]))


async def _gate(state: WorkflowState) -> str | ReadFilters:
    """Why the capture writes no job, the cheapest check first, or, past every check, the
    writer's read scope the job stores. A capture from no coding session stops at
    `not_coding`, before the reasons the drop ledger counts, whatever its source class or
    session."""
    if not settings.memory_link_suggestions_enabled:
        return "off"
    if not memory_stage.is_coding_capture(state.extra_tags):
        return "not_coding"
    if state.source_class is not None:
        return "imported"
    if state.session_id in ("", "-"):
        return "no_session"
    if not _capture_ids(state):
        return "no_rows"
    if not every_live_replica_at(domain.MIGRATION):
        return "fleet"
    if model_missing():
        return "no_model"
    if not await LINK_SUGGESTIONS.on(state.org, state.namespace):
        return "switched_off"
    try:
        return request_scope()
    except (AuthInsufficientError, IdentityIncompleteError):
        return "scope_refused"


async def enqueue_after_capture(state: WorkflowState) -> None:
    """Write the job a coding capture that wrote or adopted rows owes the suggestion pass,
    or count why it writes none. The job holds the rows' ids, the capture's line tags and
    its writer's principals and read scope, never text. Never raises: a capture never
    fails for its job."""
    try:
        scope = await _gate(state)
        if isinstance(scope, str):  # why the capture writes no job
            if scope in domain.QUIET:
                metrics.record_memory_drop(stage=domain.DROP_STAGE, reason=scope)
            else:
                record_drop(state.org, state.namespace, domain.DROP_STAGE, scope)
            return
        job = store.job_row(
            org=state.org,
            namespace=state.namespace,
            agent=state.agent or "-",
            user_id=state.user_id or "-",
            session_id=state.session_id,
            run_id=state.run_id or "-",
            capture_id=uuid4().hex,
            memory_ids=_capture_ids(state)[: domain.MAX_JOB_KEYS],
            line_tags=[t for t in state.extra_tags if t.startswith(domain.LINE_PREFIXES)],
            owner=session_owner(),
            enqueued_by=writer_actor(),
            capture_origin=capture_origin(),
            read_scope=json.dumps(stored_read_scope(scope)),
            now=naive_utc_now(),
        )
        await store.put_jobs([job])
    except Exception as e:  # noqa: BLE001 — a capture never fails for its suggestion job
        log.warning("link suggestion job not enqueued: %s", type(e).__name__)
        degradations.partial("link_suggestions", "job_not_enqueued", type(e).__name__)


def _job_scope(job: Job) -> ReadFilters:
    """The read scope the job's writer stored. JobFailed("scope") when it does not replay:
    none stored, refused or incomplete. The pass never reads wider than the writer could."""
    try:
        return replayed_read_scope(json.loads(job.read_scope))
    except ValueError:  # json.JSONDecodeError and RefusedReadScope are ValueErrors
        raise JobFailed("scope") from None


def _prompt_row(
    label: str,
    row: MemoryRow,
    chars: int,
    *,
    pending: tuple[str, str] = ("", ""),
    key_shared: bool = False,
) -> domain.PromptRow:
    """`row` as the prompt shows it under `label`; a new row (`N…`) with who said it and
    whether it is held for review, a stored one with the kind suggested for it and whether
    its key holds another live decision."""
    new = label.startswith("N")
    state = record_kinds.state_of(row.memory_type, row.tags)
    return domain.PromptRow(
        label=label,
        key=row.memory_key,
        memory_id=row.memory_id,
        sha256=row.content_sha256,
        value=domain.row_text(row.value)[:chars],
        kind=state.kind if state else "",
        status=state.status if state else "",
        pending_kind=pending[0],
        pending_status=pending[1],
        said_by=domain.said_by_tag(row.tags) if new else "",
        user_id=row.user_id,
        session_id=row.session_id,
        held=new and row.status == PROPOSED_STATUS,
        stage=memory_stage.row_stage(row) if state and state.kind == "decision" else "",
        key_shared=key_shared,
    )


def _shares_audience(row: MemoryRow, kept: Iterable[MemoryRow]) -> bool:
    """Whether every reader of each of `kept` reads `row`, and every reader of `row` each
    of `kept`."""
    a = (row.user_id, row.session_id)
    return all(
        record_kinds.reaches(a, (k.user_id, k.session_id))
        and record_kinds.reaches((k.user_id, k.session_id), a)
        for k in kept
    )


async def _new_rows(job: Job, scope: ReadFilters) -> tuple[list[domain.PromptRow], Counter[str]]:
    """The job's rows a prompt may show, in job order, read by id inside `scope`: served
    or held for review, neither `high` nor session-scoped, and each with the readers of
    the first; with how many were left out for their readers (`audience`)."""
    # In sequence: the job is due as soon as the capture wrote its rows, which a replica
    # may not have yet, or may serve at an adopted row's earlier revision.
    heads = await heads_in_scope(job.org, job.namespace, job.memory_ids, scope, strong=True)
    kept: list[MemoryRow] = []
    drops: Counter[str] = Counter()
    for mid in job.memory_ids:
        row = heads.get(mid)
        if (
            row is None
            or not (row.status in SERVED_STATUSES or row.status == PROPOSED_STATUS)
            or row.sensitivity == "high"
            or value_reads_high(row.value)
            or fact_scope.fact_scope_of(row.tags) == "session"
        ):
            continue
        if not _shares_audience(row, kept):
            drops["audience"] += 1
            continue
        kept.append(row)
        if len(kept) == domain.NEW_ROWS:
            break
    rows = [_prompt_row(f"N{i}", r, domain.NEW_ROW_CHARS) for i, r in enumerate(kept, 1)]
    return rows, drops


async def _search(
    job: Job, scope: ReadFilters, model: str, vector: list[float], tags: Sequence[str] = ()
) -> list[SearchHit]:
    """The kind rows nearest `vector` on the fact plane, inside `scope`, of any agent."""
    from server.memory.app import retrieval

    query = retrieval.SearchQuery(
        org=job.org,
        namespace=job.namespace,
        scope="private",
        agent="*",
        embedding_model=model,
        query_vec=vector,
        top_k=domain.SEARCH_TOP_K,
        memory_types=tuple(sorted(KIND_TYPES)),
        tags=list(tags),
        user_id=scope.user_id if scope.narrowed else None,
        session_id=scope.session_id if scope.scope == "own_session" else None,
        search_mode="semantic",
        execution_planes=["fact"],
        chunk_max_share=0.0,
    )
    # Not on a request's vector-scan slot: the pass runs in no request.
    with tenant_slots.uncounted():
        return await retrieval.vector_search(query)


async def candidates(
    job: Job, new: Sequence[domain.PromptRow], scope: ReadFilters, line: ServeLine
) -> list[domain.PromptRow]:
    """The stored rows a prompt shows beside `new`, labelled `S1…`: the kind rows nearest
    each new row, those of the capture's workstream nearest all of them, and the rows with
    a pending kind suggestion; each read again inside `scope` on the capture's line, served,
    not `high`, and read by every reader of every new row. The workstream's rows first,
    then the repository's, then the rest, nearest first; a decision with whether its key
    holds another live decision (`_shared_keys`)."""
    embedder = get_embedder()
    texts = [r.value[: domain.CANDIDATE_CHARS] for r in new]
    vectors = await embedder.embed_many(await fit_inputs(embedder, texts, path="memory"))
    workstream = workstream_of(job.line_tags)
    repo = fact_scope.tag_value(job.line_tags, fact_scope.REPO_PREFIX)
    searches = [_search(job, scope, embedder.model_name, v) for v in vectors]
    if workstream:
        mean = domain.mean_vector(vectors)
        searches.append(
            _search(job, scope, embedder.model_name, mean, tags=[WORK_TAG_PREFIX + workstream])
        )
    near: dict[str, float] = {}
    for hits in await bounded_gather(domain.SEARCHES_AT_ONCE, searches):
        for hit in hits:
            near[hit.memory_key] = max(near.get(hit.memory_key, 0.0), 1.0 - hit.distance)
    best = sorted(near, key=lambda k: (-near[k], k))[: 2 * domain.CANDIDATES]
    new_keys = {r.key for r in new}
    pending = {
        key: (kind, status)
        for key, kind, status in await store.pending_kind_rows(
            job.org, job.namespace, exclude_keys=sorted(new_keys), now=naive_utc_now()
        )
    }
    keys = sorted((set(best) | pending.keys()) - new_keys)
    if not keys:
        return []
    anyone = Identity(org=job.org, namespace=job.namespace, agent="*", user_id="*", session_id="*")
    read = await reads.get_many_by_keys(anyone, keys, scope=scope, exclude_high_sensitivity=True)
    rows = [
        r
        for r in in_line_rows(read, line)
        if r.status in SERVED_STATUSES
        and not value_reads_high(r.value)
        and (r.memory_type in KIND_TYPES or r.memory_key in pending)
        and all(
            record_kinds.reaches((r.user_id, r.session_id), (n.user_id, n.session_id)) for n in new
        )
    ]

    def tier(r: MemoryRow) -> int:
        if workstream and WORK_TAG_PREFIX + workstream in r.tags:
            return 1
        return 2 if repo and fact_scope.REPO_PREFIX + repo in r.tags else 3

    rows.sort(key=lambda r: (tier(r), -near.get(r.memory_key, 0.0), r.memory_key))
    shown = rows[: domain.CANDIDATES]
    shared = await _shared_keys(job, new, shown, scope)
    return [
        _prompt_row(
            f"S{i}",
            r,
            domain.CANDIDATE_CHARS,
            pending=pending.get(r.memory_key, ("", "")),
            key_shared=r.memory_key in shared,
        )
        for i, r in enumerate(shown, 1)
    ]


async def _shared_keys(
    job: Job, new: Sequence[domain.PromptRow], shown: Sequence[MemoryRow], scope: ReadFilters
) -> set[str]:
    """The keys of the decisions in `shown` that hold another live decision inside
    `scope`, any the prompt leaves out included; read only beside a new decision a person
    decided, the one row a `supersedes` link starts from. An accept retires only the
    decision its card shows, so a link to one of these could never be accepted."""
    if not any(n.kind == "decision" and n.stage == "decided" for n in new):
        return set()
    decisions = {r.memory_key: r.memory_id for r in shown if r.memory_type == "decision"}
    return await decision_supersede.shared_keys(job.org, job.namespace, decisions, scope=scope)


async def _ask(llm: LLMClient, system: str, user: str, max_tokens: int) -> LLMResult:
    return await llm.complete(
        system, user, max_tokens=max_tokens, response_format=domain.RESPONSE_FORMAT
    )


def _cut(reply: LLMResult) -> bool:
    """Whether the reply stopped at its output cap; by its text when the provider reports
    no stop reason."""
    if reply.stop_reason:
        return reply.stop_reason in domain.CUT_STOP_REASONS
    return json_text.looks_truncated(reply.text)


def _parsed(reply: LLMResult) -> tuple[domain.Reply, bool]:
    """The reply's kinds and links, and whether they were salvaged: of a reply cut at its
    cap, the complete items before the cut. JobFailed("parse") when nothing is usable."""
    text = json_text.strip_code_fence(reply.text)
    try:
        return domain.parse_reply(json.loads(text)), False
    except ValueError:  # domain.ReplyError and json.JSONDecodeError are ValueErrors
        if not _cut(reply):
            raise JobFailed("parse") from None
    kinds = json_text.salvage_objects(text, "kinds") or []
    links = json_text.salvage_objects(text, "links") or []
    if not (kinds or links):
        raise JobFailed("parse")
    return domain.parse_reply({"kinds": kinds, "links": links}), True


def _fingerprint(job: Job, p: domain.Proposed) -> str:
    if p.type == "kind":
        return domain.fingerprint_kind(job.org, job.namespace, p.memory.key, p.kind)
    return domain.fingerprint_link(job.org, job.namespace, p.from_key, p.relation, p.to_key)


async def _filters(
    job: Job, kept: Sequence[domain.Proposed]
) -> tuple[list[tuple[domain.Proposed, str]], dict[str, dict[str, Any]], Counter[str]]:
    """The suggestions the pass may store, each with its fingerprint; the stored
    suggestions of those fingerprints; and why each other one was left out: a reason the
    blacklist matches or its writer deleted, a pair rejected or accepted before, or a link
    whose edge is live."""
    drops: Counter[str] = Counter()
    left: list[domain.Proposed] = []
    for p in kept:
        if await blacklist_guard.find_match(org=job.org, namespace=job.namespace, value=p.reason):
            drops["blacklisted"] += 1
        else:
            left.append(p)
    if left:
        policy = [
            refusals.content_policy_row(
                {
                    "org": job.org,
                    "namespace": job.namespace,
                    "agent": job.agent,
                    "user_id": p.memory.user_id,
                    "session_id": p.memory.session_id,
                    "memory_key": p.memory.key,
                },
                [t for t in (p.reason, p.quote) if t],
            )
            for p in left
        ]
        left, gone = await refusals.without_forgotten(get_client(), left, policy)
        if gone:
            drops["forgotten"] += len(gone)
    pairs = [(p, _fingerprint(job, p)) for p in left]
    fps = [fp for _, fp in pairs]
    # Read sequentially and last: a decision this replica has not seen yet would be undone.
    with own_write_reads():
        refused, states = await asyncio.gather(
            store.rejected(job.org, job.namespace, fps),
            store.by_fingerprints(job.org, job.namespace, fps),
        )
    fresh: list[tuple[domain.Proposed, str]] = []
    for p, fp in pairs:
        if fp in refused:
            drops["rejected_before"] += 1
        elif states.get(fp, {}).get("state") == "accepted":
            drops["accepted_before"] += 1
        else:
            fresh.append((p, fp))
    edges = {
        fp: _edge({"from_key": p.from_key, "to_key": p.to_key, "relation": p.relation})
        for p, fp in fresh
        if p.type == "link"
    }
    live = (
        {
            (e["from_key"], e["to_key"], e["relation"])
            for e in await operator_edges.live_between(job.org, job.namespace, list(edges.values()))
        }
        if edges
        else set()
    )
    out: list[tuple[domain.Proposed, str]] = []
    for p, fp in fresh:
        if fp in edges and edges[fp] in live:
            drops["edge_exists"] += 1
        else:
            out.append((p, fp))
    return out, states, drops


def _record_drops(job: Job, drops: Counter[str]) -> None:
    for reason, n in drops.items():
        record_drop(job.org, job.namespace, domain.DROP_STAGE, reason, n=n)


async def run_job(job: Job) -> JobOutcome:
    """One job's suggestions, made as the writer who captured its rows, under the read
    scope that writer stored, for whom the model call is billed: the new rows, their
    candidates, one model call, and the suggestions kept of its reply, stored pending.
    Raises JobFailed for a job no attempt can finish."""
    scope = _job_scope(job)
    with (
        _prov.pipeline_actor(
            job.enqueued_by or _prov.LINK_SUGGESTIONS_ACTOR,
            capture_origin=job.capture_origin,
            session_owner=job.owner,
        ),
        read_filters_bound(None, scope),
        customer.for_org(
            job.org,
            namespace=job.namespace,
            subject=trust.subject_of(job.enqueued_by),
            user_id=job.user_id,
        ),
    ):
        return await _suggest(job, scope)


async def _suggest(job: Job, scope: ReadFilters) -> JobOutcome:
    # The capture's line reads its owner (`session_owner`), which `run_job` binds.
    line = capture_line(
        WorkflowState(
            org=job.org,
            namespace=job.namespace,
            agent=job.agent,
            user_id=job.user_id,
            session_id=job.session_id,
            extra_tags=list(job.line_tags),
        )
    )
    new, drops = await _new_rows(job, scope)
    if not new:
        _record_drops(job, drops)
        return JobOutcome("skipped", "no_rows")
    cands = await candidates(job, new, scope, line)
    if not cands and len(new) == 1 and new[0].kind:
        # A row alone that has its kind: nothing it could be given or linked to.
        _record_drops(job, drops)
        return JobOutcome("done", "nothing_to_suggest")
    nonce = new_nonce("suggest", *(r.value for r in (*new, *cands)))
    system = domain.system_prompt(await extraction_policy.effective(job.org, job.namespace))
    user = domain.render_prompt(new, cands, nonce=nonce)
    llm = _client()
    with llm_stage("link_suggestions"):
        replies = [await _ask(llm, system, user, domain.MAX_OUTPUT_TOKENS)]
        if _cut(replies[0]):
            replies.append(await _ask(llm, system, user, 2 * domain.MAX_OUTPUT_TOKENS))
    reply = replies[-1]
    parsed, salvaged = _parsed(reply)
    checked = domain.validate(parsed, new, cands)
    kept, states, filtered = await _filters(job, checked.kept)
    now = naive_utc_now()
    rows = [
        store.pending_row(
            job, p, fingerprint=fp, previous=states.get(fp), model=reply.model, now=now
        )
        for p, fp in kept
    ]
    await store.put_suggestions(rows)
    _record_drops(job, drops + checked.drops + filtered)
    for (type_, relation), n in Counter((r["type"], r["relation"]) for r in rows).items():
        metrics.record_link_suggestions("made", type=type_, relation=relation, n=n)
    return JobOutcome(
        "done",
        "salvaged" if salvaged else "",
        n=len(rows),
        model=reply.model,
        tokens_in=sum(r.tokens_in for r in replies),
        tokens_out=sum(r.tokens_out for r in replies),
    )
