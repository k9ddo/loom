"""The speaker erasure's saga: one person's turns removed from the meetings and chats of
some namespaces, the titles that name them neutralized, older versions purged, the
decisions that quote them deleted, and an entry per namespace that keeps the person's
words out of every later discussion write (docs/architecture/speaker-erasure.md).

Steps, in order: `speaker.suppress` (entries first, closing the race with a sync),
`speaker.decisions` (quotes are matched on the person's turn text, so before the rewrite),
`speaker.rewrite`, `speaker.code_rows` (the code plane's rows by the person's code-host
logins, stripped of their text), `speaker.receipts` (the read receipts and ledger rows that
name the person by an identifier that is no Loom user id), `speaker.purge_versions`, then
`verify.residue`. The decisions, rewrite and purge steps cover each mirror the request
includes as well. Each step is idempotent per page. `speaker.suppress` first copies the
preview record under the erasure's id: each document the preview listed with every name
it matched, which the stored edits narrow. The decisions and rewrite steps record what
they are about to change in `loom.speaker_erasure_items` before the write, and the purge
acts on what they recorded; the receipts step records nothing and finds its rows again on
each run. Every list is read page by page, so no count of the person's items stops an
erasure. A legal hold wins: a held document is listed, left, and erased by the release
runner registered at the end of this module.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from server.auth import aliases, authz, machines
from server.auth.jwt import AuthInfo
from server.code.app import person_rows
from server.core import leases, pg
from server.core.background import bounded_gather
from server.core.ch import decision_reads, get_client
from server.core.datetimes import naive_utc_now
from server.core.errors import (
    AuthInsufficientError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.listed_names import quoted_name
from server.core.naming import RESERVED_REFUSED, is_reserved_name
from server.erasure.api.erasure import ErasureRequestInput
from server.erasure.app import hold_waits, speaker_entries
from server.erasure.app.speaker_authz import across_namespaces, admits_org_wide, org_wide_view
from server.erasure.domain import speaker_match as sm
from server.erasure.domain.keep_out import KEEP_OUT_UIDS_MIGRATION
from server.erasure.domain.person_hash import (
    hash_prefix,
    label_hashes,
    person_hash,
    text_names_person,
)
from server.erasure.domain.scopes import (
    PERSON_SOURCES_MIGRATION,
    DecisionReach,
    SpeakerScope,
    hash_speaker_scope,
    hashed_identifiers,
    parse_speaker_scope,
    speaker_summary_of,
)
from server.erasure.domain.speaker_match import (
    DocMatch,
    HashedPerson,
    SuppressionEntry,
    match_turn_map,
)
from server.erasure.domain.step_claims import StepClaimBusy, step_holder
from server.erasure.store import (
    pg_ledger,
    speaker_code_rows,
    speaker_items,
    steps_ledgers,
    steps_memory,
)
from server.erasure.store import speaker_suppressions as entries_store
from server.erasure.store import steps_graph as graph_steps
from server.erasure.store.rows import RequestRow
from server.erasure.store.speaker_items import After, Item, decision_item, key_of, key_text
from server.knowledge.app import (
    document_state,
    legal_holds,
    mirrors,
    removal_requests,
    source_claims,
    source_rules,
    speaker_documents,
    suppression,
)
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.app.speaker_documents import LoadedDoc, OwedHeadsTooMany, Rewritten
from server.knowledge.domain import speaker_text
from server.knowledge.domain.discussion import (
    DiscussionItem,
    ItemMeta,
    Turn,
    discussion_kind,
    normalize_name,
)
from server.knowledge.domain.legal_holds import HeldSet
from server.knowledge.domain.sources import TURN_LEASE_TTL_S
from server.memory.app import speaker_decisions
from server.memory.domain.lineage import MemoryKey, pr_citation
from server.observability import audit, degradations
from server.operations.base import Role
from server.settings import KEEP_OUT_MAX_SETTING, settings
from server.workers import pass_context

log = logging.getLogger(__name__)

PAGE = 20  # not a setting: documents held in memory at once
REWRITE_CONCURRENCY = 4  # not a setting: rewrites of one page at once
ITEM_PAGE = 1_000  # not a setting: recorded items one read holds
MATCH_PAGE = 1_000  # not a setting: matches past the preview one read lists
DECISION_BATCH = 1_000  # not a setting: recorded decision keys one purge takes
MAX_REMOVED_KEYS = 2_000  # not a setting: removed-turn hashes one document item keeps
PENDING_SCAN = 2_000  # not a setting: unmapped heads a name-only count reads per namespace
NAME_ONLY_SCAN = 5_000  # not a setting: name-only documents a count reads per namespace
TURN_WAIT_POLL_S = 0.5  # not a setting: the wait between two reads of the running turns
# Bounds an upload's publish that read the entries before they existed: it writes within
# its source claim.
SETTLE_S = 2 * source_claims.SOURCE_CLAIM_S
CLAIM_TTL_S = 60.0  # not a setting: the takeover wait of a claim renewed every 10 s
CLAIM_WAIT_S = 10.0  # not a setting: the wait for another run's claim before leaving it the row
HEARTBEAT_S = 120.0  # not a setting: two beats fit in recovery's 300 s stale threshold
# The budget of a run with no write deadline.
SPEAKER_RUN_S = 600.0  # not a setting: recovery's MAX_PASS_SECONDS is sized to fit it
SPEAKER_STEP_NAMES = (
    "speaker.suppress",
    "speaker.decisions",
    "speaker.rewrite",
    "speaker.code_rows",
    "speaker.receipts",
    "speaker.purge_versions",
)
# The steps with Postgres writes, each marked in the Postgres ledger once they commit.
SPEAKER_PG_STEPS = frozenset({"speaker.decisions", "speaker.rewrite", "speaker.purge_versions"})
_SLACK_ITEMS = ("slack_thread", "slack_channel_day")
_TRAILING_UTC = re.compile(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}) UTC$")
_RECORD_GONE = (
    "This preview can no longer be confirmed: it is more than 89 days old, Loom no longer "
    "holds it, or an earlier release made it. Preview again; your choices are kept."
)
_NO_PREVIEW_ID = (
    "This request carries no preview_id: the client that built it is older than this "
    "server. Reload the dashboard, or upgrade the Loom CLI or SDK, then preview again."
)
_COUNT_KEYS = (
    "documents_rewritten",
    "turns_removed",
    "titles_rewritten",
    "titles_kept",
    "decisions_purged",
    "decisions_outside_scope",
    "found_after_preview",
    "name_only_not_erased",
    "deleted_documents_purged",
    "already_removed",
    "copies_purged",
    "code_rows_stripped",
)


def turn_wait_max_s() -> float:
    """How long a step waits for sync turns that read the entries before they existed:
    the longest a sync pass runs, plus a lapsed lease's TTL. Read per call."""
    return float(settings.knowledge_source_sync_max_pass_seconds) + TURN_LEASE_TTL_S


class SpeakerRunBusy(StepClaimBusy):
    """Another run of this speaker saga holds its claim."""


def _record_lost(namespace: str) -> str:
    """Why a saga stopped before erasing: the preview it confirmed is gone."""
    return (
        f"Loom no longer holds the preview this erasure confirmed for {quoted_name(namespace)}"
        " (a preview is kept 90 days); preview again and request a new erasure."
    )


def _full_text(namespace: str, cap: int) -> str:
    """Why a namespace takes no more keep-out entry, and the two ways to make room."""
    return (
        f"{quoted_name(namespace)} already keeps the words of {cap:,} erased people out of "
        f"later syncs ({KEEP_OUT_MAX_SETTING}); remove entries no longer needed, or have a "
        f"platform admin raise {KEEP_OUT_MAX_SETTING}, then erase again."
    )


class SuppressionsFull(Exception):
    def __init__(self, namespace: str, cap: int) -> None:
        super().__init__(_full_text(namespace, cap))


class SpeakerPurgeIncomplete(Exception):
    """A purge left documents for a later try (the purge back-pressure)."""


class SpeakerDeliveriesOwed(Exception):
    """More documents of a namespace wait for delivery to ClickHouse than one read lists."""


# ============================================================
# The run
# ============================================================


def _fresh_detail() -> dict[str, Any]:
    return {"v": 1, "counts": dict.fromkeys(_COUNT_KEYS, 0)}


def _iso_now() -> str:
    return datetime.now(UTC).replace(tzinfo=None).isoformat(timespec="milliseconds")


def _parse_iso(value: object) -> datetime | None:
    try:
        return datetime.fromisoformat(str(value)) if value else None
    except ValueError:
        return None


async def _no_save() -> None:
    return None


@dataclass
class SpeakerRun:
    org: str
    erasure_id: str
    scope: SpeakerScope  # stored form
    person: HashedPerson
    detail: dict[str, Any]
    requested_at: datetime
    actor: str
    reference: str
    replay: bool = False
    save: Callable[[], Awaitable[None]] = _no_save
    on_progress: Callable[[], None] = lambda: None
    # The scope's namespaces, then each mirror the request includes: what the rewrite, the
    # purge and the census cover. A mirror holds no preview record: every strong match in
    # it is erased.
    namespaces: tuple[str, ...] = field(default=())
    # The person's code-host logins, lower-cased, as the code rows of the scope's
    # namespaces write them: read once a run from the stored upstream-id hashes (`logins`).
    code_logins: tuple[str, ...] | None = None
    # Each address's `aliases.held_by_loom_principal` answer, read once per run: the step
    # and the census share it. Kept in memory only, as the scope stores hashes.
    principals: dict[str, bool] = field(default_factory=dict)
    # The selection of the namespace a step works in, read once a namespace (`selection`).
    chosen: tuple[str, dict[str, tuple[str, ...]]] | None = field(default=None, repr=False)

    @property
    def counts(self) -> dict[str, int]:
        counts: dict[str, int] = self.detail.setdefault("counts", dict.fromkeys(_COUNT_KEYS, 0))
        return counts

    async def record(self, rows: Sequence[Item]) -> None:
        """Write `rows` ahead of the writes they guard, in both stores."""
        if not rows:
            return
        await speaker_items.insert_items(self.org, self.erasure_id, self.requested_at, rows)
        self.on_progress()

    async def recorded(
        self, kind: str, namespace: str | None, *, limit: int = 0
    ) -> AsyncIterator[list[Item]]:
        """The items of `kind` this saga recorded in `namespace` (None: every one), page
        by page in (namespace, key) order, `limit` (ITEM_PAGE when 0) a page."""
        limit = limit or ITEM_PAGE
        after: After = None
        while True:
            rows = await speaker_items.page(
                self.org,
                self.erasure_id,
                kind,
                namespace,
                after,
                limit,
                requested_at=self.requested_at,
            )
            if rows:
                yield rows
            if len(rows) < limit:
                return
            after = (rows[-1][1], rows[-1][2])

    async def values(self, kind: str, namespace: str, keys: Sequence[str]) -> dict[str, str]:
        """address -> value of the items of `kind` recorded for `keys` in `namespace`."""
        return await speaker_items.values(self.org, self.erasure_id, kind, namespace, keys)

    def mirror(self, ns: str) -> bool:
        """Whether `ns` is a mirror the request includes rather than a scope namespace."""
        return ns not in self.scope.namespaces

    async def logins(self) -> tuple[str, ...]:
        """The person's code-host logins (`code_logins`), found from the rows that name
        them: a stored scope keeps only their hashes."""
        if self.code_logins is None:
            prefix = f"{hash_prefix(self.org, 'uid')}{sm.CODE_HOST_KIND}:"
            self.code_logins = tuple(
                await speaker_code_rows.logins_of(
                    self.org, self.scope.namespaces, self.person.uids, prefix=prefix
                )
            )
        return self.code_logins

    async def selection(self, ns: str) -> Mapping[str, tuple[str, ...]]:
        """address -> the labels (name hashes) the erasure removes in each document of `ns`
        the preview listed: every name it matched, unless the stored narrowing names the
        document (() leaves it out). A document absent was found past the preview. A
        namespace lists a bounded number of documents; read once a namespace in turn."""
        if self.chosen is None or self.chosen[0] != ns:
            chosen: dict[str, tuple[str, ...]] = {}
            async for rows in self.recorded(speaker_items.PREVIEW_DOC, ns):
                for _kind, _ns, uri, value in rows:
                    chosen[uri] = tuple(json.loads(value or "{}").get("matched") or ())
            chosen.update(self.scope.selection.get(ns, {}))
            self.chosen = (ns, chosen)
        return self.chosen[1]


async def start_run(
    org: str,
    erasure_id: str,
    scope_value: str,
    row: Mapping[str, Any],
    *,
    replay: bool = False,
    on_progress: Callable[[], None] = lambda: None,
) -> SpeakerRun:
    """The run of a stored speaker scope: its person and its detail from the ledger row;
    the items both stores hold are read page by page as the steps need them."""
    scope = parse_speaker_scope(scope_value)
    try:
        detail = json.loads(str(row.get("detail") or "")) if row.get("detail") else {}
    except json.JSONDecodeError:
        detail = {}
    if not isinstance(detail, dict) or not detail:
        detail = _fresh_detail()
    requested_at = row["requested_at"]
    from server.erasure.app import saga  # it imports this module

    return SpeakerRun(
        org=org,
        erasure_id=erasure_id,
        scope=scope,
        person=HashedPerson.of_scope(org, scope),
        detail=detail,
        requested_at=requested_at,
        actor=saga.audit_actor(row),
        reference=str(row.get("reference") or ""),
        replay=replay,
        on_progress=on_progress,
        namespaces=(*scope.namespaces, *scope.included_mirrors),
    )


@asynccontextmanager
async def saga_claim(org: str, erasure_id: str) -> AsyncIterator[None]:
    """One run of the saga at a time, from before its items are read through its census:
    another run's claim raises SpeakerRunBusy inside the step error, which leaves the row
    to that run."""
    from server.erasure.app.saga_steps import ErasureStepError

    name = f"erasure_speaker/{org}/{erasure_id}"
    holder = step_holder(erasure_id, leases.default_holder())
    try:
        async with leases.cluster_lease(
            name, ttl_s=CLAIM_TTL_S, wait_s=CLAIM_WAIT_S, holder=holder
        ):
            yield
    except leases.LeaseBusy as e:
        busy = SpeakerRunBusy(
            "another run of this speaker erasure is working", holder=e.holder, saga=erasure_id
        )
        raise ErasureStepError("speaker.claim", busy) from e
    except leases.LeaseUnavailable as e:
        raise ErasureStepError("speaker.claim", e) from e


@asynccontextmanager
async def beating(save: Callable[[], Awaitable[None]]) -> AsyncIterator[None]:
    """A checkpoint at once and every HEARTBEAT_S while the block runs, so a step that
    outlives the stale threshold is not taken for a dead run."""

    async def beat() -> None:
        while True:
            try:
                await save()
            except Exception as e:  # noqa: BLE001 — a missed beat leaves the row to the claim
                log.warning("speaker erasure: heartbeat not written: %s", type(e).__name__)
            await asyncio.sleep(HEARTBEAT_S)

    task = asyncio.create_task(beat())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


# ============================================================
# Preparation (erasure.request)
# ============================================================


def _needs_admin(ns: str) -> AuthInsufficientError:
    return AuthInsufficientError(f"Previewing an erasure needs admin on {quoted_name(ns)}.")


async def authorize(input: ErasureRequestInput, auth: AuthInfo | None) -> DecisionReach:
    """Who may erase this scope: admin on its one namespace, or an org admin for several;
    an org admin admitted by the org-wide view alone never names a restricted namespace
    hidden from it or a collection it may not read. The reach of the decisions the saga
    purges: the org for an org-wide admin, else the scope's namespaces."""
    scope = parse_speaker_scope(input.scope_value)
    org, named = input.org, sorted(scope.namespaces)
    if any(is_reserved_name(ns) for ns in named):
        raise AuthInsufficientError(f"{RESERVED_REFUSED}: no speaker erasure names one")
    if auth is None:
        return "org"
    view_needed = False
    if len(named) > 1:
        if not authz.org_wide_admin(auth, org):
            raise AuthInsufficientError(across_namespaces(org))
        view_needed = True
    elif not await authz.row_in_scope(org, named[0], Role.ADMIN):
        if not authz.org_wide_admin(auth, org):
            raise _needs_admin(named[0])
        view_needed = True
    if view_needed:
        view = await org_wide_view(auth, org, erasing=True)
        for ns in named:
            if view is None or not admits_org_wide(ns, view):
                raise _needs_admin(ns)
    return "org" if authz.org_wide_admin(auth, org) else "scope"


def _stored_requester(org: str, requester: str, scope: SpeakerScope) -> str:
    """The requester as stored: the person's own email or Slack id stored as its hash."""
    for kind, values in (("email", scope.emails), ("slack_id", scope.slack_user_ids)):
        try:
            mine = person_hash(org, kind, requester)  # type: ignore[arg-type]
        except ValueError:
            continue
        if any(person_hash(org, kind, v) == mine for v in values):  # type: ignore[arg-type]
            return f"person:{mine}"
    return requester


async def prepare(
    input: ErasureRequestInput,
    *,
    decisions_reach: DecisionReach,
    report: tuple[str, str] = ("", ""),
) -> ErasureRequestInput:
    """The request with its scope checked against the preview record and stored hashed:
    it must name the record (else `preview_stale`: a client older than the server built
    it) and no namespace may already keep `erasure_keep_out_max_entries` people out, both
    checked before anything is read; the record must hold the scope's namespaces (else
    `preview_stale`: an earlier build's preview, or one past its 89 days), the preview's
    hash must be the record's with this narrowing applied and each mirror it includes a
    live mirror of a scope namespace (else `preview_mismatch`), and no passage of the
    person the preview showed in a selected document may have changed (`_narrowed`). Each
    namespace's record is read once, and its selected documents loaded, before those
    checks answer in that order. Last, a request naming an upstream id or including a
    mirror waits for every replica to run PERSON_SOURCES_MIGRATION: a build before it
    reads neither in a stored scope. `report`: the (namespace, report id) of the removal
    request the erasure answers, kept in the stored scope."""
    scope = parse_speaker_scope(input.scope_value)
    if scope.hashed:
        raise ValidationError("send the scope erasure.speaker_preview took, not a stored one")
    if not scope.preview_id:
        raise _stale_without_record(_NO_PREVIEW_ID, scope)
    org = input.org
    cap = settings.erasure_keep_out_max_entries
    for ns in scope.namespaces:
        if await speaker_entries.active_count(org, ns) >= cap:
            raise PreconditionFailedError(
                _full_text(ns, cap),
                reason="suppressions_full",
                namespace=ns,
                setting=KEEP_OUT_MAX_SETTING,
            )
    person = HashedPerson.of_request(org, scope)
    parts: dict[str, str] = {}
    narrowed: dict[str, dict[str, tuple[str, ...]]] = {}
    stale: list[dict[str, str]] = []
    for ns in scope.namespaces:
        record = await speaker_items.read_preview(org, scope.preview_id, ns)
        if record is None:
            continue
        choices = _choices(org, scope, ns, record)
        parts[ns] = sm.preview_namespace_sha256(
            {uri: names for uri, (names, _turns) in choices.items()},
            {uri: turns for uri, (names, turns) in choices.items() if names},
        )
        narrowed[ns], changed = await _narrowed(org, scope.preview_id, ns, person, choices)
        stale += [{"namespace": ns, "source_uri": u} for u in changed]
    if not parts:
        raise _stale_without_record(_RECORD_GONE, scope)
    if len(parts) < len(scope.namespaces) or sm.preview_sha256(parts) != input.preview_sha256:
        raise ValidationError(
            "preview_sha256 is not the hash of this preview's record with this selection; "
            "build the request from the preview answer, or preview again",
            reason="preview_mismatch",
        )
    await _check_mirrors(org, scope)
    if stale:
        raise PreconditionFailedError(
            "This person's words in a selected document changed since the preview. Preview "
            "again; your choices are kept.",
            reason="preview_stale",
            documents=stale,
        )
    if scope.needs_person_sources:
        await machines.require_fleet(get_client(), PERSON_SOURCES_MIGRATION)
    return input.model_copy(
        update={
            "scope_value": hash_speaker_scope(
                org,
                scope,
                preview_sha256=input.preview_sha256,
                narrowed=narrowed,
                decisions_reach=decisions_reach,
                report=report,
            ),
            "requester": _stored_requester(org, input.requester, scope),
            "preview_sha256": "",
        }
    )


def _stale_without_record(message: str, scope: SpeakerScope) -> PreconditionFailedError:
    """`preview_stale` with no record to judge the request by, naming the edits that keep
    a name: the client shows them again once the person is previewed again."""
    return PreconditionFailedError(
        message,
        reason="preview_stale",
        documents=[
            {"namespace": ns, "source_uri": uri}
            for ns, docs in scope.selection.items()
            for uri, labels in docs.items()
            if labels
        ],
    )


def _choices(
    org: str, scope: SpeakerScope, ns: str, record: Mapping[str, Mapping[str, Any]]
) -> dict[str, tuple[list[str], list[str]]]:
    """address -> (the name hashes the erasure removes, the turn hashes the preview showed)
    of each document the preview listed in `ns`: every name matched, or those of the
    narrowing that matched where it names the document. ValidationError for a narrowing
    of a document the preview did not list."""
    edits = scope.selection.get(ns, {})
    if set(edits) - set(record):
        raise ValidationError(
            "the selection names a document the preview did not list; build the request "
            "from the preview answer",
            reason="preview_mismatch",
        )
    out: dict[str, tuple[list[str], list[str]]] = {}
    for uri, value in record.items():
        matched = list(value.get("matched") or ())
        if uri in edits:
            matched = sorted(set(label_hashes(org, edits[uri])).intersection(matched))
        out[uri] = (matched, [str(t["hash"]) for t in value.get("turns") or ()])
    return out


async def _check_mirrors(org: str, scope: SpeakerScope) -> None:
    """ValidationError `preview_mismatch` unless each mirror the request names is the live
    mirror of one of the scope's namespaces, as the preview's mirror lines name them."""
    if not scope.mirrors:
        return
    live = set((await mirrors.live_mirrors(org, scope.namespaces)).values())
    if set(scope.mirrors) - live:
        raise ValidationError(
            "mirrors names a mirror no namespace of this preview has; build the request "
            "from the preview answer, or preview again",
            reason="preview_mismatch",
        )


async def _narrowed(
    org: str,
    preview_id: str,
    ns: str,
    person: HashedPerson,
    choices: Mapping[str, tuple[list[str], list[str]]],
) -> tuple[dict[str, tuple[str, ...]], list[str]]:
    """(the documents of `ns` the erasure narrows: left out, or with a name of the
    person's left; the selected ones a passage of the person the preview showed is stale
    in). A passage still in its document is kept; one gone from it is judged by
    `speaker_match.gone` against the document's head (live, else deleted) and the copies
    below it: stale when the person's turn there holds other words or its words moved
    into another author's turn. A passage the source removed refuses nothing, whether a
    copy still holds it (the saga purges the copies) or none does."""
    out: dict[str, tuple[str, ...]] = {uri: () for uri, (names, _t) in choices.items() if not names}
    stale: list[str] = []
    for page in _pages(sorted(uri for uri, (names, _t) in choices.items() if names)):
        loaded = await speaker_documents.load_current(org, ns, page)
        missing = [u for u in page if u not in loaded]
        loaded.update(await speaker_documents.load_deleted(org, ns, missing))
        absent: dict[str, sm.ItemNow | None] = {}
        for uri in page:
            names, want = choices[uri]
            d = loaded.get(uri)
            if d is None:
                if want:
                    absent[uri] = None
                continue
            m_sel = match_turn_map(person, d.turn_map, d.text, selected=frozenset(names))
            m_all = match_turn_map(person, d.turn_map, d.text, selected=None)
            if not set(want) <= set(m_sel.turn_hashes):
                absent[uri] = sm.item_now(org, d.turn_map, d.text, m_all)
            if (m_sel.turn_ids, m_sel.participants) != (m_all.turn_ids, m_all.participants):
                out[uri] = tuple(names)
        if absent:
            stale += await _stale_passages(org, preview_id, ns, absent, loaded)
    return out, stale


async def _stale_passages(
    org: str,
    preview_id: str,
    ns: str,
    absent: Mapping[str, sm.ItemNow | None],
    loaded: Mapping[str, LoadedDoc],
) -> list[str]:
    """The documents of `absent` (address -> its head's `ItemNow`, None for no head) that
    hold a stale passage, judged from the preview record's turns and runs."""
    uris = sorted(absent)
    docs = await speaker_items.preview_values(org, preview_id, speaker_items.PREVIEW_DOC, ns, uris)
    runs = await speaker_items.preview_values(org, preview_id, speaker_items.PREVIEW_RUNS, ns, uris)
    copies = await speaker_documents.retained_copies(org, ns, {u: loaded.get(u) for u in uris})
    stale: list[str] = []
    for uri in uris:
        passages = sm.passages_of(
            json.loads(docs.get(uri) or "{}"), json.loads(runs.get(uri) or "{}")
        )
        if any(sm.gone(p, absent[uri], copies[uri]) in sm.STALE for p in passages):
            stale.append(uri)
    return stale


def request_audit_subject(input: ErasureRequestInput, response: Any) -> dict[str, Any]:
    """What `erasure.request`'s audit row records: for a speaker scope its summary and the
    person's hashes, never a clear identifier; for another its subject and reference."""
    if input.scope_type != "speaker":
        return {**audit.input_subject(input), "reference": input.reference}
    try:
        scope = parse_speaker_scope(input.scope_value)
    except ValueError:
        return {"scope_type": "speaker", "scope": "{}", "reference": input.reference}
    # The stored scope's distinct hashes, so the counts are its own: "Ana@acme.com" and
    # "ana@acme.com" are one email.
    ids = hashed_identifiers(input.org, scope)
    emails, slack_ids, names = ids["emails"], ids["slack_user_ids"], ids["speaker_names"]
    uids = ids["upstream_ids"]
    return {
        "scope_type": "speaker",
        "scope": speaker_summary_of(
            scope.namespaces, len(emails), len(slack_ids), len(names), len(uids)
        ),
        "person_sha256": sorted([*emails, *slack_ids, *uids]),
        "reference": input.reference,
        "requester": _stored_requester(input.org, input.requester, scope),
        "preview_sha256": input.preview_sha256,
    }


# ============================================================
# speaker.suppress
# ============================================================


def _identifier_counts(scope: SpeakerScope) -> dict[str, int]:
    return {
        "emails": len(scope.emails),
        "slack_user_ids": len(scope.slack_user_ids),
        "speaker_names": len(scope.speaker_names),
    }


def _titles_of(scope: SpeakerScope, ns: str, choice: str) -> set[str]:
    return {address_sha256(u) for u, c in scope.titles.get(ns, {}).items() if c == choice}


async def _copy_preview(run: SpeakerRun) -> None:
    """The preview record's rows under the erasure's id: the ledger row covers them under
    either authority, and every step reads them as the saga's own. Read a page at a time
    (run hashes RUNS_PAGE rows a read) and written through one `ItemBatch` across
    namespaces, so no read or insert grows with the person's words and small namespaces
    share inserts. Written again by a resume (the rows are keyed). A namespace's record is
    copied only while it is younger than PREVIEW_COPYABLE, so no merge has removed part of
    it; its marker is added last and lands in the insert of its other rows or a later one,
    so a saga that holds the marker holds the namespace's whole record. Copies nothing for
    a scope an earlier build stored, whose selection names every document it erases.
    PreconditionFailedError when neither a record young enough nor the saga's copy holds
    a namespace, since the saga would erase only the edits there."""
    preview_id = run.scope.preview_id
    if not preview_id:
        return
    batch = speaker_items.ItemBatch(run.record)
    for ns in run.scope.namespaces:
        marker = await speaker_items.preview_marker(
            run.org, preview_id, ns, younger_than=speaker_items.PREVIEW_COPYABLE
        )
        if marker is None:
            if await run.values(speaker_items.PREVIEW_NAMESPACE, ns, [""]):
                continue
            raise PreconditionFailedError(_record_lost(ns), reason="preview_stale", namespace=ns)
        for kind in speaker_items.PREVIEW_ROWS:
            limit = speaker_items.RUNS_PAGE if kind == speaker_items.PREVIEW_RUNS else ITEM_PAGE
            after: str | None = None
            while rows := await speaker_items.preview_page(
                run.org, preview_id, kind, ns, after, limit
            ):
                await batch.add(rows)
                if len(rows) < limit:
                    break
                after = rows[-1][2]
        await batch.add([marker])
    await batch.close()
    run.chosen = None


async def step_suppress(run: SpeakerRun) -> int:
    """The preview record copied, an entry per namespace (written again by a resume,
    never revived once removed), then a wait for the sync turns that read the entries
    before they existed. An entry holds the person's upstream ids only once every replica
    reads them (KEEP_OUT_UIDS_MIGRATION, which the confirmation's gate implies): until
    then the step fails, writing nothing, and the saga runs it again."""
    if run.person.uids and not await machines.fleet_at(get_client(), KEEP_OUT_UIDS_MIGRATION):
        raise RuntimeError(machines.ROLLOUT_INCOMPLETE)
    await _copy_preview(run)
    if "matched_ids" not in run.detail:
        run.detail["matched_ids"] = await _matched_ids(run)
        run.detail["upstream_holders"] = await speaker_documents.source_kinds(
            run.org, run.scope.namespaces
        )
    written = 0
    for ns in run.scope.namespaces:
        entry_id = speaker_entries.entry_id_of(run.erasure_id, ns)
        if await entries_store.entry(run.org, ns, entry_id) is not None:
            continue
        cap = settings.erasure_keep_out_max_entries
        if await entries_store.active_count(run.org, ns) >= cap:
            raise SuppressionsFull(ns, cap)
        await entries_store.insert_entry(
            run.org,
            ns,
            entry_id=entry_id,
            erasure_id=run.erasure_id,
            reference=run.reference,
            emails=run.person.emails,
            slack_ids=run.person.slack_ids,
            names=run.person.names,
            title_tokens=run.person.title_tokens,
            uids=run.person.uids,
            retitled=_titles_of(run.scope, ns, "retitle"),
            kept_titles=_titles_of(run.scope, ns, "keep"),
            selected={
                address_sha256(u): tuple(h) for u, h in run.scope.narrowed.get(ns, {}).items()
            },
            decision_reach=("*",) if run.scope.decisions_reach == "org" else run.scope.namespaces,
            include_naming_decisions=run.scope.include_naming_decisions,
            retitle_later=run.scope.retitle_later,
            counts=_identifier_counts(run.scope),
        )
        written += 1
    if "suppressed_at" not in run.detail:
        run.detail["suppressed_at"] = _iso_now()
        await run.save()
    await _wait_for_turns(run)
    return written


async def _matched_ids(run: SpeakerRun) -> list[dict[str, str]]:
    """The upstream ids the preview matched, each as its hash with its kind and the step
    that found it, once each across namespaces: what the receipt lists."""
    seen: dict[tuple[str, str], dict[str, str]] = {}
    for ns in run.scope.namespaces:
        for value in (await run.values(speaker_items.PREVIEW_IDS, ns, [""])).values():
            for i in json.loads(value or "{}").get("ids") or ():
                seen.setdefault((str(i["kind"]), str(i["id_sha256"])), i)
    return [seen[k] for k in sorted(seen)]


async def _wait_for_turns(run: SpeakerRun) -> None:
    running = await speaker_documents.running_turns(run.org, run.scope.namespaces)
    await speaker_documents.wait_turns_end(
        running, deadline=time.monotonic() + turn_wait_max_s(), poll_s=TURN_WAIT_POLL_S
    )


# ============================================================
# Candidates
# ============================================================


def _pages(uris: Sequence[str]) -> list[list[str]]:
    return [list(uris[i : i + PAGE]) for i in range(0, len(uris), PAGE)]


async def _owed(run: SpeakerRun, ns: str) -> list[speaker_documents.OwedHead]:
    try:
        return await speaker_documents.owed_heads(run.org, ns)
    except OwedHeadsTooMany as e:
        raise SpeakerDeliveriesOwed(
            f"more than {speaker_documents.MAX_OWED_HEADS:,} documents of {quoted_name(ns)} "
            "wait for delivery to ClickHouse"
        ) from e


async def candidate_pages(
    run: SpeakerRun, ns: str, *, deleted: bool = False
) -> AsyncIterator[list[str]]:
    """The documents of `ns` a step loads, PAGE at a time: those the preview listed with a
    name selected, then those whose map names the person by email, upstream id or Slack id
    past them (the heads ClickHouse is still owed, then S6 by address, MATCH_PAGE a read).
    In an included mirror, which a preview lists nothing of, only the latter. A listed
    document the admin left out is never loaded. However many documents match, a step
    holds one page, and each is recorded before its write."""
    sel = await run.selection(ns)
    for page in _pages(sorted(u for u, labels in sel.items() if labels)):
        yield page
    owed = {
        h.source_uri
        for h in await _owed(run, ns)
        if h.deleted == deleted and sm.key_basis(run.person, h.keys) in sm.STRONG_BASES
    } - set(sel)
    for page in _pages(sorted(owed)):
        yield page
    after = ""
    while True:
        hits = await speaker_documents.matching_by_hash(
            run.org,
            ns,
            run.person,
            name_only=False,
            deleted=deleted,
            limit=MATCH_PAGE,
            after=after,
        )
        for page in _pages([u for u in hits if u not in sel and u not in owed]):
            yield page
        if len(hits) < MATCH_PAGE:
            return
        after = hits[-1]


async def name_only_count(run: SpeakerRun, ns: str) -> int:
    """The documents of `ns` the preview did not list that name the person by a name
    alone: another person may share it, so they are counted, never erased. A count, read
    to NAME_ONLY_SCAN."""
    listed = set(await run.selection(ns))
    found: set[str] = set()
    for deleted in (False, True):
        found.update(
            await speaker_documents.matching_by_hash(
                run.org,
                ns,
                run.person,
                name_only=True,
                deleted=deleted,
                limit=NAME_ONLY_SCAN + 1,
            )
        )
    found.update(
        h.source_uri
        for h in await _owed(run, ns)
        if sm.key_basis(run.person, h.keys) == "name_only"
    )
    if run.person.names and len(found - listed) < NAME_ONLY_SCAN:
        pending = await speaker_documents.pending_uris(run.org, ns, limit=PENDING_SCAN)
        for deleted in (False, True):
            uris = [p.source_uri for p in pending if p.deleted == deleted]
            uris = [u for u in uris if u not in listed and u not in found]
            for page in _pages(uris):
                load = speaker_documents.load_deleted if deleted else speaker_documents.load_current
                for uri, d in (await load(run.org, ns, page)).items():
                    m = match_turn_map(run.person, d.turn_map, d.text, selected=None)
                    if m.basis == "name_only":
                        found.add(uri)
    return min(len(found - listed), NAME_ONLY_SCAN)


# ============================================================
# Plans
# ============================================================


@dataclass(frozen=True, slots=True)
class Plan:
    m: DocMatch
    retitle_at: datetime | None
    title_kept: bool  # names the person and stays
    new: bool  # found after the preview

    def writes(self) -> bool:
        return bool(self.m.turn_ids or self.m.participants or self.retitle_at is not None)

    def value(self, d: LoadedDoc) -> str:
        return speaker_items.dumps(
            {
                "rev": d.row.revision,
                "turns": len(self.m.turn_ids),
                "participants": len(self.m.participants),
                "retitled": self.retitle_at is not None,
                "new": self.new,
                "removed": list(
                    sm.removed_turn_keys(d.turn_map, d.text, self.m.turn_ids)[:MAX_REMOVED_KEYS]
                ),
            }
        )


def retitling(scope: SpeakerScope) -> bool:
    return scope.retitle_later or any(
        c == "retitle" for docs in scope.titles.values() for c in docs.values()
    )


def _retitle(run: SpeakerRun, ns: str, uri: str, d: LoadedDoc) -> tuple[datetime | None, bool]:
    """(the time a neutral title shows, or None; whether a title that names the person
    stays)."""
    if d.item_type in _SLACK_ITEMS or d.turn_map.kind == "chat":
        return None, False
    if text_names_person(f"{d.row.title} {d.turn_map.topic}", run.person.needles) is None:
        return None, False
    choice = run.scope.titles.get(ns, {}).get(uri)
    if choice == "retitle" or (choice is None and run.scope.retitle_later):
        return speaker_text.neutral_title_time(d.turn_map, d.row.ingested_at), False
    return None, True


def plan_document(
    run: SpeakerRun, ns: str, d: LoadedDoc, sel: Mapping[str, tuple[str, ...]]
) -> Plan | None:
    """What the saga changes in one loaded document, `sel` the namespace's selection
    (`SpeakerRun.selection`); None for a document found after the preview whose only
    match is a name (another person may share it)."""
    new = d.source_uri not in sel
    selected = None if new else frozenset(sel[d.source_uri])
    m = match_turn_map(run.person, d.turn_map, d.text, selected=selected)
    if new and m.basis == "name_only":
        return None
    retitle_at, kept = _retitle(run, ns, d.source_uri, d)
    return Plan(m=m, retitle_at=retitle_at, title_kept=kept, new=new)


def _by_key(rows: Sequence[Item]) -> dict[str, dict[str, Any]]:
    """address -> value of a page of recorded items."""
    return {key: json.loads(value or "{}") for _kind, _ns, key, value in rows}


async def _unheld(run: SpeakerRun, ns: str, by_uri: Mapping[str, Any]) -> list[str]:
    """The addresses of a page the saga did not list as held."""
    held = await run.values("held", ns, list(by_uri))
    return sorted(u for u in by_uri if u not in held)


# ============================================================
# speaker.decisions
# ============================================================


def in_reach(scope: SpeakerScope, key: MemoryKey) -> bool:
    return scope.decisions_reach == "org" or key[0] in scope.namespaces


async def _drop_answer_caches(org: str, namespaces: Collection[str]) -> None:
    """The cached answers that may quote the purged decisions, of every namespace named."""
    names = sorted(set(namespaces))
    if not names:
        return
    await graph_steps.delete_llm_response_cache_by_namespace(org, names)
    await graph_steps.delete_ask_precedents_by_namespace(org, names)
    await graph_steps.delete_code_answers_by_namespace(org, names)
    from server.core import namespace_write_marks

    for ns in names:
        await namespace_write_marks.bump(org, ns, "erasure")


async def _found_for_page(
    run: SpeakerRun, ns: str, sel: Mapping[str, tuple[str, ...]], loaded: Mapping[str, LoadedDoc]
) -> list[speaker_decisions.FoundDecision]:
    runs: dict[str, set[tuple[str, ...]]] = {}
    labels: dict[str, frozenset[str]] = {}
    turn_ids: dict[str, tuple[int, frozenset[int]]] = {}
    for d in loaded.values():
        p = plan_document(run, ns, d, sel)
        # A decision quotes a turn: a document where the person only attends has none,
        # and `speaker.rewrite` takes them off its participants.
        if p is None or not p.m.turn_ids:
            continue
        _matched(runs, labels, turn_ids, d, p.m)
    if not runs:
        return []
    return await speaker_decisions.find_decisions(
        run.org,
        ns,
        runs,
        person_labels=labels,
        person_turn_ids=turn_ids,
        needles=run.person.needles,
        include_naming=run.scope.include_naming_decisions,
    )


def _matched(
    runs: dict[str, set[tuple[str, ...]]],
    labels: dict[str, frozenset[str]],
    turn_ids: dict[str, tuple[int, frozenset[int]]],
    d: LoadedDoc,
    m: DocMatch,
) -> None:
    mine = set(m.turn_ids)
    bodies = [sm.turn_body(d.text, t) for t in d.turn_map.turns if t.turn_id in mine]
    runs[d.source_uri] = sm.quote_runs(bodies)
    labels[d.source_uri] = frozenset(normalize_name(x) for x in m.labels)
    turn_ids[d.source_uri] = (d.row.revision, frozenset(m.turn_ids))


def _wanted(f: speaker_decisions.FoundDecision, include_naming: bool) -> bool:
    return f.quoting or (include_naming and f.naming)


def _revisions(docs: Mapping[str, Mapping[str, Any]]) -> dict[str, int]:
    return {u: int(v.get("rev") or 0) for u, v in docs.items()}


def _since(run: SpeakerRun) -> datetime:
    return _parse_iso(run.detail.get("decisions_started_at")) or run.requested_at


async def _record_decisions(run: SpeakerRun, ns: str) -> set[MemoryKey]:
    """Each in-reach decision of `ns`'s documents that quotes the person (names them too,
    when asked) recorded, a page at a time, and those mined late from a recorded document;
    answers the found keys outside the reach, which stay."""
    sel = await run.selection(ns)
    outside: set[MemoryKey] = set()
    for deleted in (False, True):
        load = speaker_documents.load_deleted if deleted else speaker_documents.load_current
        async for page in candidate_pages(run, ns, deleted=deleted):
            found = await _found_for_page(run, ns, sel, await load(run.org, ns, page))
            keys = {f.key for f in found if _wanted(f, run.scope.include_naming_decisions)}
            outside |= {k for k in keys if not in_reach(run.scope, k)}
            await run.record([decision_item(k) for k in sorted(keys - outside)])
    async for rows in run.recorded("document", ns):
        late = await speaker_decisions.late_edges(
            run.org, ns, _revisions(_by_key(rows)), _since(run)
        )
        await run.record([decision_item(k) for k in sorted(set(late)) if in_reach(run.scope, k)])
    if not run.mirror(ns):
        read_back = await _read_back(run, ns)
        await run.record([decision_item(k) for k in read_back if in_reach(run.scope, k)])
    return outside


async def _read_back(run: SpeakerRun, ns: str) -> list[MemoryKey]:
    """The decisions read back from the descriptions of the changes the person's logins
    authored in `ns`'s history, DECISION_BATCH changes a read: `speaker.code_rows` strips
    those descriptions, and a decision mined from one quotes the person."""
    logins = await run.logins()
    repo = person_rows.citation_repositories(run.org).get(ns) if logins else None
    if repo is None:
        return []
    keys: set[MemoryKey] = set()
    after = 0
    while prs := await speaker_code_rows.authored_changes(
        run.org, ns, logins, after=after, limit=DECISION_BATCH
    ):
        cited = [pr_citation(repo, n) for n in prs]
        keys.update(await speaker_decisions.read_back(run.org, ns, cited))
        if len(prs) < DECISION_BATCH:
            break
        after = prs[-1]
    return sorted(keys)


async def step_decisions(run: SpeakerRun) -> int:
    """Every in-reach decision that quotes the person (names them too, when asked),
    recorded, then purged with every version and copy, DECISION_BATCH recorded keys at a
    time; the cached answers that may quote them dropped. Under replay only the recorded
    keys go: a recompute cannot see purged rows."""
    if "decisions_started_at" not in run.detail:
        # On the clock that stamps an edge's `changed_at`, to its millisecond: an edge
        # written before the step never reads as a late extraction, whose key goes.
        started = await speaker_decisions.edge_clock()
        run.detail["decisions_started_at"] = started.isoformat(timespec="milliseconds")
        await run.save()
    outside: set[MemoryKey] = set()
    if not run.replay:
        for ns in run.namespaces:
            outside |= await _record_decisions(run, ns)
    purged = left = 0
    namespaces = set(run.scope.namespaces)
    async for rows in run.recorded("decision", None, limit=DECISION_BATCH):
        keys = [key_of(key) for _kind, _ns, key, _value in rows]
        left += len(await speaker_decisions.purge(run.org, keys, erasure_id=run.erasure_id))
        purged += len(keys)
        namespaces.update(k[0] for k in keys)
    await _drop_answer_caches(run.org, namespaces)
    if left:
        # Still unconfirmed after the purge's own wait (a busy fence, a content send in
        # flight, a mutation backlog): the step is not done while a recorded key holds
        # rows, and its next run purges the recorded keys again by key.
        raise SpeakerPurgeIncomplete(f"{left} decisions wait for a purge to finish")
    if not run.replay:
        run.counts["decisions_purged"] = purged
        run.counts["decisions_outside_scope"] = len(outside)
    await run.save()
    await _mark_pg_step(run, "speaker.decisions")
    return purged


# ============================================================
# speaker.rewrite
# ============================================================


async def _hold_waits(
    run: SpeakerRun,
    ns: str,
    held: Mapping[str, tuple[int, ...]],
    turns: Mapping[str, int],
    source_names: Mapping[str, str] | None = None,
) -> None:
    if not held:
        return
    await run.record([("held", ns, u, "") for u in sorted(held)])
    await hold_waits.record_waits(
        run.org,
        ns,
        run.erasure_id,
        "speaker",
        dict(held),
        reference=run.reference,
        suppression_entry=speaker_entries.entry_id_of(run.erasure_id, ns),
        turns=dict(turns),
        source_names=dict(source_names or {}),
        reopen_done=True,
    )


async def step_rewrite(run: SpeakerRun) -> int:
    """Each found document rewritten without the person's turns, participants and the
    titles that name them (held ones listed and left), deleted ones removed for good, the
    `document` rule notes that name them retitled, in the scope's namespaces and in each
    mirror the request includes; each listed document whose head no longer holds the
    person recorded as `erased` or `already_removed` (`_record_gone`). Page by page: each
    page's documents are recorded before its writes."""
    written = names = 0
    for ns in run.namespaces:
        held = await legal_holds.held_set(run.org, ns)
        sel = await run.selection(ns)
        if not run.mirror(ns):
            await _record_gone(run, ns, sel)
        async for page in candidate_pages(run, ns):
            written += await _rewrite_page(run, ns, sel, page, held)
        async for page in candidate_pages(run, ns, deleted=True):
            await _remove_deleted(run, ns, sel, page, held)
        if run.mirror(ns):
            continue  # its sources' rules and name-only matches are the home namespace's
        await _retitle_notes(run, ns)
        # While the namespace's selection is the one cached.
        names += await name_only_count(run, ns)
    run.counts["name_only_not_erased"] = min(names, NAME_ONLY_SCAN)
    await run.save()
    await _mark_pg_step(run, "speaker.rewrite")
    return written


async def _record_gone(run: SpeakerRun, ns: str, sel: Mapping[str, tuple[str, ...]]) -> None:
    """Each listed document of `ns` whose head (live, else deleted) holds no selected turn
    of the person any more, or that has no head, recorded once: `already_removed` when no
    revision below its head or restorable head holds a passage of the person the preview
    showed (`speaker_match.gone`), else `erased`, which `speaker.purge_versions` purges
    every version of. A document still holding the person is the rewrite's, whose purge
    takes the versions below."""
    listed = sorted(u for u, labels in sel.items() if labels)
    for page in _pages(listed):
        known = {
            **await run.values("erased", ns, page),
            **await run.values("already_removed", ns, page),
        }
        todo = [u for u in page if u not in known]
        live = await speaker_documents.load_current(run.org, ns, todo)
        deleted = await speaker_documents.load_deleted(
            run.org, ns, [u for u in todo if u not in live]
        )
        heads: dict[str, LoadedDoc | None] = {}
        nows: dict[str, sm.ItemNow | None] = {}
        for uri in todo:
            d = live.get(uri) or deleted.get(uri)
            if d is None:
                heads[uri] = nows[uri] = None
                continue
            m = match_turn_map(run.person, d.turn_map, d.text, selected=frozenset(sel[uri]))
            if m.turn_ids or m.participants:
                continue
            mine = match_turn_map(run.person, d.turn_map, d.text, selected=None)
            heads[uri], nows[uri] = d, sm.item_now(run.org, d.turn_map, d.text, mine)
        if not heads:
            continue
        found = sorted(heads)
        docs = await run.values(speaker_items.PREVIEW_DOC, ns, found)
        runs = await run.values(speaker_items.PREVIEW_RUNS, ns, found)
        copies = await speaker_documents.retained_copies(run.org, ns, heads)
        rows: list[Item] = []
        for uri in found:
            passages = sm.passages_of(
                json.loads(docs.get(uri) or "{}"), json.loads(runs.get(uri) or "{}")
            )
            outcomes = {sm.gone(p, nows[uri], copies[uri]) for p in passages}
            if outcomes <= {"already_removed"}:
                rows.append(("already_removed", ns, uri, ""))
                continue
            d = heads[uri]
            value: dict[str, Any] = {"rev": d.row.revision if d else 0, "deleted": uri in deleted}
            if uri in deleted and d is not None:
                value["doc_id"] = d.row.doc_id
            rows.append(("erased", ns, uri, speaker_items.dumps(value)))
        await run.record(rows)


async def _rewrite_page(
    run: SpeakerRun,
    ns: str,
    sel: Mapping[str, tuple[str, ...]],
    page: Sequence[str],
    held: HeldSet,
) -> int:
    loaded = await speaker_documents.load_current(run.org, ns, page)
    held_docs = await legal_holds.held_documents(run.org, ns, list(loaded), held=held)
    titles: list[Item] = []
    waits: dict[str, tuple[int, ...]] = {}
    wait_turns: dict[str, int] = {}
    plans: list[tuple[LoadedDoc, Plan]] = []
    for uri, d in loaded.items():
        p = plan_document(run, ns, d, sel)
        if p is None:
            continue
        if p.title_kept:
            titles.append(("title_kept", ns, uri, ""))
        if not p.writes():
            continue
        if hold_ids := held_docs.get(uri, ()):
            waits[uri] = hold_ids
            wait_turns[uri] = len(p.m.turn_ids)
            continue
        plans.append((d, p))
    await run.record(titles)
    await _hold_waits(run, ns, waits, wait_turns, {u: loaded[u].source_name for u in waits})
    await _late_quoting(run, ns, plans)
    await run.record([("document", ns, d.source_uri, p.value(d)) for d, p in plans])
    results = await bounded_gather(
        REWRITE_CONCURRENCY, [_rewrite_retrying(run, ns, sel, d, p) for d, p in plans]
    )
    return sum(1 for r in results if r.written)


async def _rewrite_retrying(
    run: SpeakerRun, ns: str, sel: Mapping[str, tuple[str, ...]], d: LoadedDoc, p: Plan
) -> Rewritten:
    """The rewrite, and once more over a fresh head when the head moved since the load."""
    r = await speaker_documents.rewrite_document(
        run.org, ns, d, p.m, p.retitle_at, erasure_id=run.erasure_id, actor=run.actor
    )
    if not r.conflict:
        return r
    fresh = (await speaker_documents.load_current(run.org, ns, [d.source_uri])).get(d.source_uri)
    if fresh is None:
        return r
    again = plan_document(run, ns, fresh, sel)
    if again is None or not again.writes():
        return Rewritten(False, False, fresh.row.revision, 0, 0, False)
    await run.record([("document", ns, fresh.source_uri, again.value(fresh))])
    r = await speaker_documents.rewrite_document(
        run.org, ns, fresh, again.m, again.retitle_at, erasure_id=run.erasure_id, actor=run.actor
    )
    return Rewritten(False, True, r.revision, 0, 0, False) if r.conflict else r


async def _late_quoting(run: SpeakerRun, ns: str, plans: Sequence[tuple[LoadedDoc, Plan]]) -> None:
    """The decisions mined from the planned documents' current text since
    `speaker.decisions` ran: recorded and purged before the rewrites take source claims.
    A purged decision serves no edge, so the read finds only those still stored."""
    runs: dict[str, set[tuple[str, ...]]] = {}
    labels: dict[str, frozenset[str]] = {}
    turn_ids: dict[str, tuple[int, frozenset[int]]] = {}
    for d, p in plans:
        if p.m.turn_ids:
            _matched(runs, labels, turn_ids, d, p.m)
    if not runs:
        return
    found = await speaker_decisions.find_decisions(
        run.org,
        ns,
        runs,
        person_labels=labels,
        person_turn_ids=turn_ids,
        needles=run.person.needles,
        include_naming=run.scope.include_naming_decisions,
    )
    late = sorted(
        {
            f.key
            for f in found
            if _wanted(f, run.scope.include_naming_decisions) and in_reach(run.scope, f.key)
        }
    )
    if not late:
        return
    await run.record([decision_item(k) for k in late])
    # A key left unconfirmed is recorded: the census counts its rows and reopens
    # `speaker.decisions`, which purges it again.
    await speaker_decisions.purge(run.org, late, erasure_id=run.erasure_id)
    await _drop_answer_caches(run.org, {ns, *(k[0] for k in late)})


async def _remove_deleted(
    run: SpeakerRun,
    ns: str,
    sel: Mapping[str, tuple[str, ...]],
    page: Sequence[str],
    held: HeldSet,
) -> int:
    """Each deleted document of a page holding the person's turns: a privacy removal
    record, so no restore brings it back (`speaker.purge_versions` purges it whole). Never
    rewritten: a new live revision would undelete it."""
    loaded = await speaker_documents.load_deleted(run.org, ns, page)
    plans = {
        u: p for u, d in loaded.items() if (p := plan_document(run, ns, d, sel)) and p.writes()
    }
    if not plans:
        return 0
    held_docs = await legal_holds.held_documents(run.org, ns, sorted(plans), held=held)
    waits = {u: held_docs[u] for u in plans if held_docs.get(u)}
    await _hold_waits(
        run,
        ns,
        waits,
        {u: len(plans[u].m.turn_ids) for u in waits},
        {u: loaded[u].source_name for u in waits},
    )
    free = sorted(set(plans) - set(waits))
    await run.record(
        [
            (
                "deleted",
                ns,
                u,
                speaker_items.dumps(
                    {
                        "doc_id": loaded[u].row.doc_id,
                        "rev": loaded[u].row.revision,
                        "turns": len(plans[u].m.turn_ids),
                        "new": plans[u].new,
                    }
                ),
            )
            for u in free
        ]
    )
    if not free:
        return 0
    res = await speaker_documents.remove_deleted(
        run.org, ns, free, erasure_id=run.erasure_id, held=held
    )
    if res.deferred:
        # A hold placed since `held` was read: the holds read now name it, else the step
        # runs again and judges the document anew.
        now = await legal_holds.held_documents(run.org, ns, res.deferred)
        waits = {u: ids for u in res.deferred if (ids := now.get(u, ()))}
        await _hold_waits(
            run,
            ns,
            waits,
            {u: len(plans[u].m.turn_ids) for u in waits},
            {u: loaded[u].source_name for u in waits},
        )
        if unnamed := len(res.deferred) - len(waits):
            raise SpeakerPurgeIncomplete(
                f"{unnamed} deleted documents wait for their legal holds to be read"
            )
    return len(res.removed)


def note_retitle(
    run: SpeakerRun, ns: str, titles: Mapping[str, str]
) -> Callable[[str, str], str | None]:
    """What a `document` rule's note becomes: the new title of a document the erasure
    retitled; "Meeting" (with a recording title's time) for a note that names the person
    while the erasure retitles anything and the admin did not keep that title; else None."""
    kept = _titles_of(run.scope, ns, "keep")
    retitles = retitling(run.scope)

    def answer(address: str, note: str) -> str | None:
        if address in titles:
            return titles[address]
        if not retitles or address_sha256(address) in kept:
            return None
        if text_names_person(note, run.person.needles) is None:
            return None
        m = _TRAILING_UTC.search(note)
        return f"Meeting · {m[1]} UTC" if m else "Meeting"

    return answer


async def _retitled_titles(run: SpeakerRun, ns: str) -> dict[str, str]:
    """address -> head title of each document of `ns` the saga retitled and did not list
    as held, read a page of recorded documents at a time."""
    titles: dict[str, str] = {}
    async for rows in run.recorded("document", ns):
        docs = _by_key(rows)
        retitled = {u: v for u, v in docs.items() if v.get("retitled")}
        unheld = await _unheld(run, ns, retitled)
        titles.update(await speaker_documents.head_titles(run.org, ns, unheld))
    return titles


async def _retitle_notes(run: SpeakerRun, ns: str) -> int:
    """The notes of the namespace's `document` exclusion rules that name the person: the
    title of the document each excluded, which a purge left as the one copy of it."""
    titles = await _retitled_titles(run, ns)
    return await source_rules.retitle_document_notes(run.org, ns, note_retitle(run, ns, titles))


async def note_residue(run: SpeakerRun, ns: str) -> int:
    """The notes `_retitle_notes` would still change, read under the governance lease
    without a write."""
    retitle = note_retitle(run, ns, await _retitled_titles(run, ns))
    left = 0

    def count(address: str, note: str) -> str | None:
        nonlocal left
        new = retitle(address, note)
        if new is not None and new != note:
            left += 1
        return None

    await source_rules.retitle_document_notes(run.org, ns, count)
    return left


# ============================================================
# speaker.code_rows
# ============================================================


async def step_code_rows(run: SpeakerRun) -> int:
    """The code plane's rows of the person's code-host logins in each scope namespace
    written again without their text, every version still holding it deleted
    (`speaker_code_rows.strip_text_rows`): a change keeps its number, files and merge
    commit. The keep-out entries blank the text of every later sync of their rows. Run
    again, it finds nothing left."""
    logins = await run.logins()
    stripped = 0
    for ns in run.scope.namespaces if logins else ():
        stripped += await speaker_code_rows.strip_text_rows(run.org, ns, logins)
    holders = run.detail.setdefault("upstream_holders", [])
    if logins and sm.CODE_HOST_KIND not in holders:
        holders.append(sm.CODE_HOST_KIND)
        holders.sort()
    if stripped:
        run.counts["code_rows_stripped"] = run.counts.get("code_rows_stripped", 0) + stripped
    await run.save()
    return stripped


# ============================================================
# speaker.purge_versions
# ============================================================


async def _held_since(
    run: SpeakerRun, ns: str, part: Sequence[str], by_uri: Mapping[str, Mapping[str, Any]]
) -> set[str]:
    """The addresses of `part` a hold placed since the rewrite covers, listed and left."""
    if not part:
        return set()
    held = await legal_holds.held_set(run.org, ns)
    newly = await legal_holds.held_documents(run.org, ns, list(part), held=held)
    newly = {u: ids for u, ids in newly.items() if ids}
    if newly:
        await _hold_waits(run, ns, newly, {u: int(by_uri[u].get("turns") or 0) for u in newly})
    return set(newly)


def _count_documents(
    out: dict[str, int],
    docs: Mapping[str, Mapping[str, Any]],
    unheld: Sequence[str],
    heads: Mapping[str, int],
) -> None:
    """The counts of a page's unheld documents whose head is above the revision recorded."""
    for uri in unheld:
        v = docs[uri]
        if heads.get(uri, -1) <= int(v.get("rev") or 0):
            continue
        out["documents_rewritten"] += 1
        out["turns_removed"] += int(v.get("turns") or 0)
        out["titles_rewritten"] += int(bool(v.get("retitled")))
        out["found_after_preview"] += int(bool(v.get("new")))


async def step_purge_versions(run: SpeakerRun) -> int:
    """Every version below each rewritten head, every version of each deleted document
    removed and of each listed document recorded `erased`, a page of recorded documents
    (PURGE_BATCH) at a time, in the scope's namespaces and the mirrors included; a hold
    placed since the rewrite wins. A mirror's documents are counted on its line."""
    purged = 0
    batch = speaker_decisions.PURGE_BATCH
    counts = dict.fromkeys(
        (
            "documents_rewritten",
            "turns_removed",
            "titles_rewritten",
            "found_after_preview",
            "titles_kept",
            "deleted_documents_purged",
            "already_removed",
            "copies_purged",
        ),
        0,
    )
    lines: dict[str, int] = {}
    for ns in run.namespaces:
        scope_counts = counts
        if run.mirror(ns):
            counts = dict.fromkeys(scope_counts, 0)
        async for rows in run.recorded("document", ns, limit=batch):
            docs = _by_key(rows)
            live = await _unheld(run, ns, docs)
            heads = await speaker_documents.version_heads(run.org, ns, live)
            part = [u for u in live if u in heads]
            newly = await _held_since(run, ns, part, docs)
            res = await speaker_documents.purge_older_versions(
                run.org,
                ns,
                {u: heads[u] for u in part if u not in newly},
                pass_id=run.erasure_id,
                actor=run.actor,
            )
            if res.left:
                raise SpeakerPurgeIncomplete(
                    f"{len(res.left)} documents wait for a purge to finish"
                )
            purged += len(res.done)
            _count_documents(counts, docs, [u for u in live if u not in newly], heads)
        async for rows in run.recorded("deleted", ns, limit=batch):
            deleted = _by_key(rows)
            gone = await _unheld(run, ns, deleted)
            newly = await _held_since(run, ns, gone, deleted)
            res = await speaker_documents.purge_deleted(
                run.org,
                ns,
                {u: str(deleted[u].get("doc_id") or "") for u in gone if u not in newly},
                erasure_id=run.erasure_id,
                actor=run.actor,
            )
            if res.left:
                raise SpeakerPurgeIncomplete(
                    f"{len(res.left)} deleted documents wait for a purge to finish"
                )
            purged += len(res.done)
            counts["deleted_documents_purged"] += sum(1 for u in gone if u not in newly)
        async for rows in run.recorded("title_kept", ns):
            counts["titles_kept"] += len(rows)
        async for rows in run.recorded("erased", ns, limit=batch):
            done, erased = await _purge_erased(run, ns, _by_key(rows))
            purged += done
            counts["copies_purged"] += erased
        async for rows in run.recorded("already_removed", ns):
            counts["already_removed"] += len(rows)
        if counts is not scope_counts:
            lines[ns] = counts["documents_rewritten"] + counts["deleted_documents_purged"]
            counts = scope_counts
    # The recorded keys are read again, not carried from speaker.decisions: a resume can
    # start at this step in another process, and the ledger's detail does not grow with
    # the person's decisions.
    namespaces = set(run.scope.namespaces)
    async for rows in run.recorded("decision", None):
        namespaces.update(ns for _kind, ns, _key, _value in rows)
    await _drop_answer_caches(run.org, namespaces)
    run.counts.update(counts)
    if lines:
        run.detail["mirror_lines"] = lines
    await run.save()
    await _mark_pg_step(run, "speaker.purge_versions")
    return purged


async def _purge_erased(
    run: SpeakerRun, ns: str, erased: Mapping[str, Mapping[str, Any]]
) -> tuple[int, int]:
    """Every version of a page of `erased` documents, whose head no longer holds the
    person while a copy may: below a live head, every row of one read with no head, and a
    deleted head removed for good with every version. A hold placed since wins. (the
    addresses purged, the documents erased: those no hold keeps)."""
    free = await _unheld(run, ns, erased)
    newly = await _held_since(run, ns, free, erased)
    free = [u for u in free if u not in newly]
    gone = {u: str(erased[u].get("doc_id") or "") for u in free if erased[u].get("deleted")}
    rest = [u for u in free if u not in gone]
    heads = await speaker_documents.version_heads(run.org, ns, rest)
    results = [
        await speaker_documents.purge_older_versions(
            run.org,
            ns,
            {u: heads[u] for u in rest if u in heads},
            pass_id=run.erasure_id,
            actor=run.actor,
        ),
        await speaker_documents.purge_headless(
            run.org,
            ns,
            [u for u in rest if u not in heads],
            pass_id=run.erasure_id,
            actor=run.actor,
        ),
    ]
    if gone:
        held = await legal_holds.held_set(run.org, ns)
        res = await speaker_documents.remove_deleted(
            run.org, ns, sorted(gone), erasure_id=run.erasure_id, held=held
        )
        if res.deferred:
            raise SpeakerPurgeIncomplete(
                f"{len(res.deferred)} deleted documents wait for their legal holds to be read"
            )
        results.append(
            await speaker_documents.purge_deleted(
                run.org, ns, gone, erasure_id=run.erasure_id, actor=run.actor
            )
        )
    if left := sum(len(r.left) for r in results):
        raise SpeakerPurgeIncomplete(f"{left} documents wait for a purge to finish")
    return sum(len(r.done) for r in results), len(free)


async def _mark_pg_step(run: SpeakerRun, name: str) -> None:
    """Under Postgres, the step's mark once its last Postgres write committed: a restore
    taken after it skips the step, one taken before runs it again."""
    if not pg.enabled():
        return
    async with pg.transaction() as conn:
        await pg_ledger.mark_step(conn, run.org, run.erasure_id, name)


# ============================================================
# speaker.receipts
# ============================================================


async def receipt_scope(run: SpeakerRun) -> tuple[list[str], list[str]]:
    """(namespaces, spellings) of `speaker.receipts`. The namespaces: the stored scope's
    and every mirror they have had, a deleted one included, since a private receipt of a
    mirrored item is filed under the mirror's name. The spellings: the values those
    namespaces' receipts, ledger rows and spend rollup rows name the person by, lower-cased,
    less each address that names a Loom principal (`aliases.held_by_loom_principal`), whose
    rows only a user erasure takes. Every address is checked before the step sends a
    statement, once per run (`run.principals`), and a check that cannot be read raises, so
    the step never runs on a partial list."""
    from server.erasure.app.saga_steps import mirrors_of  # it imports this module

    mirrors = await mirrors_of(run.org, list(run.scope.namespaces))
    namespaces = list(dict.fromkeys([*run.scope.namespaces, *mirrors]))
    values = await steps_ledgers.speaker_values(
        run.org, namespaces, emails=run.person.emails, slack_ids=run.person.slack_ids
    )
    unmapped, addresses = sm.receipt_spellings(run.person, values)
    for a in sorted(addresses - run.principals.keys()):
        run.principals[a] = await aliases.held_by_loom_principal(run.org, a)
    return namespaces, sorted(unmapped | {a for a in addresses if not run.principals[a]})


async def step_receipts(run: SpeakerRun) -> int:
    """The receipts that name the person by an identifier that is no Loom user id, and
    their ledger rows scrubbed (`SPEAKER_RECEIPT_SQL`, `SPEAKER_EVENT_SQL`). A person found
    only by a transcript name, or only by a Loom principal's address, has no spelling:
    nothing is sent."""
    namespaces, spellings = await receipt_scope(run)
    if not spellings:
        return 0
    deleted = await steps_ledgers.delete_speaker_receipts(run.org, namespaces, spellings)
    return deleted + await steps_memory.scrub_speaker_events(run.org, namespaces, spellings)


# ============================================================
# verify.residue
# ============================================================


def returned_turns(d: LoadedDoc, item: Mapping[str, Any] | None, *, skip: frozenset[int]) -> int:
    """The head turns, outside `skip`, whose hash a recorded removal holds: a removed turn
    back under a label the match no longer ties to the person."""
    if not item:
        return 0
    removed = set(item.get("removed") or ())
    if not removed:
        return 0
    return sum(1 for t in d.turn_map.turns if t.turn_id not in skip and _turn_key(d, t) in removed)


def _turn_key(d: LoadedDoc, t: Turn) -> str:
    """The key `removed_turn_keys` records for one turn."""
    return sm.turn_sha256(t.speaker, sm.turn_body(d.text, t))[: sm.REMOVED_KEY_CHARS]


def _bump(out: dict[str, int], key: str, n: int) -> None:
    if n:
        out[key] = out.get(key, 0) + n


async def speaker_residue(run: SpeakerRun) -> dict[str, int]:
    """What the saga left, per census key, held documents skipped: turns, participants
    and titles still in a head, versions below a rewritten head, restorable deleted
    documents, late or recorded decisions still stored, rule notes still naming the
    person, receipts, ledger rows and spend rollup rows still naming them. Decision
    statements: a short count passes an erasure with rows live. Every list is read a page
    at a time."""
    with decision_reads():
        return await _speaker_residue(run)


def _live_residue(
    out: dict[str, int],
    run: SpeakerRun,
    ns: str,
    sel: Mapping[str, tuple[str, ...]],
    d: LoadedDoc,
    item: Mapping[str, Any] | None,
) -> None:
    p = plan_document(run, ns, d, sel)
    skip = frozenset(p.m.turn_ids) if p is not None else frozenset()
    _bump(out, "loom.discussion_turns", returned_turns(d, item, skip=skip))
    if p is None:
        return
    _bump(out, "loom.discussion_turns", len(p.m.turn_ids) + len(p.m.participants))
    _bump(out, "loom.documents", int(p.retitle_at is not None and _titled(d, p)))


async def _unrecorded(run: SpeakerRun, ns: str, kind: str, page: Sequence[str]) -> list[str]:
    """The addresses of a candidate page the saga neither recorded as `kind` nor listed
    as held."""
    known = {**await run.values(kind, ns, page), **await run.values("held", ns, page)}
    return [u for u in page if u not in known]


async def _speaker_residue(run: SpeakerRun) -> dict[str, int]:
    out: dict[str, int] = {}
    for ns in run.namespaces:
        sel = await run.selection(ns)
        # A decision mined from documents on two pages is one residue row.
        late: set[MemoryKey] = set()
        async for rows in run.recorded("document", ns):
            docs = _by_key(rows)
            unheld = await _unheld(run, ns, docs)
            for page in _pages(unheld):
                for uri, d in (await speaker_documents.load_current(run.org, ns, page)).items():
                    _live_residue(out, run, ns, sel, d, docs[uri])
            below = await speaker_documents.version_heads(run.org, ns, unheld)
            for table, n in (await speaker_documents.version_residue(run.org, ns, below)).items():
                _bump(out, f"versions:{table}", n)
            found = await speaker_decisions.late_edges(run.org, ns, _revisions(docs), _since(run))
            late.update(k for k in found if in_reach(run.scope, k))
        _bump(out, "loom.decision_sources", len(late))
        async for page in candidate_pages(run, ns):
            rest = await _unrecorded(run, ns, "document", page)
            for d in (await speaker_documents.load_current(run.org, ns, rest)).values():
                _live_residue(out, run, ns, sel, d, None)
        async for rows in run.recorded("deleted", ns):
            deleted = _by_key(rows)
            unheld_deleted = {
                u: str(deleted[u].get("doc_id") or "") for u in await _unheld(run, ns, deleted)
            }
            for key, n in (
                await speaker_documents.deleted_residue(run.org, ns, unheld_deleted)
            ).items():
                _bump(out, key, n)
        async for page in candidate_pages(run, ns, deleted=True):
            fresh = await _unrecorded(run, ns, "deleted", page)
            for d in (await speaker_documents.load_deleted(run.org, ns, fresh)).values():
                p = plan_document(run, ns, d, sel)
                if p is not None and (p.m.turn_ids or p.m.participants):
                    _bump(out, "loom.documents", 1)
        async for rows in run.recorded("erased", ns):
            erased = _by_key(rows)
            free = await _unheld(run, ns, erased)
            gone = {u: str(erased[u].get("doc_id") or "") for u in free if erased[u].get("deleted")}
            rest = [u for u in free if u not in gone]
            for table, n in (await speaker_documents.erased_residue(run.org, ns, rest)).items():
                _bump(out, f"versions:{table}", n)
            for key, n in (await speaker_documents.deleted_residue(run.org, ns, gone)).items():
                _bump(out, key, n)
        if not run.mirror(ns):
            _bump(out, "notes:loom.knowledge_source_rules", await note_residue(run, ns))
    async for rows in run.recorded("decision", None, limit=DECISION_BATCH):
        keys = [key_of(key) for _kind, _ns, key, _value in rows]
        for key, n in (await speaker_decisions.residue(run.org, keys)).items():
            _bump(out, key, n)
    namespaces, spellings = await receipt_scope(run)
    counted = await steps_ledgers.count_speaker_rows(run.org, namespaces, spellings)
    for table, n in counted.items():
        _bump(out, table if table in steps_ledgers.RECEIPT_TABLES else f"events:{table}", n)
    code = await speaker_code_rows.count_code_rows(
        run.org, run.scope.namespaces, await run.logins()
    )
    for table, n in code.items():
        _bump(out, table, n)
    return out


def _titled(d: LoadedDoc, p: Plan) -> bool:
    """Whether a neutral title is still due: the head's title is not the one it gets."""
    if p.retitle_at is None:
        return False
    return d.row.title != speaker_text.NEUTRAL_TITLE.format(p.retitle_at)


async def step_verify(run: SpeakerRun, holder: dict[str, Any]) -> int:
    """The census, once every write that read the entries before `speaker.suppress`, and
    every extraction that read a page before its rewrite, has landed."""
    from server.erasure.app.saga_steps import ErasureResidueError  # it imports this module

    suppressed = _parse_iso(run.detail.get("suppressed_at"))
    if suppressed is not None:
        left = (suppressed + timedelta(seconds=SETTLE_S) - naive_utc_now()).total_seconds()
        if left > 0:
            await asyncio.sleep(left)
    await _wait_for_turns(run)
    per_table = await speaker_residue(run)
    holder["per_table"] = per_table
    holder["count"] = sum(per_table.values())
    holder["verified_at"] = datetime.now(UTC).replace(tzinfo=None)
    if holder["count"]:
        raise ErasureResidueError(per_table)
    return 0


SpeakerStep = tuple[str, Callable[[SpeakerRun], Awaitable[int]]]
# Names are stored in steps_completed: renaming one reruns it.
SPEAKER_STEPS: tuple[SpeakerStep, ...] = (
    ("speaker.suppress", step_suppress),
    ("speaker.decisions", step_decisions),
    ("speaker.rewrite", step_rewrite),
    ("speaker.code_rows", step_code_rows),
    ("speaker.receipts", step_receipts),
    ("speaker.purge_versions", step_purge_versions),
)


async def replay_steps(
    org: str,
    erasure_id: str,
    scope_value: str,
    row: RequestRow,
    steps: Sequence[tuple[str, Any]],
) -> None:
    """`steps` of a completed speaker saga again after a restore, under its claim: the
    entries written again, exactly the recorded decisions purged, every recorded head
    rewritten if it holds the person again, the person's code rows stripped again,
    versions below each recorded head purged."""
    from server.erasure.app.saga_steps import ErasureStepError
    from server.erasure.store import mutations as erasure_mutations

    async with saga_claim(org, erasure_id):
        run = await start_run(org, erasure_id, scope_value, row, replay=True)

        async def save() -> None:
            row["detail"] = json.dumps(run.detail, sort_keys=True, separators=(",", ":"))

        run.save = save
        for name, step in steps:
            with erasure_mutations.step_scope(name):
                try:
                    await step(run)
                except Exception as e:  # any step error is reported as that step's
                    raise ErasureStepError(name, e) from e


# ============================================================
# Decisions mined from a held document
# ============================================================


def _meta(d: LoadedDoc) -> ItemMeta:
    return ItemMeta(
        item_id=d.source_uri,
        address=d.source_uri,
        item_type=d.item_type,
        item_time=d.item_time,
        title=d.row.title,
        topic=d.turn_map.topic,
    )


def _item(d: LoadedDoc) -> DiscussionItem:
    return DiscussionItem(_meta(d), d.row.title, d.text, d.turn_map, {})


async def _discussion_head(org: str, namespace: str, source_uri: str) -> bool:
    """Whether the document's head is a live meeting or chat."""
    facts = (await document_state.head_facts(org, namespace, [source_uri])).get(source_uri)
    return facts is not None and not facts.deleted and bool(discussion_kind(facts.metadata))


async def after_mined(org: str, namespace: str, source_uri: str) -> int:
    """The decisions just mined from a held discussion document that quote a person an
    entry of the namespace keeps out: memory is not held, so they go now. Their keys are
    written on the document's wait row first, and the keys that row names already, which
    an earlier purge left unconfirmed and no read finds again, are purged with them.
    SpeakerPurgeIncomplete when a key is still unconfirmed: the mining try fails, and the
    next one, or the release, purges the row's keys again. 0, with one keyed read, in a
    namespace with no entry; 0 for a head that is absent, deleted or no meeting or chat,
    also when the entries cannot be read (SuppressionUnreadable only for a meeting or
    chat)."""
    try:
        sup = await suppression.suppressor(org, namespace)
    except suppression.SuppressionUnreadable:
        if not await _discussion_head(org, namespace, source_uri):
            return 0
        raise
    if not sup.entries or not await _discussion_head(org, namespace, source_uri):
        return 0
    d = (await speaker_documents.load_current(org, namespace, [source_uri])).get(source_uri)
    if d is None:
        return 0
    address = address_sha256(source_uri)
    hold_ids: tuple[int, ...] | None = None
    found: list[tuple[SuppressionEntry, set[MemoryKey], int]] = []
    for hit in sup.hits(_item(d)):
        m = match_turn_map(hit.person, d.turn_map, d.text, selected=hit.selected_for(address))
        if not m.turn_ids:
            continue
        if hold_ids is None:
            held = await legal_holds.held_set(org, namespace)
            hold_ids = (
                ()
                if held.empty()
                else (
                    await legal_holds.held_documents(org, namespace, [source_uri], held=held)
                ).get(source_uri, ())
            )
        if not hold_ids:
            return 0
        se = await speaker_entries.entry(org, namespace, hit.entry_id)
        if se is not None:
            found.append((se, await _in_reach(org, namespace, d, m, se), len(m.turn_ids)))
    keys: set[MemoryKey] = set()
    left: set[MemoryKey] = set()
    for se, mine, turns in found:
        recorded = await hold_waits.waiting_decision_keys(org, namespace, se.erasure_id, source_uri)
        if mine:
            await hold_waits.record_waits(
                org,
                namespace,
                se.erasure_id,
                "speaker",
                {source_uri: hold_ids or ()},
                reference=se.reference,
                suppression_entry=se.entry_id,
                turns={source_uri: turns},
                source_names={source_uri: d.source_name},
                reopen_done=True,
                decision_keys={source_uri: [key_text(k) for k in mine]},
            )
        if wanted := mine | {key_of(k) for k in recorded}:
            left.update(
                await speaker_decisions.purge(org, sorted(wanted), erasure_id=se.erasure_id)
            )
            keys |= wanted
    if keys:
        await _drop_answer_caches(org, {namespace, *(k[0] for k in keys)})
    if left:
        raise SpeakerPurgeIncomplete(f"{len(left)} decisions wait for a purge to finish")
    return len(keys)


async def _in_reach(
    org: str, namespace: str, d: LoadedDoc, m: DocMatch, se: SuppressionEntry
) -> set[MemoryKey]:
    """The decisions mined from `d` that the entry's erasure purges: quoting the person
    (naming them too, when it asked), each in a namespace of its reach."""
    return {
        f.key
        for f in await _found_for_entry(org, namespace, d, m, se)
        if _wanted(f, bool(se.include_naming_decisions)) and se.reaches(f.key[0])
    }


async def _found_for_entry(
    org: str, namespace: str, d: LoadedDoc, m: DocMatch, se: SuppressionEntry
) -> list[speaker_decisions.FoundDecision]:
    runs: dict[str, set[tuple[str, ...]]] = {}
    labels: dict[str, frozenset[str]] = {}
    turn_ids: dict[str, tuple[int, frozenset[int]]] = {}
    _matched(runs, labels, turn_ids, d, m)
    return await speaker_decisions.find_decisions(
        org,
        namespace,
        runs,
        person_labels=labels,
        person_turn_ids=turn_ids,
        needles=se.person.needles,
        include_naming=bool(se.include_naming_decisions),
    )


# ============================================================
# Release runner
# ============================================================


def _release_retitle(se: SuppressionEntry, d: LoadedDoc) -> datetime | None:
    address = address_sha256(d.source_uri)
    if d.item_type in _SLACK_ITEMS or d.turn_map.kind == "chat" or address in se.kept_titles:
        return None
    if not (se.retitle_later or address in se.retitled):
        return None
    if text_names_person(f"{d.row.title} {d.turn_map.topic}", se.person.needles) is None:
        return None
    return speaker_text.neutral_title_time(d.turn_map, d.row.ingested_at)


async def erase_released(
    org: str,
    namespace: str,
    docs: Sequence[str],
    *,
    erasure_id: str,
    rows: Sequence[dict[str, Any]],
) -> None:
    """The speaker erasure of documents a released hold kept: their decisions that quote
    the person purged, the live heads rewritten, the deleted ones removed for good, the
    versions below purged. ReleaseLeft for those still held, conflicted twice, leaky,
    still holding the person, or with a decision not confirmed purged. Decision
    statements: a short read reports a document erased with the person still stored."""
    with decision_reads():
        await _erase_released(org, namespace, docs, erasure_id=erasure_id, rows=rows)


async def _erase_released(
    org: str,
    namespace: str,
    docs: Sequence[str],
    *,
    erasure_id: str,
    rows: Sequence[dict[str, Any]],
) -> None:
    entry_id = str(rows[0].get("suppression_entry") or "") if rows else ""
    if not entry_id:
        return
    se = await speaker_entries.entry(org, namespace, entry_id)
    if se is None:
        # A namespace erasure removed the entry with the namespace's documents. The keys
        # the rows name may lie in other namespaces of the entry's reach: they still go.
        await _purge_recorded(org, namespace, erasure_id, rows)
        return
    row_of = {str(r["source_uri"]): r for r in rows}
    left: set[str] = set()
    removed: dict[str, frozenset[str]] = {}
    clean: list[str] = []
    for page in _pages(list(docs)):
        loaded = await speaker_documents.load_current(org, namespace, page)
        tomb = await speaker_documents.load_deleted(
            org, namespace, [u for u in page if u not in loaded]
        )
        held = await legal_holds.held_set(org, namespace)
        newly = await legal_holds.held_documents(
            org, namespace, sorted({*loaded, *tomb}), held=held
        )
        left |= {u for u, ids in newly.items() if ids}
        for uri, d in loaded.items():
            if uri in left:
                continue
            m = match_turn_map(
                se.person, d.turn_map, d.text, selected=se.selected_for(address_sha256(uri))
            )
            retitle_at = _release_retitle(se, d)
            if not await _release_decisions(org, namespace, se, erasure_id, row_of.get(uri), d, m):
                left.add(uri)
                continue
            if m.turn_ids or m.participants or retitle_at is not None:
                removed[uri] = frozenset(sm.removed_turn_keys(d.turn_map, d.text, m.turn_ids))
                r = await speaker_documents.rewrite_document(
                    org,
                    namespace,
                    d,
                    m,
                    retitle_at,
                    erasure_id=erasure_id,
                    actor=speaker_text.SPEAKER_ERASURE_ACTOR,
                )
                if r.conflict:
                    r = await _release_again(org, namespace, uri, se, erasure_id)
                if r.conflict or r.leaked:
                    left.add(uri)
                    continue
            clean.append(uri)
        free = {u: d for u, d in tomb.items() if u not in left}
        left |= await _release_deleted(
            org, namespace, se, free, held=held, erasure_id=erasure_id, row_of=row_of
        )
        for uri in page:
            # A document purged whole since: only the keys its row names are left to purge.
            if uri not in loaded and uri not in tomb and uri not in left:
                if not await _release_decisions(org, namespace, se, erasure_id, row_of.get(uri)):
                    left.add(uri)
    below = await speaker_documents.version_heads(
        org, namespace, [u for u in clean if u not in left]
    )
    res = await speaker_documents.purge_older_versions(
        org, namespace, below, pass_id=erasure_id, actor=speaker_text.SPEAKER_ERASURE_ACTOR
    )
    left |= set(res.left)
    left |= await document_residue(org, namespace, se, [u for u in clean if u not in left], removed)
    if left:
        raise hold_waits.ReleaseLeft(sorted(left))


async def _release_deleted(
    org: str,
    namespace: str,
    se: SuppressionEntry,
    tomb: Mapping[str, LoadedDoc],
    *,
    held: HeldSet,
    erasure_id: str,
    row_of: Mapping[str, dict[str, Any]],
) -> set[str]:
    """The deleted documents of a release page that hold the person: their decisions
    purged, then each removed for good. Answers the addresses left: a decision not
    confirmed gone, a hold the removal found, rows a purge left."""
    left: set[str] = set()
    gone: dict[str, str] = {}
    for uri, d in tomb.items():
        m = match_turn_map(
            se.person, d.turn_map, d.text, selected=se.selected_for(address_sha256(uri))
        )
        if not await _release_decisions(org, namespace, se, erasure_id, row_of.get(uri), d, m):
            left.add(uri)
        elif m.turn_ids or m.participants:
            gone[uri] = d.row.doc_id
    if gone:
        removal = await speaker_documents.remove_deleted(
            org, namespace, sorted(gone), erasure_id=erasure_id, held=held
        )
        # A hold the removal found keeps the document restorable: it waits on.
        left |= set(removal.deferred)
        gone = {u: doc_id for u, doc_id in gone.items() if u not in left}
    if gone:
        res = await speaker_documents.purge_deleted(
            org, namespace, gone, erasure_id=erasure_id, actor=speaker_text.SPEAKER_ERASURE_ACTOR
        )
        left |= set(res.left)
        residue = await speaker_documents.deleted_residue(org, namespace, gone)
        if any(residue.values()):
            left |= set(gone) - set(res.done)
    return left


async def _release_again(
    org: str, namespace: str, uri: str, se: SuppressionEntry, erasure_id: str
) -> Rewritten:
    fresh = (await speaker_documents.load_current(org, namespace, [uri])).get(uri)
    if fresh is None:
        return Rewritten(False, False, 0, 0, 0, False)
    m = match_turn_map(
        se.person, fresh.turn_map, fresh.text, selected=se.selected_for(address_sha256(uri))
    )
    retitle_at = _release_retitle(se, fresh)
    if not (m.turn_ids or m.participants or retitle_at is not None):
        return Rewritten(False, False, fresh.row.revision, 0, 0, False)
    return await speaker_documents.rewrite_document(
        org,
        namespace,
        fresh,
        m,
        retitle_at,
        erasure_id=erasure_id,
        actor=speaker_text.SPEAKER_ERASURE_ACTOR,
    )


async def _release_decisions(
    org: str,
    namespace: str,
    se: SuppressionEntry,
    erasure_id: str,
    row: dict[str, Any] | None,
    d: LoadedDoc | None = None,
    m: DocMatch | None = None,
) -> bool:
    """The decisions of a released document purged: the in-reach ones that quote the
    person in `d` (matched as `m`), and those its wait row names, which a purge before
    left unconfirmed (their heads gone, so no read finds them). The found keys are written
    on the row before the purge. Whether every one was confirmed: until then the caller
    keeps the text and the row waits."""
    found = await _in_reach(org, namespace, d, m, se) if d and m and m.turn_ids else set()
    if row is not None:
        await hold_waits.note_decision_keys(row, [key_text(k) for k in found])
    return not await _purge_keys(org, namespace, found | _recorded(row), erasure_id=erasure_id)


def _recorded(row: Mapping[str, Any] | None) -> set[MemoryKey]:
    """The decision keys a wait row names."""
    return {key_of(k) for k in row.get("decision_keys") or ()} if row is not None else set()


async def _purge_keys(
    org: str, namespace: str, keys: set[MemoryKey], *, erasure_id: str
) -> set[MemoryKey]:
    """`keys` purged and the cached answers of their namespaces dropped: the keys still
    unconfirmed."""
    if not keys:
        return set()
    left = await speaker_decisions.purge(org, sorted(keys), erasure_id=erasure_id)
    await _drop_answer_caches(org, {namespace, *(k[0] for k in keys)})
    return set(left)


async def _purge_recorded(
    org: str, namespace: str, erasure_id: str, rows: Sequence[Mapping[str, Any]]
) -> None:
    """The decision keys `rows` name purged. ReleaseLeft naming each row a key of which is
    still unconfirmed."""
    by_uri = {str(r["source_uri"]): _recorded(r) for r in rows}
    keys: set[MemoryKey] = set().union(*by_uri.values())
    if left := await _purge_keys(org, namespace, keys, erasure_id=erasure_id):
        raise hold_waits.ReleaseLeft(sorted(u for u, ks in by_uri.items() if ks & left))


async def document_residue(
    org: str,
    namespace: str,
    se: SuppressionEntry,
    uris: Sequence[str],
    removed: Mapping[str, frozenset[str]],
) -> set[str]:
    """The addresses of `uris` whose head still holds the person (a turn, a participant,
    a title, or a removed turn's hash), or a row below its head."""
    out: set[str] = set()
    for page in _pages(list(uris)):
        loaded = await speaker_documents.load_current(org, namespace, page)
        for uri, d in loaded.items():
            m = match_turn_map(
                se.person, d.turn_map, d.text, selected=se.selected_for(address_sha256(uri))
            )
            if m.turn_ids or m.participants or _release_retitle(se, d) is not None:
                out.add(uri)
                continue
            gone = removed.get(uri, frozenset())
            if gone and any(_turn_key(d, t) in gone for t in d.turn_map.turns):
                out.add(uri)
        below = await speaker_documents.version_heads(
            org, namespace, [u for u in loaded if u not in out]
        )
        if below:
            by_table = await speaker_documents.version_residue(org, namespace, below)
            if any(by_table.values()):
                out |= set(below)
    return out


# ============================================================
# Removal requests an erasure answers
# ============================================================


async def after_saga(org: str, erasure_id: str) -> None:
    """A completed speaker saga, its completed row written, resolves the removal requests
    taken for it, or records on them that it completed while documents wait on a legal
    hold (`removal_requests.after_saga`). The saga stays completed whatever this does."""
    try:
        await removal_requests.after_saga(org, erasure_id)
    except Exception as e:  # noqa: BLE001 — a completed erasure never fails on its request
        log.warning("erasure %s: removal requests not finished: %s", erasure_id, type(e).__name__)
        degradations.partial("erasure", "removal_request_unfinished", e)


async def after_abandoned(org: str, erasure_id: str) -> None:
    """A speaker saga the recovery worker abandoned hands the removal requests taken for
    it back to their assignees (`removal_requests.after_abandoned`). The abandonment
    stands whatever this does."""
    try:
        handed = await removal_requests.after_abandoned(org, erasure_id)
    except Exception as e:  # noqa: BLE001 — the abandonment is recorded whatever its requests do
        log.warning(
            "erasure %s: removal requests not handed back: %s", erasure_id, type(e).__name__
        )
        pass_context.note_failure(e, "erasure.removal_requests")
        return
    if handed:
        log.info("erasure %s abandoned: %d removal requests handed back", erasure_id, handed)


hold_waits.RELEASE_RUNNERS["speaker"] = hold_waits.ReleaseRunner(
    run=erase_released, finished=removal_requests.after_waits_done
)
