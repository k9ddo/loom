"""What a speaker preview reads of the knowledge plane: the meetings, chats and other
turn-mapped documents that may hold one person's turns, each with its text and turn map,
the sources of the namespaces it searches, the chat member ids stored beside the person's
emails, and the Slack member ids of the person's emails
(docs/architecture/speaker-erasure.md).

Turn maps come through `discussion_reads`, the one app-layer turn-map reader. No role is
checked here: the caller passes namespaces it has authorized, never a reserved one.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from server.auth.context import current_auth_var
from server.clients import slack
from server.core.background import bounded_gather
from server.core.ch import sequential_reads
from server.core.pg_lease import PublicationPending
from server.erasure.domain.person_hash import key_prefix
from server.erasure.domain.speaker_match import (
    Copies,
    DocMatch,
    HashedPerson,
    leaked_windows,
    turn_body,
)
from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
from server.knowledge.app import (
    discussion_reads,
    document_removals,
    document_state,
    mirrors,
    removal_audit,
    source_draw,
    writes,
)
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.app.sources import credential_of
from server.knowledge.domain import access_list, convert, kinds, speaker_text
from server.knowledge.domain.discussion import TurnMap, discussion_kind
from server.knowledge.domain.hidden_text import HiddenMarks
from server.knowledge.domain.legal_holds import HeldSet, source_name_of, source_names_of
from server.knowledge.domain.removals import Removal, privacy_removal
from server.knowledge.domain.sources import (
    MIRRORED_ACCESS,
    SOURCE_METADATA_OWNERS,
    KnowledgeSource,
    is_assigned,
    json_object,
    served,
    turn_lease_name,
)
from server.knowledge.domain.speaker_text import SPEAKER_ERASURE_ACTOR, paragraph_turn_map
from server.knowledge.domain.transcripts import drive_export_turn_map
from server.knowledge.store import document_purge
from server.knowledge.store import documents as documents_store
from server.knowledge.store import sources as sources_store
from server.knowledge.store import speaker_matches as store
from server.knowledge.store.document_purge import PurgeResult
from server.knowledge.store.documents import DocumentRow
from server.knowledge.store.pg_documents import HeadMoved
from server.knowledge.store.speaker_matches import LabelCount, Pending, StoredId, TitleHit
from server.llm import customer
from server.memory.domain.lineage import item_time_of, item_type_of
from server.memory.domain.provenance import pipeline_actor
from server.observability import audit

log = logging.getLogger(__name__)

REWRITTEN_EVENT = "knowledge.document.rewritten"

SlackMissReason = Literal["slack_email_scope_missing", "slack_unreachable"]
# Why a document was rewritten: a person's erasure, its source's retention, or its
# namespace's attribution opt-out list.
RewriteCause = Literal["erasure", "retention", "attribution_opt_out"]
# Why a document's older versions were purged: its rewrite's cause, or the purge of a value
# its source held aside (`held_items`), whose rewrite no rewritten row records.
PurgeCause = Literal[RewriteCause, "held_purge"]

MAX_OWED_HEADS = 1000  # not a setting: past it a namespace's owed heads are not read in part
MAX_STORED_IDS = 100  # not a setting: (id, email) rows S8 answers a namespace
# not a setting: the mirrors one preview counts worker sources' copies in, each in one
# ClickHouse statement for every 500 of its sources and, under Postgres, one more before
MAX_MIRRORS_COUNTED = 200
_COUNTS_AT_ONCE = 4  # not a setting: one request's fan-out; the ClickHouse pool bounds the total
_EMAIL_SCOPE = "users:read.email"


class OwedHeadsTooMany(Exception):
    """More heads of a namespace wait for delivery to ClickHouse than one read lists: a
    partial list would leave documents out, so the namespace is not searched."""


@dataclass(frozen=True, slots=True)
class OwedHead:
    source_uri: str
    revision: int
    deleted: bool
    keys: tuple[str, ...]  # the speaker keys of the map at that revision


@dataclass(frozen=True, slots=True)
class LoadedDoc:
    source_uri: str
    row: DocumentRow
    text: str
    # The stored map, or one read from the text when none is stored or the stored one is
    # a turnless `section` map.
    turn_map: TurnMap
    tags: tuple[str, ...]
    source_names: frozenset[str]  # every `source:` tag of the head: what hold coverage tests
    source_name: str  # the first one, '' for none: attribution only
    item_type: str
    item_time: datetime | None


async def discussion_namespaces(
    org: str, *, limit: int, where: str = "", params: Mapping[str, Any] | None = None
) -> list[str]:
    """S0: the org's namespaces with a turn map or a discussion document, within the
    org-wide view `where` and `params` name."""
    return await store.discussion_namespaces(org, limit=limit, where=where, params=params)


async def candidate_uris(org: str, ns: str, keys: Sequence[str], *, limit: int) -> list[str]:
    """S1: the live heads whose map at their revision names one of `keys`."""
    return [u for u, _ in await store.candidate_uris(org, ns, keys, limit=limit)]


async def deleted_candidate_uris(
    org: str, ns: str, keys: Sequence[str], *, limit: int
) -> list[str]:
    """S1d: S1 for tombstone heads."""
    return [u for u, _ in await store.deleted_candidate_uris(org, ns, keys, limit=limit)]


async def candidate_count(org: str, ns: str, keys: Sequence[str], *, deleted: bool) -> int:
    """S1c: how many heads S1 (S1d with `deleted`) answers with no limit."""
    return await store.candidate_count(org, ns, keys, deleted=deleted)


async def namespaces_matching(
    org: str, namespaces: Sequence[str], keys: Sequence[str], *, limit: int
) -> set[str]:
    """S1m: the namespaces whose maps name one of `keys`, any revision."""
    return await store.namespaces_matching(org, namespaces, keys, limit=limit)


async def pending_uris(org: str, ns: str, *, limit: int) -> list[Pending]:
    """S2: discussion heads with no map, or a map with no speaker key, at their revision."""
    return await store.pending_uris(org, ns, limit=limit)


async def unchecked_counts_org(
    org: str, namespaces: Sequence[str]
) -> dict[str, dict[str, dict[str, int]]]:
    """S3m: namespace -> source tag -> head counts by what a map lacks."""
    return await store.unchecked_counts(org, namespaces)


async def top_labels(
    org: str, ns: str, *, source_names: Sequence[str], per_source: int
) -> set[str]:
    """S4t: the most common `name:` labels of each named source. A source name '' is the
    uploads, which carry no `source:` tag: S4t reads their tag as ''."""
    tags = [f"source:{n}" if n else "" for n in source_names]
    return await store.top_labels(org, ns, source_tags=tags, per_source=per_source)


async def label_counts(org: str, ns: str, labels: Sequence[str]) -> list[LabelCount]:
    """S4: the item count of each `name:` label per source, with a sample document."""
    return await store.label_counts(org, ns, labels)


async def titles_naming(
    org: str, ns: str, needles: Collection[tuple[str, ...]], *, limit: int
) -> list[TitleHit]:
    """S5: live discussion heads whose title or topic names a needle (a token sequence)."""
    return await store.titles_naming(org, ns, needles, limit=limit)


async def titles_naming_org(
    org: str, namespaces: Sequence[str], needles: Collection[tuple[str, ...]], *, limit_by: int
) -> dict[str, list[TitleHit]]:
    """S5m: S5 over every namespace of `namespaces`."""
    return await store.titles_naming_org(org, namespaces, needles, limit_by=limit_by)


async def stored_ids(
    org: str, namespaces: Sequence[str], emails: Collection[str]
) -> tuple[list[StoredId], frozenset[str]]:
    """S8: the member ids the chat maps of `namespaces` store beside one of `emails` on one
    participant, at most MAX_STORED_IDS a namespace; and the namespaces whose ids were not
    read in full. S8 reads one row past the bound a namespace: a namespace that holds it
    answers none of its rows, and no other namespace's share shrinks."""
    rows = await store.stored_ids(
        org,
        namespaces,
        sorted({e.strip().lower() for e in emails}),
        limit_by=MAX_STORED_IDS + 1,
    )
    held = Counter(r.namespace for r in rows)
    cut = frozenset(ns for ns, n in held.items() if n > MAX_STORED_IDS)
    return [r for r in rows if r.namespace not in cut], cut


async def owed_heads(org: str, ns: str) -> list[OwedHead]:
    """The heads of `ns`, live and tombstone, whose `loom.documents` row ClickHouse is
    still owed under the Postgres authority, each with its map's speaker keys; a head
    with no map at its revision is left out. [] under the ClickHouse authority, and when
    nothing is owed (one Postgres statement). OwedHeadsTooMany past MAX_OWED_HEADS."""
    heads = await documents_store.heads_owed_in(org, ns, limit=MAX_OWED_HEADS + 1)
    if len(heads) > MAX_OWED_HEADS:
        raise OwedHeadsTooMany(ns)
    if not heads:
        return []
    keys = await store.owed_map_keys(org, ns, [(u, r) for u, r, _ in heads])
    return [OwedHead(u, r, d, keys[u, r]) for u, r, d in heads if (u, r) in keys]


def _metadata(row: DocumentRow) -> dict[str, Any]:
    return json_object(row.metadata)


def _parsed_map(text: str, item_time: datetime | None) -> TurnMap | None:
    return drive_export_turn_map(text, item_time=item_time) or paragraph_turn_map(text)


async def _loaded(org: str, ns: str, rows: Sequence[DocumentRow]) -> dict[str, LoadedDoc]:
    maps = await discussion_reads.turn_maps(org, ns, [(r.source_uri, r.revision) for r in rows])
    out: dict[str, LoadedDoc] = {}
    for row in rows:
        metadata = _metadata(row)
        if not discussion_kind(metadata):
            continue
        item_time = item_time_of(metadata)
        stored = maps.get((row.source_uri, row.revision))
        turn_map = stored
        if stored is None or (stored.time_precision == "section" and not stored.turns):
            turn_map = _parsed_map(row.content, item_time)
        if turn_map is None:
            continue
        out[row.source_uri] = LoadedDoc(
            source_uri=row.source_uri,
            row=row,
            text=row.content,
            turn_map=turn_map,
            tags=tuple(row.tags),
            source_names=source_names_of(row.tags),
            source_name=source_name_of(row.tags) or "",
            item_type=item_type_of(metadata),
            item_time=item_time,
        )
    return out


async def load_current(org: str, ns: str, uris: Sequence[str]) -> dict[str, LoadedDoc]:
    """The live head of each discussion document of `uris` with its turn map: the stored
    one, else one read from the text (a Meet export's markers, or `<label>: ` paragraphs);
    a document with neither is left out. Two statements; the head read answers a
    Postgres head ClickHouse does not have yet."""
    # person-only: an admin's speaker preview and erasure read the person's turns in the text
    if not uris:
        return {}
    rows = await documents_store.get_many_by_uris(org, ns, list(uris), own_write=True)
    return await _loaded(org, ns, rows)


async def load_deleted(org: str, ns: str, uris: Sequence[str]) -> dict[str, LoadedDoc]:
    """`load_current` for heads that are tombstones (still restorable)."""
    # person-only: an admin's speaker preview and erasure read the person's turns in the text
    if not uris:
        return {}
    rows = await documents_store.get_many_by_uris(org, ns, list(uris), include_superseded=True)
    return await _loaded(org, ns, [r for r in rows if r.superseded_at is not None])


@dataclass(frozen=True, slots=True)
class HeadLabel:
    """What naming a document an earlier preview listed reads of its newest row."""

    title: str
    revision: int
    item_time: datetime | None
    deleted: bool


def _head_label(row: Mapping[str, Any]) -> HeadLabel:
    raw = row.get("metadata")
    metadata = raw if isinstance(raw, dict) else json_object(str(raw or ""))
    return HeadLabel(
        title=str(row.get("title") or ""),
        revision=int(row.get("revision") or 0),
        item_time=item_time_of(metadata),
        deleted=row.get("superseded_at") is not None,
    )


async def heads_of(org: str, ns: str, uris: Sequence[str]) -> dict[str, HeadLabel]:
    """The labels of the newest row of each of `uris`, a tombstone included, for naming a
    document an earlier preview listed: its title and metadata columns, never its text."""
    if not uris:
        return {}
    rows = await documents_store.head_labels(org, ns, list(uris), include_superseded=True)
    return {uri: _head_label(row) for uri, row in rows.items()}


@dataclass(frozen=True, slots=True)
class SpeakerSources:
    org: str
    slack: tuple[KnowledgeSource, ...]  # served `slack` sources
    kinds: Mapping[tuple[str, str], str]  # (ns, source name) -> kind
    # (ns, source name) of recording sources whose last pass could not read participants.
    participants_unavailable: frozenset[tuple[str, str]]
    # ns -> its live mirror -> the active sources whose per-item copies it holds
    mirrors: Mapping[str, Mapping[str, tuple[str, ...]]] = field(default_factory=dict)
    # (ns, source name) of the sources on a mirror line no longer at `mirrored` access,
    # whose copies there the switch is retiring.
    retiring: frozenset[tuple[str, str]] = frozenset()
    served: tuple[KnowledgeSource, ...] = ()  # every served source, by namespace and name
    # Namespaces whose mirror copies were not counted (MAX_MIRRORS_COUNTED): none of their
    # sources is answered, and they are not searched.
    uncounted: frozenset[str] = frozenset()


async def sources_of(org: str, namespaces: Sequence[str]) -> SpeakerSources:
    """The active sources of every namespace in one read, then, when one may keep copies in
    a mirror, the live mirrors of their namespaces in one more (`mirrors.live_mirrors`, the
    rule the sync reads), and when a recording source is, their sync states in one more.
    A mirrored source keeps its copies in its namespace's live mirror (`mirrors.homed`), so
    it is on that mirror's line. A source assigned to a worker at namespace access is on
    the line while copies a switch off `mirrored` left there wait to be retired, as the
    retirement counts them (`source_retirements.holding_at`): one read of each mirror for
    all its such sources, `_COUNTS_AT_ONCE` mirrors at once, for the first
    MAX_MIRRORS_COUNTED by namespace. A namespace whose mirror is past them is `uncounted`,
    so one previewed alone is counted whatever number of sources it holds.
    One in a namespace with no live mirror holds no copy in one, so it is on no line."""
    from server.knowledge.app import source_retirements  # its sync reaches this module

    found = await sources_store.active_sources_in(org, list(namespaces))
    may_hold = [s for s in found if s.access == MIRRORED_ACCESS or is_assigned(s)]
    homes = await mirrors.live_mirrors(org, sorted({s.namespace for s in may_hold}))
    # ns -> the ids of its worker sources at namespace access, by namespace as `found` is
    at_namespace: dict[str, list[str]] = {}
    for s in may_hold:
        if s.access != MIRRORED_ACCESS and s.namespace in homes:
            at_namespace.setdefault(s.namespace, []).append(s.source_id)
    counted = list(at_namespace)[:MAX_MIRRORS_COUNTED]
    uncounted = frozenset(at_namespace).difference(counted)
    found = [s for s in found if s.namespace not in uncounted]
    held = await bounded_gather(
        _COUNTS_AT_ONCE,
        [source_retirements.holding_at(org, homes[ns], at_namespace[ns]) for ns in counted],
    )
    left = {source_id for ids in held for source_id in ids}
    by_ns: dict[str, dict[str, list[str]]] = {}
    for s in found:
        if (code := homes.get(s.namespace)) and (
            s.access == MIRRORED_ACCESS or s.source_id in left
        ):
            by_ns.setdefault(s.namespace, {}).setdefault(code, []).append(s.name)
    recording = {(s.namespace, s.name): s.source_id for s in found if s.kind == "recording"}
    states = await sources_store.read_states_of(org, recording) if recording else {}
    unavailable = frozenset(key for key, state in states.items() if _no_participants(state))
    served_ = tuple(sorted((s for s in found if served(s)), key=lambda s: (s.namespace, s.name)))
    return SpeakerSources(
        org=org,
        slack=tuple(s for s in served_ if s.kind == "slack"),
        kinds={(s.namespace, s.name): s.kind for s in found},
        participants_unavailable=unavailable,
        mirrors={
            ns: {code: tuple(sorted(names)) for code, names in sorted(by.items())}
            for ns, by in by_ns.items()
        },
        retiring=frozenset((s.namespace, s.name) for s in found if s.source_id in left),
        served=served_,
        uncounted=uncounted,
    )


def _no_participants(state: Mapping[str, str]) -> bool:
    found = json_object(state.get("detail", "")).get("participants")
    return isinstance(found, dict) and found.get("state") == "unavailable"


@dataclass(frozen=True, slots=True)
class SlackFound:
    email: str
    workspace: str
    member_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SlackMiss:
    source_name: str
    reason: SlackMissReason


@dataclass(frozen=True, slots=True)
class SlackSpace:
    """A Slack workspace that answered `auth.test`: its token, the served source whose
    budget its calls draw on, and the (namespace, name) of the served sources that read
    it."""

    token: str
    drawer: KnowledgeSource
    sources: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class SlackResolution:
    by_namespace: Mapping[str, tuple[tuple[SlackFound, ...], tuple[SlackMiss, ...]]]
    # The workspaces that answered, one a team: a preview asks them its member ids' names.
    spaces: tuple[SlackSpace, ...] = ()
    # (namespace, name) of the served sources whose token opens no workspace that answered:
    # no names pass reads them, so a member id there has no known name.
    unanswered: tuple[tuple[str, str], ...] = ()

    def of_namespace(self, ns: str) -> tuple[tuple[SlackFound, ...], tuple[SlackMiss, ...]]:
        return self.by_namespace.get(ns, ((), ()))

    def found_in(self, namespaces: Iterable[str]) -> list[SlackFound]:
        """What the lookups found for the served sources of `namespaces`, each (email,
        workspace) once, by email then workspace."""
        out: dict[tuple[str, str], SlackFound] = {}
        for ns in namespaces:
            for f in self.of_namespace(ns)[0]:
                out.setdefault((f.email.lower(), f.workspace), f)
        return [out[k] for k in sorted(out)]


@dataclass
class _Workspace:
    """One Slack workspace's answers: whether its token may read emails, and the member
    id of each email it found."""

    team_id: str
    name: str
    token: str
    may_read_emails: bool
    unreachable: bool = False
    found: dict[str, str] = field(default_factory=dict)


def _workspace_name(auth: slack.SlackAuth) -> str:
    host = auth.url.removeprefix("https://").split(".", 1)[0]
    return host or auth.team_id


def _left(deadline: float) -> float:
    """The seconds left before `deadline`, a `time.monotonic()`."""
    return max(0.0, deadline - time.monotonic())


async def _workspace(token: str, drawer: KnowledgeSource, deadline: float) -> _Workspace | None:
    """The token's workspace, drawn on `drawer`'s budget by `deadline`; None when Slack did
    not answer by then, refused the token or its budget refused the call."""
    try:
        with source_draw.live_scope(drawer, deadline=deadline):
            async with asyncio.timeout(_left(deadline)):
                auth = await slack.auth_test(token)
    except Exception as e:  # noqa: BLE001 — an unanswered Slack is a line, never a failed preview
        log.info("speaker preview: auth.test failed: %s", type(e).__name__)
        return None
    return _Workspace(auth.team_id, _workspace_name(auth), token, _EMAIL_SCOPE in auth.scopes)


async def _look_up(
    ws: _Workspace, emails: Sequence[str], drawer: KnowledgeSource, deadline: float
) -> None:
    """Each email's member id, while the token may read emails, drawn on `drawer`'s
    budget by `deadline`. A failure is never "no member": the workspace reads unreachable,
    and a 429, a refused draw, an outage or the deadline ends its lookups."""
    if not ws.may_read_emails:
        return
    with source_draw.live_scope(drawer, deadline=deadline):
        for email in emails:
            try:
                async with asyncio.timeout(_left(deadline)):
                    member = await slack.lookup_by_email(ws.token, email)
            except ValueError:
                continue  # an address Slack does not take matches no member
            except Exception as e:  # noqa: BLE001 — a failed or late lookup is a line, never a deletion signal
                log.info("speaker preview: users.lookupByEmail failed: %s", type(e).__name__)
                ws.unreachable = True
                return
            if member:
                ws.found[email] = member


def _tokens(srcs: SpeakerSources) -> dict[str, list[KnowledgeSource]]:
    """token -> the served Slack sources it reads; a credential that no longer opens, or
    holds no bot token, reads nothing."""
    out: dict[str, list[KnowledgeSource]] = {}
    for src in srcs.slack:
        credential = credential_of(src, warn=False)
        if not credential:
            continue
        try:
            out.setdefault(slack.parse_credential(credential), []).append(src)
        except slack.TokenRefused:
            continue
    return out


async def resolve_slack_org(
    srcs: SpeakerSources, emails: Iterable[str], *, names_wanted: bool = False, deadline: float
) -> SlackResolution:
    """Each email's member id in each Slack workspace the namespaces' served sources
    read, and the workspaces that answered (`spaces`): `auth.test` once per token, a lookup
    once per (workspace, email), workspaces side by side, every call by `deadline` (a
    `time.monotonic()`). With no email nothing is asked, unless `names_wanted` (member ids
    given, whose names the workspaces are asked next), when only `auth.test` is. A source
    whose token cannot read emails, or whose workspace did not answer, is a miss of its
    namespace; one whose workspace did not answer, or that holds no usable token, is
    `unanswered`. A token's calls draw from the budget of the served source with the
    lowest id that holds it."""
    wanted = sorted(set(emails))
    if not wanted and not names_wanted:
        return SlackResolution({})
    tokens = _tokens(srcs)
    read = {(s.namespace, s.name) for held in tokens.values() for s in held}
    unanswered = {(s.namespace, s.name) for s in srcs.slack} - read
    if not tokens:
        return SlackResolution({}, unanswered=tuple(sorted(unanswered)))
    drawers = {token: min(held, key=lambda s: s.source_id) for token, held in tokens.items()}
    answers = await asyncio.gather(
        *(_workspace(token, drawers[token], deadline) for token in tokens)
    )
    spaces = dict(zip(tokens, answers, strict=True))
    teams: dict[str, _Workspace] = {}
    for ws in spaces.values():
        if ws is not None:
            teams.setdefault(ws.team_id, ws)
    if wanted:
        await asyncio.gather(
            *(_look_up(ws, wanted, drawers[ws.token], deadline) for ws in teams.values())
        )
    found: dict[str, dict[tuple[str, str], SlackFound]] = {}
    missed: dict[str, list[SlackMiss]] = {}
    reading: dict[str, list[tuple[str, str]]] = {}  # team -> (ns, name) of its sources
    for token, sources in tokens.items():
        asked = spaces[token]
        team = teams[asked.team_id] if asked is not None else None
        if team is not None:
            reading.setdefault(team.team_id, []).extend((s.namespace, s.name) for s in sources)
        else:
            unanswered.update((s.namespace, s.name) for s in sources)
        for src in sources if wanted else ():
            if miss := _miss(team):
                missed.setdefault(src.namespace, []).append(SlackMiss(src.name, miss))
            if team is None:
                continue
            for email, member in sorted(team.found.items()):
                found.setdefault(src.namespace, {})[team.team_id, email] = SlackFound(
                    email, team.name, (member,)
                )
    return SlackResolution(
        {
            ns: (tuple(found.get(ns, {}).values()), tuple(missed.get(ns, ())))
            for ns in sorted(set(found) | set(missed))
        },
        tuple(
            SlackSpace(ws.token, drawers[ws.token], tuple(sorted(reading[team_id])))
            for team_id, ws in sorted(teams.items())
        ),
        tuple(sorted(unanswered)),
    )


def _miss(team: _Workspace | None) -> SlackMissReason | None:
    if team is None or team.unreachable:
        return "slack_unreachable"
    return None if team.may_read_emails else "slack_email_scope_missing"


__all__ = [
    "MAX_OWED_HEADS",
    "HeadLabel",
    "LabelCount",
    "LoadedDoc",
    "OwedHead",
    "OwedHeadsTooMany",
    "Pending",
    "SlackFound",
    "SlackMiss",
    "SlackResolution",
    "SlackSpace",
    "SpeakerSources",
    "StoredId",
    "TitleHit",
    "candidate_count",
    "candidate_uris",
    "deleted_candidate_uris",
    "discussion_namespaces",
    "heads_of",
    "label_counts",
    "load_current",
    "load_deleted",
    "namespaces_matching",
    "owed_heads",
    "pending_uris",
    "resolve_slack_org",
    "sources_of",
    "stored_ids",
    "titles_naming",
    "titles_naming_org",
    "top_labels",
    "unchecked_counts_org",
]


# ---- What a speaker erasure's saga and release do to the documents it found ----


class SpeakerTurnsRunning(Exception):
    """Sync turns that read the suppression entries before the saga wrote them still run
    past the wait's bound: the step runs again."""


@dataclass(frozen=True, slots=True)
class Rewritten:
    written: bool  # a new revision stored (or committed, its publication pending)
    conflict: bool  # the head moved since the load: nothing stored
    revision: int
    turns_removed: int
    participants_removed: int
    retitled: bool
    leaked: bool = False  # the post-condition refused the write
    # Committed over the version read, its delivery to ClickHouse still owed.
    pending: bool = False


async def matching_by_hash(
    org: str,
    ns: str,
    person: HashedPerson,
    *,
    name_only: bool,
    deleted: bool = False,
    limit: int,
    after: str = "",
) -> list[str]:
    """S6: the heads of `ns` whose map names the person by email, Slack id or upstream id,
    or (`name_only`) by a name alone, by address after `after`."""
    found = await store.matching_by_hash(
        org,
        ns,
        prefix=key_prefix(org),
        emails=person.emails,
        slack_ids=person.slack_ids,
        names=person.names,
        uids=person.uids,
        name_only=name_only,
        deleted=deleted,
        limit=limit,
        after=after,
    )
    return [u for u, _ in found]


RETAINED_ROWS = 64  # not a setting: rows below a head one confirmation reads an address
RETAINED_CHARS = 1_000_000  # not a setting: characters of one such row it reads


async def retained_copies(
    org: str, ns: str, heads: Mapping[str, LoadedDoc | None]
) -> dict[str, Copies]:
    """What each address of `heads` (address -> its head, live or deleted, None for none)
    still holds below its head, as `Copies`: an address no row holds holds none. A read
    that stopped short (RETAINED_ROWS rows, a row past RETAINED_CHARS) is `partial`."""
    floors = {u: (d.row.revision, d.row.version) if d else None for u, d in heads.items()}
    found = await store.retained_text(org, ns, floors, per=RETAINED_ROWS, cap=RETAINED_CHARS)
    out = dict.fromkeys(heads, Copies())
    for uri, (texts, partial) in found.items():
        out[uri] = Copies.of(org, texts, partial=partial)
    return out


async def source_kinds(org: str, namespaces: Sequence[str]) -> list[str]:
    """The kinds of the active sources of `namespaces`, sorted, in one read: the upstream
    systems that keep their own originals of what a speaker erasure there removes."""
    return sorted({s.kind for s in await sources_store.active_sources_in(org, list(namespaces))})


async def version_heads(org: str, ns: str, uris: Sequence[str]) -> dict[str, int]:
    """Each address's head revision, which the versions below it are purged under; an
    address with no row is absent."""
    if not uris:
        return {}
    facts = await document_state.head_facts(org, ns, uris)
    return {u: f.revision for u, f in facts.items()}


async def head_titles(org: str, ns: str, uris: Sequence[str]) -> dict[str, str]:
    """The title of each live head of `uris`; [] reads nothing."""
    # not served: only each head's title leaves it
    out: dict[str, str] = {}
    wanted = sorted(set(uris))
    for i in range(0, len(wanted), 20):
        rows = await documents_store.get_many_by_uris(org, ns, wanted[i : i + 20], own_write=True)
        out.update({r.source_uri: r.title for r in rows if r.superseded_at is None})
    return out


def _as_writer(actor: str) -> AbstractContextManager[None]:
    """Writes in the block are the rewrite's own: `actor`, and no end user."""

    @contextmanager
    def _block() -> Iterator[None]:
        bound = current_auth_var.set(None)
        try:
            with pipeline_actor(actor):
                yield
        finally:
            current_auth_var.reset(bound)

    return _block()


def _bodies(d: LoadedDoc, turn_ids: Collection[int]) -> tuple[list[str], list[str]]:
    """The bodies of the removed turns and of the kept ones."""
    wanted = set(turn_ids)
    removed = [turn_body(d.text, t) for t in d.turn_map.turns if t.turn_id in wanted]
    kept = [turn_body(d.text, t) for t in d.turn_map.turns if t.turn_id not in wanted]
    return removed, kept


async def rewrite_document(
    org: str,
    ns: str,
    d: LoadedDoc,
    m: DocMatch,
    retitle_at: datetime | None,
    *,
    erasure_id: str,
    actor: str,
) -> Rewritten:
    """A new revision of `d` without the person's turns and participants (and with a
    neutral title when `retitle_at`), stored by `store_rewrite`. A removed author takes
    `source_author` and their `author:` tag with them (`kinds.author_kept`). Nothing is
    stored when the new text, title or topic still holds a removed turn's 8-word run."""
    r = speaker_text.remove_turns(
        d.text,
        d.turn_map,
        d.row.title,
        turn_ids=m.turn_ids,
        participants=m.participants,
        retitle_at=retitle_at,
    )
    removed, kept = _bodies(d, m.turn_ids)
    leaks = leaked_windows([r.text, r.title, r.turn_map.topic], removed, kept)
    if leaks:
        log.warning(
            "speaker rewrite refused: %d removed windows survive (erasure %s)", leaks, erasure_id
        )
        return Rewritten(False, False, d.row.revision, 0, 0, False, leaked=True)
    metadata, tags = kinds.author_kept(json_object(d.row.metadata), d.row.tags, r.turn_map)
    return await store_rewrite(
        org,
        ns,
        d,
        r,
        cause="erasure",
        run_id=erasure_id,
        actor=actor,
        review_route="internal:erasure",
        metadata=metadata,
        tags=tags,
    )


@dataclass(frozen=True, slots=True)
class StoredRevision:
    written: bool  # stored, or committed with its publication pending
    # The new revision once written; else the head's, or the one the funnel answered.
    revision: int
    pending: bool = False  # committed over the version read, its delivery still owed


async def store_revision(
    row: DocumentRow,
    content: str,
    *,
    review_route: str,
    writer: str,
    title: str | None = None,
    description: str | None = None,
    tags: Sequence[str] | None = None,
    metadata: Mapping[str, Any] | None = None,
    turn_map: TurnMap | None = None,
    hidden: HiddenMarks | None = None,
    carry_original: bool = False,
) -> StoredRevision:
    """`content` stored as the next revision of the head `row` through the document
    funnel, as the writer the head had when a source owns it, else as `writer`, and
    checked against the version read (`read_version`), so a write since is never
    overwritten: that, or an answer that stored nothing, is not written. `title`,
    `description`, `tags` and `metadata` replace the head's (default: the head's own)."""
    org, ns = row.org, row.namespace
    body = KnowledgeUpsertInput(
        org=org,
        namespace=ns,
        source_uri=row.source_uri,
        content=content,
        title=row.title if title is None else title,
        description=row.description if description is None else description,
        tags=list(row.tags if tags is None else tags),
        metadata=dict(metadata) if metadata is not None else json_object(row.metadata),
        agent=row.agent,
        session_id=row.session_id,
        source_class=row.source_class or None,
    )
    stamp = {
        "agent": row.agent or "-",
        "user_id": row.user_id or "-",
        "session_id": row.session_id or "-",
        "actor": row.actor if row.actor in SOURCE_METADATA_OWNERS else writer,
        "source_class": row.source_class or "asserted",
    }
    try:
        with _as_writer(stamp["actor"]), customer.for_org(org, namespace=ns):
            out = await writes.handle_knowledge_upsert(
                body,
                stamp=stamp,
                carry_original=carry_original,
                turn_map=turn_map,
                hidden=hidden,
                read_version=row.version,
                permissions=access_list.from_json(row.access_json),
                duplicate_hints=False,
                review_route=review_route,
                # Its source's screen, where a refuse policy masks: a rewrite that stored
                # nothing would leave the words it removes.
                rewrite=True,
            )
    except HeadMoved:
        return StoredRevision(False, row.revision)
    except PublicationPending:
        return StoredRevision(True, row.revision + 1, pending=True)  # the worker publishes it
    if not out.written:
        # Stored nothing (a writer won the source, or the write was held): the caller
        # reads the head again, as after a move.
        return StoredRevision(False, int(out.revision or row.revision))
    return StoredRevision(True, int(out.revision or row.revision + 1))


async def store_rewrite(
    org: str,
    ns: str,
    d: LoadedDoc,
    r: speaker_text.Rewrite,
    *,
    cause: RewriteCause,
    run_id: str,
    actor: str,
    review_route: str,
    metadata: Mapping[str, Any] | None = None,
    description: str | None = None,
    tags: Sequence[str] | None = None,
    writer: str = SPEAKER_ERASURE_ACTOR,
) -> Rewritten:
    """`r` stored as a new revision of `d` (`store_revision`, as `writer` unless a source
    owns it): unguarded, so a participant-only plan stores its reduced map. A write since,
    or an answer that stored nothing, is a `conflict`, audited as nothing; a stored one is
    audited (`audit_rewritten`). `metadata`, `description` and `tags` replace the head's
    (default: its metadata, a description of the new text, and its tags)."""
    stored = await store_revision(
        d.row,
        r.text,
        title=r.title,
        description=convert.description_of(r.text) if description is None else description,
        tags=tags,
        metadata=metadata,
        turn_map=r.turn_map,
        review_route=review_route,
        writer=writer,
    )
    if not stored.written:
        return Rewritten(False, True, stored.revision, 0, 0, False)
    await audit_rewritten(org, ns, d, r, cause=cause, run_id=run_id, actor=actor)
    return Rewritten(
        True,
        False,
        stored.revision,
        r.turns_removed,
        r.participants_removed,
        r.retitled,
        pending=stored.pending,
    )


async def audit_rewritten(
    org: str,
    ns: str,
    d: LoadedDoc,
    r: speaker_text.Rewrite,
    *,
    cause: RewriteCause,
    run_id: str,
    actor: str,
) -> None:
    """One `knowledge.document.rewritten` row for a stored rewrite, naming its erasure
    (`erasure_id`) or its retention or opt-out pass (`pass_id`); never a title or a word
    of the text."""
    id_key = "erasure_id" if cause == "erasure" else "pass_id"
    await audit.emit_many(
        REWRITTEN_EVENT,
        org=org,
        namespace=ns,
        actor=actor,
        subjects=[
            {
                "address_sha256": address_sha256(d.source_uri),
                "cause": cause,
                id_key: run_id,
                "turns": r.turns_removed,
                "participants": r.participants_removed,
                "retitled": r.retitled,
            }
        ],
    )


async def purge_older_versions(
    org: str,
    ns: str,
    below: Mapping[str, int],
    *,
    pass_id: str,
    actor: str,
    cause: PurgeCause = "erasure",
) -> PurgeResult:
    """Every version below each address's head (`below`), clean later ones included, and
    a `knowledge.document.purged` row naming `cause`, `older_versions` and `pass_id` (the
    id of the erasure, run or held item that purged) for each address done: the head
    stays."""
    if not below:
        return PurgeResult(done=[], left=[], statements=0)
    res = await document_purge.purge_documents(
        org, ns, sorted(below), below_revision=dict(below), vectors="now"
    )
    await removal_audit.audit_removed(
        [_removed_row(org, ns, u, cause, older_versions=True) for u in res.done],
        event_type=removal_audit.PURGED,
        pass_id=pass_id,
        actor=actor,
    )
    return res


# The floor a purge of an address with no head reads: every version, none spared.
HEADLESS = document_purge.FULL - 1


async def purge_headless(
    org: str, ns: str, uris: Sequence[str], *, pass_id: str, actor: str
) -> PurgeResult:
    """Every version of each address of `uris`, read with no head: what is left below
    where a head would be. A head written since stays (`purge_older_versions` floors a
    live head at its revision)."""
    return await purge_older_versions(
        org, ns, dict.fromkeys(uris, HEADLESS), pass_id=pass_id, actor=actor
    )


async def erased_residue(org: str, ns: str, uris: Sequence[str]) -> dict[str, int]:
    """The rows still stored of addresses whose every copy of the person's words a
    speaker erasure purged: below a live head, and every row of an address with none."""
    heads = await version_heads(org, ns, uris)
    return await version_residue(org, ns, {u: heads.get(u, HEADLESS) for u in uris})


async def version_residue(org: str, ns: str, below: Mapping[str, int]) -> dict[str, int]:
    """The rows still stored below each address's head, per table."""
    if not below:
        return {}
    return await document_purge.residue(org, ns, sorted(below), below_revision=dict(below))


def _removed_row(
    org: str, ns: str, uri: str, cause: PurgeCause = "erasure", *, older_versions: bool = False
) -> removal_audit.RemovedRow:
    return removal_audit.RemovedRow(
        org=org,
        namespace=ns,
        source_uri=uri,
        item_type="",
        item_time=None,
        cause=cause,
        source_name="",
        mechanism=cause,
        older_versions=older_versions,
    )


async def remove_deleted(
    org: str, ns: str, uris: Sequence[str], *, erasure_id: str, held: HeldSet
) -> document_removals.RemoveResult:
    """A privacy removal record (cause `erasure`) for each deleted document of `uris`, so
    `knowledge.restore` answers it purged and the whole purge may run."""
    if not uris:
        return document_removals.RemoveResult()
    return await document_removals.privacy_remove(
        org,
        ns,
        list(uris),
        cause="erasure",
        source=None,
        pass_id=erasure_id,
        actor=SPEAKER_ERASURE_ACTOR,
        held=held,
        decided=document_removals.decided_for(None, "erasure"),
    )


def _erasure_records(
    records: Mapping[str, Sequence[Removal]], docs: Mapping[str, str]
) -> dict[str, Removal]:
    out: dict[str, Removal] = {}
    for uri, doc_id in docs.items():
        r = privacy_removal(records.get(uri, ()), doc_id)
        if r is not None:
            out[uri] = r
    return out


async def purge_deleted(
    org: str, ns: str, docs: Mapping[str, str], *, erasure_id: str, actor: str
) -> PurgeResult:
    """The whole purge of each deleted document (address -> the doc_id its removal record
    names): every version and copy of that document, what was written at the address
    since kept. Records go `purged` and each address done gets a purged audit row; an
    address restored before its record joins `left` after a tombstone again."""
    if not docs:
        return PurgeResult(done=[], left=[], statements=0)
    records = await document_removals.removed_records_of(org, ns, sorted(docs))
    by_uri = _erasure_records(records, docs)
    wanted = sorted(by_uri)
    if not wanted:
        return PurgeResult(done=[], left=sorted(docs), statements=0)
    removed_at = {u: r.changed_at for u, r in by_uri.items() if r.changed_at is not None}
    removed_ids = {u: {docs[u]} for u in wanted}
    res = await document_purge.purge_documents(
        org,
        ns,
        wanted,
        removed_doc_ids=removed_ids,
        removed_at=removed_at,
        vectors="now",
    )
    if res.unremoved:
        again = [by_uri[u] for u in res.unremoved if u in by_uri]
        await document_removals.tombstone_again(
            org, ns, again, actor=SPEAKER_ERASURE_ACTOR, pass_id=erasure_id
        )
    done = [u for u in res.done if u not in set(res.unremoved)]
    open_records = [by_uri[u] for u in done if by_uri[u].state == "removed"]
    await document_removals.set_state(org, ns, open_records, "purged", pass_id=erasure_id)
    await removal_audit.audit_removed(
        [_removed_row(org, ns, u) for u in done],
        event_type=removal_audit.PURGED,
        pass_id=erasure_id,
        actor=actor,
    )
    left = sorted({*res.left, *res.unremoved, *(set(docs) - set(wanted))})
    return PurgeResult(done=done, left=left, statements=res.statements)


async def deleted_residue(org: str, ns: str, docs: Mapping[str, str]) -> dict[str, int]:
    """What a deleted document's removal left: `loom.documents` counts an address with no
    privacy record of its doc_id (restorable still), and each table the rows of that
    document still stored."""
    if not docs:
        return {}
    records = await document_removals.removed_records_of(org, ns, sorted(docs))
    by_uri = _erasure_records(records, docs)
    out: dict[str, int] = {}
    if missing := len(set(docs) - set(by_uri)):
        out["loom.documents"] = missing
    if by_uri:
        removed_at = {u: r.changed_at for u, r in by_uri.items() if r.changed_at is not None}
        left = await document_purge.residue(
            org,
            ns,
            sorted(by_uri),
            removed_doc_ids={u: {docs[u]} for u in by_uri},
            removed_at=removed_at,
        )
        for table, n in left.items():
            if n:
                out[f"versions:{table}"] = out.get(f"versions:{table}", 0) + n
    return out


async def running_turns(org: str, namespaces: Sequence[str]) -> dict[str, tuple[str, datetime]]:
    """The turn lease of every source of `namespaces` (any kind, active or not) a live
    holder keeps now: lease name -> (holder, acquired_at)."""
    out: dict[str, tuple[str, datetime]] = {}
    with sequential_reads():
        found = await sources_store.sources_in(org, sorted(set(namespaces)))
        for ns, name in found:
            lease = turn_lease_name(org, ns, name)
            h = await sources_store.turn_holder(lease)
            if h is not None and not h.stale:
                out[lease] = (h.holder, h.acquired_at)
    return out


async def wait_turns_end(
    running: Mapping[str, tuple[str, datetime]], *, deadline: float, poll_s: float
) -> None:
    """Return once none of `running` is still held by the same turn (ended, lapsed, or
    taken by a later one, which read the entries); SpeakerTurnsRunning past `deadline`."""
    left = dict(running)
    while left:
        for lease, held in list(left.items()):
            h = await sources_store.turn_holder(lease)
            if h is None or h.stale or (h.holder, h.acquired_at) != held:
                del left[lease]
        if not left:
            return
        if time.monotonic() >= deadline:
            raise SpeakerTurnsRunning(f"{len(left)} sync turns still running")
        await asyncio.sleep(poll_s)
