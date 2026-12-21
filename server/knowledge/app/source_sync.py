"""The sync of registered document sources into their namespaces' documents, or for a
mirrored folder source into the namespace's mirror: one pass over every active source,
run by the `knowledge_source_sync` worker and by `loom knowledge sync`. The
shared-folder turn, over its items (`source_gdrive_items`), is below; each other kind,
a mirrored folder source and an owner's worker copy have their own turn module
(`source_sync_linear`, `source_sync_notion`, `source_sync_recording`, `source_sync_mirror`,
`source_sync_worker`), chosen by `_turn_of`, which builds on the public helpers here
(`__all__`). A kind's own bookkeeping goes in `TurnResult.kind_state`, which the sync
state keeps.

A pass reads the active sources and drops those whose namespace is inactive. The
retirements of removed sources and the mirrored sources are deployment-wide
(`_deployment_wide`): they run on the workers pod that holds a fresh deployment lease,
and in every process where the sync is not sharded (`leader.runs_shards`). The mirrored
sources go first, starting work during the first quarter of the pass under their own
document bound (`_sync_mirrored`), up to `knowledge_source_worker_turn_concurrency`
worker copy turns at once and each native one alone; the namespace sources then have the
rest of the pass. Each workers pod (the leader alone without Postgres) runs up to
`knowledge_source_sync_concurrency` namespace source turns at once: those a namespace's
admin asked to sync (`sync_now`) first, then the sources it ranks highest (`_rank`), from
where its previous pass stopped. Each turn takes its source's lease without waiting, so
no source runs two turns at once, and on a workers pod a source turned within half the
sync interval is left to the pod that turned it: the pass leaves it out of its order
(`_turned_lately`, on the states it read at its start), and a turn whose fresh read finds
it so starts nothing (`NotDue`).

A turn lists the source's files: every file on its first turn, when asked (`full`) and
once `knowledge_source_sync_full_interval_seconds` have passed since the last full
listing; otherwise those changed after the stored stamp. The files are handled newest
first, so a turn cut at its document bound leaves the oldest for the next, which lists
again: an edit moves its file to the front. A file whose stored copy has
the listed revision, and whose chunks are those of its version or of its revision, is
skipped without a fetch, unless a full listing finds a native document whose stored text
still holds its pictures' bytes and that the sync state has not recorded as checked at
this revision. A changed file is fetched, turned into Markdown and written with
`knowledge.upsert` as `worker:knowledge-source-sync`, `imported`, tagged `source:<name>`
(and, in a mirror, `source-id:<id>`). A native document is exported as Markdown, a
presentation converted slide by slide, a native spreadsheet exported as XLSX (every tab:
a CSV export holds the first alone) and an uploaded PDF, `.pptx`, `.docx`, `.xlsx`,
Markdown, text, CSV or HTML file sent to the extractor service its format is routed to
(the server parses no original itself); an upload's bytes are kept as the document's
original, an export's are not. With the source's `include_comments`, the text of every
file but a meeting export ends with the file's comments. A file that cannot be stored is
counted `unconverted` with its reason and not written. One the store or the extractor
refuses, one over the size bound and one whose write is refused are also given up on
their revision at once, so later passes skip them without a fetch; one with no https
link or a format no extractor declares costs no fetch and is counted again each pass. A
file whose fetch, extraction or write fails in a way that may pass (a 5xx or a timeout
on that file, its extractor call, the write) waits: the turn stays incomplete for
`failures.GIVE_UP_PASSES` passes on the same revision, then the file is given up on. A given-up
file is tried again when it changes, once after each completed full listing, and on a
full sync request. What fails for every file stays the turn's: the token exchange, the
listing, a 401, a rate limit, an extractor whose capabilities cannot be read.

The source and the address are read again before each write. A source removed or
replaced during its turn stops the turn, which records nothing. A document another
writer saved at the address during the fetch is left alone, and the file is counted
`skipped`.

A document is retired only on positive evidence that the source dropped it:
absence from a complete full listing whose folders and shared drives the account can
still see, confirmed by a lookup of that file; an address that is no longer its file's;
or an admin's `remove(delete_documents=true)`. A fetch error, a rate limit or a lost
folder or drive retires nothing; past a walk cut at its bound, only the store's word on
a file (trashed, deleted, or of a kind no longer read) retires it. A document another
writer or another source holds is never written or retired.

The stamp moves only when every listed file was handled (new files held back at
`LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS` wait for the next full listing), so a cut turn is
listed again and its written files are skipped by revision. A listing that outlasts the
pass budget writes nothing (no time is left to write), so a source's listing must fit in
one pass; the item and walk bounds keep it there.

A turn of a kind whose listing cannot report a removal, a move or a child record's edit
ends with that kind's revalidation pass (`revalidation`), which hands the kind's
revalidator its oldest-checked copies and retires nothing.

After the sync, the extraction leg mines into decision rows in the same namespace
(`decision_extract.extract_document`, as `loom decisions extract` does) each of a
namespace source's documents (a mirror's, and those of a source with `mine_decisions`
off, are never mined) whose stored revision is not the one last mined for it. The
registration is read again before each document, so mining turned off during a pass
stops before the next one. The mined revision is kept per document in the source's sync
state and written only after that document's extraction settled, so a document a turn
wrote is mined on a later pass whatever stopped this one. A native document is written
with a hash of its title and text, which its mined key carries, so a copy written again
at its mined revision with other text (a reconversion, or its redo after a cut write) is
mined again. The leg holds the source's lease and bills its model calls to the
namespace. A namespace whose own spend on this leg reached
`knowledge_source_sync_cap_share` of its daily cost cap (read before each document; a
cap that cannot be read counts as reached), an org whose model calls are switched off
and a namespace whose calls are held are left for a later pass. A document whose
extraction fails waits like a file: it is tried again for `failures.GIVE_UP_PASSES` passes on the
same revision, then left until it is written again. Its model reads stop shortly before
the pass's deadline (a try, nothing written; one that had a whole pass's read time is
given up on at once). Each decision's writes run whole with their audit row, and the run
stops writing before the next one once the pass is stopped or the source's lease is
lost.

`knowledge_source_sync_documents_per_turn` bounds the files one turn of a namespace
source fetches and the documents it retires; every turn has its own. The pass's
retirement of removed sources and its mining share one more of the same size. Mirrored
sources have the separate `knowledge_source_mirror_documents_per_pass` bound.

A sync request for a namespace source also leaves a marker
(`store.source_requests`), from which the `knowledge_source_requests` worker starts
the same turn within a minute (`source_requests`, `_prompt_start`): a prompt turn. It
holds the same lease, writes as the same actor and records the same state; it mines
nothing, which stays with the pass. A pass's turn clears the marker of the source it
starts on, so one request starts one turn. A verified change notification leaves the
same marker (`source_push.request_sync`); one that arrives during the turn its request
started renews the request when the turn ends, and a turn that served a request and
found nothing to write holds the next prompt turn for a sync interval
(`_settle_request`).
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import functools
import itertools
import json
import logging
import time
import uuid
from collections import Counter, defaultdict, deque
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum, StrEnum
from typing import TYPE_CHECKING, Any, TypeGuard
from uuid import UUID

from server.clients import gdrive, upstream_draw
from server.clients._checked_access import CheckedAccess, Credential
from server.code.app.index import repo_registry, shards
from server.code.app.index.pass_budget import PassBudget, rotate_to
from server.code.domain.index.repos import require_registry_read
from server.core import leases, org_quota, org_registry, source_context, upstream_budget
from server.core.ch import query_tag, sequential_reads
from server.core.datetimes import parse_iso_aware
from server.core.errors import (
    ChecksRequiredError,
    HoldsUnreadableError,
    LegalHoldError,
    OverloadedError,
    QuotaExceededError,
    ValidationError,
)
from server.core.hashing import sha256_text
from server.core.pg_lease import PublicationPending
from server.knowledge.api.models_knowledge import KnowledgeDeleteInput, KnowledgeUpsertInput
from server.knowledge.app import (
    catalog_leg,
    catalog_probe,
    catalog_tags,
    dependency_holds,
    discussion_writes,
    document_removals,
    extractors,
    legal_holds,
    mirrors,
    private_sync,
    screening,
    source_controls,
    source_draw,
    source_gate,
    suite_checks,
    suppression,
    sync_health,
    writes,
)
from server.knowledge.app import source_gdrive_items as gdrive_items
from server.knowledge.app import sources as source_ops
from server.knowledge.app.in_flight import InFlight
from server.knowledge.domain import (
    access_list,
    card_tags,
    convert,
    failures,
    hidden_text,
    kinds,
    slack_follow,
    source_fields,
    transcripts,
)
from server.knowledge.domain import slack as slack_domain
from server.knowledge.domain.discussion import DiscussionItem, ItemMeta, TurnMap, section_map
from server.knowledge.domain.document_gate import SATISFIED, held_record
from server.knowledge.domain.legal_holds import HeldSet, HoldsUnreadable, source_names_of
from server.knowledge.domain.mcp_worker_source import HINTED_AT, worker_copied
from server.knowledge.domain.removals import Decided
from server.knowledge.domain.source_controls import (
    RULES_UNREADABLE,
    Change,
    merge_blocked,
    new_pass_id,
)
from server.knowledge.domain.source_exclusions import UNREADABLE as EXCLUSIONS_UNREADABLE
from server.knowledge.domain.source_exclusions import ExclusionsUnreadable
from server.knowledge.domain.source_rules import Fetched, RulesUnreadable, recorded_fields
from server.knowledge.domain.sources import (
    BUDGET_UNAVAILABLE,
    CHECKS_HELD_RECORDED,
    CUT_DOCUMENTS,
    CUT_RATE_LIMITED,
    CUT_READER_BOUND,
    CUT_TIME,
    GDRIVE_MIME_TYPES,
    SYNC_WORKER_ACTOR,
    TURN_LEASE_TTL_S,
    KnowledgeSource,
    checks_held_in,
    follow_item,
    governed,
    has_home,
    home,
    include_in,
    is_worker_source,
    json_object,
    mines,
    mirror_synced,
    mirror_uri,
    owner_only,
    prompt_not_before,
    served,
    source_key,
    source_tag,
    turn_lease_name,
)
from server.knowledge.domain.sync_health import FAILING
from server.knowledge.store import documents
from server.knowledge.store import source_requests as request_markers
from server.knowledge.store import sources as store
from server.knowledge.store.document_removals import WHERE_MAX
from server.llm import customer
from server.memory.domain.provenance import pipeline_actor
from server.observability import audit, cost_accumulator
from server.settings import settings
from server.workers import leader, pass_context
from server.workers.holds import Held, hold_seconds
from server.workers.status import set_worker_identity

if TYPE_CHECKING:
    from server.memory.app.decision_extract import ExtractReport

log = logging.getLogger("loom.knowledge.source_sync")

WORKER = "knowledge_source_sync"
# The worker whose turns start from a request marker; a prompt turn is recorded under it.
REQUEST_WORKER = "knowledge_source_requests"
# The share of the pass deadline after which no new source is started.
_BUDGET_FRACTION = 0.75  # not a setting: the shape every cursor-resumed worker uses
# The mirrored sources' share of the time a pass starts work in: every listing of theirs
# reads every file's list, so they are bounded apart from the namespace sources.
_MIRROR_SHARE = 1 / 3  # not a setting: the design's split of a pass
# How a file whose write a required regression suite holds is counted.
CHECKS_HELD_REASON = "write_refused:CHECKS_REQUIRED"
# The sync-state keys of a waiting sync request (`source_ops._asked`): a mirrored source's
# namespace row keeps them and its turn reads them beside the mirror's own state, and the
# complete turn that served the request clears them.
REQUEST_KEYS = ("requested_at", "full", "retry_classes", "retry_for")
# The sync-state key of the files the picture check flagged but found unchanged.
_PICTURES_CHECKED = "pictures_checked"
# Folder and drive checks a full turn has in flight at once.
_CHECKS_AT_ONCE = 10  # not a setting: a bound on one turn's requests at once
# How far behind the listing's start the stamp stays: a file the store stamps just
# before the listing but indexes just after it is listed again next turn.
_STAMP_SKEW_S = 60.0  # not a setting: a margin on the store's own indexing delay
# How long before the pass's deadline a document's model reads stop, so its writes,
# their audit rows and the turn's state write finish inside the pass.
_MINE_MARGIN_S = 30.0  # not a setting: time for the writes after the last read
# A document is not started with less read time than this left: the try would be spent
# on a run cut short. The pass counts as spent instead.
_MIN_MINE_S = 60.0  # not a setting: a small document's read and support check
# A document whose reads run out with at least this share of a pass's read time will not
# finish in any pass: the sync before the leg rarely takes more than a quarter of the
# read time.
_FULL_READ_SHARE = 0.75  # not a setting: a bound on how much of a pass one document may need
# Seconds a concurrent turn's start and its state write wait for the namespace's sources
# lease: up to knowledge_source_sync_concurrency turns of one namespace start together,
# and their state writes queue on it.
TURN_STATE_LEASE_WAIT_S = 30.0  # not a setting: sized to the turns queueing on one lease
# On a workers pod, a source turned less than this share of the sync interval ago is
# skipped: another pod (or a leader of the previous build) ran it.
_DUE_SHARE = 0.5  # not a setting: the pods' passes interleave within one interval
# Uploaded files the extractor reads from their bytes, by the store's type.
_FORMAT_OF_MIME = {
    GDRIVE_MIME_TYPES["pdf"]: "pdf",
    GDRIVE_MIME_TYPES["pptx"]: "pptx",
    GDRIVE_MIME_TYPES["docx"]: "docx",
    GDRIVE_MIME_TYPES["xlsx"]: "xlsx",
    GDRIVE_MIME_TYPES["md"]: "markdown",
    GDRIVE_MIME_TYPES["txt"]: "text",
    GDRIVE_MIME_TYPES["csv"]: "csv",
    GDRIVE_MIME_TYPES["html"]: "html",
}
# Native files exported to a format the extractor reads, with the media type the export
# is sent as: a spreadsheet as XLSX, which holds every tab (a CSV export holds the first
# tab only). The media type picks the extractor route, so the check and the extraction
# of a format resolve to the same service.
_EXPORTED = {GDRIVE_MIME_TYPES["sheets"]: ("xlsx", GDRIVE_MIME_TYPES["xlsx"])}
# Namespaces whose model calls are held, each until its hold ends: the extraction leg
# leaves their documents pending.
_HELD: Held[tuple[str, str]] = Held()


class SourceGone(Exception):
    """The source was removed or replaced during its turn: the turn stops."""


class NotDue(Exception):
    """The source's last turn is younger than half the sync interval: no turn starts."""


class NoPromptTurn(Exception):
    """A prompt turn does not start. With `wait_s` above 0 its marker stays, to be tried
    again once that many seconds have passed; with 0 the marker no longer reads pending
    (another copy's turn took it, or this start cleared it)."""

    def __init__(self, wait_s: float = 0.0) -> None:
        super().__init__()
        self.wait_s = wait_s


class SourcesFailed(RuntimeError):
    """A leg of the pass failed for most of what it handled (sources, or, for the mining,
    the documents tried) in most of the orgs it serves: its one failure note. A source's
    failure is in its sync state, and one org's failures are its own unless most orgs'
    fail; a retirement, which no tenant fails, serves only the orgs it retired for."""


# not a setting: one document tried tells nothing of the model, so a pass's mining is
# judged from two (or from a source that failed whole)
_LEAST_TRIES = 2


@dataclass
class SourceTally:
    """Per org, what one leg of a pass handled and what of it failed (sources for the
    sync and retirement legs, documents tried for mining), and the kinds of the
    failures, each weighed by its failed units."""

    ran: Counter[str] = field(default_factory=Counter)
    failed: Counter[str] = field(default_factory=Counter)
    kinds: defaultdict[str, Counter[str]] = field(default_factory=lambda: defaultdict(Counter))
    # A source failed whole (its mining's read, write or raise): the leg is judged however
    # few units it handled.
    failed_whole: bool = False

    def handled(
        self, src: KnowledgeSource, n: int = 1, *, kind: str = "", failed_whole: bool = False
    ) -> None:
        """`n` units of a source the leg handled, every one of them failing when `kind`
        names a failure's kind (`fail`)."""
        self.ran[src.org] += n
        self.failed_whole |= failed_whole
        if kind:
            self.fail(src, n, kind=kind)

    def fail(self, src: KnowledgeSource, n: int = 1, *, kind: str) -> None:
        """`n` of a source's handled units failing as `kind`: an exception's class, a
        turn's status, `SYNC_FAILED` for a mirrored source, or a mining reason
        (`not_run`, `refused`, `out_of_time`, `too_large_for_pass`, `failed:<class>`);
        a code, never a text."""
        self.failed[src.org] += n
        self.kinds[src.org][kind] += n

    def note(self, leg: str, orgs: set[str], *, unit: str = "sources", least: int = 1) -> None:
        """One failure for the pass, under the leg's name, when the leg handled at least
        `least` units (or a source failed whole) and most of the orgs it serves (`orgs`,
        with those the leg ran for) had most of their units fail."""
        serving = orgs | set(self.ran)
        failing = [o for o, n in self.ran.items() if self.failed[o] * 2 > n]
        judged = self.failed_whole or sum(self.ran.values()) >= least
        if judged and len(failing) * 2 > len(serving):
            # The kind most common in the orgs that failed, not in those that did not.
            kind = sum((self.kinds[o] for o in failing), Counter[str]()).most_common(1)[0][0]
            msg = f"failed for most {unit} in {len(failing)} of {len(serving)} orgs"
            pass_context.note_failure(SourcesFailed(f"{msg} (most often {kind})"), leg)


# Why a turn stopped short: the marks lead its error text, and `TurnResult.cut_reason` is
# what a reader is shown.
class TurnMark(StrEnum):
    PASS_BOUND = "pass bound reached"
    INCOMPLETE_SEARCH = "listing: incomplete search"
    ITEM_LOST = "listing: an item listed nothing"
    INCOMPLETE_RESULT = "listing: incomplete result"


class _Unread(Enum):
    UNREAD = "unread"


@dataclass(frozen=True)
class _Uncharged:
    """A failure that names a dependency (`failures.dependency_of_reason`), not charged
    to its item yet (`wait`)."""

    f: dict[str, Any]
    reason: str
    error: str
    dependency: failures.Dependency
    service: str = ""  # the extractor service an extractor failure came from


# What an item fetched and written proves answered. Not the extractor: a written item
# may not have been extracted, so its failures wait for the turn's end.
_EXERCISED = frozenset({"embedder", "store", "upstream"})


@dataclass
class TurnResult:
    """What one turn did to one source, as its sync state records it."""

    status: str = "ok"
    documents_seen: int = 0
    changed: int = 0
    removed: int = 0
    # Retirements a legal hold keeps back: each a `deferred` removal record, run once
    # the hold is released (`hold_release`).
    deferred: int = 0
    unconverted: int = 0
    skipped: int = 0
    # Files written with their comments cut at the bound, or without them unread.
    comments_cut: int = 0
    comments_unread: int = 0
    # What the secret screen did over the turn's writes: values masked and held, and
    # documents the source's refuse policy kept out (`screening.sync_turn`).
    secrets_masked: int = 0
    secrets_held: int = 0
    documents_refused: int = 0
    error: str = ""
    # Why the turn stopped short (the pass bound, an incomplete listing, a lost item),
    # each once; they lead the error text.
    marks: list[TurnMark] = field(default_factory=list)
    # Which of the pass's bounds stopped the turn (CUT_DOCUMENTS or CUT_TIME), the first
    # one it met; '' when none did.
    pass_bound: str = ""
    # What else a turn that did not fail noted: an item or file it could not read. With
    # the marks and the held-back count, shown as the error when there is none.
    note: str = ""
    # New documents the turn may still write: set by a read of every copy, else read once
    # when a new item first needs it (`_source_full`). A turn that never reads its copies
    # keeps a bound of 0, so it writes nothing new.
    room: int | _Unread = _Unread.UNREAD
    # LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS as this turn read it.
    bound: int = 0
    # Every live copy, flagged `searchable`, when the turn read them all (a full listing,
    # or a kind that reads every copy each turn): what `retire_absent` finds absent in.
    # None after a read of the listed addresses alone, and once the turn is recorded.
    copies: list[dict[str, str]] | None = None
    # The addresses the turn wrote, and those an item moved away from (`_retire_moved`):
    # `copies` was read before both, so `retire_absent` leaves them.
    addresses_touched: set[str] = field(default_factory=set)
    # New files held back past the room.
    held: int = 0
    # New files held back because the org holds its documents limit.
    quota_held: int = 0
    # Under the Postgres authority, the org's documents room as this turn read it once
    # (`_org_full`); None: no limit to hold back for.
    org_room: int | None | _Unread = _Unread.UNREAD
    # What legal holds cover where the source's documents live, read once a turn when a
    # retirement first asks (`_turn_holds`); None: they could not be read.
    holds: HeldSet | None | _Unread = _Unread.UNREAD
    # Why files were unconverted: reason -> count.
    reasons: dict[str, int] = field(default_factory=dict)
    # Files waiting on a failure that may pass: id -> [revision, passes, reason].
    waits: dict[str, list[Any]] = field(default_factory=dict)
    # The turn read the stored waits; one that never did leaves them as stored.
    waits_read: bool = False
    # Files whose write a required regression suite holds: id -> the record
    # (`hold_for_checks`). Read and stored with the waits.
    checks_held: dict[str, dict[str, Any]] = field(default_factory=dict)
    # The held files whose text the suite passes by now, or no longer covers: this turn
    # fetches and writes them. Never stored (`_read_held`).
    checks_released: set[str] = field(default_factory=set)
    # Held files past the record's bound: counted, not recorded.
    checks_held_over: int = 0
    # The files the source's state holds once the turn is recorded, as its status
    # counts them (`checks_held_in`): what the pass's result adds up.
    checks_held_total: int = 0
    # The files `sync_item` handled, so a full and complete turn drops the records of
    # the files it did not see.
    checks_seen: set[str] = field(default_factory=set)
    # The sync request whose full sync reset the waits, so it resets them once.
    waits_reset_for: str = ""
    # The full listing a periodic retry of given-up files was granted under, so the
    # retry is granted again only after a full listing completed.
    retry_granted_for: str | None = None
    # Every listed file was handled, so the stamp may move.
    complete: bool = True
    # The newest revision the listing returned, capped at the listing's start.
    newest: str = ""
    full: bool = False
    # A kind's own bookkeeping, written into the sync state as it is.
    kind_state: dict[str, Any] = field(default_factory=dict)
    # A mirrored source's mirror, once its turn knows it: the state the turn derived
    # from the mirror's documents is written there (`_write_state`).
    mirror: str = ""
    # The turn failed because the owner disconnected the worker account a copied source
    # reads through: the pass leaves it out of its tally (`PassResult.refused_orgs`).
    owner_revoked: bool = False
    # What the sync gate could not read (`source_gate.Blocked.found`), and every state it
    # tried: `_record_turn` merges them into the sync state's `blocked`.
    blocked: list[str] = field(default_factory=list)
    block_checked: tuple[str, ...] = ()
    # A rate-limited turn: when the source's upstream budget lets the next request out,
    # ISO UTC; '' on any other ending.
    paused_until: str = ""
    # Dependency failures not charged yet: an item written later charges those of the
    # dependencies its write exercised (`answered`); the turn's end asks each other
    # dependency once (`resolve_uncharged`).
    uncharged: list[_Uncharged] = field(default_factory=list)
    # Dependency failures in a row with no item written between them.
    streak: int = 0
    # The hold the turn's end set, as the sync state records it; None when it set none.
    dependency_hold: dict[str, Any] | None = None
    # The files a retry request's class grant gave one more try (`start_waits`).
    requeued: int = 0
    # When the turn started, ISO UTC: a first full listing's start (`changes_from`).
    started_at: str = ""

    def fail(self, status: str, error: str) -> None:
        """The turn ends `status` with `error`, as a pair: the first plain failure
        stays, and a turn-wide status (a rate limit, a refused credential) replaces it."""
        self.complete = False
        if not self.error or status != "failed":
            self.status, self.error = status, error

    def answered(self) -> None:
        """An item was fetched and written: the dependencies its write exercised
        answered, so their uncharged failures were their items' own, charged with class
        `dependency`, and the streak ends."""
        self.streak = 0
        dependency_holds.answered("embedder", "store")  # the write embedded and committed
        keep = []
        for u in self.uncharged:
            if u.dependency in _EXERCISED:
                _charge(u.f, self, u.reason, u.error)
            else:
                keep.append(u)
        self.uncharged = keep

    def set_dependency_hold(self, record: dict[str, Any]) -> None:
        """A dependency confirmed down ended the turn, with nothing charged to its items:
        the status names the hold, unless a turn-wide status (a refused credential, a
        rate limit) already ended it. The first hold set stays."""
        self.complete = False
        if self.dependency_hold is None:
            self.dependency_hold = record
        if self.status in ("ok", "failed"):
            self.fail("dependency_hold", f"{self.dependency_hold['dependency']} unavailable")

    def block(self, b: source_gate.Blocked) -> None:
        """Governed state could not be read; nothing was listed or fetched. Called only
        by `_sync_turn`."""
        self.blocked = list(b.found)
        self.block_checked = b.checked
        self.fail("blocked", b.reason)

    def mark(self, why: TurnMark, *, bound: str = "") -> None:
        """Record why the turn stopped short, once: it keeps its stamp and retires
        nothing more. The pass bound goes first, with which of the pass's two bounds
        it was (`bound`); the first one given stays."""
        self.complete = False
        if why is TurnMark.PASS_BOUND:
            self.pass_bound = self.pass_bound or bound
        if why in self.marks:
            return
        if why is TurnMark.PASS_BOUND:
            self.marks.insert(0, why)
        else:
            self.marks.append(why)

    @property
    def cut(self) -> bool:
        """The pass bound stopped the turn before every file was handled."""
        return TurnMark.PASS_BOUND in self.marks

    @property
    def cut_reason(self) -> str:
        """Which bound cut the turn short, one of `CUT_REASONS`; '' when it ran to its
        end. The pass bound leads, as it leads the error text: a listing mark is set
        before any document is handled, so it would otherwise hide every pass cut."""
        if self.pass_bound:
            return self.pass_bound
        if self.status == "rate_limited":
            return CUT_RATE_LIMITED
        if any(mark is not TurnMark.PASS_BOUND for mark in self.marks):
            return CUT_READER_BOUND
        return ""

    @property
    def state_error(self) -> str:
        """The marks, then the held-back count and the notes, cut to 200 characters."""
        held = f"too_many_documents: {self.held} new files past {self.bound}" if self.held else ""
        full = (
            f"quota_exceeded: {self.quota_held} new files past the org's documents limit"
            if self.quota_held
            else ""
        )
        return "; ".join([*self.marks, *filter(None, [held, full, self.note])])[:200]

    def unconverted_for(self, reason: str) -> None:
        self.unconverted += 1
        self.reasons[reason] = self.reasons.get(reason, 0) + 1


@dataclass
class PassResult:
    """Public pass summary; mirrored turns contribute codes, never document figures."""

    private_work: bool = False
    sources: int = 0
    synced: int = 0
    changed: int = 0
    removed: int = 0
    # Retirements a legal hold keeps back, each a deferred removal record.
    deferred: int = 0
    unconverted: int = 0
    skipped: int = 0
    # Documents of removed sources retired at an admin's request.
    retired: int = 0
    # Documents the extraction leg mined, rows it tagged source-changed, documents it
    # gave up on, and sources whose pending documents it left for a later pass.
    extracted: int = 0
    flagged_pinned: int = 0
    unextracted: int = 0
    extract_deferred: int = 0
    # Sources whose turn ended with a status other than ok or failed outright, plus one
    # for each document's failed extraction try.
    failed: int = 0
    # Files a required regression suite holds in the synced sources once their turns are
    # recorded: the sum of what each source's status counts.
    checks_held: int = 0
    # Per leg, what it handled and failed: sync turns that ran to an end (mirrored ones
    # included), the documents mining tried, and retirement. Each notes at most one
    # failure for the pass (`SourceTally.note`). Not in the pass summary
    # (`workers.source_sync.outcome`).
    turns: SourceTally = field(default_factory=SourceTally)
    mining: SourceTally = field(default_factory=SourceTally)
    retiring: SourceTally = field(default_factory=SourceTally)
    # Orgs with a turn whose credential the provider refused, a turn left out of the
    # tally: only its org can rotate it, however many orgs hold one (dormant accounts), so
    # it tells nothing of the worker. Neither does a copied source's turn whose owner
    # disconnected the worker account (`TurnResult.owner_revoked`), left out the same way.
    # An org whose every turn was left out counts only in a leg that ran for it (mining
    # the documents it stored before, say).
    refused_orgs: set[str] = field(default_factory=set)
    # Sources this process left to another copy: one held the source's turn lease, or, on a
    # workers pod, turned it within half the sync interval (`_turned_lately`). Each counts
    # neither way: the sync leg serves its org only through another source (`run_sync`).
    left_to_others: set[str] = field(default_factory=set)
    # The pass bound stopped the pass before every source, or every file of one, was
    # handled; `cut_reason` is which of its two bounds did first (CUT_DOCUMENTS or
    # CUT_TIME). Set by `cut_on` alone.
    cut: bool = False
    cut_reason: str = ""
    errors: list[str] = field(default_factory=list)
    # The shared dependency whose hold stopped the pass, and when the hold ends (ISO UTC);
    # None when none did (`_held`).
    held: dict[str, str] | None = None

    def cut_on(self, bound: str) -> None:
        """The pass stopped short at `bound`; the first bound given stays."""
        self.cut = True
        self.cut_reason = self.cut_reason or bound


@dataclass
class Pass:
    """What every turn of one pass shares: the time budget, per uploaded format whether an
    extractor serves it (None: its service could not be read this pass), and the source
    workers that gave a watch call no answer. `left` is a turn's own document budget
    (`_turn_pass`), or the pass's for its retirements and mining."""

    budget: PassBudget
    left: int
    formats: dict[str, bool | None] = field(default_factory=dict)
    # Names the removal records the pass's retirements a legal hold keeps back write.
    pass_id: str = field(default_factory=lambda: "p_" + uuid.uuid4().hex[:12])
    # The source workers that gave a watch call no answer in this pass, by the channel's
    # deadline or for a failed connection: no later turn of the pass sends them one, so a
    # worker that hangs costs the pass one deadline and not one a source.
    unwatched: set[UUID] = field(default_factory=set)

    def cut_by(self) -> str:
        """Which of the pass's bounds is reached: the document bound before the time
        budget; '' while neither is."""
        if self.left <= 0:
            return CUT_DOCUMENTS
        if self.budget.exhausted():
            return CUT_TIME
        return ""

    def spent(self) -> bool:
        return bool(self.cut_by())


def _now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()


def _cursor_of(src: KnowledgeSource) -> str:
    return source_key(src.org, src.namespace, src.name)


def _budget() -> PassBudget:
    started = time.monotonic()
    seconds = float(settings.knowledge_source_sync_max_pass_seconds) * _BUDGET_FRACTION
    return PassBudget(started, started + seconds)


async def run_sync(
    *, org: str = "", namespace: str = "", only: str = "", full: bool = False
) -> PassResult:
    """One pass over every active source, or over one namespace's (`org`,
    `namespace`, and `only` one source by name). `full` records a full sync request
    for each (`source_ops.request_full_sync`), as `sync_now(full=true)` does. While an
    embedder, extractor or store outage holds this process (`dependency_holds`), no turn,
    mirrored leg or mining starts (`_held`); a source whose upstream its last turn held
    waits out the hold unless a sync was asked for since (`_upstream_held`). The mining
    leg reads only the sources whose turn ran on this process."""
    result = PassResult()
    run = Pass(budget=_budget(), left=int(settings.knowledge_source_sync_documents_per_turn))
    deployment_wide = _deployment_wide()
    found = await store.all_active_sources()
    # A source of an org that is not active on this cell waits; a shut cell gate takes
    # none. Retirements below delete, and run either way.
    refused = await org_registry.work_refused()
    found = [s for s in found if org_registry.takes_work(s.org, refused)]
    if org:
        found = [s for s in found if (s.org, s.namespace) == (org, namespace)]
    if only:
        found = [s for s in found if s.name == only]
    if deployment_wide:
        # An admin's delete request goes first, before the backlog of changed files and
        # before anything that reads the code registry.
        await _retire_removed_sources(run, result, org=org, namespace=namespace, only=only)
    if found:
        # The repository tags come from the registry: refresh it once per pass (cached per
        # code_repos_refresh_seconds, on every pod whose turns read it), and stop the pass
        # (RegistryUnread) while it has never been read.
        await repo_registry.refresh_db_repos()
        require_registry_read()
    usable = await _usable(found)
    # A pod without the deployment lease leaves the mirrored sources and the delete
    # requests to the lease's holder. Its pass is not idle while there are any: its loop
    # runs on should the lease move to this pod, and its next pass, which then takes them,
    # comes an interval later, not an idle interval.
    left_to_holder = not deployment_wide and await _holder_work(usable)
    usable = [s for s in usable if deployment_wide or not _mirrored(s)]
    serving = usable  # the sources whose orgs the sync note counts against
    if full:
        for src in usable:
            await source_ops.request_full_sync(src)
    states = await _states(usable)
    if (hold := dependency_holds.held_shared()) is not None:
        return _held(result, hold)
    mirrored = [s for s in usable if _mirrored(s)]
    if mirrored:
        # Until a third of the pass's start window; the namespace sources then have the
        # rest of the pass's own budget, and their document bound is their own.
        await _sync_mirrored(mirrored, states, run.budget, result)
    now = datetime.now(UTC)
    usable = [s for s in usable if not _mirrored(s)]
    # Each source's sync detail, decoded once for the checks below.
    details = {_cursor_of(s): _detail_of(states, s) for s in usable}
    held_back = {key for key, detail in details.items() if _upstream_held(detail, now)}
    usable = [s for s in usable if _cursor_of(s) not in held_back]

    def requested(src: KnowledgeSource) -> str:
        return _requested(details[_cursor_of(src)])

    asked = sorted(filter(requested, usable), key=requested)
    rest = sorted(itertools.filterfalse(requested, usable), key=_rank, reverse=True)
    # On a workers pod, a source another copy turned lately is left before its leases are
    # taken; `_turn_start` judges the rest again on the state it reads fresh. The rotation
    # runs over the whole ranking, so the cursor keeps its place.
    lately = {_cursor_of(s) for s in rest if _turned_lately(details[_cursor_of(s)])}
    result.left_to_others |= lately
    rotated = rotate_to(rest, pass_context.resume_cursor(), key=_cursor_of)
    order = asked + [s for s in rotated if _cursor_of(s) not in lately]
    result.sources = len(order) + len(mirrored)
    turned = await _sync_order(order, rest, run, result)
    # Orgs whose every turn was left out of the tally (`PassResult.refused_orgs`).
    left_out = result.refused_orgs - set(result.turns.ran)
    # Nothing a tenant does fails a retirement (it deletes Loom's own copies, with no
    # credential), so it is judged against the orgs it retired for alone.
    result.retiring.note("retirement", set())
    # The sync serves the orgs with a source the pass did not leave to another copy, those
    # the bound left for the next pass included; the mining, which reads only the sources
    # this process turned (another pod mines its own), those sources' orgs.
    synced = {s.org for s in serving if _cursor_of(s) not in result.left_to_others}
    result.turns.note("sync", synced - left_out)
    if (hold := dependency_holds.held_shared()) is not None:
        return _held(result, hold)
    await _extract_pending(turned, run, result)
    result.mining.note(
        "mining", {s.org for s in turned} - left_out, unit="documents", least=_LEAST_TRIES
    )
    # A source an upstream hold kept out turns again at the next pass, not the idle one, and
    # so does one another copy turned lately or the deployment lease's holder works on.
    if not (order or mirrored or result.retired or held_back or lately or left_to_holder):
        pass_context.mark_idle()
    return result


def _deployment_wide() -> bool:
    """Whether this process runs the pass's deployment-wide legs, the retirements of
    removed sources and the mirrored sources: every process where the sync is not sharded,
    and among the workers pods the holder of a fresh deployment lease (`leading_term`). A
    holder whose renewals lapsed, which another pod may have replaced, starts none; the
    legs ask again before each source."""
    return not leader.runs_shards() or leader.leading_term() is not None


async def _holder_work(usable: list[KnowledgeSource]) -> bool:
    """Whether a deployment-wide leg has work this process leaves to the deployment lease's
    holder: a mirrored source among `usable`, or a removed source whose documents an admin
    asked to retire and which this build retires (`_retire_removed_sources`)."""
    if any(_mirrored(s) for s in usable):
        return True
    return any(served(s) for s in await store.pending_delete_sources())


def _held(result: PassResult, hold: dependency_holds.Hold) -> PassResult:
    """A pass a shared dependency's hold stopped. Marked behind, never idle, so the next
    pass comes after `knowledge_source_sync_held_interval_seconds`, never the interval or
    the idle interval: `despite_failures`, since the turns the hold ended count as failed
    and would make the pass partial."""
    result.held = {"dependency": hold.dependency, "until": hold.until.isoformat()}
    pass_context.mark_behind(despite_failures=True)
    return result


def _upstream_held(detail: Mapping[str, Any], now: datetime) -> bool:
    """Whether the source's last turn, by its sync detail, held its upstream past `now` and
    no sync was asked for since the hold began: a person's request ends an upstream hold.
    The hold is never longer than `failures.HOLD_MAX_S`, so the source turns again within a
    pass or two."""
    held = detail.get("dependency_hold")
    if not isinstance(held, dict) or held.get("dependency") != "upstream":
        return False
    until = parse_iso_aware(held.get("until"))
    if until is None or until <= now:
        return False
    since, asked = parse_iso_aware(held.get("since")), parse_iso_aware(detail.get("requested_at"))
    return not (since is not None and asked is not None and asked > since)


async def _sync_order(
    order: list[KnowledgeSource], rest: list[KnowledgeSource], run: Pass, result: PassResult
) -> list[KnowledgeSource]:
    """Each source's turn in `order`, up to knowledge_source_sync_concurrency at once, each
    with its own document budget (`_turn_pass`). Once the pass's time is spent nothing more
    starts, and the cursor names the first source that did not start, so every source
    turns once per sweep of the rotation. Once a turn set a shared dependency's hold,
    nothing more starts either, and the cursor names the next source. The sources whose
    turn ran to an end on this process, for the mining leg."""
    turned: list[KnowledgeSource] = []

    async def one(src: KnowledgeSource) -> None:
        turn = await _sync_one(src, _turn_pass(run), result, lease_wait_s=TURN_STATE_LEASE_WAIT_S)
        if turn is not None:
            turned.append(src)

    async def starts(turns: InFlight) -> None:
        for i, src in enumerate(order):
            await turns.room()
            if turns.error is not None or dependency_holds.held_shared() is not None:
                pass_context.set_cursor(_cursor_of(src))
                return
            if run.budget.exhausted():  # which checks for a stop
                pass_context.set_cursor(_cursor_of(src))
                result.cut_on(CUT_TIME)
                return
            # A source in flight counts as started: a pass cancelled inside it resumes at
            # the next one.
            pass_context.set_cursor(_cursor_of(_after(order, i + 1, rest)))
            turns.start(one(src))

    await InFlight(int(settings.knowledge_source_sync_concurrency)).run(starts)
    return turned


def _turn_pass(run: Pass) -> Pass:
    """A turn's own document budget over the pass's shared time budget, formats,
    pass id and unwatched workers: `replace` is shallow, so those are the same objects,
    and a number on `Pass` is the turn's own."""
    return dataclasses.replace(run, left=int(settings.knowledge_source_sync_documents_per_turn))


def _rank(src: KnowledgeSource) -> bytes:
    """The source's rendezvous rank on this pod (`shards.rank` of this pod's member name and
    the source id). Each pod starts the sources it ranks highest first, so pods rarely
    reach for the same source's lease."""
    return shards.rank(shards.host(), src.source_id)


def _after(order: list[KnowledgeSource], i: int, rest: list[KnowledgeSource]) -> KnowledgeSource:
    """The source the pass resumes at once every source of `order` before `i` started."""
    return order[i] if i < len(order) else (rest or order)[0]


async def _sync_mirrored(
    mirrored: list[KnowledgeSource],
    states: dict[str, dict[str, str]],
    whole: PassBudget,
    result: PassResult,
) -> None:
    """The mirrored sources start work in the first quarter of the pass under their own
    document bound, the one synced longest ago first, so every source gets its turn
    however many there are. A sync request goes in that rotation
    too: a source whose turns keep ending incomplete (one with more changed files than
    the bound) keeps its request, and going first on it would starve the rest. Up to
    `knowledge_source_worker_turn_concurrency` worker copy turns run at once; a native
    mirrored source's turn runs alone, once those in flight finish."""
    run = Pass(
        budget=whole.phase(1 - _MIRROR_SHARE),
        left=int(settings.knowledge_source_mirror_documents_per_pass),
    )

    def synced_at(src: KnowledgeSource) -> str:
        return str(_detail_of(states, src).get("last_synced_at") or "")

    order = _in_turn(mirrored, synced_at)
    turns = InFlight(settings.knowledge_source_worker_turn_concurrency)
    await turns.run(functools.partial(_start_mirrored, order, run, result))


def _in_turn(
    sources: list[KnowledgeSource], synced_at: Callable[[KnowledgeSource], str]
) -> list[KnowledgeSource]:
    """The sources synced longest ago first. Among those last synced at the same time (all
    the never-synced ones, say), the orgs take turns, and within an org its namespaces, so
    one tenant's many sources never hold a pass's turns from the others. Sources of one
    namespace keep the order given."""
    tied: dict[str, dict[str, dict[str, list[KnowledgeSource]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(list))
    )
    for src in sources:
        tied[synced_at(src)][src.org][src.namespace].append(src)
    order: list[KnowledgeSource] = []
    for at in sorted(tied):
        orgs = tied[at]
        order += _round_robin(
            _round_robin(orgs[org][ns] for ns in sorted(orgs[org])) for org in sorted(orgs)
        )
    return order


def _round_robin(lists: Iterable[list[KnowledgeSource]]) -> list[KnowledgeSource]:
    """The first of each list, then the second of each, and so on; a list used up drops
    out, so the work is one step per source."""
    queues = [deque(x) for x in lists]
    out: list[KnowledgeSource] = []
    while queues:
        out += [q.popleft() for q in queues]
        queues = [q for q in queues if q]
    return out


async def _start_mirrored(
    order: list[KnowledgeSource], run: Pass, result: PassResult, turns: InFlight
) -> None:
    """Start each mirrored turn in order. Once the phase is out of time, stopped, a turn
    raised, a shared dependency is held or the deployment lease went stale
    (`_deployment_wide`), none starts; those in flight finish before the phase ends."""

    def stopped() -> bool:
        return (
            turns.error is not None
            or run.budget.exhausted()  # which checks for a stop
            or dependency_holds.held_shared() is not None
            or not _deployment_wide()  # the deployment lease went stale
        )

    for src in order:
        # A native turn reads the document bound and spends it later, across awaits, so it
        # runs with no other turn in flight; a worker copy reserves its place as it asks.
        await turns.room()
        if stopped():
            return
        if not worker_copied(src):
            if run.left <= 0:
                continue  # past the document bound: skipped without waiting for the others
            await turns.settle(0)
            if stopped():
                return
            if run.left > 0:
                await _sync_one(src, run, result)
            continue
        # A worker copy's access checks spend only time, so its turn starts past the
        # document bound; its copies wait for a pass with room.
        turns.start(_sync_one(src, run, result))


async def _usable(found: list[KnowledgeSource]) -> list[KnowledgeSource]:
    """The sources a pass syncs: those whose namespace is active, of the sources this
    build serves and the mirrored ones its worker writes (worker copies among them), the
    latter only while auth is on."""
    # With auth off there is no reader a mirror's lists could be checked against.
    mirrors_on = settings.auth_actually_required()
    syncable = [s for s in found if served(s) or (_mirrored(s) and mirrors_on)]
    inactive = await store.inactive_namespaces(sorted({(s.org, s.namespace) for s in syncable}))
    return [s for s in syncable if (s.org, s.namespace) not in inactive]


async def _states(found: list[KnowledgeSource], *, maps: bool = False) -> dict[str, dict[str, str]]:
    """Each source's stored sync state, by cursor; with `maps`, its maps keyed by
    document too (`store.read_states`)."""
    states = await store.read_states_across(
        {(s.org, s.namespace, s.name): s.source_id for s in found}, maps=maps
    )
    return {source_key(*key): state for key, state in states.items()}


def _detail_of(states: dict[str, dict[str, str]], src: KnowledgeSource) -> dict[str, Any]:
    """The source's sync detail in `states`, as `_states` reads them; {} when it has none."""
    return json_object(states.get(_cursor_of(src), {}).get("detail", ""))


def _requested(detail: Mapping[str, Any]) -> str:
    """When a sync of the source was asked for, by its sync detail; '' when none was."""
    return str(detail.get("requested_at") or "")


def _turn_operation(worker: str) -> str:
    """The operation of a sync turn's one ledger row and of its statements' tag: its own,
    so the mining calls' share of the cap (`_over_cap`) counts no sync spend."""
    return f"worker.{worker}.turn"


def _source_tag(src: KnowledgeSource, worker: str) -> str:
    """The `log_comment` of a source's statements outside its turn's ledger row
    (`_turn_row`): the worker and the source, or the worker alone at a prompt turn's
    start, whose marker names no source id."""
    return f"worker.{worker}:{src.source_id}" if src.source_id else f"worker.{worker}"


@contextlib.asynccontextmanager
async def _source_turn(src: KnowledgeSource, worker: str = WORKER) -> AsyncIterator[leases.Lease]:
    """The source's lease (LeaseBusy when another copy holds it), its tenant for
    the embedding calls, and the worker's actor for every write. The turn's queries
    and spend are attributed to `worker`, and its queries are tagged by `_source_tag`
    until the turn's ledger row (`_turn_row`) or a mining leg tags them with its turn
    id, which that row joins to the source; private work (a mirrored turn) sends none."""
    pass_context.set_namespace(src.namespace)
    set_worker_identity(worker, org=src.org, namespace=src.namespace)
    async with leases.cluster_lease(
        turn_lease_name(src.org, src.namespace, src.name), ttl_s=TURN_LEASE_TTL_S
    ) as lease:
        with (
            customer.for_org(src.org, namespace=src.namespace),
            pipeline_actor(SYNC_WORKER_ACTOR),
            query_tag(_source_tag(src, worker)),
        ):
            yield lease


@dataclass
class _TurnOutcome:
    """How a sync turn ended, as its ledger row reports it: '' for a turn that did not
    fail, else the status the pass tallies it under (`_turn_failed`), or the name of the
    exception that ended it."""

    error_code: str = ""


@contextlib.contextmanager
def _turn_row(src: KnowledgeSource, worker: str) -> Iterator[_TurnOutcome]:
    """The sync turn's source turn and its one ledger row, written at its end whatever it
    spent, with the turn's own spend alone (a concurrent turn runs beside others) under
    its source and turn id, and with how it ended: the caller sets the outcome it yields
    from the turn's result, and a raise sets the exception's name. Entered once
    `_turn_start` read the registration, for a pass's turn and a prompt turn alike, so
    the start's reads are tagged by `_source_tag`, not by the turn id. A mirror's turn
    writes none: its spend goes to the mirror's private ledger
    (`private_sync.mirror_costs`)."""
    from server.workers.cost_event import emit_worker_cost_event_for

    outcome = _TurnOutcome()
    if _mirrored(src):
        yield outcome
        return
    operation = _turn_operation(worker)
    started = time.monotonic()
    with (
        source_context.for_source(src.source_id, operation=operation),
        cost_accumulator.isolated_op(),
    ):
        try:
            yield outcome
        except BaseException as e:
            outcome.error_code = type(e).__name__
            raise
        finally:
            emit_worker_cost_event_for(
                org=src.org,
                namespace=src.namespace,
                operation=operation,
                started=started,
                always=True,
                success=not outcome.error_code,
                error_code=outcome.error_code,
            )


async def _sync_one(
    src: KnowledgeSource,
    run: Pass,
    result: PassResult,
    *,
    prompt: bool = False,
    lease_wait_s: float = source_ops.SOURCES_LEASE_WAIT_S,
) -> TurnResult | None:
    """One source's turn. With `prompt`, the request worker's: `src` carries the
    marker's org, namespace and name alone, and NoPromptTurn says the turn did not
    start (`_prompt_start`). `lease_wait_s`: how long its start and its state write wait
    for the namespace's sources lease."""
    if not _mirrored(src):
        return await _sync_turn(src, run, result, prompt=prompt, lease_wait_s=lease_wait_s)
    result.private_work = True
    with private_sync.scope():
        return await _sync_turn(src, run, result)


async def _turn_start(
    src: KnowledgeSource, *, prompt: bool = False, wait_s: float = source_ops.SOURCES_LEASE_WAIT_S
) -> tuple[KnowledgeSource, dict[str, str]]:
    """The registration and the sync state a turn runs on, read under the namespace's
    sources lease once the turn's own lease is held. The pass read both earlier, to
    order the turns: another copy's turn, a request or an update may have written
    since, and a turn run on the older copy would write its waits and bookkeeping
    back over them. SourceGone when the source was removed or replaced since the pass
    read it; NotDue when a namespace source was turned within half the interval
    (`_turned_lately`, judged on this fresh read); OverloadedError when the sources lease
    stays busy past its wait. A pass's turn of a source the request worker serves clears
    the source's pending marker: the turn serves the request, which then starts no second
    one."""
    async with source_ops.sources_lease(src.org, src.namespace, wait_s=wait_s):
        with sequential_reads():
            if prompt:
                return await _prompt_start(src)
            fresh = await _registered(src)
            if fresh is None:
                raise SourceGone(_cursor_of(src))
            states = await store.read_states(
                src.org, src.namespace, {src.name: fresh.source_id}, maps=True
            )
            detail = json_object((states.get(src.name) or {}).get("detail", ""))
            if not _mirrored(fresh) and _turned_lately(detail):
                raise NotDue(_cursor_of(src))
            marked = served(fresh) and await request_markers.read(src.org, src.namespace, src.name)
            if marked and not await source_ops.erasure_open(src.org, src.namespace):
                await request_markers.write(src.org, src.namespace, src.name, pending=False)
    return fresh, states.get(src.name) or {}


def _turned_lately(detail: Mapping[str, Any]) -> bool:
    """Whether a pass's turn leaves the source to the pod that turned it: on a workers pod
    that runs sync turns (`leader.runs_shards`), the source's last turn ended within half
    the sync interval, no sync was asked for and its last turn was not held by a
    dependency (a held source turns once its hold ends). Elsewhere one process syncs,
    whose passes reach a source an interval apart, and `loom knowledge sync` turns it
    whatever its last turn. A last turn whose time cannot be read is not recent."""
    if not leader.runs_shards() or detail.get("requested_at") or "dependency_hold" in detail:
        return False
    at = parse_iso_aware(detail.get("last_synced_at"))  # every build's turn writes it
    within_s = _DUE_SHARE * float(settings.knowledge_source_sync_interval_seconds)
    return at is not None and (datetime.now(UTC) - at).total_seconds() < within_s


async def _prompt_start(src: KnowledgeSource) -> tuple[KnowledgeSource, dict[str, str]]:
    """The registration and the sync state a prompt turn runs on, its marker cleared;
    the caller holds the turn's lease and the namespace's sources lease. NoPromptTurn
    otherwise. Nothing is written when the marker no longer reads pending (another
    copy's turn took it), and the marker stays (`wait_s`) while an erasure of the
    namespace will still run or the gap since the source's last turn has not passed.
    The marker is cleared, with no turn, when no prompt turn serves it: a source that
    is gone or not shown to every reader of its namespace, an inactive namespace, a
    state with no request, a last turn that did not end ok. A request, if there is
    one, then stays for the pass."""
    org, ns, name = src.org, src.namespace, src.name
    if not await request_markers.read(org, ns, name):
        raise NoPromptTurn
    gap_s = float(settings.knowledge_source_sync_request_gap_seconds)
    if await source_ops.erasure_open(org, ns):
        raise NoPromptTurn(wait_s=gap_s)
    fresh = await store.get_source(org, ns, name)
    state: dict[str, str] = {}
    if fresh is not None and served(fresh) and not await store.inactive_namespaces([(org, ns)]):
        state = (await store.read_states(org, ns, {name: fresh.source_id}, maps=True)).get(
            name
        ) or {}
    detail = json_object(state.get("detail", ""))
    asked = bool(detail.get("requested_at")) and str(detail.get("status") or "ok") == "ok"
    hold_s = float(settings.knowledge_source_sync_interval_seconds)
    not_before = prompt_not_before(detail, gap_s=gap_s, hold_s=hold_s) if asked else None
    if not_before is not None:
        wait_s = (not_before - datetime.fromisoformat(_now_iso())).total_seconds()
        if wait_s > 0:
            raise NoPromptTurn(wait_s=wait_s)
    await request_markers.write(org, ns, name, pending=False)
    if fresh is None or not asked:
        raise NoPromptTurn
    return fresh, state


async def _sync_turn(
    src: KnowledgeSource,
    run: Pass,
    result: PassResult,
    *,
    prompt: bool = False,
    lease_wait_s: float = source_ops.SOURCES_LEASE_WAIT_S,
) -> TurnResult | None:
    worker = REQUEST_WORKER if prompt else WORKER
    try:
        async with _source_turn(src, worker):
            # A start that fails (a busy sources lease) ends the turn here: no turn
            # runs on the pass's older copy, and nothing is written.
            src, state = await _turn_start(src, prompt=prompt, wait_s=lease_wait_s)
            started_at = _now_iso()
            with _turn_row(src, worker) as outcome:
                # Every upstream call of the turn draws from the source's budget, waiting
                # out a refusal until the pass's end: a turn runs past the pass's start
                # window.
                with source_draw.sync_scope(src, deadline=_pass_end(run)) as draws:
                    try:
                        turn, gate = await _kind_turn(src, state, run)
                    except SourceGone:
                        log.info(
                            "knowledge_source_sync: %s was removed during its turn",
                            _cursor_of(src),
                        )
                        return None
                    await resolve_uncharged(src, json_object(state.get("detail", "")), turn)
                turn.started_at = started_at
                _budget_ending(src, turn, draws)
                await _end_turn(src, state, gate, turn, wait_s=lease_wait_s)
                if _mirrored(src) and turn.mirror:
                    # A mirror's copies are retagged in its private scope, never by the
                    # governance pass, under bounds of their own from the turn's end.
                    mirrored = dataclasses.replace(src, mirror=turn.mirror)
                    await catalog_leg.in_turn(mirrored, pass_end=_pass_end(run))
                outcome.error_code = turn.status if _turn_failed(src, turn) else ""
    except leases.LeaseBusy:
        log.info("knowledge_source_sync: %s is being synced by another copy", _cursor_of(src))
        result.left_to_others.add(_cursor_of(src))
        return None
    except SourceGone:
        log.info("knowledge_source_sync: %s was removed before its turn", _cursor_of(src))
        return None
    except NotDue:
        log.debug("knowledge_source_sync: %s was turned within the interval", _cursor_of(src))
        result.left_to_others.add(_cursor_of(src))
        return None
    except NoPromptTurn:
        raise  # the request worker's to read: its marker waits, or is no longer pending
    except Exception as e:  # noqa: BLE001 — one source's failure must not stop the others
        result.turns.handled(src, kind="SYNC_FAILED" if _mirrored(src) else type(e).__name__)
        if _mirrored(src):
            _mirror_failure(src, result)
            return None
        result.errors.append(f"{_cursor_of(src)}: {type(e).__name__}")
        result.failed += 1
        log.warning("knowledge_source_sync: %s failed: %s", _cursor_of(src), e)
        return None
    if _mirrored(src):
        if turn.owner_revoked:
            # The owner's own act, in the source's sync state: no failure of the pass.
            result.refused_orgs.add(src.org)
            return turn
        # Every other cause alike: a mirror's turn leaves no more than its one code.
        result.turns.handled(src, kind="" if turn.status == "ok" else "SYNC_FAILED")
        if turn.status != "ok":
            _mirror_failure(src, result)
        return turn
    if turn.full and turn.complete and turn.status == "ok":
        # Past the turn's lease, read beside the pass: the fields of the copies a whole
        # listing left.
        catalog_probe.record_fields(src, read=turn.documents_seen)
    _tally(src, turn, result)
    return turn


async def _kind_turn(
    src: KnowledgeSource, state: dict[str, str], run: Pass
) -> tuple[TurnResult, source_gate.Gate | None]:
    """The turn's own work in its draw scope, the connected credential checked around it:
    how it ended, and the gate it opened. Its last phase is the kind's revalidation pass
    (`revalidation`), in the same gate and on the same budget. Raises SourceGone."""
    # Imported here: it builds on this module's turn types.
    from server.knowledge.app import revalidation

    gate: source_gate.Gate | None = None
    try:
        if src.credential_mode == "connected":
            from server.knowledge.app.source_sync_connected import ensure_current

            await ensure_current(src)
        if governed(src):  # retention, holds and rules read first: unread, nothing is listed
            gate = await _opened_gate(src, state)
        policy = await _screen_policy(src, gate)
        with (
            source_gate.bound(gate),
            discussion_writes.turn_reads(),
            screening.sync_turn(policy) as screened,
        ):
            turn = await _turn_of(src)(src, await _read_held(src, state), run)
            await revalidation.run_phase(src, state, run, turn)
        turn.secrets_masked, turn.secrets_held = screened.masked, screened.held
        turn.documents_refused = screened.refused
        if src.credential_mode == "connected":
            await ensure_current(src)
    except upstream_budget.Unavailable:
        turn = TurnResult()
        turn.fail(BUDGET_UNAVAILABLE, BUDGET_UNAVAILABLE)
    except source_gate.Blocked as b:
        turn = TurnResult()
        turn.block(b)  # nothing listed, fetched, written or retired
    except SourceGone:
        raise
    except Exception as e:  # noqa: BLE001 — recorded as the source's failed turn
        if not _mirrored(src):
            log.warning("knowledge_source_sync: %s failed: %s", _cursor_of(src), e)
        turn = TurnResult()
        turn.fail("failed", type(e).__name__)
    return turn, gate


async def _screen_policy(
    src: KnowledgeSource, gate: source_gate.Gate | None
) -> screening.ScreenPolicy:
    """The secret policy the turn's writes screen under: the source's controls, read with
    its gate, else read now, for a source of any kind (a connected or a worker source has
    no gate). Controls that cannot be read fail the turn: nothing is screened under a
    policy other than the source's."""
    controls = gate.controls if gate is not None else await source_controls.controls_of(src)
    return screening.policy_for(controls, source_name=src.name)


async def _opened_gate(src: KnowledgeSource, state: dict[str, str]) -> source_gate.Gate | None:
    """The gate of a governed source's turn, opened where its copies live. None for a
    mirrored source whose namespace has no mirror yet: it holds no copy, so nothing is on
    its list or under its rules, and its turn makes the mirror."""
    homed = await mirrors.homed(src)
    return await source_gate.open_gate(homed, state) if has_home(homed) else None


async def resolve_uncharged(src: KnowledgeSource, detail: dict[str, Any], turn: TurnResult) -> None:
    """Once a turn's items are handled, under its lease and draw scope, each dependency its
    uncharged failures name is asked once (`dependency_holds.down`). One that does not
    answer holds: a shared one in this process, the upstream in the source's state, its
    backoff doubling from the stored hold; none of its items is charged, and they are
    listed again. One that answers charges its items, class `dependency` by their reasons.
    Once the budget store stopped answering, nothing is asked or charged: the turn ends on
    that. A kind whose turn words its state after its items (a mirrored source's) calls it
    there; every turn's end calls it for the rest."""
    uncharged, turn.uncharged = turn.uncharged, []
    draws = upstream_draw.current()
    if not uncharged or (draws is not None and draws.unavailable):
        return
    for dep in sorted({u.dependency for u in uncharged}):
        services = {u.service for u in uncharged if u.dependency == dep}
        if not await dependency_holds.down(dep, src=src, services=services):
            dependency_holds.answered(dep)
            for u in uncharged:
                if u.dependency == dep:
                    _charge(u.f, turn, u.reason, u.error)
            continue
        hold = dependency_holds.hold(dep, _stored_hold(detail))
        turn.set_dependency_hold(hold.record())
        log.log(
            logging.WARNING if hold.backoff_s == failures.HOLD_FIRST_S else logging.INFO,
            "knowledge_source_sync: %s unavailable; pass held until %s",
            dep,
            hold.until.isoformat(),
        )


def _stored_hold(detail: dict[str, Any]) -> dependency_holds.Hold | None:
    """The upstream hold the source's last turn recorded, which the next one doubles."""
    held = detail.get("dependency_hold")
    if not isinstance(held, dict) or held.get("dependency") != "upstream":
        return None
    since, until = parse_iso_aware(held.get("since")), parse_iso_aware(held.get("until"))
    backoff = held.get("backoff_s")
    if since is None or until is None or not isinstance(backoff, int | float):
        return None
    return dependency_holds.Hold("upstream", since, until, float(backoff))


def _budget_ending(src: KnowledgeSource, turn: TurnResult, draws: upstream_draw.DrawScope) -> None:
    """What the turn's draws say about its ending. Once the budget store did not answer,
    the scope sent nothing more, whether a kind's own handler swallowed the error or the
    turn ended on it: the turn ends `upstream_budget_unavailable`, a transient status,
    and `wait` charged no file for it. A rate-limited turn records when the budget lets
    the next request out."""
    if draws.unavailable:
        turn.fail(BUDGET_UNAVAILABLE, BUDGET_UNAVAILABLE)
    if turn.status == BUDGET_UNAVAILABLE:
        log.info("knowledge_source_sync: %s: upstream budget store unavailable", _cursor_of(src))
    elif turn.status == "rate_limited" and draws.paused_until is not None:
        # Named as the source's `rate.paused_until` names the same instant.
        turn.paused_until = sync_health.paused_text(draws.paused_until)


async def _end_turn(
    src: KnowledgeSource,
    state: dict[str, str],
    gate: source_gate.Gate | None,
    turn: TurnResult,
    *,
    wait_s: float,
) -> None:
    """What a turn records once it ran: what its gate learned and its sync state. Its read
    of every copy is dropped then, since only the turn reads it and a pass keeps the
    turn's result through the next turn."""
    await _close_gate(gate, turn)
    await _write_state(src, state, turn, wait_s=wait_s)
    turn.copies = None


async def _close_gate(gate: source_gate.Gate | None, turn: TurnResult) -> None:
    """What the turn's gate learned, into the turn: the kept-out ids by reason, the
    states it read (so `_record_turn` clears a block they no longer raise), and its new
    kept items, in one insert."""
    if gate is None:
        return
    turn.kind_state.update(gate.kind_state(whole=turn.full and turn.complete))
    turn.block_checked = gate.checked
    await source_gate.flush(gate)


# The statuses of a turn whose credential the upstream refused.
_REFUSED_STATUSES = ("credential_invalid", "credential_revoked")


def _tally(src: KnowledgeSource, turn: TurnResult, result: PassResult) -> None:
    """What a finished turn of a source that is no mirror's adds to the pass's result."""
    result.synced += 1
    result.changed += turn.changed
    result.removed += turn.removed
    result.deferred += turn.deferred
    result.unconverted += turn.unconverted
    result.skipped += turn.skipped
    result.checks_held += turn.checks_held_total
    if turn.cut:
        result.cut_on(turn.pass_bound)
    failed = _turn_failed(src, turn)
    # A refused credential, a revoked one included, is left out of the tally
    # (`PassResult.refused_orgs`); one the deployment's secret no longer opens is the
    # deployment's, and counts.
    if failed and turn.status in _REFUSED_STATUSES and source_ops.credential_of(src, warn=False):
        result.refused_orgs.add(src.org)
    else:
        result.turns.handled(src, kind=turn.status if failed else "")
    if failed:
        result.failed += 1
        result.errors.append(f"{_cursor_of(src)}: {turn.status} {turn.error}".strip())


def _turn_failed(src: KnowledgeSource, turn: TurnResult) -> bool:
    """Whether a finished turn counts as failed: any status but ok, save a recording its
    meeting provider removed."""
    return turn.status != "ok" and not (
        turn.status == "provider_removed"
        and src.kind == "recording"
        and src.config.get("provider") == "meet"
    )


def _mirrored(src: KnowledgeSource) -> bool:
    """Whether the sync writes `src` into its namespace's mirror: a mirrored native source,
    or a worker source whose owner's copy it keeps."""
    return mirror_synced(src) or worker_copied(src)


async def _registered(src: KnowledgeSource) -> KnowledgeSource | None:
    """The active registration a turn read `src` from, or None once it was removed or
    replaced."""
    if worker_copied(src):
        from server.knowledge.app import source_sync_worker

        return await source_sync_worker.registered(src)
    return await source_ops.current_native_source(src)


def _mirror_failure(src: KnowledgeSource, result: PassResult) -> None:
    """Report the same code for every cause without exporting turn details."""
    result.errors.append(f"{_cursor_of(src)}: SYNC_FAILED")


def _turn_of(src: KnowledgeSource) -> Callable[..., Awaitable[TurnResult]]:
    """The turn function of a source; this module's `_turn` reads a folder, and a
    mirrored folder source writes into its namespace's mirror."""
    # Imported here: a kind's module builds on this one's helpers.
    if worker_copied(src):
        from server.knowledge.app import source_sync_worker

        return source_sync_worker.turn
    if src.credential_mode == "crawl" and src.kind == "gdrive" and mirror_synced(src):
        from server.knowledge.app import source_sync_crawl

        return source_sync_crawl.turn
    if (
        src.credential_mode == "connected"
        and src.kind in {"notion", "linear"}
        and mirror_synced(src)
    ):
        from server.knowledge.app import source_sync_connected

        return source_sync_connected.turn
    if mirror_synced(src):
        from server.knowledge.app import source_sync_mirror

        return source_sync_mirror.turn
    if not served(src):
        # `_usable` keeps such a source out; reaching here is a bug, never a folder turn.
        raise ValueError(f"this build does not sync a {src.access} {src.kind!r} source")
    kind = src.kind
    if kind == "linear":
        from server.knowledge.app import source_sync_linear

        return source_sync_linear.turn
    if kind == "notion":
        from server.knowledge.app import source_sync_notion

        return source_sync_notion.turn
    if kind == "recording":
        from server.knowledge.app import source_sync_recording

        return source_sync_recording.turn
    if kind == "slack":
        from server.knowledge.app import source_sync_slack

        return source_sync_slack.turn
    return _turn


async def _read_held(src: KnowledgeSource, state: dict[str, str]) -> dict[str, str]:
    """The sync state a turn runs on, with its record of held files read against the
    required regression suites once: one read for every recorded text, and none for a
    source that holds no file. A file whose text reads `satisfied`, or that no required
    suite covers any more, is released: the state names it in `checks_released`, which
    is never stored, and `full_due` then answers true, since an incremental listing
    names only files changed since the stamp and would never reach it. Each record
    takes the suite's current revision, state and counts. A read that fails releases
    nothing: the turn runs on the state as stored."""
    detail = json_object(state.get("detail", ""))
    held = detail.get("checks_held")
    if _mirrored(src) or not isinstance(held, dict) or not held:
        return state
    records = {k: dict(v) for k, v in held.items() if isinstance(v, dict)}
    pairs = {(str(r.get("source_uri")), str(r.get("content_sha256"))) for r in records.values()}
    try:
        with sequential_reads():
            checks = await suite_checks.for_documents(
                src.org, home(src)[0], pairs, required_only=True
            )
    except Exception as e:  # noqa: BLE001 — an unread suite releases nothing; the turn runs
        log.warning("knowledge_source_sync: %s: held files not read: %s", _cursor_of(src), e)
        return state
    released = []
    for file_id, record in records.items():
        check = checks.get((str(record.get("source_uri")), str(record.get("content_sha256"))))
        if check is None or check.state == SATISFIED:
            released.append(file_id)
        if check is not None:
            record.update(
                suite=check.suite,
                suite_revision=check.revision,
                state=check.state,
                passed=check.passed,
                failed=check.failed,
                unavailable=check.unavailable,
                drifted=check.drifted,
            )
    detail["checks_held"] = records
    if released:
        detail["checks_released"] = released
    return {**state, "detail": json.dumps(detail)}


def full_due(detail: dict[str, Any]) -> bool:
    """Whether the turn lists every file: the last full listing is older than the full
    interval, or a held file was released (`_read_held`), which only a full listing
    reaches."""
    if detail.get("checks_released"):
        return True
    last = str(detail.get("full_listed_at") or "")
    try:
        listed = datetime.fromisoformat(last)
    except ValueError:
        return True
    age = (datetime.now(UTC) - listed).total_seconds()
    return age >= int(settings.knowledge_source_sync_full_interval_seconds)


def full_listing_due(state: Mapping[str, str]) -> bool:
    """Whether a folder turn from `state` lists every file: a full sync was asked for,
    the stamp is not one, or `full_due`."""
    detail = json_object(state.get("detail", ""))
    stamp = state.get("state_value", "")
    return bool(detail.get("full")) or not valid_stamp(stamp) or full_due(detail)


async def _turn(src: KnowledgeSource, state: dict[str, str], run: Pass) -> TurnResult:
    """List, fetch, convert and write one source's changed files; retire those a
    complete full listing no longer has."""
    detail = json_object(state.get("detail", ""))
    stamp = state.get("state_value", "")
    turn = TurnResult()
    turn.full = full_listing_due(state)
    start_waits(turn, detail)
    # Files whose stored copy the picture check flags but whose conversion changes
    # nothing (a definition in a code sample): file id -> the revision checked.
    checked = detail.get(_PICTURES_CHECKED)
    checked = checked if isinstance(checked, dict) else {}
    listed_at = datetime.now(UTC)
    opened = await open_listing(
        src, turn, run, modified_after="" if turn.full else stamp, check_items=turn.full
    )
    if opened is None:
        return turn
    token, listing, files = opened
    # Only a whole listing of items the account still sees, every folder walked,
    # says what is absent; past a cut walk only the store's word on a file retires it.
    trusted = turn.full and turn.complete and not listing.walk_cut
    turn.newest = capped(
        max((str(f.get("modifiedTime") or "") for f in files), default=""), listed_at
    )
    # A record of a file listed at another revision, or (on a trusted listing) not
    # listed at all, no longer says anything.
    listed_at_revision = {str(f["id"]): str(f.get("modifiedTime") or "") for f in files}
    turn.kind_state[_PICTURES_CHECKED] = {
        k: v
        for k, v in checked.items()
        if (rev := listed_at_revision.get(k)) == v or (rev is None and not trusted)
    }
    if trusted:
        listed_ids = set(listed_at_revision)
        turn.waits = {k: v for k, v in turn.waits.items() if k in listed_ids}
    # Only a full listing lists an unchanged file, so only it asks for the pictures. An
    # incremental one reads the copies at the listed addresses alone: a file that moved
    # is written at its new one as a new file, and the next full listing retires the old.
    listed_uris = None if turn.full else [source_uri_of(f) for f in files]
    stored = await stored_copies_with_room(src, turn, pictures=turn.full, listed=listed_uris)
    for f in files:
        if not await sync_file(
            src, token, f, source_uri_of(f), stored.get(str(f["id"])), run, turn
        ):
            break
    if turn.full and turn.complete:
        # A file listed without an address it can be stored at counts as absent, so
        # its document is kept only if the lookup finds the file still there.
        addresses = {str(f["id"]): source_uri_of(f) for f in files}
        listed = {k: v for k, v in addresses.items() if v.startswith("https://")}
        gone = functools.partial(file_gone, token, listing=listing, turn=turn)
        await retire_absent(src, listed, gone, run, turn)
    return turn


async def open_listing(
    src: KnowledgeSource,
    turn: TurnResult,
    run: Pass,
    *,
    modified_after: str = "",
    fields: str = gdrive.LISTED,
    check_items: bool = True,
) -> tuple[Credential, gdrive_items.Listing, list[dict[str, Any]]] | None:
    """A folder turn's token, listing and listed files with valid ids, newest first
    (`newest_first`), after checking (with `check_items`) that the account still sees every
    item; None when the turn must write nothing (a credential that does not open, a failed
    listing, the pass running out), with the reason on `turn`."""
    try:
        credential = await source_ops.credential_for(
            src,
            deadline=run.budget.stop_after,
        )
        if not credential:
            turn.fail("credential_invalid", "the stored credential no longer opens; rotate it")
            return None
        token: Credential = (
            credential
            if isinstance(credential, CheckedAccess)
            else await gdrive.access_token(gdrive.parse_service_account(credential))
        )
        listing = await gdrive_items.list_items(
            token,
            src.items,
            include_in(src.config),
            modified_after=modified_after,
            fields=fields,
            out_of_time=run.budget.exhausted,
        )
    except (ValidationError, TimeoutError):
        turn.fail("credential_invalid", "the source connection is unavailable")
        return None
    except gdrive.VendorError as e:
        vendor_failure(turn, e)
        return None
    _note_listing(turn, listing)
    if listing.ran_out:
        return None  # out of pass time: nothing more is written or retired this turn
    if check_items and not await _items_visible(token, src.items, turn, run.budget.exhausted):
        return None
    files = [f for f in listing.files if gdrive.valid_file_id(str(f.get("id") or ""))]
    turn.documents_seen = len(files)
    return token, listing, newest_first(files)


def newest_first[T: Mapping[str, Any]](items: Iterable[T]) -> list[T]:
    """Listed items by `modifiedTime`, newest first, ties in listing order. A turn cut at
    its document bound has written the newest, and its next turn, which lists again,
    starts at the newest it did not write: an item edited meanwhile moves to the front."""
    return sorted(items, key=listed_revision, reverse=True)


def listed_revision(item: Mapping[str, Any]) -> str:
    """A listed item's revision time (`modifiedTime`), '' when it has none: the order of
    `newest_first`."""
    return str(item.get("modifiedTime") or "")


def vendor_failure(turn: TurnResult, e: gdrive.VendorError) -> None:
    """The turn's status for a failed call to the folder store."""
    if isinstance(e, gdrive.RateLimited):
        turn.fail("rate_limited", "rate_limited")
    elif isinstance(e, gdrive.CredentialRefused):
        turn.fail("credential_invalid", client_error(e))
    else:
        turn.fail("failed", client_error(e))


def _note_listing(turn: TurnResult, listing: gdrive_items.Listing) -> None:
    """The listing's notes on the turn. An incomplete listing (the store could not search
    everything, or an item listed nothing) has its files written, but the turn keeps its
    stamp, retires nothing and lists again next pass; a listing the pass ran out on
    writes nothing."""
    turn.note = "; ".join([n for n in (listing.walk_cut, *listing.notes) if n])
    if not listing.whole:
        turn.mark(TurnMark.INCOMPLETE_SEARCH)
    if listing.lost_item:
        turn.mark(TurnMark.ITEM_LOST)
    if listing.ran_out:
        turn.mark(TurnMark.PASS_BOUND, bound=CUT_TIME)


async def stored_copies_with_room(
    src: KnowledgeSource,
    turn: TurnResult,
    *,
    pictures: bool = False,
    listed: Collection[str] | None = None,
) -> dict[str, dict[str, str]]:
    """The source's searchable stored copies by file id, and the turn's room for new
    documents: LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS less what it holds, so past the bound
    a turn still updates and retires but writes no new file. A full turn, or one of a
    kind that names no `listed` addresses (it reads every copy each turn), reads every
    copy once (`store.every_copy`, with `pictures`) and takes its room from them
    (`index_with_room`). An incremental turn reads only the copies at the addresses it
    lists (`store.revisions_at`), and its room is read when a new item first needs it
    (`_source_full`)."""
    if turn.full or listed is None:
        return index_with_room(turn, await store.every_copy(src.org, *home(src), pictures=pictures))
    turn.bound = settings.knowledge_source_max_documents
    copies = await store.revisions_at(src.org, *home(src), listed)
    return {d["file_id"]: d for d in copies}


def index_with_room(turn: TurnResult, copies: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    """A read of every copy, flagged `searchable` (`store.every_copy`), kept as the
    turn's copies; answers the searchable ones by file id, and sets the turn's room for
    new documents from them (`stored_copies_with_room`)."""
    turn.copies = copies
    stored = {d["file_id"]: d for d in copies if d["searchable"]}
    turn.bound = settings.knowledge_source_max_documents
    turn.room = max(0, turn.bound - len(stored))
    return stored


async def _source_full(src: KnowledgeSource, turn: TurnResult) -> bool:
    """Whether the source holds its bound, so a new item is held back unfetched: from
    the turn's read of every copy, else from one count a turn."""
    if turn.room is _Unread.UNREAD:
        turn.room = max(0, turn.bound - await store.count_documents(src.org, *home(src)))
    return turn.room <= 0


def start_waits(turn: TurnResult, detail: dict[str, Any]) -> None:
    """The turn's file waits, from the stored ones. A full sync request
    (`sync_now(full=true)`, `loom knowledge sync --full`) retries every waiting
    file, once per request; a retry request (`sync_now(retry=[...])`, or the one a
    recovery records) gives the files given up with its failure classes one more try and
    keeps every other wait, once per request. A periodic full listing gives each given-up
    file one more try, so a failure gives it up again at once, and grants it once
    per completed full listing: a full turn that keeps ending incomplete does not
    fetch the given-up files every pass."""
    stored = detail.get("file_waits")
    turn.waits = dict(stored) if isinstance(stored, dict) else {}
    turn.waits_read = True
    requested = str(detail.get("requested_at") or "")
    listed = str(detail.get("full_listed_at") or "")
    reset = bool(detail.get("full")) and requested != detail.get("waits_reset_for")
    if reset:
        turn.waits_reset_for = requested
        # The request's grant is this full listing's retry: its later turns grant none.
        turn.retry_granted_for = listed
        if retry := failures.retry_classes(detail):
            turn.requeued = grant_retries(
                turn, lambda _file_id, reason: failures.reason_class(reason) in retry
            )
        else:
            turn.waits = {}
    if not reset and turn.full and detail.get("retry_granted_for") != listed:
        turn.retry_granted_for = listed
        grant_retries(turn, lambda _file_id, _reason: True)
    held = detail.get("checks_held")
    held = held if isinstance(held, dict) else {}
    turn.checks_held = {k: dict(v) for k, v in held.items() if isinstance(v, dict)}
    released = detail.get("checks_released")
    turn.checks_released = {
        k for k in (released if isinstance(released, list) else []) if k in turn.checks_held
    }


def grant_retries(turn: TurnResult, keep: Callable[[str, str], bool]) -> int:
    """One more try for each file given up on its revision for which `keep(file_id,
    reason)` holds: its passes become `failures.GIVE_UP_PASSES` - 1, so a failure gives it up again
    at once. Answers how many."""
    n = 0
    for file_id, entry in turn.waits.items():
        if _spent(entry) and keep(file_id, str(entry[2])):
            turn.waits[file_id] = [entry[0], failures.GIVE_UP_PASSES - 1, entry[2]]
            n += 1
    return n


def capped(newest: str, listed_at: datetime) -> str:
    """`newest`, but never later than the listing's start less the skew margin: a
    file stamped in the store's future, or indexed just after the listing, is
    listed again rather than skipped by the next incremental turn."""
    if not newest:
        return ""
    cap = listed_at - timedelta(seconds=_STAMP_SKEW_S)
    try:
        seen = datetime.fromisoformat(newest)
    except ValueError:
        return ""
    if seen <= cap:
        return newest
    return stamp_of(cap)


def stamp_of(at: datetime) -> str:
    """`at` (UTC) as the stores write their stamps: RFC 3339 with milliseconds."""
    return at.strftime("%Y-%m-%dT%H:%M:%S.") + f"{at.microsecond // 1000:03d}Z"


def valid_stamp(stamp: str) -> bool:
    """Whether a stored stamp is one a store reported or `stamp_of` wrote: RFC 3339,
    UTC, the one form every store's stamps take (the folder client's check)."""
    return gdrive.valid_stamp(stamp)


def _visibility_checks(
    items: list[dict[str, Any]],
) -> Iterator[tuple[Callable[[Credential, str], Awaitable[Any]], str]]:
    for item in items:
        if item["type"] == "folder":
            yield gdrive.require_folder, item["id"]
        elif item["type"] == "shared_drive":
            yield gdrive.require_drive, item["id"]
        elif item["type"] == "filter" and "in" in item:
            yield gdrive.require_folder, item["in"]


async def _items_visible(
    token: Credential,
    items: list[dict[str, Any]],
    turn: TurnResult,
    out_of_time: Callable[[], bool],
) -> bool:
    """Whether the turn may go on after checking that the account still sees every folder
    and shared drive its items name (a filter's `in` folder too): a lost folder lists
    empty rather than refused. False on a rate limit, a 401 or the pass running out (the
    turn writes nothing); True after any other failed check, which leaves the turn
    failed, so it writes what it listed and retires nothing."""
    checks = list(dict.fromkeys(_visibility_checks(items)))  # each folder once
    for start in range(0, len(checks), _CHECKS_AT_ONCE):
        if out_of_time():
            turn.mark(TurnMark.PASS_BOUND, bound=CUT_TIME)
            return False
        batch = checks[start : start + _CHECKS_AT_ONCE]
        answers = await asyncio.gather(*(r(token, i) for r, i in batch), return_exceptions=True)
        errors = [a for a in answers if isinstance(a, BaseException)]
        if any(isinstance(e, gdrive.RateLimited) for e in errors):
            turn.fail("rate_limited", "rate_limited")
            return False
        for e in errors:
            if not isinstance(e, gdrive.VendorError):
                raise e
            if e.status == 401:
                turn.fail("credential_invalid", client_error(e))
                return False
        if errors:
            turn.fail("failed", client_error(errors[0]))
            return True
    return True


async def retire_absent(
    src: KnowledgeSource,
    listed: dict[str, str],
    gone: Callable[[str], Awaitable[bool | None]],
    run: Pass,
    turn: TurnResult,
) -> None:
    """Retire the source's documents whose item a complete listing lacks, or that
    sit at an address that is no longer their item's. `listed` maps each listed
    item's id to its address. An item missing from the listing is looked up first
    with `gone(id)`: a listing paged while items changed can miss one, so only an
    item the store reports gone counts. `gone` answers False when the lookup fails
    (nothing is retired) and None when the turn must stop (it records why), which ends
    the lookups. A document under legal hold, by any source tag of its head or its
    address, gets a `deferred` record instead (`store_retired`), which the release leg
    runs once the hold is released; one already deferred is looked up for nothing. A
    deferred document the listing names at its own address again has its record
    cancelled, unless a keep-out deferred it (`_cancel_relisted`). Unread holds retire
    nothing. The turn's read of every copy (`turn.copies`)
    predates its writes, so an address the turn wrote, or retired as an item's old one,
    is left alone. Each retirement and deferral records how it was decided: an item the
    listing lacks by the listing (its count and digest), one listed at another address by
    that lookup. The confirmed ones are retired a page at a time once the lookups end,
    even when the lookups spent the pass's time: each already counted in the pass's
    document bound, which bounds them as it bounds the lookups. A stop asked for ends
    them (`PassStopped`)."""
    docs = turn.copies
    if docs is None:
        # A full turn reads every copy before it lists; a keyed read cannot say what is absent.
        raise RuntimeError("retire_absent needs the turn's read of every copy")
    held = await _turn_holds(src, turn)
    if held is None:
        return
    namespace = home(src)[0]
    waiting = await document_removals.deferred_uris(src.org, namespace, source_name=src.name)
    relisted = {
        doc["source_uri"]
        for doc in docs
        if doc["source_uri"] in waiting and listed.get(doc["file_id"]) == doc["source_uri"]
    }
    if relisted:
        await _cancel_relisted(src, relisted, run.pass_id)
    absent = [
        doc
        for doc in docs
        if listed.get(doc["file_id"]) != doc["source_uri"]
        and doc["source_uri"] not in turn.addresses_touched
    ]
    try:
        kept = await legal_holds.held_documents(
            src.org, namespace, [doc["source_uri"] for doc in absent], held=held
        )
    except HoldsUnreadable as e:
        log.warning("source %s: document heads unread, nothing retired: %s", src.source_id, e)
        return
    listing: Decided | None = None  # computed once, for the first item the listing decides
    moved = document_removals.decided_for(src, "lookup")
    doomed: dict[Decided, list[str]] = {}
    for doc in absent:
        uri = doc["source_uri"]
        if uri in kept and uri in waiting:
            continue  # its retirement waits on the hold already
        address = listed.get(doc["file_id"])
        if bound := run.cut_by():
            turn.mark(TurnMark.PASS_BOUND, bound=bound)
            break
        run.left -= 1
        decided = moved
        if address is None:
            found_gone = await gone(doc["file_id"])
            if found_gone is None:
                break
            if not found_gone:
                continue
            listing = listing or document_removals.decided_for(src, "listing", listed=listed.keys())
            decided = listing
        if uri in kept:
            turn.deferred += await _defer_retired(src, {uri: kept[uri]}, decided, run.pass_id)
            continue
        doomed.setdefault(decided, []).append(uri)
    for decided, uris in doomed.items():
        for page in itertools.batched(uris, document_removals.MAX_ADDRESSES):
            pass_context.check_stop()
            await require_current(src)
            done = await retire_page(
                src, page, cause="store_retired", decided=decided, pass_id=run.pass_id
            )
            turn.removed += len(done)


async def _cancel_relisted(src: KnowledgeSource, uris: set[str], pass_id: str) -> None:
    """Cancel the `store_retired` deferrals of the source's documents a complete listing
    names at their own address again: the store has them, so nothing runs on release. A
    keep-out's deferral stays (`_retire_kept_out`): the store still having the document is
    no reason to keep its copy."""
    namespace = home(src)[0]
    after = ("", "")
    while page := await document_removals.removals_where(
        src.org,
        namespace,
        state="deferred",
        kind="restorable",
        cause="store_retired",
        source_name=src.name,
        after=after,
        limit=WHERE_MAX,
    ):
        back = [r for r in page if r.source_uri in uris and r.mechanism != "erasure"]
        await document_removals.set_state(src.org, namespace, back, "cancelled", pass_id=pass_id)
        if len(page) < WHERE_MAX:
            return
        after = (page[-1].address_sha256, page[-1].removal_id)


async def _defer_retired(
    src: KnowledgeSource, docs: dict[str, tuple[int, ...]], decided: Decided, pass_id: str
) -> int:
    """The documents of `docs` (address -> the holds covering it) the store reports gone,
    or moved away from, or whose new version a keep-out holds, while a legal hold keeps
    them: a `store_retired` deferral each, naming how it was decided, which the release leg
    retires once nothing holds them. Answers the deferrals written."""
    return await document_removals.defer_restorable(
        src.org,
        home(src)[0],
        docs,
        cause="store_retired",
        source_name=src.name,
        pass_id=pass_id,
        actor=SYNC_WORKER_ACTOR,
        decided=decided,
    )


async def _retire_or_defer(
    src: KnowledgeSource, uri: str, decided: Decided, pass_id: str, held: HeldSet | None
) -> tuple[int, int]:
    """Retire the source's document at `uri` (`retire_page`, cause `store_retired`, naming
    `decided`). A legal hold that covers it (by any source tag of its head, or the
    address) defers the retirement (`_defer_retired`); so does one placed since, which
    refuses the delete, and holds that cannot be read (`held` None: the release leg judges
    the record once they read). Answers the documents retired and deferred."""
    namespace = home(src)[0]
    hit = await _held_now(src, namespace, uri, held) if held is not None else {uri: ()}
    if uri not in hit:
        if await retire_page(src, [uri], cause="store_retired", decided=decided, pass_id=pass_id):
            return 1, 0
        hit = await _held_now(src, namespace, uri, None)  # refused: a hold landed since?
        if uri not in hit:
            return 0, 0  # no longer the source's
    return 0, await _defer_retired(src, {uri: hit[uri]}, decided, pass_id)


async def _retire_moved(src: KnowledgeSource, uri: str, run: Pass, turn: TurnResult) -> None:
    """Retire the address a written document's item moved away from, as its lookup decided
    (`_retire_or_defer`)."""
    turn.addresses_touched.add(uri)
    retired, deferred = await _retire_or_defer(
        src,
        uri,
        document_removals.decided_for(src, "lookup"),
        run.pass_id,
        await _turn_holds(src, turn),
    )
    turn.removed += retired
    turn.deferred += deferred


async def _retire_kept_out(src: KnowledgeSource, uri: str) -> None:
    """Retire the source's copy at `uri`, whose new version a keep-out entry holds, as the
    erasure decided (`_retire_or_defer`), so no earlier version reads as current. Where the
    source holds no copy nothing is recorded: a kept-out item is tested again at each
    fetch. The records name a pass of their own, since a write knows none."""
    # not served: whether the source holds a copy at the address
    namespace = home(src)[0]
    with sequential_reads():  # a replica behind the copy's write would say none
        doc = await documents.get_one(src.org, namespace, uri, include_superseded=False)
    if doc is None or not ours(src, doc):
        return
    gate = source_gate.current()
    held = gate.held if gate is not None else await _held_or_none(src)
    decided = document_removals.decided_for(src, "erasure")
    await _retire_or_defer(src, uri, decided, new_pass_id(), held)


async def _held_now(
    src: KnowledgeSource, namespace: str, uri: str, held: HeldSet | None
) -> dict[str, tuple[int, ...]]:
    """The holds covering `uri` (from `held`, else read fresh); the address with none when
    they cannot be read."""
    try:
        return await legal_holds.held_documents(src.org, namespace, [uri], held=held)
    except HoldsUnreadable:
        return {uri: ()}


async def file_gone(
    token: Credential, file_id: str, listing: gdrive_items.Listing, turn: TurnResult
) -> bool | None:
    """Whether the store says the file is gone: not found, trashed, or reached by none
    of the source's items (`Listing.reaches`; after a cut walk, only a kind `include` no
    longer names). A lookup that fails retires nothing; a rate limit or a 401 is the
    turn's, and None stops the retiring."""
    try:
        state = await gdrive.file_state(token, file_id)
    except gdrive.NotFound:
        return True
    except gdrive.RateLimited:
        turn.fail("rate_limited", "rate_limited")
        return None
    except gdrive.VendorError as e:
        if e.status == 401:
            turn.fail("credential_invalid", client_error(e))
            return None
        return False
    if state.get("trashed"):
        return True
    if listing.walk_cut:
        # Below the cut a file may still be the source's; a kind it no longer reads is not.
        return not listing.reads_kind(state)
    return not listing.reaches(file_id, state)


def client_error(e: BaseException) -> str:
    """The client's own message: what failed and the HTTP status, never a body."""
    return str(e)[:200]


def source_uri_of(f: dict[str, Any]) -> str:
    """A file's address: the link the store reports, without its query or fragment,
    so it reads the same however the link was shared and stays one citation token."""
    link = str(f.get("webViewLink") or "")
    return link.split("#", 1)[0].split("?", 1)[0]


def bound_source_uri(src: KnowledgeSource, uri: str) -> str:
    """Personal copies keep their source identity even when two sources list one URL."""
    return mirror_uri(uri, src.source_id) if src.credential_mode == "connected" and uri else uri


def _spent(entry: Any) -> TypeGuard[list[Any]]:
    """Whether a wait entry ([revision, passes, reason]) waited all its passes."""
    return isinstance(entry, list) and len(entry) == 3 and int(entry[1]) >= failures.GIVE_UP_PASSES


def _waiting(turn: TurnResult, f: dict[str, Any]) -> list[Any] | None:
    """The file's wait entry, dropped when its revision changed since."""
    file_id = str(f["id"])
    entry = turn.waits.get(file_id)
    if not isinstance(entry, list) or len(entry) != 3:
        turn.waits.pop(file_id, None)
        return None
    if entry[0] != str(f.get("modifiedTime") or ""):
        turn.waits.pop(file_id)
        return None
    return entry


async def _org_full(org: str, turn: TurnResult) -> bool:
    """Whether the org holds its documents limit, so a new item is held back unfetched:
    from at most one read a turn, taken only for an org this process saw at its limit
    (`org_quota.room`); never on a ClickHouse-only deployment."""
    if turn.org_room is _Unread.UNREAD:
        turn.org_room = await org_quota.room(org, org_quota.DOCUMENTS)
    return turn.org_room is not None and turn.org_room <= 0


async def sync_item(
    src: KnowledgeSource,
    f: dict[str, Any],
    uri: str,
    prior: dict[str, str] | None,
    run: Pass,
    turn: TurnResult,
    fetch_and_write: Callable[[], Awaitable[str]],
    before_fetch: Callable[[], Awaitable[bool]] | None = None,
    *,
    refetch: bool = False,
    address_prefix: str = "https://",
    meta: ItemMeta | None = None,
) -> bool:
    """Handle one listed item (`f`: its `id` and its revision as `modifiedTime`) at
    address `uri`; False when the turn must stop listing. In order: an item with no
    address of its kind's form (`https://`, or `slack://` for a slack turn) is
    unconverted; one whose stored copy has this revision and address
    is skipped; one a required regression suite holds at this revision, and has not
    released, is counted and skipped, with no fetch (`hold_for_checks`); one given up
    on this revision is unconverted; a new one past the
    source's bound is held back (`_source_full`), unfetched; one at an
    address another writer holds, or the source's exclusion list names, is skipped (a
    list that cannot be read fails the turn and stops the listing); `before_fetch` (a
    kind's own checks) may settle it; then it costs one of the pass bound and
    `fetch_and_write` runs, answering `written`, `unchanged` (fetched again and nothing
    to write), `skipped`, `waiting`, `given_up` or `stop`; only a new item `written`
    takes room under the bound. A written item that moved to a new address has its old
    one retired. With `refetch`, a stored copy at this revision is fetched again all
    the same (a kind's own conversion changed, a page read too soon after its edit).
    In a gated turn, right after the address check, an item the gate keeps out (past the
    source's retention, or matched by an exclusion rule) is recorded in `kept_out` and
    never fetched or written; `meta` is the listing's own description of it, else
    `source_gate.meta_of`. Just before the fetch the gate rereads the rules when their
    version moved, so a rule saved during the turn keeps the item out (rules that cannot
    be read fail the turn)."""
    file_id = str(f["id"])
    revision = str(f.get("modifiedTime") or "")
    turn.checks_seen.add(file_id)
    if not uri.startswith(address_prefix):
        turn.unconverted_for("no_address")
        _forget_held(turn, file_id)  # nothing is written under no address
        return True
    unchanged = bool(
        not refetch
        and prior
        and prior["source_revision"] == revision
        and prior["source_uri"] == uri
    )
    if _gate_keeps(src, f, uri, prior, turn, unchanged=unchanged, meta=meta):
        return True  # never fetched, never written, none of the pass bound
    if unchanged:
        turn.waits.pop(file_id, None)
        _forget_held(turn, file_id)
        return True  # unchanged: no fetch, no embedding
    if (record := turn.checks_held.get(file_id)) is not None:
        if record.get("revision") != revision:
            _forget_held(turn, file_id)  # changed upstream: handled as any changed file
        elif file_id not in turn.checks_released:
            # Held at this revision: no fetch, no conversion, none of the pass bound.
            turn.unconverted_for(CHECKS_HELD_REASON)
            return True
    entry = _waiting(turn, f)
    # From here a released file is any listed file: a turn that settles it without a
    # write drops its record, so the release makes one full listing and not one a turn.
    if _spent(entry):
        # It waited its passes on this revision: unconverted until it changes.
        turn.unconverted_for(str(entry[2]))
        _forget_held(turn, file_id)
        return True
    if prior is None and await _source_full(src, turn):
        turn.held += 1  # past the source's bound: it waits for room, unfetched
        _forget_held(turn, file_id)
        return True
    if prior is None and await _org_full(src.org, turn):
        turn.quota_held += 1  # the org holds its limit: nothing fetched
        _forget_held(turn, file_id)
        return True
    # Before any fetch: an address another writer holds, or the source's exclusion
    # list names, costs nothing.
    try:
        free = await _may_write(src, uri)
    except ExclusionsUnreadable:
        # Nothing is stored under a list that cannot be read, and the turn fails, so
        # the stamp stays: the turn after the list is written again lists this file.
        turn.fail("failed", EXCLUSIONS_UNREADABLE)
        return False
    if not free:
        turn.waits.pop(file_id, None)
        turn.skipped += 1
        _forget_held(turn, file_id)
        return True
    if before_fetch is not None and not await before_fetch():
        # The check keeps the file's books: it drops the record of a file it settles
        # and leaves that of one whose check failed the turn, which no stamp passes.
        return True
    if bound := run.cut_by():
        turn.mark(TurnMark.PASS_BOUND, bound=bound)
        return False
    if (kept := await _rechecked(src, f, uri, prior, turn, meta)) is not None:
        return kept
    run.left -= 1
    outcome = await fetch_and_write()
    if outcome == "stop":
        return False
    if outcome not in ("waiting", "given_up"):
        turn.waits.pop(file_id, None)
    # A file still waiting keeps its record, so the next turn's release lists it
    # again; one held again was recorded again by `hold_for_checks`.
    if outcome not in ("waiting", "held"):
        _forget_held(turn, file_id)
    if outcome == "written":
        await _written(src, uri, prior, run, turn)
    return True


async def _written(
    src: KnowledgeSource, uri: str, prior: dict[str, str] | None, run: Pass, turn: TurnResult
) -> None:
    """After an item's write at `uri`: the address is the turn's own (`retire_absent`
    leaves it), a new item takes room, and the address a moved item left is retired."""
    turn.addresses_touched.add(uri)
    if prior is None and turn.room is not _Unread.UNREAD:
        turn.room -= 1
    if prior and prior["source_uri"] != uri:
        await _retire_moved(src, prior["source_uri"], run, turn)


async def _rechecked(
    src: KnowledgeSource,
    f: dict[str, Any],
    uri: str,
    prior: dict[str, str] | None,
    turn: TurnResult,
    meta: ItemMeta | None,
) -> bool | None:
    """The gate's check just before the fetch, its rules reread when their version moved:
    None to fetch; True when a rule keeps the item out (recorded, skipped); False when
    the rules cannot be read (the turn fails, and the next turn's gate blocks)."""
    try:
        reason = await source_gate.recheck(src, f, uri, meta)
    except RulesUnreadable:
        turn.fail("failed", RULES_UNREADABLE)
        return False
    if not reason or (gate := source_gate.current()) is None:
        return None
    gate.kept(
        reason, meta or source_gate.meta_of(src, f, uri), prior=source_gate.stale_copy(f, prior)
    )
    file_id = str(f["id"])
    turn.waits.pop(file_id, None)
    turn.skipped += 1
    _forget_held(turn, file_id)
    return True


def _gate_keeps(
    src: KnowledgeSource,
    f: dict[str, Any],
    uri: str,
    prior: dict[str, str] | None,
    turn: TurnResult,
    *,
    unchanged: bool,
    meta: ItemMeta | None,
) -> bool:
    """Whether the turn's gate keeps the listed item `f` out (past the source's
    retention, or matched by an exclusion rule): recorded in `kept_out`, its waits and
    checks records dropped. An unchanged item, which `sync_item` skips right after, is
    checked as not final, since nothing is written for it."""
    if (gate := source_gate.current()) is None:
        return False
    item = meta or source_gate.meta_of(src, f, uri)
    final = src.kind not in source_gate.DESCRIBED_LATER and not unchanged
    if not (reason := gate.check(item, final=final)):
        return False
    gate.kept(reason, item, prior=source_gate.stale_copy(f, prior))
    turn.waits.pop(str(f["id"]), None)
    _forget_held(turn, str(f["id"]))
    return True


async def sync_file(
    src: KnowledgeSource,
    token: Credential,
    f: dict[str, Any],
    uri: str,
    prior: dict[str, str] | None,
    run: Pass,
    turn: TurnResult,
    *,
    read_access: Callable[[], Awaitable[access_list.AccessList]] | None = None,
) -> bool:
    """Handle one listed file at address `uri`; False when the turn must stop listing.
    `read_access` runs at the start of the fetch and gives the permission list the
    write carries (`unread` without it). A native document whose stored text still
    holds its pictures' bytes (an earlier conversion's) is fetched and converted again
    at its same revision when a full listing lists it."""
    revision = str(f.get("modifiedTime") or "")
    # A copy stored with its pictures' bytes, at this revision and address, is converted
    # again; a moved file takes the ordinary write-and-retire path.
    reconvert = bool(
        prior is not None
        and f.get("mimeType") == GDRIVE_MIME_TYPES["docs"]
        and prior.get("inline_pictures")
        and prior["source_revision"] == revision
        and prior["source_uri"] == uri
        # Checked at this revision already: its conversion changed nothing.
        and turn.kind_state[_PICTURES_CHECKED].get(str(f["id"])) != revision
    )
    if reconvert and _given_up(turn, f):
        # Its older copy is still served: not counted unconverted; the waits say when it
        # is tried again.
        return True
    # The stored content's hash, from the full listing's read.
    stored_content_sha256 = prior["stored_content_sha256"] if reconvert and prior else ""
    before_fetch = functools.partial(_fetchable, f, run, turn)

    async def fetch_and_write() -> str:
        # Read last, once the pass bound let the fetch go ahead.
        permissions = await read_access() if read_access else access_list.UNREAD
        return await _fetch_and_write(
            src,
            token,
            f,
            uri,
            turn,
            stored_content_sha256=stored_content_sha256,
            permissions=permissions,
        )

    return await sync_item(
        src, f, uri, prior, run, turn, fetch_and_write, before_fetch, refetch=reconvert
    )


def _given_up(turn: TurnResult, f: dict[str, Any]) -> bool:
    """Whether the file waited its passes on its listed revision and was given up on."""
    entry = turn.waits.get(str(f["id"]))
    return _spent(entry) and entry[0] == str(f.get("modifiedTime") or "")


async def _fetchable(f: dict[str, Any], run: Pass, turn: TurnResult) -> bool:
    """Whether a file goes on to its fetch; one that does not is counted here, at no
    fetch and none of the bound."""
    try:
        if not await _servable(f, run):
            turn.waits.pop(str(f["id"]), None)
            turn.unconverted_for("no_extractor")
            _forget_held(turn, str(f["id"]))
            return False
    except extractors.ExtractorUnavailable as e:
        # The service its format is routed to cannot be read: the whole format waits,
        # the turn's, not this file's. A released file keeps its record, so the turn
        # after lists every file and reaches it again.
        turn.fail("failed", f"extractor_unavailable: {e}"[:200])
        return False
    if _over_size(f):
        give_up(f, turn, "too_large")  # the listing says so
        _forget_held(turn, str(f["id"]))
        return False
    return True


async def _fetch_and_write(
    src: KnowledgeSource,
    token: Credential,
    f: dict[str, Any],
    uri: str,
    turn: TurnResult,
    *,
    stored_content_sha256: str,
    permissions: access_list.AccessList,
) -> str:
    """Fetch, convert and write one file: `written`, `unchanged` (a reconversion whose
    text equals the stored copy), `skipped` (another writer took the address during the
    fetch), `waiting` (a failure that may pass holds the turn for `failures.GIVE_UP_PASSES` passes),
    `given_up` (a refusal gives the file up at once; for both the wait entry is kept, and
    `start_waits` says when it is tried again) or `stop` (the turn's own failure: a rate
    limit, a refused credential)."""
    try:
        fetched = await _fetch(token, f, comments=kinds.option(src, "include_comments") is True)
    except gdrive.RateLimited:
        turn.fail("rate_limited", "rate_limited")
        return "stop"
    except gdrive.TooLarge:
        return give_up(f, turn, "too_large")
    except gdrive.VendorError as e:
        if e.status == 401:
            turn.fail("credential_invalid", client_error(e))
            return "stop"
        if e.refused:
            # The store refuses this one file (a download turned off, an API not
            # enabled): the others go on.
            return give_up(f, turn, f"http_{e.status}")
        # A 5xx, a timeout, an answer that is not JSON: this file may fetch next time.
        reason = f"http_{e.status}" if e.status else "unreachable"
        return wait(f, turn, reason, client_error(e))
    except extractors.ExtractionFailed as e:
        if not mirror_synced(src):
            log.info("knowledge_source_sync: %s not extracted: %s", f["id"], e.code)
        return give_up(f, turn, f"extraction_failed:{e.code}")
    except extractors.ExtractorUnavailable as e:
        # This one file's extraction: the format's other files may still go through.
        return wait(f, turn, "extractor_unavailable", f"extractor_unavailable: {e}", service=e.url)
    except Exception as e:  # noqa: BLE001 — one file's conversion must not stop the others
        if not mirror_synced(src):
            log.warning("knowledge_source_sync: reading %s failed: %s", f["id"], e)
        return wait(f, turn, f"fetch_failed:{type(e).__name__}", type(e).__name__)
    await require_current(src)
    extra: dict[str, Any] = {"extraction_coverage": fetched.coverage} if fetched.coverage else {}
    # A reconversion of a stored copy that held pictures' bytes.
    if stored_content_sha256 and sha256_text(fetched.content) == stored_content_sha256:
        # The stored text only shows a definition (in a code sample, say): nothing to
        # write, mine or embed again, and not fetched again at this revision.
        turn.kind_state[_PICTURES_CHECKED][str(f["id"])] = str(f.get("modifiedTime") or "")
        return "unchanged"
    if f.get("mimeType") == GDRIVE_MIME_TYPES["docs"]:
        # The mining step keys a document that carries a text hash by its revision and
        # that hash, so text written again at the same revision with other content (a
        # reconversion, or its redo after a write cut before its chunks) is mined again;
        # a write that fails leaves the old copy and its old key.
        extra["text_sha256"] = sha256_text(f"{f.get('name') or ''}\n{fetched.content}")
    if fetched.ingested_format == "transcript" and (gate := source_gate.current()) is not None:
        # Under `discussions` a Drive file is known to be a meeting only once its export is
        # read: one past retention, or attended by a person a rule names, is not written,
        # and remembered so the next listing at this modified time skips it with no fetch.
        seen = _export_meta(src, gate, f, uri, fetched.content)
        if reason := gate.check(seen):
            gate.remember(reason, seen)
            turn.skipped += 1
            return "skipped"
    try:
        if fetched.ingested_format == "transcript":  # a Meet export: a meeting with its turns
            # No author: the file's owner holds the export, and a meeting has no creator.
            item = _meet_export(f, uri, fetched.content, extra)
            written = await discussion_writes.write_item(
                src, f, item, ingested_format="transcript", permissions=permissions
            )
        else:
            written = await write_document(
                src,
                # A file's author is its first owner, as the store names them.
                {**f, "author": gdrive.owner_name(f)},
                uri,
                fetched.content,
                ingested_format=fetched.ingested_format,
                original=fetched.original,
                extra_metadata=extra or None,
                permissions=permissions,
                hidden=fetched.hidden,
            )
    except QuotaExceededError:  # the org reached its limit since the item was checked
        turn.quota_held += 1
        turn.org_room = 0
        return "skipped"
    except ChecksRequiredError as e:
        return hold_for_checks(f, turn, e)
    except ValidationError as e:
        # The write refuses this file whatever the pass: it will not go through.
        if e.extra.get("reason") == "too_large":  # more chunks than one source may hold
            return give_up(f, turn, "too_large")
        return give_up(f, turn, f"write_refused:{e.to_detail().get('code') or 'invalid'}")
    except Exception as e:  # noqa: BLE001 — one file's write must not stop the others
        if not mirror_synced(src):
            log.warning("knowledge_source_sync: writing %s failed: %s", f["id"], e)
        return wait(f, turn, f"write_failed:{type(e).__name__}", type(e).__name__)
    if written:
        turn.comments_cut += fetched.comments_cut
        turn.comments_unread += fetched.comments_unread
    return counted(turn, written)


def _export_meta(
    src: KnowledgeSource, gate: source_gate.Gate, f: dict[str, Any], uri: str, content: str
) -> ItemMeta:
    """A recognized Meet export as the gate judges it: dated as its listing, and with a
    participant rule in force the attendees its text names, read here and kept nowhere."""
    seen = dataclasses.replace(source_gate.meta_of(src, f, uri), item_type="meeting_transcript")
    if gate.rules is None or not any(r.kind == "participant" for r in gate.rules.rules):
        return seen
    found = transcripts.drive_export_turn_map(content)
    keys = found.speaker_keys() if found is not None else ()
    return dataclasses.replace(
        seen,
        participant_names=tuple(k.removeprefix("name:") for k in keys if k.startswith("name:")),
        participant_emails=found.emails() if found is not None else (),
        participants_known=bool(keys),
    )


def _meet_export(
    f: dict[str, Any], uri: str, content: str, extra: dict[str, Any]
) -> DiscussionItem:
    """A recognized Meet export at `uri` as a meeting item, dated by its last change: its
    `marker` map from the text's time markers, or a `section` map when they cannot be
    placed. The text is written as exported."""
    item_time = transcripts.parse_time(str(f.get("modifiedTime") or ""))
    turn_map = transcripts.drive_export_turn_map(content, item_time=item_time) or section_map(
        kind="meeting", item_type="meeting_transcript", item_time=item_time
    )
    title = str(f.get("name") or "")
    meta = ItemMeta(
        item_id=str(f["id"]),
        address=uri,
        item_type="meeting_transcript",
        item_time=item_time,
        title=title,
        topic=turn_map.topic,
        participant_names=tuple(p.name for p in turn_map.participants),
        participants_known=bool(turn_map.participants),
    )
    return DiscussionItem(meta, title, content, turn_map, extra)


def hold_for_checks(f: dict[str, Any], turn: TurnResult, error: ChecksRequiredError) -> str:
    """A file whose write a required regression suite refused: `held`. It is counted
    unconverted and recorded on its revision with the address and the hash results are
    recorded under, from the refusal's first entry, so later turns skip it without a
    fetch until the suite passes its text or stops covering it (`_read_held`), or the
    file changes. It is neither a failure nor given up: no wait entry, the turn does
    not fail and the stamp moves. Past `CHECKS_HELD_RECORDED` records a held file is
    counted and not recorded, so a listing that names it fetches it again."""
    file_id, entry = str(f["id"]), error.held[0]
    turn.unconverted_for(CHECKS_HELD_REASON)
    turn.checks_released.discard(file_id)
    if file_id not in turn.checks_held and len(turn.checks_held) >= CHECKS_HELD_RECORDED:
        turn.checks_held_over += 1
        return "held"
    turn.checks_held[file_id] = held_record(entry, revision=str(f.get("modifiedTime") or ""))
    return "held"


def _forget_held(turn: TurnResult, file_id: str) -> None:
    """Drop the file's record of a held write, and its release."""
    turn.checks_held.pop(file_id, None)
    turn.checks_released.discard(file_id)


def give_up(f: dict[str, Any], turn: TurnResult, reason: str) -> str:
    """A file refused for good: unconverted now, and recorded as given up on its
    revision, so later passes skip it without a fetch or any of the bound until it
    changes or `start_waits` grants a retry."""
    turn.waits[str(f["id"])] = [str(f.get("modifiedTime") or ""), failures.GIVE_UP_PASSES, reason]
    turn.unconverted_for(reason)
    return "given_up"


def _over_size(f: dict[str, Any]) -> bool:
    """Whether the listing already says an uploaded file is over the size bound."""
    if str(f.get("mimeType") or "") not in _FORMAT_OF_MIME:
        return False
    try:
        size = int(f.get("size") or 0)
    except (TypeError, ValueError):
        size = 0  # unknown: the download's own bound catches it
    return size > int(settings.knowledge_source_sync_max_file_bytes)


def wait(f: dict[str, Any], turn: TurnResult, reason: str, error: str, *, service: str = "") -> str:
    """A failure of this file that may pass. `stop` once the turn's upstream budget store
    stopped answering, whatever failed: every later request of the turn would fail on the
    store, so the turn ends `upstream_budget_unavailable` and no file is charged a pass.
    A failure that names a dependency (an embedder, extractor or store, or the upstream
    not answering) is not charged yet: an item written later charges it
    (`TurnResult.answered`), else the turn's end asks the dependency
    (`resolve_uncharged`), and `failures.STREAK` of them in a row stop the turn for that
    check (`stop`); `service` names the extractor service an extractor failure came from,
    the one that check asks. Any other is charged now (`_charge`)."""
    if (draws := upstream_draw.current()) is not None and draws.unavailable:
        turn.fail(BUDGET_UNAVAILABLE, BUDGET_UNAVAILABLE)
        return "stop"
    if (dep := failures.dependency_of_reason(reason)) is None:
        return _charge(f, turn, reason, error)
    turn.uncharged.append(_Uncharged(f, reason, error, dep, service))
    # The stamp waits as a charge would make it wait: a file the charge would give up
    # leaves the turn whole, unless the turn's end holds the dependency.
    entry = _waiting(turn, f)
    if (int(entry[1]) + 1 if entry is not None else 1) < failures.GIVE_UP_PASSES:
        turn.complete = False
    turn.streak += 1
    if turn.streak >= failures.STREAK:
        turn.fail("failed", error[:200])
        return "stop"
    return "waiting"


def _charge(f: dict[str, Any], turn: TurnResult, reason: str, error: str) -> str:
    """One more pass this file waited on its revision; unconverted once it waited
    `failures.GIVE_UP_PASSES`, else the turn stays incomplete. `waiting`: the entry stays once
    exhausted too, so a given-up file is tried again only when it changes or
    `start_waits` grants a retry."""
    file_id, revision = str(f["id"]), str(f.get("modifiedTime") or "")
    entry = _waiting(turn, f)
    passes = int(entry[1]) + 1 if entry is not None else 1
    turn.waits[file_id] = [revision, passes, reason]
    if passes >= failures.GIVE_UP_PASSES:
        turn.unconverted_for(reason)
    else:
        turn.fail("failed", error[:200])
    return "waiting"


@dataclass(frozen=True)
class _Fetched:
    content: str
    ingested_format: str
    original: bytes = b""
    # How much of an uploaded file the extractor read (`convert.coverage_of`).
    coverage: dict[str, Any] = field(default_factory=dict)
    # The passages an extracted file hid, and whether the extractor checked it; None for
    # text no extraction checks.
    hidden: hidden_text.HiddenMarks | None = None
    # The text ends with the file's first COMMENTS_MAX comments, more left out; or the
    # comments could not be read, and the text holds none.
    comments_cut: bool = False
    comments_unread: bool = False


async def _servable(f: dict[str, Any], run: Pass) -> bool:
    """Whether the file can be turned into text here: a native document or deck, or
    an upload or export whose format an extractor service declares. ExtractorUnavailable
    when the service its format is routed to could not be read: down is not the
    same as not serving the format."""
    mime = str(f.get("mimeType") or "")
    if mime in (GDRIVE_MIME_TYPES["docs"], GDRIVE_MIME_TYPES["slides"]):
        return True
    fmt, media_type = _EXPORTED.get(mime) or (_FORMAT_OF_MIME.get(mime), mime)
    if fmt is None:
        return False
    if fmt not in run.formats:
        url = extractors.endpoint_for(fmt, media_type)
        if not url:
            run.formats[fmt] = False
        else:
            try:
                run.formats[fmt] = fmt in (await extractors.capabilities(url)).formats
            except extractors.ExtractorUnavailable:
                run.formats[fmt] = None
    supported = run.formats[fmt]
    if supported is None:
        raise extractors.ExtractorUnavailable(f"the extractor for {fmt} could not be read")
    return supported


async def _fetch(token: Credential, f: dict[str, Any], *, comments: bool = False) -> _Fetched:
    """The file as Markdown, with its bytes when it is an uploaded file (`_servable`).
    With `comments`, the text of any file but a meeting export ends with the file's
    comments (`convert.comments_section`), after the converted text so its passages
    keep their offsets. A rate limit on the comments stops the turn as the file's own
    would; any other failure leaves them out, and the file is written without them."""
    fetched = await _converted(token, f)
    if not comments or fetched.ingested_format == "transcript":
        return fetched
    try:
        found, more = await gdrive.comments(token, str(f["id"]))
    except gdrive.RateLimited:
        raise
    except gdrive.VendorError:
        return dataclasses.replace(fetched, comments_unread=True)
    section = convert.comments_section(found, cut=more)
    return dataclasses.replace(fetched, content=fetched.content + section, comments_cut=more)


async def _converted(token: Credential, f: dict[str, Any]) -> _Fetched:
    """The file's own text: a native document's or deck's, else what the extractor reads
    of an export (`_EXPORTED`, kept as no original: its type would be the native one) or
    of an upload's bytes."""
    file_id, mime = str(f["id"]), str(f.get("mimeType") or "")
    max_bytes = int(settings.knowledge_source_sync_max_file_bytes)
    if mime == GDRIVE_MIME_TYPES["docs"]:
        text = await gdrive.export_markdown(token, file_id, max_bytes=max_bytes)
        content = convert.exported_markdown(text)
        fmt = "transcript" if transcripts.is_drive_transcript_markdown(content) else "markdown"
        return _Fetched(content, fmt)
    if mime == GDRIVE_MIME_TYPES["slides"]:
        deck = await gdrive.presentation(token, file_id, max_bytes=max_bytes)
        return _Fetched(convert.presentation_markdown(deck), "slides")
    if exported := _EXPORTED.get(mime):
        cap = min(max_bytes, gdrive.SHEETS_EXPORT_MAX_BYTES)
        data = await gdrive.export_xlsx(token, file_id, max_bytes=cap)
        return await _extracted(f, data, *exported, original=b"")
    data = await gdrive.download(token, file_id, max_bytes=max_bytes)
    return await _extracted(f, data, _FORMAT_OF_MIME[mime], mime, original=data)


async def _extracted(
    f: dict[str, Any], data: bytes, fmt: str, media_type: str, *, original: bytes
) -> _Fetched:
    """The extractor's reading of `data`, a file of format `fmt`, as Markdown with its
    coverage and hidden passages, `original` kept as its bytes."""
    from server.core.diagnostics import codes_only

    name = f"source.{fmt}" if codes_only() else str(f.get("name") or f["id"])
    artifact = await extractors.extract(data, name=name, media_type=media_type, declared_format=fmt)
    rendered = convert.artifact_markdown(artifact)
    checked = artifact.attrs.get("hidden_checked") is True
    return _Fetched(
        rendered.content,
        fmt,
        original,
        convert.coverage_of(artifact),
        hidden_text.HiddenMarks(rendered.spans, checked),
    )


def counted(turn: TurnResult, written: bool) -> str:
    """The outcome of a write step: `written`, or `skipped` for an address another writer
    took, or the exclusion list came to name, during the fetch (counted as the check
    before the fetch counts it), and for a version a keep-out entry holds
    (`write_document`)."""
    if not written:
        turn.skipped += 1
        return "skipped"
    turn.answered()
    turn.changed += 1
    return "written"


async def _free(src: KnowledgeSource, uri: str) -> bool:
    """Whether the live document at `uri`, if any, is this source's: a document
    another writer or another source holds is never overwritten or retired."""
    # not served: whose the address is
    namespace, _ = home(src)
    doc = await documents.get_one(src.org, namespace, uri, include_superseded=False)
    return doc is None or ours(src, doc)


async def _may_write(src: KnowledgeSource, uri: str) -> bool:
    """Whether the source may store a document at `uri`: the address is free (`_free`)
    and the source's exclusion list does not name it. ExclusionsUnreadable for a list
    that cannot be decoded: it is never read as empty, so the caller stores nothing
    and its turn does not complete."""
    if not await _free(src, uri):
        return False
    if not governed(src):
        return True  # only a served or mirrored source has a list (`source_exclusions`)
    from server.knowledge.app import source_exclusions  # it imports this module

    return not await source_exclusions.refuses(src, uri)


def ours(src: KnowledgeSource, doc: documents.DocumentRow) -> bool:
    """Whether `doc` is one this source's sync wrote."""
    _, tag = home(src)
    return doc.actor == SYNC_WORKER_ACTOR and tag in doc.tags


async def require_current(src: KnowledgeSource) -> KnowledgeSource:
    """The native registration as it is now, read before a write; SourceGone when it is
    no longer active."""
    with sequential_reads():
        fresh = await source_ops.current_native_source(src)
    if fresh is None:
        raise SourceGone(_cursor_of(src))
    if src.credential_mode == "connected":
        from server.knowledge.app import connected_accounts
        from server.knowledge.store import connected_accounts as accounts_store

        account = await accounts_store.get(src.org, src.owner_subject, src.kind)
        if account is None:
            raise connected_accounts.unavailable()
        await connected_accounts._source_standing(src, account)
    elif src.credential_mode == "crawl":
        from server.knowledge.app import crawl_authority

        await crawl_authority.current(src).validate()
    return fresh


@contextlib.asynccontextmanager
async def publication_guard(src: KnowledgeSource) -> AsyncIterator[None]:
    if src.credential_mode == "connected":
        from server.knowledge.app import connected_accounts

        async with connected_accounts.publication_guard(src):
            yield
    elif src.credential_mode == "crawl":
        from server.knowledge.app import crawl_authority

        async with crawl_authority.current(src).publication_guard():
            yield
    else:
        yield


async def write_document(
    src: KnowledgeSource,
    f: dict[str, Any],
    uri: str,
    content: str,
    *,
    ingested_format: str,
    original: bytes = b"",
    extra_metadata: dict[str, Any] | None = None,
    permissions: access_list.AccessList = access_list.UNREAD,
    hidden: hidden_text.HiddenMarks | None = None,
    turn_map: TurnMap | None = None,
    source_date: str | None = None,
    description: str | None = None,
    item_meta: ItemMeta | None = None,
    kind_tags: Sequence[str] = (),
    suppressor: suppression.Suppressor | None = None,
) -> bool:
    """Write one item (`f`: its `id`, `name`, `modifiedTime`, with an original its
    `mimeType`, and what the upstream says of it: `createdTime`, `author` and
    `item_type`, each stamped when known (`source_fields.stamped`); a chat item's
    `channel_name`) at `uri` in the source's home (`domain.home`) with
    `knowledge.upsert`, as the sync worker: tagged `source-kind:design_doc`,
    `source:<name>`, in a mirror `source-id:<id>`, and the managed tags of its card and
    facets (`card_tags.stamp`: a served source's `repo:<id>` among them), class
    `imported`, with the source's kind and name, the item's id and revision and the
    conversion in its metadata, and the permission list its turn read (`unread` outside a
    mirror). The item's link at the store
    (`webViewLink`) and its change time (`modifiedTime`) are the document's source link
    and source date when a write would store them (`source_fields`); an item whose link
    or revision is not one is written without. False, writing nothing, when another
    writer took the address, or the source's exclusion list came to name it, while the
    item was fetched: the check before the fetch is seconds old by now. `hidden`: the
    passages an extracted file hid, stored with the text; its description is taken from
    the text without them. `turn_map`: a meeting or chat item's, stored after its row
    (`discussion_writes.write_item`). `source_date`: the item's time, stored as the source
    date instead of `modifiedTime`. `description`: stored as given instead of one taken
    from the text (a chat's would hold its first message and author). In a gated turn an
    exclusion rule refuses the write (False, recorded in kept_out by `source_gate.recheck`)
    when it is saved during the fetch, or when it is decided on what the fetch read (the
    text's length, the labels its kind's `label:<name>` tags in `kind_tags` name):
    `item_meta` is what the item said of itself (a described meeting, a parsed export, a
    chat item with its starter), else `source_gate.meta_of`. Its container, labels and
    path are recorded in the metadata for the rules that judge the stored copy
    (`recorded_fields`), and a stored copy drops the governance note at `uri`
    (`Gate.wrote`). A version a keep-out entry of the namespace holds (a document a person
    erasure erased whole, whose title or text writes one of the person's forms) is not
    written and its stored copy is retired, or deferred under a legal hold
    (`_retire_kept_out`; False); `suppressor` is the one the caller applied (`write_item`),
    else the turn's. ExclusionsUnreadable as `_may_write`; RulesUnreadable when the rules
    cannot be read; SuppressionUnreadable as `discussion_writes.turn_suppressor`."""
    namespace, tag = home(src)
    if owner_only(src):
        permissions = access_list.AccessList(owner=src.owner_subject)
    tags = ["source-kind:design_doc", source_tag(src.name)]
    if not served(src):
        tags.append(tag)  # its `source-id:<id>`
    metadata: dict[str, Any] = {
        "source_kind": src.kind,
        "source_name": src.name,
        "source_revision": str(f.get("modifiedTime") or ""),
        "ingested_from": str(f["id"]),
        "ingested_format": ingested_format,
        **source_fields.stamped(
            str(f.get("createdTime") or ""),
            str(f.get("author") or ""),
            item_type=str(f.get("item_type") or ""),
        ),
        **(extra_metadata or {}),
    }
    seen = Fetched.of(src.kind, content, kind_tags).onto(
        item_meta or source_gate.meta_of(src, f, uri)
    )
    metadata |= recorded_fields(seen)
    # The author tag, like every managed tag, is computed from the stamped metadata.
    tags, metadata = card_tags.stamp(
        await catalog_tags.wanted_for(src),
        tags,
        uri=uri,
        metadata=metadata,
        channel_name=str(f.get("channel_name") or ""),
    )
    with sequential_reads():  # a replica behind the person's write would say free
        free = await _may_write(src, uri)
    if not free or await source_gate.recheck(src, f, uri, seen, fetched=True):
        return False
    title = str(f.get("name") or "")
    suppress = suppressor or await discussion_writes.turn_suppressor(src)
    if await suppress.kept_out_by(uri, title, content):
        await _retire_kept_out(src, uri)
        return False
    pass_context.check_stop()  # a stopped pass or a lost lease writes nothing
    request = KnowledgeUpsertInput(
        org=src.org,
        namespace=namespace,
        source_uri=uri,
        content=content,
        title=title,
        description=description
        if description is not None
        else convert.description_of(
            hidden_text.without_hidden(content, hidden.spans)[0] if hidden else content
        ),
        tags=tags,
        metadata=metadata,
        source_link=source_fields.stored_link(str(f.get("webViewLink") or "")),
        source_modified_at=source_fields.stored_date(
            source_date or str(f.get("modifiedTime") or "")
        ),
        original_bytes_b64=base64.b64encode(original).decode() if original else None,
        original_filename=str(f.get("name") or "") if original else "",
        blob_content_type=str(f.get("mimeType") or "") if original else "",
        source_class="imported",
    )
    # A refusal of the source's secret policy (SecretRefusedError, a ValidationError) is
    # counted by the turn's screen and given up on its revision by the caller, as any
    # write the store refuses: it is tried again when the item changes.
    with contextlib.suppress(PublicationPending):  # committed; the worker publishes it
        await writes.handle_knowledge_upsert(
            request,
            permissions=permissions,
            commit_guard=(
                functools.partial(publication_guard, src)
                if src.credential_mode in {"connected", "crawl"}
                else None
            ),
            duplicate_hints=False,  # no caller reads a sync write's answer
            review_route="internal:source-sync",
            hidden=hidden,
            turn_map=turn_map,
            embed_path="discussion" if turn_map is not None else "sync",
            screen_policy=screening.turn_policy(),
        )
    if (gate := source_gate.current()) is not None:
        gate.wrote(uri)
    return True


async def _held_or_none(src: KnowledgeSource) -> HeldSet | None:
    """What legal holds cover where the source's documents live; None when the holds
    cannot be read, which retires nothing."""
    try:
        return await legal_holds.held_set(src.org, home(src)[0])
    except HoldsUnreadable as e:
        log.warning("source %s: legal holds unread, nothing retired: %s", src.source_id, e)
        return None


async def _turn_holds(src: KnowledgeSource, turn: TurnResult) -> HeldSet | None:
    """The gate's held set in a gated turn, else `_held_or_none`, read once a turn."""
    if (gate := source_gate.current()) is not None:
        return gate.held
    if turn.holds is _Unread.UNREAD:
        turn.holds = await _held_or_none(src)
    return turn.holds


async def retire_page(
    src: KnowledgeSource,
    uris: Sequence[str],
    *,
    cause: str,
    decided: Decided,
    pass_id: str,
    guard: Callable[[], contextlib.AbstractAsyncContextManager[None]] | None = None,
    out_of_time: Callable[[], bool] | None = None,
) -> set[str]:
    """Retire `uris`, one page (`document_removals.MAX_ADDRESSES` at most) of the
    source's documents, with their removal records (`cause`, how it was decided): the
    records in one insert before the deletes, then each document (`retire`), then the
    records in one insert, `removed` for each retired and `cancelled` for one no longer
    the source's or kept by a hold, or left by a stop or by `out_of_time`, asked before
    each document, ending the page early. `guard` wraps each document's retirement
    alone, never the record inserts: a lease it takes is held one document at a time.
    The one way a retirement is made: `retire` alone writes no record. Answers the
    addresses retired."""
    rows = await document_removals.record_retiring(
        src.org,
        home(src)[0],
        uris,
        cause=cause,
        source_name=src.name,
        pass_id=pass_id,
        actor=SYNC_WORKER_ACTOR,
        decided=decided,
    )
    done: set[str] = set()
    try:
        for row in rows:
            if out_of_time is not None and out_of_time():
                break
            async with guard() if guard is not None else contextlib.nullcontext():
                if await retire(src, row["source_uri"], decided=decided):
                    done.add(row["source_uri"])
    finally:
        await document_removals.settle_retiring(rows, done)
    return done


async def retire_within(
    src: KnowledgeSource, uris: Sequence[str], *, cause: str, decided: Decided, run: Pass
) -> tuple[int, str]:
    """Retire `uris` a page at a time (`retire_page`) while the pass's bounds hold and
    no stop is asked for, each address spending one of its documents. Answers how many
    were retired and the bound that stopped it, '' when none did."""
    retired = start = 0
    while start < len(uris):
        if bound := run.cut_by():
            return retired, bound
        pass_context.check_stop()
        page = uris[start : start + min(document_removals.MAX_ADDRESSES, run.left)]
        start += len(page)
        run.left -= len(page)
        retired += len(
            await retire_page(src, page, cause=cause, decided=decided, pass_id=run.pass_id)
        )
    return retired, ""


async def retire(src: KnowledgeSource, uri: str, *, decided: Decided) -> bool:
    """Retire one of the source's documents, with the audit row the transport would
    have written for `knowledge.delete`, naming how it was decided (none in a mirror:
    the audit log outlives an erasure); False when it is no longer the source's. It
    writes no removal record: `retire_page` does."""
    namespace, _ = home(src)
    with sequential_reads():  # a replica behind a person's write would say still ours
        still_ours = await _free(src, uri)  # the list does not decide a retirement
    if not still_ours:
        return False
    pass_context.check_stop()
    try:
        out = await writes.handle_knowledge_delete(
            KnowledgeDeleteInput(org=src.org, namespace=namespace, source_uri=uri),
            review_route="internal:source-sync",
        )
        deleted = out.deleted
    except PublicationPending:  # the delete is committed; the worker publishes it
        deleted = True
    except (LegalHoldError, HoldsUnreadableError):  # kept while held, or the holds unread
        return False
    if deleted and served(src):
        await audit.emit(
            "knowledge.delete",
            org=src.org,
            namespace=namespace,
            actor=SYNC_WORKER_ACTOR,
            subject={"source_uri": uri, "source_name": src.name, **decided.subject()},
        )
    return deleted


async def _write_state(
    src: KnowledgeSource,
    read: dict[str, str],
    turn: TurnResult,
    *,
    wait_s: float = source_ops.SOURCES_LEASE_WAIT_S,
) -> None:
    """Record the turn in the source's sync state, under the namespace's sources
    lease like every other write of it. Nothing is written for a source removed or
    replaced during the turn; a sync request other than the one in `read`, the state
    the turn started from (`_turn_start`), was made during the turn and stays. A mirrored
    source's namespace row keeps only its request, status and time: the rest is
    derived from the mirror's documents, so it goes under the mirror (`mirror_state`).
    A complete turn that served a request settles it (`_settle_request`). A source that
    holds no follow item as registered now keeps its follow keys cleared, whatever the
    turn resolved (`slack_follow.clear_follow_state`)."""
    asked = json_object(read.get("detail", "")).get("requested_at")
    async with source_ops.sources_lease(src.org, src.namespace, wait_s=wait_s):
        with sequential_reads():
            fresh = await _registered(src)
            if fresh is None:
                return
            states = await store.read_states(
                src.org, src.namespace, {src.name: src.source_id}, maps=True
            )
            mirror_row = await mirror_state(src, turn.mirror) if turn.mirror else {}
            # A marker written since the turn's start cleared it: asked for again.
            again = bool(asked and turn.complete and served(src)) and await request_markers.read(
                src.org, src.namespace, src.name
            )
        current = states.get(src.name) or {}
        if _mirrored(src):
            await _write_mirrored_state(src, read, turn, current, mirror_row)
            return
        detail = json_object(current.get("detail", ""))
        now = _now_iso()
        _record_turn(detail, turn, now)
        if follow_item(fresh.items) is None:
            slack_follow.clear_follow_state(detail)
        # With the turn's own stamp, on every turn: a reader is shown the reason of the
        # last turn alone (`sync_of`), and a turn that ran to its end writes it empty.
        detail["cut_reason"] = turn.cut_reason
        detail["cut_at"] = now
        stamp = current.get("state_value", "")
        if turn.changed or turn.removed:
            detail.pop("request_idle_at", None)
        if turn.complete:
            # A change made after this listing is stamped later than anything it saw.
            stamp = max(turn.newest, stamp if valid_stamp(stamp) else "")
            if turn.full:
                detail["full_listed_at"] = now
            if detail.get("requested_at") == asked:
                for key in REQUEST_KEYS:
                    detail.pop(key, None)
                if asked:
                    _settle_request(detail, turn, now, again=again)
        if retry := _recovery_request(json_object(read.get("detail", "")), detail, turn):
            detail.update(retry)
        await store.write_state(
            src.org,
            src.namespace,
            src.name,
            source_id=src.source_id,
            state_value=stamp,
            detail=detail,
        )


def _recovery_request(
    read: dict[str, Any], detail: dict[str, Any], turn: TurnResult
) -> dict[str, Any] | None:
    """The request a clean turn records once a dependency recovered (the one the source's
    last turn was held on, or a shared one whose hold ended since that turn ran) while the
    source holds items given up because that dependency failed: the one
    `sync_now(retry=["dependency"])` records, a full listing that gives the items given up
    with class `dependency` one more try, kept until a turn completes it. An incremental
    listing names no item that did not change, so a bare grant would try nothing. None
    after a held or failing turn, whose stamp must not read as a person's request, when no
    item given up names a dependency that recovered, or when a request waiting already
    asks for as much (`_request_over`)."""
    if turn.dependency_hold is not None or turn.status in FAILING:
        return None
    recovered = set(dependency_holds.recovered_since(parse_iso_aware(read.get("last_synced_at"))))
    if isinstance(held := read.get("dependency_hold"), dict):
        recovered.add(str(held.get("dependency")))
    waits = detail.get("file_waits")
    if not recovered or not isinstance(waits, dict):
        return None
    if not any(
        _spent(w) and failures.dependency_of_reason(str(w[2])) in recovered for w in waits.values()
    ):
        return None
    return source_ops._request_over(detail, full=False, retry=["dependency"])


def _settle_request(detail: dict[str, Any], turn: TurnResult, now: str, *, again: bool) -> None:
    """What a complete turn leaves in `detail` once the request it served is cleared.
    Asked for `again` during the turn (a change notification that joined the request
    wrote its marker, `source_push.request_sync`): a plain request takes its place, so
    an edit the turn's listing was too early for gets a turn of its own. A turn that
    ended ok and neither wrote nor retired a document holds the source's next prompt
    turn for a sync interval (`prompt_not_before`): requests that concern none of its
    documents start one turn per interval. The hold is left as it is by every other
    turn, ended by one that wrote or retired a document, and never set once another
    request was made during the turn, which only a person's request can be."""
    if again:
        detail["requested_at"] = source_ops._request_stamp()
    if turn.status == "ok" and not (turn.changed or turn.removed):
        detail["request_idle_at"] = now


def _record_turn(detail: dict[str, Any], turn: TurnResult, now: str) -> None:
    """What a turn did, into the sync state `detail` it is written with; the turn takes
    back how many files that state holds for a required regression suite."""
    detail.update(
        last_synced_at=now,
        status=turn.status,
        documents_seen=turn.documents_seen,
        changed=turn.changed,
        removed=turn.removed,
        unconverted=turn.unconverted,
        unconverted_reasons=turn.reasons,
        skipped=turn.skipped,
        comments_cut=turn.comments_cut,
        comments_unread=turn.comments_unread,
        secrets_masked=turn.secrets_masked,
        secrets_held=turn.secrets_held,
        documents_refused=turn.documents_refused,
        error=turn.error or turn.state_error,
        paused_until=turn.paused_until,
    )
    if turn.status == "ok" and turn.complete:
        # When every copy was last confirmed current, for a kind without a finer clock; a
        # turn that fails or stops short keeps the last one.
        detail["last_complete_at"] = now
    if turn.full and turn.started_at and "changes_from" not in detail:
        detail["changes_from"] = turn.started_at  # set once: the first full listing's start
    if turn.full and turn.complete and "first_full_at" not in detail:
        detail["first_full_at"] = now  # set once: the first full listing that completed
    if turn.dependency_hold is not None:
        detail["dependency_hold"] = turn.dependency_hold
    else:
        detail.pop("dependency_hold", None)
    detail.update(turn.kind_state)
    blocked = merge_blocked(detail.get("blocked"), checked=turn.block_checked, found=turn.blocked)
    if blocked:
        detail["blocked"] = blocked
    else:
        detail.pop("blocked", None)
    if turn.waits_read:
        detail["file_waits"] = turn.waits
        detail["failed_counts"] = failures.failed_counts(turn.waits)
        # The files given up for their size, kept with the waits until each changes.
        detail["too_large"] = sum(_spent(w) and w[2] == "too_large" for w in turn.waits.values())
        if turn.waits_reset_for:
            detail["waits_reset_for"] = turn.waits_reset_for
        if turn.retry_granted_for is not None:
            detail["retry_granted_for"] = turn.retry_granted_for
        # A full and complete turn saw every file: a record of one it did not see says
        # nothing any more, and only such a turn knows how many it left unrecorded.
        whole = turn.full and turn.complete
        held = {k: v for k, v in turn.checks_held.items() if not whole or k in turn.checks_seen}
        detail.pop("checks_held", None)
        if held:
            detail["checks_held"] = held
        if whole:
            detail.pop("checks_held_over", None)
            if turn.checks_held_over:
                detail["checks_held_over"] = turn.checks_held_over
    detail.pop("checks_released", None)  # a turn's own, never stored
    turn.checks_held_total = checks_held_in(detail)[1]


async def mirror_state(src: KnowledgeSource, mirror: str) -> dict[str, str]:
    """A mirrored source's own sync state: under its mirror and id, so a source added
    again under the name starts afresh and the namespace's erasure takes it with the
    mirror. With its maps: a turn starts from it and writes it back."""
    states = await store.read_states(src.org, mirror, {src.source_id: src.source_id}, maps=True)
    return states.get(src.source_id) or {}


async def _write_mirrored_state(
    src: KnowledgeSource,
    read: dict[str, str],
    turn: TurnResult,
    current: dict[str, str],
    mirror_row: dict[str, str],
) -> None:
    """`_write_state` for a mirrored source: codes in the namespace row, the rest under
    the mirror. A turn that failed before it knew its mirror, or that raised (its
    result is then a fresh one), writes the codes only: the mirror row keeps what the
    last turn that returned recorded. The namespace row also keeps when a turn last
    read a resource early on a change notice (`HINTED_AT`), a time and nothing else,
    until a turn records a later one."""
    now = _now_iso()
    stored = json_object(current.get("detail", ""))
    kept = (*REQUEST_KEYS, HINTED_AT)
    shown: dict[str, Any] = {k: stored[k] for k in kept if k in stored}
    asked = json_object(read.get("detail", "")).get("requested_at")
    shown.update(last_synced_at=now, status=turn.status)
    if HINTED_AT in turn.kind_state:
        shown[HINTED_AT] = turn.kind_state[HINTED_AT]
    if turn.complete and shown.get("requested_at") == asked:
        for key in REQUEST_KEYS:
            shown.pop(key, None)
    if turn.mirror:
        detail = json_object(mirror_row.get("detail", ""))
        _record_turn(detail, turn, now)
        if turn.complete and turn.full:
            detail["full_listed_at"] = now
        await store.write_state(
            src.org,
            turn.mirror,
            src.source_id,
            source_id=src.source_id,
            state_value="",
            detail=detail,
        )
    await store.write_state(
        src.org,
        src.namespace,
        src.name,
        source_id=src.source_id,
        state_value=current.get("state_value", ""),
        detail=shown,
    )


async def _retire_removed_sources(
    run: Pass, result: PassResult, *, org: str, namespace: str, only: str
) -> None:
    """Retire the documents of removed sources whose admin asked for it, then
    clear the request once none is left."""
    for src in await store.pending_delete_sources():
        if org and (src.org, src.namespace) != (org, namespace):
            continue
        if only and src.name != only:
            continue
        if not served(src):
            continue  # its documents are in a mirror, which a later build retires
        if bound := run.cut_by():
            result.cut_on(bound)
            return
        if not _deployment_wide():
            return  # the deployment lease went stale: its next holder retires the rest
        try:
            async with _source_turn(src):
                await _retire_all(src, run, result)
        except leases.LeaseBusy:
            continue
        except Exception as e:  # noqa: BLE001 — one source's failure must not stop the others
            result.errors.append(f"{_cursor_of(src)}: {type(e).__name__}")
            result.failed += 1
            log.warning("knowledge_source_sync: retiring %s failed: %s", _cursor_of(src), e)
            result.retiring.handled(src, kind=type(e).__name__)
            continue
        result.retiring.handled(src)


async def _retire_all(src: KnowledgeSource, run: Pass, result: PassResult) -> None:
    with sequential_reads():
        latest = await store.latest_source(src.org, src.namespace, src.name)
    if latest is not None and latest.source_id == src.source_id and is_worker_source(latest):
        return
    from server.knowledge.app import source_retirements  # it imports this module

    # Unread, it raises: the source fails this pass and its documents wait, never retired
    # restorably in place of a removal for good.
    change = await source_retirements.removal_change_of(src)
    if change is not None:
        await _remove_all_for_good(src, change, run, result)
        return
    held = await _held_or_none(src)
    if held is None:
        return
    namespace = home(src)[0]
    docs = await store.source_documents(src.org, *home(src))
    kept: dict[str, tuple[int, ...]] = {}
    retiring: list[str] = []
    for doc in docs:
        uri = str(doc["source_uri"])
        if not held.empty() and (nos := held.covers(source_names_of(doc["tags"]), uri)):
            kept[uri] = nos  # deferred below: the hold's release retires it
        else:
            retiring.append(uri)
    decided = document_removals.decided_for(src, "source_removed")
    retired, bound = await retire_within(
        src, retiring, cause="source_retired", decided=decided, run=run
    )
    result.retired += retired
    if bound:
        result.cut_on(bound)
        return
    if not await _defer_source_retired(src, namespace, kept, decided, run, result):
        return  # cut: the next pass defers the rest before the request is cleared
    with sequential_reads():
        if await store.count_documents(src.org, *home(src)) > len(kept):
            return
    await _clear_delete_request(src)


async def _remove_all_for_good(
    src: KnowledgeSource, change: Change, run: Pass, result: PassResult
) -> None:
    """`_retire_all` for a source removed with its documents for good: every live copy
    removed for privacy (`source_retirements.remove_for_good`, inside the pass's bounds),
    then the request cleared once each copy left is one a legal hold keeps, with its
    deferred record."""
    from server.knowledge.app import source_retirements  # it imports this module

    decided = document_removals.decided_for(src, "source_removed")
    out = await source_retirements.remove_for_good(src, change, decided=decided, run=run)
    result.retired += out.removed
    if not out.done:
        result.cut_on(run.cut_by())
        return
    with sequential_reads():
        if await store.count_documents(src.org, *home(src)) > out.held:
            return
    await _clear_delete_request(src)


async def _clear_delete_request(src: KnowledgeSource) -> None:
    """Clear the delete request of the removed source `src`, under the sources lease."""
    try:
        async with source_ops.sources_lease(src.org, src.namespace):
            with sequential_reads():
                latest = await store.latest_source(src.org, src.namespace, src.name)
            # Only the request this pass acted on: a source added again under the
            # name since is another registration.
            if (
                latest is not None
                and latest.source_id == src.source_id
                and latest.pending_delete
                and not is_worker_source(latest)
            ):
                await store.insert_source(dataclasses.replace(latest, pending_delete=False))
    except OverloadedError:
        return  # the next pass clears it


async def _defer_source_retired(
    src: KnowledgeSource,
    namespace: str,
    kept: dict[str, tuple[int, ...]],
    decided: Decided,
    run: Pass,
    result: PassResult,
) -> bool:
    """A `source_retired` deferral for each document of a removed source a legal hold
    keeps that has none yet: the release leg retires it while the source stays removed.
    Each deferral spends one of the pass's documents; False when the pass's bound cut
    it, and a later pass defers the rest (`deferred_uris` skips what it wrote)."""
    if not kept:
        return True
    waiting = await document_removals.deferred_uris(src.org, namespace, source_name=src.name)
    todo = sorted(u for u in kept if u not in waiting)
    done = 0
    while done < len(todo):
        if bound := run.cut_by():
            result.cut_on(bound)
            return False
        part = todo[done : done + min(document_removals.MAX_ADDRESSES, run.left)]
        done += len(part)
        run.left -= len(part)
        result.deferred += await document_removals.defer_restorable(
            src.org,
            namespace,
            {u: kept[u] for u in part},
            cause="source_retired",
            source_name=src.name,
            pass_id=run.pass_id,
            actor=SYNC_WORKER_ACTOR,
            decided=decided,
        )
    return True


def _mined_of(detail: dict[str, Any]) -> dict[str, str]:
    """The revision each of a source's documents was last mined at: address -> revision."""
    stored = detail.get("mined")
    if not isinstance(stored, dict):
        return {}
    return {k: v for k, v in stored.items() if isinstance(v, str)}


def _extract_waits(detail: dict[str, Any]) -> dict[str, list[Any]]:
    """Documents whose extraction failed: address -> [revision, failed tries, reason]."""
    stored = detail.get("extract_waits")
    if not isinstance(stored, dict):
        return {}
    return {k: v for k, v in stored.items() if isinstance(v, list) and len(v) == 3}


def _mined_revision(doc: dict[str, str]) -> str:
    """The revision a document is mined at: its source revision, with the hash of its
    text when its metadata records one (`text_sha256`: a page store's page and a
    folder's native document), since such a copy can be written again at the same
    revision with other text. Every other document's key is the source revision
    alone."""
    text = doc.get("text_sha256") or ""
    return f"{doc['source_revision']}@{text}" if text else doc["source_revision"]


def _unmined(
    docs: list[dict[str, str]],
    detail: dict[str, Any],
    *,
    ripe: Callable[[dict[str, str]], bool] | None = None,
) -> list[dict[str, str]]:
    """The documents whose stored revision is not the one last mined, and that are `ripe`
    when it is given: one whose last try ran out of read time first, so it gets the most
    of the next pass, then oldest first."""
    mined, waits = _mined_of(detail), _extract_waits(detail)

    def order(d: dict[str, str]) -> tuple[bool, str, str]:
        wait = waits.get(d["source_uri"]) or ["", 0, ""]
        late = wait[0] == _mined_revision(d) and wait[2] == "out_of_time"
        return not late, d["source_revision"], d["source_uri"]

    todo = [
        d
        for d in docs
        if mined.get(d["source_uri"]) != _mined_revision(d) and (ripe is None or ripe(d))
    ]
    return sorted(todo, key=order)


def _ripe_of(src: KnowledgeSource, now: datetime) -> Callable[[dict[str, str]], bool] | None:
    """Which of a source's documents may be mined now: a Slack thread or channel-day only
    once its last message is six hours old, so a conversation still going is mined once
    it settles. None for every other kind: all of them."""
    if src.kind != "slack":
        return None
    return lambda d: slack_domain.quiet_enough(d["source_revision"], now)


@dataclass
class _Mined:
    """What the extraction leg did to one source's documents."""

    waits: dict[str, list[Any]]
    # Documents settled at a revision: mined, or given up on.
    settled: dict[str, str] = field(default_factory=dict)
    # Documents whose extraction was tried and came back (mined or failed), not held.
    tries: int = 0
    extracted: int = 0
    flagged: int = 0
    unextracted: int = 0
    # Each failed document's reason (a code, never a text).
    reasons: Counter[str] = field(default_factory=Counter)
    # The first failed document's reason.
    error: str = ""
    # Why the turn left documents for a later pass (`over_cap`, `held:<code>`,
    # `pass_bound`).
    deferred: str = ""
    # What stops the whole leg: `held:<code>` for a hold on every org's calls, or
    # `stopped` when the pass was stopped mid-write.
    stop: str = ""
    # The run stopped writing because the source's lease was lost: this source's turn
    # ends with nothing recorded, and the leg goes on to the next source.
    lease_lost: bool = False

    @property
    def failures(self) -> int:
        return sum(self.reasons.values())


async def _extract_pending(order: list[KnowledgeSource], run: Pass, result: PassResult) -> None:
    """The extraction leg: mine each source's unmined documents while the pass has
    budget left, and keep each source's `pending_extract` count and, when it waits,
    the reason current."""
    from server.memory.app.decision_extract import no_model_error

    # A mirrored document is shown only to the readers its list admits, and a decision
    # row to every reader of the namespace: nothing of a mirror is mined. Nor is a
    # source whose mining is off.
    order = [s for s in order if mines(s)]
    with sequential_reads():
        # What this pass's turns just wrote.
        states = await _states(order, maps=True)
        queues = []
        for src in order:
            detail = _detail_of(states, src)
            try:
                docs = await store.source_revisions(src.org, *home(src))
            except Exception as e:  # noqa: BLE001 — one source's failed read must not stop the others
                result.errors.append(f"{_cursor_of(src)}: extraction {type(e).__name__}")
                result.failed += 1
                result.mining.handled(src, kind=type(e).__name__, failed_whole=True)
                continue
            todo = _unmined(docs, detail, ripe=_ripe_of(src, datetime.now(UTC)))
            # A source with nothing to mine and no stale count to clear needs no write.
            if todo or detail.get("pending_extract"):
                queues.append((src, docs, todo))
    if not queues:
        return
    stop = ""
    if error := no_model_error():
        log.warning("knowledge_source_sync: no decisions mined: %s", error)
        stop = "no_model"
    off: frozenset[str] = frozenset()
    try:
        off = await customer.switched_off_orgs()
    except customer.SwitchUnread as e:
        # Fail closed: no org's documents are mined until the switch is read.
        log.info("knowledge_source_sync: no decisions mined: %s", e)
        stop = stop or "switch_unread"
    for src, docs, todo in queues:
        if stop == "stopped":
            return  # the pass was stopped: nothing more is written
        why = (stop if todo else "") or _not_now(src, todo, off, run)
        if why:
            if todo:
                result.extract_deferred += 1
            if why == "pass_bound":
                # The leg also stops with too little read time left, before either bound.
                result.cut_on(run.cut_by() or CUT_TIME)
            try:
                await _write_mined(src, None, docs, pending=len(todo), waiting=why)
            except Exception as e:  # noqa: BLE001 — one source's failed write must not stop the others
                result.errors.append(f"{_cursor_of(src)}: extraction {type(e).__name__}")
                result.failed += 1
                log.warning("knowledge_source_sync: recording %s failed: %s", _cursor_of(src), e)
                result.mining.handled(src, kind=type(e).__name__, failed_whole=True)
            continue
        stop = await _extract_source(src, docs, run, result)


def _not_now(
    src: KnowledgeSource, todo: list[dict[str, str]], off: frozenset[str], run: Pass
) -> str:
    """Why the source's documents are not mined now; '' when they are."""
    if not todo:
        return "nothing"
    if src.org in off:
        return "switched_off"
    if _HELD.left((src.org, src.namespace)) > 0:
        return "held"
    if not _time_for_one(run):
        return "pass_bound"
    return ""


def _pass_end(run: Pass) -> float:
    """The pass's deadline (time.monotonic()), where the supervisor cuts it."""
    return run.budget.started + float(settings.knowledge_source_sync_max_pass_seconds)


def _read_deadline(run: Pass) -> float:
    """When a document's model reads stop: shortly before the pass's deadline."""
    return _pass_end(run) - _MINE_MARGIN_S


def _full_read_s() -> float:
    """The read time a document has when the leg starts it early in a pass: one that
    runs out of it will not fit in any pass."""
    read_s = float(settings.knowledge_source_sync_max_pass_seconds) - _MINE_MARGIN_S
    return read_s * _FULL_READ_SHARE


def _time_for_one(run: Pass) -> bool:
    return not run.spent() and _read_deadline(run) - time.monotonic() >= _MIN_MINE_S


async def _over_cap(src: KnowledgeSource) -> bool:
    """Whether the leg's own spend in the namespace reached its share of the cap, or the
    whole cap is spent; a cap that cannot be read counts as reached. The calls finished
    so far are flushed first, so the read sees them."""
    from server.observability.budget import namespace_over_cap
    from server.observability.events import get_emitter

    await get_emitter().flush_now()
    return await namespace_over_cap(
        src.org,
        src.namespace,
        operation=f"worker.{WORKER}",
        share=float(settings.knowledge_source_sync_cap_share),
        fail_open=False,
    )


async def _extract_source(
    src: KnowledgeSource, docs: list[dict[str, str]], run: Pass, result: PassResult
) -> str:
    """Mine one source's unmined documents and record what was settled; what stops the
    leg (`_Mined.stop`), else ''. A pass stopped or cancelled records nothing: the
    documents it did not settle are unmined still."""
    mined = _Mined(waits={})
    raised = ""
    try:
        async with _source_turn(src) as lease:
            # The documents' rows carry the source and the leg's own turn id, which its
            # statements' CPU joins by. No mirror's document is mined (`_extract_pending`).
            with source_context.for_source(src.source_id, operation=f"worker.{WORKER}"):
                with sequential_reads():
                    states = await store.read_states(
                        src.org, src.namespace, {src.name: src.source_id}, maps=True
                    )
                detail = json_object((states.get(src.name) or {}).get("detail", ""))
                mined.waits = _extract_waits(detail)
                todo = _unmined(docs, detail, ripe=_ripe_of(src, datetime.now(UTC)))

                def may_write() -> bool:
                    return lease.held and not pass_context.stop_requested()

                try:
                    await _extract_all(src, todo, run, result, mined, may_write)
                except Exception:
                    # What was settled before the failure stays settled.
                    await _write_mined(src, mined, docs, pending=len(todo) - len(mined.settled))
                    raise
                if mined.stop == "stopped":
                    return mined.stop  # the pass was stopped: it writes nothing more
                if mined.lease_lost:
                    return ""  # the lease is lost: the copy that holds it now records the turn
                await _write_mined(src, mined, docs, pending=len(todo) - len(mined.settled))
    except (leases.LeaseBusy, leases.LeaseLost, SourceGone):
        # Busy or lost: the copy holding the lease records the turn; a removed source has
        # none to record.
        return ""
    except Exception as e:  # noqa: BLE001 — one source's failure must not stop the others
        result.errors.append(f"{_cursor_of(src)}: extraction {type(e).__name__}")
        result.failed += 1
        log.warning("knowledge_source_sync: mining %s failed: %s", _cursor_of(src), e)
        raised = type(e).__name__
    # The documents it tried, and those that failed; a raise fails the source's whole try.
    if raised:
        result.mining.handled(src, max(mined.tries, 1), kind=raised, failed_whole=True)
    elif mined.tries:
        result.mining.handled(src, mined.tries)
        for reason, n in mined.reasons.items():
            result.mining.fail(src, n, kind=reason)
    result.extracted += mined.extracted
    result.flagged_pinned += mined.flagged
    result.unextracted += mined.unextracted
    result.failed += mined.failures
    if mined.failures:
        result.errors.append(f"{_cursor_of(src)}: extraction {mined.error}")
    if mined.deferred:
        result.extract_deferred += 1
    if mined.deferred.startswith("held:"):
        result.errors.append(f"{_cursor_of(src)}: extraction {mined.deferred}")
    return mined.stop


async def _extract_all(
    src: KnowledgeSource,
    todo: list[dict[str, str]],
    run: Pass,
    result: PassResult,
    mined: _Mined,
    may_write: Callable[[], bool],
) -> None:
    for doc in todo:
        if not _time_for_one(run):
            result.cut_on(run.cut_by() or CUT_TIME)
            mined.deferred = "pass_bound"
            return
        if await _over_cap(src):
            mined.deferred = "over_cap"
            return
        if not await _extract_one(src, doc, run, mined, may_write):
            return


def _counts_as_try(report: ExtractReport) -> bool:
    """Whether the run failed in a way a later run may not: it could not run, a window
    or a retire step was refused or lost, or a write was refused for a reason of the
    moment. A refusal every run gets (a blacklisted decision, a pinned peer) is not:
    the document is settled with the rest of its decisions written."""
    transient = [d for d in report.dropped if d.refused and not d.permanent]
    return bool(report.error or report.refused or transient)


async def _extract_one(
    src: KnowledgeSource,
    doc: dict[str, str],
    run: Pass,
    mined: _Mined,
    may_write: Callable[[], bool],
) -> bool:
    """Mine one document; False when a hold, a lost lease or mining turned off stops
    the source's turn."""
    uri, revision = doc["source_uri"], _mined_revision(doc)
    if not mines(await require_current(src)):
        return False  # turned off since the pass read the source: no later document
    pass_context.check_stop()  # a stopped pass or a lost worker's lease writes nothing
    run.left -= 1
    read_s = _read_deadline(run) - time.monotonic()
    try:
        report = await asyncio.create_task(_mine(src, uri, _read_deadline(run), may_write))
    except Exception as e:  # noqa: BLE001 — one document's failure must not stop the others
        log.warning("knowledge_source_sync: mining %s failed: %s", uri, e)
        mined.tries += 1
        _extract_failed(mined, uri, revision, f"failed:{type(e).__name__}")
        return True
    if report.held is not None or report.write_stopped:
        # A wait, not a try: the document stays unmined, what it wrote stays, and the
        # counts of the last turn that tried one stand.
        if report.write_stopped and pass_context.stop_requested():
            mined.stop = "stopped"
        elif report.write_stopped:
            mined.lease_lost = True
        elif isinstance(report.held, customer.GROUP_HOLDS):
            mined.deferred = f"held:{report.held.code}"
            _HELD.hold([(src.org, src.namespace)], hold_seconds(report.held))
        elif report.held is not None:
            mined.deferred = mined.stop = f"held:{report.held.code}"
        return False
    mined.tries += 1
    if report.out_of_time and read_s >= _full_read_s():
        # It had all the read time a pass gives and did not finish: no pass will do.
        _give_up_mining(mined, uri, revision, "too_large_for_pass")
    elif _counts_as_try(report):
        log.warning(
            "knowledge_source_sync: mining %s: %s",
            uri,
            report.error or "; ".join(report.refused + [d.reason for d in report.dropped]),
        )
        reason = "out_of_time" if report.out_of_time else "not_run" if report.error else "refused"
        _extract_failed(mined, uri, revision, reason)
    else:
        mined.settled[uri] = revision
        mined.waits.pop(uri, None)
        mined.extracted += 1
        mined.flagged += len(report.flagged)
    return True


async def _mine(
    src: KnowledgeSource, uri: str, read_deadline: float, may_write: Callable[[], bool]
) -> ExtractReport:
    """`extract_document` on one document, its spend billed to the source's namespace,
    which the cap reads. Run as its own task, so the cost accumulator it binds leaves
    the pass's own as it was. Once its writes finished, the decisions it recorded from a
    held document that quote a person a speaker erasure keeps out go
    (`speaker_saga.after_mined`): memory is not held."""
    from server.core.background import TaskSet
    from server.erasure.app import speaker_saga  # it imports this plane's app modules
    from server.memory.app.decision_extract import extract_document, finish_writes
    from server.workers.cost_event import emit_worker_cost_event_for

    started = time.monotonic()
    cost_accumulator.begin_op()
    writes = TaskSet()
    try:
        report = await extract_document(
            src.org,
            src.namespace,
            uri,
            dry_run=False,
            read_deadline=read_deadline,
            may_write=may_write,
            writes=writes,
        )
    finally:
        try:
            # A write unit a cancel left running bills to this accumulator (its task
            # copied this context): wait for this run's, so their spend is in the row.
            await finish_writes(writes)
        finally:
            emit_worker_cost_event_for(
                org=src.org,
                namespace=src.namespace,
                operation=f"worker.{WORKER}",
                started=started,
            )
    await speaker_saga.after_mined(src.org, src.namespace, uri)
    return report


def _give_up_mining(mined: _Mined, uri: str, revision: str, reason: str) -> None:
    """The revision counts as settled though not mined: it is tried again only once the
    sync writes a new one."""
    mined.waits.pop(uri, None)
    mined.settled[uri] = revision
    mined.unextracted += 1
    mined.reasons[reason] += 1
    mined.error = mined.error or reason


def _extract_failed(mined: _Mined, uri: str, revision: str, reason: str) -> None:
    """One more failed try on the document's revision; given up after `failures.GIVE_UP_PASSES`."""
    entry = mined.waits.get(uri)
    tries = int(entry[1]) + 1 if entry and entry[0] == revision else 1
    if tries >= failures.GIVE_UP_PASSES:
        _give_up_mining(mined, uri, revision, reason)
        return
    mined.waits[uri] = [revision, tries, reason]
    mined.reasons[reason] += 1
    mined.error = mined.error or reason


async def _write_mined(
    src: KnowledgeSource,
    mined: _Mined | None,
    docs: list[dict[str, str]],
    *,
    pending: int,
    waiting: str = "",
) -> None:
    """Record the leg's turn in the source's sync state, under the namespace's sources
    lease: the revisions it settled, the waits, the pending count, the counts of a turn
    that tried a document, and why documents wait (`waiting`, or the turn's own reason)
    as `extract_error`. Nothing is written when none of it changed."""
    async with source_ops.sources_lease(src.org, src.namespace):
        with sequential_reads():
            if await source_ops.current_native_source(src) is None:
                return
            states = await store.read_states(
                src.org, src.namespace, {src.name: src.source_id}, maps=True
            )
        current = states.get(src.name) or {}
        detail = json_object(current.get("detail", ""))
        before = dict(detail)
        detail["pending_extract"] = pending
        if waiting == "nothing":
            detail["extract_error"] = ""  # nothing waits: no reason stands
        elif waiting:
            detail["extract_error"] = waiting
        if mined is not None:
            live = {d["source_uri"] for d in docs}
            # Documents no longer the source's are dropped, so the map stays its size.
            known = {u: r for u, r in {**_mined_of(detail), **mined.settled}.items() if u in live}
            detail["mined"] = known
            detail["extract_waits"] = {u: w for u, w in mined.waits.items() if u in live}
            if mined.tries:
                detail.update(
                    last_extracted_at=_now_iso(),
                    extracted=mined.extracted,
                    flagged_pinned=mined.flagged,
                    unextracted=mined.unextracted,
                    extract_error=mined.error,
                )
            if mined.deferred:
                detail["extract_error"] = mined.error or mined.deferred
        if detail == before:
            return
        await store.write_state(
            src.org,
            src.namespace,
            src.name,
            source_id=src.source_id,
            state_value=current.get("state_value", ""),
            detail=detail,
        )


__all__ = [
    "CHECKS_HELD_REASON",
    "REQUEST_WORKER",
    "WORKER",
    "NoPromptTurn",
    "Pass",
    "PassResult",
    "SourceGone",
    "TurnResult",
    "capped",
    "client_error",
    "counted",
    "file_gone",
    "full_due",
    "give_up",
    "hold_for_checks",
    "index_with_room",
    "listed_revision",
    "mirror_state",
    "newest_first",
    "open_listing",
    "ours",
    "require_current",
    "retire",
    "retire_absent",
    "run_sync",
    "source_uri_of",
    "stamp_of",
    "start_waits",
    "stored_copies_with_room",
    "sync_file",
    "sync_item",
    "valid_stamp",
    "vendor_failure",
    "wait",
    "write_document",
]
