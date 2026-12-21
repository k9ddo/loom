"""An owner-only `snapshot` or `selected_refresh` worker source's private copy, kept in its
namespace's mirror by the sync worker.

Each turn reads the copy's state under the mirror: per selected resource, when its copy was
last written and when the owner's access to it was last confirmed. A resource with no copy,
a `selected_refresh` one whose interval has passed, or one whose stored row lacks the
`source_document_id` a search hit names it by, is read through the worker as the owner and
written with an access list naming the owner alone; an unchanged digest writes nothing
unless the row lacks that key. `copied_at` is when the stored text last matched the
worker's, which a search hit serves as the copy's `synced_at`. Every other copy older than
half of `knowledge_source_acl_stale_seconds` has its access checked (a digest, no content).
Resources without a copy go first, then the stored copies by oldest confirmation, up to
`knowledge_source_worker_copy_concurrency` requests in flight at once. Only copies spend the
pass's document bound, each reserving its place before it is sent.

A denial the worker reports as the upstream's (its 403 with reason `upstream_access`)
retires that resource's copy, once the registration and the owner's authority are read
again and still hold and no other request has already ended the turn; any other denial (a
grant the worker refused, Loom's own check, a reply that failed validation) ends the turn
with every copy kept. A `timeout` or `unsupported` answer keeps that resource's copy and
the turn goes on. A timeout never retires a copy; a copy answering `unsupported` as its
confirmation would lapse before the next pass is retired when another copy was confirmed
after its own check fell due and the owner's authority, read again, still holds, so the
others stay vouched for. Any other refusal keeps every copy, ends the turn (no new request
starts; those in flight finish) and records no listing; a stored copy whose request keeps
ending turns keeps every copy of the source unserved until it answers or the source is
removed, which fails closed. A resource left without a copy is tried again after a wait:
its refresh interval or, for a snapshot, half the stale window after the upstream's denial
or an `unsupported` answer, and half the stale window after a timeout or any other
refusal. The listing the mirror read gate needs records the oldest confirmation of every
stored copy, so a copy whose access was not confirmed within the stale window stops every
copy of the source being served until it is confirmed or retired.

While the source's sync state holds a refresh request (`knowledge.source.sync_now`), every
selected resource is due for one read of its text, a `snapshot` one and one that waits to
be tried again included. The turn records the request's stamp on each resource it asked
for text (`refreshed_for`), whatever the resource's answer, and not for a refusal in a turn
a refusal ended, so a turn the bound cuts keeps the request and the next one reads only the
resources not yet stamped; the first complete turn clears it. The reads spend the pass's
document bound and time bound as scheduled reads do.

Before its due list is built, a `selected_refresh` turn asks the source worker which
selected resources the upstream server named as changed since the registration's last
answered call (`WorkerReadChannel.watch`), while the authority a read needs holds. A
named resource is due for a read of its text in this turn, ahead of the other stored
copies. The notice is a hint and nothing else: it retires no copy, confirms no access
and records no listing; only the read's own answer does what a read's answer does. A
refusal, a worker that does not watch and an answer that names nothing leave the turn
to its intervals. A worker that gave a watch call no answer, by the channel's deadline
or for a failed connection, is sent no other in the pass (`Pass.unwatched`); a `timeout`
or `unavailable` the worker answered most often names one account's server and stops no
other source's call. With a pass interval of the worker's longest lease or more no lease
outlasts the interval, so no call is sent.

A registration's selection changes only through a replacement its owner registered, which
keeps the source ID and advances the selection generation. The first turn after one
retires every copy under the source's tag whose resource the selection no longer holds,
before anything else and without the worker, and records the generation once it reached
the end; a turn the pass bound cuts inside the sweep goes on from the copies still stored.
A resource both selections hold keeps its copy, its address and its entry, so it is not
read again; an added one has no copy and is read by that turn.

A turn needs the owner's standing (an active directory account, no revocation since the
registration, a writer grant in the namespace), the collection's current approval of the
registration's mode and the owner's worker account at the registered generation; each
worker request resolves them again through `CurrentRead`. An approval or worker account
read that no longer matches the registration ends it for good: under the namespace's
source lease the row goes inactive, its copies are queued for retirement and its state
reads `owner_inactive`, as for a connected source whose owner left."""

from __future__ import annotations

import dataclasses
import functools
import itertools
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NoReturn
from uuid import UUID

from server.core.ch import sequential_reads
from server.core.errors import ChecksRequiredError, ValidationError
from server.knowledge.app import connected_accounts, document_removals, mirrors, private_sync
from server.knowledge.app import source_sync as sync
from server.knowledge.app import sources as source_ops
from server.knowledge.app.in_flight import InFlight
from server.knowledge.app.mcp_worker_authority import (
    CurrentRead,
    ReaderStanding,
    RequestedResource,
)
from server.knowledge.app.mcp_worker_protected import LiveSourceDirectory
from server.knowledge.app.mcp_worker_read import (
    WorkerAccess,
    WorkerAccountScope,
    WorkerReading,
    WorkerReadRefused,
)
from server.knowledge.app.mcp_worker_runtime import current_directory, current_routes
from server.knowledge.domain import access_list
from server.knowledge.domain.mcp_identity import ResourceIdentity, resource_digest, resource_uri
from server.knowledge.domain.mcp_worker_source import (
    HINTED_AT,
    WORKER_COPIES,
    WorkerSourceConfig,
    WorkerSourceRefused,
    decode_worker_source,
    worker_copied,
)
from server.knowledge.domain.source_fields import display_link
from server.knowledge.domain.sources import (
    CUT_DOCUMENTS,
    CUT_TIME,
    KnowledgeSource,
    json_object,
    mirror_uri_suffix,
    source_id_tag,
)
from server.knowledge.store import documents
from server.knowledge.store import mirrors as mirror_store
from server.knowledge.store import sources as source_store
from server.settings import settings
from server.workers import pass_context
from server.workers.status import set_worker_identity

# The mirror sync state key for the confirmation time the last recorded listing carries
# (each resource's copy state is under `WORKER_COPIES`).
_LISTED = "worker_listed_at"
# On a resource's entry: when the store last refused the worker's text for its stored
# copy, or the worker answered a read for its metadata `unsupported`. The older copy stays;
# it is read again at its refresh interval from then, not on every turn, and a snapshot's
# is not read again for its metadata alone. A read for the metadata that times out waits
# half the stale window instead (`retry_at`), as a resource without a copy does.
_REFUSED_AT = "refused_at"
# On a resource's entry: the stamp of the refresh request its text was last asked for.
_REFRESHED_FOR = "refreshed_for"
# The mirror sync state key for the selection generation whose sweep reached the end.
_SWEPT = "worker_selection_swept"
# not a setting: the longest lease the source worker takes for a watch
_MAX_WATCH_LEASE_S = 3600
# not a setting: copies one page of a sweep retires, between reads of the pass's time
SWEEP_PAGE = 100


async def registered(src: KnowledgeSource) -> KnowledgeSource | None:
    """The active row of `src`'s registration, unchanged and still copied, or None."""
    fresh = await source_store.get_source(src.org, src.namespace, src.name)
    if (
        fresh is None
        or fresh.source_id != src.source_id
        or fresh.owner_subject != src.owner_subject
        or fresh.connection_id != src.connection_id
        or fresh.worker_history != src.worker_history
        or not worker_copied(fresh)
    ):
        return None
    return fresh


async def require_current(src: KnowledgeSource) -> None:
    """Raise SourceGone when the registration was removed or replaced."""
    with sequential_reads():
        if await registered(src) is None:
            raise sync.SourceGone(sync._cursor_of(src))


type Authority = Literal["current", "gone", "revoked", "unserved"]


async def authority(src: KnowledgeSource, directory: LiveSourceDirectory) -> Authority:
    """`current` while the collection approves the registration's mode at its generation and
    the owner's worker account is active at the registered generation, as `CurrentRead`
    checks them for each request; `gone` when a read no longer matches, which no later read
    undoes for this registration; `revoked` when the account still matches and its owner
    disconnected it, which asked for no copy's deletion; `unserved` when this process's
    routes file does not provision the profile. A read that fails raises."""
    try:
        config, _ = decode_worker_source(src)
    except WorkerSourceRefused:
        return "gone"
    routes = current_routes()
    if routes is None or not routes.permits(
        config.worker_id, src.org, config.profile_digest, config.mode, False
    ):
        return "unserved"
    approval = await directory.worker_approval(
        src.org, src.namespace, config.worker_id, config.profile_digest, config.mode, False
    )
    record = await directory.connection(
        src.org, src.namespace, src.owner_subject, config.worker_id, config.owner_connection_id
    )
    if (
        approval != config.approval_generation
        or record is None
        or record.binding.connection_generation != config.owner_connection_generation
        or record.binding.profile_digest != config.profile_digest
    ):
        return "gone"
    return "current" if record.active else "revoked"


async def account_current(src: KnowledgeSource, directory: LiveSourceDirectory) -> bool:
    return await authority(src, directory) == "current"


async def _end_registration(src: KnowledgeSource, directory: LiveSourceDirectory) -> NoReturn:
    """The registration's approval or worker account is gone: write it inactive with its
    copies queued for retirement, under the sources lease, unless a read there finds it
    changed or its authority back. Raises SourceGone either way the turn cannot go on."""
    async with source_ops.sources_lease(src.org, src.namespace):
        with sequential_reads():
            current = await registered(src)
            if current is None or await authority(current, directory) != "gone":
                raise sync.SourceGone(sync._cursor_of(src))
        await source_ops.retire_owner_inactive(current)
    raise sync.SourceGone(sync._cursor_of(src))


def _stale() -> timedelta:
    return timedelta(seconds=settings.knowledge_source_acl_stale_seconds)


def _lapsing() -> timedelta:
    """The age at which an unconfirmable copy goes: its confirmation would lapse before the
    next pass could confirm it. No copy is retired before half the stale window: a copy
    goes only when a peer was confirmed after its own check fell due
    (`_confirmed_since_due`)."""
    return _stale() - timedelta(seconds=settings.knowledge_source_sync_interval_seconds)


def _at(raw: Any) -> datetime | None:
    try:
        value = datetime.fromisoformat(str(raw))
    except ValueError:
        return None
    return value if value.tzinfo is not None else None


@dataclasses.dataclass
class _Copy:
    """What the turn knows of one selected resource."""

    item: ResourceIdentity
    uri: str
    stored: bool
    entry: dict[str, Any]
    # Whether the stored row's metadata names the host's document (`source_document_id`).
    named: bool = False
    # Whether the upstream server named the resource as changed since the last answered
    # watch call: its text is read in this turn, whatever its interval or its wait.
    hinted: bool = False

    def copy_due(self, interval: int | None, now: datetime) -> bool:
        if self.hinted:
            return True
        if not self.stored:
            retry = _at(self.entry.get("retry_at"))
            return retry is None or now >= retry
        copied = _at(self.entry.get("copied_at"))
        refused = _at(self.entry.get(_REFUSED_AT))
        if refused is not None and copied is not None and refused <= copied:
            # Read since the refusal: this build clears `refused_at` whenever it moves
            # `copied_at`, so only an older build's read, which moves `copied_at` and keeps
            # the entry, leaves it.
            refused = None
        if not self.named and refused is None:
            retry = _at(self.entry.get("retry_at"))  # a read for the metadata timed out
            return retry is None or now >= retry
        # The text was last asked for when it was last copied, or refused since.
        read = max((t for t in (refused, copied) if t), default=None)
        return interval is not None and (read is None or now - read >= timedelta(seconds=interval))

    def refresh_due(self, requested: str) -> bool:
        """Whether the waiting refresh request stamped `requested` ('' when none waits)
        still owes this resource a read of its text."""
        return bool(requested) and self.entry.get(_REFRESHED_FOR) != requested

    def forget(self) -> None:
        """Drop what the entry says of a copy that is gone or replaced, keeping the
        request its text was read for."""
        kept = self.entry.get(_REFRESHED_FOR)
        self.entry.clear()
        if kept:
            self.entry[_REFRESHED_FOR] = kept

    def check_due(self, now: datetime) -> bool:
        return not self.confirmed_within(_stale() / 2, now)

    def confirmed_within(self, window: timedelta, now: datetime) -> bool:
        verified = _at(self.entry.get("verified_at"))
        return verified is not None and now - verified < window


def _confirmed_since_due(copy: _Copy, copies: list[_Copy]) -> bool:
    """Whether another stored copy was confirmed after `copy`'s own check fell due."""
    verified = _at(copy.entry.get("verified_at"))
    if verified is None:
        return False
    due = verified + _stale() / 2
    return any(
        other is not copy
        and other.stored
        and (at := _at(other.entry.get("verified_at")))
        and at > due
        for other in copies
    )


def _oldest_confirmation(copies: list[_Copy]) -> datetime | None:
    """The oldest confirmation among the stored copies; None when one has none or no copy
    is stored, so no listing vouches for them."""
    times = [_at(c.entry.get("verified_at")) for c in copies if c.stored]
    if not times or any(t is None for t in times):
        return None
    return min(t for t in times if t is not None)


class _Turn:
    def __init__(
        self,
        src: KnowledgeSource,
        directory: LiveSourceDirectory,
        run: sync.Pass,
        result: sync.TurnResult,
        requested: str = "",
        noticed_at: str = "",
    ) -> None:
        self.src = src
        self.directory = directory
        self.run = run
        self.result = result
        # The stamp of the refresh request that waited when the turn started, or ''.
        self.requested = requested
        # When the turn asked the source worker which resources had changed.
        self.noticed_at = noticed_at
        self.config, _ = decode_worker_source(src)
        # Stored copies whose resource answered `unsupported` as their confirmation was
        # about to lapse.
        self.lapsing: list[_Copy] = []

    def _wait(self) -> timedelta:
        """How long a resource left without a copy waits before it is tried again."""
        interval = self.config.interval_seconds
        return timedelta(seconds=interval or settings.knowledge_source_acl_stale_seconds / 2)

    async def _standing(self, _: RequestedResource) -> ReaderStanding | None:
        # The owner's whole standing, read for every request: a SCIM deactivation or a
        # revocation mid-turn stops the next read and write, not only the listing.
        src = self.src
        if not await connected_accounts.worker_owner_standing(src):
            return None
        return ReaderStanding(src.owner_subject)

    async def _exchange(
        self, item: ResourceIdentity, *, content: bool
    ) -> WorkerReading | WorkerAccess:
        """One worker request for `item`, its authority resolved here and again after the
        reply (and, for a check, before it is sent too)."""
        src, directory = self.src, self.directory
        current = CurrentRead(
            RequestedResource(src.org, src.namespace, src.name, item.id),
            self._standing,
            directory.source,
            directory.connection,
            directory.enrollment,
            directory.worker_approval,
            directory.owner_standing,
            purpose="stored",
        )
        scope = await current.resolve()
        if scope.source_id != UUID(src.source_id) or scope.requester != src.owner_subject:
            raise sync.SourceGone(sync._cursor_of(src))
        channel = directory.worker(scope.worker_id)
        if channel is None:
            raise WorkerReadRefused("unavailable")
        if content:
            return await channel.copy(scope, require_current=current.resolve)
        return await channel.check_access(scope, require_current=current.resolve)

    async def _ask(self, item: ResourceIdentity, *, content: bool) -> WorkerReading | WorkerAccess:
        """`_exchange`, with a copy's place in the document bound reserved before it is sent,
        so the copies in flight at once never spend more than the bound has left, and given
        back when no document arrives."""
        if not content:
            return await self._exchange(item, content=False)
        self.run.left -= 1
        try:
            return await self._exchange(item, content=True)
        except BaseException:
            self.run.left += 1
            raise

    async def _write(self, copy: _Copy, reading: WorkerReading) -> bool:
        """Write `reading` as the copy; whether the stored text is now the worker's."""
        src, document = self.src, reading.document
        if copy.stored and copy.named and copy.entry.get("sha") == reading.content_sha256:
            return True  # the stored text is the worker's: nothing to write or embed again
        await require_current(src)
        item = {
            "id": resource_digest(copy.item.id),
            "name": document.title,
            "modifiedTime": document.revision or "",
        }
        try:
            written = await sync.write_document(
                src,
                item,
                copy.uri,
                document.text,
                ingested_format="worker",
                # What a search hit's `synced_from` names the copy by: the selected
                # resource's id and the link the worker gave, when a reader may be shown
                # it. No `source_worker_subject`: the owner's worker account reads the
                # copy and no worker subject uploads it, so the hit names no uploader.
                extra_metadata={
                    "content_sha256": reading.content_sha256,
                    "mime_type": document.mime_type,
                    "source_document_id": copy.item.id,
                    "source_link": display_link(document.source_link) or "",
                },
                permissions=access_list.AccessList(owner=src.owner_subject),
            )
        except (ChecksRequiredError, ValidationError) as e:
            # The store refuses this text, or a required regression suite holds it: an
            # older copy stays, its access confirmed.
            self.result.unconverted_for(f"write_refused:{e.to_detail().get('code') or 'invalid'}")
            if copy.stored:
                copy.entry[_REFUSED_AT] = datetime.now(UTC).isoformat()
            return False
        if not written:
            self.result.skipped += 1
            return False
        self.result.changed += 1
        if not copy.stored:
            copy.forget()
        copy.stored = copy.named = True
        copy.entry["sha"] = reading.content_sha256
        return True

    def _retry_later(self, copy: _Copy, asked: datetime, *, resource_word: bool) -> None:
        """A resource without a copy waits before it is read again, so the next turn reaches
        the others: its refresh interval after the resource's own answer (the upstream's
        denial, `unsupported`), half the stale window after any other refusal."""
        wait = self._wait() if resource_word else _stale() / 2
        copy.entry["retry_at"] = (asked + wait).isoformat()

    async def visit(self, copy: _Copy, now: datetime) -> None:
        """Copy or check one resource; a refusal that ends the turn fails its result."""
        due = copy.copy_due(self.config.interval_seconds, now) or copy.refresh_due(self.requested)
        content = due and self.run.left > 0
        if due and not content:
            # Out of the document bound: the copy waits for a pass with room, which the
            # turn says; a stored copy still has its access checked when that is due.
            self.result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_DOCUMENTS)
            if not copy.stored or not copy.check_due(now):
                return
        asked = datetime.now(UTC)
        try:
            answer = await self._ask(copy.item, content=content)
        except WorkerReadRefused as refusal:
            await self._refused(copy, refusal, asked, content=content)
            # A refusal in a turn a refusal ended is not taken as the resource's answer: the
            # request still owes it a read.
            self._refreshed(copy, content=content and self.result.status == "ok")
            return
        if isinstance(answer, WorkerReading):
            if copy.hinted:
                # The time is recorded for a read the worker answered, not for the notice.
                self.result.kind_state[HINTED_AT] = self.noticed_at
            if await self._write(copy, answer):
                copy.entry["copied_at"] = asked.isoformat()
                # The stored text is the worker's now.
                copy.entry.pop(_REFUSED_AT, None)
                copy.entry.pop("retry_at", None)
            elif not copy.stored:
                self._retry_later(copy, asked, resource_word=True)
        if copy.stored:
            copy.entry["verified_at"] = asked.isoformat()
        self._refreshed(copy, content=content)

    def _refreshed(self, copy: _Copy, *, content: bool) -> None:
        """The waiting refresh request has had its read of this resource's text, whatever
        the resource's answer was: recorded once the answer is applied, so the request
        reads it once."""
        if content and self.requested:
            copy.entry[_REFRESHED_FOR] = self.requested

    async def _authority_holds(self) -> bool:
        with sequential_reads():
            if await registered(self.src) is None:
                return False
        return await connected_accounts.worker_owner_standing(self.src) and await account_current(
            self.src, self.directory
        )

    async def retire_lapsing(self, copies: list[_Copy]) -> None:
        """Retire the copies whose resource the worker could not serve as their confirmation
        was about to lapse, so they do not hold back the listing of the others, while the
        owner's authority, read again, still holds. A copy goes only when another copy was
        confirmed after its own check fell due: it has failed every check since, so the
        failure is the resource's, not the upstream's or the worker's. The retired copy
        waits as a resource without a copy does."""
        if self.result.status != "ok":
            return  # a turn a refusal ended retires nothing and records no listing
        failing = [c for c in self.lapsing if _confirmed_since_due(c, copies)]
        if failing and self.run.budget.exhausted():
            self.result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
            return
        if not failing or not await self._authority_holds():
            return
        asked = datetime.now(UTC)
        # Each record names the lookup: the resource failed every check since its due.
        decided = document_removals.decided_for(self.src, "lookup")
        for page in itertools.batched(failing, document_removals.MAX_ADDRESSES):
            pass_context.check_stop()
            done = await sync.retire_page(
                self.src,
                [copy.uri for copy in page],
                cause="store_retired",
                decided=decided,
                pass_id=self.run.pass_id,
            )
            self.result.removed += len(done)
            for copy in page:
                copy.stored = False
                copy.forget()
                self._retry_later(copy, asked, resource_word=True)
                self.result.note = "copy_unconfirmable"

    async def _refused(
        self, copy: _Copy, refusal: WorkerReadRefused, asked: datetime, *, content: bool
    ) -> None:
        reason, result = refusal.reason, self.result
        if result.status != "ok":
            # A request in flight beside it already ended the turn: that refusal stands, the
            # copy stays unconfirmed for the next turn, and nothing is retired.
            if not copy.stored:
                upstream = reason == "denied" and refusal.upstream_access
                resource_word = reason == "unsupported" or upstream
                self._retry_later(copy, asked, resource_word=resource_word)
            return
        if reason == "denied":
            # Only the worker's report of the upstream's denial, under authority read again
            # just now, says the owner's account no longer reads the resource. A grant the
            # worker refused, Loom's own refusal (authority that changed meanwhile, a reply
            # that failed validation) and a worker that names no reason keep every copy.
            if not refusal.upstream_access or not await self._authority_holds():
                # Nothing is retired. A stored copy ends each turn it is checked in, and the
                # source's copies stay unserved until it answers or the source is removed.
                if not copy.stored:
                    self._retry_later(copy, asked, resource_word=False)
                if result.status == "ok":  # a peer may have ended the turn during the read
                    result.fail("denied", "denied")
                return
            if copy.stored and result.status != "ok":
                # The turn ended while this denial's authority was read again: keep the copy.
                return
            if copy.stored and await sync.retire_page(
                self.src,
                [copy.uri],
                cause="copy_expired",
                decided=document_removals.decided_for(self.src, "revocation"),
                pass_id=self.run.pass_id,
            ):
                result.removed += 1
            copy.stored = False
            copy.forget()
            self._retry_later(copy, asked, resource_word=True)
            return
        if reason == "unsupported" and not copy.stored:
            self._retry_later(copy, asked, resource_word=True)
            result.note = reason
            return
        # A timeout or unsupported answer keeps that copy unconfirmed and the others go on;
        # any other refusal ends the turn. A timeout may be the upstream's or the worker's,
        # not the resource's, so it never retires a copy.
        if reason in ("timeout", "unsupported"):
            result.complete = False
            result.note = reason
            if copy.stored and content and not copy.named:
                # The read for the keys went unanswered: the copy goes back to its access
                # checks. `unsupported` is the resource's answer, kept as a store refusal
                # is; a timeout may be the worker's, so the read is tried again later.
                if reason == "unsupported":
                    copy.entry[_REFUSED_AT] = asked.isoformat()
                else:
                    copy.entry["retry_at"] = (asked + _stale() / 2).isoformat()
            if not copy.stored:
                self._retry_later(copy, asked, resource_word=False)
            elif reason == "unsupported" and not copy.confirmed_within(_lapsing(), asked):
                self.lapsing.append(copy)
            return
        # Any other refusal ends the turn; a stored copy keeps the source's copies unserved
        # until it answers, which fails closed.
        if not copy.stored:
            self._retry_later(copy, asked, resource_word=False)
        result.fail(reason, reason)


async def _known_copies(
    src: KnowledgeSource, selected: tuple[ResourceIdentity, ...], recorded: dict[str, Any]
) -> list[_Copy]:
    """Each selected resource's copy. A copy's address is its source ID's and its resource's,
    and a replaced selection keeps the source ID, so a resource both selections hold keeps
    its copy and its entry. The copies of resources a replacement took out are not read
    here: the sweep retires them (`_sweep`)."""
    uris = [resource_uri(src.source_id, item.id) for item in selected]
    tag = source_id_tag(src.source_id)
    with sequential_reads():
        stored = await source_store.copies_at(src.org, src.mirror, tag, uris)
    copies = []
    for item, uri in zip(selected, uris, strict=True):
        raw = recorded.get(resource_digest(item.id))
        raw = raw if isinstance(raw, dict) else {}
        if uri in stored:
            entry = dict(raw)
        else:
            entry = {k: raw[k] for k in ("retry_at", _REFRESHED_FOR) if k in raw}
        copies.append(_Copy(item, uri, uri in stored, entry, stored.get(uri, False)))
    return copies


async def _sweep(
    src: KnowledgeSource,
    generation: int,
    selected: tuple[ResourceIdentity, ...],
    detail: dict[str, Any],
    run: sync.Pass,
    result: sync.TurnResult,
) -> None:
    """Retire the copies the selection no longer holds, once per replaced selection: every
    live copy the sync wrote under the source's tag whose address is not a selected
    resource's. It asks the worker nothing and spends no place in the document bound. A
    first generation's selection was never replaced, so it is never swept. Out of time,
    the sweep stops and records nothing, so the next turn lists the copies again; only a
    sweep that reached the end records its generation. It retires a page at a time,
    each record naming the scope change."""
    if generation <= 1 or detail.get(_SWEPT) == generation:
        return
    held = {resource_uri(src.source_id, item.id) for item in selected}
    with sequential_reads():
        stored = await source_store.source_revisions(
            src.org, src.mirror, source_id_tag(src.source_id), searchable_only=False
        )
    dropped = [copy["source_uri"] for copy in stored if copy["source_uri"] not in held]
    decided = document_removals.decided_for(src, "scope_change")
    for page in itertools.batched(dropped, SWEEP_PAGE):
        if run.budget.exhausted():
            result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
            return
        await require_current(src)
        pass_context.check_stop()
        done = await sync.retire_page(
            src, page, cause="store_retired", decided=decided, pass_id=run.pass_id
        )
        result.removed += len(done)
    result.kind_state[_SWEPT] = generation


def _account(src: KnowledgeSource, config: WorkerSourceConfig) -> WorkerAccountScope:
    """The owner's account a registration reads through, as its row names it."""
    return WorkerAccountScope(
        worker_id=config.worker_id,
        org=src.org,
        namespace=src.namespace,
        requester=src.owner_subject,
        connection_id=config.owner_connection_id,
        connection_generation=config.owner_connection_generation,
        profile_digest=config.profile_digest,
        approval_generation=config.approval_generation,
    )


async def _noticed(
    src: KnowledgeSource,
    config: WorkerSourceConfig,
    selected: tuple[ResourceIdentity, ...],
    run: sync.Pass,
) -> frozenset[str]:
    """The ids the upstream server named as changed since this registration's last
    answered watch call; empty for a registration that is not `selected_refresh`, at a
    pass interval no lease outlasts, when a check a read needs does not hold (no call is
    made, and the turn decides what that means where it reads the authority itself),
    after any refusal, and from a worker that does not watch. The answer says whether the
    server's resource list changed too: a registration's selection is fixed, so that is
    read for its type and dropped."""
    if config.mode != "selected_refresh" or config.worker_id in run.unwatched:
        return frozenset()
    # From a pass interval of the worker's longest lease on, the lease has passed and the
    # worker has forgotten the source, with what it heard, by the next turn: a call would
    # start a new watch and answer no notice, so none is sent.
    if settings.knowledge_source_sync_interval_seconds >= _MAX_WATCH_LEASE_S:
        return frozenset()
    directory = current_directory()
    if directory is None or not await _watchable(src, directory):
        return frozenset()
    channel = directory.worker(config.worker_id)
    if channel is None:
        return frozenset()

    async def current() -> WorkerAccountScope:
        with sequential_reads():
            fresh = await registered(src)
        if fresh is None or not await _watchable(fresh, directory):
            raise WorkerReadRefused("denied")
        return _account(fresh, decode_worker_source(fresh)[0])

    # Twice the pass interval, so the worker is still watching at the next turn.
    lease = min(2 * settings.knowledge_source_sync_interval_seconds, _MAX_WATCH_LEASE_S)
    try:
        answer = await channel.watch(
            _account(src, config),
            source_id=UUID(src.source_id),
            selection_generation=config.selection_generation,
            ids=tuple(item.id for item in selected),
            lease_seconds=lease,
            require_current=current,
        )
    except WorkerReadRefused as refusal:
        if refusal.unanswered:
            run.unwatched.add(config.worker_id)
        return frozenset()
    return frozenset(answer.changed)


async def _watchable(src: KnowledgeSource, directory: LiveSourceDirectory) -> bool:
    """Whether the authority a read of `src` needs holds: the collection's approval and
    the owner's worker account are current, and the owner's standing holds."""
    current = await account_current(src, directory)
    return current and await connected_accounts.worker_owner_standing(src)


async def turn(src: KnowledgeSource, state: dict[str, str], run: sync.Pass) -> sync.TurnResult:
    """Copy or check the resources that are due, then vouch for the stored copies."""
    await require_current(src)
    mirror = await mirrors.ensure_mirror(
        src.org, src.namespace, still_current=functools.partial(require_current, src)
    )
    src = dataclasses.replace(src, mirror=mirror)
    result = sync.TurnResult(mirror=mirror, full=True)
    detail = json_object((await sync.mirror_state(src, mirror)).get("detail", ""))
    # The refresh request the turn started with, which its end clears by this stamp.
    requested = str(json_object(state.get("detail", "")).get("requested_at") or "")
    async with private_sync.mirror_costs(src.org, mirror, sync.WORKER, source_id=src.source_id):
        set_worker_identity(sync.WORKER, org=src.org, namespace=mirror)
        await _sync_copies(src, detail, run, result, requested=requested)
    return result


async def _sync_copies(
    src: KnowledgeSource,
    detail: dict[str, Any],
    run: sync.Pass,
    result: sync.TurnResult,
    *,
    requested: str = "",
) -> None:
    config, selected = decode_worker_source(src)
    await _sweep(src, config.selection_generation, selected, detail, run, result)
    recorded = detail.get(WORKER_COPIES)
    copies = await _known_copies(src, selected, recorded if isinstance(recorded, dict) else {})
    listed = str(detail.get(_LISTED) or "")
    result.kind_state[_LISTED] = listed
    _keep(result, copies)
    noticed_at = sync._now_iso()
    noticed = await _noticed(src, config, selected, run)
    for copy in copies:
        # An id outside the selection names no copy and is ignored.
        copy.hinted = copy.item.id in noticed
    now = datetime.now(UTC)
    due = [
        c
        for c in copies
        if c.copy_due(config.interval_seconds, now)
        or c.refresh_due(requested)
        or (c.stored and c.check_due(now))
    ]
    oldest = _oldest_confirmation(copies)
    if not due and oldest is not None and oldest.isoformat() == listed:
        return  # every copy was confirmed lately, and the listing says so
    directory = current_directory()
    if directory is None:
        result.fail("unavailable", "unavailable")
        return
    held = await authority(src, directory)
    if held == "gone":
        await _end_registration(src, directory)
    if held == "unserved":
        # This process's routes file does not provision the profile: an operator's matter.
        result.fail("unavailable", "unavailable")
        return
    # A revoked account keeps the registration and every copy, unserved, until the
    # source is retired; its turn fails on every pass, which is no failure of the pass.
    result.owner_revoked = held == "revoked"
    if result.owner_revoked or not await connected_accounts.worker_owner_standing(src):
        result.fail("owner_unavailable", "owner_unavailable")
        return
    work = _Turn(src, directory, run, result, requested, noticed_at)
    await _visit_due(work, due, now)
    await work.retire_lapsing(copies)
    _keep(result, copies)
    await _vouch(src, directory, copies, run, result)


async def _visit_due(work: _Turn, due: list[_Copy], now: datetime) -> None:
    """Visit the due resources, `knowledge_source_worker_copy_concurrency` at once. Once a
    request ends the turn, raises, or the pass is out of time or stopped, no new one starts;
    those in flight finish and their answers apply before the turn goes on or the error is
    raised. After a stop they write nothing: each write and retirement checks it first."""
    visits = InFlight(settings.knowledge_source_worker_copy_concurrency)
    await visits.run(functools.partial(_start_due, work, due, now))


async def _start_due(work: _Turn, due: list[_Copy], now: datetime, visits: InFlight) -> None:
    # Every resource without a copy first, then the stored copies the server named as
    # changed, then the other stored copies by oldest confirmation, so a turn the bound
    # cuts reads the named ones first and leaves the newest confirmations for later.
    due.sort(
        key=lambda c: (c.stored, c.stored and not c.hinted, str(c.entry.get("verified_at") or ""))
    )
    result = work.result
    for copy in due:
        await visits.room()
        if result.status != "ok" or visits.error is not None:
            return
        if work.run.budget.exhausted():
            result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
            return
        pass_context.check_stop()
        result.documents_seen += 1
        visits.start(work.visit(copy, now))


def _keep(result: sync.TurnResult, copies: list[_Copy]) -> None:
    result.kind_state[WORKER_COPIES] = {
        resource_digest(c.item.id): c.entry for c in copies if c.entry
    }


async def _vouch(
    src: KnowledgeSource,
    directory: LiveSourceDirectory,
    copies: list[_Copy],
    run: sync.Pass,
    result: sync.TurnResult,
) -> None:
    """Record the listing at the oldest confirmation of the stored copies, once each is
    written and the owner's authority still holds. A turn that failed records nothing."""
    oldest = _oldest_confirmation(copies)
    if oldest is None or result.status != "ok" or oldest.isoformat() == result.kind_state[_LISTED]:
        return
    if run.budget.exhausted():
        # Out of time before the listing: say so.
        result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
        return
    if await documents.publications_owed(src.org, src.mirror, mirror_uri_suffix(src.source_id)):
        return
    await require_current(src)
    standing = await connected_accounts.worker_owner_standing(src)
    if not standing or not await account_current(src, directory):
        result.fail("owner_unavailable", "owner_unavailable")
        return
    pass_context.check_stop()
    await mirror_store.record_listing(src.org, src.mirror, src.source_id, src.name, oldest)
    result.kind_state[_LISTED] = oldest.isoformat()
