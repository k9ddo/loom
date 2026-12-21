"""A mirrored folder-store source's turn: every listing is a full one (no
`modified_after`), and each file is written into the namespace's mirror with the
permission list the store gives it (docs/architecture/document-sources.md, The mirror;
Every complete listing reads the lists again).

The turn first brings every stored copy's list to what the store says now: the list of
the file listed at its address, or `unread` for a copy a whole listing does not have
there. A copy behind its file's revision takes only the entries both lists hold: its
text was shared under that list, and the content write widens it. A changed list is
written as a new row over the stored one that keeps its chunks, so nothing is embedded
again, and the same list writes nothing. The reads stop at half of what is left of the
mirrors' share when they start, never at the document bound, and what was read is
written. Then each new or changed file is fetched and written with its list, as a folder
turn writes (a mirrored copy is never converted again for the pictures its stored text
holds, as a folder turn does on a full listing), and at the full interval a copy whose
file is gone is retired on the store's word. The listing row lands once every stored
copy's list was brought up to date by a listing that searched everything.

A source with more files lacking a list than a turn can read goes on from a cursor in the
next turn, and the row of that cycle carries the start of the turn that began it. The
turn's state (that cursor, its waits, counts and error) is under the mirror and the
source's id, the namespace row keeping only the request, status and time. Its model
calls are attributed to the mirror."""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from operator import itemgetter
from typing import Any, Literal

from server.clients import gdrive
from server.clients._checked_access import Credential
from server.code.app.index.pass_budget import PassBudget
from server.core.ch import sequential_reads
from server.core.pg_lease import PublicationPending
from server.knowledge.app import (
    document_effects,
    document_gate,
    mirrors,
    private_sync,
    source_claims,
)
from server.knowledge.app import source_gdrive_items as gdrive_items
from server.knowledge.app import source_sync as sync
from server.knowledge.app.document_effects import WriteContext
from server.knowledge.domain import access_list
from server.knowledge.domain.sources import (
    KnowledgeSource,
    home,
    json_object,
    mirror_uri,
    mirror_uri_suffix,
)
from server.knowledge.store import documents
from server.knowledge.store import mirrors as mirror_store
from server.knowledge.store import sources as store
from server.workers import pass_context
from server.workers.status import set_worker_identity

# Seconds between two files' permission reads: ten a second stay well under the store's
# per-user rate limit.
PERMISSIONS_PACE_S = 0.1  # not a setting: the store's limit, the same on every deployment
# Why a listing row waits on a publication: one owed passes, one parked needs an operator.
_HELD_BACK = {
    "owed": "publication: a write is not in ClickHouse yet",
    "parked": "publication: a write is parked; see the knowledge delivery backlog",
}
# List rewrites read and written in one round trip each.
REWRITE_BATCH = 100  # not a setting: a bound on one statement's size
_ROUTE = "knowledge.source.sync"
# Why a changed list was left as it was for the next turn to write.
_Unwritten = Literal["not_ours", "busy"]
_UNWRITTEN: dict[_Unwritten, str] = {
    "not_ours": "permissions: a stored copy is not this source's to write",
    "busy": "permissions: another write held a stored copy; its list is written next turn",
}


def unwritten_note(unwritten: set[_Unwritten]) -> str:
    """What a turn records for the lists `write_lists` left as they were."""
    return "; ".join(_UNWRITTEN[reason] for reason in sorted(unwritten))


async def turn(src: KnowledgeSource, state: dict[str, str], run: sync.Pass) -> sync.TurnResult:
    """List every file of a mirrored source, bring every stored copy's list up to date,
    then write its new and changed files and retire the gone ones. `state` is the
    namespace row, which holds only the source's sync request; the turn's own state is
    under the mirror (`sync.mirror_state`)."""
    asked = json_object(state.get("detail", ""))
    known = await mirrors.live_mirror(src.org, src.namespace)
    detail = await own_state(src, known, asked)
    result = sync.TurnResult()
    # Every listing is a full one; `full` is the periodic full interval, which gives
    # each given-up file its one more try.
    result.full = bool(detail.get("full")) or sync.full_due(detail)
    sync.start_waits(result, detail)
    started = datetime.now(UTC)
    opened = await sync.open_listing(src, result, run, fields=gdrive.LISTED_WITH_PERMISSIONS)
    if opened is None:
        return result
    current = functools.partial(sync.require_current, src)
    mirror = await mirrors.ensure_mirror(src.org, src.namespace, still_current=current)
    if mirror != known:  # a new mirror: nothing the old state says is about it
        detail = await own_state(src, "", asked)
        result.full = bool(detail.get("full")) or sync.full_due(detail)
        sync.start_waits(result, detail)
    result.mirror = mirror
    src = dataclasses.replace(src, mirror=mirror)
    async with private_sync.mirror_costs(src.org, mirror, sync.WORKER, source_id=src.source_id):
        set_worker_identity(sync.WORKER, org=src.org, namespace=mirror)
        await _in_mirror(src, opened, detail, started, run, result)
    return result


async def own_state(src: KnowledgeSource, mirror: str, asked: dict[str, Any]) -> dict[str, Any]:
    """The turn's state from under `mirror` ({} without one), with the namespace row's
    sync request."""
    own = json_object((await sync.mirror_state(src, mirror)).get("detail", "")) if mirror else {}
    return own | {k: asked[k] for k in ("requested_at", "full") if k in asked}


async def _in_mirror(
    src: KnowledgeSource,
    opened: tuple[Credential, gdrive_items.Listing, list[dict[str, Any]]],
    detail: dict[str, Any],
    started: datetime,
    run: sync.Pass,
    result: sync.TurnResult,
) -> None:
    token, listing, files = opened
    if result.complete and not listing.walk_cut:
        listed_ids = {str(f["id"]) for f in files}
        result.waits = {k: v for k, v in result.waits.items() if k in listed_ids}
    # The listed files by the address their copy is stored at.
    listed = {u: f for f in files if (u := _address(src, f)).startswith("https://")}
    whole = listing.whole and not listing.lost_item
    # A head whose row ClickHouse does not have yet is not among the copies read, so one
    # owed when they are read leaves the listing vouching for nothing.
    suffix = mirror_uri_suffix(src.source_id)
    owed = await documents.publications_owed(src.org, src.mirror, suffix)
    with sequential_reads():  # a replica behind the last turn would show an older list
        copies = await store.every_copy(src.org, *home(src))
    cycle = ListsCycle.of(detail)
    try:
        all_written, stopped_at = await _refresh_lists(
            src, token, cycle.rotated(copies, itemgetter("source_uri")), listed, whole, run, result
        )
    except _Refused:
        return  # the store refused the account: nothing more is read or written
    lists_good = all_written and whole
    vouched = cycle.advance(started, stopped_at, result) if lists_good else None
    stored = sync.index_with_room(result, copies)
    try:
        for f in files:
            read_access = functools.partial(_source_access, src, token, f, result)
            prior = stored.get(str(f["id"]))
            uri = _address(src, f)
            if not await sync.sync_file(
                src, token, f, uri, prior, run, result, read_access=read_access
            ):
                break
    except _Refused:
        pass  # every stored list is written: the listing row may still land
    # As in a folder turn, only a turn at the full interval looks up what the listing no
    # longer has: such a copy already reads `unread`, so the wait costs nothing.
    if result.full and result.complete:
        gone = functools.partial(sync.file_gone, token, listing=listing, turn=result)
        by_id = {str(f["id"]): uri for uri, f in listed.items()}
        await sync.retire_absent(src, by_id, gone, run, result)
    if lists_good:
        await write_listing(src, cycle, result, owed=owed, vouched=vouched)


async def write_listing(
    src: KnowledgeSource,
    cycle: ListsCycle,
    result: sync.TurnResult,
    *,
    owed: str,
    vouched: datetime | None,
) -> None:
    """Write the listing row with `vouched`, the start the turn's list reads vouch for,
    unless a publication was owed when the copies were read (`owed`, from
    `documents.publications_owed`) or is now: a copy whose head was owed was not among
    those read and kept its list, so the row and the cycle stay as they were."""
    # Parked at the end outranks owed at the read (that head was not among the copies).
    suffix = mirror_uri_suffix(src.source_id)
    held_back = await documents.publications_owed(src.org, src.mirror, suffix) or owed
    if held_back:
        cycle.keep(result)  # the lists read count for nothing: the cycle stays as it was
        why = _HELD_BACK[held_back]
        if result.error:  # the state shows the error alone: the note goes with it
            result.error = f"{why}; {result.error}"
        else:
            note(result, why, first=True)
        return
    if vouched is None:
        return  # the cycle goes on from its cursor in the next turn
    pass_context.check_stop()
    await sync.require_current(src)  # an erasure since the last write lands no row
    async with sync.publication_guard(src):
        await mirror_store.record_listing(src.org, src.mirror, src.source_id, src.name, vouched)


@dataclasses.dataclass(frozen=True)
class ListsCycle:
    """Where the lists' reads stand across turns: a source with more lists to read than
    one turn can read goes on from `cursor` (a copy's address, or a chat channel's id)
    in the next, and the cycle's listing row carries `since`, the start of the turn that
    began it."""

    cursor: str
    since: str

    @classmethod
    def of(cls, detail: dict[str, Any]) -> ListsCycle:
        cursor, since = str(detail.get("lists_cursor") or ""), str(detail.get("lists_since") or "")
        return cls(cursor, since) if cursor and since else cls("", "")

    def rotated[T](self, items: Sequence[T], key: Callable[[T], str]) -> list[T]:
        """The items from the cursor on, then those before it (they are in `key`
        order)."""
        return [i for i in items if key(i) >= self.cursor] + [
            i for i in items if key(i) < self.cursor
        ]

    def advance(
        self, started: datetime, stopped_at: str | None, result: sync.TurnResult
    ) -> datetime | None:
        """Record where the next turn goes on, and return the start a listing row
        may carry: this turn's when it read every list, the cycle's when it read the
        rest of the cycle's, else None."""
        start = started.isoformat()
        if stopped_at is None:
            nxt, vouched = ListsCycle("", ""), started
        elif self.cursor and stopped_at < self.cursor:  # past the wrap: the cycle is done
            nxt, vouched = ListsCycle(stopped_at, start), datetime.fromisoformat(self.since)
        else:
            nxt, vouched = ListsCycle(stopped_at, self.since or start), None
        nxt.keep(result)
        return vouched

    def keep(self, result: sync.TurnResult) -> None:
        result.kind_state.update(lists_cursor=self.cursor, lists_since=self.since)


def _address(src: KnowledgeSource, f: dict[str, Any]) -> str:
    return mirror_uri(sync.source_uri_of(f), src.source_id)


class _Refused(Exception):
    """The store refused the account a permission read (a rate limit, a refused
    credential); the turn's status says which."""


def note(result: sync.TurnResult, text: str, *, first: bool = False) -> None:
    """Add `text` to the turn's note once, however many files or lists it was for;
    `first` puts it ahead of the rest, so the state's 200-character cut keeps it."""
    if text not in result.note:
        notes = [text, result.note] if first else [result.note, text]
        result.note = "; ".join(filter(None, notes))


async def _refresh_lists(
    src: KnowledgeSource,
    token: Credential,
    copies: list[dict[str, str]],
    listed: dict[str, dict[str, Any]],
    whole: bool,
    run: sync.Pass,
    result: sync.TurnResult,
) -> tuple[bool, str | None]:
    """Rewrite each stored copy's list to the store's, in the order given, compared
    with the one the storage authority holds and written a batch at a time. Whether
    every changed list was written (a copy not this source's keeps its own, and one
    another write held keeps its old one for the next turn), and the first copy whose
    list the lists' half of the share left unread, None when there was none."""
    all_written = True
    stopped_at: str | None = None
    # Half of what is left of the leg, so the new and changed files still get time.
    now = time.monotonic()
    lists_budget = PassBudget(now, now + max(0.0, run.budget.stop_after - now) / 2)
    for start in range(0, len(copies), REWRITE_BATCH):
        batch = copies[start : start + REWRITE_BATCH]
        held = {c["source_uri"]: c["access_json"] for c in batch}
        revision = {c["source_uri"]: c["source_revision"] for c in batch}
        held |= await documents.committed_lists(src.org, src.mirror, list(held))
        changed: dict[str, access_list.AccessList] = {}
        try:
            for uri in held:
                f = listed.get(uri)
                if f is None and not whole:
                    continue  # an incomplete search may have missed it: it keeps its list
                if f is not None and "permissions" not in f and lists_budget.exhausted():
                    # Past the lists' half of the share no list is read, but every one
                    # that needs no read is still compared; this one keeps its list. The
                    # cursor carries the cut, so the turn stays complete: retirement and
                    # the full interval do not wait on a source's lists fitting one turn.
                    stopped_at = stopped_at or uri
                    continue
                access = (
                    access_list.UNREAD if f is None else await _source_access(src, token, f, result)
                )
                stored = access_list.from_json(held[uri])
                if f is not None and revision[uri] != str(f.get("modifiedTime") or ""):
                    # The copy is behind the file: its text was shared under the old
                    # list, so only a narrowing reaches it; the content write widens.
                    access = access_list.common(stored, access)
                if stored != access:
                    changed[uri] = access
        except _Refused:
            await write_lists(src, changed)  # what was read is written all the same
            raise
        if unwritten := await write_lists(src, changed):
            # A listing must not vouch for a list it could not write; later batches go on.
            note(result, unwritten_note(unwritten))
            all_written = False
    if stopped_at is not None:
        note(result, "permissions: the lists go on from a cursor next turn")
    return all_written, stopped_at


async def _source_access(
    src: KnowledgeSource, token: Credential, f: dict[str, Any], result: sync.TurnResult
) -> access_list.AccessList:
    access = await _file_access(token, f, result)
    if src.credential_mode != "connected":
        return access
    return access_list.owned_by(access, src.owner_subject)


async def _file_access(
    token: Credential, f: dict[str, Any], result: sync.TurnResult
) -> access_list.AccessList:
    """The file's permission list. The listing leaves it out for a shared drive's files
    and for one the account may not share, so it is read then and kept on `f`. A file
    the store will not say for, or whose read failed, reads `unread`. _Refused when the
    store refused the account."""
    if "permissions" not in f:
        pass_context.check_stop()
        try:
            f["permissions"] = await gdrive.file_permissions(token, str(f["id"]))
        except (gdrive.RateLimited, gdrive.CredentialRefused) as e:
            sync.vendor_failure(result, e)
            raise _Refused from e
        except gdrive.VendorError:
            f["permissions"] = None  # read again next turn
            note(result, "permissions: a file's list could not be read")
        else:
            if f["permissions"] is None:  # a 403 (a Viewer account) or a file gone since
                note(result, "permissions: the store gave no list for a file")
        await asyncio.sleep(PERMISSIONS_PACE_S)
    return access_list.from_drive_permissions(f.get("permissions"))


async def write_lists(
    src: KnowledgeSource, lists: dict[str, access_list.AccessList]
) -> set[_Unwritten]:
    """Write each stored document's new list as a new row with everything else as it
    was: its chunks are kept, so nothing is embedded again. The rows are read and
    written under the documents' claims, held together. Answers why some lists stay
    as they were for the next turn to write, none when every one was written:
    `not_ours` when a document is no longer this source's (a guard: this turn is its
    addresses' only writer), `busy` when another write held a document's claim."""
    # not served: a write's prior row; the write serves no text
    if not lists:
        return set()
    if len(lists) > REWRITE_BATCH:
        items = list(lists.items())
        unwritten: set[_Unwritten] = set()
        for start in range(0, len(items), REWRITE_BATCH):
            unwritten |= await write_lists(src, dict(items[start : start + REWRITE_BATCH]))
        return unwritten
    pass_context.check_stop()
    async with source_claims.claim_sources(src.org, src.mirror, list(lists)) as held:
        if not held:
            return {"busy"}
        with sequential_reads():  # a replica behind the last write would carry old content
            found = await documents.get_many_by_uris(src.org, src.mirror, list(lists))
        docs = [d for d in found if sync.ours(src, d)]
        if docs:
            await _rewrite_lists(src, docs, lists)
    return set() if len(docs) == len(found) else {"not_ours"}


async def _rewrite_lists(
    src: KnowledgeSource,
    docs: list[documents.DocumentRow],
    lists: dict[str, access_list.AccessList],
) -> None:
    """Each of `docs` again with its new list, over itself, in one commit, and their
    effects once the rows are in."""
    await sync.require_current(src)
    rows = [
        documents.build_document_row(
            d,
            version=documents.version_past(d.version),
            access_json=access_list.to_json(lists[d.source_uri]),
        )
        for d in docs
    ]
    # Each row holds its head's title and text, so the read admits every one.
    admission = await document_gate.admit(
        src.org, src.mirror, [(str(r["source_uri"]), str(r["content_sha256"])) for r in rows]
    )
    async with sync.publication_guard(src):
        try:
            await documents.insert_many(
                rows, admission=admission, over={d.source_uri: d.version for d in docs}
            )
        except PublicationPending:  # committed; the worker publishes it
            return
    await document_effects.after_publish_many(
        [
            WriteContext.stored(r, route=_ROUTE, actor=str(r["actor"]), prior=d)
            for r, d in zip(rows, docs, strict=True)
        ]
    )


__all__ = [
    "PERMISSIONS_PACE_S",
    "REWRITE_BATCH",
    "ListsCycle",
    "note",
    "own_state",
    "turn",
    "unwritten_note",
    "write_listing",
    "write_lists",
]
