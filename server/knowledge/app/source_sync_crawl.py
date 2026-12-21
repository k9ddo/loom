"""A complete Workspace union precedes every content, ACL and membership publication."""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import itertools
from datetime import UTC, datetime
from typing import Any

from server.clients import gdrive
from server.clients._checked_access import CheckedAccess
from server.clients._vendor import VendorError
from server.core.ch import sequential_reads, set_query_tag
from server.knowledge.app import crawl_authority, document_removals, mirrors, private_sync
from server.knowledge.app import source_gdrive_items as items
from server.knowledge.app import source_sync as sync
from server.knowledge.app import source_sync_mirror as mirror_sync
from server.knowledge.domain import access_list
from server.knowledge.domain.source_crawl import Expansion, File, Union, UnionTooLarge
from server.knowledge.domain.sources import (
    CUT_TIME,
    KnowledgeSource,
    home,
    json_object,
    mirror_uri,
    mirror_uri_suffix,
)
from server.knowledge.store import crawl_publication, documents
from server.knowledge.store import mirrors as mirror_store
from server.knowledge.store import sources as store
from server.settings import settings
from server.workers import pass_context

# The time the checks closing a cut turn and its listing guard need past the pass's budget.
_CLOSE_S = 30.0  # not a setting: a fixed margin for the turn's own closing checks
# The part of that margin the listing guard and the closing checks keep from the
# retirements a complete listing confirmed, which may run past the budget.
_LISTING_S = 20.0  # not a setting: a fixed share of the closing margin


async def observe(
    authority: crawl_authority.Authority,
    run: sync.Pass,
    *,
    maximum_files: int,
    observations: dict[str, items.Listing],
    result: sync.TurnResult,
) -> tuple[Expansion, tuple[File, ...]]:
    """No partial person's listing, membership or ACL reaches persistent storage."""
    source = authority.source
    expansion = await authority.prepare()
    union = Union(expansion, maximum_files)
    # A file's permission list is the file's, not the reader's: one good read of a revision
    # serves every person whose listing reaches that revision; a failed read is tried
    # again for the next person.
    permissions_of: dict[tuple[str, str], Any] = {}
    for person in expansion.people:
        if run.budget.exhausted():
            raise TimeoutError("crawl union exceeds the pass budget")
        token = await authority.drive(person)
        listing = await items.list_items(
            token,
            source.items,
            source.config.get("include", []),
            fields=gdrive.CRAWL_LISTED,
            out_of_time=run.budget.exhausted,
            limit=maximum_files,
        )
        await token.check()
        if listing.ran_out:
            raise TimeoutError("crawl union exceeds the pass budget")
        # A crawl publishes only a whole union, so a listing the store could not search
        # whole, one that cut its walk, or one whose item listed nothing stops the turn.
        if not listing.whole or listing.lost_item or listing.walk_cut:
            raise ValueError("crawl listing is incomplete")
        for note in listing.notes:
            mirror_sync._note(result, note)
        if not await sync._items_visible(token, source.items, result, run.budget.exhausted):
            if sync.TurnMark.PASS_BOUND in result.marks:
                raise TimeoutError("crawl union exceeds the pass budget")
            raise VendorError("crawl selected items unavailable")
        if not result.complete:
            raise VendorError("crawl selected items unavailable")
        observations[person.id] = listing
        union.admit(listing.files)
        await _read_permissions(token, listing.files, permissions_of, run, result)
        union.add(person, listing.files)
    await authority.validate()
    files = union.complete()
    addresses = {sync.source_uri_of(file.metadata) for file in files}
    if len(addresses) != len(files) or any(not uri.startswith("https://") for uri in addresses):
        raise ValueError("crawl file address is unavailable or ambiguous")
    return expansion, files


async def _read_permissions(
    token: CheckedAccess,
    files: list[dict[str, Any]],
    permissions_of: dict[tuple[str, str], Any],
    run: sync.Pass,
    result: sync.TurnResult,
) -> None:
    """Fill each listed file's missing permission list, paced and budgeted. One good read
    of a revision serves every later person who lists it; a failed read reads `unread`
    and is tried again for the next person; a rate limit or refusal fails the turn."""
    for file in files:
        file_id = str(file["id"])
        seen = (file_id, str(file.get("modifiedTime") or ""))
        if "permissions" in file:
            # A list the listing carried (a sharer's) serves the readers who list it later.
            if file["permissions"] is not None and permissions_of.get(seen) is None:
                permissions_of[seen] = file["permissions"]
            continue
        if permissions_of.get(seen) is not None:
            file["permissions"] = permissions_of[seen]
            continue
        if run.budget.exhausted():
            raise TimeoutError("crawl union exceeds the pass budget")
        try:
            file["permissions"] = await gdrive.file_permissions(token, file_id)
        except (gdrive.RateLimited, gdrive.CredentialRefused):
            raise
        except gdrive.VendorError:
            file["permissions"] = None
            mirror_sync._note(result, "permissions: a file's list could not be read")
        permissions_of[seen] = file["permissions"]
        await token.check()
        await asyncio.sleep(mirror_sync.PERMISSIONS_PACE_S)


async def turn(
    source: KnowledgeSource,
    state: dict[str, str],
    run: sync.Pass,
) -> sync.TurnResult:
    """Publish only a complete observation under the exact retained registration."""
    set_query_tag("knowledge.crawl.sync")
    # The pass stops new work at its budget; the authority lasts a little longer, so the
    # checks that close a cut turn and its listing guard still run.
    authority = await crawl_authority.resolve(
        source,
        deadline=run.budget.stop_after + _CLOSE_S,
        bounds=crawl_authority.configured_bounds(),
    )
    asked = json_object(state.get("detail", ""))
    known = await mirrors.live_mirror(source.org, source.namespace)
    detail = await mirror_sync._own_state(source, known, asked)
    result = sync.TurnResult(full=bool(detail.get("full")) or sync.full_due(detail))
    sync.start_waits(result, detail)
    observations: dict[str, items.Listing] = {}
    started = datetime.now(UTC)
    try:
        expansion, files = await observe(
            authority,
            run,
            maximum_files=settings.knowledge_crawl_max_files,
            observations=observations,
            result=result,
        )
    except TimeoutError:
        # The pass ran out before every person was listed: nothing is published and the
        # next pass lists again.
        result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
        return result
    except VendorError as e:
        # A rate limit or refused credential reads as the folder turn reports it.
        sync.vendor_failure(result, e)
        return result
    except UnionTooLarge:
        # Each listing fit, but together they reach more files than the crawl's bound.
        result.fail("failed", "crawl union exceeds its file bound")
        return result
    except ValueError:
        result.fail("failed", "crawl observation incomplete")
        return result
    async with authority.using(expansion.people):
        mirror = await mirrors.ensure_mirror(
            source.org,
            source.namespace,
            still_current=functools.partial(sync.require_current, source),
        )
        if mirror != known:
            detail = await mirror_sync._own_state(source, "", asked)
            result.full = bool(detail.get("full")) or sync.full_due(detail)
            sync.start_waits(result, detail)
        source = dataclasses.replace(source, mirror=mirror)
        result.mirror = mirror
        async with private_sync.mirror_costs(source.org, mirror, sync.WORKER):
            await _publish(
                source,
                authority,
                expansion,
                files,
                observations,
                started,
                run,
                result,
            )
    return result


def _changed_lists(
    copies: list[dict[str, Any]], listed: dict[str, File], held: dict[str, str]
) -> dict[str, access_list.AccessList]:
    """Each copy's list this turn, only where it differs from the one held (`held`: each
    address's stored list as the storage authority has it): an unlisted copy reads
    `unread`, and a changed file keeps only the readers both revisions had."""
    by_uri = {copy["source_uri"]: copy for copy in copies}
    wanted = {uri: access_list.UNREAD for uri in by_uri}
    for uri, file in listed.items():
        permissions = file.access
        previous = by_uri.get(uri)
        if previous is not None and previous["source_revision"] != str(
            file.metadata.get("modifiedTime") or ""
        ):
            permissions = access_list.common(access_list.from_json(held[uri]), permissions)
        wanted[uri] = permissions
    return {
        uri: access
        for uri, access in wanted.items()
        if uri not in held or access_list.from_json(held[uri]) != access
    }


async def _permissions(file: File) -> access_list.AccessList:
    return file.access


async def _publish(
    source: KnowledgeSource,
    authority: crawl_authority.Authority,
    expansion: Expansion,
    files: tuple[File, ...],
    observations: dict[str, items.Listing],
    started: datetime,
    run: sync.Pass,
    result: sync.TurnResult,
) -> None:
    result.documents_seen = len(files)
    # A head ClickHouse does not have yet is not among the copies read, so one owed when
    # they are read leaves the listing vouching for nothing.
    suffix = mirror_uri_suffix(source.source_id)
    owed = await documents.publications_owed(source.org, source.mirror, suffix)
    with sequential_reads():
        copies = await store.every_copy(source.org, *home(source))
    stored = sync.index_with_room(result, copies)
    people = {person.id: person for person in expansion.people}
    # Newest first, as a folder turn writes (`sync.newest_first`): a turn cut at its bound
    # leaves the oldest.
    by_revision = sorted(files, key=lambda f: sync.listed_revision(f.metadata), reverse=True)
    listed = {
        mirror_uri(sync.source_uri_of(file.metadata), source.source_id): file
        for file in by_revision
    }
    # Narrow every old ACL before fresh content or a complete-listing proof can land,
    # against the list the storage authority holds, a commit not yet published included.
    held = {copy["source_uri"]: copy["access_json"] for copy in copies}
    held |= await documents.committed_lists(source.org, source.mirror, list(held))
    if unwritten := await mirror_sync._write_lists(source, _changed_lists(copies, listed, held)):
        result.fail("failed", mirror_sync.unwritten_note(unwritten))
        return
    for uri, file in listed.items():
        prior = stored.get(file.id)
        if (
            prior is not None
            and prior["source_revision"] == str(file.metadata.get("modifiedTime") or "")
            and prior["source_uri"] == uri
        ):
            # Unchanged: `sync_item` would skip it, so it needs no checkout or Drive grant.
            result.waits.pop(file.id, None)
            continue
        selected = tuple(people[person_id] for person_id in file.presenters)
        async with authority.using(selected):
            token = await authority.drive(selected[0])
            read_access = functools.partial(_permissions, file)
            if not await sync.sync_file(
                source,
                token,
                file.metadata,
                uri,
                prior,
                run,
                result,
                read_access=read_access,
            ):
                break
    if run.budget.exhausted():
        result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
        return
    if not result.complete or result.status != "ok":
        return
    await _retire_unlisted(
        source,
        authority=authority,
        expansion=expansion,
        files=files,
        listed=listed,
        observations=observations,
        copies=copies,
        run=run,
        result=result,
    )
    if result.status != "ok":
        return
    held_back = await documents.publications_owed(source.org, source.mirror, suffix) or owed
    if held_back:
        mirror_sync._note(result, mirror_sync._HELD_BACK[held_back], first=True)
        return
    async with crawl_authority.current(source).publication_guard(fresh=True):
        await crawl_publication.groups(source, expansion, started, maximum=authority.bounds.groups)
        await mirror_store.record_listing(
            source.org,
            source.mirror,
            source.source_id,
            source.name,
            started,
            crawl_generation=source.crawl_generation,
        )


async def _retire_unlisted(
    source: KnowledgeSource,
    *,
    authority: crawl_authority.Authority,
    expansion: Expansion,
    files: tuple[File, ...],
    listed: dict[str, File],
    observations: dict[str, items.Listing],
    copies: list[dict[str, str]],
    run: sync.Pass,
    result: sync.TurnResult,
) -> None:
    """Retire the copies a complete listing lacks that a lookup confirms gone. Every
    unlisted copy already reads `unread`, so retirement that the pass cuts short resumes
    next pass and never holds back the completed listing. With no eligible presenter
    nobody can confirm an absence, and the copies stay unread. The copies confirmed gone
    are retired a page at a time once the lookups end, each record naming the listing,
    even when the lookups spent the pass's time (each counted in its document bound), but
    never into the authority's last `_LISTING_S`, which the listing guard and the turn's
    closing checks keep: the turn reads cut and the rest wait for a later turn. A stop
    asked for ends them (`PassStopped`)."""
    retiring: list[str] = []
    for copy in copies if expansion.people else ():
        if copy["source_uri"] in listed:
            continue
        if bound := run.cut_by():
            result.mark(sync.TurnMark.PASS_BOUND, bound=bound)
            break
        run.left -= 1
        gone = await _gone(authority, expansion, observations, copy["file_id"], result, run)
        if gone is None:
            break
        if gone:
            retiring.append(copy["source_uri"])
    if not retiring:
        return
    decided = document_removals.decided_for(source, "listing", listed=[file.id for file in files])
    cut = False

    def out_of_time() -> bool:
        # Asked only before a copy's retirement: its last answer says whether one was left.
        nonlocal cut
        cut = authority.time_left() <= _LISTING_S
        return cut

    for page in itertools.batched(retiring, document_removals.MAX_ADDRESSES):
        pass_context.check_stop()
        if out_of_time():
            break
        done = await sync.retire_page(
            source,
            page,
            cause="store_retired",
            decided=decided,
            pass_id=run.pass_id,
            guard=functools.partial(sync.publication_guard, source),
            out_of_time=out_of_time,
        )
        result.removed += len(done)
    if cut:
        result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)


async def _gone(
    authority: crawl_authority.Authority,
    expansion: Expansion,
    observations: dict[str, items.Listing],
    file_id: str,
    result: sync.TurnResult,
    run: sync.Pass,
) -> bool | None:
    """Page movement can omit a reached file: every eligible presenter must confirm its
    absence, within the pass's time. None when the pass ran out of time first."""
    for person in expansion.people:
        if run.budget.exhausted():
            result.mark(sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
            return None
        token = await authority.drive(person)
        gone = await sync.file_gone(token, file_id, observations[person.id], result)
        await token.check()
        if not gone:
            return gone
    return True
