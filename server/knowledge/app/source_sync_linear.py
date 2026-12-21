"""One sync turn of a `linear` source: a project tracker's documents, read over its
GraphQL API (`server.clients.linear`). The pass, its bounds, the waits and the
state it records are `server.knowledge.app.source_sync`'s; this module lists,
fetches and retires the documents of one source.

A project's document list is small, so every turn reads each project's whole list
(ids, titles, stamps and links, every page), with no incremental listing. A
document whose stored copy has the listed revision (`updatedAt`) and address is
skipped without a fetch; a changed one is fetched (its content is Markdown
already) and written with `knowledge.upsert` like a folder's files. Its address
is the document's own link, which changes with its title, so a renamed document is
written at its new address and its old one retired.

The list is the positive evidence for removals: only when every project was read
on every page is a stored document missing from it looked up, and retired when
the tracker reports it not found, trashed, archived or in none of the source's
projects. A project the key cannot see, or any other listing failure, leaves the
turn failed and retires nothing, while the other projects' documents are written.

Trouble with one document is that document's, as for a folder's files: a refusal
or a document over the size bound is given up on its revision at once, any other
failure on it waits. A rate limit (a 429 or a GraphQL error typed `ratelimited`)
and a refused key are the turn's.
"""

from __future__ import annotations

import functools
import logging
from datetime import UTC, datetime
from typing import Any

from server.clients import linear
from server.clients._checked_access import Credential
from server.core.ch import sequential_reads
from server.core.errors import ChecksRequiredError, ValidationError
from server.knowledge.app import source_sync as sync
from server.knowledge.app import sources as source_ops
from server.knowledge.domain import access_list
from server.knowledge.domain.sources import KnowledgeSource, home, item_ids, json_object
from server.knowledge.store import documents
from server.knowledge.store import sources as store
from server.settings import settings

log = logging.getLogger("loom.knowledge.source_sync")


def _as_file(node: dict[str, Any]) -> dict[str, Any]:
    """A listed document under the keys the shared helpers read (`id`, `name`,
    `modifiedTime`, `webViewLink`, `createdTime`, `author`), with its address."""
    creator = node.get("creator")
    return {
        "id": str(node.get("id") or ""),
        "name": str(node.get("title") or ""),
        "modifiedTime": str(node.get("updatedAt") or ""),
        "webViewLink": str(node.get("url") or ""),
        "createdTime": str(node.get("createdAt") or ""),
        # A deleted or integration creator comes as null.
        "author": str(creator.get("displayName") or "") if isinstance(creator, dict) else "",
        # Without query or fragment, so it stays one citation token.
        "uri": str(node.get("url") or "").split("#", 1)[0].split("?", 1)[0],
    }


async def turn(src: KnowledgeSource, state: dict[str, str], run: sync.Pass) -> sync.TurnResult:
    """List every project's documents, write the changed ones, and retire those a
    complete list no longer has."""
    detail = json_object(state.get("detail", ""))
    result = sync.TurnResult()
    # Every list is whole; `full` (the first turn, a full request, the periodic
    # one) only grants the given-up documents their retry.
    result.full = bool(detail.get("full")) or not state.get("state_value") or sync.full_due(detail)
    sync.start_waits(result, detail)
    try:
        key = await source_ops.credential_for(
            src,
            deadline=run.budget.stop_after,
        )
    except (ValidationError, TimeoutError):
        result.fail("credential_invalid", "the source connection is unavailable")
        return result
    if not key:
        # Fail closed: a credential that no longer opens is never read as "no auth".
        result.fail("credential_invalid", "the stored credential no longer opens; rotate it")
        return result
    projects = item_ids(src.items, "project")
    listed_at = datetime.now(UTC)
    files: dict[str, dict[str, Any]] = {}
    for project_id in projects:
        try:
            permissions = access_list.UNREAD
            if src.credential_mode == "connected":
                permissions = access_list.AccessList(
                    owner=src.owner_subject,
                    emails=await linear.project_member_emails(key, project_id),
                )
            nodes = await linear.project_documents(key, project_id)
        except linear.RateLimited:
            result.fail("rate_limited", "rate_limited")
            return result
        except linear.CredentialRefused as e:
            result.fail("credential_invalid", sync.client_error(e))
            return result
        except linear.LinearError as e:
            # This project's documents are unknown: nothing is retired this turn,
            # and the other projects' documents are still written.
            result.fail("failed", sync.client_error(e))
            continue
        for node in nodes:
            f = _as_file(node)
            if src.credential_mode == "connected":
                f["uri"] = sync.bound_source_uri(src, f["uri"])
                f["access"] = permissions
            if linear.valid_id(f["id"]):
                files.setdefault(f["id"], f)
    # Only a list read whole, every project on every page, says what is absent.
    trusted = result.complete
    result.documents_seen = len(files)
    newest = max((f["modifiedTime"] for f in files.values()), default="")
    result.newest = sync.capped(newest, listed_at)
    if trusted:
        result.waits = {k: v for k, v in result.waits.items() if k in files}
    stored = await _stored_copies(src, files, result, whole=trusted)
    for f in sync.newest_first(files.values()):
        fetch_and_write = functools.partial(_fetch_and_write, src, key, f, result)
        prior = stored.get(f["id"])
        if not await sync.sync_item(src, f, f["uri"], prior, run, result, fetch_and_write):
            break
    if trusted and result.complete:
        # A document listed without an https link counts as absent, so its stored
        # copy is kept only if the lookup finds it still in a project.
        listed = {k: f["uri"] for k, f in files.items() if f["uri"].startswith("https://")}
        gone = functools.partial(_document_gone, key, projects=set(projects), result=result)
        await sync.retire_absent(src, listed, gone, run, result)
    return result


async def _fetch_and_write(
    src: KnowledgeSource, key: Credential, f: dict[str, Any], result: sync.TurnResult
) -> str:
    """Fetch and write one document: `written`, `skipped` (another writer took the
    address during the fetch), `waiting`, `given_up` or `stop`, as `sync.sync_item`
    expects."""
    max_bytes = int(settings.knowledge_source_sync_max_file_bytes)
    try:
        doc = await linear.document(key, f["id"], max_bytes=max_bytes)
    except linear.RateLimited:
        result.fail("rate_limited", "rate_limited")
        return "stop"
    except linear.CredentialRefused as e:
        result.fail("credential_invalid", sync.client_error(e))
        return "stop"
    except (linear.TooLarge, linear.NotFound) as e:
        # Over the bound, or gone since the listing: the next list says which.
        return sync.give_up(f, result, e.reason)
    except linear.LinearError as e:
        if e.refused:
            return sync.give_up(f, result, e.reason)
        # A 5xx, a timeout, an answer without the document: it may fetch next time.
        return sync.wait(f, result, e.reason, sync.client_error(e))
    await sync.require_current(src)
    content = str(doc.get("content") or "")
    try:
        written = await sync.write_document(
            src,
            f,
            f["uri"],
            content,
            ingested_format="markdown",
            permissions=f.get("access", access_list.UNREAD),
        )
    except ChecksRequiredError as e:
        return sync.hold_for_checks(f, result, e)
    except ValidationError as e:
        # The write refuses this document whatever the pass: it will not go through.
        code = e.to_detail().get("code") or "invalid"
        return sync.give_up(f, result, f"write_refused:{code}")
    except Exception as e:  # noqa: BLE001 — one document's write must not stop the others
        log.warning("knowledge_source_sync: writing %s failed: %s", f["id"], e)
        return sync.wait(f, result, f"write_failed:{type(e).__name__}", type(e).__name__)
    return sync.counted(result, written)


async def _stored_copies(
    src: KnowledgeSource, files: dict[str, dict[str, Any]], result: sync.TurnResult, *, whole: bool
) -> dict[str, dict[str, str]]:
    """The searchable stored copies by file id, and the turn's room, from one read of every
    copy: the turn lists every document, and a connected source's permission refresh
    compares every copy's list with the listing (`whole`: it lists every document)."""
    with sequential_reads():  # a replica behind the last turn would show an older list
        copies = await store.every_copy(src.org, *home(src))
    stored = sync.index_with_room(result, copies)
    if src.credential_mode == "connected":
        await _refresh_permissions(src, copies, files, whole=whole)
    return stored


async def _refresh_permissions(
    src: KnowledgeSource,
    copies: list[dict[str, str]],
    files: dict[str, dict[str, Any]],
    *,
    whole: bool,
) -> None:
    """Revocation reaches unchanged copies; changed text cannot inherit a wider ACL.
    `copies` is the turn's read of every copy, with its permission list."""
    from server.knowledge.app import source_sync_mirror

    held = {copy["source_uri"]: copy["access_json"] for copy in copies}
    with sequential_reads():
        held.update(await documents.committed_lists(src.org, src.mirror, list(held)))
    listed = {f["uri"]: f for f in files.values()}
    changed = {}
    for copy in copies:
        uri = copy["source_uri"]
        f = listed.get(uri)
        if f is None and not whole:
            continue
        previous = access_list.from_json(held[uri])
        current = f["access"] if f is not None else access_list.UNREAD
        if f is not None and copy["source_revision"] != f["modifiedTime"]:
            current = access_list.common(previous, current)
        if current != previous:
            changed[uri] = current
    if unwritten := await source_sync_mirror._write_lists(src, changed):
        raise ValidationError(source_sync_mirror.unwritten_note(unwritten))


async def _document_gone(
    key: Credential, document_id: str, projects: set[str], result: sync.TurnResult
) -> bool | None:
    """Whether the tracker says the document is gone: not found, trashed, archived,
    or in none of the source's projects. A lookup that fails retires nothing; a rate
    limit or a refused key is the turn's, and None stops the retiring."""
    if not linear.valid_id(document_id):
        return False  # not an id the tracker could be asked about: no evidence
    try:
        state = await linear.document_state(key, document_id)
    except linear.NotFound:
        return True
    except linear.RateLimited:
        result.fail("rate_limited", "rate_limited")
        return None
    except linear.CredentialRefused as e:
        result.fail("credential_invalid", sync.client_error(e))
        return None
    except linear.LinearError:
        return False
    project = state.get("project")
    project_id = project.get("id") if isinstance(project, dict) else None
    return bool(state.get("trashed") or state.get("archivedAt")) or project_id not in projects


__all__ = ["turn"]
