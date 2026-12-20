"""Follow a repository's code-memory links from the commit they were last checked at to
its indexed head. The links are a subject of the follow engine (`MEMORY_LINKS`,
`server.code.app.anchor_follow`), which decides moves, renames, edits, removals and
parse failures; this pass adds pending names, re-hashes and policies."""

from __future__ import annotations

import asyncio
import itertools
from collections import defaultdict
from collections.abc import Sequence
from functools import cache
from time import time_ns
from typing import Any

from server.code.app import anchor_follow
from server.code.app import memory_links as code
from server.code.app.anchor_reads import Cursor, RepoReads
from server.code.app.index import shards
from server.code.domain.anchor import Definition, Link, bare_name, path_matches, resolve
from server.code.domain.anchor_rows import FileRead, Move
from server.code.domain.index.repos import derived_once, repo_for_namespace
from server.core import org_registry
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now
from server.memory.app import code_link_pass as link_pass
from server.memory.app import code_link_policy as policy
from server.memory.app import code_link_reads
from server.memory.app import code_link_rehash as rehash
from server.memory.app import code_links as links
from server.memory.app.code_link_reads import SERVED, memory_inputs
from server.memory.domain import fix_record
from server.memory.store import code_links as store
from server.memory.store.code_links import LinkRow, PendingLink
from server.memory.store.key_write_lock import LeaseBusy
from server.settings import settings

# recheck_all passes so far: each starts one repository further on
_passes = itertools.count()


async def recheck_all(result: link_pass.PassResult) -> None:
    """Follow every code namespace's links from the head they were checked at to its
    indexed head, settle its pending names, then run the policy of every memory a change
    left due. A repository that fails is retried from the same head next pass, and so is
    one whose mirror is not on this host, which is no failure: the pass names it and why
    (`_no_mirror`). Nothing while the code registry has never been read: which
    repositories are configured is not known yet."""
    from server.code.domain.index.repos import registry_unread

    if registry_unread():
        return
    # a repository no longer configured keeps its links as last checked
    repositories = [(o, c) for o, c in await store.code_namespaces() if repo_for_namespace(o, c)]
    # a workers pod in Postgres mode rechecks the repositories whose mirrors its shard holds
    repositories = await shards.owned_namespaces(repositories)
    # each pass starts one repository further on: those last in line are not always last
    start = next(_passes) % max(1, len(repositories))
    repositories = repositories[start:] + repositories[:start]
    # an even share of the judgements left each; what one leaves goes to the next. With no
    # LLM (LOOM_LLM_PROVIDER=none) none is granted: a changed link stays due for a judge.
    left = 0 if settings.llm_disabled() else int(settings.memory_code_links_revise_per_pass)
    refused = await org_registry.work_refused()
    for i, (org, cns) in enumerate(repositories):
        rest = len(repositories) - i
        granted = (left + rest - 1) // rest
        budget = link_pass.Budget(judgements=granted)
        if not org_registry.takes_work(org, refused):
            continue  # its org is not active on this cell
        try:
            if await _no_mirror(org, cns, result):
                continue
            # sequential reads see a link another replica inserted under the lease
            with sequential_reads():
                async with link_pass.repository_locks.lease(link_pass.lock_name(org, cns)):
                    await _recheck_repository(org, cns, budget, result)
        except LeaseBusy:
            pass  # another pass is checking this repository
        except Exception as e:  # noqa: BLE001 — one repository's failure never stops the pass
            # its links stay at the head last checked
            result.failed(f"recheck {org}/{cns}: {e}", e, f"{cns}:recheck")
        left -= granted - budget.judgements


async def _no_mirror(org: str, cns: str, result: link_pass.PassResult) -> bool:
    """Whether this host has no mirror of the repository (`code.mirror_gap`): every step
    of its recheck reads the mirror, so none is run and no lease is taken. `result`
    names the repository and why; its links stay at the head last checked."""
    gap = await code.mirror_gap(org, cns)
    if gap:
        result.skip(f"recheck {org}/{cns}", gap)
    return bool(gap)


async def recheck_repository(org: str, cns: str) -> link_pass.PassResult | None:
    """Follow one configured repository's links to its indexed head now, for the caller
    that moved it: `recheck_all`'s work for that repository, with no judgement and no
    revised text, so a `revise` claim and a memory whose link followed a rename stay due
    for the link worker. None where that worker would recheck nothing: links are off,
    or no memory links to the repository. On a host without the repository's mirror
    nothing is rechecked, and the result names why. LeaseBusy while another pass checks
    it."""
    if not settings.memory_code_links_enabled or (org, cns) not in await store.code_namespaces():
        return None
    result = link_pass.PassResult()
    # the mirror check, each git read and file read asks for the entry, each moved link
    # for its trunk
    with derived_once():
        if await _no_mirror(org, cns, result):
            return result
        with sequential_reads():
            async with link_pass.repository_locks.lease(link_pass.lock_name(org, cns)):
                budget = link_pass.Budget(judgements=0, revises=False)
                await _recheck_repository(org, cns, budget, result)
    return result


async def _recheck_repository(
    org: str, cns: str, budget: link_pass.Budget, result: link_pass.PassResult
) -> None:
    """One repository's recheck, settled names and policies, under its lease."""
    files = link_pass.repo_reads(org, cns)
    head = await code.indexed_head(org, cns)
    checked = await code.checked_head(org, cns, mark=MEMORY_LINKS.checked_mark)
    await _recheck_pending(org, cns, head, files, result)
    await rehash.refingerprint(org, cns, files, result)
    await anchor_follow.retry_unparsed(MEMORY_LINKS, org, cns, head, files, result)
    if head and head != checked:
        await anchor_follow.follow_to(MEMORY_LINKS, org, cns, checked, head, files, result)
    if head:
        await anchor_follow.catch_up(
            MEMORY_LINKS, org, cns, head, files, result, batch=int(settings.memory_code_links_batch)
        )
    result.wide_ranges += files.wide_ranges
    await policy.apply_policies(org, cns, head, files, budget, result)


class _MemoryLinks:
    """loom.memory_code_links as the follow engine's subject. Each read and write goes
    through its module at call time, so a test that patches the store or a module
    function reaches it."""

    cursor_namespace = code.MEMORY_CURSOR_NS
    checked_mark = code.MEMORY_CHECKED

    def key_of(self, row: LinkRow) -> tuple[str, ...]:
        return row["path"], row["qualified_name"], row["memory_id"]

    async def rows_in_namespace(self, org: str, cns: str) -> list[LinkRow]:
        return await store.in_code_namespace(org, cns)

    async def rows_for_paths(self, org: str, cns: str, paths: Sequence[str]) -> list[LinkRow]:
        return await store.for_paths(org, [cns], paths)

    async def rows_for_commits(self, org: str, cns: str, commits: Sequence[str]) -> list[LinkRow]:
        return await store.for_commits(org, [cns], commits)

    async def lost(self, org: str, cns: str, *, days: int) -> list[LinkRow]:
        return await store.lost(org, cns, days=days)

    async def uncovered(
        self, org: str, cns: str, head: str, *, after: tuple[str, ...] | None, limit: int
    ) -> tuple[list[LinkRow], tuple[str, ...] | None]:
        return await store.uncovered(org, cns, head, after=after, limit=limit)

    async def file_reads(
        self,
        org: str,
        cns: str,
        rows: Sequence[tuple[LinkRow, str]],
        head: str,
        files: RepoReads,
    ) -> list[FileRead | None]:
        return await links.file_links(org, cns, rows, head, files)

    async def current(self, org: str, moves: Sequence[Move[LinkRow]]) -> list[Move[LinkRow]]:
        return await _current_moves(org, moves)

    async def write_moves(
        self, org: str, cns: str, moves: Sequence[Move[LinkRow]], head: str
    ) -> None:
        await _write_moves(moves, head)

    async def write_covered(self, org: str, cns: str, rows: Sequence[LinkRow], head: str) -> None:
        await _write_covered(org, rows, head)


MEMORY_LINKS = _MemoryLinks()


async def _write_covered(org: str, rows: Sequence[LinkRow], head: str) -> None:
    """The links a pass found unchanged, written covered above the version read. A link the
    queue tombstoned, replaced or dropped since it was read stays as it is."""
    if not rows:
        return
    live = {
        (*store.key_of(a), a["version"])
        for a in await store.for_memories(org, sorted({a["memory_id"] for a in rows}))
    }
    now = naive_utc_now()
    await store.insert(
        [
            store.link_row(
                a,
                follows=a["version"],
                covered=1,
                checked_commit=anchor_follow.checked_at(a, a["state"], head),
                checked_at=anchor_follow.check_time(a["state"], a["checked_at"], now),
            )
            for a in rows
            if (*store.key_of(a), a["version"]) in live
        ]
    )


async def _recheck_pending(
    org: str, cns: str, head: str, files: RepoReads, result: link_pass.PassResult
) -> None:
    cursor = Cursor[dict[str, Any]](
        f"{link_pass.lock_name(org, cns)}/pending", {}, namespace=code.MEMORY_CURSOR_NS
    )
    state = await cursor.read()
    stored_after = state.get("after")
    after = (int(stored_after[0]), str(stored_after[1])) if stored_after else None
    before = int(state.get("before") or time_ns())
    rows, nxt = await store.pending(
        org,
        cns,
        days=int(settings.memory_code_links_pending_days),
        after=after,
        before=before,
        limit=int(settings.memory_code_links_batch),
    )
    moves = await _resolve_pending(org, cns, head, files, result, rows)
    moves = await _current_moves(org, moves)  # a drop beside a stale move must not outlive it
    moves += await _file_links_beside(org, cns, moves)
    await _write_moves(moves, head)
    result.rechecked += len(moves)
    if nxt != after:
        await cursor.write({"before": before, "after": list(nxt)} if nxt else {})


async def _file_links_beside(org: str, cns: str, moves: list[Move[LinkRow]]) -> list[Move[LinkRow]]:
    """The drops of the file links beside the definitions `moves` link: a memory's link
    to a file goes once it has one to a definition in that file."""
    at = {(m.row["memory_id"], m.link.path) for m in moves if m.link and m.link.qualified_name}
    if not at:
        return []
    rows = await store.for_memories(org, sorted({mid for mid, _ in at}))
    return [
        Move(a, None)
        for a in rows
        if a["code_namespace"] == cns
        and not a["qualified_name"]
        and (a["memory_id"], a["path"]) in at
    ]


def _pending_definitions(
    rows: list[PendingLink], defs: list[Definition], named: dict[str, list[str]]
) -> list[Definition | None]:
    by_name: dict[str, list[Definition]] = defaultdict(list)
    for definition in defs:
        by_name[definition.name].append(definition)

    @cache
    def choose(mention: str, files: tuple[str, ...]) -> Definition | None:
        return resolve(mention, by_name.get(bare_name(mention), []), files)

    return [choose(row["qualified_name"], tuple(named.get(row["memory_id"]) or ())) for row in rows]


async def _resolve_pending(
    org: str,
    cns: str,
    head: str,
    files: RepoReads,
    result: link_pass.PassResult,
    rows: list[PendingLink],
) -> list[Move[LinkRow]]:
    """Drop expired names and what waits for a raw tool observation, and resolve the
    rest whose definitions exist at the head. A name a fix record holds back
    (`fix_record.waiting_names`) resolves only once the head shows the record's change
    (`_shown`), and all of the record's names are settled then: a held-back name that
    names no one definition is dropped, as it is never linked for any other memory."""
    waiting: list[PendingLink] = []
    dropped: list[PendingLink] = []
    for r in rows:
        (dropped if r["expired"] or link_pass.is_observation(r) else waiting).append(r)
    await store.insert(store.tombstones(dropped))
    rows = waiting
    if not head or not rows:
        return []
    awaiting = [r for r in rows if r["qualified_name"] == links.AWAITING_INDEX]
    if awaiting:
        await _relink(org, cns, awaiting, files, result)

    names = [r for r in rows if r["qualified_name"] != links.AWAITING_INDEX]
    if not names:
        return []
    wanted = sorted({bare_name(r["qualified_name"]) for r in names})
    defs = await code.candidates(org, cns, names=wanted)
    # the files each memory names pick between namesakes, as when it was first linked
    heads = {
        h["mid"]: h for h in await store.memory_heads(org, sorted({r["memory_id"] for r in names}))
    }
    named = {mid: [str(f) for f in h.get("files") or []] for mid, h in heads.items()}
    held = {
        mid: fix_record.waiting_names(h.get("tags") or [], link_pass.text_of(h["value"]))
        for mid, h in heads.items()
    }
    # A common name can have thousands of definitions. Keep the pure matching
    # work off the event loop so lease renewal can run even during a large page.
    targets = await asyncio.to_thread(_pending_definitions, names, defs, named)
    read: list[tuple[PendingLink, Definition | None, bool]] = []
    for r, target in zip(names, targets, strict=True):
        try:
            here = await links.at_head(files, head, target) if target is not None else None
        except code.ParseFailed:
            continue  # Keep the row pending for the next scan.
        read.append((r, here, target is None))
    back = [(r, here) for r, here, _ in read if r["qualified_name"] in held.get(r["memory_id"], ())]
    before, now = await _shown(org, cns, head, files, back, heads, held)
    moves: list[Move[LinkRow]] = []
    unnamed: list[PendingLink] = []
    for r, here, no_target in read:
        held_back = r["qualified_name"] in held.get(r["memory_id"], ())
        if held_back and r["memory_id"] not in before | now:
            continue  # trunk still has the code from before the record's change
        if here is not None:
            moves.append(anchor_follow.anchored(r, here, head))
        elif held_back and no_target and not _qualified(r["qualified_name"]):
            unnamed.append(r)
    await store.insert(store.tombstones(unnamed))
    return moves + await _clause_files(org, cns, head, files, [heads[m] for m in now], moves)


def _qualified(name: str) -> bool:
    """A name that says where it is defined: one trunk does not define yet waits."""
    return "::" in name or "." in name


async def _shown(
    org: str,
    cns: str,
    head: str,
    files: RepoReads,
    back: list[tuple[PendingLink, Definition | None]],
    heads: dict[str, dict[str, Any]],
    held: dict[str, frozenset[str]],
) -> tuple[set[str], set[str]]:
    """The fix records, among those of the held-back names `back` (each with its
    definition at the head), whose change trunk has shown: (before this pass, at this
    head). Before: one of the record's names is linked already (`links.change_shown`).
    At this head: the text of one of its names is not the one it was first read against
    (`_as_first_read`), or the head holds the commit the record names
    (`links.holds_change`). The change is one event for the record: a name of it whose
    own text did not change, or that the session's commit did not touch, is linked at
    the same head, never at a later unrelated edit."""
    ids = sorted({r["memory_id"] for r, _ in back})
    existing: dict[str, list[LinkRow]] = defaultdict(list)
    for a in await store.for_memories(org, ids):
        if a["code_namespace"] == cns:
            existing[a["memory_id"]].append(a)
    before = {mid for mid in ids if links.change_shown(held[mid], existing[mid])}
    now: set[str] = set()
    for r, here in back:
        mid = r["memory_id"]
        if mid in before or mid in now or here is None:
            continue
        try:
            if not await _as_first_read(files, r, here):
                now.add(mid)
        except code.ParseFailed:
            continue  # the text it was first read against is not read: it waits on
    for mid in ids:
        if mid not in before | now and await links.holds_change(org, cns, head, heads[mid]):
            now.add(mid)
    return before, now


async def _clause_files(
    org: str,
    cns: str,
    head: str,
    files: RepoReads,
    memories: list[dict[str, Any]],
    moves: list[Move[LinkRow]],
) -> list[Move[LinkRow]]:
    """The file links of the fix records whose change the head now shows (`memories`),
    anchored at the head: a link to a file was made when its record was first read, at
    the file's text from before the change, and the record states the file after it.
    Not a file `moves` links a definition in: that link is dropped for the finer one
    (`_file_links_beside`). Nor a link anchored at a commit that holds the commit its
    record names: it was read after the change already, and a record none of whose
    names is linked is shown by its commit at every later head."""
    if not memories:
        return []
    by_id = {m["mid"]: m for m in memories}
    finer = {(m.row["memory_id"], m.link.path) for m in moves if m.link}
    cited = await links.cited(org, sorted(by_id))
    out: list[Move[LinkRow]] = []
    for a in await store.for_memories(org, sorted(by_id)):
        if a["code_namespace"] != cns or a["qualified_name"] or not a["path"]:
            continue
        if (a["memory_id"], a["path"]) in finer or a["anchored_commit"] == head:
            continue
        memory = by_id[a["memory_id"]]
        clause = fix_record.waiting_files(
            memory.get("tags") or [], link_pass.text_of(memory["value"])
        )
        if clause and not any(path_matches(a["path"], f) for f in clause):
            continue  # a file the cause names: it is stated as the session found it
        if await links.holds_change(org, cns, a["anchored_commit"], memory):
            continue
        try:
            here = await links.at_head(
                files, head, Definition(a["path"], "", ""), cited.get(a["memory_id"], [])
            )
        except code.ParseFailed:
            continue
        if here is not None:
            out.append(anchor_follow.anchored(a, here, head))
    return out


async def _as_first_read(files: RepoReads, r: PendingLink, here: Definition) -> bool:
    """Whether `here` has the text it had at the head the waiting name `r` was made
    at: the change its fix record reports is not on trunk yet. Not when that head went
    with a rewrite: the name is then linked like any other."""
    made_at = r["anchored_commit"]
    if not made_at or not await files.has(made_at):
        return False
    was = await files.defs(made_at, here.path, here.qualified_name)
    return bool(was) and was[0].body_hash == here.body_hash


async def _relink(
    org: str,
    cns: str,
    markers: list[PendingLink],
    files: RepoReads,
    result: link_pass.PassResult,
) -> None:
    """Link the memories waiting behind a `*` marker (written before the repository's
    first index, or while it could not be read), dropping the links of their earlier
    values; their markers go in the same insert. Every row follows its marker's version:
    a relink the queue wrote since the marker was read is newer and stays."""
    ids = [m["memory_id"] for m in markers]
    memories = await store.memory_heads(org, ids)
    served = [m for m in memories if m["status"] in SERVED and m.get("tombstoned_at") is None]
    for m in served:
        m["inputs"] = memory_inputs(m, cns)
    existing: dict[str, list[LinkRow]] = defaultdict(list)
    for a in await store.for_memories(org, ids):
        if a["code_namespace"] == cns and a["qualified_name"] != links.AWAITING_INDEX:
            existing[a["memory_id"]].append(a)
    rows, gone, unparsed = (
        await links.link_each(org, cns, served, existing, files) if served else ([], [], [])
    )
    waiting = {m["mid"] for m, _ in unparsed}  # their markers stay
    read = {m["memory_id"]: m["version"] for m in markers}
    for r in rows:
        r["version"] = read[r["memory_id"]] + 1
    done: list[LinkRow] = [m for m in markers if m["memory_id"] not in waiting]
    await store.insert(store.tombstones(done + gone) + rows)
    result.linked += len(rows)
    result.unlinked += len(gone)


async def _current_moves(org: str, moves: Sequence[Move[LinkRow]]) -> list[Move[LinkRow]]:
    """The moves of links made from their memory as it is now, still served: a link the
    queue replaced or dropped since the recheck read it is not moved back in."""
    if not moves:
        return []
    heads = await store.memory_heads(org, [m.row["memory_id"] for m in moves])
    # A path can hold many links. Keep repository resolution off the lease's event loop.
    return await asyncio.to_thread(_moves_for_current_heads, org, moves, heads)


def _moves_for_current_heads(
    org: str, moves: Sequence[Move[LinkRow]], heads: list[dict[str, Any]]
) -> list[Move[LinkRow]]:
    expected = {
        head["mid"]: code_link_reads.inputs_now(org, head)
        for head in heads
        if head["tombstoned_at"] is None and head["status"] in SERVED
    }
    return [m for m in moves if m.row["inputs_hash"] == expected.get(m.row["memory_id"])]


async def _write_moves(moves: Sequence[Move[LinkRow]], head: str) -> None:
    """One new version per moved link, above the one read (a newer write stays); a link
    whose key changed is replaced in the same insert."""
    rows: list[LinkRow] = []
    gone: dict[tuple[str, ...], LinkRow] = {}  # once each: a file link may become several
    revised = await policy.revised_namespaces([m.row for m in moves])
    for m in moves:
        a, link = m.row, m.link
        was = (a["path"], a["qualified_name"])
        relinked = link is None or (link.path, link.qualified_name) != was
        if relinked:
            gone[(a["namespace"], a["memory_id"], *was)] = a
        if link is None:
            continue
        # a file link leaves no former identity: a read matches one by its name
        moved_from = relinked and bool(a["path"]) and bool(a["qualified_name"])
        # a correction holds only for a changed method its class did not carry: the
        # method's text cannot show what changed around it
        corrected = link.state == "changed" and not link.carried
        rows.append(
            store.link_row(
                a,
                follows=a["version"],
                path=link.path,
                qualified_name=link.qualified_name,
                body_hash=link.body_hash,
                checked_hash=link.checked_hash,
                state=link.state,
                changed_since=link.changed_since,
                start_line=link.start_line,
                end_line=link.end_line,
                carried=int(link.carried),
                # code not found: keep the commit it was last read at, so a later pass
                # (or a re-hash) still has the text the link was checked against
                checked_commit=anchor_follow.checked_at(a, link.state, head),
                covered=1,
                checked_path=link.checked_path,
                checked_at=naive_utc_now(),
                **anchor_follow.former_of(a, moved_from),
                **anchor_follow.baseline_moved(a, link, head),
                suggestion=a["suggestion"] if corrected else "",
                judged_hash=a["judged_hash"] if corrected else "",
                # due for the judge (never a file link: `revise` judges definitions), or
                # for its memory's text to be brought up to where the link now is: a
                # `moved` link, and a definition's that lands elsewhere with its text
                # changed, which stays due until a pass that revises has read it
                policy_due=int(
                    link.state == "moved"
                    or (
                        link.state == "changed"
                        and bool(link.qualified_name)
                        and (
                            relinked
                            or bool(a["policy_due"])
                            or ((a["org"], a["namespace"]) in revised and _edited(a, link))
                        )
                    )
                ),
            )
        )
    await store.insert(store.tombstones(list(gone.values())) + rows)


def _edited(a: LinkRow, link: Link) -> bool:
    """The link reads changed for an edit not yet judged: newly, or edited again. A move
    or a shift of its lines is no edit."""
    return a["state"] != "changed" or a["checked_hash"] != link.checked_hash
