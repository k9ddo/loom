"""Follow a repository's anchors from the commit they were last checked at to its
indexed head: moves, renames, edits, removals and parse failures. The engine knows no
anchor table: an `AnchorSubject` reads and writes its rows, and memories' code links
are one. Its baseline helpers hash a row's baseline the same way for every subject."""

from __future__ import annotations

import asyncio
import bisect
import math
import time
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Protocol, cast

from server.code.app import memory_links as code
from server.code.app.anchor_reads import Cursor, Range, RepoReads, link_of
from server.code.domain.anchor import (
    Definition,
    Link,
    bare_name,
    local_name,
    locate,
    recheck,
    resolve,
    unnumbered,
)
from server.code.domain.anchor_rows import FileRead, FollowRow, Former, Move
from server.code.domain.declaration import fingerprint_version
from server.code.domain.successor import (
    Side,
    Successor,
    close_to,
    elsewhere,
    own_lines,
    retaken,
    successor,
)
from server.core.ttl_cache import ENTRY_LIFE_MAX_S, TtlCache


class FollowResult(Protocol):
    """What a pass counts of the follow: the links it moved, and what failed."""

    rechecked: int
    errors: list[str]


class AnchorSubject[R: FollowRow](Protocol):
    """An anchor table the engine follows: its reads and writes, and where its cursors
    and checked heads are kept."""

    # the loom.code_index_state namespace of its cursors
    cursor_namespace: str
    # the state key of the head its anchors in a code namespace were last checked at
    checked_mark: str

    def key_of(self, row: R) -> tuple[str, ...]:
        """What tells one row from another of the same code namespace."""
        ...

    async def rows_in_namespace(self, org: str, cns: str) -> list[R]:
        """Every live row of the code namespace."""
        ...

    async def rows_for_paths(self, org: str, cns: str, paths: Sequence[str]) -> list[R]:
        """The live rows on `paths`."""
        ...

    async def rows_for_commits(self, org: str, cns: str, commits: Sequence[str]) -> list[R]:
        """The live rows last checked at one of `commits`."""
        ...

    async def lost(self, org: str, cns: str, *, days: int) -> list[R]:
        """The rows that became `unresolved` or `missing` at most `days` ago."""
        ...

    async def uncovered(
        self, org: str, cns: str, head: str, *, after: tuple[str, ...] | None, limit: int
    ) -> tuple[list[R], tuple[str, ...] | None]:
        """Up to `limit` rows no pass covered and not checked at `head`, in key order after
        `after`, and the next page's start (None at the end)."""
        ...

    async def file_reads(
        self, org: str, cns: str, rows: Sequence[tuple[R, str]], head: str, files: RepoReads
    ) -> list[FileRead | None]:
        """Each of `rows` (a row and its file's path at `head`) as a file anchor read
        there; None for a symbol anchor, and for one whose file or subject is gone."""
        ...

    async def current(self, org: str, moves: Sequence[Move[R]]) -> list[Move[R]]:
        """Those of `moves` whose row its writer has not replaced since it was read."""
        ...

    async def write_moves(self, org: str, cns: str, moves: Sequence[Move[R]], head: str) -> None:
        """One version per move above the row read; a move to None drops its row."""
        ...

    async def write_covered(self, org: str, cns: str, rows: Sequence[R], head: str) -> None:
        """`rows`, found unchanged at `head`, written covered above the version read, each
        with the `checked_at` time `check_time` gives."""
        ...


@dataclass(frozen=True)
class _Read[R: FollowRow]:
    """A link as a recheck read it: the range it is followed over, its file at the head
    and what is there, and what the search in that file found."""

    row: R
    range: Range | None
    before: Link
    now: str
    defs: list[Definition]
    renamed: Successor
    lost: bool  # not found in its file: what other files hold may be it


# a link not found keeps the commit it was last read at
LOST_STATES = ("unresolved", "missing")


def progress_cursor(namespace: str, org: str, cns: str) -> Cursor[dict[str, str]]:
    """The cursor a repository's recheck records its head and last path done in."""
    return Cursor(f"recheck/{org}/{cns}", {}, namespace=namespace)


def unparsed_cursor(namespace: str, org: str, cns: str) -> Cursor[list[str]]:
    """The paths of a repository whose links are owed a recheck: their file did not
    parse."""
    return Cursor(f"unparsed/{org}/{cns}", [], namespace=namespace)


def unparsed_after_cursor(namespace: str, org: str, cns: str) -> Cursor[str]:
    """The last parked path a retry cut at its deadline reached: the next retry starts
    after it."""
    return Cursor(f"unparsed_after/{org}/{cns}", "", namespace=namespace)


async def follow_to[R: FollowRow](
    subject: AnchorSubject[R],
    org: str,
    cns: str,
    checked: str,
    head: str,
    files: RepoReads,
    result: FollowResult,
    *,
    until: float = math.inf,
) -> bool:
    """Follow `checked..head` and record `head` checked under the subject's mark. A pass
    the deadline cut at another head is finished there first, or restarted in full when
    a rewrite took that head. True when `head` is recorded before `until`
    (`time.monotonic()`), False once `until` has passed, so a caller that chains another
    step stops at False. A follow cut with paths left records no head, and the next call
    resumes from the progress cursor; one whose last chunk passed `until` records the
    head it reached, `head` or the other one, and the next call follows on from it."""
    progress = progress_cursor(subject.cursor_namespace, org, cns)
    cut_at = (await progress.read()).get("head", "")
    if cut_at and cut_at != head and not await files.has(cut_at):
        # gone with a rewrite: what that pass already wrote is in no diff, so every
        # link is rechecked, as after a force-push
        await progress.clear()
        # a cut full recheck resumes as one
        await code.set_checked_head(org, cns, "", mark=subject.checked_mark)
        checked = ""
    elif cut_at and cut_at != head:
        # a pass the deadline cut at another head finishes there first, so every
        # head is followed in turn and no move it made is left behind
        if not await follow(subject, org, cns, checked, cut_at, files, result, until=until):
            return False
        await code.set_checked_head(org, cns, cut_at, mark=subject.checked_mark)
        if time.monotonic() >= until:
            return False  # its last chunk passed `until`: the next call follows on from here
        checked = cut_at
    if not await follow(subject, org, cns, checked, head, files, result, until=until):
        return False
    await code.set_checked_head(org, cns, head, mark=subject.checked_mark)
    return time.monotonic() < until


# paths rechecked between two writes: a pass the deadline cuts keeps what it did, and a
# call given `until` runs past it by one such chunk at most
_PATHS_PER_WRITE = 50


def _stops_before(i: int, until: float) -> bool:
    """A chunked step stops before its chunk at `i` once `until` has passed, never before
    the first: a call that starts past `until` still makes progress."""
    return i > 0 and time.monotonic() >= until


# days a lost link's name is looked for in other files
_LOST_SEARCHED_DAYS = 30


# files of namesakes a lost link is weighed against: past it, the answer is unsure; and
# files a range may change to be read whole for a definition renamed as it moved: past
# it, that one is looked for in the files that hold its lines, as many of them at most
_MAX_ELSEWHERE = 32


# versions of its file a lost link's code is looked for in: past it, likewise
_MAX_EDITS = 32


# (org, repository, start, path, name) -> (the commit that removed its code from its
# file, the last one it was in), the last 4,096 used. A key names a definition, so it
# lives no longer than the server caches' erasure bound.
_anchors: TtlCache[tuple[str, ...], tuple[str, str]] = TtlCache(
    ENTRY_LIFE_MAX_S, name="memory.code_link_anchors", maxsize=4096
)


async def follow[R: FollowRow](
    subject: AnchorSubject[R],
    org: str,
    cns: str,
    checked: str,
    head: str,
    files: RepoReads,
    result: FollowResult,
    *,
    until: float = math.inf,
) -> bool:
    """Recheck, path by path, the links `checked..head` may have changed (all of them
    without a range), writing every `_PATHS_PER_WRITE` paths and recording the last one
    done, so a cut pass resumes. Stops between two chunks once `until` has passed: False
    then, True once every path is done, which can be after `until`."""
    progress = progress_cursor(subject.cursor_namespace, org, cns)
    done = await progress.read()
    changed = await files.range(checked, head) if checked else None
    kept = changed.paths if changed is not None else None
    # old and new paths: a cut pass may have moved links to a new path already
    paths = None if kept is None else sorted(set(kept) | {p for p in kept.values() if p})
    if paths is None:
        rows = await subject.rows_in_namespace(org, cns)
    else:
        rows = await subject.rows_for_paths(org, cns, paths)
    if kept is not None:
        rows += await _lost(subject, org, cns, set(kept.values()) - {""})
        # made at a head the index reached first: this range need not show how their
        # files changed since
        made = [c for c in await code.commits_after(org, cns, checked, head) if c != head]
        if made:
            rows += await subject.rows_for_commits(org, cns, made)
    unique = {subject.key_of(a): a for a in rows}
    by_path: dict[str, list[R]] = defaultdict(list)
    for a in unique.values():
        if a["path"]:
            by_path[a["path"]].append(a)
    after = str(done.get("after", "")) if done.get("head") == head else ""
    paths = [p for p in sorted(by_path) if p > after]
    unparsed, failed = await _unparsed(subject, org, cns), set[str]()
    finished = True
    for i in range(0, len(paths), _PATHS_PER_WRITE):
        if _stops_before(i, until):
            finished = False  # the progress cursor holds the last path done
            break
        part = paths[i : i + _PATHS_PER_WRITE]
        known = len(unparsed)
        moves = await _recheck_paths(
            subject, org, cns, by_path, part, changed, head, files, unparsed, failed
        )
        await subject.write_moves(org, cns, await subject.current(org, moves), head)
        if changed is None:
            # no range (a rewind, a force-push): every link was checked at the head, so the
            # ones that did not move are covered at it, not left on a commit off its history
            moved = {id(m.row) for m in moves}
            skip = unparsed | failed
            await subject.write_covered(
                org,
                cns,
                [a for p in part if p not in skip for a in by_path[p] if id(a) not in moved],
                head,
            )
        result.rechecked += len(moves)
        if len(unparsed) > known:  # owed before the cursor moves past them
            await _set_unparsed(subject, org, cns, unparsed)
        await progress.write({"head": head, "after": part[-1]})
    if finished:
        await progress.clear()
    if failed:
        result.errors.append(f"recheck {org}/{cns}: did not parse: {', '.join(sorted(failed))}")
    return finished


async def _recheck_paths[R: FollowRow](
    subject: AnchorSubject[R],
    org: str,
    cns: str,
    by_path: dict[str, list[R]],
    paths: list[str],
    changed: Range | None,
    head: str,
    files: RepoReads,
    unparsed: set[str],
    failed: set[str],
) -> list[Move[R]]:
    """The moves of the links on `paths`. A path whose own file does not parse keeps its
    links as they were and joins `unparsed`, to be retried; the file read joins `failed`.
    So does the path of a link the re-hash could not bring to these rules: no hash is
    compared with one made under other rules."""
    version = fingerprint_version()
    unparsed |= {p for p in paths for a in by_path[p] if a["fingerprint_version"] != version}
    ours = {p: [a for a in by_path[p] if a["fingerprint_version"] == version] for p in paths}
    rows = [a for p in paths for a in ours[p]]
    try:
        return await _recheck(subject, org, cns, rows, changed, head, files)
    except code.ParseFailed:
        pass
    moves: list[Move[R]] = []
    for p in paths:
        try:
            moves += await _recheck(subject, org, cns, ours[p], changed, head, files)
        except code.ParseFailed as e:
            unparsed.add(p)
            failed.add(e.path)
    return moves


async def retry_unparsed[R: FollowRow](
    subject: AnchorSubject[R],
    org: str,
    cns: str,
    head: str,
    files: RepoReads,
    result: FollowResult,
    *,
    until: float = math.inf,
) -> None:
    """Recheck the links on the paths a pass could not parse, each from the commit it was
    last checked at: their rows read once, then rechecked and written `_PATHS_PER_WRITE`
    paths at a time in path order, starting after the last path a cut retry reached and
    wrapping round. A path that still does not parse, and every path of the chunks not
    started once `until` has passed, is retried again next pass. `files` reads a
    commit's range once, however many chunks hold links checked at it."""
    parked = sorted(await _unparsed(subject, org, cns))
    if not parked or not head:
        return
    resume = unparsed_after_cursor(subject.cursor_namespace, org, cns)
    after = await resume.read()
    # paths that stay parked at the front of the order (rows awaiting a re-hash, a file
    # that still does not parse) would otherwise take the time of every cut call
    start = bisect.bisect_right(parked, after)
    paths = parked[start:] + parked[:start]
    # read once, as `follow` reads: a link one chunk moves onto a later chunk's path is
    # not rechecked and written a second time
    by_path: dict[str, list[R]] = defaultdict(list)
    for a in await subject.rows_for_paths(org, cns, parked):
        by_path[a["path"]].append(a)
    still, failed, finished = set[str](), set[str](), True
    for i in range(0, len(paths), _PATHS_PER_WRITE):
        if _stops_before(i, until):
            finished = False
            still.update(paths[i:])  # not reached: left parked
            await resume.write(paths[i - 1])
            break
        rows = [a for p in paths[i : i + _PATHS_PER_WRITE] for a in by_path[p]]
        part_still, part_failed = await recheck_rows(subject, org, cns, head, files, result, rows)
        still |= part_still
        failed |= part_failed
    if finished and after:
        await resume.clear()  # every parked path was reached
    if failed:
        result.errors.append(f"recheck {org}/{cns}: did not parse: {', '.join(sorted(failed))}")
    await _set_unparsed(subject, org, cns, still)


async def recheck_rows[R: FollowRow](
    subject: AnchorSubject[R],
    org: str,
    cns: str,
    head: str,
    files: RepoReads,
    result: FollowResult,
    links: list[R],
    *,
    cover: bool = False,
) -> tuple[set[str], set[str]]:
    """Recheck `links` at `head`, each from the commit it was last checked at; the paths
    that still do not parse, and those that failed this time. With `cover`, a link that
    did not move and whose file parsed is written covered."""
    by_commit: dict[str, list[R]] = defaultdict(list)
    for a in links:
        by_commit[a["checked_commit"]].append(a)
    still, failed, version = set[str](), set[str](), fingerprint_version()
    for commit, rows in by_commit.items():
        # rows of another version are parked, not compared (`_recheck_paths`): no diff
        # for them alone
        ours = any(a["fingerprint_version"] == version for a in rows)
        changed = await files.range(commit, head) if commit and ours else None
        by_path: dict[str, list[R]] = defaultdict(list)
        for a in rows:
            by_path[a["path"]].append(a)
        paths_now = sorted(by_path)
        moves = await _recheck_paths(
            subject, org, cns, by_path, paths_now, changed, head, files, still, failed
        )
        await subject.write_moves(org, cns, await subject.current(org, moves), head)
        if cover:
            moved = {id(m.row) for m in moves}
            await subject.write_covered(
                org,
                cns,
                [a for a in rows if id(a) not in moved and a["path"] not in still | failed],
                head,
            )
        result.rechecked += len(moves)
    return still, failed


async def catch_up[R: FollowRow](
    subject: AnchorSubject[R],
    org: str,
    cns: str,
    head: str,
    files: RepoReads,
    result: FollowResult,
    *,
    batch: int,
) -> None:
    """Cover the links an older build inserted, which no lease ordered against a pass. A
    pass at an unchanged head follows nothing, so a link built at another commit would
    keep its state; a read serves such a link only once it is covered. Each link not
    covered and not checked at `head` is rechecked from its own commit and written
    covered, a page of the batch size per pass in key order; a link whose file does not
    parse stays uncovered and is retried."""
    seen = Cursor[dict[str, Any]](f"seen/{org}/{cns}", {}, namespace=subject.cursor_namespace)
    cursor = await seen.read()
    after = tuple(cursor["after"]) if cursor.get("after") else None
    links, nxt = await subject.uncovered(org, cns, head, after=after, limit=batch)
    still, failed = await recheck_rows(subject, org, cns, head, files, result, links, cover=True)
    await _set_unparsed(subject, org, cns, await _unparsed(subject, org, cns) | still)
    if failed:
        result.errors.append(f"recheck {org}/{cns}: did not parse: {', '.join(sorted(failed))}")
    if nxt:
        await seen.write({"after": list(nxt)})
    else:
        await seen.clear()


async def _unparsed[R: FollowRow](subject: AnchorSubject[R], org: str, cns: str) -> set[str]:
    return set(await unparsed_cursor(subject.cursor_namespace, org, cns).read())


async def _set_unparsed[R: FollowRow](
    subject: AnchorSubject[R], org: str, cns: str, paths: set[str]
) -> None:
    await unparsed_cursor(subject.cursor_namespace, org, cns).write(sorted(paths))


async def _lost[R: FollowRow](
    subject: AnchorSubject[R], org: str, cns: str, paths: set[str]
) -> list[R]:
    """The links lost for at most `_LOST_SEARCHED_DAYS`: every unresolved one (a rival
    candidate may have gone anywhere), and the missing ones whose name the index places
    in one of `paths`. One lost longer is rechecked only when its own file changes."""
    lost = await subject.lost(org, cns, days=_LOST_SEARCHED_DAYS)
    unresolved = [a for a in lost if a["state"] == "unresolved"]
    missing = [a for a in lost if a["state"] == "missing" and a["qualified_name"]]
    names = sorted({bare_name(a["qualified_name"]) for a in missing})
    if not names or not paths:
        return unresolved
    found = {d.name for d in await code.candidates(org, cns, names=names) if d.path in paths}
    return unresolved + [a for a in missing if bare_name(a["qualified_name"]) in found]


async def _recheck[R: FollowRow](
    subject: AnchorSubject[R],
    org: str,
    cns: str,
    rows: list[R],
    changed: Range | None,
    head: str,
    files: RepoReads,
) -> list[Move[R]]:
    """The moves of these links rechecked at `head`, each followed over `changed` or
    from its own commit."""
    found: list[_Read[R]] = []
    lost: dict[str, str] = {}  # qualified name -> the path it was lost from
    for a in rows:
        checked, own = a["checked_commit"], changed
        if changed is not None and checked not in ("", changed.base):
            if not await files.is_ancestor(checked, changed.base):
                # checked after the range starts: followed from its own commit
                if await files.is_ancestor(head, checked):
                    continue  # checked at or after head: nothing to do
                own = await files.range(checked, head)
        before = link_of(a)
        now = own.paths.get(before.path, before.path) if own else before.path
        here = await files.at(head, now) if now else None
        now, defs = (now, here.defs) if here is not None else ("", [])
        renamed, gone = Successor(None), False
        if before.qualified_name and locate(before, now, defs) is None:
            # a link already missing is not handed to a definition added since: only its
            # own name coming back, here or elsewhere, finds it again
            if defs and before.state != "missing":
                renamed = await _renamed(files, before, a, now, head)
            gone = renamed.definition is None
            if gone:
                lost[before.qualified_name] = before.read_path
        found.append(_Read(a, own, before, now, defs, renamed, gone))
    elsewhere = await _elsewhere(org, cns, lost)
    in_files = await subject.file_reads(org, cns, [(r.row, r.now) for r in found], head, files)
    moves: list[Move[R]] = []
    for r, file in zip(found, in_files, strict=True):
        if file and file.replaced:
            # the file now defines what the subject names: the finer links replace it
            moves += [anchored(r.row, d, head) for d in file.defined] or [Move(r.row, None)]
            continue
        renamed, far = r.renamed, []
        candidates: list[Definition] = []
        mirror_unsure = False
        if r.lost:
            # the index's namesakes, and the mirror's: the index may not hold the files a
            # commit past the ingest's per-commit cap changed, or still hold their old text
            mirror = await _in_mirror(files, r, head)
            # a mirror git cannot read, or a found definition it cannot fingerprint,
            # leaves the link unsure where the index's namesakes do not settle it
            mirror_unsure = mirror is None and r.before.state != "missing"
            both = [*elsewhere.get(r.before.qualified_name, []), *(mirror or [])]
            candidates = list({(d.path, d.qualified_name): d for d in both}.values())
        if candidates:
            new = await _namesakes(files, r.before, r.row, candidates, r.range, head)
            if new is None and r.before.state != "missing":
                renamed = Successor(None, uncertain=True)  # cannot tell: a live link is unsure
            far = new or []
        renamed = await _moved(files, r, renamed, far, mirror_unsure, head)
        after = recheck(
            r.before,
            path_now=r.now,
            here=r.defs,
            renamed=renamed.definition,
            renamed_exactly=renamed.exact,
            elsewhere=far,
            uncertain=renamed.uncertain or mirror_unsure,
            carried=renamed.carried,
            cited=file.cited if file else "",
            head=head,
        )
        if after != r.before:
            moves.append(Move(r.row, after))
    return moves


async def _moved[R: FollowRow](
    files: RepoReads,
    r: _Read[R],
    renamed: Successor,
    far: list[Definition],
    mirror_unsure: bool,
    head: str,
) -> Successor:
    """What a link found under no name it had became where it may have moved; `renamed`
    as it is for any other link, and for one already missing: only its own name finds
    that one again. First with its tokens under another name, in any file or scope: the
    only one is it, whatever the searches of its own file and name left unsure, and
    several, or one another removed definition had too, leave it unsure: no edited
    definition outweighs its tokens. Then edited, unless the same-file search left it
    unsure for more than new definitions there that were each compared with it, none
    close: in another module under its name (`far`), or under another name. Not found
    there either, it is as unsure as any of the searches left it."""
    if (
        not r.lost
        or renamed.definition is not None
        or r.before.state == "missing"
        or locate(r.before, r.now, r.defs, elsewhere=far) is not None
    ):
        return renamed
    unsure, whole = renamed.uncertain, Successor(None)
    edits = not unsure or renamed.unmatched
    # its tokens alone, where the edited search does not look for them first: before a
    # namesake with an edit (`far`), and where the edited rules are withheld
    if not mirror_unsure and (far or not edits):
        whole = await _renamed_elsewhere(files, r, head, edited=False)
    if whole.definition is not None or whole.exact:
        return whole
    if edits:
        if far:
            renamed = await _moved_and_edited(files, r.before, r.row, far, head)
        if not mirror_unsure and renamed.definition is None:
            if not renamed.uncertain or renamed.unmatched:
                renamed = await _renamed_elsewhere(files, r, head, edited=True)
    if renamed.definition is not None:
        return renamed
    return replace(renamed, uncertain=unsure or whole.uncertain or renamed.uncertain)


async def _in_mirror[R: FollowRow](
    files: RepoReads, r: _Read[R], head: str
) -> list[Definition] | None:
    """The definitions of the lost link's name, inside their module, that the mirror holds
    at `head` in the files changed since `_searched_from`: what the index may not hold
    yet. It only adds to the index's namesakes; None when git cannot be read or a found
    definition cannot be fingerprinted: then a live link is unsure."""
    qn = r.before.qualified_name
    if r.before.state == "missing" and r.range is None:
        return []  # a full recheck of a link long gone: the index decides, as before
    base = _searched_from(r.before, r.row, r.range)
    limit = files.limits.naming_files
    paths = await files.containing(base, head, unnumbered(bare_name(qn)), limit=limit)
    if paths is None:
        return None
    local, found = local_name(qn, r.before.read_path), []
    for path in paths:
        try:
            names = await files.names(head, path)
            # None only for a file missing at head, which `containing` never returns
            for name in names or ():
                if local_name(name, path) == local:
                    found += await files.defs(head, path, name)
        except code.ParseFailed:
            # its names were read, its fingerprints were not: the index holds the file's
            # definitions, so the mirror cannot tell, as on the index's path
            return None
    return found


async def _namesakes(
    files: RepoReads,
    before: Link,
    a: FollowRow,
    candidates: list[Definition],
    changed: Range | None,
    head: str,
) -> list[Definition] | None:
    """The namesakes in `candidates` (other files') that appeared after the lost link's
    code was last in its own file; None when that cannot be told (a file read does not
    parse), or when more than `_MAX_ELSEWHERE` files were touched since."""
    try:
        return await _new_namesakes(files, before, a, candidates, changed, head)
    except code.ParseFailed:
        return None


def _searched_from(before: Link, a: FollowRow, changed: Range | None) -> str:
    """The commit a lost link's new place is looked for from: the range's start for a
    live link, the link's own check for one lost before."""
    live = changed is not None and before.state not in LOST_STATES
    return changed.base if changed is not None and live else str(a["checked_commit"])


async def _new_namesakes(
    files: RepoReads,
    before: Link,
    a: FollowRow,
    candidates: list[Definition],
    changed: Range | None,
    head: str,
) -> list[Definition] | None:
    start = _searched_from(before, a, changed)
    local = local_name(before.qualified_name, before.read_path)
    anchor = await _last_in_place(files, before, start, head, local)
    touched = await files.touched(anchor, head) if anchor else None
    if anchor is None or touched is None:
        return None
    paths = {c.path for c in candidates if c.path in touched}
    if len(paths) > _MAX_ELSEWHERE:
        return None  # a name every test file defines, all of them edited: too many to weigh
    old_path = await files.renamed_from(anchor, head, sorted(paths)) if paths else {}
    if old_path is None:
        return None
    new = []
    for c in candidates:
        if c.path not in paths:
            continue
        origin = old_path.get(c.path, c.path)
        if origin != before.read_path and await _defines(files, anchor, origin, local):
            continue  # the name was there: another definition
        new += await files.defs(head, c.path, c.qualified_name)  # new, or its own file moved
    return new


async def _last_in_place(
    files: RepoReads, before: Link, start: str, head: str, local: str
) -> str | None:
    """The last commit after `start` whose version of the link's file (followed through
    renames) still defines `local`: `head` when it still does; None when the history
    cannot tell."""
    key = (files.org, files.cns, start, before.read_path, local)
    if (known := _anchors.get(key)) is not None and await files.is_ancestor(known[0], head):
        return known[1]  # the commit that removed it is still in this history
    path, since = before.read_path, start
    while True:
        edits = await files.edits_of(since, head, path, local)
        if edits is None or len(edits) > _MAX_EDITS:
            return None  # too many versions to read: unsure
        for commit, parent in edits:
            if await _defines(files, commit, path, local):
                continue
            renamed = await files.range(parent, commit)
            moved_to = renamed.paths.get(path, "") if renamed else ""
            if moved_to and moved_to != path and await _defines(files, commit, moved_to, local):
                path, since = moved_to, commit  # the file renamed with it: follow it there
                break
            if not await _defines(files, parent, path, local):
                return None  # it went at a commit the filter missed: unsure
            _anchors.put(key, (commit, parent))
            return parent
        else:
            # no commit read lost it: it is there, or it went in a way the filter missed
            return head if await _defines(files, head, path, local) else None


async def _defines(files: RepoReads, commit: str, path: str, local: str) -> bool:
    """`path` at `commit` defines a name that is `local` inside its module."""
    names = await files.names(commit, path)
    return names is not None and any(local_name(qn, path) == local for qn in names)


async def _moved_and_edited(
    files: RepoReads, before: Link, a: FollowRow, new: list[Definition], head: str
) -> Successor:
    """The one definition with its name in another module among `new` (namesakes new
    since the link was in place), edited as it moved: followed as changed when its text
    is close to the old, else (with several) unsure."""
    local = local_name(before.qualified_name, before.read_path)
    namesakes = list(
        {d.path: d for d in new if local_name(d.qualified_name, d.path) == local}.values()
    )
    if len(namesakes) != 1:
        return Successor(None, uncertain=bool(namesakes))
    (d,) = namesakes
    checked = a["checked_commit"]
    key = ("elsewhere", checked, before.read_path, before.qualified_name, head, d.path)
    if (known := files.successors.get(key)) is not None:
        return known
    try:
        old, here = await files.at(checked, before.read_path), await files.at(head, d.path)
    except code.ParseFailed:
        return Successor(None, uncertain=True)
    was = [x for x in old.defs if x.qualified_name == before.qualified_name] if old else []
    if old is None or here is None or not was:
        return Successor(None, uncertain=True)
    then, now = Side(before.read_path, old.defs, old.lines), Side(d.path, here.defs, here.lines)
    close = await asyncio.to_thread(close_to, was[0], d, then, now)
    files.successors[key] = Successor(d) if close else Successor(None, uncertain=True)
    return files.successors[key]


async def _renamed_elsewhere[R: FollowRow](
    files: RepoReads, r: _Read[R], head: str, *, edited: bool
) -> Successor:
    """What the lost link's definition became in another file or scope
    (`successor.elsewhere`), among the definitions new since `_searched_from` in the
    files changed since: the one with its tokens, also under a name its file had for
    another text (`successor.retaken`), or with `edited` one with a close text. A range
    of more than `_MAX_ELSEWHERE` files is read only where a line of the definition is
    held, in as many files at most. No successor when the range brought no definition
    in or cannot be read, or the link's last-read text cannot. A
    link already unresolved is unsure over a range not read whole, unless that read
    names its successor: its range starts at its own commit and only grows, and the
    candidates that left it unresolved may still be there, in a file that holds none of
    its lines as written."""
    checked, path = r.row["checked_commit"], r.before.read_path
    base = _searched_from(r.before, r.row, r.range)
    how = "edited" if edited else "whole"
    key = ("renamed", how, checked, path, r.before.qualified_name, base, head)
    if (known := files.successors.get(key)) is not None:
        return known
    turnover = await files.turnover(base, head, limit=_MAX_ELSEWHERE)
    try:
        old = await files.at(checked, path) if checked and await files.has(checked) else None
    except code.ParseFailed:
        old = None
    was = [d for d in old.defs if d.qualified_name == r.before.qualified_name] if old else []
    then = Side(path, old.defs, old.lines) if old else None
    # what a range not read whole leaves of a link already unresolved
    unread = Successor(None, uncertain=r.before.state == "unresolved")
    narrowed = turnover is None
    if narrowed and then is not None and was:
        # too wide to read whole: where its lines are
        turnover = await files.turnover_holding(
            base, head, own_lines(was[0], then), path, limit=_MAX_ELSEWHERE
        )
    if turnover is None:
        return unread
    if then is None or not was:
        return Successor(None)
    replaced = await files.replaced(base, head, retaken(was[0], then, turnover.kept))
    if not replaced and not any(side.defs for side in turnover.new):
        return unread if narrowed else Successor(None)
    # comparing texts is CPU work: off the loop, once per definition and pass
    found = await asyncio.to_thread(
        elsewhere,
        was[0],
        then,
        turnover.new,
        turnover.gone,
        turnover.kept,
        edited=edited,
        replaced=replaced,
    )
    if narrowed and found.definition is None and unread.uncertain:
        found = replace(found, uncertain=True)
    files.successors[key] = found
    return found


async def _renamed(files: RepoReads, before: Link, a: FollowRow, now: str, head: str) -> Successor:
    """What the linked definition became at `head` in `now` when its name is gone there
    (`successor.successor`): read against the file as the link was last checked."""
    checked = a["checked_commit"]
    key = ("here", checked, before.read_path, before.qualified_name, head, now)
    if (known := files.successors.get(key)) is not None:
        return known
    if checked and not await files.has(checked):
        return Successor(None, uncertain=True)  # its last-read code went with a rewrite
    old = await files.at(checked, before.read_path)
    here = await files.at(head, now) if now else None
    was = [d for d in old.defs if d.qualified_name == before.qualified_name] if old else []
    if old is None or here is None or not was:
        return Successor(None)
    # comparing texts is CPU work: off the loop, once per definition and pass
    then, at_head = Side(before.read_path, old.defs, old.lines), Side(now, here.defs, here.lines)
    found = await asyncio.to_thread(successor, was[0], then, at_head)
    files.successors[key] = found
    return found


async def _elsewhere(org: str, cns: str, lost: dict[str, str]) -> dict[str, list[Definition]]:
    """qualified name -> the index's definitions that may be it in another file: the
    same qualified name, or the same name inside its module (moved into another
    module)."""
    out: dict[str, list[Definition]] = defaultdict(list)
    if not lost:
        return out
    by_local: dict[str, list[str]] = defaultdict(list)
    for qn, path in lost.items():
        by_local[local_name(qn, path)].append(qn)
    found = await code.candidates(org, cns, qualified_names=list(lost))
    found += await code.candidates(org, cns, names=sorted({bare_name(qn) for qn in lost}))
    for c in {(c.path, c.qualified_name): c for c in found}.values():
        same = [c.qualified_name] if c.qualified_name in lost else []
        for qn in dict.fromkeys(same + by_local.get(local_name(c.qualified_name, c.path), [])):
            out[qn].append(c)
    return out


def anchored[R: FollowRow](r: R, here: Definition, head: str) -> Move[R]:
    """The move that links `r` (a pending name, or a file link) to `here`, a definition
    the head has: anchored where it is now."""
    row = cast(
        R,
        {
            **r,
            "anchored_commit": head,
            "anchored_path": here.path,
            "anchored_hash": here.body_hash,
            "anchored_name": here.qualified_name,
            "baseline_commit": "",  # the baseline is the new anchor
            "fingerprint_version": fingerprint_version(),  # hashed just now
        },
    )
    link = Link(
        path=here.path,
        qualified_name=here.qualified_name,
        body_hash=here.body_hash,
        start_line=here.start_line,
        end_line=here.end_line,
        checked_hash=here.body_hash,
    )
    return Move(row, link)


# the earlier identities a link keeps: a branch may still have any of them
_FORMER = 16


def former_of(a: FollowRow, moved_from: bool) -> dict[str, list[Former]]:
    """The identities `a` had before, oldest first, with the one it leaves when it moves."""
    former = list(a["former"])
    if moved_from:
        commit, path, name = baseline_source(a)
        former.append(
            Former(
                path=a["path"],
                name=a["qualified_name"],
                hash=a["body_hash"],
                baseline_commit=commit,
                baseline_path=path,
                baseline_name=name,
            )
        )
    return {"former": former[-_FORMER:]}


def baseline_source(a: FollowRow) -> tuple[str, str, str]:
    """(commit, path, qualified name) of the text `a`'s baseline hashes: the anchor,
    unless a rename moved the baseline onto the renamed text."""
    if a["baseline_commit"]:
        return a["baseline_commit"], a["baseline_path"], a["baseline_name"]
    return a["anchored_commit"], a["anchored_path"], a["anchored_name"]


def baseline_moved(a: FollowRow, link: Link, head: str) -> dict[str, str]:
    """Where the moved link's baseline text is now: the renamed text at `head` when the
    move rebased the baseline onto it, else where it was."""
    if link.body_hash == a["body_hash"] or link.body_hash != link.checked_hash:
        return {}
    return {
        "baseline_commit": head,
        "baseline_path": link.path,
        "baseline_name": link.qualified_name,
    }


def checked_at(a: FollowRow, state: str, head: str) -> str:
    """The commit a link now in `state` is checked at: one not found keeps the commit it
    was last read at."""
    return a["checked_commit"] if state in LOST_STATES and a["checked_commit"] else head


def check_time(state: str, stored: datetime, now: datetime) -> datetime:
    """When a row found unchanged in `state` is checked: a lost one keeps the time it was
    lost at (`stored`), which `AnchorSubject.lost` counts its days from."""
    return stored if state in LOST_STATES else now


def baseline_prints(d: Definition) -> dict[str, Any]:
    """The print columns of a row baselined on `d`: each print, and its checked copy."""
    return {
        "body_hash": d.body_hash,
        "checked_hash": d.body_hash,
        "sig_hash": d.sig_hash,
        "checked_sig_hash": d.sig_hash,
        "doc_blind_hash": d.doc_blind_hash,
        "checked_doc_blind_hash": d.doc_blind_hash,
        "own_hash": d.own_hash,
        "checked_own_hash": d.own_hash,
    }


_CANDIDATE_FILES_MAX = 16  # not a setting: files a moved definition is looked for in


async def resolve_at(
    files: RepoReads, org: str, cns: str, name: str, path: str, at: str
) -> Definition | None:
    """The one definition at `at` that `name` names among the files the index places that
    name in, the one in `path` first (`resolve`): a definition a write resolved on the
    index may have moved by then."""
    found = await code.candidates(org, cns, names=[bare_name(name)])
    defs: list[Definition] = []
    for p in sorted({c.path for c in found})[:_CANDIDATE_FILES_MAX]:
        file = await files.at(at, p)
        defs += file.defs if file is not None else []
    return resolve(name, defs, [path])


async def rehashed_prints(
    files: RepoReads, r: FollowRow, at: str
) -> tuple[Definition, Definition] | None:
    """`r` hashed again under this build's rules: its baseline definition at `at`, where
    `baseline_source` places it, and the one it was last checked against, at its checked
    commit (the baseline when that one is gone there). None when the baseline is gone."""
    _, path, name = baseline_source(r)
    base = await files.defs(at, path, name)
    if not base:
        return None
    read_path = r["checked_path"] or r["path"]
    checked = await files.defs(r["checked_commit"] or at, read_path, r["qualified_name"])
    return base[0], checked[0] if checked else base[0]
