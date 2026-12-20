"""The one-time steps of a deployment's first boot under the Postgres authority. A step
carries the rows still owed of a table a full-stop release moved from ClickHouse to
Postgres: it copies them a page at a time and then empties the ClickHouse table, leaves its
rows frozen (`org_copy_step`, `heads_step`) or leaves it as the head's mirror
(`server.core.pg_registry`), or carries them its own way in one page call. A step that
copies by pages leaves out the rows of each erasure saga not completed, unless it orders
itself against erasure another way or says why it copies them, and its clear spares them
while that saga's ClickHouse step for the table still runs under the Postgres authority,
unless the rows expire on their own. `loom.mode_step_passes` records each step
(`boot.carry_moved_queues` runs them). `run_once` runs a step in one process; `run_split`
runs one too large for that in chunks every booting process takes. Why a step is sound and
what holds the erasure sagas back while one runs: docs/architecture/storage-layout.md, "How
a table moves".
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any, NamedTuple

from server.core import boot_copies, governance_journal, pg
from server.core.ch import sequential_reads
from server.core.datetimes import as_aware_utc
from server.core.logging_config import log_value

log = logging.getLogger("loom.mode_steps")

# Rows and bytes one page of a copy reads and commits; a larger row is a page alone.
PAGE_ROWS = 500  # not a setting: a bound on one statement and one transaction
PAGE_BYTES = 16 * 1024 * 1024  # not a setting: as above


def page_of[K](sized: Iterable[tuple[K, int]], limit: int = PAGE_BYTES) -> list[K]:
    """The leading keys of `sized`, (key, size) pairs, whose sizes add up to at most
    `limit`: the first key at least, however large it is."""
    page: list[K] = []
    total = 0
    for key, size in sized:
        if page and total + size > limit:
            break
        page.append(key)
        total += size
    return page


class Page(NamedTuple):
    """One page of a step: `insert(conn)` runs in the transaction that advances the cursor
    and returns the rows it inserted; `last` is the last key the page read, which must be
    JSON that jsonb stores (a tuple comes back as a list, and no text may hold a NUL), or
    None once nothing is left. A page with no key ends the step, and its insert, if any, may
    run again after a stop, so it inserts nothing twice (`ON CONFLICT DO NOTHING`)."""

    insert: Callable[[Any], Awaitable[int]] | None
    last: Any


class Step(NamedTuple):
    """What a step does: `page(after)` reads the page past the key `after` (None at the
    start), and `clear()`, if the step has one, submits the deletes of the ClickHouse tables
    the pages read. `read_ahead` reads the next page while the current one commits: only for
    a step whose page reads nothing an earlier page's insert writes."""

    page: Callable[[Any], Awaitable[Page]]
    clear: Callable[[], Awaitable[None]] | None = None
    read_ahead: bool = False


def cursor(key: Sequence[str]) -> list[str]:
    """A page's last key as a step's record keeps it, each column the hex of its UTF-8: a
    name in ClickHouse may hold a NUL, which a Postgres jsonb value cannot."""
    return [part.encode().hex() for part in key]


def key_of(cursor: Sequence[str]) -> tuple[str, ...]:
    """The key a step's recorded `cursor` names."""
    return tuple(bytes.fromhex(part).decode() for part in cursor)


class Split(NamedTuple):
    """A step copied in chunks (`run_split`): `plan()` returns the first cursor of each
    chunk (JSON), read once; `page(cursor)` reads a chunk's page past `cursor` and returns
    the chunk's next cursor as its `last`, None once the chunk is done; `clear()` runs
    once every chunk has passed, before the step's pass is recorded."""

    plan: Callable[[], Awaitable[list[Any]]]
    page: Callable[[Any], Awaitable[Page]]
    clear: Callable[[], Awaitable[None]] | None = None


# ---- a copy of the newest version of each key of a ClickHouse table ----------------------

# Versions a page of `heads_step` reads at most, its bytes cut at PAGE_BYTES: 500 rows of
# 2 KB are a tenth of a granule, which each page's FINAL read decompresses whole, so a page
# of PAGE_ROWS would read the table ten times over.
COPY_PAGE_VERSIONS = 5000  # not a setting: a bound on one statement

Key = tuple[str, str, str]


class Frozen(NamedTuple):
    """A ClickHouse ReplacingMergeTree(version) whose newest version of each key
    `heads_step` copies to Postgres, leaving its rows frozen: its name, its sort key of
    three String columns, the size of a row's large columns (an expression: the part of a
    row's size that varies), the columns a copied row is read with, and what the log calls
    a row."""

    table: str
    key: Key
    size: str
    columns: str
    what: str


def _beyond(key: Key, cmp: str, last: str, name: str) -> str:
    """Where a row's key compares `cmp` to the key bound as `{name}0`..`{name}2` (`last` on
    the last column) in the sort key's order, spelled column by column, since ClickHouse's
    key analysis skips a tuple comparison."""
    a, b, c = key
    return (
        f"({a} {cmp} {{{name}0:String}} OR ({a} = {{{name}0:String}}"
        f" AND ({b} {cmp} {{{name}1:String}} OR ({b} = {{{name}1:String}}"
        f" AND {c} {last} {{{name}2:String}}))))"
    )


def _bound(name: str, key: Key) -> dict[str, str]:
    return {f"{name}{i}": part for i, part in enumerate(key)}


async def head_keys(ch: Any, frozen: Frozen, after: Key) -> list[tuple[Key, int]]:
    """The next keys past `after`, up to COPY_PAGE_VERSIONS versions, in key order, each with
    its size. The read skips FINAL, so its LIMIT stops it once a page's rows are read; a
    key whose versions are not merged yet counts once, at the largest size read. The
    caller holds `sequential_reads`."""
    columns = ", ".join(frozen.key)
    rows = await ch.query_all(
        f"SELECT {columns}, {frozen.size} AS size FROM {frozen.table}"
        f" WHERE {_beyond(frozen.key, '>', '>', 'k')}"
        f" ORDER BY {columns} LIMIT {COPY_PAGE_VERSIONS}",
        params=_bound("k", after),
    )
    sizes: dict[Key, int] = {}
    for r in rows:
        key = (str(r[frozen.key[0]]), str(r[frozen.key[1]]), str(r[frozen.key[2]]))
        sizes[key] = max(sizes.get(key, 0), int(r["size"]))
    return list(sizes.items())


async def head_rows(ch: Any, frozen: Frozen, first: Key, last: Key) -> list[dict[str, Any]]:
    """The newest version of each key from `first` to `last`, in key order: a FINAL read of
    that range of the sort key alone. The caller holds `sequential_reads`."""
    rows = await ch.query_all(
        f"SELECT {frozen.columns} FROM {frozen.table} FINAL"
        f" WHERE {_beyond(frozen.key, '>', '>=', 'a')} AND {_beyond(frozen.key, '<', '<=', 'b')}"
        f" ORDER BY {', '.join(frozen.key)}",
        params={**_bound("a", first), **_bound("b", last)},
    )
    return [dict(r) for r in rows]


def heads_step(
    ch: Any,
    frozen: Frozen,
    *,
    copyable: Callable[[Mapping[str, Any]], bool],
    encode: Callable[[list[dict[str, Any]]], list[list[Any]]],
    insert: Callable[[Any, list[list[Any]]], Awaitable[int]],
) -> Step:
    """A step that copies the newest version of each key of `frozen` to Postgres, a page
    per transaction: the next keys with their sizes, cut at COPY_PAGE_VERSIONS versions and
    PAGE_BYTES (a larger row a page alone, `page_of`), then those keys' rows read FINAL
    over their range, each page read while the page before commits. `encode(rows)` builds
    what the page's `insert(conn, columns)` binds, with the read. A row `copyable` refuses
    (text Postgres cannot store, a number past bigint) gets no head: it is left in
    ClickHouse, logged by its key, and counted when the walk ends. The step clears
    nothing."""
    skipped = 0
    named = f"{frozen.what}s copy"

    async def page(after: Any) -> Page:
        nonlocal skipped
        org, namespace, ident = key_of(after) if after else ("", "", "")
        keys = await head_keys(ch, frozen, (org, namespace, ident))
        if not keys:
            # A boot that resumed the walk counts the pages it read; an earlier boot logged
            # the keys of its own.
            if skipped:
                log.warning(
                    "%s: %d %s(s) Postgres cannot store left in ClickHouse",
                    named,
                    skipped,
                    frozen.what,
                )
            return Page(None, None)
        kept = page_of(keys)
        rows = []
        for row in await head_rows(ch, frozen, kept[0], kept[-1]):
            if copyable(row):
                rows.append(row)
                continue
            skipped += 1
            log.warning(
                "%s: %s %r holds text Postgres cannot store or a number past bigint; left in"
                " ClickHouse",
                named,
                frozen.what,
                tuple(str(row[c]) for c in frozen.key),
            )
        columns = encode(rows)
        return Page(lambda conn: insert(conn, columns), cursor(kept[-1]))

    # A page reads ClickHouse alone, so the next is read while this one commits.
    return Step(page, read_ahead=True)


_LOCK = "SELECT pg_advisory_lock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_TRY_LOCK = "SELECT pg_try_advisory_lock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_UNLOCK = "SELECT pg_advisory_unlock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_READ = "SELECT cursor, passed_at FROM loom.mode_step_passes WHERE step = $1"
_ADVANCE = (
    "INSERT INTO loom.mode_step_passes (step, cursor) VALUES ($1, $2) "
    "ON CONFLICT (step) DO UPDATE SET cursor = EXCLUDED.cursor"
)
_PASS = (
    "INSERT INTO loom.mode_step_passes (step, passed_at) VALUES ($1, now()) "
    "ON CONFLICT (step) DO UPDATE SET cursor = NULL, passed_at = EXCLUDED.passed_at"
)
_CHUNKS = (
    "SELECT step FROM loom.mode_step_passes "
    "WHERE starts_with(step, $1 || '/') AND passed_at IS NULL ORDER BY step"
)
_PASS_CHUNK = "UPDATE loom.mode_step_passes SET passed_at = now() WHERE step = $1"
_DROP_CHUNKS = "DELETE FROM loom.mode_step_passes WHERE starts_with(step, $1 || '/')"
# Seconds a process with no free chunk waits before it looks again.
# not a setting: a chunk takes seconds to minutes, and the wait delays only this boot
POLL_S = 2.0
_PASSED = (
    "SELECT step FROM loom.mode_step_passes WHERE step = ANY($1::text[]) AND passed_at IS NOT NULL"
)


async def run_once(name: str, step: Step) -> int:
    """Run the step `name` from its recorded cursor, under a session advisory lock on its
    name, unless it has passed; the rows it inserted. A step copies rows between stores and
    changes no value, so its governance rows write no journal record."""
    with governance_journal.ungoverned("a one-time step copies rows between stores"):
        return await _run_once(name, step)


async def _run_once(name: str, step: Step) -> int:
    copied = 0
    async with pg.migration_session() as conn:
        # Held until the session ends: a process booting beside this one waits here and
        # then finds the step passed.
        await conn.execute(_LOCK, name)
        row = await conn.fetchrow(_READ, name)
        if row is not None and row["passed_at"] is not None:
            return 0
        page = await _read_page(step, None if row is None else row["cursor"])
        while True:
            # The next page's read, run beside this page's commit; a failed commit drops it.
            ahead = None
            if step.read_ahead and page.last is not None:
                ahead = asyncio.create_task(_read_page(step, page.last))
            try:
                async with conn.transaction():
                    if page.insert is not None:
                        copied += await page.insert(conn)
                    if page.last is not None:
                        await conn.execute(_ADVANCE, name, page.last)
            except BaseException:
                if ahead is not None:
                    ahead.cancel()
                    # Wait for it: it does not outlive the step, and an error it raised is read.
                    await asyncio.gather(ahead, return_exceptions=True)
                raise
            if page.last is None:
                break
            page = await ahead if ahead is not None else await _read_page(step, page.last)
        if step.clear is not None:
            await step.clear()
        await conn.execute(_PASS, name)
    # A step that carries outside its pages' inserts logs its own counts.
    if copied:
        log.info("one-time step %s passed: %d rows copied", name, copied)
    else:
        log.info("one-time step %s passed", name)
    return copied


async def _read_page(step: Step, after: Any) -> Page:
    with sequential_reads():
        return await step.page(after)


class StepOpen(RuntimeError):
    """A table a one-time step moves to Postgres was reached before the step passed."""

    def __init__(self, step: str) -> None:
        self.step = step
        # `loom migrate` (without --target) runs every one-time step; a server start would
        # too, but a restore keeps every server stopped, so the text names the command alone.
        super().__init__(
            f"the upgrade's one-time step {step} has not passed: run `loom migrate`, then try again"
        )


async def require_passed(step: str) -> None:
    """Raise StepOpen until `step` has passed, for code a command runs on the table the step
    copies: one record read."""
    if await open_steps([step]):
        raise StepOpen(step)


async def run_split(step: str, split: Split) -> int:
    """Run `step` in chunks, with every process booting beside this one, unless it has
    passed; the rows this process inserted. Unjournalled, as `run_once`."""
    with governance_journal.ungoverned("a one-time step copies rows between stores"):
        return await _run_split(step, split)


async def _run_split(step: str, split: Split) -> int:
    copied = 0
    async with pg.migration_session() as conn:
        await conn.execute(_LOCK, step)
        row = await conn.fetchrow(_READ, step)
        if row is not None and row["passed_at"] is not None:
            return 0
        if row is None:
            with sequential_reads():
                chunks = await split.plan()
            async with conn.transaction():
                for n, cursor in enumerate(chunks):
                    await conn.execute(_ADVANCE, f"{step}/{n}", cursor)
                # The step's own row says the chunks are written.
                await conn.execute(_ADVANCE, step, {"chunks": len(chunks)})
        await conn.execute(_UNLOCK, step)
        while names := [r["step"] for r in await conn.fetch(_CHUNKS, step)]:
            taken = None
            for name in names:
                if await conn.fetchval(_TRY_LOCK, name):
                    taken = name
                    break
            if taken is None:
                await asyncio.sleep(POLL_S)
                continue
            copied += await _run_chunk(conn, taken, split.page)
            await conn.execute(_UNLOCK, taken)
        await conn.execute(_LOCK, step)
        row = await conn.fetchrow(_READ, step)
        if row is not None and row["passed_at"] is not None:
            return copied
        if split.clear is not None:
            await split.clear()
        async with conn.transaction():
            await conn.execute(_PASS, step)
            await conn.execute(_DROP_CHUNKS, step)
    log.info("one-time step %s passed: %d rows copied by this process", step, copied)
    return copied


async def _run_chunk(conn: Any, name: str, page: Callable[[Any], Awaitable[Page]]) -> int:
    """The chunk `name` from its cursor, which this session's lock holds; nothing when
    another process passed it between the list and the lock."""
    row = await conn.fetchrow(_READ, name)
    if row is None or row["passed_at"] is not None:
        return 0
    cursor = row["cursor"]
    copied = 0
    while True:
        with sequential_reads():
            read = await page(cursor)
        async with conn.transaction():
            if read.insert is not None:
                copied += await read.insert(conn)
            if read.last is None:
                await conn.execute(_PASS_CHUNK, name)
            else:
                await conn.execute(_ADVANCE, name, read.last)
        if read.last is None:
            return copied
        cursor = read.last


# The steps this process found passed. A passed step stays passed, so `ready` reads each
# record once a process.
_passed: set[str] = set()


async def ready(step: str) -> None:
    """`require_passed` before a statement on the table `step` copies, so nothing reads or
    writes it before the step passed: a command run beside a booting server or after a
    failed `loom migrate` would miss the rows not yet copied. Once the step is found passed,
    nothing is read again."""
    if step not in _passed:
        await require_passed(step)
        _passed.add(step)


def json_time(at: datetime | None) -> str | None:
    """A ClickHouse time (naive UTC) as the text a page's `jsonb_populate_recordset` reads
    into a timestamptz: with its offset, so the session's time zone does not shift it."""
    return None if at is None else as_aware_utc(at).isoformat()


async def open_steps(steps: Sequence[str], conn: Any = None) -> list[str]:
    """The steps of `steps` with no passed record, in their order: every one while
    `loom.mode_step_passes` is not migrated yet. Read on `conn` when given, else on this
    process's pool."""
    import asyncpg

    if not steps:
        return []
    try:
        rows = await (pg if conn is None else conn).fetch(_PASSED, list(steps))
    except asyncpg.exceptions.UndefinedTableError:
        return list(steps)
    passed = {r["step"] for r in rows}
    return [s for s in steps if s not in passed]


def org_copy_step(
    ch: Any,
    table: str,
    key: Sequence[str],
    columns: Sequence[str],
    copy_rows: Callable[[Any, list[dict[str, Any]]], Awaitable[int]],
    retired: Callable[[list[str]], Awaitable[list[str]]],
    *,
    partition: Sequence[str] = (),
) -> Step:
    """The step that copies the ClickHouse `table` of org rows into the Postgres table of
    the same name a page at a time in the order of `key`, the table's sort key, the table
    partitioned by `partition` or not at all (`boot_copies.walk`): `copy_rows(conn, rows)`
    inserts a page's `columns`, leaving a row already copied as it is. It skips the orgs
    deleting or deleted (`retired`), whose names are never used again, and an org whose
    name Postgres cannot store. No erasure saga reaches such a table, which holds no memory
    content, so no saga's scope is left out. The ClickHouse table stays as it was."""

    async def page(after: str | None) -> Page:
        found, last = await boot_copies.walk(ch, table, key, columns, after, partition=partition)
        if not found:
            return Page(None, last)
        orgs = []
        for org in sorted({str(r["org"]) for r in found}):
            if pg.unstorable(org):
                log.warning(
                    "the copy of %s skips org %s: Postgres cannot store its name",
                    table,
                    log_value(org),
                )
            else:
                orgs.append(org)
        kept = set(orgs) - set(await retired(orgs))

        async def insert(conn: Any) -> int:
            return await copy_rows(conn, [r for r in found if str(r["org"]) in kept])

        return Page(insert, last)

    return Step(page)
