"""Move a table with rows onto the sort or partition key a migration declares.

A migration declares a target layout with `-- loom: rebuild-if-empty <table>`
and a `CREATE TABLE loom.<table>` statement (`server/core/schema/table_rebuild.py`, which
owns the parsing, the layout comparison and the column check). The runner
rebuilds an empty table itself and refuses one with rows. This tool moves the
rows first, so the runner finds the target layout and records the file
without copying anything.

    python -P -m scripts.ops.table_rebuild --table code_test_facets --dry-run
    python -P -m scripts.ops.table_rebuild --table code_test_facets --yes
    python -P -m scripts.ops.table_rebuild --table code_test_facets --rollback --yes
    python -P -m scripts.ops.table_rebuild --table code_test_facets --drop-pre-rebuild --yes

It reads `LOOM_CH_*` like `loom migrate` and prints the ClickHouse it talks
to before anything else. Without `--yes` a changing action prints its plan
and stops. The steps of a rebuild:

0. Preflight: the server answers, the table is a ReplacingMergeTree with a
   version column (the target's engine argument: a `version` number or a
   `created_at` time, read as an integer), its disks have room for a second
   copy, and no earlier run's twin or rollback copy is in the way.
1. Create the twin `loom.<t>_rebuild` from the target statement and check it
   has exactly the live table's columns. The twin is the run's lock: a plain
   CREATE fails when another run made one, and the swap checks the twin is
   still the one this run created.
2. Run the declaring file's statements before the target, steps on the old
   layout (`server/core/schema/table_rebuild.py`), on the live table. Then copy
   every row, not FINAL, part by part in insert order (by partition, then
   first block), a part over `--batch-rows` in `_part_offset` ranges, with
   `--max-insert-threads` threads. The engine's version column decides which
   row wins, and among rows of one version the later insert, in the twin as in
   the live table.
3. Writes landing meanwhile sit in parts the copy has not seen: a merge or an
   insert makes a new part name. Each delta pass copies the parts not copied
   yet, until one comes back small. A row copied twice is a duplicate of the
   same version, which the engine collapses.
4. Verify: the row count under FINAL on both sides, and on a sample of keys
   the newest version of every key (its version and a hash of every column).
   A target that appends columns to the live key keeps apart rows the live
   table merges, so there both sides are compared by the live key: the keys
   each holds, and the newest version of each. A key written after the pass
   is skipped as in flight, a version in seconds counting the pass's own second,
   and a mismatch gets another delta pass before it fails the run.
5. Refuse to swap when a mutation (an erasure purge) or a lightweight update
   touched the live table after the copy started: the twin may hold rows it
   removed; an `ALTER` that ClickHouse runs as a mutation (dropping, renaming
   or retyping a column, dropping an index, a TTL) is refused here too. Rerun with
   `--restart`, after restating a schema `ALTER` in the migration's target.
   Refuse it too (exit 3) when an `ALTER` that is not a mutation (an index,
   a setting, a column's default or codec) moved the live table's
   metadata time since the twin's columns were checked: a rebuild does not
   carry it over either. An added column fails the next copy pass (exit 1, no
   swap), or the run exits 3 once the last verify pass ran.
6. The steps of step 2 again on the live table, a last delta pass, then
   `EXCHANGE TABLES`, then the old table becomes `loom.<t>_pre_rebuild`, and
   its merges are stopped. Two delta passes `--settle-s` apart copy what
   in-flight writers put into it after the swap. The steps then run once more,
   reading that old table and inserting into the live one, for the rows
   written in the last seconds before the exchange; a row written after it is
   on the new key, which they never read.
7. Check the result: the live table has the target layout and the rollback
   copy exists with the same columns.

A run is not resumable: an interrupted copy leaves the twin, and `--restart`
drops it and copies again. `--restart` drops a twin whether its run died or
is still going, so check no other run is live first (the plan prints when the
twin was created). A run stopped after its exchange and before both of its
`post-swap delta rows:` lines may leave rows written in the seconds around the
exchange in the old table alone: roll it back, drop the new-layout copy, and
run again. A run stopped after both lines leaves the steps' last run undone:
`--yes` again finds the table swapped and runs them, reading the old table; a
repeat writes rows the engine collapses.

Materialized views follow the name: a view reading the table and a view
writing to it both act on whichever table holds the name after the exchange.

`--rollback` exchanges `<t>_pre_rebuild` back in and copies into it every row
of the new layout whose old key and version it lacks, the rows written since
the swap at any version. A rollback stopped after its exchange is finished by
`--rollback --resume --yes`, which copies what the live table still lacks and
starts its merges, without exchanging. Run it before an erasure: an erasure
of the live table in between does not reach the new-layout copy, and the copy
brings its rows back. `--drop-pre-rebuild` drops the rollback copy once the
new layout has served long enough. `ABORT_REBUILD` in `LOOM_REBUILD_DIR` (or
`--abort-file`) stops the run between batches before the swap; the twin is
left for inspection and `--restart` drops it. Once a run reaches its exchange
it ignores the file and finishes its post-swap delta copies. An interrupted or failed run
prints what each of the three names holds and the next step.

Exit codes: 0 done or nothing to do, 2 aborted, 3 refused, 4 needs `--yes`,
5 verification failed, 6 touched by a mutation, 7 postcondition failed,
130 interrupted.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

if (_ROOT := str(Path(__file__).resolve().parents[2])) not in sys.path:  # run as a file
    sys.path.insert(0, _ROOT)

from server.core.paths import MIGRATIONS_DIR
from server.core.schema import table_rebuild as tr
from server.core.schema.replicated_mergetree import (
    ledger_uses_replicated_mergetree,
    replicated_mergetree_rewrite,
)
from server.core.schema.table_rebuild import (
    ABORTED,
    GATE_FAILED,
    OK,
    POSTCONDITION,
    REFUSED,
    TOUCHED,
    UNCONFIRMED,
    Aborted,
    log,
)

DELTA_SMALL_ROWS = 10_000
# Most live rows one pass of the rollback's copy back reads as a set of keys and versions.
COPY_BACK_SET_ROWS = 5_000_000
DELTA_MAX_PASSES = 8
VERIFY_ATTEMPTS = 5
DISK_HEADROOM = 1.1  # a second copy plus the parts merges write meanwhile

_FREE_SPACE_SQL = (
    "SELECT sum(toFloat64(free_space)) FROM system.disks WHERE name IN ("
    "SELECT arrayJoin(disks) FROM system.storage_policies WHERE policy_name = ("
    "SELECT storage_policy FROM system.tables "
    "WHERE database = currentDatabase() AND name = {t:String}))"
)

# A table's parts and their rows in insert order: a part name is
# `<partition>_<first block>_<last block>_<level>[_<mutation>]`.
PARTS_SQL = (
    "SELECT _part, count() FROM loom.{t} GROUP BY _part "
    "ORDER BY splitByChar('_', _part)[1], toUInt64(splitByChar('_', _part)[2])"
)


def batches(rows: int, size: int) -> list[tuple[int, int]]:
    """`_part_offset` ranges [lo, hi) covering a part of `rows` rows. Pure."""
    size = max(1, int(size))
    return [(lo, min(rows, lo + size)) for lo in range(0, max(rows, 1), size)]


def new_parts(now: dict[str, int], copied: set[str]) -> dict[str, int]:
    """The parts of `now` the copy has not read yet. Pure."""
    return {p: n for p, n in now.items() if p not in copied}


Row = tuple[tuple[Any, ...], int, int]  # (key, version, row hash) under FINAL


def compare_sample(live: list[Row], twin: list[Row], in_flight_above: int) -> list[tuple[Any, ...]]:
    """Keys whose newest (version, row hash) differ between the two sides,
    skipping keys the live table wrote after `in_flight_above`. A key that
    comes back twice from one side is a difference too: the two engines do
    not merge the same rows. Pure."""
    bad: set[tuple[Any, ...]] = set()
    sides: list[dict[tuple[Any, ...], tuple[int, int]]] = [{}, {}]
    for side, rows in zip(sides, (live, twin), strict=True):
        for key, version, digest in rows:
            if key in side:
                bad.add(key)
            side[key] = (version, digest)
    have, want = sides
    for key in set(have) | set(want):
        row = have.get(key)
        if row is not None and row[0] > in_flight_above:
            continue
        if row != want.get(key):
            bad.add(key)
    return sorted(bad, key=repr)


def reading_from(stmt: str, table: str, name: str) -> str:
    """`stmt` reading `loom.<name>` where it reads `loom.<table>`; the table it inserts into,
    named before its first SELECT, stays. Pure."""
    m = re.search(r"\bSELECT\b", stmt, re.IGNORECASE)
    at = m.start() if m else len(stmt)
    return stmt[:at] + re.sub(rf"\bloom\.{re.escape(table)}\b", f"loom.{name}", stmt[at:])


def compared_by(live: list[str], target: list[str]) -> list[str]:
    """The key the check compares the two tables by: the live one when the target appends
    columns to it, since a live row may then split into rows the target keeps apart, else
    the target's. Pure."""
    return live if len(target) > len(live) and target[: len(live)] == live else target


def counts_agree(live: int, twin: int, written_since: int) -> bool:
    """Every key the twin holds is live, and the live table holds at most one
    new key per row written since the copy's last pass. Pure."""
    return 0 <= live - twin <= written_since


def disk_refusal(table_bytes: int, free_bytes: float | None) -> str:
    """Why the disks cannot take a second copy of the table, or ''. Pure."""
    if free_bytes is None or free_bytes >= table_bytes * DISK_HEADROOM:
        return ""
    return (
        f"the table's disks have {free_bytes / 2**30:.1f} GiB free; a copy of its "
        f"{table_bytes / 2**30:.1f} GiB needs {DISK_HEADROOM:.1f}x that"
    )


class Rebuild:
    def __init__(self, ch: Any, args: argparse.Namespace) -> None:
        self.ch, self.a = ch, args
        self.t = args.table
        self.twin, self.pre = self.t + tr.TWIN_SUFFIX, self.t + tr.PRE_SUFFIX
        self.file, self.stmt = tr.find_target(self.t, Path(args.migrations_dir))
        self.steps = tr.find_steps(self.t, self.file, Path(args.migrations_dir))
        self.target = tr.layout_of(self.stmt)
        self.key = tr.key_columns(self.target.sorting_key)
        self.compared = self.key  # the live key instead, where the target splits its rows
        self.version = tr.version_column(self.stmt)
        # The engine's version as an integer, a DateTime in seconds: what the check and the
        # rollback order rows by.
        self.version_int = f"toUInt64(`{self.version}`)"
        self.copied: set[str] = set()
        self.rows_copied = 0
        # None until this run reaches its exchange, then whether it ran both post-swap delta
        # copies: which parts of the old table those copied is known to this run alone
        # (`copied`).
        self.settled: bool | None = None
        # False once this run's rollback reaches its exchange or its resumed copy: one that
        # returns has logged `ROLLED BACK:` and reports no next step.
        self.rolled_back: bool | None = None
        self.twin_uuid = ""
        self.live_meta: Any = None
        self.mod = 1
        self.abort = Path(args.abort_file) if args.abort_file else None

    # -- small reads -------------------------------------------------------
    def q(self, sql: str, **params: Any) -> list[Any]:
        return list(self.ch.query(sql, parameters=params, settings=tr.CONSISTENT).result_rows)

    def exists(self, name: str) -> bool:
        return tr.live_layout(self.ch, name) is not None

    def table_row(self, name: str) -> tuple[str, str, Any] | None:
        return tr.table_row(self.ch, name)

    def parts(self, name: str) -> dict[str, int]:
        """The parts of `name` and their rows, in insert order: by partition, then first
        block, so of two rows of one version the later insert is copied later too."""
        return {str(p): int(n) for p, n in self.q(PARTS_SQL.format(t=name))}

    def count_final(self, name: str) -> int:
        """The rows of `name` under FINAL; the live keys it holds, where the target splits
        them."""
        if self.compared == self.key:
            return int(self.q(f"SELECT count() FROM loom.{name} FINAL")[0][0])
        key = ", ".join(self.compared)
        return int(self.q(f"SELECT count() FROM (SELECT DISTINCT {key} FROM loom.{name})")[0][0])

    def max_version(self, name: str) -> int:
        return int(self.q(f"SELECT max({self.version_int}) FROM loom.{name}")[0][0] or 0)

    def aborted(self) -> bool:
        return bool(self.abort and self.abort.exists())

    # -- copy ---------------------------------------------------------------
    def run_steps(self, src: str) -> None:
        """The declaring file's steps on the old layout, reading `loom.<src>` and inserting
        into the live table: the live table itself before the swap, the old one after it."""
        for step in self.steps:
            self.ch.command(reading_from(step, self.t, src), settings=tr.CONSISTENT)
        if self.steps:
            log(f"ran {len(self.steps)} step(s) of {self.file} reading loom.{src}")

    def copy_part(self, src: str, dst: str, part: str, rows: int) -> None:
        sql = tr.copy_sql(
            src,
            dst,
            tr.insertable_columns(self.ch, self.t),
            "_part = {p:String} AND _part_offset >= {lo:UInt64} AND _part_offset < {hi:UInt64}",
        )
        for lo, hi in batches(rows, self.a.batch_rows):
            # The file means no swap: a run past its exchange finishes its delta copies.
            if self.settled is None and self.aborted():
                raise Aborted(f"abort file {self.abort} present; stopped mid-copy")
            self.ch.command(
                sql,
                parameters={"p": part, "lo": lo, "hi": hi},
                settings={
                    **tr.CONSISTENT,
                    "max_insert_threads": self.a.max_insert_threads,
                    "max_threads": max(2, self.a.max_insert_threads),
                    "insert_deduplicate": 0,
                },
            )
            time.sleep(self.a.pause_s)
        self.copied.add(part)
        self.rows_copied += rows

    def copy_new(self, src: str, dst: str) -> int:
        """Copy the parts of `src` not copied yet; the rows they held."""
        todo = new_parts(self.parts(src), self.copied)
        for part, rows in todo.items():
            self.copy_part(src, dst, part, rows)
        return sum(todo.values())

    def converge(self) -> None:
        for i in range(DELTA_MAX_PASSES):
            n = self.copy_new(self.t, self.twin)
            log(f"delta pass {i + 1}: {n} rows in parts not copied yet")
            if n <= DELTA_SMALL_ROWS:
                return
        log("delta passes did not settle; verifying anyway")

    # -- guards and checks ----------------------------------------------------
    def patch_parts(self) -> set[str]:
        return {
            str(r[0])
            for r in self.q(
                "SELECT name FROM system.parts "
                "WHERE database = currentDatabase() AND table = {t:String} "
                "AND active AND startsWith(name, 'patch')",
                t=self.t,
            )
        }

    def mutations(self, since: Any = None) -> int:
        """Mutations of the live table still running, or (with `since`) created since."""
        cond = "create_time >= {s:DateTime}" if since is not None else "NOT is_done"
        return int(
            self.q(
                "SELECT count() FROM system.mutations WHERE database = currentDatabase() "
                f"AND table = {{t:String}} AND {cond}",
                t=self.t,
                **({"s": since} if since is not None else {}),
            )[0][0]
        )

    def touched(self, started: Any, patches: set[str]) -> bool:
        """A mutation or a lightweight update reached the live table since `started`."""
        return bool(self.mutations(started) or self.patch_parts() - patches)

    def sample(self, name: str) -> list[Row]:
        key = ", ".join(self.compared)
        picked = f"WHERE cityHash64({key}) % {{m:UInt64}} = 0"
        if self.compared == self.key:
            cols = ", ".join(f"`{c}`" for c in tr.columns(self.ch, self.t))
            digest = f"cityHash64(toString(tuple({cols})))"
            sql = f"SELECT {key}, {self.version_int}, {digest} FROM loom.{name} FINAL {picked}"
        else:
            # Each live key's newest version alone: at one version the two engines may keep
            # different rows of a split key, so a row hash would differ.
            sql = (
                f"SELECT {key}, max({self.version_int}), 0 FROM loom.{name} {picked} GROUP BY {key}"
            )
        rows = self.q(sql, m=self.mod)
        return [(tuple(r[: len(self.compared)]), int(r[-2]), int(r[-1])) for r in rows]

    def verified(self) -> bool:
        self.mod = max(1, self.count_final(self.t) // max(1, self.a.sample_keys))
        # A version in seconds may still take rows in the second the pass starts in: those
        # count as written since the pass, as in the rollback.
        tick = int("DateTime" in str(tr.columns(self.ch, self.t)[self.version][0]))
        for attempt in range(1, VERIFY_ATTEMPTS + 1):
            above = self.max_version(self.t) - tick  # before the pass: rows up to it are copied
            self.copy_new(self.t, self.twin)
            twin_n, twin_s = self.count_final(self.twin), self.sample(self.twin)
            live_s, live_n = self.sample(self.t), self.count_final(self.t)
            written = f"SELECT count() FROM loom.{self.t} WHERE {self.version_int} > {above}"
            since = int(self.q(written)[0][0])
            bad = compare_sample(live_s, twin_s, above)
            log(
                f"verify {attempt}: FINAL rows live {live_n} twin {twin_n}, {since} rows written "
                f"since the pass; {len(bad)} of {len(live_s)} sampled keys differ"
            )
            if counts_agree(live_n, twin_n, since) and not bad:
                return True
            if not since:
                log("no write landed during the check, so the difference is real:", bad[:5])
                return False
        return False

    # -- preflight ------------------------------------------------------------
    def print_target(self) -> None:
        tr.print_target(self.ch, self.t)

    def preflight(self) -> str:
        """Why the live table cannot be rebuilt by this tool, or ''."""
        row = self.table_row(self.t)
        if row is None:
            return f"loom.{self.t} does not exist"
        if "ReplacingMergeTree" not in row[0]:
            return f"loom.{self.t} is a {row[0]}; the copy and the gate assume a ReplacingMergeTree"
        if not self.version or self.version not in tr.columns(self.ch, self.t):
            return f"loom.{self.t} has no version column to order the delta passes by"
        size = int(
            self.q(
                "SELECT sum(bytes_on_disk) FROM system.parts "
                "WHERE database = currentDatabase() AND table = {t:String} AND active",
                t=self.t,
            )[0][0]
            or 0
        )
        free = self.q(_FREE_SPACE_SQL, t=self.t)
        free_bytes = float(free[0][0]) if free and free[0][0] is not None else None
        free_text = "unknown" if free_bytes is None else f"{free_bytes / 2**30:.1f} GiB"
        log(f"  on disk {size / 2**30:.2f} GiB; free on its disks {free_text}")
        return disk_refusal(size, free_bytes)

    def refuse(self) -> str:
        """Why this run cannot start, or ''."""
        if self.exists(self.pre):
            return f"loom.{self.pre} exists: the next line names the step it waits for"
        twin = self.table_row(self.twin)
        if twin is not None and not self.a.restart:
            return (
                f"loom.{self.twin} (created {twin[2]}, {tr.row_count(self.ch, self.twin)} rows) "
                "is another run's lock or its leftover: pass --restart once no run is live"
            )
        if self.mutations():
            return f"loom.{self.t} has an unfinished mutation; wait for it"
        return ""

    def plan(self) -> None:
        live = tr.live_layout(self.ch, self.t)
        parts = self.parts(self.t)
        rows = sum(parts.values())
        log(f"loom.{self.t}: target from {self.file}")
        log(
            f"  live   sorting key ({live.sorting_key if live else '-'}) "
            f"partition ({live.partition_key if live else '-'})"
        )
        log(
            f"  target sorting key ({self.target.sorting_key}) "
            f"partition ({self.target.partition_key})"
        )
        log(
            f"  {rows} rows in {len(parts)} parts, "
            f"{sum(len(batches(n, self.a.batch_rows)) for n in parts.values())} batches"
        )
        if self.steps:
            log(
                f"  {len(self.steps)} step(s) on the old layout before the target: run on the "
                "live table before the copy and before the swap, then reading the old table"
            )

    def report_state(self) -> str:
        live, twin, pre = (tr.live_layout(self.ch, n) for n in (self.t, self.twin, self.pre))
        return tr.guidance(
            self.t,
            f"python -P -m scripts.ops.table_rebuild --table {self.t}",
            None if live is None else live == self.target,
            None if twin is None else twin == self.target,
            None if pre is None else pre == self.target,
            steps=bool(self.steps),
            settled=self.settled,
            rolled_back=self.rolled_back,
        )

    # -- the run ------------------------------------------------------------
    def run(self) -> int:
        live = tr.live_layout(self.ch, self.t)
        if live == self.target:
            self.plan()
            if self.steps and tr.live_layout(self.ch, self.pre) not in (None, self.target):
                return self.steps_after_swap()
            log("already on the target layout; nothing to do")
            return OK
        if live is not None:
            self.compared = compared_by(tr.key_columns(live.sorting_key), self.key)
        why = self.preflight()
        if not why:
            self.plan()
            why = self.refuse()
        if why:
            log("REFUSED:", why)
            return REFUSED
        from server.settings import settings

        if ledger_uses_replicated_mergetree(self.ch, settings.ch_replicated_mergetree):
            self.stmt = replicated_mergetree_rewrite(self.stmt)
        if self.a.dry_run:
            log("dry run: twin DDL follows; nothing changed")
            print(tr.twin_ddl(self.ch, self.t, self.stmt)[0])
            return OK
        if not self.a.yes:
            log("plan only: pass --yes to copy and swap")
            return UNCONFIRMED
        return self.copy_and_swap()

    def create_twin(self) -> str:
        """Create the twin; why not, or ''."""
        if self.exists(self.twin):  # refuse() let it through: --restart
            self.ch.command(f"DROP TABLE loom.{self.twin} SYNC")
        create, settings = tr.twin_ddl(self.ch, self.t, self.stmt)
        try:
            self.ch.command(create, settings=settings or None)
        except Exception as e:  # noqa: BLE001 - a lost CREATE race is a refusal, anything else too
            return f"could not create loom.{self.twin} (another run?): {str(e)[:160]}"
        tr.same_columns(self.ch, self.t, self.twin)
        row = self.table_row(self.twin)
        self.twin_uuid = row[1] if row else ""
        return ""

    def altered(self) -> bool:
        """A non-mutation ALTER (an index, a setting, a column's default or codec)
        moved the live table's metadata time since the twin's columns were checked
        (one second's precision)."""
        row = self.table_row(self.t)
        return row is None or row[2] != self.live_meta

    def still_ours(self) -> bool:
        row = self.table_row(self.twin)
        return row is not None and row[1] == self.twin_uuid

    def copy_and_swap(self) -> int:
        row = self.table_row(self.t)  # before the twin's column check, so any later ALTER shows
        self.live_meta = row[2] if row else None
        why = self.create_twin()
        if why:
            log("REFUSED:", why)
            return REFUSED
        started = self.q("SELECT now()")[0][0]
        patches = self.patch_parts()
        self.run_steps(self.t)
        t0 = time.time()
        n = self.copy_new(self.t, self.twin)
        log(f"copied {n} rows in {time.time() - t0:.1f} s")
        self.converge()
        if self.touched(started, patches):
            log(
                "REFUSED: a mutation or lightweight update touched the table during the copy; "
                "rerun with --restart (restate a schema ALTER in the migration's target first)"
            )
            return TOUCHED
        if not self.verified():
            log("GATE FAILED: the twin does not match; no swap. The twin is left for inspection")
            return GATE_FAILED
        if self.touched(started, patches):
            log(
                "REFUSED: a mutation or lightweight update touched the table during the check; "
                "rerun with --restart (restate a schema ALTER in the migration's target first)"
            )
            return TOUCHED
        if self.aborted():
            log("abort file present; no swap")
            return ABORTED
        if self.altered():
            log(
                f"REFUSED: loom.{self.t} was altered during the copy; no swap. A rebuild does "
                "not carry an ALTER over: restate it in the migration's target, then --restart"
            )
            return REFUSED
        if not self.still_ours():
            log(f"REFUSED: loom.{self.twin} is no longer the twin this run created; no swap")
            return REFUSED
        self.swap()
        return self.check_swapped()

    def swap(self) -> None:
        # The steps again first, so only the rows of the last seconds before the exchange
        # wait for their run after it.
        self.run_steps(self.t)
        self.copy_new(self.t, self.twin)
        # Set before the exchange: a signal held over it is raised as the pair ends.
        self.settled = False
        tr.swap_in(self.ch, self.t)
        for _ in range(2):
            time.sleep(self.a.settle_s)
            log("post-swap delta rows:", self.copy_new(self.pre, self.t))
        self.settled = True
        # The old table holds every row written before the exchange, under the old key.
        self.run_steps(self.pre)

    def steps_after_swap(self) -> int:
        """The steps' run after the swap, which a run stopped after its exchange left
        undone: reading the old table, inserting into the live one. A repeat writes again
        what an earlier run wrote, rows the engine collapses."""
        log(f"swapped: the step(s) run again, reading loom.{self.pre}")
        if self.a.dry_run:
            log("dry run: nothing changed")
            return OK
        if not self.a.yes:
            log("plan only: pass --yes to run them")
            return UNCONFIRMED
        self.run_steps(self.pre)
        return OK

    def check_swapped(self) -> int:
        live = tr.live_layout(self.ch, self.t)
        log("live", self.count_final(self.t), "rows under FINAL; layout", live)
        if live != self.target or not self.exists(self.pre) or self.exists(self.twin):
            log("POSTCONDITION FAILED: the names do not hold what the swap leaves")
            return POSTCONDITION
        tr.same_columns(self.ch, self.t, self.pre)
        return OK

    def rollback(self) -> int:
        if not self.exists(self.pre):
            log(f"REFUSED: no loom.{self.pre} to roll back to")
            return REFUSED
        live, kept = tr.live_layout(self.ch, self.t), tr.live_layout(self.ch, self.pre)
        if self.target not in (live, kept) or live is None or kept is None:
            log(f"REFUSED: neither loom.{self.t} nor loom.{self.pre} has the target layout")
            return REFUSED
        # The old layout live and the new one in the rollback copy: a rollback's exchange
        # ran, and only its log shows whether it finished.
        exchanged = live != self.target
        if exchanged and not self.a.resume:
            log(
                f"REFUSED: loom.{self.t} is the old layout and loom.{self.pre} the new one, so a "
                "rollback ran its exchange. It finished if it logged `ROLLED BACK:`; if not, "
                "--resume copies back what the live table still lacks"
            )
            return REFUSED
        if not exchanged and self.a.resume:
            log(
                f"REFUSED: --resume finishes a rollback that ran its exchange; loom.{self.t} is "
                "still the new layout"
            )
            return REFUSED
        old = live if exchanged else kept
        if exchanged:
            log(f"rollback: exchanged already; the rows loom.{self.t} lacks copied back again")
        else:
            log(
                f"rollback: loom.{self.pre} back in as loom.{self.t}, the rows it lacks copied back"
            )
        if not self.a.yes:
            log("plan only: pass --yes to roll back")
            return UNCONFIRMED
        self.rolled_back = False
        if not exchanged:
            self.ch.command(f"EXCHANGE TABLES loom.{self.t} AND loom.{self.pre}")
        key = tr.key_columns(old.sorting_key)
        for i in range(2):  # the second pass: writes in flight at the exchange
            if i:
                time.sleep(self.a.settle_s)
            log("rows copied back:", self.copy_back(key))
        try:
            self.ch.command(f"SYSTEM START MERGES loom.{self.t}")
        except tr.Interrupted:
            raise
        except Exception as e:  # noqa: BLE001 - merges resume on the next restart anyway
            log("could not start merges:", str(e)[:120])
        if tr.live_layout(self.ch, self.pre) != self.target:
            log(f"POSTCONDITION FAILED: loom.{self.pre} does not hold the target layout")
            return POSTCONDITION
        log(
            f"ROLLED BACK: loom.{self.t} is the old layout again; "
            f"loom.{self.pre} holds the new one, drop it when done"
        )
        return OK

    def copy_back(self, key: list[str]) -> int:
        """Copy into the live table, the old layout again, the rows of the new layout whose
        old key and version it lacks: the rows written since the swap at any version, as a
        `memory.move` keeps its edge's `created_at`. A row the old table merged away comes
        back beside the newer one that replaced it, which the engine collapses. Split by a
        hash of the key, so a pass reads at most `COPY_BACK_SET_ROWS` live rows as a set."""
        ident = ", ".join([*key, self.version_int])
        hashed = f"cityHash64({', '.join(key)})"
        n = max(1, -(-tr.row_count(self.ch, self.t) // COPY_BACK_SET_ROWS))
        cols = tr.insertable_columns(self.ch, self.t)
        copied = 0
        for i in range(n):
            share = f"{hashed} % {n} = {i}"
            lacks = (
                f"{share} AND ({ident}) NOT IN (SELECT {ident} FROM loom.{self.t} WHERE {share})"
            )
            found = int(self.q(f"SELECT count() FROM loom.{self.pre} WHERE {lacks}")[0][0])
            if found:
                self.ch.command(tr.copy_sql(self.pre, self.t, cols, lacks), settings=tr.CONSISTENT)
            copied += found
        self.rows_copied += copied
        return copied

    def drop_pre(self) -> int:
        if self.target not in (tr.live_layout(self.ch, self.t), tr.live_layout(self.ch, self.pre)):
            log(f"REFUSED: neither loom.{self.t} nor loom.{self.pre} has the target layout")
            return REFUSED
        if not self.exists(self.pre):
            log(f"loom.{self.pre} is already gone")
            return OK
        log(f"drop: loom.{self.pre} ({tr.row_count(self.ch, self.pre)} rows); cannot be undone")
        if not self.a.yes:
            log("plan only: pass --yes to drop it")
            return UNCONFIRMED
        self.ch.command(f"DROP TABLE loom.{self.pre} SYNC")
        if self.exists(self.pre):
            log(f"POSTCONDITION FAILED: loom.{self.pre} is still there")
            return POSTCONDITION
        log(f"dropped loom.{self.pre}")
        return OK


def parse(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument(
        "--table", required=True, help="table name without the database, e.g. code_test_facets"
    )
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run", action="store_true", help="print the plan and the twin DDL; change nothing"
    )
    mode.add_argument("--rollback", action="store_true", help="exchange <t>_pre_rebuild back in")
    mode.add_argument("--drop-pre-rebuild", action="store_true", help="drop the rollback copy")
    ap.add_argument("--yes", action="store_true", help="carry out the change the plan prints")
    ap.add_argument(
        "--resume",
        action="store_true",
        help="with --rollback: finish a rollback stopped after its exchange",
    )
    ap.add_argument("--restart", action="store_true", help="drop a twin left by an earlier run")
    ap.add_argument("--batch-rows", type=int, default=500_000)
    ap.add_argument("--max-insert-threads", type=int, default=2)
    ap.add_argument(
        "--pause-s", type=float, default=0.0, help="sleep between batches to cap the load"
    )
    ap.add_argument("--sample-keys", type=int, default=20_000, help="about how many keys to verify")
    ap.add_argument("--settle-s", type=float, default=15.0, help="wait before each post-swap delta")
    ap.add_argument(
        "--abort-file", default=str(Path(os.environ.get("LOOM_REBUILD_DIR", ".")) / "ABORT_REBUILD")
    )
    ap.add_argument("--migrations-dir", default=str(MIGRATIONS_DIR))
    args = ap.parse_args(argv)
    if args.resume and not args.rollback:
        ap.error("--resume goes with --rollback")
    return args


def action_of(args: argparse.Namespace) -> str:
    if args.rollback:
        return "rollback"
    if args.drop_pre_rebuild:
        return "drop-pre-rebuild"
    return "dry-run" if args.dry_run else "rebuild"


def execute(job: Rebuild, action: str) -> int:
    job.print_target()
    if action == "rollback":
        return job.rollback()
    if action == "drop-pre-rebuild":
        return job.drop_pre()
    return job.run()


def main(argv: list[str] | None = None, ch: Any = None) -> int:
    args = parse(argv)
    action = action_of(args)
    if ch is None:
        from server.core.schema.migrate import client

        ch = client()
    try:
        job = Rebuild(ch, args)
    except LookupError as e:  # no migration declares a rebuild of this table
        why = str(e)

        def refuse() -> int:
            tr.print_target(ch, args.table)
            log("REFUSED:", why)
            return REFUSED

        return tr.run_reported(
            args.table,
            action,
            refuse,
            lambda: "check --table: only a table a migration declares can be rebuilt",
            lambda: 0,
        )
    return tr.run_reported(
        args.table, action, lambda: execute(job, action), job.report_state, lambda: job.rows_copied
    )


if __name__ == "__main__":
    sys.exit(main())
