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
   copy, no earlier run's twin or rollback copy is in the way, and no mutation
   of the table is unfinished, checked after the run reads the time step 5 uses.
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
   touched the live table since that time, checked after the copy, after the
   verify and after step 6's steps and last delta pass: the twin may hold rows it
   removed; an `ALTER` that ClickHouse runs as a mutation (dropping, renaming
   or retyping a column, dropping an index, a TTL) is refused here too. Rerun with
   `--restart`, after restating a schema `ALTER` in the migration's target.
   Refuse it too (exit 3), after the verify and after step 6's steps and last
   delta pass, when an `ALTER` that is not a mutation (an index, a setting, a
   column's default or codec) moved the live table's metadata time since the
   twin's columns were checked: a rebuild does not carry it over either. An
   added column fails the next copy pass (exit 1, no swap), or the run exits 3
   once the last verify pass ran.
6. The steps of step 2 again on the live table, a last delta pass, the last
   check of step 5, then `EXCHANGE TABLES`, then the old table becomes
   `loom.<t>_pre_rebuild`, and its merges are stopped. Two delta passes
   `--settle-s` apart copy what in-flight writers put into it after the swap.
   The steps then run once more, reading that old table and inserting into the
   live one, for the rows written in the last seconds before the exchange; a
   row written after it is on the new key, which they never read. If the old
   table took a delete or update after the last check that the live table did
   not, or the live table took one from the exchange on, before the rows those
   copies and steps brought, the run stops (exit 6), its `next:` line naming
   each statement to run on the live table, and a lightweight update as one to
   run again by hand. An org deletion reaches both tables under a tag of its
   own on each, so one in that window is named too. With the live table's
   listing cut, as the resume below reads it, the step names the run again by
   hand of each live delete it no longer names, and an old-table delete the
   listing does not name only to run if the live table took no such statement,
   unless the old table had not finished it when the steps began.
7. Check the result: the live table has the target layout and the rollback
   copy exists with the same columns.

A run is not resumable: an interrupted copy leaves the twin, and `--restart`
drops it and copies again. `--restart` drops a twin whether its run died or is
still going, so check no other run is live first (the plan prints when the twin
was created). A run stopped after its exchange and before both of its
`post-swap delta rows:` lines may leave rows written in the seconds around the
exchange in the old table alone: roll it back, drop the new-layout copy, and
run again.

A run interrupted after both lines and before its check leaves the steps' last
run and the check of step 6 undone: `--yes` again finds the table swapped, runs
the steps, reading the old table (a repeat writes rows the engine collapses),
and names each delete the old table took since the new layout's metadata time
(its creation, unless an ALTER since the swap moved it) and the live table did
not, and each delete the live table took (its `system.mutations` listing starts
at that creation), since each ran before the rows those steps brought. On a
table without steps it checks the old table alone: run again on the live table
each delete it took between the exchange time on the swapping run's `swap:`
line and the interruption. A `--yes` run that exited 6 made the check: the
statements its `next:` line names finish it, not `--yes`. A `--dry-run` on a
table with steps runs none, so it makes no check: its `next:` line names the
`--yes` that runs them and then checks.

The resume refuses when the two tables differ on a column, as after an ALTER
that added, dropped or changed one; while the old table's listing may have
dropped a delete since the new layout's metadata time, as the rollback checks;
or, with steps, while `system.mutations` may have dropped a delete of the live
table's. `--history-checked` runs it: after a column difference or an old-table
cut once the old table's deletes are checked by hand from the times on the
swapping run's `swap:` line, and with a cut live listing on the understanding
that each live delete its `next:` line does not name is run again by hand after
it, as that line says. A listing found cut after the resume's first check stops
the run (exit 6): the live table's, on a table with steps, with the same step,
and the old table's, with steps or without, naming the check by hand of both
tables.

With a cut live listing, on a table with steps or without, a delete the old
table took that the live table's listing does not name is named to run only if
the query log shows the live table took no such statement, unless the old table
had not finished it when the steps began, which brought its rows back.

Another ALTER since the swap (an index, a setting, a TTL, a column's comment)
moves the new layout's metadata time with no column difference: its `next:`
line names the time it read from, and when that is later than the exchange time
on the `swap:` line, check by hand that each delete or update since the time
that line says its checks cover from is on both tables.

Materialized views follow the name: a view reading the table and a view
writing to it both act on whichever table holds the name after the exchange.

`--rollback` exchanges `<t>_pre_rebuild` back in, starts its merges, and
copies into it every row of the new layout at or above the version it held
at the exchange, which its `rollback:` line names: the rows written since the
swap. It then copies back each old key the new-layout copy holds at a newer
version, or the live table lacks: a row written since at an older version,
as an edge that `memory.move` carries to a new key keeps its `created_at`.
It logs `ROLLED BACK:` once no such key is left. A rollback stopped after
its exchange is finished by `--rollback --since <v> --yes`, which copies
from that version again without exchanging. Most erasures reach one of the
two tables alone, an org deletion and a `code_*` namespace purge both, so
before its exchange, before each copy and after its last read the rollback
checks that each delete or update `system.mutations` lists on one table ran
on the other too, and that none still runs on the new layout. An erasure
saga's tag is compared without the digest it takes on each table, so one
saga's delete on both reads as one and a later erasure of the same rows as
another; a delete outside a saga, as an org deletion's, carries a tag of its
own on each table and is named to run on the other. It reads every one on
the new layout, and on the old table those since the new layout's metadata
time: its creation, from which step 5 stops the swap for a mutation the twin
did not see, or a later `ALTER` of it, which leaves a delete on the old table
before that `ALTER` uncompared. Those times come from the replicas' clocks,
which it takes to agree. A table keeps its last `finished_mutations_to_keep`
finished mutations (0 keeps all), so it refuses when one it needs may
have dropped out: a table that lists that many, a new layout whose setting
changed since its creation (raising it does not bring back what a lower value
dropped, and one lowered and then reset to its default reads as unchanged),
a Replicated one whose oldest listed mutation id is not 0000000000 (one
dropped or killed), or an old table altered since that creation, which a
setting lowered and raised again leaves. `--history-checked` says each delete
since the time the swapping run's `swap:` line says its checks cover from
was checked by hand to be on both tables, until the earlier of the time it
is given, in UTC as one word (`--history-checked 2000-01-31T23:59:59Z`),
and the run's start, or bare until the run starts (`system.query_log`
lists them while its TTL keeps them, each under the name its table had
when it ran, which the exchange swapped, and each node its own: on a
cluster read `clusterAllReplicas('<cluster>', system.query_log)`, with
`--session_timezone=UTC`, the zone of every time the tool prints); a resume
its `next:` line names keeps it, with the time that run's check covered to,
once that run read its start or when it was given a time. Past it, a listing
that may have dropped a mutation created since that time, or a table altered
since, refuses, naming a new check by hand, and a listing cut before it cannot
show that its table lacks a delete the other took: the check covers one from
before that time, and one since is named to run only if the query log shows the
table lacks it, after which the `next:` line names the time the run read the
listings. The rollback's first check refuses (exit 3) and a later one stops it
(exit 6), its `next:` line naming the statements to run (once it has exchanged,
a delete on the old table again too, for the rows a copy back wrote after it),
the wait on the new layout, and the same command again, with `--since` once
it has exchanged. A lightweight update shows only as a patch part the live
table gains after the run starts, so a resume does not see one from before it
started. A rollback whose `SYSTEM START MERGES` failed copies back and exits 7:
a delete the old table took while its merges were stopped runs only once they
start, so a later stop's `next:` line names that start first.

`--drop-pre-rebuild` drops the rollback copy once the new layout has served
long enough. With the old layout live, after a rollback's exchange, it first
runs the rollback's checks and keeps the copy while a delete or update reached
one table alone, whose record would go with it, or while the copy holds an old
key at a newer version than the live table, or one the live table lacks. A
rollback stopped before `ROLLED BACK:` leaves such a key, which its `--since`
resume copies back; after one that logged it, the live table lost the key
since (a TTL, a partition drop, or a delete a cut listing no longer names) and
that resume would bring it back: check by hand that it is meant to be gone,
then drop the copy by hand with `DROP TABLE <db>.<t>_pre_rebuild SYNC`. Its
`next:` line names both cases and what to run first, and `--history-checked`
passes a listing that may be cut, as for the rollback. `ABORT_REBUILD` in
`LOOM_REBUILD_DIR` (or `--abort-file`) stops the run between batches before
the swap; the twin is left for inspection and `--restart` drops it. Once a run
reaches its exchange it ignores the file and finishes its post-swap delta
copies. An interrupted or failed run prints what each of the three names holds
and the next step.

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
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

if (_ROOT := str(Path(__file__).resolve().parents[2])) not in sys.path:  # run as a file
    sys.path.insert(0, _ROOT)

from server.core import ch_names
from server.core.ch_writes import MAX_PARTITIONS_PER_INSERT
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


def newer_sql(live: str, copy: str, key: list[str], version: str, count: bool = False) -> str:
    """The keys (`key`, the live table's sort key) whose rows `loom.<copy>` holds at a newer
    `version` than `loom.<live>` holds for that key, or that `loom.<live>` lacks; with
    `count`, how many. One aggregation over both tables, which spills to disk past 1 GiB.
    Pure."""
    ident = ", ".join(key)
    keys = (
        f"SELECT {ident} FROM (SELECT {ident}, {version} AS v, 1 AS in_copy FROM loom.{copy} "
        f"UNION ALL SELECT {ident}, {version} AS v, 0 AS in_copy FROM loom.{live}) "
        f"GROUP BY {ident} HAVING countIf(in_copy = 0) = 0 "
        "OR maxIf(v, in_copy = 1) > maxIf(v, in_copy = 0)"
    )
    return (
        f"SELECT count() FROM ({keys})" if count else keys
    ) + " SETTINGS max_bytes_before_external_group_by = 1073741824"


_LIGHTWEIGHT_DELETE = "UPDATE _row_exists = 0 WHERE "
# The tag an erasure step adds to its WHERE to find its own mutation again
# (`server/erasure/store/mutations.py`): `erasure:<saga>:<digest>`, the digest its own on
# each table, or `erasure:<uuid>` outside a saga.
_ERASURE_DIGEST = re.compile(r"'erasure:([^':]+):[0-9a-f]+'")
_KEEP = re.compile(r"\bfinished_mutations_to_keep\s*=\s*(\d+)")
# What a next step that names a delete says of running it again.
_AGAIN = (
    " (a delete run again removes every row it matches then: run it before the application "
    "writes there again)"
)
# Where a statement is found that `system.mutations` dropped, or never lists (a lightweight
# update).
_QUERY_LOG = (
    "`system.query_log` lists the statements while its TTL keeps them, each under the name "
    "its table had when it ran, which the exchange swapped; on a cluster read "
    "`clusterAllReplicas('<cluster>', system.query_log)`; read it with "
    "`--session_timezone=UTC`, the zone of the times this tool prints"
)


def _notes_once(step: str) -> str:
    """`step` with the query log's note, and what running a delete again does, each in full
    at its first mention: the query log is referred to after, the other left out."""
    head, note, rest = step.partition(_QUERY_LOG)
    step = head + note + rest.replace(_QUERY_LOG, "the query log, as above")
    head, note, rest = step.partition(_AGAIN)
    return head + note + rest.replace(_AGAIN, "")


# When the query log shows a table took a delete its listing may no longer name.
_TAKEN = (
    "the query log holds a delete or update of it with the same condition: an erasure "
    "step's carries the same `erasure:<saga>:` tag with a digest of its own, and a "
    f"lightweight one reads `DELETE FROM` ({_QUERY_LOG})"
)
# The times a check by hand counts from, on the swapping run's `swap:` line (`swap`): a delete
# the old table took between that run's last check and its exchange reached it alone.
_CHECKS_FROM = "the time the swapping run's `swap:` line says its checks cover from"
_EXCHANGED_AT = "the exchange time on the swapping run's `swap:` line"
_EXAMPLE = "2000-01-31T23:59:59Z"  # a time `--history-checked` takes
# A time `--history-checked` takes, in UTC: one word, which a command split on spaces keeps.
_UTC = "%Y-%m-%dT%H:%M:%SZ"
_UTC_SQL = "'%Y-%m-%dT%H:%i:%SZ', 'UTC'"  # the same, in ClickHouse's `formatDateTime`


class UtcTime(str):
    """A time `--history-checked` takes and a `next:` line prints, in UTC (`_UTC`)."""


def shown(when: Any) -> UtcTime:
    """A time the server returned, as the tool prints it (`_UTC`). The tool's client reads
    `DateTime` in UTC (`server.core.schema.migrate.client` pins `session_timezone`), so a time
    without a zone is in UTC."""
    if isinstance(when, UtcTime):
        return when
    t = when if isinstance(when, datetime) else datetime.fromisoformat(str(when))
    return UtcTime((t.astimezone(UTC) if t.tzinfo else t).strftime(_UTC))


def _from(after: Any) -> str:
    """The SQL for `after`, a time a read counts from, bound as `s`: a `UtcTime` parsed in
    UTC, else a time the server returned, as a `DateTime`."""
    if isinstance(after, UtcTime):
        return f"parseDateTime({{s:String}}, {_UTC_SQL})"
    return "{s:DateTime}"


def mutation_body(command: str) -> str:
    """What follows `ALTER TABLE loom.<t>` to do what a mutation did, from its `command` in
    `system.mutations`, which writes it in parentheses, an erasure step's tag included. A
    lightweight delete reads `UPDATE _row_exists = 0 WHERE <c>` there and is given as
    `DELETE WHERE <c>`, which a table takes while its merges are stopped and runs once they
    start. '' for a mutation that neither deletes nor updates rows, such as an index's
    materialization. Pure."""
    body = command.strip()
    if body.startswith("(") and body.endswith(")"):
        body = body[1:-1].strip()
    if body.startswith(_LIGHTWEIGHT_DELETE):
        return "DELETE WHERE " + body[len(_LIGHTWEIGHT_DELETE) :]
    return body if body.startswith(("DELETE WHERE ", "UPDATE ")) else ""


def mutation_key(body: str) -> str:
    """`body` as the two tables are compared by: an erasure saga's tag without the digest
    it takes on each table, so one saga's delete on both reads as one, and a later erasure
    of the same rows, under its own saga, as another. Pure."""
    return _ERASURE_DIGEST.sub(r"'erasure:\1'", body)


def copy_back(
    ch: Any,
    src: str,
    dst: str,
    partition_key: str,
    where: str,
    params: dict[str, Any],
) -> int:
    """INSERT into `loom.<dst>` the rows of `loom.<src>` matching `where`, at most
    `MAX_PARTITIONS_PER_INSERT` of `loom.<dst>`'s partitions (`partition_key`) to an INSERT:
    ClickHouse refuses a block that spans more, a limit ClickHouse Cloud pins. The rows a
    rollback copies back reach every partition written since the swap, all the namespaces
    written to for an old layout partitioned by namespace, as `code_chunks` was. How many
    rows match, counted just before the copy: a row that lands in `loom.<src>` after the
    count, as a write in flight at a rollback's exchange can, is not counted, and is copied
    only if the INSERT for its partition reads it; the rollback's second pass copies and
    counts it."""
    rows = int(
        ch.query(
            f"SELECT count() FROM loom.{src} WHERE {where}",
            parameters=params,
            settings=tr.CONSISTENT,
        ).result_rows[0][0]
    )
    cols = tr.insertable_columns(ch, dst)
    statements = [(where, params)]
    if partition_key.strip() not in ("", "tuple()"):
        part = f"toString({partition_key})"
        found = ch.query(
            f"SELECT DISTINCT {part} FROM loom.{src} WHERE {where}",
            parameters=params,
            settings=tr.CONSISTENT,
        ).result_rows
        parts = [str(r[0]) for r in found]
        cap = MAX_PARTITIONS_PER_INSERT
        statements = [
            (
                f"({where}) AND has({{parts:Array(String)}}, {part})",
                {**params, "parts": parts[i : i + cap]},
            )
            for i in range(0, len(parts), cap)
        ]
    for w, p in statements:
        tr.insert_bound(ch, tr.copy_sql(src, dst, cols, w), p, tr.CONSISTENT)
    return rows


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
        self.run_line = f"python -P -m scripts.ops.table_rebuild --table {self.t}"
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
        # Set once this run's rollback reaches its exchange or its resumed copy: one that
        # returns OK has logged `ROLLED BACK:` and reports no next step.
        self.rollback_started = False
        self.rollback_since: int | None = None  # the version its copies back start from
        self.merges_failed = ""  # why a rollback's SYSTEM START MERGES failed
        # When a rollback or a drop after one started, on the server's clock (`checked_to`).
        self.started: UtcTime | None = None
        self.cut = False  # `copy_refusal` refused over a listing that may be cut
        self.left_to_hand: set[str] = set()  # the deletes logged as left to the check by hand
        self.steps_done = False  # this run ran the steps after a swap, reading the old table
        # The old table's deletes unfinished when the steps after the swap began.
        self.unfinished: set[str] = set()
        self.checked = False  # this run made the check after a swap (`missed_at_exchange`)
        # What a run that finds the table swapped leaves to check or run by hand, the run again
        # of the live table's deletes without steps once the check is made, and the flag its
        # `--yes` then takes (`swapped_before`).
        self.hand: list[str] = []
        self.rerun_live, self.forward_flags = "", ""
        self.twin_uuid = ""
        self.live_meta: Any = None
        self.next_step = ""  # the summary's next step, where a refusal decides it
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

    def server_now(self) -> UtcTime:
        """The server's time, in UTC, as `--history-checked` takes it back."""
        return UtcTime(self.q(f"SELECT formatDateTime(now(), {_UTC_SQL})")[0][0])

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
    def patch_parts(self, name: str = "") -> set[str]:
        """The patch parts of `loom.<name>`, the live table by default: one is a lightweight
        update's."""
        return {
            str(r[0])
            for r in self.q(
                "SELECT name FROM system.parts "
                "WHERE database = currentDatabase() AND table = {t:String} "
                "AND active AND startsWith(name, 'patch')",
                t=name or self.t,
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

    def data_mutations(self, name: str, after: Any = None) -> list[tuple[str, str, bool]]:
        """(body, key, done) of each mutation of `loom.<name>` that deletes or updates rows
        (`mutation_body`, `mutation_key`), oldest first: every one, or with `after` those
        created since."""
        cond, params = "", {"t": name}
        if after is not None:
            cond = f" AND create_time >= {_from(after)}"
            params["s"] = after
        rows = self.q(
            "SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() "
            f"AND table = {{t:String}}{cond} ORDER BY create_time",
            **params,
        )
        return [
            (b, mutation_key(b), bool(done)) for c, done in rows if (b := mutation_body(str(c)))
        ]

    def checked_to(self) -> UtcTime | None:
        """Until when the check by hand `--history-checked` vouches for covers each delete:
        the earlier of the time it names and the start of this rollback or drop after one
        (`_UTC` sorts as text), read whether or not the flag is given; None before that start
        is read with the flag bare or without it."""
        given = self.a.history_checked
        return min((t for t in (given, self.started) if isinstance(t, UtcTime)), default=None)

    def since_checked(self, name: str, bodies: list[str]) -> list[str]:
        """Of `bodies`, deletes or updates `loom.<name>` took that the other table's listing,
        possibly cut, does not name, those created since the time the check by hand covers
        to (`checked_to`); that check covers the others, which are logged once."""
        to = self.checked_to()
        recent = {k for _, k, _ in self.data_mutations(name, to)}
        late = [b for b in bodies if mutation_key(b) in recent]
        if covered := [b for b in bodies if b not in late and b not in self.left_to_hand]:
            self.left_to_hand.update(covered)
            log(
                f"left to the check by hand: {len(covered)} delete(s) or update(s) loom.{name} "
                f"took before {to}, that the other table's listing, possibly cut, does not name"
            )
        return late

    def new_layout_cut(self, name: str) -> str:
        """Why `system.mutations` may no longer list a mutation of the new layout
        `loom.<name>`, which this tool created from the target statement, or '': its
        `finished_mutations_to_keep` changed since, or its oldest listed id is not the first
        (`cut_since_creation`), or its listing is full (`listing_full`)."""
        engine, own, keep = self.mutations_kept(name)
        return self.cut_since_creation(name, engine, own) or self.listing_full(name, keep)

    def old_table_cut(self, name: str, since: Any) -> str:
        """Why `system.mutations` may no longer list a mutation the old table `loom.<name>`
        took from `since` on, or '': an `ALTER` since would hide a setting lowered and raised
        again, and its listing may be full (`listing_full`)."""
        _, _, keep = self.mutations_kept(name)
        row = self.table_row(name)
        assert row is not None  # every caller found it
        if row[2] > since:  # a delete or an update leaves the time alone
            return (
                f"loom.{name} was altered after {shown(since)}: a `finished_mutations_to_keep` "
                "lowered and raised again since would hide a delete it dropped"
            )
        return self.listing_full(name, keep, since)

    def mutations_kept(self, name: str) -> tuple[str, str | None, int]:
        """`loom.<name>`'s engine, its own `finished_mutations_to_keep` and how many finished
        mutations `system.mutations` keeps of it: that setting, else the server's for its
        engine (0 keeps all)."""
        engine, full, plain, replicated = self.q(
            "SELECT engine, engine_full, (SELECT value FROM system.merge_tree_settings WHERE "
            "name = 'finished_mutations_to_keep'), (SELECT value FROM "
            "system.replicated_merge_tree_settings WHERE name = 'finished_mutations_to_keep') "
            "FROM system.tables WHERE database = currentDatabase() AND name = {t:String}",
            t=name,
        )[0]
        found = _KEEP.search(str(full))
        own = found.group(1) if found else None
        default = replicated if str(engine).startswith("Replicated") else plain
        return str(engine), own, int(own if own is not None else default)

    def listing_full(
        self, name: str, keep: int, after: Any = None, what: str = "a delete it took"
    ) -> str:
        """Why `loom.<name>`'s listing may have dropped a finished mutation, `what` it says
        may no longer show, or '': the oldest drops first, so listing `keep` it may have;
        with `after`, only one created from then on counts, so one kept from before it shows
        none did."""
        if keep == 0:  # 0 keeps every one
            return ""
        older = f"is_done AND create_time < {_from(after)}" if after is not None else "0"
        done, kept_older = self.q(
            f"SELECT countIf(is_done), countIf({older}) FROM system.mutations "
            "WHERE database = currentDatabase() AND table = {t:String}",
            t=name,
            **({"s": after} if after is not None else {}),
        )[0]
        if int(done) < keep or int(kept_older):
            return ""
        return (
            f"loom.{name} lists {done} finished mutation(s) and `system.mutations` keeps its "
            f"last {keep} (`finished_mutations_to_keep`): {what} may no longer show, and "
            "raising the setting does not bring back one it dropped"
        )

    def dropped_since(self, name: str, to: UtcTime) -> str:
        """Why `loom.<name>`'s listing may have dropped a mutation created since `to`, the
        time the check by hand covers to, or '': an ALTER since moved its metadata time (a
        delete or an exchange does not), which a setting lowered and raised again leaves, or
        its listing is full of ones since (`listing_full`)."""
        row = self.table_row(name)
        assert row is not None  # the caller found it
        if shown(row[2]) > to:
            return (
                f"loom.{name} was altered after {to}, which the check by hand covers to: a "
                "`finished_mutations_to_keep` lowered and raised again since would hide a "
                "delete it dropped"
            )
        what = f"a delete it took since {to}, which the check by hand does not cover,"
        return self.listing_full(name, self.mutations_kept(name)[2], to, what)

    def cut_since_creation(self, name: str, engine: str, own: str | None) -> str:
        """Why the new layout `loom.<name>` may have lost a mutation from its listing even
        though it now keeps more than it lists, or '' (`new_layout_cut`)."""
        declared = _KEEP.search(self.stmt)
        if own != (declared.group(1) if declared else None):
            return (
                f"loom.{name}'s `finished_mutations_to_keep` changed since the rebuild created "
                "it: a value raised, or 0, does not bring back a mutation a lower one dropped"
            )
        if not engine.startswith("Replicated"):
            return ""
        first, listed = self.q(
            "SELECT min(mutation_id), count() FROM system.mutations "
            "WHERE database = currentDatabase() AND table = {t:String}",
            t=name,
        )[0]
        if int(listed) and str(first) != "0000000000":
            return (
                f"loom.{name}'s oldest listed mutation is {first}, not 0000000000: "
                "`system.mutations` dropped the ones before it, or one was killed"
            )
        return ""

    def copy_refusal(
        self,
        new: str,
        old: str,
        since: int | None,
        exchanged: bool,
        patches: set[str] | None = None,
    ) -> str:
        """Why a copy back from `loom.<new>`, the new layout, into `loom.<old>`, the old one,
        would undo a delete or an update, or ''; sets the next step. Most erasures reach one
        of the two tables alone, an org deletion and a `code_*` namespace purge both (rule
        481), so each delete or update that ran on one must have run on the other too,
        matched by its text in `system.mutations` (`mutation_key`): on the new layout every
        one, on the old table those since the new layout's metadata time, its creation (the
        forward run stops its swap for one it did not see from then on) or a later ALTER of
        it, on the replicas' clocks. One still running on the new layout leaves its rows
        readable until it is done. Once `exchanged`, a copy back may have written rows back
        after a delete on the old table, so that delete runs there again too. With `patches`,
        the old table's patch parts at this run's exchange or at a `--since` resume's start,
        a new one is a lightweight update since, which `system.mutations` does not list.
        A listing that may be cut refuses. Past `--history-checked`, one that may have
        dropped a mutation created since the time the check by hand covers to still refuses
        (`dropped_since`), and one cut before then cannot show that its table lacks a delete
        the other took, whose match it may have dropped however old: the check by hand covers
        one from before the time it covers to (`since_checked`), and one since is named to run
        only where the query log shows the table lacks it (`_TAKEN`), after which the check
        covers until the listings were read, the time the next step names. The drop after a
        rollback runs it too, as one that copies nothing back (`rolled_back_change`): its next
        step names the drop again."""
        row = self.table_row(new)
        assert row is not None  # the caller found it
        bound = row[2]
        # Once each delete this check names to check by hand is checked, that check covers until
        # these reads.
        listed_at = self.server_now() if self.a.history_checked else None
        on_new = self.data_mutations(new)
        on_old = self.data_mutations(old, bound)
        drop = self.a.drop_pre_rebuild
        # Checked after the reads: below the count then, each listing read was whole.
        new_cut, old_cut = self.new_layout_cut(new), self.old_table_cut(old, bound)
        cut = new_cut or old_cut
        if self.a.history_checked and (to := self.checked_to()):
            # The check by hand covers what a listing dropped before the time it covers to.
            cut = self.dropped_since(new, to) or self.dropped_since(old, to)
        self.cut = bool(cut)
        if self.cut:
            kept = (
                f"loom.{new} alone holds the rows written since the swap: keep it. "
                if exchanged
                else ""
            )
            check = self.both_check()
            self.next_step = (
                f"{self.started_merges()}{kept}{check[0].upper()}{check[1:]}, "
                f"then {self.resume(since, exchanged, anew=True)}"
                + ("" if drop else "; or restore a backup taken before the upgrade")
            )
            return cut
        new_k, old_k = {k for _, k, _ in on_new}, {k for _, k, _ in on_old}
        to_old = list(dict.fromkeys(b for b, k, _ in on_new if k not in old_k))
        to_new = list(dict.fromkeys(b for b, k, _ in on_old if k not in new_k))
        # Past the check by hand, where the other's listing may be cut (`since_checked`).
        unsure_old, unsure_new = [], []
        if old_cut:
            unsure_old, to_old = self.since_checked(new, to_old), []
        if new_cut:
            unsure_new, to_new = self.since_checked(old, to_new), []
        running = list(dict.fromkeys(b for b, _, done in on_new if not done))
        updated = patches is not None and bool(self.patch_parts(old) - patches)
        db = tr.statement_db()
        why, run = [], []
        if to_old:
            why.append(
                f"{len(to_old)} delete(s) or update(s) ran on loom.{new} and not on loom.{old}"
            )
            run += [f"ALTER TABLE {db}.{old} {b}" for b in to_old]
        if to_new:
            why.append(
                f"{len(to_new)} delete(s) or update(s) ran on loom.{old} and not on loom.{new}"
            )
            run += [f"ALTER TABLE {db}.{new} {b}" for b in to_new]
            if exchanged:
                run += [f"ALTER TABLE {db}.{old} {b}" for b in to_new]
        for table, other, unsure in ((new, old, unsure_old), (old, new, unsure_new)):
            if unsure:
                why.append(
                    f"{len(unsure)} delete(s) or update(s) reached loom.{table} since "
                    f"{self.checked_to()}, which the check by hand covers to, and loom.{other}'s "
                    "listing, possibly cut, does not name them"
                )
        if running:
            why.append(f"{len(running)} delete(s) or update(s) on loom.{new} are not done yet")
        if updated:
            why.append(
                f"a lightweight update reached loom.{old} since the exchange: run its UPDATE "
                f"on {db}.{new} too"
            )
        if not why:
            return ""
        # A delete run again takes the rows its condition matches then, not only the ones
        # it took the first time.
        steps = [f"run `{r}`" for r in run]
        if steps:
            steps[-1] += _AGAIN
        # Once exchanged, a copy back may have written rows back after the delete on the old
        # table too.
        again = (old,) if exchanged else ()
        for table, also, unsure in ((old, (), unsure_old), (new, again, unsure_new)):
            if unsure:
                each = (
                    " then ".join(f"`ALTER TABLE {db}.{t} {b}`" for t in (table, *also))
                    for b in unsure
                )
                steps.append(
                    f"run each of these {db}.{table} did not take, which its listing may no "
                    f"longer name (it took one when {_TAKEN}): " + ", ".join(each) + _AGAIN
                )
        if updated:
            steps.append(f"run on {db}.{new} the lightweight UPDATE {db}.{old} took ({_QUERY_LOG})")
        self.next_step = (
            self.started_merges()
            + "".join(f"{s}; " for s in steps)
            + "wait until `SELECT mutation_id, command, latest_fail_reason FROM "
            f"system.mutations WHERE database = '{ch_names.database()}' AND table = '{new}' "
            "AND NOT is_done` returns no row (a failing one names its error: fix its cause, or "
            f"`KILL MUTATION` it and run it again), then "
            + self.resume(since, exchanged, to=listed_at if unsure_old or unsure_new else None)
            + ("" if drop else " before an erasure runs")
        )
        if drop and (run or unsure_old or unsure_new):
            return (
                "; ".join(why) + ": the copy's listing is the record of a delete one table "
                "lacks, which the drop would lose, and a rollback that did not finish would "
                "copy back the rows it removed"
            )
        if drop:  # one not done yet leaves its rows in the copy for the check of its keys
            return "; ".join(why) + ": the copy holds the rows they remove until they are done"
        return (
            "; ".join(why) + ": a copy back would bring back the rows a delete removed, or "
            "the values an update replaced"
        )

    def checked_flag(self, anew: bool = False, to: UtcTime | None = None) -> str:
        """`--history-checked` as a next step names a command with it: bare where the step asks
        for a new check by hand, which covers until the run it names starts; for a run given
        it, with the time its check by hand covers to (`checked_to`), or `to` where the step
        named each delete since then to check; else '', as for a run given it bare that
        stopped before it read its start: the next run's start is no time anyone checked
        to, so that run asks for a check by hand where a listing may be cut."""
        if anew:
            return " --history-checked"
        if not self.a.history_checked:
            return ""
        to = to or self.checked_to()
        return f" --history-checked {to}" if to else ""

    def resume(
        self, since: int | None, exchanged: bool, anew: bool = False, to: UtcTime | None = None
    ) -> str:
        """The command line again: the drop's for a drop, else the rollback's, with `--since`
        once it has exchanged; with `--history-checked` (`checked_flag`) when this run was given
        it or the step asks for a new check by hand (`anew`)."""
        checked = self.checked_flag(anew, to)
        if self.a.drop_pre_rebuild:
            return f"`{self.run_line} --drop-pre-rebuild{checked} --yes`"
        flags = f" --since {since}" if exchanged else ""
        return f"`{self.run_line} --rollback{flags}{checked} --yes`"

    def started_merges(self) -> str:
        """The start of the live table's merges, which a rollback could not start, as the
        first clause of a next step, or '': a delete the old table took while they were
        stopped runs only then."""
        return (
            f"run `SYSTEM START MERGES {tr.statement_db()}.{self.t}`; "
            if self.merges_failed
            else ""
        )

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
                f"loom.{self.twin} (created {shown(twin[2])}, "
                f"{tr.row_count(self.ch, self.twin)} rows) is another run's lock or its "
                "leftover: pass --restart once no run is live"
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
        return _notes_once(self.next_step or self.state_guidance())

    def state_guidance(self) -> str:
        """The next step from what the three names hold (`tr.guidance`), prefixed by the
        merges start a rollback could not make and by what a run that found the table swapped
        leaves to do by hand. Outside a rollback it names the `--yes` that finishes a swap
        while this run has not both run the steps (if any) and made the check after them, with
        the flag `swapped_before` asks for. A rollback passes its `--history-checked` to the
        rollback or `--since` resume it names, and to the drop once its exchange ran; a drop
        with the old layout live, to the resume and the drop it names; each once it read its
        start or when it was given a time."""
        live, twin, pre = (tr.live_layout(self.ch, n) for n in (self.t, self.twin, self.pre))
        left = not self.a.rollback and not (self.checked and (self.steps_done or not self.steps))
        return (
            self.started_merges()
            + "".join(f"{h}; " for h in self.hand)
            # Until the check is made the guidance names the run again after its `--yes`.
            + ("" if left else self.rerun_live)
            + tr.guidance(
                self.t,
                self.run_line,
                None if live is None else live == self.target,
                None if twin is None else twin == self.target,
                None if pre is None else pre == self.target,
                db=tr.statement_db(),
                steps=bool(self.steps) and left,
                unchecked=left,
                forward_flags=self.forward_flags,
                settled=self.settled,
                rolled_back=False if self.rollback_started else None,
                since=self.rollback_since,
                # A drop compares the listings only with the old layout live, after a rollback's
                # exchange: on a kept swap its flag vouches for no check, so the rollback it
                # names asks for one.
                rollback_flags=(
                    self.checked_flag()
                    if self.a.rollback
                    or (self.a.drop_pre_rebuild and live not in (None, self.target))
                    else ""
                ),
            )
        )

    # -- the run ------------------------------------------------------------
    def run(self) -> int:
        live = tr.live_layout(self.ch, self.t)
        if live == self.target:
            self.plan()
            return self.swapped_before()
        if live is not None:
            self.compared = compared_by(tr.key_columns(live.sorting_key), self.key)
        # Read before refuse() finds no unfinished mutation: one created before this is
        # done before the copy reads, and touched() sees one created since, the twin's
        # creation included, until just before the exchange, and `missed_at_exchange`
        # after it: the twin's creation bounds a rollback's comparison (`copy_refusal`).
        started, patches = self.q("SELECT now()")[0][0], self.patch_parts()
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
        return self.copy_and_swap(started, patches)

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

    def copy_and_swap(self, started: Any, patches: set[str]) -> int:
        row = self.table_row(self.t)  # before the twin's column check, so any later ALTER shows
        self.live_meta = row[2] if row else None
        why = self.create_twin()
        if why:
            log("REFUSED:", why)
            return REFUSED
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
        return self.swap(started, patches)

    def swap(self, started: Any, patches: set[str]) -> int:
        # The steps again first, so only the rows of the last seconds before the exchange
        # wait for their run after it.
        self.run_steps(self.t)
        self.copy_new(self.t, self.twin)
        # The steps may take minutes: a mutation since the last check is not in the twin.
        if self.touched(started, patches):
            log(
                "REFUSED: a mutation or lightweight update touched the table during the last "
                "steps and delta copy; rerun with --restart"
            )
            return TOUCHED
        if self.altered():
            log(
                f"REFUSED: loom.{self.t} was altered during the last steps and delta copy; no "
                "swap. Restate the ALTER in the migration's target, then --restart"
            )
            return REFUSED
        # What the live table takes from the exchange on reaches only the parts it holds then.
        exchange_time, twin_patches = self.q("SELECT now()")[0][0], self.patch_parts(self.twin)
        # On the server's clock, in UTC with the date: what a resume asks to check by hand
        # counts from it.
        log(
            f"swap: exchange at {shown(exchange_time)}, in UTC on the server's clock; checks "
            f"cover from {shown(started)}"
        )
        # Set before the exchange: a signal held over it is raised as the pair ends.
        self.settled = False
        tr.swap_in(self.ch, self.t)
        for _ in range(2):
            time.sleep(self.a.settle_s)
            log("post-swap delta rows:", self.copy_new(self.pre, self.t))
        self.settled = True
        # The old table holds every row written before the exchange, under the old key.
        self.run_steps_on_old()
        stop = self.missed_at_exchange(started, patches, exchange_time, twin_patches)
        return self.check_swapped() or stop

    def missed_at_exchange(
        self,
        since: Any,
        patches: set[str] | None = None,
        live_since: Any = None,
        live_patches: set[str] | None = None,
        live_all: bool = False,
        named_cut: bool = False,
        recheck_old: bool = False,
    ) -> int:
        """After an exchange, each delete or update to run on the live table, named as the
        stop (exit 6): one the old table took from `since` on and the live table did not,
        created after the run's last check, whose rows the new layout still holds; with
        `patches`, the old table's patch parts at `since`, a lightweight update too. With
        `live_since`, also each one the live table took from then on: it ran before the rows
        the post-swap copies or the steps brought in from the old table; with `live_patches`,
        the live table's patch parts then, a lightweight update there too. With `live_all`,
        each one the live table took: on the new layout this tool created, its listing starts
        at its creation. The live table's listing is checked after this read (`new_layout_cut`):
        when it may be cut, a delete of the old table's it does not name is named to run only
        if the live table did not take it, unless the steps brought back its rows (the old
        table had not finished it when they began, `unfinished`); and, when the live
        table's own are named, so are the runs again by hand of those it may not name, unless
        `named_cut` says the next step names them already. An org deletion since the
        swap reaches both tables under a tag of its own on each, so it is named too; a purge
        whose scope one table lacks sends that table nothing, so its statement for the other
        removes nothing more. With `recheck_old`, a resume whose first check found the old
        table's listing whole checks it again after reading it: a cut since stops the run, with
        that check by hand in place of the one on a condition (`swapped_before`)."""
        live = self.data_mutations(self.t)
        meanwhile = []
        if live_all:
            meanwhile = [b for b, _, _ in live]
        elif live_since is not None:
            meanwhile = [b for b, _, _ in self.data_mutations(self.t, live_since)]
        # A finished mutation drops out only once the table lists as many as it keeps: below
        # that after the reads, each listing read was whole.
        cut = self.new_layout_cut(self.t)
        keys = {k for _, k, _ in live}
        # Each statement and whether the old table finished it: mutations finish in order, so
        # the last of one run twice says whether its rows are still there.
        lacking = {b: done for b, k, done in self.data_mutations(self.pre, since) if k not in keys}
        old_cut = self.old_table_cut(self.pre, since) if recheck_old else ""
        brought = bool(self.steps) and self.steps_done
        missed = [
            b
            for b, done in lacking.items()
            if not cut or (brought and (not done or b in self.unfinished))
        ]
        run = list(dict.fromkeys([*missed, *meanwhile]))
        # Only the query log says whether the live table took one its listing dropped.
        unsure = [b for b in lacking if b not in run]
        # The live table's own come from its listing, which a cut leaves short.
        late = cut if (live_all or live_since is not None) and not named_cut else ""
        updated_live = live_patches is not None and bool(self.patch_parts(self.t) - live_patches)
        updated = patches is not None and bool(self.patch_parts(self.pre) - patches)
        self.checked = True
        why = []
        if missed:
            why.append(
                f"{len(missed)} delete(s) or update(s) reached loom.{self.pre} after the "
                f"swapping run's last check and not loom.{self.t}"
            )
        if unsure:
            why.append(
                f"{len(unsure)} delete(s) or update(s) reached loom.{self.pre} after the "
                f"swapping run's last check, and loom.{self.t}'s listing, which may be cut, does "
                "not name them"
            )
        if meanwhile:
            why.append(
                f"{len(meanwhile)} delete(s) or update(s) reached loom.{self.t} before the "
                f"post-swap copies or the steps brought rows from loom.{self.pre}"
            )
        if updated:
            why.append(
                f"a lightweight update reached loom.{self.pre} since the run's last check: run "
                f"its UPDATE on {tr.statement_db()}.{self.t} too"
            )
        if updated_live:
            why.append(
                f"a lightweight update reached loom.{self.t} before the post-swap copies: run "
                f"its UPDATE on {tr.statement_db()}.{self.t} again"
            )
        if late:
            why.append(
                f"loom.{self.t}'s listing may not name each delete or update it took since the "
                f"exchange: {late}"
            )
        if old_cut:
            why.append(old_cut)
            # Whole at the first check, it left only the check on a condition (`swapped_before`).
            self.hand[0] = self.old_cut_check()
        if not why:
            return OK
        live_t = f"{tr.statement_db()}.{self.t}"
        steps = [f"run `ALTER TABLE {live_t} {b}`" for b in run]
        if steps:
            steps[-1] += _AGAIN
        if unsure:
            steps.append(
                f"run on {live_t} each of these it did not take, which its listing may no "
                f"longer name (it took one when {_TAKEN}): "
                + ", ".join(f"`ALTER TABLE {live_t} {b}`" for b in unsure)
                + _AGAIN
            )
        if late:
            steps.append(
                f"`system.mutations` may have dropped a delete or update {live_t} took "
                f"since {_EXCHANGED_AT}, which ran before the rows the post-swap copies or the "
                f"steps brought: run again on {live_t} each one this `next:` line does not "
                f"name ({_QUERY_LOG}){_AGAIN}"
            )
        # A lightweight update is in no system table but the query log.
        if updated:
            steps.append(
                f"run on {live_t} the lightweight UPDATE {tr.statement_db()}.{self.pre} took "
                f"({_QUERY_LOG})"
            )
        if updated_live:
            steps.append(f"run again the lightweight UPDATE {live_t} took ({_QUERY_LOG})")
        self.next_step = "".join(f"{x}; " for x in steps) + self.state_guidance()
        log("STOPPED: " + "; ".join(why))
        return TOUCHED

    def swapped_before(self) -> int:
        """The live table on the target layout already. With the rollback copy kept, a run may
        have been interrupted after its exchange, before its check: the steps' run after it,
        then the check, from the new layout's metadata time (its creation, unless an ALTER since
        moved it), for a delete the old table took and the live table did not, and, once the
        steps ran, for each one the live table took since its creation, which ran before the
        rows they brought. It refuses while that time may be past the exchange (the two tables
        differ on a column), `system.mutations` may have dropped one of the live table's
        (`new_layout_cut`, with steps) or the old table's listing one of its own since that time,
        until `--history-checked` says the operator checks those by hand; what is left to check
        or run by hand goes first in the next step (`hand`), counted from the times on the
        swapping run's `swap:` line, as does, without steps and once the guidance no longer
        names the `--yes` that makes the check, the run again of each delete the live table took
        before the rows the post-swap copies brought (`rerun_live`). A dry run on a table with
        steps makes no check: the `--yes` its next step names runs the steps, then the check."""
        pre = tr.live_layout(self.ch, self.pre)
        if pre in (None, self.target):
            log("already on the target layout; nothing to do")
            return OK
        row = self.table_row(self.t)
        assert row is not None  # run() found it on the target layout
        created = row[2]
        diff = tr.column_diff(tr.columns(self.ch, self.t), tr.columns(self.ch, self.pre))
        cut = self.new_layout_cut(self.t) if self.steps else ""
        # The old table's deletes come from its listing since that time, which the rollback
        # checks too: one it dropped leaves a delete it took alone unnamed.
        old_cut = self.old_table_cut(self.pre, created)
        flagged = bool(diff or cut or old_cut or self.a.history_checked)
        check = self.both_check()
        if diff:
            first = (
                f"an ALTER since the swap moved loom.{self.t}'s metadata time, from which the "
                f"check after the swap reads: {check}"
            )
        elif old_cut:
            first = self.old_cut_check()
        else:
            # An ALTER that changed no column (an index, a setting) moves it too, unseen here.
            first = (
                f"if {shown(created)}, loom.{self.t}'s metadata time, from which the check after "
                f"the swap reads, is later than {_EXCHANGED_AT}, an ALTER moved it: {check}"
            )
        hand = [first]
        live_t = f"{tr.statement_db()}.{self.t}"
        # The live table's deletes come from its whole listing, which only a cut leaves short.
        if cut:
            hand.append(
                f"`system.mutations` may not name each delete or update {live_t} took since "
                f"{_EXCHANGED_AT}, which ran before the rows the steps' run with "
                f"`--history-checked` brings: after it, run again on {live_t} each one the "
                f"`next:` line of that run does not name ({_QUERY_LOG}){_AGAIN}"
            )
        if not self.steps:
            self.rerun_live = (
                "if the swapping run was interrupted before its check, run again on "
                f"{live_t} each delete or update it took from {_EXCHANGED_AT} until then, "
                f"which ran before the rows the post-swap copies brought ({_QUERY_LOG}){_AGAIN}; "
            )
        self.hand = hand
        if flagged:
            self.forward_flags = " --history-checked"
        if (cut or diff or old_cut) and not self.a.history_checked:
            what = (
                f"loom.{self.t} and loom.{self.pre} differ on columns {diff}"
                if diff
                else cut or old_cut
            )
            log(f"REFUSED: {what}: the check after the swap may miss a delete since the exchange")
            return REFUSED
        if self.steps and (code := self.steps_after_swap()):
            return code
        if self.steps and not self.steps_done:
            # A dry run: a delete named now would run on the live table before the steps of the
            # `--yes` its next step names bring rows from the old table, whose check after them
            # names it again.
            return OK
        # The steps just read the old table, after every delete the live table took since its
        # creation, which an ALTER does not move.
        if code := self.missed_at_exchange(
            created,
            live_all=self.steps_done,
            named_cut=bool(cut),
            recheck_old=not (diff or old_cut),
        ):
            return code
        # A listing that may be cut names what it kept, not each delete the table took; the
        # read starts at the metadata time, which an ALTER moves past the exchange.
        took = "lists" if old_cut else "took"
        log(
            f"on the target layout; loom.{self.pre} {took} no delete since {shown(created)} that "
            "the live table lacks"
        )
        return OK

    def both_check(self) -> str:
        """The check by hand that each delete since the swapping run's checks cover from is
        on both tables: from the run's start, since a delete between its last check and the
        exchange reached the old table alone, and one on both tables is no difference."""
        db = tr.statement_db()
        return (
            f"check by hand that each delete or update since {_CHECKS_FROM} is on both "
            f"{db}.{self.t} and {db}.{self.pre} ({_QUERY_LOG}; run on one what it lacks)"
        )

    def old_cut_check(self) -> str:
        """The check by hand a resume names once the old table's listing may be cut."""
        return f"loom.{self.pre}'s listing may not name each delete it took: {self.both_check()}"

    def steps_after_swap(self) -> int:
        """The steps' run after the swap, which a run interrupted after its exchange left
        undone: reading the old table, inserting into the live one. A repeat writes again
        what an earlier run wrote, rows the engine collapses."""
        log(f"swapped: the step(s) run again, reading loom.{self.pre}")
        if self.a.dry_run:
            log("dry run: nothing changed")
            return OK
        if not self.a.yes:
            log("plan only: pass --yes to run them")
            return UNCONFIRMED
        self.run_steps_on_old()
        return OK

    def run_steps_on_old(self) -> None:
        """The steps' run after the exchange, reading the old table, after reading the
        deletes it has not finished: the steps bring back those rows, even if a delete
        finishes while they run (its merges stop at the exchange, unless that stop failed)."""
        if self.steps:
            self.unfinished = {b for b, _, done in self.data_mutations(self.pre) if not done}
        self.run_steps(self.pre)
        self.steps_done = True

    def check_swapped(self) -> int:
        live = tr.live_layout(self.ch, self.t)
        log("live", self.count_final(self.t), "rows under FINAL; layout", live)
        if live != self.target or not self.exists(self.pre) or self.exists(self.twin):
            log("POSTCONDITION FAILED: the names do not hold what the swap leaves")
            return POSTCONDITION
        tr.same_columns(self.ch, self.t, self.pre)
        return OK

    def rollback(self) -> int:
        self.started = self.server_now()  # before the listings `copy_refusal` reads
        live, kept = tr.live_layout(self.ch, self.t), tr.live_layout(self.ch, self.pre)
        if live is None:
            log(f"REFUSED: no loom.{self.t}; inspect loom.{self.pre} and loom.{self.twin} by hand")
            return REFUSED
        if kept is None:
            log(f"REFUSED: no loom.{self.pre} to roll back to")
            return REFUSED
        if self.target not in (live, kept):
            log(f"REFUSED: neither loom.{self.t} nor loom.{self.pre} has the target layout")
            return REFUSED
        # The old layout live and the new one in the rollback copy: a rollback's exchange
        # ran, and only its log shows whether it finished.
        exchanged = live != self.target
        if exchanged and self.a.since is None:
            log(
                f"REFUSED: loom.{self.t} is the old layout and loom.{self.pre} the new one, so a "
                "rollback ran its exchange. It finished if it logged `ROLLED BACK:`; if not, "
                "--since with the version its `rollback:` line names copies the rows back again"
            )
            return REFUSED
        if not exchanged and self.a.since is not None:
            log(
                f"REFUSED: --since finishes a rollback that ran its exchange; loom.{self.t} is "
                "still the new layout"
            )
            return REFUSED
        # The new layout is live before the exchange, the rollback copy after it.
        new, old_name = (self.pre, self.t) if exchanged else (self.t, self.pre)
        # The copy back names the live table's columns, and the application writes them.
        if diff := tr.column_diff(tr.columns(self.ch, self.t), tr.columns(self.ch, self.pre)):
            self.next_step = (
                "after a migration file of the release altered the table (as 234 does "
                "code_chunks from 1.4), restore a backup taken before the upgrade instead: what "
                "that file wrote is not on the copy. After an ALTER of your own, run it on the "
                "other first. An ALTER moves a table's metadata time, from which the rollback "
                f"compares the old table's deletes, so then {self.both_check()}, and run "
                f"{self.resume(self.a.since, exchanged, anew=True)} before an erasure "
                "runs"
            )
            log(
                f"REFUSED: loom.{self.t} and loom.{self.pre} differ on columns {diff}: an ALTER "
                "since the swap reached one of them alone"
            )
            return REFUSED
        # Read before the exchange: the version a rollback stopped after it resumes from.
        since = self.a.since if exchanged else self.max_version(self.pre)
        if why := self.copy_refusal(new, old_name, since, exchanged):
            log(f"REFUSED: {why}; nothing is copied")
            return REFUSED
        if exchanged:
            log(f"rollback: exchanged already; the rows at version {since} or later copied again")
        else:
            log(
                f"rollback: loom.{self.pre} back in as loom.{self.t}, the rows at version "
                f"{since} or later copied"
            )
        if not self.a.yes:
            log("plan only: pass --yes to roll back")
            return UNCONFIRMED
        self.rollback_started, self.rollback_since = True, since
        # The old layout's patch parts, which stay with it over the exchange: a new one since
        # this read is a lightweight update the live table took and the copy did not. A
        # `--since` resume reads them at its start, so it misses one from before it.
        patches = self.patch_parts(old_name)
        if not exchanged:
            tr.flush_before_exchange(self.ch, self.t)
            self.ch.command(f"EXCHANGE TABLES loom.{self.t} AND loom.{self.pre}")
        # Stopped since the swap; the live table takes every write from here on.
        try:
            self.ch.command(f"SYSTEM START MERGES loom.{self.t}")
        except Exception as e:  # noqa: BLE001 - the copies back go on; the run fails at its end
            self.merges_failed = str(e)[:120]
            log("could not start merges:", self.merges_failed)
        # The rows at the last version too, which a version in seconds may still have been
        # taking at the exchange; a row copied twice is one the engine collapses.
        at = f"{self.version_int} >= {{v:UInt64}}"
        old_layout = live if exchanged else kept  # whichever name held it before
        key = tr.key_columns(old_layout.sorting_key)
        # The live table takes erasures from the exchange on, and the copy does not: before
        # each copy, and after the last read, every delete on one must be on the other too.
        # The second pass: writes in flight at the exchange, landed long since on a resume.
        for i in range(1 if exchanged else 2):
            if i:
                time.sleep(self.a.settle_s)
            if self.stopped_for_a_delete(patches, since):
                return TOUCHED
            n = copy_back(self.ch, self.pre, self.t, old_layout.partition_key, at, {"v": since})
            self.rows_copied += n
            log("rows copied back:", n)
        if self.stopped_for_a_delete(patches, since):
            return TOUCHED
        keys, rows = self.copy_newer(key, old_layout.partition_key)
        self.rows_copied += rows
        log(f"keys the copy held newer, copied back: {keys} ({rows} rows)")
        left = self.q(newer_sql(self.t, self.pre, key, self.version_int, count=True))[0][0]
        # A delete since the last check leaves its keys in the copy alone: named here, not
        # as a key left, whose next step would copy them back.
        if self.stopped_for_a_delete(patches, since):
            return TOUCHED
        if int(left):
            log(
                f"POSTCONDITION FAILED: loom.{self.pre} still holds {left} key(s) at a newer "
                f"version than loom.{self.t}; keep it"
            )
            return POSTCONDITION
        if tr.live_layout(self.ch, self.pre) != self.target:
            log(f"POSTCONDITION FAILED: loom.{self.pre} does not hold the target layout")
            return POSTCONDITION
        if self.merges_failed:
            # A delete the old table took while its merges were stopped runs only once they
            # start: until then its rows stay readable.
            self.next_step = f"{self.started_merges()}then {self.resume(since, True)}"
            log(
                f"POSTCONDITION FAILED: the merges of loom.{self.t} did not start "
                f"({self.merges_failed})"
            )
            return POSTCONDITION
        # The drop's checks read the same listings: the time this run's check covered to
        # goes with it.
        log(
            f"ROLLED BACK: loom.{self.t} is the old layout again; loom.{self.pre} holds the new "
            f"one: `{self.run_line} --drop-pre-rebuild{self.checked_flag()} --yes` drops it when "
            "done"
        )
        return OK

    def stopped_for_a_delete(self, patches: set[str], since: int) -> bool:
        """After the rollback's exchange: whether a copy back from the rollback copy would
        undo a delete or an update (`copy_refusal`), logged as the stop."""
        if why := self.copy_refusal(self.pre, self.t, since, True, patches):
            log(f"STOPPED: {why}; the copy back stops here")
            return True
        return False

    def copy_newer(self, key: list[str], partition_key: str) -> tuple[int, int]:
        """Copy into the live table, the old layout again, the rows of each old key the
        new-layout copy holds at a newer version, or the live table lacks: a row written
        after the swap below the floor, as an edge that `memory.move` carries to a new key
        keeps its `created_at`. The keys come back first and each INSERT binds a batch of
        them (`tr.keys_in`). How many keys, and how many rows of the copy they select."""
        keys = self.q(newer_sql(self.t, self.pre, key, self.version_int))
        if not keys:
            return 0, 0
        types = tr.column_types(tr.columns(self.ch, self.t), key)
        rows = 0
        for where, params in tr.keys_in(key, types, keys):
            rows += copy_back(self.ch, self.pre, self.t, partition_key, where, params)
        return len(keys), rows

    def drop_pre(self) -> int:
        live, kept = tr.live_layout(self.ch, self.t), tr.live_layout(self.ch, self.pre)
        if self.target not in (live, kept):
            log(f"REFUSED: neither loom.{self.t} nor loom.{self.pre} has the target layout")
            return REFUSED
        if kept is None:
            log(f"loom.{self.pre} is already gone")
            return OK
        if live is None:
            log(f"REFUSED: no loom.{self.t}; loom.{self.pre} may be the only copy")
            return REFUSED
        # The old layout live: a rollback ran its exchange, and only its log shows whether it
        # finished.
        if live != self.target:
            self.started = self.server_now()  # before the listings it compares
            if why := self.rolled_back_change(live):
                log(f"REFUSED: {why}; loom.{self.pre} is kept")
                return REFUSED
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

    def rolled_back_change(self, old_layout: tr.Layout) -> str:
        """With the old layout live again after a rollback's exchange, why dropping the
        new-layout copy would lose what the live table lacks, or ''; sets the next step. The
        rollback's own checks: a delete or update one of the two took alone (`copy_refusal`),
        whose record would go with the copy, and an old key the copy holds at a newer version
        than the live table, or the live table lacks (`newer_sql`). Only the rollback's log
        tells the two cases apart, so the next step names both. Before `ROLLED BACK:` the
        rollback's resume finishes it, and its own check runs a delete the live table took
        alone on the live table again too. After it, no copy back wrote rows after such a
        delete, so it is named for the copy alone, and a key the copy holds newer is one the
        live table lost since in a way the listings do not show, which the resume would bring
        back. A refusal over a listing that may be cut names the check by hand first, then
        both commands with `--history-checked`."""
        checked = self.checked_flag()

        def unfinished(flags: str) -> str:
            return (
                "if the rollback did not log `ROLLED BACK:`, finish it before an erasure runs "
                f"with `{self.run_line} --rollback --since <v>{flags} --yes` (<v> from its "
                "`rollback:` line), run the statements its `next:` line names if it refuses or "
                f"stops, then `{self.run_line} --drop-pre-rebuild{flags} --yes`; if it did"
            )

        if why := self.copy_refusal(self.pre, self.t, None, False):
            if self.cut:
                check, flag = self.both_check(), self.checked_flag(anew=True)
                self.next_step = (
                    f"{check[0].upper()}{check[1:]}; then {unfinished(flag)}, "
                    f"`{self.run_line} --drop-pre-rebuild{flag} --yes`"
                )
            else:
                self.next_step = f"{unfinished(checked)}: {self.next_step}"
            return why
        key = tr.key_columns(old_layout.sorting_key)
        newer = self.q(newer_sql(self.t, self.pre, key, self.version_int, count=True))
        if not (n := int(newer[0][0])):
            return ""
        self.next_step = (
            f"{unfinished(checked)}, the live table lost those keys since through a removal "
            "the two mutation listings do not show (a TTL, a partition drop, or a delete a cut "
            "listing no longer names), and finishing the rollback would bring them back: check "
            f"by hand that they are meant to be gone ({_QUERY_LOG}), then drop the copy by hand "
            f"with `DROP TABLE {tr.statement_db()}.{self.pre} SYNC`"
        )
        return (
            f"loom.{self.pre} holds {n} key(s) at a newer version than loom.{self.t}, or that "
            "it lacks: a rollback that did not log `ROLLED BACK:` has not copied them back, and "
            "after one that did the live table lost them since"
        )


def checked_time(value: str) -> UtcTime:
    """A time `--history-checked` takes, in UTC as a `next:` line prints it (`_UTC`)."""
    try:
        return UtcTime(datetime.strptime(value, _UTC).strftime(_UTC))
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"{value!r} is not a UTC time like {_EXAMPLE}") from e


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
        "--since",
        type=int,
        help="with --rollback: finish a rollback stopped after its exchange, from the "
        "version its `rollback:` line names",
    )
    ap.add_argument(
        "--history-checked",
        nargs="?",
        const=True,
        type=checked_time,
        metavar="TIME",
        help="with --rollback, or --drop-pre-rebuild after one: each delete or update since "
        "the time the swapping run's `swap:` line says its checks cover from was checked by "
        f"hand to be on both tables, until the earlier of TIME (UTC, as {_EXAMPLE}) and this "
        "run's start, or bare until this run's start; a `next:` line names the time a run's "
        "check covered to; bare, with --yes on a swapped table: after its refusal over a "
        "column difference or the old table's cut listing, each delete or update since that "
        "time was checked by hand to be on both tables, and the live table's deletes "
        "`system.mutations` may have dropped will be run again by hand after the steps",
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
    if args.since is not None and not args.rollback:
        ap.error("--since goes with --rollback")
    if isinstance(args.history_checked, UtcTime) and not (args.rollback or args.drop_pre_rebuild):
        ap.error("--history-checked TIME goes with --rollback or --drop-pre-rebuild")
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
