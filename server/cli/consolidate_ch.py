"""The ClickHouse half of an absorb: every row some orgs hold in another deployment's
ClickHouse, appended to this deployment's tables (docs/architecture/consolidation.md).

The orgs are new here, so their rows collide with none: each source partition's rows of
the orgs are read into a staging copy of this deployment's table and attached to it
(`ATTACH PARTITION … FROM`), which appends parts beside the other orgs' and fires no
materialized view (the views' own tables are copied as tables). Each attach is checked by
the orgs' row count and hash on both sides and recorded, so a run resumes; a partition
that holds the orgs' rows here without a record was attached before a crash, since the
orgs held nothing before the first run."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from server.cli import absorb_objects, move_ch
from server.cli.move_ch import Endpoint, Table
from server.core import ch_errors

# This deployment's tables with an `org` column that an absorb does not copy, and why.
NOT_CARRIED: Mapping[str, str] = {
    **move_ch.NOT_COPIED,
    "agent_run_claims": "a run's claim, held by a process of the source",
    "graph_projections": "a projection lease, held by a process of the source",
    "task_leases": "a task's lease, held by a process of the source",
    "idempotency": "the replays of the source's requests, keyed across its orgs",
    "embedding_cache": "a cache of embeddings, filled again here",
    "llm_response_cache": "a cache of model answers, keyed by the source's root secret",
    "oauth_state": "the source's sign-in sessions and refresh grants: people sign in again",
    "instance_transfers": "the source's own instance transfers",
    "instance_transfer_orgs": "the source's own instance transfers",
    "instance_transfer_parts": "the source's own instance transfers",
}
# Copied last, so nobody signs in to, or is granted, an org whose content is still landing.
IDENTITY_LAST: tuple[str, ...] = (
    "service_accounts",
    "principal_groups",
    "namespace_invites",
    "namespace_grants",
    "acl_versions",
    "sso_links",
    "namespaces",
    "org_directory",
)
# The row of an absorb's record in `move_partitions` that lists, as JSON in `source_parts`,
# the orgs its passes copied rows of here: table '' names no table.
ORGS_RECORD = ("", "orgs")
# Keyed by name across the deployment: a source bot is copied only under a name this
# deployment does not hold, and never one that wields platform_admin, which spans every org.
BOTS = "machine_identities"
# The crawl approval names the source's scope and signing authority: the source is
# approved again here, so the value is cleared.
CLEARED: Mapping[tuple[str, str], str] = {
    ("knowledge_sources", "approval_enc"): "approve each crawled source again",
}


@dataclass
class Sealed:
    """The columns of a table that hold a value sealed under a root secret."""

    columns: dict[str, str]  # column: purpose


def sealed_columns() -> dict[str, Sealed]:
    """The org tables whose rows hold sealed values (`server/cli/secrets.py` SEALED)."""
    from server.cli.secrets import SEALED

    out: dict[str, Sealed] = {}
    for table, column, path, purpose, _filter in SEALED:
        name = table.removeprefix("loom.")
        if path or name in NOT_CARRIED or name == "signing_keys":
            continue  # a JSON path is only in the deployment's provider configuration
        out.setdefault(name, Sealed({})).columns[column] = purpose
    return out


@dataclass
class TableReport:
    table: str
    rows: int = 0
    partitions: int = 0
    skipped: int = 0  # recorded by an earlier run
    notes: list[str] = field(default_factory=list)


@dataclass
class AbsorbReport:
    tables: list[TableReport] = field(default_factory=list)

    @property
    def rows(self) -> int:
        return sum(t.rows for t in self.tables)


def org_tables(client: Any, database: str) -> dict[str, Table]:
    """This side's tables with an `org` column that an absorb copies."""
    names = {
        r[0]
        for r in client.query(
            "SELECT table FROM system.columns WHERE database = {db:String} AND name = 'org'",
            parameters={"db": database},
        ).result_rows
    }
    inv = move_ch.inventory(client, database)
    return {
        n: t
        for n, t in inv.items()
        if n in names and n not in NOT_CARRIED and not t.keyed and not n.startswith("_")
    }


def ordered(tables: Iterable[str], late: Iterable[str] = ()) -> list[str]:
    """Content first, then the `late` tables, then the identity tables in `IDENTITY_LAST`'s
    order."""
    names, after = set(tables), set(late) - set(IDENTITY_LAST)
    return (
        sorted(names - set(IDENTITY_LAST) - after)
        + sorted(names & after)
        + [t for t in IDENTITY_LAST if t in names]
    )


Filter = tuple[str, Mapping[str, Any]]  # a further condition on a table's rows, its params
NO_FILTER: Filter = ("", {})


def _where(
    orgs: Sequence[str], partition: str | None, extra: Filter = NO_FILTER
) -> tuple[str, dict[str, Any]]:
    where = "org IN {orgs:Array(String)}" + (f" AND {extra[0]}" if extra[0] else "")
    params: dict[str, Any] = {"orgs": list(orgs), **extra[1]}
    if partition is not None:
        where += " AND _partition_id = {p:String}"
        params["p"] = partition
    return where, params


def org_tally(
    client: Any,
    database: str,
    table: Table,
    orgs: Sequence[str],
    partition: str | None,
    *,
    skip: Iterable[str] = (),
    extra: Filter = NO_FILTER,
) -> tuple[int, int]:
    """The orgs' rows in a partition (every partition with None), and their hash sum over
    the stored columns but `skip` (those an absorb rewrites)."""
    left = set(skip)
    cols = tuple(c for c in table.stored if c.name not in left)
    where, params = _where(orgs, partition, extra)
    n, h = client.query(
        f"SELECT count(), {move_ch.hash_expr(cols)} FROM "
        f"{move_ch.quoted(database)}.{move_ch.quoted(table.name)} WHERE {where}",
        parameters=params,
        settings=dict(move_ch.READ_SETTINGS),
    ).result_rows[0]
    return int(n), int(h)


def held_orgs(client: Any, database: str, orgs: Sequence[str]) -> dict[str, int]:
    """The orgs this side holds any account, namespace or memory of: an absorb lands only
    orgs a deployment does not hold."""
    out: dict[str, int] = {}
    for table in ("namespaces", "memory", "org_directory"):
        try:
            rows = client.query(
                f"SELECT org, count() FROM {move_ch.quoted(database)}.{table} "
                "WHERE org IN {orgs:Array(String)} GROUP BY org",
                parameters={"orgs": list(orgs)},
            ).result_rows
        except Exception as e:  # a missing table holds nothing; anything else is raised
            if ch_errors.error_code(e) != ch_errors.UNKNOWN_TABLE_CODE:
                raise
            continue
        for org, n in rows:
            out[org] = out.get(org, 0) + int(n)
    return out


def source_orgs(client: Any, database: str) -> list[str]:
    """The orgs the source holds namespaces of."""
    return [
        r[0]
        for r in client.query(
            f"SELECT DISTINCT org FROM {move_ch.quoted(database)}.namespaces FINAL "
            "WHERE org NOT IN ('', '-', '*') ORDER BY org"
        ).result_rows
    ]


@dataclass
class Absorb:
    """One absorb run: where from, where to, which orgs, and how sealed values convert."""

    source: Endpoint
    target: Endpoint
    orgs: list[str]
    run_id: str
    absorb_id: str  # the record key: a rerun of the same absorb resumes it
    reseal: Callable[[str, str], str | None] | None  # (purpose, value) -> resealed value
    final: bool = True  # False: a pass while the source serves, the identity tables held back
    progress: Callable[[str], None] = print
    filters: dict[str, Filter] = field(default_factory=dict)  # table: rows it copies of the orgs'
    # Run once in the last pass before the first identity table lands: what must be here
    # before anyone of the orgs can sign in (the Postgres copy).
    before_identity: Callable[[], None] | None = None
    # Tables that land in the last pass alone, after `before_identity`: under the Postgres
    # authority the originals' rows, as this deployment's blob GC deletes a ClickHouse bytes
    # row no Postgres catalog row names, and the catalog comes with the Postgres copy.
    after_copy: frozenset[str] = frozenset()
    # The Postgres copy committed, in an earlier run or by `before_identity` in this one: the
    # orgs are served here from then on, so no unit deletes their rows here (`_Unit.absorb`).
    committed: bool = False
    # Asked before each table and partition: true ends the pass there (its worker's pass was
    # cut off), and a later run resumes from what the record holds.
    stop: Callable[[], bool] = lambda: False
    # Where the originals the source keeps as objects are copied to here; None when this
    # deployment has no bucket, which the absorb refuses before a pass if any such is held.
    relocation: absorb_objects.Relocation | None = None

    @property
    def org_set(self) -> str:
        """A digest of the run's orgs, part of what each unit's record says it copied."""
        import hashlib

        return hashlib.sha256("\x00".join(sorted(self.orgs)).encode()).hexdigest()[:16]

    def check_stop(self) -> None:
        if self.stop():
            raise Stopped("the absorb was stopped part way")


class Stopped(RuntimeError):
    """The absorb's `stop` said so: what it copied is recorded, and a later run resumes."""


class Diverged(move_ch.MoveRefused):
    """A side wrote rows of the orgs after the Postgres copy committed, from when they are
    served here: no run copies over either side, so a rerun refuses alike."""


def bot_filter(dst: Any, database: str, orgs: Sequence[str]) -> Filter:
    """The source bots an absorb copies: those under a name no other org's bot holds here,
    and none that wields platform_admin, which reaches every org."""
    held = [
        r[0]
        for r in dst.query(
            f"SELECT DISTINCT name FROM {move_ch.quoted(database)}.{BOTS} FINAL "
            "WHERE org NOT IN {orgs:Array(String)}",
            parameters={"orgs": list(orgs)},
        ).result_rows
    ]
    return ("platform_admin = 0 AND name NOT IN {held_bots:Array(String)}", {"held_bots": held})


def absorb_all(a: Absorb) -> AbsorbReport:
    src, dst = move_ch.connect(a.source), move_ch.connect(a.target)
    source_tables = org_tables(src, a.source.database)
    target_tables = org_tables(dst, a.target.database)
    differ = move_ch.check_columns(
        {n: t for n, t in source_tables.items() if n in target_tables}, target_tables
    )
    if differ:
        raise move_ch.MoveRefused(
            "the source's tables differ from this deployment's (" + "; ".join(differ[:5]) + "): "
            "run the same release on both, upgrading the older first"
        )
    sealed = sealed_columns()
    if BOTS in target_tables:
        a.filters[BOTS] = bot_filter(dst, a.target.database, a.orgs)
    done = recorded(dst, a.target.database, a.absorb_id)
    report = AbsorbReport()
    late = set(IDENTITY_LAST) | a.after_copy
    names = ordered((n for n in source_tables if n in target_tables), a.after_copy)
    first = a.before_identity if a.final else None
    for name in names if a.final else [n for n in names if n not in late]:
        a.check_stop()
        if first is not None and name in late:
            hook, first = first, None
            hook()
        tr = TableReport(name)
        report.tables.append(tr)
        unit = _Unit(a, src, dst, source_tables[name], target_tables[name], sealed.get(name))
        unit.absorb({k[1]: v for k, v in done.items() if k[0] == name}, tr)
        if tr.rows or tr.partitions:
            a.progress(f"  ✓ {name}: {tr.rows:,} rows, {tr.partitions} partition(s) copied")
    if first is not None:
        first()
    return report


@dataclass
class _Unit:
    """One table's absorb: by partition where both sides lay the table out alike, else whole
    (`move_ch.WHOLE`)."""

    a: Absorb
    src: Any
    dst: Any
    source_table: Table
    table: Table
    sealed: Sealed | None

    @property
    def by_partition(self) -> bool:
        return self.source_table.partition_key == self.table.partition_key

    @property
    def extra(self) -> Filter:
        return self.a.filters.get(self.table.name, NO_FILTER)

    @property
    def resealed(self) -> set[str]:
        """The columns rewritten row by row here: sealed values, and cleared ones."""
        cols = set(self.sealed.columns) if self.sealed else set()
        return cols | {c for (t, c) in CLEARED if t == self.table.name}

    @property
    def relocated(self) -> set[str]:
        """The column naming an original's object, which the copy names in its place here."""
        held = self.table.name in absorb_objects.CH_TABLES and self.a.relocation is not None
        return {"location"} if held else set()

    @property
    def rewritten(self) -> set[str]:
        """The columns that differ here from the source's, which the tallies leave out."""
        return self.resealed | self.relocated

    def absorb(self, done: Mapping[str, Done], tr: TableReport) -> None:
        parts = move_ch.partitions(self.src, self.a.source.database, self.table.name)
        held = set(
            _org_partitions(
                self.src, self.a.source.database, self.table.name, self.a.orgs, self.extra
            )
        )
        if self.by_partition:
            units = {p: parts[p].parts for p in held if p in parts}
        else:
            units = {move_ch.WHOLE: move_ch.part_sets(parts).parts} if held else {}
        # A unit recorded for other orgs (an org the source took on between passes of an
        # absorb of every org it holds) is judged by its tally over this run's orgs, not by
        # its unchanged parts: the org's rows may sit in parts copied before.
        units = {p: f"{self.a.org_set}/{sets}" for p, sets in units.items()}
        # A unit copied before whose rows of the orgs the source no longer holds.
        gone = {p: "" for p in done if p not in units and done[p].rows}
        todo: dict[str, str] = {}
        diverged: list[str] = []
        for pid, sets in {**units, **gone}.items():
            if pid in done and done[pid].parts == sets:
                continue
            if pid in done and sets:
                # A merge on the source renames parts without changing a row: the orgs'
                # rows read alike, so the copy here stands and only its record moves on.
                now = self._tally(pid)
                if (now[0], now[1]) == (done[pid].rows, done[pid].checksum):
                    record(self.dst, self.a, self.table.name, pid, sets, now)
                    continue
            if self.a.committed:
                verdict = self._after_copy(pid, sets, done)
                if verdict == "diverged":
                    diverged.append(pid)
                elif verdict == "copy":
                    todo[pid] = sets
                continue
            todo[pid] = sets
        if diverged:
            raise Diverged(
                f"{self.table.name}: the source's rows of these orgs in "
                f"{', '.join(sorted(diverged)[:5])} changed since the Postgres copy "
                "committed, or this deployment wrote rows of them there. The orgs have been "
                "served here since that copy, so neither side is overwritten: keep the source "
                "stopped from the last pass on"
            )
        if not todo:
            return
        staging = move_ch.create_staging(
            self.dst, self.a.target.database, self.table.name, self.a.run_id
        )
        try:
            for pid in sorted(todo):
                self.a.check_stop()
                tally = self._copy(None if pid == move_ch.WHOLE else pid, staging)
                record(self.dst, self.a, self.table.name, pid, todo[pid], tally)
                tr.partitions += 1
                tr.rows += tally[0]
        finally:
            self.dst.command(f"DROP TABLE IF EXISTS {self._q(staging)} SYNC")

    def _after_copy(
        self, pid: str, sets: str, done: Mapping[str, Done]
    ) -> Literal["copy", "kept", "diverged"]:
        """What becomes of a unit whose source parts changed or that no run recorded, once
        the Postgres copy committed and the orgs are served here, so that no unit deletes a
        row of theirs. A recorded one whose source rows changed diverged. An unrecorded one
        is copied where this deployment holds none of the orgs' rows, kept and recorded
        where it holds the source's alone (a run that stopped between its attach and its
        record), and diverged where it holds others."""
        if pid in done:
            return "diverged"
        part = None if pid == move_ch.WHOLE else pid
        db = self.a.target.database
        here = org_tally(self.dst, db, self.table, self.a.orgs, part, skip=self.rewritten)
        if not here[0]:
            return "copy"
        if here != self._tally(pid):
            return "diverged"
        record(self.dst, self.a, self.table.name, pid, sets, here)
        return "kept"

    def _tally(self, pid: str) -> tuple[int, int]:
        """The orgs' rows of a source unit, by count and hash, as the record keeps them."""
        return org_tally(
            self.src,
            self.a.source.database,
            self.table,
            self.a.orgs,
            None if pid == move_ch.WHOLE else pid,
            skip=self.rewritten,
            extra=self.extra,
        )

    def _q(self, name: str) -> str:
        return f"{move_ch.quoted(self.a.target.database)}.{move_ch.quoted(name)}"

    def _copy(self, pid: str | None, staging: str) -> tuple[int, int]:
        """Replace the orgs' rows of one unit here with the source's; their tally. Once the
        Postgres copy committed, the unit holds none of their rows here (`_after_copy`), and
        what this deployment writes there meanwhile stays: the check after the attach then
        fails, and a rerun refuses."""
        if not self.a.committed:
            self._drop_ours(pid)
        self.dst.command(f"TRUNCATE TABLE {self._q(staging)}")
        self._stage(pid, staging)
        for part in _staged_partitions(self.dst, self.a.target.database, staging):
            self.dst.command(
                f"ALTER TABLE {self._q(self.table.name)} ATTACH PARTITION ID {{p:String}} "
                f"FROM {self._q(staging)}",
                parameters={"p": part},
            )
        if self.relocated:
            assert self.a.relocation is not None
            self.a.relocation.landed()
        return self._verify(pid)

    def _drop_ours(self, pid: str | None) -> None:
        """Delete the orgs' rows an earlier pass attached to this unit: the orgs were not
        here before the absorb's first pass, so every such row is the absorb's own copy."""
        n, _ = org_tally(self.dst, self.a.target.database, self.table, self.a.orgs, pid)
        if n:
            _delete_orgs(self.dst, self.a.target.database, self.table.name, self.a.orgs, pid)

    def _stage(self, pid: str | None, staging: str) -> None:
        """The orgs' rows of one source unit, written to staging: sealed values sealed
        again under this deployment's root, cleared ones emptied, and each original the
        source keeps as an object copied into this deployment's bucket first, its row
        naming the copy."""
        cols = [c.name for c in self.table.stored]
        where, params = _where(self.a.orgs, pid, self.extra)
        source = f"{move_ch.quoted(self.a.source.database)}.{move_ch.quoted(self.table.name)}"
        exprs = [
            f"{absorb_objects.CH_TARGET} AS {move_ch.quoted(c)}"
            if c in self.relocated
            else move_ch.quoted(c)
            for c in cols
        ]
        if self.relocated:
            assert self.a.relocation is not None
            for (uri,) in self.src.query(
                f"SELECT DISTINCT location FROM {source} WHERE {where} AND location != ''",
                parameters=params,
            ).result_rows:
                self.a.relocation.copy(str(uri))
            params = {**params, "root": self.a.relocation.root}
        select = f"SELECT {', '.join(exprs)} FROM {source} AS t WHERE {where}"
        if not self.resealed:
            summary = self.dst.raw_insert(
                table=self._q(staging),
                column_names=cols,
                insert_block=move_ch.stream(self.src, select, params),
                fmt="Native",
                settings=dict(move_ch.INSERT_SETTINGS),
            )
            written = int(getattr(summary, "written_rows", 0) or 0)
        else:
            rows = [list(r) for r in self.src.query(select, parameters=params).result_rows]
            for i, col in enumerate(cols):
                if col in self.resealed:
                    for r in rows:
                        r[i] = self._rewrite(col, r[i])
            if rows:
                self.dst.insert(
                    f"{self.a.target.database}.{staging}",
                    rows,
                    column_names=cols,
                    settings=dict(move_ch.INSERT_SETTINGS),
                )
            written = len(rows)
        expected = org_tally(
            self.src, self.a.source.database, self.table, self.a.orgs, pid, extra=self.extra
        )[0]
        if written != expected:
            raise RuntimeError(
                f"{self.table.name} partition {pid or move_ch.WHOLE}: wrote {written} rows, "
                f"the source reads {expected}: stop every process of the source and run it again"
            )

    def _rewrite(self, column: str, value: Any) -> str:
        if not value or (self.table.name, column) in CLEARED:
            return ""
        assert self.sealed is not None
        if self.a.reseal is None:
            return ""  # without the source's root secret the value is left out
        got = self.a.reseal(self.sealed.columns[column], str(value))
        if got is None:
            raise RuntimeError(
                f"{self.table.name}.{column}: a value the source's root secret does not open: "
                "pass the secret the source ran with"
            )
        return got

    def _verify(self, pid: str | None) -> tuple[int, int]:
        a, skip = self.a, self.rewritten
        ours = org_tally(
            self.src, a.source.database, self.table, a.orgs, pid, skip=skip, extra=self.extra
        )
        theirs = org_tally(self.dst, a.target.database, self.table, a.orgs, pid, skip=skip)
        if theirs == ours:
            return ours
        if self.table.collapsing and _final_rows(
            self.src, a.source.database, self.table, a.orgs, pid, self.extra
        ) == _final_rows(self.dst, a.target.database, self.table, a.orgs, pid):
            return ours  # the staging copy merged on arrival: the rows a read sees agree
        raise RuntimeError(
            f"{self.table.name} partition {pid or move_ch.WHOLE}: this deployment holds "
            f"{theirs[0]} of the orgs' rows (hash {theirs[1]}), the source {ours[0]} "
            f"(hash {ours[1]})"
        )


def _delete_orgs(dst: Any, database: str, table: str, orgs: Sequence[str], pid: str | None) -> None:
    """Delete the orgs' rows of one table here, of one partition with `pid`."""
    where, params = _where(orgs, None)
    scope = "" if pid is None else " IN PARTITION ID {p:String}"
    dst.command(
        f"ALTER TABLE {move_ch.quoted(database)}.{move_ch.quoted(table)} DELETE{scope} "
        f"WHERE {where}",
        parameters={**params, **({} if pid is None else {"p": pid})},
        settings={"mutations_sync": 2},
    )


def copied_objects(dst: Any, database: str, orgs: Sequence[str], root: str) -> list[str]:
    """The objects under this deployment's root that rows of `orgs` here name: the copies
    an absorb made of the source's, as the orgs were new here at its first pass."""
    out: set[str] = set()
    for table in absorb_objects.CH_TABLES:
        out |= {
            str(r[0])
            for r in dst.query(
                f"SELECT DISTINCT location FROM {move_ch.quoted(database)}."
                f"{move_ch.quoted(table)} WHERE org IN {{orgs:Array(String)}} "
                "AND startsWith(location, {root:String})",
                parameters={"orgs": list(orgs), "root": root + "/"},
            ).result_rows
        }
    return sorted(out)


def drop_orgs(dst: Any, database: str, orgs: Sequence[str]) -> dict[str, int]:
    """Delete every row of `orgs` from this deployment's tables an absorb copies: those an
    absorb's earlier passes copied of orgs the source no longer holds, which never landed
    here and which no one but the absorb wrote (the orgs were new here at its first pass,
    and nothing of theirs is served before the last pass lands them). Table -> rows."""
    out = {}
    for name, table in org_tables(dst, database).items():
        n, _ = org_tally(dst, database, table, orgs, None)
        if n:
            _delete_orgs(dst, database, name, orgs, None)
            out[name] = n
    return out


def _org_partitions(
    client: Any, database: str, table: str, orgs: Sequence[str], extra: Filter = NO_FILTER
) -> dict[str, int]:
    where, params = _where(orgs, None, extra)
    return {
        str(p): int(n)
        for p, n in client.query(
            f"SELECT _partition_id, count() FROM {move_ch.quoted(database)}."
            f"{move_ch.quoted(table)} WHERE {where} GROUP BY _partition_id",
            parameters=params,
            settings=dict(move_ch.READ_SETTINGS),
        ).result_rows
    }


def _staged_partitions(client: Any, database: str, staging: str) -> list[str]:
    return [
        r[0]
        for r in client.query(
            "SELECT DISTINCT partition_id FROM system.parts WHERE database = {db:String} "
            "AND table = {t:String} AND active ORDER BY partition_id",
            parameters={"db": database, "t": staging},
        ).result_rows
    ]


def _final_rows(
    client: Any,
    database: str,
    table: Table,
    orgs: Sequence[str],
    pid: str | None,
    extra: Filter = NO_FILTER,
) -> int:
    where, params = _where(orgs, pid, extra)
    return int(
        client.query(
            f"SELECT count() FROM {move_ch.quoted(database)}.{move_ch.quoted(table.name)} "
            f"FINAL WHERE {where}",
            parameters=params,
            settings=dict(move_ch.READ_SETTINGS),
        ).result_rows[0][0]
    )


@dataclass(frozen=True)
class Done:
    """A unit an earlier pass copied: the source's part set then, and the orgs' rows."""

    parts: str
    rows: int
    checksum: int


def recorded_orgs(done: Mapping[tuple[str, str], Done]) -> list[str]:
    """The orgs an absorb's passes copied rows of here, from its record (`ORGS_RECORD`)."""
    held = done.get(ORGS_RECORD)
    return [str(o) for o in json.loads(held.parts)] if held else []


def record_orgs(dst: Any, database: str, absorb_id: str, orgs: Iterable[str]) -> None:
    """Write the absorb's record of the orgs it copied rows of here."""
    names = sorted(set(orgs))
    dst.insert(
        f"{database}.{move_ch.PARTITIONS_TABLE}",
        [[absorb_id, *ORGS_RECORD, json.dumps(names), len(names), 0, datetime.now(UTC)]],
        column_names=[
            "move_id",
            "table_name",
            "partition_id",
            "source_parts",
            "rows",
            "checksum",
            "copied_at",
        ],
        settings={"async_insert": 0},
    )


def recorded(client: Any, database: str, absorb_id: str) -> dict[tuple[str, str], Done]:
    rows = client.query(
        f"SELECT table_name, partition_id, source_parts, rows, checksum FROM "
        f"{move_ch.quoted(database)}.{move_ch.PARTITIONS_TABLE} FINAL WHERE move_id = {{m:String}}",
        parameters={"m": absorb_id},
    ).result_rows
    return {(str(t), str(p)): Done(str(s), int(n), int(c)) for t, p, s, n, c in rows}


def record(
    dst: Any, a: Absorb, table: str, pid: str, source_parts: str, tally: tuple[int, int]
) -> None:
    dst.insert(
        f"{a.target.database}.{move_ch.PARTITIONS_TABLE}",
        [[a.absorb_id, table, pid, source_parts, tally[0], tally[1], datetime.now(UTC)]],
        column_names=[
            "move_id",
            "table_name",
            "partition_id",
            "source_parts",
            "rows",
            "checksum",
            "copied_at",
        ],
        settings={"async_insert": 0},
    )
