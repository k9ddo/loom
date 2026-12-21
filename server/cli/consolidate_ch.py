"""The ClickHouse half of an absorb: every row some orgs hold in another deployment's
ClickHouse, appended to this deployment's tables
(docs/architecture/deployment-moves.md#absorbing-an-installation).

The orgs are new here, so their rows collide with none: each source partition's rows of
the orgs are read into a staging copy of this deployment's table, checked there against
the source by the orgs' row count and hash, and attached (`ATTACH PARTITION … FROM`),
which appends parts beside the other orgs' and fires no materialized view (the views' own
tables are copied as tables). Each unit is recorded once attached, so a run resumes. Until
the orgs are served here, a unit copied again replaces the orgs' rows an earlier pass
attached, since the orgs held nothing here before the first pass; once they are served
here (the Postgres copy committed), no unit deletes a row of theirs (`_Unit._after_commit`)."""

from __future__ import annotations

import json
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Literal

from server.cli import absorb_objects, move_ch
from server.cli.move_ch import Endpoint, Table
from server.core import ch, ch_errors
from server.core.ch_names import SCHEMA, TELEMETRY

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
    # Read in commit order by the source's own journal: a back-dated row landing here would
    # sit behind this deployment's reads, and a restore here holds none of the orgs' rows
    # from before the absorb for a record to take out again.
    "governance_outbox": "the source's removal records, for restores of its own backups",
    # A grant names a ClickHouse user, which this deployment's ClickHouse may hold under the
    # same name for someone else: a copied grant would let that user read the orgs.
    "sql_access": "grants to the source's SQL users, which are granted again here",
}
# Keyed by name across the deployment: a source bot is copied only under a name this
# deployment does not hold, and never one that wields platform_admin, which spans every org.
BOTS = "machine_identities"
# Copied after the content tables, so nobody signs in to, or is granted, an org whose
# content is still landing; in this order.
IDENTITY_LAST: tuple[str, ...] = (
    # A bot's roles are on its own row (`ns_roles`) and it needs no org directory entry
    # to mint a token, so a bot copied early would reach the orgs' content still landing.
    # First, after the read of the names other orgs' bots hold here and `Absorb.commit`,
    # which runs between that read and this copy (`absorb_all`).
    BOTS,
    "service_accounts",
    "principal_groups",
    "namespace_invites",
    "namespace_grants",
    "acl_versions",
    "org_admins",
    "person_aliases",
    "sso_links",
    "namespaces",
    "org_directory",
)
# The row of an absorb's record in `move_partitions` that lists, as JSON in `source_parts`,
# the orgs its passes copied rows of here: table '' names no table.
ORGS_RECORD = ("", "orgs")
# The crawl approval names the source's scope and signing authority: the source is
# approved again here, so the value is cleared.
CLEARED: Mapping[tuple[str, str], str] = {
    ("knowledge_sources", "approval_enc"): "approve each crawled source again",
}
# What a unit's record adds to its orgs when the pass left its sealed values out, without
# the source's root secret (`_Unit._rewrite`): a pass with the secret copies it again.
UNSEALED = "+unsealed"
# Columns set to this value on each row copied here (`tests/unit/test_absorb_tables.py`):
# - a column a refreshable view reads its watermark from across every org (`max(col)` of
#   its own table with no `org = ''` sentinel): a source's newer mark would move this
#   deployment's past rows it has not folded yet, which no refresh then folds;
# - the ledger's `ingested_at`, which the cost, spend and SLI roll-ups fold past and sum:
#   a copied row the source took after this deployment's mark would be folded here as
#   well as in the roll-ups copied with it, so no copied row is ever above the mark, and
#   the copied roll-ups stay the only fold of it.
RESET: Mapping[tuple[str, str], str] = {
    ("memory_exposure_breadth_hourly", "ts_hwm"): "toDateTime(0)",
    ("agent_events", "ingested_at"): "toDateTime64(0, 3)",
    ("agent_events_private", "ingested_at"): "toDateTime64(0, 3)",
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


def ordered(tables: Iterable[str], after: Iterable[str] = ()) -> list[str]:
    """Content first, then the identity tables in `IDENTITY_LAST`'s order, then the `after`
    tables."""
    names, last = set(tables), set(after) - set(IDENTITY_LAST)
    return (
        sorted(names - set(IDENTITY_LAST) - last)
        + [t for t in IDENTITY_LAST if t in names]
        + sorted(names & last)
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
    final: bool = False,
) -> tuple[int, int]:
    """The orgs' rows in a partition (every partition with None), and their hash sum over
    the stored columns but `skip` (those an absorb rewrites); with `final`, as a read with
    FINAL sees them, aggregate states by their results, which the engine's merges do not
    change (`move_ch.row_hash`)."""
    left = set(skip)
    cols = tuple(c for c in table.stored if c.name not in left)
    where, params = _where(orgs, partition, extra)
    n, h = client.query(
        f"SELECT count(), {move_ch.hash_expr(cols, final=final)} FROM "
        f"{move_ch.quoted(database)}.{move_ch.quoted(table.name)}"
        f"{' FINAL' if final else ''} WHERE {where}",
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


def held_rows(client: Any, database: str, orgs: Sequence[str]) -> dict[str, dict[str, int]]:
    """This side's tables an absorb copies that hold rows of `orgs`: table -> org -> rows.
    Until the Postgres copy commits, a pass deletes the orgs' rows in each unit it copies,
    and every row of an org that left the source (`_Unit._drop_ours`, `drop_orgs`): those
    are the absorb's own copies only when its first pass found none."""
    where, params = _where(orgs, None)
    out = {}
    for name in sorted(org_tables(client, database)):
        rows = client.query(
            f"SELECT org, count() FROM {move_ch.quoted(database)}.{move_ch.quoted(name)} "
            f"WHERE {where} GROUP BY org ORDER BY org",
            parameters=params,
            settings=dict(move_ch.READ_SETTINGS),
        ).result_rows
        if rows:
            out[name] = {str(org): int(n) for org, n in rows}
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
    final: bool = True  # False: a pass while the source serves, the late tables held back
    progress: Callable[[str], None] = print
    filters: dict[str, Filter] = field(default_factory=dict)  # table: rows it copies of the orgs'
    # Run once in the last pass, after the content tables and before the first late one
    # (`late`). Under the Postgres authority, the Postgres copy, from whose commit the orgs
    # are served here: the tables that grant anyone a way into an org (its namespaces,
    # grants, admins, accounts, bots and sign-in connections) are Postgres's, so nobody
    # reaches the orgs here before it. With ClickHouse alone, the copy of the orgs' token
    # revocations, which lands before those tables do.
    commit: Callable[[], None] | None = None
    # Tables that land in the last pass alone, after the identity tables: under the Postgres
    # authority the originals' rows, as this deployment's blob GC deletes a ClickHouse bytes
    # row no Postgres catalog row names, and the catalog comes with the Postgres copy.
    after_copy: frozenset[str] = frozenset()
    # The Postgres copy committed, in an earlier run or by `commit` in this one: the orgs
    # are served here from then on, so no unit deletes their rows here (`_Unit.absorb`).
    committed: bool = False
    # Asked before each table and partition: true ends the pass there (its worker's pass was
    # cut off), and a later run resumes from what the record holds.
    stop: Callable[[], bool] = lambda: False
    # Where the originals the source keeps as objects are copied to here; None when this
    # deployment has no bucket, which the absorb refuses before a pass if any such is held.
    relocation: absorb_objects.Relocation | None = None
    # The database of this deployment that holds the absorb's records ('' for `target`'s),
    # and the alias `target`'s tables go by in them: the SLI roll-up's database is recorded
    # in the schema's records (`absorb_telemetry`).
    records: str = ""
    alias: str = SCHEMA
    # The source's tables a refreshable view appends to (`move_ch.appended_tables`), read by
    # `absorb_all`: their views write them, stopped or not.
    appended: frozenset[str] = frozenset()
    # The bot names other orgs' bots hold here, read once in the last pass before `commit`
    # (`absorb_all`): the bot copy and, with ClickHouse alone, the revocation copy leave
    # out the same source bots.
    held: list[str] = field(default_factory=list)

    def key(self, table: str) -> str:
        """A table's name in the absorb's records."""
        return table if self.alias == SCHEMA else f"{self.alias}.{table}"

    @property
    def late(self) -> frozenset[str]:
        """The tables a pass while the source serves holds back to the last pass."""
        return frozenset(IDENTITY_LAST) | self.after_copy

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
    """The source wrote rows of the orgs after the Postgres copy committed, from when they
    are served here: no run copies over either side, so a rerun refuses alike."""


def held_bots(dst: Any, database: str, orgs: Sequence[str]) -> list[str]:
    """The bot names other orgs than `orgs` hold in this deployment's ClickHouse. A decision
    read (`ch.decision_settings`): a name left out would let a source bot of that name, and
    the source's revocations of it, land on another org's bot."""
    return [
        r[0]
        for r in dst.query(
            f"SELECT DISTINCT name FROM {move_ch.quoted(database)}.{BOTS} FINAL "
            "WHERE org NOT IN {orgs:Array(String)}",
            parameters={"orgs": list(orgs)},
            settings=ch.decision_settings(),
        ).result_rows
    ]


def bot_filter(source_database: str, orgs: Sequence[str], held: Sequence[str]) -> Filter:
    """The source bots an absorb copies: those under a name no other org's bot holds here
    (`held`, from `held_bots`), and none that wields platform_admin, which reaches every
    org. A name is judged by its latest version there, as a read with FINAL keeps it, so an
    older version of a bot since made an admin, or moved to another org, is not copied as a
    bot of the orgs either."""
    theirs = f"{move_ch.quoted(source_database)}.{BOTS}"
    return (
        f"platform_admin = 0 AND name IN (SELECT name FROM {theirs} FINAL "
        "WHERE org IN {orgs:Array(String)} AND platform_admin = 0 "
        "AND name NOT IN {held_bots:Array(String)})",
        {"held_bots": list(held)},
    )


def absorb_all(a: Absorb) -> AbsorbReport:
    src, dst = move_ch.connect(a.source), move_ch.connect(a.target)
    source_tables = org_tables(src, a.source.database)
    target_tables = org_tables(dst, a.target.database)
    differ = move_ch.check_columns(
        {n: t for n, t in source_tables.items() if n in target_tables}, target_tables, a.alias
    )
    if differ:
        raise move_ch.MoveRefused(
            "the source's tables differ from this deployment's (" + "; ".join(differ[:5]) + "): "
            "run the same release on both, upgrading the older first"
        )
    sealed = sealed_columns()
    a.appended = move_ch.appended_tables(src, a.source.database)
    done = recorded(dst, a.records or a.target.database, a.absorb_id)
    report = AbsorbReport()
    names = ordered((n for n in source_tables if n in target_tables), a.after_copy)
    pending = a.final  # the last pass's step before its first identity table

    def before_identity() -> None:
        if BOTS in names:
            # Read once for the bot copy and `commit`, which runs between this read and the
            # bot copy: a name another org's bot took here since an earlier read would
            # otherwise be copied over, under the newest row the name keeps.
            a.held = held_bots(dst, a.target.database, a.orgs)
            a.filters[BOTS] = bot_filter(a.source.database, a.orgs, a.held)
        if a.commit is not None:
            a.commit()

    for name in names if a.final else [n for n in names if n not in a.late]:
        a.check_stop()
        if pending and name in a.late:
            pending = False
            before_identity()
        tr = TableReport(name)
        report.tables.append(tr)
        unit = _Unit(a, src, dst, source_tables[name], target_tables[name], sealed.get(name))
        unit.absorb({k[1]: v for k, v in done.items() if k[0] == a.key(name)}, tr)
        if tr.rows or tr.partitions:
            a.progress(f"  ✓ {a.key(name)}: {tr.rows:,} rows, {tr.partitions} partition(s) copied")
    if pending:
        before_identity()
    return report


def absorb_telemetry(a: Absorb, roll_ups: tuple[str, str] | None) -> AbsorbReport | None:
    """Absorb the orgs' rows of the source schema's SLI roll-up into this deployment's, in
    `roll_ups` (the source's database and this deployment's, `move_ch.telemetry_database`),
    recorded in the schema's records under its alias; None where the source holds none
    (`instance_absorb._Telemetry.pair`). It is content: copied in every pass, before the
    schema's tables, so before the Postgres copy and the identity tables, and replaced by a
    later pass until then. This deployment folds none of the ledger rows the absorb copies
    (`RESET`), so the copied minutes are their only fold here; the mark is a row of org '',
    which no absorb copies."""
    if roll_ups is None:
        return None
    theirs, ours = roll_ups
    return absorb_all(
        replace(
            a,
            source=move_ch.in_database(a.source, theirs),
            target=move_ch.in_database(a.target, ours),
            records=a.target.database,
            alias=TELEMETRY,
            filters={},
            commit=None,
            after_copy=frozenset(),
        )
    )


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
    def reset(self) -> dict[str, str]:
        """The columns set to a constant on each row copied here (`RESET`)."""
        return {c: v for (t, c), v in RESET.items() if t == self.table.name}

    @property
    def rewritten(self) -> set[str]:
        """The columns that differ here from the source's, which the tallies leave out."""
        return self.resealed | self.relocated | set(self.reset)

    @property
    def org_set(self) -> str:
        """The orgs a unit's record says this pass copied it for, marked `UNSEALED` when
        the pass leaves its sealed values out."""
        unsealed = self.a.reseal is None and self.sealed is not None and bool(self.sealed.columns)
        return self.a.org_set + (UNSEALED if unsealed else "")

    def absorb(self, done: Mapping[str, Done], tr: TableReport) -> None:
        parts = move_ch.partitions(self.src, self.a.source.database, self.table.name)
        held = set(
            _org_partitions(
                self.src, self.a.source.database, self.table.name, self.a.orgs, self.extra
            )
        )
        if self.by_partition:
            units = {p: unit_parts(self.org_set, {p: parts[p]}) for p in held if p in parts}
        else:
            # Copied whole, over the partitions that hold the orgs' rows: the others change
            # with other orgs' writes alone.
            ours = {p: parts[p] for p in held if p in parts}
            units = {move_ch.WHOLE: unit_parts(self.org_set, ours)} if ours else {}
        # A unit copied before whose rows of the orgs the source no longer holds.
        gone = {p: "" for p in done if p not in units and done[p].rows}
        todo: dict[str, str] = {}
        diverged: list[str] = []
        left_out: set[str] = set()
        for pid, sets in {**units, **gone}.items():
            # A unit an earlier pass copied with its sealed values left out is copied again
            # by a pass with the source's root secret, whatever its tally (which leaves the
            # rewritten columns out), until the Postgres copy commits: the orgs are served
            # here from then on, so it keeps how it was copied, and the pass names its
            # table. One not copied again keeps how it was copied.
            unsealed = pid in done and _unsealed(done[pid].parts) and not _unsealed(sets)
            if unsealed and self.a.committed and sets:
                left_out.add(pid)
            resealing = unsealed and not self.a.committed
            bare = _sealed_as(sets, "")
            if pid in done and bare == _sealed_as(done[pid].parts, "") and not resealing:
                continue
            # A unit the source no longer holds rows of the orgs in tallies none; unread for
            # one no run recorded or one copied again.
            now: tuple[int, int] | None = (0, 0) if pid in gone else None
            if pid in done and sets and not resealing:
                # The orgs' rows read as recorded (`_kept`): the source's parts changed by a
                # merge, or by rows of other orgs (the org '' marks its own refreshable views
                # append each minute, stopped or not), so the copy here stands and only its
                # record moves on. A unit recorded for other orgs (an org the source took on
                # between passes of an absorb of every org it holds) is judged by its tally
                # over this run's orgs too: the org's rows may sit in parts copied before.
                now = self._kept(pid)
                if now == (done[pid].rows, done[pid].checksum):
                    marked = _sealed_as(sets, done[pid].parts)
                    record(self.dst, self.a, self.table.name, pid, marked, now)
                    continue
            if self.a.committed:
                verdict = self._after_commit(pid, sets, done, parts, now, held)
                if verdict == "diverged":
                    diverged.append(pid)
                elif verdict == "land":
                    todo[pid] = sets
                continue
            todo[pid] = sets
        if left_out:
            self.a.progress(
                f"  ! {self.a.key(self.table.name)}: an earlier pass copied "
                f"{', '.join(sorted(left_out)[:5])} without the source's root secret, leaving "
                "its sealed values out, and the Postgres copy has committed since, so no pass "
                "copies it again: set those credentials again here"
            )
        if diverged:
            raise Diverged(
                f"{self.a.key(self.table.name)}: the source's rows of these orgs in "
                f"{', '.join(sorted(diverged)[:5])} changed since the Postgres copy "
                "committed, from when they are served here, so neither side is "
                "overwritten: keep the source stopped from the last pass on"
            )
        if not todo:
            return
        staging = move_ch.create_staging(
            self.dst, self.a.target.database, self.table.name, self.a.run_id
        )
        try:
            for pid in sorted(todo):
                self.a.check_stop()
                rows, kept = self._copy(None if pid == move_ch.WHOLE else pid, staging)
                record(self.dst, self.a, self.table.name, pid, todo[pid], kept)
                tr.partitions += 1
                tr.rows += rows
        finally:
            self.dst.command(f"DROP TABLE IF EXISTS {self._q(staging)} SYNC")

    def _after_commit(
        self,
        pid: str,
        sets: str,
        done: Mapping[str, Done],
        parts: Mapping[str, move_ch.Partition],
        now: tuple[int, int] | None,
        held: set[str],
    ) -> Literal["land", "kept", "diverged"]:
        """What becomes of a unit whose source parts changed or that no run recorded, once
        the Postgres copy committed and the orgs are served here, so that no unit deletes a
        row of theirs here.

        It is reached once the orgs' rows no longer read as recorded (`now`, `_kept`). A recorded
        unit stands while the source took no write there since its copy: its rows changed
        by the engine's TTL alone, which raises no part's block number or mutation version
        (`wrote_since`), and it is recorded again as it reads now. One the source wrote to
        since, or recorded for other orgs, diverged. In a table a refreshable view appends
        to (`Absorb.appended`) the views raise the marks with their org '' rows each minute,
        stopped or not, so there a unit whose orgs' rows only fell in number, as a TTL
        deletes them, stands whatever its marks; one whose rows grew or changed in place
        took a fold of the orgs' rows, and diverged.
        A unit no run recorded lands when its table lands after the commit (`Absorb.late`):
        its rows join what this deployment wrote of the orgs since the commit (`_copy`).
        Any other diverged: the run that committed copied every content unit before it, so
        the source wrote this one since."""
        if pid in done:
            was = done[pid].parts
            orgs = was.split("/", 1)[0].removesuffix(UNSEALED)
            if orgs != self.a.org_set:
                return "diverged"
            # The views append their org '' marks, stopped or not: fewer rows of the orgs
            # is a TTL's work, whatever the marks say.
            expired = (
                self.table.name in self.a.appended and now is not None and now[0] < done[pid].rows
            )
            if not expired and wrote_since(was, parts, pid, held):
                return "diverged"
            kept = now if now is not None else (done[pid].rows, done[pid].checksum)
            record(self.dst, self.a, self.table.name, pid, _sealed_as(sets, was), kept)
            return "kept"
        return "land" if self.table.name in self.a.late else "diverged"

    def _tally(self, pid: str | None, *, final: bool = False) -> tuple[int, int]:
        """The orgs' rows of a source unit by count and hash, as stored or (`final`) as a
        read with FINAL sees them."""
        return org_tally(
            self.src,
            self.a.source.database,
            self.table,
            self.a.orgs,
            None if pid in (None, move_ch.WHOLE) else pid,
            skip=self.rewritten,
            extra=self.extra,
            final=final,
        )

    def _kept(self, pid: str | None) -> tuple[int, int]:
        """The orgs' rows of a source unit as its record keeps them: read with FINAL where
        the engine's merges collapse rows, so a merge on the source leaves the record true."""
        return self._tally(pid, final=self.table.collapsing)

    def _q(self, name: str) -> str:
        return f"{move_ch.quoted(self.a.target.database)}.{move_ch.quoted(name)}"

    def _copy(self, pid: str | None, staging: str) -> tuple[int, tuple[int, int]]:
        """Land the source's rows of the orgs of one unit here; how many, and their tally as
        the record keeps it (`_kept`). Until the orgs are served here, they replace what an
        earlier pass attached of them. Once the Postgres copy committed they join what this
        deployment wrote of the orgs since: a staged partition is attached unless it is here
        already (`_landed`), as when a run stopped between its attach and its record."""
        if not self.a.committed:
            self._drop_ours(pid)
        rows, kept = self._stage_checked(pid, staging)
        for part in _staged_partitions(self.dst, self.a.target.database, staging):
            if self.a.committed and self._landed(staging, part):
                continue
            self.dst.command(
                f"ALTER TABLE {self._q(self.table.name)} ATTACH PARTITION ID {{p:String}} "
                f"FROM {self._q(staging)}",
                parameters={"p": part},
            )
        if self.relocated:
            assert self.a.relocation is not None
            self.a.relocation.landed()
        return rows, kept

    def _drop_ours(self, pid: str | None) -> None:
        """Delete the orgs' rows an earlier pass attached to this unit: the orgs were not
        here before the absorb's first pass, so every such row is the absorb's own copy."""
        n, _ = org_tally(self.dst, self.a.target.database, self.table, self.a.orgs, pid)
        if n:
            _delete_orgs(self.dst, self.a.target.database, self.table.name, self.a.orgs, pid)

    def _source_parts(self, pid: str | None) -> str | None:
        """The part set of a source unit: one partition's, or for a unit copied whole
        (None) that of every partition holding the orgs' rows."""
        parts = move_ch.partitions(self.src, self.a.source.database, self.table.name)
        if pid is None:
            ours = _org_partitions(
                self.src, self.a.source.database, self.table.name, self.a.orgs, self.extra
            )
            return move_ch.part_sets({p: v for p, v in parts.items() if p in ours}).parts
        held = parts.get(pid)
        return held.parts if held else None

    def _stage_checked(self, pid: str | None, staging: str) -> tuple[int, tuple[int, int]]:
        """Write the orgs' rows of one source unit to staging and check them there against
        the source; how many, and their tally as the record keeps it (`_kept`). The source's
        part set is read before the read and after the check: unchanged, the stream and
        both tallies saw the same rows, so the record counts no row the copy missed. The copy is
        checked in staging, not here: this deployment's own refreshable views append to
        their tables on their schedule, and once the orgs are served here its rows of them
        are not the source's alone. The attach then moves the checked parts as they are."""
        what = f"{self.a.key(self.table.name)} partition {pid or move_ch.WHOLE}"
        for _attempt in range(move_ch._READ_TRIES):
            before = self._source_parts(pid)
            self.dst.command(f"TRUNCATE TABLE {self._q(staging)}")
            written = self._stage(pid, staging)
            ours = self._tally(pid)
            kept = self._kept(pid) if self.table.collapsing else ours
            problem = self._staged_differs(pid, staging, ours, kept, written)
            if self._source_parts(pid) == before:
                break
        else:
            raise RuntimeError(
                f"{what} kept changing while it was read ({move_ch._READ_TRIES} tries): "
                "stop every process of the source"
            )
        if problem:
            raise RuntimeError(f"{what}: {problem}: stop every process of the source")
        return ours[0], kept

    def _staged_differs(
        self,
        pid: str | None,
        staging: str,
        ours: tuple[int, int],
        kept: tuple[int, int],
        written: int,
    ) -> str | None:
        """What keeps a staged unit from matching the source's rows of the orgs (`ours` as
        stored, `kept` as the record keeps them); None when it matches."""
        if written != ours[0]:
            return f"wrote {written} rows, the source reads {ours[0]}"
        db, staged = self.a.target.database, replace(self.table, name=staging)
        theirs = org_tally(self.dst, db, staged, self.a.orgs, None, skip=self.rewritten)
        held = (
            f"the copy holds {theirs[0]} of the orgs' rows (hash {theirs[1]}), "
            f"the source {ours[0]} (hash {ours[1]})"
        )
        if not self.table.collapsing:
            return None if theirs == ours else held
        # The same rows can read otherwise, as a move's copy can (`move_ch._check_staged`),
        # and a staging copy that merged on arrival holds fewer: what a read with FINAL sees
        # must agree, rows and hash, which no order of the merges changes (`row_hash`).
        read = org_tally(self.dst, db, staged, self.a.orgs, None, skip=self.rewritten, final=True)
        if read == kept:
            return None
        why = f"the copy reads {read[0]} of the orgs' rows with FINAL (hash {read[1]}), "
        why += f"the source {kept[0]} (hash {kept[1]})"
        return why if theirs == ours else f"{held}; {why}"

    def _landed(self, staging: str, part: str) -> bool:
        """Whether a staged partition is here already, as when a run stopped between its
        attach and its record: an attach lands a partition whole. Where the engine's merges
        collapse rows, a merge here drops a row a newer one of its key supersedes, among
        the copy's versions or over what this deployment wrote since, and sums counts, so
        the partition is here once each of its keys is. A key this deployment wrote of the
        orgs since the commit holds the newer row already, and it writes no change count
        (`acl_versions`) under the Postgres authority, the only one with a commit.
        Elsewhere each row stays, matched by its hash over the columns the copy does not
        rewrite."""
        if self.table.collapsing:
            h: str | None = f"({self._sorting_key()})"
        else:
            h = move_ch.row_hash(
                tuple(c for c in self.table.stored if c.name not in self.rewritten)
            )
        if h is None:
            return False
        missing = self.dst.query(
            f"SELECT count() FROM {self._q(staging)} WHERE _partition_id = {{p:String}} "
            f"AND {h} NOT IN (SELECT {h} FROM {self._q(self.table.name)} "
            "WHERE org IN {orgs:Array(String)} AND _partition_id = {p:String})",
            parameters={"p": part, "orgs": list(self.a.orgs)},
            settings=dict(move_ch.READ_SETTINGS),
        ).result_rows[0][0]
        return not int(missing)

    def _sorting_key(self) -> str:
        """The key this table's engine collapses rows by."""
        return str(
            self.dst.query(
                "SELECT sorting_key FROM system.tables WHERE database = {db:String} "
                "AND name = {t:String}",
                parameters={"db": self.a.target.database, "t": self.table.name},
            ).result_rows[0][0]
        )

    def _stage(self, pid: str | None, staging: str) -> int:
        """The orgs' rows of one source unit, written to staging, and how many: sealed
        values sealed again under this deployment's root, cleared ones emptied, reset ones
        set (`RESET`), and each original the source keeps as an object copied into this
        deployment's bucket first, its row naming the copy."""
        cols = [c.name for c in self.table.stored]
        where, params = _where(self.a.orgs, pid, self.extra)
        source = f"{move_ch.quoted(self.a.source.database)}.{move_ch.quoted(self.table.name)}"
        reset = self.reset
        exprs = [
            f"{absorb_objects.CH_TARGET} AS {move_ch.quoted(c)}"
            if c in self.relocated
            else f"{reset[c]} AS {move_ch.quoted(c)}"
            if c in reset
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
        db = self.a.source.database
        parts = move_ch.ordered_parts(self.src, db, self.table, pid)
        if not self.resealed:
            return move_ch.copy_rows(
                self.src, self.dst, self._q(staging), cols, select, params, parts
            )
        written = 0
        for sql, args, settings in move_ch.part_reads(select, params, parts):
            rows = [
                list(r)
                for r in self.src.query(sql, parameters=args, settings=dict(settings)).result_rows
            ]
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
            written += len(rows)
        return written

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


def _unsealed(recorded_parts: str) -> bool:
    """Whether a unit's record says its pass left its sealed values out (`UNSEALED`)."""
    return recorded_parts.split("/", 1)[0].endswith(UNSEALED)


def _sealed_as(sets: str, was: str) -> str:
    """`sets`, a unit's record, marked as `was` is: a unit not copied again keeps the mark
    of the pass that copied it."""
    if not sets:
        return sets
    orgs, rest = sets.split("/", 1)
    return orgs.removesuffix(UNSEALED) + (UNSEALED if _unsealed(was) else "") + "/" + rest


def unit_parts(org_set: str, parts: Mapping[str, move_ch.Partition]) -> str:
    """What a unit's record keeps of its source parts: the orgs it was copied for, the
    hash of the part sets, and each partition's write mark (`Partition.mark`)."""
    marks = ",".join(f"{pid}:{p.mark}" for pid, p in sorted(parts.items()))
    return f"{org_set}/{move_ch.part_sets(parts).parts}/{marks}"


def wrote_since(
    recorded_parts: str,
    parts: Mapping[str, move_ch.Partition],
    pid: str,
    held: Collection[str] = (),
) -> bool:
    """Whether the source wrote to a unit since its record (`unit_parts`): a partition of
    it now holds a part numbered above the record's mark, or one the record lacks. A unit
    copied whole spans the partitions its record names and those holding the orgs' rows
    now (`held`); a partition of neither holds only other orgs' rows."""
    marks = recorded_parts.split("/")[2] if recorded_parts.count("/") == 2 else ""
    was = {k: int(v) for k, v in (m.rsplit(":", 1) for m in marks.split(",") if m)}
    span = was.keys() | set(held) if pid == move_ch.WHOLE else {pid}
    return any(parts[k].mark > was.get(k, -1) for k in span if k in parts)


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


def begun_absorbs(client: Any, database: str, prefix: str) -> dict[str, list[str]]:
    """The absorbs here whose record key starts with `prefix`, each with the orgs its
    passes copied rows of (`ORGS_RECORD`), which its first pass writes before a copy."""
    rows = client.query(
        f"SELECT move_id, source_parts FROM {move_ch.quoted(database)}.{move_ch.PARTITIONS_TABLE} "
        "FINAL WHERE startsWith(move_id, {p:String}) AND table_name = {t:String} "
        "AND partition_id = {i:String}",
        parameters={"p": prefix, "t": ORGS_RECORD[0], "i": ORGS_RECORD[1]},
    ).result_rows
    return {str(m): [str(o) for o in json.loads(s)] for m, s in rows}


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
        f"{a.records or a.target.database}.{move_ch.PARTITIONS_TABLE}",
        [[a.absorb_id, a.key(table), pid, source_parts, tally[0], tally[1], datetime.now(UTC)]],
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
