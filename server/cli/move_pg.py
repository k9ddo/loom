"""`loom deployment move`'s Postgres copy: every table of schema `loom` of a deployment under
the Postgres memory authority into the target Postgres (docs/architecture/deployment-moves.md).

Both databases run this build's schema: the move migrates the source first and prepares the
target with this build's migrations, so every copied table has the same columns on both
sides (`check_columns` refuses otherwise). The source is stopped, so nothing changes under
the copy. The target's copied tables are emptied in one `TRUNCATE`, then each table is
copied whole with `COPY`, the tables a foreign key references before the tables that
reference them, each in a transaction of its own with its user triggers off: a copied row
already carries what a trigger derived at the source, and a trigger that counts rows into
another table would count them twice. A partitioned table's partitions that the target lacks
are created first, with the source's bounds. Each sequence then takes the source's value,
and each table is checked by its row count and a sum of row hashes on both sides.

A run that stops copies everything again: Postgres holds the live state, ClickHouse the
bulk, so a whole pass is short. The copy moves rows between two databases, so it opens
asyncpg connections of its own rather than the process's pool (`server/core/pg.py`), which
binds the deployment's Postgres."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from typing import Any

from server.cli.move_ch import MoveRefused

SCHEMA = "loom"
# Tables a move does not copy, each with why.
NOT_COPIED: Mapping[str, str] = {
    "pg_migrations": "the target's own migrations write its ledger",
    "leases": "held by the source's processes, which never serve the target",
    "cell_heartbeats": "the live heartbeats of the source's processes",
    "instances": "the live heartbeats of the source's processes",
}
# A cell's placement (docs/architecture/cells.md): a deployment that is not a cell holds no
# row in any, and a move refuses one that does (`refuse_cell`); `cell_first` refuses a
# TRUNCATE.
CELL_TABLES = ("cell_first", "cell_self", "cell_probe", "cell_readers", "tenancy", "tenancy_mode")
# Every session of the copy: no bound on a statement, and the text forms the row hashes
# read fixed, so both sides render a row alike.
_SESSION = {
    "statement_timeout": "0",
    "idle_in_transaction_session_timeout": "0",
    "lock_timeout": "0",
    "TimeZone": "UTC",
    "DateStyle": "ISO, MDY",
    "IntervalStyle": "postgres",
    "extra_float_digits": "1",
    "bytea_output": "hex",
}
_QUEUED_CHUNKS = 16


@dataclass(frozen=True)
class PgTable:
    name: str
    partitioned: bool
    columns: tuple[str, ...]  # stored columns, generated ones left out
    triggers: bool  # holds user triggers


@dataclass
class PgReport:
    tables: dict[str, int] = field(default_factory=dict)  # table -> rows
    bytes: int = 0
    seconds: float = 0.0
    sequences: int = 0
    partitions_created: int = 0

    @property
    def rows(self) -> int:
        return sum(self.tables.values())


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _qualified(name: str) -> str:
    return f"{_ident(SCHEMA)}.{_ident(name)}"


async def connect(dsn: str, *, password: str | None = None) -> Any:
    """A connection of the copy's own; `password` for a DSN that names none."""
    import asyncpg

    return await asyncpg.connect(
        dsn, password=password, server_settings=dict(_SESSION), command_timeout=None
    )


@contextlib.asynccontextmanager
async def connected_pair(
    first: str, second: str, *, password: str | None = None
) -> AsyncIterator[tuple[Any, Any]]:
    """Two connections of the copy's own (`password` for the first), each closed whatever
    fails: the second's connect, the work, or either close."""
    async with contextlib.AsyncExitStack() as stack:
        a = await connect(first, password=password)
        stack.push_async_callback(a.close)
        b = await connect(second)
        stack.push_async_callback(b.close)
        yield a, b


async def inventory(conn: Any) -> dict[str, PgTable]:
    """Schema `loom`'s tables, partitions left out (their parent is copied)."""
    rows = await conn.fetch(
        """
        SELECT c.relname AS name, c.relkind = 'p' AS partitioned,
               array(SELECT a.attname::text FROM pg_attribute a
                     WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                       AND a.attgenerated = '' ORDER BY a.attnum) AS columns,
               EXISTS (SELECT 1 FROM pg_trigger t
                       WHERE t.tgrelid = c.oid AND NOT t.tgisinternal) AS triggers
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND NOT c.relispartition
        """,
        SCHEMA,
    )
    return {
        r["name"]: PgTable(r["name"], r["partitioned"], tuple(r["columns"]), r["triggers"])
        for r in rows
    }


def copied(tables: Mapping[str, PgTable]) -> list[PgTable]:
    return [
        t
        for name, t in sorted(tables.items())
        if name not in NOT_COPIED and name not in CELL_TABLES
    ]


def check_columns(source: Mapping[str, PgTable], target: Mapping[str, PgTable]) -> list[str]:
    """What keeps the copy from writing every source column to the target, one line each."""
    problems = []
    for t in copied(source):
        other = target.get(t.name)
        if other is None:
            problems.append(f"{t.name}: not on the target (migrate it to this build)")
        elif set(t.columns) != set(other.columns):
            missing = sorted(set(t.columns) - set(other.columns))
            extra = sorted(set(other.columns) - set(t.columns))
            problems.append(
                f"{t.name}: columns differ (source only {missing}, target only {extra})"
            )
    return problems


async def references(conn: Any) -> dict[str, set[str]]:
    """Each table and the tables its foreign keys reference, partitions folded into their
    top-level table."""
    rows = await conn.fetch(
        """
        WITH RECURSIVE top(oid, root) AS (
            SELECT c.oid, c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND NOT c.relispartition
            UNION ALL
            SELECT i.inhrelid, top.root FROM pg_inherits i JOIN top ON i.inhparent = top.oid
        )
        SELECT DISTINCT (SELECT relname FROM pg_class WHERE oid = a.root) AS child,
                        (SELECT relname FROM pg_class WHERE oid = b.root) AS parent
        FROM pg_constraint k
        JOIN top a ON a.oid = k.conrelid
        JOIN top b ON b.oid = k.confrelid
        WHERE k.contype = 'f'
        """,
        SCHEMA,
    )
    refs: dict[str, set[str]] = {}
    for r in rows:
        if r["child"] != r["parent"]:
            refs.setdefault(r["child"], set()).add(r["parent"])
    return refs


def levels(tables: list[str], refs: Mapping[str, set[str]]) -> list[list[str]]:
    """`tables` in rounds: a table's referenced tables are all in earlier rounds. Pure."""
    left = set(tables)
    done: set[str] = set()
    out = []
    while left:
        ready = sorted(t for t in left if not (refs.get(t, set()) & left) - done)
        if not ready:
            raise MoveRefused(f"the foreign keys among {sorted(left)} form a cycle")
        out.append(ready)
        done.update(ready)
        left -= set(ready)
    return out


async def _partitions(conn: Any, parent: str) -> dict[str, str]:
    """A partitioned table's partitions: bound expression -> partition name."""
    rows = await conn.fetch(
        """
        SELECT c.relname AS name, pg_get_expr(c.relpartbound, c.oid) AS bound
        FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent = (SELECT p.oid FROM pg_class p JOIN pg_namespace n
                             ON n.oid = p.relnamespace WHERE n.nspname = $1 AND p.relname = $2)
        """,
        SCHEMA,
        parent,
    )
    return {r["bound"]: r["name"] for r in rows}


async def _add_partitions(src: Any, dst: Any, table: str) -> int:
    held = await _partitions(dst, table)
    added = 0
    for bound, name in sorted((await _partitions(src, table)).items()):
        if bound in held:
            continue
        await dst.execute(
            f"CREATE TABLE {_qualified(name)} PARTITION OF {_qualified(table)} {bound}"
        )
        added += 1
    return added


async def tally(conn: Any, table: str, columns: tuple[str, ...]) -> tuple[int, int]:
    """(rows, sum of the rows' hashes) over `columns`, in this module's session forms."""
    cols = ", ".join(_ident(c) for c in columns)
    row = await conn.fetchrow(
        f"SELECT count(*) AS n, "
        f"coalesce(sum(hashtextextended(ROW({cols})::text, 0)::numeric), 0) AS h "
        f"FROM {_qualified(table)}"
    )
    return int(row["n"]), int(row["h"])


class _Pipe:
    """Bytes from the source's `COPY ... TO` to the target's `COPY ... FROM`, a bounded queue
    between them; a failed read ends the write with its error, never with a short table."""

    _END = object()

    def __init__(self) -> None:
        self.queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=_QUEUED_CHUNKS)
        self.bytes = 0

    async def put(self, chunk: bytes) -> None:
        self.bytes += len(chunk)
        await self.queue.put(bytes(chunk))

    async def read_from(self, src: Any, query: str, fmt: str, *args: Any) -> None:
        try:
            await src.copy_from_query(query, *args, output=self.put, format=fmt)
        except BaseException as e:
            await self.queue.put(e)
            raise
        await self.queue.put(self._END)

    async def chunks(self) -> AsyncIterator[bytes]:
        while True:
            item = await self.queue.get()
            if item is self._END:
                return
            if isinstance(item, BaseException):
                raise MoveRefused(f"the source read failed: {item}")
            yield item


async def _copy_table(src_dsn: str, dst_dsn: str, table: PgTable, fmt: str) -> tuple[int, int]:
    async with connected_pair(src_dsn, dst_dsn) as (src, dst):
        pipe = _Pipe()
        cols = ", ".join(_ident(c) for c in table.columns)
        query = f"SELECT {cols} FROM {_qualified(table.name)}"
        async with dst.transaction():
            if table.triggers:
                await dst.execute(f"ALTER TABLE {_qualified(table.name)} DISABLE TRIGGER USER")
            reader = asyncio.create_task(pipe.read_from(src, query, fmt))
            try:
                status = await dst.copy_to_table(
                    table.name,
                    schema_name=SCHEMA,
                    columns=list(table.columns),
                    source=pipe.chunks(),
                    format=fmt,
                )
            finally:
                if not reader.done():
                    reader.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await reader
            if table.triggers:
                await dst.execute(f"ALTER TABLE {_qualified(table.name)} ENABLE TRIGGER USER")
        return int(str(status).rsplit(" ", 1)[-1] or 0), pipe.bytes


async def _sequences(src: Any, dst: Any) -> int:
    rows = await src.fetch(
        "SELECT sequencename AS name, last_value, start_value FROM pg_sequences "
        "WHERE schemaname = $1",
        SCHEMA,
    )
    for r in rows:
        seq = _qualified(r["name"])
        if r["last_value"] is None:  # never drawn from at the source
            await dst.execute("SELECT setval($1::regclass, $2, false)", seq, r["start_value"])
        else:
            await dst.execute("SELECT setval($1::regclass, $2, true)", seq, r["last_value"])
    return len(rows)


async def copy_all_async(
    source_dsn: str, target_dsn: str, *, parallel: int = 4, hashed: bool = True
) -> PgReport:
    began = time.monotonic()
    report = PgReport()
    async with connected_pair(source_dsn, target_dsn) as (src, dst):
        source, target = await inventory(src), await inventory(dst)
        placed = [
            t for t in CELL_TABLES if t in source and await _check(src, source[t], False) != (0, 0)
        ]
        if placed:
            raise MoveRefused(
                f"the source Postgres belongs to a cell ({', '.join(placed)} hold rows): a "
                "cell moves with `loom cell`"
            )
        problems = check_columns(source, target)
        if problems:
            raise MoveRefused("the Postgres schemas differ: " + "; ".join(problems[:5]))
        tables = copied(source)
        by_name = {t.name: t for t in tables}
        rounds = levels(list(by_name), await references(src))
        # COPY's binary form is exact and fast between servers of one major version; the
        # text form reads on any.
        same_major = src.get_server_version().major == dst.get_server_version().major
        fmt = "binary" if same_major else "text"
        for t in tables:
            if t.partitioned:
                report.partitions_created += await _add_partitions(src, dst, t.name)
        await dst.execute("TRUNCATE " + ", ".join(_qualified(t.name) for t in tables))
        gate = asyncio.Semaphore(max(1, parallel))

        async def one(t: PgTable) -> None:
            async with gate:
                rows, size = await _copy_table(source_dsn, target_dsn, t, fmt)
                report.tables[t.name] = rows
                report.bytes += size

        for names in rounds:
            await asyncio.gather(*(one(by_name[n]) for n in names))
        report.sequences = await _sequences(src, dst)
        mismatched = []
        for t in tables:
            want, got = await _check(src, t, hashed), await _check(dst, t, hashed)
            if want != got:
                mismatched.append(f"{t.name} (source {want[0]} rows, target {got[0]})")
        if mismatched:
            raise MoveRefused(
                "the Postgres copy does not match its source: " + ", ".join(mismatched)
            )
    report.seconds = time.monotonic() - began
    return report


async def _check(conn: Any, table: PgTable, hashed: bool) -> tuple[int, int]:
    if hashed and table.columns:
        return await tally(conn, table.name, table.columns)
    return int(await conn.fetchval(f"SELECT count(*) FROM {_qualified(table.name)}")), 0


async def live_processes(conn: Any, window_s: float) -> list[tuple[str, str, str]]:
    """(host, label, build) of each process whose heartbeat row in this Postgres beat in
    the last `window_s`: under the Postgres authority a process beats here
    (`server.core.pg_instances`), not in its ClickHouse."""
    rows = await conn.fetch(
        "SELECT host, label, build_commit FROM loom.instances WHERE NOT stopped "
        "AND heartbeat_at > clock_timestamp() - make_interval(secs => $1) ORDER BY host, label",
        float(window_s),
    )
    return [(str(r["host"]), str(r["label"]), str(r["build_commit"])) for r in rows]


async def last_beat_ms(conn: Any) -> int:
    """When a process last beat in this Postgres, in Unix milliseconds; 0 for none."""
    ms = await conn.fetchval(
        "SELECT floor(extract(epoch FROM max(heartbeat_at)) * 1000)::bigint FROM loom.instances"
    )
    return int(ms or 0)


async def held_rows(dsn: str, tables: tuple[str, ...]) -> dict[str, int]:
    """Rows a Postgres holds in `tables` of schema `loom`; empty when it has no such schema."""
    conn = await connect(dsn)
    try:
        present = {
            r["relname"]
            for r in await conn.fetch(
                "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = $1 AND c.relname = ANY($2::text[])",
                SCHEMA,
                list(tables),
            )
        }
        out = {}
        for t in sorted(present):
            n = int(await conn.fetchval(f"SELECT count(*) FROM {_qualified(t)}"))
            if n:
                out[t] = n
        return out
    finally:
        await conn.close()


async def prepare_async(dsn: str) -> list[str]:
    """This build's Postgres migrations on the target, on a session of its own: the
    deployment check of `loom migrate` would refuse a database that records no authority
    yet, and the copy brings the source's record."""
    from server.core.schema import pg_migrate

    @contextlib.asynccontextmanager
    async def session() -> AsyncIterator[Any]:
        conn = await connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()

    return await pg_migrate.migrate(connect=session)


def prepare(dsn: str) -> list[str]:
    return asyncio.run(prepare_async(dsn))


async def next_epoch_async(dsn: str, ch_epoch: int) -> tuple[str, int]:
    """(deployment id, the epoch above both the copied record's and `ch_epoch`). A move
    writes it to ClickHouse's record first, then Postgres's (`set_epoch`): a process whose
    Postgres DSN still names the source then finds another epoch than ClickHouse records,
    and refuses to start (`pg.same_deployment`)."""
    conn = await connect(dsn)
    try:
        row = await conn.fetchrow("SELECT epoch, deployment_id FROM loom.authority")
        if row is None:
            raise MoveRefused("the copied Postgres records no authority")
        return str(row["deployment_id"]), max(int(row["epoch"]), ch_epoch) + 1
    finally:
        await conn.close()


async def set_epoch_async(dsn: str, epoch: int) -> None:
    conn = await connect(dsn)
    try:
        await conn.execute("UPDATE loom.authority SET epoch = $1, recorded_at = now()", epoch)
    finally:
        await conn.close()


def copy_all(
    source_dsn: str, target_dsn: str, *, parallel: int = 4, hashed: bool = True
) -> PgReport:
    return asyncio.run(copy_all_async(source_dsn, target_dsn, parallel=parallel, hashed=hashed))
