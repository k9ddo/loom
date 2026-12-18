"""`loom deployment move`'s ClickHouse copy: every Loom table of the source ClickHouse (a
Loom Lite directory or a server) into the target's, one partition at a time
(docs/architecture/deployment-moves.md).

Both stores run this build's schema: the source is migrated first and the target is
prepared by this build's migrations, so every copied table has the same stored columns on
both sides (`check_columns` refuses otherwise). A partition is read from the source in
ClickHouse's Native format and written as it arrives into a staging copy of the target's
table, which then replaces the target's partition (`REPLACE PARTITION`): no materialized
view fires on the target, so a row lands once, in its own table, and a partition copied
twice is replaced, not doubled. Each partition is verified by its row count and a sum of
row hashes on both sides, and recorded with the source's part set
(`loom.move_partitions`), so a later run copies again only the partitions whose parts
changed: a run that stopped resumes, and a pass made while the source still serves
leaves the cutover only what changed since.

The copy moves bytes between two servers, so it holds two clickhouse-connect clients of
its own rather than the process's one client (`server/core/ch.py`), which binds the
deployment's server: `connect` opens each, its statements naming the endpoint's database
where they name the `loom` alias (`NamedClient`). Native bytes are never decoded here, so
no datetime is read in the host's zone."""

from __future__ import annotations

import hashlib
import re
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import cache, partial
from typing import Any

from server.core.ch_names import NamedClient
from server.core.schema.staging_tables import codec_settings, staging_ddl
from server.core.schema.table_rebuild import PRE_SUFFIX, TWIN_SUFFIX

# Tables a move does not copy, each with why. Every other MergeTree-family table is
# copied whole, and every other KeeperMap table key by key
# (`tests/unit/test_deployment_move.py` classifies every table the schema creates).
NOT_COPIED: Mapping[str, str] = {
    "_migrations": "the target's own migrations write its ledger",
    "_migration_lock": "the migration runner's live lock",
    "_provider_participants": "the processes of the source, which never serve the target",
    "instances": "the live heartbeats of the source's processes",
    "cell_heartbeats": "the live heartbeats of the source's processes",
    "analysis_secrets": "the target's own analyst user key, which `loom ch-setup` and the "
    "target's first boot write for that ClickHouse's user and row policies",
    "analysis_canary": "the probe row signed with the target's own analyst key",
    "move_partitions": "this move's own record of what it copied",
    "deployment_moves": "each store's own record of the moves it took part in",
}
# The partitions a move copied and verified, on the target.
PARTITIONS_TABLE = "move_partitions"
# Tables a restore or a move creates for itself, and the engine's own (".inner",
# ".tmp.inner_id" of a refreshable view).
_OWN_PREFIXES = ("_restore_", "_move_", ".")
# What the operator rebuild tools keep beside a table `<t>` (`server.core.schema.table_rebuild`):
# the old table after their swap, kept for `--rollback`, and the twin a run fills.
ROLLBACK, TWIN = "rollback", "twin"

# The ClickHouse engines whose rows collapse at a merge: a staging copy that merged
# before its attach holds fewer rows than were written, and is checked by its FINAL
# count instead.
_COLLAPSING = re.compile(r"(Replacing|Collapsing|Aggregating|Summing|Coalescing|Graphite)")

# The target's insert: every row as written (no merge on insert, no block deduplication,
# which a replicated or shared engine would apply to a partition copied twice), the
# materialized columns as the source stored them, and no queue.
INSERT_SETTINGS: Mapping[str, Any] = {
    "async_insert": 0,
    "optimize_on_insert": 0,
    "insert_deduplicate": 0,
    "insert_allow_materialized_columns": 1,
    "max_partitions_per_insert_block": 0,
}
# A source read runs as long as its partition needs.
READ_SETTINGS: Mapping[str, Any] = {"max_execution_time": 0}
_CHUNK = 1 << 20
# A partition whose source parts changed while it was read is read again, this many times.
_READ_TRIES = 5


class MoveRefused(Exception):
    """A precondition of the move does not hold; nothing more is written."""


# ---- endpoints ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Endpoint:
    """A ClickHouse the move reads or writes: how to open its driver and how to name it
    in its output, which never carries a password. `connect` opens a client on it."""

    describe: str
    database: str
    driver: Callable[[], Any]
    kind: str  # "chdb" or "server"


def connect(endpoint: Endpoint) -> Any:
    """A client on `endpoint`, a deployment's store this process's settings may not name:
    a statement that names the `loom` alias names the endpoint's database."""
    return NamedClient(endpoint.driver(), schema=endpoint.database)


def lite_endpoint(path: str, database: str = "loom") -> Endpoint:
    """The engine of a Loom Lite directory. Opening it takes the directory's lock, so a
    running Lite refuses the move (`server.core.chdb`)."""
    from server.core import chdb

    def driver() -> Any:
        return chdb.sync_client(database=database)

    return Endpoint(f"Loom Lite at {path}", database, driver, "chdb")


@dataclass(frozen=True)
class ServerAddress:
    host: str
    port: int
    user: str
    password: str
    secure: bool
    database: str

    def describe(self) -> str:
        scheme = "https" if self.secure else "http"
        return f"ClickHouse {scheme}://{self.user}@{self.host}:{self.port}/{self.database}"


def parse_clickhouse_url(url: str, password: str = "") -> ServerAddress:
    """`https://user[:password]@host[:port][/database]`: TLS for https, none for http; the
    password from the URL, else `password`. The port defaults to 8443 over TLS (ClickHouse
    Cloud) and 8123 without, the user to `default` and the database to `loom`."""
    parsed = urllib.parse.urlsplit(url if "://" in url else f"https://{url}")
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise MoveRefused(
            f"a ClickHouse URL reads https://user@host:8443[/database]: {_redacted(url)}"
        )
    secure = parsed.scheme == "https"
    port = parsed.port or (8443 if secure else 8123)
    return ServerAddress(
        host=parsed.hostname,
        port=port,
        user=urllib.parse.unquote(parsed.username or "default"),
        password=urllib.parse.unquote(parsed.password or "") or password,
        secure=secure,
        database=(parsed.path or "/").strip("/") or "loom",
    )


def _redacted(url: str) -> str:
    return re.sub(r"//([^:/@]+):[^@]*@", r"//\1:***@", url)


def server_endpoint(address: ServerAddress) -> Endpoint:
    def driver() -> Any:
        import clickhouse_connect

        return clickhouse_connect.get_client(
            host=address.host,
            port=address.port,
            username=address.user,
            password=address.password,
            secure=address.secure,
            database=address.database,
            compress=True,
            connect_timeout=30,
            send_receive_timeout=3600,
            settings={"session_timezone": "UTC"},
        )

    return Endpoint(address.describe(), address.database, driver, "server")


# ---- inventory ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    kind: str  # system.columns.default_kind: '', DEFAULT, MATERIALIZED, ALIAS, EPHEMERAL


@dataclass(frozen=True)
class Table:
    name: str
    engine: str
    columns: tuple[Column, ...]
    partition_key: str = ""

    @property
    def stored(self) -> tuple[Column, ...]:
        """The columns a row stores: an ALIAS or EPHEMERAL column holds nothing to copy."""
        return tuple(c for c in self.columns if c.kind not in ("ALIAS", "EPHEMERAL"))

    @property
    def keyed(self) -> bool:
        return self.engine.startswith("KeeperMap")

    @property
    def collapsing(self) -> bool:
        return bool(_COLLAPSING.search(self.engine))


def _listed(client: Any, database: str) -> dict[str, tuple[str, str]]:
    """{table: (engine, partition key)} of `database`, views and the engine's own tables
    left out."""
    return {
        str(name): (str(engine), str(key))
        for name, engine, key in client.query(
            "SELECT name, engine, partition_key FROM system.tables WHERE database = {db:String} "
            "AND (engine LIKE '%MergeTree' OR engine LIKE 'KeeperMap%')",
            parameters={"db": database},
        ).result_rows
        if not str(name).startswith(_OWN_PREFIXES)
    }


def _beside(name: str, names: Iterable[str]) -> str | None:
    """`ROLLBACK` or `TWIN` for a rebuild tool's copy of a table `names` holds, else None."""
    for suffix, kind in ((PRE_SUFFIX, ROLLBACK), (TWIN_SUFFIX, TWIN)):
        if name.endswith(suffix) and name[: -len(suffix)] in names:
            return kind
    return None


def rebuild_copies(client: Any, database: str) -> dict[str, str]:
    """{table: `ROLLBACK` | `TWIN`}: the copies the operator rebuild tools keep beside a
    table. Neither is part of the schema, and neither moves: a rollback copy stays on
    the source, and a twin means a rebuild runs there or stopped part way."""
    names = set(_listed(client, database))
    return {n: kind for n in sorted(names) if (kind := _beside(n, names))}


def refuse_rebuilding(client: Any, database: str) -> None:
    """Refuse a source a table rebuild runs on, or stopped part way on."""
    twins = [n for n, kind in rebuild_copies(client, database).items() if kind == TWIN]
    if twins:
        raise MoveRefused(
            "a table rebuild runs on the source, or stopped part way ("
            + ", ".join(f"loom.{n}" for n in twins)
            + "): finish or clear it with the tool that made it (scripts.ops.table_rebuild "
            "or scripts.ops.vector_codec_rebuild; its --dry-run names the step), then run "
            "again"
        )


def inventory(client: Any, database: str) -> dict[str, Table]:
    """Every table of `database` with its engine and columns, views, the engine's own
    tables and the rebuild tools' copies (`rebuild_copies`) left out."""
    listed = _listed(client, database)
    tables = {n: v for n, v in listed.items() if _beside(n, listed) is None}
    columns: dict[str, list[Column]] = {name: [] for name in tables}
    for table, name, typ, kind in client.query(
        "SELECT table, name, type, default_kind FROM system.columns "
        "WHERE database = {db:String} ORDER BY table, position",
        parameters={"db": database},
    ).result_rows:
        if str(table) in columns:
            columns[str(table)].append(Column(str(name), str(typ), str(kind)))
    return {
        name: Table(name, tables[name][0], tuple(columns[name]), tables[name][1])
        for name in sorted(tables)
    }


def copied(tables: Mapping[str, Table]) -> list[Table]:
    return [t for name, t in tables.items() if name not in NOT_COPIED]


def check_columns(source: Mapping[str, Table], target: Mapping[str, Table]) -> list[str]:
    """What keeps a table from copying: missing on the target, or stored columns that
    differ. Both stores run this build's migrations, so each names a store not migrated
    to it. A KeeperMap table the target lacks is no problem: a ClickHouse without a
    Keeper takes the fallback the migration leaves it."""
    problems: list[str] = []
    for table in copied(source):
        other = target.get(table.name)
        if other is None:
            if not table.keyed:
                problems.append(f"loom.{table.name} is missing on the target")
            continue
        ours = [(c.name, c.type) for c in table.stored]
        theirs = [(c.name, c.type) for c in other.stored]
        if ours != theirs:
            missing = sorted(set(ours) - set(theirs))
            extra = sorted(set(theirs) - set(ours))
            problems.append(
                f"loom.{table.name} stores other columns on the target "
                f"(source only: {missing or 'none'}; target only: {extra or 'none'})"
            )
    return problems


# ---- partitions --------------------------------------------------------------------------


@dataclass(frozen=True)
class Partition:
    id: str
    parts: str  # the sha256 of the active part names, which a merge or mutation changes
    rows: int  # stored rows, those a lightweight delete masked included
    bytes: int
    masked: bool = False  # a part holds rows a lightweight delete masked, which no read returns


def partitions(client: Any, database: str, table: str) -> dict[str, Partition]:
    rows = client.query(
        "SELECT partition_id, arraySort(groupArray(name)), sum(rows), sum(bytes_on_disk), "
        "max(has_lightweight_delete) FROM system.parts "
        "WHERE database = {db:String} AND table = {t:String} AND active GROUP BY partition_id",
        parameters={"db": database, "t": table},
    ).result_rows
    return {
        str(pid): Partition(
            str(pid),
            hashlib.sha256("\n".join(map(str, names)).encode()).hexdigest(),
            int(n),
            int(b),
            bool(masked),
        )
        for pid, names, n, b, masked in rows
    }


def readable_rows(
    client: Any, database: str, table: str, p: Partition, partition: str | None
) -> int:
    """The rows a read of the partition (the table, for `partition` None) returns: the
    parts' stored count, or a count where a lightweight delete masked some of them."""
    if not p.masked:
        return p.rows
    where = "" if partition is None else " WHERE _partition_id = {p:String}"
    params = {} if partition is None else {"p": partition}
    return int(
        client.query(
            f"SELECT count() FROM {quoted(database)}.{quoted(table)}{where}", parameters=params
        ).result_rows[0][0]
    )


def quoted(name: str) -> str:
    return f"`{name.replace('`', '``')}`"


def hash_expr(columns: tuple[Column, ...]) -> str:
    """A sum of row hashes over the stored columns, which no row order changes. An
    aggregate state has no hash, and a JSON or dynamic value is hashed as its text."""
    parts = []
    for c in columns:
        if c.type.startswith("AggregateFunction("):
            continue
        if any(k in c.type for k in ("JSON", "Dynamic", "Variant", "Object(")):
            parts.append(f"toString({quoted(c.name)})")
        else:
            parts.append(quoted(c.name))
    # One tuple: a NULL inside it is hashed, where a Nullable argument alone makes the
    # hash NULL, which the sum would skip.
    return f"sum(cityHash64(tuple({', '.join(parts)})))" if parts else "toUInt64(0)"


@dataclass(frozen=True)
class Tally:
    rows: int
    checksum: int | None  # None when the hash could not be computed (a type it cannot read)


def tally(
    client: Any, database: str, table: Table, partition: str | None, *, hashed: bool
) -> Tally:
    """A partition's rows (all of a KeeperMap table's with None) and, with `hashed`,
    their hash sum."""
    where = "" if partition is None else " WHERE _partition_id = {p:String}"
    params = {} if partition is None else {"p": partition}
    source = f"{quoted(database)}.{quoted(table.name)}"
    if hashed:
        try:
            n, h = client.query(
                f"SELECT count(), {hash_expr(table.stored)} FROM {source}{where}",
                parameters=params,
                settings=dict(READ_SETTINGS),
            ).result_rows[0]
            return Tally(int(n), int(h))
        except Exception as e:
            if "Code: 43" not in str(e) and "ILLEGAL_TYPE" not in str(e):
                raise
    n = client.query(
        f"SELECT count() FROM {source}{where}", parameters=params, settings=dict(READ_SETTINGS)
    ).result_rows[0][0]
    return Tally(int(n), None)


def final_count(client: Any, database: str, table: str, partition: str | None) -> int:
    where = "" if partition is None else " WHERE _partition_id = {p:String}"
    return int(
        client.query(
            f"SELECT count() FROM {quoted(database)}.{quoted(table)} FINAL{where}",
            parameters={} if partition is None else {"p": partition},
            settings=dict(READ_SETTINGS),
        ).result_rows[0][0]
    )


def stream(client: Any, sql: str, params: Mapping[str, Any]) -> Iterator[bytes]:
    stream = client.raw_stream(
        sql, parameters=dict(params), settings=dict(READ_SETTINGS), fmt="Native"
    )
    try:
        while chunk := stream.read(_CHUNK):
            yield chunk
    finally:
        stream.close()


def _select(database: str, table: Table, partition: str | None) -> tuple[str, dict[str, str]]:
    cols = ", ".join(quoted(c.name) for c in table.stored)
    where = "" if partition is None else " WHERE _partition_id = {p:String}"
    params = {} if partition is None else {"p": partition}
    return f"SELECT {cols} FROM {quoted(database)}.{quoted(table.name)}{where}", params


# ---- the record on the target ------------------------------------------------------------


def recorded(client: Any, database: str, move_id: str) -> dict[tuple[str, str], tuple[str, int]]:
    """Each partition this move copied and verified: its source part set and rows."""
    rows = client.query(
        f"SELECT table_name, partition_id, source_parts, rows FROM {quoted(database)}"
        f".{PARTITIONS_TABLE} FINAL WHERE move_id = {{m:String}}",
        parameters={"m": move_id},
    ).result_rows
    return {(str(t), str(p)): (str(s), int(n)) for t, p, s, n in rows}


def _record(
    client: Any, database: str, move_id: str, table: str, part: Partition, tallied: Tally
) -> None:
    client.insert(
        f"{database}.{PARTITIONS_TABLE}",
        [
            [
                move_id,
                table,
                part.id,
                part.parts,
                tallied.rows,
                tallied.checksum or 0,
                datetime.now(UTC),
            ]
        ],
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


# ---- the copy ----------------------------------------------------------------------------


@dataclass
class TableReport:
    table: str
    partitions: int = 0
    skipped: int = 0
    dropped: int = 0
    rows: int = 0
    bytes: int = 0
    seconds: float = 0.0
    notes: list[str] = field(default_factory=list)


@dataclass
class CopyReport:
    tables: list[TableReport] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)
    seconds: float = 0.0

    @property
    def rows(self) -> int:
        return sum(t.rows for t in self.tables)

    @property
    def bytes(self) -> int:
        return sum(t.bytes for t in self.tables)


@dataclass(frozen=True)
class CopyOptions:
    move_id: str
    run_id: str
    parallel: int = 4
    hashed: bool = True


class _Clients(threading.local):
    """One source and one target client per worker thread."""

    def __init__(self, source: Endpoint, target: Endpoint) -> None:
        self.source = connect(source)
        self.target = connect(target)


def copy_all(
    source: Endpoint,
    target: Endpoint,
    options: CopyOptions,
    *,
    log: Callable[[str], None] = print,
) -> CopyReport:
    """Copy every table of `source` into `target`, partition by partition, verifying
    each. Partitions this move recorded with the source's current part set are left as
    they are."""
    started = time.monotonic()
    src, dst = connect(source), connect(target)
    refuse_rebuilding(src, source.database)
    ours, theirs = inventory(src, source.database), inventory(dst, target.database)
    problems = check_columns(ours, theirs)
    if problems:
        raise MoveRefused("the two stores hold different schemas: " + "; ".join(problems))
    done = recorded(dst, target.database, options.move_id)
    report = CopyReport()
    holder: dict[int, _Clients] = {}
    lock = threading.Lock()

    def clients() -> _Clients:
        key = threading.get_ident()
        with lock:
            if key not in holder:
                holder[key] = _Clients(source, target)
            return holder[key]

    work = [t for t in copied(ours) if t.name in theirs]
    with ThreadPoolExecutor(max_workers=max(1, options.parallel)) as pool:
        futures = {
            pool.submit(_copy_table, clients, source, target, t, theirs[t.name], done, options): t
            for t in work
        }
        for future in as_completed(futures):
            table = futures[future]
            try:
                tr = future.result()
            except Exception as e:  # noqa: BLE001 — reported with the tables that copied
                report.failures.append(f"loom.{table.name}: {e}")
                log(f"  ✗ loom.{table.name}: {e}")
                continue
            report.tables.append(tr)
            if tr.partitions or tr.dropped:
                log(
                    f"  ✓ loom.{tr.table}: {tr.rows:,} rows in {tr.partitions} partition(s) "
                    f"({size_text(tr.bytes)}, {tr.seconds:.1f} s)"
                    + (f", {tr.skipped} unchanged" if tr.skipped else "")
                    + (f", {tr.dropped} dropped" if tr.dropped else "")
                    + "".join(f"; {n}" for n in tr.notes)
                )
    report.tables.sort(key=lambda t: t.table)
    report.seconds = time.monotonic() - started
    return report


def size_text(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024  # type: ignore[assignment]
    return f"{n:.1f} TB"


def _copy_table(
    clients: Callable[[], _Clients],
    source: Endpoint,
    target: Endpoint,
    table: Table,
    target_table: Table,
    done: Mapping[tuple[str, str], tuple[str, int]],
    options: CopyOptions,
) -> TableReport:
    c = clients()
    started = time.monotonic()
    tr = TableReport(table.name)
    if table.keyed:
        _copy_keys(c.source, c.target, source.database, target.database, table, tr)
        tr.seconds = time.monotonic() - started
        return tr
    ours = partitions(c.source, source.database, table.name)
    theirs = partitions(c.target, target.database, table.name)
    if table.partition_key != target_table.partition_key:
        _copy_relaid(c, source, target, table, ours, theirs, done, options, tr)
        tr.seconds = time.monotonic() - started
        return tr
    staging: str | None = None
    try:
        for pid, part in sorted(ours.items()):
            was = done.get((table.name, pid))
            there = theirs.get(pid)
            if was is not None and was[0] == part.parts and there is not None and there.rows:
                tr.skipped += 1
                continue
            if staging is None:
                staging = create_staging(c.target, target.database, table.name, options.run_id)
            _copy_partition(c, source, target, table, pid, _staged(target, staging), options, tr)
        for pid in sorted(set(theirs) - set(ours)):
            # The source no longer holds it: the target is the source's copy.
            c.target.command(
                f"ALTER TABLE {quoted(target.database)}.{quoted(table.name)} "
                "DROP PARTITION ID {p:String}",
                parameters={"p": pid},
            )
            tr.dropped += 1
    finally:
        if staging is not None:
            c.target.command(f"DROP TABLE IF EXISTS {_staged(target, staging)} SYNC")
    tr.seconds = time.monotonic() - started
    return tr


def _staged(target: Endpoint, name: str) -> str:
    return f"{quoted(target.database)}.{quoted(name)}"


def create_staging(client: Any, database: str, table: str, run_id: str) -> str:
    """A staging copy of the target's `table`, empty, with merges stopped; its name."""
    name = f"_move_{run_id}_{table}"
    if len(name) > 200:
        name = f"_move_{run_id}_{hashlib.sha256(table.encode()).hexdigest()[:16]}"
    staging = f"{quoted(database)}.{quoted(name)}"
    client.command(f"DROP TABLE IF EXISTS {staging} SYNC")
    codec = cache(partial(codec_settings, client))
    ddl, settings = staging_ddl(client, database, table, staging, codec)
    client.command(ddl, settings=settings or None)
    # A merge in staging would collapse rows before the attach, and the copy's count
    # would not match. Best effort: it needs the SYSTEM STOP MERGES grant.
    try:
        client.command(f"SYSTEM STOP MERGES {staging}")
    except Exception:  # noqa: BLE001 — without the grant the check reads FINAL counts
        pass
    return name


def _copy_partition(
    c: _Clients,
    source: Endpoint,
    target: Endpoint,
    table: Table,
    pid: str,
    staging: str,
    options: CopyOptions,
    tr: TableReport,
) -> None:
    """Read one source partition into staging, replace the target's partition with it
    and verify it. The source's part set is read before and after: unchanged, the read
    saw exactly those parts."""
    sql, params = _select(source.database, table, pid)
    cols = [c_.name for c_ in table.stored]
    for _attempt in range(_READ_TRIES):
        before = partitions(c.source, source.database, table.name).get(pid)
        if before is None:
            return  # gone since it was listed: the next pass drops the target's copy
        # Read between the two part sets: an unchanged set is the parts the stream read.
        expected = readable_rows(c.source, source.database, table.name, before, pid)
        c.target.command(f"TRUNCATE TABLE {staging}")
        summary = c.target.raw_insert(
            table=staging,
            column_names=cols,
            insert_block=stream(c.source, sql, params),
            fmt="Native",
            settings=dict(INSERT_SETTINGS),
        )
        after = partitions(c.source, source.database, table.name).get(pid)
        if after is not None and after.parts == before.parts:
            break
    else:
        raise RuntimeError(
            f"partition {pid} kept changing while it was read ({_READ_TRIES} tries): "
            "stop every process of the source"
        )
    written = int(getattr(summary, "written_rows", 0) or 0)
    if written != expected:
        raise RuntimeError(f"partition {pid}: wrote {written} rows, the source reads {expected}")
    if written:
        c.target.command(
            f"ALTER TABLE {quoted(target.database)}.{quoted(table.name)} "
            f"REPLACE PARTITION ID {{p:String}} FROM {staging}",
            parameters={"p": pid},
        )
    else:
        # A lightweight delete masked every row the source partition stores: the target's
        # holds none either. ClickHouse refuses a replace from a staging copy with no part.
        c.target.command(
            f"ALTER TABLE {quoted(target.database)}.{quoted(table.name)} "
            "DROP PARTITION ID {p:String}",
            parameters={"p": pid},
        )
    ours = _verify(c, source, target, table, pid, options, tr)
    _record(c.target, target.database, options.move_id, table.name, before, ours)
    tr.partitions += 1
    tr.rows += ours.rows
    tr.bytes += before.bytes


def _verify(
    c: _Clients,
    source: Endpoint,
    target: Endpoint,
    table: Table,
    pid: str | None,
    options: CopyOptions,
    tr: TableReport,
) -> Tally:
    """Check one copied partition (the whole table with None) against the source; the
    source's tally."""
    what = "the table" if pid is None else f"partition {pid}"
    theirs = tally(c.target, target.database, table, pid, hashed=options.hashed)
    ours = tally(c.source, source.database, table, pid, hashed=options.hashed)
    if theirs.rows != ours.rows and table.collapsing:
        # The staging copy merged before the attach: the rows a read sees must agree.
        f_theirs = final_count(c.target, target.database, table.name, pid)
        f_ours = final_count(c.source, source.database, table.name, pid)
        if f_theirs != f_ours:
            raise RuntimeError(f"{what}: the target reads {f_theirs} rows, the source {f_ours}")
        tr.notes.append(f"{what} merged on arrival; its FINAL counts agree")
    elif theirs.rows != ours.rows or theirs.checksum != ours.checksum:
        raise RuntimeError(
            f"{what}: the target holds {theirs.rows} rows (hash {theirs.checksum}), "
            f"the source {ours.rows} (hash {ours.checksum})"
        )
    return ours


# The partition id a table copied whole is recorded under (`_copy_relaid`).
WHOLE = "*"


def part_sets(parts: Mapping[str, Partition]) -> Partition:
    """A table's partitions as one: the hash of every partition's part set."""
    digest = hashlib.sha256(
        "\n".join(f"{pid}:{p.parts}" for pid, p in sorted(parts.items())).encode()
    ).hexdigest()
    return Partition(
        WHOLE,
        digest,
        sum(p.rows for p in parts.values()),
        sum(p.bytes for p in parts.values()),
        any(p.masked for p in parts.values()),
    )


def _copy_relaid(
    c: _Clients,
    source: Endpoint,
    target: Endpoint,
    table: Table,
    ours: Mapping[str, Partition],
    theirs: Mapping[str, Partition],
    done: Mapping[tuple[str, str], tuple[str, int]],
    options: CopyOptions,
    tr: TableReport,
) -> None:
    """A table the target partitions otherwise than the source: one the Postgres
    authority's migrations create with no partition key (`partition_layout.UNPARTITIONED`)
    on one side, made with its partitions under the ClickHouse authority on the other.
    Every source row goes into one staging copy of the target's table, whose partitions
    then replace the target's; the table is checked and recorded whole."""
    whole = part_sets(ours)
    was = done.get((table.name, WHOLE))
    if was is not None and was[0] == whole.parts and any(p.rows for p in theirs.values()):
        tr.skipped += 1
        return
    name = create_staging(c.target, target.database, table.name, options.run_id)
    staging = _staged(target, name)
    try:
        sql, params = _select(source.database, table, None)
        cols = [c_.name for c_ in table.stored]
        for _attempt in range(_READ_TRIES):
            before = part_sets(partitions(c.source, source.database, table.name))
            expected = readable_rows(c.source, source.database, table.name, before, None)
            c.target.command(f"TRUNCATE TABLE {staging}")
            summary = c.target.raw_insert(
                table=staging,
                column_names=cols,
                insert_block=stream(c.source, sql, params),
                fmt="Native",
                settings=dict(INSERT_SETTINGS),
            )
            after = part_sets(partitions(c.source, source.database, table.name))
            if after.parts == before.parts:
                break
        else:
            raise RuntimeError(
                f"the table kept changing while it was read ({_READ_TRIES} tries): "
                "stop every process of the source"
            )
        written = int(getattr(summary, "written_rows", 0) or 0)
        if written != expected:
            raise RuntimeError(f"wrote {written} rows, the source reads {expected}")
        staged = partitions(c.target, target.database, name)
        for pid in sorted(staged):
            c.target.command(
                f"ALTER TABLE {quoted(target.database)}.{quoted(table.name)} "
                f"REPLACE PARTITION ID {{p:String}} FROM {staging}",
                parameters={"p": pid},
            )
        for pid in sorted(set(theirs) - set(staged)):
            c.target.command(
                f"ALTER TABLE {quoted(target.database)}.{quoted(table.name)} "
                "DROP PARTITION ID {p:String}",
                parameters={"p": pid},
            )
            tr.dropped += 1
    finally:
        c.target.command(f"DROP TABLE IF EXISTS {staging} SYNC")
    ours_tally = _verify(c, source, target, table, None, options, tr)
    _record(c.target, target.database, options.move_id, table.name, before, ours_tally)
    tr.partitions += len(staged)
    tr.rows += ours_tally.rows
    tr.bytes += before.bytes
    tr.notes.append("copied whole into the target's partition layout")


def _copy_keys(src: Any, dst: Any, src_db: str, dst_db: str, table: Table, tr: TableReport) -> None:
    """A KeeperMap table: every key, the target's own keys first removed."""
    target = f"{quoted(dst_db)}.{quoted(table.name)}"
    dst.command(f"TRUNCATE TABLE {target}")
    sql, params = _select(src_db, table, None)
    dst.raw_insert(
        table=target,
        column_names=[c.name for c in table.stored],
        insert_block=stream(src, sql, params),
        fmt="Native",
        settings={"async_insert": 0, "keeper_map_strict_mode": 0},
    )
    ours = tally(src, src_db, table, None, hashed=False).rows
    theirs = tally(dst, dst_db, table, None, hashed=False).rows
    if ours != theirs:
        raise RuntimeError(f"the target holds {theirs} keys, the source {ours}")
    if ours:
        tr.partitions = 1
        tr.rows = ours
