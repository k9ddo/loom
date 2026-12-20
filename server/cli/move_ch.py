"""`loom deployment move`'s ClickHouse copy: every Loom table of the source ClickHouse (a
Loom Lite directory or a server) into the target's, one partition at a time
(docs/architecture/deployment-moves.md).

Both stores run this build's schema: the source is migrated first and the target is
prepared by this build's migrations, so every copied table has the same stored columns on
both sides (`check_columns` refuses otherwise). A partition is read from the source in
ClickHouse's Native format and written as it arrives into a staging copy of the target's
table, which then replaces the target's partition (`REPLACE PARTITION`): no materialized
view fires on the target, so a row lands once, in its own table, and a partition copied
twice is replaced, not doubled. Each partition's staging copy is verified against the
source partition as the stream read it, by its row count and a sum of row hashes, before
it replaces the target's, and recorded with the source's part set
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
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import cache, partial
from typing import Any

from server.core.ch_names import SCHEMA, TELEMETRY, NamedClient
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
# The SLI roll-up beside the schema (`ch_telemetry_database`, `loom_telemetry` by default)
# keeps 400 days of service-level minutes, and a refold reads only the ledger's last 31: a
# move and an absorb copy its database too, recording it in the schema's records under the
# alias (`telemetry_database`).
_SLI_VIEW = "sli_minute_refresh"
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
# A collapsing engine keeps, of one key's rows, the one their block order decides: the
# last without a version or at a version tie, `anyLast`, a collapsing sign. A read of
# several parts on several threads interleaves them, and a copy inserted in that order
# keeps another row. So a copy of such a table reads each source part on one thread, in
# block order, and inserts it as a part of its own (`ordered_parts`, `copy_rows`).
_ORDERED_READ: Mapping[str, Any] = {**READ_SETTINGS, "max_threads": 1}
# The schemes a ClickHouse URL takes (`parse_clickhouse_url`), which a redaction keeps: any
# other text before `://` may be a user and a password that starts with `//`.
_SCHEME = re.compile(r"^https?://", re.IGNORECASE)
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
    # The database the `loom` alias names on a client of it, when `database` is another of
    # the store's (`in_database`): the schema's, which holds the move's records.
    schema: str = ""


def connect(endpoint: Endpoint) -> Any:
    """A client on `endpoint`, a deployment's store this process's settings may not name:
    a statement that names the `loom` alias names the endpoint's schema."""
    return NamedClient(endpoint.driver(), schema=endpoint.schema or endpoint.database)


def lite_endpoint(path: str, database: str = "loom") -> Endpoint:
    """The engine of a Loom Lite directory. Opening it takes the directory's lock, so a
    running Lite refuses the move (`server.core.chdb`), and starts the store's refreshable
    views, which this process then holds still (`hold_views`)."""
    from server.core import chdb

    def driver() -> Any:
        client = chdb.sync_client(database=database)
        hold_views(client)
        return client

    return Endpoint(f"Loom Lite at {path}", database, driver, "chdb")


def hold_views(client: Any) -> None:
    """Let each refreshable view of an engine this process opened finish the refresh it
    runs, then stop them all. An engine starts its views as it opens and runs every one
    that is due, so a Lite store the move reads would take the roll-ups of what Lite took
    last in the middle of the copy. Waited for, they land before the first read; stopped,
    the store holds still while it is read. The stop lasts as long as this process: Lite
    starts the views again when it next opens the directory."""
    for db, view in client.query("SELECT database, view FROM system.view_refreshes").result_rows:
        try:
            client.command(f"SYSTEM WAIT VIEW {quoted(str(db))}.{quoted(str(view))}")
        except Exception:  # noqa: BLE001 — a refresh that failed is the store's own; the copy reads what it holds
            pass
    client.command("SYSTEM STOP VIEWS")


# What a refresh leaves to a later one: the rows its source tables took this long before it
# started (the widest of the views' lags, `agent_cost_rollup_refresh`'s 70 s).
# not a setting: the views' SQL fixes the lag (tests/unit/test_deployment_move.py checks it)
FOLD_LAG_S = 70
# How long a last pass waits for a source's view to refresh, past the stop or since its
# last gain: that lag and one refresh (every view refreshes each minute), with room for the
# refresh to run. A view still behind then has stalled: `settle_roll_ups` names it and the
# pass goes on, `settle_ledger` hands it back for an absorb to refuse.
# not a setting: the views' lag and schedule fix it
SETTLE_S = 180.0
# not a setting: how often the operator's terminal reads the refreshes again; no outcome changes
_SETTLE_POLL_S = 5.0


def unsettled_views(
    client: Any, database: str, telemetry: str | None = None, beat_ms: int = 0
) -> list[str]:
    """The views of a stopped store that append roll-ups, its SLI roll-up's database's
    (`telemetry`) included, and have not refreshed since its processes stopped by more than
    the fold lag: their tables may lack the roll-ups of what the processes took last, which
    a refresh may append in the middle of a copy. The processes stopped at their last beat
    in the store's `instances`, or at `beat_ms` (Unix milliseconds), their last in its
    Postgres under the Postgres authority, whichever is later."""
    dbs = [database, *([telemetry] if telemetry else [])]
    return [
        str(r[0])
        for r in client.query(
            "SELECT view FROM system.view_refreshes WHERE (database, view) IN "
            "(SELECT database, name FROM system.tables WHERE database IN {dbs:Array(String)} "
            "AND engine = 'MaterializedView' AND create_table_query LIKE '% APPEND TO %') "
            "AND (last_success_time IS NULL OR last_success_time < "
            f"(SELECT max(heartbeat_at) FROM {quoted(database)}.instances) "
            "+ toIntervalSecond({lag:UInt32}) OR last_success_time < "
            "fromUnixTimestamp64Milli({beat:Int64}) + toIntervalSecond({lag:UInt32})) "
            "ORDER BY view",
            parameters={"dbs": dbs, "lag": FOLD_LAG_S, "beat": beat_ms},
        ).result_rows
    ]


_APPEND_TO = re.compile(r"\bAPPEND TO\s+(?:(`[^`]+`|\w+)\.)?(`[^`]+`|\w+)")


def appended_tables(client: Any, database: str) -> frozenset[str]:
    """The tables of `database` a refreshable view appends to (`APPEND TO`), whichever
    database holds the view."""
    out: set[str] = set()
    for view_db, query in client.query(
        "SELECT database, create_table_query FROM system.tables "
        "WHERE engine = 'MaterializedView' AND create_table_query LIKE '% APPEND TO %'"
    ).result_rows:
        if m := _APPEND_TO.search(str(query)):
            if (m.group(1) or str(view_db)).strip("`") == database:
                out.add(m.group(2).strip("`"))
    return frozenset(out)


def settle_roll_ups(
    client: Any,
    database: str,
    say: Callable[[str], None],
    *,
    telemetry: str | None = None,
    beat_ms: int = 0,
    timeout_s: float = SETTLE_S,
    stop: Callable[[], bool] = lambda: False,
    sleep: Callable[[float], None] = time.sleep,
) -> list[str]:
    """Wait until the roll-ups of a stopped ClickHouse server fold what its processes took
    last (`unsettled_views`, with `beat_ms`), up to `timeout_s` or until `stop` says so; the
    views still behind then. A server runs
    its views when Loom is stopped, so without the wait a last pass right after the stop
    can copy a roll-up's partitions from either side of a refresh, and the target's own
    views fold again what the copied rows hold, or never fold what they lack."""
    deadline = time.monotonic() + timeout_s
    try:
        behind = unsettled_views(client, database, telemetry, beat_ms)
        if behind:
            say(f"  waiting for the source's roll-ups to fold its last rows: {', '.join(behind)}")
        while behind and time.monotonic() < deadline and not stop():
            sleep(_SETTLE_POLL_S)
            behind = unsettled_views(client, database, telemetry, beat_ms)
    except Exception as e:  # noqa: BLE001 — a login that cannot read the refreshes copies without the wait
        say(f"  the source's view refreshes could not be read; the copy does not wait: {e}")
        return []
    return behind


_EPOCH = "toDateTime64(0, 3)"


def ledger_marks(database: str, telemetry: str | None) -> dict[str, tuple[str, str]]:
    """The roll-ups that sum the ledger from a mark of their own, by refresh view: the mark
    each refresh wrote last (the `ingested_hwm` of its rows of org ''), and the floor its
    refresh never folds below, whatever the mark. A refresh folds the rows taken past the
    higher of the two, at most an hour past the first of them. The SLI roll-up's
    (`telemetry`, its database) where there is one. tests/integration/test_move_copy_ch.py
    reads them on the views of this build's schema."""
    db = quoted(database)
    month = "toStartOfMonth(now('UTC'))"

    def cost(day: str) -> str:
        return (
            f"ifNull((SELECT max(ingested_hwm) FROM {db}.agent_cost_rollup_daily WHERE org = '' "
            f"AND namespace = '' AND agent = '' AND day = {day} AND operation = ''), {_EPOCH})"
        )

    marks = {
        # A mark for last month's rows and one for this month's: each refresh writes both.
        "agent_cost_rollup_refresh": (
            f"least({cost(f'{month} - toIntervalMonth(1)')}, {cost(month)})",
            _EPOCH,
        ),
        "agent_spend_hourly_refresh": (
            f"ifNull((SELECT max(ingested_hwm) FROM {db}.agent_spend_hourly WHERE org = '' "
            f"AND namespace = '' AND scope = 'w'), {_EPOCH})",
            "now64(3) - toIntervalHour(25)",
        ),
    }
    if telemetry:
        marks[_SLI_VIEW] = (
            f"ifNull((SELECT max(ingested_hwm) FROM {quoted(telemetry)}.sli_minute WHERE "
            f"slo_class = '' AND minute >= toStartOfMinute(now() - toIntervalDay(31))), {_EPOCH})",
            "now64(3) - toIntervalDay(31)",
        )
    return marks


def _marks(client: Any, database: str, telemetry: str | None) -> dict[str, tuple[int, int]]:
    """Each ledger roll-up's mark and floor (`ledger_marks`), in milliseconds since the
    epoch."""
    marks = ledger_marks(database, telemetry)
    row = client.query(
        "SELECT "
        + ", ".join(
            f"toUnixTimestamp64Milli({mark}), toUnixTimestamp64Milli({floor})"
            for mark, floor in marks.values()
        )
    ).result_rows[0]
    return {view: (int(row[2 * i]), int(row[2 * i + 1])) for i, view in enumerate(marks)}


def _newest_ledger_row(client: Any, database: str, floor_ms: int) -> int:
    """When the newest ledger row past `floor_ms` was taken, in milliseconds since the
    epoch; 0 where none was (the epoch, at which an absorb copies its rows,
    `consolidate_ch.RESET`, is never past a mark)."""
    legs = ", ".join(
        f"(SELECT toUnixTimestamp64Milli(max(ingested_at)) FROM {quoted(database)}.{t} "
        "WHERE ingested_at > fromUnixTimestamp64Milli({floor:Int64}))"
        for t in ("agent_events", "agent_events_private")
    )
    return int(
        client.query(f"SELECT greatest({legs})", parameters={"floor": floor_ms}).result_rows[0][0]
    )


def _lag_text(ms: int) -> str:
    minutes = max(1, -(-ms // 60_000))
    return f"{minutes // 60}h {minutes % 60}m" if minutes >= 60 else f"{minutes}m"


def settle_ledger(
    client: Any,
    database: str,
    say: Callable[[str], None],
    *,
    telemetry: str | None = None,
    timeout_s: float = SETTLE_S,
    stop: Callable[[], bool] = lambda: False,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> list[str]:
    """Wait until each roll-up of a stopped server that sums its ledger (`ledger_marks`)
    has folded the newest ledger row; the views still behind once `timeout_s` passed with
    no refresh of theirs writing a higher mark, or once `stop` says so. An absorb copies
    the ledger at the epoch, which no refresh here folds, so a row the source's own
    refreshes have not folded by its last pass would be in no roll-up of either side. A
    refresh folds at most an hour of rows, so the wait of a source whose views fell hours
    behind lasts as long as they gain. Only a view still behind gains: one that caught up
    writes a higher mark each minute, and a floor rises with the clock."""
    marks = _marks(client, database, telemetry)

    def folded(view: str) -> int:
        return max(marks[view])

    newest = _newest_ledger_row(client, database, min(map(folded, marks)))

    def behind() -> list[str]:
        return [view for view in marks if folded(view) < newest]

    def lags() -> str:
        return ", ".join(f"{v} ({_lag_text(newest - folded(v))} behind)" for v in behind())

    if behind():
        say(f"  waiting for the source's ledger roll-ups to fold its last rows: {lags()}")
    told = clock()
    deadline = told + timeout_s
    while (late := behind()) and clock() < deadline and not stop():
        sleep(_SETTLE_POLL_S)
        was, marks = marks, _marks(client, database, telemetry)
        if any(marks[v][0] > was[v][0] for v in late):
            deadline = clock() + timeout_s
        if behind() and clock() - told >= 60:
            told = clock()
            say(f"  still folding: {lags()}")
    return behind()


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
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"ClickHouse {scheme}://{self.user}@{host}:{self.port}/{self.database}"


def parse_clickhouse_url(url: str, password: str = "") -> ServerAddress:
    """`https://user[:password]@host[:port][/database]`: TLS for https, none for http; the
    password from the URL, else `password`. The port defaults to 8443 over TLS (ClickHouse
    Cloud) and 8123 without, the user to `default` and the database to `loom`. An IPv6
    host is written in brackets; the client brackets it again."""
    refused = MoveRefused(
        f"a ClickHouse URL reads https://user@host:8443[/database]: {_redacted(url)}"
    )
    try:
        parsed = urllib.parse.urlsplit(url if "://" in url else f"https://{url}")
        given = parsed.port
    except ValueError:  # an unclosed or misplaced bracket around the host, or a port not a number
        raise refused from None
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise refused
    secure = parsed.scheme == "https"
    port = given or (8443 if secure else 8123)
    return ServerAddress(
        host=parsed.hostname,
        port=port,
        user=urllib.parse.unquote(parsed.username or "default"),
        password=urllib.parse.unquote(parsed.password or "") or password,
        secure=secure,
        database=(parsed.path or "/").strip("/") or "loom",
    )


def _redacted(url: str) -> str:
    """`url` with its password masked, with or without a scheme. The user information runs
    to the last `@`, as a password may hold one, and from an http or https scheme only
    where one leads (`_SCHEME`): a password may hold `://` too."""
    userinfo, at, tail = url.rpartition("@")
    scheme = m.group(0) if (m := _SCHEME.match(userinfo)) else ""
    user, colon, _password = userinfo[len(scheme) :].partition(":")
    if not (at and colon):
        return url
    return f"{scheme}{user}:***@{tail}"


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


def telemetry_database(client: Any, database: str) -> str | None:
    """The database of the SLI roll-up the schema in `database` feeds: the one whose
    refresh view folds that schema's ledger (`agent_events`), as a schema outside `loom`
    names its own (`ch_telemetry_database`); None where no view does. Refused where more
    than one does, as after `LOOM_CH_TELEMETRY_DATABASE` changed: which holds the minutes
    the deployment reads is not the store's to say."""
    ledger = re.compile(
        rf"(?<![\w`.-])(?:{re.escape(database)}|{re.escape(quoted(database))})\.agent_events\b"
    )
    found = {
        str(db)
        for db, query in client.query(
            "SELECT database, create_table_query FROM system.tables "
            "WHERE name = {v:String} AND engine = 'MaterializedView'",
            parameters={"v": _SLI_VIEW},
        ).result_rows
        if ledger.search(str(query))
    }
    if len(found) > 1:
        raise MoveRefused(
            f"the SLI roll-ups of {', '.join(sorted(found))} all fold {database}'s ledger: "
            f"drop `{_SLI_VIEW}` in each database LOOM_CH_TELEMETRY_DATABASE does not name"
        )
    return found.pop() if found else None


def in_database(endpoint: Endpoint, database: str) -> Endpoint:
    """`endpoint`'s store, another of its databases; the `loom` alias still names its
    schema's, where the records are (`records` of `CopyOptions` and `Absorb`)."""
    return replace(endpoint, database=database, schema=endpoint.schema or endpoint.database)


def copied(tables: Mapping[str, Table]) -> list[Table]:
    return [t for name, t in tables.items() if name not in NOT_COPIED]


def check_columns(
    source: Mapping[str, Table], target: Mapping[str, Table], alias: str = SCHEMA
) -> list[str]:
    """What keeps a table from copying: missing on the target, or stored columns that
    differ. Both stores run this build's migrations, so each names a store not migrated
    to it. A KeeperMap table the target lacks is no problem: a ClickHouse without a
    Keeper takes the fallback the migration leaves it. `alias` names the database."""
    problems: list[str] = []
    for table in copied(source):
        other = target.get(table.name)
        if other is None:
            if not table.keyed:
                problems.append(f"{alias}.{table.name} is missing on the target")
            continue
        ours = [(c.name, c.type) for c in table.stored]
        theirs = [(c.name, c.type) for c in other.stored]
        if ours != theirs:
            missing = sorted(set(ours) - set(theirs))
            extra = sorted(set(theirs) - set(ours))
            problems.append(
                f"{alias}.{table.name} stores other columns on the target "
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
    # A part holds rows a lightweight delete masked, which no read returns, or a patch part
    # applies to it: its rows are counted by a read.
    masked: bool = False
    # The highest block number or mutation version of its parts, its patch parts included.
    # An insert, an attach, a mutation and a lightweight update or delete take a number
    # above every one the partition holds; a merge, a TTL deletion and a dropped part never
    # raise it.
    mark: int = 0


# A lightweight update writes a patch part, listed under `patch-<hash>-<partition id>`: a
# read of the partition applies it, and it holds no row of its own.
_PATCH = re.compile(r"^patch-[0-9a-f]+-")


def partitions(client: Any, database: str, table: str) -> dict[str, Partition]:
    """The table's partitions by id, each patch part counted with the partition it applies
    to: its name in the part set and its number in the mark, none of its rows."""
    rows = client.query(
        "SELECT partition_id, arraySort(groupArray(name)), sum(rows), sum(bytes_on_disk), "
        "max(has_lightweight_delete), max(greatest(max_block_number, data_version)) "
        "FROM system.parts "
        "WHERE database = {db:String} AND table = {t:String} AND active GROUP BY partition_id",
        parameters={"db": database, "t": table},
    ).result_rows
    held: dict[str, tuple[list[str], int, int, bool, int]] = {}
    for pid, names, n, b, masked, mark in rows:
        base = _PATCH.sub("", str(pid))
        patch = base != str(pid)
        was = held.get(base, ([], 0, 0, False, 0))
        held[base] = (
            was[0] + [str(name) for name in names],
            was[1] + (0 if patch else int(n)),
            was[2] + int(b),
            was[3] or patch or bool(masked),
            max(was[4], int(mark)),
        )
    return {
        pid: Partition(
            pid,
            hashlib.sha256("\n".join(sorted(names)).encode()).hexdigest(),
            n,
            b,
            masked,
            mark,
        )
        for pid, (names, n, b, masked, mark) in held.items()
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


def live_processes(client: Any, database: str, window_s: float) -> list[tuple[str, str, str]]:
    """(host, label, build) of each process whose heartbeat row in this ClickHouse beat in
    the last `window_s`, as a process beats under the ClickHouse authority;
    `move_pg.live_processes` reads the Postgres one."""
    rows = client.query(
        f"SELECT host, label, build_commit FROM {quoted(database)}.instances WHERE stopped = 0 "
        "AND heartbeat_at > now64(3) - toIntervalMillisecond({w:UInt64}) ORDER BY host, label",
        parameters={"w": int(window_s * 1000)},
    ).result_rows
    return [(str(h), str(label), str(build)) for h, label, build in rows]


# Aggregate functions whose result a read with FINAL cannot hash: `quantiles` samples past
# 8,192 values and a t-digest's centroids follow the order it was fed, so two reads of the
# same rows can differ after a merge. A `uniqCombined`
# sketch is hashed, but may read the same after a new row folds in. A table that stores
# either also stores a column each write to it raises, which the hash moves with
# (`tests/unit/test_deployment_move.py` names it).
UNHASHED_STATES = frozenset({"quantiles", "quantilesTDigest"})
# Set-valued results, whose array order follows the merges: hashed sorted.
SET_VALUED = frozenset({"groupUniqArray", "groupUniqArrayArray"})
_FUNCTION = re.compile(r"^(?:Simple)?AggregateFunction\((\w+)")


def aggregate_function(type_: str) -> str | None:
    """The function of an `AggregateFunction` or `SimpleAggregateFunction` column type."""
    m = _FUNCTION.match(type_)
    return m.group(1) if m else None


def row_hash(columns: tuple[Column, ...], *, final: bool = False) -> str | None:
    """A row's hash over the stored columns; None with none it can hash. A JSON or dynamic
    value is hashed as its text. An aggregate state is left out of a row as stored. Read
    with FINAL (`final`), it is hashed by its result, which no order of the merges changes
    for a function the schema stores there: exact for a sum over integers or decimals,
    count, min, max and uniqExact, and the estimate of a `uniqCombined` sketch."""
    parts = []
    for c in columns:
        fn = aggregate_function(c.type)
        if c.type.startswith("AggregateFunction("):
            if final and fn not in UNHASHED_STATES:
                value = f"finalizeAggregation({quoted(c.name)})"
                parts.append(f"arraySort({value})" if fn in SET_VALUED else value)
            continue
        if final and fn in SET_VALUED:
            parts.append(f"arraySort({quoted(c.name)})")
        elif any(k in c.type for k in ("JSON", "Dynamic", "Variant", "Object(")):
            parts.append(f"toString({quoted(c.name)})")
        else:
            parts.append(quoted(c.name))
    # One tuple: a NULL inside it is hashed, where a Nullable argument alone makes the
    # hash NULL, which a sum would skip.
    return f"cityHash64(tuple({', '.join(parts)}))" if parts else None


def hash_expr(columns: tuple[Column, ...], *, final: bool = False) -> str:
    """A sum of row hashes over the stored columns, which no row order changes."""
    h = row_hash(columns, final=final)
    return f"sum({h})" if h else "toUInt64(0)"


@dataclass(frozen=True)
class Tally:
    rows: int
    checksum: int | None  # None when the hash could not be computed (a type it cannot read)


def tally(
    client: Any,
    database: str,
    table: Table,
    partition: str | None,
    *,
    hashed: bool,
    final: bool = False,
) -> Tally:
    """A partition's rows (all of a KeeperMap table's with None) and, with `hashed`,
    their hash sum; with `final`, as a read with FINAL sees them."""
    where = "" if partition is None else " WHERE _partition_id = {p:String}"
    params = {} if partition is None else {"p": partition}
    source = f"{quoted(database)}.{quoted(table.name)}{' FINAL' if final else ''}"
    if hashed:
        try:
            n, h = client.query(
                f"SELECT count(), {hash_expr(table.stored, final=final)} FROM {source}{where}",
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


def stream(
    client: Any,
    sql: str,
    params: Mapping[str, Any],
    settings: Mapping[str, Any] = READ_SETTINGS,
) -> Iterator[bytes]:
    stream = client.raw_stream(sql, parameters=dict(params), settings=dict(settings), fmt="Native")
    try:
        while chunk := stream.read(_CHUNK):
            yield chunk
    finally:
        stream.close()


def _select(database: str, table: Table, partition: str | None) -> tuple[str, dict[str, str]]:
    cols = ", ".join(quoted(c.name) for c in table.stored)
    where = "true" if partition is None else "_partition_id = {p:String}"
    params = {} if partition is None else {"p": partition}
    return f"SELECT {cols} FROM {quoted(database)}.{quoted(table.name)} WHERE {where}", params


def ordered_parts(
    client: Any, database: str, table: Table, partition: str | None
) -> list[str] | None:
    """The source parts a copy of a collapsing table reads one by one, in block order, of
    one partition (every partition with None); None for an engine that keeps every row,
    which one read copies. A lightweight update's patch parts apply to the parts they
    patch as those are read."""
    if not table.collapsing:
        return None
    where = "" if partition is None else " AND partition_id = {p:String}"
    return [
        str(name)
        for (name,) in client.query(
            "SELECT name FROM system.parts WHERE database = {db:String} AND table = {t:String} "
            f"AND active AND NOT startsWith(partition_id, 'patch-'){where} "
            "ORDER BY partition_id, min_block_number, max_block_number, level",
            parameters={"db": database, "t": table.name}
            | ({} if partition is None else {"p": partition}),
        ).result_rows
    ]


def part_reads(
    select: str, params: Mapping[str, Any], parts: list[str] | None
) -> Iterator[tuple[str, dict[str, Any], Mapping[str, Any]]]:
    """The source reads of a copy, as (statement, parameters, settings): one, or with
    `parts` (`ordered_parts`) one per part in that order, on one thread so its rows keep
    their order. `select` ends in its WHERE clause."""
    if parts is None:
        yield select, dict(params), READ_SETTINGS
        return
    for part in parts:
        yield f"{select} AND _part = {{_part:String}}", {**params, "_part": part}, _ORDERED_READ


def copy_rows(
    src: Any,
    dst: Any,
    into: str,
    columns: list[str],
    select: str,
    params: Mapping[str, Any],
    parts: list[str] | None,
) -> int:
    """Stream the source rows `select` reads into `into` on the target; how many were
    written. With `parts` (`ordered_parts`), once per part in that order, on one thread
    each, each its own insert: the copy's parts keep the source's block order. `select`
    ends in its WHERE clause."""
    written = 0
    for sql, args, settings in part_reads(select, params, parts):
        summary = dst.raw_insert(
            table=into,
            column_names=columns,
            insert_block=stream(src, sql, args, settings),
            fmt="Native",
            settings=dict(INSERT_SETTINGS),
        )
        written += int(getattr(summary, "written_rows", 0) or 0)
    return written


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
    client: Any, target: Endpoint, options: CopyOptions, table: str, part: Partition, tallied: Tally
) -> None:
    client.insert(
        f"{options.records or target.database}.{PARTITIONS_TABLE}",
        [
            [
                options.move_id,
                options.key(table),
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
    # The target database that holds the move's records ('' for the copied one), and the
    # alias the copied database's tables go by in them and in the output: the SLI roll-up's
    # database is recorded in the schema's records (`TELEMETRY`).
    records: str = ""
    alias: str = SCHEMA

    def key(self, table: str) -> str:
        """A table's name in the move's records."""
        return table if self.alias == SCHEMA else f"{self.alias}.{table}"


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
    problems = check_columns(ours, theirs, options.alias)
    if problems:
        raise MoveRefused("the two stores hold different schemas: " + "; ".join(problems))
    done = recorded(dst, options.records or target.database, options.move_id)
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
                report.failures.append(f"{options.alias}.{table.name}: {e}")
                log(f"  ✗ {options.alias}.{table.name}: {e}")
                continue
            report.tables.append(tr)
            if tr.partitions or tr.dropped:
                log(
                    f"  ✓ {options.alias}.{tr.table}: {tr.rows:,} rows in {tr.partitions} "
                    "partition(s) "
                    f"({size_text(tr.bytes)}, {tr.seconds:.1f} s)"
                    + (f", {tr.skipped} unchanged" if tr.skipped else "")
                    + (f", {tr.dropped} dropped" if tr.dropped else "")
                    + "".join(f"; {n}" for n in tr.notes)
                )
    report.tables.sort(key=lambda t: t.table)
    report.seconds = time.monotonic() - started
    return report


def copy_telemetry(
    source: Endpoint,
    target: Endpoint,
    options: CopyOptions,
    *,
    log: Callable[[str], None] = print,
) -> CopyReport | None:
    """Copy the database of the source schema's SLI roll-up into the target schema's
    (`telemetry_database`) as `copy_all` copies the schema, recorded in the target schema's
    records under the `loom_telemetry` alias; None where the source holds none."""
    theirs = telemetry_database(connect(source), source.database)
    if theirs is None:
        return None
    ours = telemetry_database(connect(target), target.database)
    if ours is None:
        raise MoveRefused(
            f"the target holds no SLI roll-up beside {target.database}: run this build's "
            "migrations there"
        )
    return copy_all(
        in_database(source, theirs),
        in_database(target, ours),
        replace(options, records=target.database, alias=TELEMETRY),
        log=log,
    )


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
            was = done.get((options.key(table.name), pid))
            there = theirs.get(pid)
            if was is not None and was[0] == part.parts and there is not None and there.rows:
                tr.skipped += 1
                continue
            if staging is None:
                staging = create_staging(c.target, target.database, table.name, options.run_id)
            _copy_partition(c, source, target, table, pid, staging, options, tr)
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
    """Read one source partition into staging, check the copy, and replace the target's
    partition with it. The source's part set is read before the read and after the check:
    unchanged, the stream and the source's tally saw exactly those parts."""
    sql, params = _select(source.database, table, pid)
    cols = [c_.name for c_ in table.stored]
    staged = _staged(target, staging)
    for _attempt in range(_READ_TRIES):
        before = partitions(c.source, source.database, table.name).get(pid)
        if before is None:
            return  # gone since it was listed: the next pass drops the target's copy
        expected = readable_rows(c.source, source.database, table.name, before, pid)
        parts = ordered_parts(c.source, source.database, table, pid)
        c.target.command(f"TRUNCATE TABLE {staged}")
        written = copy_rows(c.source, c.target, staged, cols, sql, params, parts)
        ours, problem, note = _check_staged(c, source, target, table, staging, pid, options)
        after = partitions(c.source, source.database, table.name).get(pid)
        if after is not None and after.parts == before.parts:
            break
    else:
        raise RuntimeError(
            f"partition {pid} kept changing while it was read ({_READ_TRIES} tries): "
            "stop every process of the source"
        )
    if written != expected:
        raise RuntimeError(f"partition {pid}: wrote {written} rows, the source reads {expected}")
    if problem:
        raise RuntimeError(problem)
    if note:
        tr.notes.append(note)
    if written:
        c.target.command(
            f"ALTER TABLE {quoted(target.database)}.{quoted(table.name)} "
            f"REPLACE PARTITION ID {{p:String}} FROM {staged}",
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
    _record(c.target, target, options, table.name, before, ours)
    tr.partitions += 1
    tr.rows += ours.rows
    tr.bytes += before.bytes


def _check_staged(
    c: _Clients,
    source: Endpoint,
    target: Endpoint,
    table: Table,
    staging: str,
    pid: str | None,
    options: CopyOptions,
) -> tuple[Tally, str | None, str | None]:
    """The source's tally of one partition (the whole table with None), what keeps the
    staging copy from matching it (None when it matches), and a note. The copy is checked
    in staging, before it replaces the target's partition: the target's own refreshable
    views append to their tables on their schedule, so its partition can change between
    the replace and any later read. The replace attaches the checked parts as they are."""
    what = "the table" if pid is None else f"partition {pid}"
    ours = tally(c.source, source.database, table, pid, hashed=options.hashed)
    staged = replace(table, name=staging)
    theirs = tally(c.target, target.database, staged, None, hashed=options.hashed)
    if theirs.rows != ours.rows and table.collapsing:
        # The staging copy merged: the rows a read sees must agree.
        f_theirs = final_count(c.target, target.database, staging, None)
        f_ours = final_count(c.source, source.database, table.name, pid)
        if f_theirs != f_ours:
            return ours, f"{what}: the copy reads {f_theirs} rows, the source {f_ours}", None
        return ours, None, f"{what} merged on arrival; its FINAL counts agree"
    if theirs.rows != ours.rows or theirs.checksum != ours.checksum:
        return (
            ours,
            f"{what}: the copy holds {theirs.rows} rows (hash {theirs.checksum}), "
            f"the source {ours.rows} (hash {ours.checksum})",
            None,
        )
    if table.collapsing and options.hashed:
        # The same rows can read otherwise: of one key's rows the engine keeps the one its
        # block order decides. Unmerged, the copy's parts are the source's, so a read with
        # FINAL folds both alike, float sums included.
        read_ours = tally(c.source, source.database, table, pid, hashed=True, final=True)
        read_theirs = tally(c.target, target.database, staged, None, hashed=True, final=True)
        if read_theirs != read_ours:
            return (
                ours,
                f"{what}: the copy reads {read_theirs.rows} rows with FINAL (hash "
                f"{read_theirs.checksum}), the source {read_ours.rows} (hash {read_ours.checksum})",
                None,
            )
    return ours, None, None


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
    was = done.get((options.key(table.name), WHOLE))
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
            parts = ordered_parts(c.source, source.database, table, None)
            c.target.command(f"TRUNCATE TABLE {staging}")
            written = copy_rows(c.source, c.target, staging, cols, sql, params, parts)
            ours_tally, problem, note = _check_staged(c, source, target, table, name, None, options)
            after = part_sets(partitions(c.source, source.database, table.name))
            if after.parts == before.parts:
                break
        else:
            raise RuntimeError(
                f"the table kept changing while it was read ({_READ_TRIES} tries): "
                "stop every process of the source"
            )
        if written != expected:
            raise RuntimeError(f"wrote {written} rows, the source reads {expected}")
        if problem:
            raise RuntimeError(problem)
        if note:
            tr.notes.append(note)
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
    _record(c.target, target, options, table.name, before, ours_tally)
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
