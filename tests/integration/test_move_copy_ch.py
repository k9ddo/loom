"""A move's copy on a real server (`server/cli/move_ch.py`). Of one key's rows in several
unmerged source parts, a collapsing engine keeps the one their block order decides: the
last without a version or at a version tie, and `anyLast`. The copy keeps that row too,
whatever order a read on several threads would deliver the parts in, and its check reads
the copy with FINAL. The SLI roll-up's database beside the schema is copied with it. An
absorb's last pass waits on the marks of this build's ledger roll-ups. The stop check
names the processes that beat in its window and did not stop. A staging copy that merged
on arrival passes only when a read with FINAL sees what the source's does.

Databases of their own on the test's ClickHouse stand for the source and the target; each
is dropped after."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli import move_ch
from server.core.ch_target import ch_secure
from server.settings import settings

# Each version of the key goes into a part of its own beside this many other keys, enough
# that a read of the partition on several threads interleaves the parts.
FILLER = 20_000
TABLES = {
    "no_version": "k String, v String, at Date) ENGINE = ReplacingMergeTree",
    "tied": "k String, v String, version UInt64, at Date) ENGINE = ReplacingMergeTree(version)",
    "last": "k String, v SimpleAggregateFunction(anyLast, String), at Date) "
    "ENGINE = AggregatingMergeTree",
}


def _endpoint(database: str) -> move_ch.Endpoint:
    return move_ch.server_endpoint(
        move_ch.ServerAddress(
            str(settings.ch_host),
            int(settings.ch_port),
            str(settings.ch_user),
            str(settings.ch_password),
            ch_secure(),
            database,
        )
    )


@pytest.fixture
def stores(ch_client: Any) -> Iterator[tuple[move_ch.Endpoint, move_ch.Endpoint]]:
    names = [f"it_move_{side}_{uuid.uuid4().hex[:12]}" for side in ("there", "here")]
    try:
        for name in names:
            ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
            ch_client.command(f"CREATE TABLE `{name}`.move_partitions AS loom.move_partitions")
            for table, body in TABLES.items():
                ch_client.command(
                    f"CREATE TABLE `{name}`.`{table}` ({body} PARTITION BY toYYYYMM(at) ORDER BY k"
                )
        yield _endpoint(names[0]), _endpoint(names[1])
    finally:
        for name in names:
            ch_client.command(
                "DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name}
            )


def _final(endpoint: move_ch.Endpoint, table: str) -> str:
    client = move_ch.connect(endpoint)
    return str(
        client.query(
            f"SELECT v FROM `{endpoint.database}`.`{table}` FINAL WHERE k = 'key'"
        ).result_rows[0][0]
    )


def test_a_key_in_several_unmerged_parts_reads_on_the_target_as_on_the_source(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    src = move_ch.connect(there)
    for table in TABLES:
        src.command(f"SYSTEM STOP MERGES `{there.database}`.`{table}`")
        version = ", 1" if table == "tied" else ""
        for i in range(1, 5):
            src.command(
                f"INSERT INTO `{there.database}`.`{table}` SELECT 'f' || toString(number) "
                f"|| '-{i}', 'x'{version}, toDate('2026-12-01') FROM numbers({FILLER}) "
                f"UNION ALL SELECT 'key', 'v{i}'{version}, toDate('2026-12-01')",
                settings={"async_insert": 0, "optimize_on_insert": 0},
            )
        assert _final(there, table) == "v4"
    report = move_ch.copy_all(
        there, here, move_ch.CopyOptions(move_id="it", run_id=uuid.uuid4().hex[:8])
    )
    assert not report.failures
    for table in TABLES:
        assert _final(here, table) == "v4", table


@pytest.fixture
def with_telemetry(
    ch_client: Any, stores: tuple[move_ch.Endpoint, move_ch.Endpoint]
) -> Iterator[tuple[move_ch.Endpoint, move_ch.Endpoint]]:
    """Each store with a ledger and, in a database of its own, an SLI roll-up whose view
    folds it."""
    names = [f"{e.database}_sli" for e in stores]
    try:
        for store, name in zip(stores, names, strict=True):
            ch_client.command(
                f"CREATE TABLE `{store.database}`.agent_events (org String, ts DateTime) "
                "ENGINE = MergeTree ORDER BY ts"
            )
            ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
            ch_client.command(f"CREATE TABLE `{name}`.sli_minute AS loom_telemetry.sli_minute")
            ch_client.command(
                f"CREATE MATERIALIZED VIEW `{name}`.sli_minute_refresh TO `{name}`.sli_minute "
                "AS SELECT toStartOfMinute(ts) AS minute, 'interactive' AS slo_class, org, "
                f"toUInt64(1) AS requests FROM `{store.database}`.agent_events"
            )
        yield stores
    finally:
        for name in names:
            ch_client.command(
                "DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name}
            )


def _minutes(client: Any, database: str) -> list[tuple[Any, ...]]:
    return [
        tuple(r)
        for r in client.query(
            "SELECT minute, slo_class, operation, org, requests, slow, "
            "finalizeAggregation(latency), ingested_hwm "
            f"FROM `{database}`.sli_minute FINAL ORDER BY minute, org, operation"
        ).result_rows
    ]


def test_the_sli_roll_up_beside_the_schema_is_copied_and_recorded_with_it(
    with_telemetry: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """The roll-up keeps 400 days and a refold reads the ledger's last 31: minutes older
    than that exist only in the copy."""
    there, here = with_telemetry
    src = move_ch.connect(there)
    sli = f"{there.database}_sli"
    for days in (200, 40, 1):  # one partition of the mark's month each
        src.command(
            f"INSERT INTO `{sli}`.sli_minute (minute, slo_class, operation, org, requests, "
            "slow, latency, ingested_hwm) SELECT toStartOfMinute(now() - toIntervalDay("
            f"{days})) AS m, 'interactive', 'memory.search', org, 3, 1, "
            "quantilesTDigestState(0.5, 0.95, 0.99)(toUInt32(number * 7)), "
            f"now64(3) - toIntervalDay({days}) FROM numbers(3) "
            "ARRAY JOIN ['acme', 'globex'] AS org GROUP BY m, org",
            settings={"async_insert": 0},
        )
    held = _minutes(src, sli)
    assert len(held) == 6
    options = move_ch.CopyOptions(move_id="it-sli", run_id=uuid.uuid4().hex[:8])
    assert not move_ch.copy_all(there, here, options).failures
    report = move_ch.copy_telemetry(there, here, options)
    assert report is not None and not report.failures
    assert [t.table for t in report.tables] == ["sli_minute"]
    dst = move_ch.connect(here)
    assert _minutes(dst, f"{here.database}_sli") == held
    # Recorded in the schema's records under the alias, so a rerun copies nothing again.
    recorded = move_ch.recorded(dst, here.database, "it-sli")
    assert {t for t, _ in recorded} - set(TABLES) - {"agent_events"} == {
        "loom_telemetry.sli_minute"
    }
    again = move_ch.copy_telemetry(there, here, options)
    assert again is not None and sum(t.partitions for t in again.tables) == 0
    assert sum(t.skipped for t in again.tables) == 3


def test_a_source_without_an_sli_roll_up_copies_none(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    options = move_ch.CopyOptions(move_id="it-none", run_id=uuid.uuid4().hex[:8])
    assert move_ch.copy_telemetry(there, here, options) is None


# The views that sum the ledger past a mark of their own, by the database they live in.
_LEDGER_VIEWS = {
    "loom": ("agent_cost_rollup_refresh", "agent_spend_hourly_refresh"),
    "loom_telemetry": ("sli_minute_refresh",),
}


@pytest.fixture
def ledger(ch_client: Any) -> Iterator[tuple[move_ch.Endpoint, str]]:
    """A source schema with this build's ledger and its cost and spend roll-ups, and an SLI
    roll-up's database beside it, each roll-up fed by its view as this build's migrations
    created it; the views refresh when a test says so, the first time as they are made."""
    db = f"it_ledger_{uuid.uuid4().hex[:12]}"
    tel = f"{db}_telemetry"
    try:
        for name in (db, tel):
            ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
        for t in ("agent_events", "agent_events_private", "agent_cost_rollup_daily"):
            ch_client.command(f"CREATE TABLE `{db}`.{t} AS loom.{t}")
        ch_client.command(f"CREATE TABLE `{db}`.agent_spend_hourly AS loom.agent_spend_hourly")
        ch_client.command(f"CREATE TABLE `{tel}`.sli_minute AS loom_telemetry.sli_minute")
        yield _endpoint(db), tel
    finally:
        for name in (db, tel):
            ch_client.command(
                "DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name}
            )


def _make_views(ch_client: Any, db: str, tel: str) -> None:
    for home, views in _LEDGER_VIEWS.items():
        for view in views:
            sql = ch_client.query(
                "SELECT create_table_query FROM system.tables "
                "WHERE database = {d:String} AND name = {n:String}",
                parameters={"d": home, "n": view},
            ).result_rows[0][0]
            sql = sql.replace("REFRESH EVERY 1 MINUTE", "REFRESH EVERY 1 YEAR")
            sql = sql.replace("loom_telemetry.", f"`{tel}`.").replace("loom.", f"`{db}`.")
            ch_client.command(sql)
    _refresh_views(ch_client, db, tel, again=False)


def _refresh_views(ch_client: Any, db: str, tel: str, *, again: bool = True, but: str = "") -> None:
    for home, views in _LEDGER_VIEWS.items():
        for view in (v for v in views if v != but):
            name = f"`{tel if home == 'loom_telemetry' else db}`.{view}"
            if again:
                ch_client.command(f"SYSTEM REFRESH VIEW {name}")
            ch_client.command(f"SYSTEM WAIT VIEW {name}")


def _paid_requests(ch_client: Any, table: str, *taken: datetime) -> None:
    """A paid request row of acme taken at each of `taken`, as ClickHouse stamps it."""
    ch_client.insert(
        table,
        [
            [at, at, "acme", "n", "a", "memory.get", uuid.uuid4().hex, "http", "read", "ok",
             True, 20, 100, "request", 0.5]
            for at in taken
        ],
        column_names=["ts", "ingested_at", "org", "namespace", "agent", "operation",
                      "request_id", "transport", "slo_class", "status_class", "success",
                      "latency_ms", "budget_ms", "kind", "upstream_cost_usd"],
    )  # fmt: skip


def test_a_last_pass_waits_until_each_ledger_roll_up_folded_the_newest_row(
    ch_client: Any, ledger: tuple[move_ch.Endpoint, str]
) -> None:
    """The source stopped with its roll-ups behind: a refresh folds an hour past the first
    row it has not, so the views made over a ledger whose first row was taken three hours
    ago fold to two hours ago, short of the newest row. The wait names each view and lasts
    until a refresh folds the rest."""
    source, tel = ledger
    now = ch_client.query("SELECT now64(3)").result_rows[0][0].replace(tzinfo=UTC)
    _paid_requests(
        ch_client, f"{source.database}.agent_events", now - timedelta(hours=3),
        now - timedelta(minutes=30),
    )  # fmt: skip
    _paid_requests(
        ch_client, f"{source.database}.agent_events_private", now - timedelta(minutes=20)
    )
    _make_views(ch_client, source.database, tel)
    src = move_ch.connect(source)
    said: list[str] = []
    # No time to wait: every view is named.
    behind = move_ch.settle_ledger(src, source.database, said.append, telemetry=tel, timeout_s=0)
    assert behind == sorted(view for views in _LEDGER_VIEWS.values() for view in views)
    assert said[0].startswith("  waiting for the source's ledger roll-ups to fold its last rows")
    # The cost view stalled while the others refresh each poll: their marks rise past the
    # newest row and on, the cost view's stays, and the wait runs out naming it.
    behind = move_ch.settle_ledger(
        src,
        source.database,
        said.append,
        telemetry=tel,
        timeout_s=8,
        sleep=lambda _: _refresh_views(
            ch_client, source.database, tel, but="agent_cost_rollup_refresh"
        ),
    )
    assert behind == ["agent_cost_rollup_refresh"]
    refreshes: list[float] = []

    def refresh(_: float) -> None:
        refreshes.append(_)
        _refresh_views(ch_client, source.database, tel)

    assert (
        move_ch.settle_ledger(src, source.database, said.append, telemetry=tel, sleep=refresh) == []
    )
    assert len(refreshes) == 1
    # Each mark the wait read is its view's own: every ledger row folded, once, the spend
    # and SLI views' too through the refreshes they ran alone.
    rolled = src.query(
        f"SELECT (SELECT countMerge(ops_state) FROM `{source.database}`.agent_cost_rollup_daily "
        f"WHERE org = 'acme'), (SELECT sum(cost_usd) FROM `{source.database}`.agent_spend_hourly "
        f"WHERE org = 'acme' AND scope = 'n'), (SELECT sum(requests) FROM `{tel}`.sli_minute "
        "WHERE org = 'acme')"
    ).result_rows[0]
    assert (rolled[0], float(rolled[1]), rolled[2]) == (3, 1.5, 2)


def test_a_roll_up_refreshed_before_the_source_s_last_postgres_beat_is_behind(
    ch_client: Any, ledger: tuple[move_ch.Endpoint, str]
) -> None:
    """Under the Postgres authority the source's processes beat in its Postgres: a view
    that refreshed after the last beat its ClickHouse holds but before the one its
    Postgres holds is still behind."""
    source, tel = ledger
    db = source.database
    ch_client.command(
        f"CREATE TABLE `{db}`.instances (heartbeat_at DateTime64(3)) "
        "ENGINE = MergeTree ORDER BY tuple()"
    )
    now = ch_client.query("SELECT now64(3)").result_rows[0][0].replace(tzinfo=UTC)
    ch_client.insert(f"{db}.instances", [[now - timedelta(hours=2)]], column_names=["heartbeat_at"])
    _make_views(ch_client, db, tel)
    src = move_ch.connect(source)
    assert move_ch.unsettled_views(src, db, tel) == []
    beat = int((now + timedelta(hours=1)).timestamp() * 1000)
    views = sorted(view for views in _LEDGER_VIEWS.values() for view in views)
    assert move_ch.unsettled_views(src, db, tel, beat) == views


def test_the_stop_check_names_each_process_that_beat_in_the_window_and_did_not_stop(
    ch_client: Any,
) -> None:
    """The processes a move's or an absorb's stop check names on a ClickHouse source: a
    stopped row and one that beat before the window are not among them."""
    db = f"it_instances_{uuid.uuid4().hex[:12]}"
    ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": db})
    try:
        # This build's columns on a MergeTree: a KeeperMap would share the live table's path.
        ch_client.command(
            f"CREATE TABLE `{db}`.instances AS loom.instances "
            "ENGINE = MergeTree ORDER BY instance_id"
        )
        now = ch_client.query("SELECT now64(3)").result_rows[0][0].replace(tzinfo=UTC)
        ch_client.insert(
            f"{db}.instances",
            [
                ["b", "h2", "blue", "abc", 0, now],
                ["g", "h1", "green", "abc", 0, now - timedelta(seconds=5)],
                ["s", "h1", "stopped", "abc", 1, now],
                ["o", "h3", "stale", "old", 0, now - timedelta(minutes=10)],
            ],
            column_names=[
                "instance_id",
                "host",
                "label",
                "build_commit",
                "stopped",
                "heartbeat_at",
            ],
        )
        assert move_ch.live_processes(move_ch.connect(_endpoint(db)), db, 30) == [
            ("h1", "green", "abc"),
            ("h2", "blue", "abc"),
        ]
    finally:
        ch_client.command("DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": db})


def test_a_staging_copy_that_merged_on_arrival_passes_only_as_the_source_reads(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """A staging copy of a collapsing table folds one key's rows as its INSERT writes them,
    so it holds fewer rows than the source: it passes when a read with FINAL sees the row
    the source's engine keeps, and not when it holds an older version of the same count."""
    there, here = stores
    c = SimpleNamespace(source=move_ch.connect(there), target=move_ch.connect(here))
    c.source.command(f"SYSTEM STOP MERGES `{there.database}`.tied")
    for v, version in (("a", 1), ("b", 2)):  # a part each: the source's FINAL keeps b
        c.source.command(
            f"INSERT INTO `{there.database}`.tied VALUES ('key', '{v}', {version}, '2026-12-01')",
            settings={"async_insert": 0},
        )
    table = move_ch.inventory(c.source, there.database)["tied"]
    options = move_ch.CopyOptions(move_id="it", run_id=uuid.uuid4().hex[:8])
    c.target.command(f"CREATE TABLE `{here.database}`.tied_staged AS `{here.database}`.tied")

    def staged(*rows: str) -> tuple[str | None, str | None]:
        c.target.command(f"TRUNCATE TABLE `{here.database}`.tied_staged")
        c.target.command(
            f"INSERT INTO `{here.database}`.tied_staged VALUES {', '.join(rows)}",
            settings={"async_insert": 0, "optimize_on_insert": 1},
        )
        _, problem, note = move_ch._check_staged(
            c, there, here, table, "tied_staged", "202612", options
        )
        return problem, note

    a, b = "('key', 'a', 1, '2026-12-01')", "('key', 'b', 2, '2026-12-01')"
    assert staged(a, b) == (None, "partition 202612 merged on arrival; what FINAL reads agrees")
    problem, _ = staged(a)
    assert "partition 202612: the copy reads 1 rows with FINAL" in str(problem)
