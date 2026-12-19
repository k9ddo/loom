"""A move's copy on a real server (`server/cli/move_ch.py`). Of one key's rows in several
unmerged source parts, a collapsing engine keeps the one their block order decides: the
last without a version or at a version tie, and `anyLast`. The copy keeps that row too,
whatever order a read on several threads would deliver the parts in, and its check reads
the copy with FINAL. The SLI roll-up's database beside the schema is copied with it.

Databases of their own on the test's ClickHouse stand for the source and the target; each
is dropped after."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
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
