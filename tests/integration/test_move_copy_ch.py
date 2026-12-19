"""A move's copy on a real server (`server/cli/move_ch.py`). Of one key's rows in several
unmerged source parts, a collapsing engine keeps the one their block order decides: the
last without a version or at a version tie, and `anyLast`. The copy keeps that row too,
whatever order a read on several threads would deliver the parts in, and its check reads
the copy with FINAL.

Two databases of their own on the test's ClickHouse stand for the source and the target;
each is dropped after."""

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
