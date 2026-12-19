"""An absorb's ClickHouse units on a real server (`server/cli/consolidate_ch.py`). After
the Postgres copy committed and the orgs are served here, a merge on the source changes its
parts and its tally and is no write, nor are another org's rows, an insert of the orgs'
there is one, and a late table lands beside what this deployment wrote of the orgs since,
once. Before it, a lightweight update on the source copies its partition again.

Two databases of their own on the test's ClickHouse stand for the source's and this
deployment's; each is dropped after."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import date
from typing import Any

import pytest

from server.cli import consolidate_ch as cc
from server.cli import move_ch
from server.core.ch_target import ch_secure
from server.settings import settings

ORGS = ["acme"]


def _address(database: str) -> move_ch.ServerAddress:
    return move_ch.ServerAddress(
        str(settings.ch_host),
        int(settings.ch_port),
        str(settings.ch_user),
        str(settings.ch_password),
        ch_secure(),
        database,
    )


@pytest.fixture
def stores(ch_client: Any) -> Iterator[tuple[move_ch.Endpoint, move_ch.Endpoint]]:
    names = [f"it_absorb_{side}_{uuid.uuid4().hex[:12]}" for side in ("there", "here")]
    try:
        for name in names:
            ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
            ch_client.command(f"CREATE TABLE `{name}`.move_partitions AS loom.move_partitions")
            for table in ("memory_events", "sso_links"):
                ch_client.command(
                    f"CREATE TABLE `{name}`.`{table}` (org String, k String, version UInt64, "
                    "at Date) ENGINE = ReplacingMergeTree(version) PARTITION BY toYYYYMM(at) "
                    "ORDER BY (org, k)"
                )
            # A table a lightweight update reaches, as retention's restamp updates eight.
            ch_client.command(
                f"CREATE TABLE `{name}`.retained (org String, k String, version UInt64, at Date) "
                "ENGINE = MergeTree PARTITION BY toYYYYMM(at) ORDER BY (org, k) "
                "SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1"
            )
        yield tuple(move_ch.server_endpoint(_address(n)) for n in names)  # type: ignore[misc]
    finally:
        for name in names:
            ch_client.command(
                "DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name}
            )


def _insert(endpoint: move_ch.Endpoint, table: str, *rows: tuple[str, str, int]) -> None:
    move_ch.connect(endpoint).insert(
        f"{endpoint.database}.{table}",
        [[org, k, v, date(2026, 12, 1)] for org, k, v in rows],
        column_names=["org", "k", "version", "at"],
        settings={"async_insert": 0},
    )


def _absorb(
    there: move_ch.Endpoint, here: move_ch.Endpoint, table: str, *, committed: bool
) -> list[tuple[Any, ...]]:
    """One unit pass of `table`; this deployment's rows of it after, sorted."""
    src, dst = move_ch.connect(there), move_ch.connect(here)
    a = cc.Absorb(there, here, ORGS, uuid.uuid4().hex[:8], "absorb:it:*", None, progress=print)
    a.committed = committed
    source = move_ch.inventory(src, there.database)[table]
    target = move_ch.inventory(dst, here.database)[table]
    done = cc.recorded(dst, here.database, a.absorb_id)
    unit = cc._Unit(a, src, dst, source, target, None)
    unit.absorb({p: d for (t, p), d in done.items() if t == table}, cc.TableReport(table))
    return sorted(
        tuple(r)
        for r in dst.query(
            f"SELECT org, k, version FROM `{here.database}`.`{table}` ORDER BY org, k, version"
        ).result_rows
    )


def test_a_merge_on_the_source_is_no_write_and_an_insert_there_is_one(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    _insert(there, "memory_events", ("acme", "k1", 1))
    _insert(there, "memory_events", ("acme", "k1", 2))
    copied = _absorb(there, here, "memory_events", committed=False)
    assert copied == [("acme", "k1", 1), ("acme", "k1", 2)]
    # A merge collapses the two versions: the source's parts and its tally change.
    move_ch.connect(there).command(f"OPTIMIZE TABLE `{there.database}`.memory_events FINAL")
    assert _absorb(there, here, "memory_events", committed=True) == copied
    # The unit was recorded again as it reads: a rerun reads it unchanged.
    assert _absorb(there, here, "memory_events", committed=True) == copied
    _insert(there, "memory_events", ("acme", "k2", 1))
    with pytest.raises(cc.Diverged, match="memory_events: the source's rows of these orgs"):
        _absorb(there, here, "memory_events", committed=True)


def test_a_late_table_lands_beside_what_this_deployment_wrote_since_the_commit_once(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    _insert(there, "sso_links", ("acme", "ada", 1), ("acme", "bob", 1))
    # A sign-in here between the commit and the sign-in links' unit.
    _insert(here, "sso_links", ("acme", "cy", 5))
    landed = [("acme", "ada", 1), ("acme", "bob", 1), ("acme", "cy", 5)]
    assert _absorb(there, here, "sso_links", committed=True) == landed
    # A run that stopped between the attach and the record lands nothing twice.
    move_ch.connect(here).command(f"TRUNCATE TABLE `{here.database}`.move_partitions")
    assert _absorb(there, here, "sso_links", committed=True) == landed


def test_another_orgs_rows_and_a_merge_on_the_source_after_the_commit_are_no_write_of_its_orgs(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    _insert(there, "memory_events", ("acme", "k1", 1))
    _insert(there, "memory_events", ("acme", "k1", 2))
    copied = _absorb(there, here, "memory_events", committed=False)
    # A stopped source's refreshable views append their org '' marks, raising the
    # partition's mark, and a merge collapses the org's two versions.
    _insert(there, "memory_events", ("", "mark", 1))
    move_ch.connect(there).command(f"OPTIMIZE TABLE `{there.database}`.memory_events FINAL")
    assert _absorb(there, here, "memory_events", committed=True) == copied
    _insert(there, "memory_events", ("acme", "k1", 3))
    with pytest.raises(cc.Diverged, match="memory_events: the source's rows of these orgs"):
        _absorb(there, here, "memory_events", committed=True)


def test_a_lightweight_update_on_the_source_copies_its_partition_again_before_the_commit(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    src = move_ch.connect(there)
    _insert(there, "retained", ("acme", "k1", 1))
    assert _absorb(there, here, "retained", committed=False) == [("acme", "k1", 1)]
    before = move_ch.partitions(src, there.database, "retained")
    src.command(f"UPDATE `{there.database}`.retained SET version = 7 WHERE org = 'acme'")
    after = move_ch.partitions(src, there.database, "retained")
    # The patch part is no partition of its own: it goes to the one it applies to.
    assert set(after) == set(before) == {"202612"}
    assert after["202612"].mark > before["202612"].mark
    assert after["202612"].parts != before["202612"].parts
    assert move_ch.readable_rows(src, there.database, "retained", after["202612"], "202612") == 1
    assert _absorb(there, here, "retained", committed=False) == [("acme", "k1", 7)]
