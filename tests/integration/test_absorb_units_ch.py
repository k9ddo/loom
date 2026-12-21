"""An absorb's ClickHouse units on a real server (`server/cli/consolidate_ch.py`). After the
Postgres copy committed and the orgs are served here, a merge on the source changes its
parts and its tally and is no write, nor are another org's rows, an insert of the orgs'
there is one, and a late table lands beside what this deployment wrote of the orgs since,
once, whatever merged here since its attach. Before it, a lightweight update on the
source copies its partition again. An aggregate state is judged by its result: a row
folded into a key with something new is a write, before the commit and after it. A table
partitioned on the source alone is one unit over the partitions of the orgs' rows. Of one
key's rows in several unmerged source parts, the copy keeps the one the source's engine
keeps, and a bot is judged by the version it keeps. The orgs' minutes of the SLI roll-up
beside the schema land in every pass, and this deployment folds none of the ledger rows
an absorb copies. A staging copy that merged on arrival passes only when a read with
FINAL sees what the source's does. A first pass refuses orgs with rows here in any table
it copies.

Databases of their own on the test's ClickHouse stand for the source's and this
deployment's; each is dropped after."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import date, datetime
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
            # A table whose engine keeps, of one key's rows, the last one written.
            ch_client.command(
                f"CREATE TABLE `{name}`.unversioned (org String, k String, version UInt64, "
                "at Date) ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(at) ORDER BY (org, k)"
            )
            # A roll-up of the shape memory_exposure_breadth_hourly keeps: one exact set per key.
            ch_client.command(
                f"CREATE TABLE `{name}`.exposure (org String, k String, "
                "keys AggregateFunction(uniqExact, String), at Date) "
                "ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(at) ORDER BY (org, k)"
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


def _fold(endpoint: move_ch.Endpoint, org: str, k: str, *keys: str) -> None:
    """One roll-up row of `keys` under (org, k), as a refresh appends it."""
    move_ch.connect(endpoint).command(
        f"INSERT INTO `{endpoint.database}`.exposure SELECT org, k, uniqExactState(key), "
        "toDate('2026-12-01') FROM values('org String, k String, key String', "
        + ", ".join(f"('{org}', '{k}', '{key}')" for key in keys)
        + ") GROUP BY org, k",
        settings={"async_insert": 0},
    )


def _distinct(endpoint: move_ch.Endpoint) -> list[tuple[Any, ...]]:
    """Each key's distinct members as a read counts them."""
    return [
        tuple(r)
        for r in move_ch.connect(endpoint)
        .query(
            f"SELECT org, k, uniqExactMerge(keys) FROM `{endpoint.database}`.exposure "
            "GROUP BY org, k ORDER BY org, k"
        )
        .result_rows
    ]


def _absorb(
    there: move_ch.Endpoint,
    here: move_ch.Endpoint,
    table: str,
    *,
    committed: bool,
    columns: str = "org, k, version",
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
            f"SELECT {columns} FROM `{here.database}`.`{table}` ORDER BY {columns}"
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


def test_a_late_table_lands_once_whatever_merged_here_since_its_attach(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """A merge here after the attach drops a version the source kept unmerged and a copied
    row this deployment wrote over since, and sums the source's unmerged change counts,
    which this deployment does not write under the Postgres authority: a run that stopped
    between the attach and the record lands none of them again."""
    there, here = stores
    for side in (there, here):
        move_ch.connect(side).command(
            f"CREATE TABLE `{side.database}`.acl_versions (org String, k String, "
            "version UInt64, at Date) ENGINE = SummingMergeTree(version) "
            "PARTITION BY toYYYYMM(at) ORDER BY (org, k)"
        )
    _insert(there, "sso_links", ("acme", "ada", 1))
    _insert(there, "sso_links", ("acme", "ada", 2), ("acme", "bob", 1))
    _insert(there, "acl_versions", ("acme", "grants", 1))
    _insert(there, "acl_versions", ("acme", "grants", 1))
    assert _absorb(there, here, "sso_links", committed=True) == [
        ("acme", "ada", 1),
        ("acme", "ada", 2),
        ("acme", "bob", 1),
    ]
    assert _absorb(there, here, "acl_versions", committed=True) == [
        ("acme", "grants", 1),
        ("acme", "grants", 1),
    ]
    _insert(here, "sso_links", ("acme", "bob", 7))
    dst = move_ch.connect(here)
    for table in ("sso_links", "acl_versions"):
        dst.command(f"OPTIMIZE TABLE `{here.database}`.{table} FINAL")
    dst.command(f"TRUNCATE TABLE `{here.database}`.move_partitions")
    assert _absorb(there, here, "sso_links", committed=True) == [
        ("acme", "ada", 2),
        ("acme", "bob", 7),
    ]
    assert _absorb(there, here, "acl_versions", committed=True) == [("acme", "grants", 2)]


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


def test_a_table_partitioned_on_the_source_alone_is_one_unit_over_the_orgs_partitions(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """A deployment moved to Postgres keeps a tenant table's partition per org, which one
    created under Postgres lacks (`server/core/schema/partition_layout.py`): the table is
    one unit, over the source partitions that hold the orgs' rows. Another org's write
    changes neither its record nor the part set its read is checked by; an insert of the
    orgs' rows after the commit refuses."""
    there, here = stores
    for side, key in ((there, "PARTITION BY org "), (here, "")):
        move_ch.connect(side).command(
            f"CREATE TABLE `{side.database}`.tenants (org String, k String, version UInt64, "
            f"at Date) ENGINE = ReplacingMergeTree(version) {key}ORDER BY (org, k)"
        )
    _insert(there, "tenants", ("acme", "k1", 1), ("initech", "k1", 1))
    copied = _absorb(there, here, "tenants", committed=False)
    assert copied == [("acme", "k1", 1)]
    src, dst = move_ch.connect(there), move_ch.connect(here)
    (acme,) = cc._org_partitions(src, there.database, "tenants", ORGS)

    def marked() -> list[str]:
        ((key, done),) = cc.recorded(dst, here.database, "absorb:it:*").items()
        assert key == ("tenants", move_ch.WHOLE)
        return [m.rsplit(":", 1)[0] for m in done.parts.split("/")[2].split(",")]

    assert marked() == [acme]
    a = cc.Absorb(there, here, ORGS, "probe", "absorb:it:*", None)
    source = move_ch.inventory(src, there.database)["tenants"]
    unit = cc._Unit(a, src, dst, source, move_ch.inventory(dst, here.database)["tenants"], None)
    assert not unit.by_partition
    read = unit._source_parts(None)
    _insert(there, "tenants", ("initech", "k2", 1))
    assert unit._source_parts(None) == read
    assert _absorb(there, here, "tenants", committed=True) == copied
    assert marked() == [acme]
    _insert(there, "tenants", ("acme", "k2", 1))
    with pytest.raises(cc.Diverged, match="tenants: the source's rows of these orgs"):
        _absorb(there, here, "tenants", committed=True)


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


def test_a_row_folded_into_a_key_and_merged_on_the_source_copies_its_unit_again(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    _fold(there, "acme", "k1", "a")
    _absorb(there, here, "exposure", committed=False, columns="org, k")
    assert _distinct(here) == [("acme", "k1", 1)]
    # The source reads one more key under k1; merged, its row count and every column but
    # the state read as recorded.
    _fold(there, "acme", "k1", "b")
    move_ch.connect(there).command(f"OPTIMIZE TABLE `{there.database}`.exposure FINAL")
    _absorb(there, here, "exposure", committed=False, columns="org, k")
    assert _distinct(here) == _distinct(there) == [("acme", "k1", 2)]


def test_a_roll_up_unit_after_the_commit_stands_through_a_merge_and_refuses_a_new_key(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    _fold(there, "acme", "k1", "a")
    _fold(there, "acme", "k1", "a", "b")
    _absorb(there, here, "exposure", committed=False, columns="org, k")
    # The views' org '' marks and a merge, as a stopped source's roll-ups take them.
    _fold(there, "", "mark", "x")
    move_ch.connect(there).command(f"OPTIMIZE TABLE `{there.database}`.exposure FINAL")
    _absorb(there, here, "exposure", committed=True, columns="org, k")
    assert _distinct(here) == [("acme", "k1", 2)]
    # A key already counted changes nothing a read sees; a new one is a write.
    _fold(there, "acme", "k1", "b")
    _absorb(there, here, "exposure", committed=True, columns="org, k")
    _fold(there, "acme", "k1", "c")
    with pytest.raises(cc.Diverged, match="exposure: the source's rows of these orgs"):
        _absorb(there, here, "exposure", committed=True, columns="org, k")


def test_a_key_in_several_unmerged_source_parts_lands_as_the_source_reads_it(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    there, here = stores
    src = move_ch.connect(there)
    src.command(f"SYSTEM STOP MERGES `{there.database}`.unversioned")
    # Each version of the key in a part of its own beside enough other keys of the org that
    # a read on several threads interleaves the parts.
    for version in range(1, 5):
        src.command(
            f"INSERT INTO `{there.database}`.unversioned SELECT 'acme', 'f' || toString(number) "
            f"|| '-{version}', 0, toDate('2026-12-01') FROM numbers(20000) "
            f"UNION ALL SELECT 'acme', 'k1', {version}, toDate('2026-12-01')",
            settings={"async_insert": 0, "optimize_on_insert": 0},
        )
    _absorb(there, here, "unversioned", committed=False)
    read = "SELECT version FROM `{db}`.unversioned FINAL WHERE org = 'acme' AND k = 'k1'"
    assert src.query(read.format(db=there.database)).result_rows == [(4,)]
    assert move_ch.connect(here).query(read.format(db=here.database)).result_rows == [(4,)]


def test_a_bot_is_judged_by_its_latest_version_on_the_source(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """Of one bot's rows in unmerged source parts, the filter keeps a name by the version a
    read with FINAL keeps: a bot since made a platform admin, or moved to another org, is
    not copied, and the copy reads as the source with FINAL; one since made no admin is,
    at that version. A name another org's bot holds here stays behind."""
    there, here = stores
    cols = ["name", "org", "platform_admin", "version"]
    for e in stores:
        move_ch.connect(e).command(
            f"CREATE TABLE `{e.database}`.{cc.BOTS} (name String, org String, "
            "platform_admin UInt8, version UInt64) ENGINE = ReplacingMergeTree(version) "
            "ORDER BY name"
        )
    src, dst = move_ch.connect(there), move_ch.connect(here)
    for table, rows in (
        (there, [("ci", "acme", 0, 1), ("moved", "acme", 0, 1), ("admin", "acme", 1, 1)]),
        (there, [("ci", "acme", 1, 2), ("moved", "other", 0, 2), ("admin", "acme", 0, 2)]),
        (there, [("kept", "acme", 0, 1), ("taken", "acme", 0, 1)]),
        (here, [("taken", "globex", 0, 1)]),
    ):
        move_ch.connect(table).insert(
            f"{table.database}.{cc.BOTS}", rows, column_names=cols, settings={"async_insert": 0}
        )
    parts = f"SELECT count() FROM system.parts WHERE database = '{there.database}' AND active"
    assert src.query(f"{parts} AND table = '{cc.BOTS}'").result_rows == [(3,)]
    a = cc.Absorb(there, here, ORGS, uuid.uuid4().hex[:8], "absorb:it:*", None, progress=print)
    a.filters[cc.BOTS] = cc.bot_filter(there.database, ORGS, cc.held_bots(dst, here.database, ORGS))
    source = move_ch.inventory(src, there.database)[cc.BOTS]
    target = move_ch.inventory(dst, here.database)[cc.BOTS]
    tr = cc.TableReport(cc.BOTS)
    cc._Unit(a, src, dst, source, target, None).absorb({}, tr)
    assert tr.rows == 2
    assert dst.query(
        f"SELECT {', '.join(cols)} FROM `{here.database}`.{cc.BOTS} FINAL ORDER BY name"
    ).result_rows == [("admin", "acme", 0, 2), ("kept", "acme", 0, 1), ("taken", "globex", 0, 1)]


@pytest.fixture
def with_telemetry(
    ch_client: Any, stores: tuple[move_ch.Endpoint, move_ch.Endpoint]
) -> Iterator[tuple[move_ch.Endpoint, move_ch.Endpoint]]:
    """Each store with a ledger and, in a database of its own, an SLI roll-up whose view
    folds the ledger's rows taken past its mark, as `sli_minute_refresh` does; the view
    refreshes when a test says so."""
    names = [f"{e.database}_sli" for e in stores]
    try:
        for store, name in zip(stores, names, strict=True):
            ch_client.command(
                f"CREATE TABLE `{store.database}`.agent_events (org String, ts DateTime64(3), "
                "ingested_at DateTime64(3) DEFAULT now64(3)) ENGINE = MergeTree "
                "PARTITION BY toYYYYMM(ts) ORDER BY (org, ts)"
            )
            ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
            ch_client.command(f"CREATE TABLE `{name}`.sli_minute AS loom_telemetry.sli_minute")
            # Each refresh folds the rows taken since the last one's mark and appends its
            # own, of org '': the first refresh runs as the view is created.
            ch_client.command(
                f"CREATE MATERIALIZED VIEW `{name}`.sli_minute_refresh REFRESH EVERY 1 YEAR "
                f"APPEND TO `{name}`.sli_minute AS WITH (SELECT max(ingested_hwm) FROM "
                f"`{name}`.sli_minute WHERE slo_class = '') AS folded, now64(3) AS fold_to "
                "SELECT toStartOfMinute(ts) AS minute, 'interactive' AS slo_class, org, "
                "count() AS requests, fold_to AS ingested_hwm "
                f"FROM `{store.database}`.agent_events "
                "WHERE ingested_at > ifNull(folded, toDateTime64(0, 3)) AND ingested_at <= fold_to "
                "GROUP BY minute, org UNION ALL SELECT toStartOfMinute(now()) AS minute, "
                "'' AS slo_class, '' AS org, toUInt64(0) AS requests, now64(3) AS ingested_hwm"
            )
            ch_client.command(f"SYSTEM WAIT VIEW `{name}`.sli_minute_refresh")
        yield stores
    finally:
        for name in names:
            ch_client.command(
                "DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name}
            )


def _minute(endpoint: move_ch.Endpoint, org: str, slo_class: str, days: int) -> None:
    """One roll-up row of `org`, `days` old, as a refresh appends it; slo_class '' with org
    '' is a refresh's mark."""
    move_ch.connect(endpoint).command(
        f"INSERT INTO `{endpoint.database}_sli`.sli_minute (minute, slo_class, operation, org, "
        "requests, latency, ingested_hwm) SELECT toStartOfMinute(now() - toIntervalDay("
        f"{days})), '{slo_class}', '', '{org}', 3, "
        "quantilesTDigestState(0.5, 0.95, 0.99)(toUInt32(number)), now64(3) - toIntervalDay("
        f"{days}) FROM numbers(3)",
        settings={"async_insert": 0},
    )


def _minutes(endpoint: move_ch.Endpoint) -> list[tuple[Any, ...]]:
    """The roll-up's rows; a refresh's mark holds no latency, whose quantiles read NaN, so
    they are compared as text."""
    return [
        tuple(r)
        for r in move_ch.connect(endpoint)
        .query(
            "SELECT org, slo_class, minute, requests, toString(finalizeAggregation(latency)), "
            "ingested_hwm "
            f"FROM `{endpoint.database}_sli`.sli_minute FINAL ORDER BY org, slo_class, minute"
        )
        .result_rows
    ]


def _absorb_telemetry(a: cc.Absorb) -> cc.AbsorbReport | None:
    """`consolidate_ch.absorb_telemetry` with each side's roll-up database as the absorb's
    checks find it."""
    theirs = move_ch.telemetry_database(move_ch.connect(a.source), a.source.database)
    ours = move_ch.telemetry_database(move_ch.connect(a.target), a.target.database)
    assert theirs is not None and ours is not None
    assert (theirs, ours) == (f"{a.source.database}_sli", f"{a.target.database}_sli")
    return cc.absorb_telemetry(a, (theirs, ours))


def _refresh(endpoint: move_ch.Endpoint) -> None:
    view = f"`{endpoint.database}_sli`.sli_minute_refresh"
    client = move_ch.connect(endpoint)
    client.command(f"SYSTEM REFRESH VIEW {view}")
    client.command(f"SYSTEM WAIT VIEW {view}")


def test_the_orgs_minutes_of_the_sli_roll_up_land_in_every_pass(
    with_telemetry: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """Older than the ledger's 31 days a refold reads, a minute is held by the roll-up alone.
    A pass while the source serves copies the orgs' minutes, the source's mark, of org '',
    staying behind; a later pass finds them recorded, after the Postgres copy too, from
    when a minute the source took since is its write."""
    there, here = with_telemetry
    for days in (200, 1):
        _minute(there, "acme", "interactive", days)
        _minute(there, "globex", "interactive", days)
    _minute(there, "", "", 0)
    _minute(here, "initech", "interactive", 1)
    ours = _minutes(here)

    def run(final: bool, committed: bool = False) -> cc.AbsorbReport | None:
        a = cc.Absorb(there, here, ORGS, uuid.uuid4().hex[:8], "absorb:it:*", None, final=final)
        a.committed = committed
        a.progress = print
        return _absorb_telemetry(a)

    acme = [r for r in _minutes(there) if r[0] == "acme"]
    report = run(final=False)
    assert report is not None and report.rows == 2
    assert _minutes(here) == sorted([*ours, *acme])
    done = cc.recorded(move_ch.connect(here), here.database, "absorb:it:*")
    assert {t for t, _ in done} == {"loom_telemetry.sli_minute"}
    for committed in (False, True):
        again = run(final=True, committed=committed)
        assert again is not None and again.rows == 0
    _minute(there, "acme", "interactive", 1)
    with pytest.raises(cc.Diverged, match=r"loom_telemetry\.sli_minute"):
        run(final=True, committed=True)
    assert _minutes(here) == sorted([*ours, *acme])


def test_this_deployment_folds_none_of_the_ledger_rows_an_absorb_copies(
    with_telemetry: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """The source took the orgs' last requests after this deployment's mark: copied as
    taken, this deployment's next refresh would fold them beside the source's minutes of
    them. Each copied row is taken at the epoch (`RESET`), so the source's minutes stay
    their only fold here."""
    there, here = with_telemetry
    src, dst = move_ch.connect(there), move_ch.connect(here)
    src.command(
        f"INSERT INTO `{there.database}`.agent_events (org, ts) "
        "SELECT 'acme', now64(3) - toIntervalSecond(number) FROM numbers(5)",
        settings={"async_insert": 0},
    )
    _refresh(there)
    acme = [r for r in _minutes(there) if r[0] == "acme"]
    assert sum(r[3] for r in acme) == 5
    a = cc.Absorb(there, here, ORGS, uuid.uuid4().hex[:8], "absorb:it:*", None, progress=print)
    tr = cc.TableReport("agent_events")
    source = move_ch.inventory(src, there.database)["agent_events"]
    target = move_ch.inventory(dst, here.database)["agent_events"]
    cc._Unit(a, src, dst, source, target, None).absorb({}, tr)
    assert tr.rows == 5
    assert dst.query(
        f"SELECT count(), max(ingested_at) FROM `{here.database}`.agent_events"
    ).result_rows == [(5, datetime(1970, 1, 1))]
    assert _absorb_telemetry(a) is not None
    _refresh(here)
    got = [r for r in _minutes(here) if r[0] == "acme"]
    assert [r[:4] for r in got] == [r[:4] for r in acme]


def test_a_first_pass_refuses_orgs_with_rows_here_in_any_table_it_copies(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """A pass deletes the orgs' rows in each unit it copies until the Postgres copy commits,
    so a first pass refuses an org with rows here in any table it copies, not only an
    account, namespace or memory: a ledger row of a token minted here for it, say. A later
    pass of the same absorb reads its own copies there."""
    from server.cli import instance_absorb as ia

    there, here = stores
    dst = move_ch.connect(here)
    ia._target_checks(dst, here.database, None, ORGS, False)
    _insert(here, "memory_events", ("acme", "k1", 1), ("globex", "k2", 1))
    _insert(here, "retained", ("acme", "k1", 1), ("acme", "k2", 1))
    assert cc.held_orgs(dst, here.database, ORGS) == {}
    assert cc.held_rows(dst, here.database, ORGS) == {
        "memory_events": {"acme": 1},
        "retained": {"acme": 2},
    }
    with pytest.raises(
        ia.AbsorbRefused, match=r"holds rows of acme \(memory_events 1, retained 2\), though"
    ):
        ia._target_checks(dst, here.database, None, ORGS, False)
    ia._target_checks(dst, here.database, None, ORGS, True)
    # The SLI roll-up's database beside this deployment's: a first pass deletes there too.
    move_ch.connect(here).command(f"TRUNCATE TABLE `{here.database}`.memory_events")
    move_ch.connect(here).command(f"TRUNCATE TABLE `{here.database}`.retained")
    ia._target_checks(dst, here.database, there.database, ORGS, False)
    _insert(there, "sso_links", ("acme", "k1", 1))
    with pytest.raises(ia.AbsorbRefused, match=rf"acme \({there.database}\.sso_links 1\)"):
        ia._target_checks(dst, here.database, there.database, ORGS, False)


def test_the_absorbs_begun_from_a_source_are_read_by_their_record_key(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """`begun_absorbs` reads the orgs record of each absorb from one source, as its last
    pass wrote it, and no other source's or record's: what a pass of every org the source
    holds asks before it would copy an org of one again."""
    _, here = stores
    dst = move_ch.connect(here)
    assert cc.begun_absorbs(dst, here.database, "absorb:d1:") == {}
    cc.record_orgs(dst, here.database, "absorb:d1:acme", ["acme"])
    cc.record_orgs(dst, here.database, "absorb:d1:beta,gamma", ["gamma", "beta"])
    cc.record_orgs(dst, here.database, "absorb:d10:acme", ["acme"])
    cc.record_orgs(dst, here.database, "absorb:d1:acme", [])  # acme left the source since
    dst.insert(
        f"{here.database}.move_partitions",
        [["absorb:d1:zeta", "memory_events", "202601", "p1", 3, 7, datetime.now()]],
        column_names=[
            "move_id",
            "table_name",
            "partition_id",
            "source_parts",
            "rows",
            "checksum",
            "copied_at",
        ],
    )
    assert cc.begun_absorbs(dst, here.database, "absorb:d1:") == {
        "absorb:d1:acme": [],
        "absorb:d1:beta,gamma": ["beta", "gamma"],
    }


def test_an_absorb_copies_the_org_tables_but_the_grants_to_sql_users(
    ch_client: Any, stores: tuple[move_ch.Endpoint, move_ch.Endpoint]
) -> None:
    """A grant names a ClickHouse user, which this deployment's ClickHouse may hold under the
    same name for someone else, so the absorb's tables leave `sql_access` out."""
    there, _ = stores
    for table in ("sql_access", "namespaces"):
        ch_client.command(f"CREATE TABLE `{there.database}`.{table} AS loom.{table}")
    tables = cc.org_tables(move_ch.connect(there), there.database)
    assert "namespaces" in tables and "sql_access" not in tables


def test_a_staging_copy_that_merged_on_arrival_passes_only_as_the_source_reads(
    stores: tuple[move_ch.Endpoint, move_ch.Endpoint],
) -> None:
    """A staging copy of a collapsing table folds one key's rows as its INSERT writes them,
    so it holds fewer rows than the source: it passes when a read with FINAL sees the row
    the source's engine keeps, and not when it holds an older version of the same count."""
    there, here = stores
    src, dst = move_ch.connect(there), move_ch.connect(here)
    src.command(f"SYSTEM STOP MERGES `{there.database}`.memory_events")
    for version in (1, 2):  # a part each: the source's FINAL keeps version 2
        _insert(there, "memory_events", ("acme", "k1", version))
    a = cc.Absorb(there, here, ORGS, uuid.uuid4().hex[:8], "absorb:it:*", None, progress=print)
    tables = [
        move_ch.inventory(c, e.database)["memory_events"] for c, e in ((src, there), (dst, here))
    ]
    unit = cc._Unit(a, src, dst, *tables, None)
    pid = "202612"
    ours, kept = unit._tally(pid), unit._kept(pid)
    staging = f"`{here.database}`.memory_events_staged"
    dst.command(f"CREATE TABLE {staging} AS `{here.database}`.memory_events")

    def staged(*versions: int) -> str | None:
        dst.command(f"TRUNCATE TABLE {staging}")
        rows = ", ".join(f"('acme', 'k1', {v}, '2026-12-01')" for v in versions)
        dst.command(
            f"INSERT INTO {staging} VALUES {rows}",
            settings={"async_insert": 0, "optimize_on_insert": 1},
        )
        return unit._staged_differs(pid, "memory_events_staged", ours, kept, ours[0])

    assert staged(1, 2) is None
    assert "the copy reads 1 of the orgs' rows with FINAL" in str(staged(1))
