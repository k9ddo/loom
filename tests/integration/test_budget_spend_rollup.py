"""The hourly spend rollup on a real ClickHouse: `loom.agent_spend_hourly` plus the
ledger rows past its mark answer the cost caps' spend as the raw ledger does, in both
modes' statements, its view starts 25 hours back, a part the mark passed is measured as
missed spend, and a user erasure removes the user's rollup rows once the running refresh
has finished. Skips without LOOM_CH_HOST."""

from __future__ import annotations

import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from server.core.paths import MIGRATIONS_DIR
from tests.integration._eventually import eventually
from tests.integration._resources import unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")

_MIGRATION = MIGRATIONS_DIR / "170_agent_spend_hourly.sql"
_COLUMNS = ["ts", "ingested_at", "org", "namespace", "agent", "user_id", "session_id"]
_COLUMNS += ["operation", "request_id", "latency_ms", "upstream_cost_usd"]
# Where an absorb takes a copied ledger row (`consolidate_ch.RESET`).
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _private(sql: str, db: str) -> str:
    """`sql` over `db`'s copies of the ledger and the rollup."""
    for table in ("agent_events", "agent_spend_hourly"):
        sql = sql.replace(f"loom.{table}", f"{db}.{table}")
    return sql


def _private_rollup(ch_client: Any, db: str) -> None:
    """The migration's view over private copies of its tables, refreshed only when the
    test asks, so a test can stamp `ingested_at` itself."""
    view = _MIGRATION.read_text()
    view = view[view.index("CREATE MATERIALIZED VIEW") :].rstrip().rstrip(";")
    view = view.replace("REFRESH EVERY 1 MINUTE", "REFRESH EVERY 1 YEAR")
    view = view.replace("DEFINER = CURRENT_USER", "EMPTY DEFINER = CURRENT_USER")
    ch_client.command(f"CREATE DATABASE {db}")
    for table in ("agent_events", "agent_events_private", "agent_spend_hourly"):
        ch_client.command(f"CREATE TABLE {db}.{table} AS loom.{table}")
    ch_client.command(_private(view, db))


def _refresh(ch_client: Any, db: str) -> None:
    ch_client.command(f"SYSTEM REFRESH VIEW {db}.agent_spend_hourly_refresh")
    ch_client.command(f"SYSTEM WAIT VIEW {db}.agent_spend_hourly_refresh")


def _insert(ch_client: Any, table: str, rows: list[tuple]) -> None:
    """Rows of (ts, ingested_at, org, namespace, user_id, operation, cost)."""
    ch_client.insert(
        table,
        [[ts, at, org, ns, "a", uid, "-", op, uuid.uuid4().hex, 1, Decimal(str(cost))]
         for ts, at, org, ns, uid, op, cost in rows],
        column_names=_COLUMNS,
    )  # fmt: skip


def _server_now(ch_client: Any) -> datetime:
    return ch_client.query("SELECT now64(3)").result_rows[0][0].replace(tzinfo=UTC)


def _spend(
    ch_client: Any, db: str, ns: str, *, op: str = "", uid: str = "", postgres: bool = False
) -> tuple:
    """(spent, `op`'s spend, `uid`'s spend) of `ns`, read by the cost caps' statement: with
    `postgres`, the Postgres authority's, whose caps are the registry head's."""
    from server.observability.budget import _SPEND_SQL, spend_sql

    if postgres:
        sql, params = _SPEND_SQL, {"pairs": [("o", ns)], "read": [("o", ns)]}
    else:
        sql, params = spend_sql(with_users=True), {"pairs": [("o", ns)], "users": True}
    sql = _private(sql, db)
    spent = own = user = 0.0
    for r in ch_client.query(sql, parameters=params).named_results():
        if r["scope"] in ("n", "t"):
            spent += r["spent"]
            own += r["spent"] if r["operation"] == op else 0.0
        if r["scope"] in ("u", "t") and uid and r["user_id"] == uid:
            user += r["spent"]
    return spent, own, user


def _raw(ch_client: Any, db: str, ns: str, *, op: str = "", uid: str = "") -> tuple:
    """The same window, summed over the raw ledger."""
    cols = "ts, org, namespace, user_id, operation, upstream_cost_usd"
    rows = ch_client.query(
        f"SELECT sum(upstream_cost_usd), sumIf(upstream_cost_usd, operation = {{op:String}}), "
        f"sumIf(upstream_cost_usd, user_id = {{uid:String}} AND {{uid:String}} != '') "
        f"FROM (SELECT {cols} FROM {db}.agent_events UNION ALL "
        f"SELECT {cols} FROM {db}.agent_events_private) "
        "WHERE org = 'o' AND namespace = {ns:String} "
        "AND ts >= toStartOfHour(now() - INTERVAL 1 DAY)",
        parameters={"ns": ns, "op": op, "uid": uid},
    ).result_rows
    return tuple(float(v or 0) for v in rows[0])


def _rolled(ch_client: Any, db: str) -> list[tuple]:
    return ch_client.query(
        f"SELECT scope, user_id, operation, sum(cost_usd) FROM {db}.agent_spend_hourly "
        "WHERE scope != 'w' GROUP BY scope, user_id, operation ORDER BY scope, user_id, operation"
    ).result_rows


def _db() -> str:
    return f"spend_probe_{uuid.uuid4().hex[:8]}"


def test_the_rollup_plus_the_tail_reads_as_the_raw_ledger(ch_client: Any) -> None:
    db = _db()
    now = _server_now(ch_client)
    stamped = now - timedelta(minutes=5)
    try:
        _private_rollup(ch_client, db)
        _insert(ch_client, f"{db}.agent_events", [
            (now - timedelta(hours=2), stamped, "o", "n", "alice", "memory.ask", 0.5),
            (now - timedelta(hours=3), stamped, "o", "n", "-", "code.ask", 0.25),
            (now - timedelta(hours=1), stamped, "o", "n", "", "memory.ask", 0.125),
            # A delayed flush: an old `ts`, taken late, folded by when it was taken.
            (now - timedelta(hours=23), stamped, "o", "n", "bob", "code.ask", 0.0625),
            (now - timedelta(hours=1), stamped, "o", "n", "alice", "memory.ask", 0),
            (now - timedelta(hours=1), stamped, "o", "m", "alice", "code.ask", 2),
        ])  # fmt: skip
        _insert(ch_client, f"{db}.agent_events_private", [
            (now - timedelta(hours=1), stamped, "o", "n", "alice", "memory.ask", 1.0),
        ])  # fmt: skip
        _refresh(ch_client, db)
        # Each grouping set under its scope; a row that names no user has no user row.
        assert [r[:3] for r in _rolled(ch_client, db)] == [
            ("n", "", "code.ask"),
            ("n", "", "memory.ask"),
            ("u", "alice", ""),
            ("u", "bob", ""),
        ]
        for op, uid in (("memory.ask", "alice"), ("code.ask", "bob"), ("", "")):
            raw = _raw(ch_client, db, "n", op=op, uid=uid)
            assert _spend(ch_client, db, "n", op=op, uid=uid) == raw
            assert _spend(ch_client, db, "n", op=op, uid=uid, postgres=True) == raw
        assert _spend(ch_client, db, "n", op="memory.ask", uid="alice") == (1.9375, 1.625, 1.5)
        # Rows past the mark are read from the ledger, and only those.
        _insert(ch_client, f"{db}.agent_events", [
            (now, now, "o", "n", "alice", "memory.ask", 4),
            (now, now, "o", "n", "-", "code.ask", 8),
        ])  # fmt: skip
        for postgres in (False, True):
            assert _spend(ch_client, db, "n", op="memory.ask", uid="alice", postgres=postgres) == (
                13.9375,
                5.625,
                5.5,
            )
            assert _spend(ch_client, db, "m", uid="alice", postgres=postgres) == (2.0, 0.0, 2.0)
    finally:
        ch_client.command(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_an_empty_rollup_starts_25_hours_back_and_catches_up(ch_client: Any) -> None:
    db = _db()
    now = _server_now(ch_client)
    try:
        _private_rollup(ch_client, db)
        # One paid row every three hours of the last day, and one taken 26 hours ago,
        # before the floor: its `ts` is outside every read's window.
        rows = [(now - timedelta(hours=h), now - timedelta(hours=h), "o", "n", "", "x", 1)
                for h in range(1, 25, 3)]  # fmt: skip
        rows.append((now - timedelta(hours=26), now - timedelta(hours=26), "o", "n", "", "x", 64))
        _insert(ch_client, f"{db}.agent_events", rows)
        refreshes = 0
        while True:
            _refresh(ch_client, db)
            refreshes += 1
            lag = ch_client.query(
                f"SELECT dateDiff('second', max(ingested_hwm), now64(3)) "
                f"FROM {db}.agent_spend_hourly WHERE org = '' AND namespace = '' AND scope = 'w'"
            ).result_rows[0][0]
            if lag < 80 or refreshes > 30:
                break
        assert refreshes <= 25
        assert _rolled(ch_client, db) == [("n", "", "x", Decimal(len(rows) - 1))]
    finally:
        ch_client.command(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_a_part_the_mark_passed_is_measured_as_missed_spend(ch_client: Any) -> None:
    from server.observability.otel_probes import _SPEND_MISSED_SQL

    db = _db()
    missed_sql = _private(_SPEND_MISSED_SQL, db)
    stamped = _server_now(ch_client) - timedelta(minutes=5)
    try:
        _private_rollup(ch_client, db)
        _insert(ch_client, f"{db}.agent_events", [(stamped, stamped, "o", "n", "", "x", 1)])
        _refresh(ch_client, db)
        assert ch_client.query(missed_sql).result_rows[0][0] == 0
        # Visible only now, stamped before the mark: in neither the rollup nor the tail.
        _insert(ch_client, f"{db}.agent_events", [
            (stamped, stamped + timedelta(seconds=1), "o", "n", "", "x", 2),
            # Before the probe's three hours: not looked for.
            (stamped - timedelta(hours=4), stamped - timedelta(hours=4), "o", "n", "", "x", 4),
        ])  # fmt: skip
        _refresh(ch_client, db)
        assert ch_client.query(missed_sql).result_rows[0][0] == 2
        assert _spend(ch_client, db, "n") == (1.0, 0.0, 0.0)
        # An absorbed org's hour, copied with its ledger row at the epoch: each org is
        # compared apart, so its spend hides no miss of another org in that hour.
        _insert(ch_client, f"{db}.agent_events", [(stamped, _EPOCH, "p", "n", "", "x", 8)])
        ch_client.command(
            f"INSERT INTO {db}.agent_spend_hourly (org, namespace, scope, user_id, operation, "
            "hour, cost_usd, ingested_hwm) VALUES ('p', 'n', 'n', '', 'x', {hour:DateTime}, 8, "
            "{at:DateTime64(3)})",
            parameters={"hour": stamped.replace(minute=0, second=0, microsecond=0), "at": stamped},
        )
        assert ch_client.query(missed_sql).result_rows[0][0] == 2
    finally:
        ch_client.command(f"DROP DATABASE IF EXISTS {db} SYNC")


def test_the_migration_runs_again_as_a_no_op(ch_client: Any) -> None:
    for statement in _MIGRATION.read_text().split(";\n"):
        if statement.strip():
            ch_client.command(statement)
    assert (
        ch_client.query(
            "SELECT count() FROM system.tables WHERE database = 'loom' "
            "AND name IN ('agent_spend_hourly', 'agent_spend_hourly_refresh')"
        ).result_rows[0][0]
        == 2
    )


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    """The server's client, which the budget reads use."""
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


def _user_rows(ch_client: Any, org: str, scope: str) -> int:
    return ch_client.query(
        "SELECT count() FROM loom.agent_spend_hourly "
        "WHERE org = {org:String} AND scope = {scope:String}",
        parameters={"org": org, "scope": scope},
    ).result_rows[0][0]


def _rollup_row(ch_client: Any, org: str, scope: str, uid: str) -> None:
    ch_client.insert(
        "loom.agent_spend_hourly",
        [[org, "n", scope, uid, "", datetime.now(UTC).replace(minute=0, second=0, microsecond=0), Decimal(1),
          _server_now(ch_client)]],
        column_names=["org", "namespace", "scope", "user_id", "operation", "hour", "cost_usd",
                      "ingested_hwm"],
    )  # fmt: skip


def test_wait_view_returns_once_the_running_refresh_has_committed(ch_client: Any) -> None:
    """What the erasure step relies on: SYSTEM WAIT VIEW returns after the running
    refresh's rows are visible, and answers REFRESH_FAILED, with nothing running, when
    the latest refresh failed."""
    from server.erasure.store import steps_memory

    db = f"spend_wait_{uuid.uuid4().hex[:8]}"
    ch_client.command(f"CREATE DATABASE {db}")
    try:
        ch_client.command(f"CREATE TABLE {db}.dst (x UInt64) ENGINE = MergeTree ORDER BY x")
        ch_client.command(
            f"CREATE MATERIALIZED VIEW {db}.slow REFRESH EVERY 1 YEAR APPEND TO {db}.dst "
            "EMPTY AS SELECT number + sleepEachRow(1) AS x FROM numbers(2)"
        )
        ch_client.command(f"SYSTEM REFRESH VIEW {db}.slow")
        ch_client.command(f"SYSTEM WAIT VIEW {db}.slow")
        assert ch_client.query(f"SELECT count() FROM {db}.dst").result_rows[0][0] == 2
        ch_client.command(
            f"CREATE MATERIALIZED VIEW {db}.failing REFRESH EVERY 1 YEAR APPEND TO {db}.dst "
            "EMPTY AS SELECT throwIf(number = 0, 'refused') + number AS x FROM numbers(2)"
        )
        ch_client.command(f"SYSTEM REFRESH VIEW {db}.failing")
        with pytest.raises(Exception, match=f"Code: {steps_memory._REFRESH_FAILED}\\."):
            ch_client.command(f"SYSTEM WAIT VIEW {db}.failing")
        assert ch_client.query(f"SELECT count() FROM {db}.dst").result_rows[0][0] == 2
    finally:
        ch_client.command(f"DROP DATABASE {db}")


@pytest.mark.asyncio
async def test_a_user_erasure_removes_the_users_rollup_rows_and_keeps_the_namespaces(
    ch_client: Any, ch: Any
) -> None:
    """A refresh started just before the scrub folds the user's event under their id,
    and the step deletes that row with the user's other rows, without waiting for the
    next refresh. The namespace's rows stay. This refresh ends before the delete would
    run, so the wait for one still running is checked by the unit test, and WAIT VIEW
    itself by `test_wait_view_returns_once_the_running_refresh_has_committed`."""
    from server.erasure.store import steps_memory

    org = unique_org("spend-erase")
    now = _server_now(ch_client)
    _rollup_row(ch_client, org, "n", "")
    _rollup_row(ch_client, org, "u", "alice")
    # The view folds up to its start minus 70 s, so a refresh that started before this
    # read stops short of `at`. Reading it right before the insert leaves that one round
    # trip as the window for a scheduled refresh to pass `at` without the event.
    at = _server_now(ch_client) - timedelta(seconds=70) + timedelta(milliseconds=1)
    _insert(ch_client, "loom.agent_events", [(now, at, org, "n", "alice", "memory.ask", 1)])
    ch_client.command("SYSTEM REFRESH VIEW loom.agent_spend_hourly_refresh")
    started = time.monotonic()
    await steps_memory.scrub_events_by_user(org, "alice", ch=ch)
    assert time.monotonic() - started < 30
    # n == 2 shows the refresh folded the event; a fold after the scrub would have left
    # an `<erased>` u row, so u == 0 shows it folded under alice and the step removed it.
    assert _user_rows(ch_client, org, "u") == 0
    assert _user_rows(ch_client, org, "n") == 2


@pytest.mark.asyncio
async def test_another_processs_spend_refuses_once_the_entry_is_read_again(
    ch_client: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A paid row written straight into the ledger, as another process's spend, pushes
    the namespace over its cap: this process admits from its entry until it reads the
    namespace again, within the 2 s TTL plus a background read."""
    from server.observability import budget
    from server.settings import settings

    monkeypatch.setattr(settings, "budget_spend_cache_seconds", 2.0)
    org = unique_org("spend-cache")
    ch_client.insert(
        "loom.namespaces",
        [[org, "n", 1.0]],
        column_names=["org", "namespace", "daily_cost_cap_usd"],
    )
    now = _server_now(ch_client)
    _insert(ch_client, "loom.agent_events", [(now, now, org, "n", "alice", "memory.ask", 0.5)])
    assert await budget.namespace_over_cap(org, "n") is False
    _insert(ch_client, "loom.agent_events", [(now, now, org, "n", "-", "code.ask", 0.75)])
    assert await budget.namespace_over_cap(org, "n") is False  # this process's entry
    await eventually(
        lambda: budget.namespace_over_cap(org, "n"),
        # The TTL, the background read's gathering second, and a generous read allowance.
        max_wait=settings.budget_spend_cache_seconds + budget._GATHER_S + 10,
        interval=0.2,
        description="the other process's spend refuses",
    )
