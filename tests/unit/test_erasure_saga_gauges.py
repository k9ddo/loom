"""The gauges `LoomErasureBehind` reads: the erasure_recovery pass reads the live sagas
failed or in progress in one statement and publishes their counts and the oldest in-flight
saga's age, a zero for each scope type and state with none."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, get_args

import pytest

from server.erasure.api.erasure import ScopeType
from server.erasure.store import ledger
from server.erasure.workers import recovery
from server.observability import metrics_gauges
from server.workers import leader, pass_context

NOW = 1_000_000.0


class _Rows:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows, self.sent = rows, []

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sent.append(" ".join(sql.split()))
        return self.rows


async def test_one_statement_reads_the_live_sagas_by_scope_type_and_state() -> None:
    at = datetime(2026, 3, 4, 10, 0)
    ch = _Rows([{"scope_type": "namespace", "state": "failed", "n": 2, "oldest": at}])
    got = await ledger.saga_states(ch=ch)  # type: ignore[arg-type]
    assert got == [ledger.SagaState("namespace", "failed", 2, at.replace(tzinfo=UTC))]
    [sql] = ch.sent
    assert "FROM loom.erasure_requests FINAL" in sql
    assert "status IN ('failed', 'in_progress')" in sql and ledger.LIVE_LEDGER in sql
    assert sql.endswith("GROUP BY scope_type, state")


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    now = [NOW]
    monkeypatch.setattr(leader, "current", lambda: None)  # no lease: workers run anyway
    monkeypatch.setattr(metrics_gauges.time, "time", lambda: now[0])
    monkeypatch.setattr(metrics_gauges, "_erasure_sagas", {})
    monkeypatch.setattr(metrics_gauges, "_erasure_sagas_at", 0.0)
    return now


def _counts() -> dict[tuple[str, str], int]:
    return {
        (o.attributes["scope_type"], o.attributes["state"]): o.value
        for o in metrics_gauges._erasure_saga_counts(None)
    }


def _oldest() -> dict[str, float]:
    return {
        o.attributes["scope_type"]: o.value for o in metrics_gauges._erasure_oldest_in_flight(None)
    }


def test_a_failed_and_an_overdue_saga_each_set_their_gauge(clock: list[float]) -> None:
    assert _counts() == {} and _oldest() == {}  # no pass has read them
    metrics_gauges.set_erasure_sagas(
        [("namespace", "failed", 1, 60.0), ("user_id", "in_progress", 3, 90_000.0)]
    )
    counts = _counts()
    assert len(counts) == 10 and sum(counts.values()) == 4
    assert counts[("namespace", "failed")] == 1 and counts[("user_id", "in_progress")] == 3
    clock[0] += 600  # aged since the pass read it
    assert _oldest() == {
        "user_id": 90_600.0,
        "namespace": 0.0,
        "namespace_list": 0.0,
        "session": 0.0,
        "speaker": 0.0,
    }
    # A pass that finds none sets every gauge back to 0.
    metrics_gauges.set_erasure_sagas([])
    assert set(_counts().values()) == {0} and set(_oldest().values()) == {0.0}
    # A reading no pass refreshed for an hour is not reported.
    clock[0] += metrics_gauges._PURGE_LAG_FRESH_S + 1
    assert _counts() == {} and _oldest() == {}


def test_a_process_that_lost_the_workers_lease_reports_no_reading(
    monkeypatch: pytest.MonkeyPatch, clock: list[float]
) -> None:
    """The new holder's pass reads the sagas: a failed or in-flight saga in the former
    holder's last reading must not hold the alert after the new holder resumed it."""
    metrics_gauges.set_erasure_sagas(
        [("namespace", "failed", 1, 0.0), ("user_id", "in_progress", 1, 85_000.0)]
    )
    monkeypatch.setattr(leader, "current", lambda: SimpleNamespace(held=False))
    assert _counts() == {} and _oldest() == {}
    monkeypatch.setattr(leader, "current", lambda: SimpleNamespace(held=True))
    assert _counts()[("namespace", "failed")] == 1 and _oldest()["user_id"] == 85_000.0


def test_the_gauges_report_every_scope_type_an_erasure_takes() -> None:
    assert set(metrics_gauges.ERASURE_SCOPE_TYPES) == set(get_args(ScopeType))


def test_a_scope_type_the_pass_read_beside_the_known_ones_is_reported(clock: list[float]) -> None:
    metrics_gauges.set_erasure_sagas([("organization", "failed", 1, 0.0)])
    assert _counts()[("organization", "failed")] == 1
    assert _oldest()["organization"] == 0.0 and len(_oldest()) == 6


async def test_the_recovery_pass_publishes_the_sagas_it_read(
    monkeypatch: pytest.MonkeyPatch, clock: list[float]
) -> None:
    oldest = datetime.now(UTC) - timedelta(hours=25)

    async def states(**_: Any) -> list[ledger.SagaState]:
        return [ledger.SagaState("speaker", "in_progress", 1, oldest)]

    monkeypatch.setattr(ledger, "saga_states", states)
    await recovery._publish_saga_states()
    assert _counts()[("speaker", "in_progress")] == 1
    assert 25 * 3600 - 60 < _oldest()["speaker"] < 25 * 3600 + 60


async def test_an_unread_ledger_notes_the_failure_and_keeps_the_last_reading(
    monkeypatch: pytest.MonkeyPatch, clock: list[float]
) -> None:
    metrics_gauges.set_erasure_sagas([("namespace", "failed", 1, 0.0)])

    async def down(**_: Any) -> list[ledger.SagaState]:
        raise ConnectionError("ClickHouse unreachable")

    monkeypatch.setattr(ledger, "saga_states", down)
    ctx = pass_context.begin("erasure_recovery")
    try:
        await recovery._publish_saga_states()
    finally:
        pass_context.clear()
    assert ctx.count == 1
    assert _counts()[("namespace", "failed")] == 1
