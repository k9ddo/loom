"""A supervised worker's success age and its objective
(`loom.worker.success_age_seconds`, `loom.worker.success_objective_seconds`): the objective
is the stall bound `/v1/admin/workers.status` judges, the age starts at the last pass that
ended ok or idle (or the process start), moves only on a clean pass, is computed at scrape,
and is cleared when the process stops running the worker."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.observability import metrics_gauges
from server.workers import pass_context, status_store, supervisor
from server.workers.registry import WorkerSpec, enabled_workers

NOW = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _no_success(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics_gauges, "_worker_success", {})


def _gauges() -> dict[str, Any]:
    """The worker and source gauges' callbacks, by instrument name."""

    class Meter:
        def __init__(self) -> None:
            self.gauges: dict[str, Any] = {}

        def create_observable_gauge(self, *, name: str, callbacks: Any, **_: Any) -> None:
            self.gauges[name] = callbacks[0]

        def create_counter(self, **_: Any) -> Any:
            return AsyncMock()

        def create_histogram(self, **_: Any) -> Any:
            return AsyncMock()

    meter = Meter()
    metrics_gauges.register_state_gauges(meter, ch_probe=dict, code_probe=dict)
    return meter.gauges


def _read(name: str) -> dict[str, float]:
    return {o.attributes["worker"]: o.value for o in _gauges()[name](None)}


def test_the_objective_is_the_stall_bound_workers_status_judges() -> None:
    """Fails when the objective drifts from the bound past which a worker reads
    `stalled`, for any of six registered workers."""
    specs = enabled_workers()[:6]
    assert len(specs) == 6
    for spec in specs:
        interval, idle = spec.interval_seconds, spec.idle_interval_seconds or 0
        max_pass = spec.deadline_seconds()
        cadence = max(interval, idle)
        assert status_store.stall_bound_s(interval, idle, max_pass) == max(
            3 * cadence, cadence + max_pass
        )
        bound = supervisor._success_objective(spec)
        assert bound == status_store.stall_bound_s(interval, idle, max_pass)
        row = {
            "effective": True,
            "interval_seconds": interval,
            "idle_interval_seconds": idle,
            "max_pass_seconds": max_pass,
        }
        at_bound = {**row, "last_run_at": (NOW - timedelta(seconds=bound)).isoformat()}
        past = {**row, "last_run_at": (NOW - timedelta(seconds=bound + 1)).isoformat()}
        assert status_store.worker_state(at_bound, NOW) == "healthy"
        assert status_store.worker_state(past, NOW) == "stalled"
    assert status_store.stall_bound_s(0, 0, 900) is None


@pytest.mark.parametrize("recorded", [NOW, None], ids=["recorded", "none"])
def test_the_age_starts_at_the_last_success_or_the_process_start(
    monkeypatch: pytest.MonkeyPatch, recorded: datetime | None
) -> None:
    """Fails when the seed ignores the recorded success, or a worker with none recorded
    exports no age and so never crosses its objective."""
    asked: list[tuple[str, str]] = []

    async def last(worker: str, family: str, **_: Any) -> datetime | None:
        asked.append((worker, family))
        return recorded

    monkeypatch.setattr(status_store, "last_success_finished", last)
    spec = WorkerSpec("audit_verifier", 300, AsyncMock())
    asyncio.run(supervisor._seed_success(spec))
    assert [worker for worker, _ in asked] == ["audit_verifier"]
    at, objective = metrics_gauges._worker_success["audit_verifier"]
    assert at == (recorded.timestamp() if recorded else metrics_gauges._PROCESS_STARTED)
    assert objective == supervisor._success_objective(spec)


def _after_pass(spec: WorkerSpec, *, failed_legs: int) -> None:
    ctx = pass_context.PassContext(spec.name)
    ctx.count = failed_legs
    supervisor._after_pass(spec, None, ctx, supervisor.LoopState(), started=0.0, streak=0)


def test_only_a_pass_with_no_failed_leg_moves_the_age(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a partial pass counts as a success, or a clean one does not."""
    monkeypatch.setattr(supervisor, "_finish_pass", lambda *a, **k: None)
    spec = WorkerSpec("audit_verifier", 300, AsyncMock())
    metrics_gauges.set_worker_success(spec.name, 1000.0, 900.0)
    _after_pass(spec, failed_legs=1)
    assert metrics_gauges._worker_success[spec.name][0] == 1000.0
    _after_pass(spec, failed_legs=0)
    assert metrics_gauges._worker_success[spec.name][0] > 1000.0


def test_the_age_is_computed_at_scrape_and_cleared_on_stop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the age freezes at its publish, or a worker this process stopped
    still exports one."""
    monkeypatch.setattr(metrics_gauges.time, "time", lambda: 5000.0)
    metrics_gauges.set_worker_success("audit_verifier", 1000.0, 900.0)
    assert _read("loom.worker.success_age_seconds") == {"audit_verifier": 4000.0}
    assert _read("loom.worker.success_objective_seconds") == {"audit_verifier": 900.0}
    metrics_gauges.clear_worker_success("audit_verifier")
    assert _read("loom.worker.success_age_seconds") == {}
    assert _read("loom.worker.success_objective_seconds") == {}


def test_a_worker_without_a_cadence_exports_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a worker with no interval gets an objective it could never meet."""
    read = AsyncMock(return_value=None)
    monkeypatch.setattr(status_store, "last_success_finished", read)
    spec = WorkerSpec("on_demand", 0, AsyncMock(), max_pass_seconds=60)
    asyncio.run(supervisor._seed_success(spec))
    supervisor._publish_success(spec, 1000.0)
    assert metrics_gauges._worker_success == {} and read.await_count == 0


class _CH:
    def __init__(self, answer: Any) -> None:
        self.answer = answer
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql: str, params: dict[str, Any]) -> Any:
        self.calls.append((sql, params))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def test_the_last_success_is_read_by_the_status_key_prefix() -> None:
    """Fails when the read leaves the (worker, instance label) key, counts a failed or
    partial pass as a success, or raises when the store cannot answer."""
    finished = datetime(2026, 3, 2, 11, 0)
    ch = _CH({"finished": finished})
    got = asyncio.run(status_store.last_success_finished("audit_verifier", "loom-", ch=ch))
    assert got == finished.replace(tzinfo=UTC)
    ((sql, params),) = ch.calls
    assert params == {"worker": "audit_verifier", "family": "loom-"}
    assert "worker = {worker:String} AND startsWith(instance_label, {family:String})" in sql
    assert "status IN ('ok', 'idle')" in sql
    # No row: the zero time max() answers over nothing; and a store that fails.
    zero = _CH({"finished": datetime(1970, 1, 1)})
    assert asyncio.run(status_store.last_success_finished("w", "f", ch=zero)) is None
    down = _CH(TimeoutError())
    assert asyncio.run(status_store.last_success_finished("w", "f", ch=down)) is None
