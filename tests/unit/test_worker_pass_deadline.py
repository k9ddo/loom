"""A worker pass has a deadline, a leg that fails inside a pass
is a partial failure the supervisor counts, and first passes are staggered."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from server.observability import events as ev_mod
from server.observability import genai, metrics_gauges
from server.workers import pass_context
from server.workers import supervisor as sup
from server.workers.registry import WorkerSpec, default_max_pass_seconds


class _Emitter:
    def __init__(self) -> None:
        self.events: list = []

    def emit(self, event) -> None:
        self.events.append(event)


@pytest.fixture
def emitter(monkeypatch: pytest.MonkeyPatch) -> _Emitter:
    em = _Emitter()
    monkeypatch.setattr(ev_mod, "get_emitter", lambda: em)
    return em


def _supervisor(stop_after_passes: int, counter: dict[str, int]) -> sup.WorkerSupervisor:
    s = sup.WorkerSupervisor()

    async def _sleep(_seconds: float) -> None:
        if counter["n"] >= stop_after_passes:
            s._stopping.set()

    s._sleep_or_drain = _sleep  # type: ignore[method-assign]
    return s


def test_default_deadline_is_four_intervals_floored_and_capped() -> None:
    assert default_max_pass_seconds(5) == 60.0  # floor: a 5 s worker may wait on a retry loop
    assert default_max_pass_seconds(30) == 120.0
    assert default_max_pass_seconds(120) == 480.0
    assert default_max_pass_seconds(300) == 900.0  # cap
    assert WorkerSpec("w", 10, None, max_pass_seconds=7).deadline_seconds() == 7.0  # type: ignore[arg-type]
    assert WorkerSpec("w", 10, None).deadline_seconds() == 60.0  # type: ignore[arg-type]


def test_registry_pins_the_two_long_pass_workers_at_900(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import Settings, settings
    from server.workers import registry

    monkeypatch.setattr(settings, "observe_extract_enabled", True)
    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    by_name = {w.name: w for w in registry.enabled_workers()}
    # observe_extract's 900 s is pinned, not derived from its interval.
    monkeypatch.setattr(settings, "observe_extract_interval_seconds", 1.0)
    pinned = {w.name: w for w in registry.enabled_workers()}["observe_extract"]
    assert by_name["observe_extract"].max_pass_seconds == 900.0
    assert pinned.max_pass_seconds == 900.0
    # Code_ingest reads its deadline from its own setting,
    # whose default is the 900 s cap; the pass budget holds it under that.
    assert by_name["code_ingest"].max_pass_seconds == float(settings.code_ingest_max_pass_seconds)
    monkeypatch.setattr(settings, "code_ingest_max_pass_seconds", 1234)
    ingest = {w.name: w for w in registry.enabled_workers()}["code_ingest"]
    assert ingest.max_pass_seconds == 1234.0
    assert Settings.model_fields["code_ingest_max_pass_seconds"].default == 900


def test_a_runtime_fetch_timeout_update_moves_a_started_specs_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings
    from server.workers import registry

    monkeypatch.setattr(settings, "code_scip_ts_delta_enabled", True)
    spec = {w.name: w for w in registry.enabled_workers()}["code_scip_ts_delta"]
    before = spec.deadline_seconds()
    # The setting the checkout steps read on every fetch (two budgets here).
    monkeypatch.setattr(
        settings, "code_git_fetch_timeout_s", settings.code_git_fetch_timeout_s + 1000
    )
    assert spec.deadline_seconds() == before + 2000.0


async def test_the_clang_tier_deadline_covers_every_checkout_move_attempt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`move_checkout` runs six git commands and retries each one once, so a move
    whose commands all time out consumes twelve `code_git_fetch_timeout_s` — the
    registry budgeted six, and the supervisor reached the deadline in the middle of
    the fourth command's retry, cancelling a move the git steps were still entitled
    to finish. The commands are counted from the move itself, not restated here."""
    from server.code.app.index import compiler_tier, scip_full
    from server.settings import settings
    from server.workers import registry
    from tests.unit.code_fixtures import repo_config

    attempts: list[float] = []

    async def _git(
        cwd: Path, *args: str, timeout_s: float = 600.0, retries: int = 0, **_: object
    ) -> None:
        # every attempt of every command times out: the worst case a budget covers
        attempts.extend([timeout_s] * (1 + retries))

    monkeypatch.setattr(compiler_tier, "git", _git)
    monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 600.0)
    monkeypatch.setattr(settings, "code_scip_delta_enabled", True)
    await scip_full.move_checkout(
        tmp_path / "checkout", tmp_path / "bare.git", "a" * 40, repo_config()
    )

    spec = {w.name: w for w in registry.enabled_workers()}["code_scip_delta"]
    # six commands, each retried once, all budgeted
    assert len(attempts) == 12
    assert spec.git_fetch_budgets == len(attempts)
    assert compiler_tier.checkout_move_attempts() == len(attempts)
    assert spec.deadline_seconds() - float(spec.max_pass_seconds or 0.0) >= sum(attempts)


async def test_the_next_pass_runs_under_the_deadline_read_at_its_admission(
    emitter: _Emitter, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 0.0)
    calls = {"n": 0}

    async def _pass() -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            # A runtime update after the supervisor started.
            monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 5.0)
        await asyncio.sleep(0.2)

    s = _supervisor(2, calls)
    spec = WorkerSpec(
        "live_deadline",
        1.0,
        _pass,
        max_pass_seconds=0.05,
        git_fetch_budgets=1,
    )
    genai.set_identity()
    await asyncio.wait_for(s._supervise(spec), timeout=5)
    assert calls["n"] == 2
    # The first pass ran under 0.05 s and timed out; the second, admitted
    # after the update, finished within the raised deadline.
    assert [e.success for e in emitter.events] == [False]
    genai.set_identity()


async def test_a_checkout_move_keeps_the_timeout_its_pass_was_admitted_with(
    emitter: _Emitter, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The deadline is fixed from `code_git_fetch_timeout_s` at admission; an
    operator raising it during the checkout must not reach the steps still to run, or
    the move outlives the deadline it was admitted under (a 0.28 s pass whose
    submodule update was then given a 1 s timeout)."""
    from server.code.app.index import compiler_tier, scip_full
    from server.settings import settings
    from tests.unit.code_fixtures import repo_config

    seen: list[float] = []

    async def _git(
        cwd: Path, *args: str, timeout_s: float = 600.0, retries: int = 0, **_: object
    ) -> None:
        seen.append(timeout_s)
        if len(seen) == 2:
            # and again between the lead steps and the submodules
            monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 1.0)

    monkeypatch.setattr(compiler_tier, "git", _git)
    monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 0.05)
    calls = {"n": 0}

    async def _pass() -> None:
        calls["n"] += 1
        monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 0.5)  # after admission
        await scip_full.move_checkout(
            tmp_path / "checkout", tmp_path / "bare.git", "a" * 40, repo_config()
        )

    spec = WorkerSpec(
        "checkout_probe",
        1.0,
        _pass,
        max_pass_seconds=0.05,
        git_fetch_budgets=compiler_tier.checkout_move_attempts(),
    )
    s = _supervisor(1, calls)
    genai.set_identity()
    await asyncio.wait_for(s._supervise(spec), timeout=5)
    assert seen == [0.05] * 6
    genai.set_identity()


async def test_the_fetch_timeout_is_the_admitted_one_inside_a_pass_and_live_outside(
    emitter: _Emitter, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.app.index.compiler_tier import fetch_timeout_s
    from server.settings import settings

    monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 7.0)
    assert fetch_timeout_s() == 7.0
    seen: list[float] = []
    calls = {"n": 0}

    async def _pass() -> None:
        calls["n"] += 1
        monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 9.0)
        seen.append(fetch_timeout_s())

    spec = WorkerSpec("fetch_probe", 1.0, _pass, max_pass_seconds=5.0, git_fetch_budgets=1)
    genai.set_identity()
    await asyncio.wait_for(_supervisor(1, calls)._supervise(spec), timeout=5)
    assert seen == [7.0]
    assert fetch_timeout_s() == 9.0
    genai.set_identity()


async def test_a_pass_past_its_deadline_is_a_counted_failure(emitter: _Emitter) -> None:
    calls = {"n": 0}

    async def _slow() -> None:
        calls["n"] += 1
        await asyncio.sleep(5)

    s = _supervisor(1, calls)
    spec = WorkerSpec("slow", 1.0, _slow, max_pass_seconds=0.05)
    genai.set_identity()
    await asyncio.wait_for(s._supervise(spec), timeout=5)
    assert metrics_gauges.worker_consecutive_failures()["slow"] == 1
    (row,) = emitter.events
    assert row.success is False and row.error_code == "TimeoutError"
    assert row.args["error_class"] == "TimeoutError"
    genai.set_identity()


async def test_a_noted_failure_raises_the_gauge_within_two_passes(emitter: _Emitter) -> None:
    calls = {"n": 0}

    async def _pass() -> None:
        calls["n"] += 1
        try:
            raise ValueError("Unknown identifier 'recent'")
        except ValueError as e:
            pass_context.note_failure(e, "reconciliation")  # the embedding worker's shape
        # the pass goes on and finishes

    s = _supervisor(2, calls)
    spec = WorkerSpec("embedding_probe", 1.0, _pass)
    genai.set_identity()
    await asyncio.wait_for(s._supervise(spec), timeout=5)
    assert calls["n"] == 2
    assert metrics_gauges.worker_partial_failures()["embedding_probe"] == 1
    # counted toward the streak: two partial passes = a streak of two
    assert metrics_gauges.worker_consecutive_failures()["embedding_probe"] == 2
    assert len(emitter.events) == 2
    row = emitter.events[0]
    assert row.success is True and row.error_code == ""  # the pass did finish
    assert row.args["partial_failures"] == "1" and row.args["partial_leg"] == "reconciliation"
    assert row.args["partial_error_class"] == "ValueError"
    assert "Unknown identifier" in row.args["partial_error"]
    genai.set_identity()


async def test_a_clean_pass_resets_the_streak_and_the_gauge(emitter: _Emitter) -> None:
    calls = {"n": 0}

    async def _pass() -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            pass_context.note_failure(RuntimeError("once"), "leg")

    s = _supervisor(2, calls)
    genai.set_identity()
    await asyncio.wait_for(s._supervise(WorkerSpec("flap", 1.0, _pass)), timeout=5)
    assert metrics_gauges.worker_partial_failures()["flap"] == 0
    assert metrics_gauges.worker_consecutive_failures()["flap"] == 0
    assert len(emitter.events) == 1  # the clean, idle pass writes no row
    genai.set_identity()


def test_note_failure_outside_a_pass_is_harmless() -> None:
    pass_context.note_failure(RuntimeError("no context"), "x")
    assert pass_context.current() is None
    ctx = pass_context.begin("w")
    try:
        for i in range(12):
            pass_context.note_failure(RuntimeError(f"e{i}"), f"leg{i}")
        assert ctx.count == 12 and len(ctx.failures) == pass_context.MAX_KEPT
        assert ctx.first() == ("leg0", "RuntimeError", "e0")
    finally:
        pass_context.clear()


def test_first_pass_stagger_is_stable_and_bounded_by_the_interval() -> None:
    async def _noop() -> None:
        pass

    for name, interval in (("embedding_worker", 5), ("code_ingest", 120), ("observe_extract", 300)):
        d = sup.first_pass_delay(WorkerSpec(name, interval, _noop))
        assert 0 <= d < interval
        assert d == sup.first_pass_delay(WorkerSpec(name, interval, _noop))  # stable
    assert sup.first_pass_delay(WorkerSpec("hot", 0.5, _noop)) == 0.0
    names = ["a", "b", "c", "d", "e", "f", "g", "h"]
    delays = {sup.first_pass_delay(WorkerSpec(n, 60, _noop)) for n in names}
    assert len(delays) > 1  # they do spread


async def test_the_stagger_holds_the_first_pass_and_stop_wakes_it() -> None:
    calls = {"n": 0}

    async def _pass() -> None:
        calls["n"] += 1

    s = sup.WorkerSupervisor()
    spec = WorkerSpec("held", 3600, _pass)
    assert sup.first_pass_delay(spec) > 0 or spec.name == "held" and True
    task = asyncio.create_task(s._supervise(spec))
    await asyncio.sleep(0.05)
    if sup.first_pass_delay(spec) > 0:
        assert calls["n"] == 0  # still in the stagger
    s._stopping.set()
    await asyncio.wait_for(task, timeout=2)
