"""The workers whose purpose needs an LLM wait while LOOM_LLM_PROVIDER=none.

- Their registry rows say so (`needs_llm`); the extraction queue is not one of them,
  since its replay writes a window's evidence with no model, nor the entity extractor,
  whose pass reads no candidate under `none` and still runs its mirror heal.
- The supervisor runs none of their passes, and records none, while the setting holds,
  also when it takes effect while the worker waits at the model-work gate, and reads it
  again at least once a minute, so an LLM configured at runtime starts them
  within a minute, and at most once a second. One held at boot skips its boot stagger:
  its first look comes within that wait, offset by its name. A held worker exports no
  failure streak, since it runs no pass that could end one, from the moment `none` takes
  effect: the process that applies it publishes the zero for the workers it supervises,
  also one asleep in a failure hold, and a pass that ends while `none` still holds
  publishes 0 and waits the held wait in place of its interval, failed-leg retry or
  failure hold.
- An LLM starts them once it is in force, when a saved configuration is applied: a save
  that also queues an embedding rebuild leaves `none` in force, and the conflict resolver
  held and off, until the rebuild commits.
- `workers.status` reads such a switched-on worker as not effective, with
  `disabled_reason` `llm_disabled`.
"""

from __future__ import annotations

import asyncio
import zlib
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.observability import events as ev_mod
from server.observability import genai
from server.settings import settings
from server.workers import registry
from server.workers import status as wstatus
from server.workers import status_store as store
from server.workers import supervisor as sup
from server.workers.registry import WorkerSpec
from tests.unit.test_worker_status_store import _Emitter, _FakeCH, _store_row

# A row joins this set when the work it exists for needs an LLM.
LLM_WORKERS = {
    "code_summary",
    "conflict_resolver",
    "conversation_titler",
    "link_suggestions",
    "observe_extract",
    "profile_consolidation",
    "query_history",
    "reflection_distill",
    "structured_profile",
}


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch) -> Iterator[_FakeCH]:
    fake = _FakeCH()
    store.reset_for_tests(client=fake)
    monkeypatch.setattr(ev_mod, "get_emitter", lambda: _Emitter())
    wstatus.get_registry().reset()
    yield fake
    store.reset_for_tests()
    wstatus.get_registry().reset()
    genai.set_identity()


@pytest.fixture
def no_llm(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "llm_provider", "none")
    monkeypatch.setattr(settings, "llm_model", "")


def test_the_rows_that_need_an_llm() -> None:
    rows = {row.name: row for row in registry._WORKERS}
    assert {name for name, row in rows.items() if row.needs_llm} == LLM_WORKERS
    assert rows["extraction_queue"].needs_llm is False
    assert rows["entity_extractor"].needs_llm is False
    # The spec the supervisor runs carries it.
    assert registry._spec_for(rows["conflict_resolver"]).needs_llm is True


async def _supervise(spec: WorkerSpec, slept: list[float], on_sleep: Any) -> None:
    s = sup.WorkerSupervisor()

    async def _sleep(seconds: float) -> None:
        slept.append(seconds)
        if on_sleep(len(slept)):
            s._stopping.set()

    s._sleep_or_drain = _sleep  # type: ignore[method-assign]
    genai.set_identity()
    await asyncio.wait_for(s._supervise(spec), timeout=5)
    genai.set_identity()


WEEK = 7 * 24 * 3600.0


@pytest.mark.usefixtures("no_llm")
@pytest.mark.parametrize(
    ("interval", "idle_interval", "looks_again"),
    [
        # A weekly worker such as `code_summary` looks again a minute on, not a week.
        (WEEK, None, 60.0),
        (1.0, WEEK, 60.0),
        # A shorter idle interval stays.
        (1.0, 30.0, 30.0),
        # An interval of 0, which some of these rows' settings allow, waits a second
        # rather than looking again without pause.
        (0.0, None, 1.0),
    ],
)
async def test_the_supervisor_runs_no_llm_pass_until_an_llm_is_configured(
    ch: _FakeCH,
    monkeypatch: pytest.MonkeyPatch,
    interval: float,
    idle_interval: float | None,
    looks_again: float,
) -> None:
    passes: list[str] = []
    slept: list[float] = []

    async def body() -> None:
        passes.append(settings.llm_provider)

    queued: list[int] = []
    # Boot waits the name's offset into a held wait (none when it is 0), then held waits.
    boot = [offset] if (offset := float(zlib.crc32(b"w") % int(looks_again))) else []
    waits = [*boot, looks_again, looks_again]

    def on_sleep(n: int) -> bool:
        if n <= len(waits):
            queued.append(store.queued())
        if n == len(waits):
            monkeypatch.setattr(settings, "llm_provider", "openai")  # set at runtime
        return bool(passes)

    spec = WorkerSpec("w", interval, body, idle_interval_seconds=idle_interval, needs_llm=True)
    await _supervise(spec, slept, on_sleep)
    assert passes == ["openai"]
    assert slept[: len(waits)] == waits  # it looked again twice
    assert queued == [0] * len(waits)  # the waits recorded no pass
    await store.flush()
    assert [r["status"] for _table, rows in ch.inserts for r in rows] == ["ok"]


@pytest.mark.usefixtures("no_llm")
async def test_a_worker_held_at_boot_looks_within_a_minute_not_after_its_stagger(
    ch: _FakeCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    passes: list[str] = []
    slept: list[float] = []

    async def body() -> None:
        passes.append(settings.llm_provider)

    def on_sleep(n: int) -> bool:
        if n == 2:
            monkeypatch.setattr(settings, "llm_provider", "openai")  # in force in a held wait
        return bool(passes)

    spec = WorkerSpec("code_summary", WEEK, body, needs_llm=True)
    assert sup.first_pass_delay(spec) > 24 * 3600  # the weekly stagger it skips
    await _supervise(spec, slept, on_sleep)
    # Boot waits the name's offset into a held wait, then held waits; the first look with
    # an LLM in force runs the pass at once, and the next one waits the interval.
    assert slept == [float(zlib.crc32(b"code_summary") % 60), 60.0, WEEK]
    assert passes == ["openai"]


async def test_none_applied_while_a_worker_waits_at_the_model_gate_runs_no_pass(
    ch: _FakeCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A configuration change closes the model-work gate, drains it, applies the new
    # configuration and opens it: a worker that passed its look at the loop top under the
    # old LLM waits at the gate meanwhile, and the configuration it wakes to sets none.
    from server.core.model_work_gate import ModelWorkGate

    gate = ModelWorkGate()
    gate.close("configuration-change")
    monkeypatch.setattr(sup, "get_model_work_gate", lambda: gate)
    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
    passes: list[str] = []
    slept: list[float] = []
    admitted: list[int] = []

    async def body() -> None:
        passes.append(settings.llm_provider)

    def on_sleep(n: int) -> bool:
        admitted.append(gate.active)
        return n == 2

    spec = WorkerSpec("code_summary", WEEK, body, needs_llm=True)
    task = asyncio.create_task(_supervise(spec, slept, on_sleep))
    for _ in range(100):  # the boot stagger, then the worker waits at the closed gate
        await asyncio.sleep(0)
    assert slept == [sup.first_pass_delay(spec)] and not task.done()
    monkeypatch.setattr(settings, "llm_provider", "none")
    monkeypatch.setattr(settings, "llm_model", "")
    gate.resume("configuration-change")
    await task
    assert passes == []
    # It waits the held wait, after leaving the gate it was admitted at.
    assert slept[1:] == [60.0] and admitted == [0, 0]
    assert store.queued() == 0
    await store.flush()
    assert ch.inserts == []


@pytest.mark.parametrize("back_to_none", ["reset", "embedding_only_save"])
async def test_a_reset_to_a_none_environment_zeroes_the_streak_of_a_worker_in_its_failure_hold(
    ch: _FakeCH, monkeypatch: pytest.MonkeyPatch, back_to_none: str
) -> None:
    """A weekly worker whose passes failed waits its interval in a failure hold
    (`failure_hold_seconds`). The process that applies a configuration putting `none` in
    force publishes its zero streak at once, for the workers it supervises that `none`
    holds and for no other, so `LoomWorkerFailing` stops when `ops.incidents` and
    `ops.health` drop the worker. A reset to the environment puts `none` back in force,
    and so does a saved configuration that omits the LLM and keeps the environment's."""
    from server.insights.api.models_provider_setup import ProviderSetupInput
    from server.insights.app import provider_runtime as runtime
    from server.observability import metrics_gauges
    from server.settings import Settings

    for var in ("LOOM_LLM_MODEL", "LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED"):
        monkeypatch.delenv(var, raising=False)
    loaded = Settings(_env_file=None, llm_provider="none")  # the environment's `none`
    for module in (runtime, registry):  # the supervisor's `held_for_llm` reads the registry's
        monkeypatch.setattr(module, "settings", loaded)
    monkeypatch.setattr(runtime, "_environment_settings", None)
    monkeypatch.setattr(metrics_gauges, "_worker_failure_streaks", {})
    supervisor = sup.WorkerSupervisor()
    monkeypatch.setattr(sup, "_supervisor", supervisor)
    released = asyncio.Event()
    slept: list[float] = []

    async def body() -> None:
        raise RuntimeError("rate limited")

    async def sleep(seconds: float) -> None:
        slept.append(seconds)
        if metrics_gauges.worker_consecutive_failures().get("code_summary") == 3:
            await released.wait()  # the third failure's hold

    async def idle() -> None:
        raise AssertionError("not run")

    held = WorkerSpec("code_summary", WEEK, body, needs_llm=True)
    # Supervised and not held: its streak is its own passes' to end.
    unheld = WorkerSpec("embedding_worker", 60.0, idle)
    supervisor._workers = [held, unheld]
    supervisor._sleep_or_drain = sleep  # type: ignore[method-assign]
    metrics_gauges.set_worker_consecutive_failures("embedding_worker", 4)
    runtime.environment_settings()
    runtime.apply_configuration(  # a saved LLM over the environment's `none`
        ProviderSetupInput.model_validate(
            {
                "llm": {"provider": "anthropic", "model": "claude-test"},
                "embedding": {"provider": "local", "model": "local"},
                "keys": {"anthropic": "saved-llm-key"},
            }
        )
    )
    assert metrics_gauges.worker_consecutive_failures() == {"embedding_worker": 4}
    task = asyncio.create_task(supervisor._supervise(held))
    try:
        for _ in range(200):
            if len(slept) == 4:
                break
            await asyncio.sleep(0)
        # The boot stagger, then three failed passes, each held the interval.
        assert slept[1:] == [WEEK, WEEK, WEEK] and not task.done()
        assert metrics_gauges.worker_consecutive_failures()["code_summary"] == 3
        if back_to_none == "reset":
            runtime.apply_environment_configuration()  # "Use environment configuration"
        else:  # "No LLM (server environment)"
            runtime.apply_configuration(
                ProviderSetupInput.model_validate(
                    {"embedding": {"provider": "local", "model": "local"}}
                )
            )
        assert loaded.llm_provider == "none"
        assert metrics_gauges.worker_consecutive_failures() == {
            "code_summary": 0,
            "embedding_worker": 4,
        }
        assert len(slept) == 4 and not task.done()  # read before the hold ended
    finally:
        supervisor._stopping.set()
        released.set()
        await asyncio.wait_for(task, timeout=5)


async def test_a_save_that_queues_a_rebuild_turns_the_resolver_on_once_the_rebuild_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Over an environment that sets `none`, a save that changes the LLM and the embedder
    over stored vectors is stored `queued`, and no part of it is applied: its LLM is
    applied with its embedder once the rebuild commits, at a process's refresh
    (`load_active_configuration`). Until then `none` stays in force: the conflict
    resolver's unset switch stays off, its worker stays held and a write the conflict check
    asks a judgement for is not marked for it."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from server.core.model_work_gate import ModelWorkGate
    from server.insights.api.models_provider_setup import ProviderSetupInput, ProviderValidation
    from server.insights.app import provider_activation as activation
    from server.insights.app import provider_runtime as runtime
    from server.memory.app import conflicts
    from server.memory.store.conflict_resolver import OWED_MARK
    from server.settings import Settings

    for var in ("LOOM_LLM_MODEL", "LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED"):
        monkeypatch.delenv(var, raising=False)
    loaded = Settings(_env_file=None, llm_provider="none")  # the environment's `none`
    for module in (runtime, activation, registry, conflicts):
        monkeypatch.setattr(module, "settings", loaded)
    monkeypatch.setattr(runtime, "_environment_settings", None)
    monkeypatch.setattr(runtime, "_applied_version", "")
    monkeypatch.setattr(runtime, "_maintenance_config_id", None)
    monkeypatch.setattr(runtime, "_refused", "")
    gate = ModelWorkGate()
    for module in (runtime, activation):
        monkeypatch.setattr(module, "get_model_work_gate", lambda: gate)
    monkeypatch.setattr(runtime, "drain_task_sets", AsyncMock(return_value=True))
    monkeypatch.setattr(runtime, "_refresh_calibration", AsyncMock())
    monkeypatch.setattr(sup, "_supervisor", sup.WorkerSupervisor())
    setup = ProviderSetupInput.model_validate(
        {
            "llm": {"provider": "anthropic", "model": "claude-test"},
            "embedding": {"provider": "openai", "model": "text-embedding-test", "dimensions": 3072},
            "keys": {"anthropic": "saved-llm-key", "openai": "saved-embedding-key"},
            "expected_version": "0",
        }
    )
    stored: list[dict[str, Any]] = []

    @asynccontextmanager
    async def lock() -> Any:
        yield None

    monkeypatch.setattr(activation, "configuration_lock", lock)
    monkeypatch.setattr(activation, "configurations", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        activation,
        "validate_providers",
        AsyncMock(return_value=ProviderValidation(ready=True, checks=[])),
    )
    monkeypatch.setattr(activation, "seal_configuration", Mock(return_value="sealed"))
    for module in (activation, runtime):
        monkeypatch.setattr(module, "open_configuration", Mock(return_value=setup))
    monkeypatch.setattr(activation, "write_configuration", AsyncMock(side_effect=stored.append))
    monkeypatch.setattr(activation, "rebuild_inventory", AsyncMock(return_value=()))
    monkeypatch.setattr(activation, "unpublishable_rebuild_tables", AsyncMock(return_value=()))
    monkeypatch.setattr(activation, "tables_with_vectors", AsyncMock(return_value=("memory",)))

    async def idle() -> None:
        raise AssertionError("not run")

    resolver = WorkerSpec("conflict_resolver", 10.0, idle, needs_llm=True)

    def in_force() -> tuple[str, bool, bool, bool]:
        """The LLM, the switch, whether the worker is held and whether a write is marked."""
        return (
            loaded.llm_provider,
            loaded.memory_conflict_resolver_enabled,
            registry.worker_meta()["conflict_resolver"]["llm_off"],
            conflicts.resolver_mark(SimpleNamespace(review=True)) == OWED_MARK,
        )

    runtime.environment_settings()
    assert in_force() == ("none", False, True, False)
    assert "conflict_resolver" in registry.enabled_worker_names()
    result = await activation.save_configuration(setup)
    assert result.state == "queued" and [row["state"] for row in stored] == ["queued"]
    assert in_force() == ("none", False, True, False)
    assert sup._hold_back(resolver) == 10.0
    # A refresh while the rebuild runs holds model work and applies nothing.
    await runtime.load_active_configuration(stored)
    assert gate.closed and in_force() == ("none", False, True, False)
    assert sup._hold_back(resolver) == 10.0
    # The rebuild commits the row, and the next refresh applies the configuration.
    committed = {**stored[0], "state": "active", "version": stored[0]["version"] + 1}
    await runtime.load_active_configuration([committed])
    assert not gate.closed and loaded.embedding_model == "text-embedding-test"
    assert in_force() == ("anthropic", True, False, True)
    assert sup._hold_back(resolver) is None


@pytest.mark.parametrize("ending", ["raises", "notes_a_failed_leg"])
async def test_a_pass_that_fails_after_none_took_effect_exports_a_zero_streak(
    ch: _FakeCH, monkeypatch: pytest.MonkeyPatch, ending: str
) -> None:
    """A reset that keeps the embedding applies `none` with no drain, so a pass admitted
    under the LLM may fail, or finish with a failed leg, once `none` is in force. It
    publishes 0, not the streak it continues, and waits the held wait, not its failure
    hold (a week for a weekly worker) or its retry."""
    from server.observability import metrics_gauges
    from server.workers import pass_context

    monkeypatch.setattr(metrics_gauges, "_worker_failure_streaks", {})
    monkeypatch.setattr(settings, "worker_partial_retry_s", 3600.0)
    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
    passes: list[str] = []
    exported: list[int | None] = []
    slept: list[float] = []

    async def body() -> None:
        passes.append(settings.llm_provider)
        if len(passes) == 3:  # `none` applied while this pass runs
            monkeypatch.setattr(settings, "llm_provider", "none")
            monkeypatch.setattr(settings, "llm_model", "")
        if ending == "raises":
            raise RuntimeError("rate limited")
        pass_context.note_failure(RuntimeError("rate limited"), "a card")

    def on_sleep(n: int) -> bool:
        exported.append(metrics_gauges.worker_consecutive_failures().get("code_summary"))
        return len(passes) == 3

    await _supervise(WorkerSpec("code_summary", WEEK, body, needs_llm=True), slept, on_sleep)
    assert passes == ["openai", "openai", "openai"]
    # The boot stagger exports nothing yet.
    assert exported == [None, 1, 2, 0]
    # The failures under the LLM held the interval, or retried within it; the one that
    # ended under none waits the held wait.
    retries = [WEEK, WEEK] if ending == "raises" else [3600.0, 7200.0]
    assert slept[1:] == [*retries, 60.0]


@pytest.mark.parametrize("ending", ["ends_cleanly", "raises", "notes_a_failed_leg"])
async def test_a_pass_that_ends_after_none_took_effect_looks_again_within_a_minute(
    ch: _FakeCH, monkeypatch: pytest.MonkeyPatch, ending: str
) -> None:
    """A pass running when `none` takes effect stops taking work and ends, cleanly, failed
    or with a failed leg. It waits the held wait, not its interval (a week for
    `code_summary`), failure hold or retry, so the loop top holds it, and an LLM configured
    in that wait starts it at the next look. A failed pass still records its failure."""
    from server.workers import pass_context

    monkeypatch.setattr(settings, "worker_partial_retry_s", 3600.0)
    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
    passes: list[str] = []
    slept: list[float] = []

    async def body() -> None:
        passes.append(settings.llm_provider)
        if len(passes) > 1:
            return
        monkeypatch.setattr(settings, "llm_provider", "none")  # applied during the pass
        monkeypatch.setattr(settings, "llm_model", "")
        if ending == "raises":
            raise RuntimeError("rate limited")
        if ending == "notes_a_failed_leg":
            pass_context.note_failure(RuntimeError("rate limited"), "a card")

    def on_sleep(n: int) -> bool:
        if n == 3:  # an LLM configured in the loop top's held wait
            monkeypatch.setattr(settings, "llm_provider", "openai")
            monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
        return len(passes) == 2

    spec = WorkerSpec("code_summary", WEEK, body, needs_llm=True)
    await _supervise(spec, slept, on_sleep)
    assert passes == ["openai", "openai"]
    # The boot stagger; the held wait at the pass's end and at the loop top; then the
    # second pass, clean under the LLM, waits the interval.
    assert slept == [sup.first_pass_delay(spec), 60.0, 60.0, WEEK]
    await store.flush()
    rows = [r for _table, batch in ch.inserts for r in batch]
    first = {"ends_cleanly": "ok", "raises": "failed", "notes_a_failed_leg": "partial"}[ending]
    assert [r["status"] for r in rows] == [first, "ok"]
    assert rows[0]["consecutive_failures"] == (0 if ending == "ends_cleanly" else 1)


@pytest.mark.parametrize(("needs_llm", "provider"), [(True, "openai"), (False, "none")])
async def test_a_worker_not_held_at_boot_keeps_its_stagger(
    ch: _FakeCH, monkeypatch: pytest.MonkeyPatch, needs_llm: bool, provider: str
) -> None:
    monkeypatch.setattr(settings, "llm_provider", provider)
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna" if provider == "openai" else "")
    slept: list[float] = []

    async def body() -> None:
        raise AssertionError("no pass before the stagger ends")

    spec = WorkerSpec("code_summary", WEEK, body, needs_llm=needs_llm)
    await _supervise(spec, slept, lambda n: True)
    assert slept == [sup.first_pass_delay(spec)]


@pytest.mark.usefixtures("no_llm")
async def test_every_held_row_looks_first_within_a_minute_of_boot(ch: _FakeCH) -> None:
    rows = [row for row in registry._WORKERS if row.needs_llm]
    firsts = {row.name: (await sup._begin_loop(registry._spec_for(row)))[0] for row in rows}
    assert all(0 <= first < 60 for first in firsts.values()), firsts
    # Spread by name, so an LLM coming into force does not start them all in one second.
    assert len(set(firsts.values())) > len(rows) // 2, firsts


@pytest.mark.usefixtures("no_llm")
async def test_a_worker_with_no_llm_work_runs_under_none(ch: _FakeCH) -> None:
    passes: list[str] = []
    slept: list[float] = []

    async def body() -> None:
        passes.append(settings.llm_provider)

    spec = WorkerSpec("w", WEEK, body)
    await _supervise(spec, slept, lambda n: bool(passes))
    assert passes == ["none"]
    # Its waits are its own: the stagger, then its interval after the pass.
    assert slept == [sup.first_pass_delay(spec), WEEK]


def test_worker_meta_names_the_workers_that_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "llm_provider", "none")
    monkeypatch.setattr(settings, "llm_model", "")
    assert {name for name, m in registry.worker_meta().items() if m["llm_off"]} == LLM_WORKERS
    monkeypatch.setattr(settings, "llm_provider", "openai")
    assert not any(m["llm_off"] for m in registry.worker_meta().values())


@pytest.mark.usefixtures("no_llm")
async def test_workers_status_reads_an_llm_worker_as_waiting_for_an_llm(
    ch: _FakeCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.insights.app import admin_routes as admin

    monkeypatch.setattr(settings, "structured_profile_enabled", True)
    monkeypatch.setattr(settings, "entity_extract_enabled", True)
    monkeypatch.setattr(settings, "conversation_titler_enabled", False)
    ch.latest = [_store_row("structured_profile", "deploy:workers:green", datetime.now(UTC))]
    w = (await admin.admin_workers_status()).workers
    waiting = w["structured_profile"]
    assert (waiting["enabled"], waiting["effective"], waiting["state"]) == (True, False, "disabled")
    assert waiting["disabled_reason"] == "llm_disabled"
    assert "LOOM_LLM_PROVIDER=none" in str(waiting["disabled_detail"])
    # A worker its own setting turned off says that, not the provider.
    assert w["conversation_titler"]["disabled_reason"] == "disabled_by_setting"
    # A worker with no LLM work is untouched, and so is one that skips its model work
    # in the pass.
    assert w["extraction_queue"]["disabled_reason"] != "llm_disabled"
    extractor = w["entity_extractor"]
    assert (extractor["effective"], extractor["disabled_reason"]) == (True, None)
