"""The mirrored phase of a sync pass: up to `knowledge_source_worker_turn_concurrency`
worker copy turns at once, in the order the sources were last synced, and a native
mirrored source's turn alone."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app.index.pass_budget import PassBudget
from server.knowledge.app import source_sync, sources_queue
from server.llm import customer
from server.memory.domain.provenance import pipeline_actor_var
from server.settings import settings
from server.workers import pass_context


def _src(name: str, namespace: str = "team") -> Any:
    return SimpleNamespace(
        org="org", namespace=namespace, name=name, kind="notion", source_id=name, connection_id=""
    )


def _details(names: list[str]) -> dict[str, dict[str, str]]:
    """The named sources last synced in the order given, the first longest ago."""
    return {
        source_sync.source_key("org", "team", name): {
            "last_synced_at": f"2000-01-01T00:00:{i:02d}+00:00"
        }
        for i, name in enumerate(names)
    }


class _Turns:
    """Each source's turn, after its own number of loop turns (3 unless `paces` names
    one), recording what was in flight as each started. A source whose name starts with
    `n` is a native mirrored source; every other is a worker copy."""

    def __init__(self, paces: dict[str, int] | None = None) -> None:
        self.paces = paces or {}
        self.errors: dict[str, BaseException] = {}
        self.spends: set[str] = set()  # turns that spend one place of the document bound
        self.started: list[str] = []
        self.finished: list[str] = []
        self.beside: dict[str, set[str]] = {}  # each turn: the turns in flight as it began
        self.running: set[str] = set()
        self.cancelled = 0
        self.most = 0

    async def one(self, src: Any, run: source_sync.Pass, result: Any) -> None:
        self.beside[src.name] = set(self.running)
        self.started.append(src.name)
        self.running.add(src.name)
        self.most = max(self.most, len(self.running))
        try:
            for _ in range(self.paces.get(src.name, 3)):
                await asyncio.sleep(0)
            if src.name in self.spends:
                run.left -= 1
                await asyncio.sleep(0)
            if src.name in self.errors:
                raise self.errors[src.name]
            self.finished.append(src.name)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.running.discard(src.name)


def _phase(
    monkeypatch: pytest.MonkeyPatch, concurrency: int, paces: dict[str, int] | None = None
) -> _Turns:
    monkeypatch.setattr(settings, "knowledge_source_worker_turn_concurrency", concurrency)
    monkeypatch.setattr(settings, "knowledge_source_mirror_documents_per_pass", 40)
    turns = _Turns(paces)
    monkeypatch.setattr(source_sync, "_sync_one", turns.one)
    monkeypatch.setattr(source_sync, "worker_copied", lambda src: not src.name.startswith("n"))
    return turns


async def _run(names: list[str], order: list[str] | None = None) -> None:
    """The phase over the named sources, last synced in `order` (default: as named)."""
    started = time.monotonic()
    whole = PassBudget(started, started + 60)
    await source_sync._sync_mirrored(
        [_src(n) for n in reversed(names)],
        _details(order or names),
        whole,
        source_sync.PassResult(),
    )


@pytest.mark.asyncio
async def test_one_at_a_time_by_default(monkeypatch) -> None:
    turns = _phase(monkeypatch, 1)
    await _run(["w0", "w1", "w2"])
    assert turns.started == turns.finished == ["w0", "w1", "w2"] and turns.most == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("concurrency", [2, 3])
async def test_worker_turns_overlap_up_to_the_limit_in_order(monkeypatch, concurrency) -> None:
    turns = _phase(monkeypatch, concurrency)
    names = [f"w{i}" for i in range(7)]
    await _run(names, order=list(reversed(names)))
    # The one synced longest ago first.
    assert turns.started == list(reversed(names))
    assert turns.most == concurrency and sorted(turns.finished) == sorted(names)


def _of(org: str, namespace: str, name: str) -> Any:
    return SimpleNamespace(org=org, namespace=namespace, name=name)


async def _run_sources(sources: list[Any], synced: dict[str, str] | None = None) -> None:
    """The phase over `sources`, each named in `synced` last synced then, the rest never."""
    started = time.monotonic()
    details = {
        source_sync.source_key(s.org, s.namespace, s.name): {"last_synced_at": synced[s.name]}
        for s in sources
        if s.name in (synced or {})
    }
    await source_sync._sync_mirrored(
        sources, details, PassBudget(started, started + 60), source_sync.PassResult()
    )


@pytest.mark.asyncio
async def test_never_synced_sources_of_several_orgs_take_turns(monkeypatch) -> None:
    turns = _phase(monkeypatch, 1)
    # Grouped by org, as the registry lists them.
    sources = [_of(org, "team", f"w{org}{i}") for org in "abc" for i in range(3)]
    await _run_sources(sources)
    assert turns.started == ["wa0", "wb0", "wc0", "wa1", "wb1", "wc1", "wa2", "wb2", "wc2"]


@pytest.mark.asyncio
async def test_the_one_synced_longest_ago_goes_first_whatever_its_org(monkeypatch) -> None:
    turns = _phase(monkeypatch, 1)
    sources = [_of(org, "team", f"w{org}{i}") for org in "abc" for i in range(2)]
    tie = "2000-01-02T00:00:00+00:00"
    synced = {"wc1": "2000-01-01T00:00:00+00:00", "wa0": tie, "wa1": tie, "wb0": tie}
    synced |= {"wb1": "2000-01-03T00:00:00+00:00"}
    await _run_sources(sources, synced)
    # Never synced first, then by last sync; at one time the orgs take turns, so wb0 goes
    # between org a's two sources.
    assert turns.started == ["wc0", "wc1", "wa0", "wb0", "wa1", "wb1"]


@pytest.mark.asyncio
async def test_the_namespaces_of_one_org_take_turns(monkeypatch) -> None:
    turns = _phase(monkeypatch, 1)
    sources = [_of("a", ns, f"w{ns}{i}") for ns in ("x", "y") for i in range(3)]
    sources += [_of("b", "z", "wz0")]
    await _run_sources(sources)
    assert turns.started == ["wx0", "wz0", "wy0", "wx1", "wy1", "wx2", "wy2"]


@pytest.mark.asyncio
async def test_never_synced_sources_of_one_namespace_keep_their_order(monkeypatch) -> None:
    turns = _phase(monkeypatch, 1)
    names = ["w2", "w0", "w1"]
    await _run_sources([_src(n) for n in names])
    assert turns.started == names


@pytest.mark.asyncio
async def test_a_native_turn_runs_with_no_other_in_flight(monkeypatch) -> None:
    turns = _phase(monkeypatch, 3, paces={"w1": 9})
    names = ["w0", "w1", "n2", "w3", "w4", "w5", "w6", "n7", "w8"]
    await _run(names)
    assert turns.started == names
    assert turns.beside["n2"] == turns.beside["n7"] == set()
    # Nothing starts while a native turn runs.
    assert not any(n in beside for beside in turns.beside.values() for n in ("n2", "n7"))
    assert turns.most == 3


@pytest.mark.asyncio
async def test_a_native_turn_past_the_document_bound_is_skipped(monkeypatch) -> None:
    turns = _phase(monkeypatch, 2)
    monkeypatch.setattr(settings, "knowledge_source_mirror_documents_per_pass", 0)
    await _run(["w0", "n1", "w2"])
    assert turns.started == ["w0", "w2"]


@pytest.mark.asyncio
async def test_a_native_turn_is_skipped_when_a_turn_in_flight_spends_the_bound(
    monkeypatch,
) -> None:
    turns = _phase(monkeypatch, 2)
    monkeypatch.setattr(settings, "knowledge_source_mirror_documents_per_pass", 1)
    turns.spends.add("w0")
    await _run(["w0", "n1"])
    assert turns.started == ["w0"]


@pytest.mark.asyncio
async def test_a_native_turn_does_not_start_after_a_turn_in_flight_raised(monkeypatch) -> None:
    turns = _phase(monkeypatch, 2)
    turns.errors["w0"] = RuntimeError("store read failed")
    with pytest.raises(RuntimeError, match="store read failed"):
        await _run(["w0", "n1"])
    assert turns.started == ["w0"]


@pytest.mark.asyncio
async def test_a_skipped_native_turn_does_not_wait_for_the_worker_turns(monkeypatch) -> None:
    turns = _phase(monkeypatch, 2, paces={"w0": 50})
    monkeypatch.setattr(settings, "knowledge_source_mirror_documents_per_pass", 0)
    await _run(["w0", "n1", "w2"])
    # n1 is past the bound, so w2 starts while w0 is still in flight.
    assert turns.started == ["w0", "w2"] and turns.beside["w2"] == {"w0"}


@pytest.mark.asyncio
async def test_out_of_time_starts_nothing_more_and_waits_for_those_in_flight(
    monkeypatch,
) -> None:
    turns = _phase(monkeypatch, 3, paces={"w0": 1, "w1": 20})
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: len(turns.finished) >= 1)
    await _run(["w0", "w1", "w2", "w3", "w4"])
    # w0 finishing used up the time: w1 and w2 were in flight and finish; none more begin.
    assert turns.started == ["w0", "w1", "w2"]
    assert sorted(turns.finished) == ["w0", "w1", "w2"] and not turns.running


@pytest.mark.asyncio
async def test_a_stop_starts_nothing_more_and_raises_once_those_in_flight_end(
    monkeypatch,
) -> None:
    turns = _phase(monkeypatch, 3)

    def check_stop() -> None:
        if turns.started:  # stopped once the first turn is under way
            raise pass_context.PassStopped

    monkeypatch.setattr(source_sync.pass_context, "check_stop", check_stop)
    with pytest.raises(pass_context.PassStopped):
        await _run(["w0", "w1", "w2", "w3", "w4"])
    # The three started before any ran finish; the check before w3 sees the stop.
    assert turns.started == ["w0", "w1", "w2"]
    assert sorted(turns.finished) == ["w0", "w1", "w2"] and not turns.running


@pytest.mark.asyncio
async def test_an_error_in_one_turn_is_raised_once_the_others_finish(monkeypatch) -> None:
    turns = _phase(monkeypatch, 2, paces={"w0": 1, "w1": 9})
    turns.errors["w0"] = RuntimeError("turn failed")
    with pytest.raises(RuntimeError, match="turn failed"):
        await _run(["w0", "w1", "w2", "w3"])
    # w1 was in flight beside w0: it finishes; nothing starts after the error is seen.
    assert turns.started == ["w0", "w1"] and turns.finished == ["w1"] and not turns.running


@pytest.mark.asyncio
async def test_a_stop_outranks_an_earlier_error(monkeypatch) -> None:
    turns = _phase(monkeypatch, 2, paces={"w0": 1, "w1": 9})
    turns.errors = {"w0": RuntimeError("turn failed"), "w1": pass_context.PassStopped()}
    with pytest.raises(pass_context.PassStopped):
        await _run(["w0", "w1", "w2"])
    assert not turns.running


@pytest.mark.asyncio
async def test_a_cancelled_phase_cancels_the_turns_in_flight(monkeypatch) -> None:
    turns = _phase(monkeypatch, 2, paces={"w0": 1000, "w1": 1000})
    phase = asyncio.create_task(_run(["w0", "w1", "w2"]))
    for _ in range(100):  # loop turns enough for both turns to start
        await asyncio.sleep(0)
    assert turns.running == {"w0", "w1"}
    phase.cancel()
    with pytest.raises(asyncio.CancelledError):
        await phase
    assert turns.cancelled == 2 and not turns.running and turns.started == ["w0", "w1"]


@pytest.mark.asyncio
async def test_each_turn_writes_its_own_result_under_its_own_tenant(monkeypatch) -> None:
    # Overlapping turns keep their tenant, actor and result apart: each is its own task.
    monkeypatch.setattr(settings, "knowledge_source_worker_turn_concurrency", 3)
    monkeypatch.setattr(source_sync, "worker_copied", lambda src: True)
    monkeypatch.setattr(source_sync, "_mirrored", lambda src: True)
    written: dict[str, tuple[str, int]] = {}
    seen: dict[str, tuple[str, str]] = {}

    @contextlib.asynccontextmanager
    async def lease(name: str, **_: Any) -> AsyncIterator[None]:
        yield None

    async def turn(src: Any, state: dict, run: source_sync.Pass) -> source_sync.TurnResult:
        for _ in range(int(src.name[1:]) * 3 + 1):  # later sources finish first
            await asyncio.sleep(0)
        seen[src.name] = (customer.attribution().namespace, pipeline_actor_var.get())
        return source_sync.TurnResult(changed=int(src.name[1:]))

    async def write_state(
        src: Any, read: dict, result: source_sync.TurnResult, *, wait_s: float
    ) -> None:
        written[src.name] = (src.namespace, result.changed)

    async def start(src: Any, *, prompt: bool = False, wait_s: float) -> tuple[Any, dict]:
        return src, {}

    monkeypatch.setattr(source_sync.leases, "cluster_lease", lease)
    monkeypatch.setattr(source_sync, "_turn_start", start)
    monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)
    monkeypatch.setattr(source_sync, "_write_state", write_state)
    started = time.monotonic()
    names = [f"w{i}" for i in range(5)]
    await source_sync._sync_mirrored(
        [
            SimpleNamespace(
                **vars(_src(n, f"ns-{n}")),
                credential_mode="",
                access="",
                worker_history=None,
                rate_budget={},
            )
            for n in names
        ],
        {},
        PassBudget(started, started + 60),
        source_sync.PassResult(),
    )
    assert written == {n: (f"ns-{n}", int(n[1:])) for n in names}
    assert seen == {n: (f"ns-{n}", source_sync.SYNC_WORKER_ACTOR) for n in names}


# Turns of one namespace writing their sync state at once.


def _fake_holding(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """The sources lease store, recording each take and release; it refuses a second
    holder outright, as a lease another holder keeps past its wait would."""
    from server.knowledge.app import sources

    events: list[tuple[str, str]] = []
    held: set[str] = set()

    @contextlib.asynccontextmanager
    async def holding(name: str, **_: Any) -> AsyncIterator[bool]:
        if name in held:
            yield False
            return
        held.add(name)
        events.append(("take", name))
        try:
            yield True
        finally:
            held.discard(name)
            events.append(("release", name))

    monkeypatch.setattr(sources.leases, "holding", holding)
    monkeypatch.setattr(sources.pg, "enabled", lambda: False)
    return events


@pytest.mark.asyncio
async def test_callers_in_one_process_take_a_namespaces_sources_lease_in_turn(
    monkeypatch,
) -> None:
    from server.knowledge.app import sources

    events = _fake_holding(monkeypatch)
    order: list[str] = []

    async def write(who: str, namespace: str) -> None:
        async with sources.sources_lease("org", namespace):
            order.append(who)
            for _ in range(5):
                await asyncio.sleep(0)

    await asyncio.gather(*(write(f"t{i}", "team") for i in range(4)), write("other", "ops"))
    # Every caller of `team` took the lease, in the order they came; none was refused.
    team = [e for e in events if e[1].endswith(":team")]
    assert (
        team
        == [("take", "knowledge-source:org:team"), ("release", "knowledge-source:org:team")] * 4
    )
    assert [w for w in order if w != "other"] == ["t0", "t1", "t2", "t3"]
    # Another namespace does not wait behind them.
    assert order.index("other") < order.index("t1")
    assert sources_queue._queues.get(asyncio.get_running_loop(), {}) == {}


@pytest.mark.asyncio
async def test_a_caller_queued_past_its_wait_is_overloaded(monkeypatch) -> None:
    from server.core.errors import OverloadedError
    from server.knowledge.app import sources

    events = _fake_holding(monkeypatch)
    release = asyncio.Event()

    async def hold() -> None:
        async with sources.sources_lease("org", "team"):
            await release.wait()

    holder = asyncio.create_task(hold())
    await asyncio.sleep(0)
    with pytest.raises(OverloadedError, match="document sources"):
        async with sources.sources_lease("org", "team", wait_s=0.05):
            pytest.fail("a queued caller ran past its wait")
    release.set()
    await holder
    assert events == [
        ("take", "knowledge-source:org:team"),
        ("release", "knowledge-source:org:team"),
    ]
    assert sources_queue._queues.get(asyncio.get_running_loop(), {}) == {}


@pytest.mark.asyncio
async def test_a_caller_arriving_as_the_lock_passes_on_is_refused_at_its_wait() -> None:
    # The holder lets go and, before the woken waiter runs, a new caller finds the lock
    # free but a waiter ahead of it: its wait is timed too.
    entered: list[str] = []

    async def waiter() -> None:
        async with sources_queue.queued("org", "team", 5.0) as admitted:
            entered.append(f"waiter {admitted}")
            await asyncio.sleep(0.3)

    async with sources_queue.queued("org", "team", 5.0) as admitted:
        assert admitted
        task = asyncio.create_task(waiter())
        await asyncio.sleep(0)  # the waiter queues behind this holder
    # Released just now; the waiter has not run yet.
    async with sources_queue.queued("org", "team", 0.05) as admitted:
        entered.append(f"late {admitted}")
    await task
    # The waiter ahead of it went in; the late caller was refused at its wait, not let in
    # once the waiter left.
    assert entered == ["waiter True", "late False"]
    assert sources_queue._queues.get(asyncio.get_running_loop(), {}) == {}


@pytest.mark.asyncio
async def test_a_caller_cancelled_while_queued_lets_the_next_one_in() -> None:
    entered: list[str] = []

    async def caller(name: str) -> None:
        async with sources_queue.queued("org", "team", 5.0) as admitted:
            entered.append(f"{name} {admitted}")

    async with sources_queue.queued("org", "team", 5.0) as admitted:
        assert admitted
        cancelled = asyncio.create_task(caller("cancelled"))
        nxt = asyncio.create_task(caller("next"))
        await asyncio.sleep(0)  # both queue behind this holder
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
    await nxt
    assert entered == ["next True"]
    assert sources_queue._queues.get(asyncio.get_running_loop(), {}) == {}
