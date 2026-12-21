"""The order and concurrency of a sync pass's namespace source turns: the requested
sources first, then the rest as this pod ranks them, up to
`knowledge_source_sync_concurrency` turns at once, each with a document budget of its
own; a source's turn lease taken without waiting, so pods (and a pass in leader mode)
never turn one source twice at once; and on a workers pod a source turned within half the
sync interval left to the pod that turned it. Run on the in-memory registry and folder
store of tests/unit/test_knowledge_source_sync.py."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import json
from collections import Counter
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app.index import repo_registry, shards
from server.core import leases
from server.knowledge.app import dependency_holds, source_sync
from server.knowledge.domain.sources import CUT_DOCUMENTS, KnowledgeSource
from server.settings import Settings, settings
from server.workers import leader, pass_context
from tests.unit.source_claims_fake import claims as claims  # the fixture
from tests.unit.test_knowledge_source_sync import (
    DOCS,
    NS,
    ORG,
    _detail,
    _file,
    _source,
    _World,
)
from tests.unit.test_knowledge_source_sync import world as world  # the fixture

# The rank the world fixture replaces with the registry's order.
_RANK = source_sync._rank
# The pod a pass runs on, and whether it runs the sync sharded (a workers pod).
_POD: contextvars.ContextVar[tuple[str, bool]] = contextvars.ContextVar("pod")


def _ago(seconds: float) -> str:
    return (datetime.now(UTC) - timedelta(seconds=seconds)).replace(microsecond=0).isoformat()


def _turns(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The sources whose turn ran, in the order they started, each turn ending ok."""
    ran: list[str] = []

    async def _turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        ran.append(src.name)
        return source_sync.TurnResult()

    monkeypatch.setattr(source_sync, "_turn", _turn)
    return ran


def _on_a_workers_pod(monkeypatch: pytest.MonkeyPatch, *, leads: bool = False) -> None:
    monkeypatch.setattr(leader, "runs_shards", lambda: True)
    monkeypatch.setattr(leader, "leads_deployment", lambda: leads)


def _as_pods(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each pass runs on the pod `_POD` names, none holding the deployment lease."""
    monkeypatch.setattr(shards, "host", lambda: _POD.get()[0])
    monkeypatch.setattr(leader, "runs_shards", lambda: _POD.get()[1])
    monkeypatch.setattr(leader, "leads_deployment", lambda: False)
    monkeypatch.setattr(source_sync, "_rank", _RANK)


async def _pass_on(pod: str, *, sharded: bool = True) -> source_sync.PassResult:
    _POD.set((pod, sharded))  # this task's own context
    return await source_sync.run_sync()


class _TurnLeases:
    """Each source's turn lease, taken without waiting: LeaseBusy while a turn holds it."""

    def __init__(self) -> None:
        self.held: set[str] = set()

    @contextlib.asynccontextmanager
    async def lease(self, name: str, **_: Any) -> AsyncIterator[Any]:
        if name in self.held:
            raise leases.LeaseBusy(name)
        self.held.add(name)
        try:
            yield SimpleNamespace(held=True)
        finally:
            self.held.discard(name)


def _never_overlap(events: list[tuple[str, str]]) -> None:
    """Each source's turns start and end one after another, never two at once."""
    for name in {n for n, _ in events}:
        seen = [at for n, at in events if n == name]
        assert seen == ["start", "end"] * (len(seen) // 2), (name, seen)


def test_each_pod_starts_the_sources_it_ranks_highest(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(source_sync, "_rank", _RANK)
    world.sources = [_source(f"src{i}") for i in range(8)]
    ran = _turns(monkeypatch)
    firsts = []
    for pod in ("pod-a", "pod-b"):
        monkeypatch.setattr(shards, "host", lambda pod=pod: pod)
        ran.clear()
        asyncio.run(source_sync.run_sync())
        ranked = sorted(world.sources, key=lambda s: shards.rank(pod, s.source_id), reverse=True)
        assert ran == [s.name for s in ranked]
        firsts.append(ran[0])
    # Two pods reach for different sources first.
    assert firsts[0] != firsts[1]


def test_requested_sources_go_first_the_oldest_request_first(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.sources = [_source(name) for name in ("aaa", "bbb", "ccc", "ddd")]
    for name, asked in (("ddd", _ago(60)), ("bbb", _ago(600))):
        detail = {"requested_at": asked, "full": False}
        world.states[name] = {"state_value": "", "detail": json.dumps(detail)}
    ran = _turns(monkeypatch)
    asyncio.run(source_sync.run_sync())
    assert ran == ["bbb", "ddd", "aaa", "ccc"]


def test_each_turn_spends_a_document_budget_of_its_own(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "knowledge_source_sync_concurrency", 2)
    monkeypatch.setattr(settings, "knowledge_source_sync_documents_per_turn", 500)
    world.sources = [_source("aaa"), _source("bbb")]
    fetched: dict[str, int] = {}
    running: set[str] = set()
    most = 0

    async def _turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        nonlocal most
        running.add(src.name)
        most = max(most, len(running))
        fetched[src.name] = 0
        turn = source_sync.TurnResult()
        while not (bound := run.cut_by()):
            run.left -= 1
            fetched[src.name] += 1
            await asyncio.sleep(0)  # the other turn fetches between this one's fetches
        turn.mark(source_sync.TurnMark.PASS_BOUND, bound=bound)
        running.discard(src.name)
        return turn

    monkeypatch.setattr(source_sync, "_turn", _turn)
    result = asyncio.run(source_sync.run_sync())
    # Side by side, and neither cut the other short.
    assert most == 2 and fetched == {"aaa": 500, "bbb": 500}
    assert result.cut and result.cut_reason == CUT_DOCUMENTS


@pytest.mark.parametrize(
    ("ago", "extra", "turned"),
    [
        (100, {}, False),
        (500, {}, True),
        (100, {"requested_at": _ago(30), "full": False}, True),
        # A turn a dependency held is due again once its hold ends: an expired upstream
        # hold, or one of the embedder (which a shared hold check keeps back instead).
        (100, {"dependency_hold": {"dependency": "upstream", "until": _ago(10)}}, True),
        (100, {"dependency_hold": {"dependency": "embedder", "until": _ago(-60)}}, True),
    ],
    ids=["recent", "due", "requested", "upstream-held", "embedder-held"],
)
def test_a_workers_pod_leaves_a_source_turned_within_half_the_interval(
    world: _World, monkeypatch: pytest.MonkeyPatch, ago: int, extra: dict[str, Any], turned: bool
) -> None:
    _on_a_workers_pod(monkeypatch, leads=True)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    stored = {"state_value": "", "detail": json.dumps({"last_synced_at": _ago(ago), **extra})}
    world.states["decks"] = dict(stored)
    ran = _turns(monkeypatch)
    result = asyncio.run(source_sync.run_sync())
    assert ran == (["decks"] if turned else [])
    if not turned:
        # Left alone: no state written and no failure counted.
        assert world.states["decks"] == stored and result.failed == 0


def test_one_process_turns_a_source_whatever_its_last_turn(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The leader alone, and `loom knowledge sync`, run the sync unsharded."""
    world.states["decks"] = {"state_value": "", "detail": json.dumps({"last_synced_at": _ago(5)})}
    ran = _turns(monkeypatch)
    asyncio.run(source_sync.run_sync())
    assert ran == ["decks"]


def test_a_shared_hold_a_turn_sets_starts_no_more_turns(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "knowledge_source_sync_concurrency", 2)
    world.sources = [_source(name) for name in ("aaa", "bbb", "ccc")]
    cursors: list[str] = []
    monkeypatch.setattr(pass_context, "set_cursor", cursors.append)
    started: list[str] = []

    async def _turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        started.append(src.name)
        if src.name == "aaa":
            dependency_holds.hold("embedder")  # confirmed down during the turn
        else:
            await asyncio.sleep(0.05)
        return source_sync.TurnResult()

    monkeypatch.setattr(source_sync, "_turn", _turn)
    result = asyncio.run(source_sync.run_sync())
    assert started == ["aaa", "bbb"] and cursors[-1] == f"{ORG}/{NS}/ccc"
    assert result.held is not None and result.held["dependency"] == "embedder"


def test_the_mining_leg_reads_only_the_sources_this_process_turned(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.sources = [_source("aaa"), _source("bbb")]
    turn_leases = _TurnLeases()
    turn_leases.held.add(source_sync.turn_lease_name(ORG, NS, "bbb"))  # another pod's turn
    monkeypatch.setattr(leases, "cluster_lease", turn_leases.lease)
    ran = _turns(monkeypatch)
    mined: list[str] = []

    async def _extract_pending(order: list[KnowledgeSource], run: Any, result: Any) -> None:
        mined.extend(s.name for s in order)

    monkeypatch.setattr(source_sync, "_extract_pending", _extract_pending)
    result = asyncio.run(source_sync.run_sync())
    assert ran == mined == ["aaa"] and result.failed == 0


@pytest.mark.parametrize(
    ("sharded", "leads", "whole"),
    [(True, False, False), (True, True, True), (False, False, True), (False, True, True)],
    ids=["pod", "lease-holder", "leader-mode", "leader-mode-holding"],
)
def test_only_the_lease_holder_retires_and_syncs_the_mirrored_sources(
    world: _World, monkeypatch: pytest.MonkeyPatch, sharded: bool, leads: bool, whole: bool
) -> None:
    monkeypatch.setattr(leader, "runs_shards", lambda: sharded)
    monkeypatch.setattr(leader, "leads_deployment", lambda: leads)
    world.sources = [_source("decks"), _source("mirror")]
    monkeypatch.setattr(source_sync, "_mirrored", lambda s: s.name == "mirror")

    async def _all(found: list[KnowledgeSource]) -> list[KnowledgeSource]:
        return found

    monkeypatch.setattr(source_sync, "_usable", _all)
    legs: list[str] = []

    async def _retire(*a: Any, **kw: Any) -> None:
        legs.append("retire")

    async def _mirrored(mirrored: list[KnowledgeSource], *a: Any) -> None:
        legs.append("mirrored:" + ",".join(s.name for s in mirrored))

    async def _refresh(**kw: Any) -> list[Any]:
        legs.append("registry")
        return []

    monkeypatch.setattr(source_sync, "_retire_removed_sources", _retire)
    monkeypatch.setattr(source_sync, "_sync_mirrored", _mirrored)
    monkeypatch.setattr(repo_registry, "refresh_db_repos", _refresh)
    ran = _turns(monkeypatch)
    result = asyncio.run(source_sync.run_sync())
    assert legs == (["retire", "registry", "mirrored:mirror"] if whole else ["registry"])
    assert ran == ["decks"] and result.sources == (2 if whole else 1)


def test_two_pods_turn_eight_sources_at_once_and_each_source_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as_pods(monkeypatch)
    monkeypatch.setattr(settings, "knowledge_source_sync_concurrency", 4)
    world.sources = [_source(f"src{i}") for i in range(8)]
    monkeypatch.setattr(leases, "cluster_lease", _TurnLeases().lease)
    events: list[tuple[str, str]] = []

    async def _both() -> list[source_sync.PassResult]:
        # Every turn waits until all eight run: two pods of four turns each.
        everyone = asyncio.Barrier(8)

        async def _turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
            events.append((src.name, "start"))
            async with asyncio.timeout(5):
                await everyone.wait()
            events.append((src.name, "end"))
            return source_sync.TurnResult()

        monkeypatch.setattr(source_sync, "_turn", _turn)
        return list(await asyncio.gather(_pass_on("pod-a"), _pass_on("pod-b")))

    results = asyncio.run(_both())
    # No turn timed out waiting, so eight ran at once; each source ran once, the other pod
    # meeting its lease or, after, its recent turn.
    assert [r.failed for r in results] == [0, 0]
    starts = Counter(name for name, at in events if at == "start")
    assert starts == {s.name: 1 for s in world.sources}
    _never_overlap(events)


def test_a_leader_mode_pass_and_a_workers_pod_never_turn_one_source_at_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A leader of the previous build runs its own pass beside the workers pods: both take
    each source's turn lease without waiting."""
    _as_pods(monkeypatch)
    monkeypatch.setattr(settings, "knowledge_source_sync_concurrency", 4)
    world.sources = [_source(f"src{i}") for i in range(8)]
    monkeypatch.setattr(leases, "cluster_lease", _TurnLeases().lease)
    events: list[tuple[str, str]] = []

    async def _turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        events.append((src.name, "start"))
        await asyncio.sleep(0.01)
        events.append((src.name, "end"))
        return source_sync.TurnResult()

    monkeypatch.setattr(source_sync, "_turn", _turn)

    async def _both() -> list[source_sync.PassResult]:
        return list(await asyncio.gather(_pass_on("leader", sharded=False), _pass_on("pod-b")))

    results = asyncio.run(_both())
    assert [r.failed for r in results] == [0, 0]
    assert {name for name, _ in events} == {s.name for s in world.sources}
    _never_overlap(events)


def test_a_turn_lease_that_cannot_be_read_runs_no_turn(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    @contextlib.asynccontextmanager
    async def _down(name: str, **_: Any) -> AsyncIterator[Any]:
        raise leases.LeaseUnavailable("the lease store did not answer")
        yield  # pragma: no cover

    monkeypatch.setattr(leases, "cluster_lease", _down)
    ran = _turns(monkeypatch)
    result = asyncio.run(source_sync.run_sync())
    assert ran == [] and "decks" not in world.states
    assert result.failed == 1 and result.errors == [f"{ORG}/{NS}/decks: LeaseUnavailable"]


def test_the_first_full_listing_s_times_are_set_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    minutes = iter(range(10_000))
    start = datetime(2026, 6, 1, tzinfo=UTC)

    def _now_iso() -> str:
        return (start + timedelta(minutes=next(minutes))).isoformat()

    monkeypatch.setattr(source_sync, "_now_iso", _now_iso)
    monkeypatch.setattr(settings, "knowledge_source_sync_documents_per_turn", 1)
    world.files = [
        _file("doc1", DOCS, "2026-01-01T00:00:00.000Z"),
        _file("doc2", DOCS, "2026-01-02T00:00:00.000Z"),
    ]
    asyncio.run(source_sync.run_sync())
    cut = _detail(world)
    # The first full listing stopped at its bound: when it started, not when one completed.
    assert cut["cut_reason"] == CUT_DOCUMENTS and "first_full_at" not in cut
    assert cut["changes_from"] < cut["last_synced_at"]
    asyncio.run(source_sync.run_sync())
    done = _detail(world)
    assert done["changes_from"] == cut["changes_from"]
    assert done["first_full_at"] == done["full_listed_at"] == done["last_synced_at"]
    asyncio.run(source_sync.run_sync(full=True))
    again = _detail(world)
    assert again["full_listed_at"] > done["full_listed_at"]
    assert (again["changes_from"], again["first_full_at"]) == (
        cut["changes_from"],
        done["first_full_at"],
    )


def test_the_document_bound_is_a_turn_s_and_the_concurrency_is_bounded() -> None:
    fields = Settings.model_fields
    assert "knowledge_source_sync_documents_per_pass" not in fields
    assert fields["knowledge_source_sync_documents_per_turn"].default == 500
    concurrency = fields["knowledge_source_sync_concurrency"]
    bounds = {type(m).__name__: m for m in concurrency.metadata}
    assert concurrency.default == 4 and (bounds["Ge"].ge, bounds["Le"].le) == (1, 64)
