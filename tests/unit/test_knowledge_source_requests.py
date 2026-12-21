"""The request worker (server/knowledge/app/source_requests.py): which markers a pass
reads, which it clears, which start a turn and which wait, over the sync tests'
in-memory registry and state, in-memory markers and a manual clock."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.core import leases
from server.core.ch import query_settings
from server.knowledge.api.models_sources import (
    KnowledgeSourceSyncNowInput,
    KnowledgeSourceUpdateInput,
)
from server.knowledge.app import dependency_holds, source_push, source_sync
from server.knowledge.app import source_requests as requests
from server.knowledge.app import sources as source_ops
from server.knowledge.domain.sources import CUT_DOCUMENTS, KnowledgeSource, turn_lease_name
from server.knowledge.store import source_requests as store
from server.knowledge.store.source_requests import page as scan
from server.settings import settings
from server.workers import pass_context
from server.workers.status import get_registry
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl
from tests.unit.clock_fake import ManualClock
from tests.unit.conftest import RequestMarkers
from tests.unit.test_knowledge_source_sync import DOCS, NS, ORG, _detail, _file, _source, _World
from tests.unit.test_knowledge_source_sync import world as world  # the fixture

WALL = datetime(2026, 1, 1, tzinfo=UTC)
ASKED = "2026-01-01T00:00:00.000000+00:00"
RESET = '["", "", ""]'
_TURN_OF = source_sync._turn_of


class _Turns:
    """Each source's turn: recorded with the documents it was allowed, spending `spend`
    of them and ending `status`; `during` runs inside it, while its lease is held."""

    def __init__(self) -> None:
        self.ran: list[str] = []
        self.left: list[int] = []
        self.spend = 0
        self.status = "ok"
        self.during: Any = None
        # Documents each turn writes, and whether the pass bound cuts it short.
        self.changed = 0
        self.cut = False

    async def __call__(self, src: KnowledgeSource, state: Any, run: Any) -> Any:
        self.ran.append(src.name)
        self.left.append(run.left)
        run.left -= min(run.left, self.spend)
        if self.during is not None:
            await self.during(src)
        turn = source_sync.TurnResult(changed=self.changed)
        if self.status != "ok":
            turn.fail(self.status, "the provider refused")
        if self.cut:
            turn.mark(source_sync.TurnMark.PASS_BOUND, bound=CUT_DOCUMENTS)
        return turn


class _Setup(SimpleNamespace):
    world: _World
    markers: RequestMarkers
    turns: _Turns
    clock: ManualClock
    held: set[str]
    erasures: list[dict[str, Any]]
    events: list[str]

    def ask(self, name: str = "decks", **detail: Any) -> None:
        """A sync request for the source and its marker, as `sync_now` leaves them."""
        if not any(s.name == name for s in self.world.sources):
            self.world.sources.append(_source(name))
        asked = {"requested_at": ASKED, **detail}
        self.world.states[name] = {"state_value": "", "detail": json.dumps(asked)}
        self.markers.pending[(ORG, NS, name)] = True

    def pending(self, name: str = "decks") -> bool:
        return self.markers.pending.get((ORG, NS, name), False)

    def deliver(self, name: str = "decks") -> None:
        """A proven delivery about the source's documents, as the callback records it."""
        src = next(s for s in self.world.sources if s.name == name)
        asyncio.run(source_push.request_sync(src))


@pytest.fixture
def setup(
    world: _World, request_markers: RequestMarkers, monkeypatch: pytest.MonkeyPatch
) -> _Setup:
    s = _Setup(
        world=world,
        markers=request_markers,
        turns=_Turns(),
        clock=ManualClock(t=1000.0),
        held=set(),
        erasures=[],
        events=[],
    )
    monkeypatch.setattr(requests, "_PROCESS", requests._Process())
    monkeypatch.setattr(requests.time, "monotonic", s.clock.monotonic)
    monkeypatch.setattr(
        source_sync, "_now_iso", lambda: (WALL + timedelta(seconds=s.clock.t)).isoformat()
    )
    monkeypatch.setattr(source_sync, "_turn_of", lambda src: s.turns)

    @contextlib.asynccontextmanager
    async def _cluster(name: str, **kw: Any) -> AsyncIterator[Any]:
        if name in s.held:
            raise leases.LeaseBusy(name)
        s.held.add(name)
        try:
            yield SimpleNamespace(held=True)
        finally:
            s.held.discard(name)

    async def _has_live_holder(name: str, **kw: Any) -> bool:
        s.events.append("lease")
        return name in s.held

    monkeypatch.setattr(leases, "cluster_lease", _cluster)
    monkeypatch.setattr(leases, "has_live_holder", _has_live_holder)

    @contextlib.asynccontextmanager
    async def _fenced(name: str, **kw: Any) -> AsyncIterator[Any]:
        yield lambda uncertain: None

    monkeypatch.setattr(source_push, "fenced", _fenced)

    async def _open(org: str, *, ch: Any = None) -> list[dict[str, Any]]:
        return list(s.erasures)

    from server.erasure.app import ledger_reads

    monkeypatch.setattr(ledger_reads, "open_namespace_erasures", _open)
    for name in ("read_states", "get_source"):
        monkeypatch.setattr(source_sync.store, name, _noted(s, getattr(world, name)))
    return s


def _noted(s: _Setup, read: Any) -> Any:
    async def _read(*a: Any, **kw: Any) -> Any:
        s.events.append("state")
        return await read(*a, **kw)

    return _read


def _pass(cursor: str = "") -> tuple[source_sync.PassResult, str]:
    """One pass under a pass context, as the supervisor binds it: its result and the
    cursor it left."""

    async def _run() -> tuple[source_sync.PassResult, str]:
        ctx = pass_context.begin(requests.WORKER, resume_cursor=cursor)
        try:
            return await requests.run_once(), ctx.cursor
        finally:
            pass_context.clear()

    return asyncio.run(_run())


def _sentinel(s: _Setup) -> tuple[str, str, str, bool]:
    """A marker write that lands, so an empty record of writes means none was made."""
    asyncio.run(s.markers.write(ORG, NS, "sentinel", pending=False))
    return (ORG, NS, "sentinel", False)


def _lease(name: str = "decks") -> str:
    return turn_lease_name(ORG, NS, name)


@pytest.mark.parametrize("order", ["after the turn", "during the turn"])
def test_two_copies_serve_one_marker_with_one_turn(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    # A second copy that started a second turn would fetch every changed file twice.
    setup.ask()
    scanned = asyncio.run(setup.markers.page(("", "", "")))

    async def _stale(after: Any, **kw: Any) -> list[tuple[str, str, str]]:
        return scanned  # the other copy scanned before this one's turn cleared the marker

    async def _other_copy(src: Any = None) -> None:
        mine = requests._PROCESS
        monkeypatch.setattr(requests, "_PROCESS", requests._Process())
        monkeypatch.setattr(store, "page", _stale)
        await requests.run_once()
        monkeypatch.setattr(requests, "_PROCESS", mine)

    if order == "during the turn":
        setup.turns.during = _other_copy
    _pass()
    if order == "after the turn":
        asyncio.run(_other_copy())
    assert setup.turns.ran == ["decks"]
    assert setup.markers.writes == [(ORG, NS, "decks", False)]
    assert "requested_at" not in _detail(setup.world)


@pytest.mark.parametrize("seen", [True, False], ids=["seen held", "taken after the check"])
def test_a_held_turn_lease_leaves_the_marker_and_the_request(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch, seen: bool
) -> None:
    # Clearing either would lose the request while another copy's turn may yet fail.
    setup.ask()
    setup.held.add(_lease())
    if not seen:

        async def _free(name: str, **kw: Any) -> bool:
            return False

        monkeypatch.setattr(leases, "has_live_holder", _free)
    before = dict(setup.world.states)
    result, _ = _pass()
    assert setup.turns.ran == [] and result.synced == 0 and result.failed == 0
    assert setup.pending() and setup.world.states == before
    assert setup.markers.writes == [] and _sentinel(setup) in setup.markers.writes


def test_a_held_lease_is_checked_before_any_state_read(setup: _Setup) -> None:
    # A pass every 60 s must not read the state of each source another copy is syncing.
    setup.ask()
    setup.held.add(_lease())
    _pass()
    assert setup.events == ["lease"] and setup.markers.reads == []
    setup.held.clear()
    _pass()
    assert setup.events[:2] == ["lease", "lease"] and "state" in setup.events[2:]
    # The turn reads its marker at its start and, having served a request, at its end.
    assert setup.markers.reads == [(ORG, NS, "decks")] * 2


def test_a_shared_hold_starts_no_prompt_turn_and_leaves_the_marker(setup: _Setup) -> None:
    # A turn during an embedder outage would only stop at its first write.
    setup.ask()
    dependency_holds.hold("embedder")
    _, cursor = _pass()
    assert setup.turns.ran == [] and setup.pending() and cursor == ""
    dependency_holds.answered("embedder")
    _pass(cursor)
    assert setup.turns.ran == ["decks"] and not setup.pending()


def test_a_marker_with_no_request_is_cleared_without_a_turn(setup: _Setup) -> None:
    # A marker an older turn's request left must not start a turn nobody asked for.
    setup.ask()
    setup.world.states["decks"] = {"state_value": "", "detail": json.dumps({"status": "ok"})}
    result, _ = _pass()
    assert setup.turns.ran == [] and result.synced == 0
    assert setup.markers.writes == [(ORG, NS, "decks", False)] and not setup.pending()
    assert _detail(setup.world) == {"status": "ok"}


def test_a_marker_that_no_longer_reads_pending_causes_no_write_and_no_turn(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The scan is older than the lease: a marker another turn cleared since is not this
    # pass's to clear again or to run.
    setup.ask()
    scanned = asyncio.run(setup.markers.page(("", "", "")))
    setup.markers.pending[(ORG, NS, "decks")] = False

    async def _stale(after: Any, **kw: Any) -> list[tuple[str, str, str]]:
        return scanned

    monkeypatch.setattr(store, "page", _stale)
    before = dict(setup.world.states)
    _pass()
    assert setup.turns.ran == [] and setup.world.states == before
    assert setup.markers.reads == [(ORG, NS, "decks")]
    assert setup.markers.writes == [] and _sentinel(setup) in setup.markers.writes


@pytest.mark.parametrize("status", ["rate_limited", "credential_invalid", "failed"])
def test_a_source_whose_last_turn_was_not_ok_gets_no_prompt_turn(
    setup: _Setup, status: str
) -> None:
    # A failing source asked for again and again must not get more provider requests
    # than polling gives it.
    setup.ask(status=status, last_synced_at=WALL.isoformat())
    setup.clock.advance(3600)
    result, _ = _pass()
    assert setup.turns.ran == [] and result.synced == 0
    assert not setup.pending()
    assert _detail(setup.world)["requested_at"] == ASKED  # the sync pass serves it


def test_a_marker_inside_the_gap_is_not_read_again_until_it_can_run(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Without the remembered time every pass would take the leases and read the state
    # of each waiting source.
    monkeypatch.setattr(settings, "knowledge_source_sync_request_gap_seconds", 120)
    last = (WALL + timedelta(seconds=setup.clock.t - 30)).isoformat()
    setup.ask(status="ok", last_synced_at=last)
    _pass()
    assert setup.turns.ran == [] and setup.pending() and setup.markers.writes == []
    reads, events = list(setup.markers.reads), list(setup.events)
    assert reads == [(ORG, NS, "decks")]
    for _ in range(5):  # 75 s on: still inside the 90 s left of the gap
        setup.clock.advance(15)
        _pass()
    assert setup.markers.reads == reads and setup.events == events and setup.turns.ran == []
    setup.clock.advance(15)
    _pass()
    assert setup.turns.ran == ["decks"] and not setup.pending()
    assert setup.markers.reads == reads * 3  # the wait, then the turn's start and end


def test_prompt_turns_share_one_document_allowance_per_sync_interval(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # An allowance counted per pass would let 15 passes an interval each spend it.
    monkeypatch.setattr(settings, "knowledge_source_sync_documents_per_turn", 3)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    setup.world.sources = []
    for name in ("a", "b", "c"):
        setup.ask(name)
    setup.turns.spend = 2
    _pass()
    assert (setup.turns.ran, setup.turns.left) == (["a", "b"], [3, 1])
    # Each turn's start and end; nothing of `c`, which the spent allowance left unread.
    served = [(ORG, NS, "a")] * 2 + [(ORG, NS, "b")] * 2
    assert setup.pending("c") and setup.markers.reads == served
    reads, events = list(setup.markers.reads), list(setup.events)
    setup.clock.advance(15)
    _pass()  # the same interval: nothing left, and no read to find that out
    assert setup.turns.ran == ["a", "b"] and setup.markers.reads == reads
    assert setup.events == events
    setup.clock.advance(900)
    _pass()
    assert (setup.turns.ran, setup.turns.left) == (["a", "b", "c"], [3, 1, 3])


def test_a_prompt_turn_mines_nothing(setup: _Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    # Mining calls a model: started on every request it would spend the namespace's
    # cap share outside the sync pass that accounts for it.
    monkeypatch.setattr(source_sync, "_turn_of", _TURN_OF)  # the folder turn itself
    setup.world.files = [_file("doc1", DOCS, "2026-01-01T00:00:00.000Z")]
    setup.ask()
    result, _ = _pass()
    assert (result.synced, result.changed, result.extracted) == (1, 1, 0)
    assert len(setup.world.upserts) == 1 and setup.world.mined == []
    assert "mined" not in _detail(setup.world) and not setup.pending()


def test_a_pass_reads_the_repository_registry_only_when_a_marker_waits(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A turn run on a registry never read would write its documents without the
    # repository tag the sync pass's turn gives them; an idle pass must not read it.
    from server.code.app.index import repo_registry
    from server.code.domain.index import repos

    reads: list[str] = []

    async def _refresh(**kw: Any) -> list[Any]:
        reads.append("registry")
        return []

    monkeypatch.setattr(repo_registry, "refresh_db_repos", _refresh)
    _pass()
    assert reads == [] and setup.turns.ran == []
    setup.ask()
    _pass()
    assert reads == ["registry"] and setup.turns.ran == ["decks"]
    setup.ask()
    setup.clock.advance(3600)
    monkeypatch.setattr(repos, "registry_unread", lambda: True)
    with pytest.raises(repos.RegistryUnread):
        _pass()
    assert setup.turns.ran == ["decks"] and setup.pending()


def test_the_pass_after_a_cut_resumes_after_the_last_key_walked(setup: _Setup) -> None:
    # A pass that started over would serve the first sources again and never the last.
    setup.world.sources = []
    for name in ("a", "b", "c"):
        setup.ask(name)

    async def _out_of_time(src: Any) -> None:
        if src.name == "a":
            setup.clock.advance(3600)

    setup.turns.during = _out_of_time
    result, cursor = _pass()
    assert setup.turns.ran == ["a"] and result.cut
    assert json.loads(cursor) == [ORG, NS, "a"]
    result, cursor = _pass(cursor)
    assert setup.turns.ran == ["a", "b", "c"] and not result.cut
    assert setup.markers.scans[-1] == (ORG, NS, "a") and cursor == RESET


def test_a_completed_walk_resets_the_cursor(setup: _Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    # A cursor left at the last key would hide every marker written before it.
    monkeypatch.setattr(store, "PAGE_SIZE", 2)
    setup.world.sources = []
    for name in ("a", "b", "c"):
        setup.ask(name)
    _, cursor = _pass()
    assert json.loads(cursor) == [ORG, NS, "b"]  # a full page: more may follow it
    _, cursor = _pass(cursor)
    assert setup.turns.ran == ["a", "b", "c"] and cursor == RESET
    setup.ask("a")
    _, cursor = _pass(cursor)
    assert setup.turns.ran == ["a", "b", "c", "a"] and cursor == RESET
    _, cursor = _pass(cursor)  # nothing waits: the cursor stays at the start
    assert cursor == RESET and setup.markers.scans[-1] == ("", "", "")


def test_twenty_markers_are_each_served_once_in_key_order(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Over several pages a marker must be neither skipped at a page's edge nor served twice.
    monkeypatch.setattr(store, "PAGE_SIZE", 8)
    setup.world.sources = []
    names = [f"s{i:02d}" for i in range(20)]
    for name in reversed(names):
        setup.ask(name)
    cursor = ""
    for _ in range(4):
        _, cursor = _pass(cursor)
    assert setup.turns.ran == names and cursor == RESET
    assert not any(setup.markers.pending.values())
    assert sorted(setup.markers.writes) == [(ORG, NS, name, False) for name in names]


def test_a_marker_in_a_deactivated_namespace_is_cleared_once(setup: _Setup) -> None:
    # Left pending, every pass would take the lease and read the registry for good.
    setup.ask()
    setup.world.inactive.add((ORG, NS))
    _pass()
    _pass()
    assert setup.turns.ran == []
    assert setup.markers.writes == [(ORG, NS, "decks", False)]
    assert setup.markers.reads == [(ORG, NS, "decks")]


def test_a_marker_under_an_open_erasure_is_left(setup: _Setup) -> None:
    # A row written after the erasure purged the table would outlast the erasure.
    setup.ask()
    setup.erasures.append({"scope_type": "namespace", "scope_value": NS})
    _pass()
    assert setup.turns.ran == [] and setup.pending() and setup.markers.writes == []
    reads = list(setup.markers.reads)
    setup.clock.advance(15)
    _pass()  # remembered: not read again inside the gap
    assert setup.markers.reads == reads
    # The sync pass's own turn leaves the marker too.
    asyncio.run(source_sync.run_sync())
    assert setup.turns.ran == ["decks"] and setup.pending()
    assert setup.markers.writes == [] and _sentinel(setup) in setup.markers.writes


def test_a_prompt_turn_is_recorded_under_the_request_worker(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Under the sync worker's name a request's spend and failures would read as the
    # pass's, and the request worker's row would show none.
    from server.knowledge.workers import source_requests as worker

    named: list[str] = []
    monkeypatch.setattr(source_sync, "set_worker_identity", lambda name, **kw: named.append(name))
    setup.ask()
    asyncio.run(worker.run_pass())
    assert named == ["knowledge_source_requests"]
    row = get_registry().snapshot()["knowledge_source_requests"]
    assert row["last_outcome"]["items_done"] == 1 and row["last_error"] is None

    async def _failing() -> list[tuple[str, str, str]]:
        ctx = pass_context.begin(requests.WORKER)
        try:
            await requests.run_once()
            return [(ctx.worker, *f[:2]) for f in ctx.failures]
        finally:
            pass_context.clear()

    setup.ask()
    setup.clock.advance(3600)
    setup.turns.status = "rate_limited"
    assert asyncio.run(_failing()) == [("knowledge_source_requests", "sync", "SourcesFailed")]
    asyncio.run(source_sync.run_sync())
    assert named[-1] == "knowledge_source_sync"


def test_a_prompt_turns_start_is_tagged_with_the_request_worker_alone(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The marker names no source id, so the start's reads name none, not an empty one.
    tags: list[str] = []
    get_source = source_sync.store.get_source

    async def _get_source(*a: Any, **kw: Any) -> Any:
        tags.append(query_settings()["log_comment"])
        return await get_source(*a, **kw)

    monkeypatch.setattr(source_sync.store, "get_source", _get_source)
    setup.ask()
    _pass()
    assert setup.turns.ran == ["decks"]
    start, *during = tags
    assert start == f"worker.{requests.WORKER}"
    # The state write reads the registration again inside the turn's ledger row.
    assert during and all(t.startswith(f"worker.{requests.WORKER}.turn st_") for t in during)


def test_a_prompt_turn_writes_one_state_row_and_at_most_two_marker_rows(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each extra row is a part in a table every namespace's code index reads.
    states: list[str] = []
    write_state = setup.world.write_state

    async def _counted(org: str, ns: str, name: str, **kw: Any) -> None:
        states.append(name)
        await write_state(org, ns, name, **kw)

    monkeypatch.setattr(source_sync.store, "write_state", _counted)
    src = setup.world.sources[0]
    setup.world.states["decks"] = {
        "state_value": "",
        "detail": json.dumps({"requested_at": ASKED}),
    }
    for _ in range(3):  # asked three times before the turn starts
        assert asyncio.run(source_ops.start_soon(src, setup.world.states["decks"]))
    _pass()
    assert setup.turns.ran == ["decks"] and states == ["decks"]
    assert setup.markers.writes == [(ORG, NS, "decks", True), (ORG, NS, "decks", False)]


async def _joined(src: KnowledgeSource) -> None:
    """A delivery that arrives while the turn runs: its request waits, so it joins it."""
    await source_push.request_sync(src)


@pytest.mark.parametrize("full", [False, True], ids=["plain", "full"])
def test_a_delivery_during_a_turn_renews_the_request(setup: _Setup, full: bool) -> None:
    # Cleared with the turn's own request, an edit made while the turn was listing
    # would wait for the next poll.
    setup.ask(**({"full": True} if full else {}))
    setup.turns.during, setup.turns.changed = _joined, 1
    _pass()
    renewed = _detail(setup.world)["requested_at"]
    assert setup.turns.ran == ["decks"] and renewed and renewed != ASKED
    assert datetime.fromisoformat(renewed).isoformat(timespec="microseconds") == renewed
    assert setup.pending() and "request_idle_at" not in _detail(setup.world)
    # The delivery wrote no state row of its own: the turn's one write carries the renewal.
    assert setup.markers.writes == [(ORG, NS, "decks", False), (ORG, NS, "decks", True)]
    # The renewed request starts one more turn, after the gap, and that one ends it.
    setup.turns.during = None
    setup.clock.advance(60)
    _pass()
    assert setup.turns.ran == ["decks"]
    setup.clock.advance(float(settings.knowledge_source_sync_request_gap_seconds))
    _pass()
    assert setup.turns.ran == ["decks", "decks"] and not setup.pending()
    assert "requested_at" not in _detail(setup.world)


def test_a_delivery_during_an_empty_turn_is_renewed_under_the_hold(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The write that renews the request also sets the hold when the turn wrote nothing:
    # the renewed request then waits a sync interval, not the gap.
    monkeypatch.setattr(settings, "knowledge_source_sync_request_gap_seconds", 120)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    setup.ask()
    setup.turns.during = _joined
    _pass()
    detail = _detail(setup.world)
    assert detail["requested_at"] != ASKED and setup.pending()
    assert detail["request_idle_at"] == detail["last_synced_at"]
    setup.turns.during = None
    setup.clock.advance(120)
    _pass()
    assert setup.turns.ran == ["decks"]
    setup.clock.advance(780)
    _pass()
    assert setup.turns.ran == ["decks", "decks"]


def test_a_delivery_during_a_full_turn_leaves_a_plain_request(setup: _Setup) -> None:
    # A renewal that kept `full` would list the whole source again for one edit.
    setup.ask(full=True)
    setup.turns.during, setup.turns.changed = _joined, 1
    _pass()
    detail = _detail(setup.world)
    assert detail["requested_at"] != ASKED and "full" not in detail


@pytest.mark.parametrize("ending", ["cut", "rate_limited"])
def test_an_incomplete_turn_keeps_its_request_and_the_marker(setup: _Setup, ending: str) -> None:
    # A renewal here would stamp a request the turn has not finished as a new one, and
    # a full request would lose its `full`.
    setup.ask(full=True)
    setup.turns.during = _joined
    setup.turns.cut, setup.turns.status = ending == "cut", "ok" if ending == "cut" else ending
    _pass()
    detail = _detail(setup.world)
    assert (detail["requested_at"], detail["full"]) == (ASKED, True)
    assert setup.pending() and "request_idle_at" not in detail


def test_an_empty_turn_that_served_a_request_holds_the_next_for_a_sync_interval(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Without the hold, notifications about items outside the source would buy a
    # provider listing every gap for as long as they keep coming.
    monkeypatch.setattr(settings, "knowledge_source_sync_request_gap_seconds", 120)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    setup.ask()
    _pass()
    ended = setup.clock.t
    assert _detail(setup.world)["request_idle_at"] == _detail(setup.world)["last_synced_at"]
    setup.deliver()
    assert setup.pending() and _detail(setup.world)["requested_at"] != ASKED
    while setup.clock.t + 60 < ended + 900:
        setup.clock.advance(60)
        setup.deliver()  # joins: the marker is pending
        _pass()
    assert setup.turns.ran == ["decks"] and setup.pending()
    setup.clock.advance(60)
    _pass()
    assert setup.turns.ran == ["decks", "decks"]
    # A turn that wrote a document ends the hold: the next request waits the gap only.
    setup.turns.changed = 1
    setup.deliver()
    setup.clock.advance(900)
    _pass()
    assert len(setup.turns.ran) == 3 and "request_idle_at" not in _detail(setup.world)
    setup.deliver()
    setup.clock.advance(120)
    _pass()
    assert len(setup.turns.ran) == 4


def test_an_empty_poll_with_no_request_holds_nothing(setup: _Setup) -> None:
    # A hold after every quiet poll would delay each edit's turn by a sync interval.
    asyncio.run(source_sync.run_sync())
    assert setup.turns.ran == ["decks"] and "request_idle_at" not in _detail(setup.world)
    setup.deliver()
    setup.clock.advance(float(settings.knowledge_source_sync_request_gap_seconds))
    _pass()
    assert setup.turns.ran == ["decks", "decks"]


def test_sync_now_is_not_held(setup: _Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    # A person who asks for a sync during a hold must not wait a sync interval for it.
    monkeypatch.setattr(settings, "knowledge_source_sync_request_gap_seconds", 120)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    setup.ask()
    _pass()
    setup.deliver()
    setup.clock.advance(60)
    _pass()  # the worker read the hold and waits
    assert setup.turns.ran == ["decks"] and _detail(setup.world)["request_idle_at"]
    monkeypatch.setattr(source_ops, "utc_now", lambda: WALL + timedelta(seconds=setup.clock.t))
    monkeypatch.setattr(source_ops, "_require_source_namespace", AsyncMock())
    body = KnowledgeSourceSyncNowInput(org=ORG, namespace=NS, name="decks")
    out = asyncio.run(source_ops.handle_knowledge_source_sync_now(body))
    assert not _detail(setup.world)["request_idle_at"]
    # The answer names the gap's end, not the hold's, and the turn starts then.
    last = datetime.fromisoformat(_detail(setup.world)["last_synced_at"])
    assert datetime.fromisoformat(out.starts_after) == last + timedelta(seconds=120)
    setup.clock.advance(120)
    _pass()
    assert setup.turns.ran == ["decks", "decks"]


def test_an_update_is_not_held(setup: _Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    # A person who changes a source's items during a hold must not wait a sync interval
    # for the turn that lists them.
    monkeypatch.setattr(settings, "knowledge_source_sync_request_gap_seconds", 120)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    setup.ask()
    _pass()
    setup.deliver()
    setup.clock.advance(60)
    _pass()  # the worker read the hold and waits
    assert setup.turns.ran == ["decks"] and _detail(setup.world)["request_idle_at"]
    monkeypatch.setattr(source_ops, "_require_source_namespace", AsyncMock())
    monkeypatch.setattr(source_push.store, "get", AsyncMock(return_value=None))  # no push setup
    body = KnowledgeSourceUpdateInput(org=ORG, namespace=NS, name="decks", include=["pdf"])
    asyncio.run(source_ops.handle_knowledge_source_update(body))
    detail = _detail(setup.world)
    assert detail["full"] is True and not detail["request_idle_at"]
    setup.clock.advance(120)
    _pass()
    assert setup.turns.ran == ["decks", "decks"]


def test_a_full_request_left_waiting_holds_no_sync_now(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A plain sync now leaves a waiting full request as it is, so it clears no hold: a
    # full request recorded under one would hold the person's request a sync interval
    # while the answer named the gap's end.
    monkeypatch.setattr(settings, "knowledge_source_sync_request_gap_seconds", 120)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    setup.ask()
    _pass()
    assert setup.turns.ran == ["decks"] and _detail(setup.world)["request_idle_at"]
    # `loom knowledge sync --full` whose pass did not finish the source.
    src = next(s for s in setup.world.sources if s.name == "decks")
    asyncio.run(source_ops.request_full_sync(src))
    assert not _detail(setup.world)["request_idle_at"]
    monkeypatch.setattr(source_ops, "utc_now", lambda: WALL + timedelta(seconds=setup.clock.t))
    monkeypatch.setattr(source_ops, "_require_source_namespace", AsyncMock())
    body = KnowledgeSourceSyncNowInput(org=ORG, namespace=NS, name="decks")
    setup.clock.advance(60)
    out = asyncio.run(source_ops.handle_knowledge_source_sync_now(body))
    detail = _detail(setup.world)
    assert detail["full"] is True and setup.pending()
    last = datetime.fromisoformat(detail["last_synced_at"])
    assert datetime.fromisoformat(out.starts_after) == last + timedelta(seconds=120)
    setup.clock.advance(60)
    _pass()
    assert setup.turns.ran == ["decks", "decks"]


def test_a_pending_that_loses_to_an_earlier_clear_leaves_the_request_to_the_poll(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The marker's row is ordered by the servers' clocks: a delivery's `pending` can
    # sort under the clear of the turn before it. The request must still be served.
    write = setup.markers.write

    async def _lost(org: str, ns: str, name: str, *, pending: bool, **kw: Any) -> None:
        await write(org, ns, name, pending=pending)
        setup.markers.pending[(org, ns, name)] = False  # the earlier clear reads back

    monkeypatch.setattr(store, "write", _lost)
    setup.deliver()
    assert _detail(setup.world)["requested_at"] and not setup.pending()
    setup.clock.advance(3600)
    result, _ = _pass()
    assert setup.turns.ran == [] and result.sources == 0
    asyncio.run(source_sync.run_sync())
    assert setup.turns.ran == ["decks"] and "requested_at" not in _detail(setup.world)


def test_a_clear_that_loses_costs_one_renewed_request(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A turn's clear can sort under the `pending` before it, so the marker still reads
    # pending at the turn's end. That costs one more turn, never one per pass.
    write = setup.markers.write
    lost = {"clears": 1}

    async def _first_clear_lost(org: str, ns: str, name: str, *, pending: bool, **kw: Any) -> None:
        await write(org, ns, name, pending=pending)
        if not pending and lost["clears"]:
            lost["clears"] -= 1
            setup.markers.pending[(org, ns, name)] = True  # the older `pending` reads back

    monkeypatch.setattr(store, "write", _first_clear_lost)
    setup.ask()
    setup.turns.changed = 1
    _pass()
    assert setup.turns.ran == ["decks"] and setup.pending()
    assert _detail(setup.world)["requested_at"] != ASKED
    for _ in range(6):
        setup.clock.advance(60)
        _pass()
    assert setup.turns.ran == ["decks", "decks"] and not setup.pending()
    assert "requested_at" not in _detail(setup.world)


def test_a_burst_against_a_rate_limited_source_makes_no_more_turns_than_polling(
    setup: _Setup,
) -> None:
    # Each prompt turn of a source its provider is rate limiting is another refused
    # request: a burst of deliveries must leave it to the poll.
    setup.world.states["decks"] = {
        "state_value": "",
        "detail": json.dumps({"status": "rate_limited", "last_synced_at": WALL.isoformat()}),
    }
    setup.turns.status = "rate_limited"
    for _ in range(4):
        for _ in range(50):
            setup.deliver()
        setup.clock.advance(300)
        result, _ = _pass()
        assert result.sources == 0
    assert setup.turns.ran == [] and _detail(setup.world)["requested_at"]
    assert setup.markers.writes == [] and _sentinel(setup) in setup.markers.writes
    asyncio.run(source_sync.run_sync())
    assert setup.turns.ran == ["decks"]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.asyncio
async def test_the_scan_skips_a_cleared_marker_and_a_pending_row_that_is_no_marker() -> None:
    # A scan that read a cleared marker's older version, or another key's `pending`,
    # would take a lease and read a registry row for nothing on every pass.
    def _row(org: str, key: str, value: str, version: int) -> str:
        return (
            "INSERT INTO loom.code_index_state (org, namespace, state_key, state_value, version)"
            f" VALUES ('{org}', 'team', '{key}', '{value}', {version})"
        )

    ch = LocalCH(
        ddl("code_index_state"),
        _row("a", "knowledge_source_request:decks", "pending", 1),
        _row("a", "knowledge_source_request:notes", "pending", 1),
        _row("a", "knowledge_source_request:notes", "", 2),  # cleared
        _row("a", "knowledge_source_retire:00000000-0000-0000-0000-000000000001", "pending", 1),
        _row("a", "knowledge_source:decks", "pending", 1),
        _row("a", "knowledge_source_requests", "pending", 1),
        _row("b", "knowledge_source_request:wiki", "", 1),
        _row("b", "knowledge_source_request:wiki", "pending", 2),  # asked again
    )
    assert await scan(("", "", ""), ch=ch) == [("a", "team", "decks"), ("b", "team", "wiki")]
    assert await scan(("a", "team", "decks"), ch=ch) == [("b", "team", "wiki")]
    assert await scan(("b", "team", "wiki"), ch=ch) == []
