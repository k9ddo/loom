# ruff: noqa: F811 — the `store` fixture is imported and named in signatures
"""A cards run: steps under the registration's own claim, each reading the head again and
writing at most CARDS_PER_STEP changed cards; the values read once per run; a run that
starts beside a change, in a task of its own that carries no caller and no worker pass;
a re-check that stored another description of the tables starting one, and the check
worker's pass never building cards itself.

A defect these fail on: a run that writes from a stale or removed head, writes again what
did not change, reads the values once per step, loops on cards a hold keeps, runs inside
a pass a stop cuts, holds the namespace's claim, or lets a burst of changes run at once."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import pytest

from server.auth.context import current_auth
from server.core import background, leases
from server.knowledge.app import writes
from server.knowledge.domain.sources import LIVE_CARDS_ACTOR
from server.knowledge.store.documents import StoredCopy
from server.live.app import cards as live_cards
from server.live.app import registrations
from server.live.app import sources as handlers
from server.live.domain import cards
from server.live.domain.cards import ColumnValues
from server.live.domain.model import SourceRow
from server.live.store import remote_clickhouse
from server.live.store import specs as spec_store
from server.memory.app.provenance import writer_actor
from server.workers import pass_context
from tests.fixtures.live.clickhouse import clickhouse_registration, source_row
from tests.unit.test_live_recheck import Told, _ready, told  # noqa: F401 — fixture reuse
from tests.unit.test_live_sources import Store, store  # noqa: F401 — fixture reuse

KEY = ("acme", "team", "events")
CLAIM = "live.cards/acme/team/events"


def _row(tables: int = 20, **kw: Any) -> SourceRow:
    objects = [f"db.t{i:02d}" for i in range(tables)]
    described = [
        {"object": o, "comment": f"Table {o}.", "columns": [{"name": "id", "type": "UInt64"}]}
        for o in objects
    ]
    return source_row(
        clickhouse_registration(),
        **{"objects": objects, "objects_json": json.dumps(described), "check_state": "ready"} | kw,
    )


@dataclass
class World:
    """The registration a run reads, the cards stored under its prefix, and what the run
    did: claims taken, heads read, value reads, writes, retirements and publications."""

    row: SourceRow | None = field(default_factory=_row)
    stored: dict[str, StoredCopy] = field(default_factory=dict)
    held: bool = True
    # Cards a legal hold keeps when the run retires them.
    holds: set[str] = field(default_factory=set)
    claims: list[tuple[str, float]] = field(default_factory=list)
    heads: list[bool] = field(default_factory=list)
    value_reads: int = 0
    writes: list[dict[str, Any]] = field(default_factory=list)
    retires: list[str] = field(default_factory=list)
    published: list[tuple[str, str]] = field(default_factory=list)

    def steps(self) -> int:
        return len(self.claims)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[World]:
    w = World()

    @asynccontextmanager
    async def holding(name: str, *, ttl_s: float, wait_s: float = 0.0) -> AsyncIterator[bool]:
        w.claims.append((name, ttl_s))
        yield w.held

    async def row(org: str, ns: str, name: str, *, fresh: bool = False) -> SourceRow | None:
        w.heads.append(fresh)
        return w.row

    async def header(org: str, ns: str, name: str, digest: str) -> dict[str, Any]:
        return {"description": "Events.", "cards": {}}

    async def read_values(row: SourceRow) -> dict[str, dict[str, ColumnValues]]:
        w.value_reads += 1
        return {}

    async def stored(org: str, ns: str, prefix: str) -> dict[str, StoredCopy]:
        return {u: c for u, c in w.stored.items() if u.startswith(prefix)}

    async def upsert(body: Any, **kw: Any) -> None:
        w.writes.append(
            {
                "uri": body.source_uri,
                "actor": writer_actor(),
                "auth": current_auth(),
                "pass": pass_context.current(),
                "route": kw["review_route"],
                "class": body.source_class,
            }
        )
        revision = body.metadata["source_revision"]
        w.stored[body.source_uri] = StoredCopy(body.source_uri, LIVE_CARDS_ACTOR, revision, "", "")

    async def retire(org: str, ns: str, uri: str) -> tuple[int, int]:
        w.retires.append(uri)
        if uri in w.holds:
            return 0, 1
        w.stored.pop(uri)
        return 1, 0

    monkeypatch.setattr(leases, "holding", holding)
    monkeypatch.setattr(registrations, "row", row)
    monkeypatch.setattr(spec_store, "header", header)
    monkeypatch.setattr(live_cards, "read_values", read_values)
    monkeypatch.setattr(live_cards, "_stored", stored)
    monkeypatch.setattr(writes, "handle_knowledge_upsert", upsert)
    monkeypatch.setattr(live_cards, "_retire", retire)
    monkeypatch.setattr(live_cards, "publish", lambda *where: w.published.append(where))
    monkeypatch.setattr(live_cards, "_RUNS", asyncio.Semaphore(live_cards.CARDS_RUNS_AT_ONCE))
    yield w


async def test_twenty_cards_take_three_steps_with_the_values_read_once(world: World) -> None:
    assert await live_cards.run_cards(*KEY) is True
    assert world.steps() == 3 and world.value_reads == 1
    assert world.claims[0] == (CLAIM, leases.claim_ttl_s(live_cards.CARDS_STEP_S))
    assert world.heads == [True, True, True]
    assert len(world.writes) == 20 and len({w["uri"] for w in world.writes}) == 20
    assert {(w["actor"], w["route"], w["class"]) for w in world.writes} == {
        (LIVE_CARDS_ACTOR, "internal:live-schema-cards", "derived")
    }
    assert world.published == [("acme", "team")]
    # Nothing changed since: one step writes nothing, and the index is left as it is.
    world.claims.clear()
    assert await live_cards.run_cards(*KEY) is True
    assert world.steps() == 1 and len(world.writes) == 20 and world.published == [("acme", "team")]


async def test_a_card_of_another_writer_or_revision_is_written_again(world: World) -> None:
    await live_cards.run_cards(*KEY)
    first = cards.card_address("events", "db.t00")
    second = cards.card_address("events", "db.t01")
    world.stored[first] = world.stored[first]._replace(actor="human:dana@example.com")
    world.stored[second] = world.stored[second]._replace(revision="0" * 64)
    world.writes.clear()
    await live_cards.run_cards(*KEY)
    assert sorted(w["uri"] for w in world.writes) == [first, second]


async def test_a_table_left_out_retires_its_card_and_a_held_card_ends_the_run(
    world: World,
) -> None:
    await live_cards.run_cards(*KEY)
    world.row = _row(tables=8)
    gone = sorted(cards.card_address("events", f"db.t{i:02d}") for i in range(8, 20))
    world.holds = set(gone)
    world.claims.clear()
    world.published.clear()
    await live_cards.run_cards(*KEY)
    # Every retirement a hold refuses is tried once, in one step, and the run ends there.
    assert world.retires == gone and world.steps() == 1 and world.published == []
    world.holds.clear()
    world.retires.clear()
    world.claims.clear()
    await live_cards.run_cards(*KEY)
    assert world.retires == gone[:8] + gone[8:] and world.steps() == 2
    assert world.published == [("acme", "team")]


@pytest.mark.parametrize(
    "row",
    [None, _row(deleted=1), _row(check_state="refused")],
    ids=["missing", "removed", "refused"],
)
async def test_a_missing_removed_or_refused_registration_is_left_as_it_is(
    world: World, row: SourceRow | None
) -> None:
    world.row = row
    assert await live_cards.run_cards(*KEY, publish_always=True) is True
    assert world.writes == [] and world.value_reads == 0 and world.published == []


async def test_a_run_stops_at_its_step_bound(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(live_cards, "CARDS_PER_STEP", 1)
    monkeypatch.setattr(live_cards, "CARDS_RUN_STEPS", 2)
    await live_cards.run_cards(*KEY)
    assert world.steps() == 2 and len(world.writes) == 2 and world.value_reads == 1


async def test_a_claim_another_process_holds_is_tried_again_then_left(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    slept: list[float] = []

    async def sleep(s: float) -> None:
        slept.append(s)

    monkeypatch.setattr(live_cards.asyncio, "sleep", sleep)
    world.held = False
    await live_cards._refresh_soon(*KEY)
    assert world.steps() == live_cards.CARDS_LEASE_TRIES == 3
    assert slept == [live_cards.CARDS_LEASE_WAIT_S] * 3 and world.writes == []


async def test_a_cut_cards_run_is_noted_and_never_raises(
    world: World, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    @asynccontextmanager
    async def cut(name: str, *, ttl_s: float, wait_s: float = 0.0) -> AsyncIterator[bool]:
        yield True
        raise leases.ClaimExpired(name)

    monkeypatch.setattr(leases, "holding", cut)
    await live_cards._refresh_soon(*KEY)
    assert "the run failed: ClaimExpired" in caplog.text


async def test_a_run_scheduled_in_a_stopped_pass_still_writes(world: World) -> None:
    async def in_a_pass() -> None:
        ctx = pass_context.begin("live-source-check")
        ctx.stopped.set()
        live_cards.schedule_refresh(*KEY)

    await asyncio.create_task(in_a_pass())
    assert await background.drain_task_sets(timeout_s=5)
    assert len(world.writes) == 20
    assert {(w["pass"], w["auth"]) for w in world.writes} == {(None, None)}


async def test_cards_runs_bounded(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    running, most = 0, 0

    async def run_cards(org: str, ns: str, name: str, *, publish_always: bool = False) -> bool:
        nonlocal running, most
        running += 1
        most = max(most, running)
        await asyncio.sleep(0.02)
        running -= 1
        return True

    monkeypatch.setattr(live_cards, "run_cards", run_cards)
    for i in range(5):
        live_cards.schedule_refresh("acme", "team", f"events{i}")
    assert await background.drain_task_sets(timeout_s=5)
    assert most == live_cards.CARDS_RUNS_AT_ONCE == 2


async def test_value_reads_end_at_their_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    typed = json.dumps(
        [{"object": "db.events", "columns": [{"name": "service", "type": "String"}]}]
    )
    row = source_row(
        clickhouse_registration(),
        objects_json=typed,
        attested_objects=["db.events"],
        value_columns=["db.events.service"],
    )

    @asynccontextmanager
    async def client_for(row: SourceRow, host: str) -> AsyncIterator[Any]:
        yield object()

    async def hang(client: Any, sql: str, params: Any = None, **kw: Any) -> Any:
        await asyncio.sleep(30)

    from server.live.app.engines import clickhouse as ch_engine

    monkeypatch.setattr(ch_engine, "client_for", client_for)
    monkeypatch.setattr(remote_clickhouse, "query", hang)
    monkeypatch.setattr(live_cards, "VALUES_S", 0.05)
    values = await asyncio.wait_for(live_cards.read_values(row), timeout=5)
    assert values == {"db.events": {"service": ColumnValues(reason=cards.NOT_FINISHED)}}


# ---- the re-check that starts a run


async def test_recheck_schedules_cards_on_schema_change(
    store: Store, told: Told, monkeypatch: pytest.MonkeyPatch
) -> None:
    claims_at_schedule: list[set[str]] = []

    def schedule(*key: str) -> None:
        claims_at_schedule.append(set(store.held))
        store.refreshes.append(key)

    monkeypatch.setattr(live_cards, "schedule_refresh", schedule)
    _ready(store)
    await handlers.recheck(*KEY, notify=False)
    # The target described the tables again: one run, once the namespace's claim is free.
    assert store.refreshes == [KEY] and claims_at_schedule == [set()]
    await handlers.recheck(*KEY, notify=False)
    assert store.refreshes == [KEY]  # the same description
    store.target.grants.append("GRANT INSERT ON db.events TO reader")
    row = await handlers.recheck(*KEY, notify=False)
    assert row is not None and row["check_state"] == "refused"
    assert store.refreshes == [KEY]  # a failed check keeps the stored description
