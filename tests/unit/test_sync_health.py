"""A source's health and upstream budget as the surfaces show them
(`server.knowledge.app.sync_health`): the budgets of a source's method classes are taken
together in one store read, the pause reads as one instant, the rate reads null with a
note when the store does not answer, a reader who is no namespace admin reads no budget,
and `health_of` answers what `health_rows` answers over the same reads."""

from __future__ import annotations

import dataclasses
import json
import math
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.clients import slack
from server.core import gcra, upstream_budget
from server.core.upstream_budget import BudgetKey
from server.knowledge.api.models_catalog import KnowledgeSourceRate
from server.knowledge.app import sync_health
from server.knowledge.app.sync_health import RateState
from server.knowledge.domain.sources import KnowledgeSource
from server.observability import degradations
from server.settings import settings
from tests.unit.upstream_budget_fake import FakeBudgets

ORG, NS = "acme", "team"
INTERVAL = 600
NOW = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)


def _src(name: str = "handbook", kind: str = "web") -> KnowledgeSource:
    return KnowledgeSource(org=ORG, namespace=NS, name=name, kind=kind, source_id=f"s-{name}")


def _key(src: KnowledgeSource, method_class: str = "default") -> BudgetKey:
    return BudgetKey(ORG, f"source:{src.source_id}", src.kind, method_class)


def _row(
    budgets: FakeBudgets,
    *,
    declared: float | None = None,
    learned: float | None = None,
    paused_s: float | None = None,
    throttled: int = 0,
) -> gcra.State:
    hour = int(budgets.now // 3600)
    return dataclasses.replace(
        gcra.EMPTY,
        declared_rps=declared,
        learned_rps=learned,
        paused_until=budgets.now + paused_s if paused_s is not None else -math.inf,
        throttled=((hour, throttled),) if throttled else (),
    )


# ---- the budget as the wire shows it ----


_STATE = RateState(
    declared_rps=2.0, learned_rps=None, rate_rps=2.0, paused_until=None, throttled_24h=0
)


@pytest.mark.parametrize(
    ("state", "shown"),
    [
        (
            dataclasses.replace(_STATE, paused_until=NOW + timedelta(seconds=90, microseconds=5)),
            {"state": "paused", "paused_until": "2026-03-02T12:01:30+00:00"},
        ),
        (
            dataclasses.replace(_STATE, paused_until=NOW, throttled_24h=3),
            {"state": "throttled", "paused_until": "", "rate_limited_24h": 3},
        ),
        (_STATE, {"state": "ok", "declared_rps": 2.0, "rate_rps": 2.0}),
        (
            dataclasses.replace(_STATE, declared_rps=None, rate_rps=5.0),
            {"state": "ok", "declared_rps": None, "learned_rps": None, "rate_rps": 5.0},
        ),
        (None, {"state": "unknown", "declared_rps": None, "rate_rps": None, "paused_until": ""}),
    ],
    ids=["paused", "throttled", "ok", "ok-unknown-rate", "unknown"],
)
def test_rate_view(state: RateState | None, shown: dict[str, Any]) -> None:
    view = sync_health.rate_view(state, now=NOW).model_dump()
    assert {k: view[k] for k in shown} == shown


async def test_a_chat_sources_classes_are_taken_together(upstream_budgets: FakeBudgets) -> None:
    chat = _src("chat", kind="slack")
    rows = upstream_budgets.rows
    rows[_key(chat, "conversations.history")] = _row(
        upstream_budgets, declared=0.5, paused_s=30, throttled=2
    )
    rows[_key(chat, "users.info")] = _row(upstream_budgets, declared=1.0, paused_s=90, throttled=1)
    states = await sync_health.rate_states(ORG, [chat, _src()])
    assert set(states) == {"s-chat"}  # a source with no budget yet is absent
    state = states["s-chat"]
    assert (state.declared_rps, state.throttled_24h) == (0.5, 3)
    assert state.paused_until == datetime.fromtimestamp(upstream_budgets.now + 90, UTC)


async def test_rate_states_reads_one_store_call_per_thousand_budgets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []

    async def states_for(org: str, budgets: list[tuple[str, str, str]]) -> Any:
        calls.append(len(budgets))
        return {}

    monkeypatch.setattr(upstream_budget, "states_for", states_for)
    many = [_src(f"chat-{n}", kind="slack") for n in range(60)]
    await sync_health.rate_states(ORG, many)
    total = 60 * len(slack.METHOD_CLASSES)
    assert sum(calls) == total and len(calls) == math.ceil(total / upstream_budget.MAX_BUDGETS)


async def test_a_reader_who_is_no_admin_reads_no_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    async def states_for(*_: Any) -> Any:
        raise AssertionError("a reader who is no admin reads no budget")

    monkeypatch.setattr(upstream_budget, "states_for", states_for)
    assert await sync_health.rate_views(ORG, [_src()], admin=False, op="op") == {}
    assert await sync_health.rate_views(ORG, [], admin=True, op="op") == {}


async def test_an_unanswered_store_reads_null_with_a_note(upstream_budgets: FakeBudgets) -> None:
    upstream_budgets.down = True
    degradations.begin()
    assert await sync_health.rate_views(ORG, [_src()], admin=True, op="the.op") is None
    assert degradations.current() == ["the.op: rate_unread (Unavailable)"]


async def test_an_admin_reads_every_source_an_unknown_one_included(
    upstream_budgets: FakeBudgets,
) -> None:
    known, unknown = _src("known"), _src("unknown")
    upstream_budgets.rows[_key(known)] = _row(upstream_budgets, declared=2.0)
    views = await sync_health.rate_views(ORG, [known, unknown], admin=True, op="op")
    assert views == {
        "s-known": KnowledgeSourceRate(state="ok", declared_rps=2.0, rate_rps=2.0),
        "s-unknown": KnowledgeSourceRate(),
    }


# ---- a source's health from the reads its caller made ----


def _synced(seconds_ago: float) -> dict[str, str]:
    """A sync state row as `read_states_of` answers it: a turn that ended ok."""
    at = (NOW - timedelta(seconds=seconds_ago)).isoformat()
    return {"state_value": "", "detail": json.dumps({"status": "ok", "last_synced_at": at})}


async def test_health_rows_is_health_of(
    upstream_budgets: FakeBudgets, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Over the same reads `health_of` answers what `health_rows` answers, and
    `health_rows` makes no store call: a caller that holds the states reads nothing."""
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", INTERVAL)
    monkeypatch.setattr(sync_health, "utc_now", lambda: NOW)
    upstream_budgets.now = NOW.timestamp()
    current, paused, unread = _src("current"), _src("paused"), _src("unread")
    upstream_budgets.rows[_key(paused)] = _row(upstream_budgets, paused_s=90)
    states = {(NS, "current"): _synced(60), (NS, "paused"): _synced(60)}
    reads: list[dict[tuple[str, str], str]] = []

    async def read_states_of(org: str, sources: dict[tuple[str, str], str]) -> Any:
        reads.append(dict(sources))
        return states

    monkeypatch.setattr(sync_health.store, "read_states_of", read_states_of)
    health = await sync_health.health_of(ORG, [current, paused, unread])
    assert reads == [{(NS, n): f"s-{n}" for n in ("current", "paused", "unread")}]
    until = NOW + timedelta(seconds=90)
    assert {k: (h.state, h.paused_until) for k, h in health.items()} == {
        "s-current": ("current", None),
        "s-paused": ("paused", until),
        "s-unread": ("unknown", None),
    }
    assert health["s-paused"].lag_bound_s == 3 * INTERVAL

    async def no_read(*_: Any, **__: Any) -> Any:
        raise AssertionError("health_rows reads no store")

    monkeypatch.setattr(sync_health.store, "read_states_of", no_read)
    monkeypatch.setattr(upstream_budget, "states_for", no_read)
    rows = sync_health.health_rows([current, paused, unread], states, {"s-paused": until}, NOW)
    assert rows == health


async def test_health_of_reads_an_unanswered_budget_store_as_no_pause(
    upstream_budgets: FakeBudgets, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def read_states_of(org: str, sources: dict[tuple[str, str], str]) -> Any:
        return {(NS, "handbook"): _synced(60)}

    monkeypatch.setattr(sync_health.store, "read_states_of", read_states_of)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", INTERVAL)
    monkeypatch.setattr(sync_health, "utc_now", lambda: NOW)
    upstream_budgets.down = True
    degradations.begin()
    [health] = (await sync_health.health_of(ORG, [_src()])).values()
    assert (health.state, health.paused_until) == ("current", None)
    assert degradations.current() == ["knowledge.source.health: rate_unread (Unavailable)"]


def test_a_source_a_dependency_outage_held_reads_by_age(monkeypatch: pytest.MonkeyPatch) -> None:
    """A held turn charged nothing and did not fail: the source is current within its
    bound and behind past it, never not syncing."""
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", INTERVAL)

    def held(seconds_ago: float) -> dict[str, str]:
        at = (NOW - timedelta(seconds=seconds_ago)).isoformat()
        detail = {"status": "dependency_hold", "last_synced_at": at}
        return {"state_value": "", "detail": json.dumps(detail)}

    recent, old = _src("recent"), _src("old")
    states = {(NS, "recent"): held(60), (NS, "old"): held(100 * INTERVAL)}
    rows = sync_health.health_rows([recent, old], states, {}, NOW)
    assert (rows["s-recent"].state, rows["s-old"].state) == ("current", "behind")
