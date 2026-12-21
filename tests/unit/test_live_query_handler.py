"""`live.query` resolves each call without a read upstream, runs the calls in parallel
through the broker and answers them in request order. An address in a namespace the caller
cannot read answers exactly as a missing one, close matches come only from namespaces the
caller reads, and a refused call says why in fixed words that name the parameter at fault."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.clients import upstream_draw
from server.code.domain import units
from server.core import ratelimit, read_envelope
from server.core.errors import ValidationError
from server.core.logging_config import request_id_var
from server.core.read_envelope import ReplyBudget
from server.live.api.models import LiveCallEstimate, LiveCallIn, LiveCallResult, LiveQueryInput
from server.live.app import broker, query, registrations
from server.live.domain import jsonrows, outcomes
from server.live.domain.model import (
    EngineAnswer,
    Estimate,
    Leg,
    LegContext,
    LegFailure,
    LegStats,
    Param,
    Registration,
    SourceRow,
    Spec,
)
from server.live.store import sources
from server.live.store import specs as spec_store
from server.live.store.specs import ActiveOp
from server.settings import settings
from tests.fixtures.live.audit import audit_rows
from tests.fixtures.live.clickhouse import ch_operation, clickhouse_registration, source_row
from tests.fixtures.live.registrations import ScriptedReach, reach

OP = ch_operation(
    params=(Param("service", "string", required=True), Param("limit", "int", min=1, max=100))
)
RECENT = ch_operation("recent", params=(Param("since", "datetime", required=True),))
WINDOW = replace(
    ch_operation(
        "errors",
        params=(
            Param("start", "datetime", required=True, pair="end", max_range_s=86_400),
            Param("end", "datetime", required=True, pair="start"),
            Param("service", "string", narrows=True),
        ),
    ),
    ingestion_lag_s=300.0,
)
NOW = datetime(2026, 1, 1, tzinfo=UTC)


class TableEngine:
    """A runner that answers each leg a table after `delay_s`, or raises its scripted
    failure, drawing one call from the budget and reserving its rows' bytes."""

    def __init__(self, delay_s: float = 0.0) -> None:
        self.delay_s = delay_s
        self.failures: dict[str, LegFailure] = {}
        self.calls: list[Leg] = []
        self.reserved_during: int = 0
        # When each leg's call started, and the reply budget each call ran under.
        self.started: dict[str, float] = {}
        self.budgets: list[int | None] = []
        # A leg's scripted answer, in place of its table.
        self.answers: dict[str, EngineAnswer] = {}

    async def __call__(self, leg: Leg, ctx: LegContext, /) -> EngineAnswer:
        await upstream_draw.draw()
        self.calls.append(leg)
        self.started[leg.id] = time.monotonic()
        self.budgets.append(read_envelope.current_budget().chars)
        if self.delay_s:
            await asyncio.sleep(self.delay_s)
        if (failure := self.failures.get(leg.id)) is not None:
            raise failure
        if (answer := self.answers.get(leg.id)) is not None:
            return answer
        assert leg.operation is not None
        builder = jsonrows.TableBuilder(
            leg.operation.columns,
            fields=leg.fields,
            max_bytes=1 << 20,
            max_rows=None,
            reserve=broker.reserve_result_bytes,
        )
        builder.add(["2026-01-01", 3])
        self.reserved_during = broker._RESULTS.reserved
        table = builder.build(exact=True)
        return EngineAnswer(
            table=table,
            bytes=builder.bytes,
            stats=LegStats(elapsed_ms=1, upstream_calls=1),
            as_of=NOW,
        )


@pytest.fixture
def engine() -> TableEngine:
    return TableEngine()


@pytest.fixture
def caller(monkeypatch: pytest.MonkeyPatch) -> ScriptedReach:
    who = reach(hidden=False)
    monkeypatch.setattr(query, "current_auth", lambda: None)
    monkeypatch.setattr(broker, "request_reach", lambda auth: who)
    return who


@dataclass
class Store:
    """The registrations the store holds, each with `OP` approved, the heads read, and the
    stored rows a refusal's rewrite reads (none unless a test adds one)."""

    held: dict[tuple[str, str], Registration]
    read: list[tuple[str, str]] = field(default_factory=list)
    rows: dict[tuple[str, str], SourceRow] = field(default_factory=dict)


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch, engine: TableEngine) -> Store:
    pairs = (("team", "events"), ("team", "orders"), ("ops", "jobs"), ("hidden", "events"))
    held = Store({(ns, name): clickhouse_registration(name, namespace=ns) for ns, name in pairs})

    async def head(org: str, namespace: str, name: str, *, fresh: bool = False) -> Any:
        held.read.append((namespace, name))
        return held.held.get((namespace, name))

    async def active_spec(reg: Registration) -> Spec:
        ops = {OP.id: OP, "recent": RECENT, "errors": WINDOW}
        return Spec(reg.active_spec, reg.namespace, reg.source_name, ops)

    async def no_namespaces(org: str, *, limit: int, ch: Any = None) -> list[str]:
        return []

    async def row(org: str, namespace: str, name: str, *, fresh: bool = False) -> Any:
        return held.rows.get((namespace, name))

    monkeypatch.setattr(registrations, "head", head)
    monkeypatch.setattr(registrations, "row", row)
    monkeypatch.setattr(registrations, "active_spec", active_spec)
    # No close matches unless a test lists namespaces.
    monkeypatch.setattr(sources, "ready_namespaces", no_namespaces)
    monkeypatch.setattr(
        query.engines,
        "adapter",
        lambda e: SimpleNamespace(runner=engine) if e == "clickhouse" else None,
    )
    return held


@dataclass
class Catalogue:
    """The ready registrations close matches come from, each with `OP` approved, the
    namespaces whose registrations were read, and how many more there are past them."""

    heads: list[tuple[str, str]]
    unsearched: int = 0
    asked: list[list[str]] = field(default_factory=list)


@pytest.fixture
def catalogue(monkeypatch: pytest.MonkeyPatch, store: Store) -> Catalogue:
    held = Catalogue([("hidden", "events"), ("ops", "jobs"), ("team", "events")])

    async def ready_namespaces(org: str, *, limit: int, ch: Any = None) -> list[str]:
        return sorted({ns for ns, _ in held.heads})

    async def ready_heads(org: str, namespaces: Any, *, limit: int, ch: Any = None) -> Any:
        held.asked.append(list(namespaces))
        rows = [
            {"namespace": ns, "source_name": name, "active_spec": "spec-1"}
            for ns, name in held.heads
            if ns in namespaces
        ]
        return rows, len(rows) + held.unsearched

    async def active_operations(org: str, keys: Any, *, ch: Any = None) -> Any:
        return {(ns, name): (ActiveOp(OP, "ok"),) for ns, name, _ in keys}

    monkeypatch.setattr(sources, "ready_namespaces", ready_namespaces)
    monkeypatch.setattr(sources, "ready_heads", ready_heads)
    monkeypatch.setattr(spec_store, "active_operations", active_operations)
    return held


async def _drain() -> None:
    while pending := [t for t in broker._TASKS if not t.done()]:
        await asyncio.gather(*pending, return_exceptions=True)


def _input(*calls: dict[str, Any], **kw: Any) -> LiveQueryInput:
    return LiveQueryInput(org="acme", calls=[LiveCallIn(**c) for c in calls], **kw)


def _call(op: str = "team/events/daily", **kw: Any) -> dict[str, Any]:
    return {"op": op, "params": {"service": "api"}} | kw


# ---- addresses


@pytest.mark.parametrize(
    ("address", "parsed"),
    [
        ("team/events/daily", ("team", "events", "daily")),
        ("team-a/web-logs/p99_latency", ("team-a", "web-logs", "p99_latency")),
        ("team/composite/weekly-report", ("team", "composite", "weekly-report")),
        ("team/events", None),
        ("/events/daily", None),
        ("team//daily", None),
        ("Team/events/daily", None),
        ("a/b/team/events/daily", None),
        ("team/Events/daily", None),
        ("team/events/Daily", None),
        ("team/events/daily-x", None),
        ("team/events/d", None),
    ],
)
def test_an_address_names_namespace_source_and_operation(
    address: str, parsed: tuple[str, str, str] | None
) -> None:
    assert query.parse_address(address) == parsed


# ---- running


async def test_calls_run_in_parallel_and_answer_in_request_order(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    engine.delay_s = 0.3
    addresses = [
        "team/events/daily",
        "ops/jobs/daily",
        "team/orders/daily",
        "team/events/daily",
        "ops/jobs/daily",
    ]
    started = time.monotonic()
    out = await query.handle_live_query(
        _input(
            *(_call(a, id=f"q{i}", params={"service": f"s{i}"}) for i, a in enumerate(addresses))
        )
    )
    assert time.monotonic() - started < 1.2
    assert [(c.id, c.op, c.status) for c in out.calls] == [
        (f"q{i}", a, "ok") for i, a in enumerate(addresses)
    ]
    first = out.calls[0]
    assert first.source is not None and (first.source.namespace, first.source.name) == (
        "team",
        "events",
    )
    assert first.columns == [("day", "Date"), ("n", "UInt64")]
    assert first.rows == [{"day": "2026-01-01", "n": 3}]
    assert (first.row_count, first.rows_total, first.truncated) == (1, 1, False)
    assert first.as_of == NOW and first.operation_digest
    assert out.request_id
    # One coverage leg per call, a repeated source told apart.
    assert out.coverage is not None and out.coverage.complete
    assert [leg.leg for leg in out.coverage.legs] == [
        "live:team/events",
        "live:ops/jobs",
        "live:team/orders",
        "live:team/events#2",
        "live:ops/jobs#2",
    ]
    # Every byte the rows reserved is given back once the request answered.
    assert engine.reserved_during > 0 and broker._RESULTS.reserved == 0


@pytest.mark.parametrize("divisor", [None, 24])
async def test_five_calls_on_three_sources_answer_their_own_statuses(
    caller: ScriptedReach,
    store: Store,
    engine: TableEngine,
    monkeypatch: pytest.MonkeyPatch,
    divisor: int | None,
) -> None:
    """With 24 processes the org's share is its floor, 4: the fifth call waits for a
    slot, and still answers its own status."""
    if divisor is not None:
        monkeypatch.setattr(ratelimit, "effective_divisor", lambda *, shared: divisor)
        assert broker.org_cap() == 4
    engine.delay_s = 0.2
    engine.failures["c2"] = LegFailure("rate_limited", None, retry_after_s=5.0, breaker=False)
    engine.failures["c3"] = LegFailure(
        "unavailable", "upstream_error", detail={"class": "limit", "identifier": ""}
    )
    addresses = [
        "team/events/daily",
        "team/orders/daily",
        "ops/jobs/daily",
        "team/events/daily",
        "team/orders/daily",
    ]
    out = await query.handle_live_query(
        _input(*(_call(a, params={"service": f"s{i}"}) for i, a in enumerate(addresses)))
    )
    assert [(c.id, c.status, c.reason) for c in out.calls] == [
        ("c0", "ok", None),
        ("c1", "ok", None),
        ("c2", "rate_limited", None),
        ("c3", "unavailable", "upstream_error"),
        ("c4", "ok", None),
    ]
    assert out.calls[2].retry_after_s == 5.0
    first = min(engine.started.values())
    if divisor is None:
        assert max(engine.started.values()) - first < 0.05
    else:
        assert max(engine.started[f"c{i}"] for i in range(4)) - first < 0.05
        assert engine.started["c4"] - first >= 0.15


async def test_an_unreadable_namespace_answers_as_a_missing_one(
    caller: ScriptedReach, store: Store
) -> None:
    out = await query.handle_live_query(
        _input(_call("hidden/events/daily", id="a"), _call("team/nowhere/daily", id="a"))
    )
    hidden, missing = out.calls
    assert hidden.status == missing.status == "not_found"
    assert hidden.model_dump(exclude={"op", "rewrite"}) == missing.model_dump(
        exclude={"op", "rewrite"}
    )
    assert hidden.rewrite is not None and missing.rewrite is not None
    assert (
        hidden.rewrite["text"].replace("hidden/events", "team/nowhere") == missing.rewrite["text"]
    )
    assert hidden.rewrite["operations"] == missing.rewrite["operations"]
    # The hidden namespace's registration was never read.
    assert ("hidden", "events") not in store.read


async def test_close_matches_come_only_from_readable_namespaces(
    caller: ScriptedReach, store: Store, catalogue: Catalogue
) -> None:
    catalogue.unsearched = 3
    out = await query.handle_live_query(_input(_call("team/events/dialy")))
    [call] = out.calls
    assert call.status == "not_found" and call.source is None
    assert catalogue.asked == [["ops", "team"]]
    assert call.rewrite is not None
    matches = [m["op"] for m in call.rewrite["operations"]]
    assert matches[0] == "team/events/daily" and all(not m.startswith("hidden/") for m in matches)
    best = call.rewrite["operations"][0]
    assert best["example"] == {"op": "team/events/daily", "params": {"service": "api"}}
    assert {"name": "limit", "type": "int", "required": False} in best["params"]
    assert call.rewrite["text"].startswith("No operation team/events/dialy that you can read.")
    assert "Close matches: team/events/daily" in call.rewrite["text"]
    assert "3 more live sources you can read were not searched" in call.rewrite["text"]


async def test_one_address_sent_twice_is_ranked_once(
    caller: ScriptedReach, store: Store, catalogue: Catalogue, monkeypatch: pytest.MonkeyPatch
) -> None:
    ranked: list[str] = []
    real = query._ranked

    async def counted(requested: str, found: Any) -> Any:
        ranked.append(requested)
        return await real(requested, found)

    monkeypatch.setattr(query, "_ranked", counted)
    out = await query.handle_live_query(
        _input(_call("team/evnts/daily"), _call("team/evnts/daily"), _call("ops/jbs/daily"))
    )
    assert [c.status for c in out.calls] == ["not_found"] * 3
    assert out.calls[0].rewrite == out.calls[1].rewrite
    assert ranked == ["team/evnts/daily", "ops/jbs/daily"]


async def test_only_the_first_addresses_of_a_request_are_ranked(
    caller: ScriptedReach, store: Store, catalogue: Catalogue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(query, "_RANKINGS_MAX", 2)
    out = await query.handle_live_query(
        _input(*(_call(f"team/evnts{i}/daily") for i in range(3)), _call("team/evnts0/daily"))
    )
    first, second, past, again = out.calls
    assert first.rewrite is not None and first.rewrite["operations"]
    assert second.rewrite is not None and second.rewrite["operations"]
    assert past.rewrite == {
        "operations": [],
        "text": "No operation team/evnts2/daily that you can read.",
    }
    assert again.rewrite == first.rewrite


async def test_a_store_that_fails_under_close_matches_keeps_every_answer(
    caller: ScriptedReach,
    store: Store,
    catalogue: Catalogue,
    engine: TableEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def failing(org: str, namespaces: Any, *, limit: int, ch: Any = None) -> Any:
        raise ConnectionError("store down")

    monkeypatch.setattr(sources, "ready_heads", failing)
    out = await query.handle_live_query(_input(_call(), _call("team/evnts/daily")))
    answered, missing = out.calls
    assert answered.status == "ok" and answered.row_count == 1
    assert (missing.status, missing.source) == ("not_found", None)
    assert missing.rewrite == {
        "operations": [],
        "text": "No operation team/evnts/daily that you can read.",
    }


def _sources(n: int, ops: int) -> list[Any]:
    return [
        (
            f"team/src{i}",
            [(f"team/src{i}/op{j}", replace(OP, id=f"op{j}", title=f"Op {j}")) for j in range(ops)],
        )
        for i in range(n)
    ]


async def test_past_the_ranked_bound_the_nearest_sources_are_ranked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Over `_RANKED_OPS` operations, the sources whose address is nearest the requested
    one's are ranked, so a typo of the last source's operation still finds it."""
    monkeypatch.setattr(query, "_RANKED_OPS", 8)
    found = _sources(30, 4) + [("team/orders", [("team/orders/daily_totals", OP)])]
    ranked = await query._ranked("team/orders/daily_totls", found)
    assert ranked[0][0] == "team/orders/daily_totals"


async def test_alike_candidates_rank_in_their_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Of candidates equally alike, the earlier ranks first, and a later one never
    displaces it once the five are full."""
    found = _sources(1, 8)
    ranked = await query._ranked("team/src0/opx", found)
    assert [a for a, _ in ranked] == [f"team/src0/op{j}" for j in range(query.SUGGESTIONS_MAX)]


async def test_a_ranking_gives_the_event_loop_turns(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(query, "_YIELD_EVERY", 4)
    turns = 0

    async def ticker() -> None:
        nonlocal turns
        while True:
            turns += 1
            await asyncio.sleep(0)

    tick = asyncio.create_task(ticker())
    await asyncio.sleep(0)
    before = turns
    await query._ranked("team/src0/opx", _sources(4, 8))
    tick.cancel()
    assert turns - before >= 32 // 4


async def test_a_wrongly_typed_parameter_is_refused_naming_it_and_nothing_runs(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    out = await query.handle_live_query(
        _input(_call(params={"service": "api", "limit": "10"}), _call(params={"nope": 1}))
    )
    wrong_type, unknown = out.calls
    assert (wrong_type.status, wrong_type.reason) == ("refused", "param_invalid")
    assert wrong_type.rewrite is not None
    assert (wrong_type.rewrite["param"], wrong_type.rewrite["value"]) == ("limit", "10")
    assert wrong_type.rewrite["schema"]["type"] == "int"
    assert "Send it as a JSON number" in wrong_type.rewrite["text"]
    assert wrong_type.source is not None
    assert unknown.rewrite is not None and unknown.rewrite["schema"] is None
    assert "it takes service, limit" in unknown.rewrite["text"]
    assert engine.calls == []


async def test_an_unknown_field_is_refused_naming_the_columns(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    out = await query.handle_live_query(_input(_call(fields=["n", "nope"])))
    [call] = out.calls
    assert (call.status, call.reason) == ("refused", "param_invalid")
    assert call.rewrite == {
        "param": "fields",
        "schema": {"columns": ["day", "n"]},
        "value": "nope",
        "text": "nope is not a column of this operation; it answers day, n.",
    }
    assert engine.calls == []


async def test_selected_fields_answer_in_their_order(caller: ScriptedReach, store: Store) -> None:
    out = await query.handle_live_query(_input(_call(fields=["n", "day", "n"])))
    [call] = out.calls
    assert call.columns == [("n", "UInt64"), ("day", "Date")]
    assert call.rows == [{"n": 3, "day": "2026-01-01"}]


async def test_more_calls_than_the_setting_allows_are_refused(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "live_query_max_calls", 2)
    with pytest.raises(ValidationError) as caught:
        await query.handle_live_query(_input(_call(), _call(), _call()))
    detail = caught.value.extra
    assert (detail["reason"], detail["setting"], detail["limit"]) == (
        "limit_exceeded",
        "live_query_max_calls",
        2,
    )


async def test_a_deadline_past_its_ceiling_is_lowered_and_named(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "live_query_deadline_max_s", 2.0)
    out = await query.handle_live_query(_input(_call(), deadline_ms=200_000))
    [applied] = out.applied
    assert (applied.field, applied.requested, applied.served, applied.setting) == (
        "deadline_ms",
        200_000,
        2_000,
        "live_query_deadline_max_s",
    )


async def test_a_request_with_no_deadline_waits_the_default(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "live_query_deadline_s", 30.0)
    waits: list[float] = []
    real = broker.run

    async def run(legs: Any, deadline: float, reach: Any) -> Any:
        waits.append(deadline - time.monotonic())
        return await real(legs, deadline, reach)

    monkeypatch.setattr(broker, "run", run)
    out = await query.handle_live_query(_input(_call()))
    [wait] = waits
    assert 29.5 < wait <= 30 - query.PUBLICATION_RESERVE_S
    assert out.applied == []


async def test_an_unverifiable_reach_names_nothing_of_the_source(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    who = reach(unreadable=True)
    monkeypatch.setattr(query, "current_auth", lambda: None)
    monkeypatch.setattr(broker, "request_reach", lambda auth: who)
    out = await query.handle_live_query(_input(_call()))
    [call] = out.calls
    assert (call.status, call.reason, call.source) == ("unavailable", "reach_unverified", None)
    assert call.rewrite is not None and "could not verify" in call.rewrite["text"]


async def test_another_orgs_address_answers_as_missing(caller: ScriptedReach, store: Store) -> None:
    out = await query.handle_live_query(LiveQueryInput(org="globex", calls=[LiveCallIn(**_call())]))
    assert [c.status for c in out.calls] == ["not_found"]
    assert store.read == []


async def test_an_upstream_error_answers_fixed_words(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    engine.failures["c0"] = LegFailure(
        "unavailable",
        "upstream_error",
        detail={"class": "unknown_identifier", "identifier": "service"},
    )
    out = await query.handle_live_query(_input(_call()))
    [call] = out.calls
    assert (call.status, call.reason) == ("unavailable", "upstream_error")
    assert call.rewrite == {
        "class": "unknown_identifier",
        "identifier": "service",
        "text": "Live source events answered an error: unknown_identifier on service.",
    }
    assert call.rows is None and out.request_id


async def test_an_unknown_identifier_names_the_schema_card_that_lists_it(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    """A name the target no longer knows, which a table held at the last check, points at
    that table's schema card."""
    store.rows[("team", "events")] = source_row(store.held[("team", "events")])
    engine.failures["c0"] = LegFailure(
        "unavailable",
        "upstream_error",
        detail={"class": "unknown_identifier", "identifier": "service"},
    )
    out = await query.handle_live_query(_input(_call()))
    [call] = out.calls
    assert call.rewrite == {
        "class": "unknown_identifier",
        "identifier": "service",
        "card": "live-card:events:db.events",
        "text": "service is not known to the source any more; the schema card "
        "live-card:events:db.events lists db.events as of the last check.",
    }


async def test_an_engine_this_build_does_not_run_is_registration_refused(
    caller: ScriptedReach, store: Store
) -> None:
    store.held[("team", "events")] = replace(store.held[("team", "events")], engine="postgres")
    out = await query.handle_live_query(_input(_call()))
    [call] = out.calls
    assert (call.status, call.reason) == ("unavailable", "registration_refused")
    assert call.source is not None and call.source.engine == "postgres"
    assert call.rewrite is not None and "Live source events is not serving" in call.rewrite["text"]


async def test_an_open_breaker_names_the_source_and_its_wait(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    breaker = broker._breaker(store.held[("team", "events")])
    for _ in range(settings.live_breaker_failures):
        breaker.record(False)
    out = await query.handle_live_query(_input(_call()))
    [call] = out.calls
    assert (call.status, call.reason) == ("unavailable", "breaker_open")
    assert call.retry_after_s is not None and call.retry_after_s > 0
    assert call.rewrite == {
        "text": (
            "Live source events is paused after repeated upstream failures; "
            f"retry after {call.retry_after_s:.0f} s."
        )
    }
    assert engine.calls == []


async def test_a_source_whose_checks_are_pending_is_not_serving(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    store.held[("team", "events")] = replace(store.held[("team", "events")], state="pending")
    out = await query.handle_live_query(_input(_call()))
    [call] = out.calls
    assert (call.status, call.reason) == ("unavailable", "registration_refused")
    assert call.rewrite == {"text": outcomes.REGISTRATION_REFUSED.format(name="events")}
    assert engine.calls == []


@pytest.mark.parametrize(
    ("op", "params", "text"),
    [
        (
            "team/events/recent",
            {"since": "-1h"},
            "Parameter since takes a time; the value sent does not fit. " + outcomes.TIME_FORMATS,
        ),
        (
            "team/events/recent",
            {},
            "Parameter since is required; it takes a time. " + outcomes.TIME_FORMATS,
        ),
        (
            "team/events/daily",
            {"service": "api", "limit": "10"},
            "Parameter limit takes an integer from 1 to 100; the value sent does not fit. "
            "Send it as a JSON number or boolean, not as a string.",
        ),
        (
            "team/events/daily",
            {"limit": 10},
            "Parameter service is required; it takes a string.",
        ),
    ],
)
async def test_a_refused_parameter_reads_its_fixed_sentence(
    caller: ScriptedReach, store: Store, op: str, params: dict[str, Any], text: str
) -> None:
    out = await query.handle_live_query(_input({"op": op, "params": params}))
    [call] = out.calls
    assert (call.status, call.reason) == ("refused", "param_invalid")
    assert call.rewrite is not None and call.rewrite["text"] == text


@pytest.mark.parametrize(
    ("type_", "low", "high", "kind"),
    [
        ("int", 0, 1_000_000, "an integer from 0 to 1000000"),
        ("int", 1, 2_147_483_647, "an integer from 1 to 2147483647"),
        ("float", 0.5, 2.25, "a number from 0.5 to 2.25"),
    ],
)
def test_a_bound_reads_as_the_caller_sends_it(
    type_: str, low: float, high: float, kind: str
) -> None:
    schema = {"type": type_, "min": float(low), "max": float(high)}
    text = outcomes.param_invalid_text("limit", schema, 5_000_000, ["limit"])
    assert text == f"Parameter limit takes {kind}; the value sent does not fit."


@pytest.mark.parametrize("namespace", ["team", "hidden"])
async def test_a_mistyped_address_names_close_matches_the_caller_reads(
    caller: ScriptedReach, store: Store, catalogue: Catalogue, namespace: str
) -> None:
    """The same sentence for a readable namespace and one the caller cannot read, with
    no match from the latter."""
    out = await query.handle_live_query(_input(_call(f"{namespace}/evnts/daily")))
    [call] = out.calls
    assert call.rewrite is not None
    assert call.rewrite["text"] == (
        f"No operation {namespace}/evnts/daily that you can read. "
        "Close matches: team/events/daily, ops/jobs/daily."
    )


async def test_an_operation_outside_the_callers_audience_answers_as_missing(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    admins_only = replace(OP, audience=("role:admin",))

    async def active_spec(reg: Registration) -> Spec:
        return Spec(reg.active_spec, reg.namespace, reg.source_name, {OP.id: admins_only})

    async def admits(namespace: str, role: Any = None) -> bool:
        return role is None or role.name != "ADMIN"

    monkeypatch.setattr(registrations, "active_spec", active_spec)
    monkeypatch.setattr(caller, "admits", admits)
    out = await query.handle_live_query(_input(_call()))
    assert [c.status for c in out.calls] == ["not_found"]


async def test_coverage_names_one_leg_per_call(caller: ScriptedReach, store: Store) -> None:
    out = await query.handle_live_query(_input(_call(), _call(), _call("team/nowhere/daily")))
    assert out.coverage is not None
    legs = {leg.leg: leg.state for leg in out.coverage.legs}
    assert legs == {
        "live:team/events": "searched",
        "live:team/events#2": "searched",
        "live:team/nowhere/daily": "not_found",
    }
    assert not out.coverage.complete


# ---- routed calls


async def test_router_receives_org_and_its_call_id(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[tuple[str, str, str, str]] = []

    async def router(
        org: str, namespace: str, name: str, call: LiveCallIn, reach: Any, deadline: float
    ) -> LiveCallResult:
        seen.append((org, namespace, name, call.op))
        return LiveCallResult(id="", op=call.op, status="ok", row_count=2)

    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    out = await query.handle_live_query(
        _input(_call(), _call(), _call("ops/composite/wk"), _call("ops/composite/mo", id="mine"))
    )
    assert seen == [
        ("acme", "ops", "wk", "ops/composite/wk"),
        ("acme", "ops", "mo", "ops/composite/mo"),
    ]
    assert [(c.id, c.status) for c in out.calls] == [
        ("c0", "ok"),
        ("c1", "ok"),
        ("c2", "ok"),
        ("mine", "ok"),
    ]


async def test_each_router_runs_under_its_share_of_the_reply_budget(
    caller: ScriptedReach, store: Store, engine: TableEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The calls split what the reply's own fields leave, and the legs' budget is the
    request's."""
    shares: list[int | None] = []

    async def router(
        org: str, namespace: str, name: str, call: LiveCallIn, reach: Any, deadline: float
    ) -> LiveCallResult:
        shares.append(read_envelope.current_budget().chars)
        return LiveCallResult(id="", op=call.op, status="ok")

    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    request = _input(_call(), _call("team/composite/aa"), _call(id="x"), _call("team/composite/bb"))
    token = request_id_var.set("req-share")
    try:
        with read_envelope.bind_budget(ReplyBudget(chars=10_000)):
            await query.handle_live_query(request)
        await query.handle_live_query(request)
    finally:
        request_id_var.reset(token)
    envelope = query._envelope_chars("req-share", ["c0", "c1", "x", "c3"], request.calls, [])
    share = (10_000 - envelope) // 4
    assert 0 < share < 10_000 // 4
    assert shares == [share, share, None, None]
    assert engine.budgets == [10_000, 10_000, None, None]


@pytest.mark.parametrize("routed", [1, 4])
async def test_routed_only_reply_fits_the_budget(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch, routed: int
) -> None:
    async def router(
        org: str, namespace: str, name: str, call: LiveCallIn, reach: Any, deadline: float
    ) -> LiveCallResult:
        share = read_envelope.current_budget().chars
        assert share is not None
        entry = LiveCallResult(id="", op=call.op, status="ok", rewrite={"text": ""})
        pad = share - units.reply_chars(entry.model_dump(mode="json"))
        entry = entry.model_copy(update={"rewrite": {"text": "x" * pad}})
        assert units.reply_chars(entry.model_dump(mode="json")) == share
        return entry

    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    with read_envelope.bind_budget(ReplyBudget(chars=20_000)):
        out = await query.handle_live_query(
            _input(*(_call(f"team/composite/r{i}") for i in range(routed)))
        )
    assert [c.status for c in out.calls] == ["ok"] * routed
    assert units.reply_chars(out.model_dump(mode="json")) <= 20_000


async def test_routed_not_found_is_rendered_with_suggestions(
    caller: ScriptedReach, store: Store, catalogue: Catalogue, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A router's not_found is the one a missing registration answers, close matches
    from the caller's readable operations included."""

    async def router(
        org: str, namespace: str, name: str, call: LiveCallIn, reach: Any, deadline: float
    ) -> LiveCallResult:
        return query.not_found(call.id or "", call.op)

    request = _input(_call(), _call("team/composite/dialy"))
    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    routed = (await query.handle_live_query(request)).calls[1]
    monkeypatch.setattr(query, "_ROUTERS", {})
    missing = (await query.handle_live_query(request)).calls[1]
    assert routed.model_dump(exclude={"id"}) == missing.model_dump(exclude={"id"})
    assert routed.status == "not_found" and routed.rewrite is not None
    matches = [m["op"] for m in routed.rewrite["operations"]]
    assert matches == ["team/events/daily", "ops/jobs/daily"]


class StoreDown(Exception):
    """A router's store that did not answer, which fails the whole request."""


async def test_raising_router_cancels_legs_and_returns_every_reserved_byte(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = audit_rows(monkeypatch)
    reserved = asyncio.Event()
    cancelled: list[str] = []

    async def blocking(leg: Leg, ctx: LegContext, /) -> EngineAnswer:
        await upstream_draw.draw()
        assert broker.reserve_result_bytes(2 * jsonrows.RESERVE_CHUNK)
        reserved.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(leg.id)
            raise
        raise AssertionError

    async def router(
        org: str, namespace: str, name: str, call: LiveCallIn, reach: Any, deadline: float
    ) -> LiveCallResult:
        await reserved.wait()
        raise StoreDown

    monkeypatch.setattr(query.engines, "adapter", lambda e: SimpleNamespace(runner=blocking))
    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    with pytest.raises(StoreDown):
        await query.handle_live_query(_input(_call(), _call("team/composite/weekly")))
    assert cancelled == ["c0"]
    assert broker._RESULTS.reserved == 0
    await _drain()
    [leg] = [r["subject"] for r in rows if r["event"] == "live.leg"]
    assert (leg["state"], leg["reason"]) == ("cut_off", "deadline")


async def test_a_raising_run_cancels_a_blocked_router(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    waiting = asyncio.Event()
    cancelled: list[str] = []

    async def router(
        org: str, namespace: str, name: str, call: LiveCallIn, reach: Any, deadline: float
    ) -> LiveCallResult:
        waiting.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(call.op)
            raise
        raise AssertionError

    async def run(legs: Any, deadline: float, reach: Any) -> Any:
        await waiting.wait()
        raise StoreDown

    monkeypatch.setattr(broker, "run", run)
    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    with pytest.raises(StoreDown):
        await query.handle_live_query(_input(_call(), _call("team/composite/weekly")))
    assert cancelled == ["team/composite/weekly"]


async def test_a_routed_call_reaches_its_router_only_in_a_namespace_the_caller_reads(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A router never judges whether the caller reads the namespace: one it cannot read
    answers as missing, and one whose reach could not be read as unverified."""
    seen: list[str] = []

    async def router(
        org: str, namespace: str, name: str, call: LiveCallIn, reach: Any, deadline: float
    ) -> LiveCallResult:
        seen.append(call.op)
        return LiveCallResult(id="", op=call.op, status="ok")

    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    caller.verdicts.update(secret=False, flaky=None)
    out = await query.handle_live_query(
        _input(_call("secret/composite/wk"), _call("flaky/composite/wk"), _call("ops/composite/wk"))
    )
    assert [c.status for c in out.calls] == ["not_found", "unavailable", "ok"]
    assert out.calls[1].reason == "reach_unverified"
    assert seen == ["ops/composite/wk"]


async def test_a_reserved_name_with_no_router_answers_as_missing(
    caller: ScriptedReach, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(query, "_ROUTERS", {})
    out = await query.handle_live_query(_input(_call("team/composite/weekly")))
    assert [c.status for c in out.calls] == ["not_found"]


def test_a_router_is_registered_once_for_a_reserved_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(query, "_ROUTERS", {})

    async def router(*_: Any) -> LiveCallResult:
        raise AssertionError

    with pytest.raises(ValueError, match="not a reserved"):
        query.register_router("events", router)
    query.register_router("composite", router)
    with pytest.raises(ValueError, match="routed already"):
        query.register_router("composite", router)


# ---- windows and estimates


def _window(start: timedelta, end: timedelta) -> dict[str, Any]:
    """A call of the windowed operation from `start` to `end` before `NOW`."""
    params = {"start": (NOW - start).isoformat(), "end": (NOW - end).isoformat()}
    return _call("team/events/errors", params=params)


def _empty(op: Any) -> EngineAnswer:
    builder = jsonrows.TableBuilder(
        op.columns,
        fields=None,
        max_bytes=1 << 20,
        max_rows=None,
        reserve=broker.reserve_result_bytes,
    )
    return EngineAnswer(
        table=builder.build(exact=True), stats=LegStats(elapsed_ms=1, upstream_calls=2), as_of=NOW
    )


async def test_a_window_ending_inside_the_lag_is_provisional(
    caller: ScriptedReach, store: Store
) -> None:
    out = await query.handle_live_query(
        _input(
            _window(timedelta(hours=1), timedelta(0)),
            _window(timedelta(hours=2), timedelta(hours=1)),
            _call(),
        )
    )
    recent, earlier, unwindowed = out.calls
    assert (recent.provisional, recent.complete_through) == (True, NOW - timedelta(seconds=300))
    assert (earlier.provisional, earlier.complete_through) == (False, recent.complete_through)
    assert (unwindowed.provisional, unwindowed.complete_through) == (False, None)
    assert {c.hint for c in out.calls} == {None}


async def test_a_window_that_read_no_rows_carries_the_hint(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    engine.answers = {"c0": _empty(WINDOW), "c1": _empty(OP)}
    out = await query.handle_live_query(_input(_window(timedelta(hours=1), timedelta(0)), _call()))
    windowed, unwindowed = out.calls
    assert (windowed.status, windowed.row_count, windowed.hint) == ("ok", 0, outcomes.EMPTY_WINDOW)
    assert unwindowed.hint is None


async def test_a_range_wider_than_the_operation_reads_names_both_ends(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    out = await query.handle_live_query(_input(_window(timedelta(days=7), timedelta(0))))
    [call] = out.calls
    assert (call.status, call.reason) == ("refused", "required_filter_missing")
    assert call.rewrite == {
        "text": outcomes.range_text("start", "end", 86_400, 7 * 86_400),
        "params": ["start", "end"],
    }
    assert engine.calls == []


async def test_a_runners_refusal_keeps_its_rewrite_and_estimate(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    found = Estimate(5_000, 40, 3, 1_000, True, False)
    engine.answers["c0"] = EngineAnswer.refused(
        "estimate_over_budget",
        rewrite={"text": outcomes.estimate_text(5_000, 1_000, ["service"]), "params": ["service"]},
        estimate=found,
        stats=LegStats(elapsed_ms=0, upstream_calls=1),
    )
    [call] = (await query.handle_live_query(_input(_call()))).calls
    assert (call.status, call.reason) == ("refused", "estimate_over_budget")
    assert call.rewrite is not None and call.rewrite["params"] == ["service"]
    assert call.estimate == LiveCallEstimate(
        rows=5_000, marks=40, parts=3, ceiling=1_000, estimable=True
    )


async def test_an_estimate_only_call_answers_its_estimate_alone(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    engine.answers["c0"] = EngineAnswer.estimated(
        Estimate(None, None, None, 1_000, True, True), upstream_calls=1
    )
    [call] = (await query.handle_live_query(_input(_call(estimate_only=True)))).calls
    [leg] = engine.calls
    assert leg.estimate_only
    assert (call.status, call.rows, call.columns) == ("ok", None, None)
    assert call.estimate == LiveCallEstimate(ceiling=1_000, estimable=True, counts_withheld=True)


async def test_a_cut_statement_says_whether_its_stop_was_confirmed(
    caller: ScriptedReach, store: Store, engine: TableEngine
) -> None:
    engine.answers["c0"] = EngineAnswer(
        stats=LegStats(elapsed_ms=900, upstream_calls=2, cancel_confirmed=True),
        state="cut_off",
        reason="deadline",
    )
    [call] = (await query.handle_live_query(_input(_call()))).calls
    assert (call.status, call.reason) == ("cut_off", "deadline")
    assert call.stats is not None and call.stats.cancel_confirmed is True
