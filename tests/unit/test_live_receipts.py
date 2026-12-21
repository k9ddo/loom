# ruff: noqa: F811 — the `written` and `private_written` fixtures are imported from test_read_receipts and named in signatures
"""Read receipts of live legs: each leg an answer served from leaves a row of its operation
with the digest of its call and the size of its result, and a row for each hit it served,
never a parameter or a returned value."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import request_work
from server.core.read_envelope import LegCoverage
from server.live.domain import digests
from server.live.domain.model import LegResult
from server.memory.app import after_write
from server.memory.app import read_receipts as rr
from server.memory.domain.read_receipts import (
    LIVE_ITEM,
    LIVE_OP,
    LOCATOR_MAX,
    MEMORY,
    Item,
    live_receipt_items,
    receipts,
)
from tests.unit.test_read_receipts import (  # noqa: F401 — fixture reuse
    _INPUT,
    _run,
    private_written,
    written,
)

_PARAMS = {"region": "eu-west", "customer": "acme-0042"}


def _leg(
    operation_id: str = "orders_by_region",
    params: dict[str, Any] | None = None,
    *,
    state: Any = "searched",
    registration_id: str = "reg-1",
    rows: int = 2,
    size: int = 180,
    locators: tuple[str, ...] = (),
) -> LegResult:
    return LegResult(
        id="call-1",
        namespace="team",
        registration_id=registration_id,
        source_name="warehouse",
        engine="clickhouse",
        operation_id=operation_id,
        credential_mode="service",
        state=state,
        reason=None,
        rows=rows,
        bytes=size,
        locators=locators,
        params_digest=digests.params_digest(params or _PARAMS),
        digest=digests.op_digest(operation_id, params or _PARAMS),
    )


def _fields(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(
        row[c]
        for c in (
            "kind",
            "namespace",
            "item_key",
            "version",
            "source_id",
            "leg",
            "credential_mode",
            "op_digest",
            "rows",
            "bytes",
        )
    )


def _rows(batches: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    return [row for rows in batches for row in rows]


# ----------------------------------------------------------------------------- items


def test_a_leg_is_one_item_of_its_operation_and_one_for_each_hit() -> None:
    leg = _leg(locators=("team/warehouse/a", "team/warehouse/b"), rows=2)
    live = {"source_id": "reg-1", "leg": "live", "credential_mode": "service"}
    assert live_receipt_items([leg]) == [
        Item(
            LIVE_OP, "team", "orders_by_region", 0, op_digest=leg.digest, rows=2, bytes=180, **live
        ),
        Item(LIVE_ITEM, "team", "team/warehouse/a", 0, op_digest=leg.digest, **live),
        Item(LIVE_ITEM, "team", "team/warehouse/b", 0, op_digest=leg.digest, **live),
    ]


def test_no_item_holds_a_parameter_value() -> None:
    items = live_receipt_items([_leg(locators=("team/warehouse/a",))])
    stored = " ".join(str(value) for item in items for value in item)
    assert not any(value in stored for value in _PARAMS.values())


@pytest.mark.parametrize("state", ["refused", "skipped", "cut_off", "unavailable"])
def test_a_leg_that_answered_nothing_has_no_item(state: str) -> None:
    assert live_receipt_items([_leg(state=state, rows=0, size=0)]) == []


def test_a_locator_past_the_bound_is_kept_as_its_digest() -> None:
    long = "team/warehouse/" + "x" * 2000
    key = live_receipt_items([_leg(locators=(long, "x" * LOCATOR_MAX))])[1].key
    assert key.startswith("sha256:") and len(key) == len("sha256:") + 64
    assert live_receipt_items([_leg(locators=("x" * LOCATOR_MAX,))])[1].key == "x" * LOCATOR_MAX


def test_a_locator_with_a_lone_surrogate_is_stored_encodable() -> None:
    key = live_receipt_items([_leg(locators=("team/warehouse/\ud800",))])[1].key
    assert key.encode() == b"team/warehouse/?"


def test_two_calls_of_one_operation_and_two_sources_searches_stay_apart() -> None:
    """The digest keeps apart two calls of one operation with other parameters, and the
    source two searches of sources that share a namespace, whose operation is ''."""
    calls = [_leg(params={"region": "eu"}), _leg(params={"region": "us"}), _leg()]
    searches = [
        _leg("", registration_id="reg-1", rows=0),
        _leg("", registration_id="reg-2", rows=0),
    ]
    served = receipts(live_receipt_items([*calls, calls[0], *searches]), {})
    assert len(served) == 5
    assert {item.source_id for item, _ in served if item.key == ""} == {"reg-1", "reg-2"}


def test_a_leg_the_hit_budget_trimmed_counts_only_the_hits_it_served() -> None:
    """Four sources asked for 4 hits each under a budget of 10: the third serves 2 of its
    4 and its row counts those 2 and their bytes; the fourth, displaced whole, served
    nothing and counts nothing."""
    from server.knowledge.app import live_search
    from server.knowledge.app.live_provider_search import LiveProviderHit

    names = ("a", "b", "c", "d")
    # 4 + 11 bytes a hit: its title and its text.
    hits = {
        name: tuple(
            LiveProviderHit(f"{name}-{i}", "Plan", "https://example.com", "notion", "x" * 11)
            for i in range(4)
        )
        for name in names
    }
    legs = [
        replace(
            _leg("", registration_id=f"reg-{name}", rows=4, size=60),
            id=f"live:team/{name}",
            locators=tuple(f"team/{name}/{hit.id}" for hit in hits[name]),
        )
        for name in names
    ]
    parts = {
        leg.id: live_search.Contribution(
            SimpleNamespace(),  # type: ignore[arg-type]
            hits[name],
            None,
            leg.id,
            principal="p-asker",
        )
        for name, leg in zip(names, legs, strict=True)
    }
    _, served = live_search._fill(legs, parts, 10, named=False)
    items = live_receipt_items(served)
    assert [(i.source_id, i.rows, i.bytes) for i in items if i.kind == LIVE_OP] == [
        ("reg-a", 4, 60),
        ("reg-b", 4, 60),
        ("reg-c", 2, 30),
        ("reg-d", 0, 0),
    ]
    assert [i.key for i in items if i.kind == LIVE_ITEM and i.source_id == "reg-c"] == [
        "team/c/c-0",
        "team/c/c-1",
    ]


# --------------------------------------------------------------------------- the wrapper


def test_an_answer_that_names_its_live_legs_writes_a_row_for_each_call(
    written: list[list[dict[str, Any]]],
) -> None:
    """Two calls of one operation with different parameters: two rows, each with its own
    digest and the size its call returned."""
    eu = _leg(params={"region": "eu"}, rows=3, size=120)
    us = _leg(params={"region": "us"}, rows=1, size=40)

    async def handler(_input: Any) -> Any:
        return SimpleNamespace(_live_legs=(eu, us))

    _run(rr.records_receipts(lambda _i, _o: [])(handler))
    assert [_fields(row) for row in _rows(written)] == [
        (LIVE_OP, "team", "orders_by_region", 0, "reg-1", "live", "service", eu.digest, 3, 120),
        (LIVE_OP, "team", "orders_by_region", 0, "reg-1", "live", "service", us.digest, 1, 40),
    ]
    assert eu.digest != us.digest


def test_live_rows_join_the_noted_rows_of_a_key_lookup(
    written: list[list[dict[str, Any]]],
) -> None:
    leg = _leg(locators=("team/warehouse/a",))

    async def handler(_input: Any) -> Any:
        rr.note_memory("n", "k", version=3)
        return SimpleNamespace(_live_legs=(leg,))

    _run(rr.records_receipts()(handler))
    assert sorted((row["kind"], row["item_key"]) for row in _rows(written)) == [
        (LIVE_ITEM, "team/warehouse/a"),
        (LIVE_OP, "orders_by_region"),
        (MEMORY, "k"),
    ]


def test_live_rows_of_a_request_that_read_a_mirror_go_to_the_private_store(
    written: list[list[dict[str, Any]]], private_written: list[list[dict[str, Any]]]
) -> None:
    """A connected source's search marks its request: every row of the answer, its live
    rows with them, goes to the private store."""

    async def handler(_input: Any) -> Any:
        assert request_work.mark_mirrored()
        return SimpleNamespace(_live_legs=(_leg(locators=("team/warehouse/a",)),))

    async def _go() -> None:
        with request_work.bind(request_work.RequestWork()):
            await rr.records_receipts(lambda _i, _o: [])(handler)(_INPUT)
        await after_write.drain()

    asyncio.run(_go())
    assert written == []
    assert [row["kind"] for row in _rows(private_written)] == [LIVE_OP, LIVE_ITEM]


# ------------------------------------------------------------- the answers that carry legs


def test_search_query_keeps_the_legs_its_live_section_served(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The live section's legs ride the payload to the answer (`_live_legs`), off the
    wire, and only when the section served."""
    from server.memory.app.loom_search import fanout
    from server.memory.app.loom_search.sections import SectionResult

    leg = _leg(locators=("team/warehouse/a",))
    plan = SimpleNamespace()
    for state, kept in (("searched", (leg,)), ("unavailable", None)):
        section = SectionResult(
            "live", None, LegCoverage(leg="live", state=state), live_legs=(leg,)
        )
        payload: dict[str, Any] = {}
        monkeypatch.setattr(fanout, "_unserved", lambda _plan, _section: {"results": []})
        fanout._serve_the_others(plan, {"live": section}, payload)  # type: ignore[arg-type]
        assert payload.get(fanout.SERVED_LIVE_LEGS) == kept


def test_search_query_answers_the_served_legs_off_the_wire(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_loom_search import SearchInput
    from server.memory.app.loom_search import handler
    from tests.unit._search_plan import SEARCHED

    leg = _leg()

    async def build_plan(_input: Any, **_: Any) -> Any:
        return SimpleNamespace(
            repo_namespace="", live_applied=None, view=None, order="relevance", order_applied=None
        )

    async def sections(_plan: Any, _deadline: Any) -> tuple[dict[str, Any], Any]:
        return {"memory": {"results": []}, handler.SERVED_LIVE_LEGS: (leg,)}, SEARCHED

    monkeypatch.setattr(handler, "build_plan", build_plan)
    monkeypatch.setattr(handler, "search_sections", sections)
    monkeypatch.setattr(handler, "_record_gap_miss", lambda *_a: None)
    monkeypatch.setattr(handler, "finish_coverage", lambda cov, **_kw: cov)
    out = asyncio.run(handler.handle_search(SearchInput(org="o", namespace="n", query="q")))
    assert out._live_legs == (leg,)
    assert "_live_legs" not in out.model_dump(mode="json")


def test_the_live_section_hands_on_the_legs_as_served(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.knowledge.app import live_search
    from server.memory.app.loom_search.fanout import _LiveSection

    served = _leg("", rows=0, locators=())

    async def search(*_a: Any, **_kw: Any) -> Any:
        return live_search.LiveResult((), 0.0, legs=(served,))

    async def publish(result: Any) -> Any:
        return result

    monkeypatch.setattr(live_search, "search", search)
    monkeypatch.setattr(live_search, "publish", publish)
    plan = SimpleNamespace(
        namespaces=["team"],
        repo_namespace="",
        org="o",
        query="q",
        top_k=5,
        selection=None,
        live_deadline_s=1.0,
        input=SimpleNamespace(bodies="none"),
    )
    result = asyncio.run(_LiveSection().run(plan))  # type: ignore[arg-type]
    assert result.live_legs == (served,)
