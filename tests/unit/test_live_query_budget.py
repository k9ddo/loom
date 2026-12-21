"""`live.query` fits its calls to the reply budget: they share it fairly, a call within its
share answers whole, a larger one answers a preview of whole rows with a handle and a
`next` that pages the rest, and a call whose first row cannot fit is refused with the
least budget that serves it. A call's `max_rows` stops its read one row past it, a
request with no budget answers whole, and a handle that cannot be stored drops only the
`next`."""

from __future__ import annotations

import json
from collections import Counter
from typing import Any

import pytest

from server.code.domain import units
from server.core import read_envelope
from server.core.read_envelope import Applied, ReplyBudget
from server.live.api.models import LiveCallIn, LiveCallResult, LiveQueryInput, LiveQueryOutput
from server.live.app import query
from server.live.domain import jsonrows, receipts
from server.live.domain.model import Operation
from server.observability import degradations
from server.settings import settings
from tests.fixtures.live.clickhouse import ch_operation
from tests.fixtures.live.handles import MemoryHandles, RowsEngine, serve

_COLUMNS = (("id", "UInt64"), ("pad", "String"))
# A row of the scripted operations as an objects reply writes it, with its separator:
# `, {"id": 1234, "pad": "xx…"}`.
_OBJECT_ROW = len(', {"id": 1234, "pad": ""}')


def _op(op_id: str) -> Operation:
    return ch_operation(op_id, columns=_COLUMNS, params=())


def _rows(n: int, chars: int, *, first: int | None = None) -> list[list[Any]]:
    """`n` rows each adding about `chars` characters to an objects reply; the first
    `first` characters when set."""
    out = []
    for i in range(n):
        size = first if i == 0 and first is not None else chars
        out.append([1000 + i, "x" * max(0, size - _OBJECT_ROW)])
    return out


@pytest.fixture
def engine() -> RowsEngine:
    return RowsEngine()


@pytest.fixture
def held(monkeypatch: pytest.MonkeyPatch) -> MemoryHandles:
    return MemoryHandles().install(monkeypatch)


def _serve(monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, **results: list[list[Any]]) -> None:
    engine.results.update(results)
    serve(monkeypatch, engine, [_op(name) for name in results])


async def _ask(
    *calls: dict[str, Any], chars: int | None = 40_000, bound_by: str = "call", **kw: Any
) -> LiveQueryOutput:
    request = LiveQueryInput(org="acme", calls=[LiveCallIn(**c) for c in calls], **kw)
    if chars is None:
        return await query.handle_live_query(request)
    with read_envelope.bind_budget(ReplyBudget(chars=chars, bound_by=bound_by)):  # type: ignore[arg-type]
        return await query.handle_live_query(request)


def _call(name: str, **kw: Any) -> dict[str, Any]:
    return {"op": f"team/events/{name}", "params": {}} | kw


def _size(out: LiveQueryOutput) -> int:
    return units.reply_chars(out.model_dump(mode="json"))


def _whole(c: LiveCallResult, n: int) -> None:
    assert c.status == "ok" and c.row_count == n and c.rows_total == n
    assert not c.truncated and c.cut is None and c.handle is None


def _previewed(c: LiveCallResult, held: MemoryHandles, *, reason: str = "reply_budget") -> None:
    assert c.status == "ok" and c.truncated and c.cut is not None
    assert c.cut.reason == reason
    assert c.handle is not None and c.cut.next is not None
    assert c.cut.next.op == "live.query"
    args = c.cut.next.arguments
    assert args["handle"] == c.handle.id and args["offset"] == c.row_count
    assert held.of(c.handle.id), "the handle's pages are stored"


@pytest.mark.parametrize("large_first", [True, False])
async def test_three_small_calls_answer_whole_beside_a_large_one(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles, large_first: bool
) -> None:
    _serve(monkeypatch, engine, large=_rows(1000, 200), small=_rows(10, 200))
    small = [_call("small", id=f"s{i}") for i in range(3)]
    calls = (
        [_call("large", id="big"), *small] if large_first else [*small, _call("large", id="big")]
    )
    out = await _ask(*calls)
    assert _size(out) <= 40_000
    by_id = {c.id: c for c in out.calls}
    for i in range(3):
        _whole(by_id[f"s{i}"], 10)
    big = by_id["big"]
    _previewed(big, held)
    assert 0 < big.row_count < 1000 and big.rows_total == 1000
    assert big.cut is not None and big.cut.remaining == 1000 - big.row_count
    # The preview is whole rows, in order.
    assert isinstance(big.rows, list)
    assert [r["id"] for r in big.rows] == list(range(1000, 1000 + big.row_count))
    assert out.truncated


@pytest.mark.parametrize("large_first", [True, False])
async def test_a_first_row_past_the_whole_budget_is_refused_and_the_others_answer(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles, large_first: bool
) -> None:
    _serve(monkeypatch, engine, large=_rows(1000, 200), small=_rows(10, 200), huge=_rows(1, 50_000))
    small = [_call("small", id=f"s{i}") for i in range(3)]
    calls = (
        [_call("large", id="big"), *small] if large_first else [*small, _call("large", id="big")]
    )
    out = await _ask(*calls, _call("huge", id="wide"))
    assert _size(out) <= 40_000
    by_id = {c.id: c for c in out.calls}
    wide = by_id["wide"]
    assert (wide.status, wide.reason) == ("refused", "reply_budget_too_small")
    assert wide.rewrite is not None
    assert wide.rewrite["min_reply_chars"] >= 50_000 and wide.rewrite["bound_by"] == "call"
    assert str(wide.rewrite["min_reply_chars"]) in wide.rewrite["text"]
    assert wide.rows is None and wide.handle is None
    for i in range(3):
        _whole(by_id[f"s{i}"], 10)
    _previewed(by_id["big"], held)


@pytest.mark.parametrize("wide_first", [True, False])
async def test_a_first_row_past_its_share_answers_no_rows_and_a_handle(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles, wide_first: bool
) -> None:
    _serve(monkeypatch, engine, big=_rows(500, 200), wide=_rows(5, 200, first=15_000))
    others = [_call("big", id=f"b{i}") for i in range(4)]
    calls = [_call("wide", id="w"), *others] if wide_first else [*others, _call("wide", id="w")]
    out = await _ask(*calls)
    assert _size(out) <= 40_000
    by_id = {c.id: c for c in out.calls}
    w = by_id["w"]
    assert w.status == "ok" and w.rows == [] and w.row_count == 0
    assert w.truncated and w.handle is not None
    assert w.cut is not None and w.cut.next is not None and w.cut.next.arguments["offset"] == 0
    for i in range(4):
        _previewed(by_id[f"b{i}"], held)


async def test_many_cut_calls_each_keep_the_rows_their_share_covers(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    """The handle and `next` of each cut call are measured before any is stored, so the
    first fill does not pass the budget by them and no preview is emptied for them."""
    _serve(monkeypatch, engine, large=_rows(1000, 300))
    calls = [_call("large", id=f"c{i}") for i in range(16)]
    out = await _ask(*calls, chars=48_000, bound_by="transport_ceiling")
    assert _size(out) <= 48_000
    for c in out.calls:
        _previewed(c, held, reason="transport_ceiling")
        assert c.row_count >= 1 and len(c.rows or ()) == c.row_count
    assert len({c.row_count for c in out.calls}) == 1, "equal needs get equal shares"


async def test_max_rows_reads_one_row_past_it_and_cuts_with_no_next(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    _serve(monkeypatch, engine, small=_rows(50, 40))
    out = await _ask(_call("small", max_rows=10))
    [c] = out.calls
    assert c.row_count == 10 and c.truncated and c.rows_total_at_least == 11
    assert c.rows_total is None
    assert c.cut is not None and c.cut.reason == "limit" and c.cut.next is None
    assert c.handle is None and not held.inserted
    assert engine.read[engine.calls[-1].id] == 11
    assert c.receipt is not None and c.receipt.rows == 10

    out = await _ask(_call("small"))
    _whole(out.calls[0], 50)


async def test_a_transport_ceiling_names_itself_as_the_cut(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    _serve(monkeypatch, engine, large=_rows(1000, 200))
    out = await _ask(_call("large"), bound_by="transport_ceiling")
    [c] = out.calls
    assert c.cut is not None and c.cut.reason == "transport_ceiling" and c.cut.next is not None


async def test_a_clamped_budget_is_measured_with_the_clamp_the_transport_adds(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    _serve(monkeypatch, engine, large=_rows(1000, 200))
    budget = ReplyBudget(chars=20_000, bound_by="transport_ceiling", clamped_from=900_000)
    with read_envelope.bind_budget(budget):
        out = await query.handle_live_query(
            LiveQueryInput(org="acme", calls=[LiveCallIn(**_call("large"))])
        )
    payload = out.model_dump(mode="json")
    clamp = Applied(
        field="reply_chars", requested=900_000, served=20_000, setting="mcp_reply_max_chars"
    )
    payload["applied"].append(clamp.model_dump(exclude_none=True))
    assert units.reply_chars(payload) <= 20_000


async def test_a_request_with_no_budget_answers_every_row(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    _serve(monkeypatch, engine, large=_rows(1000, 200), small=_rows(10, 200))
    out = await _ask(_call("large"), _call("small"), chars=None)
    _whole(out.calls[0], 1000)
    _whole(out.calls[1], 10)
    assert not held.inserted


async def test_an_unstored_handle_leaves_the_cut_without_next(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    _serve(monkeypatch, engine, large=_rows(1000, 200))
    held.fail = RuntimeError("insert refused")
    degradations.begin()
    out = await _ask(_call("large"))
    [c] = out.calls
    assert c.status == "ok" and c.truncated and 0 < c.row_count < 1000
    assert c.cut is not None and c.cut.next is None and c.handle is None
    assert any("live_handle_unstored" in n for n in degradations.current())


@pytest.mark.parametrize(("fleet", "bound"), [(False, 1 << 30), (True, 1024 * 1024)])
async def test_no_handle_is_stored_behind_the_fleet_or_past_the_org_bound(
    monkeypatch: pytest.MonkeyPatch,
    engine: RowsEngine,
    held: MemoryHandles,
    fleet: bool,
    bound: int,
) -> None:
    _serve(monkeypatch, engine, large=_rows(8000, 200))
    held.fleet = fleet
    monkeypatch.setattr(settings, "live_handle_max_bytes_per_org", bound)
    out = await _ask(_call("large"))
    [c] = out.calls
    assert c.truncated and c.cut is not None and c.cut.next is None and c.handle is None
    assert not held.inserted


async def test_a_long_handle_life_is_clamped_before_the_envelope_is_measured(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    _serve(monkeypatch, engine, large=_rows(1000, 200))
    monkeypatch.setattr(settings, "live_handle_ttl_s", 600)
    seen: list[list[Applied]] = []
    measure = query._envelope_chars

    def envelope(request_id: str, ids: Any, calls: Any, applied: list[Applied]) -> int:
        seen.append(list(applied))
        return measure(request_id, ids, calls, applied)

    async def router(*_: Any) -> LiveCallResult:
        return LiveCallResult(id="", op="team/composite/rr", status="ok")

    monkeypatch.setattr(query, "_envelope_chars", envelope)
    monkeypatch.setattr(query, "_ROUTERS", {"composite": router})
    out = await _ask(_call("large"), {"op": "team/composite/rr", "params": {}}, handle_ttl_s=3600)
    clamp = Applied(field="handle_ttl_s", requested=3600, served=600, setting="live_handle_ttl_s")
    assert seen == [[clamp]]
    assert out.applied == [clamp]
    big = out.calls[0]
    assert big.handle is not None
    life = (big.handle.expires_at - held.now()).total_seconds()
    assert 590 < life <= 600


async def test_plan_with_no_leg_rows_over_budget_does_not_raise() -> None:
    entry = LiveCallResult(
        id="r", op="team/composite/rr", status="ok", rewrite={"text": "x" * 5000}
    )
    out = LiveQueryOutput(request_id="req", calls=[entry])
    fitted = await query._plan(out, [], ReplyBudget(chars=1_000, bound_by="call"), store=None)
    assert fitted.calls == [entry]


async def test_plan_passes(
    monkeypatch: pytest.MonkeyPatch, engine: RowsEngine, held: MemoryHandles
) -> None:
    """Each row is written as JSON once, by the builder: the planner sizes the reply from
    the measured rows, measures the whole reply at most five times, and never hashes the
    rows again."""
    _serve(monkeypatch, engine, many=_rows(100_000, 40))
    calls: Counter[str] = Counter()
    dumps, reply_chars = json.dumps, units.reply_chars

    def counted_dumps(*a: Any, **kw: Any) -> str:
        calls["dumps"] += 1
        return dumps(*a, **kw)

    def counted_reply_chars(payload: Any) -> int:
        calls["reply_chars"] += 1
        return reply_chars(payload)

    def no_rehash(*_: Any) -> str:
        calls["rows_sha256"] += 1
        raise AssertionError("the rows are hashed as they are read")

    monkeypatch.setattr(json, "dumps", counted_dumps)
    monkeypatch.setattr(units, "reply_chars", counted_reply_chars)
    monkeypatch.setattr(jsonrows, "rows_sha256", no_rehash)
    monkeypatch.setattr(receipts, "rows_sha256", no_rehash)
    out = await _ask(_call("many"))
    [c] = out.calls
    assert c.truncated and c.handle is not None
    # A row each in the builder, then a handful: the stored pages, the measures.
    assert 100_000 <= calls["dumps"] <= 100_000 + 64
    assert calls["reply_chars"] <= 5
    assert calls["rows_sha256"] == 0
