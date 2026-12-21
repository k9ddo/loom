"""The reply budget (`server.transport.reply_budget`): the lowest of the call's, the
connection's and, over MCP, the transport's ceiling, and a reply fitted to it by its op's
shape, measured as each transport sends it."""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.code.domain.units import reply_chars
from server.core.errors import ReplyBudgetTooSmallError
from server.core.read_envelope import (
    NextCall,
    ReplyBudget,
    bind_budget,
    budget_share,
    current_budget,
)
from server.knowledge.api.models_knowledge import KnowledgeListOutput
from server.knowledge.app.document_reads import list_resume
from server.memory.api.models_context_offload import ContextFetchOutput
from server.memory.app.context_offload import fetch_resume
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME
from server.operations.reply_shape import ReplyShape
from server.settings import settings
from server.transport.reply_budget import (
    CLIP_MARKER,
    DEFAULT_SHAPE,
    HTTP_MEASURE,
    MIN_MARGIN_CHARS,
    InvalidConnectionParam,
    Measure,
    connection_reply_chars,
    fit_reply,
    ledger_cut,
    reply_budget,
)

MCP_MEASURE = Measure(whole=reply_chars, ascii=True)
ITEMS = ReplyShape(kind="items", paths=("results",), narrow=("top_k",))
ROWS = ReplyShape(kind="rows", paths=("rows",), narrow=("limit", "sql"))
WHOLE = ReplyShape(kind="whole", narrow=("namespaces",))


def _hits(n: int, size: int = 300) -> list[dict[str, Any]]:
    return [{"key": f"k{i:02d}", "content": "x" * size} for i in range(n)]


async def _fit(
    payload: dict[str, Any],
    chars: int,
    shape: ReplyShape,
    *,
    bound_by: str = "call",
    measure: Measure = HTTP_MEASURE,
    **kw: Any,
):
    budget = ReplyBudget(chars, bound_by, kw.pop("clamped_from", None))  # type: ignore[arg-type]
    return await fit_reply(
        payload,
        budget,
        op=kw.pop("op", "memory.search"),
        args=kw.pop("args", {}),
        shape=shape,
        measure=measure,
        **kw,
    )


# ------------------------------------------------------------------ the bound


@pytest.mark.parametrize(
    ("call", "connection", "mcp", "expected"),
    [
        (40_000, 20_000, True, ReplyBudget(20_000, "connection", 40_000)),
        (5_000, 20_000, True, ReplyBudget(5_000, "call", None)),
        (100_000, None, True, ReplyBudget(48_000, "transport_ceiling", 100_000)),
        (None, None, True, ReplyBudget(48_000, "transport_ceiling", None)),
        (None, 9_000, True, ReplyBudget(9_000, "connection", None)),
        (None, None, False, ReplyBudget()),
        (100_000, None, False, ReplyBudget(100_000, "call", None)),
        (20_000, 20_000, True, ReplyBudget(20_000, "call", None)),
    ],
)
def test_the_budget_is_the_lowest_bound_and_names_it(call, connection, mcp, expected):
    assert reply_budget(call, connection, mcp=mcp) == expected


def test_the_transport_ceiling_is_read_on_every_call(monkeypatch):
    monkeypatch.setattr(settings, "mcp_reply_max_chars", 12_000)
    assert reply_budget(None, None, mcp=True) == ReplyBudget(12_000, "transport_ceiling")


@pytest.mark.parametrize("raw", ["0", "-1", "1000001", "abc", "", "1e3", "٣"])
def test_a_connection_value_out_of_range_or_not_a_number_is_refused(raw):
    with pytest.raises(InvalidConnectionParam, match="from 1 to 1,000,000"):
        connection_reply_chars({"reply_chars": raw})


def test_a_connection_value_is_read_as_a_whole_number():
    assert connection_reply_chars({"reply_chars": "20000"}) == 20_000
    assert connection_reply_chars({}) is None


def test_a_connection_value_past_the_conversion_limit_is_refused_as_out_of_range():
    with pytest.raises(InvalidConnectionParam):
        connection_reply_chars({"reply_chars": "9" * 5_000})


def test_a_share_of_the_budget_lowers_it_for_the_body_alone():
    assert current_budget() == ReplyBudget()
    with budget_share(1_000):
        assert current_budget() == ReplyBudget(), "no budget: a share changes nothing"
    with bind_budget(ReplyBudget(8_000, "connection", 20_000)):
        with budget_share(3_000):
            assert current_budget() == ReplyBudget(3_000, "connection", 20_000)
        assert current_budget() == ReplyBudget(8_000, "connection", 20_000)
        with budget_share(None), budget_share(9_000):
            assert current_budget().chars == 8_000, "a larger share or none keeps the budget"
        with budget_share(-5):
            assert current_budget().chars == 0
    assert current_budget() == ReplyBudget()


# ------------------------------------------------------------------ items


async def test_items_drop_from_the_end_in_serve_order():
    payload = {"results": _hits(20), "abstain": False}
    one = HTTP_MEASURE.item(payload["results"][0])
    skeleton = HTTP_MEASURE.whole(
        {
            "results": [],
            "abstain": False,
            "truncated": True,
            "cut": {"reason": "reply_budget", "dropped": 20},
        }
    )
    fitted = await _fit(payload, skeleton + 12 * one + one // 2, ITEMS)
    kept = fitted.payload["results"]
    assert [h["key"] for h in kept] == [f"k{i:02d}" for i in range(12)]
    assert fitted.payload["truncated"] is True
    assert fitted.payload["cut"] == {"reason": "reply_budget", "dropped": 8}
    assert [h["key"] for h in fitted.dropped] == [f"k{i:02d}" for i in range(12, 20)]
    assert HTTP_MEASURE.whole(fitted.payload) <= skeleton + 12 * one + one // 2
    assert ledger_cut(fitted.cut) == "reply_budget:8:0"


async def test_a_reply_that_fits_is_served_as_it_is():
    payload = {"results": _hits(3)}
    fitted = await _fit(payload, 10_000, ITEMS)
    assert fitted.payload is payload and fitted.cut is None and fitted.dropped == []


async def test_one_hit_past_the_ceiling_is_clipped_and_keeps_its_own_next():
    hit = {"key": "k", "content": "é" * 60_000, "next": {"op": "knowledge.get", "arguments": {}}}
    fitted = await _fit(
        {"results": [hit]}, 48_000, ITEMS, bound_by="transport_ceiling", measure=MCP_MEASURE
    )
    (served,) = fitted.payload["results"]
    assert served["content"].endswith(CLIP_MARKER)
    assert served["next"] == hit["next"]
    assert fitted.payload["cut"] == {"reason": "transport_ceiling", "dropped": 0, "clipped": 1}
    assert reply_chars(fitted.payload) <= 48_000
    # An escaped character is six characters on the wire: the clip counts them.
    assert reply_chars(fitted.payload) > 48_000 - 64


async def test_a_clamped_call_value_is_named_in_applied_even_when_nothing_is_cut():
    fitted = await _fit(
        {"results": _hits(1)}, 48_000, ITEMS, bound_by="transport_ceiling", clamped_from=100_000
    )
    assert fitted.payload["applied"] == [
        {
            "field": "reply_chars",
            "requested": 100_000,
            "served": 48_000,
            "setting": "mcp_reply_max_chars",
        }
    ]
    assert fitted.cut is None
    by_connection = await _fit(
        {"results": [], "applied": [{"field": "top_k"}]},
        20_000,
        ITEMS,
        bound_by="connection",
        clamped_from=40_000,
    )
    assert by_connection.payload["applied"] == [
        {"field": "top_k"},
        {"field": "reply_chars", "requested": 40_000, "served": 20_000},
    ]


async def test_a_refusal_names_the_least_budget_and_a_retry_there_is_served():
    payload = {"results": _hits(5), "coverage": {"summary": "s" * 400}}
    with pytest.raises(ReplyBudgetTooSmallError) as refused:
        await _fit(payload, 50, ITEMS)
    least = refused.value.extra["min_reply_chars"]
    assert refused.value.extra["reason"] == "reply_budget_too_small"
    assert refused.value.extra["bound_by"] == "call"
    assert refused.value.extra["narrow"] == ["top_k"]
    assert f"at least {least}" in refused.value.extra["next_step"]
    fitted = await _fit(payload, least, ITEMS)
    assert HTTP_MEASURE.whole(fitted.payload) <= least
    assert fitted.payload["coverage"] == payload["coverage"]


async def test_a_filled_continuation_longer_than_its_placeholder_steps_back_until_it_fits():
    parked: list[tuple[int, int]] = []

    async def park(dropped: list[Any], kept: int) -> NextCall:
        parked.append((len(dropped), kept))
        return NextCall(op="memory.search", arguments={"page": "p" * 400})

    hits = [*_hits(8, 120), {"key": "short", "content": ""}]
    payload = {"results": hits}
    budget = HTTP_MEASURE.whole(payload) - 1
    fitted = await _fit(payload, budget, ITEMS, park=park)
    assert HTTP_MEASURE.whole(fitted.payload) <= budget
    served = len(fitted.payload["results"])
    assert fitted.payload["cut"]["dropped"] == len(hits) - served == len(fitted.dropped)
    # Each step parks the tail again from where it now starts.
    assert len(parked) >= 3
    assert [kept for _, kept in parked] == sorted((kept for _, kept in parked), reverse=True)
    assert all(n + kept == len(hits) for n, kept in parked)
    assert fitted.payload["cut"]["next"] == {
        "op": "memory.search",
        "arguments": {"page": "p" * 400},
    }


async def test_items_over_several_sections_drop_the_last_section_first():
    shape = ReplyShape(kind="items", paths=("memory.results", "knowledge.results"))
    payload = {"memory": {"results": _hits(3)}, "knowledge": {"results": _hits(3)}}
    one = HTTP_MEASURE.item(payload["memory"]["results"][0])
    base = HTTP_MEASURE.whole(
        {
            "memory": {"results": []},
            "knowledge": {"results": []},
            "truncated": True,
            "cut": {"reason": "reply_budget", "dropped": 6},
        }
    )
    fitted = await _fit(payload, base + 4 * one + 2, shape)
    assert len(fitted.payload["memory"]["results"]) == 3
    assert len(fitted.payload["knowledge"]["results"]) == 1
    assert payload["knowledge"]["results"] == _hits(3), "the handler's payload is not changed"


def _counted(measure: Measure) -> tuple[Measure, list[int]]:
    """`measure`, with each full measure it makes recorded by its result."""
    calls: list[int] = []

    def whole(payload: dict[str, Any]) -> int:
        calls.append(measure.whole(payload))
        return calls[-1]

    return Measure(whole=whole, ascii=measure.ascii), calls


@pytest.mark.parametrize(("handle", "steps_back"), [("p" * 8, False), ("p" * 4_000, True)])
async def test_fitting_many_items_measures_the_whole_reply_a_fixed_number_of_times(
    handle: str, steps_back: bool
):
    """Besides the measure that finds the reply over: the skeleton, the result, and one
    per step back (each parks the tail again), which a continuation no longer than its
    placeholder never takes."""
    parked: list[int] = []

    async def park(dropped: list[Any], kept: int) -> NextCall:
        parked.append(kept)
        return NextCall(op="memory.search", arguments={"page": handle})

    measure, calls = _counted(HTTP_MEASURE)
    payload = {"results": _hits(500, 200)}
    fitted = await _fit(payload, 40_000, ITEMS, measure=measure, park=park)
    assert 0 < len(fitted.payload["results"]) < 500
    steps = len(parked) - 1
    assert (steps > 0) is steps_back
    assert len(calls) == 1 + 2 + steps
    assert calls[-1] <= 40_000


async def test_fitting_a_long_range_measures_the_whole_reply_a_fixed_number_of_times():
    out = ContextFetchOutput(found=True, blob_key="b", content="é" * 1_000_000, offset=0)
    measure, calls = _counted(MCP_MEASURE)
    fitted = await _fit(
        out.model_dump(mode="json"),
        48_000,
        _fetch_shape(),
        measure=measure,
        op="context.fetch",
        args={"blob_key": "b"},
        result=out,
    )
    assert 0 < len(fitted.payload["content"]) < 1_000_000
    assert len(calls) == 3 and calls[-1] <= 48_000


_PLAIN = ReplyShape(kind="items", paths=("rows",), narrow=("limit",))


@pytest.mark.parametrize(
    ("rows", "clipped"),
    [
        ([{"source_uri": f"doc/{i}", "description": "d" * 3_000} for i in range(3)], True),
        ([{"source_uri": f"doc/{i}", "title": "t" * 3_000} for i in range(3)], False),
    ],
    ids=("a text field to clip", "nothing to clip"),
)
async def test_a_retry_at_the_least_budget_serves_an_item_whole_or_clipped(
    rows: list[dict[str, Any]], clipped: bool
):
    payload = {"rows": rows, "notes": "n" * 600}
    skeleton = {**payload, "rows": [], "truncated": True}
    base = HTTP_MEASURE.whole({**skeleton, "cut": {"reason": "reply_budget", "dropped": 3}})
    # Below the skeleton, and above it with room for no item, not even a clipped one.
    for chars in (50, base + 10):
        with pytest.raises(ReplyBudgetTooSmallError) as refused:
            await _fit(payload, chars, _PLAIN, op="knowledge.list")
        least = refused.value.extra["min_reply_chars"]
        fitted = await _fit(payload, least, _PLAIN, op="knowledge.list")
        (served,) = fitted.payload["rows"]
        assert served["source_uri"] == "doc/0"
        assert served.get("description", "").endswith(CLIP_MARKER) is clipped
        assert fitted.payload["cut"]["dropped"] == 2
        assert HTTP_MEASURE.whole(fitted.payload) <= least


async def test_a_clip_cuts_a_text_field_and_never_an_address():
    hit = {"source_uri": "doc/" + "a" * 3_000, "description": "d" * 2_000, "title": "t"}
    fitted = await _fit({"rows": [hit]}, 4_000, _PLAIN, op="knowledge.list")
    (served,) = fitted.payload["rows"]
    assert served["source_uri"] == hit["source_uri"] and served["title"] == "t"
    assert served["description"].endswith(CLIP_MARKER)
    with pytest.raises(ReplyBudgetTooSmallError):
        await _fit({"rows": [{"source_uri": hit["source_uri"]}]}, 2_000, _PLAIN)


async def test_a_reply_within_its_budget_names_the_rest_its_parker_names():
    """An answer that holds part of a list (a parked page that read some of its refs) is
    cut within its budget too: it keeps every item and names the rest its parker names.
    A parker that names none leaves the reply as it is."""
    asked: list[tuple[int, int]] = []

    async def park(dropped: list[Any], kept: int) -> NextCall | None:
        asked.append((len(dropped), kept))
        return NextCall(op="knowledge.search", arguments={"page": "page/k@7"})

    payload = {"results": _hits(3, 100)}
    fitted = await _fit(payload, 10_000, ITEMS, park=park, op="knowledge.search")
    assert fitted.payload["results"] == payload["results"] and fitted.dropped == []
    assert fitted.payload["truncated"] is True
    assert fitted.payload["cut"] == {
        "reason": "reply_budget",
        "dropped": 0,
        "next": {"op": "knowledge.search", "arguments": {"page": "page/k@7"}},
    }
    assert {dropped for dropped, _ in asked} == {0}

    async def done(dropped: list[Any], kept: int) -> NextCall | None:
        return None

    assert (await _fit(payload, 10_000, ITEMS, park=done)).payload is payload


async def test_a_page_within_its_budget_that_names_its_rest_is_no_counted_cut(monkeypatch):
    """A page whose reply fits but names the rest of its list carries a cut that left
    nothing out: the ledger row records it, and the reply-cut count, which says how often
    budgets cut replies, does not. A reply cut to its budget is counted."""
    from server.core import request_work
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput, KnowledgeSearchOutput
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import reply_budget as budgets

    counted: list[str] = []
    ledger: list[str] = []
    monkeypatch.setattr(
        budgets.metrics, "record_reply_cut", lambda op_class, reason: counted.append(reason)
    )
    monkeypatch.setattr(
        request_work, "note_reply", lambda chars, cut="": ledger.append(cut) if cut else None
    )

    def parker(result: Any, auth: Any, input: Any) -> Any:
        async def park(dropped: list[Any], kept: int) -> NextCall:
            return NextCall(op="knowledge.search", arguments={"page": "page/k@7"})

        return park

    monkeypatch.setitem(budgets.PARKERS, "knowledge.search", parker)
    op = OPERATIONS_BY_NAME["knowledge.search"]
    asked = KnowledgeSearchInput(org="acme", namespace="team", query="plan")
    out = KnowledgeSearchOutput(results=[], embedding_model="m")
    payload = {"results": _hits(20)}

    async def fitted(chars: int) -> Any:
        with bind_budget(ReplyBudget(chars, "call")):
            return await budgets.fit_answer(
                op, out, payload, input_obj=asked, auth=None, measure=HTTP_MEASURE
            )

    page = await fitted(50_000)
    assert page.cut is not None and page.cut.dropped == 0
    assert ledger == ["reply_budget:0:0"] and counted == []
    cut = await fitted(2_000)
    assert cut.cut is not None and cut.cut.dropped
    assert counted == ["reply_budget"]


async def test_a_step_back_to_the_last_item_clips_it_rather_than_serve_none():
    async def park(dropped: list[Any], kept: int) -> NextCall:
        return NextCall(op="memory.search", arguments={"page": "p" * 900})

    hits = _hits(3, 1_000)
    budget = 1_900
    fitted = await _fit({"results": hits}, budget, ITEMS, park=park)
    (served,) = fitted.payload["results"]
    assert served["key"] == "k00" and served["content"].endswith(CLIP_MARKER)
    assert fitted.payload["cut"] == {
        "reason": "reply_budget",
        "dropped": 2,
        "clipped": 1,
        "next": {"op": "memory.search", "arguments": {"page": "p" * 900}},
    }
    assert HTTP_MEASURE.whole(fitted.payload) <= budget


# ------------------------------------------------------------------ rows


async def test_rows_drop_with_no_continuation():
    rows = [[i, "v" * 50] for i in range(30)]
    payload = {"columns": ["a", "b"], "rows": rows, "row_count": 30, "truncated": False}
    fitted = await _fit(payload, 1_000, ROWS, op="insights.query")
    served = fitted.payload["rows"]
    assert served == rows[: len(served)] and 0 < len(served) < 30
    assert fitted.payload["row_count"] == len(served)
    assert "next" not in fitted.payload["cut"]
    assert fitted.payload["cut"]["dropped"] == 30 - len(served)


async def test_one_row_past_a_connection_budget_is_refused_with_no_larger_reply_chars():
    payload = {"columns": ["a"], "rows": [["v" * 5_000]], "row_count": 1}
    with pytest.raises(ReplyBudgetTooSmallError) as refused:
        await _fit(payload, 2_000, ROWS, bound_by="connection", op="insights.query")
    extra = refused.value.extra
    assert extra["bound_by"] == "connection"
    assert extra["narrow"] == ["limit", "sql"]
    assert "Retry with reply_chars" not in extra["next_step"]
    assert "sql (select fewer columns, or aggregate)" in extra["next_step"]
    assert extra["min_reply_chars"] > 5_000
    assert refused.value.message.endswith(extra["next_step"])


# ------------------------------------------------------------------ ranges


def _fetch_shape() -> ReplyShape:
    return ReplyShape(
        kind="ranges",
        paths=("content",),
        narrow=("limit", "pattern"),
        resume=fetch_resume,
        resume_field=("next_offset", "offset"),
    )


async def test_a_fetch_cut_by_characters_continues_where_the_served_text_ends():
    text = "".join(chr(ord("a") + i % 26) for i in range(20_000))
    out = ContextFetchOutput(
        found=True,
        blob_key="b",
        content=text,
        total_chars=50_000,
        offset=1_000,
        next_offset=21_000,
    )
    args = {"blob_key": "b", "offset": 1_000, "limit": 20_000}
    fitted = await _fit(
        out.model_dump(mode="json"),
        8_000,
        _fetch_shape(),
        op="context.fetch",
        args=args,
        result=out,
    )
    served = fitted.payload["content"]
    assert text.startswith(served) and 0 < len(served) < len(text)
    assert fitted.payload["next_offset"] == 1_000 + len(served)
    assert fitted.payload["cut"]["next"] == {
        "op": "context.fetch",
        "arguments": {**args, "offset": 1_000 + len(served)},
    }
    assert fitted.payload["cut"]["clipped"] == 1
    assert HTTP_MEASURE.whole(fitted.payload) <= 8_000


def test_a_fetch_by_pattern_skips_the_matches_served_whole():
    content = "\n".join([*(f"{n}: match {'m' * 40}" for n in range(1, 6)), "7- context", "9: last"])
    out = ContextFetchOutput(found=True, blob_key="b", content=content, offset=10)
    args = {"blob_key": "b", "pattern": "match", "offset": 10}
    cut_in_third = content.index("3:") + 5
    nxt = fetch_resume(args, out, cut_in_third)
    assert nxt == NextCall(op="context.fetch", arguments={**args, "offset": 12})
    # No match line served whole: the one cut short is skipped, so the walk goes on.
    assert fetch_resume(args, out, 4) == NextCall(
        op="context.fetch", arguments={**args, "offset": 11}
    )
    assert fetch_resume(args, out.model_copy(update={"found": False}), 4) is None


async def test_a_range_cut_that_keeps_no_character_is_refused_and_its_retry_reads_on():
    out = ContextFetchOutput(found=True, blob_key="b", content="x" * 5_000, offset=40)
    payload = out.model_dump(mode="json")
    args = {"blob_key": "b", "offset": 40}
    base = HTTP_MEASURE.whole(payload) - 5_000
    with pytest.raises(ReplyBudgetTooSmallError) as refused:
        await _fit(payload, base + 40, _fetch_shape(), op="context.fetch", args=args, result=out)
    least = refused.value.extra["min_reply_chars"]
    fitted = await _fit(payload, least, _fetch_shape(), op="context.fetch", args=args, result=out)
    served = len(fitted.payload["content"])
    assert served >= 1
    assert fitted.payload["cut"]["next"]["arguments"]["offset"] == 40 + served


async def test_the_call_input_is_dumped_only_for_a_cut(monkeypatch):
    """Most replies fit: `fit_answer` dumps the call's input only when a cut builds a
    continuation from it, and then once."""
    from server.memory.api.models_context_offload import ContextFetchInput
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.reply_budget import fit_answer

    dumps: list[dict[str, Any]] = []
    real = ContextFetchInput.model_dump

    def counted(self: ContextFetchInput, **kw: Any) -> dict[str, Any]:
        dumps.append(kw)
        return real(self, **kw)

    monkeypatch.setattr(ContextFetchInput, "model_dump", counted)
    op = OPERATIONS_BY_NAME["context.fetch"]
    asked = ContextFetchInput(org="acme", namespace="team", agent="a", blob_key="b", offset=40)
    out = ContextFetchOutput(found=True, blob_key="b", content="x" * 5_000, offset=40)
    payload = out.model_dump(mode="json")

    async def fitted(chars: int) -> Any:
        with bind_budget(ReplyBudget(chars, "call")):
            return await fit_answer(
                op, out, payload, input_obj=asked, auth=None, measure=HTTP_MEASURE
            )

    assert (await fitted(50_000)).payload is payload and dumps == []
    cut = (await fitted(2_000)).payload
    assert cut["cut"]["next"]["arguments"]["offset"] == 40 + len(cut["content"])
    assert len(dumps) == 1


async def test_text_of_a_read_with_no_declared_shape_is_cut_in_its_longest_field():
    payload = {"title": "t", "body": "b" * 9_000, "note": "n" * 100}
    fitted = await _fit(payload, 2_000, ReplyShape(kind="ranges"), op="knowledge.get")
    assert fitted.payload["title"] == "t" and fitted.payload["note"] == "n" * 100
    assert payload["body"].startswith(fitted.payload["body"])
    assert "next" not in fitted.payload["cut"]


async def test_a_default_shape_cuts_the_largest_list_or_the_longest_text():
    recall = {"turns": _hits(40), "query_tokens": ["alpha", "beta"], "order": "recent"}
    fitted = await _fit(recall, 4_000, DEFAULT_SHAPE, op="memory.recall")
    assert fitted.payload["query_tokens"] == ["alpha", "beta"]
    assert 0 < len(fitted.payload["turns"]) < 40
    assert fitted.payload["cut"]["dropped"] == 40 - len(fitted.payload["turns"])
    document = {"content": "c" * 9_000, "tags": ["a", "b"], "title": "t"}
    fitted = await _fit(document, 2_000, DEFAULT_SHAPE, op="knowledge.get")
    assert document["content"].startswith(fitted.payload["content"])
    assert fitted.payload["tags"] == ["a", "b"] and fitted.payload["cut"]["clipped"] == 1
    with pytest.raises(ReplyBudgetTooSmallError):
        await _fit({"results": {"k": "v" * 5_000}}, 1_000, DEFAULT_SHAPE, op="memory.bulk_get")


async def test_an_answer_is_read_as_a_page_only_by_a_shape_that_names_its_span():
    """Fails when the guard reads a `range` or `complete` the answer of a shape with no
    `span` carries as a page's, or offers the fields of a shape that names one to narrow
    by to an answer that holds no span."""
    span = {"char_start": 0, "char_end": 9_000}
    answer = {"content": "c" * 9_000, "range": span, "complete": True, "evidence": "complete"}
    unpaged = ReplyShape(kind="self", narrow=("limit",))
    fitted = (await _fit(answer, 2_000, unpaged, op="code.read")).payload
    assert (fitted["range"], fitted["complete"], fitted["evidence"]) == (span, True, "complete")
    paged = ReplyShape(
        kind="self",
        paths=("content",),
        span="range",
        narrow=("chars",),
        derived=(("content", ("range",)),),
    )
    fitted = (await _fit(answer, 2_000, paged, op="knowledge.get")).payload
    assert "range" not in fitted and (fitted["complete"], fitted["evidence"]) == (False, "partial")
    cases = ((unpaged, {}, ["limit"]), (paged, {"range": span}, ["chars"]), (paged, {}, []))
    for shape, held, narrow in cases:
        with pytest.raises(ReplyBudgetTooSmallError) as refused:
            await _fit({"content": "c" * 9_000, **held}, 20, shape, op="knowledge.get")
        assert refused.value.extra["narrow"] == narrow, held


# ------------------------------------------------------------------ whole


async def test_a_whole_reply_is_never_cut():
    payload = {"namespaces": [{"name": "acme", "turns": ["t" * 1_000] * 29}], "truncated": False}
    size = HTTP_MEASURE.whole(payload)
    assert 29_000 < size < 50_000
    assert (await _fit(payload, 50_000, WHOLE, op="erasure.speaker_preview")).payload is payload

    async def park(dropped: list[Any], kept: int) -> NextCall:
        raise AssertionError("a whole reply parks nothing")

    with pytest.raises(ReplyBudgetTooSmallError) as refused:
        await _fit(payload, 20_000, WHOLE, op="erasure.speaker_preview", park=park)
    assert refused.value.extra["min_reply_chars"] == size + MIN_MARGIN_CHARS
    assert refused.value.extra["narrow"] == ["namespaces"]
    assert payload["namespaces"][0]["turns"] == ["t" * 1_000] * 29


# ------------------------------------------------------------------ list resume


async def test_a_cut_list_resumes_after_its_last_row_served():
    out = KnowledgeListOutput(rows=[])
    out._row_cursor = lambda i: f"cursor-after-{i}"
    rows = [{"source_uri": f"doc/{i}", "title": "t" * 200} for i in range(10)]
    shape = ReplyShape(
        kind="items",
        paths=("rows",),
        narrow=("limit",),
        resume=list_resume,
        resume_field=("next_cursor", "cursor"),
    )
    args = {"namespace": "acme", "limit": 10}
    fitted = await _fit(
        {"rows": rows, "next_cursor": None},
        1_500,
        shape,
        op="knowledge.list",
        args=args,
        result=out,
    )
    kept = len(fitted.payload["rows"])
    assert 0 < kept < 10
    assert fitted.payload["next_cursor"] == f"cursor-after-{kept - 1}"
    assert fitted.payload["cut"]["next"]["arguments"] == {
        **args,
        "cursor": f"cursor-after-{kept - 1}",
    }


async def test_a_cut_list_with_no_row_cursors_drops_the_cursor_past_its_rows():
    """A stale_since page has no row cursors: a cut names no continuation, and the page's
    own cursor, which points past every row it held, is not served beside the cut."""
    rows = [{"source_uri": f"doc/{i}", "description": "d" * 200} for i in range(10)]
    shape = ReplyShape(
        kind="items",
        paths=("rows",),
        narrow=("limit",),
        resume=list_resume,
        resume_field=("next_cursor", "cursor"),
    )
    fitted = await _fit(
        {"rows": rows, "next_cursor": "past-the-tenth-row"},
        1_500,
        shape,
        op="knowledge.list",
        args={"namespace": "acme", "order": "stale_since"},
        result=KnowledgeListOutput(rows=[]),
    )
    assert 0 < len(fitted.payload["rows"]) < 10
    assert fitted.payload["next_cursor"] is None
    assert "next" not in fitted.payload["cut"]


def test_a_list_with_no_row_cursors_has_no_continuation():
    assert list_resume({}, KnowledgeListOutput(rows=[]), 3) is None
    out = KnowledgeListOutput(rows=[])
    out._row_cursor = lambda i: "c"
    assert list_resume({}, out, 0) is None


def test_the_mcp_measure_counts_escapes_as_the_wire_does():
    value = {"t": "日本\u202e"}
    assert MCP_MEASURE.item(value) == len(json.dumps(value)) + 2
    assert (
        HTTP_MEASURE.item(value)
        == len(json.dumps(value, ensure_ascii=False, separators=(",", ":"))) + 1
    )
    assert MCP_MEASURE.prefix("é" * 10, 13) == 2
    assert HTTP_MEASURE.prefix("é" * 10, 3) == 3


async def test_a_cut_last_page_without_a_cursor_field_gets_a_null_one():
    """MCP's lean shape drops a null `next_cursor`: a cut of the last page still carries the
    field, so a client paging by it does not read the page as complete."""
    out = KnowledgeListOutput(rows=[])
    out._row_cursor = lambda i: f"cursor-after-{i}"
    rows = [{"source_uri": f"doc/{i}", "title": "t" * 200} for i in range(10)]
    shape = ReplyShape(
        kind="items",
        paths=("rows",),
        narrow=("limit",),
        resume=list_resume,
        resume_field=("next_cursor", "cursor"),
    )
    fitted = await _fit(
        {"rows": rows},
        1_500,
        shape,
        op="knowledge.list",
        args={"namespace": "acme"},
        result=out,
        measure=MCP_MEASURE,
    )
    kept = len(fitted.payload["rows"])
    assert fitted.payload["next_cursor"] == f"cursor-after-{kept - 1}"
    unresumed = await _fit(
        {"rows": rows},
        1_500,
        shape,
        op="knowledge.list",
        args={},
        result=KnowledgeListOutput(rows=[]),
        measure=MCP_MEASURE,
    )
    assert "next_cursor" in unresumed.payload and unresumed.payload["next_cursor"] is None


async def test_every_op_in_the_catalogue_is_reachable_under_the_mcp_ceiling():
    """The catalogue is past the MCP ceiling: each page fits it and names, in `next` and
    `next_cursor`, the call that lists the ops after the last it kept, and the pages list
    every op once, in name order. With no budget the catalogue is served whole."""
    op = OPERATIONS_BY_NAME["ops.capabilities"]
    budget = reply_budget(None, None, mcp=True)
    assert op.reply_shape is not None and budget.chars is not None
    args: dict[str, Any] = {}
    names: list[str] = []
    pages = 0
    while True:
        out = await op.handler(op.input_model(**args))
        payload = out.model_dump(mode="json")
        fitted = await fit_reply(
            payload,
            budget,
            op=op.name,
            args=args,
            shape=op.reply_shape,
            measure=MCP_MEASURE,
            result=out,
        )
        assert MCP_MEASURE.whole(fitted.payload) <= budget.chars
        names += [o["name"] for o in fitted.payload["ops"]]
        pages += 1
        if fitted.cut is None:
            assert fitted.payload["next_cursor"] is None
            break
        call = fitted.payload["cut"]["next"]
        assert call["op"] == op.name
        assert call["arguments"]["cursor"] == fitted.payload["next_cursor"] == names[-1]
        args = call["arguments"]
    assert pages > 1 and names == sorted(o.name for o in ALL_OPERATIONS)
    whole = await op.handler(op.input_model())
    served = await fit_reply(
        whole.model_dump(mode="json"),
        ReplyBudget(),
        op=op.name,
        args={},
        shape=op.reply_shape,
        measure=HTTP_MEASURE,
        result=whole,
    )
    assert served.cut is None and [o["name"] for o in served.payload["ops"]] == names


# ------------------------------------------------------------------ what an answer carries


READER = ReplyShape(
    kind="items",
    paths=("results",),
    narrow=("top_k",),
    derived=(("results", ("reader_block", "reader_instructions")),),
)


def _reader_answer(n: int) -> dict[str, Any]:
    hits = [{"memory_key": f"note-{i:02d}", "content": f"excerpt {i:02d} " * 20} for i in range(n)]
    block = "\n\n".join(f"[note-{i:02d}] " + hit["content"] for i, hit in enumerate(hits))
    return {"results": hits, "reader_block": block, "reader_instructions": "Cite each key."}


async def test_a_cut_drops_the_reader_block_with_the_hits_it_was_rendered_from():
    payload = _reader_answer(12)
    fitted = await _fit(payload, HTTP_MEASURE.whole(payload) // 3, READER)
    body = json.dumps(fitted.payload)
    served = {hit["memory_key"] for hit in fitted.payload["results"]}
    assert 0 < len(served) < 12
    assert "reader_block" not in fitted.payload and "reader_instructions" not in fitted.payload
    left_out = {f"note-{i:02d}" for i in range(12)} - served
    assert not any(key in body for key in left_out), "an excerpt of a hit left out was served"


async def test_a_cut_that_clips_the_one_hit_drops_its_reader_block():
    payload = _reader_answer(1)
    payload["results"][0]["content"] = "long " * 2_000
    fitted = await _fit(payload, 2_000, READER)
    assert fitted.payload["cut"]["clipped"] == 1
    assert "reader_block" not in fitted.payload


async def test_a_cut_of_another_section_keeps_the_reader_block():
    shape = ReplyShape(
        kind="items",
        paths=("memory.results", "knowledge.results"),
        derived=(("memory.results", ("memory.reader_block",)),),
    )
    memory = _reader_answer(3)
    payload = {
        "memory": {"results": memory["results"], "reader_block": memory["reader_block"]},
        "knowledge": {"results": _hits(10)},
    }
    fitted = await _fit(payload, HTTP_MEASURE.whole(payload) - 1_000, shape)
    assert len(fitted.payload["memory"]["results"]) == 3
    assert fitted.payload["memory"]["reader_block"] == memory["reader_block"]
    assert 0 < len(fitted.payload["knowledge"]["results"]) < 10


async def test_a_cut_the_answer_carried_is_merged_with_the_fits():
    payload = {"results": _hits(20), "truncated": True, "cut": {"reason": "cap", "dropped": 5}}
    fitted = await _fit(payload, HTTP_MEASURE.whole(payload) // 2, ITEMS)
    dropped = 20 - len(fitted.payload["results"])
    assert fitted.payload["cut"] == {"reason": "cap", "dropped": 5 + dropped}
    assert fitted.cut is not None
    assert (fitted.cut.reason, fitted.cut.dropped) == ("reply_budget", dropped)
    assert ledger_cut(fitted.cut) == f"reply_budget:{dropped}:0"


async def test_a_default_cut_never_shortens_an_envelope_field():
    payload = {
        "entries": _hits(6, 200),
        "ignored_args": [f"unknown_{i}" for i in range(400)],
        "degraded": ["answer: partial " * 40],
    }
    fitted = await _fit(payload, HTTP_MEASURE.whole(payload) - 600, DEFAULT_SHAPE)
    assert fitted.payload["ignored_args"] == payload["ignored_args"]
    assert fitted.payload["degraded"] == payload["degraded"]
    assert 0 < len(fitted.payload["entries"]) < 6
    assert fitted.kept == {"entries": (0, len(fitted.payload["entries"]), 6)}
