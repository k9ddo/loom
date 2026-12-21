"""Every answer, an abstention included, reports what its searches covered: `searched`,
the distinct filters of its searches with "all sources" for one that names no source,
and `coverage`, the union of its reads' coverage blocks. Both ride the stream's
`loom.citations`, the whole chat response and `assistant.ask`, and the answer's ledger
row, the op's and the chat route's alike, carries their counts and leg states, never a
source's name. A document search offers the model its filters, and a search repeats
another only with the same query and filters."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest
from starlette.responses import JSONResponse, Response

from server.assistant.api.models import AssistantAskInput, AssistantAskOutput
from server.assistant.app import ask, ledger_facts, routes, runtime, tools
from server.assistant.domain.searched import ALL_SOURCES, coverage_union, searched
from server.auth.context import set_current_auth
from server.core import request_work
from server.core.errors import AssistantUpstreamError
from server.core.read_envelope import (
    Coverage,
    CoverageNotes,
    LegCoverage,
    SourceCoverage,
    SourceNote,
    present_coverage,
)
from server.llm import agent as model
from server.observability.event_args import coverage_columns, request_work_columns
from server.operations.toolsets import ASSISTANT_OP_INPUTS
from tests.unit._assistant_script import ScriptedModel, Turn, run_answer, whole_response
from tests.unit.test_assistant_authorization import HEADERS, NS, ORG, ROUTE, _caller
from tests.unit.test_assistant_authorization import client as client  # the fixture
from tests.unit.test_assistant_authorization import world as world  # the fixture

SEARCH = "loom_knowledge_search"
ABSTAIN = "Nothing stored in Loom answers this."


class _Receipt:
    def __init__(self, op: str, result: dict[str, Any] | None = None, **arguments: Any) -> None:
        self.op, self.result = op, result or {}
        self.arguments = {"query": "q", **arguments}


def _block(*legs: LegCoverage, **parts: Any) -> dict[str, Any]:
    empty = not any(leg.hits for leg in legs)
    cov = present_coverage(legs, empty=empty, view="summary", **parts)
    return cov.model_dump(mode="json")


def _search(coverage: dict[str, Any], op: str = "knowledge.search") -> _Receipt:
    return _Receipt(op, {"results": [], "coverage": coverage})


def _tools_answer(*, refuse: str = "") -> Any:
    """Each document search answers with a coverage block whose documents leg is searched,
    and a search naming `refuse` as a source is refused as an unknown source is."""

    def answer(name: str, arguments: dict[str, Any]) -> dict[str, Any] | Response:
        if refuse and refuse in (arguments.get("sources") or []):
            body = {"code": "VALIDATION_FAILED", "reason": "unknown_source"}
            result = {"isError": True, "content": [], "structuredContent": body}
            return JSONResponse({"jsonrpc": "2.0", "id": 1, "result": result})
        leg = LegCoverage(leg="knowledge" if name == SEARCH else "memory", state="searched", hits=0)
        return {"results": [], "coverage": _block(leg)}

    return answer


def _citations(events: list[Any]) -> dict[str, Any]:
    (event,) = [e for e in events if isinstance(e, dict) and e.get("object") == "loom.citations"]
    return event


# ---- searched


def test_a_search_of_one_source_and_one_of_every_source_name_both(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An answer whose searches used source `a` and no source reports `a` and "all
    sources", on the stream, the whole chat response and `assistant.ask`."""
    turns = [
        Turn(calls=[(SEARCH, {"query": "q", "sources": ["a"]}), (SEARCH, {"query": "q"})]),
        ABSTAIN,
    ]
    _, events = run_answer(monkeypatch, "hi", turns=turns, live=True, tools_answer=_tools_answer())
    assert _citations(events)["searched"] == ["a", ALL_SOURCES]
    answer, _ = run_answer(monkeypatch, "hi", turns=turns, tools_answer=_tools_answer())
    assert json.loads(whole_response(answer).body)["searched"] == ["a", ALL_SOURCES]

    async def answered(*_: Any) -> runtime.Answer:
        return answer

    monkeypatch.setattr(runtime, "ask", answered)
    monkeypatch.setattr(ask.runtime, "caller", lambda *_: _caller())
    out = asyncio.run(
        ask.handle_assistant_ask(AssistantAskInput(org=ORG, namespace=NS, question="hi"))
    )
    assert out.searched == ["a", ALL_SOURCES]
    assert out.coverage == answer.coverage and out.coverage is not None


def test_an_abstention_reports_what_it_searched_and_its_coverage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def partly(name: str, _arguments: dict[str, Any]) -> dict[str, Any]:
        leg = LegCoverage(leg="knowledge", state="partial", reason="fanout_limit", hits=0)
        return {"results": [], "coverage": _block(leg)}

    answer, events = run_answer(
        monkeypatch, "When do deploys freeze?", turns=[ABSTAIN], live=True, tools_answer=partly
    )
    event = _citations(events)
    assert (event["support"], event["citations"]) == ("none", [])
    assert event["searched"] == [ALL_SOURCES]
    assert event["coverage"]["complete"] is False
    assert event["coverage"]["legs"] == [
        {"leg": "knowledge", "state": "partial", "reason": "fanout_limit", "hits": 0}
    ]
    assert answer.coverage is not None and not answer.coverage.complete


def test_each_filter_is_named_in_a_fixed_order() -> None:
    receipt = _Receipt(
        "knowledge.search",
        kinds=["wiki"],
        tags=["x"],
        uri_prefix=["docs/"],
        since="2026-01-01T00:00:00Z",
        date="created",
    )
    assert searched([receipt]) == [
        "all sources (kind wiki; tag x; under docs/; created since 2026-01-01)"
    ]


@pytest.mark.parametrize(
    ("window", "words"),
    [
        (
            {"since": "2026-01-01T00:00:00Z", "until": "2026-02-01T00:00:00Z"},
            "modified 2026-01-01 to 2026-02-01",
        ),
        ({"until": "2026-02-01T00:00:00Z"}, "modified until 2026-02-01"),
        # An instant is named by its UTC date.
        ({"since": "2026-01-01T02:00:00+05:00", "date": "modified"}, "modified since 2025-12-31"),
    ],
)
def test_a_window_is_named_by_its_dates_and_the_date_it_compares(
    window: dict[str, str], words: str
) -> None:
    receipt = _Receipt("knowledge.search", sources=["team-wiki", "handbook"], **window)
    assert searched([receipt]) == [f"team-wiki, handbook ({words})"]


def test_a_repeated_entry_is_named_once_and_only_searches_are_named() -> None:
    receipts = [
        _Receipt("knowledge.search", sources=["a"]),
        _Receipt("memory.search"),
        _Receipt("knowledge.get", source_uri="docs/a.md"),
        _Receipt("knowledge.search", sources=["a"], top_k=10),
        _Receipt("knowledge.grep", uri_prefix=["docs/"]),
        _Receipt("knowledge.search"),
    ]
    assert searched(receipts) == ["a", "all sources (under docs/)", ALL_SOURCES]
    assert searched([]) == []


def test_a_source_the_search_refuses_is_never_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source the caller cannot read, another namespace's included, is refused by the
    search itself, as an unknown one is: the answer ends there, and neither it nor its
    ledger facts name or count that search."""
    turns = [Turn(calls=[(SEARCH, {"query": "q", "sources": ["other-team-notes"]})]), ABSTAIN]
    work = request_work.RequestWork()
    original = runtime.Ticket

    def ticket(*args: Any, **kwargs: Any) -> runtime.Ticket:
        return original(*args, **{**kwargs, "work": work})

    monkeypatch.setattr(runtime, "Ticket", ticket)
    answer, events = run_answer(
        monkeypatch,
        "When do deploys freeze?",
        turns=turns,
        live=True,
        tools_answer=_tools_answer(refuse="other-team-notes"),
    )
    assert events[-1]["error"]["reason"] == "tool_failed"
    assert answer.searched == [ALL_SOURCES]
    assert "other-team-notes" not in json.dumps(events)
    assert work.answer_facts["searched_count"] == "1"


# ---- coverage


def test_a_leg_takes_the_entry_that_falls_furthest_short_of_a_whole_read() -> None:
    searched_leg = LegCoverage(leg="knowledge", state="searched", hits=2, ms=10)
    partial = LegCoverage(
        leg="knowledge", state="partial", reason="fanout_limit", hits=1, ms=30, namespaces=["b"]
    )
    union = coverage_union([_search(_block(searched_leg)), _search(_block(partial))])
    assert union is not None and not union.complete
    (leg,) = union.legs
    assert (leg.state, leg.reason, leg.hits, leg.ms, leg.namespaces) == (
        "partial",
        "fanout_limit",
        3,
        30,
        ["b"],
    )
    assert "Partly searched: documents (too many namespaces)." in union.summary


def test_a_narrowed_skip_falls_short_of_nothing() -> None:
    skipped = LegCoverage(leg="conversations", state="skipped", reason="filtered_out")
    found = LegCoverage(leg="conversations", state="searched", hits=4)
    union = coverage_union([_search(_block(skipped)), _search(_block(found))])
    assert union is not None and union.complete
    assert [(leg.state, leg.reason, leg.hits) for leg in union.legs] == [("searched", None, 4)]


def test_a_source_behind_in_one_block_leaves_the_union_incomplete() -> None:
    leg = LegCoverage(leg="knowledge", state="searched", hits=1)
    current = SourceCoverage(name="team-wiki", kind="wiki", state="current", lag_bound_s=60)
    behind = SourceCoverage(name="team-wiki", kind="wiki", state="behind", lag_bound_s=600)
    blocks = [_block(leg, sources=[current]), _block(leg, sources=[behind])]
    union = coverage_union([_search(b) for b in blocks])
    assert union is not None and not union.complete
    assert [(s.name, s.state, s.lag_bound_s) for s in union.sources] == [
        ("team-wiki", "behind", 600)
    ]


def test_withheld_counts_take_the_largest_never_the_sum() -> None:
    leg = LegCoverage(leg="knowledge", state="searched", hits=1)
    blocks = [_block(leg, withheld={"stale_copy": 2}), _block(leg, withheld={"stale_copy": 3})]
    union = coverage_union([_search(b) for b in blocks])
    assert union is not None and union.withheld == {"stale_copy": 3}


def test_a_source_to_connect_is_noted_once() -> None:
    note = SourceNote(
        name="team-drive", namespace="acme-handbook", link="https://example.com/connect"
    )
    notes = CoverageNotes(sources=[("connect_to_read", note)])
    leg = LegCoverage(leg="knowledge", state="searched", hits=1)
    blocks = [_block(leg, notes=notes), _block(leg, notes=notes)]
    union = coverage_union([_search(b) for b in blocks])
    assert union is not None and union.connect_to_read == [note] and not union.complete


def test_only_shared_coverage_blocks_of_the_present_are_joined() -> None:
    leg = LegCoverage(leg="memory", state="searched", hits=1)
    invalid = {"complete": "maybe", "legs": "none"}
    # knowledge.get's own `coverage` reports the document's extraction.
    extraction = {"complete": True, "pages": 3, "summary": "All 3 pages extracted."}
    past = Coverage(complete=True, summary="", clock="record").model_dump(mode="json")
    union = coverage_union(
        [
            _search(_block(leg), op="memory.search"),
            _search(invalid),
            _Receipt("knowledge.get", {"coverage": extraction}),
            _search(past),
        ]
    )
    assert union is not None and [leg.leg for leg in union.legs] == ["memory"]
    assert (
        coverage_union([_search(invalid), _Receipt("knowledge.get", {"coverage": extraction})])
        is None
    )
    assert coverage_union([]) is None


# ---- ledger


def test_a_work_bag_flattens_its_answer_facts_onto_the_row() -> None:
    work = request_work.RequestWork()
    assert not [k for k in request_work_columns(work) if k.startswith("out_searched")]
    work.answer_facts.update({"searched_count": "2"})
    work.answer_facts["not an identifier"] = "3"
    work.answer_facts["nested"] = {"a": 1}  # type: ignore[assignment]
    columns = request_work_columns(work)
    assert columns["out_searched_count"] == "2"
    assert "out_nested" not in columns and not [k for k in columns if " " in k]


def _legs(n: int, last: LegCoverage) -> Coverage:
    legs = [
        LegCoverage(leg=f"leg_{i:02d}_of_the_answer", state="searched", hits=1) for i in range(n)
    ]
    return Coverage(complete=False, legs=[*legs, last], summary="")


def test_the_coverage_legs_fact_keeps_the_search_rows_form() -> None:
    """The answer's `coverage_legs` is `coverage_columns`' own value, past the identifier
    bound: a block of a dozen legs keeps its last one, a longer block the search row's
    400-character cut with its `,+N` tail, and any longer fact is cut at 400."""
    live = LegCoverage(leg="live", state="rate_limited", reason="rate_limited")
    for coverage in (_legs(11, live), _legs(30, live)):
        expected = coverage_columns({"coverage": coverage.model_dump(mode="json")})
        work = request_work.RequestWork()
        ledger_facts.record(work, searched=["all sources"], coverage=coverage)
        columns = request_work_columns(work)
        assert columns["out_coverage_legs"] == expected["out_coverage_legs"]
        assert columns["out_coverage_complete"] == "false"
        assert len(columns["out_coverage_legs"]) > 200
    assert columns["out_coverage_legs"].rsplit(",", 1)[-1].startswith("+")
    assert len(columns["out_coverage_legs"]) <= 400
    work = request_work.RequestWork()
    work.answer_facts["long"] = "x" * 450
    long = request_work_columns(work)["out_long"]
    assert len(long) == 400 and long.endswith("…")


def test_the_twelve_leg_block_keeps_its_live_leg() -> None:
    live = LegCoverage(leg="live", state="rate_limited", reason="rate_limited")
    work = request_work.RequestWork()
    ledger_facts.record(work, searched=[], coverage=_legs(11, live))
    legs = request_work_columns(work)["out_coverage_legs"]
    assert legs.endswith("live=rate_limited:rate_limited") and len(legs) > 200


def _answering_model(monkeypatch: pytest.MonkeyPatch, turns: list[Turn | str]) -> None:
    scripted = ScriptedModel(turns)
    monkeypatch.setattr(model, "model_for", lambda *_: scripted)

    async def request(self: tools.Tools, name: str, args: dict[str, Any]) -> dict[str, Any]:
        answer = _tools_answer()(name, args)
        assert isinstance(answer, dict)
        return answer

    monkeypatch.setattr(tools.Tools, "_request", request)


TWO_SEARCHES = [
    Turn(calls=[(SEARCH, {"query": "freeze", "sources": ["team-wiki"]})]),
    "Deploys freeze on Fridays.",
]


def test_the_op_row_carries_the_answer_facts(world: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    _answering_model(monkeypatch, TWO_SEARCHES)

    async def asked() -> tuple[AssistantAskOutput, dict[str, str]]:
        work = request_work.begin()
        set_current_auth(_caller())
        question = AssistantAskInput(org=ORG, namespace=NS, question="When do deploys freeze?")
        return await ask.handle_assistant_ask(question), request_work_columns(work)

    out, columns = asyncio.run(asked())
    assert out.searched == [ALL_SOURCES, "team-wiki"]
    assert columns["out_searched_count"] == "2"
    assert columns["out_coverage_complete"] == "true"
    assert columns["out_coverage_legs"] == "memory=searched,knowledge=searched"
    assert "team-wiki" not in json.dumps(columns)


@pytest.mark.parametrize("stream", [True, False])
def test_the_chat_routes_row_carries_the_answer_facts(
    client: Any, monkeypatch: pytest.MonkeyPatch, stream: bool
) -> None:
    _answering_model(monkeypatch, TWO_SEARCHES)
    rows: list[dict[str, str]] = []
    monkeypatch.setattr(
        routes,
        "emit_agent_event",
        lambda **_: rows.append(request_work_columns(request_work.current())),
    )
    http, _ = client
    question = [{"role": "user", "content": "When do deploys freeze?"}]
    r = http.post(ROUTE, headers=HEADERS, json={"messages": question, "stream": stream})
    assert r.status_code == 200
    (columns,) = rows
    assert columns["out_searched_count"] == "2"
    assert columns["out_coverage_complete"] == "true"
    assert columns["out_coverage_legs"] == "memory=searched,knowledge=searched"
    assert "team-wiki" not in json.dumps(columns)
    if not stream:
        assert r.json()["searched"] == [ALL_SOURCES, "team-wiki"]


def test_an_answer_that_ends_on_its_step_budget_still_counts_its_searches(
    client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _answering_model(monkeypatch, [Turn(calls=[(SEARCH, {"query": "freeze"})])])
    monkeypatch.setattr(runtime.settings, "assistant_max_steps", 1)
    rows: list[dict[str, str]] = []
    monkeypatch.setattr(
        routes,
        "emit_agent_event",
        lambda **_: rows.append(request_work_columns(request_work.current())),
    )
    http, _ = client
    question = [{"role": "user", "content": "When do deploys freeze?"}]
    r = http.post(ROUTE, headers=HEADERS, json={"messages": question, "stream": True})
    assert '"reason": "step_budget"' in r.text
    (columns,) = rows
    assert columns["out_searched_count"] == "1"
    assert columns["out_coverage_legs"] == "memory=searched,knowledge=searched"


# ---- tools


def _descriptor(op_tool: str) -> dict[str, Any]:
    tool = tools.Tools("acme", "acme-handbook", "t", "r")
    name = tool.operations[op_tool].name
    (described,) = tool.descriptors({name})
    parameters: dict[str, Any] = described["function"]["parameters"]
    return parameters


def test_a_document_search_offers_exactly_its_row() -> None:
    offered = set(_descriptor(SEARCH)["properties"])
    assert offered == ASSISTANT_OP_INPUTS["knowledge.search"]
    assert {"sources", "tags", "uri_prefix", "since", "until", "date"} <= offered
    assert not {"sources", "tags", "since", "date"} & set(
        _descriptor("loom_memory_search")["properties"]
    )


def _calls(monkeypatch: pytest.MonkeyPatch) -> tuple[tools.Tools, list[dict[str, Any]]]:
    sent: list[dict[str, Any]] = []

    async def request(self: tools.Tools, name: str, args: dict[str, Any]) -> dict[str, Any]:
        sent.append(args)
        return {"results": []}

    monkeypatch.setattr(tools.Tools, "_request", request)
    return tools.Tools("acme", "acme-handbook", "t", "r"), sent


def test_a_search_input_outside_its_row_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    tool, sent = _calls(monkeypatch)
    call = {"query": "freeze", "lexical_weight": 0.5}
    with pytest.raises(AssistantUpstreamError, match="outside its bounded schema"):
        asyncio.run(tool.call(SEARCH, call, origin="model_tool"))
    assert sent == []


def test_a_search_repeats_another_only_with_the_same_query_and_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tool, sent = _calls(monkeypatch)

    async def scenario() -> None:
        await tool.call(SEARCH, {"query": "Deploy  freeze"}, origin="host_context")
        one_source = {"query": "deploy freeze", "sources": ["team-wiki"]}
        await tool.call(SEARCH, one_source, origin="model_tool")
        # Another top_k, or a filter sent empty, searches the same again.
        for again in ({**one_source, "top_k": 9}, {"query": "deploy freeze", "sources": []}):
            with pytest.raises(AssistantUpstreamError, match="repeated") as repeated:
                await tool.call(SEARCH, again, origin="model_tool")
            assert repeated.value.extra["reason"] == "model_failed"

    asyncio.run(scenario())
    assert [args.get("sources") for args in sent] == [None, ["team-wiki"]]
