"""code.search's listwise pick (`rerank: "builtin:pick"`): for an issue-shaped query one
call of the deployment's pick model reads a header line for each of the first ranked
units and names the definitions a fix changes, with how sure it is. The picks are
served first in the model's order, through the window, and the reply carries the
confidence word while the model's first pick is the first result. With no pick model,
on a query that is not a bug report, on an LLM-free read, in a namespace over its LLM
cap, over several namespaces, after a failed call or one the inference gateway refuses
for the caller the search is the one without it."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from server.code.api.models_search import CodeAskInput, CodeSearchInput, CodeSearchOutput
from server.code.app import search as cs
from server.code.app.search import rerank as cs_rerank
from server.code.domain.units import CodeUnit
from server.core.errors import ModelCallDeferred, ModelCallRefused, caller_text
from server.llm import customer
from server.llm.client import LLMResult
from server.llm.fake import FakeLLMClient
from server.llm.identity import IdentityUnread
from server.memory.api.models_search import MemorySearchInput
from server.settings import settings
from tests.unit.code_search_world import ISSUE, ChunkRepo, Embedder, PickModel

_QUESTION = "where do we retry uploads"


def _search(
    model: Any, query: str = ISSUE, *, pick_model: str = "pick-model", top_k: int = 4, **kw: Any
) -> Any:
    with (
        patch.multiple(
            settings,
            code_fusion_signals=False,
            code_search_pr_leg="off",
            code_search_file_saturation=0.5,
            code_search_pick_model=pick_model,
        ),
        patch("server.llm.client.get_llm_client_without_fallback", lambda name, **k: model),
    ):
        return asyncio.run(
            cs.search(
                ChunkRepo(),
                "o",
                "n",
                query=query,
                top_k=top_k,
                embedder=Embedder(),
                bodies="none",
                **kw,
            )
        )


def _picks(*numbers: int, confidence: str = "high") -> PickModel:
    return PickModel(json.dumps({"picks": list(numbers), "confidence": confidence}))


def _page(result: Any) -> list[str]:
    return [u.unit_id for u in result.units]


def _counters(result: Any) -> dict[str, Any]:
    """`retrieval_work` without its wall-clock entries and the corpus statistics' cache,
    which the first search of a process fills."""
    work = result.retrieval_work
    return {k: v for k, v in work.items() if not k.endswith("_ms") and "corpus_stats" not in k}


def _same_answer(result: Any, plain: Any) -> bool:
    return (
        [u.model_dump() for u in result.units] == [u.model_dump() for u in plain.units]
        and [u.unit_id for u in result.pool] == [u.unit_id for u in plain.pool]
        and result.score_explanation == plain.score_explanation
        and _counters(result) == _counters(plain)
        and result.pick_confidence == ""
    )


def test_the_picks_are_served_first_in_the_models_order_with_its_confidence() -> None:
    plain = _search(_picks(), rerank_endpoint="")
    # saturation spreads the file's later units behind the other file
    assert _page(plain) == ["a1", "b1", "a2", "a3"]
    model = _picks(2, 1)
    result = _search(model, rerank_endpoint="builtin:pick")
    # two units of one file, the third before the second: the window keeps both where
    # the model put them and spreads what follows, the file's third unit behind b1
    assert _page(result) == ["a3", "a2", "b1", "a1"]
    assert [u.unit_id for u in result.pool] == ["a3", "a2", "b1", "a1"]
    assert result.pick_confidence == "high"
    assert result.retrieval_work["inline_rerank_used"] == 1
    assert "rerank=pick(high, picks=2)" in result.score_explanation
    assert "saturation=0.5(below_reranked)" in result.score_explanation
    # the scores are the fused ones: the pick orders, it does not score
    assert result.units[0].score < result.units[1].score


def test_the_model_reads_the_report_and_one_header_line_a_unit() -> None:
    model = _picks(0)
    _search(model, rerank_endpoint="builtin:pick")
    (call,) = model.calls
    assert call["user"] == (
        f"Bug report:\n{ISSUE}\n\nCandidates:\n"
        "[0] src/a.py:1-9 app.a::send — def send(bucket, key):\n"
        "[1] src/a.py:20-28 app.a::retry — def retry(bucket, key):\n"
        "[2] src/a.py:40-48 app.a::Uploader::close — def close(bucket, key):\n"
        "[3] src/b.py:1-9 app.b::validate — def validate(bucket, key):\n\n"
        "Return the JSON object now."
    )
    assert call["system"] == cs_rerank._PICK_SYSTEM
    assert call["max_tokens"] == 800 and call["response_format"] == cs_rerank._PICK_FORMAT


def test_a_confidence_word_with_no_pick_is_carried_and_orders_nothing() -> None:
    plain = _search(_picks(), rerank_endpoint="")
    result = _search(_picks(confidence="low"), rerank_endpoint="builtin:pick")
    assert _page(result) == _page(plain) and result.pick_confidence == "low"
    assert "rerank=pick(low, picks=0)" in result.score_explanation
    assert "saturation=0.5" in result.score_explanation
    assert "below_reranked" not in result.score_explanation


def test_a_window_that_serves_another_unit_first_carries_no_word() -> None:
    # the seen-set drops the model's first pick: its word was of that unit
    result = _search(_picks(2, 1), rerank_endpoint="builtin:pick", exclude_unit_ids=["a3"])
    assert _page(result)[0] == "a2" and result.pick_confidence == ""
    # a later pick dropped: the first pick is still the first result
    result = _search(_picks(2, 1), rerank_endpoint="builtin:pick", exclude_unit_ids=["a2"])
    assert _page(result)[0] == "a3" and result.pick_confidence == "high"
    # a word with no pick is of the ranking as the pick left it, first unit first
    low = _picks(confidence="low")
    result = _search(low, rerank_endpoint="builtin:pick", exclude_unit_ids=["a1"])
    assert _page(result)[0] == "a2" and result.pick_confidence == ""
    result = _search(low, rerank_endpoint="builtin:pick", exclude_unit_ids=["a2"])
    assert _page(result)[0] == "a1" and result.pick_confidence == "low"


def test_a_budget_shorter_than_a_model_call_skips_the_pick() -> None:
    from server.code.domain import deadline

    units = [CodeUnit(unit_id=f"u{i}", path="a.py", start_line=i, end_line=i) for i in range(3)]
    model = _picks(2)

    def stage(ms: int) -> tuple[list[CodeUnit], Any]:
        result = cs.CodeSearchResult(budget=deadline.start(ms))
        with (
            patch.object(settings, "code_search_pick_model", "pick-model"),
            patch("server.llm.client.get_llm_client_without_fallback", lambda name, **k: model),
        ):
            plan = cs_rerank._rerank_plan("builtin:pick", units, {}, prose=True, issue=True)
            ranked, ordered = asyncio.run(
                cs_rerank._rerank_stage(plan, ISSUE, list(units), {}, result)
            )
        assert len(ordered) == len(model.calls)
        return ranked, result

    # a cross-encoder call starts with this much left; the pick's call takes longer
    ranked, result = stage(2000)
    assert model.calls == [] and ranked == units and result.pick_confidence == ""
    assert result.partial_reason == "deadline 2000 ms: rerank skipped"
    ranked, result = stage(5000)
    assert ranked[0].unit_id == "u2" and result.pick_confidence == "high" and not result.partial


def test_no_pick_model_is_the_search_without_the_pick() -> None:
    plain = _search(_picks(), rerank_endpoint="")
    model = _picks(2, 1)
    result = _search(model, rerank_endpoint="builtin:pick", pick_model="")
    assert model.calls == [] and _same_answer(result, plain)


def test_a_model_whose_provider_has_no_key_is_the_search_without_the_pick() -> None:
    plain = _search(_picks(), rerank_endpoint="")
    result = _search(FakeLLMClient(model="fake-echo-1[pick-model]"), rerank_endpoint="builtin:pick")
    assert _same_answer(result, plain)


def test_a_query_that_is_not_a_bug_report_is_not_picked() -> None:
    plain = _search(_picks(), _QUESTION, rerank_endpoint="")
    model = _picks(2, 1)
    result = _search(model, _QUESTION, rerank_endpoint="builtin:pick")
    assert model.calls == [] and _same_answer(result, plain)


def test_an_llm_free_read_is_not_picked() -> None:
    plain = _search(_picks(), rerank_endpoint="")
    model = _picks(2, 1)
    with patch.object(cs_rerank, "no_llm_call", lambda: True):
        result = _search(model, rerank_endpoint="builtin:pick")
    assert model.calls == [] and _same_answer(result, plain)


def test_the_deployment_default_never_names_the_pick() -> None:
    plain = _search(_picks(), rerank_endpoint="")
    model = _picks(2, 1)
    with patch.multiple(
        settings, code_search_rerank_default="builtin:pick", code_search_rerank_kinds="any"
    ):
        result = _search(model, rerank_endpoint="")
    assert model.calls == [] and _same_answer(result, plain)


@pytest.mark.parametrize(
    "reply",
    [
        "",
        "I would pick the first one.",
        '{"picks": [2, 1]}',
        '{"picks": [2], "confidence": "sure"}',
        # a word with no candidate to be about: line numbers, or numbers past the list
        '{"picks": [140, 212], "confidence": "high"}',
        '{"picks": [140, 212], "confidence": "medium"}',
        '{"picks": [], "confidence": "high"}',
        # `high` is said of the first number, and the first number is not a candidate
        '{"picks": [140, 2], "confidence": "high"}',
    ],
)
def test_a_reply_that_is_not_the_object_keeps_the_ranking_and_says_so(reply: str) -> None:
    plain = _search(_picks(), rerank_endpoint="")
    result = _search(PickModel(reply), rerank_endpoint="builtin:pick")
    assert _page(result) == _page(plain) and result.pick_confidence == ""
    assert result.retrieval_work["pick_failed"] == 1
    assert "inline_rerank_used" not in result.retrieval_work
    assert "rerank=" not in result.score_explanation


def test_a_failed_call_keeps_the_ranking() -> None:
    class _Down(PickModel):
        async def complete(self, system: str, user: str, **kw: Any) -> LLMResult:
            raise RuntimeError("provider down")

    plain = _search(_picks(), rerank_endpoint="")
    result = _search(_Down(""), rerank_endpoint="builtin:pick")
    assert _page(result) == _page(plain) and result.retrieval_work["pick_failed"] == 1


def test_only_candidate_numbers_count_and_at_most_eight() -> None:
    parse = cs_rerank._parse_picks
    reply = '{"picks": [3, 3, 12, -1, "2", true, 0], "confidence": "medium"}'
    assert parse(reply, 4) == ([3, 0], "medium")
    many = json.dumps({"picks": list(range(20)), "confidence": "high"})
    assert parse(many, 100) == (list(range(8)), "high")
    # a model that wraps the object in prose or a fence is still read
    assert parse('```json\n{"picks": [1], "confidence": "low"}\n```', 4) == ([1], "low")
    # `medium` is said of the picks together, `low` of none of them
    assert parse('{"picks": [140, 2], "confidence": "medium"}', 4) == ([2], "medium")
    assert parse('{"picks": [140], "confidence": "low"}', 4) == ([], "low")
    for reply in (
        '{"picks": [true, 1], "confidence": "high"}',
        '{"picks": 3, "confidence": "high"}',
    ):
        with pytest.raises((ValueError, TypeError)):
            parse(reply, 4)


def test_the_pool_is_the_first_hundred_distinct_units() -> None:
    units = [CodeUnit(unit_id=f"u{i}", path="a.py", start_line=i, end_line=i) for i in range(150)]
    units.insert(1, units[0].model_copy(update={"unit_id": "twin"}))  # one span, two chunks
    model = _picks(99, 0)
    ranked, picked, said = asyncio.run(cs_rerank._pick_units(model, "it fails", units))
    lines = model.calls[0]["user"].split("Candidates:\n")[1].split("\n\n")[0].split("\n")
    assert len(lines) == 100 and lines[1].startswith("[1] a.py:1-1") and lines[-1][:4] == "[99]"
    assert (picked, said) == (2, "high")
    assert [u.unit_id for u in ranked[:4]] == ["u99", "u0", "twin", "u1"] and len(ranked) == 151


def test_a_header_line_shows_the_line_that_declares_the_unit() -> None:
    def line(body: str, symbol: str = "pkg.mod::Uploader::send") -> str:
        unit = CodeUnit(unit_id="u", path="src/io.py", start_line=3, end_line=9, symbol=symbol)
        return cs_rerank._header_line(7, unit.model_copy(update={"body": body}))

    head = "[7] src/io.py:3-9 pkg.mod::Uploader::send"
    # a decorator and a comment that names something else are passed over
    body = "    @send.setter\n    # resend on failure\n    def send(self, key):\n        pass"
    assert line(body) == f"{head} — def send(self, key):"
    # no line names the symbol: the first line with text
    assert line("\n\n  LIMITS = {}\n  x = 1") == f"{head} — LIMITS = {{}}"
    assert line("LIMITS = {}", symbol="") == "[7] src/io.py:3-9 — LIMITS = {}"
    assert line("") == head
    assert line("def send(" + "a, " * 80 + "):").endswith("a, " * 37)


def _handle(
    monkeypatch: Any,
    model: Any,
    *,
    over_cap: bool = False,
    noted: bool = False,
    literal_cut: bool = False,
    **kw: Any,
) -> tuple[dict[str, Any], list[Any]]:
    """The registered op's reply over `ChunkRepo`, and what it wrote to the memo. `noted`: a
    read inside the search falls back and says so in `degraded`. `literal_cut`: the
    definition leg's literal read reached its bound, which names nothing."""
    import server.operations  # noqa: F401 — handlers import wire models lazily
    from server.code.app import search_memo as memo
    from server.code.app.search import handler
    from server.embedding import embedder as embedding

    for name, value in {
        "code_intel_enabled": True,
        "code_org": "o",
        "code_namespace": "n",
        "code_trace_log_enabled": False,
        "code_risk_annotations": False,
        "code_search_cursor_enabled": False,
        "code_fusion_signals": False,
        "code_search_pr_leg": "off",
        "code_search_pick_model": "pick-model",
    }.items():
        monkeypatch.setattr(settings, name, value)
    puts: list[Any] = []

    async def no_hit(*a: Any, **k: Any) -> None:
        return None

    async def as_of(repo: Any, org: str, ns: str) -> dict[str, Any]:
        return {"commit": "c" * 40}

    async def thresholds(org: str, ns: str) -> tuple[float, float, float]:
        if noted:
            from server.observability import degradations

            degradations.partial("code_index", "lexical_leg_dropped", "DatabaseError")
        return 0.30, 0.22, 0.62

    async def cap(org: str, ns: str, **k: Any) -> bool:
        return over_cap

    async def no_coverage_note(repo: Any, org: str, ns: str) -> str:
        # `ChunkRepo` has no counts read, whose failure would keep the answer from the memo
        return ""

    monkeypatch.setattr("server.observability.budget.namespace_over_cap", cap)
    monkeypatch.setattr(memo, "enabled", lambda _input: True)
    monkeypatch.setattr(memo, "get", no_hit)
    monkeypatch.setattr(memo, "put", lambda *a, **k: puts.append(a))
    monkeypatch.setattr(handler, "CodeRepo", lambda: ChunkRepo())
    monkeypatch.setattr(handler, "index_as_of", as_of)
    monkeypatch.setattr(handler, "embedding_coverage_note", no_coverage_note)
    monkeypatch.setattr(handler, "resolve_code_thresholds", thresholds)
    if literal_cut:
        from server.code.app.search import definitions, gather

        class _Slow:
            async def literal_function_chunks(self, *_a: Any, **_k: Any) -> list[Any]:
                await asyncio.sleep(60)
                return []

        async def cut(*_a: Any, work: dict[str, int], **_k: Any) -> list[dict[str, Any]]:
            # the literal read, past its bound
            return await definitions._literal_leg(
                _Slow(),  # type: ignore[arg-type]
                "o",
                "n",
                "m",
                ["quota-exceeded"],
                seconds=0.001,
                work=work,
                path_prefix="",
                scope=None,
            )

        monkeypatch.setattr(gather, "_definition_leg", cut)
    monkeypatch.setattr(embedding, "get_embedder", lambda: Embedder())
    monkeypatch.setattr(
        "server.llm.client.get_llm_client_without_fallback", lambda name, **k: model
    )
    request = CodeSearchInput(query=ISSUE, top_k=3, bodies="none", **kw)
    out = asyncio.run(handler.handle_code_search(request))
    return out.model_dump(mode="json"), puts


def test_the_reply_carries_the_confidence_and_a_failed_pick_is_not_replayed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plain, puts = _handle(monkeypatch, _picks(2, 1))
    assert [u["unit_id"] for u in plain["results"]] == ["a1", "b1", "a2"]
    assert "pick_confidence" not in plain and len(puts) == 1
    picked, puts = _handle(monkeypatch, _picks(2, 1), rerank="builtin:pick")
    assert [u["unit_id"] for u in picked["results"]] == ["a3", "a2", "b1"]
    assert picked["pick_confidence"] == "high" and len(puts) == 1
    # the next search may get an answer from the model: this one is not kept for the
    # memo's lifetime
    failed, puts = _handle(monkeypatch, PickModel("no object"), rerank="builtin:pick")
    assert failed["results"] == plain["results"] and "pick_confidence" not in failed
    assert failed["retrieval_work"]["pick_failed"] == 1 and puts == []


def test_a_search_served_from_a_fallback_is_not_memoized(monkeypatch: pytest.MonkeyPatch) -> None:
    """A replay would serve it later without its `degraded`."""
    plain, puts = _handle(monkeypatch, _picks(2, 1))
    assert len(puts) == 1
    noted, puts = _handle(monkeypatch, _picks(2, 1), noted=True)
    assert noted["results"] == plain["results"] and puts == []


def test_a_search_whose_literal_read_was_cut_is_not_memoized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cut names nothing, but under load it can drop a rare literal's function: the
    run says so in its work counters and is not kept for the memo's lifetime."""
    plain, puts = _handle(monkeypatch, _picks(2, 1))
    assert "literal_read_cut" not in plain["retrieval_work"] and len(puts) == 1
    cut, puts = _handle(monkeypatch, _picks(2, 1), literal_cut=True)
    assert cut["results"] == plain["results"] and puts == []
    assert cut["retrieval_work"]["literal_read_cut"] == 1


class _Held(PickModel):
    """A pick model whose call is held: `error` is raised in place of an answer."""

    def __init__(self, error: Exception) -> None:
        super().__init__("")
        self.error = error

    async def complete(self, system: str, user: str, **kw: Any) -> LLMResult:
        self.calls.append({"system": system, "user": user, **kw})
        raise self.error


@pytest.mark.parametrize(
    "answer",
    [
        ModelCallRefused("refused (403 agent_denied)", gateway_status=403, gateway_code="x"),
        ModelCallDeferred("asked to wait (429 agent_request_limit)", retry_after_s=30),
    ],
)
def test_a_pick_the_gateway_refuses_for_the_caller_keeps_the_ranking_and_says_so(
    monkeypatch: pytest.MonkeyPatch, answer: Exception
) -> None:
    from server.observability import degradations

    plain, _ = _handle(monkeypatch, _picks(2, 1))
    model = _Held(answer)
    degradations.begin()
    held, puts = _handle(monkeypatch, model, rerank="builtin:pick")
    # the gateway was asked once, and its answer is not the search's
    assert len(model.calls) == 1
    assert held["results"] == plain["results"] and "pick_confidence" not in held
    assert degradations.current() == [f"llm: pick_skipped ({caller_text(answer)})"]
    # a caller that asked for the pick reads that none was made, and the gateway may
    # take the caller back: the answer is not kept for the memo's lifetime
    assert held["retrieval_work"]["pick_failed"] == 1 and puts == []


@pytest.mark.parametrize(
    "hold",
    [
        customer.ModelCallsDisabled("switched off"),
        customer.SwitchUnread("stale"),
        IdentityUnread("unread"),
        customer.Unattributed("names no customer"),
    ],
)
def test_a_pick_call_held_before_it_is_sent_fails_the_search(hold: Exception) -> None:
    # what `require()` refuses holds the search's embedding too: never a kept ranking
    with pytest.raises(type(hold)):
        _search(_Held(hold), rerank_endpoint="builtin:pick")


def test_a_namespace_over_its_llm_cap_makes_no_pick_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plain, plain_puts = _handle(monkeypatch, _picks(2, 1), rerank="none")
    model = _picks(2, 1)
    capped, puts = _handle(monkeypatch, model, rerank="builtin:pick", over_cap=True)
    assert model.calls == [] and capped["results"] == plain["results"]
    assert "pick_confidence" not in capped and "pick_failed" not in capped["retrieval_work"]
    # the answer is the one a request for no reranker gets, under that request's memo key
    assert [put[2] for put in puts] == [put[2] for put in plain_puts]
    # under the cap the same request is picked, under its own key
    picked, puts = _handle(monkeypatch, model, rerank="builtin:pick")
    assert len(model.calls) == 1 and picked["pick_confidence"] == "high"
    assert puts[0][2] != plain_puts[0][2]


def test_a_search_of_several_namespaces_makes_no_pick_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app import search_fanout

    asked: list[str] = []

    async def allowed(org: str, namespaces: list[str], **k: Any) -> None:
        return None

    async def single(request: CodeSearchInput) -> CodeSearchOutput:
        asked.append(request.rerank)
        return CodeSearchOutput(results=[], route="hybrid")

    monkeypatch.setattr(search_fanout, "authorize", allowed)
    request = CodeSearchInput(org="o", query=ISSUE, namespaces=["a", "b"], rerank="builtin:pick")
    out = asyncio.run(search_fanout.fan_out(request, single))
    assert asked == ["none", "none"] and out.pick_confidence == ""


def test_a_later_page_searched_again_carries_no_word(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app.search import handler

    async def searched(request: CodeSearchInput) -> CodeSearchOutput:
        units = [CodeUnit(unit_id=f"c{i}", path=f"p{i}", body="b") for i in range(4)]
        return CodeSearchOutput(results=units, route="hybrid", pick_confidence="high")

    monkeypatch.setattr(handler, "handle_code_search", searched)
    request = CodeSearchInput(org="o", namespace="n", query=ISSUE, top_k=2, rerank="builtin:pick")
    page = asyncio.run(handler._page_by_research(request, offset=2, reason="pool_not_found"))
    # the word is of the first unit, which this page does not hold
    assert [u.unit_id for u in page.results] == ["c2", "c3"] and page.pick_confidence == ""
    first = asyncio.run(handler._page_by_research(request, offset=0, reason="pool_not_found"))
    assert [u.unit_id for u in first.results] == ["c0", "c1"] and first.pick_confidence == "high"


def test_only_code_search_takes_the_pick_and_an_empty_confidence_is_off_the_wire() -> None:
    assert CodeSearchInput(org="o", namespace="n", query="q", rerank=" builtin:pick ").rerank == (
        "builtin:pick"
    )
    with pytest.raises(ValidationError, match="'builtin:pick' or a configured endpoint"):
        CodeSearchInput(org="o", namespace="n", query="q", rerank="builtin:picks")
    with pytest.raises(ValidationError, match="rerank takes a name"):
        CodeAskInput(org="o", namespace="n", question="q", rerank="builtin:pick")
    with pytest.raises(ValidationError, match="rerank takes a name"):
        MemorySearchInput(org="o", namespace="n", query="q", rerank="builtin:pick")
    assert "pick_confidence" not in CodeSearchOutput(results=[], route="hybrid").model_dump()
    served = CodeSearchOutput(results=[], route="hybrid", pick_confidence="medium")
    assert served.model_dump()["pick_confidence"] == "medium"


def test_a_search_is_kept_by_its_own_notes_not_by_its_requests_earlier_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A note the request made before the search ran (a code.ask step, a fan-out's other
    namespace) leaves the search's own answer whole: it is memoized, its pool row lists
    none of it, and the response still names it. A note of its own keeps it out."""
    from server.code.app import search_cursor as paging
    from server.observability import degradations

    pools: list[Any] = []
    monkeypatch.setattr(paging, "enabled", lambda: True)
    monkeypatch.setattr(paging, "encode", lambda **k: "cursor")
    monkeypatch.setattr(paging, "put_pool", lambda o, n, k, payload, **kw: pools.append(payload))
    earlier = "rerank: input_order_kept (x)"
    for own in (False, True):
        degradations.begin()
        degradations.partial("rerank", "input_order_kept", "x")
        out, puts = _handle(monkeypatch, _picks(2, 1), noted=own)
        mine = ["code_index: lexical_leg_dropped (DatabaseError)"] if own else []
        assert len(puts) == (0 if own else 1)
        assert [p["degraded"] for p in pools] == [mine] and out["next_cursor"] == "cursor"
        assert degradations.current() == [earlier, *mine]
        pools.clear()
