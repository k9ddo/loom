"""bench/agent_loop.py: the bounded tool loop, its costs, and the spend ledger.

The Anthropic API is an httpx.MockTransport that answers each request with the next
scripted reply (or raises the next scripted transport error) and keeps every request body,
so a test reads exactly what was sent.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from bench import _http, agent_loop
from bench.agent_loop import (
    BUDGET_MESSAGE,
    CALIBRATION_HIGH_USD,
    CALIBRATION_KEY,
    LoopLimits,
    LoopResult,
    RequestHead,
    RequestUsage,
    SpendLedger,
    ToolOutcome,
    fit_result,
    modelled_cost_usd,
    observed_cost_usd,
    replay_journal,
    spend_cap,
)
from server.llm import traits
from server.observability import cost_accumulator
from server.observability.cost_accumulator import turn_cost_usd

MODEL = "claude-sonnet-5-5"
TOOLS = [{"name": "memory_search", "description": "d", "input_schema": {"type": "object"}}]


@pytest.fixture(autouse=True)
def _fresh_traits(monkeypatch: pytest.MonkeyPatch) -> None:
    # A starved turn teaches its model a reserve; each test has its own.
    monkeypatch.setattr(traits, "_TRAITS", {})


def _text(text: str) -> dict[str, Any]:
    return {"type": "text", "text": text}


def _use(use_id: str, name: str = "memory_search", **args: Any) -> dict[str, Any]:
    return {"type": "tool_use", "id": use_id, "name": name, "input": args}


def _reply(*blocks: dict[str, Any], stop: str = "end_turn", **usage: Any) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "content": list(blocks),
            "stop_reason": stop,
            "usage": {"input_tokens": 100, "output_tokens": 10, **usage},
        },
    )


class _Api:
    """Answers each request with the next scripted response, or raises the next scripted
    transport error, and keeps the bodies."""

    def __init__(self, *responses: httpx.Response | httpx.TransportError) -> None:
        self.queue = list(responses)
        self.bodies: list[dict[str, Any]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.bodies.append(json.loads(request.content))
        response = self.queue.pop(0)
        if isinstance(response, httpx.TransportError):
            raise response
        return response


class _Tools:
    """A dispatcher answering every call with `result-<n>`, in the order calls arrive."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def call(self, name: str, args: dict[str, Any], *, call_id: str = "") -> ToolOutcome:
        self.calls.append((name, args))
        return ToolOutcome(text=f"result-{len(self.calls)}", is_error=False, op="memory.search")


async def _run(
    api: _Api,
    dispatcher: agent_loop.Dispatcher | None = None,
    limits: LoopLimits | None = None,
    reduce_tool_type: str = "",
) -> LoopResult:
    async with httpx.AsyncClient(transport=httpx.MockTransport(api.handle)) as client:
        return await agent_loop.run_loop(
            client,
            model=MODEL,
            system="Answer the question.",
            tools=TOOLS,
            first_user=[_text("Current date: 2023/05/20\n\nWhere did I go?")],
            dispatcher=dispatcher or _Tools(),
            limits=limits or LoopLimits(),
            model_sem=asyncio.Semaphore(4),
            reduce_tool_type=reduce_tool_type,
        )


@pytest.fixture
def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retries resend at once instead of sleeping out their backoff."""

    async def no_wait(_s: float) -> None:
        return None

    monkeypatch.setattr(_http.asyncio, "sleep", no_wait)


def _starved() -> httpx.Response:
    """A reply whose thinking spent the whole 4,096-token cap."""
    return _reply(
        {"type": "thinking", "thinking": "", "signature": "s"},
        stop="max_tokens",
        output_tokens=4096,
        output_tokens_details={"thinking_tokens": 4096},
    )


def _results_of(body: dict[str, Any]) -> list[dict[str, Any]]:
    """The tool_result blocks of the request's last user turn."""
    return [b for b in body["messages"][-1]["content"] if b["type"] == "tool_result"]


async def test_answer_without_tools_ends_loop() -> None:
    api = _Api(_reply(_text("  Paris.  ")))
    result = await _run(api)
    assert result.answer == "Paris."
    assert (result.turns, result.limit_hit, result.error, result.calls) == (1, False, "", [])
    assert result.requests == [RequestUsage(100, 0, 0, 0, 10)]
    assert api.bodies[0]["tool_choice"] == {"type": "auto"}


async def test_budget_forces_tool_choice_none() -> None:
    api = _Api(_reply(_use("a"), _use("b")), _reply(_text("Paris.")))
    result = await _run(api, limits=LoopLimits(tool_calls=2))
    assert [b["tool_choice"] for b in api.bodies] == [{"type": "auto"}, {"type": "none"}]
    assert api.bodies[1]["tools"] == TOOLS  # withdrawn by tool_choice, not by removing tools
    assert result.limit_hit and result.answer == "Paris."
    assert [r.forced for r in result.requests] == [False, True]


async def test_last_turn_is_forced() -> None:
    api = _Api(_reply(_use("a")), _reply(_use("b")), _reply(_text("Paris.")))
    result = await _run(api, limits=LoopLimits(model_turns=3))
    assert [b["tool_choice"]["type"] for b in api.bodies] == ["auto", "auto", "none"]
    assert (result.turns, result.limit_hit, len(result.calls)) == (3, True, 2)


async def test_parallel_calls_past_budget_get_error_results() -> None:
    api = _Api(
        _reply(_use("a"), _use("s", "ToolSearch"), _use("b"), _use("c")),
        _reply(_text("Paris.")),
    )
    dispatcher = _Tools()
    result = await _run(api, dispatcher, LoopLimits(tool_calls=2, tool_search_calls=0))
    assert [name for name, _ in dispatcher.calls] == ["memory_search", "memory_search"]
    sent = _results_of(api.bodies[1])
    assert [r["tool_use_id"] for r in sent] == ["a", "s", "b", "c"]
    assert [r["is_error"] for r in sent] == [False, True, False, True]
    assert sent[1]["content"] == sent[3]["content"] == BUDGET_MESSAGE
    assert result.tool_search_calls == 0 and len(result.calls) == 2


async def test_turn_calls_run_concurrently_in_order() -> None:
    both_started = asyncio.Event()
    started: list[str] = []

    class Slow:
        async def call(self, name: str, args: dict[str, Any], *, call_id: str = "") -> ToolOutcome:
            started.append(args["q"])
            if len(started) == 2:
                both_started.set()
            # Run one after the other, the first call would wait here forever.
            await asyncio.wait_for(both_started.wait(), timeout=2)
            if args["q"] == "first":
                await asyncio.sleep(0.01)  # the first call finishes last
            return ToolOutcome(text=f"found {args['q']}", is_error=False, op="memory.search")

    api = _Api(_reply(_use("a", q="first"), _use("b", q="second")), _reply(_text("ok")))
    result = await _run(api, Slow())
    assert [r["content"] for r in _results_of(api.bodies[1])] == ["found first", "found second"]
    assert [c.text for c in result.calls] == ["found first", "found second"]


async def test_empty_forced_answer() -> None:
    thinking = {"type": "thinking", "thinking": "", "signature": "sig"}
    api = _Api(_reply(_use("a")), _reply(thinking))
    result = await _run(api, limits=LoopLimits(tool_calls=1))
    assert result.answer == "" and result.limit_hit and result.error == ""


async def test_thinking_blocks_passed_back_unchanged() -> None:
    reply = [{"type": "thinking", "thinking": "", "signature": "EqQBCkYIBxgC"}, _use("a")]
    api = _Api(_reply(*reply), _reply(_text("ok")))
    await _run(api)
    assert api.bodies[1]["messages"][1] == {"role": "assistant", "content": reply}


async def test_tail_breakpoint_does_not_mutate_history() -> None:
    api = _Api(_reply(_use("a")), _reply(_text("ok")))
    result = await _run(api)
    assert "cache_control" not in json.dumps(result.messages)
    for body in api.bodies:
        assert body["messages"][-1]["content"][-1]["cache_control"] == {"type": "ephemeral"}


async def test_at_most_two_cache_breakpoints() -> None:
    api = _Api(_reply(_use("a")), _reply(_use("b"), _use("c")), _reply(_text("ok")))
    await _run(api)
    for body in api.bodies:
        assert json.dumps(body).count('"cache_control"') == 2
        assert body["system"][0]["cache_control"] == {"type": "ephemeral"}


async def test_no_temperature_and_no_disabled_thinking() -> None:
    api = _Api(_reply(_use("a")), _reply(_text("ok")))
    await _run(api)
    for body in api.bodies:
        assert "temperature" not in body and "thinking" not in body


async def test_effort_sent_in_output_config() -> None:
    api = _Api(_reply(_text("ok")))
    await _run(api, limits=LoopLimits(effort="low"))
    assert api.bodies[0]["output_config"] == {"effort": "low"}


async def test_refusal_negotiation_drops_field() -> None:
    refused = httpx.Response(
        400,
        json={
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": "output_config.effort: Extra inputs are not permitted",
            },
        },
    )
    api = _Api(refused, _reply(_use("a")), _reply(_text("ok")))
    result = await _run(api)
    assert api.bodies[0]["output_config"] == {"effort": "medium"}
    assert "output_config" not in api.bodies[1] and "output_config" not in api.bodies[2]
    assert len(result.requests) == 2  # the refused request is not a paid one


async def test_starved_reply_resent_and_charged() -> None:
    api = _Api(_starved(), _reply(_text("Paris.")))
    result = await _run(api)
    assert result.answer == "Paris." and result.turns == 1
    assert [r.resent for r in result.requests] == [False, True]
    assert api.bodies[1]["max_tokens"] > api.bodies[0]["max_tokens"]
    assert api.bodies[1]["messages"] == api.bodies[0]["messages"]
    assert observed_cost_usd(MODEL, result.requests) == pytest.approx(
        turn_cost_usd(MODEL, input_tokens=200, output_tokens=4106)
    )


async def test_a_turn_cut_with_the_whole_ceiling_is_not_sent_again() -> None:
    # The cut request already carried the caller's cap plus the ceiling, all a re-send
    # would ask for, so the same request is not sent twice.
    from server.settings import settings

    traits.note_hidden(MODEL, settings.llm_hidden_reasoning_reserve_max)
    api = _Api(_starved())
    result = await _run(api)
    assert [b["max_tokens"] for b in api.bodies] == [
        LoopLimits().max_tokens + settings.llm_hidden_reasoning_reserve_max
    ]
    assert [r.resent for r in result.requests] == [False]


async def test_a_re_send_whose_refusal_names_the_cut_cap_as_the_limit_is_not_sent() -> None:
    # The re-send's 400 names an output limit equal to the cut request's cap: rebuilt
    # within it, the re-send would repeat the cut request, so the turn keeps the cut reply.
    from server.settings import settings

    ceiling = settings.llm_hidden_reasoning_reserve_max
    limit = LoopLimits().max_tokens
    refused = httpx.Response(
        400,
        json={
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": f"max_tokens: {limit + ceiling} > {limit}, which is the maximum "
                f"allowed number of output tokens for {MODEL}",
            },
        },
    )
    api = _Api(_starved(), refused, _reply(_text("Paris.")))
    result = await _run(api)
    assert [b["max_tokens"] for b in api.bodies] == [limit, limit + ceiling]
    assert [r.resent for r in result.requests] == [False]
    assert result.answer == ""


async def test_a_re_send_cut_again_with_no_count_teaches_the_floors_reserve() -> None:
    # The re-send, its thinking cut again with no count, is noted as any such reply is: the
    # reserve rises from the 20 that the first cut's 10 thinking tokens taught to the
    # floor's, and the turn keeps the cut reply.
    from server.settings import settings

    ceiling = settings.llm_hidden_reasoning_reserve_max
    limit = LoopLimits().max_tokens
    thinking = {"type": "thinking", "thinking": "", "signature": "s"}
    first = _reply(thinking, stop="max_tokens", output_tokens_details={"thinking_tokens": 10})
    api = _Api(first, _reply(thinking, stop="max_tokens"))
    result = await _run(api)
    assert [b["max_tokens"] for b in api.bodies] == [limit, limit + ceiling]
    assert [r.resent for r in result.requests] == [False, True]
    assert traits.traits(MODEL).reserve == 2 * traits.STARVED_FLOOR


async def test_every_reply_sets_thinking_reserve() -> None:
    # A reply that thinks without starving raises the next request's cap, as in Loom's client.
    thought = _reply(_use("a"), stop="tool_use", output_tokens_details={"thinking_tokens": 3000})
    api = _Api(thought, _reply(_text("ok")))
    await _run(api)
    assert api.bodies[0]["max_tokens"] == 4096
    assert api.bodies[1]["max_tokens"] == 4096 + 6000


@pytest.mark.usefixtures("_no_backoff")
async def test_starved_resend_failure_keeps_first_reply() -> None:
    overloaded = [
        httpx.Response(529, text="overloaded") for _ in range(agent_loop.REQUEST_ATTEMPTS)
    ]
    result = await _run(_Api(_starved(), *overloaded))
    assert result.error.startswith("model request failed: 529")
    assert len(result.requests) == 1 and result.requests[0].output == 4096


@pytest.mark.usefixtures("_no_backoff")
async def test_transport_error_retried() -> None:
    reset = httpx.ReadError("connection reset")
    api = _Api(reset, reset, _reply(_text("Paris.")))
    result = await _run(api)
    assert (result.answer, result.error, len(api.bodies)) == ("Paris.", "", 3)
    assert len(result.requests) == 1


@pytest.mark.usefixtures("_no_backoff")
async def test_transport_errors_past_attempts_mark_row() -> None:
    resets = [httpx.ReadTimeout("timed out") for _ in range(agent_loop.REQUEST_ATTEMPTS)]
    api = _Api(_reply(_use("a")), *resets)
    result = await _run(api)
    assert result.error == "model request failed: ReadTimeout: timed out"
    assert len(result.requests) == 1 and len(api.bodies) == 1 + agent_loop.REQUEST_ATTEMPTS


@pytest.mark.usefixtures("_no_backoff")
async def test_final_5xx_marks_row() -> None:
    overloaded = [
        httpx.Response(529, text="overloaded") for _ in range(agent_loop.REQUEST_ATTEMPTS)
    ]
    api = _Api(_reply(_use("a")), *overloaded)
    result = await _run(api)
    assert result.error.startswith("model request failed: 529")
    assert (result.answer, result.limit_hit, result.turns) == ("", False, 2)
    assert len(result.requests) == 1 and len(result.calls) == 1  # what was paid stays counted
    assert len(api.bodies) == 1 + agent_loop.REQUEST_ATTEMPTS


async def test_refused_request_raises() -> None:
    api = _Api(httpx.Response(401, json={"error": {"message": "invalid x-api-key"}}))
    with pytest.raises(httpx.HTTPStatusError):
        await _run(api)


CODE_TYPE = "code_execution_20260101"


def _from_code(use: dict[str, Any]) -> dict[str, Any]:
    """A tool_use the model's code made, as the provider marks it."""
    return {**use, "caller": {"type": CODE_TYPE, "tool_id": "srv1"}}


def _code_reply(*blocks: dict[str, Any], container: str = "cnt-1") -> httpx.Response:
    """A reply whose code called tools: it names the container the code runs in."""
    return httpx.Response(
        200,
        json={
            "content": [{"type": "server_tool_use", "id": "srv1", "name": "code_execution"}]
            + list(blocks),
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 100, "output_tokens": 10},
            "container": {"id": container},
        },
    )


class _Noted(_Tools):
    """Every call's result carries a note, as a tool search result does."""

    async def call(self, name: str, args: dict[str, Any], *, call_id: str = "") -> ToolOutcome:
        await super().call(name, args, call_id=call_id)
        return ToolOutcome(text="found", is_error=False, note="Tools loaded.")


async def test_calls_keep_their_id_caller_turn_and_arguments() -> None:
    api = _Api(_reply(_use("a", q="x"), _use("b", q="y")), _reply(_use("c")), _reply(_text("ok")))
    result = await _run(api)
    assert [(c.call_id, c.caller, c.turn) for c in result.calls] == [
        ("a", "direct", 0),
        ("b", "direct", 0),
        ("c", "direct", 1),
    ]
    assert [c.args for c in result.calls] == [{"q": "x"}, {"q": "y"}, {}]
    assert all(c.ended_ms >= c.latency_ms for c in result.calls)


async def test_each_paid_request_records_its_head() -> None:
    api = _Api(_reply(_use("a")), _starved(), _reply(_text("Paris.")))
    result = await _run(api)
    system_sha256 = hashlib.sha256(b"Answer the question.").hexdigest()
    # The re-send of a starved reply is paid, so it has its own head.
    assert result.heads == [
        RequestHead(system_sha256, ("memory_search",), "", False, 1),
        RequestHead(system_sha256, ("memory_search",), "", False, 3),
        RequestHead(system_sha256, ("memory_search",), "", False, 3),
    ]
    assert len(result.heads) == len(result.requests)
    assert all("container" not in b for b in api.bodies)
    assert all(b["tools"] == TOOLS for b in api.bodies)  # no reduce path, no code tool


async def test_reduce_path_offers_code_tool_and_sends_back_the_container() -> None:
    api = _Api(_code_reply(_from_code(_use("a"))), _reply(_text("Paris.")))
    result = await _run(api, reduce_tool_type=CODE_TYPE)
    code_tool = {"type": CODE_TYPE, "name": agent_loop.CODE_EXECUTION}
    assert [b["tools"] for b in api.bodies] == [[*TOOLS, code_tool]] * 2
    assert "container" not in api.bodies[0] and api.bodies[1]["container"] == "cnt-1"
    assert [h.container for h in result.heads] == ["", "cnt-1"]
    assert result.heads[0].offered == ("memory_search", agent_loop.CODE_EXECUTION)
    assert result.calls[0].caller == CODE_TYPE and result.answer == "Paris."


async def test_code_calls_get_tool_results_alone_and_notes_wait() -> None:
    api = _Api(_code_reply(_from_code(_use("a"))), _reply(_use("b")), _reply(_text("Paris.")))
    await _run(api, _Noted(), reduce_tool_type=CODE_TYPE)
    # The code waits on its call: its tool result goes back with nothing beside it.
    assert [b["type"] for b in api.bodies[1]["messages"][-1]["content"]] == ["tool_result"]
    # The next reply's call is the model's own: the held note follows its result, once.
    after = api.bodies[2]["messages"][-1]["content"]
    assert [b["type"] for b in after] == ["tool_result", "text"]
    assert after[1]["text"] == "Tools loaded."


async def test_code_waiting_on_calls_is_never_forced_and_ends_past_the_cap() -> None:
    replies = [_code_reply(_from_code(_use(f"u{n}"))) for n in range(4)]
    api = _Api(*replies)
    result = await _run(api, limits=LoopLimits(model_turns=2), reduce_tool_type=CODE_TYPE)
    assert [b["tool_choice"]["type"] for b in api.bodies] == ["auto"] * 4
    assert result.error == agent_loop.PENDING_AT_CAP and result.answer == ""
    assert len(result.calls) == 4 and len(result.requests) == 4


def _paused() -> httpx.Response:
    """A reply whose long code-execution turn the provider paused."""
    return httpx.Response(
        200,
        json={
            "content": [
                {"type": "server_tool_use", "id": "srv1", "name": "code_execution", "input": {}}
            ],
            "stop_reason": "pause_turn",
            "usage": {"input_tokens": 100, "output_tokens": 10},
            "container": {"id": "cnt-1"},
        },
    )


async def test_a_paused_turn_goes_back_as_it_is_and_the_next_request_resumes_it() -> None:
    api = _Api(_paused(), _reply(_text("Paris.")))
    result = await _run(api, reduce_tool_type=CODE_TYPE)
    resumed = api.bodies[1]
    # The paused reply is the last message sent: no user message follows it.
    last = resumed["messages"][-1]
    assert last["role"] == "assistant" and [b["type"] for b in last["content"]] == [
        "server_tool_use"
    ]
    assert resumed["container"] == "cnt-1" and resumed["tool_choice"] == {"type": "auto"}
    assert (result.answer, result.error, result.calls) == ("Paris.", "", [])


async def test_a_turn_still_paused_past_the_cap_ends_the_loop() -> None:
    api = _Api(*(_paused() for _ in range(4)))
    result = await _run(api, limits=LoopLimits(model_turns=2), reduce_tool_type=CODE_TYPE)
    assert [b["tool_choice"]["type"] for b in api.bodies] == ["auto"] * 4
    assert result.error == agent_loop.PAUSED_AT_CAP and result.answer == ""


def test_fit_result_trims_json_lists() -> None:
    hits = [{"key": f"k{i}", "text": "x" * 80} for i in range(200)]
    text = json.dumps({"query": "where", "results": hits}, indent=2)
    fitted, truncated = fit_result(text, 2_000)
    assert truncated and isinstance(fitted, str) and len(fitted) <= 2_000
    obj = json.loads(fitted)
    kept = len(obj["results"])
    assert obj["results"] == hits[:kept] and obj["truncated_items"] == 200 - kept
    one_more = {"query": "where", "results": hits[: kept + 1], "truncated_items": 199 - kept}
    assert len(json.dumps(one_more, separators=(",", ":"), ensure_ascii=False)) > 2_000
    nested, _ = fit_result(json.dumps({"page": {"hits": hits}, "ok": True}), 2_000)
    assert isinstance(nested, str)
    assert json.loads(nested)["page"]["hits"] == hits[: len(json.loads(nested)["page"]["hits"])]


def test_fit_result_cuts_text() -> None:
    assert fit_result("short", 12_000) == ("short", False)
    cut, truncated = fit_result("a" * 20_000, 12_000)
    assert truncated and isinstance(cut, str) and len(cut) <= 12_000
    assert cut == "a" * 11_960 + "…[cut: 8040 more characters]"
    not_an_object, _ = fit_result(json.dumps(["x" * 50] * 400), 12_000)
    assert isinstance(not_an_object, str) and not_an_object.endswith("more characters]")


def test_fit_result_keeps_tool_references() -> None:
    refs = [{"type": "tool_reference", "tool_name": f"tool_{i}"} for i in range(2_000)]
    assert fit_result(refs, 100) == (refs, False)


def _usage(
    prefix: int, out: int = 50, *, forced: bool = False, resent: bool = False
) -> RequestUsage:
    return RequestUsage(prefix, 0, 0, 0, out, resent=resent, forced=forced)


def _priced(read: int = 0, write: int = 0, plain: int = 0, out: int = 50) -> float:
    return turn_cost_usd(
        MODEL,
        input_tokens=plain,
        output_tokens=out,
        cache_read_tokens=read,
        cache_creation_5m_tokens=write,
    )


def test_modelled_cost_reads_previous_prefix() -> None:
    requests = [_usage(1_000), _usage(1_500), _usage(2_100)]
    expected = (
        _priced(write=1_000) + _priced(read=1_000, write=500) + _priced(read=1_500, write=600)
    )
    assert modelled_cost_usd(MODEL, requests, static_prefix=800) == pytest.approx(expected)


def test_modelled_cost_independent_of_cache_hits() -> None:
    cold = [RequestUsage(1_000, 0, 0, 0, 50), RequestUsage(1_500, 0, 0, 0, 50)]
    warm = [RequestUsage(0, 0, 1_000, 0, 50), RequestUsage(10, 1_490, 0, 0, 50)]
    assert observed_cost_usd(MODEL, cold) != pytest.approx(observed_cost_usd(MODEL, warm))
    assert modelled_cost_usd(MODEL, cold, static_prefix=800) == pytest.approx(
        modelled_cost_usd(MODEL, warm, static_prefix=800)
    )


def test_modelled_cost_single_request_uncached() -> None:
    only = [RequestUsage(0, 4_000, 1_000, 0, 50)]
    assert modelled_cost_usd(MODEL, only, static_prefix=800) == pytest.approx(_priced(plain=5_000))


def test_modelled_cost_short_prefix_uncached() -> None:
    # 512 tokens is this model's minimum: the first request is too short to write, so the
    # second has nothing to read and writes its whole prefix.
    requests = [_usage(300), _usage(400), _usage(1_000)]
    expected = _priced(plain=300) + _priced(plain=400) + _priced(write=1_000)
    assert modelled_cost_usd(MODEL, requests, static_prefix=200) == pytest.approx(expected)


def test_modelled_cost_forced_turn_rewrites_messages() -> None:
    requests = [_usage(1_000), _usage(1_500), _usage(2_000, forced=True)]
    expected = (
        _priced(write=1_000) + _priced(read=1_000, write=500) + _priced(read=800, write=1_200)
    )
    assert modelled_cost_usd(MODEL, requests, static_prefix=800) == pytest.approx(expected)
    # The re-send of a starved forced turn reads the prefix the forced request wrote.
    resent = [*requests, _usage(2_000, forced=True, resent=True)]
    assert modelled_cost_usd(MODEL, resent, static_prefix=800) == pytest.approx(
        expected + _priced(read=2_000)
    )


def test_min_cache_prefix_covers_priced_claude_models() -> None:
    priced = {m for m in cost_accumulator.PRICE_PER_1K_TOKENS if m.startswith("claude")}
    assert {agent_loop.model_family(m) for m in priced} <= agent_loop.MIN_CACHE_PREFIX.keys()


def test_observed_cost_matches_turn_cost_usd() -> None:
    requests = [RequestUsage(100, 2_000, 300, 400, 70), RequestUsage(5, 2_700, 0, 0, 30)]
    expected = turn_cost_usd(
        MODEL,
        input_tokens=100,
        output_tokens=70,
        cache_read_tokens=2_000,
        cache_creation_5m_tokens=300,
        cache_creation_1h_tokens=400,
    ) + turn_cost_usd(MODEL, input_tokens=5, output_tokens=30, cache_read_tokens=2_700)
    assert observed_cost_usd(MODEL, requests) == pytest.approx(expected)


def test_ledger_refuses_past_cap() -> None:
    ledger = SpendLedger(10.0)
    assert ledger.reserve("a", 6.0)
    assert not ledger.reserve("b", 5.0)
    assert ledger.reserve("c", 4.0)
    assert ledger.reserved == {"a": 6.0, "c": 4.0} and ledger.left == 0.0


def test_ledger_settle_releases_reservation() -> None:
    ledger = SpendLedger(10.0)
    assert ledger.reserve("a", 8.0)
    ledger.settle("a", 3.0)
    assert ledger.summary() == {
        "cap_usd": 10.0,
        "spent_usd": 3.0,
        "reserved_usd": 0.0,
        "left_usd": 7.0,
    }
    assert ledger.reserve("b", 7.0)


def test_spent_before_seeds_ledger() -> None:
    cap = spend_cap(600.0, 3_500.0, [("out/beam-500k/record.json", 2_014.0)])
    assert (cap.usd, cap.source, cap.seeded_usd) == (3_500.0, "max_spend_usd", 2_014.0)
    ledger = SpendLedger(cap.usd, cap.seeded_usd)
    assert ledger.spent == 2_014.0
    assert ledger.reserve("item-1", 1_486.0)
    assert not ledger.reserve("item-2", 0.01)


def test_spent_before_without_cap_keeps_plan_high() -> None:
    cap = spend_cap(600.0, None, [("out/beam-500k/record.json", 2_000.0)])
    assert (cap.usd, cap.source) == (2_600.0, "plan_high_plus_seeded")
    assert cap.line == (
        "spend cap: $2,600 (plan high estimate $600 + $2,000 already spent by "
        "out/beam-500k/record.json; --max-spend-usd sets one cap for the stage)"
    )
    ledger = SpendLedger(cap.usd, cap.seeded_usd)
    assert ledger.reserve("conv-1", 17.5, "beam-3f9c0a1b2c")


def test_spend_cap_lines() -> None:
    assert spend_cap(3_380.0, 1_500.0, []).line == (
        "spend cap: $1,500 (--max-spend-usd; plan high estimate $3,380)"
    )
    assert spend_cap(600.0, 3_500.0, [("r.json", 2_014.0)]).line == (
        "spend cap: $3,500 (--max-spend-usd, one cap for the stage; $2,014 already spent by "
        "r.json; plan high estimate $600)"
    )
    assert spend_cap(3_380.0, None, []).line == (
        "spend cap: $3,380 (plan high estimate; --max-spend-usd lowers it)"
    )
    assert spend_cap(600.0, None, [("r.json", 2_014.0)]).line == (
        "spend cap: $2,614 (plan high estimate $600 + $2,014 already spent by r.json; "
        "--max-spend-usd sets one cap for the stage)"
    )


def test_calibration_reserved_first(tmp_path: Path) -> None:
    # --max-spend-usd 1 refuses the calibration, the first reservation of a run.
    cap = spend_cap(3_380.0, 1.0, [])
    with (tmp_path / "spend.jsonl").open("a", encoding="utf-8") as journal:
        ledger = SpendLedger(cap.usd, cap.seeded_usd, journal)
        assert not ledger.reserve(CALIBRATION_KEY, CALIBRATION_HIGH_USD)
    assert (tmp_path / "spend.jsonl").read_text() == ""
    assert cap.withheld_line(CALIBRATION_KEY, CALIBRATION_HIGH_USD, ledger.left) == (
        "withheld: spend_cap (judge_calibration): $2.00 needed, $1.00 left of $1.00"
    )
    seeded = spend_cap(600.0, 2_014.5, [("r.json", 2_014.0)])
    assert seeded.withheld_line(CALIBRATION_KEY, 2.0, 0.5) == (
        "withheld: spend_cap (judge_calibration): $2.00 needed, $0.50 left of $2,014.50; "
        "$2,014.00 already spent by r.json"
    )


def test_ledger_journals_reserve_before_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    synced: list[int] = []
    monkeypatch.setattr(agent_loop.os, "fsync", synced.append)
    path = tmp_path / "spend.jsonl"
    with path.open("a", encoding="utf-8") as journal:
        ledger = SpendLedger(5.0, 0.0, journal)
        assert ledger.reserve("q1", 3.0, "lme-3f9c0a1b2c")
        # Read through another handle, as a resume after a kill would.
        assert json.loads(path.read_text()) == {
            "key": "q1",
            "namespace": "lme-3f9c0a1b2c",
            "op": "reserve",
            "usd": 3.0,
        }
        assert synced == [journal.fileno()]
        assert not ledger.reserve("q2", 3.0, "lme-0000000000")
        assert len(path.read_text().splitlines()) == 1 and len(synced) == 1


def test_replay_counts_open_reservations(tmp_path: Path) -> None:
    path = tmp_path / "spend.jsonl"
    with path.open("a", encoding="utf-8") as journal:
        ledger = SpendLedger(100.0, 0.0, journal)
        ledger.reserve("A", 7.0, "lme-a")
        ledger.reserve("B", 5.0, "lme-b")
        ledger.settle("A", 6.5)
        ledger.reserve(CALIBRATION_KEY, 2.0)
        ledger.settle(CALIBRATION_KEY, 2.0, interrupted=True)
    replay = replay_journal(path)
    assert replay.settled_usd == pytest.approx(8.5)
    assert replay.interrupted_usd == pytest.approx(2.0)
    assert replay.open == {"B": (5.0, "lme-b")}
    assert replay.namespaces == ["lme-a", "lme-b"]


def test_replay_drops_unterminated_last_line(tmp_path: Path) -> None:
    lines = [
        {"op": "reserve", "key": "A", "usd": 7.0, "namespace": "lme-a"},
        {"op": "reserve", "key": "B", "usd": 5.0, "namespace": "lme-b"},
    ]
    text = "".join(json.dumps(line) + "\n" for line in lines)
    path = tmp_path / "spend.jsonl"
    path.write_text(text + '{"op": "settle", "key": "B", "us', encoding="utf-8")
    replay = replay_journal(path)
    assert replay.open == {"A": (7.0, "lme-a"), "B": (5.0, "lme-b")}
    assert replay.settled_usd == 0.0
    assert path.read_text(encoding="utf-8") == text  # the cut line is gone from the file
    # The resume settles B at its reserved figure on a line of its own; a second resume
    # replays that line.
    with path.open("a", encoding="utf-8") as journal:
        SpendLedger(100.0, 0.0, journal).settle("B", 5.0, interrupted=True)
    again = replay_journal(path)
    assert again.settled_usd == again.interrupted_usd == 5.0
    assert again.open == {"A": (7.0, "lme-a")}
    path.write_text(text + '{"op": "reserve", "key": "C"', encoding="utf-8")
    assert "C" not in replay_journal(path).open
