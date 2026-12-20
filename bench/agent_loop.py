"""One bounded tool-use loop on the Anthropic Messages API, what it costs, and the spend cap.

A bench agent answers one question with tools. `run_loop` sends the conversation, runs
the tool calls of a turn together through a `Dispatcher`, and ends at a text answer or at
a limit (`LoopLimits`): past the tool budget, and on the last turn, the request carries
`tool_choice: none`, so the model has to answer from what it found. The request is shaped
the way Loom's own Anthropic client shapes it (`server/llm/anthropic.py`,
`server/llm/traits.py`): no `temperature`, the model's default thinking, the effort in
`output_config`, a field the model refuses learned from its 400 and left out, and a reply
whose thinking spent the whole output cap sent again with room.

Two prompt-cache breakpoints ride on every request: the system block (which caches the
tools and the system prompt) and the last block of the newest turn, added to a copy of
the history so the stored messages never change.

With a reduce path the request also offers the provider's code-execution tool, and the
model may call the other tools from the code it runs: those programmatic calls are
answered with tool results alone, in the container the reply named.

Costs come from the usage each reply reports:

* observed: priced from the cache reads and writes the API reported;
* modelled: priced by a fixed caching rule (`modelled_cost_usd`) that request timing and
  concurrency cannot move, so two arms compare on the same terms.

`SpendLedger` keeps a run under its cap: paid work reserves its high estimate before it
starts and settles its actual cost when it ends. With a journal, each line is on disk
before `reserve` or `settle` returns, so a resumed run can count the work a kill cut short
(`replay_journal`).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, fields, replace
from pathlib import Path
from typing import Any, Literal, Protocol, TextIO

import httpx

from server.llm import anthropic as _anthropic
from server.llm import traits
from server.observability.cost_accumulator import turn_cost_usd

try:
    from bench._http import apost, backoff_5xx_s
    from bench.judges import ANTHROPIC_URL
except ModuleNotFoundError:  # `python bench/<runner>.py` puts bench/ on sys.path
    from _http import apost, backoff_5xx_s  # type: ignore[no-redef]
    from judges import ANTHROPIC_URL  # type: ignore[no-redef]

# The tool_result a call past its budget gets: the API needs a result for every tool_use.
BUDGET_MESSAGE = "Tool budget used up. Answer now from what you have found."
# The client-side tool search of the shipped arms, budgeted apart from the Loom calls.
TOOL_SEARCH = "ToolSearch"
# The name the code-execution tool of a reduce path goes by; its type comes from the caller.
CODE_EXECUTION = "code_execution"
# Why a loop ended whose code kept calling tools, or whose turn the provider kept
# pausing, past the turn cap: a broken run.
PENDING_AT_CAP = "programmatic calls still pending at the turn cap"
PAUSED_AT_CAP = "the provider still paused the turn at the turn cap"

# How one model request is retried: 5xx and 529 up to 6 sends and 429 up to 12 waits
# (bench._http), a transport error up to 6 sends (`_post`); a turn with long thinking can
# take minutes.
REQUEST_ATTEMPTS = 6
REQUEST_WAITS_429 = 12
REQUEST_TIMEOUT_S = 300.0

# Lists a JSON tool result may be trimmed in when they sit one level down.
_NESTED_LIST_KEYS = ("results", "hits", "messages", "turns", "items")
# Room kept for the "…[cut: n more characters]" marker of a plain-text cut.
_CUT_MARKER_ROOM = 40

# The minimum prompt length (tokens) the API caches, by model, from Anthropic's
# prompt-caching documentation. A shorter prefix is never cached, whatever its
# cache_control says. A model missing here raises KeyError in `modelled_cost_usd`, so every
# priced Claude model has an entry (test_min_cache_prefix_covers_priced_claude_models).
MIN_CACHE_PREFIX: dict[str, int] = {
    "claude-fable-5": 512,
    "claude-fable-5-1": 512,
    "claude-fable-5-2": 512,
    "claude-mythos-5-1": 512,
    "claude-mythos-5-2": 512,
    "claude-opus-5": 512,
    "claude-opus-5-5": 512,
    "claude-sonnet-5-5": 512,
    "claude-haiku-5-5": 512,
    "claude-opus-4-8": 1024,
    "claude-sonnet-5": 1024,
    "claude-sonnet-4-6": 1024,
    "claude-opus-4-7": 2048,
    "claude-opus-4-6": 4096,
    "claude-haiku-4-5": 4096,
}

# What a judge calibration reserves before it starts, and its ledger key.
CALIBRATION_KEY = "judge_calibration"
CALIBRATION_HIGH_USD = 2.0


@dataclass(frozen=True)
class LoopLimits:
    tool_calls: int = 10  # every call but a tool search
    tool_search_calls: int = 3  # shipped arms: ToolSearch, counted apart from Loom calls
    model_turns: int = 12  # the last request is the forced answer
    result_chars: int = 12_000  # a tool result's cap, about 4,000 tokens
    max_tokens: int = 4096  # per request, before traits.output_cap adds the thinking reserve
    effort: str = "medium"

    def budgets(self) -> dict[str, int]:
        """Every limit but `effort`: the loop's budgets as a plan holds them, with the
        effort held beside them."""
        return {f.name: getattr(self, f.name) for f in fields(self) if f.name != "effort"}


@dataclass(frozen=True)
class RequestUsage:
    input: int  # uncached input (usage.input_tokens)
    cache_read: int
    cache_write_5m: int
    cache_write_1h: int
    output: int
    resent: bool = False  # a re-send of the same turn after its thinking spent the cap
    forced: bool = False  # sent with tool_choice none: the model had to answer

    @property
    def total_input(self) -> int:
        return self.input + self.cache_read + self.cache_write_5m + self.cache_write_1h


@dataclass
class ToolOutcome:
    text: str | list[dict[str, Any]]  # tool_result content (a list only for tool_reference blocks)
    is_error: bool
    op: str = ""  # registry op the call reached ("" for ToolSearch and refusals)
    # conversation.search: ref -> match, read from the full HTTP body before the lean
    # rendering drops it; empty over MCP.
    matches: dict[str, str] = field(default_factory=dict)
    # What the dispatcher saw that the text does not carry: an error's status and excerpt,
    # the ingest load when the call was sent. Copied to ToolCall.trace for the row.
    trace: dict[str, Any] = field(default_factory=dict)
    # Tool search only: the tool definitions the call loaded, offered from the next
    # request on, and a text the client adds after that turn's tool results.
    loads: list[dict[str, Any]] = field(default_factory=list)
    note: str = ""


@dataclass
class ToolCall:
    tool: str
    op: str
    args_sha256: str  # sha256 of the arguments as compact JSON with sorted keys
    result_chars: int  # characters of the result the model read
    truncated: bool
    latency_ms: int
    is_error: bool
    text: str  # kept in memory for treatment proofs; rows store refs and keys, not the text
    matches: dict[str, str] = field(default_factory=dict)
    trace: dict[str, Any] = field(default_factory=dict)
    call_id: str = ""  # the tool_use id
    caller: str = "direct"  # the tool_use's caller type: a code-execution type when code called it
    turn: int = 0  # the loop turn (0-based) whose reply asked for the call: one parallel batch
    ended_ms: int = 0  # ms from the loop's start to the call's result
    args: dict[str, Any] = field(default_factory=dict)  # in memory only, as `text`


@dataclass(frozen=True, slots=True)
class RequestHead:
    """What one paid request sent besides its messages: what a treatment proof reads."""

    system_sha256: str
    offered: tuple[str, ...]  # tool names sent, in order (the code-execution tool included)
    container: str  # the code-execution container sent, "" for none
    forced: bool
    messages: int  # how many of the loop's messages the request carried


@dataclass
class LoopResult:
    answer: str
    requests: list[RequestUsage]  # every paid request, re-sends included
    calls: list[ToolCall]  # every call that ran, in the order the model asked
    turns: int
    limit_hit: bool  # the last request was forced: the budget or the turn cap ran out
    tool_search_calls: int
    messages: list[dict[str, Any]]  # the whole conversation, for transcripts only
    # Why the loop stopped without an answer: a model request that failed after its
    # retries (429, 5xx, transport), or code that kept calling tools, or a turn the
    # provider kept pausing, past the turn cap. The row is an error, not a wrong answer.
    error: str = ""
    heads: list[RequestHead] = field(default_factory=list)  # one per paid request


class Dispatcher(Protocol):
    async def call(self, name: str, args: dict[str, Any], *, call_id: str = "") -> ToolOutcome:
        """Never raises: a refused or failed call, HTTP or transport, returns
        ToolOutcome(is_error=True) with a non-empty text. `call_id` is the model's
        tool_use id; a Loom dispatcher may declare it as the call's tool_call_id."""
        ...


async def run_loop(
    client: httpx.AsyncClient,  # built with the x-api-key and anthropic-version headers
    *,
    model: str,
    system: str,
    tools: Sequence[dict[str, Any]],  # built once per arm; grows only by tool search loads
    first_user: list[dict[str, Any]],  # content blocks of the first user turn
    dispatcher: Dispatcher,
    limits: LoopLimits,
    model_sem: asyncio.Semaphore,  # bounds the model requests in flight across loops
    after_first: Sequence[dict[str, Any]] = (),  # messages sent after the first user turn
    reduce_tool_type: str = "",  # the provider's code-execution tool type; "" offers none
) -> LoopResult:
    """Ask, run the tools the model calls, and ask again until it answers in text.

    A tool search result's loaded definitions join the offered tools from the next
    request on, and its note follows that turn's tool results, as Claude Code sends them.

    With `reduce_tool_type` every request also offers the code-execution tool and sends
    back the container the last reply named. A reply whose calls the model's code made
    is answered with tool results alone, as the provider requires: the tool search notes
    wait for the next reply with no such call, and no request is forced while code waits
    on its calls. Code still waiting after `model_turns + 2` requests ends the loop with
    `PENDING_AT_CAP`. A reply the provider paused (`pause_turn`: a long code-execution
    turn) goes back as it is, with no user message after it, and the next request
    resumes the turn; one still paused after `model_turns + 2` requests ends the loop
    with `PAUSED_AT_CAP`.

    A model request that still fails after its retries (429, 5xx, a transport error)
    ends the loop with `error` set and every request paid so far; any other HTTP error
    (a request the API refuses, a bad key) raises, since every loop would fail alike."""
    messages: list[dict[str, Any]] = [{"role": "user", "content": first_user}, *after_first]
    requests: list[RequestUsage] = []
    heads: list[RequestHead] = []
    calls: list[ToolCall] = []
    calls_left, searches_left = limits.tool_calls, limits.tool_search_calls
    answer, limit_hit, error = "", False, ""
    code_tool = [{"type": reduce_tool_type, "name": CODE_EXECUTION}] if reduce_tool_type else []
    sent_tools = [*tools, *code_tool]
    system_sha256 = hashlib.sha256(system.encode()).hexdigest()
    container = ""
    held_notes: dict[str, None] = {}
    pending = False  # the last reply's calls came from code that waits on their results
    paused = False  # the provider paused the last reply's turn
    started = time.perf_counter()
    turn = 0
    while True:
        turn += 1
        if (pending or paused) and turn > limits.model_turns + 2:
            error = PAUSED_AT_CAP if paused else PENDING_AT_CAP
            break
        forced = not (pending or paused) and (calls_left == 0 or turn >= limits.model_turns)
        try:
            data = await _send(
                client,
                model,
                _Request(system, system_sha256, sent_tools, messages, forced, container),
                limits,
                model_sem,
                requests,
                heads,
            )
        except httpx.TransportError as e:
            error = f"model request failed: {type(e).__name__}: {e}"
            break
        except httpx.HTTPStatusError as e:
            if not _retried_out(e):
                raise
            error = f"model request failed: {e}"
            break
        container = str((data.get("container") or {}).get("id") or container)
        content = data.get("content") or []
        messages.append({"role": "assistant", "content": content})  # thinking blocks unchanged
        paused = data.get("stop_reason") == "pause_turn"
        if paused:
            continue
        uses = [b for b in content if b.get("type") == "tool_use"]
        if forced or not uses:
            answer, limit_hit = _text_of(content), forced
            break
        # Each call's budget is decided in block order; the granted calls then run together.
        granted = []
        for use in uses:
            if use["name"] == TOOL_SEARCH:
                ok = searches_left > 0
                if ok:
                    searches_left -= 1
            else:
                ok = calls_left > 0
                if ok:
                    calls_left -= 1
            granted.append(ok)
        tool_results, outcomes = await _run_calls(
            dispatcher, uses, granted, limits.result_chars, calls, turn=turn - 1, started=started
        )
        offered = {t["name"] for t in tools}
        loaded = [t for o in outcomes for t in o.loads if t["name"] not in offered]
        if loaded:  # a new list: the unchanged one is reused as is on every request
            tools = [*tools, *{t["name"]: t for t in loaded}.values()]
            sent_tools = [*tools, *code_tool]
        held_notes.update(dict.fromkeys(o.note for o in outcomes if o.note))
        pending = any(_caller(use) != "direct" for use in uses)
        if not pending:
            tool_results += [{"type": "text", "text": note} for note in held_notes]
            held_notes.clear()
        messages.append({"role": "user", "content": tool_results})
    return LoopResult(
        answer=answer,
        requests=requests,
        calls=calls,
        turns=turn,
        limit_hit=limit_hit,
        tool_search_calls=limits.tool_search_calls - searches_left,
        messages=messages,
        error=error,
        heads=heads,
    )


def _caller(use: dict[str, Any]) -> str:
    """Who asked for a call: `direct` for the model, else the code-execution tool type
    whose code made it."""
    return str((use.get("caller") or {}).get("type") or "direct")


async def _run_calls(
    dispatcher: Dispatcher,
    uses: list[dict[str, Any]],
    granted: list[bool],
    result_chars: int,
    calls: list[ToolCall],
    *,
    turn: int,
    started: float,
) -> tuple[list[dict[str, Any]], list[ToolOutcome]]:
    """One tool_result per tool_use, in block order, and the outcomes of the granted
    calls: those run together and are appended to `calls`; a call past its budget gets
    BUDGET_MESSAGE as an error."""
    ran = [use for use, ok in zip(uses, granted, strict=True) if ok]
    timed = await asyncio.gather(*(_timed(dispatcher, use, started) for use in ran))
    outcomes = iter(timed)
    results = []
    for use, ok in zip(uses, granted, strict=True):
        if not ok:
            results.append(_tool_result(use["id"], BUDGET_MESSAGE, is_error=True))
            continue
        outcome, latency_ms, ended_ms = next(outcomes)
        content, truncated = fit_result(outcome.text, result_chars)
        text = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)
        args = use.get("input") or {}
        calls.append(
            ToolCall(
                tool=use["name"],
                op=outcome.op,
                args_sha256=_args_sha256(args),
                result_chars=len(text),
                truncated=truncated,
                latency_ms=latency_ms,
                is_error=outcome.is_error,
                text=text,
                matches=outcome.matches,
                trace=outcome.trace,
                call_id=use["id"],
                caller=_caller(use),
                turn=turn,
                ended_ms=ended_ms,
                args=args,
            )
        )
        results.append(_tool_result(use["id"], content, is_error=outcome.is_error))
    return results, [outcome for outcome, _, _ in timed]


async def _timed(
    dispatcher: Dispatcher, use: dict[str, Any], started: float
) -> tuple[ToolOutcome, int, int]:
    """The call's outcome, its latency and when it ended after `started`, in ms."""
    start = time.perf_counter()
    outcome = await dispatcher.call(use["name"], use.get("input") or {}, call_id=use["id"])
    end = time.perf_counter()
    return outcome, round((end - start) * 1000), round((end - started) * 1000)


def _tool_result(
    tool_use_id: str, content: str | list[dict[str, Any]], *, is_error: bool
) -> dict[str, Any]:
    return {
        "type": "tool_result",
        "tool_use_id": tool_use_id,
        "content": content,
        "is_error": is_error,
    }


def _args_sha256(args: dict[str, Any]) -> str:
    canonical = json.dumps(args, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _text_of(content: list[dict[str, Any]]) -> str:
    return "".join(str(b.get("text") or "") for b in content if b.get("type") == "text").strip()


def _retried_out(e: httpx.HTTPStatusError) -> bool:
    """A status bench._http retries: raised only once its retries ran out."""
    status = e.response.status_code
    return status == 429 or status >= 500


@dataclass(frozen=True)
class _Request:
    """One turn's request: what `_payload` builds from and what its head records."""

    system: str
    system_sha256: str
    tools: Sequence[dict[str, Any]]
    messages: list[dict[str, Any]]
    forced: bool
    container: str


class _NoRoom(Exception):
    """A starved turn's re-send would carry no more room than the cut request did."""


async def _send(
    client: httpx.AsyncClient,
    model: str,
    request: _Request,
    limits: LoopLimits,
    model_sem: asyncio.Semaphore,
    requests: list[RequestUsage],
    heads: list[RequestHead],
) -> dict[str, Any]:
    """One model turn's reply. Each reply's usage goes into `requests` and its request's
    head into `heads` as it arrives, so a re-send that fails still leaves the paid first
    reply counted. A turn whose thinking spent its cap is re-sent within the negotiation
    and sized again after each refusal, so a refusal that leaves no more room than the
    cut request had keeps the cut reply."""

    def build() -> dict[str, Any]:
        return _payload(model, request, limits)

    payload, data = await _post_negotiated(client, model, build, model_sem)
    requests.append(_usage(data, request.forced))
    heads.append(_head(payload, request))
    # Every reply sets the reserve, as Loom's client does.
    spent = _anthropic._thinking_tokens(data)
    if not _anthropic._thinking_starved(data):
        traits.note_hidden(model, spent)
        return data
    # The reply spent its whole cap on thinking: send the same turn again with room,
    # unless its cap already had all the room a re-send adds. Its thinking blocks are
    # the reasoning it showed.
    sent_cap = int(payload["max_tokens"])
    traits.note_starved(model, spent, reasoned=True)

    def build_with_room() -> dict[str, Any]:
        # Sized on each build: a refusal that names the output limit lowers the room, and
        # once it is no more than the cut request had, the turn keeps the cut reply.
        room = traits.starved_cap(model, limits.max_tokens, sent_cap)
        if room is None:
            raise _NoRoom
        return {**build(), "max_tokens": room}

    try:
        payload, data = await _post_negotiated(client, model, build_with_room, model_sem)
    except _NoRoom:
        return data
    requests.append(replace(_usage(data, request.forced), resent=True))
    heads.append(_head(payload, request))
    traits.note_hidden(model, _anthropic._thinking_tokens(data))
    return data


def _head(payload: dict[str, Any], request: _Request) -> RequestHead:
    return RequestHead(
        system_sha256=request.system_sha256,
        offered=tuple(str(t["name"]) for t in payload["tools"]),
        container=str(payload.get("container") or ""),
        forced=request.forced,
        messages=len(request.messages),
    )


async def _post_negotiated(
    client: httpx.AsyncClient,
    model: str,
    build: Callable[[], dict[str, Any]],
    model_sem: asyncio.Semaphore,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """(the payload sent, the reply). A 400 that teaches the model's traits something (a
    field it refuses, its output limit) rebuilds the payload and sends it again, at most
    traits.MAX_NEGOTIATION times; any other error raises."""
    payload = build()
    for _ in range(traits.MAX_NEGOTIATION):
        try:
            return payload, await _post(client, payload, model_sem)
        except httpx.HTTPStatusError as e:
            if _anthropic._refusal(model, e.response, payload) is None:
                raise
        payload = build()
    return payload, await _post(client, payload, model_sem)


async def _post(
    client: httpx.AsyncClient, payload: dict[str, Any], model_sem: asyncio.Semaphore
) -> dict[str, Any]:
    """The reply to one request. bench._http retries 429 and 5xx and leaves a transport
    error (a reset, a timeout) to its caller; here one is retried until REQUEST_ATTEMPTS
    sends have failed, with the 5xx backoff between them and no model slot held while
    waiting, so one dropped connection does not end a paid loop."""
    failed = 0
    while True:
        try:
            async with model_sem:
                r = await apost(
                    client,
                    ANTHROPIC_URL,
                    payload,
                    attempts=REQUEST_ATTEMPTS,
                    waits_429=REQUEST_WAITS_429,
                    timeout_s=REQUEST_TIMEOUT_S,
                )
            break
        except httpx.TransportError:
            failed += 1
            if failed == REQUEST_ATTEMPTS:
                raise
        await asyncio.sleep(backoff_5xx_s(failed - 1))
    data: dict[str, Any] = r.json()
    return data


def _usage(data: dict[str, Any], forced: bool) -> RequestUsage:
    u = data.get("usage") or {}
    write = int(u.get("cache_creation_input_tokens") or 0)
    one_hour, five_minutes = _anthropic._split_cache_writes(u, write, asked_one_hour=False)
    return RequestUsage(
        input=int(u.get("input_tokens") or 0),
        cache_read=int(u.get("cache_read_input_tokens") or 0),
        cache_write_5m=five_minutes,
        cache_write_1h=one_hour,
        output=int(u.get("output_tokens") or 0),
        forced=forced,
    )


def _payload(model: str, request: _Request, limits: LoopLimits) -> dict[str, Any]:
    """The request body, minus what the model is known to refuse. It sends no `temperature`
    (current models refuse one that is not their default) and no `thinking` (they refuse
    disabled thinking; their default is adaptive). The effort is set here rather than from
    the server's settings, so a server env cannot change the instrument."""
    t = traits.traits(model)
    payload: dict[str, Any] = {
        "model": model,
        "max_tokens": traits.output_cap(model, limits.max_tokens),
        "system": [
            {"type": "text", "text": request.system, "cache_control": {"type": "ephemeral"}}
        ],
        "tools": request.tools,  # the same list object on every request
        "tool_choice": {"type": "none"} if request.forced else {"type": "auto"},
        "messages": _with_tail_breakpoint(request.messages),
    }
    if request.container:
        payload["container"] = request.container
    if "output_config.effort" not in t.refused and "output_config" not in t.refused:
        payload["output_config"] = {"effort": limits.effort}
    return payload


def _with_tail_breakpoint(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A new list whose last message's last block carries cache_control. The stored history
    is never changed, so a request carries two breakpoints at most (system and tail): the
    render order is tools, system, messages, so the system breakpoint caches the tools
    too, and the tail lets each request read the prefix the one before it wrote."""
    last = messages[-1]
    blocks = last["content"]
    if isinstance(blocks, str):
        blocks = [{"type": "text", "text": blocks}]
    tail = [*blocks[:-1], {**blocks[-1], "cache_control": {"type": "ephemeral"}}]
    return [*messages[:-1], {**last, "content": tail}]


def fit_result(
    text: str | list[dict[str, Any]], cap: int
) -> tuple[str | list[dict[str, Any]], bool]:
    """(the tool result the model reads, whether it was cut). Tool references (a list)
    and text within `cap` characters pass unchanged. A JSON object keeps the leading items
    of its largest list that fit, with a `truncated_items` count; any other text is cut
    at `cap - 40` characters with a marker saying how much was cut."""
    if isinstance(text, list) or len(text) <= cap:
        return text, False
    trimmed = _trim_json_list(text, cap)
    if trimmed is not None:
        return trimmed, True
    keep = cap - _CUT_MARKER_ROOM
    return f"{text[:keep]}…[cut: {len(text) - keep} more characters]", True


def _trim_json_list(text: str, cap: int) -> str | None:
    """`text` as compact JSON whose largest list keeps as many leading items as fit in
    `cap` characters, plus `"truncated_items": n`; None when `text` is not a JSON object
    holding a list, or does not fit even with that list emptied."""
    try:
        obj = json.loads(text)
    except ValueError:
        return None
    if not isinstance(obj, dict):
        return None
    found = _largest_list(obj)
    if found is None:
        return None
    owner, key = found
    items = owner[key]

    def render(keep: int) -> str:
        owner[key] = items[:keep]
        trimmed = {**obj, "truncated_items": len(items) - keep}
        return json.dumps(trimmed, separators=(",", ":"), ensure_ascii=False)

    # Binary search for the most items that fit: each try re-renders the whole object.
    low, high = 0, len(items)
    if len(render(low)) > cap:
        return None
    while low < high:
        mid = (low + high + 1) // 2
        if len(render(mid)) <= cap:
            low = mid
        else:
            high = mid - 1
    return render(low)


def _largest_list(obj: dict[str, Any]) -> tuple[dict[str, Any], str] | None:
    """(the dict holding it, its key) for the longest list by JSON size: any list at the
    top level, or one under a list key of a top-level object (`{"page": {"hits": [...]}}`)."""
    found = [(obj, k) for k, v in obj.items() if isinstance(v, list)]
    for v in obj.values():
        if isinstance(v, dict):
            found += [(v, k) for k in _NESTED_LIST_KEYS if isinstance(v.get(k), list)]
    if not found:
        return None
    return max(found, key=lambda pair: len(json.dumps(pair[0][pair[1]], ensure_ascii=False)))


def model_family(model: str) -> str:
    """The model id without a date suffix: `claude-haiku-4-5-20251001` is `claude-haiku-4-5`."""
    head, _, tail = model.rpartition("-")
    return head if len(tail) == 8 and tail.isdigit() else model


def observed_cost_usd(model: str, requests: Sequence[RequestUsage]) -> float:
    """USD of the requests as the API reported them, cache hits and writes included."""
    return sum(
        turn_cost_usd(
            model,
            input_tokens=r.input,
            output_tokens=r.output,
            cache_read_tokens=r.cache_read,
            cache_creation_5m_tokens=r.cache_write_5m,
            cache_creation_1h_tokens=r.cache_write_1h,
        )
        for r in requests
    )


def modelled_cost_usd(model: str, requests: Sequence[RequestUsage], *, static_prefix: int) -> float:
    """USD of the requests under a fixed caching rule that timing and concurrency cannot
    change: each request reads the prefix the request before it wrote and writes the rest
    at the 5-minute rate. A single request is priced uncached (caching never pays for one);
    a prefix shorter than the model's minimum is neither written nor read; and a forced
    request reads only `static_prefix` (the tools and system prompt), because the changed
    tool_choice invalidates the cached messages. Its re-send reads what it wrote."""
    if len(requests) == 1:
        only = requests[0]
        return turn_cost_usd(model, input_tokens=only.total_input, output_tokens=only.output)
    floor = MIN_CACHE_PREFIX[model_family(model)]
    static = static_prefix if static_prefix >= floor else 0
    total = 0.0
    written = 0  # the prefix the previous request left in the cache
    for r in requests:
        prefix = r.total_input
        if prefix < floor:
            read, write, plain = 0, 0, prefix
        else:
            cached = static if r.forced and not r.resent else written
            read = min(cached, prefix)
            write, plain = prefix - read, 0
        total += turn_cost_usd(
            model,
            input_tokens=plain,
            output_tokens=r.output,
            cache_read_tokens=read,
            cache_creation_5m_tokens=write,
        )
        written = prefix if prefix >= floor else 0
    return total


def extraction_cost_usd(model: str, tokens_in: int, tokens_out: int, cached_in: int) -> float:
    """USD of extraction calls whose usage reports no cache writes: every uncached input
    token is priced as a 5-minute write, an upper bound."""
    return turn_cost_usd(
        model,
        input_tokens=0,
        output_tokens=tokens_out,
        cache_read_tokens=cached_in,
        cache_creation_5m_tokens=max(0, tokens_in - cached_in),
    )


class SpendLedger:
    """The run's spend against its cap. `reserve` before paid work starts, `settle` with
    its actual cost when it ends. Nothing awaits between a check and its write, so the
    tasks of one event loop need no lock."""

    def __init__(
        self, cap_usd: float, spent_usd: float = 0.0, journal: TextIO | None = None
    ) -> None:
        self.cap = cap_usd
        self.spent = spent_usd
        self.reserved: dict[str, float] = {}
        self.journal = journal  # OUT/spend.jsonl opened for appending; None keeps no journal

    @property
    def left(self) -> float:
        return self.cap - self.spent - sum(self.reserved.values())

    def reserve(self, key: str, usd: float, namespace: str = "") -> bool:
        """False, writing nothing, when `usd` would pass the cap. A granted reservation's
        journal line is on disk before this returns, so the caller starts its work only
        after a resume could see it."""
        if usd > self.left:
            return False
        self.reserved[key] = usd
        self._write({"op": "reserve", "key": key, "usd": usd, "namespace": namespace})
        return True

    def settle(self, key: str, usd: float, interrupted: bool = False) -> None:
        """Count `usd` as spent and release `key`'s reservation. `interrupted` marks a
        reservation a resume settles at its reserved figure because nothing settled it."""
        self.reserved.pop(key, None)
        self.spent += usd
        line: dict[str, Any] = {"op": "settle", "key": key, "usd": usd}
        if interrupted:
            line["interrupted"] = True
        self._write(line)

    def summary(self) -> dict[str, float]:
        return {
            "cap_usd": self.cap,
            "spent_usd": self.spent,
            "reserved_usd": sum(self.reserved.values()),
            "left_usd": self.left,
        }

    def _write(self, line: dict[str, Any]) -> None:
        if self.journal is None:
            return
        self.journal.write(json.dumps(line, sort_keys=True) + "\n")
        self.journal.flush()
        os.fsync(self.journal.fileno())


@dataclass(frozen=True)
class JournalReplay:
    settled_usd: float  # every settle line, interrupted ones included
    interrupted_usd: float  # settle lines a resume wrote for unsettled reservations
    open: dict[str, tuple[float, str]]  # key -> (reserved usd, namespace) nothing settled
    namespaces: list[str]  # every namespace a reserve line names, in order


def replay_journal(path: Path) -> JournalReplay:
    """The spend a journal records. Lines in file order: a reserve opens its key, a settle
    adds its usd and closes it. What follows the last newline (a line a kill cut, or the
    zeros a host restart left) is dropped and cut from the file, so the resume that appends
    next starts on a line of its own. A reserve line is written before its work starts, so
    a cut one paid for nothing; a cut settle line leaves its reservation open, counted at
    its figure."""
    data = path.read_bytes()
    complete = data[: data.rfind(b"\n") + 1]
    if len(complete) < len(data):
        with path.open("r+b") as f:
            f.truncate(len(complete))
    settled = interrupted = 0.0
    open_keys: dict[str, tuple[float, str]] = {}
    namespaces: list[str] = []
    for raw in complete.decode("utf-8").splitlines():
        line = json.loads(raw)
        if line["op"] == "reserve":
            open_keys[line["key"]] = (line["usd"], line["namespace"])
            if line["namespace"]:
                namespaces.append(line["namespace"])
            continue
        open_keys.pop(line["key"], None)
        settled += line["usd"]
        if line.get("interrupted"):
            interrupted += line["usd"]
    return JournalReplay(settled, interrupted, open_keys, namespaces)


CapSource = Literal["max_spend_usd", "plan_high", "plan_high_plus_seeded"]


@dataclass(frozen=True)
class SpendCap:
    usd: float
    source: CapSource
    seeded_usd: float  # what the --spent-before records spent, counted from the start
    seeded_by: str  # those records' paths, comma-separated ("" when none)
    line: str  # the "spend cap: …" line the run prints

    def withheld_line(self, key: str, needed_usd: float, left_usd: float) -> str:
        """The line for work the cap refused to start."""
        line = (
            f"withheld: spend_cap ({key}): ${needed_usd:,.2f} needed, "
            f"${left_usd:,.2f} left of ${self.usd:,.2f}"
        )
        if self.seeded_by:
            line += f"; ${self.seeded_usd:,.2f} already spent by {self.seeded_by}"
        return line


def spend_cap(
    plan_high_usd: float, max_spend_usd: float | None, seeded: Sequence[tuple[str, float]]
) -> SpendCap:
    """The run's cap. `seeded` holds (record path, its spend.own_usd) per --spent-before.
    --max-spend-usd is one cap the seeded spend counts against; without it a seeded run
    keeps its own plan's room, so its cap is the plan's high estimate plus the seeded spend."""
    seeded_usd = sum(usd for _, usd in seeded)
    seeded_by = ", ".join(path for path, _ in seeded)
    plan = f"plan high estimate {_usd(plan_high_usd)}"
    already = f"{_usd(seeded_usd)} already spent by {seeded_by}"
    if max_spend_usd is not None:
        why = f"--max-spend-usd; {plan}"
        if seeded:
            why = f"--max-spend-usd, one cap for the stage; {already}; {plan}"
        line = f"spend cap: {_usd(max_spend_usd)} ({why})"
        return SpendCap(max_spend_usd, "max_spend_usd", seeded_usd, seeded_by, line)
    if seeded:
        usd = plan_high_usd + seeded_usd
        why = f"{plan} + {already}; --max-spend-usd sets one cap for the stage"
        line = f"spend cap: {_usd(usd)} ({why})"
        return SpendCap(usd, "plan_high_plus_seeded", seeded_usd, seeded_by, line)
    line = f"spend cap: {_usd(plan_high_usd)} (plan high estimate; --max-spend-usd lowers it)"
    return SpendCap(plan_high_usd, "plan_high", 0.0, "", line)


def _usd(amount: float) -> str:
    """Dollars as a cap line prints them: `$1,500`, `$2.50`."""
    return f"${amount:,.2f}".removesuffix(".00")
