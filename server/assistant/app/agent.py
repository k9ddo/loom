"""Native answer orchestration: host context, bounded adaptive tools and model turns."""

from __future__ import annotations

import contextlib
import json
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Final, Literal

from server.assistant.app import service
from server.assistant.app.search_results import documents
from server.assistant.app.tools import Receipt, Tools
from server.assistant.domain import context
from server.code.app.history import holds_tracker_records
from server.core.ch import set_query_tag
from server.core.errors import AssistantUpstreamError
from server.llm import agent as models
from server.llm import endpoint_posture
from server.memory.domain import prompt_fence
from server.memory.domain.ask_record_keys import record_kind
from server.observability import cost_accumulator, genai, provider_budget
from server.settings import settings


@dataclass
class State:
    run_id: str = field(default_factory=lambda: "assistant-" + uuid.uuid4().hex)
    receipts: list[Receipt] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0
    spent: float = 0.0
    turns: int = 0
    # The (org, namespace) pairs beyond the answer's own whose text its receipts hold:
    # each model turn is judged by them too (`endpoint_posture.carrying`).
    carried: set[tuple[str, str]] = field(default_factory=set)
    # The provider citation spans of the answer's turns, unchecked until its checks run.
    spans: list[models.CitationSpan] = field(default_factory=list)
    # The answer's fence nonce: random, drawn once, so text a tool returned cannot know
    # the marker that closes the block it sits in (`prompt_fence.fence_untrusted`).
    nonce: str = field(default_factory=prompt_fence.new_nonce)


def _event(obj: str, state: State, **fields: Any) -> dict[str, Any]:
    return {"object": obj, "id": state.run_id, "choices": [], **fields}


# What a route with search results sends in place of a tool message's `content`, which
# holds the same text.
_RESULT_KEYS = frozenset({"search_results", "details"})


def _size(messages: list[dict[str, Any]], tools: list[dict[str, Any]]) -> int:
    """The request's size in UTF-8 bytes, a tool message measured by its `content`."""
    sized = [
        {k: v for k, v in m.items() if k not in _RESULT_KEYS} if _RESULT_KEYS & m.keys() else m
        for m in messages
    ]
    return len(json.dumps([sized, tools], ensure_ascii=False).encode())


def _reserve(state: State, size: int, definition: service.Definition) -> float:
    if size > settings.assistant_max_context_bytes:
        raise AssistantUpstreamError(
            "the answer exceeded its context bound", reason="context_bound"
        )
    output = settings.assistant_max_output_tokens
    if state.input_tokens + state.output_tokens + size + output > settings.assistant_max_tokens:
        raise AssistantUpstreamError("the answer exceeded its token budget", reason="token_budget")
    if not definition.has_verified_price():
        raise AssistantUpstreamError(
            "the assistant model has no configured price", reason="model_failed"
        )
    # UTF-8 bytes bound token count; reserve the highest cache-write multiplier.
    reservation = cost_accumulator.turn_cost_usd(
        definition.price_model, input_tokens=0, output_tokens=output, cache_creation_1h_tokens=size
    )
    if state.spent + reservation > settings.assistant_answer_ceiling_usd:
        raise AssistantUpstreamError(
            "the answer exhausted its model cost budget", reason="cost_ceiling"
        )
    return reservation


def _account(
    state: State,
    turn: models.Turn,
    model: str,
    reserve: float,
    generation: Any,
) -> None:
    if not turn.sent:
        generation.record_accounting(usage_status="not_sent", price_model=model)
        return
    usage = turn.reported_usage()
    if usage is None:
        # A failed in-flight request has unknown spend. Its failed answer row holds
        # the reservation estimate, never invented token counts or a free call.
        state.spent += reserve
        cost_accumulator.report_charge(model, reserve, estimated=True)
        generation.record_accounting(
            usage_status="unknown", price_model=model, estimated_cost=reserve
        )
        return
    generation.record_accounting(
        usage_status="reported", price_model=model, reasoning_tokens=usage.reasoning
    )
    state.input_tokens += usage.total_input
    state.output_tokens += usage.output
    state.spent += cost_accumulator.turn_cost_usd(
        model,
        input_tokens=usage.input,
        output_tokens=usage.output,
        cache_read_tokens=usage.cache_read,
        cache_creation_5m_tokens=usage.cache_write_5m,
        cache_creation_1h_tokens=usage.cache_write_1h,
    )
    cost_accumulator.report_llm(
        model,
        usage.input,
        usage.output,
        cache_read=usage.cache_read,
        cache_write_5m=usage.cache_write_5m,
        cache_write_1h=usage.cache_write_1h,
    )
    # Priced under the name the ledger row is booked under (`model`), not the served
    # model the span names, so the two agree.
    generation.record_usage(
        usage.total_input,
        usage.output,
        priced=cost_accumulator.is_priced_for(model, embedding=False),
        cached_input_tokens=usage.cache_read,
        cache_write_5m_tokens=usage.cache_write_5m,
        cache_write_1h_tokens=usage.cache_write_1h,
        price_model=model,
    )


async def _model(
    state: State,
    messages: list[dict[str, Any]],
    descriptors: list[dict[str, Any]],
    turn: models.Turn,
    definition: service.Definition,
) -> AsyncGenerator[dict[str, Any]]:
    reserve = _reserve(state, _size(messages, descriptors), definition)
    state.turns += 1
    started = time.monotonic()
    with contextlib.ExitStack() as stack:
        # Bind attributes while opening the span so a mirrored stream can close from another task.
        with genai.generation_attrs(
            assistant_run_id=state.run_id,
            assistant_turn=str(state.turns),
            assistant_price_model=definition.price_model,
        ):
            span = stack.enter_context(
                genai.generation_span(
                    provider=definition.provider, model=definition.model, attach=False
                )
            )
        stream = models.model_for(definition.provider, definition.model).stream(
            messages, descriptors, settings.assistant_max_output_tokens, turn
        )
        try:
            async with contextlib.aclosing(stream):
                while (text := await _next_text(stream, state.carried)) is not None:
                    yield {
                        "object": "chat.completion.chunk",
                        "id": state.run_id,
                        "model": definition.model,
                        "choices": [{"index": 0, "delta": {"content": text}}],
                    }
            turn.check()
            state.spans.extend(turn.citations)
        finally:
            if turn.sent:
                span.note_attempt()
            _account(state, turn, definition.price_model, reserve, span)
    if state.spent > settings.assistant_answer_ceiling_usd:
        raise AssistantUpstreamError("the model exceeded its reserved cost", reason="cost_ceiling")
    if state.input_tokens + state.output_tokens > settings.assistant_max_tokens:
        raise AssistantUpstreamError("the model exceeded its token budget", reason="token_budget")
    if turn.usage is not None and turn.usage.output > settings.assistant_max_output_tokens:
        raise AssistantUpstreamError(
            "the model exceeded its output token cap", reason="output_token_cap"
        )
    yield _event(
        "loom.model",
        state,
        turn=state.turns,
        attempts=1,
        duration_ms=int((time.monotonic() - started) * 1000),
        usage_status="reported",
        reasoning_tokens=turn.usage.reasoning if turn.usage else None,
    )


async def _next_text(stream: AsyncIterator[str], carried: set[tuple[str, str]]) -> str | None:
    """The stream's next text, None at its end. The turn's request is sent inside, judged
    by the namespaces its receipts' text was read from; the block never spans a yield, so
    a stream another task closes leaves nothing set."""
    with endpoint_posture.carrying(carried):
        return await anext(stream, None)


def _append(
    messages: list[dict[str, Any]],
    calls: list[models.ToolCall],
    receipts: list[Receipt],
    *,
    nonce: str,
    vertex_parts: list[dict[str, Any]] | None = None,
    sends_search_results: bool = False,
) -> None:
    """The model's tool calls and their results, the text of each item copied from outside
    Loom or read live fenced with the answer's `nonce` (`prompt_fence.fence_untrusted`).
    On a route that sends search results, a document read's message also carries the
    documents it read as `search_results`, the provider's own document blocks, and the
    rest of its result as `details`, fenced; its `content` stays whole, for the context
    bound."""
    message: dict[str, Any] = {
        "role": "assistant",
        "content": "",
        "tool_calls": [call.wire() for call in calls],
    }
    if vertex_parts is not None:
        message["vertex_parts"] = vertex_parts
    messages.append(message)
    for call, receipt in zip(calls, receipts, strict=True):
        fenced, _ = prompt_fence.fence_untrusted(receipt.result, nonce)
        tool_message: dict[str, Any] = {
            "role": "tool",
            "tool_call_id": call.id,
            "content": json.dumps(fenced, ensure_ascii=False),
        }
        if sends_search_results:
            sent, details = documents(receipt.op, receipt.result)
            if sent:
                rest, _ = prompt_fence.fence_untrusted(json.loads(details), nonce)
                tool_message |= {
                    "search_results": sent,
                    "details": json.dumps(rest, ensure_ascii=False),
                }
        messages.append(tool_message)


async def _call(
    tools: Tools, op: str, args: dict[str, Any], *, origin: str, state: State
) -> Receipt:
    # Host context and model tools pass the same operation transport and its spend
    # checks. The answer's admission bit and token are fixed before this work.
    from server.assistant.app.runtime import _afford

    await _afford(tools.org, tools.namespace)
    with provider_budget.limited(settings.assistant_answer_ceiling_usd - state.spent) as budget:
        try:
            receipt = await tools.call(op, args, origin=origin)
        finally:
            state.spent += budget.cost_usd
    if receipt.op.startswith("code."):
        state.carried.add(tools.code_scope())
    # What the result holds of other namespaces' stored text, noted where the call put it
    # in its answer or handed it to a model: records of a kind the call noted no namespace
    # for are of no single namespace, whatever else it noted.
    state.carried |= receipt.quoted
    if _records_held(receipt) - receipt.quoted_records:
        state.carried.add((tools.org, endpoint_posture.UNNAMED))
    return receipt


def _records_held(receipt: Receipt) -> set[endpoint_posture.RecordKind | Literal["unknown"]]:
    """The kinds of record another namespace stores that a result holds beside the
    answer's own rows (`endpoint_posture.RecordKind`): `tracker` for a code search's
    history items with the tracker's; for a memory.ask answered from a record, the kind
    each of its keys names (`ask_record_keys.record_kind`), and `unknown`, which no call
    notes, for a key of no known form or an answer with no key."""
    if receipt.op == "code.search":
        # the predicate the search handler notes the tracker by
        return {"tracker"} if holds_tracker_records(receipt.result.get("history")) else set()
    if receipt.op != "memory.ask" or receipt.result.get("source") != "record":
        return set()
    keys = receipt.result.get("memory_keys") or []
    return {record_kind(str(key)) or "unknown" for key in keys} or {"unknown"}


# The arguments that name what a call reaches: a model turn may send only a value the
# question's own plan sent, so text a tool returned cannot point a call elsewhere.
# `planned_addresses` also admits the answer's own `org` and `namespace`, and no other.
_ADDRESS_ARGS: Final = ("operation", "spec", "endpoint", "url")


def planned_addresses(
    plan: list[tuple[str, dict[str, Any]]], org: str, namespace: str
) -> dict[str, set[str]]:
    """The values a model's call may send for each address argument: those the question's
    plan sends for `_ADDRESS_ARGS`, and the answer's own `org` and `namespace`."""
    sent = {k: {str(args[k]) for _, args in plan if k in args} for k in _ADDRESS_ARGS}
    return sent | {"org": {org}, "namespace": {namespace}}


def _arguments(
    call: models.ToolCall,
    offered: set[str],
    seen: set[str],
    planned: Mapping[str, set[str]],
) -> dict[str, Any]:
    """The arguments of a model's tool call: refused for a tool outside the answer's
    offered set, fixed before any tool result existed, a reused call id, arguments that
    are no object, and an address argument the plan did not send (`planned_addresses`).
    A call outside the plan, a tool or an address, is what text a tool returned may have
    chosen: it ends the answer with `tool_outside_plan`, and nothing is sent for it."""
    if call.name not in offered:
        raise AssistantUpstreamError(
            "the model requested a tool outside its context", reason="tool_outside_plan"
        )
    if call.id in seen:
        raise AssistantUpstreamError("the model reused a tool call id", reason="model_failed")
    try:
        arguments = json.loads(call.arguments)
        if not isinstance(arguments, dict):
            raise ValueError("not an object")
    except ValueError as e:
        raise AssistantUpstreamError(
            "the model returned malformed tool arguments", reason="model_failed"
        ) from e
    for key, allowed in planned.items():
        if key in arguments and str(arguments[key]) not in allowed:
            raise AssistantUpstreamError(
                "this answer cannot call that tool", reason="tool_outside_plan"
            )
    seen.add(call.id)
    return arguments


async def run(
    org: str,
    namespace: str,
    token: str,
    asker: str,
    history: list[dict[str, str]],
    state: State,
    *,
    reads_mirrors: bool = False,
) -> AsyncGenerator[dict[str, Any]]:
    """The answer's host context, then its model turns and the tools they ask for. The
    tools of an answer whose token `reads_mirrors` serve the namespace's mirrored
    documents under it, from whichever mirror holds them when they read, so its turns
    carry text no namespace names (`endpoint_posture.UNNAMED`)."""
    # Imported here: the registry imports this module through the assistant's ops.
    from server.operations.registry import OPERATIONS_BY_NAME

    set_query_tag("assistant.native")
    tools = Tools(org, namespace, token, state.run_id)
    state.receipts = tools.receipts
    if reads_mirrors:
        state.carried.add((org, endpoint_posture.UNNAMED))
    # One definition for the whole answer: its tool messages are shaped for its route,
    # so a live change of provider or model applies from the next answer.
    definition = service.current_definition()
    sends_search_results = definition.provider in models.SEARCH_RESULT_PROVIDERS
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": definition.instructions + "\nCaller context: " + asker},
        *history,
    ]
    plan = context.initial([m["content"] for m in history if m["role"] == "user"])
    descriptors = tools.descriptors(context.relevant({op for op, _ in plan}))
    # Fixed here, before any tool result exists: nothing a result says adds a tool.
    offered = {t["function"]["name"] for t in descriptors}
    planned = planned_addresses(plan, org, namespace)
    call_ids = {f"host-context-{index}" for index in range(len(plan))}
    # Host-owned retrieval happens before the first model request. No model must
    # choose to load context, and no secondary model is invoked to make the plan.
    for index, (op, args) in enumerate(plan):
        if state.spent >= settings.assistant_answer_ceiling_usd:
            raise AssistantUpstreamError(
                "the answer exhausted its tool cost budget", reason="cost_ceiling"
            )
        name = OPERATIONS_BY_NAME[op].mcp_tool_name
        receipt = await _call(tools, name, args, origin="host_context", state=state)
        call = models.ToolCall(f"host-context-{index}", name, json.dumps(args))
        _append(
            messages,
            [call],
            [receipt],
            nonce=state.nonce,
            sends_search_results=sends_search_results,
        )
        yield _event(
            "loom.context",
            state,
            operation=op,
            origin=receipt.origin,
            duration_ms=receipt.duration_ms,
        )
    for _ in range(settings.assistant_max_steps):
        turn = models.Turn()
        async with contextlib.aclosing(
            _model(state, messages, descriptors, turn, definition)
        ) as output:
            async for frame in output:
                yield frame
        if not turn.calls:
            yield _event(
                "chat.completion.chunk",
                state,
                model=definition.model,
                choices=[{"index": 0, "delta": {}, "finish_reason": "stop"}],
            )
            yield _event(
                "chat.completion.chunk",
                state,
                usage={
                    "prompt_tokens": state.input_tokens,
                    "completion_tokens": state.output_tokens,
                    "total_tokens": state.input_tokens + state.output_tokens,
                },
            )
            return
        if turn.text.strip():
            raise AssistantUpstreamError(
                "the model mixed answer text with tool requests", reason="model_failed"
            )
        if state.turns >= settings.assistant_max_steps:
            raise AssistantUpstreamError(
                "the answer exhausted its model step budget", reason="step_budget"
            )
        receipts = []
        for call in turn.calls:
            if state.spent >= settings.assistant_answer_ceiling_usd:
                raise AssistantUpstreamError(
                    "the answer exhausted its tool cost budget", reason="cost_ceiling"
                )
            args = _arguments(call, offered, call_ids, planned)
            receipt = await _call(tools, call.name, args, origin="model_tool", state=state)
            receipts.append(receipt)
            yield _event(
                "loom.tool",
                state,
                operation=receipt.op,
                origin=receipt.origin,
                duration_ms=receipt.duration_ms,
            )
        _append(
            messages,
            turn.calls,
            receipts,
            nonce=state.nonce,
            vertex_parts=turn.vertex_parts,
            sends_search_results=sends_search_results,
        )
    raise AssistantUpstreamError("the answer exhausted its model step budget", reason="step_budget")
