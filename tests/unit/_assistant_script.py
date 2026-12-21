"""One assistant answer played offline: a model whose turns are listed (`ScriptedModel`),
and `run_answer`, which streams an answer through the runtime as the chat route does and
returns the events its client reads; `whole_response` is the chat route's whole response
for such an answer. A turn can replay a provider stream with citations through the
route's own parser, against the search results the answer's request sent."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from server.assistant.app import routes, runtime, tools
from server.core.errors import LoomServerError
from server.llm import agent as model
from server.llm import agent_http
from server.settings import settings
from tests.unit.clock_fake import ManualClock, idle_time

# What a tool call answers: its structured result, or the response the transport sends.
ToolAnswer = Callable[[str, dict[str, Any]], "dict[str, Any] | Response"]


@dataclass
class Turn:
    """One model turn: answer text, or tool calls as `(tool, arguments)`, or `frames`, a
    provider stream with citations, after `stall` seconds; `raise_` is raised before
    anything streams."""

    text: str = ""
    calls: Sequence[tuple[str, Mapping[str, Any]]] = ()
    raise_: BaseException | None = None
    usage: model.Usage = field(default_factory=lambda: model.Usage(100, 10))
    stall: float = 0.0
    frames: Sequence[Mapping[str, Any]] = ()


class ScriptedModel:
    """A `server.llm.agent.AgentModel` that plays its turns in order, one per request."""

    def __init__(self, turns: Sequence[Turn | str]) -> None:
        self.turns = [Turn(text=t) if isinstance(t, str) else t for t in turns]
        self.requests: list[list[dict[str, Any]]] = []

    async def stream(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
        turn: model.Turn,
    ) -> AsyncGenerator[str]:
        del tools, max_tokens
        self.requests.append(messages)
        step = self.turns[len(self.requests) - 1]
        if step.stall:
            await asyncio.sleep(step.stall)
        if step.raise_ is not None:
            raise step.raise_
        if step.frames:
            # The route's parser, against the results the request's rendering sends.
            results: list[model.SearchResult] = []
            agent_http.anthropic_messages(messages, results)
            parser = agent_http.AnthropicStream(turn, results)
            turn.sent = True
            for frame in step.frames:
                if text := parser.feed(dict(frame)):
                    turn.text += text
                    yield text
            parser.finish()
            return
        turn.sent = turn.usage_complete = True
        turn.usage = step.usage
        if step.calls:
            turn.stop = "tool_calls"
            turn.calls = [
                model.ToolCall(f"call-{len(self.requests)}-{i}", name, json.dumps(dict(args)))
                for i, (name, args) in enumerate(step.calls)
            ]
            return
        turn.text, turn.stop = step.text, "stop"
        yield step.text


def _no_results(_name: str, _arguments: dict[str, Any]) -> dict[str, Any]:
    return {"results": []}


def _mcp(answer: ToolAnswer) -> Starlette:
    """The MCP endpoint an answer's tool calls reach (`tools.Tools._request`), answering
    each call with `answer`."""

    async def call(request: Request) -> Response:
        body = await request.json()
        params = body["params"]
        got = answer(params["name"], params["arguments"])
        if isinstance(got, Response):
            return got
        result = {"content": [], "structuredContent": got}
        return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "result": result})

    return Starlette(routes=[Route("/mcp", call, methods=["POST"])])


def _event(chunk: bytes) -> Any:
    data = chunk.decode().removeprefix("data: ").strip()
    return data if data == "[DONE]" else json.loads(data)


def run_answer(
    monkeypatch: pytest.MonkeyPatch,
    question: str,
    *,
    turns: Sequence[Turn | str],
    tools_answer: ToolAnswer = _no_results,
    live: bool = False,
    clock: ManualClock | None = None,
    search_results: bool = False,
    **overrides: Any,
) -> tuple[runtime.Answer, list[Any]]:
    """Stream one answer to `question` through the runtime: the model plays `turns`, each
    tool call is answered by `tools_answer` behind the MCP transport's own bounds, and
    `overrides` are settings. The spend gate admits every call. With `clock`, the answer's
    loop runs on it (`idle_time`): a turn's stall and the answer's deadline move that
    clock alone. With `search_results`, the scripted route sends document reads as search
    results, as a route of `SEARCH_RESULT_PROVIDERS` does. Returns the answer and the
    events a client reads, decoded, a failure ending them as the route's error event."""
    for name, value in {
        "assistant_enabled": True,
        "assistant_provider": "fake",
        "assistant_model": "",
        "assistant_price_model": "",
        "assistant_max_context_bytes": 200_000,
        "assistant_max_tokens": 1_000_000,
        **overrides,
    }.items():
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _: True)
    if search_results:
        providers = frozenset({settings.assistant_provider})
        monkeypatch.setattr(model, "SEARCH_RESULT_PROVIDERS", providers)

    async def affordable(*_: Any) -> None:
        return None

    scripted = ScriptedModel(turns)
    monkeypatch.setattr(runtime, "_afford", affordable)
    monkeypatch.setattr(model, "model_for", lambda *_: scripted)
    monkeypatch.setattr(tools, "_app", _mcp(tools_answer))

    async def answer() -> tuple[runtime.Answer, list[Any]]:
        answered = runtime.Answer()
        ticket = runtime.Ticket("acme", "acme-handbook", "answer-token", 1, "viewer")
        events: list[Any] = []
        loop = asyncio.get_running_loop()
        with idle_time(loop, clock) if clock else contextlib.nullcontext():
            try:
                async for chunk in runtime.stream(
                    ticket, [{"role": "user", "content": question}], answered, live=live
                ):
                    events.append(_event(chunk))
            except LoomServerError as e:
                events.append(_event(runtime.error_event(e)))
        return answered, events

    return asyncio.run(answer())


def whole_response(answer: runtime.Answer, request_id: str = "<request_id>") -> JSONResponse:
    """The chat route's whole response for `answer`, one `run_answer` ran without `live`,
    under `request_id`."""

    async def ended() -> AsyncIterator[bytes]:
        for chunk in ():
            yield chunk

    held = SimpleNamespace(
        answer=answer, close=lambda _error: None, row=SimpleNamespace(request_id=request_id)
    )
    return asyncio.run(routes._whole(ended(), held))  # type: ignore[arg-type]
