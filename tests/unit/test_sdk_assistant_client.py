"""SDK assistant client: `agent.assistant.stream` reads the chat route's server-sent
events into text pieces and one answer with its checked citations, maps a refusal and
a mid-stream error event to the typed errors, never resends, and `SyncAgent` iterates
it. CH-free: a MockTransport stands in for Loom."""

from __future__ import annotations

import asyncio
import json
import logging
import traceback
from typing import Any

import httpx
import pytest
from loom import AssistantAnswer, AssistantCitation, AssistantStep, AssistantText
from loom.agent import Agent
from loom.errors import AuthInsufficient, BackendUnavailable, LoomError, RateLimited
from loom.sync import SyncAgent

HELP = "[help:guides/tokens-and-grants.md § Tokens and grants > Mint a token]"
CITED = [
    {"kind": "memory", "text": "[memory:a/b/c@v3]", "verified": True, "reason": "", "ref": "a/b/c"},
    {
        "kind": "help",
        "text": HELP,
        "verified": True,
        "reason": "",
        "ref": "guides/tokens-and-grants.md",
        "anchor": "mint-a-token",
    },
]


def _sse(*events: Any) -> bytes:
    lines = [f"data: {json.dumps(e)}\n\n" for e in events]
    return ("".join(lines) + "data: [DONE]\n\n").encode()


def _chunk(text: str, **extra: Any) -> dict[str, Any]:
    return {
        "id": "chatcmpl-1",
        "model": "m",
        "choices": [{"index": 0, "delta": {"content": text}}],
        **extra,
    }


ANSWER = _sse(
    _chunk("Deploys freeze "),
    _chunk("on Fridays."),
    {"id": "chatcmpl-1", "choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 4}},
    {
        "object": "loom.citations",
        "id": "chatcmpl-1",
        "citations": CITED,
        "support": "supported",
        "unknown_names": ["memory.frobnicate"],
    },
)


def _agent(handler: Any) -> Agent:
    a = Agent(org="acme", namespace="handbook", agent="bot", api_key="k", base_url="http://x")
    a.transport._client = httpx.AsyncClient(
        base_url="http://x",
        headers={"Authorization": "Bearer k"},
        transport=httpx.MockTransport(handler),
    )
    return a


def _collect(a: Agent, **kw: Any) -> list[Any]:
    async def run() -> list[Any]:
        return [e async for e in a.assistant.stream("When are deploys frozen?", **kw)]

    return asyncio.run(run())


def test_the_stream_yields_text_then_the_answer_with_its_citations() -> None:
    sent: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        sent.append(r)
        return httpx.Response(200, content=ANSWER, headers={"content-type": "text/event-stream"})

    history = [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "Hello."}]
    events = _collect(_agent(handler), history=history)
    assert events[:2] == [AssistantText("Deploys freeze "), AssistantText("on Fridays.")]
    answer = events[-1]
    assert isinstance(answer, AssistantAnswer) and len(events) == 3
    assert answer.text == "Deploys freeze on Fridays." and answer.run_id == "chatcmpl-1"
    assert (answer.model, answer.prompt_tokens, answer.completion_tokens) == ("m", 9, 4)
    assert answer.verified == (
        AssistantCitation("memory", "[memory:a/b/c@v3]", True, ref="a/b/c"),
        AssistantCitation(
            "help", HELP, True, ref="guides/tokens-and-grants.md", anchor="mint-a-token"
        ),
    )
    assert answer.support == "supported"
    assert answer.unknown_names == ("memory.frobnicate",)
    (r,) = sent
    assert r.url.path == "/v1/assistant/chat/completions"
    assert r.headers["X-Loom-Namespace"] == "handbook"
    assert r.headers["Authorization"] == "Bearer k"
    body = json.loads(r.content)
    assert body == {
        "stream": True,
        "messages": [*history, {"role": "user", "content": "When are deploys frozen?"}],
    }


def test_eof_after_partial_text_does_not_yield_a_completed_answer() -> None:
    seen: list[Any] = []
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200, content=ANSWER.removesuffix(b"data: [DONE]\n\n"))

    async def run() -> None:
        async with _agent(handler) as agent:
            async for event in agent.assistant.stream("q"):
                seen.append(event)

    with pytest.raises(LoomError, match="before completion"):
        asyncio.run(run())
    assert seen == [AssistantText("Deploys freeze "), AssistantText("on Fridays.")]
    assert len(sent) == 1


def test_text_after_done_cannot_change_the_completed_answer() -> None:
    body = ANSWER + _sse(_chunk("discarded"))
    events = _collect(_agent(lambda request: httpx.Response(200, content=body)))
    assert events[:2] == [AssistantText("Deploys freeze "), AssistantText("on Fridays.")]
    assert len(events) == 3 and events[-1].text == "Deploys freeze on Fridays."


@pytest.mark.parametrize("support", ["a-later-state", None])
def test_an_unknown_or_missing_support_reads_as_unchecked(support: Any) -> None:
    event: dict[str, Any] = {"object": "loom.citations", "id": "chatcmpl-1", "citations": []}
    if support is not None:
        event["support"] = support
    stream = _sse(_chunk("Seven."), event)

    def handler(r: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=stream, headers={"content-type": "text/event-stream"})

    answer = _collect(_agent(handler))[-1]
    assert isinstance(answer, AssistantAnswer) and answer.support == "unchecked"


def test_a_refusal_raises_its_typed_error_and_is_not_resent() -> None:
    sent: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        sent.append(r)
        detail = {"code": "RATE_LIMITED", "message": "the assistant's share is spent"}
        return httpx.Response(429, json={"detail": detail}, headers={"Retry-After": "60"})

    with pytest.raises(RateLimited):
        _collect(_agent(handler))
    assert len(sent) == 1  # an answer runs once: even a 429 is not paced and resent


def test_another_namespace_is_named_per_call() -> None:
    def handler(r: httpx.Request) -> httpx.Response:
        assert r.headers["X-Loom-Namespace"] == "library"
        detail = {"code": "AUTH_INSUFFICIENT", "message": "no viewer"}
        return httpx.Response(403, json={"detail": detail})

    with pytest.raises(AuthInsufficient):
        _collect(_agent(handler), namespace="library")


#: A namespace a header cannot carry, made up: it holds a line break.
_UNSENDABLE_NAMESPACE = "word-a\nword-b"


async def _stream(a: Agent) -> None:
    async for _ in a.assistant.stream("q", namespace=_UNSENDABLE_NAMESPACE):
        pass


async def _ask(a: Agent) -> None:
    await a.assistant.ask("q", namespace=_UNSENDABLE_NAMESPACE)


@pytest.mark.parametrize("send", [_stream, _ask], ids=["stream", "ask"])
def test_a_namespace_a_header_cannot_carry_is_refused_naming_the_argument_and_nothing_is_sent(
    send: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Fails when the assistant sends a `namespace` a header cannot carry, or when its
    refusal names another route than the assistant's or anything but the argument, has a
    cause, or when a text of it or a log record holds a part of the namespace."""
    sent: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        sent.append(r)
        return httpx.Response(200, content=ANSWER)

    with caplog.at_level(logging.DEBUG), pytest.raises(LoomError) as refused:
        asyncio.run(send(_agent(handler)))
    err = refused.value
    assert type(err) is LoomError
    assert str(err) == (
        "/v1/assistant/chat/completions: not sent: namespace must be printable ASCII text "
        "with no space at either end"
    )
    assert (err.category, err.retryable, err.status) == ("input", False, 0)
    assert err.__cause__ is None and err.__context__ is None
    assert sent == []
    lines = [frame.line or "" for frame in traceback.extract_tb(err.__traceback__)]
    assert "word-" not in "\n".join([str(err), repr(err), repr(err.args), *lines])
    assert [r.name for r in caplog.records if "word-" in r.getMessage() + repr(r.args)] == []


def test_an_error_event_after_the_text_raises_the_typed_error() -> None:
    error = {
        "code": "ASSISTANT_UPSTREAM_FAILED",
        "message": "the native provider failed",
        "status": 503,
    }
    body = _sse(_chunk("Deploys "), {"error": error})
    seen: list[Any] = []

    async def run() -> None:
        a = _agent(lambda r: httpx.Response(200, content=body))
        async for e in a.assistant.stream("q"):
            seen.append(e)

    with pytest.raises(BackendUnavailable) as caught:
        asyncio.run(run())
    assert caught.value.code == "ASSISTANT_UPSTREAM_FAILED"
    assert seen == [AssistantText("Deploys ")]


@pytest.mark.parametrize("status", [None, "busy", 0])
def test_an_error_event_without_a_readable_status_raises_as_a_503(status: Any) -> None:
    error = {
        "code": "ASSISTANT_UPSTREAM_FAILED",
        "message": "the native provider failed",
        "status": status,
    }
    body = _sse(_chunk("Deploys "), {"error": error})
    with pytest.raises(BackendUnavailable) as caught:
        _collect(_agent(lambda r: httpx.Response(200, content=body)))
    assert caught.value.status == 503


def test_an_unreadable_chunk_is_skipped_and_unreadable_usage_reads_as_0() -> None:
    body = (
        _sse(_chunk("Deploys "))[: -len(b"data: [DONE]\n\n")]
        + b"data: not json\n\n"
        + _sse(
            _chunk("freeze."),
            {
                "id": "chatcmpl-1",
                "choices": [],
                "usage": {"prompt_tokens": "many", "completion_tokens": float("inf")},
            },
        )
    )
    events = _collect(_agent(lambda r: httpx.Response(200, content=body)))
    answer = events[-1]
    assert isinstance(answer, AssistantAnswer)
    assert (answer.text, answer.prompt_tokens, answer.completion_tokens) == (
        "Deploys freeze.",
        0,
        0,
    )


def test_a_stream_that_ends_before_the_answer_began_is_an_error() -> None:
    with pytest.raises(LoomError, match="before the answer began"):
        _collect(_agent(lambda r: httpx.Response(200, content=b"data: [DONE]\n\n")))


def test_a_connection_cut_mid_stream_is_unreachable() -> None:
    class _Cut(httpx.AsyncByteStream):
        async def __aiter__(self) -> Any:
            yield b'data: {"id": "chatcmpl-1", "choices": []}\n\n'
            raise httpx.ReadError("connection reset")

    with pytest.raises(BackendUnavailable) as caught:
        _collect(_agent(lambda r: httpx.Response(200, stream=_Cut())))
    assert caught.value.code == "NETWORK"


def test_each_read_waits_read_timeout_s() -> None:
    waits: list[float] = []

    def handler(r: httpx.Request) -> httpx.Response:
        waits.append(r.extensions["timeout"]["read"])
        return httpx.Response(200, content=ANSWER)

    _collect(_agent(handler))
    _collect(_agent(handler), read_timeout_s=5.0)
    assert waits == [300.0, 5.0]


def test_ask_returns_the_whole_answer() -> None:
    a = _agent(lambda r: httpx.Response(200, content=ANSWER))
    answer = asyncio.run(a.assistant.ask("q"))
    assert answer.text == "Deploys freeze on Fridays." and answer.citations[0].verified


def test_sync_agent_iterates_the_stream() -> None:
    with SyncAgent(
        org="acme", namespace="handbook", agent="bot", api_key="k", base_url="http://x"
    ) as sa:
        sa.transport._client = httpx.AsyncClient(
            base_url="http://x",
            transport=httpx.MockTransport(lambda r: httpx.Response(200, content=ANSWER)),
        )
        events = list(sa.assistant.stream("q"))
        assert isinstance(events[-1], AssistantAnswer) and len(events) == 3
        assert sa.assistant.ask("q").run_id == "chatcmpl-1"


def test_steps_ride_the_answer_and_loom_events_yield_nothing() -> None:
    step = {"op": "namespace.audit", "text": "Read the audit", "ok": True}
    failed = {"op": "memory.search", "text": "Couldn't search memories", "ok": False}
    stream = _sse(
        {"object": "loom.step", "id": "", "choices": [], "steps": [step]},
        _chunk("Seven."),
        # The end of the text, before the checks: no choices, so no text.
        {"object": "loom.text_done", "id": "chatcmpl-1", "choices": []},
        {
            "object": "loom.citations",
            "id": "chatcmpl-1",
            "citations": [],
            "support": "unchecked",
            "steps": [step, failed],
            "steps_cut": True,
        },
    )

    def handler(r: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=stream, headers={"content-type": "text/event-stream"})

    events = _collect(_agent(handler))
    assert events[0] == AssistantText("Seven.") and len(events) == 2
    answer = events[-1]
    assert isinstance(answer, AssistantAnswer) and answer.run_id == "chatcmpl-1"
    assert answer.steps == (
        AssistantStep("namespace.audit", "Read the audit", True),
        AssistantStep("memory.search", "Couldn't search memories", False),
    )
    assert answer.steps_cut is True


def test_an_answer_from_a_server_that_sends_no_steps_has_none() -> None:
    answer = _collect(
        _agent(
            lambda r: httpx.Response(
                200, content=ANSWER, headers={"content-type": "text/event-stream"}
            )
        )
    )[-1]
    assert isinstance(answer, AssistantAnswer)
    assert (answer.steps, answer.steps_cut) == ((), False)
    # Nor what it searched or its coverage.
    assert (answer.searched, answer.coverage) == ((), None)


COVERAGE = {
    "complete": False,
    "legs": [{"leg": "knowledge", "state": "partial", "reason": "fanout_limit", "hits": 0}],
    "summary": "Partly searched: documents (too many namespaces).",
}


def test_what_the_answer_searched_and_its_coverage_ride_the_answer() -> None:
    stream = _sse(
        _chunk("Nothing stored answers this."),
        {
            "object": "loom.citations",
            "id": "chatcmpl-1",
            "citations": [],
            "support": "none",
            "searched": ["team-wiki", "all sources", 3],
            "coverage": COVERAGE,
        },
    )
    answer = _collect(_agent(lambda r: httpx.Response(200, content=stream)))[-1]
    assert isinstance(answer, AssistantAnswer)
    # A string is an entry; anything else is skipped.
    assert answer.searched == ("team-wiki", "all sources")
    assert answer.coverage == COVERAGE
    hash(answer)  # the coverage mapping leaves the answer hashable


def test_a_coverage_of_the_wrong_shape_reads_as_none() -> None:
    stream = _sse(_chunk("Seven."), {"object": "loom.citations", "coverage": [], "searched": "x"})
    answer = _collect(_agent(lambda r: httpx.Response(200, content=stream)))[-1]
    assert isinstance(answer, AssistantAnswer)
    assert (answer.searched, answer.coverage) == ((), None)


def test_a_loom_event_the_reader_does_not_know_yields_nothing_and_changes_nothing() -> None:
    """A server newer than the SDK may send a `loom.*` event this reader does not know,
    before, between or after the known ones: it is skipped whole, even when it carries
    text, usage or an id."""
    future = {
        "object": "loom.future",
        "id": "x",
        "model": "other",
        "choices": [{"index": 0, "delta": {"content": "never shown"}}],
        "usage": {"prompt_tokens": 99, "completion_tokens": 99},
    }
    stream = _sse(
        future,
        _chunk("Deploys freeze "),
        future,
        _chunk("on Fridays."),
        {"id": "chatcmpl-1", "choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 4}},
        {"object": "loom.text_done", "id": "chatcmpl-1", "choices": []},
        future,
        {"object": "loom.citations", "id": "chatcmpl-1", "citations": [], "support": "none"},
        future,
    )
    events = _collect(_agent(lambda r: httpx.Response(200, content=stream)))
    assert events[:2] == [AssistantText("Deploys freeze "), AssistantText("on Fridays.")]
    answer = events[-1]
    assert isinstance(answer, AssistantAnswer) and len(events) == 3
    assert answer.text == "Deploys freeze on Fridays." and answer.run_id == "chatcmpl-1"
    assert (answer.model, answer.prompt_tokens, answer.completion_tokens) == ("m", 9, 4)


# A verified document citation as the server sends it, with every display field.
SHOWN = {
    "kind": "doc",
    "text": "[doc:handbook/deploys.md § Deploys > Freeze]",
    "verified": True,
    "reason": "",
    "ref": "handbook/deploys.md",
    "anchor": "",
    "title": "Deploy handbook",
    "link": "https://wiki.example.com/handbook/deploys",
    "date": "2026-03-02T09:30:00+00:00",
    "date_kind": "modified",
    "modified_at": "2026-03-02T09:30:00+00:00",
    "created_at": "2025-11-20T14:00:00+00:00",
    "synced_at": "2026-03-04T06:00:00+00:00",
    "status": "current",
    "authority": "authoritative",
    "complete": True,
    "origin": {"page": 3},
    "namespace": "handbook",
    "source": "team-wiki",
    "source_kind": "wiki",
    "tags": ["deploys", "policy"],
    "snippet": "Deploys freeze from Friday noon until Monday morning.",
    "sql_digest": "sha256:5d1c",
}


def _cited(*citations: dict[str, Any]) -> tuple[AssistantCitation, ...]:
    stream = _sse(_chunk("Seven."), {"object": "loom.citations", "citations": list(citations)})
    answer = _collect(_agent(lambda r: httpx.Response(200, content=stream)))[-1]
    assert isinstance(answer, AssistantAnswer)
    return answer.citations


def test_a_citation_carries_the_display_fields_the_server_sends() -> None:
    (cited,) = _cited(SHOWN)
    assert cited == AssistantCitation(
        "doc",
        SHOWN["text"],
        True,
        ref="handbook/deploys.md",
        title="Deploy handbook",
        link="https://wiki.example.com/handbook/deploys",
        date="2026-03-02T09:30:00+00:00",
        date_kind="modified",
        modified_at="2026-03-02T09:30:00+00:00",
        created_at="2025-11-20T14:00:00+00:00",
        synced_at="2026-03-04T06:00:00+00:00",
        status="current",
        authority="authoritative",
        complete=True,
        origin={"page": 3},
        namespace="handbook",
        source="team-wiki",
        source_kind="wiki",
        tags=("deploys", "policy"),
        snippet="Deploys freeze from Friday noon until Monday morning.",
        sql_digest="sha256:5d1c",
    )


def test_a_citation_from_a_server_without_display_fields_reads_them_as_empty() -> None:
    (cited,) = _cited(
        {"kind": "doc", "text": SHOWN["text"], "verified": True, "ref": "handbook/deploys.md"}
    )
    assert cited == AssistantCitation("doc", SHOWN["text"], True, ref="handbook/deploys.md")
    assert (cited.title, cited.date_kind, cited.origin, cited.tags) == ("", "", None, ())


def test_display_fields_of_the_wrong_shape_read_as_empty() -> None:
    (cited,) = _cited({**SHOWN, "origin": "page 3", "tags": "deploys", "complete": "yes"})
    assert (cited.origin, cited.tags, cited.complete) == (None, (), False)


def test_a_citation_with_a_locator_stays_hashable() -> None:
    (cited,) = _cited(SHOWN)
    assert {cited, cited} == {cited}
