"""Each bench harness counts a model call once, with the tokens of every request it sent: a
reply starved by reasoning and its re-send are one call. A call that fails after a billed
reply, a starved reply whose re-send failed, still counts that reply, whether its harness
retries the call or gives up on it."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest

from bench import beam, lme_full_context, locomo_qa, longmemeval
from server.llm import traits

MODEL = "a-thinking-judge"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> None:
    # A starved reply teaches its model a reserve; each test has its own.
    monkeypatch.setattr(traits, "_TRAITS", {})
    monkeypatch.setenv("OPENAI_API_KEY", "k")

    async def instant(_s: float) -> None:
        return None

    # The harnesses' backoff between attempts.
    monkeypatch.setattr(asyncio, "sleep", instant)


def _reply(text: str, finish: str, prompt: int, completion: int) -> httpx.Response:
    choice = {"message": {"content": text}, "finish_reason": finish}
    usage = {"prompt_tokens": prompt, "completion_tokens": completion}
    return httpx.Response(200, json={"choices": [choice], "usage": usage})


def _starved() -> httpx.Response:
    return _reply("", "length", 40, 10)


def _answer() -> httpx.Response:
    return _reply("Yes.", "stop", 40, 3)


def _status(code: int) -> httpx.Response:
    return httpx.Response(code, json={"error": {"message": "refused"}})


def _run[T](replies: list[httpx.Response], call: Callable[[httpx.AsyncClient], Awaitable[T]]) -> T:
    """`call` against `replies`, one per request."""

    def answer(request: httpx.Request) -> httpx.Response:
        return replies.pop(0)

    async def run() -> T:
        async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
            return await call(client)

    return asyncio.run(run())


# Each harness's model call, counting into `sink`.
_CALLS: dict[str, Callable[[httpx.AsyncClient, dict[str, int]], Awaitable[Any]]] = {
    "beam": lambda c, sink: beam._judge_chat(c, MODEL, "grade", 300, sink),
    "locomo_qa": lambda c, sink: locomo_qa._chat(c, MODEL, "q?", "k", max_tokens=20, usage=sink),
    "longmemeval_judge": lambda c, sink: longmemeval._llm_judge(
        c, "q?", "gold", "answer", MODEL, "k", "multi-session", False, usage_sink=sink
    ),
    "longmemeval_reader": lambda c, sink: longmemeval._llm_synthesize_answer(
        c, "q?", [], MODEL, "k", usage_sink=sink
    ),
}


@pytest.mark.parametrize("harness", sorted(_CALLS))
@pytest.mark.parametrize(
    ("replies", "counted"),
    [
        ((_answer,), {"tin": 40, "tout": 3, "calls": 1}),
        ((_starved, _answer), {"tin": 80, "tout": 13, "calls": 1}),
    ],
    ids=["answered", "re-sent"],
)
def test_a_harness_counts_one_call_with_every_request_it_sent(
    harness: str, replies: tuple[Callable[[], httpx.Response], ...], counted: dict[str, int]
) -> None:
    sink: dict[str, int] = {}
    _run([r() for r in replies], lambda c: _CALLS[harness](c, sink))
    assert sink == counted


@pytest.mark.parametrize("harness", sorted(_CALLS))
def test_a_harness_that_gives_up_counts_the_starved_reply(harness: str) -> None:
    sink: dict[str, int] = {}
    # beam and locomo_qa raise a refusal; longmemeval answers with the error.
    with contextlib.suppress(httpx.HTTPStatusError):
        _run([_starved(), _status(400)], lambda c: _CALLS[harness](c, sink))
    assert sink == {"tin": 40, "tout": 10, "calls": 1}


def test_a_longmemeval_judge_retry_counts_the_starved_reply_before_it() -> None:
    sink: dict[str, int] = {}
    replies = [_starved(), _status(429), _answer()]
    verdict = _run(replies, lambda c: _CALLS["longmemeval_judge"](c, sink))
    assert verdict == ("CORRECT", "Yes.")
    assert sink == {"tin": 80, "tout": 13, "calls": 2}


def test_a_longmemeval_reader_that_gives_up_answers_with_the_error() -> None:
    sink: dict[str, int] = {}
    text = _run([_starved(), _status(400)], lambda c: _CALLS["longmemeval_reader"](c, sink))
    assert text.startswith("(synthesis error:")
    assert sink == {"tin": 40, "tout": 10, "calls": 1}


@pytest.mark.parametrize(
    ("replies", "reader_tokens", "gave_up"),
    [
        ((_answer,), (40, 3), False),
        ((_starved, _answer), (80, 13), False),
        ((_starved, lambda: _status(400)), (40, 10), True),
    ],
    ids=["answered", "re-sent", "gave-up"],
)
def test_a_full_context_reader_reports_every_request_it_sent(
    replies: tuple[Callable[[], httpx.Response], ...],
    reader_tokens: tuple[int, int],
    gave_up: bool,
) -> None:
    item = {
        "question_id": "q1",
        "question_type": "multi-session",
        "question": "q?",
        "answer": "gold",
        "haystack_dates": [],
        "haystack_sessions": [],
    }
    # The reader's replies, then the judge's.
    sent = [r() for r in replies] + [_answer()]
    row = _run(
        sent, lambda c: lme_full_context.one(c, item, MODEL, MODEL, "k", asyncio.Semaphore(1))
    )
    assert (row["reader_prompt_tokens"], row["reader_completion_tokens"]) == reader_tokens
    assert row["hypothesis"].startswith("(reader error:") is gave_up


def test_a_beam_judge_retry_counts_the_starved_reply_before_it() -> None:
    usage = {"tin": 0, "tout": 0, "calls": 0}
    replies = [_starved(), _status(429), _reply("{}", "stop", 40, 3)]
    text = _run(replies, lambda c: _CALLS["beam"](c, usage))
    assert text == "{}"
    assert usage == {"tin": 80, "tout": 13, "calls": 2}


def test_a_locomo_judge_that_gives_up_counts_the_starved_reply() -> None:
    usage = {"tin": 0, "tout": 0, "calls": 0}
    with pytest.raises(httpx.HTTPStatusError):
        _run(
            [_starved(), _status(400)],
            lambda c: locomo_qa.judge_label(
                c, MODEL, "k", category=1, question="q?", gold="g", generated="a", usage=usage
            ),
        )
    assert usage == {"tin": 40, "tout": 10, "calls": 1}
