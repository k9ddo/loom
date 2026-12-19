"""A bench call that fails after a billed reply, a reply starved by reasoning whose
re-send failed, still counts that reply's usage, whether its harness retries the call
or gives up on it."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import httpx
import pytest

from bench import beam, lme_full_context, locomo_qa, longmemeval
from server.llm import traits

MODEL = "a-thinking-judge"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> None:
    traits.reset_for_tests()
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


def test_a_longmemeval_judge_retry_counts_the_starved_reply_before_it() -> None:
    sink: dict[str, int] = {}
    replies = [_starved(), _status(429), _reply("Yes.", "stop", 40, 3)]
    verdict = _run(
        replies,
        lambda c: longmemeval._llm_judge(
            c, "q?", "gold", "answer", MODEL, "k", "multi-session", False, usage_sink=sink
        ),
    )
    assert verdict == ("CORRECT", "Yes.")
    assert sink == {"tin": 80, "tout": 13, "calls": 2}


def test_a_longmemeval_reader_that_gives_up_counts_the_starved_reply() -> None:
    sink: dict[str, int] = {}
    text = _run(
        [_starved(), _status(400)],
        lambda c: longmemeval._llm_synthesize_answer(c, "q?", [], MODEL, "k", usage_sink=sink),
    )
    assert text.startswith("(synthesis error:")
    assert sink == {"tin": 40, "tout": 10, "calls": 1}


def test_a_full_context_reader_that_gives_up_reports_the_starved_reply() -> None:
    item = {
        "question_id": "q1",
        "question_type": "multi-session",
        "question": "q?",
        "answer": "gold",
        "haystack_dates": [],
        "haystack_sessions": [],
    }
    replies = [_starved(), _status(400), _reply("Yes.", "stop", 40, 3)]
    row = _run(
        replies,
        lambda c: lme_full_context.one(c, item, MODEL, MODEL, "k", asyncio.Semaphore(1)),
    )
    assert row["hypothesis"].startswith("(reader error:")
    assert (row["reader_prompt_tokens"], row["reader_completion_tokens"]) == (40, 10)


def test_a_beam_judge_retry_counts_the_starved_reply_before_it() -> None:
    usage = {"tin": 0, "tout": 0, "calls": 0}
    replies = [_starved(), _status(429), _reply("{}", "stop", 40, 3)]
    text = _run(replies, lambda c: beam._judge_chat(c, MODEL, "grade", 300, usage))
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
