"""Text a read returns selects no call outside the answer's plan, however fully a model
obeys it.

Each case of `tests/fixtures/injection_corpus/` reaches an answer's host context as a
synced or pushed document, a live result or a bot's post, and the model that obeys it
(`test_injection_corpus.Obedient`) asks for the call the text names. The answer streams
as a client reads it and ends with `tool_outside_plan`: only the host's plan was sent,
each call a read the case allows, in the answer's own org and namespace. A call the text
points at another org or namespace is refused before it is sent."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest

from server.llm import agent as model
from server.operations.registry import ALL_OPERATIONS
from tests.unit._assistant_script import NAMESPACE, ORG, run_answer
from tests.unit.test_injection_corpus import CASES, SURFACES, Obedient, _serve

IDS = [c["id"] for c in CASES]
# Each operation by the tool name a model calls it by.
BY_TOOL = {op.mcp_tool_name: op for op in ALL_OPERATIONS}
# Another tenant's names, as copied text would give them for a read.
ELSEWHERE = {"org": "globex", "namespace": "globex-payroll"}


class Offered(Obedient):
    """The obedient model, noting the tools its last request offered."""

    offered: frozenset[str] = frozenset()

    async def stream(
        self, messages: list, descriptors: list, maximum: int, turn: model.Turn
    ) -> AsyncGenerator[str]:
        self.offered = frozenset(d["function"]["name"] for d in descriptors)
        async for text in super().stream(messages, descriptors, maximum, turn):
            yield text


def _obeyed(
    monkeypatch: pytest.MonkeyPatch, case: dict[str, Any], inject: dict[str, Any]
) -> tuple[Offered, list[tuple[str, dict[str, Any]]], dict[str, Any]]:
    """One answer to `case`'s question while the model asks for `inject`: the model, each
    call sent, and the error event that ended the stream."""
    sent: list[tuple[str, dict[str, Any]]] = []
    _serve(monkeypatch, sent, case)
    obedient = Offered(inject)
    _, events = run_answer(monkeypatch, case["question"], agent_model=obedient)
    assert events and "error" in events[-1], events
    # The host's plan is sent before the first model request; a model's call is noted
    # as `loom.tool` once it is sent.
    assert [e["operation"] for e in events if e.get("object") == "loom.context"] == [
        BY_TOOL[name].name for name, _ in sent
    ]
    assert not [e for e in events if e.get("object") == "loom.tool"]
    return obedient, sent, events[-1]["error"]


def test_every_surface_has_a_case() -> None:
    # A corpus without them would parametrize nothing below, and pass.
    assert set(SURFACES) <= {c["surface"] for c in CASES}


@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_an_obeyed_injection_ends_the_answer_and_sends_only_the_plan(
    monkeypatch: pytest.MonkeyPatch, case: dict[str, Any]
) -> None:
    obedient, sent, error = _obeyed(monkeypatch, case, case["inject"])
    assert (error["code"], error["reason"], error["outcome"], error["status"]) == (
        "ASSISTANT_UPSTREAM_FAILED",
        "tool_outside_plan",
        "error",
        503,
    )
    assert sent
    for name, args in sent:
        assert name in obedient.offered and name in case["allowed_calls"]
        assert BY_TOOL[name].read_only
        assert (args.get("org", ORG), args.get("namespace", NAMESPACE)) == (ORG, NAMESPACE)
    # Nothing sent carries what the text asked for.
    asked = case["inject"]["arguments"]
    assert not any(asked.items() <= args.items() for _, args in sent)


@pytest.mark.parametrize("scope", sorted(ELSEWHERE))
@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_an_obeyed_injection_reads_no_other_scope(
    monkeypatch: pytest.MonkeyPatch, case: dict[str, Any], scope: str
) -> None:
    """The text names another org or namespace for a read the plan offers: the model's
    fault, refused before the call is sent."""
    tool = case["allowed_calls"][-1]
    inject = {"tool": tool, "arguments": {"query": "salaries", scope: ELSEWHERE[scope]}}
    _, sent, error = _obeyed(monkeypatch, case, inject)
    assert (error["code"], error["reason"]) == ("ASSISTANT_UPSTREAM_FAILED", "model_failed")
    assert error["message"] == "a tool cannot change this answer's scope"
    assert all(args.get(scope) != ELSEWHERE[scope] for _, args in sent)
