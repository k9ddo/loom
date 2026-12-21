"""The assistant's wire shape, pinned in `tests/unit/snapshots/assistant_contract.json`:
`assistant.ask`'s input and output schemas, the chat route's request, response headers,
event order and whole-answer keys, the error fields of each outcome row, and one example
stream per outcome. A change to any of them fails here until the snapshot is regenerated
on purpose, with the changed contract named in the commit:

    LOOM_UPDATE_ASSISTANT_SNAPSHOT=1 .venv/bin/python -m pytest tests/unit/test_assistant_contract.py

The streams are played offline (`run_answer`), with run ids, times and request ids
masked. An SDK reader skips a `loom.*` event it does not know, so a server may add an
event without breaking an older client."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from loom.assistant import _read, _Reading
from starlette.responses import JSONResponse, Response

from server.assistant.app import routes, runtime
from server.assistant.domain import outcomes
from server.auth.jwt import AuthInfo
from server.core.errors import AuthInsufficientError
from server.core.read_envelope import LegCoverage, SourceCoverage, present_coverage
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from tests.unit._assistant_script import Turn, run_answer, whole_response
from tests.unit.clock_fake import ManualClock

SNAPSHOT = Path(__file__).resolve().parent / "snapshots" / "assistant_contract.json"
UPDATE = os.environ.get("LOOM_UPDATE_ASSISTANT_SNAPSHOT") == "1"

# The phases of a stream, in order: each event belongs to one, an event's phase never
# comes before the phase of the event ahead of it, and a phase may be absent or repeat.
# Progress events and the text chunks share a phase: a model turn's own event follows
# its text. An error event may end the stream in any phase.
EVENT_ORDER = [
    ["mirrored"],
    ["loom.step", "loom.context", "loom.tool", "loom.model", "chat.completion.chunk"],
    ["loom.text_done"],
    ["loom.citations"],
    ["[DONE]"],
]
REQUEST = {
    "body": ["messages", "stream"],
    "headers": ["Authorization", "X-Loom-Namespace", "X-Loom-On-Behalf-Of", "X-Request-Id"],
}

CITED = "[doc:handbook/deploys.md § Deploys > Freeze]"
HIT = {
    "source_uri": "handbook/deploys.md",
    "chunk_idx": 2,
    "content": "Deploys freeze from Friday noon until Monday morning.",
    "tags": ["deploys"],
    "namespace": "",
    "section": "Deploys > Freeze",
    "title": "Deploy handbook",
    "source_link": "https://wiki.example.com/handbook/deploys",
    "source_modified_at": "2026-03-02T09:30:00+00:00",
    "synced_from": {"name": "team-wiki", "kind": "wiki", "synced_at": "2026-03-04T06:00:00+00:00"},
}
WIKI = SourceCoverage(name="team-wiki", kind="wiki", state="current")


def _covered(leg: LegCoverage, *sources: SourceCoverage) -> dict[str, Any]:
    empty = not leg.hits
    return present_coverage([leg], sources=sources, empty=empty, view="summary").model_dump(
        mode="json"
    )


def _answering(knowledge: LegCoverage) -> Callable[[str, dict[str, Any]], dict[str, Any]]:
    """Tool answers: a document search finds `HIT` when its leg reports a hit, a memory
    search finds nothing, each with its coverage block."""

    def answer(name: str, _arguments: dict[str, Any]) -> dict[str, Any]:
        if name == "loom_knowledge_search":
            return {
                "results": [HIT] if knowledge.hits else [],
                "coverage": _covered(knowledge, WIKI),
            }
        if name == "loom_memory_search":
            return {
                "results": [],
                "coverage": _covered(LegCoverage(leg="memory", state="searched", hits=0)),
            }
        return {"results": []}

    return answer


def _refused_tool(_name: str, _arguments: dict[str, Any]) -> Response:
    result = {"isError": True, "content": [], "structuredContent": {"code": "INTERNAL_ERROR"}}
    return JSONResponse({"jsonrpc": "2.0", "id": 1, "result": result})


QUESTION = "When do deploys freeze?"
FOUND = LegCoverage(leg="knowledge", state="searched", hits=1)
OUTCOMES = ("ok", "no_answer", "too_broad", "timeout", "error")


def _outcome(name: str) -> dict[str, Any]:
    """`run_answer`'s arguments for an answer that ends with outcome `name`, built for
    each run: the stalled one runs on a clock of its own."""
    return {
        # A supported answer citing a document a search of one source found.
        "ok": {
            "turns": [
                Turn(
                    calls=[("loom_knowledge_search", {"query": "freeze", "sources": ["team-wiki"]})]
                ),
                f"Deploys freeze from Friday noon {CITED}.",
            ],
            "tools_answer": _answering(FOUND),
        },
        # An abstention: what it searched, and a documents leg cut by the fan-out's limit.
        "no_answer": {
            "turns": ["Nothing stored in Loom answers this."],
            "tools_answer": _answering(
                LegCoverage(
                    leg="knowledge",
                    state="partial",
                    reason="fanout_limit",
                    hits=0,
                    namespaces=["acme-archive"],
                )
            ),
        },
        "too_broad": {
            "turns": [
                Turn(calls=[("loom_knowledge_search", {"query": "freeze", "kinds": ["wiki"]})])
            ],
            "tools_answer": _answering(FOUND),
            "assistant_max_steps": 1,
        },
        "timeout": {
            "turns": [Turn(text="ok", stall=30)],
            "tools_answer": _answering(FOUND),
            "assistant_answer_ttl_s": 0.05,
            "clock": ManualClock(t=1000.0),
        },
        "error": {"turns": ["ok"], "tools_answer": _refused_tool},
    }[name]


def _masked(value: Any, key: str = "") -> Any:
    """`value` with what differs between runs masked: run ids, times and durations."""
    if isinstance(value, dict):
        return {k: _masked(v, k) for k, v in value.items() if k != "created"}
    if isinstance(value, list):
        return [_masked(v) for v in value]
    if key in ("id", "run_id") and isinstance(value, str) and value:
        return "<run_id>"
    if key == "ms" or key.endswith("_ms"):
        return 0
    if key.endswith("synced_at") and value:
        return "<time>"
    return value


def _stream(name: str) -> list[Any]:
    with pytest.MonkeyPatch.context() as mp:
        _, events = run_answer(mp, QUESTION, live=True, **_outcome(name))
    return [_masked(e) for e in events]


def _misconfigured() -> dict[str, Any]:
    """The chat route's refusal of a caller who cannot read the namespace, before any
    event: the route's own authorization and the body it answers."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(settings, "assistant_enabled", True)

        async def denied(*_: Any) -> None:
            raise PermissionError("denied")

        mp.setattr(runtime, "check_authorized", denied)
        caller = AuthInfo(
            subject="alice",
            org="acme",
            namespaces=("acme-handbook",),
            roles=(),
            is_service_account=False,
            token_id="t-1",
        )
        with pytest.raises(AuthInsufficientError) as refused:
            asyncio.run(runtime.authorize(caller, "acme", "acme-handbook"))
    answered = routes._answered(refused.value, "<request_id>")
    return {"status": answered.status_code, "headers": answered.headers, "detail": answered.detail}


def _whole() -> tuple[list[str], list[str]]:
    """The keys of a whole chat answer and the headers it answers with."""
    with pytest.MonkeyPatch.context() as mp:
        answer, _ = run_answer(mp, QUESTION, **_outcome("ok"))
    response = whole_response(answer)
    headers = [h for h in response.headers if h.lower() not in ("content-length", "content-type")]
    return sorted(json.loads(response.body)), headers


def _outcome_rows() -> list[dict[str, Any]]:
    """Each row of the outcome table with the (code, reason) pairs it answers; None for
    any code or any reason."""
    when: dict[str, list[list[str | None]]] = {key: [] for key in outcomes.ROWS}
    for (code, reason), key in outcomes._BY_REASON.items():
        when[key].append([code, reason])
    for reason, key in outcomes._ANY_CODE.items():
        when[key].append([None, reason])
    for code, key in outcomes._BY_CODE.items():
        when[key].append([code, None])
    return [
        {
            "row": key,
            "outcome": row.outcome,
            "next_step": row.next_step,
            "retryable": row.retry_helps,
            "category": row.category,
            "when": sorted(when[key], key=lambda pair: [p or "" for p in pair]),
        }
        for key, row in outcomes.ROWS.items()
    ]


def _contract() -> dict[str, Any]:
    op = OPERATIONS_BY_NAME[runtime.ASSISTANT_OP]
    whole_keys, response_headers = _whole()
    return {
        "op": {
            "name": op.name,
            "maturity": op.maturity,
            "idempotent": op.idempotent,
            "required_role": op.required_role.name,
            "input": op.input_model.model_json_schema(),
            "output": op.output_model.model_json_schema(),
        },
        "chat": {
            "path": next(r.path for r in routes.router.routes),  # type: ignore[attr-defined]
            "request": REQUEST,
            "response_headers": [h.title() for h in response_headers],
            "event_order": EVENT_ORDER,
            "whole_keys": whole_keys,
        },
        "outcomes": _outcome_rows(),
        "streams": {
            **{name: _stream(name) for name in OUTCOMES},
            "misconfigured": _misconfigured(),
        },
    }


def _snapshot() -> dict[str, Any]:
    return json.loads(SNAPSHOT.read_text(encoding="utf-8"))


def test_the_wire_matches_the_snapshot() -> None:
    contract = json.loads(json.dumps(_contract(), sort_keys=True))
    if UPDATE:
        SNAPSHOT.write_text(json.dumps(contract, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    assert contract == _snapshot(), (
        "the assistant's wire shape changed: if that was intended, run "
        "LOOM_UPDATE_ASSISTANT_SNAPSHOT=1 .venv/bin/python -m pytest "
        "tests/unit/test_assistant_contract.py and name the change in the commit"
    )


def test_the_chat_request_names_what_the_route_reads() -> None:
    source = inspect.getsource(routes)
    for name in [*REQUEST["headers"][1:], *REQUEST["body"]]:
        assert f'"{name}"' in source, name


def _kind(event: Any) -> str:
    if event == "[DONE]":
        return event
    if "error" in event:
        return "error"
    return "mirrored" if event.get("mirrored") is True else str(event["object"])


def test_event_order_holds_in_every_stream() -> None:
    phase = {
        name: i for i, names in enumerate(_snapshot()["chat"]["event_order"]) for name in names
    }
    streams = _snapshot()["streams"]
    for name in OUTCOMES:
        kinds = [_kind(e) for e in streams[name]]
        failed = kinds[-1] == "error"
        assert ("error" in kinds) is failed and kinds.count("error") <= 1, name
        order = [phase[k] for k in (kinds[:-1] if failed else kinds)]
        assert order == sorted(order), (name, kinds)
        if not failed:
            assert kinds[-2:] == ["loom.citations", "[DONE]"], name


def test_sdk_readers_skip_unknown_events() -> None:
    """The Python SDK's reader over the `ok` stream with an event it does not know put in
    at each place reads the same answer as without it."""
    events = [e for e in _snapshot()["streams"]["ok"] if e != "[DONE]"]
    future = {"object": "loom.future", "id": "x", "choices": [], "usage": {"prompt_tokens": 999}}

    def answer(stream: list[Any]) -> Any:
        reading = _Reading()
        text = [_read(event, reading) for event in stream]
        return reading.answer(), "".join(text)

    plain = answer(events)
    assert plain[0].searched and plain[0].coverage
    for at in range(len(events) + 1):
        assert answer([*events[:at], future, *events[at:]]) == plain, at


def test_an_answer_from_an_older_server_reads_no_searches_and_no_coverage() -> None:
    events = [e for e in _snapshot()["streams"]["ok"] if e != "[DONE]"]
    older = [
        {k: v for k, v in e.items() if k not in ("searched", "coverage")}
        if isinstance(e, dict)
        else e
        for e in events
    ]
    reading = _Reading()
    for event in older:
        _read(event, reading)
    assert (reading.answer().searched, reading.answer().coverage) == ((), None)


def test_outcomes_match_the_table() -> None:
    """Every row of the outcome table is in the snapshot once, and each (code, reason)
    the snapshot gives a row answers with that row."""
    rows = _snapshot()["outcomes"]
    assert [r["row"] for r in rows] == list(outcomes.ROWS)
    for entry in rows:
        row = outcomes.ROWS[entry["row"]]
        assert (row.outcome, row.next_step, row.retry_helps, row.category) == (
            entry["outcome"],
            entry["next_step"],
            entry["retryable"],
            entry["category"],
        )
        for code, reason in entry["when"]:
            got = outcomes.outcome_row(
                code or "ANY_CODE", "any_reason" if reason is None else reason
            )
            assert got is row, (entry["row"], code, reason)
