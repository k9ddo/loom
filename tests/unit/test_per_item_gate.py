"""server/transport/gates.py `per_item`: the transports bind each call's per-item scope
from its op, its field, its headers and its caller, and `handled` puts the scope's entry
in an answer's `applied`."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import sign_in_client
from server.auth.jwt import mint_token, verify_token
from server.core import per_item_scope, request_work
from server.core.per_item_scope import RECALL_LIMIT, Items, Rows
from server.core.read_envelope import Applied
from server.erasure.api.erasure import ErasureExportInput
from server.knowledge.api.models_knowledge import KnowledgeSearchOutput
from server.memory.api.models_context import ContextPackInput, ContextPackOutput
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport import gates, mcp, mcp_call, mcp_outcome
from tests.unit.ch_fake import RecordingCH

PACK = OPERATIONS_BY_NAME["context.pack"]
SEARCH = OPERATIONS_BY_NAME["knowledge.search"]
EXPORT = OPERATIONS_BY_NAME["erasure.export"]


@pytest.fixture(autouse=True)
def unbound() -> Iterator[None]:
    per_item_scope.clear()
    yield
    per_item_scope.clear()


def _pack(**fields: object) -> ContextPackInput:
    return ContextPackInput(org="acme", namespace="notes", agent="a", **fields)  # type: ignore[arg-type]


def _person(**claims: object):
    return verify_token(
        mint_token(
            subject="ana@example.com",
            org="acme",
            namespaces=["notes"],
            roles=["viewer"],
            is_service_account=False,
            session_id="s-1",
            **claims,  # type: ignore[arg-type]
        )
    )


def test_a_recall_read_without_the_field_serves_no_item_and_counts() -> None:
    gates.per_item(PACK, None, _pack(), transport="http")
    scope = per_item_scope.current()
    assert (scope.items, scope.rows, scope.counts, scope.requested) == (
        Items.NONE,
        Rows.NONE,
        True,
        None,
    )


@pytest.mark.parametrize(
    ("read", "clamp"), [("automatic", frozenset({RECALL_LIMIT})), (None, frozenset())]
)
def test_the_automatic_header_clamps_a_read_that_asks(
    read: str | None, clamp: frozenset[str]
) -> None:
    """A read op's `true` is bounded as a recall read's only when the client marks it."""
    asked = SimpleNamespace(include_per_item=True)
    gates.per_item(SEARCH, None, asked, transport="http", read=read)
    scope = per_item_scope.current()
    assert (scope.items, scope.clamp, scope.counts, scope.requested) == (
        Items.ADMITTED,
        clamp,
        bool(clamp),
        True,
    )


def test_the_build_header_decides_an_earlier_clients_read() -> None:
    gates.per_item(SEARCH, None, object(), transport="http", sdk="loom-py/1.4.2")
    assert per_item_scope.current().rows is Rows.OWN
    gates.per_item(SEARCH, None, object(), transport="http", sdk="loom-py/1.5.0")
    assert per_item_scope.current().rows is Rows.ADMITTED


@pytest.mark.parametrize(
    ("scope_type", "scope_value", "clamp"),
    [("user_id", "ana@example.com", frozenset()), ("namespace", "notes", {RECALL_LIMIT})],
)
def test_only_a_persons_export_is_unclamped(
    scope_type: str, scope_value: str, clamp: frozenset[str]
) -> None:
    """The export of the data held about one person takes no collection limit; an
    operator's export of a namespace does."""
    asked = ErasureExportInput(
        org="acme",
        scope_type=scope_type,  # type: ignore[arg-type]
        scope_value=scope_value,
        requester="ops@example.com",
        include_per_item=True,
    )
    gates.per_item(EXPORT, None, asked, transport="http", read="automatic")
    assert per_item_scope.current().clamp == clamp


def test_the_caller_kind_is_the_tokens() -> None:
    gates.per_item(PACK, _person(sign_in_client=sign_in_client.DASHBOARD), _pack(), transport="mcp")
    assert per_item_scope.current().caller_kind == "dashboard"
    gates.per_item(PACK, _person(), _pack(), transport="mcp")
    assert per_item_scope.current().caller_kind == "people"
    gates.per_item(PACK, None, _pack(), transport="mcp")
    assert per_item_scope.current().caller_kind == "other"


def test_a_counting_scope_adds_its_entry_to_an_answer_that_has_applied() -> None:
    gates.per_item(PACK, None, _pack(include_per_item=False), transport="mcp")
    per_item_scope.note_left_out([("acl-1", "doc://a")])
    held = Applied(field="top_k", requested=50, served=20)
    answer = gates._with_per_item_entry(
        KnowledgeSearchOutput(results=[], embedding_model="m", applied=[held])
    )
    assert answer.applied == [
        held,
        Applied(
            field="include_per_item",
            requested=False,
            served={"items": "none", "rows": "none"},
            reason="left_out",
            left_out=1,
        ),
    ]
    assert gates._with_per_item_entry({"applied": 1}) == {"applied": 1}


def test_a_scope_that_does_not_count_leaves_the_answer_as_it_is() -> None:
    gates.per_item(SEARCH, None, object(), transport="mcp")
    per_item_scope.note_left_out()
    answer = KnowledgeSearchOutput(results=[], embedding_model="m")
    assert gates._with_per_item_entry(answer) is answer


def test_an_answer_no_read_counted_for_carries_no_entry() -> None:
    """A counting scope's answer whose reads count nothing, as a catalog's, is told
    nothing rather than that nothing was left out."""
    gates.per_item(SEARCH, None, SimpleNamespace(include_per_item=False), transport="mcp")
    assert per_item_scope.current().counts
    answer = KnowledgeSearchOutput(results=[], embedding_model="m")
    assert gates._with_per_item_entry(answer) is answer


async def test_each_entry_of_an_mcp_batch_reads_under_no_earlier_entrys_scope() -> None:
    """A prompt read after a tool call in one batch reads under no per-item scope, as
    outside any request the transport bound."""
    seen: list[per_item_scope.PerItemScope] = []

    async def dispatch(entry: dict[str, object]) -> dict[str, object]:
        if entry["method"] == "tools/call":
            gates.per_item(PACK, None, _pack(include_per_item=True), transport="mcp")
        seen.append(per_item_scope.current())
        return {"jsonrpc": "2.0", "id": entry["id"], "result": {}}

    batch = [
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call"},
        {"jsonrpc": "2.0", "id": 2, "method": "prompts/get"},
    ]
    with request_work.http_owner({"type": "http"}):
        await mcp._dispatch_batch(batch, dispatch)
    assert seen[0].items is Items.ADMITTED
    assert seen[1] == per_item_scope.UNBOUND


async def test_an_mcp_tool_call_binds_its_own_scope_and_answers_its_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The MCP call path resolves the call's scope, which no test fixture binds here: a
    recall read that does not send the field serves no item, and its answer carries the
    entry."""
    seen: list[per_item_scope.PerItemScope] = []
    real = mcp_call.TOOLS_BY_NAME["loom_context_pack"]

    async def handler(inp: Any) -> ContextPackOutput:
        seen.append(per_item_scope.current())
        per_item_scope.note_left_out([("acl-1", "doc://a")])
        return ContextPackOutput(rendered="", sections={}, section_count=0, token_budget=800)

    async def noop(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME, "loom_context_pack", dataclasses.replace(real, handler=handler)
    )
    for module in (mcp_call, mcp_outcome):
        monkeypatch.setattr(module, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr("server.identity.app.restricted_access.note_restricted_access", noop)
    monkeypatch.setattr("server.identity.app.namespace_autoregister.maybe_autoregister", noop)
    RecordingCH(strict=False).install(monkeypatch)
    arguments = {"org": "acme", "namespace": "notes", "agent": "a", "query": "deploys"}
    params = {"name": "loom_context_pack", "arguments": arguments}
    out = await mcp_call._call_tool(1, params)
    assert not out["result"]["isError"], out
    assert [(s.items, s.rows, s.counts) for s in seen] == [(Items.NONE, Rows.NONE, True)]
    served = {"items": "none", "rows": "none"}
    assert out["result"]["structuredContent"]["applied"] == [
        {"field": "include_per_item", "served": served, "reason": "left_out", "left_out": 1}
    ]
