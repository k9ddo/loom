"""A read's continuation rendered for the connection that asked: the op on HTTP, the
listed tool or `loom_op` on MCP, and nothing for a call the connection cannot reach.
Every continuation in a reply, at the places its op's output model declares, is rendered
for the listing of the connection the reply goes to, and nothing else of the reply is
read."""

from __future__ import annotations

import asyncio
import functools
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from server.core.read_envelope import NextCall
from server.operations.registry import OPERATIONS_BY_NAME
from server.operations.toolsets import _MCP_HIDDEN_OPS, MCP_TOOLSETS
from server.transport import mcp_op, next_render
from server.transport.mcp_op import LOOM_OP_TOOL_NAME
from server.transport.mcp_tools import _tools_descriptor, listed_tool_names
from server.transport.next_render import (
    Listing,
    continuation_places,
    mcp_listing,
    render_next,
    render_nexts,
)

SEARCH = NextCall(op="search.query", arguments={"page": "page/abc@20"})
HTTP = Listing(transport="http", tools=frozenset(), writes=True)
CORE = Listing(transport="mcp", tools=frozenset(listed_tool_names("core")), writes=True)


def test_http_names_the_op() -> None:
    assert render_next(SEARCH, HTTP) == {"op": "search.query", "arguments": {"page": "page/abc@20"}}


def test_a_listed_tool_is_named_from_the_registry() -> None:
    """The tool comes from the op: a call cannot name one."""
    assert "loom_search" in CORE.tools
    expected = {"tool": "loom_search", "arguments": {"page": "page/abc@20"}}
    assert render_next(SEARCH, CORE) == expected
    with pytest.raises(ValidationError):
        NextCall.model_validate({"tool": "loom_memory_delete", "op": "search.query"})


def test_an_unlisted_op_routes_through_loom_op() -> None:
    call = NextCall(op="memory.related", arguments={"memory_key": "deploy_day"})
    assert "loom_memory_related" not in CORE.tools
    assert render_next(call, CORE) == {
        "tool": LOOM_OP_TOOL_NAME,
        "arguments": {"op": "memory.related", "arguments": {"memory_key": "deploy_day"}},
    }


def test_a_write_on_a_read_only_listing_renders_nothing() -> None:
    read_only = Listing(transport="mcp", tools=frozenset({LOOM_OP_TOOL_NAME}), writes=False)
    assert render_next(NextCall(op="memory.pin", arguments={}), read_only) is None
    assert render_next(NextCall(op="memory.related"), read_only) is not None


def test_a_listing_without_the_tool_or_loom_op_renders_nothing() -> None:
    bare = Listing(transport="mcp", tools=frozenset({"loom_memory_get"}), writes=True)
    assert render_next(SEARCH, bare) is None


def test_a_hidden_op_renders_only_as_a_tool_the_listing_shows() -> None:
    """`loom_op` routes no hidden op, so a listing without its tool renders nothing; one
    that shows the tool calls it, as the assistant toolset calls `memory.search`."""
    hidden = sorted(_MCP_HIDDEN_OPS)[0]
    tool = OPERATIONS_BY_NAME[hidden].mcp_tool_name
    routed = Listing(transport="mcp", tools=frozenset({LOOM_OP_TOOL_NAME}), writes=True)
    assert render_next(NextCall(op=hidden), routed) is None
    shown = Listing(transport="mcp", tools=frozenset({LOOM_OP_TOOL_NAME, tool}), writes=True)
    assert render_next(NextCall(op=hidden), shown) == {"tool": tool, "arguments": {}}
    assert render_next(NextCall(op=hidden), HTTP) == {"op": hidden, "arguments": {}}


def test_an_unknown_op_renders_nothing() -> None:
    assert render_next(NextCall(op="memory.nonexistent"), HTTP) is None
    assert render_next(NextCall(op="memory.nonexistent"), CORE) is None


def test_continuations_sit_where_the_output_models_declare_them() -> None:
    """Fails when an op whose output model types a field as a `NextCall` (a document hit's
    `next`, a cut's `next` and `next_live`, a document page's cut, a catalogue page's
    `next`, the memory section's cut, a live call's cut, a source page's `next`) is not
    rendered there, when `loom_search`'s knowledge section, whose answer is a
    `knowledge.search` answer, is not, when its memory hits' typed dict is not walked to a
    decision quote's `next`, when a catalogue hit's `next` is not, or when an answer that
    declares none (a task's, a write's) is walked at all."""
    hit = {"results": {"next": {}}}
    cut = {"cut": {"next": {}, "next_live": {}}}
    assert continuation_places("knowledge.search") == hit
    assert continuation_places("knowledge.get") == cut
    assert continuation_places("knowledge.catalog") == {**cut, "next": {}}
    assert continuation_places("live.query") == {**cut, "calls": cut}
    assert continuation_places("knowledge.source.list_org") == {**cut, "next": {}}
    assert continuation_places("search.query") == {
        "memory": {"results": {"quote": {"next": {}}}, "cut": {"next": {}, "next_live": {}}},
        "knowledge": hit,
        "catalog": hit,
    }
    assert continuation_places("task.pull") == continuation_places("memory.set") == {}


def test_every_ops_output_is_walked_and_only_these_hold_continuations() -> None:
    """Fails when an op's output model or typed dict holds an annotation the walk cannot
    resolve, which would fail that op's first MCP reply instead of this test, or when an
    op other than these gains or loses a continuation place."""
    places = {name: continuation_places(name) for name in OPERATIONS_BY_NAME}
    held = {name for name, at in places.items() if at}
    assert held == {
        "knowledge.catalog",
        "knowledge.get",
        "knowledge.search",
        "knowledge.source.list_org",
        "live.query",
        "search.query",
    }


def test_a_section_whose_op_declares_no_continuation_is_no_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a section holding an answer that declares no continuation is kept as an
    empty tree, which marks a continuation: the whole section would be rendered as a call."""
    monkeypatch.setattr(next_render, "_SECTIONS", {"search.query": {"knowledge": "task.pull"}})
    continuation_places.cache_clear()
    try:
        assert "knowledge" not in continuation_places("search.query")
    finally:
        continuation_places.cache_clear()


def _no_listing() -> Listing:
    raise AssertionError("a reply without a continuation asked for a listing")


class _Plan(BaseModel):
    steps: list[NextCall] = []
    then: NextCall | None = None


def test_a_list_of_continuations_renders_each_call() -> None:
    """Fails when a field typed as a list of `NextCall` is no continuation place, or when
    its calls go out as the op answered them: each is rendered for the listing, one the
    listing cannot reach is left out, and an empty list is served as it is."""
    places = next_render._model_places(_Plan, frozenset())
    assert places == {"steps": {}, "then": {}}
    listing = mcp_listing("readonly", None)
    get = {"op": "knowledge.get", "arguments": {"source_uri": "doc://a"}}
    reply = {"steps": [get, {"op": "memory.pin"}], "then": None}
    rendered = render_next(NextCall(**get), listing)
    assert rendered is not None
    assert render_nexts(reply, places, lambda: listing) == {"steps": [rendered], "then": None}
    assert reply["steps"] == [get, {"op": "memory.pin"}]
    empty = {"steps": [], "then": None}
    assert render_nexts(empty, places, _no_listing) is empty


def test_json_a_caller_wrote_is_served_as_written() -> None:
    """Fails when a task's brief or outcome, JSON its poster wrote, is rewritten, dropped
    or read for continuations: an op no build serves, a list where an op name goes and a
    real op's call under `next` all stay as written, and no listing is asked for."""
    brief = {
        "steps": [{"next": {"op": ["x"]}}, {"next": {"op": "deploy"}}],
        "after": {"next": {"op": "knowledge.get", "arguments": {"source_uri": "doc://a"}}},
        "next_live": {"op": "memory.pin"},
    }
    reply = {"tasks": [{"task_id": "t-1", "brief": brief, "outcome": {"next": {"op": "x"}}}]}
    assert render_nexts(reply, continuation_places("task.pull"), _no_listing) is reply
    assert reply["tasks"][0]["brief"] == brief


# The places of a reply that holds a continuation at each depth replies hold them: a
# hit's, a cut's and a live cut's.
PLACES = {"results": {"next": {}}, "cut": {"next": {}, "next_live": {}}}
# One continuation of each read a reply names. `memory.search` is hidden from every
# listing but the assistant's, which shows its tool.
CONTINUED = ("knowledge.get", "search.query", "knowledge.search", "context.fetch", "memory.search")


def _reply(op: str) -> dict[str, Any]:
    call = {"op": op, "arguments": {"source_uri": "doc://a", "namespace": "team"}}
    return {
        "results": [{"source_uri": "doc://a", "next": call}],
        "cut": {"reason": "reply_budget", "dropped": 3, "next": call, "next_live": call},
    }


@functools.cache
def _shown(toolset: str) -> frozenset[str]:
    """The tool names `tools/list` on `toolset` shows."""
    return frozenset(d["name"] for d in asyncio.run(_tools_descriptor(toolset=toolset)))


@pytest.mark.parametrize("toolset", MCP_TOOLSETS)
@pytest.mark.parametrize("op", CONTINUED)
def test_every_continuation_names_a_tool_the_listing_shows(toolset: str, op: str) -> None:
    """Fails when a continuation in a reply on `toolset` names a tool its `tools/list`
    does not show, names `loom_op` where the op's own tool is shown, or is dropped while
    the connection can call its op. A dropped one leaves its cut's counts."""
    shown = _shown(toolset)
    listing = mcp_listing(toolset, None)
    reply = render_nexts(_reply(op), PLACES, lambda: listing)
    rendered = [reply["results"][0].get("next"), reply["cut"].get("next")]
    rendered.append(reply["cut"].get("next_live"))
    target = OPERATIONS_BY_NAME[op]
    routed = LOOM_OP_TOOL_NAME in shown and not mcp_op.is_hidden(op)
    if target.mcp_tool_name in shown:
        expected = [target.mcp_tool_name] * 3
    elif routed and (target.read_only or listing.writes):
        expected = [LOOM_OP_TOOL_NAME] * 3
    else:
        assert rendered == [None, None, None]
        assert reply["cut"] == {"reason": "reply_budget", "dropped": 3}
        return
    assert [call["tool"] for call in rendered] == expected
    if expected[0] == LOOM_OP_TOOL_NAME:
        assert all(call["arguments"]["op"] == op for call in rendered)


def test_the_assistant_calls_a_memory_search_continuation_by_its_tool() -> None:
    """The assistant toolset shows `memory.search`, which every other listing hides: a
    continuation for it is rendered there, and dropped on a listing that hides it."""
    tool = OPERATIONS_BY_NAME["memory.search"].mcp_tool_name
    assert tool in _shown("assistant") and tool not in _shown("core")
    reply = _reply("memory.search")
    on_assistant = render_nexts(reply, PLACES, lambda: mcp_listing("assistant", None))
    assert on_assistant["cut"]["next"]["tool"] == tool
    on_core = render_nexts(reply, PLACES, lambda: mcp_listing("core", None))
    assert "next" not in on_core["cut"]


@pytest.mark.parametrize("toolset", MCP_TOOLSETS)
def test_a_decision_quotes_read_names_a_tool_the_listing_shows(toolset: str) -> None:
    """Fails when the read of a decision hit's quoted document, in `loom_search`'s memory
    section, goes out as the op answered it, or names a tool `tools/list` on `toolset`
    does not show: it is `knowledge.get`'s own tool, `loom_op` routing it, or dropped
    with the rest of the quote kept."""
    read = {"op": "knowledge.get", "arguments": {"source_uri": "doc://a", "namespace": "team"}}
    quote = {"speaker": "Ben", "next": read}
    reply = {"memory": {"results": [{"memory_key": "ship-day", "quote": quote}]}}
    listing = mcp_listing(toolset, None)
    out = render_nexts(reply, continuation_places("search.query"), lambda: listing)
    served = out["memory"]["results"][0]["quote"]
    shown, tool = _shown(toolset), OPERATIONS_BY_NAME["knowledge.get"].mcp_tool_name
    assert reply["memory"]["results"][0]["quote"] == quote
    if tool in shown:
        assert served == {"speaker": "Ben", "next": {"tool": tool, "arguments": read["arguments"]}}
    elif LOOM_OP_TOOL_NAME in shown:
        expected = {"op": "knowledge.get", "arguments": read["arguments"]}
        assert served["next"] == {"tool": LOOM_OP_TOOL_NAME, "arguments": expected}
    else:
        assert served == {"speaker": "Ben"}


def test_a_write_continuation_on_a_read_only_listing_is_dropped() -> None:
    listing = mcp_listing("readonly", None)
    assert not listing.writes
    pin = {"cut": {"reason": "reply_budget", "next": {"op": "memory.pin"}}}
    assert render_nexts(pin, PLACES, lambda: listing) == {"cut": {"reason": "reply_budget"}}


def test_only_the_path_to_a_continuation_is_copied() -> None:
    """The handler's answer keeps its continuations (HTTP, the ledger and the
    idempotency store read it), a subtree without one is shared rather than copied, and a
    call `lean` left without its empty `arguments` renders with none."""
    plain = {"title": "Rota", "tags": ["a", "b"]}
    reply = {"results": [{"next": {"op": "memory.related"}}, plain], "meta": {"total": 2}}
    out = render_nexts(reply, PLACES, lambda: mcp_listing("core", None))
    assert reply["results"][0] == {"next": {"op": "memory.related"}}
    assert out["results"][0]["next"] == {
        "tool": LOOM_OP_TOOL_NAME,
        "arguments": {"op": "memory.related", "arguments": {}},
    }
    assert out is not reply and out["results"] is not reply["results"]
    assert out["results"][1] is plain and out["meta"] is reply["meta"]


def test_a_reply_without_a_continuation_asks_for_no_listing() -> None:
    """A hit with no `next`, a cut nulled by a nesting cut and a section the places do not
    name are returned as they are."""
    reply = {"results": [{"title": "Rota"}], "cut": None, "memory": {"next": {"op": "x"}}}
    assert render_nexts(reply, PLACES, _no_listing) is reply


def test_a_place_without_a_dumped_call_is_served_as_it_is() -> None:
    """Fails when a value at a continuation's place that names no op is read as a call,
    which raised `KeyError` after the handler ran."""
    reply = {"results": [{"next": {"title": "Rota"}}, {"next": {"op": ["x"]}}]}
    assert render_nexts(reply, PLACES, _no_listing) is reply


def test_the_listing_is_asked_once_per_reply() -> None:
    asked: list[Listing] = []

    def listing() -> Listing:
        asked.append(mcp_listing("core", None))
        return asked[-1]

    render_nexts(_reply("knowledge.get"), PLACES, listing)
    assert len(asked) == 1
