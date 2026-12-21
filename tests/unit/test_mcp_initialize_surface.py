"""MCP session-layer surface: tool annotations, initialize instructions,
server-assigned `Mcp-Session-Id`, and description integrity.

Covers the registry-derived ToolAnnotations (no per-tool hand lists — new
ops must inherit correct hints), the primer delivered once via the
`initialize` result's `instructions` field (replacing the per-tool
"Default Loom workspace" preamble), the server-issued session id that the
session→agent provenance cache is keyed on, the loom_search outputSchema
matching what structuredContent actually returns, and a ghost-op detector
over the curated descriptions.

Hermetic: CH-touching helpers are monkeypatched; the FastAPI endpoint is
exercised in-process via TestClient.
"""

from __future__ import annotations

import asyncio
import dataclasses
import re
from typing import Any
from unittest import mock

import pytest

import server.transport.mcp as mcp
import server.transport.mcp_call as mcp_call
import server.transport.mcp_outcome as mcp_outcome
from server.auth.jwt import AuthInfo
from server.operations import toolsets
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport import mcp_config, mcp_primer, mcp_tools
from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS
from server.transport.mcp_runs import caller_session
from tests.unit._mcp_request import handle_request
from tests.unit._search_plan import SEARCHED

# ---- Tool annotations (derived from registry metadata) ----


def test_annotations_read_only_for_viewer_idempotent_ops() -> None:
    for name in (
        "memory.get",
        "memory.search",
        "memory.list",
        "memory.timeline",
        "memory.search_trace",
        "facts.traverse",
    ):
        ann = mcp_tools._tool_annotations(OPERATIONS_BY_NAME[name])
        assert ann["readOnlyHint"] is True, name
        assert ann["destructiveHint"] is False, name
        assert ann["idempotentHint"] is True, name


def test_annotations_destructive_for_delete_and_erasure_ops() -> None:
    for name in (
        "memory.delete",
        "memory.clear",
        "extraction_policy.clear",
        "profile_schema.clear",
        "knowledge.delete",
        "erasure.request",
        "working_memory.delete",
        "memory.redact",
    ):
        ann = mcp_tools._tool_annotations(OPERATIONS_BY_NAME[name])
        assert ann["readOnlyHint"] is False, name
        assert ann["destructiveHint"] is True, name


async def test_a_resolve_that_tombstones_is_listed_as_destructive() -> None:
    # No word of `conflicts.resolve` says delete, and `revise` and `contract` tombstone
    # the side that loses: the op is marked, so a client asks before it runs the tool.
    assert OPERATIONS_BY_NAME["conflicts.resolve"].destructive
    listed = {d["name"]: d for d in await mcp._tools_descriptor(toolset="all")}
    assert listed["loom_conflicts_resolve"]["annotations"] == {
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": True,
    }
    # The mark never makes a read destructive, and the queue's read stays a read.
    marked_read = dataclasses.replace(OPERATIONS_BY_NAME["memory.get"], destructive=True)
    assert mcp_tools._tool_annotations(marked_read)["destructiveHint"] is False
    assert listed["loom_conflicts_list"]["annotations"]["readOnlyHint"] is True


def test_annotations_erasure_reads_are_not_destructive() -> None:
    # Read-shaped verbs in the erasure group report on erasure; they
    # must not carry the destructive hint.
    assert (
        mcp_tools._tool_annotations(OPERATIONS_BY_NAME["erasure.export"])["destructiveHint"]
        is False
    )
    assert (
        mcp_tools._tool_annotations(OPERATIONS_BY_NAME["erasure.status"])["destructiveHint"]
        is False
    )


def test_annotations_plain_writes_are_neither_read_only_nor_destructive() -> None:
    ann = mcp_tools._tool_annotations(OPERATIONS_BY_NAME["memory.set"])
    assert ann == {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True}


def test_annotations_idempotent_hint_tracks_registry() -> None:
    assert (
        mcp_tools._tool_annotations(OPERATIONS_BY_NAME["memory.touch"])["idempotentHint"] is False
    )
    assert mcp_tools._tool_annotations(OPERATIONS_BY_NAME["memory.get"])["idempotentHint"] is True


async def test_tools_list_carries_annotations_everywhere() -> None:
    descriptors = await mcp._tools_descriptor()
    for d in descriptors:
        ann = d.get("annotations")
        assert isinstance(ann, dict), d["name"]
        assert set(ann) >= {"readOnlyHint", "destructiveHint", "idempotentHint"}, d["name"]
    by_name = {d["name"]: d for d in descriptors}
    # Synthetic tools are pure reads.
    assert by_name["loom_search"]["annotations"]["readOnlyHint"] is True
    assert by_name["loom_activate"]["annotations"]["readOnlyHint"] is True


# ---- Core toolset: the Refuse verb is in-band ----


def test_blacklist_add_is_core_and_not_hidden() -> None:
    assert "blacklist.add" in toolsets._MCP_CORE_OPS
    assert "blacklist.add" not in toolsets._MCP_HIDDEN_OPS
    # Management/list surfaces stay off the chat surface.
    assert "blacklist.list" in toolsets._MCP_HIDDEN_OPS
    assert "blacklist.remove" in toolsets._MCP_HIDDEN_OPS


async def test_blacklist_add_visible_in_default_tools_list(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "mcp_toolset", "core", raising=False)
    names = {d["name"] for d in await mcp._tools_descriptor()}
    assert "loom_blacklist_add" in names


# ---- Workspace preamble moved to initialize.instructions ----


async def test_descriptions_do_not_repeat_workspace_preamble() -> None:
    descriptors = await mcp._tools_descriptor()
    for d in descriptors:
        assert "Default Loom workspace" not in d["description"], d["name"]


def test_initialize_instructions_gate_profile_on_auth(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []

    def _rules(toolset: Any, defaults: Any) -> str:
        return "PRIMER"

    async def _profile(auth: Any, defaults: Any) -> str:
        seen.append(auth)
        return "\n\nPROFILE"

    async def _ctx(auth: Any, defaults: Any = None) -> str:
        return "\n\nWORKSPACE-CTX"

    async def _no_defaults(*a: Any, **k: Any) -> None:
        return None

    monkeypatch.setattr(mcp_primer, "_initialize_rules", _rules)
    monkeypatch.setattr(mcp_primer, "_profile_section", _profile)
    monkeypatch.setattr(mcp_primer, "_caller_default_context", _ctx)
    monkeypatch.setattr(mcp_primer, "_caller_defaults", _no_defaults)

    # Anonymous initialize (discovery_only/open modes) must not inline profile content.
    assert asyncio.run(mcp._initialize_instructions(None)) == "PRIMER\n\nWORKSPACE-CTX"
    assert seen == []

    token = object()
    out = asyncio.run(mcp._initialize_instructions(token))
    assert out == "PRIMER\n\nWORKSPACE-CTX\n\nPROFILE"
    assert seen == [token]


def test_initialize_result_carries_instructions(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _instr(
        auth: Any,
        toolset: str | None = None,
        *,
        schema_profile: str | None = None,
        client_name: str | None = None,
    ) -> str:
        return "SESSION-START-PRIMER"

    monkeypatch.setattr(mcp, "_initialize_instructions", _instr)
    resp = asyncio.run(
        handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            auth=None,
        )
    )
    result = resp["result"]
    assert result["instructions"] == "SESSION-START-PRIMER"
    # The handshake contract is otherwise unchanged.
    assert result["protocolVersion"] == mcp_config.MCP_PROTOCOL_VERSION
    assert "tools" in result["capabilities"]


def test_startup_instructions_name_the_agent_the_session_writes_as(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`initialize` and `server/discover` report the agent the server fills in from
    the client's name, and read the mentor hint for it, not for the default an
    unnamed client gets."""
    from server.transport.mcp_identity import _client_name_to_agent

    async def _defaults(auth: Any, client_name: str | None = None, **_: Any) -> dict[str, Any]:
        return {"org": "o", "namespace": "ns", "agent": _client_name_to_agent(client_name)}

    async def _no_profile(*a: Any, **k: Any) -> str:
        return ""

    async def _mentor(auth: Any, defaults: Any, toolset: Any) -> str:
        return f"\n\nMENTOR-FOR {defaults['agent']}"

    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_primer, "_profile_section", _no_profile)
    monkeypatch.setattr(mcp_primer, "_mentor_line", _mentor)

    def instructions(method: str, client_name: str | None) -> str:
        resp = asyncio.run(
            handle_request(
                {"jsonrpc": "2.0", "id": 1, "method": method, "params": {}},
                auth=object(),
                client_name=client_name,
            )
        )
        return resp["result"]["instructions"]

    for method in ("initialize", "server/discover"):
        named = instructions(method, "claude-code")
        assert "agent=`claude-code`" in named and "MENTOR-FOR claude-code" in named, method
        default = _client_name_to_agent(None)
        assert f"agent=`{default}`" in instructions(method, None), method


def test_initialize_survives_instructions_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _boom(
        auth: Any,
        toolset: str | None = None,
        *,
        schema_profile: str | None = None,
        client_name: str | None = None,
    ) -> str:
        raise RuntimeError("CH down")

    monkeypatch.setattr(mcp, "_initialize_instructions", _boom)
    resp = asyncio.run(
        handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            auth=None,
        )
    )
    result = resp["result"]
    assert "instructions" not in result
    assert result["serverInfo"]["name"] == "loom"


def test_initialize_with_profile_leaves_a_ledger_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """An authenticated handshake inlines the profile, so it
    records one `mcp.initialize` agent_events row for the caller's default
    workspace; an anonymous one (no profile) records nothing."""

    async def _instr(
        auth: Any,
        toolset: str | None = None,
        *,
        schema_profile: str | None = None,
        client_name: str | None = None,
    ) -> str:
        return "PRIMER-WITH-PROFILE"

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": client_name or "x"}

    emitted: list[dict[str, Any]] = []
    monkeypatch.setattr(mcp, "_initialize_instructions", _instr)
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_call, "_emit_mcp_event", lambda **kw: emitted.append(kw))
    monkeypatch.setattr(mcp_outcome, "_emit_mcp_event", lambda **kw: emitted.append(kw))
    monkeypatch.setattr(mcp_primer, "_emit_mcp_event", lambda **kw: emitted.append(kw))

    asyncio.run(
        handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            auth=object(),
            client_name="cursor",
        )
    )
    assert [e["op_name"] for e in emitted] == [mcp_primer.INITIALIZE_OP]
    assert emitted[0]["raw_args"] == {"org": "o", "namespace": "ns", "agent": "cursor"}
    assert emitted[0]["success"] is True

    emitted.clear()
    asyncio.run(
        handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            auth=None,
        )
    )
    assert emitted == []
    # a plugin connection in code mode inlines no profile: no profile read
    asyncio.run(
        handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            auth=object(),
            toolset="coding",
            schema_profile="plugin-code",
        )
    )
    assert emitted == []


def test_initialize_survives_ledger_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _instr(
        auth: Any,
        toolset: str | None = None,
        *,
        schema_profile: str | None = None,
        client_name: str | None = None,
    ) -> str:
        return "PRIMER"

    async def _boom(auth: Any, client_name: str | None = None) -> dict[str, str]:
        raise RuntimeError("ledger down")

    monkeypatch.setattr(mcp, "_initialize_instructions", _instr)
    monkeypatch.setattr(mcp_call, "_caller_defaults", _boom)
    monkeypatch.setattr(mcp_primer, "_caller_defaults", _boom)
    resp = asyncio.run(
        handle_request(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            auth=object(),
        )
    )
    assert resp["result"]["instructions"] == "PRIMER"


# ---- Server-assigned Mcp-Session-Id ----


@pytest.fixture()
def _mcp_client(monkeypatch: pytest.MonkeyPatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.settings import settings

    # Open auth mode so the handshake needs no bearer; instructions are
    # stubbed so no CH/profile render happens.
    monkeypatch.setattr(settings, "identity_provider", "single-user", raising=False)

    async def _instr(
        auth: Any,
        toolset: str | None = None,
        *,
        schema_profile: str | None = None,
        client_name: str | None = None,
    ) -> str:
        return ""

    monkeypatch.setattr(mcp, "_initialize_instructions", _instr)
    app = FastAPI()
    mcp.attach(app)
    return TestClient(app)


def test_initialize_issues_session_id_and_caches_client(_mcp_client) -> None:
    resp = _mcp_client.post(
        "/mcp",
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2025-11-25", "clientInfo": {"name": "Cursor"}},
        },
    )
    assert resp.status_code == 200
    sid = resp.headers.get("mcp-session-id")
    assert sid, "initialize must issue a server-assigned Mcp-Session-Id"
    try:
        # The provenance cache is keyed on the ISSUED id, so later POSTs
        # echoing the header resolve to the right client.
        assert mcp._MCP_AGENT_BY_SESSION.get(caller_session(None, sid)) == "cursor"
        # The id itself names the client, for the workers
        # whose cache never saw this initialize.
        assert sid.endswith(".cursor")
    finally:
        mcp._MCP_AGENT_BY_SESSION.pop(caller_session(None, sid), None)


def test_a_session_end_drops_its_cached_client(_mcp_client, monkeypatch) -> None:
    async def _closed(*_a: Any) -> bool:
        return False

    monkeypatch.setattr(mcp._mcp_runs, "close_session", _closed)
    resp = _mcp_client.post(
        "/mcp",
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2025-11-25", "clientInfo": {"name": "Cursor"}},
        },
    )
    sid = resp.headers["mcp-session-id"]
    assert caller_session(None, sid) in mcp._MCP_AGENT_BY_SESSION
    ended = _mcp_client.delete("/mcp", headers={"Mcp-Session-Id": sid})
    assert ended.status_code == 200, ended.text
    assert caller_session(None, sid) not in mcp._MCP_AGENT_BY_SESSION


def test_session_id_echoed_on_subsequent_posts(_mcp_client) -> None:
    resp = _mcp_client.post(
        "/mcp",
        json={"jsonrpc": "2.0", "id": 2, "method": "ping"},
        headers={"Mcp-Session-Id": "established-session"},
    )
    assert resp.status_code == 200
    assert resp.headers.get("mcp-session-id") == "established-session"


def test_initialize_keeps_established_session_id(_mcp_client) -> None:
    # Re-initialize on an existing session must not rotate the id —
    # the provenance cache entry would be orphaned.
    resp = _mcp_client.post(
        "/mcp",
        json={"jsonrpc": "2.0", "id": 3, "method": "initialize", "params": {}},
        headers={"Mcp-Session-Id": "keep-me"},
    )
    assert resp.headers.get("mcp-session-id") == "keep-me"


# ---- loom_search outputSchema completeness ----


def test_loom_search_output_schema_declares_all_returned_sections() -> None:
    from server.memory.api.models_loom_search import SearchOutput
    from tests.unit.loom_op_marks import synthetic_descriptors

    descriptors = synthetic_descriptors("core")
    loom_search = next(d for d in descriptors if d["name"] == "loom_search")
    schema = loom_search["outputSchema"]
    sections = {"memory", "knowledge", "profile", "conversations"}
    # Strict clients must also accept the optional connected-source section, `applied`,
    # sent only when a request option was served other than as asked, `abstain_code`,
    # sent only when a page is no longer served, and `set_changed`, sent only on a later
    # page of a search ordered by date.
    assert set(schema["properties"]) == sections | {
        "live",
        "tracker",
        "coverage",
        "applied",
        "abstain_code",
        "set_changed",
    }
    assert "applied" not in schema.get("required", [])
    assert "abstain_code" not in schema.get("required", [])
    assert "set_changed" not in schema.get("required", [])
    assert schema["properties"]["live"]["type"] == "object"
    assert "live" not in schema.get("required", [])
    # Every answer of this build carries its coverage, but a strict client must still
    # accept a previous build's answer, which has none during a rolling upgrade.
    assert "coverage" not in schema.get("required", [])

    payload = SearchOutput.model_validate(
        {**{key: {"results": []} for key in sections}, "coverage": SEARCHED}
    ).model_dump(mode="json")
    assert "live" not in payload
    for arguments in ({"query": "question"}, {"query": "question", "live": False}):
        answer = mcp_tools.search_answer(payload, arguments, "scope")
        assert set(answer["structuredContent"]) == set(payload)
        assert "live" not in answer["structuredContent"]


# ---- Description integrity: no references to nonexistent ops ----


def test_descriptions_reference_only_registered_ops() -> None:
    groups = {name.split(".", 1)[0] for name in OPERATIONS_BY_NAME}
    pat = re.compile(r"\b[a-z_]+(?:\.[a-z_]+){1,2}\b")
    for tool, text in TOOL_DESCRIPTIONS.items():
        for ref in pat.findall(text):
            if ref in OPERATIONS_BY_NAME:
                continue
            # Trim a trailing segment the regex may have over-matched
            # (e.g. an op name followed by ".word" prose).
            head = ref.rsplit(".", 1)[0]
            if head in OPERATIONS_BY_NAME:
                continue
            assert ref.split(".", 1)[0] not in groups, (
                f"{tool!r} description references nonexistent op {ref!r}"
            )


def test_conversation_append_ghost_is_gone() -> None:
    text = TOOL_DESCRIPTIONS["conversation.append"]
    assert "namespace.set" not in text
    assert "conversation.set_logging" in text


@pytest.mark.asyncio
async def test_primer_never_asks_the_agent_to_log_the_conversation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """conversation.append accepts what a client sends; the primer never solicits it."""

    async def _defaults(*a: Any, **k: Any) -> dict[str, str]:
        return {"org": "clickhouse", "namespace": "alice", "agent": "claude-desktop"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    primer = mcp_primer._loom_rules(None, await mcp_primer._caller_defaults(object()))
    assert "loom_conversation_append" not in primer


@pytest.mark.parametrize("toolset", [*toolsets.MCP_TOOLSETS, "coding+tracker"])
def test_the_initialize_primer_names_only_tools_its_listing_carries(
    monkeypatch: pytest.MonkeyPatch, toolset: str
) -> None:
    """Every `loom_*` tool the handshake's instructions name is in the same
    connection's tools/list; an op the toolset does not list is named through
    `loom_op`, which every listing carries."""

    async def _defaults(*a: Any, **k: Any) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "claude-code"}

    async def _ctx(*_args: Any) -> str:
        return ""

    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_primer, "_caller_default_context", _ctx)
    monkeypatch.setattr(mcp_primer, "_mentor_line", _ctx)

    def _call(method: str) -> dict[str, Any]:
        out = asyncio.run(
            handle_request(
                {"jsonrpc": "2.0", "id": 1, "method": method, "params": {}}, toolset=toolset
            )
        )
        assert out is not None
        return out["result"]

    listed = {t["name"] for t in _call("tools/list")["tools"]}
    named = set(re.findall(r"`(loom_[a-z_]+)`", _call("initialize")["instructions"]))
    assert named and named <= listed, named - listed


def test_the_primer_sends_documents_through_loom_op() -> None:
    coding = mcp_primer._loom_rules("coding", None)
    core = mcp_primer._loom_rules("core", None)
    everything = mcp_primer._loom_rules("all", None)
    for listing in (coding, core):
        assert "`loom_knowledge_add`" not in listing
        assert "`knowledge.add` (via loom_op)" in listing
    assert (
        "`loom_knowledge_add`" in everything and "`knowledge.add` (via loom_op)" not in everything
    )
    # The ops the coding listing carries keep their own tool.
    assert "`loom_memory_set`" in coding and "`loom_context_pack`" in coding


def test_the_primer_names_the_scratchpad_route_each_listing_has() -> None:
    for toolset in ("core", "tasks", "tracker"):
        assert "`working_memory.set` (via loom_op)" in mcp_primer._loom_rules(toolset, None)
    for toolset in ("coding", "atomic", "all"):
        rules = mcp_primer._loom_rules(toolset, None)
        assert "leases and pointers go to `loom_working_memory_set`" in rules, toolset


def test_the_guide_is_named_by_the_primer_a_client_asks_for() -> None:
    """`initialize` carries the short rules, which leave the guide to `loom_op` help; the
    full primer (the `loom` prompt, `loom://primer`, loom_activate) still names it."""
    guide = "`mentor.guide` (via loom_op)"
    for toolset in ("core", "readonly", "coding", None):
        assert guide not in asyncio.run(mcp._initialize_instructions(None, toolset)), toolset
        assert guide in mcp_primer._loom_rules(toolset, None), toolset


@pytest.mark.parametrize(("toolset", "writes"), [("readonly", False), ("coding", True)])
def test_the_primer_offers_saving_only_where_a_write_is_reachable(
    toolset: str, writes: bool
) -> None:
    """A connection whose listing carries no write tool and whose `loom_op`
    routes reads only gets no save rule; one that reaches memory.set does."""
    from server.transport import mcp_op

    primer = mcp_primer._loom_rules(toolset, None)
    listed_write = any(not op.read_only for op in mcp_tools.listed_ops(toolset))
    assert (listed_write or mcp_op.routes_writes(toolset)) is writes
    assert ("**3. Save.**" in primer) is writes
    assert ("memory writes are not available" in primer) is not writes
    assert ("loom_memory_set" in primer or "op `memory.set`" in primer) is writes
    assert ("save them here." in primer) is writes


def test_coding_toolset_initialize_instructions_are_the_compact_form() -> None:
    import asyncio

    from server.transport.mcp_primer import _initialize_instructions

    coding = asyncio.run(_initialize_instructions(None, "coding"))
    full = mcp_primer._loom_rules("core", None)
    assert "loom_code_symbol" in coding and "loom_search" in coding
    assert "Loom-first mode" not in coding and "Loom-first mode" in full
    assert len(coding) < len(full)


# ---- the startup recall ----

RECALLED = "<memories>\n- [memory:ns/db/units] amounts are in cents\n</memories>"
CALLER = AuthInfo(
    subject="sa:bot", org="acme", namespaces=("n",), roles=(), is_service_account=True
)
DEFAULTS = {"org": "acme", "namespace": "n", "agent": "bot"}


def _recall(
    toolset: str | None,
    *,
    method: str = "initialize",
    auth: Any = CALLER,
    reply: dict[str, Any] | None = None,
    instructions: str = "RULES",
    defaults: dict[str, Any] | None = DEFAULTS,
    client: str = "",
    client_name: str = "bot",
    call: Any = None,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """`_with_startup_recall` over an `initialize` answer whose recall call answers
    ``reply`` (a pack that rendered RECALLED by default); the answer and the calls made."""
    calls: list[dict[str, Any]] = []
    if reply is None:
        reply = {"result": {"isError": False, "structuredContent": {"rendered": RECALLED}}}

    async def answering(req: dict[str, Any]) -> dict[str, Any] | None:
        from server.auth.context import set_current_auth

        calls.append(req)
        set_current_auth(None)  # what the call binds stays inside it
        return reply

    async def caller_defaults(_auth: Any) -> dict[str, Any] | None:
        return defaults

    answer = {"jsonrpc": "2.0", "id": 1, "result": {"instructions": instructions}}

    async def run() -> dict[str, Any] | None:
        from server.auth.context import current_auth, set_current_auth
        from server.memory.domain.request_repo import set_request_client

        set_current_auth(auth)
        set_request_client(client)
        out = await mcp._with_startup_recall(
            method, answer, auth, toolset, client_name, call or answering
        )
        assert current_auth() is auth
        return out

    with mock.patch.object(mcp, "_caller_defaults", caller_defaults):
        return asyncio.run(run()), calls


def test_initialize_on_a_memory_toolset_ends_with_the_startup_recall() -> None:
    """The memories come from the caller's own `loom_context_pack` call: a query-free
    startup pack of the memories section, bounded and tagged as the recall's."""
    for toolset in ("core", "atomic", "readonly", "all", None):
        mcp._RECALLED.pop_where(lambda _k, _v: True)
        answer, (call,) = _recall(toolset)
        text = answer["result"]["instructions"]
        assert text.startswith("RULES\n\n**Recalled at session start**")
        assert text.endswith(f"```\n{RECALLED}\n```")
    assert call["method"] == "tools/call" and call["params"]["name"] == "loom_context_pack"
    args = call["params"]["arguments"]
    assert "query" not in args and "namespace" not in args
    assert (args["mode"], args["only_sections"], args["consumer"]) == (
        "startup",
        ["memories"],
        "loom-startup-recall",
    )
    assert 0 < args["deadline_ms"] <= 1000


@pytest.mark.parametrize(
    ("toolset", "case"),
    [
        ("coding", {}),
        ("tracker", {}),
        ("tasks", {}),
        ("core", {"auth": None}),
        ("core", {"instructions": ""}),
        ("core", {"method": "server/discover"}),
        ("all", {"client": "claude-code"}),
        ("core", {"defaults": {"org": "acme", "namespace": ""}}),
        ("core", {"defaults": None}),
    ],
)
def test_no_recall_runs_where_it_does_not_belong(toolset: str, case: dict[str, Any]) -> None:
    """A coding, tracker or task-inbox connection, an anonymous caller, an answer with
    no instructions, a method other than `initialize`, a plugin's connection (it names
    its client) and a caller with no default namespace run no recall call."""
    answer, calls = _recall(toolset, **case)
    assert calls == [] and "Recalled" not in str(answer)


@pytest.mark.parametrize(
    "reply",
    [
        {"result": {"isError": True, "structuredContent": {"rendered": RECALLED}}},
        {"result": {"isError": False, "structuredContent": {"rendered": ""}}},
        {"error": {"code": -32603, "message": "boom"}},
        {},
    ],
)
def test_a_refused_or_empty_recall_leaves_the_instructions_as_they_were(reply: Any) -> None:
    answer, calls = _recall("core", reply=reply)
    assert len(calls) == 1 and answer["result"]["instructions"] == "RULES"


@pytest.mark.parametrize("how", ["raising", "slow"])
def test_a_raising_or_slow_recall_leaves_the_handshake_as_it_was(
    monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    """A gate's 503 inside the call, or a call still running past the wait (cancelled
    there), answers the handshake without the section."""
    from server.core.errors import LoomServerError

    cancelled: list[bool] = []

    async def raising(_req: Any) -> Any:
        raise LoomServerError("grants unreadable")

    async def slow(_req: Any) -> Any:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    monkeypatch.setattr(mcp, "_RECALL_WAIT_S", 0.01)
    answer, _ = _recall("core", call=raising if how == "raising" else slow)
    assert answer["result"]["instructions"] == "RULES"
    assert cancelled == ([True] if how == "slow" else [])
    # Neither holds the key: the next handshake runs its own recall.
    assert len(_recall("core")[1]) == 1


def test_only_an_answered_recall_holds_its_key() -> None:
    """A refused or failed recall leaves the next handshake its own; an answered one
    covers the same token and client for a while, and another client gets its own."""
    from server.core.errors import LoomServerError

    async def raising(_req: Any) -> Any:
        raise LoomServerError("grants unreadable")

    refused = {"result": {"isError": True, "structuredContent": {}}}
    _recall("core", call=raising)
    _, calls = _recall("core", reply=refused)
    assert len(calls) == 1
    answer, calls = _recall("core")
    assert len(calls) == 1 and "Recalled" in answer["result"]["instructions"]
    assert _recall("core")[1] == []
    assert len(_recall("core", client_name="cursor")[1]) == 1


@pytest.fixture
def _recall_world(monkeypatch: pytest.MonkeyPatch, settings_override: Any) -> dict[str, Any]:
    """POST /mcp with a verified bearer, `loom_context_pack` answering RECALLED from a
    stub handler. The charge, the slots, routing, validation and the read-scope and policy
    gates and the ledger's `emit_agent_event` are real; the screen, `authorize_op`, the
    caller defaults, the run register (`mcp_runs.ensure`) and the ledger's sink
    (`_dispatch_event`) are stubs that record what reached them."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import server.auth.bearer as bearer_mod
    import server.code.app.member_writes as member_writes
    from server.memory.api.models_context import ContextPackOutput
    from server.settings import settings
    from server.transport import mcp_runs

    settings_override(ratelimit_shared="off", replica_count=1, web_workers=1)
    seen: dict[str, list[Any]] = {"ran": [], "rows": [], "runs": []}
    real = mcp_call.TOOLS_BY_NAME["loom_context_pack"]

    async def handler(inp: Any) -> ContextPackOutput:
        seen["ran"].append(inp)
        return ContextPackOutput(rendered=RECALLED, sections={}, section_count=0, token_budget=800)

    async def authorize(auth: Any, op: Any, **_k: Any) -> None:
        if auth.subject == "intruder":
            raise PermissionError("not a member")

    async def noop(*_a: Any, **_k: Any) -> None:
        return None

    async def ensure(*a: Any, **_k: Any) -> None:
        seen["runs"].append(a)

    async def defaults(auth: Any, client_name: str | None = None) -> dict[str, Any]:
        return {**DEFAULTS, "agent": client_name or "bot"}

    async def instructions(*_a: Any, **_k: Any) -> str:
        return "RULES"

    def row(event: Any) -> bool:
        if event.operation.startswith("context."):  # the handshake writes its own row
            seen["rows"].append((event.operation, event.consumer, event.error_code))
        return False

    async def verify(token: str) -> AuthInfo:
        return dataclasses.replace(CALLER, subject=token)

    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME, "loom_context_pack", dataclasses.replace(real, handler=handler)
    )
    monkeypatch.setattr(member_writes, "authorize_op", authorize)
    monkeypatch.setattr(mcp, "_screen_tool_call", noop)
    monkeypatch.setattr(mcp, "_initialize_instructions", instructions)
    monkeypatch.setattr(mcp, "_caller_defaults", defaults)
    monkeypatch.setattr(mcp_call, "_caller_defaults", defaults)
    monkeypatch.setattr(mcp_runs, "ensure", ensure)
    monkeypatch.setattr("server.identity.app.restricted_access.note_restricted_access", noop)
    monkeypatch.setattr("server.identity.app.namespace_autoregister.maybe_autoregister", noop)
    monkeypatch.setattr("server.auth.personal_namespace.ensure_personal_namespace_cached", noop)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(bearer_mod, "authenticate_token", mock.AsyncMock(side_effect=verify))
    monkeypatch.setattr("server.auth.jwt.authenticate_token", mock.AsyncMock(side_effect=verify))
    monkeypatch.setattr("server.observability.ledger._dispatch_event", row)
    app = FastAPI()
    mcp.attach(app)
    return {"seen": seen, "client": TestClient(app)}


def _initialize(world: dict[str, Any], who: str, **headers: str) -> str:
    resp = world["client"].post(
        "/mcp?toolset=core",
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        headers={"Authorization": f"Bearer {who}", **headers},
    )
    assert resp.status_code == 200, resp.text
    text: str = resp.json()["result"]["instructions"]
    return text


def test_the_recall_runs_as_the_callers_own_pack_call(_recall_world: dict[str, Any]) -> None:
    """Through the real call path: the arguments validate, the caller's pack answers the
    section, and it writes no ledger row and opens no session run."""
    seen = _recall_world["seen"]
    assert _initialize(_recall_world, "sa:bot").endswith(f"```\n{RECALLED}\n```")
    (inp,) = seen["ran"]
    assert (inp.mode, inp.namespace, inp.only_sections) == ("startup", "n", ["memories"])
    assert seen["rows"] == [] and seen["runs"] == []
    # The control: the same pack from the client, naming the recall's consumer, writes its
    # row and opens the session's run.
    args = {"mode": "startup", "consumer": "loom-startup-recall"}
    _recall_world["client"].post(
        "/mcp?toolset=core",
        json={
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "loom_context_pack", "arguments": args},
        },
        headers={"Authorization": "Bearer sa:bot", "Mcp-Session-Id": "s-1"},
    )
    assert len(seen["ran"]) == 2 and len(seen["runs"]) == 1
    assert seen["rows"] == [("context.pack", "loom-startup-recall", "")]


def test_discover_runs_no_recall(_recall_world: dict[str, Any]) -> None:
    resp = _recall_world["client"].post(
        "/mcp?toolset=core",
        json={"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}},
        headers={"Authorization": "Bearer sa:bot"},
    )
    assert resp.status_code == 200, resp.text
    assert _recall_world["seen"]["ran"] == []


def test_a_repeated_handshake_runs_one_recall(_recall_world: dict[str, Any]) -> None:
    """A client that opens a session for every tool call pays one pack, not one per call."""
    seen = _recall_world["seen"]
    assert "Recalled" in _initialize(_recall_world, "sa:bot")
    assert _initialize(_recall_world, "sa:bot") == "RULES"
    assert len(seen["ran"]) == 1
    assert "Recalled" in _initialize(_recall_world, "sa:other")


def test_a_refused_recall_or_a_plugin_connection_gets_no_section(
    _recall_world: dict[str, Any],
) -> None:
    seen = _recall_world["seen"]
    assert _initialize(_recall_world, "intruder") == "RULES"
    # Refused, it writes no refusal row either.
    assert seen["ran"] == [] and seen["rows"] == []
    assert _initialize(_recall_world, "sa:bot", **{"X-Loom-Client": "claude-code"}) == "RULES"
    assert seen["ran"] == [] and seen["rows"] == []
