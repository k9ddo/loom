"""Live document telemetry retains request accounting without the payload."""

import json
from unittest.mock import AsyncMock, Mock

import pytest

from server.observability import ledger
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME

KNOWLEDGE_SOURCE_LIVE = "knowledge.source.live"


def test_the_ops_that_retain_no_payload() -> None:
    from server.operations.registry import retains_no_payload

    # A worker subject's claim answers a bearer secret of one turn, and its upload
    # carries a document's text; a worker account's listing answers ids and titles of a
    # private source; an instance transfer's parts carry whole orgs' rows, and an absorb
    # is sent the source's passwords and root secret; an org's create, and an update that
    # reissues it, answer its owner claim, a secret; an org's sign-in connection is set
    # with its client secret; an org's SCIM token is answered once; an access
    # explanation's arguments name a person's address and an item; a live query answers
    # an upstream system's rows, read under the caller's access now.
    assert {op.name for op in ALL_OPERATIONS if op.retains_no_payload} == {
        KNOWLEDGE_SOURCE_LIVE,
        "knowledge.source.worker_resources",
        "knowledge.source.worker.claim",
        "knowledge.source.worker.put",
        "instance.bundle.put_part",
        "instance.bundle.get_part",
        "instance.absorb",
        "org.create",
        "org.update",
        "org.scim.issue",
        "org.sso.set",
        "knowledge.access.explain",
        "live.query",
    }
    assert retains_no_payload(KNOWLEDGE_SOURCE_LIVE)
    assert not retains_no_payload("knowledge.search")
    assert not retains_no_payload("no.such.op")


@pytest.mark.parametrize("success", [True, False])
def test_live_ledger_ignores_arguments_results_and_exception_text(monkeypatch, success) -> None:
    dispatch = Mock(return_value=False)
    project = Mock(side_effect=AssertionError("a live payload reached the diagnostic projector"))
    monkeypatch.setattr(ledger, "_dispatch_event", dispatch)
    monkeypatch.setattr("server.observability.event_args.project_args", project)
    monkeypatch.setattr("server.observability.event_args.project_result", project)
    monkeypatch.setattr("server.observability.event_args.bounded_error", project)
    ledger.emit_agent_event(
        op_name=KNOWLEDGE_SOURCE_LIVE,
        identity={
            "org": "test-org",
            "namespace": "docs",
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
        },
        request_id="req-1",
        latency_ms=22,
        success=success,
        error_code="" if success else "INTERNAL_ERROR",
        memory_key="key-canary",
        raw_args={"query": "input-canary", "run_id": "unknown-canary"},
        result={"document": {"text": "result-canary"}} if success else None,
        error=None if success else ValueError("exception-canary"),
    )
    dispatch.assert_called_once()
    event = dispatch.call_args.args[0]
    assert event.request_id == "req-1"
    assert event.operation == KNOWLEDGE_SOURCE_LIVE
    assert event.success is success
    assert event.latency_ms == 22
    assert not event.run_id
    assert not event.memory_key
    assert not event.response_tokens
    assert "canary" not in str(event.args)


@pytest.mark.asyncio
async def test_live_http_capture_ignores_namespace_consent(monkeypatch) -> None:
    from types import SimpleNamespace

    from server.observability import capture_consent, genai
    from server.transport import http

    consent = AsyncMock(return_value="full")
    granted = Mock()
    monkeypatch.setattr(capture_consent, "resolve", consent)
    monkeypatch.setattr(genai, "set_capture_level", granted)
    call = SimpleNamespace(identity={"org": "test-org", "namespace": "docs"})
    await http._grant_capture_level(OPERATIONS_BY_NAME[KNOWLEDGE_SOURCE_LIVE], call)
    consent.assert_not_awaited()
    granted.assert_not_called()
    await http._grant_capture_level(OPERATIONS_BY_NAME["knowledge.search"], call)
    granted.assert_called_once_with("full")


@pytest.mark.asyncio
async def test_live_mcp_capture_ignores_namespace_consent(monkeypatch) -> None:
    from server.observability import capture_consent
    from server.transport.mcp_call import _capture_level

    consent = AsyncMock(return_value="full")
    monkeypatch.setattr(capture_consent, "resolve", consent)
    identity = {"org": "test-org", "namespace": "docs"}
    assert await _capture_level(OPERATIONS_BY_NAME[KNOWLEDGE_SOURCE_LIVE], identity) == "off"
    consent.assert_not_awaited()
    assert await _capture_level(OPERATIONS_BY_NAME["knowledge.search"], identity) == "full"
    consent.assert_awaited_once_with("test-org", "docs")


@pytest.mark.asyncio
async def test_registered_live_operation_is_read_only_and_disabled_without_a_directory() -> None:
    from server.knowledge.api.models_source_live import KnowledgeSourceLiveInput
    from server.transport.http import build_router

    operation = OPERATIONS_BY_NAME["knowledge.source.live"]
    assert operation.read_only
    assert operation.http_path in {route.path for route in build_router().routes}
    response = await operation.handler(
        KnowledgeSourceLiveInput(
            org="test-org", namespace="docs", name="test", resource_id="mcp://example/test"
        )
    )
    assert response.status == "unavailable"
    assert response.document is None


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["own_user", "own_session", "pinned"])
async def test_live_read_scope_refuses_at_http_and_mcp_admission(monkeypatch, scope) -> None:
    from types import SimpleNamespace

    from fastapi import HTTPException

    from server.auth.jwt import AuthInfo
    from server.knowledge.api.models_source_live import KnowledgeSourceLiveInput
    from server.transport import gates, http, mcp_call

    op = OPERATIONS_BY_NAME[KNOWLEDGE_SOURCE_LIVE]
    claims = {"read_user_id": "alice"} if scope == "pinned" else {"read_scope": scope}
    auth = AuthInfo(
        subject="alice",
        org="test-org",
        namespaces=("docs",),
        roles=(),
        is_service_account=False,
        **claims,
    )
    body = KnowledgeSourceLiveInput(
        org="test-org", namespace="docs", name="test", resource_id="mcp://example/test"
    )
    target = gates.authz_target(op, org=body.org, namespace=body.namespace, auth=auth)
    policy = AsyncMock(side_effect=AssertionError("live read went past read-scope admission"))
    monkeypatch.setattr(gates, "policy", policy)
    monkeypatch.setattr(gates, "traffic_class", AsyncMock(return_value=("agent", "fixture")))
    arguments = body.model_dump()
    request = SimpleNamespace(state=SimpleNamespace(), headers={})
    http_call = http._HttpCall(request_id="r", raw_body=arguments, auth=auth)
    with pytest.raises(HTTPException) as refusal:
        await http._bind_context_and_policy(op, request, http_call, target, body)
    assert refusal.value.status_code == 403

    mcp_call_data = mcp_call._AdmittedCall(
        1, op, body, arguments, auth, "r", "", body.namespace, body.org, target
    )
    response = await mcp_call._admission_refusal(mcp_call_data)
    assert response is not None and response["result"]["isError"] is True
    assert "read scope" in response["result"]["content"][0]["text"]
    policy.assert_not_awaited()


def test_direct_live_call_still_refuses_a_narrow_protected_context(monkeypatch) -> None:
    from server.auth.jwt import AuthInfo
    from server.knowledge.app import mcp_worker_protected as protected
    from server.knowledge.app.mcp_worker_read import WorkerReadRefused

    wide = AuthInfo(
        subject="alice", org="test-org", namespaces=("docs",), roles=(), is_service_account=False
    )
    narrow = AuthInfo(
        subject="alice",
        org="test-org",
        namespaces=("docs",),
        roles=(),
        is_service_account=False,
        read_scope="own_session",
    )
    monkeypatch.setattr(type(protected.settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(protected.settings, "knowledge_mirrored_sources_enabled", True)
    monkeypatch.setattr(protected, "protected_for", lambda auth: True)
    monkeypatch.setattr(protected, "current_auth", lambda: wide)
    protected._require_context("test-org", wide)

    monkeypatch.setattr(protected, "current_auth", lambda: narrow)
    with pytest.raises(WorkerReadRefused, match="^denied$"):
        protected._require_context("test-org", narrow)


@pytest.mark.parametrize(
    "req_id, invalid",
    [
        ("x" * 4094, False),
        ("文書📄", False),
        ("x" * 4095, True),
        ("\x01" * 1024, True),
        ([1], True),
    ],
    ids=["near_limit", "unicode", "large", "escaped", "array"],
)
def test_live_mcp_bounds_response_id(req_id, invalid) -> None:
    from server.transport.mcp_op import invalid_request_id

    assert (
        invalid_request_id(
            {"method": "tools/call", "id": req_id, "params": {"name": "loom_knowledge_source_live"}}
        )
        is invalid
    )


@pytest.mark.asyncio
async def test_live_refuses_unbounded_ignored_argument_names_in_both_transports(
    monkeypatch,
) -> None:
    from fastapi import HTTPException

    from server.knowledge.api.ops_source_live import knowledge_source_live
    from server.transport import http, mcp_call

    arguments = {"extra-" + "x" * 8192: True}
    monkeypatch.setattr(http, "_emit_event", Mock())
    monkeypatch.setattr(mcp_call, "_emit_refused", Mock())
    request = Mock(body=AsyncMock(return_value=json.dumps(arguments).encode()))
    with pytest.raises(HTTPException) as refused:
        parsed = await http._parse_body(knowledge_source_live, request, "r")
        http._checked_body(knowledge_source_live, "r", parsed)
    assert refused.value.status_code == 422
    assert len(str(refused.value.detail)) < 512
    response = mcp_call._validated_input(1, knowledge_source_live, arguments, "r")
    assert len(str(response)) < 512
    assert response["result"]["isError"]
    assert "argument names" in str(response)


def _json_request(body: bytes):
    from starlette.requests import Request

    return Request({"type": "http"}, AsyncMock(return_value={"type": "http.request", "body": body}))


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["direct", "loom_op"])
@pytest.mark.parametrize(
    "entry", ["single", "batch", "version", "meta", "surrogate", "null", "missing"]
)
async def test_live_mcp_refuses_invalid_id_at_the_endpoint(monkeypatch, tool, entry) -> None:
    import json
    from types import SimpleNamespace

    import httpx
    from fastapi import FastAPI

    from server.transport import mcp
    from server.transport.mcp_config import (
        _TRANSPORT_ERROR_ID,
        INVALID_REQUEST,
        UNSUPPORTED_PROTOCOL_VERSION,
    )

    request_id = {"surrogate": "\ud800", "null": None, "missing": None}.get(entry, 1 << 128)
    screen = AsyncMock(return_value={"jsonrpc": "2.0", "id": request_id, "result": {}})
    auth = SimpleNamespace(org="test-org", subject="test-subject")
    monkeypatch.setattr(mcp, "_verify_bearer", AsyncMock(return_value=auth))
    monkeypatch.setattr(mcp, "_screen_tool_call", screen)
    arguments = {"namespace": "docs"}
    params = (
        {"name": "loom_knowledge_source_live", "arguments": arguments}
        if tool == "direct"
        else {
            "name": "loom_op",
            "arguments": {"op": "knowledge_source.live", "arguments": arguments},
        }
    )
    if entry == "meta":
        # A refusal of the _meta version echoes the id, so the id is checked first.
        params["_meta"] = {"io.modelcontextprotocol/protocolVersion": "2099-01-01"}
    request = {"jsonrpc": "2.0", "id": request_id, "method": "tools/call", "params": params}
    if entry == "missing":
        del request["id"]
    ping = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
    headers = {"Content-Type": "application/json"}
    if entry == "version":
        headers["MCP-Protocol-Version"] = "2099-01-01"
    app = FastAPI()
    mcp.attach(app)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
        response = await client.post(
            "http://test/mcp",
            content=json.dumps([request, ping] if entry == "batch" else request, ensure_ascii=True),
            headers=headers,
        )

    if entry == "missing":
        # A notification is not run and gets no answer.
        assert response.status_code == 202 and not response.content
        screen.assert_not_awaited()
        return
    body = response.json()
    if entry == "batch":
        body, sibling = body
        assert sibling == {"jsonrpc": "2.0", "id": 1, "result": {}}
    assert body["id"] == _TRANSPORT_ERROR_ID
    expected = UNSUPPORTED_PROTOCOL_VERSION if entry == "version" else INVALID_REQUEST
    assert body["error"]["code"] == expected
    screen.assert_not_awaited()


@pytest.mark.asyncio
async def test_live_refuses_an_escaped_lone_surrogate_argument_name(monkeypatch) -> None:
    from fastapi import HTTPException
    from fastapi.responses import JSONResponse

    from server.knowledge.api.ops_source_live import knowledge_source_live
    from server.transport import http, mcp_call

    monkeypatch.setattr(http, "_emit_event", Mock())
    monkeypatch.setattr(mcp_call, "_emit_refused", Mock())
    request = _json_request(
        rb'{"org":"test","namespace":"docs","name":"test",'
        rb'"resource_id":"mcp://example/test","\ud800":true}'
    )
    with pytest.raises(HTTPException) as refusal:
        parsed = await http._parse_body(knowledge_source_live, request, "r")
        http._checked_body(knowledge_source_live, "r", parsed)
    assert refusal.value.status_code == 422
    response = mcp_call._validated_input(1, knowledge_source_live, await request.json(), "r")
    assert JSONResponse(response).status_code == 200
    assert response["result"]["isError"]


@pytest.mark.parametrize("transport", ["http", "mcp"])
def test_live_reports_ignored_names_only_to_the_caller(monkeypatch, caplog, transport) -> None:
    from fastapi.responses import JSONResponse

    from server.core.listed_names import names_fit
    from server.transport import arg_check, lean_results

    monkeypatch.setattr(arg_check, "_NOTED", set())
    caplog.set_level("INFO", logger="server.transport.arg_check")
    op = OPERATIONS_BY_NAME[KNOWLEDGE_SOURCE_LIVE]
    name = "private-note\n東京"
    arguments = {name: True}
    result = {"status": "unavailable"}
    assert names_fit(arg_check.unknown_args(op.input_model, arguments))
    if transport == "http":
        body = arg_check.response_body(op, arguments, result)
        assert arg_check.header_value(op, arguments, result) == "private-note%0A%E6%9D%B1%E4%BA%AC"
    else:
        body = lean_results.mcp_op_result(op.name, result, arguments, None)
    assert JSONResponse(body).status_code == 200
    assert body["ignored_args"] == [name]
    assert not arg_check._NOTED
    assert "private-note" not in caplog.text


def test_live_ledger_classifies_a_fail_closed_refusal_as_the_servers(monkeypatch) -> None:
    dispatch = Mock(return_value=False)
    monkeypatch.setattr(ledger, "_dispatch_event", dispatch)
    refusal = PermissionError("grant read failed")
    refusal.unverified = True  # type: ignore[attr-defined]
    ledger.emit_agent_event(
        op_name=KNOWLEDGE_SOURCE_LIVE,
        identity={
            "org": "test-org",
            "namespace": "docs",
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
        },
        request_id="req-2",
        latency_ms=5,
        success=False,
        error_code="AUTH_INSUFFICIENT",
        raw_args={"name": "docs"},
        error=refusal,
    )
    event = dispatch.call_args.args[0]
    # The payload is dropped, yet the outage still counts against the server.
    assert event.status_class == "server"
    assert "grant read failed" not in str(event.args)
    assert "error_class" not in event.args and "error" not in event.args


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "stored"),
    [
        ("/v1/knowledge.source.live", False),
        ("/mcp", False),
        ("/mcp/coding", False),
        ("/v1/knowledge.search", True),
        ("/v1/knowledge.source.live/extra", True),
    ],
)
async def test_live_and_mcp_responses_are_never_stored(path: str, stored: bool) -> None:
    from types import SimpleNamespace

    from starlette.responses import Response

    from server.main import _response_headers

    async def call_next(_request):
        return Response(headers={"Cache-Control": "private, max-age=60"})

    request = SimpleNamespace(url=SimpleNamespace(path=path))
    response = await _response_headers(request, call_next)
    assert (response.headers["Cache-Control"] != "no-store") is stored


def _live_entry(request_id: int, tool: str) -> dict:
    arguments = {"namespace": "docs"}
    params = (
        {"name": "loom_knowledge_source_live", "arguments": arguments}
        if tool == "direct"
        else {
            "name": "loom_op",
            "arguments": {"op": "knowledge.source.live", "arguments": arguments},
        }
    )
    return {"jsonrpc": "2.0", "id": request_id, "method": "tools/call", "params": params}


async def _batch(entries: list[dict]) -> tuple[list[dict], list[int]]:
    from server.core import request_tail, request_work
    from server.transport import mcp

    dispatched: list[int] = []

    async def dispatch(entry):
        dispatched.append(entry["id"])
        return {"jsonrpc": "2.0", "id": entry["id"], "result": {}}

    token = request_tail._tail.set(request_tail._Tail())
    try:
        with request_work.http_owner({"type": "http"}):
            return await mcp._dispatch_batch(entries, dispatch), dispatched
    finally:
        request_tail._tail.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["direct", "loom_op"])
@pytest.mark.parametrize("position", [0, 1])
async def test_live_read_in_a_batch_is_refused_and_the_other_entry_answers(tool, position) -> None:
    from server.transport.mcp_config import INVALID_REQUEST

    entries = [{"jsonrpc": "2.0", "id": 7, "method": "ping"}]
    entries.insert(position, _live_entry(3, tool))
    output, dispatched = await _batch(entries)

    assert dispatched == [7], "the live read never runs"
    assert output[1 - position] == {"jsonrpc": "2.0", "id": 7, "result": {}}
    refusal = output[position]
    assert refusal["id"] == 3
    assert refusal["error"]["code"] == INVALID_REQUEST
    assert refusal["error"]["message"] == "Send this request individually"


@pytest.mark.asyncio
async def test_two_live_reads_in_a_batch_are_both_refused() -> None:
    from server.transport.mcp_config import INVALID_REQUEST

    output, dispatched = await _batch([_live_entry(1, "direct"), _live_entry(2, "loom_op")])

    assert dispatched == []
    assert [entry["id"] for entry in output] == [1, 2]
    assert all(entry["error"]["code"] == INVALID_REQUEST for entry in output)


@pytest.mark.asyncio
async def test_a_batched_live_read_writes_no_row_and_a_notification_gets_no_answer(
    monkeypatch,
) -> None:
    # A framing refusal before dispatch writes no row, as for a single live request:
    # the ledger's one exit is never reached.
    dispatch = Mock(return_value=False)
    monkeypatch.setattr(ledger, "_dispatch_event", dispatch)
    notification = {k: v for k, v in _live_entry(0, "direct").items() if k != "id"}
    output, dispatched = await _batch(
        [notification, _live_entry(1, "loom_op"), {"jsonrpc": "2.0", "id": 7, "method": "ping"}]
    )

    assert dispatched == [7]
    assert [entry["id"] for entry in output] == [1, 7]
    dispatch.assert_not_called()


@pytest.mark.asyncio
async def test_a_one_entry_batch_still_runs_the_live_read() -> None:
    output, dispatched = await _batch([_live_entry(1, "direct")])

    assert dispatched == [1]
    assert output == [{"jsonrpc": "2.0", "id": 1, "result": {}}]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", [["x"], {"x": 1}], ids=["list", "object"])
@pytest.mark.parametrize("entry", ["single", "batch", "version"])
async def test_a_non_string_tool_name_is_invalid_params_not_a_server_error(
    monkeypatch, name, entry
) -> None:
    import json
    from types import SimpleNamespace

    import httpx
    from fastapi import FastAPI

    from server.transport import mcp
    from server.transport.mcp_config import INVALID_PARAMS, UNSUPPORTED_PROTOCOL_VERSION

    auth = SimpleNamespace(org="test-org", subject="test-subject", is_service_account=False)
    monkeypatch.setattr(mcp, "_verify_bearer", AsyncMock(return_value=auth))
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name}}
    ping = {"jsonrpc": "2.0", "id": 2, "method": "ping"}
    headers = {"Content-Type": "application/json"}
    if entry == "version":
        headers["MCP-Protocol-Version"] = "2099-01-01"
    app = FastAPI()
    mcp.attach(app)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
        response = await client.post(
            "http://test/mcp",
            content=json.dumps([request, ping] if entry == "batch" else request),
            headers=headers,
        )

    if entry == "version":
        assert response.status_code == 400
        body = response.json()
        assert body["id"] == 1
        assert body["error"]["code"] == UNSUPPORTED_PROTOCOL_VERSION
        return
    assert response.status_code == 200
    body = response.json()
    if entry == "batch":
        body, sibling = body
        assert sibling == {"jsonrpc": "2.0", "id": 2, "result": {}}
    assert body["id"] == 1
    assert body["error"] == {
        "code": INVALID_PARAMS,
        "message": "tools/call requires 'name' (string)",
    }


@pytest.mark.parametrize(
    "status", ["denied", "reconnect", "overloaded", "timeout", "unavailable", "unsupported"]
)
@pytest.mark.parametrize("marked", [False, True])
def test_a_refused_live_read_records_its_status_and_no_payload(monkeypatch, status, marked) -> None:
    from server.knowledge.api.models_source_live import KnowledgeSourceLiveOutput
    from server.observability.event_args import marked_request_args

    dispatch = Mock(return_value=False)
    monkeypatch.setattr(ledger, "_dispatch_event", dispatch)
    ledger.emit_agent_event(
        op_name=KNOWLEDGE_SOURCE_LIVE,
        identity={
            "org": "test-org",
            "namespace": "docs",
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
        },
        request_id="req-1",
        latency_ms=5,
        success=True,
        error_code="",
        raw_args={"resource_id": "input-canary"},
        result=KnowledgeSourceLiveOutput(status=status),
    )
    event = dispatch.call_args.args[0]
    args = marked_request_args(event.args) if marked else event.args
    assert args.get("out_status") == status
    assert "canary" not in str(event.args)
    assert "resource_id" not in args and "out_document" not in args
    assert event.error_code == ""
    assert event.status_class == "ok"


def test_private_statuses_match_the_live_output_model() -> None:
    from typing import get_args

    from server.core.operation_privacy import PRIVATE_STATUSES
    from server.knowledge.api.models_source_live import KnowledgeSourceLiveOutput
    from server.knowledge.api.models_worker_setup import WorkerResourcesOutput
    from server.knowledge.domain.mcp_worker_source import WorkerFailure

    for model in (KnowledgeSourceLiveOutput, WorkerResourcesOutput):
        annotation = model.model_fields["status"].annotation
        assert set(get_args(annotation)) == PRIVATE_STATUSES, model
    assert PRIVATE_STATUSES == {"ok", *get_args(WorkerFailure)}


_TEXT = "tidewater-marker-7f3a: the lamp room key hangs behind the chart table"
_RESOURCE = "urn:exact:harbour-ledger"
_SOURCE = "harbour-notes"


async def _delivered_live_read(monkeypatch):
    """`knowledge.source.live` to a delivered document: the owner reads their own `live`
    registration through a scripted directory and a worker that answers `_TEXT`, inside
    the request tail a served response has. The answer, and the body frame sent."""
    from uuid import uuid4

    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.auth.session_protection import request_declaration
    from server.core import request_tail, request_work
    from server.knowledge.api.models_source_live import KnowledgeSourceLiveInput
    from server.knowledge.app import mcp_worker_protected as protected
    from server.knowledge.app.mcp_worker_authority import CurrentConnection
    from server.knowledge.app.mcp_worker_live_op import read_source_live
    from server.knowledge.domain.mcp_worker_source import WORKER_REGISTRATION, ReaderConnection
    from server.knowledge.domain.sources import (
        MIRRORED_ACCESS,
        KnowledgeSource,
        WorkerSourceHistory,
    )
    from server.operations.base import Role
    from tests.unit.live_worker_fake import scripted_live_worker

    owner = ReaderConnection("alice", uuid4(), uuid4(), 2, "a" * 64)
    config = {
        "version": 1,
        "worker_id": str(owner.worker_id),
        "profile_digest": owner.profile_digest,
        "owner_connection_id": str(owner.connection_id),
        "owner_connection_generation": owner.connection_generation,
        "approval_generation": 3,
        "selection_generation": 1,
        "mode": "live",
        "reader_policy": "owner_only",
    }
    row = KnowledgeSource(
        org="org",
        namespace="collection",
        name=_SOURCE,
        kind="mcp",
        source_id=str(uuid4()),
        access=MIRRORED_ACCESS,
        credential_mode="worker",
        owner_subject="alice",
        connection_id=str(owner.connection_id),
        worker_history=WorkerSourceHistory(
            "",
            "mcp",
            json.dumps({WORKER_REGISTRATION: json.dumps(config)}),
            json.dumps([{"id": _RESOURCE, "type": "resource"}]),
            "",
        ),
    )
    channel, _grants = scripted_live_worker(
        worker_id=owner.worker_id, resource_id=_RESOURCE, text=_TEXT
    )

    async def fence_delivery(scope, deliver, deadline, recheck_source) -> None:
        await recheck_source()
        await deliver()

    directory = protected.LiveSourceDirectory(
        AsyncMock(return_value=row),
        AsyncMock(return_value=CurrentConnection(owner, True, "approved-realm")),
        AsyncMock(return_value=None),
        lambda _: channel,
        AsyncMock(return_value=3),
        fence_delivery,
        AsyncMock(return_value=True),
    )
    auth = AuthInfo(
        subject="alice",
        org="org",
        namespaces=("collection",),
        roles=(Role.VIEWER,),
        is_service_account=False,
    )
    monkeypatch.setattr(type(protected.settings), "auth_actually_required", lambda _: True)
    monkeypatch.setattr(protected.settings, "knowledge_mirrored_sources_enabled", True)
    monkeypatch.setattr(protected.session_admission, "require", AsyncMock())
    monkeypatch.setattr(protected.authz, "row_in_scope", AsyncMock(return_value=True))
    monkeypatch.setattr(
        protected.connected_accounts, "own_subject", AsyncMock(return_value=("org", "alice"))
    )
    sent: list[dict] = []
    answered = []

    async def downstream(scope, _receive, send) -> None:
        with request_declaration(scope), request_work.http_owner(scope):
            set_current_auth(auth)
            try:
                request_work.begin()
                output = await read_source_live(
                    KnowledgeSourceLiveInput(
                        org="org", namespace="collection", name=_SOURCE, resource_id=_RESOURCE
                    ),
                    directory,
                )
                answered.append(output)
                await send({"type": "http.response.start", "status": 200, "headers": []})
                await send(
                    {"type": "http.response.body", "body": output.model_dump_json().encode()}
                )
            finally:
                set_current_auth(None)

    async def send(message) -> None:
        sent.append(message)

    try:
        await request_tail.RequestTailMiddleware(downstream)(
            {"type": "http", "headers": [(b"x-loom-session-protection", b"v1")]}, None, send
        )
    finally:
        await channel.close()
    return answered[0], sent[-1]["body"]


@pytest.mark.asyncio
async def test_a_live_read_writes_no_document_chunk_memory_or_payload(monkeypatch) -> None:
    """Fails when the answer does not carry the text, when a live read calls a write of the
    document store, the chunk store or the memory write path, when it sends ClickHouse a
    statement that is not a read or Postgres any write, or when its ledger event holds
    the text, the resource id or the source name."""
    import dataclasses

    from server.core import pg
    from server.knowledge.app import writes
    from server.knowledge.store import chunks, documents
    from server.memory.app import write as memory_write
    from tests.unit.ch_fake import RecordingCH

    def refuse(what: str) -> Mock:
        return Mock(side_effect=AssertionError(f"a live read called {what}"))

    for module, name in (
        (documents, "insert_one"),
        (documents, "insert_many"),
        (documents, "publish"),
        (chunks, "insert_chunks"),
        (writes, "handle_knowledge_upsert"),
        (memory_write, "handle_memory_set"),
        (pg, "execute"),
        (pg, "transaction"),
    ):
        monkeypatch.setattr(module, name, refuse(f"{module.__name__}.{name}"))
    ch = RecordingCH(strict=False).install(monkeypatch)

    output, body = await _delivered_live_read(monkeypatch)

    assert output.status == "ok" and output.document is not None
    assert output.document.text == _TEXT and _TEXT.encode() in body
    # The session-protection latch is scripted here, so the read sends no statement at all;
    # one it does send must be a read.
    assert [call for call in ch.calls if call.kind in ("insert", "execute")] == []

    dispatch = Mock(return_value=False)
    monkeypatch.setattr(ledger, "_dispatch_event", dispatch)
    ledger.emit_agent_event(
        op_name=KNOWLEDGE_SOURCE_LIVE,
        identity={
            "org": "org",
            "namespace": "collection",
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
        },
        request_id="req-1",
        latency_ms=7,
        success=True,
        error_code="",
        raw_args={
            "org": "org",
            "namespace": "collection",
            "name": _SOURCE,
            "resource_id": _RESOURCE,
        },
        result=output,
    )
    event = dispatch.call_args.args[0]
    assert event.operation == KNOWLEDGE_SOURCE_LIVE and event.args.get("out_status") == "ok"
    recorded = repr(dataclasses.asdict(event))
    for private in (_TEXT, "tidewater-marker", _RESOURCE, _SOURCE):
        assert private not in recorded
