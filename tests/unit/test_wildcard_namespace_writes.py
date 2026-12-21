"""`*` names every namespace a token reaches, never one namespace.

A write-shaped op (writer role or above, below an org admin's) whose namespace is `*`, a
registration, a copy into `*`, an upload and a saved default that name `*` answer 422
VALIDATION_FAILED, on HTTP and MCP alike, and the transports file the refusal's ledger
row. The ops `wildcard_namespace.ADMITTED` lists (a delete, a read) still reach their
handlers on `*`.
"""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import server.auth.bearer as bearer_mod
import server.transport.mcp_call as mcp_call
import server.transport.mcp_outcome as mcp_outcome
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo, TokenError
from server.core.errors import ValidationError
from server.core.naming import WILDCARD_REFUSED
from server.operations.base import Role
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME
from server.operations.wildcard_namespace import ADMITTED
from server.settings import settings
from server.transport.gates import Target, wildcard_refusal
from server.transport.mcp_op import TOOLS_BY_NAME
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import CLICKHOUSE

BODIES = {
    "memory.set": {"agent": "a", "memory_key": "k", "value": "v"},
    "memory.get": {"memory_key": "k"},
    "memory.delete": {"agent": "a", "memory_key": "k"},
}
# A token whose claim reaches every namespace of its org.
FLEET = AuthInfo(
    subject="sa:fleet", org="o", namespaces=("*",), roles=(Role.WRITER,), is_service_account=True
)


# A token claimed to one namespace: it reaches no namespace named `*`.
TEAM = dataclasses.replace(FLEET, subject="sa:team", namespaces=("team",))


def _verify(token: str, *, secret: str | None = None) -> AuthInfo:
    tokens = {"fleet": FLEET, "team": TEAM}
    if token not in tokens:
        raise TokenError("bad token")
    return tokens[token]


@pytest.fixture
def probe(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The ops of BODIES on both transports with the real gate. Each handler records the
    namespace it was handed (`ran`) and answers nothing; `rows` holds the error code of
    each ledger row a refusal files."""
    from server.transport import http as http_mod

    ran: list[tuple[str, Any]] = []
    rows: list[str] = []

    def _recorder(name: str) -> Any:
        async def _handler(inp: Any) -> Any:
            ran.append((name, inp.namespace))
            raise RuntimeError("the probe answers nothing")

        return _handler

    def _row(*_a: Any, **kw: Any) -> None:
        rows.append(kw.get("error_code") or "")

    async def _noop(*_a: Any, **_k: Any) -> None:
        return None

    async def _defaults(auth: Any, client_name: Any = None) -> dict[str, Any]:
        return {"org": "o", "namespace": "", "agent": "a"}

    ops = [
        dataclasses.replace(OPERATIONS_BY_NAME[name], handler=_recorder(name)) for name in BODIES
    ]
    monkeypatch.setattr("server.transport.gates.admitted", _noop)
    monkeypatch.setattr("server.auth.personal_namespace.ensure_personal_namespace_cached", _noop)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "identity_provider", "", raising=False)
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(side_effect=_verify))
    monkeypatch.setattr(http_mod, "ALL_OPERATIONS", ops)
    monkeypatch.setattr(http_mod, "_emit_event", _row)
    for op in ops:
        monkeypatch.setitem(TOOLS_BY_NAME, f"loom_probe_{op.name.replace('.', '_')}", op)
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_call, "_emit_mcp_event", _row)
    monkeypatch.setattr(mcp_outcome, "_emit_mcp_event", lambda *a, **k: None)
    RecordingCH(strict=False).install(monkeypatch)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    return {"http": TestClient(app, raise_server_exceptions=False), "ran": ran, "rows": rows}


def _http(probe: dict[str, Any], op_name: str, namespace: str, token: str = "fleet") -> Any:
    body = {"org": "o", "namespace": namespace, **BODIES[op_name]}
    return probe["http"].post(
        f"/v1/{op_name}", json=body, headers={"Authorization": f"Bearer {token}"}
    )


def _entry(call_id: int, op_name: str, namespace: str) -> dict[str, Any]:
    args = {"org": "o", "namespace": namespace, **BODIES[op_name]}
    name = f"loom_probe_{op_name.replace('.', '_')}"
    params = {"name": name, "arguments": args}
    return {"jsonrpc": "2.0", "id": call_id, "method": "tools/call", "params": params}


def _mcp(op_name: str, namespace: str) -> dict[str, Any]:
    req = _entry(1, op_name, namespace)
    return asyncio.run(mcp_call._call_tool(1, req["params"], auth=FLEET))


def test_a_write_to_star_is_refused_over_http_with_its_ledger_row(probe: dict[str, Any]) -> None:
    r = _http(probe, "memory.set", "*")
    assert r.status_code == 422, r.text
    assert r.json()["detail"] == {"code": "VALIDATION_FAILED", "message": WILDCARD_REFUSED}
    assert probe["ran"] == []
    assert probe["rows"] == ["VALIDATION_FAILED"]


def test_a_token_that_does_not_reach_star_is_refused_403_first(probe: dict[str, Any]) -> None:
    """An op the gate authorizes on its namespace refuses a token that cannot reach `*`
    with 403 before the 422, which then tells the caller nothing more."""
    r = _http(probe, "memory.set", "*", token="team")
    assert r.status_code == 403 and r.json()["detail"]["code"] == "AUTH_INSUFFICIENT", r.text
    assert probe["ran"] == []


def test_a_write_to_star_is_refused_over_mcp_in_its_batch_entry_with_its_ledger_row(
    probe: dict[str, Any],
) -> None:
    """The refusal is one entry's tool result: the batch's other entry still runs."""
    from server.transport import mcp

    async def _dispatch(req: dict[str, Any]) -> dict[str, Any]:
        return await mcp_call._call_tool(req["id"], req["params"], auth=FLEET)

    batch = [_entry(1, "memory.set", "*"), _entry(2, "memory.get", "*")]
    first, second = asyncio.run(mcp._dispatch_batch(batch, _dispatch))
    assert first["id"] == 1 and first["result"]["isError"] is True
    assert first["result"]["structuredContent"]["code"] == "VALIDATION_FAILED"
    assert second["id"] == 2
    assert probe["ran"] == [("memory.get", "*")]
    assert probe["rows"][0] == "VALIDATION_FAILED"


@pytest.mark.parametrize("op_name", ["memory.get", "memory.delete"])
def test_a_read_or_a_delete_of_rows_stored_under_star_reaches_its_handler(
    probe: dict[str, Any], op_name: str
) -> None:
    """Rows a build that took writes to `*` stored there stay readable and erasable."""
    assert _http(probe, op_name, "*").status_code == 500  # the probe answers nothing
    _mcp(op_name, "*")
    assert probe["ran"] == [(op_name, "*"), (op_name, "*")]


def test_a_write_to_a_named_namespace_reaches_its_handler(probe: dict[str, Any]) -> None:
    assert _http(probe, "memory.set", "team").status_code == 500
    assert probe["ran"] == [("memory.set", "team")]


def _census() -> list[Any]:
    """The ops a call names a namespace to write in: the writer role or above, a
    `namespace` field, neither addressed by a row's id nor deployment-wide."""
    return [
        op
        for op in ALL_OPERATIONS
        if op.required_role >= Role.WRITER
        and "namespace" in op.input_model.model_fields
        and not op.row_scoped
        and not op.deployment_scoped
    ]


STAR = Target(org="o", namespace="*", named_namespace="*", register_namespace="*")


def test_a_write_op_is_refused_on_star_unless_admitted_for_a_reason() -> None:
    """Every write-shaped op of the census is refused on `*` unless `ADMITTED` names it
    with a reason, so a new one is refused by default. An org admin's op is never
    refused, and every admitted name is an op of the census."""
    census = _census()
    for op in census:
        refused = wildcard_refusal(op, STAR) is not None
        if op.required_role >= Role.ORG_ADMIN:
            assert not refused, f"{op.name} sets an org-wide control"
            continue
        reason = ADMITTED.get(op.name, "")
        assert refused != bool(reason), f"{op.name}: refused={refused}, admitted={reason!r}"
    assert set(ADMITTED) <= {op.name for op in census}


@pytest.mark.parametrize(
    "name",
    [
        "memory.pin",
        "run.begin",
        "knowledge.source.add",
        "knowledge.source.worker_register",
        "knowledge.ingest_retry",
        "inbox.register",
        "task.create",
        "memory.apply",
        "memory.lock",
        "memory.touch",
        "memory.restore",
        "memory.set_aside",
    ],
)
def test_a_write_that_would_start_or_feed_rows_under_star_is_refused(name: str) -> None:
    assert wildcard_refusal(OPERATIONS_BY_NAME[name], STAR) is not None


def test_a_snapshot_of_star_is_admitted() -> None:
    """A snapshot then a restore into a named namespace takes rows out of `*`."""
    assert wildcard_refusal(OPERATIONS_BY_NAME["namespace.snapshot"], STAR) is None


@pytest.mark.parametrize(
    "name",
    [
        "knowledge.source.worker.put",
        "knowledge.source.worker.stored",
        "knowledge.source.worker.commit",
        "knowledge.source.worker.renew",
    ],
)
def test_a_worker_turn_on_a_source_under_star_puts_stores_and_commits(name: str) -> None:
    """A turn handed out for a source an earlier build registered on `*` ends: one that
    could not commit would time out, and the source would win every claim."""
    assert wildcard_refusal(OPERATIONS_BY_NAME[name], STAR) is None


def test_registering_star_is_refused_before_any_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.identity.api.models import NamespaceRegisterInput
    from server.identity.app.namespace import handle_namespace_register

    ch = RecordingCH().install(monkeypatch, "server.identity.app.namespace")
    inp = NamespaceRegisterInput(org="o", namespace="*", owner_email="ops@example.test")

    async def _register() -> None:
        set_current_auth(FLEET)  # this task's own context
        await handle_namespace_register(inp)

    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(_register())
    assert ch.calls == []


@pytest.mark.parametrize("op_name", ["memory.copy_to", "memory.cross_promote"])
def test_a_copy_into_star_is_refused_before_any_read(
    monkeypatch: pytest.MonkeyPatch, op_name: str
) -> None:
    ch = RecordingCH().install(monkeypatch)
    op = OPERATIONS_BY_NAME[op_name]
    source = {"memory_key": "k"} if op_name == "memory.copy_to" else {"from_memory_id": "m"}
    inp = op.input_model(from_org="o", from_namespace="team", to_namespace="*", **source)

    async def _copy() -> None:
        await op.handler(inp)

    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(_copy())
    assert ch.calls == []


def test_a_revision_of_a_row_stored_under_star_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_crud import MemoryUpdateByIdInput
    from server.memory.app import id_namespace
    from server.memory.app.update import handle_memory_update_by_id

    async def _in_star(*_a: Any, **_k: Any) -> str:
        return "*"

    ch = RecordingCH().install(monkeypatch, "server.memory.app.update")
    monkeypatch.setattr(id_namespace, "namespace_for_id", _in_star)
    inp = MemoryUpdateByIdInput(org="o", memory_id="m", value="v")
    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(handle_memory_update_by_id(inp))
    assert ch.calls == []


def _upload_app(monkeypatch: pytest.MonkeyPatch, stored: list[str]) -> TestClient:
    from fastapi.responses import JSONResponse

    from server.knowledge.app import upload_routes

    async def _noop(*_a: Any, **_k: Any) -> None:
        return None

    async def _store(_request: Any, _org: str, namespace: str, *_a: Any) -> JSONResponse:
        stored.append(namespace)
        return JSONResponse({"upload_id": "u"}, status_code=201)

    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(upload_routes, "check_authorized", _noop)
    monkeypatch.setattr(upload_routes, "note_restricted_access", _noop)
    monkeypatch.setattr(upload_routes, "maybe_autoregister", _noop)
    monkeypatch.setattr(upload_routes, "_admit", lambda *_a: None)
    monkeypatch.setattr(upload_routes, "_store", _store)
    app = FastAPI()
    upload_routes.attach(app)
    return TestClient(app)


def test_an_upload_into_star_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    stored: list[str] = []
    client = _upload_app(monkeypatch, stored)

    def _upload(namespace: str) -> Any:
        params = {"org": "o", "namespace": namespace, "filename": "a.md"}
        return client.post("/v1/knowledge.upload", params=params, content=b"# a\n")

    r = _upload("*")
    assert r.status_code == 422, r.text
    assert r.json()["detail"] == {"code": "VALIDATION_FAILED", "message": WILDCARD_REFUSED}
    assert _upload("team").status_code == 201
    assert stored == ["team"]


def test_star_is_never_saved_as_a_default(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.identity.app import me_callers, me_routes

    async def _caller(_request: Any) -> tuple[str, str]:
        return "alice", "o"

    ch = RecordingCH().install(monkeypatch)
    monkeypatch.setattr(me_callers, "caller_identity", _caller)
    app = FastAPI()
    me_routes.attach(app)
    r = TestClient(app).post("/v1/me/set-default-namespace", json={"namespace": "*"})
    assert r.status_code == 422, r.text
    assert r.json()["detail"] == {"code": "VALIDATION_FAILED", "message": WILDCARD_REFUSED}
    assert ch.calls == []


def test_a_copy_rule_takes_star_as_its_source_but_not_its_destination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rows stored under `*` may be copied out, as `memory.copy_to` copies them."""
    from server.core.errors import AuthInsufficientError
    from server.memory.api.models_copy_rules import MemoryCopyRuleSetInput
    from server.memory.app.copy_rules import handle_copy_rule_set
    from server.memory.domain.copy_rules import CopyRuleConditions

    monkeypatch.setattr("server.memory.app.copy_rules._rule_person", lambda: "")

    def _set(namespace: str, source: str) -> None:
        inp = MemoryCopyRuleSetInput(
            org="o",
            namespace=namespace,
            rule_id="r",
            from_namespace=source,
            conditions=CopyRuleConditions(key_prefix="k"),
        )
        asyncio.run(handle_copy_rule_set(inp))

    with pytest.raises(ValidationError, match="names every namespace"):
        _set("*", "team")
    with pytest.raises(AuthInsufficientError):  # past the name checks: no person saves it
        _set("team", "*")


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_a_scheduled_copy_rule_into_star_is_never_due() -> None:
    """It could not run, so it would never move its due time and would take a slot of
    every pass (`copy_rule_runs_max_runs_per_pass`)."""
    from datetime import datetime

    from server.memory.store import copy_rules as store
    from tests.unit.clickhouse_local import LocalCH, ddl

    def rule(namespace: str) -> str:
        return (
            f"('o', '{namespace}', 'r', 1, 'human:alice', true, 'notes', '{{}}', "
            "'2030-01-01 00:00:00', '2030-01-01 00:00:00', NULL, 1, 24, 1, "
            "'2030-01-01 00:00:00')"
        )

    ch = LocalCH(
        ddl("memory_copy_rules"),
        ddl("memory_copy_rule_runs"),
        "INSERT INTO loom.memory_copy_rules VALUES " + ", ".join(map(rule, ("*", "team"))),
    )
    due = await store.due(datetime(2030, 2, 1), 10, refused=[], ch=ch)  # type: ignore[arg-type]
    assert due == [("o", "team", "r")]


def _row(namespace: str, **over: Any) -> Any:
    from datetime import datetime

    from server.memory.store import MemoryRow

    fields: dict[str, Any] = {
        "memory_id": "m",
        "org": "o",
        "namespace": namespace,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": "v",
        "confidence": 1.0,
        "version": 1,
        "pinned": False,
        "created_at": datetime(2030, 1, 1),
        "expires_at": None,
    }
    return MemoryRow(**{**fields, **over})


async def _in_star(*_a: Any, **_k: Any) -> str:
    return "*"


async def _yes(*_a: Any, **_k: Any) -> bool:
    return True


async def _noop(*_a: Any, **_k: Any) -> None:
    return None


def test_a_revision_through_the_shared_by_id_writer_of_a_row_under_star_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_crud import MemoryUpdateByIdInput
    from server.memory.app.update import revise_fetched_row

    ch = RecordingCH().install(monkeypatch, "server.memory.app.update")
    inp = MemoryUpdateByIdInput(org="o", memory_id="m", tags=["t"])
    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(revise_fetched_row(inp, _row("*"), op="memory.apply_everywhere"))
    assert ch.calls == []


def test_an_apply_everywhere_by_id_of_a_row_under_star_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_crud import MemoryApplyEverywhereInput
    from server.memory.app import apply_everywhere

    async def _head(*_a: Any, **_k: Any) -> Any:
        return _row("*", tags=["scope:session"])

    ch = RecordingCH().install(monkeypatch, "server.memory.app.update")
    monkeypatch.setattr(apply_everywhere, "namespace_for_id", _in_star)
    monkeypatch.setattr("server.memory.store.get_by_id", _head)
    monkeypatch.setattr(apply_everywhere, "gate_row", _noop)
    inp = MemoryApplyEverywhereInput(org="o", memory_id="m")
    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(apply_everywhere.handle_memory_apply_everywhere(inp))
    assert ch.calls == []


def test_a_verify_by_id_of_a_row_under_star_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.memory.api.models_crud import MemoryVerifyInput
    from server.memory.app import id_namespace, verify

    read: list[str] = []

    async def _head(*a: Any, **_k: Any) -> Any:
        read.append(a[1])
        return _row("*")

    monkeypatch.setattr(id_namespace, "namespace_for_id", _in_star)
    monkeypatch.setattr(id_namespace, "live_head_by_id", _head)
    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(verify.handle_memory_verify(MemoryVerifyInput(org="o", memory_id="m")))
    assert read == []


def test_a_decision_review_by_id_of_a_row_under_star_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_decision import DecisionReviewInput
    from server.memory.app import decision_review

    async def _head(*_a: Any, **_k: Any) -> Any:
        return _row("*", memory_type="decision")

    monkeypatch.setattr(decision_review, "review_fleet_ready", _yes)
    monkeypatch.setattr(decision_review, "namespace_for_id", _in_star)
    monkeypatch.setattr(decision_review, "live_head_by_id", _head)
    monkeypatch.setattr(decision_review, "gate_row", _noop)
    inp = DecisionReviewInput(org="o", namespace="team", memory_id="m", action="withdraw")
    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(decision_review.handle_decision_review(inp))


def test_a_run_under_star_ends_there_but_keeps_no_reflection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.tasks.api.models_run import RunCompleteInput, RunReflection
    from server.tasks.app import run

    async def _run(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {"run_id": "r", "status": "active"}

    ch = RecordingCH().install(monkeypatch, "server.tasks.app.run")
    monkeypatch.setattr("server.tasks.store.runs.fetch_run", _run)
    monkeypatch.setattr(run, "_run_in_scope", lambda _row: True)
    inp = RunCompleteInput(
        org="o",
        namespace="*",
        run_id="r",
        status="completed",
        reflection=RunReflection(what_worked=["a step"]),
    )
    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(run.handle_run_complete(inp))
    assert ch.calls == []


def test_a_question_under_star_is_read_but_never_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.tasks.api.models_question import QuestionAskInput, QuestionAskOutput
    from server.tasks.app import questions

    polled: list[str] = []
    answer = QuestionAskOutput.model_construct()

    async def _poll(inp: Any) -> Any:
        polled.append(inp.question_id)
        return answer

    async def _no_run(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a new question under `*` reads no run")

    monkeypatch.setattr(questions, "_poll", _poll)
    monkeypatch.setattr(questions, "_asking_run", _no_run)
    qid = "00000000-0000-4000-8000-000000000000"
    asked = QuestionAskInput(org="o", namespace="*", question_id=qid)
    assert asyncio.run(questions.handle_question_ask(asked)) is answer
    assert polled == [qid]
    new = QuestionAskInput(org="o", namespace="*", question="Ship it?")
    with pytest.raises(ValidationError, match="names every namespace"):
        asyncio.run(questions.handle_question_ask(new))


def test_an_instructions_sync_never_writes_into_star(monkeypatch: pytest.MonkeyPatch) -> None:
    """Named, or reached through a grant on the literal `*` when none is named; a read of
    rows stored under `*` (`instructions.plan`, at VIEWER) still reaches it."""
    from server.auth import context
    from server.identity.app import namespace_kinds
    from server.memory.api.models_instructions import InstructionsSyncInput
    from server.memory.app import instructions

    async def _granted(*_a: Any, **_k: Any) -> list[str]:
        return ["*", "team"]

    async def _none(*_a: Any, **_k: Any) -> set[str]:
        return set()

    monkeypatch.setattr(instructions, "_reaches", _yes)
    monkeypatch.setattr(context, "resolve_my_namespaces", _granted)
    monkeypatch.setattr(namespace_kinds, "deleted", _none)

    def _resolve(role: Role) -> Any:
        return asyncio.run(
            instructions.resolve_namespaces(
                "o", ["*", "team"], include_taken_up=False, role=role, op="probe"
            )
        )

    assert _resolve(Role.WRITER) == (["team"], ["*"], [])
    assert _resolve(Role.VIEWER) == (["*", "team"], [], [])
    named = InstructionsSyncInput(org="o", repo="repo:0123456789", namespaces=["*", "team"])
    assert asyncio.run(instructions._sync_namespaces(named)) == (["team"], ["*"], [])
    unnamed = InstructionsSyncInput(org="o", repo="repo:0123456789")
    assert asyncio.run(instructions._sync_namespaces(unnamed)) == (["team"], [], [])


def _inbox_of_star() -> Any:
    return {"org": "o", "inbox": "ops", "owner_namespace": "*", "accept_disclosure": ["internal"]}


def test_a_task_filed_into_an_inbox_star_owns_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import HTTPException

    from server.tasks.api.models_task import TaskCreateInput
    from server.tasks.app import transitions

    async def _inbox(*_a: Any, **_k: Any) -> Any:
        return _inbox_of_star()

    ch = RecordingCH().install(monkeypatch)
    monkeypatch.setattr(transitions, "_load_inbox", _inbox)
    monkeypatch.setattr(transitions, "_require_poster", _noop)
    inp = TaskCreateInput(org="o", namespace="team", inbox="ops", kind="review", title="t")

    async def _create() -> None:
        await transitions.handle_task_create(inp)

    with pytest.raises(HTTPException) as refused:
        asyncio.run(_create())
    assert refused.value.status_code == 422
    assert "belongs to `*`" in str(refused.value.detail)
    assert ch.calls == []


def test_a_question_filed_into_an_inbox_star_owns_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi import HTTPException

    from server.tasks.app import questions

    monkeypatch.setattr(questions, "_require_poster", _noop)
    with pytest.raises(HTTPException) as refused:
        asyncio.run(questions._accepts_question(_inbox_of_star(), "human:alice", "a"))
    assert refused.value.status_code == 422
    assert "belongs to `*`" in str(refused.value.detail)
