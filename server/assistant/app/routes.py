"""``POST /v1/assistant/chat/completions``: the assistant, as an OpenAI-compatible chat.

The caller's own Loom token (a dashboard session's, an SDK's, an agent's) asks one
question about the namespace `X-Loom-Namespace` names (the token's default namespace
when absent), with the earlier turns in `messages`; Loom stores no conversation. The
answer streams as chat-completion chunks (`stream: true`) or comes back whole, and
leaves one ledger row (`operation = assistant.ask`) carrying its model spend and the
answer's id as `run_id`, the id its tool calls are ledgered under. The route is admitted
as an op is: `assistant.ask`'s org and credential buckets once the token is verified and
the body parsed, its namespace bucket once the caller is authorized, then one of the
org's held slots, held until the response ends.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Mapping
from typing import Any, NoReturn

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect

from server.assistant.app import outcomes, runtime, service
from server.auth.authz import ActedForRefused, check_acted_for
from server.auth.bearer import missing_bearer, verify_bearer_header
from server.auth.context import set_current_auth
from server.auth.gateway import effective_auth
from server.auth.jwt import AuthInfo
from server.core import (
    admission,
    fail_open,
    ratelimit,
    request_tail,
    request_work,
    shielded,
    tenant_slots,
)
from server.core.errors import (
    AuthInsufficientError,
    LoomServerError,
    ValidationError,
)
from server.core.naming import sent_name_refusal
from server.core.ratelimit import admit_route
from server.core.request_ids import bind_request, request_id_from
from server.identity.app.caller_home import default_namespace
from server.identity.app.restricted_access import note_restricted_access
from server.identity.app.traffic_class_registry import classify, classify_cached
from server.observability import cost_accumulator, genai, sli
from server.observability.budgets import ledger_budget_ms
from server.observability.ledger import emit_agent_event
from server.observability.run_context import set_ledger_run
from server.observability.traffic_class import (
    bind_claimed_class,
    current_traffic_class,
    set_current_traffic_class,
)
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

router = APIRouter()

# What a client that went away is recorded as: its own doing, not the server's.
_CLIENT_CLOSED = "HTTP_499"


def _refusal(e: BaseException) -> LoomServerError | HTTPException:
    """A refusal raised by a check the route shares with the op path, as Loom answers it
    there: an access refusal is AUTH_INSUFFICIENT, naming a refused acted-for subject as
    every op does, and an HTTP refusal stays as it is."""
    if isinstance(e, LoomServerError | HTTPException):
        return e
    log.debug("assistant refused: %s", e)
    if isinstance(e, ActedForRefused):
        return AuthInsufficientError(
            "the person this request acts for is refused", reason=ActedForRefused.reason
        )
    return AuthInsufficientError("the caller may not ask the assistant here", reason="no_read")


def _answered(refused: LoomServerError | HTTPException, request_id: str) -> HTTPException:
    """The route's refusal as its client reads it: the detail with its reason, outcome
    and next step (`outcomes.with_outcome`), the error's own headers (`Retry-After`) and
    the request id."""
    detail: Any
    headers: Mapping[str, str] | None
    if isinstance(refused, LoomServerError):
        status, detail, headers = refused.status_code, refused.to_detail(), refused.headers()
    else:
        status, detail, headers = refused.status_code, refused.detail, refused.headers
    if isinstance(detail, dict) and detail.get("code"):
        detail = outcomes.with_outcome(detail, status)
    return HTTPException(
        status, detail=detail, headers={**(headers or {}), "X-Request-Id": request_id}
    )


def _raise_failure(e: BaseException, request_id: str) -> NoReturn:
    """Raise what the route answers for `e` raised before its headers, from `e`: a
    refusal with its fields (`_answered`); a cancellation, a client that left or a failed
    required tail as it is, so their own handling runs; any other error as an internal
    error naming only the request id."""
    if isinstance(e, LoomServerError | HTTPException):
        raise _answered(e, request_id) from e
    if isinstance(e, ClientDisconnect | request_tail.RequiredTailError) or not isinstance(
        e, Exception
    ):
        raise e
    raise _answered(_internal(e, request_id), request_id) from e


def _internal(e: Exception, request_id: str) -> LoomServerError:
    """An error no check names, logged here, as the internal error its client reads: the
    request id alone, never the error's own text."""
    log.exception("assistant answer %s failed", request_id, exc_info=e)
    return LoomServerError(f"internal error; request_id={request_id}")


async def _bearer(request: Request) -> AuthInfo:
    """The caller, or its refusal: a refused credential, or none where auth is required."""
    # `op`: the route's rows count as assistant.ask's in the request metrics.
    auth = await verify_bearer_header(
        request.headers.get("Authorization"), acts_for_end_users=True, surface="op"
    )
    if auth is None and settings.auth_actually_required():
        raise missing_bearer(surface="op")  # a 401, so the dashboard signs in again
    return runtime.caller(auth)


async def _identified(request: Request) -> tuple[AuthInfo, str]:
    """The caller and the answer's request id: the caller's `X-Request-Id` when it is one
    short token, else a fresh one, bound to the request's log lines and ClickHouse
    statements before the credential is read, so a refused credential echoes it too."""
    request_id = request_id_from(request.headers.get("X-Request-Id"))
    bind_request(runtime.ASSISTANT_OP, request_id)
    try:
        return await _bearer(request), request_id
    except (LoomServerError, HTTPException) as e:
        raise _answered(e, request_id) from e


class _Row:
    """The answer's one ledger row, written once, when it ends however it ends."""

    def __init__(self, auth: AuthInfo, org: str, namespace: str, request_id: str) -> None:
        self.auth, self.org = auth, org
        # `sent` is the header as it arrived. The row is filed under it only within the
        # bound a call may send, so the row of no refusal holds a name past it.
        self.sent = namespace
        self.namespace = "" if sent_name_refusal("namespace", namespace) else namespace
        self.request_id = request_id
        self.started = request_work.request_began()
        self.written = False
        self.work = request_work.begin()
        cost_accumulator.begin_op()  # the answer's spend lands on this row

    def write(self, error: BaseException | None) -> None:
        with request_work.bind(self.work):
            self._write(error)

    def bind_identity(self, auth: AuthInfo, org: str, namespace: str) -> None:
        self.org, self.namespace = org, namespace
        genai.set_identity(
            org=org,
            namespace=namespace,
            session_id=auth.session_id,
            operation=runtime.ASSISTANT_OP,
            capture_level="off",
        )

    async def authorize(self, auth: AuthInfo, org: str, namespace: str) -> None:
        await runtime.authorize(auth, org, namespace)
        # Admitted as an op's gate admits (`gates.authorize`): the usage meter bills an
        # answer that ends, once, under this org.
        self.work.admitted = (org, namespace)

    def _write(self, error: BaseException | None) -> None:
        if self.written:
            return
        self.written = True
        if error is None:
            code = ""
        elif isinstance(error, LoomServerError):
            code = error.code
        elif isinstance(error, HTTPException):
            code = f"HTTP_{error.status_code}"
        elif isinstance(error, asyncio.CancelledError | ClientDisconnect):
            code = _CLIENT_CLOSED
        else:
            code = "INTERNAL_ERROR"
        try:
            slo_class, budget_ms = _sli()
            emit_agent_event(
                op_name=runtime.ASSISTANT_OP,
                identity={
                    "org": self.org,
                    "namespace": self.namespace or "-",
                    "agent": "-",
                    "user_id": "-",
                    "session_id": "-",
                },
                request_id=self.request_id,
                latency_ms=request_work.ms_since(self.started),
                success=error is None,
                error_code=code,
                error=None if code == _CLIENT_CLOSED else error,
                impersonated_by=self.auth.impersonated_by or "",
                # The caller's own client asked: its tool calls are `loom-assistant`'s.
                subject=self.auth.subject,
                transport="http",
                slo_class=slo_class,
                budget_ms=budget_ms,
            )
        except Exception as e:  # noqa: BLE001 — ordinary telemetry stays best effort
            if self.work.mirror_marked:
                request_tail.fail_required()
                raise request_tail.RequiredTailError() from None
            log.debug("assistant answer: ledger row not written: %s", e)


def _classed(auth: AuthInfo) -> AuthInfo | None:
    """The principal a request is classed as: none for the auth-off single user, which
    stands in for a request without a token and is classed as such a request is."""
    return None if runtime.single_user(auth) else auth


async def _classify(auth: AuthInfo, org: str, namespace: str, payload: Any) -> None:
    """The answer's traffic class, resolved as the op transport resolves it (the token's
    claim, the namespace's registry class, the request's hint), before its buckets are
    drawn and its row written."""
    try:
        cls, source = await classify(_classed(auth), org, namespace, payload)
    except Exception as e:  # noqa: BLE001 — FAILS OPEN: classification never refuses a call
        fail_open.note("traffic_class", runtime.ASSISTANT_OP, e)
        cls, source = "interactive", "default"
    set_current_traffic_class(cls, source)


def _sli() -> tuple[str, int]:
    """(SLO class, budget) as the op transport records them for `assistant.ask`
    (`transport._common.sli_columns`), so the route's rows and the op's fall in one."""
    from server.operations.registry import OPERATIONS_BY_NAME

    op = OPERATIONS_BY_NAME[runtime.ASSISTANT_OP]
    admin = op.required_role >= Role.ADMIN
    slo = sli.slo_class(op.name, writes=not op.read_only, admin=admin)
    return slo, ledger_budget_ms(op.name, op.budget_p99_ms)


class _Held:
    """What one admitted answer holds until its response ends: its answer slot in this
    web process (`runtime.Ticket`), one of the org's held slots, and its row."""

    def __init__(self, ticket: runtime.Ticket, row: _Row, slots: contextlib.ExitStack) -> None:
        self.ticket, self.row, self.slots = ticket, row, slots
        self.answer = runtime.Answer(mirrored=ticket.mirrored)
        self.finished = False  # the stream reached its end, or its error event

    def close(self, error: BaseException | None) -> None:
        self.ticket.release()
        self.slots.close()
        # The answer's id from the answer itself: a streamed body runs in a task of its
        # own, whose context this row does not see.
        set_ledger_run(self.answer.run_id)
        self.row.write(error)


class _AnswerStream(StreamingResponse):
    """A streamed answer whose holds are given back however the response ends: its
    `__call__` runs in the request's task, so a client that leaves before the first
    chunk, which never starts the body, still releases them."""

    def __init__(self, body: AsyncIterator[bytes], held: _Held) -> None:
        super().__init__(
            body,
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Request-Id": held.row.request_id},
        )
        self.held = held

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        async with request_tail.streaming_scope():
            await self._serve(scope, receive, send)

    async def _serve(self, scope: Any, receive: Any, send: Any) -> None:
        error: BaseException | None = None
        try:
            await super().__call__(scope, receive, send)
        except BaseException as e:  # a disconnect cancels the response, or ends it
            error = e
            raise
        finally:
            if self.held.ticket.mirrored:
                await shielded.to_its_end(self._close(error), name="assistant.stream.close")
            else:
                await self._close(error)

    async def _close(self, error: BaseException | None) -> None:
        try:
            # Join producers before capturing final usage, including repeated cancellation.
            async with asyncio.timeout(request_tail.REQUIRED_STEP_TIMEOUT_S):
                await self.body_iterator.aclose()  # type: ignore[attr-defined]
        finally:
            if error is None and not self.held.finished:
                # ASGI 2.3 can absorb a disconnect without raising it to the response.
                error = asyncio.CancelledError()
            try:
                self.held.close(error)
            except request_tail.RequiredTailError:
                if error is None:
                    raise


async def _body(request: Request) -> dict[str, Any]:
    try:
        payload = await admission.json_body(request)
    except ValueError as e:
        raise ValidationError("the body must be JSON") from e
    if not isinstance(payload, dict):
        raise ValidationError("the body must be a JSON object")
    return payload


def _charge(
    auth: AuthInfo, namespace: str, payload: dict[str, Any], slots: contextlib.ExitStack
) -> ratelimit.CallerCharge:
    """The org's and the credential's buckets, before anything is read for the answer (its
    default namespace, its authorization), given back when `slots` closes before the
    answer opens (a refusal). Not `ratelimit.charged`: `slots` may close in another
    context than this one, and the answer's tool calls must not read this charge as
    theirs (`ratelimit.org_charged`)."""
    early_class, _source = classify_cached(_classed(auth), auth.org, namespace or None, payload)
    charge = ratelimit.charge_route(runtime.ASSISTANT_OP, auth, traffic_class=early_class)
    slots.callback(charge.settle)
    return charge


def _sent_namespace(row: _Row) -> str:
    """The namespace the header names, refused past the bound a call may send
    (`naming.sent_name_refusal`) once the call is charged and before the name is
    authorized or bound: `no_read`, as no caller reads a namespace of that length. The
    row is filed under no such name (`_Row.sent`)."""
    if told := sent_name_refusal("namespace", row.sent):
        raise AuthInsufficientError(told, reason="no_read")
    return row.sent


@router.post("/v1/assistant/chat/completions")
async def chat_completions(request: Request) -> Any:
    """One answer from the Loom assistant. Body: OpenAI's chat request (`messages`,
    `stream`); any `model`, `conversation_id`, system message, tool or file is ignored.
    The caller needs `viewer` on the namespace. Every response echoes the answer's
    request id, the caller's `X-Request-Id` when it is one short token."""
    bearer, request_id = await _identified(request)
    # An org-wide token's `*` is no org a row can name, as the op transport keeps it out.
    org_seen = "-" if bearer.org == "*" else bearer.org
    row = _Row(bearer, org_seen, request.headers.get("X-Loom-Namespace") or "", request_id)
    slots = contextlib.ExitStack()
    try:
        try:
            auth = effective_auth(bearer, request.headers.get("X-Loom-On-Behalf-Of") or "")
        except PermissionError as e:
            raise _refusal(e) from e
        set_current_auth(auth)
        bind_claimed_class(auth)  # a refusal's row carries the token's class claim
        row.auth = auth
        runtime.refuse_org_wide(auth)  # before anything reads under the org
        admission.identify(auth.org)  # the org holds the body's bytes as they arrive
        payload = await _body(request)
        org = auth.org
        charge = _charge(auth, row.sent, payload, slots)
        namespace = _sent_namespace(row) or await default_namespace(auth, org)
        if not namespace:
            raise ValidationError("name a namespace (X-Loom-Namespace)")
        row.bind_identity(auth, org, namespace)
        messages = runtime.admitted_messages(payload.get("messages"))
        await check_acted_for(auth, org)
        await row.authorize(auth, org, namespace)
        await _classify(auth, org, namespace, payload)
        # The namespace's bucket once the caller is authorized and before any cost check,
        # as the op transport draws it; the org's held slot too, before a token is minted.
        admit_route(
            runtime.ASSISTANT_OP,
            namespace,
            org=org,
            actor=auth.subject,
            traffic_class=current_traffic_class(),
            org_tier=not charge.drew_org,
        )
        slots.enter_context(tenant_slots.hold(org))
        ticket = await runtime.open_answer(auth, org, namespace)
        charge.kept = True  # the answer opened: the early charge is spent
    except (LoomServerError, HTTPException, PermissionError) as e:
        slots.close()
        refused = _refusal(e)
        row.write(refused)  # a refused answer leaves its row, as a refused op does
        raise _answered(refused, row.request_id) from e
    except BaseException as e:  # noqa: BLE001 — `_raise_failure` raises it, answered or as it is
        slots.close()
        # INTERNAL_ERROR as the op transport records it, or HTTP_499 for a cancellation.
        row.write(e)
        _raise_failure(e, row.request_id)
    held = _Held(ticket, row, slots)
    try:
        await note_restricted_access(
            auth, op=runtime.ASSISTANT_OP, org=org, namespace=namespace, transport="http"
        )
    except BaseException as e:  # noqa: BLE001 — `_raise_failure` raises it, answered or as it is
        held.close(e)
        _raise_failure(e, row.request_id)
    # Only a streamed answer sends its steps and the end of its text while it runs (a whole
    # one sends neither).
    if payload.get("stream"):
        chunks = runtime.stream(ticket, messages, held.answer, live=True)
        return _AnswerStream(_streamed(chunks, held), held)
    return await _whole(runtime.stream(ticket, messages, held.answer), held)


async def _streamed(chunks: AsyncIterator[bytes], held: _Held) -> AsyncIterator[bytes]:
    try:
        while True:
            # A disconnect can close this iterator from another task. Finish the
            # publication context before yielding control to the response sender.
            with request_tail.publication_group() as publication:
                try:
                    chunk = await anext(chunks)
                except StopAsyncIteration:
                    break
                publication.commit()
            if chunk == b"data: [DONE]\n\n":
                await chunks.aclose()  # type: ignore[attr-defined]
                held.close(None)
                await request_tail.publish_current()
            yield chunk
    except (ClientDisconnect, request_tail.RequiredTailError):
        raise
    except Exception as e:  # noqa: BLE001 — a failure after the headers is an event, never a cut
        # Headers are sent: the error event and the row carry the failure, one no check
        # names as an internal error.
        failure = e if isinstance(e, LoomServerError) else _internal(e, held.row.request_id)
        await chunks.aclose()  # type: ignore[attr-defined]
        held.close(e)
        await request_tail.settle_current()
        held.finished = True
        yield runtime.error_event(failure)
        return
    finally:
        await chunks.aclose()  # type: ignore[attr-defined]
    held.finished = True


async def _whole(chunks: AsyncIterator[bytes], held: _Held) -> JSONResponse:
    answer = held.answer
    error: BaseException | None = None
    try:
        with request_tail.publication_group() as publication:
            try:
                async for _ in chunks:
                    pass
            except BaseException as e:
                error = e
                raise
            finally:
                held.close(error)
            publication.commit()
    except BaseException as e:  # noqa: BLE001 — `_raise_failure` raises it, answered or as it is
        _raise_failure(e, held.row.request_id)
    return JSONResponse(
        {
            **({"mirrored": True} if answer.mirrored else {}),
            "id": answer.run_id,
            "object": "chat.completion",
            "model": service.current_definition().model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "".join(answer.text)},
                    "finish_reason": "stop",
                }
            ],
            "citations": [c.model_dump() for c in answer.citations],
            "support": answer.support,
            "unknown_names": answer.unknown_names,
            "searched": answer.searched,
            "coverage": answer.coverage.model_dump(mode="json") if answer.coverage else None,
            "usage": {
                "prompt_tokens": answer.prompt_tokens,
                "completion_tokens": answer.completion_tokens,
                "total_tokens": answer.prompt_tokens + answer.completion_tokens,
            },
        },
        headers={"X-Request-Id": held.row.request_id},
    )


def attach(app: Any) -> None:
    app.include_router(router)
    from server.assistant.app import tools

    tools.set_app(app)
