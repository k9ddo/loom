"""The policy gate — runs after the role check, before the handler. A call whose handler
finds the namespace of the row it acts on is asked there too, after the handler's check
(`gate_row`). Every ask the transports' gate and a handler's `gate_row` make for one call
is made with the agent, user and session its ledger row is filed under, an empty one as
it is: the ones a rule's leaves over the event trace read and the decision row carries.
The ask for a lead answer of `code.symbol` and `code.grep`, which is judged as a call of
its own op, is made with the same three (`kept_labels`, `server.code.app.lead`).

Three modes (`LOOM_POLICY_MODE`):

* `off`     — nothing is read, nothing is written; the gate returns at once.
* `shadow`  — rules are evaluated and every applied decision is appended to
              loom.policy_decisions with `enforced = false`; nothing blocks.
              This is how a deployment measures a rule before it bites.
* `enforce` — a denying rule raises PolicyForbiddenError (403, structured).

A rule's own `mode` overrides the deployment's except `off`:
`shadow` under `enforce` makes one rule log-only; `enforce` under
`shadow` lets one rule graduate on its ledger evidence while the rest keep
measuring. Only rules whose effective mode is enforce block or fail closed.

Failure posture: a rule that could not be evaluated is an
error, not a verdict. In `enforce`, an error on a WRITE-shaped operation
(required role WRITER or above) denies — authorizing a write against
history we could not read would be failing open. An
ordinary backend error on a read allows and is reported. Protected history
is a separate UNKNOWN: it refuses every affected enforcing operation,
including reads, without exposing protected outcomes. A shadow rule records
that fixed reason and never blocks.

The gate never applies to `policy.*` itself (an operator must always be
able to fix a rule) or to `ops.health`.

`judges` says whether any call of an op is asked for at all, by the transports' gate or
by its handler, and `unjudged` which entries of a rule's `actions` match no such op:
what `policy.check` and a rule's answer report.
"""

from __future__ import annotations

import asyncio
import fnmatch
import functools
import logging
from dataclasses import dataclass, field
from typing import Any

from server.core import request_work
from server.core.background import TaskSet
from server.core.errors import LoomServerError, caller_text, unverified_class
from server.core.listed_names import quoted_scope
from server.identity.app import history_policy as _policy
from server.identity.domain import policy_rules
from server.operations.base import Operation, Role

log = logging.getLogger(__name__)

_SENTINEL = "-"
_EXEMPT_PREFIXES = ("policy.", "ops.")
# The ops whose handler asks the rules of the namespace its own check noted (`gate_row`),
# once it holds the row.
HANDLER_ASKS: frozenset[str] = frozenset(
    {
        "audit.list",
        "blacklist.remove",
        "blacklist.sweep",
        "code.catch_up",
        "code.draft_doc",
        "code.draft_targets",
        "code.why",
        "decision.review",
        "erasure.status",
        "extraction_policy.get",
        "memory.apply_everywhere",
        "memory.copy_to",
        "memory.cross_promote",
        "memory.get_by_id",
        "memory.held_status",
        "memory.redact",
        "memory.update_by_id",
        "memory.verify",
        "namespace.register",
    }
)

# The loop holds only a weak reference to a task: an unreferenced ledger
# write can be collected before it runs. The set keeps it until it is done.
_LEDGER_TASKS = TaskSet()


async def drain(timeout_s: float = 5.0) -> int:
    """Wait for the decision rows still being written (at most `timeout_s`);
    returns how many were in flight. Shutdown calls it before the client
    disconnects, so an enforced denial's row is not lost with the process."""
    live = [t for t in _LEDGER_TASKS if not t.done()]
    if live:
        await asyncio.wait(live, timeout=timeout_s)
    return len(live)


class PolicyForbiddenError(LoomServerError):
    """403 with the decision attached: which rules denied, per-leaf values,
    and any evaluation errors — "denied by policy" and "denied because the
    check could not run" are distinguishable by `errors`."""

    code = "POLICY_FORBIDDEN"
    status_code = 403

    def __init__(self, message: str, decision: policy_rules.PolicyDecision) -> None:
        # Denied because the check could not run (no enforcing rule decided): the same
        # write can pass once the store answers. A best guess, since a rule's read can also
        # fail the same way every time (a query over a limit).
        unverified = not decision.enforcing_rules and bool(decision.enforcing_errors)
        super().__init__(
            message, **decision.to_detail(), **unverified_class("POLICY_FORBIDDEN", unverified)
        )
        self.decision = decision


def _mode() -> str:
    from server.settings import settings

    return str(settings.policy_mode)


def is_write_shaped(op: Operation) -> bool:
    return op.required_role.value >= Role.WRITER.value


def judges(op: Operation | None) -> bool:
    """Whether a namespace's rules judge any call of `op`: its handler asks them
    (`HANDLER_ASKS`), or the role gate checks the namespace the call names, which the
    transports' gate then asks under. False for a name no op has (`None`) and for the ops
    `gate` never applies to."""
    if op is None or op.name.startswith(_EXEMPT_PREFIXES):
        return False
    if op.name in HANDLER_ASKS:
        return True
    return not op.skip_namespace_authz and "namespace" in op.input_model.model_fields


@functools.cache
def _judged_names() -> tuple[str, ...]:
    """The names of the ops a call of which is judged. The registry does not change
    while the process runs, so they are read once, at first use: the registry imports
    this module's package, so not at import."""
    from server.operations.registry import ALL_OPERATIONS

    return tuple(op.name for op in ALL_OPERATIONS if judges(op))


def unjudged(actions: list[str]) -> list[str]:
    """The entries of a rule's `actions`, in their order, that match no op a call of
    which a namespace's rules judge, by the matcher a rule applies with
    (`PolicyRule.applies_to`): the rule is stored and enforced with them, and they judge
    no call."""
    judged = _judged_names()
    return [
        action
        for action in actions
        if not any(fnmatch.fnmatchcase(name, action) for name in judged)
    ]


def _record(
    *,
    ctx: policy_rules.CallContext,
    request_id: str,
    mode: str,
    decision: policy_rules.PolicyDecision,
    enforced: bool,
) -> None:
    """Append the decision to the ledger and tick the counter. Fire-and-forget."""
    try:
        from server.observability import metrics as _metrics

        _metrics.record_policy_decision(
            mode=mode,
            decision=decision.decision,
            errored=bool(decision.errors),
        )
    except Exception:  # noqa: BLE001 — the metric never changes the decision
        pass
    try:
        from server.identity.store import policy as policy_repo

        row = policy_repo.decision_row(
            org=ctx.org,
            namespace=ctx.namespace,
            agent=ctx.agent,
            user_id=ctx.user_id,
            session_id=ctx.session_id,
            operation=ctx.operation,
            request_id=request_id,
            mode=mode,
            decision=decision.decision,
            enforced=enforced,
            determining_rules=decision.determining_rules,
            errors=decision.errors,
            detail=decision.to_detail(),
            latency_ms=decision.latency_ms,
        )

        async def _write() -> None:
            try:
                await policy_repo.insert_decision(row)
            except Exception as e:  # noqa: BLE001 — fire-and-forget: the decision already returned
                log.warning("policy_decisions insert failed: %s", e)

        # Not detached: the insert is this request's write and carries its
        # query tag.
        _LEDGER_TASKS.spawn(_write(), name="policy-decision-row")
    except Exception as e:  # noqa: BLE001 — recording never changes the decision
        log.warning("policy decision record skipped: %s", e)


def _label(identity: dict[str, Any], field: str) -> str:
    """The agent, user or session `identity` holds, as it is, an empty one included; `-`
    for an absent one."""
    value = identity.get(field)
    return _SENTINEL if value is None else str(value)


def context_for(
    op: Operation,
    identity: dict[str, Any],
    raw_args: dict[str, Any] | None,
) -> policy_rules.CallContext:
    """The context a rule's leaves and the decision row read for a call of `op`: the org
    and namespace asked, and the agent, user and session of `identity` (`_label`)."""
    from server.auth.context import current_auth
    from server.observability.event_args import project_args

    auth = current_auth()
    return policy_rules.CallContext(
        org=str(identity.get("org", _SENTINEL)),
        namespace=str(identity.get("namespace", _SENTINEL)),
        agent=_label(identity, "agent"),
        user_id=_label(identity, "user_id"),
        session_id=_label(identity, "session_id"),
        operation=op.name,
        args=project_args(raw_args or {}),
        actor=str(getattr(auth, "subject", "") or "") if auth is not None else "",
        exposed_as=identity.get("exposed_as"),
    )


async def gate(
    op: Operation,
    identity: dict[str, Any],
    raw_args: dict[str, Any] | None,
    *,
    request_id: str = "",
    ch: Any | None = None,
) -> policy_rules.PolicyDecision | None:
    """Decide the call. Returns None when no rule applied (or mode is off);
    raises PolicyForbiddenError in enforce mode when the call is denied."""
    mode = _mode()
    if mode == "off":
        return None
    if op.name.startswith(_EXEMPT_PREFIXES):
        return None
    org = identity.get("org", _SENTINEL)
    ns = identity.get("namespace", _SENTINEL)
    if not org or org == _SENTINEL or not ns or ns == _SENTINEL:
        return None

    ctx = context_for(op, identity, raw_args)
    write = is_write_shaped(op)
    try:
        rules = await _policy.rules_for(str(org), str(ns), ch=ch)
        if not any(r.enabled and r.applies_to(op.name) for r in rules):
            return None
        from server.core.ch import get_client, sequential_reads

        if ch is None:
            # The caller's previous call may still sit in this replica's
            # emitter queue; land it before the leaves read the trace.
            from server.observability.events import get_emitter

            await get_emitter().flush_now()
        # A witness another replica committed is in a sequentially consistent read.
        with sequential_reads():
            decision = await _policy.evaluate(rules, ctx, ch or get_client(), mode)
    except Exception as e:  # noqa: BLE001 — the gate itself failed
        decision = policy_rules.PolicyDecision(
            decision="allow",
            determining_rules=[],
            # The text can carry a statement; the caller's 403 names `caller_text(e)`.
            errors=[f"policy gate: {caller_text(e)}"[:400]],
            verdicts=[],
        )
        log.warning("policy gate failed for %s: %s", op.name, e)

    # Enforcement is per rule: a rule blocks only when ITS
    # effective mode is enforce — the deployment's mode is the default, a
    # rule may shadow under enforce (LOG_ONLY) or enforce under shadow.
    blocks = bool(decision.enforcing_rules)
    # Protected history is unavailable to every enforcing operation; ordinary
    # backend errors keep the existing write-only refusal.
    if not blocks and decision.enforcing_errors and (write or decision.enforcing_protected_history):
        decision = policy_rules.PolicyDecision(
            decision="deny",
            determining_rules=decision.determining_rules,
            errors=decision.errors,
            verdicts=decision.verdicts,
            latency_ms=decision.latency_ms,
            enforcing_rules=[],
            enforcing_errors=decision.enforcing_errors,
        )
        blocks = True
    if not blocks and mode == "enforce" and not decision.verdicts and decision.errors and write:
        # the gate itself failed before any rule ran (rules unreadable)
        decision = policy_rules.PolicyDecision(
            decision="deny",
            determining_rules=[],
            errors=decision.errors,
            verdicts=[],
            latency_ms=decision.latency_ms,
            enforcing_errors=decision.errors,
        )
        blocks = True

    if decision.verdicts or decision.errors:
        _record(
            ctx=ctx,
            request_id=request_id,
            mode=mode,
            decision=decision,
            enforced=blocks,
        )

    if blocks:
        if decision.enforcing_protected_history:
            msg = f"{op.name} denied: protected history unavailable"
        elif decision.enforcing_rules:
            where = quoted_scope(org, ns)
            msg = f"{op.name} denied by policy {', '.join(decision.enforcing_rules)} on {where}"
        else:
            msg = (
                f"{op.name} denied: its history policy could not be evaluated "
                f"({len(decision.enforcing_errors)} error(s)); writes fail closed"
            )
        raise PolicyForbiddenError(msg, decision)
    return decision


@dataclass(slots=True)
class _HeldCall:
    """The call the transport's gate judged, with the labels its ledger row is filed
    under, which that gate and a handler's `gate_row` ask with, kept until the call ends."""

    op: Operation
    labels: dict[str, str]  # the agent, user and session its ledger row is filed under
    raw_args: dict[str, Any] | None = field(repr=False)  # what the caller sent
    request_id: str
    asked: set[tuple[str, str]]  # the (org, namespace) pairs asked for this call


def keeps_calls() -> bool:
    """Whether the mode judges calls at all: with `off` no call is kept and none asked."""
    return _mode() != "off"


def keep_call(
    op: Operation,
    labels: dict[str, str],
    raw_args: dict[str, Any] | None,
    *,
    request_id: str,
    asked: tuple[str, str],
) -> None:
    """Keep the call the transport's gate is about to judge for `asked` with `labels`, so
    the handler that finds the namespace of the row it acts on asks for that one with the
    same labels (`gate_row`)."""
    request_work.keep_policy_call(_HeldCall(op, labels, raw_args, request_id, {asked}))


def kept_labels() -> dict[str, str] | None:
    """The agent, user and session the kept call's ledger row is filed under, for an ask
    its handler makes for another op on the call's behalf (a code lead answer); None
    where the request holds no kept call (a pipeline, a worker, or the mode `off`)."""
    call = request_work.policy_call()
    return dict(call.labels) if isinstance(call, _HeldCall) else None


async def gate_row(op_name: str) -> None:
    """Judge the call by the rules of the namespace its handler's check noted
    (`request_work.note_row_namespace`), as `gate` judges a call that names its namespace.
    The handler of `op_name` calls it once it has the row and has admitted the caller on
    the row's namespace, before it writes, audits or serves.

    Nothing is asked without a kept call of this op (a handler reached from another op's
    handler, a pipeline or a worker), without a noted namespace, or for a pair the call
    was already asked for. Its reads are a wait the op's budget does not price."""
    call = request_work.policy_call()
    noted = request_work.row_namespace()
    if not isinstance(call, _HeldCall) or call.op.name != op_name or noted is None:
        return
    if noted in call.asked:
        return
    call.asked.add(noted)
    identity = {**call.labels, "org": noted[0], "namespace": noted[1]}
    with request_work.gate_wait():
        await gate(call.op, identity, call.raw_args, request_id=call.request_id)


__all__ = [
    "HANDLER_ASKS",
    "PolicyForbiddenError",
    "context_for",
    "drain",
    "gate",
    "gate_row",
    "is_write_shaped",
    "judges",
    "keep_call",
    "keeps_calls",
    "kept_labels",
    "unjudged",
]
