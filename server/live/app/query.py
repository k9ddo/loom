"""`live.query`: calls to approved operations of a namespace's live sources, resolved
without a read upstream, run through the broker in parallel, and answered in request order.

Each call names `<namespace>/<live source>/<operation>`, or, where an admin turned ad hoc
SQL on, `source` `<namespace>/<live source>` with one `sql` statement, which passes the
guard (the statement's text, read once here off the event loop, then the target's plan
of it in the leg) before it runs. An address in a namespace the caller cannot read
answers exactly as one that names nothing (`not_found`), and the close matches a
`not_found` call lists come only from namespaces the caller reads. A refused call says
why in `reason` and how to fix it in `rewrite`, in fixed words that never hold upstream
text; a refused statement's lists the operations to use instead and an excerpt of the
tables' schema. The address `<namespace>/composite/<name>` in a namespace the caller
reads goes to the router registered for it, beside the legs.
"""

from __future__ import annotations

import asyncio
import difflib
import heapq
import logging
import math
import re
import time
import uuid
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Protocol, cast

from server.auth.context import current_auth
from server.code.domain import units
from server.core import read_envelope
from server.core.background import bounded_gather, gather_or_cancel
from server.core.datetimes import utc_now
from server.core.errors import ValidationError
from server.core.logging_config import request_id_var
from server.core.naming import validate_namespace_name
from server.core.read_envelope import LEG_CHARS, Applied, LegCoverage
from server.core.single_flight import SingleFlight
from server.core.ttl_cache import TtlCache
from server.live.api.models import (
    LiveCallEstimate,
    LiveCallIn,
    LiveCallResult,
    LiveCallSource,
    LiveCallStats,
    LiveQueryInput,
    LiveQueryOutput,
)
from server.live.api.models_sources import RESERVED_NAMES
from server.live.app import broker, engines, registrations
from server.live.app import sources as source_handlers
from server.live.app.reach import LiveReach
from server.live.domain import digests, outcomes, schema_text, sqltext, suggest
from server.live.domain.guard import GuardRefusal
from server.live.domain.model import (
    NAME_PATTERN,
    OPERATION_PATTERN,
    Leg,
    LegResult,
    Operation,
    Registration,
    SourceRow,
    Spec,
)
from server.live.domain.spec import (
    Bound,
    ParamRefusal,
    RangeRefusal,
    bind,
    completeness,
    window_of,
)
from server.live.store import sources
from server.live.store import specs as spec_store
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

# The end of a request's wait kept for assembling and sending its answer.
# not a setting: a share of the caller's deadline
PUBLICATION_RESERVE_S: Final = 0.25
# not a setting: the close matches one not_found call lists at most
SUGGESTIONS_MAX: Final = 5
# not a setting: how alike an address or title must be to a requested one to be listed
_SUGGEST_CUTOFF: Final = 0.4
# not a setting: the namespaces, and the registrations in them, close matches come from
_NAMESPACES_MAX: Final = 10_000
_HEADS_MAX: Final = 1_000  # not a setting: as above
# not a setting: the operations one requested address is ranked against, about; past it,
# those of the live sources whose address is most like the requested one's
_RANKED_OPS: Final = 512
# not a setting: the distinct addresses of one request that are ranked for close matches
_RANKINGS_MAX: Final = 4
# not a setting: the comparisons a ranking makes between two turns it gives the event loop
_YIELD_EVERY: Final = 256
# not a setting: the reach reads of the suggestions' namespaces at once
_REACH_READS: Final = 32
# The requested address a sentence repeats, at most.
_OP_CHARS: Final = 256
_OPERATION: Final = re.compile(OPERATION_PATTERN)
_NAME: Final = re.compile(NAME_PATTERN)
# Each approved spec's operations' tables, by registration, digest and default database.
# A digest names fixed text, so an entry never goes stale.
# not a setting: a memory bound
_OP_TABLES: TtlCache[tuple[str, str, str, str, str], Mapping[str, frozenset[str]]] = TtlCache(
    math.inf, name="live.spec_tables", maxsize=1_000
)
_OP_TABLES_READS: SingleFlight[tuple[str, str, str, str, str], Mapping[str, frozenset[str]]] = (
    SingleFlight()
)


class CompositeRouter(Protocol):
    """Answers a call addressed to a reserved registration name in a namespace the caller
    reads (`resolve` admits it first); judges an operation's audience itself and answers
    `not_found(...)` for a name it cannot serve or a caller it does not admit."""

    async def __call__(
        self,
        org: str,
        namespace: str,
        name: str,
        call: LiveCallIn,
        reach: LiveReach,
        deadline: float,
    ) -> LiveCallResult: ...


_ROUTERS: dict[str, CompositeRouter] = {}


def register_router(name: str, router: CompositeRouter) -> None:
    """Route the calls whose registration segment is the reserved `name` to `router`. A
    name that is not reserved, or one already routed, raises ValueError."""
    if name not in RESERVED_NAMES:
        raise ValueError(f"{name} is not a reserved live source name")
    if name in _ROUTERS:
        raise ValueError(f"the live source name {name} is routed already")
    _ROUTERS[name] = router


@dataclass(frozen=True, slots=True)
class _Routed:
    router: CompositeRouter
    namespace: str
    # The name the call addresses under the reserved registration segment.
    name: str


@dataclass(frozen=True, slots=True)
class _Planned:
    """A call that runs: its leg, the source the caller reads and the address it sent,
    and for an ad hoc statement the source's row its refusal's rewrite reads."""

    leg: Leg
    source: LiveCallSource
    op: str
    row: SourceRow | None = None


_Plan = _Planned | _Routed | LiveCallResult


def not_found(call_id: str, op: str) -> LiveCallResult:
    """The one answer for an address that names nothing the caller can read, whether
    missing or in a namespace the caller does not read; `rewrite` is filled once for every
    such call of the request."""
    return LiveCallResult(
        id=call_id,
        op=op,
        status="not_found",
        reason="unknown_operation",
        rewrite={"operations": []},
    )


def parse_address(op: str) -> tuple[str, str, str] | None:
    """(namespace, live source, operation) of `<namespace>/<live source>/<operation>`;
    None when a part is empty or not a valid name of its kind."""
    parts = op.rsplit("/", 2)
    if len(parts) != 3 or not all(parts):
        return None
    namespace, name, operation = parts
    if not _NAME.fullmatch(name):
        return None
    if name not in RESERVED_NAMES and not _OPERATION.fullmatch(operation):
        return None
    if name in RESERVED_NAMES and not _NAME.fullmatch(operation):
        return None
    try:
        validate_namespace_name(namespace)
    except ValueError:
        return None
    return namespace, name, operation


def _source(reg: Registration) -> LiveCallSource:
    return LiveCallSource(
        namespace=reg.namespace,
        name=reg.source_name,
        engine=reg.engine,
        credential_mode=reg.credential_mode,
    )


def _refused(
    call_id: str,
    op: str,
    source: LiveCallSource | None,
    reason: str,
    rewrite: dict[str, Any],
    **extra: Any,
) -> LiveCallResult:
    return LiveCallResult(
        id=call_id, op=op, source=source, status="refused", reason=reason, rewrite=rewrite, **extra
    )


def _reach_unverified(call_id: str, op: str) -> LiveCallResult:
    return LiveCallResult(
        id=call_id,
        op=op,
        status="unavailable",
        reason="reach_unverified",
        rewrite={"text": outcomes.REACH_UNVERIFIED},
    )


def _registration_refused(
    call_id: str, op: str, source: LiveCallSource, **extra: Any
) -> LiveCallResult:
    return LiveCallResult(
        id=call_id,
        op=op,
        source=source,
        status="unavailable",
        reason="registration_refused",
        rewrite={"text": outcomes.REGISTRATION_REFUSED.format(name=source.name)},
        **extra,
    )


def _bind_refusal(
    call_id: str,
    call: LiveCallIn,
    source: LiveCallSource,
    op: Operation,
    r: ParamRefusal | RangeRefusal,
) -> LiveCallResult:
    if isinstance(r, RangeRefusal):
        text = outcomes.range_text(r.param, r.pair, r.max_range_s, r.requested_s)
        return _refused(
            call_id, call.address, source, r.reason, {"text": text, "params": [r.param, r.pair]}
        )
    text = outcomes.param_invalid_text(r.param, r.schema, r.value, [p.name for p in op.params])
    rewrite = {"param": r.param, "schema": r.schema, "value": r.value, "text": text}
    return _refused(call_id, call.address, source, r.reason, rewrite)


async def resolve(
    org: str, call: LiveCallIn, call_id: str, reach: LiveReach, max_age_s: float | None
) -> _Plan:
    """The call's leg, its router, or its answer without a run; nothing is sent upstream."""
    if call.op is None:
        return await _resolve_sql(org, call, call_id, reach)
    address = parse_address(call.op)
    if address is None:
        return not_found(call_id, call.op)
    namespace, name, operation = address
    if reach.org != org and not reach.unreadable:
        return not_found(call_id, call.op)
    admitted = await reach.admits(namespace, Role.VIEWER)
    if admitted is None:
        return _reach_unverified(call_id, call.op)
    if not admitted:
        return not_found(call_id, call.op)
    if name in RESERVED_NAMES:
        router = _ROUTERS.get(name)
        return (
            not_found(call_id, call.op) if router is None else _Routed(router, namespace, operation)
        )
    head = await registrations.head(org, namespace, name)
    if head is None:
        return not_found(call_id, call.op)
    source = _source(head)
    adapter = engines.adapter(head.engine)
    if adapter is None or adapter.runner is None:
        return _registration_refused(call_id, call.op, source)
    spec = await registrations.active_spec(head)
    op = spec.operations.get(operation) if spec is not None else None
    if op is None or await reach.audience_admits(namespace, op.audience) is not True:
        return not_found(call_id, call.op)
    fields = tuple(dict.fromkeys(call.fields)) if call.fields else None
    columns = [c for c, _ in op.columns]
    if fields is not None and (unknown := next((f for f in fields if f not in columns), None)):
        rewrite = {
            "param": "fields",
            "schema": {"columns": columns},
            "value": unknown,
            "text": outcomes.field_invalid_text(unknown, columns),
        }
        return _refused(call_id, call.op, source, "param_invalid", rewrite)
    bound = bind(op, call.params, utc_now(), limits=head.limits)
    if not isinstance(bound, Bound):
        return _bind_refusal(call_id, call, source, op, bound)
    leg = Leg(
        id=call_id,
        registration=head,
        kind="op",
        runner=adapter.runner,
        operation=op,
        params=bound.values,
        fields=fields,
        named=True,
        max_age_s=max_age_s,
        estimate_only=call.estimate_only,
    )
    return _Planned(leg, source, call.op)


# ---- ad hoc SQL


def parse_source(source: str) -> tuple[str, str] | None:
    """(namespace, live source) of `<namespace>/<live source>`; None when a part is empty,
    not a valid name of its kind, or a reserved name."""
    namespace, _, name = source.rpartition("/")
    if not namespace or not _NAME.fullmatch(name) or name in RESERVED_NAMES:
        return None
    try:
        validate_namespace_name(namespace)
    except ValueError:
        return None
    return namespace, name


async def _resolve_sql(org: str, call: LiveCallIn, call_id: str, reach: LiveReach) -> _Plan:
    """An ad hoc call's leg, or its answer with nothing sent: `params` or `fields` refused,
    a source the caller cannot read answered as a missing operation, one that is not ready,
    one whose ad hoc SQL is off (`sql_disabled`), and a statement whose text breaks a guard
    rule or whose DESCRIBE or SHOW names a table the source does not allow
    (`sql_refused`)."""
    address, sql = call.address, call.sql or ""
    for name in ("params", "fields"):
        if getattr(call, name):
            text = outcomes.adhoc_field_text(name)
            rewrite = {"param": name, "schema": None, "value": None, "text": text}
            return _refused(call_id, address, None, "param_invalid", rewrite)
    parsed = parse_source(address)
    if parsed is None or (reach.org != org and not reach.unreadable):
        return not_found(call_id, address)
    namespace, name = parsed
    admitted = await reach.admits(namespace, Role.VIEWER)
    if admitted is None:
        return _reach_unverified(call_id, address)
    row = await registrations.row(org, namespace, name) if admitted else None
    if row is None or row.deleted:
        return not_found(call_id, address)
    reg = row.registration()
    source = _source(reg)
    adhoc = {"generated": True, "statement_digest": digests.statement_digest(sql)}
    if registrations.serving_state(reg, utc_now())[0] != "ready":
        return _registration_refused(call_id, address, source, **adhoc)
    adapter = engines.adapter(reg.engine)
    if adapter is None or adapter.sql_runner is None or not source_handlers.ad_hoc_allowed(row):
        named = await asyncio.to_thread(_named, sql, row.database)
        rewrite = await suggestion_rewrite(row, named, reach, None)
        return _refused(call_id, address, source, "sql_disabled", rewrite, **adhoc)
    checked = await asyncio.to_thread(_checked, sql, row)
    if not isinstance(checked, sqltext.Lexed):
        refusal, named = checked
        _log_refusal(refusal, reg)
        rewrite = await suggestion_rewrite(row, named, reach, refusal)
        return _refused(call_id, address, source, "sql_refused", rewrite, **adhoc)
    leg = Leg(
        id=call_id,
        registration=reg,
        kind="sql",
        runner=adapter.sql_runner,
        statement=sql,
        lexed=checked,
        named=True,
        estimate_only=call.estimate_only,
    )
    return _Planned(leg, source, address, row)


# Each reads the statement once, in Python, so a call runs it off the event loop: a
# statement near its bound takes tens of milliseconds.


def _named(sql: str, default_db: str) -> suggest.Asked:
    """What `sql` names, for a refusal's suggestions."""
    return suggest.asked(sql, sqltext.lex_or_empty(sql), default_db)


def _checked(sql: str, row: SourceRow) -> sqltext.Lexed | tuple[GuardRefusal, suggest.Asked]:
    """`sql` as the guard's text rules pass it, else the rule it breaks, a DESCRIBE or SHOW
    of a table the source does not allow included, and what it names."""
    tokens = sqltext.lex(sql)
    lexed = sqltext.check(sql, tokens)
    if isinstance(lexed, GuardRefusal):
        refusal = lexed
    elif lexed.target is None or sqltext.qualify(lexed.target, row.database) in row.objects:
        return lexed
    else:
        refusal = GuardRefusal("table_not_allowed", lexed.target)
    held = () if isinstance(tokens, GuardRefusal) else tokens
    return refusal, suggest.asked(sql, held, row.database)


def _log_refusal(refusal: GuardRefusal, reg: Registration) -> None:
    """An ad hoc refusal's log line: its rule and ids, never the statement."""
    log.info(
        "live ad hoc statement refused: %s, source %s, request %s",
        refusal.rule,
        reg.source_id,
        request_id_var.get() or "",
    )


async def _operation_tables(row: SourceRow, spec: Spec) -> Mapping[str, frozenset[str]]:
    """The tables each operation of `spec`, the approved spec of `row`, reads, by id
    (`suggest.operation_tables`): read off the event loop once per digest and database,
    as an ad hoc statement is, however many refusals ask."""
    key = (row.org, row.namespace, row.source_name, spec.digest, row.database)
    if (hit := _OP_TABLES.get(key)) is not None:
        return hit
    ops = tuple(spec.operations.values())

    async def read() -> Mapping[str, frozenset[str]]:
        found = await asyncio.to_thread(suggest.operation_tables, ops, row.database)
        _OP_TABLES.put(key, found)
        return found

    return await _OP_TABLES_READS.run(key, read)


async def suggestion_rewrite(
    row: SourceRow,
    named: suggest.Asked,
    reach: LiveReach,
    refusal: GuardRefusal | None,
) -> dict[str, Any]:
    """The `rewrite` of an ad hoc call refused `sql_disabled` (`refusal` None) or
    `sql_refused`: the rule's sentence and name, the source's operations the caller's
    audience admits that best match what the statement names (`suggest.rank_operations`),
    and an excerpt of the schema of the tables it most likely meant, within
    `suggest.REWRITE_MAX_CHARS`. Operations are best effort: a store that fails while
    they are read leaves the sentence, which then never says none is open to the caller,
    and the excerpt."""
    reg = row.registration()
    read = True
    try:
        spec = await registrations.active_spec(reg)
    except Exception as e:  # noqa: BLE001 — suggestions are best effort; the refusal stands
        log.warning("live ad hoc suggestions unread: %s", type(e).__name__)
        spec, read = None, False
    ops = [
        op
        for op in (spec.operations.values() if spec is not None else ())
        if await reach.audience_admits(row.namespace, op.audience) is True
    ]
    op_tables = await _operation_tables(row, spec) if spec is not None and ops else {}
    ranked = suggest.rank_operations(named, ops, op_tables)[: suggest.OPERATIONS_MAX]
    if refusal is None:
        text = outcomes.SQL_DISABLED
    else:
        text = outcomes.guard_text(
            refusal.rule,
            subject=refusal.subject,
            pos=refusal.pos,
            column=refusal.column,
            allowed=row.objects,
        )
    if read and not ranked:
        text += outcomes.NO_OPERATION_OPEN
    first = op_tables[ranked[0].id] if ranked else ()
    tables = suggest.excerpt_tables(named, first, row.objects)
    described = {o.object: o for o in schema_text.objects_from_json(row.objects_json)}
    prefix = f"{row.namespace}/{row.source_name}"
    return suggest.bounded_rewrite(
        {"text": text, "rule": refusal.rule if refusal is not None else None},
        [_suggestion(f"{prefix}/{op.id}", op) for op in ranked],
        [described[t] for t in tables if t in described],
    )


async def _route(
    org: str, p: _Routed, call: LiveCallIn, reach: LiveReach, deadline: float, share: int | None
) -> LiveCallResult:
    with read_envelope.budget_share(share):
        return await p.router(org, p.namespace, p.name, call, reach, deadline)


def _deadline_s(deadline_ms: int | None, applied: list[Applied]) -> float:
    """The request's wait: `deadline_ms`, at most `live_query_deadline_max_s` (a lowered
    one named in `applied`), or `live_query_deadline_s` when unset."""
    if deadline_ms is None:
        return settings.live_query_deadline_s
    ceiling = settings.live_query_deadline_max_s
    if deadline_ms / 1000 > ceiling:
        applied.append(
            Applied(
                field="deadline_ms",
                requested=deadline_ms,
                served=int(ceiling * 1000),
                setting="live_query_deadline_max_s",
            )
        )
        return ceiling
    return deadline_ms / 1000


def _envelope_chars(
    request_id: str, ids: Sequence[str], calls: Sequence[LiveCallIn], applied: list[Applied]
) -> int:
    """The reply with every call as its `not_found` answer and no rows, measured as the
    reply budget measures it: what routed calls share is what this leaves."""
    empty = [not_found(ids[i], c.address) for i, c in enumerate(calls)]
    out = LiveQueryOutput(
        request_id=request_id,
        calls=empty,
        applied=applied,
        coverage=_coverage(empty),
        truncated=True,
    )
    return units.reply_chars(out.model_dump(mode="json"))


async def handle_live_query(input: LiveQueryInput) -> LiveQueryOutput:
    cap = settings.live_query_max_calls
    if len(input.calls) > cap:
        raise ValidationError(
            f"a live.query request holds at most {cap} calls",
            reason="limit_exceeded",
            setting="live_query_max_calls",
            limit=cap,
        )
    request_id = request_id_var.get() or uuid.uuid4().hex
    applied: list[Applied] = []
    deadline = time.monotonic() + _deadline_s(input.deadline_ms, applied) - PUBLICATION_RESERVE_S
    reach = broker.request_reach(current_auth())
    ids = [c.id or f"c{i}" for i, c in enumerate(input.calls)]
    chars = read_envelope.current_budget().chars
    # The rows every call reads are held under this request's lease until the handler
    # returns.
    with broker.result_lease():
        plans = await asyncio.gather(
            *(
                resolve(input.org, c, ids[i], reach, input.max_age_s)
                for i, c in enumerate(input.calls)
            )
        )
        legs = [p.leg for p in plans if isinstance(p, _Planned)]
        routed = [(i, p) for i, p in enumerate(plans) if isinstance(p, _Routed)]
        share = (
            None
            if chars is None or not routed
            else max(0, chars - _envelope_chars(request_id, ids, input.calls, applied))
            // len(input.calls)
        )
        # The first error cancels the legs and the other routers, and escapes once they
        # stopped, inside the lease.
        got = await gather_or_cancel(
            broker.run(legs, deadline, reach),
            *(_route(input.org, p, input.calls[i], reach, deadline, share) for i, p in routed),
        )
        leg_results = cast(list[LegResult], got[0])
        routed_results = dict(
            zip((i for i, _ in routed), cast(list[LiveCallResult], got[1:]), strict=True)
        )
        calls = await _assemble(plans, ids, iter(leg_results), routed_results, reach)
        calls = await _render_not_found(input.org, calls, reach)
    return LiveQueryOutput(
        request_id=request_id,
        calls=calls,
        applied=applied,
        coverage=_coverage(calls),
        truncated=any(c.truncated for c in calls),
    )


# ---- answers


async def _assemble(
    plans: Sequence[_Plan],
    ids: Sequence[str],
    leg_results: Iterator[LegResult],
    routed: Mapping[int, LiveCallResult],
    reach: LiveReach,
) -> list[LiveCallResult]:
    """Every call's answer in request order: a routed call's under the call's own id."""
    out: list[LiveCallResult] = []
    for i, plan in enumerate(plans):
        if isinstance(plan, LiveCallResult):
            out.append(plan)
        elif isinstance(plan, _Routed):
            out.append(routed[i].model_copy(update={"id": ids[i]}))
        else:
            out.append(await _answer(plan, next(leg_results), reach))
    return out


def _stats(r: LegResult) -> LiveCallStats | None:
    if r.stats is None:
        return None
    return LiveCallStats(
        elapsed_ms=r.stats.elapsed_ms,
        upstream_calls=r.stats.upstream_calls,
        rows_read=r.stats.rows_read,
        bytes_read=r.stats.bytes_read,
        cancel_confirmed=r.stats.cancel_confirmed,
    )


def _estimate(r: LegResult) -> LiveCallEstimate | None:
    e = r.estimate
    if e is None:
        return None
    return LiveCallEstimate(
        rows=e.rows,
        marks=e.marks,
        parts=e.parts,
        ceiling=e.ceiling,
        estimable=e.estimable,
        counts_withheld=e.counts_withheld,
    )


async def _answer(plan: _Planned, r: LegResult, reach: LiveReach) -> LiveCallResult:
    """A leg's result as its call's answer. An answered window that ends inside the
    operation's ingestion lag is provisional, as of the leg's own read (a cached result's
    read included), and one that read no rows carries the empty-window hint. An ad hoc
    answer is marked `generated` with its statement's digest, and a statement the guard
    refused carries its rewrite."""
    leg = plan.leg
    if r.state == "not_found":
        return not_found(leg.id, plan.op)
    if r.state == "unavailable" and r.reason == "reach_unverified":
        return _reach_unverified(leg.id, plan.op)
    rewrite = _rewrite(leg.registration.source_name, r)
    adhoc = leg.kind == "sql"
    if adhoc and r.reason == "sql_refused" and plan.row is not None and leg.lexed is not None:
        refusal = GuardRefusal.of_detail(r.detail)
        _log_refusal(refusal, leg.registration)
        named = await asyncio.to_thread(
            suggest.asked, leg.lexed.statement, leg.lexed.tokens, plan.row.database
        )
        rewrite = await suggestion_rewrite(plan.row, named, reach, refusal)
    answer = LiveCallResult(
        id=leg.id,
        op=plan.op,
        source=plan.source,
        status="ok" if r.state == "searched" else r.state,
        reason=r.reason,
        retry_after_s=r.retry_after_s,
        stats=_stats(r),
        estimate=_estimate(r),
        rewrite=rewrite,
        generated=adhoc,
        statement_digest=r.digest if adhoc else None,
    )
    table = r.table
    if table is None:
        return answer
    names = [c for c, _ in table.columns]
    rows = [dict(zip(names, row, strict=True)) for row in table.rows]
    exact = table.total_exact
    update: dict[str, Any] = {
        "columns": [(c, t) for c, t in table.columns],
        "rows": rows,
        "row_count": len(rows),
        "rows_total": table.total if exact else None,
        "rows_total_at_least": None if exact else table.total,
        "truncated": not exact,
        "as_of": r.as_of,
        "operation_digest": None if adhoc else r.digest,
    }
    op = leg.operation
    if op is not None and r.as_of is not None and r.state in ("searched", "partial"):
        update["complete_through"], update["provisional"] = completeness(op, leg.params, r.as_of)
    if op is not None and not rows and r.state == "searched" and window_of(op) is not None:
        update["hint"] = outcomes.EMPTY_WINDOW
    return answer.model_copy(update=update)


def _rewrite(name: str, r: LegResult) -> dict[str, Any] | None:
    """How to fix the leg's refusal: the runner's own keys, or those of the broker's
    reason."""
    if r.rewrite:
        return dict(r.rewrite)
    if r.reason == "upstream_error":
        cls = r.detail.get("class") or "other"
        identifier = r.detail.get("identifier") or None
        return {
            "class": cls,
            "identifier": identifier,
            "text": outcomes.upstream_error_text(name, cls, identifier),
        }
    if r.reason == "breaker_open":
        wait = r.retry_after_s or 0.0
        return {"text": outcomes.BREAKER_OPEN.format(name=name, retry_after_s=wait)}
    if r.reason == "registration_refused":
        return {"text": outcomes.REGISTRATION_REFUSED.format(name=name)}
    return None


def _coverage(calls: Sequence[LiveCallResult]) -> read_envelope.Coverage:
    """One leg per call, named by the live source it read (`live:<namespace>/<name>`), or
    by the address sent when it read none; a name that repeats is told apart by `#<n>`."""
    seen: dict[str, int] = {}
    legs: list[LegCoverage] = []
    for c in calls:
        base = f"live:{c.source.namespace}/{c.source.name}" if c.source else f"live:{c.op}"
        n = seen[base] = seen.get(base, 0) + 1
        tag = f"#{n}" if n > 1 else ""
        legs.append(
            LegCoverage(
                leg=base[: LEG_CHARS - len(tag)] + tag,
                state="searched" if c.status == "ok" else c.status,
                reason=c.reason,
                hits=c.row_count,
                ms=c.stats.elapsed_ms if c.stats is not None else None,
                retry_after_s=c.retry_after_s,
            )
        )
    return read_envelope.present_coverage(
        legs, empty=not any(c.row_count for c in calls), view="summary"
    )


# ---- close matches of a not_found call

# An operation the caller may call, by its address.
_Candidate = tuple[str, Operation]
# A live source the caller reads, by its `<namespace>/<name>`, with the operations of it
# the caller may call.
_Source = tuple[str, list[_Candidate]]


async def _candidates(org: str, reach: LiveReach) -> tuple[list[_Source], int]:
    """The live sources the caller reads with the operations it may call, the first by
    namespace and name, and how many it reads past those."""
    if reach.unreadable or reach.org != org:
        return [], 0
    namespaces = await sources.ready_namespaces(org, limit=_NAMESPACES_MAX)
    verdicts = await bounded_gather(_REACH_READS, (reach.admits(ns) for ns in namespaces))
    admitted = [ns for ns, ok in zip(namespaces, verdicts, strict=True) if ok is True]
    heads, total = await sources.ready_heads(org, admitted, limit=_HEADS_MAX)
    keys = [(str(h["namespace"]), str(h["source_name"]), str(h["active_spec"])) for h in heads]
    active = await spec_store.active_operations(org, keys)
    # One verdict per namespace and audience: most operations share an empty one.
    audiences: dict[tuple[str, tuple[str, ...]], bool] = {}
    out: list[_Source] = []
    for ns, name, _ in keys:
        ops: list[_Candidate] = []
        for a in active.get((ns, name), ()):
            op = a.operation
            seen = audiences.get((ns, op.audience))
            if seen is None:
                seen = audiences[(ns, op.audience)] = (
                    await reach.audience_admits(ns, op.audience) is True
                )
            if seen:
                ops.append((f"{ns}/{name}/{op.id}", op))
        if ops:
            out.append((f"{ns}/{name}", ops))
    return out, max(0, total - len(heads))


def _likeness(matcher: difflib.SequenceMatcher[str], text: str, floor: float) -> float:
    """How alike `text` is to the matcher's requested string; 0 when its cheap upper
    bounds already fall under `floor`."""
    matcher.set_seq1(text)
    if matcher.real_quick_ratio() < floor or matcher.quick_ratio() < floor:
        return 0.0
    return matcher.ratio()


async def _nearest_first(requested: str, found: Sequence[_Source]) -> list[_Source]:
    """`found` with the live sources whose `<namespace>/<name>` is most like the requested
    address's first, the earlier of two alike first."""
    matcher = difflib.SequenceMatcher()
    matcher.set_seq2(requested.rpartition("/")[0])
    near: list[float] = []
    for at, (prefix, _) in enumerate(found):
        if at % _YIELD_EVERY == 0:
            await asyncio.sleep(0)
        matcher.set_seq1(prefix)
        near.append(matcher.ratio())
    return [found[i] for i in sorted(range(len(found)), key=near.__getitem__, reverse=True)]


async def _ranked(requested: str, found: Sequence[_Source]) -> list[_Candidate]:
    """The operations most like `requested` by address or title, best first, at most
    `SUGGESTIONS_MAX` and each at least `_SUGGEST_CUTOFF` alike. Past `_RANKED_OPS`
    operations, only those of the live sources nearest the requested address are ranked,
    so a ranking costs about the same in any org; the event loop gets a turn every
    `_YIELD_EVERY` comparisons."""
    if sum(len(ops) for _, ops in found) > _RANKED_OPS:
        found = await _nearest_first(requested, found)
    chosen: list[_Candidate] = []
    for _, ops in found:
        if len(chosen) >= _RANKED_OPS:
            break
        chosen.extend(ops)
    matcher = difflib.SequenceMatcher()
    matcher.set_seq2(requested)
    # A min-heap of (likeness, -position, position): a later candidate only as alike as
    # one kept never displaces it, and once the heap is full only a candidate more alike
    # than its least is compared in full.
    top: list[tuple[float, int, int]] = []
    floor = _SUGGEST_CUTOFF
    for at, (address, op) in enumerate(chosen):
        if at % _YIELD_EVERY == 0:
            await asyncio.sleep(0)
        best = max(_likeness(matcher, address, floor), _likeness(matcher, op.title, floor))
        if best < floor:
            continue
        if len(top) < SUGGESTIONS_MAX:
            heapq.heappush(top, (best, -at, at))
        else:
            heapq.heappushpop(top, (best, -at, at))
        if len(top) == SUGGESTIONS_MAX:
            floor = top[0][0]
    return [chosen[at] for _, _, at in sorted(top, reverse=True)]


def _suggestion(address: str, op: Operation) -> dict[str, Any]:
    """A close match as a `not_found` call lists it: its parameters and an example call
    with the operation's golden parameters."""
    return {
        "op": address,
        "title": op.title,
        "params": [{"name": p.name, "type": p.type, "required": p.required} for p in op.params],
        "example": {"op": address, "params": dict(op.golden_params)},
    }


async def _render_not_found(
    org: str, calls: list[LiveCallResult], reach: LiveReach
) -> list[LiveCallResult]:
    """Fill the `rewrite` of every `not_found` call: its sentence and close matches,
    ranked once for each address the request repeats and for the first `_RANKINGS_MAX`
    addresses only. Close matches are best effort: a store that fails while they are read
    leaves every call its sentence alone."""
    if not any(c.status == "not_found" for c in calls):
        return calls
    try:
        found, unsearched = await _candidates(org, reach)
    except Exception as e:  # noqa: BLE001 — close matches are best effort; the answered calls stand
        log.warning("live.query close matches unread: %s", type(e).__name__)
        found, unsearched = [], 0
    # None: an address past the first `_RANKINGS_MAX`, not ranked.
    ranked: dict[str, list[_Candidate] | None] = {}
    out: list[LiveCallResult] = []
    for c in calls:
        if c.status != "not_found":
            out.append(c)
            continue
        requested = c.op[:_OP_CHARS]
        if requested not in ranked:
            ranked[requested] = (
                await _ranked(requested, found) if len(ranked) < _RANKINGS_MAX else None
            )
        matches = ranked[requested]
        text = outcomes.UNKNOWN_OPERATION.format(op=requested)
        if matches:
            text += outcomes.CLOSE_MATCHES.format(ops=", ".join(a for a, _ in matches))
        if matches is not None and unsearched:
            text += outcomes.NOT_SEARCHED.format(n=unsearched)
        rewrite = {"operations": [_suggestion(a, op) for a, op in matches or ()], "text": text}
        out.append(c.model_copy(update={"rewrite": rewrite, "source": None}))
    return out
