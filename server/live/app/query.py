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

The calls share the reply budget fairly (`_plan`): a call within its share answers
whole, and a larger one answers the whole rows that fit, with the rest stored as a
handle its `cut.next` pages (`handles`). A `handle` request reads such a page from Loom's
store, never upstream, under the same rules. Each call carries a receipt over every row
it read, whatever its format and however many rows the reply carries.
"""

from __future__ import annotations

import asyncio
import bisect
import difflib
import heapq
import itertools
import logging
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Final, Protocol, cast

from server.auth.context import current_auth
from server.code.domain import units
from server.core import read_envelope
from server.core.background import bounded_gather, gather_or_cancel
from server.core.datetimes import utc_now
from server.core.errors import ValidationError
from server.core.logging_config import request_id_var
from server.core.naming import validate_namespace_name
from server.core.read_envelope import (
    LEG_CHARS,
    Applied,
    Cut,
    CutReason,
    LegCoverage,
    NextCall,
    ReplyBudget,
)
from server.live.api.models import (
    PAGE_LIMIT_DEFAULT,
    LiveCallEstimate,
    LiveCallIn,
    LiveCallResult,
    LiveCallSource,
    LiveCallStats,
    LiveHandleRef,
    LiveQueryInput,
    LiveQueryOutput,
    LiveReceipt,
)
from server.live.api.models_sources import RESERVED_NAMES
from server.live.app import broker, engines, handles, registrations
from server.live.app import sources as source_handlers
from server.live.app.handles import HandleOrigin, HandleOwner, HandleRef, HandleRows
from server.live.app.reach import LiveReach
from server.live.domain import (
    cards,
    digests,
    fairshare,
    formats,
    outcomes,
    receipts,
    schema_text,
    sqltext,
    suggest,
)
from server.live.domain.formats import Format
from server.live.domain.guard import GuardRefusal
from server.live.domain.model import (
    NAME_PATTERN,
    OPERATION_PATTERN,
    JsonValue,
    Leg,
    LegResult,
    Operation,
    Registration,
    ResultTable,
    SourceRow,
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
from server.observability import degradations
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
# not a setting: the trims of the previews after the first fit, each by what the reply is
# over; past them every preview is emptied
_TRIMS: Final = 3
# A handle id and expiry at least as long as any a store names, for the measure of the
# reply before its handles are stored (`_plan`).
_PLACEHOLDER_ID: Final = "lh_" + "z" * 10 + "_" + "0" * 32
_PLACEHOLDER_EXPIRY: Final = datetime(9999, 12, 31, 23, 59, 59, 999_999, tzinfo=UTC)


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
    """A call that runs: its leg, the source the caller reads, the address it sent, its
    parameters as bound, the call itself, and for an ad hoc statement the source's row
    its refusal's rewrite reads."""

    leg: Leg
    source: LiveCallSource
    op: str
    bound: Bound
    call: LiveCallIn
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
        max_rows=call.max_rows,
        fields=fields,
        named=True,
        max_age_s=max_age_s,
        estimate_only=call.estimate_only,
    )
    return _Planned(leg, source, call.op, bound, call)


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
    statement = digests.statement_digest(sql)
    adhoc = {"generated": True, "statement_digest": statement}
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
        max_rows=call.max_rows,
        named=True,
        estimate_only=call.estimate_only,
    )
    # A statement binds no parameters: its receipt and handle name the statement's digest
    # where an operation's name its parameters'.
    bound = Bound(values={}, resolved={}, digest=statement)
    return _Planned(leg, source, address, bound, call, row)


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


async def suggestion_rewrite(
    row: SourceRow,
    named: suggest.Asked,
    reach: LiveReach,
    refusal: GuardRefusal | None,
) -> dict[str, Any]:
    """The `rewrite` of an ad hoc call refused `sql_disabled` (`refusal` None) or
    `sql_refused`: the rule's sentence and name, the source's operations the caller's
    audience admits that best match what the statement names (`suggest.rank_operations`),
    and an excerpt of the schema of the tables it most likely meant, each naming its
    schema card, within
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
    ranked = suggest.rank_operations(named, ops, row.database)[: suggest.OPERATIONS_MAX]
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
    first = ranked[0] if ranked else None
    tables = suggest.excerpt_tables(named, first, row.objects, row.database)
    described = {o.object: o for o in schema_text.objects_from_json(row.objects_json)}
    prefix = f"{row.namespace}/{row.source_name}"
    return suggest.bounded_rewrite(
        {"text": text, "rule": refusal.rule if refusal is not None else None},
        [_suggestion(f"{prefix}/{op.id}", op) for op in ranked],
        [described[t] for t in tables if t in described],
        {t: cards.card_address(row.source_name, t) for t in tables},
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


def _handle_ttl_s(requested: int | None, applied: list[Applied]) -> float:
    """How long a handle this request stores lives: `handle_ttl_s`, at most
    `live_handle_ttl_s` (a longer one named in `applied`), or that setting when unset."""
    ceiling = settings.live_handle_ttl_s
    if requested is None:
        return ceiling
    if requested > ceiling:
        applied.append(
            Applied(
                field="handle_ttl_s",
                requested=requested,
                served=ceiling,
                setting="live_handle_ttl_s",
            )
        )
        return ceiling
    return requested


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
    request_id = request_id_var.get() or uuid.uuid4().hex
    if input.handle is not None:
        # The page's rows are held under this request's lease until the handler returns.
        with broker.result_lease():
            return await _handle_page(input, input.handle, request_id)
    requested = input.calls or []
    cap = settings.live_query_max_calls
    if len(requested) > cap:
        raise ValidationError(
            f"a live.query request holds at most {cap} calls",
            reason="limit_exceeded",
            setting="live_query_max_calls",
            limit=cap,
        )
    applied: list[Applied] = []
    deadline = time.monotonic() + _deadline_s(input.deadline_ms, applied) - PUBLICATION_RESERVE_S
    ttl_s = _handle_ttl_s(input.handle_ttl_s, applied)
    reach = broker.request_reach(current_auth())
    ids = [c.id or f"c{i}" for i, c in enumerate(requested)]
    budget = read_envelope.current_budget()
    chars = budget.chars
    # The rows every call reads are held under this request's lease until the handler
    # returns.
    with broker.result_lease():
        plans = await asyncio.gather(
            *(
                resolve(input.org, c, ids[i], reach, input.max_age_s)
                for i, c in enumerate(requested)
            )
        )
        legs = [p.leg for p in plans if isinstance(p, _Planned)]
        routed = [(i, p) for i, p in enumerate(plans) if isinstance(p, _Routed)]
        share = (
            None
            if chars is None or not routed
            else max(0, chars - _envelope_chars(request_id, ids, requested, applied))
            // len(requested)
        )
        # The first error cancels the legs and the other routers, and escapes once they
        # stopped, inside the lease.
        got = await gather_or_cancel(
            broker.run(legs, deadline, reach),
            *(_route(input.org, p, requested[i], reach, deadline, share) for i, p in routed),
        )
        leg_results = cast(list[LegResult], got[0])
        routed_results = dict(
            zip((i for i, _ in routed), cast(list[LiveCallResult], got[1:]), strict=True)
        )
        calls, done = await _assemble(plans, ids, iter(leg_results), routed_results, reach)
        calls = await _render_not_found(input.org, calls, reach)
        out = LiveQueryOutput(request_id=request_id, calls=calls, applied=applied)
        owner = handles.owner_of(reach)
        return await _plan(
            out, done, budget, store=lambda cut: _store_handles(input.org, cut, owner, ttl_s)
        )


# ---- answers


@dataclass(slots=True, eq=False)
class _Done:
    """A call that read rows, as the planner shares the reply budget by them."""

    # The call's position in the answer, and its answer without rows.
    at: int
    base: LiveCallResult
    table: ResultTable
    fmt: Format
    receipt: LiveReceipt | None = None
    # The namespace its rows were read in, and what a cut stores beside them; None for a
    # page read, which stores nothing.
    namespace: str = ""
    origin: HandleOrigin | None = None
    tried: bool = False
    # The handle `next` pages (a page read's own, or the one stored for a cut) and the
    # rows it holds, when known.
    handle_id: str = ""
    handle: LiveHandleRef | None = None
    held: int | None = None
    # The first row's position in the handle, whether rows past `table` are stored, what
    # a cut before them names, and the rows a `next` asks for at most.
    offset: int = 0
    more: bool = False
    more_reason: CutReason = "limit"
    page_limit: int = PAGE_LIMIT_DEFAULT
    # The call's max_rows stopped the read: a cut with no next.
    capped: bool = False
    constants: dict[str, JsonValue] = field(default_factory=dict)
    # prefix[k]: the characters the first k rows add to the reply.
    prefix: list[int] = field(default_factory=lambda: [0])
    inline: int = 0
    refusal: dict[str, Any] | None = None


# Stores the rows of cut calls, a ref for each; None for rows not stored.
_Store = Callable[[Sequence[_Done]], Awaitable[Sequence[HandleRef | None]]]


async def _assemble(
    plans: Sequence[_Plan],
    ids: Sequence[str],
    leg_results: Iterator[LegResult],
    routed: Mapping[int, LiveCallResult],
    reach: LiveReach,
) -> tuple[list[LiveCallResult], list[_Done]]:
    """Every call's answer in request order, a routed call's under the call's own id, and
    the calls that read rows, which the planner fills in."""
    out: list[LiveCallResult] = []
    done: list[_Done] = []
    for i, plan in enumerate(plans):
        if isinstance(plan, LiveCallResult):
            out.append(plan)
        elif isinstance(plan, _Routed):
            out.append(routed[i].model_copy(update={"id": ids[i]}))
        else:
            r = next(leg_results)
            out.append(await _answer(plan, r, reach))
            if r.table is not None:
                done.append(_read(i, plan, r, r.table, out[-1]))
    return out, done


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
    """A leg's result as its call's answer, without its rows. An answered window that
    ends inside the operation's ingestion lag is provisional, as of the leg's own read (a
    cached result's read included), and one that read no rows carries the empty-window
    hint. An ad hoc answer is marked `generated` with its statement's digest, and a
    statement the guard refused carries its rewrite."""
    leg = plan.leg
    if r.state == "not_found":
        return not_found(leg.id, plan.op)
    if r.state == "unavailable" and r.reason == "reach_unverified":
        return _reach_unverified(leg.id, plan.op)
    rewrite = _rewrite(leg.registration.source_name, r)
    if rewrite is not None and rewrite.get("class") == "unknown_identifier":
        rewrite = await _drifted(leg.registration, plan.row, rewrite)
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
        as_of=r.as_of if r.table is not None else None,
        stats=_stats(r),
        estimate=_estimate(r),
        operation_digest=r.digest if r.table is not None and not adhoc else None,
        rewrite=rewrite,
        generated=adhoc,
        statement_digest=r.digest if adhoc else None,
    )
    op = leg.operation
    if r.table is None or op is None:
        return answer
    update: dict[str, Any] = {}
    if r.as_of is not None and r.state in ("searched", "partial"):
        update["complete_through"], update["provisional"] = completeness(op, leg.params, r.as_of)
    if not r.table.rows and r.state == "searched" and window_of(op) is not None:
        update["hint"] = outcomes.EMPTY_WINDOW
    return answer.model_copy(update=update)


def _read(at: int, plan: _Planned, r: LegResult, table: ResultTable, base: LiveCallResult) -> _Done:
    """A call that read rows: its receipt over every row read, and what a cut stores."""
    leg, bound, call = plan.leg, plan.bound, plan.call
    reg = leg.registration
    digest = receipts.result_digest_of(plan.op, bound.digest, table.columns, table.rows_sha256)
    return _Done(
        at=at,
        base=base,
        table=table,
        fmt=call.format,
        receipt=LiveReceipt(
            digest=digest,
            op=plan.op,
            params=bound.resolved,
            params_digest=bound.digest,
            rows=len(table.rows),
        ),
        namespace=reg.namespace,
        origin=HandleOrigin(
            source_id=reg.source_id,
            source_name=reg.source_name,
            op_address=plan.op,
            digest=r.digest,
            params_digest=bound.digest,
            audience=leg.operation.audience if leg.operation is not None else (),
            call=call.model_dump(mode="json", exclude={"id"}, exclude_defaults=True),
        ),
        held=len(table.rows),
        capped=r.state == "searched" and leg.max_rows is not None and not table.total_exact,
    )


async def _store_handles(
    org: str, cut: Sequence[_Done], owner: HandleOwner, ttl_s: float
) -> Sequence[HandleRef | None]:
    """Store every row each cut call read, its preview's too, so its handle pages the
    whole result in order. A store that fails drops the calls' `next`, never the reply."""
    results = []
    for d in cut:
        assert d.origin is not None
        results.append(
            HandleRows(
                rows_by_namespace={d.namespace: d.table.rows},
                columns=d.table.columns,
                origin=d.origin,
                rows_total=d.table.total,
                total_exact=d.table.total_exact,
                sizes=d.table.sizes,
            )
        )
    try:
        return await handles.store(org, results, owner=owner, ttl_s=ttl_s)
    except Exception as e:  # noqa: BLE001 — an unstored handle drops the continuation, never the reply
        log.warning("live.query handle unstored: %s", type(e).__name__)
        degradations.partial("live.query", "live_handle_unstored", e)
        return [None] * len(cut)


async def _store_cuts(done: Sequence[_Done], store: _Store | None) -> None:
    """Store the rows of every cut call not stored yet, all at once; a call is tried
    once."""
    if store is None:
        return
    cut = [
        d
        for d in done
        if d.origin is not None
        and not d.tried
        and d.refusal is None
        and d.inline < len(d.table.rows)
    ]
    if not cut:
        return
    for d in cut:
        d.tried = True
    for d, ref in zip(cut, await store(cut), strict=True):
        if ref is not None:
            d.handle_id, d.handle = ref.handle_id, _handle_ref(ref)


def _handle_ref(ref: HandleRef) -> LiveHandleRef:
    return LiveHandleRef(
        id=ref.handle_id,
        expires_at=ref.expires_at,
        bytes=ref.bytes,
        rows_total=ref.rows_total if ref.total_exact else None,
        rows_total_at_least=None if ref.total_exact else ref.rows_total,
    )


def _placeholder_ref(table: ResultTable) -> LiveHandleRef:
    """The handle a store of `table` answers, with the longest id and expiry."""
    stored = handles.stored_bytes(table.sizes)
    ref = HandleRef(_PLACEHOLDER_ID, _PLACEHOLDER_EXPIRY, table.total, table.total_exact, stored)
    return _handle_ref(ref)


async def _plan(
    out: LiveQueryOutput, done: Sequence[_Done], budget: ReplyBudget, *, store: _Store | None
) -> LiveQueryOutput:
    """`out` with each call that read rows filled in, fitted to the reply budget.

    A call's need is what its rows add to the reply, from the sizes measured as they were
    read. The reply with no rows at all (the skeleton) is measured once, with each call
    that can store its rows answered as a cut whose handle and `next` are as long as any
    it is given, so the cuts never take the reply past the budget; a call that answers
    whole leaves that room unused. What the skeleton leaves is shared by
    `fairshare.allocate`. A call within its share answers whole; another answers the
    whole rows that fit its share, found by bisection, and `store` keeps all its rows for
    its `next`. A call whose first row needs more than all that is left answers
    `reply_budget_too_small`, and its share goes to the others. The filled reply is
    measured again, and what it is over taken from the largest previews; a routed call
    arrives fitted to its own share and is never cut."""
    reason = budget.cut_reason
    for d in done:
        if d.fmt == "table":
            d.constants = await asyncio.to_thread(formats.constants_of, d.table)
    if budget.chars is None:
        # No budget, as over HTTP with no reply_chars: whole, as live_result_max_bytes read it.
        for d in done:
            d.inline = len(d.table.rows)
        return await asyncio.to_thread(_fill, out, done, reason)
    for d in done:
        if d.fmt == "csv":
            sizes = await asyncio.to_thread(formats.row_sizes, d.table, d.fmt, d.constants)
        else:
            sizes = formats.row_sizes(d.table, d.fmt, d.constants)
        d.prefix = list(itertools.accumulate(sizes, initial=0))
    # The transport names what set every budget it binds; one that names nothing is the
    # call's, never a planner that raises.
    bound_by = budget.bound_by or "call"
    skeleton = _measure(_fill(out, done, reason, placeholder=store is not None), budget)
    available = max(0, budget.chars - skeleton)
    for d in done:
        first = d.prefix[1] if len(d.prefix) > 1 else 0
        if first > available:
            least = skeleton + first
            d.refusal = {
                "min_reply_chars": least,
                "bound_by": bound_by,
                "text": outcomes.REPLY_BUDGET_TOO_SMALL.format(
                    min_reply_chars=least, bound_by=bound_by
                ),
            }
    shares = fairshare.allocate([0 if d.refusal else d.prefix[-1] for d in done], available)
    for d, share in zip(done, shares, strict=True):
        if d.refusal is None:
            d.inline = bisect.bisect_right(d.prefix, share) - 1
    await _store_cuts(done, store)
    fitted = _fill(out, done, reason)
    over = _measure(fitted, budget) - budget.chars
    for _ in range(_TRIMS):
        if over <= 0:
            return fitted
        if not _trim(done, over):
            return fitted  # only routed calls or refusals hold what is over
        await _store_cuts(done, store)
        fitted = _fill(out, done, reason)
        over = _measure(fitted, budget) - budget.chars
    if over > 0:
        for d in done:
            d.inline = 0
        await _store_cuts(done, store)
        fitted = _fill(out, done, reason)
    return fitted


def _trim(done: Sequence[_Done], over: int) -> bool:
    """Take `over` characters of rows from the previews, the largest first, a whole row
    at a time; False when no call holds a row."""
    previews = sorted((d for d in done if d.inline), key=lambda d: -d.prefix[d.inline])
    for d in previews:
        if over <= 0:
            break
        held = d.prefix[d.inline]
        d.inline = max(0, bisect.bisect_right(d.prefix, held - over) - 1)
        over -= held - d.prefix[d.inline]
    return bool(previews)


def _measure(out: LiveQueryOutput, budget: ReplyBudget) -> int:
    """The reply by `units.reply_chars`, which is MCP's measure and bounds HTTP's, with
    what the transport adds after the handler: the clamp of the call's `reply_chars` in
    `applied` and the request's `degraded` notes."""
    payload = out.model_dump(mode="json")
    if budget.clamped_from is not None:
        payload = read_envelope.with_clamp(payload, budget)
    if notes := degradations.current():
        payload["degraded"] = notes
    return units.reply_chars(payload)


def _fill(
    out: LiveQueryOutput, done: Sequence[_Done], reason: CutReason, *, placeholder: bool = False
) -> LiveQueryOutput:
    """`out` with each call of `done` holding its first `inline` rows; with `placeholder`,
    each cut that can store its rows names a handle as long as a stored one."""
    calls = list(out.calls)
    for d in done:
        calls[d.at] = _entry(d, reason, placeholder=placeholder)
    return out.model_copy(
        update={
            "calls": calls,
            "coverage": _coverage(calls),
            "truncated": any(c.truncated for c in calls),
        }
    )


def _entry(d: _Done, reason: CutReason, *, placeholder: bool = False) -> LiveCallResult:
    """A call's answer with its first `inline` rows: a cut short of its rows names the
    rest (`next`, when they are stored), and one its max_rows stopped says so. With
    `placeholder`, a cut that can store its rows names a handle and a `next` at least as
    long as any fill of the call stores and names."""
    if d.refusal is not None:
        return d.base.model_copy(
            update={"status": "refused", "reason": "reply_budget_too_small", "rewrite": d.refusal}
        )
    table, n = d.table, d.inline
    rendered = formats.render(table, d.fmt, n, d.constants)
    cut: Cut | None = None
    handle_id, handle = d.handle_id, d.handle
    if n < len(table.rows) or d.more:
        served = d.offset + n
        remaining = None if d.held is None else d.held - served
        if placeholder and d.origin is not None:
            # The longest id and expiry, and the furthest offset beside the most rows left.
            handle_id, handle = _PLACEHOLDER_ID, _placeholder_ref(table)
            served = d.offset + len(table.rows)
        nxt = None
        if handle_id:
            limit = d.page_limit if remaining is None else max(1, min(d.page_limit, remaining))
            arguments: dict[str, Any] = {"handle": handle_id, "offset": served, "limit": limit}
            if d.fmt != "objects":
                arguments["format"] = d.fmt
            nxt = NextCall(op="live.query", arguments=arguments)
        cut = Cut(
            reason=reason if n < len(table.rows) else d.more_reason, remaining=remaining, next=nxt
        )
    elif d.capped:
        cut = Cut(reason="limit")
    exact = table.total_exact
    return d.base.model_copy(
        update={
            "columns": list(table.columns),
            "rows": rendered.rows,
            "constants": rendered.constants,
            "row_count": n,
            "rows_total": table.total if exact else None,
            "rows_total_at_least": None if exact else table.total,
            "truncated": cut is not None or not exact,
            "cut": cut,
            "handle": handle if cut is not None else None,
            "receipt": d.receipt,
        }
    )


async def _handle_page(input: LiveQueryInput, handle_id: str, request_id: str) -> LiveQueryOutput:
    """A page of a stored handle, read from Loom's store alone and fitted to the reply
    budget as a call is, with no new handle: a page cut short names the next offset of the
    same handle. An unknown handle and another caller's answer alike; an expired one is a
    tool error that names the call that made it, for the caller that did. Its rows count
    against the process's bound on live rows under the request's result lease, as a
    call's do: a window the bound cuts short names the next offset with `cut.reason: cap`,
    and one it grants no row of answers `skipped: budget`."""
    reach = broker.request_reach(current_auth())
    got = await handles.read(
        input.org,
        handle_id,
        reach,
        offset=input.offset,
        limit=input.limit,
        reserve=broker.reserve_result_bytes,
    )
    if isinstance(got, handles.HandleMissing):
        missing = LiveCallResult(
            id="handle",
            op="",
            status="not_found",
            reason="handle_not_found",
            rewrite={"text": outcomes.HANDLE_NOT_FOUND},
        )
        return LiveQueryOutput(
            request_id=request_id, calls=[missing], coverage=_coverage([missing])
        )
    if isinstance(got, handles.HandleExpired):
        at = got.expired_at.isoformat()
        again = {} if got.call is None else {"next": _again(got.call)}
        raise ValidationError(
            outcomes.HANDLE_EXPIRED.format(expired_at=at),
            reason="handle_expired",
            expired_at=at,
            **again,
        )
    if got.held_back and not got.rows:
        skipped = LiveCallResult(id="handle", op=got.op_address, status="skipped", reason="budget")
        return LiveQueryOutput(
            request_id=request_id, calls=[skipped], coverage=_coverage([skipped])
        )
    page = _Done(
        at=0,
        base=LiveCallResult(id="handle", op=got.op_address, status="ok"),
        table=ResultTable(
            columns=got.columns,
            rows=got.rows,
            total=got.rows_total,
            total_exact=got.total_exact,
            sizes=got.sizes,
        ),
        fmt=input.format,
        handle_id=handle_id,
        held=got.rows_total if got.total_exact else None,
        offset=got.offset,
        more=got.more,
        more_reason="cap" if got.held_back else "limit",
        page_limit=input.limit,
    )
    out = LiveQueryOutput(request_id=request_id, calls=[page.base])
    return await _plan(out, [page], read_envelope.current_budget(), store=None)


def _again(call: Mapping[str, Any]) -> dict[str, Any]:
    """The call that makes an expired handle's result again, as a `next` names it."""
    return NextCall(op="live.query", arguments={"calls": [dict(call)]}).model_dump()


async def _drifted(
    reg: Registration, row: SourceRow | None, rewrite: dict[str, Any]
) -> dict[str, Any]:
    """An `unknown_identifier` rewrite that names the schema card listing the identifier
    as of the last check (`card`), when a table of the source held it then."""
    identifier = rewrite.get("identifier")
    if not identifier:
        return rewrite
    if row is None:
        row = await registrations.row(reg.org, reg.namespace, reg.source_name)
    if row is None:
        return rewrite
    obj = cards.section_for(schema_text.objects_from_json(row.objects_json), str(identifier))
    if obj is None:
        return rewrite
    address = cards.card_address(reg.source_name, obj)
    return {**rewrite, "card": address, "text": cards.drift_text(str(identifier), address, obj)}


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
