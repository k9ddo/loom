"""The one path of every live leg: reach, cache, in-flight shares, breaker, deadline, upstream
budget, span and one audit row each.

`run(legs, deadline, reach)` classifies every leg first (the caller's reach on the leg's
namespace and the operation's audience, the caller's identity, whether the registration
serves: `registrations.serving_state`, which refuses a registered upstream whose last
passing check is past its maximum age), all reads at once, then starts every admitted leg
in the same loop turn, so their starts differ by less than 50 ms. Each leg then:

- answers from this process's cache when its operation has a cache time and an entry of
  the same call, by the same principal set, is younger than the leg's serve bound (the
  operation's cache time, the registration's permission lag, the request's `max_age_s`
  and `live_cache_ttl_max_s`, the lowest of them); identical legs that miss share one
  upstream call asked within that bound, whose result is stored for later legs, and share
  one second call when the first leg's own time ended the first;
- takes a slot of its org's in-flight share and of its registration's `max_in_flight` in
  this process (`org_cap`): a leg over either waits in arrival order and reads
  `skipped: budget` once less than `live_leg_min_ms` would be left;
- asks its registration's breaker (`SourceCircuit` per process, its thresholds the
  `live_breaker_*` settings) and reads `unavailable: breaker_open` with the cooldown left
  when it refuses;
- runs under its own deadline, the request's cut less a cancel window for a ClickHouse
  leg, inside a span named after its operation (`live <operation>`, `live search
  <source>`, `live adhoc <source>`) whose `traceparent` the runner sends upstream, and
  inside the upstream budget scope of its credential (`budget_scope`), at the limits an
  admin declared for its source (`Leg.declared`), which every call the runner sends
  draws from:
  a budget that refuses reads `rate_limited` with the wait, a budget store that cannot
  answer reads `unavailable`, and neither sends anything;
- runs once more after a transient failure, a runner's or a dropped connection under
  whatever error its client raised, while `live_leg_min_ms` is left;
- counts the items its runner placed outside the registration's scope in
  `withheld.unplaceable`.

One rule (`outcomes.breaker_verdict`) judges every final outcome, returned or raised. A
leg still running at the request's cut reads `cut_off: deadline`, and a cancelled run
cancels its legs, but a shared call runs on to its own deadline and stores its result.
Each leg leaves one `live.leg` audit row (`live.service_run` for Loom's own legs), holding
ids, counts and digests, never a value; the rows of a run go in one fail-open insert per
namespace, awaited through a shield so a late cancel never drops one.
Per-process breakers report their transitions as `live.breaker` audit rows, which
`leg_states` reads across the deployment. Under private work a leg's metric, span and log
lines are dropped, as all of that work's are, and its audit row names only its
registration and operation: its state, reason, counts and time, and its breaker's
transitions, say what a person's own account answered, which no reader of the namespace
may learn.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import math
import secrets
import time
from collections import deque
from collections.abc import Callable, Coroutine, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Literal

import httpx

from server.auth.context import principal_of
from server.auth.reader_identity import reader_subject
from server.clients import _vendor, github, linear, upstream_draw
from server.core import (
    admission,
    instances,
    request_work,
    tenant_slots,
    upstream_budget,
    web_workers,
)
from server.core.background import TaskSet, retrieve_task
from server.core.ch import get_client
from server.core.datetimes import utc_now
from server.core.diagnostics import codes_only
from server.core.logging_config import request_id_var
from server.core.read_envelope import LegState
from server.core.single_flight import SingleFlight
from server.core.ttl_cache import TtlCache
from server.core.upstream_budget import Declared
from server.live.app import registrations
from server.live.app.reach import LiveReach
from server.live.domain import digests, outcomes
from server.live.domain import spec as spec_domain
from server.live.domain.model import (
    ADHOC_OPERATION,
    CANCEL_WAIT_S,
    SYSTEM_ACTOR,
    Engine,
    EngineAnswer,
    Leg,
    LegContext,
    LegFailure,
    LegResult,
    LegStats,
    Operation,
    Registration,
)
from server.live.store import audit_reads
from server.memory.app.provenance import writer_actor
from server.observability import audit, metrics, otel
from server.operations.base import Role
from server.settings import settings
from server.tracker.domain.source_circuit import SourceCircuit

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo

log = logging.getLogger(__name__)

# The time a run keeps after its last leg for the audit insert and the caller's
# assembly: every leg is cut this long before the run's deadline.
# not a setting: a share of the caller's deadline
_RESERVE_S = 0.05
# How long legs at the cut get to end by their own deadline before they are cancelled.
# not a setting: a share of the caller's deadline
_UNWIND_S = 0.1
# not a setting: a memory bound; an evicted breaker restarts closed
_BREAKERS_MAX = 4096
_BREAKERS: TtlCache[tuple[str, str], SourceCircuit] = TtlCache(
    math.inf, name="live.breakers", maxsize=_BREAKERS_MAX
)
# Breaker transition rows, and the leg rows of every run (shielded when awaited).
_TASKS = TaskSet()

# Legs one request may run at once in any process, within the org's cap.
# not a setting: the floor of a request's fan-out, alike on every deployment
ORG_FLOOR: Final = 4

# not a setting: the cache's weight bound holds at least this many of the largest results
# it keeps, so one result never empties it: 8 MiB of row JSON at the 256 MiB ceiling
_ENTRIES_MIN: Final = 4
# not a setting: Python tuples of strings and numbers hold about this many times their JSON
_PY_PER_JSON_BYTE: Final = 8
# The leg kinds the cache answers: a search or re-read leg is renewed or re-read instead.
_CACHED_KINDS: Final = frozenset({"op", "sql", "promql"})
# What an upstream, or its credential's budget, raises when it refuses a call for its
# rate: each client raises its own error from a budget's refusal and from a 429.
_RATE_LIMITED: Final = (
    upstream_draw.BudgetDenied,
    _vendor.RateLimited,
    linear.RateLimited,
    github.RateLimited,
)
# What a dropped connection raises, under the error each client raises from it; a
# timeout is none of them. A runner whose driver wraps a dropped connection in an error of
# its own marks the failure `LegFailure(transient=True)` itself.
_DROPPED: Final = (ConnectionError, httpx.NetworkError, httpx.RemoteProtocolError)
# What a leg never runs again after, even raised from a dropped connection: a rate limit,
# and a budget store that did not answer, which sent nothing.
_NOT_RETRIED: Final = (*_RATE_LIMITED, upstream_budget.Unavailable)


def org_cap() -> int:
    """This process's share of `live_legs_in_flight_per_org`, never below the lower of
    the cap and `ORG_FLOOR`, so up to `ORG_FLOOR` legs of one request never wait for each
    other when the processes outnumber the cap. Its legs past the share wait for its own
    slots."""
    cap = settings.live_legs_in_flight_per_org
    return max(tenant_slots.process_share(cap), min(cap, ORG_FLOOR))


@functools.cache
def memory_share() -> float:
    """This process's share of its container's memory, read once: the limit over the web
    processes, or half of it on chDB, whose engine shares the process. Infinite when the
    limit cannot be read."""
    return web_workers.process_share(chdb=settings.storage == "chdb", workers=settings.web_workers)


# The live rows one process holds at once, as a share of its memory and within a floor
# and a ceiling of row JSON: about 8 Python bytes stand for each.
# not a setting: a share of the process's memory, sized on every deployment alike
_RESULT_SHARE: Final = 32
_RESULT_FLOOR: Final = 8 * admission.MIB
_RESULT_CEILING: Final = 128 * admission.MIB


@functools.cache
def result_bytes_per_process() -> int:
    """The bytes of live rows this process holds at once across its requests: a 32nd of
    its memory share (32 MiB of row JSON for 1 GiB, about 256 MiB of Python rows), at
    least 8 MiB and at most 128 MiB."""
    # True division: a share that cannot be read is infinite, and inf // 32 is NaN.
    return int(min(max(memory_share() / _RESULT_SHARE, _RESULT_FLOOR), _RESULT_CEILING))


@dataclass(slots=True, eq=False)
class _Lease:
    """The result bytes reserved under one lease, given back when it closes."""

    held: int = 0
    closed: bool = False


class _ResultBytes:
    """The result bytes this process's open leases hold. One event loop: no lock."""

    def __init__(self) -> None:
        self.reserved = 0

    def take(self, lease: _Lease, n: int, *, past_bound: bool) -> bool:
        if lease.closed or (not past_bound and self.reserved + n > result_bytes_per_process()):
            return False
        self.reserved += n
        lease.held += n
        return True

    def give_back(self, lease: _Lease) -> None:
        lease.closed = True
        self.reserved -= lease.held
        lease.held = 0


_RESULTS = _ResultBytes()
_LEASE: ContextVar[_Lease | None] = ContextVar("live_result_lease", default=None)


@contextmanager
def result_lease(*, own: bool = False) -> Iterator[None]:
    """Hold the result bytes the legs run inside reserve, and give every one back on
    exit. Joins the lease already open in this context, unless `own`: a shared call,
    which runs in a copy of its first caller's context, opens its own, so its rows are
    given back when it ends and not when that caller does."""
    if not own and _LEASE.get() is not None:
        yield
        return
    lease = _Lease()
    token = _LEASE.set(lease)
    try:
        yield
    finally:
        _LEASE.reset(token)
        _RESULTS.give_back(lease)


def _open_lease() -> _Lease:
    lease = _LEASE.get()
    if lease is None:
        # A reservation outside a lease would never be given back.
        raise RuntimeError("live result bytes reserved outside a result lease")
    return lease


def reserve_result_bytes(n: int) -> bool:
    """Reserve `n` more bytes of rows under the open lease; False when the process holds
    `result_bytes_per_process()` already, or the lease has closed. Raises RuntimeError
    outside a lease."""
    return _RESULTS.take(_open_lease(), n, past_bound=False)


def hold_result_bytes(n: int) -> None:
    """Count `n` bytes of rows already read, a shared call's, under the open lease, past
    the bound: the rows exist, and the lease gives them back with the rest."""
    _RESULTS.take(_open_lease(), n, past_bound=True)


@dataclass(slots=True, eq=False)
class _Waiter:
    reg: Registration
    # Set by `give` once the slot is counted for this waiter.
    granted: asyncio.Future[None]


def _bump[K](counts: dict[K, int], key: K, n: int) -> None:
    left = counts.get(key, 0) + n
    if left > 0:
        counts[key] = left
    else:
        counts.pop(key, None)


class _Caps:
    """This process's live legs in flight per org and per registration. A leg over its
    org's share or its registration's `max_in_flight`, a limit of each process that is
    never divided, waits for a slot in arrival order until `until`, then is refused. One
    event loop: a slot is counted in the step that checks it, so no lock is needed."""

    def __init__(self) -> None:
        self._org: dict[str, int] = {}
        self._reg: dict[tuple[str, str], int] = {}
        self._waiting: deque[_Waiter] = deque()

    def _fits(self, reg: Registration) -> bool:
        return (
            self._org.get(reg.org, 0) < org_cap()
            and self._reg.get((reg.org, reg.source_id), 0) < reg.limits.max_in_flight
        )

    def _count(self, reg: Registration, n: int) -> None:
        _bump(self._org, reg.org, n)
        _bump(self._reg, (reg.org, reg.source_id), n)

    async def take(self, reg: Registration, *, until: float) -> bool:
        """A slot for a leg on `reg`, waited for until the monotonic instant `until`;
        False when none came."""
        if self._fits(reg):
            self._count(reg, 1)
            return True
        waiter = _Waiter(reg, asyncio.get_running_loop().create_future())
        self._waiting.append(waiter)
        try:
            async with asyncio.timeout_at(until):
                await asyncio.shield(waiter.granted)
            return True
        except TimeoutError:
            pass
        except asyncio.CancelledError:
            if waiter.granted.done():
                self.give(reg)  # granted, then cut: hand the slot on
            else:
                self._waiting.remove(waiter)
            raise
        if waiter.granted.done():
            return True  # granted in the turn the wait ended
        self._waiting.remove(waiter)
        return False

    def give(self, reg: Registration) -> None:
        """Free a slot of `reg`, then grant every waiter whose org and registration now
        both fit, oldest first. A waiter of a full org or registration never holds back a
        waiter of another."""
        self._count(reg, -1)
        kept: deque[_Waiter] = deque()
        for waiter in self._waiting:
            if self._fits(waiter.reg):
                self._count(waiter.reg, 1)
                waiter.granted.set_result(None)
            else:
                kept.append(waiter)
        self._waiting = kept


_CAPS = _Caps()


@dataclass(frozen=True, slots=True)
class _Cached:
    result: LegResult
    # `_cache_clock()` before the upstream call the result came from.
    stored_at: float


@dataclass(frozen=True, slots=True)
class _Call:
    """A leg's upstream call: its result, and the instant the leg's own time ran out, its
    cut or the end of its wait for a slot, when that, rather than the registration's
    `max_execution_s`, ended the call, so a leg with more time could have let it run on."""

    result: LegResult
    cut: float | None = None


def _weight(result: LegResult) -> int:
    """A result's weight in the cache: its row JSON at `_PY_PER_JSON_BYTE` per byte."""
    return _PY_PER_JSON_BYTE * max(result.bytes, 1)


# The age of a cached result is read on this clock; a test replaces it.
_cache_clock = time.monotonic
# Results by call and principal set (`_cache_key`); the weight bound is set at first use
# (`_cache`).
_CACHE: TtlCache[tuple[Any, ...], _Cached] = TtlCache(
    lambda: settings.live_cache_ttl_max_s,
    name="live.results",
    maxsize=lambda: settings.live_cache_max_entries,
    weigh=lambda c: _weight(c.result),
)
# The one upstream call identical legs that missed the cache share, by cache key, dated
# on `_cache_clock` as the cached results are.
_FLIGHTS: SingleFlight[tuple[Any, ...], _Call] = SingleFlight(lambda: _cache_clock())
# The outcomes of a call that the first leg's own time ended (`_Call.cut`).
_ENDED_EARLY: Final = frozenset({("cut_off", "deadline"), ("skipped", "budget")})


def _cache_max_bytes() -> int:
    """The cache's weight bound: an eighth of this process's memory share, at least 32 MiB
    and at most 256 MiB."""
    return int(min(max(memory_share() / 8, 32 * admission.MIB), 256 * admission.MIB))


def _cache() -> TtlCache[tuple[Any, ...], _Cached]:
    """The result cache, its weight bound set at its first use rather than at import, so
    it follows the settings and the memory limit the process runs with."""
    if not _CACHE.maxweight:
        _CACHE.maxweight = _cache_max_bytes()
    return _CACHE


def budget_prefix(
    reg: Registration, *, credential_id: str = "", upstream: str = ""
) -> tuple[str, str]:
    """(credential id, upstream) of the upstream budget a leg on `reg` draws on, the one
    builder of a live budget's key: a native leg's own pair, its source's credential and
    kind (`source_draw.key_parts`, the key the source's sync turns draw on), else the
    registration's id as its credential and its engine as its upstream."""
    if credential_id:
        return credential_id, upstream or reg.engine
    return upstream_draw.credential_ref(connection_id="", source_id=reg.source_id), reg.engine


@contextmanager
def budget_scope(
    reg: Registration,
    *,
    principal: str,
    deadline: float,
    credential_id: str = "",
    upstream: str = "",
    declared: Mapping[str, Declared] | None = None,
) -> Iterator[upstream_draw.DrawScope]:
    """The upstream budget scope that the calls of a leg on `reg`, and the renewal of its
    hits, draw in (`budget_prefix`): the `live` class as `principal`, at the limits an
    admin declared for that budget (`declared`), waiting out one refusal for
    `upstream_draw.LIVE_WAIT_S` at most and none past `deadline`."""
    credential, kind = budget_prefix(reg, credential_id=credential_id, upstream=upstream)
    with upstream_draw.scope(
        reg.org,
        "live",
        credential_id=credential,
        upstream=kind,
        principal=principal,
        declared=declared,
        deadline=deadline,
        max_wait_s=upstream_draw.LIVE_WAIT_S,
    ) as s:
        yield s


class _ServiceReach(LiveReach):
    """The reach of Loom's own legs: no caller, every namespace."""

    async def admits(self, namespace: str, role: Role = Role.VIEWER) -> bool | None:
        return True

    async def audience_admits(self, namespace: str, audience: Sequence[str]) -> bool | None:
        return True


_SERVICE_REACH: Final = _ServiceReach(org="", subject="", principal="service", headless=True)


def request_reach(auth: AuthInfo | None) -> LiveReach:
    """The reach of the request's caller. A request with no caller, or whose token cannot
    be read, has a reach every leg reads `unavailable: reach_unverified` under. Never
    raises."""
    if auth is None:
        return LiveReach(org="", subject="", principal="", headless=True, unreadable=True)
    try:
        principal = principal_of(auth)
    except Exception as e:  # noqa: BLE001 — a token that cannot be read refuses every leg
        log.warning("live reach: the token could not be read: %s", type(e).__name__)
        return LiveReach(org=auth.org, subject="", principal="", headless=True, unreadable=True)
    return LiveReach(
        org=auth.org,
        subject=auth.subject,
        principal=principal,
        headless=bool(auth.is_service_account and not auth.reads_as_creator),
        reader=reader_subject(auth),
    )


async def run(legs: Sequence[Leg], deadline: float, reach: LiveReach) -> list[LegResult]:
    """Run `legs` for the caller `reach` names, until the monotonic instant `deadline`.
    The results follow the order of `legs`, and the request's record of live legs
    (`request_legs`) gains them. Raises nothing but the caller's own cancellation, which
    cancels every leg first. Their rows are held under the caller's result lease, or one
    of their own given back on return."""
    with result_lease():
        return await _run(legs, deadline, reach, event="live.leg")


async def run_service_legs(legs: Sequence[Leg], deadline: float) -> list[LegResult]:
    """`run` for Loom's own legs, under no caller's reach: audited as `live.service_run`,
    and kept out of the request's record, since their results never reach a caller
    unfiltered."""
    with result_lease():
        return await _run(legs, deadline, _SERVICE_REACH, event="live.service_run")


async def run_service(
    org: str,
    namespace: str,
    source_name: str,
    operation: str,
    params: Mapping[str, Any],
    deadline: float,
) -> LegResult:
    """One call of an approved operation for Loom's own work (a probe, a link pass), by
    name: under no caller's reach, through `run_service_legs`, and always from the
    upstream. Parameters its declaration refuses read `refused` with the refusal's
    reason, and an engine this build runs no operation of reads `unavailable:
    registration_refused`; neither sends anything. Raises LookupError for a registration
    or an approved operation that is not there."""
    # Imported here: the engines' runners hold their rows under this module's leases.
    from server.live.app import engines

    reg = await registrations.head(org, namespace, source_name)
    spec = await registrations.active_spec(reg) if reg is not None else None
    op = spec.operations.get(operation) if spec is not None else None
    if reg is None or op is None:
        raise LookupError("no such approved live operation")
    adapter = engines.adapter(reg.engine)
    if adapter is None or adapter.runner is None:
        # No leg: there is nothing to run it with.
        return LegResult(
            id=f"svc:{operation}",
            namespace=reg.namespace,
            registration_id=reg.source_id,
            source_name=reg.source_name,
            engine=reg.engine,
            operation_id=op.id,
            credential_mode=reg.credential_mode,
            state="unavailable",
            reason="registration_refused",
            rows=0,
            bytes=0,
            locators=(),
            stats=LegStats(elapsed_ms=0, upstream_calls=0),
        )
    bound = spec_domain.bind(op, params, utc_now(), limits=reg.limits)
    leg = Leg(
        id=f"svc:{operation}",
        registration=reg,
        kind="op",
        runner=adapter.runner,
        operation=op,
        params=bound.values if isinstance(bound, spec_domain.Bound) else {},
    )
    if not isinstance(bound, spec_domain.Bound):
        return not_run(leg, "refused", bound.reason)
    [result] = await run_service_legs([leg], deadline)
    return result


def not_run(leg: Leg, state: LegState, reason: str) -> LegResult:
    """The result of a leg its caller does not start, such as a source past a fan-out
    limit, built as a run builds a leg's: it takes no slot, asks no breaker and leaves no
    audit row, since it reads nothing."""
    return _ended(leg, time.monotonic(), state, reason)


def request_legs() -> tuple[LegResult, ...]:
    """The live legs this request ran so far, in order; () outside a request."""
    return request_work.live_legs()


async def _run(
    legs: Sequence[Leg], deadline: float, reach: LiveReach, *, event: str
) -> list[LegResult]:
    started = time.monotonic()
    service = reach is _SERVICE_REACH
    audit_rows = functools.partial(
        _audit,
        legs,
        caller_org=reach.org,
        event=event,
        actor=SYSTEM_ACTOR if service else writer_actor(SYSTEM_ACTOR),
        request_id=request_id_var.get() or "",
        private=codes_only(),
    )
    # Every classification reads at once, and before any leg starts.
    early = await asyncio.gather(*(_classify(leg, reach, started) for leg in legs))
    # No await between creations: every leg starts in this loop turn.
    tasks = {
        i: asyncio.create_task(_one(i, leg, deadline, reach, started), name=f"live.leg.{i}")
        for i, leg in enumerate(legs)
        if early[i] is None
    }
    done: set[asyncio.Task[LegResult]] = set()
    if tasks:
        try:
            done, pending = await asyncio.wait(
                tasks.values(), timeout=max(0.0, deadline - _RESERVE_S - time.monotonic())
            )
            if pending:  # a leg cut at the request's cut ends by its own deadline
                ended, pending = await asyncio.wait(pending, timeout=_UNWIND_S)
                done |= ended
        except asyncio.CancelledError:
            # The caller ended first: `wait` cancels none of the legs, so each is cut here.
            for task in tasks.values():
                task.cancel()
                task.add_done_callback(retrieve_task)
            cut = [
                r if r is not None else _cut(legs[i], tasks[i], started)
                for i, r in enumerate(early)
            ]
            _TASKS.spawn(audit_rows(cut), name=f"{event}.audit")
            raise
        for task in pending:  # a runner that ignores its deadline
            task.cancel()
            task.add_done_callback(retrieve_task)
    finished: list[LegResult] = []
    for i, r in enumerate(early):
        if r is None:
            task = tasks[i]
            r = task.result() if task in done else _ended(legs[i], started, "cut_off", "deadline")
        finished.append(r)
    if not service:
        request_work.note_live_legs(finished)
    for leg, r in zip(legs, finished, strict=True):
        metrics.record_live_leg(
            kind=_metric_kind(leg),
            state=r.state,
            reason=outcomes.metric_reason(r.reason),
            seconds=(r.stats.elapsed_ms if r.stats else 0) / 1000,
        )
    await asyncio.shield(_TASKS.spawn(audit_rows(finished), name=f"{event}.audit"))
    return finished


async def _classify(leg: Leg, reach: LiveReach, started: float) -> LegResult | None:
    """The result of a leg that must not start, or None for one that may. Never raises:
    a reach that could not be read refuses the leg."""
    reg = leg.registration
    if reach is not _SERVICE_REACH and reg.org != reach.org and not reach.unreadable:
        return _ended(leg, started, "not_found", None)
    admitted = await reach.admits(reg.namespace)
    if admitted and leg.operation is not None and leg.operation.audience:
        admitted = await reach.audience_admits(reg.namespace, leg.operation.audience)
    if admitted is None:
        return _ended(leg, started, "unavailable", "reach_unverified")
    if not admitted:
        return _ended(leg, started, "not_found", None)
    if reach.headless and reg.credential_mode in ("connected", "obo"):
        return _ended(leg, started, "skipped", "identity")
    # A registered upstream serves only while its last passing check is within its age; a
    # connected source has no checklist.
    serving = (
        reg.state if reg.engine == "native" else registrations.serving_state(reg, utc_now())[0]
    )
    if serving != "ready":
        return _ended(leg, started, "unavailable", "registration_refused")
    return None


async def _one(
    index: int, leg: Leg, deadline: float, reach: LiveReach, started: float
) -> LegResult:
    """One admitted leg: from this process's cache, from the call an identical leg has in
    flight, or from its upstream."""
    op = leg.operation
    if op is None or (key := _cache_key(leg, op, reach)) is None:
        return (await _upstream(index, leg, deadline, reach, started)).result
    fresh = _fresh_bound(op, leg.registration)
    # The request's `max_age_s` only lowers the bound, and its 0 always reads the upstream.
    bound = fresh if leg.max_age_s is None else min(fresh, leg.max_age_s)
    hit = _cache().get(key)
    if hit is not None and _cache_clock() - hit.stored_at < bound:
        metrics.record_live_cache(outcome="hit")
        return _reused(hit.result, leg, started, from_cache=True)
    flight = functools.partial(_flight, index, leg, deadline, reach, started, key, fresh)
    return await _shared(leg, deadline, started, key, bound, flight)


def _cache_key(leg: Leg, op: Operation, reach: LiveReach) -> tuple[Any, ...] | None:
    """The key of the leg's cached result, or None for a leg the cache never answers: a
    search or re-read leg, an operation with no cache time, a call for its estimate alone,
    which reads no rows, and Loom's own legs. It holds the registration's generation and
    spec, so a rotation or a new spec misses, and the call's columns and row bound, so a
    narrower result never answers a wider call."""
    if (
        not op.cache_ttl_s
        or leg.kind not in _CACHED_KINDS
        or leg.estimate_only
        or reach is _SERVICE_REACH
    ):
        return None
    reg = leg.registration
    return (
        reg.org,
        reg.source_id,
        reg.generation,
        reg.active_spec,
        op.id,
        digests.params_digest(leg.params),
        leg.fields,
        leg.max_rows,
        reach.principal,
    )


def _fresh_bound(op: Operation, reg: Registration) -> float:
    """Seconds a result of a call of `op` on `reg` may be served after it was read: the
    lowest of the operation's cache time, the registration's permission lag and
    `live_cache_ttl_max_s`."""
    return min(op.cache_ttl_s or 0.0, reg.limits.permission_lag_s, settings.live_cache_ttl_max_s)


async def _shared(
    leg: Leg,
    deadline: float,
    started: float,
    key: tuple[Any, ...],
    bound: float,
    flight: Callable[[], Coroutine[Any, Any, _Call]],
) -> LegResult:
    """The leg's result from the one upstream call identical legs share in this process.
    A later leg joins the call asked less than its serve bound `bound` ago and waits for
    it until its own cut at most, never cancelling it; with none to join it makes the call
    (`flight`), which replaces an older one as the call later legs join. When the first
    leg's own time ended the call, a later leg with time left runs it once more, as a call
    the other later legs share in turn."""
    cut = deadline - _RESERVE_S
    for again in (False, True):
        shared = _FLIGHTS.running(key, max_age_s=bound)
        # The call runs in a copy of its first leg's context, so it counts as a wait on
        # the upstream for that leg's request alone: every leg's request counts its own
        # wait here, once where the two overlap.
        with request_work.provider_wait():
            if shared is None:
                metrics.record_live_cache(outcome="miss")
                led = await asyncio.shield(_FLIGHTS.start(key, flight, max_age_s=bound))
                hold_result_bytes(led.result.bytes)
                return led.result
            try:
                async with asyncio.timeout_at(cut):
                    call = await asyncio.shield(shared)
            except TimeoutError:
                metrics.record_live_cache(outcome="left")
                return _ended(leg, started, "cut_off", "deadline")
        if again or not _runs_on(call, cut):
            break
    metrics.record_live_cache(outcome="shared")
    hold_result_bytes(call.result.bytes)
    return _reused(call.result, leg, started, from_cache=False)


def _runs_on(call: _Call, cut: float) -> bool:
    """Whether a leg whose cut is `cut` would have let the shared `call` run on: the first
    leg's own time ended it, and this leg's cut leaves `live_leg_min_ms` past that instant
    and past now."""
    return (
        call.cut is not None
        and (call.result.state, call.result.reason) in _ENDED_EARLY
        and cut - max(call.cut, time.monotonic()) >= settings.live_leg_min_ms / 1000
    )


async def _flight(
    index: int,
    leg: Leg,
    deadline: float,
    reach: LiveReach,
    started: float,
    key: tuple[Any, ...],
    fresh: float,
) -> _Call:
    """The upstream call identical legs share. Its result is stored for later legs, for
    what is left of its `fresh` bound, when it searched, landed with some of that bound
    left, is light enough that `_ENTRIES_MIN` of it fit the cache's bound and no call asked
    after it stored a result first."""
    asked_at = _cache_clock()
    # Its rows are its own while it runs: each leg that takes its result holds them
    # after it (`hold_result_bytes`).
    with result_lease(own=True):
        call = await _upstream(index, leg, deadline, reach, started)
    left = fresh - (_cache_clock() - asked_at)
    if (
        call.result.state == "searched"
        and left > 0
        and _ENTRIES_MIN * _weight(call.result) <= _cache().maxweight
        and ((held := _cache().get(key)) is None or held.stored_at < asked_at)
    ):
        _cache().put(key, _Cached(call.result, asked_at), ttl_s=left)
        metrics.record_live_cache(outcome="stored")
    return call


def _reused(result: LegResult, leg: Leg, started: float, *, from_cache: bool) -> LegResult:
    """`result` answered for `leg`, which sent no upstream call of its own."""
    elapsed_ms = int((time.monotonic() - started) * 1000)
    return replace(
        result,
        id=leg.id,
        from_cache=from_cache,
        stats=LegStats(elapsed_ms=elapsed_ms, upstream_calls=0),
    )


async def _upstream(
    index: int, leg: Leg, deadline: float, reach: LiveReach, started: float
) -> _Call:
    """The leg's call to its upstream: its slots, breaker, deadline, span and runner, and
    the cut that bounded it (`_Call`)."""
    reg = leg.registration
    min_s = settings.live_leg_min_ms / 1000
    cut = deadline - _RESERVE_S
    until = cut - min_s
    # A wait for a slot is a wait on the org's other upstream calls, which the request's
    # latency budget leaves out as it does the calls themselves.
    with request_work.provider_wait():
        taken = await _CAPS.take(reg, until=until)
    if not taken:
        return _Call(_ended(leg, started, "skipped", "budget"), until)
    try:
        breaker = _breaker(reg)
        # Its transitions are reported under the latest leg's names and metric kind, so a
        # renamed or moved source is audited under its current name and namespace.
        breaker.on_change = functools.partial(_breaker_changed, reg, _metric_kind(leg))
        if not breaker.allow():
            cooldown = breaker.retry_after_s()
            return _Call(
                _ended(leg, started, "unavailable", "breaker_open", retry_after_s=cooldown)
            )
        now = time.monotonic()
        if cut - now < min_s:
            breaker.release()
            return _Call(_ended(leg, started, "cut_off", "deadline"), cut)
        # A ClickHouse runner stops its statement this long before the cut, to cancel it.
        window = min(CANCEL_WAIT_S, (cut - now) / 2) if reg.engine == "clickhouse" else 0.0
        limit = now + reg.limits.max_execution_s
        leg_deadline = min(limit, cut - window)
        request_deadline = min(leg_deadline + window, cut)
        name = (
            f"live {leg.operation.id}"
            if leg.operation
            else f"live {ADHOC_OPERATION if leg.kind == 'sql' else 'search'} {reg.source_name}"
        )
        attrs = {"loom.live.engine": reg.engine, "loom.live.registration": reg.source_id}
        with otel.traced(name, **attrs) as span:
            ctx = LegContext(
                org=reg.org,
                request_id=request_id_var.get() or "svc",
                index=index,
                deadline=leg_deadline,
                request_deadline=request_deadline,
                principal=reach.principal,
                traceparent=_traceparent() if span is not None and span.is_recording() else "",
                nonce=secrets.token_hex(4),
            )
            outcome = await _attempt(leg, ctx, breaker)
            if span is not None:
                span.set_attribute("loom.live.outcome", outcome.state)
        result = _ended(
            leg,
            started,
            outcome.state,
            outcome.reason,
            answer=outcome.answer,
            retry_after_s=outcome.retry_after_s,
            detail=outcome.detail,
            calls=outcome.calls,
        )
        return _Call(result, cut if leg_deadline < limit else None)
    finally:
        _CAPS.give(reg)


@dataclass(frozen=True, slots=True)
class _Outcome:
    """How a leg's runner ended: its state and reason, the breaker's verdict on it, the
    upstream calls its attempts sent, and what it answered, its wait and detail."""

    state: LegState
    reason: str | None
    verdict: Literal["fail", "ok", "none"]
    calls: int
    answer: EngineAnswer | None = None
    retry_after_s: float | None = None
    detail: dict[str, str] | None = None


async def _attempt(leg: Leg, ctx: LegContext, breaker: SourceCircuit) -> _Outcome:
    """Run the leg's runner under its deadline and inside its upstream budget's scope,
    once more, with a new `attempt` and nonce, after a transient failure while
    `live_leg_min_ms` is left, and judge the final outcome for the breaker."""
    reg = leg.registration
    # The upstream calls of a first attempt that failed and is run again.
    retried = 0
    # A wait for the budget or on an upstream extends the request's latency budget, as a
    # provider's does.
    with (
        request_work.provider_wait(),
        budget_scope(
            reg,
            principal=ctx.principal,
            deadline=ctx.deadline,
            credential_id=leg.credential_id,
            upstream=leg.upstream,
            declared=leg.declared,
        ) as budget,
    ):
        for attempt in (0, 1):
            if attempt:
                ctx = replace(ctx, attempt=attempt, nonce=secrets.token_hex(4))
            try:
                async with asyncio.timeout_at(ctx.request_deadline):
                    answer = await leg.runner(leg, ctx)
            except asyncio.CancelledError:  # cut from outside: no verdict on the upstream
                breaker.release()
                raise
            except TimeoutError:
                out = _Outcome("cut_off", "deadline", "fail", retried + 1)
            except Exception as e:  # noqa: BLE001 — one leg's failure is its own outcome, never the request's
                if (
                    attempt == 0
                    and _transient(e)
                    and ctx.remaining_s() >= settings.live_leg_min_ms / 1000
                ):
                    retried = _sent(e)
                    log.debug("live leg %s retried after %s", reg.source_id, type(e).__name__)
                    continue
                out = _failed(leg, e, retried, budget)
            else:
                out = _answered(answer, retried)
            break
    if out.verdict == "none":
        breaker.release()
    else:
        breaker.record(out.verdict == "ok")
    return out


def _transient(e: Exception) -> bool:
    """A failure the leg may run again: a runner's transient one, or a dropped connection,
    under whatever error its client raised; never a timeout or a rate limit, nor a budget
    store that did not answer."""
    if isinstance(e, LegFailure):
        return e.transient and e.state != "rate_limited"
    if upstream_draw.raised_from(e, _NOT_RETRIED) is not None:
        return False
    return upstream_draw.raised_from(e, _DROPPED) is not None


def _sent_before(e: Exception) -> int:
    """The statements an attempt that raised `e` sent before the one that failed."""
    return e.sent_before if isinstance(e, LegFailure) else 0


def _answered(answer: EngineAnswer, retried: int) -> _Outcome:
    """The outcome of a runner that answered, after `retried` calls of a failed attempt.
    An answer that sent nothing upstream says nothing of its health, and the runner may
    say its answer says nothing (`breaker` False): either frees the breaker's probe."""
    detail = dict(answer.detail)
    sent = answer.stats.upstream_calls if answer.stats is not None else 1
    verdict = outcomes.breaker_verdict(answer.state, answer.reason, detail.get("class", ""))
    return _Outcome(
        answer.state,
        answer.reason,
        verdict if sent and answer.breaker is not False else "none",
        retried + sent,
        answer=answer,
        detail=detail,
    )


def _sent(e: Exception) -> int:
    """The upstream calls of an attempt that raised `e`: its failed call unless its budget
    refused it, and the statements it sent before that call."""
    return int(upstream_draw.denial(e) is None) + _sent_before(e)


def _failed(leg: Leg, e: Exception, retried: int, budget: upstream_draw.DrawScope) -> _Outcome:
    """The outcome of a runner whose last attempt raised `e`, after `retried` calls of a
    failed attempt. A budget store that did not answer, and a budget that refused, sent
    nothing past the attempt's statements before it; a rate limit, the upstream's or its
    budget's, waits until the pause the scope recorded ends and says nothing of the
    upstream's health."""
    if upstream_draw.raised_from(e, upstream_budget.Unavailable) is not None:
        return _Outcome("unavailable", None, "none", retried + _sent_before(e))
    calls = retried + _sent(e)
    if isinstance(e, LegFailure):
        detail = dict(e.detail)
        retry_after_s = e.retry_after_s
        if e.state == "rate_limited" and retry_after_s is None:
            retry_after_s = _pause_left(budget)
        verdict = outcomes.breaker_verdict(e.state, e.reason, detail.get("class", ""))
        return _Outcome(
            e.state,
            e.reason,
            "none" if e.breaker is False else verdict,
            calls,
            # The estimate taken before the failure stays on the leg.
            answer=EngineAnswer(estimate=e.estimate) if e.estimate is not None else None,
            retry_after_s=retry_after_s,
            detail=detail,
        )
    if upstream_draw.raised_from(e, _RATE_LIMITED) is not None:
        return _Outcome("rate_limited", None, "none", calls, retry_after_s=_pause_left(budget))
    log.warning("live leg %s failed: %s", leg.registration.source_id, type(e).__name__)
    return _Outcome("unavailable", "upstream_error", "fail", calls)


def _pause_left(budget: upstream_draw.DrawScope) -> float | None:
    """Whole seconds until the leg's budget lets its next call out, from the pause its
    draws or an upstream answer recorded in the scope; None when none was."""
    if budget.paused_until is None:
        return None
    left = (budget.paused_until - datetime.now(UTC)).total_seconds()
    return float(math.ceil(max(0.0, left)))


def _traceparent() -> str:
    """The W3C `traceparent` of the current span."""
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

    carrier: dict[str, str] = {}
    TraceContextTextMapPropagator().inject(carrier)
    return carrier.get("traceparent", "")


def _ended(
    leg: Leg,
    started: float,
    state: LegState,
    reason: str | None,
    *,
    answer: EngineAnswer | None = None,
    retry_after_s: float | None = None,
    detail: dict[str, str] | None = None,
    calls: int = 0,
) -> LegResult:
    """The leg's result in `state`, with what `answer` returned when the runner answered
    and the upstream calls its attempts sent."""
    reg = leg.registration
    op = leg.operation
    if op is not None:
        operation_id, digest = op.id, digests.op_digest(op.id, leg.params)
    elif leg.statement is not None:
        operation_id, digest = ADHOC_OPERATION, digests.statement_digest(leg.statement)
    else:
        operation_id, digest = "", ""
    elapsed_ms = int((time.monotonic() - started) * 1000)
    reported = answer.stats if answer is not None else None
    stats = (
        replace(reported, elapsed_ms=elapsed_ms, upstream_calls=calls)
        if reported is not None
        else LegStats(elapsed_ms=elapsed_ms, upstream_calls=calls)
    )
    items = answer.items if answer is not None else ()
    table = answer.table if answer is not None else None
    unplaceable = answer.unplaceable if answer is not None else 0
    return LegResult(
        id=leg.id,
        namespace=reg.namespace,
        registration_id=reg.source_id,
        source_name=reg.source_name,
        engine=reg.engine,
        operation_id=operation_id,
        credential_mode=reg.credential_mode,
        state=state,
        reason=reason,
        rows=len(table.rows) if table is not None else len(items),
        bytes=answer.bytes if answer is not None else 0,
        locators=tuple(item.locator for item in items if item.locator),
        params_digest=digests.params_digest(leg.params),
        digest=digest,
        retry_after_s=retry_after_s,
        table=table,
        items=items,
        withheld={"unplaceable": unplaceable} if unplaceable > 0 else {},
        stats=stats,
        detail=detail or {},
        as_of=answer.as_of if answer is not None else None,
        estimate=answer.estimate if answer is not None else None,
        rewrite=answer.rewrite if answer is not None else None,
    )


def _cut(leg: Leg, task: asyncio.Task[LegResult], started: float) -> LegResult:
    """A leg's result when its run was cancelled: what it answered if it had finished,
    else `cut_off: deadline`."""
    if task.done() and not task.cancelled() and task.exception() is None:
        return task.result()
    return _ended(leg, started, "cut_off", "deadline")


# The subject fields that name a leg's registration, or an operation of its spec.
_REGISTRATION_FIELDS: Final = (
    "source_id",
    "source_name",
    "engine",
    "credential_mode",
    "operation_id",
    "digest",
)


def _subject(r: LegResult, *, private: bool) -> dict[str, Any]:
    """A leg's audit subject: ids, counts and digests, never a value, a parameter or a
    query. A leg run under private work keeps only the fields that name its registration
    and operation, and `private`: its outcome and work figures say what a person's own
    account answered, which no reader of the row may learn."""
    named = {
        "source_id": r.registration_id,
        "source_name": r.source_name,
        "engine": r.engine,
        "credential_mode": r.credential_mode,
        "operation_id": r.operation_id,
        "digest": r.digest,
    }
    if private:
        return {**named, "private": True}
    stats = r.stats
    estimate = r.estimate
    return {
        **named,
        "params_digest": r.params_digest,
        "state": r.state,
        "reason": r.reason or "",
        "rows": r.rows,
        "bytes": r.bytes,
        "rows_read": stats.rows_read if stats else None,
        "bytes_read": stats.bytes_read if stats else None,
        "remote_query_id": stats.remote_query_id if stats else "",
        "elapsed_ms": stats.elapsed_ms if stats else 0,
        "from_cache": r.from_cache,
        # Null unless the counts were shown to the caller: every estimated table attested.
        "estimate": (
            {"rows": estimate.rows, "marks": estimate.marks, "parts": estimate.parts}
            if estimate is not None
            else None
        ),
    }


async def _audit(
    legs: Sequence[Leg],
    results: Sequence[LegResult],
    caller_org: str,
    *,
    event: str,
    actor: str,
    request_id: str,
    private: bool,
) -> None:
    """One audit row per leg, one fail-open insert per (org, namespace), all at once. A
    row goes to `caller_org`, or to the registration's org for a run without one (""). The
    row of a leg on another org's registration goes to `caller_org` under no namespace and
    names none of the registration, so that org never learns of the call and the caller's
    log never holds its names. The rows of a `private` run hold no outcome or work
    figure (`_subject`). A re-read leg's row names the item it read (`locators`), whether
    or not its upstream answered."""
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for leg, r in zip(legs, results, strict=True):
        subject = _subject(r, private=private)
        scope = (leg.registration.org, r.namespace)
        if caller_org and caller_org != scope[0]:
            scope = (caller_org, "")
            subject.update(dict.fromkeys(_REGISTRATION_FIELDS, ""))
        elif leg.kind == "verify" and not private:
            # A re-read names the one item it read; a search's hits are named by receipts.
            subject["locators"] = [leg.locator] if leg.locator else []
        groups.setdefault(scope, []).append(subject)
    await asyncio.gather(
        *(
            _emit(event, org, namespace, actor, subjects, request_id)
            for (org, namespace), subjects in groups.items()
        )
    )


async def _emit(
    event: str,
    org: str,
    namespace: str,
    actor: str,
    subjects: list[dict[str, Any]],
    request_id: str = "",
) -> None:
    """The broker's one audit write: fail open, answered once ClickHouse queued the
    rows."""
    await audit.emit_many(
        event,
        org=org,
        namespace=namespace,
        actor=actor,
        subjects=subjects,
        request_id=request_id,
        wait=False,
    )


def _metric_kind(leg: Leg) -> str:
    """A leg's `kind` in the live metrics: a `verify` leg's source kind (its `upstream`),
    any other leg's registration engine."""
    return leg.upstream if leg.kind == "verify" and leg.upstream else leg.registration.engine


def _breaker(reg: Registration) -> SourceCircuit:
    """The registration's breaker in this process."""
    key = (reg.org, reg.source_id)
    breaker = _BREAKERS.get(key)
    if breaker is None:
        breaker = SourceCircuit(name=f"live/{reg.source_id}", thresholds=_thresholds)
        _BREAKERS.put(key, breaker)
    return breaker


def _thresholds() -> tuple[int, float]:
    return settings.live_breaker_failures, settings.live_breaker_cooldown_s


def _breaker_changed(reg: Registration, kind: str, old: str, new: str) -> None:
    """A breaker's transition, outside private work: written as a `live.breaker` audit
    row, which `leg_states` reads across the deployment, counted and logged. A transition
    under private work leaves no record, since it says whether a person's own account
    answers."""
    metrics.record_live_breaker_transition(kind=kind, state=new.lower())
    log.info("live breaker %s: %s -> %s", reg.source_id, old.lower(), new.lower())
    if codes_only():
        return
    subject = {
        "source_id": reg.source_id,
        "source_name": reg.source_name,
        "engine": reg.engine,
        "from": old.lower(),
        "to": new.lower(),
    }
    row = _emit("live.breaker", reg.org, reg.namespace, SYSTEM_ACTOR, [subject])
    _TASKS.spawn(row, name="live.breaker.audit")


@dataclass(frozen=True)
class LiveLegState:
    """A registration's live legs across the deployment, from their audit rows."""

    namespace: str
    source_name: str
    engine: Engine
    # Open when any live process's last transition opened it, half open when any is
    # probing, closed otherwise.
    breaker: Literal["closed", "open", "half_open"]
    # The earliest open transition among live processes.
    opened_at: datetime | None
    # "<state>" or "<state>:<reason>" -> legs over the last day.
    outcomes_24h: dict[str, int]
    # Per process, not served.
    in_flight: int | None
    org_cap: int


async def leg_states(org: str, namespaces: Sequence[str] | None) -> list[LiveLegState]:
    """Each registration's live legs in `namespaces` of `org` (None: every namespace),
    from the `live.leg` and `live.breaker` audit rows of live processes. An unreadable
    audit or instance read raises: a state is never answered closed unread."""
    if namespaces is not None and not namespaces:
        return []
    ns = list(namespaces) if namespaces is not None else None
    outcome_rows, head_rows, live = await asyncio.gather(
        audit_reads.outcomes_24h(org, ns),
        audit_reads.breaker_heads(org, ns),
        instances.read_live(get_client()),
    )
    alive = {f"{row['host']}:{row['pid']}" for row in live}
    found: dict[tuple[str, str], dict[str, Any]] = {}

    def entry(row: dict[str, Any]) -> dict[str, Any]:
        return found.setdefault(
            (row["namespace"], row["source_id"]),
            {"name": row["source_name"], "engine": row["engine"], "outcomes": {}, "heads": []},
        )

    for row in outcome_rows:
        entry(row)["outcomes"][row["outcome"]] = int(row["n"])
    for row in head_rows:
        if row["instance"] in alive:
            entry(row)["heads"].append((row["state"], row["at"]))
    cap = settings.live_legs_in_flight_per_org
    return [
        LiveLegState(
            namespace=namespace,
            source_name=e["name"],
            engine=e["engine"],
            breaker=_replica_breaker([state for state, _ in e["heads"]]),
            opened_at=min((at for state, at in e["heads"] if state == "open"), default=None),
            outcomes_24h=e["outcomes"],
            in_flight=None,
            org_cap=cap,
        )
        for (namespace, _), e in sorted(found.items(), key=lambda kv: (kv[0][0], kv[1]["name"]))
    ]


def _replica_breaker(states: Sequence[str]) -> Literal["closed", "open", "half_open"]:
    if "open" in states:
        return "open"
    if "half_open" in states:
        return "half_open"
    return "closed"
