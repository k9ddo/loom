"""A source's health and upstream budget as the surfaces show them: the Library row
(`knowledge.source.list`, `.inspect`), the catalogue card and a read's coverage.

`health_rows` judges a page of sources from the sync states and budget pauses its caller
already read, with no read of its own; `health_of` reads both, then calls it. Coverage
passes no pause: a search never reads the budget store. `rate_states` reads the budgets of
the sources' credentials in one store read per `upstream_budget.MAX_BUDGETS` budgets, never
one per source, and `rate_view` renders one with the one formatter of its pause
(`paused_text`, which a sync turn's `paused_until` uses too), so every surface names the
same instant. A budget is shown to namespace admins alone (`rate_views`), and a connected
source's, its account connection's, to none but an admin who owns it: its callers pass
only the sources whose budget the caller may see. A failed read is null with a degraded
note, never a guess.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from server.core import upstream_budget
from server.core.ch import query_tag
from server.core.datetimes import utc_now
from server.core.error_summary import error_summary
from server.knowledge.api.models_catalog import KnowledgeSourceRate
from server.knowledge.app import source_draw
from server.knowledge.domain.coverage_state import source_state
from server.knowledge.domain.sources import KnowledgeSource, json_object
from server.knowledge.domain.sync_health import SourceHealth
from server.knowledge.store import sources as store
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)

# A budget's prefix: (credential id, upstream).
Prefix = tuple[str, str]


@dataclass(frozen=True, slots=True)
class RateState:
    """One source's budgets taken together over its method classes."""

    declared_rps: float | None  # the lowest declared rate
    learned_rps: float | None  # the lowest learned rate
    rate_rps: float | None  # the lowest rate the budgets let out now
    paused_until: datetime | None  # the latest pause
    throttled_24h: int  # rate-limit answers in the last 24 hours, summed


def _lowest(values: Sequence[float | None]) -> float | None:
    found = [v for v in values if v is not None]
    return min(found) if found else None


async def rate_states(org: str, sources: Sequence[KnowledgeSource]) -> dict[str, RateState]:
    """{source id: its budgets taken together} of one org's `sources`, each budget of
    every method class its kind's client draws as; a source none of whose budgets exists
    is absent, and sources that share a credential share a state. Raises
    `upstream_budget.Unavailable` when the store does not answer."""
    prefixes = {s.source_id: source_draw.key_parts(s) for s in sources}
    budgets = sorted(
        {(c, u, m) for c, u in prefixes.values() for m in source_draw.method_classes(u)}
    )
    found: dict[Prefix, list[upstream_budget.BudgetState]] = {}
    for at in range(0, len(budgets), upstream_budget.MAX_BUDGETS):
        part = await upstream_budget.states_for(org, budgets[at : at + upstream_budget.MAX_BUDGETS])
        for prefix, read in part.items():
            found.setdefault(prefix, []).extend(read)
    out: dict[str, RateState] = {}
    for key, prefix in prefixes.items():
        if states := found.get(prefix):
            out[key] = RateState(
                declared_rps=_lowest([s.declared_rps for s in states]),
                learned_rps=_lowest([s.learned_rps for s in states]),
                rate_rps=_lowest([s.rate_rps for s in states]),
                paused_until=max((s.paused_until for s in states if s.paused_until), default=None),
                throttled_24h=sum(s.throttled_24h for s in states),
            )
    return out


async def _read_rates(
    org: str, sources: Sequence[KnowledgeSource], op: str
) -> dict[str, RateState] | None:
    """`rate_states`, or None noted `rate_unread` on `op` when the store did not answer."""
    try:
        return await rate_states(org, sources)
    except Exception as e:  # noqa: BLE001 — a budget read must not fail the answer; it reads null
        log.info("%s: upstream budgets unread: %s", op, error_summary(e))
        degradations.partial(op, "rate_unread", type(e).__name__)
        return None


def paused_text(until: datetime | None) -> str:
    """A budget pause as every surface names it, ISO UTC to the second; '' for none."""
    return until.replace(microsecond=0).isoformat() if until is not None else ""


def rate_view(state: RateState | None, *, now: datetime) -> KnowledgeSourceRate:
    """One source's budget as the wire shows it: `unknown` with none recorded, `paused`
    while its pause runs, `throttled` after a rate-limit answer in the last 24 hours,
    else `ok`."""
    if state is None:
        return KnowledgeSourceRate()
    paused = state.paused_until if state.paused_until and state.paused_until > now else None
    return KnowledgeSourceRate(
        state="paused" if paused else "throttled" if state.throttled_24h > 0 else "ok",
        declared_rps=state.declared_rps,
        learned_rps=state.learned_rps,
        rate_rps=state.rate_rps,
        paused_until=paused_text(paused),
        rate_limited_24h=state.throttled_24h,
    )


async def rate_views(
    org: str, sources: Sequence[KnowledgeSource], *, admin: bool, op: str
) -> dict[str, KnowledgeSourceRate] | None:
    """{source id: its budget as the wire shows it} of one org's `sources` for a namespace
    admin, {} for anyone else, who reads no budget. None when the store did not answer,
    noted `rate_unread` on `op`: the rate reads null, never another figure."""
    if not admin or not sources:
        return {}
    states = await _read_rates(org, sources, op)
    if states is None:
        return None
    now = utc_now()
    return {s.source_id: rate_view(states.get(s.source_id), now=now) for s in sources}


def health_rows(
    sources: Sequence[KnowledgeSource],
    states: Mapping[tuple[str, str], Mapping[str, str]],
    pauses: Mapping[str, datetime | None],
    now: datetime,
) -> dict[str, SourceHealth]:
    """{source id: its health at `now`} of one org's `sources`, from the sync states the
    caller read (`states`, by (namespace, name) as `store.read_states_of` answers them; a
    source absent from it has none) and its budget pauses (`pauses`, by source id; an
    absent id has none), its bound from the settings. No I/O: a caller that holds the
    states reads nothing again."""
    details: dict[str, dict[str, Any]] = {}
    for src in sources:
        state = states.get((src.namespace, src.name))
        details[src.source_id] = json_object(state.get("detail", "")) if state else {}
    return health_of_details(sources, details, pauses, now)


def health_of_details(
    sources: Sequence[KnowledgeSource],
    details: Mapping[str, dict[str, Any]],
    pauses: Mapping[str, datetime | None],
    now: datetime,
) -> dict[str, SourceHealth]:
    """`health_rows` over the sync-state details its caller already decoded (`details`, by
    source id), for a caller that reads them again."""
    interval_s = int(settings.knowledge_source_sync_interval_seconds)
    age_factor = settings.knowledge_source_age_objective_factor
    # A stored state that is no JSON object, or an empty one, says nothing: unread.
    return {
        src.source_id: source_state(
            src,
            details.get(src.source_id) or None,
            now=now,
            sync_interval_s=interval_s,
            age_factor=age_factor,
            budget_paused_until=pauses.get(src.source_id),
        )
        for src in sources
    }


async def health_of(org: str, sources: Sequence[KnowledgeSource]) -> dict[str, SourceHealth]:
    """{source id: its health now} of one org's `sources` (`health_rows`), from one read
    of their sync states and one of their budgets. A budget store that does not answer
    reads as no pause, noted `rate_unread`; a state read that fails raises."""
    if not sources:
        return {}
    with query_tag("knowledge.source.health"):
        states = await store.read_states_of(
            org, {(s.namespace, s.name): s.source_id for s in sources}
        )
    rates = await _read_rates(org, sources, "knowledge.source.health") or {}
    pauses = {source_id: rate.paused_until for source_id, rate in rates.items()}
    return health_rows(sources, states, pauses, utc_now())
