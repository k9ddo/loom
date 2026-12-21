"""`knowledge.source.list_org`: every source of an org, a page at a time, for an org admin,
in the namespaces the caller's org-wide scope reads (`context.resolve_org_scope`), so a
mirror and a restricted namespace the caller holds no grant on are on no page.

A synced page reads the registry, then the page's sync states, the budgets of its sources
and its admin checks at once; its states, last syncs and bounds are
`sync_health.health_rows`', the rule a read's coverage and the catalogue card judge by. A
row of a namespace the caller administers also shows its upstream budget, as its rate
(`sync_health.rate_view`) and as a `paused` state while the budget's pause runs, which
coverage and the card do not read; a connected source's budget, its owner's account
connection's, shows on no row. A live page is the org's `broker.leg_states`, the
registrations with a leg in the last day or a breaker change in the last week, kept to the
scope and the active namespaces, one row per name, and paged in memory: live registrations
are bounded per org. A budget read that fails reads null, with a degraded note when a row
of the page would have shown a rate; a live read that fails reads empty with a degraded
note. Neither fails the page; a failed state read fails it, since no state can be shown
without it.

The cursor is bound to (op, org, rows) under the server's MAC, and the scope filter runs
on every page, so a cursor shows nothing the caller's scope does not. Each page also
names the sync turns each pod that runs them runs at once (`sync_concurrency`), as the
answering replica reads the setting.
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Iterable
from typing import cast

from server.auth import authz, context
from server.core import ch
from server.core.background import gather_or_cancel
from server.core.cursors import decode_bound_key, encode_bound_key
from server.core.datetimes import utc_now
from server.core.error_summary import error_summary
from server.core.errors import AuthInsufficientError
from server.core.read_envelope import NextCall
from server.knowledge.api.models_source_health import (
    OrgLiveRow,
    OrgSourceRow,
    SourceListOrgInput,
    SourceListOrgOutput,
)
from server.knowledge.app import sync_health
from server.knowledge.domain import sources as domain
from server.knowledge.store import sources as store
from server.live.app import broker
from server.live.app.broker import LiveLegState
from server.observability import degradations
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

_OP = "knowledge.source.list_org"
# The position before the first row.
_START = ("", "")
# A page's rows and the (namespace, name) of its last when more follow.
_Page = tuple[SourceListOrgOutput, tuple[str, str] | None]
# What a synced page reads at once: its sync states, its budgets (the error when unread),
# then whether the caller administers each of its namespaces.
_PageReads = tuple[
    dict[tuple[str, str], dict[str, str]],
    dict[str, sync_health.RateState] | Exception,
    *tuple[bool, ...],
]
# Breaker states, worst first: a merged live row keeps the worst one.
_BREAKER_ORDER = ("open", "half_open", "closed")


async def handle_knowledge_source_list_org(input: SourceListOrgInput) -> SourceListOrgOutput:
    ch.set_query_tag(_OP)
    auth = context.current_auth()
    # The op skips the namespace gate: this check is its one org-wide guard, and it refuses a
    # token of org `*` or of another org, one with per-namespace roles and a delegated one,
    # whatever its flat roles.
    if auth is not None and not authz.org_wide_admin(auth, input.org):
        raise AuthInsufficientError(
            "an org admin lists every source of the org; a namespace admin lists one "
            "namespace's sources"
        )
    scope = await context.resolve_org_scope(input.org)
    if not scope.accessible:
        return SourceListOrgOutput()
    bound = (_OP, input.org, input.rows)
    after = _START
    if input.cursor:
        namespace, name = json.loads(decode_bound_key(input.cursor, bound))
        after = (str(namespace), str(name))
    page = _live_page if input.rows == "live" else _synced_page
    out, last = await page(input.org, scope, after, input.page_size)
    # The value in force on this replica, which adopts an override within a refresh.
    out.sync_concurrency = int(settings.knowledge_source_sync_concurrency)
    if last is not None:
        cursor = encode_bound_key(bound, json.dumps(list(last)))
        out.next = NextCall(
            op=_OP, arguments={**input.model_dump(exclude_none=True), "cursor": cursor}
        )
    return out


async def _synced_page(
    org: str, scope: context.OrgScopeFilter, after: tuple[str, str], size: int
) -> _Page:
    found = await store.org_sources_page(org, scope, after, limit=size + 1)
    rows = found[:size]
    if not rows:
        return SourceListOrgOutput(), None
    spaces = sorted({s.namespace for s in rows})
    # A connected source's budget is its owner's account connection's: none is read or shown.
    rated = {s.source_id for s in rows if s.credential_mode != "connected"}
    # A failed state read fails the call, and stops the others: none outlives the answer.
    states, rates, *checks = cast(
        _PageReads,
        await gather_or_cancel(
            store.read_states_of(org, {(s.namespace, s.name): s.source_id for s in rows}),
            _budgets(org, [s for s in rows if s.source_id in rated]),
            *(authz.row_in_scope(org, ns, Role.ADMIN, hides_answer=False) for ns in spaces),
        ),
    )
    admin = dict(zip(spaces, checks, strict=True))
    # A budget shows to the namespace's admins alone, as the row's rate and as the pause its
    # state reads; any other row reads the state a read's coverage and the card show. The
    # budgets were read beside the admin checks, so another row's budget is dropped here.
    shown = {s.source_id for s in rows if s.source_id in rated and admin[s.namespace]}
    if isinstance(rates, Exception):
        log.info("%s: upstream budgets unread: %s", _OP, error_summary(rates))
        # Noted only when a row of the page would have shown its rate.
        if shown:
            degradations.partial(_OP, "rate_unread", type(rates).__name__)
        shown, rates = set(), {}
    budgets = {i: r for i, r in rates.items() if i in shown}
    now = utc_now()
    health = sync_health.health_rows(
        rows, states, {i: r.paused_until for i, r in budgets.items()}, now
    )
    out = SourceListOrgOutput()
    for s in rows:
        h = health[s.source_id]
        sync = domain.sync_shown(s, states.get((s.namespace, s.name), {}).get("detail", ""))
        out.sources.append(
            OrgSourceRow(
                namespace=s.namespace,
                name=s.name,
                kind=domain.wire_kind(s),
                state=h.state,
                last_synced_at=h.last_synced_at,
                lag_bound_s=h.lag_bound_s,
                # What the namespace's readers are shown: no error of a source they are
                # not shown the details of (a mirrored, connected or worker one).
                detail=str(sync.get("error", "")),
                rate=sync_health.rate_view(budgets.get(s.source_id), now=now)
                if s.source_id in shown
                else None,
                can_retry=admin[s.namespace],
                failed_counts=sync.get("failed_counts"),
            )
        )
    more = len(found) > size
    return out, ((rows[-1].namespace, rows[-1].name) if more else None)


async def _budgets(
    org: str, sources: list[domain.KnowledgeSource]
) -> dict[str, sync_health.RateState] | Exception:
    """`sync_health.rate_states` of `sources`, or the error it raised: whether a failed read
    is noted waits for the admin checks it runs beside."""
    try:
        return await sync_health.rate_states(org, sources)
    except Exception as e:  # noqa: BLE001 — a budget read must not fail the page; its rates read null
        return e


async def _live_page(
    org: str, scope: context.OrgScopeFilter, after: tuple[str, str], size: int
) -> _Page:
    try:
        legs = await broker.leg_states(org, None)
    except Exception as e:  # noqa: BLE001 — the live table must not fail the call; it reads empty
        log.info("%s: live legs unread: %s", _OP, error_summary(e))
        degradations.partial(_OP, "live_unread", type(e).__name__)
        return SourceListOrgOutput(), None
    names = sorted({leg.namespace for leg in legs})
    kept, inactive = cast(
        tuple[list[str], set[tuple[str, str]]],
        await gather_or_cancel(
            context.admitted(scope, names),
            store.inactive_namespaces([(org, ns) for ns in names]),
        ),
    )
    shown = set(kept) - {ns for _, ns in inactive}
    rows = [
        row
        for row in _merged(leg for leg in legs if leg.namespace in shown)
        if (row.namespace, row.name) > after
    ]
    out = SourceListOrgOutput(live=rows[:size])
    last = out.live[-1] if len(rows) > size else None
    return out, ((last.namespace, last.name) if last is not None else None)


def _merged(legs: Iterable[LiveLegState]) -> list[OrgLiveRow]:
    """One row per (namespace, name), in that order. A registration removed and added again
    under its name has a leg state for each source id: its row sums their outcomes and shows
    the breaker the worse of them shows, with the earliest opening."""
    rows: dict[tuple[str, str], OrgLiveRow] = {}
    for leg in legs:
        row = OrgLiveRow(
            namespace=leg.namespace,
            name=leg.source_name,
            engine=leg.engine,
            breaker=leg.breaker,
            opened_at=leg.opened_at,
            outcomes_24h=dict(leg.outcomes_24h),
            org_cap=leg.org_cap,
        )
        seen = rows.setdefault((row.namespace, row.name), row)
        if seen is row:
            continue
        worse = min(seen, row, key=lambda r: _BREAKER_ORDER.index(r.breaker))
        opened = [r.opened_at for r in (seen, row) if r.opened_at is not None]
        rows[(row.namespace, row.name)] = worse.model_copy(
            update={
                "opened_at": min(opened, default=None),
                "outcomes_24h": dict(Counter(seen.outcomes_24h) + Counter(row.outcomes_24h)),
            }
        )
    return [rows[key] for key in sorted(rows)]
