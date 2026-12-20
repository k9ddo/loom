"""Admin endpoints — every `/v1/admin/*` operator endpoint, mounted via
`app.include_router(admin_router)` in main.py.

SQL lives behind `server.insights.store.admin` (and other repositories for
cross-cutting tables); handlers are dispatch+adapt only.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable
from datetime import datetime
from typing import TYPE_CHECKING, Annotated, Any
from urllib.parse import urlsplit

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request

from server.auth import authz
from server.auth.authz import unwielded_note
from server.clients._http import new_client
from server.core import pg
from server.core.ch import set_query_tag
from server.core.error_summary import error_summary
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    LoomServerError,
    NamespaceNotFoundError,
    ValidationError,
)
from server.core.listed_names import quoted_name
from server.core.logging_config import log_value
from server.core.naming import RESERVED_REFUSED, is_reserved_name, sent_name_refusal
from server.core.paths import MIGRATIONS_DIR
from server.erasure.app.backends import ErasureBackendError, LangfuseBackend
from server.insights.app.admin_models import (
    AuditSummaryInput,
    AuditSummaryOutput,
    BudgetSetInput,
    BudgetSetOutput,
    BudgetViolationsInput,
    BudgetViolationsOutput,
    ClickHouseFloor,
    ConsumerRow,
    ConsumersInput,
    ConsumersOutput,
    ConsumersWindow,
    ConsumerTaggingRow,
    EventsTailInput,
    EventsTailOutput,
    FleetCostInput,
    FleetCostOutput,
    NamespaceAdoptInput,
    PromptsEvaluateInput,
    PromptsEvaluateOutput,
    RatelimitSetInput,
    RatelimitSetOutput,
    SchemaStatusOutput,
    SettingChange,
    SettingRow,
    SettingSetInput,
    SettingSetOutput,
    SettingsHistoryInput,
    SettingsHistoryOutput,
    SettingsListInput,
    SettingsListOutput,
    SettingWarning,
    TenantInflightSetInput,
    TenantInflightSetOutput,
    TenantQuotaListInput,
    TenantQuotaListOrg,
    TenantQuotaListOutput,
    TenantQuotaSetInput,
    TenantQuotaSetOutput,
    TenantQuotaStanding,
    TokenMintInput,
    TokenMintOutput,
    WorkersStatusOutput,
)
from server.insights.store import admin as admin_repo
from server.observability import audit
from server.operations.base import Role
from server.settings import settings

if TYPE_CHECKING:
    from server.auth.delegation import Delegated
    from server.auth.jwt import AuthInfo

log = logging.getLogger(__name__)


async def require_admin(request: Request) -> AuthInfo | None:
    """Bearer + PLATFORM_ADMIN gate for the deployment-wide admin endpoints.

    Admin routes never pass through the operation-registry transport (and its
    auth step), so the check has to live on these routers. Returns the
    verified principal, or None when the effective auth mode is off — the
    same `auth_actually_required()` the transport reads, so a `single-user`
    identity provider over a prod-derived `LOOM_AUTH_REQUIRED=true` does not
    lock the admin surface while every other route is open.
    """
    return await _verified_admin(request, Role.PLATFORM_ADMIN)


async def require_org_admin(request: Request) -> AuthInfo | None:
    """Bearer + ORG_ADMIN gate for the endpoints that act inside the one org
    their body names; each handler pins that org to the caller's own (a
    platform admin passes for any org)."""
    return await _verified_admin(request, Role.ORG_ADMIN)


async def _verified_admin(request: Request, needed: Role) -> AuthInfo | None:
    """A per-namespace admin (a flat `admin` role, or a scoped token's
    `ns_roles`) is not deployment or org authority and never passes."""
    from server.auth.bearer import missing_bearer, verify_bearer_header

    info = await verify_bearer_header(request.headers.get("Authorization"))
    if not settings.auth_actually_required():
        return None
    if info is None:
        raise missing_bearer()
    if info.has_ns_roles() or not info.has_role(needed):
        raise HTTPException(
            status_code=403,
            detail={
                "code": "AUTH_INSUFFICIENT",
                "message": unwielded_note(
                    f"this admin endpoint requires the {needed.name} role",
                    authz.wielding_admits(info),
                    info,
                ),
            },
        )
    return info


# Router-level dependencies run the gate before every handler, so no admin
# endpoint can ship unauthenticated by omission. A new endpoint goes on
# `admin_router` (deployment-wide) unless it acts inside one org only.
admin_router = APIRouter(dependencies=[Depends(require_admin)])
org_admin_router = APIRouter(dependencies=[Depends(require_org_admin)])


# ============================================================
# Schema + worker status
# ============================================================


def _raw_event_diagnostics(auth: AuthInfo | None) -> bool:
    """Missing auth, including auth-off admin routes, grants no raw private evidence."""
    return auth is not None and auth.has_role(Role.PLATFORM_ADMIN)


@admin_router.get("/v1/admin/schema.status")
async def admin_schema_status() -> SchemaStatusOutput:
    """Report the gap between what migrations expect and what's in CH.

    Expected objects include the relations created by migrations and at startup.
    Missing and extra objects are the differences between the expected and live sets.
    """

    from server.core.schema import link_queue_view
    from server.core.schema.journal import live_objects
    from server.core.schema.migrate_lease import RUNNER_TABLES
    from server.insights.domain.analysis import EVENT_VIEWS

    expected = live_objects(MIGRATIONS_DIR.glob("*.sql")) if MIGRATIONS_DIR.exists() else set()
    expected.update(RUNNER_TABLES)
    if settings.ch_users_per_statement():
        # The analyst user's setup writes them, and only where it runs.
        expected.update(EVENT_VIEWS)

    # Skip internal MV inner_id.* tables — repo helper filters them.
    present = set(await admin_repo.list_loom_tables())
    if pg.enabled() and link_queue_view.VIEW not in present:
        # The Postgres authority drops it once the code-link worker's first pass has run.
        expected.discard(link_queue_view.VIEW)
    missing = sorted(expected - present)
    extra = sorted(present - expected)
    return SchemaStatusOutput.model_validate(
        {
            "expected": sorted(expected),
            "present": sorted(present),
            "missing": missing,
            "extra": extra,
            "drift": bool(missing or extra),
        }
    )


async def _add_anchor_repositories(
    merged: dict[str, dict[str, Any]], auth: AuthInfo | None
) -> None:
    """`repositories` under the document anchor worker's entry: each trunk's last pass,
    failing first, then by lag, of the orgs `admitted_orgs` passes `auth` in (every org
    with auth off). Absent when it cannot be read, or one org's decision cannot."""
    from server.knowledge.app import anchor_pass

    entry = merged.get("code_doc_anchors")
    if entry is None:
        return
    readable = None if auth is None else (lambda orgs: admitted_orgs(auth, orgs))
    try:
        entry["repositories"] = await anchor_pass.repository_rows(readable)
    except Exception as e:  # noqa: BLE001 — the status answers without the repositories
        # The 503 of a per-org decision that cannot be read lands here too: worker health
        # answers, and no repository is listed for an org that was not decided.
        log.warning("workers.status: anchor repositories not read (%s)", type(e).__name__)


async def _add_public_counts(
    merged: dict[str, dict[str, Any]], store_rows: list[dict[str, Any]]
) -> None:
    """Add what a worker's passes counted to its entry of `merged`: `counts`, the counts
    on the stored row of its newest pass (`status.PUBLIC_COUNTS`), and for the
    retirement of source copies `counts_28d`, the reading of its passes over 28 days.
    Both come from `loom.worker_status`, never from this process's registry, so they
    read the same on every replica and after a restart. A key is absent when no stored
    pass carries a count, and `counts_28d` when it cannot be read."""
    from server.workers import status_store
    from server.workers.status import PUBLIC_COUNTS, stored_public_counts

    freshest = status_store.freshest_rows(store_rows)
    for name in PUBLIC_COUNTS:
        counts = stored_public_counts(name, str((freshest.get(name) or {}).get("detail") or ""))
        if name in merged and counts:
            merged[name]["counts"] = counts
    worker = status_store.COUNTS_READING_WORKER
    if worker not in merged:
        return
    try:
        reading = await status_store.counts_reading(worker)
    except Exception as e:  # noqa: BLE001 — the status answers without the reading
        log.warning("worker_status: counts reading not read (%s)", type(e).__name__)
        return
    if reading["passes"]:
        merged[worker]["counts_28d"] = reading


async def _serves_pass_text(auth: AuthInfo | None) -> bool:
    """Whether `workers.status` serves `auth` the text a pass wrote, which can name any
    org: where every org admits it (`every_org_admits`). Not while that cannot be read."""
    try:
        return await every_org_admits(auth)
    except Exception as e:  # noqa: BLE001 — the status answers without the text
        # The 503 of a per-org decision that cannot be read lands here too: worker health
        # answers, and no text is served for an org that was not decided.
        log.warning("workers.status: pass text not served (%s)", type(e).__name__)
        return False


@admin_router.get("/v1/admin/workers.status")
async def admin_workers_status(
    auth: Annotated[Any, Depends(require_admin)] = None,
) -> WorkersStatusOutput:
    """Each background worker's configuration, state and most recent pass.
    `outside_mode` names the mode a disabled worker runs under when this process is not
    in it. A switched-on worker whose purpose needs an LLM reads `effective` false with
    `disabled_reason` `llm_disabled` while LOOM_LLM_PROVIDER=none.

    The union of this process's registry and the latest `loom.worker_status` row per worker
    from ClickHouse, freshest report first — under blue/green the web tier runs no worker, so
    without the store this read would say "no workers" while the workers colour runs them all.
    `store` says what the table contributed. A worker whose passes declare counts
    carries the newest stored pass's in `counts`, and the retirement of source copies
    its 28-day reading in `counts_28d`.

    Every row carries `state`, one of `status_store.WORKER_STATES` as `worker_state` reads
    the merged row at this answer's time, and `description`, the sentence
    `registry.worker_descriptions` gives the worker (null for a worker this build has no
    sentence for). A row whose fresher report is a stored pass carries that pass's six
    counts: `items_planned`, `items_done`, `rows_written`, `llm_calls`, `spent_usd` and
    `partial_failures`.

    `repositories` under the document anchor worker lists the repositories of the orgs
    the caller may read, and is absent while one org's decision cannot be read.

    A pass runs for every org, so the text it wrote can name any of them: `last_error`,
    `namespace` and the strings of `last_outcome` and `detail` are served where every org
    of the namespace directory, and on a cell every org the cell holds, admits the subject
    the token acts for, and with auth off. Any other caller, and every token caller while
    the orgs or one org's decision cannot be read, gets each row without `last_error` and
    `namespace`, with `last_outcome` and `detail` cut to their numbers and flags;
    `last_error_kind`, the state and the counts are served to every caller.
    """
    from server.core.datetimes import utc_now
    from server.workers import status_store
    from server.workers.registry import RUNS_UNDER_TEXT, worker_descriptions, worker_meta
    from server.workers.status import get_registry, shown_worker_row

    snapshot = get_registry().snapshot()
    store_rows = await status_store.latest_rows()
    # The first read of a process parses every worker's source file.
    descriptions = await asyncio.to_thread(worker_descriptions)

    # Decorate every known worker with its config even if it has never run, so
    # callers can distinguish "disabled" from "enabled but hasn't fired yet."
    out: dict[str, dict[str, object]] = {}
    for name, m in worker_meta().items():
        enabled = m["enabled"]
        reason = None if enabled else "disabled_by_setting"
        # off by its own LOOM_*_ENABLED switch or by the plane switch it also requires
        detail = None if enabled else "A setting turned this worker off, or the plane it needs."
        mode = m["outside_mode"]
        if mode == "cell":
            detail = f"Runs only {RUNS_UNDER_TEXT[mode]}; this process is not on a cell."
        elif mode:
            here = RUNS_UNDER_TEXT[pg.authority()]
            detail = f"Runs only {RUNS_UNDER_TEXT[mode]}; this deployment runs {here}."
        effective = enabled
        if enabled and m["llm_off"]:
            # The supervisor runs no pass while LOOM_LLM_PROVIDER=none (`needs_llm`).
            effective, reason = False, "llm_disabled"
            detail = "Calls an LLM, and LOOM_LLM_PROVIDER=none runs no server-side LLM job."
        base: dict[str, object] = {
            "enabled": enabled,
            "effective": effective,
            "interval_seconds": m["interval_seconds"],
            "idle_interval_seconds": m["idle_interval_seconds"],
            "disabled_reason": reason,
            "disabled_detail": detail,
            "outside_mode": mode,
            "description": descriptions.get(name) or None,
        }
        out[name] = {**base, **snapshot.get(name, {})}
    merged = status_store.merge_status(out, store_rows)
    await _add_public_counts(merged, store_rows)
    await _add_anchor_repositories(merged, auth)
    # One clock read for the whole answer, so two rows are never judged at two times.
    now = utc_now()
    for row in merged.values():
        row["state"] = status_store.worker_state(row, now)
    if not await _serves_pass_text(auth):
        # After the state, which reads the whole row.
        merged = {name: shown_worker_row(row) for name, row in merged.items()}
    return WorkersStatusOutput.model_validate(
        {
            "workers": merged,
            "store": {
                "table": status_store.TABLE,
                "rows": len(store_rows),
                "reporters": sorted({str(r.get("instance_label") or "") for r in store_rows}),
                "in_process": sum(1 for w in merged.values() if w.get("source") == "registry"),
                "from_store": sum(1 for w in merged.values() if w.get("source") == "store"),
            },
        }
    )


# ============================================================
# Audit / events tail
# ============================================================


def refuse_unsendable_namespace(namespace: str | None) -> None:
    """A namespace name past the bound a call may send (`naming.sent_name_refusal`) is a
    422 that names the field and two sizes, for every caller of an admin route that takes
    one, before a statement, a stored override or a limiter map holds the name."""
    if namespace and (reason := sent_name_refusal("namespace", namespace)):
        raise ValidationError(f"`namespace`: {reason}", field="namespace")


def _refuse_unserved(namespace: str | None) -> None:
    """These reads run outside the gate (with auth off, for anyone), so they refuse a
    mirror's or a code store's name themselves, whose rows their statements leave out
    besides, and a name past the bound a call may send (422), before a statement holds it."""
    if namespace and is_reserved_name(namespace):
        raise AuthInsufficientError(RESERVED_REFUSED)
    refuse_unsendable_namespace(namespace)


@admin_router.post("/v1/admin/audit.summary")
async def admin_audit_summary(
    input: AuditSummaryInput, auth: Annotated[Any, Depends(require_admin)] = None
) -> AuditSummaryOutput:
    """Aggregate audit_log by event_type in a window, over the orgs the caller may read;
    a namespace the body names is counted only where the caller may read it.

    A call that names no namespace counts every row, those of restricted namespaces
    included, and asks for no restricted set. A call that names a namespace counts none
    of an org's rows of it where it is restricted and the caller may not read it, as for
    a namespace with no audit rows, and answers 503 when the restricted set of an org it
    counts cannot be read."""
    _refuse_unserved(input.namespace)
    if input.org:
        await admit_org(auth, input.org, "read the audit of")
    rows = await admin_repo.audit_summary(
        input.since_seconds,
        org=input.org,
        namespace=input.namespace,
    )
    if not input.org:
        readable = set(await admitted_orgs(auth, (r["org"] for r in rows)))
        rows = [r for r in rows if r["org"] in readable]
    if input.namespace:
        # A count keyed by nothing inside a namespace is whole; one the body names is the
        # namespace's own, and a caller the restricted gate refuses there counts none.
        hidden = set(await hidden_namespaces(auth, (r["org"] for r in rows)))
        rows = [r for r in rows if (r["org"], input.namespace) not in hidden]
    by_type: dict[str, dict[str, Any]] = {}
    for r in rows:
        t = by_type.setdefault(
            r["event_type"],
            {
                "event_type": r["event_type"],
                "cnt": 0,
                "first_ts": r["first_ts"],
                "last_ts": r["last_ts"],
            },
        )
        t["cnt"] += int(r["cnt"])
        t["first_ts"] = min(t["first_ts"], r["first_ts"])
        t["last_ts"] = max(t["last_ts"], r["last_ts"])
    return AuditSummaryOutput.model_validate(
        {
            "rows": [
                {
                    "event_type": t["event_type"],
                    "count": t["cnt"],
                    "first_ts": t["first_ts"].isoformat(),
                    "last_ts": t["last_ts"].isoformat(),
                }
                for t in sorted(by_type.values(), key=lambda t: (-t["cnt"], t["event_type"]))
            ],
            "total": sum(t["cnt"] for t in by_type.values()),
            "since_seconds": input.since_seconds,
        }
    )


@admin_router.post("/v1/admin/events.tail")
async def admin_events_tail(
    input: EventsTailInput, auth: Annotated[Any, Depends(require_admin)] = None
) -> EventsTailOutput:
    """Recent rows from `loom.agent_events` for live debugging, of the orgs and
    namespaces the caller may read.

    The rows of a restricted namespace the caller may not read are left out before
    `limit` is applied, so a call that names one answers as for a namespace with no
    events. A restricted set that cannot be read in an org the call reads answers 503."""
    _refuse_unserved(input.namespace)
    orgs = await _orgs_to_read(
        auth, input.org, "read the events of", lambda: admin_repo.event_orgs(input.since_seconds)
    )
    filters: dict[str, str | bool] = {}
    for key in ("namespace", "agent", "operation"):
        val = getattr(input, key)
        if val:
            filters[key] = val
    if input.success is not None:
        filters["success"] = input.success
    rows = await admin_repo.events_tail(
        input.since_seconds,
        input.limit,
        orgs=orgs,
        hidden=await hidden_namespaces(auth, orgs),
        filters=filters,
        operator=_raw_event_diagnostics(auth),
    )
    return EventsTailOutput.model_validate(
        {
            "rows": [
                {
                    "ts": r["ts"].isoformat(),
                    "org": r["org"],
                    "namespace": r["namespace"],
                    "agent": r["agent"],
                    "operation": r["operation"],
                    "latency_ms": int(r["latency_ms"]),
                    "success": bool(r["success"]),
                    "error_code": r["error_code"],
                    "request_id": r["request_id"],
                    "trace_id": r["trace_id"],
                    "pack_tokens": r["pack_tokens"],
                    "pack_sections": r["pack_sections"] or None,
                }
                for r in rows
            ],
            "since_seconds": input.since_seconds,
        }
    )


# ============================================================
# Budget + ratelimit admin
# ============================================================


@admin_router.post("/v1/admin/budget.violations")
async def admin_budget_violations(
    input: BudgetViolationsInput, auth: Annotated[Any, Depends(require_admin)] = None
) -> BudgetViolationsOutput:
    """Aggregate recent `budget.violated` events (loom.events): a sampled
    per-namespace drill-down of the requests over their latency budget, in the orgs and
    namespaces the caller may read.

    The events of a restricted namespace the caller may not read are left out before
    they are counted or `limit` is applied. A restricted set that cannot be read in an
    org the call reads answers 503."""
    since_seconds = input.since_seconds
    orgs = await _orgs_to_read(
        auth,
        input.org,
        "read the budget violations of",
        lambda: admin_repo.budget_violation_orgs(since_seconds),
    )
    rows = await admin_repo.budget_violations(
        since_seconds, input.limit, orgs=orgs, hidden=await hidden_namespaces(auth, orgs)
    )

    total = sum(int(r["violations"]) for r in rows)
    out_rows = [
        {
            "namespace": r["namespace"],
            "operation": r["operation"],
            "violations": int(r["violations"]),
            "max_overage_ratio": float(r["max_overage_ratio"]),
            "avg_overage_ratio": float(r["avg_overage_ratio"]),
            "last_violation_at": (
                r["last_violation_at"].isoformat() if r["last_violation_at"] else None
            ),
        }
        for r in rows
    ]
    return BudgetViolationsOutput.model_validate(
        {
            "rows": out_rows,
            "since_seconds": since_seconds,
            "total_violations": total,
        }
    )


_CLASSES = frozenset({"service-account", "user", "anonymous"})


def _attribution_label(name: str, calls: int, claimed: int) -> str:
    """`class` for a subject-class bucket; else `claimed` when
    every call's tag was bound by a token claim, `self-reported` when none
    was, `mixed` otherwise."""
    if name in _CLASSES:
        return "class"
    if calls > 0 and claimed >= calls:
        return "claimed"
    if claimed == 0:
        return "self-reported"
    return "mixed"


@admin_router.post("/v1/admin/consumers")
async def admin_consumers(
    input: ConsumersInput, auth: Annotated[Any, Depends(require_admin)] = None
) -> ConsumersOutput:
    """Per-consumer calls, error rate, p50, spend and outcome feedback over
    each requested window — read-only aggregates over
    agent_events and code_search_outcome, joined by consumer name, of the orgs and
    namespaces the caller may read.

    The requests, outcome feedback and tagging of a restricted namespace the caller may
    not read are left out before they are counted. A restricted set that cannot be read
    in an org the call reads answers 503."""
    from server.observability.budgets import get_overrides

    # The longest window reads every org a shorter one does.
    orgs = await _orgs_to_read(
        auth,
        input.org,
        "read the consumers of",
        lambda: admin_repo.consumer_orgs(max(input.windows_seconds)),
    )
    hidden = await hidden_namespaces(auth, orgs)
    operator = _raw_event_diagnostics(auth)
    windows: list[ConsumersWindow] = []
    for since in input.windows_seconds:
        rows, outcomes = await asyncio.gather(
            admin_repo.consumers(since, input.limit, orgs=orgs, hidden=hidden, operator=operator),
            admin_repo.consumer_outcomes(since, input.limit, orgs=orgs, hidden=hidden),
        )
        # Tagged / untagged per token identity; additive, so a
        # failed read leaves the window's rows intact.
        tagging_rows: list[dict[str, Any]] = []
        try:
            tagging_rows = await admin_repo.consumer_tagging(
                since, input.limit, orgs=orgs, hidden=hidden, operator=operator
            )
        except Exception as e:  # noqa: BLE001 — the split is additive
            log.warning("admin/consumers: tagging read failed (non-fatal): %s", e)
        by_name: dict[str, dict[str, Any]] = {}
        for r in rows:
            name = str(r.get("consumer_key") or "")
            last = r.get("last_seen")
            _calls = int(r["calls"])
            _claimed = int(r.get("claimed_calls") or 0)
            by_name[name] = {
                "consumer": name,
                "claimed_calls": _claimed,
                "claimed_spend_usd": float(r.get("claimed_spend_usd") or 0.0),
                "attribution": _attribution_label(name, _calls, _claimed),
                "calls": _calls,
                "errors": int(r["errors"]),
                "server_errors": int(r.get("server_errors") or 0),
                "error_rate": float(r["error_rate"] or 0.0),
                "p50_ms": float(r["p50_ms"] or 0.0),
                "p95_ms": float(r["p95_ms"] or 0.0),
                "spend_usd": float(r["spend_usd"] or 0.0),
                "outcome_calls": int(r.get("outcome_calls") or 0),
                "namespaces": int(r.get("namespaces") or 0),
                "ops_distinct": int(r.get("ops_distinct") or 0),
                "last_seen": (
                    last.isoformat()
                    if isinstance(last, datetime)
                    else (str(last) if last else None)
                ),
            }
        for o in outcomes:
            name = str(o.get("consumer_key") or "")
            row = by_name.setdefault(
                name,
                {
                    "consumer": name,
                    "calls": 0,
                    "errors": 0,
                    "server_errors": 0,
                    "error_rate": 0.0,
                    "p50_ms": 0.0,
                    "p95_ms": 0.0,
                    "spend_usd": 0.0,
                    "outcome_calls": 0,
                    "namespaces": 0,
                    "ops_distinct": 0,
                    "last_seen": None,
                },
            )
            row.update(
                outcome_rows=int(o.get("outcome_rows") or 0),
                outcome_positive=int(o.get("outcome_positive") or 0),
                outcome_negative=int(o.get("outcome_negative") or 0),
                shunt_rows=int(o.get("shunt_rows") or 0),
                tokens_saved=int(o.get("tokens_saved") or 0),
            )
        tagged = sum(
            float(r["spend_usd"]) for r in by_name.values() if r["consumer"] not in _CLASSES
        )
        bound = sum(float(r.get("claimed_spend_usd") or 0.0) for r in by_name.values())
        windows.append(
            ConsumersWindow(
                since_seconds=since,
                rows=[
                    ConsumerRow(**r)
                    for r in sorted(by_name.values(), key=lambda r: (-r["calls"], r["consumer"]))
                ],
                tagging=[
                    ConsumerTaggingRow(
                        org=str(t.get("org") or ""),
                        agent=str(t.get("agent") or ""),
                        calls=int(t.get("calls") or 0),
                        tagged=int(t.get("tagged") or 0),
                        untagged=int(t.get("untagged") or 0),
                        tagged_ratio=float(t.get("tagged_ratio") or 0.0),
                        tag=str(t.get("tag") or ""),
                        tagged_ops=int(t.get("tagged_ops") or 0),
                        untagged_ops=int(t.get("untagged_ops") or 0),
                    )
                    for t in (tagging_rows or [])
                ],
                tagged_spend_usd=round(tagged, 6),
                claim_bound_spend_usd=round(bound, 6),
                claim_bound_share=round(bound / tagged, 4) if tagged > 0 else 0.0,
            )
        )
    rules: dict[str, dict[str, int | float]] = {}
    rules.update(get_overrides().settings_map())
    rules.update(get_overrides().snapshot_by_consumer())
    return ConsumersOutput(windows=windows, budget_overrides_by_consumer=rules)


@admin_router.post("/v1/admin/budget.set")
async def admin_budget_set(input: BudgetSetInput) -> BudgetSetOutput:
    """Install or clear a per-operation latency-budget override.

    Body: {op, budget_ms}  — install  /  {op, clear: true}  — remove.
    With `consumer`: {consumer, op | "*", budget_ms | budget: "3x"}
    installs for that consumer only; {consumer, op, clear: true} removes it.
    """
    from server.core import runtime_overrides as ro
    from server.core.governance_fields import UNREAD
    from server.core.numbers import parse_budget_value
    from server.observability.budgets import fallback_ms, get_overrides, stored_ms

    set_query_tag("admin.budget_set")
    overrides = get_overrides()
    # The budget in force with no such override, which a governance record compares with.
    fallback = fallback_ms(input.op, consumer=input.consumer or "")
    default = UNREAD if fallback is None else fallback
    if input.consumer:
        if input.clear:
            await ro.clear(ro.BUDGET_CONSUMER, (input.consumer, input.op or "*"), default=default)
            overrides.clear_for_consumer(input.consumer, input.op)
            return BudgetSetOutput(ok=True, cleared=True, op=input.op, consumer=input.consumer)
        value: int | str | None = input.budget if input.budget is not None else input.budget_ms
        if value is None:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "VALIDATION_FAILED",
                    "message": "budget_ms (ms) or budget ('<n>x') required when clear=false",
                },
            )
        if parse_budget_value(value) is None:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "VALIDATION_FAILED",
                    "message": "budget must be a non-negative integer (ms) or '<n>x'",
                },
            )
        # Stored first: a failed write changes no process.
        await ro.put(ro.BUDGET_CONSUMER, (input.consumer, input.op or "*"), value, default=default)
        overrides.set_for_consumer(input.consumer, input.op, value)
        return BudgetSetOutput(
            ok=True,
            op=input.op,
            consumer=input.consumer,
            budget=value,
            budget_ms=value if isinstance(value, int) else None,
        )
    if input.clear:
        await ro.clear(ro.BUDGET_OP, (input.op,), default=default)
        overrides.clear(input.op)
        return BudgetSetOutput.model_validate({"ok": True, "cleared": True, "op": input.op})
    if input.budget_ms is None:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "VALIDATION_FAILED",
                "message": "budget_ms required when clear=false",
            },
        )
    try:
        stored_ms(input.budget_ms)  # refused before it is stored
    except ValueError as e:
        raise HTTPException(
            status_code=422, detail={"code": "VALIDATION_FAILED", "message": str(e)}
        ) from e
    await ro.put(ro.BUDGET_OP, (input.op,), input.budget_ms, default=default)
    overrides.set(input.op, input.budget_ms)
    return BudgetSetOutput.model_validate(
        {"ok": True, "op": input.op, "budget_ms": input.budget_ms}
    )


@admin_router.post("/v1/admin/ratelimit.set")
async def admin_ratelimit_set(
    input: RatelimitSetInput, info: Annotated[Any, Depends(require_admin)] = None
) -> RatelimitSetOutput:
    """Install a per-(namespace|org) rate-limit override.

    Body shapes (exactly one of namespace / org, plus op_class):
      {namespace, op_class, capacity, rate}     — install
      {namespace, op_class, clear: true}        — remove
      {org,       op_class, capacity, rate}     — install (org-tier)
      {org,       op_class, clear: true}        — remove (org-tier)

    A namespace override names no org: it applies to the namespace of that name in every
    org. It is installed or removed with auth off, or by a caller every org of the
    namespace directory, and on a cell every org the cell holds, admits; any other caller
    answers 403 `AUTH_INSUFFICIENT`, the same for every name, and the orgs or a decision
    that cannot be read answer 503. An org override is decided in the org its body names.
    """
    from server.core import runtime_overrides as ro
    from server.core.ratelimit import DEFAULT_LIMITS, DEFAULT_ORG_LIMITS, Limit, get_limiter

    set_query_tag("admin.ratelimit_set")
    ns = input.namespace or ""
    org = input.org or ""
    if bool(ns) == bool(org):
        raise HTTPException(
            status_code=422,
            detail={
                "code": "VALIDATION_FAILED",
                "message": "exactly one of `namespace` or `org` required",
            },
        )
    if org:
        # A cell sets limits only for an org it holds, after the gate's subject check.
        await admit_org(info, org, "set a rate limit for")
    elif not await every_org_admits(info):
        # The message is one for every name: it tells nothing of which org holds it.
        raise AuthInsufficientError(
            "a namespace's rate limit applies to that name in every org, and an org "
            "refuses the subject this token acts for: set the limit of an org instead"
        )
    limiter = get_limiter()
    # The op class's limit with no override, which a governance record compares with.
    defaults = DEFAULT_LIMITS if ns else DEFAULT_ORG_LIMITS
    fallback = defaults.get(input.op_class, defaults["default"])
    default = {"capacity": fallback.capacity, "rate": fallback.rate}
    if input.clear:
        if ns:
            await ro.clear(ro.RATELIMIT_NAMESPACE, (ns, input.op_class), default=default)
            limiter.clear_namespace_limit(ns, input.op_class)
            return RatelimitSetOutput.model_validate(
                {
                    "ok": True,
                    "cleared": True,
                    "scope": "namespace",
                    "key": ns,
                    "op_class": input.op_class,
                }
            )
        await ro.clear(ro.RATELIMIT_ORG, (org, input.op_class), default=default)
        limiter.clear_org_limit(org, input.op_class)
        return RatelimitSetOutput.model_validate(
            {
                "ok": True,
                "cleared": True,
                "scope": "org",
                "key": org,
                "op_class": input.op_class,
            }
        )
    # An install refuses a namespace name past the bound a call may send. The clear above
    # asks no bound, so an override stored under a longer name can be removed. With a
    # governance journal store a clear that lowers the limit is recorded first, under its
    # whole key: a record past `governance_journal.BODY_MAX_BYTES` raises, the override stays.
    refuse_unsendable_namespace(ns)
    if input.capacity is None or input.rate is None:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "VALIDATION_FAILED",
                "message": "capacity and rate required when clear=false",
            },
        )
    value = {"capacity": input.capacity, "rate": input.rate}
    if ns:
        await ro.put(ro.RATELIMIT_NAMESPACE, (ns, input.op_class), value, default=default)
        limiter.set_namespace_limit(
            ns,
            input.op_class,
            Limit(capacity=input.capacity, rate=input.rate),
        )
        return RatelimitSetOutput.model_validate(
            {
                "ok": True,
                "scope": "namespace",
                "key": ns,
                "op_class": input.op_class,
                "capacity": input.capacity,
                "rate": input.rate,
            }
        )
    await ro.put(ro.RATELIMIT_ORG, (org, input.op_class), value, default=default)
    limiter.set_org_limit(
        org,
        input.op_class,
        Limit(capacity=input.capacity, rate=input.rate),
    )
    return RatelimitSetOutput.model_validate(
        {
            "ok": True,
            "scope": "org",
            "key": org,
            "op_class": input.op_class,
            "capacity": input.capacity,
            "rate": input.rate,
        }
    )


@admin_router.post("/v1/admin/tenant_quota.set")
async def admin_tenant_quota_set(
    input: TenantQuotaSetInput, info: Annotated[Any, Depends(require_admin)] = None
) -> TenantQuotaSetOutput:
    """Set or clear an org's own limit on what it holds (docs/architecture/org-quotas.md).

    Body shapes:
      {org, unit, limit}        — install: the org is held to `limit` in `unit`
      {org, unit, clear: true}  — remove: the deployment's default applies again

    Setting a memories or documents limit needs the Postgres memory authority; a clear and
    a code_repos limit are taken in both modes.
    """
    from server.core import org_quota, pg
    from server.core import runtime_overrides as ro
    from server.core.errors import PreconditionFailedError

    set_query_tag("admin.tenant_quota_set")
    await admit_org(info, input.org, "set a quota for")
    # A clear is taken in both modes: it removes a row an earlier build stored, which a
    # later move to the Postgres authority would otherwise adopt.
    if input.limit is not None and input.unit in org_quota.COUNTED_UNITS and not pg.enabled():
        raise PreconditionFailedError(
            f"a {input.unit} limit needs the Postgres memory authority: a ClickHouse-only "
            "deployment holds no org to one; nothing was changed"
        )
    key = (input.org, input.unit)
    # The stored row, not this process's view: another process may have changed it.
    stored = (await ro.load()).get(ro.TENANT_QUOTA, {}).get(key)
    previous = stored.get("limit") if isinstance(stored, dict) else None
    default = {"limit": org_quota.default_limit(input.unit)}
    if input.limit is None:  # clear: true
        await ro.clear(ro.TENANT_QUOTA, key, default=default)
        org_quota.clear_limit(*key)
    else:
        await ro.put(ro.TENANT_QUOTA, key, {"limit": input.limit}, default=default)
        org_quota.set_limit(*key, input.limit)
    return TenantQuotaSetOutput(
        ok=True, org=input.org, unit=input.unit, limit=input.limit, previous=previous
    )


@admin_router.post("/v1/admin/tenant_quota.list")
async def admin_tenant_quota_list(
    input: TenantQuotaListInput, info: Annotated[Any, Depends(require_admin)] = None
) -> TenantQuotaListOutput:
    """Each named org's limits beside what it holds, of the orgs the caller may read
    (docs/architecture/org-quotas.md).

    An org that refuses the caller is left out, as if it were not named. The own limits are
    read from the stored overrides, so a list that follows a set shows it whichever process
    answers; when they cannot be read, this process's limits answer. A count that cannot be
    read is answered as a null usage marked `usage_unread`: memories and documents when
    Postgres does not answer, code_repos when the repository registry does not.
    """
    from server.code.app.index import repo_registry
    from server.core import org_quota

    set_query_tag("admin.tenant_quota_list")
    readable = await admitted_orgs(info, input.orgs)
    counted, registered, own = await asyncio.gather(
        _unless_unread(org_quota.counted_usages(readable), "org usage counts"),
        _unless_unread(repo_registry.active_counts(readable), "repository counts"),
        _unless_unread(org_quota.stored_limits(), "stored org limits"),
    )
    unread = {
        *(org_quota.COUNTED_UNITS if counted is None else ()),
        *((org_quota.CODE_REPOS,) if registered is None else ()),
    }
    units: dict[str, list[TenantQuotaStanding]] = {org: [] for org in readable}
    for s in org_quota.standings(readable, counted or {}, registered or {}, own):
        units[s.org].append(
            TenantQuotaStanding(
                unit=s.unit,
                own=s.own,
                default=s.default,
                limit=s.limit,
                usage=s.usage,
                usage_unread=s.unit in unread,
                ratio=s.ratio,
                enforced=s.enforced,
            )
        )
    return TenantQuotaListOutput(
        orgs=[TenantQuotaListOrg(org=org, units=u) for org, u in units.items()],
        authority="postgres" if pg.enabled() else "clickhouse",
        near_ratio=org_quota.NEAR_RATIO,
    )


async def _unless_unread[T](read: Awaitable[T], what: str) -> T | None:
    """What `read` answers, or None when it fails."""
    try:
        return await read
    except Exception as e:  # noqa: BLE001 — an unread count or stored limit must not fail the list
        log.warning("admin: the %s were not read (%s)", what, type(e).__name__)
        return None


@admin_router.post("/v1/admin/tenant_inflight.set")
async def admin_tenant_inflight_set(
    input: TenantInflightSetInput, info: Annotated[Any, Depends(require_admin)] = None
) -> TenantInflightSetOutput:
    """Set or clear an org's own in-flight request cap on every server process.

    Body shapes:
      {org, per_process}   — install: at most `per_process` of the org's requests run at
                             once on each process, held to the request pool less its
                             tenant reserve
      {org, clear: true}   — remove: the deployment's formula applies again

    `applied` is the cap the answering process applies to the org now.
    """
    from server.core import runtime_overrides as ro
    from server.core import tenant_slots

    set_query_tag("admin.tenant_inflight_set")
    await admit_org(info, input.org, "set an in-flight cap for")
    # The stored row, not this process's view: another process may have changed it.
    stored = (await ro.load()).get(ro.TENANT_INFLIGHT, {}).get((input.org,))
    previous = stored.get("per_process") if isinstance(stored, dict) else None
    default = {"per_process": tenant_slots.default_inflight_cap()}
    if input.per_process is None:  # clear: true
        await ro.clear(ro.TENANT_INFLIGHT, (input.org,), default=default)
        tenant_slots.clear_inflight_cap(input.org)
    else:
        await ro.put(
            ro.TENANT_INFLIGHT,
            (input.org,),
            {"per_process": input.per_process},
            default=default,
        )
        tenant_slots.set_inflight_cap(input.org, input.per_process)
    return TenantInflightSetOutput(
        ok=True,
        org=input.org,
        per_process=input.per_process,
        previous=previous,
        applied=tenant_slots.inflight_cap(input.org),
    )


@admin_router.post("/v1/admin/settings.list")
async def admin_settings_list(input: SettingsListInput) -> SettingsListOutput:
    """Every setting with its value in force in this process, its default, where
    the value came from (override, dashboard, env, env_file, settings_file,
    inferred, default) and whether it is live; and the oldest ClickHouse replica's
    version against Loom's floor."""
    from server.core import settings_overrides
    from server.core.ch import get_client
    from server.core.schema import preflight

    rows = settings_overrides.rows(prefix=input.prefix, changed=input.changed)
    set_query_tag("admin.settings_list")
    version: str | None = None
    try:
        # Bounded as the readiness floor check bounds it: a hung replica leaves it unread.
        async with asyncio.timeout(settings.readiness_check_timeout_s):
            version = await preflight.oldest_replica_version(get_client())
    except Exception as e:  # noqa: BLE001 — the settings list must answer when the version is unread
        log.info("settings list: ClickHouse version unread: %s", error_summary(e))
    clickhouse = ClickHouseFloor(
        version=version,
        floor=preflight.floor_of(version or ""),
        admitted=None if version is None else preflight.admitted(version),
    )
    return SettingsListOutput(settings=[SettingRow(**r) for r in rows], clickhouse=clickhouse)


@admin_router.post("/v1/admin/settings.set")
async def admin_settings_set(
    request: Request,
    input: SettingSetInput,
    # The router's own gate, cached for the request: the token is verified once.
    info: Annotated[Any, Depends(require_admin)],
) -> SettingSetOutput:
    """Install a deployment-wide override of a live setting ({name, value}) or
    remove it ({name, clear: true}); with `expected`, only while that is the value
    in force. Every process applies it within `runtime_overrides_refresh_seconds`;
    this one at once. A change of a copy bound or of the full sync interval also answers
    `warnings`: the sources whose turns arrive less often than the new value, and the
    value to set back."""
    from server.auth.single_user import single_user_subject
    from server.core.settings_overrides import NOT_GIVEN
    from server.insights.app import settings_changes

    set_query_tag("admin.settings_set")
    refuse_browser_reach(request, "setting changes")
    row, warnings = await settings_changes.change(
        input.name,
        input.value,
        clear=input.clear,
        expected=input.expected if "expected" in input.model_fields_set else NOT_GIVEN,
        actor=info.subject if info is not None else (single_user_subject() or "dev-admin"),
    )
    return SettingSetOutput(
        ok=True,
        setting=SettingRow(**row) if row else None,
        warnings=[SettingWarning(**w) for w in warnings],
    )


@admin_router.post("/v1/admin/settings.history")
async def admin_settings_history(input: SettingsHistoryInput) -> SettingsHistoryOutput:
    """The recorded changes of one setting, or of every setting, newest first: who
    made each, the value before and after. Undo one by setting `previous` back when
    `previous_source` is `override`, by a reset when it is another source; a null one
    (the reset of a setting this build lacks) has no undo."""
    from server.insights.app import settings_changes

    rows = await settings_changes.history(input.name, input.limit)
    return SettingsHistoryOutput(changes=[SettingChange(**r) for r in rows])


# ============================================================
# Fleet observability — aggregate views over agent_events / audit_log
# ============================================================


@admin_router.post("/v1/admin/fleet.cost")
async def admin_fleet_cost(
    input: FleetCostInput, auth: Annotated[Any, Depends(require_admin)] = None
) -> FleetCostOutput:
    """Top-N tenants by attributed cost over a window, over the orgs the caller may read
    and, grouped by namespace or agent, the namespaces the caller may read.

    Grouped by namespace or agent, the events of a restricted namespace the caller may
    not read are left out before any sum or `top_n`, and a restricted set that cannot be
    read in an org the call reads answers 503. Grouped by org, each row is the org's
    whole cost, its restricted namespaces included, and no restricted set is asked for."""
    since_seconds = input.since_seconds
    top_n = input.top_n
    group_by = input.group_by
    # An org's agents and namespaces, with their cost, are its data as much as its own
    # row, so a refused org's events are left out before any grouping.
    orgs = await _orgs_to_read(auth, None, "", lambda: admin_repo.event_orgs(since_seconds))
    # An org's own row is its whole cost: a total that lacked some namespaces would be a
    # wrong number. A namespace's or an agent's row is the namespace's data.
    hidden = [] if group_by == "org" else await hidden_namespaces(auth, orgs)
    rows = await admin_repo.fleet_cost(
        since_seconds,
        top_n,
        group_by,
        orgs=orgs,
        hidden=hidden,
        operator=_raw_event_diagnostics(auth),
    )
    return FleetCostOutput.model_validate(
        {
            "rows": [
                {
                    "key": r["key"],
                    "total_cost_usd": float(r["total_cost_usd"] or 0.0),
                    "total_calls": int(r["total_calls"]),
                    "ops_distinct": int(r["ops_distinct"]),
                    **(
                        {"namespaces_distinct": int(r["namespaces_distinct"])}
                        if group_by != "namespace"
                        else {}
                    ),
                }
                for r in rows
            ],
            "since_seconds": since_seconds,
            "group_by": group_by,
            "top_n": top_n,
        }
    )


# ============================================================
# Prompt evaluation gate (Langfuse-backed)
# ============================================================


# The traces one evaluation reads, and the scores it reads per trace.
_EVAL_TRACES = 200
_EVAL_SCORES_PER_TRACE = 10


async def _rubric_scores(
    c: httpx.AsyncClient, backend: LangfuseBackend, trace_ids: list[str], rubric: str
) -> list[float]:
    """The numeric `rubric` scores on each trace. Langfuse 4 serves the score
    list only under `/api/public/v3/scores`. A failed read raises, so the caller
    answers 502 rather than reporting that no scores exist."""
    path = "/api/public/v3/scores" if await backend.api_major(c) >= 4 else "/api/public/scores"
    scores: list[float] = []
    for tid in trace_ids:
        r = await backend.get_retried(
            c, path, {"traceId": tid, "name": rubric, "limit": _EVAL_SCORES_PER_TRACE}
        )
        r.raise_for_status()
        for row in r.json().get("data") or []:
            try:
                scores.append(float(row.get("value")))
            except (TypeError, ValueError):
                pass
    return scores


@admin_router.post("/v1/admin/prompts.evaluate")
async def admin_prompts_evaluate(input: PromptsEvaluateInput) -> PromptsEvaluateOutput:
    """Compute a should-promote verdict for one prompt version.

    Finds the Langfuse traces tagged `prompt:<name>:<version>` (each generation
    linked to that prompt version carries the tag) and applies the
    (min_evals, threshold) gate to their `rubric` scores. Never mutates Langfuse.
    """
    name = input.prompt_name
    version = input.prompt_version
    rubric = input.rubric
    min_evals = input.min_evals
    threshold = input.threshold

    if not settings.langfuse_url or not settings.langfuse_admin_token:
        # 501 not 503: integration disabled, not down — clients should not retry.
        raise HTTPException(
            status_code=501,
            detail={
                "code": "INTEGRATION_NOT_CONFIGURED",
                "message": "Langfuse not configured; prompts.evaluate "
                "requires LOOM_LANGFUSE_URL + "
                "LOOM_LANGFUSE_ADMIN_TOKEN",
            },
        )

    backend = LangfuseBackend(
        settings.langfuse_url, settings.langfuse_admin_token, settings.langfuse_timeout_s
    )
    tag = f"prompt:{name}:{version}"
    try:
        async with new_client(timeout=settings.langfuse_timeout_s) as c:
            trace_ids = await backend.find_trace_ids(c, tags=[tag], first=_EVAL_TRACES)
            scores = await _rubric_scores(c, backend, trace_ids, rubric)
    except (ErasureBackendError, httpx.HTTPError, ValueError) as e:
        log.exception("prompt eval: Langfuse read failed for %s", log_value(tag))
        raise HTTPException(
            status_code=502,
            detail={
                "code": "BACKEND_UNAVAILABLE",
                "message": f"Langfuse read failed: {type(e).__name__}: {e}",
            },
        ) from e
    if not trace_ids:
        return PromptsEvaluateOutput.model_validate(
            {
                "should_promote": False,
                "eval_count": 0,
                "mean_score": None,
                "min_score": None,
                "threshold": threshold,
                "rationale": f"no traces tagged {tag!r}; nothing to evaluate",
                "prompt_name": name,
                "prompt_version": version,
            }
        )

    if not scores:
        return PromptsEvaluateOutput.model_validate(
            {
                "should_promote": False,
                "eval_count": 0,
                "mean_score": None,
                "min_score": None,
                "threshold": threshold,
                "rationale": f"{len(trace_ids)} traces matched but no '{rubric}' scores found",
                "prompt_name": name,
                "prompt_version": version,
            }
        )

    mean = sum(scores) / len(scores)
    mn = min(scores)
    enough_evals = len(scores) >= min_evals
    score_passes = mean >= threshold
    should = enough_evals and score_passes
    if not enough_evals:
        rationale = (
            f"only {len(scores)} score(s) for rubric={rubric!r}; "
            f"need ≥ {min_evals} before promoting"
        )
    elif not score_passes:
        rationale = f"mean score {mean:.3f} below threshold {threshold:.2f} ({len(scores)} evals)"
    else:
        rationale = (
            f"{len(scores)} evals, mean {mean:.3f} ≥ threshold {threshold:.2f} "
            f"(min observed {mn:.3f}) — promote"
        )
    return PromptsEvaluateOutput.model_validate(
        {
            "should_promote": should,
            "eval_count": len(scores),
            "mean_score": mean,
            "min_score": mn,
            "threshold": threshold,
            "rationale": rationale,
            "prompt_name": name,
            "prompt_version": version,
        }
    )


# ============================================================
# Token minting (admin-gated)
# ============================================================


@org_admin_router.post("/v1/admin/token.mint")
async def admin_token_mint(
    request: Request,
    input: TokenMintInput,
) -> TokenMintOutput:
    """Mint a Loom JWT. Requires ORG_ADMIN in `input.org`; the token is
    delegated from the caller's (`server.auth.delegation`), so it never
    outranks the caller's token or live grants. It is saved to the caller's
    token list under `input.name`, with its own `sa:` subject, and revoked
    there; `loom mint-token` mints for any other subject."""
    from server.auth.default_namespace import auth_off_subject
    from server.auth.delegation import DEFAULT_TTL_DAYS, NEVER, Delegated, delegable_role, delegate
    from server.auth.grant_claims import service_account_change
    from server.auth.jwt import new_jti
    from server.code.domain.index.repos import derived_once
    from server.core.datetimes import naive_utc_now_seconds
    from server.identity.app import me_service_accounts as tokens
    from server.identity.app import token_grants
    from server.identity.app.caller_home import is_memory_home, minted_home, star_home
    from server.identity.app.namespace_kinds import kind_map
    from server.identity.app.restricted_access import note_restricted_grants
    from server.identity.app.token_saves_to import asked_saves_to, saves_to_target

    # Redundant with the router-level dependency; kept so the gate holds even
    # if this handler is ever mounted on another router.
    info = await require_org_admin(request)
    await admit_org(info, input.org, "mint a token for")
    body = await request.json()
    if info is not None:
        creator = info.subject
    else:
        # Auth off: a valid bearer names the owner, in its own org; else the single user.
        bearer = await tokens.dev_bearer(request)
        await admit_org(bearer, input.org, "mint a token for")
        creator = bearer.subject if bearer is not None else auth_off_subject()
    if input.name is None and "subject" in body:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "VALIDATION_FAILED",
                "message": "`subject` is retired: pass `name` (the token gets its own `sa:` "
                "subject); `loom mint-token` mints for a given subject",
            },
        )
    name = tokens.token_name(input.name)
    for role in input.roles:
        delegable_role(role)
    requested = input.requested_roles()
    asked = asked_saves_to(input.saves_to, everything="*" in requested)

    jti = new_jti()
    # each namespace is asked whether it is restricted and whether it is a repository,
    # and the one named before `*` for its kind
    with derived_once():
        async with service_account_change(input.org, name):
            await tokens.refuse_taken_name(input.org, name, creator)
            if info is not None:
                delegated = await delegate(
                    info,
                    org=input.org,
                    requested=requested,
                    scoped=bool(input.ns_roles),
                    ttl_seconds=input.ttl_seconds,
                    is_service_account=True,
                )
                # Capped at the caller's own grant there; read before anything is saved.
                roles_on = await token_grants.restricted_roles(
                    input.org, creator, delegated, requested
                )
            else:
                # Auth off: nothing to delegate from.
                ttl = DEFAULT_TTL_DAYS * 86400 if input.ttl_seconds is None else input.ttl_seconds
                delegated = Delegated(
                    org=input.org,
                    namespaces=list(input.namespaces),
                    roles=[] if input.ns_roles else list(input.roles),
                    ns_roles=dict(input.ns_roles) if input.ns_roles else None,
                    write_namespaces=None,
                    read_scope="",
                    read_user_id="",
                    ttl_seconds=None if ttl == NEVER else ttl,
                    parents=[],
                    parent_subjects=[],
                    parent_iats=[],
                    creator="",
                    is_service_account=True,
                )
                # Every namespace of the token; the grant below keeps only the restricted ones.
                flat_role = (delegated.roles or ["viewer"])[0]
                roles_on = delegated.ns_roles or dict.fromkeys(delegated.namespaces, flat_role)
            delegated = await saves_to_target(
                input.org, delegated, asked, before_star=star_home(input.namespaces)
            )
            # Before the token is saved: a refusal (an unread code registry) strands nothing.
            is_code = await token_grants.code_namespace_predicate(input.org, list(roles_on))
            sa_subject = tokens.new_token_subject(input.org, name, creator)
            minted = delegated.mint(sa_subject, jti=jti, consumer=input.consumer or None)
            await tokens.save_token(
                name, sa_subject, delegated, created_by=creator, now=naive_utc_now_seconds()
            )
        # A restricted namespace is read only by a subject with a direct grant there.
        granted = await token_grants.grant_restricted_to_token(
            input.org, sa_subject, creator, roles_on, is_code_namespace=is_code
        )
        await note_restricted_grants(
            info, op="admin.token.mint", org=input.org, namespaces=granted, granted_to=sa_subject
        )
        if info is not None:
            await _audit_mint(info, input, delegated, sa_subject, jti)
        # The token's recorded target: a list token's saves_to, else its writable memory
        # home before `*` (`caller_home.minted_home`), else "" (it only reads, or follows
        # its owner's pick).
        home = minted_home(delegated.as_auth(sa_subject))
        if home and not (
            is_memory_home(await kind_map(input.org), home) and delegated.writes(home)
        ):
            home = ""
    # Retired: the token's subject is its own, and it is always a service account.
    ignored = sorted({"subject", "is_service_account"} & set(body))
    saves_to = delegated.saves_to or home
    return TokenMintOutput.model_validate(
        {
            "token": minted,
            "jti": jti,
            "name": name,
            "subject": sa_subject,
            "org": input.org,
            "namespaces": delegated.namespaces,
            "roles": delegated.roles,
            "ns_roles": delegated.ns_roles or None,
            "consumer": input.consumer,
            "ttl_seconds": delegated.ttl_seconds,
            "saves_to": saves_to,
            "ignored_args": ignored,
        }
    )


def refuse_browser_reach(request: Request, what: str) -> None:
    """Refuse a write a web page could send from the operator's browser: with auth
    off, a Host that is not loopback (DNS rebinding of a keyless local install); always,
    a cross-site Origin or Sec-Fetch-Site."""
    if not settings.auth_actually_required() and request.url.hostname not in (
        "localhost",
        "127.0.0.1",
        "::1",
    ):
        raise HTTPException(403, f"Enable authentication for remote {what}")
    origin = request.headers.get("origin")
    if origin:
        parsed = urlsplit(origin)
        if (parsed.scheme, parsed.netloc) != (request.url.scheme, request.url.netloc):
            raise HTTPException(403, f"Cross-origin {what} is not allowed")
    if request.headers.get("sec-fetch-site", "none") not in ("same-origin", "none"):
        raise HTTPException(403, f"Cross-origin {what} is not allowed")


async def admit_org(info: AuthInfo | None, org: str, action: str) -> None:
    """An admin acts inside its own org, a platform admin in any, and on a cell only in
    an org the cell holds (`server.auth.tenancy`): every route whose body names the
    org it acts in admits it here before anything else. As at the op gate, the subject
    the token acts for is checked in that org first (`tenancy.acted_for_and_held`), so one
    the gate refuses there learns nothing of where the org is placed, nor records it. The
    403 names the org the body named. An org a route finds from a row instead, by a name
    its body gave, is decided by `admits_found_row`. An org name past the bound a call
    may send is a 422 for every caller, before any check reads the name."""
    from server.auth import tenancy
    from server.core.naming import named

    if reason := sent_name_refusal("org", org):
        raise ValidationError(f"`org`: {reason}", field="org")
    refuse_foreign_org(info, org, action)
    refused = await _refused_in(info, org)
    if refused is not None:
        where = "the token's own org" if named(org) is None else f"org {quoted_name(org)}"
        message = f"cannot {action} {where}: {tenancy.refused_because(refused, info)}"
        raise HTTPException(
            status_code=403, detail={"code": "AUTH_INSUFFICIENT", "message": message}
        ) from refused


async def admits_found_row(info: AuthInfo | None, org: str) -> bool:
    """Whether a route may act on a row it found in `org` by a name its body gave, which
    names no org: `admit_org`'s check as a verdict. False where the org refuses the
    caller, whose row the route then answers as it answers a name nobody holds, never
    with a 403 that tells the name is held or where. A route that acts in every org when
    its body names none (`sso.adopt`, `sso.unlink`, `sso.password_link`) asks it of each
    org it finds accounts in, and a bot route of the org of the bot it acts on
    (`bots.disable`, `bots.provision_agent`) or moves out of another org (`bots.create`),
    before it writes. What the cell refuses in an org that admits the subject (a
    suspended org, another cell's, one with no row) and a decision that cannot be read
    raise as they do in `admit_org`."""
    return await _refused_in(info, org) is None


async def _refused_in(info: AuthInfo | None, org: str) -> PermissionError | None:
    """The refusal of `info` in `org` by the op gate's order (`tenancy.acted_for_and_held`),
    None when it is admitted. Anything else that check raises passes through."""
    from server.auth import tenancy
    from server.core.naming import named

    # A body naming no org ("" or "-") is checked in the token's own org; any other value,
    # `*` and a padded name among them, as sent, since the route acts in it as sent.
    try:
        await tenancy.acted_for_and_held(named(org), info)
    except PermissionError as e:
        return e
    return None


# Subject checks one read runs at once: on a cold memo each reads a few statements.
# not a setting: one request's fan-out; the ClickHouse pool bounds the total
_ORG_CHECKS_AT_ONCE = 8


async def admitted_orgs(info: AuthInfo | None, orgs: Iterable[str]) -> list[str]:
    """The orgs of `orgs` in which the subject the token acts for is not refused
    (`authz.check_acted_for`, in each org as `admit_org` reads a body's: "" and "-" in the
    token's own), each checked once, `_ORG_CHECKS_AT_ONCE` at a time. A platform-admin
    read naming no org keeps to these, as if the others held no rows; the first check that
    cannot be read raises its 503 and ends the others, so the read never answers for part
    of its orgs."""
    from server.core.naming import named

    spanned = sorted(set(orgs))
    scopes = list(dict.fromkeys(named(org) for org in spanned))
    at_once = asyncio.Semaphore(_ORG_CHECKS_AT_ONCE)

    async def passes(scope: str | None) -> bool:
        async with at_once:
            try:
                await authz.check_acted_for(info, scope)
            except PermissionError:
                return False
            return True

    checks = [asyncio.create_task(passes(scope)) for scope in scopes]
    try:
        passed = dict(zip(scopes, await asyncio.gather(*checks), strict=True))
    finally:
        for check in checks:  # a done check ignores it
            check.cancel()
    return [org for org in spanned if passed[named(org)]]


async def every_org_admits(info: AuthInfo | None) -> bool:
    """Whether every org admits the subject the token acts for (`admitted_orgs`, whose
    verdict of each org this is): the orgs of the namespace directory and, on a cell, the
    orgs it holds (`tenancy.held_orgs`), each asked once. A cell holds an org before its
    first namespace and after its deletion, so such an org is asked too. True with auth
    off, where there is no subject to check, and with no org to ask: the gate has decided
    in the token's own org, and there is no other to refuse the caller. What holds for
    every org, the text of a worker's pass, a namespace's rate limit, a subject's
    revocation, the cutoff of the owners an adopt links and a bot whose tokens carry
    `platform_admin`, is served, set, written or registered only where this passes. The
    orgs are asked `_ORG_CHECKS_AT_ONCE` at a time, and none after one that refuses. The
    first check that cannot be read raises its 503, and so do orgs that cannot be read."""
    from server.auth import tenancy

    if info is None:
        return True
    try:
        orgs = sorted({*await admin_repo.directory_orgs(), *await tenancy.held_orgs()})
    except LoomServerError:
        raise
    except Exception as e:  # whatever failed: answered as a decision that cannot be read
        # The answer carries no cause, so the log names its class.
        log.warning("admin: the orgs to ask were not read (%s)", type(e).__name__)
        raise BackendUnavailableError("the orgs to ask cannot be read yet") from e
    for start in range(0, len(orgs), _ORG_CHECKS_AT_ONCE):
        batch = orgs[start : start + _ORG_CHECKS_AT_ONCE]
        if len(await admitted_orgs(info, batch)) != len(batch):
            return False
    return True


async def hidden_namespaces(
    info: AuthInfo | None, orgs: Iterable[str] | None
) -> list[tuple[str, str]]:
    """The `(org, namespace)` pairs a platform-admin diagnostic leaves out of `orgs`: each
    restricted namespace, by its directory row or its repository configuration, that the
    restricted gate refuses `info` at viewer (`authz.restricted_verdict`), one whose grant
    could not be read included. A repository whose org the cell check refuses a platform
    read in is hidden too. Empty with auth off and for no org. The restricted rows of the
    orgs are read together, before any check: a set that cannot be read raises a 503 with
    no check started, so the read never answers for part of its orgs. The gate is then
    asked of the names of `_ORG_CHECKS_AT_ONCE` orgs at a time."""
    from server.auth.directory import ClassificationUnavailable, directory
    from server.code.domain.index.repos import derived_once

    spanned = sorted(set(orgs or ()))
    if info is None or not spanned:
        return []
    try:
        restricted = await directory().restricted_sets(spanned)
    except ClassificationUnavailable as e:
        raise BackendUnavailableError(
            "the restricted namespaces of an org cannot be read yet"
        ) from e
    at_once = asyncio.Semaphore(_ORG_CHECKS_AT_ONCE)

    async def hidden_in(org: str) -> list[tuple[str, str]]:
        async with at_once:
            names = directory().restricted_code_namespaces(org) | restricted[org]
            hidden = []
            for name in sorted(names):
                try:
                    admitted = await authz.restricted_verdict(info, Role.VIEWER, org, name)
                except LoomServerError as e:
                    if e.status_code >= 500:
                        raise
                    admitted = False  # the cell refuses the org of a platform repository read
                if not admitted:
                    hidden.append((org, name))
            return hidden

    with derived_once():  # the gate is asked of each restricted namespace
        checks = [asyncio.create_task(hidden_in(org)) for org in spanned]
        try:
            found = await asyncio.gather(*checks)
        finally:
            for check in checks:  # a done check ignores it
                check.cancel()
    return [pair for pairs in found for pair in pairs]


async def _orgs_to_read(
    info: AuthInfo | None,
    org: str | None,
    action: str,
    spanned: Callable[[], Awaitable[list[str]]],
) -> list[str] | None:
    """The orgs a platform-admin read keeps to: the one its body names, once `admit_org`
    admits it; with none named, those of the orgs `spanned` reads that `admitted_orgs`
    passes. None (every org) with auth off, where there is no subject to check."""
    if org:
        await admit_org(info, org, action)
        return [org]
    if info is None:
        return None
    return await admitted_orgs(info, await spanned())


def refuse_foreign_org(info: AuthInfo | None, org: str, action: str) -> None:
    """An admin token acts inside its own org; only a platform admin crosses orgs."""
    if info is not None and org != info.org and not info.has_role(Role.PLATFORM_ADMIN):
        raise HTTPException(
            status_code=403,
            detail={
                "code": "AUTH_INSUFFICIENT",
                "message": unwielded_note(
                    f"cannot {action} org {quoted_name(org)} from org {quoted_name(info.org)}",
                    authz.wielding_admits(info),
                    info,
                ),
            },
        )


async def _audit_mint(
    info: AuthInfo, input: TokenMintInput, granted: Delegated, subject: str, jti: str
) -> None:
    """Records what the child was granted, not what was asked for."""
    namespaces = granted.namespaces
    await audit.emit(
        "token.minted",
        org=input.org,
        namespace=namespaces[0] if len(namespaces) == 1 else "-",
        actor=info.subject,
        subject={
            "subject": subject,
            "name": input.name,
            "jti": jti,
            "namespaces": namespaces,
            "roles": granted.roles,
            "ns_roles": granted.ns_roles,
            "consumer": input.consumer,
        },
    )


@org_admin_router.post("/v1/admin/namespace.adopt")
async def admin_namespace_adopt(
    request: Request,
    input: NamespaceAdoptInput,
) -> dict[str, object]:
    """Install a new admin on a standard namespace that has no remaining active
    admin grant: the recovery path for an orphaned one. Refuses if the namespace
    already has an active admin — use `grants.create` from that session instead.
    A collection, an unregistered name, a restricted namespace the restricted gate
    refuses the caller at admin and an unreadable classification get one 404; an
    orphaned restricted namespace is an operator's to repair."""
    # Redundant with the router-level dependency; kept because this handler
    # also needs the verified subject as the audit actor.
    from server.auth.single_user import single_user_subject

    info = await require_org_admin(request)
    refuse_unsendable_namespace(input.namespace)
    await admit_org(info, input.org, "adopt a namespace in")
    if info is not None and not authz.org_wide_admin(info, input.org):
        # Adoption makes a namespace's admin: an org admin's own token only, never a
        # delegated or impersonated one or a third-party client's session.
        raise HTTPException(
            status_code=403,
            detail={
                "code": "AUTH_INSUFFICIENT",
                "message": f"adopting a namespace of org {quoted_name(input.org)} needs an org "
                "admin of it signed in itself, or a platform admin",
            },
        )
    actor = info.subject if info is not None else (single_user_subject() or "dev-admin")

    from server.auth.sharing import is_collection
    from server.identity.app.grants import adopt_namespace
    from server.identity.app.namespace_classification import may_administer
    from server.identity.app.registration import namespace_row
    from server.identity.app.restricted_access import note_restricted_access

    # One 404 for every refusal below, so the answer tells no names apart.
    not_found = NamespaceNotFoundError(
        f"{quoted_name(input.namespace)} is not a namespace of org {quoted_name(input.org)}"
    )
    # A collection is never adopted (`adopt_namespace`); its name, which may carry
    # an end user's id, gets the same answer as a missing one.
    if is_collection(input.namespace):
        raise not_found
    row = await namespace_row(input.org, input.namespace)
    if row is None:
        raise not_found
    if info is not None and not await may_administer(info, input.org, input.namespace, row=row):
        raise not_found
    await note_restricted_access(
        info, op="admin.namespace.adopt", org=input.org, namespace=input.namespace, transport="http"
    )
    now = await adopt_namespace(input.org, input.namespace, input.new_admin, actor=actor)
    if now is None:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "NAMESPACE_HAS_ADMIN",
                "message": (
                    f"{input.namespace!r} already has an active admin; "
                    "ask them to add the new admin via grants.create"
                ),
            },
        )
    return {
        "adopted": True,
        "org": input.org,
        "namespace": input.namespace,
        "new_admin": input.new_admin,
        "granted_by": actor,
        "granted_at": now.isoformat(),
    }


__all__ = ["admin_router", "org_admin_router"]
