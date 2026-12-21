"""What a call to a host the outbound host allowlist does not list leaves behind: the
`loom.egress.refused` metric (each call), a log line and a ledger row (each host,
component and mode at most once a minute per process), and the Health read of those rows
across replicas (`refusals_for_health`). `server/wiring.py` registers `observe` as the
refusal observer of `server.core.hosts`, which cannot import this package.

A ledger row belongs to the deployment, not to a tenant: org and namespace '', agent
'-', kind 'egress', operation 'egress.refused', and args holding the host, the component
and the mode. It holds no content, and no per-org read reaches it. A call made under
private work or while a mirror-marked request's HTTP owner is bound leaves no tick, line
or row (`observe`).
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from server.auth import machines
from server.core import hosts
from server.core.ch import get_client, query_tag
from server.core.datetimes import utc_now
from server.core.diagnostics import public_diagnostics
from server.core.ttl_cache import TtlCache
from server.observability import metrics
from server.observability.events import AgentEvent, get_emitter
from server.settings import settings

log = logging.getLogger(__name__)

# One ledger row and log line per host, component and mode.
_RECORD_EVERY_S = 60.0  # not a setting: Health counts rows, so every process writes alike
# The keys remembered for that, the least recent dropped first.
_RECENT_MAX = 1000  # not a setting: a past key only writes its row again
_HOST_LABELS = 50  # metric hosts labelled by name; every later one is `other`
# How often a process reads the last hour's rows for Health.
_HEALTH_TTL_S = 60.0  # not a setting: one small read of the deployment's own key range

_lock = threading.Lock()  # observers run on the event loop and in sender threads
# (host, component, mode) recorded within the last minute
_recent: TtlCache[tuple[str, str, str], bool] = TtlCache(
    _RECORD_EVERY_S, name="egress.recent", maxsize=_RECENT_MAX
)
_labelled: set[str] = set()


@dataclass(frozen=True)
class EgressRefusal:
    """Calls to one unlisted host from one component in one mode in the last hour."""

    host: str
    component: str
    mode: str
    last_ts: datetime


def observe(host: str, component: str, mode: str) -> None:
    """The refusal observer: counts the call and, once a minute per host, component and
    mode in this process, logs it and writes its ledger row; none of it under private work
    or while a mirror-marked request's HTTP owner is bound (`public_diagnostics`)."""
    # A slot or host label taken here would cost the next public call its own.
    if not public_diagnostics():
        return
    key = (host, component, mode)
    with _lock:
        if host not in _labelled and len(_labelled) < _HOST_LABELS:
            _labelled.add(host)
        label = host if host in _labelled else "other"
        due = key not in _recent
        if due:
            _recent.put(key, True)
    metrics.record_egress_refused(label, mode=mode, component=component)
    if not due:
        return
    enforced = mode == "enforce"
    log.warning(
        "egress: %s a call to unlisted host %s (%s)",
        "refused" if enforced else "reported",
        host,
        component,
    )
    get_emitter().emit_threadsafe(
        AgentEvent(
            ts=utc_now(),
            org="",
            namespace="",
            agent="-",
            user_id="-",
            session_id="-",
            operation="egress.refused",
            request_id="",
            latency_ms=0,
            success=not enforced,
            error_code="EGRESS_REFUSED" if enforced else "",
            kind="egress",
            args={"host": host[:253], "component": component, "mode": mode},
        )
    )


# The newest (host, component, mode) rows the Health read keeps: the problem counts their
# hosts, as "at least" once the read is full, and names the newest five.
REFUSALS_READ = 20  # not a setting: what one Health line can say
# One primary-key range: the deployment's own prefix of loom.agent_events.
_REFUSALS_SQL = """
SELECT args['host'] AS host, args['component'] AS component, args['mode'] AS mode,
       max(ts) AS last_ts
FROM loom.agent_events
WHERE org = '' AND namespace = '' AND agent = '-' AND kind = 'egress'
  AND ts >= now64(3) - INTERVAL 1 HOUR
GROUP BY host, component, mode
ORDER BY last_ts DESC
LIMIT {limit:UInt32}
"""

# The last read, for a minute.
_health: TtlCache[str, tuple[EgressRefusal, ...]] = TtlCache(
    _HEALTH_TTL_S, name="egress.refusals", maxsize=1
)
# Whether every live process runs a gate migration (`hosts.egress_gate_migration`), read at
# most once a minute for each.
_fleet: TtlCache[int, bool] = TtlCache(_HEALTH_TTL_S, name="egress.fleet", maxsize=2)


@dataclass
class _Newest:
    """The newest of each read, for the metrics gauge, which cannot await one."""

    refusals: tuple[EgressRefusal, ...] = ()
    # The gate migration `egress_state` last answered for under enforce, and whether every
    # live process ran it; None before the first.
    fleet: tuple[int, bool] | None = None


_newest = _Newest()


async def refusals_for_health() -> tuple[EgressRefusal, ...]:
    """The last hour's unlisted hosts across every replica, newest first and at most
    `REFUSALS_READ` rows, read at most once a minute; () when the read fails, which is not
    kept."""
    rows = _health.get("fresh")
    if rows is not None:
        return rows
    started = time.monotonic()
    try:
        with query_tag("egress.health"):
            found = await get_client().query_all(_REFUSALS_SQL, {"limit": REFUSALS_READ})
    except Exception as e:  # noqa: BLE001 — Health never fails on one of its reads
        log.debug("egress: the refusals read failed: %s", type(e).__name__)
        return ()
    rows = tuple(EgressRefusal(r["host"], r["component"], r["mode"], r["last_ts"]) for r in found)
    _health.put("fresh", rows, started=started)
    _newest.refusals = rows
    return rows


def last_refusals() -> tuple[EgressRefusal, ...]:
    """The newest `refusals_for_health` read, without reading."""
    return _newest.refusals


EgressState = Literal["off", "report", "pending", "enforced"]


async def egress_state() -> EgressState:
    """How outbound hosts are checked: `off` or `report` as `outbound_hosts_mode` says;
    under `enforce`, `pending` while a live process runs a release before the gate
    migration (`hosts.egress_gate_migration`; `machines.fleet_at` reads an unreadable fleet
    as not there), else `enforced`."""
    mode = settings.outbound_hosts_mode
    if mode != "enforce":
        return mode
    migration = hosts.egress_gate_migration()
    at = _fleet.get(migration)
    if at is None:
        started = time.monotonic()
        at = await machines.fleet_at(get_client(), migration)
        _fleet.put(migration, at, started=started)
    _newest.fleet = (migration, at)
    return "enforced" if at else "pending"


def last_pending() -> bool:
    """Whether `egress_state` last answered `pending` for the gate migration in force,
    without reading: the newest read is kept for its own migration and is not carried
    over to the other."""
    return settings.outbound_hosts_mode == "enforce" and _newest.fleet == (
        hosts.egress_gate_migration(),
        False,
    )
