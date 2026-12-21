"""How current a source's copy is: one rule for a read's coverage, the catalogue card and
the surfaces that read the upstream budget too (`sync_health.health_rows`). Pure: no I/O.

A source reads `paused` while its administrator paused it or, where the caller read the
budget, while its upstream budget's pause runs; `unknown` when it has no sync state; and
`not_syncing` when its last turn failed or it needs a person. A source a worker syncs is
otherwise judged as its copies are (`source_worker_schedule.source_freshness`): `current`
after a verified turn within `SILENT_SECONDS`, `not_syncing` past it. One Loom syncs
itself reads `behind` or `current` by how long ago it last synced against its bound, the
sync interval times `knowledge_source_age_objective_factor`
(`source_contract.content_bound_s`). A source with no stamp is never `current`: a
worker's source then reads `unknown`, and one Loom syncs reads `behind` while its first
import runs. A status this build does not know reads `unknown`, with no bound.

A source's freshness is dated by its last successful turn (`last_success`), never by its
last turn alone: every turn stamps `last_synced_at`, a failed one too. A source whose
upstream answered that its API is turned off turns again only once an admin acted after
that answer (`disabled_released`).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Final, Literal, get_args

from server.core.datetimes import as_aware_utc
from server.core.read_envelope import SourceState
from server.knowledge.domain import source_worker_schedule as turns
from server.knowledge.domain.mcp_worker_source import WorkerFailure
from server.knowledge.domain.source_contract import content_bound_s
from server.knowledge.domain.sources import (
    PASSED_STATUSES,
    UPSTREAM_DISABLED,
    KnowledgeSource,
    is_assigned,
    sync_of_state,
)

# How a source is synced: by Loom's own turns, or by a worker that verifies its copies.
Schedule = Literal["pull", "worker"]

# The statuses a turn leaves when the source stopped syncing: a failure, one only a
# person ends (a refused credential, a revoked grant, a governance block), a worker
# source's read that its worker refused (`WorkerFailure`), a credential that no longer
# opens, or a worker source's owner whose account lapsed. The sync turns pass some
# statuses as text (`TurnResult.fail`); a unit test finds each one in one of the sets.
FAILING: Final = frozenset(
    {
        turns.FAILED,
        *turns.NEEDS_PERSON,
        *get_args(WorkerFailure),
        "credential_invalid",
        "owner_unavailable",
    }
)
# Every status read by age: the failing ones, a turn that did not fail
# (`PASSED_STATUSES`: none yet, ok, a recording its provider removed, a budget store that
# did not answer, a dependency outage that held the turn), one that ended without an
# error or is still importing, and one that waits out a rate limit. A slice that adds a
# turn status adds it here or to FAILING.
KNOWN: Final = FAILING | frozenset({*PASSED_STATUSES, *turns.HEALTHY, "rate_limited"})
# What a worker's source reads, by `turns.source_freshness`.
_WORKER_STATES: Final[dict[str, SourceState]] = {
    "unchanged": "current",
    "not_syncing": "not_syncing",
    "unknown": "unknown",
}


@dataclass(frozen=True, slots=True)
class SourceHealth:
    state: SourceState
    last_synced_at: datetime | None
    # Seconds the source may go without a sync before it stops reading `current`.
    lag_bound_s: int | None
    # When the upstream budget's pause ends, while that pause is why it reads `paused`.
    paused_until: datetime | None = None


def source_health(
    detail: dict[str, Any] | None,
    *,
    schedule: Schedule,
    interval_s: int,
    age_factor: float,
    admin_paused: bool,
    budget_paused_until: datetime | None,
    now: datetime,
) -> SourceHealth:
    """A source's health at `now` from its stored sync state `detail` (None when it has
    none or it could not be read). The first rule that matches decides: an administrator's
    pause; an upstream budget pause that ends after `now` (`budget_paused_until`), which
    reads `paused` with its end and the source's bound; a missing state; a worker's source
    by its last verified turn (bound `SILENT_SECONDS`, past which it reads `not_syncing`); a
    failing status; a status this build does not know; then the time since the last sync
    against `content_bound_s(interval_s, age_factor)`, past which it reads `behind`."""
    if admin_paused:
        return SourceHealth("paused", None, None)
    worker = schedule == "worker"
    bound = turns.SILENT_SECONDS if worker else content_bound_s(interval_s, age_factor)
    health = _synced(detail, worker=worker, bound=bound, now=now)
    if budget_paused_until is None or budget_paused_until <= now:
        return health
    return replace(health, state="paused", lag_bound_s=bound, paused_until=budget_paused_until)


def _synced(
    detail: dict[str, Any] | None, *, worker: bool, bound: int, now: datetime
) -> SourceHealth:
    """The health `detail` gives a source nobody paused."""
    if detail is None:
        return SourceHealth("unknown", None, None)
    if worker:
        freshness = turns.source_freshness(detail, worker_copy_digest=None, now=now)
        verified = turns.parsed_time(turns.turn_state(detail).verified_at)
        return SourceHealth(_WORKER_STATES[freshness], verified, bound)
    shown = sync_of_state(detail)
    at = turns.parsed_time(shown.get("last_synced_at"))
    status = shown.get("status", "")
    if status in FAILING:
        return SourceHealth("not_syncing", at, bound)
    if status not in KNOWN:
        return SourceHealth("unknown", at, None)
    if at is None or (now - at).total_seconds() > bound:
        return SourceHealth("behind", at, bound)
    return SourceHealth("current", at, bound)


def last_success(
    src: KnowledgeSource, detail: dict[str, Any], health: SourceHealth
) -> datetime | None:
    """When `src` last synced successfully, from its sync state `detail` and its health:
    the earlier of `health.last_synced_at` and its last ok turn. A worker's source dates
    that turn by its last verified one; one Loom syncs by its last turn when that ended
    ok, else by the stored `last_ok_at`. A source that never succeeded counts from its
    registration. None only when no time is known."""
    created = as_aware_utc(src.created_at)
    if is_assigned(src):
        ok = turns.parsed_time(turns.turn_state(detail).verified_at)
    else:
        stamped = detail.get("last_synced_at") if detail.get("status") == turns.OK else None
        ok = turns.parsed_time(stamped) or turns.parsed_time(detail.get("last_ok_at"))
    known = [t for t in (health.last_synced_at, ok or created) if t is not None]
    return min(known, default=None)


def disabled_released(detail: Mapping[str, Any], src_updated_at: datetime | None) -> bool:
    """Whether a source may turn again: True unless its status is `upstream_disabled` and
    no admin updated it (`src_updated_at`) or asked for a sync (`requested_at`) after the
    disabled answer was recorded. A passing check or probe leaves the status
    (`sources.clear_disabled`), so a record of a probe alone releases nothing. An
    unreadable `disabled.at` releases: a corrupt field never stops a source for good."""
    if detail.get("status") != UPSTREAM_DISABLED:
        return True
    off = detail.get("disabled")
    at = turns.parsed_time(off.get("at")) if isinstance(off, dict) else None
    if at is None:
        return True
    acted = (as_aware_utc(src_updated_at), turns.parsed_time(detail.get("requested_at")))
    return any(t is not None and t > at for t in acted)
