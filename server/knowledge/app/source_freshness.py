"""How fresh the sources are, by kind, for the gauges an alert reads
(`loom.knowledge.source.success_age_seconds`, `loom.knowledge.source.behind`).

The sync pass publishes it from the sync states it already read and decoded: each active
source's last successful turn (`sync_health.last_success`) and its freshness bound, the
one bound coverage and the catalogue card read (`sync_health.health_rows`). A source that
never succeeded counts from its registration. A source its admin paused, and one with no
bound (a status this build does not know), are left out, so a paused source raises
nothing. No budget pause is read: a source a budget pause keeps past its bound is behind.
The gauges compute ages at scrape, so a pass that stops publishing still lets them grow.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.knowledge.app import sync_health
from server.knowledge.domain.sources import KnowledgeSource, source_key, wire_kind
from server.knowledge.domain.sync_health import last_success
from server.observability import metrics_gauges


def publish(
    sources: Sequence[KnowledgeSource], details: Mapping[str, dict[str, Any]], now: datetime
) -> None:
    """Publish the freshness of `sources` from their sync-state details `details` (by
    `source_key`, as the pass decoded them): per kind, the oldest last success and each
    counted source's deadline, its last success plus its bound. No read of its own."""
    # A source no turn has written yet reads as never run, so its health has its
    # schedule's bound and no last turn, and it counts from its registration.
    keyed = {
        src.source_id: details.get(source_key(src.org, src.namespace, src.name)) or {"status": ""}
        for src in sources
    }
    health = sync_health.health_of_details(sources, keyed, {}, now)
    oldest: dict[str, float] = {}
    deadlines: dict[str, list[float]] = defaultdict(list)
    for src in sources:
        h = health[src.source_id]
        if h.state == "paused" or h.lag_bound_s is None:
            continue
        if (last := last_success(src, keyed[src.source_id], h)) is None:
            continue
        at, kind = last.timestamp(), wire_kind(src)
        oldest[kind] = min(oldest.get(kind, at), at)
        deadlines[kind].append(at + h.lag_bound_s)
    metrics_gauges.set_source_freshness(
        oldest, {kind: tuple(sorted(found)) for kind, found in deadlines.items()}
    )
