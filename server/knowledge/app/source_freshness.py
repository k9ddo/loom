"""How fresh the sources are, by kind, for the gauges an alert reads
(`loom.knowledge.source.success_age_seconds`, `loom.knowledge.source.behind`).

The sync pass publishes it from the sync states it already read: each active source's
last successful turn (`sync_health.last_success`) and its freshness bound, the one bound
coverage and the catalogue card read (`sync_health.health_rows`). A source that never
succeeded counts from its registration. A source its admin paused, and one with no bound
(a status this build does not know), are left out, so a paused source raises nothing. No
budget pause is read: a source a budget pause keeps past its bound is behind. The gauges
compute ages at scrape, so a pass that stops publishing still lets them grow.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime
from types import MappingProxyType

from server.knowledge.app import sync_health
from server.knowledge.domain.sources import KnowledgeSource, json_object, source_key, wire_kind
from server.knowledge.domain.sync_health import last_success
from server.observability import metrics_gauges

# The state of a source no turn has written yet: a never-run status, so its health has
# its schedule's bound and no last turn, and it counts from its registration.
_NEVER_SYNCED: Mapping[str, str] = MappingProxyType({"detail": '{"status": ""}'})


def publish(
    sources: Sequence[KnowledgeSource], states: Mapping[str, Mapping[str, str]], now: datetime
) -> None:
    """Publish the freshness of `sources` from their sync states `states` (by
    `source_key`, as the pass read them): per kind, the oldest last success and each
    counted source's deadline, its last success plus its bound. No read of its own."""
    by_org: dict[str, list[KnowledgeSource]] = defaultdict(list)
    for src in sources:
        by_org[src.org].append(src)
    oldest: dict[str, float] = {}
    deadlines: dict[str, list[float]] = defaultdict(list)
    for org, group in by_org.items():
        rows = {
            (s.namespace, s.name): states.get(source_key(org, s.namespace, s.name)) or _NEVER_SYNCED
            for s in group
        }
        health = sync_health.health_rows(group, rows, {}, now)
        for src in group:
            h = health[src.source_id]
            if h.state == "paused" or h.lag_bound_s is None:
                continue
            detail = json_object(rows[(src.namespace, src.name)].get("detail", ""))
            if (last := last_success(src, detail, h)) is None:
                continue
            at, kind = last.timestamp(), wire_kind(src)
            oldest[kind] = min(oldest.get(kind, at), at)
            deadlines[kind].append(at + h.lag_bound_s)
    metrics_gauges.set_source_freshness(
        oldest, {kind: tuple(sorted(found)) for kind, found in deadlines.items()}
    )
