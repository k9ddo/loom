"""Process-local caches with a time-to-live and a size bound.

A request path keeps small per-process answers (a person's spellings, a namespace's
rules, a mirror's lag) for seconds to minutes so a burst of calls reads once. Each is
a `TtlCache`: an entry lives `ttl_s` after it is stored (a `put` may name its own
TTL, e.g. a shorter one for a failed read; a cache whose TTL is a setting takes a
callable that reads it at each `put`; `math.inf` never expires), and past `maxsize`
entries the least recently used one is dropped, so no cache grows without bound and
none empties itself when full. A cache of values whose size a repository chooses (a
file's text) also takes `weigh` and `maxweight`: past `maxweight` in total, the least
recently used entries are dropped too.

Each cache has a `name`, unique in the code. `process_cache_entries` (a setting, read
when the cache is built) may replace its `maxsize`, unless the cap is a setting of its
own, passed as a callable that reads it. `evicted` counts the entries the bound dropped
while a request could still have been served from them: unexpired, and put or read
within the entry's `fresh_s`. A bound the cache's owner keeps under the cap (a holder's
share of it) drops with `evict`, which counts the same. `loom.cache.evictions` reports
that count per name, so a rising one names the cache whose cap its working set outgrew.

A read that fills an entry on a miss may hand `put` the cache's `generation`, taken
before the read: a `pop`, `pop_where` or `clear` while the read ran may have dropped what
it saw, so the put keeps nothing. The count is the cache's, not the key's: a drop voids the
puts under way for every key, each of which then reads once more, so a cache passes it when
its drops are rare beside its reads.

Every cache registers itself; `clear_all()` empties them all, which is how the
unit suite starts each test from cold caches.
"""

from __future__ import annotations

import json
import logging
import math
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Any, overload

log = logging.getLogger(__name__)

_CACHES: list[TtlCache[Any, Any]] = []
# The `default` of a `get` on a cache that stores None as a value, to tell a miss apart.
MISS: Any = object()

# How long after its last use a dropped entry that never expires still counts as an
# eviction, unless its cache or its put names `fresh_s`.
# not a setting: it defines what loom.cache.evictions counts, alike on every deployment
RECENT_USE_S = 3600.0

# Every name a `TtlCache` in server/ is built with, so a `process_cache_entries` entry
# for a cache whose module is not imported yet is still known. The census in
# tests/unit/test_no_clear_on_full.py keeps it equal to the names in the code.
CACHE_NAMES = frozenset(
    {
        "auth.account_active",
        "auth.aliases",
        "auth.attempts_over",
        "auth.device_polls",
        "auth.ended",
        "auth.fleet_at",
        "auth.grants",
        "auth.inheriting_tokens",
        "auth.issuer_keys",
        "auth.member_values",
        "auth.oidc_discovery",
        "auth.org_connections",
        "auth.org_issuers",
        "auth.org_values",
        "auth.personal_namespace",
        "auth.sa_creators",
        "auth.suspended_refresh",
        "auth.tenancy_absent",
        "auth.tenancy_elsewhere",
        "auth.tenancy_not_held",
        "budget.failed_at",
        "budget.namespace",
        "code.agent_use",
        "code.as_of",
        "code.as_of_unread_logged",
        "code.barrels",
        "code.blame",
        "code.blame_wide",
        "code.blame_wide_locks",
        "code.brief_conventions",
        "code.calibration_failed",
        "code.changed_paths_not_known",
        "code.commit.changed_paths",
        "code.commit.diagram",
        "code.commit.read_bundle",
        "code.commit.read_count",
        "code.commit.rename_plan",
        "code.commits_since",
        "code.conventions",
        "code.contract_coverage",
        "code.corpus_df",
        "code.corpus_namespaces",
        "code.coverage",
        "code.coverage_control",
        "code.coverage_note",
        "code.covered",
        "code.ctor_coverage",
        "code.diagram_diff",
        "code.diagram_service",
        "code.empty_verdicts",
        "code.error_codes",
        "code.foreign_commits",
        "code.fork_failed",
        "code.fork_upstream",
        "code.go_listing",
        "code.go_module_index",
        "code.guard_stage",
        "code.header_texts",
        "code.held_rebuilds",
        "code.history_chunks",
        "code.index_definitions",
        "code.lag",
        "code.lag_between",
        "code.ledger_passes",
        "code.live_paths",
        "code.maintainers_synced",
        "code.manifest_views",
        "code.map",
        "code.mirror_default_branch",
        "code.mirror_heads",
        "code.mirror_pr_facts",
        "code.override_probe",
        "code.package_json",
        "code.paths_since",
        "code.pkg_exports",
        "code.pr_file_edges",
        "code.pr_file_facts",
        "code.pr_overlay",
        "code.pr_walk_failed",
        "code.py_layout",
        "code.recent_commits",
        "code.recent_dirs",
        "code.refresh_locks",
        "code.registered",
        "code.rename_candidates",
        "code.rename_file_facts",
        "code.rename_stars",
        "code.repo_groups",
        "code.repo_status",
        "code.route_sites",
        "code.session_timeline",
        "code.symbol_stage",
        "code.symbol_stats",
        "code.table_counts",
        "code.tsconfig",
        "code.unit_risk",
        "code.unsandboxed_logged",
        "code.why_horizon",
        "code.workspace",
        "egress.allowlist",
        "egress.fleet",
        "egress.recent",
        "egress.refusals",
        "embedding.vectors",
        "identity.autoregistered",
        "identity.entity_kind_namespaces",
        "identity.history_rules",
        "identity.link_suggestions",
        "identity.namespace_rows",
        "identity.ontology_cardinality",
        "identity.retention_stamps",
        "identity.taxonomy",
        "identity.traffic_class",
        "identity.user_corrections",
        "identity.visibility",
        "identity.vocabulary",
        "identity.vocabulary_failed",
        "identity.vocabulary_generations",
        "identity.vocabulary_manifest",
        "identity.vocabulary_present",
        "inbox_notice.done",
        "insights.agents_connected",
        "insights.incident_locks",
        "insights.incident_reads",
        "insights.mentor_profiles",
        "insights.mentor_reads",
        "insights.mentor_sessions",
        "knowledge.anchor_check_states",
        "knowledge.anchor_write_stamps",
        "knowledge.bm25_corpus",
        "knowledge.bm25_df",
        "knowledge.bm25_sessions",
        "knowledge.body_marks",
        "knowledge.catalog_tags",
        "knowledge.copy_stamps",
        "knowledge.copy_stamps_changed",
        "knowledge.coverage_sources",
        "knowledge.coverage_sources_over_bound",
        "knowledge.index_skips",
        "knowledge.owner_screen_policy",
        "knowledge.query_history_breakers",
        "knowledge.repo_docs",
        "knowledge.screen_fleet",
        "knowledge.slack_people",
        "knowledge.unread_rate_budgets",
        "knowledge.worker_screen_policy",
        "live.breakers",
        "live.fresh_sync_asked",
        "live.registration_heads",
        "live.registration_pins",
        "live.registration_rows",
        "live.results",
        "live.spec_reads",
        "llm.gateway_held",
        "llm.identity",
        "llm.posture_logged",
        "llm.posture_seen",
        "memory.admission_vectors",
        "memory.blacklist_hit_flushes",
        "memory.bm25_corpus",
        "memory.code_link_anchors",
        "memory.consumer_closers",
        "memory.coverage_sweep",
        "memory.decision_schema_fields",
        "memory.definition_names",
        "memory.facts_walks",
        "memory.instruction_refs_org",
        "memory.instruction_refs_present",
        "memory.key_axis_shares",
        "memory.keyed_update_fleet",
        "memory.list_counts",
        "memory.namespace_calibrations",
        "memory.namespace_health",
        "memory.own_namespace",
        "memory.pending_extraction",
        "memory.proposal_policies",
        "memory.query_entities",
        "memory.query_spellings",
        "memory.retrieval_defaults",
        "memory.review_counts",
        "memory.review_drops",
        "memory.scan_counts",
        "memory.scope_ended_runs",
        "memory.scope_merged",
        "memory.spelling_failures",
        "memory.summary_entities",
        "memory.user_contradicted",
        "memory.verb_synonyms",
        "memory.webhook_health",
        "observability.capture_consent",
        "slack.config_lost",
        "storage.frontend_assets",
        "storage.frontend_misses",
        "storage.retention_backfills",
        "storage.warm_volume_tables",
        "tasks.inbox_rows",
        "tracker.contract_reports",
        "tracker.dupcheck_fits",
        "tracker.dupcheck_recent",
        "tracker.error_names",
        "tracker.registered",
        "tracker.source_rows",
        "tracker.upstream_logged",
        "transport.budget_windows",
        "transport.mcp_agents",
        "transport.mcp_begin_failed",
        "transport.mcp_claimed_runs",
        "transport.mcp_instructed",
        "transport.mcp_runs",
        "transport.mcp_startup_recalls",
        "upstream.reported_limits",
    }
)
# The caches whose `maxsize` is a callable reading a setting of their own, so a
# `process_cache_entries` entry naming one is logged and ignored.
OWN_SETTING_CAPS = frozenset(
    {
        "auth.issuer_keys",
        "auth.oidc_discovery",
        "auth.org_connections",
        "auth.org_issuers",
        "code.corpus_df",
        "embedding.vectors",
        "knowledge.query_history_breakers",
        "live.results",
        "memory.admission_vectors",
        "memory.scan_counts",
    }
)


def parse_entries(raw: str) -> dict[str, int]:
    """`process_cache_entries` as {cache name: entries}. ValueError names the cache whose
    value is not a positive integer. A name this build lacks is kept: startup logs it."""
    if not raw.strip():
        return {}
    obj = json.loads(raw)
    if not isinstance(obj, dict):
        raise ValueError("not a JSON object")
    for name, value in obj.items():
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name!r}: not a positive integer")
    return obj


def _cap(name: str, default: int) -> int:
    from server.settings import settings

    return parse_entries(settings.process_cache_entries).get(name, default)


def warn_unknown_names() -> None:
    """Log, once at startup, each `process_cache_entries` name no cache of this build has.
    It is not refused: builds N-1 and N read one settings file."""
    from server.settings import settings

    named = set(parse_entries(settings.process_cache_entries))
    if unknown := sorted(named - CACHE_NAMES):
        log.warning("LOOM_PROCESS_CACHE_ENTRIES names no cache of this build, ignored: %s", unknown)
    if own := sorted(named & OWN_SETTING_CAPS):
        log.warning(
            "LOOM_PROCESS_CACHE_ENTRIES names a cache sized by its own setting, ignored: %s", own
        )


class _Entry[V]:
    __slots__ = ("expires", "fresh_s", "used_at", "value")

    def __init__(self, expires: float, fresh_s: float, used_at: float, value: V) -> None:
        self.expires = expires
        self.fresh_s = fresh_s
        self.used_at = used_at
        self.value = value


class TtlCache[K, V]:
    """A bounded LRU map whose entries expire `ttl_s` seconds after their `put`.

    `fresh_s`: how long after its last put or read a dropped entry counts as an
    eviction: the entry's TTL by default, or `RECENT_USE_S` for an entry that never expires.
    `maxsize` as a callable: the cap is a setting of its own, read at each `put`, and
    `process_cache_entries` does not apply.
    `is_voided`: set by a wrapper that voids entries in bulk without visiting them
    (`registry_snapshots.NamedEntries`). An entry it calls voided is treated as expired: a
    read misses and drops it, it leaves first from the least recently used end, and the
    bound does not count it."""

    def __init__(
        self,
        ttl_s: float | Callable[[], float],
        *,
        name: str,
        maxsize: int | Callable[[], int] = 1024,
        fresh_s: float | None = None,
        weigh: Callable[[V], int] | None = None,
        maxweight: int = 0,
    ) -> None:
        self.name = name
        self._ttl = ttl_s
        self._maxsize = maxsize if callable(maxsize) else _cap(name, maxsize)
        self.fresh_s = fresh_s
        self._items: OrderedDict[K, _Entry[V]] = OrderedDict()
        self._weigh = weigh
        self.maxweight = int(maxweight)
        self.weight = 0  # the sum of `weigh` over the entries held
        self.evicted = 0  # live entries the bound dropped
        self.longest_put_s = 0.0  # the longest finite TTL a `put` gave since the last clear
        self.generation = 0  # moved by each pop, pop_where and clear: see `put`
        self.is_voided: Callable[[K, V], bool] | None = None
        _CACHES.append(self)

    def _drop(self, key: K) -> _Entry[V]:
        entry = self._items.pop(key)
        if self._weigh is not None:
            self.weight -= self._weigh(entry.value)
        return entry

    def _gone(self, key: K, entry: _Entry[V], now: float) -> bool:
        """Whether the entry can no longer answer: expired, or voided by its wrapper."""
        return entry.expires <= now or (
            self.is_voided is not None and self.is_voided(key, entry.value)
        )

    def _evict(self, key: K, now: float) -> None:
        """Drop `key` for a bound, counted when a request could still have been served
        from it."""
        dropped = self._drop(key)
        if not self._gone(key, dropped, now) and dropped.used_at + dropped.fresh_s > now:
            self.evicted += 1

    @property
    def ttl_s(self) -> float:
        """The TTL a `put` gives its entry by default, read now."""
        return float(self._ttl() if callable(self._ttl) else self._ttl)

    @property
    def maxsize(self) -> int:
        """The entries held at most, read now."""
        return max(1, int(self._maxsize() if callable(self._maxsize) else self._maxsize))

    @overload
    def get(self, key: K) -> V | None: ...
    @overload
    def get[D](self, key: K, default: D) -> V | D: ...
    def get(self, key: K, default: Any = None) -> Any:
        """The live value under `key`, or `default` (absent or expired). A cache that
        stores None as a value passes `MISS` as `default` to tell a miss apart."""
        entry = self._items.get(key)
        if entry is None:
            return default
        now = time.monotonic()
        if self._gone(key, entry, now):
            self._drop(key)
            return default
        entry.used_at = now
        self._items.move_to_end(key)
        return entry.value

    def put(
        self,
        key: K,
        value: V,
        *,
        ttl_s: float | None = None,
        fresh_s: float | None = None,
        started: float | None = None,
        generation: int | None = None,
    ) -> None:
        """Store `value` for `ttl_s` seconds (the cache's TTL by default), counted from
        `started` when given: the `time.monotonic()` taken before the read the value comes
        from, so a slow read is not kept past its TTL, and one slower than it not at all.
        Nothing is stored when `generation`, the cache's `generation` taken before that read,
        is no longer current: a drop while the read ran may have invalidated what it saw.
        Expired or voided entries at the least recently used end leave first, then the bound
        drops from there."""
        if generation is not None and generation != self.generation:
            return
        now = time.monotonic()
        life = self.ttl_s if ttl_s is None else float(ttl_s)
        if life > self.longest_put_s and math.isfinite(life):
            self.longest_put_s = life
        if started is not None:
            life -= now - started
            if life <= 0:
                return
        fresh = fresh_s if fresh_s is not None else self.fresh_s
        if fresh is None:
            fresh = life if math.isfinite(life) else RECENT_USE_S
        if key in self._items:
            self._drop(key)
        self._items[key] = _Entry(now + life, fresh, now, value)
        if self._weigh is not None:
            self.weight += self._weigh(value)
        while self._items:
            head = next(iter(self._items))
            if not self._gone(head, self._items[head], now):
                break
            self._drop(head)
        cap = self.maxsize
        while len(self._items) > cap or (
            self.maxweight and self.weight > self.maxweight and len(self._items) > 1
        ):
            self._evict(next(iter(self._items)), now)

    @overload
    def pop(self, key: K) -> V | None: ...
    @overload
    def pop[D](self, key: K, default: D) -> V | D: ...
    def pop(self, key: K, default: Any = None) -> Any:
        """Drop `key`; its live value, or `default`."""
        # Moved for an absent key too: a read that missed it may be filling it now.
        self.generation += 1
        if key not in self._items:
            return default
        entry = self._drop(key)
        return default if self._gone(key, entry, time.monotonic()) else entry.value

    def evict(self, key: K) -> None:
        """Drop `key` for a bound the cache's owner keeps under the cap, counted in
        `evicted` as the cap's drops are."""
        if key in self._items:
            self._evict(key, time.monotonic())

    def pop_where(self, drop: Callable[[K, V], bool]) -> None:
        """Drop every entry for which `drop(key, value)` is true. O(size): the cap bounds it."""
        self.generation += 1
        for key in [k for k, e in self._items.items() if drop(k, e.value)]:
            self._drop(key)

    def keys_where(self, keep: Callable[[K], bool]) -> list[K]:
        """The live keys for which `keep(key)` is true, least recently used first: the
        order the bound drops them in. It reads nothing as used. O(size): the cap bounds it."""
        now = time.monotonic()
        return [k for k, e in self._items.items() if not self._gone(k, e, now) and keep(k)]

    def clear(self) -> None:
        self.generation += 1
        self._items.clear()
        self.weight = 0
        self.longest_put_s = 0.0  # no entry is left to outlive the cache's TTL

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, key: object) -> bool:
        return self.get(key, MISS) is not MISS  # type: ignore[arg-type]  # any key misses


def clear_all() -> None:
    """Empty every registered cache."""
    for cache in _CACHES:
        cache.clear()


def max_finite_ttl_s() -> float:
    """The longest TTL an entry of the caches built so far can have that expires: each
    cache's own (a callable TTL read now), or a longer one a `put` gave; 0.0 for none. An
    erasure receipt's bound on what a process cache still holds of the erased rows. A
    cache that never expires holds no memory content, serves an entry only once a store
    read confirms it, or holds a repository's facts, the dashboard's files or what a
    caller's own query text derives (`UNTIMED_CACHES` in tests/unit/test_ttl_cache.py)."""
    ttls = (max(cache.ttl_s, cache.longest_put_s) for cache in _CACHES)
    return max((t for t in ttls if math.isfinite(t)), default=0.0)


def evictions() -> list[tuple[str, int]]:
    """(name, evicted) of every cache built so far, for `loom.cache.evictions`."""
    totals: dict[str, int] = {}
    for cache in _CACHES:
        totals[cache.name] = totals.get(cache.name, 0) + cache.evicted
    return sorted(totals.items())


__all__ = [
    "CACHE_NAMES",
    "MISS",
    "OWN_SETTING_CAPS",
    "RECENT_USE_S",
    "TtlCache",
    "clear_all",
    "evictions",
    "max_finite_ttl_s",
    "parse_entries",
]
