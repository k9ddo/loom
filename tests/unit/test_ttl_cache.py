"""The process cache: an entry lives its TTL, a put may name a shorter one, the least
recently used entry goes past the bound, `evicted` counts only the live entries the
bound drops, a drop voids the put of a read begun before it, and `clear_all` empties every
cache."""

from __future__ import annotations

import math
import time
from typing import Any

import pytest

from server.core import ttl_cache
from server.core.ttl_cache import TtlCache, clear_all, evictions


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    now = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    return now


def test_an_entry_lives_its_ttl(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test")
    c.put("a", 1)
    clock[0] += 9.9
    assert c.get("a") == 1 and "a" in c
    clock[0] += 0.2
    assert c.get("a") is None and "a" not in c and len(c) == 0


def test_a_put_may_name_its_own_ttl(clock: list[float]) -> None:
    c: TtlCache[str, bool] = TtlCache(3600.0, name="test")
    c.put("failed", False, ttl_s=30.0)
    c.put("ok", True)
    clock[0] += 31
    assert c.get("failed") is None and c.get("ok") is True


def test_a_stored_none_is_told_apart_with_a_default(clock: list[float]) -> None:
    c: TtlCache[str, int | None] = TtlCache(10.0, name="test")
    c.put("k", None)
    assert c.get("k", ttl_cache.MISS) is None and c.get("absent", ttl_cache.MISS) is ttl_cache.MISS


def test_a_put_from_a_reads_start_keeps_the_time_left(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test")
    started = clock[0]
    clock[0] += 4
    c.put("a", 1, started=started)
    clock[0] += 5.9
    assert c.get("a") == 1
    clock[0] += 0.1
    assert c.get("a") is None
    started = clock[0]
    clock[0] += 10  # a read as slow as the TTL is not kept
    c.put("b", 2, started=started)
    assert "b" not in c and len(c) == 0


def test_the_least_recently_used_entry_goes_past_the_bound(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, maxsize=2, name="test")
    c.put("a", 1)
    c.put("b", 2)
    assert c.get("a") == 1  # a is now the most recent
    c.put("c", 3)
    assert (c.get("a"), c.get("b"), c.get("c")) == (1, None, 3)


def test_clear_all_empties_every_cache(clock: list[float]) -> None:
    one: TtlCache[str, int] = TtlCache(10.0, name="test")
    two: TtlCache[str, int] = TtlCache(10.0, name="test")
    one.put("a", 1)
    two.put("b", 2)
    clear_all()
    assert len(one) == len(two) == 0


def test_a_callable_ttl_is_read_at_each_put(clock: list[float]) -> None:
    """A cache whose TTL is a setting reads it per put: a change applies to the next entry."""
    ttl = [10.0]
    c: TtlCache[str, int] = TtlCache(lambda: ttl[0], name="test")
    c.put("a", 1)
    ttl[0] = 2.0
    c.put("b", 2)
    assert c.ttl_s == 2.0
    clock[0] += 3.0
    assert c.get("a") == 1 and c.get("b") is None


def test_a_cache_with_no_expiry_keeps_its_entry(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(math.inf, name="test", fresh_s=1.0)
    c.put("a", 1)
    clock[0] += 1e9
    assert c.get("a") == 1


@pytest.mark.parametrize("ttl", [math.inf, lambda: math.inf], ids=["literal", "setting"])
def test_no_expiry_counts_a_drop_within_recent_use(clock: list[float], ttl: Any) -> None:
    """An entry that never expires counts as evicted within RECENT_USE_S of its last use."""
    c: TtlCache[str, int] = TtlCache(ttl, name="test", maxsize=1)
    c.put("idle", 1)
    clock[0] += ttl_cache.RECENT_USE_S + 1
    assert "idle" in c
    clock[0] += ttl_cache.RECENT_USE_S + 1
    c.put("used", 1)  # drops "idle", unused for over RECENT_USE_S
    assert c.evicted == 0
    c.put("next", 1)  # drops "used" right after its put
    assert c.evicted == 1


def test_pop_returns_the_live_value_or_the_default(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test")
    c.put("a", 1)
    c.put("old", 2, ttl_s=1.0)
    clock[0] += 2
    assert c.pop("absent") is None and c.pop("absent", 0) == 0
    assert c.pop("old", 0) == 0  # expired
    assert c.pop("a", 0) == 1 and "a" not in c


def test_pop_where_drops_by_key_or_by_value(clock: list[float]) -> None:
    c: TtlCache[tuple[str, str], int] = TtlCache(10.0, name="test")
    for key, value in ((("o1", "a"), 1), (("o1", "b"), 2), (("o2", "a"), 3)):
        c.put(key, value)
    c.pop_where(lambda key, _: key[0] == "o2")
    c.pop_where(lambda _, value: value == 2)
    assert ("o1", "a") in c and ("o1", "b") not in c and ("o2", "a") not in c


def test_a_drop_voids_a_put_from_a_read_begun_before_it(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test", maxsize=1)
    for drop in (lambda: c.pop("a"), lambda: c.pop_where(lambda *_: False), c.clear):
        generation = c.generation
        drop()  # nothing held: the read that missed "a" is still under way
        c.put("a", 1, generation=generation)
        assert "a" not in c
    # An expiry, a replacing put and the bound's drop invalidate nothing.
    generation = c.generation
    c.put("b", 1, ttl_s=1.0)
    clock[0] += 2
    assert c.get("b") is None
    c.put("b", 2)
    c.put("b", 3)
    c.put("c", 4)
    c.evict("c")
    c.put("a", 1, generation=generation)
    assert c.get("a") == 1 and c.generation == generation


def test_keys_where_lists_live_keys_least_recently_used_first(clock: list[float]) -> None:
    """The keys the test keeps, in the order the bound would drop them: a read and a put
    again move a key to the recent end, and an expired key is not listed. The listing
    reads nothing as used: it drops and moves no key, so the listing after it answers the
    order the keys had, and a key it listed is as stale afterwards as it was."""
    c: TtlCache[tuple[str, str], int] = TtlCache(10.0, name="test", fresh_s=3.0)
    for key in (("o1", "a"), ("o2", "a"), ("o1", "b"), ("o1", "c")):
        c.put(key, 1)
    c.put(("o1", "old"), 1, ttl_s=1.0)
    clock[0] += 2
    assert c.get(("o1", "a")) == 1
    c.put(("o1", "b"), 2)

    def of_o1(key: tuple[str, str]) -> bool:
        return key[0] == "o1"

    # Listed first: had the listing moved these two, `o1`'s keys would end with `a` below.
    assert c.keys_where(lambda key: key[1] == "a") == [("o2", "a"), ("o1", "a")]
    assert c.keys_where(of_o1) == [("o1", "c"), ("o1", "a"), ("o1", "b")]
    assert c.keys_where(of_o1) == [("o1", "c"), ("o1", "a"), ("o1", "b")]
    assert c.keys_where(lambda _key: False) == [] and len(c) == 5
    clock[0] += 2
    c.evict(("o2", "a"))  # last used 4 s ago, at its put: the listings did not use it
    assert c.evicted == 0


def test_evicted_counts_each_live_entry_the_bound_drops(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test", maxsize=2)
    for key in "abcd":
        c.put(key, 1)
    assert c.evicted == 2
    c.pop("d")
    c.pop_where(lambda *_: True)
    c.put("x", 1, ttl_s=1.0)
    clock[0] += 2
    assert "x" not in c  # an expiry
    c.clear()
    assert c.evicted == 2


def test_evict_drops_a_key_and_counts_it_as_the_bound_does(clock: list[float]) -> None:
    """A drop for a bound the cache's owner keeps under the cap counts when the cap's
    would: for a live entry used within its freshness, not for an absent, stale or
    expired one."""
    c: TtlCache[str, str] = TtlCache(math.inf, name="test", fresh_s=1.0, weigh=len)
    c.put("live", "v")
    c.put("stale", "v")
    c.put("short", "v", ttl_s=1.5, fresh_s=60.0)
    c.evict("live")
    c.evict("absent")
    assert (c.evicted, len(c), c.weight) == (1, 2, 2) and "live" not in c
    clock[0] += 2
    c.evict("stale")  # unused for 2 s
    c.evict("short")  # expired
    assert (c.evicted, len(c), c.weight) == (1, 0, 0)


def test_expired_entries_leave_at_a_put_and_are_not_counted(clock: list[float]) -> None:
    """A cache whose keys over time exceed its cap holds and counts only live ones."""
    c: TtlCache[int, int] = TtlCache(10.0, name="test", maxsize=3)
    for key in range(3):
        c.put(key, key)
    clock[0] += 11
    for key in range(3, 6):
        c.put(key, key)
    assert c.evicted == 0 and len(c) == 3
    assert [k in c for k in range(6)] == [False] * 3 + [True] * 3


def test_an_entry_with_no_expiry_counts_only_within_its_freshness(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(math.inf, name="test", maxsize=1, fresh_s=1.0)
    c.put("stale", 1)
    clock[0] += 2
    c.put("fresh", 1)  # drops "stale", unused for 2 s
    assert c.evicted == 0
    c.put("next", 1)  # drops "fresh" inside its second
    assert c.evicted == 1


def test_a_read_renews_an_entrys_freshness(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(math.inf, name="test", maxsize=1, fresh_s=1.0)
    c.put("a", 1)
    clock[0] += 0.9
    assert c.get("a") == 1
    clock[0] += 0.9
    c.put("b", 1)  # "a" was read 0.9 s ago
    assert c.evicted == 1


def test_a_live_head_dropped_before_an_expired_entry_counts(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test", maxsize=2)
    c.put("live", 1)
    c.put("short", 1, ttl_s=1.0)
    clock[0] += 2
    c.put("new", 1)  # the head is live, so the bound drops it
    assert c.evicted == 1 and "new" in c and "live" not in c


def test_a_voided_entry_is_treated_as_expired(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test", maxsize=2)
    void: set[str] = set()
    c.is_voided = lambda key, _: key in void
    c.put("a", 1)
    c.put("b", 1)
    void.add("a")
    c.put("c", 1)  # the voided head leaves first, not counted
    assert c.evicted == 0 and len(c) == 2 and "b" in c and "c" in c
    void.add("b")
    assert c.keys_where(lambda _: True) == ["c"]
    assert c.get("b") is None and len(c) == 1  # the read dropped it
    void.add("c")
    assert c.pop("c") is None
    c.put("d", 1)
    void.add("d")
    c.evict("d")
    assert c.evicted == 0 and len(c) == 0


def test_the_bound_does_not_count_a_voided_entry_behind_a_live_head(
    clock: list[float],
) -> None:
    cap = [2]
    c: TtlCache[str, int] = TtlCache(10.0, name="test", maxsize=lambda: cap[0])
    void: set[str] = set()
    c.is_voided = lambda key, _: key in void
    c.put("live", 1)
    c.put("b", 1)
    void.add("b")
    cap[0] = 1
    c.put("new", 1)  # the head is live, so the bound drops it and then "b" behind it
    assert c.evicted == 1 and c.keys_where(lambda _: True) == ["new"]


def test_weight_drops_and_counts_the_least_recent_but_keeps_one_entry(
    clock: list[float],
) -> None:
    c: TtlCache[str, list[str]] = TtlCache(
        math.inf, name="test", maxsize=512, fresh_s=60.0, weigh=len, maxweight=400_000
    )
    for key in "abcd":
        c.put(key, ["p"] * 100_000)
    assert c.weight == 400_000 and c.evicted == 0
    c.put("e", ["p"] * 100_000)
    assert "a" not in c and c.evicted == 1 and c.weight == 400_000
    c.put("huge", ["p"] * 500_000)
    assert len(c) == 1 and "huge" in c


def test_evictions_lists_every_cache_by_name(clock: list[float]) -> None:
    c: TtlCache[str, int] = TtlCache(10.0, name="test.evictions", maxsize=1)
    c.put("a", 1)
    c.put("b", 1)
    assert ("test.evictions", 1) in evictions()


def test_process_cache_entries_sets_a_caps_size_when_the_cache_is_built(monkeypatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "process_cache_entries", '{"test.sized": 7}')
    assert TtlCache(10.0, name="test.sized", maxsize=2).maxsize == 7
    assert TtlCache(10.0, name="test.other", maxsize=2).maxsize == 2


@pytest.mark.parametrize("value", ["0", "-1", "1.5", '"10"', "true"])
def test_a_cap_that_is_not_a_positive_integer_stops_startup(value: str) -> None:
    from pydantic import ValidationError

    from server.settings import Settings

    with pytest.raises(ValidationError, match="not a positive integer"):
        Settings(process_cache_entries=f'{{"auth.grants": {value}}}')


def test_a_name_no_cache_has_is_logged_and_ignored(monkeypatch, caplog) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "process_cache_entries", '{"auth.grants": 5, "no.such": 9}')
    with caplog.at_level("WARNING", logger=ttl_cache.log.name):
        ttl_cache.warn_unknown_names()
    assert [r.getMessage() for r in caplog.records] == [
        "LOOM_PROCESS_CACHE_ENTRIES names no cache of this build, ignored: ['no.such']"
    ]


def test_a_cache_sized_by_its_own_setting_reads_it_at_each_put(monkeypatch, clock) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "process_cache_entries", '{"test.own": 7}')
    size = [2]
    c: TtlCache[str, int] = TtlCache(10.0, name="test.own", maxsize=lambda: size[0])
    for key in "abc":
        c.put(key, 1)
    assert c.maxsize == 2 and len(c) == 2
    size[0] = 1
    c.put("d", 1)
    assert len(c) == 1 and "d" in c


def test_a_name_of_a_cache_sized_by_its_own_setting_is_logged_and_ignored(
    monkeypatch, caplog
) -> None:
    from server.settings import settings

    monkeypatch.setattr(
        settings, "process_cache_entries", '{"auth.grants": 5, "embedding.vectors": 9}'
    )
    with caplog.at_level("WARNING", logger=ttl_cache.log.name):
        ttl_cache.warn_unknown_names()
    assert [r.getMessage() for r in caplog.records] == [
        "LOOM_PROCESS_CACHE_ENTRIES names a cache sized by its own setting, ignored: "
        "['embedding.vectors']"
    ]


def test_no_entry_that_expires_outlives_the_entry_life_bound(clock: list[float]) -> None:
    """An erasure receipt's bound on the server caches, alike in every process: a cache's
    TTL or a put's past it keeps the entry that long only; one that never expires stays."""
    bound = ttl_cache.ENTRY_LIFE_MAX_S
    cache: TtlCache[str, int] = TtlCache(lambda: 2 * bound, name="test")
    cache.put("long", 1)
    cache.put("longer", 1, ttl_s=3 * bound)
    cache.put("forever", 1, ttl_s=math.inf)
    cache.put("short", 1, ttl_s=5.0)
    clock[0] += bound - 1
    assert cache.get("long") == cache.get("longer") == 1 and cache.get("short") is None
    clock[0] += 2
    assert cache.get("long") is cache.get("longer") is None
    assert cache.get("forever") == 1


def test_the_entry_life_bound_is_the_longest_ttl_of_a_cache_in_server() -> None:
    """So the bound shortens no cache's entries at the settings' defaults, and a cache
    that keeps them longer raises it, which every erasure receipt then shows."""
    import importlib
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    for path in sorted((root / "server").rglob("*.py")):
        if "TtlCache(" in path.read_text():
            module = path.relative_to(root).with_suffix("")
            importlib.import_module(".".join(module.parts).removesuffix(".__init__"))
    # Only the server's caches: the registry also keeps every cache a test built.
    finite = [
        c.ttl_s
        for c in ttl_cache._CACHES
        if c.name in ttl_cache.CACHE_NAMES and math.isfinite(c.ttl_s)
    ]
    assert max(finite) == ttl_cache.ENTRY_LIFE_MAX_S


# Every cache in server/ that never expires, and why an erasure receipt's process-cache
# bound (`ENTRY_LIFE_MAX_S`) need not wait for it: it holds no memory content (`none:`),
# serves an entry only once a store read confirms it (`checked:`), holds a repository's
# text or facts keyed by commit, path or mirror (`repository:`), or the dashboard's
# files (`assets:`); or the entry derives from a caller's query text and is served only
# for the same text again (`query:`).
UNTIMED_CACHES: dict[str, str] = {
    "auth.attempts_over": "none: a time per attempt kind and key digest",
    "auth.personal_namespace": "none: the (org, subject) pairs resolved",
    "auth.tenancy_elsewhere": "none: the cell an org is placed in",
    "code.blame_wide": "repository: a commit graph per mirror and base",
    "code.blame_wide_locks": "none: a lock per mirror and base",
    "code.commits_since": "repository: a count between two commits",
    "code.covered": "repository: whether a commit is an ancestor",
    "code.foreign_commits": "repository: a fetch backoff per missing commit",
    "code.header_texts": "repository: a header's text, forgotten at a write to its path",
    "code.lag_between": "repository: a count between two commits",
    "code.maintainers_synced": "none: the branches whose maintainer sync ran",
    "code.mirror_heads": "repository: the heads a mirror holds",
    "code.mirror_pr_facts": "repository: a merge's facts from a mirror's log",
    "code.paths_since": "repository: the paths changed between two commits",
    "code.refresh_locks": "none: a lock per namespace",
    "code.registered": "none: the branches registered",
    "code.repo_status": "repository: an index status, refreshed while served",
    "code.unsandboxed_logged": "none: a skip logged once",
    "identity.autoregistered": "none: the namespaces registered",
    "identity.vocabulary_generations": "none: a generation count per namespace",
    "insights.incident_locks": "none: a lock per incident read",
    "knowledge.query_history_breakers": "none: a circuit per source",
    "live.breakers": "none: a circuit per source",
    "llm.identity": "none: a trust's claims and a namespace's owner, read again past a minute",
    "memory.admission_vectors": "checked: a vector read for the key and version a write's check read",
    "memory.code_link_anchors": "repository: the commits that removed a definition",
    "memory.definition_names": "checked: each read compares its marks with the store's",
    "memory.key_axis_shares": "none: a share and a probe's error",
    "memory.list_counts": "none: counts keyed by the namespace version they were read at",
    "memory.query_entities": "query: the entities of a query text, keyed by its digest",
    "memory.scan_counts": "none: a vector row count per namespace",
    "memory.verb_synonyms": "query: a query verb's synonyms",
    "memory.webhook_health": "none: a webhook's failure count and cooldown",
    "slack.config_lost": "none: a source whose lost config was logged",
    "storage.frontend_assets": "assets: the dashboard's content-addressed files",
    "tracker.registered": "none: the tracker namespaces registered",
    "tracker.upstream_logged": "none: a namespace logged once",
    "transport.budget_windows": "none: a suppressed-row count per key",
    "transport.mcp_agents": "none: a session's agent name",
    "transport.mcp_begin_failed": "none: when a run's first begin failed",
    "transport.mcp_runs": "none: a session's run ids",
}
_UNTIMED_TAGS = ("none: ", "checked: ", "repository: ", "assets: ", "query: ")


def _untimed_cache_names() -> set[str]:
    """The `name=` of each `TtlCache(` call in server/ whose TTL spells `inf`."""
    import ast
    from pathlib import Path

    found = set()
    for path in sorted((Path(__file__).resolve().parents[2] / "server").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(), str(path))):
            if not (isinstance(node, ast.Call) and getattr(node.func, "id", "") == "TtlCache"):
                continue
            kw = {k.arg: k.value for k in node.keywords}
            ttl = node.args[0] if node.args else kw.get("ttl_s")
            if ttl is not None and "inf" in ast.unparse(ttl):
                name = kw.get("name")
                found.add(name.value if isinstance(name, ast.Constant) else ast.unparse(node))
    return found


def test_every_cache_that_never_expires_says_why_an_erasure_need_not_wait_for_it() -> None:
    found = _untimed_cache_names()
    assert sorted(found - set(UNTIMED_CACHES)) == [], "classify each in UNTIMED_CACHES"
    assert sorted(set(UNTIMED_CACHES) - found) == [], "no such untimed cache"
    assert [n for n, why in UNTIMED_CACHES.items() if not why.startswith(_UNTIMED_TAGS)] == []
