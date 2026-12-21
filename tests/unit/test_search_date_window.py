"""`memory.search` and `search.query` with `since` and `until`, through the real handler:
the vector leg, the row-date read and the page store are faked. A search serves only rows
dated inside the window, a row's date being its `valid_at` (a meeting decision's said
time), else its write time; a hit that names no stored row is not served while a window is
set, and a failed date read drops every row."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.errors import DateRangeEmptyError, PastTimeUnsupportedError, ValidationError
from server.memory.api.models_search import (
    MemorySearchInput,
    MemorySearchTraceInput,
    _MemorySearchHit,
)
from server.memory.app.search import date_window, handler, term_leg
from server.memory.app.search.trace import handle_memory_search_trace
from server.memory.domain.search_sql import _build_where
from server.memory.domain.search_types import SearchHit, SearchQuery
from server.memory.store.rows import IdentityKey
from server.observability import degradations
from tests.unit._memory_search_pkg import patch_handler_name
from tests.unit.memory_search_fakes import _FakeCH, install_search_fakes

ROOT = Path(__file__).resolve().parents[2]
HOME = "ns"
TODAY = datetime(2026, 11, 12, 10, 0)
# The meeting was held last week; its decision was mined today.
SAID = datetime(2026, 11, 4, 14, 12)
LAST_MONDAY = datetime(2026, 11, 2, tzinfo=UTC)
YESTERDAY = datetime(2026, 11, 11, tzinfo=UTC)


def _id(key: str, ns: str = HOME) -> IdentityKey:
    return ("o", ns, "a", "-", "-", key)


class _PageStore(_FakeCH):
    """The page blob a search parks, read back by its later pages."""

    def __init__(self) -> None:
        self.blob: str | None = None

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        if table == "loom.context_blobs":
            self.blob = rows[0]["content"]

    async def query_one(self, sql: str, params: dict | None = None) -> Any:
        if "loom.context_blobs" in sql and self.blob is not None:
            return {"content": self.blob}
        return None


class _World:
    """A namespace's rows, each head's (valid_at, created_at), and the date reads made."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import server.core.ch as ch_mod

        self.env = install_search_fakes(monkeypatch)
        self.pages = _PageStore()
        patch_handler_name(monkeypatch, "get_client", lambda: self.pages)
        monkeypatch.setattr(ch_mod, "get_client", lambda: self.pages)
        self.dates: dict[IdentityKey, tuple[datetime | None, datetime]] = {}
        self.heads: dict[IdentityKey, dict[str, Any]] = {}
        self.reads: list[list[IdentityKey]] = []
        self.fail = False

        async def _heads(keys: Any) -> dict[IdentityKey, dict[str, Any]]:
            return {k: self.heads[k] for k in keys if k in self.heads}

        patch_handler_name(monkeypatch, "guidance_heads", _heads)

        async def _dates(keys: Any) -> dict[IdentityKey, tuple[datetime | None, datetime]]:
            self.reads.append(list(keys))
            if self.fail:
                raise RuntimeError("the authority did not answer")
            return {k: self.dates[k] for k in keys if k in self.dates}

        monkeypatch.setattr(date_window, "row_dates", _dates)

    def row(
        self,
        key: str,
        sim: float,
        *,
        valid_at: datetime | None,
        created_at: datetime = TODAY,
        tags: tuple[str, ...] = (),
    ) -> None:
        sha = hashlib.sha256(key.encode()).hexdigest()
        self.env.hits_by_ns.setdefault(HOME, []).append(
            SearchHit(
                memory_key=key,
                memory_type="semantic",
                content_excerpt=f"we decided {key}",
                distance=1.0 - sim,
                rank_score=sim,
                version=1,
                identity=("a", "-", "-"),
                content_sha256=sha,
                tags=list(tags),
            )
        )
        # The head the search's guidance reads, which serves the hit.
        self.heads[_id(key)] = {
            "version": 1,
            "status": "active",
            "actor": "human:ada@example.com",
            "sensitivity": "",
            "content_sha256": sha,
            "tombstoned_at": None,
            "redacted_at": None,
            "expires_at": None,
            "valid_to": None,
        }
        self.dates[_id(key)] = (valid_at, created_at)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(monkeypatch)


async def _search(**more: Any) -> Any:
    base: dict[str, Any] = {
        "org": "o",
        "namespace": HOME,
        "agent": "a",
        "query": "what did we decide about the beta",
        "top_k": 5,
        "auto_touch": False,
    }
    degradations.begin()
    return await handler.handle_memory_search(MemorySearchInput(**{**base, **more}))


def _keys(out: Any) -> list[str]:
    return [h.memory_key for h in out.results]


async def test_a_decision_is_dated_by_when_it_was_said_not_when_it_was_mined(
    world: _World,
) -> None:
    world.row("beta-friday", 0.9, valid_at=SAID)
    assert _keys(await _search(since=LAST_MONDAY)) == ["beta-friday"]
    out = await _search(until=YESTERDAY)
    assert _keys(out) == ["beta-friday"]
    # Said a month ago, mined today: before the window.
    world.dates[_id("beta-friday")] = (SAID - timedelta(days=30), TODAY)
    out = await _search(since=LAST_MONDAY)
    assert _keys(out) == [] and out.retrieval_work["date_window_dropped"] == 1
    # The stamp is private: no hit carries it on the wire.
    assert "_in_window" not in str((await _search()).results[0].model_dump())


async def test_a_row_with_no_valid_at_is_dated_by_its_write_time(world: _World) -> None:
    world.row("written-today", 0.9, valid_at=None)
    world.row("written-before", 0.8, valid_at=None, created_at=datetime(2026, 10, 1))
    assert _keys(await _search(since=LAST_MONDAY)) == ["written-today"]
    assert _keys(await _search(until=YESTERDAY)) == ["written-before"]


async def test_both_bounds_are_inclusive_to_the_second(world: _World) -> None:
    world.row("on-the-bound", 0.9, valid_at=SAID)
    at = SAID.replace(tzinfo=UTC)
    assert _keys(await _search(since=at, until=at)) == ["on-the-bound"]
    assert _keys(await _search(since=at + timedelta(seconds=1))) == []


async def test_one_date_read_for_the_whole_pool_before_the_cut(world: _World) -> None:
    # Ten rows dated before the window outrank each row inside it.
    for i in range(10):
        world.row(f"old-{i}", 0.99 - i / 100, valid_at=datetime(2026, 9, 1))
    for i in range(3):
        world.row(f"new-{i}", 0.6 - i / 100, valid_at=SAID)
    out = await _search(top_k=3, since=LAST_MONDAY)
    assert _keys(out) == ["new-0", "new-1", "new-2"]
    assert out.retrieval_work["date_window_dropped"] == 10
    assert len([r for r in world.reads if len(r) == 13]) == 1


async def test_without_a_window_nothing_is_read_or_dropped(world: _World) -> None:
    world.row("any", 0.9, valid_at=datetime(2020, 1, 1))
    out = await _search()
    assert _keys(out) == ["any"] and world.reads == []
    assert "date_window_dropped" not in out.retrieval_work


async def test_a_failed_date_read_drops_every_row_and_says_so(world: _World) -> None:
    world.row("inside", 0.9, valid_at=SAID)
    world.fail = True
    out = await _search(since=LAST_MONDAY)
    assert _keys(out) == []
    assert any(d.startswith("memory.search: date_window_rows_dropped") for d in out.degraded)


async def test_a_hit_that_names_no_stored_row_is_dropped_while_a_window_is_set() -> None:
    def hit(key: str, **fields: Any) -> _MemorySearchHit:
        return _MemorySearchHit(
            memory_key=key,
            memory_type="semantic",
            content_excerpt=key,
            distance=0.1,
            similarity=0.9,
            **fields,
        )

    async def dates(keys: Any) -> dict[IdentityKey, tuple[datetime | None, datetime]]:
        return {k: (SAID, TODAY) for k in keys}

    row = hit("fact")
    chunk = hit("chunk:s1:0", source="chunk")
    digest = hit("summary:s1", source="session_summary")
    for named in (row, chunk, digest):
        named._row_identity = ("a", "-", "-")
    # A hit whose leg read no row identity cannot be dated.
    unidentified = hit("no-identity")
    work: dict[str, Any] = {}
    window = MemorySearchInput(org="o", namespace=HOME, query="q", since=LAST_MONDAY)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(date_window, "row_dates", dates)
        kept = await date_window.enforce_date_window(
            [chunk, row, digest, unidentified], window, work
        )
    assert kept == [row] and row._in_window and not chunk._in_window
    assert work == {"date_window_dropped": 3}


async def test_rows_a_stage_adds_after_the_check_are_not_served_with_a_window(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Session summaries, observations and computed rows join after the date check: with a
    window none is served or parked, each is counted; without one they are served."""
    world.row("inside", 0.9, valid_at=SAID)
    world.row("in-the-tail", 0.8, valid_at=SAID)
    real = handler._floor_and_computed_evidence

    def _late(key: str, source: str) -> _MemorySearchHit:
        return _MemorySearchHit(
            memory_key=key,
            memory_type="semantic",
            content_excerpt=f"a {source} row",
            distance=0.0,
            similarity=1.0,
            source=source,
        )

    async def _with_late_rows(ctx: Any, run: Any, hits: list[Any]) -> Any:
        hits, aggregate, support = await real(ctx, run, hits)
        late = [_late("summary:s1", "session_summary"), _late("obs:1", "observation")]
        ctx.page_tail.append(_late("summary:s2", "session_summary"))
        return late + hits, aggregate, support

    monkeypatch.setattr(handler, "_floor_and_computed_evidence", _with_late_rows)
    out = await _search(top_k=1, paging=True, since=LAST_MONDAY)
    assert _keys(out) == ["inside"]
    # The two that reached the served rows are counted; the parked tail loses its third.
    assert out.retrieval_work["date_window_dropped"] == 2
    assert world.pages.blob is not None and "in-the-tail" in world.pages.blob
    assert "summary:s2" not in world.pages.blob
    plain = await _search(top_k=1)
    assert {"summary:s1", "obs:1"} <= set(_keys(plain))


async def test_until_earlier_than_since_is_refused(world: _World) -> None:
    with pytest.raises(DateRangeEmptyError) as e:
        await _search(since=YESTERDAY, until=LAST_MONDAY)
    assert e.value.code == "DATE_RANGE_EMPTY"
    assert world.reads == []


async def test_a_window_is_refused_beside_a_time_field(world: _World) -> None:
    with pytest.raises(PastTimeUnsupportedError, match="since"):
        await _search(since=LAST_MONDAY, as_of=YESTERDAY)


@pytest.mark.parametrize(
    ("field", "named"),
    [
        ({"recent_first": 3}, "recent_first"),
        ({"anchor_first": 2}, "anchor_first"),
        ({"scope": "shared"}, 'scope "shared"'),
    ],
)
@pytest.mark.parametrize("bound", [{"since": LAST_MONDAY}, {"until": YESTERDAY}])
async def test_a_window_is_refused_beside_rows_it_cannot_date(
    world: _World, field: dict[str, Any], named: str, bound: dict[str, Any]
) -> None:
    """Fails when a window is served beside a tier or the shared scope. The tiers place
    rows after the date check, which the last guard drops along with the ranked rows
    inside the window they displaced; the shared scope reads only promoted shared rows,
    which carry no date the check reads. Either would serve fewer rows than the window
    holds and say nothing of it."""
    world.row("inside", 0.9, valid_at=SAID)
    with pytest.raises(ValidationError, match=f"^since and until cannot be combined with {named}$"):
        await _search(top_k=10, **field, **bound)
    assert world.reads == []
    # The field alone is served: the refusal is the window's.
    await _search(top_k=10, **field)


async def test_a_page_keeps_its_first_pages_window(world: _World) -> None:
    for i in range(4):
        world.row(f"inside-{i}", 0.9 - i / 10, valid_at=SAID)
    world.row("before", 0.95, valid_at=datetime(2026, 9, 1))
    first = await _search(top_k=2, paging=True, since=LAST_MONDAY)
    assert _keys(first) == ["inside-0", "inside-1"] and first.next_page
    again = await _search(top_k=2, page=first.next_page, since=LAST_MONDAY)
    assert _keys(again) == ["inside-2", "inside-3"]
    # A page call that sends no window reads the page as parked.
    assert _keys(await _search(top_k=2, page=first.next_page)) == ["inside-2", "inside-3"]
    with pytest.raises(ValidationError, match="since and until cannot change between pages"):
        await _search(top_k=2, page=first.next_page, since=YESTERDAY)
    unfiltered = await _search(top_k=2, paging=True)
    with pytest.raises(ValidationError, match="since and until cannot change between pages"):
        await _search(top_k=2, page=unfiltered.next_page, since=LAST_MONDAY)


async def test_a_page_keeps_its_first_pages_tag_filter(world: _World) -> None:
    """Fails when a page call serves the parked tail under a hard tag filter the first
    page did not apply: an agent that saw `wip` rows and asked for the next page with
    `exclude_tags` would get the parked `wip` rows back."""
    for i in range(4):
        world.row(f"row-{i}", 0.9 - i / 10, valid_at=SAID)
    first = await _search(top_k=2, paging=True, exclude_tags=["wip", "draft"])
    assert first.next_page
    again = await _search(top_k=2, page=first.next_page, exclude_tags=["draft", "wip"])
    assert _keys(again) == ["row-2", "row-3"]
    # A page call that sends no tag filter reads the page as parked.
    assert _keys(await _search(top_k=2, page=first.next_page)) == ["row-2", "row-3"]
    changed = "tags, tags_every and exclude_tags cannot change between pages"
    for other in ({"exclude_tags": ["draft"]}, {"tags": ["x"], "exclude_tags": ["wip", "draft"]}):
        with pytest.raises(ValidationError, match=changed):
            await _search(top_k=2, page=first.next_page, **other)
    unfiltered = await _search(top_k=2, paging=True)
    for added in ({"exclude_tags": ["wip"]}, {"tags": ["x"]}):
        with pytest.raises(ValidationError, match=changed):
            await _search(top_k=2, page=unfiltered.next_page, **added)
    # A soft `tags` is a boost, not a filter: it asks nothing of the parked tail.
    assert _keys(await _search(top_k=2, page=unfiltered.next_page, tags=["x"], tags_soft=True))


async def test_a_page_reads_its_tag_filter_by_the_rows_it_keeps(world: _World) -> None:
    """Fails when a page call is refused for a tag filter spelled otherwise than the first
    page's that keeps the same rows: a repeated tag, or every one of a single tag."""
    for i in range(4):
        world.row(f"row-{i}", 0.9 - i / 10, valid_at=SAID, tags=("kind:decision",))
    first = await _search(top_k=2, paging=True, tags=["kind:decision", "kind:decision"])
    assert first.next_page
    for same in ({}, {"tags_every": True}):
        again = await _search(top_k=2, page=first.next_page, tags=["kind:decision"], **same)
        assert _keys(again) == ["row-2", "row-3"]


async def test_a_page_parked_by_the_previous_build_keeps_its_plain_tags(world: _World) -> None:
    """Fails when a page the previous build parked, which stores no tag filter, is refused to
    a call that repeats the first page's plain `tags`, as `search.query` does on every page:
    that build kept the tail by the same `tags`, as any one of them."""
    for i in range(4):
        world.row(f"row-{i}", 0.9 - i / 10, valid_at=SAID, tags=("kind:decision",))
    first = await _search(top_k=2, paging=True, tags=["kind:decision"])
    assert first.next_page
    assert world.pages.blob is not None
    parked = json.loads(world.pages.blob)
    assert parked.pop("tag_filter") == [["kind:decision"], "exact_any", []]
    world.pages.blob = json.dumps(parked)
    for same in ({}, {"tags_every": True}):
        again = await _search(top_k=2, page=first.next_page, tags=["kind:decision"], **same)
        assert _keys(again) == ["row-2", "row-3"]
    # What that build never applied: every one of two tags, or an excluded tag.
    changed = "tags, tags_every and exclude_tags cannot change between pages"
    for other in (
        {"tags": ["kind:decision", "service:billing"], "tags_every": True},
        {"tags": ["kind:decision"], "exclude_tags": ["wip"]},
    ):
        with pytest.raises(ValidationError, match=changed):
            await _search(top_k=2, page=first.next_page, **other)


def test_the_fact_leg_narrows_its_scan_to_the_window() -> None:
    """Fails when `until` compares the search copy's created_at, its embed time: an undated
    row revised or re-embedded after the bound would fall out of the leg, though its head
    is dated by its first write. `since` may compare it, since it is never earlier."""
    q = SearchQuery(
        org="o",
        namespace=HOME,
        scope="private",
        agent="a",
        embedding_model="m",
        query_vec=[0.0],
        top_k=5,
        since=datetime(2026, 11, 2),
        until=datetime(2026, 11, 11),
    )
    where, params = _build_where(q)
    assert "ifNull(e.valid_at, e.created_at) >= {since:DateTime}" in where
    assert "(e.valid_at IS NULL OR e.valid_at <= {until:DateTime})" in where
    assert not any("created_at" in w and "until" in w for w in where)
    assert (params["since"], params["until"]) == (datetime(2026, 11, 2), datetime(2026, 11, 11))
    open_where, open_params = _build_where(SearchQuery(**{**vars(q), "since": None, "until": None}))
    assert not any("e.valid_at" in w for w in open_where)
    assert "since" not in open_params and "until" not in open_params


async def test_the_fact_leg_gets_the_window_as_the_statement_binds_it(world: _World) -> None:
    world.row("inside", 0.9, valid_at=SAID)
    an_hour_east = timezone(timedelta(hours=1))
    await _search(since=datetime(2026, 11, 2, 1, 0, 0, 500, tzinfo=an_hour_east))
    q = world.env.search_queries[-1]
    # Naive UTC to the second; a lower bound rounds up.
    assert (q.since, q.until) == (datetime(2026, 11, 2, 0, 0, 1), None)


async def test_no_governed_definition_takes_the_place_of_a_row_inside_the_window(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the term leg runs under a window: its governed hit, a shared copy the date
    check cannot date, takes the place of the pool row under its key and is then dropped,
    so a row dated inside the window is not served."""
    world.row("definition/arr", 0.9, valid_at=SAID)
    reads: list[str] = []

    async def governed(org: str, namespace: str, query: str, *a: Any, **k: Any) -> Any:
        reads.append(query)
        hit = _MemorySearchHit(
            memory_key="definition/arr",
            memory_type="semantic",
            content_excerpt="ARR is annual recurring revenue",
            distance=0.0,
            similarity=1.0,
            governed=True,
        )
        hit._row_scope = "shared"
        return term_leg.TermLeg(status="complete", hits=[hit])

    monkeypatch.setattr(term_leg, "_read", governed)
    out = await _search(query="what is ARR", since=LAST_MONDAY)
    assert _keys(out) == ["definition/arr"] and not out.results[0].governed
    assert out.term_leg == "off" and reads == []
    # Without a window the leg runs and its hit leads.
    out = await _search(query="what is ARR")
    assert out.results[0].governed and reads == ["what is ARR"]


async def test_the_trace_refuses_a_window(world: _World) -> None:
    """The trace runs no date check: it would show rows memory.search drops for the window
    and leave out rows it serves."""
    for window in ({"since": LAST_MONDAY}, {"until": YESTERDAY}):
        with pytest.raises(ValidationError, match="since and until are not served"):
            await handle_memory_search_trace(
                MemorySearchTraceInput(org="o", namespace=HOME, query="q", **window)
            )
    assert world.env.search_queries == []


class _Stop(BaseException):
    """Ends a search.query once its legs' inputs are seen: a leg's BaseException is raised."""


async def test_search_query_passes_the_window_to_memory_knowledge_and_repo_decisions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app.source_access import ReadPlan
    from server.memory.api.models_loom_search import SearchInput
    from server.memory.app.loom_search import fanout, repo_decisions
    from server.memory.app.loom_search import handler as loom_handler

    seen: dict[str, Any] = {}

    async def decision_search(inp: Any) -> Any:
        seen["repo"] = inp
        raise RuntimeError("no repository decisions here")

    async def memory_leg(mem_input: Any, *, repo_namespace: str) -> Any:
        seen["memory"] = mem_input
        await repo_decisions.search_repo_decisions(mem_input, "repo-ns")
        raise _Stop

    async def knowledge(know_input: Any, repo_namespace: str, _scope: Any = None) -> Any:
        seen["knowledge"] = know_input
        return None, ReadPlan(know_input.org)

    async def nothing(*a: Any, **k: Any) -> Any:
        return None

    async def scope(org: str, namespace: str, scope: str) -> Any:
        return [namespace], []

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", decision_search)
    monkeypatch.setattr(fanout, "memory_with_repo_decisions", memory_leg)
    monkeypatch.setattr("server.memory.app.loom_search.plan._prepare_knowledge", knowledge)
    monkeypatch.setattr(fanout, "search_profile", nothing)
    monkeypatch.setattr(fanout, "_conversation_leg", nothing)
    monkeypatch.setattr(fanout, "tracker_leg", nothing)
    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", scope)
    monkeypatch.setattr("server.memory.app.loom_search.plan.repo_namespace_in_scope", nothing)
    monkeypatch.setattr("server.memory.app.loom_search.plan.prepare_tracker_search", nothing)
    monkeypatch.setattr("server.observability.capture_consent.narrow_to", nothing)
    window = {"since": LAST_MONDAY, "until": YESTERDAY}
    with pytest.raises(_Stop):
        await loom_handler.handle_search(
            SearchInput(org="o", namespace=HOME, query="what did we decide", **window)
        )
    for leg in ("memory", "repo", "knowledge"):
        assert (seen[leg].since, seen[leg].until) == (LAST_MONDAY, YESTERDAY), leg

    seen.clear()
    with pytest.raises(DateRangeEmptyError):
        await loom_handler.handle_search(
            SearchInput(org="o", namespace=HOME, query="q", since=YESTERDAY, until=LAST_MONDAY)
        )
    with pytest.raises(PastTimeUnsupportedError, match="since"):
        await loom_handler.handle_search(
            SearchInput(org="o", namespace=HOME, query="q", since=LAST_MONDAY, as_of=YESTERDAY)
        )
    # Refused before any leg runs.
    assert seen == {}


@pytest.mark.parametrize(
    "window",
    [
        {"since": LAST_MONDAY, "until": YESTERDAY},
        {"since": LAST_MONDAY},
        {"until": YESTERDAY},
    ],
)
async def test_search_query_passes_the_window_to_the_scoped_repositorys_documents(
    monkeypatch: pytest.MonkeyPatch, window: dict[str, datetime]
) -> None:
    """Fails when the scoped repository's documents are searched without the window: the
    knowledge section would merge documents dated outside it among the ones inside."""
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app import repo_docs
    from server.memory.api.models_loom_search import SearchInput
    from server.memory.app.loom_search import plan as loom_plan

    asked: list[KnowledgeSearchInput] = []

    async def resolve_search(inp: KnowledgeSearchInput, *, scope: Any = None) -> Any:
        asked.append(inp)
        return SimpleNamespace(namespaces=(inp.namespace,))

    monkeypatch.setattr("server.knowledge.app.knowledge_search.resolve_search", resolve_search)
    know = loom_plan.knowledge_input(
        SearchInput(org="o", namespace=HOME, query="what changed", **window), "all_mine"
    )
    await repo_docs.resolve_repo_search(know, repo_namespace="repo-ns")
    bounds = (window.get("since"), window.get("until"))
    assert [(i.namespace, (i.since, i.until)) for i in asked] == [
        (HOME, bounds),
        ("repo-ns", bounds),
    ]


def test_the_mcp_reference_names_the_window_among_what_a_document_search_gets() -> None:
    """Fails when the MCP reference says `loom_search` passes a document search no date
    window: its knowledge leg takes both bounds (the test above)."""
    text = " ".join((ROOT / "docs/reference/mcp.md").read_text().split())
    found = re.search(r"`loom_search` passes a document search (.*?)(?:; |\. )", text)
    assert found, "docs/reference/mcp.md no longer says what loom_search passes a document search"
    assert {"since", "until"} <= set(re.findall(r"`(\w+)`", found.group(1)))
