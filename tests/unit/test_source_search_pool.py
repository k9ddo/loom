"""Admission precedes mirror leg limits, duplicate removal and fusion ranks."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest

from server.core import per_item_scope
from server.knowledge.app import coverage_tally, lexical_leg
from server.knowledge.app import source_search as app
from server.knowledge.app.search import HybridSearchQuery
from server.knowledge.app.source_access import Admitted
from server.observability import degradations

MIRROR = "acl-" + "1" * 24
SID = "11111111-1111-4111-8111-111111111111"


def row(i, *, uri=None, admitted=True):
    return {
        "namespace": MIRROR,
        "source_uri": (uri or f"gdrive:{i}") + "#" + SID,
        "chunk_idx": 0,
        "doc_version": 1,
        "revision": 0,
        "distance": i / 10000,
        "lexical": 0.0,
        "matched": [],
        "admitted": admitted,
    }


@pytest.fixture
def world(monkeypatch):
    sizes, opened, closed = [], [], []
    plan = SimpleNamespace(
        org="acme",
        sources={(MIRROR, SID): "docs"},
        discovery_sources={(MIRROR, SID): "docs"},
        stale_sources={},
        reader=None,
        discovery_reader=None,
        failed=False,
        unread=False,
    )
    plan.listing_current = lambda _namespace, _source: True
    plan.current = lambda item: plan.listing_current(item.document["namespace"], SID)
    plan.discoverable = lambda _item: True

    async def check(batch, *, chunks):
        assert chunks
        sizes.append(len(batch))
        return [
            Admitted(
                "docs",
                r,
                {"namespace": MIRROR, "source_uri": r["source_uri"], "tags": ["source-id:" + SID]},
            )
            for r in batch
            if r["admitted"] and not plan.failed
        ]

    plan.check = check
    monkeypatch.setattr(app.pg, "enabled", lambda: False)
    q = HybridSearchQuery("acme", ("docs",), "fake", [1.0], 2, tokens=["token"], keys=["key"])

    def install(factory):
        @asynccontextmanager
        async def candidates(sql, _params):
            leg = (
                "lexical"
                if "lexical DESC" in sql
                else "keys"
                if "length(matched)" in sql
                else "semantic"
            )
            opened.append(leg)
            try:
                yield factory(leg)
            finally:
                closed.append(leg)

        monkeypatch.setattr(app.store, "candidates", candidates)

    return plan, q, sizes, opened, closed, install


async def test_scan_passes_thousands_of_denied_candidates_in_bounded_batches(world):
    plan, q, sizes, opened, closed, install = world

    async def rows(_leg):
        for i in range(6010):
            yield row(i, admitted=i >= 6000)

    install(rows)
    out = await app.collect_leg(plan, q, "semantic", limit=2)
    assert [r.candidate["source_uri"] for r in out] == ["gdrive:6000#" + SID, "gdrive:6001#" + SID]
    assert max(sizes) <= 64 and len(sizes) > 90
    assert opened == closed == ["semantic"]


async def test_each_search_pass_discovers_only_its_requested_original_namespaces(
    world, monkeypatch
):
    plan, q, _sizes, _opened, _closed, _install = world
    other = "acl-" + "2" * 24
    other_sid = "22222222-2222-4222-8222-222222222222"
    plan.discovery_sources[(other, other_sid)] = "other-docs"
    seen = []

    @asynccontextmanager
    async def candidates(_sql, params):
        seen.append(params)

        async def rows():
            yield row(0)

        yield rows()

    monkeypatch.setattr(app.store, "candidates", candidates)
    assert len(await app.collect_leg(plan, q, "semantic", limit=2)) == 1
    assert seen[0]["nss"] == [MIRROR]
    assert seen[0]["source_tags"] == ["source-id:" + SID]


async def test_ordinary_families_and_duplicate_copies_do_not_consume_admitted_pool(world):
    plan, q, _sizes, _opened, closed, install = world

    async def rows(_leg):
        for i, uri in enumerate(("gdrive:a", "gdrive:a", "gdrive:b", "gdrive:c")):
            yield row(i, uri=uri)

    install(rows)
    out = await app.collect_leg(plan, q, "semantic", limit=2, ordinary={("docs", "gdrive:a")})
    assert [r.candidate["source_uri"] for r in out] == ["gdrive:b#" + SID, "gdrive:c#" + SID]
    assert closed == ["semantic"]


async def test_a_copy_search_leaves_out_takes_no_place_in_the_pool_and_no_count(world):
    """Fails when an admitted copy `discoverable` refuses fills the pool, or is told of
    in a withheld count."""
    plan, q, _sizes, _opened, _closed, install = world
    hidden = "gdrive:a#" + SID
    plan.discoverable = lambda item: item.candidate["source_uri"] != hidden

    async def rows(_leg):
        for i, uri in enumerate(("gdrive:a", "gdrive:b", "gdrive:c")):
            yield row(i, uri=uri)

    install(rows)
    with coverage_tally.collect() as tally:
        out = await app.collect_leg(plan, q, "semantic", limit=2)
    assert [r.candidate["source_uri"] for r in out] == ["gdrive:b#" + SID, "gdrive:c#" + SID]
    assert tally.counts() == {}


async def test_late_candidate_failure_discards_earlier_batches_without_unread(world):
    plan, q, _sizes, _opened, closed, install = world
    check = plan.check

    async def fail(batch, *, chunks):
        if batch[0]["distance"] >= 0.0064:
            plan.failed = True
            return []
        return await check(batch, chunks=chunks)

    plan.check = fail

    async def rows(_leg):
        for i in range(70):
            yield row(i)

    install(rows)
    degradations.begin()
    assert await app.collect_leg(plan, q, "semantic", limit=100) == []
    assert plan.failed and not plan.unread and closed == ["semantic"]
    assert degradations.current() == []  # a candidate's read: no marker


async def test_late_discovery_failure_discards_earlier_batches_and_marks_unread(world):
    plan, q, _sizes, _opened, closed, install = world

    async def rows(_leg):
        for i in range(64):
            yield row(i)
        raise RuntimeError("synthetic private backend error")

    install(rows)
    degradations.begin()
    assert await app.collect_leg(plan, q, "semantic", limit=100) == []
    assert plan.failed and plan.unread and closed == ["semantic"]
    assert degradations.current() == ["knowledge: mirror_unread"]


async def test_a_failed_literal_leg_drops_its_own_pool_alone(world):
    """Fails when the literal leg's failed statement over mirrored copies leaves every
    mirror unread, so that no leg serves a mirrored hit, or leaves no trace of the drop."""
    plan, q, _sizes, _opened, closed, install = world

    async def rows(_leg):
        yield row(0)
        raise RuntimeError("synthetic private backend error")

    install(rows)
    degradations.begin()
    with lexical_leg.reporting() as report:
        literal = replace(q, literals=("x-ab-12",))
        assert await app.collect_leg(plan, literal, "literal", limit=100) == []
    assert not plan.failed and not plan.unread and closed == ["semantic"]
    assert report.literal_dropped
    assert degradations.current() == ["knowledge: literal_dropped"]


async def test_selected_discovery_streams_open_even_after_another_candidate_failure(world):
    plan, q, _sizes, opened, closed, install = world

    async def fail(_batch, *, chunks):
        plan.failed = True
        return []

    plan.check = fail

    async def rows(_leg):
        yield row(0)

    install(rows)
    assert await app.discover(plan, q, legs=("semantic", "lexical", "keys"), limit=2) == {}
    assert sorted(opened) == sorted(closed) == ["keys", "lexical", "semantic"]
    assert plan.failed and not plan.unread


async def test_cancellation_closes_stream_without_becoming_an_unread_failure(world):
    plan, q, _sizes, _opened, closed, install = world

    async def rows(_leg):
        yield row(0)
        raise asyncio.CancelledError

    install(rows)
    with pytest.raises(asyncio.CancelledError):
        await app.collect_leg(plan, q, "semantic", limit=100)
    assert closed == ["semantic"] and not plan.unread


async def test_final_recheck_drops_a_retained_pool_after_permissions_expire(world):
    plan, q, sizes, _opened, _closed, install = world
    check = plan.check

    async def checked(batch, *, chunks):
        if sizes:
            return []
        return await check(batch, chunks=chunks)

    plan.check = checked

    async def rows(_leg):
        yield row(0)

    install(rows)
    out = await app.discover(plan, q, legs=("semantic",), limit=1)
    assert out == {"semantic": []}
    assert not plan.unread


async def test_final_candidate_failure_discards_every_discovery_pool(world):
    plan, q, sizes, _opened, _closed, install = world
    check = plan.check

    async def checked(batch, *, chunks):
        if len(sizes) >= 3:
            plan.failed = True
            return []
        return await check(batch, chunks=chunks)

    plan.check = checked

    async def rows(_leg):
        yield row(0)

    install(rows)
    out = await app.discover(plan, q, legs=("semantic", "lexical", "keys"), limit=1)
    assert out == {} and plan.failed and not plan.unread


async def test_expiry_during_final_other_batch_also_evicts_earlier_rechecked_rows(world):
    plan, q, sizes, _opened, _closed, install = world
    check = plan.check
    expired = False

    async def checked(batch, *, chunks):
        nonlocal expired
        found = await check(batch, chunks=chunks)
        if len(sizes) == 4:
            expired = True
        return found

    plan.check = checked
    plan.listing_current = lambda _namespace, _source: not expired

    async def rows(_leg):
        for i in range(100):
            yield row(i)

    install(rows)
    out = await app.discover(plan, q, legs=("semantic",), limit=100)
    assert expired and out == {"semantic": []}
    assert not plan.unread


async def test_later_discovery_still_opens_after_conditional_source_removal(world):
    plan, q, _sizes, opened, closed, install = world

    async def check(_batch, *, chunks):
        plan.sources = {}
        plan.reader = None
        plan.failed = True
        return []

    plan.check = check

    async def rows(leg):
        if leg == "lexical":
            raise RuntimeError("unconditional backend failure")
        yield row(0)

    install(rows)
    assert await app.collect_leg(plan, q, "semantic", limit=2) == []
    assert await app.collect_leg(plan, q, "lexical", limit=2) == []
    assert opened == closed == ["semantic", "lexical"]
    assert plan.failed and plan.unread


STALE_MIRROR = "acl-" + "3" * 24
STALE_SID = "33333333-3333-4333-8333-333333333333"


@pytest.mark.parametrize("fresh", [True, False])
async def test_a_source_whose_listing_is_stale_is_counted_from_one_bounded_read(
    world, monkeypatch, fresh
):
    """A source whose listing is past the bound is never searched for the answer: with a
    tally open, one statement of its own over its copies ends at `limit` rows and is
    counted (`count_stale`), so ten thousand copies cost `limit` rows, and the stream of
    the served sources reads none of them. Without a tally nothing of it is read. Fails
    when the stale copies are streamed with the served ones, when their statement does
    not end at the leg's limit, or when a request that counts nothing reads them."""
    plan, q, _sizes, _opened, _closed, _install = world
    if not fresh:
        plan.discovery_sources = {}
    plan.stale_sources = {(STALE_MIRROR, STALE_SID): "docs"}
    counted: list[int] = []

    async def count_stale(batch, *, chunks):
        assert chunks and all(r["namespace"] == STALE_MIRROR for r in batch)
        counted.append(len(batch))

    plan.count_stale = count_stale
    read: dict[tuple[str, ...], int] = {}

    @asynccontextmanager
    async def candidates(sql, params):
        tags = tuple(params["source_tags"])
        namespace = STALE_MIRROR if tags == ("source-id:" + STALE_SID,) else MIRROR
        # The statement's own LIMIT, as ClickHouse applies it.
        assert ("LIMIT {stream_k:UInt32}" in sql) == ("stream_k" in params)

        async def rows():
            for i in range(params.get("stream_k", 10_000)):
                read[tags] = read.get(tags, 0) + 1
                yield {**row(i), "namespace": namespace}

        yield rows()

    monkeypatch.setattr(app.store, "candidates", candidates)
    assert len(await app.collect_leg(plan, q, "semantic", limit=2)) == (2 if fresh else 0)
    assert ("source-id:" + STALE_SID,) not in read and counted == []
    with coverage_tally.collect():
        out = await app.collect_leg(plan, q, "semantic", limit=2)
    assert len(out) == (2 if fresh else 0)
    assert read[("source-id:" + STALE_SID,)] == 2 and counted == [2]
    assert [tags for tags in read] == ([("source-id:" + SID,)] if fresh else []) + [
        ("source-id:" + STALE_SID,)
    ]


def _counting_scope() -> per_item_scope.PerItemScope:
    return per_item_scope.PerItemScope(
        per_item_scope.Items.NONE, per_item_scope.Rows.NONE, counts=True
    )


@pytest.mark.parametrize("hidden", [0, 500])
async def test_a_left_out_count_bounds_each_leg_after_the_readers_check(world, monkeypatch, hidden):
    """A plan whose per-item scope serves no copy counts those of its left-out sources as
    a pass that served them gathers them (`collect_leg`): each leg streams its statement
    with no row limit, 64 chunks a check, and closes it at `query.top_k` copies the
    reader's check admits and search would show, of no document the ordinary scan
    ranked; a copy two legs rank is counted once. Fails when copies the reader cannot
    open ranked first change the count, when a namespace the search does not read is
    counted, or when a leg reads on past the copies it needs."""
    plan, q, sizes, _opened, _closed, _install = world
    plan.discovery_sources = {}
    plan.left_out_sources = {(MIRROR, SID): "docs", (STALE_MIRROR, STALE_SID): "elsewhere"}
    plan.check_left_out = plan.check
    plan.discoverable = lambda item: item.candidate["source_uri"] != row(1)["source_uri"]
    statements: list[list[str]] = []
    read: list[int] = []

    @asynccontextmanager
    async def candidates(sql, params):
        assert "LIMIT {stream_k:UInt32}" not in sql
        statements.append(params["source_tags"])
        first = 3 if "lexical DESC" in sql else 0

        async def rows():
            for i in range(hidden):
                read.append(i)
                yield row(10_000 + i, admitted=False)
            for i in range(first, first + 1_000):
                read.append(i)
                yield row(i)

        yield rows()

    monkeypatch.setattr(app.store, "candidates", candidates)
    with per_item_scope.bound(_counting_scope()):
        await app.count_left_out(
            plan, q, legs=("semantic", "lexical"), ordinary={("docs", "gdrive:0")}
        )
        entry = per_item_scope.applied_entry()
    # Semantic: 0 is the ordinary scan's, 1 search would not show, so 2 and 3; lexical:
    # 3 and 4.
    assert entry is not None and entry.left_out == 3
    assert statements == [["source-id:" + SID]] * 2
    assert max(sizes) <= 64 and len(read) <= 2 * (hidden + 128)


@pytest.mark.parametrize("fails", ["statement", "check"])
async def test_a_failed_left_out_count_names_no_count_and_leaves_no_mirror_unread(
    world, monkeypatch, fails
):
    """Fails when a failed count leaves a number, marks the mirror unread, or reads on
    once its check failed."""
    plan, q, _sizes, _opened, _closed, _install = world
    plan.discovery_sources = {}
    plan.left_out_sources = {(MIRROR, SID): "docs"}
    read: list[int] = []

    async def failing_check(batch, *, chunks):
        plan.failed = True  # as a failed read of `ReadPlan.check_left_out` fails the plan
        return []

    plan.check_left_out = failing_check

    @asynccontextmanager
    async def candidates(sql, params):
        if fails == "statement":
            raise RuntimeError("private row")

        async def rows():
            for i in range(1_000):
                read.append(i)
                yield row(i)

        yield rows()

    monkeypatch.setattr(app.store, "candidates", candidates)
    with per_item_scope.bound(_counting_scope()):
        per_item_scope.note_left_out()
        await app.count_left_out(plan, q, legs=("semantic",))
        entry = per_item_scope.applied_entry()
    assert plan.failed and not plan.unread
    assert entry is not None and entry.left_out is None
    assert len(read) == (0 if fails == "statement" else 64)
