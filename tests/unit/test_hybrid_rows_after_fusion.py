"""A hybrid knowledge.search reads rows after fusion: its lexical leg returns keys and
scores, the legs are fused, the serving rule judges the page, and only then are the
rows of the page's lexical hits read. The chunks are the hand-built rows of
`test_lexical_ranked_page.Chunks`, behind a client that answers the leg's statements as
ClickHouse does; the vector leg answers from a list of its own.

A defect these fail on: a page that differs from the one fused over fully read legs, a
row or a text read for a hit that is not on the page, a tie ordered by key where the
distance orders it, a vector read twice, a page left short by a chunk retired after the
ranking, a served version cut for a stale one whose row is not read yet, and a late
read that goes on for as many rounds as the pools hold hits."""

from __future__ import annotations

import functools
import json
import math
import random
from typing import Any

import pytest

from server.core import pg
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.app import lexical_leg, pg_serving, search, search_legs
from server.knowledge.app.search import ChunkHit
from server.knowledge.domain.serving import Serving
from server.knowledge.store import pg_documents
from server.settings.catalog import FUSION_LEGS
from tests.unit.test_lexical_ranked_page import Chunks, Key, Row, _key, _q

_HIT_COLUMNS = ("content", "context", "tags", "chunk_metadata")


class _Table(Chunks):
    """`Chunks`, telling apart the three reads at exact keys: `rows` (the hit columns),
    `distances` (the distance alone) and `keys` (neither). Each is answered with the
    columns its statement names and no other. A chunk named in `revisions` records
    that revision in its metadata."""

    def __init__(
        self,
        rows: list[Row],
        *,
        retired: set[Key] | None = None,
        revisions: dict[Key, int] | None = None,
    ) -> None:
        super().__init__(rows, retired=retired)
        self.revisions = revisions or {}

    def metadata(self, key: Key) -> str:
        return json.dumps({"revision": self.revisions[key]}) if key in self.revisions else ""

    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        found = await super().query_all(sql, params, settings)
        kind, text, bound = self.calls[-1]
        if kind != "rows":
            return found
        found = [{**row, "chunk_metadata": self.metadata(lexical_leg._key(row))} for row in found]
        dropped: tuple[str, ...] = ()
        if "content" not in text:
            self.calls[-1] = ("distances" if "cosineDistance(" in text else "keys", text, bound)
            dropped = _HIT_COLUMNS
        if "cosineDistance(" not in text:
            dropped = (*dropped, "distance")
        return [{k: v for k, v in row.items() if k not in dropped} for row in found]

    def read(self, kind: str) -> list[Key]:
        """The keys of every statement of `kind`, in the order they were sent."""
        return [
            tuple(key)
            for sent, _sql, params in self.calls
            if sent == kind
            for key in params["keys"]
        ]


def _serve(monkeypatch: pytest.MonkeyPatch, table: _Table, vector: list[Row]) -> None:
    """The legs of one search: the lexical leg runs as it is over `table` and ranks
    from the chunks' text, the vector leg returns the nearest of `vector` with their
    rows, and the exact-key leg finds nothing."""

    async def semantic(q: Any, **kw: Any) -> list[ChunkHit]:
        nearest = sorted(vector, key=lambda r: (r[2], r[0]))[: q.top_k]
        return [
            search.vector_hit(
                {
                    **Chunks._named(key),
                    "content": key[1],
                    "context": "",
                    "tags": [],
                    "chunk_metadata": table.metadata(key),
                },
                distance,
            )
            for key, _score, distance in nearest
        ]

    async def no_hits(q: Any, **kw: Any) -> list[ChunkHit]:
        return []

    async def stats(ch: Any, **asked: Any) -> tuple[float, list[float]]:
        return 120.0, [1.5] * len(asked["tokens"])

    async def no_postings(ch: Any, **asked: Any) -> frozenset[str]:
        return frozenset()

    monkeypatch.setattr(search, "hybrid_search", semantic)
    monkeypatch.setattr(search, "keys_search", no_hits)
    monkeypatch.setattr(knowledge_bm25, "lexical_stats", stats)
    monkeypatch.setattr(knowledge_bm25, "postings_namespaces", no_postings)
    monkeypatch.setattr(search_legs.ch, "get_client", lambda: table)
    monkeypatch.setattr(lexical_leg, "_default_client", lambda: table)


async def _fused(
    monkeypatch: pytest.MonkeyPatch,
    lexical: list[Row],
    vector: list[Row],
    *,
    top_k: int,
    pooled_rows: bool = False,
    retired: set[Key] | None = None,
    keep: Any = None,
) -> tuple[list[ChunkHit], int, _Table]:
    """The page of a hybrid search over the two legs' rows, how many hits `keep` left
    out after the rows were read, and the statements the search sent."""
    table = _Table(lexical, retired=retired)
    _serve(monkeypatch, table, vector)
    legs = await search_legs.collect(
        _q(top_k=top_k), "hybrid", lexical_weight=1.0, pooled_rows=pooled_rows
    )
    page, dropped = await legs.read(await legs.ranked(), keep)
    return page, dropped, table


def _keys(hits: list[ChunkHit]) -> list[Key]:
    return [search.key_of(hit) for hit in hits]


def _corpus(seed: int) -> tuple[list[Row], list[Row]]:
    """Forty lexical candidates over eight scores, so most tie, and a vector leg of
    three of them and twenty chunks the lexical leg does not rank. With a lexical
    weight of 1 the hit only one leg ranks at a position ties the one the other leg
    alone ranks there, so tied fused scores fall at the cut too."""
    rng = random.Random(seed)
    lexical = [(_key(i), float(rng.randint(1, 8)), round(rng.random(), 3)) for i in range(40)]
    vector = rng.sample(lexical, 3)
    vector += [(_key(100 + i), 0.0, round(rng.random(), 3)) for i in range(20)]
    return lexical, vector


def _staggered() -> tuple[list[Row], list[Row]]:
    """Thirty lexical candidates of distinct scores, each farther than any vector hit,
    and a vector leg of the first of them and nineteen chunks the lexical leg does not
    rank. Both legs rank `_key(0)` first; at every later position the two legs' hits
    tie, the vector leg's the nearer."""
    lexical = [(_key(i), 30.0 - i, 0.5) for i in range(30)]
    vector = [(_key(0), 30.0, 0.01), *[(_key(100 + i), 0.0, 0.02 + i / 100) for i in range(19)]]
    return lexical, vector


@pytest.mark.parametrize("seed", range(8))
async def test_the_fused_page_equals_the_page_with_every_row_read(
    monkeypatch: pytest.MonkeyPatch, seed: int
) -> None:
    """Fails first on the rows read: the leg that reads its whole pool reads sixty
    keys a search, and the late read only the page's hits no other leg returned. Then
    on the page: every hit, field by field, is the one fused over fully read legs."""
    lexical, vector = _corpus(seed)
    top_k = 3 + seed % 4
    expected, _, every_row = await _fused(
        monkeypatch, lexical, vector, top_k=top_k, pooled_rows=True
    )
    page, dropped, late = await _fused(monkeypatch, lexical, vector, top_k=top_k)
    in_vector_leg = {key for key, _score, _distance in vector}
    lexical_alone = sorted(key for key in _keys(page) if key not in in_vector_leg)
    assert lexical_alone and sorted(late.read("rows")) == lexical_alone
    assert len(every_row.read("rows")) >= search_legs.fused_rows(top_k)
    assert page == expected and len(page) == top_k and dropped == 0
    assert not any(hit.unread for hit in page)


async def test_rows_are_read_only_for_hits_at_or_above_the_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cut of a page of four falls inside the tie of the third lexical hit and the
    third vector hit. Fails when the row of a hit below the cut is read, when the
    lexical hit of that tie has its text read to lose its place, or when the hit both
    legs return is read a second time."""
    lexical, vector = _staggered()
    page, _, table = await _fused(monkeypatch, lexical, vector, top_k=4)
    assert _keys(page) == [_key(0), _key(100), _key(1), _key(101)]
    assert table.sent() == ["ranking", "distances", "rows"]
    # The tie at the cut is ordered by a distance read alone; the one row read is the
    # page's hit that the lexical leg alone returned.
    assert table.read("distances") == [_key(2)]
    assert table.read("rows") == [_key(1)]
    assert page[2].content == _key(1)[1] and page[2].distance == 0.5


async def test_a_tie_group_inside_the_list_reads_distances_and_no_text() -> None:
    """Three keys share a score inside the leg's list. Fails when they are ranked in
    key order, when the distance of a key that ties with none is read, or when the
    read at their keys names a text column."""
    tied = [(_key(1), 5.0, 0.9), (_key(2), 5.0, 0.5), (_key(3), 5.0, 0.1)]
    rows = [(_key(0), 9.0, 0.3), *tied, *[(_key(i), 4.0 - i / 10, 0.2) for i in range(4, 9)]]
    table = _Table(rows)
    page = await lexical_leg.rank(_q(top_k=6, rows_after_fusion=True), ch=table)
    assert table.sent() == ["ranking", "distances"]
    assert sorted(table.read("distances")) == [_key(1), _key(2), _key(3)]
    (keyed,) = [sql for kind, sql, _params in table.calls if kind == "distances"]
    assert "content" not in keyed and "context" not in keyed
    assert _keys(page.hits) == [_key(i) for i in (0, 3, 2, 1, 4, 5)]
    assert all(hit.unread and hit.content == "" for hit in page.hits)
    assert [hit.distance for hit in page.hits[1:4]] == [0.1, 0.5, 0.9]
    assert all(math.isinf(hit.distance) for hit in (page.hits[0], *page.hits[4:]))

    # The same group at the cut of a page of three: its two nearest keys take the places.
    table = _Table(rows)
    page = await lexical_leg.rank(_q(top_k=3, rows_after_fusion=True), ch=table)
    assert table.sent() == ["ranking", "distances"]
    assert _keys(page.hits) == [_key(0), _key(3), _key(2)]

    # A page of two ranks four keys and the group runs past them: the group statement
    # names its nearest key, whose score no other hit of the page has.
    table = _Table(rows)
    page = await lexical_leg.rank(_q(top_k=2, rows_after_fusion=True), ch=table)
    assert table.sent() == ["ranking", "group"] and page.shortlisted
    assert _keys(page.hits) == [_key(0), _key(3)]


async def test_a_tie_group_the_group_statement_orders_keeps_its_distances() -> None:
    """Seven keys share a score and run past the six ranked for a page of three, so the
    group statement names the two nearest with their distances. Fails when the vectors
    of those two are read again, to order them or with their rows."""
    rows = [(_key(0), 9.0, 0.3), *[(_key(i), 5.0, 1.0 - i / 10) for i in range(1, 8)]]
    table = _Table(rows)
    q = _q(top_k=3, rows_after_fusion=True)
    page = await lexical_leg.rank(q, ch=table)
    assert table.sent() == ["ranking", "group"] and page.shortlisted
    assert _keys(page.hits) == [_key(0), _key(7), _key(6)]
    assert [hit.distance for hit in page.hits] == [math.inf, 1.0 - 7 / 10, 1.0 - 6 / 10]
    read = await lexical_leg.read(q, page.hits[1:], ch=table)
    assert table.sent() == ["ranking", "group", "rows"]
    assert "cosineDistance(" not in table.calls[-1][1]
    assert [read[_key(i)].distance for i in (7, 6)] == [1.0 - 7 / 10, 1.0 - 6 / 10]
    assert all(hit.content and not hit.unread for hit in read.values())


async def test_a_key_the_late_read_does_not_return_is_replaced_by_the_next_hit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The page's lexical hit is retired between the ranking and the late read. Fails
    when the page is served short, when another version stands in, or when the hit
    that takes the place is read before the serving rule has judged it."""
    lexical, vector = _staggered()
    page, _, table = await _fused(monkeypatch, lexical, vector, top_k=4, retired={_key(1)})
    assert _keys(page) == [_key(0), _key(100), _key(101), _key(2)]
    assert table.read("rows") == [_key(1), _key(2)]
    assert not any(hit.unread for hit in page)
    # The tie at the cut read the replacement's distance: its row read names no vector.
    assert table.read("distances") == [_key(2)] and page[3].distance == 0.5
    assert "cosineDistance(" not in table.calls[-1][1]

    judged: list[list[Key]] = []

    async def keep(hits: list[ChunkHit]) -> tuple[list[ChunkHit], int]:
        """The serving rule of a caller that does not serve `_key(2)`."""
        judged.append(_keys(hits))
        kept = [hit for hit in hits if search.key_of(hit) != _key(2)]
        return kept, len(hits) - len(kept)

    page, dropped, table = await _fused(
        monkeypatch, lexical, vector, top_k=4, retired={_key(1)}, keep=keep
    )
    # The rule left the first replacement out before its row was read, and the next
    # fused hit, the nearer of the two legs' fourth hits, took the place.
    assert _keys(page) == [_key(0), _key(100), _key(101), _key(102)]
    assert dropped == 1 and _key(2) not in table.read("rows")
    assert judged[0] == [_key(0), _key(100), _key(101), _key(2)]


async def test_a_second_version_of_a_chunk_on_the_page_takes_no_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority a source with no head serves every version ClickHouse
    holds, and a search keeps one hit per chunk. The page's lexical hit is retired
    before the late read, and the next fused hit is another version of a chunk the page
    holds. Fails when that version takes the place, or when its row is read."""
    lexical, vector = _staggered()
    again = (*_key(100)[:3], 2)
    lexical[2] = (again, *lexical[2][1:])

    async def no_heads(org: str, sources: list[tuple[str, str]]) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", no_heads)
    page, dropped, table = await _fused(
        monkeypatch,
        lexical,
        vector,
        top_k=4,
        retired={_key(1)},
        keep=functools.partial(pg_serving.keep_served_chunks, "o"),
    )
    assert _keys(page) == [_key(0), _key(100), _key(101), _key(102)]
    assert dropped == 0 and again not in table.read("rows")


async def test_a_stale_version_ranked_above_the_served_one_leaves_it_on_the_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority a head that records no chunk version serves every
    version of its revision, and a hit ranked without its row holds no revision yet. A
    chunk is live at the served revision and at one a write did not commit, which the
    lexical leg alone found and ranks higher. Fails when the unread version takes the
    chunk's place before its row is read, and the served one is cut from the page."""
    lexical, vector = _staggered()
    served = _key(101)
    stale = (*served[:3], 2)
    lexical[1] = (stale, *lexical[1][1:])

    async def heads(org: str, sources: list[tuple[str, str]]) -> dict[Any, Serving]:
        return dict.fromkeys(sources, Serving(False, 2, None, None))

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    table = _Table(lexical, revisions={stale: 3, served: 2})
    _serve(monkeypatch, table, vector)
    captured: list[search_legs.LegPools] = []

    async def fetch(width: int) -> list[ChunkHit]:
        legs = await search_legs.collect(_q(top_k=width), "hybrid", lexical_weight=1.0)
        captured[:] = [legs]
        return await legs.ranked()

    ranked, gone = await pg_serving.served_search("o", fetch, 4)
    assert _keys(ranked) == [_key(0), _key(100), stale, served] and gone == 0
    page, late = await captured[0].read(
        ranked, functools.partial(pg_serving.keep_served_chunks, "o")
    )
    assert _keys(page) == [_key(0), _key(100), served, _key(2)] and late == 1
    assert not any(hit.unread for hit in page)


async def test_the_late_read_replaces_hits_for_three_rounds_and_then_serves_the_page_short(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every hit behind the page's two vector hits is one the lexical leg alone found.
    Fails when the late read goes on past three rounds, each one a call of the serving
    rule, or when a hit whose row was never read is served."""
    lexical, vector = _staggered()
    judged: list[list[Key]] = []

    async def keep(hits: list[ChunkHit]) -> tuple[list[ChunkHit], int]:
        judged.append(_keys(hits))
        return hits, 0

    # The rows of the page's lexical hit and of the two hits that take its place are
    # retired after the ranking: the third hit to take it is never read.
    gone = {_key(1), _key(2), _key(3)}
    page, dropped, table = await _fused(
        monkeypatch, lexical, vector[:2], top_k=3, retired=gone, keep=keep
    )
    assert _keys(page) == [_key(0), _key(100)] and dropped == 0
    assert table.read("rows") == [_key(1), _key(2), _key(3)] and len(judged) == 3
    assert judged[-1] == [_key(0), _key(100), _key(4)]

    async def stale(hits: list[ChunkHit]) -> tuple[list[ChunkHit], int]:
        """The rule of a namespace whose retirements are owed: every chunk the lexical
        leg alone found is stale, which its row says once it is read."""
        judged.append(_keys(hits))
        kept = [hit for hit in hits if hit.unread or search.key_of(hit) in (_key(0), _key(100))]
        return kept, len(hits) - len(kept)

    judged.clear()
    page, dropped, table = await _fused(monkeypatch, lexical, vector[:2], top_k=3, keep=stale)
    assert _keys(page) == [_key(0), _key(100)] and dropped == 2
    assert table.read("rows") == [_key(1), _key(2)] and len(judged) == 3


async def test_lexical_mode_reads_the_page_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a search of the lexical leg alone returns a hit without its row, or
    reads a row after its page."""
    lexical, vector = _staggered()
    table = _Table(lexical)
    _serve(monkeypatch, table, vector)
    legs = await search_legs.collect(_q(top_k=4), "lexical", lexical_weight=1.0)
    ranked = await legs.ranked()
    assert table.sent() == ["ranking", "rows"]
    assert table.read("rows") == [_key(i) for i in range(4)]
    assert _keys(ranked) == [_key(i) for i in range(4)]
    assert all(hit.content and not hit.unread for hit in ranked)
    assert await legs.read(ranked) == (ranked, 0) and table.sent() == ["ranking", "rows"]


async def test_an_empty_lexical_leg_reads_nothing_and_an_empty_vector_leg_reads_the_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lexical, vector = _staggered()
    page, _, table = await _fused(monkeypatch, [], vector, top_k=4)
    assert table.sent() == ["ranking"] and len(page) == 4
    # No vector hit: the fused order is the lexical leg's, and its page's rows are read.
    page, _, table = await _fused(monkeypatch, lexical, [], top_k=4)
    assert _keys(page) == table.read("rows") == [_key(i) for i in range(4)]
    assert table.sent() == ["ranking", "rows"]


async def test_a_hit_both_legs_return_takes_the_vector_legs_row() -> None:
    """Fails when fusion keeps the lexical hit's empty text, or its unknown distance,
    for a chunk another leg read."""
    read = ChunkHit("ns", "kb://a.md", 0, "text", ["t"], 0.2, doc_version=7, context="c")
    ranked = ChunkHit(
        "ns",
        "kb://a.md",
        0,
        "",
        [],
        math.inf,
        doc_version=7,
        lexical_score=3.0,
        score=3.0,
        unread=True,
    )
    for semantic, keyed in (([read], []), ([], [read])):
        (fused,) = search.fuse_rrf(
            {"semantic": semantic, "lexical": [ranked], "keys": keyed},
            top_k=5,
            weights=dict.fromkeys(FUSION_LEGS, 1.0),
            k=60.0,
        )
        assert (fused.content, fused.context, fused.tags) == ("text", "c", ["t"])
        assert fused.distance == 0.2 and fused.lexical_score == 3.0 and not fused.unread
