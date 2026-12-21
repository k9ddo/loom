"""Knowledge reads serve one version of an address (`server.knowledge.domain.serving`,
`server.knowledge.app.pg_serving`). Under the Postgres authority, only the chunks and
document rows their source's head serves: not an older version's still being retired, a
deleted document's, nor a write's not committed. Under the ClickHouse authority, the
newest version among the chunks a read ranked, and no statement decides it.

A defect these fail on: a page that holds two versions of an address, an address that
loses every hit to the rule, and a search that reads Postgres without its authority."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

from server.core import pg
from server.knowledge.app import pg_serving
from server.knowledge.app.search import ChunkHit
from server.knowledge.domain.serving import Serving, behind_newest, serves, serves_document
from server.knowledge.store import pg_documents
from server.settings.catalog import FUSION_LEGS

_HEAD = Serving(deleted=False, revision=3, chunks_revision=3, chunks_version=30)
_WEIGHTS = dict.fromkeys(FUSION_LEGS, 1.0)


def _hit(namespace: str, uri: str, revision: int, version: int, idx: int = 0) -> ChunkHit:
    """A chunk as the check reads it: its source, revision and version."""
    return ChunkHit(namespace, uri, idx, "", [], 0.1, revision=revision, doc_version=version)


@pytest.mark.parametrize(
    ("head", "revision", "doc_version", "served"),
    [
        (None, 1, 10, True),  # no head: written before heads, ClickHouse says
        (_HEAD, 3, 30, True),  # the head's own chunks
        (_HEAD, 2, 20, False),  # an older revision still being retired
        (_HEAD, 4, 40, False),  # a write not committed (or refused)
        (_HEAD, 3, 31, False),  # the same revision, another write's (a refused racer)
        (_HEAD, 0, 30, True),  # a chunk that recorded no revision, at the head's version
        (_HEAD, 0, 20, False),
        (_HEAD._replace(deleted=True), 3, 30, False),  # deleted, its tombstone owed
        # A build that records none (or a commit that inserted none) moved the revision:
        # the recorded version says nothing about it, and the revision alone decides.
        (_HEAD._replace(revision=4), 4, 40, True),
        (_HEAD._replace(revision=4), 3, 30, False),
        (Serving(False, 3, None, None), 3, 99, True),
    ],
)
def test_a_chunk_is_served_by_its_heads_revision_and_recorded_version(
    head: Serving | None, revision: int, doc_version: int, served: bool
) -> None:
    assert serves(head, revision, doc_version) is served


@pytest.mark.parametrize(
    ("versions", "behind"),
    [
        ([], []),
        ([("n", "a.md", 7)], [False]),  # one version: nothing is left out
        # Two versions of one address at different chunk positions: the older one's
        # chunks are left out, wherever they rank.
        (
            [("n", "a.md", 7), ("n", "a.md", 9), ("n", "a.md", 7), ("n", "a.md", 9)],
            [True, False, True, False],
        ),
        ([("n", "a.md", 9), ("n", "b.md", 7)], [False, False]),  # two addresses
        # The same `source_uri` in two namespaces is two addresses.
        ([("n1", "a.md", 9), ("n2", "a.md", 7)], [False, False]),
        # A chunk that recorded no version is older than any numbered one.
        ([("n", "a.md", 0), ("n", "a.md", 1)], [True, False]),
        ([("n", "a.md", 0), ("n", "a.md", 0)], [False, False]),
        ([("n", "a.md", 5), ("n", "a.md", 7), ("n", "a.md", 9)], [True, True, False]),
    ],
)
def test_a_chunk_is_behind_when_its_address_holds_a_newer_version_in_the_list(
    versions: list[tuple[str, str, int]], behind: list[bool]
) -> None:
    """Fails when the rule leaves out a chunk no newer one of its address replaces, or
    keeps two versions of one address."""
    got = behind_newest(versions)
    assert got == behind
    kept = {(ns, uri) for (ns, uri, _v), gone in zip(versions, got, strict=True) if not gone}
    assert kept == {(ns, uri) for ns, uri, _v in versions}  # no address loses every chunk


@pytest.mark.asyncio
async def test_without_the_postgres_authority_no_head_is_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ClickHouse authority decides from the hits alone: the older version of an
    address is stale, and Postgres is not asked."""

    async def never(*a: Any) -> Any:
        raise AssertionError("no Postgres read without its authority")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg_documents, "serving", never)
    assert await pg_serving.stale("o", [_hit("n", "a.md", 9, 9)]) == [False]
    assert await pg_serving.stale("o", []) == []
    page = [_hit("n", "a.md", 1, 10), _hit("n", "a.md", 2, 20, idx=1), _hit("n2", "a.md", 1, 10)]
    assert await pg_serving.stale("o", page) == [True, False, False]


@pytest.mark.asyncio
@pytest.mark.parametrize(("page", "fetched"), [(2, [2, 4]), (4, [4])])
async def test_under_clickhouse_a_full_page_that_held_both_versions_is_fetched_once_more(
    monkeypatch: pytest.MonkeyPatch, page: int, fetched: list[int]
) -> None:
    """Both versions of an address rank while its write is between its chunks and their
    retirement: the page keeps the newer, and a full one is fetched once more, twice as
    deep, since a served hit may rank past the one left out."""
    ranked = [_hit("n", "a.md", 1, 10), _hit("n", "a.md", 2, 20), _hit("n", "b.md", 1, 1)]
    asked: list[int] = []

    async def fetch(k: int) -> list[ChunkHit]:
        asked.append(k)
        return ranked[:k]

    monkeypatch.setattr(pg, "enabled", lambda: False)
    kept, dropped = await pg_serving.served_search("o", fetch, page)
    assert dropped == 1 and kept == ranked[1:]
    assert asked == fetched


@pytest.mark.asyncio
async def test_under_clickhouse_a_page_of_one_version_an_address_is_fetched_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No write in flight: the page is served as it ranked, full or not, from one fetch."""
    ranked = [_hit("n", "a.md", 2, 20), _hit("n", "a.md", 2, 20, idx=1), _hit("n", "b.md", 1, 1)]
    asked: list[int] = []

    async def fetch(k: int) -> list[ChunkHit]:
        asked.append(k)
        return ranked[:k]

    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await pg_serving.served_search("o", fetch, 3) == (ranked, 0)
    assert asked == [3]


@pytest.mark.asyncio
async def test_under_clickhouse_a_newer_version_in_a_wider_pool_takes_no_address_off_the_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fused search's legs fetch wider than its page, and a search of a namespace with
    assigned sources judges the page and the legs' pools together. The newer version of an
    address ranks in a pool and not on the page: the page keeps its hit of the address,
    and the pools, which rank the checked copies, keep the newer version alone. Fails
    when the page loses the address, or a pool keeps both versions."""
    from server.knowledge.app import search_legs
    from server.knowledge.app.search import HybridSearchQuery

    old, new, other = _hit("n", "a.md", 1, 10), _hit("n", "a.md", 2, 20), _hit("n", "b.md", 1, 1)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    legs = search_legs.LegPools(
        HybridSearchQuery("o", ("n",), "fake", [1.0], 2),
        {"semantic": [old, other, new], "lexical": [old]},
        2,
        _WEIGHTS,
        60.0,
    )
    pools, page = await legs.serving([old, other])
    assert page == [old, other]
    assert pools == {"semantic": [other, new], "lexical": []}


@pytest.mark.asyncio
async def test_under_clickhouse_a_search_ordered_by_date_keeps_every_live_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A search ordered by date answers a document at its row dated latest, which the
    version written first can hold, and a later page takes any live version at or before
    its position as that answer. The rule leaves such a search alone: one fetch, nothing
    left out, and the page and the pool of a namespace with assigned sources keep the
    row dated latest. Fails when the version written first is left out for the one
    written last."""
    from server.knowledge.app import search_legs
    from server.knowledge.app.search import HybridSearchQuery

    # In date order: the version written first is dated latest.
    first, other, last = _hit("n", "a.md", 1, 10), _hit("n", "b.md", 1, 1), _hit("n", "a.md", 2, 20)
    ranked = [first, other, last]
    asked: list[int] = []

    async def fetch(k: int) -> list[ChunkHit]:
        asked.append(k)
        return ranked[:k]

    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await pg_serving.served_search("o", fetch, 3, by_date=True) == (ranked, 0)
    assert asked == [3]
    legs = search_legs.LegPools(
        HybridSearchQuery("o", ("n",), "fake", [1.0], 3, recent=True),
        {"recent": ranked},
        3,
        _WEIGHTS,
        60.0,
    )
    pools, page = await legs.serving(ranked)
    assert page == ranked
    assert pools == {"recent": [first, other]}  # one hit a chunk position, the first in order


@pytest.mark.asyncio
async def test_one_read_of_the_heads_judges_a_page_and_its_wider_pools(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority a hit is served or not whatever list holds it, so the
    page and the pools take one read of the heads between them."""
    from server.knowledge.app import search_legs
    from server.knowledge.app.search import HybridSearchQuery

    asked: list[list[tuple[str, str]]] = []

    async def heads(org: str, sources: list[tuple[str, str]]) -> dict[Any, Serving]:
        asked.append(list(sources))
        return {("n", "a.md"): _HEAD}

    old, new, other = _hit("n", "a.md", 2, 20), _hit("n", "a.md", 3, 30), _hit("n", "b.md", 1, 1)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    legs = search_legs.LegPools(
        HybridSearchQuery("o", ("n",), "fake", [1.0], 2),
        {"semantic": [old, other, new], "lexical": [old]},
        2,
        _WEIGHTS,
        60.0,
    )
    pools, page = await legs.serving([old, other])
    assert len(asked) == 1
    assert page == [other]
    assert pools == {"semantic": [other, new], "lexical": []}


@pytest.mark.asyncio
async def test_one_read_judges_a_page_across_namespaces(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[list[tuple[str, str]]] = []

    async def heads(org: str, sources: list[tuple[str, str]]) -> dict[Any, Serving]:
        asked.append(list(sources))
        return {("n1", "a.md"): _HEAD, ("n2", "a.md"): _HEAD._replace(deleted=True)}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    refs = [
        _hit("n1", "a.md", 3, 30),
        _hit("n2", "a.md", 3, 30),
        _hit("n1", "b.md", 1, 1),  # no head
    ]
    assert await pg_serving.stale("o", refs) == [False, True, False]
    assert len(asked) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("page", "deeper"), [(2, True), (4, False)])
async def test_a_full_page_with_stale_hits_is_fetched_once_more_twice_as_deep(
    monkeypatch: pytest.MonkeyPatch, page: int, deeper: bool
) -> None:
    """A page of `k` that held a stale hit may have more served ones past it; a shorter
    one holds all there is."""
    ranked = [_hit("n", "a.md", 2, 20), _hit("n", "a.md", 3, 30), _hit("n", "b.md", 1, 1)]
    fetched: list[int] = []

    async def fetch(k: int) -> list[ChunkHit]:
        fetched.append(k)
        return ranked[:k]

    async def heads(org: str, sources: Any) -> dict[Any, Serving]:
        return {("n", "a.md"): _HEAD}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    kept, dropped = await pg_serving.served_search("o", fetch, page)
    assert dropped == 1 and kept == ranked[1:]
    assert fetched == ([page, page * 2] if deeper else [page])


@pytest.mark.asyncio
async def test_a_source_with_no_head_keeps_one_hit_per_chunk_and_the_page_refills(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every version of a source written before heads is served: the best ranked of a
    chunk's versions stands for it, and the one left out counts toward the refill (it is
    not stale)."""
    ranked = [
        ChunkHit("n", "a.md", 0, "newer", [], 0.1, revision=2, doc_version=20),
        ChunkHit("n", "a.md", 0, "older", [], 0.2, revision=1, doc_version=10),
        ChunkHit("n", "b.md", 0, "other", [], 0.3, revision=1, doc_version=1),
    ]
    fetched: list[int] = []

    async def fetch(k: int) -> list[ChunkHit]:
        fetched.append(k)
        return ranked[:k]

    async def heads(org: str, sources: Any) -> dict[Any, Serving]:
        return {}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    kept, dropped = await pg_serving.served_search("o", fetch, 2)
    assert [h.content for h in kept] == ["newer", "other"] and dropped == 0
    assert fetched == [2, 4]


@pytest.mark.asyncio
@pytest.mark.parametrize("postgres", [True, False])
@pytest.mark.parametrize("mode", ["semantic", "hybrid"])
async def test_a_search_leaves_out_the_stale_version_and_counts_it(
    monkeypatch: pytest.MonkeyPatch, mode: str, postgres: bool
) -> None:
    """Two versions of a source read as live (the older one's retirement owed): the
    page shows the head's under the Postgres authority and the newer one under the
    ClickHouse authority, and `stale_dropped` counts the other. In hybrid mode the legs
    are fused first: merged into one candidate the two versions would be judged as the
    stale one (the leg lists it last), and the served chunk would be lost."""
    from server.core import ch as ch_mod
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app import bm25, search
    from server.knowledge.app import knowledge_search as ks

    class _Embedder:
        model_name = "m"

        async def embed(self, text: str) -> list[float]:
            return [1.0]

    hits = [
        ChunkHit("n", "a.md", 0, "new text", [], distance=0.1, revision=3, doc_version=30),
        ChunkHit("n", "a.md", 0, "old text", [], distance=0.2, revision=2, doc_version=20),
        ChunkHit("n", "b.md", 0, "other", [], distance=0.3, revision=1, doc_version=1),
    ]

    async def legs(q: Any) -> list[ChunkHit]:
        return hits[: q.top_k]

    async def no_hits(q: Any) -> list[ChunkHit]:
        return []

    async def stats(*a: Any, **kw: Any) -> tuple[float, list[float]]:
        return 1.0, [1.0]

    async def first(input: Any, namespaces: list[str], run: Any, **_kw: Any) -> Any:
        return await run(namespaces)

    async def named(org: str, namespace: str, names: list[str]) -> list[str]:
        return ["n"]

    async def heads(org: str, sources: Any) -> dict[Any, Serving]:
        assert postgres, "no Postgres read without its authority"
        return {("n", "a.md"): _HEAD}

    monkeypatch.setattr(ks, "get_embedder", _Embedder)
    monkeypatch.setattr(search, "hybrid_search", legs)
    monkeypatch.setattr(search, "lexical_search", no_hits)
    monkeypatch.setattr(search, "keys_search", no_hits)
    monkeypatch.setattr(bm25, "lexical_stats", stats)
    monkeypatch.setattr(ch_mod, "get_client", lambda: None)
    monkeypatch.setattr(ks, "_search_private_first", first)
    monkeypatch.setattr(ks, "readable_namespaces", named)
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(pg_documents, "serving", heads)
    out = await ks.handle_knowledge_search(
        KnowledgeSearchInput(
            org="o", namespace="n", namespaces=["n"], query="text", search_mode=mode
        )
    )
    assert [r.content for r in out.results] == ["new text", "other"]
    assert out.stale_dropped == 1


def test_fusion_keeps_two_versions_of_a_chunk_apart_for_the_check() -> None:
    """The stale and the served version of one chunk are two candidates under either
    authority: merged, the page would show one version's text under the other's identity,
    and the check would judge a hit that is neither."""
    from server.knowledge.app.search import fuse_rrf

    old = ChunkHit("n", "a.md", 0, "old", [], distance=0.1, revision=2, doc_version=20)
    new = ChunkHit("n", "a.md", 0, "new", [], distance=0.2, revision=3, doc_version=30)
    fused = fuse_rrf(
        {"semantic": [old, new], "lexical": [new, old]}, top_k=5, weights=_WEIGHTS, k=60.0
    )
    assert sorted((h.content, h.doc_version) for h in fused) == [("new", 30), ("old", 20)]


@pytest.mark.asyncio
async def test_a_search_serves_one_hit_per_chunk_of_a_source_with_no_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source written before heads serves every version ClickHouse holds: the page shows
    one hit per chunk, the best ranked."""
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app import knowledge_search as ks
    from server.knowledge.app import search

    class _Embedder:
        model_name = "m"

        async def embed(self, text: str) -> list[float]:
            return [1.0]

    hits = [
        ChunkHit("n", "a.md", 0, "newer", [], distance=0.1, revision=2, doc_version=20),
        ChunkHit("n", "a.md", 0, "older", [], distance=0.2, revision=1, doc_version=10),
    ]

    async def legs(q: Any) -> list[ChunkHit]:
        return hits[: q.top_k]

    async def first(input: Any, namespaces: list[str], run: Any, **_kw: Any) -> Any:
        return await run(namespaces)

    async def named(org: str, namespace: str, names: list[str]) -> list[str]:
        return ["n"]

    async def heads(org: str, sources: Any) -> dict[Any, Serving]:
        return {}

    monkeypatch.setattr(ks, "get_embedder", _Embedder)
    monkeypatch.setattr(search, "hybrid_search", legs)
    monkeypatch.setattr(ks, "_search_private_first", first)
    monkeypatch.setattr(ks, "readable_namespaces", named)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    out = await ks.handle_knowledge_search(
        KnowledgeSearchInput(
            org="o", namespace="n", namespaces=["n"], query="text", search_mode="semantic"
        )
    )
    assert [r.content for r in out.results] == ["newer"] and out.stale_dropped == 0


@pytest.mark.asyncio
async def test_an_outline_and_a_documents_chunks_show_the_heads_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.api.models_knowledge import KnowledgeOutlineInput
    from server.knowledge.app import document_reads
    from server.knowledge.store import chunks as knowledge_repo
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store.chunks import ChunkRow

    def row(idx: int, text: str, revision: int, version: int) -> ChunkRow:
        return ChunkRow(
            org="o",
            namespace="n",
            source_uri="a.md",
            chunk_idx=idx,
            content=text,
            chunk_metadata=f'{{"section_path": ["S"], "revision": {revision}}}',
            ingested_at=datetime(2026, 1, 1),
            embedding_model="m",
            created_at=datetime(2026, 1, 1),
            doc_version=version,
        )

    rows = [row(0, "old", 2, 20), row(0, "new", 3, 30), row(1, "pending", 4, 40)]

    async def listed(*a: Any, **kw: Any) -> list[ChunkRow]:
        return rows

    async def doc(*a: Any, **kw: Any) -> Any:
        return documents_repo.DocumentRow(
            org="o",
            namespace="n",
            source_uri="a.md",
            doc_id="d",
            content="new",
            version=31,
            revision=3,
            ingested_at=datetime(2026, 1, 1),
        )

    async def heads(org: str, sources: Any) -> dict[Any, Serving]:
        return {("n", "a.md"): _HEAD}

    class _Embedder:
        model_name = "m"

    monkeypatch.setattr(document_reads, "get_embedder", _Embedder)
    monkeypatch.setattr(knowledge_repo, "list_for_doc", listed)
    monkeypatch.setattr(documents_repo, "get_one", doc)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", heads)
    out = await document_reads.handle_knowledge_outline(
        KnowledgeOutlineInput(org="o", namespace="n", source_uri="a.md", section_path=["S"])
    )
    assert out.chunk_count == 1 and out.section_content == "new"
    chunks = await document_reads.document_chunks("o", "n", "a.md")
    assert [c.text for c in chunks] == ["new"]


@pytest.mark.asyncio
async def test_under_clickhouse_an_outline_and_a_documents_chunks_show_the_newest_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A document being replaced lists the chunks of both versions: the outline and the
    chunks a synthesis reads hold the newer one's, at every position."""
    from server.knowledge.api.models_knowledge import KnowledgeOutlineInput
    from server.knowledge.app import document_reads
    from server.knowledge.store import chunks as knowledge_repo
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store.chunks import ChunkRow

    def row(idx: int, text: str, version: int) -> ChunkRow:
        return ChunkRow(
            org="o",
            namespace="n",
            source_uri="a.md",
            chunk_idx=idx,
            content=text,
            chunk_metadata='{"section_path": ["S"]}',
            ingested_at=datetime(2026, 1, 1),
            embedding_model="m",
            created_at=datetime(2026, 1, 1),
            doc_version=version,
        )

    rows = [row(0, "old", 20), row(0, "new", 30), row(1, "old tail", 20), row(1, "new tail", 30)]

    async def listed(*a: Any, **kw: Any) -> list[ChunkRow]:
        return rows

    async def doc(*a: Any, **kw: Any) -> Any:
        return documents_repo.DocumentRow(
            org="o",
            namespace="n",
            source_uri="a.md",
            doc_id="d",
            content="new",
            version=30,
            revision=3,
            ingested_at=datetime(2026, 1, 1),
        )

    async def not_hidden(*a: Any, **kw: Any) -> bool:
        return False

    class _Embedder:
        model_name = "m"

    monkeypatch.setattr(document_reads, "get_embedder", _Embedder)
    monkeypatch.setattr(document_reads.copy_freshness, "hidden", not_hidden)
    monkeypatch.setattr(knowledge_repo, "list_for_doc", listed)
    monkeypatch.setattr(documents_repo, "get_one", doc)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    out = await document_reads.handle_knowledge_outline(
        KnowledgeOutlineInput(org="o", namespace="n", source_uri="a.md", section_path=["S"])
    )
    assert out.chunk_count == 2 and "old" not in out.section_content
    chunks = await document_reads.document_chunks("o", "n", "a.md")
    assert [c.text for c in chunks] == ["new", "new tail"]


@pytest.mark.asyncio
@pytest.mark.parametrize("postgres", [True, False])
async def test_a_memory_stack_serves_only_the_heads_version(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """`memory.stack` reads chunks itself: its knowledge section takes the same check
    and refill as a search, the head's under the Postgres authority and the newest
    ranked version's under the ClickHouse authority."""
    from server.knowledge.app import search
    from server.knowledge.app.source_access import ReadPlan
    from server.memory.api.models_lifecycle import MemoryStackInput
    from server.memory.app import stack, stack_knowledge

    class _Embedder:
        model_name = "m"

        async def embed(self, _text: str) -> list[float]:
            return [0.0]

    ranked = [
        ChunkHit("ns", "a.md", 0, "old text", [], distance=0.1, revision=2, doc_version=20),
        ChunkHit("ns", "a.md", 0, "new text", [], distance=0.2, revision=3, doc_version=30),
        ChunkHit("ns", "b.md", 0, "other", [], distance=0.3, revision=1, doc_version=1),
    ]
    asked: list[int] = []

    async def legs(q: Any) -> list[ChunkHit]:
        asked.append(q.top_k)
        return ranked[: q.top_k]

    async def heads(org: str, sources: Any) -> dict[Any, Serving]:
        assert postgres, "no Postgres read without its authority"
        return {("ns", "a.md"): _HEAD}

    monkeypatch.setattr("server.embedding.get_embedder", lambda: _Embedder())
    monkeypatch.setattr(search, "hybrid_search", legs)
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(pg_documents, "serving", heads)
    fill = stack._StackFill(budget=10_000)
    knowledge_input = MemoryStackInput(
        org="o", namespace="ns", agent="a", include_knowledge=True, knowledge_top_k=2
    )
    knowledge = await stack_knowledge.collect(
        knowledge_input.org,
        knowledge_input.namespace,
        knowledge_input.agent,
        "text",
        int(knowledge_input.knowledge_top_k),
        ReadPlan(knowledge_input.org),
    )
    fill = stack._render(fill, knowledge.hits)
    assert [e.value for e in fill.entries] == ["new text", "other"]
    assert asked[:2] == [2, 4]  # the page of two held a stale hit: fetched again, deeper


@pytest.mark.asyncio
async def test_a_read_that_cannot_reach_the_heads_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Postgres unreachable: a search and an outline answer 503 POSTGRES_UNAVAILABLE
    rather than serve chunks they cannot check."""
    from server.knowledge.api.models_knowledge import KnowledgeOutlineInput, KnowledgeSearchInput
    from server.knowledge.app import document_reads, search
    from server.knowledge.app import knowledge_search as ks
    from server.knowledge.store import chunks as knowledge_repo
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store.chunks import ChunkRow

    class _Embedder:
        model_name = "m"

        async def embed(self, text: str) -> list[float]:
            return [1.0]

    async def legs(q: Any) -> list[ChunkHit]:
        return [_hit("n", "a.md", 3, 30)]

    async def first(input: Any, namespaces: list[str], run: Any, **_kw: Any) -> Any:
        return await run(namespaces)

    async def named(org: str, namespace: str, names: list[str]) -> list[str]:
        return ["n"]

    async def down(org: str, sources: Any) -> dict[Any, Serving]:
        raise pg.PostgresUnavailableError("connection refused")

    async def listed(*a: Any, **kw: Any) -> list[ChunkRow]:
        return [
            ChunkRow(
                org="o",
                namespace="n",
                source_uri="a.md",
                chunk_idx=0,
                content="text",
                ingested_at=datetime(2026, 1, 1),
                embedding_model="m",
                created_at=datetime(2026, 1, 1),
                doc_version=30,
            )
        ]

    async def doc(*a: Any, **kw: Any) -> Any:
        return documents_repo.DocumentRow(
            org="o",
            namespace="n",
            source_uri="a.md",
            doc_id="d",
            content="text",
            version=30,
            revision=3,
            ingested_at=datetime(2026, 1, 1),
        )

    monkeypatch.setattr(ks, "get_embedder", _Embedder)
    monkeypatch.setattr(document_reads, "get_embedder", _Embedder)
    monkeypatch.setattr(search, "hybrid_search", legs)
    monkeypatch.setattr(ks, "_search_private_first", first)
    monkeypatch.setattr(ks, "readable_namespaces", named)
    monkeypatch.setattr(knowledge_repo, "list_for_doc", listed)
    monkeypatch.setattr(documents_repo, "get_one", doc)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", down)
    with pytest.raises(pg.PostgresUnavailableError) as searched:
        await ks.handle_knowledge_search(
            KnowledgeSearchInput(
                org="o", namespace="n", namespaces=["n"], query="text", search_mode="semantic"
            )
        )
    assert (searched.value.code, searched.value.status_code) == ("POSTGRES_UNAVAILABLE", 503)
    with pytest.raises(pg.PostgresUnavailableError):
        await document_reads.handle_knowledge_outline(
            KnowledgeOutlineInput(org="o", namespace="n", source_uri="a.md")
        )


@pytest.mark.asyncio
async def test_the_chunks_synthesize_reads_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """`document_chunks`, which knowledge.synthesize and `loom decisions extract` read,
    raises the heads read's 503 rather than return chunks it could not check."""
    from server.knowledge.app import document_reads
    from server.knowledge.store import chunks as knowledge_repo
    from server.knowledge.store.chunks import ChunkRow

    class _Embedder:
        model_name = "m"

    async def listed(*a: Any, **kw: Any) -> list[ChunkRow]:
        return [
            ChunkRow(
                org="o",
                namespace="n",
                source_uri="a.md",
                chunk_idx=0,
                content="text",
                ingested_at=datetime(2026, 1, 1),
                embedding_model="m",
                created_at=datetime(2026, 1, 1),
                doc_version=30,
            )
        ]

    async def down(org: str, sources: Any) -> dict[Any, Serving]:
        raise pg.PostgresUnavailableError("connection refused")

    monkeypatch.setattr(document_reads, "get_embedder", _Embedder)
    monkeypatch.setattr(knowledge_repo, "list_for_doc", listed)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "serving", down)
    with pytest.raises(pg.PostgresUnavailableError):
        await document_reads.document_chunks("o", "n", "a.md")


@pytest.mark.parametrize(
    ("head", "revision", "served"),
    [
        (None, 2, True),  # no head: written before heads, ClickHouse says
        (Serving(True, 3, None, None), 3, False),  # a deleted head serves no row
        (_HEAD, 2, False),  # a row of an older revision is behind the head
        (_HEAD, 3, True),  # the head's own revision
        (_HEAD, 0, True),  # a row no write numbered
    ],
)
def test_serves_document_follows_the_heads_revision(
    head: Serving | None, revision: int, served: bool
) -> None:
    assert serves_document(head, revision) is served
