"""`knowledge.search` under `date: "created"` and under a source filter, without a
ClickHouse server: a document that records no creation time is left out of the page and
counted once in `coverage.trimmed.no_created_at`, on the page past which no later page
reads it again, and the read is twice as deep so the page still fills; a `sources` or
`kinds` that selects no readable source answers an empty page without reading a chunk."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.app import knowledge_search as ks
from server.knowledge.app import search as search_app
from server.knowledge.app import source_filter
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource
from tests.unit.ch_fake import RecordingCH

# The order statement's one-row-per-version cut, which the chunk reads share with no
# other statement.
CUT = "LIMIT 1 BY namespace, source_uri, doc_version\n"
KEYED = "IN {keys:Array(Tuple(String, String, UInt32, UInt64, UInt64))}"
CREATED = datetime(2024, 2, 1, tzinfo=UTC)


def _input(**fields: Any) -> KnowledgeSearchInput:
    base: dict[str, Any] = {
        "org": "acme",
        "namespace": "team",
        "query": "harbour pilot",
        "order": "recent",
        "namespaces": ["team"],
        "coverage": "full",
    }
    return KnowledgeSearchInput(**{**base, **fields})


def _created(**fields: Any) -> KnowledgeSearchInput:
    return _input(date="created", since=datetime(2024, 1, 1, tzinfo=UTC), **fields)


def _row(uri: str, day: int) -> dict[str, Any]:
    """One row of the order statement's answer, in the namespace searched."""
    return {
        "namespace": "team",
        "source_uri": uri,
        "chunk_idx": 0,
        "doc_version": 1,
        "revision": 1,
        "dated_at": f"2024-03-{day:02d} 09:00:00",
    }


def _keyed(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {
            "namespace": ns,
            "source_uri": uri,
            "chunk_idx": idx,
            "doc_version": version,
            "revision": revision,
            "content": f"harbour text of {uri}",
            "context": uri,
            "tags": [],
            "chunk_metadata": json.dumps({"revision": revision}),
            "ingested_at": None,
            "agent": "-",
            "session_id": "-",
            "source_class": "asserted",
        }
        for ns, uri, idx, version, revision in params["keys"]
    ]


class _Embedder:
    model_name = "embed-a"

    async def embed(self, text: str) -> list[float]:
        raise AssertionError("a search ordered by date embedded its query")


def _world(
    monkeypatch: pytest.MonkeyPatch, page: list[dict[str, Any]], *, dated: set[str] = frozenset()
) -> RecordingCH:
    """The handler over a recording ClickHouse whose order statement answers `page`, cut
    to its `page_k`, where the documents of `dated` record a creation time and the others
    none."""

    async def named(org: str, namespace: str, names: list[str]) -> list[str]:
        return list(dict.fromkeys([namespace, *names]))

    async def fill(org: str, hits: list[Any]) -> dict[Any, Any]:
        for hit in hits:
            hit.created_at = CREATED if hit.source_uri in dated else None
        return {}

    async def no_stats(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a search ordered by date read BM25 statistics")

    ch = RecordingCH(strict=False)
    ch.on(CUT, lambda _sql, params: page[: params["page_k"]])
    ch.on(KEYED, _keyed)
    ch.install(monkeypatch)
    monkeypatch.setattr(search_app, "_default_client", lambda: ch)
    monkeypatch.setattr(ks, "get_embedder", _Embedder)
    monkeypatch.setattr(ks, "readable_namespaces", named)
    monkeypatch.setattr(ks.hit_documents, "fill", fill)
    monkeypatch.setattr(knowledge_bm25, "lexical_stats", no_stats)
    monkeypatch.setattr(ks.gaps_app, "record_miss", lambda **_k: None)
    return ch


async def test_an_undated_document_is_left_out_and_counted_once_past_the_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two documents record no creation time: one between the served hits, one past the
    last of them, which the next page reads again. Fails when an undated document is
    served, the one the next page reads is counted on this page too, the one no page
    reads again is not counted, or the read is not twice as deep, so the page of two
    comes back short."""
    page = [_row("new", 9), _row("mid", 7), _row("old", 5), _row("older", 3), _row("oldest", 1)]
    ch = _world(monkeypatch, page, dated={"new", "old", "older"})
    out = await ks.handle_knowledge_search(_created(top_k=2))
    assert [h.source_uri for h in out.results] == ["new", "old"]
    [order] = ch.statements(CUT)
    assert order.params["page_k"] == 2 * 3 * 2
    assert out.next_cursor is not None
    assert out.coverage is not None and out.coverage.trimmed == {"no_created_at": 1}
    # The same search by each document's date reads half as deep and leaves none out.
    ch.calls.clear()
    out = await ks.handle_knowledge_search(_input(top_k=2, since=datetime(2024, 1, 1, tzinfo=UTC)))
    assert [h.source_uri for h in out.results] == ["new", "mid"]
    assert ch.statements(CUT)[0].params["page_k"] == 2 * 3
    assert out.coverage is not None and "no_created_at" not in out.coverage.trimmed


async def test_a_last_page_counts_every_undated_document_it_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the page that ends the listing leaves out an undated document past its
    last hit without counting it."""
    page = [_row("new", 9), _row("mid", 7), _row("old", 5), _row("oldest", 1)]
    _world(monkeypatch, page, dated={"new", "old"})
    out = await ks.handle_knowledge_search(_created(top_k=5))
    assert [h.source_uri for h in out.results] == ["new", "old"]
    assert out.next_cursor is None
    assert out.coverage is not None and out.coverage.trimmed == {"no_created_at": 2}


async def test_a_page_of_undated_documents_alone_counts_them_and_moves_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every row the read returned records no creation time, and the read stopped at its
    limit. Fails when the page counts none of them, though the next page continues past
    every one, or names no next page."""
    page = [_row(f"undated-{day}", day) for day in range(20, 10, -1)]
    _world(monkeypatch, page)
    out = await ks.handle_knowledge_search(_created(top_k=1))
    assert out.results == []
    assert out.next_cursor is not None
    assert out.coverage is not None and out.coverage.trimmed == {"no_created_at": 6}


def _source(name: str, **fields: Any) -> KnowledgeSource:
    return KnowledgeSource(
        org="acme",
        namespace="team",
        name=name,
        kind=fields.pop("kind", "wiki"),
        source_id=f"id-{name}",
        access=fields.pop("access", "namespace"),
        **fields,
    )


@pytest.mark.parametrize(
    "fields",
    [
        {"kinds": ["drive"]},
        {"sources": ["team-wiki"], "kinds": ["drive"]},
        # A mirrored source whose mirror is not known yet holds no copy to keep.
        {"sources": ["unhomed-docs"]},
        {"query": "", "kinds": ["drive"]},
    ],
)
async def test_a_filter_that_selects_no_source_reads_no_chunk(
    monkeypatch: pytest.MonkeyPatch, fields: dict[str, Any]
) -> None:
    """Fails when a `sources` or `kinds` that selects no readable source is refused,
    reads the order statement or a chunk, or answers anything but an empty page."""
    registry = [_source("team-wiki"), _source("unhomed-docs", access=MIRRORED_ACCESS)]

    async def active(org: str, namespaces: list[str], **_k: Any) -> list[KnowledgeSource]:
        return [s for s in registry if s.namespace in namespaces]

    ch = _world(monkeypatch, [_row("new", 9)], dated={"new"})
    monkeypatch.setattr(source_filter.store, "active_sources_in", active)
    out = await ks.handle_knowledge_search(_input(**fields))
    assert out.results == [] and out.next_cursor is None
    assert ch.statements(CUT) == [] and ch.statements(KEYED) == []
