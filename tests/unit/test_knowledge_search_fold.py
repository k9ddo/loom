"""What a knowledge search serves of the copies among its hits: each passage once with
its other copies as `alternates` (`dedupe`), nothing the caller has seen (`exclude`),
one hit per document (`collapse_documents`), and the rows asked for so the page fills."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from server.core.evidence import SyncedFrom, hit_ref
from server.knowledge.api.models_knowledge import (
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    _SearchHit,
)
from server.knowledge.app import hit_copies, knowledge_search
from server.knowledge.domain.lifecycle import LifecycleMap
from server.observability import metrics

LINK = "https://wiki.example.com/handbook/deploys"


def _input(**fields: Any) -> KnowledgeSearchInput:
    return KnowledgeSearchInput.model_validate(
        {"org": "acme", "namespace": "team", "query": "q", **fields}
    )


def _hit(
    uri: str,
    content: str,
    *,
    chunk: int = 0,
    namespace: str = "team",
    link: str | None = None,
    source: str = "",
    modified: str | None = None,
    created: str | None = "2026-01-01T00:00:00Z",
) -> _SearchHit:
    return _SearchHit(
        source_uri=uri,
        chunk_idx=chunk,
        content=content,
        tags=[],
        distance=0.1,
        similarity=0.9,
        namespace=namespace,
        title=uri.title(),
        source_link=link,
        synced_from=SyncedFrom(name=source) if source else None,
        source_modified_at=modified,
        created_at=created,
        ref=hit_ref(namespace, uri, chunk, 1),
    )


def _serve(
    hits: list[_SearchHit],
    *,
    replaced: dict[tuple[str, str], tuple[str, str]] | None = None,
    lifecycles: LifecycleMap | None = None,
    **fields: Any,
) -> tuple[list[_SearchHit], dict[str, int]]:
    served, folded = hit_copies.serve(
        _input(**fields), hits, replaced=replaced or {}, lifecycles=lifecycles
    )
    return served, dict(folded)


def _uris(hits: list[_SearchHit]) -> list[str]:
    return [h.source_uri for h in hits]


def test_one_passage_in_two_sources_is_one_hit_naming_the_other() -> None:
    # Fails when a copy is served as its own hit, or the hit does not say where else the
    # passage lives.
    copy = _hit("mirror", "Deploys run on Tuesdays.", namespace="shared", source="drive")
    served, folded = _serve(
        [_hit("handbook", "Deploys run on Tuesdays."), _hit("faq", "Other text."), copy],
        dedupe=True,
    )
    assert _uris(served) == ["handbook", "faq"]
    assert folded == {"same_text": 1}
    [alt] = served[0].alternates
    assert alt.model_dump() == {
        "ref": copy.ref,
        "namespace": "shared",
        "source_uri": "mirror",
        "title": "Mirror",
        "synced_from": copy.synced_from.model_dump() if copy.synced_from else None,
        "why": "same_text",
    }


def test_without_dedupe_both_copies_are_served() -> None:
    hits = [_hit("a", "same"), _hit("b", "same")]
    served, folded = _serve(hits, dedupe=False)
    assert _uris(served) == ["a", "b"]
    assert folded == {}
    assert all(not h.alternates for h in served)


def test_one_link_at_one_chunk_folds_and_the_link_form_is_compared() -> None:
    served, folded = _serve(
        [_hit("a", "one wording", link=LINK), _hit("b", "another", link=LINK.upper() + "/#x")],
        dedupe=True,
    )
    # The upper-cased path is another page: only the host compares without case.
    assert folded == {}
    served, folded = _serve(
        [
            _hit("a", "one wording", link=LINK),
            _hit("b", "another", link="HTTPS://Wiki.Example.COM/handbook/deploys/#x"),
        ],
        dedupe=True,
    )
    assert _uris(served) == ["a"]
    assert folded == {"same_link": 1}


def test_the_replacement_is_kept_in_the_old_documents_place() -> None:
    # Fails when the replaced document outranks the one that replaces it.
    served, folded = _serve(
        [_hit("old", "Old steps."), _hit("other", "Other."), _hit("new", "New steps.")],
        replaced={("team", "old"): ("team", "new")},
        dedupe=True,
    )
    assert _uris(served) == ["new", "other"]
    assert [(a.source_uri, a.why) for a in served[0].alternates] == [("old", "replaced")]
    assert folded == {"replaced": 1}


def test_the_kept_copy_is_the_one_of_the_higher_graded_source() -> None:
    grades = LifecycleMap(authorities={("team", "wiki"): "primary"})
    served, _ = _serve(
        [_hit("chat", "Same."), _hit("page", "Same.", source="wiki")],
        lifecycles=grades,
        dedupe=True,
    )
    assert _uris(served) == ["page"]
    assert [a.source_uri for a in served[0].alternates] == ["chat"]


def test_the_kept_copy_is_the_fresher_at_its_source() -> None:
    served, _ = _serve(
        [
            _hit("first", "Same.", modified="2026-01-01T00:00:00Z"),
            _hit("second", "Same.", modified="2026-03-01T00:00:00Z"),
        ],
        dedupe=True,
    )
    assert _uris(served) == ["second"]


def test_in_an_order_by_date_the_first_copy_stays_and_nothing_is_replaced() -> None:
    # Fails when a recent page is reordered by grade or freshness, which would move its
    # cursor, or when the replaced rule folds a newer document into an older one.
    served, folded = _serve(
        [
            _hit("newest", "Same.", modified="2026-01-01T00:00:00Z"),
            _hit("old", "Other."),
            _hit("older", "Same.", modified="2026-03-01T00:00:00Z"),
        ],
        replaced={("team", "old"): ("team", "newest")},
        dedupe=True,
        order="recent",
    )
    assert _uris(served) == ["newest", "old"]
    assert folded == {"same_text": 1}


def test_a_hit_that_takes_no_part_is_no_copy() -> None:
    hits = [_hit("a", "Same.", created=None), _hit("b", "Same.")]
    served, folded = hit_copies.serve(
        _input(dedupe=True),
        hits,
        replaced={},
        lifecycles=None,
        takes_part=lambda h: h.created_at is not None,
    )
    assert _uris(served) == ["a", "b"]
    assert folded == {}


def test_a_seen_hit_and_a_seen_copy_do_not_come_back() -> None:
    # Fails when a caller who read a copy is served the same passage at another address.
    hits = [_hit("a", "Same."), _hit("b", "Same."), _hit("c", "Other."), _hit("d", "Third.")]
    seen = [hit_ref("team", "b", 0, 1), hit_ref("team", "d", 0, 1)]
    served, folded = _serve(hits, dedupe=True, exclude=seen)
    assert _uris(served) == ["c"]
    assert folded == {"same_text": 1}


def test_exclude_without_dedupe_drops_only_the_seen_hit() -> None:
    hits = [_hit("a", "Same."), _hit("b", "Same.")]
    served, _ = _serve(hits, exclude=[hit_ref("team", "b", 0, 1), "not-a-ref"])
    assert _uris(served) == ["a"]


def test_one_hit_per_document_counts_the_rest_on_it() -> None:
    hits = [
        _hit("a", "one", chunk=0),
        _hit("b", "two"),
        _hit("a", "three", chunk=2),
        _hit("a", "four", chunk=1, namespace="other"),
    ]
    hits[0].siblings_folded = 1  # from collapse_sections
    served, folded = _serve(hits, collapse_documents=True)
    assert [(h.namespace, h.source_uri, h.siblings_folded) for h in served] == [
        ("team", "a", 2),
        ("team", "b", 0),
        ("other", "a", 0),
    ]
    assert folded == {}


def test_each_fold_and_collapse_is_counted_by_why(monkeypatch: pytest.MonkeyPatch) -> None:
    counted: list[tuple[str, int]] = []
    monkeypatch.setattr(metrics, "record_search_collapsed", lambda r, n: counted.append((r, n)))
    hits = [_hit("a", "Same."), _hit("b", "Same."), _hit("c", "one"), _hit("c", "two", chunk=1)]
    _serve(hits, dedupe=True, collapse_documents=True)
    assert sorted(counted) == [("document", 1), ("same_text", 1)]


def test_the_page_fills_when_every_passage_has_two_copies() -> None:
    # Three copies of each of top_k passages fit in the rows the legs are asked for.
    top_k = 4
    asked = _input(top_k=top_k, dedupe=True)
    rows = knowledge_search.page_rows(asked, 0)
    hits = [
        _hit(f"doc-{i}-{c}", f"passage {i}", namespace=f"ns-{c}")
        for i in range(top_k)
        for c in range(3)
    ][:rows]
    served, folded = _serve(hits, dedupe=True)
    assert len(served) == top_k
    assert all(len(h.alternates) == 2 for h in served)
    assert folded == {"same_text": 2 * top_k}


@pytest.mark.parametrize(
    ("fields", "pool", "rows"),
    [
        ({}, 0, 5),
        ({}, 40, 40),
        ({"dedupe": True}, 0, 15),
        ({"collapse_documents": True}, 0, 15),
        ({"collapse_sections": True}, 0, 15),
        ({"dedupe": True}, 40, 40),
        ({"exclude": ["doc:a", "doc:b"]}, 0, 17),
        ({"dedupe": True, "exclude": ["doc:a"]}, 40, 41),
        ({"order": "recent", "exclude": ["doc:a"]}, 0, 16),
        (
            {"dedupe": True, "date": "created", "since": "2026-01-01T00:00:00Z", "exclude": ["x"]},
            0,
            31,
        ),
    ],
)
def test_the_legs_are_asked_for_rows_past_what_folds(
    fields: dict[str, Any], pool: int, rows: int
) -> None:
    # Fails when a fold, a collapse or a seen ref can leave the page short.
    asked = _input(top_k=5, **{"collapse_sections": False, **fields})
    assert knowledge_search.page_rows(asked, pool) == rows


def test_an_empty_answer_names_no_folds_and_a_folded_one_counts_them() -> None:
    empty = KnowledgeSearchOutput(results=[], embedding_model="m")
    assert "dedupe_collapsed" not in empty.model_dump()
    folded = KnowledgeSearchOutput(
        results=[], embedding_model="m", dedupe_collapsed={"same_text": 2}
    )
    assert folded.model_dump()["dedupe_collapsed"] == {"same_text": 2}


def test_a_hit_with_no_alternates_names_none() -> None:
    assert "alternates" not in _hit("a", "x").model_dump()


def test_fresh_at_reads_the_source_time_then_the_write_time() -> None:
    hit = _hit("a", "x", modified="not a time")
    hit.ingested_at = datetime(2026, 2, 1, tzinfo=UTC)
    assert hit_copies._fresh_at(hit) == datetime(2026, 2, 1, tzinfo=UTC)
    hit.source_modified_at = "2026-03-01T00:00:00+02:00"
    assert hit_copies._fresh_at(hit) == datetime(2026, 2, 28, 22, tzinfo=UTC)


async def test_a_search_folds_copies_by_what_the_head_read(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fails when the fold runs before the documents are read (the link and the title come
    # from the row), or the answer does not count the folds.
    from tests.unit.test_knowledge_search_evidence import _chunk, _row, _search

    rows = [
        _row("docs/a.md", {}, source_link=LINK),
        _row("docs/b.md", {}, source_link=LINK + "/"),
        _row("docs/c.md", {}),
    ]
    chunks = [_chunk("docs/a.md"), _chunk("docs/b.md", at=5), _chunk("docs/c.md", at=9)]
    out = await _search(monkeypatch, rows, chunks, dedupe=True)
    assert [h.source_uri for h in out.results] == ["docs/a.md", "docs/c.md"]
    [alt] = out.results[0].alternates
    assert (alt.source_uri, alt.title, alt.why) == ("docs/b.md", "Doc docs/b.md", "same_link")
    assert out.dedupe_collapsed == {"same_link": 1}

    out = await _search(monkeypatch, rows, chunks)
    assert [h.source_uri for h in out.results] == ["docs/a.md", "docs/b.md", "docs/c.md"]
    assert "dedupe_collapsed" not in out.model_dump()


async def test_a_search_serves_the_replacement_of_a_replaced_hit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import links_read
    from tests.unit.test_knowledge_search_evidence import _chunk, _row, _search

    asked: list[list[tuple[str, str]]] = []

    async def replaced_among(org: str, docs: list[tuple[str, str]]) -> dict[Any, Any]:
        asked.append(sorted(docs))
        return {("team", "docs/old.md"): ("team", "docs/new.md")}

    monkeypatch.setattr(links_read, "replaced_among", replaced_among)
    rows = [_row("docs/old.md", {}), _row("docs/new.md", {})]
    chunks = [_chunk("docs/old.md"), _chunk("docs/new.md", at=5)]
    out = await _search(monkeypatch, rows, chunks, dedupe=True)
    assert [h.source_uri for h in out.results] == ["docs/new.md"]
    assert [(a.source_uri, a.why) for a in out.results[0].alternates] == [
        ("docs/old.md", "replaced")
    ]
    assert asked == [[("team", "docs/new.md"), ("team", "docs/old.md")]]
    # Ordered by date, the links are not read.
    await _search(monkeypatch, rows, chunks, dedupe=True, order="recent")
    assert len(asked) == 1
