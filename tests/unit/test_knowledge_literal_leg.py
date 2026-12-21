"""The literal leg of `knowledge.search`: when it runs, how its statement filters, what
a failure of it leaves, and how its matches rank first through fusion, the page and the
coverage leg."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, cast

import pytest

from server.identity.app import namespace_visibility
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, _SearchHit
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.app import knowledge_search, lexical_leg, search, search_legs
from server.knowledge.app.knowledge_search import (
    _literal_applied,
    literal_coverage,
    literal_first,
    literal_terms_for,
)
from server.knowledge.app.search import ChunkHit, HybridSearchQuery, fuse_rrf, fused_order
from server.knowledge.store import source_candidates
from server.observability import degradations
from server.settings.catalog import FUSION_LEGS
from tests.fixtures.read_surface import WHOLE_ID_NEEDLE


def _hit(uri: str, *, distance: float = 0.3, lexical: float = 0.0) -> ChunkHit:
    return ChunkHit("team", uri, 0, f"text of {uri}", [], distance, lexical_score=lexical)


def _query(**over: Any) -> HybridSearchQuery:
    base = HybridSearchQuery("acme", ("team",), "fake", [1.0], 5)
    return replace(base, **over)


def _input(**over: Any) -> KnowledgeSearchInput:
    fields = {"org": "acme", "namespace": "team", "query": f"why does {WHOLE_ID_NEEDLE} fail"}
    return KnowledgeSearchInput(**(fields | over))


# ---------------------------------------------------------------- when it runs


def test_the_leg_runs_on_a_hybrid_search_by_relevance_that_asks_for_it() -> None:
    """Fails when the default runs the leg, or when `auto` runs it in one mode, by date or
    beside a `contains` every hit already holds."""
    assert literal_terms_for(_input(literal="auto")) == (WHOLE_ID_NEEDLE,)
    assert literal_terms_for(_input()) == ()
    assert literal_terms_for(_input(literal="auto", search_mode="semantic")) == ()
    assert literal_terms_for(_input(literal="auto", search_mode="lexical")) == ()
    assert literal_terms_for(_input(literal="auto", order="recent")) == ()
    assert literal_terms_for(_input(literal="auto", contains="x")) == ()


async def test_literal_terms_read_every_namespace_in_one_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a close private hit that holds no identifier ends an `all_mine` search
    before the public namespaces, where a document holding one may be, are read."""

    async def visibility(_org: str, _namespaces: list[str]) -> dict[str, str]:
        return {"home": "private", "team": "public", "wiki": "public"}

    async def run(namespaces: list[str]) -> list[tuple[str, list[ChunkHit]]]:
        read.append(namespaces)
        return [(ns, [replace(_hit(f"{ns}.md", distance=0.1), namespace=ns)]) for ns in namespaces]

    monkeypatch.setattr(namespace_visibility, "visibility_map", visibility)
    asked = _input(namespace="home", namespace_scope="all_mine", literal="auto")
    everyone = ["home", "team", "wiki"]
    read: list[list[str]] = []
    await knowledge_search._search_private_first(asked, everyone, run)
    assert read == [["home"]], "without terms a close private hit ends the search"
    read.clear()
    await knowledge_search._search_private_first(asked, everyone, run, literals=(WHOLE_ID_NEEDLE,))
    assert read == [everyone]


@pytest.mark.parametrize(
    ("fields", "served_off"),
    [
        ({"literal": "auto"}, False),
        ({"literal": "auto", "search_mode": "semantic"}, True),
        ({"literal": "auto", "order": "recent"}, True),
        ({}, False),
    ],
)
def test_auto_where_no_leg_runs_is_named_in_applied(
    fields: dict[str, Any], served_off: bool
) -> None:
    """Fails when `auto` sent where no leg can run reads as applied."""
    applied = _literal_applied(_input(**fields))
    assert [(a.field, a.requested, a.served) for a in applied] == (
        [("literal", "auto", "off")] if served_off else []
    )


# ---------------------------------------------------------------- its statement


def test_only_the_leg_s_own_statement_carries_the_literal_or() -> None:
    """Fails when the other legs of a search with literal terms are filtered by them, or
    when the leg's statement splices a term into its text."""
    plain_where, plain_params = search._filters(_query(literals=(WHOLE_ID_NEEDLE,)))
    assert not any(name.startswith("lit") for name in plain_params)
    where, params = search._filters(_query(literals=(WHOLE_ID_NEEDLE,), literal_leg=True))
    assert where[: len(plain_where)] == plain_where and len(where) == len(plain_where) + 1
    assert params["lit0_needle"] == WHOLE_ID_NEEDLE
    assert WHOLE_ID_NEEDLE not in " ".join(where)


def test_the_mirrored_copies_statement_ranks_the_leg_by_distance() -> None:
    """Fails when the passes over mirrored copies refuse the literal leg or order it
    otherwise than the vector leg."""
    where, params = search._filters(_query(literals=(WHOLE_ID_NEEDLE,), literal_leg=True))
    sql, _ = source_candidates.statement(where, params, leg="literal", access_keys=None)
    vector, _ = source_candidates.statement(where, params, leg="semantic", access_keys=None)
    assert sql == vector and "distance ASC" in sql


async def test_no_terms_run_no_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a search without literal terms reads `loom.chunks` once more."""

    async def scan(*_a: Any) -> list[ChunkHit]:
        raise AssertionError("no statement without terms")

    monkeypatch.setattr(search, "_scan", scan)
    assert await search.literal_scan(_query(), ch=object()) == []  # type: ignore[arg-type]


async def test_the_leg_s_scan_is_filtered_to_its_terms(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the leg's scan runs without its own filter."""
    asked: list[HybridSearchQuery] = []

    async def scan(q: HybridSearchQuery, _ch: Any) -> list[ChunkHit]:
        asked.append(q)
        return [_hit("a")]

    monkeypatch.setattr(search, "_scan", scan)
    hits = await search.literal_scan(_query(literals=("parseconfig",)), ch=object())  # type: ignore[arg-type]
    assert [h.source_uri for h in hits] == ["a"]
    assert [q.literal_leg for q in asked] == [True]


async def test_a_failed_leg_is_dropped_and_named(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a literal leg that raised fails the search, or leaves no trace in
    `degraded` and the leg's report."""

    async def scan(*_a: Any) -> list[ChunkHit]:
        raise RuntimeError("the statement failed")

    monkeypatch.setattr(search, "_scan", scan)
    degradations.begin()
    with lexical_leg.reporting() as report:
        hits = await search.literal_scan(_query(literals=("parseconfig",)), ch=object())  # type: ignore[arg-type]
    assert hits == [] and report.literal_dropped
    assert any("literal_dropped" in note for note in degradations.current())


async def test_its_pool_is_there_only_when_terms_ran(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a search without terms fuses an empty literal pool, which the passes over
    mirrored copies would run as a leg, or a search with terms leaves the pool out."""

    async def leg(name: str) -> Any:
        async def run(q: HybridSearchQuery, **_kw: Any) -> list[ChunkHit]:
            return [_hit(name)] if (name != "literal" or q.literals) else []

        return run

    async def stats(_ch: Any, **asked: Any) -> tuple[float, list[float]]:
        return 100.0, [1.0] * len(asked["tokens"])

    for name, attr in [
        ("semantic", "hybrid_search"),
        ("lexical", "lexical_search"),
        ("keys", "keys_search"),
        ("literal", "literal_scan"),
    ]:
        monkeypatch.setattr(search, attr, await leg(name))
    monkeypatch.setattr(knowledge_bm25, "lexical_stats", stats)
    monkeypatch.setattr(search_legs.ch, "get_client", lambda: None)
    worded = _query(tokens=["fail"])
    plain = await search_legs.collect(worded, "hybrid", lexical_weight=1.0)
    assert set(plain.pools) == {"semantic", "lexical", "keys"}
    with_terms = await search_legs.collect(
        replace(worded, literals=("parseconfig",)), "hybrid", lexical_weight=1.0
    )
    assert set(with_terms.pools) == {"semantic", "lexical", "keys", "literal"}
    # A query that is the identifier alone holds no word the lexical leg ranks by.
    alone = await search_legs.collect(
        _query(literals=("parseconfig",)), "hybrid", lexical_weight=1.0
    )
    assert set(alone.pools) == {"semantic", "literal"}


# ---------------------------------------------------------------- how it ranks


def _fuse(**pools: list[ChunkHit]) -> list[ChunkHit]:
    legs = cast("dict[source_candidates.Leg, list[ChunkHit]]", pools)
    return fuse_rrf(legs, top_k=20, weights=dict.fromkeys(FUSION_LEGS, 1.0), k=60.0)


def test_a_literal_match_ranks_first_whatever_its_fused_score() -> None:
    """Fails when a chunk only the literal leg found ranks below a chunk two legs found,
    or loses what matched it."""
    fused = _fuse(
        semantic=[_hit("a"), _hit("b")], lexical=[_hit("a", lexical=2.0)], literal=[_hit("lit")]
    )
    assert [h.source_uri for h in fused] == ["lit", "a", "b"]
    assert {h.source_uri: h.matched for h in fused} == {
        "lit": ("literal",),
        "a": ("meaning", "words"),
        "b": ("meaning",),
    }
    both = _fuse(semantic=[_hit("a"), _hit("b")], literal=[_hit("b")])
    assert [(h.source_uri, h.matched) for h in both] == [
        ("b", ("literal", "meaning")),
        ("a", ("meaning",)),
    ]


def test_without_a_literal_pool_the_fused_order_is_unchanged() -> None:
    """The order without literal terms is score, then distance, then the chunk key:
    fails when the literal key reorders a search that ran no literal leg."""
    semantic = [_hit(f"s{i}", distance=0.1 * i) for i in range(6)]
    lexical = [_hit(f"s{i}", lexical=1.0) for i in (5, 3, 1)] + [_hit("w", lexical=1.0)]
    keyed = [_hit("s4"), _hit("k")]
    fused = _fuse(semantic=semantic, lexical=lexical, keys=keyed)
    oracle = sorted(fused, key=lambda h: (-h.score, h.distance, *search.key_of(h)))
    assert [h.source_uri for h in fused] == [h.source_uri for h in oracle]
    assert all(fused_order(h)[0] for h in fused)  # no hit sorts in the literal group


def _served(uri: str, *matched: str, score: float = 0.5) -> _SearchHit:
    return _SearchHit(
        source_uri=uri,
        chunk_idx=0,
        content=uri,
        tags=[],
        distance=0.5,
        similarity=0.5,
        namespace="team",
        matched_by=list(matched),
        score=score,
    )


def test_the_page_keeps_the_literal_matches_first() -> None:
    """Fails when a reranker's or the noise section's order moves a literal match below
    another hit, or reorders either group."""
    hits = [
        _served("a", "meaning"),
        _served("l1", "literal"),
        _served("b"),
        _served("l2", "literal"),
    ]
    assert [h.source_uri for h in literal_first(hits)] == ["l1", "l2", "a", "b"]
    plain = [_served("a"), _served("b")]
    assert literal_first(plain) is plain


@pytest.mark.parametrize(
    ("passes", "first", "leg"),
    [
        ("ran", ["literal", "meaning"], "first"),
        ("ran", ["meaning"], "none"),
        ("ran", [], "none"),
        ("dropped", ["meaning"], "dropped"),
        ("filter", ["literal"], "filter"),
        (None, ["meaning"], None),
    ],
)
def test_the_documents_leg_names_what_the_literal_did(
    passes: str | None, first: list[str], leg: str | None
) -> None:
    """Fails when the coverage leg claims a literal led an answer it did not lead, or
    hides a leg that failed."""
    assert literal_coverage(passes, first) == leg


def test_a_literal_match_answers_its_query() -> None:
    """Fails when a page of literal matches far from the query's meaning records a miss."""
    far = _served("l", "literal")
    far.similarity = 0.0
    assert knowledge_search.answered([far])
