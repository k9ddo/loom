"""Which legs found a fused chunk (`ChunkHit.matched`), the source of a hit's
`matched_by`: each leg that scored it, and nothing for a leg that did not."""

from __future__ import annotations

from typing import cast

from server.knowledge.app.search import ChunkHit, fuse_rrf, one_leg
from server.knowledge.store.source_candidates import Leg
from server.settings.catalog import FUSION_LEGS


def _hit(uri: str, *, lexical: float = 0.0, distance: float = 0.3) -> ChunkHit:
    return ChunkHit("team", uri, 0, f"text of {uri}", [], distance, lexical_score=lexical)


def _fuse(**pools: list[ChunkHit]) -> list[ChunkHit]:
    legs = cast("dict[Leg, list[ChunkHit]]", pools)
    return fuse_rrf(legs, top_k=5, weights=dict.fromkeys(FUSION_LEGS, 1.0), k=60.0)


def _matched(fused: list[ChunkHit]) -> dict[str, tuple[str, ...]]:
    return {h.source_uri: h.matched for h in fused}


def test_lexical_only_membership_matched_by_words() -> None:
    """Fails when a chunk only the lexical leg found claims its meaning matched."""
    fused = _fuse(lexical=[_hit("a", lexical=2.0)])
    assert _matched(fused) == {"a": ("words",)}


def test_semantic_only_membership_matched_by_meaning() -> None:
    """Fails when a chunk only the vector leg found claims its words matched."""
    fused = _fuse(semantic=[_hit("a")])
    assert _matched(fused) == {"a": ("meaning",)}


def test_both_legs_give_both_kinds() -> None:
    """Fails when a chunk both legs found names one of them only, or when a chunk the
    lexical leg returned with no score of its own claims a word match."""
    fused = _fuse(
        semantic=[_hit("a"), _hit("b")],
        lexical=[_hit("a", lexical=1.5), _hit("b", lexical=0.0)],
    )
    assert _matched(fused) == {"a": ("meaning", "words"), "b": ("meaning",)}


def test_the_keys_leg_gives_key() -> None:
    """Fails when a chunk an identifier in the query found does not say so."""
    fused = _fuse(semantic=[_hit("a")], keys=[_hit("a"), _hit("k")])
    assert _matched(fused) == {"a": ("meaning", "key"), "k": ("key",)}


def test_the_literal_leg_gives_literal() -> None:
    """Fails when a chunk only the literal leg found claims another kind, or a chunk it
    found beside the vector leg drops either."""
    fused = _fuse(semantic=[_hit("a")], literal=[_hit("a"), _hit("l")])
    assert _matched(fused) == {"a": ("literal", "meaning"), "l": ("literal",)}


def test_a_single_leg_page_names_its_leg() -> None:
    """Fails when a page served from one leg, unfused, loses what matched, or when a
    leg ordered by date claims a kind."""
    assert [h.matched for h in one_leg("lexical", [_hit("a", lexical=1.0)])] == [("words",)]
    assert [h.matched for h in one_leg("semantic", [_hit("a")])] == [("meaning",)]
    assert [h.matched for h in one_leg("keys", [_hit("a")])] == [("key",)]
    plain = [_hit("a")]
    assert one_leg("recent", plain) is plain and plain[0].matched == ()
