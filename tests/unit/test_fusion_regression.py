"""The weighted reciprocal-rank fusion of a document search's legs: under the default
weights and k it ranks every pool exactly as the fusion of fixed weights did, and a
leg's weight and the fusion's k scale its terms as set."""

from __future__ import annotations

import dataclasses
import math
import random

import pytest

from server.knowledge.app import search, search_legs
from server.knowledge.app.search import ChunkHit, fuse_rrf, fused_order, key_of
from server.knowledge.store import source_candidates
from server.settings import settings
from server.settings.catalog import FUSION_LEGS

_DEFAULTS = dict.fromkeys(FUSION_LEGS, 1.0)


def _fixed_fusion(
    semantic: list[ChunkHit],
    lexical: list[ChunkHit],
    *,
    top_k: int,
    w_lex: float = 1.0,
    keyed: list[ChunkHit] | None = None,
    literal: list[ChunkHit] | None = None,
) -> list[ChunkHit]:
    """The fusion with every weight 1 but the lexical leg's and k = 60, as it ranked
    before its weights were settings: the oracle the default weights must reproduce."""
    keyed, literal = keyed or [], literal or []
    by_key: dict[source_candidates.VersionKey, ChunkHit] = {}
    for h in [*semantic, *lexical, *keyed, *literal]:
        key = key_of(h)
        prev = by_key.get(key)
        if prev is None:
            by_key[key] = h
        else:
            by_key[key] = dataclasses.replace(
                prev if h.unread else h,
                distance=min(prev.distance, h.distance),
                section_path=prev.section_path or h.section_path,
                lexical_score=max(prev.lexical_score, h.lexical_score),
                ingested_at=prev.ingested_at or h.ingested_at,
                keys_matched=prev.keys_matched or h.keys_matched,
            )

    def rank(leg: list[ChunkHit]) -> dict[source_candidates.VersionKey, int]:
        return {key_of(h): r + 1 for r, h in enumerate(leg)}

    sem_rank, lex_rank, key_rank, lit_rank = (
        rank(semantic),
        rank(lexical),
        rank(keyed),
        rank(literal),
    )
    fused: list[ChunkHit] = []
    for key, h in by_key.items():
        score = 0.0
        matched: list[str] = []
        if key in lit_rank:
            score += 1.0 / (60.0 + lit_rank[key])
            matched.append("literal")
        if key in sem_rank:
            score += 1.0 / (60.0 + sem_rank[key])
            matched.append("meaning")
        if key in lex_rank and h.lexical_score > 0:
            score += w_lex / (60.0 + lex_rank[key])
            matched.append("words")
        if key in key_rank:
            score += 1.0 / (60.0 + key_rank[key])
            matched.append("key")
        fused.append(dataclasses.replace(h, score=score, matched=tuple(matched)))
    fused.sort(key=fused_order)
    return fused[:top_k]


def _pool(rng: random.Random, uris: list[str], *, lexical: bool = False) -> list[ChunkHit]:
    """A leg's pool: a random sample of `uris`, some chunks in two versions, a lexical
    hit sometimes with no score of its own, and sometimes unread."""
    out = []
    for uri in rng.sample(uris, rng.randint(0, len(uris))):
        unread = lexical and rng.random() < 0.2
        out.append(
            ChunkHit(
                "acme",
                uri,
                rng.randint(0, 2),
                "" if unread else f"text of {uri}",
                [],
                math.inf if unread else round(rng.random(), 2),
                doc_version=rng.choice((1, 2)),
                lexical_score=rng.choice((0.0, 1.5, 3.0)) if lexical else 0.0,
                unread=unread,
            )
        )
    return out


def _view(hits: list[ChunkHit]) -> list[tuple[object, ...]]:
    return [(*key_of(h), h.score, h.matched, h.distance, h.lexical_score) for h in hits]


@pytest.mark.parametrize("seed", range(200))
def test_the_default_weights_rank_every_pool_as_the_fixed_fusion_did(seed: int) -> None:
    """Fails when the default weights and k move a hit, change a score by any bit, or
    change what matched it, on any mix of legs."""
    rng = random.Random(seed)
    uris = [f"doc-{i}.md" for i in range(12)]
    semantic, lexical = _pool(rng, uris), _pool(rng, uris, lexical=True)
    keyed = _pool(rng, uris) if rng.random() < 0.5 else []
    literal = _pool(rng, uris) if rng.random() < 0.3 else None
    w_lex = rng.choice((1.0, 0.5, 0.25))
    pools: dict[source_candidates.Leg, list[ChunkHit]] = {
        "semantic": semantic,
        "lexical": lexical,
        "keys": keyed,
    }
    if literal is not None:
        pools["literal"] = literal
    weights = {**_DEFAULTS, "lexical": _DEFAULTS["lexical"] * w_lex}
    top_k = rng.randint(1, 40)
    want = _fixed_fusion(semantic, lexical, top_k=top_k, w_lex=w_lex, keyed=keyed, literal=literal)
    assert _view(fuse_rrf(pools, top_k=top_k, weights=weights, k=60.0)) == _view(want)


def test_a_legs_weight_scales_its_term() -> None:
    """Fails when a weight of 2 on the lexical leg does not double its term, or touches
    another leg's."""
    sem = [ChunkHit("acme", "a.md", 0, "a", [], 0.1), ChunkHit("acme", "b.md", 0, "b", [], 0.2)]
    lex = [ChunkHit("acme", "b.md", 0, "b", [], 0.2, lexical_score=2.0)]
    pools: dict[source_candidates.Leg, list[ChunkHit]] = {"semantic": sem, "lexical": lex}
    base = {h.source_uri: h.score for h in fuse_rrf(pools, top_k=5, weights=_DEFAULTS, k=60.0)}
    doubled = {**_DEFAULTS, "lexical": 2.0}
    scored = {h.source_uri: h.score for h in fuse_rrf(pools, top_k=5, weights=doubled, k=60.0)}
    assert scored["a.md"] == base["a.md"] == 1 / 61
    assert math.isclose(scored["b.md"] - 1 / 62, 2 * (base["b.md"] - 1 / 62))


def test_a_rewrite_hit_keeps_the_distance_another_leg_measured() -> None:
    """Fails when a hit the rewrite leg ranks takes that leg's distance over the one the
    vector leg measured from the query, or a rewrite-only hit loses its own."""
    asked = ChunkHit("acme", "a.md", 0, "a", [], 0.4)
    rewritten = [
        dataclasses.replace(asked, distance=0.1),
        ChunkHit("acme", "r.md", 0, "r", [], 0.2),
    ]
    pools: dict[source_candidates.Leg, list[ChunkHit]] = {"rewrite": rewritten, "semantic": [asked]}
    by = {h.source_uri: h for h in fuse_rrf(pools, top_k=5, weights=_DEFAULTS, k=60.0)}
    assert by["a.md"].distance == 0.4 and by["a.md"].matched == ("meaning",)
    assert by["a.md"].score == 1 / 61 + 1 / 61
    assert by["r.md"].distance == 0.2 and by["r.md"].score == 1 / 62


def test_k_is_read_from_the_settings_at_each_search(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the fusion's k or a leg's weight is captured once rather than read when
    a search starts, or the request's `lexical_weight` stops scaling the lexical leg."""
    monkeypatch.setattr(settings, "search_fusion_rrf_k", 10)
    monkeypatch.setattr(settings, "search_fusion_weights", '{"keys": 0.5}')
    weights, k = search_legs.fusion_weights(0.5)
    assert k == 10.0
    assert weights == {**_DEFAULTS, "keys": 0.5, "lexical": 0.5}
    sem = [ChunkHit("acme", "a.md", 0, "a", [], 0.1)]
    (hit,) = search.fuse_rrf({"semantic": sem}, top_k=1, weights=weights, k=k)
    assert hit.score == 1 / 11
