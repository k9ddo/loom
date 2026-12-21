"""The ranking preferences of a document search (`prefer`): the recency term a hit's age
earns, the bounded `current` and `authoritative` priors, and a search ordered by date,
which applies none and says so."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core.evidence import SyncedFrom, hit_ref
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, _SearchHit
from server.knowledge.app import hit_priors
from server.knowledge.domain.lifecycle import Archive, LifecycleMap
from server.settings.catalog import FUSION_LEGS

NOW = datetime(2026, 6, 1, tzinfo=UTC)
WEIGHTS = dict.fromkeys(FUSION_LEGS, 1.0)
K = 60.0


def _input(**fields: Any) -> KnowledgeSearchInput:
    return KnowledgeSearchInput.model_validate(
        {"org": "acme", "namespace": "team", "query": "q", **fields}
    )


def _hit(
    uri: str,
    score: float,
    *,
    age_days: float | None = None,
    modified: str | None = None,
    source: str = "",
    tags: tuple[str, ...] = (),
) -> _SearchHit:
    written = None if age_days is None else NOW - timedelta(days=age_days)
    return _SearchHit(
        source_uri=uri,
        chunk_idx=0,
        content=f"text of {uri}",
        tags=list(tags),
        distance=0.2,
        similarity=0.8,
        namespace="team",
        ingested_at=written,
        source_modified_at=modified,
        synced_from=SyncedFrom(name=source) if source else None,
        score=score,
        ref=hit_ref("team", uri, 0, 1),
    )


def _apply(
    hits: list[_SearchHit],
    *prefer: str,
    lifecycles: LifecycleMap | None = None,
    superseded: frozenset[tuple[str, str]] = frozenset(),
    max_boost: float = 0.10,
) -> list[_SearchHit]:
    hit_priors.apply_priors(
        hits,
        prefer,
        lifecycles=lifecycles,
        superseded=superseded,
        weights=WEIGHTS,
        k=K,
        half_life_days=30.0,
        max_boost=max_boost,
        now=NOW,
    )
    return hits


def test_the_recency_term_halves_with_each_half_life() -> None:
    """Fails when a passage of age 0 does not earn a first-ranked hit's term, or the
    term does not halve at each half-life."""
    term = [
        hit_priors.recency_term(age, weight=1.0, k=K, half_life_days=30.0) for age in (0, 30, 60)
    ]
    assert term[0] == 1 / 61
    assert math.isclose(term[1], term[0] / 2)
    assert math.isclose(term[2], term[0] / 4)
    assert hit_priors.recency_term(0, weight=0.0, k=K, half_life_days=30.0) == 0.0


def test_recent_raises_a_newer_hit_and_removes_none() -> None:
    """Fails when the recency term is not added by age, a hit with no known date earns
    one, or a preference drops a hit."""
    old, new, undated = (
        _hit("old", 0.030, age_days=90),
        _hit("new", 0.028, age_days=0),
        _hit("undated", 0.029),
    )
    ranked = _apply([old, undated, new], "recent")
    assert [h.source_uri for h in ranked] == ["new", "old", "undated"]
    assert math.isclose(new.score, 0.028 + 1 / 61)
    assert math.isclose(old.score, 0.030 + (1 / 61) / 8)
    assert undated.score == 0.029


def test_the_date_the_source_changed_the_passage_comes_before_the_write() -> None:
    """Fails when the recency term reads when Loom wrote a passage over when its source
    last changed it."""
    (hit,) = _apply([_hit("a", 0.0, age_days=300, modified="2026-06-01T00:00:00Z")], "recent")
    assert hit.score == 1 / 61


def test_the_priors_are_capped_at_their_share_of_the_top_score() -> None:
    """Fails when `current` and `authoritative` together add more than `max_boost` times
    the top fused score, or a grade adds other than its share."""
    graded = LifecycleMap(authorities={("team", "wiki"): "authoritative"})
    top, wiki, plain = _hit("top", 0.05), _hit("wiki", 0.04, source="wiki"), _hit("plain", 0.03)
    _apply([top, wiki, plain], "authoritative", lifecycles=graded)
    assert math.isclose(wiki.score, 0.04 + 0.005 * 0.75)
    assert top.score == 0.05 and plain.score == 0.03
    both = _hit("wiki", 0.04, source="wiki")
    _apply([_hit("top", 0.05), both], "current", "authoritative", lifecycles=graded)
    assert math.isclose(both.score, 0.04 + 0.005)


def test_a_replaced_or_archived_document_earns_no_current_prior() -> None:
    """Fails when a hit whose document a live document replaces, or whose source is
    archived, or whose lifecycle was not read, counts as current."""
    archived = Archive(archived_on=NOW.date(), preferred=(), factor=0.5)
    lifecycles = LifecycleMap(sources={("team", "old-wiki"): archived})
    live, replaced, gone = (
        _hit("live", 0.05),
        _hit("replaced", 0.04),
        _hit("gone", 0.04, tags=("source:old-wiki",)),
    )
    _apply(
        [live, replaced, gone],
        "current",
        lifecycles=lifecycles,
        superseded=frozenset({("team", "replaced")}),
    )
    assert math.isclose(live.score, 0.05 + 0.005)
    assert (replaced.score, gone.score) == (0.04, 0.04)
    unread = _hit("live", 0.05)
    _apply([unread], "current", lifecycles=None)
    assert unread.score == 0.05


def test_no_bound_moves_nothing() -> None:
    """Fails when `search_prior_max_boost` 0 still adds a prior."""
    hit = _hit("a", 0.05)
    _apply([hit], "current", "authoritative", lifecycles=LifecycleMap(), max_boost=0.0)
    assert hit.score == 0.05


@pytest.mark.parametrize("prefer", [["recent"], ["current", "authoritative"]])
def test_a_search_ordered_by_date_applies_no_preference(prefer: list[str]) -> None:
    """Fails when a preference reorders a search ordered by date, or that search does
    not name the preference served as none."""
    dated = _input(prefer=prefer, order="recent")
    assert not hit_priors.applies(dated)
    (entry,) = hit_priors.unapplied(dated)
    assert (entry.field, entry.requested, entry.served, entry.reason) == (
        "prefer",
        prefer,
        [],
        "order_recent",
    )
    ranked = _input(prefer=prefer)
    assert hit_priors.applies(ranked) and hit_priors.unapplied(ranked) == []
    assert not hit_priors.applies(_input())
