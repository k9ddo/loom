"""What an archive does to a search, as pure functions: `apply` under each `lifecycle`
option, the down-rank's arithmetic with and without a reranker, which archive a hit falls
under, the authority grade of a card read, the factor a namespace sets and the
replacement references a card stores."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

import pytest

from server.knowledge.domain import lifecycle
from server.knowledge.domain.lifecycle import Archive, LifecycleMap
from server.settings import settings

ON = date(2026, 1, 31)
SETTING = "search_archived_down_rank_factor"


@dataclass
class Hit:
    name: str
    score: float
    similarity: float = 0.0
    archived: bool = False


def archive(factor: float = 0.5, own: bool = False) -> Archive:
    return Archive(archived_on=ON, preferred=(), factor=factor, own_factor=own)


def archive_of(factor: float = 0.5, own: bool = False) -> Callable[[Hit], Archive | None]:
    held = archive(factor, own)
    return lambda hit: held if hit.archived else None


def hits() -> list[Hit]:
    """The arithmetic case: `a`, archived, first by its fused score."""
    return [Hit("a", 1.0, archived=True), Hit("b", 0.2), Hit("c", 0.15), Hit("d", 0.09)]


def names(served: list[Hit]) -> list[str]:
    return [h.name for h in served]


def test_include_changes_nothing() -> None:
    ranked = hits()
    served, trimmed, applied = lifecycle.apply(ranked, "include", archive_of())
    assert (names(served), trimmed, applied) == (["a", "b", "c", "d"], 0, [])
    assert served[0].score == 1.0


def test_exclude_archived_drops_and_counts_every_archived_hit() -> None:
    ranked = [*hits(), Hit("e", 0.05, archived=True)]
    served, trimmed, applied = lifecycle.apply(ranked, "exclude_archived", archive_of())
    assert (names(served), trimmed, applied) == (["b", "c", "d"], 2, [])


def test_down_rank_at_a_half_keeps_the_archived_hit_first() -> None:
    served, trimmed, applied = lifecycle.apply(hits(), "down_rank", archive_of(0.5))
    assert names(served) == ["a", "b", "c", "d"] and trimmed == 0
    assert served[0].score == 0.5
    assert [a.model_dump() for a in applied] == [
        {
            "field": "lifecycle",
            "requested": "down_rank",
            "served": 0.5,
            "setting": SETTING,
            "reason": None,
            "left_out": None,
        }
    ]


def test_down_rank_at_a_tenth_ranks_it_below_every_higher_score() -> None:
    served, _, applied = lifecycle.apply(hits(), "down_rank", archive_of(0.1, own=True))
    assert names(served) == ["b", "c", "a", "d"]
    assert served[2].score == pytest.approx(0.1)
    assert [(a.served, a.setting) for a in applied] == [(0.1, lifecycle.NAMESPACE_FACTOR)]


def test_a_tie_keeps_its_order_then_similarity_decides() -> None:
    ranked = [Hit("a", 0.4, archived=True), Hit("b", 0.2), Hit("c", 0.2)]
    served, _, _ = lifecycle.apply(ranked, "down_rank", archive_of(0.5))
    assert names(served) == ["a", "b", "c"]  # 0.2, 0.2, 0.2: stable
    ranked = [Hit("a", 0.4, 0.1, archived=True), Hit("b", 0.2, 0.3)]
    served, _, _ = lifecycle.apply(ranked, "down_rank", archive_of(0.5))
    assert names(served) == ["b", "a"]  # the same score: the closer one first


def test_a_page_with_no_archived_hit_names_the_deployment_factor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "search_archived_down_rank_factor", 0.25)
    ranked = [Hit("b", 0.2), Hit("c", 0.1)]
    served, _, applied = lifecycle.apply(ranked, "down_rank", archive_of())
    assert names(served) == ["b", "c"]
    assert [(a.served, a.setting) for a in applied] == [(0.25, SETTING)]


def test_a_read_in_date_order_serves_include_and_says_so() -> None:
    served, trimmed, applied = lifecycle.apply(hits(), "down_rank", archive_of(), ranked=False)
    assert (names(served), trimmed) == (["a", "b", "c", "d"], 0)
    assert served[0].score == 1.0
    assert [(a.requested, a.served, a.reason) for a in applied] == [
        ("down_rank", "include", "order_recent")
    ]


def test_a_reranked_archived_hit_is_ranked_by_its_place_not_lifted_again() -> None:
    """A reranker that put the archived hit first: it is down-ranked from the score of the
    first place, so every hit whose place scores above a tenth of it stays above it."""
    reranked = [Hit("a", 0.15, archived=True), Hit("b", 1.0), Hit("c", 0.2), Hit("d", 0.09)]
    served, _, _ = lifecycle.apply(reranked, "down_rank", archive_of(0.1), reranked=True)
    # places score 1.0, 0.2, 0.15, 0.09: `a` serves 0.1, below 0.2 and 0.15 (b, c)
    assert names(served) == ["b", "c", "a", "d"]
    assert served[2].score == pytest.approx(0.015)  # its own fused score times the factor


def test_unread_serves_include_and_names_why() -> None:
    applied = lifecycle.unread("exclude_archived")
    assert (applied.field, applied.requested, applied.served, applied.reason) == (
        "lifecycle",
        "exclude_archived",
        "include",
        "lifecycle_unread",
    )


def test_archive_of_prefers_the_source_and_joins_the_namespace() -> None:
    source = Archive(date(2026, 3, 1), ("ns-a/new-wiki",), 0.2, own_factor=True)
    space = Archive(date(2026, 2, 1), ("ns-c", "ns-a/new-wiki"), 0.2, own_factor=True)
    lmap = LifecycleMap(
        sources={("ns-a", "old-wiki"): source},
        source_ids={"s_9": source},
        namespaces={"ns-a": space},
    )
    joined = lmap.archive_of("ns-a", ["team:x", "source:old-wiki"])
    assert joined == Archive(date(2026, 2, 1), ("ns-a/new-wiki", "ns-c"), 0.2, own_factor=True)
    assert lmap.archive_of("ns-a", ["source:other"]) == space
    assert lmap.archive_of("ns-b", ["source-id:s_9"]) == source
    assert lmap.archive_of("ns-b", ["source:old-wiki"]) is None


def test_authority_answers_every_card_read_and_unrated_without_one() -> None:
    lmap = LifecycleMap(authorities={("ns-a", "new-wiki"): "primary"})
    assert lmap.authority("ns-a", "new-wiki") == "primary"
    assert lmap.authority("ns-a", "old-wiki") == "unrated"
    assert lmap.authority("ns-b", "new-wiki") == "unrated"


def test_factor_for_prefers_the_namespace_column(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "search_archived_down_rank_factor", 0.4)
    assert lifecycle.factor_for(None) == (0.4, False)
    assert lifecycle.factor_for({"archived_down_rank_factor": None}) == (0.4, False)
    # a Float32 read back as it was set
    assert lifecycle.factor_for({"archived_down_rank_factor": 0.10000000149011612}) == (
        0.1,
        True,
    )


def test_preferred_refs_qualify_a_bare_name_with_the_sources_namespace() -> None:
    refs = lifecycle.preferred_refs("ns-a", ["new-wiki", "ns-b/handbook", "ns-a/new-wiki"])
    assert refs == ["ns-a/new-wiki", "ns-b/handbook"]


def test_view_of_says_superseded_archived_or_current() -> None:
    held = Archive(ON, ("ns-b",), 0.5)
    assert lifecycle.view_of(held, replaced=True) == lifecycle.LifecycleView("superseded")
    assert lifecycle.view_of(held, replaced=False) == lifecycle.LifecycleView(
        "archived", ON, ("ns-b",)
    )
    assert lifecycle.view_of(None, replaced=False) == lifecycle.LifecycleView("current")
