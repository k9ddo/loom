"""Which `search.query` sections a source filter, a query with no word and an order by
date leave out, and in which order each section checks them: `filtered_out`, then
`no_query`, then `order_recent`. A source filter with no section that applies it is
refused before any read."""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Any

import pytest

from server.core.errors import ValidationError
from server.knowledge.app.source_filter import SourceSelection
from server.memory.api.models_loom_search import SearchInput
from server.memory.app.loom_search import fanout, plan
from server.memory.app.loom_search.sections import SearchPlan
from tests.unit._search_plan import plan_of, search_plan

# The sections and the leg each answers, by request: (state, reason), None for one that
# runs.
SECTIONS = {
    "memory": fanout._MemorySection(),
    "knowledge": fanout._KnowledgeSection(),
    "profile": fanout._ProfileSection(),
    "conversations": fanout._ConversationsSection(),
    "tracker": fanout._TrackerSection(),
    "live": fanout._LiveSection(),
}
SOURCED = SourceSelection((), ("source:team-wiki",), frozenset({"home"}))


def _plan(query: str = "deploy day", *, selection: bool = False, **fields: Any) -> SearchPlan:
    input = SearchInput(org="acme", namespace="home", query=query, **fields)
    order, applied = plan.served_order(input)
    listing = not any(ch.isalnum() for ch in query)
    return dataclasses.replace(
        plan_of(input),
        order=order,
        listing=listing,
        order_applied=applied,
        selection=SOURCED if selection else None,
    )


def _legs(p: SearchPlan) -> dict[str, tuple[str, str | None] | None]:
    out: dict[str, tuple[str, str | None] | None] = {}
    for name, section in SECTIONS.items():
        leg = section.applies(p)
        out[name] = None if leg is None else (leg.state, leg.reason)
    return out


FILTERED = ("skipped", "filtered_out")
NO_QUERY = ("skipped", "no_query")
RECENT = ("skipped", "order_recent")


@pytest.mark.parametrize(
    ("request_", "expected"),
    [
        (
            {"selection": True, "kinds": ["wiki"]},
            {
                "memory": FILTERED,
                "knowledge": None,
                "profile": FILTERED,
                "conversations": FILTERED,
                "tracker": FILTERED,
                "live": None,
            },
        ),
        (
            {"query": "", "selection": True, "sources": ["team-wiki"]},
            {
                "memory": FILTERED,
                "knowledge": None,
                "profile": FILTERED,
                "conversations": FILTERED,
                "tracker": FILTERED,
                "live": NO_QUERY,
            },
        ),
        (
            {"query": "", "since": "2026-11-01T00:00:00Z"},
            {
                "memory": NO_QUERY,
                "knowledge": None,
                "profile": NO_QUERY,
                "conversations": NO_QUERY,
                "tracker": NO_QUERY,
                "live": NO_QUERY,
            },
        ),
        (
            {"query": "", "contains": "ERR_42"},
            {
                "memory": FILTERED,
                "knowledge": None,
                "profile": FILTERED,
                "conversations": None,
                "tracker": FILTERED,
                "live": FILTERED,
            },
        ),
        (
            {"order": "recent"},
            {
                "memory": RECENT,
                "knowledge": None,
                "profile": RECENT,
                "conversations": None,
                "tracker": RECENT,
                "live": RECENT,
            },
        ),
        (
            {},
            {name: None for name in SECTIONS},
        ),
    ],
)
def test_each_section_checks_the_filter_then_the_word_then_the_order(
    request_: dict[str, Any], expected: dict[str, Any]
) -> None:
    """Fails when a section that holds no source's documents runs under a source filter,
    one that ranks by relevance runs for a query with no word or in date order, or a
    section names a later reason when an earlier one holds."""
    assert _legs(_plan(**request_)) == expected


def test_a_query_with_no_word_is_ordered_by_date_and_says_so() -> None:
    """Fails when a listing is not served in date order, or the answer does not name the
    order it was served in; an order sent as recent is named nowhere."""
    listing = _plan("", uri_prefix=["docs/"])
    assert listing.order == "recent" and listing.order_applied is not None
    assert listing.order_applied.model_dump(exclude_none=True) == {
        "field": "order",
        "served": "recent",
        "reason": "no_query",
    }
    sent = _plan("", uri_prefix=["docs/"], order="recent")
    assert sent.order == "recent" and sent.order_applied is None
    # A short word is still a word: it ranks by relevance.
    assert _plan("UI").order == "relevance"


def test_the_conversation_leg_lists_newest_first_within_its_bound() -> None:
    """Fails when the conversation search is asked for more than it answers, or a
    search ordered by date ranks its turns by relevance."""
    recent = fanout._conversation_input(_plan(order="recent", top_k=300))
    assert recent.order == "recent" and recent.top_k == fanout.CONVERSATION_TOP_K_MAX
    assert fanout._conversation_input(_plan()).order is None


def test_a_source_filter_with_no_section_that_applies_it_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `sources` is served by sections that hold no source's documents, which
    would answer as if no source matched, or the refusal reads anything first."""

    async def unread(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a refused request read its scope")

    monkeypatch.setattr(plan, "repo_namespace_in_scope", unread)
    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", unread)
    for sections, live in ((["memory", "conversations"], False), (["profile"], False)):
        input = SearchInput(
            org="acme",
            namespace="home",
            query="deploy",
            sources=["team-wiki"],
            sections=sections,
            live=live,
        )
        with pytest.raises(ValidationError) as refused:
            asyncio.run(plan.build_plan(input))
        detail = refused.value.to_detail()
        assert (detail["reason"], detail["field"]) == ("sources_without_section", "sources")


def test_a_request_past_a_limit_is_refused_naming_its_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a `top_k`, a list of sources or kinds, or of refs to exclude, past its
    setting is served, or the refusal does not name the field, the setting, its value and
    what was sent."""
    from server.settings import settings

    monkeypatch.setattr(settings, "search_sources_max", 2)
    monkeypatch.setattr(settings, "search_exclude_max", 2)
    cases = [
        ({"top_k": settings.search_top_k_max + 1}, "top_k", "search_top_k_max"),
        ({"sources": ["a", "b", "c"]}, "sources", "search_sources_max"),
        ({"kinds": ["a", "b", "c"]}, "kinds", "search_sources_max"),
        ({"exclude": ["a", "b", "c"]}, "exclude", "search_exclude_max"),
    ]
    for fields, field, setting in cases:
        input = SearchInput(org="acme", namespace="home", query="deploy", **fields)
        with pytest.raises(ValidationError) as refused:
            asyncio.run(plan.build_plan(input))
        detail = refused.value.to_detail()
        assert detail["reason"] == "limit_exceeded"
        assert (detail["field"], detail["setting"]) == (field, setting)
        assert detail["sent"] > detail["limit"]
        assert setting in refused.value.message


def test_the_knowledge_section_searches_the_sources_the_plan_resolved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the knowledge section resolves the source filter a second time, or
    searches other sources than those the plan checked the names against."""
    from server.knowledge.app import knowledge_search
    from server.knowledge.app.source_access import ReadPlan

    resolved: list[list[str]] = []
    searched: list[Any] = []

    async def resolve(input: Any) -> SourceSelection:
        resolved.append(list(input.sources))
        return SOURCED

    async def prepare(input: Any, _repo_namespace: str) -> tuple[str, ReadPlan]:
        searched.append(input._selection)
        return "scope", ReadPlan(input.org)

    monkeypatch.setattr(knowledge_search, "resolve_selection", resolve)
    monkeypatch.setattr(plan, "_prepare_knowledge", prepare)
    built = asyncio.run(
        search_plan(
            org="acme",
            namespace="home",
            query="deploy",
            namespace_scope="this",
            sources=["team-wiki"],
        )
    )
    assert resolved == [["team-wiki"]]
    assert searched == [SOURCED] and built.selection == SOURCED
