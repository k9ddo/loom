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
from server.knowledge.api.models_conversations import CONVERSATION_TOP_K_MAX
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
SOURCED = SourceSelection((), (("home", "source:team-wiki"),), frozenset({"home"}))


def _plan(query: str = "deploy day", *, selection: bool = False, **fields: Any) -> SearchPlan:
    input = SearchInput(org="acme", namespace="home", query=query, **fields)
    order, applied, listing = plan.served_order(input)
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


@pytest.mark.parametrize("filters", [{"sources": ["team-wiki"]}, {}])
def test_a_short_word_is_a_word_the_knowledge_section_matches(filters: dict[str, Any]) -> None:
    """`UI` in date order, with a filter and without. Fails when the order rule reads it
    as a word and the knowledge section does not, so the section lists every document of
    the filter without the word, or refuses the query as one with no word."""
    from server.knowledge.app import knowledge_search

    input = SearchInput(org="acme", namespace="home", query="UI", order="recent", **filters)
    served = plan.served_order(input)
    assert (served.order, served.applied, served.listing) == ("recent", None, False)
    know = plan.knowledge_input(input, "this", order=served.order)
    words = knowledge_search.query_words(know)
    assert words == ["ui"]
    query = knowledge_search.scoped_query(
        know, ["home"], model="m", query_vec=[], top_k=5, words=words, tokens=words
    )
    assert query.tokens == ["ui"] and not query.list_all


def test_the_conversation_leg_lists_newest_first_within_its_bound() -> None:
    """Fails when the conversation search is asked for more than it answers, or a
    search ordered by date ranks its turns by relevance."""
    recent = fanout._conversation_input(_plan(order="recent", top_k=300))
    assert recent.order == "recent" and recent.top_k == CONVERSATION_TOP_K_MAX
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
    """Fails when a `top_k`, or a list of sources or kinds, past its setting is served,
    or the refusal does not name the field, the setting, its value and what was sent."""
    from server.settings import settings

    monkeypatch.setattr(settings, "search_sources_max", 2)
    cases = [
        ({"top_k": settings.search_top_k_max + 1}, "top_k", "search_top_k_max"),
        ({"sources": ["a", "b", "c"]}, "sources", "search_sources_max"),
        ({"kinds": ["a", "b", "c"]}, "kinds", "search_sources_max"),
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

    resolved: list[tuple[list[str], bool]] = []
    searched: list[Any] = []
    scope = knowledge_search.SearchScope(("home",), (), SOURCED)

    async def resolve(input: Any, *, refuse: bool = True) -> knowledge_search.SearchScope:
        resolved.append((list(input.sources), refuse))
        return scope

    async def prepare(input: Any, _repo_namespace: str, given: Any) -> tuple[str, ReadPlan]:
        searched.append(given)
        return "scope", ReadPlan(input.org)

    monkeypatch.setattr(knowledge_search, "resolve_scope", resolve)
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
    assert resolved == [(["team-wiki"], True)]
    assert searched == [scope] and built.selection == SOURCED
