"""The `catalog` section of `search.query`: how it ranks the index lines it reads, when it
does not run, the index lines a namespace's cards give, and the hits it serves through
the cards a reader is shown (`catalog.cards_for`, over the catalogue tests' faked stores)."""

from __future__ import annotations

import asyncio
import inspect
import random
import string
from dataclasses import replace
from typing import Any

import pytest

from server.core.errors import EmbedTimeoutError
from server.knowledge.app import catalog, catalog_section
from server.knowledge.app.catalog_section import RankedCard, exact_names, rank, terms
from server.knowledge.domain.catalog_card import (
    INDEX_LINE_MAX,
    card_uri,
    index_item_line,
    index_line,
)
from server.memory.api.models_loom_search import SearchInput
from server.memory.app.loom_search.sections import SearchPlan
from tests.unit._search_plan import plan_of
from tests.unit.ch_fake import RecordingCH
from tests.unit.test_catalog_cards import M_LIST, NS, ORG, PRIVATE, SHARED, _World
from tests.unit.test_catalog_cards import world as world  # the fixture


def _card(key: str, *, sim: float | None, lexical: int = 0, exact: bool = False, **o: Any) -> Any:
    fields: dict[str, Any] = {"namespace": NS, "card_type": "source", "card_key": key, "name": key}
    return RankedCard(**(fields | o), similarity=sim, lexical=lexical, exact=exact)


def _keys(ranked: list[RankedCard]) -> list[str]:
    return [c.card_key for c in ranked]


def test_an_exact_name_below_the_floor_comes_first() -> None:
    cards = [_card("near", sim=0.9, lexical=2), _card("named", sim=0.05, exact=True)]
    assert _keys(rank(cards, min_similarity=0.3)) == ["named", "near"]


def test_two_exact_names_keep_namespace_type_and_key_order() -> None:
    cards = [
        _card("b", sim=0.1, exact=True, namespace="z"),
        _card("b", sim=0.1, exact=True, card_type="item", card_key="a/b"),
        _card("a", sim=0.1, exact=True),
    ]
    assert [(c.namespace, c.card_key) for c in rank(cards, min_similarity=0.3)] == [
        (NS, "a/b"),
        (NS, "a"),
        ("z", "b"),
    ]
    assert [c.card_type for c in rank(cards, min_similarity=0.3)][:2] == ["item", "source"]


def test_the_floor_admits_a_card_by_its_similarity_alone() -> None:
    cards = [_card("close", sim=0.29), _card("words", sim=0.1, lexical=5)]
    assert _keys(rank(cards, min_similarity=0.30)) == []
    assert _keys(rank(cards, min_similarity=0.25)) == ["close"]


def test_a_card_scores_by_its_rank_of_similarity_and_of_shared_words() -> None:
    cards = [_card("a", sim=0.8), _card("b", sim=0.7, lexical=3), _card("c", sim=0.6, lexical=1)]
    ranked = rank(cards, min_similarity=0.3)
    assert _keys(ranked) == ["b", "c", "a"]
    k = catalog_section.RRF_K
    assert ranked[0].score == pytest.approx(1 / (k + 2) + 1 / (k + 1))
    assert ranked[1].score == pytest.approx(1 / (k + 3) + 1 / (k + 2))
    assert ranked[2].score == pytest.approx(1 / (k + 1))


def test_a_prior_raises_a_card_but_never_above_an_exact_name() -> None:
    cards = [_card("named", sim=0.0, exact=True), _card("a", sim=0.9), _card("b", sim=0.5)]
    prior = {_card("b", sim=0.5).key: 1.0}
    assert _keys(rank(cards, min_similarity=0.3, prior=prior)) == ["named", "b", "a"]


def test_a_query_names_itself_and_each_of_its_words() -> None:
    assert exact_names("The  zq-Ledger-7f3a?") == ["the zq-ledger-7f3a?", "the", "zq-ledger-7f3a"]
    assert terms("Where is the zq-ledger-7f3a, or v2.1?") == [
        "where",
        "the",
        "zq-ledger-7f3a",
        "v2.1",
    ]


def _plan(**over: Any) -> SearchPlan:
    return plan_of(SearchInput(**({"org": ORG, "namespace": NS, "query": "refund policy"} | over)))


@pytest.mark.parametrize(
    ("over", "reason"),
    [
        ({"query": "   "}, "no_query"),
        ({"reviewed_only": True}, "filtered_out"),
        ({"contains": "refund"}, "filtered_out"),
        ({"uri_prefix": ["doc://"]}, "filtered_out"),
        ({"tags": ["team:support"]}, "filtered_out"),
        ({"exclude_tags": ["team:support"]}, "filtered_out"),
        ({"since": "2026-01-01T00:00:00Z"}, "filtered_out"),
    ],
)
def test_a_request_the_cards_cannot_answer_skips_the_section(
    over: dict[str, Any], reason: str
) -> None:
    leg = catalog_section.CatalogSection().applies(_plan(**over))
    assert leg is not None and (leg.state, leg.reason) == ("skipped", reason)


def test_a_plain_question_runs_the_section() -> None:
    assert catalog_section.CatalogSection().applies(_plan()) is None


def test_a_line_is_short_and_holds_no_figure_its_inputs_do_not() -> None:
    """Fails when a line passes INDEX_LINE_MAX or holds a digit no input gave it: it takes no
    count, so a refresh after a sync writes the same line."""
    assert "documents" not in inspect.signature(index_line).parameters
    pick = random.Random(7)
    letters = string.ascii_letters + " .,"
    for _ in range(200):
        name = "".join(pick.choices(string.ascii_lowercase + "-", k=pick.randint(1, 60)))
        said = "".join(pick.choices(letters, k=pick.randint(0, 500)))
        mode = pick.choice(["index", "live", "none", None])
        line = index_line(name, "gdrive", mode, pick.choice(["live", None]), said)
        item = index_item_line(name, name.upper(), "slack", said)
        for text in (line, item):
            assert len(text) <= INDEX_LINE_MAX
            assert not any(c.isdigit() for c in text)
    long = index_line("handbook", "gdrive", "rolling(28)", "rolling", "Pages. " + "word " * 100)
    assert long == "handbook · gdrive · mode rolling(28) · rolling — Pages."
    assert len(index_line("handbook", "gdrive", None, None, "word " * 100)) <= INDEX_LINE_MAX


def test_a_mirrored_sources_items_get_no_line(world: _World) -> None:
    """Fails when an item of a mirrored source has an index line, or that source's own
    line names one of its items: their names stay in its mirror."""
    world.cards[("chat", SHARED.source_id)] = {
        "description": "Support chat. Every channel the team reads.",
        "item_descriptions": {"channel:a": "Escalations from the help desk."},
    }
    world.cards[("private", PRIVATE.source_id)] = {"description": "Private planning chat."}
    lines = asyncio.run(catalog.index_lines(ORG, NS))
    assert [(line.card_type, line.card_key) for line in lines] == [
        ("source", "chat"),
        ("source", "private"),
        ("item", "chat/channel:a"),
        ("item", "chat/channel:b"),
        ("item", "chat/channel:c"),
    ]
    by_key = {line.card_key: line for line in lines}
    assert by_key["chat"].line.endswith("— Support chat.")
    assert by_key["chat/channel:a"].line == (
        "chat/alpha · slack item — Escalations from the help desk."
    )
    assert by_key["chat/channel:a"].name == "alpha"
    assert "plans" not in by_key["private"].line
    assert by_key["private"].line.endswith("— Private planning chat.")
    # The mirror is never read for the lines.
    assert all(ns == [NS] for ns, _ in world.stats_reads)


def test_the_channels_of_a_source_that_reads_private_channels_get_no_line(
    world: _World,
) -> None:
    """Fails when a Slack source whose private channels every reader of its namespace
    reads gives a channel an index line: list and inspect show its channels to the
    namespace's admins alone, so no hit may name one to another reader. The source's own
    line stays. (A source that reads them for their members is mirrored, whose items get
    no line either.)"""
    world.cards[("chat", SHARED.source_id)] = {"description": "Support chat."}
    reads = replace(SHARED, kind_options={"private_channels": {"access": "namespace"}})
    world.sources[NS] = [reads, PRIVATE]
    lines = asyncio.run(catalog.index_lines(ORG, NS))
    assert [(line.card_type, line.card_key) for line in lines] == [
        ("source", "chat"),
        ("source", "private"),
    ]
    assert lines[0].line.endswith("— Support chat.")


def test_every_cards_line_comes_before_the_items_a_source_has_past_its_bound(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a source's items past INDEX_ITEMS_PER_SOURCE get lines, a described item
    loses its line to one that is not, or an item's line comes before a card's own: the
    namespace's bound (`catalog_section.INDEX_LINES_MAX`) keeps the first lines."""

    class _Sets:
        async def cards(self, org: str, namespaces: Any) -> list[Any]:
            return []

        async def index_lines(self, org: str, namespace: str) -> list[catalog.IndexLine]:
            return [
                catalog.IndexLine("item", "api/path:docs", "docs", "api/docs · repository item"),
                catalog.IndexLine("repository_set", "api", "api", "api · repository"),
            ]

    monkeypatch.setattr(catalog, "_providers", [])
    catalog.register_provider(_Sets())
    monkeypatch.setattr(catalog, "INDEX_ITEMS_PER_SOURCE", 2)
    world.cards[("chat", SHARED.source_id)] = {"item_descriptions": {"channel:c": "Policies."}}
    lines = asyncio.run(catalog.index_lines(ORG, NS))
    assert [(line.card_type, line.card_key) for line in lines] == [
        ("source", "chat"),
        ("source", "private"),
        ("repository_set", "api"),
        ("item", "chat/channel:c"),  # described first
        ("item", "chat/channel:a"),  # then by name: alpha before beta
        ("item", "api/path:docs"),
    ]


@pytest.fixture
def index(monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    """The index reads, answered by the routes a test adds, each statement recorded."""
    return RecordingCH().install(monkeypatch)


def _rows(*rows: dict[str, Any]) -> list[dict[str, Any]]:
    base = {"namespace": NS, "source_id": "", "item_key": "", "lexical": 0}
    return [base | r for r in rows]


async def test_an_embed_timeout_serves_exact_names_alone_with_no_vector_read(
    world: _World, index: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a query that could not be embedded binds or compares a vector, or
    serves a card it does not name; the leg is then partial with the embed's code."""

    async def timeout(*_args: Any) -> Any:
        raise EmbedTimeoutError("the embedding provider did not answer")

    monkeypatch.setattr(catalog_section, "bounded_embed", timeout)
    index.on("lexical FROM", _rows({"card_type": "source", "card_key": "chat", "name": "chat"}))
    hits, failed = await catalog_section.search(ORG, [NS], "chat", top_k=5)
    assert [h.name for h in hits] == ["chat"] and failed == "EMBED_TIMEOUT"
    statements = index.statements("knowledge_catalog_index")
    assert len(statements) == 1
    assert all("cosineDistance" not in s.sql and "q" not in s.params for s in statements)
    assert statements[0].params["names"] == ["chat"]


async def test_a_failed_embed_keeps_the_namespaces_the_fanout_left_unread(
    world: _World, index: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the partial leg of a query that could not be embedded drops the names
    the fan-out's limit left unread, which the section did not read either."""

    async def timeout(*_args: Any) -> Any:
        raise EmbedTimeoutError("the embedding provider did not answer")

    monkeypatch.setattr(catalog_section, "bounded_embed", timeout)
    index.on("lexical FROM", [])
    plan = replace(_plan(query="chat"), namespaces_skipped=("archive", "legal"))
    result = await catalog_section.CatalogSection().run(plan)
    assert (result.leg.state, result.leg.reason) == ("partial", "EMBED_TIMEOUT")
    assert result.leg.namespaces == ["archive", "legal"]
    searched = await catalog_section.CatalogSection().run(replace(plan, namespaces_skipped=()))
    assert (searched.leg.state, searched.leg.namespaces) == ("partial", None)


async def test_the_similarity_floor_is_the_live_setting(
    world: _World, index: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the statement compares a line's similarity to any floor but
    `mcp_loom_search_catalog_min_similarity` as it stands at the call."""
    from server.settings import settings

    async def embedded(*_args: Any) -> list[float]:
        return [1.0, 0.0]

    monkeypatch.setattr(catalog_section, "bounded_embed", embedded)
    monkeypatch.setattr(settings, "mcp_loom_search_catalog_min_similarity", 0.62)
    index.on("similarity", [])
    assert await catalog_section.search(ORG, [NS], "billing", top_k=5) == ([], None)
    [statement] = index.statements("knowledge_catalog_index")
    assert statement.params["floor"] == 0.62 and "{floor:Float64}" in statement.sql


async def test_a_hit_carries_its_cards_text_and_the_call_that_fetches_it(
    world: _World, index: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def embedded(*_args: Any) -> list[float]:
        return [1.0, 0.0]

    monkeypatch.setattr(catalog_section, "bounded_embed", embedded)
    world.cards[("chat", SHARED.source_id)] = {
        "description": "Support chat. Every channel the team reads.",
        "item_descriptions": {"channel:b": "Billing questions."},
    }
    index.on(
        "similarity",
        _rows(
            {
                "card_type": "item",
                "card_key": "chat/channel:b",
                "name": "beta",
                "item_key": "channel:b",
                "similarity": 0.8,
                "exact": False,
            },
            {
                "card_type": "source",
                "card_key": "chat",
                "name": "chat",
                "similarity": 0.5,
                "exact": False,
            },
        ),
    )
    hits, failed = await catalog_section.search(ORG, [NS], "billing", top_k=5)
    assert failed is None
    item, source = (h.model_dump() for h in hits)
    fetch = {
        "op": "knowledge.get",
        "arguments": {"source_uri": card_uri(NS, "chat"), "namespace": NS},
    }
    assert item == {
        "type": "item",
        "name": "beta",
        "namespace": NS,
        "kind": "slack",
        "description": "Billing questions.",
        "mode": item["mode"],
        "state": item["state"],
        "evidence": "discovery",
        "next": fetch,
    }
    assert item["mode"] is not None
    assert (source["type"], source["description"]) == ("source", "Support chat.")
    assert source["next"] == fetch
    [read] = index.statements("similarity")
    assert read.params["floor"] == pytest.approx(0.30) and read.params["q"] == [1.0, 0.0]


async def test_an_item_shown_by_name_alone_carries_no_text_and_a_hidden_one_nothing(
    world: _World, index: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an item its reader sees by name alone carries its description or mode,
    or one the reader may not see is served or counted."""

    async def embedded(*_args: Any) -> list[float]:
        return [1.0]

    monkeypatch.setattr(catalog_section, "bounded_embed", embedded)
    world.cards[("private", PRIVATE.source_id)] = {"item_descriptions": {"channel:p": "Plans."}}
    row = {
        "card_type": "item",
        "card_key": "private/channel:p",
        "name": "plans",
        "item_key": "channel:p",
        "similarity": 0.9,
        "exact": True,
    }
    index.on("similarity", _rows(row))
    world.admin = {NS}  # a namespace admin the access lists do not admit
    [hit] = (await catalog_section.search(ORG, [NS], "plans", top_k=5))[0]
    assert (hit.name, hit.description, hit.mode) == ("plans", None, None)
    world.admin = set()
    assert (await catalog_section.search(ORG, [NS], "plans", top_k=5))[0] == []
    world.admitted = frozenset({M_LIST})
    [hit] = (await catalog_section.search(ORG, [NS], "plans", top_k=5))[0]
    assert (hit.description, hit.mode is not None) == ("Plans.", True)


async def test_a_line_of_a_card_gone_since_is_not_served(
    world: _World, index: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def embedded(*_args: Any) -> list[float]:
        return [1.0]

    monkeypatch.setattr(catalog_section, "bounded_embed", embedded)
    index.on(
        "similarity",
        _rows(
            {
                "card_type": "source",
                "card_key": "retired",
                "name": "retired",
                "similarity": 0.9,
                "exact": True,
            },
            {
                "card_type": "item",
                "card_key": "chat/channel:gone",
                "name": "gone",
                "item_key": "channel:gone",
                "similarity": 0.8,
                "exact": False,
            },
            {"card_type": "later", "card_key": "x", "name": "x", "similarity": 0.8, "exact": False},
        ),
    )
    assert (await catalog_section.search(ORG, [NS], "retired", top_k=5))[0] == []
