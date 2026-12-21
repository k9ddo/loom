"""What a document search's preferences and rewrite leg do to its answer: `prefer`
reorders the hits the legs ranked from what the head read, and a rewrite the search could
not run is named in `applied`."""

from __future__ import annotations

from typing import Any

import pytest

from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import knowledge_search, links_read
from server.knowledge.domain.lifecycle import LifecycleMap
from tests.unit.test_knowledge_search_evidence import _chunk, _row, _search

ROWS = [_row("docs/old.md", {}), _row("docs/new.md", {})]
CHUNKS = [_chunk("docs/old.md", score=0.81), _chunk("docs/new.md", at=5, score=0.80)]


async def test_prefer_current_ranks_a_live_document_over_the_one_it_replaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `current` leaves a replaced document above its live replacement, reads
    the replacements of a search that prefers nothing, or drops the replaced hit."""
    asked: list[list[tuple[str, str]]] = []

    async def replacers(org: str, docs: list[tuple[str, str]]) -> dict[Any, Any]:
        asked.append(sorted(docs))
        return {("team", "docs/old.md"): object()}

    monkeypatch.setattr(links_read, "replacers", replacers)
    out = await _search(monkeypatch, ROWS, CHUNKS, lifecycles=LifecycleMap())
    assert [h.source_uri for h in out.results] == ["docs/old.md", "docs/new.md"]
    assert asked == []
    out = await _search(monkeypatch, ROWS, CHUNKS, lifecycles=LifecycleMap(), prefer=["current"])
    assert [h.source_uri for h in out.results] == ["docs/new.md", "docs/old.md"]
    assert asked == [[("team", "docs/new.md"), ("team", "docs/old.md")]]
    assert out.applied == []


async def test_a_rewrite_the_deployment_turned_off_is_named_in_applied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a search asked to rewrite, under `search_rewrite_enabled` off, answers
    as if it had, or reorders its hits."""
    out = await _search(monkeypatch, ROWS, CHUNKS, rewrite="on")
    assert [h.source_uri for h in out.results] == ["docs/old.md", "docs/new.md"]
    assert [a.model_dump(exclude_none=True) for a in out.applied] == [
        {
            "field": "rewrite",
            "requested": "on",
            "served": "off",
            "setting": "search_rewrite_enabled",
        }
    ]


@pytest.mark.parametrize(
    ("fields", "rows"), [({}, 5), ({"prefer": ["recent"]}, 15), ({"prefer": ["current"]}, 15)]
)
def test_a_preference_asks_the_legs_for_rows_past_the_page(
    fields: dict[str, Any], rows: int
) -> None:
    """Fails when a preferred hit the legs ranked just past the page cannot move onto it."""
    asked = KnowledgeSearchInput.model_validate(
        {"org": "acme", "namespace": "team", "query": "q", "top_k": 5}
        | {"collapse_sections": False, **fields}
    )
    assert knowledge_search.page_rows(asked, 0) == rows
