"""A later page that is unknown, expired or of a version no reader serves answers no hits
with `page_expired` and runs no search: `search.query` reads the page before any section
and dispatches on its version. A memory leg's page runs the search, whose memory section
serves the page so read without reading it again; a page of the hits a reply budget cut
runs no section. `knowledge.search` serves only the latter."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from server.core.errors import ValidationError
from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import knowledge_search
from server.memory.api.models_loom_search import SearchInput
from server.memory.api.models_search import MemorySearchInput
from server.memory.app import search_pages
from server.memory.app.loom_search import fanout, handler, parked
from server.memory.app.loom_search.sections import Seen
from server.memory.app.search import output
from server.memory.app.search.output import page_expired_output

HANDLE = "page/0123456789abcdef0123@10"


class _Ran(Exception):
    """A section was about to run."""


@pytest.fixture
def legs(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, Any]]:
    """The search's plan, which every section runs from, recorded instead of built: the
    page it was asked for and the parked page it was handed."""
    ran: list[tuple[str, Any]] = []

    async def plan(input: SearchInput, *, parked: Any = None) -> Any:
        ran.append((input.page, parked))
        raise _Ran

    monkeypatch.setattr(handler, "build_plan", plan)
    return ran


def _parked(found: Any):
    async def read(op: str, org: str, namespace: str, handle: str) -> Any:
        assert op in ("search.query", "knowledge.search")
        assert (org, namespace, handle) == ("acme", "team", HANDLE)
        return found

    return read


@pytest.mark.parametrize("found", [None, ("page/x", 10, {"v": 9, "hits": []})])
async def test_an_expired_page_runs_no_section(
    monkeypatch: pytest.MonkeyPatch, legs: list[tuple[str, Any]], found: Any
) -> None:
    """No page, or one of a version no reader of this build serves."""
    monkeypatch.setattr(parked, "read_page", _parked(found))
    out = await handler.handle_search(
        SearchInput(org="acme", namespace="team", query="policy", page=HANDLE)
    )
    assert legs == []
    body = out.model_dump(mode="json")
    assert body["abstain_code"] == "page_expired"
    # The memory section is the memory leg's own answer to an expired page.
    expired = page_expired_output().model_dump(mode="json")
    assert expired.pop("next_page") == ""
    assert body["memory"] == expired
    assert body["memory"]["results"] == [] and body["memory"]["abstain"] is True
    assert body["memory"]["abstain_code"] == "page_expired"
    assert body["memory"]["abstain_reason"] == search_pages.PAGE_EXPIRED_REASON
    assert body["knowledge"] == {} and body["conversations"] == {} and body["profile"] == {}
    assert out.coverage is not None and out.coverage.complete is False
    assert [(leg.leg, leg.state) for leg in out.coverage.legs] == [("memory", "not_found")]


async def test_a_live_page_runs_the_search_with_the_page_it_read(
    monkeypatch: pytest.MonkeyPatch, legs: list[tuple[str, Any]]
) -> None:
    page = ("page/x", 10, {"v": search_pages.PAGE_VERSION, "hits": []})
    monkeypatch.setattr(parked, "read_page", _parked(page))
    with pytest.raises(_Ran):
        await handler.handle_search(
            SearchInput(org="acme", namespace="team", query="policy", page=HANDLE)
        )
    assert legs == [(HANDLE, page)]


async def test_the_memory_section_serves_the_page_the_handler_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The memory leg's input carries the page, and serving it reads no page again: the
    first check of the page it holds refuses here, before any other read."""

    async def unread(*_: Any) -> Any:
        raise AssertionError("the page was read again")

    monkeypatch.setattr(search_pages, "read_parked", unread)
    page = ("page/x", 10, {"first_page_scope": [], "hits": []})
    plan: Any = SimpleNamespace(
        input=SearchInput(org="acme", namespace="team", query="policy", page=HANDLE),
        org="acme",
        namespace="team",
        query="policy",
        top_k=5,
        namespace_scope="this",
        parked=page,
        exclude=Seen(),
    )
    asked = fanout._memory_input(plan)
    assert asked._parked is page
    reviewed = MemorySearchInput(
        org="acme", namespace="team", query="policy", page=HANDLE, reviewed_only=True
    )
    reviewed._parked = page
    with pytest.raises(ValidationError, match="this page was searched without it"):
        await output._serve_parked_page(reviewed)


async def test_a_first_page_reads_no_parked_page(
    monkeypatch: pytest.MonkeyPatch, legs: list[tuple[str, Any]]
) -> None:
    async def unread(*_: Any) -> Any:
        raise AssertionError("a first page reads no parked page")

    monkeypatch.setattr(parked, "read_page", unread)
    with pytest.raises(_Ran):
        await handler.handle_search(SearchInput(org="acme", namespace="team", query="policy"))
    assert legs == [("", None)]


async def test_a_page_of_cut_hits_runs_no_section(
    monkeypatch: pytest.MonkeyPatch, legs: list[tuple[str, Any]]
) -> None:
    page = ("page/x", 3, {"v": parked.PAGE_VERSION_REFS, "refs": []})
    served: list[Any] = []

    async def serve(input: SearchInput, found: Any) -> Any:
        served.append(found)
        return None  # parked for another principal

    monkeypatch.setattr(parked, "read_page", _parked(page))
    monkeypatch.setattr(parked, "search_query_page", serve)
    out = await handler.handle_search(
        SearchInput(org="acme", namespace="team", query="policy", page=HANDLE)
    )
    assert legs == [] and served == [page]
    assert out.abstain_code == "page_expired"


@pytest.mark.parametrize(
    "found",
    [
        None,
        # A memory leg's page, which no knowledge search serves.
        ("page/x", 1, {"v": search_pages.PAGE_VERSION, "hits": []}),
        # A page of another op's cut.
        ("page/x", 1, {"v": parked.PAGE_VERSION_REFS, "op": "search.query", "refs": []}),
    ],
)
async def test_knowledge_search_answers_a_page_it_does_not_serve_expired(
    monkeypatch: pytest.MonkeyPatch, found: Any
) -> None:
    async def searched(*_: Any) -> Any:
        raise AssertionError("a page runs no search")

    monkeypatch.setattr(knowledge_search, "_knowledge_search", searched)
    monkeypatch.setattr(parked, "read_page", _parked(found))
    out = await knowledge_search.handle_knowledge_search(
        KnowledgeSearchInput(org="acme", namespace="team", query="policy", page=HANDLE)
    )
    assert out.results == [] and out.abstain_code == "page_expired"
    assert out.model_dump(mode="json")["abstain_code"] == "page_expired"
    assert out.coverage is not None and out.coverage.complete is False
    assert out.coverage.legs[0].hits == 0


def test_an_answer_with_no_page_carries_no_abstain_code() -> None:
    out = knowledge_search.KnowledgeSearchOutput(results=[], embedding_model="m")
    assert "abstain_code" not in out.model_dump(mode="json")
