"""`search.query` carries its tag filter, `tags` with `tags_every` and `exclude_tags`,
to every search that reads tagged rows: the memory leg, the scoped repository's
decisions, a search at another time and the knowledge leg; the scoped repository's
documents take `exclude_tags` alone. Each search is stood in and
records what it was asked."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import repo_docs
from server.memory.api.models_loom_search import SearchInput
from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
from server.memory.app.loom_search import fanout, handler, repo_decisions
from server.memory.app.loom_search import plan as loom_plan
from server.memory.app.loom_search.sections import Seen

ORG = "acme"
HOME = "home"
FILTER = {
    "tags": ["kind:decision", "", "service:billing"],
    "tags_every": True,
    "exclude_tags": ["wip", ""],
}
# What each search is asked: the request's tags without the empty ones.
ASKED = (["kind:decision", "service:billing"], True, ["wip"])


def _input(**fields: Any) -> SearchInput:
    return SearchInput(org=ORG, namespace=HOME, query="retry policy", **fields)


def _filter(found: Any) -> tuple[list[str], bool, list[str]]:
    return (list(found.tags), found.tags_every, list(found.exclude_tags))


def test_the_memory_and_knowledge_legs_carry_the_tag_filter() -> None:
    """Fails when the memory or the knowledge leg is built without `tags_every` or
    `exclude_tags`: its section would serve rows carrying any one of the tags, or the
    rows the request left out."""
    asked = _input(**FILTER)
    plan: Any = SimpleNamespace(
        input=asked,
        org=ORG,
        namespace=HOME,
        query=asked.query,
        top_k=asked.top_k,
        namespace_scope="all_mine",
        parked=None,
        exclude=Seen(),
    )
    assert _filter(fanout._memory_input(plan)) == ASKED
    assert _filter(loom_plan.knowledge_input(asked, "all_mine")) == ASKED
    # A search that names neither field asks for any one of its tags and leaves none out.
    bare = _input(tags=["kind:decision"])
    assert _filter(loom_plan.knowledge_input(bare, "all_mine")) == (["kind:decision"], False, [])


async def test_the_scoped_repositorys_decisions_carry_the_tag_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the decisions of the scoped repository are searched without the tag
    filter, which would merge a decision carrying an excluded tag, or one carrying only
    one of the tags, into a filtered memory section."""
    inputs: list[MemorySearchInput] = []

    async def search(inp: MemorySearchInput) -> MemorySearchOutput:
        inputs.append(inp)
        return MemorySearchOutput(results=[], embedding_model="fake", abstain=True)

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", search)
    home = MemorySearchInput(
        org=ORG,
        namespace=HOME,
        agent="*",
        query="retry policy",
        tags=ASKED[0],
        tags_every=True,
        exclude_tags=ASKED[2],
    )
    assert await repo_decisions.search_repo_decisions(home, "code-kj") is None
    assert [(i.namespace, _filter(i)) for i in inputs] == [("code-kj", ASKED)]


async def test_the_scoped_repositorys_documents_leave_out_the_excluded_tags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the scoped repository's documents are searched without the excluded
    tags, which would merge a document carrying one into the knowledge section. They
    join a search whatever tags it requires, so they take no `tags` or `tags_every`."""
    asked: list[KnowledgeSearchInput] = []

    async def resolve_search(inp: KnowledgeSearchInput) -> Any:
        asked.append(inp)
        return SimpleNamespace(namespaces=(inp.namespace,))

    monkeypatch.setattr("server.knowledge.app.knowledge_search.resolve_search", resolve_search)
    know = loom_plan.knowledge_input(_input(**FILTER), "all_mine")
    await repo_docs.resolve_repo_search(know, repo_namespace="code-kj")
    assert [(i.namespace, _filter(i)) for i in asked] == [
        (HOME, ASKED),
        ("code-kj", ([], False, ["wip"])),
    ]


async def test_a_search_at_another_time_carries_the_tag_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a search with a time field reads the version history without the tag
    filter: it would serve the rows the request left out as they stood then."""
    from server.memory.app.search import past_time

    asked: list[MemorySearchInput] = []

    class _Asked(Exception):
        pass

    async def search_at(inp: MemorySearchInput, *_args: Any, **_kwargs: Any) -> Any:
        asked.append(inp)
        raise _Asked

    monkeypatch.setattr(past_time, "search_at", search_at)
    instants: Any = object()
    with pytest.raises(_Asked):
        await handler._search_at(_input(**FILTER), instants)
    assert [_filter(i) for i in asked] == [ASKED]


def test_the_every_tag_switch_is_taken_without_tags() -> None:
    """Fails when `tags_every` without `tags`, which a client may send from a default,
    is refused: it narrows nothing, so the search answers as without it."""
    assert _input(tags_every=True).tags_every
    assert _filter(loom_plan.knowledge_input(_input(tags_every=True), "all_mine")) == (
        [],
        True,
        [],
    )


def test_at_most_64_tags_are_excluded() -> None:
    """Fails when the request takes more excluded tags than `memory.search` and
    `knowledge.search` accept, which would refuse the leg instead of the request."""
    assert len(_input(exclude_tags=[f"t{i}" for i in range(64)]).exclude_tags) == 64
    with pytest.raises(ValidationError):
        _input(exclude_tags=[f"t{i}" for i in range(65)])


def test_a_blank_tag_is_dropped_where_the_request_is_read() -> None:
    """Fails when a blank tag, which no leg applies, stays in the request: `tags: [""]` or
    `exclude_tags: [""]` would keep the live sources from running and the gap from being
    recorded, as a filter the answer never applied."""
    some = _input(tags=["", "kind:decision"], exclude_tags=["wip", ""])
    assert (some.tags, some.exclude_tags) == (["kind:decision"], ["wip"])
    blank = _input(tags=[""], exclude_tags=[""])
    assert (blank.tags, blank.exclude_tags) == ([], [])
