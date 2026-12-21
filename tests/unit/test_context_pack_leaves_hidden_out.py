"""The context pack's knowledge section reads no passage the original hid: its search is
an agent's (`include_hidden` unset), and the query its legs run scopes `hidden = 0`
(`context_pack.handle_context_pack`, `knowledge_search._namespaces_search`,
`search._common_where`).

A defect these fail on: a pack that asks its knowledge search for hidden passages, and a
search request whose legs run without the hidden scope. CH-free: the legs are stopped
where they would read.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from server.core import request_work
from server.knowledge.app import knowledge_search, search, search_legs, source_access
from server.memory.api.models_context import ContextPackInput
from server.memory.app import context_pack


class _Stop(Exception):
    pass


@pytest.fixture
def asked(monkeypatch: pytest.MonkeyPatch) -> Any:
    token = request_work._current.set(None)
    request_work.begin()
    seen = SimpleNamespace(inputs=[], queries=[])

    async def resolve(input: Any) -> knowledge_search.SearchRequest:
        seen.inputs.append(input.model_copy(deep=True))
        return knowledge_search.SearchRequest(input.model_copy(deep=True), ("docs",), ())

    async def prepare(
        org: str, namespaces: Any, *, keeps_stale: bool = False, counts_left_out: bool = False
    ) -> source_access.ReadPlan:
        return source_access.ReadPlan(org, keeps_stale=keeps_stale)

    async def gather(_state: Any, *_prepared: Any) -> tuple[None, None]:
        return None, None

    monkeypatch.setattr(knowledge_search, "resolve_search", resolve)
    monkeypatch.setattr(source_access, "prepare", prepare)
    monkeypatch.setattr(context_pack, "_gather_sections", gather)

    async def collect(base: search.HybridSearchQuery, *_: Any, **__: Any) -> Any:
        seen.queries.append(base)
        raise _Stop

    class _Embedder:
        model_name, dim = "m", 4

        async def embed(self, text: str) -> list[float]:
            return [0.5] * 4

    monkeypatch.setattr(search_legs, "collect", collect)
    monkeypatch.setattr(knowledge_search, "get_embedder", lambda: _Embedder())
    yield seen
    request_work._current.reset(token)


async def test_the_pack_searches_knowledge_as_an_agent_and_its_legs_leave_hidden_out(
    asked: Any,
) -> None:
    await context_pack.handle_context_pack(
        ContextPackInput(
            org="acme",
            namespace="docs",
            agent="reader",
            include_knowledge=True,
            only_sections=["knowledge"],
            query="refund policy",
        )
    )
    (input,) = asked.inputs
    assert input.include_hidden is False

    request = knowledge_search.SearchRequest(input, ("docs",), ())
    with pytest.raises(_Stop):
        await knowledge_search.run_checked_search(request, source_access.ReadPlan("acme"))

    (query,) = asked.queries
    where, _params = search._common_where(query)
    assert "hidden = 0" in where
