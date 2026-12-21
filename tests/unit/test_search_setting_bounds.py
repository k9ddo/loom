"""The search ops' `top_k`, `sources` and `kinds` against the live settings that bound
them: each wire bound is the largest value its setting takes, so a build that reads the
setting and one that does not accept the same requests, and a request past the setting
is refused naming it."""

from __future__ import annotations

import asyncio
from typing import Any

import annotated_types
import pytest
from pydantic import BaseModel

from server.core.errors import LimitExceededError
from server.knowledge.api.models_docset import SOURCE_FILTER_WIRE_MAX
from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import knowledge_search
from server.knowledge.domain.documents import SEARCH_TOP_K_WIRE_MAX
from server.memory.api.models_loom_search import SearchInput
from server.settings import Settings, settings

MODELS: tuple[type[BaseModel], ...] = (SearchInput, KnowledgeSearchInput)


def _bound(model: type[BaseModel], field: str, kind: type[Any], name: str) -> Any:
    """The `name` bound (`le`, `max_length`) `field` of `model` declares."""
    [bound] = [m for m in model.model_fields[field].metadata if isinstance(m, kind)]
    return getattr(bound, name)


def test_each_wire_bound_is_its_setting_s_largest_value() -> None:
    """Fails when a search op's `top_k`, `sources` or `kinds` accepts on the wire another
    largest value than its setting's: a lower one refuses with a pydantic body what the
    setting allows, a higher one lets a raised setting past what a replica validates."""
    top_k_max = _bound(Settings, "search_top_k_max", annotated_types.Le, "le")
    sources_max = _bound(Settings, "search_sources_max", annotated_types.Le, "le")
    assert (SEARCH_TOP_K_WIRE_MAX, SOURCE_FILTER_WIRE_MAX) == (top_k_max, sources_max)
    for model in MODELS:
        assert _bound(model, "top_k", annotated_types.Le, "le") == top_k_max, model
        for field in ("sources", "kinds"):
            assert _bound(model, field, annotated_types.MaxLen, "max_length") == sources_max


def test_a_knowledge_search_past_a_setting_is_refused_naming_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `knowledge.search` serves a `top_k`, or a list of sources or kinds, one
    past its setting, or refuses it without naming the setting and its value, or reads
    anything first."""

    async def unread(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a refused search read its scope")

    monkeypatch.setattr(knowledge_search, "resolve_search", unread)
    monkeypatch.setattr(settings, "search_top_k_max", 20)
    monkeypatch.setattr(settings, "search_sources_max", 2)
    for field, sent, setting, limit in (
        ("top_k", 21, "search_top_k_max", 20),
        ("sources", ["a", "b", "c"], "search_sources_max", 2),
        ("kinds", ["a", "b", "c"], "search_sources_max", 2),
    ):
        input = KnowledgeSearchInput(org="acme", namespace="team", query="deploy", **{field: sent})
        with pytest.raises(LimitExceededError) as refused:
            asyncio.run(knowledge_search.handle_knowledge_search(input))
        detail = refused.value.to_detail()
        assert (detail["reason"], detail["field"], detail["setting"]) == (
            "limit_exceeded",
            field,
            setting,
        )
        assert detail["limit"] == limit and setting in refused.value.message
