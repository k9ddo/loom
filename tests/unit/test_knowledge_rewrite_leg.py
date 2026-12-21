"""The rewrite leg of a document search (`rewrite: "on"`): when it runs, the vector of
the query and the model's hypothetical answer; when it cannot, the request served off
with the reason in `applied`, and no model call where none may be made."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.knowledge.app import rewrite_leg
from server.observability import degradations
from server.settings import settings


def _input(**fields: Any) -> KnowledgeSearchInput:
    return KnowledgeSearchInput.model_validate(
        {"org": "acme", "namespace": "team", "query": "how do deploys roll back", **fields}
    )


class _Model:
    """A model whose answer is `answer`, or which raises `error`; counts its calls."""

    def __init__(self, answer: str = "", error: Exception | None = None) -> None:
        self.answer, self.error, self.calls = answer, error, 0

    async def complete(self, **_kwargs: Any) -> SimpleNamespace:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return SimpleNamespace(text=self.answer)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> tuple[_Model, list[str]]:
    model, embedded = _Model("A deploy rolls back by redeploying the previous image."), []

    async def embed(_embedder: object, text: str) -> list[float]:
        embedded.append(text)
        return [0.5, 0.5]

    monkeypatch.setattr(settings, "search_rewrite_enabled", True)
    monkeypatch.setattr("server.llm.client.get_llm_client", lambda: model)
    monkeypatch.setattr(rewrite_leg, "get_embedder", object)
    monkeypatch.setattr(rewrite_leg, "bounded_embed", embed)
    return model, embedded


async def test_a_rewrite_ranks_by_the_query_and_its_hypothetical_answer(
    world: tuple[_Model, list[str]],
) -> None:
    """Fails when the leg's vector is not the query embedded with the model's answer, or
    a search that ran it names it served otherwise."""
    model, embedded = world
    assert await rewrite_leg.resolve(_input(rewrite="on")) == ([0.5, 0.5], None)
    assert embedded == [f"how do deploys roll back\n{model.answer}"]
    assert await rewrite_leg.resolve(_input()) == ([], None)
    assert model.calls == 1


@pytest.mark.parametrize(
    ("fields", "setting", "reason"),
    [
        ({"order": "recent"}, None, "order_recent"),
        ({"search_mode": "lexical"}, None, "search_mode"),
    ],
)
async def test_a_search_with_no_vector_ranking_is_served_without_a_rewrite(
    world: tuple[_Model, list[str]], fields: dict[str, str], setting: str | None, reason: str
) -> None:
    """Fails when a search ordered by date, or lexical only, calls the model for a leg
    nothing would rank by, or does not say why it served none."""
    model, _ = world
    vector, off = await rewrite_leg.resolve(_input(rewrite="on", **fields))
    assert vector == [] and off is not None
    assert (off.field, off.requested, off.served, off.setting, off.reason) == (
        "rewrite",
        "on",
        "off",
        setting,
        reason,
    )
    assert model.calls == 0


async def test_the_setting_off_serves_no_rewrite_and_names_itself(
    world: tuple[_Model, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a deployment that turned the leg off still calls the model, or the
    answer does not name the setting that served it off."""
    model, _ = world
    monkeypatch.setattr(settings, "search_rewrite_enabled", False)
    vector, off = await rewrite_leg.resolve(_input(rewrite="on"))
    assert vector == [] and off is not None
    assert (off.served, off.setting, off.reason) == ("off", "search_rewrite_enabled", None)
    assert model.calls == 0


async def test_a_read_that_may_call_no_model_serves_no_rewrite(
    world: tuple[_Model, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a read under `reads_llm_free` calls the model for its rewrite."""
    model, _ = world
    monkeypatch.setattr(rewrite_leg, "reads_llm_free", lambda: True)
    vector, off = await rewrite_leg.resolve(_input(rewrite="on"))
    assert vector == [] and off is not None and off.setting == "reads_llm_free"
    assert model.calls == 0


@pytest.mark.parametrize("error", [TimeoutError(), RuntimeError("provider down")])
async def test_a_model_that_fails_or_outlasts_its_bound_serves_the_search_without_it(
    world: tuple[_Model, list[str]], error: Exception
) -> None:
    """Fails when a failed or slow model call fails the search, leaves no degradation
    note, or the answer reads as rewritten."""
    model, embedded = world
    model.error = error
    with degradations.scoped():
        vector, off = await rewrite_leg.resolve(_input(rewrite="on"))
        noted = degradations.current()
    assert vector == [] and off is not None and off.reason == "no_answer"
    assert any("knowledge.search: hyde_dropped" in note for note in noted)
    assert embedded == []


async def test_an_answer_that_cannot_be_embedded_serves_the_search_without_it(
    world: tuple[_Model, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an embedder failure on the rewrite fails the search, or leaves no
    degradation note."""

    async def broken(_embedder: object, _text: str) -> list[float]:
        raise RuntimeError("embedder down")

    monkeypatch.setattr(rewrite_leg, "bounded_embed", broken)
    with degradations.scoped():
        vector, off = await rewrite_leg.resolve(_input(rewrite="on"))
        noted = degradations.current()
    assert vector == [] and off is not None and off.reason == "embed_failed"
    assert any("knowledge.search: rewrite_dropped" in note for note in noted)
