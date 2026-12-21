"""A search's source filter (`source_filter`): which sources `sources` and `kinds`
select among those the caller reads, the tags that mark their documents, and the one
refusal of a name the caller cannot read, which tells no one whether it exists."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Sequence
from typing import Any

import pytest

from server.core.errors import LimitExceededError, ValidationError, unknown_source
from server.knowledge.app import source_filter
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource
from server.settings import settings
from server.transport.mcp_refusals import refusal_result

ORG = "acme"
READABLE = ["team", "team-acl"]


def _source(
    name: str, namespace: str = "team", *, kind: str = "wiki", access: str = "namespace"
) -> KnowledgeSource:
    return KnowledgeSource(
        org=ORG,
        namespace=namespace,
        name=name,
        kind=kind,
        source_id=f"id-{name}",
        access=access,
        config={"paused": True} if name == "paused-docs" else {},
    )


# Every active source of the deployment, readable or not.
REGISTRY = [
    _source("team-wiki"),
    _source("team-docs", kind="drive"),
    _source("team-tickets", kind="tracker"),
    _source("paused-docs"),
    _source("restricted-docs", "team-acl", kind="drive", access=MIRRORED_ACCESS),
    _source("secret", "finance"),
]


@pytest.fixture
def registry(monkeypatch: pytest.MonkeyPatch) -> list[KnowledgeSource]:
    """The store's active sources, read as `active_sources_in` reads them: only those of
    the namespaces it is asked for."""
    rows = list(REGISTRY)

    async def active(org: str, namespaces: list[str], **_k: Any) -> list[KnowledgeSource]:
        assert org == ORG
        return [s for s in rows if s.namespace in namespaces]

    monkeypatch.setattr(source_filter.store, "active_sources_in", active)
    return rows


def _resolve(sources: Sequence[str] = (), kinds: Sequence[str] = ()) -> Any:
    return asyncio.run(source_filter.resolve(ORG, READABLE, sources=sources, kinds=kinds))


def _refusal(sources: list[str]) -> ValidationError:
    with pytest.raises(ValidationError) as refused:
        _resolve(sources)
    return refused.value


def test_an_unreadable_name_and_a_missing_one_get_the_same_bytes(
    registry: list[KnowledgeSource],
) -> None:
    """Fails when the refusal of a source that sits where the caller cannot read differs
    in any byte from that of a name no source has, or suggests an unreadable name."""
    there = json.dumps(_refusal(["secret"]).to_detail(), sort_keys=True)
    registry[:] = [s for s in registry if s.name != "secret"]
    nowhere = json.dumps(_refusal(["secret"]).to_detail(), sort_keys=True)
    assert there == nowhere
    detail = json.loads(there)
    assert (detail["reason"], detail["field"], detail["index"]) == ("unknown_source", "sources", 0)
    assert "secret" not in detail["nearest"] and "secret" not in detail["message"]


def test_the_refusal_suggests_readable_names_close_to_the_one_sent(
    registry: list[KnowledgeSource],
) -> None:
    """Fails when the suggestions hold an unreadable name or more than five, the message
    does not list them, names the entry sent, or the entry's place is not named."""
    refused = _refusal(["team-wiki", "team-wikki"])
    detail = refused.to_detail()
    assert detail["index"] == 1
    assert detail["nearest"][0] == "team-wiki" and len(detail["nearest"]) <= 5
    assert set(detail["nearest"]) <= {s.name for s in REGISTRY if s.namespace in READABLE}
    assert "Readable sources close to it: team-wiki" in refused.message
    assert "team-wikki" not in refused.message
    far = _refusal(["zzzzzzzz"])
    assert far.to_detail()["nearest"] == []
    assert "No readable source name is close to it" in far.message


def test_a_model_that_reads_only_the_tool_text_sees_the_suggestions() -> None:
    """Fails when the MCP refusal's text, which a host shows the model, leaves out the
    readable names the refusal suggests."""
    text = refusal_result(unknown_source("sources", 0, ["team-wiki", "team-docs"]))["content"][0][
        "text"
    ]
    assert "team-wiki" in text and "team-docs" in text


def test_sources_and_kinds_both_hold(registry: list[KnowledgeSource]) -> None:
    """Fails when a source must satisfy only one of `sources` and `kinds`, an unknown kind
    is refused, or a paused source is not selected."""
    both = _resolve(["team-wiki", "team-docs"], ["drive"])
    assert [s.name for s in both.sources] == ["team-docs"]
    by_kind = _resolve(kinds=["wiki"])
    assert {s.name for s in by_kind.sources} == {"team-wiki", "paused-docs"}
    none = _resolve(kinds=["calendar"])
    assert none.sources == () and none.tags == () and none.namespaces == frozenset()
    assert _resolve() is None


def test_the_tags_mark_a_sources_documents_where_they_live(
    registry: list[KnowledgeSource],
) -> None:
    """Fails when a namespace source is not kept by its name tag, or a mirrored source's
    copies by its id tag, or the selection does not name the namespaces they sit in."""
    chosen = _resolve(["team-wiki", "restricted-docs"])
    assert chosen.tags == ("source-id:id-restricted-docs", "source:team-wiki")
    assert chosen.namespaces == frozenset({"team", "team-acl"})


def test_a_list_past_its_setting_is_refused_naming_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a list longer than `search_sources_max`, more refs to exclude than
    `search_exclude_max`, or a `top_k` past `search_top_k_max`, passes, or the refusal
    does not name the setting."""
    monkeypatch.setattr(settings, "search_sources_max", 2)
    monkeypatch.setattr(settings, "search_exclude_max", 2)
    source_filter.check_limits(
        top_k=settings.search_top_k_max, sources=["a", "b"], kinds=[], exclude=["a", "b"]
    )
    for top_k, sources, kinds, exclude, field in (
        (settings.search_top_k_max + 1, [], [], [], "top_k"),
        (5, ["a", "b", "c"], [], [], "sources"),
        (5, [], ["a", "b", "c"], [], "kinds"),
        (5, [], [], ["a", "b", "c"], "exclude"),
    ):
        with pytest.raises(LimitExceededError) as refused:
            source_filter.check_limits(top_k=top_k, sources=sources, kinds=kinds, exclude=exclude)
        detail = refused.value.to_detail()
        assert detail["field"] == field and detail["reason"] == "limit_exceeded"
        assert detail["setting"] in refused.value.message
