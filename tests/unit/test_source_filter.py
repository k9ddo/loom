"""A search's source filter (`source_filter`): which sources `sources` and `kinds`
select among those the caller reads, where their documents live and the tags that mark
them there, and the one refusal of a name the caller cannot read, which tells no one
whether it exists."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Sequence
from typing import Any

import pytest

from server.core.errors import LimitExceededError, ValidationError, unknown_source
from server.knowledge.app import source_filter
from server.knowledge.app.search import HybridSearchQuery, _filters
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource, home
from server.settings import settings
from server.transport.mcp_refusals import refusal_result

ORG = "acme"
READABLE = ["team", "team-acl"]


def _source(
    name: str,
    namespace: str = "team",
    *,
    kind: str = "wiki",
    access: str = "namespace",
    mirror: str = "",
) -> KnowledgeSource:
    return KnowledgeSource(
        org=ORG,
        namespace=namespace,
        name=name,
        kind=kind,
        source_id=f"id-{name}",
        access=access,
        mirror=mirror,
        config={"paused": True} if name == "paused-docs" else {},
    )


# Every active source of the deployment, readable or not.
REGISTRY = [
    _source("team-wiki"),
    _source("team-docs", kind="drive"),
    _source("team-tickets", kind="tracker"),
    _source("paused-docs"),
    _source("restricted-docs", "team-acl", kind="drive", access=MIRRORED_ACCESS, mirror="mirror-1"),
    _source("unhomed-docs", "team-acl", kind="drive", access=MIRRORED_ACCESS),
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


def _resolve(sources: Sequence[str] = (), kinds: Sequence[str] = (), **more: Any) -> Any:
    return asyncio.run(source_filter.resolve(ORG, READABLE, sources=sources, kinds=kinds, **more))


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


def test_another_orgs_source_in_a_namespace_of_the_same_name_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Another org registers `partner-wiki` on its own `team` namespace. Fails when the
    registry is read for any org but the caller's, so that source is selected by its name
    or its kind, or named among the suggestions."""
    rows = [_source("team-wiki"), dataclasses.replace(_source("partner-wiki"), org="globex")]

    async def active(org: str, namespaces: list[str], **_k: Any) -> list[KnowledgeSource]:
        return [s for s in rows if s.org == org and s.namespace in namespaces]

    monkeypatch.setattr(source_filter.store, "active_sources_in", active)
    refused = _refusal(["partner-wiki"])
    detail = refused.to_detail()
    assert (detail["reason"], detail["index"]) == ("unknown_source", 0)
    assert "partner-wiki" not in detail["nearest"] and "partner-wiki" not in refused.message
    assert [s.name for s in _resolve(kinds=["wiki"]).sources] == ["team-wiki"]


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
    assert none.sources == () and none.homes == () and none.namespaces == frozenset()
    assert _resolve() is None


def test_the_homes_mark_a_sources_documents_where_they_live(
    registry: list[KnowledgeSource],
) -> None:
    """Fails when the selection's homes are not `sources.home`'s (a namespace source's
    name tag in its namespace, a mirrored source's id tag in its mirror), keep a
    mirrored source whose mirror is not known, or the selection does not name the
    namespaces the sources sit in."""
    chosen = _resolve(["team-wiki", "restricted-docs", "unhomed-docs"])
    wiki, restricted = REGISTRY[0], REGISTRY[4]
    assert chosen.homes == tuple(sorted([home(wiki), home(restricted)]))
    assert chosen.homes == (
        ("mirror-1", "source-id:id-restricted-docs"),
        ("team", "source:team-wiki"),
    )
    assert chosen.namespaces == frozenset({"team", "team-acl"})


def test_a_source_name_keeps_documents_only_in_its_own_namespace(
    registry: list[KnowledgeSource],
) -> None:
    """Two namespaces each register a source named `notes`, a wiki in one and a drive in
    the other. Fails when a filter on the wiki kind, which also selects a source of the
    drive's namespace, keeps the drive's documents: the term binds each tag to its
    namespace, and leaves the tags alone first for the bloom index."""
    registry[:] = [
        _source("notes", "team"),
        _source("notes", "team-acl", kind="drive"),
        _source("handbook", "team-acl"),
    ]
    chosen = _resolve(kinds=["wiki"])
    assert chosen.homes == (("team", "source:notes"), ("team-acl", "source:handbook"))
    where, params = _filters(
        HybridSearchQuery(
            org=ORG,
            namespaces=tuple(READABLE),
            embedding_model="m",
            query_vec=[],
            top_k=5,
            source_homes=chosen.homes,
        )
    )
    [term] = [w for w in where if "src_homes" in w]
    assert term.startswith("hasAny(tags, {src_tags:Array(String)}) AND ")
    assert "arrayMap(t -> (namespace, t), tags)" in term
    assert params["src_tags"] == ["source:handbook", "source:notes"]
    # The drive in `team-acl` carries `source:notes`, a tag the filter names, but not in
    # its namespace: no pair keeps it.
    assert ("team-acl", "source:notes") not in params["src_homes"]


def test_a_later_page_selects_what_is_left_of_its_sources(
    registry: list[KnowledgeSource],
) -> None:
    """Fails when a page of a listing whose source was removed since its first page is
    refused, so its parked hits are lost, or the removed name selects anything."""
    registry[:] = [s for s in registry if s.name != "team-docs"]
    left = _resolve(["team-wiki", "team-docs"], refuse=False)
    assert [s.name for s in left.sources] == ["team-wiki"]
    assert _resolve(["team-docs"], refuse=False).homes == ()
    _refusal(["team-docs"])


def test_a_list_past_its_setting_is_refused_naming_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a list longer than `search_sources_max`, or a `top_k` past
    `search_top_k_max`, passes, or the refusal does not name the setting."""
    monkeypatch.setattr(settings, "search_sources_max", 2)
    source_filter.check_limits(top_k=settings.search_top_k_max, sources=["a", "b"], kinds=[])
    for top_k, sources, kinds, field in (
        (settings.search_top_k_max + 1, [], [], "top_k"),
        (5, ["a", "b", "c"], [], "sources"),
        (5, [], ["a", "b", "c"], "kinds"),
    ):
        with pytest.raises(LimitExceededError) as refused:
            source_filter.check_limits(top_k=top_k, sources=sources, kinds=kinds)
        detail = refused.value.to_detail()
        assert detail["field"] == field and detail["reason"] == "limit_exceeded"
        assert detail["setting"] in refused.value.message
