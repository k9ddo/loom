"""What a reader is told of replaces links: each document's replacer, of the live ones the
one they read first, then the newest edge; a replacer they cannot read by
`readable: false` alone; each document a page replaces, with whether it is live; and the
replacer each edge names, for a history's `replaced` closes.

A defect these fail on: a reader told the address or title of a replacer they cannot
read; a deleted replacer served (its link waits for the links leg to end it); a readable
replacer passed over for an unreadable one; a replaced document deleted by a rename
served as live; an ended link served as a replacer, or a history close whose ended link
names nothing; a failed links read that fails the list it serves; a get of a deleted
address that waits for a marks read it serves nothing of."""

from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.knowledge.app import link_targets, links_read
from server.knowledge.app.links_read import PageLinks
from server.knowledge.domain import document_links as rules
from server.knowledge.domain.mark_notes import ServedReplacer
from server.knowledge.store import document_links, documents
from server.knowledge.store.document_links import LinkRow
from server.observability import degradations

ORG, NS = "acme", "docs"
OLD = (NS, "kb/old.md")
ENDED = datetime(2026, 12, 1, 9, 0)


def _link(page: tuple[str, str], target: tuple[str, str], *, version: int, **over: Any) -> LinkRow:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": page[0],
        "source_uri": page[1],
        "kind": "replaces",
        "edge_id": f"{page[0]}/{page[1]}",
        "declared_by": "field",
        "target_namespace": target[0],
        "target_uri": target[1],
        "target_key": rules.target_key(ORG, *target),
        "target_user_id": "-",
        "version": version,
    }
    return document_links.link_row(**(fields | over))


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> dict[str, set[tuple[str, str]]]:
    state: dict[str, set[tuple[str, str]]] = {"readable": set(), "live": set()}

    async def readable(org: str, targets: Any) -> set[tuple[str, str]]:
        return set(targets) & state["readable"]

    async def page_documents(org: str, addresses: Any) -> list[dict[str, Any]]:
        return [
            {"namespace": a[0], "source_uri": a[1], "title": f"T {a[1]}"}
            for a in addresses
            if a in state["live"]
        ]

    monkeypatch.setattr(link_targets, "readable", readable)
    monkeypatch.setattr(documents, "page_documents", page_documents)
    return state


@pytest.mark.asyncio
async def test_the_replacer_is_a_live_one_the_reader_reads_then_the_newest(
    world: dict[str, set[tuple[str, str]]],
) -> None:
    mine, theirs, gone = (NS, "kb/new.md"), ("private", "kb/newer.md"), (NS, "kb/deleted.md")
    world["readable"] = {mine, gone}
    world["live"] = {mine, theirs}
    naming = [
        _link(mine, OLD, version=1),
        _link(theirs, OLD, version=3),
        _link(gone, OLD, version=5),
    ]
    served = await links_read.serve(ORG, PageLinks({}, naming))
    assert served.replaced_by == {
        OLD: ServedReplacer(True, NS, "kb/new.md", "kb/new.md", "T kb/new.md")
    }
    world["readable"] = {gone}
    served = await links_read.serve(ORG, PageLinks({}, naming))
    assert served.replaced_by == {OLD: ServedReplacer(False)}
    out = links_read.replaced_by_out(served.replaced_by[OLD])
    assert out is not None and out.model_dump() == {
        "readable": False,
        "namespace": "",
        "source_uri": "",
        "title": "",
    }


@pytest.mark.asyncio
async def test_a_replacer_in_another_namespace_is_named_with_it(
    world: dict[str, set[tuple[str, str]]],
) -> None:
    other = ("team", "kb/new.md")
    world["readable"] = world["live"] = {other}
    served = await links_read.serve(ORG, PageLinks({}, [_link(other, OLD, version=1)]))
    assert served.replaced_by[OLD].display == "team/kb/new.md"


@pytest.mark.asyncio
async def test_a_page_serves_what_it_replaces_readable_first_with_whether_each_is_live(
    world: dict[str, set[tuple[str, str]]],
) -> None:
    page = (NS, "kb/new.md")
    renamed, hidden, ended = (NS, "kb/renamed.md"), ("private", "kb/x.md"), (NS, "kb/ended.md")
    world["readable"] = {OLD, renamed, ended}
    world["live"] = {OLD}
    rows = [
        _link(page, hidden, version=1, edge_id="e1"),
        _link(page, renamed, version=1, edge_id="e2", declared_by="frontmatter"),
        _link(page, OLD, version=1, edge_id="e3"),
        _link(page, ended, version=2, edge_id="e4", tombstoned_at=ENDED),
    ]
    served = await links_read.serve(ORG, PageLinks({page: rows}))
    got = [r.model_dump() for r in served.replaces[page]]
    assert got == [
        {
            "readable": True,
            "declared_by": "field",
            "namespace": NS,
            "source_uri": "kb/old.md",
            "title": "T kb/old.md",
            "live": True,
        },
        {
            "readable": True,
            "declared_by": "frontmatter",
            "namespace": NS,
            "source_uri": "kb/renamed.md",
            "title": "",
            "live": False,
        },
        {
            "readable": False,
            "declared_by": "field",
            "namespace": "",
            "source_uri": "",
            "title": "",
            "live": False,
        },
    ]
    assert served.derived_from == {}


@pytest.mark.asyncio
@pytest.mark.document_anchors  # the unit conftest answers `replacers` with none otherwise
async def test_replacers_reads_the_links_naming_the_documents_once(
    world: dict[str, set[tuple[str, str]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[Any] = []
    page = (NS, "kb/new.md")
    world["readable"] = world["live"] = {page}

    async def naming(org: str, docs: Any, *, kind: str, limit: int, **_: Any) -> list[LinkRow]:
        calls.append((sorted(docs), kind))
        return [_link(page, OLD, version=1)]

    monkeypatch.setattr(document_links, "naming", naming)
    got = await links_read.replacers(ORG, [OLD, (NS, "kb/other.md")])
    assert calls == [([OLD, (NS, "kb/other.md")], "replaces")]
    assert set(got) == {OLD} and got[OLD].readable
    assert await links_read.replacers(ORG, []) == {}


@pytest.mark.asyncio
async def test_an_ended_link_replaces_nothing_but_still_names_its_replacer(
    world: dict[str, set[tuple[str, str]]],
) -> None:
    mine, hidden = (NS, "kb/new.md"), ("private", "kb/x.md")
    world["readable"] = world["live"] = {mine}
    naming = [
        _link(mine, OLD, version=2, edge_id="e1", tombstoned_at=ENDED),
        _link(hidden, OLD, version=1, edge_id="e2", tombstoned_at=ENDED),
    ]
    served = await links_read.serve(ORG, PageLinks({}, naming))
    assert served.replaced_by == {}
    assert served.replacer_of_edge == {
        "e1": ServedReplacer(True, NS, "kb/new.md", "kb/new.md", "T kb/new.md"),
        "e2": ServedReplacer(False),
    }
    world["live"] = set()  # the replacer was deleted: its address stays, its title goes
    served = await links_read.serve(ORG, PageLinks({}, naming))
    assert served.replacer_of_edge["e1"] == ServedReplacer(True, NS, "kb/new.md", "kb/new.md")


@pytest.mark.asyncio
async def test_a_history_reads_the_ended_links_naming_its_documents(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, bool]] = []

    async def of_documents(org: str, docs: Any, **_: Any) -> list[LinkRow]:
        return []

    async def naming(org: str, docs: Any, *, kind: str, include_ended: bool, **_: Any) -> Any:
        calls.append((kind, include_ended))
        return []

    monkeypatch.setattr(document_links, "of_documents", of_documents)
    monkeypatch.setattr(document_links, "naming", naming)
    await links_read.page_links(ORG, [OLD], replaced_by=True)
    await links_read.page_links(ORG, [OLD], replaced_by=True, include_ended=True)
    assert calls == [("replaces", False), ("replaces", True)]


@pytest.mark.asyncio
@pytest.mark.document_anchors  # the unit conftest answers `replacers` with none otherwise
async def test_a_failed_replacers_read_serves_none_and_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def naming(*_a: Any, **_k: Any) -> list[LinkRow]:
        raise OSError("reverse table unread")

    monkeypatch.setattr(document_links, "naming", naming)
    assert await links_read.replacers(ORG, [OLD]) == {}
    assert degradations.current() == ["knowledge: links_unread (OSError)"]


@pytest.mark.asyncio
@pytest.mark.document_anchors
async def test_the_replacers_among_a_searchs_hits_are_read_once_with_both_ends_among_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a replacer outside the hits folds a hit, a document names itself, the
    replacer of two is not the first by address, or the read runs for a lone hit."""
    new, newer, outside = (NS, "kb/new.md"), (NS, "kb/a-newer.md"), ("other", "kb/x.md")
    other = (NS, "kb/other.md")
    calls: list[Any] = []

    async def naming(org: str, docs: Any, *, kind: str, limit: int, **_: Any) -> list[LinkRow]:
        calls.append((sorted(docs), kind))
        return [
            _link(new, OLD, version=1, edge_id="e1"),
            _link(newer, OLD, version=1, edge_id="e2"),
            _link(outside, other, version=1, edge_id="e3"),
            _link(new, new, version=1, edge_id="e4"),
        ]

    monkeypatch.setattr(document_links, "naming", naming)
    hits = [OLD, new, newer, other]
    assert await links_read.replaced_among(ORG, hits) == {OLD: newer}
    assert calls == [(sorted(hits), "replaces")]
    assert await links_read.replaced_among(ORG, [OLD]) == {}
    assert len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.document_anchors
async def test_a_failed_read_of_the_replacers_among_hits_folds_none_and_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def naming(*_a: Any, **_k: Any) -> list[LinkRow]:
        raise OSError("reverse table unread")

    monkeypatch.setattr(document_links, "naming", naming)
    assert await links_read.replaced_among(ORG, [OLD, (NS, "kb/new.md")]) == {}
    assert degradations.current() == ["knowledge: links_unread (OSError)"]


@pytest.mark.asyncio
async def test_a_get_of_a_deleted_address_reads_only_its_replacer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing address has no marks: a get of it never waits for the marks read
    started beside the row's (here one that never ends)."""
    from server.knowledge.api.models_knowledge import KnowledgeGetInput
    from server.knowledge.app import document_reads, marks_read, source_access

    async def marks_for(*_a: Any, **_k: Any) -> Any:
        await asyncio.Event().wait()

    async def replacers(org: str, docs: Any) -> dict[tuple[str, str], ServedReplacer]:
        return {OLD: ServedReplacer(True, NS, "kb/new.md", "kb/new.md", "New")} if docs else {}

    monkeypatch.setattr(marks_read, "marks_for", marks_for)
    monkeypatch.setattr(links_read, "replacers", replacers)
    monkeypatch.setattr(
        source_access, "prepare", AsyncMock(return_value=SimpleNamespace(marked=False))
    )
    monkeypatch.setattr(documents, "get_one", AsyncMock(return_value=None))
    get = KnowledgeGetInput(org=ORG, namespace=NS, source_uri=OLD[1])
    out = await asyncio.wait_for(document_reads.handle_knowledge_get(get), 5)
    assert out.found is False and out.replaced_by is not None
    assert (out.replaced_by.source_uri, out.replaced_by.title) == ("kb/new.md", "New")
