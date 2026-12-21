"""A relevance search cut by its reply budget parks the hits it left out as references
and serves them on a later page: what a parked list holds, who may read it, how a page
cut again continues in it, and how a reader of another version answers it."""

from __future__ import annotations

import ast
import asyncio
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth.context import principal_of, set_current_auth
from server.auth.jwt import AuthInfo
from server.core.read_envelope import ReplyBudget, bind_budget
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import READ_SCOPE_KEY, stored_read_scope
from server.knowledge.api.models_knowledge import (
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    _SearchHit,
)
from server.knowledge.app import knowledge_search
from server.memory.api.models_loom_search import SearchInput, SearchOutput
from server.memory.api.models_search import MemorySearchInput, _MemorySearchHit
from server.memory.app import search_pages
from server.memory.app.loom_search import parked, sections, tracker_leg
from server.memory.app.search.output import serve_parked_rows
from server.operations.base import Role
from server.tracker.app import parked_reads as tracker_reads

ROOT = Path(__file__).resolve().parents[2]
ORG, NS = "acme", "team"
T0 = datetime(2026, 11, 2, 10, 0, tzinfo=UTC)
# The keys that hold a hit's text or what it is about, which no parked ref may carry.
_TEXT_KEYS = {"content", "content_excerpt", "title", "snippet", "text", "said", "value"}


def _auth(subject: str = "alice", namespaces: tuple[str, ...] = (NS,)) -> AuthInfo:
    return AuthInfo(
        subject=subject,
        org=ORG,
        namespaces=namespaces,
        roles=(Role.VIEWER,),
        is_service_account=False,
    )


@pytest.fixture(autouse=True)
def _caller() -> Any:
    set_current_auth(_auth())
    yield
    set_current_auth(None)


@pytest.fixture
def parked_blobs(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The lists `park` stores, decoded, in place of the async insert."""
    stored: list[dict[str, Any]] = []

    async def store(ch: Any, **row: Any) -> str:
        stored.append({**row, "blob": json.loads(row["content"])})
        return search_pages.page_blob_key(row["content"])

    monkeypatch.setattr(search_pages, "store_page", store)
    monkeypatch.setattr(parked, "get_client", lambda: object())
    return stored


def _memory_hit(key: str, *, chunk: bool = False, identity: bool = True) -> _MemorySearchHit:
    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt=f"what {key} says",
        distance=0.2,
        similarity=0.8,
        rank_score=0.8,
        namespace=NS,
        version=7,
        source="chunk" if chunk else "fact",
    )
    if identity:
        hit._row_identity = ("writer", "-", "-")
    if chunk:
        hit._row_chunk = ("doc://a", "c1", 3, "sha")
    hit._row_version = 7
    return hit


def _document(ref: str, uri: str) -> dict[str, Any]:
    return {
        "ref": ref,
        "source_uri": uri,
        "chunk_idx": 0,
        "content": "the private text of the passage",
        "title": "Quarterly plan",
        "namespace": NS,
        "similarity": 0.7,
    }


def _search_answer(memory: list[_MemorySearchHit]) -> SearchOutput:
    """A `search.query` answer of every parkable section, as its handler gives it."""
    out = SearchOutput.model_validate(
        {
            "memory": {"results": [h.model_dump(mode="json") for h in memory]},
            "knowledge": {
                "results": [
                    # Narrowed to a span of its chunk (`narrow_spans`), ordered by the
                    # reranker, with two chunks of its section folded into it.
                    {
                        **_document("doc-ref-1", "doc://a"),
                        "span": "private text",
                        "span_start": 4,
                        "span_end": 16,
                        "span_similarity": 0.81,
                        "matched_by": ["meaning"],
                        "ranked_by": "rerank:acme-rerank",
                        "siblings_folded": 2,
                    },
                    {
                        **_document("doc-ref-2", "doc://b"),
                        "matched_by": ["words"],
                        "ranked_by": "fusion",
                    },
                ]
            },
            "conversations": {
                "results": [
                    {
                        "ref": "session:s1#3",
                        "thread_id": "s1",
                        "msg_id": "m-3",
                        "content_excerpt": "we moved the launch",
                        "title": "planning chat",
                        "namespace": "",
                        "match": "both",
                    }
                ]
            },
            "tracker": {
                "mode": "search",
                "results": [
                    {
                        "namespace": "tracker-acme",
                        "kind": "issue",
                        "number": 41,
                        "title": "the export crashes",
                        "url": "https://example.com/issues/41",
                    }
                ],
            },
        }
    )
    out._memory_hits = memory
    return out


def _note_documents() -> None:
    """The notes a knowledge render takes for the two document hits, the second a
    mirrored copy, whose stored row the dumped hit no longer names; and the note the
    tracker leg takes for its record, read in another org than the request's."""
    parked.note("knowledge", "doc-ref-1", parked.chunk_ref(NS, "doc://a", 0, 2, 5, None))
    parked.note(
        "knowledge",
        "doc-ref-2",
        parked.chunk_ref(NS, "doc://b", 0, 3, 9, ("mirror-ns", "mirror://b")),
    )
    record = {"namespace": "tracker-acme", "kind": "issue", "number": 41, "title": "t"}
    parked.note_records("acme-qa", {"mode": "search", "results": [record]})


async def test_a_parked_list_holds_addresses_and_no_text(
    parked_blobs: list[dict[str, Any]],
) -> None:
    """Every dropped hit parks as its address: a memory hit as the row a memory search
    page parks, a document by its chunk key (a mirrored copy with its stored row) with
    what the answer set on it, a turn by its ref and a record by its number in the org its
    leg read it in. None but the memory rows holds the hit's text, and the list holds
    nothing a page does not read."""
    memory = [_memory_hit("kept"), _memory_hit("chunk", chunk=True), _memory_hit("bare")]
    memory[2]._row_identity = None
    answer = _search_answer(memory)
    input = SearchInput(org=ORG, namespace=NS, query="launch plan", reply_chars=900)
    with parked.ref_book(), bind_budget(ReplyBudget(900, "call")):
        _note_documents()
        call = await parked.park(
            op="search.query", auth=_auth(), input=input, result=answer, kept=1, dropped=6
        )
    assert call is not None and call.op == "search.query"
    [row] = parked_blobs
    blob = row["blob"]
    assert (row["org"], row["namespace"], row["summary"]) == (
        ORG,
        NS,
        "search parked references",
    )
    assert blob["v"] == parked.PAGE_VERSION_REFS and blob["op"] == "search.query"
    assert blob["principal"] == principal_of(_auth())
    assert [r["section"] for r in blob["refs"]] == [
        "memory",
        "memory",
        "knowledge",
        "knowledge",
        "conversations",
        "tracker",
    ]
    assert set(blob) == {
        "v",
        "op",
        "principal",
        READ_SCOPE_KEY,
        "args",
        "repo",
        "kept",
        "kept_chars",
        "refs",
    }
    # A memory ref is the row a memory search page parks, its identity and version kept.
    assert blob["refs"][0]["row"] == json.loads(json.dumps(search_pages.parked_row(memory[1])))
    assert blob["refs"][1]["row"] == json.loads(json.dumps(search_pages.parked_row(memory[2])))
    assert set(blob["refs"][0]) == {"section", "row"}
    first, mirrored = blob["refs"][2], blob["refs"][3]
    assert (first["uri"], first["chunk"], first["doc_version"]) == ("doc://a", 0, 2)
    assert "stored" not in first
    # A narrowed hit parks its span as offsets in the chunk, never as its text.
    assert first["span_at"] == [4, 16, 0.81] and "span_at" not in mirrored
    assert mirrored["stored"] == ["mirror-ns", "mirror://b"] and mirrored["revision"] == 9
    # What the answer set on each hit beside its chunk, from the hit as served.
    assert (first["matched_by"], first["ranked_by"], first["siblings_folded"]) == (
        ["meaning"],
        "rerank:acme-rerank",
        2,
    )
    assert (mirrored["matched_by"], mirrored["ranked_by"]) == (["words"], "fusion")
    assert "siblings_folded" not in mirrored and "glossary_name" not in first
    assert blob["refs"][4] == {
        "section": "conversations",
        "ns": NS,
        "item": "session:s1#3",
        "msg": "m-3",
        "matched_by": ["both"],
    }
    assert blob["refs"][5] == {
        "section": "tracker",
        "org": "acme-qa",
        "ns": "tracker-acme",
        "item": "41",
        "kind": "issue",
    }
    for ref in blob["refs"][2:]:
        assert not _TEXT_KEYS & set(ref), ref
    assert "launch plan" not in json.dumps(blob["refs"])
    assert "private text" not in json.dumps(blob["refs"])
    # What sizes a page's first window: the items this answer kept within its budget.
    assert (blob["kept"], blob["kept_chars"]) == (1, 900)


async def test_a_page_names_its_list_and_what_validates_the_call(
    parked_blobs: list[dict[str, Any]],
) -> None:
    """The continuation names the page and what lets any build validate the call; the
    list keeps the call's arguments without the page and the budget."""
    input = SearchInput(
        org=ORG, namespace=NS, query="launch plan", reply_chars=900, tags=["plan"], top_k=7
    )
    with parked.ref_book():
        _note_documents()
        call = await parked.park(
            op="search.query",
            auth=_auth(),
            input=input,
            result=_search_answer([_memory_hit("a"), _memory_hit("b")]),
            kept=1,
            dropped=5,
        )
    assert call is not None
    handle = call.arguments["page"]
    assert call.arguments == {
        "page": handle,
        "org": ORG,
        "namespace": NS,
        "query": "launch plan",
        "reply_chars": 900,
    }
    blob_key = search_pages.page_blob_key(parked_blobs[0]["content"])
    assert search_pages.parse_handle(handle) == (blob_key, 0)
    args = parked_blobs[0]["blob"]["args"]
    assert "page" not in args and "reply_chars" not in args
    assert args["tags"] == ["plan"] and args["top_k"] == 7 and args["query"] == "launch plan"


async def test_a_search_by_date_with_no_word_continues_with_its_empty_query(
    parked_blobs: list[dict[str, Any]],
) -> None:
    """A search ordered by date that names a literal needs no word. Its continuation
    keeps the empty query, which the call requires, so the call it names is valid."""
    input = KnowledgeSearchInput(
        org=ORG,
        namespace=NS,
        query="",
        contains="ERR_42",
        order="recent",
        search_mode="lexical",
        reply_chars=500,
    )
    answer = KnowledgeSearchOutput(
        results=[
            _SearchHit(
                ref=f"doc-ref-{i}",
                source_uri=f"doc://{i}",
                chunk_idx=0,
                content="ERR_42 in the export",
                tags=[],
                distance=1.0,
                similarity=0.0,
                namespace=NS,
            )
            for i in (1, 2)
        ],
        embedding_model="m",
    )
    with parked.ref_book():
        _note_documents()
        call = await parked.park(
            op="knowledge.search", auth=_auth(), input=input, result=answer, kept=1, dropped=1
        )
    assert call is not None and call.arguments["query"] == ""
    page = KnowledgeSearchInput.model_validate(call.arguments)
    assert (page.page, page.query) == (call.arguments["page"], "")


async def test_with_no_ref_book_a_document_hit_parks_nothing(
    parked_blobs: list[dict[str, Any]],
) -> None:
    """A document hit parks only with the note its render took: without a bound book
    the note is dropped and the dumped hit is never read for an address."""
    parked.note("knowledge", "doc-ref-1", parked.chunk_ref(NS, "doc://a", 0, 2, 5, None))
    answer = KnowledgeSearchOutput(
        results=[
            _SearchHit(
                ref=f"doc-ref-{i}",
                source_uri=f"doc://{i}",
                chunk_idx=0,
                content="text",
                tags=[],
                distance=0.3,
                similarity=0.7,
                namespace=NS,
            )
            for i in (1, 2)
        ],
        embedding_model="m",
    )
    call = await parked.park(
        op="knowledge.search",
        auth=_auth(),
        input=KnowledgeSearchInput(org=ORG, namespace=NS, query="plan", reply_chars=500),
        result=answer,
        kept=1,
        dropped=1,
    )
    assert call is None and parked_blobs == []


async def test_an_answer_that_is_not_the_one_cut_parks_nothing(
    parked_blobs: list[dict[str, Any]],
) -> None:
    """A replayed answer, or counts that do not match the answer's items, park nothing."""
    input = SearchInput(org=ORG, namespace=NS, query="q", reply_chars=500)
    replayed = {"memory": {"results": [{"memory_key": "a"}, {"memory_key": "b"}]}}
    with parked.ref_book():
        for result, kept, dropped in ((replayed, 1, 1), (_search_answer([]), 1, 9)):
            call = await parked.park(
                op="search.query",
                auth=_auth(),
                input=input,
                result=result,
                kept=kept,
                dropped=dropped,
            )
            assert call is None
    assert parked_blobs == []


async def test_a_page_cut_again_continues_in_its_own_list(
    parked_blobs: list[dict[str, Any]],
) -> None:
    """A page that is cut again names the first ref it left out in the same list, and
    writes no list."""
    answer = KnowledgeSearchOutput(results=[], embedding_model="m")
    blob_key = "page/" + "a" * 20
    answer._parked_page = (blob_key, [3, 4, 6, 9], None)
    input = KnowledgeSearchInput(org=ORG, namespace=NS, query="plan", page="p", reply_chars=500)
    call = await parked.park(
        op="knowledge.search", auth=_auth(), input=input, result=answer, kept=2, dropped=2
    )
    assert call is not None
    assert call.arguments["page"] == blob_key + "@6"
    assert parked_blobs == []
    done = await parked.park(
        op="knowledge.search", auth=_auth(), input=input, result=answer, kept=4, dropped=0
    )
    assert done is None
    # A page that read part of its list continues at the first ref it did not read, also
    # when its reply left nothing out.
    answer._parked_page = (blob_key, [3, 4, 6, 9], 12)
    rest = await parked.park(
        op="knowledge.search", auth=_auth(), input=input, result=answer, kept=4, dropped=0
    )
    assert rest is not None and rest.arguments["page"] == blob_key + "@12"


async def test_sections_run_as_child_tasks_note_into_the_one_book(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The book is bound once around the call: two sections, each run in its own task
    by `run_sections`, note into it, and the caller reads both notes after."""

    class _Noting:
        def __init__(self, name: str) -> None:
            self.name = name

        def applies(self, plan: Any) -> None:
            return None

        async def run(self, plan: Any) -> sections.SectionResult:
            await asyncio.sleep(0)
            parked.note("knowledge", self.name, parked.chunk_ref(NS, self.name, 0, 1, 1, None))
            return sections.SectionResult(self.name, {"results": []}, None)  # type: ignore[arg-type]

    monkeypatch.setattr(sections, "_SECTIONS", {n: _Noting(n) for n in ("one", "two")})

    class _NoDeadline:
        def left(self) -> float:
            return 30.0

    plan: Any = type("Plan", (), {"sections": frozenset({"one", "two"})})()
    with parked.ref_book() as book:
        await sections.run_sections(plan, _NoDeadline())
        assert set(book.notes) == {("knowledge", "one"), ("knowledge", "two")}
    # Outside the bound book a note is dropped.
    parked.note("knowledge", "three", parked.chunk_ref(NS, "three", 0, 1, 1, None))
    assert ("knowledge", "three") not in book.notes


def _page(principal: str, op: str = "knowledge.search", v: int = 3) -> Any:
    return (
        "page/" + "b" * 20,
        0,
        {"v": v, "op": op, "principal": principal, "args": {"org": ORG, "namespace": NS}},
    )


@pytest.mark.parametrize(
    "other",
    [
        _auth(subject="bob"),
        _auth(namespaces=(NS, "other")),
        AuthInfo(
            subject="alice",
            org=ORG,
            namespaces=(NS,),
            roles=(Role.VIEWER,),
            is_service_account=False,
            read_user_id="u-2",
        ),
    ],
)
async def test_a_page_parked_for_another_principal_answers_as_a_missing_one(
    monkeypatch: pytest.MonkeyPatch, other: AuthInfo
) -> None:
    """Another subject, another reach or another read scope gets the answer a missing
    page gets, byte for byte."""

    async def read(op: str, org: str, namespace: str, handle: str) -> Any:
        assert op == "knowledge.search"
        return found

    monkeypatch.setattr(parked, "read_page", read)
    input = KnowledgeSearchInput(org=ORG, namespace=NS, query="plan", page="page/x@0")
    found: Any = None
    missing = await knowledge_search.handle_knowledge_search(input)
    found = _page(principal_of(_auth()))
    set_current_auth(other)
    foreign = await knowledge_search.handle_knowledge_search(input)
    assert missing.model_dump(mode="json") == foreign.model_dump(mode="json")
    assert foreign.abstain_code == "page_expired" and foreign.results == []
    assert await parked.serve_page(op="knowledge.search", found=found) is None
    set_current_auth(_auth())
    # The same page of another op or another version is no page of this one either.
    assert await parked.serve_page(op="search.query", found=found) is None
    stale = _page(principal_of(_auth()), v=2)
    assert await parked.serve_page(op="knowledge.search", found=stale) is None


async def test_a_page_serves_each_section_and_counts_what_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each section's refs are read on their own; a section that raises is listed
    `unavailable` with its error's code, its refs not counted, and the others are still
    served, each with its place in the list."""
    from server.observability import degradations

    async def serve(section: str, asked: Any, blob: Any, refs: Any) -> Any:
        if section == "tracker":
            raise RuntimeError("tracker unreachable")
        served = [(i, {"key": ref["item"]}) for i, ref in refs if ref["item"] != "gone"]
        return served, len(refs) - len(served), []

    noted: list[str] = []
    narrowed: list[tuple[str, list[str]]] = []

    async def narrow(org: str, namespaces: list[str]) -> None:
        narrowed.append((org, namespaces))

    monkeypatch.setattr(parked, "_serve_section", serve)
    monkeypatch.setattr(parked, "narrow_to", narrow)
    monkeypatch.setattr(
        degradations, "partial", lambda op, reason, *_a, **_k: noted.append(f"{op}:{reason}")
    )
    refs = [
        {"section": "conversations", "ns": NS, "item": "first"},
        {"section": "conversations", "ns": NS, "item": "kept"},
        {"section": "tracker", "ns": "tracker-acme", "item": "9"},
        {"section": "conversations", "ns": "other", "item": "gone"},
        {"section": "conversations", "ns": NS, "item": "last"},
    ]
    blob = {
        "v": 3,
        "op": "search.query",
        "principal": principal_of(_auth()),
        "args": {"org": ORG, "namespace": NS, "query": "launch"},
        "refs": refs,
    }
    answer = await parked.serve_page(op="search.query", found=("page/k", 1, blob))
    assert answer is not None
    assert answer.hits("conversations") == [{"key": "kept"}, {"key": "last"}]
    assert answer.at() == [1, 4]
    assert answer.failed == 1
    assert noted == ["search.query:page_section_unread"]
    cov = parked.page_coverage(answer, view="full")
    assert [(leg.leg, leg.state, leg.reason, leg.hits) for leg in cov.legs] == [
        ("conversations", "searched", None, 2),
        ("tracker", "unavailable", "INTERNAL_ERROR", 0),
    ]
    assert cov.withheld == {"changed_since_page": 1} and cov.complete is False
    assert narrowed == [(ORG, ["other", NS, "tracker-acme"])]


async def test_a_tracker_that_cannot_answer_a_page_leaves_its_leg_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page whose tracker cannot answer lists the tracker leg `unavailable`, as a search
    does, and notes it in `degraded`: its records are not counted as changed since the
    page was made, and the page is not complete."""
    from server.observability import degradations
    from server.tracker.app import handlers
    from server.tracker.domain.errors import TrackerUnavailable

    class _Down:
        async def items_by_number(self, org: str, namespace: str, nums: list[int]) -> Any:
            raise TrackerUnavailable("down")

    async def bound(input: Any) -> Any:
        return input

    async def readable_of(org: str, namespaces: Any) -> set[str]:
        return set(namespaces)

    monkeypatch.setattr(handlers.tsource, "tracker_source", lambda org, ns: _Down())
    monkeypatch.setattr(handlers.common, "_bound_input", bound)
    monkeypatch.setattr(tracker_reads, "readable_of", readable_of)
    monkeypatch.setattr(parked, "narrow_to", _no_narrowing)
    record = {"section": "tracker", "org": ORG, "ns": "tracker-acme", "kind": "issue"}
    blob = {
        "v": 3,
        "op": "search.query",
        "principal": principal_of(_auth()),
        "args": {"org": ORG, "namespace": NS, "query": "export crash"},
        "refs": [{**record, "item": "41"}, {**record, "item": "42"}],
    }
    with degradations.scoped() as noted:
        answer = await parked.serve_page(op="search.query", found=("page/k", 0, blob))
    assert answer is not None and answer.hits("tracker") == [] and answer.failed == 0
    cov = parked.page_coverage(answer, view="full")
    assert [(leg.leg, leg.state, leg.reason) for leg in cov.legs] == [
        ("tracker", "unavailable", "BACKEND_UNAVAILABLE")
    ]
    assert cov.withheld == {} and cov.complete is False
    assert len(noted) == 1 and str(noted[0]).startswith("search.query: page_section_unread")


async def test_a_knowledge_page_names_what_it_served_otherwise_than_asked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """What a page's documents were served otherwise than the first call asked is named
    in the page's `applied`, as a search names it."""
    from server.knowledge.domain import lifecycle as lifecycle_domain

    unread = lifecycle_domain.unread("exclude_archived")

    async def read(op: str, org: str, namespace: str, handle: str) -> Any:
        return "page/k", 0, blob

    async def serve(section: str, asked: Any, blob: Any, refs: Any) -> Any:
        return [], len(refs), [unread]

    monkeypatch.setattr(parked, "read_page", read)
    monkeypatch.setattr(parked, "_serve_section", serve)
    monkeypatch.setattr(parked, "narrow_to", _no_narrowing)
    monkeypatch.setattr(knowledge_search, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    args = {"org": ORG, "namespace": NS, "query": "plan", "lifecycle": "exclude_archived"}
    blob = {
        "v": 3,
        "op": "knowledge.search",
        "principal": principal_of(_auth()),
        "args": args,
        "refs": [{"section": "knowledge", "ns": NS, "uri": "doc://a"}],
    }
    page = KnowledgeSearchInput(org=ORG, namespace=NS, query="plan", page="page/k@0")
    out = await knowledge_search.handle_knowledge_search(page)
    assert out.applied == [unread] and out.abstain_code is None


async def test_a_tracker_record_read_in_another_org_narrows_that_orgs_consent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page narrows the request's capture to each namespace it carries text from in the
    org that holds it: a tracker record's in the org it was read in, every other ref's in
    the request's org."""
    narrowed: list[tuple[str, list[str]]] = []

    async def narrow(org: str, namespaces: list[str]) -> None:
        narrowed.append((org, namespaces))

    async def serve(section: str, asked: Any, blob: Any, refs: Any) -> Any:
        return [], len(refs), []

    monkeypatch.setattr(parked, "narrow_to", narrow)
    monkeypatch.setattr(parked, "_serve_section", serve)
    refs = [
        {"section": "memory", "row": _row("kept", namespace="other")},
        {"section": "tracker", "org": "acme-qa", "ns": "tracker-qa", "item": "9"},
        {"section": "tracker", "org": ORG, "ns": "tracker-acme", "item": "4"},
    ]
    blob = {
        "v": 3,
        "op": "search.query",
        "principal": principal_of(_auth()),
        "args": {"org": ORG, "namespace": NS, "query": "launch"},
        "refs": refs,
    }
    assert await parked.serve_page(op="search.query", found=("page/k", 0, blob)) is not None
    assert sorted(narrowed) == [
        ("acme", ["other", NS, "tracker-acme"]),
        ("acme-qa", ["tracker-qa"]),
    ]


async def test_an_answer_at_another_time_parks_nothing(
    parked_blobs: list[dict[str, Any]],
) -> None:
    """A page reads today's rows, so an answer at another time parks none of the hits its
    cut left out and names no page."""
    memory = [_memory_hit("kept"), _memory_hit("dropped")]
    for instant in ({"as_of": "2026-01-02T00:00:00Z"}, {"known_as_of": "2026-01-02T00:00:00Z"}):
        input = SearchInput(org=ORG, namespace=NS, query="q", reply_chars=500, **instant)
        with parked.ref_book():
            call = await parked.park(
                op="search.query",
                auth=_auth(),
                input=input,
                result=_search_answer(memory),
                kept=1,
                dropped=4,
            )
        assert call is None
    assert parked_blobs == []


def test_a_call_with_no_budget_binds_no_ref_book() -> None:
    """A call that is never cut takes no notes: the book is bound for a parking op only
    under a budget."""
    from server.core.read_envelope import ReplyBudget
    from server.transport.reply_budget import parked_refs

    for op, budget, bound in (
        ("search.query", ReplyBudget(), False),
        ("search.query", ReplyBudget(900, "call"), True),
        ("knowledge.search", ReplyBudget(900, "call"), True),
        ("memory.search", ReplyBudget(900, "call"), False),
    ):
        with parked_refs(op, budget):
            assert (parked._BOOK.get() is not None) is bound, (op, budget)


def _record(number: int, kind: str, *, state: str = "open", title: str = "t") -> dict[str, Any]:
    """A tracker record as `tracker_records` reads it."""
    url = f"https://example.com/acme/{kind}/{number}"
    return {"number": number, "kind": kind, "state": state, "title": title, "url": url}


_DUPLICATE_ITEM: dict[str, Any] = {
    "kind": "issue",
    "number": 41,
    "title": "the export crashes on an empty sheet",
    "state": "closed",
    "url": "https://example.com/acme/issues/41",
    "confidence": 0.91,
    "relation": "duplicate",
    "why": ["lexical", "frames"],
    "links": [{"number": 57, "title": "fix the empty export", "state": "merged"}],
    "fixed_in": "4.2",
}


async def test_a_duplicate_check_of_one_tracker_parks_its_records_and_a_page_keeps_the_verdict(
    monkeypatch: pytest.MonkeyPatch, parked_blobs: list[dict[str, Any]]
) -> None:
    """A duplicate check of one tracker answers records that name no namespace: each is
    noted in that tracker, so a cut parks it, with the check's verdict and its reading of
    the record and no text. A page serves it under the verdict, read again by number with
    its linked fix's title read again."""
    from server.tracker.api.models import TrackerDuplicateCheckOutput
    from server.tracker.app import dupcheck

    async def check(plan: Any) -> TrackerDuplicateCheckOutput:
        return TrackerDuplicateCheckOutput(verdict="duplicate_of", items=[dict(_DUPLICATE_ITEM)])

    monkeypatch.setattr(dupcheck, "execute_duplicate_check", check)
    deadline = asyncio.get_running_loop().time() + 30
    plan = tracker_leg.TrackerSearchPlan(
        "acme-qa",
        ("tracker-qa",),
        deadline,
        8,
        duplicate=object(),  # type: ignore[arg-type]
    )
    input = SearchInput(org=ORG, namespace=NS, query="export crash", reply_chars=900)
    with parked.ref_book():
        section = await tracker_leg.tracker_leg("export crash", plan=plan)
        assert section is not None and "namespace" not in section["results"][0]
        answer = SearchOutput.model_validate({"memory": {"results": []}, "tracker": section})
        call = await parked.park(
            op="search.query", auth=_auth(), input=input, result=answer, kept=0, dropped=1
        )
    assert call is not None
    [ref] = parked_blobs[0]["blob"]["refs"]
    assert ref == {
        "section": "tracker",
        "org": "acme-qa",
        "ns": "tracker-qa",
        "item": "41",
        "kind": "issue",
        "verdict": "duplicate_of",
        "reading": {
            "relation": "duplicate",
            "confidence": 0.91,
            "why": ["lexical", "frames"],
            "links": [{"number": 57, "state": "merged"}],
            "fixed_in": "4.2",
        },
    }

    async def readable_of(org: str, namespaces: Any) -> set[str]:
        return set(namespaces)

    async def records(input: Any) -> list[dict[str, Any]]:
        assert (input.org, input.namespace, input.numbers) == ("acme-qa", "tracker-qa", [41, 57])
        return [
            _record(41, "issue", state="closed", title="export crash"),
            _record(57, "pr", state="merged", title="fix empty export"),
        ]

    async def narrow(org: str, namespaces: list[str]) -> None:
        return None

    monkeypatch.setattr(tracker_reads, "readable_of", readable_of)
    monkeypatch.setattr(tracker_reads, "tracker_records", records)
    monkeypatch.setattr(parked, "narrow_to", narrow)
    handle = call.arguments["page"]
    blob_key, offset = search_pages.parse_handle(handle) or ("", 0)
    page = await parked.search_query_page(
        SearchInput(org=ORG, namespace=NS, query="export crash", page=handle),
        (blob_key, offset, parked_blobs[0]["blob"]),
    )
    assert page is not None and page.tracker is not None
    assert page.tracker["verdict"] == "duplicate_of" and "mode" not in page.tracker
    assert page.tracker["namespaces"] == ["tracker-qa"]
    [record] = page.tracker["results"]
    assert record["title"] == "export crash" and record["relation"] == "duplicate"
    assert record["confidence"] == 0.91 and record["fixed_in"] == "4.2"
    assert record["links"] == [{"number": 57, "state": "merged", "title": "fix empty export"}]


async def test_parked_turns_are_read_together_and_a_moved_or_missing_turn_is_withheld(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The parked turns of a page are read in one call with no window: a turn found in
    the namespace it was served in is served with its place in the list; one no longer
    found, or whose session is now read in another namespace, is withheld."""
    from server.knowledge.api.models_conversations import ConversationGetOutput, _SessionTurn

    asked: list[tuple[str, str, list[str], int, list[str]]] = []

    def turn(ref: str) -> _SessionTurn:
        return _SessionTurn(ref=ref, said="user", ts=T0, content="we moved the launch")

    async def read(
        org: str,
        namespace: str,
        refs: list[Any],
        *,
        window: int,
        max_chars: int,
        needles: list[str],
    ) -> list[ConversationGetOutput]:
        turns = [f"{r.session_id}#{r.turn}" for r in refs]
        asked.append((org, namespace, turns, window, list(needles)))
        return [
            ConversationGetOutput(
                found=True,
                thread_id="s1",
                namespace=NS,
                source="conversation",
                title="planning chat",
                turns=[turn("session:s1#3")],
            ),
            ConversationGetOutput(found=False, thread_id="s2"),
            ConversationGetOutput(
                found=True, thread_id="s3", namespace="elsewhere", turns=[turn("session:s3#1")]
            ),
        ][: len(refs)]

    monkeypatch.setattr(parked, "read_turns_around", read)
    turn_ref = {"section": "conversations", "ns": NS, "item": "session:s1#3", "msg": "m-3"}
    refs: list[Any] = [
        (2, {**turn_ref, "matched_by": ["both"]}),
        (5, {"section": "conversations", "ns": NS, "item": "session:s2#8"}),
        (7, {"section": "conversations", "ns": NS, "item": "session:s3#1"}),
    ]
    asked_for = SearchInput(org=ORG, namespace=NS, query="launch moved")
    served, failed = await parked._serve_conversations(asked_for, refs)
    # The excerpt is centred on the first call's words, as the search centred it.
    assert asked == [(ORG, NS, ["s1#3", "s2#8", "s3#1"], 0, ["", "launch", "moved"])]
    assert [(i, hit["ref"], hit["msg_id"], hit["match"], hit["title"]) for i, hit in served] == [
        (2, "session:s1#3", "m-3", "both", "planning chat")
    ]
    assert served[0][1]["content_excerpt"] == "we moved the launch"
    assert failed == 2
    # A literal is searched alone, so the excerpt is centred on it.
    literal = asked_for.model_copy(update={"contains": "the launch"})
    await parked._serve_conversations(literal, refs[:1])
    assert asked[-1][-1] == ["the launch"]


async def test_the_tracker_leg_notes_each_record_under_the_org_its_plan_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tracker record is noted under the org its plan read, which the record does not
    name: a duplicate check under a code scope reads the trackers of the scope's org."""
    record = {"namespace": "tracker-acme", "kind": "pr", "number": 7, "title": "fix"}
    section = {"mode": "search", "results": [record]}

    async def similar(plan: Any, query: str, top_k: int) -> dict[str, Any]:
        return section

    monkeypatch.setattr(tracker_leg, "_similar_section", similar)
    deadline = asyncio.get_running_loop().time() + 30
    plan = tracker_leg.TrackerSearchPlan("acme-qa", ("tracker-acme",), deadline, 8)
    with parked.ref_book() as book:
        assert await tracker_leg.tracker_leg("export crash", plan=plan) is section
    assert book.notes == {
        ("tracker", ("tracker-acme", "pr", "7")): {
            "section": "tracker",
            "org": "acme-qa",
            "ns": "tracker-acme",
            "item": "7",
            "kind": "pr",
        }
    }


async def test_a_tracker_record_is_read_again_in_its_org_while_its_namespace_is_readable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each record is read again in the org and tracker namespace it was read in, which
    the caller must still read there: a record of a namespace the caller lost, or one no
    longer found, fails. No general listing of trackers decides it."""
    readable = {("acme", "tracker-acme"), ("acme-qa", "tracker-qa")}
    asked: list[tuple[str, set[str]]] = []
    reads: list[tuple[str, str, list[int]]] = []

    async def readable_of(org: str, namespaces: Any) -> set[str]:
        asked.append((org, set(namespaces)))
        return {ns for ns in namespaces if (org, ns) in readable}

    async def records(input: Any) -> list[dict[str, Any]]:
        reads.append((input.org, input.namespace, list(input.numbers)))
        return [_record(n, "issue") for n in input.numbers if n != 404]

    monkeypatch.setattr(tracker_reads, "readable_of", readable_of)
    monkeypatch.setattr(tracker_reads, "tracker_records", records)
    record = {"section": "tracker", "kind": "issue"}
    refs: list[Any] = [
        (3, {**record, "org": "acme", "ns": "tracker-acme", "item": "41"}),
        (4, {**record, "org": "acme", "ns": "tracker-lost", "item": "9"}),
        (5, {**record, "org": "acme-qa", "ns": "tracker-qa", "item": "41"}),
        (6, {**record, "org": "acme-qa", "ns": "tracker-qa", "item": "404"}),
    ]
    served, failed = await tracker_reads.serve_parked_records(refs)
    assert [(i, hit["namespace"], hit["number"]) for i, hit in served] == [
        (3, "tracker-acme", 41),
        (5, "tracker-qa", 41),
    ]
    assert failed == 2
    assert sorted(asked, key=lambda a: a[0]) == [
        ("acme", {"tracker-acme", "tracker-lost"}),
        ("acme-qa", {"tracker-qa"}),
    ]
    assert sorted(reads) == [("acme", "tracker-acme", [41]), ("acme-qa", "tracker-qa", [41, 404])]


def _row(
    key: str,
    *,
    source: str = "fact",
    identity: tuple[str, str, str] | None = ("writer", "u-1", "-"),
    namespace: str = NS,
) -> dict[str, Any]:
    """A memory hit at version 7 as a page parks it (`search_pages.parked_row`)."""
    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt=f"what {key} says",
        distance=0.2,
        similarity=0.8,
        namespace=namespace,
        version=7,
        source=source,
    )
    hit._row_identity = identity
    hit._row_version = 7
    return search_pages.parked_row(hit)


@pytest.fixture
def heads(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """The version each fact row's head holds now, by memory key, which a test fills; a
    key with none is a row deleted since. The caller's fan-out reads the addressed
    namespace alone."""
    from server.auth import fanout
    from server.memory.app.search import guidance

    now: dict[str, int] = {}

    async def read(keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], dict[str, Any]]:
        return {k: {"version": now[k[-1]], "status": "active"} for k in keys if k[-1] in now}

    async def mine(org: str) -> Any:
        return SimpleNamespace(namespaces=[NS])

    monkeypatch.setattr(guidance, "guidance_heads", read)
    monkeypatch.setattr(fanout, "resolve_fanout", mine)
    return now


async def test_parked_memory_rows_are_served_by_the_checks_of_a_memory_page(
    heads: dict[str, int],
) -> None:
    """A memory row is served while its head holds the version it was parked at: one
    rewritten or deleted since fails, as does one of a namespace the caller no longer
    reads. A chunk and a row with no identity of its own continue under the scope they
    were parked under; a fact row with none (a tier row) has no head to check and fails."""
    heads.update(kept=7, rewritten=8)
    rows = [
        _row("kept"),
        _row("rewritten"),
        _row("deleted"),
        _row("chunk", source="chunk"),
        _row("summary", source="entity_summary", identity=None),
        _row("tier", identity=None),
        _row("lost", namespace="gone"),
    ]
    served, failed = await serve_parked_rows(
        MemorySearchInput(org=ORG, namespace=NS, query="launch plan"),
        rows,
        read_scope=stored_read_scope(request_scope()),
    )
    assert [(i, hit.memory_key) for i, hit in served] == [(0, "kept"), (3, "chunk"), (4, "summary")]
    assert failed == 4


async def test_a_row_with_no_identity_fails_under_a_narrower_read_scope(
    heads: dict[str, int],
) -> None:
    """A row with no identity cannot be scoped row by row: a page read under a narrower
    scope than the cut's withholds it, and serves the rows its scope admits, each with
    its place in the list."""
    blob = {READ_SCOPE_KEY: stored_read_scope(request_scope())}
    set_current_auth(
        AuthInfo(
            subject="alice",
            org=ORG,
            namespaces=(NS,),
            roles=(Role.VIEWER,),
            is_service_account=False,
            read_user_id="u-1",
        )
    )
    refs: list[Any] = [
        (5, {"section": "memory", "row": _row("chunk", source="chunk")}),
        (6, {"section": "memory", "row": _row("summary", source="entity_summary", identity=None)}),
    ]
    served, failed = await parked._serve_memory(
        SearchInput(org=ORG, namespace=NS, query="launch plan"), blob, refs
    )
    assert [(i, hit.memory_key) for i, hit in served] == [(5, "chunk")]
    assert failed == 1


async def test_a_unified_page_notes_its_documents_as_the_search_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The knowledge section of a `search.query` page says once what its hits' code
    states mean, and names its hits on the request's row, as a search's section does."""
    from server.core import request_work
    from server.knowledge.domain import mark_notes

    hit = _SearchHit(
        ref="doc-ref-1",
        source_uri="doc://a",
        chunk_idx=2,
        content="text",
        tags=[],
        distance=0.3,
        similarity=0.7,
        namespace=NS,
        code_state="changed",
    )
    noted: list[Any] = []

    async def serve(*, op: str, found: Any) -> parked.PageAnswer:
        return parked.PageAnswer("page/k", {"knowledge": [(4, hit)]}, failed=0)

    monkeypatch.setattr(parked, "serve_page", serve)
    monkeypatch.setattr(request_work, "note_served_hits", lambda keys: noted.extend(keys))
    input = SearchInput(org=ORG, namespace=NS, query="launch plan", page="page/k@4")
    out = await parked.search_query_page(input, ("page/k", 4, {}))
    assert out is not None
    assert out.knowledge["code_note"] == mark_notes.once_per_reply([hit]) != ""
    assert noted == [(NS, "doc://a", 2)]
    # The memory section is shaped as a first answer's: no `next_page` of its own.
    assert "next_page" not in out.memory and "cut" not in out.memory


async def test_the_mirror_reads_of_a_page_leave_its_tag_to_the_reads_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The mirror's checks and reads tag their own statements; the document reads after
    them carry the page's tag again."""
    from server.core.ch import current_query_tag, query_tag, set_query_tag
    from server.knowledge.app import parked_reads

    class _Plan:
        marked = False

        async def check(self, candidates: list[Any], *, chunks: bool) -> list[Any]:
            set_query_tag("knowledge.mirror.check")
            return []

    async def hydrate(plan: Any, pools: Any, *, model: str, discovery: bool) -> Any:
        set_query_tag("knowledge.mirror.hydrate")
        return {}

    monkeypatch.setattr(parked_reads, "hydrate", hydrate)
    ref = {"ns": NS, "uri": "doc://b", "stored": ["mirror-ns", "mirror://b"], "chunk": 0}
    tag = "knowledge.search r-1 search.page"
    with query_tag(tag):
        found = await parked_reads._mirrored_chunks(
            _Plan(),  # type: ignore[arg-type]
            "m",
            [(0, {**ref, "doc_version": 3, "revision": 9})],
        )
        assert found == {} and current_query_tag() == tag


def test_a_page_with_every_hit_withheld_counts_them_and_is_no_expired_page() -> None:
    """A page whose every ref failed searched its leg and counts the refs withheld; the
    expired answer found no page at all."""
    answer = parked.PageAnswer("page/k", {"knowledge": []}, failed=3)
    cov = parked.page_coverage(answer, view="full")
    assert [(leg.leg, leg.state, leg.hits) for leg in cov.legs] == [("knowledge", "searched", 0)]
    assert cov.withheld == {"changed_since_page": 3} and cov.complete is False
    served = parked.page_coverage(
        parked.PageAnswer("page/k", {"memory": [(0, None)]}, 0), view="full"
    )
    assert served.complete is True and served.withheld == {}
    expired = parked.expired_coverage("knowledge", view="full")
    assert [(leg.leg, leg.state) for leg in expired.legs] == [("knowledge", "not_found")]
    assert expired.complete is False and expired.withheld == {}


async def test_a_reader_of_one_version_answers_another_as_missing() -> None:
    """A memory search's page reader, as a build that parks no reference list has it,
    answers a reference list as no page; a reader of reference lists answers a memory
    tail so; a reader of any version reads both."""

    class _CH:
        def __init__(self, blob: dict[str, Any]) -> None:
            self.blob = json.dumps(blob)

        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            return {"content": self.blob}

    tail = {"v": search_pages.PAGE_VERSION, "first_page_scope": [], "hits": []}
    refs = {"v": parked.PAGE_VERSION_REFS, "op": "search.query", "refs": []}
    where = {"org": ORG, "namespace": NS, "blob_key": "page/x", "op": "search.query"}
    assert await search_pages.load_page(_CH(refs), **where, version=2) is None
    assert await search_pages.load_page(_CH(tail), **where, version=3) is None
    assert await search_pages.load_page(_CH(refs), **where, version=None) == refs
    assert await search_pages.load_page(_CH(tail), **where, version=None) == tail
    handle = "page/" + "c" * 20 + "@0"
    assert await search_pages.read_parked(_CH(refs), ORG, NS, handle) is None
    found = await search_pages.read_page(
        _CH(refs), ORG, NS, handle, version=None, op="search.query"
    )
    assert found is not None and found[2] == refs


async def test_an_unreadable_page_is_a_degradation_of_the_op_that_read_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blob that is no JSON answers as no page, noted under the op whose page it was."""
    from server.observability import degradations

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            return {"content": "{not json"}

    noted: list[str] = []
    monkeypatch.setattr(
        degradations, "partial", lambda op, reason, *_a, **_k: noted.append(f"{op}:{reason}")
    )
    where = {"org": ORG, "namespace": NS, "blob_key": "page/x", "op": "knowledge.search"}
    assert await search_pages.load_page(_CH(), **where, version=None) is None
    assert noted == ["knowledge.search:page_unread"]


def test_the_parker_reads_documents_through_the_knowledge_app_alone() -> None:
    """`parked` imports no knowledge store module: document refs are read through
    `parked_reads`, which takes the fresh search's statement scope."""
    tree = ast.parse((ROOT / "server/memory/app/loom_search/parked.py").read_text())
    imported = [
        node.module or ""
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    ]
    assert not [m for m in imported if m.startswith("server.knowledge.store")]
    assert "server.knowledge.app" in imported  # `parked_reads`, imported where it is read


@pytest.mark.parametrize(
    "first",
    [
        "server.memory.app.loom_search.parked",
        "server.knowledge.app.knowledge_search",
        "server.knowledge.app.parked_reads",
        "server.tracker.app.parked_reads",
    ],
)
def test_each_module_of_the_cycle_imports_first(first: str) -> None:
    """`parked` reads documents through `parked_reads`, which imports `knowledge_search`,
    which notes into `parked`: whichever a fresh interpreter imports first loads."""
    code = f"import sys; sys.path.insert(0, {str(ROOT)!r}); import {first}"
    done = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, timeout=300
    )
    assert done.returncode == 0, done.stderr[-2000:]


async def _no_narrowing(org: str, namespaces: list[str]) -> None:
    return None


async def test_a_page_under_a_budget_reads_its_list_in_two_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under a reply budget a page reads as many refs as the first answer kept, scaled by
    its budget against the first answer's, then four for each of them that failed, and
    leaves the rest to the next page: it counts the refs that failed among those it read
    alone. With no budget it reads every ref."""
    windows: list[list[int]] = []

    async def serve(section: str, asked: Any, blob: Any, refs: Any) -> Any:
        windows.append([i for i, _ in refs])
        served = [(i, ref["item"]) for i, ref in refs if ref["item"] != "gone"]
        return served, len(refs) - len(served), []

    monkeypatch.setattr(parked, "_serve_section", serve)
    monkeypatch.setattr(parked, "narrow_to", _no_narrowing)
    items = [*"a-b-cdefghijkl-m"]
    blob = {
        "v": 3,
        "op": "search.query",
        "principal": principal_of(_auth()),
        "args": {"org": ORG, "namespace": NS, "query": "launch"},
        "kept": 5,
        "kept_chars": 900,
        "refs": [
            {"section": "conversations", "ns": NS, "item": "gone" if item == "-" else item}
            for item in items
        ],
    }
    with bind_budget(ReplyBudget(900, "call")):
        answer = await parked.serve_page(op="search.query", found=("page/k", 0, blob))
        assert answer is not None
        assert windows == [[0, 1, 2, 3, 4], list(range(5, 13))]
        assert answer.hits("conversations") == [*"abcdefghijk"]
        assert (answer.failed, answer.end) == (2, 13)
        assert answer.parked_page() == ("page/k", [0, 2, *range(4, 13)], 13)
        # A first window that serves every ref it read needs no second.
        windows.clear()
        answer = await parked.serve_page(op="search.query", found=("page/k", 5, blob))
        assert answer is not None and windows == [[5, 6, 7, 8, 9]] and answer.end == 10
        # The first answer kept one hit, clipped to its budget: a page still reads four
        # refs at first, not one a page.
        windows.clear()
        clipped = {**blob, "kept": 1, "refs": blob["refs"][4:]}
        answer = await parked.serve_page(op="search.query", found=("page/k", 0, clipped))
        assert answer is not None and windows == [[0, 1, 2, 3]] and answer.end == 4
    # A page with twice the budget reads twice as many at first.
    windows.clear()
    with bind_budget(ReplyBudget(1_800, "call")):
        answer = await parked.serve_page(op="search.query", found=("page/k", 0, blob))
        assert answer is not None and windows == [list(range(10)), list(range(10, 16))]
    windows.clear()
    answer = await parked.serve_page(op="search.query", found=("page/k", 5, blob))
    assert answer is not None and windows == [list(range(5, 16))]
    assert (answer.failed, answer.end) == (1, None)


async def test_a_chunk_served_inside_the_first_calls_time_window_is_served_after_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chunk read at its parked version keeps the write time that met the first call's
    `since_seconds`: a page read once that window has moved past the write time still
    serves it, and nothing else of the scope is dropped."""
    from server.knowledge.app import parked_reads, search

    written = datetime.now(UTC) - timedelta(seconds=3_700)
    scopes: list[Any] = []

    async def where(q: Any, ch: Any) -> Any:
        scopes.append(q)
        return search._common_where(q)

    async def chunks_at(keys: Any, fields: Any, where: Any, params: Any, *, ch: Any) -> Any:
        if params.get("since") is not None and written < params["since"]:
            return []
        row = {
            "namespace": NS,
            "source_uri": "doc://a",
            "chunk_idx": 0,
            "doc_version": 2,
            "content": "the plan",
            "context": "",
            "tags": ["adr"],
            "chunk_metadata": "{}",
            "ingested_at": written,
        }
        return [row]

    monkeypatch.setattr(parked_reads.search, "_where", where)
    monkeypatch.setattr(parked_reads.source_candidates, "chunks_at", chunks_at)
    monkeypatch.setattr(parked_reads, "get_client", lambda: object())
    input = KnowledgeSearchInput(
        org=ORG, namespace=NS, query="plan", since_seconds=3_600, tags=["adr"]
    )
    ref = {"ns": NS, "uri": "doc://a", "chunk": 0, "doc_version": 2, "matched_by": ["semantic"]}
    found = await parked_reads._own_chunks(input, "m", [(4, ref)])
    assert list(found) == [4] and found[4].matched == ("semantic",)
    [scope] = scopes
    assert scope.since_seconds is None and scope.tags == ["adr"]


async def test_a_repository_document_a_tagged_search_parked_is_read_without_its_tags(
    monkeypatch: pytest.MonkeyPatch, parked_blobs: list[dict[str, Any]]
) -> None:
    """Under a code scope the repository's documents join a search whatever tags it asks
    for (`repo_docs.repo_input`): a cut parks the repository namespace, and a page reads
    that namespace's document refs without the tags, so a dropped repository document
    that lacks them is still served; the others are read under the tags."""
    from server.knowledge.app import parked_reads

    repo = "acme-repo-trunk"
    answer = SearchOutput.model_validate(
        {
            "memory": {"results": [_memory_hit("kept").model_dump(mode="json")]},
            "knowledge": {
                "results": [
                    _document("doc-ref-1", "doc://a"),
                    {**_document("repo-ref", "repo://adr"), "namespace": repo},
                ]
            },
        }
    )
    answer._memory_hits = [_memory_hit("kept")]
    answer._repo_namespace = repo
    input = SearchInput(org=ORG, namespace=NS, query="plan", tags=["plan"], reply_chars=900)
    with parked.ref_book():
        parked.note("knowledge", "doc-ref-1", parked.chunk_ref(NS, "doc://a", 0, 2, 5, None))
        parked.note("knowledge", "repo-ref", parked.chunk_ref(repo, "repo://adr", 0, 1, 1, None))
        call = await parked.park(
            op="search.query", auth=_auth(), input=input, result=answer, kept=1, dropped=2
        )
    assert call is not None
    blob = parked_blobs[0]["blob"]
    assert blob["repo"] == repo and blob["args"]["tags"] == ["plan"]

    tagged = {NS: ["plan"], repo: []}
    scopes: list[tuple[tuple[str, ...], list[str]]] = []

    async def readable(org: str, namespace: str, namespaces: list[str]) -> list[str]:
        return [namespace, *namespaces]

    async def where(q: Any, ch: Any) -> Any:
        scopes.append((q.namespaces, list(q.tags)))
        return ["1"], {"tags": list(q.tags)}

    async def chunks_at(keys: Any, fields: Any, where: Any, params: Any, *, ch: Any) -> Any:
        return [
            {
                "namespace": ns,
                "source_uri": uri,
                "chunk_idx": chunk,
                "doc_version": version,
                "content": "the plan",
                "context": "",
                "tags": tagged[ns],
                "chunk_metadata": "{}",
                "ingested_at": T0,
            }
            for ns, uri, chunk, version in keys
            if set(params["tags"]) <= set(tagged[ns])
        ]

    async def dressed(input: Any, hits: list[Any], **kw: Any) -> list[Any]:
        return hits

    monkeypatch.setattr(parked_reads, "readable_subset", readable)
    monkeypatch.setattr(parked_reads.search, "_where", where)
    monkeypatch.setattr(parked_reads.source_candidates, "chunks_at", chunks_at)
    monkeypatch.setattr(parked_reads, "dressed_hits", dressed)
    monkeypatch.setattr(parked_reads, "get_client", lambda: object())
    monkeypatch.setattr(parked_reads, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    refs = list(enumerate(blob["refs"]))
    served, failed, _ = await parked._serve_section(
        "knowledge", SearchInput.model_validate(blob["args"]), blob, refs
    )
    assert [(hit.namespace, hit.source_uri) for _, hit in served] == [
        (NS, "doc://a"),
        (repo, "repo://adr"),
    ]
    assert failed == 0
    assert scopes == [((NS,), ["plan"]), ((repo,), [])]


async def test_a_page_serves_a_document_hit_as_the_first_answer_did(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hit the search narrowed to a span (`narrow_spans`) is served with that span cut
    from its chunk again at the parked offsets; one it did not narrow has none. Each keeps
    what ranked it, the chunks of its section folded into it and the glossary name that
    brought it in; a page of a search ordered by date marks its hits unscored. A passage
    the glossary added is read under the glossary pass's `match: any`, not the request's
    `match: all`, which its words need not meet."""
    from server.knowledge.app import parked_reads
    from server.knowledge.app.search import ChunkHit
    from server.knowledge.domain.search_order import UNSCORED_SOURCE

    def chunk(uri: str) -> ChunkHit:
        return ChunkHit(
            namespace=NS,
            source_uri=uri,
            chunk_idx=0,
            doc_version=2,
            content="We ship on Friday. The plan holds. Ask the release desk.",
            context="",
            tags=[],
            distance=0.0,
        )

    async def readable(org: str, namespace: str, namespaces: list[str]) -> set[str]:
        return set(namespaces)

    reads: list[tuple[str, list[int]]] = []

    async def own(input: Any, model: str, refs: Any) -> dict[int, ChunkHit]:
        if refs:
            reads.append((input.match, [i for i, _ in refs]))
        return {i: chunk(ref["uri"]) for i, ref in refs}

    async def dressed(input: Any, hits: list[Any], **kw: Any) -> list[Any]:
        return hits

    monkeypatch.setattr(parked_reads, "readable_subset", readable)
    monkeypatch.setattr(parked_reads, "_own_chunks", own)
    monkeypatch.setattr(parked_reads, "dressed_hits", dressed)
    monkeypatch.setattr(parked_reads, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    refs: list[Any] = [
        (
            1,
            {
                "ns": NS,
                "uri": "doc://a",
                "span_at": [19, 34, 0.8],
                "ranked_by": "rerank:acme-rerank",
                "siblings_folded": 2,
            },
        ),
        (2, {"ns": NS, "uri": "doc://b", "ranked_by": "fusion"}),
        (3, {"ns": NS, "uri": "doc://c", "ranked_by": "fusion", "glossary_name": "SLO"}),
    ]
    input = KnowledgeSearchInput(
        org=ORG, namespace=NS, query="plan", narrow_spans=True, match="all"
    )
    served, failed, _ = await parked_reads.serve_parked_chunks(input, refs)
    narrowed, whole, named = (hit for _, hit in served)
    assert (narrowed.span, narrowed.span_start, narrowed.span_end) == ("The plan holds.", 19, 34)
    assert narrowed.span_similarity == 0.8
    assert (whole.span, whole.span_end) == ("", 0) and failed == 0
    assert [
        (h.ranked_by, h.siblings_folded, h.glossary_name) for h in (narrowed, whole, named)
    ] == [
        ("rerank:acme-rerank", 2, ""),
        ("fusion", 0, ""),
        ("fusion", 0, "SLO"),
    ]
    assert {h.source for h in (narrowed, whole, named)} == {"knowledge"}
    assert reads == [("all", [1, 2]), ("any", [3])]
    # A page of a search ordered by date serves its hits unscored, as the search did.
    recent = KnowledgeSearchInput(org=ORG, namespace=NS, query="plan", order="recent")
    dated, _, _ = await parked_reads.serve_parked_chunks(
        recent, [(4, {"ns": NS, "uri": "doc://d"})]
    )
    assert [(hit.source, hit.ranked_by) for _, hit in dated] == [(UNSCORED_SOURCE, None)]


async def test_a_page_serves_the_alternates_the_caller_still_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A parked hit's alternates are read with it under the page's access: one in a
    namespace the caller no longer reads, or whose chunk is gone, is left out without
    failing the hit; the others keep why they folded."""
    from server.knowledge.app import hit_documents, parked_reads
    from server.knowledge.app.search import ChunkHit

    def chunk(ns: str, uri: str) -> ChunkHit:
        return ChunkHit(
            namespace=ns,
            source_uri=uri,
            chunk_idx=0,
            doc_version=1,
            content="We ship on Friday.",
            context="",
            tags=[],
            distance=0.0,
        )

    async def readable(org: str, namespace: str, namespaces: list[str]) -> set[str]:
        return set(namespaces) - {"closed"}

    async def own(input: Any, model: str, refs: Any) -> dict[int, ChunkHit]:
        return {i: chunk(ref["ns"], ref["uri"]) for i, ref in refs if ref["uri"] != "doc://gone"}

    async def dressed(input: Any, hits: list[Any], **kw: Any) -> list[Any]:
        return hits

    filled: list[list[str]] = []

    async def fill(org: str, hits: list[Any]) -> dict[Any, Any]:
        filled.append([h.source_uri for h in hits])
        return {}

    monkeypatch.setattr(parked_reads, "readable_subset", readable)
    monkeypatch.setattr(parked_reads, "_own_chunks", own)
    monkeypatch.setattr(parked_reads, "dressed_hits", dressed)
    monkeypatch.setattr(hit_documents, "fill", fill)
    monkeypatch.setattr(parked_reads, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    alternates = [
        {"ns": "shared", "uri": "doc://copy", "why": "same_text"},
        {"ns": "closed", "uri": "doc://hidden", "why": "same_text"},
        {"ns": NS, "uri": "doc://gone", "why": "replaced"},
    ]
    refs: list[Any] = [(1, {"ns": NS, "uri": "doc://a", "alternates": alternates})]
    input = KnowledgeSearchInput(org=ORG, namespace=NS, query="ship")
    served, failed, _ = await parked_reads.serve_parked_chunks(input, refs)
    [(_, hit)] = served
    assert failed == 0
    assert [(a.namespace, a.source_uri, a.why) for a in hit.alternates] == [
        ("shared", "doc://copy", "same_text")
    ]
    assert filled == [["doc://copy"]]
    # The page's capture is narrowed to the alternates' namespaces too, as the search's was.
    page: list[Any] = [{"ns": NS, "alternates": alternates}]
    assert parked._namespaces(input, page) == {ORG: sorted({NS, "shared", "closed"})}


async def test_a_page_leaves_out_a_mirrored_alternate_whose_access_was_revoked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A parked hit's mirrored alternates are read again through the mirror's access
    check: one whose access list no longer admits the caller is left out of the hit's
    alternates and counted nowhere, while one the list still admits is served, under the
    address it was served at."""
    from server.knowledge.app import hit_documents, parked_reads, source_access
    from server.knowledge.app.search import ChunkHit

    text = "We ship on Friday."

    async def readable(org: str, namespace: str, namespaces: list[str]) -> set[str]:
        return set(namespaces)

    async def own(input: Any, model: str, refs: Any) -> dict[int, ChunkHit]:
        return {
            i: ChunkHit(
                namespace=ref["ns"],
                source_uri=ref["uri"],
                chunk_idx=0,
                doc_version=1,
                content=text,
                context="",
                tags=[],
                distance=0.0,
            )
            for i, ref in refs
        }

    checked: list[str] = []

    class _Plan:
        marked = False

        async def check(self, candidates: list[Any], *, chunks: bool) -> list[Any]:
            checked.extend(c["namespace"] for c in candidates)
            return [
                SimpleNamespace(namespace=NS, candidate=c)
                for c in candidates
                if c["namespace"] != "mirror-revoked"
            ]

        def discoverable(self, item: Any) -> bool:
            return True

    async def prepare(org: str, namespaces: Any) -> _Plan:
        return _Plan()

    async def hydrate(plan: Any, pools: Any, *, model: str, discovery: bool) -> Any:
        rows = [
            {**a.candidate, "content": text, "context": "", "tags": []} for a in pools["semantic"]
        ]
        return {
            "semantic": [
                SimpleNamespace(row=r, admitted=a)
                for r, a in zip(rows, pools["semantic"], strict=True)
            ]
        }

    async def dressed(input: Any, hits: list[Any], **kw: Any) -> list[Any]:
        return hits

    async def fill(org: str, hits: list[Any]) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr(parked_reads, "readable_subset", readable)
    monkeypatch.setattr(parked_reads, "_own_chunks", own)
    monkeypatch.setattr(parked_reads, "hydrate", hydrate)
    monkeypatch.setattr(source_access, "prepare", prepare)
    monkeypatch.setattr(parked_reads, "dressed_hits", dressed)
    monkeypatch.setattr(hit_documents, "fill", fill)
    monkeypatch.setattr(parked_reads, "get_embedder", lambda: SimpleNamespace(model_name="m"))

    def mirrored(mirror: str, uri: str) -> dict[str, Any]:
        stored = [mirror, f"{uri}#source-1"]
        return {"ns": NS, "uri": uri, "stored": stored, "chunk": 0, "doc_version": 1}

    alternates = [
        {**mirrored("mirror-kept", "drive:kept"), "why": "same_text"},
        {**mirrored("mirror-revoked", "drive:revoked"), "why": "same_text"},
    ]
    refs: list[Any] = [(1, {"ns": NS, "uri": "doc://a", "alternates": alternates})]
    input = KnowledgeSearchInput(org=ORG, namespace=NS, query="ship")
    served, failed, _ = await parked_reads.serve_parked_chunks(input, refs)
    [(_, hit)] = served
    assert failed == 0
    assert sorted(checked) == ["mirror-kept", "mirror-revoked"]
    assert [(a.namespace, a.source_uri, a.why) for a in hit.alternates] == [
        (NS, "drive:kept", "same_text")
    ]


@pytest.mark.parametrize(
    ("actor", "transport", "served"),
    [("process:ci-bot", "http", False), ("human:ana", "mcp", False), ("human:ana", "http", True)],
    ids=["agent over HTTP", "person over MCP", "person over HTTP"],
)
async def test_a_page_of_a_search_with_include_hidden_is_read_by_a_person_over_http_alone(
    monkeypatch: pytest.MonkeyPatch, actor: str, transport: str, served: bool
) -> None:
    """The page call does not name `include_hidden`; the list it reads does. A page of
    such a search is refused, before any document read, to an agent and over MCP, as the
    search would be: its documents leg is `refused`, no hidden chunk is served and the
    refusal is no degraded read. A person over HTTP reads it."""
    from server.knowledge.app import document_rules, parked_reads
    from server.knowledge.app.search import ChunkHit
    from server.observability import degradations, invocation

    reads: list[bool] = []

    async def readable(org: str, namespace: str, namespaces: list[str]) -> set[str]:
        return set(namespaces)

    async def own(input: Any, model: str, refs: Any) -> dict[int, ChunkHit]:
        reads.append(input.include_hidden)
        return {
            i: ChunkHit(
                namespace=NS,
                source_uri=ref["uri"],
                chunk_idx=0,
                doc_version=2,
                content="the hidden plan",
                context="",
                tags=[],
                distance=0.0,
            )
            for i, ref in refs
        }

    async def dressed(input: Any, hits: list[Any], **kw: Any) -> list[Any]:
        return hits

    monkeypatch.setattr(document_rules, "review_actor", lambda: actor)
    monkeypatch.setattr(parked, "narrow_to", _no_narrowing)
    monkeypatch.setattr(parked_reads, "readable_subset", readable)
    monkeypatch.setattr(parked_reads, "_own_chunks", own)
    monkeypatch.setattr(parked_reads, "dressed_hits", dressed)
    monkeypatch.setattr(parked_reads, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    blob = {
        "v": 3,
        "op": "knowledge.search",
        "principal": principal_of(_auth()),
        "args": {"org": ORG, "namespace": NS, "query": "plan", "include_hidden": True},
        "refs": [
            {"section": "knowledge", "ns": NS, "uri": uri, "chunk": 0, "doc_version": 2}
            for uri in ("doc://a", "doc://b")
        ],
    }
    call = (
        invocation.http_call({}, "knowledge.search")
        if transport == "http"
        else invocation.mcp_call({}, {}, "knowledge.search")
    )
    with call, degradations.scoped() as noted:
        answer = await parked.serve_page(op="knowledge.search", found=("page/k", 0, blob))
    assert answer is not None and noted == []
    legs = [(leg.state, leg.reason) for leg in parked.page_coverage(answer, view="full").legs]
    if served:
        assert [hit.source_uri for hit in answer.hits("knowledge")] == ["doc://a", "doc://b"]
        assert (answer.failed, reads, legs) == (0, [True], [("searched", None)])
    else:
        assert (answer.hits("knowledge"), answer.failed, reads) == ([], 0, [])
        assert legs == [("refused", "not_permitted")]


async def test_a_page_under_exclude_archived_leaves_out_a_source_archived_since_the_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A search with `lifecycle: exclude_archived` serves no hit of an archived source; a
    page does not either: one whose source was archived after the cut fails, and the page
    labels the others from the archives it read, reading them once. Under `include` the
    page labels each hit from one read of the archives. With the archives unread the
    page serves its hits, as `include` would, and says so in `applied`, as a search does."""
    from datetime import date

    from server.knowledge.app import hit_marks, parked_reads
    from server.knowledge.app.search import ChunkHit
    from server.knowledge.domain import lifecycle as lifecycle_domain

    archived = lifecycle_domain.Archive(date(2026, 11, 3), (), 0.1)
    lmap: Any = lifecycle_domain.LifecycleMap(sources={(NS, "old-wiki"): archived})
    tags = {"doc://a": ["source:old-wiki"], "doc://b": ["source:new-wiki"]}

    async def readable(org: str, namespace: str, namespaces: list[str]) -> set[str]:
        return set(namespaces)

    async def own(input: Any, model: str, refs: Any) -> dict[int, ChunkHit]:
        return {
            i: ChunkHit(
                namespace=NS,
                source_uri=ref["uri"],
                chunk_idx=0,
                doc_version=2,
                content="the plan",
                context="",
                tags=tags[ref["uri"]],
                distance=0.0,
            )
            for i, ref in refs
        }

    lifecycle_reads: list[list[str]] = []

    async def read(org: str, hits: list[Any], reach: Any) -> Any:
        lifecycle_reads.append([hit.source_uri for hit in hits])
        return lmap

    async def documented(input: Any, hits: list[Any]) -> dict[Any, Any]:
        return {}

    async def marks(org: str, hits: list[Any], *, op: str) -> hit_marks.ServedPage:
        return hit_marks.ServedPage(None, {})

    async def rules(org: str, hits: list[Any], *, op: str) -> None:
        return None

    monkeypatch.setattr(parked_reads, "readable_subset", readable)
    monkeypatch.setattr(parked_reads, "_own_chunks", own)
    monkeypatch.setattr(parked_reads.lifecycle, "read", read)
    monkeypatch.setattr(knowledge_search, "_documented", documented)
    monkeypatch.setattr(hit_marks, "read", marks)
    monkeypatch.setattr(hit_marks, "reader_rules", rules)
    monkeypatch.setattr(parked_reads, "get_embedder", lambda: SimpleNamespace(model_name="m"))

    def labels(served: list[tuple[int, _SearchHit]]) -> list[tuple[int, str]]:
        return [(i, hit.use_guidance.lifecycle.status) for i, hit in served if hit.use_guidance]

    refs: list[Any] = [(3, {"ns": NS, "uri": "doc://a"}), (4, {"ns": NS, "uri": "doc://b"})]
    input = KnowledgeSearchInput(org=ORG, namespace=NS, query="plan", lifecycle="exclude_archived")
    served, failed, applied = await parked_reads.serve_parked_chunks(input, refs)
    assert labels(served) == [(4, "current")] and (failed, applied) == (1, [])
    assert lifecycle_reads == [["doc://a", "doc://b"]]
    lifecycle_reads.clear()
    included = input.model_copy(update={"lifecycle": "include"})
    served, failed, applied = await parked_reads.serve_parked_chunks(included, refs)
    assert labels(served) == [(3, "archived"), (4, "current")] and (failed, applied) == (0, [])
    assert lifecycle_reads == [["doc://a", "doc://b"]]
    lmap = None  # the archives cannot be read
    served, failed, applied = await parked_reads.serve_parked_chunks(input, refs)
    assert [i for i, _ in served] == [3, 4] and failed == 0
    assert applied == [lifecycle_domain.unread("exclude_archived")]


async def test_a_page_of_a_duplicate_checks_related_records_is_served_as_related(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cut of a duplicate check mostly leaves out its related records, which it serves
    after its duplicates: a page holding no duplicate is served under `related`, so its
    text does not call them the same defect. A page holding one keeps the verdict."""
    related = {"namespace": "tracker-qa", "kind": "issue", "number": 7, "relation": "related"}

    async def serve(*, op: str, found: Any) -> parked.PageAnswer:
        return parked.PageAnswer("page/k", {"tracker": records}, 0, "duplicate_of")

    monkeypatch.setattr(parked, "serve_page", serve)
    input = SearchInput(org=ORG, namespace=NS, query="export crash", page="page/k@3")
    records: list[Any] = [(3, related), (4, {**related, "number": 8})]
    page = await parked.search_query_page(input, ("page/k", 3, {}))
    assert page is not None and page.tracker is not None
    assert page.tracker["verdict"] == "related"
    assert "ALREADY REPORTED" not in "\n".join(tracker_leg.tracker_text_lines(page.tracker))
    records = [(3, {**related, "relation": "duplicate"}), (4, related)]
    page = await parked.search_query_page(input, ("page/k", 3, {}))
    assert page is not None and page.tracker is not None
    assert page.tracker["verdict"] == "duplicate_of"


async def test_a_page_reads_tracker_records_without_their_graph(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page lists a record by its number, kind, state, title and url: one read of the
    rows, no read of the tracker graph or of the fixes' files. A tracker that cannot
    answer raises, as it fails a search's tracker leg."""
    from server.core.errors import BackendUnavailableError
    from server.tracker.api.models import TrackerItemInput
    from server.tracker.app import handlers
    from server.tracker.domain.errors import TrackerUnavailable

    class _Source:
        async def items_by_number(self, org: str, namespace: str, nums: list[int]) -> Any:
            if namespace == "tracker-down":
                raise TrackerUnavailable("down")
            row = {"is_pr": True, "state": "merged", "title": "fix", "url": "https://example.com"}
            return {57: row}

    async def bound(input: Any) -> Any:
        return input

    monkeypatch.setattr(handlers.tsource, "tracker_source", lambda org, ns: _Source())
    monkeypatch.setattr(handlers.common, "_bound_input", bound)
    records = await handlers.tracker_records(
        TrackerItemInput(org=ORG, namespace="tracker-acme", numbers=[57, 404])
    )
    assert records == [
        {
            "number": 57,
            "kind": "pr",
            "state": "merged",
            "title": "fix",
            "url": "https://example.com",
        }
    ]
    down = TrackerItemInput(org=ORG, namespace="tracker-down", numbers=[57])
    with pytest.raises(BackendUnavailableError):
        await handlers.tracker_records(down)


async def test_a_search_without_a_ref_book_builds_no_refs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The knowledge renderer and the tracker leg build a hit's ref only for a request
    with a book to note it in: a call that is never cut builds none, nor do a page's own
    reads, whose cut continues in the list they were read from."""
    from server.knowledge.app.search import ChunkHit

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("no ref without a book")

    monkeypatch.setattr(parked, "chunk_ref", refuse)
    monkeypatch.setattr(parked, "ParkedRef", refuse)
    record = {"namespace": "tracker-acme", "kind": "issue", "number": 41, "title": "t"}
    parked.note_records(ORG, {"mode": "search", "results": [record]})
    noting: list[bool] = []

    async def serve(section: str, asked: Any, blob: Any, refs: Any) -> Any:
        noting.append(parked.noting())
        return [], len(refs), []

    monkeypatch.setattr(parked, "_serve_section", serve)
    monkeypatch.setattr(parked, "narrow_to", _no_narrowing)
    blob = {
        "v": 3,
        "op": "search.query",
        "principal": principal_of(_auth()),
        "args": {"org": ORG, "namespace": NS, "query": "launch"},
        "refs": [{"section": "conversations", "ns": NS, "item": "session:s1#3"}],
    }
    with parked.ref_book():
        assert await parked.serve_page(op="search.query", found=("page/k", 0, blob)) is not None
        assert parked.noting()
    assert noting == [False]
    hit = ChunkHit(
        namespace=NS,
        source_uri="doc://a",
        chunk_idx=0,
        doc_version=2,
        content="text",
        context="",
        tags=[],
        distance=0.1,
    )
    [served] = knowledge_search._as_search_hits([(NS, [hit])])
    assert served.source_uri == "doc://a"
