"""`knowledge.search` with `live_sources`: the handler runs the live search beside the
indexed one and answers a `live` section; without the field nothing changes."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace

import pydantic
import pytest

from server.core import instances, request_work
from server.core.errors import ValidationError
from server.core.principals import personal_name
from server.knowledge.api.models_knowledge import (
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    _SearchHit,
)
from server.knowledge.app import knowledge_search, live_search
from server.knowledge.app.live_provider_search import LiveProviderHit
from server.knowledge.app.live_search import Contribution, LiveResult, Outcome
from server.knowledge.app.read_receipts import receipted_knowledge_search
from server.live.domain.model import LegResult
from server.memory.app import read_receipts
from server.memory.app.read_receipts import knowledge_items
from server.memory.domain.read_receipts import LIVE_OP
from server.memory.store import read_receipts as receipt_store
from server.transport.lean_results import lean_result
from tests.unit.principals import acting_as, principal

_SOURCES = [{"namespace": "team", "name": "drive"}, {"namespace": "home", "name": "notes"}]
# One value away from the default for every filter on stored chunks.
_FILTER_VALUES = {
    "tags": ["runbook"],
    "exclude_tags": ["draft"],
    "since_seconds": 60,
    "since": datetime(2020, 1, 1, tzinfo=UTC),
    "until": datetime(2020, 1, 1, tzinfo=UTC),
    "uri_prefix": ["docs/"],
    "session_ids": ["session"],
    "source_classes": ["asserted"],
    "formats": ["sql"],
    "block_types": ["code"],
    "match": "all",
    "contains": "error-42",
    "sources": ["team-wiki"],
    "kinds": ["web"],
}


def _input(**fields):
    return KnowledgeSearchInput(org="org", namespace="home", query="question", **fields)


def _indexed():
    return KnowledgeSearchOutput(results=[], embedding_model="model")


@pytest.fixture
def search(monkeypatch):
    """The handler over a scripted indexed search and a scripted live leg. `leg` holds
    the calls the live search got and the result it answers."""
    from server.knowledge.app import source_access

    state = SimpleNamespace(
        leg=[],
        result=None,
        read=[],
        prepared=[],
        published=[],
        started=asyncio.Event(),
        closed=asyncio.Event(),
        block=False,
        indexed=None,
        marks=False,
    )

    async def readable(org, namespace, names):
        state.read.append((org, namespace, list(names)))
        return [namespace, *(f"resolved:{n}" if n == "@me" else n for n in names)]

    async def prepare(org, namespaces, *, keeps_stale=False):
        state.prepared.append(list(namespaces))
        return SimpleNamespace(org=org, marked=False, searched_sources={})

    async def run_checked_search(request, plan):
        if state.indexed is not None:
            return await state.indexed()
        return SimpleNamespace(output=_indexed(), proofs=None, sources=None)

    async def leg(org, namespaces, query, *, top_k, selection=None):
        state.leg.append((org, namespaces, query, top_k, selection))
        if state.marks:
            assert request_work.mark_mirrored()
        state.started.set()
        try:
            if state.block:
                await asyncio.Event().wait()
            return state.result
        finally:
            state.closed.set()

    async def publish(result):
        state.published.append(result)
        return result

    monkeypatch.setattr(knowledge_search, "readable_namespaces", readable)
    monkeypatch.setattr(source_access, "prepare", prepare)
    monkeypatch.setattr(knowledge_search, "run_checked_search", run_checked_search)
    monkeypatch.setattr(live_search, "search", leg)
    monkeypatch.setattr(live_search, "publish", publish)
    return state


def _result(*outcomes, hits=()):
    contributions = tuple(
        Contribution(SimpleNamespace(), (hit,), named=named, principal="p-asker")
        for named, hit in hits
    )
    return LiveResult(contributions, 0.0, tuple(outcomes))


async def test_naming_sources_runs_the_leg_with_the_namespaces_the_request_reads(search):
    """Fails when the leg gets a namespace the request named but `readable_namespaces`
    did not pass, or gets the names out of the request's order."""
    hit = LiveProviderHit("id-1", "Title", "https://drive.google.com/file/d/id-1", "gdrive", "text")
    search.result = _result(
        Outcome("team", "drive", "searched", 1),
        Outcome("home", "notes", "not_found"),
        hits=[(("team", "drive"), hit)],
    )
    output = await knowledge_search.handle_knowledge_search(
        _input(namespaces=["team", "@me"], live_sources=_SOURCES, top_k=7)
    )
    assert search.read == [("org", "home", ["team", "@me"])]
    read = ["home", "team", "resolved:@me"]
    assert search.prepared == [read]
    assert search.leg == [("org", read, "question", 7, [("team", "drive"), ("home", "notes")])]
    assert search.published == [search.result]
    assert output.model_dump()["live"] == {
        "results": [
            {
                "id": "id-1",
                "title": "Title",
                "url": "https://drive.google.com/file/d/id-1",
                "provider": "gdrive",
                "content": "text",
                "source": {"namespace": "team", "name": "drive"},
            }
        ],
        "sources": [
            {"namespace": "team", "name": "drive", "status": "searched", "hits": 1, "reason": ""},
            {"namespace": "home", "name": "notes", "status": "not_found", "hits": 0, "reason": ""},
        ],
        "reason": "",
    }
    assert output.results == [] and output.embedding_model == "model"


@pytest.mark.parametrize("name", knowledge_search._STORED_CHUNK_FILTERS)
async def test_a_selection_with_a_stored_chunk_filter_or_a_long_query_is_refused(search, name):
    """One case a filter: a filter added to the hard filters is refused too, and has no
    value here until this test names one."""
    with pytest.raises(ValidationError) as refused:
        await knowledge_search.handle_knowledge_search(
            _input(live_sources=_SOURCES, **{name: _FILTER_VALUES[name]})
        )
    assert "live_sources" in str(refused.value) and name in str(refused.value)
    assert refused.value.code == "VALIDATION_FAILED" and refused.value.status_code == 422
    with pytest.raises(ValidationError, match="live_sources.*query"):
        await knowledge_search.handle_knowledge_search(
            KnowledgeSearchInput(
                org="org", namespace="home", query="q" * 1001, live_sources=_SOURCES
            )
        )
    # Refused before any read, and before the leg starts.
    assert search.read == search.prepared == search.leg == []
    # `namespaces` names the collection a source is in: it is no filter here.
    search.result = _result(Outcome("team", "drive", "not_found"))
    await knowledge_search.handle_knowledge_search(
        _input(namespaces=["team"], live_sources=_SOURCES[:1])
    )
    assert len(search.leg) == 1
    assert "namespaces" not in knowledge_search._STORED_CHUNK_FILTERS


def test_duplicates_and_a_fourth_name_are_refused():
    four = [{"namespace": "home", "name": f"source-{n}"} for n in range(4)]
    assert len(_input(live_sources=four[:3]).live_sources) == 3
    for refused in (
        four,
        [_SOURCES[0], _SOURCES[1], _SOURCES[0]],
        [{"namespace": "home", "name": ""}],
        [{"namespace": "", "name": "drive"}],
        [{"namespace": "home", "name": "drive", "kind": "gdrive"}],
    ):
        with pytest.raises(pydantic.ValidationError):
            _input(live_sources=refused)
    # The same name in two namespaces is two sources.
    twins = [{"namespace": "home", "name": "drive"}, {"namespace": "team", "name": "drive"}]
    assert len(_input(live_sources=twins).live_sources) == 2


async def test_a_source_named_as_me_and_by_its_namespace_is_refused(search):
    """Fails when `@me` and the personal collection's own name pass as two sources: the
    leg would ask the one source twice and serve its hits twice."""
    mine = personal_name("org", "user:alice")
    twice = [{"namespace": "@me", "name": "drive"}, {"namespace": mine, "name": "drive"}]
    with acting_as(principal("viewer", org="org", subject="user:alice", service_account=False)):
        with pytest.raises(ValidationError, match="live_sources names a source more than once"):
            await knowledge_search.handle_knowledge_search(
                _input(namespaces=["@me"], live_sources=twice)
            )
        # Refused before any read, and before the leg starts.
        assert search.read == search.prepared == search.leg == []
        # Another name in the same collection is another source.
        search.result = _result(Outcome("@me", "drive", "not_found"))
        other = [twice[0], {"namespace": mine, "name": "notes"}]
        await knowledge_search.handle_knowledge_search(
            _input(namespaces=["@me"], live_sources=other)
        )
        assert [call[4] for call in search.leg] == [[("@me", "drive"), (mine, "notes")]]
    # `@me` from a caller that is no end user names no collection: it repeats nothing.
    with acting_as(principal("viewer", org="org")):
        await knowledge_search.handle_knowledge_search(
            _input(namespaces=[mine], live_sources=twice)
        )
    assert len(search.leg) == 2


def test_a_selection_whose_every_source_is_cut_off_records_no_miss(monkeypatch):
    """Fails when an empty answer beside a live selection is stored as an unanswered
    query: what the sources would have answered is not known."""
    monkeypatch.setattr(knowledge_search.settings, "knowledge_gaps_enabled", True)
    assert knowledge_search._missed(_input(), [], skipped=False, dropped=False)
    named = _input(live_sources=_SOURCES)
    assert not knowledge_search._missed(named, [], skipped=False, dropped=False)


async def test_a_live_hit_is_receipted_from_its_leg_and_never_as_a_stored_chunk(search):
    hit = LiveProviderHit("id-1", "Title", "https://drive.google.com/file/d/id-1", "gdrive")
    search.result = _result(
        Outcome("team", "drive", "searched", 1), hits=[(("team", "drive"), hit)]
    )
    search.result.legs = (SimpleNamespace(id="live:team/drive"),)
    request = _input(namespaces=["team"], live_sources=_SOURCES[:1])
    output = await knowledge_search.handle_knowledge_search(request)
    assert len(output.live.results) == 1
    # The served legs ride the answer, off the wire, for the live rows of its receipt.
    assert output._live_legs == search.result.legs
    assert "_live_legs" not in output.model_dump()
    assert knowledge_items(request, output) == []
    # Only `results` holds the stored chunks an answer is receipted for: `live` adds none.
    stored = SimpleNamespace(source_uri="doc://a", chunk_idx=0, namespace="home", revision=3)
    receipted = SimpleNamespace(results=[stored], live=output.live)
    assert len(knowledge_items(request, receipted)) == 1


@pytest.mark.parametrize("served", [True, False])
async def test_a_served_selection_writes_its_stored_hits_receipts_to_the_private_store(
    search, monkeypatch, served
):
    """A selection that passes the gates marks the request, and a marked request writes
    its receipts, a stored hit's included, to the private store only. A refused gate marks
    nothing: the stored hit is receipted in the ordinary store as it is without a
    selection."""
    ordinary, private = [], []
    monkeypatch.setattr(read_receipts.settings, "read_receipts_enabled", True)
    monkeypatch.setattr(
        instances, "live_rows", lambda: [{"schema_version": receipt_store.MIGRATION_V2}]
    )
    monkeypatch.setattr(read_receipts.RECEIPTS, "enqueue", ordinary.extend)
    monkeypatch.setattr(read_receipts.PRIVATE, "enqueue", private.extend)
    stored = _SearchHit(
        source_uri="doc://a",
        chunk_idx=0,
        content="text",
        tags=[],
        distance=0.1,
        similarity=0.9,
        revision=3,
    )

    async def indexed():
        output = KnowledgeSearchOutput(results=[stored], embedding_model="model")
        return SimpleNamespace(output=output, proofs=None, sources=None)

    search.indexed = indexed
    search.marks = served
    search.result = _result(Outcome("team", "drive", "searched" if served else "unavailable"))
    with request_work.bind(request_work.RequestWork()):
        output = await receipted_knowledge_search(
            _input(namespaces=["team"], live_sources=_SOURCES[:1])
        )
        assert request_work.mirror_marked() is served
    assert len(output.results) == 1 and output.live is not None
    receipted = [("doc://a", 3)]
    assert [(row["item_key"], row["version"]) for row in private] == (receipted if served else [])
    assert [(row["item_key"], row["version"]) for row in ordinary] == ([] if served else receipted)


async def test_a_live_leg_is_receipted_with_the_hits_the_answer_served(search, monkeypatch):
    """Two named sources under a budget of 3: the first serves its 2 hits and the second
    1 of its 3. Each leg's row counts the hits the answer holds and their bytes, not what
    its source returned."""
    ordinary, private = [], []
    monkeypatch.setattr(read_receipts.settings, "read_receipts_enabled", True)
    monkeypatch.setattr(
        instances, "live_rows", lambda: [{"schema_version": receipt_store.MIGRATION_V2}]
    )
    monkeypatch.setattr(read_receipts.RECEIPTS, "enqueue", ordinary.extend)
    monkeypatch.setattr(read_receipts.PRIVATE, "enqueue", private.extend)
    legs, parts = [], {}
    for (namespace, name), returned in zip(
        [(s["namespace"], s["name"]) for s in _SOURCES], (2, 3), strict=True
    ):
        # 4 + 11 bytes a hit: its title and its text.
        hits = tuple(
            LiveProviderHit(f"{name}-{i}", "Plan", "https://example.com", "gdrive", "x" * 11)
            for i in range(returned)
        )
        leg = LegResult(
            id=f"live:{namespace}/{name}",
            namespace=namespace,
            registration_id=f"reg-{name}",
            source_name=name,
            engine="native",
            operation_id="",
            credential_mode="connected",
            state="searched",
            reason=None,
            rows=returned,
            bytes=15 * returned,
            locators=tuple(f"{namespace}/{name}/{hit.id}" for hit in hits),
        )
        legs.append(leg)
        parts[leg.id] = Contribution(
            SimpleNamespace(), hits, (namespace, name), leg.id, principal="p-asker"
        )
    contributions, served = live_search._fill(legs, parts, 3, named=True)
    search.result = LiveResult(
        tuple(contributions),
        0.0,
        (Outcome("team", "drive", "searched", 2), Outcome("home", "notes", "searched", 1)),
        legs=tuple(served),
    )
    search.marks = True
    with request_work.bind(request_work.RequestWork()):
        output = await receipted_knowledge_search(
            _input(namespaces=["team"], live_sources=_SOURCES)
        )
    assert len(output.live.results) == 3
    assert ordinary == []
    assert [
        (row["source_id"], row["rows"], row["bytes"]) for row in private if row["kind"] == LIVE_OP
    ] == [("reg-drive", 2, 30), ("reg-notes", 1, 15)]


async def test_no_live_section_without_a_selection(search, monkeypatch):
    """Fails when a request that names no source gets a `live` key, a changed field, or
    starts the leg."""

    async def checked(input, **_):
        return SimpleNamespace(output=_indexed(), proofs=None, sources=None)

    monkeypatch.setattr(knowledge_search, "checked_knowledge_search", checked)
    output = await knowledge_search.handle_knowledge_search(_input())
    expected = {
        "results": [],
        "reranked_by": "",
        "embedding_model": "model",
        "namespaces_skipped": [],
        "stale_dropped": 0,
        "vector_methods": [],
        "vector_index_skipped": [],
        "lexical_methods": [],
        "tie_shortlisted_legs": [],
        "coverage": {
            "complete": True,
            "legs": [{"leg": "knowledge", "state": "searched", "hits": 0}],
            "sources": [],
            "withheld": {},
            "trimmed": {},
            "summary": "Searched documents. An empty result is not evidence of absence.",
        },
        "code_note": "",
    }
    assert output.model_dump() == output.model_dump(mode="json") == expected
    assert list(output.model_dump()) == list(expected)
    assert output.model_dump_json() == (
        '{"results":[],"reranked_by":"","embedding_model":"model",'
        '"namespaces_skipped":[],"stale_dropped":0,'
        '"vector_methods":[],"vector_index_skipped":[],'
        '"lexical_methods":[],"tie_shortlisted_legs":[],'
        '"coverage":{"complete":true,"legs":[{"leg":"knowledge","state":"searched","hits":0}],'
        '"sources":[],"withheld":{},"trimmed":{},'
        '"summary":"Searched documents. An empty result is not evidence of absence."},'
        '"code_note":""}'
    )
    assert search.leg == [] and search.published == []


@pytest.mark.parametrize("outcome", ["indexed_failure", "caller_cancel"])
async def test_a_failed_indexed_search_cancels_and_joins_the_leg(search, outcome):
    search.block = True

    async def indexed():
        await search.started.wait()
        if outcome == "indexed_failure":
            raise ValueError("indexed failed")
        await asyncio.Event().wait()

    search.indexed = indexed
    task = asyncio.create_task(
        knowledge_search.handle_knowledge_search(_input(live_sources=_SOURCES))
    )
    await asyncio.wait_for(search.started.wait(), 1)
    if outcome == "caller_cancel":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        with pytest.raises(ValueError, match="indexed failed"):
            await task
    assert task.done() and search.closed.is_set()
    assert search.published == []


async def test_the_generic_tool_keeps_an_outcome_with_no_hit(search):
    """Through the trimmed MCP result: a source that answered nothing still reads
    `searched` with `hits: 0`, and the empty result list is kept."""
    search.result = _result(
        Outcome("team", "drive", "searched", 0), Outcome("home", "notes", "cut_off", 0, "time")
    )
    output = await knowledge_search.handle_knowledge_search(
        _input(namespaces=["team"], live_sources=_SOURCES)
    )
    lean = lean_result(output.model_dump(), {"query": "question"})
    assert lean["live"] == {
        "results": [],
        "sources": [
            {"namespace": "team", "name": "drive", "status": "searched", "hits": 0},
            {
                "namespace": "home",
                "name": "notes",
                "status": "cut_off",
                "hits": 0,
                "reason": "time",
            },
        ],
    }
