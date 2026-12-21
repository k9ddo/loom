"""Checked stack fallback rebuilds every knowledge-derived field from ordinary rows."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server.auth.reader_identity import ReaderIdentity
from server.core import per_item_scope, pg, request_work
from server.knowledge.app import (
    hit_documents,
    pg_serving,
    search,
    source_access,
    source_search,
    source_search_passes,
    synced_from,
)
from server.knowledge.app.search import ChunkHit
from server.knowledge.app.source_search import Hydrated
from server.knowledge.domain.access_list import AccessList
from server.knowledge.store import source_candidates
from server.memory.api.models_lifecycle import MemoryStackInput, _StackEntry
from server.memory.app import stack
from server.observability import degradations
from server.settings import settings
from tests.unit.test_knowledge_search_synced_from import _address, _copy, _state, _Store

NS = "acl-" + "1" * 24
SID = "11111111-1111-4111-8111-111111111111"
URI = "gdrive:file#" + SID


def hit(name, *, tags=(), content=None, distance=0.5):
    return ChunkHit("docs", name, 0, content or name, list(tags), distance, score=1 - distance)


@pytest.fixture
def world(monkeypatch):
    token = request_work._current.set(None)
    request_work.begin()
    assert request_work.mark_mirrored()
    clock = SimpleNamespace(at=datetime(2025, 1, 1, tzinfo=UTC))
    monkeypatch.setattr(source_access, "now", lambda: clock.at)
    monkeypatch.setattr(settings, "knowledge_source_acl_stale_seconds", 5)
    reader = ReaderIdentity("lee", frozenset({"lee@example.com"}), frozenset())
    plan = source_access.ReadPlan(
        "acme",
        sources={(NS, SID): "docs"},
        listing_starts={(NS, SID): clock.at},
        reader=reader,
        marked=True,
        _bindings=((NS, SID, "docs"),),
    )
    item = source_access.Admitted(
        "docs",
        {
            "namespace": NS,
            "source_uri": URI,
            "chunk_idx": 0,
            "doc_version": 10,
            "revision": 0,
            "distance": 0.05,
            "lexical": 0.0,
            "matched": [],
        },
        {
            "namespace": NS,
            "source_uri": URI,
            "version": 10,
            "revision": 0,
            "ingested_at": clock.at,
            "tags": ["source-id:" + SID],
        },
        AccessList(emails=("lee@example.com",)),
        reader_emails=reader.emails,
    )
    state = SimpleNamespace(
        admit=True,
        revoked=False,
        chunk_gone=False,
        first=[hit("first-a"), hit("first-b")],
        wide=[hit("wide-a"), hit("wide-b")],
        queries=[],
        embeddings=[],
        prefix_calls=0,
        first_error=None,
        wide_error=None,
        content="private",
        metadata="",
    )

    async def check(candidates, **_kwargs):
        return [item] if candidates and state.admit and not state.revoked else []

    async def prepare(org, namespaces):
        assert org == "acme" and namespaces == ["docs"]
        assert request_work.mark_mirrored()
        return plan

    async def discover(_plan, query, **_kwargs):
        assert _plan is plan and query.namespaces == ("docs",)
        return {"semantic": [item]} if state.admit and not state.revoked else {}

    async def hydrate(_plan, pools, **_kwargs):
        return {
            leg: [
                Hydrated(entry, {"content": state.content, "chunk_metadata": state.metadata})
                for entry in entries
            ]
            for leg, entries in pools.items()
        }

    async def keys(org, model, keys, *, embedded_only=True):
        assert org == "acme" and model == "fake"
        return [] if state.chunk_gone else keys

    async def profile(_input, fill):
        state.prefix_calls += 1
        fill.add(
            _StackEntry(
                section="profile",
                memory_key="profile.render",
                memory_type="profile",
                value="prefix",
                tokens=1,
            )
        )

    class Embedder:
        model_name = "fake"

        async def embed(self, text):
            state.embeddings.append(text)
            return [1.0]

    async def ranked(query):
        assert query.keys == query.tokens == []
        assert query.namespaces == ("docs",)
        state.queries.append(query.top_k)
        error = state.first_error if query.top_k == 2 else state.wide_error
        if error is not None:
            raise error
        return state.first if query.top_k == 2 else state.wide

    monkeypatch.setattr(plan, "check", check)
    monkeypatch.setattr(source_access, "prepare", prepare)
    monkeypatch.setattr(source_search_passes, "discover", discover)
    monkeypatch.setattr(source_search_passes, "hydrate", hydrate)
    monkeypatch.setattr(source_candidates, "chunk_keys", keys)
    monkeypatch.setattr(stack, "get_client", lambda: SimpleNamespace())
    monkeypatch.setattr(stack, "_stack_profile", profile)
    monkeypatch.setattr(stack, "_stack_pinned", AsyncMock())
    monkeypatch.setattr(stack, "_stack_recent", AsyncMock(return_value=""))
    monkeypatch.setattr("server.embedding.get_embedder", Embedder)
    monkeypatch.setattr(search, "hybrid_search", ranked)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    yield SimpleNamespace(state=state, plan=plan, clock=clock, item=item)
    request_work._current.reset(token)


def request(**changes):
    return MemoryStackInput(
        org="acme",
        namespace="docs",
        agent="reader",
        seed_query="question",
        procedure_limit=0,
        include_knowledge=True,
        knowledge_top_k=2,
        **changes,
    )


@pytest.mark.parametrize("admit", [False, True])
async def test_marked_stack_uses_exact_separate_widths_and_one_seed_embedding(world, admit):
    world.state.admit = admit
    output = await stack.handle_memory_stack(request())
    assert world.state.queries == [2, 8] and world.state.embeddings == ["question"]
    values = [entry.value for entry in output.entries if entry.section == "knowledge"]
    assert values == (["private", "first-a"] if admit else ["first-a", "first-b"])
    assert world.state.prefix_calls == 1


async def test_a_stack_whose_scope_leaves_its_sources_out_counts_their_copies(world, monkeypatch):
    """A pack that serves no item gives the stack a plan that leaves its sources out: the
    stack serves its ordinary passages and counts the copies its first width ranks, a
    plan that leaves nothing out still answers the entry, and a plan prepared without the
    count (`memory.stack`'s own) counts nothing, so another read's count names no number."""
    counted = []

    async def count_left_out(plan, query, *, legs, ordinary):
        counted.append((plan, query.namespaces, query.top_k, legs, ordinary))
        per_item_scope.note_left_out([(NS, URI)])

    monkeypatch.setattr(source_search, "count_left_out", count_left_out)
    left_out = source_access.ReadPlan(
        "acme", left_out_sources={(NS, SID): "docs"}, counts_left_out=True
    )
    scope = per_item_scope.PerItemScope(
        per_item_scope.Items.NONE, per_item_scope.Rows.NONE, counts=True
    )
    with per_item_scope.bound(scope):
        checked = await stack.run_checked_stack(request(), left_out)
        entry = per_item_scope.applied_entry()
    assert [e.value for e in checked.output.entries] == ["prefix", "first-a", "first-b"]
    # The documents of the first width's ordinary passages shadow their copies.
    ordinary = {("docs", "first-a"), ("docs", "first-b")}
    assert counted == [(left_out, ("docs",), 2, ("semantic",), ordinary)]
    assert entry is not None and entry.left_out == 1
    with per_item_scope.bound(scope):
        await stack.run_checked_stack(
            request(), source_access.ReadPlan("acme", counts_left_out=True)
        )
        entry = per_item_scope.applied_entry()
    assert len(counted) == 1 and entry is not None and entry.left_out == 0
    with per_item_scope.bound(scope):
        await stack.run_checked_stack(request(), source_access.ReadPlan("acme"))
        assert per_item_scope.applied_entry() is None
        per_item_scope.note_left_out()  # another read of the request counts
        entry = per_item_scope.applied_entry()
    assert len(counted) == 1 and entry is not None and entry.left_out is None


@pytest.mark.parametrize("loss", ["revoked", "chunk_gone", "failed", "unread"])
async def test_later_loss_rebuilds_the_whole_stack_without_retrieval_or_prefix_replay(world, loss):
    checked = await stack.run_checked_stack(request(), world.plan)
    assert checked.output.entries[-2].value == "private"
    if loss in {"failed", "unread"}:
        setattr(world.plan, loss, True)
    else:
        setattr(world.state, loss, True)
    actual = await checked.current()
    assert [entry.value for entry in actual.entries] == ["prefix", "first-a", "first-b"]
    assert checked.lost and checked.fresh()
    assert await checked.current() == actual and await checked.ordinary() == actual
    assert world.state.queries == [2, 8] and world.state.prefix_calls == 1
    assert world.state.embeddings == ["question"]


async def test_private_token_overflow_cannot_leave_the_ordinary_stack_truncated(world):
    world.state.content = "private" * 200
    checked = await stack.run_checked_stack(request(token_budget=200), world.plan)
    assert checked.output.truncated and len(checked.output.entries) == 1
    world.state.revoked = True
    actual = await checked.current()
    assert not actual.truncated and actual.section_counts["knowledge"] == 2
    world.state.admit = False
    baseline = await stack.run_checked_stack(request(token_budget=200), world.plan)
    assert actual.model_dump() == (await baseline.current()).model_dump()


async def test_a_lost_proof_serves_the_ordinary_copy_with_its_source_state(world, monkeypatch):
    """A marked stack reads its copies' source state once, for its mixed selection and
    the ordinary one together. Fails when the read covers the mixed selection alone: a
    worker's copy only the ordinary selection holds reads `unknown` once the proof is
    lost."""
    copy = replace(hit(_address("page-1")), source_class="imported")
    world.state.first = [hit("first-a"), copy]
    store = _Store([_copy("docs", "page-1")], {"docs": {"notes": _state(status="blocked")}})
    monkeypatch.setattr(hit_documents.documents, "page_documents", store.page_documents)
    monkeypatch.setattr(synced_from.store, "read_states", store.read_states)
    reads = ([("acme", [("docs", copy.source_uri)])], [("acme", "docs", ["notes"])])
    checked = await stack.run_checked_stack(request(), world.plan)
    assert [e.value for e in checked.output.entries] == ["prefix", "private", "first-a"]
    assert (store.document_reads, store.state_reads) == reads
    world.state.revoked = True
    served = (await checked.current()).entries[-1]
    assert served.memory_key == copy.source_uri
    assert served.use_guidance.freshness.source == "not_syncing"
    assert (store.document_reads, store.state_reads) == reads


async def test_suppressed_mixed_widening_uses_saved_complete_ordinary_wider_pass(world):
    world.state.first = [
        hit("rule", tags=("source-kind:assistant_turn", "agent:other")),
        hit("first-b"),
    ]
    checked = await stack.run_checked_stack(request(), world.plan)
    assert [entry.value for entry in checked.output.entries] == ["prefix", "private", "first-b"]
    world.state.revoked = True
    output = await checked.current()
    assert [entry.value for entry in output.entries] == ["prefix", "wide-a", "wide-b"]
    assert world.state.queries == [2, 8]


async def test_a_copy_only_the_mixed_selection_holds_is_served_with_its_source_state(
    world, monkeypatch
):
    """The one read of a marked stack covers its mixed selection. Another agent's rule
    sends the ordinary selection to the wider pass, which holds no copy, so the worker's
    copy ranked ahead of the rule is in the mixed selection alone. Fails when the read
    covers the ordinary selection alone: no document is read and the served copy reads
    `unknown`."""
    copy = replace(hit(_address("page-1"), distance=0.2), source_class="imported")
    world.state.first = [copy, hit("rule", tags=("source-kind:assistant_turn", "agent:other"))]
    store = _Store([_copy("docs", "page-1")], {"docs": {"notes": _state(status="blocked")}})
    monkeypatch.setattr(hit_documents.documents, "page_documents", store.page_documents)
    monkeypatch.setattr(synced_from.store, "read_states", store.read_states)
    reads = ([("acme", [("docs", copy.source_uri)])], [("acme", "docs", ["notes"])])
    checked = await stack.run_checked_stack(request(), world.plan)
    served = checked.output.entries[-1]
    assert [e.value for e in checked.output.entries] == ["prefix", "private", copy.source_uri]
    assert served.use_guidance.freshness.source == "not_syncing"
    assert (store.document_reads, store.state_reads) == reads
    # The ordinary selection, served once the proof is lost, holds no copy.
    world.state.revoked = True
    output = await checked.current()
    assert [entry.value for entry in output.entries] == ["prefix", "wide-a", "wide-b"]
    assert (store.document_reads, store.state_reads) == reads


async def test_the_procedures_and_the_knowledge_section_run_together(world, monkeypatch):
    """A stack that matches procedures collects its knowledge beside them, so the
    knowledge section's reads run beside the procedure match. The procedures here end
    only once the knowledge section's first search has begun. Fails when the two run one
    after the other: the procedures wait out their bound. The entries keep their order,
    the procedure ahead of the knowledge."""
    searching = asyncio.Event()
    ranked = search.hybrid_search

    async def searched(query):
        searching.set()
        return await ranked(query)

    async def procedures(_input, fill):
        await asyncio.wait_for(searching.wait(), 5)
        fill.add(
            _StackEntry(
                section="procedure",
                memory_key="deploy",
                memory_type="procedure",
                value="matched",
                tokens=1,
            )
        )

    monkeypatch.setattr(search, "hybrid_search", searched)
    monkeypatch.setattr(stack, "_stack_procedures", procedures)
    asked = request().model_copy(update={"procedure_limit": 2})
    checked = await stack.run_checked_stack(asked, world.plan)
    values = [entry.value for entry in checked.output.entries]
    assert values == ["prefix", "matched", "private", "first-a"]
    assert world.state.queries == [2, 8]


@pytest.mark.parametrize(
    "asked", [{"seed_query": "", "procedure_limit": 3}, {"procedure_limit": 0}]
)
async def test_a_stack_that_asks_for_no_procedure_matches_none(monkeypatch, asked):
    """The procedure section holds its own condition, so the stack collects it beside the
    knowledge whatever the request asks: with no `seed_query`, or a `procedure_limit` of
    0, it matches no procedure and notes nothing. Fails when the section leaves the
    condition to its caller: the match refuses its input and the stack is noted
    `procedures_dropped`."""
    matched = []

    async def match(match_input):
        matched.append(match_input)
        raise RuntimeError("no match is asked for")

    monkeypatch.setattr("server.memory.app.procedure.handle_procedure_match", match)
    fill = stack._StackFill(budget=1000)
    with degradations.scoped() as noted:
        await stack._stack_procedures(request().model_copy(update=asked), fill)
    assert (matched, fill.entries, noted) == ([], [], [])


async def test_optional_wider_failure_keeps_the_first_ordinary_pass_without_retry(world, caplog):
    world.state.first = [
        hit("rule", tags=("source-kind:assistant_turn", "agent:other")),
        hit("first-b"),
    ]
    world.state.wide_error = RuntimeError("private backend marker")
    checked = await stack.run_checked_stack(request(), world.plan)
    world.state.revoked = True
    output = await checked.current()
    assert [entry.value for entry in output.entries] == ["prefix", "first-b"]
    assert world.state.queries == [2, 8]
    assert "private backend marker" not in caplog.text


async def test_first_failure_is_not_rescued_by_wide_success(world):
    world.state.first_error = RuntimeError("private first failure")
    output = await stack.handle_memory_stack(request())
    assert [entry.value for entry in output.entries] == ["prefix"]
    assert world.state.queries == [2]


async def test_pure_outer_freshness_detects_expiry_after_another_pool_waits(world):
    checked = await stack.run_checked_stack(request(), world.plan)
    assert checked.fresh()
    world.clock.at += timedelta(seconds=6)
    assert not checked.fresh()
    output = await checked.current()
    assert [entry.value for entry in output.entries] == ["prefix", "first-a", "first-b"]


async def test_wider_cancellation_propagates(world):
    world.state.wide_error = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await stack.handle_memory_stack(request())


async def test_wrong_org_plan_refuses_before_the_first_provider(world):
    with pytest.raises(ValueError, match="document read scope changed"):
        await stack.run_checked_stack(request(), replace(world.plan, org="other"))
    assert world.state.prefix_calls == 0 and not world.state.queries and not world.state.embeddings


async def test_retired_ordinary_fallback_and_shadow_disappear_from_the_same_snapshot(
    world, monkeypatch
):
    world.state.first = [hit("gdrive:file")]
    calls = 0

    async def keep(_org, hits):
        nonlocal calls
        calls += 1
        kept = hits if calls == 1 else [h for h in hits if h.source_uri != "gdrive:file"]
        return kept, len(hits) - len(kept)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_serving, "keep_served", keep)
    checked = await stack.run_checked_stack(request(), world.plan)
    assert [entry.value for entry in checked.output.entries] == ["prefix", "private"]
    world.state.revoked = True
    assert [entry.value for entry in (await checked.current()).entries] == ["prefix"]
    assert world.state.queries == [2, 8]


async def test_fresh_serving_uses_physical_rows_and_the_actual_refill_query(world, monkeypatch):
    old = replace(hit("gdrive:file", content="old"), doc_version=10, revision=0)
    new = replace(old, content="current", doc_version=11, revision=1)
    queries, candidates = [], []
    calls = 0

    async def ranked(query):
        queries.append(query.top_k)
        return [old, new]

    async def keep(_org, hits):
        nonlocal calls
        calls += 1
        # A headless first read admits both versions; publication races its refill.
        kept = hits if calls <= 2 else [h for h in hits if h.doc_version == 11]
        return kept, len(hits) - len(kept)

    original = source_search_passes.discover

    async def discover(plan, query, **kwargs):
        candidates.append(query.top_k)
        return await original(plan, query, **kwargs)

    monkeypatch.setattr(search, "hybrid_search", ranked)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_serving, "keep_served", keep)
    monkeypatch.setattr(source_search_passes, "discover", discover)
    checked = await stack.run_checked_stack(request(), world.plan)
    assert queries == [2, 4, 8]
    assert candidates == [4, 8]
    # The live new raw row still shadows the source family, while the old physical
    # fallback is gone. Logical-key membership must not retain the old object.
    assert [entry.value for entry in checked.output.entries] == ["prefix"]


@pytest.mark.asyncio
@pytest.mark.parametrize("section", ["_stack_pinned", "_stack_recent"])
async def test_pinned_and_recent_queries_drop_an_ended_validity_interval(
    section: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A row whose `valid_to` has passed is not current, so it never rides the stack with
    follow_if_applicable guidance before retention handles it."""
    seen: list[str] = []

    class _CH:
        async def query_all(self, sql: str, params: object = None) -> list[dict]:
            seen.append(sql)
            return []

    monkeypatch.setattr(stack, "request_scope", lambda: None)
    monkeypatch.setattr(stack, "scope_and", lambda scope, params: "")
    fill = stack._StackFill(budget=1000)
    await getattr(stack, section)(
        _CH(), MemoryStackInput(org="o", namespace="ns", agent="a", seed_query="q"), fill
    )
    assert "valid_to IS NULL OR valid_to > now()" in seen[0]


@contextmanager
def _noting():
    """An open set of read-receipt notes, as a receipted op holds while it runs."""
    from server.memory.app import read_receipts as rr

    notes = {}
    token = rr._notes.set(rr._Bag(notes))
    try:
        yield notes
    finally:
        rr._notes.reset(token)


def test_a_knowledge_entry_carries_its_document_item_and_notes_its_revision():
    """The stack's hits pass no document search, so the render names the passage an
    entry is and notes its document's revision with its stored version. The item is
    private: no dump holds it. A second render of the same hits notes the same."""
    from server.memory.domain.read_receipts import DOCUMENT, Item, Noted

    shown = ChunkHit(
        "docs", "handbook.md", 3, "ten days carry over", [], 0.2, doc_version=11, revision=4
    )
    with _noting() as notes:
        first = stack._render(stack._StackFill(budget=100), [shown])
        again = stack._render(stack._StackFill(budget=100), [shown])
    [entry] = first.entries
    assert (entry.section, entry.memory_key) == ("knowledge", "handbook.md")
    assert entry._document == Item(DOCUMENT, "docs", "handbook.md", 4, 3)
    assert "_document" not in entry.model_dump() and "_document" not in first.model_dump_json()
    assert notes == {(DOCUMENT, "docs", "handbook.md"): {4: Noted(4, "", 11)}}
    assert again == first


def test_a_hit_that_did_not_fit_carries_no_item():
    """A hit past the stack's budget is never an entry: it has no item and no note."""
    from server.memory.domain.read_receipts import DOCUMENT

    fits = ChunkHit("docs", "short.md", 0, "x" * 40, [], 0.2, revision=2)
    over = ChunkHit("docs", "long.md", 1, "y" * 400, [], 0.3, revision=5)
    with _noting() as notes:
        out = stack._render(stack._StackFill(budget=20), [fits, over])
    assert [e.memory_key for e in out.entries] == ["short.md"] and out.truncated
    assert [e._document.key for e in out.entries] == ["short.md"]
    assert list(notes) == [(DOCUMENT, "docs", "short.md")]


@pytest.mark.parametrize("stored", [11, 0])
async def test_a_discarded_mirrored_stack_leaves_no_note_beside_the_ordinary_passage(world, stored):
    """A mirrored copy and the ordinary copy at its address share a revision and differ in
    stored version. The mirrored stack is rendered under private work, whose notes are
    kept apart, and so is the stack that replaces it once its document is lost: the
    notes made outside private work hold nothing of either. The render outside private
    work notes the ordinary passage at its own stored version, and the answer's passage
    takes that note over the mirrored copy's: a note made under private work names only
    a revision no other note names."""
    from server.memory.app import read_receipts as rr
    from server.memory.domain.read_receipts import DOCUMENT, Item, Noted, receipts

    world.item.candidate["revision"] = world.item.document["revision"] = 4
    world.state.metadata = '{"revision": 4}'
    # The first width holds no ordinary copy to shadow the mirrored one, and a rule of
    # another agent that sends the ordinary selection to the wider width, which does.
    public = replace(hit("gdrive:file", content="public copy"), revision=4, doc_version=stored)
    rule = hit("rule", tags=("source-kind:assistant_turn", "agent:other"))
    world.state.first, world.state.wide = [rule, hit("first-b")], [public]
    passage = Item(DOCUMENT, "docs", "gdrive:file", 4, 0)

    def shown(output):
        return [(e.value, e._document) for e in output.entries if e.section == "knowledge"]

    asked = request()
    bag = rr._Bag()
    token = rr._notes.set(bag)
    try:
        checked = await stack.run_checked_stack(asked, world.plan)
        assert shown(await checked.current())[0] == ("private", passage)
        assert bag.notes == {}
        world.state.revoked = True
        assert shown(await checked.current()) == [("public copy", passage)]
        assert checked.lost and bag.notes == {}
        output = await checked.ordinary()
    finally:
        rr._notes.reset(token)
    assert shown(output) == [("public copy", passage)]
    assert bag.notes == {(DOCUMENT, "docs", "gdrive:file"): {4: Noted(4, "", stored)}}
    assert bag.private  # the mirrored render noted its copy under private work
    assert receipts(rr.stack_items(asked, output), bag.paired()) == [
        (passage, Noted(4, "", stored))
    ]
