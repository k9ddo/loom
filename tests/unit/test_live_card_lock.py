"""A live source's schema card is written, moved, restored and deleted by its cards writer
alone: every other writer is refused (422 `LIVE_CARD_LOCKED`) before anything is read.

A defect these fail on: a document write route that stores, moves, restores or removes a
document at a `live-card:` address without the lock, so an agent could change text the
cards writer builds from an approved spec, or a lock that refuses the cards writer."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

import pytest

from server.core.errors import ValidationError
from server.knowledge.api.models_knowledge import (
    KnowledgeBulkDeleteInput,
    KnowledgeDedupResolveInput,
    KnowledgeDeleteInput,
    KnowledgeIngestInput,
    KnowledgeMoveInput,
    KnowledgeRestoreInput,
    KnowledgeUpdateMetadataInput,
    KnowledgeUpsertInput,
)
from server.knowledge.app import dedup, ingest, move, restore, writes
from server.knowledge.domain import document_review
from server.knowledge.domain.sources import LIVE_CARDS_ACTOR, require_live_card_writer
from server.memory.domain.provenance import pipeline_actor
from tests.unit.ch_fake import RecordingCH

CARD = "live-card:events:db.events"
ORG, NS = "acme", "team"

# Each document route that can name a live-card address, and the function that refuses
# it there. A text write is refused by the plan every text write makes.
LOCKED: dict[str, Callable[..., Any]] = {
    "knowledge.upsert": writes._plan,
    "knowledge.add": writes._plan,
    "knowledge.bulk_add": writes._plan,
    "knowledge.ingest": ingest.handle_knowledge_ingest,
    "knowledge.update_metadata": writes.handle_knowledge_update_metadata,
    "knowledge.delete": writes.handle_knowledge_delete,
    "knowledge.bulk_delete": writes.handle_knowledge_bulk_delete,
    "knowledge.move": move.handle_knowledge_move,
    "knowledge.restore": restore.handle_knowledge_restore,
    "knowledge.dedup_resolve": dedup.handle_knowledge_dedup_resolve,
}
# Routes outside the lock, each with why no live-card text changes through it.
NOT_LOCKED = {
    "learnings.review": "writes a new learning:// document only",
    "knowledge.dataset_approve": "approves a data set of a file's extraction; a card has none",
    "knowledge.draft_decide": "publishes a draft through the text write's plan",
    "collection.document_rules_set": "sets a namespace's review rules and writes no document",
    "internal:code_draft": "stores a code draft, published only through knowledge.draft_decide",
}


def test_every_document_write_route_is_locked_or_says_why_not() -> None:
    routed = {op for r in document_review.ROUTES if r.outcome != "exempt" for op in r.ops}
    assert sorted(routed) == sorted(set(LOCKED) | set(NOT_LOCKED))
    assert set(LOCKED) & set(NOT_LOCKED) == set()
    for name, fn in LOCKED.items():
        assert "require_live_card_writer(" in inspect.getsource(fn), name


def test_only_the_cards_writer_passes() -> None:
    require_live_card_writer(CARD, LIVE_CARDS_ACTOR)
    require_live_card_writer("docs/readme.md", "human:dana@example.com")
    for writer in ("human:dana@example.com", "agent:helper", "worker:source-sync", ""):
        with pytest.raises(ValidationError) as e:
            require_live_card_writer(CARD, writer)
        assert e.value.to_detail()["code"] == "LIVE_CARD_LOCKED"
        assert "approved spec" in e.value.message


def test_the_text_write_plan_refuses_a_card_for_any_other_writer() -> None:
    body = KnowledgeUpsertInput(org=ORG, namespace=NS, source_uri=CARD, content="# db.events\n")
    stamp = {
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "actor": "human:dana@example.com",
        "source_class": "asserted",
    }
    with pytest.raises(ValidationError) as e:
        writes._plan(None, body, stamp)
    assert e.value.to_detail()["code"] == "LIVE_CARD_LOCKED"
    plan = writes._plan(None, body, {**stamp, "actor": LIVE_CARDS_ACTOR, "source_class": "derived"})
    assert plan.author["actor"] == LIVE_CARDS_ACTOR


@pytest.fixture
def no_reads(monkeypatch: pytest.MonkeyPatch) -> Iterator[RecordingCH]:
    """A store that fails any statement, and a person as the writer: a refusal before
    the first read is the only way through."""
    ch = RecordingCH().install(monkeypatch)
    with pipeline_actor("human:dana@example.com"):
        yield ch


_CALLS: dict[str, Callable[[], Awaitable[Any]]] = {
    "update_metadata": lambda: writes.handle_knowledge_update_metadata(
        KnowledgeUpdateMetadataInput(org=ORG, namespace=NS, source_uri=CARD, title="Mine")
    ),
    "delete": lambda: writes.handle_knowledge_delete(
        KnowledgeDeleteInput(org=ORG, namespace=NS, source_uri=CARD)
    ),
    "bulk_delete": lambda: writes.handle_knowledge_bulk_delete(
        KnowledgeBulkDeleteInput(org=ORG, namespace=NS, source_uris=["docs/a.md", CARD])
    ),
    "move": lambda: move.handle_knowledge_move(
        KnowledgeMoveInput(org=ORG, namespace=NS, source_uris=[CARD], to_namespace="other")
    ),
    "restore": lambda: restore.handle_knowledge_restore(
        KnowledgeRestoreInput(org=ORG, namespace=NS, source_uri=CARD)
    ),
    "ingest": lambda: ingest.handle_knowledge_ingest(
        KnowledgeIngestInput(org=ORG, namespace=NS, source_uri=CARD, upload_id="up-1")
    ),
    "dedup_resolve": lambda: dedup.handle_knowledge_dedup_resolve(
        KnowledgeDedupResolveInput(
            org=ORG,
            namespace=NS,
            canonical_uri="docs/events.md",
            duplicate_uri=CARD,
            decision="keep_canonical",
            confirm_duplicate_uri=CARD,
        )
    ),
}


@pytest.mark.parametrize("route", sorted(_CALLS))
async def test_a_route_refuses_a_card_before_any_read(route: str, no_reads: RecordingCH) -> None:
    with pytest.raises(ValidationError) as e:
        await _CALLS[route]()
    assert e.value.to_detail()["code"] == "LIVE_CARD_LOCKED"
    assert no_reads.calls == []
