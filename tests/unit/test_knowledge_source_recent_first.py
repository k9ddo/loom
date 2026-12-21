"""A native source's backfill writes its newest files first and keeps up with edits: a turn
cut at its document bound leaves the oldest for the next turn, which lists again, so a
file edited meanwhile is written at its new revision before the older ones, and once the
walk completes the next incremental turn stores a further edit. Run on the in-memory
registry and folder store of tests/unit/test_knowledge_source_sync.py."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from server.knowledge.app import source_sync
from server.knowledge.domain.sources import CUT_DOCUMENTS
from server.settings import settings
from tests.unit.source_claims_fake import claims as claims  # the fixture
from tests.unit.test_knowledge_source_sync import DOCS, _detail, _file, _listings, _uri, _World
from tests.unit.test_knowledge_source_sync import world as world  # the fixture


def _written(world: _World) -> list[str]:
    """The files written since the last clear, in order."""
    ids = [inp.metadata["ingested_from"] for inp, _ in world.upserts]
    world.upserts.clear()
    return ids


def _revision(world: _World, file_id: str) -> str:
    return world.docs[_uri(file_id)]["metadata"]["source_revision"]


def _edit(world: _World, i: int, at: str) -> None:
    """File `i` is edited upstream at `at`: a new revision with new text."""
    world.files[i]["modifiedTime"] = at
    world.file_answers[f"doc{i:02d}"] = httpx.Response(200, text=f"# Design\n\nEdited at {at}.")


def _docs(*numbers: int) -> list[str]:
    return [f"doc{i:02d}" for i in numbers]


def test_recent_first_backfill_keeps_edits(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "knowledge_source_sync_documents_per_turn", 10)
    world.files = [
        _file(f"doc{i:02d}", DOCS, f"2026-01-{i + 1:02d}T00:00:00.000Z") for i in range(30)
    ]
    asyncio.run(source_sync.run_sync())
    assert _written(world) == _docs(*range(29, 19, -1))
    assert _detail(world)["cut_reason"] == CUT_DOCUMENTS
    # The oldest file not written yet is edited during the backfill: the next turn lists
    # again and writes it first, at its new revision.
    _edit(world, 0, edited := "2026-02-01T00:00:00.000Z")
    asyncio.run(source_sync.run_sync())
    assert _written(world) == _docs(0, *range(19, 10, -1))
    assert _revision(world, "doc00") == edited
    asyncio.run(source_sync.run_sync())
    assert _written(world) == _docs(*range(10, 0, -1))
    assert _detail(world)["cut_reason"] == ""  # the walk completed
    # After it, an incremental turn stores a further edit at its new revision.
    _edit(world, 5, again := "2026-02-02T00:00:00.000Z")
    asyncio.run(source_sync.run_sync())
    assert "modifiedTime >" in _listings(world)[-1]
    assert _written(world) == _docs(5) and _revision(world, "doc05") == again
