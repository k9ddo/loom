"""What a sync turn does about its items' links: the counts its writes report reach the
source's sync state, and an unchanged copy whose links are behind its text is derived
again from the stored copy after the listing, with no fetch. Run on the in-memory
registry and folder store of tests/unit/test_knowledge_source_sync.py."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any

import pytest

from server.knowledge.app import item_links_write, revalidation, source_sync, writes
from server.knowledge.app.document_effects import WriteContext
from server.knowledge.domain.item_links import (
    Authority,
    Basis,
    Contribution,
    Contributor,
    DeriveInput,
    LinkAssertion,
    LinkTally,
    WriteCounts,
)
from server.knowledge.domain.sources import MIRRORED_ACCESS, sync_of, sync_shown
from server.knowledge.store import item_links as links_store
from server.knowledge.store.documents import DocumentRow
from server.knowledge.store.item_links import DerivationRecord
from server.memory.domain.provenance import pipeline_actor_var
from server.settings import settings
from tests.fixtures.links.relation_seed_world import world as relation_world
from tests.unit.source_claims_fake import claims as claims  # the fixture
from tests.unit.test_item_links_write import Store
from tests.unit.test_knowledge_source_sync import (
    DOCS,
    NS,
    _detail,
    _file,
    _source,
    _World,
)
from tests.unit.test_knowledge_source_sync import world as world  # the fixture

REV1 = "2026-01-01T00:00:00.000Z"
URI = "https://docs.example.com/document/d/doc1/edit"


def _record(state: str, revision: int = 1) -> DerivationRecord:
    return DerivationRecord(
        source_uri=URI,
        source_name="decks",
        revision=revision,
        content_sha256="",
        profile_version=0,
        profile_digest="",
        state=state,
        agent="-",
        user_id="-",
        session_id="-",
        version=1,
    )


@pytest.fixture
def stored(world: _World, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """doc1 stored at REV1 by a first turn with the gate closed; then the gate open, the
    copies carrying their revision as the store reads them, and what the catch-up was
    handed. `records` is what the derivation records read answers."""
    world.files = [_file("doc1", DOCS, REV1)]
    asyncio.run(source_sync.run_sync())
    assert URI in world.docs
    seen: dict[str, Any] = {"records": {}, "caught_up": [], "record_reads": 0}

    def _with_revision(read: Callable[..., Any]) -> Callable[..., Any]:
        async def _read(*a: Any, **kw: Any) -> list[dict[str, str]]:
            return [{**c, "revision": "1"} for c in await read(*a, **kw)]

        return _read

    for name in ("every_copy", "revisions_at"):
        monkeypatch.setattr(source_sync.store, name, _with_revision(getattr(world, name)))

    async def _open() -> bool:
        return True

    async def _records(org: str, ns: str, uris: Sequence[str], **_: Any) -> dict[str, Any]:
        assert ns == NS
        seen["record_reads"] += 1
        return {u: r for u, r in seen["records"].items() if u in uris}

    async def _caught_up(org: str, ns: str, uris: list[str]) -> int:
        seen["caught_up"].append(uris)
        return len(uris)

    monkeypatch.setattr(item_links_write, "links_open", _open)
    monkeypatch.setattr(links_store, "derivation_records", _records)
    monkeypatch.setattr(item_links_write, "_caught_up", _caught_up)
    world.upserts.clear()
    world.requests.clear()
    return seen


def test_a_turn_records_its_tally() -> None:
    tally = LinkTally()
    tally.add(WriteCounts(written=3, retracted=1, invalid=2, capped=1, refused={"self_link": 1}))
    tally.add(WriteCounts(written=2, refused={"self_link": 1, "relation_unknown": 1}))
    detail: dict[str, Any] = {}
    source_sync._record_turn(
        detail, source_sync.TurnResult(links=tally), "2026-01-02T00:00:00+00:00"
    )
    shown = sync_of(json.dumps(detail))
    assert {k: v for k, v in shown.items() if k.startswith("links_")} == {
        "links_written": 5,
        "links_retracted": 1,
        "links_invalid": 2,
        "links_capped": 1,
        "links_refused": {"self_link": 2, "relation_unknown": 1},
    }


def _refs(i: DeriveInput) -> Contribution:
    """104 links the registry takes, two of a relation it does not hold, one from the
    item to itself and one whose validity ends before it starts."""

    def to(address: str, relation: str = "references", **kw: Any) -> LinkAssertion:
        return LinkAssertion(
            relation, i.owner_address, address, Basis.DECLARED, Authority.LEAD, "field:refs", **kw
        )

    return Contribution(
        links=(
            *(to(f"kb://docs/t{n}.md") for n in range(104)),
            to("kb://docs/u.md", "frobs"),
            to("kb://docs/v.md", "frobs"),
            to(i.owner_address),
            to("kb://docs/w.md", valid_from=datetime(2026, 2, 1), valid_to=datetime(2026, 1, 1)),
        )
    )


def test_turn_counters_reach_the_sync_state(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A turn's document writes count their links through the write path (the tally the
    turn binds, its writes' tasks, the derive) into the source's sync state: 3 refused
    (2 relation_unknown, 1 self_link), 1 invalid, 4 capped; a mirrored source shows none."""
    links = Store().install(monkeypatch)

    async def opened() -> bool:
        return True

    async def registry(org: str, namespace: str) -> Any:
        return relation_world()

    monkeypatch.setattr(item_links_write, "links_open", opened)
    monkeypatch.setattr(item_links_write, "may_hold_rows", opened)
    monkeypatch.setattr(item_links_write, "load_relations", registry)
    monkeypatch.setattr(
        item_links_write, "_CONTRIBUTORS", (Contributor("links", ("field:",), _refs),)
    )
    monkeypatch.setattr(settings, "knowledge_links_per_item_max", 100)
    stored = writes.handle_knowledge_upsert

    async def upsert_then_derive(inp: Any, *a: Any, **kw: Any) -> Any:
        """The stub's write, then the derive the write path's effects run."""
        out = await stored(inp, *a, **kw)
        row = DocumentRow(
            org=inp.org,
            namespace=inp.namespace,
            source_uri=inp.source_uri,
            doc_id="d",
            content=inp.content,
            tags=list(inp.tags),
            version=1,
            revision=1,
            ingested_at=datetime(2026, 1, 1),
            actor=pipeline_actor_var.get(),
        )
        await item_links_write.on_wave(
            [WriteContext(row.org, row.namespace, row.source_uri, "test", row.actor, None, row)]
        )
        return out

    monkeypatch.setattr(writes, "handle_knowledge_upsert", upsert_then_derive)
    world.files = [_file("doc1", DOCS, REV1)]
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert {k: v for k, v in detail.items() if k.startswith("links_")} == {
        "links_written": 100,
        "links_retracted": 0,
        "links_invalid": 1,
        "links_capped": 4,
        "links_refused": {"relation_unknown": 2, "self_link": 1},
    }
    assert len(links.live(URI, NS)) == 100
    mirrored = dataclasses.replace(_source(), access=MIRRORED_ACCESS)
    assert not any(k.startswith("links_") for k in sync_shown(mirrored, json.dumps(detail)))


def test_a_turn_with_the_gate_closed_records_zero_counts(world: _World) -> None:
    world.files = [_file("doc1", DOCS, REV1)]
    asyncio.run(source_sync.run_sync())
    assert _detail(world)["links_written"] == 0
    assert _detail(world)["links_refused"] == {}


@pytest.mark.parametrize("record", [None, "pending", "retracted", "stale"])
def test_an_unchanged_copy_whose_links_are_behind_is_derived_without_a_fetch(
    world: _World, stored: dict[str, Any], record: str | None
) -> None:
    if record is not None:
        found = _record("current", revision=0) if record == "stale" else _record(record)
        stored["records"][URI] = found
    asyncio.run(source_sync.run_sync(full=True))
    assert world.upserts == []
    assert not any(r.url.path.endswith("/export") for r in world.requests)
    assert stored["caught_up"] == [[URI]]


def test_an_unchanged_copy_with_current_links_is_not_derived_again(
    world: _World, stored: dict[str, Any]
) -> None:
    stored["records"][URI] = _record("current")
    for full in (True, False):
        asyncio.run(source_sync.run_sync(full=full))
    assert world.upserts == [] and stored["caught_up"] == []
    assert stored["record_reads"] >= 1


def test_the_catch_up_waits_once_the_pass_is_spent(
    world: _World, stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    real = item_links_write.catch_up

    async def _spent(src: Any, uris: Sequence[str], exhausted: Callable[[], bool]) -> int:
        return await real(src, uris, lambda: True)

    monkeypatch.setattr(item_links_write, "catch_up", _spent)
    asyncio.run(source_sync.run_sync(full=True))
    assert stored["caught_up"] == []
    assert _detail(world)["status"] == "ok"


def test_the_catch_up_runs_after_the_revalidation_pass(
    world: _World, stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Derived records take only what the pass bound leaves: the revalidation pass, which
    finds upstream deletions, moves and child edits, runs first."""
    ran: list[str] = []
    real = item_links_write.catch_up

    async def phase(*_: Any, **__: Any) -> None:
        ran.append("revalidation")

    async def catch_up(src: Any, uris: Sequence[str], exhausted: Callable[[], bool]) -> int:
        ran.append("catch_up")
        return await real(src, uris, exhausted)

    monkeypatch.setattr(revalidation, "run_phase", phase)
    monkeypatch.setattr(item_links_write, "catch_up", catch_up)
    asyncio.run(source_sync.run_sync(full=True))
    assert ran == ["revalidation", "catch_up"]
    assert stored["caught_up"] == [[URI]]


def test_a_failed_records_read_marks_nothing_and_the_turn_goes_on(
    world: _World, stored: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _down(*a: Any, **kw: Any) -> dict[str, Any]:
        raise ConnectionError("the store is unreachable")

    monkeypatch.setattr(links_store, "derivation_records", _down)
    asyncio.run(source_sync.run_sync(full=True))
    assert stored["caught_up"] == [] and world.upserts == []
    assert _detail(world)["status"] == "ok"
