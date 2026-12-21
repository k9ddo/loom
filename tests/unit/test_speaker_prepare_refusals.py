"""A speaker erasure's confirmation refuses in a fixed order and erases nothing when it
does: a namespace at its keep-out cap, a hash that is not the record's, a mirror the
preview did not list, a passage of the person changed or moved since the preview, and a
fleet in which a replica cannot yet strip code rows or rewrite mirror copies. A passage
the source removed refuses nothing, whether a copy still holds it or none does, and an
entry holds the person's upstream ids only once every replica reads them.

A defect these fail on: a refusal answered after a write, a closed fleet gate that lets a
request through or writes an upstream id hash, a moved passage erased without a new
preview, a removed one refused, and a gate number that no longer names its migration.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence

import pytest

from server.auth import machines
from server.core.errors import (
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.paths import MIGRATIONS_DIR
from server.erasure.api.erasure import ErasureRequestInput
from server.erasure.app import speaker_entries, speaker_saga
from server.erasure.domain import speaker_match as sm
from server.erasure.domain.keep_out import KEEP_OUT_UIDS_MIGRATION
from server.erasure.domain.person_hash import person_hash
from server.erasure.domain.scopes import PERSON_SOURCES_MIGRATION
from server.erasure.store import speaker_items
from server.knowledge.app.speaker_documents import LoadedDoc
from tests.unit import speaker_world as sw
from tests.unit.speaker_world import DEMO, NS, ORG, PREVIEW_ID, SHIP, World

PLANNING = "zoom://acme/meetings/planning"
MIRROR = "acl-0123456789abcdef0123abcd"
OTHER_MIRROR = "acl-fedcba9876543210fedcabcd"
LOGIN = "github:octo-ana"
EDITED = "We ship the export next Tuesday once legal signs off"


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    w = World().install(monkeypatch)

    async def active_count(org: str, ns: str) -> int:
        return w.active_counts.get(ns, 0)

    monkeypatch.setattr(speaker_entries, "active_count", active_count)
    w.live_mirrors = {NS: MIRROR}
    return w


def _sha(world: World) -> str:
    """The preview's hash of the record `world` holds, every name selected."""
    selection: dict[str, list[str]] = {}
    turns: dict[str, list[str]] = {}
    for (pid, kind, _n, uri), value in world.item_store.items():
        if (pid, kind) != (PREVIEW_ID, speaker_items.PREVIEW_DOC):
            continue
        doc = json.loads(value)
        selection[uri] = list(doc["matched"])
        turns[uri] = [t["hash"] for t in doc["turns"]]
    return sm.preview_sha256({NS: sm.preview_namespace_sha256(selection, turns)})


def _body(
    world: World,
    *,
    sha: str | None = None,
    upstream_ids: Sequence[str] = (),
    mirrors: Mapping[str, str] | None = None,
) -> ErasureRequestInput:
    req = sw.request(preview_id=PREVIEW_ID, upstream_ids=upstream_ids, mirrors=mirrors)
    return ErasureRequestInput(
        org=ORG,
        scope_type="speaker",
        scope_value=json.dumps(req),
        requester="ops@acme.com",
        preview_sha256=sha or _sha(world),
    )


async def _answer(body: ErasureRequestInput) -> str:
    """The refusal's reason, or `accepted`."""
    try:
        await speaker_saga.prepare(body, decisions_reach="scope")
    except (PreconditionFailedError, ValidationError, OverloadedError) as e:
        return str(e.extra.get("reason"))
    return "accepted"


def _previewed(world: World) -> LoadedDoc:
    d = sw.timed(PLANNING, [("Ana Ruiz", SHIP, 1_000), ("Ben Ode", DEMO, 9_000)])
    world.add(d)
    world.preview(d)
    return d


async def test_the_refusals_answer_in_order_and_each_erases_nothing(world: World) -> None:
    _previewed(world)
    # Every refusal at once: the namespace at its cap, a hash of another record, a mirror
    # the preview did not list, the person's passage edited, and a replica behind.
    world.active_counts[NS] = speaker_saga.settings.erasure_keep_out_max_entries
    world.add(sw.timed(PLANNING, [("Ana Ruiz", EDITED, 1_000), ("Ben Ode", DEMO, 9_000)]))
    world.fleet_runs = PERSON_SOURCES_MIGRATION - 1
    sha: str | None = "0" * 64
    mirrors = {MIRROR: "include", OTHER_MIRROR: "include"}
    answers = []
    for fix in ("cap", "hash", "mirror", "passage", "fleet", ""):
        answers.append(await _answer(_body(world, sha=sha, upstream_ids=[LOGIN], mirrors=mirrors)))
        assert world.calls == [] and world.entries == {}
        if fix == "cap":
            world.active_counts[NS] = 0
        elif fix == "hash":
            sha = None
        elif fix == "mirror":
            mirrors = {MIRROR: "include"}
        elif fix == "passage":
            world.add(sw.timed(PLANNING, [("Ana Ruiz", SHIP, 1_000), ("Ben Ode", DEMO, 9_000)]))
        elif fix == "fleet":
            world.fleet_runs = PERSON_SOURCES_MIGRATION
    assert answers == [
        "suppressions_full",
        "preview_mismatch",
        "preview_mismatch",
        "preview_stale",
        "rollout_incomplete",
        "accepted",
    ]


async def test_the_fleet_gate_closed_answers_503_only_for_upstream_ids_and_included_mirrors(
    world: World,
) -> None:
    _previewed(world)
    # A fleet at the release before: it reads the entries' upstream ids, and neither strips
    # code rows nor rewrites a mirror's copies.
    world.fleet_runs = PERSON_SOURCES_MIGRATION - 1
    for body in (_body(world, upstream_ids=[LOGIN]), _body(world, mirrors={MIRROR: "include"})):
        with pytest.raises(OverloadedError) as e:
            await speaker_saga.prepare(body, decisions_reach="scope")
        assert e.value.status_code == 503
        assert e.value.message == machines.ROLLOUT_INCOMPLETE
        assert e.value.extra.get("reason") == "rollout_incomplete"
        assert e.value.extra.get("retry_after_s") == 30
    assert world.calls == [] and world.entries == {}
    # A request by email alone, or one that leaves the mirror, needs no such build.
    assert await _answer(_body(world)) == "accepted"
    assert await _answer(_body(world, mirrors={MIRROR: "leave"})) == "accepted"


async def test_an_entry_holds_upstream_ids_only_once_every_replica_reads_them(
    world: World,
) -> None:
    run = sw.run_of(sw.stored(sw.request(upstream_ids=[LOGIN])))
    world.fleet_runs = KEEP_OUT_UIDS_MIGRATION - 1
    with pytest.raises(RuntimeError, match=machines.ROLLOUT_INCOMPLETE):
        await speaker_saga.step_suppress(run)
    assert world.calls == [] and world.entries == {} and world.item_store == {}
    world.fleet_runs = KEEP_OUT_UIDS_MIGRATION
    assert await speaker_saga.step_suppress(run) == 1
    [entry] = world.entries.values()
    assert entry["uids"] == {person_hash(ORG, "uid", LOGIN)}
    # By email alone, an entry needs no replica to read upstream ids.
    world.entries.clear()
    world.fleet_runs = KEEP_OUT_UIDS_MIGRATION - 1
    plain = sw.run_of(sw.stored(sw.request()))
    assert await speaker_saga.step_suppress(plain) == 1


def test_the_gates_name_their_migrations_in_order() -> None:
    """A renumbered gate file fails here, not silently in the confirmation's gate, and the
    confirmation's gate implies the one an entry's upstream ids wait for."""
    gate = MIGRATIONS_DIR / f"{PERSON_SOURCES_MIGRATION:03d}_person_erasure_sources_gate.sql"
    assert "PERSON_SOURCES_MIGRATION" in gate.read_text()
    assert PERSON_SOURCES_MIGRATION > KEEP_OUT_UIDS_MIGRATION


async def test_a_passage_moved_into_another_authors_turn_is_stale(world: World) -> None:
    _previewed(world)
    world.add(sw.timed(PLANNING, [("Ben Ode", f"{DEMO} and as Ana said {SHIP}", 9_000)]))
    with pytest.raises(PreconditionFailedError) as e:
        await speaker_saga.prepare(_body(world), decisions_reach="scope")
    assert e.value.extra.get("reason") == "preview_stale"
    assert e.value.extra.get("documents") == [{"namespace": NS, "source_uri": PLANNING}]


@pytest.mark.parametrize("held", [False, True], ids=["no-copy", "a-copy-holds-it"])
async def test_a_passage_the_source_removed_refuses_nothing(world: World, held: bool) -> None:
    d = _previewed(world)
    world.add(sw.timed(PLANNING, [("Ben Ode", DEMO, 9_000)], revision=3))
    if held:
        world.copies[(NS, PLANNING)] = [d.text]
    assert await _answer(_body(world)) == "accepted"


async def test_another_authors_reply_or_edit_refuses_nothing(world: World) -> None:
    _previewed(world)
    world.add(
        sw.timed(
            PLANNING,
            [
                ("Ana Ruiz", SHIP, 1_000),
                ("Ben Ode", "Then the demo moves to Tuesday for everyone", 9_000),
                ("Ben Ode", "and the notes go out after it", 12_000),
            ],
            revision=3,
        )
    )
    assert await _answer(_body(world)) == "accepted"
