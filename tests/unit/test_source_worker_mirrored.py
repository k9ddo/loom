"""A source assigned to a worker subject with mirrored access: it is offered once every
live process stores access lists, its turn names its access and bound, each upload
carries its list and is stored in the namespace's mirror, and `stored` lists the mirror
copies with the time each list was read. The registry, the lease table, the mirrors and
the documents are in memory."""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.knowledge.app import mirrors
from server.knowledge.app import source_worker_turns as turns
from server.knowledge.domain import access_list
from server.knowledge.domain.assigned_source import assigned_uri
from server.knowledge.domain.sources import (
    ACCESS_LISTS_MIGRATION,
    MIRRORED_ACCESS,
    mirror_uri_suffix,
)
from server.settings import settings
from tests.unit import test_source_worker_ops as ops
from tests.unit.source_claims_fake import claims as claims  # the fixture
from tests.unit.test_source_worker_ops import library as library  # the fixture
from tests.unit.test_source_worker_ops import world as world  # the fixture

MIRROR = "acl-0123456789abcdef01234567"


class _Mirrors:
    """The namespace's mirror, made by the first upload that carries a list, and the
    spend each mirrored write filed under it."""

    def __init__(self) -> None:
        self.live = ""
        self.made = 0
        self.billed: list[tuple[str, str, str, str]] = []


@pytest.fixture
def mirror(monkeypatch: pytest.MonkeyPatch, world: ops._World) -> _Mirrors:
    fake = _Mirrors()

    async def live_mirror(org: str, namespace: str) -> str:
        return fake.live

    async def ensure_mirror(org: str, namespace: str, *, still_current: Any) -> str:
        if not fake.live:
            await still_current()
            fake.live, fake.made = MIRROR, fake.made + 1
        return fake.live

    @contextlib.asynccontextmanager
    async def mirror_costs(
        org: str, home: str, worker: str, *, source_id: str
    ) -> AsyncIterator[None]:
        fake.billed.append((org, home, worker, source_id))
        yield

    monkeypatch.setattr(mirrors, "live_mirror", live_mirror)
    monkeypatch.setattr(mirrors, "ensure_mirror", ensure_mirror)
    monkeypatch.setattr(turns.private_sync, "mirror_costs", mirror_costs)
    world.fleet.add(ACCESS_LISTS_MIGRATION)
    return fake


def _list(age: timedelta = timedelta(minutes=1), **fields: Any) -> dict[str, Any]:
    checked = (ops.START - age).isoformat()
    return {"emails": ["ann@example.com"], "checked_at": checked, **fields}


def _mirrored(world: ops._World, bound: int = 7200) -> Any:
    return world.assign(access=MIRRORED_ACCESS, permission_lag_bound_s=bound)


def test_a_mirrored_source_waits_for_every_process_to_store_lists(world: ops._World) -> None:
    """Fails when a mirrored source is offered, or counted as waiting for a person,
    while a process that drops lists may run, or when the claim names `access_lists`
    before every process stores them."""
    world.assign("guide")
    _mirrored(world)
    answer = ops._claim()
    assert answer.status == "claimed" and answer.source.name == "guide"
    assert answer.source.access == "namespace" and answer.source.permission_lag_bound_s == 0
    assert "access_lists" not in answer.server_features
    assert ops._claim().status == "none"  # `guide` is held; `notes` is not offered
    assert ops._claim().attention == []


def test_the_claim_names_the_access_its_bound_and_a_full_listing(
    world: ops._World, mirror: _Mirrors
) -> None:
    """Fails when a mirrored turn does not say who reads its copies, how long a list is
    trusted, or asks for less than every document: each list must be read again."""
    _mirrored(world)
    answer = ops._claim()
    assert answer.status == "claimed"
    assert answer.source.access == MIRRORED_ACCESS
    assert answer.source.permission_lag_bound_s == 7200
    assert answer.source.full is True
    assert answer.server_features == [
        "budget_reservations",
        "contract_v2",
        "put_dates",
        "access_lists",
    ]


def test_an_upload_without_a_usable_list_stores_nothing(
    world: ops._World,
    library: ops._Library,
    mirror: _Mirrors,
    claims: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a mirrored source stores a copy without a list, with too many entries
    or with a list read ahead of the server's clock, or makes a mirror for one."""
    _mirrored(world)
    claim = ops._claim().claim
    writes = library.writes
    absent = ops._put(claim)
    assert (absent.status, absent.reason) == ("access_missing", "absent")
    monkeypatch.setattr(settings, "knowledge_source_acl_max_entries", 1)
    many = ops._put(claim, ops._upload(access=_list(groups=["eng@example.com"])))
    assert (many.status, many.reason) == ("access_missing", "too_many_entries")
    ahead = ops._put(claim, ops._upload(access=_list(age=-timedelta(minutes=10))))
    assert (ahead.status, ahead.reason) == ("access_missing", "checked_at")
    assert library.writes == writes and mirror.made == 0


def test_a_whole_upload_with_a_list_past_the_bound_is_counted_and_a_refused_one_is_not(
    world: ops._World,
    library: ops._Library,
    mirror: _Mirrors,
    claims: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an upload sent with a list already past the source's bound is stored
    without being counted `acl_stale`, or when one its payload check refuses is counted."""
    counted: list[tuple[str, int]] = []
    monkeypatch.setattr(
        turns.metrics, "record_access_withheld", lambda reason, n: counted.append((reason, n))
    )
    _mirrored(world, bound=7200)
    claim = ops._claim().claim
    stale = ops._upload(access=_list(age=timedelta(hours=3)))
    ops._refused(lambda: ops._put(claim, {**stale, "text_sha256": "0" * 64}), "VALIDATION_FAILED")
    assert counted == []
    assert ops._put(claim, stale).status == "stored"
    assert counted == [("acl_stale", 1)]


def test_a_list_sent_to_a_namespace_source_is_refused(
    world: ops._World, library: ops._Library, claims: Any
) -> None:
    """Fails when a list beside an upload to a source every reader of its namespace
    reads is stored, ignored, or refused without naming the field."""
    world.assign()
    claim = ops._claim().claim
    refused = ops._refused(
        lambda: ops._put(claim, ops._upload(access=_list())), "VALIDATION_FAILED"
    )
    detail = refused.to_detail()
    assert (detail["field"], detail["reason"]) == ("access", "namespace_source")
    assert "ann@example.com" not in json.dumps(detail)
    assert library.docs == {}


def test_an_upload_is_stored_in_the_mirror_with_its_list(
    world: ops._World, library: ops._Library, mirror: _Mirrors, claims: Any
) -> None:
    """Fails when a mirrored copy lands in the namespace, at an address without the
    source's mark, without its list, or outside the mirror's own spend."""
    src = _mirrored(world)
    claim = ops._claim().claim
    put = ops._put(claim, ops._upload(access=_list()))
    uri = assigned_uri(src.source_id, "page-1") + mirror_uri_suffix(src.source_id)
    assert (put.status, put.source_uri) == ("stored", uri)
    row = library.docs[uri]
    assert row["namespace"] == MIRROR and mirror.made == 1
    stored = access_list.from_json(row["access_json"])
    assert stored.emails == ("ann@example.com",)
    assert stored.checked_at == (ops.START - timedelta(minutes=1)).isoformat()
    assert f"source-id:{src.source_id}" in row["tags"]
    assert (ops.ORG, MIRROR, "source_worker", src.source_id) in mirror.billed
    assert assigned_uri(src.source_id, "page-1") not in library.docs


def test_an_unchanged_upload_rewrites_only_a_changed_or_aging_list(
    world: ops._World, library: ops._Library, mirror: _Mirrors, claims: Any
) -> None:
    """Fails when the same list at the same revision writes again, or a list that names
    other readers, or one past half the bound, is left on the copy: a reader would be
    judged by a list the upstream no longer holds."""
    # A bound shorter than the turn lease, so half of it passes inside one turn.
    src = _mirrored(world, bound=ops.BOUND)
    claim = ops._claim().claim
    uri = assigned_uri(src.source_id, "page-1") + mirror_uri_suffix(src.source_id)
    assert ops._put(claim, ops._upload(access=_list())).status == "stored"
    writes = library.writes
    assert ops._put(claim, ops._upload(access=_list())).status == "unchanged"
    assert library.writes == writes
    narrowed = ops._put(claim, ops._upload(access=_list(emails=["bob@example.com"])))
    assert narrowed.status == "unchanged" and library.writes == writes + 1
    assert access_list.from_json(library.docs[uri]["access_json"]).emails == ("bob@example.com",)
    # The same list read again past half the bound: the copy takes the new time.
    world.tick(ops.BOUND // 2 + 60)
    again = _list(age=timedelta(seconds=0), emails=["bob@example.com"])
    again["checked_at"] = world.now.isoformat()
    assert ops._put(claim, ops._upload(access=again)).status == "unchanged"
    assert library.writes == writes + 2
    assert access_list.from_json(library.docs[uri]["access_json"]).checked_at == (
        world.now.isoformat()
    )


def test_a_lists_class_is_stored_once_every_process_reads_it(
    world: ops._World, library: ops._Library, mirror: _Mirrors, claims: Any
) -> None:
    """Fails when a class reaches a stored list before every live process reads one, so an
    older build reads the copy's list as unread, or is not stored after: the next upload
    of the same document rewrites the list alone. The claim names `discoverability` only
    then."""
    from server.core import ttl_cache

    src = _mirrored(world)
    first = ops._claim()
    claim = first.claim
    assert "discoverability" not in first.server_features
    uri = assigned_uri(src.source_id, "page-1") + mirror_uri_suffix(src.source_id)
    classed = _list(discoverability="link")
    assert ops._put(claim, ops._upload(access=classed)).status == "stored"
    assert access_list.from_json(library.docs[uri]["access_json"]).discoverability == ""
    writes = library.writes
    world.fleet.add(access_list.DISCOVERABILITY_MIGRATION)
    ttl_cache.clear_all()  # the fleet answer a process keeps
    # The claim tells a worker the class is read: an older build refuses the key.
    assert ops._claim().server_features == [
        "budget_reservations",
        "contract_v2",
        "put_dates",
        "access_lists",
        "discoverability",
    ]
    assert ops._put(claim, ops._upload(access=classed)).status == "unchanged"
    assert library.writes == writes + 1
    stored = access_list.from_json(library.docs[uri]["access_json"])
    assert (stored.discoverability, stored.emails) == ("link", ("ann@example.com",))


def test_stored_lists_the_mirror_copies_with_each_lists_time(
    world: ops._World, library: ops._Library, mirror: _Mirrors, claims: Any
) -> None:
    """Fails when `stored` of a mirrored source reads the namespace, names a cursor with
    the mirror's mark, or leaves out when each copy's list was read."""
    src = _mirrored(world)
    claim = ops._claim().claim
    assert ops._stored(claim).items == []  # before the first upload: no mirror, no copy
    for page in ("page-1", "page-2"):
        assert ops._put(claim, ops._upload(page, access=_list())).status == "stored"
    first = ops._stored(claim, limit=1)
    assert [item.document_id for item in first.items] == [
        min(("page-1", "page-2"), key=lambda d: assigned_uri(src.source_id, d))
    ]
    assert first.items[0].access_checked_at == (ops.START - timedelta(minutes=1)).isoformat()
    assert len(first.next) == 64
    rest = ops._stored(claim, after=first.next)
    assert len(rest.items) == 1 and rest.next == ""
    named = ops._stored(claim, document_ids=["page-2"])
    assert [item.document_id for item in named.items] == ["page-2"]


def test_a_mirrored_sources_copies_are_withheld_by_its_list_bound_and_never_counted(
    world: ops._World,
) -> None:
    """Fails when a mirrored source's list entry counts its copies, or says they are
    withheld at another time than the last verified turn plus the source's bound, which
    no list outlives."""
    from server.knowledge.app import sources

    src = _mirrored(world, bound=7200)
    detail = {"verified_at": ops.START.isoformat()}
    late = ops.START + timedelta(hours=3)
    shown = sources._assigned_sync(src, detail, late)
    withheld_at = (ops.START + timedelta(seconds=7200)).replace(microsecond=0)
    assert shown.copies_withheld_at == withheld_at.isoformat()
    assert shown.copies_withheld is None
    assert shown.copies_delete_at > shown.copies_withheld_at


def test_a_mirrored_sync_block_shows_no_count_of_its_copies(world: ops._World) -> None:
    """Fails when every reader of the namespace is shown how many documents a mirrored
    source listed, uploaded, retired, refused or holds: each copy is for the readers its
    list admits, as a native mirrored source's counts are shown to none."""
    from server.knowledge.app import sources

    src = _mirrored(world)
    counts = {"listed": 7, "uploaded": 5, "too_large": 1}
    detail = {
        "verified_at": ops.START.isoformat(),
        "counts": counts,
        "retired": 2,
        "absent_held": 3,
        "copies": 9,
        "reader_stats": {"pages": 4},
    }
    shown = sources._assigned_sync(src, detail, ops.START)
    assert (shown.documents_seen, shown.changed, shown.removed) == (0, 0, 0)
    assert (shown.unconverted, shown.unconverted_reasons) == (0, {})
    assert (shown.absent_held, shown.copies, shown.reader_stats) == (0, 0, {})
    plain = sources._assigned_sync(world.assign("guide"), detail, ops.START)
    assert (plain.documents_seen, plain.changed, plain.removed) == (7, 5, 2)


def test_a_bound_left_out_outlives_the_turn_that_reads_each_list_again(
    world: ops._World, mirror: _Mirrors, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a mirrored source assigned without a bound trusts a list for less than
    twice the sync interval: each list would expire before the next turn reads it, and
    its copy would be withheld between turns. The ceiling still bounds it."""
    from server.knowledge.domain.assigned_source import assigned_bound_s, default_bound_s

    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 3600)
    monkeypatch.setattr(settings, "knowledge_source_acl_stale_seconds", 3600)
    src = world.assign(access=MIRRORED_ACCESS)
    assert default_bound_s() == 7200
    assert ops._claim().source.permission_lag_bound_s == 7200
    config = turns.decode_assigned_source(src)[0]
    monkeypatch.setattr(settings, "knowledge_source_permission_lag_max_seconds", 5400)
    assert default_bound_s() == assigned_bound_s(config) == 5400


def test_the_fleet_is_read_once_for_the_claims_and_capabilities_of_a_period(
    world: ops._World, mirror: _Mirrors, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when every claim, or every ops.capabilities call, reads the live fleet
    again: each asks whether every process stores access lists, which a process reads
    once per cache period."""
    import asyncio

    from server.auth import machines
    from server.insights.api.models_ops import OpsCapabilitiesInput
    from server.insights.app.ops import handle_ops_capabilities

    reads: list[int] = []

    async def fleet_state(_ch: Any, migration: int) -> bool:
        reads.append(migration)
        return True

    monkeypatch.setattr(machines, "fleet_state", fleet_state)
    _mirrored(world)
    assert ops._claim().status == "claimed"
    assert ops._claim().status == "none"
    caps = asyncio.run(handle_ops_capabilities(OpsCapabilitiesInput()))
    assert caps.access_lists == "enforced"
    assert reads.count(ACCESS_LISTS_MIGRATION) == 1


def test_the_namespaces_keep_out_holds_a_mirrored_upload(
    world: ops._World,
    library: ops._Library,
    mirror: _Mirrors,
    claims: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the keep-out of a mirrored source's upload is read from the mirror,
    where no erasure writes an entry, or under the copy's mirror address: an erasure
    that removed the document from the namespace whole would see its words stored again
    beside a list."""
    from server.erasure.app import speaker_entries
    from server.knowledge.app.removal_audit import address_sha256
    from tests.unit import test_keep_out_content as kept

    src = _mirrored(world)
    address = assigned_uri(src.source_id, "page-1")
    entry = kept._worker_entry(src, "page-1")
    reads: list[tuple[str, str]] = []

    async def erased_whole_at(org: str, ns: str, at: str) -> tuple[Any, ...]:
        reads.append((ns, at))
        return (entry,) if at in entry.added else ()

    monkeypatch.setattr(speaker_entries, "erased_whole_at", erased_whole_at)
    claim = ops._claim().claim
    named = ops._upload(revision="r2", text="Questions go to ana@acme.com", access=_list())
    put = ops._put(claim, named)
    assert put.status == "unchanged"
    assert put.source_uri == address + mirror_uri_suffix(src.source_id)
    assert reads == [(ops.HOME, address_sha256(address))]
    assert library.docs == {}


def test_a_mirrored_assignments_retirement_outlives_a_sync_turn(
    world: ops._World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the entry of a mirrored assignment's removal is cleared as soon as its
    mirror holds no copy: an upload in flight at the removal, a request of its own that
    the turn's lease does not hold, can land after the retirement, and nothing would
    retire it. A native mirrored source's entry, whose writes the sync turn holds,
    clears at once."""
    import asyncio
    import dataclasses

    from server.knowledge.app import source_retirements as retirements
    from server.knowledge.store import source_retirements as queue

    src = dataclasses.replace(_mirrored(world), active=False, pending_delete=True)
    item = queue.Retirement(
        ops.ORG,
        ops.HOME,
        src.name,
        src.source_id,
        src.kind,
        MIRROR,
        queued_at=ops.START.isoformat(),
    )
    now = [ops.START + timedelta(seconds=1)]

    async def nothing(*_: Any, **__: Any) -> int:
        return 0

    monkeypatch.setattr(retirements, "store", SimpleNamespace(count_documents=nothing))
    monkeypatch.setattr(retirements.documents, "publications_owed", nothing)
    monkeypatch.setattr(retirements, "utc_now", lambda: now[0])
    assert not asyncio.run(retirements._settled(item, src))
    assert asyncio.run(retirements._settled(item, None))
    turn = settings.knowledge_source_sync_max_pass_seconds + retirements.CLEAR_MARGIN_SECONDS
    now[0] = ops.START + timedelta(seconds=turn + 1)
    assert asyncio.run(retirements._settled(item, src))
