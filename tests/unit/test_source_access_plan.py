"""Every mirror leg shares source freshness, strict permissions and failure policy."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest

from server.auth.jwt import AuthInfo
from server.auth.reader_identity import ReaderIdentity
from server.core import per_item_scope, request_work
from server.knowledge.app import coverage_tally
from server.knowledge.app import source_access as app
from server.knowledge.domain.access_list import AccessList, to_json
from server.knowledge.domain.serving import Serving
from server.knowledge.domain.source_bindings import WORKER_HISTORY
from server.knowledge.store.source_access import active_sources
from server.observability import degradations
from server.operations.base import Role

SID = "11111111-1111-4111-8111-111111111111"
MIRROR = "acl-" + "1" * 24
URI = "gdrive:file#" + SID
NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def world(monkeypatch):
    token = request_work._current.set(None)
    bag = request_work.begin()
    auth = AuthInfo(
        subject="lee",
        org="acme",
        namespaces=("docs",),
        roles=(Role.VIEWER,),
        session_id="sid",
        is_service_account=False,
    )
    doc = {
        "org": "acme",
        "namespace": MIRROR,
        "source_uri": URI,
        "tags": ["source-id:" + SID],
        "version": 10,
        "revision": 0,
        "title": "checked title",
        "superseded_at": None,
        "access_json": to_json(AccessList(emails=("lee@example.com",))),
    }
    mocks = {
        "sources": AsyncMock(return_value=[{"namespace": "docs", "source_id": SID}]),
        "mirrors": AsyncMock(return_value={MIRROR: "docs"}),
        "listings": AsyncMock(
            return_value=[{"namespace": MIRROR, "source_id": SID, "started_at": NOW}]
        ),
        "metadata": AsyncMock(side_effect=lambda *_a, **_k: [dict(doc)]),
        "groups": AsyncMock(return_value=[]),
        "heads": AsyncMock(return_value={}),
        "reader": AsyncMock(
            return_value=ReaderIdentity("lee", frozenset({"lee@example.com"}), frozenset())
        ),
        "owner": AsyncMock(return_value="lee"),
        "gate": AsyncMock(),
        "bag": bag,
        "doc": doc,
    }
    monkeypatch.setattr(app, "current_auth", lambda: auth)
    monkeypatch.setattr(app.settings, "auth_required", True)
    monkeypatch.setattr(app.settings, "knowledge_source_acl_stale_seconds", 3600)
    monkeypatch.setattr(app, "now", lambda: NOW)
    monkeypatch.setattr(app, "check_authorized", mocks["gate"])
    monkeypatch.setattr(app, "resolve_reader", mocks["reader"])
    monkeypatch.setattr(app, "canonical_subject", mocks["owner"])
    monkeypatch.setattr(app.pg, "enabled", lambda: False)
    monkeypatch.setattr(app.store, "active_sources", mocks["sources"])
    monkeypatch.setattr(app.mirrors_repo, "mirrors_of", mocks["mirrors"])
    monkeypatch.setattr(app.store, "listings", mocks["listings"])
    monkeypatch.setattr(app.store, "metadata", mocks["metadata"])
    monkeypatch.setattr(app.store, "group_members", mocks["groups"])
    monkeypatch.setattr(app.store, "heads", mocks["heads"])
    yield mocks
    request_work._current.reset(token)


def candidate(**changes):
    return {"namespace": MIRROR, "source_uri": URI, "doc_version": 10, "revision": 0, **changes}


def _registry(marked: dict[str, bool]) -> AsyncMock:
    """A registry whose one shared source carries a worker marker once `marked["now"]`."""

    async def answer(statement, *, params):
        assert params == {"org": "acme", "names": ["docs"]}
        if marked["now"] and f"NOT {WORKER_HISTORY}" in statement:
            return []
        return [
            {"namespace": "docs", "name": "source", "credential_mode": "shared", "source_id": SID}
        ]

    ch = AsyncMock()
    ch.query_all.side_effect = answer
    return ch


async def test_a_source_marked_before_discovery_is_never_admitted(world, monkeypatch):
    ch = _registry({"now": True})
    monkeypatch.setattr(
        app.store, "active_sources", lambda org, ns, **kw: active_sources(org, ns, ch=ch, **kw)
    )
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True) == []
    assert not plan.marked


async def test_a_source_marked_after_discovery_is_refused_at_the_next_check(world, monkeypatch):
    marked = {"now": False}
    ch = _registry(marked)
    monkeypatch.setattr(
        app.store, "active_sources", lambda org, ns, **kw: active_sources(org, ns, ch=ch, **kw)
    )
    plan = await app.prepare("acme", ["docs"])
    assert len(await plan.check([candidate()], chunks=True)) == 1
    marked["now"] = True
    assert await plan.check([candidate()], chunks=True) == []
    assert plan.marked


async def test_owner_resolution_is_shared_within_one_batch_and_fresh_in_the_next(world):
    world["doc"]["access_json"] = to_json(AccessList(owner="owner@example.com"))
    plan = await app.prepare("acme", ["docs"])
    rows = [candidate(chunk_idx=i) for i in range(64)]
    assert len(await plan.check(rows, chunks=True)) == 64
    assert world["owner"].await_count == 1
    world["owner"].return_value = "somebody-else"
    assert await plan.check(rows, chunks=True) == []
    assert world["owner"].await_count == 2


async def test_active_source_marks_even_without_admitted_documents(world):
    plan = await app.prepare("acme", ["docs"])
    world["doc"]["access_json"] = to_json(AccessList(emails=("other@example.com",)))
    assert await plan.check([candidate()], chunks=True) == []
    assert plan.marked and not plan.unread and world["bag"].mirror_marked
    world["gate"].assert_awaited_once()


async def test_checked_document_retains_its_scope_and_metadata(world):
    plan = await app.prepare("acme", ["docs"])
    [admitted] = await plan.check([candidate()], chunks=True)
    assert admitted.namespace == "docs" and admitted.candidate == candidate()
    assert admitted.document == world["doc"]


@pytest.mark.parametrize("stage", ["sources", "mirrors", "listings", "reader"])
async def test_unconditional_read_failure_has_one_public_marker(world, stage):
    """The marker is the request's, read before any candidate: a query that matches a
    hidden document and one that matches nothing name it alike."""
    world[stage].side_effect = RuntimeError("private row or backend cause")
    world["doc"]["access_json"] = to_json(AccessList(emails=("other@example.com",)))
    answers = []
    for candidates in ([candidate()], []):
        degradations.begin()
        plan = await app.prepare("acme", ["docs"])
        assert await plan.check(candidates, chunks=True) == []
        assert plan.marked and plan.unread and world["bag"].mirror_marked
        answers.append(degradations.current())
    assert answers == [["knowledge: mirror_unread"]] * 2


@pytest.mark.parametrize("stage", ["metadata", "heads", "groups", "owner"])
async def test_a_failed_candidate_read_names_nothing_a_query_with_no_candidate_would_not(
    world, monkeypatch, stage
):
    """A list, members, heads or owner read runs only for a candidate, and candidates
    include documents the reader may not see: its failure leaves `degraded` as a query
    that matched nothing leaves it."""
    if stage == "heads":
        monkeypatch.setattr(app.pg, "enabled", lambda: True)
    world["doc"]["access_json"] = to_json(
        AccessList(groups=("team@example.com",))
        if stage == "groups"
        else AccessList(owner="alias@example.com")
        if stage == "owner"
        else AccessList(emails=("other@example.com",))
    )
    world[stage].side_effect = RuntimeError("private candidate error")
    answers = []
    for candidates in ([candidate()], []):
        degradations.begin()
        plan = await app.prepare("acme", ["docs"])
        assert await plan.check(candidates, chunks=True) == []
        assert not plan.unread
        answers.append(degradations.current())
    assert answers == [[], []]
    assert world[stage].await_count == 1  # the hidden candidate's read did fail


async def test_no_active_mirrored_source_runs_no_leg(world):
    world["sources"].return_value = []
    plan = await app.prepare("acme", ["docs"])
    assert not plan.marked and not world["bag"].mirror_marked
    world["mirrors"].assert_not_awaited()
    world["reader"].assert_not_awaited()


@pytest.mark.parametrize(
    "change", ["auth_off", "missing_binding", "stale_listing", "future_listing", "wrong_source"]
)
async def test_missing_scope_or_freshness_admits_nothing(world, monkeypatch, change):
    if change == "auth_off":
        monkeypatch.setattr(app.settings, "auth_required", False)
    elif change == "missing_binding":
        world["mirrors"].return_value = {}
    elif change in {"stale_listing", "future_listing"}:
        world["listings"].return_value[0]["started_at"] = NOW + timedelta(
            seconds=-3601 if change == "stale_listing" else 1
        )
    else:
        world["doc"]["tags"] = ["source-id:22222222-2222-4222-8222-222222222222"]
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True) == []
    assert not plan.unread


async def test_unbound_direct_helper_serves_no_mirror(world):
    request_work._current.set(None)
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True) == []
    world["metadata"].assert_not_awaited()


@pytest.mark.parametrize("stage", ["metadata", "heads", "groups", "owner"])
async def test_candidate_failure_discards_prior_results_without_read_marker(
    world, monkeypatch, stage
):
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True)
    if stage == "heads":
        monkeypatch.setattr(app.pg, "enabled", lambda: True)
    if stage == "groups":
        world["doc"]["access_json"] = to_json(AccessList(groups=("team@example.com",)))
    if stage == "owner":
        world["doc"]["access_json"] = to_json(AccessList(owner="alias@example.com"))
    world[stage].side_effect = RuntimeError("private candidate error")
    assert await plan.check([candidate()], chunks=True) == []
    assert plan.failed and not plan.unread
    assert await plan.check([candidate()], chunks=True) == []


@pytest.mark.parametrize(
    "state", ["missing", "deleted", "wrong_revision", "missing_chunk_state", "old_chunk_version"]
)
async def test_pg_requires_current_live_head_and_recorded_chunk_pair(world, monkeypatch, state):
    monkeypatch.setattr(app.pg, "enabled", lambda: True)
    head = app.store.ReadHead(dict(world["doc"]), Serving(False, 0, 0, 10))
    if state == "deleted":
        head = head._replace(serving=Serving(True, 0, 0, 10))
    elif state == "wrong_revision":
        head = head._replace(serving=Serving(False, 1, 1, 10))
    elif state == "missing_chunk_state":
        head = head._replace(serving=Serving(False, 0, None, None))
    elif state == "old_chunk_version":
        head = head._replace(serving=Serving(False, 0, 0, 11))
    world["heads"].return_value = {} if state == "missing" else {(MIRROR, URI): head}
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True) == []
    assert not plan.unread


async def test_pg_metadata_only_acl_uses_recorded_chunks_and_current_permission(world, monkeypatch):
    monkeypatch.setattr(app.pg, "enabled", lambda: True)
    world["doc"]["access_json"] = ""  # publication has not carried a widening yet
    head = {
        **world["doc"],
        "version": 11,
        "access_json": to_json(AccessList(emails=("lee@example.com",))),
    }
    world["heads"].return_value = {
        (MIRROR, URI): app.store.ReadHead(head, Serving(False, 0, 0, 10))
    }
    plan = await app.prepare("acme", ["docs"])
    assert len(await plan.check([candidate()], chunks=True)) == 1
    head["access_json"] = to_json(AccessList(emails=("other@example.com",)))
    assert await plan.check([candidate()], chunks=True) == []


async def test_pg_document_admission_retains_serving_state_for_checked_counts(world, monkeypatch):
    monkeypatch.setattr(app.pg, "enabled", lambda: True)
    serving = Serving(False, 0, 0, 9)
    world["heads"].return_value = {(MIRROR, URI): app.store.ReadHead(dict(world["doc"]), serving)}
    plan = await app.prepare("acme", ["docs"])
    [admitted] = await plan.check([candidate()])
    assert admitted.serving == serving


async def test_group_membership_is_current_and_bound_to_owning_source(world):
    world["doc"]["access_json"] = to_json(AccessList(groups=("team@example.com",)))
    row = {
        "namespace": MIRROR,
        "source_id": SID,
        "group": "team@example.com",
        "members": ["lee@example.com"],
        "read_at": NOW,
        "deleted": False,
    }
    world["groups"].return_value = [row]
    plan = await app.prepare("acme", ["docs"])
    assert len(await plan.check([candidate()], chunks=True)) == 1
    for changed in (
        {"source_id": "other"},
        {"namespace": "acl-" + "2" * 24},
        {"read_at": NOW - timedelta(seconds=3601)},
        {"deleted": True},
    ):
        world["groups"].return_value = [{**row, **changed}]
        assert await plan.check([candidate()], chunks=True) == []


async def test_registry_read_is_sequential_before_listing_evidence(world, monkeypatch):
    from contextlib import contextmanager

    held = []

    @contextmanager
    def sequential():
        held.append(True)
        try:
            yield
        finally:
            held.pop()

    async def sources(*_args, **_kwargs):
        assert held
        return [{"namespace": "docs", "source_id": SID}]

    monkeypatch.setattr(app, "sequential_reads", sequential)
    world["sources"].side_effect = sources
    plan = await app.prepare("acme", ["docs"])
    assert not plan.unread and plan.sources == {(MIRROR, SID): "docs"}


@pytest.mark.parametrize("authority", ["clickhouse", "postgres"])
async def test_wrong_tenant_document_metadata_cannot_authorize(world, monkeypatch, authority):
    world["doc"]["org"] = "another-org"
    if authority == "postgres":
        monkeypatch.setattr(app.pg, "enabled", lambda: True)
        world["heads"].return_value = {
            (MIRROR, URI): app.store.ReadHead(dict(world["doc"]), Serving(False, 0, 0, 10))
        }
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True) == []


@pytest.mark.parametrize("chunks", [False, True])
async def test_pg_head_metadata_must_match_requested_pair_and_serving_revision(
    world, monkeypatch, chunks
):
    monkeypatch.setattr(app.pg, "enabled", lambda: True)
    for change in ({"namespace": "other"}, {"source_uri": "other"}, {"revision": 1}):
        world["heads"].return_value = {
            (MIRROR, URI): app.store.ReadHead({**world["doc"], **change}, Serving(False, 0, 0, 10))
        }
        plan = await app.prepare("acme", ["docs"])
        assert await plan.check([candidate()], chunks=chunks) == []


async def test_listing_freshness_is_checked_when_each_batch_is_admitted(world, monkeypatch):
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True)
    monkeypatch.setattr(app, "now", lambda: NOW + timedelta(seconds=3601))
    assert await plan.check([candidate()], chunks=True) == []
    assert not plan.unread


async def test_ch_content_revision_must_match_current_metadata_without_requiring_metadata_version(
    world,
):
    world["doc"]["revision"] = 1
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate(revision=0)], chunks=True) == []
    assert await plan.check([candidate(revision=2)], chunks=True) == []
    world["doc"]["version"] = 11
    assert len(await plan.check([candidate(revision=1, doc_version=10)], chunks=True)) == 1


@pytest.mark.parametrize("count", [65, 129])
@pytest.mark.parametrize("independent", ["none", "email", "owner", "domain", "anyone"])
async def test_final_pool_rechecks_group_expiry_without_removing_independent_grants(
    world, monkeypatch, count, independent
):
    from server.knowledge.app import source_search

    access = {"groups": ("team@example.com",)}
    if independent == "email":
        access["emails"] = ("lee@example.com",)
    elif independent == "owner":
        access["owner"] = "owner-alias"
    elif independent == "domain":
        access["domains"] = ("example.com",)
    elif independent == "anyone":
        access["anyone"] = True
    world["doc"]["access_json"] = to_json(AccessList(**access))
    world["reader"].return_value = ReaderIdentity(
        "lee", frozenset({"lee@example.com"}), frozenset({"example.com"})
    )
    calls = 0

    async def metadata(_org, pairs):
        nonlocal calls
        calls += 1
        if calls > 1:
            monkeypatch.setattr(app, "now", lambda: NOW + timedelta(seconds=10))
        return [{**world["doc"], "source_uri": uri} for _namespace, uri in pairs]

    world["metadata"].side_effect = metadata
    world["groups"].return_value = [
        {
            "namespace": MIRROR,
            "source_id": SID,
            "group": "team@example.com",
            "members": ["lee@example.com"],
            "read_at": NOW - timedelta(seconds=3599),
            "deleted": False,
        }
    ]
    plan = await app.prepare("acme", ["docs"])
    retained = [
        app.Admitted("docs", candidate(source_uri=f"gdrive:file-{i}#" + SID, chunk_idx=0), {})
        for i in range(count)
    ]
    # The permission recheck alone, as a read by address makes it: an org-wide copy's
    # discovery is `test_a_search_recheck_drops_a_copy_its_source_stops_showing`.
    out = await source_search.recheck(plan, {"semantic": retained}, discovery=False)
    assert len(out["semantic"]) == (0 if independent == "none" else count)
    assert not plan.failed and not plan.unread


@pytest.mark.parametrize("change", ["permission", "revision", "listing", "group"])
async def test_content_is_discarded_if_access_changes_during_hydration(world, monkeypatch, change):
    from server.knowledge.app import source_search

    if change == "group":
        world["doc"]["access_json"] = to_json(AccessList(groups=("team@example.com",)))
        world["groups"].return_value = [
            {
                "namespace": MIRROR,
                "source_id": SID,
                "group": "team@example.com",
                "members": ["lee@example.com"],
                "read_at": NOW - timedelta(seconds=3599),
                "deleted": False,
            }
        ]
    plan = await app.prepare("acme", ["docs"])
    [retained] = await plan.check([candidate(chunk_idx=0)], chunks=True)

    async def chunks(_org, _model, _keys, *, embedded_only=True):
        assert embedded_only
        if change == "permission":
            world["doc"]["access_json"] = to_json(AccessList())
        elif change == "revision":
            world["doc"]["revision"] = 1
        else:
            age = 3601 if change == "listing" else 10
            monkeypatch.setattr(app, "now", lambda: NOW + timedelta(seconds=age))
        return [{**retained.candidate, "content": "never returned"}]

    monkeypatch.setattr(source_search.store, "chunks", chunks)
    assert await source_search.hydrate(
        plan, {"semantic": [retained]}, model="fake", discovery=True
    ) == {"semantic": []}
    assert not plan.failed and not plan.unread


@pytest.mark.parametrize(
    "change", ["inactive", "missing_binding", "ambiguous_binding", "listing", "reader"]
)
async def test_each_batch_refreshes_current_source_and_reader_evidence(world, change):
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True)
    if change == "inactive":
        world["sources"].return_value = []
    elif change == "missing_binding":
        world["mirrors"].return_value = {}
    elif change == "ambiguous_binding":
        world["mirrors"].return_value = {MIRROR: "docs", "acl-" + "2" * 24: "docs"}
    elif change == "listing":
        world["listings"].return_value = []
    else:
        world["reader"].return_value = ReaderIdentity("lee", frozenset(), frozenset())
    assert await plan.check([candidate()], chunks=True) == []
    assert not plan.failed and not plan.unread


@pytest.mark.parametrize("stage", ["sources", "mirrors", "listings", "reader"])
async def test_scope_refresh_failures_are_conditional_without_unread(world, stage):
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True)
    world[stage].side_effect = RuntimeError("private refresh failure")
    assert await plan.check([candidate()], chunks=True) == []
    assert plan.failed and not plan.unread


async def test_refresh_never_adds_new_source_legs_or_rebinds_initial_sources(world):
    plan = await app.prepare("acme", ["docs"])
    second = "22222222-2222-4222-8222-222222222222"
    world["sources"].return_value.append({"namespace": "docs", "source_id": second})
    world["listings"].return_value.append(
        {"namespace": MIRROR, "source_id": second, "started_at": NOW}
    )
    assert await plan.check([candidate()], chunks=True)
    assert plan.sources == {(MIRROR, SID): "docs"}
    replacement = "acl-" + "2" * 24
    world["mirrors"].return_value = {replacement: "docs"}
    world["listings"].return_value = [
        {"namespace": replacement, "source_id": SID, "started_at": NOW}
    ]
    assert await plan.check([candidate()], chunks=True) == []
    assert not plan.sources and not plan.unread


@pytest.mark.parametrize("independent", ["owner", "anyone"])
async def test_reader_contact_loss_keeps_independent_permission_arms(world, independent):
    world["doc"]["access_json"] = to_json(
        AccessList(
            **{
                "emails": ("lee@example.com",),
                independent: "owner-alias" if independent == "owner" else True,
            }
        )
    )
    plan = await app.prepare("acme", ["docs"])
    assert await plan.check([candidate()], chunks=True)
    world["reader"].return_value = ReaderIdentity("lee", frozenset(), frozenset())
    assert await plan.check([candidate()], chunks=True)
    assert plan.reader.emails == frozenset()
    assert not plan.failed and not plan.unread


@pytest.mark.parametrize("independent", [False, True])
async def test_old_group_proof_cannot_follow_a_changed_verified_email_set(world, independent):
    world["doc"]["access_json"] = to_json(
        AccessList(groups=("group@example.com",), anyone=independent)
    )
    world["groups"].return_value = [
        {
            "namespace": MIRROR,
            "source_id": SID,
            "group": "group@example.com",
            "members": ["lee@example.com"],
            "read_at": NOW,
            "deleted": False,
        }
    ]
    plan = await app.prepare("acme", ["docs"])
    [earlier] = await plan.check([candidate()], chunks=True)
    world["reader"].return_value = ReaderIdentity(
        "lee", frozenset({"other@example.com"}), frozenset()
    )
    later = await plan.check([candidate()], chunks=True)
    assert bool(later) is independent
    assert plan.current(earlier) is independent
    assert not plan.failed and not plan.unread


async def test_overlapping_checks_cannot_restore_a_source_after_observing_its_removal(world):
    plan = await app.prepare("acme", ["docs"])
    started, release = asyncio.Event(), asyncio.Event()
    calls = 0

    async def active_sources(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            snapshot = list(world["sources"].return_value)
            started.set()
            await release.wait()
            return snapshot
        return []

    world["sources"].side_effect = active_sources
    earlier = asyncio.create_task(plan.check([candidate()], chunks=True))
    await started.wait()
    later = asyncio.create_task(plan.check([candidate()], chunks=True))
    try:
        await asyncio.sleep(0)
        assert not later.done()
    finally:
        release.set()
        first, last = await asyncio.gather(earlier, later)
    assert first and not last and calls == 2
    assert not plan.current(first[0]) and not plan.sources
    assert not plan.failed and not plan.unread


async def test_a_queued_check_observes_an_earlier_checks_failure(world):
    plan = await app.prepare("acme", ["docs"])
    started, release = asyncio.Event(), asyncio.Event()

    async def failed_metadata(*_args):
        started.set()
        await release.wait()
        raise RuntimeError("private failed evidence")

    world["metadata"].side_effect = failed_metadata
    earlier = asyncio.create_task(plan.check([candidate()], chunks=True))
    await started.wait()
    later = asyncio.create_task(plan.check([candidate()], chunks=True))
    release.set()
    assert await asyncio.gather(earlier, later) == [[], []]
    assert world["metadata"].await_count == 1
    assert plan.failed and not plan.unread


async def test_conditional_refresh_preserves_discovery_sources_and_reader(world):
    plan = await app.prepare("acme", ["docs"])
    initial_reader = plan.discovery_reader
    world["sources"].return_value = []
    world["reader"].return_value = ReaderIdentity("lee", frozenset(), frozenset())
    assert await plan.check([candidate()], chunks=True) == []
    assert plan.discovery_sources == {(MIRROR, SID): "docs"}
    assert plan.discovery_reader is initial_reader
    assert initial_reader.emails == frozenset({"lee@example.com"})
    plan.discovery_sources.clear()
    assert plan.discovery_sources == {(MIRROR, SID): "docs"}


async def test_serves_matches_a_source_by_its_own_namespace_and_id(world):
    plan = await app.prepare("acme", ["docs"])
    assert plan.serves("docs", SID)
    # The same id under another namespace is another registration.
    assert not plan.serves("notes", SID)
    # The plan's keys carry the mirror's name, which no caller names a source by.
    assert not plan.serves(MIRROR, SID)
    assert not plan.serves("docs", "22222222-2222-4222-8222-222222222222")
    # A source whose listing aged out of the bound is dropped, so it is not served.
    world["listings"].return_value[0]["started_at"] = NOW - timedelta(seconds=3601)
    assert not (await app.prepare("acme", ["docs"])).serves("docs", SID)


# ---- who discovers a copy ----

DOMAIN_READER = ReaderIdentity("lee", frozenset({"lee@example.com"}), frozenset({"example.com"}))


def _bound(**columns):
    """The one bound source's registry row, with `columns`."""
    return [{"namespace": "docs", "source_id": SID, **columns}]


@pytest.mark.parametrize(
    ("access", "shown"),
    [
        (AccessList(domains=("example.com",)), False),
        (AccessList(domains=("example.com",), emails=("lee@example.com",)), True),
        (AccessList(domains=("example.com",), owner="lee"), True),
        (AccessList(anyone=True), True),
        (AccessList(anyone=True, discoverability="link"), False),
        (AccessList(domains=("example.com",), discoverability="public"), True),
        (AccessList(emails=("lee@example.com",), discoverability="org"), True),
    ],
)
async def test_an_org_wide_or_link_copy_is_discovered_only_by_a_reader_its_list_names(
    world, access, shown
):
    """`check`, as a fetch by address, admits each copy; `discoverable`, as search and
    listing, keeps an org-wide or link-shared one only for a reader an entry names.
    Fails when a domain or link admission is shown, or a named reader loses a copy."""
    world["reader"].return_value = DOMAIN_READER
    world["doc"]["access_json"] = to_json(access)
    plan = await app.prepare("acme", ["docs"])
    [admitted] = await plan.check([candidate()], chunks=True)
    assert plan.discoverable(admitted) is shown


async def test_a_source_that_opts_in_shows_each_copy_its_lists_admit(world):
    """Each batch reads the registry again, so turning the switch off hides the copy from
    the next batch of the same request."""
    world["reader"].return_value = DOMAIN_READER
    world["doc"]["access_json"] = to_json(AccessList(domains=("example.com",)))
    world["sources"].return_value = _bound(discover_org_wide=True)
    plan = await app.prepare("acme", ["docs"])
    [admitted] = await plan.check([candidate()], chunks=True)
    assert plan.discoverable(admitted)
    world["sources"].return_value = _bound(discover_org_wide=False)
    [admitted] = await plan.check([candidate()], chunks=True)
    assert not plan.discoverable(admitted)


async def test_a_search_recheck_drops_a_copy_its_source_stops_showing(world):
    """The check before content use applies the first check's rule to a search: a source
    that turns the switch off during the request loses the copy there, and a read by
    address keeps it."""
    from server.knowledge.app import source_search

    world["reader"].return_value = DOMAIN_READER
    world["doc"]["access_json"] = to_json(AccessList(domains=("example.com",)))
    world["sources"].return_value = _bound(discover_org_wide=True)
    plan = await app.prepare("acme", ["docs"])
    retained = await plan.check([candidate(chunk_idx=0)], chunks=True)
    assert [plan.discoverable(item) for item in retained] == [True]
    world["sources"].return_value = _bound(discover_org_wide=False)
    searched = await source_search.recheck(plan, {"semantic": retained}, discovery=True)
    assert searched == {"semantic": []}
    read = await source_search.recheck(plan, {"semantic": retained}, discovery=False)
    assert len(read["semantic"]) == 1 and not plan.failed


async def test_a_worker_copy_open_to_anyone_reads_as_shared_by_link(world, monkeypatch):
    """A worker classes its lists, so `anyone` stored with no class is a link share, which
    a reader no entry names does not discover; the same list from a source that keeps
    only findable shares is public."""
    monkeypatch.setattr(app, "_worker_copy_eligible", AsyncMock(return_value=True))
    world["doc"]["access_json"] = to_json(AccessList(anyone=True))
    world["sources"].return_value = _bound(credential_mode="worker", name="notes")
    plan = await app.prepare("acme", ["docs"])
    [admitted] = await plan.check([candidate()], chunks=True)
    assert not plan.discoverable(admitted)
    world["doc"]["access_json"] = to_json(AccessList(anyone=True, emails=("lee@example.com",)))
    [admitted] = await plan.check([candidate()], chunks=True)
    assert plan.discoverable(admitted)
    world["sources"].return_value = _bound()
    world["doc"]["access_json"] = to_json(AccessList(anyone=True))
    [admitted] = await plan.check([candidate()], chunks=True)
    assert plan.discoverable(admitted)


async def test_a_count_set_admits_a_reader_only_where_search_would_show_its_copies(world):
    """`admits` decides which count rows of a source a catalogue reader sees: an org-wide
    set admits a reader its domain alone admits only on a source that opts in, and one
    that names the reader always. Fails when a count moves with a copy search and listing
    leave out."""
    world["reader"].return_value = DOMAIN_READER
    org_wide = (MIRROR, SID, to_json(AccessList(domains=("example.com",))))
    named = (
        MIRROR,
        SID,
        to_json(AccessList(domains=("example.com",), emails=("lee@example.com",))),
    )
    plan = await app.prepare("acme", ["docs"])
    assert await plan.admits([org_wide, named]) == frozenset({named})
    world["sources"].return_value = _bound(discover_org_wide=True)
    assert await plan.admits([org_wide, named]) == frozenset({org_wide, named})
    assert not plan.failed


@pytest.mark.parametrize(
    ("access", "counted"),
    [
        (AccessList(domains=("example.com",)), {}),
        (AccessList(domains=("example.com",), emails=("lee@example.com",)), {"acl_stale": 1}),
    ],
)
async def test_a_copy_search_would_not_show_is_never_counted_stale(world, access, counted):
    """Fails when a count tells a reader of a hidden copy held back for a stale listing."""
    world["reader"].return_value = DOMAIN_READER
    world["doc"]["access_json"] = to_json(access)
    world["listings"].return_value[0]["started_at"] = NOW - timedelta(hours=2)
    with coverage_tally.collect() as tally:
        plan = await app.prepare("acme", ["docs"], keeps_stale=True)
        assert plan.stale_sources == {(MIRROR, SID): "docs"}
        await plan.count_stale([candidate()], chunks=True)
    assert tally.counts() == counted


def _scope(items: per_item_scope.Items, *, counts: bool) -> per_item_scope.PerItemScope:
    return per_item_scope.PerItemScope(items, per_item_scope.Rows.NONE, counts=counts)


@pytest.mark.parametrize(
    ("counts", "counts_left_out"),
    [(False, True), (True, False)],
    ids=["scope-counts-nothing", "read-counts-nothing"],
)
async def test_a_scope_that_serves_no_item_reads_nothing_unless_the_read_counts(
    world, counts, counts_left_out
):
    """Fails when a document read that answers no count pays for the left-out plan."""
    with per_item_scope.bound(_scope(per_item_scope.Items.NONE, counts=counts)):
        plan = await app.prepare("acme", ["docs"], counts_left_out=counts_left_out)
    assert (plan.sources, plan.left_out_sources, plan.marked) == ({}, {}, False)
    world["sources"].assert_not_awaited()
    world["gate"].assert_not_awaited()


async def test_a_counting_scope_binds_what_it_would_serve_and_serves_none_of_it(world):
    with per_item_scope.bound(_scope(per_item_scope.Items.NONE, counts=True)):
        plan = await app.prepare("acme", ["docs"], keeps_stale=True, counts_left_out=True)
        assert plan.sources == {} and plan.discovery_sources == {}
        assert plan.left_out_sources == {(MIRROR, SID): "docs"}
        assert not plan.marked and not world["bag"].mirror_marked and not plan.keeps_stale
        assert await plan.check([candidate()], chunks=True) == []
        admitted = await plan.check_left_out(
            [candidate(chunk_idx=0), candidate(chunk_idx=1)], chunks=True
        )
    # Two chunks of one copy the reader's list admits, each checked for the count.
    assert [(item.namespace, item.candidate["chunk_idx"]) for item in admitted] == [
        ("docs", 0),
        ("docs", 1),
    ]
    assert not world["bag"].mirror_marked


async def test_a_left_out_copy_the_reader_cannot_read_is_not_counted(world):
    world["doc"]["access_json"] = to_json(AccessList(emails=("other@example.com",)))
    with per_item_scope.bound(_scope(per_item_scope.Items.NONE, counts=True)):
        plan = await app.prepare("acme", ["docs"], counts_left_out=True)
        assert await plan.check_left_out([candidate()], chunks=True) == []
    assert not plan.failed


async def test_a_failed_left_out_check_fails_the_plan_and_leaves_no_mirror_unread(world):
    """The count it fed names no number (`source_search.count_left_out`)."""
    with per_item_scope.bound(_scope(per_item_scope.Items.NONE, counts=True)):
        plan = await app.prepare("acme", ["docs"], counts_left_out=True)
        assert len(await plan.check_left_out([candidate(chunk_idx=0)], chunks=True)) == 1
        world["metadata"].side_effect = RuntimeError("private row")
        assert await plan.check_left_out([candidate(chunk_idx=1)], chunks=True) == []
    assert plan.failed and not plan.unread and not world["bag"].mirror_marked


async def test_a_failed_prepare_under_no_item_binds_nothing_and_names_no_count(world):
    """Nothing was to be served, so no mirror reads as unread, as a catalog would say."""
    world["mirrors"].side_effect = RuntimeError("private row")
    with per_item_scope.bound(_scope(per_item_scope.Items.NONE, counts=True)):
        plan = await app.prepare("acme", ["docs"], counts_left_out=True)
        with plan.counting():
            pass
        entry = per_item_scope.applied_entry()
    assert (plan.sources, plan.left_out_sources) == ({}, {})
    assert not (plan.failed or plan.unread or plan.marked or world["bag"].mirror_marked)
    assert entry is not None and entry.left_out is None


async def test_only_a_plan_prepared_to_count_marks_the_request_counted(world):
    """Fails when a read whose plan bound none of what the scope left out answers 0."""
    scope = _scope(per_item_scope.Items.NONE, counts=True)
    with per_item_scope.bound(scope):
        plan = await app.prepare("acme", ["docs"], counts_left_out=True)
        with plan.counting():
            pass
        entry = per_item_scope.applied_entry()
    assert entry is not None and entry.left_out == 0
    with per_item_scope.bound(scope):
        plan = await app.prepare("acme", ["docs"])
        with plan.counting():
            pass
        assert per_item_scope.applied_entry() is None
        per_item_scope.note_left_out()  # another read of the request counts
        entry = per_item_scope.applied_entry()
    assert entry is not None and entry.left_out is None
    # A plan that serves the items leaves none out: it neither counts nor spoils a count.
    with per_item_scope.bound(_scope(per_item_scope.Items.ADMITTED, counts=True)):
        plan = await app.prepare("acme", ["docs"])
        per_item_scope.note_left_out()
        with plan.counting():
            pass
        entry = per_item_scope.applied_entry()
    assert entry is not None and entry.left_out == 0


async def test_a_plan_marks_the_count_when_its_read_starts(world):
    """Fails when building the read's context marks the request before the read runs."""
    with per_item_scope.bound(_scope(per_item_scope.Items.NONE, counts=True)):
        plan = await app.prepare("acme", ["docs"])
        per_item_scope.note_left_out()  # another read of the request counts
        reading = plan.counting()
        before = per_item_scope.applied_entry()
        with reading:
            pass
        entry = per_item_scope.applied_entry()
    assert before is not None and before.left_out == 0
    assert entry is not None and entry.left_out is None


async def test_a_scope_that_admits_items_serves_the_copy(world):
    with per_item_scope.bound(_scope(per_item_scope.Items.ADMITTED, counts=False)):
        plan = await app.prepare("acme", ["docs"])
    assert plan.left_out_sources == {} and plan.marked
    assert len(await plan.check([candidate()], chunks=True)) == 1
