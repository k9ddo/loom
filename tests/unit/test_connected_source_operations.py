"""Connected source controls keep the real caller, native checks and mirror privacy."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from typing import Any

import httpx
import pytest

from server.auth import machines
from server.auth.context import current_auth
from server.clients import _vendor, gdrive
from server.clients._checked_access import CheckedAccess
from server.core import request_work
from server.core.errors import BadConfigError, OverloadedError, ValidationError
from server.core.secrets_at_rest import unseal
from server.knowledge.api.models_sources import (
    KnowledgeSourceAddInput,
    KnowledgeSourceCheckInput,
    KnowledgeSourceInspectInput,
    KnowledgeSourceListInput,
    KnowledgeSourceRemoveInput,
    KnowledgeSourceSyncNowInput,
    KnowledgeSourceUpdateInput,
)
from server.knowledge.app import connected_accounts as accounts
from server.knowledge.app import connected_sources, source_access, source_titles, sources
from server.knowledge.domain.connected_accounts import CREDENTIAL_PURPOSE
from server.knowledge.domain.sources import GDRIVE_FORMATS_MIGRATION, KnowledgeSource
from server.knowledge.store import mirrors, source_push, source_retirements
from server.knowledge.store import sources as source_store
from server.operations.base import Role, grant_rank
from tests.unit.principals import acting_as
from tests.unit.test_connected_source_authority import (
    _ACCESS,
    _KEY,
    _ROTATED,
    _auth,
)
from tests.unit.test_connected_source_authority import (
    _World as _AuthorityWorld,
)

pytestmark = pytest.mark.usefixtures("draw_scope")

_SOURCE_ID = "11111111-2222-4333-8444-555555555555"
_FILE = "owned-file-0001"
_ADDED = "added-file-0002"
_TITLE = "private provider title canary"
_MIRROR = "acl-" + "a" * 24
_SCOPE = {"org": "team", "namespace": "shared-space", "name": "documents"}


class _World(_AuthorityWorld):
    """External rows/lease store and HTTP; source and account decisions stay real."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, http: httpx.AsyncClient) -> None:
        super().__init__(monkeypatch, http)
        assert self.source is not None
        self.source = replace(
            self.source,
            source_id=_SOURCE_ID,
            config={"include": ["pdf"]},
            items=[{"type": "file", "id": _FILE}],
            mirror=_MIRROR,
        )
        self.roles = {"person": Role.WRITER, "operator": Role.ADMIN}
        self.source_writes: list[KnowledgeSource] = []
        self.state_writes: list[dict[str, Any]] = []
        self.retirement_rows: list[dict[str, Any]] = []
        self.native_callers: list[str] = []
        self.pause_native = False
        self.native_entered = asyncio.Event()
        self.native_release = asyncio.Event()
        # The source's stored sync state, by name, and what the provider answers a read
        # with in place of the file.
        self.states: dict[str, dict[str, str]] = {}
        self.native_answer: httpx.Response | None = None
        # The module binds the client at its import, so patching `ch.get_client` reaches it
        # only when a test is the first to import it.
        monkeypatch.setattr(connected_sources, "get_client", lambda: self)
        monkeypatch.setattr(accounts.leases, "holding", self.holding)
        monkeypatch.setattr(sources.store, "insert_source", self.insert_source)
        monkeypatch.setattr(sources.store, "read_states", self.read_states)
        monkeypatch.setattr(sources.store, "write_state", self.write_state)
        monkeypatch.setattr(sources.store, "count_documents", self.no_document_count)
        monkeypatch.setattr(mirrors, "_default_client", lambda: self)
        monkeypatch.setattr(source_retirements, "_default_client", lambda: self)
        monkeypatch.setattr(source_push, "get", self.no_push)
        monkeypatch.setattr(gdrive, "get_client", lambda: http)

    @staticmethod
    def row_owner(subject: str) -> str:
        return {
            "person": "person",
            "person@example.com": "person",
            "operator": "operator",
            "operator@example.com": "operator",
        }[subject.lower()]

    async def query_all(self, query: str, params: dict[str, Any], **_kw: Any):
        if "argMax(schema_version" in query:
            assert params["all_deployments"] is True
            return [{"schema_version": 111}]
        assert params["org"] == "team"
        if "FROM loom.knowledge_mirrors" in query:
            assert params["namespaces"] == ["shared-space"]
            return [{"mirror": _MIRROR, "namespace": "shared-space"}]
        if (
            "SELECT person, address FROM loom.person_aliases" in query
        ):  # nobody holds an email alias
            return []
        assert "FROM loom.namespaces" in query
        self.directory_reads += 1
        subject = self.row_owner(params["sub"])
        assert subject in self.roles
        return [
            {
                "namespace": "personal-" + subject,
                "owner_email": subject,
                "contact_email": subject + "@example.com",
                "password_hash": "verified-password-hash",
                "hosted_domain": "",
                "issuer": "",
            }
        ]

    async def query_one(self, query: str, params: dict[str, Any], **kw: Any):
        if "AS grants" in query:
            subject = self.row_owner(params["sub"])
            role = self.roles[subject]
            spellings = [subject, subject + "@example.com"]
            return {
                "grants": [("shared-space", grant_rank(role.name.lower()))],
                "spellings": spellings,
                "held": spellings,
            }
        if "SELECT role FROM loom.namespace_grants" in query:
            assert params["org"] == "team" and params["ns"] == "shared-space"
            role = max(self.roles[self.row_owner(subject)] for subject in params["subs"])
            return {"role": role.name.lower()}
        return await super().query_one(query, params, **kw)

    async def active(self, org: str, spellings: list[str]) -> bool:
        assert org == "team" and all(self.row_owner(s) in self.roles for s in spellings)
        return self.account_active

    async def deactivated(self, email: str, *, org: str = "") -> bool:
        assert self.row_owner(email) in self.roles
        return self.scim_ended

    @asynccontextmanager
    async def holding(self, key: str, **kw: Any) -> AsyncIterator[bool]:
        async with self.lease(key, **kw):
            yield True

    async def insert_source(self, source: KnowledgeSource, **_kw: Any) -> None:
        assert self.holders.get(asyncio.current_task(), 0)
        self.source_writes.append(source)
        self.source = source

    async def read_states(self, org: str, namespace: str, names: dict[str, str], **_kw: Any):
        assert (org, namespace, list(names)) == ("team", "shared-space", ["documents"])
        return dict(self.states)

    async def write_state(self, org: str, namespace: str, name: str, **kw: Any) -> None:
        assert (org, namespace, name) == ("team", "shared-space", "documents")
        assert self.holders.get(asyncio.current_task(), 0)
        self.state_writes.append(kw)

    async def no_document_count(self, *_args: Any, **_kw: Any) -> int:
        raise AssertionError("a mirrored control must not count provider documents")

    async def no_push(self, org: str, namespace: str, source_id: str, **_kw: Any):
        assert (org, namespace, source_id) == ("team", "shared-space", _SOURCE_ID)
        return None

    async def insert(self, table: str, rows: list[dict[str, Any]], **_kw: Any) -> None:
        assert table == "loom.code_index_state"
        assert self.holders.get(asyncio.current_task(), 0)
        self.retirement_rows.extend(dict(row) for row in rows)

    async def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == "oauth2.googleapis.com":
            return await super().handle(request)
        assert not self.holders.get(asyncio.current_task(), 0)
        assert request.url.host == "www.googleapis.com" and request.method == "GET"
        assert request.url.path in ("/drive/v3/files/" + _FILE, "/drive/v3/files/" + _ADDED)
        assert request.headers["Authorization"] == "Bearer " + _ACCESS
        auth = current_auth()
        assert auth is not None
        self.native_callers.append(auth.subject)
        self.native_requests.append(request)
        self.native_entered.set()
        if self.pause_native:
            await self.native_release.wait()
        if self.native_answer is not None:
            return self.native_answer
        return httpx.Response(
            200,
            json={
                "id": request.url.path.rsplit("/", 1)[1],
                "name": _TITLE,
                "mimeType": "application/pdf",
                "trashed": False,
                "modifiedTime": "2020-01-01T00:00:00Z",
            },
        )

    async def await_stage(self, event: asyncio.Event, work: asyncio.Task[Any]) -> None:
        entered = asyncio.create_task(event.wait())
        try:
            done, _ = await asyncio.wait({entered, work}, return_when=asyncio.FIRST_COMPLETED)
            if work in done:
                await work
                pytest.fail("the operation completed before its external I/O boundary")
        finally:
            if not entered.done():
                entered.cancel()
            await asyncio.gather(entered, return_exceptions=True)


@pytest.fixture
async def world(monkeypatch: pytest.MonkeyPatch):
    async def handle(request: httpx.Request) -> httpx.Response:
        return await state.handle(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
        state = _World(monkeypatch, http)
        yield state, request_work.RequestWork()


def _operator(role: Role = Role.ADMIN):
    return _auth(subject="operator@example.com", roles=(role,))


def _private_answer(result: Any, bag: request_work.RequestWork) -> dict[str, Any]:
    assert bag.mirror_marked
    answer = request_work.flag_response(result.model_dump())
    assert answer["mirrored"] is True
    assert _TITLE not in json.dumps(answer) and _ACCESS not in json.dumps(answer)
    return answer


async def test_owner_update_probes_and_commits_only_the_selected_connected_source(world) -> None:
    state, bag = world
    with request_work.bind(bag), acting_as(_auth()):
        result = await sources.handle_knowledge_source_update(
            KnowledgeSourceUpdateInput(**_SCOPE, add_items=[{"type": "file", "id": _ADDED}])
        )
        answer = _private_answer(result, bag)
    assert result.added == [{"type": "file", "id": _ADDED}]
    assert result.items == [{"type": "file", "id": _FILE}, {"type": "file", "id": _ADDED}]
    assert result.probe.documents == 0 and result.probe.sample == [] and not result.probe.more
    assert len(state.source_writes) == len(state.state_writes) == 1
    saved = state.source_writes[0]
    assert (saved.source_id, saved.owner_subject, saved.access) == (
        _SOURCE_ID,
        "person",
        "mirrored",
    )
    assert saved.connection_id == state.rows[_KEY].connection_id and saved.credential_enc == ""
    assert state.state_writes[0]["detail"]["full"] is True
    # To the microsecond: a request stamped to the second equals another made in it.
    stamp = str(state.state_writes[0]["detail"]["requested_at"])
    assert datetime.fromisoformat(stamp).isoformat(timespec="microseconds") == stamp
    assert len(state.refresh_requests) == len(state.native_requests) == 1
    assert state.native_callers == ["person@example.com"]
    assert answer["probe"]["documents"] == 0


async def test_a_connected_update_naming_only_the_mining_switch_is_not_told_to_name_it(
    world,
) -> None:
    """A connected source is mirrored and never mined, so the switch is no change to it:
    the refusal names what its update takes."""
    state, bag = world
    with (
        request_work.bind(bag),
        acting_as(_auth()),
        pytest.raises(BadConfigError, match="^name an item, a link or include to change$"),
    ):
        await sources.handle_knowledge_source_update(
            KnowledgeSourceUpdateInput(**_SCOPE, mine_decisions=False)
        )
    assert state.source_writes == []


@pytest.mark.parametrize("rolled_out", [False, True])
async def test_a_connected_update_naming_a_new_drive_kind_waits_for_the_fleet(
    world, monkeypatch: pytest.MonkeyPatch, rolled_out: bool
) -> None:
    """Fails when the owner's update stores a file kind an older build's listing cannot
    name before every live process reads it."""
    state, bag = world
    at = GDRIVE_FORMATS_MIGRATION if rolled_out else GDRIVE_FORMATS_MIGRATION - 1

    async def fleet_at(ch: Any, migration: int) -> bool:
        return migration <= at

    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    update = KnowledgeSourceUpdateInput(**_SCOPE, include=["pdf", "sheets"])
    with request_work.bind(bag), acting_as(_auth()):
        if not rolled_out:
            with pytest.raises(OverloadedError) as refused:
                await sources.handle_knowledge_source_update(update)
            assert refused.value.to_detail()["reason"] == "rollout_incomplete"
            assert state.source_writes == []
            return
        await sources.handle_knowledge_source_update(update)
    [saved] = state.source_writes
    assert saved.config["include"] == ["pdf", "sheets"]


@pytest.mark.parametrize(
    ("rolled_out", "dry_run"),
    [(False, False), (True, False), (False, True)],
    ids=["refused-below-the-gate", "stored-at-the-gate", "dry-run-asks-no-gate"],
)
async def test_a_connected_add_naming_a_new_drive_kind_waits_for_the_fleet(
    world, monkeypatch: pytest.MonkeyPatch, rolled_out: bool, dry_run: bool
) -> None:
    """Fails when the owner's add stores a file kind an older build's listing cannot name
    before every live process reads it, or when a dry run, which stores nothing, waits."""
    state, bag = world
    at = GDRIVE_FORMATS_MIGRATION if rolled_out else GDRIVE_FORMATS_MIGRATION - 1
    asked: list[int] = []

    async def fleet_at(ch: Any, migration: int) -> bool:
        asked.append(migration)
        return migration <= at

    async def free(*_a: Any, **_kw: Any) -> None:
        return None

    for check in ("_require_source_namespace", "_require_no_erasure", "_require_free"):
        monkeypatch.setattr(sources, check, free)
    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    state.source = None  # the name is free: the add registers it
    add = KnowledgeSourceAddInput(
        **_SCOPE,
        kind="gdrive",
        credential_mode="connected",
        items=[{"type": "file", "id": _FILE}],
        include=["pdf", "sheets"],
        dry_run=dry_run,
    )
    with request_work.bind(bag), acting_as(_auth()):
        if not (rolled_out or dry_run):
            with pytest.raises(OverloadedError) as refused:
                await sources.handle_knowledge_source_add(add)
            assert refused.value.to_detail()["reason"] == "rollout_incomplete"
            assert (state.source_writes, state.native_requests) == ([], [])
            return
        await sources.handle_knowledge_source_add(add)
    assert (GDRIVE_FORMATS_MIGRATION in asked) is not dry_run
    if dry_run:
        assert state.source_writes == []
        return
    [saved] = state.source_writes
    assert saved.config["include"] == ["pdf", "sheets"]


@pytest.mark.parametrize("on", [True, False])
async def test_an_administrators_connected_add_stores_discover_org_wide(
    world, monkeypatch: pytest.MonkeyPatch, on: bool
) -> None:
    """Fails when a connected add drops `discover_org_wide`, as the stored row reads back."""
    state, bag = world

    async def free(*_a: Any, **_kw: Any) -> None:
        return None

    async def fleet_at(_ch: Any, _migration: int) -> bool:
        return True

    for check in ("_require_source_namespace", "_require_no_erasure", "_require_free"):
        monkeypatch.setattr(sources, check, free)
    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    state.roles["person"] = Role.ADMIN
    state.source = None  # the name is free: the add registers it
    add = KnowledgeSourceAddInput(
        **_SCOPE,
        kind="gdrive",
        credential_mode="connected",
        items=[{"type": "file", "id": _FILE}],
        include=["pdf"],
        discover_org_wide=on,
    )
    with request_work.bind(bag), acting_as(_auth(roles=(Role.ADMIN,))):
        await sources.handle_knowledge_source_add(add)
    [saved] = state.source_writes
    stored = source_store._source(source_store._row(saved, source_store._raw_columns(saved)))
    assert stored.discover_org_wide is on
    assert (stored.credential_mode, stored.items) == ("connected", [{"type": "file", "id": _FILE}])


async def test_namespace_admin_cannot_choose_new_items_for_another_owners_account(world) -> None:
    state, bag = world
    with (
        request_work.bind(bag),
        acting_as(_operator()),
        pytest.raises(ValidationError, match="^the connected account is unavailable$"),
    ):
        await sources.handle_knowledge_source_update(
            KnowledgeSourceUpdateInput(**_SCOPE, add_items=[{"type": "file", "id": _ADDED}])
        )
    assert bag.mirror_marked
    assert state.refresh_requests == state.native_requests == state.source_writes == []


async def test_admin_check_accepts_credential_standing_without_an_item_existence_oracle(
    world,
) -> None:
    state, bag = world
    assert state.source is not None
    state.source = replace(state.source, items=[{"type": "file", "id": "not-shared-with-owner"}])
    with request_work.bind(bag), acting_as(_operator()):
        result = await sources.handle_knowledge_source_check(KnowledgeSourceCheckInput(**_SCOPE))
        answer = _private_answer(result, bag)
    assert result.reachable and result.summary == "the connected credential was accepted"
    assert (result.documents, result.more, result.sample, result.checked) == (0, False, [], 0)
    assert len(state.refresh_requests) == 1 and state.native_requests == []
    assert "not-shared-with-owner" not in json.dumps(answer)
    assert state.source_writes == [] and state.state_writes == []


async def test_owner_check_withholds_provider_counts_titles_and_marks_the_response(world) -> None:
    state, bag = world
    with request_work.bind(bag), acting_as(_auth()):
        result = await sources.handle_knowledge_source_check(KnowledgeSourceCheckInput(**_SCOPE))
        _private_answer(result, bag)
    assert result.reachable and result.summary == "the connected source was reached"
    assert (result.documents, result.more, result.sample) == (0, False, [])
    assert result.checked == 1
    assert len(state.refresh_requests) == len(state.native_requests) == 1
    assert state.source_writes == [] and state.state_writes == []


def _turned_off(state: _World) -> None:
    """The source's last turn met the provider's answer that its API is turned off."""
    off = {"reason": "accessnotconfigured", "action": _vendor.DEFAULT_ACTION, "at": "2020-01-01"}
    detail = {"status": "upstream_disabled", "error": "off", "disabled": off}
    state.states["documents"] = {"state_value": "", "detail": json.dumps(detail)}


async def test_a_check_names_an_api_the_provider_turned_off_not_the_connection(world) -> None:
    """Fails when the owner's check of a connected source whose provider API is turned
    off says the connection was refused, or writes the source's state."""
    state, bag = world
    _turned_off(state)
    body = {"error": {"errors": [{"reason": "accessNotConfigured"}]}}
    state.native_answer = httpx.Response(403, json=body)
    with request_work.bind(bag), acting_as(_auth()):
        result = await sources.handle_knowledge_source_check(KnowledgeSourceCheckInput(**_SCOPE))
    assert not result.reachable
    assert result.summary == (
        "upstream_disabled: the upstream API is turned off (accessnotconfigured). "
        + _vendor.DEFAULT_ACTION
    )
    assert state.state_writes == []


async def test_an_admin_check_of_the_connection_releases_no_source_and_says_so(world) -> None:
    """Fails when an administrator's check, which tries the connection and not the API
    the turns call, releases a source whose provider API was turned off, or does not say
    how to release it."""
    state, bag = world
    _turned_off(state)
    with request_work.bind(bag), acting_as(_operator()):
        result = await sources.handle_knowledge_source_check(KnowledgeSourceCheckInput(**_SCOPE))
    assert result.reachable
    assert result.summary.startswith("the connected credential was accepted")
    assert result.summary.endswith("sync the source now to try it again")
    assert state.state_writes == []


async def test_the_owners_passing_probe_releases_a_source_whose_api_was_turned_off(
    world,
) -> None:
    """Fails when the owner's passing probe, which reads the API the turns call, leaves
    the source skipped, keeps the disabled words, or records no probe or request."""
    state, bag = world
    _turned_off(state)
    with request_work.bind(bag), acting_as(_auth()):
        result = await sources.handle_knowledge_source_check(KnowledgeSourceCheckInput(**_SCOPE))
    assert result.reachable and result.summary == "the connected source was reached"
    [written] = state.state_writes
    detail = written["detail"]
    assert (detail["status"], detail["error"]) == ("", "") and "disabled" not in detail
    assert detail["probe"] == {"status": "ok", "at": result.checked_at, "failures": 0, "reason": ""}
    assert detail["requested_at"] and detail["full"] is False


@pytest.mark.parametrize("stage", ("refresh", "native"))
async def test_admin_probe_keeps_its_actual_role_across_external_waits(world, stage: str) -> None:
    state, bag = world
    # A namespace grant supplies ADMIN; the token itself must not retain global ADMIN.
    auth = _operator(Role.VIEWER)
    with request_work.bind(bag), acting_as(auth):
        if stage == "refresh":
            state.pause_refresh = True
            work = asyncio.create_task(
                sources.handle_knowledge_source_check(KnowledgeSourceCheckInput(**_SCOPE))
            )
            entered, release = state.refresh_entered, state.refresh_release
        else:
            assert state.source is not None
            authority = await accounts.resolve_probe(state.source, deadline=time.monotonic() + 60)
            assert authority.requester == "operator" and authority.source.owner_subject == "person"

            async def native_read(access: CheckedAccess):
                return await gdrive.file_meta(access, _FILE)

            state.pause_native = True
            work = asyncio.create_task(authority.run(native_read))
            entered, release = state.native_entered, state.native_release
        try:
            await state.await_stage(entered, work)
            state.roles["operator"] = Role.VIEWER
            release.set()
            with pytest.raises(ValidationError, match="^the connected account is unavailable$"):
                await work
            assert current_auth() is auth
        finally:
            release.set()
            if not work.done():
                work.cancel()
            await asyncio.gather(work, return_exceptions=True)
    assert len(state.refresh_requests) == 1
    if stage == "refresh":
        assert state.native_requests == []
        assert state.rows[_KEY].active and not state.rows[_KEY].refresh_id
        assert unseal(CREDENTIAL_PURPOSE, state.rows[_KEY].credential_enc) == _ROTATED
        assert state.source is not None and state.source.active
        assert state.source_writes == state.retirement_rows == []
    else:
        assert len(state.native_requests) == 1
        assert state.native_callers == ["operator@example.com"]
        assert state.source_writes == []


async def _local_operation(operation: str):
    if operation == "sync":
        return await sources.handle_knowledge_source_sync_now(
            KnowledgeSourceSyncNowInput(**_SCOPE, full=True)
        )
    assert operation == "remove"
    # A mirrored source's copies are queued whatever the call asks.
    return await sources.handle_knowledge_source_remove(
        KnowledgeSourceRemoveInput(**_SCOPE, confirm="documents")
    )


def _assert_local_result(state: _World, result: Any, operation: str) -> None:
    assert state.refresh_requests == state.native_requests == []
    if operation == "sync":
        assert len(state.state_writes) == 1 and state.state_writes[0]["detail"]["full"] is True
        assert state.source_writes == [] and state.retirement_rows == []
        return
    assert result.documents_pending == 0 and len(state.retirement_rows) == 1
    assert len(state.source_writes) == 1
    saved = state.source_writes[0]
    assert not saved.active and saved.pending_delete
    assert saved.credential_enc == saved.secret_enc == "" and saved.owner_subject == "person"
    queued = state.retirement_rows[0]
    assert (queued["org"], queued["namespace"], queued["state_key"]) == (
        "team",
        _MIRROR,
        "knowledge_source_retire:" + _SOURCE_ID,
    )
    assert queued["state_value"] == "pending"
    assert json.loads(queued["detail"])["source_id"] == _SOURCE_ID


@pytest.mark.parametrize("operation", ("sync", "remove"))
async def test_owner_can_request_local_sync_or_retirement_without_provider_work(
    world, operation: str
) -> None:
    state, bag = world
    with request_work.bind(bag), acting_as(_auth()):
        result = await _local_operation(operation)
        _private_answer(result, bag)
    _assert_local_result(state, result, operation)


@pytest.mark.parametrize("operation", ("sync", "remove"))
async def test_foreign_writer_is_refused_but_current_admin_can_run_local_controls(
    world, operation: str
) -> None:
    state, bag = world
    state.roles["operator"] = Role.WRITER
    with (
        request_work.bind(bag),
        acting_as(_operator(Role.WRITER)),
        pytest.raises(ValidationError, match="^the connected account is unavailable$"),
    ):
        await _local_operation(operation)
    assert state.source_writes == state.state_writes == state.retirement_rows == []
    assert state.refresh_requests == state.native_requests == []
    state.roles["operator"] = Role.ADMIN
    with request_work.bind(bag), acting_as(_operator()):
        result = await _local_operation(operation)
        _private_answer(result, bag)
    _assert_local_result(state, result, operation)


# What a connected folder-store source answers: a reader the provider admits, with no
# group expanded and no link share read.
_CHECKED = {
    "reader_policy": "source_permission_checked",
    "reason": "",
    "stores_copy": True,
    "later_matches": False,  # its one item names one file
    "limits": ["groups_not_expanded", "link_shares_not_read"],
    "permission_lag_bound_s": None,
    "capped": False,
}


def _reads(state: _World, monkeypatch: pytest.MonkeyPatch, *listed: KnowledgeSource) -> None:
    """Serve list and inspect from `listed` (the world's own source when none is given)."""

    async def list_sources(org: str, namespace: str) -> list[KnowledgeSource]:
        assert (org, namespace) == ("team", "shared-space")
        return list(listed) or [state.source]

    async def read_states(org: str, namespace: str, names: list[str]) -> dict[str, Any]:
        return {name: {"detail": json.dumps({"status": "ok", "changed": 7})} for name in names}

    async def get_source(org: str, namespace: str, name: str) -> KnowledgeSource | None:
        return next((s for s in await list_sources(org, namespace) if s.name == name), None)

    async def accepted(*_a: Any) -> None:
        return None

    async def no_mirror_plan(*_a: Any) -> Any:
        return source_access.ReadPlan("team")

    async def no_titles(*_a: Any, **_kw: Any) -> list[Any]:
        return []

    monkeypatch.setattr(sources.store, "list_sources", list_sources)
    monkeypatch.setattr(sources.store, "read_states", read_states)
    monkeypatch.setattr(sources.store, "get_source", get_source)
    monkeypatch.setattr(sources, "place_refusal", accepted)
    monkeypatch.setattr(source_access, "prepare", no_mirror_plan)
    monkeypatch.setattr(source_titles, "collect", no_titles)


async def _listed_and_inspected(name: str = "documents") -> tuple[Any, Any]:
    listing = await sources.handle_knowledge_source_list(
        KnowledgeSourceListInput(org="team", namespace="shared-space")
    )
    (entry,) = [e for e in listing.sources if e.name == name]
    seen = await sources.handle_knowledge_source_inspect(
        KnowledgeSourceInspectInput(org="team", namespace="shared-space", name=name)
    )
    return entry, seen


async def test_a_connected_add_reads_live_processes_through_the_world(world) -> None:
    """`connected_sources` binds `get_client` when it is imported, which this file does
    before any world exists, as an earlier test of the process may. A world that patches
    only `server.core.ch.get_client` leaves the add's fleet gate on the client the module
    bound: it reads no live process and every connected add answers OverloadedError."""
    state, _bag = world
    assert connected_sources.get_client() is state
    assert await machines.fleet_at(
        connected_sources.get_client(), connected_sources._CONNECTIONS_MIGRATION
    )


@pytest.mark.parametrize("dry_run", [True, False])
async def test_every_source_answer_states_its_access_rule(
    world, monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    state, bag = world

    async def free(*_a: Any, **_kw: Any) -> None:
        return None

    for check in ("_require_source_namespace", "_require_no_erasure", "_require_free"):
        monkeypatch.setattr(sources, check, free)
    held, state.source = state.source, None  # the name is free: the add registers it
    with request_work.bind(bag), acting_as(_auth()):
        added = await sources.handle_knowledge_source_add(
            KnowledgeSourceAddInput(
                **_SCOPE,
                kind="gdrive",
                credential_mode="connected",
                items=[{"type": "file", "id": _FILE}],
                include=["pdf"],
                dry_run=dry_run,
            )
        )
        _private_answer(added, bag)
        assert len(state.source_writes) == (0 if dry_run else 1)
        assert added.access_rule is not None and added.access_rule.model_dump() == _CHECKED
        state.source = held
        _reads(state, monkeypatch)
        for answer in await _listed_and_inspected():
            assert answer.owned_by_caller and answer.items == [{"type": "file", "id": _FILE}]
            assert answer.access_rule is not None
            assert answer.access_rule.model_dump() == _CHECKED


@pytest.mark.parametrize("dry_run", [True, False])
async def test_a_writer_through_a_parent_alone_is_refused_a_connected_add(
    world, monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    """The gate admits a writer whose grant sits on a collection above the place. A
    connected source's owner needs a grant in their own name on the place itself, so the
    add is refused before the provider is asked and before a row is written."""
    state, bag = world

    async def free(*_a: Any, **_kw: Any) -> None:
        return None

    for check in ("_require_source_namespace", "_require_no_erasure", "_require_free"):
        monkeypatch.setattr(sources, check, free)
    request = KnowledgeSourceAddInput(
        **_SCOPE,
        kind="gdrive",
        credential_mode="connected",
        items=[{"type": "file", "id": _FILE}],
        include=["pdf"],
        dry_run=dry_run,
    )
    state.source = None  # the name is free: the add registers it
    with request_work.bind(bag), acting_as(_auth()):
        # With the person's own grant on the place the same request is served: the refusal
        # below comes from the missing grant, not from the request.
        await sources.handle_knowledge_source_add(request)
    served = (len(state.source_writes), len(state.native_requests))
    assert served == (0 if dry_run else 1, 1)

    answered = state.query_one

    async def no_grant_on_the_place(query: str, params: dict[str, Any], **kw: Any):
        if "SELECT role FROM loom.namespace_grants" in query:
            assert params["ns"] == "shared-space"
            return None  # the person's grant sits on a parent, not here
        return await answered(query, params, **kw)

    monkeypatch.setattr(state, "query_one", no_grant_on_the_place)
    state.source = None
    with request_work.bind(bag), acting_as(_auth()), pytest.raises(ValidationError) as refused:
        await sources.handle_knowledge_source_add(request)
    assert refused.value.to_detail()["code"] == "CONNECTION_UNAVAILABLE"
    assert (len(state.source_writes), len(state.native_requests)) == served


async def test_a_reader_of_anothers_connected_source_gets_the_rule_and_no_selection(
    world, monkeypatch: pytest.MonkeyPatch
) -> None:
    state, bag = world
    _reads(state, monkeypatch)
    # A reader by the collection's grant as by the token: an administrator's grant would
    # name the owner.
    state.roles["operator"] = Role.VIEWER
    with request_work.bind(bag), acting_as(_operator(Role.VIEWER)):
        for answer in await _listed_and_inspected():
            assert not answer.owned_by_caller
            assert answer.items == answer.include == [] and answer.config == {}
            assert answer.owner_subject == "" and answer.sync.status == ""
            # The policy, its limits and that a copy is stored follow from the kind and
            # mode every reader is shown; what follows from the items is withheld.
            assert answer.access_rule is not None
            assert answer.access_rule.model_dump() == _CHECKED | {"later_matches": None}
            assert _FILE not in answer.model_dump_json()


async def test_sources_that_differ_only_in_hidden_fields_answer_one_rule_to_a_viewer(
    world, monkeypatch: pytest.MonkeyPatch
) -> None:
    state, bag = world
    assert state.source is not None
    other = replace(
        state.source,
        name="folders",
        source_id="99999999-2222-4333-8444-555555555555",
        items=[{"type": "folder", "id": "a-folder-0001", "recursive": True}],
        owner_subject="another-person",
        created_by="another-person",
    )
    _reads(state, monkeypatch, state.source, other)
    state.roles["operator"] = Role.VIEWER
    with request_work.bind(bag), acting_as(_operator(Role.VIEWER)):
        one = await _listed_and_inspected("documents")
        two = await _listed_and_inspected("folders")
    rules = [answer.access_rule for answer in (*one, *two)]
    # One file or a walked folder, either owner, any sync state: a viewer who is shown
    # none of them reads the same rule for both.
    assert all(rule is not None and rule == rules[0] for rule in rules)
    assert rules[0] is not None and rules[0].later_matches is None


async def test_an_administrator_reads_who_connected_a_source(
    world, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The collection's administrator, who is not the source's owner, is told whom to
    ask to reconnect it and nothing the owner selected or synced."""
    state, bag = world
    _reads(state, monkeypatch)
    with request_work.bind(bag), acting_as(_operator()):
        for answer in await _listed_and_inspected():
            assert answer.owner_subject == "person" and not answer.owned_by_caller
            assert answer.items == answer.include == [] and answer.config == {}
            assert answer.created_by == "" and answer.sync.status == ""
            assert answer.access_rule is not None
            assert answer.access_rule.model_dump() == _CHECKED | {"later_matches": None}
            assert _FILE not in answer.model_dump_json()
        assert bag.mirror_marked


async def test_a_list_of_100_sources_checks_the_administrator_grant_once(
    world, monkeypatch: pytest.MonkeyPatch
) -> None:
    state, bag = world
    assert state.source is not None
    listed = [
        replace(
            state.source,
            name=f"documents-{n}",
            source_id=f"{n:08d}-2222-4333-8444-555555555555",
            owner_subject=f"person-{n}",
        )
        for n in range(100)
    ]
    _reads(state, monkeypatch, *listed)
    checked: list[tuple[str, str, Role]] = []

    async def administers(org: str, namespace: str, role: Role, **_kw: Any) -> bool:
        checked.append((org, namespace, role))
        return True

    monkeypatch.setattr(sources.authz, "row_in_scope", administers)
    with request_work.bind(bag), acting_as(_operator()):
        listing = await sources.handle_knowledge_source_list(
            KnowledgeSourceListInput(org="team", namespace="shared-space")
        )
    assert [e.owner_subject for e in listing.sources] == [f"person-{n}" for n in range(100)]
    assert checked == [("team", "shared-space", Role.ADMIN)]
