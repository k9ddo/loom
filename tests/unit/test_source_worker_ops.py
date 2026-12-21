"""knowledge.source.worker.claim, .stored, .put and .commit: a worker subject opens and
closes one turn of a source assigned to it, and inside it uploads the source's documents
and reports the ones that are gone. Who is answered, that one source has one turn, what
ends a turn, what a commit leaves in the source's sync state, what an upload writes and
refuses, and which report retires a copy. The registry, the sync states, the lease table
and the documents are in memory, on a clock the test moves."""

from __future__ import annotations

import ast
import asyncio
import base64
import contextlib
import dataclasses
import gzip
import hashlib
import inspect
import json
import logging
import tracemalloc
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pydantic
import pytest

from server.auth import authz, machines, service_accounts
from server.clients import _vendor
from server.core import grant_cache, leases, ratelimit, shielded
from server.core.errors import LoomServerError, OverloadedError
from server.core.hashing import sha256_document_text
from server.core.ratelimit import DEFAULT_LIMITS, DEFAULT_ORG_LIMITS, Limit, Limiter, op_class_for
from server.knowledge.api.models_source_worker import (
    KnowledgeSourceWorkerClaimInput,
    KnowledgeSourceWorkerCommitInput,
    KnowledgeSourceWorkerPutInput,
    KnowledgeSourceWorkerStoredInput,
)
from server.knowledge.api.models_sources import (
    KnowledgeSourceInspectInput,
    KnowledgeSourceListInput,
    KnowledgeSourceSyncNowInput,
)
from server.knowledge.app import conformance, source_sync, suite_checks
from server.knowledge.app import document_gate as gate_ops
from server.knowledge.app import source_retirements as cleanup
from server.knowledge.app import source_worker_turns as turns
from server.knowledge.app import sources as source_ops
from server.knowledge.app import writes as kh
from server.knowledge.app.mcp_worker_read import MAX_LIVE_TEXT_BYTES
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.domain import access_list, source_contract
from server.knowledge.domain import source_worker_held as holds
from server.knowledge.domain import source_worker_observations as observations
from server.knowledge.domain import source_worker_schedule as schedule
from server.knowledge.domain import sources as domain
from server.knowledge.domain.assigned_source import (
    AssignedItem,
    AssignedSourceConfig,
    assigned_prefix,
    assigned_uri,
    encode_assigned_source,
)
from server.knowledge.domain.document_gate import HeldDocument
from server.knowledge.domain.sources import CHECKS_HELD_SHOWN, NAMESPACE_ACCESS, KnowledgeSource
from server.knowledge.store import chunks as knowledge_repo
from server.knowledge.store import documents as documents_repo
from server.knowledge.store import source_retirements as retirement_queue
from server.knowledge.store import sources as source_store
from server.knowledge.store.sources import SUBJECT_SOURCES_MAX, SubjectSource
from server.memory.domain import trust
from server.observability import ledger
from server.observability.budget_shape import current_budget_shape
from server.observability.events import AgentEvent
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import arg_check
from tests.unit.embedder_tokens import CountsTokens
from tests.unit.principals import acting_as, principal
from tests.unit.source_claims_fake import FakeLeases

ORG = "acme"
WORKER = "sa:fleet:scout"
HOME = "fleet-scout"
HOST = "sa:host-control"
# A service account that is no agent's, and two namespaces no trust made.
SERVICE = "sa:docs-sync"
DOCS = "team-docs"
OPS = "team-ops"
DIGEST = "ab" * 32
START = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)
BOUND = 600
INTERVAL = 900


class _World:
    """The registry rows, the sync states, the lease table and the clock."""

    def __init__(self) -> None:
        self.now = START
        self.rows: dict[str, KnowledgeSource] = {}
        self.states: dict[str, dict[str, str]] = {}
        self.state_writes = 0
        self.leases: dict[str, tuple[str, datetime, float]] = {}
        self.retiring: set[str] = set()
        # The retirement entries a commit queued, each with its `pending`.
        self.queued: list[tuple[Any, bool]] = []
        # Each read of the registry (org, namespace or '' for the whole org, subject),
        # and the sources each cross-namespace state read named.
        self.reads: list[tuple[str, str, str]] = []
        self.state_reads: list[list[tuple[str, str]]] = []
        # The buckets a poll draws, refilled by the same clock.
        self.limiter = Limiter(clock=lambda: (self.now - START).total_seconds())
        self._version = 100
        # The migrations every live process runs (`machines.fleet_at`).
        self.fleet: set[int] = set()

    def assign(
        self,
        name: str = "notes",
        *,
        namespace: str = HOME,
        worker_subject: str = WORKER,
        **changes: Any,
    ) -> KnowledgeSource:
        """Write the assignment `name`, as `worker_assign` would: a new row version. The
        rows are kept by name, so a test names each source once across namespaces."""
        fields: dict[str, Any] = {
            "version": 1,
            "reader": "pages",
            "ref": "notes-1",
            "generation": 1,
            "profile_digest": DIGEST,
            "selection": "selected",
            "changed_since": False,
            "max_documents": 2000,
            "paused": False,
        }
        items = changes.pop("items", (AssignedItem(id="page-1"), AssignedItem(id="page-2")))
        row = encode_assigned_source(
            org=ORG,
            namespace=namespace,
            name=name,
            source_id=f"11111111-2222-4333-8444-{len(name):012d}",
            worker_subject=worker_subject,
            registrant=HOST,
            access=changes.pop("access", NAMESPACE_ACCESS),
            config=AssignedSourceConfig(**{**fields, **changes}),
            items=items,
        )
        return self.write(row)

    def write(self, row: KnowledgeSource) -> KnowledgeSource:
        self._version += 1
        self.rows[row.name] = dataclasses.replace(row, version=self._version)
        return self.rows[row.name]

    def detail(self, name: str = "notes") -> dict[str, Any]:
        return json.loads(self.states.get(name, {}).get("detail") or "{}")

    def tick(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)

    # -- the store's functions ---------------------------------------------------

    async def assigned_to(
        self, org: str, namespace: str, subject: str, *, limit: int
    ) -> list[KnowledgeSource]:
        self.reads.append((org, namespace, subject))
        found = [
            row
            for row in self.rows.values()
            if (row.org, row.namespace, row.worker_subject) == (org, namespace, subject)
            and row.active
        ]
        return sorted(found, key=lambda row: row.name)[:limit]

    async def assigned_across(self, org: str, subject: str) -> list[SubjectSource]:
        self.reads.append((org, "", subject))
        found = [
            row
            for row in self.rows.values()
            if (row.org, row.worker_subject) == (org, subject) and row.active
        ]
        return [
            SubjectSource(
                row.namespace,
                row.name,
                row.version,
                row.worker_history.config_json,
                row.source_id,
                row.access,
            )
            for row in sorted(found, key=lambda row: (row.namespace, row.name))
        ][:SUBJECT_SOURCES_MAX]

    async def read_states_of(
        self, org: str, sources: dict[tuple[str, str], str], **_: Any
    ) -> dict[tuple[str, str], Any]:
        self.state_reads.append(sources)
        return {key: self.states[key[1]] for key in sources if key[1] in self.states}

    async def get_source(self, org: str, namespace: str, name: str) -> KnowledgeSource | None:
        row = self.rows.get(name)
        return row if row and (row.org, row.namespace) == (org, namespace) and row.active else None

    async def list_sources(self, org: str, namespace: str) -> list[KnowledgeSource]:
        return [row for row in self.rows.values() if row.active]

    async def read_states(
        self, org: str, namespace: str, names: dict[str, str], **_: Any
    ) -> dict[str, Any]:
        return {name: self.states[name] for name in names if name in self.states}

    async def read_states_across(
        self, sources: dict[tuple[str, str, str], str], **_: Any
    ) -> dict[tuple[str, str, str], Any]:
        return {key: self.states[key[2]] for key in sources if key[2] in self.states}

    async def write_state(
        self,
        org: str,
        namespace: str,
        name: str,
        *,
        source_id: str,
        state_value: str,
        detail: dict[str, Any],
    ) -> None:
        self.state_writes += 1
        self.states[name] = {"state_value": state_value, "detail": json.dumps(detail)}

    async def turn_holder(self, lease_name: str) -> leases.HolderRow | None:
        held = self.leases.get(lease_name)
        if held is None:
            return None
        holder, taken, ttl = held
        return leases.HolderRow(holder, taken, taken + timedelta(seconds=ttl) < self.now)

    async def release_turn(self, lease_name: str, holder: str) -> None:
        if self.leases.get(lease_name, ("",))[0] == holder:
            del self.leases[lease_name]

    # No document is stored unless the test has a `library`.
    async def count_assigned_copies(self, org: str, namespace: str, source_id: str) -> int:
        return 0

    async def assigned_copies(
        self, org: str, namespace: str, source_id: str, after: str, limit: int
    ) -> list[str]:
        return []

    async def queue(self, item: Any, *, pending: bool, ch: Any = None) -> None:
        self.queued.append((item, pending))

    async def directory_row(self, org: str, namespace: str) -> Any:
        from server.knowledge.store.sources import DirectoryRow

        return DirectoryRow(inactive=False, claimed_at_signup=False)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    fake = _World()
    FakeLeases.install(monkeypatch)  # source claims in memory, wherever the world is used

    class Lease:
        def __init__(self, name: str, *, ttl_s: float, holder: str, **_: Any) -> None:
            self.name, self.ttl_s, self.holder = name, ttl_s, holder

        async def attempt(self) -> bool:
            held = await fake.turn_holder(self.name)
            if held is not None and not held.stale:
                return False
            fake.leases[self.name] = (self.holder, fake.now, self.ttl_s)
            return True

        async def release(self) -> None:
            await fake.release_turn(self.name, self.holder)

    @contextlib.asynccontextmanager
    async def lease(org: str, namespace: str, **_: Any) -> AsyncIterator[None]:
        yield

    async def retiring(src: KnowledgeSource) -> bool:
        return src.source_id in fake.retiring

    async def held_by(name: str, holder: str, **_: Any) -> bool:
        held = await fake.turn_holder(name)
        return held is not None and not held.stale and held.holder == holder

    async def no_creator(org: str, subject: str, **_: Any) -> None:
        """No service account here reads through its creator's grants."""

    async def fleet_state(_ch: Any, migration: int) -> bool:
        return migration in fake.fleet

    monkeypatch.setattr(service_accounts, "inheriting_creator", no_creator)
    # Under `fleet_at` and its cached form alike.
    monkeypatch.setattr(machines, "fleet_state", fleet_state)
    monkeypatch.setattr(ratelimit, "get_limiter", lambda: fake.limiter)
    monkeypatch.setattr(turns, "store", fake)
    monkeypatch.setattr(source_ops, "store", fake)
    monkeypatch.setattr(turns.leases, "Lease", Lease)
    monkeypatch.setattr(turns.leases, "held_by", held_by)
    monkeypatch.setattr(cleanup, "store", fake)
    monkeypatch.setattr(retirement_queue, "write", fake.queue)
    monkeypatch.setattr(source_ops, "sources_lease", lease)
    monkeypatch.setattr(source_ops, "_retirement_pending", retiring)
    monkeypatch.setattr(turns, "utc_now", lambda: fake.now)
    monkeypatch.setattr(source_ops, "utc_now", lambda: fake.now)
    monkeypatch.setattr(settings, "knowledge_source_sync_max_pass_seconds", BOUND)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", INTERVAL)
    monkeypatch.setattr(settings, "knowledge_source_sync_full_interval_seconds", 86_400)
    return fake


def _worker(subject: str = WORKER, **fields: Any) -> Any:
    return principal("writer", subject=subject, namespaces=(HOME,), **fields)


def _claim(auth: Any = None, **changes: Any) -> Any:
    body = {"org": ORG, "readers": ["pages"], "profile_digests": [DIGEST], **changes}

    async def call() -> Any:
        with acting_as(_worker() if auth is None else auth):
            return await turns.handle_knowledge_source_worker_claim(
                KnowledgeSourceWorkerClaimInput(**body)
            )

    return asyncio.run(call())


def _commit(
    claim: str, seq: int = 1, *, auth: Any = None, name: str = "notes", **fields: Any
) -> Any:
    body = {"org": ORG, "namespace": HOME, "name": name, "claim": claim, "seq": seq, **fields}

    async def call() -> Any:
        with acting_as(_worker() if auth is None else auth):
            return await turns.handle_knowledge_source_worker_commit(
                KnowledgeSourceWorkerCommitInput(**body)
            )

    return asyncio.run(call())


def _lost(claim: str, seq: int = 1, **fields: Any) -> None:
    with pytest.raises(LoomServerError) as refused:
        _commit(claim, seq, **fields)
    assert (refused.value.status_code, refused.value.to_detail()["code"]) == (409, "CLAIM_LOST")


def _done(claim: str, seq: int = 1, **fields: Any) -> Any:
    return _commit(claim, seq, done=True, **{"listing": "complete", **fields})


def _sync_now(**fields: Any) -> Any:
    async def call() -> Any:
        with acting_as(principal("writer", subject="wes", namespaces=(HOME,))):
            return await source_ops.handle_knowledge_source_sync_now(
                KnowledgeSourceSyncNowInput(org=ORG, namespace=HOME, name="notes", **fields)
            )

    return asyncio.run(call())


def test_another_subject_sees_no_source(world: _World) -> None:
    """Fails when a subject the source is not assigned to is offered its turn, or can
    commit to a turn whose claim it holds."""
    world.assign()
    other = _worker("sa:fleet:other")
    answer = _claim(other)
    assert (answer.status, answer.claim, answer.source) == ("none", "", None)
    assert answer.retry_after_s == INTERVAL and answer.attention == []
    # It read its own home, never the namespace the source lives in.
    assert world.reads == [(ORG, "fleet-other", "sa:fleet:other")]
    # A writer of the namespace who is not the worker subject, and the same subject
    # string in another org, are answered the same.
    assert _claim(principal("writer", subject="wes", namespaces=(HOME,))).status == "none"
    assert _claim(_worker(org="other-org")).status == "none"

    claim = _claim().claim
    assert _commit(claim).status == "ok"  # the sentinel: the worker's own commit lands
    writes = world.state_writes
    for stranger in (other, principal("admin", subject=HOST, namespaces=(HOME,))):
        with pytest.raises(LoomServerError) as refused:
            _commit(claim, 2, auth=stranger, checkpoint="theirs")
        assert refused.value.to_detail()["code"] == "CLAIM_LOST"
    assert world.state_writes == writes and world.detail()["checkpoint"] == ""


def _service(subject: str = SERVICE, **fields: Any) -> Any:
    """A service account that is no agent's, a writer of the two shared namespaces."""
    return principal("writer", subject=subject, namespaces=(DOCS, OPS), **fields)


def test_a_service_worker_claims_across_namespaces(world: _World) -> None:
    """Fails when a source in a second namespace is never claimed, another subject's
    source is, an agent's token claims outside its home, or a subject that is no
    agent's is offered a source by a namespace's key range."""
    world.assign("guide", namespace=DOCS, worker_subject=SERVICE)
    world.assign("manual", namespace=OPS, worker_subject=SERVICE)
    world.assign("theirs", namespace=DOCS, worker_subject="sa:wiki-sync")
    world.assign("notes")  # the agent's own, in its home
    # A row that names the agent outside its home: the op never writes one.
    world.assign("stray", namespace=DOCS)
    world.states["manual"] = {
        "state_value": "",
        "detail": json.dumps({"turn_ended_at": "2026-02-27T09:00:00+00:00"}),
    }
    world.states["guide"] = {
        "state_value": "",
        "detail": json.dumps({"turn_ended_at": "2026-02-28T09:00:00+00:00"}),
    }

    first, second = _claim(_service()), _claim(_service())
    # The turn that ended longest ago first, whichever namespace holds it.
    assert [(t.source.namespace, t.source.name) for t in (first, second)] == [
        (OPS, "manual"),
        (DOCS, "guide"),
    ]
    assert [item.id for item in first.source.items] == ["page-1", "page-2"]
    assert (first.source.reader, first.source.remaining_documents) == ("pages", 2000)
    assert _claim(_service()).status == "none"
    # Each poll read the org once by the caller's subject, and no namespace's range.
    assert world.reads == [(ORG, "", SERVICE)] * 3
    # The turn is the service worker's: its commit lands, and nobody else's does.
    at = {"namespace": OPS, "name": "manual"}
    assert _commit(first.claim, auth=_service(), **at).status == "ok"
    for stranger in (_worker(), _service("sa:wiki-sync")):
        with pytest.raises(LoomServerError) as refused:
            _commit(first.claim, 2, auth=stranger, **at)
        assert refused.value.to_detail()["code"] == "CLAIM_LOST"
    assert _done(first.claim, 2, auth=_service(), **at).next_due_s == INTERVAL

    # The agent reads its home and is offered its own source there, never the stray row.
    world.reads.clear()
    assert _claim().source.name == "notes"
    assert _claim().status == "none"
    assert world.reads == [(ORG, HOME, WORKER)] * 2
    # Another service subject is offered its own source and nothing else.
    theirs = _claim(_service("sa:wiki-sync"))
    assert (theirs.source.namespace, theirs.source.name) == (DOCS, "theirs")
    assert _claim(_service("sa:wiki-sync")).status == "none"


def test_a_service_worker_is_offered_no_source_its_token_cannot_write(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a claim starts a turn, or takes a turn lease, on a source in a
    namespace where the calling token does not hold the writer role, when such a source
    hides the caller's next due one, or when the role costs a read for each source."""
    world.assign("guide", namespace=DOCS, worker_subject=SERVICE)
    for name in ("manual", "runbook"):
        world.assign(name, namespace=OPS, worker_subject=SERVICE)
    world.assign("handbook", namespace="team-hr", worker_subject=SERVICE)
    # Only `guide` ran a turn, so every other source has been due longer.
    world.states["guide"] = {
        "state_value": "",
        "detail": json.dumps({"turn_ended_at": "2026-02-28T09:00:00+00:00"}),
    }
    rows: list[str] = []
    grant_reads: list[str] = []
    read_row = world.get_source

    async def get_source(org: str, namespace: str, name: str) -> KnowledgeSource | None:
        rows.append(name)
        return await read_row(org, namespace, name)

    async def grants_of(org: str, subject: str) -> grant_cache.GrantMap:
        grant_reads.append("every namespace")
        return grant_cache.GrantMap(ranks={})

    async def grant_on(org: str, namespace: str, subject: str) -> None:
        grant_reads.append(namespace)

    monkeypatch.setattr(world, "get_source", get_source)
    monkeypatch.setattr(grant_cache, "_read", grants_of)
    monkeypatch.setattr(authz, "grant_role_for", grant_on)
    at = {"namespace": DOCS, "name": "guide"}
    # A writer of one namespace, and one that only reads the others.
    writes_docs = principal("writer", subject=SERVICE, namespaces=(DOCS,))
    reads_the_rest = principal(
        subject=SERVICE,
        namespaces=(DOCS, OPS, "team-hr"),
        ns_roles=((DOCS, "writer"), (OPS, "viewer"), ("team-hr", "viewer")),
    )
    for token in (writes_docs, reads_the_rest):
        grant_cache.clear()
        turn = _claim(token)
        assert (turn.source.namespace, turn.source.name) == (DOCS, "guide")
        # No lease and no row read where the turn could not be committed, and the
        # caller's grants read once for the three sources passed over.
        assert list(world.leases) == [domain.turn_lease_name(ORG, DOCS, "guide")]
        assert (rows, grant_reads) == (["guide"], ["every namespace"])
        assert _done(turn.claim, auth=token, **at).next_due_s == INTERVAL
        # A later poll is answered the same: nothing until `guide` is due again.
        waiting = _claim(token)
        assert (waiting.status, waiting.retry_after_s, world.leases) == ("none", INTERVAL, {})
        world.tick(INTERVAL)
        rows.clear()
        grant_reads.clear()
    # The sentinel: a token that writes every namespace is offered the others first.
    everywhere = principal("writer", subject=SERVICE, namespaces=(DOCS, OPS, "team-hr"))
    assert [_claim(everywhere).source.name for _ in range(3)] == ["handbook", "manual", "runbook"]


def test_a_claim_offers_nothing_while_the_callers_role_cannot_be_resolved(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a claim across the org starts a turn or keeps a lease although the
    caller's grants could not be read, or when an agent's claim, which reads its own
    namespace, starts to depend on that read."""
    world.assign("guide", namespace=DOCS, worker_subject=SERVICE)
    world.assign("notes")

    async def unread(org: str, subject: str) -> grant_cache.GrantMap:
        raise ConnectionError("no grant row was read")

    monkeypatch.setattr(grant_cache, "_read", unread)
    with pytest.raises(LoomServerError) as refused:
        _claim(_service())
    assert refused.value.status_code == 503 and world.leases == {}
    assert _claim().source.name == "notes"


def test_a_source_rewritten_since_the_poll_read_it_starts_no_turn(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a turn starts on the registration the org-wide read answered although
    the row was changed, handed to another subject or removed before its turn lease."""
    row = world.assign("guide", namespace=DOCS, worker_subject=SERVICE)
    read = world.assigned_across

    def then(change: Any) -> None:
        async def stale(org: str, subject: str) -> list[SubjectSource]:
            found = await read(org, subject)
            change()
            return found

        monkeypatch.setattr(world, "assigned_across", stale)

    then(lambda: world.assign("guide", namespace=DOCS, worker_subject=SERVICE, generation=2))
    assert _claim(_service()).status == "none" and world.leases == {}
    then(lambda: world.assign("guide", namespace=DOCS, worker_subject="sa:wiki-sync"))
    assert _claim(_service()).status == "none" and world.leases == {}
    then(lambda: world.rows.update(guide=dataclasses.replace(world.rows["guide"], active=False)))
    assert _claim(_service()).status == "none" and world.leases == {}
    # The sentinel: the row as the read answered it starts its turn.
    world.write(row)
    monkeypatch.setattr(world, "assigned_across", read)
    assert _claim(_service()).source.name == "guide"


def test_a_person_named_as_worker_subject_claims_nothing(world: _World) -> None:
    """Fails when a token that is not a service account's own is answered a turn of a
    source that names its subject, or can commit to one."""
    pat = "pat@example.com"
    world.assign("guide", namespace=DOCS, worker_subject=pat)
    person = principal("admin", subject=pat, namespaces=(DOCS,), service_account=False)
    answer = _claim(person)
    assert (answer.status, answer.claim, answer.source) == ("none", "", None)
    # The answer is the one a subject with no source gets, and nothing was read for it.
    assert answer == _claim(_service("sa:nobody"))
    assert world.reads == [(ORG, "", "sa:nobody")] and world.leases == {}
    # A service account of the same name is the worker subject the row names.
    claim = _claim(_service(pat)).claim
    assert claim
    writes = world.state_writes
    with pytest.raises(LoomServerError) as refused:
        _commit(claim, auth=person, namespace=DOCS, name="guide")
    assert refused.value.to_detail()["code"] == "CLAIM_LOST"
    assert world.state_writes == writes


class _Statements:
    """A client that records each statement and answers no row."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.sent.append((sql, params or {}))
        return []


def test_the_org_wide_claim_is_one_statement_and_one_state_read(world: _World) -> None:
    """Fails when the poll of a subject with no namespace of its own reads a namespace
    at a time, reads a source's items, or is not bound to the caller's subject."""
    names = [f"s{n:02d}" for n in range(12)]
    for n, name in enumerate(names):
        world.assign(name, namespace=f"team-{n % 4}", worker_subject=SERVICE, paused=True)
    assert _claim(_service()).status == "none"
    # Twelve sources in four namespaces: one registry read and one state read.
    assert world.reads == [(ORG, "", SERVICE)]
    assert [sorted(name for _ns, name in asked) for asked in world.state_reads] == [names]

    # The statements themselves: each is one read on the org's key prefix.
    ch = _Statements()
    asyncio.run(source_store.assigned_across(ORG, SERVICE, ch=ch))
    asyncio.run(
        source_store.read_states_of(ORG, {(DOCS, "guide"): "g", (OPS, "manual"): "m"}, ch=ch)
    )
    (registry, bound), (states, keys) = ch.sent
    assert " FROM loom.knowledge_sources FINAL WHERE org = {org:String} AND active " in registry
    assert "worker_subject = {subject:String} AND worker_subject != ''" in registry
    assert registry.endswith(f"ORDER BY namespace, name LIMIT {SUBJECT_SOURCES_MAX}")
    assert bound == {"org": ORG, "subject": SERVICE} and SUBJECT_SOURCES_MAX == 2000
    # Narrow: the key, the version, the registration, the id and who reads its copies,
    # never the items or a credential.
    selected = registry.split(" FROM ")[0].removeprefix("SELECT ").split(", ")
    assert selected == [
        "namespace",
        "name",
        "version",
        "config_json",
        "toString(source_id) AS source_id",
        "access",
    ]
    assert " FROM loom.code_index_state FINAL WHERE org = {org:String} " in states
    assert "(namespace, state_key) IN {keys:Array(Tuple(String, String))}" in states
    assert keys == {
        "org": ORG,
        "keys": [(DOCS, "knowledge_source:guide"), (OPS, "knowledge_source:manual")],
    }
    # No source, no state read.
    asyncio.run(source_store.read_states_of(ORG, {}, ch=ch))
    assert len(ch.sent) == 2


def test_an_empty_worker_subject_claims_nothing(world: _World) -> None:
    """Fails when a row whose `worker_subject` a build without the column emptied is
    offered to a caller with no subject, or takes that caller's commit."""
    row = world.assign()
    claim = _claim().claim
    world.rows["notes"] = dataclasses.replace(row, worker_subject="")
    nobody = _worker("")
    assert _claim(nobody).status == "none"
    assert world.reads[-1][2] == WORKER  # the caller with no subject read nothing
    writes = world.state_writes
    with pytest.raises(LoomServerError) as refused:
        _commit(claim, auth=nobody)
    assert refused.value.to_detail()["code"] == "CLAIM_LOST"
    _lost(claim)  # and the subject it once named is no longer its worker
    assert world.state_writes == writes


def test_a_call_with_no_auth_context_or_an_acting_for_token_claims_nothing(world: _World) -> None:
    """Fails when a call that is not a service account calling as itself opens or
    commits a turn of the subject's source."""
    world.assign()
    callers = [
        None,
        _worker(impersonated_by="sa:gateway"),
        _worker(read_user_id="pat"),
        _worker(reads_as_creator=True, creator="pat@example.com"),
        _worker(service_account=False),
    ]

    async def claim_as(auth: Any) -> Any:
        with acting_as(auth):
            return await turns.handle_knowledge_source_worker_claim(
                KnowledgeSourceWorkerClaimInput(
                    org=ORG, readers=["pages"], profile_digests=[DIGEST]
                )
            )

    for auth in callers:
        answer = asyncio.run(claim_as(auth))
        assert (answer.status, answer.claim) == ("none", ""), auth
    assert world.reads == [] and world.leases == {}

    claim = _claim().claim
    assert _commit(claim).status == "ok"
    writes = world.state_writes

    async def commit_as(auth: Any) -> Any:
        with acting_as(auth):
            return await turns.handle_knowledge_source_worker_commit(
                KnowledgeSourceWorkerCommitInput(
                    org=ORG, namespace=HOME, name="notes", claim=claim, seq=2
                )
            )

    for auth in callers:
        with pytest.raises(LoomServerError) as refused:
            asyncio.run(commit_as(auth))
        assert refused.value.to_detail()["code"] == "CLAIM_LOST", auth
    assert world.state_writes == writes
    # An agent's own token is the worker beside an account host: it is not refused.
    assert _commit(claim, 2, auth=_worker(agent_principal="scout")).status == "ok"


def test_one_turn_per_source(world: _World) -> None:
    """Fails when two claims of one source both answer `claimed`."""
    world.assign()
    first, second = _claim(), _claim()
    assert first.status == "claimed" and first.turn_ends_in_s == BOUND
    assert (second.status, second.claim, second.source) == ("none", "", None)
    source = first.source
    assert (source.namespace, source.name, source.reader, source.ref) == (
        HOME,
        "notes",
        "pages",
        "notes-1",
    )
    assert [item.id for item in source.items] == ["page-1", "page-2"]
    assert (source.full, source.checkpoint, source.remaining_documents) == (True, "", 2000)
    # The turn's last commit frees the source for its next turn, when that is due.
    assert _done(first.claim).next_due_s == INTERVAL
    assert _claim().status == "none"
    world.tick(INTERVAL)
    assert _claim().status == "claimed"


def test_a_call_that_proves_a_turn_books_its_ledger_row_to_the_source(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a claim that starts a turn, or a commit that proves one (through its
    lease, or as the turn its state records as ended), writes a ledger row that names no
    source, or when a call that proves none names one."""
    src = world.assign()
    rows: list[AgentEvent] = []
    monkeypatch.setattr(ledger, "get_emitter", lambda: SimpleNamespace(emit=rows.append))

    def booked(op_name: str, handler: Any, body: Any) -> tuple[Any, str | None]:
        """The handler's answer (or refusal) and the source its ledger row names, the row
        written after it in its task, as the transport writes it."""

        async def call() -> Any:
            with acting_as(_worker()):
                try:
                    return await handler(body)
                except LoomServerError as refused:
                    return refused
                finally:
                    ledger.emit_agent_event(
                        op_name=op_name,
                        identity={
                            "org": ORG,
                            "namespace": HOME,
                            "agent": "scout",
                            "user_id": "-",
                            "session_id": "-",
                        },
                        request_id="req-1",
                        latency_ms=1,
                        success=True,
                        error_code="",
                    )

        answer = asyncio.run(call())
        return answer, rows.pop().args.get("source_id")

    def claim() -> tuple[Any, str | None]:
        return booked(
            "knowledge.source.worker.claim",
            turns.handle_knowledge_source_worker_claim,
            KnowledgeSourceWorkerClaimInput(org=ORG, readers=["pages"], profile_digests=[DIGEST]),
        )

    def commit(seq: int, **fields: Any) -> tuple[Any, str | None]:
        body = {"org": ORG, "namespace": HOME, "name": "notes", "claim": claimed.claim}
        return booked(
            "knowledge.source.worker.commit",
            turns.handle_knowledge_source_worker_commit,
            KnowledgeSourceWorkerCommitInput(**{**body, "seq": seq, **fields}),
        )

    claimed, source = claim()
    assert (claimed.status, source) == ("claimed", src.source_id)
    busy, source = claim()
    assert (busy.status, source) == ("none", None)
    first, source = commit(1)
    assert (first.status, source) == ("ok", src.source_id)
    ended, source = commit(2, done=True, listing="complete")
    assert (ended.status, source) == ("ok", src.source_id)
    # Its lease released, the ended turn is proved by its state.
    replayed, source = commit(2, done=True, listing="complete")
    assert (replayed.status, world.leases, source) == ("ok", {}, src.source_id)
    lost, source = commit(1, claim=claimed.claim[::-1])
    assert (lost.to_detail()["code"], source) == ("CLAIM_LOST", None)


@pytest.mark.copy_stamps
def test_a_turns_last_commit_drops_the_stamps_this_process_kept_of_the_namespace(
    world: _World,
) -> None:
    """Fails when the process that took a turn's last commit goes on answering from the
    stamp and the source state it read before, so the verified source's copies stay
    withheld there and its coverage reads it as not syncing for the caches' life, when
    a commit that does not end the turn drops them, or when the commit drops another
    namespace's or another org's."""
    from server.knowledge.app import copy_freshness, coverage_sources

    source = world.assign()
    old = copy_freshness.SourceStamp(source.source_id, START - timedelta(days=2))
    kept = [(ORG, HOME), (ORG, DOCS), ("another-org", HOME)]
    for key in kept:
        copy_freshness._cache.put(key, (old,))
        coverage_sources._cache.put(key, ())
    claim = _claim().claim

    def held() -> list[tuple[Any, Any]]:
        return [(copy_freshness._cache.get(key), coverage_sources._cache.get(key)) for key in kept]

    assert _commit(claim, 1, checkpoint="page-1").status == "ok"
    assert held() == [((old,), ())] * 3

    assert _done(claim, 2).status == "ok"
    assert held() == [(None, None), ((old,), ()), ((old,), ())]


def test_a_busy_source_does_not_hide_another_due_source(world: _World) -> None:
    """Fails when a source whose turn is held makes the claim answer `none` although
    another source of the caller is due, or the longest-waiting source is not first."""
    world.assign("alpha")
    world.assign("beta")
    world.states["alpha"] = {
        "state_value": "",
        "detail": json.dumps({"turn_ended_at": "2026-02-28T09:00:00+00:00"}),
    }
    world.states["beta"] = {
        "state_value": "",
        "detail": json.dumps({"turn_ended_at": "2026-02-27T09:00:00+00:00"}),
    }
    assert [_claim().source.name, _claim().source.name] == ["beta", "alpha"]
    assert _claim().status == "none"
    # A source of a reader or a profile the caller did not list is not offered.
    world.assign("gamma", reader="tickets")
    world.assign("delta", profile_digest="cd" * 32)
    assert _claim().status == "none"
    assert _claim(readers=["pages", "tickets"]).source.name == "gamma"
    assert _claim(profile_digests=[DIGEST, "cd" * 32]).source.name == "delta"
    world.assign("paused", paused=True)
    assert _claim().status == "none"


def test_a_claim_answers_from_the_state_read_under_its_lease(world: _World) -> None:
    """Fails when a claim that read a source as due, and won its lease only after
    another replica of the worker ended the source's turn, starts a turn from what it
    read before: on a source that is no longer due, or with the cursor of the turn
    before."""
    read_states = world.read_states

    def ends_after_the_next_read(claim: str, **last: Any) -> None:
        """The other replica's last commit lands between the next claim's read of the
        states and its try at the lease."""
        sent: list[bool] = []

        async def read(
            org: str, namespace: str, names: dict[str, str], **kw: Any
        ) -> dict[str, Any]:
            found = await read_states(org, namespace, names, **kw)
            if not sent:
                sent.append(True)
                await turns.handle_knowledge_source_worker_commit(
                    KnowledgeSourceWorkerCommitInput(
                        org=ORG, namespace=HOME, name="notes", claim=claim, seq=2, done=True, **last
                    )
                )
            return found

        world.read_states = read  # type: ignore[method-assign]

    world.assign()
    held = _claim().claim
    _commit(held, 1, checkpoint="page-1")
    # A turn that ended complete: the source is not due, and the lease is given back.
    ends_after_the_next_read(held, listing="complete", checkpoint="page-2")
    waiting = _claim()
    assert (waiting.status, waiting.claim, world.leases) == ("none", "", {})
    assert waiting.retry_after_s == INTERVAL
    # A turn that ended part-way is due at once: the next turn has its cursor.
    world.tick(INTERVAL)
    held = _claim().claim
    ends_after_the_next_read(held, listing="partial", checkpoint="page-3")
    following = _claim()
    assert (following.status, following.source.checkpoint) == ("claimed", "page-3")
    # A turn that ended waiting for a person starts no other, and the claim says so.
    ends_after_the_next_read(following.claim, listing="partial", error="mapping_changed")
    blocked = _claim()
    assert (blocked.status, world.leases) == ("none", {})
    assert [(a.name, a.status) for a in blocked.attention] == [("notes", "blocked")]


def test_a_claim_that_fails_or_is_cancelled_keeps_no_lease(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a claim whose lease row landed, and which then failed or was
    cancelled, leaves the row: nobody was told the claim, and the source would be
    unclaimable for the turn's whole bound."""
    world.assign()
    attempt = turns.leases.Lease.attempt
    for stopped, raised in (
        (asyncio.CancelledError(), asyncio.CancelledError),
        (OSError("the lease store did not answer"), LoomServerError),
    ):

        async def lands_then_stops(self: Any, stopped: BaseException = stopped) -> bool:
            assert await attempt(self)
            raise stopped

        with monkeypatch.context() as patched:
            patched.setattr(turns.leases.Lease, "attempt", lands_then_stops)
            with pytest.raises(raised):
                _claim()
        assert world.leases == {}
    # The read under the lease that fails or is cancelled gives the lease back too.
    read_states = world.read_states
    for stopped in (asyncio.CancelledError(), OSError("the state read did not answer")):
        reads: list[dict[str, str]] = []

        async def stops_under_the_lease(
            org: str,
            namespace: str,
            names: dict[str, str],
            stopped: BaseException = stopped,
            reads: list[dict[str, str]] = reads,
            **kw: Any,
        ) -> dict[str, Any]:
            reads.append(names)
            if len(reads) == 2:
                raise stopped
            return await read_states(org, namespace, names, **kw)

        world.read_states = stops_under_the_lease  # type: ignore[method-assign]
        with pytest.raises(type(stopped)):
            _claim()
        assert world.leases == {} and len(reads) == 2
    world.read_states = read_states  # type: ignore[method-assign]
    assert _claim().status == "claimed"


def test_a_claim_whose_copy_count_fails_keeps_no_lease(world: _World) -> None:
    """Fails when a claim that took the lease, and whose count of the source's copies
    then failed or was cancelled, leaves the lease row: nobody was told the claim, and
    no turn would start on the source for the turn's whole bound."""
    world.assign()
    count = world.count_assigned_copies
    for stopped in (asyncio.CancelledError(), OSError("the count did not answer")):

        async def stops_under_the_lease(
            org: str, namespace: str, source_id: str, stopped: BaseException = stopped
        ) -> int:
            assert world.leases  # the sentinel: the count runs with the lease taken
            raise stopped

        world.count_assigned_copies = stops_under_the_lease  # type: ignore[method-assign]
        with pytest.raises(type(stopped)):
            _claim()
        assert world.leases == {}
    world.count_assigned_copies = count  # type: ignore[method-assign]
    assert _claim().status == "claimed"


def test_a_claim_cancelled_while_it_gives_a_lease_back_keeps_no_lease(world: _World) -> None:
    """Fails when a claim that won the lease of a source no longer due, and was
    cancelled during the release, leaves the lease row: nobody was told the claim, and
    no turn would start on the source for the turn's whole bound."""
    world.assign()
    _done(_claim().claim)
    read_states, release_turn = world.read_states, world.release_turn
    reads: list[dict[str, str]] = []

    async def read_before_the_turn_ended(
        org: str, namespace: str, names: dict[str, str], **kw: Any
    ) -> dict[str, Any]:
        """The claim's first read predates the last commit of the turn before; the read
        under the lease shows it."""
        reads.append(names)
        return {} if len(reads) == 1 else await read_states(org, namespace, names, **kw)

    async def cancelled_in_the_release() -> None:
        started, landed = asyncio.Event(), asyncio.Event()

        async def held_open(lease_name: str, holder: str) -> None:
            started.set()
            await landed.wait()
            await release_turn(lease_name, holder)

        world.release_turn = held_open  # type: ignore[method-assign]
        with acting_as(_worker()):
            call = asyncio.ensure_future(
                turns.handle_knowledge_source_worker_claim(
                    KnowledgeSourceWorkerClaimInput(
                        org=ORG, readers=["pages"], profile_digests=[DIGEST]
                    )
                )
            )
        await started.wait()
        assert world.leases
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        landed.set()
        assert await shielded.drain() == []

    world.read_states = read_before_the_turn_ended  # type: ignore[method-assign]
    asyncio.run(cancelled_in_the_release())
    assert world.leases == {} and len(reads) == 2


def test_the_lease_row_the_log_and_the_audit_row_hold_no_claim(
    world: _World, caplog: pytest.LogCaptureFixture
) -> None:
    """Fails when the claim, a bearer secret of the turn, is written to the lease row,
    the sync state, a log line or the audit row."""
    world.assign()
    with caplog.at_level(logging.DEBUG):
        claim = _claim().claim
        body = {"org": ORG, "namespace": HOME, "name": "notes", "claim": claim, "seq": 1}
        answer = _commit(claim, checkpoint="cursor-1", counts={"listed": 3})
        _lost(claim.replace("w1.", "w1.9"), 2)
        _done(claim, 2, checkpoint="cursor-2")
    form, version, nonce = claim.split(".")
    assert form == "w1" and int(version) == world.rows["notes"].version and len(nonce) == 43
    kept = json.dumps([world.leases, world.states, caplog.text], default=str)
    assert claim not in kept and nonce not in kept
    op = OPERATIONS_BY_NAME["knowledge.source.worker.commit"]
    with acting_as(_worker()):
        subject = op.audit_subject(
            KnowledgeSourceWorkerCommitInput(**body, checkpoint="cursor-1", done=True),
            answer.model_dump(),
        )
    assert subject == {
        "org": ORG,
        "namespace": HOME,
        "name": "notes",
        "source_id": world.rows["notes"].source_id,
        "worker_subject": WORKER,
        "done": True,
        "listing": "partial",
        "error": "",
        "counts": dict.fromkeys(
            (
                "listed",
                "uploaded",
                "unchanged",
                "too_large",
                "failed",
                "over_cap",
                "over_cap_moved",
                "over_budget",
                "absent",
                "access_missing",
                "withheld_n1",
                "fields_dropped",
                "redactions_domain",
                "redactions_mask",
                "redactions_drop",
                "profile_refused",
            ),
            0,
        ),
        "retired": 0,
        "absent_held": 0,
    }
    assert nonce not in json.dumps(subject) and "cursor-1" not in json.dumps(subject)
    # Neither op's answer is cached, a validation error echoes no input, and no
    # diagnostic keeps what a claim was answered with.
    claim_op = OPERATIONS_BY_NAME["knowledge.source.worker.claim"]
    assert claim_op.retains_no_payload and not claim_op.idempotent and not op.idempotent
    # A claim names no namespace; a commit names one, which the transport gates first.
    assert (claim_op.row_scoped, op.row_scoped, op.audit, claim_op.audit) == (
        True,
        False,
        True,
        False,
    )
    assert "namespace" in op.input_model.model_fields
    assert "namespace" not in claim_op.input_model.model_fields
    for model in (claim_op.input_model, op.input_model):
        assert model.model_config.get("hide_input_in_errors") is True


def test_any_rewrite_of_the_source_row_ends_the_turn(world: _World) -> None:
    """Fails when a commit lands after the source's registration was rewritten: changed,
    paused, removed or written again unchanged by another build."""
    row = world.assign()
    rewrites = [
        lambda: world.assign(generation=2),
        lambda: world.assign(paused=True),
        lambda: world.write(dataclasses.replace(world.rows["notes"], active=False)),
        lambda: world.write(world.rows["notes"]),
        lambda: world.write(
            dataclasses.replace(world.rows["notes"], worker_subject="sa:fleet:other")
        ),
    ]
    for rewrite in rewrites:
        world.write(row)
        world.leases.clear()
        claim = _claim().claim
        assert _commit(claim, checkpoint="before").status == "ok"  # the sentinel write
        writes = world.state_writes
        rewrite()
        _lost(claim, 2, checkpoint="after")
        # The refused commit gave the turn's lease up, after a removal too: the source's
        # retirement and its next turn do not wait for the bound.
        assert world.leases == {}
        _lost(claim, 3, done=True, listing="complete")
        assert world.state_writes == writes and world.detail()["checkpoint"] == "before"
    # A rewrite that left the row active also gave the turn's lease up.
    world.write(row)
    world.leases.clear()
    claim = _claim().claim
    world.assign(generation=3)
    _lost(claim)
    assert world.leases == {}
    # A claim that names another version, or is no claim, proves nothing.
    claim = _claim().claim
    for forged in ("", "w1", "w2.1.x", f"w1.{world.rows['notes'].version}.forged", "w1.x.y"):
        _lost(forged)
    assert _commit(claim).status == "ok"


def test_a_turn_ends_at_its_bound(world: _World) -> None:
    """Fails when a commit lands after the turn's bound, or an unreadable lease row is
    read as a held one."""
    world.assign()
    claim = _claim().claim
    world.tick(BOUND)
    assert _commit(claim, checkpoint="in time").status == "ok"  # the sentinel write
    writes = world.state_writes
    world.tick(1)
    _lost(claim, 2, checkpoint="late")
    _lost(claim, 3, done=True, listing="complete")
    assert world.state_writes == writes and world.detail()["checkpoint"] == "in time"
    # The source is claimable again, and the old claim stays lost beside the new turn.
    again = _claim()
    assert again.status == "claimed" and again.source.checkpoint == "in time"
    _lost(claim, 4)

    async def unreadable(lease_name: str) -> None:
        raise OSError("keeper did not answer")

    world.turn_holder = unreadable  # type: ignore[method-assign]
    _lost(again.claim)
    assert world.state_writes == writes


def test_a_replayed_commit_changes_nothing(world: _World) -> None:
    """Fails when a commit sent twice writes twice or answers anything but `ok`."""
    world.assign()
    claim = _claim().claim
    first = _commit(claim, 1, checkpoint="a", counts={"listed": 5})
    before, writes = world.detail(), world.state_writes
    again = _commit(claim, 1, checkpoint="a", counts={"listed": 5})
    assert (first.status, again.status) == ("ok", "ok")
    assert world.detail() == before and world.state_writes == writes
    assert before["counts"]["listed"] == 5 and before["turn_seq"] == 1


def test_a_replayed_done_commit_changes_no_backoff(world: _World) -> None:
    """Fails when a retried last commit counts the turn's failure twice, moves its
    back-off, or is refused because its lease was released."""
    world.assign()
    claim = _claim().claim
    first = _done(claim, 2, listing="partial", error="timeout")
    before, writes = world.detail(), world.state_writes
    assert (before["failures"], before["status"], world.leases) == (1, "failed", {})
    world.tick(30)
    again = _done(claim, 2, listing="partial", error="timeout")
    assert (first.status, again.status) == ("ok", "ok")
    assert world.detail() == before and world.state_writes == writes
    # The retry is told when the next turn is due, as the first answer was.
    assert (first.next_due_s, again.next_due_s) == (2 * INTERVAL, 2 * INTERVAL - 30)
    # A turn that did not end is not answered from the state: its lease decides.
    world.tick(INTERVAL * 2)
    open_claim = _claim().claim
    _commit(open_claim, 1)
    world.tick(BOUND + 1)
    _lost(open_claim, 1, done=True, listing="complete")


def test_a_replayed_older_commit_does_not_move_the_checkpoint_back(world: _World) -> None:
    """Fails when a commit that arrives after a later one of its turn overwrites the
    later one's checkpoint or counts."""
    world.assign()
    claim = _claim().claim
    _commit(claim, 1, checkpoint="page-1")
    _commit(claim, 3, checkpoint="page-3", counts={"listed": 30})
    writes = world.state_writes
    assert _commit(claim, 2, checkpoint="page-2", counts={"listed": 20}).status == "ok"
    detail = world.detail()
    assert (detail["checkpoint"], detail["turn_seq"], detail["counts"]["listed"]) == (
        "page-3",
        3,
        30,
    )
    assert world.state_writes == writes
    # The next turn starts its own count, and is handed the cursor the last one stored.
    _done(claim, 4, listing="partial", checkpoint="page-4")
    following = _claim()
    assert following.source.checkpoint == "page-4"
    assert _commit(following.claim, 1, checkpoint="page-5").status == "ok"
    assert world.detail()["checkpoint"] == "page-5"
    # A changed registration starts over: the cursor was another item list's.
    _done(following.claim, 2, listing="partial", checkpoint="page-6")
    world.assign(generation=2)
    fresh = _claim().source
    assert (fresh.checkpoint, fresh.full) == ("", True)


def test_a_request_made_during_the_turn_survives_it(world: _World) -> None:
    """Fails when a turn's last commit clears a sync request made after its claim, so
    the request starts no turn."""
    world.assign()
    claim = _claim().claim
    world.tick(5)
    _sync_now()
    asked = world.detail()["requested_at"]
    world.tick(5)
    _done(claim)
    assert world.detail()["requested_at"] == asked
    # The request is due at once, and the turn it starts answers it.
    following = _claim()
    assert following.status == "claimed"
    _done(following.claim)
    assert "requested_at" not in world.detail()
    assert _claim().status == "none"


def test_a_failed_turn_waits_for_its_backoff(world: _World) -> None:
    """Fails when a source whose turn failed is offered again before `not_before`, or
    the claim's wait does not name the earliest due time."""
    world.assign()
    _done(_claim().claim, listing="partial", error="upstream_unavailable")
    detail = world.detail()
    assert detail["not_before"] == (START + timedelta(seconds=2 * INTERVAL)).isoformat()
    world.tick(INTERVAL + 1)
    waiting = _claim()
    # Capped at the sync interval, and never below 15 s.
    assert (waiting.status, waiting.retry_after_s) == ("none", INTERVAL - 1)
    world.tick(INTERVAL - 10)
    assert _claim().retry_after_s == 15
    world.tick(9)
    assert _claim().status == "claimed"


def test_a_blocked_source_is_not_claimed_until_the_row_changes_or_a_request_is_set(
    world: _World,
) -> None:
    """Fails when a source a person must fix is offered by itself, when a request offers
    it more than once, or when the claim does not report it."""
    for error, status, reason in (
        ("mapping_changed", "blocked", "mapping_changed"),
        ("reconnect_required", "needs_reconnect", ""),
    ):
        world.states.clear()
        world.assign()
        _done(_claim().claim, listing="partial", error=error)
        world.tick(7 * 86_400)
        waiting = _claim()
        assert waiting.status == "none" and waiting.retry_after_s == INTERVAL
        assert [a.model_dump() for a in waiting.attention] == [
            {"namespace": HOME, "name": "notes", "status": status, "reason": reason}
        ]
        # A request offers it once: the turn it starts ends the request.
        _sync_now()
        asked = _claim()
        assert asked.status == "claimed"
        _done(asked.claim, listing="partial", error=error)
        assert _claim().status == "none"
        # A new row version offers it again.
        world.assign(generation=2)
        assert _claim().status == "claimed"
        world.leases.clear()


def test_a_worker_commit_never_clears_revoked(world: _World) -> None:
    """Fails when anything but a new row version makes a source whose access the
    provider withdrew claimable, or a commit on that version overwrites the status."""
    row = world.assign()
    claim = _claim().claim
    _done(claim, listing="partial", error="access_revoked")
    before = world.detail()
    assert (before["status"], before["decided_version"]) == ("revoked", row.version)
    world.tick(30 * 86_400)
    _sync_now()
    waiting = _claim()
    assert waiting.status == "none" and waiting.attention[0].status == "revoked"
    # A turn held on that version by another claim cannot commit over it.
    forged = f"w1.{row.version}.forged"
    world.leases[domain.turn_lease_name(ORG, HOME, "notes")] = (
        turns._holder(forged),
        world.now,
        BOUND,
    )
    writes = world.state_writes
    _lost(forged, 1, done=True, listing="complete")
    assert world.state_writes == writes and world.detail()["status"] == "revoked"
    world.leases.clear()
    world.assign(generation=2)
    renewed = _claim()
    assert renewed.status == "claimed"
    _done(renewed.claim)
    assert world.detail()["status"] == "ok"


def test_the_claim_lists_upstream_disabled_once_every_process_takes_it(world: _World) -> None:
    """Fails when a claim lets a worker commit `upstream_disabled` while a live process
    of an older build, which refuses the code, may serve the commit, or never lets it
    once every process takes the code."""
    from server.core import ttl_cache

    world.assign()
    assert "upstream_disabled" not in _claim().server_features
    world.fleet.add(domain.UPSTREAM_DISABLED_MIGRATION)
    ttl_cache.clear_all()  # the fleet answer a process keeps
    assert _claim().server_features[-1] == "upstream_disabled"


def test_a_commit_naming_a_disabled_api_holds_the_source_until_a_request(world: _World) -> None:
    """Fails when a commit that names a disabled API loses the admin action or keeps its
    control characters, or the source is claimed again before a person asks for a
    sync."""
    world.fleet.add(domain.UPSTREAM_DISABLED_MIGRATION)
    world.assign()
    answer = _claim()
    assert "upstream_disabled" in answer.server_features
    action = "Turn the API on\x00 in the account console\n"
    _done(answer.claim, listing="partial", error="upstream_disabled", disabled_action=action)
    detail = world.detail()
    assert (detail["status"], detail["reason"]) == ("upstream_disabled", "upstream_disabled")
    off = detail["disabled"]
    assert (off["reason"], off["action"]) == (
        "upstream_disabled",
        "Turn the API on in the account console",
    )
    world.tick(30 * 86_400)
    waiting = _claim()
    assert waiting.status == "none" and waiting.attention[0].status == "upstream_disabled"
    _sync_now()
    again = _claim()
    assert again.status == "claimed"
    # No action named: the default; and any other ending clears the record.
    _done(again.claim, listing="partial", error="upstream_disabled")
    assert world.detail()["disabled"]["action"] == _vendor.DEFAULT_ACTION
    _sync_now()
    _done(_claim().claim)
    assert world.detail()["status"] == "ok" and "disabled" not in world.detail()
    with pytest.raises(pydantic.ValidationError):
        KnowledgeSourceWorkerCommitInput(
            org=ORG, namespace=HOME, name="notes", claim="c", seq=1, disabled_action="x" * 201
        )


def test_a_source_with_a_pending_retirement_is_not_claimed(world: _World) -> None:
    """Fails when a removal that queued its retirement entry before the row went
    inactive still hands out a turn."""
    row = world.assign()
    world.retiring.add(row.source_id)
    assert _claim().status == "none" and world.leases == {}
    world.retiring.clear()
    assert _claim().status == "claimed"


def test_sync_now_writes_one_request_for_an_assigned_source(world: _World) -> None:
    """Fails when a writer's sync request on an assigned source is refused, a second one
    overwrites the first, or a paused or removed source takes one."""
    world.assign()
    answer = _sync_now(full=True)
    assert (answer.name, answer.enabled) == ("notes", True)
    first = world.detail()
    # A whole second keeps its fraction: every request stamp has one shape.
    asked = START.isoformat(timespec="microseconds")
    assert (first["requested_at"], first["full"]) == (asked, True)
    world.tick(60)
    _sync_now()
    assert world.detail() == first and world.state_writes == 1
    # The worker's next claim starts the turn, and lists everything as asked.
    claimed = _claim()
    assert claimed.status == "claimed" and claimed.source.full
    # A paused source is refused by name, so its operator resumes it; a removed one is
    # not found.
    for gone, refusal in (
        (lambda: world.assign(paused=True), (409, "SOURCE_PAUSED")),
        (
            lambda: world.write(dataclasses.replace(world.rows["notes"], active=False)),
            (404, "SOURCE_NOT_FOUND"),
        ),
    ):
        gone()
        with pytest.raises(LoomServerError) as refused:
            _sync_now()
        assert (refused.value.status_code, refused.value.to_detail()["code"]) == refusal
    assert world.state_writes == 1


def test_list_and_inspect_show_every_viewer_the_turns_state(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a viewer of the namespace is not shown an assigned source's status,
    reason and next turn and how many copies its turn retired, or is shown the worker's
    cursor."""

    async def accepts(org: str, namespace: str) -> None:
        return None

    monkeypatch.setattr(source_ops, "place_refusal", accepts)
    src = world.assign()
    claim = _claim().claim
    for n in range(3):
        library.seed(src.source_id, f"gone-{n}")
    # Two commits of the turn retire three copies between them.
    gone = [{"document_id": f"gone-{n}", "kind": "gone"} for n in range(3)]
    assert _commit(claim, 1, observations=gone[:2]).retired == 2
    _done(
        claim,
        2,
        listing="partial",
        error="server_off",
        checkpoint="cursor-9",
        counts={"listed": 4, "uploaded": 1, "over_cap": 3},
        observations=gone[2:],
    )

    async def shown() -> tuple[Any, Any]:
        with acting_as(principal("viewer", subject="vera", namespaces=(HOME,))):
            listed = await source_ops.handle_knowledge_source_list(
                KnowledgeSourceListInput(org=ORG, namespace=HOME)
            )
            source_ops.source_access.prepare = _no_plan  # type: ignore[assignment]
            inspected = await source_ops.handle_knowledge_source_inspect(
                KnowledgeSourceInspectInput(org=ORG, namespace=HOME, name="notes")
            )
        return listed.sources[0], inspected

    async def _no_plan(org: str, namespaces: list[str]) -> Any:
        return SimpleNamespace(marked=False)

    original = source_ops.source_access.prepare
    try:
        for entry in asyncio.run(shown()):
            sync = entry.sync
            assert (sync.status, sync.reason, sync.last_synced_at) == (
                "blocked",
                "server_off",
                START.isoformat(),
            )
            assert (sync.next_due_at, sync.verified_at) == ("", "")
            assert (sync.documents_seen, sync.changed, sync.unconverted) == (4, 1, 3)
            assert sync.unconverted_reasons == {"over_cap": 3}
            assert sync.removed == 3
            assert entry.max_documents == 2000
            assert "cursor-9" not in entry.model_dump_json()
    finally:
        source_ops.source_access.prepare = original
    # The count is one turn's: the next turn's first commit starts it again.
    world.assign()
    assert _commit(_claim().claim).retired == 0
    assert world.detail()["retired"] == 0


def test_a_commit_refuses_what_is_not_a_commit(world: _World) -> None:
    """Fails when an oversized checkpoint, an unknown error code or a negative count is
    stored instead of refused."""
    world.assign()
    claim = _claim().claim
    assert _commit(claim).status == "ok"
    writes = world.state_writes
    for bad in (
        {"error": "over_budget"},
        {"error": "weird"},
        {"checkpoint": "é" * 2049},
    ):
        with pytest.raises(LoomServerError) as refused:
            _commit(claim, 2, **bad)
        assert refused.value.status_code == 422, bad
    for bad in ({"counts": {"listed": -1}}, {"checkpoint": "x" * 4097}, {"seq": 0}):
        with pytest.raises(pydantic.ValidationError) as invalid:
            _commit(claim, **{"seq": 2, **bad})
        assert claim not in str(invalid.value)
    assert world.state_writes == writes
    assert _commit(claim, 2, checkpoint="x" * 4096).status == "ok"


# What a sitemap worker reports of its reader on a turn's last commit.
_OPTIONS = {
    "sitemap_path": "/sitemap.xml",
    "max_pages": 1000,
    "delay_ms": 200,
    "path_tag_segments": 0,
    "follow_redirects": "same_origin",
    "markdown_alternate": {"mode": "suffix", "suffix": ".md", "root_document": "index.md"},
    "drop_leading_blockquote_prefix": True,
}
_COUNTS = {"markdown_stored": 3, "markdown_fallback": 1, "redirects_followed": 1}


def test_a_done_commit_stores_what_the_reader_reports(world: _World) -> None:
    """Fails when a turn's last commit does not store the reader's options and counts in
    the source's sync state, when a commit that is not the last stores them, when a
    commit without them drops what an earlier turn stored, or when a replayed commit
    changes them."""
    world.assign()
    claim = _claim().claim
    # A commit before the turn's end stores neither.
    _commit(claim, 1, reader_options=_OPTIONS, reader_stats=_COUNTS)
    assert not {"reader_options", "reader_stats"} & world.detail().keys()
    _done(claim, 2, reader_options=_OPTIONS, reader_stats=_COUNTS)
    stored = world.detail()
    assert (stored["reader_options"], stored["reader_stats"]) == (_OPTIONS, _COUNTS)
    # A replay of the turn's last commit with other values writes nothing.
    writes = world.state_writes
    _done(claim, 2, reader_options={"max_pages": 1}, reader_stats={})
    assert world.detail() == stored and world.state_writes == writes

    # A worker that sends neither, a build before them, keeps what the last turn sent; one
    # that counted nothing this turn sends an empty map, which replaces the last counts.
    world.tick(INTERVAL)
    _done(_claim().claim)
    assert (world.detail()["reader_options"], world.detail()["reader_stats"]) == (
        _OPTIONS,
        _COUNTS,
    )
    world.tick(INTERVAL)
    _done(_claim().claim, reader_options=_OPTIONS, reader_stats={})
    assert (world.detail()["reader_options"], world.detail()["reader_stats"]) == (_OPTIONS, {})


def test_a_turn_counts_what_its_field_profile_did_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when what a turn's field profile did is not counted as the difference
    between its commits, which carry the turn's totals, or a replayed commit counts it
    again; or when the mark of a changed profile goes with a full listing one of whose
    turns refused a document, the first of the two it spans included, or stays after a
    full listing claimed after it that refused none."""
    recorded: list[dict[str, Any]] = []
    monkeypatch.setattr(
        turns.metrics, "record_source_fields", lambda **counted: recorded.append(counted)
    )
    world.assign()
    mark = {"from": "cd" * 32, "at": (START - timedelta(hours=1)).isoformat()}
    world.states["notes"] = {"state_value": "", "detail": json.dumps({"profile_changed": mark})}
    claim = _claim().claim
    first = {"listed": 2, "uploaded": 1, "fields_dropped": 3, "redactions_mask": 1}
    _commit(claim, 1, counts=first)
    last = {**first, "listed": 4, "fields_dropped": 5, "redactions_mask": 2, "profile_refused": 1}
    _done(claim, 2, counts=last, listing="partial")
    _done(claim, 2, counts=last, listing="partial")
    assert recorded == [
        {"dropped": 3, "redactions": {"domain": 0, "mask": 1, "drop": 0}, "refused": 0},
        {"dropped": 2, "redactions": {"domain": 0, "mask": 1, "drop": 0}, "refused": 1},
    ]
    assert world.detail()["profile_changed"] == {**mark, "unsent": True}
    # The turn that goes on with the listing completes it and refuses none.
    _done(_claim().claim, counts={"listed": 2, "uploaded": 2})
    assert world.detail()["profile_changed"] == mark
    # A changed registration makes the next turn full.
    world.assign(generation=2)
    world.tick(60)
    _done(_claim().claim, counts={"listed": 4, "uploaded": 4, "fields_dropped": 8})
    assert "profile_changed" not in world.detail()
    assert recorded[-1]["dropped"] == 8


def test_only_a_changed_field_profile_marks_the_source(world: _World) -> None:
    """Fails when a source whose reader has no field profile is marked `profile_changed`
    once its profile digest changes, as a tool definition pinned again changes it, though
    no pass sends a document again; when a source's first commit, or a commit that names
    no digest, marks it; or when a changed field profile does not mark it from the digest
    its copies were made under, kept through a second change, until a full listing that
    reads through the latest completes."""
    world.assign()
    _done(_claim().claim, counts={"listed": 2, "uploaded": 2}, fields_digest="")
    assert world.detail()["fields_digest"] == ""
    repinned = "cd" * 32
    world.assign(profile_digest=repinned)
    claim = _claim(profile_digests=[repinned]).claim
    _commit(claim, 1, counts={"listed": 1})
    _commit(claim, 2, counts={"listed": 1}, fields_digest="")
    _done(claim, 3, counts={"listed": 2, "unchanged": 2}, fields_digest="")
    assert "profile_changed" not in world.detail()

    profiled, narrower = "ef" * 32, "12" * 32
    for at, fields in enumerate((profiled, narrower)):
        digest = f"{at:02d}" * 32
        world.assign(profile_digest=digest)
        world.tick(60)
        claim = _claim(profile_digests=[digest]).claim
        _commit(claim, 1, counts={"listed": 1}, fields_digest=fields)
        assert world.detail()["profile_changed"]["from"] == ""
        if fields == profiled:
            _done(claim, 2, counts={"listed": 1, "uploaded": 1}, listing="partial")
    _done(claim, 2, counts={"listed": 2, "uploaded": 2}, fields_digest=narrower)
    assert "profile_changed" not in world.detail()
    assert world.detail()["fields_digest"] == narrower


def _options_of(size: int) -> dict[str, Any]:
    """Reader options of `size` bytes as JSON, near 4,096: three maps of eight texts."""
    options = {group: {f"k{n}": "x" * 160 for n in range(8)} for group in ("a", "b", "c")}
    options["c"]["k7"] = "x" * (160 + size - len(json.dumps(options)))
    assert len(json.dumps(options)) == size
    return options


def test_reader_reports_past_their_bounds_are_refused(world: _World) -> None:
    """Fails when options over 4,096 bytes as JSON, more than 16 keys, a key that is no
    lower-case name, a value nested twice or a negative count is stored instead of
    refused, or when a refusal echoes what was sent."""
    world.assign()
    claim = _claim().claim
    writes = world.state_writes
    with pytest.raises(LoomServerError) as refused:
        _done(claim, reader_options=_options_of(4097))
    assert refused.value.status_code == 422
    assert refused.value.to_detail()["message"] == "reader_options: at most 4,096 bytes"
    for bad in (
        {"reader_options": {f"k{n}": n for n in range(17)}},
        {"reader_options": {"Max": 1}},
        {"reader_options": {"a": {"B": 1}}},
        {"reader_stats": {"a" * 41: 1}},
        {"reader_options": {"a": {"b": {"c": 1}}}},
        {"reader_options": {"a": -1}},
        {"reader_options": {"a": "x" * 201}},
        {"reader_stats": {"a": -1}},
        {"reader_stats": {f"k{n}": n for n in range(17)}},
    ):
        with pytest.raises(pydantic.ValidationError) as invalid:
            _done(claim, **bad)
        assert "x" * 201 not in str(invalid.value)
    assert world.state_writes == writes
    # At the bounds the commit lands.
    counts = {f"k{n}": n for n in range(16)}
    assert _done(claim, reader_options=_options_of(4096), reader_stats=counts).status == "ok"
    assert world.detail()["reader_options"] == _options_of(4096)


def test_list_and_inspect_show_the_reader_options_to_every_viewer(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a viewer of the namespace is not shown the options and counts the
    reader of an assigned source last reported, when a source no turn reported them for
    shows anything but None and no counts, or when a source that is not assigned to a
    worker subject shows options its state holds."""

    async def accepts(org: str, namespace: str) -> None:
        return None

    async def no_plan(org: str, namespaces: list[str]) -> Any:
        return SimpleNamespace(marked=False)

    monkeypatch.setattr(source_ops, "place_refusal", accepts)
    monkeypatch.setattr(source_ops.source_access, "prepare", no_plan)

    async def shown() -> list[Any]:
        with acting_as(principal("viewer", subject="vera", namespaces=(HOME,))):
            listed = await source_ops.handle_knowledge_source_list(
                KnowledgeSourceListInput(org=ORG, namespace=HOME)
            )
            inspected = await source_ops.handle_knowledge_source_inspect(
                KnowledgeSourceInspectInput(org=ORG, namespace=HOME, name="notes")
            )
        return [listed.sources[0], inspected]

    world.assign()
    for entry in asyncio.run(shown()):
        assert (entry.reader_options, entry.sync.reader_stats) == (None, {})
    _done(_claim().claim, reader_options=_OPTIONS, reader_stats=_COUNTS)
    for entry in asyncio.run(shown()):
        assert (entry.reader_options, entry.sync.reader_stats) == (_OPTIONS, _COUNTS)

    native = KnowledgeSource(ORG, HOME, "wiki", "notion", "33333333-2222-4333-8444-000000000001")
    detail = {"reader_options": _OPTIONS, "reader_stats": _COUNTS}
    assert source_ops._assignment(native, detail) == ({}, None)


def test_a_worker_poll_spends_no_knowledge_add_bucket() -> None:
    """Fails when a worker's polls or commits draw the namespace's knowledge.add bucket,
    or one org's fleet is held to three namespaces' worth of polls."""
    assert op_class_for("knowledge.source.worker.claim") == "source.worker.poll"
    assert op_class_for("knowledge.source.worker.commit") == "source.worker.write"
    assert op_class_for("knowledge.source.worker.stored") == "source.worker.poll"
    assert op_class_for("knowledge.source.worker.put") == "source.worker.write"
    assert DEFAULT_LIMITS["source.worker.poll"] == Limit(capacity=20, rate=2)
    assert DEFAULT_ORG_LIMITS["source.worker.poll"] == Limit(capacity=200, rate=40)
    assert DEFAULT_LIMITS["source.worker.write"] == Limit(capacity=40, rate=0.5)
    assert DEFAULT_ORG_LIMITS["source.worker.write"] == Limit(capacity=200, rate=20)
    limiter = Limiter(clock=lambda: 0.0)
    polls = [limiter.check(HOME, "knowledge.source.worker.claim").allowed for _ in range(25)]
    commits = [limiter.check(HOME, "knowledge.source.worker.commit").allowed for _ in range(45)]
    assert (sum(polls), sum(commits)) == (20, 40)
    assert sum(limiter.check(HOME, "knowledge.add").allowed for _ in range(12)) == 10


def test_calls_that_name_a_namespace_spend_no_workers_poll_slot(world: _World) -> None:
    """Fails when the poll slot of a worker subject that has no namespace of its own
    shares a bucket with a namespace: the class's other op names a namespace, and
    draws that namespace's bucket, whatever the name."""
    name = f"source-worker:{SERVICE}"
    stored = "knowledge.source.worker.stored"
    assert all(world.limiter.check(name, stored, org=ORG).allowed for _ in range(20))
    assert not world.limiter.check(name, stored, org=ORG).allowed
    assert _claim(_service()).status == "none"


def test_a_poll_slot_has_no_actor_share(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the slot of a subject with no namespace of its own is cut to the actor
    share: a slot is one caller's, so its poll draws the class's whole limit and no
    actor bucket, while an agent's poll on its home namespace keeps its actor bucket."""
    monkeypatch.setattr(settings, "ratelimit_actor_fraction", 0.5)
    limiter = world.limiter
    assert _claim(_service()).status == "none"
    assert limiter._actor_buckets == {}
    (slot,) = limiter._slot_buckets.values()
    assert (slot.capacity, slot.tokens) == (20, 19)
    assert _claim().status == "none"  # the sentinel: an agent's poll, on its home
    (actor,) = limiter._actor_buckets.values()
    assert actor.capacity == 10


def _tokens(limiter: Limiter) -> dict[tuple[str, ...], float]:
    """The tokens every bucket of `limiter` holds, by its tier and key."""
    tiers = {
        "namespace": limiter._ns_buckets,
        "slot": limiter._slot_buckets,
        "org": limiter._org_buckets,
        "actor": limiter._actor_buckets,
    }
    return {
        (tier, *key): bucket.tokens
        for tier, buckets in tiers.items()
        for key, bucket in buckets.items()
    }


def test_a_poll_past_the_burst_is_refused(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a worker's polls are served without drawing the `source.worker.poll`
    buckets: a claim names no namespace, so the transport's gate draws none for it."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.auth.jwt import mint_token
    from server.transport import http as http_mod

    limiter = world.limiter
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    token = mint_token(
        subject=WORKER,
        org=ORG,
        namespaces=[HOME],
        roles=[],
        ns_roles={HOME: "writer"},
        ttl_seconds=300,
        is_service_account=True,
    )
    world.assign()
    body = {"org": ORG, "readers": ["pages"], "profile_digests": [DIGEST]}
    client = TestClient(app)
    answers = [
        client.post(
            "/v1/knowledge.source.worker.claim",
            json=body,
            headers={"Authorization": f"Bearer {token}"},
        )
        for _ in range(21)
    ]
    assert [r.status_code for r in answers] == [200] * 20 + [429]
    assert answers[0].json()["status"] == "claimed"  # the sentinel: the polls ran
    refusal = answers[-1]
    assert refusal.json()["detail"]["code"] == "RATE_LIMITED"
    assert refusal.headers["Retry-After"] == str(refusal.json()["detail"]["retry_after_s"]) == "1"
    # The refused poll read nothing: the draw comes before the registry read.
    assert len(world.reads) == 20
    # The org's bucket is drawn once per poll, by the transport's early charge; the
    # refused one ran its handler, so it keeps its token.
    assert limiter._org_buckets[(ORG, "source.worker.poll")].tokens == pytest.approx(179)
    # The namespace's bucket is the caller's home, and no other class was drawn.
    assert not limiter.check(HOME, "knowledge.source.worker.claim", org=ORG).allowed
    assert sum(limiter.check(HOME, "knowledge.add", org=ORG).allowed for _ in range(12)) == 10
    # A caller that is no worker subject reads nothing and draws nothing: no bucket is
    # made for it, and each one holds the tokens it held.
    held = _tokens(limiter)
    person = principal("writer", subject="wes", namespaces=(HOME,), service_account=False)
    assert _claim(person).status == "none"
    assert len(world.reads) == 20 and _tokens(limiter) == held
    # A subject with no namespace of its own draws a slot of its own, which names no
    # namespace, and the org's bucket: the agent's empty bucket does not refuse it.
    assert _claim(_service()).status == "none"
    drawn = {key: tokens for key, tokens in _tokens(limiter).items() if key not in held}
    assert drawn == {("slot", ORG, "source-worker-poll", ORG, SERVICE, "source.worker.poll"): 19.0}
    assert world.reads[20:] == [(ORG, "", SERVICE)]
    # The bucket refills at two polls a second.
    world.tick(1)
    assert [_claim().status, _claim().status] == ["none", "none"]
    with pytest.raises(LoomServerError) as refused:
        _claim()
    assert (refused.value.status_code, refused.value.to_detail()["code"]) == (429, "RATE_LIMITED")


# -- uploads and removals inside a turn ----------------------------------------------


class _Embedder(CountsTokens):
    model_name = "fake"
    dim = 4

    def __init__(self) -> None:
        self.calls = 0
        # Run inside the embedding call, between the upsert's two guarded sections.
        self.during: Any = None

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        self.calls += 1
        if self.during is not None:
            self.during()
        return [[0.0] * self.dim for _ in texts]


class _Library:
    """The namespace's documents and chunks as the worker ops read and write them, the
    retirement queue and the audit rows a retirement writes."""

    def __init__(self, world: _World) -> None:
        self.world = world
        self.docs: dict[str, dict[str, Any]] = {}
        # Each live chunk set, by address and document version, and the document
        # revision its chunks record.
        self.chunked: set[tuple[str, int]] = set()
        self.chunk_revisions: dict[tuple[str, int], int] = {}
        self.writes = 0
        self.deletes: list[list[str]] = []
        self.audits: list[dict[str, Any]] = []
        self.stored_reads: list[tuple[str, str, int]] = []
        # Each read of the copies at named addresses: the source's id and the addresses.
        self.stored_at_reads: list[tuple[str, list[str]]] = []
        self.embedder = _Embedder()
        # Under the Postgres authority: the copies whose newest commit has not reached
        # ClickHouse yet (`_postgres`).
        self.owed: list[str] = []

    def copies(self, source_id: str) -> list[str]:
        prefix = assigned_prefix(source_id)
        return sorted(
            uri
            for uri, row in self.docs.items()
            if uri.startswith(prefix) and row["actor"] == domain.SYNC_WORKER_ACTOR
        )

    def seed(self, source_id: str, document_id: str, **fields: Any) -> str:
        """A searchable copy of `document_id`, as an earlier turn uploaded it."""
        uri = assigned_uri(source_id, document_id)
        row = documents_repo.build_document_row(
            prior=None,
            org=ORG,
            namespace=HOME,
            source_uri=uri,
            content=f"The text of {document_id[:40]}.",
            actor=domain.SYNC_WORKER_ACTOR,
            version=1,
            metadata=json.dumps(
                {"source_document_id": document_id, "source_revision": fields.pop("revision", "r1")}
            ),
            **fields,
        )
        self.docs[uri] = dict(row)
        self.chunked.add((uri, 1))
        return uri

    # -- the documents store ---------------------------------------------------------

    async def get_one(self, org: str, namespace: str, uri: str, **_: Any) -> Any:
        row = self.docs.get(uri)
        return None if row is None else documents_repo._hydrate(row)

    async def get_many(self, org: str, namespace: str, uris: list[str], **_: Any) -> list[Any]:
        return [documents_repo._hydrate(self.docs[uri]) for uri in uris if uri in self.docs]

    async def insert_one(self, row: Any, **_: Any) -> None:
        self.writes += 1
        self.docs[row["source_uri"]] = dict(row)

    async def insert_many(self, batch: Any, **_: Any) -> int:
        for row in batch:
            await self.insert_one(row)
        return len(batch)

    async def insert_chunks(self, batch: Any, *, ch: Any = None) -> int:
        self.writes += 1
        for r in batch:
            chunk_set = (str(r["source_uri"]), int(r["doc_version"]))
            self.chunked.add(chunk_set)
            self.chunk_revisions[chunk_set] = int(json.loads(r["chunk_metadata"])["revision"])
        return len(batch)

    async def bulk_delete(self, input: Any, **_: Any) -> None:
        self.deletes.append(list(input.source_uris))
        for uri in input.source_uris:
            self.docs.pop(uri, None)
        self.owed = [uri for uri in self.owed if uri not in input.source_uris]

    async def copies_owed(
        self, org: str, namespace: str, prefix: str, actor: str, after: str, limit: int, **_: Any
    ) -> list[str]:
        return sorted(uri for uri in self.owed if uri.startswith(prefix) and uri > after)[:limit]

    async def copies_owed_at(
        self, org: str, namespace: str, uris: list[str], actor: str
    ) -> list[str]:
        return sorted(uri for uri in self.owed if uri in uris)

    async def emit(self, event_type: str, **row: Any) -> None:
        self.audits.append({"event_type": event_type, **row})

    # -- the sources store's reads of the documents ------------------------------------

    async def count_assigned_copies(self, org: str, namespace: str, source_id: str) -> int:
        return len(self.copies(source_id))

    async def assigned_copies(
        self, org: str, namespace: str, source_id: str, after: str, limit: int
    ) -> list[str]:
        return [uri for uri in self.copies(source_id) if uri > after][:limit]

    async def assigned_held(
        self, org: str, namespace: str, source_id: str, uris: list[str]
    ) -> list[str]:
        return [uri for uri in self.copies(source_id) if uri in uris]

    async def assigned_stored(
        self, org: str, namespace: str, source_id: str, after: str, limit: int
    ) -> list[dict[str, Any]]:
        self.stored_reads.append((source_id, after, limit))
        page = await self.assigned_copies(org, namespace, source_id, after, limit)
        return [{"source_uri": uri, **self._shown(uri)} for uri in page]

    async def assigned_stored_at(
        self, org: str, namespace: str, source_id: str, uris: list[str]
    ) -> list[dict[str, Any]]:
        self.stored_at_reads.append((source_id, sorted(uris)))
        held = [uri for uri in self.copies(source_id) if uri in uris]
        return [{"source_uri": uri, **self._shown(uri)} for uri in held]

    async def document_at(self, org: str, namespace: str, uri: str) -> dict[str, Any] | None:
        row = self.docs.get(uri)
        return None if row is None else {"actor": row["actor"], **self._shown(uri)}

    def _shown(self, uri: str) -> dict[str, Any]:
        row = self.docs[uri]
        metadata = json.loads(row["metadata"])
        access = access_list.from_json(str(row.get("access_json") or ""))
        return {
            "access": access,
            "access_checked_at": access.checked_at,
            "document_id": metadata.get("source_document_id", ""),
            "source_revision": metadata.get("source_revision", ""),
            "content_sha256": row["content_sha256"],
            # As `has_live_chunks_sql` reads it: live chunks of the row's version or of
            # its revision, so a row written alone keeps its chunks.
            "searchable": any(
                at == uri
                and (
                    version == row["version"]
                    or self.chunk_revisions.get((at, version)) == row["revision"]
                )
                for at, version in self.chunked
            ),
        }


def _answering(answer: Any) -> Any:
    async def read(*args: Any, **kwargs: Any) -> Any:
        return answer

    return read


@pytest.fixture
def library(world: _World, monkeypatch: pytest.MonkeyPatch) -> _Library:
    fake = _Library(world)

    for name in (
        "count_assigned_copies",
        "assigned_copies",
        "assigned_held",
        "assigned_stored",
        "assigned_stored_at",
        "document_at",
    ):
        setattr(world, name, getattr(fake, name))
    monkeypatch.setattr(documents_repo, "get_one", fake.get_one)
    monkeypatch.setattr(documents_repo, "get_many_by_uris", fake.get_many)
    monkeypatch.setattr(documents_repo, "insert_one", fake.insert_one)
    monkeypatch.setattr(documents_repo, "insert_many", fake.insert_many)
    monkeypatch.setattr(knowledge_repo, "insert_chunks", fake.insert_chunks)
    for read, answer in (
        ("find_doc_by_content_sha256", None),
        ("count_active_for_doc", 0),
        ("count_matching_chunk_hashes", 0),
    ):
        monkeypatch.setattr(knowledge_repo, read, _answering(answer))
    monkeypatch.setattr(kh, "get_embedder", lambda: fake.embedder)
    monkeypatch.setattr(kh, "handle_knowledge_bulk_delete", fake.bulk_delete)
    monkeypatch.setattr(cleanup.audit, "emit", fake.emit)
    return fake


TEXT = "# Tide tables\n\nHigh water at the quay is two hours after the moon's transit."
LINK = "https://pages.example.com/tide-tables"


def _upload(document_id: str = "page-1", text: str = TEXT, **fields: Any) -> dict[str, Any]:
    return {
        "document_id": document_id,
        "revision": "r1",
        "text_sha256": hashlib.sha256(text.encode()).hexdigest(),
        "title": "Tide tables",
        "mime_type": "text/markdown",
        "payload": text,
        **fields,
    }


def _put(claim: str, upload: dict[str, Any] | None = None, *, auth: Any = None) -> Any:
    body = {"org": ORG, "namespace": HOME, "name": "notes", "claim": claim, **(upload or _upload())}

    async def call() -> Any:
        with acting_as(_worker() if auth is None else auth):
            return await turns.handle_knowledge_source_worker_put(
                KnowledgeSourceWorkerPutInput(**body)
            )

    return asyncio.run(call())


def _stored(claim: str, **fields: Any) -> Any:
    body = {"org": ORG, "namespace": HOME, "name": "notes", "claim": claim, **fields}

    async def call() -> Any:
        with acting_as(_worker()):
            return await turns.handle_knowledge_source_worker_stored(
                KnowledgeSourceWorkerStoredInput(**body)
            )

    return asyncio.run(call())


def _gzip(text: str | bytes) -> str:
    raw = text if isinstance(text, bytes) else text.encode()
    return base64.b64encode(gzip.compress(raw)).decode()


def _refused(call: Any, code: str) -> LoomServerError:
    with pytest.raises(LoomServerError) as refused:
        call()
    assert refused.value.to_detail()["code"] == code
    return refused.value


def test_same_put_twice_is_one_document(world: _World, library: _Library) -> None:
    """Fails when an upload repeated with the same revision and text writes a second
    version, or is answered `unchanged` before the first one landed."""
    src = world.assign()
    claim = _claim().claim
    first, second = _put(claim), _put(claim)
    uri = assigned_uri(src.source_id, "page-1")
    assert (first.status, first.source_uri) == ("stored", uri)
    assert (second.status, second.source_uri) == ("unchanged", uri)
    assert library.writes == 2 and library.embedder.calls == 1  # one chunk set, one row
    assert library.copies(src.source_id) == [uri]
    # A new revision of the same text writes the row alone, and new text at the same
    # revision is written whole.
    assert _put(claim, _upload(revision="r2")).status == "unchanged"
    assert library.writes == 3 and library.embedder.calls == 1
    assert _put(claim, _upload(text=TEXT + " Low water follows.", revision="r2")).status == "stored"
    assert library.writes == 5 and library.copies(src.source_id) == [uri]


def test_a_put_after_a_cut_write_is_not_unchanged(world: _World, library: _Library) -> None:
    """Fails when a copy whose chunks never landed, which no search can find, makes the
    same upload answer `unchanged`."""
    world.assign()
    claim = _claim().claim
    assert _put(claim).status == "stored"
    library.chunked.clear()  # the document row landed and its chunks did not
    assert _stored(claim).items[0].searchable is False
    assert _put(claim).status == "stored"
    assert _stored(claim).items[0].searchable is True and _put(claim).status == "unchanged"


def test_put_never_overwrites_a_document_the_source_does_not_own(
    world: _World, library: _Library
) -> None:
    """Fails when an upload replaces a live document another writer made at the address
    the source would use."""
    src = world.assign()
    claim = _claim().claim
    taken = assigned_uri(src.source_id, "page-1")
    theirs = documents_repo.build_document_row(
        prior=None,
        org=ORG,
        namespace=HOME,
        source_uri=taken,
        content="A member's own.",
        actor="human:wes",
        version=1,
    )
    library.docs[taken] = dict(theirs)
    assert _put(claim, _upload("page-2")).status == "stored"  # the sentinel: a put lands
    writes = library.writes
    refused = _refused(lambda: _put(claim), "SOURCE_ADDRESS_TAKEN")
    assert refused.status_code == 409 and taken not in str(refused.to_detail())
    assert library.writes == writes and library.docs[taken] == dict(theirs)
    assert library.embedder.calls == 1


def test_a_worker_document_names_its_uploader(world: _World, library: _Library) -> None:
    """Fails when a worker's upload is not the sync's imported document, does not name
    the subject that sent it, or stores a title or a field as it was sent."""
    src = world.assign()
    claim = _claim().claim
    sent = _upload(
        title="  Tide\ttables\x07 " + "x" * 600,
        source_link=LINK,
        modified_at="2026-02-27T08:00:00+00:00",
    )
    assert _put(claim, sent, auth=_worker(agent_principal="scout")).status == "stored"
    row = library.docs[assigned_uri(src.source_id, "page-1")]
    assert (row["actor"], row["source_class"]) == (domain.SYNC_WORKER_ACTOR, "imported")
    assert (row["user_id"], row["content"]) == ("-", TEXT)
    assert row["title"] == ("Tide tables  " + "x" * 600)[:512]
    assert row["tags"] == ["source-kind:design_doc", "source:notes", f"source-id:{src.source_id}"]
    assert json.loads(row["metadata"]) == {
        "source_kind": src.kind,
        "source_reader": "pages",
        "source_name": "notes",
        "source_revision": "r1",
        "source_document_id": "page-1",
        "source_link": LINK,
        "source_modified_at": "2026-02-27T08:00:00+00:00",
        "source_worker_subject": WORKER,
        "ingested_from": "page-1",
        "ingested_format": "markdown",
    }
    assert row["content_sha256"] == _stored(claim).items[0].content_sha256


def _author_callers() -> dict[str, list[str]]:
    """Each file under server/ that calls `handle_knowledge_upsert` with the `author`
    keyword, and the functions it does so in."""
    found: dict[str, list[str]] = {}
    root = Path(turns.__file__).resolve().parents[2]
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text())
        for scope in ast.walk(tree):
            if not isinstance(scope, ast.AsyncFunctionDef | ast.FunctionDef):
                continue
            for node in ast.walk(scope):
                if not isinstance(node, ast.Call):
                    continue
                name = getattr(node.func, "attr", getattr(node.func, "id", ""))
                if name == "handle_knowledge_upsert" and any(
                    k.arg == "author" or k.arg is None for k in node.keywords
                ):
                    found.setdefault(str(path.relative_to(root)), []).append(scope.name)
    return found


def test_only_the_worker_turn_handler_sets_the_author() -> None:
    """Fails when any code but a proved turn's upload passes `author`, by name or through
    `**kwargs`, or when an op's input can carry it."""
    # The put's handler proves the turn and hands its checked upload to `_store_upload`.
    assert _author_callers() == {"knowledge/app/source_worker_turns.py": ["_store_upload"]}
    assert "author" in inspect.signature(kh.handle_knowledge_upsert).parameters
    for op in OPERATIONS_BY_NAME.values():
        assert "author" not in op.input_model.model_fields, op.name


def test_no_other_op_writes_as_the_sync_actor(world: _World, library: _Library) -> None:
    """Fails when a document write the worker subject sends through any other op, even
    one that claims the sync's metadata, is stored as the sync's."""
    world.assign()
    body = {
        "org": ORG,
        "namespace": HOME,
        "content": TEXT,
        "metadata": {"source_worker_subject": WORKER, "actor": domain.SYNC_WORKER_ACTOR},
        "source_class": "imported",
    }

    async def write() -> None:
        with acting_as(_worker()):
            for name in ("knowledge.add", "knowledge.upsert"):
                op = OPERATIONS_BY_NAME[name]
                await op.handler(op.input_model(**body, source_uri=f"doc-{name}"))
            bulk = OPERATIONS_BY_NAME["knowledge.bulk_add"]
            entry = {"source_uri": "doc-bulk", "content": TEXT}
            await bulk.handler(bulk.input_model(org=ORG, namespace=HOME, entries=[entry]))

    asyncio.run(write())
    assert sorted(library.docs) == ["doc-bulk", "doc-knowledge.add", "doc-knowledge.upsert"]
    for row in library.docs.values():
        assert row["actor"] == "process:" + WORKER  # the token's own subject
    # No token's subject maps to the sync's actor, whatever it is named.
    for subject in ("knowledge-source-sync", domain.SYNC_WORKER_ACTOR):
        for service in (True, False):
            assert trust.actor_for(subject, is_service_account=service) != domain.SYNC_WORKER_ACTOR


def test_an_inflating_payload_is_refused_at_the_bound(world: _World, library: _Library) -> None:
    """Fails when a small payload that inflates far past the bound is inflated whole, or
    a text over the bound is stored."""
    world.assign()
    claim = _claim().claim
    assert _put(claim, _upload("page-0")).status == "stored"  # the sentinel
    writes = library.writes
    bomb = _gzip(b"\0" * (64 * 1024 * 1024))
    assert len(bomb) < 200_000
    tracemalloc.start()
    try:
        answer = _put(claim, _upload(payload=bomb, payload_encoding="gzip"))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert (answer.status, answer.source_uri) == ("too_large", "")
    assert peak < 3 * MAX_LIVE_TEXT_BYTES  # the bound, never the 64 MiB the stream holds
    over = "a" * (MAX_LIVE_TEXT_BYTES + 1)
    for sent in (
        _upload(text=over),
        _upload(text=over, payload=_gzip(over), payload_encoding="gzip"),
    ):
        assert _put(claim, sent).status == "too_large"
    assert library.writes == writes and library.embedder.calls == 1
    # A text at the bound inflates whole, and the bounds are the ones the op states.
    at = "a" * MAX_LIVE_TEXT_BYTES
    assert observations.inflate(_gzip(at), "gzip", limit=MAX_LIVE_TEXT_BYTES) == at
    assert (MAX_LIVE_TEXT_BYTES, observations.MAX_PAYLOAD_CHARS) == (4_000_000, 8_000_000)


def test_a_concatenated_or_truncated_stream_is_refused(world: _World, library: _Library) -> None:
    """Fails when a gzip payload that is not exactly one whole member, or is not UTF-8
    text, is stored or answered as anything but invalid input."""
    world.assign()
    claim = _claim().claim
    member = gzip.compress(TEXT.encode())
    assert _put(claim, _upload(payload=_gzip(TEXT), payload_encoding="gzip")).status == "stored"
    writes = library.writes

    def packed(raw: bytes) -> dict[str, Any]:
        payload = base64.b64encode(raw).decode()
        return _upload("page-2", payload=payload, payload_encoding="gzip")

    for bad in (
        packed(member + member),  # a second member
        packed(member + b"tail"),  # bytes after the member
        packed(member[:-9]),  # cut before the trailer
        packed(member[: len(member) // 2]),  # cut inside the data
        packed(TEXT.encode()),  # no gzip stream
        packed(gzip.compress(b"\xff\xfe not text")),  # not UTF-8
        _upload("page-2", payload="not base64 !!", payload_encoding="gzip"),
        _upload("page-2", text_sha256="0" * 64),  # not the text's hash
    ):
        refused = _refused(lambda bad=bad: _put(claim, bad), "VALIDATION_FAILED")
        assert refused.status_code == 422
    assert library.writes == writes and library.embedder.calls == 1


def test_a_link_that_is_not_https_is_refused(world: _World, library: _Library) -> None:
    """Fails when a link a reader would be shown is stored although it is not https, has
    no host, names a user or holds a space or a control character."""
    src = world.assign()
    claim = _claim().claim
    assert _put(claim, _upload(source_link=LINK)).status == "stored"
    writes = library.writes
    for bad in (
        "http://pages.example.com/tide",
        "https://",
        "https://user@pages.example.com/tide",
        "https://pages.example.com/tide tables",
        "https://pages.example.com/\x07",
        "javascript:alert(1)",
        "pages.example.com/tide",
    ):
        _refused(
            lambda bad=bad: _put(claim, _upload("page-2", source_link=bad)), "VALIDATION_FAILED"
        )
    for bad_time in ("yesterday", "2026-02-27T08:00:00"):
        _refused(
            lambda bad_time=bad_time: _put(claim, _upload("page-2", modified_at=bad_time)),
            "VALIDATION_FAILED",
        )
    assert library.writes == writes
    stored = json.loads(library.docs[assigned_uri(src.source_id, "page-1")]["metadata"])
    assert stored["source_link"] == LINK
    assert _put(claim, _upload("page-2")).status == "stored"  # no link is no refusal
    assert (
        json.loads(library.docs[assigned_uri(src.source_id, "page-2")]["metadata"])["source_link"]
        == ""
    )


def test_a_refused_put_echoes_no_payload(world: _World, library: _Library) -> None:
    """Fails when a refusal of an upload, by the handler or by the wire model, carries the
    document's text, title, link, id or claim, or the op keeps its arguments."""
    world.assign()
    claim = _claim().claim
    secrets = ("quay", "Tide tables", "pages.example.com", "page-secret", claim)
    base = _upload("page-secret", source_link=LINK)
    for bad in (
        {"text_sha256": "0" * 64},
        {"payload": _gzip(TEXT)[:-8], "payload_encoding": "gzip"},
        {"source_link": LINK.replace("https", "http")},
        {"document_id": "page-secret" + "é" * 1100},
    ):
        refused = _refused(lambda bad=bad: _put(claim, {**base, **bad}), "VALIDATION_FAILED")
        for secret in secrets:
            assert secret not in str(refused.to_detail()), bad
    for bad in (
        {"mime_type": "text/html"},
        {"payload_encoding": "brotli"},
        {"text_sha256": "ABC"},
        {"title": "Tide tables" * 500},
        {"revision": "r" * 2049},
    ):
        with pytest.raises(pydantic.ValidationError) as invalid:
            _put(claim, {**base, **bad})
        for secret in secrets:
            assert secret not in str(invalid.value), bad
    assert library.writes == 0
    put = OPERATIONS_BY_NAME["knowledge.source.worker.put"]
    assert put.retains_no_payload and not put.idempotent and not put.audit
    stored = OPERATIONS_BY_NAME["knowledge.source.worker.stored"]
    assert stored.idempotent and not stored.audit
    assert op_class_for(put.name) == "source.worker.write"
    assert op_class_for(stored.name) == "source.worker.poll"


def test_a_put_past_the_document_cap_answers_over_cap(world: _World, library: _Library) -> None:
    """Fails when a source at its `max_documents` takes a new document, refuses a new
    revision of one it holds, or a claim does not count what the source holds."""
    src = world.assign(max_documents=2)
    claim = _claim().claim
    assert [_put(claim, _upload(f"page-{n}")).status for n in (1, 2)] == ["stored", "stored"]
    writes = library.writes
    over = _put(claim, _upload("page-3"))
    assert (over.status, over.source_uri) == ("over_cap", "")
    assert library.writes == writes and len(library.copies(src.source_id)) == 2
    # A document the source holds is still updated at the cap.
    changed = _upload("page-1", text=TEXT + " Low water follows.", revision="r2")
    assert _put(claim, changed).status == "stored"
    _done(claim)
    world.tick(INTERVAL)
    assert _claim().source.remaining_documents == 0


def test_a_stored_page_stays_under_the_byte_bound(world: _World, library: _Library) -> None:
    """Fails when a page of what the source holds is longer than 1,000,000 bytes or than
    `limit`, or the pages together skip or repeat a copy."""
    src = world.assign()
    claim = _claim().claim
    ids = [f"{n:04d}-" + "é" * 1000 for n in range(600)]  # about 2 KB an id, and a revision
    for document_id in ids:
        library.seed(src.source_id, document_id, revision="r" * 2048)
    pages, after = [], ""
    while True:
        page = _stored(claim, after=after)
        pages.append(page)
        size = len(json.dumps(page.model_dump()["items"]).encode())
        assert 0 < len(page.items) <= 500 and size <= 1_000_000, (len(page.items), size)
        if not page.next:
            break
        after = page.next
    assert len(pages) > 2 and len(pages[0].items) < 500  # the byte bound cut each page
    seen = [item.document_id for page in pages for item in page.items]
    assert sorted(seen) == sorted(ids) and len(set(seen)) == 600
    small = _stored(claim, limit=7)
    assert len(small.items) == 7 and small.next
    assert [i.document_id for i in _stored(claim, limit=7, after=small.next).items] != [
        i.document_id for i in small.items
    ]


def _claims() -> dict[str, str]:
    """A turn of every source that is due, by the source's name."""
    found: dict[str, str] = {}
    while (answer := _claim()).status == "claimed":
        found[answer.source.name] = answer.claim
    return found


def test_stored_reads_one_sources_key_range(world: _World, library: _Library) -> None:
    """Fails when the page of one source reads another source's addresses, takes a cursor
    that is not an address of its own range, or is answered to another source's claim."""
    # Three names of three lengths: the fixture derives a source's id from the length.
    src, other, empty = world.assign(), world.assign("maps"), world.assign("nil")
    claims = _claims()
    mine = library.seed(src.source_id, "page-1")
    library.seed(other.source_id, "page-9")
    page = _stored(claims["notes"])
    assert [(i.document_id, i.revision, i.searchable) for i in page.items] == [
        ("page-1", "r1", True)
    ]
    assert page.next == "" and len(page.items[0].content_sha256) == 64
    assert [i.document_id for i in _stored(claims["maps"], name="maps").items] == ["page-9"]
    # An empty source answers an empty page.
    assert _stored(claims["nil"], name="nil").model_dump() == {"items": [], "next": ""}
    assert [read[0] for read in library.stored_reads] == [
        src.source_id,
        other.source_id,
        empty.source_id,
    ]
    # A cursor is the end of an address, read inside the source's own range.
    end = mine.removeprefix(assigned_prefix(src.source_id))
    assert _stored(claims["notes"], after=end).items == []
    assert library.stored_reads[-1][:2] == (src.source_id, mine)
    reads = len(library.stored_reads)
    for bad in ("page-1", "F" * 64, "f" * 63, "f" * 63 + "'"):
        _refused(lambda bad=bad: _stored(claims["notes"], after=bad), "VALIDATION_FAILED")
    # One source's claim reads no other source, and a stranger reads nothing.
    _refused(lambda: _stored(claims["maps"]), "CLAIM_LOST")
    _refused(lambda: _stored("w1.1.forged"), "CLAIM_LOST")
    assert len(library.stored_reads) == reads


LISTED = {"selection": "listed", "changed_since": True, "items": (AssignedItem(id="folder-1"),)}
ABSENT = [{"document_id": "doc-a", "kind": "absent"}]


@pytest.mark.parametrize(
    ("case", "accepted"),
    [
        ("full_complete", True),
        ("not_full", False),
        ("partial", False),
        ("selected", False),
        ("zero_listed", False),
        ("errored", False),
    ],
)
def test_absent_is_refused_outside_a_full_complete_turn(
    world: _World, library: _Library, case: str, accepted: bool
) -> None:
    """Fails when a document missing from a listing retires its copy although the listing
    was not the whole source: a turn that is not full, a partial or failed listing, a
    source of named documents, or a listing that returned nothing."""
    src = world.assign(**({} if case == "selected" else LISTED))
    turn = _claim()
    if case == "not_full":
        # A full listing completed on this registration: the next turn is not full.
        _done(turn.claim, counts={"listed": 3})
        world.tick(INTERVAL)
        turn = _claim()
    assert turn.source.full is (case != "not_full")
    kept = library.seed(src.source_id, "doc-a")
    library.seed(src.source_id, "doc-b")
    gone = [{"document_id": "doc-b", "kind": "gone"}]
    # The sentinel: the upstream's own answer about one document retires its copy.
    assert _commit(turn.claim, 1, checkpoint="before", observations=gone).retired == 1
    writes, deletes = world.state_writes, len(library.deletes)
    commit: dict[str, Any] = {
        "checkpoint": "after",
        "listing": "partial" if case == "partial" else "complete",
        "counts": {"listed": 0 if case == "zero_listed" else 3},
        "observations": ABSENT,
    }
    if case == "errored":
        commit.update(done=True, error="timeout")
    if accepted:
        assert _commit(turn.claim, 2, **commit).retired == 1
        assert library.copies(src.source_id) == [] and world.detail()["checkpoint"] == "after"
        return
    refused = _refused(lambda: _commit(turn.claim, 2, **commit), "VALIDATION_FAILED")
    assert "doc-a" not in str(refused.to_detail())
    # The whole commit is refused: no copy goes and the checkpoint stays.
    assert library.copies(src.source_id) == [kept] and len(library.deletes) == deletes
    assert world.state_writes == writes and world.detail()["checkpoint"] == "before"
    # An observation of a document the source holds no copy of is ignored, not an error.
    unknown = [{"document_id": "never-uploaded", "kind": kind} for kind in ("gone", "denied")]
    assert _commit(turn.claim, 2, observations=unknown).retired == 0
    assert library.copies(src.source_id) == [kept]


def test_a_whole_listings_last_commit_reads_the_sources_fields(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a commit before the turn's end, a partial listing or an incremental turn
    reads the fields a card's examples are checked against, or when the last commit of a
    full, complete listing does not."""
    recorded: list[tuple[str, int]] = []

    def record_fields(src: KnowledgeSource, *, read: int) -> None:
        recorded.append((src.name, read))

    monkeypatch.setattr(turns.catalog_probe, "record_fields", record_fields)
    world.assign(**LISTED)
    claim = _claim().claim
    _commit(claim, 1, listing="complete", counts={"listed": 3})
    _done(claim, 2, listing="partial", counts={"listed": 3})
    assert recorded == []
    world.tick(INTERVAL)
    turn = _claim()
    assert turn.source.full  # the partial listing finished no full listing
    _done(turn.claim, counts={"listed": 3})
    assert recorded == [("notes", 3)]
    world.tick(INTERVAL)
    turn = _claim()
    assert not turn.source.full
    _done(turn.claim, counts={"listed": 1})
    assert recorded == [("notes", 3)]


def test_a_commit_holds_observations_to_the_retirement_bound(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when one commit retires more documents than a retirement pass may."""
    monkeypatch.setattr(settings, "knowledge_source_retire_documents_per_pass", 3)
    src = world.assign()
    claim = _claim().claim
    for n in range(4):
        library.seed(src.source_id, f"page-{n}")
    seen = [{"document_id": f"page-{n}", "kind": "denied"} for n in range(4)]
    assert _commit(claim, 1, observations=seen[:3]).retired == 3  # the sentinel
    _refused(lambda: _commit(claim, 2, observations=seen), "VALIDATION_FAILED")
    assert len(library.copies(src.source_id)) == 1
    # A setting above what one bulk delete takes is held to that: a commit over it is
    # invalid input, never a failure of the delete.
    monkeypatch.setattr(settings, "knowledge_source_retire_documents_per_pass", 600)
    many = [{"document_id": f"doc-{n}", "kind": "gone"} for n in range(cleanup.ASSIGNED_PAGE + 1)]
    for one in many:
        library.seed(src.source_id, one["document_id"])
    _refused(lambda: _commit(claim, 2, observations=many), "VALIDATION_FAILED")
    assert len(library.copies(src.source_id)) == len(many) + 1
    assert _commit(claim, 2, observations=many[:-1]).retired == cleanup.ASSIGNED_PAGE


def test_a_commit_never_moves_the_checkpoint_past_a_removal_it_did_not_apply(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a commit whose retirement failed stores its checkpoint, so the next
    turn starts past a document whose copy is still served."""
    src = world.assign()
    claim = _claim().claim
    uri = library.seed(src.source_id, "page-1")
    gone = [{"document_id": "page-1", "kind": "gone"}]
    assert _commit(claim, 1, checkpoint="before").status == "ok"

    async def down(input: Any, **_: Any) -> None:
        raise RuntimeError("the store did not answer")

    monkeypatch.setattr(kh, "handle_knowledge_bulk_delete", down)
    with pytest.raises(RuntimeError):
        _commit(claim, 2, checkpoint="after", done=True, observations=gone)
    after = world.detail()
    assert (after["checkpoint"], after["turn_seq"], after["turn_done"]) == ("before", 1, False)
    assert uri in library.docs and world.leases  # the turn goes on
    # The same commit again, once the store answers, applies both.
    monkeypatch.setattr(kh, "handle_knowledge_bulk_delete", library.bulk_delete)
    again = _commit(claim, 2, checkpoint="after", done=True, observations=gone)
    assert again.retired == 1 and uri not in library.docs
    assert world.detail()["checkpoint"] == "after"


@pytest.mark.parametrize("moved", ["another_holder", "lapsed", "row_rewritten"])
def test_the_guard_refuses_after_the_lease_moved(
    world: _World, library: _Library, moved: str
) -> None:
    """Fails when an upload whose turn ended while its text was embedded still writes
    its chunks or its document row."""
    src = world.assign()
    claim = _claim().claim
    assert _put(claim, _upload("page-0")).status == "stored"  # the sentinel: a put lands
    writes = library.writes
    lease = domain.turn_lease_name(ORG, HOME, "notes")

    def during() -> None:
        if moved == "another_holder":
            world.leases[lease] = ("ws:" + "0" * 64, world.now, BOUND)
        elif moved == "lapsed":
            world.tick(BOUND + 1)
        else:
            world.write(world.rows["notes"])

    library.embedder.during = during
    _refused(lambda: _put(claim), "CLAIM_LOST")
    assert library.embedder.calls == 2  # the turn was proved, and ended during the call
    assert library.writes == writes
    # A rewritten row ended the turn: its lease is given up for whoever retired the
    # source. A lease another claim took is not this turn's to release.
    assert (lease in world.leases) is (moved != "row_rewritten")
    assert library.copies(src.source_id) == [assigned_uri(src.source_id, "page-0")]


def test_a_retirement_is_refused_after_the_lease_moved(world: _World, library: _Library) -> None:
    """Fails when a commit whose turn ended after it was proved still retires a copy or
    stores its checkpoint."""
    src = world.assign()
    claim = _claim().claim
    uri = library.seed(src.source_id, "page-1")
    assert _commit(claim, 1, checkpoint="before").status == "ok"
    held = library.assigned_held

    async def moves(*args: Any) -> list[str]:
        found = await held(*args)
        world.leases[domain.turn_lease_name(ORG, HOME, "notes")] = (
            "ws:" + "0" * 64,
            world.now,
            BOUND,
        )
        return found

    world.assigned_held = moves  # type: ignore[attr-defined]
    for last in ({}, {"done": True, "error": "access_revoked"}):
        _refused(
            lambda last=last: _commit(
                claim,
                2,
                checkpoint="after",
                observations=[{"document_id": "page-1", "kind": "gone"}],
                **last,
            ),
            "CLAIM_LOST",
        )
    assert uri in library.docs and library.deletes == [] and world.queued == []
    assert world.detail()["checkpoint"] == "before"


def test_a_revocation_retires_every_copy(world: _World, library: _Library) -> None:
    """Fails when a turn that reports revoked access leaves a copy served, queues nothing
    for the retirement worker, or its entry waits for the row to go inactive."""
    src = world.assign()
    claim = _claim().claim
    for n in range(3):
        assert _put(claim, _upload(f"page-{n}")).status == "stored"
    answer = _done(claim, error="access_revoked", listing="partial")
    assert answer.retired == 3 and library.copies(src.source_id) == []
    ((entry, pending),) = world.queued
    assert pending and (entry.source_id, entry.reason, entry.namespace, entry.home) == (
        src.source_id,
        "revoked",
        HOME,
        HOME,
    )
    assert entry.assigned and entry.queued_at
    ((event, subject),) = [(row["event_type"], row["subject"]) for row in library.audits]
    hashes = subject.pop("address_sha256s")
    assert subject.pop("pass_id").startswith("p_")
    assert (event, subject) == (
        "knowledge.delete",
        {
            "source_id": src.source_id,
            "source_name": "notes",
            "documents": 3,
            "reason": "revoked",
            "mechanism": "revocation",
            "profile_digest": DIGEST,
        },
    )
    retired = {assigned_uri(src.source_id, f"page-{n}") for n in range(3)}
    assert sorted(hashes) == sorted(map(address_sha256, retired))
    assert world.detail()["status"] == "revoked" and world.leases == {}
    # The row stays active, so the worker must not wait for it as it does for a removal.
    assert world.rows["notes"].active
    assert not cleanup._blocks_retirement(entry, world.rows["notes"])
    removed = dataclasses.replace(entry, reason="removed")
    assert cleanup._blocks_retirement(removed, world.rows["notes"])
    assert _claim().status == "none"
    # Every reader of the namespace is shown how many copies the revocation retires.
    shown = schedule.shown(world.detail(), version=src.version, interval=INTERVAL, now=world.now)
    assert (shown["status"], shown["removed"]) == ("revoked", 3)


def _postgres(library: _Library, monkeypatch: pytest.MonkeyPatch) -> None:
    """Under the Postgres authority, for the retirement and the copies it reads."""
    monkeypatch.setattr(cleanup, "pg", SimpleNamespace(enabled=lambda: True))
    monkeypatch.setattr(documents_repo, "copies_owed", library.copies_owed)
    monkeypatch.setattr(documents_repo, "copies_owed_at", library.copies_owed_at)


def test_a_revocation_retires_and_counts_copies_still_owed(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a revoked turn under the Postgres authority leaves a copy whose newest
    commit has not reached ClickHouse yet, or leaves it out of the count it shows."""
    _postgres(library, monkeypatch)
    src = world.assign()
    claim = _claim().claim
    library.seed(src.source_id, "page-1")
    library.owed = [assigned_uri(src.source_id, "page-2")]
    answer = _done(claim, error="access_revoked", listing="partial")
    assert answer.retired == 2 and library.copies(src.source_id) == library.owed == []
    assert world.detail()["retired"] == 2


def test_a_copy_still_owed_is_retired_when_reported_gone(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a document reported gone under the Postgres authority keeps a copy whose
    newest commit has not reached ClickHouse yet: no later listing would show it."""
    _postgres(library, monkeypatch)
    src = world.assign()
    claim = _claim().claim
    owed = assigned_uri(src.source_id, "page-1")
    library.owed = [owed]
    gone = [{"document_id": "page-1", "kind": "gone"}]
    assert _commit(claim, 1, observations=gone).retired == 1
    assert library.deletes == [[owed]] and library.owed == []


def test_a_revocation_retires_outside_the_sources_lease(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a commit that reports revoked access retires the source's copies while
    it holds the namespace's sources lease, which every other write of the namespace's
    sources waits for, before the state says `revoked` and the entry is queued, without
    its budget shape, or keeps the turn's lease when the request is cancelled while it
    retires."""
    held = False

    @contextlib.asynccontextmanager
    async def lease(org: str, namespace: str, **_: Any) -> AsyncIterator[None]:
        nonlocal held
        held = True
        try:
            yield
        finally:
            held = False

    monkeypatch.setattr(source_ops, "sources_lease", lease)
    turn_lease = domain.turn_lease_name(ORG, HOME, "notes")
    seen: list[tuple[bool, Any, int, bool, str]] = []

    async def retires(input: Any, **_: Any) -> None:
        seen.append(
            (
                held,
                world.detail().get("status"),
                len(world.queued),
                turn_lease in world.leases,
                current_budget_shape(),
            )
        )
        await library.bulk_delete(input)

    monkeypatch.setattr(kh, "handle_knowledge_bulk_delete", retires)
    src = world.assign()
    claim = _claim().claim
    for n in range(3):
        library.seed(src.source_id, f"page-{n}")
    answer = _done(
        claim,
        error="access_revoked",
        listing="partial",
        observations=[{"document_id": "page-0", "kind": "gone"}],
    )
    # The observed copy goes before the checkpoint, under the sources lease; the rest
    # once the state is written and that lease is left, under the turn's own.
    assert seen == [(True, None, 0, True, ""), (False, "revoked", 1, True, "revoked")]
    commit = OPERATIONS_BY_NAME["knowledge.source.worker.commit"]
    assert commit.shape_budgets_p99_ms["revoked"] > 1000 * turns.REVOKED_RETIRE_SECONDS
    assert answer.retired == 3 and library.copies(src.source_id) == []
    assert world.leases == {}

    async def cancelled(input: Any, **_: Any) -> None:
        raise asyncio.CancelledError

    world.assign()  # a new row version ends the wait for a person
    claim = _claim().claim
    library.seed(src.source_id, "page-9")
    monkeypatch.setattr(kh, "handle_knowledge_bulk_delete", cancelled)
    with pytest.raises(asyncio.CancelledError):
        _done(claim, error="access_revoked", listing="partial")
    assert world.detail()["status"] == "revoked" and len(world.queued) == 2
    assert world.leases == {}


def test_a_retry_of_a_revoked_last_commit_keeps_the_turn_lease_while_the_copies_retire(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a retry of the commit that ended a turn on revoked access, sent while
    that commit still retires the source's copies, gives the turn's lease back: the
    retirement worker would take it and retire the same page beside the request."""
    src = world.assign()
    claim = _claim().claim
    for n in range(2):
        library.seed(src.source_id, f"page-{n}")
    turn_lease = domain.turn_lease_name(ORG, HOME, "notes")
    last = KnowledgeSourceWorkerCommitInput(
        org=ORG,
        namespace=HOME,
        name="notes",
        claim=claim,
        seq=1,
        done=True,
        listing="partial",
        error="access_revoked",
    )
    seen: list[tuple[str, int, bool]] = []

    async def retried(input: Any, **_: Any) -> None:
        retry = await turns.handle_knowledge_source_worker_commit(last)
        seen.append((retry.status, retry.retired, turn_lease in world.leases))
        await library.bulk_delete(input)

    monkeypatch.setattr(kh, "handle_knowledge_bulk_delete", retried)
    answer = _done(claim, error="access_revoked", listing="partial")
    assert seen == [("ok", 0, True)]
    assert answer.retired == 2 and library.copies(src.source_id) == []
    assert len(world.queued) == 1 and len(library.audits) == 1
    # The request that ended the turn gives the lease back, and a later retry is
    # still answered.
    assert world.leases == {}
    monkeypatch.setattr(kh, "handle_knowledge_bulk_delete", library.bulk_delete)
    assert _done(claim, error="access_revoked", listing="partial").status == "ok"
    assert world.leases == {} and len(world.queued) == 1


def test_a_finished_turn_lists_and_uploads_nothing_while_its_lease_row_remains(
    world: _World, library: _Library
) -> None:
    """Fails when a claim whose last commit landed still lists or uploads because its
    lease row was not deleted (the release failed, or the request was cancelled before
    it): a copy written after `done` belongs to no turn."""
    src = world.assign()
    claim = _claim().claim
    assert _put(claim).status == "stored"
    assert len(_stored(claim).items) == 1  # the sentinel: the turn lists while it runs
    release = world.release_turn

    async def fails(lease_name: str, holder: str) -> None:
        raise OSError("the lease store did not answer")

    world.release_turn = fails  # type: ignore[method-assign]
    assert _done(claim).status == "ok"
    world.release_turn = release  # type: ignore[method-assign]
    assert world.detail()["turn_done"] and world.leases  # ended, the lease row still there
    writes, reads = library.writes, len(library.stored_reads)
    _refused(lambda: _put(claim, _upload("page-2")), "CLAIM_LOST")
    _refused(lambda: _stored(claim), "CLAIM_LOST")
    assert (library.writes, len(library.stored_reads)) == (writes, reads)
    assert library.copies(src.source_id) == [assigned_uri(src.source_id, "page-1")]
    # The last commit's retry is still answered, and gives the lease back.
    assert _done(claim).status == "ok" and world.leases == {}


def test_a_needed_sign_in_keeps_the_copies(world: _World, library: _Library) -> None:
    """Fails when a turn that ended on any error but revoked access (a sign-in that is
    needed, a timeout, a blocked tool) retires a copy or queues a retirement."""
    src = world.assign()
    uris = sorted(library.seed(src.source_id, f"page-{n}") for n in range(2))
    for code in schedule.ERROR_CODES:
        if code == "access_revoked":
            continue
        world.assign()  # a new row version ends a wait for a person
        world.tick(schedule.MAX_BACKOFF_SECONDS)  # and a failed turn's back-off has passed
        claim = _claim().claim
        assert _done(claim, error=code, listing="partial").retired == 0, code
        assert library.copies(src.source_id) == uris, code
    assert world.queued == [] and library.deletes == [] and library.audits == []
    assert world.detail()["status"] != "revoked"


def test_a_worker_document_is_never_mined(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the sync's mining leg reads an assigned source's documents, or an
    upload writes anything but the document and its chunks."""
    src = world.assign()
    assert domain.is_assigned(src) and not domain.served(src)

    async def read(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("an assigned source's documents were read for mining")

    monkeypatch.setattr(source_sync, "store", world)
    world.source_revisions = read  # type: ignore[attr-defined]
    run = source_sync.Pass(source_sync._budget(), 40)
    result = source_sync.PassResult()
    asyncio.run(source_sync._extract_pending([src], run, result))
    assert (result.failed, result.errors) == (0, [])
    claim = _claim().claim
    assert _put(claim).status == "stored"
    assert library.writes == 2  # the chunks and the document row
    state = world.detail()
    assert "pending_extract" not in state and "extracted" not in json.dumps(state)


def test_a_turn_leaves_no_document_id_title_link_or_hash_in_the_audit_log(
    world: _World, library: _Library
) -> None:
    """Fails when the audit row of a commit, or of the retirement it asked for, names a
    document: its id, title, link, address or either content hash. The audit log outlives
    an erasure of the namespace; the retirement keeps only the sha256 of the address, which
    a document check matches."""
    src = world.assign()
    claim = _claim().claim
    sent = _upload("page-secret-id", source_link=LINK)
    assert _put(claim, sent).status == "stored"
    uri = assigned_uri(src.source_id, "page-secret-id")
    stored_hash = library.docs[uri]["content_sha256"]
    op = OPERATIONS_BY_NAME["knowledge.source.worker.commit"]
    body = op.input_model(
        org=ORG,
        namespace=HOME,
        name="notes",
        claim=claim,
        seq=1,
        done=True,
        listing="complete",
        counts={"listed": 1, "uploaded": 1},
        observations=[{"document_id": "page-secret-id", "kind": "gone"}],
    )

    async def call() -> dict[str, Any]:
        with acting_as(_worker()):
            answer = await op.handler(body)
            assert op.audit_subject is not None
            return op.audit_subject(body, answer.model_dump())

    subject = asyncio.run(call())
    assert (subject["retired"], subject["counts"]["uploaded"]) == (1, 1)
    (audited,) = [row["subject"] for row in library.audits]
    assert audited.pop("pass_id").startswith("p_")
    assert audited == {
        "source_id": src.source_id,
        "source_name": "notes",
        "documents": 1,
        "reason": "reported",
        "mechanism": "feed",
        "profile_digest": DIGEST,
        "address_sha256s": [address_sha256(uri)],
    }
    rows = json.dumps([subject, *library.audits], default=str)
    for secret in (
        "page-secret-id",
        "Tide tables",
        "pages.example.com",
        sent["text_sha256"],
        stored_hash,
        uri,
        uri.rsplit(":", 1)[1],
        claim,
    ):
        assert secret not in rows
    # An upload and a page of the stored copies write no audit row of their own.
    for name in ("knowledge.source.worker.put", "knowledge.source.worker.stored"):
        assert not OPERATIONS_BY_NAME[name].audit


# -- puts a required suite holds --------------------------------------------------------

OTHER = "# Moorings\n\nThe visitors' buoys lie north of the fairway."
RECORD_KEYS = {"checks_held", "checks_held_over", "checks_held_over_pending"}


class _Suite:
    """A required suite over every address of the namespace: each text reads `failed`
    until its hash is passed. `during` runs once inside the suite's read, which a put
    makes after it proved its turn and read the source's state."""

    def __init__(self, library: _Library) -> None:
        self.library = library
        self.covers = True
        self.passed: set[str] = set()
        self.during: Any = None
        # The wait each taking of the namespace's sources lease was given.
        self.leases: list[float] = []

    async def for_documents(
        self, org: str, namespace: str, contents: Any, **_: Any
    ) -> dict[Any, Any]:
        if self.during is not None:
            hook, self.during = self.during, None
            await hook()
        if not self.covers:
            return {}
        return {
            pair: suite_checks.Checks(
                suite="handbook",
                revision=3,
                state="satisfied" if pair[1] in self.passed else "failed",
                passed=4,
                failed=0 if pair[1] in self.passed else 1,
                unavailable=0,
                required=True,
            )
            for pair in contents
        }

    async def heads(self, org: str, namespace: str, uris: list[str], **_: Any) -> dict[str, Any]:
        docs = self.library.docs
        return {
            u: SimpleNamespace(content_sha256=docs[u]["content_sha256"]) for u in uris if u in docs
        }


@pytest.fixture
def suite(world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch) -> _Suite:
    fake = _Suite(library)

    @contextlib.asynccontextmanager
    async def lease(
        org: str, namespace: str, *, wait_s: float = 5.0, **_: Any
    ) -> AsyncIterator[None]:
        fake.leases.append(wait_s)
        yield

    monkeypatch.setattr(suite_checks, "for_documents", fake.for_documents)
    monkeypatch.setattr(documents_repo, "document_heads", fake.heads)
    monkeypatch.setattr(source_ops, "sources_lease", lease)
    return fake


def _sha(upload: dict[str, Any]) -> str:
    """The hash a put's document row would store: the one results are recorded under."""
    return sha256_document_text(f"{upload['title']}\n{upload['payload']}")


def _key(src: KnowledgeSource, document_id: str) -> str:
    """Where the source's record keeps a held put of `document_id`."""
    return assigned_uri(src.source_id, document_id).rsplit(":", 1)[1]


def _held_put(claim: str, upload: dict[str, Any] | None = None) -> dict[str, Any]:
    """The detail of the refusal a put the suite holds answers."""
    refused = _refused(lambda: _put(claim, upload), "CHECKS_REQUIRED")
    assert refused.status_code == 409
    detail = refused.to_detail()
    assert detail["held_total"] == 1 and len(detail["held"]) == 1
    assert detail["held"][0]["content_sha256"] == _sha(upload or _upload())
    return detail


@pytest.mark.suite_gate
def test_a_put_a_suite_holds_is_recorded_and_still_refused(
    world: _World, library: _Library, suite: _Suite
) -> None:
    """Fails when a put a required suite holds leaves no entry in the source's sync
    state, when the refusal loses its hash, or when anything of the refused text is
    stored or embedded."""
    src = world.assign()
    claim = _claim().claim
    writes = world.state_writes
    sent = _upload()
    uri = assigned_uri(src.source_id, "page-1")
    assert _held_put(claim, sent)["held"] == [
        {
            "source_uri": uri,
            "suite": "handbook",
            "revision": 3,
            "state": "failed",
            "passed": 4,
            "failed": 1,
            "unavailable": 0,
            "drifted": 0,
            "content_sha256": _sha(sent),
        }
    ]
    # The source's first turn lists everything, so its held put is marked.
    assert world.detail()["checks_held"] == {
        _key(src, "page-1"): {
            "revision": "",
            "source_uri": uri,
            "content_sha256": _sha(sent),
            "suite": "handbook",
            "suite_revision": 3,
            "state": "failed",
            "passed": 4,
            "failed": 1,
            "unavailable": 0,
            "drifted": 0,
            "listed": True,
        }
    }
    assert world.state_writes == writes + 1 and suite.leases == [1.0]
    assert (library.docs, library.chunked) == ({}, set())
    assert (library.writes, library.embedder.calls) == (0, 0)


@pytest.mark.suite_gate
def test_the_record_holds_the_full_state_whatever_the_refusal_served(
    world: _World, library: _Library, suite: _Suite, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the entry is built from the refusal's served detail, which holds no
    state and no counts for a request narrowed below the namespace."""
    world.assign()
    claim = _claim().claim
    monkeypatch.setattr(gate_ops, "request_narrowed", lambda: True)
    (served,) = _held_put(claim)["held"]
    assert served["state"] == "" and not {"passed", "failed", "unavailable"} & served.keys()
    (entry,) = world.detail()["checks_held"].values()
    assert (entry["state"], entry["passed"], entry["failed"], entry["unavailable"]) == (
        "failed",
        4,
        1,
        0,
    )


@pytest.mark.suite_gate
def test_the_record_is_written_from_the_state_read_under_the_sources_lease(
    world: _World, library: _Library, suite: _Suite
) -> None:
    """Fails when the put writes back the state its turn proof read: a commit that landed
    since would lose its checkpoint and its `turn_seq`."""
    world.assign()
    claim = _claim().claim
    assert _commit(claim, 1, checkpoint="cursor-1").status == "ok"

    async def commits() -> None:
        await turns.handle_knowledge_source_worker_commit(
            KnowledgeSourceWorkerCommitInput(
                org=ORG,
                namespace=HOME,
                name="notes",
                claim=claim,
                seq=2,
                checkpoint="cursor-2",
                counts={"listed": 7},
            )
        )

    suite.during = commits  # after the put's proof, before its record
    _held_put(claim)
    after = world.detail()
    assert (after["checkpoint"], after["turn_seq"], after["counts"]["listed"]) == ("cursor-2", 2, 7)
    assert len(after["checks_held"]) == 1


@pytest.mark.suite_gate
def test_a_repeated_hold_writes_no_state_and_takes_no_lease(
    world: _World, library: _Library, suite: _Suite
) -> None:
    """Fails when a held put whose entry is recorded, unchanged and marked takes the
    sources lease or writes the state again."""
    world.assign()
    claim = _claim().claim
    _held_put(claim)  # the sentinel: the first hold is written under the lease
    assert (world.state_writes, suite.leases) == (1, [1.0])
    _held_put(claim)
    assert (world.state_writes, suite.leases) == (1, [1.0])


@pytest.mark.suite_gate
def test_an_admitted_put_of_an_unrecorded_document_takes_no_lease(
    world: _World, library: _Library, suite: _Suite
) -> None:
    """Fails when a put the suite admits, of a document the record does not name, takes
    the sources lease or writes the state."""
    src = world.assign()
    claim = _claim().claim
    _held_put(claim, _upload("page-2", OTHER))  # the sentinel: a record exists
    suite.passed.add(_sha(_upload()))
    assert _put(claim).status == "stored" and _put(claim).status == "unchanged"
    assert (world.state_writes, suite.leases) == (1, [1.0])
    assert list(world.detail()["checks_held"]) == [_key(src, "page-2")]


@pytest.mark.suite_gate
@pytest.mark.parametrize("answer", ["stored", "unchanged"])
def test_an_admitted_put_removes_the_entry(
    world: _World, library: _Library, suite: _Suite, answer: str
) -> None:
    """Fails when the entry of a document stays after a later put of it is admitted:
    written once results exist, or answered `unchanged` because the upstream text is the
    stored copy's again."""
    src = world.assign()
    claim = _claim().claim
    revised = _upload(text=TEXT + " Low water follows.", revision="r2")
    other = _upload("page-2", OTHER)
    if answer == "unchanged":
        suite.covers = False
        assert _put(claim).status == "stored"  # the copy the upstream returns to
        suite.covers = True
    _held_put(claim, revised)
    _held_put(claim, other)
    assert set(world.detail()["checks_held"]) == {_key(src, "page-1"), _key(src, "page-2")}
    if answer == "stored":
        suite.passed.add(_sha(revised))
        assert _put(claim, revised).status == "stored"
    else:
        assert _put(claim).status == "unchanged"
    assert list(world.detail()["checks_held"]) == [_key(src, "page-2")]
    assert suite.leases == [1.0, 1.0, 1.0]
    # The last entry leaves no empty record behind.
    suite.passed.add(_sha(other))
    assert _put(claim, other).status == "stored"
    assert not RECORD_KEYS & world.detail().keys()


@pytest.mark.suite_gate
@pytest.mark.parametrize("lost", ["row_rewritten", "row_removed", "another_holder"])
def test_a_lost_claim_records_nothing(
    world: _World, library: _Library, suite: _Suite, lost: str
) -> None:
    """Fails when a held put records its entry without proving its turn again under the
    sources lease: a record would land for a source a removal or an erasure retired, or
    whose turn another claim holds. The put still answers the suite's refusal."""
    world.assign()
    claim = _claim().claim
    _held_put(claim, _upload("page-2", OTHER))  # the sentinel: a current turn's hold lands
    before, writes = world.detail(), world.state_writes
    lease = domain.turn_lease_name(ORG, HOME, "notes")

    async def ends() -> None:
        if lost == "row_rewritten":
            world.write(world.rows["notes"])
        elif lost == "row_removed":
            world.write(dataclasses.replace(world.rows["notes"], active=False))
        else:
            world.leases[lease] = ("ws:" + "0" * 64, world.now, BOUND)

    suite.during = ends  # after the put's proof, before its record
    _held_put(claim)
    assert world.state_writes == writes and world.detail() == before
    assert suite.leases == [1.0, 1.0]  # the lease was taken, and the proof refused


@pytest.mark.suite_gate
def test_a_reported_removal_drops_the_entry(
    world: _World, library: _Library, suite: _Suite
) -> None:
    """Fails when the entry of a document a commit reports gone or denied stays in the
    record the commit writes."""
    src = world.assign()
    claim = _claim().claim
    library.seed(src.source_id, "page-1")
    _held_put(claim)
    _held_put(claim, _upload("page-2", OTHER))
    assert _commit(claim, 1, checkpoint="cursor-1").status == "ok"
    assert len(world.detail()["checks_held"]) == 2  # a commit that reports nothing drops none
    gone = [{"document_id": "page-1", "kind": "gone"}]
    assert _commit(claim, 2, observations=gone).retired == 1
    assert list(world.detail()["checks_held"]) == [_key(src, "page-2")]
    # A report about a document the source holds no copy of retires nothing and still
    # says the document left.
    denied = [{"document_id": "page-2", "kind": "denied"}]
    assert _commit(claim, 3, observations=denied).retired == 0
    assert not RECORD_KEYS & world.detail().keys()


@pytest.mark.suite_gate
def test_a_completed_full_listing_drops_what_it_did_not_hold(
    world: _World, library: _Library, suite: _Suite
) -> None:
    """Fails when a full listing that completes keeps the entry of a document none of
    its puts held, when a partial or a failed turn drops an entry, or when the put of
    an earlier turn of the same listing does not count."""
    src = world.assign()
    assert _done(_claim().claim, counts={"listed": 2}).status == "ok"  # a full listing ended
    world.tick(INTERVAL)
    turn = _claim()
    assert turn.source.full is False
    _held_put(turn.claim)
    _held_put(turn.claim, _upload("page-2", OTHER))
    _done(turn.claim)
    both = {_key(src, "page-1"), _key(src, "page-2")}
    assert set(world.detail()["checks_held"]) == both  # a turn that lists changes sweeps nothing
    world.tick(86_400)
    turn = _claim()
    assert turn.source.full is True
    _held_put(turn.claim)  # the listing's first turn holds page-1 again
    _done(turn.claim, listing="partial")
    assert set(world.detail()["checks_held"]) == both
    turn = _claim()  # the listing goes on
    _done(turn.claim, error="timeout")
    assert set(world.detail()["checks_held"]) == both
    world.tick(2 * INTERVAL + 1)  # past the failed turn's wait
    turn = _claim()
    assert turn.source.full is True
    _done(turn.claim)
    held = world.detail()["checks_held"]
    assert list(held) == [_key(src, "page-1")] and held[_key(src, "page-1")]["listed"] is False
    assert world.detail()["last_full_at"] == world.now.isoformat()


@pytest.mark.suite_gate
def test_a_revoked_turn_clears_the_record(world: _World, library: _Library, suite: _Suite) -> None:
    """Fails when a turn that ends with revoked access keeps the record of held puts:
    the source then reads no document and every copy goes."""
    world.assign()
    claim = _claim().claim
    _held_put(claim)
    assert len(world.detail()["checks_held"]) == 1
    _done(claim, error="access_revoked")
    after = world.detail()
    assert after["status"] == "revoked" and not RECORD_KEYS & after.keys()


def test_list_and_inspect_show_an_assigned_sources_held_puts(
    world: _World, library: _Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a reader of the namespace is not shown the puts a suite holds for an
    assigned source (at most 20 by address, the total with the count past the bound),
    is shown the record's own mark, or reads a state or a count through a token narrowed
    below the namespace."""

    async def accepts(org: str, namespace: str) -> None:
        return None

    async def no_plan(org: str, namespaces: list[str]) -> Any:
        return SimpleNamespace(marked=False)

    monkeypatch.setattr(source_ops, "place_refusal", accepts)
    monkeypatch.setattr(source_ops.source_access, "prepare", no_plan)
    src = world.assign()
    detail: dict[str, Any] = {"checks_held_over": 3, "checks_held_over_pending": 8}
    for n in range(CHECKS_HELD_SHOWN + 5):
        entry = HeldDocument(
            source_uri=assigned_uri(src.source_id, f"page-{n}"),
            suite="handbook",
            revision=3,
            state="failed",
            passed=4,
            failed=1,
            unavailable=0,
            content_sha256=f"{n:064x}",
        )
        detail = holds.hold(detail, entry, full=n % 2 == 0) or detail
    world.states["notes"] = {"state_value": "", "detail": json.dumps(detail)}

    def shown(*, narrowed: bool) -> list[Any]:
        async def read() -> list[Any]:
            with acting_as(principal("viewer", subject="vera", namespaces=(HOME,))):
                listed = await source_ops.handle_knowledge_source_list(
                    KnowledgeSourceListInput(org=ORG, namespace=HOME)
                )
                inspected = await source_ops.handle_knowledge_source_inspect(
                    KnowledgeSourceInspectInput(org=ORG, namespace=HOME, name="notes")
                )
            return [listed.sources[0].sync, inspected.sync]

        monkeypatch.setattr(source_ops, "request_narrowed", lambda: narrowed)
        return asyncio.run(read())

    addresses = sorted(entry["source_uri"] for entry in detail["checks_held"].values())
    by_address = {entry["source_uri"]: entry for entry in detail["checks_held"].values()}
    for sync in shown(narrowed=False):
        assert [held.source_uri for held in sync.checks_held] == addresses[:CHECKS_HELD_SHOWN]
        # The recorded entries and the three the last full listing counted past the bound.
        assert sync.checks_held_total == CHECKS_HELD_SHOWN + 5 + 3
        assert sync.checks_held[0].model_dump() == {
            "source_uri": addresses[0],
            "suite": "handbook",
            "revision": 3,
            "state": "failed",
            "passed": 4,
            "failed": 1,
            "unavailable": 0,
            "drifted": 0,
            "content_sha256": by_address[addresses[0]]["content_sha256"],
        }
        assert "listed" not in sync.model_dump_json()
    for sync in shown(narrowed=True):
        assert [held.source_uri for held in sync.checks_held] == addresses[:CHECKS_HELD_SHOWN]
        assert sync.checks_held_total == CHECKS_HELD_SHOWN + 5 + 3
        for held in sync.checks_held:
            assert (held.state, held.passed, held.failed, held.unavailable) == (
                "",
                None,
                None,
                None,
            )
            assert (held.suite, held.revision) == ("handbook", 3)
            assert held.content_sha256 == by_address[held.source_uri]["content_sha256"]
    # A source with nothing held serves both fields empty.
    world.states["notes"] = {"state_value": "", "detail": json.dumps({"checkpoint": "c"})}
    for sync in shown(narrowed=False):
        assert (sync.checks_held, sync.checks_held_total) == ([], 0)


@pytest.mark.suite_gate
def test_the_record_and_the_log_hold_no_document_id_title_link_or_text(
    world: _World,
    library: _Library,
    suite: _Suite,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Fails when an entry of the record carries the document's id, title, link or text,
    or a log line carries one of them, the copy's address or a hash."""
    src = world.assign()
    claim = _claim().claim
    sent = _upload("page-secret-id", source_link=LINK)
    unrecorded = _upload("page-other-id", OTHER, source_link=LINK)
    uri = assigned_uri(src.source_id, "page-secret-id")
    with caplog.at_level(logging.DEBUG):
        _held_put(claim, sent)
        record = json.dumps(world.states)

        async def down(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError(f"no row was written for {uri}")

        monkeypatch.setattr(world, "write_state", down)
        _held_put(claim, unrecorded)
    # What the record is for: the address and the hash results are recorded under.
    assert uri in record and _sha(sent) in record
    for secret in ("page-secret-id", "Tide tables", "pages.example.com", TEXT, sent["text_sha256"]):
        assert secret not in record
    # The record that failed is logged by its exception's type alone.
    assert [r.getMessage() for r in caplog.records if r.name == turns.log.name] == [
        "knowledge.source.worker: the record of a held put was not written: RuntimeError"
    ]
    for secret in (
        "page-secret-id",
        "page-other-id",
        "Tide tables",
        "pages.example.com",
        TEXT,
        OTHER,
        sent["text_sha256"],
        _sha(sent),
        _sha(unrecorded),
        uri,
        _key(src, "page-secret-id"),
        _key(src, "page-other-id"),
        claim,
    ):
        assert secret not in caplog.text


class _RefusedLease:
    """A sources lease that is not given: busy past its wait, or its store is down."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def __call__(self, org: str, namespace: str, **_: Any) -> _RefusedLease:
        return self

    async def __aenter__(self) -> None:
        raise self.error

    async def __aexit__(self, *exc: Any) -> None:
        return None


@pytest.mark.suite_gate
@pytest.mark.parametrize("failure", ["write_state", "lease_busy", "lease_store"])
def test_a_record_that_cannot_be_written_still_answers_the_refusal(
    world: _World, library: _Library, suite: _Suite, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Fails when a record that cannot be written (the insert fails, the sources lease
    is busy past its wait, the lease store does not answer) reaches the worker as another
    answer than the suite's refusal for a held put and `stored` for an admitted one, or
    when the next held put does not record its entry."""
    src = world.assign()
    claim = _claim().claim
    first, second = _upload(), _upload("page-2", OTHER)
    _held_put(claim, first)  # the sentinel: a record that can be written is
    assert list(world.detail()["checks_held"]) == [_key(src, "page-1")]
    with monkeypatch.context() as broken:
        if failure == "write_state":

            async def down(*args: Any, **kwargs: Any) -> None:
                raise RuntimeError("the store did not answer")

            broken.setattr(world, "write_state", down)
        else:
            error: Exception = (
                OverloadedError("another change to the document sources is running; retry")
                if failure == "lease_busy"
                else leases.LeaseUnavailable("the lease store did not answer")
            )
            broken.setattr(source_ops, "sources_lease", _RefusedLease(error))
        _held_put(claim, second)
        suite.passed.add(_sha(first))
        assert _put(claim, first).status == "stored"
        assert list(world.detail()["checks_held"]) == [_key(src, "page-1")]  # neither landed
    # The next put of each document sets the record right.
    _held_put(claim, second)
    assert set(world.detail()["checks_held"]) == {_key(src, "page-1"), _key(src, "page-2")}
    assert _put(claim, first).status == "unchanged"
    assert list(world.detail()["checks_held"]) == [_key(src, "page-2")]


def _qualification(digest: str = DIGEST, **changes: Any) -> dict[str, Any]:
    """A live report of every word, `listing` proven and the rest not claimed."""
    results: list[dict[str, Any]] = [
        {"word": word, "outcome": "not_claimed"} for word in source_contract.WORDS
    ]
    results[0] = {"word": "listing", "outcome": "proven", "fixture": "fixtures"}
    report = {
        "spec_digest": digest,
        "stage": "live",
        "results": results,
        "ran_at": "2026-03-10T11:58:00+00:00",
    }
    return {**report, **changes}


def test_a_turn_qualifies_until_its_report_is_stored(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a claim does not ask a turn to qualify a spec with no report, when a
    report on a commit that does not end the turn, or for another digest, is stored or
    counted, when a `document_permissions` pass is stored or counted as proven, or when
    a stored report leaves the next claim asking again."""
    counted: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        turns.metrics, "record_source_qualification", lambda *result: counted.append(result)
    )
    world.assign()
    answer = _claim()
    assert conformance.CONTRACT_V2 in answer.server_features
    assert answer.source.qualify is not None and answer.source.qualify.reason == "first"
    claim = answer.claim
    assert _commit(claim, qualification=_qualification()).qualification == "not_last_commit"
    assert conformance.REPORT_KEY not in world.detail()
    report = _qualification()
    permissions = source_contract.WORDS.index("document_permissions")
    report["results"][permissions] = {"word": "document_permissions", "outcome": "proven"}
    assert _done(claim, 2, qualification=report).qualification == "stored"
    stored = world.detail()[conformance.REPORT_KEY]
    assert (stored["spec_digest"], stored["results"][0]["outcome"]) == (DIGEST, "proven")
    held = stored["results"][permissions]
    assert (held["outcome"], held["reason"]) == ("failed", conformance.LEAK_PROBE_PENDING)
    assert len(counted) == len(source_contract.WORDS)
    assert {("live", "listing", "proven"), ("live", "document_permissions", "failed")} <= set(
        counted
    )
    world.tick(3600 * 24 * 3)
    following = _claim()
    assert following.status == "claimed" and following.source.qualify is None
    other = _qualification("cd" * 32)
    assert _done(following.claim, qualification=other).qualification == "other_digest"
    assert world.detail()[conformance.REPORT_KEY] == stored
    assert _done(following.claim).qualification == ""
    assert len(counted) == len(source_contract.WORDS)


def test_a_report_outside_its_bounds_is_refused_without_its_values(world: _World) -> None:
    """Fails when a report with more results than words, a word twice, a reason that is
    no code, an unknown key or a digest that is no SHA-256 is admitted, or when the
    refusal echoes what was sent."""
    world.assign()
    claim = _claim().claim
    fourteen = _qualification()
    fourteen["results"] = [*fourteen["results"], {"word": "facets", "outcome": "not_claimed"}]
    twice = _qualification()
    twice["results"][1] = {"word": "listing", "outcome": "not_claimed"}
    shouting = _qualification()
    shouting["results"][0] = {"word": "listing", "outcome": "failed", "reason": "Failed-cnry"}
    for bad in (
        fourteen,
        twice,
        shouting,
        _qualification(extra="cnry-value"),
        _qualification("e" * 63),
    ):
        with pytest.raises(pydantic.ValidationError) as invalid:
            _done(claim, qualification=bad)
        for sent in ("cnry", "e" * 63, claim):
            assert sent not in str(invalid.value)
    assert conformance.REPORT_KEY not in world.detail()


def test_the_report_reads_as_no_misspelling_to_the_build_before() -> None:
    """Fails when `qualification` is a close match of a commit field the build before
    declares: a replica of that build would refuse the turn's last commit 422
    UNKNOWN_ARGUMENT, instead of naming the field in `ignored_args`."""
    before = sorted(set(KnowledgeSourceWorkerCommitInput.model_fields) - {"qualification"})
    assert arg_check.closest_field("qualification", before) is None
