"""Decision statements run with the query condition cache off (`server/core/ch.py`).

A statement whose answer decides access, erasure or existence sends
`use_query_condition_cache = 0`, through `ch.decision_settings()` or inside a
`ch.decision_reads()` block. A defect these fail on: a decision funnel that sends a
statement outside the block, a caller's own value that turns the cache back on inside it,
a task spawned in the block that loses it, and the block tied to sequential reads, which
would take the cache from the mirror candidate stream too. A new decision statement adds
its funnel to `FUNNELS`; the provisioning census, which needs the attach fixtures, has its
case in `tests/unit/test_cell_scim_precondition.py`.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import alias_rows, aliases, authz, revocation, scim, scim_people
from server.auth.alias_rows import AliasClaim
from server.auth.reader_identity import ReaderIdentity
from server.core import ch, control_state, grant_cache, idempotency
from server.core.ch_params import chunks
from server.erasure.app import org_delete, speaker_entries, speaker_saga
from server.erasure.domain.held_scope import include
from server.erasure.domain.speaker_match import HashedPerson
from server.erasure.store import census
from server.erasure.store.org_deletions import Deletion
from server.erasure.store.speaker_items import Item, decision_item
from server.erasure.store.steps_held import ReleaseKeys
from server.identity.app import direct_roles, namespace_classification
from server.identity.store import instance_transfers
from server.knowledge.api.models_access_explain import KnowledgeAccessExplainInput
from server.knowledge.app import access_explain, item_links_write, source_access, source_search
from server.knowledge.app.search import HybridSearchQuery
from server.knowledge.app.source_access import ReadPlan
from server.knowledge.domain.access_list import AccessList, to_json
from server.knowledge.domain.item_links import ItemRef, Writer
from server.knowledge.store import (
    archive_imports,
    held_items,
    ingestions,
    item_links,
    source_controls,
    source_governance,
    source_retirements,
    transcribed_audio,
)
from server.knowledge.store import sources as source_store
from server.knowledge.store.ingestions import Lane

# Imported before the unit suite's stand-in replaces the module's function for every read
# of copy stamps (`_no_assigned_sources`).
from server.knowledge.store.source_retirements import switched_in
from server.live.store import handles as live_handles
from server.live.store import sources as live_sources
from server.live.store import specs as live_specs
from server.memory.app import decision_people_read, decision_versions_read
from server.memory.store import MemoryRow, entity_records, history

OFF = {"use_query_condition_cache": 0}


def test_decision_settings_is_a_new_dict_on_every_call() -> None:
    first = ch.decision_settings()
    first["max_threads"] = 1
    assert ch.decision_settings() == OFF


def test_inside_the_block_a_statement_sends_the_cache_off_over_the_callers_value() -> None:
    sql = "SELECT 1"
    asked = {"use_query_condition_cache": 1, "max_threads": 2}
    with ch.decision_reads():
        sent = ch.statement_settings(sql, asked)
    assert sent["use_query_condition_cache"] == 0 and sent["max_threads"] == 2
    assert asked["use_query_condition_cache"] == 1  # the caller's dict is left as it was


def test_outside_the_block_nothing_is_added() -> None:
    assert "use_query_condition_cache" not in ch.statement_settings("SELECT 1")
    with ch.decision_reads():
        pass
    assert not ch.decision_reads_var.get()


async def test_a_task_spawned_inside_the_block_inherits_it() -> None:
    async def settings_of_a_statement() -> dict[str, Any]:
        await asyncio.sleep(0)
        return ch.statement_settings("SELECT 1")

    with ch.decision_reads():
        task = asyncio.create_task(settings_of_a_statement())
    assert (await task)["use_query_condition_cache"] == 0
    assert "use_query_condition_cache" not in await asyncio.create_task(settings_of_a_statement())


class _Counts(dict[str, Any]):
    """A read row in which every count reads 0."""

    def __missing__(self, key: str) -> int:
        return 0


class _SettingsRecorder:
    """A client that answers every read with no rows (a count row of zeros) and records
    the settings `CHClient` would send with each statement."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def _record(self, sql: str, settings: dict[str, Any] | None) -> None:
        self.sent.append((" ".join(sql.split())[:120], ch.statement_settings(sql, settings)))

    async def query_all(
        self, sql: str, params: Any = None, settings: dict[str, Any] | None = None, **_: Any
    ) -> list[dict[str, Any]]:
        self._record(sql, settings)
        return []

    async def query_one(
        self, sql: str, params: Any = None, settings: dict[str, Any] | None = None, **_: Any
    ) -> dict[str, Any]:
        self._record(sql, settings)
        return _Counts()

    async def execute(
        self, sql: str, params: Any = None, settings: dict[str, Any] | None = None, **_: Any
    ) -> int:
        self._record(sql, settings)
        return 0

    @asynccontextmanager
    async def raw_stream(
        self, sql: str, params: Any = None, *, settings: dict[str, Any] | None = None
    ) -> AsyncIterator[AsyncIterator[bytes]]:
        self._record(sql, settings)

        async def body() -> AsyncIterator[bytes]:
            for chunk in ():
                yield chunk

        yield body()


async def _mirror_check(client: _SettingsRecorder) -> None:
    """The plan's permission check: the statements of one checked batch."""

    async def check(self: ReadPlan, candidates: list[Any], *, chunks: bool = False) -> list[Any]:
        await ch.get_client().query_all("SELECT doc FROM loom.documents FINAL")
        return []

    plan = ReadPlan("acme", sources={("acl-mirror", "s1"): "docs"})
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ReadPlan, "_check", check)
        await plan.check([{"chunk_idx": 0}])
    assert not plan.failed


async def _mirror_admission(client: _SettingsRecorder) -> None:
    """The plan's admission of a mirrored source's access sets, which decides the counts a
    catalogue reader sees: the source's scope read again and the reader's groups read
    fresh."""
    real_scope = ReadPlan._refresh_scope

    async def refresh_scope(self: ReadPlan) -> None:
        bound, reader = self.sources, self.reader
        await real_scope(self)  # no row comes back: the binding is kept as it was
        self.sources, self.reader = bound, reader

    plan = ReadPlan(
        "acme",
        sources={("acl-mirror", "s1"): "docs"},
        reader=ReaderIdentity("ada", frozenset({"ada@example.com"}), frozenset()),
    )
    team = to_json(AccessList(groups=("eng@example.com",)))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ReadPlan, "_refresh_scope", refresh_scope)
        assert await plan.admits([("acl-mirror", "s1", team)]) == frozenset()
    assert not plan.failed
    assert any("loom.knowledge_group_members" in sql for sql, _ in client.sent)


async def _fresh_access_check(client: _SettingsRecorder) -> None:
    """A fresh read's check of a mirrored item's current list: the reader's verified
    identity, the list's canonical owner and the source's group evidence."""
    record = client.query_all
    contact = {
        "namespace": "ada",
        "owner_email": "ada",
        "contact_email": "ada@example.com",
        "password_hash": "",
        "hosted_domain": "",
        "issuer": "",
    }

    async def query_all(
        sql: str, params: Any = None, settings: dict[str, Any] | None = None, **kw: Any
    ) -> list[dict[str, Any]]:
        rows = await record(sql, params, settings, **kw)
        # The reader's verified contact row (`resolve_reader`), so the group evidence is
        # read too.
        return [contact] if "s.hosted_domain" in sql else rows

    access = AccessList(owner="bob@example.com", groups=("eng@example.com",))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(client, "query_all", query_all)
        admitted = await source_access.current_access_admits(
            "acme", "acl-mirror", "s1", access, reader="ada"
        )
    assert not admitted
    assert any("loom.knowledge_group_members" in sql for sql, _ in client.sent)


async def _access_explanation(client: _SettingsRecorder) -> None:
    """An admin's explanation of why a person can or cannot read an item: the registry,
    the namespace's mirror, the copy, the person's verified identity, grant and org admin
    row, the source's listing and its group evidence."""
    record = client.query_all
    mirror = "acl-" + "1" * 24
    answers = {
        "FROM loom.knowledge_sources": {
            "namespace": "docs",
            "name": "notes",
            "credential_mode": "shared",
            "source_id": "s1",
            "owner_subject": "",
            "worker_subject": "",
        },
        "FROM loom.knowledge_mirrors": {"mirror": mirror, "namespace": "docs"},
        "FROM loom.documents": {
            "namespace": mirror,
            "source_uri": "kb://acme/notes.md#s1",
            "superseded_at": None,
            "access_json": to_json(AccessList(groups=("eng@example.com",))),
        },
        "s.hosted_domain": {
            "namespace": "ada",
            "owner_email": "ada",
            "contact_email": "ada@example.com",
            "password_hash": "",
            "hosted_domain": "",
            "issuer": "",
        },
    }

    async def query_all(
        sql: str, params: Any = None, settings: dict[str, Any] | None = None, **kw: Any
    ) -> list[dict[str, Any]]:
        rows = await record(sql, params, settings, **kw)
        return [row for marker, row in answers.items() if marker in sql] or rows

    body = KnowledgeAccessExplainInput(
        org="acme", namespace="docs", item="kb://acme/notes.md", principal="ada"
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(client, "query_all", query_all)
        patch.setattr("server.core.org_admins.get_client", lambda: client)
        await access_explain.handle_knowledge_access_explain(body)
    assert any("loom.knowledge_group_members" in sql for sql, _ in client.sent)
    assert any("loom.org_admins" in sql for sql, _ in client.sent)


async def _speaker_census(client: _SettingsRecorder) -> None:
    """The speaker erasure's census of one decision the saga recorded."""

    async def recorded(kind: str, namespace: str | None, **_: Any) -> AsyncIterator[list[Item]]:
        if kind == "decision":
            yield [decision_item(("docs", "notes", "-", "-", "decision-1"))]

    run = SimpleNamespace(
        org="acme",
        scope=SimpleNamespace(namespaces=()),
        recorded=recorded,
        person=HashedPerson("acme", frozenset(), frozenset(), frozenset()),
        principals={},
    )
    await speaker_saga.speaker_residue(run)  # type: ignore[arg-type]


async def _speaker_release(client: _SettingsRecorder) -> None:
    """The speaker runner of a released hold, which reports a document erased."""
    doc = "doc://acme/meetings/planning"

    async def entry(org: str, namespace: str, entry_id: str) -> SimpleNamespace:
        return SimpleNamespace()

    rows = [{"source_uri": doc, "suppression_entry": "entry-1"}]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(speaker_entries, "entry", entry)
        await speaker_saga.erase_released("acme", "docs", [doc], erasure_id="e-1", rows=rows)


async def _hold_release_residue(client: _SettingsRecorder) -> None:
    """The count of a released document's rows that the release runner reads before
    reporting it erased."""
    doc_filter = include(chunks, [("docs", "doc://a")], [1], [11], [])
    assert doc_filter is not None
    keys = ReleaseKeys(doc_filter, versions={11: "doc://a"})
    await census.document_residue("acme", "namespace", "docs", keys, ch=client)  # type: ignore[arg-type]


async def _org_deletion_count(client: _SettingsRecorder) -> None:
    """The count that closes an org's deletion once it reads zero."""
    record = Deletion(org="acme", stop_from=datetime(2026, 1, 1), d_s=0.0, step=org_delete.COUNT)

    async def saved(_record: Deletion) -> None:
        return None

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(org_delete.org_admins, "local", lambda: True)
        patch.setattr(org_delete.store, "save", saved)
        await org_delete._count(org_delete._Pass([record], 60, record.stop_from))
    assert record.step == org_delete.CLOSE


async def _provisioning_decision(client: _SettingsRecorder) -> None:
    """A name of a token of `acme` decided in `globex` on a cell that requires
    provisioning, as far as the link-time read, whose row refuses the token."""
    address = "ada@example.com"
    account = {"account_count": 1, "account_bytes": len(address), "accounts": [(address, 1)]}

    async def owners(sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        client._record(sql, None)
        return [{"owner": "ada", "oversized": 0}]

    async def one_row(sql: str, params: Any = None, **_: Any) -> dict[str, Any]:
        client._record(sql, None)
        return account  # the link-time read asks only whether a row came back

    async def unkept(key: tuple[Any, ...], read: Callable[[str], Awaitable[bool]]) -> bool:
        return await read(str(key[-1]))  # no memo: a kept answer sends no statement

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(client, "query_all", owners)
        patch.setattr(client, "query_one", one_row)
        patch.setattr(scim_people, "requires_provisioning", lambda: True)
        patch.setattr(authz, "_remembered", unkept)
        assert await scim_people.refuses_subject("ada", org="globex", home="acme", issued_at=0)
    assert "loom.sso_links" in client.sent[-1][0]


async def _scim_deactivation(client: _SettingsRecorder) -> None:
    """The SCIM deactivation check of one address under the ClickHouse authority, whose
    row refuses the address."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(scim.pg, "enabled", lambda: False)
        assert await scim.any_deactivated(["ada@example.com"], org="acme")
    assert "loom.scim_users" in client.sent[-1][0]


async def _restricted_rows(read: Callable[[], Awaitable[Any]]) -> None:
    """A read of the restricted or closed directory rows, which every restricted check
    stands on, with no snapshot kept: a fresh one answers with no statement."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(namespace_classification, "_cache", {})
        patch.setattr(namespace_classification, "_closed", {})
        await read()


_ITEM = source_retirements.Retirement("acme", "docs", "notes", "s1", "mcp", "docs")
_SPEC = "a" * 64
_HANDLE = "lh_t5m2k0_" + "0" * 32
_JOB = "ai_" + "0" * 24
_HEAD = MemoryRow(
    memory_id="22222222-2222-2222-2222-222222222222",
    org="acme",
    namespace="team",
    agent="a",
    user_id="-",
    session_id="-",
    memory_key="deploy_day",
    memory_type="semantic",
    value="Tuesday",
    version=1,
    expires_at=None,
    confidence=1.0,
    pinned=False,
    created_at=datetime(2026, 1, 1),
)


async def _deleted_item_retraction(client: _SettingsRecorder) -> None:
    """A deleted item's retraction: the reads of its live links, aliases and record,
    which choose what it tombstones."""
    gone = item_links_write.Entry(
        ItemRef("acme", "docs", "kb://acme/notes.md", 1),
        Writer(actor="ops@example.com", source_class=""),
    )
    await item_links_write._retract("acme", "docs", [gone], item_links_write.EVERY_ASSERTER)


# Each decision funnel, driven against the recording client.
FUNNELS: dict[str, Callable[[_SettingsRecorder], Awaitable[Any]]] = {
    "erasure residue census": lambda c: census.residue_census(
        "acme",
        "user_id",
        "ada",
        ch=c,  # type: ignore[arg-type]
        spellings=["ada"],
    ),
    "speaker erasure census": _speaker_census,
    "speaker release runner": _speaker_release,
    "hold release residue": _hold_release_residue,
    "directory spellings": lambda c: aliases.spellings("acme", "ada@example.com"),
    # The grants a widening's confirm hashes.
    "namespace grants": lambda c: direct_roles.namespace_grants("acme", "team"),
    # The spellings naming a person, verified aliases too, whether one admits them, and the
    # check an alias write runs.
    "verified aliases": lambda c: aliases.verified_tie("acme", "ada", ch=c),
    "alias admission": lambda c: alias_rows.admitted("acme", {("ada", "ada2@example.com")}, c),
    "alias claim check": lambda c: alias_rows.check(
        "acme", [AliasClaim("ada", "ada2@example.com", alias_rows.ADMIN, alias_rows.PENDING)]
    ),
    # The addresses a user erasure takes as the user's, which find the aliases it deletes.
    "erased user's alias addresses": lambda c: alias_rows.addresses_of(
        "acme", ["ada", "ada@example.com"], c
    ),
    "org deletion count": _org_deletion_count,
    "provisioning decision": _provisioning_decision,
    "scim deactivation check": _scim_deactivation,
    "revocation refresh": lambda c: revocation.refresh(),
    "revocation keyed read": lambda c: revocation._read_revocations(["ada-token"]),
    "revocation outright read": lambda c: revocation.revoked_outright("ada-token"),
    "grant load": lambda c: grant_cache._load(("acme", "ada@example.com"), None, None),
    "restricted namespaces of an org": lambda c: _restricted_rows(
        lambda: namespace_classification.restricted_set("acme")
    ),
    "restricted namespaces of several orgs": lambda c: _restricted_rows(
        lambda: namespace_classification.restricted_sets(["acme", "globex"])
    ),
    "mirror permission check": _mirror_check,
    "mirror access set admission": _mirror_admission,
    "fresh read access check": _fresh_access_check,
    "access explanation": _access_explanation,
    "retirement page": lambda c: source_retirements.page(("", ""), ch=c),  # type: ignore[arg-type]
    "retirement pending": lambda c: source_retirements.pending(_ITEM, ch=c),  # type: ignore[arg-type]
    "retirement switches": lambda c: switched_in(  # type: ignore[arg-type]
        "acme", ["docs", "wiki"], limit=5, ch=c
    ),
    "removal copy page": lambda c: source_governance.stored_addresses(
        "acme",
        "docs",
        "s1",
        after="",
        page=500,
        ch=c,  # type: ignore[arg-type]
    ),
    "restorable copy page": lambda c: source_store.deleted_copies(
        "acme",
        "docs",
        tag="source:notes",
        since=datetime(2026, 1, 1),
        after="",
        limit=500,
        ch=c,  # type: ignore[arg-type]
    ),
    "removal change read": lambda c: source_controls.removal_change_of(
        "acme",
        "docs",
        "notes",
        "s1",
        ch=c,  # type: ignore[arg-type]
    ),
    "idempotency replay": lambda c: idempotency._stored("key-1"),
    "transcription quota read": lambda c: transcribed_audio.seconds_today(
        "acme",
        "docs",
        operation="worker.knowledge_transcribe",
        private=False,
        ch=c,  # type: ignore[arg-type]
    ),
    "control state read": lambda c: control_state.KeeperControlState(c).read("f:k"),
    "control state prefix read": lambda c: control_state.KeeperControlState(c).read_prefix("f:"),
    # A reconcile after a Postgres restore ends a transfer by this read.
    "transfer org index": lambda c: instance_transfers.indexed_orgs(["t-1"], ch=c),  # type: ignore[arg-type]
    "archive import job": lambda c: archive_imports.job("acme", "docs", "chat", _JOB, ch=c),  # type: ignore[arg-type]
    "archive import jobs of a source": lambda c: archive_imports.jobs_of(
        "acme",
        "docs",
        "chat",
        ch=c,  # type: ignore[arg-type]
    ),
    "archive import jobs of an org": lambda c: archive_imports.active_in_org("acme", ch=c),  # type: ignore[arg-type]
    "archive import copies": lambda c: archive_imports.import_copies(
        "acme",
        "docs",
        "chat://acme/",
        "src:chat",
        _JOB,
        after="",
        ch=c,  # type: ignore[arg-type]
    ),
    "source copies": lambda c: source_store.every_copy("acme", "docs", "source:notes", ch=c),  # type: ignore[arg-type]
    "source copies at addresses": lambda c: source_store.revisions_at(
        "acme",
        "docs",
        "source:notes",
        ["kb://acme/notes.md"],
        ch=c,  # type: ignore[arg-type]
    ),
    "source revalidation page": lambda c: source_store.revalidation_page(
        "acme",
        "docs",
        "source:notes",
        "",
        500,
        ch=c,  # type: ignore[arg-type]
    ),
    "source document count": lambda c: source_store.count_documents(
        "acme", "docs", "source:notes", ch=c
    ),  # type: ignore[arg-type]
    "keyed revision replay": lambda c: history.revision_by_client_op(_HEAD, "key-1", since=0, ch=c),  # type: ignore[arg-type]
    "live source head": lambda c: live_sources.head("acme", "team", "events", ch=c),  # type: ignore[arg-type]
    "live source count": lambda c: live_sources.count_namespace("acme", "team", ch=c),  # type: ignore[arg-type]
    # The hosts the outbound host check lists for an org's live calls.
    "live approved hosts": lambda c: live_sources.approved_hosts(ch=c),  # type: ignore[arg-type]
    # What an approval activates, and which operations and card texts a caller is shown.
    "live spec rows": lambda c: live_specs.rows("acme", "team", "events", _SPEC, ch=c),  # type: ignore[arg-type]
    "live active operations": lambda c: live_specs.active_operations(
        "acme",
        [("team", "events", _SPEC)],
        ch=c,  # type: ignore[arg-type]
    ),
    "live spec headers": lambda c: live_specs.headers(
        "acme",
        [("team", "events", _SPEC)],
        ch=c,  # type: ignore[arg-type]
    ),
    # Which stored pages of a cut live result a caller is served, and whether the org may
    # store another.
    "live handle pages": lambda c: live_handles.pages("acme", _HANDLE, "p" * 64, 0, 1000, ch=c),  # type: ignore[arg-type]
    "live handle rows": lambda c: live_handles.page_rows("acme", _HANDLE, "p" * 64, [0], ch=c),  # type: ignore[arg-type]
    "live handle head": lambda c: live_handles.head("acme", _HANDLE, 900, ch=c),  # type: ignore[arg-type]
    "live handle org bytes": lambda c: live_handles.org_bytes("acme", ch=c),  # type: ignore[arg-type]
    # A document write lets a value back into its text by a person's decision, and keeps
    # the held rows whose placeholders its text still holds.
    "held value decisions": lambda c: held_items.decisions_for(
        "acme",
        "docs",
        ["kb://acme/notes.md"],
        ch=c,  # type: ignore[arg-type]
    ),
    "held values a text keeps": lambda c: held_items.held_by_ref(
        "acme",
        "docs",
        "kb://acme/notes.md",
        ["0123abcd"],
        ch=c,  # type: ignore[arg-type]
    ),
    # A write that does not land puts these back; a move copies these where it goes.
    "held rows a write replaces": lambda c: held_items.stored_rows(
        "acme",
        "docs",
        [("kb://acme/notes.md", "0123abcd")],
        ch=c,  # type: ignore[arg-type]
    ),
    "held rows a move copies": lambda c: held_items.rows_of(
        "acme",
        "docs",
        "kb://acme/notes.md",
        ch=c,  # type: ignore[arg-type]
    ),
    # A namespace admin releases or purges the held row this answers, and a purge keeps
    # the document's decisions these read.
    "held item an admin decides": lambda c: held_items.item(
        "acme",
        "docs",
        "wiki",
        "0123456789abcdef01234567",
        ch=c,  # type: ignore[arg-type]
    ),
    "held decisions a purge keeps": lambda c: held_items.carry_decisions(
        "acme",
        "docs",
        {"kb://acme/notes.md": 3},
        ch=c,  # type: ignore[arg-type]
    ),
    # A person erasure judges each decision by these two.
    "decision version read": lambda c: decision_versions_read.versions(
        "acme", "team", ["decision:" + "a" * 32], with_proposals=True
    ),
    "decision people read": lambda c: decision_people_read.naming(
        "acme", ["team"], ["k1"], limit=10
    ),
    # A source's removal and a deleted item's retraction choose the link rows they retract.
    "removed source's link retraction": lambda c: item_links.retract_source_rows(
        "acme",
        "docs",
        "notes",
        ("field:",),
        actor="ops@example.com",
        now_ns=1,
        ch=c,  # type: ignore[arg-type]
    ),
    "deleted item's link retraction": _deleted_item_retraction,
    # The owners of a kind's keys decide which records an origin may write.
    "entity record owners": lambda c: entity_records.owners(
        "acme",
        "team",
        "service",
        ["billing"],
        ch=c,  # type: ignore[arg-type]
    ),
    # A namespace erasure's receipt counts the transcriptions it cuts by this read.
    "open transcriptions of an erased namespace": lambda c: ingestions.open_in_lane(
        "acme",
        ["team", "acl-" + "0" * 24],
        lane=Lane.TRANSCRIBE,
        ch=c,  # type: ignore[arg-type]
    ),
}


@pytest.mark.claim_cap  # the grant cache reads through its own statement here
@pytest.mark.parametrize("funnel", sorted(FUNNELS))
async def test_every_statement_of_a_decision_funnel_sends_the_cache_off(
    funnel: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _SettingsRecorder()
    for module in (
        "server.core.ch",
        "server.core.idempotency",
        "server.auth.scim",
        "server.auth.alias_rows",
    ):
        monkeypatch.setattr(f"{module}.get_client", lambda: client)
    await FUNNELS[funnel](client)
    assert client.sent, "the funnel sent no statement"
    on = [sql for sql, sent in client.sent if sent.get("use_query_condition_cache") != 0]
    assert on == [], on
    assert not ch.decision_reads_var.get()


async def test_the_mirror_candidate_stream_keeps_the_condition_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stream reads under `sequential_reads()` and keeps the cache: a short stream loses
    hits but admits none, since every candidate it yields still passes the mirror's
    permission check."""
    client = _SettingsRecorder()
    monkeypatch.setattr(source_search.store, "get_client", lambda: client)
    monkeypatch.setattr(source_search.pg, "enabled", lambda: False)
    plan = SimpleNamespace(
        discovery_sources={("acl-mirror", "s1"): "docs"},
        discovery_reader=None,
        failed=False,
        unread=False,
    )
    query = HybridSearchQuery("acme", ("docs",), "notes", [1.0], 2, tokens=["notes"])
    assert await source_search.collect_leg(plan, query, "semantic", limit=2) == []  # type: ignore[arg-type]
    assert not plan.failed
    [(_sql, sent)] = client.sent
    assert sent["select_sequential_consistency"] == 1
    assert "use_query_condition_cache" not in sent
