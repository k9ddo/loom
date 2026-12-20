"""Under the Postgres authority a governed write whose head refuses text Postgres cannot store
(a NUL character, a lone surrogate) refuses it before `governance_journal.governed_write`, so
the journal reads and records nothing for a change that never commits; a storable row goes
through the journal to the head as before. ClickHouse-only stores such text and writes the
row."""

from __future__ import annotations

import contextlib
import dataclasses
from collections.abc import AsyncIterator, Awaitable
from datetime import UTC, datetime
from typing import Any

import pytest

from server.auth import (
    grant_claims,
    machines,
    namespace_rows,
    pg_machines,
    pg_service_accounts,
    pg_sso_links,
    self_signup,
    sso_links,
)
from server.auth.delegation import Delegated
from server.code.app.index import maintainers, repo_registry
from server.code.store.index import CodeRepo
from server.core import (
    governance_journal,
    grant_cache,
    mode_steps,
    pg,
    pg_code_repos,
    pg_grants,
    pg_groups,
    pg_registry,
)
from server.core.errors import ValidationError
from server.identity.api.models import NamespaceTypeConfig
from server.identity.app import me_service_accounts, namespace
from server.identity.domain.invites import Invite
from server.identity.store import collections, grants, invites, pg_invites
from server.knowledge.store import pg_sources, sources
from server.memory.app.namespace_types import declared_row
from tests.unit import test_knowledge_sources_ch_path as ch_path
from tests.unit.ch_fake import RecordingCH

ORG = "acme"
NUL = "a\x00b"
SURROGATE = "\ud800"
AT = datetime(2026, 1, 2, tzinfo=UTC)

Log = list[tuple[str, str]]


@pytest.fixture
def journal(monkeypatch: pytest.MonkeyPatch) -> Log:
    """Each governed write's table, each record it writes by effect and each head write, in
    order."""
    log: Log = []
    real = governance_journal.governed_write

    async def governed_write(table: str, rows: Any, write: Any, **kwargs: Any) -> Any:
        log.append(("journal", table))
        return await real(table, rows, write, **kwargs)

    async def record(found: list[Any], *, pg_conn: Any = None) -> list[str]:
        log.extend(("record", c.effect) for c in found)
        return [c.record_id for c in found]

    monkeypatch.setattr(governance_journal, "governed_write", governed_write)
    monkeypatch.setattr(governance_journal, "record", record)
    monkeypatch.setattr(governance_journal, "_actor", lambda: "user:ops")
    return log


@pytest.fixture
def postgres(journal: Log, monkeypatch: pytest.MonkeyPatch) -> Log:
    """Postgres mode, whose journal store is Postgres, with every copy step passed and no
    stored row unless a test names one (`_stored`)."""

    async def ready(step: str) -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(mode_steps, "ready", ready)
    _stored(monkeypatch)
    return journal


@pytest.fixture
def clickhouse(journal: Log, monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    """ClickHouse-only with no journal store: the client every write goes to, with a version
    for each read of one."""
    monkeypatch.setattr(pg, "enabled", lambda: False)

    async def changed(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(grant_cache, "changed", changed)
    ch = RecordingCH(strict=False).on("max(version)", [{"v": 7}])
    return ch.install(monkeypatch, "server.auth.sso_links")


def _stored(monkeypatch: pytest.MonkeyPatch, *rows: dict[str, Any]) -> None:
    """The stored rows the journal compares a write with."""

    async def held(*args: Any) -> list[dict[str, Any]]:
        return list(rows)

    monkeypatch.setattr(governance_journal, "_held", held)


def _head(monkeypatch: pytest.MonkeyPatch, log: Log, owner: Any, name: str, answer: Any = None):
    """`owner.name` as a head write that logs its name and sends nothing."""

    async def write(*args: Any, **kwargs: Any) -> Any:
        log.append(("head", name))
        return answer

    monkeypatch.setattr(owner, name, write)


async def _refused(log: Log, write: Awaitable[Any]) -> None:
    with pytest.raises(ValidationError):
        await write
    assert log == []  # the journal never ran: no stored read, no record


class _RefusingClickHouse:
    """A ClickHouse client that fails any statement: Postgres mode sends it none."""

    async def query_all(self, *a: Any, **k: Any) -> Any:
        raise AssertionError("no ClickHouse statement under Postgres")

    query_one = execute = insert = query_all


NO_CH: Any = _RefusingClickHouse()


# -- the repository registry ----------------------------------------------------------------


def _repo(created_by: str) -> dict[str, Any]:
    return {
        "org": ORG,
        "namespace": "code-a",
        "classification": "restricted",
        "created_by": created_by,
    }


async def test_a_repository_row(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, {**_repo("ann"), "classification": "standard"})
    await _refused(postgres, CodeRepo(NO_CH).insert_code_repo_row(_repo(NUL)))
    _head(monkeypatch, postgres, pg_code_repos, "put")
    await CodeRepo(NO_CH).insert_code_repo_row(_repo("ann"))
    assert postgres == [("journal", "loom.code_repos"), ("record", "restrictive"), ("head", "put")]


async def test_clickhouse_only_writes_the_repository_row(clickhouse: RecordingCH) -> None:
    await CodeRepo(clickhouse).insert_code_repo_row(_repo(NUL))
    assert clickhouse.inserted("loom.code_repos") == [_repo(NUL)]


async def _access(created_by: str, ch: Any) -> None:
    cfg = repo_registry.row_to_config({"org": ORG, "namespace": "code-a", "repo": "o/a"})
    await repo_registry.upsert_access(
        cfg,
        classification="restricted",
        join_policy="closed",
        created_by=created_by,
        current={"org": ORG, "namespace": "code-a", "join_policy": "open", "active": True},
        ch=ch,
    )


async def test_an_access_change(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, {"org": ORG, "namespace": "code-a", "join_policy": "open", "active": True})
    await _refused(postgres, _access(SURROGATE, NO_CH))
    _head(monkeypatch, postgres, pg_code_repos, "change_access", True)
    await _access("ann", NO_CH)
    assert postgres == [
        ("journal", "loom.code_repos"),
        ("record", "restrictive"),
        ("head", "change_access"),
    ]


async def test_clickhouse_only_writes_the_access_row(clickhouse: RecordingCH) -> None:
    await _access(SURROGATE, clickhouse)
    (row,) = clickhouse.inserted("loom.code_repos")
    assert row["created_by"] == SURROGATE and row["join_policy"] == "closed"


# -- the document-source registry -----------------------------------------------------------


async def test_a_document_source(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    src = ch_path.SOURCE
    _stored(
        monkeypatch, {"org": src.org, "namespace": src.namespace, "name": src.name, "active": True}
    )
    retired = dataclasses.replace(src, active=False)
    await _refused(postgres, sources.insert_source(dataclasses.replace(retired, created_by=NUL)))
    _head(monkeypatch, postgres, pg_sources, "upsert")
    await sources.insert_source(retired, ch=NO_CH)
    assert postgres == [
        ("journal", "loom.knowledge_sources"),
        ("record", "restrictive"),
        ("head", "upsert"),
    ]


async def test_clickhouse_only_writes_the_document_source(clickhouse: RecordingCH) -> None:
    src = dataclasses.replace(ch_path.SOURCE, active=False, created_by=NUL)
    await sources.insert_source(src, ch=clickhouse)
    (row,) = clickhouse.inserted("loom.knowledge_sources")
    assert row["created_by"] == NUL and not row["active"]


# -- grants ---------------------------------------------------------------------------------


def _grant(granted_by: str) -> dict[str, Any]:
    return {
        "org": ORG,
        "namespace": "team",
        "subject": "ann",
        "role": "reader",
        "granted_at": AT,
        "granted_by": granted_by,
        "revoked_at": None,
        "version": 5,
    }


async def test_a_revocation(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, _grant("bob"))
    await _refused(postgres, grants.insert_row({**_grant(NUL), "revoked_at": AT}, ch=NO_CH))
    _head(monkeypatch, postgres, pg_grants, "write")
    await grants.insert_row({**_grant("bob"), "revoked_at": AT}, ch=NO_CH)
    assert postgres == [
        ("journal", "loom.namespace_grants"),
        ("record", "restrictive"),
        ("head", "write"),
    ]


async def test_clickhouse_only_writes_the_revocation(clickhouse: RecordingCH) -> None:
    revoked = {**_grant(NUL), "revoked_at": AT}
    await grants.insert_row(revoked, ch=clickhouse)
    assert clickhouse.inserted("loom.namespace_grants") == [revoked]


async def test_an_owner_grant(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    await _refused(postgres, self_signup.insert_owner_grant(ORG, "team", NUL, ch=NO_CH))
    _head(monkeypatch, postgres, pg_grants, "write")
    await self_signup.insert_owner_grant(ORG, "team", "ann", ch=NO_CH)
    assert postgres == [("journal", "loom.namespace_grants"), ("head", "write")]


async def test_clickhouse_only_writes_the_owner_grant(clickhouse: RecordingCH) -> None:
    await self_signup.insert_owner_grant(ORG, "team", NUL, ch=clickhouse)
    (row,) = clickhouse.inserted("loom.namespace_grants")
    assert row["subject"] == row["granted_by"] == NUL


def _unclaimed(*args: Any) -> contextlib.AbstractAsyncContextManager[None]:
    @contextlib.asynccontextmanager
    async def held() -> AsyncIterator[None]:
        yield

    return held()


async def _maintainer(granted_by: str, ch: Any, monkeypatch: pytest.MonkeyPatch) -> int:
    async def no_row(*args: Any) -> None:
        return None

    async def wanted(client: Any, org: str, row: dict[str, Any], *rest: Any) -> dict[str, Any]:
        return row

    monkeypatch.setattr(grant_claims, "admins_change", _unclaimed)
    monkeypatch.setattr(grant_claims, "grant_change", _unclaimed)
    monkeypatch.setattr(maintainers, "_grant_row", no_row)
    planned = [{**_grant(granted_by), "role": "admin", "revoked_at": AT}]
    return await maintainers._write_under_claims(ch, ORG, planned, wanted, [], hold_repo=None)


async def test_a_maintainer_revoke(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, {**_grant("repo-sync"), "role": "admin"})
    await _refused(postgres, _maintainer(NUL, NO_CH, monkeypatch))
    _head(monkeypatch, postgres, pg_grants, "write_versioned", 1)
    assert await _maintainer("repo-sync", NO_CH, monkeypatch) == 1
    assert postgres == [
        ("journal", "loom.namespace_grants"),
        ("record", "restrictive"),
        ("head", "write_versioned"),
    ]


async def test_clickhouse_only_writes_the_maintainer_revoke(
    clickhouse: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert await _maintainer(NUL, clickhouse, monkeypatch) == 1
    (row,) = clickhouse.inserted("loom.namespace_grants")
    assert row["granted_by"] == NUL and row["revoked_at"] == AT


# -- tokens, bots and links -----------------------------------------------------------------


async def _token(created_by: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async def no_lineage(org: str, name: str) -> None:
        return None

    monkeypatch.setattr(me_service_accounts, "hand_down_lineage", no_lineage)
    delegated = Delegated(
        org=ORG,
        namespaces=["team"],
        roles=["reader"],
        ns_roles=None,
        write_namespaces=None,
        read_scope="",
        read_user_id="",
        ttl_seconds=None,
        parents=[],
        parent_subjects=[],
        parent_iats=[],
        creator="ann",
        is_service_account=True,
    )
    await me_service_accounts.save_token(
        "ci", "sa:ci-abc123", delegated, created_by=created_by, now=AT.replace(tzinfo=None)
    )


async def test_a_token(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    # The name held a revoked token with more roles: the new one narrows its roles and lifts
    # the revocation.
    _stored(
        monkeypatch,
        {
            "org": ORG,
            "name": "ci",
            "namespaces": ["team"],
            "roles": ["reader", "writer"],
            "revoked_at": AT,
        },
    )
    await _refused(postgres, _token(SURROGATE, monkeypatch))
    _head(monkeypatch, postgres, pg_service_accounts, "upsert")
    await _token("ann", monkeypatch)
    assert postgres == [
        ("journal", "loom.service_accounts"),
        ("record", "restrictive"),
        ("head", "upsert"),
        ("record", "widening"),
    ]


async def test_clickhouse_only_writes_the_token(
    clickhouse: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _token(SURROGATE, monkeypatch)
    (row,) = clickhouse.inserted("loom.service_accounts")
    assert row["created_by"] == SURROGATE and row["version"] == 7


def _bot(updated_by: str) -> Any:
    return {
        "name": "ci-bot",
        "org": ORG,
        "ns_roles": [("team", "writer")],
        "public_keys": "",
        "issuer": "https://issuer.example",
        "audience": "loom",
        "claims": {"repo": "o/a"},
        "agent_claim": "",
        "jwks_uri": "",
        "max_token_s": 3600,
        "max_agents": 0,
        "max_access_token_s": 3600,
        "platform_admin": False,
        "updated_by": updated_by,
    }


async def _save_bot(updated_by: str, ch: Any = None) -> None:
    await machines.save(_bot(updated_by), by=updated_by, active=False, ch=ch)


async def test_a_bot(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, {**_bot("admin"), "active": 1})
    await _refused(postgres, _save_bot(NUL))
    _head(monkeypatch, postgres, pg_machines, "save", True)
    await _save_bot("admin")
    assert postgres == [
        ("journal", "loom.machine_identities"),
        ("record", "restrictive"),
        ("head", "save"),
    ]


async def test_clickhouse_only_writes_the_bot(clickhouse: RecordingCH) -> None:
    await _save_bot(NUL, clickhouse)
    (row,) = clickhouse.inserted("loom.machine_identities")
    assert row["updated_by"] == NUL and row["active"] == 0


async def test_an_unlink(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, {"email": "ann@x.io", "org": ORG, "namespace": "team", "linked": True})
    await _refused(postgres, sso_links.unlink("ann@x.io", [(ORG, "team")], NUL))
    _head(monkeypatch, postgres, pg_sso_links, "write")
    await sso_links.unlink("ann@x.io", [(ORG, "team")], "admin")
    assert postgres == [("journal", "loom.sso_links"), ("record", "restrictive"), ("head", "write")]


async def test_clickhouse_only_writes_the_unlink(
    clickhouse: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(grant_cache, "announced", _unclaimed)
    await sso_links.unlink("ann@x.io", [(ORG, "team")], NUL)
    (row,) = clickhouse.inserted("loom.sso_links")
    assert row["linked_by"] == NUL and row["linked"] == 0


# -- the namespace directory, the collection tree and invitations ---------------------------


def _namespace(description: str) -> dict[str, Any]:
    return {
        "org": ORG,
        "namespace": "team",
        "classification": "restricted",
        "description": description,
    }


async def test_a_namespace_row(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, {**_namespace("the team"), "classification": "standard"})
    await _refused(postgres, namespace_rows.write(ORG, [_namespace(NUL)]))
    _head(monkeypatch, postgres, pg_registry, "write")
    await namespace_rows.write(ORG, [_namespace("the team")])
    assert postgres == [
        ("journal", "loom.namespaces"),
        ("record", "restrictive"),
        ("head", "write"),
    ]


class _Conn:
    """The row's transaction, as the types' statement sees it."""

    async def execute(self, *args: Any) -> str:
        return "INSERT 0 1"


def _types(memory_type: str) -> list[dict[str, Any]]:
    return [declared_row(ORG, "team", NamespaceTypeConfig(memory_type=memory_type), AT)]


async def _register(ch: Any, types: list[dict[str, Any]]) -> None:
    await namespace._write_registered(ch, ORG, _namespace("the team"), types, rule_changed=False)


async def test_a_namespace_registration(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    async def write(rows: Any, *, grants: bool = False, beside: Any = None) -> None:
        postgres.append(("head", "write"))
        await beside(_Conn())  # the types, in the row's transaction

    monkeypatch.setattr(pg_registry, "write", write)
    _stored(monkeypatch, {**_namespace("the team"), "classification": "standard"})
    await _refused(postgres, _register(NO_CH, _types(NUL)))
    await _register(NO_CH, _types("note"))
    assert postgres == [
        ("journal", "loom.namespaces"),
        ("record", "restrictive"),
        ("head", "write"),
    ]


async def test_clickhouse_only_writes_the_registered_row(clickhouse: RecordingCH) -> None:
    # ClickHouse-only writes the types after the admin grant, in the handler.
    await _register(clickhouse, _types(NUL))
    assert clickhouse.inserted("loom.namespaces") == [_namespace("the team")]


async def test_a_namespace_autoregistration(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    await _refused(postgres, namespace_rows.write(ORG, [_namespace(NUL)], autoregister=True))
    _head(monkeypatch, postgres, pg_registry, "autoregister", [])
    await namespace_rows.write(ORG, [_namespace("the team")], autoregister=True)
    assert postgres == [("journal", "loom.namespaces"), ("head", "autoregister")]


async def test_clickhouse_only_writes_the_namespace_row(clickhouse: RecordingCH) -> None:
    await namespace_rows.write(ORG, [_namespace(NUL)], ch=clickhouse)
    assert clickhouse.inserted("loom.namespaces") == [_namespace(NUL)]


def _collection(owner: str) -> dict[str, Any]:
    return collections.collection_row(ORG, "col-a", owner=owner, created_at=AT)


async def test_a_collection_row(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, _collection("ann"))
    await _refused(postgres, collections.write_rows([_collection(NUL)], ch=NO_CH))
    _head(monkeypatch, postgres, pg_groups, "write_collections")
    await collections.write_rows([_collection("bob")], ch=NO_CH)  # re-owned
    assert postgres == [
        ("journal", "loom.collections"),
        ("record", "restrictive"),
        ("head", "write_collections"),
    ]


async def test_clickhouse_only_writes_the_collection_row(clickhouse: RecordingCH) -> None:
    row = _collection(NUL)
    await collections.write_rows([row], ch=clickhouse)
    assert clickhouse.inserted("loom.collections") == [row]


def _invite(email: str) -> Invite:
    return Invite(ORG, "team", "a" * 64, email, "reader", "ann", AT, 1_900_000_000)


async def test_an_invitation(postgres: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    _stored(monkeypatch, _invite("bob@x.io").row())
    await _refused(postgres, invites.put(_invite(NUL).cancelled()))
    _head(monkeypatch, postgres, pg_invites, "put")
    await invites.put(_invite("bob@x.io").cancelled())
    assert postgres == [
        ("journal", "loom.namespace_invites"),
        ("record", "restrictive"),
        ("head", "put"),
    ]


async def test_clickhouse_only_writes_the_invitation(clickhouse: RecordingCH) -> None:
    await invites.put(_invite(NUL), ch=clickhouse)
    assert clickhouse.inserted("loom.namespace_invites") == [{**_invite(NUL).row(), "version": 7}]
