"""`loom reconcile` after a restore: what runs again, in which order, and what refuses."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.cli import restore as cli_restore
from server.core import jobs, leases
from server.core.principals import personal_name
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.erasure.app import replay
from server.erasure.app.saga_steps import (
    CH_AUTHORITY_STEPS,
    NAMESPACE_STEPS,
    PG_AUTHORITY_STEPS,
    PG_ONLY_STEPS,
    USER_STEPS,
)
from server.erasure.store.ledger import trusted_row as _trusted_row
from server.knowledge.app import (
    latch_boot,
    source_states_boot,
    sources_boot,
    state_restore,
    thread_rebuild,
)
from server.knowledge.app import restore_reconcile as knowledge_reconcile
from server.knowledge.domain.restore import RestoreRefused
from server.knowledge.domain.sources import KnowledgeSource
from server.memory.app import code_link_cursors, offload_restore
from server.memory.store import restore_backlog
from server.settings import settings
from tests.unit import clickhouse_local
from tests.unit.clock_fake import ManualClock

pytestmark = pytest.mark.usefixtures("no_mirrors")

# Taken before `_restored_reads` stands in for them, for the cases that run them.
_LATER_WRITES = replay.later_writes
_RESTORE_RESET = index_state.request_restore_reset
_BUILD_STATES = index_state.build_states


def _names(steps: Any) -> set[str]:
    return {name for name, _ in steps}


# A user's access steps: each Postgres step, and the ClickHouse step it runs ahead of. The
# grants' step and the invitations' both run ahead of `grants.revoke`.
_ACCESS = {
    "pg_grants.revoke": "grants.revoke",
    "pg_invites.forget_maker": "grants.revoke",
    "pg_groups.remove_member": "groups.remove_member",
    "pg_personal.retire": "personal.retire",
    "pg_collections.forget_owner": "collections.forget_owner",
}
# A user's email aliases: the head's step, and the ClickHouse step after it, both finding the
# rows by the user's spellings.
_ALIASES = {"pg_person_aliases.delete": "person_aliases.delete"}
# The user as a memory's verifier: the Postgres step, and the ClickHouse step after it, both
# finding the memories of any writer by the user's spellings.
_VERIFIERS = {"pg_verified_by.scrub": "verified_by.scrub"}


async def _zero_knowledge(*a: Any, **k: Any) -> int:
    return 0


@pytest.fixture(autouse=True)
def _restored_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """No knowledge source held or dataset lost, no restored ClickHouse row and no write
    Postgres holds after an erasure it lost, unless a case says so."""
    from server.erasure.store import ledger

    async def none(*a: Any, **k: Any) -> Any:
        return None

    async def no_sources() -> list[Any]:
        return []

    async def no_lost(after: datetime) -> list[Any]:
        return []

    async def no_rows(*a: Any, **k: Any) -> list[Any]:
        return []

    monkeypatch.setattr(replay, "later_writes", no_lost)
    monkeypatch.setattr(ledger, "trusted_row", none)
    monkeypatch.setattr(ledger, "mirror_mark", none)
    monkeypatch.setattr(ledger, "promote_mirror_mark", none)
    monkeypatch.setattr(knowledge_reconcile, "held_sources", no_sources)
    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", no_lost)
    # No document index state to reset.
    monkeypatch.setattr(index_state, "request_restore_reset", none)
    monkeypatch.setattr(index_state, "build_states", no_rows)

    # These cases isolate memory and erasure replay participants; their restored
    # store contains no connected accounts or crawl sources, and Postgres holds no
    # worker row.
    from server.knowledge.app import connected_restore, crawl_restore, worker_restore
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts
    from server.knowledge.store import pg_sources

    async def no_private_sources(*a: Any, **k: Any) -> None:
        pass

    async def no_owners(**k: Any) -> list[tuple[str, str]]:
        return []

    monkeypatch.setattr(worker_restore, "restore_all", no_private_sources)
    monkeypatch.setattr(connected_restore, "restore_all", no_private_sources)
    monkeypatch.setattr(crawl_restore, "restore_all", no_private_sources)
    monkeypatch.setattr(worker_accounts, "owner_identities", no_owners)
    monkeypatch.setattr(pg_sources, "worker_restore_inventory", no_rows)
    # Nor any document source sync row or registry row to copy, or source changed past
    # the point.
    monkeypatch.setattr(source_states_boot, "copy_at_boot", _zero_knowledge)
    monkeypatch.setattr(sources_boot, "copy_after_restore", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "request_full_listings", _zero_knowledge)

    # Nor any record head or projection record written past the point.
    from server.memory.app import records_boot

    async def no_records(*a: Any, **k: Any) -> tuple[int, int]:
        return 0, 0

    monkeypatch.setattr(records_boot, "reconcile_after_restore", no_records)


@pytest.fixture(autouse=True)
def _republication(monkeypatch: pytest.MonkeyPatch) -> None:
    """The journal covers the window, and the bulk republication sends nothing, unless a
    case says so."""
    from server.memory.app import restore_reconcile

    async def covers(after: datetime) -> bool:
        return True

    async def republish(after: datetime, ch: Any) -> restore_backlog.Republished:
        return restore_backlog.Republished(0, 0)

    monkeypatch.setattr(restore_reconcile, "covers", covers)
    monkeypatch.setattr(restore_reconcile, "republish", republish)


@pytest.fixture(autouse=True)
def _namespaces_mirror(monkeypatch: pytest.MonkeyPatch) -> None:
    """`reconcile` copies the namespace and repository registries, the grants, the groups and
    the tree to their heads if it must and rebuilds the registries' mirrors; no Postgres or
    ClickHouse here, and the namespace registry's mirror is owed no delivery."""
    from server.core import mode_steps, pg_code_repos, pg_mirrors, pg_registry

    async def nothing(*args: Any) -> int:
        return 0

    async def passed(steps: list[str]) -> list[str]:
        return []

    async def none_owed(table: str) -> pg_mirrors.Backlog:
        return pg_mirrors.Backlog(0, 0, None)

    monkeypatch.setattr(mode_steps, "run_once", nothing)
    monkeypatch.setattr(mode_steps, "open_steps", passed)
    monkeypatch.setattr(pg_registry, "rebuild_mirror", nothing)
    monkeypatch.setattr(pg_code_repos, "rebuild_mirror", nothing)
    monkeypatch.setattr(pg_mirrors, "backlog", none_owed)


@pytest.fixture(autouse=True)
def _registry_read(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """`reconcile` reads the code registry first; these cases read it."""
    from server.code.app.index import repo_registry

    answer = [True]

    async def read(ch: Any = None) -> bool:
        return answer[0]

    monkeypatch.setattr(repo_registry, "read_registry", read)
    return answer


@pytest.mark.parametrize(
    "scope_type, steps", [("user_id", USER_STEPS), ("namespace", NAMESPACE_STEPS)]
)
def test_a_clickhouse_restore_runs_every_step_but_each_authoritys_own(
    scope_type: str, steps: Any
) -> None:
    ran = _names(replay._replayed(scope_type, "clickhouse"))
    # Reconcile runs only under Postgres, where no pre-copy exists to reach.
    assert ran == _names(steps) - PG_AUTHORITY_STEPS - CH_AUTHORITY_STEPS
    # No census: Postgres holds the user's later writes, which a census would count.
    assert "verify.residue" not in ran


@pytest.mark.parametrize(
    "scope_type, steps", [("user_id", USER_STEPS), ("namespace", NAMESPACE_STEPS)]
)
def test_a_postgres_restore_runs_only_the_postgres_steps(scope_type: str, steps: Any) -> None:
    ran = _names(replay._replayed(scope_type, "postgres"))
    # The replay answers' cache has a Postgres copy the restore brought back.
    assert ran == _names(steps) & replay.PG_STEPS
    # Every Postgres-only step of the scope: the namespace's own have no user axis (the
    # suites', the vector index state's, the unsent task events' and the allowlist's, each
    # of which names user '-': `steps_pg.PG_NAMESPACE_ONLY`, and the source registry's), and
    # a user's access heads, aliases and attestations no namespace axis.
    namespace_only = {
        "pg_suites.delete",
        "pg_vector_state.delete",
        "pg_task_outbox.delete",
        "pg_curation.delete",
        "pg_knowledge_sources.retire",
        "pg_source_push.delete",
        "pg_knowledge_mirrors.forget",
    }
    other = namespace_only if scope_type == "user_id" else {*_ACCESS, *_ALIASES, *_VERIFIERS}
    assert PG_ONLY_STEPS - other <= ran and "idempotency.delete" in ran
    assert ("pg_vector_state.delete" in ran) == (scope_type == "namespace")
    # Not the capture of what the removed deliveries landed: ClickHouse holds what the
    # user wrote after the erasure, which would be refused.
    assert "memory.refusals.delivered" not in ran


@pytest.mark.parametrize("restored", ["clickhouse", "postgres"])
def test_a_replay_never_asks_a_worker(restored: Any) -> None:
    # A worker's secret mount is not a restored store, and the account rows Postgres
    # holds now may name tokens stored after the erasure.
    assert "worker_credentials.revoke" in _names(NAMESPACE_STEPS)
    assert "worker_credentials.revoke" not in _names(replay._replayed("namespace", restored))
    assert "worker_credentials.revoke" not in PG_ONLY_STEPS


def test_each_restore_replays_its_own_half_of_the_suites_erasure() -> None:
    """The suites' ClickHouse rows and Postgres rows are two steps: a Postgres restore
    undoes only the Postgres deletes, and a ClickHouse restore's replay run over Postgres
    would delete suites written after the erasure."""
    from server.erasure.store import steps_pg

    names = [n for n, _ in NAMESPACE_STEPS]
    assert names.index("knowledge_suites.delete") < names.index("pg_suites.delete")
    assert "pg_suites.delete" in PG_ONLY_STEPS
    pg_tables = ("pg:loom.suite_revisions", "pg:loom.suite_result_sets", "pg:loom.suite_drafts")
    assert {steps_pg.PG_CENSUS[t] for t in pg_tables} == {"pg_suites.delete"}
    on_postgres = _names(replay._replayed("namespace", "postgres"))
    on_clickhouse = _names(replay._replayed("namespace", "clickhouse"))
    assert "pg_suites.delete" in on_postgres and "knowledge_suites.delete" not in on_postgres
    assert "knowledge_suites.delete" in on_clickhouse and "pg_suites.delete" not in on_clickhouse


@pytest.mark.parametrize(
    "scope_type, steps", [("user_id", USER_STEPS), ("namespace", NAMESPACE_STEPS)]
)
def test_each_restore_replays_its_own_half_of_the_working_memory_erasure(
    scope_type: str, steps: Any
) -> None:
    """The blocks' Postgres rows go by a Postgres step before the ClickHouse working-memory
    step: a Postgres restore runs it alone, and a ClickHouse restore runs the ClickHouse
    step alone, never deleting a block written after the erasure."""
    from server.erasure.store import steps_pg

    names = [n for n, _ in steps]
    at = names.index("pg_working_memory.delete")
    assert "pg_working_memory.delete" in PG_ONLY_STEPS
    assert names.index("working_memory.tombstone") > at
    assert steps_pg.PG_CENSUS["pg:loom.working_memory"] == "pg_working_memory.delete"
    assert "pg:loom.working_memory" in steps_pg.pg_census(scope_type)
    on_postgres = _names(replay._replayed(scope_type, "postgres"))
    on_clickhouse = _names(replay._replayed(scope_type, "clickhouse"))
    assert "pg_working_memory.delete" in on_postgres
    assert "working_memory.tombstone" not in on_postgres
    assert "working_memory.tombstone" in on_clickhouse
    assert "pg_working_memory.delete" not in on_clickhouse


def test_the_working_memory_step_deletes_in_pages_and_marks_its_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each page is its own transaction under the erasure's refusal locks, and only the
    page that found the scope's last blocks marks the step; a user's page holds the user's
    locks, a namespace's page each namespace's own."""
    from server.core import pg
    from server.erasure.store import consent, steps_pg

    events: list[tuple[Any, ...]] = []
    left = {"ns-a": 3, "ns-b": 1, "u1": 3}

    class _Conn:
        @contextlib.asynccontextmanager
        async def transaction(self) -> Any:
            events.append(("begin",))
            yield
            events.append(("commit",))

        async def fetchval(self, sql: str, org: str, arg: str, limit: int) -> int:
            assert "DELETE FROM loom.working_memory" in sql and org == "o"
            deleted = min(left[arg], limit)
            left[arg] -= deleted
            events.append(("delete", arg, deleted))
            return deleted

    @contextlib.asynccontextmanager
    async def dedicated(**k: Any) -> Any:
        assert k == {"session_class": "long"}
        yield _Conn()

    async def lock_erasure(conn: Any, org: str, user_id: str | None = None) -> None:
        events.append(("lock_erasure", user_id))

    async def lock_namespaces(conn: Any, org: str, names: Any) -> None:
        events.append(("lock_namespaces", list(names)))

    async def mark(conn: Any, org: str) -> None:
        events.append(("mark",))

    policy = type("Policy", (), {"lock_erasure": lock_erasure, "lock_namespaces": lock_namespaces})
    monkeypatch.setattr(consent, "current_policy", lambda: policy)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    monkeypatch.setattr(steps_pg.settings, "pg_erasure_page_rows", 2)

    removed = asyncio.run(steps_pg.delete_pg_working_memory_by_namespace("o", ["ns-b", "ns-a"]))
    assert removed == 4
    page_a = [("lock_erasure", None), ("lock_namespaces", ["ns-a"])]
    assert events == [
        ("begin",), *page_a, ("delete", "ns-a", 2), ("commit",),
        ("begin",), *page_a, ("delete", "ns-a", 1), ("commit",),
        ("begin",), ("lock_erasure", None), ("lock_namespaces", ["ns-b"]),
        ("delete", "ns-b", 1), ("mark",), ("commit",),
    ]  # fmt: skip
    events.clear()
    assert asyncio.run(steps_pg.delete_pg_working_memory_by_user("o", "u1")) == 3
    assert events == [
        ("begin",), ("lock_erasure", "u1"), ("delete", "u1", 2), ("commit",),
        ("begin",), ("lock_erasure", "u1"), ("delete", "u1", 1), ("mark",), ("commit",),
    ]  # fmt: skip
    events.clear()
    assert asyncio.run(steps_pg.delete_pg_working_memory_by_user("o", "u\x00")) == 0
    assert events == []


def test_each_restore_replays_its_own_half_of_the_allowlist_erasure() -> None:
    """The allowlist's Postgres rows go by a Postgres step of the namespace scope before
    every ClickHouse step: a Postgres restore runs it alone, and a ClickHouse restore runs
    `curation.tombstone` alone, never deleting a pair allowed after the erasure. A user
    scope has neither: the pairs have no user."""
    from server.erasure.store import steps_pg

    names = [n for n, _ in NAMESPACE_STEPS]
    at = names.index("pg_curation.delete")
    assert "pg_curation.delete" in PG_ONLY_STEPS
    assert at == names.index("pg_working_memory.delete") + 1
    assert names.index("curation.tombstone") > at
    assert "pg_curation.delete" not in _names(USER_STEPS)
    assert steps_pg.PG_CENSUS["pg:loom.conflict_allowlist"] == "pg_curation.delete"
    assert "pg:loom.conflict_allowlist" in steps_pg.pg_census("namespace")
    assert "pg:loom.conflict_allowlist" not in steps_pg.pg_census("user_id")
    on_postgres = _names(replay._replayed("namespace", "postgres"))
    on_clickhouse = _names(replay._replayed("namespace", "clickhouse"))
    assert "pg_curation.delete" in on_postgres and "curation.tombstone" not in on_postgres
    assert "curation.tombstone" in on_clickhouse and "pg_curation.delete" not in on_clickhouse


def test_the_allowlist_step_deletes_in_pages_and_marks_its_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each page is its own transaction under the erasure's locks and the namespace's own,
    and only the page that found the last pairs marks the step."""
    from server.core import pg
    from server.erasure.store import consent, steps_pg

    events: list[tuple[Any, ...]] = []
    left = {"ns-a": 3, "ns-b": 1}

    class _Conn:
        @contextlib.asynccontextmanager
        async def transaction(self) -> Any:
            events.append(("begin",))
            yield
            events.append(("commit",))

        async def fetchval(self, sql: str, org: str, arg: str, limit: int) -> int:
            assert "DELETE FROM loom.conflict_allowlist" in sql and org == "o"
            assert "namespace = $2" in sql
            deleted = min(left[arg], limit)
            left[arg] -= deleted
            events.append(("delete", arg, deleted))
            return deleted

    @contextlib.asynccontextmanager
    async def dedicated(**k: Any) -> Any:
        assert k == {"session_class": "long"}
        yield _Conn()

    async def lock_erasure(conn: Any, org: str, user_id: str | None = None) -> None:
        events.append(("lock_erasure", user_id))

    async def lock_namespaces(conn: Any, org: str, names: Any) -> None:
        events.append(("lock_namespaces", list(names)))

    async def mark(conn: Any, org: str) -> None:
        events.append(("mark",))

    policy = type("Policy", (), {"lock_erasure": lock_erasure, "lock_namespaces": lock_namespaces})
    monkeypatch.setattr(consent, "current_policy", lambda: policy)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    monkeypatch.setattr(steps_pg.settings, "pg_erasure_page_rows", 2)

    removed = asyncio.run(steps_pg.delete_pg_curation_by_namespace("o", ["ns-b", "ns-a", "x\x00"]))
    assert removed == 4
    page_a = [("lock_erasure", None), ("lock_namespaces", ["ns-a"])]
    assert events == [
        ("begin",), *page_a, ("delete", "ns-a", 2), ("commit",),
        ("begin",), *page_a, ("delete", "ns-a", 1), ("commit",),
        ("begin",), ("lock_erasure", None), ("lock_namespaces", ["ns-b"]),
        ("delete", "ns-b", 1), ("mark",), ("commit",),
    ]  # fmt: skip
    events.clear()
    assert asyncio.run(steps_pg.delete_pg_curation_by_namespace("o\x00", "ns-a")) == 0
    assert events == []


class _CH:
    def __init__(self, live: int = 0, worker_rows: list[dict[str, Any]] | None = None) -> None:
        # worker_rows: what the worker inventory answers, which leaves assignments out.
        self.live, self.worker_rows = live, worker_rows or []
        self.unread = False  # the inventory read fails
        self.params: Any = None

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        assert "FROM loom.knowledge_sources" in sql and "GROUP BY org, connection_id" in sql
        if self.unread:
            raise ConnectionError("clickhouse unreachable: secret-marker")
        return self.worker_rows

    async def query_one(self, sql: str, params: Any = None) -> dict[str, int] | None:
        assert "worker_status" in sql
        self.params = params
        return {"n": self.live}


def _now() -> datetime:
    return datetime.now(UTC)


def test_a_point_in_the_future_refuses() -> None:
    later = _now() + timedelta(hours=1)
    assert "later than now" in asyncio.run(
        cli_restore._refusal("clickhouse", later, live=True, ch=_CH())
    )


def test_both_stores_restored_refuses() -> None:
    why = asyncio.run(cli_restore._refusal("both", _now(), live=False, ch=_CH()))
    assert "audit export" in why


def test_a_point_older_than_the_ledger_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "erasure_ledger_days", 7)
    old = _now() - timedelta(days=8)
    assert "LOOM_ERASURE_LEDGER_DAYS" in asyncio.run(
        cli_restore._refusal("clickhouse", old, live=False, ch=_CH())
    )


def test_the_ledger_days_stop_inside_what_the_clickhouse_ledger_reads() -> None:
    """Its reads keep `LIVE_LEDGER`'s days: a point past them would miss erasures. The
    catalog cannot import the erasure plane, so its bound is pinned here, as is the table's
    TTL that `pg_ledger.sweep` follows."""
    from server.erasure.domain.ledger_sql import LEDGER_TTL_DAYS, LIVE_LEDGER_DAYS
    from server.erasure.store.ledger import LIVE_LEDGER
    from server.settings.catalog import ErasureSettings

    field = ErasureSettings.model_fields["erasure_ledger_days"]
    most = next(m.le for m in field.metadata if getattr(m, "le", None) is not None)
    assert most == LIVE_LEDGER_DAYS
    assert f"INTERVAL {most} DAY" in LIVE_LEDGER
    assert field.default <= most
    assert f"TTL requested_at + toIntervalDay({LEDGER_TTL_DAYS})," in clickhouse_local.ddl(
        "erasure_requests"
    )


def test_a_live_worker_refuses_unless_allowed() -> None:
    ch = _CH(live=1)
    assert "stop every server" in asyncio.run(
        cli_restore._refusal("postgres", _now(), live=False, ch=ch)
    )
    # A pass within two workers-lease terms counts as live.
    assert ch.params["s"] == 2 * settings.supervisor_lease_ttl_s
    assert asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=_CH(live=1))) == ""


def test_a_write_after_a_lost_erasure_refuses_a_postgres_restore(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A failover's promoted node holds what the deployment wrote on it before it stopped:
    running again an erasure it lost would delete a later write in its scope, so the
    reconcile refuses before it writes anything, and names the erasure."""

    async def later(point: datetime) -> list[Any]:
        return [
            ({"id": "e1", "scope_type": "user_id"}, 3),
            ({"id": "e2", "scope_type": "namespace"}, None),
        ]

    async def forbidden(*a: Any, **k: Any) -> Any:
        raise AssertionError("the reconcile went on past its refusal")

    monkeypatch.setattr(replay, "later_writes", later)
    monkeypatch.setattr(leases, "forget_rows_after_restore", forbidden)
    monkeypatch.setattr(replay, "completed_since", forbidden)
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=[])
    )
    assert rc == 2
    err = capsys.readouterr().err
    assert "e1 (user_id, 3 rows), e2 (namespace, writes the journal dropped)" in err
    assert "from a backup instead" in err
    # A ClickHouse restore loses no Postgres write (and refuses --allow-live on its own).
    assert asyncio.run(cli_restore._refusal("clickhouse", _now(), live=False, ch=_CH())) == ""


@pytest.mark.parametrize("scope_type", ["user_id", "namespace_list"])
def test_later_writes_counts_from_the_second_after_an_erasure_completed(
    monkeypatch: pytest.MonkeyPatch, scope_type: str
) -> None:
    """Only the steps the restored ledger row does not record run again, so only their
    tables count, in the erasure's scope and after its completion, which the ledger keeps in
    whole seconds; an erasure whose every step is recorded counts nothing."""
    from server.erasure.store import pg_ledger, steps_pg

    done = _now().replace(microsecond=0, tzinfo=None)  # as the ClickHouse ledger reads it
    value = "u1" if scope_type == "user_id" else '["ns-b","ns-a"]'
    entries = [
        {
            "id": "e1",
            "org": "o",
            "scope_type": scope_type,
            "scope_value": value,
            "completed_at": done,
        },
        {
            "id": "e2",
            "org": "o",
            "scope_type": "user_id",
            "scope_value": "u2",
            "completed_at": done,
        },
    ]
    marked = {"e1": {"pg_memory.delete"}, "e2": set(PG_ONLY_STEPS)}
    steps = USER_STEPS if scope_type == "user_id" else NAMESPACE_STEPS
    asked: list[Any] = []

    async def completed_since(restored: str, point: datetime) -> list[dict[str, Any]]:
        assert restored == "postgres"
        return entries

    async def pg_steps(org: str, erasure_id: str) -> set[str]:
        return marked[erasure_id]

    async def written_after(*args: Any, **kwargs: Any) -> int:
        asked.append((args, kwargs))
        return 4

    async def census_spellings(org: str, scope_type: str, value: str) -> list[str]:
        return [value, "u1@example.com"]

    monkeypatch.setattr(replay, "completed_since", completed_since)
    monkeypatch.setattr(replay, "census_spellings", census_spellings)
    monkeypatch.setattr(pg_ledger, "pg_steps", pg_steps)
    monkeypatch.setattr(steps_pg, "pg_written_after", written_after)
    found = asyncio.run(_LATER_WRITES(_now()))
    assert found == [(entries[0], 4)]
    kind, scope = ("user_id", "u1") if scope_type == "user_id" else ("namespace", ["ns-a", "ns-b"])
    after = done.replace(tzinfo=UTC) + timedelta(seconds=1)
    left = (PG_ONLY_STEPS & _names(steps)) - {"pg_memory.delete"}
    # A user's schema checks are found by who wrote them, so the user scope passes the
    # user's spellings.
    by_actor = {"spellings": ["u1", "u1@example.com"]} if scope_type == "user_id" else {}
    assert asked == [(("o", kind, scope, after, left), by_actor)]

    # Writes the journal dropped, which cannot be counted, are found too.
    async def dropped(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(steps_pg, "pg_written_after", dropped)
    assert asyncio.run(_LATER_WRITES(_now())) == [(entries[0], None)]


def test_later_writes_counts_a_session_s_postgres_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """A session's erasure counts what its Postgres steps not yet recorded would delete
    from the second after it completed, and nothing once every one is recorded."""
    from server.erasure.store import pg_ledger, steps_pg

    done = _now().replace(microsecond=0, tzinfo=None)  # as the ClickHouse ledger reads it
    entry = {
        "id": "e1",
        "org": "o",
        "scope_type": "session",
        "scope_value": '{"namespace": "n", "session_id": "s"}',
        "completed_at": done,
    }
    marked: set[str] = set()
    asked: list[Any] = []

    async def completed_since(restored: str, point: datetime) -> list[dict[str, Any]]:
        return [entry]

    async def pg_steps(org: str, erasure_id: str) -> set[str]:
        return marked

    async def session_written_after(*args: Any) -> int:
        asked.append(args)
        return 4

    monkeypatch.setattr(replay, "completed_since", completed_since)
    monkeypatch.setattr(pg_ledger, "pg_steps", pg_steps)
    monkeypatch.setattr(steps_pg, "pg_session_written_after", session_written_after)
    steps = {"pg_cell_jobs.delete", "pg_threads.delete", "pg_conversation_states.delete"}
    after = done.replace(tzinfo=UTC) + timedelta(seconds=1)
    assert asyncio.run(_LATER_WRITES(_now())) == [(entry, 4)]
    assert asked == [("o", "n", "s", after, steps)]
    marked.add("pg_cell_jobs.delete")
    asked.clear()
    assert asyncio.run(_LATER_WRITES(_now())) == [(entry, 4)]
    assert asked == [("o", "n", "s", after, steps - marked)]
    marked.update(steps)
    asked.clear()
    assert asyncio.run(_LATER_WRITES(_now())) == [] and asked == []


def test_pg_written_after_counts_only_the_tables_the_steps_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each step's tables, by when a row was written, a namespace's source worker and suite
    rows only in a namespace's scope, the offload heads by their last write, and the jobs by
    their enqueue. The learnings step counts a namespace's candidates by their proposal or
    decision and its supporters by their creation; in a user scope, the user's supporters
    and the org's curator drafts whose report is gone, whatever the user id. The memory
    steps' count is None when the journal dropped a row dated after the cut. A scope
    Postgres cannot store holds nothing, and no step left to run counts nothing, both
    without a connection."""
    import contextlib

    from server.core import pg
    from server.erasure.store import steps_pg

    asked: list[tuple[str, tuple[Any, ...]]] = []
    drafts = [
        {"namespace": "a", "candidate_id": "c1", "source_resource_id": "report:held"},
        {"namespace": "a", "candidate_id": "c2", "source_resource_id": "report:gone"},
    ]

    class _Conn:
        value: int | None = 2

        async def fetchval(self, sql: str, *args: Any) -> int | None:
            asked.append((sql, args))
            return self.value

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, str]]:
            asked.append((sql, args))
            return drafts

    @contextlib.asynccontextmanager
    async def dedicated(**k: Any) -> Any:
        assert k == {"session_class": "long"}
        yield _Conn()

    async def held_reports(
        _conn: Any, org: str, pairs: list[tuple[str, str]]
    ) -> set[tuple[str, str]]:
        assert org == "o" and pairs == [("a", "gone"), ("a", "held")]
        return {("a", "held")}

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_held_reports", held_reports)
    after = _now()
    count = steps_pg.pg_written_after
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_knowledge.delete"})) == 2
    sql, args = asked.pop()
    assert args == ("o", "u1", after)
    assert "user_id = $2" in sql and "loom.memory_journal" not in sql
    assert "loom.knowledge_heads t WHERE org = $1 AND user_id = $2 AND committed_at > $3" in sql
    assert "loom.knowledge_jobs t WHERE org = $1 AND user_id = $2 AND created_at > $3" in sql
    assert "loom.knowledge_uploads t WHERE org = $1 AND user_id = $2 AND created_at > $3" in sql
    assert "loom.knowledge_datasets t WHERE org = $1 AND user_id = $2" in sql
    assert "mcp_worker" not in sql and "loom.jobs" not in sql and "suite" not in sql
    assert "loom.working_memory" not in sql and "loom.conflict_allowlist" not in sql
    # A commit writes the journal alone; a copy of a revision with an older row is no write.
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_memory.delete"})) == 2
    sql, _ = asked.pop()
    journal = "loom.memory_journal t WHERE org = $1 AND user_id = $2 AND committed_at > $3"
    assert journal + steps_pg._NOT_A_COPY + ")" in sql
    assert sql.count(steps_pg._NOT_A_COPY) == 1
    # A memory row the journal dropped dated after the cut, in any namespace of the org for a
    # user, leaves the writes uncounted.
    dropped = (
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM loom.memory_journal_floor "
        "WHERE org = $1 AND through_committed_at > $3{}) THEN NULL ELSE "
    )
    assert sql.startswith(dropped.format("")) and sql.endswith(" END")
    _Conn.value = None
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_memory.delete"})) is None
    asked.pop()
    _Conn.value = 2
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_working_memory.delete"})) == 2
    sql, _ = asked.pop()
    assert sql == (
        "SELECT (SELECT count(*) FROM loom.working_memory t "
        "WHERE org = $1 AND user_id = $2 AND updated_at > $3)"
    )
    assert asyncio.run(count("o", "namespace", ["a", "b\x00"], after, set(PG_ONLY_STEPS))) == 2
    sql, args = asked.pop()
    assert args == ("o", ["a"], after) and "namespace = ANY($2::text[])" in sql
    assert sql.startswith(dropped.format(" AND namespace = ANY($2::text[])"))
    namespace_rows = {
        "loom.memory_journal": "committed_at",
        "loom.mcp_worker_enrollment_challenges": "to_timestamp(issued_at)",
        "loom.mcp_worker_accounts": "updated_at",
        "loom.mcp_worker_source_readers": "updated_at",
        "loom.suite_revisions": "written_at",
        "loom.suite_result_sets": "recorded_at",
        "loom.suite_drafts": "drafted_at",
        "loom.learning_candidates": "greatest(proposed_at, decided_at)",
        "loom.learning_supporters": "created_at",
        "loom.working_memory": "updated_at",
        "loom.conflict_allowlist": "allowed_at",
    }
    for table, at in namespace_rows.items():
        assert f"{table} t WHERE org = $1 AND namespace = ANY($2::text[]) AND {at} > $3" in sql
    assert jobs.NAMESPACE_ENQUEUED_AFTER in sql
    offloads = {"pg_context_offloads.delete"}
    assert asyncio.run(count("o", "user_id", "u1", after, offloads)) == 2
    sql, _ = asked.pop()
    assert sql == (
        "SELECT (SELECT count(*) FROM loom.context_offloads t "
        "WHERE org = $1 AND user_id = $2 AND created_at > $3)"
    )
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_cell_jobs.delete"})) == 2
    sql, args = asked.pop()
    assert sql == f"SELECT ({jobs.USER_ENQUEUED_AFTER})" and args == ("o", "u1", after)
    # Two supporter rows and the one draft whose report is gone.
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_learnings.delete"})) == 3
    (sql, args), (drafts_sql, drafts_args) = asked
    asked.clear()
    assert sql == (
        "SELECT (SELECT count(*) FROM loom.learning_supporters t "
        "WHERE org = $1 AND user_id = $2 AND created_at > $3)"
    )
    assert args == ("o", "u1", after) and drafts_args == ("o", after)
    assert drafts_sql.startswith(steps_pg._REPORT_DRAFTS)
    assert " AND greatest(proposed_at, decided_at) > $2 ORDER BY " in drafts_sql
    # Postgres holds no supporter row of this user id, but the drafts are the org's.
    assert asyncio.run(count("o", "user_id", "u\x00", after, {"pg_learnings.delete"})) == 1
    assert [args for _, args in asked] == [("o", after)]
    asked.clear()
    assert asyncio.run(count("o", "namespace", ["b\x00"], after, set(PG_ONLY_STEPS))) == 0
    assert asyncio.run(count("o\x00", "user_id", "u1", after, set(PG_ONLY_STEPS))) == 0
    assert asyncio.run(count("o", "user_id", "u1", after, {"idempotency.delete"})) == 0
    every = set(PG_ONLY_STEPS)
    assert asyncio.run(steps_pg.pg_session_written_after("o", "n", "s\x00", after, every)) == 0
    assert not asked
    # A user's access steps: the grants naming the user as subject or issuer, by their
    # version, the invitations the user made, by when they were made, and the groups listing
    # the user, by their version, then the personal collection's row and the collections the
    # user made, in the registry by a write time in whole seconds, from the second `after`
    # names, and in the tree by their version.
    assert asyncio.run(count("o", "user_id", "u1", after, set(_ACCESS))) == 10
    grants, invitations, groups, personal, collections = asked
    asked.clear()
    assert grants == (steps_pg._ACCESS_WRITES["pg_grants.revoke"][0], ("o", "user:u1", after))
    assert "(subject = $2 OR granted_by = $2) AND to_timestamp(version / 1e9) > $3" in grants[0]
    assert invitations[1] == ("o", "user:u1", after)
    assert invitations[0].endswith(
        "FROM loom.namespace_invites WHERE org = $1 AND created_by = $2 AND created_at > $3"
    )
    assert groups[1] == ("o", "user:u1", after)
    assert "m.member = $2 AND NOT g.deleted AND to_timestamp(g.version / 1e9) > $3" in groups[0]
    assert personal[1] == ("o", personal_name("o", "user:u1"), after)
    assert "namespace = $2 AND active AND updated_at >= $3" in personal[0]
    assert collections[1] == ("o", "user:u1", after)
    assert "kind = 'collection' AND owner_email = $2 AND updated_at >= $3" in collections[0]
    assert "owner = $2 AND to_timestamp(version / 1e9) > $3" in collections[0]
    assert asyncio.run(count("o", "user_id", "u\x00", after, set(_ACCESS))) == 0
    assert not asked
    # The alias rows holding one of the user's spellings as their person, their address or
    # who entered them, by their version; a spelling Postgres cannot store is left out of the
    # statement. An entrant wider than ASCII, which `lower` cannot fold, and a row at an email
    # of the user no provider vouched for count as written: an over-count reruns the step.
    spellings = ["u1", "u1@example.com", "u\x00"]
    assert asyncio.run(count("o", "user_id", "u1", after, set(_ALIASES), spellings=spellings)) == 2
    ((aliases_sql, aliases_args),) = asked
    asked.clear()
    assert aliases_args == ("o", ["u1", "u1@example.com"], after)
    assert aliases_sql == (
        "SELECT count(*) FROM loom.person_aliases WHERE org = $1 AND"
        " (person = ANY($2::text[]) OR address = ANY($2::text[])"
        ' OR (lower(entered_by COLLATE "C") = ANY($2::text[])'
        " OR octet_length(entered_by) > length(entered_by)))"
        " AND to_timestamp(version / 1e9) > $3"
    )


def test_pg_written_after_counts_the_conversation_heads_written_since(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A message head counts by its version, the commit's clock in microseconds, and in a
    user's scope by its saver or its releaser, whom a release names alone; a thread head
    counts by its last write. A session counts its own heads the same way."""
    import contextlib

    from server.core import pg
    from server.erasure.store import steps_pg

    asked: list[tuple[str, tuple[Any, ...]]] = []

    class _Conn:
        async def fetchval(self, sql: str, *args: Any) -> int:
            asked.append((sql, args))
            return 1

    @contextlib.asynccontextmanager
    async def dedicated(**k: Any) -> Any:
        yield _Conn()

    async def fetchval(sql: str, *args: Any) -> int:
        asked.append((sql, args))
        return 2

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "fetchval", fetchval)
    after = _now()
    heads = {"pg_threads.delete", "pg_conversation_states.delete"}
    states = "loom.conversation_states t WHERE org = $1 AND {} AND to_timestamp(version / 1e6) > $3"
    threads = (
        "loom.conversation_threads t WHERE org = $1 AND {}"
        " AND updated_at + interval '1 second' > $3"
    )
    assert asyncio.run(steps_pg.pg_written_after("o", "user_id", "u1", after, heads)) == 1
    sql, args = asked.pop()
    assert args == ("o", "u1", after)
    assert states.format("(user_id = $2 OR released_by = $2)") in sql
    assert threads.format("user_id = $2") in sql
    assert asyncio.run(steps_pg.pg_written_after("o", "namespace", ["a"], after, heads)) == 1
    sql, _ = asked.pop()
    assert states.format("namespace = ANY($2::text[])") in sql
    assert threads.format("namespace = ANY($2::text[])") in sql
    count = steps_pg.pg_session_written_after
    assert asyncio.run(count("o", "n", "s", after, {"pg_conversation_states.delete"})) == 2
    sql, args = asked.pop()
    assert args == ("o", "n", "s", after)
    assert sql == (
        "SELECT (SELECT count(*) FROM loom.conversation_states WHERE org = $1 AND namespace = $2 "
        "AND thread_id = $3 AND to_timestamp(version / 1e6) > $4)"
    )
    assert asyncio.run(count("o", "n", "s", after, set(PG_ONLY_STEPS))) == 2
    sql, _ = asked.pop()
    assert sql.count("SELECT count(*)") == 3 and "loom.conversation_threads" in sql
    assert asyncio.run(count("o", "n", "s", after, {"pg_memory.delete"})) == 0 and not asked


def test_allow_live_is_refused_on_a_cell(monkeypatch: pytest.MonkeyPatch) -> None:
    """The org stop wait covers the processes that check the registry per item, not a
    reconcile's publishes run beside live workers."""
    monkeypatch.setattr(settings, "cell", "eu-1")
    why = asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=_CH(live=1)))
    assert "--allow-live on a cell" in why and "org stop wait" in why


@pytest.mark.parametrize("cell", ["", "eu-1"])
def test_allow_live_is_refused_after_a_clickhouse_restore(
    monkeypatch: pytest.MonkeyPatch, cell: str
) -> None:
    """The bulk republication holds no lease an erasure waits on: an erasure run beside
    it between its read and its insert would see its rows come back. Refused with or
    without a cell, a worker live or not, before anything is listed."""
    monkeypatch.setattr(settings, "cell", cell)
    for live in (0, 1):
        why = asyncio.run(cli_restore._refusal("clickhouse", _now(), live=True, ch=_CH(live)))
        assert why.startswith("--allow-live with --restored clickhouse")
        assert "holds no lease an erasure waits on" in why


def test_a_clickhouse_restore_erases_then_republishes_then_redacts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing republished lands before the erasures it predates run again (an erasure
    run after it would delete what the user wrote since), and the redactions scrub what
    was republished. Knowledge holds its heads first and publishes after them."""
    from server.memory.app import restore_reconcile

    order: list[str] = []

    async def completed_since(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}]

    async def still_open(restored: str) -> list[dict[str, Any]]:
        return [{"id": "e2", "scope_type": "user_id"}]

    async def requeue(entry: Any, restored: str, point: datetime) -> None:
        order.append(f"requeue:{restored}")

    async def documents_behind(ch: Any) -> int:
        order.append("documents_behind")
        return 0

    async def redactions(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"memory_id": "m", "version": 1}]

    async def hold(after: datetime) -> int:
        order.append("knowledge_hold")
        return 1

    async def run(entry: Any, restored: str, point: datetime) -> str:
        order.append(f"erase:{restored}")
        return "completed"

    sent: list[datetime] = []

    async def republish(after: datetime, ch: Any) -> restore_backlog.Republished:
        order.append("republish")
        sent.append(after)
        return restore_backlog.Republished(1, 0)

    async def publish() -> int:
        order.append("knowledge_publish")
        return 1

    async def redact(entry: Any, restored: str) -> str:
        order.append("redact")
        return "redacted"

    async def reset(*a: Any, **k: Any) -> None:
        order.append("reset")

    monkeypatch.setattr(replay, "completed_since", completed_since)
    monkeypatch.setattr(replay, "still_open", still_open)
    monkeypatch.setattr(replay, "requeue", requeue)
    monkeypatch.setattr(index_state, "request_restore_reset", reset)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", documents_behind)
    monkeypatch.setattr(replay, "replay", run)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", redactions)
    monkeypatch.setattr(restore_reconcile, "republish", republish)
    monkeypatch.setattr(knowledge_reconcile, "hold", hold)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", publish)
    monkeypatch.setattr(restore_reconcile, "replay_redaction", redact)
    point = _now()
    rc = asyncio.run(cli_restore.reconcile("clickhouse", point, apply=True, ch=_CH(), steps=[]))
    assert rc == 0
    assert order == [
        "knowledge_hold",
        "documents_behind",
        "erase:clickhouse",
        "requeue:clickhouse",
        "reset",
        "republish",
        "knowledge_publish",
        "redact",
    ]
    # From the margin before the point, as the redactions are.
    assert sent == [point - cli_restore.margin()]


def _erasure_order(monkeypatch: pytest.MonkeyPatch, order: list[str]) -> None:
    """One completed and one open user erasure, each step adding its name to `order`."""
    from server.memory.app import restore_reconcile

    completed = {"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}
    still_open = {"id": "e2", "org": "o", "scope_type": "namespace", "scope_value": "n"}

    def adding(name: str, answer: Any) -> Any:
        async def step(*a: Any, **k: Any) -> Any:
            order.append(name)
            return answer

        return step

    async def copy(entries: list[dict[str, Any]], point: datetime) -> int:
        assert entries == [completed, still_open]
        order.append("copy")
        return 3

    monkeypatch.setattr(leases, "forget_rows_after_restore", adding("leases", None))
    monkeypatch.setattr(latch_boot, "reassert_after_restore", adding("latch", False))
    monkeypatch.setattr(code_link_cursors, "rewind_after_restore", adding("link_cursors", 0))
    monkeypatch.setattr(replay, "completed_since", adding("list", [completed]))
    monkeypatch.setattr(replay, "still_open", adding("list", [still_open]))
    monkeypatch.setattr(replay, "copy_refusals", copy)
    monkeypatch.setattr(replay, "replay", adding("erase", "completed"))
    monkeypatch.setattr(replay, "requeue", adding("requeue", None))
    monkeypatch.setattr(index_state, "request_restore_reset", adding("reset", None))
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", adding("list", []))
    republished = restore_backlog.Republished(0, 0)
    monkeypatch.setattr(restore_reconcile, "republish", adding("republish", republished))
    monkeypatch.setattr(knowledge_reconcile, "hold", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", adding("knowledge_publish", 0))

    async def not_followed() -> bool:
        return False

    # The shared copies' step reads its copy step's pass; it has tests of its own.
    monkeypatch.setattr(restore_reconcile, "shared_heads_follow", not_followed)


@pytest.mark.parametrize("restored", ["postgres", "clickhouse"])
def test_a_postgres_restore_copies_the_refusals_back_before_any_erasure_runs_again(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], restored: str
) -> None:
    """Fails when a replayed or requeued erasure runs before the refusals the restore undid
    are back: a capture run again reads only what ClickHouse still holds, and a replay
    runs none. A ClickHouse restore leaves Postgres's refusals as they are."""
    order: list[str] = []
    _erasure_order(monkeypatch, order)
    rc = asyncio.run(cli_restore.reconcile(restored, _now(), apply=True, ch=_CH(), steps=[]))
    assert rc == 0
    ran = [name for name in order if name not in ("list", "republish", "knowledge_publish")]
    if restored == "postgres":
        assert ran == ["leases", "latch", "link_cursors", "copy", "erase", "requeue", "reset"]
        assert "refusal rows in ClickHouse's twin: 3" in capsys.readouterr().out
    else:
        assert ran == ["erase", "requeue", "reset"]


def test_refusals_not_copied_back_run_no_erasure(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the reconcile runs an erasure again, or ends as done, without the
    refusals the restore undid."""
    order: list[str] = []
    _erasure_order(monkeypatch, order)

    async def unreachable(entries: list[dict[str, Any]], point: datetime) -> int:
        raise ConnectionError("clickhouse unreachable")

    monkeypatch.setattr(replay, "copy_refusals", unreachable)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    assert rc == 1
    assert "erase" not in order and "requeue" not in order and "reset" not in order
    assert [step.step for step in steps] == [
        "leases",
        "source_states",
        "source_registry",
        "mirror_latch",
        "link_cursors",
        "list",
        "code_repos_mirror",
        "namespaces_mirror",
        "access_heads",
        "source_cleanup",
        "source_requests",
        "refusals",
    ]
    assert "refusals not copied back; run again" in capsys.readouterr().err


@pytest.mark.parametrize("restored", ["clickhouse", "postgres"])
def test_a_restore_asks_every_document_index_to_be_built_again_after_the_erasures(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], restored: str
) -> None:
    """Under the Postgres authority the document index's state is in Postgres and its
    partitions in ClickHouse, so a restore of either leaves `ready` rows that vouch for
    partitions they no longer describe. Fails unless one Postgres statement resets every
    index with the reason `restore` after the erasures, over a pending drop too: a Postgres
    restore can bring one back from an erasure ClickHouse records as done, and the build
    would wait on it for good. The listing counts the `hnsw` indexes."""
    from tests.unit.pg_state_fake import FakePg

    order: list[str] = []
    _erasure_order(monkeypatch, order)
    monkeypatch.setattr(index_state, "build_states", _BUILD_STATES)
    db = FakePg(clock=lambda: 1_800_000_000_000).install(monkeypatch)
    for ns in ("a", "b", "pending"):
        db.put("o", ns, vi.METHOD, vi.HNSW, written_ms=1_700_000_000_000)
        db.put("o", ns, vi.RESET, detail={"reason": vi.RESET_SET}, written_ms=1_700_000_000_000)
    db.put("o", "pending", vi.RESET, detail=dict(vi.PENDING_DETAIL), written_ms=1_700_000_000_000)
    db.put("o", "scan", vi.METHOD, vi.BRUTE_FORCE)

    async def reset(*a: Any, **k: Any) -> None:
        order.append("reset")
        await _RESTORE_RESET(*a, **k)

    async def no_projection(*a: Any, **k: Any) -> int:
        return 0

    monkeypatch.setattr(index_state, "request_restore_reset", reset)
    # The conversation and offload steps work from the Postgres heads, the transfers step
    # from the jobs; they have tests of their own.
    monkeypatch.setattr(cli_restore, "_conversations", no_projection)
    monkeypatch.setattr(cli_restore, "_context_offloads", no_projection)
    monkeypatch.setattr(cli_restore, "_transfers", no_projection)
    rc = asyncio.run(cli_restore.reconcile(restored, _now(), apply=True, ch=_CH(), steps=[]))
    assert rc == 0
    assert [n for n in order if n in ("erase", "requeue", "reset")] == ["erase", "requeue", "reset"]
    assert db.statements() == [pg_state.BUILD_STATES, pg_state.WRITE_RESTORE_RESET]
    resets = {ns: row["detail"] for (_, ns, slot), row in db.rows.items() if slot == vi.RESET}
    assert resets == dict.fromkeys(("a", "b", "pending"), {"reason": vi.RESET_RESTORE})
    actors = {db.rows[("o", ns, vi.RESET)]["actor"] for ns in resets}
    assert actors == {"process:cli:reconcile"}
    out = capsys.readouterr().out
    assert "document vector indexes to build again: 3, searches scanning" in out
    assert "document vector indexes: reset" in out


def test_a_failed_index_reset_is_run_again_and_the_rest_runs(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The republication and the publication of the held knowledge deliveries run whatever
    the reset did, and the reconcile exits 1 so that it is run again."""
    order: list[str] = []
    _erasure_order(monkeypatch, order)

    async def unreachable(*a: Any, **k: Any) -> None:
        raise ConnectionError("postgres unreachable")

    monkeypatch.setattr(index_state, "request_restore_reset", unreachable)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=True, ch=_CH(), steps=[]))
    assert rc == 1
    assert order[-3:] == ["requeue", "republish", "knowledge_publish"]
    out, err = capsys.readouterr()
    assert "  document vector indexes: failed" in out
    assert "failed: ConnectionError" in err and "did not complete; run again" in err


def test_clickhouse_only_asks_no_index_to_be_built_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """A ClickHouse-only backup holds the index's state with its partitions, so a restore
    rewinds both together: `loom reconcile` refuses before it sends anything, `loom
    restore-cleanup` writes no reset, and the restore reset refuses a state ClickHouse
    holds."""
    from server.knowledge.domain.vector_index import DOCUMENT_INDEX

    async def refused(*a: Any, **k: Any) -> None:
        raise AssertionError("a reset of every index under the ClickHouse authority")

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    with pytest.raises(ValueError, match="only a state Postgres holds"):
        asyncio.run(_RESTORE_RESET(DOCUMENT_INDEX, actor="process:cli:reconcile"))
    monkeypatch.setattr(index_state, "request_restore_reset", refused)
    monkeypatch.setattr(cli_restore, "run_connected", lambda go, org_free: asyncio.run(go(_CH())))
    args = argparse.Namespace(
        restored="clickhouse", point=_now().isoformat(), dry_run=False, allow_live=True, json=False
    )
    assert cli_restore._cmd_reconcile(args) == 2
    assert cli_restore._cmd_restore_cleanup(argparse.Namespace(dry_run=False)) == 0


def test_each_erasure_copies_back_the_scopes_its_captures_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A user's scope, and each namespace of a namespace scope with its mirrors, as the
    saga's captures ran over them; a session erasure captures nothing. An erasure abandoned
    since the point or left pending by a replay is copied too: this reconcile neither lists
    nor runs it, and its captures may have recorded refusals after the point."""
    from server.erasure.store import ledger, refusals

    copied: list[tuple[str, str, str]] = []
    point = _now()

    async def copy_twin(org: str, scope_kind: str, value: str) -> int:
        copied.append((org, scope_kind, value))
        return 1

    async def mirrors_of(org: str, names: list[str], **_: Any) -> dict[str, str]:
        return {f"{ns}-mirror": ns for ns in names if ns == "b"}

    async def stopped_since(since: datetime) -> list[dict[str, Any]]:
        assert since == point
        return [{"org": "q", "scope_type": "user_id", "scope_value": "abandoned"}]

    monkeypatch.setattr(refusals, "copy_twin", copy_twin)
    monkeypatch.setattr(ledger, "stopped_since", stopped_since)
    monkeypatch.setattr("server.knowledge.app.mirrors.mirrors_of", mirrors_of)
    entries = [
        {"org": "o", "scope_type": "user_id", "scope_value": "u"},
        {"org": "o", "scope_type": "namespace", "scope_value": "n"},
        {"org": "p", "scope_type": "namespace_list", "scope_value": '["b", "a", "b"]'},
        {
            "org": "o",
            "scope_type": "session",
            "scope_value": '{"namespace": "n", "session_id": "s"}',
        },
    ]
    assert asyncio.run(replay.copy_refusals(entries, point)) == 6
    assert copied == [
        ("o", "user_id", "u"),
        ("o", "namespace", "n"),
        ("p", "namespace", "a"),
        ("p", "namespace", "b"),
        ("p", "namespace", "b-mirror"),
        ("q", "user_id", "abandoned"),
    ]


def test_a_dry_run_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """It still names the sources to ingest again and each erasure it would run again with
    its scope, which the operator reads before `--apply`."""
    from server.memory.app import restore_reconcile

    async def lost(after: datetime) -> list[dict[str, Any]]:
        return [{"org": "o", "namespace": "docs", "source_uri": "kb://sales.xlsx"}]

    async def erasures(*a: Any) -> list[dict[str, Any]]:
        return [
            {"id": "e1", "org": "o", "scope_type": "namespace_list", "scope_value": '["a","b"]'},
            {"id": "e2", "org": "p", "scope_type": "namespace", "scope_value": "n"},
        ]

    async def none(*a: Any) -> list[Any]:
        return []

    async def forbidden(*a: Any, **k: Any) -> Any:
        raise AssertionError("a dry run wrote")

    monkeypatch.setattr(replay, "completed_since", erasures)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(restore_reconcile, "republish", forbidden)
    monkeypatch.setattr(knowledge_reconcile, "hold", forbidden)
    monkeypatch.setattr(replay, "replay", forbidden)
    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", lost)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=False, ch=_CH(), steps=[]))
    assert rc == 0
    out = capsys.readouterr().out
    assert "to ingest again (its datasets may miss rows): org o" in out
    assert '    erasure e1: org o, namespace_list ["a","b"]\n' in out
    assert "    erasure e2: org p, namespace n\n" in out
    assert "memory republication: the journal's rows committed after" in out
    assert "every head is republished too" not in out


def test_a_dry_run_says_when_every_head_is_republished(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A point whose window starts before what the journal holds takes the heads path,
    and the plan says so."""
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    async def lacking(after: datetime) -> bool:
        return False

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(restore_reconcile, "covers", lacking)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=False, ch=_CH(), steps=[]))
    assert rc == 0
    assert "every head is republished too" in capsys.readouterr().out


def _timed_steps(monkeypatch: pytest.MonkeyPatch, clock: ManualClock) -> None:
    """One entry for every step, each stub moving the clock by its own seconds."""
    from server.memory.app import restore_reconcile

    def taking(seconds: float, answer: Any) -> Any:
        async def stub(*a: Any, **k: Any) -> Any:
            clock.advance(seconds)
            return answer

        return stub

    monkeypatch.setattr(cli_restore.time, "monotonic", clock.monotonic)
    erasure = {"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}
    monkeypatch.setattr(replay, "completed_since", taking(1, [erasure]))
    monkeypatch.setattr(replay, "still_open", taking(0, [{"id": "e2", "scope_type": "user_id"}]))
    redaction = {"memory_id": "m", "version": 1}
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", taking(0, [redaction]))
    monkeypatch.setattr(knowledge_reconcile, "hold", taking(2, 1))
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", taking(0, 0))
    monkeypatch.setattr(cli_restore, "_restore_private_sources", taking(3, None))
    monkeypatch.setattr(replay, "copy_refusals", taking(8, 12))
    monkeypatch.setattr(replay, "replay", taking(4, "completed"))
    monkeypatch.setattr(replay, "requeue", taking(5, None))
    monkeypatch.setattr(index_state, "request_restore_reset", taking(9, None))
    monkeypatch.setattr(
        restore_reconcile, "republish", taking(6, restore_backlog.Republished(2, 0))
    )
    monkeypatch.setattr(knowledge_reconcile, "publish_held", taking(1, 1))
    monkeypatch.setattr(restore_reconcile, "replay_redaction", taking(7, "redacted"))
    monkeypatch.setattr(leases, "forget_rows_after_restore", taking(0, None))
    monkeypatch.setattr(latch_boot, "reassert_after_restore", taking(0, False))
    monkeypatch.setattr(code_link_cursors, "rewind_after_restore", taking(0, 0))
    rebuilt = thread_rebuild.Rebuilt(4, "loom.conversation_threads: rebuilt from 4 heads")
    monkeypatch.setattr(thread_rebuild, "rebuild", taking(2, rebuilt))
    monkeypatch.setattr(state_restore, "reconcile", taking(1, state_restore.Reconciled(sent=3)))
    monkeypatch.setattr(offload_restore, "reconcile", taking(0, offload_restore.Reconciled()))
    # The shared copies are not in Postgres yet: their step does not run.
    monkeypatch.setattr(restore_reconcile, "shared_heads_follow", taking(0, False))
    from server.memory.app import records_boot

    monkeypatch.setattr(records_boot, "reconcile_after_restore", taking(8, (2, 1)))


def test_a_reconcile_ends_with_each_steps_seconds_and_rows(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A restore drill reads Loom's part of the recovery time from these lines."""
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=True, ch=_CH(), steps=steps))
    assert rc == 0
    assert capsys.readouterr().out.split("step times:\n")[1].splitlines() == [
        "  list: 1.000 s, rows: 3",
        "  code_repos_mirror: 0.000 s, rows: 0",
        "  namespaces_mirror: 0.000 s, rows: 0",
        "  access_heads: 0.000 s",
        # No rows: one knowledge head can be held twice.
        "  hold: 2.000 s",
        "  source_cleanup: 3.000 s",
        "  erasures: 4.000 s, rows: 1",
        "  open_erasures: 5.000 s, rows: 1",
        "  index_reset: 9.000 s",
        "  republish: 6.000 s, rows: 2",
        "  publish: 1.000 s, rows: 1",
        "  records: 8.000 s, rows: 3",
        "  redactions: 7.000 s, rows: 1",
    ]
    for step in steps:
        assert datetime.fromisoformat(step.started) <= datetime.fromisoformat(step.ended)


def test_a_step_time_keeps_its_width_on_a_whole_second(monkeypatch: pytest.MonkeyPatch) -> None:
    class WholeSecond(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> WholeSecond:
            return cls.fromtimestamp(0, tz)

    monkeypatch.setattr(cli_restore, "datetime", WholeSecond)
    assert cli_restore._utc_now() == "1970-01-01T00:00:00.000+00:00"


@pytest.mark.parametrize(
    "restored, apply, names",
    [
        (
            "postgres",
            True,
            [
                "leases",
                "source_states",
                "source_registry",
                "mirror_latch",
                "link_cursors",
                "list",
                "code_repos_mirror",
                "namespaces_mirror",
                "access_heads",
                "source_cleanup",
                "source_requests",
                "refusals",
                "erasures",
                "open_erasures",
                "index_reset",
                "records",
                "redactions",
            ],
        ),
        ("clickhouse", False, ["list", "source_cleanup", "records"]),
        ("postgres", False, ["list", "source_cleanup", "source_requests", "records"]),
    ],
)
def test_each_step_that_runs_is_timed(
    monkeypatch: pytest.MonkeyPatch, restored: str, apply: bool, names: list[str]
) -> None:
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(cli_restore.reconcile(restored, _now(), apply=apply, ch=_CH(), steps=steps))
    assert rc == 0
    assert [step.step for step in steps] == names


@pytest.mark.parametrize(
    "restored, apply, ran",
    [("postgres", True, True), ("postgres", False, False), ("clickhouse", True, False)],
)
def test_only_an_applied_postgres_reconcile_sets_the_mirror_latch_again(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    restored: str,
    apply: bool,
    ran: bool,
) -> None:
    """Fails when a Postgres restore that took back the latch leaves it absent beside a live
    mirror, or when a dry run or a ClickHouse restore writes it."""
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    reassert = AsyncMock(return_value=True)
    monkeypatch.setattr(latch_boot, "reassert_after_restore", reassert)
    ch = _CH()
    rc = asyncio.run(cli_restore.reconcile(restored, _now(), apply=apply, ch=ch, steps=[]))
    assert rc == 0
    assert reassert.await_args_list == ([((ch,),)] if ran else [])
    out = capsys.readouterr().out
    assert ("knowledge mirror latch: set, since a mirror's documents may remain" in out) is ran


def test_a_step_that_stops_the_run_is_still_timed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _timed_steps(monkeypatch, ManualClock(t=100.0))

    async def failing(ch: Any, *, apply: bool, restored: str) -> None:
        raise ValueError("a stored value")

    monkeypatch.setattr(cli_restore, "_restore_private_sources", failing)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    assert rc == 1
    assert [step.step for step in steps] == [
        "leases",
        "source_states",
        "source_registry",
        "mirror_latch",
        "link_cursors",
        "list",
        "code_repos_mirror",
        "namespaces_mirror",
        "access_heads",
        "source_cleanup",
    ]
    assert "  source_cleanup: 0.000 s" in capsys.readouterr().out


@pytest.mark.parametrize(
    "restored, apply, calls",
    [
        ("postgres", True, ["copy", "registry", ("listings", True), "replay"]),
        ("postgres", False, [("listings", False)]),
        ("clickhouse", True, ["replay"]),
        ("clickhouse", False, []),
    ],
)
def test_a_postgres_restore_copies_the_sync_states_before_any_replay(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    restored: str,
    apply: bool,
    calls: list[Any],
) -> None:
    """After a Postgres restore the sync states and the registry are copied before an
    erasure runs again, and the sources changed past the point get a full listing; the dry
    run counts them, and a ClickHouse restore runs neither."""
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    seen: list[Any] = []

    async def copy(ch: Any) -> int:
        seen.append("copy")
        return 2

    async def registry(ch: Any, past_batches: Any) -> int:
        seen.append("registry")
        return 3

    async def listings(after: datetime, *, apply: bool, ch: Any) -> int:
        seen.append(("listings", apply))
        return 1

    async def replayed(*a: Any, **k: Any) -> str:
        seen.append("replay")
        return "completed"

    monkeypatch.setattr(source_states_boot, "copy_at_boot", copy)
    monkeypatch.setattr(sources_boot, "copy_after_restore", registry)
    monkeypatch.setattr(knowledge_reconcile, "request_full_listings", listings)
    monkeypatch.setattr(replay, "replay", replayed)
    rc = asyncio.run(
        cli_restore.reconcile(restored, _now(), apply=apply, live=False, ch=_CH(), steps=[])
    )
    assert rc == 0 and seen == calls
    out = capsys.readouterr().out
    if restored == "postgres" and not apply:
        assert "full listings to request: 1" in out


# The step itself, which `_restored_reads` stubs for every other case.
_request_full_listings = knowledge_reconcile.request_full_listings


def _source(name: str, source_id: str = "", **kw: Any) -> KnowledgeSource:
    return KnowledgeSource(
        org="acme",
        namespace="docs",
        name=name,
        kind="gdrive",
        source_id=source_id or f"id-{name}",
        **kw,
    )


@pytest.mark.parametrize("apply", [True, False])
def test_a_full_listing_goes_to_each_native_or_assigned_source_still_registered(
    monkeypatch: pytest.MonkeyPatch, apply: bool
) -> None:
    """A worker's own source lists from its worker, and a source removed and added again
    since ClickHouse wrote the row is another source: neither gets the request."""
    from server.knowledge.app import sources as source_ops
    from server.knowledge.store import sources as source_store

    native = _source("drive")
    assigned = _source("notes", credential_mode="worker", worker_subject="svc")
    owned = _source("mine", credential_mode="worker", access="mirrored")
    again = _source("wiki")
    current = {s.name: s for s in (native, assigned, owned)}
    current["wiki"] = _source("wiki", source_id="id-new")
    asked: list[str] = []
    point = _now()

    async def changed(after: datetime, *, ch: Any) -> list[KnowledgeSource]:
        assert after == point
        return [native, assigned, owned, again]

    async def get_source(org: str, namespace: str, name: str, *, ch: Any) -> Any:
        return current[name]

    @contextlib.asynccontextmanager
    async def lease(org: str, namespace: str, *, ch: Any) -> AsyncIterator[None]:
        yield

    async def request(src: KnowledgeSource) -> None:
        asked.append(src.name)

    monkeypatch.setattr(source_store, "sources_changed_since", changed)
    monkeypatch.setattr(source_store, "get_source", get_source)
    monkeypatch.setattr(source_ops, "sources_lease", lease)
    monkeypatch.setattr(source_ops, "request_full_turn", request)
    found = asyncio.run(_request_full_listings(point, apply=apply, ch=None))
    assert found == (2 if apply else 3)
    assert asked == (["drive", "notes"] if apply else [])


def _reconcile_json(monkeypatch: pytest.MonkeyPatch, *, apply: bool) -> int:
    """`loom reconcile --json` after a ClickHouse restore, on the stub steps."""
    from server.cli import hygiene
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(hygiene, "_bucket_client_installed", lambda: True)
    monkeypatch.setattr(cli_restore, "run_connected", lambda go, org_free: asyncio.run(go(_CH())))
    args = argparse.Namespace(
        restored="clickhouse",
        point=_now().isoformat(),
        dry_run=not apply,
        allow_live=False,
        json=True,
    )
    return cli_restore._cmd_reconcile(args)


def test_json_prints_the_step_times_alone_on_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    assert _reconcile_json(monkeypatch, apply=False) == 0
    captured = capsys.readouterr()
    steps = json.loads(captured.out)["steps"]
    assert [(s["step"], s["seconds"], s["rows"]) for s in steps] == [
        ("list", 1.0, 3),
        ("source_cleanup", 3.0, None),
        ("records", 8.0, 3),
    ]
    assert all(s["started"] <= s["ended"] for s in steps)
    # The report goes to stderr.
    assert "restored: clickhouse" in captured.err and "step times:" in captured.err


def test_json_prints_the_step_times_before_a_step_that_raises(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A failed drill still reads the times of the steps that ran."""
    from server.memory.app import restore_reconcile

    _timed_steps(monkeypatch, ManualClock(t=100.0))

    async def failing(after: datetime, ch: Any) -> restore_backlog.Republished:
        raise RuntimeError("republication failed")

    monkeypatch.setattr(restore_reconcile, "republish", failing)
    with pytest.raises(RuntimeError):
        _reconcile_json(monkeypatch, apply=True)
    steps = json.loads(capsys.readouterr().out)["steps"]
    assert [s["step"] for s in steps] == [
        "list",
        "code_repos_mirror",
        "namespaces_mirror",
        "access_heads",
        "hold",
        "source_cleanup",
        "erasures",
        "open_erasures",
        "index_reset",
    ]


def test_the_thread_projection_is_rebuilt_once_the_erasures_redactions_and_index_reset_completed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The thread rebuild and the message states run last. A rebuild after a failed erasure
    would copy a head it left back into the projection, so a failed erasure, redaction or
    index reset leaves both to the run again, and says so."""
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    assert _reconcile_json(monkeypatch, apply=True) == 0
    steps = json.loads(capsys.readouterr().out)["steps"]
    assert [s["step"] for s in steps][-4:] == [
        "redactions",
        "context_offloads",
        "thread_projection",
        "conversation_states",
    ]
    assert (steps[-2]["rows"], steps[-1]["rows"]) == (4, 3)

    monkeypatch.setattr(replay, "replay", AsyncMock(return_value="failed"))
    assert _reconcile_json(monkeypatch, apply=True) == 1
    out, err = capsys.readouterr()
    names = [s["step"] for s in json.loads(out)["steps"]]
    assert "thread_projection" not in names and "conversation_states" not in names
    assert cli_restore.STATES_SKIPPED in err


@pytest.mark.parametrize("postgres", [True, False])
def test_a_failed_step_before_the_state_step_names_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], postgres: bool
) -> None:
    """Under `--allow-live` the thread rebuild does not run, and after a failed erasure
    neither conversation step does; either way a line says the message states were not
    reconciled. ClickHouse-only has neither step."""
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(state_restore, "reconcile", AsyncMock(side_effect=AssertionError))
    since = _now()
    run = cli_restore._conversations
    rc = asyncio.run(run(_CH(), "postgres", since, failed=0, live=True, steps=[]))
    out, err = capsys.readouterr()
    assert rc == (1 if postgres else 0)
    assert (cli_restore.THREADS_NOT_REBUILT_LIVE in err) is postgres
    assert (cli_restore.STATES_SKIPPED in out) is postgres
    rc = asyncio.run(run(_CH(), "postgres", since, failed=1, live=False, steps=[]))
    assert rc == 1 and (cli_restore.STATES_SKIPPED in capsys.readouterr().out) is postgres


def test_a_failed_entry_prints_its_type_and_code_never_its_message(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from server.core.errors import ValidationError

    async def failing() -> None:
        raise ValidationError("a stored value: secret-marker", code="SOURCE_WORKER_OWNED")

    assert asyncio.run(cli_restore._run_entry(failing())) == "failed"
    err = capsys.readouterr().err
    assert "ValidationError" in err and "SOURCE_WORKER_OWNED" in err
    assert "secret-marker" not in err


# A worker row that names an owner and a connection no account row can match.
_UNVERIFIABLE = [{"org": "o", "connection_id": "secret-marker", "unreadable": 2}]


@pytest.mark.parametrize("history", ["unverifiable", "unread"])
@pytest.mark.parametrize("apply", [False, True])
def test_worker_source_history_refuses_before_anything_is_held(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    apply: bool,
    history: str,
) -> None:
    """After a ClickHouse restore a worker row no account can vouch for refuses, and so
    does an inventory read that fails, on one line that quotes no stored value."""
    from server.memory.app import restore_reconcile

    async def forbidden(*a: Any, **k: Any) -> Any:
        raise AssertionError("the reconcile went on past its refusal")

    monkeypatch.setattr(replay, "completed_since", forbidden)
    monkeypatch.setattr(restore_reconcile, "republish", forbidden)
    monkeypatch.setattr(cli_restore, "_restore_private_sources", forbidden)
    ch = _CH(worker_rows=_UNVERIFIABLE)
    ch.unread = history == "unread"
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=apply, ch=ch, steps=[]))
    assert rc == 2
    err = capsys.readouterr().err
    assert "secret-marker" not in err and len(err.splitlines()) == 1
    if history == "unread":
        assert "source worker history could not be verified" in err
    else:
        assert "2 source worker rows name no owner or no worker account" in err


def test_a_postgres_restore_does_not_read_the_registry_for_a_refusal() -> None:
    """The ClickHouse registry is live after a Postgres restore: a row that refuses a
    ClickHouse restore, and a registry that cannot be read, refuse nothing."""
    ch = _CH(worker_rows=_UNVERIFIABLE)
    ch.unread = True
    assert asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=ch)) == ""


def test_a_deployment_whose_worker_rows_are_all_assignments_reconciles(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An assignment names no owner, so no owner's deletion can have removed it: the
    inventory leaves it out and the reconcile goes on to its listing."""
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=False, ch=_CH(), steps=[]))
    assert rc == 0
    assert "erasures completed since, to run again: 0" in capsys.readouterr().out


def test_an_unread_account_table_refuses_a_clickhouse_restore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Postgres is the record of which accounts are gone: unread, nothing is verified."""
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    async def unread(org: str, connections: Any) -> list[str]:
        raise ConnectionError("postgres unreachable: secret-marker")

    monkeypatch.setattr(worker_accounts, "absent_accounts", unread)
    named = [{"org": "o", "connection_id": "8f14e45f-ceea-467f-a0e6-2b1f3c9d0a11", "unreadable": 0}]
    why = asyncio.run(
        cli_restore._refusal("clickhouse", _now(), live=False, ch=_CH(worker_rows=named))
    )
    assert why == "source worker history could not be verified"


def test_an_unread_account_table_refuses_a_postgres_restore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The owners whose rows a deletion removed are read from Postgres: unread, nothing
    says whose rows to delete again, and the refusal carries no part of the failure."""
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    async def unread() -> list[tuple[str, str]]:
        raise ConnectionError("postgres unreachable: secret-marker")

    monkeypatch.setattr(worker_accounts, "owner_identities", unread)
    why = asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=_CH()))
    assert why == "source worker history could not be verified"


@pytest.mark.parametrize("raised", ["refusal", "store", "unavailable"])
def test_a_dry_run_reports_a_private_source_failure_without_a_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], raised: str
) -> None:
    from server.knowledge.app import connected_restore
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    async def failing(ch: Any, *, apply: bool, restored: str) -> None:
        assert not apply and restored == "clickhouse"
        if raised == "refusal":
            # Connected restore's own refusal when a worker ran recently.
            raise RestoreRefused(await connected_restore.offline_refusal(_CH(live=1)))
        if raised == "unavailable":
            from server.knowledge.app.connected_accounts import unavailable

            raise unavailable()
        raise ValueError("a stored value: secret-marker")

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", none)
    monkeypatch.setattr(cli_restore, "_restore_private_sources", failing)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=False, ch=_CH(), steps=[]))
    err = capsys.readouterr().err
    assert rc == 1
    if raised == "refusal":
        assert "check failed: a worker reported a recent pass" in err
    elif raised == "unavailable":
        assert "ValidationError" in err and "CONNECTION_UNAVAILABLE" in err
    else:
        # Any other error prints its type only: its message can quote a stored value.
        assert "ValueError" in err and "secret-marker" not in err


@pytest.mark.parametrize("raised", ["refusal", "store"])
def test_apply_reports_a_private_source_failure_and_holds_publication(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], raised: str
) -> None:
    from server.knowledge.app import connected_restore
    from server.memory.app import restore_reconcile

    async def none(*a: Any, **k: Any) -> list[Any]:
        return []

    async def zero(*a: Any, **k: Any) -> int:
        return 0

    async def failing(ch: Any, *, apply: bool, restored: str) -> None:
        assert apply and restored == "clickhouse"
        if raised == "refusal":
            raise RestoreRefused(await connected_restore.offline_refusal(_CH(live=1)))
        raise ValueError("a stored value: secret-marker")

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(knowledge_reconcile, "hold", zero)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", zero)
    monkeypatch.setattr(cli_restore, "_restore_private_sources", failing)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=True, ch=_CH(), steps=[]))
    err = capsys.readouterr().err
    assert rc == 1 and "publication remains held" in err
    if raised == "refusal":
        assert "cleanup failed: a worker reported a recent pass" in err
    else:
        assert "cleanup failed: ValueError" in err and "secret-marker" not in err


def test_the_ledger_row_is_written_before_the_clickhouse_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger

    order: list[str] = []

    async def record(row: Any) -> None:
        order.append("ledger")

    async def checkpoint(**kw: Any) -> None:
        order.append("checkpoint")

    async def emit(**kw: Any) -> None:
        return None

    async def verify() -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "verify_deployment", verify)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(saga, "checkpoint", checkpoint)
    monkeypatch.setattr(saga.audit, "emit", emit)
    asyncio.run(
        saga.begin_erasure(
            ErasureRequestInput(org="o", scope_type="user_id", scope_value="u", requester="r")
        )
    )
    assert order == ["ledger", "checkpoint"]


def _open(steps: list[str]) -> dict[str, Any]:
    return {
        "org": "o",
        "id": "00000000-0000-0000-0000-000000000001",
        "scope_type": "user_id",
        "scope_value": "u",
        "requested_at": datetime(2026, 1, 1),
        "steps_completed": steps,
        "attempts": 2,
    }


@pytest.mark.parametrize("restored", ["clickhouse", "postgres"])
def test_a_requeued_erasure_reopens_what_the_restore_undid(
    monkeypatch: pytest.MonkeyPatch, restored: str
) -> None:
    from server.erasure.store import pg_ledger

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return {"pg_memory.delete"}  # committed before the point: the copy has it

    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    done = ["pg_memory.delete", "pg_knowledge.delete", "idempotency.delete", "memory.tombstone"]
    asyncio.run(replay.requeue(_open(done), restored, _now()))
    (ck,) = written
    assert ck["status"] == "in_progress"
    # The resumed saga's rows name the worker, which a later reconcile does not trust.
    assert ck["row"]["actor"] == "erasure-recovery-worker"
    if restored == "clickhouse":
        assert ck["steps_completed"] == []  # ClickHouse lost them all: every step again
    else:
        # The restore undid the Postgres steps that committed after the point and the
        # replay answers' Postgres copy; the one the restored copy records stays done.
        assert ck["steps_completed"] == ["memory.tombstone", "pg_memory.delete"]
        assert ck["row"]["attempts"] == 2


@pytest.mark.parametrize("kept", [set(), {"pg_memory.delete"}])
def test_a_postgres_restore_requeue_reruns_both_captures(
    monkeypatch: pytest.MonkeyPatch, kept: set[str]
) -> None:
    """The restore may have undone refusal rows a capture recorded after its point while
    ClickHouse's checkpoint still lists the capture, so both captures run again, whether
    or not `pg_memory.delete` does."""
    from server.core import pg
    from server.erasure.store import pg_ledger

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return kept

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    done = ["memory.refusals", "pg_memory.delete", "memory.refusals.delivered"]
    asyncio.run(replay.requeue(_open(done), "postgres", _now()))
    (ck,) = written
    assert ck["steps_completed"] == sorted(kept)


def test_each_restore_replays_its_own_half_of_a_users_access_erasure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres a user's grants, groups and tree rows and the registry's personal and
    collection rows are heads and the invitations a Postgres table, each erased by a
    Postgres step that marks itself, then a ClickHouse step for the rows the heads' copies
    left frozen. A restore replays only its own store's half: run over the other store,
    which holds what the user was given or made after the erasure, a step would revoke,
    retire or close it. A requeue after a Postgres restore reopens the Postgres halves the
    restored ledger row does not mark."""
    from server.erasure.store import pg_ledger

    names = [n for n, _ in USER_STEPS]
    on_postgres = _names(replay._replayed("user_id", "postgres"))
    on_clickhouse = _names(replay._replayed("user_id", "clickhouse"))
    for postgres, clickhouse in {**_ACCESS, **_ALIASES, **_VERIFIERS}.items():
        # Ahead of its ClickHouse step, with only Postgres steps between the two.
        ahead, behind = names.index(postgres), names.index(clickhouse)
        assert ahead < behind and set(names[ahead:behind]) <= PG_ONLY_STEPS
        assert postgres in PG_ONLY_STEPS
        assert postgres in on_postgres and clickhouse not in on_postgres
        assert clickhouse in on_clickhouse and postgres not in on_clickhouse
    # The maker's grants are revoked before the invitations are rewritten.
    assert names.index("pg_grants.revoke") + 1 == names.index("pg_invites.forget_maker")

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return {"pg_grants.revoke"}

    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    done = ["memory.tombstone", *_ACCESS, *_ACCESS.values()]
    asyncio.run(replay.requeue(_open(done), "postgres", _now()))
    (ck,) = written
    # The marked step and the ClickHouse steps stay done; the invitations' step, which the
    # restored row does not mark, is left for the resume with the other three.
    assert ck["steps_completed"] == sorted(
        {"memory.tombstone", "pg_grants.revoke", *_ACCESS.values()}
    )


def test_a_postgres_restore_replays_the_opt_out_adder_step_of_a_user_erasure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A user erasure's `namespaces.forget_optout_adder` rewrites the registry row that
    holds a namespace's attribution opt-out list: under Postgres the head, which a Postgres
    restore puts back. The replay after one runs the step and a requeue reopens it. A saga
    of either authority runs the step and it marks nothing in the ledger row, so it is not
    one of the Postgres authority's own, and the replay after a ClickHouse restore runs it
    with every step but each authority's own."""
    from server.core import pg
    from server.erasure.app.saga_steps import authority_steps
    from server.erasure.store import pg_ledger

    step = "namespaces.forget_optout_adder"
    assert step in _names(USER_STEPS) and step not in _names(NAMESPACE_STEPS)
    assert step in _names(replay._replayed("user_id", "postgres"))
    on_clickhouse = _names(replay._replayed("user_id", "clickhouse"))
    assert on_clickhouse == _names(USER_STEPS) - PG_AUTHORITY_STEPS - CH_AUTHORITY_STEPS
    assert step in on_clickhouse
    assert step not in PG_AUTHORITY_STEPS
    for postgres in (False, True):
        monkeypatch.setattr(pg, "enabled", lambda postgres=postgres: postgres)
        assert step in _names(authority_steps(USER_STEPS))

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def none_marked(org: str, erasure_id: str) -> set[str]:
        return set()

    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", none_marked)
    asyncio.run(replay.requeue(_open(["memory.tombstone", step]), "postgres", _now()))
    (ck,) = written
    assert ck["steps_completed"] == ["memory.tombstone"]


def _postgres_replay(monkeypatch: pytest.MonkeyPatch, order: list[str]) -> None:
    """A Postgres replay of a user erasure over fake steps that record their names in
    `order`, with the ledger's writes recorded there too and no step marked."""
    from server.erasure.store import pg_ledger

    async def record(row: Any) -> None:
        order.append("record")

    async def complete(org: str, erasure_id: str, at: datetime) -> None:
        order.append("complete")

    async def none_marked(org: str, erasure_id: str) -> set[str]:
        return set()

    _steps(monkeypatch, order)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", none_marked)
    monkeypatch.setattr(pg_ledger, "complete", complete)


def test_a_postgres_replay_does_not_fail_on_a_registry_row_no_sender_lands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The opt-out adder step writes a registry row whole, a write that answers once a
    sender landed the row's mirror delivery. A reconcile of a stopped deployment runs
    beside no sender: the wait is left until every step ran, and one that runs out fails
    nothing, so the steps after the write run and the ledger row is completed."""
    from server.core import pg_lease, pg_mirrors, pg_registry
    from server.erasure.app import saga_steps

    order: list[str] = []
    step = "namespaces.forget_optout_adder"

    async def never_landed(org: str, seqs: Any) -> None:
        order.append(f"wait:{org}:{list(seqs)}")
        raise pg_lease.PublicationPending()

    async def rewrite(org: str, user_id: str) -> int:
        order.append(step)
        await pg_registry.land({org: [7]})
        return 1

    _postgres_replay(monkeypatch, order)
    steps = tuple((n, rewrite if n == step else run) for n, run in saga_steps.USER_STEPS)
    monkeypatch.setattr(saga_steps, "USER_STEPS", steps)
    monkeypatch.setattr(pg_mirrors, "landed", never_landed)
    assert asyncio.run(replay.replay(_completed(), "postgres", _now())) == "completed"
    ran = [n for n, _ in replay._replayed("user_id", "postgres")]
    assert order == ["record", "bump", *ran, "wait:o:[7]", "complete"]
    assert ran.index(step) < len(ran) - 1  # a later step shows the wait did not stop them


def test_a_postgres_replay_fails_on_a_pending_publication_a_step_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the wait for the mirror deliveries, after every step ran, may run out: the same
    error raised by a step fails the replay under the step's name, and the ledger row
    stays open."""
    from server.core import pg_lease
    from server.erasure.app import saga_steps

    order: list[str] = []
    step = "namespaces.forget_optout_adder"

    async def pending(org: str, user_id: str) -> int:
        raise pg_lease.PublicationPending()

    _postgres_replay(monkeypatch, order)
    steps = tuple((n, pending if n == step else run) for n, run in saga_steps.USER_STEPS)
    monkeypatch.setattr(saga_steps, "USER_STEPS", steps)
    with pytest.raises(saga_steps.ErasureStepError) as e:
        asyncio.run(replay.replay(_completed(), "postgres", _now()))
    assert e.value.step == step and "complete" not in order


@pytest.mark.parametrize("restored", ["postgres", "clickhouse"])
def test_a_replay_names_the_second_its_erasure_completed_in_to_its_steps(
    monkeypatch: pytest.MonkeyPatch, restored: Any
) -> None:
    """An erasure covers what its user wrote by its completion. A replay after either
    restore names that second to its steps, so the opt-out adder step leaves an entry the
    user added in a later second; outside a replay no completion is named."""
    from server.erasure.app import saga_steps
    from server.erasure.store import mutations

    order: list[str] = []
    step = "namespaces.forget_optout_adder"
    named: list[datetime | None] = []

    async def bounded(org: str, user_id: str) -> int:
        named.append(mutations.completed())
        return 0

    async def none(**kw: Any) -> None:
        return None

    _postgres_replay(monkeypatch, order)
    steps = tuple((n, bounded if n == step else run) for n, run in saga_steps.USER_STEPS)
    monkeypatch.setattr(saga_steps, "USER_STEPS", steps)
    monkeypatch.setattr(replay, "checkpoint", none)
    monkeypatch.setattr(replay.audit, "emit", none)
    entry = _completed(completed_at=datetime(2026, 1, 2, 3, 4, 5))
    assert asyncio.run(replay.replay(entry, restored, _now())) == "completed"
    assert named == [datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)]
    assert mutations.completed() is None


def test_a_clickhouse_replay_under_postgres_sends_postgres_nothing_for_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The access steps a ClickHouse restore replays send their statements to ClickHouse
    alone, which the restore rolled back: the frozen grant rows naming the user as subject
    or issuer, the frozen groups listing them and the frozen tree rows naming them are
    counted there, and no Postgres statement is sent, so no grant, invitation, group,
    personal collection or collection owner written after the erasure is touched."""
    from server.core import ch, pg
    from server.erasure.app import saga_steps
    from server.identity.app import invites

    real = dict(USER_STEPS)
    order: list[str] = []
    _steps(monkeypatch, order)
    monkeypatch.setattr(
        saga_steps,
        "USER_STEPS",
        tuple((n, real[n] if n in _ACCESS.values() else s) for n, s in saga_steps.USER_STEPS),
    )

    @contextlib.asynccontextmanager
    async def claim(*a: Any) -> AsyncIterator[None]:
        yield

    async def forget_maker(org: str, maker: str) -> int:
        raise AssertionError("a ClickHouse replay rewrote the invitations Postgres holds")

    def no_postgres(*a: Any, **k: Any) -> Any:
        raise AssertionError("a ClickHouse replay sent Postgres a statement")

    class _Restored:
        def __init__(self) -> None:
            self.sent: list[str] = []

        async def query_one(self, sql: str, params: Any = None) -> dict[str, int]:
            self.sent.append(" ".join(sql.split()))
            return {"n": 0}

        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            self.sent.append(" ".join(sql.split()))
            return []

    async def none(**kw: Any) -> None:
        return None

    restored = _Restored()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "connection", no_postgres)
    monkeypatch.setattr(pg, "dedicated", no_postgres)
    monkeypatch.setattr(ch, "get_client", lambda: restored)
    monkeypatch.setattr(saga_steps, "account_change", claim)
    monkeypatch.setattr(saga_steps, "collections_change", claim)
    monkeypatch.setattr(invites, "forget_maker", forget_maker)
    monkeypatch.setattr(replay, "checkpoint", none)
    monkeypatch.setattr(replay.audit, "emit", none)
    assert asyncio.run(replay.replay(_completed(), "clickhouse", _now())) == "completed"
    grants, groups, tree = restored.sent
    assert "FROM loom.namespace_grants" in grants
    assert grants.endswith("AND (subject = {p:String} OR granted_by = {p:String})")
    assert "FROM loom.principal_groups" in groups and groups.endswith("has(members, {p:String})")
    assert "FROM loom.collections" in tree and tree.endswith("AND owner = {p:String}")


def test_the_failover_check_counts_the_access_heads_left_to_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a promoted node an access step the ledger row does not mark would change the grant,
    invitation, group, registry and tree rows naming the user, those committed after the erasure among
    them, and the verifier step the attestations made since: the later-writes count asks for
    them."""
    from server.erasure.store import pg_ledger, steps_pg

    asked: list[set[str]] = []

    async def marked(org: str, erasure_id: str) -> set[str]:
        return set(PG_ONLY_STEPS) - {*_ACCESS, *_ALIASES, *_VERIFIERS}

    async def written_after(*args: Any, **kw: Any) -> int:
        asked.append(args[-1])
        assert kw == {"spellings": ["u", "u@example.com"]}
        return 1

    async def census_spellings(org: str, scope_type: str, value: str) -> list[str]:
        return [value, f"{value}@example.com"]

    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    monkeypatch.setattr(steps_pg, "pg_written_after", written_after)
    # The alias step finds the rows by the user's spellings.
    monkeypatch.setattr(replay, "census_spellings", census_spellings)
    entry = {**_completed(), "completed_at": _now()}
    assert asyncio.run(replay._written_after(entry)) == 1
    assert asked == [{*_ACCESS, *_ALIASES, *_VERIFIERS}]


def _steps(monkeypatch: pytest.MonkeyPatch, order: list[str], fail: bool = False) -> None:
    """Fake saga steps that record their name, or fail."""
    from server.core import namespace_write_marks
    from server.erasure.app import saga_steps

    def step(name: str) -> Any:
        async def run(org: str, scope: Any) -> int:
            order.append(name)
            if fail:
                raise RuntimeError("a mutation timed out")
            return 0

        return run

    async def bump(*a: Any) -> None:
        order.append("bump")

    for steps in ("USER_STEPS", "NAMESPACE_STEPS"):
        fakes = tuple((n, step(n)) for n, _ in getattr(saga_steps, steps))
        monkeypatch.setattr(saga_steps, steps, fakes)
    monkeypatch.setattr(namespace_write_marks, "bump", bump)


def _completed(**kw: Any) -> dict[str, Any]:
    return {**_open([]), "completed_at": datetime(2026, 1, 2), **kw}


def test_a_postgres_replay_runs_only_the_postgres_steps_then_completes_its_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.store import pg_ledger

    order: list[str] = []

    async def record(row: Any) -> None:
        order.append("record")

    async def complete(org: str, erasure_id: str, at: datetime) -> None:
        order.append(f"complete:{at.isoformat()}")

    async def no_checkpoint(**kw: Any) -> None:
        raise AssertionError("a Postgres replay wrote a ClickHouse checkpoint")

    async def no_audit(**kw: Any) -> None:
        raise AssertionError("ClickHouse's audit trail already holds the erasure")

    async def none_marked(org: str, erasure_id: str) -> set[str]:
        return set()

    _steps(monkeypatch, order)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", none_marked)
    monkeypatch.setattr(pg_ledger, "complete", complete)
    monkeypatch.setattr(replay, "checkpoint", no_checkpoint)
    monkeypatch.setattr(replay.audit, "emit", no_audit)
    status = asyncio.run(replay.replay(_completed(), "postgres", _now()))
    assert status == "completed"
    # Recorded open, the steps, then completed at the time ClickHouse records.
    assert order[:2] == ["record", "bump"] and order[-1] == "complete:2026-01-02T00:00:00"
    assert set(order[2:-1]) == replay.PG_STEPS & _names(USER_STEPS)


def _clickhouse_replay(
    monkeypatch: pytest.MonkeyPatch, fail: bool, done: list[str] | None = None, **entry: Any
) -> tuple[list[str], list[dict[str, Any]], list[dict[str, Any]]]:
    from server.erasure.store import ledger

    order: list[str] = []
    checkpoints: list[dict[str, Any]] = []
    audits: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        checkpoints.append(kw)
        order.append(f"checkpoint:{kw['status']}")

    async def emit(**kw: Any) -> None:
        audits.append(kw)

    async def restored(org: str, erasure_id: str, **kw: Any) -> dict[str, Any] | None:
        if not done:
            return None
        return {"status": "in_progress", "completed_at": None, "done": set(done)}

    _steps(monkeypatch, order, fail=fail)
    monkeypatch.setattr(ledger, "trusted_row", restored)
    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(replay.audit, "emit", emit)
    asyncio.run(replay.replay(_completed(**entry), "clickhouse", _now()))
    return order, checkpoints, audits


def test_a_clickhouse_replay_is_pending_until_every_step_ran(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.domain.failure_reason import REPLAY_PENDING_REASON

    order, checkpoints, audits = _clickhouse_replay(monkeypatch, fail=False)
    pending, done = checkpoints
    assert pending["status"] == "failed" and pending["failure_reason"] == REPLAY_PENDING_REASON
    assert done["status"] == "completed" and done["current_step"] == 99
    assert done["completed_at"] == datetime(2026, 1, 2)
    assert order[0] == "checkpoint:failed" and order[-1] == "checkpoint:completed"
    ((audit,),) = [audits]
    assert audit["event_type"] == "erasure.completed" and audit["actor"] == "loom-reconcile"


def test_a_clickhouse_replay_whose_step_fails_stays_pending_and_names_the_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its row stays the pending one, which the recovery worker never resumes, and no
    census runs: the reconcile reports the step and is run again."""
    from server.erasure.app.saga_steps import USER_STEPS, ErasureStepError

    first = next(n for n, _ in USER_STEPS if n not in PG_AUTHORITY_STEPS)
    with pytest.raises(ErasureStepError) as e:
        _clickhouse_replay(monkeypatch, fail=True)
    assert e.value.step == first


@pytest.mark.parametrize(
    "scope_type, scope_value, scope",
    [
        ("user_id", "u", "u"),
        ("namespace", "n", "n"),
        ("namespace_list", '{"namespaces":["a","b"]}', ["a", "b"]),
    ],
)
def test_the_replay_runs_each_step_over_the_scope_its_saga_did(
    monkeypatch: pytest.MonkeyPatch, scope_type: str, scope_value: str, scope: Any
) -> None:
    from server.erasure.app import saga_steps
    from server.erasure.store import mutations

    seen: list[tuple[Any, str]] = []
    recorded: set[datetime] = set()

    def step(name: str) -> Any:
        async def run(org: str, s: Any) -> int:
            seen.append((s, name))
            recorded.add(mutations.recorded())
            return 0

        return run

    async def none(**kw: Any) -> None:
        return None

    steps = saga_steps.USER_STEPS if scope_type == "user_id" else saga_steps.NAMESPACE_STEPS
    attr = "USER_STEPS" if scope_type == "user_id" else "NAMESPACE_STEPS"
    monkeypatch.setattr(saga_steps, attr, tuple((n, step(n)) for n, _ in steps))
    monkeypatch.setattr(replay, "checkpoint", none)

    async def nothing_done(org: str, erasure_id: str, **kw: Any) -> None:
        return None

    from server.erasure.store import ledger

    monkeypatch.setattr(ledger, "trusted_row", nothing_done)
    monkeypatch.setattr(replay.audit, "emit", none)

    async def bump(*a: Any) -> None:
        return None

    from server.core import namespace_write_marks

    monkeypatch.setattr(namespace_write_marks, "bump", bump)
    entry = _completed(scope_type=scope_type, scope_value=scope_value)
    asyncio.run(replay.replay(entry, "clickhouse", _now()))
    assert seen and all(s == scope for s, _ in seen)
    # And at the time its saga did: the code-index purge refuses on work begun before it.
    assert recorded == {entry["requested_at"].replace(tzinfo=UTC)}


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_no_ledger_read_that_resumes_or_requeues_returns_a_pending_replay() -> None:
    """Of a pending replay, an ordinary failed saga and an abandoned one, the recovery
    worker's reads and `still_open` return the ones they act on, never the pending one."""
    from server.erasure.domain.failure_reason import (
        ABANDONED_REASON_PREFIX,
        REPLAY_PENDING_REASON,
        caller_reason,
    )
    from server.erasure.store import ledger

    rows = {
        "00000000-0000-0000-0000-00000000000a": (REPLAY_PENDING_REASON, 1),
        "00000000-0000-0000-0000-00000000000b": ("memory.tombstone: TIMEOUT", 1),
        "00000000-0000-0000-0000-00000000000c": (f"{ABANDONED_REASON_PREFIX}5) exceeded", 5),
    }
    values = ", ".join(
        f"('{id}', 'o', 'user_id', 'u', 'failed', '{reason}', {attempts}, 1, "
        "now() - INTERVAL 1 HOUR)"
        for id, (reason, attempts) in rows.items()
    )
    setup = [
        clickhouse_local.ddl("erasure_requests"),
        "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
        f"failure_reason, attempts, version, last_checkpoint_at) VALUES {values}",
    ]

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            return clickhouse_local.run(setup, sql, params)

    def ids(found: list[Any]) -> list[str]:
        return sorted(str(r["id"])[-1] for r in found)

    reads = {"st": 60, "ma": 5, "bs": 10}
    stuck = ledger.list_stuck_in_progress(
        stale_threshold_seconds=reads["st"],
        max_attempts=reads["ma"],
        batch_size=reads["bs"],
        ch=_CH(),
    )
    exhausted = ledger.list_unabandoned_exhausted(
        stale_threshold_seconds=reads["st"], max_attempts=1, batch_size=reads["bs"], ch=_CH()
    )
    assert ids(asyncio.run(stuck)) == ["b"]
    assert ids(asyncio.run(exhausted)) == ["b"]  # the abandoned one is already terminal
    assert ids(asyncio.run(ledger.still_open(ch=_CH()))) == ["b"]
    # A requester reads the reason whole.
    assert caller_reason(REPLAY_PENDING_REASON) == REPLAY_PENDING_REASON


def test_re_verify_neither_counts_nor_resumes_a_pending_replay(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Its census would count the user's writes made after the erasure, and a resume
    would delete them: `loom reconcile` owns it."""
    import argparse

    from server.cli import hygiene
    from server.erasure.app import saga
    from server.erasure.domain.failure_reason import REPLAY_PENDING_REASON
    from server.erasure.store import census, ledger
    from server.erasure.store import health as erasure_health

    row = {**_open([]), "failure_reason": REPLAY_PENDING_REASON, "actor": "loom-reconcile"}

    async def failed(**kw: Any) -> list[Any]:
        return [row]

    async def never(*a: Any, **k: Any) -> Any:
        raise AssertionError("re-verify counted or resumed a pending replay")

    monkeypatch.setattr(ledger, "list_failed_requests", failed)
    monkeypatch.setattr(census, "evidence_census", never)
    monkeypatch.setattr(saga, "run_saga", never)

    async def gauges(**kw: Any) -> dict[str, int]:
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    monkeypatch.setattr(erasure_health, "integrity_counts", gauges)
    args = argparse.Namespace(
        purge=False,
        completed_since=None,
        org="",
        id=[],
        orphan_graph=False,
        resume=True,
        skip_external=False,
    )
    assert asyncio.run(hygiene._re_verify_run(object(), args)) == 1
    assert REPLAY_PENDING_REASON in capsys.readouterr().out


def test_a_replay_skips_the_steps_the_restored_copy_shows_ran(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The saga was still running at the point: a step done before it has its effect in
    the restored copy, and run again it would delete what the user wrote after it."""
    from server.erasure.app.saga_steps import USER_STEPS
    from server.erasure.store import pg_ledger

    ran = [n for n, _ in USER_STEPS if n not in PG_AUTHORITY_STEPS | CH_AUTHORITY_STEPS]
    done = ran[:3]
    order, checkpoints, _ = _clickhouse_replay(monkeypatch, fail=False, done=done)
    assert checkpoints[0]["steps_completed"] == sorted(done)  # kept for a run again
    assert [n for n in order if n in ran] == ran[3:]

    order = []

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return {"pg_memory.delete"}

    async def complete(*a: Any) -> None:
        return None

    _steps(monkeypatch, order)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    monkeypatch.setattr(pg_ledger, "complete", complete)
    asyncio.run(replay.replay(_completed(), "postgres", _now()))
    assert set(order) - {"bump"} == (replay.PG_STEPS & _names(USER_STEPS)) - {"pg_memory.delete"}


def test_a_postgres_step_is_marked_in_the_transaction_it_commits() -> None:
    """`_mark_step` writes on the step's own connection, under the running saga and
    step; outside a saga it writes nothing."""
    from server.erasure.store import mutations, steps_pg

    class _Conn:
        def __init__(self) -> None:
            self.calls: list[tuple[str, tuple[Any, ...]]] = []

        async def execute(self, sql: str, *args: Any) -> str:
            self.calls.append((sql, args))
            return "UPDATE 1"

    conn = _Conn()
    asyncio.run(steps_pg._mark_step(conn, "o"))
    assert conn.calls == []
    saga = "00000000-0000-0000-0000-000000000001"
    with mutations.saga_scope(saga), mutations.step_scope("pg_memory.delete"):
        asyncio.run(steps_pg._mark_step(conn, "o"))
    ((sql, args),) = conn.calls
    assert "array_append(pg_steps" in sql
    assert args[0] == "o" and str(args[1]) == saga and args[2] == "pg_memory.delete"


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_erasure_completed_in_the_points_second_is_replayed() -> None:
    """`completed_at` keeps whole seconds: one stored at the point's second completed at
    or after it as often as before."""
    from server.erasure.store import ledger

    setup = [
        clickhouse_local.ddl("erasure_requests"),
        "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
        "completed_at, version) VALUES ('00000000-0000-0000-0000-00000000000a', 'o', "
        "'user_id', 'u', 'completed', '2026-01-02 12:00:00', 1), "
        "('00000000-0000-0000-0000-00000000000b', 'o', 'user_id', 'u', 'completed', "
        "'2026-01-02 11:59:59', 1)",
    ]

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            return clickhouse_local.run(setup, sql, params)

    point = datetime(2026, 1, 2, 12, 0, 0, 500_000, tzinfo=UTC)
    rows = asyncio.run(ledger.completed_since(point, ch=_CH()))
    assert [str(r["id"])[-1] for r in rows] == ["a"]


@pytest.mark.parametrize("restored", ["clickhouse", "postgres"])
def test_a_requeue_keeps_the_postgres_steps_the_authority_records(
    monkeypatch: pytest.MonkeyPatch, restored: str
) -> None:
    """After a ClickHouse restore the live Postgres holds what its committed steps did;
    after a Postgres restore the copy's marks say which committed before the point, a
    mark landing before ClickHouse's checkpoint names its step."""
    from server.erasure.store import pg_ledger

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return {"pg_memory.delete", "pg_knowledge.delete"}

    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    entry = {**_open(["pg_memory.delete"]), "pg_steps": ["pg_memory.delete"]}
    asyncio.run(replay.requeue(entry, restored, _now()))  # type: ignore[arg-type]
    (ck,) = written
    if restored == "clickhouse":
        assert ck["steps_completed"] == ["pg_memory.delete"]
    else:  # marked in the copy, though ClickHouse's checkpoint had not named it yet
        assert ck["steps_completed"] == ["pg_knowledge.delete", "pg_memory.delete"]


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_erasures_stopped_since_the_point_are_those_abandoned_since_and_any_pending() -> None:
    """Fails when the copy after a Postgres restore leaves out an erasure no reconcile
    runs whose captures may have run after the point: one abandoned since the point, or
    one a replay left pending, whose row is written before the steps it runs. One
    abandoned before the point captured before it; a completed, failed or running one is
    listed with the erasures run again or requeued."""
    from server.erasure.domain.failure_reason import (
        ABANDONED_REASON_PREFIX,
        REPLAY_PENDING_REASON,
    )
    from server.erasure.store import ledger

    before, after = "2026-01-02 11:00:00", "2026-01-02 13:00:00"
    abandoned = f"{ABANDONED_REASON_PREFIX}5) exceeded"
    rows = {
        "abandoned after": ("failed", abandoned, after),
        "abandoned before": ("failed", abandoned, before),
        "pending before": ("failed", REPLAY_PENDING_REASON, before),
        "failed after": ("failed", "a step failed", after),
        "completed after": ("completed", "", after),
        "running after": ("in_progress", "", after),
    }
    setup = [
        clickhouse_local.ddl("erasure_requests"),
        *(
            "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
            f"failure_reason, last_checkpoint_at, version) VALUES (generateUUIDv4(), 'o', "
            f"'namespace', '{value}', '{status}', '{reason}', '{at}', 1)"
            for value, (status, reason, at) in rows.items()
        ),
    ]
    point = datetime(2026, 1, 2, 12, 0, 0, 500_000, tzinfo=UTC)
    stopped = asyncio.run(ledger.stopped_since(point, ch=clickhouse_local.LocalCH(*setup)))
    assert sorted(r["scope_value"] for r in stopped) == ["abandoned after", "pending before"]


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_restored_ledger_is_trusted_only_before_the_point_or_from_the_reconcile() -> None:
    """A `BACKUP` copies its tables one after another from its start: a row checkpointed
    after it may be restored without its deletes in a table copied earlier. A step a
    census reopened is not done."""
    from server.erasure.domain.failure_reason import ABANDONED_REASON_PREFIX

    def row(
        k: str,
        version: int,
        status: str,
        at: str,
        *,
        actor: str = "human:r",
        reason: str = "",
        steps: str = "[]",
        residue: str = "",
    ) -> str:
        return (
            f"('00000000-0000-0000-0000-00000000000{k}', 'o', 'user_id', 'u', '{status}', "
            f"'{reason}', '{at}', {steps}, '{residue}', '{actor}', {version}, '{at}')"
        )  # fmt: skip

    before, after = "2026-01-02 11:00:00", "2026-01-02 13:00:00"
    rows = [
        # a: running before the point, completed after it by the saga: not trusted.
        row("a", 1, "in_progress", before, steps="['memory.retire', 'agent_events.scrub']",
            residue='{"loom.memory": 2}'),
        row("a", 2, "completed", after),
        # b: completed by a run of the reconcile, after the point: trusted.
        row("b", 1, "completed", after, actor="loom-reconcile"),
        # c: abandoned before the point.
        row("c", 1, "failed", before, reason=f"{ABANDONED_REASON_PREFIX}5) exceeded"),
        # d: only after the point.
        row("d", 1, "completed", after),
        # e: a saga a reconcile requeued, which the recovery worker completed after the
        # point: its rows name the worker, and are not trusted.
        row("e", 1, "completed", after, actor="erasure-recovery-worker"),
    ]  # fmt: skip
    # One insert per row, merges stopped: each checkpoint is its own row, as the saga
    # writes them, until a merge keeps only the latest.
    setup = [
        clickhouse_local.ddl("erasure_requests"),
        "SYSTEM STOP MERGES loom.erasure_requests",
        *(
            "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
            "failure_reason, completed_at, steps_completed, residue, actor, version, "
            f"last_checkpoint_at) VALUES {r}"
            for r in rows
        ),
    ]

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            got = clickhouse_local.run(setup, sql, params)
            return got[0] if got else None

    def trusted(k: str) -> Any:
        # The real read: the autouse fixture stubs `ledger.trusted_row`.
        return asyncio.run(
            _trusted_row(
                "o",
                f"00000000-0000-0000-0000-00000000000{k}",
                before=datetime(2026, 1, 2, 12, 0, 0, 500_000),
                actor="loom-reconcile",
                ch=_CH(),
            )
        )

    a = trusted("a")
    assert a["status"] == "in_progress"
    assert a["done"] == {"agent_events.scrub"}  # the residue's owner runs again
    assert trusted("b")["status"] == "completed"
    assert trusted("c")["status"] == "abandoned"
    assert trusted("d") is None
    assert trusted("e") is None


def test_a_resumed_saga_registers_its_ledger_row_and_unmarks_what_its_census_reopens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json

    from server.core import pg
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger

    calls: list[Any] = []

    async def noop(*a: Any, **k: Any) -> None:
        return None

    async def record(row: Any) -> None:
        calls.append(("record", str(row["id"])))

    async def unmark(org: str, erasure_id: str, steps: Any) -> None:
        calls.append(("unmark", list(steps)))

    async def user_saga(
        org: str, user_id: str, *, completed: Any, row: Any, verify: Any
    ) -> list[Any]:
        calls.append(("steps", completed & {"pg_memory.delete", "memory.refusals.delivered"}))
        verify.update({"per_table": {}, "count": 0, "verified_at": datetime(2026, 1, 1)})
        return []

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "verify_deployment", noop)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "unmark_steps", unmark)
    monkeypatch.setattr(pg_ledger, "complete", noop)
    monkeypatch.setattr(saga, "_saga_user_id", user_saga)
    monkeypatch.setattr(saga, "checkpoint", noop)
    monkeypatch.setattr(saga.audit, "emit", noop)
    erasure_id = "00000000-0000-0000-0000-000000000001"
    asyncio.run(
        saga.run_saga(
            input=ErasureRequestInput(
                org="o", scope_type="user_id", scope_value="u", requester="r"
            ),
            row={"id": erasure_id, "org": "o", "actor": "human:r"},  # type: ignore[typeddict-item]
            erasure_id=erasure_id,
            requested_at=datetime(2026, 1, 1),
            previously_completed={"pg_memory.delete", "memory.refusals.delivered"},
            residue=json.dumps({"pg:loom.memory_current": 1}),
        )
    )
    # The capture after `pg_memory.delete`'s wait runs again with it.
    assert calls == [("record", erasure_id), ("unmark", ["pg_memory.delete"]), ("steps", set())]


@pytest.mark.parametrize("ended", ["completed", "abandoned"])
def test_a_requeue_marks_the_ledger_row_of_an_erasure_the_restored_row_ended(
    monkeypatch: pytest.MonkeyPatch, ended: str
) -> None:
    """The Postgres ledger missed how the erasure ended (`saga._complete_ledger_row`,
    `recovery._abandon`): the restored ClickHouse row says so, and it is not run again."""
    from server.erasure.store import ledger, pg_ledger

    marked: list[Any] = []

    async def restored(org: str, erasure_id: str, **kw: Any) -> dict[str, Any]:
        return {"status": ended, "completed_at": datetime(2026, 1, 2), "done": set()}

    def mark(name: str) -> Any:
        async def run(org: str, erasure_id: str, at: datetime) -> None:
            marked.append((name, at))

        return run

    async def no_checkpoint(**kw: Any) -> None:
        raise AssertionError("requeued an erasure that ended")

    monkeypatch.setattr(ledger, "trusted_row", restored)
    monkeypatch.setattr(pg_ledger, "complete", mark("completed"))
    monkeypatch.setattr(pg_ledger, "abandon", mark("abandoned"))
    monkeypatch.setattr(replay, "checkpoint", no_checkpoint)
    asyncio.run(replay.requeue(_open([]), "clickhouse", _now()))  # type: ignore[arg-type]
    assert marked == [(ended, datetime(2026, 1, 2))]


def _held(namespace: str, uri: str, uploaded: str = "") -> dict[str, Any]:
    """A held head as `held_sources` reads it; `uploaded` names an uploaded file."""
    return {
        "org": "o",
        "namespace": namespace,
        "source_uri": uri,
        "uploaded": bool(uploaded),
        "original_filename": uploaded,
    }


def test_a_clickhouse_restore_names_each_knowledge_namespace_to_rechunk(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A document's chunks live in ClickHouse alone, so those of a held head are gone. An
    uploaded file, which `loom rechunk` skips, is named to ingest again instead."""
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    async def zero(*a: Any) -> int:
        return 0

    async def sources() -> list[dict[str, Any]]:
        many = [_held("big", f"kb://{i}") for i in range(21)]
        odd = _held("docs", "https://h/d?id=1&rev=2 x")
        upload = _held("docs", "kb://deck.pdf", uploaded="Deck.pdf")
        return [_held("docs", "kb://a"), odd, upload, *many]

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", zero)
    monkeypatch.setattr(knowledge_reconcile, "hold", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "held_sources", sources)
    since: list[datetime] = []

    async def lost(after: datetime) -> list[dict[str, Any]]:
        since.append(after)
        return [{"org": "o", "namespace": "docs", "source_uri": "kb://sales.xlsx"}]

    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", lost)
    point = _now()
    rc = asyncio.run(cli_restore.reconcile("clickhouse", point, apply=True, ch=_CH(), steps=[]))
    assert rc == 0
    out = capsys.readouterr().out
    # A dataset whose catalog row was written after the point may miss rows until an ingest.
    assert since == [point - cli_restore.margin()]
    assert "to ingest again (its datasets may miss rows): org o, namespace docs" in out
    assert "source_uri kb://sales.xlsx" in out
    # A few sources one by one; a namespace with many, whole, saying so.
    assert "loom rechunk --org o --namespace docs --source-uri kb://a --apply" in out
    # Quoted for the shell the operator pastes it into.
    assert "--source-uri 'https://h/d?id=1&rev=2 x' --apply" in out
    assert "loom rechunk --org o --namespace big --apply  (21 sources;" in out
    # An uploaded file is cut from its original: named to ingest again, never to re-chunk.
    assert (
        "to ingest again (an uploaded file, its chunks lost): org o, namespace docs, "
        "source_uri kb://deck.pdf, file Deck.pdf"
    ) in out
    assert "kb://deck.pdf --apply" not in out


def test_an_unread_code_registry_refuses_before_any_write(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], _registry_read: list[bool]
) -> None:
    from server.code.app.index.repo_registry import REGISTRY_UNREAD_MESSAGE
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    async def no_write(*a: Any, **k: Any) -> Any:
        raise AssertionError("wrote before the registry was read")

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(restore_reconcile, "republish", no_write)
    monkeypatch.setattr(knowledge_reconcile, "hold", no_write)
    _registry_read[0] = False
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=True, ch=_CH(), steps=[]))
    assert rc == 2
    assert capsys.readouterr().err == f"loom reconcile: refused: {REGISTRY_UNREAD_MESSAGE}\n"


@pytest.mark.parametrize("copied", [False, True])
def test_the_repository_mirror_is_rebuilt_once_before_the_registry_read(
    monkeypatch: pytest.MonkeyPatch, copied: bool
) -> None:
    """The registry is read from the head, and a refused read stops the run. A Postgres
    restored to before the head's copy runs the copy whole, so its pass is recorded only
    after its own rebuild of the mirror; once copied, the mirror is rebuilt once from the
    head. Either way the mirror holds no sealed token before the read can stop the run."""
    from server.code.app.index import repo_registry
    from server.core import mode_steps, pg_code_repos
    from server.memory.app import restore_reconcile

    order: list[str] = []

    async def none(*a: Any) -> list[Any]:
        return []

    async def open_steps(steps: list[str]) -> list[str]:
        return [] if copied else list(steps)

    async def run_once(name: str, step: Any) -> int:
        order.append(name)
        if step.clear is not None:
            await step.clear()
        order.append("passed")
        return 0

    async def refused(ch: Any = None) -> bool:
        order.append("read")
        return False

    async def rebuild(ch: Any) -> int:
        order.append("rebuild")
        return 0

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    monkeypatch.setattr(mode_steps, "run_once", run_once)
    monkeypatch.setattr(repo_registry, "read_registry", refused)
    monkeypatch.setattr(pg_code_repos, "rebuild_mirror", rebuild)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=True, ch=_CH(), steps=[]))
    assert rc == 2
    if copied:
        assert order == ["rebuild", "read"]
    else:
        assert order == [pg_code_repos.STEP, "rebuild", "passed", "read"]


@pytest.mark.parametrize(
    ("restored", "apply", "owed", "parked", "replayed", "rebuilds"),
    [
        ("postgres", True, 1, 0, "completed", 2),
        ("postgres", True, 0, 1, "completed", 2),  # a parked delivery is owed too
        ("postgres", True, 1, 0, "failed", 2),  # whatever the replay did
        ("postgres", True, 0, 0, "completed", 1),
        ("postgres", False, 1, 0, "completed", 0),
        ("clickhouse", True, 1, 0, "completed", 1),
    ],
)
def test_a_postgres_restore_rebuilds_the_registry_mirror_again_once_the_erasures_ran(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    restored: str,
    apply: bool,
    owed: int,
    parked: int,
    replayed: str,
    rebuilds: int,
) -> None:
    """A replayed user erasure rewrites registry rows, whose mirror rows only a sender
    lands, and none runs. Fails when an applied Postgres reconcile that ran its erasures
    leaves the mirror owed a delivery, parked or not, or rebuilds it when none is owed, on
    a dry run or after a ClickHouse restore; the second rebuild comes after the erasures
    and before the index reset, and adds its own step time."""
    from server.core import pg_mirrors, pg_registry

    order: list[str] = []
    _erasure_order(monkeypatch, order)
    asked: list[str] = []

    async def rebuild(ch: Any) -> int:
        order.append("rebuild")
        return 4

    async def backlog(table: str) -> pg_mirrors.Backlog:
        asked.append(table)
        return pg_mirrors.Backlog(owed, parked, None)

    async def erase(*a: Any, **k: Any) -> str:
        order.append("erase")
        return replayed

    monkeypatch.setattr(pg_registry, "rebuild_mirror", rebuild)
    monkeypatch.setattr(pg_mirrors, "backlog", backlog)
    monkeypatch.setattr(replay, "replay", erase)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(cli_restore.reconcile(restored, _now(), apply=apply, ch=_CH(), steps=steps))
    assert rc == (0 if replayed == "completed" else 1)
    ran = [name for name in order if name in ("rebuild", "erase", "requeue", "reset")]
    after = (
        ["erase", "requeue", "rebuild", "reset"] if rebuilds == 2 else ["erase", "requeue", "reset"]
    )
    assert ran == ["rebuild"] * min(rebuilds, 1) + (after if apply else [])
    assert [s.step for s in steps].count("namespaces_mirror") == rebuilds
    line = "namespaces mirror: rebuilt from the Postgres head (4 rows)"
    assert capsys.readouterr().out.count(line) == rebuilds
    assert asked == ([pg_registry.TABLE] if apply and restored == "postgres" else [])


def test_erasures_are_read_from_the_point_and_revisions_from_before_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An erasure completed before the point is in the restored store: running it again
    would delete what the user wrote after it. Revisions and redactions are read from a
    margin earlier."""
    from server.memory.app import restore_reconcile

    seen: dict[str, datetime] = {}

    async def erasures(restored: str, after: datetime) -> list[Any]:
        seen["erasures"] = after
        return []

    async def redactions(restored: str, after: datetime) -> list[Any]:
        seen["redactions"] = after
        return []

    async def none(*a: Any) -> list[Any]:
        return []

    monkeypatch.setattr(replay, "completed_since", erasures)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", redactions)
    point = _now()
    assert (
        asyncio.run(cli_restore.reconcile("postgres", point, apply=False, ch=_CH(), steps=[])) == 0
    )
    assert seen["erasures"] == point
    assert seen["redactions"] == point - cli_restore.margin()


def test_a_failed_entry_does_not_stop_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    """The republication and the redactions run whatever an erasure did."""
    from server.memory.app import restore_reconcile

    order: list[str] = []

    async def completed_since(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}]

    async def none(*a: Any) -> list[Any]:
        return []

    async def boom(entry: Any, restored: str, point: datetime) -> str:
        raise RuntimeError("the erasure failed")

    async def zero(ch: Any) -> int:
        return 0

    async def republish(after: datetime, ch: Any) -> restore_backlog.Republished:
        order.append("republish")
        return restore_backlog.Republished(0, 0)

    async def redactions(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"memory_id": "m", "version": 1}]

    async def redact(entry: Any, restored: str) -> str:
        order.append("redact")
        return "redacted"

    monkeypatch.setattr(replay, "completed_since", completed_since)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(replay, "replay", boom)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", zero)
    monkeypatch.setattr(restore_reconcile, "republish", republish)
    monkeypatch.setattr(knowledge_reconcile, "hold", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", _zero_knowledge)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", redactions)
    monkeypatch.setattr(restore_reconcile, "replay_redaction", redact)
    rc = asyncio.run(cli_restore.reconcile("clickhouse", _now(), apply=True, ch=_CH(), steps=[]))
    assert rc == 1
    assert order == ["republish", "redact"]


def test_the_recovery_pass_keeps_the_postgres_ledger_and_marks_an_abandonment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each pass copies ClickHouse's ledger in and sweeps old rows, counting both, and a
    failure there is noted without stopping the pass; an abandoned saga's row is marked
    abandoned, so a reconcile never runs it again."""
    from server.core import pg
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger
    from server.erasure.workers import recovery

    calls: list[Any] = []

    async def copied(limit: int) -> int:
        return 3

    async def swept(limit: int) -> int:
        return 1

    async def noop(*a: Any, **k: Any) -> None:
        return None

    async def abandon(org: str, erasure_id: str, at: datetime) -> None:
        calls.append(("abandon", org, erasure_id))

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "backfill", copied)
    monkeypatch.setattr(pg_ledger, "sweep", swept)
    monkeypatch.setattr(pg_ledger, "abandon", abandon)
    monkeypatch.setattr(recovery.audit, "emit", noop)
    monkeypatch.setattr(saga, "checkpoint", noop)
    result, cfg = recovery.RecoveryResult(), recovery.RecoveryConfig()
    asyncio.run(recovery._keep_pg_ledger(result, cfg))
    assert (result.ledger_copied, result.ledger_swept) == (3, 1)

    async def down(limit: int) -> int:
        raise ConnectionError("the authority is unreachable")

    noted: list[str] = []
    monkeypatch.setattr(pg_ledger, "backfill", down)
    monkeypatch.setattr(recovery.pass_context, "note_failure", lambda e, what: noted.append(what))
    asyncio.run(recovery._keep_pg_ledger(recovery.RecoveryResult(), cfg))
    assert noted == ["erasure.ledger"]

    row = {
        **_open(["memory.tombstone"]),
        "actor": "human:r",
        "requester": "r",
        "urgency": "normal",
        "failure_reason": "",
    }
    asyncio.run(
        recovery._abandon(
            row=row,  # type: ignore[arg-type]
            cfg=cfg,
            result=result,
            attempts=5,
            last_error="",
            completed={"memory.tombstone"},
            verify={},
        )
    )
    assert calls == [("abandon", "o", row["id"])]

    async def ledger_down(*a: Any) -> None:
        raise ConnectionError("the authority is unreachable")

    noted.clear()
    monkeypatch.setattr(pg_ledger, "abandon", ledger_down)
    asyncio.run(
        recovery._abandon(
            row=row,  # type: ignore[arg-type]
            cfg=cfg,
            result=result,
            attempts=5,
            last_error="",
            completed={"memory.tombstone"},
            verify={},
        )
    )
    assert noted == ["erasure.ledger"]  # noted; the next pass's `backfill` copies it


def test_a_request_whose_first_checkpoint_fails_closes_its_ledger_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its caller is told it failed: left open, a reconcile after a ClickHouse restore
    would find it and run it; marked ended, a saga that resumes it could never close it."""
    from server.core import pg
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger

    calls: list[str] = []

    async def record(row: Any) -> None:
        calls.append("record")

    async def forget(org: str, erasure_id: str) -> None:
        calls.append("forget")

    async def checkpoint(**kw: Any) -> None:
        raise ConnectionError("ClickHouse refused the insert")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "forget", forget)
    monkeypatch.setattr(saga, "checkpoint", checkpoint)
    with pytest.raises(ConnectionError):
        asyncio.run(
            saga.begin_erasure(
                ErasureRequestInput(org="o", scope_type="user_id", scope_value="u", requester="r")
            )
        )
    # Deleted, not ended: the insert may have landed, and a resumed saga records the row
    # again (`run_saga`), which its completion then closes.
    assert calls == ["record", "forget"]


def test_a_replay_runs_nothing_for_an_erasure_the_restored_row_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every step ran before the point, or an earlier run of the reconcile replayed it:
    no pending row, no steps, no second audit row."""
    from server.erasure.store import ledger

    async def restored(org: str, erasure_id: str, **kw: Any) -> dict[str, Any]:
        return {"status": "completed", "completed_at": datetime(2026, 1, 2), "done": set()}

    async def nothing(**kw: Any) -> None:
        raise AssertionError("replayed an erasure the restored row completed")

    monkeypatch.setattr(ledger, "trusted_row", restored)
    monkeypatch.setattr(replay, "checkpoint", nothing)
    monkeypatch.setattr(replay.audit, "emit", nothing)
    assert asyncio.run(replay.replay(_completed(), "clickhouse", _now())) == "completed"  # type: ignore[arg-type]


def test_the_ledger_sweep_runs_after_a_copy_that_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import pg
    from server.erasure.store import pg_ledger
    from server.erasure.workers import recovery

    async def down(limit: int) -> int:
        raise ConnectionError("ClickHouse is unreachable")

    async def swept(limit: int) -> int:
        return 4

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "backfill", down)
    monkeypatch.setattr(pg_ledger, "sweep", swept)
    monkeypatch.setattr(recovery.pass_context, "note_failure", lambda e, what: None)
    result = recovery.RecoveryResult()
    asyncio.run(recovery._keep_pg_ledger(result, recovery.RecoveryConfig()))
    assert result.ledger_swept == 4


def test_the_documents_clickhouse_lacks_or_holds_older_are_held_page_by_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A document head ClickHouse holds at an older version, or not at all, is held; one
    it holds at the same version is not; the next page starts after the last key of the
    one before."""
    from server.knowledge.store import pg_documents

    docs = [[{"org": "o", "namespace": "n", "source_uri": u, "version": v}
             for u, v in (("kb://a", 2), ("kb://b", 3))], []]  # fmt: skip
    doc_afters: list[Any] = []

    async def doc_page(after: Any, limit: int) -> list[dict[str, Any]]:
        doc_afters.append(after)
        return docs[len(doc_afters) - 1]

    held_docs: list[Any] = []

    async def hold_heads(keys: Any) -> int:
        held_docs.extend(keys)
        return len(keys)

    class _Documents:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            return [{"org": "o", "namespace": "n", "source_uri": "kb://a", "v": 2}]

    monkeypatch.setattr(pg_documents, "head_page", doc_page)
    monkeypatch.setattr(pg_documents, "hold_heads", hold_heads)
    assert asyncio.run(knowledge_reconcile.hold_documents_behind(_Documents(), page=2)) == 1
    assert held_docs == [("o", "n", "kb://b")]
    assert doc_afters == [None, ("o", "n", "kb://b")]


def test_a_replay_s_audit_row_names_no_mirror_of_its_list_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mirror = "acl-0123456789abcdef01234567"
    scope = json.dumps({"namespaces": ["A", mirror]})
    _, _, audits = _clickhouse_replay(
        monkeypatch, fail=False, scope_type="namespace_list", scope_value=scope
    )
    [audit] = audits
    assert json.loads(audit["subject"]["scope_value"])["namespaces"] == ["A"]


@pytest.mark.parametrize("source", ["entry", "current", "trusted"])
@pytest.mark.parametrize("action", ["replay", "requeue"])
def test_a_restore_preserves_privacy_even_when_it_returns_before_running_steps(
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    action: str,
) -> None:
    from server.core import pg
    from server.erasure.store import ledger, pg_ledger

    order: list[str] = []

    async def current(*a: Any, **kw: Any) -> bool:
        return source == "current"

    async def trusted(*a: Any, **kw: Any) -> Any:
        return {
            "status": "completed",
            "completed_at": _now(),
            "done": set(),
            "mirror_marked": source == "trusted",
        }

    async def promote(*a: Any, **kw: Any) -> None:
        order.append("ch-mark")

    async def record(row: Any) -> None:
        assert row["mirror_marked"]
        order.append("pg-mark")

    async def complete(*a: Any, **kw: Any) -> None:
        order.append("ended")

    async def no_checkpoint(**kw: Any) -> None:
        raise AssertionError("a completed receipt was replaced")

    monkeypatch.setattr(ledger, "mirror_mark", current)
    monkeypatch.setattr(ledger, "trusted_row", trusted)
    monkeypatch.setattr(ledger, "promote_mirror_mark", promote)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "complete", complete)
    monkeypatch.setattr(replay, "checkpoint", no_checkpoint)
    entry = _completed(mirror_marked=source == "entry")
    asyncio.run(getattr(replay, action)(entry, "clickhouse", _now()))
    assert order[:2] == ["pg-mark", "ch-mark"]
    assert order == ["pg-mark", "ch-mark"] + (["ended"] if action == "requeue" else [])


def test_a_replay_discovering_a_mirror_keeps_its_pending_fence_until_it_finishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg
    from server.erasure.domain.failure_reason import REPLAY_PENDING_REASON
    from server.erasure.store import ledger, pg_ledger
    from server.knowledge.app import mirrors

    order, checkpoints, _ = _clickhouse_replay(monkeypatch, fail=False)
    order.clear()
    checkpoints.clear()
    marks: list[str] = []

    async def found(*a: Any, **kw: Any) -> dict[str, str]:
        return {"acl-" + "a" * 24: "team"}

    async def record(row: Any) -> None:
        assert row["mirror_marked"]
        marks.append("pg")

    async def promote(*a: Any, **kw: Any) -> None:
        assert len(checkpoints) == 1
        assert checkpoints[0]["failure_reason"] == REPLAY_PENDING_REASON
        marks.append("ch")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(ledger, "promote_mirror_mark", promote)
    monkeypatch.setattr(mirrors, "mirrors_of", found)
    entry = _completed(scope_type="namespace", scope_value="team")
    asyncio.run(replay.replay(entry, "clickhouse", _now()))
    assert marks == ["pg", "ch"]
    assert checkpoints[-1]["row"]["mirror_marked"]
    assert order[-1] == "checkpoint:completed"


_SESSION = json.dumps({"namespace": "n", "session_id": "s1"}, sort_keys=True)


def test_session_saga_replayed_after_clickhouse_restore(monkeypatch: pytest.MonkeyPatch) -> None:
    """A ClickHouse restore replays a session delete: each of its steps over the session but
    the Postgres authority's own, and the completed row names them all."""
    from server.erasure.app import saga_steps
    from server.erasure.app.saga_steps import SESSION_STEPS
    from server.erasure.store import ledger

    pg_steps = ("pg_cell_jobs.delete", "pg_threads.delete", "pg_conversation_states.delete")
    replayed = [s for s in SESSION_STEPS if s[0] not in pg_steps]
    assert replay._replayed("session", "clickhouse") == replayed
    seen: list[tuple[str, tuple[str, ...]]] = []
    checkpoints: list[dict[str, Any]] = []

    def step(name: str) -> Any:
        async def run(*args: str) -> int:
            seen.append((name, args))
            return 0

        return run

    async def checkpoint(**kw: Any) -> None:
        checkpoints.append(kw)

    async def none(*a: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr(saga_steps, "SESSION_STEPS", tuple((n, step(n)) for n, _ in SESSION_STEPS))
    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(ledger, "trusted_row", none)
    monkeypatch.setattr(replay.audit, "emit", none)
    entry = _completed(scope_type="session", scope_value=_SESSION, purge=True)
    assert asyncio.run(replay.replay(entry, "clickhouse", _now())) == "completed"
    names = [n for n, _ in SESSION_STEPS]
    assert seen == [(n, ("o", "n", "s1")) for n, _ in replayed]
    assert checkpoints[-1]["steps_completed"] == sorted(names)


def test_a_postgres_restore_replays_the_session_postgres_steps_alone() -> None:
    """A session's raw turns are ClickHouse's, which a Postgres restore leaves, but for its
    extraction jobs; those, its thread head and its message heads are in Postgres, and the
    restore can bring them back."""
    replayed = [n for n, _ in replay._replayed("session", "postgres")]
    assert replayed == ["pg_cell_jobs.delete", "pg_threads.delete", "pg_conversation_states.delete"]


# -- the shared copies' projection follows their heads -------------------------------------


class _SharedCH:
    """loom.shared of one namespace ("o", "ns") at `projected` versions by key, with a
    partition key when `partitioned`: records each statement, and counts one row for every
    delete it is asked to count."""

    def __init__(self, projected: dict[str, int], *, partitioned: bool = False) -> None:
        self.projected, self.partitioned = projected, partitioned
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, dict(params or {})))
        if "SELECT DISTINCT org, namespace FROM loom.shared" in sql:
            return [{"org": "o", "namespace": "ns"}] if self.projected else []
        if "FROM loom.shared FINAL" in sql:
            keys = sorted(k for k in self.projected if k > params["after"])[: params["n"]]
            return [{"memory_key": k, "version": self.projected[k]} for k in keys]
        if "system.parts" in sql:
            return [] if params["after"] else [{"partition_id": "p1"}, {"partition_id": "p2"}]
        if "system.columns" in sql:
            return [
                {"name": name, "type": "String", "default_kind": kind}
                | {"default_expression": "", "compression_codec": ""}
                for name, kind in (("org", ""), ("memory_key", ""), ("digest", "MATERIALIZED"))
            ]
        return []

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any] | None:
        self.sent.append((sql, dict(params or {})))
        if "partition_key" in sql:
            return {"partition_key": "(org, namespace)" if self.partitioned else ""}
        if "SHOW CREATE TABLE" in sql:
            return {
                "statement": "CREATE TABLE loom.shared\n(\n    `org` String\n)\n"
                "ENGINE = ReplacingMergeTree(version)\nPARTITION BY (org, namespace)\n"
                "ORDER BY (org, namespace, memory_key)"
            }
        if "dependencies_table" in sql:
            return {"dependencies_table": ["shared_versions_mv"]}
        return {"n": 1}

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.sent.append((sql, dict(params or {})))

    def deletes(self) -> list[tuple[str, dict[str, Any]]]:
        return [(sql.split()[2], p) for sql, p in self.sent if sql.startswith("DELETE FROM")]


@pytest.fixture
def shared_heads(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The heads of ("o", "ns") a case sets (`heads`, the version-only ones also in
    `version_only`), and the keys whose jobs the step enqueued (`enqueued`), each enqueue in
    a transaction of its own."""
    from server.core import pg
    from server.memory.store import pg_shared

    state: dict[str, Any] = {"heads": {}, "version_only": set(), "enqueued": [], "order": []}

    async def head_namespaces() -> set[tuple[str, str]]:
        state["order"].append("heads read")
        return {("o", "ns")} if state["heads"] else set()

    async def head_page(org: str, ns: str, after: str, limit: int) -> list[pg_shared.Head]:
        keys = sorted(k for k in state["heads"] if k > after)[:limit]
        return [pg_shared.Head(k, state["heads"][k], k in state["version_only"]) for k in keys]

    async def enqueue_head_jobs(conn: Any, org: str, keys: list[tuple[str, str]]) -> int:
        assert conn == "conn"
        state["enqueued"].append(list(keys))
        return len(keys)

    @contextlib.asynccontextmanager
    async def transaction(*a: Any, **k: Any) -> AsyncIterator[str]:
        yield "conn"

    monkeypatch.setattr(pg_shared, "head_namespaces", head_namespaces)
    monkeypatch.setattr(pg_shared, "head_page", head_page)
    monkeypatch.setattr(pg_shared, "enqueue_head_jobs", enqueue_head_jobs)
    monkeypatch.setattr(pg, "transaction", transaction)
    return state


def _follow(ch: _SharedCH, restored: str = "clickhouse", **kw: Any) -> tuple[int, int]:
    from server.memory.app import restore_reconcile

    return asyncio.run(restore_reconcile.shared_follow_heads(ch, restored, **kw))  # type: ignore[arg-type]


def test_a_head_clickhouse_lacks_is_republished_and_a_headless_copy_deleted(
    shared_heads: dict[str, Any],
) -> None:
    """After a ClickHouse restore: `a` lost its commit, `b` is current, `c` is a copy an
    erasure removed after the point, which the backup brought back."""
    shared_heads["heads"] = {"a": 5, "b": 3}
    ch = _SharedCH({"a": 4, "b": 3, "c": 2})
    assert _follow(ch) == (1, 2)
    assert shared_heads["enqueued"] == [[("ns", "a")]]
    deletes = ch.deletes()
    assert [table for table, _ in deletes] == ["loom.shared", "loom.memory_embeddings"]
    for _, params in deletes:
        assert (params["above_keys"], params["above_versions"]) == (["a"], [5])
        assert params["gone"] == ["c"]


def test_after_a_postgres_restore_rows_above_the_head_are_deleted_and_it_republished(
    shared_heads: dict[str, Any],
) -> None:
    shared_heads["heads"] = {"a": 5}
    ch = _SharedCH({"a": 9})
    _follow(ch, "postgres")
    assert shared_heads["enqueued"] == [[("ns", "a")]]
    (_, params), _ = ch.deletes()
    assert (params["above_keys"], params["above_versions"], params["gone"]) == (["a"], [5], [])
    # A Postgres restore leaves loom.shared's layout alone.
    assert not any("system.tables" in sql for sql, _ in ch.sent)


def test_a_page_of_many_differing_keys_sends_one_delete_a_table(
    shared_heads: dict[str, Any],
) -> None:
    keys = [f"k{i:04}" for i in range(1000)]
    shared_heads["heads"] = dict.fromkeys(keys, 7)
    ch = _SharedCH(dict.fromkeys(keys, 6))
    assert _follow(ch, page=1000) == (1000, 2)
    deletes = ch.deletes()
    assert [table for table, _ in deletes] == ["loom.shared", "loom.memory_embeddings"]
    assert all(len(p["above_keys"]) == 1000 and p["gone"] == [] for _, p in deletes)
    assert [len(keys) for keys in shared_heads["enqueued"]] == [1000]


def test_a_page_of_long_keys_deletes_in_statements_each_within_one_bound_field(
    shared_heads: dict[str, Any],
) -> None:
    """ClickHouse refuses a bound field past `http_max_field_value_size`: a page whose keys
    do not fit one is cut, each key in one statement a table, with its version."""
    from clickhouse_connect.driver.binding import format_bind_value

    from server.core.ch_params import FIELD_BYTES

    keys = [f"k{i:04}-" + "x" * 200 for i in range(1000)]
    shared_heads["heads"] = dict.fromkeys(keys[:500], 7)
    ch = _SharedCH(dict.fromkeys(keys, 6))
    enqueued, deleted = _follow(ch, page=1000)
    assert enqueued == 500 and deleted == len(ch.deletes())
    shared = [p for table, p in ch.deletes() if table == "loom.shared"]
    assert len(shared) > 1
    assert sorted(k for p in shared for k in p["above_keys"]) == keys[:500]
    assert sorted(k for p in shared for k in p["gone"]) == keys[500:]
    for p in shared:
        assert p["above_versions"] == [7] * len(p["above_keys"])
        for values in (p["gone"], p["above_keys"], p["above_versions"]):
            assert len(format_bind_value(values).encode()) <= FIELD_BYTES


def test_a_version_only_head_with_no_projection_row_matches_it(
    shared_heads: dict[str, Any],
) -> None:
    """A no-publish demote leaves no loom.shared row: its head is not published again on
    every run. A projection row below it still is, so the job deletes it."""
    shared_heads["heads"] = {"demoted": 9, "below": 9}
    shared_heads["version_only"] = {"demoted", "below"}
    ch = _SharedCH({"below": 8})
    enqueued, _ = _follow(ch)
    assert enqueued == 1 and shared_heads["enqueued"] == [[("ns", "below")]]
    assert all(p["above_keys"] == ["below"] and p["gone"] == [] for _, p in ch.deletes())


def test_a_page_with_nothing_to_delete_sends_no_delete(shared_heads: dict[str, Any]) -> None:
    shared_heads["heads"] = {"a": 5, "b": 3}
    ch = _SharedCH({"a": 5, "b": 3})
    assert _follow(ch) == (0, 0)
    assert ch.deletes() == [] and not any("count()" in sql for sql, _ in ch.sent)
    assert shared_heads["enqueued"] == []


def test_pages_end_where_the_first_full_read_ends(shared_heads: dict[str, Any]) -> None:
    """A key past the shorter read's last may be on the other read's next page: no page
    judges it before both reads reached it."""
    shared_heads["heads"] = {"a": 1, "b": 1, "d": 1}
    ch = _SharedCH({"a": 1, "c": 1, "d": 1})
    _follow(ch, page=2)
    # `c` has no head, `b` no projection; `d` is current on both sides.
    assert shared_heads["enqueued"] == [[("ns", "b")]]
    pages = [(p["above_keys"], p["gone"]) for t, p in ch.deletes() if t == "loom.shared"]
    assert pages == [(["b"], []), ([], ["c"])]


def test_a_partitioned_loom_shared_is_rebuilt_before_any_key_is_read(
    shared_heads: dict[str, Any],
) -> None:
    shared_heads["heads"] = {"a": 5}
    ch = _SharedCH({"a": 5}, partitioned=True)
    _follow(ch)
    statements = [sql for sql, _ in ch.sent]
    create = next(sql for sql in statements if sql.startswith("CREATE TABLE loom.shared_rebuild"))
    assert "PARTITION BY" not in create
    copies = [(sql, p) for sql, p in ch.sent if sql.startswith("INSERT INTO loom.shared_rebuild")]
    assert [p for _, p in copies] == [{"ids": ["p1", "p2"]}]
    # Every column an insert may name, by name: a materialized one is computed again.
    assert all(
        sql.startswith("INSERT INTO loom.shared_rebuild (`org`, `memory_key`) SELECT")
        for sql, _ in copies
    )
    exchange = statements.index("EXCHANGE TABLES loom.shared AND loom.shared_rebuild")
    first_read = next(i for i, sql in enumerate(statements) if "FROM loom.shared FINAL" in sql)
    assert exchange < first_read
    assert statements[exchange + 2] == "DROP TABLE IF EXISTS loom.shared_rebuild SYNC"


def test_the_step_runs_only_once_the_boot_copy_has_passed(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import mode_steps, pg
    from server.memory.app import restore_reconcile

    open_steps: list[list[str]] = [["shared_copy"]]

    async def opened(steps: list[str]) -> list[str]:
        assert steps == ["shared_copy"]
        return open_steps[0]

    monkeypatch.setattr(mode_steps, "open_steps", opened)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert not asyncio.run(restore_reconcile.shared_heads_follow())
    open_steps[0] = []
    assert asyncio.run(restore_reconcile.shared_heads_follow())
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert not asyncio.run(restore_reconcile.shared_heads_follow())


@pytest.mark.parametrize("follows", [False, True])
def test_a_reconcile_runs_the_shared_step_after_the_redactions_once_it_follows(
    monkeypatch: pytest.MonkeyPatch, follows: bool
) -> None:
    """A head queued after a failed erasure or redaction would publish what that replay
    left, so a run with either failed leaves the step to the run again."""
    from server.memory.app import restore_reconcile

    _timed_steps(monkeypatch, ManualClock(t=100.0))

    async def shared_heads_follow() -> bool:
        return follows

    async def shared_follow_heads(ch: Any, restored: str) -> tuple[int, int]:
        return 2, 3

    monkeypatch.setattr(restore_reconcile, "shared_heads_follow", shared_heads_follow)
    monkeypatch.setattr(restore_reconcile, "shared_follow_heads", shared_follow_heads)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=True, live=False, ch=_CH(), steps=steps)
    )
    assert rc == 0
    names = [step.step for step in steps]
    assert ("shared_heads" in names) is follows
    if follows:
        shared = names.index("shared_heads")
        assert steps[shared].rows == 5 and names.index("redactions") < shared
    for module, replayed in ((replay, "replay"), (restore_reconcile, "replay_redaction")):
        with monkeypatch.context() as m:
            m.setattr(module, replayed, AsyncMock(return_value="failed"))
            steps.clear()
            rc = asyncio.run(
                cli_restore.reconcile(
                    "clickhouse", _now(), apply=True, live=False, ch=_CH(), steps=steps
                )
            )
        assert rc == 1
        assert [step.step for step in steps][-1] == "redactions"


def test_allow_live_leaves_the_shared_step_out_and_fails_naming_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A serving deployment changes the heads and loom.shared under the comparison: the
    replays before the step still run, and the run exits 1 for one without the flag."""
    from server.memory.app import restore_reconcile

    _timed_steps(monkeypatch, ManualClock(t=100.0))
    follow = AsyncMock(return_value=(2, 3))
    monkeypatch.setattr(restore_reconcile, "shared_heads_follow", AsyncMock(return_value=True))
    monkeypatch.setattr(restore_reconcile, "shared_follow_heads", follow)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    assert rc == 1
    names = [step.step for step in steps]
    assert names[-1] == "redactions" and "erasures" in names
    follow.assert_not_awaited()
    assert cli_restore.SHARED_NOT_FOLLOWED_LIVE in capsys.readouterr().err


@pytest.mark.parametrize("postgres", [True, False])
def test_allow_live_leaves_the_offload_step_out_and_fails_naming_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], postgres: bool
) -> None:
    """An offload written between the bucket listing and the read of the heads would lose
    its head, so a live reconcile leaves the step out and exits 1. ClickHouse-only has no
    offload step."""
    from server.core import pg

    _timed_steps(monkeypatch, ManualClock(t=100.0))
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(offload_restore, "reconcile", AsyncMock(side_effect=AssertionError))
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    err = capsys.readouterr().err
    names = [step.step for step in steps]
    assert "context_offloads" not in names and "redactions" in names
    assert (cli_restore.OFFLOADS_NOT_RECONCILED_LIVE in err) is postgres
    assert rc == (1 if postgres else 0)


def _transfers_found(monkeypatch: pytest.MonkeyPatch, found: Any) -> AsyncMock:
    """Under the Postgres authority, the transfers pass finding `found` (an exception: its
    read fails); the stand-in for the ending of one slice of them."""
    from server.core import pg
    from server.erasure.store import steps_ledgers
    from server.identity.app import transfers_restore

    failing = isinstance(found, Exception)
    find = AsyncMock(side_effect=found) if failing else AsyncMock(return_value=found)
    ended = AsyncMock()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(transfers_restore, "unindexed", find)
    monkeypatch.setattr(steps_ledgers, "end_instance_transfers", ended)
    return ended


@pytest.mark.parametrize("apply", [False, True])
def test_a_postgres_reconcile_ends_the_transfers_the_org_index_does_not_name_for_an_org(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], apply: bool
) -> None:
    """The step is timed as `transfers` with how many it found. A dry run prints the count
    and ends none; one with a map that does not parse is listed by its id alone."""
    from server.identity.app.transfers_restore import Unindexed

    ended = _transfers_found(monkeypatch, Unindexed(ids=["t-1", "t-2"], unparsed=["t-2"]))
    ch = _CH()
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(cli_restore._transfers(ch, "postgres", apply=apply, live=False, steps=steps))
    assert rc == 0
    assert [(step.step, step.rows) for step in steps] == [("transfers", 2)]
    verb = "ended" if apply else "to end"
    assert capsys.readouterr().out.splitlines() == [
        f"  instance transfers the org index does not name for each of their orgs, {verb}: 2",
        "    among them, with a map that does not parse: t-2",
    ]
    assert ended.await_args_list == ([((["t-1", "t-2"],), {"ch": ch})] if apply else [])


@pytest.mark.parametrize("apply", [False, True])
def test_a_reconcile_runs_the_transfers_step_last(
    monkeypatch: pytest.MonkeyPatch, apply: bool
) -> None:
    from server.identity.app.transfers_restore import Unindexed

    _timed_steps(monkeypatch, ManualClock(t=100.0))
    _transfers_found(monkeypatch, Unindexed())
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore._reconcile("postgres", _now(), apply=apply, live=False, ch=_CH(), steps=steps)
    )
    assert rc == 0
    assert [step.step for step in steps][-1] == "transfers"


def test_a_clickhouse_restore_ends_no_transfer(monkeypatch: pytest.MonkeyPatch) -> None:
    """The org index is ClickHouse's own: a restore of it takes the index back with it."""
    ended = _transfers_found(monkeypatch, AssertionError("the jobs were read"))
    steps: list[cli_restore.StepTime] = []
    for apply in (False, True):
        coro = cli_restore._transfers(_CH(), "clickhouse", apply=apply, live=False, steps=steps)
        assert asyncio.run(coro) == 0
    assert steps == [] and ended.await_args_list == []


@pytest.mark.parametrize("postgres", [True, False])
def test_allow_live_leaves_the_transfers_step_out_and_fails_naming_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], postgres: bool
) -> None:
    """A transfer queued under the comparison has its job before its index rows, so an
    applied live reconcile leaves the step out and exits 1, and the step alone answers 1
    whatever the other steps answer. Under the ClickHouse authority a transfer is no job
    and there is no step."""
    from server.core import pg

    _timed_steps(monkeypatch, ManualClock(t=100.0))
    ended = _transfers_found(monkeypatch, AssertionError("the jobs were read"))
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    err = capsys.readouterr().err
    names = [step.step for step in steps]
    assert "transfers" not in names and "redactions" in names
    assert (cli_restore.TRANSFERS_NOT_ENDED_LIVE in err) is postgres
    assert "run again with every server and worker stopped" in cli_restore.TRANSFERS_NOT_ENDED_LIVE
    assert rc == (1 if postgres else 0) and ended.await_args_list == []
    alone = cli_restore._transfers(_CH(), "postgres", apply=True, live=True, steps=[])
    assert asyncio.run(alone) == (1 if postgres else 0)
    assert capsys.readouterr().err.splitlines() == (
        [cli_restore.TRANSFERS_NOT_ENDED_LIVE] if postgres else []
    )


@pytest.mark.parametrize("apply, state", [(False, "counted"), (True, "ended")])
def test_a_transfers_step_whose_read_fails_fails_the_run_with_the_errors_type_alone(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], apply: bool, state: str
) -> None:
    """Two lines: the error's type, then what to do. The error's text, which could quote a
    stored value, is not printed."""
    ended = _transfers_found(monkeypatch, RuntimeError("the read failed"))
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore._transfers(_CH(), "postgres", apply=apply, live=False, steps=steps)
    )
    assert rc == 1 and ended.await_args_list == []
    printed = capsys.readouterr()
    assert printed.out == "" and printed.err.splitlines() == [
        "  failed: RuntimeError",
        f"loom reconcile: instance transfers not {state}; run again",
    ]


def test_a_transfers_step_whose_ending_fails_fails_the_run_with_the_errors_type_alone(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The ending of a later slice raises: the step answers 1 and says to run again. The
    error's text, which could quote a stored value, is not printed, and no count is."""
    from server.identity.app.transfers_restore import Unindexed

    ids = [f"{i:05d}-" + "x" * 40 for i in range(3000)]  # more than one slice
    ended = _transfers_found(monkeypatch, Unindexed(ids=ids))
    ended.side_effect = [None, RuntimeError("the map names u1@example.com")]
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(cli_restore._transfers(_CH(), "postgres", apply=True, live=False, steps=steps))
    assert rc == 1 and ended.await_count == 2
    sent = [i for call in ended.await_args_list for i in call.args[0]]
    assert sent == ids[: len(sent)]
    printed = capsys.readouterr()
    assert printed.out == "" and printed.err.splitlines() == [
        "  failed: RuntimeError",
        "loom reconcile: instance transfers not ended; run again",
    ]
    assert [(step.step, step.rows) for step in steps] == [("transfers", None)]


def test_the_republication_names_no_shared_table() -> None:
    """No shared commit is a memory revision, so the bulk republication and the delivery
    claim never name one."""
    import inspect

    from server.memory.store import pg_memory

    assert "shared" not in inspect.getsource(restore_backlog)
    assert "shared" not in inspect.getsource(pg_memory.claim_due)


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_restore_delete_takes_rows_above_a_head_and_every_row_of_a_headless_key() -> None:
    from server.memory.store import pg_shared

    rows = [("a", 4), ("a", 5), ("a", 6), ("c", 2), ("c", 3), ("d", 1), ("e", 9)]
    # One part holding every version, as before a merge: by default an insert keeps a key's
    # newest, and a merge of two parts would.
    values = [*(f"('o', 'ns', '{k}', {v})" for k, v in rows), "('o', 'other', 'a', 9)"]
    setup = [
        clickhouse_local.ddl("shared"),
        "INSERT INTO loom.shared (org, namespace, memory_key, version) "
        f"SETTINGS optimize_on_insert = 0 VALUES {', '.join(values)}",
    ]
    params = {"org": "o", "ns": "ns", "gone": ["c"], "above_keys": ["a"], "above_versions": [5]}
    found = clickhouse_local.run(
        setup,
        f"SELECT memory_key, version FROM loom.shared WHERE {pg_shared._OFF_HEADS} "
        "ORDER BY memory_key, version",
        params,
    )
    # A headless key's rows above the version read go too: the embedding worker writes a
    # repaired vector one version above the stub it repairs.
    assert [(r["memory_key"], int(r["version"])) for r in found] == [("a", 6), ("c", 2), ("c", 3)]
    # With one arm empty, as a page with nothing above its heads binds it.
    params = {"org": "o", "ns": "ns", "gone": ["c"], "above_keys": [], "above_versions": []}
    found = clickhouse_local.run(
        setup,
        f"SELECT memory_key, version FROM loom.shared WHERE {pg_shared._OFF_HEADS} "
        "ORDER BY memory_key, version",
        params,
    )
    assert [(r["memory_key"], int(r["version"])) for r in found] == [("c", 2), ("c", 3)]


def test_a_reconcile_whose_cleanup_meets_an_open_upgrade_step_names_the_command(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refusal whose text is its remedy prints that text; any other error only its
    type, which holds no credential."""
    from server.core.mode_steps import StepOpen

    async def step_open(*_a: Any, **_k: Any) -> None:
        raise StepOpen("table_copied:oauth_signin_state")

    monkeypatch.setattr(cli_restore, "_restore_private_sources", step_open)
    assert asyncio.run(cli_restore._private_sources(None, apply=True, restored="postgres")) == 1
    err = capsys.readouterr().err
    assert "cleanup failed: the upgrade's one-time step table_copied:" in err
    assert "run `loom migrate`" in err and "publication remains held" in err
    assert "start a server" not in err  # a restore keeps every server stopped

    from server.core.pg import AuthorityMismatch

    async def mismatched(*_a: Any, **_k: Any) -> None:
        raise AuthorityMismatch("set LOOM_STORAGE_AUTHORITY to match")

    monkeypatch.setattr(cli_restore, "_restore_private_sources", mismatched)
    assert asyncio.run(cli_restore._private_sources(None, apply=True, restored="postgres")) == 1
    assert "cleanup failed: set LOOM_STORAGE_AUTHORITY to match" in capsys.readouterr().err

    async def broken(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("postgres://loom:secret@db/loom refused")

    monkeypatch.setattr(cli_restore, "_restore_private_sources", broken)
    assert asyncio.run(cli_restore._private_sources(None, apply=False, restored="postgres")) == 1
    err = capsys.readouterr().err
    assert "check failed: RuntimeError" in err and "secret" not in err
