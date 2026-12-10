"""Postgres's erasure ledger as the readers' fences read it under the Postgres authority
(`pg_ledger.unfinished_since`, `unfinished_reaching`, `open_namespace_erasures`): the rows
each returns, the index `erasure_ledger_unfinished` each statement reads among an org's
many completed rows, a running saga's row reopened after each abandonment and completed
whatever the recovery pass copies, and the sweep keeping an unfinished row as long as
ClickHouse's ledger does. Each test runs in a database of its own (`own_database`); needs
only LOOM_PG_DSN."""

from __future__ import annotations

import contextlib
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg
from server.erasure.store import pg_ledger
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

ORG, NS = "o", "team"
_INSERT = (
    "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
    "completed_at, abandoned_at) VALUES ($1, $2, $3, $4, $5, $6, $7)"
)
_LIST = json.dumps({"namespaces": [NS], "external": True})
_SESSION = json.dumps({"namespace": NS, "session_id": "s"})


@contextlib.asynccontextmanager
async def _ledger(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The server's Postgres pool on a migrated database of this test's own, and an admin
    connection to it."""
    import asyncpg

    async with own_database() as dsn:
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        admin = await asyncpg.connect(dsn)
        try:
            yield admin
        finally:
            await admin.close()
            await pg.close_pool()


async def test_the_fences_read_the_open_rows_and_those_completed_since(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    since = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
    since_s = int(since.timestamp()) + 60  # less the clock margin: `since`
    before, after = since - timedelta(days=1), since + timedelta(minutes=10)
    rows = {
        "open": (ORG, "namespace", NS, None, None),
        "other": (ORG, "namespace", "other", None, None),
        "done_before": (ORG, "namespace", NS, before, None),
        "done_after": (ORG, "namespace", NS, after, None),
        "abandoned": (ORG, "namespace", NS, None, before),
        "u1": (ORG, "user_id", "u1", None, None),
        "u2": (ORG, "user_id", "u2", None, None),
        "list": (ORG, "namespace_list", _LIST, None, None),
        "session": (ORG, "session", _SESSION, None, None),
        "other_org": ("p", "namespace", NS, None, None),
    }
    ids = {name: uuid.uuid4() for name in rows}
    async with _ledger(monkeypatch) as admin:
        for name, (org, scope_type, value, completed, abandoned) in rows.items():
            await admin.execute(
                _INSERT, org, ids[name], scope_type, value, before, completed, abandoned
            )
        named = {str(v): k for k, v in ids.items()}

        found = await pg_ledger.unfinished_since(ORG, since_s, 60)
        assert {named[r["erasure_id"]]: r["state"] for r in found} == {
            "open": "in_progress",
            "other": "in_progress",
            "done_after": "completed",
            "abandoned": "failed",
            "u1": "in_progress",
            "u2": "in_progress",
            "list": "in_progress",
        }
        assert all(
            (r["scope_type"], r["scope_value"]) == rows[named[r["erasure_id"]]][1:3] for r in found
        )
        assert len(await pg_ledger.unfinished_since(ORG, since_s, 60, limit=1)) == 1

        async def reaching(user_id: str | None, *, skip_abandoned: bool) -> list[tuple[str, str]]:
            found = await pg_ledger.unfinished_reaching(
                ORG, NS, user_id, since_s, 60, skip_abandoned=skip_abandoned
            )
            return sorted((r["scope_type"], r["scope_value"]) for r in found)

        own, listed = ("namespace", NS), ("namespace_list", _LIST)
        u1, u2 = ("user_id", "u1"), ("user_id", "u2")
        # The open row, the one completed since and the abandoned one.
        assert await reaching(None, skip_abandoned=False) == sorted([own] * 3 + [listed, u1, u2])
        assert await reaching("u1", skip_abandoned=True) == sorted([own] * 2 + [listed, u1])
        assert await reaching("", skip_abandoned=True) == sorted([own] * 2 + [listed])

        open_scopes = await pg_ledger.open_namespace_erasures(ORG)
        assert sorted((r["scope_type"], r["scope_value"]) for r in open_scopes) == sorted(
            [own, ("namespace", "other"), listed]
        )


def _index_names(plan: dict[str, Any]) -> set[str]:
    names = {plan["Index Name"]} if "Index Name" in plan else set()
    for child in plan.get("Plans", []):
        names |= _index_names(child)
    return names


async def test_each_fence_reads_the_unfinished_index_among_many_completed_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    since = datetime.now(UTC) - timedelta(hours=1)
    since_s = int(since.timestamp())
    async with _ledger(monkeypatch) as admin:
        assert await admin.fetchval(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = 'loom' "
            "AND indexname = 'erasure_ledger_unfinished'"
        ) == (
            "CREATE INDEX erasure_ledger_unfinished ON loom.erasure_ledger "
            "USING btree (org, completed_at)"
        )
        # Two months of an org's completed erasures, a few open ones, and another org's.
        for org in (ORG, "p"):
            await admin.execute(
                "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, "
                "requested_at, completed_at) SELECT $1, gen_random_uuid(), 'user_id', 'u' || g, "
                "now() - interval '60 days', now() - interval '1 day' - g * interval '1 minute' "
                "FROM generate_series(1, 5000) g",
                org,
            )
        for scope_type, value in (("namespace", NS), ("user_id", "u1"), ("namespace_list", _LIST)):
            await admin.execute(_INSERT, ORG, uuid.uuid4(), scope_type, value, since, None, None)
        await admin.execute("ANALYZE loom.erasure_ledger")

        plans: list[set[str]] = []
        real = pg.fetch

        async def fetch(sql: str, *args: Any) -> list[Any]:
            raw = await admin.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args)
            plans.append(_index_names(json.loads(raw)[0]["Plan"]))
            return await real(sql, *args)

        monkeypatch.setattr(pg, "fetch", fetch)
        assert len(await pg_ledger.unfinished_since(ORG, since_s, 0)) == 3
        assert len(await pg_ledger.unfinished_since(ORG, since_s, 0, limit=1)) == 1
        assert len(await pg_ledger.unfinished_reaching(ORG, NS, None, since_s, 0)) == 3
        assert len(await pg_ledger.open_namespace_erasures(ORG)) == 2
        assert plans == [{"erasure_ledger_unfinished"}] * 4


class _ClickHouse:
    """ClickHouse's ledger as `backfill` reads it, in this ledger's shape: `rows`, which a
    test changes between passes."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "id IN" in sql:  # the open-row check: the terminal rows among `ids`
            wanted = {str(i) for i in params["ids"]}
            return [
                r
                for r in self.rows
                if str(r["id"]) in wanted and (r["completed_at"] or r["abandoned_at"])
            ]
        return self.rows[: params["limit"]]


def _request(requested: datetime) -> dict[str, Any]:
    return {
        "org": ORG,
        "id": uuid.uuid4(),
        "scope_type": "namespace",
        "scope_value": NS,
        "purge": True,
        "requester": "ops",
        "urgency": "normal",
        "requested_at": requested,
        "mirror_marked": False,
    }


def _ch_row(
    row: dict[str, Any], *, completed: datetime | None = None, abandoned: datetime | None = None
) -> dict[str, Any]:
    return {**row, "completed_at": completed, "abandoned_at": abandoned}


async def _stored(admin: Any, erasure_id: uuid.UUID) -> dict[str, Any]:
    """The ledger row, less `end_recorded_at`, which its trigger sets on Postgres's clock
    when the row ends and clears when it is reopened: checked here against the row's end."""
    got = dict(
        await admin.fetchrow(
            "SELECT * FROM loom.erasure_ledger WHERE org = $1 AND id = $2", ORG, erasure_id
        )
    )
    ended = got["completed_at"] is not None or got["abandoned_at"] is not None
    assert (got.pop("end_recorded_at") is not None) == ended
    return got


async def test_a_running_saga_reopens_each_abandonment_and_its_completion_lands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requested = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
    row = _request(requested)
    erasure_id = str(row["id"])
    stored = {
        **row,
        "pg_steps": [],
        "shared_erased": "{}",
        "completed_at": None,
        "abandoned_at": None,
    }
    abandoned_at = requested + timedelta(minutes=5)
    completed_at = requested + timedelta(minutes=9)
    ch = _ClickHouse()
    monkeypatch.setattr(pg_ledger, "_cursor", None)

    async def fenced() -> bool:
        since_s = int(requested.timestamp())
        reaching = await pg_ledger.unfinished_reaching(ORG, NS, "", since_s, 0, skip_abandoned=True)
        assert reaching == await pg_ledger.open_namespace_erasures(ORG)
        return reaching == [{"scope_type": "namespace", "scope_value": NS}]

    async with _ledger(monkeypatch) as admin:
        await pg_ledger.record(row)
        await pg_ledger.abandon(ORG, erasure_id, abandoned_at)
        ch.rows = [_ch_row(row, abandoned=abandoned_at)]
        await pg_ledger.backfill(100, ch=ch)  # type: ignore[arg-type]
        assert await _stored(admin, row["id"]) == {
            **stored,
            "abandoned_at": abandoned_at,
        }
        assert not await fenced()

        # `loom erasure-re-verify --resume` runs it again: ClickHouse's `in_progress`
        # checkpoint, then the reopen (`saga._checkpoint_running`); a recovery pass then
        # finds nothing to copy back.
        ch.rows = [_ch_row(row)]
        await pg_ledger.reopen(ORG, erasure_id)
        await pg_ledger.backfill(100, ch=ch)  # type: ignore[arg-type]
        assert await _stored(admin, row["id"]) == stored
        assert await fenced()

        # A step outlasts the recovery pass's stale threshold, which abandons the saga
        # while it runs (or copies back an abandonment it read before the checkpoint): the
        # fences miss the run until the step's own checkpoint reopens the row.
        await pg_ledger.abandon(ORG, erasure_id, abandoned_at)
        assert not await fenced()
        await pg_ledger.reopen(ORG, erasure_id)
        assert await fenced()

        # One lands between the last step's checkpoint and the completion, which replaces it.
        await pg_ledger._upsert([_ch_row(row, abandoned=abandoned_at)])
        await pg_ledger.complete(ORG, erasure_id, completed_at)
        await pg_ledger.reopen(ORG, erasure_id)  # a completed row stays completed
        await pg_ledger.record(row)
        done = {**stored, "completed_at": completed_at}
        assert await _stored(admin, row["id"]) == done
        assert [r["id"] for r in await pg_ledger.completed_since(requested)] == [row["id"]]

        # A completion the saga could not record over an abandonment: the next pass copies
        # ClickHouse's.
        other = _request(requested + timedelta(seconds=1))
        await pg_ledger.record(other)
        await pg_ledger.abandon(ORG, str(other["id"]), abandoned_at)
        ch.rows = [_ch_row(row, completed=completed_at), _ch_row(other, completed=completed_at)]
        await pg_ledger.backfill(100, ch=ch)  # type: ignore[arg-type]
        assert await _stored(admin, other["id"]) == {
            **stored,
            **other,
            "completed_at": completed_at,
        }
        assert await _stored(admin, row["id"]) == done


async def test_the_sweep_keeps_an_unfinished_row_while_clickhouse_keeps_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "erasure_ledger_days", 14)
    now = datetime.now(UTC)
    young, old = now - timedelta(days=10), now - timedelta(days=20)
    # Past the 89 days a ledger read acts on, inside the 90 the TTL keeps; then past both.
    last, past = now - timedelta(days=89, hours=12), now - timedelta(days=91)
    rows = {
        "done_young": (young, young, None),
        "done_old": (old, old, None),
        "open_old": (old, None, None),
        "abandoned_old": (old, None, old),
        "open_last": (last, None, None),
        "open_past": (past, None, None),
        "abandoned_past": (past, None, past),
    }
    ids = {name: uuid.uuid4() for name in rows}
    async with _ledger(monkeypatch) as admin:
        for name, (requested, completed, abandoned) in rows.items():
            await admin.execute(
                _INSERT, ORG, ids[name], "namespace", NS, requested, completed, abandoned
            )
        while await pg_ledger.sweep(2):
            pass
        named = {v: k for k, v in ids.items()}
        left = await admin.fetch("SELECT id FROM loom.erasure_ledger")
        assert {named[r["id"]] for r in left} == {
            "done_young",
            "open_old",
            "abandoned_old",
            "open_last",
        }
        # The fences hold on that last day, as ClickHouse's do; a source add, as ClickHouse's
        # `open_namespace_erasures`, no longer waits for a saga the recovery worker will not
        # resume.
        since_s = int(now.timestamp())
        found = await pg_ledger.unfinished_since(ORG, since_s, 0)
        assert ids["open_last"] in {uuid.UUID(r["erasure_id"]) for r in found}
        assert len(await pg_ledger.open_namespace_erasures(ORG)) == 1
