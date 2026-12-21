"""`loom authority switch` on a switch cut off after Postgres took the authority."""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.cli import authority_mover, authority_switch
from server.core import pg, pg_profile

DEPLOYMENT = "d-1"


@pytest.fixture
def cut_off(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int, str]]:
    """ClickHouse records `migrating` at epoch 3 and Postgres `postgres` at epoch 4: the
    run stopped after step 5. Returns the authority records written to ClickHouse."""

    async def ch_record(_ch: Any, *, warn: bool = True) -> dict[str, Any]:
        return {"authority": "migrating", "epoch": 3, "deployment_id": DEPLOYMENT}

    async def pg_record() -> dict[str, Any]:
        return {"authority": "postgres", "epoch": 4, "deployment_id": DEPLOYMENT}

    written: list[tuple[str, int, str]] = []

    async def ch_write(_ch: Any, authority: str, epoch: int, deployment_id: str) -> None:
        written.append((authority, epoch, deployment_id))

    monkeypatch.setattr(authority_mover, "check_settings", lambda: None)
    monkeypatch.setattr(pg_profile, "ch_record_if_migrated", ch_record)
    monkeypatch.setattr(authority_switch, "_pg_record", pg_record)
    monkeypatch.setattr(authority_switch, "_ch_write", ch_write)
    return written


async def test_a_dry_run_says_the_cut_off_switch_needs_apply(
    cut_off: list[tuple[str, int, str]], capsys: pytest.CaptureFixture[str]
) -> None:
    assert await authority_switch.switch(object(), 4, apply=False) == 0
    out = capsys.readouterr().out
    assert "ClickHouse still records `migrating`" in out
    assert "run again with --apply to finish the switch" in out
    assert cut_off == []


async def test_apply_records_postgres_in_clickhouse_at_postgres_epoch(
    cut_off: list[tuple[str, int, str]], capsys: pytest.CaptureFixture[str]
) -> None:
    assert await authority_switch.switch(object(), 4, apply=True) == 0
    assert cut_off == [("postgres", 4, DEPLOYMENT)]
    assert "the memory authority is Postgres (epoch 4)" in capsys.readouterr().out


class _Conn:
    """A Postgres session in `migrating` for this deployment, with empty step-5 tables,
    that records each statement."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    def transaction(self) -> contextlib.AbstractAsyncContextManager[None]:
        return contextlib.nullcontext()  # type: ignore[return-value]

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        return {"authority": "migrating", "deployment_id": DEPLOYMENT}

    async def fetchval(self, sql: str, *args: Any) -> bool:
        return False

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append(sql)
        return "INSERT 0 2" if sql.startswith("INSERT") else "UPDATE 2"


async def test_the_switch_takes_each_generation_and_the_floor_s_time_from_the_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pre-copy wrote each namespace's journal floor at its last head's seq and no
    revision: step 5 seeds the generations from the floors, dates them at the switch, and
    leaves the floors' rows to the copy."""
    conn = _Conn()

    @contextlib.asynccontextmanager
    async def dedicated(**_: Any) -> AsyncIterator[_Conn]:
        yield conn

    async def none_copied(ch: Any, c: Any) -> int:
        return 0

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(authority_switch, "_copy_idempotency", none_copied)
    monkeypatch.setattr(authority_switch, "_copy_ledger", none_copied)
    counts = await authority_switch._switch_postgres(object(), DEPLOYMENT, 5)
    assert counts == {"idempotency": 0, "erasure_ledger": 0, "scope_generations": 2}
    floor, generations = conn.sent[:2]
    assert floor == "UPDATE loom.memory_journal_floor SET through_at = now()"
    assert generations == (
        "INSERT INTO loom.scope_generations (org, scope, generation) "
        "SELECT org, namespace, through_seq FROM loom.memory_journal_floor"
    )
    assert not any("INTO loom.memory_journal_floor" in s for s in conn.sent)
    assert conn.sent[-1].startswith("UPDATE loom.authority SET authority = 'postgres'")


# A Postgres column of a stored answer the switch leaves to its default: a claim's lease
# and a committed answer's revisions, which a done answer has none of.
_PG_ONLY = {"lease_token", "lease_until", "revisions"}


def _ch_idempotency_columns() -> set[str]:
    from server.core.paths import SCHEMA_SQL

    body = re.search(
        r"CREATE TABLE IF NOT EXISTS loom\.idempotency\n\((.*?)\n\)", SCHEMA_SQL.read_text(), re.S
    )
    assert body is not None
    return set(re.findall(r"^\s*`(\w+)`", body.group(1), re.M))


def _pg_idempotency_columns() -> set[str]:
    from tests.unit._pg_tables import migrated_sql

    sql = migrated_sql()
    body = re.search(r"CREATE TABLE IF NOT EXISTS loom\.idempotency \((.*?)\n\);", sql, re.S)
    assert body is not None
    created = set(re.findall(r"^\s*(\w+) (?!KEY)", body.group(1), re.M)) - {"PRIMARY"}
    added = re.findall(r"ALTER TABLE loom\.idempotency ADD COLUMN IF NOT EXISTS (\w+)", sql)
    return created | set(added)


def test_the_idempotency_copy_reads_every_column_clickhouse_stores() -> None:
    select = authority_switch._IDEMPOTENCY.split(" FROM ")[0].removeprefix("SELECT ")
    read = {c.strip().rsplit(" AS ", 1)[-1] for c in select.split(", ")}
    assert read == _ch_idempotency_columns()


def test_the_idempotency_copy_writes_every_postgres_column_but_a_claim_s() -> None:
    insert = authority_switch._IDEMPOTENCY_INSERT
    named = insert[insert.index("(") + 1 : insert.index(")")]
    written = {c.strip() for c in named.split(",")}
    assert written | _PG_ONLY == _pg_idempotency_columns()
    assert not written & _PG_ONLY


class _Answers:
    """A ClickHouse client holding `rows` of `loom.idempotency`, read in one page."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        rows, self.rows = self.rows, []
        return rows


class _Sent:
    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return "INSERT 0 0"


def _answer(key: str, checks: dict[Any, Any]) -> dict[str, Any]:
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    return {
        "idempotency_key": key,
        "org": "acme",
        "subject": "human:ana",
        "body_hash": f"digest-{key}",
        "operation": "memory.set",
        "status_code": 200,
        "response_body": '{"id": "m-1"}',
        "response_headers": "{}",
        "created_at": now,
        "expires_at": now + timedelta(hours=1),
        "row_namespace": "team",
        "handler_checks": checks,
    }


async def test_the_idempotency_copy_carries_the_roles_a_replay_checks() -> None:
    """A replay is served only while the caller holds each role its handler was admitted
    at (`gates._handler_checks_held`): an answer copied without them would replay to a
    caller who lost one."""
    ch = _Answers(
        [
            _answer("k-checked", {b"ops": b"reader", "notes": "writer"}),
            _answer("k-none", {}),
            _answer("k-nul", {"bad\x00ns": "reader"}),
        ]
    )
    conn = _Sent()
    assert await authority_switch._copy_idempotency(ch, conn) == 2
    [(sql, args)] = conn.sent
    assert sql == authority_switch._IDEMPOTENCY_INSERT
    assert len(args) == 12
    assert args[1] == ["k-checked", "k-none"]
    assert [json.loads(a) if a else a for a in args[11]] == [
        {"ops": "reader", "notes": "writer"},
        None,
    ]
