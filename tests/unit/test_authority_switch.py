"""`loom authority switch` on a switch cut off after Postgres took the authority."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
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
    assert not any(
        "memory_revisions" in s or "INTO loom.memory_journal_floor" in s for s in conn.sent
    )
    assert conn.sent[-1].startswith("UPDATE loom.authority SET authority = 'postgres'")
