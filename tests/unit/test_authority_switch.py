"""`loom authority switch` on a switch cut off after Postgres took the authority."""

from __future__ import annotations

from typing import Any

import pytest

from server.cli import authority_mover, authority_switch
from server.core import pg_profile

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
