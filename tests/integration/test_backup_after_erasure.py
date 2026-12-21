"""A backup taken after an erasure's `storage_clear_at` holds none of its rows. The
compaction pass has rewritten every part that held them masked, so a copy of the parts
holds none, and a dump of the census tables restored into a scratch database finds none
either, masked rows included, while another namespace's rows come back whole.
In-process against a live ClickHouse; skips without LOOM_CH_HOST."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.erasure.api.erasure import ErasureRequestInput, ErasureStatusInput
from server.erasure.app.handlers import handle_erasure_status
from server.erasure.app.saga import begin_erasure, run_saga
from server.erasure.store import census
from server.erasure.workers import reclaim
from tests.integration._resources import unique_org

ROOT = Path(__file__).resolve().parents[2]
BACKUP = ROOT / "dev" / "backup_loom.py"
RESTORE = ROOT / "dev" / "restore_loom.py"

pytestmark = [
    pytest.mark.usefixtures("ch_target_required"),
    pytest.mark.recovery,
    pytest.mark.asyncio,
]

_MEMORY_COLS = ["org", "namespace", "agent", "user_id", "session_id", "memory_key"]
_MEMORY_COLS += ["memory_type", "value", "version", "memory_id", "created_at"]
_EXPOSURE_COLS = ["org", "namespace", "actor", "user_id", "operation", "returned_keys", "ts"]
# What the namespace erasure deletes with a lightweight delete, among the tables seeded.
_SEEDED = ("loom.memory", "loom.memory_exposures")


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
def scratch(ch_client: Any) -> Iterator[str]:
    """A database of the test's own to restore into, dropped after it."""
    name = f"loom_restore_{uuid.uuid4().hex[:8]}"
    yield name
    ch_client.command(f"DROP DATABASE IF EXISTS {name} SYNC")


def _seed(ch_client: Any, org: str) -> None:
    """A memory and its read in `ns`, and the same in `ns2`, dated two months back: a
    month the exposures' 180-day TTL keeps."""
    now = naive_utc_now()
    year, month = divmod(now.year * 12 + now.month - 3, 12)
    at = datetime(year, month + 1, 15, tzinfo=UTC)
    rows, exposures = [], []
    for n, ns in enumerate(("ns", "ns2")):
        memory_id = f"00000000-0000-4000-8000-00000000000{n}"
        rows.append([org, ns, "a", "alice", "-", "diet", "fact", "vegetarian", 1, memory_id, at])
        exposures.append([org, ns, "alice", "alice", "memory.search", ["diet"], at])
    ch_client.insert("loom.memory", rows, column_names=_MEMORY_COLS)
    ch_client.insert("loom.memory_exposures", exposures, column_names=_EXPOSURE_COLS)


def _count(ch_client: Any, table: str, org: str, ns: str, *, masked: bool) -> int:
    """`ns`'s rows of `table`: with `masked`, also those a lightweight delete masked and no
    rewrite has removed yet."""
    sql = f"SELECT count() FROM {table} WHERE org = {{org:String}} AND namespace = {{ns:String}}"
    settings = {"apply_deleted_mask": 0} if masked else {}
    rows = ch_client.query(sql, parameters={"org": org, "ns": ns}, settings=settings)
    return int(rows.result_rows[0][0])


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, *args], capture_output=True, text=True, timeout=600, check=False
    )


async def test_a_backup_after_storage_clear_restores_no_erased_row(
    ch_client: Any, ch: Any, scratch: str, tmp_path: Path
) -> None:
    org = unique_org("bkperase")
    _seed(ch_client, org)
    request, ledger_row, erasure_id, now = await begin_erasure(
        ErasureRequestInput(org=org, scope_type="namespace", scope_value="ns", requester="it")
    )
    out = await run_saga(
        input=request,
        row=ledger_row,
        erasure_id=erasure_id,
        requested_at=now,
        previously_completed=set(),
    )
    assert out.status == "completed", out.residue
    # The ledger keeps whole seconds: a pass stamps the sagas completed before it began.
    await asyncio.sleep(1.1)
    for _ in range(3):
        await reclaim.run_pass()
        status = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
        if status.storage_clear_at is not None:
            break
    assert status.storage_clear_at is not None
    # No part holds a row of ns, masked or not: a copy of the parts taken now holds none.
    for table in _SEEDED:
        assert _count(ch_client, table, org, "ns", masked=True) == 0, table

    # The ClickHouse census tables: under the Postgres authority the census names its
    # tables too (`pg:`), which no ClickHouse backup holds.
    tables = [
        t.removeprefix("loom.") for t in census.census_tables("namespace") if t.startswith("loom.")
    ]
    dumped = tmp_path / "backup"
    done = _run(str(BACKUP), "--out-dir", str(dumped), "--org", org, "--tables", ",".join(tables))
    assert done.returncode == 0, done.stderr
    done = _run(str(RESTORE), "--in-dir", str(dumped), "--database", scratch, "--allow-view-split")
    assert done.returncode == 0, done.stderr

    restored = ch_client.query(
        "SELECT table FROM system.columns WHERE database = {db:String} "
        "GROUP BY table HAVING countIf(name IN ('org', 'namespace')) = 2",
        parameters={"db": scratch},
    ).result_rows
    assert {"memory", "memory_exposures"} <= {table for (table,) in restored}
    left = {
        table: n
        for (table,) in restored
        if (n := _count(ch_client, f"{scratch}.{table}", org, "ns", masked=True))
    }
    assert left == {}
    for table in _SEEDED:
        name = f"{scratch}.{table.removeprefix('loom.')}"
        assert _count(ch_client, name, org, "ns2", masked=False) == 1, table
