"""The embedding_dim index on memory_embeddings against a live ClickHouse: once the
migration builds it for the parts a table already has, the embedding worker's scan for
stubs skips every granule whose rows all carry a vector, and a migrate run that times
out on the build leaves one mutation that the next run waits on. The stub read judges
each key by its newest version before it takes a batch, so the stub versions of keys
the worker has filled, which wait for a merge, take no slot, and past the primary
index's key cap it skips the rows older than every due stub.

Each case copies loom.memory_embeddings into a database of its own, without the index,
and runs the migration file there (`LOOM_CH_DATABASE`), so the server's workers never
see its rows. Skips cleanly when LOOM_CH_HOST is unset."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from server.core.paths import MIGRATIONS_DIR

pytestmark = [
    pytest.mark.oldest_clickhouse,
    pytest.mark.skipif(
        not os.environ.get("LOOM_CH_HOST"),
        reason="LOOM_CH_HOST not set — integration tests require a live CH",
    ),
]

ROOT = Path(__file__).resolve().parents[2]
FILE = "173_memory_embeddings_dim_index.sql"
WAITED = "an earlier run started"

# find_embedding_stubs in a process whose settings name the copy's database; its
# statements carry argv[1] in log_comment.
_STUBS = """
import asyncio, json, sys
from server.core.ch import get_client, set_query_tag
from server.memory.store.sweeps import find_embedding_stubs

async def main():
    ch = get_client()
    await ch.connect()
    set_query_tag(sys.argv[1])
    rows = await find_embedding_stubs(batch_size=100, max_attempts=5, exclude_orgs=(), ch=ch)
    print(json.dumps(sorted(r["memory_key"] for r in rows)))

asyncio.run(main())
"""


def _copy_ddl(ch: Any, db: str) -> str:
    """loom.memory_embeddings' CREATE TABLE for `db`, without the index and without the
    quantized codec: seeded rows carry no vector, which that codec refuses, and the stub
    read never reads one."""
    rows = ch.query(
        "SELECT create_table_query FROM system.tables "
        "WHERE database = 'loom' AND name = 'memory_embeddings'"
    ).result_rows
    ddl = str(rows[0][0]).replace("loom.memory_embeddings", f"{db}.memory_embeddings", 1)
    ddl = re.sub(r"\s*CODEC\(Quantized\([^)]*\)\)", "", ddl)
    return re.sub(r",\s*INDEX embedding_dim_minmax [^,)]*", "", ddl)


@pytest.fixture
def copy(ch_client: Any, tmp_path: Path) -> Iterator[tuple[str, dict[str, str], Path]]:
    """(database, env naming it, migrations directory holding only the file): an empty
    copy of loom.memory_embeddings without the index, and an empty ledger. The database
    is dropped when the test ends."""
    db = f"loomitest_dim_{uuid.uuid4().hex[:8]}"
    ch_client.command(f"CREATE DATABASE {db}")
    try:
        ch_client.command(_copy_ddl(ch_client, db))
        ch_client.command(f"CREATE TABLE {db}._migrations AS loom._migrations")
        mig_dir = tmp_path / "migrations"
        mig_dir.mkdir()
        shutil.copy(MIGRATIONS_DIR / FILE, mig_dir / FILE)
        env = {
            **os.environ,
            "PYTHONPATH": str(ROOT),
            "LOOM_ENV_FILE": "",
            "LOOM_CH_DATABASE": db,
            "LOOM_CH_TELEMETRY_DATABASE": f"{db}_telemetry",
        }
        yield db, env, mig_dir
    finally:
        ch_client.command(f"DROP DATABASE IF EXISTS {db} SYNC")


def _seed(ch: Any, db: str, *, embedded: int, stubs: int, prefix: str, months_ago: int) -> None:
    """One part in the month `months_ago` before this one: `embedded` rows with a
    vector's dimension, then `stubs` rows without, under keys that sort after them."""
    ch.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at) "
        f"SELECT 'itest-dim', 'ns', 'agent', '-', '-', "
        f"concat('{prefix}', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', "
        f"if(number < {embedded}, 768, 0), toStartOfMonth(now()) - INTERVAL {months_ago} MONTH "
        f"FROM numbers({embedded + stubs})"
    )


def _seed_backlog(ch: Any, db: str, *, filled: int, waiting: int) -> None:
    """One write's stubs at versions 1 to `filled + waiting` in key order, and for the
    newest `filled` of them the worker's vector row one version above, in a part of its
    own as the worker writes it."""
    ch.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "SELECT 'itest-dim', 'ns', 'agent', '-', '-', "
        "concat('k', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 0, now(), "
        f"number + 1 FROM numbers({filled + waiting})"
    )
    ch.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "SELECT 'itest-dim', 'ns', 'agent', '-', '-', "
        "concat('k', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 768, now(), "
        f"number + 2 FROM numbers({waiting}, {filled})"
    )


def _stubs(ch: Any, env: dict[str, str], tag: str, *, cold: bool = True) -> list[str]:
    # A cold read: from 26.12 the query condition cache lets a repeated read skip the
    # granules an earlier one found without a stub, index or not.
    if cold:
        ch.command("SYSTEM DROP QUERY CONDITION CACHE")
    r = subprocess.run(
        [sys.executable, "-c", _STUBS, tag],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert r.returncode == 0, r.stdout + r.stderr
    return list(json.loads(r.stdout.strip().splitlines()[-1]))


def _stub_rows_read(ch: Any, tag: str) -> int:
    """read_rows of the stub read's key statement."""
    ch.command("SYSTEM FLUSH LOGS query_log")
    rows = ch.query(
        "SELECT read_rows FROM system.query_log WHERE type = 'QueryFinish' "
        "AND startsWith(log_comment, {t:String}) AND query LIKE '%PREWHERE embedding_dim = 0%'",
        parameters={"t": tag},
    ).result_rows
    assert len(rows) == 1, rows
    return int(rows[0][0])


def _migrate_argv(mig_dir: Path) -> list[str]:
    return [
        sys.executable,
        "-u",
        "-m",
        "server.cli",
        "migrate",
        "--migrations-dir",
        str(mig_dir),
    ]


def _migrate(env: dict[str, str], mig_dir: Path, wait_s: int) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        _migrate_argv(mig_dir),
        cwd=ROOT,
        env={**env, "LOOM_MIGRATE_MUTATION_WAIT_S": str(wait_s)},
        capture_output=True,
        text=True,
        timeout=300,
    )


def _materializes(ch: Any, db: str) -> list[int]:
    """is_done of each MATERIALIZE INDEX embedding_dim_minmax on the copy."""
    rows = ch.query(
        "SELECT is_done FROM system.mutations WHERE database = {d:String} "
        "AND table = 'memory_embeddings' AND command LIKE '%MATERIALIZE INDEX embedding_dim_minmax%'",
        parameters={"d": db},
    ).result_rows
    return [int(r[0]) for r in rows]


def _recorded(ch: Any, db: str) -> bool:
    rows = ch.query(
        f"SELECT count() FROM {db}._migrations FINAL WHERE filename = {{f:String}}",
        parameters={"f": FILE},
    ).result_rows
    return bool(rows[0][0])


def test_the_scan_for_stubs_skips_granules_without_a_stub(
    ch_client: Any, copy: tuple[str, dict[str, str], Path]
) -> None:
    db, env, mig_dir = copy
    # Two old months' parts, the second ending in a batch of 25 stubs. From 26.10 a
    # part's column statistics already skip a part that holds no stub; the index
    # skips the granules of a part that holds one.
    _seed(ch_client, db, embedded=100_000, stubs=0, prefix="a", months_ago=2)
    _seed(ch_client, db, embedded=100_000, stubs=25, prefix="b", months_ago=1)
    old = sorted(f"b{n:07d}" for n in range(100_000, 100_025))
    tag = f"itest-dim-{uuid.uuid4().hex[:8]}"
    assert _stubs(ch_client, env, f"{tag}-before") == old
    before = _stub_rows_read(ch_client, f"{tag}-before")

    r = _migrate(env, mig_dir, wait_s=120)
    assert r.returncode == 0, r.stdout + r.stderr
    assert _materializes(ch_client, db) == [1]
    # A part written after the migration carries the index.
    _seed(ch_client, db, embedded=1_000, stubs=25, prefix="c", months_ago=0)
    new = sorted(f"c{n:07d}" for n in range(1_000, 1_025))

    assert _stubs(ch_client, env, f"{tag}-after") == sorted(old + new)
    after = _stub_rows_read(ch_client, f"{tag}-after")
    # Rows, not bytes: at this size the bytes are mostly the other columns of the
    # few granules that hold a stub, which every read takes.
    assert after < before * 0.05, (before, after)


def test_a_rerun_waits_on_the_build_a_timed_out_run_started(
    ch_client: Any, copy: tuple[str, dict[str, str], Path]
) -> None:
    db, env, mig_dir = copy
    _seed(ch_client, db, embedded=1_000, stubs=5, prefix="a", months_ago=0)
    ch_client.command(f"SYSTEM STOP MERGES {db}.memory_embeddings")

    first = _migrate(env, mig_dir, wait_s=1)
    assert first.returncode == 1, first.stdout + first.stderr
    assert not _recorded(ch_client, db)
    assert _materializes(ch_client, db) == [0]

    # The rerun waits on the same mutation, which finishes once merges start.
    rerun = subprocess.Popen(
        _migrate_argv(mig_dir),
        cwd=ROOT,
        env={**env, "LOOM_MIGRATE_MUTATION_WAIT_S": "120"},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    assert rerun.stdout is not None
    out = []
    for line in rerun.stdout:
        out.append(line)
        if WAITED in line:
            ch_client.command(f"SYSTEM START MERGES {db}.memory_embeddings")
    assert rerun.wait(timeout=300) == 0, "".join(out)
    assert any(WAITED in line for line in out), "".join(out)
    assert _materializes(ch_client, db) == [1]
    assert _recorded(ch_client, db)


def test_stubs_the_worker_filled_take_no_slot_from_those_it_has_not(
    ch_client: Any, copy: tuple[str, dict[str, str], Path]
) -> None:
    """An import queues more stubs than a batch, and the worker fills the newest first:
    until a merge collapses them, each filled key still holds its stub version, newer
    than every stub that waits."""
    db, env, _ = copy
    ch_client.command(f"SYSTEM STOP MERGES {db}.memory_embeddings")
    # Four batches of the read's 100, filled, above the 25 that wait.
    _seed_backlog(ch_client, db, filled=400, waiting=25)
    waiting = [f"k{n:07d}" for n in range(25)]
    assert _stubs(ch_client, env, f"itest-dim-{uuid.uuid4().hex[:8]}") == waiting


def test_past_the_key_cap_the_stub_read_skips_rows_older_than_every_stub(
    ch_client: Any, copy: tuple[str, dict[str, str], Path]
) -> None:
    """More keys hold a stub than the primary index takes in a set: an import of 12,000,
    filled but for 1,000, waits for a merge beside a populated namespace that holds one
    fresh stub, and a busy one written since that holds none. The read takes the rows
    the two holding namespaces gained since the oldest stub, not the populated
    namespace's older rows nor the busy one's."""
    db, env, mig_dir = copy
    r = _migrate(env, mig_dir, wait_s=120)  # the embedding_dim index on every part below
    assert r.returncode == 0, r.stdout + r.stderr
    populated = 300_000
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "SELECT 'itest-dim', 'populated', 'agent', '-', '-', "
        "concat('p', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 768, now(), 0 "
        f"FROM numbers({populated})"
    )
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "SELECT 'itest-dim', 'busy', 'agent', '-', '-', "
        "concat('q', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 768, now(), "
        f"1000000000 + number FROM numbers({populated})"
    )
    ch_client.command(f"SYSTEM STOP MERGES {db}.memory_embeddings")
    _seed_backlog(ch_client, db, filled=11_000, waiting=1_000)
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "VALUES ('itest-dim', 'populated', 'agent', '-', '-', 'p0000007', 'fact', 'shared', "
        "'m', 0, now(), 20000)"
    )
    tag = f"itest-dim-{uuid.uuid4().hex[:8]}"
    keys = _stubs(ch_client, env, tag)
    assert len(keys) == 100
    assert set(keys) <= {f"k{n:07d}" for n in range(1_000)} | {"p0000007"}
    assert _stub_rows_read(ch_client, tag) < populated / 2


def test_held_stubs_take_no_part_in_the_stub_reads_key_cap_or_floor(
    ch_client: Any, copy: tuple[str, dict[str, str], Path]
) -> None:
    """A writer whose calls are held holds 12,000 stubs in a namespace of its own, at
    versions below the rows of a populated namespace that holds one fresh stub. A held
    row is no holder, so the read stays keyed to the one due stub instead of reading both
    namespaces from the oldest held version."""
    db, env, mig_dir = copy
    r = _migrate(env, mig_dir, wait_s=120)  # the embedding_dim index on every part below
    assert r.returncode == 0, r.stdout + r.stderr
    populated = 300_000
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "SELECT 'itest-dim', 'populated', 'agent', '-', '-', "
        "concat('p', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 768, now(), "
        f"100000 + number FROM numbers({populated})"
    )
    ch_client.command(f"SYSTEM STOP MERGES {db}.memory_embeddings")
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version, "
        "embed_retry_at) "
        "SELECT 'itest-dim', 'refused', 'agent', '-', '-', "
        "concat('h', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 0, now(), "
        "number + 1, now64(3) + INTERVAL 1 HOUR FROM numbers(12000)"
    )
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "VALUES ('itest-dim', 'populated', 'agent', '-', '-', 'p0000007', 'fact', 'shared', "
        "'m', 0, now(), 1000000000)"
    )
    tag = f"itest-dim-{uuid.uuid4().hex[:8]}"
    assert _stubs(ch_client, env, tag) == ["p0000007"]
    assert _stub_rows_read(ch_client, tag) < populated / 2


def test_a_held_stub_is_read_once_its_retry_time_passes_with_the_condition_cache_kept(
    ch_client: Any, copy: tuple[str, dict[str, str], Path]
) -> None:
    """The query condition cache keeps, per granule, what a read's filter matched. A held
    stub at the end of a merged part is read once its retry time passes, by the same
    statement run again with the cache kept. The due stub sits in a part of its own and
    sorts inside the held stub's granule, so the first read's key filter runs on that
    granule and matches nothing there: the filter's sets change between the reads, its
    text does not."""
    db, env, mig_dir = copy
    r = _migrate(env, mig_dir, wait_s=120)
    assert r.returncode == 0, r.stdout + r.stderr
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "SELECT 'itest-dim', 'ns', 'agent', '-', '-', "
        "concat('f', leftPad(toString(number), 7, '0')), 'fact', 'shared', 'm', 768, now(), "
        "1000 + number FROM numbers(50000)"
    )
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version, "
        "embed_retry_at) VALUES "
        "('itest-dim', 'ns', 'agent', '-', '-', 'h0000000', 'fact', 'shared', 'm', 0, now(), "
        "100000, now64(3) + INTERVAL 15 SECOND)"
    )
    ch_client.command(f"OPTIMIZE TABLE {db}.memory_embeddings FINAL")
    ch_client.command(f"SYSTEM STOP MERGES {db}.memory_embeddings")
    ch_client.command(
        f"INSERT INTO {db}.memory_embeddings (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_type, scope, embedding_model, embedding_dim, created_at, version) "
        "VALUES ('itest-dim', 'ns', 'agent', '-', '-', 'g0000000', 'fact', 'shared', 'm', 0, "
        "now(), 1)"
    )
    first = _stubs(ch_client, env, f"itest-dim-{uuid.uuid4().hex[:8]}")
    held = ch_client.query(
        f"SELECT count() FROM {db}.memory_embeddings "
        "WHERE memory_key = 'h0000000' AND embed_retry_at > now64(3)"
    ).result_rows[0][0]
    assert held, "the setup outlasted the 15 s hold: h0000000 was due at the first read"
    assert first == ["g0000000"]
    for _ in range(40):
        due = ch_client.query(
            f"SELECT count() FROM {db}.memory_embeddings WHERE embed_retry_at <= now64(3)"
        ).result_rows[0][0]
        if due:
            break
        time.sleep(0.5)
    assert due, "the held stub's retry time never passed"
    tag = f"itest-dim-{uuid.uuid4().hex[:8]}"
    assert _stubs(ch_client, env, tag, cold=False) == ["g0000000", "h0000000"]
