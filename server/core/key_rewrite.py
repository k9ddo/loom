"""The rewrite of an org's content key partition after an erasure deleted keys in it
(storage-authority.md, "Content keys").

A deleted key stays in its partition's dead row until the partition is rewritten, and a
key that can still be read opens the ciphertext the erasure left in freed pages and
backups. `rewrite` runs `pg_repack` on the partition, which copies the live rows to a new
file while writes go on, then swaps it in and drops the old file. Only a copy that
starts after the delete committed leaves the key behind. Every transaction that deletes
keys adds one to their partition's `deletes` (`count_delete`,
`loom.content_key_rewrites`), and a finished rewrite records the count it read before its
copy began (`covered`). The increments wait on the partition's row, so they commit in
count order, and every delete counted up to `covered` committed before that copy. A
caller owes the count it reads when it asks, and a rewrite whose `covered` reaches it
serves the caller, so the callers waiting on one partition share a rewrite.

`pg_repack` takes the partition's exclusive lock three times: at its start, at its swap,
and after the swap commits, to drop its log table and the old file. It gives up a lock it
cannot take within `--wait-timeout` rather than cancel a session that holds the table.
Given up at its start, it exits 0 having changed nothing; given up at its swap, it exits
1 and leaves its trigger and tables on the partition, and given up at its drop, its
tables, the copy holding the old file. So a run has rewritten the partition when the
partition's file changed, whatever its exit code. What a run left is dropped, under the
partition's lock only while its trigger is still on it, and a rewrite tries a few times
before it raises: the erasure is not done until it has run.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import shutil
import signal
from typing import Any

from server.core import pg
from server.core.errors import caller_text
from server.settings import settings

log = logging.getLogger(__name__)

# Two-key session advisory locks: this class, and the partition number.
_LOCK_CLASS = 0x6C6B7277  # "lkrw"
# not a setting: the pause between tries for the partition's lock, which is never waited for
_LOCK_RETRY_S = 0.5
# pg_repack's --wait-timeout, which it counts in whole seconds: it asks for a lock for 1 to
# 2 s, every memory read in the cell queuing behind each request for up to a second. A run
# asks three times (its start, its swap, its drop), and one that cannot take its swap or
# drop lock asks twice more (its cleanup, its exit).
# not a setting: the shortest ask pg_repack's whole seconds allow
_REPACK_WAIT_S = 1
# not a setting: the pg_repack runs a rewrite tries before it raises
_REPACK_RUNS = 3
# not a setting: the tries, `_REPACK_WAIT_S` each, of one drop of what a run left; a rewrite
# drops before each run and after its last
_DROP_TRIES = 3
# not a setting: the jittered pause before a retry, in seconds, for a reader to finish
_REPACK_PAUSE_S = (1.0, 4.0)
# not a setting: how long a cut-off pg_repack has to drop its trigger and tables
_CLEANUP_S = 30

_PARTITION = (
    "SELECT r FROM generate_series(0, 63) AS r "
    "WHERE satisfies_hash_partition('loom.content_keys'::regclass, 64, r, $1::text)"
)

# One more transaction that deleted keys of org $1's partition, counted in it.
_COUNT_DELETE = (
    "INSERT INTO loom.content_key_rewrites AS w (part, deletes) "
    f"SELECT r, 1 FROM ({_PARTITION}) AS p "
    "ON CONFLICT (part) DO UPDATE SET deletes = w.deletes + 1"
)

# Org $1's partition, its count of key deletes and the count its last finished rewrite
# covered: 0 and 0 before the partition's first counted delete.
_COUNTS = (
    "SELECT p.r, coalesce(w.deletes, 0), coalesce(w.covered, 0) "
    f"FROM ({_PARTITION}) AS p LEFT JOIN loom.content_key_rewrites w ON w.part = p.r"
)

_COVERED = "SELECT covered FROM loom.content_key_rewrites WHERE part = $1"

# Read before `pg_repack` starts: the count holds only deletes committed by then, which its
# copy leaves out, and one still in flight stays owed.
_DELETES = "SELECT deletes FROM loom.content_key_rewrites WHERE part = $1"

# pg_repack's own session lock on a table it repacks, (16185446, the table's oid - 2^31):
# taken, no pg_repack runs on the table.
_TRY_REPACK_LOCK = "SELECT pg_try_advisory_lock(16185446, ($1::bigint - 2147483648)::int)"
_REPACK_UNLOCK = "SELECT pg_advisory_unlock(16185446, ($1::bigint - 2147483648)::int)"

# What a pg_repack of the table with oid $1 makes, and drops when it ends well or is
# interrupted (SIGINT): a run killed outright, or one that could not take its swap or drop
# lock, leaves them. The swap drops the trigger, and repack.table_<oid> then holds the old
# file.
_TRIGGER = (
    "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = $1::oid AND tgname = 'repack_trigger')"
)
_LEFT_BEHIND = (
    f"{_TRIGGER} "
    "OR to_regclass('repack.log_' || $1::oid::text) IS NOT NULL "
    "OR to_regclass('repack.table_' || $1::oid::text) IS NOT NULL "
    "OR to_regtype('repack.pk_' || $1::oid::text) IS NOT NULL"
)

_FILENODE = "SELECT pg_relation_filenode($1::regclass)"

# Why this process's rewrites cannot run (`check_pg_repack`), '' when they can.
_unusable = ""


async def rewrite(org: str) -> None:
    """Rewrite `org`'s key partition with a copy that leaves out every key delete counted
    in it when this is called, unless a finished rewrite's copy already left them out."""
    part, owed, covered = await pg.fetchrow(_COUNTS, org)
    if covered >= owed:
        return
    table = f"loom.content_keys_{part}"
    async with pg.dedicated(session_class="long") as conn:
        # Tried, never waited on: a session waiting in pg_advisory_lock is a transaction the
        # holder's pg_repack waits for before its swap, and neither would finish. Held until
        # the session closes.
        while True:
            if await conn.fetchval("SELECT pg_try_advisory_lock($1, $2)", _LOCK_CLASS, part):
                break
            await asyncio.sleep(_LOCK_RETRY_S)
        if await conn.fetchval(_COVERED, part) >= owed:
            return  # another caller's rewrite covered them meanwhile
        oid = await conn.fetchval("SELECT $1::regclass::oid", table)
        for attempt in range(1, _REPACK_RUNS + 1):
            await _drop_left_behind(conn, table, oid)
            counted = await conn.fetchval(_DELETES, part)
            before = await conn.fetchval(_FILENODE, table)
            failure = await _pg_repack(table)
            if await conn.fetchval(_FILENODE, table) != before:
                # Swapped in. A run that then could not take its drop lock exits 1, and its
                # copy table holds the old file, the erased keys' dead rows with it. The
                # swap dropped the trigger, so this drop needs no lock on the partition.
                await _drop_left_behind(conn, table, oid)
                break
            failure = failure or "pg_repack could not lock the table at its start"
            log.warning("content keys: try %d to rewrite %s failed: %s", attempt, table, failure)
            if attempt == _REPACK_RUNS:
                failed = RuntimeError(f"{table} was not rewritten in {attempt} tries: {failure}")
                # What the last run left goes now, not at the partition's next rewrite.
                try:
                    await _drop_left_behind(conn, table, oid)
                except Exception as e:  # the step fails with why the rewrite did
                    raise failed from e
                raise failed
            await asyncio.sleep(random.uniform(*_REPACK_PAUSE_S))
        await conn.execute(
            "UPDATE loom.content_key_rewrites SET covered = $2 WHERE part = $1", part, counted
        )
    log.info("content keys: %s rewritten for an erasure of org %s", table, org)


async def count_delete(conn: Any, org: str) -> None:
    """Count, on `conn` and in the transaction that deleted keys of `org`, one more delete
    on their partition. The partition's row is held to the commit."""
    await conn.execute(_COUNT_DELETE, org)


async def _drop_left_behind(conn: Any, table: str, oid: int) -> None:
    """Drop the trigger and tables a pg_repack of `table` left. Until they go, every key
    write in the partition copies its row into the log table, the copy table keeps the
    keys it took, and the next run refuses to start beside them. The drop is tried a few
    times; raises when it cannot take its locks, or while a pg_repack still runs on the
    table."""
    import asyncpg

    if not await conn.fetchval(_TRY_REPACK_LOCK, oid):
        raise RuntimeError(f"a pg_repack of {table} is still running; the step runs again")
    try:
        if not await conn.fetchval(_LEFT_BEHIND, oid):
            return
        # pg_repack's own lock, held, keeps a run from putting its trigger on meanwhile.
        trigger = await conn.fetchval(_TRIGGER, oid)
        for attempt in range(1, _DROP_TRIES + 1):
            try:
                async with conn.transaction():
                    await conn.execute(f"SET LOCAL lock_timeout = {_REPACK_WAIT_S * 1000}")
                    if trigger:
                        # The table first, as pg_repack's cleanup does: a write holds it and
                        # then the log table its trigger inserts into. With no trigger
                        # nothing on the table touches the tables left, so they go without
                        # the lock every key read in the cell would queue behind.
                        await conn.execute(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")
                        await conn.execute(f"DROP TRIGGER IF EXISTS repack_trigger ON {table}")
                    await conn.execute(f"DROP TABLE IF EXISTS repack.log_{oid}, repack.table_{oid}")
                    await conn.execute(f"DROP TYPE IF EXISTS repack.pk_{oid}")
                log.warning("content keys: dropped what a failed pg_repack of %s left", table)
                return
            except asyncpg.exceptions.LockNotAvailableError:
                if attempt == _DROP_TRIES:
                    raise
            await asyncio.sleep(random.uniform(*_REPACK_PAUSE_S))
    finally:
        await conn.fetchval(_REPACK_UNLOCK, oid)


async def _pg_repack(table: str) -> str:
    """`pg_repack` of `table`, connected through `LOOM_PG_DSN` (in the environment, not on
    its command line): why it failed, '' when it exited 0. It never cancels a session,
    and needs no superuser where its extension is installed. Cut off, it is interrupted
    and waited for, so it drops what it made before the partition's lock goes with the
    session."""
    binary = shutil.which("pg_repack")
    if binary is None:
        raise RuntimeError("pg_repack is not installed: an erasure rewrites its key partition")
    proc = await asyncio.create_subprocess_exec(
        binary,
        "--no-superuser-check",
        "--no-kill-backend",
        f"--wait-timeout={_REPACK_WAIT_S}",
        "--no-order",
        f"--table={table}",
        "--elevel=WARNING",
        env={**os.environ, "PGDATABASE": settings.pg_dsn},
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, err = await proc.communicate()
    except BaseException:
        await _interrupt(proc)
        raise
    if proc.returncode:
        return f"pg_repack exited {proc.returncode}: {err.decode(errors='replace')[-500:].strip()}"
    return ""


async def _interrupt(proc: asyncio.subprocess.Process) -> None:
    """Stop a pg_repack the step was cut off in: SIGINT alone makes it drop its trigger and
    tables. One that does not end in time is killed, and the next rewrite drops them."""
    if proc.returncode is not None:
        return
    proc.send_signal(signal.SIGINT)
    try:
        await asyncio.wait_for(proc.wait(), _CLEANUP_S)
    except TimeoutError:
        proc.kill()
        await proc.wait()


async def check_pg_repack() -> str:
    """At boot under the Postgres authority: why an erasure's rewrite would fail here, ''
    when it would not. pg_repack runs only where its client's version is the database's
    library and extension version, which the role must be allowed to read."""
    global _unusable
    _unusable = await _pg_repack_problem()
    if _unusable:
        log.error("content keys: an erasure cannot rewrite its key partition: %s", _unusable)
    return _unusable


def unusable() -> str:
    """What `check_pg_repack` found at boot, for `/v1/health`."""
    return _unusable


async def _pg_repack_problem() -> str:
    # `/v1/health` answers without a token, so it gets no path or output: the log does.
    binary = shutil.which("pg_repack")
    if binary is None:
        return "pg_repack is not on the PATH"
    try:
        proc = await asyncio.create_subprocess_exec(
            binary, "--version", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        out, err = await proc.communicate()
    except OSError as e:
        log.error("content keys: pg_repack cannot be run: %s", e)
        return f"pg_repack cannot be run ({caller_text(e)})"
    client = out.decode(errors="replace").strip()
    if proc.returncode or not client:
        log.error(
            "content keys: pg_repack --version exited %s: %s",
            proc.returncode,
            err.decode(errors="replace")[-500:].strip(),
        )
        return (
            f"pg_repack --version exited {proc.returncode} without a version (its output is logged)"
        )
    try:
        row = await pg.fetchrow("SELECT repack.version() AS lib, repack.version_sql() AS sql")
    except Exception as e:  # noqa: BLE001 — a missing extension or grant is the answer
        log.error("content keys: the database's pg_repack extension cannot be read: %s", e)
        return f"the database's pg_repack extension cannot be read ({caller_text(e)})"
    differ = [
        f"{what} is {version}"
        for what, version in (("library", row["lib"]), ("SQL extension", row["sql"]))
        if version != client
    ]
    if differ:
        return f"the client is {client}, the database's " + " and its ".join(differ)
    return ""
