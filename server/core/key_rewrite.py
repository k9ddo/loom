"""The rewrite of an org's content key partition after an erasure or a purge deleted keys in
it, and of the table of answer keys after an erasure deleted an org's (storage-authority.md,
"Content keys").

A deleted key stays in its partition's dead row until the partition is rewritten, and a key
that can still be read opens the ciphertext its delete left in freed pages and backups.
`rewrite` runs `pg_repack` on the partition, which copies the live rows to a new file while
writes go on, then swaps it in and drops the old file. Only a copy that starts after the
delete committed leaves the key behind. Every erasure or purge transaction that deletes keys
adds one to their table's `deletes` (`count_delete`, `count_answer_key_delete`,
`loom.content_key_rewrites`), and a finished rewrite records the count it read before its
copy began (`covered`). The increments wait on the table's row, so they commit in count
order, and every delete counted up to `covered` committed before that copy. A caller owes
the count it reads when it asks, and a rewrite whose `covered` reaches it serves the caller,
so the callers waiting on one table share a rewrite. `rewrite_answer_keys` does the same for
the table of answer keys.

`pg_repack` takes the partition's exclusive lock three times: at its start, at its swap,
and after the swap commits, to drop its log table and the old file. It gives up a lock it
cannot take within `--wait-timeout` rather than cancel a session that holds the table.
Given up at its start, it exits 0 having changed nothing; given up at its swap, it exits
1 and leaves its trigger and tables on the partition, and given up at its drop, its
tables, the copy holding the old file. So a run has rewritten the partition when the
partition's file changed, whatever its exit code. What a run left is dropped, under the
partition's lock only while its trigger is still on it, and a rewrite tries a few times
before it raises: the erasure or purge that asked is not done until it has run.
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

# Two-key session advisory locks: this class, and the hash of the table's name.
_LOCK_CLASS = 0x6C6B7277  # "lkrw"
# not a setting: the pause between tries for a table's rewrite lock, never waited for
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

ANSWER_KEYS = "loom.answer_keys"
_PARTITION_TABLE = f"SELECT 'loom.content_keys_' || r FROM ({_PARTITION}) AS p"


def _count_delete(table_sql: str) -> str:
    """One more transaction that deleted keys of the table `table_sql` names, counted."""
    return (
        "INSERT INTO loom.content_key_rewrites AS w (relation, deletes) "
        f"SELECT t.relation, 1 FROM ({table_sql}) AS t(relation) "
        "ON CONFLICT (relation) DO UPDATE SET deletes = w.deletes + 1"
    )


def _counts(table_sql: str) -> str:
    """The table `table_sql` names, its count of key deletes and the count its last finished
    rewrite covered: 0 and 0 before its first counted delete."""
    return (
        "SELECT t.relation, coalesce(w.deletes, 0), coalesce(w.covered, 0) "
        f"FROM ({table_sql}) AS t(relation) LEFT JOIN loom.content_key_rewrites w USING (relation)"
    )


_COUNT_DELETE = _count_delete(_PARTITION_TABLE)  # org $1's partition
_COUNT_ANSWER_KEY_DELETE = _count_delete(f"SELECT '{ANSWER_KEYS}'")
_COUNTS = _counts(_PARTITION_TABLE)
_ANSWER_KEY_COUNTS = _counts(f"SELECT '{ANSWER_KEYS}'")

_COVERED = "SELECT covered FROM loom.content_key_rewrites WHERE relation = $1"

# Read before `pg_repack` starts: the count holds only deletes committed by then, which its
# copy leaves out, and one still in flight stays owed.
_DELETES = "SELECT deletes FROM loom.content_key_rewrites WHERE relation = $1"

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

# The rewrite lock of the table named $2.
_TRY_REWRITE_LOCK = "SELECT pg_try_advisory_lock($1, hashtext($2))"

# The database's pg_repack library and SQL extension versions; a move reads them on its
# target too (`deployment_move._check_targets`).
VERSIONS = "SELECT repack.version() AS lib, repack.version_sql() AS sql"
# Why this process's rewrites cannot run (`check_pg_repack`), '' when they can.
_unusable = ""


async def rewrite(org: str) -> None:
    """Rewrite `org`'s key partition with a copy that leaves out every key delete counted
    in it when this is called, unless a finished rewrite's copy already left them out."""
    table, owed, covered = await pg.fetchrow(_COUNTS, org)
    if await _rewrite(table, owed, covered):
        log.info("content keys: %s rewritten for org %s", table, org)


async def rewrite_answer_keys() -> None:
    """Rewrite `loom.answer_keys` as `rewrite` does a key partition, so no answer key an
    erasure deleted stays in its file. The table holds a row per org and day of live
    answers, so the copy is short; `VACUUM FULL` would be shorter still, but it copies a
    deleted row that a snapshot taken before the delete can still see."""
    table, owed, covered = await pg.fetchrow(_ANSWER_KEY_COUNTS)
    if await _rewrite(table, owed, covered):
        log.info("content keys: %s rewritten for an erasure", table)


async def _rewrite(table: str, owed: int, covered: int) -> bool:
    """Rewrite `table` with a copy that leaves out the `owed` key deletes counted in it,
    unless a finished rewrite's already did: True when this call ran one."""
    if covered >= owed:
        return False
    async with pg.dedicated(session_class="long") as conn:
        # Tried, never waited on: a session waiting in pg_advisory_lock is a transaction the
        # holder's pg_repack waits for before its swap, and neither would finish. Held until
        # the session closes.
        while True:
            if await conn.fetchval(_TRY_REWRITE_LOCK, _LOCK_CLASS, table):
                break
            await asyncio.sleep(_LOCK_RETRY_S)
        if await conn.fetchval(_COVERED, table) >= owed:
            return False  # another caller's rewrite covered them meanwhile
        oid = await conn.fetchval("SELECT $1::regclass::oid", table)
        for attempt in range(1, _REPACK_RUNS + 1):
            await _drop_left_behind(conn, table, oid)
            counted = await conn.fetchval(_DELETES, table)
            before = await conn.fetchval(_FILENODE, table)
            failure = await _pg_repack(table)
            if await conn.fetchval(_FILENODE, table) != before:
                # Swapped in. A run that then could not take its drop lock exits 1, and its
                # copy table holds the old file, the erased keys' dead rows with it. The
                # swap dropped the trigger, so this drop needs no lock on the table.
                await _drop_left_behind(conn, table, oid)
                break
            failure = failure or "pg_repack could not lock the table at its start"
            log.warning("content keys: try %d to rewrite %s failed: %s", attempt, table, failure)
            if attempt == _REPACK_RUNS:
                failed = RuntimeError(f"{table} was not rewritten in {attempt} tries: {failure}")
                # What the last run left goes now, not at the table's next rewrite.
                try:
                    await _drop_left_behind(conn, table, oid)
                except Exception as e:  # the step fails with why the rewrite did
                    raise failed from e
                raise failed
            await asyncio.sleep(random.uniform(*_REPACK_PAUSE_S))
        await conn.execute(
            "UPDATE loom.content_key_rewrites SET covered = $2 WHERE relation = $1", table, counted
        )
    return True


async def count_delete(conn: Any, org: str) -> None:
    """Count, on `conn` and in the transaction that deleted keys of `org`, one more delete
    on their partition. The partition's row is held to the commit."""
    await conn.execute(_COUNT_DELETE, org)


async def count_answer_key_delete(conn: Any) -> None:
    """Count, on `conn` and in the transaction that deleted answer keys, one more delete on
    `loom.answer_keys`. Its row is held to the commit."""
    await conn.execute(_COUNT_ANSWER_KEY_DELETE)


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
        raise RuntimeError(
            "pg_repack is not installed: erasures and decision and document purges rewrite a "
            "table of content keys or answer keys that holds deleted keys"
        )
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
    """At boot under the Postgres authority: why a rewrite by an erasure or a purge would
    fail here, '' when it would not. pg_repack runs only where its client's version is the
    database's library and extension version, which the role must be allowed to read."""
    global _unusable
    _unusable = await _pg_repack_problem()
    if _unusable:
        log.error(
            "content keys: erasures and decision and document purges fail at the rewrite of a "
            "table of content keys or answer keys that holds deleted keys: %s",
            _unusable,
        )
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
        row = await pg.fetchrow(VERSIONS)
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
