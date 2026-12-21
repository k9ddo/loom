"""The seal of the memory rows stored plain, run once before a process serves under the
Postgres authority (storage-authority.md, "Content keys").

A build before content keys stored every memory row plain, and so do the copy of a
ClickHouse deployment's memory into Postgres (`loom authority migrate`), migration 137's
journal copies of an older build's revisions and the boot's copy of the shared heads from
ClickHouse, which run before it. A boot that finds no mark in `loom.content_seal` seals
them, under a session advisory lock so that processes booting together seal once: it walks
each table a memory row lives in (`pg_content_keys.STORED`) in key order, a page of rows a
transaction, seals each plain row under its memory's key, then rewrites those tables
(`VACUUM FULL`), so that no plain copy an update left in a freed page stays, and sets the
mark. A boot cut short walks again from the first row and skips the sealed ones. A boot that
finds no mark follows a full stop (upgrades.md) or the authority switch
(authority-migration.md), and every booting process waits on the lock before it serves, so
the rewrite's exclusive lock holds back no request.
"""

from __future__ import annotations

import logging

from server.core import pg
from server.core.ch import query_tag
from server.memory.store import pg_content_keys

log = logging.getLogger("loom.memory.content_seal")

# A fixed key for pg_advisory_lock: every booting process seals under it.
_LOCK_KEY = 0x6C6F6F6D_7365616C  # "loomseal"
# not a setting: rows a seal transaction locks and rewrites
_PAGE_ROWS = 1000
# Whether a boot sealed this Postgres's plain rows; an absorb reads it on both sides.
MARKED = "SELECT EXISTS (SELECT 1 FROM loom.content_seal)"


async def seal_at_boot() -> int:
    """Under the Postgres authority, seal the memory rows stored plain unless an earlier
    boot did; the rows sealed."""
    if not pg.enabled():
        return 0
    sealed = 0
    with query_tag("boot.content_seal"):
        async with pg.migration_session() as conn:
            # Held until the session closes.
            await conn.execute("SELECT pg_advisory_lock($1)", _LOCK_KEY)
            if await conn.fetchval(MARKED):
                return 0
            for table in pg_content_keys.STORED:
                after = None
                while True:
                    async with conn.transaction():
                        n, after = await pg_content_keys.seal_plain_rows(
                            conn, table, after, _PAGE_ROWS
                        )
                    sealed += n
                    if after is None:
                        break
            tables = ", ".join(f"loom.{t.table}" for t in pg_content_keys.STORED)
            await conn.execute(f"VACUUM FULL {tables}")
            await conn.execute(
                "INSERT INTO loom.content_seal (done_at) VALUES (now()) ON CONFLICT DO NOTHING"
            )
    log.info("sealed %d memory rows stored plain under their content keys", sealed)
    return sealed
