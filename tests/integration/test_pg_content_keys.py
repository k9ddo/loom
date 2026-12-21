"""Under the Postgres authority a stored memory row is sealed under its memory's content key
(storage-authority.md, "Content keys"): a commit stores its rows sealed under a key
Postgres made, every reader serves the same answer from a sealed head or revision as from
a plain one, an erasure page deletes the key of each memory it leaves no row of, in its
transaction, and the rewrite after it leaves no page holding the key; the boot seals the
rows stored plain once and leaves no page holding their content."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from typing import Any

import pytest

from server.core import pg
from server.erasure.store import consent, exports, steps_pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.app.use_guidance import procedure_status_for_row
from server.memory.domain.content_keys import SEALED, seal_row
from server.memory.store import pg_memory
from server.memory.store.reads import _GUIDANCE_COLUMNS
from tests.integration._eventually import eventually
from tests.integration._pg_database import own_database
from tests.integration.test_pg_head_readers import _READERS

pytestmark = pytest.mark.asyncio

KEY = ("o", "n", "a", "u1", "s1", "k")
OTHER = ("o", "n", "a", "u1", "s2", "j")
HIGH = ("o", "n", "a", "u2", "s1", "h")
PROCEDURE = ("o", "n", "a", "u1", "s1", "p")
MEMORY_ID = uuid.UUID("00000000-0000-4000-8000-000000000001")
OTHER_ID = uuid.UUID("00000000-0000-4000-8000-000000000002")
HIGH_ID = uuid.UUID("00000000-0000-4000-8000-000000000003")
PROCEDURE_ID = uuid.UUID("00000000-0000-4000-8000-000000000004")
CREATED = datetime(2026, 1, 2, 3, 4, 5)
SHA = "c" * 64


@pytest.fixture
async def dsn() -> AsyncIterator[str]:
    """A database its role owns, which is no superuser, as on a managed service."""
    async with own_database(owner=True) as d:
        yield d


@pytest.fixture
async def conn(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import asyncpg

    c = await asyncpg.connect(dsn)

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[Any]:
        async with c.transaction():
            yield c

    try:
        await pg.init_connection(c)
        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(pg, "fetch", c.fetch)
        monkeypatch.setattr(pg, "fetchrow", c.fetchrow)
        monkeypatch.setattr(pg, "transaction", transaction)
        monkeypatch.setattr(pg, "durable_transaction", transaction)
        await _memory(c, KEY, MEMORY_ID, seq=1, evidence="seen in the logs")
        await _memory(c, OTHER, OTHER_ID, seq=2, value="x" * 50, concepts=["c"])
        await _memory(c, HIGH, HIGH_ID, seq=3, sensitivity="high", entities=["Alice"])
        await _memory(
            c,
            PROCEDURE,
            PROCEDURE_ID,
            seq=4,
            memory_type="procedural",
            value_json='{"run_stats": {"total": 3}, "template": false}',
        )
        yield c
    finally:
        await c.close()


async def _memory(
    conn: Any, key: tuple[str, ...], memory_id: uuid.UUID, *, seq: int, **over: Any
) -> None:
    """A head and its journal row as a commit stores them, with a delivery pointing at that
    row, parked or due."""
    org, namespace, agent, user_id, session_id, memory_key = key
    row = pg_memory.sparse_row(
        pg_memory.encode_row(
            {
                **dict(
                    zip(("org", "namespace", "agent", "user_id", "session_id"), key, strict=False)
                ),
                "memory_key": memory_key,
                "memory_id": str(memory_id),
                "memory_type": "semantic",
                "value": f"value of {memory_key}",
                "value_json": "{}",
                "confidence": 0.9,
                "version": 3,
                "actor": "user:a",
                "source_class": "user",
                "content_sha256": SHA,
                "created_at": CREATED,
                "updated_at": CREATED,
                **over,
            }
        )
    )
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, 3, $8, $9, $10)",
        *key,
        memory_id,
        seq,
        SHA,
        row,
    )
    committed_at = await conn.fetchval("SELECT now()")
    await conn.execute(
        f"INSERT INTO loom.memory_journal ({pg_memory.JOURNAL_COLUMNS}) VALUES "
        "($1, $2, $3, $4, $5, $6, $7, $8, $9, 3, $10, 'user:a', 'user', '', $11)",
        org,
        namespace,
        seq,
        committed_at,
        user_id,
        agent,
        session_id,
        memory_key,
        memory_id,
        SHA,
        {"row": pg_memory.slim_row(row), "audit": {}},
    )
    # The first memory's delivery is parked, the others' are due.
    lease = "'infinity'" if seq == 1 else "now() - interval '1 second'"
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        f"fenced_until, committed_at) VALUES ($1, $2, $3, $4, {lease}, now(), $5)",
        org,
        namespace,
        seq,
        pg_memory.MEMORY_ROW,
        committed_at,
    )


async def _seal(conn: Any) -> None:
    """Every head's and journal row's row sealed under a new key of its memory."""
    memories = await conn.fetch(
        "SELECT org, namespace, memory_id FROM loom.memory_current "
        "UNION SELECT org, namespace, memory_id FROM loom.memory_journal"
    )
    for m in memories:
        key = os.urandom(32)
        await conn.execute(
            "INSERT INTO loom.content_keys (org, namespace, key_id, key) VALUES ($1, $2, $3, $4)",
            m["org"],
            m["namespace"],
            m["memory_id"],
            key,
        )
        for r in await conn.fetch(
            "SELECT agent, user_id, session_id, memory_key, row FROM loom.memory_current "
            "WHERE org = $1 AND namespace = $2 AND memory_id = $3",
            m["org"],
            m["namespace"],
            m["memory_id"],
        ):
            await conn.execute(
                "UPDATE loom.memory_current SET row = $7 WHERE org = $1 AND namespace = $2 "
                "AND agent = $3 AND user_id = $4 AND session_id = $5 AND memory_key = $6",
                m["org"],
                m["namespace"],
                r["agent"],
                r["user_id"],
                r["session_id"],
                r["memory_key"],
                seal_row(r["row"], key),
            )
        for r in await conn.fetch(
            "SELECT seq, committed_at, payload->'row' AS row FROM loom.memory_journal "
            "WHERE org = $1 AND namespace = $2 AND memory_id = $3",
            m["org"],
            m["namespace"],
            m["memory_id"],
        ):
            await conn.execute(
                "UPDATE loom.memory_journal SET payload = jsonb_set(payload, '{row}', $5::jsonb) "
                "WHERE org = $1 AND namespace = $2 AND seq = $3 AND committed_at = $4",
                m["org"],
                m["namespace"],
                r["seq"],
                r["committed_at"],
                seal_row(r["row"], key),
            )
    plain = await conn.fetchval(
        f"SELECT count(*) FROM loom.memory_current WHERE NOT row ? '{SEALED}' OR row ? 'value'"
    )
    assert plain == 0


async def _same_when_sealed(conn: Any, read: Callable[[], Awaitable[Any]]) -> Any:
    plain = await read()
    assert plain
    await _seal(conn)
    assert await read() == plain
    return plain


async def _claimed(conn: Any) -> list[dict[str, Any]]:
    claimed = await pg_memory.claim_due(10, refused=[])
    # Due again, for the read after the seal.
    await conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 s' "
        "WHERE lease_until <> 'infinity'"
    )
    return sorted((c.row for c in claimed), key=lambda r: r["memory_key"])


async def _locked(conn: Any) -> dict[Any, dict[str, Any]]:
    async with conn.transaction():
        _generations, heads = await pg_memory._judge(conn, [], [KEY, OTHER])
        return heads


async def _captured(conn: Any, monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    captured: list[dict[str, Any]] = []

    class _Policy:
        async def record_postgres(self, _conn: Any, rows: Any, **_scope: Any) -> list[Any]:
            captured.extend(dict(r) for r in rows)
            return []

        async def insert_clickhouse(self, _ch: Any, rows: Any) -> None:
            assert rows == []

    monkeypatch.setattr(consent, "_policy", _Policy())
    ids = [MEMORY_ID, OTHER_ID]
    async with conn.transaction():
        await steps_pg._capture_history(
            conn,
            steps_pg._page_where("r."),
            steps_pg._page_where(""),
            ["o", ["n", "n"], ids],
            None,
        )
    return sorted(captured, key=lambda r: (r["memory_key"], "version" in r, str(r)))


_CONTENT_READERS: dict[str, Callable[[Any, pytest.MonkeyPatch], Awaitable[Any]]] = {
    **{
        f"head reader {name}": (lambda c, _m, read=read: read(c)) for name, read in _READERS.items()
    },
    "heads_by_keys within max_value_chars": lambda c, _m: pg_memory.heads_by_keys(
        [KEY, OTHER], max_value_chars=20
    ),
    "parked_heads": lambda c, _m: pg_memory.parked_heads("o", None, after=None, limit=10),
    "high_entities_by_ids": lambda c, _m: pg_memory.high_entities_by_ids(
        "o", "n", [str(HIGH_ID), str(MEMORY_ID)]
    ),
    "heads_at_values": lambda c, _m: pg_memory.heads_at_values(
        "o", "n", [(str(HIGH_ID), SHA), (str(MEMORY_ID), SHA)]
    ),
    "chunk_heads": lambda c, _m: pg_memory.chunk_heads(
        "o", [("n", "a", "u1", "k"), ("n", "a", "u2", "h")], servable=False
    ),
    "revisions_since": lambda c, _m: pg_memory.revisions_since("o", "n", 0, 10),
    "claim_due": lambda c, _m: _claimed(c),
    "the commit's locked heads": lambda c, _m: _locked(c),
    "export_memory_heads": lambda c, _m: exports.export_memory_heads(
        "o", "namespace", "n", include_tombstoned=False, limit=10
    ),
    "the erasure's history capture": _captured,
}


@pytest.mark.parametrize("reader", sorted(_CONTENT_READERS))
async def test_a_reader_serves_the_same_answer_from_a_sealed_row(
    conn: Any, monkeypatch: pytest.MonkeyPatch, reader: str
) -> None:
    await _same_when_sealed(conn, lambda: _CONTENT_READERS[reader](conn, monkeypatch))


async def test_a_value_length_filter_reads_a_sealed_heads_value_len(conn: Any) -> None:
    async def within() -> set[str]:
        heads = await pg_memory.heads_by_keys([KEY, OTHER], max_value_chars=20)
        return {h["memory_key"] for h in heads.values()}

    assert await _same_when_sealed(conn, within) == {"k"}


async def test_a_revision_read_from_history_opens_its_sealed_row(conn: Any) -> None:
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None
    read = [pg_memory._hydrate(head)]

    async def at() -> dict[tuple[str, int], Any]:
        return await pg_memory.revisions_at("o", "n", read)

    found = await _same_when_sealed(conn, at)
    assert found[(str(MEMORY_ID), 3)].value == "value of k"


async def test_a_sealed_procedure_classifies_as_a_plain_one(conn: Any) -> None:
    async def status() -> str:
        heads = await pg_memory.guidance_heads([PROCEDURE], _GUIDANCE_COLUMNS)
        return procedure_status_for_row(heads[PROCEDURE] | {"memory_type": "procedural"})

    assert await _same_when_sealed(conn, status) == "exercised"


async def test_a_redaction_clears_a_sealed_row_as_a_plain_one(conn: Any) -> None:
    await _seal(conn)
    await pg_memory.redact(
        KEY,
        str(MEMORY_ID),
        3,
        when=CREATED,
        reason_blob="",
        head=(str(MEMORY_ID), 3),
        delivered=[],
        profiles=[],
    )
    for table, column in (("memory_current", "row"), ("memory_journal", "payload->'row'")):
        row = await conn.fetchval(
            f"SELECT {column} FROM loom.{table} WHERE org = 'o' AND memory_id = $1", MEMORY_ID
        )
        assert SEALED not in row and "value_len" not in row
        assert row["value"] == pg_memory.REDACTED_VALUE and row["evidence"] == ""
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None and head["value"] == pg_memory.REDACTED_VALUE


async def test_a_sealed_row_read_without_its_key_fails(conn: Any) -> None:
    await _seal(conn)
    await conn.execute("DELETE FROM loom.content_keys WHERE key_id = $1", MEMORY_ID)
    with pytest.raises(RuntimeError, match="without its content key"):
        await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)


@pytest.mark.parametrize("reader", ["heads_on_connection", "_judge"])
async def test_a_locked_read_that_waited_on_a_sealing_commit_opens_its_row(
    conn: Any, dsn: str, reader: str
) -> None:
    """A row lock that waits on the commit that seals a head and inserts its key returns
    the sealed row, whose key the statement's snapshot, taken before that commit, lacks."""
    import asyncpg

    async def read() -> dict[Any, dict[str, Any]]:
        if reader == "heads_on_connection":
            return await pg_memory.heads_on_connection(conn, [KEY], lock=True)
        _generations, heads = await pg_memory._judge(conn, [], [KEY])
        return heads

    plain = await read()
    writer = await asyncpg.connect(dsn)
    try:
        await pg.init_connection(writer)
        key = os.urandom(32)
        sealing = writer.transaction()
        await sealing.start()
        row = await writer.fetchval(
            "SELECT row FROM loom.memory_current WHERE org = 'o' AND memory_id = $1", MEMORY_ID
        )
        await writer.execute(
            "UPDATE loom.memory_current SET row = $2 WHERE org = 'o' AND memory_id = $1",
            MEMORY_ID,
            seal_row(row, key),
        )
        await writer.execute(
            "INSERT INTO loom.content_keys (org, namespace, key_id, key) VALUES ('o', 'n', $1, $2)",
            MEMORY_ID,
            key,
        )
        async with conn.transaction():
            reading = asyncio.create_task(read())
            await eventually(
                lambda: writer.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
                    conn.get_server_pid(),
                ),
                max_wait=10,
                interval=0.01,
                description="the read waits for the sealing commit's row lock",
            )
            await sealing.commit()
            heads = await asyncio.wait_for(reading, 10)
    finally:
        await writer.close()
    assert heads == plain


async def _keys(conn: Any) -> set[tuple[str, uuid.UUID]]:
    rows = await conn.fetch("SELECT namespace, key_id FROM loom.content_keys")
    return {(r["namespace"], r["key_id"]) for r in rows}


@pytest.fixture
def erase(conn: Any, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Awaitable[None]]:
    """Runs an erasure's pages on `conn`; the history capture, which a user's scope also
    sends to ClickHouse, is the readers' case above."""

    async def no_capture(*_args: Any) -> None:
        return None

    monkeypatch.setattr(steps_pg, "_capture_history", no_capture)

    async def run(names: list[str], user_id: str | None, on: Any = conn) -> None:
        last = False
        while not last:
            _, _, last = await steps_pg._erase_page(on, "o", names, user_id, 1000)

    return run


async def test_a_namespace_erasure_deletes_its_keys_and_spares_a_restored_copys(
    conn: Any, erase: Callable[..., Awaitable[None]]
) -> None:
    # A namespace restored from this one keeps the memory id, under a key of its own.
    copy = ("o", "copy", "a", "u1", "s1", "k")
    await _memory(conn, copy, MEMORY_ID, seq=1)
    await _seal(conn)
    await erase(["n"], None)
    assert await _keys(conn) == {("copy", MEMORY_ID)}
    head = await pg_memory.head_by_key(copy, scope=WHOLE_NAMESPACE)
    assert head is not None and head["value"] == "value of k"


async def test_a_user_erasure_keeps_the_key_another_identitys_row_holds(
    conn: Any, erase: Callable[..., Awaitable[None]]
) -> None:
    # Another user's head of the first memory, which the first user's erasure leaves.
    theirs = ("o", "n", "a", "u3", "s1", "k")
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "SELECT org, namespace, agent, 'u3', session_id, memory_key, memory_id, version, 9, "
        "content_sha256, row FROM loom.memory_current WHERE memory_id = $1",
        MEMORY_ID,
    )
    await _seal(conn)
    await erase([], "u1")
    assert await _keys(conn) == {("n", MEMORY_ID), ("n", HIGH_ID)}
    head = await pg_memory.head_by_key(theirs, scope=WHOLE_NAMESPACE)
    assert head is not None and head["value"] == "value of k"


class _StopAfterKeys(Exception):
    pass


class _StopsAfterKeys:
    """`conn`, failing its transaction right after the page's key delete."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.seen: set[tuple[str, uuid.UUID]] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    async def execute(self, sql: str, *args: Any) -> Any:
        done = await self._conn.execute(sql, *args)
        if sql == steps_pg.DELETE_CONTENT_KEYS_SQL:
            self.seen = await _keys(self._conn)
            raise _StopAfterKeys
        return done


async def test_an_erasure_page_deletes_the_keys_in_its_transaction(
    conn: Any, erase: Callable[..., Awaitable[None]]
) -> None:
    await _seal(conn)
    before = await _keys(conn)
    stopping = _StopsAfterKeys(conn)
    with pytest.raises(_StopAfterKeys):
        await erase(["n"], None, on=stopping)
    # Gone inside the page's transaction, back with its rollback.
    assert stopping.seen == set()
    assert await _keys(conn) == before
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_current") == 4


async def _commit(conn: Any, row: dict[str, Any]) -> None:
    from server.memory.store.pg_publish import audit_row_for

    # The fixture's revisions took seqs 1 to 4.
    await conn.execute(
        "INSERT INTO loom.scope_generations (org, scope, generation) VALUES ('o', 'n', 4) "
        "ON CONFLICT DO NOTHING"
    )
    await pg_memory.commit_versions(
        [row], [audit_row_for(row, request_id="", writer="")], writer="human:test", rules={}
    )


async def test_a_commit_stores_its_rows_sealed_under_a_key_postgres_made(conn: Any) -> None:
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None
    await _commit(conn, {**head, "value": "the written value", "version": 4})
    stored = await conn.fetch(
        "SELECT row FROM loom.memory_current WHERE memory_id = $1 UNION ALL "
        "SELECT payload->'row' FROM loom.memory_journal WHERE memory_id = $1 AND seq > 4",
        MEMORY_ID,
    )
    assert len(stored) == 2
    assert all(SEALED in r["row"] and "value" not in r["row"] for r in stored)
    key = await conn.fetchval("SELECT key FROM loom.content_keys WHERE key_id = $1", MEMORY_ID)
    assert len(key) == 32
    written = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert written is not None and written["value"] == "the written value"
    # The memory's next commit seals under the same key.
    await _commit(conn, {**written, "value": "written again", "version": 5})
    assert await _keys(conn) == {("n", MEMORY_ID)}


async def _pages_holding(admin: Any, table: str, needle: bytes) -> int:
    """How many heap pages of `table`, or of its partitions, hold `needle`, live or in a
    dead row (pageinspect, which a superuser reads)."""
    await admin.execute("CREATE EXTENSION IF NOT EXISTS pageinspect")
    leaves = [table]
    kind = await admin.fetchval(
        "SELECT relkind::text FROM pg_class WHERE oid = $1::regclass", table
    )
    if kind == "p":
        found = await admin.fetch(
            "SELECT relid::regclass::text AS leaf FROM pg_partition_tree($1::regclass) "
            "WHERE isleaf",
            table,
        )
        leaves = [r["leaf"] for r in found]
    pages = 0
    for leaf in leaves:
        pages += await admin.fetchval(
            "SELECT count(*) FROM generate_series(0, pg_relation_size($1::regclass) "
            "/ current_setting('block_size')::int - 1) AS b "
            "WHERE position($2::bytea IN get_raw_page($1::text, b::int)) > 0",
            leaf,
            needle,
        )
    return pages


@pytest.fixture
async def admin(dsn: str) -> AsyncIterator[Any]:
    """A superuser's session on the test's database, which its role owns."""
    import asyncpg

    from tests.integration._pg_database import with_database

    name = dsn.rsplit("/", 1)[-1]
    session = await asyncpg.connect(with_database(os.environ["LOOM_PG_DSN"], name))
    try:
        yield session
    finally:
        await session.close()


@pytest.fixture
async def repacking(admin: Any, dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """`pg_repack` against the test's database as its owner, which is no superuser, with
    the grants postgres.md names, and the rewrite's session on it."""
    import asyncpg

    from server.settings import settings

    role = await admin.fetchval(
        "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = current_database()"
    )
    await admin.execute("CREATE EXTENSION IF NOT EXISTS pg_repack")
    await admin.execute(f'GRANT USAGE, CREATE ON SCHEMA repack TO "{role}"')
    await admin.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA repack TO "{role}"')
    monkeypatch.setattr(settings, "pg_dsn", dsn)

    @contextlib.asynccontextmanager
    async def dedicated(**_kw: Any) -> AsyncIterator[Any]:
        session = await asyncpg.connect(dsn)
        try:
            yield session
        finally:
            await session.close()

    monkeypatch.setattr(pg, "dedicated", dedicated)


async def _key_partition(conn: Any) -> tuple[str, int]:
    """The test org's key partition and its oid."""
    from server.core import key_rewrite

    part = f"loom.content_keys_{await conn.fetchval(key_rewrite._PARTITION, 'o')}"
    return part, await conn.fetchval("SELECT $1::regclass::oid", part)


async def _counts(conn: Any) -> tuple[int, int]:
    """The test org's key partition's count of key deletes, and the count its last finished
    rewrite covered."""
    from server.core import key_rewrite

    _, deletes, covered = await conn.fetchrow(key_rewrite._COUNTS, "o")
    return deletes, covered


async def test_after_an_erasure_and_its_rewrite_no_page_holds_the_key(
    conn: Any,
    admin: Any,
    repacking: None,
    erase: Callable[..., Awaitable[None]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import key_rewrite
    from server.erasure.store import mutations, pg_ledger

    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None
    await _commit(conn, {**head, "value": "the written value", "version": 4})
    key = bytes(
        await conn.fetchval("SELECT key FROM loom.content_keys WHERE key_id = $1", MEMORY_ID)
    )
    part, _ = await _key_partition(conn)
    monkeypatch.setattr(pg, "fetchval", conn.fetchval)
    sagas = {}
    for scope in ("empty", "n"):
        sagas[scope] = str(uuid.uuid4())
        await conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
            "VALUES ('o', $1, 'namespace', $2, now())",
            uuid.UUID(sagas[scope]),
            scope,
        )
        with mutations.saga_scope(sagas[scope]):
            await erase([scope], None)
    # The saga whose page deleted a key is marked in that page's transaction; one with no
    # ledger row counts as having deleted one.
    assert not await pg_ledger.keys_deleted("o", sagas["empty"])
    assert await pg_ledger.keys_deleted("o", sagas["n"])
    assert await pg_ledger.keys_deleted("o", str(uuid.uuid4()))
    assert await _keys(conn) == set()
    # Deleted, the key is still in the partition's dead row, and the page counted its
    # delete: a decision purge of the key rewrites the partition before its edges.
    assert await _pages_holding(admin, part, key) == 1
    assert await _counts(conn) == (1, 0)
    await key_rewrite.rewrite("o")
    assert await _pages_holding(admin, part, key) == 0
    assert await _counts(conn) == (1, 1)
    # The rewrite read the count after the page's delete: a later ask, such as the saga's
    # own step after another erasure's rewrite, runs no pg_repack.
    swapped = await conn.fetchval(key_rewrite._FILENODE, part)
    await key_rewrite.rewrite("o")
    assert await conn.fetchval(key_rewrite._FILENODE, part) == swapped


async def test_a_decision_purge_owes_a_rewrite_until_one_begins_after_its_delete(
    conn: Any, dsn: str, repacking: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The decision purge's delete of a key counts on the key's partition in its
    transaction; a rewrite that began after that commit covers it, even while a transaction
    that began before the purge is still open, and a purge that deleted no key counts
    nothing."""
    import asyncpg

    from server.core import key_rewrite

    @contextlib.asynccontextmanager
    async def dedicated(**_kw: Any) -> AsyncIterator[Any]:
        session = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(session)
            yield session
        finally:
            await session.close()

    async def no_wait(_leases: list[float]) -> None:
        return None

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "fetchval", conn.fetchval)
    monkeypatch.setattr(pg, "wait_out", no_wait)
    await _seal(conn)
    identity = ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
    rows = [dict(zip(identity, OTHER, strict=True))]

    async def purge() -> None:
        await pg_memory.delete_pg_memory_keys("o", [("n", str(OTHER_ID))], rows=rows)

    # Another partition's pg_repack copy, its transaction open from before the purge until
    # after the rewrite: pg_repack does not wait for it, and the count does not either.
    other = await asyncpg.connect(dsn, server_settings={"application_name": "pg_repack"})
    copy = other.transaction()
    await copy.start()
    try:
        await other.fetchval("SELECT pg_current_xact_id()")
        assert await _counts(conn) == (0, 0)
        await purge()
        assert ("n", OTHER_ID) not in await _keys(conn)
        assert await _counts(conn) == (1, 0)
        await key_rewrite.rewrite("o")
        assert await _counts(conn) == (1, 1)
        await purge()
        assert await _counts(conn) == (1, 1)
    finally:
        await copy.rollback()
        await other.close()


async def _activity(admin: Any, where: str) -> bool:
    """Whether a session matches `where` now: pg_stat_activity is read once a transaction
    unless its snapshot is cleared."""
    await admin.execute("SELECT pg_stat_clear_snapshot()")
    return bool(await admin.fetchval(f"SELECT count(*) FROM pg_stat_activity WHERE {where}"))


async def _repack_running(admin: Any) -> bool:
    return await _activity(admin, "application_name = 'pg_repack'")


async def _left_on(admin: Any, part: str, oid: int) -> list[str]:
    """What a pg_repack of `part` made that is still there."""
    return [
        r["what"]
        for r in await admin.fetch(
            "SELECT tgname::text AS what FROM pg_trigger WHERE tgrelid = $1::regclass "
            "AND tgname = 'repack_trigger' UNION ALL SELECT relname::text FROM pg_class "
            "WHERE relnamespace = 'repack'::regnamespace AND relname IN ($2, $3)",
            part,
            f"log_{oid}",
            f"table_{oid}",
        )
    ]


async def _until(check: Callable[[], Awaitable[bool]]) -> None:
    for _ in range(300):
        if await check():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("never happened")


async def test_two_rewrites_of_one_partition_both_finish(
    conn: Any, admin: Any, repacking: None, caplog: pytest.LogCaptureFixture
) -> None:
    """The second caller asks before the first's pg_repack takes its snapshot. Waiting in
    pg_advisory_lock it would hold a transaction open, which that pg_repack waits for
    before its swap while its caller holds the lock: neither would finish."""
    from server.core import key_rewrite

    caplog.set_level(logging.INFO, logger=key_rewrite.__name__)
    part, _ = await _key_partition(conn)
    await key_rewrite.count_delete(conn, "o")
    async with admin.transaction():
        # pg_repack tries its first lock again and again while this holds the partition.
        await admin.execute(f"SELECT count(*) FROM {part}")
        first = asyncio.ensure_future(key_rewrite.rewrite("o"))
        await _until(lambda: _repack_running(admin))
        await key_rewrite.count_delete(conn, "o")
        second = asyncio.ensure_future(key_rewrite.rewrite("o"))
        await _until(lambda: _asks_for_the_partition(admin))
    # It takes the lock now, then its snapshot, with the second caller in it.
    await asyncio.wait_for(asyncio.gather(first, second), 60)
    # The second owes a delete counted after the first read the count, so it ran a rewrite
    # of its own.
    assert sum("rewritten" in r.getMessage() for r in caplog.records) == 2
    assert await _counts(conn) == (2, 2)


async def _asks_for_the_partition(admin: Any) -> bool:
    """A caller has asked for the partition's lock and not got it."""
    return await _activity(admin, "query LIKE '%advisory_lock($1, $2)'")


async def test_a_cut_off_rewrite_interrupts_its_pg_repack_which_leaves_nothing(
    conn: Any, admin: Any, repacking: None
) -> None:
    from server.core import key_rewrite

    part, oid = await _key_partition(conn)
    await key_rewrite.count_delete(conn, "o")
    # An open transaction keeps pg_repack waiting after its copy, its trigger in place.
    async with admin.transaction():
        await admin.execute("SELECT txid_current()")
        run = asyncio.ensure_future(key_rewrite.rewrite("o"))
        await _until(lambda: _has_trigger(admin, part))
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        assert not await _repack_running(admin)
        assert await _left_on(admin, part, oid) == []


async def _has_trigger(admin: Any, part: str) -> bool:
    return bool(
        await admin.fetchval(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid = $1::regclass "
            "AND tgname = 'repack_trigger'",
            part,
        )
    )


async def test_a_rewrite_drops_what_a_killed_pg_repack_left(
    conn: Any, admin: Any, dsn: str, repacking: None
) -> None:
    """A pg_repack killed outright leaves its trigger, copy and log tables, which keep
    every key they took, and every later pg_repack exits 0 beside them, changing nothing."""
    import shutil
    import signal

    from server.core import key_rewrite

    part, oid = await _key_partition(conn)
    async with admin.transaction():
        await admin.execute("SELECT txid_current()")
        proc = await asyncio.create_subprocess_exec(
            shutil.which("pg_repack") or "pg_repack",
            "--no-superuser-check",
            "--no-order",
            f"--table={part}",
            env={**os.environ, "PGDATABASE": dsn},
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await _until(lambda: _has_trigger(admin, part))
        proc.send_signal(signal.SIGKILL)
        await proc.wait()
    await _until(lambda: _not(_repack_running(admin)))
    assert sorted(await _left_on(admin, part, oid)) == [
        f"log_{oid}",
        "repack_trigger",
        f"table_{oid}",
    ]
    before = await conn.fetchval("SELECT pg_relation_filenode($1::regclass)", part)
    await key_rewrite.count_delete(conn, "o")
    await key_rewrite.rewrite("o")
    assert await _left_on(admin, part, oid) == []
    assert await conn.fetchval("SELECT pg_relation_filenode($1::regclass)", part) != before


async def _not(check: Awaitable[bool]) -> bool:
    return not await check


async def test_a_rewrite_that_cannot_lock_the_partition_gives_up_within_seconds(
    conn: Any, admin: Any, repacking: None
) -> None:
    """Every memory read in the cell queues behind pg_repack's lock request: a session that
    holds the partition makes each run give up after its --wait-timeout and exit 0, and
    the rewrite fail after its last run, not after minutes."""
    from server.core import key_rewrite

    part, oid = await _key_partition(conn)
    await key_rewrite.count_delete(conn, "o")
    async with admin.transaction():
        await admin.execute(f"SELECT count(*) FROM {part}")
        began = asyncio.get_running_loop().time()
        with pytest.raises(
            RuntimeError, match="not rewritten in 3 tries: pg_repack could not lock the table"
        ):
            await key_rewrite.rewrite("o")
        assert asyncio.get_running_loop().time() - began < 30
    assert await _left_on(admin, part, oid) == []
    assert await _counts(conn) == (1, 0)


async def test_a_run_that_cannot_swap_exits_1_and_the_next_try_drops_what_it_left(
    conn: Any, admin: Any, repacking: None
) -> None:
    """A key read open when pg_repack comes to swap the files in keeps it from the lock:
    it asks three times (the swap, its cleanup, its exit), then exits 1 with its trigger
    and tables on the partition. Once the read ends, the rewrite drops them, and its next
    run rewrites the partition."""
    from server.core import key_rewrite

    part, oid = await _key_partition(conn)
    await key_rewrite.count_delete(conn, "o")
    before = await conn.fetchval(key_rewrite._FILENODE, part)
    # An older transaction keeps pg_repack waiting before its swap, after its copy.
    older = conn.transaction()
    await older.start()
    await conn.execute("SELECT txid_current()")
    run = asyncio.ensure_future(key_rewrite.rewrite("o"))
    # Its copy is committed, so the transactions it waits for were listed before the read
    # below began.
    await _until(lambda: _has_copy(admin, oid))
    async with admin.transaction():
        await admin.execute(f"SELECT count(*) FROM {part}")
        await older.commit()
        await _until(lambda: _not(_repack_running(admin)))
        assert sorted(await _left_on(admin, part, oid)) == [
            f"log_{oid}",
            "repack_trigger",
            f"table_{oid}",
        ]
        assert not run.done()
    await asyncio.wait_for(run, 60)
    assert await _left_on(admin, part, oid) == []
    assert await conn.fetchval(key_rewrite._FILENODE, part) != before
    assert await _counts(conn) == (1, 1)


async def test_a_run_that_cannot_drop_the_old_file_has_rewritten_the_partition(
    conn: Any, dsn: str, admin: Any, repacking: None, caplog: pytest.LogCaptureFixture
) -> None:
    """A session queued behind the swap gets the partition as the swap commits, as key reads
    do. Open through pg_repack's drop, its cleanup and its exit, it makes the run exit 1
    with its log and copy tables left, the copy holding the old file. The new file shows
    the rewrite ran: the swap dropped the trigger, so the rewrite drops them while the
    session still holds the partition, and runs no other pg_repack."""
    import asyncpg

    from server.core import key_rewrite

    caplog.set_level(logging.WARNING, logger=key_rewrite.__name__)
    part, oid = await _key_partition(conn)
    await key_rewrite.count_delete(conn, "o")
    before = await conn.fetchval(key_rewrite._FILENODE, part)
    # An older transaction keeps pg_repack waiting before its swap, after its copy.
    older = conn.transaction()
    await older.start()
    await conn.execute("SELECT txid_current()")
    run = asyncio.ensure_future(key_rewrite.rewrite("o"))
    await _until(lambda: _has_copy(admin, oid))
    reader = await asyncpg.connect(dsn)
    try:
        held = reader.transaction()
        await held.start()
        # SHARE waits on the lock pg_repack holds from its start to its swap, so it is
        # granted when the swap commits, before the drop asks.
        queued = asyncio.ensure_future(reader.execute(f"LOCK TABLE {part} IN SHARE MODE"))
        await _until(
            lambda: _activity(admin, "wait_event_type = 'Lock' AND query LIKE '%IN SHARE MODE'")
        )
        await older.commit()
        await asyncio.wait_for(queued, 30)
        await _until(lambda: _not(_repack_running(admin)))
        swapped = await conn.fetchval(key_rewrite._FILENODE, part)
        assert swapped != before
        await asyncio.wait_for(run, 30)
        assert any("dropped what a failed" in r.getMessage() for r in caplog.records)
        assert await _left_on(admin, part, oid) == []
        assert await conn.fetchval(key_rewrite._FILENODE, part) == swapped
        assert await _counts(conn) == (1, 1)
        await held.commit()
    finally:
        await reader.close()


async def _has_copy(admin: Any, oid: int) -> bool:
    return bool(await admin.fetchval("SELECT to_regclass($1) IS NOT NULL", f"repack.table_{oid}"))


def _canonical(answer: Any) -> str:
    return json.dumps(answer, sort_keys=True, default=str)


async def test_the_boot_seals_the_plain_rows_once_and_rewrites_their_tables(
    conn: Any, admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The heads, the journal's rows and a shared head copied from ClickHouse, all plain:
    each reader's answer is the same once they are sealed, and no page of the three tables
    holds a plain row."""
    from server.memory.app import content_seal
    from server.memory.store import pg_content_keys, pg_shared

    @contextlib.asynccontextmanager
    async def session() -> AsyncIterator[Any]:
        yield conn

    readers = {
        **_READERS,
        "shared definitions": lambda c: pg_shared.definitions("o", "n", 10, conn=c),
    }

    async def answers() -> dict[str, Any]:
        # The rewrite moves the rows: a list read without an order is compared as a set.
        got = {name: await read(conn) for name, read in readers.items()}
        return {n: sorted(a, key=_canonical) if isinstance(a, list) else a for n, a in got.items()}

    await conn.execute(
        "INSERT INTO loom.shared_current (org, namespace, memory_key, memory_id, version, "
        "content_sha256, row, actor, source_class, updated_at) VALUES ('o', 'n', "
        "'definition/term', $1, 1, '', $2, 'process:boot-copy', 'imported', now())",
        uuid.uuid4(),
        {
            "memory_type": "definition",
            "value": json.dumps({"term": "value of k", "aliases": []}),
            "promoted_from": [],
        },
    )
    monkeypatch.setattr(pg, "migration_session", session)
    plain = await answers()
    assert plain["shared definitions"][0]["term"] == "value of k"
    tables = [f"loom.{t.table}" for t in pg_content_keys.STORED]
    for table in tables:
        assert await _pages_holding(admin, table, b"value of k") >= 1
    assert await content_seal.seal_at_boot() == 9
    for t in pg_content_keys.STORED:
        still_plain = f"SELECT count(*) FROM loom.{t.table} WHERE NOT {t.row} ? '{SEALED}'"
        assert await conn.fetchval(still_plain) == 0
    assert await answers() == plain
    # VACUUM FULL left no page of the plain rows.
    for table in tables:
        assert await _pages_holding(admin, table, b"value of k") == 0
    # Marked: the next boot seals nothing, a plain row included.
    await _memory(conn, ("o", "n", "a", "u1", "s1", "late"), uuid.uuid4(), seq=5)
    assert await content_seal.seal_at_boot() == 0


async def test_the_boot_check_reads_the_extension_the_role_may_use(
    admin: Any, conn: Any, dsn: str, repacking: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import key_rewrite

    monkeypatch.setattr(key_rewrite, "_unusable", "")  # restored after the test
    assert await key_rewrite.check_pg_repack() == ""
    role = dsn.rsplit("/", 1)[-1]
    await admin.execute(f'REVOKE USAGE ON SCHEMA repack FROM "{role}"')
    assert "(InsufficientPrivilegeError)" in await key_rewrite.check_pg_repack()
