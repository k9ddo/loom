"""The content keys a commit seals memory rows under, and the boot's seal of the rows stored
plain (storage-authority.md, "Content keys").

Postgres alone makes a key: a commit, of memory heads or of a shared head, inserts one,
with `gen_random_bytes`, for each memory it writes that has none, after it holds the
heads' locks, and reads the keys back in a second statement, which also sees a key
another commit inserted meanwhile. No process supplies a key's bytes or keeps them past
its transaction, so no stale copy can bring back a key an erasure deleted.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, NamedTuple
from uuid import UUID

from server.memory.domain.content_keys import SEALED, seal_row

# A memory's key: its (org, namespace, memory_id).
KeyRef = tuple[str, str, UUID]

_INSERT_KEYS = """
INSERT INTO loom.content_keys (org, namespace, key_id, key)
SELECT org, namespace, key_id, gen_random_bytes(32)
FROM unnest($1::text[], $2::text[], $3::uuid[]) AS m(org, namespace, key_id)
ORDER BY org COLLATE "C", namespace COLLATE "C", key_id
ON CONFLICT DO NOTHING
"""

_READ_KEYS = """
SELECT k.org, k.namespace, k.key_id, k.key
FROM unnest($1::text[], $2::text[], $3::uuid[]) AS m(org, namespace, key_id)
JOIN loom.content_keys k
  ON k.org = m.org AND k.namespace = m.namespace AND k.key_id = m.key_id
"""


def key_ref(row: Any) -> KeyRef:
    """The key of a memory row: its org, namespace and memory_id."""
    return (str(row["org"]), str(row["namespace"]), UUID(str(row["memory_id"])))


async def keys_for(conn: Any, refs: Iterable[KeyRef]) -> dict[KeyRef, bytes]:
    """The content key of each memory of `refs`, made by Postgres for one that has none,
    in the transaction `conn` holds. Its caller holds the heads' locks (a memory commit its
    namespaces' refusal locks too), so no erasure deletes a key meanwhile: one deletes a
    key only with the last row of its memory."""
    wanted = sorted(set(refs))
    if not wanted:
        return {}
    cols = [[r[0] for r in wanted], [r[1] for r in wanted], [r[2] for r in wanted]]
    await conn.execute(_INSERT_KEYS, *cols)
    keys = {
        (str(r["org"]), str(r["namespace"]), r["key_id"]): bytes(r["key"])
        for r in await conn.fetch(_READ_KEYS, *cols)
    }
    if len(keys) != len(wanted):
        raise RuntimeError("a content key the commit made is missing")
    return keys


async def sealed_rows(
    conn: Any, stored: Sequence[Any], rows: Sequence[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Each of `rows` (the stored form of `stored[i]`) sealed under its memory's key, made
    by Postgres for a memory that has none (`keys_for`)."""
    keys = await keys_for(conn, map(key_ref, stored))
    return [seal_row(row, keys[key_ref(s)]) for s, row in zip(stored, rows, strict=True)]


# ---- the boot's seal of the rows stored plain ------------------------------------------


class Stored(NamedTuple):
    """A table of the `loom` schema that holds memory rows: its name, its primary key's
    columns, each with its type, its stored row, and how an update writes the sealed row
    `s.row` back."""

    table: str
    key: tuple[tuple[str, str], ...]
    row: str = "row"
    write: str = "row = s.row"

    @property
    def names(self) -> tuple[str, ...]:
        """The primary key's columns."""
        return tuple(c for c, _ in self.key)


def _text(*names: str) -> tuple[tuple[str, str], ...]:
    return tuple((c, "text") for c in names)


# Every table a sealed memory row lives in: the heads, the journal and the shared heads.
STORED = (
    Stored(
        "memory_current",
        _text("org", "namespace", "agent", "user_id", "session_id", "memory_key"),
    ),
    Stored(
        "memory_journal",
        (*_text("org", "namespace"), ("seq", "bigint"), ("committed_at", "timestamptz")),
        row="payload->'row'",
        write="payload = jsonb_set(t.payload, '{row}', s.row)",
    ),
    Stored("shared_current", _text("org", "namespace", "memory_key")),
)


def _plain(t: Stored, after: tuple[Any, ...] | None) -> str:
    """The plain rows of `t` after `after` on its primary key (None: from its start), at
    most the last parameter many, locked in key order, as a commit locks heads."""
    names = ", ".join(t.names)
    places = ", ".join(f"${i + 1}" for i in range(len(t.key)))
    cursor = f"({names}) > ({places}) AND " if after is not None else ""
    limit = len(t.key) + 1 if after is not None else 1
    return (
        f"SELECT {names}, memory_id, {t.row} AS row FROM loom.{t.table} "
        f"WHERE {cursor}{t.row} IS NOT NULL AND NOT {t.row} ? '{SEALED}' "
        f"ORDER BY {names} LIMIT ${limit} FOR UPDATE"
    )


def _write_sealed(t: Stored) -> str:
    """The update of `t`'s rows to the sealed ones, bound as one array a key column and
    the rows last."""
    table, names = t.table, ", ".join(t.names)
    arrays = ", ".join(f"${i + 1}::{kind}[]" for i, (_, kind) in enumerate(t.key))
    return (
        f"UPDATE loom.{table} t SET {t.write} "
        f"FROM unnest({arrays}, ${len(t.key) + 1}::jsonb[]) AS s({names}, row) "
        f"WHERE ({', '.join(f't.{c}' for c in t.names)}) = "
        f"({', '.join(f's.{c}' for c in t.names)})"
    )


async def seal_plain_rows(
    conn: Any, t: Stored, after: tuple[Any, ...] | None, limit: int
) -> tuple[int, tuple[Any, ...] | None]:
    """Seal up to `limit` plain rows of `t` (one of `STORED`) after `after` on its primary
    key (None: from the first), in this transaction: how many, and the key of the last one
    (None when none was left)."""
    rows = await conn.fetch(_plain(t, after), *(after or ()), limit)
    if not rows:
        return 0, None
    sealed = await sealed_rows(conn, rows, [dict(r["row"]) for r in rows])
    await conn.execute(_write_sealed(t), *[[r[c] for r in rows] for c in t.names], sealed)
    return len(rows), tuple(rows[-1][c] for c in t.names)
