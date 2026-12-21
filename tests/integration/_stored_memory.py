"""Memory rows as Postgres stores them, read in SQL by a test and opened with their
content keys (storage-authority.md, "Content keys"). A commit stores a row's content
sealed, so `row->>'value'` reads NULL; a redacted row is stored plain."""

from __future__ import annotations

from typing import Any

from server.memory.domain.content_keys import key_sql, open_row


async def stored_rows(
    conn: Any, table: str, where: str, *args: Any, order: str = "seq"
) -> list[dict[str, Any]]:
    """Each row of `loom.{table}` (`memory_current` or `memory_journal`) that `where`
    selects, in `order`: its columns as stored, with `row` its stored row (the journal's
    payload row) opened. A journal row whose payload row was dropped keeps None."""
    records = await conn.fetch(
        f"SELECT t.*, {key_sql('t')} AS content_key FROM loom.{table} t "
        f"WHERE {where} ORDER BY {order}",
        *args,
    )
    out = []
    for record in records:
        found = dict(record)
        key = found.pop("content_key")
        if table == "memory_journal":
            found["row"] = found["payload"]["row"]
        if found["row"] is not None:
            found["row"] = open_row(found["row"], key)
        out.append(found)
    return out


async def stored_row(conn: Any, table: str, where: str, *args: Any) -> dict[str, Any]:
    """The row of the one row of `loom.{table}` that `where` selects, opened."""
    (found,) = await stored_rows(conn, table, where, *args)
    return dict(found["row"])
