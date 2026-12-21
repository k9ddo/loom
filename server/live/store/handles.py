"""The pages of cut live results (`loom.live_handles`).

Every read here decides what a caller is served, so each is a decision statement, and a
page read never serves a row past its expiry: only `head` reads an expired handle's first
page, within the grace the TTL keeps it, for the call that makes it again. A handle's
pages are read right after the request that stored them, often on another replica of the
pool, so `pages`, `page_rows` and `head` read with sequential consistency, as
`ch.own_write_reads` explains.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Final

from server.core.ch import decision_reads, decision_settings, sequential_reads
from server.core.repo_base import _CHClient, _default_client

TABLE: Final = "loom.live_handles"

# Only the principal that stored the handle reads a row, so another caller's id loads
# nothing, and no read serves a row past its expiry.
_OWNED: Final = (
    "org = {org:String} AND handle_id = {id:String} AND principal = {principal:String}"
    " AND expires_at > now64(3)"
)
# Page 0 is read for its header whatever the window, the columns from it alone, and no
# page's rows: a reader asks the process for a page's bytes before it reads them
# (`_ROWS`). Each page holds at least one row, so the window's rows span at most
# `end - offset` pages, and page 0 is one more.
_IN_WINDOW: Final = "first_row < {end:UInt64} AND first_row + row_count > {offset:UInt64}"
_PAGES: Final = f"""
SELECT namespace, page, principal, audience, op_address,
       if(page = 0, columns, '') AS page_columns, ({_IN_WINDOW}) AS in_window,
       first_row, row_count, bytes, rows_total, total_exact, expires_at
FROM {TABLE}
WHERE {_OWNED} AND (page = 0 OR ({_IN_WINDOW}))
ORDER BY page
LIMIT {{pages:UInt32}}
"""

_ROWS: Final = f"""
SELECT rows
FROM {TABLE}
WHERE {_OWNED} AND page IN {{pages:Array(UInt32)}}
ORDER BY page
"""

_HEAD: Final = f"""
SELECT namespace, principal, audience, call
FROM {TABLE}
WHERE org = {{org:String}} AND handle_id = {{id:String}} AND page = 0
  AND expires_at > now64(3) - toIntervalSecond({{grace_s:UInt32}})
LIMIT 1
"""

_ORG_BYTES: Final = f"""
SELECT sum(bytes) AS b
FROM {TABLE}
WHERE org = {{org:String}} AND expires_at > now64(3)
"""


async def insert_pages(
    rows: Sequence[dict[str, Any]], token: str, *, ch: _CHClient | None = None
) -> None:
    """Store the pages of a request's handles in one synchronous insert, which every
    sequentially consistent read sees once it returns; `token` dedupes a resent insert."""
    await (ch or _default_client()).insert(
        TABLE,
        list(rows),
        settings={"async_insert": 0, "insert_deduplication_token": token},
    )


async def pages(
    org: str,
    handle_id: str,
    principal: str,
    offset: int,
    end: int,
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Page 0 and the unexpired pages holding rows `[offset, end)` of a handle `principal`
    stored, in page order and without their rows: `page_columns` on page 0 alone, and
    `in_window` set on the pages holding the window."""
    with sequential_reads(), decision_reads():
        return await (ch or _default_client()).query_all(
            _PAGES,
            params={
                "org": org,
                "id": handle_id,
                "principal": principal,
                "offset": offset,
                "end": end,
                "pages": end - offset + 1,
            },
        )


async def page_rows(
    org: str,
    handle_id: str,
    principal: str,
    pages: Sequence[int],
    *,
    ch: _CHClient | None = None,
) -> list[str]:
    """The row JSON of `pages` of a handle `principal` stored, in page order; a page
    expired or erased since it was listed is missing."""
    with sequential_reads(), decision_reads():
        got = await (ch or _default_client()).query_all(
            _ROWS,
            params={"org": org, "id": handle_id, "principal": principal, "pages": list(pages)},
        )
    return [str(r["rows"]) for r in got]


async def head(
    org: str, handle_id: str, grace_s: int, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """A handle's page 0, expired up to `grace_s` seconds ago or not: who stored it and
    the call that made it. TTL drops whole parts, so a row can outlive the grace; it
    is not read past it."""
    with sequential_reads(), decision_reads():
        rows = await (ch or _default_client()).query_all(
            _HEAD, params={"org": org, "id": handle_id, "grace_s": grace_s}
        )
    return rows[0] if rows else None


async def org_bytes(org: str, *, ch: _CHClient | None = None) -> int:
    """Bytes of row JSON the org's unexpired handles hold."""
    rows = await (ch or _default_client()).query_all(
        _ORG_BYTES, params={"org": org}, settings=decision_settings()
    )
    return int(rows[0]["b"] or 0) if rows else 0
