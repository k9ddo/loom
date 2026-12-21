"""Shared ClickHouse-client seam for the repository layer.

Every repository talks to ClickHouse through this minimal structural
protocol rather than the concrete `server.core.ch.CHClient`. That keeps each
repo decoupled from the client class and makes mocking trivial in unit
tests — pass any object with these four methods.

`_default_client()` is the production binding: the process-wide async
client from `server.core.ch`. Repos take `ch: _CHClient | None = None` and fall
back to it, so tests inject a fake and production gets the real one.
"""

from __future__ import annotations

import asyncio
from collections.abc import Set as AbstractSet
from typing import Any, Protocol

from clickhouse_connect.driver.external import ExternalData

from server.core.ch_params import chunks


class _CHClient(Protocol):
    async def query_one(
        self,
        sql: str,
        params: dict[str, Any] | None = ...,
    ) -> dict[str, Any] | None: ...
    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = ...,
        *,
        settings: dict[str, Any] | None = ...,
        external_data: ExternalData | None = ...,
    ) -> list[dict[str, Any]]: ...
    async def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = ...,
        *,
        settings: dict[str, Any] | None = ...,
        external_data: ExternalData | None = ...,
        form_params: bool = ...,
        dedup: bool = ...,
    ) -> int: ...
    async def insert(
        self,
        table: str,
        rows: list[dict[str, Any]],
        settings: dict[str, Any] | None = ...,
        *,
        required_columns: AbstractSet[str] = ...,
    ) -> None: ...


class _Reads(Protocol):
    # read-only, so a search-side client with no `command` or `insert` fits too
    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = ...,
    ) -> list[dict[str, Any]]: ...


def _default_client() -> _CHClient:
    from server.core.ch import get_client

    return get_client()


async def query_all_sliced(
    ch: _Reads,
    sql: str,
    params: dict[str, Any],
    key: str,
    *,
    concurrency: int = 1,
    ceiling: int | None = None,
) -> list[dict[str, Any]]:
    """`query_all` with the list `params[key]` bound a slice at a time: every slice's
    rows, in slice order. Up to `concurrency` slices are read at once; the first slice
    that fails stops the others and its error is raised as it is. An empty list sends no
    statement and reads no row. With `ceiling`, for a read that needs every row, the
    statement's `{lim:UInt32}` is bound to `ceiling + 1` and a slice answering more than
    `ceiling` rows raises, so a runaway slice fails instead of loading whole."""
    bound = {} if ceiling is None else {"lim": ceiling + 1}

    async def read(part: list[Any]) -> list[dict[str, Any]]:
        rows = await ch.query_all(sql, params | bound | {key: part})
        if ceiling is not None and len(rows) > ceiling:
            raise RuntimeError(f"a slice of {key} answered more than {ceiling} rows")
        return rows

    if concurrency <= 1:
        out: list[dict[str, Any]] = []
        for part in chunks(params[key]):
            out += await read(part)
        return out
    gate = asyncio.Semaphore(concurrency)

    async def gated(part: list[Any]) -> list[dict[str, Any]]:
        async with gate:
            return await read(part)

    try:
        async with asyncio.TaskGroup() as tg:
            reads = [tg.create_task(gated(part)) for part in chunks(params[key])]
    except ExceptionGroup as eg:
        raise eg.exceptions[0] from None
    return [row for done in reads for row in done.result()]
