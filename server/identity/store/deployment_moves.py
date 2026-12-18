"""The reads `deployment.status` makes of the deployment's stores: the moves its ClickHouse
records (`loom.deployment_moves`, written by `loom deployment move`), and each store's
server version."""

from __future__ import annotations

from typing import Any

from server.core import pg
from server.core.repo_base import _CHClient, _default_client

MOVE_COLUMNS = (
    "move_id",
    "role",
    "source",
    "target",
    "from_shape",
    "to_shape",
    "state",
    "started_at",
    "updated_at",
    "actor",
)


async def recent(limit: int, *, ch: _CHClient | None = None) -> list[dict[str, Any]]:
    """The moves this ClickHouse took part in, the latest first: one row per move and
    role. The `source` and `target` the move wrote name no password."""
    ch = ch or _default_client()
    rows: list[dict[str, Any]] = await ch.query_all(
        f"SELECT {', '.join(MOVE_COLUMNS)} FROM loom.deployment_moves FINAL "
        "ORDER BY updated_at DESC, move_id, role LIMIT {limit:UInt32}",
        params={"limit": limit},
    )
    return rows


async def clickhouse_version(*, ch: _CHClient | None = None) -> str:
    ch = ch or _default_client()
    row = await ch.query_one("SELECT version() AS version")
    return str(row["version"]) if row else ""


async def postgres_version() -> str:
    return str(await pg.fetchval("SHOW server_version") or "")
