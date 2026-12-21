"""The check that confirms a store outage before a background pass holds on it
(`server.knowledge.app.dependency_holds.down`): each store the deployment writes
answers a trivial statement."""

from __future__ import annotations

from server.core import pg
from server.core.repo_base import _CHClient, _default_client


async def answers(*, ch: _CHClient | None = None) -> bool:
    """Whether ClickHouse, and Postgres when it is the authority, answer `SELECT 1`."""
    row = await (ch or _default_client()).query_one("SELECT 1 AS one")
    if not (row and row.get("one") == 1):
        return False
    return not pg.enabled() or await pg.fetchval("SELECT 1") == 1
