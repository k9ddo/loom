"""The Loom version a deployment's stores are at against this build's: each store's
migration ledger read and classified (`server.identity.domain.deployment_versions`). A move
reads the deployment it moves, an absorb its source and this deployment, an export the
stores it reads, for the import to compare."""

from __future__ import annotations

from typing import Any

from server.core import ch_errors
from server.identity.domain.deployment_versions import Standing


def clickhouse_ledger(client: Any, database: str) -> list[str]:
    """The migration files a ClickHouse's ledger records."""
    rows = client.query(f"SELECT filename FROM `{database}`._migrations FINAL").result_rows
    return sorted(str(r[0]).rstrip("\x00") for r in rows)


async def postgres_ledger(conn: Any) -> list[str]:
    """The migration files a Postgres's ledger records."""
    rows = await conn.fetch("SELECT filename FROM loom.pg_migrations")
    return sorted(str(r["filename"]) for r in rows)


def standings(
    clickhouse: Any, database: str, pg_dsn: str = "", pg_password: str | None = None
) -> list[Standing]:
    """The ClickHouse at `clickhouse` (a client) and the Postgres at `pg_dsn`, if any,
    against this build; a store with no ledger reads as one with every file pending."""
    import asyncio

    from server.cli import move_pg

    try:
        ch = clickhouse_ledger(clickhouse, database)
    except Exception as e:  # a store without a ledger is at no version; else raised
        if ch_errors.error_code(e) not in (
            ch_errors.UNKNOWN_TABLE_CODE,
            ch_errors.UNKNOWN_DATABASE_CODE,
        ):
            raise
        ch = []
    out = [clickhouse_standing(ch)]
    if pg_dsn:

        async def read() -> list[str]:
            conn = await move_pg.connect(pg_dsn, password=pg_password)
            try:
                return await postgres_ledger(conn)
            finally:
                await conn.close()

        out.append(postgres_standing(asyncio.run(read())))
    return out


def clickhouse_standing(ledger: list[str]) -> Standing:
    from server.core.schema.status import compare, repo_baselines, repo_migrations

    got = compare(repo_migrations(), ledger, repo_baselines())
    return Standing("ClickHouse", tuple(got["pending"]), tuple(got["ledger_only"]))


def postgres_standing(ledger: list[str]) -> Standing:
    from server.core.schema.pg_migrate import migration_files
    from server.core.schema.status import compare

    got = compare([f.name for f in migration_files()], ledger)
    return Standing("Postgres", tuple(got["pending"]), tuple(got["ledger_only"]))
