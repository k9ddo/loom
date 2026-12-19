"""Complete-row writes for operator configuration and resumable rebuilds.

Only ciphertext enters this repository. Admission, writer serialization and
activation policy belong to the app layer; this store is not a CAS primitive.
Under the Postgres authority the table is in Postgres (`pg_provider_configuration`).
"""

from typing import Any

from server.core import mode_steps, pg
from server.core.repo_base import _CHClient, _default_client
from server.insights.store import pg_provider_configuration

TABLE = "loom.provider_configuration"
_COLUMNS = (
    "config_id",
    "parent_id",
    "state",
    "envelope",
    "progress",
    "error_code",
    "created_at",
    "version",
)


async def configurations(*, ch: _CHClient | None = None) -> list[dict[str, Any]]:
    """Return live row versions, newest first, for activation/recovery policy."""
    if pg.enabled():
        return await pg_provider_configuration.rows()
    client = ch or _default_client()
    return await client.query_all(
        "SELECT config_id, parent_id, state, envelope, progress, error_code, created_at, version "
        f"FROM {TABLE} FINAL ORDER BY version DESC"
    )


async def clickhouse_configurations(ch: _CHClient) -> list[dict[str, Any]]:
    """`configurations` from the ClickHouse table under Postgres too: while the upgrade's
    copy has not passed, these are the saved configurations (`boot.held_configurations`).
    The migration fence admits the files on them and copies them only once it does
    (`boot._admit`), and the early embedder check and `loom doctor` read them too."""
    return await ch.query_all(
        "SELECT config_id, parent_id, state, envelope, progress, error_code, created_at, version "
        f"FROM {TABLE} FINAL ORDER BY version DESC"
    )


async def generation() -> int | None:
    """The `providers` generation, which every stored write moves; None under
    ClickHouse-only, which keeps none."""
    if pg.enabled():
        return await pg_provider_configuration.generation()
    return None


async def write_configuration(row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    """Require the entire persisted row on every transition (RMT invariant)."""
    if set(row) != set(_COLUMNS):
        raise ValueError("provider configuration writes must carry every persisted column")
    if pg.enabled():
        await pg_provider_configuration.write(row)
        return
    client = ch or _default_client()
    await client.insert(TABLE, [row])


_COPY_PAGE = 100  # not a setting: one read and one transaction of a step run once


def copy_step(ch: Any) -> mode_steps.Step:
    """Under the Postgres authority, the upgrade's one-time step that copies every row into
    the Postgres table a page at a time in `config_id` order, leaving a row already copied
    as it is (`pg_provider_configuration.copy_rows`). The rows have no org, so no erasure
    reaches them and no saga's scope is left out; the ClickHouse table is left as it was,
    read by nothing under Postgres once the step passed."""

    async def page(after: Any) -> mode_steps.Page:
        params: dict[str, Any] = {"n": _COPY_PAGE}
        where = ""
        if after is not None:
            params["after"] = after
            where = "WHERE config_id > {after:UUID} "
        found = await ch.query_all(
            "SELECT config_id, parent_id, state, envelope, progress, error_code, created_at, "
            f"version FROM {TABLE} FINAL {where}"
            "ORDER BY config_id LIMIT {n:UInt32}",
            params=params,
        )
        if not found:
            return mode_steps.Page(None, None)

        async def insert(conn: Any) -> int:
            return await pg_provider_configuration.copy_rows(conn, found)

        last = str(found[-1]["config_id"]) if len(found) == _COPY_PAGE else None
        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)
