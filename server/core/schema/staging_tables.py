"""Staging copies of a Loom table, which a restore and a deployment move fill and then
attach to the table: an attach fires no materialized view, so a copied row is not copied
again into a table the copy also carries (`memory_versions` would hold every version
twice), and the target's views keep running for its own writes.

`dev/restore_loom.py` stages each dumped file this way, and `loom deployment move` each
source partition (`server/cli/move_ch.py`)."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from server.core.schema.vector_codec_ddl import CODEC_SETTINGS_SQL, CodecSettings

# A table's CREATE head, up to its column list.
_CREATE_HEAD = re.compile(r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?\S+?\s*(?=\()", re.I)
# A replicated engine and its Keeper path and replica name, when written out.
REPLICATED = re.compile(
    r"\bReplicated(\w*MergeTree)\(\s*(?:'(?:[^'\\]|\\.)*'\s*,\s*'(?:[^'\\]|\\.)*'\s*,?\s*)?"
)

NO_CODEC = (
    "need the Quantized codec, which this user cannot have on here "
    "(enable_quantized_codec absent, or held at 0)"
)


def staging_engine_ddl(create_query: str, staging: str) -> str | None:
    """The table's CREATE statement for `staging` with its replicated engine made
    local, or None when the engine is not replicated. A copy would register a
    second table at the same Keeper path (REPLICA_ALREADY_EXISTS); the staging
    table is filled and drained on this server only, and its parts attach to the
    replicated table, which replicates them."""
    if not REPLICATED.search(create_query):
        return None
    head, n = _CREATE_HEAD.subn(f"CREATE TABLE {staging} ", create_query, 1)
    if n != 1:
        return None
    return REPLICATED.sub(lambda m: f"{m.group(1)}(", head, 1)


def codec_settings(client: Any) -> CodecSettings:
    """How the target takes the codec settings, read before any is sent."""
    return CodecSettings.from_rows(client.query(CODEC_SETTINGS_SQL).result_rows)


def create_statement(ddl: str, codec: Callable[[], CodecSettings]) -> tuple[str, dict[str, int]]:
    """`ddl` as the target can run it, and the settings it is sent with
    (`CodecSettings.statement`, ClickHouse 26.8+): a general codec after
    Quantized is dropped where the target refuses it. `codec` is asked only for a
    coded table; a target table coded already, where the codec can no longer be
    on, fails its staging copy here."""
    if "Quantized(" not in ddl:
        return ddl, {}
    settings = codec()
    if not settings.codec:
        raise RuntimeError(f"a coded vector table and its staging copy {NO_CODEC}")
    return settings.statement(ddl)


def staging_ddl(
    client: Any, database: str, table: str, staging: str, codec: Callable[[], CodecSettings]
) -> tuple[str, dict[str, int]]:
    """The statement that creates `table`'s staging copy, and its settings (an
    `AS` copy carries the source's codecs). A Replicated database names each
    table's Keeper path itself, so a copy there is safe as it is."""
    row = client.query(
        "SELECT d.engine, t.create_table_query FROM system.tables AS t "
        "JOIN system.databases AS d ON d.name = t.database "
        "WHERE t.database = {db:String} AND t.name = {t:String}",
        parameters={"db": database, "t": table},
    ).result_rows
    source = str(row[0][1]) if row else ""
    if row and row[0][0] != "Replicated":
        local = staging_engine_ddl(source, staging)
        if local is not None:
            return create_statement(local, codec)
    return f"CREATE TABLE {staging} AS `{database}`.`{table}`", create_statement(source, codec)[1]
