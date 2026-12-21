"""Rows of the tables derived from one item, for the clickhouse-local tests of their
builders, erasure and purge: the tables and their views with merges off, so every
version stays; a typed insert of many rows in one statement, every version kept; and
row factories, the link and alias rows through the store's builders."""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any

from server.knowledge.domain.addresses import canonical
from server.knowledge.domain.item_links import (
    STATED_ASSERTER,
    AliasReason,
    Authority,
    Basis,
    DerivationCounts,
    ItemRef,
    LinkAssertion,
    Writer,
)
from server.knowledge.store import document_facets, link_audits
from server.knowledge.store.item_links import alias_row, derivation_row, link_row
from tests.unit.clickhouse_local import KeptCH, ddl, view
from tests.unit.schema_ddl import columns

ORG = "acme"
AT = datetime(2026, 12, 1, 12, 0)
EPOCH = "1970-01-01 00:00:00"
TABLES = (
    "item_links",
    "item_link_ends",
    "address_aliases",
    "address_alias_owners",
    "document_facets",
    "document_facet_items",
    "item_derivations",
    "link_audit_labels",
)
VIEWS = ("item_link_ends_mv", "address_alias_owners_mv", "document_facet_items_mv")
_MODIFIERS = re.compile(r"\s+(?:DEFAULT|MATERIALIZED|ALIAS|CODEC|COMMENT)\b.*", re.S)


def kept(path: Path, *setup: str) -> KeptCH:
    """A clickhouse-local database with the eight tables and three views, and `setup`.
    A setting, not `SYSTEM STOP MERGES`, which ends with its local process: a merge
    would fold a key's versions into its newest."""
    return KeptCH(
        path,
        *(ddl(t) for t in TABLES),
        *(view(v) for v in VIEWS),
        *(
            f"ALTER TABLE loom.{t} MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1"
            for t in TABLES
        ),
        *setup,
    )


def insert_sql(table: str, rows: list[dict[str, Any]]) -> str:
    """One insert of `rows`, all with the same columns, typed by the table's columns, so
    a map is a map; versions of one key in the block are kept as written."""
    types = columns(table.removeprefix("loom."))
    cols = list(rows[0])
    structure = ", ".join(f"{c} {_MODIFIERS.sub('', types[c])}" for c in cols).replace("'", "\\'")
    data = "\n".join(json.dumps(r, default=str) for r in rows)
    names = ", ".join(cols)
    return (
        f"INSERT INTO {table} ({names}) SETTINGS optimize_on_insert = 0 "
        f"SELECT {names} FROM format(JSONEachRow, '{structure}', $${data}$$)"
    )


async def insert(ch: KeptCH, table: str, rows: list[dict[str, Any]]) -> None:
    await ch.execute(insert_sql(table, rows))


def writer(user: str) -> Writer:
    return Writer(actor=f"human:{user}", source_class="derived", user_id=user)


def link(
    owner: str,
    to: str,
    *,
    ns: str = "pub",
    user: str = "ana",
    asserter: str = STATED_ASSERTER,
    relation: str = "mentions",
    version: int = 1,
    revision: int = 1,
    removed: bool = False,
) -> dict[str, Any]:
    """A version of the link `owner` states to `to`, from the owner's canonical address."""
    a = LinkAssertion(relation, canonical(owner), to, Basis.STATED, Authority.LEAD, asserter)
    return link_row(
        ItemRef(ORG, ns, owner, revision),
        a,
        writer(user),
        asserted_at=AT,
        version=version,
        removed_at=AT if removed else None,
    )


def alias(
    owner: str,
    alias_address: str,
    canonical_address: str,
    *,
    ns: str = "pub",
    user: str = "ana",
    version: int = 1,
    removed: bool = False,
) -> dict[str, Any]:
    return alias_row(
        ItemRef(ORG, ns, owner, 1),
        writer(user),
        alias_address=alias_address,
        canonical_address=canonical_address,
        reason=AliasReason.EXTERNAL_KEY,
        asserted_at=AT,
        version=version,
        removed_at=AT if removed else None,
    )


def facet(
    uri: str,
    field: str,
    value: str,
    *,
    ns: str = "pub",
    user: str = "ana",
    value_type: str = "keyword",
    version: int = 1,
    revision: int = 1,
    removed: bool = False,
) -> dict[str, Any]:
    row = {
        "org": ORG,
        "namespace": ns,
        "field": field,
        "value": value,
        "source_uri": uri,
        "value_type": value_type,
        "value_number": 0,
        "value_time": EPOCH,
        "value_version": [],
        "source_name": "",
        "rule_id": "r1",
        "revision": revision,
        "explain": "{}",
        "removed": int(removed),
        "removed_at": AT if removed else EPOCH,
        "agent": "-",
        "user_id": user,
        "session_id": "-",
        "actor": f"human:{user}",
        "source_class": "derived",
        "version": version,
    }
    assert tuple(row) == document_facets.COLUMNS
    return row


def derivation(
    uri: str,
    *,
    ns: str = "pub",
    user: str = "ana",
    revision: int = 1,
    state: str = "current",
    version: int = 1,
    source_name: str = "",
) -> dict[str, Any]:
    return derivation_row(
        ItemRef(ORG, ns, uri, revision, source_name),
        writer(user),
        content_sha256="ab" * 32,
        profile_version=1,
        profile_digest="d",
        state=state,  # type: ignore[arg-type]
        counts=DerivationCounts(links_written=1),
        version=version,
    )


def audit(
    sample_id: str,
    owner: str,
    *,
    ns: str = "pub",
    owner_ns: str = "pub",
    owner_revision: int = 1,
    user: str = "-",
    to: str = "kb://b.md",
    version: int = 1,
) -> dict[str, Any]:
    row = {
        "org": ORG,
        "namespace": ns,
        "source_name": "tracker",
        "extractor_id": "issue-ref",
        "extractor_version": 1,
        "sample_id": sample_id,
        "owner_namespace": owner_ns,
        "owner_uri": owner,
        "owner_revision": owner_revision,
        "relation": "mentions",
        "from_address": canonical(owner),
        "to_address": to,
        "span_start": 0,
        "span_end": 4,
        "label": "unlabelled" if user == "-" else "correct",
        "labelled_at": EPOCH if user == "-" else AT,
        "removed": 0,
        "agent": "-",
        "user_id": user,
        "session_id": "-",
        "actor": "process:audit" if user == "-" else f"human:{user}",
        "version": version,
    }
    assert tuple(row) == link_audits.COLUMNS
    return row


async def count(ch: KeptCH, table: str) -> int:
    [row] = await ch.query_all(f"SELECT count() AS n FROM {table}")
    return int(row["n"])
