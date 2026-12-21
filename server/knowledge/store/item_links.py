"""Row builders and statements for `loom.item_links`, `loom.address_aliases` and
`loom.item_derivations` (docs/architecture/links.md#tables-and-keys).
`loom.item_link_ends` and `loom.address_alias_owners` are written by their materialized
views only. The table names are `server.knowledge.domain.item_links`', which the erasure
shares.

A builder takes the owner (`ItemRef`) and the writer's identity (`Writer`) apart, and
every version from its caller in nanoseconds: no builder reads the clock. The write
path's reads are keyed by owner and read no FINAL: the newest version of each key, by
`LIMIT 1 BY`.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, Final, Literal, NamedTuple

from server.core import ch_params
from server.core.ch import sequential_reads
from server.core.datetimes import to_naive_utc
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain.addresses import canonical, key
from server.knowledge.domain.item_links import (
    ALIAS_OWNERS_TABLE,
    ALIAS_TABLE,
    DERIVATION_TABLE,
    LINK_TABLE,
    AliasKey,
    AliasReason,
    DerivationCounts,
    ItemRef,
    LinkAssertion,
    LiveAlias,
    LiveRow,
    OwnedKey,
    Writer,
)

# Every column of each table, in schema order.
LINK_COLUMNS: Final = (
    "org",
    "namespace",
    "owner_uri",
    "asserter",
    "relation",
    "from_address",
    "to_address",
    "from_key",
    "to_key",
    "basis",
    "authority",
    "authority_rule",
    "attributes",
    "valid_from",
    "valid_to",
    "asserted_revision",
    "asserted_at",
    "removed",
    "removed_at",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "source_class",
    "version",
)
ALIAS_COLUMNS: Final = (
    "org",
    "alias_key",
    "namespace",
    "canonical_address",
    "owner_uri",
    "alias_address",
    "reason",
    "source_name",
    "asserted_revision",
    "asserted_at",
    "removed",
    "removed_at",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "source_class",
    "version",
)
DERIVATION_COLUMNS: Final = (
    "org",
    "namespace",
    "source_uri",
    "source_name",
    "revision",
    "content_sha256",
    "profile_version",
    "profile_digest",
    "state",
    "links_written",
    "links_retracted",
    "links_invalid",
    "links_refused",
    "links_capped",
    "matches_dropped",
    "facets_written",
    "facets_dropped",
    "counts",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "version",
)
# The open validity and the "not removed" time: the columns' zero.
_EPOCH: Final = datetime(1970, 1, 1)


def _identity(writer: Writer) -> dict[str, str]:
    return {
        "agent": writer.agent,
        "user_id": writer.user_id,
        "session_id": writer.session_id,
        "actor": writer.actor,
    }


def _removal(removed_at: datetime | None) -> dict[str, Any]:
    return {"removed": int(removed_at is not None), "removed_at": removed_at or _EPOCH}


def link_row(
    item: ItemRef,
    a: LinkAssertion,
    writer: Writer,
    *,
    asserted_at: datetime,
    version: int,
    removed_at: datetime | None = None,
) -> dict[str, Any]:
    """One version of `a` owned by `item`, a tombstone with `removed_at`. ValueError for
    an end address that is not canonical."""
    for address in (a.from_address, a.to_address):
        if canonical(address) != address:
            raise ValueError("address_not_canonical")
    return {
        "org": item.org,
        "namespace": item.namespace,
        "owner_uri": item.owner_uri,
        "asserter": a.asserter,
        "relation": a.relation,
        "from_address": a.from_address,
        "to_address": a.to_address,
        "from_key": key(item.org, a.from_address),
        "to_key": key(item.org, a.to_address),
        "basis": str(a.basis),
        "authority": str(a.authority),
        "authority_rule": a.authority_rule,
        "attributes": dict(a.attributes),
        "valid_from": a.valid_from or _EPOCH,
        "valid_to": a.valid_to or _EPOCH,
        "asserted_revision": item.revision,
        "asserted_at": asserted_at,
        **_removal(removed_at),
        **_identity(writer),
        "source_class": writer.source_class,
        "version": version,
    }


def alias_row(
    item: ItemRef,
    writer: Writer,
    *,
    alias_address: str,
    canonical_address: str,
    reason: AliasReason,
    asserted_at: datetime,
    version: int,
    removed_at: datetime | None = None,
) -> dict[str, Any]:
    """One version of the alias `alias_address` -> `canonical_address` that `item`
    asserts, a tombstone with `removed_at`; `address_alias_owners` gets its copy through
    its view. ValueError for a `canonical_address` that is not canonical (a user erasure
    finds a mapping to the user's person entity by its exact address), but in the owner's
    own `lookup_form` alias, which maps the canonical form to the address as stored, a
    mirrored copy's suffix kept."""
    own = reason == AliasReason.LOOKUP_FORM and canonical_address == item.owner_uri
    if not own and canonical(canonical_address) != canonical_address:
        raise ValueError("address_not_canonical")
    return {
        "org": item.org,
        "alias_key": key(item.org, alias_address),
        "namespace": item.namespace,
        "canonical_address": canonical_address,
        "owner_uri": item.owner_uri,
        "alias_address": alias_address,
        "reason": str(reason),
        "source_name": item.source_name,
        "asserted_revision": item.revision,
        "asserted_at": asserted_at,
        **_removal(removed_at),
        **_identity(writer),
        "source_class": writer.source_class,
        "version": version,
    }


def derivation_row(
    item: ItemRef,
    writer: Writer,
    *,
    content_sha256: str,
    profile_version: int,
    profile_digest: str,
    state: Literal["current", "retracted", "pending"],
    counts: DerivationCounts,
    version: int,
) -> dict[str, Any]:
    """The derivation record of `item` at its revision, with `writer`'s identity tuple
    and `actor`; the record stores no `source_class`."""
    return {
        "org": item.org,
        "namespace": item.namespace,
        "source_uri": item.owner_uri,
        "source_name": item.source_name,
        "revision": item.revision,
        "content_sha256": content_sha256,
        "profile_version": profile_version,
        "profile_digest": profile_digest,
        "state": state,
        "links_written": counts.links_written,
        "links_retracted": counts.links_retracted,
        "links_invalid": counts.links_invalid,
        "links_refused": counts.links_refused,
        "links_capped": counts.links_capped,
        "matches_dropped": counts.matches_dropped,
        "facets_written": counts.facets_written,
        "facets_dropped": counts.facets_dropped,
        "counts": dict(counts.counts),
        **_identity(writer),
        "version": version,
    }


def tombstone_row(org: str, namespace: str, owner_uri: str, t: LiveRow) -> dict[str, Any]:
    """The row of a link tombstone (or a tombstone sent again) the diff made of a live
    row: every column of the live row, both addresses and keys among them."""
    return {"org": org, "namespace": namespace, "owner_uri": owner_uri, **t._asdict()}


def alias_tombstone_row(org: str, namespace: str, owner_uri: str, t: LiveAlias) -> dict[str, Any]:
    """The row of an alias tombstone the diff made of a live alias."""
    return {"org": org, "namespace": namespace, "owner_uri": owner_uri, **t._asdict()}


# The columns every link insert carries, whatever the table's live schema.
_LINK_REQUIRED: Final = frozenset(
    {
        "org",
        "namespace",
        "owner_uri",
        "asserter",
        "relation",
        "from_key",
        "to_key",
        "actor",
        "source_class",
        "version",
    }
)
_LIVE_OWNED: Final = (
    "SELECT owner_uri, asserter, relation, from_address, to_address, from_key, to_key, "
    "toString(basis) AS basis, toString(authority) AS authority, authority_rule, attributes, "
    "valid_from, valid_to, asserted_revision, asserted_at, removed, removed_at, agent, "
    "user_id, session_id, actor, source_class, version "
    f"FROM {LINK_TABLE} "
    "WHERE org = {org:String} AND namespace = {ns:String} AND owner_uri IN {owners:Array(String)} "
    "ORDER BY owner_uri, asserter, relation, to_key, from_key, version DESC "
    "LIMIT 1 BY owner_uri, asserter, relation, to_key, from_key"
)
_LIVE_ALIASES: Final = (
    "SELECT owner_uri, alias_key, canonical_address, alias_address, toString(reason) AS reason, "
    "source_name, asserted_revision, asserted_at, removed, removed_at, agent, user_id, "
    "session_id, actor, source_class, version "
    f"FROM {ALIAS_OWNERS_TABLE} "
    "WHERE org = {org:String} AND namespace = {ns:String} AND owner_uri IN {owners:Array(String)} "
    "ORDER BY owner_uri, alias_key, canonical_address, version DESC "
    "LIMIT 1 BY owner_uri, alias_key, canonical_address"
)
_TIMES: Final = frozenset({"valid_from", "valid_to", "asserted_at", "removed_at"})
# The integer columns, which a JSON reader answers as text past 32 bits.
_INTS: Final = frozenset(
    {"from_key", "to_key", "alias_key", "asserted_revision", "removed", "version", "revision"}
)


def _typed(row: dict[str, Any], names: Sequence[str]) -> dict[str, Any]:
    """`names` of a read row, times as naive UTC and integers as int."""
    return {
        n: to_naive_utc(row[n]) if n in _TIMES else int(row[n]) if n in _INTS else row[n]
        for n in names
    }


async def live_owned(
    org: str, namespace: str, owners: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, dict[OwnedKey, LiveRow]]:
    """The newest version of every link key each of `owners` holds, tombstones too (a
    write passes a tombstone's version): one keyed read per form field's worth of
    owners, on every replica's writes. An owner with none is absent."""
    client = ch or _default_client()
    out: dict[str, dict[OwnedKey, LiveRow]] = {}
    with sequential_reads():
        for part in ch_params.chunks(sorted(set(owners))):
            rows = await client.query_all(
                _LIVE_OWNED, params={"org": org, "ns": namespace, "owners": part}
            )
            for r in rows:
                live = LiveRow(**_typed(r, LiveRow._fields))
                live = live._replace(attributes=dict(live.attributes))
                out.setdefault(str(r["owner_uri"]), {})[live.key] = live
    return out


async def live_aliases(
    org: str, namespace: str, owners: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, dict[AliasKey, LiveAlias]]:
    """The newest version of every alias each of `owners` asserts, tombstones too, read
    from the owner-keyed copy (a prefix of its key), on every replica's writes."""
    client = ch or _default_client()
    out: dict[str, dict[AliasKey, LiveAlias]] = {}
    with sequential_reads():
        for part in ch_params.chunks(sorted(set(owners))):
            rows = await client.query_all(
                _LIVE_ALIASES, params={"org": org, "ns": namespace, "owners": part}
            )
            for r in rows:
                live = LiveAlias(**_typed(r, LiveAlias._fields))
                out.setdefault(str(r["owner_uri"]), {})[live.key] = live
    return out


async def insert_links(rows: list[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    """One statement of link rows (`item_links.statements` packed it): one part of
    `item_links`, one block of its end rows."""
    await (ch or _default_client()).insert(LINK_TABLE, rows, required_columns=_LINK_REQUIRED)


async def insert_aliases(rows: list[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    """One statement of alias rows; the view copies them to the owner-keyed table."""
    await (ch or _default_client()).insert(ALIAS_TABLE, rows)


async def insert_derivations(rows: list[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    await (ch or _default_client()).insert(DERIVATION_TABLE, rows)


class DerivationRecord(NamedTuple):
    """An item's derivation record as the write path reads it."""

    source_uri: str
    source_name: str
    revision: int
    content_sha256: str
    profile_version: int
    profile_digest: str
    state: str
    agent: str
    user_id: str
    session_id: str
    version: int


_RECORD_COLUMNS: Final = (
    "source_uri, source_name, revision, content_sha256, profile_version, profile_digest, "
    "toString(state) AS state, agent, user_id, session_id, version"
)
_RECORD_INTS: Final = frozenset({"revision", "profile_version", "version"})


def _record(r: dict[str, Any]) -> DerivationRecord:
    typed: dict[str, Any] = {
        n: int(r[n]) if n in _RECORD_INTS else str(r[n]) for n in DerivationRecord._fields
    }
    return DerivationRecord(**typed)


async def derivation_records(
    org: str, namespace: str, uris: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, DerivationRecord]:
    """The derivation record of each of `uris` that has one, on every replica's writes."""
    client = ch or _default_client()
    out: dict[str, DerivationRecord] = {}
    with sequential_reads():
        for part in ch_params.chunks(sorted(set(uris))):
            rows = await client.query_all(
                f"SELECT {_RECORD_COLUMNS} FROM {DERIVATION_TABLE} FINAL "
                "WHERE org = {org:String} AND namespace = {ns:String} "
                "AND source_uri IN {uris:Array(String)}",
                params={"org": org, "ns": namespace, "uris": part},
            )
            out |= {str(r["source_uri"]): _record(r) for r in rows}
    return out


async def source_records(
    org: str,
    namespace: str,
    source_name: str,
    *,
    after: str,
    limit: int,
    ch: _CHClient | None = None,
) -> list[DerivationRecord]:
    """The next `limit` items past `after`, in address order, whose record a source wrote
    and is `pending` or `current`: the items whose links and aliases a removal of the
    source retracts. A retraction marks them `retracted` last, so a retry after a failure
    finds the ones it left."""
    with sequential_reads():
        rows = await (ch or _default_client()).query_all(
            f"SELECT {_RECORD_COLUMNS} FROM {DERIVATION_TABLE} FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "AND source_uri > {after:String} AND source_name = {src:String} "
            "AND state IN ('pending', 'current') ORDER BY source_uri LIMIT {limit:UInt32}",
            params={
                "org": org,
                "ns": namespace,
                "src": source_name,
                "after": after,
                "limit": limit,
            },
        )
    return [_record(r) for r in rows]
