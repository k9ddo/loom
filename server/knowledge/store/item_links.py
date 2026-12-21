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
from server.core.ch import decision_reads, sequential_reads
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
    ends: tuple[int, int] | None = None,
) -> dict[str, Any]:
    """One version of `a` owned by `item`, a tombstone with `removed_at`. `ends`: the
    (from, to) keys a caller already took of the canonical addresses (`owned_key`);
    without them each address is checked and keyed here, ValueError for one that is not
    canonical."""
    if ends is None:
        for address in (a.from_address, a.to_address):
            if canonical(address) != address:
                raise ValueError("address_not_canonical")
        ends = (key(item.org, a.from_address), key(item.org, a.to_address))
    return {
        "org": item.org,
        "namespace": item.namespace,
        "owner_uri": item.owner_uri,
        "asserter": a.asserter,
        "relation": a.relation,
        "from_address": a.from_address,
        "to_address": a.to_address,
        "from_key": ends[0],
        "to_key": ends[1],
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


ENTITY_ALIASES_MAX: Final = 2_000  # not a setting: the alias rows one resolution reads
# The live aliases of entity addresses under the given alias keys, in the given namespaces
# only: the `(org, alias_key, namespace)` prefix of the table's key, so a row of another
# namespace is never read or counted against the limit.
ENTITY_ALIASES_BY_KEY: Final = (
    "SELECT alias_key, namespace, alias_address, canonical_address, owner_uri, "
    f"toString(reason) AS reason FROM {ALIAS_TABLE} FINAL "
    "WHERE org = {org:String} AND alias_key IN {keys:Array(UInt64)} "
    "AND namespace IN {readable:Array(String)} AND removed = 0 "
    "AND startsWith(canonical_address, 'entity:') "
    f"ORDER BY alias_key, namespace, canonical_address LIMIT {ENTITY_ALIASES_MAX}"
)


async def entity_aliases_by_key(
    org: str,
    alias_keys: Sequence[int],
    readable: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The live entity aliases under `alias_keys` in the `readable` namespaces, at most
    ENTITY_ALIASES_MAX; no read for no key or no namespace."""
    if not alias_keys or not readable:
        return []
    return await (ch or _default_client()).query_all(
        ENTITY_ALIASES_BY_KEY,
        params={"org": org, "keys": sorted(set(alias_keys)), "readable": sorted(set(readable))},
    )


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


# The items a removal of a source retracts: those whose record the source wrote and that
# are not retracted yet. Their records are marked `pending` first and `retracted` last,
# so a retry after a failure selects the items left. While a failed removal leaves the
# source active, a sync that marks copies behind (`item_links_write.behind`) derives them
# again at its next turn, and any other sync an item that changes upstream.
_OF_SOURCE: Final = (
    f"FROM {DERIVATION_TABLE} FINAL WHERE org = {{org:String}} AND namespace = {{ns:String}} "
    "AND source_name = {src:String}"
)
_SOURCE_RECORDS: Final = f"{_OF_SOURCE} AND state IN ('pending', 'current')"
_SOURCE_OWNERS: Final = f"SELECT source_uri {_SOURCE_RECORDS}"
# A record already pending stays as it is; the filter is the inner query's, since beside
# the REPLACE `state` would be the replacement's.
_PENDING_RECORDS: Final = f"""INSERT INTO {DERIVATION_TABLE}
SELECT * REPLACE ('pending' AS state, {{actor:String}} AS actor,
                  greatest(version + 1, {{now_ns:UInt64}}) AS version)
FROM (SELECT * {_OF_SOURCE} AND state = 'current')"""
# Each tombstone copies the newest version of a live row and passes its version; the
# filter reads that version in its own query, since beside the REPLACE `removed` would
# be the replacement's.
_RETRACT_LINKS: Final = f"""INSERT INTO {LINK_TABLE}
SELECT * REPLACE (1 AS removed, now64(3, 'UTC') AS removed_at, {{actor:String}} AS actor,
                  greatest(version + 1, {{now_ns:UInt64}}) AS version)
FROM (
    SELECT * FROM (
        SELECT * FROM {LINK_TABLE}
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND owner_uri IN ({_SOURCE_OWNERS})
        ORDER BY owner_uri, asserter, relation, to_key, from_key, version DESC
        LIMIT 1 BY owner_uri, asserter, relation, to_key, from_key)
    WHERE removed = 0
      AND arrayExists(p -> if(match(p, '[:/@]$'), startsWith(asserter, p), asserter = p),
                      {{prefixes:Array(String)}}))"""
# Every alias the items own, read by owner and written to the alias-keyed table, whose
# view copies the tombstones back; named column by column, as the two tables differ.
_ALIAS_COLUMNS: Final = (
    "org, namespace, owner_uri, alias_key, canonical_address, alias_address, reason, "
    "source_name, asserted_revision, asserted_at, removed, removed_at, agent, user_id, "
    "session_id, actor, source_class, version"
)
_RETRACT_ALIASES: Final = f"""INSERT INTO {ALIAS_TABLE} ({_ALIAS_COLUMNS})
SELECT org, namespace, owner_uri, alias_key, canonical_address, alias_address, reason,
       source_name, asserted_revision, asserted_at, 1, now64(3, 'UTC'), agent, user_id,
       session_id, {{actor:String}}, source_class, greatest(version + 1, {{now_ns:UInt64}})
FROM (
    SELECT * FROM {ALIAS_OWNERS_TABLE}
    WHERE org = {{org:String}} AND namespace = {{ns:String}} AND owner_uri IN ({_SOURCE_OWNERS})
    ORDER BY owner_uri, alias_key, canonical_address, version DESC
    LIMIT 1 BY owner_uri, alias_key, canonical_address)
WHERE removed = 0"""
_RETRACT_RECORDS: Final = f"""INSERT INTO {DERIVATION_TABLE}
SELECT * REPLACE ('retracted' AS state, {{actor:String}} AS actor,
                  greatest(version + 1, {{now_ns:UInt64}}) AS version)
FROM (SELECT * {_SOURCE_RECORDS})"""


async def retract_source_rows(
    org: str,
    namespace: str,
    source_name: str,
    prefixes: Sequence[str],
    *,
    actor: str,
    now_ns: int,
    ch: _CHClient | None = None,
) -> int:
    """Tombstone the live links of `prefixes` and every alias owned by the items whose
    pending or current record `source_name` wrote, in four statements: their records
    marked `pending`, the link tombstones, the alias tombstones, then the records marked
    `retracted`. A failure leaves the records `pending`, so a retry selects the same
    items (a source still active derives them again as `_OF_SOURCE` says); a call after
    a whole one writes no row. Each tombstone keeps its owner's identity columns, so it goes with
    the owner's user, and takes `actor`. Decision statements: they choose what a removal
    retracts. The rows written, the views' copies included."""
    client = ch or _default_client()
    params = {
        "org": org,
        "ns": namespace,
        "src": source_name,
        "prefixes": list(prefixes),
        "actor": actor,
        "now_ns": now_ns,
    }
    written = 0
    with decision_reads():
        for sql in (_PENDING_RECORDS, _RETRACT_LINKS, _RETRACT_ALIASES, _RETRACT_RECORDS):
            written += await client.execute(sql, params)
    return written
