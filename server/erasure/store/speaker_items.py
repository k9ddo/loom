"""`loom.speaker_erasure_items` and its Postgres copy, docs/architecture/speaker-erasure.md.

Two kinds of list share the table. A speaker saga's write-ahead lists (the documents with
the revision it read, held documents, decision keys, kept titles, the preview record it
copied) sit under the erasure id, one row per item, written before the write each guards
and read page by page as the union of both stores. A preview record (`write_preview`) sits
under the preview id in ClickHouse alone, until its TTL: it has no ledger row, which every
Postgres row references. Addresses, revisions, hashes and keys only.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

from server.core import pg
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now
from server.core.repo_base import _CHClient, _default_client
from server.memory.domain.lineage import MemoryKey

TABLE = "loom.speaker_erasure_items"
# A saga's lists: documents rewritten, deleted ones removed, held ones, decision keys, kept
# titles, and listed documents whose head no longer held the person (`erased`: every
# version below it purged, a deleted head removed for good; `already_removed`: no copy
# held their words).
KINDS = ("document", "deleted", "held", "decision", "title_kept", "erased", "already_removed")
# The preview record: one marker row per namespace the preview answered, one row per
# document it listed, one with the keyed hashes of the person's words in each listed
# document that holds any, one per derived row it found (listed, past its cap or outside
# the requester's reach), and one with the hashes of the upstream ids it matched there. A
# saga copies them under its own erasure id, the marker last.
PREVIEW_NAMESPACE = "preview_namespace"
PREVIEW_DOC = "preview_doc"
PREVIEW_RUNS = "preview_runs"
PREVIEW_DERIVED = "preview_derived"
PREVIEW_IDS = "preview_ids"
# The record's rows a saga copies before the namespace's marker.
PREVIEW_ROWS = (PREVIEW_DOC, PREVIEW_RUNS, PREVIEW_DERIVED, PREVIEW_IDS)
# not a setting: rows one insert or one page read carries
WRITE_PAGE = 1000
# not a setting: value bytes one insert of the record carries (a document's run hashes
# can reach a few hundred KB)
WRITE_BYTES = 8 << 20
# not a setting: run-hash rows one read of the record carries, about WRITE_BYTES
RUNS_PAGE = 20
# The table's TTL (migration 261) ends a record this long after the preview. A
# confirmation leaves its saga a day of it to copy the record. Merges remove an ended
# record part by part, so a saga copies a namespace's record only while an hour of the
# TTL is left, when no row of it is gone.
PREVIEW_KEPT = timedelta(days=90)
PREVIEW_CONFIRMABLE = PREVIEW_KEPT - timedelta(days=1)
PREVIEW_COPYABLE = PREVIEW_KEPT - timedelta(hours=1)
# (kind, namespace, key, value)
Item = tuple[str, str, str, str]
# A page's position: the (namespace, key) of the last item read; None for the first page.
After = tuple[str, str] | None


def key_text(key: MemoryKey) -> str:
    """A decision key as an item and a wait row store it: the JSON list of its parts."""
    return json.dumps(list(key))


def key_of(text: str) -> MemoryKey:
    k = json.loads(text)
    return (str(k[0]), str(k[1]), str(k[2]), str(k[3]), str(k[4]))


def decision_item(key: MemoryKey) -> Item:
    return ("decision", key[0], key_text(key), "")


def dumps(value: Mapping[str, Any]) -> str:
    """An item's value as every writer stores it: sorted keys, compact."""
    return json.dumps(dict(value), sort_keys=True, separators=(",", ":"))


def _rev(value: str) -> int:
    try:
        return int(json.loads(value or "{}").get("rev") or 0)
    except (ValueError, AttributeError):
        return 0


def _latest(rows: Iterable[Item]) -> dict[tuple[str, str, str], str]:
    """(kind, namespace, key) -> value; of two values of one item the larger `rev` wins."""
    values: dict[tuple[str, str, str], str] = {}
    for kind, ns, key, value in rows:
        old = values.get((kind, ns, key))
        if old is None or _rev(value) >= _rev(old):
            values[(kind, ns, key)] = value
    return values


_PG_INSERT = (
    "INSERT INTO loom.speaker_erasure_items (org, erasure_id, kind, namespace, key, value) "
    "SELECT $1, $2::uuid, k, n, key, v FROM unnest($3::text[], $4::text[], $5::text[], "
    "$6::text[]) AS t(k, n, key, v) "
    "ON CONFLICT (org, erasure_id, kind, namespace, key) DO UPDATE SET value = EXCLUDED.value"
)


async def _insert_pg(org: str, erasure_id: str, rows: Sequence[Item]) -> None:
    kinds, nss, keys, values = (list(col) for col in zip(*rows, strict=True))
    await pg.execute(_PG_INSERT, org, erasure_id, kinds, nss, keys, values)


async def _insert_ch(
    org: str, erasure_id: str, requested_at: datetime, rows: Sequence[Item], ch: _CHClient
) -> None:
    version = time.time_ns()
    await ch.insert(
        TABLE,
        [
            {
                "org": org,
                "erasure_id": uuid.UUID(erasure_id),
                "kind": kind,
                "namespace": ns,
                "key": key,
                "value": value,
                "requested_at": requested_at,
                "version": version,
            }
            for kind, ns, key, value in rows
        ],
        settings={"async_insert": 0},
    )


async def insert_items(
    org: str,
    erasure_id: str,
    requested_at: datetime,
    rows: Sequence[Item],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Postgres first under its authority, then ClickHouse; either failure raises before
    the write the items guard. Idempotent."""
    if not rows:
        return
    if pg.enabled():
        await _insert_pg(org, erasure_id, rows)
    await _insert_ch(org, erasure_id, requested_at, rows, ch or _default_client())


def _ch_where(namespace: str | None) -> str:
    where = "org = {org:String} AND erasure_id = {id:UUID} AND kind = {kind:String}"
    if namespace is not None:
        where += " AND namespace = {ns:String}"
    return where


async def _page_ch(
    org: str,
    erasure_id: str,
    kind: str,
    namespace: str | None,
    after: After,
    limit: int,
    ch: _CHClient,
) -> list[Item]:
    where = _ch_where(namespace)
    if after is not None:
        where += " AND (namespace, key) > ({an:String}, {ak:String})"
    an, ak = after or ("", "")
    with sequential_reads():
        found = await ch.query_all(
            f"SELECT namespace, key, value FROM {TABLE} FINAL WHERE {where}"
            " ORDER BY namespace, key LIMIT {limit:UInt32}",
            {
                "org": org,
                "id": erasure_id,
                "kind": kind,
                "ns": namespace or "",
                "an": an,
                "ak": ak,
                "limit": limit,
            },
        )
    return [(kind, str(r["namespace"]), str(r["key"]), str(r["value"])) for r in found]


async def _page_pg(
    org: str, erasure_id: str, kind: str, namespace: str | None, after: After, limit: int
) -> list[Item]:
    an, ak = after if after is not None else (None, None)
    found = await pg.fetch(
        "SELECT namespace, key, value FROM loom.speaker_erasure_items"
        " WHERE org = $1 AND erasure_id = $2::uuid AND kind = $3"
        " AND ($4::text IS NULL OR namespace = $4)"
        " AND ($5::text IS NULL OR (namespace, key) > ($5, $6::text))"
        " ORDER BY namespace, key LIMIT $7",
        org,
        erasure_id,
        kind,
        namespace,
        an,
        ak,
        limit,
    )
    return [(kind, str(r["namespace"]), str(r["key"]), str(r["value"])) for r in found]


def _merged(pages: Sequence[Sequence[Item]], limit: int) -> list[Item]:
    """Two stores' pages as one, in (namespace, key) order: every item up to the last one
    a full page read, so the next page misses none either store holds."""
    full = [(p[-1][1], p[-1][2]) for p in pages if len(p) >= limit]
    bound = min(full) if full else None
    values = _latest(r for p in pages for r in p)
    return sorted(
        (kind, ns, key, value)
        for (kind, ns, key), value in values.items()
        if bound is None or (ns, key) <= bound
    )


async def page(
    org: str,
    erasure_id: str,
    kind: str,
    namespace: str | None,
    after: After,
    limit: int,
    *,
    requested_at: datetime,
    ch: _CHClient | None = None,
) -> list[Item]:
    """One page of a saga's items of `kind`, in `namespace` (None: every one), after the
    (namespace, key) `after`, in that order: the union of both stores, at least `limit`
    items unless it is the last page. The items one store lacks are written back to it
    before the answer, so a replay after a restore of either finds them in both."""
    client = ch or _default_client()
    ch_rows = await _page_ch(org, erasure_id, kind, namespace, after, limit, client)
    if not pg.enabled():
        return _merged([ch_rows], limit)
    pg_rows = await _page_pg(org, erasure_id, kind, namespace, after, limit)
    out = _merged([ch_rows, pg_rows], limit)
    if missing := sorted(set(out) - set(pg_rows)):
        await _insert_pg(org, erasure_id, missing)
    if missing := sorted(set(out) - set(ch_rows)):
        await _insert_ch(org, erasure_id, requested_at, missing, client)
    return out


async def values(
    org: str,
    erasure_id: str,
    kind: str,
    namespace: str,
    keys: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> dict[str, str]:
    """key -> value of the items of `keys` (a page's addresses) a saga recorded, read in
    both stores; the larger `rev` wins."""
    if not keys:
        return {}
    wanted = sorted(set(keys))
    with sequential_reads():
        found = await (ch or _default_client()).query_all(
            f"SELECT key, value FROM {TABLE} FINAL WHERE {_ch_where(namespace)}"
            " AND key IN {keys:Array(String)}",
            {"org": org, "id": erasure_id, "kind": kind, "ns": namespace, "keys": wanted},
        )
    rows = [(kind, namespace, str(r["key"]), str(r["value"])) for r in found]
    if pg.enabled():
        stored = await pg.fetch(
            "SELECT key, value FROM loom.speaker_erasure_items WHERE org = $1"
            " AND erasure_id = $2::uuid AND kind = $3 AND namespace = $4 AND key = ANY($5)",
            org,
            erasure_id,
            kind,
            namespace,
            wanted,
        )
        rows += [(kind, namespace, str(r["key"]), str(r["value"])) for r in stored]
    return {key: value for (_k, _n, key), value in _latest(rows).items()}


# ---- The preview record ----


async def write_preview(
    org: str,
    preview_id: str,
    rows: Sequence[Item],
    *,
    written_at: datetime,
    ch: _CHClient | None = None,
) -> None:
    """A preview's record rows, in ClickHouse alone and page by page, stamped
    `written_at`, the instant the table's TTL counts from."""
    client = ch or _default_client()
    for i in range(0, len(rows), WRITE_PAGE):
        await _insert_ch(org, preview_id, written_at, rows[i : i + WRITE_PAGE], client)


class ItemBatch:
    """Rows handed to `write` in the order added, an insert once WRITE_PAGE rows or
    WRITE_BYTES of values wait, so many short lists share a few inserts and no insert
    carries more than either bound (a row past WRITE_BYTES goes alone). A row added after
    another is never written before it. Concurrent adds take turns; `close` writes the
    rest."""

    def __init__(self, write: Callable[[list[Item]], Awaitable[None]]) -> None:
        self._write_page = write
        self._rows: list[Item] = []
        self._bytes = 0
        self._lock = asyncio.Lock()

    async def add(self, rows: Sequence[Item]) -> None:
        async with self._lock:
            for row in rows:
                size = len(row[3])
                if self._bytes + size > WRITE_BYTES:
                    await self._write()
                self._rows.append(row)
                self._bytes += size
                if len(self._rows) >= WRITE_PAGE or self._bytes >= WRITE_BYTES:
                    await self._write()

    async def close(self) -> None:
        async with self._lock:
            await self._write()

    async def _write(self) -> None:
        rows, self._rows, self._bytes = self._rows, [], 0
        if rows:
            await self._write_page(rows)


class PreviewWriter(ItemBatch):
    """A preview's record rows, gathered across its namespace blocks (`ItemBatch`), so an
    org-wide preview of many namespaces with few rows each makes a few inserts, not one a
    namespace. Every row carries one stamp, so the TTL ends the record whole, and each
    namespace's marker holds it for a confirmation to judge the record's age. The answer
    waits for `close`."""

    def __init__(self, org: str, preview_id: str) -> None:
        super().__init__(self._insert)
        self._org, self._id = org, preview_id
        self._at = naive_utc_now()

    def marker(self, namespace: str) -> Item:
        """The namespace's marker row: it tells a namespace answered with nothing listed
        from one the record does not hold, and holds the record's stamp."""
        return (PREVIEW_NAMESPACE, namespace, "", dumps({"at": self._at.isoformat()}))

    async def _insert(self, rows: list[Item]) -> None:
        await write_preview(self._org, self._id, rows, written_at=self._at)


async def preview_page(
    org: str,
    preview_id: str,
    kind: str,
    namespace: str,
    after: str | None,
    limit: int,
    *,
    ch: _CHClient | None = None,
) -> list[Item]:
    """One page of a preview record's rows of `kind` in `namespace`, by key after `after`
    (None: from the first)."""
    at = None if after is None else (namespace, after)
    return await _page_ch(org, preview_id, kind, namespace, at, limit, ch or _default_client())


async def preview_values(
    org: str,
    preview_id: str,
    kind: str,
    namespace: str,
    keys: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> dict[str, str]:
    """key -> value of a preview record's rows of `kind` for `keys` (a page's addresses)
    in `namespace`."""
    if not keys:
        return {}
    found = await (ch or _default_client()).query_all(
        f"SELECT key, value FROM {TABLE} FINAL WHERE {_ch_where(namespace)}"
        " AND key IN {keys:Array(String)}",
        {"org": org, "id": preview_id, "kind": kind, "ns": namespace, "keys": sorted(set(keys))},
    )
    return {str(r["key"]): str(r["value"]) for r in found}


def _younger(marker: str, age: timedelta) -> bool:
    """Whether a marker's record was written less than `age` ago; a marker with no
    readable stamp was not."""
    try:
        at = datetime.fromisoformat(str(json.loads(marker or "{}").get("at") or ""))
    except (ValueError, AttributeError):
        return False
    return naive_utc_now() - at < age


async def preview_marker(
    org: str,
    preview_id: str,
    namespace: str,
    *,
    younger_than: timedelta,
    ch: _CHClient | None = None,
) -> Item | None:
    """The namespace's marker row of a preview record written less than `younger_than`
    ago; None when the record does not hold the namespace (an earlier build's preview, a
    namespace it did not answer, or a record past its TTL) or is older."""
    rows = await preview_page(org, preview_id, PREVIEW_NAMESPACE, namespace, None, 1, ch=ch)
    return rows[0] if rows and _younger(rows[0][3], younger_than) else None


async def read_preview(
    org: str, preview_id: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, dict[str, Any]] | None:
    """address -> value of each document the preview listed in `namespace`; None when the
    record does not hold the namespace or is too old to confirm (PREVIEW_CONFIRMABLE). A
    preview lists at most 1,000 live and 1,000 deleted documents a namespace, read in
    pages; their run hashes are rows of their own, never read here."""
    client = ch or _default_client()
    marker = await preview_marker(
        org, preview_id, namespace, younger_than=PREVIEW_CONFIRMABLE, ch=client
    )
    if marker is None:
        return None
    out: dict[str, dict[str, Any]] = {}
    after: str | None = None
    while rows := await preview_page(
        org, preview_id, PREVIEW_DOC, namespace, after, WRITE_PAGE, ch=client
    ):
        out.update((key, json.loads(value or "{}")) for _k, _n, key, value in rows)
        if len(rows) < WRITE_PAGE:
            break
        after = rows[-1][2]
    return out


__all__ = [
    "KINDS",
    "PREVIEW_COPYABLE",
    "PREVIEW_DERIVED",
    "PREVIEW_DOC",
    "PREVIEW_IDS",
    "PREVIEW_NAMESPACE",
    "PREVIEW_ROWS",
    "PREVIEW_RUNS",
    "RUNS_PAGE",
    "TABLE",
    "WRITE_PAGE",
    "After",
    "Item",
    "ItemBatch",
    "PreviewWriter",
    "decision_item",
    "dumps",
    "insert_items",
    "key_of",
    "key_text",
    "page",
    "preview_marker",
    "preview_page",
    "preview_values",
    "read_preview",
    "values",
    "write_preview",
]
