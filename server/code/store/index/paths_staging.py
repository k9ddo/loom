"""Staging of a shipped index: the batches another Loom instance uploads for an entry and
the parts of each, until a batch is merged into the index tables or expires.

A batch row's first version is written when part 0 arrives, with the shipment's header.
The header and a stored part never change. Every statement binds its values and filters
on the sort-key prefix (org, namespace, batch_id), or on the org alone for the bytes an
org's waiting batches hold.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, TypedDict, cast

from server.code.domain.index.blame_range import sha_text
from server.code.store.index.base import CodeRepoBase
from server.code.store.index.rows import version_now
from server.core import governance_journal
from server.core.datetimes import naive_utc_now as _now

# Every column of loom.code_paths_batches: a version row carries them all.
BATCH_COLS: tuple[str, ...] = (
    "org",
    "namespace",
    "batch_id",
    "commit_sha",
    "base_sha",
    "complete",
    "total_parts",
    "header",
    "status",
    "error",
    "cursor",
    "paths_applied",
    "applied_at",
    "created_at",
    "version",
)
# A batch waits while it is pending, the apply has not taken it (its row has no cursor,
# which the apply writes before it reads a part), it was started after `started_after`, and
# either every part of it is stored, so the apply will take it, or it was started or took a
# part after `touched_after`, so its sender is still uploading it. A batch that lacks a part
# and took none since then was left by its sender. `b` is the batch row and `p` its stored
# parts: how many distinct ones, and when the newest landed.
_WAITING = """
    b.status = 'pending' AND b.cursor = '' AND b.created_at > {started_after:DateTime}
    AND (
        p.received >= b.total_parts
        OR greatest(b.created_at, p.touched) > {touched_after:DateTime}
    )
"""
# A batch its sender left: pending, not taken, short of a part, and started before
# `started_after` or neither started nor given a part since `touched_after`. The apply takes
# a batch only once every part of it is stored, so it never takes one of these.
_LEFT = """
    b.status = 'pending' AND b.cursor = '' AND p.received < b.total_parts
    AND (
        b.created_at <= {started_after:DateTime}
        OR greatest(b.created_at, p.touched) <= {touched_after:DateTime}
    )
"""
# The stored parts of a namespace's batches: how many distinct ones, and when the newest
# landed. A batch with none reads 0 and 1970 (`join_use_nulls = 0`).
_NAMESPACE_PARTS = """
    LEFT JOIN (
        SELECT batch_id, toUInt32(countDistinct(seq)) AS received, max(created_at) AS touched
        FROM loom.code_paths_parts
        WHERE org = {org:String} AND namespace = {ns:String}
        GROUP BY batch_id
    ) AS p ON p.batch_id = b.batch_id
"""
# How many left batches one start reads and ends.
_LEFT_PER_START = 100  # not a setting: each start ends them all, so a namespace holds few


class PathsBatch(TypedDict):
    """One loom.code_paths_batches row. The FixedString shas may come back as bytes."""

    org: str
    namespace: str
    batch_id: uuid.UUID
    commit_sha: str | bytes
    base_sha: str | bytes
    complete: bool
    total_parts: int
    header: str
    status: str
    error: str
    cursor: str
    paths_applied: int
    applied_at: datetime | None
    created_at: datetime
    version: int


class PathsStagingMixin(CodeRepoBase):
    """Staged shipments of an index built by another Loom instance."""

    async def insert_paths_batch(
        self,
        org: str,
        ns: str,
        batch_id: str,
        *,
        header: str,
        commit_sha: str,
        base_sha: str,
        complete: bool,
        total_parts: int,
        created_at: datetime | None = None,
    ) -> None:
        """A batch's first version: pending, nothing applied. `created_at` orders a
        namespace's batches for the apply."""
        await self._ch.insert(
            "loom.code_paths_batches",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "batch_id": batch_id,
                    "commit_sha": commit_sha,
                    "base_sha": base_sha,
                    "complete": complete,
                    "total_parts": total_parts,
                    "header": header,
                    "status": "pending",
                    "error": "",
                    "cursor": "",
                    "paths_applied": 0,
                    "applied_at": None,
                    "created_at": created_at or _now(),
                    "version": version_now(),
                }
            ],
        )

    async def get_paths_batch(self, org: str, ns: str, batch_id: str) -> PathsBatch | None:
        row = await self._ch.query_one(
            """
            SELECT * FROM loom.code_paths_batches FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID}
            """,
            {"org": org, "ns": ns, "bid": batch_id},
        )
        return cast(PathsBatch, row) if row is not None else None

    async def newest_paths_batch(self, org: str, ns: str) -> PathsBatch | None:
        """The batch the namespace started last; None when it holds none."""
        row = await self._ch.query_one(
            """
            SELECT * FROM loom.code_paths_batches FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
            ORDER BY created_at DESC, batch_id DESC
            LIMIT 1
            """,
            {"org": org, "ns": ns},
        )
        return cast(PathsBatch, row) if row is not None else None

    async def newest_paths_batch_at(self, org: str, ns: str) -> datetime | None:
        """When the namespace's newest batch was created; None when it holds none."""
        row = await self._ch.query_one(
            """
            SELECT max(created_at) AS at, count() AS n FROM loom.code_paths_batches
            WHERE org = {org:String} AND namespace = {ns:String}
            """,
            {"org": org, "ns": ns},
        )
        return cast(datetime, row["at"]) if row and int(row["n"]) else None

    async def waiting_paths_batches(
        self, org: str, ns: str, limit: int, *, started_after: datetime, touched_after: datetime
    ) -> list[str]:
        """The ids of the namespace's first `limit` batches that wait (`_WAITING`), the
        oldest first."""
        rows = await self._ch.query_all(
            f"""
            SELECT b.batch_id AS batch_id
            FROM loom.code_paths_batches AS b FINAL
            {_NAMESPACE_PARTS}
            WHERE b.org = {{org:String}} AND b.namespace = {{ns:String}} AND {_WAITING}
            ORDER BY b.created_at
            LIMIT {{limit:UInt32}}
            SETTINGS join_use_nulls = 0
            """,
            {
                "org": org,
                "ns": ns,
                "limit": limit,
                "started_after": started_after,
                "touched_after": touched_after,
            },
        )
        return [str(r["batch_id"]) for r in rows]

    async def left_paths_batches(
        self, org: str, ns: str, *, started_after: datetime, touched_after: datetime
    ) -> list[PathsBatch]:
        """The namespace's batches their senders left (`_LEFT`), every column of each, the
        oldest first."""
        rows = await self._ch.query_all(
            f"""
            SELECT b.* FROM loom.code_paths_batches AS b FINAL
            {_NAMESPACE_PARTS}
            WHERE b.org = {{org:String}} AND b.namespace = {{ns:String}} AND {_LEFT}
            ORDER BY b.created_at
            LIMIT {{limit:UInt32}}
            SETTINGS join_use_nulls = 0
            """,
            {
                "org": org,
                "ns": ns,
                "limit": _LEFT_PER_START,
                "started_after": started_after,
                "touched_after": touched_after,
            },
        )
        return [cast(PathsBatch, r) for r in rows]

    async def drop_paths_batches(
        self, org: str, ns: str, batches: list[PathsBatch], error: str
    ) -> None:
        """Mark the batches failed with `error`, then delete their parts, without waiting
        for the delete. The mark comes first: a part upload that reads its batch after it is
        refused."""
        if not batches:
            return
        rows = []
        for batch in batches:
            stored: dict[str, Any] = dict(batch)
            row = {col: stored[col] for col in BATCH_COLS}
            row.update(
                commit_sha=sha_text(batch["commit_sha"]),
                base_sha=sha_text(batch["base_sha"]),
                status="failed",
                error=error,
                version=max(version_now(), batch["version"] + 1),
            )
            rows.append(row)
        await self._ch.insert("loom.code_paths_batches", rows)
        await self.delete_paths_parts(org, ns, [str(b["batch_id"]) for b in batches])

    async def delete_paths_parts(self, org: str, ns: str, batch_ids: list[str]) -> None:
        """Delete the parts of the namespace's batches `batch_ids`, without waiting for the
        delete."""
        if not batch_ids:
            return
        with governance_journal.not_journalled("store.settled"):  # parts never applied
            await self._ch.execute(
                "DELETE FROM loom.code_paths_parts WHERE org = {org:String}"
                " AND namespace = {ns:String} AND batch_id IN {ids:Array(UUID)}"
                " SETTINGS lightweight_deletes_sync = 0",
                {"org": org, "ns": ns, "ids": batch_ids},
            )

    async def waiting_paths_bytes(
        self, org: str, *, started_after: datetime, touched_after: datetime
    ) -> int:
        """The payload bytes of the stored parts of the org's batches that wait
        (`_WAITING`), across its namespaces."""
        row = await self._ch.query_one(
            f"""
            SELECT sum(p.bytes) AS waiting
            FROM loom.code_paths_batches AS b FINAL
            INNER JOIN (
                SELECT namespace, batch_id, sum(payload_bytes) AS bytes,
                       toUInt32(countDistinct(seq)) AS received, max(created_at) AS touched
                FROM loom.code_paths_parts
                WHERE org = {{org:String}}
                GROUP BY namespace, batch_id
            ) AS p ON p.namespace = b.namespace AND p.batch_id = b.batch_id
            WHERE b.org = {{org:String}} AND {_WAITING}
            """,
            {"org": org, "started_after": started_after, "touched_after": touched_after},
        )
        return int(row["waiting"] or 0) if row else 0

    async def insert_paths_part(
        self, org: str, ns: str, batch_id: str, seq: int, payload: str, payload_hash: str
    ) -> None:
        await self._ch.insert(
            "loom.code_paths_parts",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "batch_id": batch_id,
                    "seq": seq,
                    "payload": payload,
                    "payload_hash": payload_hash,
                    "payload_bytes": len(payload.encode("utf-8")),
                    "created_at": _now(),
                }
            ],
        )

    async def paths_part_hash(self, org: str, ns: str, batch_id: str, seq: int) -> str:
        """The stored hash of one part; '' when the part is not stored."""
        row = await self._ch.query_one(
            """
            SELECT argMax(payload_hash, created_at) AS stored_hash, count() AS n
            FROM loom.code_paths_parts
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID} AND seq = {seq:UInt32}
            """,
            {"org": org, "ns": ns, "bid": batch_id, "seq": int(seq)},
        )
        return sha_text(row["stored_hash"]) if row and int(row["n"]) else ""

    async def paths_parts_received(self, org: str, ns: str, batch_id: str) -> list[int]:
        """The numbers of the batch's stored parts, ascending."""
        rows = await self._ch.query_all(
            """
            SELECT DISTINCT seq FROM loom.code_paths_parts
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID}
            ORDER BY seq
            """,
            {"org": org, "ns": ns, "bid": batch_id},
        )
        return [int(r["seq"]) for r in rows]
