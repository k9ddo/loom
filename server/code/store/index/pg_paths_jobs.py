"""Shipped indexes kept as Postgres jobs, under the Postgres authority: one job of kind
`code_paths` a `code.paths_ingest` batch (`loom.jobs`, `server/core/jobs.py`), its id
derived from the batch id, the kind and the namespace (`scip_jobs.job_id`), with a hash row
per recorded part (`loom.job_part_hashes`) and the shipment's header written once in
`loom.job_headers`. The payload is small and of fixed size: the batch's fields, where its
parts are stored (`parts_in`, with the bucket prefix `parts_at`), how many it has recorded
(`received`), their bytes and when it last recorded one (`touched`), and the apply's
`cursor` once a run has taken the batch: the start writes no cursor key, so
`payload ? 'cursor'` means taken. The parts' bytes go where the upload placed the job when
it created it, as a `code_scip` job's do (`pg_scip_jobs`): the job's own prefix in the
document bucket (`scip_objects`), or ClickHouse `loom.code_paths_parts`.

A statement that finds a job names the kind, so a row of another kind under the id is
neither read nor written; the writes to a job its row lock holds scope by (org, id). A
namespace's jobs are started one at a time under a transaction-scoped advisory lock, each
created at `clock_timestamp()`, so (created_at, id) orders them as they were started. A job
is `ready` and not due until it has recorded every part; it is then due at its
`created_at`, so a claim would take a namespace's oldest created due job first (its serial
key). An upload records a part under a lease of its own, kept in `fenced_until`, which an
erasure's fence reports in every state. A start is held to what a namespace and an org may
hold of the jobs that wait to be applied (`Limits`, `Room`), and ends the namespace's jobs
their senders left (`_END_LEFT`); a started job is refused no part for room."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from datetime import datetime
from typing import Any
from uuid import UUID

from server.code.domain.index.path_snapshot import PathsHeader
from server.code.domain.index.paths_jobs import KIND, RETENTION_DAYS
from server.code.domain.index.scip_jobs import job_id
from server.code.store.index import upload_jobs
from server.core import governance_journal, jobs, pg

_KEEP_S = RETENTION_DAYS * 86400.0

# The job as an upload finds it, locked: its state, payload and age.
_LOCK = """
SELECT state, payload, extract(epoch FROM clock_timestamp() - created_at) AS age_s
FROM loom.jobs WHERE org = $1 AND id = $2 AND kind = $3 AND namespace = $4
FOR UPDATE
"""
# This part's recorded hash and, for part 0, the stored header. A statement of its own
# after the lock: one that waits for a row lock re-reads only the locked row and keeps its
# first snapshot of every other table, which misses what the lock's holder recorded.
_RECORDED = """
SELECT coalesce((SELECT payload_hash FROM loom.job_part_hashes
        WHERE org = $1 AND job_id = $2 AND seq = $3), '') AS recorded,
    coalesce((SELECT header FROM loom.job_headers
        WHERE org = $1 AND job_id = $2 AND $3 = 0), '') AS header
"""
# Held to the transaction's end: a namespace's starts run one at a time, so each one's
# `created_at` is later than every job of the namespace already committed, and each counts
# the waiting jobs the ones before it created and ends the left ones.
_START_LOCK = (
    "SELECT pg_advisory_xact_lock(hashtextextended("
    "'loom.code_paths/' || $1::text || '/' || $2::text, 0))"
)
# A job not applied yet: ready or running, and the apply has not taken it (no cursor).
_UNAPPLIED = "state IN ('ready', 'running') AND NOT payload ? 'cursor'"
# An unapplied job waits, as `paths_staging._WAITING` has a batch wait, while it was started
# less than $3 seconds ago, and either every part of it is recorded or it was started or
# recorded a part less than $4 seconds ago: one that lacks a part and took none since then
# was left by its sender.
_WAITS = """
created_at > clock_timestamp() - make_interval(secs => $3)
  AND ((payload->>'received')::int >= (payload->>'total_parts')::int
    OR coalesce((payload->>'touched')::timestamptz, created_at)
      > clock_timestamp() - make_interval(secs => $4))
"""
# The batch ids of the namespace's first $6 waiting jobs.
_WAITING = f"""
SELECT payload->>'batch_id' AS batch_id FROM loom.jobs
WHERE org = $1 AND kind = $2 AND namespace = $5 AND {_UNAPPLIED} AND {_WAITS}
ORDER BY created_at, id LIMIT $6
"""
# The bytes the recorded parts of the org's waiting jobs hold.
_ORG_WAITING = f"""
SELECT coalesce(sum((payload->>'bytes')::bigint), 0) FROM loom.jobs
WHERE org = $1 AND kind = $2 AND {_UNAPPLIED} AND {_WAITS}
"""
# The namespace's jobs their senders left, failed with the error $6: ready, not taken, short
# of a part and no longer waiting. A claim takes a job only once it is complete, so it never
# took one of these. Each start ends them all, so a namespace holds few.
_END_LEFT = f"""
UPDATE loom.jobs SET state = 'failed', token = token + 1, last_error = $6,
    lease_until = clock_timestamp(), finished_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE org = $1 AND kind = $2 AND namespace = $5 AND state = 'ready' AND NOT payload ? 'cursor'
  AND (payload->>'received')::int < (payload->>'total_parts')::int AND NOT ({_WAITS})
RETURNING payload
"""
# A new job, ready and not due, with its header row; nothing when the id is taken.
_START = """
WITH job AS (
    INSERT INTO loom.jobs (org, id, kind, namespace, fair_key, serial_key, payload,
        lease_until, created_at)
    VALUES ($1, $2, $3, $4, $4, $4, $5::jsonb, 'infinity', clock_timestamp())
    ON CONFLICT (org, id) DO NOTHING
    RETURNING org, id
)
INSERT INTO loom.job_headers (org, job_id, header) SELECT org, id, $6 FROM job
RETURNING 1
"""
_LEASE = """
UPDATE loom.jobs SET updated_at = clock_timestamp(),
    fenced_until = GREATEST(fenced_until, clock_timestamp() + make_interval(secs => $3))
WHERE org = $1 AND id = $2
RETURNING fenced_until
"""
# The job an upload created, deleted when the upload was refused before it stored its part:
# only while it holds no recorded part and no later upload has leased it.
_DROP = """
DELETE FROM loom.jobs j
WHERE j.org = $1 AND j.id = $2 AND j.kind = $3 AND j.fenced_until = $4
  AND NOT EXISTS (SELECT 1 FROM loom.job_part_hashes h WHERE h.org = j.org AND h.job_id = j.id)
"""
_RECORD = """
INSERT INTO loom.job_part_hashes (org, job_id, seq, payload_hash, bytes, put_id)
VALUES ($1, $2, $3, $4, $5, $6)
"""
# The counts with the time of this part, and the job due at its creation once complete, so a
# claim keeps the order the batches were started in.
_SAVE = """
UPDATE loom.jobs SET updated_at = clock_timestamp(),
    payload = $3::jsonb || jsonb_build_object('touched', clock_timestamp()),
    lease_until = CASE WHEN $4 THEN LEAST(lease_until, created_at) ELSE lease_until END
WHERE org = $1 AND id = $2
"""
_STATUS = """
SELECT j.id, j.state, j.payload, j.last_error, j.finished_at, coalesce(hd.header, '') AS header
FROM loom.jobs j
LEFT JOIN loom.job_headers hd ON hd.org = j.org AND hd.job_id = j.id
WHERE j.org = $1 AND j.id = $2 AND j.kind = $3 AND j.namespace = $4 AND j.state <> 'cancelled'
"""
# The job the namespace started last.
_NEWEST = """
SELECT j.id, j.state, j.payload, j.last_error, j.finished_at, coalesce(hd.header, '') AS header
FROM loom.jobs j
LEFT JOIN loom.job_headers hd ON hd.org = j.org AND hd.job_id = j.id
WHERE j.org = $1 AND j.kind = $2 AND j.namespace = $3 AND j.state <> 'cancelled'
ORDER BY j.created_at DESC, j.id DESC
LIMIT 1
"""
_MISSING = """
SELECT s AS seq FROM generate_series(0, $3::int - 1) AS s
WHERE NOT EXISTS (SELECT 1 FROM loom.job_part_hashes h
    WHERE h.org = $1 AND h.job_id = $2 AND h.seq = s)
ORDER BY s LIMIT $4
"""


@dataclasses.dataclass(frozen=True)
class Found:
    """A job as an upload finds it under its row lock: its state and payload, whether a
    run has taken it, how long ago it was started, its part count, this part's recorded
    hash ('' for none) and, for part 0, its stored header."""

    state: str
    payload: dict[str, Any]
    taken: bool
    age_s: float
    total_parts: int
    recorded: str
    header: str


# Refuses a part the job does not take (raises), or says whether its content is recorded.
Check = Callable[[Found], bool]
# Refuses a start (raises), given the batch ids of the namespace's first waiting jobs and
# the bytes the org's waiting jobs hold.
Room = Callable[[list[str], int], None]


@dataclasses.dataclass(frozen=True)
class Limits:
    """What a start reads: up to `waiting` of the namespace's waiting jobs. A job waits
    (`_WAITS`) while started in the last `window_s` seconds, and complete or started or
    given a part in the last `idle_s`."""

    waiting: int
    window_s: float
    idle_s: float


@dataclasses.dataclass(frozen=True)
class Left:
    """A job a start ended: its batch and where its parts are stored."""

    batch_id: str
    parts_in: str
    parts_at: str


@dataclasses.dataclass(frozen=True)
class Begun:
    """A job taking a part: its id and state, whether this upload created it, whether the
    part is recorded with this content already (nothing to store), where its parts go
    (`bucket` under the prefix `parts_at`, or `clickhouse`), its counts, the end of the
    upload lease taken on it (None when none was taken), and the left jobs its start ended."""

    job: UUID
    state: str
    created: bool
    stored: bool
    parts_in: str
    parts_at: str
    received: int
    total_parts: int
    lease_end: datetime | None
    left: list[Left]


@dataclasses.dataclass(frozen=True)
class Status:
    batch_id: str
    state: str
    payload: dict[str, Any]
    error: str
    finished_at: datetime | None
    header: str
    missing: list[int]


def _id(batch_id: str, namespace: str) -> UUID:
    return job_id(KIND, batch_id, namespace)


async def _locked(conn: Any, org: str, job: UUID, namespace: str, seq: int) -> Found | None:
    """The job under its row lock with this part's recorded hash; None when there is none."""
    row = await conn.fetchrow(_LOCK, org, job, KIND, namespace)
    if row is None:
        return None
    part = await conn.fetchrow(_RECORDED, org, job, seq)
    payload = dict(row["payload"])
    return Found(
        state=str(row["state"]),
        payload=payload,
        taken="cursor" in payload,
        age_s=float(row["age_s"]),
        total_parts=int(payload["total_parts"]),
        recorded=str(part["recorded"]),
        header=str(part["header"]),
    )


def _new_payload(batch_id: str, header: PathsHeader, parts_at: str | None) -> dict[str, Any]:
    placed = (
        {"parts_in": "bucket", "parts_at": parts_at} if parts_at else {"parts_in": "clickhouse"}
    )
    return {
        "batch_id": str(UUID(batch_id)),
        "commit_sha": header.commit_sha,
        "base_sha": header.base_sha,
        "complete": header.complete,
        "total_parts": header.total_parts,
        **placed,
        "received": 0,
        "bytes": 0,
    }


async def begin_part(
    org: str,
    namespace: str,
    batch_id: str,
    seq: int,
    header: PathsHeader | None,
    check: Check,
    *,
    room: Room,
    limits: Limits,
    left_error: str,
    parts_at: str | None,
) -> Begun | None:
    """The batch's job under an upload lease of `UPLOAD_LEASE_S` from now (`upload_jobs`),
    in one transaction under its row lock, held to `check`. A missing job is started with
    `header` (part 0's) when `room` lets it, and its start fails the namespace's left jobs
    with `left_error`; None when there is no job and no `header`. A cancelled job (an
    erasure fenced it) and a part `check` finds recorded with this content take no lease. A
    job created here keeps its parts under the bucket prefix `parts_at`, or in ClickHouse
    for None."""
    job = _id(batch_id, namespace)
    bounds = (org, KIND, float(limits.window_s), float(limits.idle_s))
    left: list[Left] = []
    async with pg.transaction() as conn:
        found = await _locked(conn, org, job, namespace, seq)
        created = False
        if found is None and header is not None:
            await conn.execute(_START_LOCK, org, namespace)
            # A start of this batch that held the lock before this one may have made the job.
            found = await _locked(conn, org, job, namespace, seq)
            if found is None:
                args = (*bounds, namespace, int(limits.waiting))
                waiting = [str(r["batch_id"]) for r in await conn.fetch(_WAITING, *args)]
                room(waiting, int(await conn.fetchval(_ORG_WAITING, *bounds)))
                ended = await conn.fetch(_END_LEFT, *bounds, namespace, left_error)
                left = [_left(dict(r["payload"])) for r in ended]
                new = _new_payload(batch_id, header, parts_at)
                start = (org, job, KIND, namespace, new, header.canonical())
                created = await conn.fetchval(_START, *start) is not None
                found = await _locked(conn, org, job, namespace, seq)
        if found is None:
            return None
        begun = Begun(
            job=job,
            state=found.state,
            created=created,
            stored=False,
            parts_in=str(found.payload["parts_in"]),
            parts_at=str(found.payload.get("parts_at") or ""),
            received=int(found.payload["received"]),
            total_parts=found.total_parts,
            lease_end=None,
            left=left,
        )
        if begun.state == "cancelled":
            return begun
        if check(found):
            return dataclasses.replace(begun, stored=True)
        lease_end = await conn.fetchval(_LEASE, org, job, float(upload_jobs.UPLOAD_LEASE_S))
    return dataclasses.replace(begun, lease_end=lease_end)


def _left(payload: dict[str, Any]) -> Left:
    return Left(
        batch_id=str(payload["batch_id"]),
        parts_in=str(payload["parts_in"]),
        parts_at=str(payload.get("parts_at") or ""),
    )


async def drop_unrecorded(org: str, begun: Begun) -> None:
    """Delete the job an upload created and was refused for before it stored its part,
    so that an erasure that finished in between keeps no row of it. A job that has
    recorded a part, or that a later upload has leased since, is kept."""
    if begun.created and begun.lease_end is not None:
        with governance_journal.not_journalled("store.settled"):  # staged, never used
            await pg.execute(_DROP, org, begun.job, KIND, begun.lease_end)


async def record_part(
    org: str,
    namespace: str,
    batch_id: str,
    seq: int,
    payload_hash: str,
    size: int,
    check: Check,
    *,
    put_id: UUID | None,
) -> tuple[int, int] | None:
    """Record a part whose bytes have landed, under the job's row lock, once `check`
    passes: its hash row with the put that stored it in the bucket (None for ClickHouse),
    and the job's counts, due at its creation once complete. A part `check` finds recorded
    with this content is not recorded again. Returns the parts received and the batch's
    part count; None when the job is gone or cancelled."""
    job = _id(batch_id, namespace)
    async with pg.transaction() as conn:
        found = await _locked(conn, org, job, namespace, seq)
        if found is None or found.state == "cancelled":
            return None
        payload = dict(found.payload)
        total = found.total_parts
        if not check(found):
            await conn.execute(_RECORD, org, job, seq, payload_hash, size, put_id)
            payload["received"] = int(payload["received"]) + 1
            payload["bytes"] = int(payload["bytes"]) + size
            await conn.execute(_SAVE, org, job, payload, payload["received"] >= total)
    return int(payload["received"]), total


async def status(org: str, namespace: str, batch_id: str, *, missing_shown: int) -> Status | None:
    """The batch's job, or with `batch_id` '' the job the namespace started last, with its
    header and up to `missing_shown` of the part numbers it has not recorded; None when
    there is none or an erasure cancelled it."""
    if batch_id:
        row = await pg.fetchrow(_STATUS, org, _id(batch_id, namespace), KIND, namespace)
    else:
        row = await pg.fetchrow(_NEWEST, org, KIND, namespace)
    if row is None:
        return None
    payload = dict(row["payload"])
    total = int(payload["total_parts"])
    missing = await pg.fetch(_MISSING, org, row["id"], total, int(missing_shown))
    return Status(
        batch_id=str(payload["batch_id"]),
        state=str(row["state"]),
        payload=payload,
        error=str(row["last_error"]),
        finished_at=row["finished_at"],
        header=str(row["header"]),
        missing=[int(r["seq"]) for r in missing],
    )


async def sweep(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
    """Delete the jobs enqueued more than the retention ago (`upload_jobs.sweep`), a job
    counting itself, its header row and its hash rows."""
    return await upload_jobs.sweep(KIND, _KEEP_S, limit, after, own_rows=2)


async def due_age(after: datetime | None) -> float:
    """Seconds since the first job `sweep` would delete from `after` passed the
    retention; 0 for none."""
    return await jobs.enqueued_due_age(KIND, _KEEP_S, after)
