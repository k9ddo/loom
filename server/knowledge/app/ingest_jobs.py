"""Where a knowledge ingestion job is kept: loom.knowledge_jobs under the Postgres
authority (`pg_jobs`), loom.knowledge_ingestions otherwise.

Under Postgres every job is Postgres's: its status, its cancel and the worker's queue read
and write there alone, and loom.knowledge_ingestions holds the projection reports and
`knowledge.inspect` read. Only an ended job Postgres does not hold is read from the
projection: one that ended before the deployment moved from the ClickHouse authority. A job
ClickHouse alone holds open is never offered, run or answered: Postgres holds every job a
Postgres-mode build accepted, and the authority move switches only once no ClickHouse job is
unfinished (`authority_mover.check_ingestions_drained`), so such a row is one an erasure
removed from Postgres, which the erasure's ClickHouse step deletes next, or one the expiry
deleted, which ClickHouse's TTL drops at a later merge.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core import leases, org_registry, pg
from server.core.ch import sequential_reads
from server.core.datetimes import to_naive_utc, utc_now
from server.knowledge.domain.ingest_states import OPEN_STATES
from server.knowledge.store import ingestions, pg_documents, pg_jobs
from server.knowledge.store.ingestions import Lane

# The open jobs, and the newest-saved non-pending ones, `unprojected` compares at most, each.
UNPROJECTED_PAGE = 1_000  # not a setting: a report's bound, said when reached
# The org whose jobs Postgres's queue of each lane last offered this process: the lane's
# next pass reads the first org past it (`pg_jobs.due`), so the orgs take turns.
_last_org: dict[Lane, str] = {}


async def get(org: str, namespace: str, ingestion_id: str) -> dict[str, Any] | None:
    """The job as it is now; None when no store holds it. Under Postgres the projection is
    read only for a job Postgres does not hold, and answers only once that job ended."""
    if not pg.enabled():
        return await ingestions.get_ingestion(org, namespace, ingestion_id)
    held = await pg_jobs.get(org, namespace, ingestion_id)
    if held is not None:
        return held
    projected = await ingestions.get_ingestion(org, namespace, ingestion_id)
    if projected is None or projected["state"] in OPEN_STATES:
        return None
    return projected


async def open_for_source(org: str, namespace: str, source_uri: str) -> bool:
    """Whether a job of the source is still to run or running."""
    if pg.enabled():
        return await pg_jobs.open_for_source(org, namespace, source_uri)
    return bool(await ingestions.open_for_source(org, namespace, source_uri, limit=1))


async def upload_ended(org: str, namespace: str, upload_id: str) -> bool:
    """Whether a job of the upload has ended, from the store whose jobs the originals sweep
    reads: that end released an audio or video upload's file."""
    if pg.enabled():
        return await pg_jobs.upload_ended(org, namespace, upload_id)
    return await ingestions.upload_ended(org, namespace, upload_id)


async def unprojected(org: str, namespace: str) -> tuple[int, bool]:
    """Under Postgres, of the namespace's open jobs and most recently saved non-pending
    ones (at most `UNPROJECTED_PAGE` each), how many ClickHouse holds at an older
    version or not at all, and whether the namespace holds more than were compared. A
    version whose projection did not land stays behind until the job's next save; once
    the job ended, until it expires (`pg_jobs.TTL`)."""
    held, more = await pg_jobs.versions(org, namespace, UNPROJECTED_PAGE)
    # Default consistency, as the job sections read: on one replica a lag overcounts only.
    projected = await ingestions.versions(org, namespace, list(held))
    behind = sum(1 for job, version in held.items() if projected.get(job, -1) < version)
    return behind, more


async def submit(row: dict[str, Any]) -> None:
    """Queue a new job. Under Postgres a key Postgres cannot store (a NUL character or a
    lone surrogate in its org, namespace, source URI or user id) is refused (422) before
    anything is written."""
    if pg.enabled():
        pg_documents.refuse_unstorable_keys(row)
        await pg_jobs.insert(row)
    else:
        await ingestions.insert_ingestion(row)


def lease_name(ingestion_id: str) -> str:
    """The deployment-wide lease a job is run, or queued again, under when ClickHouse
    alone holds the jobs."""
    return f"knowledge-ingest:{ingestion_id}"


# How long a reopen holds the job's lease: a read and one insert.
_REOPEN_LEASE_S = 30.0  # not a setting: released at once; it bounds a dead holder


async def reopen(job: dict[str, Any]) -> bool:
    """Queue a failed job again from its stored upload: pending now, with no attempt
    spent and its error and failure class cleared, under the identity, `actor` and
    `source_class` it was submitted with. False, writing nothing, when it no longer reads
    failed (another call queued it again) or, under ClickHouse alone, another holder has
    its lease (a run of it)."""
    fields: dict[str, Any] = {
        "state": "pending",
        "stage": "",
        "attempts": 0,
        "next_attempt_at": to_naive_utc(utc_now()),
        "error_code": "",
        "error_message": "",
        "failure_class": "",
    }
    if pg.enabled():
        return await pg_jobs.reopen(ingestions.ingestion_row(job, **fields))
    lease = await leases.take(lease_name(job["ingestion_id"]), ttl_s=_REOPEN_LEASE_S)
    if lease is None:
        return False
    try:
        # Read again under the lease: a call that queued it again may have just written.
        with sequential_reads():
            current = await ingestions.get_ingestion(
                job["org"], job["namespace"], job["ingestion_id"]
            )
        if current is None or current["state"] != "failed":
            return False
        await ingestions.insert_ingestion(ingestions.ingestion_row(current, **fields))
        return True
    finally:
        await lease.release()


async def request_cancel(
    org: str, namespace: str, ingestion_id: str, author: dict[str, str]
) -> None:
    """Record a cancel of the job, apart from its versions: under Postgres the job's
    `cancel_requested_at`, otherwise a loom.knowledge_ingest_cancels row naming who asked."""
    if pg.enabled():
        await pg_jobs.request_cancel(org, namespace, ingestion_id)
    else:
        await ingestions.insert_cancel(org, namespace, ingestion_id, author)


async def cancel_requested(org: str, namespace: str, ingestion_id: str) -> bool:
    if pg.enabled():
        return await pg_jobs.cancel_requested(org, namespace, ingestion_id)
    return await ingestions.cancel_requested(org, namespace, ingestion_id)


async def due(
    limit: int, *, stale_after_s: float, refused: Sequence[str], lane: Lane = Lane.INGEST
) -> list[dict[str, Any]]:
    """The `lane`'s queue (`ingestions.due`); under Postgres, Postgres's queue for the org
    in turn (`pg_jobs.due`). Neither offers a job of the `refused` orgs
    (`org_registry.work_refused`)."""
    if not pg.enabled():
        return await ingestions.due(limit, stale_after_s=stale_after_s, refused=refused, lane=lane)
    held = await pg_jobs.due(
        limit,
        stale_after_s=stale_after_s,
        refused=refused,
        after=_last_org.get(lane, ""),
        lane=lane,
    )
    if held:
        _last_org[lane] = held[0]["org"]
    return held


async def running_in_lane(
    org: str, namespace: str, *, lane: Lane, stale_after_s: float, other_than: str
) -> int:
    """How many of the namespace's jobs of `lane`, other than `other_than`, a live run
    holds (processing, saved within `stale_after_s`), from the store that holds the jobs."""
    if pg.enabled():
        return await pg_jobs.running_in_lane(
            org, namespace, lane=lane, stale_after_s=stale_after_s, other_than=other_than
        )
    return await ingestions.running_in_lane(
        org, namespace, lane=lane, stale_after_s=stale_after_s, other_than=other_than
    )


async def open_transcriptions(org: str, namespaces: Sequence[str]) -> int:
    """How many of the namespaces' audio and video jobs wait for or run their transcription
    (the transcribe lane's open jobs), from the store that holds the jobs."""
    if pg.enabled():
        return await pg_jobs.open_in_lane(org, namespaces, lane=Lane.TRANSCRIBE)
    return await ingestions.open_in_lane(org, namespaces, lane=Lane.TRANSCRIBE)


async def oldest_open(lane: Lane, *, refused: Sequence[str]) -> dict[str, datetime]:
    """When the oldest open job of `lane` of each format that a run could take was queued
    (naive UTC; a format with none absent), from the store that holds the jobs: mirrors, a
    job its namespace's quota or spend share holds back while that wait lasts, and the jobs
    of an org a pass takes no work of (`org_registry.takes_work` over `refused`, as the
    fill asks: suspended, being deleted or deleted) are left out."""
    if pg.enabled():
        by_org = await pg_jobs.oldest_open(lane, refused=refused)
    else:
        by_org = await ingestions.oldest_open(lane)
    oldest: dict[str, datetime] = {}
    for (fmt, org), at in by_org.items():
        if org_registry.takes_work(org, refused) and (fmt not in oldest or at < oldest[fmt]):
            oldest[fmt] = at
    return oldest
