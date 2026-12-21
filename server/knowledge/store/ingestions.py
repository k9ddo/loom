"""loom.knowledge_uploads and loom.knowledge_ingestions: verified uploads and the
jobs that extract (through the extractor service), chunk, embed and publish them.

An upload is one row, written once after its bytes are stored and checked; it
holds the original from the sweep until `expires_at`. Under the Postgres authority the
uploads are Postgres's (`pg_uploads`): its first boot copies the unexpired rows of this
table and then empties it (`unexpired_uploads`, `clear_uploads`). An ingestion is a
ReplacingMergeTree(version) row per state change, read with FINAL; every new
version carries every column forward (`ingestion_row`).
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

from server.core import governance_journal, org_registry
from server.core.cell_ch import WHOLE_SETTINGS
from server.core.ch import decision_reads, query_tag, sequential_reads
from server.core.ch_params import chunks
from server.core.datetimes import to_naive_utc
from server.core.naming import not_reserved_sql
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain.media import Waits

UPLOADS = "loom.knowledge_uploads"
INGESTIONS = "loom.knowledge_ingestions"
CANCELS = "loom.knowledge_ingest_cancels"

# A job's stages, in order (`stage`: where a processing job is, or where it last
# ran; empty once it publishes). An audio or video job is transcribed first.
TRANSCRIBE, PARSE, EMBED, PUBLISH = "transcribe", "parse", "embed", "publish"


class Lane(StrEnum):
    """The two queues over the jobs: the ingest queue, and the audio and video jobs still
    waiting for their transcript, which the transcribe worker runs beside it."""

    INGEST = "ingest"
    TRANSCRIBE = "transcribe"


_IN_TRANSCRIBE = "({a}format IN ('audio', 'video') AND {a}transcript_sha256 = '')"


def lane_sql(lane: Lane, alias: str = "") -> str:
    """The lane's condition on a row of loom.knowledge_ingestions (`alias.` its columns)."""
    held = _IN_TRANSCRIBE.format(a=f"{alias}." if alias else "")
    return held if lane is Lane.TRANSCRIBE else f"NOT {held}"


def served_sql(lane: Lane) -> str:
    """The rows whose last change is `lane`'s service of their namespace: the jobs it took,
    not one still queued in it. The ingest lane's are its jobs past pending. The transcribe
    lane's are the audio and video jobs past pending in it, and those it handed on to the
    ingest queue with their transcript, which wait there pending: a namespace whose call
    just ended was just served."""
    if lane is Lane.TRANSCRIBE:
        return "format IN ('audio', 'video') AND (state != 'pending' OR transcript_sha256 != '')"
    return f"state != 'pending' AND {lane_sql(lane)}"


INGESTION_COLUMNS = (
    "org",
    "namespace",
    "ingestion_id",
    "source_uri",
    "upload_id",
    "sha256",
    "filename",
    "content_type",
    "title",
    "description",
    "tags",
    "metadata",
    "options",
    "expected_revision",
    "allow_partial",
    "state",
    "stage",
    "attempts",
    "next_attempt_at",
    "error_code",
    "error_message",
    # Whose fault a failed or held job's last failure was: `item` (its own) or
    # `dependency` (an embedder, extractor or store that did not answer); '' on a job
    # that did not fail, and on a row a build before the column wrote, read as `item`.
    # Not the report class knowledge.inspect derives from `error_code`.
    "failure_class",
    "format",
    "coverage",
    "warnings",
    "artifact_sha256",
    # An audio or video job's stored transcript, once the transcriber returned it, and
    # its media facts (`domain.media.MediaJob`); '' for every other job.
    "transcript_sha256",
    "media",
    "chunks",
    "revision",
    # The chunk version a run inserted before its document row: retired unless
    # the document switched to it (a publish that stopped halfway).
    "doc_version",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "source_class",
    "created_at",
    "updated_at",
    "version",
)

_DEFAULTS: dict[str, Any] = {
    "filename": "",
    "content_type": "",
    "title": "",
    "description": "",
    "tags": [],
    "metadata": "{}",
    "options": "{}",
    "expected_revision": -1,
    "allow_partial": False,
    "stage": "",
    "attempts": 0,
    "error_code": "",
    "error_message": "",
    "failure_class": "",
    "format": "",
    "coverage": "",
    "warnings": [],
    "artifact_sha256": "",
    "transcript_sha256": "",
    "media": "",
    "chunks": 0,
    "revision": 0,
    "doc_version": 0,
    "agent": "-",
    "user_id": "-",
    "session_id": "-",
    "actor": "",
    "source_class": "",
}


# The job times, kept to the millisecond.
TIME_COLUMNS = ("next_attempt_at", "created_at", "updated_at")


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def ingestion_row(existing: dict[str, Any] | None = None, /, **fields: Any) -> dict[str, Any]:
    """The one way to build a loom.knowledge_ingestions row: the schema
    defaults, then every column of `existing`, then `fields`, with a fresh
    `version` and `updated_at`. A version row that left a column out would
    reset it for every FINAL reader."""
    unknown = set(fields) - set(INGESTION_COLUMNS)
    if unknown:
        raise ValueError(f"ingestion_row: not a column: {sorted(unknown)}")
    now = _now()
    row: dict[str, Any] = {**_DEFAULTS, "created_at": now, "next_attempt_at": now}
    if existing is not None:
        row.update({c: existing[c] for c in INGESTION_COLUMNS if c in existing})
    row.update(fields)
    row["updated_at"] = now
    row["version"] = max(time.time_ns(), int(row.get("version") or 0) + 1)
    missing = [c for c in INGESTION_COLUMNS if c not in row]
    if missing:
        raise ValueError(f"ingestion_row: missing {missing}")
    # To the millisecond, as the DateTime64(3) columns keep them: a job read from
    # Postgres (`pg_jobs`) compares equal to its ClickHouse projection.
    for column in TIME_COLUMNS:
        at = row[column]
        row[column] = at.replace(microsecond=at.microsecond // 1000 * 1000)
    return {c: row[c] for c in INGESTION_COLUMNS}


async def insert_upload(row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    ch = ch or _default_client()
    await ch.insert(UPLOADS, [row], settings={"async_insert": 0})


def upload_row(
    *,
    org: str,
    namespace: str,
    sha256: str,
    size: int,
    filename: str,
    content_type: str,
    fmt: str,
    author: dict[str, str],
    ttl_s: int,
) -> dict[str, Any]:
    now = _now()
    return {
        "org": org,
        "namespace": namespace,
        "upload_id": str(uuid.uuid4()),
        "sha256": sha256,
        "size": size,
        "filename": filename,
        "content_type": content_type,
        "format": fmt,
        "agent": author["agent"],
        "user_id": author["user_id"],
        "session_id": author["session_id"],
        "actor": author["actor"],
        "source_class": author["source_class"],
        "created_at": now,
        "expires_at": now + timedelta(seconds=ttl_s),
    }


async def get_upload(
    org: str, namespace: str, upload_id: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    ch = ch or _default_client()
    row = await ch.query_one(
        "SELECT upload_id, toString(sha256) AS sha256, size, filename,"
        " toString(content_type) AS content_type, toString(format) AS format, agent, user_id,"
        f" actor, created_at, expires_at FROM {UPLOADS}"
        " WHERE org = {org:String} AND namespace = {ns:String} AND upload_id = {id:UUID} LIMIT 1",
        params={"org": org, "ns": namespace, "id": upload_id},
    )
    return {**row, "upload_id": str(row["upload_id"])} if row else None


async def get_uploads(
    org: str, namespace: str, upload_ids: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, dict[str, Any]]:
    """The namespace's uploads among `upload_ids`, by id, in one read: upload_id, sha256,
    size, actor and expires_at, what an archive import checks of each part before it
    records a job."""
    if not upload_ids:
        return {}
    ch = ch or _default_client()
    with query_tag("knowledge.upload.batch_get"):
        rows = await ch.query_all(
            "SELECT upload_id, toString(sha256) AS sha256, size, actor, expires_at"
            f" FROM {UPLOADS} WHERE org = {{org:String}} AND namespace = {{ns:String}}"
            " AND upload_id IN {ids:Array(UUID)}",
            params={"org": org, "ns": namespace, "ids": list(upload_ids)},
        )
    return {str(r["upload_id"]): {**r, "upload_id": str(r["upload_id"])} for r in rows}


async def unexpired_uploads(
    after: Sequence[str] | None, limit: int, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Up to `limit` unexpired uploads past the key `after` (org, namespace, upload_id) in
    the table's key order, every column: a page of the copy the first boot under the
    Postgres authority makes (`server/knowledge/app/uploads_boot.py`). The expiry is read
    first (PREWHERE), so the other columns are read only in granules holding a page row."""
    ch = ch or _default_client()
    where = ""
    params: dict[str, Any] = {"lim": int(limit)}
    if after is not None:
        # The plain bound is what the key analysis uses; the tuple orders within it.
        where = (
            " WHERE org >= {org:String}"
            " AND (org, namespace, upload_id) > ({org:String}, {ns:String}, {id:UUID})"
        )
        params.update(org=after[0], ns=after[1], id=after[2])
    rows = await ch.query_all(
        "SELECT org, namespace, upload_id, toString(sha256) AS sha256, size, filename,"
        " toString(content_type) AS content_type, toString(format) AS format, agent, user_id,"
        " session_id, actor, toString(source_class) AS source_class, created_at, expires_at"
        f" FROM {UPLOADS} PREWHERE expires_at > now64(3){where}"
        " ORDER BY org, namespace, upload_id LIMIT {lim:UInt32}",
        params=params,
    )
    return [{**r, "upload_id": str(r["upload_id"])} for r in rows]


async def clear_uploads(*, ch: _CHClient | None = None) -> None:
    """Submit the delete of every upload, not waited for: under the Postgres authority no
    path reads the table once the first boot copied the unexpired ones."""
    ch = ch or _default_client()
    with governance_journal.not_journalled("store.settled"):
        await ch.execute(
            "ALTER TABLE loom.knowledge_uploads DELETE WHERE 1 SETTINGS mutations_sync = 0"
        )


async def insert_cancel(
    org: str,
    namespace: str,
    ingestion_id: str,
    author: dict[str, str],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Record a cancel of the job: a row of its own, so it never replaces a
    version of the job the worker saved after the caller read it."""
    ch = ch or _default_client()
    row = {
        "org": org,
        "namespace": namespace,
        "ingestion_id": ingestion_id,
        **{c: author[c] for c in ("agent", "user_id", "session_id", "actor")},
        "requested_at": _now(),
    }
    await ch.insert(CANCELS, [row], settings={"async_insert": 0})


async def cancel_requested(
    org: str, namespace: str, ingestion_id: str, *, ch: _CHClient | None = None
) -> bool:
    ch = ch or _default_client()
    row = await ch.query_one(
        f"SELECT 1 AS hit FROM {CANCELS} WHERE org = {{org:String}} AND namespace = {{ns:String}}"
        " AND ingestion_id = {id:UUID} LIMIT 1",
        params={"org": org, "ns": namespace, "id": ingestion_id},
    )
    return row is not None


async def insert_ingestion(row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    ch = ch or _default_client()
    await ch.insert(INGESTIONS, [row], settings={"async_insert": 0})


_SELECT = (
    # The filtered columns (ingestion_id, state) are selected as stored: an alias
    # of the same name would shadow the column in WHERE. `_job` makes the id a string.
    "SELECT org, namespace, ingestion_id, source_uri,"
    " toString(upload_id) AS upload_id, toString(sha256) AS sha256, filename,"
    " toString(content_type) AS content_type, title, description, tags, metadata, options,"
    " expected_revision, allow_partial, state, toString(stage) AS stage,"
    " attempts, next_attempt_at, toString(error_code) AS error_code, error_message,"
    " toString(failure_class) AS failure_class,"
    " toString(format) AS format, coverage, warnings, artifact_sha256, transcript_sha256, media,"
    " chunks, revision,"
    " doc_version, agent, user_id, session_id, actor,"
    " toString(source_class) AS source_class,"
    f" created_at, updated_at, version FROM {INGESTIONS} FINAL"
)


# Rows the table's TTL has expired, which it drops only at a later merge: the queue never
# offers or waits on them, and `knowledge.inspect` leaves them out (`pg_jobs.TTL` is the
# same window).
UNEXPIRED = "updated_at >= now64(3) - INTERVAL 30 DAY"
# The waits of a job its namespace's own daily audio quota or spend share holds back, a SQL
# list: such a job waits on purpose whatever its route, so the queue's age leaves it out
# until the wait's `next_attempt_at`.
QUOTA_WAITS_SQL = f"('{Waits.OVER_QUOTA}', '{Waits.OVER_BUDGET}')"


def _job(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "ingestion_id": str(row["ingestion_id"]), "state": str(row["state"])}


async def get_ingestion(
    org: str, namespace: str, ingestion_id: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    ch = ch or _default_client()
    row = await ch.query_one(
        f"{_SELECT} WHERE org = {{org:String}} AND namespace = {{ns:String}}"
        " AND ingestion_id = {id:UUID} LIMIT 1",
        params={"org": org, "ns": namespace, "id": ingestion_id},
    )
    return _job(row) if row else None


async def due(
    limit: int,
    *,
    stale_after_s: float,
    refused: Sequence[str],
    lane: Lane = Lane.INGEST,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The `lane`'s queue across tenants.

    One source's jobs run one at a time, oldest first: only the oldest open job
    of each source is a candidate, so a later ingest of the source waits until
    the earlier one ends, and a job a crashed pass left `processing` (no worker
    has updated it for `stale_after_s`; the lease decides) runs again before any
    later one of its source. The lane is applied after that pick, so a source's jobs
    keep their order across both lanes. A candidate is due when it is pending and its
    next attempt is due, or processing and stale; a job a live worker is running is
    not, so running jobs never fill a pass.

    Fair across namespaces: each offers one due candidate, a stale processing
    job first, and the namespace the lane served longest ago (its latest change of
    a job the lane took, `served_sql`, within a day; or never) comes first, so one
    namespace's backlog takes turns with every other's, a long transcription's saves never
    count as the ingest queue's service, and a transcription handed on still counts as
    the transcribe lane's. The `refused`
    orgs (`org_registry.work_refused`) offer none, so a suspended org's backlog takes
    no turn."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"stale": int(stale_after_s * 1000), "lim": int(limit)}
    left_out = org_registry.ch_refused_sql("org", refused, params)
    rows = await ch.query_all(
        "SELECT c.* FROM (SELECT h.* FROM ("
        f"{_SELECT} WHERE state IN ('pending', 'processing') AND {UNEXPIRED}{left_out}"
        " ORDER BY created_at, toString(ingestion_id) LIMIT 1 BY org, namespace, source_uri) AS h"
        " WHERE ((h.state = 'pending' AND h.next_attempt_at <= now64(3))"
        " OR (h.state = 'processing'"
        " AND h.updated_at <= now64(3) - toIntervalMillisecond({stale:UInt64})))"
        f" AND {lane_sql(lane, 'h')}"
        " ORDER BY h.state = 'processing' DESC, h.next_attempt_at"
        " LIMIT 1 BY h.org, h.namespace) AS c"
        " LEFT JOIN (SELECT org, namespace, max(updated_at) AS last_served"
        f" FROM {INGESTIONS} FINAL WHERE {served_sql(lane)}"
        " AND updated_at > now64(3) - INTERVAL 1 DAY"
        " GROUP BY org, namespace) AS s"
        " ON c.org = s.org AND c.namespace = s.namespace"
        # ifNull: with join_use_nulls a namespace never served reads NULL, which sorts last.
        " ORDER BY ifNull(s.last_served, toDateTime64(0, 3)), c.next_attempt_at"
        " LIMIT {lim:UInt32}",
        params=params,
    )
    return [_job(r) for r in rows]


async def running_in_lane(
    org: str,
    namespace: str,
    *,
    lane: Lane,
    stale_after_s: float,
    other_than: str,
    ch: _CHClient | None = None,
) -> int:
    """How many of the namespace's jobs of `lane`, other than `other_than`, a live run
    holds: processing and saved within `stale_after_s`. Read sequentially consistent, so
    a run's own processing save is seen by every later read."""
    ch = ch or _default_client()
    with sequential_reads():
        row = await ch.query_one(
            f"SELECT count() AS n FROM {INGESTIONS} FINAL"
            " WHERE org = {org:String} AND namespace = {ns:String}"
            " AND ingestion_id != {id:UUID} AND state = 'processing'"
            " AND updated_at > now64(3) - toIntervalMillisecond({stale:UInt64})"
            f" AND {lane_sql(lane)}",
            params={
                "org": org,
                "ns": namespace,
                "id": other_than,
                "stale": int(stale_after_s * 1000),
            },
        )
    return int(row["n"]) if row else 0


async def open_in_lane(
    org: str, namespaces: Sequence[str], *, lane: Lane, ch: _CHClient | None = None
) -> int:
    """How many of the namespaces' unexpired jobs of `lane` are open. Read sequentially
    consistent with decision settings, as the erasure census reads: a job a run saved
    moments ago on another replica counts."""
    ch = ch or _default_client()
    with sequential_reads(), decision_reads():
        row = await ch.query_one(
            f"SELECT count() AS n FROM {INGESTIONS} FINAL"
            " WHERE org = {org:String} AND namespace IN {ns:Array(String)}"
            f" AND state IN ('pending', 'processing') AND {UNEXPIRED} AND {lane_sql(lane)}",
            params={"org": org, "ns": list(namespaces)},
        )
    return int(row["n"]) if row else 0


async def oldest_open(
    lane: Lane, *, ch: _CHClient | None = None
) -> dict[tuple[str, str], datetime]:
    """When the oldest unexpired open job of `lane` of each format and org was queued (naive
    UTC), by (format, org); a pair with none is absent. Left out: mirrors (a figure read
    here leaves the mirror) and a job its namespace's quota or spend share holds back while
    that wait lasts (`QUOTA_WAITS_SQL`). The caller leaves out the orgs a pass refuses
    (`ingest_jobs.oldest_open`): with one row a format and org, they crowd out no other
    org's row, as they would under `due`'s LIMIT. A scan of the open jobs, as `due` reads
    them."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT format, org, min(created_at) AS oldest FROM {INGESTIONS} FINAL"
        f" WHERE state IN ('pending', 'processing') AND {UNEXPIRED} AND {lane_sql(lane)}"
        f" AND NOT (error_code IN {QUOTA_WAITS_SQL} AND next_attempt_at > now64(3))"
        f" AND {not_reserved_sql()} GROUP BY format, org"
    )
    return {(str(r["format"]), str(r["org"])): to_naive_utc(r["oldest"]) for r in rows}


async def upload_ended(
    org: str, namespace: str, upload_id: str, *, ch: _CHClient | None = None
) -> bool:
    """Whether a job of the upload has ended, which releases an audio or video upload's
    file (`HELD_SQL`). Read sequentially consistent: the job may have ended on any
    replica."""
    ch = ch or _default_client()
    with sequential_reads():
        row = await ch.query_one(
            f"SELECT 1 AS hit FROM {INGESTIONS} FINAL"
            " WHERE org = {org:String} AND namespace = {ns:String} AND upload_id = {id:UUID}"
            " AND state NOT IN ('pending', 'processing') LIMIT 1",
            params={"org": org, "ns": namespace, "id": upload_id},
        )
    return row is not None


async def open_for_source(
    org: str, namespace: str, source_uri: str, *, limit: int, ch: _CHClient | None = None
) -> list[str]:
    """The ids of at most `limit` jobs of the source still to run or running."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT toString(ingestion_id) AS id FROM {INGESTIONS} FINAL WHERE org = {{org:String}}"
        " AND namespace = {ns:String} AND source_uri = {uri:String}"
        f" AND state IN ('pending', 'processing') AND {UNEXPIRED} LIMIT {{lim:UInt32}}",
        params={"org": org, "ns": namespace, "uri": source_uri, "lim": int(limit)},
    )
    return [str(r["id"]) for r in rows]


async def unfinished_count(*, ch: _CHClient | None = None) -> int:
    """How many jobs, across every org, are still to run or running. Read whole
    (`cell_ch.WHOLE`), as every read of `loom authority migrate`, its caller."""
    ch = ch or _default_client()
    row = await ch.query_one(
        f"SELECT count() AS n FROM {INGESTIONS} FINAL"
        f" WHERE state IN ('pending', 'processing') AND {UNEXPIRED} SETTINGS {WHOLE_SETTINGS}"
    )
    return int(row["n"]) if row else 0


def uuid_key_order(ingestion_id: str) -> tuple[int, int]:
    """Where ClickHouse sorts a UUID: by its last 8 bytes, then its first 8."""
    n = uuid.UUID(ingestion_id).int
    return n & 0xFFFF_FFFF_FFFF_FFFF, n >> 64


async def versions(
    org: str, namespace: str, ids: list[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """The version ClickHouse holds of each of `ids` it holds, in chunks that fit one
    form field (`ch_params.chunks`). The ids go in the table's key order, so each chunk
    reads one stretch of the namespace's granules (random ids in each would read most of
    a large namespace every time)."""
    ch = ch or _default_client()
    out: dict[str, int] = {}
    for batch in chunks(sorted(ids, key=uuid_key_order)):
        rows = await ch.query_all(
            f"SELECT toString(ingestion_id) AS id, version FROM {INGESTIONS} FINAL"
            " WHERE org = {org:String} AND namespace = {ns:String}"
            " AND ingestion_id IN {ids:Array(UUID)}",
            params={"org": org, "ns": namespace, "ids": batch},
        )
        out.update((str(r["id"]), int(r["version"])) for r in rows)
    return out


# The originals the namespace's unexpired uploads and open ingestions need, under the
# ClickHouse authority. Under Postgres both are Postgres's (`blobs.uploads_holding` and
# `blobs.owed_originals` read them), and a projection left open after its job ended holds
# nothing. An audio or video upload is the job's to read, not the document's to keep: it is
# released once a job of it has ended, unless another open job reads it. An open job holds
# its transcript too ('' for a job with none, which names no original).
HELD_SQL = (
    f"SELECT toString(sha256) AS sha FROM {UPLOADS}"
    " WHERE org = {org:String} AND namespace = {ns:String} AND expires_at > now64(3)"
    " AND NOT (format IN ('audio', 'video') AND upload_id IN ("
    f"SELECT upload_id FROM {INGESTIONS} FINAL"
    " WHERE org = {org:String} AND namespace = {ns:String}"
    " AND state NOT IN ('pending', 'processing')))"
    " UNION DISTINCT"
    " SELECT arrayJoin([toString(sha256), transcript_sha256]) AS sha"
    f" FROM {INGESTIONS} FINAL"
    " WHERE org = {org:String} AND namespace = {ns:String} AND state IN ('pending', 'processing')"
)
