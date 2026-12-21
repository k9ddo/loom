"""Worker health written to the store.

`server.workers.status` is the in-process registry: it answers "is the loop
healthy right now?" only for the process that runs the loop, and under
blue/green the web tier runs none.

This module is the store-side twin: one `loom.worker_status` row per finished
pass (idle passes included, so "ran and found nothing" is
observable), a reader that folds the table to the latest row per (worker,
instance_label) with `argMax`, the cursor a restarted pass reads, and the
merge that lets the admin handler show the freshest report per worker whether
it came from this process or from the colour that holds the lease.

Write path: rows queue in-process and one committed insert flushes them every
FLUSH_INTERVAL_S (or at FLUSH_ROWS), so the 2 s and 5 s workers do not each
write a one-row part per pass; the supervisor
drains the queue at shutdown. Every call here is fail-quiet: health reporting
never breaks the pass it reports on.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from server.core.datetimes import UNIX_EPOCH
from server.core.errors import BackendTimeoutError
from server.workers import pass_context

log = logging.getLogger(__name__)

TABLE = "loom.worker_status"
STATUSES = ("ok", "failed", "timeout", "partial", "cancelled", "idle")
# `manual`: an operator ran the pass outside the supervisor (`loom code
# backfill`, the scip-delta subcommand). `overdue`: the last pass is older than
# the interval, so the first pass starts within the overdue spread of boot.
TRIGGERS = ("interval", "first_pass", "overdue", "retry_backoff", "boot", "manual")

FLUSH_INTERVAL_S = 15.0
FLUSH_ROWS = 200
_DETAIL_LIMIT = 2000
_ERROR_LIMIT = 1000
_CURSOR_LIMIT = pass_context.MAX_CURSOR
_NAMESPACE_LIMIT = 256

# Registry outcome keys, by what they count. Workers report their own
# vocabulary in `rec.outcome`; these are the names in use today. A key that
# ends in one of these (`memories_embedded`) counts too.
_PLANNED_KEYS = (
    "planned",
    "total",
    "candidates",
    "queued",
    "pending",
    "due",
    "scanned",
    "considered",
)
_DONE_KEYS = (
    "processed",
    "done",
    "items",
    "count",
    "handled",
    "checked",
    "folded",
    "extracted",
    "indexed",
    "reconciled",
    "verified",
    "promoted",
    "swept",
    "embedded",
)
_WRITTEN_KEYS = (
    "rows",
    "written",
    "inserted",
    "updated",
    "upserted",
    "deleted",
    "tombstoned",
    "scrubbed",
    "applied",
    "created",
    "emitted",
)

# Column order of the insert; mirrors the table DDL.
COLUMNS = (
    "pass_id",
    "worker",
    "instance_label",
    "namespace",
    "process",
    "build_commit",
    "pass_started",
    "pass_finished",
    "status",
    "error_class",
    "error",
    "deadline_s",
    "interval_s",
    "trigger",
    "consecutive_failures",
    "items_planned",
    "items_done",
    "rows_written",
    "statements",
    "read_bytes",
    "ch_elapsed_ms",
    "llm_calls",
    "spent_usd",
    "resume_cursor",
    "partial_failures",
    "detail",
    "version",
)

_queue: list[dict[str, Any]] = []
_flusher: asyncio.Task[None] | None = None
# The early flush a full queue starts. Held here: the loop keeps only a weak
# reference to a task, so an unreferenced one can be collected mid-insert.
_flush_now_task: asyncio.Task[None] | None = None
_flushing: asyncio.Lock | None = None
_client_override: Any = None


# --------------------------------------------------------------------------- classify


def classify(
    *,
    success: bool,
    partial_failures: int = 0,
    deadline_seconds: float = 0.0,
    cancelled: bool = False,
    outcome: dict[str, Any] | None = None,
) -> str:
    """The pass's status: timeout (cancelled at its deadline),
    cancelled (the process stopped mid-pass), failed (the pass raised),
    partial (finished with a failed leg), idle (clean, counted nothing), ok."""
    if cancelled:
        return "cancelled"
    if deadline_seconds > 0 and not success:
        return "timeout"
    if not success:
        return "failed"
    if partial_failures > 0:
        return "partial"
    nums = _numeric(outcome)
    explicit = [nums[k] for k in COUNT_KEYS if k in nums]
    if explicit:
        # A worker that states its counts is idle when it
        # planned, did and wrote nothing — its other scalars (a wall clock,
        # namespaces visited) do not make a pass that did nothing "ok".
        return "idle" if all(v == 0 for v in explicit) else "ok"
    if nums and all(v == 0 for v in nums.values()):
        return "idle"
    return "ok"


# The row's three counters, stated on the outcome under their
# own names. A worker that writes them is read exactly; the name heuristic
# below (`_PLANNED_KEYS` …) is the fallback for the vocabulary in use today.
COUNT_KEYS = ("items_planned", "items_done", "rows_written")


def counts(outcome: dict[str, Any] | None) -> tuple[int, int, int]:
    """`(items_planned, items_done, rows_written)`: each read off the outcome's own
    `COUNT_KEYS` entry when the worker states it, else summed from the outcome's counters by
    key name — best effort; a worker with its own vocabulary reads 0 and its outcome is
    still in `detail`."""
    nums = _numeric(outcome)
    heuristics = (_PLANNED_KEYS, _DONE_KEYS, _WRITTEN_KEYS)
    planned, done, written = (
        max(int(nums[key]), 0) if key in nums else _sum_keys(nums, keys)
        for key, keys in zip(COUNT_KEYS, heuristics, strict=True)
    )
    return planned, done, written


def error_fields(
    error: BaseException | None,
    *,
    reason: str = "",
    partial: Any = None,
    degraded_streak: int = 0,
) -> tuple[str, str]:
    """`(error_class, error)` for the row: the bounded error (`event_args.bounded_error`)
    for a raised pass, the first failed leg for a partial one, the deadline reason for a
    timeout; a DEGRADED verdict (the supervisor's streak) is written in front so the
    operator reads it where the row is."""
    cls, msg = "", ""
    noted = int(getattr(partial, "count", 0) or 0) if partial is not None else 0
    if error is not None:
        try:
            from server.observability.event_args import bounded_error

            cls, msg = bounded_error(error)
        except Exception:  # noqa: BLE001 — the row goes out without the text
            cls, msg = type(error).__name__, ""
    elif noted > 0:
        first = partial.first()
        if first is not None:
            what, cls, msg = first
            msg = f"{what}: {msg}" if what else msg
    if reason:
        msg = f"{reason}; {msg}" if msg else reason
    if degraded_streak > 0:
        msg = (
            f"DEGRADED — {degraded_streak} consecutive failures; {msg}"
            if msg
            else (f"DEGRADED — {degraded_streak} consecutive failures")
        )
    return cls[:128], msg[:_ERROR_LIMIT]


def detail_text(outcome: dict[str, Any] | None, extra: dict[str, Any] | None = None) -> str:
    """The row's free text: the worker's outcome (+ extras) as JSON, bounded.
    A worker that stashes a list of reasons cannot blow up the row."""
    body: dict[str, Any] = {}
    for src in (outcome or {}, extra or {}):
        for k, v in src.items():
            if isinstance(v, bool | int | float | str) or v is None:
                body[str(k)] = v
            else:
                body[str(k)] = str(v)[:200]
    if not body:
        return ""
    try:
        return json.dumps(body, sort_keys=True, default=str)[:_DETAIL_LIMIT]
    except (TypeError, ValueError):
        return ""


# --------------------------------------------------------------------------- write


def build_row(
    worker: str,
    *,
    status: str,
    started: datetime,
    finished: datetime,
    **fields: Any,
) -> dict[str, Any]:
    """One `loom.worker_status` row in COLUMNS order. Unknown fields are
    ignored; missing ones take the migration's defaults. `version` is the
    finish time in nanoseconds so a re-sent row supersedes cleanly."""
    stamps = fields.pop("stamps", None) or _stamps()
    started, finished = _utc(started), _utc(finished)
    row: dict[str, Any] = {
        "pass_id": fields.get("pass_id") or uuid.uuid4(),
        "worker": worker,
        "instance_label": stamps.get("instance_label", ""),
        # The last namespace the pass reached ('' when
        # the worker has no notion of one) — where a timed-out pass stopped.
        "namespace": str(fields.get("namespace") or "")[:_NAMESPACE_LIMIT],
        "process": stamps.get("instance", ""),
        "build_commit": stamps.get("build_commit", ""),
        "pass_started": started.replace(tzinfo=None),
        "pass_finished": finished.replace(tzinfo=None),
        "status": status if status in STATUSES else "failed",
        "error_class": str(fields.get("error_class") or "")[:128],
        "error": str(fields.get("error") or "")[:_ERROR_LIMIT],
        "deadline_s": float(fields.get("deadline_s") or 0.0),
        "interval_s": float(fields.get("interval_s") or 0.0),
        "trigger": fields.get("trigger") if fields.get("trigger") in TRIGGERS else "",
        "consecutive_failures": _clamp(fields.get("consecutive_failures"), 65535),
        "items_planned": _clamp(fields.get("items_planned")),
        "items_done": _clamp(fields.get("items_done")),
        "rows_written": _clamp(fields.get("rows_written")),
        "statements": _clamp(fields.get("statements"), 2**32 - 1),
        "read_bytes": _clamp(fields.get("read_bytes")),
        "ch_elapsed_ms": _clamp(fields.get("ch_elapsed_ms"), 2**32 - 1),
        "llm_calls": _clamp(fields.get("llm_calls"), 2**32 - 1),
        "spent_usd": float(fields.get("spent_usd") or 0.0),
        "resume_cursor": str(fields.get("resume_cursor") or "")[:_CURSOR_LIMIT],
        "partial_failures": _clamp(fields.get("partial_failures"), 2**32 - 1),
        "detail": str(fields.get("detail") or "")[:_DETAIL_LIMIT],
        "version": int(finished.timestamp() * 1_000_000_000),
    }
    return row


def record_pass(
    worker: str,
    *,
    status: str,
    started: datetime,
    finished: datetime,
    **fields: Any,
) -> dict[str, Any] | None:
    """Queue one row for a finished pass (see `build_row` for fields) and make
    sure a flusher is running; the supervisor loop never waits on ClickHouse.
    Returns the queued row, or None when the row could not be built or no
    loop is running — never raises."""
    try:
        row = build_row(worker, status=status, started=started, finished=finished, **fields)
    except Exception:
        log.debug("%s: worker_status row not built", worker, exc_info=True)
        return None
    _queue.append(row)
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        log.debug("%s: no running loop; worker_status row queued unflushed", worker)
        return row
    _ensure_flusher(loop)
    if len(_queue) >= FLUSH_ROWS:
        _start_flush_now(loop)
    return row


def _start_flush_now(loop: asyncio.AbstractEventLoop) -> None:
    """One early flush at a time: the one in flight takes every queued row."""
    global _flush_now_task
    if _flush_now_task is not None and not _flush_now_task.done():
        return
    _flush_now_task = loop.create_task(_flush_now(), name="loom-worker-status:flush-now")


async def record_manual_pass(
    worker: str,
    *,
    namespace: str,
    status: str,
    started: datetime,
    finished: datetime,
    timeout_s: float = 10.0,
    **fields: Any,
) -> dict[str, Any] | None:
    """An operator-run pass (`loom code backfill`, `loom code scip-delta`)
    leaves its row with `trigger='manual'` and writes it NOW — the CLI
    process exits before a 15 s flusher would fire, so the queue is drained
    here. Fail-quiet like `record_pass`; returns the row (None if not built)."""
    fields.pop("trigger", None)
    row = record_pass(
        worker,
        status=status,
        started=started,
        finished=finished,
        namespace=namespace,
        trigger="manual",
        **fields,
    )
    if row is not None:
        await drain(timeout_s=timeout_s)
    return row


def _ensure_flusher(loop: asyncio.AbstractEventLoop) -> None:
    global _flusher
    if _flusher is not None and not _flusher.done():
        return
    _flusher = loop.create_task(_flush_forever(), name="loom-worker-status:flusher")


# The flush tasks are created inside whichever pass queued a row, and a task
# copies its creator's context: untagged, every worker's status insert would be
# logged under the query tag of the worker that happened to start the flusher.
_FLUSH_QUERY_TAG = "worker_status.flush"


def _tag_flush_task() -> None:
    from server.core.ch import set_query_tag

    set_query_tag(_FLUSH_QUERY_TAG)


async def _flush_now() -> None:
    _tag_flush_task()
    await flush()


async def _flush_forever() -> None:
    _tag_flush_task()
    try:
        while True:
            await asyncio.sleep(FLUSH_INTERVAL_S)
            await flush()
    except asyncio.CancelledError:
        raise
    except Exception:
        log.debug("worker_status: flusher stopped", exc_info=True)


async def flush(*, ch: Any = None, timeout_s: float = 10.0) -> int:
    """Write every queued row in one committed insert; returns rows written.
    A failure is one WARNING and the rows are dropped (the registry and the
    ledger row still carry the pass; a queue that grows on an outage is not
    a memory leak the pass loop should carry)."""
    global _flushing
    if _flushing is None:
        _flushing = asyncio.Lock()
    async with _flushing:
        rows, _queue[:] = list(_queue), []
        if not rows:
            return 0
        try:
            client = ch if ch is not None else _client()
            async with asyncio.timeout(timeout_s):
                await client.insert(TABLE, [{k: r.get(k) for k in COLUMNS} for r in rows])
            return len(rows)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 — the loop must not learn of this
            log.warning(
                "worker_status: %d row(s) not written (%s: %s)",
                len(rows),
                type(e).__name__,
                str(e)[:200],
            )
            return 0


async def drain(timeout_s: float = 5.0) -> None:
    """Flush now and stop the flusher; the supervisor calls this on shutdown
    so the last pass of a stopping colour reaches the store."""
    global _flusher
    if _flusher is not None:
        _flusher.cancel()
        _flusher = None
    try:
        await flush(timeout_s=timeout_s)
    except Exception:
        log.debug("worker_status: drain failed", exc_info=True)


def queued() -> int:
    return len(_queue)


def reset_for_tests(*, client: Any = None) -> None:
    """Empty the queue, forget the flushers and (optionally) bind a fake client."""
    global _flusher, _flush_now_task, _client_override
    _queue.clear()
    for task in (_flusher, _flush_now_task):
        if task is not None:
            task.cancel()
    _flusher = _flush_now_task = None
    _client_override = client


# --------------------------------------------------------------------------- read


# The freshest row per (worker, instance_label). Every column rides an
# argMax on `version`; the aggregate over version itself is NOT aliased to
# `version`, and the two timestamps are NOT aliased to their source columns
# either — `pass_started` is in the WHERE, and ClickHouse resolves the alias
# there (code 184 ILLEGAL_AGGREGATION; code_repo has the same note). No FINAL: argMax reads the same
# on every engine (Cloud refuses FINAL on some SharedMergeTree tables).
LATEST_SQL = f"""
SELECT
    worker,
    instance_label,
    argMax(namespace, version) AS namespace,
    argMax(process, version) AS process,
    argMax(build_commit, version) AS build_commit,
    argMax(pass_started, version) AS last_started,
    argMax(pass_finished, version) AS last_finished,
    argMax(status, version) AS status,
    argMax(error_class, version) AS error_class,
    argMax(error, version) AS error,
    argMax(deadline_s, version) AS deadline_s,
    argMax(interval_s, version) AS interval_s,
    argMax(trigger, version) AS trigger,
    argMax(consecutive_failures, version) AS consecutive_failures,
    argMax(items_planned, version) AS items_planned,
    argMax(items_done, version) AS items_done,
    argMax(rows_written, version) AS rows_written,
    argMax(statements, version) AS statements,
    argMax(llm_calls, version) AS llm_calls,
    argMax(spent_usd, version) AS spent_usd,
    argMax(partial_failures, version) AS partial_failures,
    argMax(detail, version) AS detail,
    count() AS passes_kept,
    max(version) AS latest_version
FROM {TABLE}
WHERE pass_started > now() - toIntervalDay({{days:UInt32}})
GROUP BY worker, instance_label
ORDER BY worker, instance_label
"""

# The cursor a restarted pass reads: the latest non-empty one this worker
# left, from any process (a new colour continues where the old one stopped).
RESUME_CURSOR_SQL = f"""
SELECT argMax(resume_cursor, version) AS cursor
FROM {TABLE}
WHERE worker = {{worker:String}} AND resume_cursor != ''
"""

# The cursor a restarted pass of a sharded worker on a workers pod reads: the latest one
# this host's processes left (`process` is `hostname:pid`), since each pod runs the entries
# it owns and another pod's cursor names none of them (`WorkerSpec.sharded`).
HOST_RESUME_CURSOR_SQL = f"""
SELECT argMax(resume_cursor, version) AS cursor
FROM {TABLE}
WHERE worker = {{worker:String}} AND startsWith(process, {{host:String}})
  AND resume_cursor != ''
"""

# Passes of one worker whose cursors `read_resume_cursors` returns.
_CURSOR_ROWS = 8  # not a setting: bounds the rows a reader compares, not what a pass does

# The cursors the newest passes of a worker left, newest first.
RESUME_CURSORS_SQL = f"""
SELECT resume_cursor AS cursor
FROM {TABLE}
WHERE worker = {{worker:String}} AND resume_cursor != ''
ORDER BY version DESC
LIMIT {_CURSOR_ROWS}
"""


async def latest_rows(
    *, ch: Any = None, days: int = 7, strict: bool = False
) -> list[dict[str, Any]]:
    """Latest pass per (worker, instance_label) within `days`, as plain dicts
    with ISO timestamps. Empty on any error (one WARNING) — the handler still
    answers from the registry — unless `strict`, which raises it."""
    try:
        client = ch if ch is not None else _client()
        rows = await client.query_all(LATEST_SQL, {"days": max(int(days), 1)})
    except Exception as e:
        if strict:
            raise
        log.warning("worker_status: latest rows not read (%s: %s)", type(e).__name__, str(e)[:200])
        return []
    out: list[dict[str, Any]] = []
    for r in rows or []:
        d = dict(r)
        d["pass_started"] = _iso(d.pop("last_started", None) or d.get("pass_started"))
        d["pass_finished"] = _iso(d.pop("last_finished", None) or d.get("pass_finished"))
        out.append(d)
    return out


# When this worker last finished a pass in this process's
# deployment family (every colour of `deploy:workers:*`, never an iso or a
# bench server's rows), so a restart does not restart a long interval.
LAST_PASS_SQL = f"""
SELECT max(pass_finished) AS finished
FROM {TABLE}
WHERE worker = {{worker:String}} AND startsWith(instance_label, {{family:String}})
"""


# The first `:` segment of a deployment process's label (`deploy:<role>[:<colour>]`); an
# isolated or a bench server sharing the tables carries another.
DEPLOY_SEGMENT = "deploy"


def label_family(label: str) -> str:
    """`deploy:workers:green` → `deploy:workers:` (every colour of the
    deployment); any other label is its own family, exactly."""
    parts = str(label or "").split(":")
    if len(parts) >= 3 and parts[0] == DEPLOY_SEGMENT:
        return ":".join(parts[:-1]) + ":"
    return str(label or "")


async def last_pass_finished(
    worker: str, family: str, *, ch: Any = None, timeout_s: float = 5.0
) -> datetime | None:
    """The newest `pass_finished` of `worker` in `family`; None when there is
    none or the store cannot answer (the caller then keeps the stagger)."""
    try:
        client = ch if ch is not None else _client()
        async with asyncio.timeout(timeout_s):
            row = await client.query_one(LAST_PASS_SQL, {"worker": worker, "family": family})
        value = (row or {}).get("finished")
        if not isinstance(value, datetime) or value.year < 2000:
            return None
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    except Exception as e:  # noqa: BLE001 — unknown reads as "not overdue"
        log.debug("%s: last pass not read (%s: %s)", worker, type(e).__name__, e)
        return None


# When this worker last finished a pass that ended ok or idle in this process's deployment
# family: the start of its success age.
LAST_SUCCESS_SQL = f"""
SELECT max(pass_finished) AS finished
FROM {TABLE}
WHERE worker = {{worker:String}} AND startsWith(instance_label, {{family:String}})
  AND status IN ('ok', 'idle')
"""


async def last_success_finished(
    worker: str, family: str, *, ch: Any = None, timeout_s: float = 5.0
) -> datetime | None:
    """The newest `pass_finished` of a pass of `worker` in `family` that ended ok or idle;
    None when there is none or the store cannot answer (the caller then counts from its
    own start)."""
    try:
        client = ch if ch is not None else _client()
        async with asyncio.timeout(timeout_s):
            row = await client.query_one(LAST_SUCCESS_SQL, {"worker": worker, "family": family})
        value = (row or {}).get("finished")
        if not isinstance(value, datetime) or value.year < 2000:
            return None
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    except Exception as e:  # noqa: BLE001 — unknown reads as no success recorded
        log.debug("%s: last success not read (%s: %s)", worker, type(e).__name__, e)
        return None


async def read_resume_cursor(
    worker: str, *, this_host: bool = False, ch: Any = None, timeout_s: float = 5.0
) -> str:
    """The cursor the last pass of `worker` left, or with `this_host` the last one on this
    host left; '' when none. Raises what the read raises, and `BackendTimeoutError` after
    `timeout_s`: for a caller that must tell no cursor from a store that cannot answer."""
    client = ch if ch is not None else _client()
    if this_host:
        host = _stamps().get("instance", "").rpartition(":")[0]
        read = client.query_one(HOST_RESUME_CURSOR_SQL, {"worker": worker, "host": f"{host}:"})
    else:
        read = client.query_one(RESUME_CURSOR_SQL, {"worker": worker})
    row = await _cursor_read(worker, read, timeout_s)
    return str((row or {}).get("cursor") or "")[:_CURSOR_LIMIT]


async def read_resume_cursors(worker: str, *, ch: Any = None, timeout_s: float = 5.0) -> list[str]:
    """The cursors the newest passes of `worker` left, newest first; empty when none.
    For a reader that takes the furthest of them: a pass cancelled at a lease handover
    writes its row when it stops, after the new holder's, so the newest row can be
    behind. One statement, and it raises as `read_resume_cursor` does."""
    client = ch if ch is not None else _client()
    read = client.query_all(RESUME_CURSORS_SQL, {"worker": worker})
    rows = await _cursor_read(worker, read, timeout_s)
    return [str(r.get("cursor") or "")[:_CURSOR_LIMIT] for r in rows or []]


async def _cursor_read(worker: str, read: Any, timeout_s: float) -> Any:
    """The answer of `read` (an awaitable statement), or `BackendTimeoutError` after
    `timeout_s`."""
    try:
        async with asyncio.timeout(timeout_s) as bound:
            return await read
    except TimeoutError:
        if not bound.expired():
            raise
        raise BackendTimeoutError(
            f"the cursor of {worker} was not read in {timeout_s:g} s",
            statement_class="read",
            timeout_s=timeout_s,
        ) from None


async def resume_cursor(
    worker: str, *, this_host: bool = False, ch: Any = None, timeout_s: float = 5.0
) -> str:
    """The cursor the last pass of `worker` left, or with `this_host` the last one on this
    host left ('' when none, or when the store cannot answer — a restarted pass then
    starts from the beginning)."""
    try:
        return await read_resume_cursor(worker, this_host=this_host, ch=ch, timeout_s=timeout_s)
    except Exception as e:  # noqa: BLE001 — a missing cursor is a fresh start
        log.debug("%s: resume cursor not read (%s: %s)", worker, type(e).__name__, e)
        return ""


# One row per worker whose name starts with {prefix}: its newest pass and
# how many passes the window holds (a plane's status panel, which a viewer reads:
# the error's class, never its text). `pass_started` is not aliased: it is in the WHERE.
PASS_SUMMARY_SQL = f"""
SELECT worker,
       max(pass_started) AS last_started,
       argMax(pass_finished, pass_started) AS last_finished,
       argMax(error_class, pass_started) AS last_error_class,
       argMax(status, pass_started) AS last_status,
       argMax(consecutive_failures, pass_started) AS consecutive_failures,
       count() AS total_runs
FROM {TABLE}
WHERE startsWith(worker, {{prefix:String}})
  AND pass_started >= now() - INTERVAL {{days:UInt16}} DAY
GROUP BY worker
"""


async def pass_summaries(prefix: str, days: int, *, ch: Any = None) -> list[dict[str, Any]]:
    """`PASS_SUMMARY_SQL` rows for the workers named `prefix*` over `days`.
    Raises what the read raises; the caller decides what a missing ledger means."""
    client = ch if ch is not None else _client()
    return list(await client.query_all(PASS_SUMMARY_SQL, {"prefix": prefix, "days": int(days)}))


# The newest supervisor pass of {worker} per instance within 7 days, past the longest
# window `forget-tier` waits on (about 28.5 h for clang_full). A manual pass (`loom code
# backfill`, `loom code scip-delta`) carries the label of the pod it runs in, so it is
# dropped before the fold, where it would hide the supervisor's pass there.
SUPERVISOR_PASSES_SQL = f"""
SELECT instance_label,
       max(pass_finished) AS finished,
       argMax(interval_s, pass_finished) AS interval_s,
       argMax(deadline_s, pass_finished) AS deadline_s
FROM {TABLE}
WHERE worker = {{worker:String}} AND trigger != 'manual'
  AND pass_started > now() - toIntervalDay(7)
GROUP BY instance_label
ORDER BY instance_label
"""


async def supervisor_passes(worker: str, *, ch: Any = None) -> list[dict[str, Any]]:
    """`SUPERVISOR_PASSES_SQL` rows for `worker`, `finished` as ISO UTC. Raises what the
    read raises."""
    client = ch if ch is not None else _client()
    rows = await client.query_all(SUPERVISOR_PASSES_SQL, {"worker": worker})
    return [{**r, "finished": _iso(r.get("finished"))} for r in rows or []]


# The worker whose pass declares the three counts COUNTS_READING_SQL names
# (`status.PUBLIC_COUNTS`): the retirement of document sources' copies.
COUNTS_READING_WORKER = "knowledge_source_retire"

# What the passes of {worker} within {days} days counted, one row a pass (its freshest
# version): the largest `silent_over_day` of one pass, the two expiry counts summed, how
# many passes carry counts and when the oldest of them started. A row written by a build
# that records no counts is left out. `pass_started` is not aliased to itself: it is in
# the WHERE.
COUNTS_READING_SQL = f"""
SELECT max(JSONExtractUInt(d, 'silent_over_day')) AS silent_over_day_max,
       sum(JSONExtractUInt(d, 'expired_silent')) AS expired_silent,
       sum(JSONExtractUInt(d, 'expired_waiting')) AS expired_waiting,
       count() AS passes,
       min(started) AS first_pass_at
FROM (
    SELECT argMax(detail, version) AS d, pass_started AS started
    FROM {TABLE}
    WHERE worker = {{worker:String}} AND pass_started >= now() - INTERVAL {{days:UInt16}} DAY
    GROUP BY instance_label, pass_started
)
WHERE JSONHas(d, 'silent_over_day')
"""


async def counts_reading(worker: str, *, days: int = 28, ch: Any = None) -> dict[str, Any]:
    """`COUNTS_READING_SQL` for `worker` over `days`: `silent_over_day_max`,
    `expired_silent`, `expired_waiting`, `passes`, the `days` asked, and `first_pass_at`
    (ISO UTC) when a pass was counted. Raises what the read raises."""
    client = ch if ch is not None else _client()
    row = await client.query_one(COUNTS_READING_SQL, {"worker": worker, "days": int(days)}) or {}
    passes = int(row.get("passes") or 0)
    reading: dict[str, Any] = {
        "silent_over_day_max": int(row.get("silent_over_day_max") or 0),
        "expired_silent": int(row.get("expired_silent") or 0),
        "expired_waiting": int(row.get("expired_waiting") or 0),
        "passes": passes,
        "days": int(days),
    }
    first = _iso(row.get("first_pass_at")) if passes else None
    if first:
        reading["first_pass_at"] = first
    return reading


# The {workers} (a prefix of the key) whose freshest pass within the window, in this
# process's deployment, left a failure streak of at least {min_failures}: the class of
# its last error, never its text or namespace, which can name an org. The deployment's
# processes carry no label or one whose first segment is DEPLOY_SEGMENT; any other
# process (an isolated or a bench server sharing the table) reads only its own label's
# rows.
FAILING_STREAKS_SQL = f"""
SELECT worker,
       argMax(failures, finished) AS consecutive_failures,
       argMax(error_class, finished) AS error_class,
       max(finished) AS last_finished
FROM (
    SELECT worker, instance_label,
           argMax(consecutive_failures, version) AS failures,
           argMax(error_class, version) AS error_class,
           argMax(pass_finished, version) AS finished
    FROM {TABLE}
    WHERE worker IN {{workers:Array(String)}}
      AND pass_started > now() - toIntervalHour({{hours:UInt32}})
      AND if({{deployment:Bool}},
             instance_label = '' OR splitByChar(':', instance_label)[1] = '{DEPLOY_SEGMENT}',
             instance_label = {{label:String}})
    GROUP BY worker, instance_label
)
GROUP BY worker
HAVING consecutive_failures >= {{min_failures:UInt32}}
ORDER BY worker
LIMIT 50
"""


def is_deployment_label(label: str) -> bool:
    """Whether a process labelled `label` is the deployment's (`deploy:<role>[:<colour>]`,
    or no label), not an isolated or a bench server sharing its tables."""
    return not label or label.split(":", 1)[0] == DEPLOY_SEGMENT


async def failing_streaks(
    workers: list[str], label: str, min_failures: int, hours: int, *, ch: Any = None
) -> list[dict[str, Any]]:
    """`FAILING_STREAKS_SQL` rows for `workers` in the deployment of a process labelled
    `label`. Raises what the read raises."""
    if not workers:
        return []
    client = ch if ch is not None else _client()
    params = {
        "workers": list(workers),
        "deployment": is_deployment_label(label),
        "label": label,
        "min_failures": int(min_failures),
        "hours": int(hours),
    }
    return list(await client.query_all(FAILING_STREAKS_SQL, params))


# --------------------------------------------------------------------------- merge


def freshest_rows(store_rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Of `latest_rows`, each worker's row of the pass that finished last, whichever
    process ran it."""
    best: dict[str, dict[str, Any]] = {}
    for r in store_rows:
        name = str(r.get("worker") or "")
        if not name:
            continue
        cur = best.get(name)
        if cur is None or (_parse(r.get("pass_finished")) or UNIX_EPOCH) > (
            _parse(cur.get("pass_finished")) or UNIX_EPOCH
        ):
            best[name] = r
    return best


def merge_status(
    base: dict[str, dict[str, Any]],
    store_rows: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Fold the store's latest rows into the handler's per-worker dicts (the
    registry snapshot over `worker_meta()`). The freshest report per worker
    wins — this process's registry when it ran the pass more recently, the
    store row otherwise — and every row says where it came from
    (`reporting_from`, `source`). A worker the store knows and this build's
    meta does not (a newer colour) is added, so the list is the union."""
    best = freshest_rows(store_rows)
    reporters: dict[str, set[str]] = {}
    for r in store_rows:
        name = str(r.get("worker") or "")
        if name:
            reporters.setdefault(name, set()).add(str(r.get("instance_label") or ""))
    out: dict[str, dict[str, Any]] = {}
    for name, row in base.items():
        out[name] = _merge_one(dict(row), best.get(name), reporters.get(name, set()))
    for name, r in best.items():
        if name not in out:
            out[name] = _merge_one(
                {
                    "enabled": True,
                    "effective": True,
                    "interval_seconds": r.get("interval_s") or None,
                    "disabled_reason": None,
                    "disabled_detail": None,
                    # This build has no sentence for a worker only the store names.
                    "description": None,
                },
                r,
                reporters.get(name, set()),
            )
    return out


def _merge_one(
    row: dict[str, Any],
    store: dict[str, Any] | None,
    labels: set[str],
) -> dict[str, Any]:
    reg_at = _parse(row.get("last_run_at"))
    store_at = _parse(store.get("pass_finished")) if store else None
    row["reporters"] = sorted(labels)
    # How long one pass may run before it reports again: the deadline the process that
    # ran the last pass enforced. None with no row, or a row that states none (an
    # operator's pass, a pass on a private source).
    row["max_pass_seconds"] = (float(store.get("deadline_s") or 0.0) or None) if store else None
    if store is not None and store_at is not None and (reg_at is None or store_at > reg_at):
        started = _parse(store.get("pass_started"))
        row["last_run_at"] = _iso(store_at)
        row["last_duration_ms"] = (
            int((store_at - started).total_seconds() * 1000) if started is not None else None
        )
        row["last_error"] = str(store.get("error") or "") or None
        row["last_error_kind"] = str(store.get("error_class") or "") or None
        row["consecutive_failures"] = int(store.get("consecutive_failures") or 0)
        row["last_pass_status"] = str(store.get("status") or "ok")
        row["rows_written"] = int(store.get("rows_written") or 0)
        row["items_done"] = int(store.get("items_done") or 0)
        row["items_planned"] = int(store.get("items_planned") or 0)
        row["llm_calls"] = int(store.get("llm_calls") or 0)
        row["spent_usd"] = float(store.get("spent_usd") or 0.0)
        row["partial_failures"] = int(store.get("partial_failures") or 0)
        row["detail"] = str(store.get("detail") or "")
        row["reporting_from"] = str(store.get("instance_label") or "") or "unlabelled process"
        # Where the pass reached and why it ran.
        row["namespace"] = str(store.get("namespace") or "")
        row["trigger"] = str(store.get("trigger") or "")
        row["process"] = str(store.get("process") or "")
        row["build_commit"] = str(store.get("build_commit") or "")
        row["source"] = "store"
        return row
    if reg_at is not None:
        row["last_pass_status"] = "failed" if row.get("last_error") else "ok"
        row["reporting_from"] = _own_label()
        row["source"] = "registry"
        return row
    row["source"] = None
    return row


# --------------------------------------------------------------------------- state

# What `/v1/admin/workers.status` answers as a worker's `state`.
WORKER_STATES = ("healthy", "degraded", "stalled", "disabled", "waiting")


def worker_state(row: dict[str, Any], now: datetime) -> str:
    """The state of one merged row at `now`, the first of these that holds: `disabled`
    (the worker is off in this process), `degraded` (a failure streak, or a last pass that
    failed, timed out or lost a leg), `waiting` (no pass reported), `stalled` (the last
    pass ended longer ago than three of the worker's waits, or than one wait and one whole
    pass when that is longer), `healthy`. A wait is the longer of the interval and the idle
    interval; a worker with neither never stalls."""
    if not row.get("effective"):
        return "disabled"
    if (row.get("consecutive_failures") or 0) > 0:
        return "degraded"
    if row.get("last_pass_status") in ("failed", "timeout", "partial"):
        return "degraded"
    last_run = _parse(row.get("last_run_at"))
    if last_run is None:
        return "waiting"
    bound = stall_bound_s(
        row.get("interval_seconds") or 0,
        row.get("idle_interval_seconds") or 0,
        row.get("max_pass_seconds") or 0,
    )
    if bound is not None and (_utc(now) - last_run).total_seconds() > bound:
        return "stalled"
    return "healthy"


def stall_bound_s(interval_s: float, idle_interval_s: float, max_pass_s: float) -> float | None:
    """The longest a worker may go without finishing a pass: three waits, or one wait and
    one whole pass when that is longer; None for a worker with no cadence. A wait is the
    longer of the interval and the idle interval."""
    cadence = max(interval_s, idle_interval_s)
    if cadence <= 0:
        return None
    # A worker reports when a pass ends, so one whose pass may outlast two waits is given
    # one wait and one whole pass.
    return max(3 * cadence, cadence + max_pass_s)


# --------------------------------------------------------------------------- helpers


def _client() -> Any:
    if _client_override is not None:
        return _client_override
    from server.core.ch import get_client

    return get_client()


def _stamps() -> dict[str, str]:
    try:
        from server.observability.instance import stamps

        return stamps()
    except Exception:  # noqa: BLE001 — a stamp never raises
        return {"instance_label": "", "instance": "", "build_commit": ""}


def _own_label() -> str:
    return _stamps().get("instance_label", "") or "this process"


def _numeric(outcome: dict[str, Any] | None) -> dict[str, int | float]:
    if not outcome:
        return {}
    return {
        str(k): v
        for k, v in outcome.items()
        if isinstance(v, int | float) and not isinstance(v, bool)
    }


def _sum_keys(nums: dict[str, int | float], keys: tuple[str, ...]) -> int:
    total = 0
    for k, v in nums.items():
        if k in keys or any(k.endswith(f"_{s}") for s in keys):
            total += int(v)
    return max(total, 0)


def _clamp(value: Any, cap: int = 2**64 - 1) -> int:
    try:
        return max(min(int(value or 0), cap), 0)
    except (TypeError, ValueError):
        return 0


def _utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _iso(value: Any) -> str | None:
    dt = _parse(value)
    return dt.isoformat() if dt is not None else None


def _parse(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return _utc(value)
    if isinstance(value, int | float):
        return datetime.fromtimestamp(float(value), tz=UTC)
    try:
        return _utc(datetime.fromisoformat(str(value).replace("Z", "+00:00")))
    except ValueError:
        return None


def wall_from_monotonic(started_monotonic: float) -> tuple[datetime, datetime]:
    """`(started, finished)` wall-clock for a pass timed with time.monotonic()."""
    finished = datetime.now(UTC)
    elapsed = max(time.monotonic() - started_monotonic, 0.0)
    return datetime.fromtimestamp(finished.timestamp() - elapsed, tz=UTC), finished


__all__ = [
    "COLUMNS",
    "COUNTS_READING_SQL",
    "COUNTS_READING_WORKER",
    "COUNT_KEYS",
    "HOST_RESUME_CURSOR_SQL",
    "LATEST_SQL",
    "RESUME_CURSOR_SQL",
    "RESUME_CURSORS_SQL",
    "STATUSES",
    "TABLE",
    "TRIGGERS",
    "WORKER_STATES",
    "build_row",
    "classify",
    "counts",
    "counts_reading",
    "detail_text",
    "drain",
    "error_fields",
    "flush",
    "freshest_rows",
    "latest_rows",
    "merge_status",
    "queued",
    "read_resume_cursor",
    "read_resume_cursors",
    "record_manual_pass",
    "record_pass",
    "reset_for_tests",
    "resume_cursor",
    "wall_from_monotonic",
    "worker_state",
]
