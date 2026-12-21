"""Erasure Saga recovery worker.

The erasure Saga (in `erasure/app/saga.py`) can strand a row in
`in_progress` (Control Plane restart mid-Saga) or `failed` (a step fails
closed on a transient backend error). This worker replays such rows from
their last `steps_completed` checkpoint; every step is idempotent, so
replaying past a green step is harmless. After `max_attempts` the row is
marked `failed` permanently and an audit row is emitted for ops review.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, TypedDict

from server.core.error_summary import error_summary
from server.core.errors import caller_text
from server.erasure.domain.failure_reason import (
    ABANDONED_REASON_PREFIX,
    LAST_REASON_SEP,
    caller_reason,
)
from server.erasure.domain.receipts import audit_subject, restamped
from server.erasure.store import stamped
from server.erasure.store.rows import LedgerRow, ResumeRow, VerifyColumns, census_kept
from server.observability import audit, metrics_gauges
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

# The pass deadline: one speaker saga's run (`speaker_saga.SPEAKER_RUN_S`, 600 s) and its
# terminal rows fit, resumed rows run one after another, so no two copies of one run.
MAX_PASS_SECONDS = 900  # not a setting: sized to fit speaker_saga.SPEAKER_RUN_S, as above


@dataclass(frozen=True)
class RecoveryConfig:
    # No checkpoint for this long ⇒ stuck. Well past worst-case step duration.
    stale_threshold_seconds: int = 300
    max_attempts: int = 5
    # Cap per pass so a backlog doesn't monopolize the CH connection.
    batch_size: int = 10


class RecoveryError(TypedDict, total=False):
    """One saga a pass could not resume or abandon; `attempt` is set on a resume."""

    erasure_id: str
    attempt: int
    error: str


@dataclass
class RecoveryResult:
    scanned: int = 0
    resumed: int = 0
    completed: int = 0
    failed_permanently: int = 0
    errors: list[RecoveryError] = field(default_factory=list)
    # Under Postgres: erasures copied into loom.erasure_ledger from ClickHouse's ledger,
    # and ledger rows past LOOM_ERASURE_LEDGER_DAYS swept.
    ledger_copied: int = 0
    ledger_swept: int = 0


async def run_pass(cfg: RecoveryConfig | None = None) -> RecoveryResult:
    """One scan + recovery pass. Idempotent if no stuck Sagas exist."""
    cfg = cfg or RecoveryConfig()
    result = RecoveryResult()

    from server.erasure.store import ledger as erasure_ledger

    with record_pass("erasure_recovery") as rec:
        stuck = await erasure_ledger.list_stuck_in_progress(
            stale_threshold_seconds=cfg.stale_threshold_seconds,
            max_attempts=cfg.max_attempts,
            batch_size=cfg.batch_size,
        )
        result.scanned = len(stuck)

        for row in stuck:
            try:
                if not await _recover_one(row=row, cfg=cfg, result=result):
                    break  # the long session is busy: the rest would wait for it too
            except Exception as e:  # noqa: BLE001 — one saga's terminal write never stops the rest
                _note_abandon_failure(row, e, result)

        # Fail closed: a saga whose abandonment write failed on its last
        # attempt is past the budget `list_stuck_in_progress` reads within;
        # its terminal row and audit are retried here until they land.
        exhausted = await erasure_ledger.list_unabandoned_exhausted(
            stale_threshold_seconds=cfg.stale_threshold_seconds,
            max_attempts=cfg.max_attempts,
            batch_size=cfg.batch_size,
        )
        result.scanned += len(exhausted)
        for row in exhausted:
            try:
                await _abandon(
                    row=row,
                    cfg=cfg,
                    result=result,
                    attempts=int(row["attempts"]),
                    last_error=caller_reason(str(row.get("failure_reason") or "")),
                    completed=set(row.get("steps_completed") or []),
                    verify=_ledger_verify(row),
                )
            except Exception as e:  # noqa: BLE001 — the next pass retries this abandonment
                _note_abandon_failure(row, e, result)

        await _keep_pg_ledger(result, cfg)
        await _publish_saga_states()
        rec.outcome = {
            "scanned": result.scanned,
            "resumed": result.resumed,
            "completed": result.completed,
            "failed_permanently": result.failed_permanently,
            "ledger_copied": result.ledger_copied,
            "ledger_swept": result.ledger_swept,
        }

    if result.scanned:
        log.warning(
            "erasure_recovery: scanned=%d resumed=%d completed=%d failed=%d",
            result.scanned,
            result.resumed,
            result.completed,
            result.failed_permanently,
        )
    return result


async def _publish_saga_states() -> None:
    """The live sagas failed or in progress, by scope type and state, for the gauges
    `LoomErasureBehind` reads."""
    from server.erasure.store import ledger as erasure_ledger

    try:
        states = await erasure_ledger.saga_states()
    except Exception as e:  # noqa: BLE001 — the sagas' recovery above must not fail on it
        log.warning("erasure_recovery: saga states unread: %s", error_summary(e))
        pass_context.note_failure(e, "erasure.saga_states")
        return
    now = datetime.now(UTC)
    metrics_gauges.set_erasure_sagas(
        (s.scope_type, s.state, s.sagas, (now - s.oldest).total_seconds()) for s in states
    )


async def _keep_pg_ledger(result: RecoveryResult, cfg: RecoveryConfig) -> None:
    """Under Postgres, `loom.erasure_ledger` kept whole: the erasures only ClickHouse
    records copied in (`pg_ledger.backfill`), then rows past their days swept."""
    from server.core import pg
    from server.erasure.store import pg_ledger

    if not pg.enabled():
        return
    # Apart: a copy that keeps failing (it reads ClickHouse) must not stop the sweep.
    try:
        result.ledger_copied = await pg_ledger.backfill(cfg.batch_size * 100)
    except Exception as e:  # noqa: BLE001 — the sagas' recovery above must not fail on it
        log.warning("erasure_recovery: the ledger copy failed: %s", error_summary(e))
        pass_context.note_failure(e, "erasure.ledger")
    try:
        result.ledger_swept = await pg_ledger.sweep(cfg.batch_size * 100)
    except Exception as e:  # noqa: BLE001 — the sagas' recovery above must not fail on it
        log.warning("erasure_recovery: the ledger sweep failed: %s", error_summary(e))
        pass_context.note_failure(e, "erasure.ledger")


async def _recover_one(
    *,
    row: ResumeRow,
    cfg: RecoveryConfig,
    result: RecoveryResult,
) -> bool:
    """Resume one Saga on the long Postgres session it reserves first. False, with the
    row left as it is and no attempt counted, when every long session of this process
    is open."""
    from server.erasure.app.saga import run_on_saga_session

    return await run_on_saga_session(
        lambda: _resume_one(row=row, cfg=cfg, result=result),
        busy_log=f"erasure_recovery: no long Postgres session free; id={row['id']} waits",
    )


async def _resume_one(
    *,
    row: ResumeRow,
    cfg: RecoveryConfig,
    result: RecoveryResult,
) -> None:
    """Resume one Saga. A saga error is caught here and counted; an error in
    the abandonment write (checkpoint, audit) propagates to the pass loop,
    which records it and moves on to the next saga."""
    from server.erasure.app.saga import (
        RECOVERY_WORKER_ACTOR,
        audit_namespace,
        input_from_ledger_row,
        request_row_template,
        run_saga,
    )

    erasure_id = str(row["id"])
    prev_attempts = int(row["attempts"])
    new_attempts = prev_attempts + 1
    previously_completed = set(row.get("steps_completed") or [])

    log.info(
        "erasure_recovery resuming id=%s attempt=%d completed=%s",
        erasure_id,
        new_attempts,
        sorted(previously_completed),
    )
    result.resumed += 1

    # What the terminal row keeps if this attempt spends the budget: the last
    # step-named error and the verify columns, not a bare `max_attempts (5)
    # exceeded` that hides the step's reason and reads `residue_count = 0`
    # over live rows.
    out: Any = None
    last_error = caller_reason(str(row.get("failure_reason") or ""))
    completed_now: set[str] = set(previously_completed)

    request_row = None
    try:
        input_obj = input_from_ledger_row(row)
        request_row = request_row_template(
            erasure_id=erasure_id,
            input=input_obj,
            actor=row["actor"],
            requested_at=row["requested_at"],
            attempts=new_attempts,
            mirror_marked=bool(row.get("mirror_marked")),
            reference=str(row.get("reference") or ""),
            detail=str(row.get("detail") or ""),
        )

        skipped = previously_completed
        if not row.get("purge"):
            # A saga an older build started and tombstoned: what its finished steps stamped
            # is residue now, so the steps that own those tables run again in this attempt
            # rather than after a failed one.
            census_scope = "user_id" if input_obj.scope_type == "user_id" else "namespace"
            skipped = previously_completed - stamped.owner_steps(census_scope)
        out = await run_saga(
            input=input_obj,
            row=request_row,
            erasure_id=erasure_id,
            requested_at=row["requested_at"],
            previously_completed=skipped,
            # The last census: its tables' owner steps re-run
            # even though the checkpoint names them.
            residue=row.get("residue"),
        )
        if out.status == "completed":
            result.completed += 1
            await audit.emit(
                event_type="erasure.recovered",
                org=input_obj.org,
                namespace=audit_namespace(input_obj.scope_type, input_obj.scope_value),
                actor=RECOVERY_WORKER_ACTOR,
                subject=audit_subject(
                    request_row,
                    {
                        "erasure_id": erasure_id,
                        "attempts": new_attempts,
                        "previously_completed": sorted(previously_completed),
                    },
                ),
                request_id=erasure_id,
            )
        else:
            # out.status == "failed" already wrote its own checkpoint (step
            # reason + census tail); the row keeps getting picked up until
            # max_attempts. "in_progress": another run of the saga holds a step's
            # claim and is still working, and writes the row itself.
            last_error = out.failure_reason or last_error
            completed_now |= set(out.steps_completed or [])
    except Exception as e:
        log.exception("erasure_recovery raised on id=%s", erasure_id)
        # The ledger's reason reaches the requester: `caller_text`'s kind, or a Loom
        # error's code and message. The text is in the server log (the line above).
        last_error = caller_text(e)
        result.errors.append(
            {"erasure_id": erasure_id, "attempt": new_attempts, "error": f"{type(e).__name__}: {e}"}
        )

    if request_row is not None and request_row.get("mirror_marked"):
        row["mirror_marked"] = True
    if request_row is not None:  # the stores this attempt reached, for the terminal row
        row["detail"] = request_row["detail"]
    # The attempts the saga left: one less when it gave the attempt back
    # (`saga._gives_back_attempt`).
    attempts = int(request_row["attempts"]) if request_row is not None else new_attempts

    # Permanent-fail once attempts hit max and the Saga failed (not completed, nor left
    # to another run of it).
    if attempts >= cfg.max_attempts and (out is None or out.status == "failed"):
        from server.erasure.app.saga import verify_columns_from_output

        if out is not None:  # this attempt's end, which stamped the stores it reached
            row["completed_at"] = out.completed_at
        await _abandon(
            row=row,
            cfg=cfg,
            result=result,
            attempts=attempts,
            last_error=last_error,
            completed=completed_now,
            verify=verify_columns_from_output(out),
        )


def _ledger_verify(row: LedgerRow) -> VerifyColumns:
    """The last census on an exhausted saga's ledger row, for its terminal row; empty
    when no census ran, or it found nothing and left a store uncounted (`census_kept`)."""
    out = VerifyColumns()
    if not census_kept(row.get("verified_at"), row.get("residue_count")):
        return out
    if "residue_count" in row:
        out["residue_count"] = row["residue_count"]
    if "residue" in row:
        out["residue"] = row["residue"]
    if "census" in row:
        out["census"] = row["census"]
    out["verified_at"] = row.get("verified_at")
    return out


def _note_abandon_failure(row: ResumeRow, e: Exception, result: RecoveryResult) -> None:
    log.exception("erasure_recovery: terminal write failed on id=%s", row.get("id"))
    result.errors.append({"erasure_id": str(row.get("id")), "error": repr(e)[:512]})
    pass_context.note_failure(e, "erasure.abandon")


async def _abandon(
    *,
    row: ResumeRow,
    cfg: RecoveryConfig,
    result: RecoveryResult,
    attempts: int,
    last_error: str,
    completed: set[str],
    verify: VerifyColumns,
) -> None:
    """Record a saga as abandoned: the `erasure.abandoned` audit row, then the
    terminal `failed` checkpoint whose reason starts with
    ABANDONED_REASON_PREFIX. The checkpoint lands last because it is what
    stops `list_unabandoned_exhausted` from returning the saga: a failure
    between the two re-runs both next pass (an audit row may repeat; one is
    never missing). A speaker saga then hands back the removal requests it took
    (`speaker_saga.after_abandoned`)."""
    from server.erasure.app.saga import (
        RECOVERY_WORKER_ACTOR,
        audit_namespace,
        checkpoint,
        input_from_ledger_row,
        request_row_template,
    )

    erasure_id = str(row["id"])
    reason = f"{ABANDONED_REASON_PREFIX}{cfg.max_attempts}) exceeded"
    if last_error:
        reason = f"{reason}{LAST_REASON_SEP}{last_error}"
    await audit.emit(
        event_type="erasure.abandoned",
        org=row["org"],
        namespace=audit_namespace(str(row["scope_type"]), str(row["scope_value"])),
        actor=RECOVERY_WORKER_ACTOR,
        subject=audit_subject(
            row,
            {
                "erasure_id": erasure_id,
                "attempts": attempts,
                "completed_steps": sorted(completed),
                "reason": "max_attempts exceeded",
                "last_error": last_error[:512],
                "residue_count": int(verify.get("residue_count", 0) or 0),
            },
        ),
        request_id=erasure_id,
    )
    abandoned_at = datetime.now(UTC).replace(tzinfo=None)
    await checkpoint(
        row=request_row_template(
            erasure_id=erasure_id,
            input=input_from_ledger_row(row),
            actor=row["actor"],
            requested_at=row["requested_at"],
            attempts=attempts,
            mirror_marked=bool(row.get("mirror_marked")),
            reference=str(row.get("reference") or ""),
            # The last run's stores reached, read under the abandoned row's time.
            detail=restamped(str(row.get("detail") or ""), row.get("completed_at"), abandoned_at),
        ),
        status="failed",
        steps_completed=sorted(completed),
        current_step=len(completed),
        failure_reason=reason,
        completed_at=abandoned_at,
        extra=verify,
    )
    result.failed_permanently += 1
    from server.core import pg

    if pg.enabled():
        from server.erasure.store import pg_ledger

        # After the checkpoint, as it is the record; a miss is copied by `backfill`.
        try:
            await pg_ledger.abandon(str(row["org"]), erasure_id, abandoned_at)
        except Exception as e:  # noqa: BLE001 — `pg_ledger.backfill` copies it next pass
            pass_context.note_failure(e, "erasure.ledger")
    if row["scope_type"] == "speaker":
        from server.erasure.app import speaker_saga

        await speaker_saga.after_abandoned(str(row["org"]), erasure_id)


__all__ = ["RecoveryConfig", "RecoveryResult", "run_pass"]
