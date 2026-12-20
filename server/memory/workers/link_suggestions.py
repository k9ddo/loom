"""Make the link and kind suggestions the coding captures' jobs owe: one model call per job,
up to `memory_link_suggestions_concurrency` at once
(`server.memory.app.link_suggestions.run_job`). A job is claimed under a lease and the
claim read back before the call, so two replicas seldom pay for one job. The gate, the
job's states and the cost cap are in docs/architecture/memory-architecture.md (link
suggestions). Leader-only, like every worker.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from server.core import org_registry
from server.core.ch import set_query_tag
from server.core.datetimes import naive_utc_now
from server.core.errors import LLMDisabledError, caller_text
from server.llm import customer
from server.memory.app import link_suggestions as suggestions
from server.memory.domain import link_suggestions as domain
from server.memory.store import link_suggestions as store
from server.memory.store.link_suggestions import Job
from server.settings import settings
from server.workers import pass_context
from server.workers.holds import hold_seconds
from server.workers.status import log_pass_errors, record_pass

log = logging.getLogger(__name__)

NAME = "link_suggestions"
# The counts a pass reports, each a number of jobs but the last, its capped namespaces.
COUNTS = ("done", "skipped", "failed", "suggested", "capped_namespaces")


@dataclass
class _Pass:
    """What the jobs of one pass share, all set before the first job runs."""

    # The orgs not active on this cell (`org_registry.work_refused`).
    inactive: Collection[str] = ()
    now: datetime = field(default_factory=naive_utc_now)
    # (org, namespace) -> whether the pass's cost cap is reached there.
    over: Mapping[tuple[str, str], bool] = field(default_factory=dict)
    # The orgs whose model calls are switched off.
    off: Collection[str] = frozenset()
    errors: list[str] = field(default_factory=list)
    counts: Counter[str] = field(default_factory=Counter)

    def outcome(self) -> dict[str, Any]:
        return {k: int(self.counts[k]) for k in COUNTS}


async def _end(p: _Pass, job: Job, state: domain.JobState, reason: str, **counts: Any) -> None:
    """Write the job's last version, in `state` for `reason`, and count it."""
    await store.put_jobs(
        [store.job_version(job, now=naive_utc_now(), state=state, skip_reason=reason, **counts)]
    )
    p.counts[state] += 1


async def _sweep_stale(p: _Pass) -> None:
    """End the jobs still owed or running past the due read's window as skipped, `stale`:
    no pass takes them any more, and the TTL drops them. Each is read again in sequence
    first and left when it is gone or has a newer version, as `_run_one` leaves a job."""
    stale = [
        Job.from_row(r)
        for r in await store.stale_jobs(now=p.now)
        if org_registry.takes_work(str(r["org"]), p.inactive)
    ]
    newest = await store.newest_versions([(j.org, j.namespace, j.capture_id) for j in stale])
    now = naive_utc_now()
    ended = [
        store.job_version(j, now=now, state="skipped", skip_reason="stale")
        for j in stale
        if newest.get((j.org, j.namespace, j.capture_id)) == j.version
    ]
    await store.put_jobs(ended)
    p.counts["skipped"] += len(ended)


async def _skip(p: _Pass, job: Job) -> tuple[domain.JobState, str] | None:
    """How a due job ends without a call, or None when it is called: out of attempts (a
    pass cut mid-call spends one too), its namespace over the pass's cap, or its org's
    model calls off. The cap is read again here, as the jobs in flight at once can cross
    it together, after the calls finished so far are flushed. A failed read raises: an
    unread spend is no reached cap, and the job waits for the next pass."""
    from server.observability.budget import operation_over_share
    from server.observability.events import get_emitter

    if job.attempts >= domain.MAX_ATTEMPTS:
        return "failed", "error"
    if p.over.get((job.org, job.namespace)):
        return "skipped", "capped"
    if job.org in p.off:
        return "skipped", "model_calls_off"
    await get_emitter().flush_now()
    if await operation_over_share(
        job.org,
        job.namespace,
        **suggestions.cap_args(),
        user_id=job.user_id,
        serve="uncached",
    ):
        return "skipped", "capped"
    return None


async def _owe(job: Job, wait: timedelta, **changes: Any) -> None:
    """Leave `job` owed again, due `wait` from now."""
    now = naive_utc_now()
    await store.put_jobs(
        [store.job_version(job, now=now, state="owed", lease_until=now + wait, **changes)]
    )


async def _run_one(p: _Pass, row: Mapping[str, Any]) -> None:
    """Run one due job unless its org is not active or it ends without a call (`_skip`):
    read it again, claim it, read the claim back, then call. A hold leaves it owed with no
    attempt spent until the hold ends; an error leaves it owed after a backoff, until its
    attempts run out."""
    from server.observability import cost_accumulator
    from server.workers.cost_event import emit_worker_cost_event_for

    job = Job.from_row(row)
    # LOOM_LLM_PROVIDER=none reached mid-pass: the job stays owed as it is, unclaimed.
    if not org_registry.takes_work(job.org, p.inactive) or settings.llm_disabled():
        return
    ended = await _skip(p, job)
    # Read last before any write: the insert of a job a user erasure deleted since the due
    # read would bring it back, with the erased person's principals.
    current = await store.job(job.org, job.namespace, job.capture_id)
    if current is None or current["version"] != job.version:
        return  # erased, or taken by another pass, since the due read
    if ended:
        await _end(p, job, *ended)
        return
    claimed_row = store.job_version(
        job,
        now=naive_utc_now(),
        state="running",
        attempts=job.attempts + 1,
        lease_until=p.now + domain.LEASE,
    )
    await store.put_jobs([claimed_row])
    current = await store.job(job.org, job.namespace, job.capture_id)
    if current is None or current["version"] != claimed_row["version"]:
        return  # another replica claimed it between the two reads
    claimed = Job.from_row(claimed_row)
    started = time.monotonic()
    # Each job's call bills its own namespace, which the cap reads. The job runs in its
    # own task, so the accumulator is this job's alone.
    cost_accumulator.begin_op()
    try:
        outcome = await suggestions.run_job(claimed)
        await _end(
            p,
            claimed,
            outcome.state,
            outcome.reason,
            suggested=outcome.n,
            tokens_in=outcome.tokens_in,
            tokens_out=outcome.tokens_out,
            model=outcome.model,
        )
        p.counts["suggested"] += outcome.n
    except (*customer.HOLDS, *customer.GROUP_HOLDS) as e:
        # Held: the attempt given back, and not taken again before the hold ends.
        await _owe(claimed, timedelta(seconds=hold_seconds(e)), attempts=job.attempts)
    except LLMDisabledError:
        # LOOM_LLM_PROVIDER=none took effect after the claim: no call was made, so the
        # attempt is given back and the job is due again once an LLM is in force.
        await _owe(claimed, timedelta(0), attempts=job.attempts)
    except suggestions.JobFailed as e:
        await _end(p, claimed, "failed", e.reason)
    except Exception as e:  # noqa: BLE001 — one job's failure must not stop the pass
        log.warning(
            "link_suggestions: %s/%s/%s failed: %s: %s",
            job.org,
            job.namespace,
            job.capture_id,
            type(e).__name__,
            e,
        )
        p.errors.append(f"{job.namespace}/{job.capture_id}: {caller_text(e)}")
        if claimed.attempts >= domain.MAX_ATTEMPTS:
            await _end(p, claimed, "failed", "error")
        else:
            await _owe(claimed, domain.BACKOFF * claimed.attempts)
    finally:
        emit_worker_cost_event_for(
            org=job.org,
            namespace=job.namespace,
            operation=suggestions.OPERATION,
            started=started,
            agent=job.agent,
            user_id=job.user_id,
            session_id=job.session_id,
        )


def _idle(p: _Pass, rec: Any) -> dict[str, Any]:
    pass_context.mark_idle()
    rec.outcome = outcome = p.outcome()
    return outcome


async def run_pass() -> dict[str, Any]:
    from server.observability.budget import namespaces_over_share

    set_query_tag(f"worker.{NAME}")
    p = _Pass()
    with record_pass(NAME) as rec:
        # Read every pass: the setting is live, and a key may come or go.
        if not settings.memory_link_suggestions_enabled or suggestions.model_missing():
            return _idle(p, rec)
        refused = await org_registry.work_refused()
        if refused is None:  # a shut cell gate: nothing may be taken
            return _idle(p, rec)
        p.inactive = refused
        p.now = naive_utc_now()
        await _sweep_stale(p)
        jobs = await store.due_jobs(limit=domain.DUE_BATCH, exclude_orgs=sorted(refused), now=p.now)
        if not jobs:
            return _idle(p, rec)
        pairs = sorted({(str(j["org"]), str(j["namespace"])) for j in jobs})
        # A failed read ends the pass: every job stays owed for the next one.
        p.over = await namespaces_over_share(pairs, **suggestions.cap_args())
        p.counts["capped_namespaces"] = sum(p.over.values())
        p.off = await customer.switched_off_orgs()
        slots = asyncio.Semaphore(int(settings.memory_link_suggestions_concurrency))

        async def guarded(row: Mapping[str, Any]) -> None:
            async with slots:
                try:
                    await _run_one(p, row)
                except Exception as e:  # noqa: BLE001 — one job's error must not cancel the others' paid calls
                    log.warning(
                        "link_suggestions: %s/%s/%s failed: %s: %s",
                        row["org"],
                        row["namespace"],
                        row["capture_id"],
                        type(e).__name__,
                        e,
                    )
                    p.errors.append(f"{row['namespace']}/{row['capture_id']}: {caller_text(e)}")

        # The group waits for every job, so the pass never ends while one still writes.
        async with asyncio.TaskGroup() as group:
            for row in jobs:
                group.create_task(guarded(row))
        rec.outcome = p.outcome()
        pass_context.public_counts(**rec.outcome)
        log.info("%s: %s", NAME, " ".join(f"{k}={v}" for k, v in rec.outcome.items()))
        log_pass_errors(log, NAME, p.errors)
    return rec.outcome


__all__ = ["NAME", "run_pass"]
