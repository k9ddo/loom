"""A code namespace being erased, on best effort: writers skip it when their work on it
starts, and its purge refuses, retryably, while work begun before the erasure was
recorded may still write it. `verify.residue` finds what this misses."""

from __future__ import annotations

import logging
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from server.core import leases
from server.core.ch_params import chunks
from server.core.errors import OverloadedError
from server.settings import settings

log = logging.getLogger(__name__)
# Their passes hold the entry lock, which names the namespace they are on.
_ENTRY_LOCKED = frozenset({"code_scip_full", "code_scip_delta"})


def _now() -> datetime:
    """The current time (a seam: a test sets the instant a deadline is compared at)."""
    return datetime.now(UTC)


async def being_erased(org: str, namespace: str, since: int | None = None) -> bool:
    """Whether an erasure that may reach `namespace` had not finished by `since`, the
    second the caller's work began (now when None): one that is unfinished, and one that
    completed after that second. Work that was held up asks with the second it began
    before it writes, and so writes nothing into a namespace an erasure purged in
    between. True too when the ledger cannot be read: no work starts that the purge may
    miss."""
    try:
        return bool(await reaching(org, namespace, since))
    except Exception as e:  # noqa: BLE001 — the pass goes on with the other namespaces
        log.warning("%s/%s: erasure ledger not read, skipped: %s", org, namespace, type(e).__name__)
        return True


async def refuse_erased(org: str, namespace: str, what: str) -> None:
    """ErasureRunningError while an unfinished erasure may reach the namespace; the
    ledger read's own error when it cannot be read, so a request answers what failed."""
    from server.core.errors import ErasureRunningError

    if rows := await reaching(org, namespace):
        raise ErasureRunningError(
            f"{org}/{namespace} is being erased (erasure {rows[0]['erasure_id']}); "
            f"send {what} after that"
        )


async def reaching(org: str, namespace: str, since: int | None = None) -> list[dict[str, Any]]:
    """The erasures that may reach the namespace and had not finished by `since` (now
    when None) (`unfinished_reaching` rows)."""
    from server.erasure.app import ledger_reads
    from server.erasure.domain.scopes import may_cover

    since = int(time.time()) if since is None else int(since)
    margin = ledger_reads.LEDGER_CLOCK_MARGIN_S
    rows = await ledger_reads.unfinished_reaching(
        org, namespace, "", since, margin, skip_abandoned=True
    )
    return [r for r in rows if may_cover(str(r["scope_type"]), str(r["scope_value"]), namespace)]


def _longest_wait(name: str, row: dict[str, Any]) -> timedelta:
    """The longest the supervisor of worker `name` sleeps between the end of a pass and the
    start of the next: its interval, its idle or behind interval, a retry backoff (never
    past `worker_backoff_cap_s`). Read from the worker's own spec and the settings; the row's
    interval stands for a worker the registry does not know."""
    from server.workers import registry

    seconds = [float(row.get("interval_s") or 0), float(settings.worker_backoff_cap_s)]
    try:
        spec = registry.worker_spec(name)
    except (StopIteration, ImportError):
        return timedelta(seconds=max(seconds))
    seconds += [
        float(spec.interval_seconds),
        float(spec.idle_interval_seconds or 0),
        float(spec.behind_interval_seconds or 0),
    ]
    return timedelta(seconds=max(seconds))


async def _pass_begun_before(recorded: datetime) -> str:
    """A code worker whose newest pass row finished an interval (none after a failure) before
    the erasure, so its next pass may have begun by then, and whose deadline is not past. An
    enabled one with no finished row (its first pass, while a supervisor reports) counts the
    same way, and so does one whose newest row is older than the bound below when this
    deployment runs workers outside this process: that row's supervisor, or another pod's,
    may have restarted and be mid the first pass that will replace that row.
    `recorded` is the second the erasure was recorded in, so a pass due anywhere in
    that second counts as begun before it. A worker whose newest row is older than the
    longest wait before its next pass, that pass's deadline and one more interval has
    stopped and holds nothing — unless the deployment runs workers in more than one
    process: there, the pass a restarted supervisor is running may be on a pod this
    process cannot see, and only a deployment that runs every worker in this process can
    rule it out, so the row keeps the deadline hold until that deadline is past.
    A status store that cannot be read refuses, retryably, since nothing is then known."""
    from server.workers import registry, status_store

    try:
        all_rows = await status_store.latest_rows(strict=True)
    except Exception as e:
        raise OverloadedError(
            f"worker state unknown ({type(e).__name__}); the code index is purged once it "
            "can be read: the recovery worker retries the erasure, or repeat it",
            retry_after_s=60,
        ) from e
    rows = [r for r in all_rows if r.get("trigger") != "manual"]
    newest = {r["worker"]: r for r in sorted(rows, key=lambda r: r.get("pass_finished") or "")}
    # Only this process's own enable switches say what runs elsewhere when nothing runs
    # outside this process (chDB); on a server a workers pod runs what this process does
    # not, and its switches are invisible here. Where nothing runs elsewhere, a code
    # worker this process does not run has no pass in flight: the last row it wrote
    # before its switch was turned off only gets older.
    here_only = registry.runs_nowhere_else()
    if here_only:
        running = set(registry.enabled_worker_names())
        newest = {name: row for name, row in newest.items() if name in running}
    now, by = _now(), recorded + timedelta(seconds=1)  # recorded before `by`
    stale: set[str] = set()
    for name, row in sorted(newest.items()):
        if not name.startswith("code_") or name in _ENTRY_LOCKED or not row["pass_finished"]:
            continue
        rest = row.get("interval_s") if row.get("status") in ("ok", "idle", "partial") else 0
        began_by = datetime.fromisoformat(row["pass_finished"]) + timedelta(seconds=rest or 0)
        deadline = timedelta(seconds=row["deadline_s"] or 0)
        # A live worker starts its next pass after the longest wait its supervisor can take
        # (the interval, the idle or behind interval, a retry backoff), plus an interval of
        # slack for a late start, and writes a row when that pass ends, at the deadline at
        # the latest. A newest row older than that is a worker that stopped, so no pass of
        # it is in flight.
        wait = _longest_wait(str(name), row)
        slack = timedelta(seconds=row.get("interval_s") or 0)
        stopped = by >= datetime.fromisoformat(row["pass_finished"]) + wait + deadline + slack
        if stopped:
            stale.add(str(name))
            # The row proves only that the process which wrote it is gone. Where workers
            # run outside this process, a supervisor this one cannot see may have
            # restarted and be mid the first pass that will replace that row, so the row
            # keeps the deadline hold like an enabled worker with no row, released past it.
            if not here_only and now < by + deadline:
                return str(name)
        elif began_by < by and now < by + deadline:
            return str(name)
    if not rows:  # no supervisor reports here, so no worker can be in its first pass
        return ""
    # A stale row reached here only where nothing runs outside this process: the worker
    # is enabled here, so this process's own supervisor may have restarted and be mid
    # the first pass that will replace that row, and it counts like an enabled worker
    # with no row.
    finished = {n for n, r in newest.items() if r.get("pass_finished") and n not in stale}
    for spec in registry.enabled_workers():
        if spec.name.startswith("code_") and spec.name not in _ENTRY_LOCKED | finished:
            if now < by + timedelta(seconds=spec.deadline_seconds()):
                return spec.name
    return ""


async def _written(org: str, namespaces: Sequence[str]) -> tuple[set[str], set[str]]:
    """Of `namespaces`, (those that hold an index-state row, those that hold a staged
    batch of a shipped index), in one sequentially consistent read. Work may still
    write a namespace of either kind: an entry's first shipment has a batch row before
    the entry has any state."""
    from server.core.ch import get_client, sequential_reads

    with sequential_reads():
        rows = await get_client().query_all(
            """
            SELECT namespace, 'state' AS held FROM loom.code_index_state
            WHERE org = {org:String} AND namespace IN {ns:Array(String)}
            GROUP BY namespace
            UNION ALL
            SELECT namespace, 'batch' AS held FROM loom.code_paths_batches
            WHERE org = {org:String} AND namespace IN {ns:Array(String)}
            GROUP BY namespace
            """,
            params={"org": org, "ns": list(namespaces)},
        )
    indexed = {str(r["namespace"]) for r in rows if r["held"] == "state"}
    return indexed, {str(r["namespace"]) for r in rows if r["held"] == "batch"}


async def _holder(org: str, namespaces: Sequence[str], recorded: datetime) -> str:
    """What may still write one of `namespaces`, '' when nothing is known to.

    A shipment's upload (`code.paths_ingest`) asks the erasure ledger again under its
    lease, right before it stores a row, so one that reaches that point after the
    erasure was recorded stores nothing. One that passed it before may still be
    writing. A start writes under the namespace's start lease, which is looked for on
    every namespace asked: a first shipment's namespace holds no row yet. A part writes
    under a lease of its own, and its insert ends with that lease, so a namespace that
    holds a batch is held until that long, and the ledger's clock margin, have passed
    since the second the erasure was recorded in.

    A namespace that holds no batch row has no part on its way. Under its lease a part
    is stored only for a batch whose row is there and was started at most
    `PARTS_WINDOW_DAYS` days ago (`code.paths_ingest`), and that row lasts thirty days:
    it is still there when the part lands, and for weeks after.

    Under the Postgres authority a shipment writes no batch row here: its batch is a job,
    and a part is stored under the job's upload lease, which `pg_cell_jobs.delete`'s fence
    reports and waits out before this step, so no part wait applies. The start lease is
    still looked for: a refused header's record on the ingest tier is written under it in
    both modes (`_record_refusal`)."""
    from server.code.app.index.entry_lock import entry_lease_name
    from server.code.app.ingest import refresh_lease_name
    from server.code.app.paths_ingest import PART_LEASE_TTL_S, start_lease_name
    from server.erasure.app.ledger_reads import LEDGER_CLOCK_MARGIN_S

    indexed, shipped = await _written(org, namespaces)
    starts = {start_lease_name(org, ns): ns for ns in sorted(set(namespaces))}
    for page in chunks(list(starts)):
        if held := await leases.any_live(page):
            return f"a shipment upload is starting a batch of {starts[held]!r}"
    for ns in sorted(indexed):
        if await leases.has_live_holder(entry_lease_name(org, ns)):
            return f"a compiler-tier pass holds the entry lock of {ns!r}"
        if await leases.has_live_holder(refresh_lease_name(org, ns)):
            return f"a code.refresh pass is indexing {ns!r}"
    landed_by = recorded + timedelta(seconds=1 + PART_LEASE_TTL_S + LEDGER_CLOCK_MARGIN_S)
    if shipped and _now() < landed_by:
        ns = min(shipped)
        return f"a shipment upload that began before the erasure may still be writing {ns!r}"
    if indexed and (worker := await _pass_begun_before(recorded)):
        return f"a {worker} pass that began before the erasure may still be writing"
    return ""


async def refuse_while_in_use(org: str, namespaces: Sequence[str], recorded: datetime) -> None:
    """OVERLOADED while work begun before the erasure was `recorded` may still write."""
    if held := await _holder(org, namespaces, recorded):
        raise OverloadedError(
            f"{held}; the code index is purged once that ends: the recovery worker retries "
            "the erasure, or repeat it",
            retry_after_s=60,
        )
