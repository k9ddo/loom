"""The `knowledge_source_requests` worker: starts the turn of a document source a sync
request waits on within a minute, without waiting for the sync worker's pass.

`knowledge.source.sync_now` and an update that asks for a full sync leave a marker beside
the request (`sources.start_soon`, `store.source_requests`). A pass scans the pending
markers of every org once, from its resume cursor, and walks them in key order until
its time is spent. A marker costs no read while its earliest next try (kept in this
process) is ahead, while the prompt turns' shared document allowance of this sync
interval is spent, and while another process holds the source's turn lease. Otherwise
the pass runs the sync worker's own turn on the source (`source_sync._sync_one` with
`prompt`), which settles the marker under the namespace's sources lease
(`source_sync._prompt_start`): a marker with no request, or for a source whose last turn
did not end ok, starts no turn, so a failing source gets no more provider requests than
polling gives it. A marker waits while the gap since the source's last turn has not
passed, and for a sync interval after a turn that served a request and found nothing to
write; a waiting marker is read again after one gap at most, since a person's request
ends that hold. While an embedder, extractor or store outage holds this process's
passes (`dependency_holds`), a pass starts no turn.

All prompt turns together handle `knowledge_source_sync_documents_per_pass` documents
per sync interval, counted in this process, so the turns of a deployment handle at most
twice that setting per interval however many sources are asked for. A prompt turn mines
nothing: mining stays with the sync worker's pass.

The worker stopped, or a marker lost, costs latency only: the request is
`requested_at` in the source's sync state, which the sync worker's pass serves.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field

from server.code.app.index import repo_registry
from server.code.domain.index.repos import require_registry_read
from server.core import leases, org_registry
from server.knowledge.app import dependency_holds, source_sync
from server.knowledge.domain.sources import CUT_TIME, KnowledgeSource, turn_lease_name
from server.knowledge.store import source_requests as markers
from server.settings import settings
from server.workers import pass_context

log = logging.getLogger(__name__)

WORKER = source_sync.REQUEST_WORKER
_START = ("", "", "")


@dataclass
class _Process:
    """What the worker keeps between its passes in one process. A restart loses it and
    costs one read of each waiting marker."""

    # A waiting marker's earliest next try, on the monotonic clock.
    not_before: dict[tuple[str, str, str], float] = field(default_factory=dict)
    # The sync interval the allowance is counted in, and the documents spent in it.
    window_started: float = float("-inf")
    spent: int = 0

    def allowance(self, now: float) -> int:
        """Documents the prompt turns may still handle in this sync interval."""
        if now - self.window_started >= float(settings.knowledge_source_sync_interval_seconds):
            self.window_started, self.spent = now, 0
        return max(0, int(settings.knowledge_source_sync_documents_per_pass) - self.spent)


_PROCESS = _Process()


def _after() -> tuple[str, str, str]:
    """The marker the previous pass walked last; the start for none, or for a cursor
    that is not three strings."""
    try:
        value = json.loads(pass_context.resume_cursor() or "null")
    except ValueError:
        return _START
    if isinstance(value, list) and len(value) == 3 and all(isinstance(v, str) for v in value):
        return value[0], value[1], value[2]
    return _START


async def run_once() -> source_sync.PassResult:
    """One pass: a scan of the pending markers past the cursor, then each in key order."""
    process = _PROCESS
    now = time.monotonic()
    allowed = process.allowance(now)
    run = source_sync.Pass(budget=source_sync._budget(), left=allowed)
    result = source_sync.PassResult()
    process.not_before = {k: at for k, at in process.not_before.items() if at > now}
    # A marker of an org that is not active on this cell stays, for a pass once it is.
    refused = await org_registry.work_refused()
    page = [] if refused is None else await markers.page(_after())
    result.sources = len(page)
    if page:
        # A turn tags its documents from the repository registry, as the sync pass's
        # turns do: refreshed when stale, and no turn runs while it was never read.
        await repo_registry.refresh_db_repos()
        require_registry_read()
    try:
        for marker in page:
            if run.budget.exhausted():
                result.cut_on(CUT_TIME)
                break
            if dependency_holds.held_shared() is not None:
                break  # an outage holds every turn: the next pass starts at this marker
            # The next pass scans past the last marker walked, served or not.
            pass_context.set_cursor(json.dumps(list(marker)))
            if org_registry.takes_work(marker[0], refused):
                await _serve(marker, run, result, process)
        else:
            if len(page) < markers.PAGE_SIZE:
                # The walk reached the end: the next pass scans from the start.
                pass_context.set_cursor(json.dumps(list(_START)))
    finally:
        process.spent += allowed - run.left
    result.turns.note("sync", set())
    return result


async def _serve(
    marker: tuple[str, str, str],
    run: source_sync.Pass,
    result: source_sync.PassResult,
    process: _Process,
) -> None:
    """One marker: nothing while it waits, the allowance is spent or another process
    holds its source's turn; else the source's turn, or the marker's settlement."""
    org, namespace, name = marker
    if process.not_before.get(marker, 0.0) > time.monotonic() or run.left <= 0:
        return
    if await leases.has_live_holder(turn_lease_name(org, namespace, name)):
        return
    # The marker's key is all the pass knows of the source; the turn reads the rest.
    src = KnowledgeSource(org=org, namespace=namespace, name=name, kind="", source_id="")
    try:
        await source_sync._sync_one(src, run, result, prompt=True)
    except source_sync.NoPromptTurn as held:
        if held.wait_s > 0:
            # At most a gap: a person's request ends a hold, which outlasts the gap.
            gap_s = float(settings.knowledge_source_sync_request_gap_seconds)
            process.not_before[marker] = time.monotonic() + min(held.wait_s, gap_s)
