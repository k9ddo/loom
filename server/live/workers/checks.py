"""Run each live source's checklist again once its last run is `live_registration_recheck_s`
old, the longest unchecked first, and count the live sources that do not serve (refused,
or past their check's age) in a gauge.

A re-check starts only while the pass has `RECHECK_NEEDS_S` left before its deadline, and
holds a per-registration claim sized from the checklist's bound, so a slow target ends its
own re-check, never the pass; the registrations left over lead the next pass. Under
`enforce` with the implicit listing on, a pass checks nothing while the process has not
read the approved live hosts (`egress_hosts.unread`), as `sources.recheck` refuses then.
"""

from __future__ import annotations

from typing import Final

from server.core import leases, org_registry
from server.live.app import egress_hosts, engines
from server.live.app import sources as sources_app
from server.live.store import sources
from server.observability import metrics
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

# not a setting: one re-check's claim block (the checklist's bound and its write) and spare
RECHECK_NEEDS_S: Final = sources_app.CHECKLIST_S + 20
# not a setting: a memory bound on the registrations one pass reads
_DUE_MAX: Final = 500


async def run_pass() -> dict[str, int]:
    result = {"checked": 0, "refused": 0}
    if egress_hosts.unread():
        return result
    refused_orgs = await org_registry.work_refused()
    if refused_orgs is None:  # a shut cell gate: nothing may be taken
        return result
    due = await sources.due_for_check(
        settings.live_registration_recheck_s, refused=refused_orgs, limit=_DUE_MAX
    )
    refused, stale = await sources.unsafe_counts(settings.live_registration_check_max_age_s)
    metrics.set_live_registrations_unsafe(refused + stale)
    with record_pass("live_registration_check") as rec:
        rec.outcome = result
        for row in due:
            pass_context.check_stop()
            if pass_context.time_left() < RECHECK_NEEDS_S:
                break  # the rest lead due_for_check on the next pass
            org, ns, name = str(row["org"]), str(row["namespace"]), str(row["source_name"])
            if not org_registry.takes_work(org, refused_orgs):
                continue
            if engines.adapter(str(row["engine"])) is None:
                continue  # an engine this build does not serve: nothing is written
            pass_context.set_namespace(f"{org}/{ns}")
            try:
                # The try holds the whole claim: a block cut past its share of the TTL
                # raises ClaimExpired as it exits, which ends this registration only.
                async with leases.holding(
                    f"live.check/{org}/{ns}/{name}",
                    ttl_s=leases.claim_ttl_s(sources_app.CHECKLIST_S + 10),
                ) as held:
                    if not held:
                        continue
                    out = await sources_app.recheck(org, ns, name, notify=True)
                if out is not None:
                    result["checked"] += 1
                    result["refused"] += out["check_state"] == "refused"
            except Exception as e:  # noqa: BLE001 — one registration (a cut claim or run included) must not stop the pass
                pass_context.note_failure(e, "live registration check")
    if not due:
        pass_context.mark_idle()
    return result
