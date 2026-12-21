"""The hosts the outbound host check lists for an org's live calls while
`outbound_hosts_implicit` is true: those of the org's live sources whose spec is approved,
read from the registrations and never written to `outbound_hosts_allowlist`, which is the
operator's. With the setting false the check lists none of them: the reads go on, so they
are at hand when it turns true, and nothing here adds a host or waits for one.

Every server and workers process reads them (`refresh`) before it serves and every 30 s
after, and an approval lists its source's hosts on the process that made it at once
(`note_approved`), so every other process lists a newly approved host within 30 s and a
removed source's hosts leave at the next read. Until a read succeeds none of them is
listed, so under `enforce` a check refuses them, and a re-check writes no verdict then
(`unread`): a refused state would stand until the source's next re-check. Only
`registrations.vet`, the vetting of a live source's host, asks the check with its org, so
no other client and no other org reaches them. The golden check an approval runs vets
every host the approval lists first (`checklist.check_spec`), so under `enforce` it lists
none the check refuses.

`pending_hosts` is what a spec answer lists: the source's hosts that approving it would
add, read against the check as it is when the answer is made, and none where an approval
adds no host.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Final

from server.core import hosts
from server.core.ch import query_tag, set_query_tag
from server.live.app import registrations
from server.live.domain.model import SourceRow
from server.settings import settings

log = logging.getLogger(__name__)

# not a setting: the time the docs give every process to list a newly approved host
REFRESH_S: Final = 30.0
_TAG: Final = "live.egress_hosts_refresh"
# Whether a read of the approved hosts succeeded on this process.
_read = False


async def refresh(ch: Any = None) -> None:
    """Read every org's approved hosts into the check. A failed read keeps the hosts the
    last one found."""
    global _read
    try:
        found = await registrations.approved_hosts(ch)
    except Exception as e:  # noqa: BLE001 — a failed read keeps the last hosts read
        log.warning("live: the approved hosts were not read: %s", type(e).__name__)
        return
    hosts.set_approved_hosts(found)
    _read = True


def unread() -> bool:
    """Whether the check refuses an approved host here because no read of them succeeded
    on this process yet: only under `enforce`, where an unlisted host is refused, and
    while `outbound_hosts_implicit` is true, since no approved host is listed otherwise
    and a read changes nothing the check answers."""
    return (
        not _read and settings.outbound_hosts_mode == "enforce" and settings.outbound_hosts_implicit
    )


async def start_refresher(ch: Any) -> asyncio.Task[None]:
    """Read the approved hosts before the process serves or runs a pass, then every
    `REFRESH_S`. A failed first read is tried again at the next."""
    with query_tag(_TAG):
        await refresh(ch)

    async def _loop() -> None:
        set_query_tag(_TAG)
        while True:
            await asyncio.sleep(REFRESH_S)
            await refresh(ch)

    return asyncio.create_task(_loop(), name="loom-live-egress-hosts")


def registration_hosts(row: SourceRow) -> list[str]:
    """The source's host and replica hosts: the hosts its approval adds."""
    return [h for h in (row.host, *row.replica_hosts) if h]


def pending_hosts(row: SourceRow) -> list[str]:
    """The source's hosts the check does not list for its org's live calls yet: none once
    its spec is approved or the operator lists them, none under `enforce`, where an
    approval refuses an unlisted host instead of adding it, and none while
    `outbound_hosts_implicit` is false, where an approval lists no host."""
    if settings.outbound_hosts_mode == "enforce" or not settings.outbound_hosts_implicit:
        return []
    return hosts.unlisted_hosts(registration_hosts(row), live_org=row.org)


def note_approved(row: SourceRow) -> None:
    """List the hosts of `row`, whose spec this process just approved."""
    hosts.note_approved_hosts(row.org, registration_hosts(row))
