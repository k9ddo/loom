"""What the Postgres job kinds that take uploaded parts share (`pg_scip_jobs`,
`pg_paths_jobs`): the lease a part is stored under, and the retention sweep that deletes a
kind's jobs with their rows and their parts in the bucket (`scip_objects`)."""

from __future__ import annotations

from datetime import datetime

from server.code.store.index import scip_objects
from server.core import jobs

# A part's upload lease: the part's write starts by its end, and an erasure that fences the
# job waits it out with the insert bound before it purges, so a part in flight lands first.
UPLOAD_LEASE_S = 60.0  # not a setting: what an erasure waits for a part in flight


async def sweep(
    kind: str, keep_s: float, limit: int, after: datetime | None, *, own_rows: int
) -> tuple[int, datetime | None]:
    """Delete the jobs of `kind` enqueued more than `keep_s` ago, oldest first from
    `after`, with their rows by the cascade. Reads the candidates first, takes jobs until
    their rows reach `limit` (a job counts `own_rows`, its row and the kind's other rows
    of it, and its hash rows), then deletes those still quiet. Then each deleted job
    placed in the bucket has its recorded prefix deleted: a job made again under the same
    id has a prefix of its own. A bucket that fails raises with the rows gone, and leaves
    those objects to its lifecycle rule. Returns the rows deleted, which reach `limit`
    while candidates are left, and the latest enqueue deleted."""
    found = await jobs.enqueued_candidates(kind, keep_s, after=after, limit=limit)
    chosen: list[jobs.Candidate] = []
    rows = 0
    for candidate in found:
        if rows >= limit:
            break
        chosen.append(candidate)
        rows += own_rows + candidate.received
    deleted = await jobs.delete_quiet(kind, keep_s, chosen)
    # Listed, not taken from the hash rows: a refused part's object and a re-upload's go too.
    await scip_objects.delete_job_parts(
        d.payload["parts_at"] for d in deleted if d.payload.get("parts_in") == "bucket"
    )
    last = max((d.created_at for d in deleted), default=None)
    return sum(own_rows + d.received for d in deleted), last
