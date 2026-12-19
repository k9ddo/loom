"""A deployment's stores that `loom deployment move` moved away from: they hold the copy
of the move's time, and a process that served them again would take writes the moved
deployment never sees. The move records itself in the source's `loom.deployment_moves`
(role `source`, state `moved`); a boot reads it and refuses, naming where the deployment
went, until `loom deployment move --release-source` sets the row `released`
(docs/architecture/deployment-moves.md)."""

from __future__ import annotations

from typing import Any

from server.core.ch_errors import UNKNOWN_TABLE_CODE, error_code

_MOVED = (
    "SELECT target, updated_at FROM loom.deployment_moves FINAL "
    "WHERE role = 'source' AND state = 'moved' ORDER BY updated_at DESC LIMIT 1"
)


def refusal(target: str, moved_at: Any) -> str:
    return (
        f"this deployment moved to {target} at {moved_at}: these stores hold its copy of "
        "that time. Point this process at the target's stores, or run "
        "`loom deployment move --release-source` to serve this copy again"
    )


async def moved_refusal(ch: Any) -> str | None:
    """Why a process refuses these stores when they were moved away from, else None. A
    store before the migration that adds the table was never moved."""
    try:
        row = await ch.query_one(_MOVED)
    except Exception as e:
        if error_code(e) == UNKNOWN_TABLE_CODE:
            return None
        raise
    return refusal(str(row["target"]), row["updated_at"]) if row else None
