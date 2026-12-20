"""A deployment's stores that `loom deployment move` moved away from: they hold the copy
of the move's time, and a process that served them again would take writes the moved
deployment never sees. The move records itself in the source's `loom.deployment_moves`
(role `source`, state `moved`); a boot reads it and refuses, naming where the deployment
went, until `loom deployment move --release-source` (`clickhouse-loom-lite --move
--release-source` for a Loom Lite directory) sets the row `released`
(docs/architecture/deployment-moves.md)."""

from __future__ import annotations

import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any

from server.core.ch_errors import UNKNOWN_TABLE_CODE, error_code
from server.settings import Settings, settings

_MOVED = (
    "SELECT target, updated_at FROM loom.deployment_moves FINAL "
    "WHERE role = 'source' AND state = 'moved' ORDER BY updated_at DESC LIMIT 1"
)


# The command that sets the row `released`; a Lite directory's runs under Lite's settings.
RELEASE = "`loom deployment move --release-source`"


def lite_flags(path: str) -> str:
    """` --path <dir>` for a Lite data directory other than the default, which a Lite
    command run without it acts on, else ''."""
    here = Path(path).expanduser().resolve()
    default = Path(Settings.model_fields["chdb_path"].default).expanduser().resolve()
    if here == default:
        return ""
    # cmd.exe passes single quotes through: a Windows path takes its double quotes.
    quote = subprocess.list2cmdline if sys.platform == "win32" else shlex.join
    return f" --path {quote([str(here)])}"


def lite_release(path: str) -> str:
    """The release of the Lite directory `path`: the Lite package's command, which a pipx or
    uv install puts on PATH alone, and the `loom` CLI's."""
    flags = f"--move --release-source{lite_flags(path)}"
    return f"`clickhouse-loom-lite {flags}` (`loom lite {flags}` with the `loom` CLI)"


def refusal(target: str, moved_at: Any, release: str) -> str:
    return (
        f"this deployment moved to {target} at {moved_at}: these stores hold its copy of "
        f"that time. Point this process at the target's stores, or run {release} to serve "
        "this copy again"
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
    if not row:
        return None
    release = lite_release(settings.chdb_path) if settings.storage == "chdb" else RELEASE
    return refusal(str(row["target"]), row["updated_at"], release)
