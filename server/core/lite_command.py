"""Loom Lite's own command, which a pipx or uv install of Loom Lite alone puts on PATH, how a
message names one of its command lines beside the `loom` CLI's form (`loom lite`), and the
`--path` a command for a directory other than the default takes."""

from __future__ import annotations

import shlex
import subprocess
import sys
from pathlib import Path

from server.settings import Settings

LITE_COMMAND = "clickhouse-loom-lite"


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


def lite_move(flags: str, rest: str) -> str:
    """Loom Lite's `--move` of the directory `flags` names (`lite_flags`), then `rest`."""
    return f"{LITE_COMMAND} --move{flags}{rest}"


def named(command: str) -> str:
    """`command` in backticks, with the `loom` CLI's form beside Loom Lite's own command."""
    lite = f"{LITE_COMMAND} "
    if command.startswith(lite):
        return f"`{command}` (`loom lite {command.removeprefix(lite)}` with the `loom` CLI)"
    return f"`{command}`"
