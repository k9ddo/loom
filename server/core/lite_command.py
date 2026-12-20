"""Loom Lite's own command, which a pipx or uv install of Loom Lite alone puts on PATH, and
how a message names one of its command lines beside the `loom` CLI's form (`loom lite`)."""

from __future__ import annotations

LITE_COMMAND = "clickhouse-loom-lite"


def named(command: str) -> str:
    """`command` in backticks, with the `loom` CLI's form beside Loom Lite's own command."""
    lite = f"{LITE_COMMAND} "
    if command.startswith(lite):
        return f"`{command}` (`loom lite {command.removeprefix(lite)}` with the `loom` CLI)"
    return f"`{command}`"
