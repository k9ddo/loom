"""Setting values that wait for the fleet: a value whose effect needs every live process
on the release that applies it is refused at save while an older process serves.

`settings_changes.change` calls `refuse_early` before it stores anything, so the HTTP
route (`/v1/admin/settings.set`) and `loom settings set` refuse alike. A value set in a
process's startup settings (the environment or the settings file) is a per-process choice
no save passes through; Health names an outbound host `enforce` set there, with or
without the implicit listing (`egress_pending`). A save of `enforce` reads the listing in
force in the process that takes it, its startup settings' included
(`hosts.egress_gate_migration`), after that process has read the stored overrides again:
a listing another replica stored off counts at once. A change of an outbound host setting
is also judged on what it leaves in force, whichever of them it names (`ENFORCE_ALONE`).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from server.auth import machines
from server.core import hosts, settings_overrides
from server.core.ch import get_client
from server.core.errors import PreconditionFailedError
from server.core.repo_base import _CHClient
from server.erasure.domain.keep_out import KEEP_OUT_BEFORE_GATE, KEEP_OUT_UIDS_MIGRATION
from server.knowledge.domain.sources import DOCUMENTS_BEFORE_GATE, MAX_DOCUMENTS_MIGRATION
from server.settings import (
    KEEP_OUT_MAX_SETTING,
    MAX_DOCUMENTS_SETTING,
    OUTBOUND_HOSTS_ALLOWLIST_SETTING,
    OUTBOUND_HOSTS_IMPLICIT_SETTING,
    OUTBOUND_HOSTS_MODE_SETTING,
    settings,
)
from server.settings.catalog import outbound_written


@dataclass(frozen=True)
class Gate:
    # The migration every live process must run, read at each save.
    migration: Callable[[], int]
    # Whether a value, as its setting's check spells it, is accepted while a live process
    # runs a release below `migration`: a predicate, so a bound can gate a number too.
    allowed_before: Callable[[Any], bool]


FLEET_GATED: dict[str, Gate] = {
    # A process without the outbound host check keeps sending to unlisted hosts; report
    # refuses nothing, so an older process only leaves its calls unreported. With the
    # implicit listing off in force, a process before the listing's migration would enforce
    # with the endpoint hosts still listed, so enforce waits for that migration.
    OUTBOUND_HOSTS_MODE_SETTING: Gate(hosts.egress_gate_migration, lambda mode: mode != "enforce"),
    # A process before the gate migration ignores the setting and keeps listing the hosts
    # of the endpoint settings, so it still sends to hosts the allowlist does not name.
    OUTBOUND_HOSTS_IMPLICIT_SETTING: Gate(
        lambda: hosts.EGRESS_IMPLICIT_MIGRATION, lambda listed: listed is True
    ),
    # A process before the gate migration ignores a document bound above the previous
    # release's and holds its sources to its own default.
    MAX_DOCUMENTS_SETTING: Gate(
        lambda: MAX_DOCUMENTS_MIGRATION, lambda bound: bound <= DOCUMENTS_BEFORE_GATE
    ),
    # A process before the gate migration keeps its own keep-out bound and reads a longer
    # list as unreadable, which stops every discussion write of that namespace.
    KEEP_OUT_MAX_SETTING: Gate(
        lambda: KEEP_OUT_UIDS_MIGRATION, lambda bound: bound <= KEEP_OUT_BEFORE_GATE
    ),
}

# What each outbound host setting holds where `enforce` is in force with no allowlist
# entry, the pair only the implicit listing off admits. A process before the listing's
# migration leaves a stored `enforce` out beside an empty allowlist and checks no host, so
# a save or a clear of any of the three that leaves all of them so waits for that migration.
ENFORCE_ALONE: dict[str, Callable[[Any], bool]] = {
    OUTBOUND_HOSTS_MODE_SETTING: lambda mode: mode == "enforce",
    OUTBOUND_HOSTS_IMPLICIT_SETTING: lambda listed: listed is False,
    # Read as written: a save reaches this before the setting's rule has judged its
    # entries, and a list with an entry that rule refuses is not an empty one.
    OUTBOUND_HOSTS_ALLOWLIST_SETTING: lambda listed: not outbound_written(listed),
}


async def refuse_early(name: str, value: Any, *, clear: bool, ch: _CHClient | None) -> None:
    """PreconditionFailedError(reason='fleet_not_ready') for a change an older live process
    does not follow (`machines.fleet_at`, which reads every deployment and refuses when it
    cannot): a gated value, or `enforce` left with no allowlist entry (`ENFORCE_ALONE`). A
    `FLEET_GATED` row judges a save only. The pair is judged on what the setting holds
    after the change, which for a clear is the value this process started with. A change
    that can leave neither passes without a read. A value its field does not take is
    refused here (422) before any read; one that only the setting's rule refuses, an
    allowlist entry that is no host, passes without a read and the change's own check
    refuses it (422). A gate reads the settings in force, so the stored overrides are
    adopted first: one stored through another replica is otherwise in force here only
    after this process's next refresh."""
    gate, alone = FLEET_GATED.get(name), ENFORCE_ALONE.get(name)
    if gate is None and alone is None:
        return
    after = (
        settings_overrides.started_with(name)
        if clear
        else settings_overrides.check_field(name, value)
    )
    held = gate if gate is not None and not clear and not gate.allowed_before(after) else None
    lone = alone is not None and alone(after)
    if held is None and not lone:
        return
    snapshot = await settings_overrides.refresh(ch=ch)
    needed = [held.migration()] if held else []
    if (
        lone
        and all(holds(getattr(settings, n)) for n, holds in ENFORCE_ALONE.items() if n != name)
        # A clear with no override stored changes nothing: the change itself refuses it.
        and (not clear or (name,) in snapshot.get(settings_overrides.KIND, {}))
    ):
        needed.append(hosts.EGRESS_IMPLICIT_MIGRATION)
    if needed and not await machines.fleet_at(ch or get_client(), max(needed)):
        what = "outbound_hosts_mode=enforce with no allowlist entry"
        if held:
            # As a save writes it: `false`, not the checked value's `False`.
            what = f"{name}={after if isinstance(after, str) else json.dumps(after)}"
        # The setting by name: the pair's sentence starts with the mode whichever is changed.
        again = f"{'Reset' if clear else 'Set'} {name}"
        raise PreconditionFailedError(
            f"{what} needs every live process on the release that applies it; an older one "
            f"is still serving. {again} once the rollout ends.",
            reason="fleet_not_ready",
            setting=name,
        )
