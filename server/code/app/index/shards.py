"""Entry shards: which workers pod runs a code entry's passes, in Postgres mode.

In Postgres mode every workers pod (`leader.runs_shards()`: its lifespan found that it
serves no traffic, contends for the workers lease and runs its workers in process) runs
the sharded workers over the code entries it owns, whether or not it leads: the code
workers whose work is per entry and reads the entry's mirror (`WorkerSpec.sharded`). An
entry's owner is the rendezvous-hash winner of its mirror key (`git_dir`, else
`git_remote`) among the members, so the branches of one repository land on one pod, and a
pod that joins or leaves moves only the entries it wins or won.

A member is a host whose presence row `code_shard/<host>` in `loom.leases` was renewed
within `code_shard_grace_s`. A pod takes its row once its mirror warm-up has cloned the
mirrors it would own (`warmed`, `start_presence`), or before its warm-up while the cell is
forming: no member has been one for `code_shard_forming_s`, as when every pod of a cell
starts within a few minutes of the first, where each would otherwise keep every entry
(`join_cold_cell`). It gives the row up while it stands aside for a drifted configuration
or a shut cell gate, and keeps it through a shutdown: a restart within the grace moves no
entry, since the row the host's last process renewed still counts, and the take that
replaces it keeps the time the host joined (`leases.take_presence`). A pass reads the
members once (`owned`). Each run still takes its entry's lease without waiting, or writes
what a second run repeats harmlessly, as two pods whose reads of the members differ may
both start one.

A pod serves one group, `code_shard_group` ("" the default group), and runs only the entries
whose namespace `code_shard_group_namespaces` lists in it; its presence rows are its group's
(`_prefix`), so the hash below is among the pods of that group.

A pod keeps the mirrors it would own if it were a member (`kept`): the warm-up clones only
those, and the mirror sweep removes one it has not kept for the grace (`long_unkept`),
counted from the end of the last run of its entries in this process (`running`).

ClickHouse-only, and any process that is not a workers pod, owns every entry: `owned` and
`kept` return their argument and send no statement.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import socket
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from functools import cache
from typing import Any

from server.core import leases, readiness
from server.core.background import detached_task
from server.core.ch import set_query_tag
from server.settings import settings
from server.workers import leader

logger = logging.getLogger("loom.code_index.shards")

MEMBER_PREFIX = "code_shard/"
# How long a presence row outlives its last renewal before the host's next process may
# take it; membership counts `code_shard_grace_s` from that renewal instead.
_PRESENCE_TTL_S = 60.0  # not a setting: only how soon a restarted process takes its row
# How often the presence loop checks its row and whether the pod stands aside.
_PRESENCE_CHECK_S = _PRESENCE_TTL_S / 6

# Mirror key -> when (monotonic) this pod first found it did not keep that mirror.
_unkept_since: dict[str, float] = {}
# Mirror key -> runs of its entries in flight in this process (`running`).
_running: Counter[str] = Counter()
# Set once the mirror warm-up has cloned what this pod would own.
_warm = asyncio.Event()
# Until when (monotonic) this pod waits for the pods starting with it, running no entry.
_forming_until = 0.0


def host() -> str:
    """This pod's member name: its hostname, which a StatefulSet keeps across restarts."""
    return socket.gethostname()


def _entry_namespace(entry: Any) -> str:
    return str(entry.namespace)


def mirror_key(cfg: Any) -> str:
    """What an entry is placed by: its mirror, which the branches of a repository share."""
    return str(cfg.git_dir or cfg.git_remote)


def _prefix() -> str:
    """The lease-name prefix of the presence rows of this pod's group: `code_shard/` for the
    default group, and for another one a prefix that never begins with it, so a build that
    knows no groups counts none of them."""
    group = settings.code_shard_group
    return f"code_shard_group/{group}/" if group else MEMBER_PREFIX


@cache
def _listed(raw: str) -> dict[str, str]:
    """Namespace -> its group, from `code_shard_group_namespaces` (the settings validate it)."""
    return {ns: g for g, names in json.loads(raw or "{}").items() for ns in names}


def _mine[T](entries: Sequence[T], namespace: Callable[[T], str]) -> list[T]:
    """The entries whose namespace is listed in this pod's group; a namespace no group lists
    is in the default group ("")."""
    listed = _listed(settings.code_shard_group_namespaces)
    return [e for e in entries if listed.get(namespace(e), "") == settings.code_shard_group]


def rank(member: str, key: str) -> bytes:
    """`member`'s rendezvous hash for `key`: the highest among the members wins it."""
    return hashlib.sha256(f"{member}\n{key}".encode()).digest()


def owner(key: str, members: Iterable[str]) -> str | None:
    """The rendezvous-hash winner of `key` among `members`; None with no member."""
    return max(members, key=lambda m: rank(m, key), default=None)


async def _member_rows() -> dict[str, float]:
    """Host -> seconds it has been a member, across its restarts within the grace, for each
    member. LeaseUnavailable when Postgres cannot answer."""
    prefix = _prefix()
    rows = await leases.rows_renewed_within(prefix, settings.code_shard_grace_s)
    return {name.removeprefix(prefix): held for name, held in rows.items()}


async def members() -> list[str]:
    """The hosts whose presence row was renewed within `code_shard_grace_s`.
    LeaseUnavailable when Postgres cannot answer."""
    return sorted(await _member_rows())


async def _won[T](
    entries: Sequence[T], key: Callable[[T], str], namespace: Callable[[T], str], *, joined: bool
) -> list[T]:
    """The entries this pod wins among the members, as if it were one with `joined`;
    every entry outside a workers pod, with no statement."""
    if not leader.runs_shards():
        return list(entries)
    entries = _mine(entries, namespace)
    me = host()
    found = set(await members())
    if joined:
        found.add(me)
    return [e for e in entries if owner(key(e), found) == me]


async def owned[T](
    entries: Sequence[T],
    key: Callable[[T], str] = mirror_key,
    namespace: Callable[[T], str] = _entry_namespace,
) -> list[T]:
    """The entries this pod runs, each placed by `key`: on a workers pod the ones it wins
    among the members, none while it is not one or waits for a forming cell's pods
    (`join_cold_cell`); elsewhere every entry."""
    won = await _won(entries, key, namespace, joined=False)
    # Asked after the read: a read that counts this pod's early row was made while it waits.
    return [] if time.monotonic() < _forming_until else won


async def owned_namespaces(pairs: Sequence[tuple[str, str]]) -> list[tuple[str, str]]:
    """`owned` for (org, code namespace) pairs: each is placed by the mirror of the entry
    that indexes it, or by its name when none does."""
    if not leader.runs_shards():
        return list(pairs)
    from server.code.domain.index.repos import configured_repos

    keys = {(c.org, c.namespace): mirror_key(c) for c in configured_repos()}
    return await owned(pairs, key=lambda p: keys.get(p) or "/".join(p), namespace=lambda p: p[1])


async def kept[T](entries: Sequence[T]) -> list[T]:
    """The entries whose mirror this pod keeps: the ones it would win were it a member;
    elsewhere every entry."""
    return await _won(entries, mirror_key, _entry_namespace, joined=True)


async def heirs(entries: Sequence[Any]) -> dict[str, str] | None:
    """Mirror key -> the member that would own it were this pod lost, for the entries this
    pod keeps ('' with no other member). None outside a workers pod."""
    if not leader.runs_shards():
        return None
    me = host()
    others = set(await members()) - {me}
    out: dict[str, str] = {}
    for cfg in _mine(entries, lambda e: e.namespace):
        key = mirror_key(cfg)
        heir = owner(key, others)
        if heir is None or owner(key, (heir, me)) == me:
            out[key] = heir or ""
    return out


@contextlib.contextmanager
def running(entries: Iterable[Any]) -> Iterator[None]:
    """Mark a run of `entries` in flight in this process for the block: the mirror sweep
    keeps their mirrors and checkouts, and starts their grace again once it ends. Nothing
    outside a workers pod."""
    keys = [mirror_key(cfg) for cfg in entries] if leader.runs_shards() else []
    _running.update(keys)
    try:
        yield
    finally:
        _running.subtract(keys)
        for key in keys:
            if _running[key] <= 0:
                del _running[key]
                _unkept_since[key] = time.monotonic()  # its grace starts now


async def long_unkept[T](entries: Sequence[T]) -> list[T]:
    """The entries whose mirror this pod has not kept for `code_shard_grace_s`, counted in
    this process from the end of the last run of them here: the mirror sweep removes their
    mirrors and checkouts. Nothing outside a workers pod, with no statement."""
    if not leader.runs_shards():
        return []
    keep = {mirror_key(cfg) for cfg in await kept(entries)} | set(_running)
    now, grace = time.monotonic(), float(settings.code_shard_grace_s)
    out = []
    for cfg in entries:
        key = mirror_key(cfg)
        if key in keep:
            _unkept_since.pop(key, None)
        elif now - _unkept_since.setdefault(key, now) >= grace:
            out.append(cfg)
    named = {mirror_key(cfg) for cfg in entries}
    for key in [k for k in _unkept_since if k not in named]:
        del _unkept_since[key]
    return out


def warmed() -> None:
    """The mirror warm-up has cloned the mirrors this pod would own (or has none to
    clone): the pod may join."""
    _warm.set()


async def join_cold_cell() -> None:
    """On a workers pod that is not a member, of a forming cell (no member has been one
    for `code_shard_forming_s`: a cell with no member after a full stop longer than the
    grace, a restore or a scale from zero, and then the pods starting with its first),
    join before the warm-up rather than after it, and wait, running no entry, until
    `code_shard_forming_s` after the first member joined. The pods that start by then are
    all members, so each warm-up clones its share among them, and no pod runs another's
    entries meanwhile. A pod that starts later joins after its warm-up, like one added to
    a running cell. Nothing on a member (a restart within the grace), on a cell with an
    older member, with `code_shard_forming_s` 0, or elsewhere."""
    global _forming_until
    forming = float(settings.code_shard_forming_s)
    if not leader.runs_shards() or forming <= 0:
        return
    found = await _member_rows()
    if host() in found or any(held >= forming for held in found.values()):
        return
    wait = forming - max(found.values(), default=0.0)
    logger.info("code shards: the cell is forming; joining, and warming up in %.0f s", wait)
    _forming_until = time.monotonic() + wait
    warmed()
    await asyncio.sleep(wait)


def start_presence() -> asyncio.Task[None] | None:
    """Keep this workers pod's presence row from its warm-up on; None elsewhere."""
    if not (settings.code_intel_enabled and leader.runs_shards()):
        return None
    return detached_task(_keep_presence(), name="loom-code-shard-presence")


def _aside() -> bool:
    """The pod stands aside for a reason a restart does not end (a drifted configuration,
    a shut cell gate): its entries go to the others meanwhile. A drain is a restart."""
    return bool(leader.stand_aside_reason()) and not readiness.draining()


async def _keep_presence() -> None:
    set_query_tag("code.shard_presence")
    await _warm.wait()
    name = _prefix() + host()
    lease: leases.Lease | None = None
    while True:
        try:
            if _aside():
                if lease is not None:
                    await lease.release()
                    lease = None
            elif lease is None or lease.lost:
                # A row this host's last process left is taken once it expires, and keeps
                # the time the host joined while it was renewed within the grace.
                lease = await leases.take_presence(
                    name, ttl_s=_PRESENCE_TTL_S, keeps_within_s=settings.code_shard_grace_s
                )
        except Exception as e:  # noqa: BLE001 — the pod's membership must outlive a failed take
            logger.warning("code shard presence %s: %s", name, e.__cause__ or e)
        await asyncio.sleep(_PRESENCE_CHECK_S)


def _reset_for_tests() -> None:
    global _warm, _forming_until
    _unkept_since.clear()
    _running.clear()
    _warm = asyncio.Event()
    _forming_until = 0.0


__all__ = [
    "MEMBER_PREFIX",
    "heirs",
    "host",
    "join_cold_cell",
    "kept",
    "long_unkept",
    "members",
    "mirror_key",
    "owned",
    "owned_namespaces",
    "owner",
    "running",
    "start_presence",
    "warmed",
]
