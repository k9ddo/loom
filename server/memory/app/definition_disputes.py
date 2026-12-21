"""memory.definitions.disputes: the names whose current definitions in a namespace differ.

A dispute is derived when it is read (`server.memory.domain.definition_disputes`): no row
is marked or written. One statement locates the live namespace-wide definitions on key
columns and a second reads their names; only the definitions that share a name are read,
from the memory authority, and every field served about one comes from that head. A
served dispute's state comes from checking its claims two at a time, inside the request's
work bound: their declared scopes, and the decisions recorded for them (that two both
apply, or that two disagree), which one more statement reads for the keys of the disputes
it serves.

The op's answer also lists, on each claim, the open correction requests the caller may
read on its text (`server.knowledge.app.reports.open_requests_on_claims`): one statement
after the disputes are built, so a request changes no state, order or count, and a
failed read of them leaves the disputes as they are.

A search's mark (`disputes_holding`) locates the heads at every call. It reads their
names only when a head changed since the names this process kept were read (`_kept`),
and, where ClickHouse is the memory authority, a claim only when the process has not
kept it for its located head (`_ClaimHeads`).
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Set
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import server.memory.store as memory_repo
from server.core import pg
from server.core.ch import own_write_reads, statement_timeout
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import ValidationError
from server.core.ttl_cache import ENTRY_LIFE_MAX_S, TtlCache
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters
from server.knowledge.app.reports import open_requests_on_claims
from server.memory.api.models_lifecycle import (
    DefinitionClaim,
    DefinitionClaimReport,
    DefinitionConfirmation,
    DefinitionDispute,
    DefinitionException,
    MemoryDefinitionsDisputesInput,
    MemoryDefinitionsDisputesOutput,
)
from server.memory.app.search import pg_validation
from server.memory.app.sensitivity_level import DEFINITION_WORK_CHARS, ON_LOOP_CHARS
from server.memory.domain.definition_check import liveness_lapse
from server.memory.domain.definition_disputes import (
    Claim,
    Dispute,
    PairException,
    State,
    claim_of,
    dispute_candidates,
    dispute_state,
    holds,
    name_groups,
    recorded_decision,
)
from server.memory.domain.definitions import definition_names, fold_name
from server.memory.store import pg_memory
from server.memory.store.definition_claims import definition_claims, definition_heads
from server.memory.store.definition_exceptions import definition_exceptions
from server.memory.store.rows import MemoryRow
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)

# Charged per located definition before its names, so a row with none still costs work.
_ROW_CHARS = 32
# Charged per pair of claims whose scopes are checked: the whole bound pays for
# `ON_LOOP_CHARS` checks, the most that run between two turns of the loop.
_PAIR_CHARS = DEFINITION_WORK_CHARS // ON_LOOP_CHARS


async def handle_memory_definitions_disputes(
    input: MemoryDefinitionsDisputesInput,
) -> MemoryDefinitionsDisputesOutput:
    """Under Postgres the read starts once ClickHouse holds every memory row the namespace
    committed (503 PROJECTION_BEHIND past the wait), as memory.list does, and every
    statement reads sequentially, so a caller's own edit is compared."""
    only = None
    if input.term is not None:
        # Folding walks the text on the loop, and no compared definition writes a name
        # longer than this.
        if len(input.term) > ON_LOOP_CHARS:
            raise ValidationError(
                f"term is longer than {ON_LOOP_CHARS} characters ({len(input.term)}); "
                "pass a definition's term or an alias"
            )
        only = fold_name(input.term)
        if not only:
            raise ValidationError("term is empty once folded; pass a definition's term or an alias")
    await pg_validation.admit(input.org, [input.namespace], owed=pg_memory.MEMORY_ROW)
    with own_write_reads():
        out = await disputes(input.org, input.namespace, only)
        # Inside the same block, so a request the caller just filed is listed.
        await _attach_requests(input.org, input.namespace, out)
    return out


async def _attach_requests(org: str, namespace: str, out: MemoryDefinitionsDisputesOutput) -> None:
    """Each served claim's open correction requests, as the report plane serves them to
    this caller: one read for every claim of `out`, a key in two disputes asked once. No
    dispute, no read. A read that failed lists none and says so in `reports_unread`."""
    claims = {c.memory_key: c for d in out.disputes for c in d.claims}
    if not claims:
        return
    try:
        found = await open_requests_on_claims(
            org, namespace, [(key, c.content_sha256) for key, c in claims.items()]
        )
    except Exception as e:  # a failed read of the reports must not fail the dispute read
        log.warning("definition disputes: the correction requests were not read", exc_info=True)
        degradations.partial("memory.definitions.disputes", "reports_unread", e)
        out.reports_unread = True
        return
    for dispute in out.disputes:
        for claim in dispute.claims:
            rows, more = found.get(claim.memory_key, ((), False))
            claim.reports = [DefinitionClaimReport(**row) for row in rows]
            claim.reports_incomplete = more


@dataclass(frozen=True)
class _Row:
    """A located definition as the walk read it."""

    memory_key: str
    head: tuple[str, int]  # its `(memory_id, version)`
    names: frozenset[str] | None  # folded; None when it holds no valid names
    value_len: int  # the length of its stored value
    # What its liveness is judged on, naive UTC.
    expires_at: datetime | None
    valid_to: datetime | None
    invalid_at: datetime | None


@dataclass
class _ClaimHeads:
    """The claims a namespace's marks read at its located heads, kept beside the names
    while their stored text fits the work bound. A claim's head is the located row at
    the located version, so it is the key's claim for as long as that head is located
    as it was. None is kept under the Postgres authority, whose heads the located rows
    can trail.
    A row labelled `high` is no claim and is never here. A mark reads a kept claim and
    its head and never writes to either."""

    heads: dict[str, tuple[str, int]]  # each walked key's located `(memory_id, version)`
    left: int  # what the bound has left for stored text
    read: dict[str, tuple[Claim, MemoryRow]] = field(default_factory=dict)

    def keep(self, claim: Claim, head: MemoryRow, size: int) -> None:
        """Keep a claim read at its located head. One read at another version than
        the located one is left out, and read again by the next mark."""
        key = claim.memory_key
        if pg.enabled() or key in self.read or size > self.left:
            return
        if self.heads.get(key) != (str(claim.memory_id), int(claim.version)):
            return
        self.left -= size
        self.read[key] = (claim, head)


@dataclass
class _Located:
    """The namespace-wide definitions a locate found live at `since`, inside the work
    bound. Shared by the marks that read it: none writes to it, and `claims` takes a
    claim only through `keep`."""

    held: dict[str, frozenset[str]]  # key to its folded names
    sizes: dict[str, int]  # key to the length of its stored value
    groups: list[tuple[tuple[str, ...], tuple[str, ...]]]  # `name_groups` of `held`
    skipped: int  # live rows that hold no valid names
    capped: bool  # the ceiling or the bound ended the walk, or a head had no names row
    left: int  # what the bound has left
    since: datetime  # the time the rows were judged live at
    until: datetime | None  # when the first of them lapses with no write
    claims: _ClaimHeads  # the claims read at these heads


@dataclass(frozen=True)
class _Walked:
    """The located rows a walk read inside the work bound, whatever their liveness."""

    rows: tuple[_Row, ...]
    capped: bool
    left: int
    claims: _ClaimHeads
    whole: bool  # the names read returned a row for every head it was asked for

    def at(self, now: datetime) -> _Located:
        """The rows live at `now`, with the groups of the names they share."""
        held: dict[str, frozenset[str]] = {}
        sizes: dict[str, int] = {}
        skipped = 0
        until: datetime | None = None
        for row in self.rows:
            if not _live(row, now):
                continue
            for end in (row.expires_at, row.valid_to):
                if end is not None and (until is None or end < until):
                    until = end
            if row.names is None:
                skipped += 1
                continue
            held[row.memory_key] = row.names
            sizes[row.memory_key] = row.value_len
        groups = name_groups(held)
        return _Located(
            held, sizes, groups, skipped, self.capped, self.left, now, until, self.claims
        )


# A located head: its `(memory_id, version)` pair and whether it is redacted.
_Head = tuple[str, int, bool]


async def _located_heads(
    org: str, namespace: str, scope: ReadFilters
) -> tuple[int, tuple[_Head, ...]]:
    """The ceiling and each located head, by key, one past the ceiling when the
    namespace holds more."""
    ceiling = settings.memory_shared_definitions_max
    heads = await definition_heads(org, namespace, scope=scope, limit=ceiling + 1)
    return ceiling, tuple(
        (str(h["memory_id"]), int(h["version"]), bool(h["redacted"])) for h in heads
    )


async def _walk(
    org: str, namespace: str, scope: ReadFilters, ceiling: int, heads: tuple[_Head, ...]
) -> _Walked:
    """The names of `heads` up to the ceiling, read and folded inside the work bound. A
    head located redacted holds none, whatever its row reads."""
    asked = heads[:ceiling]
    rows = await definition_claims(
        org, namespace, scope=scope, heads=[h[:2] for h in asked], names_max=ON_LOOP_CHARS
    )
    # A located head with no names row (another replica, a merge) was not compared.
    whole = len(rows) == len(asked)
    redacted = {h[:2] for h in asked if h[2]}
    walked: list[_Row] = []
    capped, left = len(heads) > ceiling or not whole, DEFINITION_WORK_CHARS
    # A turn of the loop once the rows walked since the last one are charged more than
    # `ON_LOOP_CHARS`: a turn before every row waits behind every other ready task.
    since_turn = 0
    for row in rows:
        cost = _ROW_CHARS + len(row["term"]) + len(row["aliases_raw"])
        if (since_turn := since_turn + cost) > ON_LOOP_CHARS:
            await asyncio.sleep(0)
            since_turn = cost
        if cost > left:
            capped = True
            break
        left -= cost
        head = (str(row["memory_id"]), int(row["version"]))
        names = None if head in redacted else _located_names(row)
        walked.append(
            _Row(
                memory_key=row["memory_key"],
                head=head,
                names=None if names is None else frozenset(names),
                value_len=int(row["value_len"]),
                expires_at=to_naive_utc(row["expires_at"]),
                valid_to=to_naive_utc(row["valid_to"]),
                invalid_at=row["invalid_at"],
            )
        )
    claims = _ClaimHeads({row.memory_key: row.head for row in walked}, DEFINITION_WORK_CHARS)
    return _Walked(tuple(walked), capped, left, claims, whole)


async def disputes(org: str, namespace: str, only: str | None) -> MemoryDefinitionsDisputesOutput:
    """The namespace's disputes, or the one that holds the folded name `only`: what the
    op answers and what the worklist lists. The caller admits the read and opens
    `own_write_reads`."""
    now = naive_utc_now()
    # Both statements at every call, and no kept names: the caller's own edit is compared.
    scope = request_scope()
    ceiling, heads = await _located_heads(org, namespace, scope)
    located = (await _walk(org, namespace, scope, ceiling, heads)).at(now)
    held, sizes, left = located.held, located.sizes, located.left
    skipped, capped = located.skipped, located.capped

    # The definitions that share a name, a group at a time while their stored text fits
    # what the bound has left. A key in two groups is charged in each.
    keys: dict[str, None] = {}
    unread: set[str] = set()
    for shared, group in located.groups:
        if only is not None and only not in shared:
            continue
        await asyncio.sleep(0)
        cost = sum(sizes[k] for k in group)
        if unread or cost > left:
            unread.update(shared)
            continue
        left -= cost
        keys.update(dict.fromkeys(group))

    claims = await _claims(org, namespace, list(keys), now)
    # A located key whose head is gone or is no claim was not compared.
    moved = len(keys) - len(claims)
    served, late = _served(dispute_candidates(claims, only=only), unread)
    recorded = await _exceptions(org, namespace, [dispute for _, dispute in served])
    wire = []
    for (read_names, dispute), exceptions in zip(served, recorded, strict=True):
        # A dispute's pair checks walk its claims on the loop: a turn before each. A pair
        # the bound does not pay for is not checked, and its dispute stays suspected.
        await asyncio.sleep(0)
        allowed, confirmed = _current(dispute, exceptions)
        state, checked = dispute_state(
            dispute.claims, checks=left // _PAIR_CHARS, allowed=allowed, confirmed=confirmed
        )
        left -= checked * _PAIR_CHARS
        wire.append(_wire(read_names, dispute, state, exceptions, allowed | confirmed))
    return MemoryDefinitionsDisputesOutput(
        disputes=wire,
        compared=len(held) - moved,
        skipped=skipped + moved,
        capped=capped,
        unread_names=sorted(unread | late),
    )


@dataclass(frozen=True)
class _Kept:
    """The names of a namespace's located definitions and the claims read at them, for
    as long as its heads are the ones they were read from."""

    ceiling: int
    heads: tuple[_Head, ...]  # the located heads the names were read for, by key
    walked: _Walked
    located: _Located  # `walked` as judged when it was read


# The names `disputes_holding` located, by org, namespace and read scope: a cache of this
# process, written to no store, which a restart or another process reads again. An entry
# answers a mark only while the heads that mark located are the entry's: each one's
# `(memory_id, version)` pair and whether it is redacted. A located row's names,
# liveness fields and presence change only with those:
# - a write to a key (set, update, rollback, restore, pin, touch, verify, lock, the
#   sensitivity relabel) stores the head's next version, so the key's pair changes;
# - a delete, an expiry or another status stores a version that is not located, and an
#   erasure removes the rows: the pair leaves; a first write to a key adds one;
# - memory.redact rewrites a version in place and sets its `redacted_at`. It refuses a
#   key's head, but a restore that lands during a redaction is scrubbed as a copy
#   (`redaction._key_history`), so a located head can be rewritten at its version: the heads
#   read returns whether each head is redacted, and that is compared with its pair;
# - a definition past `expires_at` or `valid_to` lapses with no write: liveness is
#   judged against the mark's own time (`_Walked.at`).
# At most 256 namespaces (by org and read scope) are kept, the least recently read leaving
# first. An entry holds at most `DEFINITION_WORK_CHARS` of names and as much stored text of
# claims, so it lives no longer than the server caches' erasure bound.
_kept: TtlCache[tuple[str, str, ReadFilters], _Kept] = TtlCache(
    ENTRY_LIFE_MAX_S, name="memory.definition_names", maxsize=256
)


async def _locate_kept(org: str, namespace: str, scope: ReadFilters, now: datetime) -> _Located:
    """The live definitions of `namespace` at `now`: the heads are located, and their
    names are the kept ones unless a head changed, when they are read and kept. A read
    the deadline ends keeps nothing, and neither does one with no names row for a
    located head. The answer may be the kept entry's own: the caller reads it and
    never writes to it."""
    ceiling, heads = await _located_heads(org, namespace, scope)
    key = (org, namespace, scope)
    kept = _kept.get(key)
    if kept is None or (kept.ceiling, kept.heads) != (ceiling, heads):
        walked = await _walk(org, namespace, scope, ceiling, heads)
        if not walked.whole:
            _kept.pop(key, None)
            return walked.at(now)
        kept = _Kept(ceiling, heads, walked, walked.at(now))
        _kept.put(key, kept)
    located = kept.located
    if located.since <= now and (located.until is None or now < located.until):
        return located
    # A row lapsed since the names were read: it leaves the groups for this mark only.
    return kept.walked.at(now)


# The locates running for `disputes_holding` in this process, by org, namespace and read
# scope. Fifty searches of one namespace at once share one read of the heads and, when
# a head changed, one read of the names.
_locating: dict[tuple[str, str, ReadFilters], asyncio.Task[_Located]] = {}


async def _locate_once(org: str, namespace: str, now: datetime, timeout_s: float) -> _Located:
    """`_locate_kept` inside `timeout_s`, or the answer of the one already running for
    this org, namespace and read scope, which started at most its own deadline ago. A
    caller whose deadline passes first leaves it running for the others, and it fails
    for each caller that took it. The answer is shared, so no caller writes to it."""
    key = (org, namespace, request_scope())
    running = _locating.get(key)
    if running is None or running.done():
        deadline = asyncio.get_running_loop().time() + timeout_s
        running = asyncio.create_task(_bounded_locate(org, namespace, key[2], now, deadline))
        _locating[key] = running
        running.add_done_callback(lambda ended: _located_ended(key, ended))
    return await asyncio.shield(running)


async def _bounded_locate(
    org: str, namespace: str, scope: ReadFilters, now: datetime, deadline: float
) -> _Located:
    """The statements and the walk of the names end, on this side, at `deadline`: the
    loop time by which the caller that started the locate must answer, however late the
    task first runs. A locate no caller waits for any more must not hold the next ones,
    and one that first runs past its deadline sends nothing."""
    if (left_s := deadline - asyncio.get_running_loop().time()) <= 0:
        raise TimeoutError
    async with asyncio.timeout_at(deadline):
        with statement_timeout(left_s):
            return await _locate_kept(org, namespace, scope, now)


def _located_ended(key: tuple[str, str, ReadFilters], ended: asyncio.Task[_Located]) -> None:
    if _locating.get(key) is ended:
        del _locating[key]
    if not ended.cancelled():
        ended.exception()  # read here: every caller may have left before it failed


@dataclass(frozen=True)
class KeyDisputes:
    """What `disputes_holding` read for the keys it was asked about."""

    # The locate did not read every definition (the ceiling, the work bound, a head with
    # no names row): a key in no dispute may be in one.
    capped: bool
    # Asked keys whose text, or the text of a group they are in, the bound did not read.
    unread: frozenset[str]
    # Every key read that is a claim at its head, with that head.
    claims: dict[str, tuple[Claim, MemoryRow]]
    # The keys of each located group that holds an asked key and was read.
    groups: tuple[tuple[str, ...], ...]
    # The disputes among the claims that hold an asked key, each with its state.
    disputes: tuple[tuple[Dispute, State], ...]

    def moved(self, key: str) -> bool:
        """Whether a located key that shared a name with `key` was no claim at its head."""
        return any(key in group and not self.claims.keys() >= set(group) for group in self.groups)


async def disputes_holding(
    org: str, namespace: str, keys: Set[str], *, timeout_s: float
) -> KeyDisputes:
    """The disputes of `namespace` that hold one of `keys`, read as `disputes` reads
    them: the locate, one read of the heads of `keys` and of the definitions that share
    a name with one, and the recorded pairs of the disputes found. The statements run
    one after another inside `timeout_s`, each with the time left as its deadline, and
    a TimeoutError ends the read once none is left. The locate is shared with the other
    calls for the namespace that are running (`_locate_once`), so it may have started
    up to its own deadline before this call, and it reads the definitions' names only
    when a head changed (`_locate_kept`). A claim kept for its located head is not read
    again (`_ClaimHeads`); under Postgres every claim is read from it at every call. No
    statement reads sequentially and none waits for the Postgres projection: the caller
    was admitted with the memory rows it owes."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s

    def time_left() -> float:
        if (left_s := deadline - loop.time()) <= 0:
            raise TimeoutError
        return left_s

    now = naive_utc_now()
    located = await _locate_once(org, namespace, now, time_left())
    left = located.left
    wanted: dict[str, None] = {}
    unread: set[str] = set()
    groups = [g for _, g in located.groups if not keys.isdisjoint(g)]
    grouped = set().union(*groups) if groups else set()
    # A group is read whole or not at all; an asked key no other holds is a group of one.
    for group in [*groups, *((k,) for k in sorted(keys & located.held.keys() - grouped))]:
        await asyncio.sleep(0)
        cost = sum(located.sizes[k] for k in group)
        if unread or cost > left:
            unread.update(keys & set(group))
            continue
        left -= cost
        wanted.update(dict.fromkeys(group))
    kept = located.claims
    heads = [kept.read[k] for k in wanted if k in kept.read]
    if missing := [k for k in wanted if k not in kept.read]:
        with statement_timeout(time_left()):
            fresh = await _claim_heads(org, namespace, missing, now, strong=False)
        for claim, head in fresh:
            kept.keep(claim, head, located.sizes[claim.memory_key])
        heads += fresh
    claims = {claim.memory_key: (claim, head) for claim, head in heads}
    found = [
        d
        for d in dispute_candidates(claim for claim, _ in heads)
        if any(c.memory_key in keys for c in d.claims)
    ]
    with statement_timeout(time_left()):
        recorded = await _exceptions(org, namespace, found)
    states: list[tuple[Dispute, State]] = []
    for dispute, exceptions in zip(found, recorded, strict=True):
        await asyncio.sleep(0)
        allowed, confirmed = _current(dispute, exceptions)
        state, checked = dispute_state(
            dispute.claims, checks=left // _PAIR_CHARS, allowed=allowed, confirmed=confirmed
        )
        left -= checked * _PAIR_CHARS
        states.append((dispute, state))
    return KeyDisputes(
        capped=located.capped,
        unread=frozenset(unread),
        claims=claims,
        groups=tuple(g for g in groups if wanted.keys() >= set(g)),
        disputes=tuple(states),
    )


def _live(row: _Row, now: datetime) -> bool:
    """Whether a located row (already `active`) is live as `liveness_lapse` judges it."""
    lapse = liveness_lapse(
        status="active",
        invalid_at=row.invalid_at,
        expires_at=row.expires_at,
        valid_to=row.valid_to,
        now=now,
    )
    return lapse is None


def _located_names(row: dict[str, Any]) -> set[str] | None:
    """The folded names of a located row, judged by the rule a head is judged by
    (`definition_names`), or None when it holds none."""
    value: dict[str, Any] = {"term": row["term"]}
    if row["aliases_raw"]:
        try:
            value["aliases"] = json.loads(row["aliases_raw"])
        except ValueError:
            # A value that is not JSON has no aliases to read: it holds no valid names.
            return None
    return definition_names(value)


async def _claims(org: str, namespace: str, keys: list[str], now: Any) -> list[Claim]:
    """The claims the heads of `keys` make, read sequentially."""
    return [claim for claim, _ in await _claim_heads(org, namespace, keys, now, strong=True)]


async def _claim_heads(
    org: str, namespace: str, keys: list[str], now: Any, *, strong: bool
) -> list[tuple[Claim, MemoryRow]]:
    """The claims the heads of `keys` make, each with its head, read from the memory
    authority. The whole projection carries `invalid_at` and the rendering
    memory.promote hashes, so a claim's `content_sha256` is the one promotion checks. A
    `high` row is not read."""
    heads = await memory_repo.get_many_by_keys(
        memory_repo.Identity(org=org, namespace=namespace, agent="-"),
        keys,
        scope=request_scope(),
        strong=strong,
        exclude_high_sensitivity=True,
    )
    claims = []
    for head in heads:
        # A claim folds its head's body and hashes its value: a turn before each.
        await asyncio.sleep(0)
        claim = head_claim(head, now)
        if claim is not None:
            claims.append((claim, head))
    return claims


def head_claim(head: MemoryRow, now: Any) -> Claim | None:
    """The claim a row's head makes at `now` (naive UTC), or None."""
    return claim_of(
        memory_key=head.memory_key,
        memory_id=head.memory_id,
        version=head.version,
        memory_type=head.memory_type,
        value=head.value,
        sensitivity=head.sensitivity,
        status=head.status,
        invalid_at=head.invalid_at,
        expires_at=to_naive_utc(head.expires_at),
        valid_to=to_naive_utc(head.valid_to),
        actor=head.actor,
        source_class=head.source_class,
        source_resource_id=head.source_resource_id,
        now=now,
    )


async def _exceptions(org: str, namespace: str, served: list[Dispute]) -> list[list[PairException]]:
    """The decisions recorded for pairs of each served dispute's claims, in the order of
    `served`: that the two both apply, or that they disagree (`recorded_decision`). A
    pair without hashes was allowed while resolving a conflict: it is no decision about
    two definitions and is left out, as is a row that holds both kinds of hash."""
    holders: dict[str, set[int]] = {}
    for at, dispute in enumerate(served):
        for claim in dispute.claims:
            holders.setdefault(claim.memory_key, set()).add(at)
    out: list[list[PairException]] = [[] for _ in served]
    for row in await definition_exceptions(org, namespace, sorted(holders)):
        content = (row["content_sha256_a"], row["content_sha256_b"])
        confirmed = (row["confirmed_sha256_a"], row["confirmed_sha256_b"])
        decision = recorded_decision(content, confirmed)
        if decision is None:
            continue
        on = content if decision == "allow" else confirmed
        exception = PairException(
            memory_key_a=row["memory_key_a"],
            memory_key_b=row["memory_key_b"],
            content_sha256_a=on[0],
            content_sha256_b=on[1],
            allowed_at=row["allowed_at"],
            allowed_by=row["allowed_by"],
            reason=row["reason"],
            decision=decision,
        )
        # A pair whose keys are claims of different disputes is a decision about neither.
        for at in holders[exception.memory_key_a] & holders[exception.memory_key_b]:
            out[at].append(exception)
    return out


def _current(
    dispute: Dispute, recorded: list[PairException]
) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """The key pairs of `dispute` a recorded decision counts for now (`holds`): the ones
    allowed, then the ones confirmed."""
    by_key = {c.memory_key: c for c in dispute.claims}
    allowed: set[tuple[str, str]] = set()
    confirmed: set[tuple[str, str]] = set()
    for e in recorded:
        if holds(e, by_key):
            (allowed if e.decision == "allow" else confirmed).add((e.memory_key_a, e.memory_key_b))
    return allowed, confirmed


def _served(
    disputes: list[Dispute], unread: set[str]
) -> tuple[list[tuple[list[str], Dispute]], set[str]]:
    """The disputes to serve, each with the names it is served under, and the names of
    those left out. A name whose text was not read stays out of a dispute (its other
    holders were not fetched), and disputes are kept in order while the text they serve
    fits the request's bound: a value rewritten larger between the two statements is not
    served past it."""
    out: list[tuple[list[str], Dispute]] = []
    late: set[str] = set()
    left = DEFINITION_WORK_CHARS
    for dispute in disputes:
        names = [n for n in dispute.names if n not in unread]
        if not names:
            continue
        cost = sum(len(c.body or "") for c in dispute.claims)
        if late or cost > left:
            late.update(names)
            continue
        left -= cost
        out.append((names, dispute))
    return out, late


def _wire(
    names: list[str],
    dispute: Dispute,
    state: State,
    exceptions: list[PairException],
    current: set[tuple[str, str]],
) -> DefinitionDispute:
    return DefinitionDispute(
        names=names,
        claims=[
            DefinitionClaim(
                memory_key=c.memory_key,
                memory_id=c.memory_id,
                version=c.version,
                content_sha256=c.content_sha256,
                term=c.term,
                aliases=list(c.aliases),
                body=c.body,
                applies_to=dict(c.applies_to),
                applies_to_invalid=c.applies_to_invalid,
                actor=c.actor,
                source_class=c.source_class,
                source_resource_id=c.source_resource_id,
            )
            for c in dispute.claims
        ],
        state=state,
        exceptions=[
            DefinitionException(
                memory_key_a=e.memory_key_a,
                memory_key_b=e.memory_key_b,
                allowed_at=e.allowed_at,
                allowed_by=e.allowed_by,
                reason=e.reason,
                current=(e.memory_key_a, e.memory_key_b) in current,
            )
            for e in exceptions
            if e.decision == "allow"
        ],
        confirmations=[
            DefinitionConfirmation(
                memory_key_a=e.memory_key_a,
                memory_key_b=e.memory_key_b,
                confirmed_at=e.allowed_at,
                confirmed_by=e.allowed_by,
                reason=e.reason,
                current=(e.memory_key_a, e.memory_key_b) in current,
            )
            for e in exceptions
            if e.decision == "confirm"
        ],
    )
