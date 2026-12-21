"""Live handles: the stored rows of a live result cut to its reply budget, paged by the
principal set that stored them and by no one else, until they expire.

A handle id is `lh_<expiry in base 36>_<128 random bits>`. A read checks the expiry it
names first, so an expired id answers alike whether or not its rows are still kept, and
confirms nothing the id does not already say. Every other read requires the caller's
principal set (`LiveReach.principal`, from `auth.context.principal_of`) and checks
again, on each page served, what a call checks before it runs: the page's namespace,
then the operation's audience stored on it. Anything else answers exactly as an unknown id.

Rows are stored only once every live replica runs `HANDLES_MIGRATION`, so a build that
runs an erasure always knows the table; until then a cut answers with no `next`.
"""

from __future__ import annotations

import asyncio
import json
import re
import secrets
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Final, cast

from server.auth import machines
from server.core.datetimes import utc_now
from server.core.errors import OverloadedError
from server.live.api.models import HANDLE_ID_PATTERN
from server.live.app.reach import LiveReach
from server.live.domain.jsonrows import normalise, row_text
from server.live.domain.model import JsonValue
from server.live.store import handles as handles_store
from server.memory.app.provenance import label_actor
from server.memory.domain.provenance import source_class_for
from server.observability import metrics
from server.settings import settings

# schemas/migrations/318_live_handles.sql
HANDLES_MIGRATION: Final = 318
# not a setting: the row JSON of one stored page, at most; a longer row is a page alone
PAGE_BYTES: Final = 1024 * 1024
# not a setting: how long rows are kept past their expiry, the migration's TTL margin
EXPIRY_GRACE_S: Final = 900
# not a setting: the wait a page read whose reach could not be verified asks for
_REACH_RETRY_S: Final = 5
_ID: Final = re.compile(HANDLE_ID_PATTERN)
_DIGITS: Final = "0123456789abcdefghijklmnopqrstuvwxyz"


@dataclass(frozen=True, slots=True)
class HandleOwner:
    """Who stores a handle: the request's identity tuple and principal set."""

    agent: str
    user_id: str
    session_id: str
    # `LiveReach.principal`: the only principal a handle is read back by.
    principal: str
    source_class: str


def owner_of(
    reach: LiveReach, *, agent: str = "-", user_id: str = "-", session_id: str = "-"
) -> HandleOwner:
    """The owner of what a request stores, from the reach the request was served under:
    every caller of `store` builds its owner here, so a handle's principal is always the
    one `principal_of` gave, whatever it folds in."""
    return HandleOwner(
        agent=agent,
        user_id=user_id,
        session_id=session_id,
        principal=reach.principal,
        source_class=source_class_for(default="external"),
    )


@dataclass(frozen=True, slots=True)
class HandleOrigin:
    """What made a handle's rows, stored beside them."""

    source_id: str = ""
    source_name: str = ""
    # <namespace>/<live source>/<operation>
    op_address: str = ""
    # The digest of the operation and its parameters, and of the parameters alone.
    digest: str = ""
    params_digest: str = ""
    # The operation's audience, checked again on every page read; () for none.
    audience: tuple[str, ...] = ()
    # The call that makes the result again: {op, params, fields?, max_rows?, format?}.
    call: Mapping[str, Any] | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class HandleRef:
    handle_id: str
    expires_at: datetime
    # Every row of the result, or the proven lower bound when not `total_exact`.
    rows_total: int
    total_exact: bool
    # Bytes of row JSON stored.
    bytes: int


@dataclass(frozen=True, slots=True)
class HandlePageRead:
    """The rows of one page read, from `offset`."""

    columns: tuple[tuple[str, str], ...]
    rows: tuple[tuple[JsonValue, ...], ...] = field(repr=False)
    # The JSON length of each row (`jsonrows.row_text`).
    sizes: tuple[int, ...]
    offset: int
    # More rows are stored past these.
    more: bool
    # The process's bound on the live rows it holds ended the window short of `limit`.
    held_back: bool
    rows_total: int
    total_exact: bool
    op_address: str
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class HandleMissing:
    """No handle the caller may read: unknown, another caller's, or out of its reach."""


@dataclass(frozen=True, slots=True)
class HandleExpired:
    expired_at: datetime
    # The call that made it: only for the caller that stored it, still admitted to it,
    # while its rows are kept.
    call: Mapping[str, Any] | None = field(default=None, repr=False)


# What made rows that name no operation.
_NO_ORIGIN: Final = HandleOrigin()


@dataclass(frozen=True, slots=True)
class HandleRows:
    """One result to store as a handle: each namespace's rows filed under it. A bare
    column name is a String column, and a row may be a mapping by column name. `sizes` are
    the rows' measured JSON lengths in order (`ResultTable.sizes`), whose rows are already
    normalised; without them each row is normalised and measured as it is stored."""

    rows_by_namespace: Mapping[str, Sequence[Sequence[Any] | Mapping[str, Any]]] = field(repr=False)
    columns: Sequence[str | tuple[str, str]]
    origin: HandleOrigin = _NO_ORIGIN
    # Every row of the result, or the proven lower bound when not `total_exact`; the rows
    # stored when unset.
    rows_total: int | None = None
    total_exact: bool = True
    sizes: Sequence[int] | None = field(default=None, repr=False)


async def store(
    org: str, results: Sequence[HandleRows], *, owner: HandleOwner, ttl_s: float
) -> list[HandleRef | None]:
    """Store each of `results` as a handle `owner` may page for the lower of `ttl_s` and
    `live_handle_ttl_s` seconds, every page in one insert: one org read and one part for a
    request's cuts. A result's ref is None with no row to store, when not every live
    replica runs `HANDLES_MIGRATION`, or when the org's unexpired handles, with the
    results stored before it, would pass `live_handle_max_bytes_per_org`.

    The bound is read once, then written: stores racing in one org may each pass it, so
    the org may hold what each concurrent store adds past it, which the next store's read
    counts."""
    refs: list[HandleRef | None] = [None] * len(results)
    if not await machines.fleet_at_cached(HANDLES_MIGRATION):
        for _ in results:
            metrics.record_live_handle_refusal(reason="fleet")
        return refs
    prepared = [await _prepared(r) for r in results]
    if not any(held for _, held, _ in prepared):
        return refs
    held_bytes = await handles_store.org_bytes(org)
    expires_at = utc_now() + timedelta(seconds=min(ttl_s, settings.live_handle_ttl_s))
    stamp = _b36(int(expires_at.timestamp()))
    owned = {
        "org": org,
        "agent": owner.agent,
        "user_id": owner.user_id,
        "session_id": owner.session_id,
        "actor": label_actor(),
        "source_class": owner.source_class,
        "principal": owner.principal,
        "expires_at": expires_at,
    }
    rows: list[dict[str, Any]] = []
    for i, (r, (typed, held, sizes)) in enumerate(zip(results, prepared, strict=True)):
        if not held:
            continue
        stored = stored_bytes(sizes)
        if held_bytes + stored > settings.live_handle_max_bytes_per_org:
            metrics.record_live_handle_refusal(reason="org_bytes")
            continue
        held_bytes += stored
        handle_id = f"lh_{stamp}_{secrets.token_hex(16)}"
        total = len(held) if r.rows_total is None else r.rows_total
        origin = r.origin
        common = {
            **owned,
            "handle_id": handle_id,
            "source_id": origin.source_id,
            "source_name": origin.source_name,
            "op_address": origin.op_address,
            "digest": origin.digest,
            "params_digest": origin.params_digest,
            "audience": json.dumps(list(origin.audience)) if origin.audience else "",
            "columns": json.dumps([list(c) for c in typed]),
            "rows_total": total,
            "total_exact": int(r.total_exact),
        }
        call = json.dumps(dict(origin.call)) if origin.call else ""
        rows.extend(await asyncio.to_thread(_paged, held, sizes, common, call))
        refs[i] = HandleRef(handle_id, expires_at, total, r.total_exact, stored)
    if rows:
        # The first handle's id, random, names this block alone.
        await handles_store.insert_pages(rows, rows[0]["handle_id"])
    return refs


def _b36(n: int) -> str:
    out = ""
    while True:
        n, digit = divmod(n, 36)
        out = _DIGITS[digit] + out
        if not n:
            return out


def stored_bytes(sizes: Sequence[int]) -> int:
    """The bytes rows of these JSON lengths take in a handle's pages: each row and the
    separator beside it."""
    return sum(sizes) + 2 * len(sizes)


async def _prepared(
    r: HandleRows,
) -> tuple[list[tuple[str, str]], list[tuple[str, Sequence[JsonValue]]], list[int]]:
    """A result's (name, type) columns, its rows as JSON values in column order beside
    their namespace, and each row's JSON length."""
    typed = [(c, "String") if isinstance(c, str) else (str(c[0]), str(c[1])) for c in r.columns]
    given = [(ns, row) for ns, rows in r.rows_by_namespace.items() for row in rows]
    if r.sizes is not None:
        return typed, cast(list[tuple[str, Sequence[JsonValue]]], given), list(r.sizes)
    held, sizes = await asyncio.to_thread(_measured, given, [n for n, _ in typed])
    return typed, held, sizes


def _measured(
    held: list[tuple[str, Sequence[Any] | Mapping[str, Any]]], names: Sequence[str]
) -> tuple[list[tuple[str, Sequence[JsonValue]]], list[int]]:
    """Each row as JSON values in column order, and its JSON length."""
    out: list[tuple[str, Sequence[JsonValue]]] = []
    for ns, row in held:
        values = [row.get(n) for n in names] if isinstance(row, Mapping) else row
        out.append((ns, tuple(normalise(v) for v in values)))
    return out, [len(row_text(row)) for _, row in out]


def _paged(
    held: Sequence[tuple[str, Sequence[JsonValue]]],
    sizes: Sequence[int],
    common: Mapping[str, Any],
    call: str,
) -> list[dict[str, Any]]:
    """The page rows of a handle: whole rows of at most `PAGE_BYTES` of JSON each, one
    namespace a page, numbered in order across namespaces, the call on page 0 alone. One
    JSON write per page, its rows separated as `jsonrows.row_text` writes them."""
    out: list[dict[str, Any]] = []
    start = 0
    while start < len(held):
        ns = held[start][0]
        end, size = start + 1, sizes[start] + 2
        while end < len(held) and held[end][0] == ns and size + sizes[end] + 2 <= PAGE_BYTES:
            size += sizes[end] + 2
            end += 1
        out.append(
            {
                **common,
                "namespace": ns,
                "page": len(out),
                "call": "" if out else call,
                "rows": json.dumps([list(row) for _, row in held[start:end]]),
                "first_row": start,
                "row_count": end - start,
                # `[`, the rows with `, ` between them, and `]`.
                "bytes": size,
            }
        )
        start = end
    return out


async def read(
    org: str,
    handle_id: str,
    reach: LiveReach,
    *,
    offset: int,
    limit: int,
    reserve: Callable[[int], bool],
) -> HandlePageRead | HandleMissing | HandleExpired:
    """The rows `[offset, offset + limit)` of a handle, from Loom's store alone. An id
    past the expiry it names answers `HandleExpired`, with the call that made it only for
    the caller that stored it, still admitted. Another principal set, or a page whose
    namespace or operation audience the caller is now outside, answers `HandleMissing`,
    exactly as an unknown id; a reach that cannot be verified raises `OverloadedError`.
    `reserve(n)` asks the process for the `n` bytes of a stored page before its rows are
    read (`broker.reserve_result_bytes`); the first page it refuses ends the window."""
    m = _ID.fullmatch(handle_id)
    if m is None:
        return HandleMissing()
    try:
        expired_at = datetime.fromtimestamp(int(m[1], 36), UTC)
    except (OverflowError, ValueError, OSError):
        return HandleMissing()  # past any time Loom names: no id it made
    if expired_at <= utc_now():
        return await _expired(org, handle_id, reach, expired_at)
    # One row past the window says whether more are stored.
    stored = await handles_store.pages(org, handle_id, reach.principal, offset, offset + limit + 1)
    if not stored or stored[0]["page"] != 0:
        return HandleMissing()
    # A second guard: the statement already reads only the caller's rows.
    if any(p["principal"] != reach.principal for p in stored):
        return HandleMissing()
    for namespace, audience in sorted({(p["namespace"], p["audience"]) for p in stored}):
        admitted = await _admitted(reach, namespace, audience)
        if admitted is None:
            raise OverloadedError(
                "live reach could not be verified; retry",
                retry_after_s=_REACH_RETRY_S,
                reason="reach_unverified",
            )
        if not admitted:
            return HandleMissing()
    window = [p for p in stored if p["in_window"]]
    granted = 0
    while granted < len(window) and reserve(int(window[granted]["bytes"])):
        granted += 1
    held = window[:granted]
    texts: list[str] = []
    if held:
        texts = await handles_store.page_rows(
            org, handle_id, reach.principal, [int(p["page"]) for p in held]
        )
    if len(texts) != len(held):
        # Expired or erased since its pages were listed.
        if expired_at <= utc_now():
            return await _expired(org, handle_id, reach, expired_at)
        return HandleMissing()
    held_rows = [(int(p["first_row"]), text) for p, text in zip(held, texts, strict=True)]
    return await asyncio.to_thread(
        _window, stored[0], held_rows, offset, limit, granted < len(window)
    )


async def _expired(
    org: str, handle_id: str, reach: LiveReach, expired_at: datetime
) -> HandleExpired:
    """An expired handle, with the call that made it only for the caller that stored it,
    still admitted, while page 0 is kept."""
    head = await handles_store.head(org, handle_id, EXPIRY_GRACE_S)
    call = None
    if (
        head is not None
        and head["call"]
        and head["principal"] == reach.principal
        and await _admitted(reach, head["namespace"], head["audience"]) is True
    ):
        call = json.loads(head["call"])
    return HandleExpired(expired_at, call)


async def _admitted(reach: LiveReach, namespace: str, audience: str) -> bool | None:
    """What a call checks before it runs, checked again for a stored page: the caller
    reads the page's namespace, then is in the operation audience stored on it ('' admits
    every reader)."""
    admitted = await reach.admits(namespace)
    if admitted is not True:
        return admitted
    return await reach.audience_admits(namespace, json.loads(audience) if audience else ())


def _window(
    head: Mapping[str, Any],
    pages: Sequence[tuple[int, str]],
    offset: int,
    limit: int,
    refused: bool,
) -> HandlePageRead:
    """The rows from `offset` of `pages`, each its first row and its row JSON, at most
    `limit`, under the header of page 0, `head`, and whether more follow; `refused`: the
    pages past these were not read."""
    end = offset + limit + 1
    rows: list[tuple[JsonValue, ...]] = []
    for first, text in pages:
        held = json.loads(text)
        rows.extend(tuple(r) for r in held[max(0, offset - first) : end - first])
    kept = tuple(rows[:limit])
    return HandlePageRead(
        columns=tuple((str(name), str(kind)) for name, kind in json.loads(head["page_columns"])),
        rows=kept,
        sizes=tuple(len(row_text(row)) for row in kept),
        offset=offset,
        more=refused or len(rows) > limit,
        held_back=refused and len(kept) < limit,
        rows_total=int(head["rows_total"]),
        total_exact=bool(head["total_exact"]),
        op_address=str(head["op_address"]),
        expires_at=head["expires_at"],
    )
