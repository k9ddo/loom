"""Fill mirror leg pools after admission, retaining no denied chunk text."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from server.core import per_item_scope, pg, request_work
from server.core.ch import query_tag, sequential_reads, set_query_tag
from server.core.datetimes import parse_iso_dt
from server.core.diagnostics import private_work
from server.knowledge.app import coverage_tally
from server.knowledge.app.search import HybridSearchQuery, _common_where, literal_dropped
from server.knowledge.app.source_access import Admitted, ReadPlan
from server.knowledge.domain.access_list import candidate_keys
from server.knowledge.domain.search_order import copy_position
from server.knowledge.store import source_candidates as store
from server.observability import degradations


@dataclass(frozen=True)
class Hydrated:
    admitted: Admitted
    row: dict[str, Any]


def _family(item: Admitted) -> tuple[str, str]:
    return item.namespace, item.candidate["source_uri"].rsplit("#", 1)[0]


async def collect_leg(
    plan: ReadPlan,
    query: HybridSearchQuery,
    leg: store.Leg,
    *,
    limit: int,
    ordinary: set[tuple[str, str]] | None = None,
    filled: dict[store.Leg, Admitted] | None = None,
) -> list[Admitted]:
    """Close one ranked discovery stream when its admitted pool fills or it ends
    (`_first_admitted`). A pool that fills names its last copy in `filled`: the stream
    was closed there, so copies may follow it.

    With a tally open, the leg also counts the copies of the sources whose listing is
    past the bound (`ReadPlan.stale_sources`) from a statement of its own, closed at
    `limit` rows (`_count_stale`): the stream never reads them.

    A failed statement leaves every mirror unread, except the literal leg's: that leg
    is additive, so its failure drops its own pool and the other legs still serve, as
    on the ordinary scan (`search.literal_scan`)."""
    sources = _asked(plan.discovery_sources, query)
    stale = _asked(plan.stale_sources, query) if coverage_tally.counting() else {}
    if not (sources or stale) or limit <= 0:
        return []
    set_query_tag("knowledge.mirror.search")
    out: list[Admitted] = []
    try:
        with sequential_reads(), private_work():
            if sources:
                out = await _first_admitted(
                    plan, query, leg, sources, plan.check, limit=limit, ordinary=ordinary
                )
            if stale:
                after = query.after if leg == "recent" else None
                await _count_stale(plan, query, leg, stale, limit=limit, after=after)
    except Exception:  # noqa: BLE001 — a discovery failure invalidates every mirror leg
        if leg == "literal":
            # An additive leg: it drops alone, named without its error as `mirror_unread`
            # is, since the read spans copies the caller may not see.
            literal_dropped()
            return []
        degradations.partial("knowledge", "mirror_unread")
        plan.failed = plan.unread = True
        request_work.mark_mirrored()
    if plan.failed or plan.unread:
        return []
    if filled is not None and len(out) >= limit:
        filled[leg] = out[-1]
    return out


def _asked(
    sources: dict[tuple[str, str], str], query: HybridSearchQuery
) -> dict[tuple[str, str], str]:
    """The `(mirror, source id)` entries of `sources` registered on a namespace `query` reads."""
    return {key: original for key, original in sources.items() if original in query.namespaces}


def _statement(
    plan: ReadPlan,
    query: HybridSearchQuery,
    leg: store.Leg,
    sources: dict[tuple[str, str], str],
    *,
    after: tuple[datetime, str, str, int] | None,
    limit: int | None = None,
) -> tuple[str, dict[str, Any]]:
    """The discovery statement of `leg` over the copies of `sources` in their mirrors,
    ended at `limit` rows when one is given. The literal leg's keeps the copies holding
    one of the query's literal terms."""
    # served: hidden_text.served
    mirrors = tuple(sorted({ns for ns, _sid in sources}))
    # A mirror copy of a source assigned to a worker subject is judged by its own list's
    # age (`ReadPlan.current`), so this read takes the scope without the copy stamp check
    # of `search._where`.
    leg_query = replace(query, namespaces=mirrors, literal_leg=leg == "literal")
    where, params = _common_where(leg_query)
    where.append("hasAny(tags, {source_tags:Array(String)})")
    params.update(
        source_tags=sorted({"source-id:" + sid for _ns, sid in sources}),
        toks=query.tokens,
        keys=query.keys,
    )
    reader = plan.discovery_reader
    coarse = (
        None
        if pg.enabled()
        else candidate_keys(
            subject=reader.subject if reader else "",
            emails=reader.emails if reader else frozenset(),
            domains=reader.domains if reader else frozenset(),
        )
    )
    return store.statement(where, params, leg=leg, access_keys=coarse, after=after, limit=limit)


async def _first_admitted(
    plan: ReadPlan,
    query: HybridSearchQuery,
    leg: store.Leg,
    sources: dict[tuple[str, str], str],
    check: Callable[..., Awaitable[list[Admitted]]],
    *,
    limit: int,
    ordinary: set[tuple[str, str]] | None,
) -> list[Admitted]:
    """The first `limit` copies of `sources` that `leg` ranks, each chunk once, that
    `check` admits and search would show (`ReadPlan.discoverable`), read 64 chunks a
    check from one statement closed once they are found or it ends. The bound falls after
    the check, so a copy the reader cannot open takes no place in it. A copy of a document
    the ordinary scan ranked (`ordinary`) is left out, and on a later page of a search
    ordered by date (`query.after`) a copy counts only when the date and the address it
    is served under sort after the position (`search_order.copy_position`): a copy at the
    position's own address and second is left out whatever its version, as one answered
    or shadowed there."""
    after = query.after if leg == "recent" else None
    ordinary = ordinary or set()
    out: list[Admitted] = []
    seen: set[tuple[str, str, int]] = set()

    async def take(batch: list[dict[str, Any]]) -> None:
        for item in await check(batch, chunks=True):
            if not plan.discoverable(item):
                continue  # a fetch by address still serves it
            family = _family(item)
            key = (*family, int(item.candidate["chunk_idx"]))
            if after is not None:
                dated_at = parse_iso_dt(item.candidate.get("dated_at"))
                if copy_position(dated_at, *family) >= after:
                    continue  # answered on an earlier page, under its original address
            if family not in ordinary and key not in seen:
                seen.add(key)
                out.append(item)
                if len(out) >= limit:
                    break

    # Open and consume in this coroutine: acquiring all streams first can deadlock when
    # selected legs exceed the available stream slots.
    async with store.candidates(*_statement(plan, query, leg, sources, after=after)) as stream:
        batch = []
        async for row in stream:
            batch.append(row)
            if len(batch) == 64:
                await take(batch)
                batch = []
                if len(out) >= limit or plan.failed or plan.unread:
                    break  # a failed check admits nothing more
        if batch and len(out) < limit:
            await take(batch)
    return out


async def _count_stale(
    plan: ReadPlan,
    query: HybridSearchQuery,
    leg: store.Leg,
    stale: dict[tuple[str, str], str],
    *,
    limit: int,
    after: tuple[datetime, str, str, int] | None,
) -> None:
    """Count the copies of `stale` that `leg` ranks first, at most `limit` rows, whose
    access list admits the reader (`ReadPlan.count_stale`). The statement ends at
    `limit` rows, so a source that stopped syncing costs one bounded read however many
    copies it holds, and its copies never crowd the stream of the sources served."""
    sql, params = _statement(plan, query, leg, stale, after=after, limit=limit)
    async with store.candidates(sql, params) as stream:
        rows = [row async for row in stream]
    for start in range(0, len(rows), 64):
        await plan.count_stale(rows[start : start + 64], chunks=True)


async def count_left_out(
    plan: ReadPlan,
    query: HybridSearchQuery,
    *,
    legs: tuple[store.Leg, ...],
    ordinary: set[tuple[str, str]] | None = None,
) -> None:
    """Count the copies the request's per-item scope leaves out of a search
    (`ReadPlan.left_out_sources`) as a pass that served them gathers them
    (`collect_leg`): on each of `legs`, the first `query.top_k` its statement ranks that
    the reader's per-item check admits and search would show
    (`ReadPlan.check_left_out`), of no document the ordinary scan ranked (`ordinary`).
    The bound falls after the check, so the count reads the same whether or not a copy
    the reader cannot open ranks above one it can. The legs read at once, as `discover`
    reads them, and the count is taken before the page is cut. A failed read fails the
    plan and the answer names no count: the plan serves no copy, so no mirror goes
    unread."""
    left_out = _asked(plan.left_out_sources, query)
    if not left_out or query.top_k <= 0 or plan.failed:
        return
    pools: list[list[Admitted]] = []
    try:
        # Runs in the search's own task: the tag ends with the count.
        with query_tag("knowledge.mirror.count_left_out"), sequential_reads(), private_work():
            async with asyncio.TaskGroup() as group:
                reads = [
                    group.create_task(
                        _first_admitted(
                            plan,
                            query,
                            leg,
                            left_out,
                            plan.check_left_out,
                            limit=query.top_k,
                            ordinary=ordinary,
                        )
                    )
                    for leg in legs
                ]
            pools = [read.result() for read in reads]
    except Exception:  # noqa: BLE001 — a failed count serves nothing and leaves no mirror unread
        plan.failed = True
    if plan.failed:
        per_item_scope.note_uncounted()
        return
    per_item_scope.note_left_out(
        (item.candidate["namespace"], item.candidate["source_uri"])
        for pool in pools
        for item in pool
    )


async def discover(
    plan: ReadPlan,
    query: HybridSearchQuery,
    *,
    legs: tuple[store.Leg, ...],
    limit: int,
    ordinary: set[tuple[str, str]] | None = None,
    filled: dict[store.Leg, Admitted] | None = None,
) -> dict[store.Leg, list[Admitted]]:
    """Select all discovery queries from the request, independently of hidden matches."""
    pools = await asyncio.gather(
        *(
            collect_leg(plan, query, leg, limit=limit, ordinary=ordinary, filled=filled)
            for leg in legs
        )
    )
    if plan.failed or plan.unread:
        return {}
    return await recheck(plan, dict(zip(legs, pools, strict=True)), discovery=True)


async def hydrate(
    plan: ReadPlan,
    pools: dict[store.Leg, list[Admitted]],
    *,
    model: str,
    discovery: bool,
    embedded_only: bool = True,
) -> dict[store.Leg, list[Hydrated]]:
    """Keep text private until its exact key passes the post-fetch permission check;
    `discovery` as `recheck` takes it."""
    if plan.failed or plan.unread:
        return {}
    set_query_tag("knowledge.mirror.hydrate")
    try:
        with private_work(), sequential_reads():
            checked = await recheck(plan, pools, discovery=discovery)
            keys = list(
                dict.fromkeys(
                    store.chunk_key(item.candidate) for pool in checked.values() for item in pool
                )
            )
            rows = {}
            for start in range(0, len(keys), 64):
                batch = keys[start : start + 64]
                wanted = set(batch)
                for row in await store.chunks(plan.org, model, batch, embedded_only=embedded_only):
                    key = store.chunk_key(row)
                    # MergeTree retries can leave physical duplicates. Ambiguous
                    # hydration discards the leg rather than picking one payload.
                    if key not in wanted or key in rows:
                        raise ValueError("ambiguous hydrated chunk")
                    rows[key] = row
            checked = await recheck(plan, checked, discovery=discovery)
            return {
                leg: [
                    Hydrated(item, rows[store.chunk_key(item.candidate)])
                    for item in pool
                    if store.chunk_key(item.candidate) in rows
                ]
                for leg, pool in checked.items()
            }
    except Exception:  # noqa: BLE001 — conditional hydration must not expose partial mirror results
        plan.failed = True
        return {}


async def recheck(
    plan: ReadPlan, pools: dict[store.Leg, list[Admitted]], *, discovery: bool
) -> dict[store.Leg, list[Admitted]]:
    """Re-read retained permissions before content use, keeping each leg's own scores.
    `discovery` for a search, which also drops a copy search leaves out (`discoverable`),
    as `collect_leg` does; a read by address keeps it."""
    set_query_tag("knowledge.mirror.recheck")
    unique = {
        store.chunk_key(item.candidate): item.candidate for pool in pools.values() for item in pool
    }
    candidates = list(unique.values())
    admitted = {}
    for start in range(0, len(candidates), 64):
        checked = await plan.check(candidates[start : start + 64], chunks=True)
        admitted.update({store.chunk_key(item.candidate): item for item in checked})
    if plan.failed or plan.unread:
        return {}
    # A listing or group snapshot may expire, or a source turn `discover_org_wide` off,
    # while another batch is rechecked.
    admitted = {
        key: item
        for key, item in admitted.items()
        if plan.current(item) and (not discovery or plan.discoverable(item))
    }
    return {
        leg: [
            replace(
                admitted[store.chunk_key(item.candidate)],
                namespace=item.namespace,
                candidate=item.candidate,
            )
            for item in pool
            if store.chunk_key(item.candidate) in admitted
        ]
        for leg, pool in pools.items()
    }
