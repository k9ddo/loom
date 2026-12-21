"""Where a card owner's copies are brought to its wanted tags (`catalog_tags.retag`)
(docs/architecture/source-governance.md, Card tags).

The catalogue leg of the knowledge_source_governance worker takes every owner whose
copies are in a namespace: an active source shown to every reader of its namespace
(served or a worker's), from the active sources the pass read once for its legs, and a
repository set with a card. Their cards and their states are read in one statement
across orgs each, and a chat source's channel names in one per org. An owner is due when
its card moved since its last scan (`card_tag_state.moved`: another wanted digest or
another card version), when its last scan did not finish, or when its last full check is
older than `knowledge_source_sync_full_interval_seconds`, which restores tags an older
build's rewrite dropped. A moved card's scan waits until no process can still stamp a
copy from a card it cached before the edit (`catalog_tags.cards_settled`): an edit that
changes no tag is scanned for too, since one undone within that window leaves the digest
as it was and copies stamped from the version between. Unfinished owners go first, then
the oldest check. Up to CATALOG_CONCURRENCY owners run at once, each under its own lease
(a source's sync turn lease, so a visit never runs beside its turn) and in its org's
context; none starts past the pass's budget, and one owner's failure stops no other. A
visit reads its source's registration, its state and its wanted tags again under the
lease, since an edit, a sync turn or another replica's visit may have moved them since
the pass read them, and leaves a source removed or replaced since.

Before the retags, the leg refreshes the catalogue's rows of each source it takes
(`catalog_stats.refresh`): every one whose newest clocks row is missing or older than
`catalog_stats.REFRESH_AFTER_S`, missing rows first and then the oldest, one copy
namespace at a time in turn, under the same lease and with the same concurrency, until
`refresh_stop_at`. The copies of the due sources whose count is due are read in one read
per copy namespace, which the first visit there runs, so every visit started writes its
clocks row. That phase has its own share of the pass, so a large retag never holds a
source's clocks back, and it writes nothing until every live replica runs the stats
table's migration.

Beside them an index lane refreshes the catalogue index (`catalog_section.refresh_index`)
of each active namespace that holds an active source or index rows, of an org that takes
work, CATALOG_CONCURRENCY at once; none starts past `stop_at`, and each embeds until then
at most, leaving the rest for the next pass. The lane goes round the namespaces in name
order from the first one the last pass did not reach (`INDEX_CURSOR` of the worker's
cursor), so a pass that runs out of time never leaves the same namespaces behind. An
inactive namespace that holds index rows, such as one a build without the index erased,
is refreshed as retired: its lines become tombstones, purged after their keep.

Beside the retags, a probe lane runs the examples of every active source's card that are
due (`catalog_probe.due`): changed since their last run, or a day old. One probe runs at a
time, the oldest first, in no retag slot, so a probe waiting on the embedder holds no
owner back; none starts past `stop_at`, and one still running then is cut with nothing
written. The lane then publishes how many active sources a probe flags
(`metrics_gauges.set_cards_probe_failing`). A mirrored source's examples run here too,
as a plain reader of its namespace, which is admitted to none of the mirror's private
items.

A mirrored source's copies are brought at the end of its sync turn (`in_turn`), under the
turn's lease and inside its private scope, and its catalogue rows are refreshed there:
nothing of a mirror leaves it, so the governance pass, whose figures are public, never
reaches one. That retag has bounds of its own, set when the turn ends: TURN_SECONDS,
TURN_BATCHES and `turn_pages()`, so a large mirror adds seconds to its turn and leaves
the rest for its next one.
"""

from __future__ import annotations

import asyncio
import bisect
import itertools
import math
import time
from collections.abc import Collection, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from server.code.app.index.pass_budget import PassBudget
from server.core import leases, org_registry
from server.core.background import bounded_gather, gather_or_cancel
from server.core.ch import query_tag, sequential_reads
from server.core.datetimes import as_aware_utc, utc_now
from server.knowledge.app import catalog_probe, catalog_stats, catalog_tags
from server.knowledge.app.catalog_tags import Owner, RetagResult
from server.knowledge.domain.card_tag_state import OwnerState, moved
from server.knowledge.domain.card_tags import Wanted
from server.knowledge.domain.sources import NAMESPACE_ACCESS, TURN_LEASE_TTL_S, KnowledgeSource
from server.knowledge.store import catalog as catalog_store
from server.knowledge.store import sources as source_store
from server.llm import customer
from server.memory.domain.provenance import pipeline_actor
from server.observability import metrics_gauges
from server.settings import settings
from server.workers import pass_context
from server.workers.status import set_worker_identity

if TYPE_CHECKING:  # source_governance imports source_sync, which imports this module
    from server.knowledge.app.source_governance import PassReads

WORKER = "knowledge_source_governance"
CATALOG_CONCURRENCY = 4  # not a setting: owners retagged at once, each under its own lease
# A sync turn's retag holds the next mirrored turns back by TURN_SECONDS at most, and
# leaves what it does not reach for its source's next turn.
TURN_SECONDS = 5.0  # not a setting: what the retag adds to its turn at most
TURN_BATCHES = 5  # not a setting: batches the retag writes at most, within TURN_SECONDS
# The key of the worker's cursor that holds [org, namespace], the first namespace the last
# pass's index lane did not reach: the next pass starts there.
INDEX_CURSOR = "catalog_index"

StateKey = tuple[str, str, str]  # (org, namespace, state key)


@dataclass(slots=True)
class Tally:
    owners: int = 0  # owners whose copies a scan reached
    rewritten: int = 0
    pending: int = 0  # due owners the pass left not brought to their wanted tags
    refreshed: int = 0  # sources whose catalogue rows the pass refreshed
    probed: int = 0  # cards whose examples the pass ran
    behind: bool = False  # a due owner left pending or unrefreshed, or one not started

    def add(self, r: RetagResult) -> None:
        self.owners += 1
        self.rewritten += r.rewritten

    def left_pending(self) -> None:
        """A due owner the pass did not bring to its wanted tags."""
        self.pending += 1
        self.behind = True

    def counts(self) -> dict[str, int]:
        return {
            "tags_rewritten": self.rewritten,
            "tags_pending": self.pending,
            "cards_refreshed": self.refreshed,
            "cards_probed": self.probed,
        }

    def any(self) -> bool:
        return bool(self.owners or self.rewritten or self.pending or self.refreshed or self.probed)


def due(w: Wanted, state: OwnerState | None, now: datetime) -> bool:
    """Whether the owner's copies are to be scanned: never scanned, a moved card, an
    unfinished scan, or a full check older than the full listing interval."""
    if state is None or moved(state, w) or state.pending or state.checked_at is None:
        return True
    return now - state.checked_at >= timedelta(
        seconds=settings.knowledge_source_sync_full_interval_seconds
    )


def turn_pages() -> int:
    """Pages of copies a sync turn's retag reads at most: enough that the current copies
    of a mirror of `knowledge_source_max_documents`, its source taking a turn each sync
    pass, are checked in full within `knowledge_source_sync_full_interval_seconds`. A pass
    starts `knowledge_source_sync_interval_seconds` after the last one ended, at most
    `knowledge_source_sync_max_pass_seconds` after it started."""
    gap = (
        settings.knowledge_source_sync_interval_seconds
        + settings.knowledge_source_sync_max_pass_seconds
    )
    turns = max(1, settings.knowledge_source_sync_full_interval_seconds // gap)
    return math.ceil(settings.knowledge_source_max_documents / (turns * catalog_tags.SCAN_PAGE))


def waits(w: Wanted, state: OwnerState | None, now: datetime) -> bool:
    """Whether a due owner's scan of a moved card waits for a later pass: a write path may
    still stamp a copy from a card it cached before the edit, after the scan passed it
    (`catalog_tags.cards_settled`)."""
    return (state is None or moved(state, w)) and not catalog_tags.cards_settled(w, now)


def _order(state: OwnerState | None) -> tuple[int, float]:
    """Unfinished owners first, those never scanned among them, then the oldest check."""
    if state is None:
        return (0, 0.0)
    checked = state.checked_at.timestamp() if state.checked_at else 0.0
    return (0 if state.pending else 1, checked)


async def owners(reads: PassReads) -> list[Owner]:
    """Every card owner in an active namespace whose copies are in that namespace: each
    active source shown to every reader of its namespace, then each repository set with a
    card. The active sources and the inactive namespaces are the pass's `reads`."""
    found = [
        o
        for s in await reads.active_sources()
        if s.access == NAMESPACE_ACCESS and (o := catalog_tags.source_owner(s)) is not None
    ]
    found += [
        catalog_tags.repository_owner(
            str(r["org"]), str(r["namespace"]), str(r["card_key"]).removeprefix("repo:")
        )
        for r in await catalog_store.repository_cards()
    ]
    inactive = await reads.inactive_namespaces({(o.org, o.namespace) for o in found})
    return [o for o in found if (o.org, o.namespace) not in inactive]


async def _states(found: Sequence[Owner]) -> dict[StateKey, OwnerState]:
    """Each owner's state, in one read across orgs."""
    rows = await catalog_store.read_owner_states([(o.org, *o.state_at) for o in found])
    return {key: OwnerState.parse(detail) for key, detail in rows.items()}


async def _registered(owner: Owner) -> Owner | None:
    """The owner with its source's registration read again, under its lease: a `repo` or
    an `author_tags` set since the pass read it changes what its copies are to carry.
    None once the source was removed or replaced (another source id under its name),
    whose copies are no longer the owner's. A repository set has no registration."""
    if owner.source is None:
        return owner
    with sequential_reads():
        src = await source_store.get_source(owner.org, owner.namespace, owner.card_key)
    if src is None or src.source_id != owner.source.source_id:
        return None
    return replace(owner, source=src)


async def _fresh(owner: Owner) -> tuple[Wanted, OwnerState | None]:
    """The owner's wanted tags and state read afresh, under its lease."""
    key = (owner.org, *owner.state_at)
    with sequential_reads():
        detail = (await catalog_store.read_owner_states([key])).get(key)
        [w] = await catalog_tags.wanted_of([owner])
    return w, OwnerState.parse(detail) if detail is not None else None


async def _visit(owner: Owner, budget: PassBudget, tally: Tally) -> bool:
    """One owner's visit under its lease, in its org's context, on its registration, its
    wanted tags and its state read again, since an edit, a sync turn or another
    replica's visit may have moved them after the pass read them. Whether the owner is
    left pending."""
    with (
        customer.for_org(owner.org, namespace=owner.namespace),
        pipeline_actor(owner.actor),
    ):
        set_worker_identity(WORKER, org=owner.org, namespace=owner.namespace)
        with query_tag(catalog_tags.ROUTE):
            async with leases.cluster_lease(owner.lease, ttl_s=TURN_LEASE_TTL_S):
                fresh = await _registered(owner)
                if fresh is None:  # removed or replaced: no copy is the owner's any more
                    return False
                w, state = await _fresh(fresh)
                at = utc_now()
                if not due(w, state, at):  # brought by another visit or a turn since
                    return False
                if waits(w, state, at):  # edited since the pass's read
                    return True
                result = await catalog_tags.retag(fresh, w, state, budget)
                tally.add(result)
                return result.pending


StatsKey = tuple[str, str, str]  # (org, copies' namespace, source id)
Place = tuple[str, str]  # (org, copies' namespace)


def _stats_key(owner: Owner) -> StatsKey:
    assert owner.source is not None
    return owner.org, owner.copies[0], owner.source.source_id


def _by_place(due: Sequence[tuple[Owner, StatsKey]]) -> list[tuple[Owner, StatsKey]]:
    """`due`, oldest first, taken one copy namespace at a time in turn: each namespace's
    oldest, then each one's next, so the visits running at once start in different
    namespaces and their count reads run side by side, none waiting behind another's."""
    places: dict[Place, list[tuple[Owner, StatsKey]]] = {}
    for d in due:
        places.setdefault(d[1][:2], []).append(d)
    return [d for turn in itertools.zip_longest(*places.values()) for d in turn if d is not None]


async def _refresh_visit(owner: Owner, counted: catalog_stats.Counted | None) -> bool:
    """One source's catalogue rows refreshed under its lease, in its org's context, on its
    registration read again, with the count the pass read for it (`counted`); whether a
    generation was written. A source refreshed by another replica since the pass read its
    clocks is left."""
    with customer.for_org(owner.org, namespace=owner.namespace):
        set_worker_identity(WORKER, org=owner.org, namespace=owner.namespace)
        with query_tag(catalog_stats.ROUTE):
            async with leases.cluster_lease(owner.lease, ttl_s=TURN_LEASE_TTL_S):
                fresh = await _registered(owner)
                if fresh is None or fresh.source is None:
                    return False
                written = await catalog_stats.refresh(
                    fresh.source, counted=counted, read_counts=False
                )
                return written > 0


async def _count_read(
    org: str,
    namespace: str,
    owners: Sequence[tuple[Owner, catalog_stats.CountRead | None]],
    now: datetime,
) -> dict[StatsKey, catalog_stats.Counted]:
    """The copies of the sources among `owners` whose count is due, from one read of their
    namespace (`catalog_stats.count_owners`). A failed read is noted and answers none, so
    its sources keep the count that stands."""
    try:
        with customer.for_org(org, namespace=namespace), query_tag(catalog_stats.ROUTE):
            found = await catalog_stats.count_owners(org, namespace, owners, now)
    except Exception as e:  # noqa: BLE001 — one namespace's count must not stop the others
        pass_context.note_failure(e, "catalog count")
        return {}
    return {(org, namespace, sid): c for sid, c in found.items()}


async def refresh_phase(found: Sequence[Owner], *, stop_at: float, tally: Tally) -> None:
    """The catalogue rows of every source among `found` that is due, missing rows first
    and then the oldest, one copy namespace at a time in turn (`_by_place`),
    CATALOG_CONCURRENCY at once; none starts past `stop_at`, and a due source left marks
    the tally behind. One clocks read across the orgs, and one count read per copy
    namespace for the due sources whose count is due there, run by the first visit of the
    namespace while its others wait for it: a visit that starts writes its source's clocks
    row however long the count reads take. Nothing is read or written until every live
    replica runs the stats table's migration. A failed fleet or clocks read is noted and
    marks the tally behind: the retags run all the same."""
    keyed = [(o, _stats_key(o)) for o in found if o.source is not None]
    if not keyed:
        return
    try:
        if not await catalog_stats.require_stats_fleet():
            return
        with sequential_reads():
            newest = await catalog_store.newest_clocks(sorted({o.org for o, _ in keyed}))
    except Exception as e:  # noqa: BLE001 — a failed stats read must not stop the retags
        pass_context.note_failure(e, "catalog refresh")
        tally.behind = True
        return
    now = utc_now()

    def refreshed_at(key: StatsKey) -> datetime | None:
        return newest[key][0] if key in newest else None

    def order(owner_key: tuple[Owner, StatsKey]) -> float:
        at = refreshed_at(owner_key[1])
        return as_aware_utc(at).timestamp() if at is not None else float("-inf")

    due = _by_place(
        [
            (o, key)
            for o, key in sorted(keyed, key=order)
            if catalog_stats.refresh_due(refreshed_at(key), now)
        ]
    )
    places: dict[Place, list[tuple[Owner, catalog_stats.CountRead | None]]] = {}
    for o, key in due:
        last = catalog_stats.standing(newest[key][1]).counts if key in newest else None
        places.setdefault(key[:2], []).append((o, last))
    counted: dict[StatsKey, catalog_stats.Counted] = {}
    read: set[Place] = set()
    locks = {place: asyncio.Lock() for place in places}
    budget = PassBudget(time.monotonic(), stop_at)

    async def visit(owner: Owner, key: StatsKey) -> None:
        if budget.exhausted():
            tally.behind = True
            return
        place = key[:2]
        async with locks[place]:  # the namespace's first visit counts for all its sources
            if place not in read:
                counted.update(await _count_read(*place, places[place], now))
                read.add(place)
        try:
            if await _refresh_visit(owner, counted.get(key)):
                tally.refreshed += 1
        except leases.LeaseBusy:
            pass  # a sync turn holds the source: the next pass
        except Exception as e:  # noqa: BLE001 — one source's refresh must not stop the others
            pass_context.note_failure(e, "catalog refresh")

    await bounded_gather(CATALOG_CONCURRENCY, [visit(*d) for d in due])


ProbeKey = tuple[str, str, str]  # (org, namespace, source id)


async def probe_lane(
    reads: PassReads, refused: Collection[str] | None, *, stop_at: float, tally: Tally
) -> None:
    """The due probes of the active sources of the orgs that take work, in active
    namespaces, the oldest first, one at a time (`catalog_probe.run`); none starts past
    `stop_at`, and one running then is cut there, which ends the lane with nothing of it
    written. Then the gauge of the sources whose newest probe flags their card, from the
    rows the lane read and the probes it ran. One read of the cards with examples and one
    of the newest probe rows across the orgs; nothing is read until every live replica
    runs the stats table's migration, and a failed read is noted and publishes nothing."""
    try:
        if not await catalog_stats.require_stats_fleet():
            return
        srcs = await probe_sources(reads, refused)
        with sequential_reads():
            examples = await catalog_store.cards_with_examples() if srcs else {}
            newest = await catalog_store.newest_probes(sorted({s.org for s in srcs}))
    except Exception as e:  # noqa: BLE001 — a failed probe read must not stop the retags
        pass_context.note_failure(e, "catalog probe")
        return
    now = utc_now()
    flags: dict[ProbeKey, bool] = {}
    queued: list[tuple[float, KnowledgeSource]] = []
    for src in srcs:
        key = (src.org, src.namespace, src.source_id)
        last = newest.get(key)
        if last is None and key not in examples:
            continue  # no examples and no probe row: nothing to run or to clear
        probe = catalog_probe.parse_probe(last[1]) if last else None
        flags[key] = probe is not None and probe.failing
        if catalog_probe.due(examples.get(key, "[]"), last, now):
            queued.append((as_aware_utc(last[0]).timestamp() if last else float("-inf"), src))
    for _, src in sorted(queued, key=lambda q: q[0]):
        left = stop_at - time.monotonic()
        if left <= 0:
            tally.behind = True
            break
        cut = asyncio.timeout(left)
        try:
            async with cut:
                ran = await catalog_probe.run(src)
        except Exception as e:  # noqa: BLE001 — one card's probe must not stop the others
            if cut.expired():  # the lane's stop, not the probe's own failure
                tally.behind = True
                break
            pass_context.note_failure(e, "catalog probe")
            continue
        if ran is not None:
            tally.probed += 1
            flags[(src.org, src.namespace, src.source_id)] = ran.failing
    metrics_gauges.set_cards_probe_failing(sum(flags.values()))


async def probe_sources(reads: PassReads, refused: Collection[str] | None) -> list[KnowledgeSource]:
    """The active sources of the orgs that take work, in active namespaces."""
    srcs = list(org_registry.taken(await reads.active_sources(), refused, lambda s: s.org))
    inactive = await reads.inactive_namespaces({(s.org, s.namespace) for s in srcs})
    return [s for s in srcs if (s.org, s.namespace) not in inactive]


async def index_lane(
    reads: PassReads, refused: Collection[str] | None, *, stop_at: float, tally: Tally
) -> None:
    """The catalogue index of each namespace that holds an active source or index rows, of
    an org that takes work, refreshed CATALOG_CONCURRENCY at once, from where the last
    pass stopped (`_from_cursor`); none starts past `stop_at`, and one namespace's failure
    stops no other. The first namespace not started is left in the worker's cursor. An
    inactive namespace holds no active source here, and its index rows are refreshed as
    retired: tombstones only."""
    # The catalogue's document sets import the source sync, which imports this module.
    from server.knowledge.app import catalog_section

    try:
        srcs = await probe_sources(reads, refused)
        held = list(
            org_registry.taken(await catalog_store.indexed_namespaces(), refused, lambda p: p[0])
        )
        inactive = await reads.inactive_namespaces(held)
    except Exception as e:  # noqa: BLE001 — a failed index read must not stop the retags
        pass_context.note_failure(e, "catalog index")
        return
    places = _from_cursor(sorted({(s.org, s.namespace) for s in srcs} | set(held)))

    async def refresh(org: str, namespace: str) -> bool:
        """Whether the namespace's refresh started."""
        if time.monotonic() >= stop_at:
            tally.behind = True
            return False
        retired = (org, namespace) in inactive
        try:
            await catalog_section.refresh_index(org, namespace, stop_at=stop_at, retired=retired)
        except Exception as e:  # noqa: BLE001 — one namespace's refresh must not stop the others
            pass_context.note_failure(e, "catalog index")
        return True

    started = await bounded_gather(CATALOG_CONCURRENCY, [refresh(*p) for p in places])
    left = [p for p, ran in zip(places, started, strict=True) if not ran]
    if left:
        pass_context.set_cursor_key(INDEX_CURSOR, list(left[0]))


def _from_cursor(places: list[Place]) -> list[Place]:
    """`places`, in name order, from the first at or after the namespace the last pass's
    index lane did not reach, round to the one before it; from the first when the last
    pass left none, or a cursor this build cannot read."""
    saved = pass_context.resume_key(INDEX_CURSOR)
    if not (isinstance(saved, list) and len(saved) == 2):
        return places
    at = bisect.bisect_left(places, (str(saved[0]), str(saved[1])))
    return places[at:] + places[:at]


async def run_once(*, refresh_stop_at: float, stop_at: float, reads: PassReads) -> Tally:
    """One pass of the leg over every card owner it takes of an org that takes work: the
    due sources' catalogue rows until `refresh_stop_at` (`refresh_phase`), then the
    retags and beside them the due probes (`probe_lane`) and the index refreshes
    (`index_lane`), none started past `stop_at`.
    The states and wanted tags read at the start order the retags and pass over the owners
    with nothing to do; a visit reads its owner's again under the lease."""
    tally = Tally()
    # A suspended or deleting org's copies are not written: they wait in place.
    refused = await org_registry.work_refused()
    found = list(org_registry.taken(await owners(reads), refused, lambda o: o.org))
    await refresh_phase(found, stop_at=refresh_stop_at, tally=tally)
    budget = PassBudget(time.monotonic(), stop_at)
    states = await _states(found)
    wanted = await catalog_tags.wanted_of(found)
    now = utc_now()

    async def visit(owner: Owner, w: Wanted, state: OwnerState | None) -> None:
        if not due(w, state, now):
            return
        left = True  # a due owner stays pending unless its visit brings it
        if budget.exhausted() or waits(w, state, now):
            tally.behind = True
        else:
            try:
                left = await _visit(owner, budget, tally)
            except leases.LeaseBusy:
                pass  # a sync turn holds the source: the next pass
            except Exception as e:  # noqa: BLE001 — one owner's retag must not stop the others
                pass_context.note_failure(e, "catalog retag")
        if left:
            tally.left_pending()

    visits = sorted(
        ((o, w, states.get((o.org, *o.state_at))) for o, w in zip(found, wanted, strict=True)),
        key=lambda v: _order(v[2]),
    )
    # A retag that raises stops the lanes too: no probe or refresh outlives the pass.
    await gather_or_cancel(
        bounded_gather(CATALOG_CONCURRENCY, [visit(*v) for v in visits]),
        probe_lane(reads, refused, stop_at=stop_at, tally=tally),
        index_lane(reads, refused, stop_at=stop_at, tally=tally),
    )
    metrics_gauges.set_tags_pending(tally.pending)
    return tally


async def in_turn(src: KnowledgeSource, *, pass_end: float) -> None:
    """A mirrored source's copies brought to its wanted tags at the end of its sync turn,
    which holds its lease and its private scope: `src` carries the mirror the turn wrote
    in. Bounded from the turn's end, whatever is left of the pass's start window: no page
    or batch starts TURN_SECONDS after it, nor within TURN_SECONDS of the pass's end
    (`pass_end`, time.monotonic()), and it writes TURN_BATCHES of RETAG_BATCH copies and
    reads `turn_pages()` pages at most. Then the source's catalogue rows are refreshed
    when due (`catalog_stats.refresh`). A failure is the turn's note, as a mirror's one
    code, never its text; the next turn tries again."""
    owner = catalog_tags.source_owner(src)
    if owner is None:
        return
    now = time.monotonic()
    budget = PassBudget(now, min(now + TURN_SECONDS, pass_end - TURN_SECONDS))
    try:
        with query_tag(catalog_tags.ROUTE):
            w, state = await _fresh(owner)
            if due(w, state, utc_now()):
                await catalog_tags.retag(
                    owner, w, state, budget, batches=TURN_BATCHES, pages=turn_pages()
                )
    except Exception:  # noqa: BLE001 — the turn's record stands; the next turn retags
        # Nothing of a mirror leaves its scope: the pass notes its one code.
        pass_context.note_failure(RuntimeError("SYNC_FAILED"), "catalog retag")
    try:
        with query_tag(catalog_stats.ROUTE):
            if await catalog_stats.require_stats_fleet():
                await catalog_stats.refresh(src)
    except Exception:  # noqa: BLE001 — the turn's record stands; the next turn refreshes
        pass_context.note_failure(RuntimeError("SYNC_FAILED"), "catalog refresh")
