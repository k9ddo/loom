"""Each source's card as `knowledge.catalog` answers it (docs/features/knowledge.md,
Catalogue): its admin fields, its items, how it is read and how current it is, from the
registry, the card table and the stats rows the catalogue leg writes (`catalog_stats`).
The states of the clocks and the items are judged at read from the times and bounds those
rows keep, so none outlives the refresh that wrote it.

An item of a mirrored source shows under one rule, `catalog_card.visible_item`: in full
to a reader one of its copies' access lists admits and to a platform admin, by name alone
to a namespace admin it does not admit, and not at all to anyone else. A mirrored
source's rows live in its namespace's live mirror. They are read only when the reader is
an admin or the reader's mirror plan binds the source, after the request is marked, in
its private scope, and each access list is judged by `ReadPlan.admits`. Every other part
is computed at read from the registry: nothing read here is written but a namespace's
document sets, counted in the background when none are fresh (`catalog_sets`).

An answer is a list of entries in one fixed order (`catalog_fill`): the cards, the
channels waiting for their notice, the described items, the other items, the summary
lines and the pushed sets. A page takes them in that order under the reply budget, and a
cut page's `next` carries a cursor that reads on after its last entry. Every page of one
chain reads the stats rows its first page read (those stamped before it began, each
writer stamping a row once it has read what the row holds), so the counts an item sorts
by do not move between pages, and serves of them only the rows the newest generations
still hold, so an item removed or an access list changed since admits no reader. A page
whose entries differ from the first page's answers `set_changed` and takes the entries
after its cursor as they are placed now. Card rows keep no earlier version, so an item
whose description was added or removed since moves between the described and the
undescribed phases, and that chain may serve it twice or not at all: only a chain with
no `set_changed` serves every entry once. A cursor whose first page read more than
CHAIN_MAX_S before the newest stats row is refused.
"""

from __future__ import annotations

import asyncio
import functools
import heapq
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol, cast

from server.auth import authz, sharing
from server.auth.context import current_auth, principal_of
from server.auth.fail_closed import note_answered_unverified
from server.auth.jwt import AuthInfo
from server.code.domain import units
from server.core import request_work
from server.core.background import bounded_gather, gather_or_cancel
from server.core.ch import sequential_reads
from server.core.cursor_envelope import filters_digest
from server.core.datetimes import as_aware_utc, utc_now
from server.core.diagnostics import private_work
from server.core.errors import CursorInvalidError, ReplyBudgetTooSmallError, ValidationError
from server.core.read_envelope import (
    Cut,
    LegCoverage,
    NextCall,
    ReplyBudget,
    current_budget,
    present_coverage,
)
from server.knowledge.api.models_catalog import (
    CardLifecycle,
    CatalogCard,
    CatalogField,
    CatalogItem,
    ClocksView,
    ClockView,
    DataSetView,
    KnowledgeCatalogInput,
    KnowledgeCatalogOutput,
    ModeView,
    PendingItem,
    ProbeView,
    PushedSet,
    RungView,
    SourceCardSummary,
    WordView,
)
from server.knowledge.app import (
    catalog_admin,
    catalog_page,
    catalog_probe,
    catalog_sets,
    catalog_stats,
    conformance,
    mirrors,
    sync_health,
)
from server.knowledge.app import source_access as access
from server.knowledge.app.catalog_page import Line
from server.knowledge.app.catalog_sets import SetsRead
from server.knowledge.app.catalog_stats import GenerationOf
from server.knowledge.app.source_access import AccessSet
from server.knowledge.domain import card_tags, catalog_fill, kinds, modes
from server.knowledge.domain.catalog_card import (
    CHANNEL_ITEM,
    PENDING_NOTICE,
    IndexCardType,
    ShownVisibility,
    Viewer,
    counted_per_item,
    index_item_line,
    index_key,
    index_line,
    missing,
    named_fields,
    rung_text,
    visible_item,
)
from server.knowledge.domain.catalog_fill import CatalogPosition, Entry, PageTooSmall
from server.knowledge.domain.coverage_state import source_state
from server.knowledge.domain.fetch_page import PAGE_MARGIN_CHARS
from server.knowledge.domain.source_contract import DataSet, Terms
from server.knowledge.domain.source_worker_schedule import parsed_time
from server.knowledge.domain.sources import (
    NAMESPACE_ACCESS,
    KnowledgeSource,
    channel_items,
    follow_item,
    is_worker_source,
    item_key,
    json_object,
    private_slack,
    sync_of_state,
)
from server.knowledge.store import catalog as catalog_store
from server.knowledge.store import sources as source_store
from server.knowledge.store.catalog import Clocked, ShownStat, StatKind
from server.observability import degradations
from server.observability.metrics import record_catalog_request
from server.operations.base import Role
from server.operations.reply_shape import REPLY_CHARS_WIRE_MAX
from server.settings import settings

OP = "knowledge.catalog"
CATALOG_ENTRIES_MAX = 5_000  # not a setting: the entries one page carries
# not a setting: how long before the newest stats row a later page reads its chain's first
# page may have read; an older cursor is refused, so no chain serves old counts for long.
CHAIN_MAX_S = 3_600
NAMESPACES_AT_ONCE = 4  # not a setting: namespaces one answer reads at once
DOCUMENTS_SET = "documents"  # a document source's one data set
REPOSITORY_KIND = "repository"  # a repository document set's kind
# The input fields a refusal of a budget too small offers to narrow the answer by.
NARROW = ("sources", "kinds", "fields", "include_items")
INDEX_ITEMS_PER_SOURCE = 200  # not a setting: item lines one source gives the catalogue index


@dataclass(frozen=True, slots=True)
class IndexLine:
    """One card's line for the catalogue index (`catalog_section`), with no visibility
    applied: the section serves a matched line only through the card a reader is shown.
    `card_key` is `index_key(<card>, item_key)`, `<card>` the card a hit fetches."""

    card_type: IndexCardType
    card_key: str
    name: str  # what a query names to match the line exactly
    line: str
    source_id: str = ""
    item_key: str = ""


class CardProvider(Protocol):
    """Cards of another type (a repository set, a registration) for every answer, read for
    the request's principal (`current_auth`), and their index lines, read for no one."""

    async def cards(self, org: str, namespaces: Sequence[str]) -> list[CatalogCard]: ...

    async def index_lines(self, org: str, namespace: str) -> list[IndexLine]: ...


_providers: list[CardProvider] = []


def register_provider(provider: CardProvider) -> None:
    _providers.append(provider)


@dataclass(frozen=True, slots=True)
class _Want:
    """The parts a request fills: every part with no `fields`, else the listed ones, of
    the `sources` it names (every source with none)."""

    parts: frozenset[CatalogField] | None
    include_items: bool
    sources: tuple[str, ...] = ()

    def has(self, part: CatalogField) -> bool:
        return self.parts is None or part in self.parts

    @property
    def one_source(self) -> bool:
        """The request names one source and lists its items, so a follow-mode source's
        followed channels are items, not one summary line."""
        return len(self.sources) == 1 and self.include_items

    @property
    def items(self) -> bool:
        return self.include_items and self.has("items")

    @property
    def counts(self) -> bool:
        """The copies are counted with the items: `fields` without `items` reads none."""
        return self.has("items")

    @property
    def sets(self) -> bool:
        """The document sets are document counts, read with the items' counts: listed when
        no source is named, and none when `fields` leaves `items` out."""
        return self.counts and not self.sources

    @property
    def item_rows(self) -> bool:
        """Whether the item rows are read: for the items, listed or summed in a line, and
        for the channels waiting for their notice."""
        return self.has("items") or self.has("pending_notice")

    @property
    def stats(self) -> bool:
        """Whether a part reads the stats: the clocks row, which holds the clocks and names
        the item and count generations that stand."""
        return self.item_rows or self.has("clocks")

    @property
    def kinds(self) -> tuple[StatKind, ...]:
        """The generations the parts read beside the clocks row."""
        wanted: list[StatKind] = ["item"] if self.item_rows else []
        if self.counts:
            wanted.append("count")
        return tuple(wanted)


@dataclass(slots=True)
class _Stats:
    """One source's newest clocks row and the rows of the item and count generations it
    names (`catalog_stats.Standing`)."""

    body: str = "{}"
    items: list[ShownStat] = field(default_factory=list)
    counts: list[ShownStat] = field(default_factory=list)
    counted: bool = False  # a count generation stands and its rows were read whole


@dataclass(frozen=True, slots=True)
class _StatsRead:
    """A namespace's sources' stats: {source id: its stats}, whether STATS_READ_MAX cut
    the read, and the newest clocks row's time now."""

    stats: dict[str, _Stats] = field(default_factory=dict)
    cut: bool = False
    newest: datetime | None = None


def _generations(
    namespace: str,
    clocked: Mapping[tuple[str, str], Clocked],
    kinds: Sequence[StatKind],
    now: datetime,
) -> dict[GenerationOf, datetime]:
    """The generations of `kinds` the clocks rows name: none that no longer stands at
    `now`, whose rows the TTL may have taken in part."""
    out: dict[GenerationOf, datetime] = {}
    for (_, sid), (_, body) in clocked.items():
        st = catalog_stats.standing(body)
        named = {"item": st.items, "count": st.count_generation}
        for kind in kinds:
            if (held := catalog_stats.stands(named[kind], now)) is not None:
                out[(namespace, sid, kind)] = held.at
    return out


async def _read_stats(
    org: str,
    namespace: str,
    source_ids: Sequence[str],
    kinds: Sequence[StatKind],
    pin: datetime | None,
) -> _StatsRead:
    """The stats of `source_ids` in `namespace`: the newest clocks rows, then the rows of
    the generations of `kinds` they name, by key. A later page reads the generations the
    newest clocks rows written at or before `pin` name, so its entries sort by the counts
    its first page read, and serves of their rows only those the generations standing now
    hold too (`catalog_stats.read_held`), so no page admits a reader through an item or
    an access list gone since. The sources a cut at STATS_READ_MAX reaches answer their
    clocks alone, with no item and no count, never a partial figure."""

    async def clocks(at: datetime | None) -> dict[tuple[str, str], Clocked]:
        return await catalog_store.newest_clocks_of(org, [namespace], source_ids, at_or_before=at)

    latest, clocked = await catalog_stats.latest_and_pinned(clocks, pin)
    now = utc_now()
    read = _generations(namespace, clocked, kinds, now)
    held = await catalog_stats.read_held(
        org, read, read if pin is None else _generations(namespace, latest, kinds, now)
    )
    out = {
        sid: _Stats(body, counted=(namespace, sid, "count") in held.whole)
        for (_, sid), (_, body) in clocked.items()
    }
    for r in held.rows:
        stats = out[r["source_id"]]
        (stats.items if r["kind"] == "item" else stats.counts).append(r)
    # The newest row now, which a later page's cursor time is checked against.
    newest = max((at for at, _ in latest.values()), default=None)
    return _StatsRead(out, held.cut, as_aware_utc(newest) if newest is not None else None)


@dataclass(frozen=True, slots=True)
class _Mirrored:
    """A namespace's mirrored sources as the reader may see them: their rows by source
    id, and the access sets that admit the reader."""

    stats: Mapping[str, _Stats] = field(default_factory=dict)
    admitted: frozenset[AccessSet] = frozenset()
    unread: bool = False
    cut: bool = False  # STATS_READ_MAX cut the mirror's rows
    newest: datetime | None = None


def _admin(viewer: Viewer) -> bool:
    return viewer.namespace_admin or viewer.platform_admin


async def _viewer(auth: AuthInfo | None, org: str, namespace: str) -> Viewer:
    """The caller's admin roles on `namespace`: an unverifiable grant is no grant."""
    return Viewer(
        namespace_admin=await authz.row_reach(org, namespace, Role.ADMIN) is True,
        platform_admin=authz.is_platform_admin(auth),
    )


async def _details(
    org: str, namespace: str, srcs: Sequence[KnowledgeSource]
) -> dict[str, Any] | None:
    """{name: sync detail} of the namespace's sources; None when they could not be read."""
    try:
        found = await source_store.read_states_of(
            org, {(namespace, s.name): s.source_id for s in srcs}
        )
    except Exception as e:  # noqa: BLE001 — the states must not fail the cards
        degradations.partial(OP, "sources_unread", e)
        return None
    return {name: json_object(row.get("detail", "")) for (_, name), row in found.items()}


async def _stats(
    org: str,
    namespace: str,
    srcs: Sequence[KnowledgeSource],
    want: _Want,
    pin: datetime | None,
) -> _StatsRead | None:
    """The namespace-wide sources' stats; None when they could not be read."""
    if not srcs or not want.stats:
        return _StatsRead()
    try:
        return await _read_stats(org, namespace, [s.source_id for s in srcs], want.kinds, pin)
    except Exception as e:  # noqa: BLE001 — the stats must not fail the cards
        degradations.partial(OP, "stats_unread", e)
        return None


# {(source id, kind): newest row} of the `probe` and `fields` kinds.
_Probes = Mapping[tuple[str, StatKind], Clocked]


async def _probes(
    org: str, namespace: str, srcs: Sequence[KnowledgeSource], want: _Want
) -> _Probes | None:
    """The newest probe and fields rows of the namespace's sources, kept in the namespace
    for a mirrored one too; None when they could not be read."""
    if not srcs or not want.has("probe"):
        return {}
    try:
        return await catalog_store.newest_of(
            org, namespace, [s.source_id for s in srcs], ("probe", "fields")
        )
    except Exception as e:  # noqa: BLE001 — the probe rows must not fail the cards
        degradations.partial(OP, "stats_unread", e)
        return None


def _probe(
    src: KnowledgeSource, summary: SourceCardSummary, rows: _Probes, card: CatalogCard
) -> None:
    """The card's examples, their last probe and the fields its source's last complete
    listing did not provide, which a mirrored source's card never names. A probe made for
    other examples is not shown, as before the first: its results index another list."""
    card.examples = list(summary.examples)
    ran = rows.get((src.source_id, "probe"))
    probe = catalog_probe.parse_probe(ran[1]) if ran else None
    if ran and probe and probe.examples_sha256 == catalog_probe.examples_sha256(summary.examples):
        card.probe = ProbeView(
            ran_at=as_aware_utc(ran[0]), failing=probe.failing, examples=list(probe.results)
        )
    if src.access == NAMESPACE_ACCESS and (listed := rows.get((src.source_id, "fields"))):
        seen = catalog_probe.parse_seen(listed[1])
        card.missing_fields = missing(named_fields(summary.examples), seen)


async def _mirrored(
    auth: AuthInfo | None,
    org: str,
    namespace: str,
    srcs: Sequence[KnowledgeSource],
    viewer: Viewer,
    want: _Want,
    pin: datetime | None,
) -> _Mirrored:
    """The rows, in the namespace's live mirror, of the mirrored sources the reader may
    see some of: every one to an admin of its items (`_item_viewer`), else those its plan
    binds. The request is marked before the mirror is read, and nothing read leaves the
    private scope but the admitted sets. A failed read leaves the mirror's items out."""
    if not srcs or not want.stats:
        return _Mirrored()
    try:
        mirror = await mirrors.live_mirror(org, namespace)
    except Exception:  # noqa: BLE001 — one namespace's mirror lookup must not fail the answer
        degradations.partial("knowledge", "mirror_unread")
        return _Mirrored(unread=True)
    if not mirror:
        return _Mirrored()  # no mirror holds a copy of them
    plan = await access.prepare(org, [namespace])
    bound = {s.source_id for s in srcs if (mirror, s.source_id) in plan.sources}
    shown = sorted(
        s.source_id for s in srcs if _admin(_item_viewer(auth, s, viewer)) or s.source_id in bound
    )
    if not shown:
        return _Mirrored(unread=plan.unread or plan.failed)
    if not (plan.marked or request_work.mark_mirrored()):
        return _Mirrored(unread=True)  # an unbound direct call reads no mirror
    try:
        with sequential_reads(), private_work():
            read = await _read_stats(org, mirror, shown, want.kinds, pin)
    except Exception:  # noqa: BLE001 — a failed mirror read leaves the mirror's items out
        degradations.partial("knowledge", "mirror_unread")
        return _Mirrored(unread=True)
    stats = read.stats
    sets = [
        (r["namespace"], r["source_id"], r["access_json"])
        for sid in sorted(bound)
        for r in (stats[sid].counts if sid in stats else ())
    ]
    admitted = await plan.admits(sets) if sets and not viewer.platform_admin else frozenset()
    if plan.failed:
        degradations.partial("knowledge", "mirror_unread")
    unread = plan.failed or plan.unread
    return _Mirrored(stats, admitted, unread=unread, cut=read.cut, newest=read.newest)


def _rung(rung: modes.Rung) -> RungView:
    return RungView(name=rung.name, days=rung.days, ttl_s=rung.ttl_s)


def _mode(
    src: KnowledgeSource, detail: Mapping[str, Any], *, admin: bool
) -> tuple[modes.Mode, dict[str, WordView]]:
    """The source's mode over the words it is proven to keep (`conformance`): a native
    kind's by its release, a worker source's by the qualification report its sync state
    holds. The terms are its kind's ceiling; no admin choice. Only an admin reads why a
    word is unproven."""
    caps = conformance.capabilities_for(src, detail, admin=admin)
    declared = frozenset(word for word, state in caps.words.items() if state.declared)
    spec = kinds.spec(src.kind)
    found = modes.mode(
        caps,
        DataSet(DOCUMENTS_SET, declared),
        spec.ceiling if spec is not None else Terms("allowed"),
        None,
        team_namespace=src.credential_mode != "connected"
        and not sharing.is_personal(src.namespace),
        permissioned=src.access != NAMESPACE_ACCESS,
    )
    words: dict[str, WordView] = {
        word: WordView(
            declared=state.declared,
            proven=state.proven,
            proven_at=state.proven_at,
            reason=state.reason,
        )
        for word, state in caps.words.items()
    }
    return found, words


def _tier(src: KnowledgeSource, found: modes.Mode) -> modes.QualityTier | None:
    """The quality tier of the source's card at its mode `found`, on the card and on its
    index line alike; a source's documents can always be fetched by address."""
    return modes.quality_tier(
        found.computed, mirrored=src.access != NAMESPACE_ACCESS, fetchable=True
    )


def _mode_view(found: modes.Mode) -> ModeView:
    return ModeView(
        computed=_rung(found.computed),
        capability_ceiling=_rung(found.capability_ceiling),
        terms_ceiling=_rung(found.terms_ceiling),
        admin_choice=_rung(found.admin_choice) if found.admin_choice else None,
        missing=list(found.missing),
    )


def _clock(clock: modes.Clock) -> ClockView:
    return ClockView(at=clock.at, bound_s=clock.bound_s, state=clock.state)


def _judged_clocks(
    src: KnowledgeSource, stats: _Stats | None, now: datetime
) -> modes.Clocks | None:
    """The clocks of the source's newest clocks row, each state judged at `now`
    (`catalog_stats.judged`); None without a row this build reads."""
    found = catalog_stats.clocks_from_body(stats.body) if stats else None
    return catalog_stats.judged(src, found, now) if found else None


def _clocks(
    src: KnowledgeSource,
    found: modes.Clocks | None,
    detail: Mapping[str, Any],
    viewer: Viewer,
    now: datetime,
) -> ClocksView | None:
    """All four clocks of the newest clocks row (`found`, judged at read): a
    namespace-wide source's to every reader, a mirrored source's (its row in the mirror) to
    a platform admin. Of a mirrored source, a namespace admin (`_item_viewer`) sees the
    state and bound of the clocks a listing sets, as codes, with no time; and everyone but
    a platform admin sees its content clock computed from the last sync its namespace row
    holds, which the source's entry shows them already."""
    if src.access == NAMESPACE_ACCESS or viewer.platform_admin:
        if found is None:
            return None
        return ClocksView(
            content=_clock(found.content),
            permissions=_clock(found.permissions),
            discoverability=_clock(found.discoverability),
            deletion=_clock(found.deletion),
        )
    at = parsed_time(sync_of_state(dict(detail)).get("last_synced_at"))
    content = catalog_stats.content_clock(at, catalog_stats.bounds_for(src).content_s, now)
    shown = ClocksView(content=_clock(content))
    if viewer.namespace_admin and found is not None:
        shown.permissions, shown.discoverability, shown.deletion = (
            ClockView(bound_s=c.bound_s, state=c.state)
            for c in (found.permissions, found.discoverability, found.deletion)
        )
    return shown


def _item_viewer(auth: AuthInfo | None, src: KnowledgeSource, viewer: Viewer) -> Viewer:
    """The viewer of a source's mirrored items and clocks. A namespace admin's view of a
    mirrored item it is not admitted to holds codes of the source's listing, which go to
    the admins of a source no person owns, where an admin may read a listing at all
    (`access.admin_reads_listing`: sign-in required, a principal, no worker source); a
    connected source's are its owner's. Anywhere else a namespace admin sees what any
    reader sees."""
    if viewer.namespace_admin and (
        src.credential_mode == "connected" or not access.admin_reads_listing(auth, src)
    ):
        return Viewer(namespace_admin=False, platform_admin=viewer.platform_admin)
    return viewer


def _owner(src: KnowledgeSource) -> Literal["namespace", "person", "worker"]:
    """What kind of owner the copies have: never who."""
    if is_worker_source(src):
        return "worker"
    if src.credential_mode == "connected" or sharing.is_personal(src.namespace):
        return "person"
    return "namespace"


def _facet_prefixes(src: KnowledgeSource) -> list[str]:
    """The managed facets of the source's copies, then its kind's own tag prefixes; none
    for a worker's source, whose tags are its own."""
    spec = kinds.spec(src.kind)
    if is_worker_source(src) or spec is None:
        return []
    return list(dict.fromkeys((*card_tags.managed_prefixes(src), *spec.kind_tag_prefixes)))


def _item_states(
    row: ShownStat, clocks: modes.Clocks | None, mirrored: bool, now: datetime
) -> tuple[str, str]:
    """An item's listing and content states judged at `now` from its source's clocks
    (`_judged_clocks`), so neither outlives the refresh that wrote the row; the row's own
    without clocks this build reads."""
    if clocks is None:
        return row["listing_state"], row["content_state"]
    return (
        catalog_stats.listing_state(clocks, mirrored),
        catalog_stats.content_state(row["content_at"], clocks.content, now),
    )


def _description(summary: SourceCardSummary, key: str) -> str | None:
    return (summary.item_descriptions or {}).get(key)


def _item_name(row: ShownStat) -> str:
    return row["item_name"] or row["item_key"]


def _item(
    row: ShownStat,
    shown: Sequence[ShownStat],
    visibility: ShownVisibility,
    summary: SourceCardSummary,
    counted: bool,
    states: tuple[str, str],
    channel_facet: bool,
) -> CatalogItem:
    """One item: name, states and listing alone when `name_only`; else also its text, its
    tags with the `channel:` facet its copies carry when the source's copies are tagged
    with it (`channel_facet`), and the copies of `shown`, the count rows the reader may
    see, when the source's copies were `counted` under their items (`counted_per_item`):
    another item's count and dates stay None, never a 0 for copies its key cannot place.
    `states` are its listing and content states (`_item_states`)."""
    listing, content = states
    item = CatalogItem(
        key=row["item_key"],
        name=_item_name(row),
        visibility=visibility,
        follow_state=row["follow_state"],
        confirmation=row["confirmation"],
        listing_state=listing,
    )
    if item.visibility == "name_only":
        return item
    key = row["item_key"]
    item.description = _description(summary, key)
    tags = list((summary.item_tags or {}).get(key, ()))
    if channel_facet and key.startswith(CHANNEL_ITEM):
        # The tag a write gives the item's copies (`card_tags.managed`), from the name the
        # item row holds: the channel's, as its sync state names it, else its id.
        facet = card_tags.channel_tag(key.removeprefix(CHANNEL_ITEM), row["item_name"])
        if facet and facet not in tags:
            tags.append(facet)
    item.tags = tags
    item.content_state = content or None
    if counted and counted_per_item(key):
        item.documents = sum(int(r["documents"]) for r in shown)
        # The table's times come back naive; the wire's are UTC.
        oldest = [as_aware_utc(r["oldest_at"]) for r in shown if r["oldest_at"] is not None]
        newest = [as_aware_utc(r["newest_at"]) for r in shown if r["newest_at"] is not None]
        item.oldest_at = min(oldest, default=None)
        item.newest_at = max(newest, default=None)
    return item


def _item_order(item: CatalogItem) -> tuple[bool, int, str]:
    """Described items first, each part by documents descending, then by key: the order
    an answer's entries put them in (`catalog_fill.item_sort_key`)."""
    return (not item.description, -(item.documents or 0), item.key)


def _pending(
    src: KnowledgeSource, row: ShownStat, viewer: Viewer, now: datetime
) -> PendingItem | None:
    """A channel waiting for its notice as `viewer` sees it (`visible_item`); None when
    it is hidden. Its age is judged at `now`."""
    mirrored = src.access != NAMESPACE_ACCESS
    if visible_item(row["item_private"], mirrored, False, viewer, pending=True) == "hidden":
        return None
    since = as_aware_utc(row["pending_since"]) if row["pending_since"] is not None else None
    return PendingItem(
        namespace=src.namespace,
        source=src.name,
        item_key=row["item_key"],
        name=row["item_name"] or row["item_key"],
        private=row["item_private"],
        pending_since=since,
        age_s=None if since is None else max(0, int((now - since).total_seconds())),
    )


def _pending_order(waiting: PendingItem) -> tuple[bool, datetime | None, str]:
    """The longest waiting first, one whose start was not recorded last."""
    return (waiting.pending_since is None, waiting.pending_since, waiting.item_key)


def _followed(src: KnowledgeSource) -> Callable[[str], bool] | None:
    """Whether an item key is a channel the source's follow item follows, rather than one
    of its own channel items; None for a source with no follow item."""
    if follow_item(src.items) is None:
        return None
    own = frozenset(item_key(i) for i in channel_items(src.items))
    return lambda key: key.startswith(CHANNEL_ITEM) and key not in own


def _counted(n: int, word: str) -> str:
    return f"{n} {word}" if n == 1 else f"{n} {word}s"


@dataclass(frozen=True, slots=True)
class _Seen:
    """What one card's reader may see of its source's rows; `admin`: whether the reader
    administers the namespace, which shows why a capability word is unproven."""

    stats: _Stats | None
    admitted: frozenset[AccessSet]
    viewer: Viewer
    admin: bool

    def count(self, row: ShownStat, mirrored: bool) -> bool:
        """Whether the reader may see a count row: every row of a namespace-wide source,
        a mirrored one when its access list admits the reader or to a platform admin."""
        if not mirrored or self.viewer.platform_admin:
            return True
        return (row["namespace"], row["source_id"], row["access_json"]) in self.admitted


@dataclass(frozen=True, slots=True)
class _Built:
    card: CatalogCard
    # The summary line of the items the card does not list one by one; None for none.
    line: str | None = None


@dataclass(slots=True)
class _Items:
    """A card's item rows as its reader sees them."""

    items: list[CatalogItem] = field(default_factory=list)
    pending: list[PendingItem] = field(default_factory=list)
    # The items the reader sees, listed or not, and of those the followed channels.
    seen: int = 0
    follows: int = 0


def _items(
    src: KnowledgeSource,
    summary: SourceCardSummary,
    seen: _Seen,
    visible: Sequence[ShownStat],
    clocks: modes.Clocks | None,
    *,
    want: _Want,
    now: datetime,
) -> _Items:
    """The source's item rows as `seen`'s reader sees them, counted by `visible`, the
    count rows it may see. A channel waiting for its notice is in `pending` alone, never
    an item; a followed channel is counted, and listed only when a description names it,
    unless the request names that source alone (`_Want.one_source`)."""
    mirrored = src.access != NAMESPACE_ACCESS
    stats, viewer = seen.stats, seen.viewer
    counted = stats is not None and stats.counted
    by_item: dict[str, list[ShownStat]] = {}
    for r in visible:
        by_item.setdefault(r["item_key"], []).append(r)
    channel_facet = card_tags.CHANNEL_PREFIX in card_tags.managed_prefixes(src)
    followed = _followed(src) if want.items and not want.one_source else None
    out = _Items()
    for row in stats.items if stats else ():
        if row["confirmation"] == PENDING_NOTICE:
            if want.has("pending_notice") and (waiting := _pending(src, row, viewer, now)):
                out.pending.append(waiting)
            continue
        if not want.has("items"):
            continue
        # A mirrored item admits a reader through a count row of its own: one whose copies
        # no address names (a folder) has none, so it shows to admins alone.
        shown = by_item.get(row["item_key"], [])
        visibility = visible_item(row["item_private"], mirrored, bool(shown), viewer)
        if visibility == "hidden":
            continue
        out.seen += 1
        if not want.items:
            continue
        if followed is not None and followed(row["item_key"]):
            out.follows += 1
            # Listed only when a description names it, which a reader of its name alone
            # is not shown: checked before the item is built.
            if visibility == "name_only" or not _description(summary, row["item_key"]):
                continue
        states = _item_states(row, clocks, mirrored, now)
        out.items.append(_item(row, shown, visibility, summary, counted, states, channel_facet))
    return out


def _card(
    src: KnowledgeSource,
    summary: SourceCardSummary,
    detail: Mapping[str, Any] | None,
    seen: _Seen,
    probes: _Probes,
    *,
    want: _Want,
    lint: bool,
    now: datetime,
) -> _Built:
    """The source's card as `seen`'s reader sees it (`_items`). With `include_items`
    false the items the reader sees are counted in the summary line; a follow-mode
    source's followed channels are counted there too."""
    mirrored = src.access != NAMESPACE_ACCESS
    stats, viewer = seen.stats, seen.viewer
    clocks = _judged_clocks(src, stats, now)
    counted = stats is not None and stats.counted
    visible = [r for r in stats.counts if seen.count(r, mirrored)] if counted and stats else []
    rows = _items(src, summary, seen, visible, clocks, want=want, now=now)
    state = source_state(
        src,
        dict(detail) if detail else None,
        now=now,
        sync_interval_s=int(settings.knowledge_source_sync_interval_seconds),
        age_factor=settings.knowledge_source_age_objective_factor,
    ).state
    card = CatalogCard(
        name=src.name,
        namespace=src.namespace,
        kind=src.kind,
        engine="worker" if is_worker_source(src) else "native",
        authority=summary.authority,
        owner=_owner(src),
        state=state,
        description=summary.description,
        tags=list(summary.tags),
        documents=sum(int(r["documents"]) for r in visible) if counted else None,
        facet_prefixes=_facet_prefixes(src),
        items=sorted(rows.items, key=_item_order),
        pending_notice=sorted(rows.pending, key=_pending_order),
        tags_pending=summary.tags_pending,
    )
    if want.has("mode") or want.has("capabilities") or want.has("data_sets"):
        found, words = _mode(src, detail or {}, admin=seen.admin)
        shown_mode = _mode_view(found)
        if want.has("mode"):
            card.mode = shown_mode
            card.quality_tier = _tier(src, found)
        if want.has("capabilities"):
            card.capabilities = words
        if want.has("data_sets"):
            card.data_sets = [DataSetView(name=DOCUMENTS_SET, mode=shown_mode)]
    if want.has("clocks"):
        card.clocks = _clocks(src, clocks, detail or {}, viewer, now)
    if want.has("lifecycle"):
        card.lifecycle = summary.lifecycle or CardLifecycle()
    if lint and want.has("card_lint"):
        card.card_lint = summary.card_lint
    if want.has("probe"):
        _probe(src, summary, probes, card)
    head = f"{src.namespace}/{src.name}:"
    if want.has("items") and not want.include_items and rows.seen:
        docs = "" if card.documents is None else f", {_counted(card.documents, 'document')}"
        return _Built(card, f"{head} {_counted(rows.seen, 'item')}{docs}")
    if rows.follows:
        return _Built(card, f"{head} follows {_counted(rows.follows, 'channel')}")
    return _Built(card)


# The coverage reasons a read leaves a part of a namespace unread, the most telling first:
# items left out for unverified access, then states or stats unread, cards unread, a stats
# read cut at its bound, and document sets unread or not counted yet.
_UNREAD_REASONS = (
    "reach_unverified",
    "sources_unread",
    "cards_unread",
    "hits",
    "sets_unread",
    "sets_pending",
)


def _newer(a: datetime | None, b: datetime | None) -> datetime | None:
    return b if a is None else a if b is None else max(a, b)


@dataclass(slots=True)
class _Read:
    cards: list[CatalogCard] = field(default_factory=list)
    lines: list[Line] = field(default_factory=list)
    pushed: list[PushedSet] = field(default_factory=list)
    # The namespaces each coverage reason concerns, of the parts left unread.
    unread: dict[str, set[str]] = field(default_factory=dict)
    lint_ignored: bool = False
    # The newest stats row now, which a later page checks its cursor's time against
    # (`_check_chain`).
    newest: datetime | None = None

    def left(self, reason: str, namespace: str) -> None:
        self.unread.setdefault(reason, set()).add(namespace)

    def add(self, part: _Read) -> None:
        self.cards += part.cards
        self.lines += part.lines
        self.pushed += part.pushed
        for reason, namespaces in part.unread.items():
            self.unread.setdefault(reason, set()).update(namespaces)
        self.lint_ignored |= part.lint_ignored
        self.newest = _newer(self.newest, part.newest)


async def _namespace_cards(
    auth: AuthInfo | None,
    org: str,
    namespace: str,
    *,
    source_kinds: Sequence[str],
    want: _Want,
    lint: bool,
    pin: datetime | None,
) -> _Read:
    listed, viewer = await asyncio.gather(
        source_store.list_sources(org, namespace), _viewer(auth, org, namespace)
    )
    out = _Read(lint_ignored=lint and not _admin(viewer))
    srcs = [
        s
        for s in listed
        if (not want.sources or s.name in want.sources)
        and (not source_kinds or s.kind in source_kinds)
    ]
    if not srcs:
        return out
    shared = [s for s in srcs if s.access == NAMESPACE_ACCESS]

    async def admin() -> bool:  # the grants `_viewer` read
        return _admin(viewer)

    summaries, details, stats, probes, rates = await asyncio.gather(
        catalog_admin.cards_of(srcs, op=OP, admin=admin, items=want.items, item_maps_for_all=True),
        _details(org, namespace, srcs),
        _stats(org, namespace, shared, want, pin),
        _probes(org, namespace, srcs, want),
        # The budgets, to an admin who asked for them: one read for the namespace. None of
        # a connected source, whose budget is its owner's account connection's.
        sync_health.rate_views(
            org,
            [s for s in srcs if s.credential_mode != "connected"],
            admin=want.has("rate") and _admin(viewer),
            op=OP,
        ),
    )
    if not summaries:  # `cards_of` answers {} for sources it could not read
        out.left("cards_unread", namespace)
    if details is None or stats is None or probes is None:
        out.left("sources_unread", namespace)
    held, rows = details or {}, stats or _StatsRead()
    mirrored = await _mirrored(
        auth, org, namespace, [s for s in srcs if s.access != NAMESPACE_ACCESS], viewer, want, pin
    )
    if mirrored.unread:
        out.left("reach_unverified", namespace)
    if rows.cut or mirrored.cut:
        out.left("hits", namespace)
    out.newest = _newer(rows.newest, mirrored.newest)
    now = utc_now()
    for src in srcs:
        own = mirrored.stats if src.access != NAMESPACE_ACCESS else rows.stats
        item_viewer = _item_viewer(auth, src, viewer)
        seen = _Seen(own.get(src.source_id), mirrored.admitted, item_viewer, _admin(viewer))
        summary = summaries.get(src.name) or SourceCardSummary()
        built = _card(
            src, summary, held.get(src.name), seen, probes or {}, want=want, lint=lint, now=now
        )
        built.card.rate = (rates or {}).get(src.source_id)
        out.cards.append(built.card)
        if built.line is not None:
            out.lines.append(Line(namespace, src.name, built.line))
    return out


async def _read(
    auth: AuthInfo | None,
    org: str,
    namespaces: Sequence[str],
    *,
    source_kinds: Sequence[str],
    want: _Want,
    lint: bool,
    pin: datetime | None,
) -> _Read:
    """Each namespace's cards, NAMESPACES_AT_ONCE namespaces read at once, joined in
    namespace order, for `auth`, the request's principal: the grant reads and the mirror
    plan read it too, so every check judges one caller. `pin` reads the stats rows
    written at or before it, the generations a chain's first page read."""
    parts_read = await bounded_gather(
        NAMESPACES_AT_ONCE,
        [
            _namespace_cards(
                auth,
                org,
                namespace,
                source_kinds=source_kinds,
                want=want,
                lint=lint,
                pin=pin,
            )
            for namespace in namespaces
        ],
    )
    out = _Read()
    for part in parts_read:
        out.add(part)
    return out


async def cards_for(
    org: str,
    namespaces: Sequence[str],
    *,
    sources: Sequence[str] = (),
    source_kinds: Sequence[str] = (),
    include_items: bool = True,
    lint: bool = False,
    parts: frozenset[CatalogField] | None = None,
) -> list[CatalogCard]:
    """The cards of the active sources of `namespaces` as the request's principal reads
    them, per namespace in name order, narrowed to `sources` and `source_kinds` when given,
    filling only `parts` (every part with None), each with its items and waiting channels.
    The caller checks it may read each namespace."""
    read = await _read(
        current_auth(),
        org,
        namespaces,
        source_kinds=source_kinds,
        want=_Want(parts, include_items, tuple(sources)),
        lint=lint,
        pin=None,
    )
    return read.cards


async def provided_cards(org: str, namespaces: Sequence[str]) -> list[CatalogCard]:
    """Every registered provider's cards of `namespaces` as the request's principal reads
    them."""
    cards: list[CatalogCard] = []
    for provider in _providers:
        cards += await provider.cards(org, namespaces)
    return cards


async def full_card(org: str, namespace: str, card: str) -> CatalogCard | None:
    """The one card named `card` as the request's principal reads it, every part filled
    and every item listed: a source's, else a provider's card of that name; None when it
    is absent."""
    found = await cards_for(org, [namespace], sources=[card])
    if found:
        return found[0]
    return next((c for c in await provided_cards(org, [namespace]) if c.name == card), None)


async def index_lines(org: str, namespace: str) -> list[IndexLine]:
    """The namespace's index lines, with no visibility applied, every card's own line
    before any item's: a line of each active source's card, of at most
    INDEX_ITEMS_PER_SOURCE listed items of each source shown to every reader of the
    namespace, and each provider's lines. A mirrored source's items get none: their names
    come from its mirror and stay there (docs/architecture/document-sources.md), and its
    card's line holds the configured name and description alone. Nor do the channels of
    a Slack source that reads private channels, which list and inspect show to the
    namespace's admins alone. A read that fails raises, so the caller keeps the lines it
    has."""
    srcs = await source_store.list_sources(org, namespace)
    lines = await _source_lines(org, namespace, srcs) if srcs else []
    for provider in _providers:
        lines += await provider.index_lines(org, namespace)
    # Stable: a bound on the namespace's lines cuts items, never a card's own line.
    return sorted(lines, key=lambda line: line.card_type == "item")


async def _source_lines(
    org: str, namespace: str, srcs: Sequence[KnowledgeSource]
) -> list[IndexLine]:
    # Whose items get lines: a private channel's name is not a reader's to learn here.
    shared = [s.source_id for s in srcs if s.access == NAMESPACE_ACCESS and not private_slack(s)]

    async def items() -> dict[str, _Stats]:
        return (await _read_stats(org, namespace, shared, ("item",), None)).stats if shared else {}

    rows, states, stats = await asyncio.gather(
        catalog_store.read_shown_cards(
            org, namespace, [(s.name, s.source_id) for s in srcs], maps=catalog_store.ITEM_MAPS
        ),
        source_store.read_states_of(org, {(namespace, s.name): s.source_id for s in srcs}),
        items(),
    )
    lines: list[IndexLine] = []
    for src in srcs:
        card = catalog_admin.shown_card(rows.get((src.name, src.source_id)))
        state = states.get((namespace, src.name))
        found, _ = _mode(src, json_object(state.get("detail", "")) if state else {}, admin=False)
        mode, tier = rung_text(found.computed), _tier(src, found)
        line = index_line(src.name, src.kind, mode, tier, card.description)
        lines.append(IndexLine("source", src.name, src.name, line, src.source_id))
        held = stats.get(src.source_id)
        said = card.item_descriptions or {}
        for row in _indexed_items(held.items if held is not None else [], said):
            key, name = row["item_key"], _item_name(row)
            item = index_item_line(src.name, name, src.kind, said.get(key))
            lines.append(
                IndexLine("item", index_key(src.name, key), name, item, src.source_id, key)
            )
    return lines


def _indexed_items(rows: Sequence[ShownStat], described: Mapping[str, str]) -> list[ShownStat]:
    """The items of one source that get an index line, at most INDEX_ITEMS_PER_SOURCE:
    the described ones first, then by name, so the same listing keeps the same lines."""
    return heapq.nsmallest(
        INDEX_ITEMS_PER_SOURCE,
        rows,
        key=lambda r: (r["item_key"] not in described, _item_name(r), r["item_key"]),
    )


async def _namespaces(input: KnowledgeCatalogInput) -> list[str]:
    """`namespace`, which the gate checked, then each extra one the caller reads, its grant
    checked NAMESPACES_AT_ONCE at once: one it cannot read is left out unnamed, as one that
    does not exist; one whose grant could not be read is left out too, and marks the
    answer unverified."""
    extra = [ns for ns in dict.fromkeys(input.namespaces) if ns != input.namespace]
    reach = await bounded_gather(
        NAMESPACES_AT_ONCE, [authz.row_reach(input.org, ns, Role.VIEWER) for ns in extra]
    )
    if None in reach:
        note_answered_unverified()
    return [input.namespace, *(ns for ns, r in zip(extra, reach, strict=True) if r is True)]


async def _repository_cards(
    org: str, namespace: str, rows: Sequence[ShownStat], read: _Read
) -> list[CatalogCard]:
    """The cards of a namespace's repository sets, each with the description its card
    (`repo:<id>`, no source id) holds."""
    if not rows:
        return []
    tags = [r["item_key"] for r in rows]
    summaries = await catalog_admin.repository_summaries(org, namespace, tags, op=OP)
    if summaries is None:
        read.left("cards_unread", namespace)
    out = []
    for r in rows:
        shown = (summaries or {}).get(r["item_key"]) or SourceCardSummary()
        out.append(
            CatalogCard(
                type="repository_set",
                name=r["item_key"],
                namespace=namespace,
                kind=REPOSITORY_KIND,
                engine="native",
                owner="namespace",
                state="unknown",
                description=shown.description,
                tags=list(shown.tags),
                documents=int(r["documents"]),
            )
        )
    return out


async def _sets(
    input: KnowledgeCatalogInput, namespaces: Sequence[str], pin: datetime | None, want: _Want
) -> _Read:
    """The namespaces' document sets, when `want` lists them (`_Want.sets`): each
    repository set's card when the request names no kind or `repository`, the pushed sets
    when it names no kind. A namespace whose sets are not counted yet, or could not be
    read, is marked unread."""
    read = _Read()
    if not want.sets or (input.kinds and REPOSITORY_KIND not in input.kinds):
        return read
    found: SetsRead = await catalog_sets.read(input.org, namespaces, at_or_before=pin)
    read.newest = found.newest
    for ns in found.pending:
        read.left("sets_pending", ns)
    for ns in found.unread:
        read.left("sets_unread", ns)
    by_kind: dict[tuple[str, str], list[ShownStat]] = {}
    for rows in found.rows.values():
        for r in rows:
            by_kind.setdefault((r["namespace"], r["kind"]), []).append(r)
    cards = await bounded_gather(
        NAMESPACES_AT_ONCE,
        [
            _repository_cards(input.org, ns, by_kind.get((ns, "repo_set"), []), read)
            for ns in namespaces
        ],
    )
    read.cards = [c for part in cards for c in part]
    read.pushed = [
        PushedSet(
            namespace=r["namespace"],
            tag=r["item_key"],
            documents=int(r["documents"]),
            # A pushed row's date is its count's newest `dated_at`, a column never null.
            newest_at=as_aware_utc(cast("datetime", r["newest_at"])),
        )
        for ns in (namespaces if not input.kinds else ())
        for r in by_kind.get((ns, "pushed"), [])
    ]
    return read


def _filters(input: KnowledgeCatalogInput, namespaces: Sequence[str], auth: AuthInfo | None) -> str:
    """The digest a cursor is bound to: the request's filters, the namespaces read in
    their order, and who asks, so a cursor another principal replays is refused."""
    return filters_digest(
        {
            "org": input.org,
            "namespaces": "\n".join(namespaces),  # in order: the order sorts the entries
            "sources": input.sources,
            "kinds": input.kinds,
            "fields": input.fields,
            "include_items": input.include_items,
            "lint": input.lint,
            "principal": principal_of(auth),
        }
    )


def _arguments(input: KnowledgeCatalogInput, cursor: str) -> dict[str, Any]:
    """The arguments of the call that reads on: the request's own, less the org the
    caller's token names, at `cursor`."""
    sent = input.model_dump(mode="json", exclude_defaults=True, exclude={"org", "cursor"})
    return {**sent, "namespace": input.namespace, "cursor": cursor}


def _without_entries(
    output: KnowledgeCatalogOutput,
    input: KnowledgeCatalogInput,
    every: Sequence[Entry],
    at_ms: int,
    generations: str,
) -> int:
    """What a page takes without its entries, as `units.reply_chars` measures a reply:
    with the longest cut and `next` it can carry, their `reply_chars`, when the request
    sends one, at the widest a call may send, so the least budget a refusal names serves
    the page when it is sent back as `reply_chars`."""
    cursor = "0" * catalog_fill.longest_cursor(every, at_ms, generations)
    arguments = _arguments(input, cursor)
    if "reply_chars" in arguments:
        arguments["reply_chars"] = REPLY_CHARS_WIRE_MAX
    nxt = NextCall(op=OP, arguments=arguments)
    skeleton = output.model_copy(
        update={
            "truncated": True,
            "set_changed": True,
            "cut": Cut(reason="transport_ceiling", remaining=len(every), next=nxt),
            "next": nxt,
        }
    )
    return units.reply_chars(skeleton.model_dump(mode="json"))


def _page(
    every: Sequence[Entry],
    position: CatalogPosition | None,
    budget: ReplyBudget,
    skeleton: Callable[[], int],
) -> catalog_fill.FillResult:
    """The page of `every` after `position`, at most CATALOG_ENTRIES_MAX entries in what
    `budget` leaves once the page's `skeleton` is measured (no bound with no budget). A
    budget that holds not the first entry is refused with the least that serves it."""
    fill = functools.partial(
        catalog_fill.fill,
        every,
        start=position.place if position is not None else None,
        most=CATALOG_ENTRIES_MAX,
        measure=catalog_page.measure(),
        header=catalog_page.measure_header(),
    )
    if budget.chars is None:
        return fill(room=None)
    assert budget.bound_by is not None  # a budget that holds chars names what set it
    room = budget.chars - skeleton() - PAGE_MARGIN_CHARS
    try:
        return fill(room=room)
    except PageTooSmall as e:
        raise ReplyBudgetTooSmallError(
            min_reply_chars=budget.chars - room + e.least,
            bound_by=budget.bound_by,
            chars=budget.chars,
            narrow=NARROW,
        ) from None


def _check_chain(position: CatalogPosition, newest: datetime | None) -> None:
    """Refuse a cursor whose first page read more than CHAIN_MAX_S before the newest
    stats row a later page reads: its time is the client's to send, and the counts it
    pins would be that old."""
    latest = catalog_page.epoch_ms(newest)
    if latest is not None and latest - position.at_ms > CHAIN_MAX_S * 1000:
        raise CursorInvalidError(
            "Start again without a cursor. The cursor's first page read the catalogue more"
            f" than {CHAIN_MAX_S // 60} minutes before its newest refresh."
        )


async def _answer(input: KnowledgeCatalogInput) -> KnowledgeCatalogOutput:
    started = utc_now()
    auth = current_auth()
    namespaces = await _namespaces(input)
    digest = _filters(input, namespaces, auth)
    position = catalog_fill.decode_position(input.cursor, digest) if input.cursor else None
    pin = catalog_page.at_ms(position.at_ms) if position is not None else None
    want = _Want(frozenset(input.fields) or None, input.include_items, tuple(input.sources))
    read, sets = await gather_or_cancel(
        _read(
            auth,
            input.org,
            namespaces,
            source_kinds=input.kinds,
            want=want,
            lint=input.lint,
            pin=pin,
        ),
        _sets(input, namespaces, pin, want),
    )
    read.add(sets)
    if position is not None:
        _check_chain(position, read.newest)
    cards = [*read.cards, *await provided_cards(input.org, namespaces)]
    ranks = {ns: i for i, ns in enumerate(namespaces)}
    every = catalog_page.entries(cards, read.lines, read.pushed, ranks)
    reason = next((r for r in _UNREAD_REASONS if r in read.unread), None)
    leg = LegCoverage(
        leg="catalog",
        state="partial" if reason else "searched",
        reason=reason,
        namespaces=sorted(read.unread[reason]) if reason else None,
    )
    generations = catalog_fill.entries_digest(every)
    if position is not None:
        at_ms, first = position.at_ms, position.generations
    else:
        # When this read began, or the newest row it read if its writer's clock ran ahead:
        # a later page reads every row this one read and none written since, such as the
        # count of sets it started, and its chain's age counts from here (`_check_chain`).
        newest = catalog_page.epoch_ms(read.newest) or 0
        at_ms, first = max(catalog_page.epoch_ms(started), newest), generations
    out = KnowledgeCatalogOutput(
        coverage=present_coverage([leg], empty=not every, view="summary"),
        ignored_args=["lint"] if read.lint_ignored else None,
        set_changed=True if first != generations else None,
    )
    budget = current_budget()
    page = _page(every, position, budget, lambda: _without_entries(out, input, every, at_ms, first))
    shown = catalog_page.page_of(page.kept, every)
    out.sources, out.repository_sets = shown.sources, shown.repository_sets
    out.summary, out.pushed_sets = shown.summary, shown.pushed_sets
    if page.next_at is not None:
        phase, key = page.next_at
        cursor = catalog_fill.encode_position(CatalogPosition(phase, key, at_ms, first), digest)
        out.next = NextCall(op=OP, arguments=_arguments(input, cursor))
        capped = len(page.kept) >= CATALOG_ENTRIES_MAX
        out.truncated = True
        out.cut = Cut(
            reason="cap" if capped else budget.cut_reason, remaining=page.remaining, next=out.next
        )
    return out


async def handle_catalog(input: KnowledgeCatalogInput) -> KnowledgeCatalogOutput:
    """Each card in the namespaces the caller reads, with the document sets, in the fixed
    order of `catalog_fill`: a page holds at most CATALOG_ENTRIES_MAX entries and what the
    reply budget leaves room for, and a cut page's `next` reads on from its last entry.
    `lint` from a caller who is no admin of a namespace read is named in `ignored_args`."""
    try:
        out = await _answer(input)
    except ValidationError:
        raise  # the caller's to fix, such as a cursor past its chain's age: no failed read
    except Exception:
        record_catalog_request("failed")
        raise
    record_catalog_request("ok")
    return out


async def contract_incidents(
    org: str, *, scope: str, scope_params: Mapping[str, Any], limit: int
) -> list[dict[str, Any]]:
    """Up to `limit` of the org's active sources that break their contract now, newest
    first (`catalog_store.contract_incidents`): a source removed since its last refresh,
    or one of a deactivated namespace, which no pass refreshes, is none, and is left out
    before the rows are cut to `limit`. A failing probe's detail is its line, such as
    "1 of 3 examples found nothing". The sources are read without their secrets,
    items or options (`coverage_sources_in`)."""
    rows = await catalog_store.contract_incidents(org, scope=scope, scope_params=scope_params)
    if not rows:
        return []
    namespaces = sorted({str(r["namespace"]) for r in rows})
    sources, inactive = await asyncio.gather(
        source_store.coverage_sources_in(
            org, namespaces, limit=catalog_store.STATS_SOURCES_READ_MAX
        ),
        source_store.inactive_namespaces([(org, ns) for ns in namespaces]),
    )
    active = {(s.namespace, s.source_id) for s in sources if (org, s.namespace) not in inactive}
    kept = [r for r in rows if (r["namespace"], r["source_id"]) in active][:limit]
    for r in kept:
        if r["reason"] == "card_probe_failing":
            probe = catalog_probe.parse_probe(str(r["detail"]))
            r["detail"] = probe.line() if probe else ""
    return kept
