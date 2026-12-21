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
is computed at read from the registry: nothing read here is written.
"""

from __future__ import annotations

import asyncio
import heapq
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol

from server.auth import authz, sharing
from server.auth.context import current_auth
from server.auth.fail_closed import note_answered_unverified
from server.auth.jwt import AuthInfo
from server.core import request_work
from server.core.background import bounded_gather
from server.core.ch import sequential_reads
from server.core.datetimes import as_aware_utc, utc_now
from server.core.diagnostics import private_work
from server.core.read_envelope import Cut, LegCoverage, present_coverage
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
    ProbeView,
    RungView,
    SourceCardSummary,
    WordView,
)
from server.knowledge.app import (
    catalog_admin,
    catalog_probe,
    catalog_stats,
    conformance,
    mirrors,
    sync_health,
)
from server.knowledge.app import source_access as access
from server.knowledge.app.source_access import AccessSet
from server.knowledge.domain import card_tags, kinds, modes
from server.knowledge.domain.catalog_card import (
    CHANNEL_ITEM,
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
from server.knowledge.domain.coverage_state import source_state
from server.knowledge.domain.source_contract import DataSet, Terms
from server.knowledge.domain.source_worker_schedule import parsed_time
from server.knowledge.domain.sources import (
    NAMESPACE_ACCESS,
    KnowledgeSource,
    is_worker_source,
    json_object,
    sync_of_state,
)
from server.knowledge.store import catalog as catalog_store
from server.knowledge.store import sources as source_store
from server.knowledge.store.catalog import Clocked, GenerationKey, ShownStat, StatKind
from server.observability import degradations
from server.observability.metrics import record_catalog_request
from server.operations.base import Role
from server.settings import settings

OP = "knowledge.catalog"
CATALOG_ITEMS_MAX = 5_000  # not a setting: the items one answer carries
NAMESPACES_AT_ONCE = 4  # not a setting: namespaces one answer reads at once
DOCUMENTS_SET = "documents"  # a document source's one data set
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
    """Add `provider`'s cards to every answer; one of a type already registered is kept
    once, since the composition root may wire a process again."""
    if not any(type(p) is type(provider) for p in _providers):
        _providers.append(provider)


@dataclass(frozen=True, slots=True)
class _Want:
    """The parts a request fills: every part with no `fields`, else the listed ones."""

    parts: frozenset[CatalogField] | None
    include_items: bool

    def has(self, part: CatalogField) -> bool:
        return self.parts is None or part in self.parts

    @property
    def items(self) -> bool:
        return self.include_items and self.has("items")

    @property
    def counts(self) -> bool:
        """The copies are counted with the items: `fields` without `items` reads none."""
        return self.has("items")

    @property
    def stats(self) -> bool:
        """Whether a part reads the stats: the clocks row, which holds the clocks and names
        the item and count generations that stand."""
        return self.counts or self.has("clocks")

    @property
    def kinds(self) -> tuple[StatKind, ...]:
        """The generations the parts read beside the clocks row."""
        wanted: list[StatKind] = ["item"] if self.items else []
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


async def _read_stats(
    org: str, namespace: str, source_ids: Sequence[str], kinds: Sequence[StatKind]
) -> tuple[dict[str, _Stats], bool]:
    """{source id: its stats} of `source_ids` in `namespace`, and whether STATS_READ_MAX
    cut the read: two statements, the newest clocks rows and then the rows of the
    generations of `kinds` they name, by key. The sources the cut reaches answer their clocks
    alone, with no item and no count, never a partial figure."""
    clocked = await catalog_store.newest_clocks_of(org, [namespace], source_ids)
    now = utc_now()
    standing = {sid: catalog_stats.standing(body) for (_, sid), (_, body) in clocked.items()}
    # The generations each card reads: none of a kind no part asks for, nor one that no
    # longer stands, whose rows the TTL may have taken in part.
    counts = {
        sid: catalog_stats.stands(st.count_generation, now) if "count" in kinds else None
        for sid, st in standing.items()
    }
    keys: list[GenerationKey] = []
    for sid, st in standing.items():
        if "item" in kinds and (items := catalog_stats.stands(st.items, now)) is not None:
            keys.append((namespace, sid, "item", items.at))
        if (counted := counts[sid]) is not None:
            keys.append((namespace, sid, "count", counted.at))
    rows = await catalog_store.read_stats(org, keys)
    cut = len(rows) > catalog_store.STATS_READ_MAX
    # Rows come in source order: the source of the row past the bound, and every later
    # one, may be cut.
    cut_from = rows[-1]["source_id"] if cut else None
    out = {
        sid: _Stats(
            body,
            counted=counts[sid] is not None and (cut_from is None or sid < cut_from),
        )
        for (_, sid), (_, body) in clocked.items()
    }
    for r in rows:
        if cut_from is None or r["source_id"] < cut_from:
            held = out[r["source_id"]]
            (held.items if r["kind"] == "item" else held.counts).append(r)
    return out, cut


@dataclass(frozen=True, slots=True)
class _Mirrored:
    """A namespace's mirrored sources as the reader may see them: their rows by source
    id, and the access sets that admit the reader."""

    stats: Mapping[str, _Stats] = field(default_factory=dict)
    admitted: frozenset[AccessSet] = frozenset()
    unread: bool = False
    cut: bool = False  # STATS_READ_MAX cut the mirror's rows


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
    org: str, namespace: str, srcs: Sequence[KnowledgeSource], want: _Want
) -> tuple[dict[str, _Stats], bool] | None:
    """The namespace-wide sources' stats and whether a cut reached them; None when they
    could not be read."""
    if not srcs or not want.stats:
        return {}, False
    try:
        return await _read_stats(org, namespace, [s.source_id for s in srcs], want.kinds)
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
            stats, cut = await _read_stats(org, mirror, shown, want.kinds)
    except Exception:  # noqa: BLE001 — a failed mirror read leaves the mirror's items out
        degradations.partial("knowledge", "mirror_unread")
        return _Mirrored(unread=True)
    sets = [
        (r["namespace"], r["source_id"], r["access_json"])
        for sid in sorted(bound)
        for r in (stats[sid].counts if sid in stats else ())
    ]
    admitted = await plan.admits(sets) if sets and not viewer.platform_admin else frozenset()
    if plan.failed:
        degradations.partial("knowledge", "mirror_unread")
    return _Mirrored(stats, admitted, unread=plan.failed or plan.unread, cut=cut)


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
    item.description = (summary.item_descriptions or {}).get(key)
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


def _item_order(item: CatalogItem) -> tuple[int, int, str]:
    """Described items first by name, then by documents descending, then by name."""
    if item.description:
        return (0, 0, item.name)
    return (1, -(item.documents or 0), item.name)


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
) -> CatalogCard:
    mirrored = src.access != NAMESPACE_ACCESS
    stats, viewer = seen.stats, seen.viewer
    clocks = _judged_clocks(src, stats, now)
    counted = stats is not None and stats.counted
    visible = [r for r in stats.counts if seen.count(r, mirrored)] if counted and stats else []
    by_item: dict[str, list[ShownStat]] = {}
    for r in visible:
        by_item.setdefault(r["item_key"], []).append(r)
    channel_facet = card_tags.CHANNEL_PREFIX in card_tags.managed_prefixes(src)
    items: list[CatalogItem] = []
    for row in stats.items if stats and want.items else ():
        # A mirrored item admits a reader through a count row of its own: one whose copies
        # no address names (a folder) has none, so it shows to admins alone.
        shown = by_item.get(row["item_key"], [])
        visibility = visible_item(row["item_private"], mirrored, bool(shown), viewer)
        if visibility != "hidden":
            states = _item_states(row, clocks, mirrored, now)
            items.append(_item(row, shown, visibility, summary, counted, states, channel_facet))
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
        items=sorted(items, key=_item_order),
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
    return card


# The coverage reasons a read leaves a part of a namespace unread, the most telling first:
# items left out for unverified access, then states or stats unread, cards unread, and a
# stats read cut at its bound.
_UNREAD_REASONS = ("reach_unverified", "sources_unread", "cards_unread", "hits")


@dataclass(slots=True)
class _Read:
    cards: list[CatalogCard] = field(default_factory=list)
    # The namespaces each coverage reason concerns, of the parts left unread.
    unread: dict[str, set[str]] = field(default_factory=dict)
    lint_ignored: bool = False

    def left(self, reason: str, namespace: str) -> None:
        self.unread.setdefault(reason, set()).add(namespace)

    def add(self, part: _Read) -> None:
        self.cards += part.cards
        for reason, namespaces in part.unread.items():
            self.unread.setdefault(reason, set()).update(namespaces)
        self.lint_ignored |= part.lint_ignored


async def _namespace_cards(
    auth: AuthInfo | None,
    org: str,
    namespace: str,
    *,
    sources: Sequence[str],
    source_kinds: Sequence[str],
    want: _Want,
    lint: bool,
) -> _Read:
    listed, viewer = await asyncio.gather(
        source_store.list_sources(org, namespace), _viewer(auth, org, namespace)
    )
    out = _Read(lint_ignored=lint and not _admin(viewer))
    srcs = [
        s
        for s in listed
        if (not sources or s.name in sources) and (not source_kinds or s.kind in source_kinds)
    ]
    if not srcs:
        return out
    shared = [s for s in srcs if s.access == NAMESPACE_ACCESS]

    async def admin() -> bool:  # the grants `_viewer` read
        return _admin(viewer)

    summaries, details, stats, probes, rates = await asyncio.gather(
        catalog_admin.cards_of(srcs, op=OP, admin=admin, items=want.items, item_maps_for_all=True),
        _details(org, namespace, srcs),
        _stats(org, namespace, shared, want),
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
    held, (rows, cut) = details or {}, stats or ({}, False)
    mirrored = await _mirrored(
        auth, org, namespace, [s for s in srcs if s.access != NAMESPACE_ACCESS], viewer, want
    )
    if mirrored.unread:
        out.left("reach_unverified", namespace)
    if cut or mirrored.cut:
        out.left("hits", namespace)
    now = utc_now()
    for src in srcs:
        own = mirrored.stats if src.access != NAMESPACE_ACCESS else rows
        item_viewer = _item_viewer(auth, src, viewer)
        seen = _Seen(own.get(src.source_id), mirrored.admitted, item_viewer, _admin(viewer))
        summary = summaries.get(src.name) or SourceCardSummary()
        card = _card(
            src, summary, held.get(src.name), seen, probes or {}, want=want, lint=lint, now=now
        )
        card.rate = (rates or {}).get(src.source_id)
        out.cards.append(card)
    return out


async def _read(
    org: str,
    namespaces: Sequence[str],
    *,
    sources: Sequence[str] = (),
    source_kinds: Sequence[str] = (),
    include_items: bool = True,
    lint: bool = False,
    parts: frozenset[CatalogField] | None = None,
) -> _Read:
    """Each namespace's cards, NAMESPACES_AT_ONCE namespaces read at once, joined in
    namespace order, for the request's principal: the grant reads and the mirror plan
    read it too, so every check judges one caller."""
    auth = current_auth()
    want = _Want(parts, include_items)
    parts_read = await bounded_gather(
        NAMESPACES_AT_ONCE,
        [
            _namespace_cards(
                auth,
                org,
                namespace,
                sources=sources,
                source_kinds=source_kinds,
                want=want,
                lint=lint,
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
    filling only `parts` (every part with None). The caller checks it may read each
    namespace."""
    read = await _read(
        org,
        namespaces,
        sources=sources,
        source_kinds=source_kinds,
        include_items=include_items,
        lint=lint,
        parts=parts,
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
    """The one card named `card` as the request's principal reads it, every part filled:
    a source's, else a provider's card of that name; None when it is absent."""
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
    card's line holds the configured name and description alone. A read that fails
    raises, so the caller keeps the lines it has."""
    srcs = await source_store.list_sources(org, namespace)
    lines = await _source_lines(org, namespace, srcs) if srcs else []
    for provider in _providers:
        lines += await provider.index_lines(org, namespace)
    # Stable: a bound on the namespace's lines cuts items, never a card's own line.
    return sorted(lines, key=lambda line: line.card_type == "item")


async def _source_lines(
    org: str, namespace: str, srcs: Sequence[KnowledgeSource]
) -> list[IndexLine]:
    shared = [s.source_id for s in srcs if s.access == NAMESPACE_ACCESS]

    async def items() -> dict[str, _Stats]:
        return (await _read_stats(org, namespace, shared, ("item",)))[0] if shared else {}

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


def _bounded(cards: list[CatalogCard]) -> int:
    """Cut the cards' items to CATALOG_ITEMS_MAX in answer order; the items dropped."""
    left, dropped = CATALOG_ITEMS_MAX, 0
    for card in cards:
        if len(card.items) > left:
            dropped += len(card.items) - left
            card.items = card.items[:left]
        left -= len(card.items)
    return dropped


async def _answer(input: KnowledgeCatalogInput) -> KnowledgeCatalogOutput:
    namespaces = await _namespaces(input)
    read = await _read(
        input.org,
        namespaces,
        sources=input.sources,
        source_kinds=input.kinds,
        include_items=input.include_items,
        lint=input.lint,
        parts=frozenset(input.fields) or None,
    )
    cards = read.cards + await provided_cards(input.org, namespaces)
    order = {ns: i for i, ns in enumerate(namespaces)}
    cards.sort(key=lambda c: (order.get(c.namespace, len(order)), c.name, c.type))
    dropped = _bounded(cards)
    reason = next((r for r in _UNREAD_REASONS if r in read.unread), None)
    leg = LegCoverage(
        leg="catalog",
        state="partial" if reason else "searched",
        reason=reason,
        namespaces=sorted(read.unread[reason]) if reason else None,
    )
    return KnowledgeCatalogOutput(
        sources=cards,
        coverage=present_coverage([leg], empty=not cards, view="summary"),
        truncated=dropped > 0,
        cut=Cut(reason="cap", dropped=dropped) if dropped else None,
        ignored_args=["lint"] if read.lint_ignored else None,
    )


async def handle_catalog(input: KnowledgeCatalogInput) -> KnowledgeCatalogOutput:
    """Each source's card in the namespaces the caller reads, at most CATALOG_ITEMS_MAX
    items in all (past it `truncated`, and `cut` names how many were dropped). `lint`
    from a caller who is no admin of a namespace read is named in `ignored_args`."""
    try:
        out = await _answer(input)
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
