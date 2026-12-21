"""Items own their links: every write replaces the owned set of the asserter class its
writer owns (docs/architecture/links.md#writing-links).

One item's new versions and tombstones go in one statement, new versions first, so a
reader sees the old set or the new set, and a failure leaves more links, never fewer; an
unchanged set writes nothing. A derive owns only the asserter prefixes its build's
contributors write, so a build never tombstones what another build's contributors wrote.
Every assertion is checked against the namespace's relation registry and its authority
settled in one place (`plan`). Deleting an owner, or removing the source that wrote it,
tombstones every link and alias it owned. Every stored item owns one `lookup_form` alias
from its canonical address to its stored one. Refusals, invalid assertions and the
per-item cap are counted on the item's derivation record and the source's sync state,
never stored as text. No row is stated until every live replica runs these writers
(`links_open`); a retraction and a move's carry, which touch only rows that exist, run
whenever a row may exist (`may_hold_rows`).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime
from itertools import batched
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol

from server.auth.machines import ROLLOUT_INCOMPLETE, fleet_at_cached, fleet_state
from server.core import rmt_carry
from server.core.ch import decision_reads, get_client, query_tag, sequential_reads
from server.core.datetimes import naive_utc_now_ms
from server.core.errors import OverloadedError
from server.identity.app.namespace_ontology import load_relations
from server.identity.domain import relations
from server.identity.domain.relations import RelationIndex
from server.knowledge.app import anchoring
from server.knowledge.app.source_claims import ClaimNested, claim_sources
from server.knowledge.domain.addresses import canonical, key, parse_entity
from server.knowledge.domain.document_access import source_id
from server.knowledge.domain.item_links import (
    ALL_ALIAS_REASONS,
    DERIVE_ALIAS_REASONS,
    LINK_WRITE_MIGRATION,
    STATEMENT_BYTES_MAX,
    STATEMENT_ROWS_MAX,
    AliasAssertion,
    AliasDiff,
    AliasReason,
    AsserterClass,
    Authority,
    Contribution,
    Contributor,
    DeriveInput,
    ItemRef,
    LinkAssertion,
    LinkDiff,
    LinkTally,
    LiveAlias,
    LiveRow,
    OwnedKey,
    WriteCounts,
    Writer,
    alias_diff,
    asserter_kind,
    cap,
    diff,
    owned_key,
    owns,
    passing,
    statements,
    stored_address,
)
from server.knowledge.domain.sources import (
    MIRRORED_ACCESS,
    SOURCE_TAG_PREFIX,
    SYNC_WORKER_ACTOR,
    KnowledgeSource,
    has_home,
    home,
    json_object,
)
from server.knowledge.store import documents as documents_store
from server.knowledge.store import item_links as store
from server.knowledge.store import legal_holds, source_access
from server.knowledge.store import sources as sources_store
from server.knowledge.store.documents import DocumentRow
from server.knowledge.store.item_links import DerivationRecord
from server.memory.app.provenance import writer_actor
from server.observability.metrics import (
    record_links_deferred,
    record_links_refused,
    record_links_written,
)
from server.settings import settings

if TYPE_CHECKING:
    from server.knowledge.app.document_effects import WriteContext

log = logging.getLogger("loom.knowledge.item_links_write")

# The asserter prefixes a source's rules write: what removing the source retracts, and
# what an item no source wrote loses. Explicit declarers write `board:`, `person:` and
# `agent:` rows, which only they and the owner's deletion remove.
SOURCE_ASSERTERS: Final = ("field:", "stated:", "extractor:", "block:")
# The prefix of every asserter `asserter_kind` accepts: what an owner's deletion retracts.
EVERY_ASSERTER: Final = (*SOURCE_ASSERTERS, "board:", "person:", "agent:")
# The digest classes only the document write path brings current (it rewrites the
# stored chunks); a derive from stored text copies their stamp.
WRITE_PATH_CLASSES: tuple[str, ...] = ()
# The writers a derive runs over each stored source item, in rule order.
_CONTRIBUTORS: tuple[Contributor, ...] = ()
# not a setting: the copies one catch-up wave derives
WAVE_MAX: Final = 100
# not a setting: the waves one turn's catch-up runs, so a turn derives 2,000 copies at most
# and one source's backlog is bounded per turn
CATCH_UP_WAVES: Final = 20
# not a setting: the share of what is left of its claim's block a wave's retraction of a
# source removed meanwhile takes; it is the wave's last step, so the claim's next waves and
# its exit keep the rest
WAVE_RETRACT_SHARE: Final = 0.5
# Every metric label of a namespace's own relation, so the labels stay bounded.
_OTHER_RELATION: Final = "other"

RecordState = Literal["current", "retracted"]
State = Literal["current", "retracted", "pending"]

# The links counted into the source's sync state, and each mirrored source's registry
# namespace and name by its id (one read a pass), while a sync turn runs.
_TALLY: ContextVar[LinkTally | None] = ContextVar("link_tally", default=None)
_REGISTRY: ContextVar[dict[str, tuple[str, str]] | None] = ContextVar("link_registry", default=None)


def owned_classes() -> tuple[str, ...]:
    """The asserter prefixes the registered contributors write: what a derive owns."""
    return tuple(dict.fromkeys(p for c in _CONTRIBUTORS for p in c.asserters))


def derive_classes() -> tuple[str, ...]:
    """The digest classes a derive brings current: its contributors'."""
    return tuple(dict.fromkeys(c.cls for c in _CONTRIBUTORS))


def applied_classes() -> tuple[str, ...]:
    """`derive_classes()` and the classes only the write path brings current."""
    return (*derive_classes(), *WRITE_PATH_CLASSES)


async def links_open() -> bool:
    """True once every live replica runs the link writers (LINK_WRITE_MIGRATION), read at
    most once per `machines.FLEET_CACHE_S` per process; False on any read error
    (`fleet_at` fails closed)."""
    return await fleet_at_cached(LINK_WRITE_MIGRATION)


async def may_hold_rows() -> bool:
    """Whether a row may exist for a deletion, a source's removal or a move to reach:
    the gate reads open, or its cached answer reads closed and a fresh fleet read does
    not show a replica behind (an unread fleet counts as open). A replica whose cache
    still reads closed then never leaves live a row another wrote once the gate opened;
    before the gate, when no row can exist, they read no link table. A rollback below the
    gate after rows were written reads behind too, and those rows stay
    (docs/architecture/links.md#rolling-upgrade)."""
    if await links_open():
        return True
    return await fleet_state(get_client(), LINK_WRITE_MIGRATION) is not False


def _not_ready() -> OverloadedError:
    return OverloadedError(ROLLOUT_INCOMPLETE, retry_after_s=30, reason="rollout_incomplete")


@contextlib.contextmanager
def tally_into(tally: LinkTally) -> Iterator[None]:
    """Count the link writes of the block, its child tasks' included, into `tally`."""
    token, registry = _TALLY.set(tally), _REGISTRY.set({})
    try:
        yield
    finally:
        _REGISTRY.reset(registry)
        _TALLY.reset(token)


# ---- planning a write ----


@dataclass(frozen=True, slots=True)
class Entry:
    """One owner a write replaces the owned rows of: what it states, who writes, what
    its contributors dropped before asserting, and the text hash its record keeps."""

    item: ItemRef
    writer: Writer
    links: Sequence[LinkAssertion] = ()
    aliases: Sequence[AliasAssertion] = ()
    counts: Mapping[str, int] = field(default_factory=dict)
    content_sha256: str = ""


@dataclass(frozen=True, slots=True)
class Owned:
    """What one owner's write does: its link and alias diffs, its counts, and its record
    as read (None: none, or not read)."""

    entry: Entry
    links: LinkDiff
    aliases: AliasDiff
    counts: WriteCounts
    record: DerivationRecord | None

    @property
    def writes(self) -> bool:
        return bool(
            self.links.inserts
            or self.links.tombstones
            or self.aliases.inserts
            or self.aliases.tombstones
        )


@dataclass(frozen=True, slots=True)
class Plan:
    """A write of many owners of one namespace, as `_write` stores it."""

    org: str
    namespace: str
    owners: tuple[Owned, ...]
    now: datetime
    now_ns: int

    @property
    def counts(self) -> dict[str, WriteCounts]:
        return {o.entry.item.owner_uri: o.counts for o in self.owners}


def _end_kind(address: str) -> str:
    """An end's endpoint token: `entity:<kind>` for an entity address, else `item`."""
    ref = parse_entity(address)
    return f"entity:{ref.kind}" if ref is not None else "item"


def _retired(index: RelationIndex) -> frozenset[str]:
    return frozenset(n for n, d in index.relations.items() if d.status == "tombstoned")


def _known_kind(asserter: str) -> bool:
    """Whether `asserter_kind` knows who stands behind `asserter`."""
    try:
        asserter_kind(asserter)
    except ValueError:
        return False
    return True


def _checked(
    org: str,
    links: Iterable[LinkAssertion],
    index: RelationIndex,
    asserters: AsserterClass,
    counts: Counter[str],
) -> dict[OwnedKey, LinkAssertion]:
    """`links` in their stored form by their owned key, keyed once here, each first of its
    key: addresses without signature parameters and canonical, the relation under its
    registered name (ends swapped for an inverse spelling), attributes in their typed
    text, and the authority settled against the relation's class. A refused or invalid
    one is counted, never stored; so is one whose asserter has no known kind, which no
    owner's deletion would retract."""
    kept: dict[OwnedKey, LinkAssertion] = {}
    for a in links:
        if not owns(a.asserter, asserters) or not _known_kind(a.asserter):
            counts["asserter_invalid"] += 1
            continue
        try:
            (f, f_cut), (t, t_cut) = stored_address(a.from_address), stored_address(a.to_address)
        except ValueError:
            counts["address_invalid"] += 1
            continue
        n = relations.normalise(index, a.relation, _end_kind(f), _end_kind(t), f, t)
        if isinstance(n, relations.Refusal):
            counts[n.reason] += 1
            continue
        attrs = relations.check_attributes(n.definition, a.attributes)
        if isinstance(attrs, relations.Refusal):
            counts[attrs.reason] += 1
            continue
        if a.valid_from and a.valid_to and a.valid_to < a.valid_from:
            counts["validity"] += 1
            continue
        if f_cut or t_cut:
            counts["signature_stripped"] += 1  # stored, without the signature
        stated_strong = a.authority == Authority.STRONG
        auth = relations.settle_authority(
            n.definition, policy_matched=stated_strong, basis=str(a.basis), ceiling=a.ceiling
        )
        rule = a.authority_rule if stated_strong else f"relation:{n.relation}"
        out = replace(
            a,
            relation=n.relation,
            from_address=n.from_address,
            to_address=n.to_address,
            attributes=dict(attrs),
            authority=Authority(auth),
            authority_rule=rule if auth == Authority.STRONG.value else "",
        )
        kept.setdefault(owned_key(out, org), out)
    return kept


def _wanted_aliases(
    item: ItemRef, aliases: Iterable[AliasAssertion], counts: Counter[str]
) -> list[AliasAssertion]:
    """`aliases` with each alias address in its stored form (`stored_address`), the first
    of each alias key. One whose alias address is no address, or that names an address
    not in canonical form (but in the owner's own lookup alias, which names its stored
    address), is counted and dropped."""
    kept: dict[int, AliasAssertion] = {}
    for a in aliases:
        own = a.reason == AliasReason.LOOKUP_FORM and a.canonical_address == item.owner_uri
        try:
            address, cut = stored_address(a.alias_address)
            if not own and canonical(a.canonical_address) != a.canonical_address:
                raise ValueError("address_invalid")
        except ValueError:
            counts["address_invalid"] += 1
            continue
        if cut:
            counts["signature_stripped"] += 1
        kept.setdefault(key(item.org, address), replace(a, alias_address=address))
    return list(kept.values())


async def _indexes(
    org: str,
    entries: Sequence[Entry],
    live: Mapping[str, Mapping[Any, LiveRow]],
    asserters: AsserterClass,
) -> dict[str, RelationIndex]:
    """The relation registry of each registry namespace whose owners state links or
    hold live rows of `asserters` (a retired relation's rows are kept): no read for a
    write that touches no link."""
    wanted = {
        e.item.registry_namespace or e.item.namespace
        for e in entries
        if e.links
        or any(
            not r.removed and owns(r.asserter, asserters)
            for r in live.get(e.item.owner_uri, {}).values()
        )
    }
    return {ns: await load_relations(org, ns) for ns in sorted(wanted)}


async def plan(
    org: str,
    namespace: str,
    entries: Sequence[Entry],
    *,
    asserters: AsserterClass,
    aliases: frozenset[str],
    records: bool,
    retract: bool = False,
) -> Plan:
    """What replaces the live rows of `entries` (owners of `namespace`) that `asserters`
    and `aliases` own: one keyed read of the owners' links, and of their aliases and
    records when asked; no read of links for a write that states none and owns none. A
    pending record (`records`) rewrites every wanted row and sends every owned tombstone
    again. With `retract` a live row of a retired relation is tombstoned too. It writes
    nothing: a preview runs it alone."""
    now, now_ns = naive_utc_now_ms(), time.time_ns()
    owners = [e.item.owner_uri for e in entries]
    reads_links = bool(asserters) or any(e.links for e in entries)
    with sequential_reads():
        live = await store.live_owned(org, namespace, owners) if reads_links else {}
        live_aliases = await store.live_aliases(org, namespace, owners) if aliases else {}
        stored = await store.derivation_records(org, namespace, owners) if records else {}
        indexes = {} if retract else await _indexes(org, entries, live, asserters)
    retired = {ns: _retired(index) for ns, index in indexes.items()}
    planned = []
    for e in entries:
        uri = e.item.owner_uri
        registry = e.item.registry_namespace or e.item.namespace
        index = indexes.get(registry)
        counts: Counter[str] = Counter(e.counts)
        kept = _checked(org, e.links, index, asserters, counts) if index is not None else {}
        owned = live.get(uri, {})
        others = sum(1 for r in owned.values() if not r.removed and not owns(r.asserter, asserters))
        kept, capped = cap(kept, max(0, settings.knowledge_links_per_item_max - others))
        record = stored.get(uri)
        rewrite = record is not None and record.state == "pending"
        links = diff(
            owned,
            kept,
            writer=e.writer,
            asserters=asserters,
            retired=retired.get(registry, frozenset()),
            rewrite=rewrite,
            now=now,
            now_ns=now_ns,
        )
        alias = alias_diff(
            live_aliases.get(uri, {}),
            _wanted_aliases(e.item, e.aliases, counts),
            org=org,
            item=e.item,
            writer=e.writer,
            reasons=aliases,
            rewrite=rewrite,
            now=now,
            now_ns=now_ns,
        )
        retracted = sum(1 for t in links.tombstones if not owned[t.key].removed)
        written = WriteCounts.of(
            counts, written=len(links.inserts), retracted=retracted, capped=capped
        )
        planned.append(Owned(e, links, alias, written, record))
    return Plan(org, namespace, tuple(planned), now, now_ns)


# ---- writing a plan ----


def _link_rows(p: Plan, o: Owned) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    e = o.entry
    return (
        [
            store.link_row(
                e.item,
                w.assertion,
                e.writer,
                asserted_at=w.asserted_at,
                version=w.version,
                ends=w.ends,
            )
            for w in o.links.inserts
        ],
        [store.owned_row(p.org, p.namespace, e.item.owner_uri, t) for t in o.links.tombstones],
    )


def _alias_rows(p: Plan, o: Owned) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    e = o.entry
    return (
        [
            store.alias_row(
                e.item,
                e.writer,
                alias_address=w.assertion.alias_address,
                canonical_address=w.assertion.canonical_address,
                reason=w.assertion.reason,
                asserted_at=w.asserted_at,
                version=w.version,
            )
            for w in o.aliases.inserts
        ],
        [store.owned_row(p.org, p.namespace, e.item.owner_uri, t) for t in o.aliases.tombstones],
    )


def _record_row(e: Entry, counts: WriteCounts, state: State, version: int) -> dict[str, Any]:
    return store.derivation_row(
        e.item,
        e.writer,
        content_sha256=e.content_sha256,
        profile_version=0,
        profile_digest="",
        state=state,
        counts=counts.derivation(),
        version=version,
    )


def _settled(o: Owned, state: RecordState) -> bool:
    """Whether the owner's record needs no new version once its rows are written: it
    reads `state` at the owner's revision, text and source, or, for a retraction, there
    is none."""
    r, item = o.record, o.entry.item
    if r is None:
        return state == "retracted"
    if state == "retracted":
        return r.state == "retracted"
    return (r.state, r.revision, r.content_sha256, r.source_name) == (
        "current",
        item.revision,
        o.entry.content_sha256,
        item.source_name,
    )


async def _write(p: Plan, *, records: RecordState | None, recorded_only: bool = False) -> None:
    """Store `p`: with `records`, first a `pending` record for each owner with rows to
    write, then the link rows and the alias rows in statements of whole owners (each
    owner's new versions before its tombstones), then the final records, versioned when
    they are written, so a record a source's removal wrote while the rows went in never
    hides one that follows them. With `recorded_only`, an owner with no record gets none.
    A failed statement raises: the owners before it are on their new set, those after it
    on their old one, and each keeps its pending record, which the next write of it reads
    as a rewrite."""
    changed = [o for o in p.owners if o.writes]
    recorded = [o for o in p.owners if o.record is not None] if recorded_only else p.owners
    base = {
        o.entry.item.owner_uri: passing(p.now_ns, o.record.version) if o.record else p.now_ns
        for o in recorded
    }
    if records and (pending := [o for o in recorded if o.writes]):
        await store.insert_derivations(
            [
                _record_row(o.entry, o.counts, "pending", base[o.entry.item.owner_uri])
                for o in pending
            ]
        )
    for table, rows_of in ((store.insert_links, _link_rows), (store.insert_aliases, _alias_rows)):
        packed = statements(
            (rows_of(p, o) for o in changed),
            rows_max=STATEMENT_ROWS_MAX,
            bytes_max=STATEMENT_BYTES_MAX,
        )
        for statement in packed:
            await table(statement)
    if records:
        final = [o for o in recorded if o.writes or not _settled(o, records)]
        if final:
            now_ns = time.time_ns()
            await store.insert_derivations(
                [
                    _record_row(
                        o.entry, o.counts, records, passing(now_ns, base[o.entry.item.owner_uri])
                    )
                    for o in final
                ]
            )
    _counted(p)


def _counted(p: Plan) -> None:
    """The plan's counts into the bound sync tally and the link metrics."""
    tally = _TALLY.get()
    written: Counter[tuple[str, str]] = Counter()
    refused: Counter[str] = Counter()
    for o in p.owners:
        if tally is not None:
            tally.add(o.counts)
        refused.update(o.counts.refused)
        for w in o.links.inserts:
            label = w.assertion.relation
            if relations.seed_entry(label) is None:
                label = _OTHER_RELATION
            written[(label, str(w.assertion.authority))] += 1
    if written:
        record_links_written(written)
    if refused:
        record_links_refused(refused)


# ---- explicit declarers ----


async def assert_links(
    item: ItemRef,
    assertions: Sequence[LinkAssertion],
    *,
    asserters: AsserterClass,
    writer: Writer,
) -> WriteCounts:
    """Replace `item`'s live links of `asserters` with `assertions`. The caller serialises
    writes of one owner's asserter class (a document claim or its own lease). Raises
    OverloadedError(rollout_incomplete) before the gate, and any store error: an explicit
    declaration lives in no text a later derive could read."""
    if not await links_open():
        raise _not_ready()
    with query_tag("knowledge.links.assert"):
        p = await plan(
            item.org,
            item.namespace,
            [Entry(item, writer, links=tuple(assertions))],
            asserters=asserters,
            aliases=frozenset(),
            records=False,
        )
        await _write(p, records=None)
    return p.counts[item.owner_uri]


async def assert_aliases(
    org: str,
    namespace: str,
    owned: Mapping[str, Sequence[AliasAssertion]],
    *,
    writer: Writer,
    reasons: frozenset[str],
    source_name: str = "",
    revision: int = 0,
) -> dict[str, WriteCounts]:
    """Replace each owner's live aliases of `reasons` with its listed ones (`owned`, by
    owner address; '' for a source-level mapping); the counts by owner. Raises as
    `assert_links` does."""
    if not await links_open():
        raise _not_ready()
    entries = [
        Entry(ItemRef(org, namespace, uri, revision, source_name), writer, aliases=tuple(a))
        for uri, a in owned.items()
    ]
    with query_tag("knowledge.links.assert"):
        p = await plan(org, namespace, entries, asserters=(), aliases=reasons, records=False)
        await _write(p, records=None)
    return p.counts


# ---- the document write's derive and retraction ----


def _source_tag(row: DocumentRow) -> str:
    """The name in the row's `source:<name>` tag, '' with none."""
    names = sorted(
        t.removeprefix(SOURCE_TAG_PREFIX) for t in row.tags if t.startswith(SOURCE_TAG_PREFIX)
    )
    return names[0] if names else ""


def _sourced(row: DocumentRow) -> bool:
    """Whether a source's sync wrote the row: derived from its stored text. A pushed,
    uploaded or agent-written row owns only its lookup alias and explicit links."""
    return row.actor == SYNC_WORKER_ACTOR and bool(
        _source_tag(row) or source_id(row.source_uri, row.tags)
    )


def _writer(row: DocumentRow, actor: str) -> Writer:
    """The identity a row's link rows carry, so they go with the item's user."""
    return Writer(
        actor=actor,
        source_class=row.source_class,
        agent=row.agent,
        user_id=row.user_id,
        session_id=row.session_id,
    )


def _lookup(row: DocumentRow) -> AliasAssertion:
    """The row's own alias: its address in canonical form (`plan` strips and
    canonicalises it) names the address it is stored under."""
    return AliasAssertion(row.source_uri, row.source_uri, AliasReason.LOOKUP_FORM)


async def _registries(org: str, rows: Sequence[DocumentRow]) -> dict[str, tuple[str, str]]:
    """Each mirrored source id among `rows` -> (registration namespace, source name),
    read once a sync turn (`tally_into`) or once a wave: a mirror's namespace, then its
    active mirrored registrations. An id no active registration holds is absent."""
    memo = _REGISTRY.get()
    found = memo if memo is not None else {}
    ids = {sid: r.namespace for r in rows if (sid := source_id(r.source_uri, r.tags))}
    if missing := {sid: ns for sid, ns in ids.items() if sid not in found}:
        owners = await legal_holds.mirror_owners(org, sorted(set(missing.values())))
        registered = await source_access.active_sources(org, sorted(set(owners.values())))
        by_id = {str(s["source_id"]): (str(s["namespace"]), str(s["name"])) for s in registered}
        found.update({sid: by_id[sid] for sid in missing if sid in by_id})
    return found


@dataclass(frozen=True, slots=True)
class _Derived:
    row: DocumentRow
    actor: str
    item: ItemRef
    source: tuple[str, str]  # (registration namespace, source name)

    @property
    def namespace(self) -> str:
        return self.item.namespace


async def _derived_items(org: str, pairs: Sequence[tuple[DocumentRow, str]]) -> list[_Derived]:
    """The source items of `pairs` (row, actor) with their owner reference. A mirrored
    copy (`source_id`: its address and `source-id:` tag agree; it carries its source's
    `source:<name>` tag too) is keyed by the source's id under its registration
    namespace's registry, and one no active registration holds is left out; any other is
    keyed by the name in its `source:<name>` tag under its own namespace's."""
    registry = await _registries(org, [r for r, _ in pairs])
    out = []
    unknown = 0
    for row, actor in pairs:
        if sid := source_id(row.source_uri, row.tags):
            if (source := registry.get(sid)) is None:
                unknown += 1
                continue
        else:
            source = (row.namespace, _source_tag(row))
        item = ItemRef(
            org, row.namespace, row.source_uri, row.revision, _source_key(row), source[0]
        )
        out.append(_Derived(row, actor, item, source))
    if unknown:
        record_links_refused({"source_unknown": unknown})
    return out


async def contribute(inputs: Sequence[DeriveInput]) -> list[Contribution]:
    """Every registered contributor over each input, in registry order, the results of
    one input merged: inline for a wave under `anchoring.PARSE_IN_THREAD_CHARS` of title
    and text, else in one worker thread (`anchoring.off_loop`). The contributors read
    only their input: what they need is read on the loop before."""
    run = _CONTRIBUTORS

    def every() -> list[Contribution]:
        return [_merged([c.run(i) for c in run]) for i in inputs]

    return await anchoring.off_loop(sum(len(i.title) + len(i.text) for i in inputs), every)


def _merged(parts: Sequence[Contribution]) -> Contribution:
    counts: Counter[str] = Counter()
    for p in parts:
        counts.update(p.counts)
    return Contribution(
        links=tuple(a for p in parts for a in p.links),
        aliases=tuple(a for p in parts for a in p.aliases),
        counts=dict(counts),
    )


def _derive_input(d: _Derived) -> DeriveInput:
    row = d.row
    try:
        owner = canonical(row.source_uri)
    except ValueError:
        owner = row.source_uri  # no address: `plan` counts each link from it invalid
    return DeriveInput(
        item=d.item,
        owner_address=owner,
        title=row.title,
        text=row.content,
        tags=tuple(row.tags),
        metadata=json_object(row.metadata),
        profile=None,
        writer_is_sync=d.actor == SYNC_WORKER_ACTOR,
    )


async def _derive(org: str, pairs: Sequence[tuple[DocumentRow, str]]) -> frozenset[tuple[str, str]]:
    """Derive the source items of `pairs` (row, actor) from their stored text, a
    namespace at a time, with `current` records. The sources derived, (registration
    namespace, name), for the caller's `_after_removal` once its other steps ran."""
    items = await _derived_items(org, pairs)
    for ns, derived in _by_namespace(items).items():
        # an input is built only for a registered contributor to read
        made = (
            await contribute([_derive_input(d) for d in derived])
            if _CONTRIBUTORS
            else [Contribution() for _ in derived]
        )
        entries = [
            Entry(
                d.item,
                _writer(d.row, d.actor),
                links=c.links,
                aliases=(_lookup(d.row), *c.aliases),
                counts=dict(c.counts),
                content_sha256=d.row.content_sha256,
            )
            for d, c in zip(derived, made, strict=True)
        ]
        p = await plan(
            org, ns, entries, asserters=owned_classes(), aliases=DERIVE_ALIAS_REASONS, records=True
        )
        await _write(p, records="current")
    return frozenset(d.source for d in items)


async def _after_removal(org: str, sources: Iterable[tuple[str, str]]) -> None:
    """Retract the rows of each source that is no longer active: a removal that ran
    while this wave derived found none of what it wrote after its own retraction. The
    registry is read again, uncached; each retraction is cut at `WAVE_RETRACT_SHARE` of
    what is left of the claim's block (`retract_late`). A wave's last step, once its
    other documents are written and its deleted ones retracted: a cut or failed
    retraction raises, as any failed step of the wave does."""
    for namespace, name in sorted(sources):
        if await sources_store.get_source(org, namespace, name) is not None:
            continue
        if (gone := await sources_store.latest_source(org, namespace, name)) is not None:
            await retract_late(gone, share=WAVE_RETRACT_SHARE)


async def unsourced(org: str, namespace: str, rows: Sequence[DocumentRow]) -> None:
    """The alias-only route for items no source wrote: each row owns one lookup alias
    from its canonical address to its stored one, so a link to it resolves in any
    readable namespace, and loses every source-written link and derive-owned alias it
    still holds. Explicit links and moved aliases stay. An item that has a derivation
    record (a person's edit took it from the sync, or a failed wave left it `pending`)
    takes a `current` one under no source name, so a removal of the source no longer
    selects it; an item with none gets none."""
    entries = [
        Entry(
            ItemRef(org, namespace, r.source_uri, r.revision),
            _writer(r, r.actor),
            aliases=(_lookup(r),),
            content_sha256=r.content_sha256,
        )
        for r in rows
    ]
    p = await plan(
        org,
        namespace,
        entries,
        asserters=SOURCE_ASSERTERS,
        aliases=DERIVE_ALIAS_REASONS,
        records=True,
    )
    await _write(p, records="current", recorded_only=True)


async def _retract(
    org: str, namespace: str, entries: Sequence[Entry], asserters: AsserterClass
) -> None:
    """Tombstone every live row of `asserters` and every alias `entries` own, a retired
    relation's too, then mark their records `retracted`. Its reads choose what is
    tombstoned, so they are decision reads."""
    with decision_reads():
        p = await plan(
            org,
            namespace,
            entries,
            asserters=asserters,
            aliases=ALL_ALIAS_REASONS,
            records=True,
            retract=True,
        )
    await _write(p, records="retracted")


def _entry_of(org: str, namespace: str, uri: str, row: DocumentRow | None, actor: str) -> Entry:
    """The owner at `uri` as its last stored row names it, so its record and tombstones
    go with the row's user; with no row, the bare owner."""
    if row is None:
        return Entry(ItemRef(org, namespace, uri, 0), Writer(actor=actor, source_class=""))
    return Entry(
        ItemRef(org, namespace, uri, row.revision, _source_key(row)),
        _writer(row, actor),
        content_sha256=row.content_sha256,
    )


def _source_key(row: DocumentRow) -> str:
    """The source key a row's items carry: a mirrored copy's source id, else its source
    name ('' for neither)."""
    return source_id(row.source_uri, row.tags) or _source_tag(row)


class _Scoped(Protocol):
    @property
    def namespace(self) -> str: ...


def _by_namespace[T: _Scoped](items: Iterable[T]) -> dict[str, list[T]]:
    """`items` by namespace, each in the order given."""
    out: dict[str, list[T]] = {}
    for i in items:
        out.setdefault(i.namespace, []).append(i)
    return out


async def _wave(org: str, ctxs: Sequence[WriteContext]) -> None:
    sourced: list[tuple[DocumentRow, str]] = []
    others: list[DocumentRow] = []
    gone: list[WriteContext] = []
    for c in ctxs:
        if c.row is None:
            gone.append(c)
        elif _sourced(c.row):
            sourced.append((c.row, c.actor))
        else:
            others.append(c.row)
    derived = await _derive(org, sourced)
    for ns, rows in _by_namespace(others).items():
        await unsourced(org, ns, rows)
    for ns, group in _by_namespace(gone).items():
        entries = [_entry_of(org, ns, c.source_uri, c.prior, c.actor) for c in group]
        await _retract(org, ns, entries, EVERY_ASSERTER)
    await _after_removal(org, derived)


async def on_wave(ctxs: Sequence[WriteContext]) -> None:
    """Derive the wave's stored source documents, give its other stored documents their
    lookup alias, retract its deleted documents, and last retract what a source removed
    while it derived wrote (`_after_removal`). While the gate reads closed only the
    deletions run, and only when a row may exist (`may_hold_rows`). Never raises: the
    documents are stored, and links come from stored text a later derive reads again."""
    if ctxs and not await links_open():
        gone = [c for c in ctxs if c.row is None]
        ctxs = gone if gone and await may_hold_rows() else []
    if not ctxs:
        return
    org = ctxs[0].org
    with query_tag("knowledge.links.derive"):
        try:
            await _wave(org, ctxs)
        except Exception as e:  # noqa: BLE001 — a stored document must not fail on its links; its record reads pending
            record_links_deferred(len(ctxs))
            log.warning(
                "links of %d documents in %s deferred: %s", len(ctxs), org, type(e).__name__
            )
            await _mark_pending(org, ctxs)


async def _mark_pending(org: str, ctxs: Sequence[WriteContext]) -> None:
    """A `pending` record for every document of a failed wave, so a repair finds it; a
    document no source wrote under source name ''. Best effort: its own failure is
    logged."""
    try:
        now_ns = time.time_ns()
        for ns, group in _by_namespace(ctxs).items():
            stored = await store.derivation_records(org, ns, [c.source_uri for c in group])
            rows = []
            for c in group:
                e = _entry_of(org, ns, c.source_uri, c.row or c.prior, c.actor)
                if c.row is not None and not _sourced(c.row):
                    e = replace(e, item=replace(e.item, source_name=""))
                at = passing(now_ns, r.version) if (r := stored.get(c.source_uri)) else now_ns
                rows.append(_record_row(e, WriteCounts(), "pending", at))
            await store.insert_derivations(rows)
    except Exception as e:  # noqa: BLE001 — the mark is best effort; the documents are stored and the next derive of each reads its text
        log.warning("links of documents in %s not marked pending: %s", org, type(e).__name__)


# ---- a source's removal, the sync's catch-up and a move ----


async def _home_of(src: KnowledgeSource) -> str:
    """Where the source's copies live: `home(src)`, or for a mirrored source whose row
    names no mirror its namespace's live mirror ('': none, so it holds no copy).
    ValueError, as `home` raises, for an access this build does not know."""
    if has_home(src) or src.access != MIRRORED_ACCESS:
        return home(src)[0]
    # Imported here: the mirrors module imports the sources handlers, which import this.
    from server.knowledge.app.mirrors import live_mirror

    return await live_mirror(src.org, src.namespace)


async def retract_source(src: KnowledgeSource) -> int:
    """Tombstone every live link of the source classes and every alias the source's items
    own, between marking their records `pending` and `retracted`
    (`store.retract_source_rows`), so a retry after a failure selects the items left and
    a second call writes nothing. 0 when no row may exist (`may_hold_rows`). The rows
    written; raises on a store error."""
    if not await may_hold_rows():
        return 0
    namespace = await _home_of(src)
    if not namespace:
        return 0
    source_key = src.source_id if src.access == MIRRORED_ACCESS else src.name
    with query_tag("knowledge.links.retract_source"):
        written = await store.retract_source_rows(
            src.org,
            namespace,
            source_key,
            SOURCE_ASSERTERS,
            actor=writer_actor(),
            now_ns=time.time_ns(),
        )
    if written:
        log.info("links of a removed source in %s retracted: %d rows", src.org, written)
    return written


async def retract_late(src: KnowledgeSource, *, share: float) -> int:
    """`retract_source` for a source retired while a wave may still write, inside a claim:
    cut at `share` of what is left of the claim's block (`rmt_carry.lease_end`), since its
    record read covers the whole namespace. A cut pass raises TimeoutError, which its
    caller handles as any store error, so the claim's block, and every step after the
    pass, outlives it; a statement it cut runs on to its claim's statement bound.
    Unbounded outside a claim."""
    end = rmt_carry.lease_end()
    if end is None:
        return await retract_source(src)
    async with asyncio.timeout((end - time.monotonic()) * share):
        return await retract_source(src)


async def behind(src: KnowledgeSource, copies: list[dict[str, str]]) -> None:
    """Mark each stored copy whose derivation record is missing, not `current` or at
    another revision (`links_behind` "1"), so the sync derives it again from its stored
    text. No mark before the gate, or when the records cannot be read (logged)."""
    if not copies or not await links_open():
        return
    try:
        namespace = await _home_of(src)
        records = await store.derivation_records(
            src.org, namespace, [c["source_uri"] for c in copies]
        )
    except Exception as e:  # noqa: BLE001 — unread records mark nothing; the next pass reads them again
        log.warning("derivation records of a source in %s unread: %s", src.org, type(e).__name__)
        return
    for c in copies:
        r = records.get(c["source_uri"])
        if r is None or r.state != "current" or str(r.revision) != c.get("revision"):
            c["links_behind"] = "1"


async def catch_up(src: KnowledgeSource, uris: Sequence[str], exhausted: Callable[[], bool]) -> int:
    """Derive the stored copies `uris` again from their stored text, in at most
    CATCH_UP_WAVES waves of WAVE_MAX: each wave takes its documents' claims without
    waiting, reads their heads under them, derives the live ones and retracts those whose
    head was deleted or is absent. A wave whose claims are busy is left for a later pass,
    and so is every copy past the turn's waves or once `exhausted()`. The copies derived.
    Re-raises `ClaimNested`, which a caller that already holds a claim gets: a
    programming error. Any other failure is logged, and a later pass marks the copies
    left behind again."""
    if not uris or not await links_open():
        return 0
    unique = list(dict.fromkeys(uris))[: WAVE_MAX * CATCH_UP_WAVES]
    derived = 0
    with query_tag("knowledge.links.catch_up"):
        try:
            if not (namespace := await _home_of(src)):
                return 0
            for wave in batched(unique, WAVE_MAX):
                if exhausted():
                    break
                derived += await _caught_up(src.org, namespace, list(wave))
        except ClaimNested:
            raise
        except Exception as e:  # noqa: BLE001 — a copy's links must not fail its sync; the next pass marks it behind again
            record_links_deferred(len(unique) - derived)
            log.warning("links of copies in %s deferred: %s", src.org, type(e).__name__)
    return derived


async def _caught_up(org: str, namespace: str, uris: list[str]) -> int:
    async with claim_sources(org, namespace, uris, wait_s=0) as held:
        if not held:
            return 0
        heads = await documents_store.get_many_by_uris(
            org, namespace, uris, include_superseded=True, own_write=True
        )
        live = {r.source_uri: r for r in heads if r.superseded_at is None}
        derived = await _derive(org, [(r, r.actor) for r in live.values() if _sourced(r)])
        if rows := [r for r in live.values() if not _sourced(r)]:
            await unsourced(org, namespace, rows)
        prior = {r.source_uri: r for r in heads}
        if gone := [u for u in uris if u not in live]:
            entries = [_entry_of(org, namespace, u, prior.get(u), SYNC_WORKER_ACTOR) for u in gone]
            await _retract(org, namespace, entries, EVERY_ASSERTER)
        await _after_removal(org, derived)
    return len(live)


async def carry_on_move(doc: DocumentRow, dst: DocumentRow, *, actor: str) -> None:
    """`doc`'s live links and aliases, written again as `dst`'s where it moved, at new
    versions with the same `asserted_at`: an explicit declarer's links survive a move.
    The tombstone of `doc` then retracts the old rows, so this runs whenever that
    retraction does (`may_hold_rows`): it copies only rows that exist. Never raises: the
    move is made, and a failure is logged."""
    if not await may_hold_rows():
        return
    try:
        with query_tag("knowledge.links.move"):
            await _carried(doc, dst, actor)
    except Exception as e:  # noqa: BLE001 — a made move must not fail on the links it carries
        log.warning("links of a moved document in %s not carried: %s", doc.org, type(e).__name__)


async def _carried(doc: DocumentRow, dst: DocumentRow, actor: str) -> None:
    uri, there_uri = doc.source_uri, dst.source_uri
    with sequential_reads():
        owned = (await store.live_owned(doc.org, doc.namespace, [uri])).get(uri, {})
        aliased = (await store.live_aliases(doc.org, doc.namespace, [uri])).get(uri, {})
        links = {k: r for k, r in owned.items() if not r.removed}
        aliases = {k: r for k, r in aliased.items() if not r.removed}
        # where it went: read only to pass the versions of the keys it carries
        there = (
            (await store.live_owned(dst.org, dst.namespace, [there_uri])).get(there_uri, {})
            if links
            else {}
        )
        their = (
            (await store.live_aliases(dst.org, dst.namespace, [there_uri])).get(there_uri, {})
            if aliases
            else {}
        )
    now_ns = time.time_ns()

    def moved(row: LiveRow | LiveAlias, past: LiveRow | LiveAlias | None) -> dict[str, Any]:
        version = passing(now_ns, max(row.version, past.version if past is not None else 0))
        out = row._replace(actor=actor, version=version)
        return store.owned_row(dst.org, dst.namespace, there_uri, out)

    link_rows = [moved(r, there.get(k)) for k, r in links.items()]
    alias_rows = [moved(r, their.get(k)) for k, r in aliases.items()]
    for rows, insert in ((link_rows, store.insert_links), (alias_rows, store.insert_aliases)):
        for statement in statements(
            [(rows, [])], rows_max=STATEMENT_ROWS_MAX, bytes_max=STATEMENT_BYTES_MAX
        ):
            await insert(statement)
