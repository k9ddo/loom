"""Links between items as values: what an assertion holds, the item that owns it, the
identity of the writer, and the asserter grammar that names who stated a link
(docs/architecture/links.md#tables-and-keys).

A link is an owned, typed assertion `(relation, from, to, basis, authority, asserter)`
of one item, the owner. Each row carries the owner (`ItemRef`) and the identity of the
writer (`Writer`). An asserter names one rule of one source, or one declarer:

| Asserter                                  | Who states it                             |
| ----------------------------------------- | ----------------------------------------- |
| `field:<metadata field>`                  | a declared field of the item              |
| `stated:text`                             | an address written in the item's text     |
| `extractor:<source key>/<id>@<version>`   | a source's reference extractor            |
| `block:<source key>/<block id>@<version>` | a source's machine block                  |
| `board:<id>`                              | a board the item is on                    |
| `person:<folded principal>`               | a person                                  |
| `agent:<actor>`                           | an agent                                  |

The source key is the source's name for a namespace source and its id for a mirrored
one, so `(owner namespace, asserter)` names one rule version of one source.

The table names, their keys and the end-row fragments (`END_AS_LINK`, `END_KEY_IN`) are
here, not in the store, so the erasure's store layer, which may import another plane's
domain layer only, shares them.

Pure: no I/O.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Final, Literal, NamedTuple

from server.core.datetimes import to_naive_utc
from server.knowledge.domain.addresses import canonical, key
from server.knowledge.domain.screen import strip_link_signature
from server.memory.domain.trust import fold_principal

# schemas/migrations/317_item_links.sql: the tables.
LINK_STORE_MIGRATION: Final = 317
# schemas/migrations/319_item_link_writers.sql: every link, alias and derivation-record
# write waits until every live replica runs it, so no replica that cannot alias or
# retract what it stores still serves.
LINK_WRITE_MIGRATION: Final = 319
# Not settings: the rows and estimated bytes of one link or alias insert, far under the
# server's min_insert_block_size_rows and _bytes, so one statement is one part and one
# block of its view: an item's new versions and tombstones land together or not at all.
STATEMENT_ROWS_MAX: Final = 100_000
STATEMENT_BYTES_MAX: Final = 64 * 1024 * 1024
# What a row adds to the estimate beside its strings: its numbers, times and enums.
_ROW_FIXED_BYTES: Final = 96
ASSERTER_CHARS_MAX: Final = 256  # not a setting: the stored asserter bound
LINK_TABLE: Final = "loom.item_links"
ENDS_TABLE: Final = "loom.item_link_ends"
ALIAS_TABLE: Final = "loom.address_aliases"
ALIAS_OWNERS_TABLE: Final = "loom.address_alias_owners"
DERIVATION_TABLE: Final = "loom.item_derivations"
FACET_TABLE: Final = "loom.document_facets"
FACET_ITEMS_TABLE: Final = "loom.document_facet_items"
AUDIT_TABLE: Final = "loom.link_audit_labels"
STATED_ASSERTER: Final = "stated:text"
_CONTROL: Final = re.compile(r"[\x00-\x1f\x7f]")
# An asserter entry that ends in one of these owns every asserter it starts.
_PREFIX_ENDS: Final = (":", "/", "@")
_SOURCE_KINDS: Final = frozenset({"field", "stated", "extractor", "block", "board"})


@dataclass(frozen=True, slots=True)
class TableKey:
    """The columns after org that make one row per key of a table (every version of a
    key shares them), with their types as a bound list of keys takes them."""

    columns: tuple[str, ...]
    types: tuple[str, ...]

    @property
    def sql(self) -> str:
        """The key as a tuple expression."""
        return f"({', '.join(self.columns)})"

    @property
    def array_type(self) -> str:
        """The type of a bound list of keys."""
        return f"Array(Tuple({', '.join(self.types)}))"

    def typed(self, value: Sequence[Any]) -> tuple[Any, ...]:
        """A key as read, typed as it is bound: a JSON reader answers a UInt64 as text."""
        return tuple(
            int(v) if t.startswith("UInt") else str(v)
            for v, t in zip(value, self.types, strict=True)
        )


_S = "String"
LINK_KEY: Final = TableKey(
    ("namespace", "owner_uri", "asserter", "relation", "to_key", "from_key"),
    (_S, _S, _S, _S, "UInt64", "UInt64"),
)
# address_aliases' key, which address_alias_owners holds in another order.
ALIAS_KEY: Final = TableKey(
    ("alias_key", "namespace", "canonical_address", "owner_uri"), ("UInt64", _S, _S, _S)
)
# document_facets' key, which document_facet_items holds in another order.
FACET_KEY: Final = TableKey(("namespace", "field", "value", "source_uri"), (_S, _S, _S, _S))
DERIVATION_KEY: Final = TableKey(("namespace", "source_uri"), (_S, _S))
AUDIT_KEY: Final = TableKey(
    ("namespace", "source_name", "extractor_id", "extractor_version", "sample_id"),
    (_S, _S, _S, "UInt32", _S),
)
# LINK_KEY read off an end row: an out row's end is the link's from-end. The erasure's
# user step and the purge below a floor both bind it.
END_AS_LINK: Final = (
    "(namespace, owner_uri, asserter, relation, "
    "if(direction = 'out', other_key, end_key), if(direction = 'out', end_key, other_key))"
)
# The end rows' sort key starts with end_key, so a statement on the end rows of some links
# binds their address keys too (`link_ends`), beside END_AS_LINK: what prunes its read.
END_KEY_IN: Final = "end_key IN {ends:Array(UInt64)}"
_END_KEYS_AT: Final = (LINK_KEY.columns.index("to_key"), LINK_KEY.columns.index("from_key"))


class Basis(StrEnum):
    """How a link was stated."""

    DECLARED = "declared"
    STATED = "stated"
    INFERRED = "inferred"
    DECIDED = "decided"


class Authority(StrEnum):
    """How far a link is trusted."""

    STRONG = "strong"
    LEAD = "lead"


class AliasReason(StrEnum):
    """Why an alias names an item."""

    MOVED = "moved"
    LOOKUP_FORM = "lookup_form"
    EXTERNAL_KEY = "external_key"


AsserterKind = Literal["source", "person", "agent"]
# The asserter entries a writer owns: one entry, or several (`owns`).
AsserterClass = str | tuple[str, ...]


@dataclass(frozen=True, slots=True)
class LinkAssertion:
    """One link an owner states. Both addresses are canonical (`addresses.canonical`):
    the row builder refuses another form. `ceiling` "lead" keeps the link a lead whatever
    its relation's authority class; it is not stored."""

    relation: str
    from_address: str
    to_address: str
    basis: Basis
    authority: Authority
    asserter: str
    attributes: Mapping[str, str] = field(default_factory=dict, hash=False)
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    authority_rule: str = ""
    ceiling: Literal["", "lead"] = ""


@dataclass(frozen=True, slots=True)
class ItemRef:
    """The item a write is for, its owner; the identity is the `Writer`'s."""

    org: str
    namespace: str
    # the stored address, a mirrored copy's suffix kept; '' for a source-level alias
    owner_uri: str
    revision: int
    # the source key: the source's name, or its id when mirrored; '' for a pushed item
    source_name: str = ""
    # the namespace whose registry and profile govern the item; '' = `namespace`
    registry_namespace: str = ""


@dataclass(frozen=True, slots=True)
class Writer:
    """The identity tuple every written row carries, with `actor` from
    `provenance.writer_actor()` (or the worker's) and `source_class` from
    `provenance.source_class_for(...)`. A derivation record stores no `source_class`:
    `loom.item_derivations` has no such column, so its row keeps the identity tuple and
    `actor` only."""

    actor: str
    source_class: str
    agent: str = "-"
    user_id: str = "-"
    session_id: str = "-"


@dataclass(frozen=True, slots=True)
class DerivationCounts:
    """What one derivation of an item wrote and dropped, as its record stores it."""

    links_written: int = 0
    links_retracted: int = 0
    links_invalid: int = 0
    links_refused: int = 0
    links_capped: int = 0
    matches_dropped: int = 0
    facets_written: int = 0
    facets_dropped: int = 0
    counts: Mapping[str, int] = field(default_factory=dict, hash=False)


def owns(asserter: str, cls: AsserterClass) -> bool:
    """Whether a writer whose class is `cls` owns `asserter`. An entry ending in `:`, `/`
    or `@` owns every asserter it starts; any other entry owns exactly that asserter, so
    `board:o/7` never owns `board:o/70` and `person:alice` never `person:alice2`. The
    same rule in SQL: arrayExists(p -> if(match(p, '[:/@]$'), startsWith(asserter, p),
    asserter = p), {prefixes:Array(String)})."""
    entries = (cls,) if isinstance(cls, str) else cls
    return any(
        asserter.startswith(e) if e.endswith(_PREFIX_ENDS) else asserter == e for e in entries
    )


def link_ends(keys: Iterable[Sequence[Any]]) -> list[int]:
    """The address keys at both ends of each link key (LINK_KEY) of `keys`, which
    END_KEY_IN binds."""
    return sorted({k[i] for k in keys for i in _END_KEYS_AT})


def _asserter(kind: str, *parts: str, exact: bool = False) -> str:
    """`<kind>:` and the joined `parts`. ValueError for an empty part, a control
    character or a result over ASSERTER_CHARS_MAX; with `exact`, also for one ending in
    `:`, `/` or `@`, which `owns` would read as a prefix of other asserters."""
    if not all(parts) or any(_CONTROL.search(p) for p in parts):
        raise ValueError("asserter_invalid")
    out = f"{kind}:{''.join(parts)}"
    if len(out) > ASSERTER_CHARS_MAX or (exact and out.endswith(_PREFIX_ENDS)):
        raise ValueError("asserter_invalid")
    return out


def field_asserter(name: str) -> str:
    """`field:<name>`: a link a declared metadata field states."""
    return _asserter("field", name)


def extractor_asserter(source_key: str, extractor_id: str, version: int) -> str:
    """`extractor:<source key>/<id>@<version>`: a source's reference extractor."""
    return _asserter("extractor", source_key, "/", extractor_id, "@", str(version))


def block_asserter(source_key: str, block_id: str, version: int) -> str:
    """`block:<source key>/<id>@<version>`: a source's machine block."""
    return _asserter("block", source_key, "/", block_id, "@", str(version))


def board_asserter(board_id: str) -> str:
    """`board:<id>`; a closing `/` is kept, which makes the asserter a class of one
    board's rows under `owns`."""
    return _asserter("board", board_id)


def person_asserter(actor: str) -> str:
    """`person:<folded principal>`: an assertion a person made, under any spelling."""
    return _asserter("person", fold_principal(actor), exact=True)


def agent_asserter(actor: str) -> str:
    """`agent:<actor>`: an assertion an agent made."""
    return _asserter("agent", actor, exact=True)


def asserter_kind(asserter: str) -> AsserterKind:
    """Who stands behind an asserter: a source's rule (`field`, `stated`, `extractor`,
    `block`, `board`), a person or an agent. ValueError for an unknown prefix, so a row no
    class owns is never diffed."""
    prefix, sep, _ = asserter.partition(":")
    if sep and prefix in _SOURCE_KINDS:
        return "source"
    if sep and prefix == "person":
        return "person"
    if sep and prefix == "agent":
        return "agent"
    raise ValueError("asserter_invalid")


# ---- writing an owner's links ----

# The alias reasons a derive owns on an item; a `moved` alias is the move writer's.
DERIVE_ALIAS_REASONS: Final = frozenset({AliasReason.LOOKUP_FORM, AliasReason.EXTERNAL_KEY})
# Every alias reason: what a retraction owns.
ALL_ALIAS_REASONS: Final = frozenset(AliasReason)
# Why an assertion was refused by the relation registry, and why it was invalid: each is
# counted on the owner's derivation record and the source's sync state, never stored.
REFUSALS: Final = frozenset({"relation_unknown", "relation_retired", "endpoint_type", "self_link"})
INVALIDS: Final = frozenset(
    {
        "address_invalid",
        "asserter_invalid",
        "attribute_missing",
        "attribute_type",
        "attribute_unknown",
        "validity",
    }
)
# The open validity and the "not removed" time, as a DateTime64 column's zero reads.
EPOCH: Final = datetime(1970, 1, 1)
_WEB: Final = re.compile(r"(?i)https?://")

# One owned key of `address_alias_owners` after (org, namespace, owner_uri).
AliasKey = tuple[int, str]  # (alias_key, canonical_address)


class OwnedKey(NamedTuple):
    """One owned key of `item_links` after (org, namespace, owner_uri)."""

    asserter: str
    relation: str
    to_key: int
    from_key: int


def stored_address(raw: str) -> tuple[str, bool]:
    """The address a link end or an alias stores and keys, and whether it lost a
    signature: a web address first loses the query parameters that sign it
    (`screen.strip_link_signature`), then every address takes its canonical form.
    ValueError as `canonical` raises."""
    a = raw.strip()
    if _WEB.match(a):
        stripped = strip_link_signature(a)
        return canonical(stripped), stripped != a
    return canonical(a), False


def owned_key(a: LinkAssertion, org: str) -> OwnedKey:
    """The key `a` is stored under for its owner."""
    return OwnedKey(a.asserter, a.relation, key(org, a.to_address), key(org, a.from_address))


class LiveRow(NamedTuple):
    """The newest version of one owned key of `item_links`, a tombstone too: its columns
    after (org, namespace, owner_uri), times naive UTC."""

    asserter: str
    relation: str
    from_address: str
    to_address: str
    from_key: int
    to_key: int
    basis: str
    authority: str
    authority_rule: str
    attributes: Mapping[str, str]
    valid_from: datetime
    valid_to: datetime
    asserted_revision: int
    asserted_at: datetime
    removed: int
    removed_at: datetime
    agent: str
    user_id: str
    session_id: str
    actor: str
    source_class: str
    version: int

    @property
    def key(self) -> OwnedKey:
        return OwnedKey(self.asserter, self.relation, self.to_key, self.from_key)


class LiveAlias(NamedTuple):
    """The newest version of one alias an owner asserts, a tombstone too: its columns
    after (org, namespace, owner_uri), times naive UTC."""

    alias_key: int
    canonical_address: str
    alias_address: str
    reason: str
    source_name: str
    asserted_revision: int
    asserted_at: datetime
    removed: int
    removed_at: datetime
    agent: str
    user_id: str
    session_id: str
    actor: str
    source_class: str
    version: int

    @property
    def key(self) -> AliasKey:
        return (self.alias_key, self.canonical_address)


@dataclass(frozen=True, slots=True)
class AliasAssertion:
    """One alias an owner states: `alias_address` names the item at `canonical_address`.
    Both are canonical; the alias address is stored without signature parameters."""

    alias_address: str
    canonical_address: str
    reason: AliasReason


@dataclass(frozen=True, slots=True)
class LinkWrite:
    """A new version of one wanted link under its owned key, at a version past the live
    row it replaces."""

    key: OwnedKey
    assertion: LinkAssertion
    asserted_at: datetime
    version: int

    @property
    def ends(self) -> tuple[int, int]:
        """The keys of its (from, to) addresses."""
        return self.key.from_key, self.key.to_key


@dataclass(frozen=True, slots=True)
class AliasWrite:
    """A new version of one wanted alias."""

    assertion: AliasAssertion
    asserted_at: datetime
    version: int


@dataclass(frozen=True, slots=True)
class LinkDiff:
    """What replaces an owner's live links of one asserter class by the wanted ones: new
    versions, and tombstones that copy the live rows (both addresses and keys, so the
    view removes both end rows)."""

    inserts: tuple[LinkWrite, ...] = ()
    tombstones: tuple[LiveRow, ...] = ()


@dataclass(frozen=True, slots=True)
class AliasDiff:
    """`LinkDiff` for an owner's aliases of some reasons."""

    inserts: tuple[AliasWrite, ...] = ()
    tombstones: tuple[LiveAlias, ...] = ()


def passing(now_ns: int, version: int) -> int:
    """A version that passes `version` under clock skew, and past a tombstone a source's
    retraction wrote at `greatest(version + 1, now)`."""
    return max(now_ns, version + 1)


def instant(t: datetime | None) -> datetime:
    """A time as a DateTime64(3, 'UTC') column holds it, naive; the open bound for None."""
    if t is None:
        return EPOCH
    t = to_naive_utc(t)
    return t.replace(microsecond=t.microsecond // 1000 * 1000)


def _identity(w: Writer) -> tuple[str, ...]:
    return (w.agent, w.user_id, w.session_id, w.actor, w.source_class)


def _link_payload(a: LinkAssertion, w: Writer) -> tuple[Any, ...]:
    """What makes a rewrite: the addresses, basis, authority and its rule, the attributes,
    the validity and the writer's identity; never the revision or the version."""
    return (
        a.from_address,
        a.to_address,
        str(a.basis),
        str(a.authority),
        a.authority_rule,
        tuple(sorted(a.attributes.items())),
        instant(a.valid_from),
        instant(a.valid_to),
        *_identity(w),
    )


def _live_link_payload(r: LiveRow) -> tuple[Any, ...]:
    return (
        r.from_address,
        r.to_address,
        r.basis,
        r.authority,
        r.authority_rule,
        tuple(sorted(r.attributes.items())),
        instant(r.valid_from),
        instant(r.valid_to),
        r.agent,
        r.user_id,
        r.session_id,
        r.actor,
        r.source_class,
    )


def _tombstone(row: LiveRow, *, actor: str, now: datetime, now_ns: int) -> LiveRow:
    """A tombstone of a live row: its addresses, keys and owner identity kept, so the
    erasure of the asserting user still finds it; `actor` the remover."""
    return row._replace(
        removed=1, removed_at=now, actor=actor, version=passing(now_ns, row.version)
    )


def diff(
    live: Mapping[OwnedKey, LiveRow],
    wanted: Mapping[OwnedKey, LinkAssertion],
    *,
    writer: Writer,
    asserters: AsserterClass,
    retired: frozenset[str],
    rewrite: bool,
    now: datetime,
    now_ns: int,
) -> LinkDiff:
    """Replace the live links of `asserters` with `wanted` (each of `asserters`, by its
    owned key, `owned_key`). A key not live, or live as a tombstone, is inserted at
    `now`; a live key whose payload differs is rewritten, keeping its `asserted_at`; an
    equal one writes nothing; a live key not wanted is tombstoned, unless its relation is
    `retired`: only a retraction removes those. Every version over a key read is past it
    (`passing`). `rewrite` (the owner's record is pending: its last write may have
    stopped between statements) rewrites every wanted key and sends every owned tombstone
    read again, so the end rows a failed view block lost are written."""
    inserts: list[LinkWrite] = []
    for k, a in wanted.items():
        row = live.get(k)
        if row is None:
            inserts.append(LinkWrite(k, a, now, now_ns))
        elif row.removed:
            inserts.append(LinkWrite(k, a, now, passing(now_ns, row.version)))
        elif rewrite or _live_link_payload(row) != _link_payload(a, writer):
            inserts.append(LinkWrite(k, a, row.asserted_at, passing(now_ns, row.version)))
    tombstones: list[LiveRow] = []
    for k, row in live.items():
        if k in wanted or not owns(row.asserter, asserters):
            continue
        if row.removed:
            if rewrite:
                tombstones.append(row._replace(version=passing(now_ns, row.version)))
        elif row.relation not in retired:
            tombstones.append(_tombstone(row, actor=writer.actor, now=now, now_ns=now_ns))
    return LinkDiff(tuple(inserts), tuple(tombstones))


def alias_diff(
    live: Mapping[AliasKey, LiveAlias],
    wanted: Sequence[AliasAssertion],
    *,
    org: str,
    item: ItemRef,
    writer: Writer,
    reasons: frozenset[str],
    rewrite: bool,
    now: datetime,
    now_ns: int,
) -> AliasDiff:
    """`diff` for an owner's aliases of `reasons`. A wanted alias whose key is live under
    a reason the writer does not own is left to its writer. No tombstone is sent again:
    the owner-keyed table this reads is the view's target, where a tombstone whose block
    was lost still reads live, so it is tombstoned again."""
    inserts: list[AliasWrite] = []
    wanted_keys: set[AliasKey] = set()
    for a in wanted:
        k = (key(org, a.alias_address), a.canonical_address)
        wanted_keys.add(k)
        row = live.get(k)
        if row is None:
            inserts.append(AliasWrite(a, now, now_ns))
        elif row.removed:
            inserts.append(AliasWrite(a, now, passing(now_ns, row.version)))
        elif row.reason in reasons and (
            rewrite or _live_alias_payload(row) != _alias_payload(a, item, writer)
        ):
            inserts.append(AliasWrite(a, row.asserted_at, passing(now_ns, row.version)))
    tombstones = [
        _alias_tombstone(row, actor=writer.actor, now=now, now_ns=now_ns)
        for k, row in live.items()
        if k not in wanted_keys and not row.removed and row.reason in reasons
    ]
    return AliasDiff(tuple(inserts), tuple(tombstones))


def _alias_payload(a: AliasAssertion, item: ItemRef, w: Writer) -> tuple[str, ...]:
    return (a.alias_address, str(a.reason), item.source_name, *_identity(w))


def _live_alias_payload(r: LiveAlias) -> tuple[str, ...]:
    return (
        r.alias_address,
        r.reason,
        r.source_name,
        r.agent,
        r.user_id,
        r.session_id,
        r.actor,
        r.source_class,
    )


def _alias_tombstone(row: LiveAlias, *, actor: str, now: datetime, now_ns: int) -> LiveAlias:
    return row._replace(
        removed=1, removed_at=now, actor=actor, version=passing(now_ns, row.version)
    )


def cap(
    wanted: Mapping[OwnedKey, LinkAssertion], limit: int
) -> tuple[dict[OwnedKey, LinkAssertion], int]:
    """At most `limit` of `wanted`: the strong links before the leads, each in the order
    given (the contributors' order), and how many were cut."""
    ranked = sorted(wanted.items(), key=lambda ka: ka[1].authority != Authority.STRONG)
    room = max(0, limit)
    return dict(ranked[:room]), max(0, len(ranked) - room)


def _row_bytes(row: Mapping[str, Any]) -> int:
    """A row's estimated insert size: its strings and map entries, and a fixed width."""
    size = _ROW_FIXED_BYTES
    for v in row.values():
        if isinstance(v, str):
            size += len(v)
        elif isinstance(v, Mapping):
            size += sum(len(k) + len(x) for k, x in v.items())
    return size


def statements[R: Mapping[str, Any]](
    per_item: Iterable[tuple[Sequence[R], Sequence[R]]], *, rows_max: int, bytes_max: int
) -> list[list[R]]:
    """The inserts that carry each item's (new versions, tombstones), whole items packed
    in order, each item's new versions before its tombstones, so a reader sees its old
    set or its new one and a failure leaves more links, never fewer. A statement starts
    before an item that would pass either bound; an item past a bound alone is one
    statement, never split."""
    out: list[list[R]] = []
    rows: list[R] = []
    size = 0
    for inserts, tombstones in per_item:
        item = [*inserts, *tombstones]
        if not item:
            continue
        added = sum(_row_bytes(r) for r in item)
        if rows and (len(rows) + len(item) > rows_max or size + added > bytes_max):
            out.append(rows)
            rows, size = [], 0
        rows += item
        size += added
    if rows:
        out.append(rows)
    return out


@dataclass(frozen=True, slots=True)
class WriteCounts:
    """What one write of an owner's links did: the rows written and tombstoned, the
    assertions refused as invalid (attribute, address, validity) and by the registry by
    reason, those past the per-item cap, and every reason counted (the invalid ones, a
    signature stripped, a contributor's drops)."""

    written: int = 0
    retracted: int = 0
    invalid: int = 0
    refused: Mapping[str, int] = field(default_factory=dict)
    capped: int = 0
    reasons: Mapping[str, int] = field(default_factory=dict)

    @classmethod
    def of(
        cls, reasons: Mapping[str, int], *, written: int, retracted: int, capped: int
    ) -> WriteCounts:
        """The counts of a write that counted `reasons`."""
        return cls(
            written=written,
            retracted=retracted,
            invalid=sum(n for r, n in reasons.items() if r in INVALIDS),
            refused={r: n for r, n in reasons.items() if r in REFUSALS},
            capped=capped,
            reasons=dict(reasons),
        )

    def derivation(self) -> DerivationCounts:
        """The counts as a derivation record stores them."""
        return DerivationCounts(
            links_written=self.written,
            links_retracted=self.retracted,
            links_invalid=self.invalid,
            links_refused=sum(self.refused.values()),
            links_capped=self.capped,
            counts=self.reasons,
        )


@dataclass
class LinkTally:
    """One sync turn's sum of its writes' counts, as the source's sync state records it."""

    written: int = 0
    retracted: int = 0
    invalid: int = 0
    capped: int = 0
    refused: Counter[str] = field(default_factory=Counter)

    def add(self, c: WriteCounts) -> None:
        self.written += c.written
        self.retracted += c.retracted
        self.invalid += c.invalid
        self.capped += c.capped
        self.refused.update(c.refused)

    def detail(self) -> dict[str, Any]:
        return {
            "links_written": self.written,
            "links_retracted": self.retracted,
            "links_invalid": self.invalid,
            "links_capped": self.capped,
            "links_refused": dict(self.refused),
        }


@dataclass(frozen=True, slots=True)
class DeriveInput:
    """What a contributor reads of a stored item: its stored row, never a fetch."""

    item: ItemRef
    owner_address: str  # canonical(owner_uri)
    title: str
    text: str
    tags: tuple[str, ...]
    metadata: Mapping[str, Any]
    profile: Any  # the source's profile; None while no profile is stored
    writer_is_sync: bool


@dataclass(frozen=True, slots=True)
class Contribution:
    """What a contributor asserts for one item, and what it dropped before asserting, by
    reason."""

    links: tuple[LinkAssertion, ...] = ()
    aliases: tuple[AliasAssertion, ...] = ()
    counts: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Contributor:
    """One writer of a derive: its digest class, the asserter prefixes it writes, and the
    pure step that reads an item. A derive owns only its contributors' prefixes, so a
    build never tombstones rows another build's contributors wrote."""

    cls: str
    asserters: tuple[str, ...]
    run: Callable[[DeriveInput], Contribution]
