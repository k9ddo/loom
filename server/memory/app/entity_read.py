"""The entity records' read API: resolve entity addresses to records, describe one
record, and list the records joined to one by a verified key
(docs/architecture/entity-identity.md#resolving-an-entity-address).

Every read binds only the namespaces of the address's kind that the caller may read
(`authz.row_reach`, viewer): a record or alias row outside them is never read or counted,
and one whose grant cannot be verified is left out and noted
(`identity: entity_reach_unverified`). A record that cannot be read answers as missing.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal

from server.auth.authz import row_reach
from server.identity.app.namespace_ontology import kind_namespaces
from server.knowledge.app.entity_link_reads import entity_alias_rows
from server.knowledge.domain.addresses import EntityRef, canonical, key
from server.knowledge.domain.item_links import AliasReason
from server.memory.domain.entity_kinds import EntityRecord, parse_address
from server.memory.store import entity_records as store
from server.observability import degradations
from server.operations.base import Role
from server.settings import settings

MAX_ADDRESSES: Final = 500  # not a setting: one resolve call's addresses; callers batch
JOINED_MAX: Final = 8  # not a setting: the records one record lists as joined

Outcome = Literal["exact", "verified", "suggested", "tied", "unresolved"]


@dataclass(frozen=True)
class Resolution:
    # canonical record addresses
    targets: tuple[str, ...]
    strength: Literal["strong", "lead"] | None
    outcome: Outcome
    rule: str | None = None


UNRESOLVED: Final = Resolution((), None, "unresolved")


@dataclass(frozen=True)
class RecordView:
    """One record as a fetch serves it (not `models_entity.EntityView`, the name
    cluster's view)."""

    address: str
    kind: str
    key: str
    namespace: str
    names: tuple[str, ...]
    partition: str
    attributes: Mapping[str, str]
    state: str
    retired_at: datetime | None
    origin: str
    joined: tuple[str, ...]


async def _readable(org: str, namespaces: Iterable[str]) -> list[str]:
    """The namespaces among `namespaces` the caller may read, by name. One whose grant
    could not be verified is left out and noted, naming no namespace."""
    names = sorted(set(namespaces))
    allowed = await asyncio.gather(*(row_reach(org, ns, Role.VIEWER) for ns in names))
    if None in allowed:
        degradations.partial("identity", "entity_reach_unverified")
    return [ns for ns, ok in zip(names, allowed, strict=True) if ok]


async def _kind_readable(org: str, kinds: Iterable[str]) -> dict[str, list[str]]:
    """kind -> the readable namespaces that hold the kind."""
    kinds = sorted(set(kinds))
    held = await asyncio.gather(*(kind_namespaces(org, k) for k in kinds))
    readable = set(await _readable(org, {ns for names in held for ns in names}))
    return {k: [ns for ns in names if ns in readable] for k, names in zip(kinds, held, strict=True)}


def _parsed(addresses: Iterable[str]) -> dict[str, EntityRef]:
    return {a: ref for a in addresses if (ref := parse_address(a)) is not None}


async def _records(
    org: str, refs: Iterable[tuple[str, str, str]]
) -> dict[tuple[str, str], list[EntityRecord]]:
    """(kind, key) -> the served records of `refs`, one per namespace."""
    found = await store.by_keys(
        org, sorted(set(refs)), history_days=settings.knowledge_entity_catalog_history_days
    )
    out: dict[tuple[str, str], list[EntityRecord]] = defaultdict(list)
    for r in found:
        out[(r.kind, r.key)].append(r)
    return out


async def resolve(org: str, addresses: Sequence[str]) -> dict[str, Resolution]:
    """Each entity address among `addresses` resolved to the records it names: by its
    own key or a record's declared alias (`exact`), or by a record's lookup alias, the
    address of one of its verified match values (`verified`); several records are each a
    lead (`tied`), none `unresolved`. Another address is absent from the answer.
    ValueError past MAX_ADDRESSES."""
    if len(addresses) > MAX_ADDRESSES:
        raise ValueError(f"resolve takes at most {MAX_ADDRESSES} addresses")
    parsed = _parsed(addresses)
    if not parsed:
        return {}
    readable = await _kind_readable(org, (ref.kind for ref in parsed.values()))
    namespaces = sorted({ns for names in readable.values() for ns in names})
    by_key: dict[int, list[str]] = defaultdict(list)
    for a in parsed:
        by_key[key(org, a)].append(a)
    aliases = await entity_alias_rows(org, list(by_key), namespaces)
    # address -> {(namespace, target ref): exact?}
    wanted: dict[str, dict[tuple[str, EntityRef], bool]] = defaultdict(dict)
    for a, ref in parsed.items():
        for ns in readable[ref.kind]:
            wanted[a][(ns, ref)] = True
    for row in aliases:
        target = parse_address(row.canonical_address)
        if target is None or row.namespace not in readable.get(target.kind, ()):
            continue
        exact = row.reason != AliasReason.LOOKUP_FORM
        spot = (row.namespace, target)
        for a in by_key.get(row.alias_key, ()):
            if canonical(a) == row.alias_address:  # not another address of the same key
                wanted[a][spot] = wanted[a].get(spot, False) or exact
    held = await _records(
        org, ((ns, t.kind, t.key) for spots in wanted.values() for ns, t in spots)
    )
    out: dict[str, Resolution] = {}
    for a in parsed:
        # target address -> whether a key or a declared alias reached it
        targets: dict[str, bool] = {}
        for (ns, t), exact in wanted[a].items():
            for r in held.get((t.kind, t.key), ()):
                if r.namespace == ns:
                    targets[r.address] = targets.get(r.address, False) or exact
        out[a] = _outcome(targets)
    return out


def _outcome(targets: Mapping[str, bool]) -> Resolution:
    if not targets:
        return UNRESOLVED
    if len(targets) > 1:
        return Resolution(tuple(sorted(targets)), "lead", "tied")
    [(address, exact)] = targets.items()
    return Resolution((address,), "strong", "exact" if exact else "verified")


async def describe(org: str, address: str, *, namespace: str | None = None) -> RecordView | None:
    """The record at `address` the caller may read: the one in `namespace` when given,
    else the one last changed among the namespaces of its kind. None when there is none
    or it cannot be read, which the caller answers as missing."""
    ref = parse_address(address)
    if ref is None:
        return None
    held = [ns for ns in await kind_namespaces(org, ref.kind) if namespace in (None, ns)]
    refs = [(ns, ref.kind, ref.key) for ns in await _readable(org, held)]
    found = (await _records(org, refs)).get((ref.kind, ref.key))
    if not found:
        return None
    r = max(found, key=lambda r: (r.last_seen, r.namespace))
    joined = await _joined(org, [r])
    return RecordView(
        address=r.address,
        kind=r.kind,
        key=r.key,
        namespace=r.namespace,
        names=r.names,
        partition=r.partition,
        attributes=r.attributes,
        state=r.state,
        retired_at=r.retired_at,
        origin=r.origin,
        joined=joined.get((r.namespace, r.key), ()),
    )


async def _joined(
    org: str, records: Sequence[EntityRecord]
) -> dict[tuple[str, str], tuple[str, ...]]:
    """(namespace, key) of each of `records` -> the addresses of the other records of its
    namespace and kind that hold one of its match keys, at most JOINED_MAX: one read per
    namespace and kind. The caller read the records, so their namespaces are readable."""
    groups: dict[tuple[str, str], list[EntityRecord]] = defaultdict(list)
    for r in records:
        if r.match_keys:
            groups[(r.namespace, r.kind)].append(r)
    out: dict[tuple[str, str], tuple[str, ...]] = {}
    for (ns, kind), group in groups.items():
        holders = await store.by_match_keys(
            org,
            [ns],
            kind,
            sorted({m for r in group for m in r.match_keys}),
            history_days=settings.knowledge_entity_catalog_history_days,
            limit=(JOINED_MAX + 1) * len(group),
        )
        for r in group:
            mine = set(r.match_keys)
            others = {
                h.address for h in holders if h.key != r.key and mine.intersection(h.match_keys)
            }
            out[(ns, r.key)] = tuple(sorted(others)[:JOINED_MAX])
    return out


async def joined(org: str, addresses: Sequence[str]) -> dict[str, list[str]]:
    """Per entity address, the records joined to the records it names by a verified
    key: the other records of the same namespace and kind holding one of its match keys.
    One hop only; an address with no readable record maps to []."""
    if len(addresses) > MAX_ADDRESSES:
        raise ValueError(f"joined takes at most {MAX_ADDRESSES} addresses")
    parsed = _parsed(addresses)
    if not parsed:
        return {}
    readable = await _kind_readable(org, (ref.kind for ref in parsed.values()))
    held = await _records(
        org,
        ((ns, ref.kind, ref.key) for ref in parsed.values() for ns in readable[ref.kind]),
    )
    links = await _joined(org, [r for found in held.values() for r in found])
    return {
        a: sorted(
            {
                j
                for r in held.get((ref.kind, ref.key), ())
                for j in links.get((r.namespace, r.key), ())
            }
        )
        for a, ref in parsed.items()
    }
