"""Copies among a search's hits: which hits are one passage at several addresses
(`fold`), and the first hit of each document (`collapse_per_document`). A link is
compared as `canonical_link` writes it, by these rules and by the search that drops a
tracker record a document hit already names.

No I/O. The renderer builds the items from hits the caller reads, so a copy the caller
cannot read is never an item: it is neither folded nor counted.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from urllib.parse import urlsplit

from server.core.evidence import Authority, FoldReason

# A served document: (namespace, source_uri).
Document = tuple[str, str]

# How far a source's grade lets readers rely on it, the highest first kept.
AUTHORITY_RANK: Mapping[Authority, int] = MappingProxyType(
    {"primary": 3, "authoritative": 2, "corroborating": 1, "unrated": 0}
)


@dataclass(frozen=True, slots=True)
class FoldItem:
    position: int  # the hit's index in the served order
    document: Document
    chunk: int
    digest: str  # `sha256_document_text` of the chunk text; '' for none, which equals no other
    link: str  # `canonical_link` of the document's link at its source; '' for none
    replaced_by: Document | None  # the document among the items that replaces this one
    authority: int  # AUTHORITY_RANK of the source's grade
    fresh_at: datetime | None  # when the source last changed it, else when it was written


@dataclass(frozen=True, slots=True)
class Group:
    keeper: int  # the position of the hit served for the group
    at: int  # the group's best position, where the keeper is served
    others: tuple[tuple[int, FoldReason], ...]  # each copy's position and why, in order


def canonical_link(link: object) -> str:
    """`link` as two hits, or a hit and a tracker record, compare it: scheme and host in
    lower case, without the fragment or the trailing slash of its path; '' for no link or
    one that does not parse, which equals no other."""
    if not isinstance(link, str) or not link:
        return ""
    try:
        parts = urlsplit(link)
    except ValueError:
        return ""
    user, at, host = parts.netloc.rpartition("@")
    return parts._replace(
        netloc=f"{user}{at}{host.lower()}", path=parts.path.rstrip("/"), fragment=""
    ).geturl()


def fold(items: Sequence[FoldItem]) -> list[Group]:
    """The groups of copies among `items`, given in served order, by their best position;
    an item that is no copy is in none.

    Two items are copies of one passage when their chunk texts are equal (`same_text`; an
    item with no text is no copy by it), or when their links are equal at the same chunk
    and the link names two documents (`same_link`); a copy is named with the first rule
    that joined it. A passage another item's document replaces (the `replaced_by` of one
    of its copies) joins that document's first item, and each of its copies is named
    `replaced`; a passage joins one replacer, its first replaced copy's. The keeper is an
    item whose passage is not replaced, then one not replaced itself, then the higher
    authority, then the fresher, then the earlier."""
    parent = list(range(len(items)))
    # Each joined item's first rule; every item of a group but its keeper has one.
    why: dict[int, FoldReason] = {}

    def root(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def join(a: int, b: int) -> bool:
        ra, rb = root(a), root(b)
        if ra == rb:
            return False
        parent[max(ra, rb)] = min(ra, rb)
        return True

    def copies(same: list[int], reason: FoldReason) -> None:
        for i in same[1:]:
            if join(same[0], i):
                why.setdefault(same[0], reason)
                why.setdefault(i, reason)

    texts: dict[str, list[int]] = defaultdict(list)
    links: dict[tuple[str, int], list[int]] = defaultdict(list)
    first_of: dict[Document, int] = {}
    for i, item in enumerate(items):
        if item.digest:
            texts[item.digest].append(i)
        if item.link:
            links[(item.link, item.chunk)].append(i)
        first_of.setdefault(item.document, i)
    for same in texts.values():
        copies(same, "same_text")
    for same in links.values():
        if len({items[i].document for i in same}) > 1:
            copies(same, "same_link")
    # The passage of each item, by text and link alone, and the passages that joined a
    # replacer: each joins one, so a group holds at most one passage not replaced, the
    # keeper's when it holds one.
    passage = [root(i) for i in range(len(items))]
    replaced: set[int] = set()
    for i, item in enumerate(items):
        by = item.replaced_by
        replacer = first_of.get(by) if by is not None and by != item.document else None
        if replacer is None or passage[i] in replaced or passage[replacer] == passage[i]:
            continue
        replaced.add(passage[i])
        join(i, replacer)
    members: dict[int, list[int]] = defaultdict(list)
    for i in range(len(items)):
        members[root(i)].append(i)
        if passage[i] in replaced:
            why[i] = "replaced"

    def rank(i: int) -> tuple[bool, bool, int, float, int]:
        item = items[i]
        fresh = item.fresh_at.timestamp() if item.fresh_at is not None else float("-inf")
        outdated = passage[i] in replaced
        return (outdated, item.replaced_by is not None, -item.authority, -fresh, item.position)

    groups = [
        _group(items, joined, min(joined, key=rank), why)
        for joined in members.values()
        if len(joined) > 1
    ]
    return sorted(groups, key=lambda g: g.at)


def _group(
    items: Sequence[FoldItem], joined: list[int], keeper: int, why: Mapping[int, FoldReason]
) -> Group:
    others = sorted((items[i].position, why[i]) for i in joined if i != keeper)
    return Group(
        keeper=items[keeper].position,
        at=min(items[i].position for i in joined),
        others=tuple(others),
    )


def collapse_per_document(documents: Sequence[Document]) -> list[tuple[int, int]]:
    """The positions of `documents`, given in served order, to keep: each document's
    first, with how many of its later positions folded into it."""
    kept: dict[Document, list[int]] = {}
    for position, document in enumerate(documents):
        if (first := kept.get(document)) is None:
            kept[document] = [position, 0]
        else:
            first[1] += 1
    return [(position, folded) for position, folded in kept.values()]


__all__ = [
    "AUTHORITY_RANK",
    "Document",
    "FoldItem",
    "Group",
    "canonical_link",
    "collapse_per_document",
    "fold",
]
