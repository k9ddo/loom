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
    digest: str  # the chunk text's SHA-256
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
    an item that is no copy is in none. Two items join when their chunk texts are equal
    (`same_text`), when their links are equal at the same chunk and the link names two
    documents (`same_link`), or when one's document replaces the other's (`replaced`: the
    replaced item joins the replacing document's first item). A copy is named with the
    first rule that joined it. The keeper is the item not replaced, then of the higher
    authority, then the fresher, then the earlier."""
    parent = list(range(len(items)))
    # Each joined item's first rule; every item of a group has one.
    why: dict[int, FoldReason] = {}

    def root(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def join(a: int, b: int, reason: FoldReason) -> None:
        ra, rb = root(a), root(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)
            why.setdefault(a, reason)
            why.setdefault(b, reason)

    texts: dict[str, list[int]] = defaultdict(list)
    links: dict[tuple[str, int], list[int]] = defaultdict(list)
    first_of: dict[Document, int] = {}
    for i, item in enumerate(items):
        texts[item.digest].append(i)
        if item.link:
            links[(item.link, item.chunk)].append(i)
        first_of.setdefault(item.document, i)
    for same in texts.values():
        for i in same[1:]:
            join(same[0], i, "same_text")
    for same in links.values():
        if len({items[i].document for i in same}) > 1:
            for i in same[1:]:
                join(same[0], i, "same_link")
    for i, item in enumerate(items):
        replacer = first_of.get(item.replaced_by) if item.replaced_by is not None else None
        if replacer is not None and item.replaced_by != item.document:
            join(i, replacer, "replaced")
    members: dict[int, list[int]] = defaultdict(list)
    for i in range(len(items)):
        members[root(i)].append(i)
    groups = [_group(items, joined, why) for joined in members.values() if len(joined) > 1]
    return sorted(groups, key=lambda g: g.at)


def _group(items: Sequence[FoldItem], joined: list[int], why: Mapping[int, FoldReason]) -> Group:
    def rank(i: int) -> tuple[bool, int, float, int]:
        item = items[i]
        fresh = item.fresh_at.timestamp() if item.fresh_at is not None else float("-inf")
        return (item.replaced_by is not None, -item.authority, -fresh, item.position)

    keeper = min(joined, key=rank)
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
