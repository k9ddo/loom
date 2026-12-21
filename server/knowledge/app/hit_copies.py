"""What a search serves of the copies among its ranked hits: each passage once, the
hit kept listing its other copies as `alternates` (`dedupe`); no hit the caller has
already seen, nor a copy of one (`exclude`); one hit per document
(`collapse_documents`). They run on the ranking's head, the rows the legs fetched past
the page (`knowledge_search.page_rows`), so the page still fills.

Only hits the search admitted take part: a copy the caller cannot read was never a
candidate, so it is neither listed nor counted. The copies are told from what the head
already read (`hit_documents.fill`, the archives' grades) and from one read of the
replaces links among its documents (`replacers`).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import suppress
from datetime import datetime

from server.core.evidence import Alternate, FoldReason, clean_time
from server.core.hashing import sha256_text
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, _SearchHit
from server.knowledge.app import links_read
from server.knowledge.app.hit_documents import stored_at
from server.knowledge.app.hit_evidence import authority_of
from server.knowledge.domain.hit_folding import (
    AUTHORITY_RANK,
    Document,
    FoldItem,
    canonical_link,
    collapse_per_document,
    fold,
)
from server.knowledge.domain.lifecycle import LifecycleMap
from server.observability import metrics


async def replacers(org: str, hits: Sequence[_SearchHit]) -> dict[Document, Document]:
    """The document, as served, that another of `hits` replaces, by a live edge between
    their stored documents: that other's document (`links_read.replaced_among`)."""
    served = {stored_at(h): (h.namespace, h.source_uri) for h in hits}
    pairs = await links_read.replaced_among(org, list(served))
    return {served[old]: served[new] for old, new in pairs.items()}


def serve(
    input: KnowledgeSearchInput,
    hits: list[_SearchHit],
    *,
    replaced: Mapping[Document, Document],
    lifecycles: LifecycleMap | None,
    takes_part: Callable[[_SearchHit], bool] | None = None,
) -> tuple[list[_SearchHit], dict[FoldReason, int]]:
    """`hits`, in served order, as `input`'s `dedupe`, `exclude` and `collapse_documents`
    serve them, and how many folded into another hit's `alternates` by why. `replaced`
    names the replacer among `hits` of each replaced document (`replacers`), and
    `lifecycles` the sources' grades; a hit `takes_part` refuses is no copy of another.
    In an order by date the newest copy is kept in its place and only the same text and
    the same link fold. Each fold and collapse is counted in `loom.search.collapsed_total`."""
    folded: Counter[FoldReason] = Counter()
    if input.dedupe:
        hits, folded = fold_copies(
            hits,
            replaced=replaced,
            lifecycles=lifecycles,
            ranked=input.order != "recent",
            takes_part=takes_part,
        )
    if input.exclude:
        hits = drop_seen(hits, frozenset(input.exclude))
    collapsed = 0
    if input.collapse_documents:
        hits, collapsed = one_per_document(hits)
    for reason, n in folded.items():
        metrics.record_search_collapsed(reason, n)
    metrics.record_search_collapsed("document", collapsed)
    return hits, dict(folded)


def fold_copies(
    hits: list[_SearchHit],
    *,
    replaced: Mapping[Document, Document],
    lifecycles: LifecycleMap | None,
    ranked: bool,
    takes_part: Callable[[_SearchHit], bool] | None = None,
) -> tuple[list[_SearchHit], Counter[FoldReason]]:
    """`hits` with each group of copies (`hit_folding.fold`) served as its keeper, in the
    group's best place, listing the others as `alternates` in served order; and how many
    folded, by why. `ranked` false keeps the first copy and leaves the replaced rule out."""
    items = [
        FoldItem(
            position=i,
            document=(hit.namespace, hit.source_uri),
            chunk=hit.chunk_idx,
            digest=sha256_text(hit.content),
            link=canonical_link(hit.source_link),
            replaced_by=replaced.get((hit.namespace, hit.source_uri)) if ranked else None,
            authority=AUTHORITY_RANK[authority_of(hit, lifecycles)] if ranked else 0,
            fresh_at=_fresh_at(hit) if ranked else None,
        )
        for i, hit in enumerate(hits)
        if takes_part is None or takes_part(hit)
    ]
    groups = fold(items)
    if not groups:
        return hits, Counter()
    at = {g.at: g for g in groups}
    gone = {p for g in groups for p, _ in g.others} | {g.keeper for g in groups}
    out: list[_SearchHit] = []
    for i, hit in enumerate(hits):
        if (group := at.get(i)) is not None:
            keeper = hits[group.keeper]
            keeper.alternates = [alternate(hits[p], why) for p, why in group.others]
            out.append(keeper)
        elif i not in gone:
            out.append(hit)
    return out, Counter(why for g in groups for _, why in g.others)


def drop_seen(hits: list[_SearchHit], refs: Collection[str]) -> list[_SearchHit]:
    """`hits` without those whose `ref`, or one of whose `alternates`' refs, is in
    `refs`: a copy of a passage the caller saw does not come back."""
    return [
        h for h in hits if h.ref not in refs and not any(alt.ref in refs for alt in h.alternates)
    ]


def one_per_document(hits: list[_SearchHit]) -> tuple[list[_SearchHit], int]:
    """The first of `hits` of each document, counting the others it folded in its
    `siblings_folded`; and how many were folded."""
    kept = collapse_per_document([(h.namespace, h.source_uri) for h in hits])
    for position, n in kept:
        hits[position].siblings_folded += n
    return [hits[position] for position, _ in kept], len(hits) - len(kept)


def alternate(hit: _SearchHit, why: FoldReason) -> Alternate:
    """`hit` as an alternate of the hit it folded into, for `why`."""
    return Alternate(
        ref=hit.ref,
        namespace=hit.namespace,
        source_uri=hit.source_uri,
        title=hit.title,
        synced_from=hit.synced_from,
        why=why,
    )


def _fresh_at(hit: _SearchHit) -> datetime | None:
    """When the hit's source last changed it, else when Loom wrote it; None when neither
    is known."""
    if hit.source_modified_at:
        with suppress(ValueError):
            return clean_time(datetime.fromisoformat(hit.source_modified_at))
    return clean_time(hit.ingested_at)


__all__ = ["alternate", "drop_seen", "fold_copies", "one_per_document", "replacers", "serve"]
