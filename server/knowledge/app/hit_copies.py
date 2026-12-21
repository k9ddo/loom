"""What a search serves of the copies among its ranked hits: each passage once, the
hit kept listing its other copies as `alternates` (`dedupe`); no hit the caller has
already seen, nor a copy of one (`exclude`); one hit per document
(`collapse_documents`). They run on the ranking's head, the rows the legs fetched past
the page (`knowledge_search.page_rows`), so the page still fills.

Only hits the search admitted take part: a copy the caller cannot read was never a
candidate, so it is neither listed nor counted. The copies are told from what the head
already read (`hit_documents.fill`, the archives' grades) and from one read of the
replaces links among its documents (`replaced_among_hits`). What an answer serves of
them is counted from its served hits (`folds`, `record_folds`).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from contextlib import suppress
from datetime import datetime

from server.core.evidence import Alternate, FoldReason, clean_time
from server.core.hashing import sha256_document_text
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
from server.memory.domain.assistant_rules import serves_every_agent
from server.observability import metrics


async def replaced_among_hits(org: str, hits: Sequence[_SearchHit]) -> dict[Document, Document]:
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
) -> list[_SearchHit]:
    """`hits`, in served order, as `input`'s `dedupe`, `exclude` and `collapse_documents`
    serve them. `replaced` names the replacer among `hits` of each replaced document
    (`replaced_among_hits`), and `lifecycles` the sources' grades; a hit `takes_part`
    refuses is no copy of another. In an order by date the newest copy is kept in its
    place and only the same text and the same link fold."""
    if input.dedupe:
        hits = fold_copies(
            hits,
            replaced=replaced,
            lifecycles=lifecycles,
            ranked=input.order != "recent",
            takes_part=takes_part,
        )
    if input.exclude:
        hits = drop_seen(hits, frozenset(input.exclude))
    if input.collapse_documents:
        hits = one_per_document(hits)
    return hits


def fold_copies(
    hits: list[_SearchHit],
    *,
    replaced: Mapping[Document, Document],
    lifecycles: LifecycleMap | None,
    ranked: bool,
    takes_part: Callable[[_SearchHit], bool] | None = None,
) -> list[_SearchHit]:
    """`hits` with each group of copies (`hit_folding.fold`) served as its keeper, in the
    group's best place with that place's ranking (`_ranked_as`), listing the others as
    `alternates` in served order. `ranked` false keeps the first copy and leaves the
    replaced rule out. A rule promoted for some agents alone is no copy of another: the
    agent filter after the search would take its whole group with it."""
    items = [
        FoldItem(
            position=i,
            document=(hit.namespace, hit.source_uri),
            chunk=hit.chunk_idx,
            digest=sha256_document_text(hit.content) if hit.content.strip() else "",
            link=canonical_link(hit.source_link),
            replaced_by=replaced.get((hit.namespace, hit.source_uri)) if ranked else None,
            authority=AUTHORITY_RANK[authority_of(hit, lifecycles)] if ranked else 0,
            fresh_at=_fresh_at(hit) if ranked else None,
        )
        for i, hit in enumerate(hits)
        if serves_every_agent(hit.tags) and (takes_part is None or takes_part(hit))
    ]
    groups = fold(items)
    if not groups:
        return hits
    at = {g.at: g for g in groups}
    gone = {p for g in groups for p, _ in g.others} | {g.keeper for g in groups}
    out: list[_SearchHit] = []
    for i, hit in enumerate(hits):
        if (group := at.get(i)) is not None:
            keeper = hits[group.keeper]
            if keeper is not hit:
                _ranked_as(keeper, hit)
            keeper.alternates = [alternate(hits[p], why) for p, why in group.others]
            out.append(keeper)
        elif i not in gone:
            out.append(hit)
    return out


def _ranked_as(keeper: _SearchHit, best: _SearchHit) -> None:
    """Give `keeper` the ranking of `best`, the copy in whose place it is served, so that
    what judges a hit by its rank after the fold (`search.query`'s similarity floor, the
    literal matches that lead the page and its literal coverage) judges the passage as
    the search ranked it."""
    keeper.distance, keeper.similarity = best.distance, best.similarity
    keeper.score, keeper.lexical_score = best.score, best.lexical_score
    keeper.matched_by = list(best.matched_by)
    keeper.rerank_score, keeper.ranked_by = best.rerank_score, best.ranked_by


def drop_seen(hits: list[_SearchHit], refs: Collection[str]) -> list[_SearchHit]:
    """`hits` without those whose `ref`, or one of whose `alternates`' refs, is in
    `refs`: a copy of a passage the caller saw does not come back."""
    return [
        h for h in hits if h.ref not in refs and not any(alt.ref in refs for alt in h.alternates)
    ]


def one_per_document(hits: list[_SearchHit]) -> list[_SearchHit]:
    """The first of `hits` of each document, counting the others it folded in its
    `siblings_folded` (and in `_documents_folded`, which the answer's count reads)."""
    kept = collapse_per_document([(h.namespace, h.source_uri) for h in hits])
    for position, n in kept:
        hits[position].siblings_folded += n
        hits[position]._documents_folded = n
    return [hits[position] for position, _ in kept]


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


def folds(hits: Iterable[_SearchHit]) -> dict[FoldReason, int]:
    """How many copies folded into the alternates of `hits`, by why: the answer's
    `dedupe_collapsed` when `hits` are those it serves."""
    return dict(Counter(alt.why for hit in hits for alt in hit.alternates))


def record_folds(hits: Sequence[_SearchHit]) -> None:
    """Count in `loom.search.collapsed_total` what the served `hits` of one answer folded:
    each alternate by why, and the passages `collapse_documents` folded into a hit."""
    folded: Counter[str] = Counter(alt.why for hit in hits for alt in hit.alternates)
    folded["document"] = sum(hit._documents_folded for hit in hits)
    metrics.record_search_collapsed(folded)


def _fresh_at(hit: _SearchHit) -> datetime | None:
    """When the hit's source last changed it, else when Loom wrote it; None when neither
    is known."""
    if hit.source_modified_at:
        with suppress(ValueError):
            return clean_time(datetime.fromisoformat(hit.source_modified_at))
    return clean_time(hit.ingested_at)


__all__ = [
    "alternate",
    "drop_seen",
    "fold_copies",
    "folds",
    "one_per_document",
    "record_folds",
    "replaced_among_hits",
    "serve",
]
