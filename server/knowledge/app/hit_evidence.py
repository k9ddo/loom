"""The evidence fields of a page of search hits (`server.core.evidence`) that its ranking,
its document rows and its lifecycle read give: what ordered each hit, its source's grade,
where its text sits in the document's default text, and the read that opens its
document. When its item was created and who wrote it come with the document's other
fields (`hit_documents.fill`).

Computed from what the page already read (`hit_documents.fill`, `lifecycle.read`): no
statement of its own, and nothing is refused. A value the reads do not give is null, and
a grade is read per request, so an admin's change shows on the next search.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core.evidence import Authority
from server.core.read_envelope import NextCall
from server.knowledge.api.models_knowledge import _SearchHit
from server.knowledge.app.hit_documents import stored_at
from server.knowledge.domain import hit_range
from server.knowledge.domain.lifecycle import LifecycleMap
from server.knowledge.store.documents import PageDocument


def label_ranking(hits: Sequence[_SearchHit], reranker: str, ordered: int) -> None:
    """Set `ranked_by` on each of `hits`, in relevance order: `rerank:<reranker>` on the
    first `ordered`, the ones the reranker ordered (0 when none did), `fusion` on every
    other."""
    by = f"rerank:{reranker}"
    for i, hit in enumerate(hits):
        hit.ranked_by = by if i < ordered else "fusion"


def default_next(hit: _SearchHit, known_as_of: datetime | None = None) -> NextCall:
    """The read of the hit's whole document; as it stood at `known_as_of` for a hit of a
    search about another time."""
    arguments: dict[str, str] = {"source_uri": hit.source_uri, "namespace": hit.namespace}
    if known_as_of is not None:
        arguments["known_as_of"] = known_as_of.isoformat()
    return NextCall(op="knowledge.get", arguments=arguments)


def is_default_next(call: object, hit: Mapping[str, Any]) -> bool:
    """Whether `call`, a dumped continuation, is the `default_next` of the dumped `hit` for
    a search about now: the read of its whole document as it stands, by the `source_uri`
    and `namespace` the hit carries."""
    own = {"source_uri": hit.get("source_uri"), "namespace": hit.get("namespace")}
    return call == {"op": "knowledge.get", "arguments": own}


def authority_of(hit: _SearchHit, lifecycles: LifecycleMap | None) -> Authority:
    """The grade of the source that wrote `hit`, from its card in `lifecycles`; `unrated`
    with no source, no card or no lifecycle read."""
    name = hit.synced_from.name if hit.synced_from else ""
    return (
        lifecycles.authority(hit.namespace, name) if lifecycles is not None and name else "unrated"
    )


def fill(
    hits: Sequence[_SearchHit],
    documents: Mapping[tuple[str, str], PageDocument],
    lifecycles: LifecycleMap | None,
) -> None:
    """Set on each of `hits` what its document row in `documents` (by stored address) and
    `lifecycles` say: `authority` from its source's card (`unrated` with no source, no
    card or no lifecycle read), `text_range` from the chunk's place, and `next`. The
    range is null with no row, whose hidden passages are unknown, and for a chunk cut
    from another revision of the text than the row's (an older version's chunk not yet
    retired, one of several live versions), whose place in the row's text is unknown.
    Each row's hidden spans are parsed once. Run on the whole chunk text, before any
    cut."""
    cuts = {
        at: hit_range.first_cut(row["hidden_json"], row["hidden_visible"])
        for at, row in documents.items()
    }
    for hit in hits:
        at = stored_at(hit)
        row = documents.get(at)
        hit.authority = authority_of(hit, lifecycles)
        hit.text_range = (
            hit_range.text_range(hit._char_start, hit.content, hit._line_start, cuts[at])
            if row is not None and row["revision"] == hit.revision
            else None
        )
        hit.next = default_next(hit)


__all__ = ["authority_of", "default_next", "fill", "is_default_next", "label_ranking"]
