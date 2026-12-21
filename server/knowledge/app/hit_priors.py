"""The ranking preferences of a document search (`prefer`), applied to the hits its legs
fused, before the reranker: `recent` adds a recency term to each hit's fused score, a
term of the fusion's own size that halves with every `search_prior_recent_half_life_days`
of the passage's age; `current` and `authoritative` add bounded priors, together at most
`search_prior_max_boost` times the top fused score of the hits ranked.

A preference only reorders the hits the legs admitted: it never removes one, and a search
ordered by date applies none. The values come from what the ranking's head already read
(`hit_documents.fill`, the lifecycles and the replaced documents): no statement of its
own. A hit whose date is unknown gets no recency term, and one whose lifecycle was not
read gets no `current` prior.
"""

from __future__ import annotations

import math
from collections.abc import Collection, Mapping
from datetime import datetime
from types import MappingProxyType
from typing import Final

from server.core.evidence import Authority
from server.core.read_envelope import Applied
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, _SearchHit
from server.knowledge.app import lifecycle
from server.knowledge.app.hit_copies import _fresh_at
from server.knowledge.app.hit_documents import stored_at
from server.knowledge.app.hit_evidence import authority_of
from server.knowledge.domain.hit_folding import Document
from server.knowledge.domain.lifecycle import LifecycleMap

# The share of the bound an `authoritative` prior adds, by the source's grade.
AUTHORITY_SHARE: Final[Mapping[Authority, float]] = MappingProxyType(
    {"primary": 1.0, "authoritative": 0.75, "corroborating": 0.25, "unrated": 0.0}
)
_DAY_S: Final = 86_400.0


def applies(input: KnowledgeSearchInput) -> bool:
    """Whether `input`'s preferences reorder its hits: some are sent and its hits are
    ranked by relevance."""
    return bool(input.prefer) and input.order != "recent"


def unapplied(input: KnowledgeSearchInput) -> list[Applied]:
    """`prefer` served as none in an order by date, whose order no preference moves."""
    if input.prefer and input.order == "recent":
        return [Applied(field="prefer", requested=input.prefer, served=[], reason="order_recent")]
    return []


def recency_term(age_days: float, *, weight: float, k: float, half_life_days: float) -> float:
    """The recency leg's term for a passage `age_days` old: what the first hit of a leg
    of `weight` adds (`weight / (k + 1)`), halved for every `half_life_days` of age."""
    return weight * math.exp2(-age_days / half_life_days) / (k + 1)


def apply_priors(
    hits: list[_SearchHit],
    prefer: Collection[str],
    *,
    lifecycles: LifecycleMap | None,
    superseded: Collection[Document],
    weights: Mapping[str, float],
    k: float,
    half_life_days: float,
    max_boost: float,
    now: datetime,
) -> None:
    """Add to each of `hits`' fused score the recency term (`recent`), from the date its
    source last changed the passage, else when it was written, then the priors, at most
    `max_boost` times the top fused score together: `current` the whole bound for a hit
    whose document is neither replaced (its stored document in `superseded`) nor
    archived (by `lifecycles`, None when they were not read), `authoritative` the bound
    times `AUTHORITY_SHARE` of its source's grade. Then sort `hits` again by literal
    match, score and similarity, as a relevance order is."""
    bound = max_boost * max(0.0, *(h.score for h in hits))
    for hit in hits:
        term = 0.0
        if "recent" in prefer and (fresh := _fresh_at(hit)) is not None:
            age = max((now - fresh).total_seconds(), 0.0) / _DAY_S
            term = recency_term(age, weight=weights["recency"], k=k, half_life_days=half_life_days)
        prior = 0.0
        if "current" in prefer and _current(hit, lifecycles, superseded):
            prior += bound
        if "authoritative" in prefer:
            prior += bound * AUTHORITY_SHARE[authority_of(hit, lifecycles)]
        hit.score += term + min(prior, bound)
    hits.sort(key=lambda h: ("literal" in h.matched_by, h.score, h.similarity), reverse=True)


def _current(
    hit: _SearchHit, lifecycles: LifecycleMap | None, superseded: Collection[Document]
) -> bool:
    """Whether the hit's document is known to be current: its lifecycle was read and
    holds it under no archive, and no live document replaces it."""
    if lifecycles is None or stored_at(hit) in superseded:
        return False
    return lifecycle.archive_for(hit, lifecycles) is None


__all__ = ["AUTHORITY_SHARE", "applies", "apply_priors", "recency_term", "unapplied"]
