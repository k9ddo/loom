"""Collect ordinary search legs separately from their final ranking."""

from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Literal

from server.core import ch
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.app import lexical_leg, pg_serving, search
from server.settings import settings
from server.settings.catalog import FUSION_LEGS, parse_fusion_weights

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from server.knowledge.app.search import ChunkHit, HybridSearchQuery
    from server.knowledge.domain.search_cursor import Position
    from server.knowledge.store.source_candidates import Leg

# The rounds of the late read of a fused page (`LegPools.read`): each reads rows once
# and asks the serving rule once, which is a Postgres read under that authority.
_ROUNDS = 3  # not a setting: bounds the statements of one search


@dataclass
class LegPools:
    query: HybridSearchQuery
    pools: dict[Leg, list[ChunkHit]]
    top_k: int
    # Each leg's weight in fusion and the fusion's k (`fusion_weights`).
    weights: Mapping[str, float]
    k: float
    # Where the order statement of a search ordered by date stopped at its limit
    # (`search.RecentPage.cut_at`); None when it reached the end, and for any other leg.
    cut_at: Position | None = None
    # The fused hits after the ones `ranked` and `read` took, in the fused order.
    rest: list[ChunkHit] = field(default_factory=list)

    async def ranked(self) -> list[ChunkHit]:
        """The page of `top_k` hits: one leg's own, or the legs fused. A lexical hit
        that no other leg returned may be on it without its row (`ChunkHit.unread`):
        the caller's serving rule judges the page first, and `read` then reads the
        rows of the hits it keeps."""
        if len(self.pools) == 1:
            return search.one_leg(*next(iter(self.pools.items())))
        self.rest = search.fuse_rrf(
            self.pools, top_k=sum(map(len, self.pools.values())), weights=self.weights, k=self.k
        )
        return await self._take(self.top_k)

    async def _take(self, n: int) -> list[ChunkHit]:
        """The next `n` fused hits. Fusion orders two hits of one score by distance, so
        when the cut falls inside a group of equal scores, the distance of each of its
        hits ranked without one is read first, alone (`lexical_leg.distances`); a hit
        of the group whose row the scope no longer holds leaves the list."""
        rest = self.rest
        tied = []
        if 0 < n < len(rest) and rest[n].score == rest[n - 1].score:
            tied = [h for h in rest if h.score == rest[n].score and math.isinf(h.distance)]
        if tied:
            near = await lexical_leg.distances(self.query, tied)
            lacking = {id(h) for h in tied}
            ordered = []
            for h in rest:
                if id(h) not in lacking:
                    ordered.append(h)
                elif (distance := near.get(search.key_of(h))) is not None:
                    ordered.append(replace(h, distance=distance))
            rest = sorted(ordered, key=search.fused_order)
        self.rest = rest[n:]
        return rest[:n]

    async def read(
        self,
        served: list[ChunkHit],
        keep: Callable[[list[ChunkHit]], Awaitable[tuple[list[ChunkHit], int]]] | None = None,
    ) -> tuple[list[ChunkHit], int]:
        """`served`, hits of `ranked` that the caller's serving rule kept, each with its
        row, in the fused order, and how many hits `keep` left out here. The row and
        exact distance of a hit ranked without them are read at its key under the
        request's scope (`lexical_leg.read`), so only hits of the page are read.

        `keep` is that serving rule (`pg_serving.keep_served_chunks`). It judges the page
        again once the rows are read, since a row holds the revision the rule reads
        under the Postgres authority. A hit that leaves the page here, because the scope
        no longer holds its row or the rule leaves it out, gives its place to the next
        fused hit, which the rule judges beside the page before its row is read.

        It runs `_ROUNDS` rounds at most. A hit whose row no round read leaves the
        page, which is then served short, as a page `pg_serving.served_search` fetched
        a second time is."""
        if not any(hit.unread for hit in served):
            return served, 0
        page, dropped, want = list(served), 0, len(served)
        for _ in range(_ROUNDS):
            unread = [hit for hit in page if hit.unread]
            rows = await lexical_leg.read(self.query, unread) if unread else {}
            held = (rows.get(search.key_of(hit)) if hit.unread else hit for hit in page)
            page = [hit for hit in held if hit is not None]
            page += await self._take(want - len(page))
            if keep is not None:
                page, left_out = await keep(page)
                dropped += left_out
            if not any(hit.unread for hit in page) and (len(page) >= want or not self.rest):
                break
        page = sorted((hit for hit in page if not hit.unread), key=search.fused_order)
        return page, dropped

    async def serving(
        self, fallback: list[ChunkHit]
    ) -> tuple[dict[Leg, list[ChunkHit]], list[ChunkHit]]:
        """Filter ordinary heads before they can shadow a checked source copy."""
        ch.set_query_tag("knowledge.search.serving_legs")
        pooled = [hit for pool in self.pools.values() for hit in pool]
        page, kept = await pg_serving.keep_served_apart(
            self.query.org, fallback, pooled, by_date=self.query.recent
        )
        alive = {id(hit) for hit in kept}
        out: dict[Leg, list[ChunkHit]] = {}
        for leg, pool in self.pools.items():
            seen = set()
            out[leg] = []
            for hit in pool:
                key = (hit.namespace, hit.source_uri, hit.chunk_idx)
                if id(hit) in alive and key not in seen:
                    seen.add(key)
                    out[leg].append(hit)
        return out, page


def fusion_weights(lexical_weight: float) -> tuple[dict[str, float], float]:
    """The weight of each leg and the k one search fuses its legs with, read from the
    live settings (`search_fusion_weights`, `search_fusion_rrf_k`) when the search
    starts: 1 for a leg the setting names none for, the lexical leg's scaled by the
    request's `lexical_weight`."""
    named = parse_fusion_weights(settings.search_fusion_weights)
    weights = {leg: named.get(leg, 1.0) for leg in FUSION_LEGS}
    weights["lexical"] *= lexical_weight
    return weights, float(settings.search_fusion_rrf_k)


def fused_rows(top_k: int) -> int:
    """The rows each leg of a fused search fetches for a page of `top_k`: three times
    the page, and at least twenty, so a chunk one leg ranks low is still in its pool
    when another ranks it high."""
    return max(top_k * 3, 20)


async def collect(
    query: HybridSearchQuery,
    mode: Literal["semantic", "lexical", "hybrid"],
    *,
    lexical_weight: float,
    pooled_rows: bool = False,
) -> LegPools:
    """Preserve ordinary leg widths, cold-statistics behavior and fusion scales.

    A fused search's lexical leg returns keys and scores, and the rows of the fused
    page are read after fusion (`LegPools.read`). `pooled_rows` reads the row of every
    pooled lexical hit in the leg, for a caller that ranks the pools again by distance
    (`source_ranking.rank`). A fused search with literal terms (`query.literals`) also
    runs the literal leg, and one with a rewrite vector (`query.rewrite_vec`) the rewrite
    leg, each pool there only then, so the passes over mirrored copies run them only then
    too."""
    top_k = query.top_k
    weights, k = fusion_weights(lexical_weight)
    if query.recent:
        # Ordered by date, not by BM25: the leg reads no corpus statistics.
        page = await search.recent_page(query)
        return LegPools(query, {"recent": page.hits}, top_k, weights, k, page.cut_at)
    if mode == "semantic" or not query.tokens:
        if not query.keys and not query.literals and not query.rewrite_vec:
            semantic = await search.hybrid_search(query)
            return LegPools(query, {"semantic": semantic}, top_k, weights, k)
        wide = replace(query, top_k=fused_rows(top_k))
        semantic, keyed, literal, rewritten = await asyncio.gather(
            search.hybrid_search(wide),
            search.keys_search(wide),
            search.literal_scan(wide),
            _rewrite_search(wide),
        )
        pools: dict[Leg, list[ChunkHit]] = {"semantic": semantic}
        if wide.keys:
            pools["keys"] = keyed
        return LegPools(wide, _added(wide, pools, literal, rewritten), top_k, weights, k)
    avgdl, idfs = await knowledge_bm25.lexical_stats(
        ch.get_client(),
        org=query.org,
        namespaces=list(query.namespaces),
        embedding_model=query.embedding_model,
        tokens=query.tokens,
    )
    lexical_query = replace(query, idfs=idfs, avgdl=avgdl)
    if mode == "lexical":
        lexical = await search.lexical_search(lexical_query)
        return LegPools(lexical_query, {"lexical": lexical}, top_k, weights, k)
    wide = replace(lexical_query, top_k=fused_rows(top_k), rows_after_fusion=not pooled_rows)
    semantic, lexical, keyed, literal, rewritten = await asyncio.gather(
        search.hybrid_search(wide),
        search.lexical_search(wide),
        search.keys_search(wide),
        search.literal_scan(wide),
        _rewrite_search(wide),
    )
    pools = {"semantic": semantic, "lexical": lexical, "keys": keyed}
    return LegPools(wide, _added(wide, pools, literal, rewritten), top_k, weights, k)


async def _rewrite_search(query: HybridSearchQuery) -> list[ChunkHit]:
    """The rewrite leg: the vector leg ranked by `query.rewrite_vec`; [] without one."""
    if not query.rewrite_vec:
        return []
    return await search.hybrid_search(replace(query, query_vec=query.rewrite_vec))


def _added(
    query: HybridSearchQuery,
    pools: dict[Leg, list[ChunkHit]],
    literal: list[ChunkHit],
    rewritten: list[ChunkHit],
) -> dict[Leg, list[ChunkHit]]:
    """`pools` with the literal leg's and the rewrite leg's, each when `query` ran it."""
    if query.literals:
        pools = {**pools, "literal": literal}
    if query.rewrite_vec:
        pools = {**pools, "rewrite": rewritten}
    return pools
