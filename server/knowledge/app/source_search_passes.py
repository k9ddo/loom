"""Refresh every possible marked search pass before choosing a route or a provider."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime

from server.core.ch import sequential_reads, set_query_tag
from server.core.datetimes import parse_iso_dt
from server.core.diagnostics import private_work
from server.knowledge.app.search import ChunkHit, HybridSearchQuery, recent_match
from server.knowledge.app.source_access import Admitted, ReadPlan
from server.knowledge.app.source_ranking import RankedHit, ordinary_families, rank
from server.knowledge.app.source_search import Hydrated, discover, hydrate, recheck
from server.knowledge.app.source_search_proofs import SearchProofs
from server.knowledge.store.source_candidates import ChunkKey, Leg, chunk_key


@dataclass
class _Pass:
    ordinary: dict[Leg, list[ChunkHit]]
    mirrored: dict[Leg, list[Hydrated]]
    legs: tuple[Leg, ...]
    fallback: list[ChunkHit]
    top_k: int
    # The fusion's leg weights and k (`search_legs.fusion_weights`).
    weights: Mapping[str, float]
    k: float
    # The date of the copy that filled the `recent` leg's pool, where its stream was
    # closed; None when the stream ended, and for any other leg.
    mirrored_through: datetime | None = None
    # What matched each hit of the `recent` leg (`search.recent_match`).
    recent_match: tuple[str, ...] = ()

    def ranked(self, checked: dict[ChunkKey, Admitted]) -> list[RankedHit]:
        mirrored = {
            leg: [
                replace(
                    item,
                    admitted=replace(
                        checked[chunk_key(item.admitted.candidate)],
                        candidate=item.admitted.candidate,
                    ),
                )
                for item in pool
                if chunk_key(item.admitted.candidate) in checked
            ]
            for leg, pool in self.mirrored.items()
        }
        return rank(
            self.ordinary,
            mirrored,
            legs=self.legs,
            fallback=self.fallback,
            top_k=self.top_k,
            weights=self.weights,
            k=self.k,
            recent_match=self.recent_match,
        )


@dataclass
class SearchPasses:
    plan: ReadPlan
    proofs: SearchProofs = field(init=False)
    _passes: list[_Pass] = field(default_factory=list, init=False, repr=False)
    _model: str = field(default="", init=False)

    def __post_init__(self) -> None:
        self.proofs = SearchProofs(self.plan, "", ())

    def ordinary(self) -> list[list[RankedHit]]:
        return [[RankedHit(hit) for hit in selected.fallback] for selected in self._passes]

    def restrict_proofs(self, selected: list[list[RankedHit]]) -> None:
        """Discard a prepared route that contributes neither ranking nor provider input."""
        self.proofs = SearchProofs(
            self.plan,
            self._model,
            tuple(item.admitted for pool in selected for item in pool if item.admitted is not None),
        )

    async def collect(
        self,
        query: HybridSearchQuery,
        ordinary: dict[Leg, list[ChunkHit]],
        *,
        legs: tuple[Leg, ...],
        fallback: list[ChunkHit],
        top_k: int,
        weights: Mapping[str, float],
        k: float,
    ) -> None:
        """Gather a statically selected pass without exposing provisional rankings.
        `weights` and `k` fuse its legs (`search_legs.fusion_weights`)."""
        set_query_tag("knowledge.mirror.search_pass")
        mirrored = {}
        filled: dict[Leg, Admitted] = {}
        try:
            with private_work(), sequential_reads():
                if self._model and query.embedding_model != self._model:
                    raise ValueError("inconsistent search embedding model")
                self._model = query.embedding_model
                candidates = await discover(
                    self.plan,
                    query,
                    legs=legs,
                    limit=query.top_k,
                    ordinary=ordinary_families({leg: ordinary.get(leg, []) for leg in legs}),
                    filled=filled,
                )
                mirrored = await hydrate(
                    self.plan, candidates, model=query.embedding_model, discovery=True
                )
        except Exception:  # noqa: BLE001 — a failed conditional pass must disclose no partial mirrors
            self.plan.failed = True
        last = filled.get("recent")
        through = None if last is None else parse_iso_dt(last.candidate.get("dated_at"))
        self._passes.append(
            _Pass(
                ordinary=ordinary,
                mirrored=mirrored,
                legs=legs,
                fallback=fallback,
                top_k=top_k,
                weights=weights,
                k=k,
                mirrored_through=through,
                recent_match=recent_match(query),
            )
        )

    def mirrored_through(self) -> datetime | None:
        """The earliest date at which a pass over mirrored copies ordered by date was
        closed with its pool full: copies of that second and older may be unread. None
        when every such pass read to its end."""
        cuts = [p.mirrored_through for p in self._passes if p.mirrored_through is not None]
        return min(cuts, default=None)

    async def finish(self) -> list[list[RankedHit]]:
        """Return final pass pools; route selection and providers run only after this."""
        set_query_tag("knowledge.mirror.finish_passes")
        try:
            with private_work(), sequential_reads():
                retained: dict[Leg, list[Admitted]] = {}
                for selected in self._passes:
                    for leg, pool in selected.mirrored.items():
                        retained.setdefault(leg, []).extend(item.admitted for item in pool)
                refreshed = await recheck(self.plan, retained, discovery=True)
                checked = {
                    chunk_key(item.candidate): item for pool in refreshed.values() for item in pool
                }
                if self.plan.failed or self.plan.unread:
                    checked = {}
                self.proofs = SearchProofs(self.plan, self._model, tuple(checked.values()))
                if self.proofs.invalid:
                    raise ValueError("invalid final search admission")
                return [selected.ranked(checked) for selected in self._passes]
        except Exception:  # noqa: BLE001 — final candidate failure invalidates every earlier mirror pass
            self.plan.failed = True
            self.proofs = SearchProofs(self.plan, "", ())
            return self.ordinary()
