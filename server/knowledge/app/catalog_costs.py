"""The spend line of a catalogue card (`CatalogCard.cost_30d`), shown to namespace admins:
the source's embedding and model-call dollars over the window, summed from the ledger
rows booked to it. A namespace admin reads the rows of the source's namespace alone; the
spend on a mirrored source's copies sits in its mirror's private rows, which only a
platform admin reads, since those rows follow items a namespace admin may not be admitted
to."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

from server.knowledge.api.models_catalog import CostView
from server.knowledge.domain.catalog_card import Viewer
from server.knowledge.domain.sources import NAMESPACE_ACCESS, KnowledgeSource
from server.knowledge.store import catalog as catalog_store
from server.observability import degradations


async def cost_views(
    viewer: Viewer, org: str, namespace: str, sources: Sequence[KnowledgeSource], *, op: str
) -> dict[str, CostView] | None:
    """{source id: its spend} of `namespace`'s `sources` for an admin, {} for anyone else,
    who reads none. None when the ledger did not answer, noted `cost_unread` on `op`: the
    line reads null, never a partial figure."""
    if not (viewer.namespace_admin or viewer.platform_admin) or not sources:
        return {}
    mirrored = (
        [s.source_id for s in sources if s.access != NAMESPACE_ACCESS]
        if viewer.platform_admin
        else []
    )
    try:
        home, private = await asyncio.gather(
            catalog_store.source_costs(org, namespace, [s.source_id for s in sources]),
            catalog_store.mirror_costs_of(org, mirrored),
        )
    except Exception as e:  # noqa: BLE001 — the spend line must not fail the catalogue
        degradations.partial(op, "cost_unread", type(e).__name__)
        return None
    out: dict[str, CostView] = {}
    for src in sources:
        embedding, extraction = home.get(src.source_id, (0.0, 0.0))
        mirror_embedding, mirror_extraction = private.get(src.source_id, (0.0, 0.0))
        out[src.source_id] = CostView(
            embedding_usd=round(embedding + mirror_embedding, 6),
            extraction_usd=round(extraction + mirror_extraction, 6),
            includes_mirrors=viewer.platform_admin or src.access == NAMESPACE_ACCESS,
        )
    return out
