"""The rewrite leg of a document search (`rewrite: "on"`): a model's hypothetical answer
to the query, embedded with the query and ranked as one more vector leg, fused with the
others under the same filters and access checks.

It runs only where `search_rewrite_enabled` allows it, on a read that may call a model,
in a search ranked by relevance with a vector leg. A request it cannot serve, and one
whose model gave no answer, is served without it and names why in `applied`, so a search
never reads as rewritten when it was not. The answer lives for the request alone: it is
embedded and dropped, never stored, and the model call is the memory search's
hypothetical-answer call (`hypothetical_answer`).
"""

from __future__ import annotations

import logging

from server.core.llm_free import reads_llm_free
from server.core.read_envelope import Applied
from server.embedding import get_embedder
from server.embedding.bound import bounded_embed
from server.knowledge.api.models_knowledge import KnowledgeSearchInput
from server.memory.app.search.embed import hypothetical_answer
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)


def _off(reason: str) -> Applied:
    return Applied(field="rewrite", requested="on", served="off", reason=reason)


def clamp(input: KnowledgeSearchInput) -> Applied | None:
    """`rewrite: "on"` served off before any model call, and why: the deployment turned
    it off (`search_rewrite_enabled`), the read may call no model (`reads_llm_free`), or
    nothing ranks by a vector (`order_recent`, a lexical `search_mode`). None when the leg
    may run."""
    if not settings.search_rewrite_enabled:
        return Applied(
            field="rewrite", requested="on", served="off", setting="search_rewrite_enabled"
        )
    if reads_llm_free():
        return Applied(field="rewrite", requested="on", served="off", setting="reads_llm_free")
    if input.order == "recent":
        return _off("order_recent")
    if input.search_mode == "lexical":
        return _off("search_mode")
    return None


async def resolve(input: KnowledgeSearchInput) -> tuple[list[float], Applied | None]:
    """The rewrite leg's vector for `input`, the query and the model's hypothetical answer
    embedded together, and the `applied` entry of a request served without it: one
    `clamp` names, or one whose model gave no answer (`no_answer`) or whose answer could
    not be embedded (`embed_failed`). ([], None) when the request does not ask for it."""
    if input.rewrite != "on":
        return [], None
    if (off := clamp(input)) is not None:
        return [], off
    answer = await hypothetical_answer(input.query, op="knowledge.search")
    if not answer:
        return [], _off("no_answer")
    try:
        return await bounded_embed(get_embedder(), f"{input.query}\n{answer}"), None
    except Exception as e:  # noqa: BLE001 — an additive leg: the search runs without it
        degradations.partial("knowledge.search", "rewrite_dropped", e)
        log.warning("rewrite leg not embedded: %s", type(e).__name__)
        return [], _off("embed_failed")


__all__ = ["clamp", "resolve"]
