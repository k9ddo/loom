"""The bounded embed of a search: every embed a memory search makes and a knowledge search's
query embed; and the cut of a search's query that every leg embedding it makes first."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from server.core.ch import QueryVector
from server.core.errors import EmbedTimeoutError
from server.embedding._cache import consume_exception
from server.embedding.embedder import Embedder
from server.settings import settings

log = logging.getLogger(__name__)


async def bounded_embed(
    embedder: Embedder, text: str, actual_work: dict[str, Any] | None = None
) -> QueryVector:
    """The vector of `text` within `memory_search_embed_bound_s` per attempt. A
    `QueryVector`, so the statements that bind it share one parameter text.

    The provider client allows 20 s per request and three retries, which is right for a
    write and wrong for a read the agent is waiting on (a single slow embed can take nearly
    the whole search's wall time). A timed-out attempt is cancelled (the request with it)
    and retried up to `memory_search_embed_bound_retries` times; then it raises
    `EmbedTimeoutError`: a query embed answers it as a 503 so the caller retries instead of
    waiting, and a side leg drops. A bound of 0 keeps the unbounded call.

    The text is cut as a search's query first (`fit_search_query`), inside the bound."""
    bound = float(settings.memory_search_embed_bound_s)
    if bound <= 0:
        return QueryVector(await _search_vector(embedder, text))
    attempts = 1 + max(0, int(settings.memory_search_embed_bound_retries))
    for attempt in range(1, attempts + 1):
        vector = await _attempt(embedder, text, bound)
        if vector is not None:
            return QueryVector(vector)
        if actual_work is not None:
            actual_work["embed_timeouts"] = int(actual_work.get("embed_timeouts", 0) or 0) + 1
        log.warning("search embed exceeded %.1fs (attempt %d/%d)", bound, attempt, attempts)
    raise EmbedTimeoutError(
        f"the embedding provider did not answer within {bound:.1f}s on {attempts} attempt(s)"
    )


async def fit_search_query(embedder: Embedder, text: str) -> str:
    """`text` cut as every leg of a search cuts its query before `embed`: by the embedder's
    `fit_search` where it has one (a local model's query lane,
    `PinnedModel.query_lane_tokens`), else unchanged."""
    fit: Callable[[str], Awaitable[str]] | None = getattr(embedder, "fit_search", None)
    return text if fit is None else await fit(text)


async def _search_vector(embedder: Embedder, text: str) -> list[float]:
    return await embedder.embed(await fit_search_query(embedder, text))


async def _attempt(embedder: Embedder, text: str, bound: float) -> list[float] | None:
    """The vector of one try, or None when `bound` passes first. The call gets one cancel,
    from the bound or the caller: a second cancel landing while the HTTP client closes the
    call's connection leaves the connection open."""
    # Started eagerly: a cached vector comes back without a pass of the event loop.
    call = asyncio.eager_task_factory(asyncio.get_running_loop(), _search_vector(embedder, text))
    call.add_done_callback(consume_exception)  # a caller cancelled away never reads it
    try:
        if not call.done():
            await asyncio.wait({call}, timeout=bound)
    finally:
        if not call.done():
            call.cancel()
            await _join(call)
    if call.cancelled():
        return None
    try:
        return call.result()
    except TimeoutError:  # the embedder's own timeout counts as the bound's
        return None


async def _join(call: asyncio.Task[list[float]]) -> None:
    """Wait for the cancelled `call` to end, so that it never outlives its caller: a cancel
    of the caller meanwhile is raised once it has."""
    cancelled: asyncio.CancelledError | None = None
    while not call.done():
        try:
            await asyncio.wait({call})
        except asyncio.CancelledError as e:
            cancelled = e
    if cancelled is not None:
        raise cancelled
