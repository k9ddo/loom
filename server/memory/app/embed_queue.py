"""The embedding queue of a write that stores a memory without its vector."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from typing import Any

from server.core.error_summary import error_summary

log = logging.getLogger(__name__)


async def queue_written(rows: Sequence[Mapping[str, Any]], *, ch: Any) -> None:
    """Queue the loom.memory `rows` a write just stored for the embedding worker, which
    embeds each under this deployment's embedder (`store.queue_for_embedding`). Never
    raises: the rows are stored. The worker's orphan scan queues a row a failure here
    leaves with no live embedding row and, among the memories created in its window, one
    whose served row holds another text (`find_memories_without_embedding_rows`)."""
    import server.memory.store as memory_repo
    from server.embedding.embedder import served_model_label
    from server.settings import settings

    if not rows:
        return
    try:
        await memory_repo.queue_for_embedding(
            [memory_repo.identity_key(r) for r in rows],
            # The served model's label, not its embedder: the worker embeds.
            embedding_model=served_model_label(settings.embedding_model),
            ch=ch,
        )
    except Exception as e:  # noqa: BLE001 — the memory rows are stored; the write must not fail
        log.warning(
            "%d stored memories were not queued for embedding; the embedding worker's "
            "orphan scan queues those whose key holds no live embedding row and, among "
            "memories created in its recent window, those whose served row holds "
            "another text: %s",
            len(rows),
            error_summary(e),
        )
