"""A search's source filter: the registered sources `sources` and `kinds` name, resolved
under the caller's reach to the tags that mark their documents.

A source name is looked up among the active sources of the namespaces the search reads,
and nowhere else, so a name that does not exist and one in a namespace the caller cannot
read get the same refusal (`errors.unknown_source`), whose suggestions are ranked over
the readable names alone. A kind that no readable source has selects nothing and is not
refused. A source's documents carry `source:<name>` in its own namespace and
`source-id:<id>` in its namespace's mirror, so one `hasAny` over the selected sources'
tags keeps them in both places; no source name reaches a statement. A source a worker
paused is still selected: pausing stops its syncs, not its documents.
"""

from __future__ import annotations

import difflib
from collections.abc import Sequence
from dataclasses import dataclass

from server.core.errors import NEAREST_SOURCES_MAX, LimitExceededError, unknown_source
from server.knowledge.domain.sources import (
    MIRRORED_ACCESS,
    NAMESPACE_ACCESS,
    KnowledgeSource,
    source_id_tag,
    source_tag,
)
from server.knowledge.store import sources as store
from server.settings import settings


@dataclass(frozen=True)
class SourceSelection:
    """The sources a search keeps documents of: active, in namespaces the caller reads."""

    sources: tuple[KnowledgeSource, ...]
    # The tags that mark their documents, sorted; empty selects no document.
    tags: tuple[str, ...]
    # The namespaces they are registered on.
    namespaces: frozenset[str]


def check_limits(
    *, top_k: int, sources: Sequence[str], kinds: Sequence[str], exclude: Sequence[str] = ()
) -> None:
    """Refuse a `top_k` past `search_top_k_max`, more `sources` or `kinds` than
    `search_sources_max`, or more `exclude` refs than `search_exclude_max`, each naming
    its setting."""
    if top_k > (cap := settings.search_top_k_max):
        raise LimitExceededError(field="top_k", setting="search_top_k_max", limit=cap, sent=top_k)
    cap = settings.search_sources_max
    for field, sent in (("sources", sources), ("kinds", kinds)):
        if len(sent) > cap:
            raise LimitExceededError(
                field=field, setting="search_sources_max", limit=cap, sent=len(sent)
            )
    if len(exclude) > (cap := settings.search_exclude_max):
        raise LimitExceededError(
            field="exclude", setting="search_exclude_max", limit=cap, sent=len(exclude)
        )


def _tag(source: KnowledgeSource) -> str | None:
    """The tag that marks `source`'s documents where they live; None for an access this
    build does not know, whose documents no search reads."""
    if source.access == NAMESPACE_ACCESS:
        return source_tag(source.name)
    if source.access == MIRRORED_ACCESS:
        return source_id_tag(source.source_id)
    return None


async def resolve(
    org: str, readable: Sequence[str], *, sources: Sequence[str], kinds: Sequence[str]
) -> SourceSelection | None:
    """The active sources of `readable` that `sources` and `kinds` name, both holding;
    None when neither is sent. The first name of `sources` that no readable active source
    has is refused, before any other read."""
    if not sources and not kinds:
        return None
    active = await store.active_sources_in(org, list(readable))
    names = sorted({s.name for s in active})
    known = set(names)
    for index, name in enumerate(sources):
        if name not in known:
            nearest = difflib.get_close_matches(name, names, n=NEAREST_SOURCES_MAX)
            raise unknown_source("sources", index, nearest)
    named, of_kind = set(sources), set(kinds)
    chosen = tuple(
        s for s in active if (not named or s.name in named) and (not of_kind or s.kind in of_kind)
    )
    tags = sorted({tag for s in chosen if (tag := _tag(s)) is not None})
    return SourceSelection(chosen, tuple(tags), frozenset(s.namespace for s in chosen))


__all__ = ["SourceSelection", "check_limits", "resolve"]
