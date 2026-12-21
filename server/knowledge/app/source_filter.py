"""A search's source filter: the registered sources `sources` and `kinds` name, resolved
under the caller's reach to where their documents live and the tags that mark them.

A source name is looked up among the active sources of the namespaces the search reads,
and nowhere else, so a name that does not exist and one in a namespace the caller cannot
read get the same refusal (`errors.unknown_source`), whose suggestions are ranked over
the readable names alone; an inactive source is refused as a missing one. A kind that no
readable source has selects nothing and is not refused. A source's documents carry
`source:<name>` in its own namespace and `source-id:<id>` in its namespace's mirror
(`sources.home`), so the filter keeps a row whose namespace and one of whose tags make
such a pair: a name is unique only in its namespace, so a tag alone would keep another
namespace's source of that name. No source name reaches a statement. A source a worker
paused is still selected: pausing stops its syncs, not its documents.
"""

from __future__ import annotations

import difflib
from collections.abc import Sequence
from dataclasses import dataclass

from server.core.errors import NEAREST_SOURCES_MAX, LimitExceededError, unknown_source
from server.knowledge.domain.sources import KnowledgeSource, has_home, home
from server.knowledge.store import sources as store
from server.settings import settings


@dataclass(frozen=True)
class SourceSelection:
    """The sources a search keeps documents of: active, in namespaces the caller reads."""

    sources: tuple[KnowledgeSource, ...]
    # Where their documents live and the tag that marks them there, one (namespace, tag)
    # per source, sorted (`sources.home`); empty selects no document.
    homes: tuple[tuple[str, str], ...]
    # The namespaces they are registered on.
    namespaces: frozenset[str]


def check_limits(*, top_k: int, sources: Sequence[str], kinds: Sequence[str]) -> None:
    """Refuse a `top_k` past `search_top_k_max`, or more `sources` or `kinds` than
    `search_sources_max`, each naming its setting."""
    if top_k > (cap := settings.search_top_k_max):
        raise LimitExceededError(field="top_k", setting="search_top_k_max", limit=cap, sent=top_k)
    cap = settings.search_sources_max
    for field, sent in (("sources", sources), ("kinds", kinds)):
        if len(sent) > cap:
            raise LimitExceededError(
                field=field, setting="search_sources_max", limit=cap, sent=len(sent)
            )


async def resolve(
    org: str,
    readable: Sequence[str],
    *,
    sources: Sequence[str],
    kinds: Sequence[str],
    refuse: bool = True,
) -> SourceSelection | None:
    """The active sources of `readable` that `sources` and `kinds` name, both holding;
    None when neither is sent. The first name of `sources` that no readable active source
    has is refused, before any other read; with `refuse` off it selects nothing, as on a
    later page of a listing, which serves what is left and says the listing changed. A
    mirrored source whose mirror is not known yet holds no copy to keep."""
    if not sources and not kinds:
        return None
    active = await store.active_sources_in(org, list(readable))
    if refuse:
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
    homes = sorted({home(s) for s in chosen if has_home(s)})
    return SourceSelection(chosen, tuple(homes), frozenset(s.namespace for s in chosen))


__all__ = ["SourceSelection", "check_limits", "resolve"]
