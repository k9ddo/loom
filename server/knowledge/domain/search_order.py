"""The order of a document search: which order a request is served in, what a search
ordered by date serves of the options it was sent, and the key its hits are ordered by.
Pure: no I/O.

A search ordered by date reads by words alone, newest first, so it serves `search_mode`
as lexical, with no reranker and no span narrowing, and names each clamp in `applied`.
A word is any run of letters or digits (`recent_words`). Without a word in its query it
lists what a literal or a filter names (`LISTING_FILTERS`), and with none of them it is
refused, naming `knowledge.list`.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

from server.core.bm25 import MIN_TERM_LEN, query_tokens
from server.core.errors import (
    GlossaryNeedsLexicalError,
    GlossaryOrderRecentError,
    OrderRecentNeedsAWordError,
)
from server.core.read_envelope import Applied, RerankLeg

# The `source` of a hit ordered by date. Its `distance` is no cosine, so it is not the
# `knowledge` marker the retrieval-quality metrics read a similarity from.
UNSCORED_SOURCE = "knowledge_recent"
# The largest `doc_version` its `UInt64` column holds.
LAST_VERSION = 2**64 - 1

Order = Literal["relevance", "recent"]

# The request fields that say which documents a search with no word in its query lists.
LISTING_FILTERS: tuple[str, ...] = (
    "contains",
    "sources",
    "kinds",
    "uri_prefix",
    "tags",
    "since",
    "until",
)
# The op that reads documents by date with none of them.
LIST_OP = "knowledge.list"
NEEDS_A_WORD = (
    "Put a word to match in the query, send contains, or filter by sources, kinds, "
    "uri_prefix, tags, since or until; to read documents by date without any, use "
    "knowledge.list."
)


class Listing(Protocol):
    """The fields of a search request that `LISTING_FILTERS` names."""

    @property
    def contains(self) -> str | None: ...
    @property
    def sources(self) -> Sequence[str]: ...
    @property
    def kinds(self) -> Sequence[str]: ...
    @property
    def uri_prefix(self) -> Sequence[str]: ...
    @property
    def tags(self) -> Sequence[str]: ...
    @property
    def since(self) -> datetime | None: ...
    @property
    def until(self) -> datetime | None: ...


def recent_words(query: str) -> list[str]:
    """The words of `query` a search ordered by date matches, any one of them: those of
    `MIN_TERM_LEN` bytes or more, as the lexical leg's, or, when it holds none, its
    shorter ones, so a query such as `UI` is matched and not read as one with no word."""
    return query_tokens(query, min_len=MIN_TERM_LEN) or query_tokens(query, min_len=1)


def listing_filters(request: Listing) -> tuple[str, ...]:
    """The `LISTING_FILTERS` `request` sets, in that order. A blank `contains` is already
    None (the request models drop it)."""
    return tuple(name for name in LISTING_FILTERS if getattr(request, name) not in (None, [], ()))


def needs_a_word() -> OrderRecentNeedsAWordError:
    """The one refusal both search ops raise for a listing with nothing to list by. Its
    `admits` reads `LISTING_FILTERS`, so a filter added there is admitted and named with
    no other change."""
    return OrderRecentNeedsAWordError(NEEDS_A_WORD, list_op=LIST_OP, admits=list(LISTING_FILTERS))


def order_for(
    *, tokens: Sequence[str], filters: Sequence[str], requested: Order | None
) -> tuple[Order, Applied | None]:
    """`search.query`'s order: with a word in the query, the one sent, else relevance; with
    none, recent under a filter (`filters`, the `LISTING_FILTERS` set), named in `applied`
    unless the request sent recent; with neither, refused."""
    if tokens:
        return requested or "relevance", None
    if not filters:
        raise needs_a_word()
    if requested == "recent":
        return "recent", None
    return "recent", Applied(field="order", requested=requested, served="recent", reason="no_query")


def check_recent(*, tokens: Sequence[str], filters: Sequence[str]) -> None:
    """Refuse a search ordered by date with no word in its query and no filter: it
    would name no document to list."""
    if not tokens and not filters:
        raise needs_a_word()


@dataclass(frozen=True)
class RecentClamp:
    """What a search ordered by date serves of the options it was sent: `search_mode`
    lexical and no `narrow_spans`, each clamp in `applied`, and the reranker it skipped
    (`rerank`, None when none would have applied)."""

    applied: tuple[Applied, ...]
    rerank: RerankLeg | None


def clamp_recent(
    *, search_mode: str, endpoint: str, rerank_sent: str, narrow_spans: bool
) -> RecentClamp:
    """The clamps of a search ordered by date sent `search_mode` (sent or defaulted),
    `rerank_sent` (the request's `rerank`, "" for none), `narrow_spans`, and whose
    reranker would have been `endpoint` ("" for none: the request's, else the
    deployment's default). `search_mode` is named whenever the served lexical differs
    from it, `rerank` when the request named a reranker, and `narrow_spans` when it was
    sent true."""
    applied: list[Applied] = []
    reason = "order_recent"
    if search_mode != "lexical":
        applied.append(
            Applied(field="search_mode", requested=search_mode, served="lexical", reason=reason)
        )
    if rerank_sent not in ("", "none"):
        applied.append(Applied(field="rerank", requested=rerank_sent, served="none", reason=reason))
    if narrow_spans:
        applied.append(Applied(field="narrow_spans", requested=True, served=False, reason=reason))
    skipped = RerankLeg(endpoint=endpoint, state="skipped", reason=reason) if endpoint else None
    return RecentClamp(tuple(applied), skipped)


def check_glossary(*, search_mode: str, order: str) -> None:
    """Refuse `glossary` where it cannot add a passage, each message naming the fix
    first: its pass is lexical, and its passages go after the ordinary hits, which a
    page in date order has no place for."""
    if search_mode == "semantic":
        raise GlossaryNeedsLexicalError(
            'Set search_mode to "hybrid" or "lexical", or leave out glossary. The '
            "glossary adds passages from a lexical pass, which a semantic search does "
            "not run."
        )
    if order == "recent":
        raise GlossaryOrderRecentError(
            'Set order to "relevance", or leave out glossary. The glossary places its '
            "passages after the ordinary hits, and a search ordered by date would no "
            "longer be in date order."
        )


def newest_first(
    dated_at: datetime | None, namespace: str, source_uri: str, doc_version: int
) -> tuple[datetime, str, str, int]:
    """The key the order statement sorts its rows by, for a merge of the pages it
    ordered and for a position in the order (`search_cursor.Position`): largest first
    is newest first, then namespace, address and document version descending."""
    return (dated_at or datetime.min, namespace, source_uri, doc_version)


def copy_position(
    dated_at: datetime | None, namespace: str, source_uri: str
) -> tuple[datetime, str, str, int]:
    """A mirrored copy's place in the order, under the namespace and address it is
    served at: before every row of that address and second. A mirror row's version is
    not on the counter of the document stored at that address, and no read tells a
    later page which copies answered, so a copy is placed by its date and address
    alone. With the largest version, a position at any row of its address and second
    is at or after the copy: a page that ended there has passed every copy of it."""
    return newest_first(dated_at, namespace, source_uri, LAST_VERSION)


__all__ = [
    "LAST_VERSION",
    "LISTING_FILTERS",
    "LIST_OP",
    "UNSCORED_SOURCE",
    "Listing",
    "Order",
    "RecentClamp",
    "check_glossary",
    "check_recent",
    "clamp_recent",
    "copy_position",
    "listing_filters",
    "needs_a_word",
    "newest_first",
    "order_for",
    "recent_words",
]
