"""The `catalog` section of `search.query` and the index it ranks (docs/features/knowledge.md,
Catalogue hits).

Each card of a namespace has one line in `loom.knowledge_catalog_index`, with its vector
(`catalog.index_lines`): a source's name, kind, mode, quality tier and the first sentence
of its description, and the name and description of each of at most
`catalog.INDEX_ITEMS_PER_SOURCE` items of a source shown to every reader of the namespace.
A mirrored source's items get no line, and past INDEX_LINES_MAX lines a namespace's items
get none either, every card keeping its own. A refresh writes what changed: a line stored
with the same text, model and width is not embedded again, a text another card of the
namespace already embedded reuses that vector, and a card no longer listed gets a
tombstone, purged TOMBSTONE_KEEP_DAYS later. It runs under the namespace's
index lease, after a card's text changes and a source is added or removed, and once per
namespace in each governance pass, which turns every line of an inactive namespace into a
tombstone; one that fails or runs out of time keeps the lines it has, and the next goes
on. Nothing is written until every live replica runs the index table's migration, so
every build that erases a namespace deletes its lines.

The section admits a line whose card the query names exactly (its name or key is the
query or one of its words) or whose cosine similarity to the query reaches
`mcp_loom_search_catalog_min_similarity`; the words a line shares with the query only
order it. Exact names come first, then the reciprocal rank fusion of similarity and
shared words. A line is served only through the card its reader is shown
(`catalog.cards_for`, or a provider's card): a card or item the reader may not see is left
out and counted nowhere. A query that cannot be embedded gets the cards it names exactly,
and the leg is partial.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import re
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any

from server.auth import machines
from server.core import governance_journal, leases
from server.core.background import detached_task, register_deferred_task
from server.core.ch import query_tag
from server.core.datetimes import utc_now
from server.core.errors import error_code, error_kind
from server.core.hashing import sha256_text
from server.core.read_envelope import LegCoverage, NextCall, fanout_leg
from server.embedding import get_embedder
from server.embedding.bound import bounded_embed
from server.embedding.embedder import emitted_embedding_dim
from server.knowledge.api.models_catalog import CatalogCard
from server.knowledge.app import catalog
from server.knowledge.app.search import RRF_K
from server.knowledge.domain.catalog_card import (
    INDEX_CARD_TYPES,
    INDEX_LINE_MAX,
    IndexCardType,
    card_of_key,
    card_uri,
    first_sentence,
    rung_text,
)
from server.knowledge.store import catalog as catalog_store
from server.knowledge.store import sources as source_store
from server.knowledge.store.catalog import IndexEntry
from server.llm import customer
from server.memory.api.models_loom_search import CatalogSearchHit
from server.memory.app.loom_search.sections import SearchPlan, SectionResult, filter_skip
from server.memory.app.search import date_window
from server.settings import settings

log = logging.getLogger(__name__)

ROUTE = "catalog.index.refresh"
SECTION = "catalog"
FETCH_OP = "knowledge.get"
CANDIDATE_MAX = 200  # not a setting: index rows one section read ranks
CARDS_PER_HIT = 3  # not a setting: ranked rows read as cards per hit asked, for those not shown
NAMES_MAX = 32  # not a setting: the query's words matched as names, and as shared words
TERM_MIN = 3  # not a setting: a shorter word orders no line
INDEX_EMBED_BATCH = 64  # not a setting: lines one embed call takes
# not a setting: lines of one namespace, its cards' own first; past it the rest is not
# indexed, which bounds the vectors one search compares in the namespace
INDEX_LINES_MAX = 2_000
TOMBSTONE_KEEP_DAYS = 30  # not a setting: a removed card's line is purged this long after removal
PURGE_KEYS_MAX = 1_000  # not a setting: keys one purge statement names
INDEX_LEASE_TTL_S = 60  # not a setting: how long the lease of a refresher that died holds on
REFRESH_BOUND_S = 20.0  # not a setting: one refresh's embedding time; the next one goes on
# The cards of a source, which `catalog.cards_for` reads; a provider reads the others.
_SOURCE_TYPES = frozenset({"source", "item"})
# Punctuation around a query word, which a name it matches does not hold.
_EDGE = "\"'`.,;:!?()[]{}<>"
_TERM_RE = re.compile(r"\w[\w.-]*\w|\w")


@dataclass(frozen=True, slots=True)
class RankedCard:
    """One index line the query matched, as the section ranks it."""

    namespace: str
    card_type: IndexCardType
    card_key: str
    name: str
    item_key: str = ""
    similarity: float | None = None  # None when the query had no vector
    lexical: int = 0  # the query's words the line holds
    exact: bool = False
    score: float = 0.0

    @property
    def card(self) -> str:
        """The card a hit fetches: an item's source."""
        return card_of_key(self.card_key, self.item_key)

    @property
    def key(self) -> str:
        """The card's key in `rank`'s scores and its `prior`:
        `<namespace>:<card_type>:<card_key>`. The namespace is part of it, since a search
        over several namespaces can rank a card of the same type and key in each."""
        return f"{self.namespace}:{self.card_type}:{self.card_key}"


def exact_names(query: str) -> list[str]:
    """The names a query matches exactly: the lowered query and each of its words, the
    punctuation around a word left out, at most NAMES_MAX."""
    whole = " ".join(query.lower().split())
    words = (w.strip(_EDGE) for w in whole.split())
    return list(dict.fromkeys(n for n in (whole, *words) if n))[:NAMES_MAX]


def terms(query: str) -> list[str]:
    """The lowered words of a query that order the lines holding them."""
    found = (t for t in _TERM_RE.findall(query.lower()) if len(t) >= TERM_MIN)
    return list(dict.fromkeys(found))[:NAMES_MAX]


def candidate(row: Mapping[str, Any]) -> RankedCard | None:
    """A candidate row of `search_index` or `search_exact`; None for a card type this
    build does not serve. A row with no `similarity` was matched with no vector, by an
    exact name."""
    card_type = str(row["card_type"])
    if card_type not in INDEX_CARD_TYPES:
        return None
    similarity = row.get("similarity")
    return RankedCard(
        namespace=str(row["namespace"]),
        card_type=card_type,
        card_key=str(row["card_key"]),
        name=str(row["name"]),
        item_key=str(row["item_key"]),
        similarity=None if similarity is None else float(similarity),
        lexical=int(row["lexical"]),
        exact=bool(row.get("exact", True)),
    )


def _place(c: RankedCard) -> tuple[str, str, str]:
    return c.namespace, c.card_type, c.card_key


def rank(
    cards: Sequence[RankedCard],
    *,
    min_similarity: float,
    prior: Mapping[str, float] | None = None,
) -> list[RankedCard]:
    """The admitted `cards`, best first. A card is admitted when it is named exactly or
    its similarity reaches `min_similarity`: shared words alone admit none, or a common
    word would bring every card. Its score is the reciprocal rank fusion of its rank by
    similarity and, when it shares a word with the query, by shared words (RRF_K), plus
    its `prior` by `key`. Exact names first, then by score, then by namespace, type and
    key."""
    kept = [
        c for c in cards if c.exact or (c.similarity is not None and c.similarity >= min_similarity)
    ]
    score = {c.key: (prior or {}).get(c.key, 0.0) for c in kept}
    similar = sorted(
        (c for c in kept if c.similarity is not None),
        key=lambda c: (-(c.similarity or 0.0), _place(c)),
    )
    shared = sorted((c for c in kept if c.lexical > 0), key=lambda c: (-c.lexical, _place(c)))
    for ordered in (similar, shared):
        for position, c in enumerate(ordered, 1):
            score[c.key] += 1.0 / (RRF_K + position)
    ranked = (replace(c, score=score[c.key]) for c in kept)
    return sorted(ranked, key=lambda c: (not c.exact, -c.score, _place(c)))


class CatalogSection:
    """The catalogue cards the query names or means, over the fan-out's namespaces. It
    needs words, and a request that filters by literal text, tags, dates or review is
    left out: a card holds none of them."""

    name = SECTION

    def applies(self, plan: SearchPlan) -> LegCoverage | None:
        if not plan.query.strip():
            return LegCoverage(leg=self.name, state="skipped", reason="no_query")
        asked = plan.input
        if asked.reviewed_only or asked.tags or asked.exclude_tags or date_window.asked(asked):
            return LegCoverage(leg=self.name, state="skipped", reason="filtered_out")
        return filter_skip(self.name, plan)

    async def run(self, plan: SearchPlan) -> SectionResult:
        hits, failed = await search(plan.org, plan.namespaces, plan.query, top_k=plan.top_k)
        leg = fanout_leg(self.name, plan.namespaces_skipped)
        if failed:  # the exact names alone; the namespaces the fan-out left unread stay named
            leg.state, leg.reason = "partial", failed
        return SectionResult(self.name, {"results": hits}, leg)


async def search(
    org: str, namespaces: Sequence[str], query: str, *, top_k: int
) -> tuple[list[CatalogSearchHit], str | None]:
    """At most `top_k` hits of `query` over `namespaces`, as the request's principal is
    shown them, and the error code of an embed that failed (None when it did not)."""
    names, words = exact_names(query), terms(query)
    floor = float(settings.mcp_loom_search_catalog_min_similarity)
    embedder = get_embedder()
    failed: str | None = None
    try:
        vector = await bounded_embed(embedder, query)
    except Exception as e:  # noqa: BLE001 — a query with no vector still finds the cards it names
        failed = error_code(e)
        rows = await catalog_store.search_exact(
            org, namespaces, names=names, terms=words, cap=CANDIDATE_MAX
        )
    else:
        rows = await catalog_store.search_index(
            org,
            namespaces,
            vector,
            names=names,
            terms=words,
            model=embedder.model_name,
            floor=floor,
            cap=CANDIDATE_MAX,
        )
    found = [c for r in rows if (c := candidate(r)) is not None]
    ranked = rank(found, min_similarity=floor)[: CARDS_PER_HIT * top_k]
    return await _served(org, ranked, top_k), failed


async def _source_cards(
    org: str, namespaces: Sequence[str], sources: Sequence[str], *, items: bool
) -> list[CatalogCard]:
    """The cards of `sources` as the reader is shown them: with their items when `items`,
    else the parts a hit shows alone, which read no item, count or mirror."""
    if not sources:
        return []
    return await catalog.cards_for(
        org,
        namespaces,
        sources=sources,
        include_items=items,
        parts=frozenset({"items", "mode"} if items else {"mode"}),
    )


async def _provided(org: str, namespaces: Sequence[str], wanted: bool) -> list[CatalogCard]:
    return await catalog.provided_cards(org, namespaces) if wanted else []


async def _served(org: str, ranked: Sequence[RankedCard], top_k: int) -> list[CatalogSearchHit]:
    """The first `top_k` of `ranked` the reader is shown, each from its card."""
    if not ranked:
        return []
    namespaces = sorted({r.namespace for r in ranked})
    itemed = sorted({r.card for r in ranked if r.card_type == "item"})
    alone = sorted({r.card for r in ranked if r.card_type == "source"} - set(itemed))
    with_items, plain, provided = await asyncio.gather(
        _source_cards(org, namespaces, itemed, items=True),
        _source_cards(org, namespaces, alone, items=False),
        _provided(org, namespaces, any(r.card_type not in _SOURCE_TYPES for r in ranked)),
    )
    sources = {(c.namespace, c.name): c for c in [*plain, *with_items]}
    others = {(c.namespace, c.name): c for c in provided}
    hits: list[CatalogSearchHit] = []
    for r in ranked:
        held = sources if r.card_type in _SOURCE_TYPES else others
        card = held.get((r.namespace, r.card))
        if card is not None and (hit := _hit(r, card)) is not None:
            hits.append(hit)
            if len(hits) == top_k:
                break
    return hits


def _operation_hit(r: RankedCard, card: CatalogCard) -> CatalogSearchHit | None:
    """The hit of an operation's line from its live source's card, whose `next` calls the
    operation with its golden parameters; None when the card does not list it, as for an
    operation the reader's role or subject is not admitted to."""
    ops = card.live.operations if card.live is not None else []
    op = next((o for o in ops if o.id == r.item_key), None)
    if op is None:
        return None
    return CatalogSearchHit(
        type="operation",
        name=op.address,
        namespace=card.namespace,
        kind=op.kind,
        description=first_sentence(op.description or op.title, INDEX_LINE_MAX) or None,
        mode=rung_text(card.mode.computed) if card.mode is not None else None,
        state=card.state,
        probe_state=op.probe_state,
        next=op.example,
    )


def _hit(r: RankedCard, card: CatalogCard) -> CatalogSearchHit | None:
    """The hit of `r` from the card its reader is shown; None for an item or an operation
    it is not."""
    if r.card_type == "operation":
        return _operation_hit(r, card)
    name, description, full = card.name, card.description, True
    if r.item_key:
        item = next((i for i in card.items if i.key == r.item_key), None)
        if item is None:
            return None
        name, description, full = item.name, item.description, item.visibility == "full"
    return CatalogSearchHit(
        type=r.card_type,
        name=name,
        namespace=card.namespace,
        kind=card.kind,
        description=first_sentence(description, INDEX_LINE_MAX) if full and description else None,
        mode=rung_text(card.mode.computed) if full and card.mode is not None else None,
        state=card.state,
        next=NextCall(
            op=FETCH_OP,
            arguments={
                "source_uri": card_uri(card.namespace, card.name),
                "namespace": card.namespace,
            },
        ),
    )


def index_lease(org: str, namespace: str) -> str:
    return f"catalog-index:{org}:{namespace}"


@asynccontextmanager
async def index_leases(
    org: str, namespaces: Sequence[str], *, wait_s: float
) -> AsyncIterator[None]:
    """Hold every namespace's index lease, waiting up to `wait_s` for each: a refresh that
    read a namespace before its sources went then writes nothing beside the block."""
    names = [index_lease(org, ns) for ns in dict.fromkeys(namespaces)]
    async with leases.cluster_leases(names, ttl_s=INDEX_LEASE_TTL_S, wait_s=wait_s):
        yield


async def refresh_index(
    org: str, namespace: str, *, stop_at: float | None = None, retired: bool = False
) -> bool:
    """The namespace's index brought to its cards under its index lease, embedding until
    REFRESH_BOUND_S from now or `stop_at` (monotonic), whichever is first. A `retired`
    namespace, one whose directory row is inactive, has no card: each of its lines becomes
    a tombstone, with no card read and nothing embedded. Its directory row is read again
    under the lease, and a namespace active again by then is refreshed as one. False, with
    nothing read, until every live replica runs the index table's migration, and while
    another refresh holds the lease. A read, an embed or a write that fails raises,
    keeping the lines written so far."""
    with query_tag(ROUTE), customer.for_org(org, namespace=namespace):
        if not await machines.fleet_at_cached(catalog_store.INDEX_MIGRATION):
            return False
        bound = time.monotonic() + REFRESH_BOUND_S
        try:
            async with leases.cluster_lease(index_lease(org, namespace), ttl_s=INDEX_LEASE_TTL_S):
                stop = bound if stop_at is None else min(bound, stop_at)
                # The caller read the directory row before the lease: a namespace restored
                # since has its cards again.
                if retired:
                    retired = bool(await source_store.inactive_namespaces([(org, namespace)]))
                await _refresh(org, namespace, stop, retired=retired)
        except leases.LeaseBusy:
            return False
    return True


def _stored(entry: IndexEntry | None, line: catalog.IndexLine, model: str, dim: int) -> bool:
    """Whether `entry` holds `line` as `model` embeds it now."""
    return (
        entry is not None
        and not entry.removed
        and entry.line_sha256 == sha256_text(line.line)
        and entry.model == model
        and entry.dim == dim
        and (entry.name, entry.source_id, entry.item_key)
        == (line.name, line.source_id, line.item_key)
    )


async def _refresh(org: str, namespace: str, stop_at: float, *, retired: bool) -> None:
    """Tombstones first, then the purge of old ones, then each changed line: those whose
    text has a stored vector, then the rest, one embed call and one write per
    INDEX_EMBED_BATCH texts, none started past `stop_at`."""
    lines = [] if retired else (await catalog.index_lines(org, namespace))[:INDEX_LINES_MAX]
    want = {(line.card_type, line.card_key): line for line in lines}
    have = await catalog_store.read_index(org, namespace)
    gone = [k for k, entry in have.items() if k not in want and not entry.removed]
    await catalog_store.write_index(
        [
            catalog_store.index_row(org, namespace, card_type=t, card_key=k, name="", removed=True)
            for t, k in gone
        ]
    )
    cutoff = utc_now() - timedelta(days=TOMBSTONE_KEEP_DAYS)
    old = [k for k, e in have.items() if e.removed and k not in want and e.written_at < cutoff]
    with governance_journal.not_journalled("knowledge.catalog_index_purge"):
        await catalog_store.purge_index_tombstones(
            org, namespace, old[:PURGE_KEYS_MAX], cutoff=cutoff
        )
    if not want:
        return
    embedder = get_embedder()
    # The width the model emits, probed once in a process that did not at boot: the
    # configured one may be stale, and a line stored at another width is embedded again.
    model, dim = embedder.model_name, await emitted_embedding_dim()
    by_text: dict[str, list[catalog.IndexLine]] = defaultdict(list)
    for key, line in want.items():
        if not _stored(have.get(key), line, model, dim):
            by_text[line.line].append(line)
    if not by_text:
        return
    shas = {text: sha256_text(text) for text in by_text}
    stored = await catalog_store.vectors_by_line(
        org, namespace, model=model, dim=dim, shas=list(shas.values())
    )
    reused = {text: stored[sha] for text, sha in shas.items() if sha in stored}
    await _write(org, namespace, by_text, reused, model)
    for batch in itertools.batched([t for t in by_text if t not in reused], INDEX_EMBED_BATCH):
        if time.monotonic() >= stop_at:
            return
        vectors = await embedder.embed_many(list(batch))
        await _write(org, namespace, by_text, dict(zip(batch, vectors, strict=True)), model)


async def _write(
    org: str,
    namespace: str,
    by_text: Mapping[str, Sequence[catalog.IndexLine]],
    vectors: Mapping[str, Sequence[float]],
    model: str,
) -> None:
    """The rows of every line whose text `vectors` holds."""
    await catalog_store.write_index(
        [
            catalog_store.index_row(
                org,
                namespace,
                card_type=line.card_type,
                card_key=line.card_key,
                name=line.name,
                source_id=line.source_id,
                item_key=line.item_key,
                line=line.line,
                model=model,
                embedding=vector,
            )
            for text, vector in vectors.items()
            for line in by_text[text]
        ]
    )


async def _refresh_noted(org: str, namespace: str) -> None:
    try:
        await refresh_index(org, namespace)
    except Exception as e:  # noqa: BLE001 — a failed refresh keeps the old lines; the governance pass refreshes again
        log.warning("catalogue index: not refreshed after a change: %s", error_kind(e))


def start_refresh(org: str, namespace: str) -> None:
    """The namespace's index refreshed beside the call that changed a card, which does not
    wait. The refresh belongs to no request."""
    register_deferred_task(detached_task(_refresh_noted(org, namespace), name="catalog-index"))
