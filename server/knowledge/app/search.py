"""knowledge.search's legs over `loom.chunks`: the vector leg, the BM25 lexical leg,
the exact-key leg and the literal leg, each under the same filters (tags required and
excluded, recency, the document's date, URI prefix, session, class, format, block type,
every word of the query, a literal string), and their reciprocal-rank fusion, the
literal leg's matches first. A search ordered by date runs the lexical leg alone, newest
document first. The vector leg of an unfiltered request reads a namespace's verified
vector index where it has one (`vector_index_read`).
"""

from __future__ import annotations

import asyncio
import dataclasses
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, TypedDict

from server.core.ch import set_query_tag
from server.core.datetimes import parse_iso_dt
from server.core.past_time import bound_time
from server.core.repo_base import _default_client
from server.core.tag_sql import exact_tag_filter, tag_where
from server.core.vectors.search_settings import vector_search_settings
from server.knowledge.app import copy_freshness
from server.knowledge.domain import source_fields
from server.knowledge.domain.assigned_source import counted_columns
from server.knowledge.domain.chunk_metadata import read_structure
from server.knowledge.domain.date_range import DateRange
from server.knowledge.domain.docset import DocSetFilter, docset_sql, literal_any
from server.knowledge.domain.live_chunks import live_chunk_at_sql, live_chunk_sql
from server.knowledge.domain.search_cursor import Position
from server.knowledge.domain.search_order import newest_first
from server.knowledge.store import lexical, source_candidates
from server.observability import degradations


class _CHClient(Protocol):
    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = ...,
        *,
        settings: dict[str, Any] | None = ...,
    ) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class HybridSearchQuery:
    org: str
    # Every namespace the statement reads, in one `namespace IN` range set.
    namespaces: tuple[str, ...]
    embedding_model: str
    query_vec: list[float]
    top_k: int
    tags: list[str] = field(default_factory=list)
    # Every one of `tags` must be on the chunk, not any one.
    tags_every: bool = False
    # No chunk carrying any one of these tags; empty leaves none out.
    exclude_tags: list[str] = field(default_factory=list)
    # Only chunks written in the last this many seconds (`ingested_at`).
    since_seconds: int | None = None
    # Only chunks of documents dated inside the range (`dated_at`); None = any date.
    dated: DateRange | None = None
    # Only chunks of documents created inside the range (`source_created_at` in the
    # document's metadata), and those that record no creation time, which the render
    # leaves out and counts once the caller's access admitted them; None = any time.
    created: DateRange | None = None
    # Only chunks of documents of the sources a source filter selected: those in one of
    # these namespaces carrying its tag, (namespace, `source:<name>`) or in a mirror
    # (mirror, `source-id:<id>`); empty = no such filter.
    source_homes: tuple[tuple[str, str], ...] = ()
    # Directory scope: keep chunks whose source_uri starts with any of these prefixes.
    # `source_uri` is the sort-key column after embedding_model, so each prefix is a
    # primary-key range, not a scan.
    uri_prefixes: list[str] = field(default_factory=list)
    # Only chunks of documents written in these sessions / of these classes; empty = all.
    session_ids: list[str] = field(default_factory=list)
    source_classes: list[str] = field(default_factory=list)
    # Only chunks written as these document formats (`sql`, `markdown`, ...; '' for text
    # a caller extracted) / of these block types (`sql_statement`, `toml_key`, ...).
    formats: list[str] = field(default_factory=list)
    block_types: list[str] = field(default_factory=list)
    # Exact-key leg input: the query's candidate keys; empty = no exact-key leg.
    keys: list[str] = field(default_factory=list)
    # Lexical leg inputs; empty tokens = no lexical leg.
    tokens: list[str] = field(default_factory=list)
    idfs: list[float] = field(default_factory=list)
    avgdl: float = 0.0
    # Only chunks whose text or context holds every one of these words (`match: "all"`),
    # in every leg; empty = no such filter.
    every_token: list[str] = field(default_factory=list)
    # Only chunks the document-set filter keeps by their text (a literal string, in any
    # case or as a whole identifier), in every leg; the default keeps every chunk.
    docset: DocSetFilter = DocSetFilter()
    # The literal leg's terms, each matched as a whole identifier (`literal_terms`); set
    # in process by a fused search under `literal: "auto"`, no operation carries it.
    # Empty = no literal leg.
    literals: tuple[str, ...] = ()
    # This statement is the literal leg's: only chunks holding one of `literals`.
    literal_leg: bool = False
    # The lexical leg orders by the document's date, newest first, one row per document
    # version, in place of BM25 (`order: "recent"`): it reads no statistics and no vector.
    recent: bool = False
    # The position a later page of a search ordered by date continues from (its
    # `cursor`): only documents that sort after it are read. None reads the first page.
    after: Position | None = None
    # A search ordered by date with neither a word nor a literal: every chunk its filters
    # keep is listed, with no text term.
    list_all: bool = False
    # Only chunks of documents written for no one user (`user_id` is '-'). Set in
    # process, by a read made for the namespace and not for a caller; no operation
    # carries it.
    shared_only: bool = False
    # Rank the vector leg by brute force even where a namespace has a vector index.
    brute_force: bool = False
    # A search at a past record time: the stamp bound the legs read the chunks live at,
    # in the one namespace of `namespaces`. None reads the chunks live now.
    record_ns: int | None = None
    # The lexical leg ranks without reading rows: its hits are keys and scores
    # (`ChunkHit.unread`), and the rows of the fused page are read once it is known
    # (`search_legs.LegPools.read`). Set in process, by a fused search; no operation
    # carries it.
    rows_after_fusion: bool = False
    # Also chunks whose text the original hid; a person's read only. Default reads
    # leave them out in the scope every leg reads (`_common_where`).
    include_hidden: bool = False


@dataclass(frozen=True)
class ChunkHit:
    namespace: str
    source_uri: str
    chunk_idx: int
    content: str
    tags: list[str]
    distance: float
    # The version the chunk was written at: which write inserted it (`pg_serving`).
    doc_version: int = 0
    # Heading breadcrumb from chunk_metadata; () when the document had no headings.
    section_path: tuple[str, ...] = ()
    # Lexical leg: raw BM25 over the query tokens, and the fused ranking score
    # (reciprocal rank of both legs). In semantic mode `score` is the similarity; in
    # lexical mode the BM25 value.
    lexical_score: float = 0.0
    score: float = 0.0
    # When the chunk's document was written; None from a source without it.
    ingested_at: datetime | None = None
    # The document's provenance: the agent and session that wrote it, its class.
    agent: str = "-"
    session_id: str = "-"
    source_class: str = ""
    # The chunk's stored context (title, description, breadcrumb), for a reranker.
    context: str = ""
    # The document revision and format the chunk was written as; for an extracted
    # file's chunk, its blocks' type and where it sits in the source (lines, a key
    # path, ...). 0, '', '' and None when the chunk records none.
    revision: int = 0
    format: str = ""
    block_type: str = ""
    locator: dict[str, Any] | None = None
    # The query's keys this chunk defines or reads (the exact-key leg).
    keys_matched: tuple[str, ...] = ()
    # The chunk's section is labelled noise (`section_value`).
    noise: bool = False
    # A mirrored chunk's stored document, `(mirror, source_uri)`, kept when the hit is
    # renamed to its original namespace and address; None for any other chunk.
    stored_at: tuple[str, str] | None = None
    # The document's date (`dated_at`), on a hit of a search ordered by date; else None.
    dated_at: datetime | None = None
    # A lexical hit of a fused search whose row is not read: it holds its key and its
    # scores, no text, and an infinite distance unless a tie needed the exact one.
    unread: bool = False
    # Why the original hid the chunk's text (`hidden_text.REASONS`); '' for none.
    hidden: str = ""
    # The passages of the chunk's document reads leave out, and the tag-character runs
    # removed from it (`ChunkStructure.hidden_spans`).
    hidden_spans: int = 0
    # Where the chunk's text starts in its document's text, -1 when its metadata records
    # no `char_start`; and the line it starts on, None when it records no `line_start`.
    char_start: int = -1
    line_start: int | None = None
    # How the legs that ranked the chunk matched it (`MatchedBy` values): `words` for the
    # lexical leg, `meaning` for the vector leg, `key` for the exact-key leg, `literal`
    # for the literal leg.
    matched: tuple[str, ...] = ()

    @property
    def section(self) -> str:
        return " > ".join(self.section_path)


RRF_K = 60.0
# What a hit's place in each leg says matched it (`ChunkHit.matched`).
_LEG_MATCH: dict[str, str] = {
    "semantic": "meaning",
    "lexical": "words",
    "keys": "key",
    "literal": "literal",
}


def key_of(hit: ChunkHit) -> source_candidates.VersionKey:
    """A hit's chunk key, its address and version: the key its row is read at."""
    return (hit.namespace, hit.source_uri, hit.chunk_idx, hit.doc_version)


def fused_order(hit: ChunkHit) -> tuple[bool, float, float, str, str, int, int]:
    """The order of a fused list: the literal leg's matches first, then score descending,
    then distance, then the chunk key."""
    return ("literal" not in hit.matched, -hit.score, hit.distance, *key_of(hit))


def fuse_rrf(
    semantic: list[ChunkHit],
    lexical: list[ChunkHit],
    *,
    top_k: int,
    w_lex: float = 1.0,
    keyed: list[ChunkHit] | None = None,
    literal: list[ChunkHit] | None = None,
) -> list[ChunkHit]:
    """Reciprocal-rank fusion of the legs: score = 1/(k + rank_sem) +
    w_lex/(k + rank_lex) + 1/(k + rank_key) + 1/(k + rank_lit), k = 60, over the union
    of candidates. A hit present in one leg only takes that leg's term. The literal leg's
    matches come first (`fused_order`); ties break on distance, then on the chunk key, so
    the order is a function of the inputs. A chunk is keyed by its version too, so two
    versions read as live stay two candidates for the check that keeps one
    (`pg_serving`), not one merged from both. A lexical hit ranked without its row
    (`ChunkHit.unread`) that another leg returns takes that leg's row; one no other leg
    returns stays unread, after the read hits of its score."""
    keyed, literal = keyed or [], literal or []
    by_key: dict[source_candidates.VersionKey, ChunkHit] = {}
    for h in [*semantic, *lexical, *keyed, *literal]:
        key = key_of(h)
        prev = by_key.get(key)
        if prev is None:
            by_key[key] = h
        else:
            # Merge: keep the smaller distance and the larger leg scores.
            by_key[key] = dataclasses.replace(
                prev if h.unread else h,
                distance=min(prev.distance, h.distance),
                section_path=prev.section_path or h.section_path,
                lexical_score=max(prev.lexical_score, h.lexical_score),
                ingested_at=prev.ingested_at or h.ingested_at,
                keys_matched=prev.keys_matched or h.keys_matched,
            )

    def rank(leg: list[ChunkHit]) -> dict[source_candidates.VersionKey, int]:
        return {key_of(h): r + 1 for r, h in enumerate(leg)}

    sem_rank, lex_rank, key_rank, lit_rank = (
        rank(semantic),
        rank(lexical),
        rank(keyed),
        rank(literal),
    )
    fused: list[ChunkHit] = []
    for key, h in by_key.items():
        score = 0.0
        matched: list[str] = []
        if key in lit_rank:
            score += 1.0 / (RRF_K + lit_rank[key])
            matched.append("literal")
        if key in sem_rank:
            score += 1.0 / (RRF_K + sem_rank[key])
            matched.append("meaning")
        if key in lex_rank and h.lexical_score > 0:
            score += w_lex / (RRF_K + lex_rank[key])
            matched.append("words")
        if key in key_rank:
            score += 1.0 / (RRF_K + key_rank[key])
            matched.append("key")
        fused.append(dataclasses.replace(h, score=score, matched=tuple(matched)))
    fused.sort(key=fused_order)
    return fused[:top_k]


def one_leg(leg: str, hits: list[ChunkHit]) -> list[ChunkHit]:
    """`hits`, one leg's page served unfused, each marked with what the leg matched; a
    leg that names no match kind (one ordered by date, whose reads mark their hits with
    `recent_match`) leaves them as they are."""
    match = _LEG_MATCH.get(leg)
    return [dataclasses.replace(h, matched=(match,)) for h in hits] if match else hits


def recent_match(q: HybridSearchQuery) -> tuple[str, ...]:
    """What matched each hit of a search ordered by date: a query word, or with no word
    the literal alone, which the served hit names (`_as_search_hits`)."""
    return ("words",) if q.tokens else ()


def _structure(row: dict[str, Any]) -> dict[str, Any]:
    """The ChunkHit fields of a chunk row beyond its key and provenance: what its
    metadata records (`read_structure`) and why the original hid its text."""
    meta = read_structure(row.get("chunk_metadata"))
    return {
        "char_start": meta.start,
        "line_start": meta.line_start,
        "section_path": meta.section_path,
        "revision": meta.revision,
        "format": meta.format,
        "block_type": meta.block_type,
        "locator": meta.locator,
        "noise": meta.noise,
        "hidden": str(row.get("hidden_reason") or ""),
        "hidden_spans": meta.hidden_spans,
    }


async def hybrid_search(
    q: HybridSearchQuery,
    *,
    ch: _CHClient | None = None,
) -> list[ChunkHit]:
    """The vector leg: the top-K chunks by cosine distance ascending, under the
    request's filters. The namespaces whose vector index the request may read
    (`vector_index_read.plan`) are ranked through it, and every other namespace by the
    scan of `loom.chunks`, the two at once; their lists merge by distance, which both
    compute exactly from the same stored values. An index read that fails or cannot
    fill its page is answered by the scan of its namespaces. What ranked the leg is
    recorded for the request (`vector_index_read.record`).
    """
    ch = ch or _default_client()
    # Imported here: the index read's module reads this one's query, hit and filters.
    from server.knowledge.app import vector_index_read

    plan = await vector_index_read.plan(q, ch)
    if not plan.indexed:
        vector_index_read.record(plan, q.namespaces)
        return await _scan(q, ch)
    rest = tuple(ns for ns in q.namespaces if ns not in plan.indexed)
    through, scanned = await asyncio.gather(
        vector_index_read.page(q, plan.indexed, ch, rows=plan.rows),
        _scan(dataclasses.replace(q, namespaces=rest), ch) if rest else _no_hits(),
    )
    if through is None:
        through = await _scan(dataclasses.replace(q, namespaces=plan.indexed), ch)
        plan = plan.failed()
    vector_index_read.record(plan, q.namespaces)
    hits = [*through, *scanned]
    hits.sort(key=lambda h: (h.distance, h.namespace, h.source_uri, h.chunk_idx, h.doc_version))
    return hits[: q.top_k]


async def _no_hits() -> list[ChunkHit]:
    return []


async def literal_scan(q: HybridSearchQuery, *, ch: _CHClient | None = None) -> list[ChunkHit]:
    """The literal leg: the chunks holding one of `q.literals` as a whole identifier,
    nearest first, `q.top_k` of them. A scan of loom.chunks under that predicate, which
    the text index prunes (`docset.literal_tokens`): no vector index is read, nor its
    read recorded. A failure drops the leg, names it in `degraded` and keeps the search.
    [] without terms, before any statement."""
    if not q.literals:
        return []
    set_query_tag("knowledge.search.literal")
    try:
        return await _scan(dataclasses.replace(q, literal_leg=True), ch or _default_client())
    except Exception as e:  # noqa: BLE001 — an additive leg never fails the search
        literal_dropped(e)
        return []


def literal_dropped(reason: object = "") -> None:
    """Record that a literal leg failed and its search went on without it:
    `knowledge: literal_dropped` in `degraded`, with `reason` (the error, '' for none),
    and the flag in the search's leg report (`lexical_leg.Report.literal_dropped`), which
    the documents leg names."""
    # Imported here: the report's module reads this one's query and hit.
    from server.knowledge.app import lexical_leg

    degradations.partial("knowledge", "literal_dropped", reason)
    lexical_leg.note_literal_dropped()


async def _scan(q: HybridSearchQuery, ch: _CHClient) -> list[ChunkHit]:
    """One vector-ranked scan over loom.chunks with optional tag + recency
    filters. Returns top-K by cosineDistance ascending. An answer that reports
    coverage counts the copies the scan withheld (`copy_freshness.counted_rows`).
    """
    scope, params, held = await _held_where(q, ch)
    where = _leaving_out(scope, params, held)

    async def nearest_rows(counted: tuple[str, str] | None) -> list[dict[str, Any]]:
        filters = where if counted is None else scope
        columns, rows = counted_columns(counted)
        # A statement that counts its withheld copies reads twice the rows.
        limit = q.top_k * (2 if rows else 1)
        sql = f"""
        SELECT
            namespace,
            source_uri,
            chunk_idx,
            doc_version,
            {source_candidates.HIT_FIELDS},
            cosineDistance(embedding, {{q:Array(Float32)}}) AS distance{columns}
        FROM loom.chunks
        WHERE {" AND ".join(filters)}
        ORDER BY distance ASC
        LIMIT {{top_k:UInt32}}{rows}
        {vector_search_settings(limit=limit, table="loom.chunks")}
    """
        return await ch.query_all(sql, params=params, **lexical.text_index_settings(filters))

    rows = await copy_freshness.counted_rows(held, params, int(q.top_k), nearest_rows)
    return [vector_hit(r, float(r["distance"])) for r in rows]


def vector_hit(row: dict[str, Any], distance: float) -> ChunkHit:
    """A hit of the vector leg: a chunk row and its cosine distance from the query."""
    return ChunkHit(
        namespace=row["namespace"],
        source_uri=row["source_uri"],
        chunk_idx=int(row["chunk_idx"]),
        doc_version=int(row["doc_version"]),
        content=row["content"],
        context=row["context"],
        tags=list(row["tags"] or []),
        distance=distance,
        **_structure(row),
        score=1.0 - distance,
        ingested_at=row.get("ingested_at"),
        **_provenance(row),
    )


class _Provenance(TypedDict):
    agent: str
    session_id: str
    source_class: str


def _provenance(row: dict[str, Any]) -> _Provenance:
    return {
        "agent": str(row.get("agent") or "-"),
        "session_id": str(row.get("session_id") or "-"),
        "source_class": str(row.get("source_class") or ""),
    }


async def _where(
    q: HybridSearchQuery, ch: _CHClient, *, other_models: bool = False
) -> tuple[list[str], dict[str, Any]]:
    """The scope and filters of a statement that reads the request's namespaces'
    chunks, without the copies of an assigned source nobody verified within the bound
    (`copy_freshness`). Every such statement takes its WHERE from here or from
    `_held_where` and `_leaving_out`, so none can read without the check. `other_models`
    turns the scope to the chunks no leg reads: those stored under any embedding model
    but the request's."""
    where, params, held = await _held_where(q, ch, other_models=other_models)
    return _leaving_out(where, params, held), params


async def _held_where(
    q: HybridSearchQuery, ch: _CHClient, *, other_models: bool = False
) -> tuple[list[str], dict[str, Any], copy_freshness.Withheld]:
    """`_where` before the term that leaves the withheld copies out, and what that term
    leaves out: a ranked statement that counts them (`copy_freshness.counted_rows`)
    selects the term's positive form instead."""
    where, params = _common_where(q, other_models=other_models)
    return where, params, await copy_freshness.withheld(q.org, q.namespaces, ch=ch)


def _leaving_out(
    where: list[str], params: dict[str, Any], held: copy_freshness.Withheld
) -> list[str]:
    """`where` with the term that leaves out the copies `held` names, bound in `params`."""
    term = held.sql(params)
    return [*where, term] if term else where


def _common_where(
    q: HybridSearchQuery, *, other_models: bool = False
) -> tuple[list[str], dict[str, Any]]:
    params: dict[str, Any] = {
        "org": q.org,
        "nss": list(q.namespaces),
        "model": q.embedding_model,
        "q": q.query_vec,
        "top_k": int(q.top_k),
    }
    # Retirements are read under the models the statement reads: the request's, or at
    # a past time every other one.
    if q.record_ns is None:
        live = live_chunk_sql(namespaces="nss", model="" if other_models else "model")
    else:
        (namespace,) = q.namespaces  # a search at a past time reads one namespace
        models = {"not_model": "model"} if other_models else {"model": "model"}
        live = live_chunk_at_sql(namespace="ns_at", **models)
        params |= {
            "ns_at": namespace,
            "k": q.record_ns,
            "k_s": bound_time(q.record_ns).replace(microsecond=0, tzinfo=None),
        }
    where = [
        "org = {org:String}",
        "namespace IN {nss:Array(String)}",
        f"embedding_model {'!=' if other_models else '='} {{model:String}}",
        "embedding_dim > 0",
        live,
    ]
    # Scope, not a filter: a vector index holds no hidden chunk, so it still serves.
    if not q.include_hidden:
        where.append("hidden = 0")
    filters, bound = _filters(q)
    return where + filters, params | bound


def filtered(q: HybridSearchQuery) -> bool:
    """Whether the request narrows its namespaces' chunks by any filter, or reads them
    as they were live at a past time: a vector index holds the chunks live now."""
    return q.record_ns is not None or bool(_filters(q)[0])


# A document's creation time as its source recorded it, from the metadata every chunk
# carries; NULL when it records none or one that is no time.
_CREATED = (
    "parseDateTime64BestEffortOrNull(JSONExtractString(doc_metadata, "
    f"'{source_fields.CREATED_KEY}'), 0, 'UTC')"
)


def _source_filters(q: HybridSearchQuery) -> tuple[list[str], dict[str, Any]]:
    """The creation range and the source filter's homes of `q`, with their parameters. A
    document with no creation time passes on purpose: the render leaves it out after the
    access check and counts it, so the count holds only what the caller may read. The
    source term names the tags alone first, which the tags bloom index skips granules
    by, then binds each to its namespace: a source name is unique only there."""
    where: list[str] = []
    params: dict[str, Any] = {}
    for side, op in (("since", ">="), ("until", "<=")):
        bound = getattr(q.created, side) if q.created is not None else None
        if bound is not None:
            where.append(f"({_CREATED} IS NULL OR {_CREATED} {op} {{created_{side}:DateTime}})")
            params[f"created_{side}"] = bound
    if q.source_homes:
        where.append(
            "hasAny(tags, {src_tags:Array(String)}) AND hasAny(arrayMap(t -> (namespace, t), "
            "tags), {src_homes:Array(Tuple(String, String))})"
        )
        params["src_tags"] = sorted({tag for _, tag in q.source_homes})
        params["src_homes"] = list(q.source_homes)
    return where, params


def _filters(q: HybridSearchQuery) -> tuple[list[str], dict[str, Any]]:
    """The request's filters on the chunks of its scope, with their parameters: every
    predicate of a leg beside the scope's. A vector index applies none of them."""
    where: list[str] = []
    params: dict[str, Any] = {}
    if q.shared_only:
        where.append("user_id = '-'")
    tag_filter = exact_tag_filter(q.tags, every=q.tags_every, exclude=q.exclude_tags)
    if tag_filter is not None:
        where.append(tag_where(tag_filter, params))
    if q.since_seconds is not None:
        # Counted back from the time a search at a past time reads at.
        read_at = datetime.now(UTC) if q.record_ns is None else bound_time(q.record_ns)
        cutoff = read_at - timedelta(seconds=q.since_seconds)
        where.append("ingested_at >= {since:DateTime}")
        params["since"] = cutoff
    # The source's date, under its own parameter names: `since` above is the write time,
    # and a request may send both.
    if q.dated is not None and q.dated.since is not None:
        where.append("dated_at >= {dated_since:DateTime}")
        params["dated_since"] = q.dated.since
    if q.dated is not None and q.dated.until is not None:
        where.append("dated_at <= {dated_until:DateTime}")
        params["dated_until"] = q.dated.until
    terms, bound = _source_filters(q)
    where, params = where + terms, params | bound
    if q.session_ids:
        where.append("session_id IN {sessions:Array(String)}")
        params["sessions"] = list(q.session_ids)
    if q.source_classes:
        where.append("toString(source_class) IN {classes:Array(String)}")
        params["classes"] = list(q.source_classes)
    if q.block_types:
        where.append(
            "JSONExtractString(chunk_metadata, 'block_type') IN {block_types:Array(String)}"
        )
        params["block_types"] = list(q.block_types)
    if q.formats:
        # Each chunk records the format its document was written as.
        where.append("JSONExtractString(chunk_metadata, 'format') IN {formats:Array(String)}")
        params["formats"] = list(q.formats)
    prefixes = [p for p in (q.uri_prefixes or []) if p]
    if prefixes:
        # One startsWith per prefix, OR-ed: the analyzer turns each into a
        # range over the (…, embedding_model, source_uri) sort key.
        clauses = []
        for i, p in enumerate(prefixes):
            clauses.append(f"startsWith(source_uri, {{pfx{i}:String}})")
            params[f"pfx{i}"] = p
        where.append("(" + " OR ".join(clauses) + ")")
    if q.every_token:
        terms, bound = lexical.every_token(q.every_token)
        where += terms
        params |= bound
    terms, bound = docset_sql(q.docset)
    where, params = where + terms, params | bound
    if q.literal_leg and q.literals:
        clause, bound = literal_any(q.literals)
        where, params = [*where, clause], params | bound
    return where, params


async def lexical_search(
    q: HybridSearchQuery,
    *,
    ch: _CHClient | None = None,
) -> list[ChunkHit]:
    """The lexical leg: Okapi BM25 over the query tokens (`server.core.bm25`; tf and the
    document length both counted in the words of the chunk's context and text) among
    the chunks in which a query token has a positive count, top-K by BM25 descending,
    then by distance, then by key (`lexical_leg.rank`). Each hit also carries its
    cosine distance so fusion has both legs for every candidate; with
    `q.rows_after_fusion` the hits are keys and scores in that order, and no row is
    read. Returns [] when the query has no tokens or the corpus statistics are cold
    (no avgdl yet)."""
    if not q.tokens or not q.idfs or len(q.idfs) != len(q.tokens) or q.avgdl <= 0:
        return []
    # Imported here: the leg's module reads this one's query, hit and filters.
    from server.knowledge.app import lexical_leg

    return (await lexical_leg.rank(q, ch=ch)).hits


@dataclass(frozen=True)
class RecentOrder:
    """One read of the order statement of a search by date: a row per document version
    with its key, `revision` and `dated_at` and no text, newest first, and the position
    of the last row when the statement returned as many as it was asked for, so rows may
    follow it; None when it reached the end."""

    rows: list[dict[str, Any]]
    cut_at: Position | None = None


async def recent_order(q: HybridSearchQuery, *, ch: _CHClient | None = None) -> RecentOrder:
    """The order rows of `recent_page`: `q.top_k` document versions after `q.after`
    that hold a query word, the request's literal, or under `q.list_all` any chunk its
    filters keep (`source_candidates.recent_statement`). The copies it leaves out for
    their state are counted into an open coverage tally. No rows without one of the
    three."""
    if not q.tokens and q.docset.contains is None and not q.list_all:
        return RecentOrder([])
    ch = ch or _default_client()
    scope, params, held = await _held_where(q, ch)
    params["toks"] = q.tokens
    where = _leaving_out(scope, params, held)

    async def read_order(counted: tuple[str, str] | None) -> list[dict[str, Any]]:
        sql, bound = source_candidates.recent_statement(
            where if counted is None else scope,
            params,
            page_k=q.top_k,
            after=q.after,
            held=counted,
            list_all=q.list_all,
        )
        return await ch.query_all(sql, params=bound)

    # An answer that reports coverage counts the copies the order withheld.
    page = await copy_freshness.counted_rows(held, params, int(q.top_k), read_order)
    if not page or len(page) < q.top_k:
        return RecentOrder(page)
    last = page[-1]
    cut_at = newest_first(
        parse_iso_dt(last["dated_at"]),
        last["namespace"],
        last["source_uri"],
        int(last["doc_version"]),
    )
    return RecentOrder(page, cut_at)


@dataclass(frozen=True)
class RecentPage:
    """One read of the lexical leg ordered by date: its hits, and the position of the
    last row the order statement returned, its document version included, when it
    returned as many as it was asked for, so rows may follow it; None when the
    statement reached the end."""

    hits: list[ChunkHit]
    cut_at: Position | None = None


async def recent_page(q: HybridSearchQuery, *, ch: _CHClient | None = None) -> RecentPage:
    """The lexical leg of a search ordered by date: the chunks that hold a query word,
    newest document first, one per document version, `q.top_k` of them, after the
    position `q.after` when the request continues an earlier page. ClickHouse orders,
    cuts and limits the page over the narrow columns
    (`source_candidates.recent_statement`); the hit columns are then read at the page's
    exact keys (`source_candidates.chunks`, 64 a batch), so a row retired between the
    two reads drops out and no other version stands in. No vector is read and no hit
    is scored: its distance is 1 and its score 0. A query with no word reads the chunks
    that hold the request's literal (`contains`), and a listing (`q.list_all`) every chunk
    its filters keep; no hit without one of them."""
    ch = ch or _default_client()
    order = await recent_order(q, ch=ch)
    page, cut_at = order.rows, order.cut_at
    keys = [source_candidates.chunk_key(r) for r in page]
    matched = recent_match(q)
    columns: dict[source_candidates.ChunkKey, dict[str, Any]] = {}
    for start in range(0, len(keys), 64):
        batch = keys[start : start + 64]
        for read in await source_candidates.chunks(
            q.org, q.embedding_model, batch, ch=ch, mirrored=False
        ):
            columns.setdefault(source_candidates.chunk_key(read), read)
    hits = [
        ChunkHit(
            namespace=key[0],
            source_uri=key[1],
            chunk_idx=key[2],
            doc_version=key[3],
            content=columns[key]["content"],
            context=columns[key]["context"],
            tags=list(columns[key]["tags"] or []),
            distance=1.0,
            **_structure(columns[key]),
            ingested_at=columns[key].get("ingested_at"),
            dated_at=parse_iso_dt(ordered["dated_at"]),
            matched=matched,
            **_provenance(columns[key]),
        )
        for ordered, key in zip(page, keys, strict=True)
        if key in columns
    ]
    return RecentPage(hits, cut_at)


async def answered_before(
    q: HybridSearchQuery, addresses: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[ChunkHit]:
    """For the documents of a later page (`addresses`): one live chunk of each version
    of each that matches the query at or before the position `q.after`, as a key with
    no text (`source_candidates.answered_statement`). A document that holds one the
    head check serves answered on an earlier page; a version the head refuses says
    nothing about the document's other versions, so the caller judges every one.
    Nothing without a position."""
    if q.after is None or not addresses:
        return []
    if not q.tokens and q.docset.contains is None and not q.list_all:
        return []
    ch = ch or _default_client()
    where, params = await _where(q, ch)
    sql, params = source_candidates.answered_statement(
        where,
        {**params, "toks": q.tokens},
        after=q.after,
        addresses=addresses,
        list_all=q.list_all,
    )
    return [
        ChunkHit(
            namespace=row["namespace"],
            source_uri=row["source_uri"],
            chunk_idx=int(row["chunk_idx"]),
            content="",
            tags=[],
            distance=1.0,
            doc_version=int(row["doc_version"]),
            revision=int(row["revision"]),
        )
        for row in await ch.query_all(sql, params=params)
    ]


async def keys_search(
    q: HybridSearchQuery,
    *,
    ch: _CHClient | None = None,
) -> list[ChunkHit]:
    """The exact-key leg: chunks whose `keys` (what their blocks define or read: a
    SQL statement's objects, a TOML key path) include one of the query's candidate
    keys, the most keys matched first, then by cosine distance, then by key
    (`lexical_leg.keys_page`). The ranking reads no vector, and the rows and exact
    distances are read at the page's keys. The `keys` bloom index skips the granules
    with none. Returns [] when the query names no key, before any statement."""
    if not q.keys:
        return []
    # Imported here: the leg's module reads this one's query, hit and filters.
    from server.knowledge.app import lexical_leg

    return (await lexical_leg.keys_page(q, ch=ch)).hits
