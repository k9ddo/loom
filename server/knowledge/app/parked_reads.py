"""The document half of a parked page's serve-time check: each parked chunk read again by
its key, at the document version it was served at, under the scope the fresh search would
read with now.

A ref's namespace must still be one the caller reads. A chunk of the namespace's own
documents is read through the fresh search's statement scope (`search._where`), its filters
and the copy freshness check included, so a predicate that scope gains holds on a page too.
A chunk of the repository a code scope added is read under that leg's filters, and a
passage the glossary added under its pass's `match`. A mirrored copy is admitted to the
reader as a search admits one (`ReadPlan.check`), under the original namespace it was
served in, and read at its key once admitted (`hydrate`). These reads run at once. Under
`lifecycle: exclude_archived` a hit archived since the cut is left out, as a search leaves
one out; when the archives cannot be read the hits are served as `include` would serve
them, and the page names it in `applied`, as a search does. The survivors get their
document's fields as a search serves them (`dressed_hits`), each in its parked place, and
what the first answer set on each beside its chunk (`_as_served`). A ref that any step
leaves out fails: a document changed, removed or archived since, an excluded one, a copy
whose access list no longer admits the reader, a read that failed. A page of a search with
`include_hidden` is refused, before any read, to whom the search would refuse it
(`document_rules.require_person`): the page call does not name the field, its list does.
The refusal raises, and the page lists the documents leg `refused`.

A page of a search ordered by date also asks whether its listing changed since the first
page: the digest of the scope it reads (`scope_digest`) and whether a document it lists
was written since (`written_since`).
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import hashlib
import json
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from datetime import datetime
from typing import Any, cast

from server.core import request_work
from server.core.ch import current_query_tag, get_client, query_tag
from server.core.diagnostics import private_work
from server.core.evidence import FoldReason
from server.core.read_envelope import Applied
from server.embedding import get_embedder
from server.identity.app.namespace_lifecycle import reach_of
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, _SearchHit
from server.knowledge.app import (
    bm25,
    document_rules,
    hit_copies,
    hit_documents,
    hit_marks,
    lifecycle,
    search,
    source_access,
)
from server.knowledge.app.knowledge_search import (
    SearchRequest,
    _as_search_hits,
    dressed_hits,
    scoped_query,
)
from server.knowledge.app.readable import readable_subset
from server.knowledge.app.repo_docs import repo_input
from server.knowledge.app.search import ChunkHit
from server.knowledge.app.source_search import hydrate
from server.knowledge.domain import lifecycle as lifecycle_domain
from server.knowledge.domain import mark_notes
from server.knowledge.domain.document_access import public_tags
from server.knowledge.domain.search_order import UNSCORED_SOURCE
from server.knowledge.store import source_candidates
from server.knowledge.store.source_candidates import HIT_FIELDS, ChunkKey, VersionKey

# A parked ref of a document chunk, with its index in the parked list.
Ref = tuple[int, Mapping[str, Any]]
# The keys a keyed chunk read takes at a time.
# not a setting: `source_candidates.chunks_at` refuses more in one statement.
_BATCH = 64
# not a setting: the hex digits of a listing's scope digest
_SCOPE_DIGEST_CHARS = 32


async def serve_parked_chunks(
    input: KnowledgeSearchInput, refs: Sequence[Ref], *, repo_namespace: str = ""
) -> tuple[list[tuple[int, _SearchHit]], int, list[Applied]]:
    """The hits of the parked chunk refs `refs` that the caller reads now, each with its
    ref's index, in the order of `refs`, as `input`'s search serves its hits; how many
    refs failed; and the options served otherwise than `input` asks (`applied`). The own
    documents of `repo_namespace`, the repository a code scope added to the search, are
    read as that leg searched them (`repo_docs.repo_input`). Their scores are left at
    zero: a page serves the order it was parked in."""
    if not refs:
        return [], 0, []
    if input.include_hidden:  # before any read, as the search it continues
        document_rules.require_person("include_hidden")
    # Each hit's alternates are read with it, each under its own index below 0.
    copies = [alt for _, ref in refs for alt in ref.get("alternates") or ()]
    every = [*refs, *((-1 - k, alt) for k, alt in enumerate(copies))]
    readable = await readable_subset(
        input.org, input.namespace, sorted({str(ref.get("ns") or "") for _, ref in every})
    )
    held = [(i, ref) for i, ref in every if ref.get("ns") in readable]
    mirrored = [(i, ref) for i, ref in held if ref.get("stored")]
    model = get_embedder().model_name
    plan = await source_access.prepare(input.org, readable) if mirrored else None
    own = [(i, r) for i, r in held if not r.get("stored")]
    repo = [(i, r) for i, r in own if repo_namespace and r["ns"] == repo_namespace]
    searched = [(i, r) for i, r in own if r["ns"] != repo_namespace]
    reads = [_own_chunks(input, model, [(i, r) for i, r in searched if not _named(r)])]
    if named := [(i, r) for i, r in searched if _named(r)]:
        # The glossary's pass wants any of the names' words, not every word of the query.
        reads.append(_own_chunks(input.model_copy(update={"match": "any"}), model, named))
    if repo:
        reads.append(_own_chunks(repo_input(input, repo_namespace), model, repo))
    if plan is not None:
        reads.append(_mirrored_chunks(plan, model, mirrored))
    chunks = {i: chunk for read in await asyncio.gather(*reads) for i, chunk in read.items()}
    order = [(i, chunks[i]) for i, _ in refs if i in chunks]
    by_index = dict(refs)
    with private_work() if plan is not None and plan.marked else nullcontext():
        hits = _as_search_hits([(chunk.namespace, [chunk]) for _, chunk in order])
        index_of: dict[int, int] = {}
        for hit, (i, _) in zip(hits, order, strict=True):
            index_of[id(hit)] = i
            _as_served(hit, by_index[i], recent=input.order == "recent")
        # As a search: an option but `include` reads the archives before the other reads,
        # and `exclude_archived` leaves out a hit archived since the cut (it fails), or
        # with the archives unread serves it and says so. `down_rank` ordered the parked
        # list, so a page does not apply it again.
        option = input.lifecycle
        reach = reach_of(input.org)
        lmap = None if option == "include" else await lifecycle.read(input.org, hits, reach)
        applied: list[Applied] = []
        if option == "exclude_archived":
            if lmap is None:
                applied.append(lifecycle_domain.unread(option))
            else:
                hits, _, _ = lifecycle_domain.apply(
                    hits, option, functools.partial(lifecycle.archive_for, lmap=lmap)
                )
        hits = await dressed_hits(
            input,
            hits,
            documents=True,
            lmap=lmap,
            read_lifecycles=option == "include",
            proofs=None,
            keep_order=True,
        )
        served = [(index_of[id(hit)], hit) for hit in hits]
        await _with_alternates(input, served, refs, chunks)
    return served, len(refs) - len(served), applied


async def _with_alternates(
    input: KnowledgeSearchInput,
    served: Sequence[tuple[int, _SearchHit]],
    refs: Sequence[Ref],
    chunks: Mapping[int, ChunkHit],
) -> None:
    """Give each served hit the alternates its ref parked that the caller reads now,
    checked as the hit was: each one's chunk read under the same scope and admission
    (`chunks`, by its index below 0), its document read again (`hit_documents.fill`,
    which takes off a copy past the withhold bound), and under `lifecycle:
    exclude_archived` one archived since left out. An alternate that fails is left out
    and counted nowhere, as a copy the search could not read."""
    kept = dict(served)
    owners = [
        (i, str(alt.get("why") or "")) for i, ref in refs for alt in ref.get("alternates") or ()
    ]
    read = [(-1 - k, owner) for k, owner in enumerate(owners) if -1 - k in chunks]
    read = [(j, owner) for j, owner in read if owner[0] in kept]
    if not read:
        return
    copies = _as_search_hits([(chunks[j].namespace, [chunks[j]]) for j, _ in read])
    owner_of = {id(hit): owner for hit, (_, owner) in zip(copies, read, strict=True)}
    await hit_documents.fill(input.org, copies)
    if input.lifecycle == "exclude_archived":
        lmap = await lifecycle.read(input.org, copies, reach_of(input.org))
        if lmap is not None:
            copies, _, _ = lifecycle_domain.apply(
                copies, input.lifecycle, functools.partial(lifecycle.archive_for, lmap=lmap)
            )
    for hit in copies:
        i, why = owner_of[id(hit)]
        kept[i].alternates.append(hit_copies.alternate(hit, cast(FoldReason, why)))


def served_note(hits: Sequence[_SearchHit]) -> str:
    """What a reply says once of the document hits a page serves (`code_note`), once the
    request's row names those an open mark ranked lower, as for the hits a search serves."""
    request_work.note_served_hits(hit_marks.served_key(hit) for hit in hits)
    return mark_notes.once_per_reply(hits)


def _matched(ref: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(str(m) for m in ref.get("matched_by") or ())


def _named(ref: Mapping[str, Any]) -> bool:
    """Whether the parked chunk is a passage the glossary added to its search."""
    return bool(ref.get("glossary_name"))


def _as_served(hit: _SearchHit, ref: Mapping[str, Any], *, recent: bool) -> None:
    """Give `hit` what the first answer set on it beside its chunk, as parked: what ranked
    it, the chunks of its section folded into it, the glossary name that brought it in,
    the span `narrow_spans` narrowed it to (its offsets in the chunk, which the page read
    at the version they were taken from, and its similarity), and with `recent` the mark
    of a hit a search ordered by date served unscored."""
    hit.ranked_by = ref.get("ranked_by")
    hit.siblings_folded = int(ref.get("siblings_folded") or 0)
    hit.glossary_name = str(ref.get("glossary_name") or "")
    if recent:
        hit.source = UNSCORED_SOURCE
    if span := ref.get("span_at"):
        start, end = int(span[0]), int(span[1])
        hit.span, hit.span_start, hit.span_end = hit.content[start:end].strip(), start, end
        hit.span_similarity = float(span[2])


async def _own_chunks(
    input: KnowledgeSearchInput, model: str, refs: Sequence[Ref]
) -> dict[int, ChunkHit]:
    """The chunks of namespaces' own documents among `refs`, read at their keys under the
    fresh search's scope, by ref index."""
    if not refs:
        return {}
    ch = get_client()
    query = scoped_query(
        input,
        sorted({str(ref["ns"]) for _, ref in refs}),
        model=model,
        query_vec=[],
        top_k=len(refs),
        words=bm25.tokenize(input.query),
    )
    # A chunk at its parked version keeps its write time, which met `since_seconds` when
    # the search ran: counted back from now again, the window could leave out only hits
    # that did not change.
    query = dataclasses.replace(query, since_seconds=None)
    where, params = await search._where(query, ch)
    # The ranked statements' vector and page size, which a keyed read names neither of.
    params = {k: v for k, v in params.items() if k not in ("q", "top_k")}
    wanted: dict[VersionKey, Ref] = {
        (str(r["ns"]), str(r["uri"]), int(r["chunk"]), int(r["doc_version"])): (i, r)
        for i, r in refs
    }
    keys = list(wanted)
    out: dict[int, ChunkHit] = {}
    for start in range(0, len(keys), _BATCH):
        batch = keys[start : start + _BATCH]
        for row in await source_candidates.chunks_at(batch, HIT_FIELDS, where, params, ch=ch):
            key = (
                row["namespace"],
                row["source_uri"],
                int(row["chunk_idx"]),
                int(row["doc_version"]),
            )
            if (found := wanted.get(key)) is not None:
                i, ref = found
                out[i] = dataclasses.replace(search.vector_hit(row, 1.0), matched=_matched(ref))
    return out


async def _mirrored_chunks(
    plan: source_access.ReadPlan, model: str, refs: Sequence[Ref]
) -> dict[int, ChunkHit]:
    """The mirrored copies among `refs` the reader is admitted to now, under the namespace
    each was served in, read at their keys, by ref index. A plan that cannot be read admits
    none."""
    if not refs:
        return {}
    wanted: dict[ChunkKey, Ref] = {
        (
            str(r["stored"][0]),
            str(r["stored"][1]),
            int(r["chunk"]),
            int(r["doc_version"]),
            int(r.get("revision") or 0),
        ): (i, r)
        for i, r in refs
    }
    candidates = [
        {
            "namespace": k[0],
            "source_uri": k[1],
            "chunk_idx": k[2],
            "doc_version": k[3],
            "revision": k[4],
        }
        for k in wanted
    ]
    admitted = []
    # The mirror's checks and reads tag their own statements; the page's tag is back for
    # the document reads after them.
    with private_work(), query_tag(current_query_tag()):
        for start in range(0, len(candidates), _BATCH):
            admitted += await plan.check(candidates[start : start + _BATCH], chunks=True)
        admitted = [
            item
            for item in admitted
            if item.namespace == wanted[source_candidates.chunk_key(item.candidate)][1]["ns"]
            and plan.discoverable(item)
        ]
        pools = await hydrate(plan, {"semantic": admitted}, model=model, discovery=True)
    out: dict[int, ChunkHit] = {}
    for item in pools.get("semantic", []):
        i, ref = wanted[source_candidates.chunk_key(item.admitted.candidate)]
        stored = search.vector_hit(item.row, 1.0)
        out[i] = dataclasses.replace(
            stored,
            namespace=item.admitted.namespace,
            source_uri=str(ref["uri"]),
            tags=public_tags(stored.tags),
            stored_at=(stored.namespace, stored.source_uri),
            matched=_matched(ref),
        )
    return out


def scope_digest(request: SearchRequest) -> str:
    """The digest of what the search `request` lists: the namespaces it reads, the sources
    its filter selected (their ids and tags), and the kinds, date basis and window it
    keeps. A later page whose scope digests otherwise lists another set."""
    input, selection = request.input, request.sources
    scope = {
        "namespaces": sorted(request.namespaces),
        "sources": None if selection is None else sorted(s.source_id for s in selection.sources),
        "tags": None if selection is None else list(selection.tags),
        "kinds": sorted(input.kinds),
        "date": input.date,
        "since": input.since.isoformat() if input.since is not None else None,
        "until": input.until.isoformat() if input.until is not None else None,
    }
    canonical = json.dumps(scope, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:_SCOPE_DIGEST_CHARS]


async def written_since(request: SearchRequest, listed_at: datetime) -> bool:
    """Whether a document the search by date `request` lists was written after
    `listed_at`, when its first page was read: one read of its order statement over its
    namespaces' own documents, ended at the first row (`recent_statement`'s
    `written_after`). A mirror's copies are not read."""
    input = request.input
    if request.selects_nothing() or not request.namespaces:
        return False
    words = bm25.tokenize(input.query)
    query = scoped_query(
        input,
        list(request.namespaces),
        model=get_embedder().model_name,
        query_vec=[],
        top_k=1,
        words=words,
        tokens=words,
        source_tags=request.sources.tags if request.sources is not None else (),
    )
    if not query.tokens and query.docset.contains is None and not query.list_all:
        return False
    ch = get_client()
    where, params = await search._where(query, ch)
    sql, bound = source_candidates.recent_statement(
        where,
        {**params, "toks": query.tokens},
        page_k=1,
        written_after=listed_at,
        list_all=query.list_all,
    )
    return bool(await ch.query_all(sql, params=bound))


__all__ = ["scope_digest", "serve_parked_chunks", "served_note", "written_since"]
