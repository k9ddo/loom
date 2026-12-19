"""A namespace's vocabulary: its de-facto taxonomy (tags and entities across
its memories, cached per version and published for the dashboard) and its
registered categories."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from server.core import leases
from server.core.ch import get_client, own_write_reads
from server.core.errors import OverloadedError, PreconditionFailedError
from server.core.ttl_cache import TtlCache
from server.core.versions import next_version
from server.identity.api.models_namespace_catalog import (
    NamespaceListCategoriesInput,
    NamespaceListCategoriesOutput,
    NamespaceRegisterCategoryInput,
    NamespaceRegisterCategoryOutput,
    NamespaceSearchCategoriesInput,
    NamespaceSearchCategoriesOutput,
    NamespaceTaxonomyInput,
    NamespaceTaxonomyOutput,
    _CategoryEntry,
    _CategoryHit,
    _TaxonomyCommunity,
    _TaxonomyEntry,
)
from server.memory.app import identity
from server.observability import degradations
from server.settings import settings

_taxonomy_cache: TtlCache[tuple[Any, ...], NamespaceTaxonomyOutput] = TtlCache(
    lambda: settings.namespace_taxonomy_ttl_s, name="identity.taxonomy", maxsize=512
)
_OP = "namespace.taxonomy"
# The memo's key: the namespace's newest memory, map and decision versions
# (`identity.memo_versions`).
_Versions = tuple[int, int, int]


def reset_taxonomy_cache() -> None:
    """Tests."""
    _taxonomy_cache.clear()


async def handle_namespace_taxonomy(
    input: NamespaceTaxonomyInput,
) -> NamespaceTaxonomyOutput:
    """Aggregate tag / entity / type frequencies for one namespace."""

    ch = get_client()
    versions = await identity.memo_versions(input.org, input.namespace, ch=ch)
    memo_key = (
        input.org,
        input.namespace,
        versions,
        int(input.top_n_tags),
        int(input.top_n_entities),
        int(input.top_n_communities),
    )
    if versions is not None:
        hit = _taxonomy_cache.get(memo_key)
        if hit is not None:
            return hit.model_copy(deep=True)
    # The memo is per process, and the dashboard's Graph opens land on several. A state row
    # keyed by the namespace's versions holds the answer the first process computed
    # (7 statements, 9.4 MB, 111 ms) so the others read 20 kB instead. Only a caller that
    # looked and found no row computes and publishes.
    published = await _published_taxonomy(input, versions) if versions is not None else None
    if published is not None:
        out, whole = published, True
    else:
        with degradations.unit():
            out = await _compute_taxonomy(ch, input)
            # An answer an identity read left on the names as written is served, never kept.
            whole = degradations.keepable()
    if versions is not None and whole:
        _taxonomy_cache.put(memo_key, out.model_copy(deep=True))
        if published is None:
            await _publish_taxonomy(input, versions, out)
    return out


def taxonomy_state_key(input: NamespaceTaxonomyInput, versions: _Versions) -> str:
    """The `code_index_state` key of the taxonomy answer for one shape of request at the
    namespace's memory, map and decision versions. `v3`: an answer an earlier build
    published counted stored names apart, so this build never reads one."""
    v, mv, dv = versions
    return (
        f"taxonomy.v3@{int(v)}:{int(mv)}:{int(dv)}:{int(input.top_n_tags)}"
        f":{int(input.top_n_entities)}:{int(input.top_n_communities)}"
    )


async def _published_taxonomy(
    input: NamespaceTaxonomyInput, versions: _Versions
) -> NamespaceTaxonomyOutput | None:
    from server.code.app.reads import code_index

    try:
        repo = code_index()  # a disconnected client raises here; no row is no row
        raw = await repo.get_state(input.org, input.namespace, taxonomy_state_key(input, versions))
    except Exception as e:  # noqa: BLE001 — no row is no row
        logging.getLogger(__name__).debug("namespace.taxonomy: published read failed: %s", e)
        return None
    if not raw:
        return None
    try:
        return NamespaceTaxonomyOutput.model_validate_json(raw)
    except Exception:  # noqa: BLE001 — a row that does not parse is a missing row
        return None


async def _publish_taxonomy(
    input: NamespaceTaxonomyInput, versions: _Versions, out: NamespaceTaxonomyOutput
) -> None:
    from server.code.app.reads import code_index

    try:
        repo = code_index()
        await repo.set_state(
            input.org,
            input.namespace,
            taxonomy_state_key(input, versions),
            out.model_dump_json(),
            detail="taxonomy view shared across processes",
        )
    except Exception as e:  # noqa: BLE001 — a failed publish keeps this process's memo
        logging.getLogger(__name__).debug("namespace.taxonomy: publish failed: %s", e)


async def _scans(ch: Any, input: NamespaceTaxonomyInput) -> list[dict[str, Any]]:
    """The four scans in one round trip: the top tags, `identity.RANKED_PER_LISTED` times
    the top entities asked for (`identity.per_cluster` sums them per cluster), the memory
    types and the total, each row with a `kind` column."""
    from server.memory.domain.entity_sentinels import SENTINEL_ENTITIES

    sql = """
        SELECT 'tag' AS kind, value, total AS count FROM (
            SELECT arrayJoin(tags) AS value, count() AS total
            FROM loom.memory FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tombstoned_at IS NULL
              AND length(tags) > 0
            GROUP BY value
            ORDER BY total DESC
            LIMIT {ntag:UInt32}
        )
        UNION ALL
        SELECT 'entity' AS kind, value, total AS count FROM (
            -- Write-path sentinels ("_none_", "_parse_failed_") are not
            -- entities; the graph page seeds its walk from this list.
            SELECT arrayJoin(arrayFilter(x -> NOT has({sent:Array(String)}, x), entities)) AS value,
                   count() AS total
            FROM loom.memory FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tombstoned_at IS NULL
              AND length(entities) > 0
              -- a 'high' row's entities may be mined from its value
              AND sensitivity != 'high'
            GROUP BY value
            ORDER BY total DESC
            LIMIT {nent:UInt32}
        )
        UNION ALL
        SELECT 'type' AS kind, value, total AS count FROM (
            SELECT toString(memory_type) AS value, count() AS total
            FROM loom.memory FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tombstoned_at IS NULL
            GROUP BY value
            ORDER BY total DESC
        )
        UNION ALL
        SELECT 'count' AS kind, '' AS value, count() AS total
        FROM loom.memory FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND tombstoned_at IS NULL
    """
    rows: list[dict[str, Any]] = await ch.query_all(
        sql,
        params={
            "org": input.org,
            "ns": input.namespace,
            "ntag": int(input.top_n_tags),
            "nent": identity.RANKED_PER_LISTED * int(input.top_n_entities),
            "sent": sorted(SENTINEL_ENTITIES),
        },
    )
    return rows


async def _communities(ch: Any, input: NamespaceTaxonomyInput) -> list[dict[str, Any]]:
    """The largest communities of the namespace's latest pass, none when none is asked
    for or the lookup fails."""
    if int(input.top_n_communities) <= 0:
        return []
    try:
        from server.memory.app.entity_communities import fetch_communities

        return await fetch_communities(
            ch, org=input.org, namespace=input.namespace, top_n=int(input.top_n_communities)
        )
    except Exception as e:  # noqa: BLE001 — communities are additive
        logging.getLogger(__name__).warning("namespace.taxonomy: community lookup failed: %s", e)
        return []


async def _visible_communities(
    ch: Any, found: list[dict[str, Any]], entities: identity.EntityIdentity
) -> list[_TaxonomyCommunity]:
    """The communities without the names a person hides, which the pass that stored them
    may not have known of: a hidden top entity is left out, a hidden label gives way to
    the first visible top entity, and a community with no visible name is left out. A
    failed read of the names the entities' gather did not reach hides none of them."""
    hidden = await identity.hidden_among(
        entities,
        [n for c in found for n in (c["label"], *c["top_entities"])],
        op=_OP,
        ch=ch,
    )
    out: list[_TaxonomyCommunity] = []
    for c in found:
        top = [e for e in c["top_entities"] if e not in hidden]
        label = c["label"]
        if label in hidden:
            if not top:
                continue
            label = top[0]
        out.append(
            _TaxonomyCommunity(
                community_id=c["community_id"], label=label, size=c["size"], top_entities=top
            )
        )
    return out


async def _compute_taxonomy(ch: Any, input: NamespaceTaxonomyInput) -> NamespaceTaxonomyOutput:
    """The four scans, the entities summed per cluster and the communities without hidden
    names, uncached. The communities are read beside the scans."""
    rows, found = await asyncio.gather(_scans(ch, input), _communities(ch, input))
    by_kind: dict[str, list[_TaxonomyEntry]] = {"tag": [], "entity": [], "type": []}
    memory_count = 0
    for r in rows:
        if r["kind"] == "count":
            memory_count = int(r["count"])
        else:
            by_kind[r["kind"]].append(_TaxonomyEntry(value=r["value"], count=int(r["count"])))
    ranked = by_kind["entity"]
    # 3N names at most (1,500 for the Graph view): the fresh slice, which a sequential
    # re-read inside the read-your-writes window also fits.
    entities = await identity.resolve_stored(
        input.org,
        input.namespace,
        [e.value for e in ranked],
        slice_s=identity.SLICE_FRESH_S,
        op=_OP,
        ch=ch,
    )
    summed = identity.per_cluster(
        entities, ((e.value, e.count) for e in ranked), int(input.top_n_entities)
    )
    communities = await _visible_communities(ch, found, entities) if found else []
    return NamespaceTaxonomyOutput(
        tags=by_kind["tag"],
        entities=[_TaxonomyEntry(value=v, count=n) for v, n in summed],
        memory_types=by_kind["type"],
        memory_count=memory_count,
        communities=communities,
        communities_computed_at=str(found[0].get("computed_at") or "") if communities else "",
    )


async def _live_category(ch: Any, org: str, namespace: str, name: str) -> dict[str, Any] | None:
    """The live category of `name`, or None when the name is unregistered or tombstoned:
    one row by the table's whole sort key, read where a row another replica wrote a
    moment ago is visible."""
    with own_write_reads():
        row: dict[str, Any] | None = await ch.query_one(
            """
            SELECT category_id, description, summary, embedding_dim
            FROM loom.categories FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND name = {name:String}
              AND tombstoned_at IS NULL
            LIMIT 1
            """,
            params={"org": org, "ns": namespace, "name": name},
        )
    return row


def _precondition(
    input: NamespaceRegisterCategoryInput, live: dict[str, Any] | None
) -> NamespaceRegisterCategoryOutput | None:
    """What a guarded register does against the `live` category: the answer of a call that
    writes nothing because the category already holds its description and summary, None
    when the write may go on, or the 409. Equal content is checked first, so the retry of
    a guarded create that landed is not refused. A refusal names the category by the name
    the caller sent and carries no stored text or hash: `namespace.list_categories` serves
    the description."""
    if live is not None and (live["description"], live["summary"]) == (
        input.description,
        input.summary,
    ):
        return NamespaceRegisterCategoryOutput(
            category_id=str(live["category_id"]),
            embedded=int(live["embedding_dim"]) > 0,
            written=False,
        )
    if input.if_match_sha256 == "absent":
        if live is not None:
            raise PreconditionFailedError(
                f"category '{input.name}' is already registered; read the categories again"
            )
    elif live is None:
        raise PreconditionFailedError(
            f"category '{input.name}' is not registered; send if_match_sha256 'absent' to create it"
        )
    elif hashlib.sha256(str(live["description"]).encode()).hexdigest() != input.if_match_sha256:
        raise PreconditionFailedError(
            f"category '{input.name}' changed since it was read; read the categories again"
        )
    return None


async def write_category(
    row: dict[str, Any],
    *,
    ch: Any,
    check: Callable[[], Awaitable[NamespaceRegisterCategoryOutput | None]] | None = None,
) -> NamespaceRegisterCategoryOutput | None:
    """Insert one `loom.categories` row under the deployment-wide claim on its name, with
    a version above the row it replaces. `check` runs first under the claim: what it
    returns, when not None, is answered and nothing is written. OverloadedError when
    another registration of the name holds the claim past the wait; a lease store that
    cannot answer raises and nothing is written."""
    key = {"org": row["org"], "namespace": row["namespace"], "name": row["name"]}
    lease = "namespace-category:" + json.dumps(list(key.values()))
    # A write is at most two reads and one insert; the TTL is margin for a slow insert.
    async with leases.holding(lease, ttl_s=30, wait_s=5.0) as held:
        if not held:
            raise OverloadedError(
                "another registration of this category is being saved; retry shortly"
            )
        if check is not None:
            answer = await check()
            if answer is not None:
                return answer
        # ClickHouse's clock and the name's newest row, not this host's clock: under FINAL
        # the highest version is the live category whichever host wrote it.
        row["version"] = await next_version(ch, "loom.categories", key)
        await ch.insert("loom.categories", [row])
    return None


async def handle_namespace_register_category(
    input: NamespaceRegisterCategoryInput,
) -> NamespaceRegisterCategoryOutput:
    """Register or replace a category. A call with `if_match_sha256` checks the live
    category before the embedding, so a refusal embeds nothing, and again under the
    claim, which never spans an embedding call. A call without it reads no category."""
    from server.embedding import get_embedder
    from server.embedding.documents import document_vector

    ch = get_client()

    async def check() -> NamespaceRegisterCategoryOutput | None:
        return _precondition(
            input, await _live_category(ch, input.org, input.namespace, input.name)
        )

    guarded = bool(input.if_match_sha256)
    if guarded:
        unwritten = await check()
        if unwritten is not None:
            return unwritten
    embedder = get_embedder()
    # Embed description + summary together for a fuller search signal.
    text = (
        f"{input.name}. {input.description}. {input.summary}"
        if (input.description or input.summary)
        else input.name
    )
    embedding: list[float] = []
    embedded = False
    try:
        # Stored, and searched with a query's vector: a document.
        embedding = await document_vector(embedder, text, path="memory")
        embedded = True
    except Exception:  # noqa: BLE001 — embed failure registers the category unembedded
        pass
    # Deterministic id so re-registrations don't multiply rows.
    cat_id = hashlib.sha256(
        f"{input.org}\x00{input.namespace}\x00{input.name}".encode()
    ).hexdigest()[:32]
    row = {
        "org": input.org,
        "namespace": input.namespace,
        "category_id": cat_id,
        "name": input.name,
        "description": input.description,
        "summary": input.summary,
        "embedding": embedding or [],
        "embedding_model": embedder.model_name if embedded else "",
        "embedding_dim": len(embedding) if embedded else 0,
        "created_at": datetime.now(UTC).replace(tzinfo=None),
        "tombstoned_at": None,
    }
    unwritten = await write_category(row, ch=ch, check=check if guarded else None)
    return unwritten or NamespaceRegisterCategoryOutput(
        category_id=cat_id, embedded=embedded, written=True
    )


async def _category_item_counts(org: str, namespace: str) -> dict[str, int]:
    """Live memory count per category, one grouped read over the link table."""
    rows = await get_client().query_all(
        """
        SELECT category_id, count() AS item_count
        FROM loom.memory_categories FINAL
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND tombstoned_at IS NULL
        GROUP BY category_id
        """,
        params={"org": org, "ns": namespace},
    )
    return {str(r["category_id"]): int(r["item_count"]) for r in rows}


async def handle_namespace_list_categories(
    input: NamespaceListCategoriesInput,
) -> NamespaceListCategoriesOutput:
    # Two plain reads; the join and the ordering happen here, because a correlated subquery
    # named in ORDER BY is rejected by ClickHouse 26.8 (code 48).
    rows = await get_client().query_all(
        """
        SELECT category_id, name, description
        FROM loom.categories FINAL
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND tombstoned_at IS NULL
        """,
        params={"org": input.org, "ns": input.namespace},
    )
    counts = await _category_item_counts(input.org, input.namespace) if rows else {}
    entries = [
        _CategoryEntry(
            category_id=str(r["category_id"]),
            name=str(r["name"]),
            description=str(r["description"]),
            item_count=counts.get(str(r["category_id"]), 0),
        )
        for r in rows
    ]
    entries.sort(key=lambda e: (-e.item_count, e.name))
    return NamespaceListCategoriesOutput(categories=entries)


async def handle_namespace_search_categories(
    input: NamespaceSearchCategoriesInput,
) -> NamespaceSearchCategoriesOutput:
    from server.embedding import get_embedder
    from server.embedding.bound import fit_search_query

    embedder = get_embedder()
    try:
        q_vec = await embedder.embed(await fit_search_query(embedder, input.query))
    except Exception:  # noqa: BLE001 — embed failure answers no categories
        return NamespaceSearchCategoriesOutput(results=[])

    rows = await get_client().query_all(
        """
        SELECT
            category_id,
            name,
            description,
            substring(summary, 1, 280) AS summary_excerpt,
            cosineDistance(embedding, {q:Array(Float32)}) AS distance
        FROM loom.categories FINAL
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND embedding_dim > 0
          AND embedding_model = {model:String}
          AND embedding_dim = {dim:UInt32}
          AND tombstoned_at IS NULL
        ORDER BY distance ASC
        LIMIT {top_k:UInt32}
        """,
        params={
            "org": input.org,
            "ns": input.namespace,
            "q": q_vec,
            "model": embedder.model_name,
            "dim": len(q_vec),
            "top_k": int(input.top_k),
        },
    )
    return NamespaceSearchCategoriesOutput(
        results=[
            _CategoryHit(
                category_id=r["category_id"],
                name=r["name"],
                description=r["description"],
                summary_excerpt=r["summary_excerpt"],
                distance=float(r["distance"]),
                similarity=1.0 - float(r["distance"]),
            )
            for r in rows
        ]
    )
