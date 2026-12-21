"""memory.search page handles — the rest of the ranked pool, parked once and
served by handle.

A search fuses a pool of `pool_top_k` candidates and cuts it to `top_k`.
Without a handle the caller sees the top of a list and cannot tell whether it
is the whole list (most searches return exactly `top_k` rows). A reader that
can page past the retriever's first cut is no longer capped by it.

Re-running the ANN legs with an offset would not give a second page: ANN
results are not stable across calls and a search is paid again. Instead the
ranked tail past `top_k` is serialized once into `loom.context_blobs` (the
store `context.offload` already uses: ZSTD, TTL, namespace-scoped) and the
response carries `candidates_total` and a `next_page` handle. A later
`memory.search(page=<handle>)` reads the parked list, serves the next slice
and hands back the handle for the slice after that. Pages are stable, cost
one keyed read, and stay inside the read scope the first call resolved.

Handle format: `page/<sha256 prefix>@<offset>`. The blob's JSON is
`{"v": 2, "query": ..., "top_k": ..., "candidates_total": ...,
"namespaces_searched": [...], "namespaces_skipped": [...], "hits": [...]}`
where `hits` is the tail in rank order, each a `_MemorySearchHit` dump, and
the namespace lists are the first call's, so every page says what it covers.
A hit is stored without its `unlinked` label, which is not a link state: the
page that serves it labels it again (`unparked`, and `attach_search_guidance`
after its own code read). A later page carries no `code_changed_since` or
`code_moved` for a fact hit. It shows a link state only when its own code read
found one, and otherwise the hit's guidance reads the code state `unknown` or
`not_applicable`.

A reply budget's cut of a `memory.search` answer parks the hits it dropped as a page of
the same version (`park_dropped`): the cut's `cut.next` reads it as any page is read, with
no retrieval, and each later cut of a page parks its own dropped hits again.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from contextlib import nullcontext
from datetime import timedelta
from typing import TYPE_CHECKING, Any, NamedTuple

from server.core import pg
from server.core.ch import get_client, sequential_reads
from server.core.datetimes import naive_utc_now
from server.core.read_envelope import NextCall
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import READ_SCOPE_KEY, stored_read_scope
from server.memory.domain.code_change import UNLINKED
from server.memory.domain.search_types import RowKey, hit_row_key
from server.memory.store.sql import read_your_writes_enabled
from server.observability import degradations
from server.settings import settings

if TYPE_CHECKING:
    from server.memory.api.models_search import MemorySearchInput, _MemorySearchHit

PAGE_PREFIX = "page/"
# The `memory.search` ranked tail. A search a reply budget cut parks its dropped hits as
# another version (`loom_search.parked`); a reader of one version answers another as an
# unknown handle.
PAGE_VERSION = 2
# A parked page as `read_page` reads it: (blob key, offset, page).
ParkedPage = tuple[str, int, dict[str, Any]]
# Why a page answers empty with `abstain_code` `page_expired`.
PAGE_EXPIRED_REASON = (
    "page handle is unknown, not yet flushed, or has expired; run the search again"
)


def split_tail(pool: list[Any], final: list[Any]) -> tuple[int, list[Any]]:
    """(distinct candidates in the pool, the ranked tail not served).

    The pool may hold the same row more than once (several legs found it);
    the count is by distinct row so "20 of 124" means 124 memories. The tail
    is every pool row absent from the served block, best rank first."""
    served = {hit_row_key(h) for h in final}
    seen: set[RowKey] = set()
    distinct: list[Any] = []
    for h in sorted(pool, key=lambda x: float(getattr(x, "rank_score", 0.0) or 0.0), reverse=True):
        k = hit_row_key(h)
        if k in seen:
            continue
        seen.add(k)
        distinct.append(h)
    tail = [h for h in distinct if hit_row_key(h) not in served]
    return len(seen | served), tail


# The hit fields a page derives on every read and never parks.
_DERIVED = frozenset(
    {
        "use_guidance",
        "said_by",
        "stage",
        "fact_scope",
        "fact_branch",
        "fact_scope_label",
        "fact_scope_ended",
    }
)


def parked_row(hit: Any) -> dict[str, Any]:
    """A hit as a page stores it, with what a later page's checks read, off the wire: the
    row's identity, which tells a shared definition, its tags, which shape its body and
    kind, and under the Postgres authority what its check reads (`row_chunk`,
    `row_version`, `chunk_typed`). `code_state` holds a link state or none: a build that
    serves the page may not know another value. What a later page derives again (the use
    guidance, `said_by`, `stage` and the scope) is not stored."""
    if not hasattr(hit, "model_dump"):
        return {key: value for key, value in dict(hit).items() if key not in _DERIVED}
    out: dict[str, Any] = hit.model_dump(exclude=set(_DERIVED))
    if out["code_state"] == UNLINKED:
        out["code_state"] = ""
    if getattr(hit, "_row_identity", None) is not None:
        out["row_identity"] = list(hit._row_identity)
    if getattr(hit, "_row_tags", None) is not None:
        out["row_tags"] = list(hit._row_tags)
    if pg.enabled() and getattr(hit, "_row_chunk", None) is not None:
        out["row_chunk"] = list(hit._row_chunk)
    if getattr(hit, "_row_version", 0):
        out["row_version"] = int(hit._row_version)
    # The head read may have timed out, so the digest the search row served stands in: a
    # continuation tells a body replaced at the same revision from the one served. Under
    # the Postgres authority it is the hash `pg_validation.doc_sha256` sends for the first
    # page, so a later page's head read drops the document of a commit the authority lost.
    served = hit._guidance_content_sha256
    if not served and hit._row_chunk is None and not hit._chunk_typed:
        served = hit._row_content_sha256
    if served:
        out["guidance_content_sha256"] = served
    if getattr(hit, "_chunk_typed", False):
        out["chunk_typed"] = True
    return out


def unparked(row: dict[str, Any]) -> _MemorySearchHit | None:
    """A parked row back as a hit, with what `parked_row` kept off the wire and labelled
    `unlinked` as a search labels one (`code_link_reads.unlinked`); None for a row this
    build cannot read."""
    from server.memory.api.models_search import _MemorySearchHit
    from server.memory.app.code_link_reads import unlinked

    r = dict(row)
    r.pop("use_guidance", None)
    identity, chunk = r.pop("row_identity", None), r.pop("row_chunk", None)
    row_tags = r.pop("row_tags", None)
    row_version = int(r.pop("row_version", 0) or 0)
    chunk_typed = bool(r.pop("chunk_typed", False))
    digest = str(r.pop("guidance_content_sha256", "") or "")
    try:
        hit = _MemorySearchHit.model_validate(r)
    except Exception as exc:  # noqa: BLE001 — a row this build cannot read is skipped
        degradations.partial("memory.search", "parked_row_dropped", exc)
        return None
    if identity is not None:
        hit._row_identity = tuple(identity)
    if chunk is not None:
        hit._row_chunk = tuple(chunk)
    if row_tags is not None:
        hit._row_tags = tuple(str(t) for t in row_tags)
    hit._row_version = row_version
    hit._chunk_typed = chunk_typed
    hit._guidance_content_sha256 = digest
    if unlinked(hit):
        hit.code_state = UNLINKED
    return hit


def encode_page(
    *,
    query: str,
    top_k: int,
    candidates_total: int,
    tail: list[Any],
    namespaces_searched: list[str],
    namespaces_skipped: list[str],
    first_page: Sequence[Any] = (),
    degraded: Sequence[str] = (),
    reviewed_only: bool = False,
    date_window: list[str | None] | None = None,
    tag_filter: list[Any] | None = None,
) -> str:
    """`degraded`: the notes of the ranking and of the read that recorded the tail's
    heads, which each page names. `reviewed_only`: the search kept reviewed rows only, so
    every page of it checks its rows again; the key is written only then. `date_window`:
    the `since` and `until` the tail was kept inside (`parked_window`), written only when
    the search named one. `tag_filter`: the hard tag filter the tail was kept by, as
    `[tags, match, exclude]`, null without one; the key is on every page, so a page
    without it was parked by a build that stored no filter."""
    hits = [parked_row(h) for h in tail]
    page: dict[str, Any] = {
        "v": PAGE_VERSION,
        "query": query,
        "top_k": int(top_k),
        "candidates_total": int(candidates_total),
        "namespaces_searched": namespaces_searched,
        "namespaces_skipped": namespaces_skipped,
        "hits": hits,
        READ_SCOPE_KEY: stored_read_scope(request_scope()),
    }
    # Scope metadata lets later pages count the original hits without keeping their text; the
    # key is always present, so a page without it was parked before it existed.
    page["first_page_scope"] = [
        {"namespace": hit.namespace, "row_identity": hit._row_identity, "source": hit.source}
        for hit in first_page
    ]
    if degraded:
        page["degraded"] = list(degraded)
    if reviewed_only:
        page["reviewed_only"] = True
    if date_window is not None:
        page["date_window"] = date_window
    page["tag_filter"] = tag_filter
    return json.dumps(
        page,
        ensure_ascii=False,
        separators=(",", ":"),
    )


class PageFilters(NamedTuple):
    """The filters a page's rows were kept by, which every later page of the list checks
    again: `reviewed_only`, the date window (`date_window.parked_window`) and the hard tag
    filter (`output.parked_tag_filter`), as `encode_page` writes them."""

    reviewed_only: bool
    date_window: list[str | None] | None
    tag_filter: list[Any] | None


async def park_dropped(
    *,
    dropped: Sequence[Any],
    first_page: Sequence[Any],
    input: MemorySearchInput,
    candidates_total: int,
    namespaces_searched: list[str],
    namespaces_skipped: list[str],
    filters: PageFilters,
    degraded: Sequence[str],
) -> NextCall:
    """Park the hits a reply budget's cut dropped from a `memory.search` answer to `input`,
    after the `first_page` it kept, as a page of their own under the input's identity, with
    every key a searched tail's page holds; the call that reads it. The call is `input` as
    sent with the page's handle, so the page serves every parked hit (`top_k`) shaped as the
    first answer was (`bodies`). Each parked row keeps what a page's checks read: its
    identity, version and chunk (`parked_row`)."""
    content = encode_page(
        query=input.query,
        top_k=int(input.top_k),
        candidates_total=candidates_total,
        tail=list(dropped),
        first_page=first_page,
        namespaces_searched=namespaces_searched,
        namespaces_skipped=namespaces_skipped,
        degraded=degraded,
        reviewed_only=filters.reviewed_only,
        date_window=filters.date_window,
        tag_filter=filters.tag_filter,
    )
    key = await store_page(
        get_client(),
        org=input.org,
        namespace=input.namespace,
        agent=str(input.agent or "*"),
        user_id=str(input.user_id or "-"),
        session_id=str(input.session_id or "-"),
        run_id=str(input.run_id or "-"),
        content=content,
        summary="memory.search reply budget cut",
    )
    sent = input.model_dump(mode="json", exclude_unset=True)
    arguments = {k: v for k, v in sent.items() if v is not None and k != "page"}
    return NextCall(op="memory.search", arguments={**arguments, "page": make_handle(key, 0)})


def page_blob_key(content: str) -> str:
    return PAGE_PREFIX + hashlib.sha256(content.encode("utf-8")).hexdigest()[:20]


def make_handle(blob_key: str, offset: int) -> str:
    return f"{blob_key}@{int(offset)}"


def parse_handle(handle: str) -> tuple[str, int] | None:
    """`page/<sha>@<offset>` → (blob_key, offset); None for anything else."""
    h = (handle or "").strip()
    if not h.startswith(PAGE_PREFIX) or "@" not in h:
        return None
    key, _, off = h.rpartition("@")
    if not off.isdigit() or len(key) <= len(PAGE_PREFIX):
        return None
    return key, int(off)


# The fire-and-forget idiom; the page is read seconds later by a caller that
# already holds the key.
PARK_INSERT_SETTINGS: dict[str, int] = {"async_insert": 1, "wait_for_async_insert": 0}


async def store_page(
    ch: Any,
    *,
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    run_id: str,
    content: str,
    ttl_s: int | None = None,
    summary: str = "memory.search ranked tail",
) -> str:
    """Park the encoded page, kept `ttl_s` seconds (`search_page_ttl_s` by default) and
    described by `summary`; returns the blob key. Content-addressed, so an identical page
    (a repeated search) is one row under the ReplacingMergeTree.

    The insert is fire-and-forget (`async_insert=1`,
    `wait_for_async_insert=0`). The key is computed here, not by the write,
    so the handle is valid the moment this returns; the row lands within
    the async-insert flush window. A committed park would hold the search
    response for 2.1–6.6 s on ClickHouse Cloud. The async-insert buffer is
    ClickHouse's, not this replica's, so a Loom restart loses no page; a page
    lost with a ClickHouse node answers `page_expired` and the caller re-runs
    the search."""
    if ttl_s is None:
        ttl_s = settings.search_page_ttl_s
    key = page_blob_key(content)
    now = naive_utc_now()
    await ch.insert(
        "loom.context_blobs",
        [
            {
                "org": org,
                "namespace": namespace,
                "agent": agent or "*",
                "user_id": user_id or "-",
                "session_id": session_id or "-",
                "run_id": run_id or "-",
                "blob_key": key,
                "content": content,
                "content_bytes": len(content.encode("utf-8")),
                "content_type": "application/json",
                "summary": summary,
                "sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
                "created_at": now,
                "expires_at": now + timedelta(seconds=int(ttl_s)),
                "tombstoned_at": None,
            }
        ],
        settings=PARK_INSERT_SETTINGS,
    )
    return key


async def read_parked(ch: Any, org: str, namespace: str, handle: str) -> ParkedPage | None:
    """The `memory.search` page `handle` names (`read_page` at `PAGE_VERSION`)."""
    return await read_page(ch, org, namespace, handle, version=PAGE_VERSION, op="memory.search")


async def read_page(
    ch: Any, org: str, namespace: str, handle: str, *, version: int | None, op: str
) -> ParkedPage | None:
    """The parked page `handle` names, read through `ch` for `op`, of `version` (None: of
    any version, for a reader that dispatches on it); None when the handle is unknown, not yet
    flushed or expired, of another version, or names a `memory.search` page no search
    serves: one parked before the first page's scope was kept, which cannot prove its
    writer scope or its first-page rows, or a `replay` page, which holds today's rows
    filtered by a date.

    The handle was minted milliseconds ago by an insert that may not have reached this
    replica yet: the page is read with sequential consistency, as the evidence readers
    do, or page three of a quick walk can read "expired"."""
    parsed = parse_handle(handle)
    if parsed is None:
        return None
    blob_key, offset = parsed
    with sequential_reads() if read_your_writes_enabled() else nullcontext():
        payload = await load_page(
            ch, org=org, namespace=namespace, blob_key=blob_key, version=version, op=op
        )
    if payload is None:
        return None
    if payload.get("v") == PAGE_VERSION and (
        "first_page_scope" not in payload or payload.get("replay")
    ):
        return None
    return blob_key, offset, payload


async def load_page(
    ch: Any, *, org: str, namespace: str, blob_key: str, version: int | None, op: str
) -> dict[str, Any] | None:
    """The page stored under `blob_key`, of `version` (None: of any version); None when
    there is none live, or it is unreadable (a degradation of `op`) or of another
    version."""
    row = await ch.query_one(
        """
        SELECT content
        FROM loom.context_blobs FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND blob_key = {key:String}
          AND tombstoned_at IS NULL AND expires_at > now()
        LIMIT 1
        """,
        params={"org": org, "ns": namespace, "key": blob_key},
    )
    if not row:
        return None
    try:
        payload = json.loads(str(row.get("content") or ""))
    except Exception as e:  # noqa: BLE001 — an unreadable page blob is a miss
        degradations.partial(op, "page_unread", e)
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("v"), int):
        return None
    if version is not None and payload["v"] != version:
        return None
    return payload
