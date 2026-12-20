"""In-process LRU cache for embedding results, each kept `embedding_cache_ttl_s`.

Keyed by (org, model, normalized_text): one org never shares an entry, an
in-flight call or a shared-tier row with another, since a fast answer would
tell it that someone else embedded the same text. A call made outside a
request (a worker, a CLI, the startup probe) has no org to scope by and skips
the cache, and so does one made under private work (`genai.cache_org`).
Process-local and single-event-loop; no locks (asyncio guarantees no mutation
between awaits).
"""

from __future__ import annotations

import asyncio
import contextvars
import hashlib
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from typing import Any

from server.core import request_work
from server.core.background import TaskSet
from server.core.errors import ModelCallRefused
from server.core.ttl_cache import TtlCache
from server.embedding.normalize import normalize_whitespace, query_text
from server.llm import customer
from server.observability.genai import cache_org
from server.settings import settings

# The key hashes the whitespace-normalised text, and the provider sees the
# same text. No lowercasing — case matters for some embedders.
_normalize = normalize_whitespace

# Key-space version for normalised-text vectors. Changing it orphans every
# loom.embedding_cache row (one cold miss per text).
_KEY_VERSION = b"ws1\0"


def _key(model: str, text: str, org: str) -> str:
    h = hashlib.sha1()
    h.update(b"org\0" + org.encode() + b"\0")
    h.update(model.encode())
    h.update(b"\0")
    h.update(_KEY_VERSION)
    h.update(_normalize(text).encode())
    return h.hexdigest()


def batch_key(model: str, text: str, org: str) -> str:
    """Process-cache key for a batch (`embed_many`) text: the raw text in its
    own key space, since the batch path embeds it unnormalised and must never
    serve, or be served by, a query's vector."""
    raw = b"raw\0" + org.encode() + b"\0" + model.encode() + b"\0" + text.encode()
    return hashlib.sha1(raw).hexdigest()


# key -> vector, sized by its own setting (0 keeps nothing), with this process's hits and
# misses beside it.
_cache: TtlCache[str, list[float]] = TtlCache(
    lambda: settings.embedding_cache_ttl_s,
    name="embedding.vectors",
    maxsize=lambda: settings.embedding_cache_size,
)
hits = 0
misses = 0


def lookup(key: str) -> list[float] | None:
    """The vector kept under `key`, counted as a hit or a miss."""
    global hits, misses
    vec = _cache.get(key)
    if vec is None:
        misses += 1
    else:
        hits += 1
    return vec


def keep(key: str, vec: list[float]) -> None:
    """Keep `vec` under `key`, unless `embedding_cache_size` is 0."""
    if settings.embedding_cache_size > 0:
        _cache.put(key, vec)


class _Flight:
    """One text's embed in flight. `vector` holds its owner's outcome; `fetching` is set
    when the owner calls its embedder, or ends without a call (a shared-tier hit, a
    failure), so a waiter counts only a `remote` embedder's call as its provider wait."""

    def __init__(self, loop: asyncio.AbstractEventLoop, *, remote: bool) -> None:
        self.remote = remote
        self.fetching = asyncio.Event()
        self.vector: asyncio.Future[list[float]] = loop.create_future()
        self.vector.add_done_callback(consume_exception)


# key -> the embed of that text in flight right now.
_INFLIGHT: dict[str, _Flight] = {}


async def cached_embed(
    model: str,
    text: str,
    fetch: Callable[[str], Awaitable[list[float]]],
    *,
    dim: int,
    remote: bool = True,
) -> tuple[list[float], bool]:
    """Return `(embedding, was_cache_hit)`. `dim` is the embedder's output
    width: a shared-tier row of another width (the same model before a
    `LOOM_EMBEDDING_DIM` change) is not this embedder's vector. `remote` is
    False when `fetch` runs in this process (the local embedder): a call
    waiting on its flight then waits on Loom's time, not a provider's.

    Checks the call's customer first (`server.llm.customer.require`), as
    every model call does before anything is cached: a refused call gets no
    hit and joins no flight.

    The hit flag is returned rather than inferred from the `hits`/`misses`
    counters: those are process-wide, so diffing them across an `await` races
    with every other concurrent embed. The caller needs it to distinguish a
    served-from-cache embedding (no upstream tokens, no cost) from a billed one
    on its telemetry span.
    """
    await customer.require()
    org = cache_org()
    if not org:
        _last_tier.set("miss")
        return await fetch(query_text(text)), False
    k = _key(model, text, org)
    hit = lookup(k)
    if hit is not None:
        _last_tier.set("process")
        return hit, True
    # One provider call per text in flight. loom_search's
    # memory, knowledge, conversation and profile legs embed the same query
    # at once; each missed the cache and paid its own call. A waiter shares
    # the owner's outcome: its vector, or the provider failure the owner's
    # retries ended on (the same call again would only repeat them). An owner
    # cancelled by its own caller, or refused for its own identity (another
    # agent of the org, maybe), leaves the waiters to embed themselves.
    loop = asyncio.get_running_loop()
    pending = _INFLIGHT.get(k)
    if pending is not None and pending.vector.get_loop() is loop and not pending.vector.done():
        try:
            # The owner's shared-tier read is Loom's time; once it calls a remote provider,
            # this request waits on that call as on its own.
            await pending.fetching.wait()
            wait = request_work.provider_wait() if pending.remote else nullcontext()
            with wait:
                vec = await asyncio.shield(pending.vector)
        except (_OwnerGone, ModelCallRefused):
            return await _embed_uncached(model, k, text, fetch, dim, org)
        _last_tier.set("inflight")
        return vec, True
    flight = _Flight(loop, remote=remote)
    _INFLIGHT[k] = flight

    async def fetch_for_flight(t: str) -> list[float]:
        flight.fetching.set()
        return await fetch(t)

    try:
        vec, was_hit = await _embed_uncached(model, k, text, fetch_for_flight, dim, org)
    except BaseException as e:
        flight.vector.set_exception(e if isinstance(e, Exception) else _OwnerGone(repr(e)))
        raise
    else:
        flight.vector.set_result(vec)
        return vec, was_hit
    finally:
        flight.fetching.set()
        if _INFLIGHT.get(k) is flight:
            del _INFLIGHT[k]


class _OwnerGone(RuntimeError):
    """The task embedding a text was cancelled; its waiters embed it themselves."""


def consume_exception(fut: asyncio.Future[Any]) -> None:
    if not fut.cancelled():
        fut.exception()  # a failure nobody awaited is not a loop warning


async def _embed_uncached(
    model: str,
    k: str,
    text: str,
    fetch: Callable[[str], Awaitable[list[float]]],
    dim: int,
    org: str,
) -> tuple[list[float], bool]:
    shared = await _shared_get(model, k, text, dim)
    if shared is not None:
        keep(k, shared)
        _last_tier.set("shared")
        return shared, True
    # The provider embeds the text the key hashes.
    vec = await fetch(query_text(text))
    keep(k, vec)
    _last_tier.set("miss")
    _shared_put(model, k, text, vec, org)
    return vec, False


# Which tier served the last `cached_embed` on this task: process | shared |
# miss. A ContextVar so concurrent embeds on one loop do not read each other's.
_last_tier: contextvars.ContextVar[str] = contextvars.ContextVar("embedding_cache_tier", default="")


def last_tier() -> str:
    return _last_tier.get()


# --- shared tier ---------------------------------------------------------
#
# loom.embedding_cache: (model, key) -> embedding. The key is
# the same sha1 the process tier uses, so the text itself is never stored.
# Every step fails open to the provider: a cache that can raise is a cache
# that adds an outage mode to every search.

SHARED_TABLE = "loom.embedding_cache"
PUT_QUERY_TAG = "embedding_cache.put"
shared_hits = 0
shared_misses = 0
shared_errors = 0
_SHARED_TASKS = TaskSet()


def _shared_enabled(text: str) -> bool:
    cap = settings.embedding_cache_shared_max_chars
    return settings.embedding_cache_shared and (cap <= 0 or len(text) <= cap)


async def _shared_get(model: str, key: str, text: str, dim: int) -> list[float] | None:
    global shared_hits, shared_misses, shared_errors
    if not _shared_enabled(text):
        return None
    try:
        from server.core.ch import get_client

        row = await get_client().query_one(
            f"SELECT embedding FROM {SHARED_TABLE} WHERE model = {{model:String}} "
            "AND key = {key:String} AND dim = {dim:UInt16} ORDER BY created_at DESC LIMIT 1",
            params={"model": model, "key": key, "dim": dim},
        )
    except Exception:  # noqa: BLE001 — fail open to the provider
        shared_errors += 1
        return None
    if not row or not row.get("embedding"):
        shared_misses += 1
        return None
    shared_hits += 1
    return [float(x) for x in row["embedding"]]


def _shared_put(model: str, key: str, text: str, vec: list[float], org: str) -> None:
    """Fire-and-forget insert of a provider result; never awaited by the read."""
    if not _shared_enabled(text) or not vec:
        return
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    from server.core.datetimes import naive_utc_now

    row = {
        "model": model,
        "key": key,
        # The org the key hashes, so its rows can be deleted without their texts.
        "org": org,
        "dim": len(vec),
        "embedding": [float(x) for x in vec],
        "created_at": naive_utc_now(),
    }

    async def _bg() -> None:
        global shared_errors
        try:
            from server.core.ch import get_client, set_query_tag

            set_query_tag(PUT_QUERY_TAG)  # detached: no request tag to inherit
            await get_client().insert(
                SHARED_TABLE, [row], settings={"async_insert": 1, "wait_for_async_insert": 0}
            )
        except Exception:  # noqa: BLE001 — a lost cache write costs one provider call later
            shared_errors += 1

    _SHARED_TASKS.spawn(_bg(), name="embedding-cache-put", detached=True)


def clear_for_model_transition() -> None:
    """Only under drained admission: model labels can hide changed endpoints."""
    if any(not flight.vector.done() for flight in _INFLIGHT.values()):
        raise RuntimeError("Embedding calls have not drained")
    _cache.clear()


def stats() -> dict[str, int]:
    return {
        "size": len(_cache),
        "hits": hits,
        "misses": misses,
        "shared_hits": shared_hits,
        "shared_misses": shared_misses,
        "shared_errors": shared_errors,
    }
