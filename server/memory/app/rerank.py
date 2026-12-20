"""Pluggable per-namespace reranker, shared by memory.search, code.search and
knowledge.search.

When a namespace sets `rerank_endpoint` (or a request sets `rerank`),
`memory.search` POSTs its candidate pool to the endpoint of that NAME and orders
results by the response; code.search and knowledge.search post their fused heads
the same way. Rows an exact identifier match pins keep their place
and are not sent; with fewer than two rows left, no call is made. Names map to
URLs only in the operator's LOOM_RERANK_ENDPOINTS_JSON; a caller never supplies
the URL, and a value that is not a configured name (a URL included) reranks
nothing. Loom owns the data plane, not the model.

Built-in rerankers (no separate service to run): `builtin:openai` (or
`builtin:openai:gpt-4o-mini`) routes through Loom's LLM client;
`builtin:cohere` (or `builtin:cohere:rerank-english-v3.0`) calls Cohere;
`builtin:local` (or `builtin:local:jina-v1-turbo`) scores the first 30 candidates
(`LOCAL_RERANK_TOP`), the rest after them in input order, with a pinned cross-encoder
in this process (`server.embedding.local_rerank`), with no key and no call out once its
files are on disk.

Contract — request body:
{
  "query": "<original query string>",
  "prompt_template": "<the namespace's prompt_template, if any>",
  "candidates": [
    {"memory_key": "k", "namespace": "ns", "content_excerpt": "...",
     "memory_type": "preference", "similarity": 0.82},
    ...
  ]
}

Contract — response body:
{
  "ranked": [
    {"memory_key": "k", "namespace": "ns", "rank_score": 0.91},
    ...
  ]
}

Order of `ranked` is the new order; entries omitted from `ranked` get
appended after in their original order so a flaky reranker can't
silently drop hits. A key can name several candidates (one per session): each
entry naming it takes that key's next candidate in input order.

If the endpoint times out / errors / returns malformed JSON, the
candidate pool is returned in its original order — fail-open. Rerank
is a quality knob, not a correctness gate. The built-in rerankers fail open the same
way. A call held for a plain-HTTP or keyless endpoint (`ModelEndpointInsecure`) also keeps
the input order: nothing was sent.
"""

from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass
from typing import Any

import httpx

from server.clients import _http
from server.core import pg, pg_registry, request_work
from server.core.errors import EgressRefused, ModelEndpointInsecure
from server.core.llm_free import no_llm_call
from server.llm import customer
from server.llm.json_text import strip_code_fence
from server.memory.app.log_once import LogOnce
from server.memory.domain.rerank_names import (
    BUILTIN_OPENAI,
    LOCAL_RERANK_TOP,
    is_rerank_choice,
)
from server.observability import degradations as _degradations
from server.observability import provider_health
from server.observability.genai import llm_stage
from server.settings import (
    BUILTIN_COHERE,
    is_builtin_cohere,
    local_rerank_alias,
    local_rerank_unserved,
    settings,
)

log = logging.getLogger(__name__)


def _timeout() -> httpx.Timeout:
    # not a setting: the connect, write and pool waits; the read is the setting
    return httpx.Timeout(
        connect=2.0, read=settings.memory_search_rerank_timeout_s, write=2.0, pool=2.0
    )


async def _post(url: str, body: dict[str, Any], headers: dict[str, str]) -> httpx.Response:
    """A reranker call on the model client, not followed elsewhere: its hook refuses a
    host off the gateway, sends the identity headers only to the gateway's hosts, and
    reads a gateway's refusal of the call's identity (`server.clients._http`). Its time is
    the request's provider wait."""
    with request_work.provider_wait():
        return await _http.get_model_client().post(
            url, json=body, headers=headers, timeout=_timeout(), follow_redirects=False
        )


_BUILTIN_COHERE_DEFAULT_MODEL = "rerank-english-v3.0"
_COHERE_API_URL = "https://api.cohere.com/v2/rerank"

_RERANK_SYSTEM_PROMPT = """Re-rank memory excerpts by how well they answer a query.

Input: a query and N candidate memories.
Output: a JSON object with one key, "ranked", whose value is the
candidates' integer indices in order from MOST to LEAST relevant.

Rules:
- Include EVERY candidate index. A memory that looks unrelated at a
  glance may answer the query in vocabulary the query doesn't share.
  Demote weak matches to the end of the list; dropping them is
  recall-destroying.
- If N == 0, return {"ranked": []}.
- If two candidates are equally relevant, either order is acceptable.

Output ONLY the JSON object. No commentary, no markdown.

Example (anchors the demote-not-drop rule):
  Query: "what is the user's preferred IDE?"
  Candidates:
    [0] User's IDE is VSCode.
    [1] User has a dog named Bowie.
    [2] User uses VSCode with the Catppuccin theme.
  Output: {"ranked": [0, 2, 1]}   (all three; [1] demoted, not dropped)"""


# Compared and hashed by identity: a caller maps each candidate the reranker hands back to
# its own row by it, since one key can name several rows.
@dataclass(eq=False)
class RerankCandidate:
    memory_key: str
    namespace: str
    content_excerpt: str
    memory_type: str
    similarity: float
    # The score the reranker's reply gave the candidate, set by `rerank`; None when it
    # gave none.
    rank_score: float | None = None


def _scored(candidate: RerankCandidate, score: object) -> RerankCandidate:
    """`candidate`, holding the score a reranker's reply gave it; unchanged for a score
    that is no finite number."""
    if isinstance(score, int | float) and not isinstance(score, bool) and math.isfinite(score):
        candidate.rank_score = float(score)
    return candidate


# Names already logged as not configured, so a namespace holding one logs once per
# process, not once per search.
_UNCONFIGURED_LOGGED = LogOnce()
# Namespaces whose stored builtin:cohere was unset, logged once per process.
_COHERE_UNSET_LOGGED = LogOnce()


def _note_unconfigured(endpoint: str) -> None:
    """Log once that `endpoint` is not a configured name; nothing is posted to it."""
    shown = f"a URL on host {_host_of(endpoint)!r}" if "://" in endpoint else repr(endpoint[:64])
    if not _UNCONFIGURED_LOGGED.first(shown):
        return
    log.warning(
        "rerank endpoint %s is not a name in LOOM_RERANK_ENDPOINTS_JSON; not reranking", shown
    )


def _host_of(url: str) -> str:
    """Bounded span attribute: the reranker's host, never its full URL."""
    try:
        from urllib.parse import urlsplit

        return (urlsplit(url).hostname or "")[:64]
    except Exception:  # noqa: BLE001 — telemetry never raises
        return ""


async def rerank(
    *,
    endpoint: str,
    prompt_template: str,
    query: str,
    candidates: list[RerankCandidate],
    excerpt_chars: int = 300,
    timeout_s: float | None = None,
    own_deadline: bool = False,
) -> list[RerankCandidate]:
    """Call the operator's reranker. Fail-open on every error path.

    Returns the candidates re-ordered by the reranker's response, each holding the score
    the response gave it (`rank_score`); entries missing from the response are appended
    in input order. `timeout_s` bounds the provider call; past it the call fails like any
    other, unless `own_deadline` says it is the caller's own deadline
    (knowledge.search's): builtin:local, which that caller lets bound itself, then keeps
    the order with no provider failure, as the caller's own cut of any other reranker
    does.
    """
    if not endpoint or endpoint == "none" or not candidates:
        return candidates

    if endpoint.startswith(BUILTIN_OPENAI):
        if no_llm_call():
            return candidates  # an LLM reranker; with no LLM call allowed, the fused order
        return await _rerank_with_builtin_openai(
            endpoint,
            query,
            candidates,
            excerpt_chars=excerpt_chars,
            timeout_s=timeout_s,
        )

    if endpoint.startswith(BUILTIN_COHERE):
        return await _rerank_with_builtin_cohere(endpoint, query, candidates, timeout_s)

    if (alias := local_rerank_alias(endpoint)) is not None:
        # A cross-encoder, not an LLM: LLM-free reads keep it.
        return await _rerank_with_builtin_local(
            alias,
            query,
            candidates,
            excerpt_chars=excerpt_chars,
            timeout_s=timeout_s,
            own_deadline=own_deadline,
        )

    url = settings.rerank_endpoint_map().get(endpoint)
    if not url:
        _note_unconfigured(endpoint)
        return candidates

    body: dict[str, Any] = {
        "query": query,
        "prompt_template": prompt_template,
        "candidates": [
            {
                "memory_key": c.memory_key,
                "namespace": c.namespace,
                "content_excerpt": c.content_excerpt,
                "memory_type": c.memory_type,
                "similarity": c.similarity,
            }
            for c in candidates
        ],
    }
    # The operator endpoint is a plain HTTP hop with no LLM client behind it,
    # so nothing else would put it in the waterfall; without this span a slow
    # reranker read as slow retrieval.
    from server.observability.otel import traced

    # Outside the fail-open: a refused call is an error, not a kept order.
    headers = customer.headers(await customer.require())
    try:
        with traced("rerank.http", candidates=len(candidates), endpoint_host=_host_of(url)):
            async with asyncio.timeout(timeout_s):
                resp = await _post(url, body, headers)
            resp.raise_for_status()
            payload = resp.json()
    except ModelEndpointInsecure as e:
        _degradations.partial("rerank", "input_order_kept", e)  # held unsent, logged where held
        return candidates
    except customer.HOLDS:
        raise  # the gateway refused or held the call's identity: never "kept the input order"
    except Exception as e:  # noqa: BLE001 — a failed reranker keeps the input order
        log.warning("rerank.call failed (%s); falling back to input order", e)
        _degradations.note("rerank", "input_order_kept", e)
        return candidates

    ranked = payload.get("ranked") if isinstance(payload, dict) else None
    if not isinstance(ranked, list):
        log.warning("rerank.call returned malformed payload; falling back")
        _degradations.note("rerank", "input_order_kept", "malformed payload")
        return candidates
    provider_health.record_success("rerank")

    # The endpoint names a candidate by (namespace, key), and a key can name several (one per
    # session): each entry takes the key's next candidate in input order.
    by_key: dict[tuple[str, str], list[RerankCandidate]] = {}
    for c in candidates:
        by_key.setdefault((c.namespace, c.memory_key), []).append(c)
    ordered: list[RerankCandidate] = []
    for entry in ranked:
        if not isinstance(entry, dict):
            continue
        ns = entry.get("namespace") or ""
        key = entry.get("memory_key")
        if not key:
            continue
        queue = by_key.get((ns, key))
        if queue:
            ordered.append(_scored(queue.pop(0), entry.get("rank_score")))
    taken = {id(c) for c in ordered}
    ordered.extend(c for c in candidates if id(c) not in taken)
    return ordered


async def _rerank_with_builtin_cohere(
    endpoint: str,
    query: str,
    candidates: list[RerankCandidate],
    timeout_s: float | None = None,
) -> list[RerankCandidate]:
    """Cohere rerank via their hosted API, with COHERE_API_KEY: each candidate the reply
    names carries its `relevance_score` as `rank_score`.

    Fail-open: any error returns candidates in input order.
    """
    from server.core.provider_keys import rerank_key

    api_key = rerank_key("cohere")
    if not api_key:
        log.warning(
            "builtin:cohere rerank requested but COHERE_API_KEY unset; falling back to input order",
        )
        return candidates

    # Optional model override: builtin:cohere:rerank-english-v3.0
    model = endpoint.split(":", 2)[2] if endpoint.count(":") >= 2 else _BUILTIN_COHERE_DEFAULT_MODEL

    body = {
        "model": model,
        "query": query,
        "documents": [c.content_excerpt[:1024] for c in candidates],
        "top_n": len(candidates),
        "return_documents": False,
    }
    from server.observability.otel import traced

    who = await customer.require()  # outside the fail-open: a refusal is an error, not a kept order
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        **customer.headers(who),
    }
    try:
        with traced("rerank.cohere", model=model, candidates=len(candidates)):
            async with asyncio.timeout(timeout_s):
                resp = await _post(_COHERE_API_URL, body, headers)
            resp.raise_for_status()
            payload = resp.json()
    except customer.HOLDS:
        raise  # never "kept the input order"
    except Exception as e:  # noqa: BLE001 — a failed Cohere call keeps the input order
        log.warning("Cohere rerank failed: %s; falling back to input order", e)
        _degradations.note("rerank:cohere", "input_order_kept", e)
        return candidates

    results = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(results, list):
        _degradations.note("rerank:cohere", "input_order_kept", "malformed payload")
        return candidates
    provider_health.record_success("rerank:cohere")
    picked: list[int] = []
    for r in results:
        ix = r.get("index") if isinstance(r, dict) else None
        if isinstance(ix, int) and 0 <= ix < len(candidates):
            _scored(candidates[ix], r.get("relevance_score"))
            picked.append(ix)
    return _in_index_order(candidates, picked)


# (alias, failure) pairs of a local reranker load already logged
_LOCAL_LOAD_FAILED_LOGGED = LogOnce()
# Aliases a search named that this install does not serve (`local_rerankers` does not list
# them, or fastembed is missing), logged once per process.
_LOCAL_UNSERVED_LOGGED = LogOnce()
# (org, namespace) pairs whose stored builtin:local alias this install does not serve,
# logged once per process so an operator can find the rows to change.
_LOCAL_UNSERVED_ROW_LOGGED = LogOnce()


async def _rerank_with_builtin_local(
    alias: str,
    query: str,
    candidates: list[RerankCandidate],
    *,
    excerpt_chars: int = 300,
    timeout_s: float | None = None,
    own_deadline: bool = False,
) -> list[RerankCandidate]:
    """The pinned cross-encoder `alias` names (`LocalReranker.scores`) over the first
    `LOCAL_RERANK_TOP` candidates: those by score, highest first, ties in input order,
    each carrying its score as `rank_score`, then the rest in input order. Each reads the
    first `excerpt_chars` of its excerpt, as builtin:openai does. `timeout_s` None takes
    LOOM_MEMORY_SEARCH_RERANK_TIMEOUT_S, as an HTTP reranker's read does; with
    `own_deadline` it is the caller's, and an inference it cuts counts no provider
    failure. Fail-open: an alias this install does not serve (`local_rerankers` does not
    list it, or fastembed is missing), a model still loading or that failed to load, a
    busy slot, a timeout or an inference error keeps the input order."""
    from server.embedding import local_rerank
    from server.observability.otel import traced

    if unserved := local_rerank_unserved(alias, settings.local_reranker_aliases()):
        if _LOCAL_UNSERVED_LOGGED.first(alias):
            log.warning("%s; searches naming it keep their input order", unserved)
        _degradations.partial("rerank:local", "input_order_kept", unserved)
        return candidates
    # Checked as a provider is, though nothing is sent: a switched-off org gets no rerank
    # here either. Outside the fail-open: a refusal is an error, not a kept order.
    await customer.require()
    head, tail = candidates[:LOCAL_RERANK_TOP], candidates[LOCAL_RERANK_TOP:]
    passages = [c.content_excerpt[:excerpt_chars] for c in head]
    budget = settings.memory_search_rerank_timeout_s if timeout_s is None else timeout_s
    try:
        with traced("rerank.local", model=alias, candidates=len(head)):
            # not provider_health.recording: it would count a loading model as a failure
            try:
                scores = await local_rerank.reranker(alias).scores(query, passages, budget)
            # caught inside the span: a loading model, a busy slot (a deadline passed while
            # waiting for it included) or an inference the caller's own deadline cut is a
            # kept order, not a failed span or call
            except local_rerank.Unready as unready:
                _note_unready(alias, unready.cause)
                return candidates
            except local_rerank.Busy:
                _degradations.partial("rerank:local", "input_order_kept", "busy")
                return candidates
            except TimeoutError as cut:
                if not own_deadline:
                    raise
                _degradations.partial("rerank:local", "input_order_kept", cut)
                log.info("builtin:local rerank cut at the caller's %ss deadline", budget)
                return candidates
        if len(scores) != len(head):
            raise ValueError(f"{len(scores)} scores for {len(head)} candidates")
    except Exception as e:  # noqa: BLE001 — a failed local rerank keeps the input order
        log.warning("builtin:local rerank failed (%r); falling back to input order", e)
        _degradations.note("rerank:local", "input_order_kept", e)
        return candidates
    provider_health.record_success("rerank:local")
    order = sorted(range(len(head)), key=lambda i: -scores[i])  # stable: ties keep order
    return [_scored(head[i], float(scores[i])) for i in order] + tail


def _note_unready(alias: str, cause: BaseException | None) -> None:
    """The kept order of a local reranker that cannot score: no provider failure while it
    loads; a failed load counts as one, and is logged once per alias and cause. A download
    the outbound host check refused (`EgressRefused`) is a setting to fix and counts none."""
    from server.embedding.local_rerank import LOAD_RETRY_S

    if cause is None:
        _degradations.partial("rerank:local", "input_order_kept", "model loading")
        return
    if _LOCAL_LOAD_FAILED_LOGGED.first((alias, type(cause).__name__, str(cause)[:200])):
        log.warning(
            "builtin:local:%s failed to load (%r); searches keep their input order and the "
            "load is tried again after %.0f s",
            alias,
            cause,
            LOAD_RETRY_S,
        )
    if isinstance(cause, EgressRefused):
        _degradations.partial("rerank:local", "input_order_kept", cause)
        return
    _degradations.note("rerank:local", "input_order_kept", cause)


async def _rerank_with_builtin_openai(
    endpoint: str,
    query: str,
    candidates: list[RerankCandidate],
    *,
    excerpt_chars: int = 300,
    timeout_s: float | None = None,
) -> list[RerankCandidate]:
    """Built-in LLM reranker via Loom's existing LLM client.

    Falls back to input order on any failure — never silently drops a hit.
    """
    import json as _json
    import re as _re

    from server.llm.client import get_llm_client, get_llm_client_for_model
    from server.llm.fake import FakeLLMClient

    # Optional model override: builtin:openai:gpt-4o-mini
    model_override = endpoint.split(":", 2)[2] if endpoint.count(":") >= 2 else ""

    candidate_lines = "\n".join(
        f"  [{i}] {c.content_excerpt[:excerpt_chars]}" for i, c in enumerate(candidates)
    )
    user_prompt = (
        f"Query: {query}\n\n"
        f"Candidates:\n{candidate_lines}\n\n"
        'Return the JSON {"ranked": [...]} object now.'
    )
    # Output is one index per candidate (~6 tokens); scale the budget to the
    # pool so a fixed cap can't truncate the ranking and pin deep hits.
    rerank_max_tokens = min(4096, max(256, len(candidates) * 6 + 64))

    try:
        client = get_llm_client()
        # FakeLLMClient can't rerank — fail-open so unit tests don't need an LLM.
        if isinstance(client, FakeLLMClient):
            return candidates
        # A per-model client, never a mutated shared one: `client` comes from a
        # process-wide cache, and concurrent requests with different overrides
        # would observe each other's model (cost accumulator and
        # `gen_ai.request.model` mis-attributed). get_llm_client_for_model
        # keeps a separate cache entry per (provider, model).
        if model_override:
            client = get_llm_client_for_model(model_override)
        with llm_stage("inline_rerank"):
            # Outside the deadline: the client's own check then finds the switch
            # and identity cached.
            await customer.require()
            async with asyncio.timeout(timeout_s):
                result = await client.complete(
                    system=_RERANK_SYSTEM_PROMPT,
                    user=user_prompt,
                    max_tokens=rerank_max_tokens,
                )
    except ModelEndpointInsecure as e:
        _degradations.partial("rerank:openai", "input_order_kept", e)  # held unsent
        return candidates
    except customer.HOLDS:
        raise  # a refusal or an unread switch: never "kept the input order"
    except Exception as e:  # noqa: BLE001 — a failed LLM rerank keeps the input order
        log.warning("builtin:openai rerank failed (%s); fallback", e)
        # Health off, since nothing records a success under rerank:openai.
        _degradations.partial("rerank:openai", "input_order_kept", e)
        return candidates

    try:
        text = strip_code_fence(result.text)
        start = text.find("{")
        end = text.rfind("}")
        if start == -1 or end <= start:
            raise ValueError("no JSON object")
        payload = _json.loads(text[start : end + 1])
        ranked = payload.get("ranked")
        if not isinstance(ranked, list):
            raise ValueError("ranked must be a list")
        indices: list[int] = []
        for item in ranked:
            if isinstance(item, int):
                indices.append(item)
            elif isinstance(item, str) and _re.fullmatch(r"\d+", item):
                indices.append(int(item))
    except (ValueError, _json.JSONDecodeError) as e:
        log.warning("builtin:openai rerank parse failed (%s); fallback", e)
        _degradations.partial("rerank:openai", "input_order_kept", f"parse: {e}")
        return candidates

    return _in_index_order(candidates, indices)


def _in_index_order(candidates: list[RerankCandidate], indices: list[int]) -> list[RerankCandidate]:
    """The candidates `indices` names first, each once and in that order, then the others
    in input order: a ranking that leaves a hit out never drops it."""
    n = len(candidates)
    seen: set[int] = set()
    ordered: list[RerankCandidate] = []
    for ix in indices:
        if 0 <= ix < n and ix not in seen:
            ordered.append(candidates[ix])
            seen.add(ix)
    ordered.extend(c for i, c in enumerate(candidates) if i not in seen)
    return ordered


async def get_namespace_rerank_config(
    org: str,
    namespace: str,
) -> tuple[str, str]:
    """Look up (rerank_endpoint, rerank_prompt_template) for a namespace.

    Returns ("", "") when none is set or the stored one cannot run here.
    """
    try:
        if pg.enabled():
            row = await pg_registry.row(
                org, namespace, ("rerank_endpoint", "rerank_prompt_template")
            )
        else:
            from server.core.ch import get_client

            row = await get_client().query_one(
                """
                SELECT
                    ifNull(rerank_endpoint, '') AS rerank_endpoint,
                    ifNull(rerank_prompt_template, '') AS rerank_prompt_template
                FROM loom.namespaces FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                LIMIT 1
                """,
                params={"org": org, "ns": namespace},
            )
    except Exception as e:  # noqa: BLE001 — a failed config read means no reranker
        _degradations.partial("memory.search", "rerank_config_unread", e)
        log.warning("rerank config lookup failed: %s", e)
        return "", ""
    if not row:
        return "", ""
    endpoint = str(row.get("rerank_endpoint") or "").strip()
    if not is_rerank_choice(endpoint):
        # a row written before endpoints were names (a raw URL): never posted to
        _note_unconfigured(endpoint)
        return "", ""
    if endpoint == "none":
        return "", ""
    if settings.gateway_required() and is_builtin_cohere(endpoint):
        # Stored before the gateway was required: Cohere's own API would be
        # refused at each search, unseen behind the fail-open, so it is unset.
        if _COHERE_UNSET_LOGGED.first((org, namespace)):
            log.warning(
                "%s/%s reranks with builtin:cohere, refused while %s is set: not reranked",
                org,
                namespace,
                settings.gateway_required_by(),
            )
        return "", ""
    if (alias := local_rerank_alias(endpoint)) is not None and (
        unserved := local_rerank_unserved(alias, settings.local_reranker_aliases())
    ):
        # Stored before its alias left `local_rerankers`, or on an install without
        # fastembed: the search plans as with no reranker, so it takes no reranker's wider
        # pool or unmatched rows that nothing would order, and says why in `degraded`.
        if _LOCAL_UNSERVED_ROW_LOGGED.first((org, namespace)):
            log.warning(
                "%s/%s stores a reranker this install cannot run (%s): not reranked",
                org,
                namespace,
                unserved,
            )
        _degradations.partial("rerank:local", "input_order_kept", unserved)
        return "", ""
    return (endpoint, row.get("rerank_prompt_template") or "")
