"""Sequential step pipeline for memory.set_from_messages.

The default (`fetch_existing → llm_extract → hash_dedup → bulk_write`)
reproduces the no-custom-steps behavior; per-request `pipeline_steps`
reorder or skip steps. Each step is addressed by a registered step ID
(`loom.<name>` for the built-ins) and reads/writes the shared `WorkflowState`.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from typing import TYPE_CHECKING, Any, cast

from server.core.background import gather_or_cancel
from server.core.datetimes import parse_iso_dt
from server.core.errors import PreconditionFailedError, caller_text
from server.core.hashing import hash_text
from server.core.naming import SENTINEL
from server.embedding.documents import fit_inputs
from server.memory.api.models_bulk import (
    FORGOTTEN,
    REFUSED,
    REJECTED_BEFORE,
    MemoryBulkSetInput,
    _BulkSetEntry,
    _RefusedFact,
    refused_facts,
)
from server.memory.api.models_crud import MemoryDeleteInput
from server.memory.app import capture_review, link_suggestions, user_corrections
from server.memory.app.assistant_learnings import file_assistant_rules
from server.memory.app.extract import line_isolation
from server.memory.app.pipeline_state import PipelineStep, StepCallable, WorkflowState
from server.memory.domain import memory_stage
from server.memory.domain.decision_schema import (
    CONSTRAINT_TAG,
    DECISION_TAG,
    PROPOSED_TAG,
    SCHEMA_NAME,
)
from server.memory.domain.extracted_facts import (
    _disambiguate_key,
    _merge_extractions,
    _source_role_tags,
    foresight_end,
    judge_verdict,
    judged_confidence,
    keep_latest_per_key,
    keep_latest_relation_keyed,
)
from server.memory.domain.forget_requests import (
    MAX_FORGET_REQUESTS,
    forget_requests_from_messages,
    forget_targets,
    is_forget_request,
    replacement_facts,
)
from server.memory.domain.ownership import ownership_of, user_names_in
from server.memory.domain.past_time import start_before_end
from server.memory.domain.premise_facts import premise_facts_from_messages
from server.memory.domain.recall_echoes import key_tokens, recall_echoes
from server.observability import degradations
from server.settings import settings

if TYPE_CHECKING:
    from server.memory.app.durability_verifier import Decides, VerifyResult
    from server.memory.store import MemoryRow

log = logging.getLogger(__name__)


# Step callables by step ID.
_REGISTRY: dict[str, StepCallable] = {}


def register_step(step_id: str, callable_: StepCallable) -> None:
    """Register a callable under a step_id. Replaces existing registration."""
    _REGISTRY[step_id] = callable_


def registered_step_ids() -> list[str]:
    return sorted(_REGISTRY.keys())


# Default pipeline. Operators can override per call via `pipeline_steps`.
DEFAULT_PIPELINE: list[PipelineStep] = [
    PipelineStep(step_id="loom.fetch_namespace_categories"),
    PipelineStep(step_id="loom.fetch_existing_memories"),
    PipelineStep(step_id="loom.llm_extract"),
    PipelineStep(step_id="loom.drop_recall_echoes"),
    PipelineStep(step_id="loom.drop_session_echoes"),
    PipelineStep(step_id="loom.drop_activity_narration"),
    PipelineStep(step_id="loom.drop_non_durable"),
    PipelineStep(step_id="loom.verify_durable"),
    PipelineStep(step_id="loom.hash_dedup"),
    PipelineStep(step_id="loom.bulk_write"),
]


async def run_pipeline(
    steps: list[PipelineStep],
    state: WorkflowState,
) -> WorkflowState:
    """Execute steps in order against the shared state.

    Each step is responsible for its own error handling — fetch steps
    log, record the failure in `state.errors` and skip (preserving
    state). `loom.llm_extract` is the one
    fail-CLOSED step: its `ExtractionError` aborts the pipeline and the
    handler surfaces it as 502. `state.errors` is returned to the caller
    as `pipeline_errors` so fail-open skips are visible, not silent.
    """
    from server.observability.otel import traced

    # One span per step, name fixed and step_id carried as an attribute: the
    # step ids come from the request, so putting the id in the span NAME would
    # let a caller mint unbounded span names.
    for step in steps:
        _t0 = time.perf_counter()
        try:
            with traced("pipeline.step", step=step.step_id):
                callable_ = _REGISTRY.get(step.step_id)
                if callable_ is None:
                    log.warning(
                        "pipeline: unknown step_id %r; skipping. registered: %s",
                        step.step_id,
                        ",".join(registered_step_ids()),
                    )
                    state.errors.append(f"unknown_step:{step.step_id}")
                    continue
                await callable_(state, step.config)
        finally:
            # The step's wall time rides the state so the
            # response can say which step was slow (a span needs a trace lookup).
            state.stage_ms[f"step.{step.step_id}"] = round((time.perf_counter() - _t0) * 1000.0, 1)
    return state


# ============================================================
# Built-in steps
# ============================================================


# Registered categories the extraction prompt offers as tags for new rows, by name.
OFFERED_CATEGORIES = 32  # not a setting: the prompt's size


async def _step_fetch_namespace_categories(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Populate state.namespace_categories from loom.categories.

    Pulled once per ingest call; the LLM extractor uses this list to
    anchor emitted tags to the registered taxonomy. Empty list = no
    injection in the extraction prompt = free-form tags.
    Fail-open: any CH error leaves the list empty.
    """
    del config
    from server.core.ch import get_client

    try:
        rows = await get_client().query_all(
            """
            SELECT name, description, substring(summary, 1, 200) AS summary
            FROM loom.categories FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tombstoned_at IS NULL
            ORDER BY name
            LIMIT {lim:UInt32}
            """,
            params={"org": state.org, "ns": state.namespace, "lim": OFFERED_CATEGORIES},
        )
        state.namespace_categories = [
            {
                "name": str(r["name"]),
                "description": str(r["description"] or ""),
                "summary": str(r["summary"] or ""),
            }
            for r in rows
        ]
    except Exception as e:  # noqa: BLE001 — categories only steer the prompt
        log.warning("fetch_namespace_categories step failed: %s", e)
        state.namespace_categories = []
    return state


async def _read_ontology(state: WorkflowState) -> None:
    """Fill the namespace's accepted entity types and verbs (`load_ontology`, cached). A
    failed read is noted and offers none: the extraction runs without the block."""
    from server.identity.app.namespace_ontology import load_ontology

    try:
        entries = await load_ontology(state.org, state.namespace)
    except Exception as e:  # noqa: BLE001 — the ontology only steers the prompt; the ingest stands
        degradations.partial("memory.set_from_messages", "entity_types_unread", e)
        log.warning("set_from_messages: ontology unread (%s); extracting without types", e)
        return
    state.namespace_entity_types = [
        (e.name, e.description) for e in entries if e.kind == "entity_type"
    ]
    state.namespace_verbs = [e.name for e in entries if e.kind == "relation_verb"]


def _accepted_types(given: Any, accepted: list[tuple[str, str]]) -> dict[str, str]:
    """Of a fact's `entity_types`, those whose type the namespace accepts, by the
    registered name (the model's spelling is matched case-insensitively)."""
    names = {name.lower(): name for name, _ in accepted}
    return {e: names[t.lower()] for e, t in (given or {}).items() if t.lower() in names}


async def _step_fetch_existing_memories(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Populate state.existing_memories via semantic ANN against the
    namespace. Limit configurable; default 50.
    """
    del config
    import server.memory.store as memory_repo
    from server.memory.app.handlers import _fetch_relevant_existing_memories

    try:
        identity = memory_repo.Identity(
            org=state.org,
            namespace=state.namespace,
            agent=state.agent,
            user_id=state.user_id,
            session_id=state.session_id,
        )
        found = await _fetch_relevant_existing_memories(
            identity,
            state.messages,
            limit=50,
            line=line_isolation.capture_line(state),
        )
        # Only a coding capture's prompt marks a session or branch row and has a scope
        # field: any other capture extracts everywhere facts, judged against no such row.
        state.existing_memories = (
            found
            if _is_session_capture(state)
            else [m for m in found if not m.get("scope", "").startswith(("session|", "branch|"))]
        )
    except Exception as e:  # noqa: BLE001 — a failed existing-memory read must not fail extraction
        log.warning("fetch_existing_memories step failed: %s", e)
        state.existing_memories = []
        # `memory.set_from_messages` returns these as `pipeline_errors`: the kind.
        state.errors.append(f"fetch_existing_failed:{caller_text(e)}")
    # Whether the capture is asked for user corrections, and what one may name: the served
    # memories, which only the corrections call is shown.
    state.ask_user_corrections = await user_corrections.should_ask(state)
    state.served_keys, state.served_heads = await user_corrections.served_context(state)
    return state


# What the extract step notes when LOOM_LLM_PROVIDER=none skips its extraction.
_SKIPPED = "extraction_skipped"

# Each skip the extract step makes under `skips_watched`, apart from the note: a unit's notes
# are for the caller's reply, capped, and a failed note is dropped.
_watched: ContextVar[list[str] | None] = ContextVar("extraction_skips", default=None)


@contextmanager
def skips_watched() -> Iterator[list[str]]:
    """A list that gains an entry each time the extract step under it skips extraction for
    LOOM_LLM_PROVIDER=none (`note_extraction_skipped`): a session replay acts on it."""
    skips: list[str] = []
    token = _watched.set(skips)
    try:
        yield skips
    finally:
        _watched.reset(token)


def note_extraction_skipped() -> None:
    """The note the extract step leaves when LOOM_LLM_PROVIDER=none skips its extraction,
    and the skip `skips_watched` records. Record mode leaves both too (`extract.handler`)."""
    if (skips := _watched.get()) is not None:
        skips.append(_SKIPPED)
    degradations.partial("llm", _SKIPPED, "LOOM_LLM_PROVIDER=none")


async def _step_llm_extract(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Run the LLM extractor and populate state.extracted_facts.

    Fail-closed: an `ExtractionError` propagates out of the pipeline to
    the handler's 502 path. Catching it here and returning a state with
    zero facts would make `memory.set_from_messages` answer HTTP 200 with
    `written=[]` — the caller's transcript silently lost, which is the
    exact outcome the extractor's fail-closed contract exists to prevent
    (see memory/app/extract/). Under LOOM_LLM_PROVIDER=none there is no extractor, and
    the step returns that state on purpose: no extracted fact beyond a session capture's
    stated fix record (`_session_capture_unread`) and the `extraction_skipped` note, while
    the handler still keeps the turns as evidence and the write step's passes that read
    the turns still run.

    Config options:
        judge: bool   — override the judge gate (default False on
                        messages path; see handle_memory_set_from_messages)
    """
    from server.memory.app.extract import (
        _use_compact_prompt,
        extract_from_messages,
    )
    from server.memory.app.extract.prompts import entity_types_block

    if settings.llm_disabled():
        # No extractor: a session capture is read as with its model calls off.
        note_extraction_skipped()
        return await _session_capture_unread(state) if _is_session_capture(state) else state
    if _is_session_capture(state) and not settings.memory_extract_session_captures:
        return await _session_capture_unread(state)
    judge_enabled = bool(config.get("judge", False))
    segments = await _plan_segments(state)
    state.segments = len(segments)
    # The coverage sweep is the namespace's choice; one lookup
    # per ingest, shared by every segment.
    from server.memory.app.coverage_sweep_gate import resolve as _resolve_sweep

    # Per-call override first, then the namespace
    # switch, then the density gates inside the extractor.
    sweep_override = (
        state.coverage_sweep
        if state.coverage_sweep is not None
        else await _resolve_sweep(state.org, state.namespace)
    )
    # The density/uncovered auto-gates are tuned on multi-session conversations.
    # A session capture never takes them: under its coding-session rules a turn
    # without a fact is the answer, and the sweep's prompt carries none of those
    # rules. In a short trajectory replay (a lookup, a test run) the
    # statement-dense turn is a report of tool results; a longer replay keeps the
    # sweep. An explicit namespace/per-call switch still wins.
    min_turns = int(settings.memory_extract_coding_sweep_min_user_turns)
    coding_off = sweep_override is None and (
        _is_session_capture(state)
        or (_is_coding_capture(state) and _user_turns(state.messages) < min_turns)
    )
    sweep_override = False if coding_off else sweep_override
    # What the session's tool calls show of a change its tests passed on: only then is
    # the extractor asked for a fix record.
    from server.memory.app import fix_records

    activity = await fix_records.activity_of(state) if _is_session_capture(state) else None
    # A session capture's prompt carries no entity types, so it reads none.
    if not _is_session_capture(state):
        await _read_ontology(state)

    async def _one(seg_messages: list[dict[str, Any]], last: list[dict[str, Any]] | None) -> Any:
        return await extract_from_messages(
            seg_messages,
            max_tokens=state.max_tokens,
            observation_date=state.observation_date,
            existing_memories=state.existing_memories or None,
            last_messages=last or None,
            custom_instructions=state.extraction_instructions,
            operator_policy=state.operator_policy,
            judge=judge_enabled,
            namespace_categories=state.namespace_categories or None,
            types_block=entity_types_block(state.namespace_entity_types, state.namespace_verbs),
            coverage_sweep=sweep_override,
            speaker_attribution=not _is_coding_capture(state),
            coverage_sweep_source=(
                "per_call"
                if state.coverage_sweep is not None
                else ("coding" if coding_off else "namespace" if sweep_override is not None else "")
            ),
            org=state.org,
            namespace=state.namespace,
            llm_cache=state.llm_cache,
            # The WHOLE input decides, so a short
            # segment of a long transcript keeps the full prompt.
            compact_prompt=_use_compact_prompt(state.messages),
            agent_learnings=_agent_learnings_on(state),
            coding_session=_is_session_capture(state),
            fix_record=activity is not None,
        )

    async def _facts() -> list[tuple[int, Any]]:
        if len(segments) == 1:
            return [(0, await _one(state.messages, state.last_messages or None))]
        # One extraction per segment, concurrently (bounded). Each
        # segment after the first sees the tail of the previous one as
        # `last_messages` so a reference across the boundary still resolves.
        sem = asyncio.Semaphore(4)

        async def _run(k: int, seg: Any) -> tuple[int, Any]:
            msgs = state.messages[seg.start : seg.end]
            last = (
                state.messages[max(0, seg.start - 2) : seg.start]
                if k > 0
                else (state.last_messages or None)
            )
            async with sem:
                return seg.start, await _one(msgs, last)

        return list(await asyncio.gather(*[_run(k, s) for k, s in enumerate(segments)]))

    # User corrections are asked for in a call of their own, beside the fact call, so the
    # fact call's prompt and input are the same whether or not the capture counts them. A
    # call that raises (a hold, a failed extraction) stops the other: the capture is
    # replayed or refused whole, so nothing spends on it meanwhile.
    facts, asked = await gather_or_cancel(_facts(), user_corrections.find_corrections(state))
    parts = cast(list[tuple[int, Any]], facts)
    found = cast(user_corrections.Found, asked)
    state.user_corrections = found.items
    extraction = _merge_extractions(parts)
    state.extract_prompt_keys = [
        str(getattr(ex, "prompt_key", "") or "")
        for _, ex in sorted(parts, key=lambda p: p[0])
        if getattr(ex, "prompt_key", "")
    ]
    _note_spend(state, parts, found, extraction.llm_result)
    state.dropped_parse = int(getattr(extraction, "dropped_parse", 0) or 0)
    state.dropped_judge_wrong = int(getattr(extraction, "dropped_judge_wrong", 0) or 0)
    from server.memory.app.drops import record_drop

    if state.dropped_parse:
        record_drop(
            state.org,
            state.namespace,
            "extract.parse",
            "discarded",
            n=state.dropped_parse,
        )
    if state.dropped_judge_wrong:
        record_drop(
            state.org,
            state.namespace,
            "extract.judge",
            "wrong",
            n=state.dropped_judge_wrong,
        )
    # The response did not fit the output budget: "retried" cost a second
    # call, "salvaged" lost the tail of the payload. One row per call so
    # the rate per thousand extractions is readable from loom.memory_drops.
    truncation = str(getattr(extraction, "truncation", "") or "")
    if truncation in ("retried", "salvaged"):
        record_drop(state.org, state.namespace, "extract.truncate", truncation)
    state.extracted_facts = [
        {
            "key": f.memory_key,
            "value": f.value,
            "tags": line_isolation.model_tags(f.tags),
            "scope": f.scope,
            "entities": list(f.entities or []),
            "entity_types": dict(getattr(f, "entity_types", None) or {}),
            "linked_keys": list(f.linked_keys or []),
            "source_message_indices": list(f.source_message_indices or []),
            "relations": [list(r) for r in (f.relations or [])],
            "key_from_relation": bool(getattr(f, "key_from_relation", False)),
            # Per-occurrence derived operands carried to loom.derived_facts.
            "derived": [dict(d) for d in (getattr(f, "derived", None) or [])],
            "temporal_anchor": f.temporal_anchor,
            "temporal_confidence": float(getattr(f, "temporal_confidence", 0.0) or 0.0),
            "valid_at": f.valid_at,
            "valid_to": f.valid_to,
            "foresight": getattr(f, "foresight", None),
            "about": str(getattr(f, "about", "") or "user"),
            "forget": bool(getattr(f, "forget", False)),
            "files": list(getattr(f, "files", None) or []),
            "concepts": list(getattr(f, "concepts", None) or []),
            "question_topic": str(getattr(f, "question_topic", "") or ""),
            "judge_verdict": f.judge_verdict,
            "prompt_version": extraction.prompt_version,
            "evidence": str(getattr(f, "evidence", "") or ""),
            "grounding": str(getattr(f, "grounding", "") or ""),
            "stage": str(getattr(f, "stage", "") or ""),
        }
        for f in extraction.facts
    ]
    if _is_session_capture(state):
        await fix_records.settle(state, activity, _repository_tags(state))
    return state


def _note_spend(
    state: WorkflowState,
    parts: list[tuple[int, Any]],
    found: user_corrections.Found,
    facts_usage: Any,
) -> None:
    """The capture's spend over every model call it made, the corrections call's too: the
    cache hits and misses, the tokens, and the provider that answered."""
    from server.memory.app.extract.client import _merge_llm_results

    calls = [*(ex for _, ex in parts), found]
    state.llm_cache_hits = sum(int(getattr(ex, "llm_cache_hits", 0) or 0) for ex in calls)
    state.llm_cache_misses = sum(int(getattr(ex, "llm_cache_misses", 0) or 0) for ex in calls)
    llm = facts_usage if found.usage is None else _merge_llm_results(found.usage, facts_usage)
    state.tokens_in = llm.tokens_in
    state.tokens_out = llm.tokens_out
    state.cached_tokens_in = int(getattr(llm, "cached_input_tokens", 0) or 0)
    state.llm_provider = llm.provider
    state.llm_model = llm.model


async def _session_capture_unread(state: WorkflowState) -> WorkflowState:
    """The extract step of a session capture on a deployment that turned its model calls
    off (`memory_extract_session_captures`), or under LOOM_LLM_PROVIDER=none:
    no model reads its turns, so what the user said and what the session worked out are
    not extracted. Its one extracted fact is the fix record stated from what the client
    named (`fix_record.written`), when the session's tests passed on a change whose
    definitions the client named. It is marked as a model's record is
    (`fix_records.mark`). A record the session already holds does not hold it back, as it
    does where an extractor is asked (`fix_records.settle`): here that record is a stated
    one too, and a later capture of the session (a resume) revises it with what the
    session changed since."""
    from server.memory.app import fix_records
    from server.memory.domain import fix_record

    activity = await fix_records.activity_of(state)
    record = fix_record.written(activity, _repository_tags(state), str(state.session_id))
    fix_records.mark(state, [record] if record else [])
    return state


async def _fetch_for_forget_requests(
    state: WorkflowState, requests: list[dict[str, Any]], *, limit: int = 10
) -> list[dict[str, Any]]:
    """The existing rows nearest each forget request's own clause: one ANN read per
    request, fail-open, so the target is a candidate even when the window's batch-level
    fetch missed it."""
    if not requests:
        return []
    import server.memory.store as memory_repo
    from server.memory.app.handlers import _fetch_relevant_existing_memories

    identity = memory_repo.Identity(
        org=state.org,
        namespace=state.namespace,
        agent=state.agent,
        user_id=state.user_id,
        session_id=state.session_id,
    )
    seen = {str(r.get("memory_key") or "") for r in state.existing_memories}
    out: list[dict[str, Any]] = []
    for req in requests:
        clause = str(req.get("value") or "").strip()
        if not clause:
            continue
        try:
            rows = await _fetch_relevant_existing_memories(
                identity, [{"role": "user", "content": clause}], limit=limit
            )
        except Exception as e:  # noqa: BLE001 — a missed candidate, never a failed write
            degradations.partial("memory.set_from_messages", "forget_candidates_unread", e)
            log.warning("forget request: candidate fetch failed (open): %s", e)
            continue
        for r in rows or []:
            k = str(r.get("memory_key") or "")
            if k and k not in seen:
                seen.add(k)
                out.append(r)
    return out


async def _retire_forgotten(state: WorkflowState, keys: set[str]) -> int:
    """Tombstone the live row of every key the user asked to forget, under
    this identity's org/namespace and any agent/session (the row may have
    been written in an earlier session). Refusal policy failures stop extraction."""
    from server.memory.app.handlers import handle_memory_delete

    n = 0
    for key in sorted(keys):
        out = await handle_memory_delete(
            MemoryDeleteInput(
                org=state.org,
                namespace=state.namespace,
                agent="*",
                user_id=state.user_id or "-",
                session_id="-",
                memory_key=key,
            )
        )
        n += 1 if getattr(out, "tombstoned", False) else 0
    return n


async def _retire_own_session_rows(state: WorkflowState, keys: set[str]) -> set[str]:
    """Tombstone each of `keys` whose live row this request's own session wrote under
    its declared class, and return those keys. An imported transcript's request to
    forget was said after what its session's earlier windows stored (the queue
    replays one namespace's windows in order), but not after a row another session or
    agent wrote, which stays. Each row is read and deleted under the request's exact
    identity, at the version read, so a row revised in between stays too. A request
    with no session or no agent (`*` reads every agent's row) retires nothing.

    A retry breaks the order: a window that fails goes back to the queue after its
    backoff while the session's later windows replay, so a later window's request
    finds no row of the failed one, and the retry then stores what was asked
    forgotten."""
    if state.session_id in ("", SENTINEL) or state.agent in ("*", SENTINEL):
        return set()
    import server.memory.store as memory_repo
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.app.handlers import handle_memory_delete

    who = {
        "org": state.org,
        "namespace": state.namespace,
        "agent": state.agent,
        "user_id": state.user_id or "-",
        "session_id": state.session_id,
    }
    retired: set[str] = set()
    for key in sorted(keys):
        row = await memory_repo.get_by_key(
            memory_repo.Identity(**who), key, scope=WHOLE_NAMESPACE, fresh=True, strong=True
        )
        if row is None or row.source_class != state.source_class:
            continue
        try:
            out = await handle_memory_delete(
                MemoryDeleteInput(**who, memory_key=key), expected_version=row.version
            )
        except PreconditionFailedError:
            continue  # revised since the read: no longer the row the session wrote
        if out.tombstoned:
            retired.add(key)
    return retired


async def _plan_segments(state: WorkflowState) -> list[Any]:
    """The segments this extraction reads: fixed size windows for a long or
    heavy session, else one segment covering everything.

    Size windows: one extraction call over a long session
    emits roughly the same number of facts whatever the length (220
    messages → 36 facts, every location line dropped), so past
    `memory_extract_size_segment_messages` the session is read in fixed
    windows of `memory_extract_size_segment_turns` turns."""
    from server.memory.domain.topic_segment import Segment, size_segments
    from server.settings import settings

    cap = int(settings.memory_extract_size_segment_messages)
    # A character budget triggers the same windows for a
    # short-but-heavy session (tool results carried whole).
    char_cap = int(settings.memory_extract_size_segment_chars)
    total_chars = (
        sum(len(str(m.get("content", "") or "")) for m in state.messages) if char_cap else 0
    )
    if (cap and len(state.messages) > cap) or (char_cap and total_chars > char_cap):
        state.segmenter = "size"
        return size_segments(
            state.messages,
            turns_per_segment=int(settings.memory_extract_size_segment_turns),
            max_segments=int(settings.memory_extract_size_segment_max),
            chars_per_segment=char_cap,
        )
    return [Segment(idx=0, start=0, end=len(state.messages), turns=0)]


async def _existing_keys_named(state: WorkflowState, tokens: set[str]) -> set[str]:
    """Which of `tokens` are live keys of the namespace: the fetched
    neighbours first, then one bounded lookup for the rest (fail-open)."""
    known = {str(m.get("memory_key") or "") for m in state.existing_memories or []}
    found = {t for t in tokens if t in known}
    rest = sorted(t for t in tokens if t not in found)
    if not rest:
        return found
    try:
        from server.core.ch import get_client
        from server.identity.app.request_scope import request_scope
        from server.identity.domain.read_scope import scope_and

        params: dict[str, Any] = {"org": state.org, "ns": state.namespace, "keys": rest[:64]}
        # Only keys the caller may read count: another user's key is no echo.
        in_scope = scope_and(request_scope(), params)
        rows = await get_client().query_all(
            f"""
            SELECT DISTINCT memory_key
            FROM loom.memory FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND memory_key IN {{keys:Array(String)}} AND tombstoned_at IS NULL{in_scope}
            """,
            params=params,
        )
        found |= {str(r.get("memory_key") or "") for r in rows or []}
    except Exception as e:  # noqa: BLE001 — fail open: an unknown key is not an echo
        degradations.partial("memory.set_from_messages", "echo_check_skipped", e)
        log.warning("recall-echo key lookup failed (non-fatal): %s", e)
    return found


def _record_apart(state: WorkflowState) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """A session capture's fix record, and the capture's other facts. The record is not
    the echo steps' or the verifier's to judge: it names every changed definition
    between backticks and reports an edit, by rule, and the session's tool calls are
    what vouch for it. Only a session capture has one (`fix_records.settle`): the tag on
    any other capture's fact vouches for nothing."""
    from server.memory.domain import fix_record

    settled = _is_session_capture(state)
    held: list[dict[str, Any]] = []
    facts: list[dict[str, Any]] = []
    for f in state.extracted_facts or []:
        (held if settled and fix_record.is_fix_record(f) else facts).append(f)
    return held, facts


async def _step_drop_recall_echoes(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Drop extracted facts, but a session capture's fix record, that restate a memory
    the namespace already holds by name. `state.skipped_recall_echo` counts them."""
    del config
    held, facts = _record_apart(state)
    tokens: set[str] = set()
    for fact in facts:
        tokens.update(key_tokens(str(fact.get("value") or "")))
    if not tokens:
        return state
    existing = await _existing_keys_named(state, tokens)
    if not existing:
        return state
    drop = set(recall_echoes(facts, existing))
    if drop:
        state.extracted_facts = [f for i, f in enumerate(facts) if i not in drop] + held
        state.skipped_recall_echo = len(drop)
        log.info(
            "set_from_messages: dropped %d recall echo(es) naming existing keys %s",
            len(drop),
            sorted(existing)[:6],
        )
    return state


async def _step_drop_session_echoes(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Drop extracted facts that restate what the session's own Loom tool
    calls wrote, asked or were answered: the tool already
    persisted or served that text, so a re-extracted copy can only duplicate
    it — or contradict it once the session moved the key on. A session capture's fix
    record is kept: a call that named a definition the session went on to change is no
    record of the change."""
    del config
    from server.memory.domain import session_echoes

    held, facts = _record_apart(state)
    test_values = (
        session_echoes.synthetic_test_values(state.messages) if _is_coding_capture(state) else []
    )
    values = [*state.session_values, *test_values]
    if not facts or not values:
        return state
    kept, dropped = session_echoes.partition(facts, values)
    if dropped:
        state.extracted_facts = kept + held
        state.skipped_session_echo = len(dropped)
        log.info(
            "set_from_messages: dropped %d session echo(es) %s",
            len(dropped),
            [str(f.get("key") or f.get("memory_key") or "") for f in dropped][:6],
        )
    return state


async def _step_drop_activity_narration(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Drop extracted facts that narrate a session's tool activity ("User read
    lines 1-1000 of X", "Claude ran a command on …") with no durable outcome,
    and, in a trajectory replay, name the agent where the model wrote "User".
    `state.skipped_activity` counts the drops."""
    del config
    from server.memory.app.trajectory_notes import TRAJECTORY_EXTRACTION_INSTRUCTIONS
    from server.memory.domain import activity_facts

    facts = list(state.extracted_facts or [])
    if not facts:
        return state
    kept, dropped = activity_facts.partition(facts)
    if TRAJECTORY_EXTRACTION_INSTRUCTIONS in (state.extraction_instructions or ""):
        kept = [
            {**f, "value": activity_facts.subject_to_agent(f.get("value"), state.agent)}
            for f in kept
        ]
    state.extracted_facts = kept
    if dropped:
        state.skipped_activity = len(dropped)
        log.info(
            "set_from_messages: dropped %d activity-narration fact(s) %s",
            len(dropped),
            [str(f.get("key") or "") for f in dropped][:6],
        )
    return state


def _is_session_capture(state: WorkflowState) -> bool:
    """A coding plugin's capture of a session's own turns (not a trajectory replay,
    whose turns are tool actions read under their own instructions): the plugins tag
    every capture with the client that ran the session (`memory_stage.CODING_SOURCES`)."""
    return memory_stage.is_coding_capture(state.extra_tags or ())


def _is_coding_capture(state: WorkflowState) -> bool:
    from server.memory.app.trajectory_notes import TRAJECTORY_EXTRACTION_INSTRUCTIONS

    if TRAJECTORY_EXTRACTION_INSTRUCTIONS in (state.extraction_instructions or ""):
        return True
    return _is_session_capture(state)


def _agent_learnings_on(state: WorkflowState) -> bool:
    """Whether the extractor is asked for the assistant's rules about itself: when
    the op turned them on (`state.agent_learnings`, settled once from the deployment
    setting and the request). A coding session's assistant narrates its work, so a
    coding capture never is; nor is a request with no agent to file for (a token
    pinned to one end user that names no agent), or with no assistant turn to read a
    rule from (a user-only call, an observation replay)."""
    if _is_coding_capture(state) or not state.rule_agent:
        return False
    if not any(str(m.get("role") or "") == "assistant" for m in state.messages):
        return False
    return state.agent_learnings


def _user_turns(messages: list[dict[str, Any]] | None) -> int:
    return sum(1 for m in messages or [] if str(m.get("role") or "") == "user")


async def _step_drop_non_durable(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Drop extracted facts that are not durable: status
    snapshots, peer-session chatter, housekeeping actions, the memory tool's
    own state, code lookups the index answers, first-person plans, and
    duplicates within the extraction. Coding-session captures only — "User
    left her job" in a personal chat is a fact; "User left 98 GB of images"
    in a coding session is housekeeping. `state.skipped_non_durable` counts
    the drops."""
    del config
    facts = list(state.extracted_facts or [])
    if not facts or not _is_coding_capture(state):
        return state
    from server.memory.app.trajectory_notes import TRAJECTORY_EXTRACTION_INSTRUCTIONS
    from server.memory.domain import durable_facts

    replay = TRAJECTORY_EXTRACTION_INSTRUCTIONS in (state.extraction_instructions or "")
    kept, dropped = durable_facts.partition(
        facts, replay_agent=str(state.agent or "") if replay else None
    )
    state.extracted_facts = [{k: v for k, v in f.items() if not k.startswith("_")} for f in kept]
    if dropped:
        state.skipped_non_durable = len(dropped)
        log.info(
            "set_from_messages: dropped %d non-durable fact(s) %s",
            len(dropped),
            [
                f"{f.get('_non_durable')}:{f.get('key') or f.get('memory_key') or ''}"
                for f in dropped
            ][:8],
        )
    return state


def _verify_clients(state: WorkflowState) -> list[Any]:
    """The durable-fact verifier models, primary first, behind the extractor's response
    cache when it is on. A replayed capture is answered from it unless the primary
    model is shown other stored memories than before."""
    names = [m.strip() for m in str(settings.memory_extract_verify_models).split(",")]
    if settings.llm_provider == "fake" or settings.llm_disabled():
        return []  # a dev/test stack, or LOOM_LLM_PROVIDER=none: no model to ask
    from server.llm.client import get_llm_client_for_model, provider_key_missing
    from server.memory.app.extract import extractor_llm_cache_on

    clients: list[Any] = []
    for name in (n for n in names if n):
        if provider_key_missing(settings.provider_of(name)):
            continue  # a fake stand-in's vote would count as a real one
        client: Any = get_llm_client_for_model(name)
        if extractor_llm_cache_on(state.llm_cache):
            from server.llm.cache import CachedLLMClient

            client = CachedLLMClient(client, org=state.org, namespace=state.namespace)
        clients.append(client)
    return clients


# Stored memories read for each fact the verifier judges, and how much of each it sees.
STORED_PER_FACT = 3  # not a setting: a restated memory is among a fact's nearest or absent
STORED_VALUE_CHARS = 400


def _repository_tags(state: WorkflowState) -> list[str]:
    """The tags that name the capture's repository: its `repo:` tags, or its
    `project:` tags when it has none. The same sentence about another repository is
    another claim, and a read scoped to this one would not find it."""
    for prefix in ("repo:", "project:"):
        mine = [str(t) for t in state.extra_tags if str(t).startswith(prefix)]
        if mine:
            return mine
    return []


async def _stored_neighbours(state: WorkflowState, facts: list[dict[str, Any]]) -> list[list[Any]]:
    """For each fact, the served rows with no end nearest it among this agent's and
    user's in any session, of the capture's repository when its tags name one: what an
    earlier session may already have stored of this capture's claims. One `embed_many`
    call for the capture, and the reads bounded like the conflict checks of the write
    that follows. None for a fact that carries `valid_to`, `foresight` or a `valid_at`
    other than the time of the latest timestamped turn it cites (`cited_turn_iso`): the
    verifier compares text and sees no validity. A start equal to that turn's time says
    when the fact was said, and the call's own `valid_at` default is not read: a fact
    with either is still compared. None under
    `append_only`, where every write is its own event, or under a policy that could not
    be read. Fail-open: with none, no fact is dropped as already stored."""
    import server.memory.store as memory_repo
    from server.embedding import get_embedder
    from server.memory.app.extract import _message_stamp
    from server.memory.app.extract.dates import cited_turn_iso
    from server.memory.app.handlers import nearest_existing_rows
    from server.memory.app.restore import served_now
    from server.memory.domain.conflicts import APPEND_ONLY_POLICY

    if await _conflict_policy(state) in (APPEND_ONLY_POLICY, ""):
        return []
    identity = memory_repo.Identity(
        org=state.org,
        namespace=state.namespace,
        agent=state.agent,
        user_id=state.user_id,
        session_id=state.session_id,
    )
    tags = _repository_tags(state)
    stamps = [_message_stamp(m) for m in state.messages or []]

    def _dated(f: dict[str, Any]) -> bool:
        said_at = cited_turn_iso(f.get("source_message_indices"), stamps)
        own_start = f.get("valid_at") and f.get("valid_at") != said_at
        return bool(own_start or f.get("valid_to") or f.get("foresight"))

    texts = ["" if _dated(f) else str(f.get("value") or "").strip()[:1024] for f in facts]
    wanted = list(dict.fromkeys(t for t in texts if t))
    sem = asyncio.Semaphore(int(settings.bulk_conflict_check_concurrency))

    async def _near(text: str, vec: list[float]) -> list[Any]:
        async with sem:
            rows = await nearest_existing_rows(
                identity, text, STORED_PER_FACT, query_vec=vec, tags=tags
            )
        # A hit is read back as its key's newest row in any session, which may be a
        # retired one. A row that ends is not shown either: a fact dropped for it would
        # stop being served when it does.
        return [r for r in rows if served_now(r) and r.valid_to is None and r.expires_at is None]

    try:
        # Document vectors, the space the stored rows are in.
        embedder = get_embedder()
        vectors = await embedder.embed_many(await fit_inputs(embedder, wanted, path="memory"))
        found = dict(zip(wanted, await asyncio.gather(*map(_near, wanted, vectors)), strict=True))
    except Exception as e:  # noqa: BLE001 — a failed read must not fail the extraction
        degradations.partial("memory.set_from_messages", "durable_check_skipped", e)
        log.warning("verify_durable: stored-memory read failed (non-fatal): %s", e)
        return []
    # A fact is already stored only by a row of its own scope key.
    return [
        line_isolation.same_scope(found.get(t, []), line_isolation.write_key(f, state))
        for f, t in zip(facts, texts, strict=True)
    ]


async def _reinforce_restated(state: WorkflowState, memory_ids: list[str]) -> None:
    """Reinforce: one `evidence` usage event on each stored row a dropped fact
    restated, as a merge at the write records. Fail-open."""
    from server.memory.store.usage import record_usage_event

    for memory_id in dict.fromkeys(memory_ids):
        try:
            await record_usage_event(
                memory_id=memory_id,
                org=state.org,
                namespace=state.namespace,
                event_type="evidence",
                event_count=1,
                agent=state.agent,
            )
        except Exception as e:  # noqa: BLE001 — a usage bump; the drop stands
            log.warning("verify_durable: restatement reinforcement failed (non-fatal): %s", e)


def _clean(fact: dict[str, Any]) -> dict[str, Any]:
    """The fact as the write takes it: without the verifier's `_` marks and the
    `source_role` it was shown with."""
    return {k: v for k, v in fact.items() if not k.startswith("_") and k != "source_role"}


async def _writer_actors(state: WorkflowState) -> set[str]:
    """Every spelling of the capture's principal (`search.trace.reader_actors`): the
    token's actor, or the replay's pipeline actor in the deferred worker."""
    from server.memory.app.provenance import writer_actor
    from server.memory.app.search.trace import reader_actors

    return set(await reader_actors(state.org, writer_actor()))


async def _undecided_ids(state: WorkflowState, near: list[list[Any]]) -> frozenset[str]:
    """The ids of the shown stored rows that read undecided and that this capture's
    writer wrote: one person never adopts another's idea. The writer's spellings are
    read only when a shown row reads undecided."""
    undecided = [r for rows in near for r in rows if memory_stage.row_stage(r) == "undecided"]
    if not undecided:
        return frozenset()
    mine = await _writer_actors(state)
    return frozenset(str(r.memory_id) for r in undecided if str(r.actor or "") in mine)


async def _step_verify_durable(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """The durability verifier over a coding capture's remaining facts but a session
    capture's fix record. Drops a fact every verifier model calls non-durable, folds a
    fact into the fact of the capture that says the same more completely or that
    replaces it, and drops a fact a stored memory already states, reinforcing that
    memory. A user's decision of a stored undecided memory of the same writer goes to
    `state.adopting` (`_route_decides`), which `_step_bulk_write` adopts.
    `state.skipped_unverified` counts the drops, and `loom.memory_drops` counts
    them under stage `extract.verify` by reason: `non_durable`, `same_claim` (either
    fold) or `already_stored`. Fails open."""
    del config
    # A capture that holds nothing but its fix record makes no verifier call.
    held, facts = _record_apart(state)
    if not facts or not _is_coding_capture(state):
        return state
    clients = _verify_clients(state)
    if not clients:
        return state
    from server.memory.app import durability_verifier

    near = await _stored_neighbours(state, facts)
    # Only a session capture's user turn decides an idea (`_adopts`): a trajectory replay is
    # shown no speaker and no undecided row. The verifier reads each fact's speaker
    # (`durability_verifier._role` reads `source_role`).
    session = _is_session_capture(state)
    shown = (
        [
            dict(f, source_role=memory_stage.said_by_of(_source_role_tags(state.messages, f)))
            for f in facts
        ]
        if session
        else facts
    )
    result = await durability_verifier.verify(
        shown,
        clients,
        timeout_s=float(settings.memory_extract_verify_timeout_s),
        # The goal and what the lookups returned
        context=durability_verifier.capture_context(state.messages, state.session_values),
        session_capture=session,
        stored=[
            [(str(r.memory_id), str(r.value or "")[:STORED_VALUE_CHARS]) for r in rows]
            for rows in near
        ],
        undecided_ids=await _undecided_ids(state, near) if session else frozenset(),
    )
    adopting, kept, dropped = _route_decides(state, result)
    state.adopting = [(_clean(f), memory_id) for f, memory_id in adopting]
    await _reinforce_restated(state, [f["_stored"] for f in dropped if "_stored" in f])
    state.extracted_facts = [_clean(f) for f in kept] + held
    state.tokens_in = int(getattr(state, "tokens_in", 0) or 0) + result.tokens_in
    state.tokens_out = int(getattr(state, "tokens_out", 0) or 0) + result.tokens_out
    if dropped:
        state.skipped_unverified = len(dropped)
        from server.memory.app.drops import record_drop

        # The class alone: a non-durable verdict carries the model's own words after
        # the colon, and a reason is a metric label. No item: a key would be held where
        # a user's erasure does not reach.
        reasons = Counter(str(f.get("_verify", "")).split(":", 1)[0] for f in dropped)
        for reason, n in reasons.items():
            record_drop(state.org, state.namespace, "extract.verify", reason, n=n)
        log.info(
            "set_from_messages: verifier dropped %d fact(s) %s",
            len(dropped),
            [
                f"{f.get('_verify', '')[:24]}:{f.get('key') or f.get('memory_key') or ''}"
                for f in dropped
            ][:8],
        )
    return state


def _adopts(state: WorkflowState, fact: dict[str, Any]) -> bool:
    """Whether `fact` is a user's decision that can adopt a stored undecided memory: a
    session capture's fact the stage rule reads decided, cited to a user turn. An
    assistant's restatement of its own idea never adopts."""
    if not _is_session_capture(state):
        return False
    mem_type, tags = _fact_row(state, fact)
    decided = memory_stage.stage_of(mem_type, tags, person_attested=False) == "decided"
    return decided and memory_stage.said_by_of(tags) in ("user", "mixed")


def _restates(state: WorkflowState, fact: dict[str, Any]) -> bool:
    """Whether a listed fact that cannot adopt re-pitches the idea: one the assistant alone
    said, or an option again. A fact that cites no turn is neither."""
    _, tags = _fact_row(state, fact)
    return memory_stage.said_by_of(tags) == "assistant" or fact.get("stage") == "proposed"


def _last_turn(fact: dict[str, Any]) -> int:
    """The latest message the fact cites; -1 when it cites none."""
    cited = fact.get("source_message_indices") or []
    return max((i for i in cited if isinstance(i, int)), default=-1)


def _one_adopter_per_row(decides: list[Decides]) -> dict[str, Decides]:
    """{memory_id: the entry that adopts it}. Per row, the fact citing the latest turn
    adopts: the user's last word on the idea. On a tie the later fact in the extractor's
    order wins."""
    latest: dict[str, Decides] = {}
    for d in decides:
        held = latest.get(d.memory_id)
        if held is None or _last_turn(d.fact) >= _last_turn(held.fact):
            latest[d.memory_id] = d
    return latest


def _route_decides(
    state: WorkflowState, result: VerifyResult
) -> tuple[list[tuple[dict[str, Any], str]], list[dict[str, Any]], list[dict[str, Any]]]:
    """(adopting, kept, dropped): the verifier's verdicts with each `decides` entry settled.
    One user's decision per row adopts it. Every other entry is kept or dropped here, so
    the step reinforces and counts it with the verifier's own verdicts. A member the
    verifier left standing for a representative it dropped yields to that representative,
    and is folded when that one adopts."""
    from server.memory.app.durability_verifier import ALREADY_STORED

    routed = [(d, _adopts(state, d.fact)) for d in result.decides]
    able = {id(d.fact) for d, ok in routed if ok}
    # A standing member carries its representative's claim: while that one can adopt, the
    # member is no candidate, as its listing would have moved had Part A kept it.
    yields = {id(m) for m, rep in result.standing if id(rep) in able}
    adopters = _one_adopter_per_row([d for d, ok in routed if ok and id(d.fact) not in yields])
    kept, dropped = list(result.kept), list(result.dropped)
    for d, ok in routed:
        if adopters.get(d.memory_id) is d:
            continue  # adopts in `_step_bulk_write` (`_adopt`)
        if ok or d.inherited or not _restates(state, d.fact):
            # A decision that lost its row to a later turn or yields to its representative,
            # a listing inherited from a fold, or a fact whose speaker is unknown: the
            # verdict it had without Part D.
            verdict = d.fallback
        else:
            # Its own listing on the assistant's word or an option: a restatement of the idea.
            verdict = dict(d.fact, _verify=ALREADY_STORED, _stored=d.memory_id)
        if verdict is None:
            kept.append(d.fact)
        else:
            dropped.append(verdict)
    # A member left standing beside a representative Part A dropped is folded when that
    # representative adopts, as `decide` folds a member into a kept representative.
    adopted = {id(d.fact) for d in adopters.values()}
    for m, rep in result.standing:
        if id(rep) in adopted and any(k is m for k in kept):
            kept = [k for k in kept if k is not m]
            rep_key = str(rep.get("key") or rep.get("memory_key") or "")
            dropped.append(dict(m, _verify="same_claim", _duplicate_of=rep_key))
    return [(d.fact, memory_id) for memory_id, d in adopters.items()], kept, dropped


async def _step_hash_dedup(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Drop facts whose canonical hash already exists in
    state.existing_memories under the fact's scope key."""
    del config
    # The stored column and the fetch step hash the canonical JSON of the
    # value (server.core.hashing.sha256_value); this step hashes the same way.
    from server.core.hashing import sha256_value as _content_sha256

    existing_shas: set[tuple[str | None, str]] = {
        (m.get("scope"), hash_text(m.get("content_sha256")))
        for m in state.existing_memories
        if m.get("content_sha256")
    }
    kept: list[dict[str, Any]] = []
    skipped = 0
    for fact in state.extracted_facts:
        held = (line_isolation.write_id(fact, state), _content_sha256(fact.get("value", "")))
        if held in existing_shas:
            skipped += 1
            continue
        existing_shas.add(held)
        kept.append(fact)
    state.extracted_facts = kept
    state.skipped_dedup = skipped
    return state


async def _conflict_policy(state: WorkflowState) -> str:
    """The namespace's conflict policy; "" when the lookup fails."""
    try:
        from server.core.ch import get_client
        from server.memory.app.conflicts import namespace_conflict_policy

        return await namespace_conflict_policy(state.org, state.namespace, ch=get_client())
    except Exception as e:  # noqa: BLE001 — policy unknown: the caller keeps its default
        log.debug("conflict policy lookup failed: %s", e)
        return ""


async def _newest_wins(state: WorkflowState) -> bool:
    """Whether the namespace's conflict policy is `newest_wins`; False when
    the lookup fails, so the batch falls back to `_2` disambiguation."""
    return await _conflict_policy(state) == "newest_wins"


# Stored confidence for facts the coverage sweep added.
_SWEEP_CONFIDENCE = 0.85


async def _forget_plan(
    state: WorkflowState, facts: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], set[str], set[str]]:
    """The batch to write, the keys it retires, and the replacement facts that
    are written even under a retired key. A request that declares a class (an
    imported transcript) retires only the rows its own session stored under that
    class (`_retire_own_session_rows`): its turns were said before the rows other
    sessions stored since, which it would delete unasked. Its same-key facts stay out
    of the write either way."""
    # A request to forget is a Contract, not a fact. Collect
    # the keys the forget entries name (their own key and the existing
    # memories they link), retire them, and keep every same-key fact in this
    # batch out of the write — the user's last word on the attribute wins.
    # The request is read from the user's own sentences too;
    # the extractor is not asked to notice it.
    forget_requests = forget_requests_from_messages(state.messages)
    # Every request's words guard its replacement; the latest ones, the user's
    # last word, are resolved by content and counted in the result.
    resolved = forget_requests[-MAX_FORGET_REQUESTS:]
    state.forget_requests = len(resolved)
    if len(forget_requests) > MAX_FORGET_REQUESTS:
        log.warning(
            "forget requests: %d in one window, the latest %d resolved by content",
            len(forget_requests),
            MAX_FORGET_REQUESTS,
        )
    # The batch-level fetch is similarity to the whole window; a short
    # "please forget that I keep a journal" rarely pulls its target into
    # those fifty rows. Each request fetches
    # the rows nearest its own clause as well.
    candidates = list(state.existing_memories) + await _fetch_for_forget_requests(state, resolved)
    # What the user said instead is written, never retired.
    facts, keep, linked_old = replacement_facts(
        facts, forget_requests, candidates, state.messages, keep_said=not state.operator_policy
    )
    forget_keys = forget_targets(facts + resolved, candidates, keep) | linked_old
    # A replacement's own key is retired only when a live row holds it (the
    # old version); otherwise the "retire" would be a no-op reported as forgotten.
    rows = {str(r.get("memory_key") or "") for r in candidates}
    forget_keys -= {k for k in keep if k not in rows}
    if forget_keys:
        if state.declared:
            retired = await _retire_own_session_rows(state, forget_keys)
            state.forgotten, state.forgotten_keys = len(retired), sorted(retired)
        else:
            state.forgotten = await _retire_forgotten(state, forget_keys)
            state.forgotten_keys = sorted(forget_keys)
    return facts, forget_keys, keep


async def _file_agent_rules(state: WorkflowState) -> None:
    """Move the rules the assistant stated about itself out of the batch and into
    the learnings queue. Never a memory: an end user can talk a bot into saying
    anything, and an agent-level row would reach every user of the bot."""
    agent_rules = [f for f in state.extracted_facts if f.get("about") == "agent"]
    if not agent_rules:
        return
    state.extracted_facts = [f for f in state.extracted_facts if f.get("about") != "agent"]
    state.learning_candidates = await file_assistant_rules(state, agent_rules)


def _fact_row(state: WorkflowState, fact: dict[str, Any]) -> tuple[str, list[str]]:
    """(memory_type, tags) as `_step_bulk_write` writes the fact: its own tags, the
    caller's, its role tags. A coding capture's `constraint` tag is left out: only a
    caller's tag makes its row a rule for its files, the extractor's word for a claim
    never does. A session capture's proposed fact is a decision tagged
    `decision:proposed`. Any other fact is typed from its tags, so the memory_type axis
    is informative (preference boosting, decision recall, per-type quotas): `preference`,
    else `decision`, else `semantic`."""
    coding = _is_coding_capture(state)
    own = [t for t in fact.get("tags") or [] if not (coding and t == CONSTRAINT_TAG)]
    proposed = _is_session_capture(state) and fact.get("stage") == "proposed"
    extra = [DECISION_TAG, PROPOSED_TAG] if proposed else []
    role_tags = [
        *_source_role_tags(state.messages, fact),
        *line_isolation.scope_tags_of(fact, state),
    ]
    candidates = [*own, *state.extra_tags, *role_tags, *extra]
    tags = list(dict.fromkeys(t for t in map(str, candidates) if t))
    if proposed:
        return SCHEMA_NAME, tags
    if "preference" in tags:
        return "preference", tags
    return (SCHEMA_NAME if DECISION_TAG in tags else "semantic"), tags


async def _review_rule_holds(state: WorkflowState) -> bool:
    """Whether the namespace's review rule covers this capture's writes, as bulk_set
    reads it. A failed read answers True: no adoption, and the decisions are written as
    new facts, which the rule then decides as any write."""
    from server.core.ch import get_client
    from server.memory.domain import review_policy
    from server.memory.store import review_gate

    if not review_policy.applies(review_gate.writer(), state.user_id, state.session_id):
        return False
    try:
        rules = await review_gate.rule_of(get_client(), state.org, state.namespace)
    except Exception as e:  # noqa: BLE001 — an unread rule refuses the adoption, not the capture
        log.warning("adoption: review rule read failed, no adoption: %s", type(e).__name__)
        return True
    return review_policy.rule_on(rules[(state.org, state.namespace)])


async def _adopt_one(
    state: WorkflowState, fact: dict[str, Any], memory_id: str, mine: set[str]
) -> str | None:
    """Revise the stored undecided memory `memory_id` into `fact`, the user's decision:
    a new version of the same row, its value the decided statement, without
    `decision:proposed`, its roles joined with the adopter's
    (`memory_stage.adopted_tags`). The memory's key once adopted; None when it is not.
    Fail-open: no error escapes."""
    import server.memory.store as memory_repo
    from server.core import pg_lease
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.app import update
    from server.memory.app.drops import record_drop
    from server.memory.domain import lock as _lock
    from server.memory.domain.trust import row_content_sha256
    from server.observability.otel import traced

    memory_key: str | None = None
    head: MemoryRow | None = None
    try:
        with traced("extract.adopt"):
            head = await memory_repo.get_by_id(
                memory_id,
                org=state.org,
                namespace=state.namespace,
                fresh=True,
                strong=True,
                scope=WHOLE_NAMESPACE,
            )
            if (
                head is None
                or memory_stage.row_stage(head) != "undecided"
                or str(head.actor or "") not in mine
                or _lock.refuses(head, "value")
            ):
                return None  # gone, decided meanwhile, another writer's, or locked
            memory_key = head.memory_key
            _, fact_tags = _fact_row(state, fact)
            prefix = memory_stage.ROLE_PREFIX
            roles = [t.removeprefix(prefix) for t in fact_tags if t.startswith(prefix)]
            out = await update.revise_as_pipeline(
                state.org,
                state.namespace,
                memory_id,
                str(fact.get("value") or ""),
                if_match_sha256=row_content_sha256(head),
                if_match_files=[str(f) for f in head.files or []],
                tags=memory_stage.adopted_tags(head.tags, roles),
                owed_ok=True,
            )
        # Not updated: the head went between the two reads.
        return memory_key if out.updated else None
    except pg_lease.PublicationPending:
        return memory_key  # committed; the delivery worker publishes it: never written twice
    except Exception as e:  # noqa: BLE001 — an adoption must not fail the capture's write
        status = int(getattr(e, "status_code", 0) or 0)
        if 400 <= status < 500:
            record_drop(state.org, state.namespace, "extract.adopt", "refused")
            return None
        log.warning("adoption of %s failed (non-fatal): %s", memory_id, type(e).__name__)
        # On ClickHouse a revision raises after its version row is in when its embedding or
        # its edges fail: the decision landed and is not written a second time.
        if memory_key and head and await _adoption_landed(state, memory_id, head.version):
            return memory_key
        record_drop(state.org, state.namespace, "extract.adopt", "failed")
        return None


async def _adoption_landed(state: WorkflowState, memory_id: str, read_version: int) -> bool:
    """Whether a revision that raised landed anyway: the head read again is newer than the
    one revised and no longer reads undecided. An unread head answers False, and the
    decision is written as a new fact."""
    import server.memory.store as memory_repo
    from server.identity.domain.read_scope import WHOLE_NAMESPACE

    try:
        head = await memory_repo.get_by_id(
            memory_id,
            org=state.org,
            namespace=state.namespace,
            fresh=True,
            strong=True,
            scope=WHOLE_NAMESPACE,
        )
    except Exception as e:  # noqa: BLE001 — an unread head writes the decision as a new fact
        log.warning("adoption: re-read of %s failed: %s", memory_id, type(e).__name__)
        return False
    return (
        head is not None
        and head.version > read_version
        and memory_stage.row_stage(head) != "undecided"
    )


async def _adopt(
    state: WorkflowState, pairs: list[tuple[dict[str, Any], str]]
) -> list[dict[str, Any]]:
    """Adopt each stored undecided memory a user's decision decided (`_adopt_one`).
    `pairs` holds one fact per row (`_route_decides` settled the others at the verifier
    step). Returns every fact it did not adopt, which the caller writes as a new fact
    instead: a user's decision is never skipped. A capture held for its writer's review
    (`proposed`) adopts nothing, so each decision is written as a waiting fact: an
    adoption would serve the decision as a new version of the stored row. Nor does one
    that declares a class (`imported`): the revision would keep the stored row's class
    and tags, so text from the imported turns would be stored as the row's own."""
    if not pairs or state.propose or state.declared or await _review_rule_holds(state):
        return [f for f, _ in pairs]  # no adoption: each decision is written as a new fact
    mine = await _writer_actors(state)
    unadopted: list[dict[str, Any]] = []
    for fact, memory_id in pairs:
        memory_key = await _adopt_one(state, fact, memory_id, mine)
        if memory_key is None:
            unadopted.append(fact)
            continue
        state.adopted += 1
        state.adopted_links.append((memory_key, memory_id, fact))
    if state.adopted:
        log.info("set_from_messages: adopted %d undecided memory(s)", state.adopted)
    return unadopted


def _stand_in_start(
    fact: dict[str, Any], state: WorkflowState, end: datetime | None
) -> datetime | None:
    """The start of a fact the extractor gave none, or one on a later day than its end:
    the call's `valid_at`, else (with an observation date) the fact's `temporal_anchor`
    when it is not in the future, since a plan holds from when it was stated, else the
    observation date. The first of them before the end the text gave: all fall on or
    after it for a fact that ended before it was said. A foresight end, set later, is
    not tested: "until tonight" ends at midnight of the day it was said."""
    fallbacks = [state.valid_at]
    obs_dt = parse_iso_dt(state.observation_date)
    if obs_dt is not None:
        anchor_dt = parse_iso_dt(fact.get("temporal_anchor"))
        fallbacks.append(anchor_dt if anchor_dt is not None and anchor_dt <= obs_dt else obs_dt)
    return next((f for f in fallbacks if start_before_end(f, end) is not None), None)


async def _step_bulk_write(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Write the batch (`_bulk_write`), then the job the suggestion pass owes a coding
    capture that wrote or adopted rows: after the write's every return, an adopt-only
    capture's included."""
    state = await _bulk_write(state, config)
    await link_suggestions.enqueue_after_capture(state)
    return state


async def _bulk_write(
    state: WorkflowState,
    config: dict[str, Any],
) -> WorkflowState:
    """Convert extracted_facts to bulk_set entries and write. First, adopt the stored
    undecided memories the verifier step routed here; a decision not adopted is
    written with the rest, so the fleet gate runs after the adoption."""
    del config
    await _file_agent_rules(state)
    state.extracted_facts += await _adopt(state, state.adopting)
    await line_isolation.hold_scoped_until_fleet(state)
    # The deterministic passes read the messages, not the extractor's output — a session
    # that is only "please forget X" / "got it" extracts to nothing and still has work
    # here. Under an operator policy every row comes from the model that was given it,
    # so no premise fact is added from the raw turns.
    premise_facts = (
        []
        if state.operator_policy
        else premise_facts_from_messages(
            state.messages, state.extracted_facts, state.existing_memories
        )
    )
    state.premise_facts = len(premise_facts)
    if premise_facts:
        state.extracted_facts = [*state.extracted_facts, *premise_facts]
    if state.propose or state.expire_before is not None:
        # Once per extraction, before the write and its admission passes, also for a
        # batch that extracted nothing. A served batch adds no waiting row.
        n_new = len(state.extracted_facts) if state.propose else 0
        await capture_review.expire(state.org, state.namespace, state.expire_before, n_new=n_new)
    if not state.extracted_facts and not forget_requests_from_messages(state.messages):
        return state

    from server.memory.app.drops import record_drop

    newest_wins = await _newest_wins(state)
    state.extracted_facts = await line_isolation.scoped_keys(state, newest_wins=newest_wins)
    # Under `newest_wins` two facts in one batch that share a
    # key are two statements of one attribute, and the later one is the live
    # one. The earlier is dropped with a trace instead of being written as
    # `<key>_2` next to it.
    # Under any policy, facts whose shared key came from a single-valued
    # relation are statements of one attribute too: the later one is live, as
    # it would be had the two arrived in separate batches.
    facts = state.extracted_facts
    facts, dropped = (
        keep_latest_per_key(facts) if newest_wins else keep_latest_relation_keyed(facts)
    )
    for key in dropped:
        record_drop(state.org, state.namespace, "write", "superseded_in_batch", item=key)
    state.key_collisions += len(dropped)

    seen_global: set[str] = set()
    entries: list[_BulkSetEntry] = []
    entity_types: dict[str, dict[str, str]] = {}
    facts, forget_keys, keep = await _forget_plan(state, facts)
    batch_user_names = user_names_in(facts, state.existing_memories)
    for fact in facts:
        mem_type, merged = _fact_row(state, fact)
        key = str(fact.get("key", "")).strip()
        if not key:
            continue
        if is_forget_request(fact) or (key in forget_keys and key not in keep):
            # Never store the request itself, nor a fact the user just asked
            # us to forget.
            continue
        if key in seen_global:
            # Two facts whose keys sanitised to the same 64-char key: rather
            # than drop the second without a trace, disambiguate
            # deterministically (`_2`, `_3`, ...) and count it.
            original = key
            key = _disambiguate_key(key, seen_global)
            state.key_collisions += 1
            log.info(
                "bulk_write: memory_key collision in %s/%s; wrote %r",
                state.org,
                state.namespace,
                key,
            )
            record_drop(
                state.org,
                state.namespace,
                "write",
                "key_collision",
                item=original,
            )
        seen_global.add(key)
        rels_raw = fact.get("relations") or []
        rels: list[tuple[str, str, str]] = []
        for r in rels_raw:
            if isinstance(r, (list, tuple)) and len(r) == 3:
                rels.append((str(r[0]), str(r[1]), str(r[2])))
        derived = [d for d in (fact.get("derived") or []) if isinstance(d, dict)]
        # The judge verdict goes to source_trace (audit/UI) and nudges confidence.
        verdict = judge_verdict(fact)
        fact_confidence = judged_confidence(verdict)
        # A coverage-sweep fact fills a gap; at equal similarity
        # the first pass's fact ranks first (0.1 * confidence in the score).
        if "coverage_sweep" in (fact.get("tags") or []):
            fact_confidence = min(fact_confidence, _SWEEP_CONFIDENCE)
        prompt_version = str(fact.get("prompt_version") or "")
        trace = "pipeline:set_from_messages"
        if prompt_version:
            trace = f"{trace}|prompt={prompt_version}"
        if verdict in ("UNCERTAIN", "CORRECT"):
            trace = f"{trace}|verdict={verdict.lower()}"
        fact_valid_to = parse_iso_dt(fact.get("valid_to"))
        # A stated start on a later day than the fact's end (the day it was said, for a
        # fact that ended before) gives way to a stand-in before that end, or none, as for
        # a fact that ended before it was said. A start on the end's day stays: the row
        # then holds at no time either, but without it would hold at every date before
        # its end. `valid_to` is a date, so the day decides, not the time a start gives.
        stated = parse_iso_dt(fact.get("valid_at"))
        if stated and fact_valid_to and stated.date() > fact_valid_to.date():
            stated = None
        fact_valid_at = stated or _stand_in_start(fact, state, fact_valid_to)
        # Ownership: a fact about someone other than the user
        # carries `about:other`, so the profile fold leaves it out and the
        # reader sees whose preference it is.
        about_other = str(fact.get("about") or "user").lower() == "other"
        if not about_other and ownership_of(fact, user_names=batch_user_names) == "other":
            # The extractor never fills `about`; the subject
            # of the sentence says whose fact it is.
            about_other = True
        if about_other and "about:other" not in merged:
            merged = [*merged, "about:other"]
        if about_other:
            state.about_other += 1
        # Foresight: a forward-looking or temporary state the
        # extractor bounded with `{"until", "duration_days"}` becomes a
        # `foresight` row whose valid_to is the end of the window, so the
        # default read drops it once the window has passed
        # while an as_of read inside the window still sees it.
        f_end = foresight_end(
            fact.get("foresight"), start=fact_valid_at or parse_iso_dt(state.observation_date)
        )
        if f_end is not None:
            mem_type = "foresight"
            if fact_valid_to is None or f_end < fact_valid_to:
                fact_valid_to = f_end
            if "foresight" not in merged:
                merged = [*merged, "foresight"]
            state.foresight += 1
        types = _accepted_types(fact.get("entity_types"), state.namespace_entity_types)
        if types:
            entity_types[key] = types
        entries.append(
            _BulkSetEntry(
                memory_key=key,
                value=str(fact.get("value", "")),
                memory_type=mem_type,
                confidence=fact_confidence,
                source_trace=trace,
                source_class=state.source_class,
                tags=merged,
                entities=list(fact.get("entities") or []),
                relations=rels,
                derived=derived,
                temporal_anchor=fact.get("temporal_anchor"),
                temporal_confidence=float(fact.get("temporal_confidence") or 0.0),
                valid_at=fact_valid_at,
                valid_to=fact_valid_to,
                files=[str(p) for p in (fact.get("files") or []) if str(p).strip()],
                concepts=[str(c) for c in (fact.get("concepts") or []) if str(c).strip()],
                topics=[str(t) for t in (fact.get("topics") or []) if str(t).strip()][:3],
                question_topic=str(fact.get("question_topic") or ""),
                evidence=str(fact.get("evidence") or "")[:400],
                grounding=str(fact.get("grounding") or ""),
            )
        )

    await _write_entries(state, entries, entity_types)
    return state


async def drop_deleted_values(
    ch: Any, scope: dict[str, Any], entries: list[_BulkSetEntry]
) -> tuple[list[_BulkSetEntry], list[_RefusedFact]]:
    """The entries an extraction may write, and a `forgotten` refusal for each whose value
    its writer deleted. The write fence refuses a whole batch for one such value, with an
    error a queued capture retries; a deletion is a decision, so the fact is skipped here
    and the rest are written (`refusals.without_forgotten`). A delete that lands after
    the split refuses the batch once, and the next replay skips the fact."""
    from server.memory.store import refusals

    policy = [refusals.content_policy_row(scope, e.value) for e in entries]
    kept, gone = await refusals.without_forgotten(ch, entries, policy)
    return kept, [_RefusedFact(memory_key=e.memory_key, verdict=FORGOTTEN) for e in gone]


async def _write_entries(
    state: WorkflowState,
    entries: list[_BulkSetEntry],
    entity_types: dict[str, dict[str, str]],
) -> None:
    """Write the batch through memory.bulk_set, less the facts whose value its writer
    deleted; `state.refused` lists those first, then the entries bulk_set refused.
    `entity_types`: memory key -> {entity: an accepted type}."""
    from server.core.ch import get_client
    from server.memory.app.bulk_set import handle_memory_bulk_set

    scope: dict[str, Any] = {
        "org": state.org,
        "namespace": state.namespace,
        "agent": state.agent,
        "user_id": state.user_id,
        "session_id": state.session_id,
    }
    entries, forgotten = await drop_deleted_values(get_client(), scope, entries)
    replaces: dict[str, list[str]] = {}
    if state.propose and entries:
        # Once an extraction, never once a bulk_set pass: a held capture over a key that
        # holds a fact waits beside it, under a sibling key, naming the rows it replaces.
        entries, replaces = await capture_review.rekey_held(state, entries)
    if entries:
        bulk_input = MemoryBulkSetInput(**scope, run_id=state.run_id, entries=entries)
        bulk_input._propose = state.propose
        bulk_input._replaces = replaces
        _record_bulk_out(state, await handle_memory_bulk_set(bulk_input, entity_types=entity_types))
        _note_rejected_before(state)
    state.refused = [f.model_dump() for f in forgotten] + state.refused


def _note_rejected_before(state: WorkflowState) -> None:
    """Each fact the write refused because its writer dropped the text in review before,
    in the drop ledger: once an extraction, never once a bulk_set pass."""
    from server.memory.app.drops import record_drop

    for refused in state.refused:
        if refused["verdict"] == REJECTED_BEFORE:
            key = refused["memory_key"]
            record_drop(state.org, state.namespace, "capture_review", REJECTED_BEFORE, item=key)


def _record_bulk_out(state: WorkflowState, bulk_out: Any) -> None:
    """The whole per-entry result, so set_from_messages answers what bulk_set did, but
    for a refused entry (blacklisted, pinned or locked key): it produced no row, and
    neither evidence nor chunks may attach to the stored one through it."""
    state.written = [r.model_dump() for r in bulk_out.written if r.conflict_verdict not in REFUSED]
    state.refused = [f.model_dump() for f in refused_facts(bulk_out.written)]
    state.proposed = list(getattr(bulk_out, "proposed", None) or [])
    for phase, ms in (getattr(bulk_out, "stage_ms", None) or {}).items():
        state.stage_ms[f"bulk.{phase}"] = float(ms)


# Register built-ins at module import
register_step("loom.fetch_namespace_categories", _step_fetch_namespace_categories)
register_step("loom.fetch_existing_memories", _step_fetch_existing_memories)
register_step("loom.llm_extract", _step_llm_extract)
register_step("loom.drop_recall_echoes", _step_drop_recall_echoes)
register_step("loom.drop_session_echoes", _step_drop_session_echoes)
register_step("loom.drop_activity_narration", _step_drop_activity_narration)
register_step("loom.drop_non_durable", _step_drop_non_durable)
register_step("loom.verify_durable", _step_verify_durable)
register_step("loom.hash_dedup", _step_hash_dedup)
register_step("loom.bulk_write", _step_bulk_write)
