"""User corrections in a session capture (docs/features/memory/user-corrections.md): the
served memories a correction can name (`served_context`), the model call of their own
that finds them beside the fact call (`find_corrections`), and the recorder that writes the
user turns a capture examined and the corrections found in them (`record`)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import server.memory.store as memory_repo
from server.core.ch import get_client, set_query_tag
from server.core.datetimes import naive_utc_now
from server.core.instances import every_live_replica_at
from server.core.naming import named
from server.identity.app.request_scope import request_scope
from server.identity.app.user_corrections_switch import counting
from server.llm import customer
from server.llm.client import LLMResult
from server.memory.app.blacklist_guard import find_match
from server.memory.app.chunk_projection import message_index_to_evidence_id
from server.memory.app.extract.client import _client_cache_counts, _extractor_client
from server.memory.app.extract.line_isolation import capture_line, in_line_rows
from server.memory.app.extract.models import ExtractionError
from server.memory.app.extract.parse import reply_payload
from server.memory.app.extract.prompts import existing_memory_lines
from server.memory.app.pipeline_state import WorkflowState
from server.memory.app.provenance import session_owner, writer_actor
from server.memory.domain import fact_scope, memory_stage
from server.memory.domain import user_corrections as uc
from server.memory.domain.extraction_policy import with_policy
from server.memory.domain.sensitivity import value_reads_high
from server.memory.domain.trust import row_content_sha256
from server.memory.store import read_receipts as read_receipts_store
from server.memory.store import refusals
from server.memory.store import user_corrections as store
from server.observability import degradations
from server.observability.genai import llm_stage
from server.observability.metrics import record_memory_drop
from server.settings import settings

log = logging.getLogger(__name__)

_OP = "memory.set_from_messages"
_TEXT = ("claim", "instruction", "excerpt")


async def _switched_on(org: str, namespace: str) -> bool:
    """A model reads session captures (switched on, and an LLM runs: not under
    LOOM_LLM_PROVIDER=none) and the namespace counts user corrections (`counting`, which
    reads the setting)."""
    read = settings.memory_extract_session_captures and not settings.llm_disabled()
    return read and await counting(org, namespace)


async def counts_now(org: str, namespace: str) -> bool:
    """Whether a session capture in the namespace that declares it counts user corrections
    now: the switches are on (`_switched_on`) and every live replica runs the migration, so
    each one's erasure knows the table."""
    return await _switched_on(org, namespace) and every_live_replica_at(uc.MIGRATION)


async def should_ask(state: WorkflowState) -> bool:
    """Whether the capture is asked for user corrections (its served heads,
    `find_corrections` and `record`): it declared that it counts them, it is a coding
    plugin's session capture, and its namespace counts them now (`counts_now`). A declared
    capture that only an older live replica holds back notes `user_corrections_unrecorded`."""
    if not (state.count_user_corrections and memory_stage.is_coding_capture(state.extra_tags)):
        return False
    if not await _switched_on(state.org, state.namespace):
        return False
    if every_live_replica_at(uc.MIGRATION):
        return True
    degradations.partial(_OP, "user_corrections_unrecorded", "a live replica is older")
    return False


async def served_context(state: WorkflowState) -> tuple[list[str], list[dict[str, str]]]:
    """For a capture asked for user corrections, every key the session was served (the
    stash, then the run's receipt keys) and the heads of at most `SERVED_HEADS` of the
    newest the window's user turns share a word with, as `_fetch_relevant_existing_memories`
    dicts: what a correction can name as contradicted or stated, whatever the window's
    length. Fail-open: (stash, [])."""
    stash = list(state.served_keys)
    if not state.ask_user_corrections:
        return stash, []
    try:
        receipts = (
            await read_receipts_store.keys_served_to_run(
                state.org,
                state.namespace,
                state.run_id,
                uc.served_since(state.messages, state.observation_date),
                uc.SERVED_READ,
            )
            if named(state.run_id) and settings.read_receipts_enabled
            else []
        )
        # Every served key marks an event served; only the newest of each source are heads.
        served = list(dict.fromkeys(k for k in (*stash, *receipts) if k))
        known = {str(m.get("memory_key") or "") for m in state.existing_memories}
        wanted = [k for k in uc.served_order(stash, receipts) if k not in known]
        if not wanted:
            return served, []
        # The agent axis is open: a search serves every agent's rows. A 'high' row, or one
        # whose value reads high, never goes into a prompt; nor does a row of another line.
        everyone = memory_repo.Identity(
            org=state.org,
            namespace=state.namespace,
            agent="*",
            user_id=state.user_id,
            session_id="*",
        )
        rows = await memory_repo.get_many_by_keys(
            everyone, wanted, scope=request_scope(), exclude_high_sensitivity=True
        )
        kept = in_line_rows([r for r in rows if not value_reads_high(r.value)], capture_line(state))
        by_key = {r.memory_key: r for r in kept}
        said = " ".join(
            str(m.get("content") or "") for m in state.messages if m.get("role") == "user"
        )
        picked = uc.pick_served([(k, str(r.value)[:200]) for k, r in by_key.items()], wanted, said)
    except Exception as e:  # noqa: BLE001 — served heads are the corrections call's context
        degradations.partial(_OP, "served_heads_unread", e)
        return stash, []
    return served, [_head(by_key[k]) for k in picked]


def _head(row: Any) -> dict[str, str]:
    return {
        "memory_key": row.memory_key,
        "value": str(row.value)[:200],
        # The stored hash: a later revision of the row no longer matches the event.
        "content_sha256": row_content_sha256(row),
        "scope": fact_scope.scope_id(row.tags, row.session_id),
    }


@dataclass(frozen=True, slots=True)
class Found:
    """What the corrections call gave: the items its reply lists (None: the turns were not
    examined), its usage (None: no call) and its response cache's hits and misses."""

    items: list[dict[str, Any]] | None = None
    usage: LLMResult | None = None
    llm_cache_hits: int = 0
    llm_cache_misses: int = 0


async def find_corrections(state: WorkflowState) -> Found:
    """The user corrections of a capture asked for them, from a model call of their own
    beside the fact call, whose prompt and input stay as they are: every object the reply
    lists, unchecked (`record` validates the first `MAX_ITEMS`). Its system prompt ends
    with the operator's extraction policy, as the fact call's does. No call for any other
    capture (items None), nor for a window where no user turn answers an assistant turn
    ([]: no turn there can be one). Fail-open: a failed call or a reply without the list
    notes `user_corrections_unread` and gives items None, so the window records nothing."""
    if not state.ask_user_corrections:
        return Found()
    answered = uc.answered_turns(state.messages, state.last_messages)
    if not answered:
        return Found(items=[])
    lines = ["user_turns (each after the end of the assistant turn it answers):"]
    for i, told in answered:
        lines += [f"[assistant] {told}", f"[{i}:user] {str(state.messages[i]['content']).strip()}"]
    if memories := state.prompt_memories():
        heading = "existing_memories (name one by its integer index):"
        lines = [heading, *existing_memory_lines(memories), "---", *lines]
    client = _extractor_client(org=state.org, namespace=state.namespace, llm_cache=state.llm_cache)
    reply: LLMResult | None = None
    kept: list[dict[str, Any]] | None = None
    try:
        with llm_stage("extract_user_corrections"):
            reply = await client.complete(
                system=with_policy(uc.PROMPT, state.operator_policy),
                user="\n".join(lines),
                max_tokens=uc.REPLY_TOKENS,
                response_format={"type": "json_object"},
            )
        items = reply_payload(reply.text).get("user_corrections")
        if not isinstance(items, list):
            raise ExtractionError(f"no user_corrections list in the reply: {reply.text[:200]!r}")
        kept = [i for i in items if isinstance(i, dict)]
    except customer.HOLDS:
        raise  # a held call is not a provider failure: the capture waits, as for its facts
    except Exception as e:  # noqa: BLE001 — the capture's facts stand without its corrections
        degradations.partial(_OP, "user_corrections_unread", e)
    cache = _client_cache_counts(client)
    return Found(
        items=kept,
        usage=reply,
        llm_cache_hits=cache["llm_cache_hits"],
        llm_cache_misses=cache["llm_cache_misses"],
    )


async def record(state: WorkflowState, msgs: list[dict[str, Any]], evidence_ids: list[str]) -> None:
    """Write the user turns of a capture asked for user corrections and the corrections the
    call found in them, through the refusal fence, and retire what an earlier examination
    of the window found in a turn this call examined and listed no item for (`_retired`);
    nothing when the call was not answered (`find_corrections`). An error, in a read the
    rows need (the served probe, the earlier corrections, the recording switch, the
    blacklist, the forgotten values) or in their write, is logged and noted as
    `user_corrections_record_failed`, never raised: the capture stands."""
    if not state.ask_user_corrections or state.user_corrections is None:
        return
    set_query_tag("memory.user_corrections.record")
    try:
        await _record(state, state.user_corrections, msgs, evidence_ids)
    except Exception as e:  # noqa: BLE001 — a user correction event must not fail the capture
        log.warning("user corrections of %s/%s not recorded: %s", state.org, state.namespace, e)
        degradations.partial(_OP, "user_corrections_record_failed", e)


async def _record(
    state: WorkflowState,
    items: list[dict[str, Any]],
    msgs: list[dict[str, Any]],
    evidence_ids: list[str],
) -> None:
    found, drops = uc.validate(items, msgs, state.last_messages, state.prompt_memories())
    for reason, n in drops.items():
        record_memory_drop(stage=uc.DROP_STAGE, reason=reason, n=n)
    served = set(state.served_keys)
    if unserved := [c.memory_key for c in found if c.memory_key and c.memory_key not in served]:
        served |= await read_receipts_store.keys_read_in_session(
            state.org,
            state.namespace,
            unserved,
            uc.served_since(msgs, state.observation_date),
            session_id=state.session_id,
            run_id=state.run_id,
        )
    texts = await _texts(state, msgs, found)
    repo = uc.repo_tag(state.extra_tags)
    evidence = message_index_to_evidence_id(msgs, evidence_ids)
    now = naive_utc_now()
    base = {
        "org": state.org,
        "namespace": state.namespace,
        "agent": state.agent,
        "user_id": state.user_id,
        "session_id": state.session_id,
        "run_id": state.run_id,
        "author": session_owner(),
        "actor": writer_actor(),
        "source_class": "derived",
        "repo_tag": repo,
        "version": uc.CAPTURE_VERSION,
    }

    def event(i: int, kind: str) -> str:
        return uc.event_id(state.org, state.namespace, state.session_id, uc.turn_key(msgs[i]), kind)

    def row(i: int, kind: str, **fields: Any) -> dict[str, Any]:
        m = msgs[i]
        return store.event_row(
            **base,
            kind=kind,
            event_id=event(i, kind),
            observed_at=uc.observed_at(m, state.observation_date, now),
            msg_id=str(m.get("msg_id") or ""),
            evidence_id=evidence.get(i, ""),
            **fields,
        )

    turns = [
        row(i, "turn")
        for i, m in enumerate(msgs)
        if m.get("role") == "user"
        and str(m.get("content") or "").strip()
        and not uc.is_switch_turn(m.get("content"))
    ]
    corrections = [
        row(
            c.turn,
            "correction",
            group_key=uc.group_key(repo, c.stated_key, c.memory_key, c.subject),
            subject=c.subject,
            memory_key=c.memory_key,
            memory_sha256=c.memory_sha256,
            served=int(bool(c.memory_key) and c.memory_key in served),
            stated_key=c.stated_key,
            **text,
        )
        for c, text in zip(found, texts, strict=True)
    ]
    # A turn an item names was reported, even when the item does not hold or is past
    # `MAX_ITEMS`: only a turn the call listed nothing for loses its earlier correction.
    reported = uc.listed_turns(items, len(msgs))
    unreported = [i for i, _ in uc.answered_turns(msgs, state.last_messages) if i not in reported]
    retired = await _retired(state, [event(i, "correction") for i in unreported])
    await blank_forgotten(corrections)
    await store.insert(turns + corrections + retired)


async def _retired(state: WorkflowState, events: list[str]) -> list[dict[str, Any]]:
    """The rows that retire the live corrections `events` of turns this call examined and
    listed no item for, which an earlier examination of the window (a replay, a re-extract)
    wrote for the capture's author: each written again dismissed by `REEXAMINED_BY`,
    without its text, at the capture's version. The latest examination stands: one that
    reports the turn again replaces the row, and a person's dismissal, at a higher
    version, outlives both."""
    if not events:
        return []
    rows = await store.rows_to_rewrite(
        state.org, state.namespace, "event", author=session_owner(), events=events
    )
    changes = {"dismissed": 1, "dismissed_by": uc.REEXAMINED_BY, "version": uc.CAPTURE_VERSION}
    return [store.event_row(**{**r, **dict.fromkeys(_TEXT, ""), **changes}) for r in rows]


async def _texts(
    state: WorkflowState, msgs: list[dict[str, Any]], found: list[uc.Correction]
) -> list[dict[str, str]]:
    """Each correction's claim, instruction and excerpt: the excerpt only while the
    namespace records conversations, all three blank where the blacklist matches them."""
    if not found:
        return []
    from server.knowledge.app.conversations import namespace_recording_enabled

    recording = await namespace_recording_enabled(state.org, state.namespace)
    out: list[dict[str, str]] = []
    for c in found:
        excerpt = str(msgs[c.turn].get("content") or "")[: uc.EXCERPT_CHARS] if recording else ""
        text = {"claim": c.claim, "instruction": c.instruction, "excerpt": excerpt}
        said = "\n".join(text.values())
        if await find_match(org=state.org, namespace=state.namespace, value=said) is not None:
            record_memory_drop(stage=uc.DROP_STAGE, reason="blacklist")
            text = dict.fromkeys(_TEXT, "")
        out.append(text)
    return out


async def blank_forgotten(rows: list[dict[str, Any]]) -> None:
    """Blank the text of each row that holds a value its writer deleted: the event still
    counts, and the fence does not refuse the whole block for one such value."""
    texted = [r for r in rows if any(r[c] for c in _TEXT)]
    if not texted:
        return
    policy = [refusals.content_policy_row(r, [r[c] for c in _TEXT if r[c]]) for r in texted]
    _, gone = await refusals.without_forgotten(get_client(), texted, policy)
    for r in gone:
        r.update(dict.fromkeys(_TEXT, ""))
    if gone:
        record_memory_drop(stage=uc.DROP_STAGE, reason="forgotten", n=len(gone))
