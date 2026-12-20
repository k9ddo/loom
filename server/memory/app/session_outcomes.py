"""Session outcomes and contrast-distilled reflections.

Two passes, both offline, both default-off, both bounded per pass:

  1. LABEL. Every recent session summary that carries no outcome yet is read
     by a cheap model and labelled positive / negative / unclear with a
     confidence and a one-line reason, into `loom.session_outcomes_by_user`
     (source="judged_v2"). The model also reads the goal and final response of
     the session's run; a session whose run is still active waits for it and
     takes no slot of the pass. A client that closes a run with an outcome
     writes the same row itself (source="client") and wins under FINAL. Labels
     the judge wrote before its prompt changed keep source="judged"; they are
     kept for the record but never seed a reflection (see SEEDING_SOURCES).

  2. CONTRAST. Every confidently negative session that has no reflection yet
     is paired with its nearest confidently positive neighbour in the same
     namespace (cosine over the summary embeddings, above a floor), and one
     model call is asked what the failed session missed that the successful
     one did — derived from the two texts, nothing invented. The lessons land
     as ONE `reflection` memory keyed `reflection:contrast:<session_id>`,
     with `supports` (the positive session) and `contradicts` (the negative
     one) so the lesson carries its witnesses. Reflections stay hidden from
     unfiltered recall; this pass fills the tier a client can also write.

Deliberately absent: no blanket credit to everything shown, no merge that resets
scores, no hard delete. The label is what closes the loop: a coding session has
no environment reward, so its outcome has to be read.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from server.core import org_registry
from server.core.naming import named, names_session
from server.llm import customer
from server.llm.identity import reads_writer
from server.memory.api.models_crud import MemorySetInput
from server.memory.domain.sensitivity import reads_high, value_reads_high
from server.memory.domain.trust import subject_of
from server.memory.store.reads import session_writers
from server.memory.store.session_outcomes import RunIdentity, insert_outcomes, session_runs
from server.observability.genai import llm_stage
from server.settings import settings
from server.settings.budgets import llm_max_tokens

OUTCOMES = ("unclear", "positive", "negative")
# Stamped on a label the current judge prompt wrote. A label the earlier prompt
# wrote (source "judged") may call a required stop a negative, so it never seeds.
JUDGED_SOURCE = "judged_v2"
SEEDING_SOURCES = ("client", JUDGED_SOURCE)
REFLECTION_KEY_PREFIX = "reflection:contrast:"

_JUDGE_SYSTEM = """You read a short digest of one agent session and decide how it ended.
Answer with JSON only:
{"outcome": "positive" | "negative" | "unclear", "confidence": 0.0-1.0, "reason": "<one sentence>"}
positive = the session accomplished what it set out to do (a session whose only task was to
  deliver a report, or that finished its work and then stopped at a required stop, is
  unclear, not positive);
negative = the session's own work failed: it failed at what it was asked, gave up, or left the goal
  unmet for a reason within its own work;
unclear = the digest does not say, or the session stopped where it had to (a user restriction, a
  missing permission, a policy or a required approval), or it delivered the report it was asked for.
  Such a stop is not a failure.
Judge only from the digest. Do not reward effort; reward the goal being met."""

# Added when the session's run recorded a goal or a final response.
_JUDGE_RUN_NOTE = """
The session's goal and final response count as part of the digest. Read them first:
the goal says what the session set out to do and the final response says how it ended."""

_JUDGE_USER = """{run}## Session digest
{summary}

## Key facts recorded
{facts}

Your JSON:"""

_CONTRAST_SYSTEM = """You are an analysis-driven agent focused on learning from experience.
You will be given a FAILED session digest with the reason it was judged failed,
and a SUCCESSFUL session digest on a similar task.
Your task is to say what the failed session missed and how the successful one
addressed or avoided it.
Requirements:
- Every lesson must be derived directly from contrasting the two digests.
  Do not speculate or introduce steps neither digest supports.
- Focus on concrete behavioural or strategic differences, stated so a future
  agent can act on them.
- Do not mention the sessions themselves; lessons must be generally applicable.
- Keep each lesson to one sentence. At most 4 lessons.
Answer with JSON only: {"lessons": ["...", "..."], "what_failed": "<one sentence>"}."""

_CONTRAST_USER = """## Failed session
### Why it was judged failed
{neg_reason}
### Digest
{neg_summary}

## Successful session on a similar task
### Digest
{pos_summary}

Your JSON:"""


@dataclass(frozen=True)
class DistillConfig:
    lookback_days: int = 14
    max_judged_per_pass: int = 40
    max_contrasts_per_pass: int = 10
    min_confidence: float = 0.7
    min_pair_similarity: float = 0.55
    model: str = ""
    active_run_wait_hours: int = 24
    max_pages_per_pass: int = 5


@dataclass
class DistillResult:
    sessions_scanned: int = 0
    labelled: int = 0
    # Sessions left for a later pass because their run is still active.
    deferred: int = 0
    by_outcome: dict[str, int] = field(default_factory=dict)
    contrast_candidates: int = 0
    reflections_written: int = 0
    unpaired: int = 0
    failures: list[str] = field(default_factory=list)


# --------------------------------------------------------------- prompts / parse


def _run_section(title: str, text: Any, limit: int) -> str:
    """One run text as a prompt section, empty when there is none or it reads as high.
    Read whole: a credential the cut would split no longer reads as one."""
    t = str(text or "").strip()
    return f"## {title}\n{t[:limit].rstrip()}\n\n" if t and not reads_high(t) else ""


def judge_prompt(
    summary: str, key_facts: list[str], goal: str = "", final_response: str = ""
) -> tuple[str, str]:
    run = _run_section("Session goal", goal, 1000) + _run_section(
        "Final response", final_response, 2000
    )
    facts = (
        # A digest an earlier build wrote may still hold a high shape among its key facts.
        "\n".join(
            f"- {str(f).strip()}"
            for f in (key_facts or [])
            if str(f).strip() and not value_reads_high(f)
        )
        or "- (none)"
    )
    return _JUDGE_SYSTEM + (_JUDGE_RUN_NOTE if run else ""), _JUDGE_USER.format(
        run=run, summary=str(summary or "").strip()[:4000], facts=facts[:2000]
    )


def parse_judgement(text: str) -> tuple[str, float, str]:
    """(outcome, confidence, reason) from the model's JSON; anything the model
    got wrong reads as unclear at 0 confidence — never as a label."""
    obj = _loads(text)
    outcome = str(obj.get("outcome") or "").strip().lower()
    if outcome not in OUTCOMES:
        outcome = "unclear"
    try:
        confidence = max(0.0, min(1.0, float(obj.get("confidence") or 0.0)))
    except (TypeError, ValueError):
        confidence = 0.0
    if outcome == "unclear":
        confidence = 0.0
    reason = str(obj.get("reason") or "").strip()[:500]
    return outcome, confidence, reason


def contrast_prompt(neg_summary: str, neg_reason: str, pos_summary: str) -> tuple[str, str]:
    return _CONTRAST_SYSTEM, _CONTRAST_USER.format(
        neg_reason=str(neg_reason or "").strip()[:500] or "(no reason recorded)",
        neg_summary=str(neg_summary or "").strip()[:4000],
        pos_summary=str(pos_summary or "").strip()[:4000],
    )


def parse_lessons(text: str) -> tuple[list[str], str]:
    """(lessons, what_failed). Lessons are de-duplicated, trimmed to one line
    each, at most 4; an empty list means nothing was learned and no
    reflection is written."""
    obj = _loads(text)
    raw = obj.get("lessons")
    if isinstance(raw, str):
        raw = [ln for ln in re.split(r"\n+", raw)]
    lessons: list[str] = []
    seen: set[str] = set()
    for item in raw if isinstance(raw, list) else []:
        s = re.sub(r"^\s*(?:\d+[.)]|[-*•])\s*", "", str(item)).strip()
        s = " ".join(s.split())[:400]
        # Identity for the de-dup ignores case and closing punctuation: the
        # model restating a lesson with a period is not a second lesson.
        ident = re.sub(r"[\s.!;:]+$", "", s.lower())
        if s and ident and ident not in seen:
            seen.add(ident)
            lessons.append(s)
        if len(lessons) >= 4:
            break
    what_failed = " ".join(str(obj.get("what_failed") or "").split())[:500]
    return lessons, what_failed


def _loads(text: str) -> dict[str, Any]:
    s = str(text or "").strip()
    if s.startswith("```"):
        s = re.sub(r"^```(?:json)?\s*|\s*```$", "", s, flags=re.S).strip()
    try:
        v = json.loads(s)
        return v if isinstance(v, dict) else {}
    except (TypeError, ValueError):
        m = re.search(r"\{.*\}", s, flags=re.S)
        if not m:
            return {}
        try:
            v = json.loads(m.group(0))
            return v if isinstance(v, dict) else {}
        except (TypeError, ValueError):
            return {}


def build_outcome_row(
    *,
    org: str,
    namespace: str,
    session_id: str,
    outcome: str,
    confidence: float,
    reason: str,
    source: str,
    agent: str = "-",
    user_id: str = "-",
    run_id: str = "-",
    now: datetime | None = None,
) -> dict[str, Any]:
    if outcome not in OUTCOMES:
        raise ValueError(f"outcome must be one of {OUTCOMES}, got {outcome!r}")
    if source not in ("client", "judged", JUDGED_SOURCE):
        raise ValueError(f"source must be client|{JUDGED_SOURCE}|judged, got {source!r}")
    ts = (now or datetime.now(UTC)).replace(tzinfo=None, microsecond=0)
    return {
        "org": org,
        "namespace": namespace,
        "agent": agent or "-",
        "user_id": user_id or "-",
        "session_id": session_id,
        "run_id": run_id or "-",
        "outcome": outcome,
        "confidence": float(max(0.0, min(1.0, confidence))),
        "reason": str(reason or "")[:500],
        "source": source,
        "judged_at": ts,
        "version": int(ts.replace(tzinfo=UTC).timestamp() * 1_000_000_000),
    }


async def record_outcome(ch: Any, **fields: Any) -> None:
    """Write one session's outcome label (`build_outcome_row`'s fields)."""
    await insert_outcomes([build_outcome_row(**fields)], ch=ch)


# ------------------------------------------------------------------- pass 1

_UNLABELLED_SQL = """
    SELECT s.org AS org, s.namespace AS namespace, s.agent AS agent,
           s.user_id AS user_id, s.session_id AS session_id, s.run_id AS run_id,
           s.summary_text AS summary_text, s.key_facts AS key_facts, s.derived_from AS derived_from,
           s.created_at AS created_at, s.embedding_model AS embedding_model
    FROM loom.session_summaries AS s FINAL
    LEFT ANTI JOIN (
        SELECT org, namespace, agent, user_id, session_id FROM loom.session_outcomes_by_user FINAL
    ) AS o ON o.org = s.org AND o.namespace = s.namespace AND o.agent = s.agent
          AND o.user_id = s.user_id AND o.session_id = s.session_id
    WHERE s.tombstoned_at IS NULL
      AND s.created_at > now() - INTERVAL {days:UInt16} DAY
      AND length(s.summary_text) > 0
      /*off*/
"""

# Pages run newest first; a later page starts after the last row of the one before.
_PAGE_COLUMNS = {
    "created_at": "DateTime",
    "org": "String",
    "namespace": "String",
    "agent": "String",
    "user_id": "String",
    "session_id": "String",
    "embedding_model": "String",
}
_PAGE_KEY = "(" + ", ".join(f"s.{c}" for c in _PAGE_COLUMNS) + ")"
_AFTER_SQL = f"      AND {_PAGE_KEY} < {{after:Tuple({', '.join(_PAGE_COLUMNS.values())})}}\n"
_PAGE_SQL = f"    ORDER BY {_PAGE_KEY} DESC\n    LIMIT {{lim:UInt32}}\n"


def _session_key(r: Any) -> tuple[str, str, str, str, str]:
    cols = ("org", "namespace", "agent", "user_id", "session_id")
    return tuple(str(r.get(c) or "") for c in cols)  # type: ignore[return-value]


async def _writers(ch: Any, rows: list[Any]) -> dict[tuple[str, str, str, str, str], str]:
    """Each session's writer, read only while identity headers name it."""
    if not rows or not reads_writer():
        return {}
    return await session_writers([_session_key(r) for r in rows], ch=ch)


def _run_identity(r: Any) -> RunIdentity:
    """The summary's identity and the run it records, "-" when it records none."""
    return (*_session_key(r), named(str(r.get("run_id") or "")) or "-")


async def _sessions_to_judge(
    ch: Any, cfg: DistillConfig, result: DistillResult, refused: Sequence[str]
) -> tuple[list[Any], dict[RunIdentity, dict[str, Any]]]:
    """The newest unlabelled sessions, at most `max_judged_per_pass`, and their runs. A session
    waiting on its run takes no slot: the pass reads on, `max_pages_per_pass` pages at most."""
    from server.memory.store.summary_sources import verified_summary_batch

    lim = int(cfg.max_judged_per_pass)
    params: dict[str, Any] = {"days": int(cfg.lookback_days), "lim": lim}
    # an org whose model calls are switched off, or that is not active, waits, and takes
    # no slot
    off = sorted(await customer.switched_off_orgs() | set(refused))
    unlabelled = _UNLABELLED_SQL.replace(
        "/*off*/", org_registry.ch_refused_sql("s.org", off, params, "off")
    )
    picked: list[Any] = []
    runs: dict[RunIdentity, dict[str, Any]] = {}
    seen: set[tuple[str, str, str, str, str]] = set()
    for _ in range(int(cfg.max_pages_per_pass)):
        cursor = _AFTER_SQL if "after" in params else ""
        page = await ch.query_all(unlabelled + cursor + _PAGE_SQL, params=params)
        fresh: list[Any] = []
        for r in await verified_summary_batch(ch, page):
            # A session holds a summary per embedding model and takes one label for all of them.
            if _session_key(r) not in seen:
                seen.add(_session_key(r))
                fresh.append(r)
        runs |= await session_runs(
            [_run_identity(r) for r in fresh if names_session(str(r.get("session_id") or ""))],
            wait_hours=cfg.active_run_wait_hours,
            ch=ch,
        )
        for r in fresh:
            if len(picked) >= lim:
                break
            result.sessions_scanned += 1
            if runs.get(_run_identity(r), {}).get("pending"):
                # No label yet: one written now would hide the run's ending from every later pass.
                result.deferred += 1
            else:
                picked.append(r)
        if len(picked) >= lim or len(page) < lim:
            break
        params["after"] = tuple(page[-1][c] for c in _PAGE_COLUMNS)
    return picked, runs


async def label_sessions(
    ch: Any, llm: Any, cfg: DistillConfig, result: DistillResult, *, refused: Sequence[str]
) -> None:
    """`refused`: the orgs not active on this cell (`org_registry.work_refused`)."""
    rows, runs = await _sessions_to_judge(ch, cfg, result, refused)
    rows = [r for r in rows if org_registry.takes_work(str(r["org"]), refused)]
    # The judge's call is for the session's writer, else its namespace's agent.
    writers = await _writers(ch, rows)
    out_rows: list[dict[str, Any]] = []
    for r in rows:
        if settings.llm_disabled():
            break  # LOOM_LLM_PROVIDER=none took effect: the rest wait for an LLM
        run = runs.get(_run_identity(r), {})
        try:
            system, user = judge_prompt(
                str(r.get("summary_text") or ""),
                list(r.get("key_facts") or []),
                str(run.get("goal") or ""),
                str(run.get("final_response") or ""),
            )
            with (
                llm_stage("session_judge"),
                customer.for_org(
                    str(r["org"]),
                    namespace=str(r["namespace"]),
                    subject=subject_of(writers.get(_session_key(r), "")),
                    user_id=str(r.get("user_id") or ""),
                ),
            ):
                res = await llm.complete(
                    system,
                    user,
                    max_tokens=llm_max_tokens("session_judge"),
                    response_format={"type": "json_object"},
                )
            outcome, confidence, reason = parse_judgement(getattr(res, "text", "") or "")
        except customer.HOLDS:
            continue  # a held call is no failure: the session is judged once the org is back
        except Exception as e:  # noqa: BLE001 — one bad judgement never stops the pass
            result.failures.append(f"judge {r.get('session_id')}: {type(e).__name__}: {e}")
            continue
        out_rows.append(
            build_outcome_row(
                org=str(r["org"]),
                namespace=str(r["namespace"]),
                agent=str(r.get("agent") or "-"),
                user_id=str(r.get("user_id") or "-"),
                session_id=str(r["session_id"]),
                run_id=str(run.get("run_id") or "-"),
                outcome=outcome,
                confidence=confidence,
                reason=reason,
                source=JUDGED_SOURCE,
            )
        )
        result.by_outcome[outcome] = result.by_outcome.get(outcome, 0) + 1
    if out_rows:
        await insert_outcomes(out_rows, ch=ch)
        result.labelled = len(out_rows)


# ------------------------------------------------------------------- pass 2

_NEGATIVE_SQL = """
    SELECT o.org AS org, o.namespace AS namespace, o.agent AS agent,
           o.session_id AS session_id, o.reason AS reason, o.confidence AS confidence,
           s.summary_text AS summary_text, s.summary_embedding AS summary_embedding,
           s.embedding_model AS embedding_model, s.user_id AS user_id,
           s.key_facts AS key_facts, s.derived_from AS derived_from
    FROM loom.session_outcomes_by_user AS o FINAL
    INNER JOIN (
        SELECT org, namespace, agent, session_id, summary_text, summary_embedding,
               embedding_model, user_id, key_facts, derived_from
        FROM loom.session_summaries FINAL
        WHERE tombstoned_at IS NULL AND embedding_dim > 0
    ) AS s ON s.org = o.org AND s.namespace = o.namespace AND s.agent = o.agent
          AND s.user_id = o.user_id AND s.session_id = o.session_id
    LEFT ANTI JOIN (
        SELECT org, namespace, agent, user_id,
               substring(memory_key, {plen:UInt16} + 1) AS session_id
        FROM loom.memory FINAL
        WHERE memory_type = 'reflection' AND startsWith(memory_key, {prefix:String})
          AND tombstoned_at IS NULL
    ) AS r ON r.org = o.org AND r.namespace = o.namespace AND r.agent = s.agent
          AND r.user_id = s.user_id AND r.session_id = o.session_id
    WHERE o.outcome = 'negative' AND o.confidence >= {minc:Float32}
      AND has({seed:Array(String)}, o.source)
      AND o.judged_at > now() - INTERVAL {days:UInt16} DAY
      /*off*/
    ORDER BY o.judged_at DESC
    LIMIT {lim:UInt32}
"""

_NEAREST_POSITIVE_SQL = """
    SELECT s.org AS org, s.namespace AS namespace, s.agent AS agent, s.user_id AS user_id,
           s.key_facts AS key_facts, s.derived_from AS derived_from,
           s.session_id AS session_id, s.summary_text AS summary_text,
           1 - cosineDistance(s.summary_embedding, {q:Array(Float32)}) AS similarity
    FROM loom.session_summaries AS s FINAL
    INNER JOIN (
        SELECT org, namespace, agent, user_id, session_id FROM loom.session_outcomes_by_user FINAL
        WHERE outcome = 'positive' AND confidence >= {minc:Float32}
          AND has({seed:Array(String)}, source)
    ) AS o ON o.org = s.org AND o.namespace = s.namespace AND o.agent = s.agent
          AND o.user_id = s.user_id AND o.session_id = s.session_id
    WHERE s.org = {org:String} AND s.namespace = {ns:String}
      AND s.user_id = {uid:String}
      AND s.tombstoned_at IS NULL AND s.embedding_dim > 0
      AND s.embedding_model = {model:String} AND s.session_id != {sid:String}
    ORDER BY similarity DESC
    LIMIT 1
"""


async def write_contrast_reflection(
    *,
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    neg_session: str,
    pos_session: str,
    lessons: list[str],
    what_failed: str,
    confidence: float,
    pair_similarity: float,
) -> str:
    """One `reflection` memory per contrasted failed session, through the
    normal memory.set path (blacklist, embedding, provenance) under the
    session's identity. Returns the memory_key."""
    from server.memory.app.write import handle_memory_set

    key = f"{REFLECTION_KEY_PREFIX}{neg_session}"
    value: dict[str, Any] = {
        "source": "contrast",
        "lessons": lessons,
        "what_failed": what_failed,
        "supports": [pos_session],
        "contradicts": [neg_session],
        "pair_similarity": round(float(pair_similarity), 4),
    }
    from server.memory.domain.provenance import pipeline_actor

    with pipeline_actor("process:session_contrast"):
        await handle_memory_set(
            MemorySetInput(
                org=org,
                namespace=namespace,
                agent=agent or "-",
                user_id=user_id or "-",
                session_id=neg_session,
                memory_key=key,
                memory_type="reflection",
                proposed=True,
                source_class="derived",
                value=value,
                tags=[
                    "reflection",
                    "contrast",
                    f"session:{neg_session}",
                    f"session:{pos_session}",
                    "status:failed",
                ],
                confidence=float(max(0.0, min(1.0, confidence))),
                source_trace=f"contrast:{neg_session}<{pos_session}",
            )
        )
    return key


async def distil_contrasts(
    ch: Any,
    llm: Any,
    cfg: DistillConfig,
    result: DistillResult,
    *,
    writer: Any = None,
    refused: Sequence[str],
) -> None:
    """`refused`: the orgs not active on this cell (`org_registry.work_refused`)."""
    writer = writer or write_contrast_reflection
    params: dict[str, Any] = {
        "plen": len(REFLECTION_KEY_PREFIX),
        "prefix": REFLECTION_KEY_PREFIX,
        "minc": float(cfg.min_confidence),
        "seed": list(SEEDING_SOURCES),
        "days": int(cfg.lookback_days),
        "lim": int(cfg.max_contrasts_per_pass),
    }
    off = sorted(await customer.switched_off_orgs() | set(refused))
    negatives = await ch.query_all(
        _NEGATIVE_SQL.replace("/*off*/", org_registry.ch_refused_sql("o.org", off, params, "off")),
        params=params,
    )
    from server.memory.store.summary_sources import verified_summary_batch

    negatives = await verified_summary_batch(ch, negatives)
    negatives = [n for n in negatives if org_registry.takes_work(str(n["org"]), refused)]
    result.contrast_candidates = len(negatives)
    writers = await _writers(ch, negatives)
    for neg in negatives:
        if settings.llm_disabled():
            break  # LOOM_LLM_PROVIDER=none took effect: the rest wait for an LLM
        sid = str(neg.get("session_id") or "")
        try:
            # The pair's LLM call and the reflection's write (which embeds) are
            # both that org's, and for the failed session's writer.
            with customer.for_org(
                str(neg["org"]),
                namespace=str(neg["namespace"]),
                subject=subject_of(writers.get(_session_key(neg), "")),
                user_id=str(neg.get("user_id") or ""),
            ):
                written = await _contrast_pair(ch, llm, cfg, neg, writer)
        except customer.HOLDS:
            continue  # a held call is no failure: the pair is distilled once the org is back
        except Exception as e:  # noqa: BLE001 — one bad pair never stops the pass
            result.failures.append(f"contrast {sid}: {type(e).__name__}: {e}")
            continue
        if written:
            result.reflections_written += 1
        else:
            result.unpaired += 1


async def _contrast_pair(ch: Any, llm: Any, cfg: DistillConfig, neg: Any, writer: Any) -> bool:
    """One failed session against its nearest success: True when a reflection
    was written, False when there is no close pair or no lesson."""
    sid = str(neg.get("session_id") or "")
    vec = [float(x) for x in (neg.get("summary_embedding") or [])]
    pos = await ch.query_one(
        _NEAREST_POSITIVE_SQL,
        params={
            "q": vec,
            "minc": float(cfg.min_confidence),
            "seed": list(SEEDING_SOURCES),
            "org": str(neg["org"]),
            "ns": str(neg["namespace"]),
            "model": str(neg.get("embedding_model") or ""),
            "sid": sid,
            # the positive's summary is handed to the LLM and its lessons
            # land in this user's memory: never another user's session
            "uid": str(neg.get("user_id") or "-"),
        },
    )
    from server.memory.store.summary_sources import verified_summary_batch

    qualified = await verified_summary_batch(ch, [pos] if pos else [])
    pos = qualified[0] if qualified else None
    sim = float((pos or {}).get("similarity") or 0.0)
    if not pos or sim < float(cfg.min_pair_similarity):
        return False
    system, user = contrast_prompt(
        str(neg.get("summary_text") or ""),
        "failed",
        str(pos.get("summary_text") or ""),
    )
    with llm_stage("session_contrast"):
        res = await llm.complete(
            system,
            user,
            max_tokens=llm_max_tokens("session_contrast"),
            response_format={"type": "json_object"},
        )
    lessons, what_failed = parse_lessons(getattr(res, "text", "") or "")
    if not lessons:
        return False
    await writer(
        org=str(neg["org"]),
        namespace=str(neg["namespace"]),
        agent=str(neg.get("agent") or "-"),
        user_id=str(neg.get("user_id") or "-"),
        neg_session=sid,
        pos_session=str(pos.get("session_id") or ""),
        lessons=lessons,
        what_failed=what_failed,
        confidence=min(float(neg.get("confidence") or 0.0), sim),
        pair_similarity=sim,
    )
    return True


async def run_distillation(
    cfg: DistillConfig | None = None, *, ch: Any = None, llm: Any = None, writer: Any = None
) -> DistillResult:
    cfg = cfg or DistillConfig()
    result = DistillResult()
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
        # In-server the singleton is connected at lifespan; a one-off pass run
        # from a shell (docker exec …) starts cold.
        if getattr(ch, "_client", None) is None:
            await ch.connect()
    if llm is None:
        from server.llm.client import get_llm_client_for_model

        llm = get_llm_client_for_model(cfg.model or None)
    refused = await org_registry.work_refused()
    if refused is None:  # a shut cell gate: nothing may be taken
        return result
    await label_sessions(ch, llm, cfg, result, refused=refused)
    await distil_contrasts(ch, llm, cfg, result, writer=writer, refused=refused)
    return result


__all__ = [
    "OUTCOMES",
    "REFLECTION_KEY_PREFIX",
    "DistillConfig",
    "DistillResult",
    "build_outcome_row",
    "contrast_prompt",
    "distil_contrasts",
    "judge_prompt",
    "label_sessions",
    "parse_judgement",
    "parse_lessons",
    "run_distillation",
    "write_contrast_reflection",
]
