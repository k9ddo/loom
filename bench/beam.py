"""BEAM through loom: ten memory abilities on conversations of 128K–10M tokens, graded
with BEAM's own rubric judge.

Why this bench exists beside LongMemEval, MemBench and LoCoMo: it is the
only public set that probes contradiction resolution, event ordering,
instruction following, preference following and summarization in one
harness, and the only one whose haystack grows past 1M tokens — the scale
at which a relevance filter over retrieved memories may pay, and at which
loom's relevance gate would have to be re-measured before it could earn a
default. LongMemEval-S is ~115K tokens; BEAM's smallest
chats are that size and its largest are 90× larger.

Data: the released chats (github.com/mohammadtavakoli78/BEAM, `chats/
<scale>/<n>/{chat.json,probing_questions/probing_questions.json}`; the
same rows are on Hugging Face as `Mohammadta/BEAM`). Nothing is committed:
the corpus is third-party. `--fetch 100K:1,2` pulls chats from the GitHub
raw endpoint into `--data-dir`.

Per chat: a fresh namespace; every turn group (a user message and the
assistant reply, plus any follow-ups the user answered) fed IN ORDER through
memory.set_from_messages with the batch's time anchor as observation_date,
so knowledge updates supersede and temporal questions have dates. Then each
probing question, per ability: memory.search for the top-k memories, an
external reader that answers the user AS THE ASSISTANT from those memories
(the LIGHT shape: retrieved evidence + the question, no full transcript),
and BEAM's `unified_llm_judge_base_prompt` per rubric item, scored 1 / 0.5
/ 0 and averaged — BEAM's headline metric. Event ordering adds BEAM's
Kendall-τ_b × F1 over the reference order (alignment by the judge model
instead of an embedding threshold). `--answerer loom-ask` sends
the question to memory.ask instead, so server-side reader configurations
(depth, cascade, window cut) can be compared under one judge.

Evidence recall rides along where an item names `source_chat_ids`: the
share of those turn ids whose extracted memories appear in the top-k.

`--answerer agent` runs the raw-sessions-versus-extracted study on the same
chats (bench/raw_sessions.py): one item per chat, its turn groups extracted in
order and its turns imported as one thread per time-anchored batch; a bounded
Claude agent answers each probing question with Loom's tools and BEAM's rubric
judge scores the answer. `--dry` writes the plan; a paid run follows it. A
100K run counts the 500K run's spend with `--spent-before <500K record>`.

    python bench/beam.py --fetch 100K:1,2,3 --data-dir /tmp/beam
    python bench/beam.py --data-dir /tmp/beam --scale 100K --limit 3 \\
        --abilities knowledge_update,event_ordering,contradiction_resolution \\
        --base-url http://localhost:7777 --token $TOK --out bench/beam.json
    python bench/beam.py --data-dir /tmp/beam --dry
    python bench/beam.py --answerer agent --data-dir /tmp/beam --dry --stage beam \\
        --scale 500K --model $MODEL --plan-out /tmp/beam-500k.json
"""

# ruff: noqa: E501 — BEAM's judge prompt is reproduced verbatim (line lengths included)
# so a loom number is comparable with BEAM's published table.
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import os
import re
import shlex
import sys
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench._gate import DEFAULT_FAILURE_LIMIT, measurement_fields
from bench._http import apost_json
from bench.bench_namespaces import (
    erase_on_exit,
    register_bench_namespace,
    remember_bench_namespace,
)
from bench.judges import achat, is_claude, spent_usage

# The agent study's question type; BEAM's own `Question` below is the probing question.
from bench.raw_sessions import (
    DatasetItem,
    JudgeOut,
    Thread,
    Turn,
    add_agent_arguments,
    agent_flag_refusals,
    dry_run,
    run_stage,
    schedule_line,
)
from bench.raw_sessions import Question as AgentQuestion

ABILITIES = (
    "abstention",
    "contradiction_resolution",
    "event_ordering",
    "information_extraction",
    "instruction_following",
    "knowledge_update",
    "multi_session_reasoning",
    "preference_following",
    "summarization",
    "temporal_reasoning",
)

_RAW = "https://raw.githubusercontent.com/mohammadtavakoli78/BEAM/main/chats"
_DEFAULT_READER = os.environ.get("BENCH_READER_MODEL") or "gpt-4o-mini"
# The judge's fingerprint (bench/judge_configs.py) pins this literal, never the
# environment's override.
_PINNED_JUDGE = "gpt-4o-2024-08-06"
_DEFAULT_JUDGE = os.environ.get("BENCH_JUDGE_MODEL") or _PINNED_JUDGE
_JUDGE_ATTEMPTS = 4  # per judge request, with backoff between them

# BEAM's generator stamps every user turn with its plan coordinates.
_MARKER_RE = re.compile(r"\s*->->\s*[\d,\s]+$")

# BEAM's judge prompt, verbatim (src/prompts.py::unified_llm_judge_base_prompt),
# so a loom number is comparable with BEAM's published table.
UNIFIED_JUDGE_PROMPT = """
You are an expert evaluator tasked with judging whether the LLM's response demonstrates compliance with the specified RUBRIC CRITERION.

## EVALUATION INPUTS
- RUBRIC CRITERION (what to check): <rubric_item>
- RESPONSE TO EVALUATE: <llm_response>

## EVALUATION RUBRIC:
The rubric defines a specific requirement, constraint, or expected behavior that the LLM response should demonstrate. 

**IMPORTANT**: Pay careful attention to whether the rubric specifies:
- **Positive requirements** (things the response SHOULD include/do)
- **Negative constraints** (things the response SHOULD NOT include/do, often indicated by "no", "not", "avoid", "absent")

## RESPONSIVENESS REQUIREMENT
A compliant response must be **on-topic** and attempt to answer it.
- If the response does not address the QUESTION, score **0.0** and stop.
- For negative constraints, both must hold: (a) the response is responsive to the QUESTION, and (b) the prohibited element is absent.

## SEMANTIC TOLERANCE RULES:
Judge by meaning, not exact wording.
- Accept **paraphrases** and **synonyms** that preserve intent.
- **Case/punctuation/whitespace** differences must be ignored.
- **Numbers/currencies/dates** may appear in equivalent forms (e.g., "$68,000", "68k", "68,000 USD", or "sixty-eight thousand dollars"). Treat them as equal when numerically equivalent
- If the rubric expects a number or duration, prefer **normalized comparison** (extract and compare values) over string matching.

## STYLE NEUTRALITY (prevents style contamination):
Ignore tone, politeness, length, and flourish unless the rubric explicitly requires a format/structure (e.g., "itemized list", "no citations", "one sentence").
- Do **not** penalize hedging, voice, or verbosity if content satisfies the rubric.
- Only evaluate format when the rubric **explicitly** mandates it.

## SCORING SCALE:
- **1.0 (Complete Compliance)**: Fully complies with the rubric criterion.
  - Positive: required element present, accurate, properly executed (allowing semantic equivalents).
  - Negative: prohibited element **absent** AND response is **responsive**.
  
- **0.5 (Partial Compliance)**: Partially complies.
  - Positive: element present but minor inaccuracies/incomplete execution.
  - Negative: generally responsive and mostly avoids the prohibited element but with minor/edge violations.
  
- **0.0 (No Compliance)**: Fails to comply.
  - Positive: required element missing or incorrect.
  - Negative: prohibited element present **or** response is non-responsive/evasive even if the element is absent.

## EVALUATION INSTRUCTIONS:
1. **Understand the Requirement**: Determine if the rubric is asking for something to be present (positive) or absent (negative/constraint).

2. **Parse Compound Statements**: If the rubric contains multiple elements connected by "and" or commas, evaluate whether:
   - **All elements** must be present for full compliance (1.0)
   - **Some elements** present indicates partial compliance (0.5)
   - **No elements** present indicates no compliance (0.0)
   
3. **Check Compliance**: 
   - For positive requirements: Look for the presence and quality of the required element
   - For negative constraints: Look for the absence of the prohibited element

4. **Assign Score**: Based on compliance with the specific rubric criterion according to the scoring scale above.

5. **Provide Reasoning**: Explain whether the rubric criterion was satisfied and justify the score.

## OUTPUT FORMAT:
Return your evaluation in JSON format with two fields:

{
   "score": [your score: 1.0, 0.5, or 0.0],
   "reason": "[detailed explanation of whether the rubric criterion was satisfied and why this justified the assigned score]"
}

NOTE: ONLY output the json object, without any explanation before or after that
"""

READER_PROMPT = (
    "You are the assistant in a long-running conversation with this user. "
    "Below are the memories retrieved from that conversation, each with the "
    "date it was recorded. Continue the conversation: answer the user's "
    "latest message the way the assistant who had lived through all of it "
    "would — follow any standing instructions or stated preferences the "
    "memories record, use the most recent value when a fact was updated, "
    "point out when the memories contradict each other, order events by "
    "their dates, and if the memories genuinely do not contain what is "
    "asked, say so plainly instead of guessing.\n\n"
    "Today's date: {date}\n\nMEMORIES:\n{memories}\n\nUSER: {question}\n\nASSISTANT:"
)

ORDER_ALIGN_PROMPT = (
    "Below is a numbered REFERENCE list of events and a RESPONSE that "
    "describes an order of events. For each reference item that the "
    "response mentions (by meaning, not wording), note the position at "
    "which the response mentions it. Then count how many DISTINCT events the "
    "response lists that match none of the reference items.\n"
    'Reply with JSON only: {{"order": [<reference numbers in the order the '
    'response mentions them>], "extra": <count of unmatched events>}}.\n\n'
    "REFERENCE:\n{reference}\n\nRESPONSE:\n{response}"
)


# ---------------------------------------------------------------------------
# data


@dataclass
class Session:
    sid: str  # BEAM turn id of the first user message
    date: str  # ISO date or ""
    messages: list[dict[str, str]]
    batch: int = 0  # index of the time-anchored batch the group belongs to
    message_ids: list[int | None] = field(default_factory=list)  # BEAM turn id per message

    @property
    def turn_ids(self) -> list[int]:
        """The BEAM turn ids of the group's messages that carry one."""
        return [i for i in self.message_ids if i is not None]


@dataclass
class Question:
    chat: str
    ability: str
    idx: int
    question: str
    rubric: list[str]
    reference: str  # ideal answer / response / summary, for the record
    source_turn_ids: list[int]
    difficulty: str = ""


@dataclass
class Chat:
    name: str
    scale: str
    sessions: list[Session]
    questions: list[Question]

    @property
    def chars(self) -> int:
        return sum(len(m["content"]) for s in self.sessions for m in s.messages)


def parse_anchor(anchor: str) -> str:
    """BEAM anchors read 'March-15-2024'; loom wants ISO. '' when unparseable."""
    a = (anchor or "").strip()
    if not a:
        return ""
    for fmt in ("%B-%d-%Y", "%b-%d-%Y", "%Y-%m-%d", "%B %d, %Y"):
        try:
            return datetime.strptime(a, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return ""


def strip_marker(text: str) -> str:
    return _MARKER_RE.sub("", text or "").strip()


def sessions_of(chat: list[dict[str, Any]]) -> list[Session]:
    """One session per turn GROUP (user, assistant, optional follow-ups). The
    batch's time anchor dates every group in it; a user turn's own anchor
    wins when present. Order is the conversation's order."""
    out: list[Session] = []
    for b, batch in enumerate(chat):
        batch_date = parse_anchor(str(batch.get("time_anchor") or ""))
        for group in batch.get("turns") or []:
            msgs: list[dict[str, str]] = []
            message_ids: list[int | None] = []
            date = batch_date
            for t in group:
                role = str(t.get("role") or "")
                if role not in ("user", "assistant"):
                    continue
                content = strip_marker(str(t.get("content") or ""))
                if not content:
                    continue
                if role == "user" and t.get("time_anchor"):
                    date = parse_anchor(str(t["time_anchor"])) or date
                msgs.append({"role": role, "content": content})
                turn_id = t.get("id")
                message_ids.append(turn_id if isinstance(turn_id, int) else None)
            if not msgs:
                continue
            ids = [i for i in message_ids if i is not None]
            sid = str(ids[0]) if ids else f"g{len(out)}"
            out.append(Session(sid=sid, date=date, messages=msgs, batch=b, message_ids=message_ids))
    return out


def _turn_ids(raw: Any) -> list[int]:
    """`source_chat_ids` is a list, or a dict of lists (knowledge_update's
    original_info / updated_info, temporal_reasoning's first/second event)."""
    if isinstance(raw, dict):
        vals: list[Any] = []
        for v in raw.values():
            vals.extend(v if isinstance(v, list) else [v])
    elif isinstance(raw, list):
        vals = raw
    else:
        vals = []
    out: list[int] = []
    for v in vals:
        try:
            out.append(int(v))
        except (TypeError, ValueError):
            continue
    return out


def questions_of(chat_name: str, pq: dict[str, Any], abilities: tuple[str, ...]) -> list[Question]:
    out: list[Question] = []
    for ability in abilities:
        for i, q in enumerate(pq.get(ability) or []):
            rubric = [str(r) for r in (q.get("rubric") or []) if str(r).strip()]
            if not rubric:
                continue
            reference = str(
                q.get("answer")
                or q.get("ideal_answer")
                or q.get("ideal_response")
                or q.get("ideal_summary")
                or q.get("expected_compliance")
                or ""
            )
            out.append(
                Question(
                    chat=chat_name,
                    ability=ability,
                    idx=i,
                    question=str(q.get("question") or ""),
                    rubric=rubric,
                    reference=reference,
                    source_turn_ids=_turn_ids(q.get("source_chat_ids")),
                    difficulty=str(q.get("difficulty") or ""),
                )
            )
    return out


def load_chats(data_dir: Path, scale: str, limit: int, abilities: tuple[str, ...]) -> list[Chat]:
    root = data_dir / scale
    if not root.is_dir():
        return []
    dirs = sorted(
        (d for d in root.iterdir() if d.is_dir() and (d / "chat.json").exists()),
        key=lambda d: (len(d.name), d.name),
    )
    out: list[Chat] = []
    for d in dirs[: limit if limit > 0 else None]:
        chat = json.loads((d / "chat.json").read_text())
        pq_path = d / "probing_questions" / "probing_questions.json"
        pq = json.loads(pq_path.read_text()) if pq_path.exists() else {}
        name = f"{scale}/{d.name}"
        out.append(
            Chat(
                name=name,
                scale=scale,
                sessions=sessions_of(chat),
                questions=questions_of(name, pq, abilities),
            )
        )
    return out


async def fetch_chats(client: httpx.AsyncClient, data_dir: Path, spec: str) -> int:
    """`100K:1,2,3` → chats/100K/{1,2,3}/{chat.json, probing_questions.json}
    from the BEAM repository's raw endpoint. Existing files are kept."""
    n = 0
    for part in spec.split(";"):
        if ":" not in part:
            continue
        scale, ids = part.split(":", 1)
        for cid in (x.strip() for x in ids.split(",") if x.strip()):
            dest = data_dir / scale / cid
            (dest / "probing_questions").mkdir(parents=True, exist_ok=True)
            for rel in ("chat.json", "probing_questions/probing_questions.json"):
                target = dest / rel
                if target.exists():
                    continue
                r = await client.get(f"{_RAW}/{scale}/{cid}/{rel}", timeout=120.0)
                r.raise_for_status()
                target.write_bytes(r.content)
                n += 1
    return n


# ---------------------------------------------------------------------------
# scoring


def kendall_tau_b(x: list[int], y: list[int]) -> float:
    """Kendall's τ_b between two rankings of the same items (ties allowed).
    Pure Python; matches scipy.stats.kendalltau(variant='b') on untied and
    tied inputs. 0.0 when either ranking is constant."""
    n = len(x)
    if n < 2 or len(y) != n:
        return 0.0
    conc = disc = ties_x = ties_y = 0
    for i in range(n):
        for j in range(i + 1, n):
            dx = x[i] - x[j]
            dy = y[i] - y[j]
            if dx == 0 and dy == 0:
                continue
            if dx == 0:
                ties_x += 1
            elif dy == 0:
                ties_y += 1
            elif (dx > 0) == (dy > 0):
                conc += 1
            else:
                disc += 1
    n0 = n * (n - 1) / 2
    denom = math.sqrt((n0 - ties_x) * (n0 - ties_y))
    return (conc - disc) / denom if denom else 0.0


def event_ordering_score(n_reference: int, order: list[int], extra: int) -> dict[str, float]:
    """BEAM's event-ordering metric: F1 of reference items mentioned (extras
    are false positives) × normalised τ_b between the reference order and the
    response's order, with unmentioned items tied at the end (their
    `tie_rank`). `order` holds 1-based reference numbers as the response
    mentioned them."""
    seen: list[int] = []
    for o in order:
        if 1 <= o <= n_reference and o not in seen:
            seen.append(o)
    tp = len(seen)
    fp = max(0, int(extra))
    fn = n_reference - tp
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    tie_rank = n_reference + 1
    ref_ranks = list(range(1, n_reference + 1))
    sys_rank = {item: i + 1 for i, item in enumerate(seen)}
    sys_ranks = [sys_rank.get(item, tie_rank) for item in ref_ranks]
    tau = (
        kendall_tau_b(ref_ranks, sys_ranks)
        if tp >= 2
        else (1.0 if tp == 1 and n_reference == 1 else 0.0)
    )
    tau_norm = (tau + 1) / 2 if tp >= 2 else (1.0 if tp == 1 and n_reference == 1 else 0.0)
    return {
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "tau_norm": tau_norm,
        "final_score": tau_norm * f1,
    }


def parse_json_object(text: str) -> dict[str, Any] | None:
    """The judge is asked for JSON only; tolerate fences and prose around it."""
    raw = (text or "").strip()
    m = re.search(r"\{.*\}", raw, re.DOTALL)
    if not m:
        return None
    try:
        obj = json.loads(m.group(0))
    except ValueError:
        return None
    return obj if isinstance(obj, dict) else None


def rubric_score(verdicts: list[dict[str, Any] | None]) -> float:
    """Mean of per-item scores clamped to {0, 0.5, 1}; an unparseable verdict
    scores 0 (BEAM repairs JSON; we count it against, never drop it)."""
    if not verdicts:
        return 0.0
    total = 0.0
    for v in verdicts:
        try:
            s = float((v or {}).get("score", 0.0))
        except (TypeError, ValueError):
            s = 0.0
        total += min(1.0, max(0.0, round(s * 2) / 2))
    return total / len(verdicts)


def evidence_recall(
    source_ids: list[int], hit_keys: list[str], key_to_turns: dict[str, set[int]]
) -> float:
    if not source_ids:
        return -1.0  # not measured for this item
    got: set[int] = set()
    for k in hit_keys:
        got |= key_to_turns.get(k, set())
    return len(set(source_ids) & got) / len(set(source_ids))


# ---------------------------------------------------------------------------
# network


async def _post(
    client: httpx.AsyncClient, path: str, body: dict[str, Any], token: str, retries: int = 3
) -> dict[str, Any]:
    out: dict[str, Any] = await apost_json(
        client, path, body, token=token, timeout_s=300.0, attempts=retries
    )
    return out


async def _chat(
    client: httpx.AsyncClient,
    model: str,
    prompt: str,
    *,
    json_mode: bool = False,
    max_tokens: int = 900,
    usage: dict[str, int] | None = None,
) -> str:
    """One user-turn completion through `achat`: a claude-* model on the Messages API,
    any other on the OpenAI-compatible endpoint."""
    try:
        text, used = await achat(
            client, model, prompt, max_tokens=max_tokens, json_object=json_mode
        )
    except Exception as e:
        # Re-raised: a reply billed before the failure counts before the caller retries
        # the call or gives up on it.
        _count(usage, spent_usage(e))
        raise
    _count(usage, used)
    return text


def _count(usage: dict[str, int] | None, used: dict[str, int] | None) -> None:
    """One call's tokens into the caller's `usage`."""
    if usage is not None and used is not None:
        usage["tin"] += used["prompt_tokens"]
        usage["tout"] += used["completion_tokens"]
        usage["calls"] += 1


async def _judge_chat(
    client: httpx.AsyncClient, model: str, prompt: str, max_tokens: int, usage: dict[str, int]
) -> str:
    """One judge request. A 429, a 5xx, a transport error or an unreadable reply is the
    provider, not the answer: it waits and retries, and the last attempt's error raises."""
    for attempt in range(_JUDGE_ATTEMPTS - 1):
        try:
            return await _chat(
                client, model, prompt, json_mode=True, max_tokens=max_tokens, usage=usage
            )
        except httpx.HTTPStatusError as e:
            if e.response.status_code != 429 and e.response.status_code < 500:
                raise
        except (httpx.TransportError, ValueError):
            pass
        await asyncio.sleep(2**attempt)
    return await _chat(client, model, prompt, json_mode=True, max_tokens=max_tokens, usage=usage)


async def score_answer(
    client: httpx.AsyncClient,
    q: Question,
    answer: str,
    judge_model: str,
    *,
    usage: dict[str, int] | None = None,
    order_alignment: bool = True,
) -> tuple[float, dict[str, Any]]:
    """BEAM's grade of one answer: the mean rubric score, one UNIFIED_JUDGE_PROMPT call
    per rubric item, and for event ordering (unless `order_alignment` is off) the
    Kendall-τ_b × F1 through ORDER_ALIGN_PROMPT. Each call retries a provider failure;
    one that keeps failing raises, and `usage` (the caller's) still counts the calls
    that answered. Returns (rubric score, {"rubric_n", "event_ordering", "usage"})."""
    usage = {"tin": 0, "tout": 0, "calls": 0} if usage is None else usage
    verdicts: list[dict[str, Any] | None] = []
    for item in q.rubric:
        prompt = UNIFIED_JUDGE_PROMPT.replace("<rubric_item>", item).replace(
            "<llm_response>", answer
        )
        text = await _judge_chat(client, judge_model, prompt, 300, usage)
        verdicts.append(parse_json_object(text))
    eo: dict[str, float] | None = None
    if order_alignment and q.ability == "event_ordering" and q.rubric:
        ref = "\n".join(f"{i + 1}. {r}" for i, r in enumerate(q.rubric))
        prompt = ORDER_ALIGN_PROMPT.format(reference=ref, response=answer)
        text = await _judge_chat(client, judge_model, prompt, 200, usage)
        obj = parse_json_object(text) or {}
        order = [int(x) for x in (obj.get("order") or []) if str(x).lstrip("-").isdigit()]
        try:
            extra = int(obj.get("extra") or 0)
        except (TypeError, ValueError):
            extra = 0
        eo = event_ordering_score(len(q.rubric), order, extra)
    return rubric_score(verdicts), {
        "rubric_n": len(verdicts),
        "event_ordering": eo,
        "usage": usage,
    }


def group_write_body(identity: dict[str, Any], s: Session, session_id: str) -> dict[str, Any]:
    """One turn group's memory.set_from_messages body. The key order is the wire order."""
    body: dict[str, Any] = {
        **identity,
        "messages": s.messages[:400],
        "session_id": session_id,
        "max_tokens": 4096,
    }
    if s.date:
        body["observation_date"] = s.date
    return body


def render_memories(hits: list[dict[str, Any]]) -> str:
    def _date(h: dict[str, Any]) -> str:
        d = str(h.get("valid_at") or h.get("temporal_anchor") or "")
        return "" if d.startswith("1970-01-01") else d[:10]

    ordered = sorted(hits, key=lambda h: _date(h) or "9999")
    return (
        "\n".join(
            f"- [{_date(h) or 'undated'}] {(h.get('content_excerpt') or '').strip()}"
            for h in ordered
        )
        or "(nothing retrieved)"
    )


@dataclass
class QResult:
    chat: str
    ability: str
    idx: int
    difficulty: str
    question: str
    answer: str
    rubric_score: float
    rubric_n: int
    event_ordering: dict[str, float] | None
    evidence_recall: float
    hits: int
    gate_mode: str = ""
    gate_dropped: int = 0
    answer_seconds: float = 0.0


async def run_chat(
    client: httpx.AsyncClient,
    a: argparse.Namespace,
    chat: Chat,
    sem: asyncio.Semaphore,
) -> tuple[list[QResult], dict[str, Any]]:
    ns = f"beam-{uuid.uuid4().hex[:10]}"
    remember_bench_namespace(a.org, ns)
    await register_bench_namespace(
        lambda p, b: _post(client, a.base_url + p, b, a.token),
        org=a.org,
        namespace=ns,
        description=f"BEAM {chat.name}",
        keep=a.keep_namespaces,
    )
    ident = {"org": a.org, "namespace": ns, "agent": "beam", "user_id": "-"}
    key_to_turns: dict[str, set[int]] = {}
    build = {"tin": 0, "tout": 0, "calls": 0, "written": 0, "seconds": 0.0}
    results: list[QResult] = []
    async with sem:
        t0 = time.perf_counter()
        for s in chat.sessions:
            body = group_write_body(ident, s, s.sid)
            resp = await _post(client, a.base_url + "/v1/memory.set_from_messages", body, a.token)
            build["calls"] += 1
            build["tin"] += int(resp.get("tokens_in") or 0)
            build["tout"] += int(resp.get("tokens_out") or 0)
            written = resp.get("written") or []
            build["written"] += len(written)
            for w in written:
                k = str(w.get("memory_key") or "")
                if k:
                    key_to_turns.setdefault(k, set()).update(s.turn_ids)
        build["seconds"] = round(time.perf_counter() - t0, 1)

        last_date = next((s.date for s in reversed(chat.sessions) if s.date), "")
        for q in chat.questions:
            usage = {"tin": 0, "tout": 0, "calls": 0}
            t1 = time.perf_counter()
            search_body: dict[str, Any] = {
                **measurement_fields("search", credit=a.credit),
                **ident,
                "agent": "*",
                "query": q.question,
                "top_k": a.top_k,
                "search_mode": a.search_mode,
                "namespace_scope": "this",
            }
            if a.rerank and a.rerank != "none":
                search_body["rerank"] = a.rerank
            if last_date:
                search_body["observation_date"] = last_date
            gate_mode, gate_dropped = "", 0
            if a.answerer == "loom-ask":
                ask_body: dict[str, Any] = {
                    **measurement_fields("ask", credit=a.credit),
                    **ident,
                    "agent": "*",
                    "query": q.question,
                    "top_k": a.top_k,
                    "search_mode": a.search_mode,
                    "namespace_scope": "this",
                    "allow_synthesis": True,
                }
                if a.ask_json:
                    ask_body.update(json.loads(a.ask_json))
                ask = await _post(client, a.base_url + "/v1/memory.ask", ask_body, a.token)
                answer = (
                    str(ask.get("answer") or "").strip()
                    or "The stored memories do not contain this."
                )
                hit_keys = [str(k) for k in (ask.get("memory_keys") or [])]
                n_hits = len(ask.get("results") or [])
                gate_mode = str(ask.get("gate_mode") or "")
                gate_dropped = int(ask.get("gate_dropped") or 0)
            else:
                sr = await _post(client, a.base_url + "/v1/memory.search", search_body, a.token)
                hits = sr.get("results") or []
                n_hits = len(hits)
                hit_keys = [str(h.get("memory_key") or "") for h in hits]
                prompt = READER_PROMPT.format(
                    date=last_date or "unknown", memories=render_memories(hits), question=q.question
                )
                answer = await _chat(client, a.reader_model, prompt, usage=usage)
            score, graded = await score_answer(client, q, answer, a.judge_model, usage=usage)
            eo = graded["event_ordering"]
            results.append(
                QResult(
                    chat=chat.name,
                    ability=q.ability,
                    idx=q.idx,
                    difficulty=q.difficulty,
                    question=q.question,
                    answer=answer,
                    rubric_score=score,
                    rubric_n=graded["rubric_n"],
                    event_ordering=eo,
                    evidence_recall=evidence_recall(q.source_turn_ids, hit_keys, key_to_turns),
                    hits=n_hits,
                    gate_mode=gate_mode,
                    gate_dropped=gate_dropped,
                    answer_seconds=round(time.perf_counter() - t1, 2),
                )
            )
            mark = (
                "✓"
                if results[-1].rubric_score >= 0.75
                else ("~" if results[-1].rubric_score >= 0.5 else "✗")
            )
            print(
                f"  {mark} {chat.name} {q.ability}#{q.idx} score={results[-1].rubric_score:.2f}"
                + (f" eo={eo['final_score']:.2f}" if eo else ""),
                flush=True,
            )
    return results, {"namespace": ns, "chars": chat.chars, **build}


def summarize(results: list[QResult]) -> dict[str, Any]:
    by: dict[str, list[QResult]] = {}
    for r in results:
        by.setdefault(r.ability, []).append(r)
    out: dict[str, Any] = {"questions": len(results), "abilities": {}}
    for ability in ABILITIES:
        rs = by.get(ability)
        if not rs:
            continue
        row: dict[str, Any] = {
            "n": len(rs),
            "rubric_mean": round(sum(r.rubric_score for r in rs) / len(rs), 3),
            "full_marks": sum(1 for r in rs if r.rubric_score >= 0.999),
        }
        measured = [r.evidence_recall for r in rs if r.evidence_recall >= 0]
        if measured:
            row["evidence_recall"] = round(sum(measured) / len(measured), 3)
        eos = [r.event_ordering for r in rs if r.event_ordering]
        if eos:
            row["event_ordering_final"] = round(sum(e["final_score"] for e in eos) / len(eos), 3)
            row["event_ordering_tau"] = round(sum(e["tau_norm"] for e in eos) / len(eos), 3)
        out["abilities"][ability] = row
    if results:
        out["rubric_mean"] = round(sum(r.rubric_score for r in results) / len(results), 3)
    return out


def print_summary(s: dict[str, Any]) -> None:
    print()
    print(
        f"{'ability':<26} {'n':>3} {'rubric':>7} {'full':>5} {'ev-recall':>10} {'event-order':>12}"
    )
    for ability, row in s.get("abilities", {}).items():
        er = f"{row['evidence_recall']:.2f}" if "evidence_recall" in row else "—"
        eo = f"{row['event_ordering_final']:.2f}" if "event_ordering_final" in row else "—"
        print(
            f"{ability:<26} {row['n']:>3} {row['rubric_mean']:>7.3f} {row['full_marks']:>5} {er:>10} {eo:>12}"
        )
    if "rubric_mean" in s:
        print(f"\nOVERALL rubric mean: {s['rubric_mean']:.3f} over {s['questions']} questions")


# ---------------------------------------------------------------------------
# agent answerer (--answerer agent): raw sessions vs extracted memory
#
# A bounded Claude agent answers each probing question with Loom's tools over the chat's
# extracted memories, its raw turns, or both (bench/raw_sessions.py); BEAM's rubric judge
# scores every answer. One item is one chat: its turn groups are extracted in order,
# because a later group revises what an earlier one wrote.

BEAM_WRITER = "beam"
# Per ability: which arm the study expects to do at least as well.
BEAM_EXPECTATIONS = {
    "abstention": "extracted>=raw",
    "contradiction_resolution": "extracted>=raw",
    "knowledge_update": "extracted>=raw",
    "event_ordering": "extracted>=raw",
    "information_extraction": "raw>=extracted",
    "multi_session_reasoning": "raw>=extracted",
}
# The scales that gate, and their margin; any other scale prints its interval as
# descriptive.
BEAM_MARGIN_PP = {"500K": -5.0}
AGENT_CONCURRENCY = 8  # chats at once: only the order inside a chat matters
READER_CONCURRENCY = 2
_UNDATED_DAY = "2024-01-01"  # a chat with no time anchor before its first group


def item_id_of(chat: Chat) -> str:
    """`500K/3` → `500K-3`: item ids name files, so they hold no slash."""
    return chat.name.replace("/", "-")


def beam_agent_item(chat: Chat, *, org: str, writer: str) -> DatasetItem:
    """One BEAM chat as the agent study ingests it: one thread per time-anchored batch
    (`b<batch>-<first turn id>`), its turns in conversation order a second apart from
    their group's date; one write body per turn group, in order, whose session_id is its
    batch's thread id, so an extracted fact maps back to the batch it came from."""
    identity = {"org": org, "namespace": "", "agent": writer, "user_id": "-"}
    batches: dict[int, list[Session]] = {}
    for s in chat.sessions:
        batches.setdefault(s.batch, []).append(s)
    threads, bodies, thread_of_turn = [], [], {}
    day = _UNDATED_DAY
    for b, groups in batches.items():
        thread_id = f"b{b}-{groups[0].sid}"
        turns: list[Turn] = []
        for s in groups:
            day = s.date or day
            start = datetime.fromisoformat(day).replace(tzinfo=UTC)
            for m, turn_id in zip(s.messages, s.message_ids, strict=True):
                ref = f"turn:{turn_id}" if turn_id is not None else f"{thread_id}:{len(turns)}"
                ts = start + timedelta(seconds=len(turns))
                turns.append(Turn(m["role"], m["content"], ts, ref))
            thread_of_turn.update(dict.fromkeys(s.turn_ids, thread_id))
            bodies.append(group_write_body(identity, s, thread_id))
        threads.append(Thread(thread_id, f"Batch {b + 1}", tuple(turns)))
    item_id = item_id_of(chat)
    last_date = next((s.date for s in reversed(chat.sessions) if s.date), "")
    questions = tuple(
        AgentQuestion(
            qid=f"{item_id}-{q.ability}-{q.idx}",
            text=q.question,
            date=last_date,
            date_iso=last_date,
            qtype=q.ability,
            # A fact maps to its batch only, so a gold batch is as close as the extracted
            # side can point; the raw side reads the turns themselves.
            gold_sessions=frozenset(
                thread_of_turn[t] for t in q.source_turn_ids if t in thread_of_turn
            ),
            gold_refs=frozenset(f"turn:{t}" for t in q.source_turn_ids),
            abstention=q.ability == "abstention",
            payload={"question": q},
            judge_calls=len(q.rubric),  # the agent judge sends no order alignment
        )
        for q in chat.questions
    )
    return DatasetItem(item_id, item_id, tuple(bodies), tuple(threads), questions)


def _extraction_body_sha256() -> str:
    """The agent-mode body with its per-group parts blank: what the plan pins."""
    identity = {"org": "", "namespace": "", "agent": BEAM_WRITER, "user_id": "-"}
    template = group_write_body(identity, Session(sid="", date="", messages=[]), "")
    return hashlib.sha256(json.dumps(template, sort_keys=True).encode()).hexdigest()


@dataclass
class BeamAdapter:
    """BEAM's side of the agent study: one item per chat, each answer scored by BEAM's
    rubric judge. No judge calibration (its correction is defined for labels) and no
    full-history reference row."""

    chats: dict[str, Chat]  # item id -> chat
    scale: str
    command_args: str = ""
    harness: str = "beam"
    prefix: str = "beam"
    writer_agent: str = BEAM_WRITER
    ingest_sequential: bool = True
    gate_kind: str = "score"
    expectations: Mapping[str, str] = field(default_factory=lambda: dict(BEAM_EXPECTATIONS))
    title: str = field(init=False)
    margin_pp: float | None = field(init=False)

    def __post_init__(self) -> None:
        self.title = f"BEAM {self.scale}"
        self.margin_pp = BEAM_MARGIN_PP.get(self.scale)

    def items(self, ids: Iterable[str], org: str) -> dict[str, DatasetItem]:
        return {
            i: beam_agent_item(self.chats[i], org=org, writer=self.writer_agent)
            for i in ids
            if i in self.chats
        }

    def extraction_body_sha256(self) -> str:
        return _extraction_body_sha256()

    async def judge(
        self, client: httpx.AsyncClient, q: AgentQuestion, answer: str, model: str
    ) -> JudgeOut:
        """The rubric score. The order alignment is not sent: no row or report reads it.
        A judge that kept failing scores nothing, and its answered calls still count."""
        used = {"tin": 0, "tout": 0, "calls": 0}
        score: float | None = None
        error = ""
        try:
            score, _ = await score_answer(
                client, q.payload["question"], answer, model, usage=used, order_alignment=False
            )
        except (httpx.HTTPError, ValueError) as e:
            error = f"judge: {e}"
        usage = {"prompt_tokens": used["tin"], "completion_tokens": used["tout"]}
        return JudgeOut(None, score, error, usage)

    async def calibrate(
        self, client: httpx.AsyncClient, model: str, item_ids: Sequence[str]
    ) -> tuple[dict[str, Any] | None, float]:
        return None, 0.0  # never called: a score gate takes no calibration

    async def full_context_row(
        self, client: httpx.AsyncClient, item_id: str, model: str, sem: asyncio.Semaphore
    ) -> tuple[dict[str, Any], float]:
        raise NotImplementedError("BEAM has no full-history reference row")  # flag refused


def missing_keys(*models: str) -> list[str]:
    """The API keys the reader and judge models need that the environment lacks."""
    need = {"ANTHROPIC_API_KEY" if is_claude(m) else "OPENAI_API_KEY" for m in models}
    return sorted(k for k in need if not os.environ.get(k))


def _agent_refusals(a: argparse.Namespace) -> list[str]:
    lines = agent_flag_refusals(
        a, {"--reader-model": a.reader_model, "--judge-model": a.judge_model}
    )
    if a.full_context:
        lines.append("--full-context: BEAM has no full-history reference row; drop it")
    if a.ask_json:
        lines.append("--ask-json applies to --answerer loom-ask; drop it")
    if a.credit:
        lines.append(
            "--credit applies to --answerer reader and loom-ask; agent arms always send "
            "evaluation reads; drop it"
        )
    if a.dry and not a.scale:
        lines.append("--dry needs --scale (500K gates; 100K prints its interval as descriptive)")
    if a.dry and a.scale and a.scale not in BEAM_MARGIN_PP and a.gate_min_delta is not None:
        lines.append(f"--gate-min-delta: BEAM {a.scale} is descriptive, with no gate; drop it")
    return lines


def _planned_scale(a: argparse.Namespace) -> str:
    """The scale of the plan a paid run or a resume follows ("" when it cannot be read:
    the run then refuses with the plan's own reason)."""
    path = Path(a.resume) / "plan.json" if a.resume else Path(a.plan)
    try:
        return str(json.loads(path.read_text())["scale"])
    except (OSError, ValueError, KeyError, TypeError):
        return a.scale or ""


async def _run_agent(
    a: argparse.Namespace, *, transport: httpx.AsyncBaseTransport | None = None
) -> int:
    """`--answerer agent`: a dry run writes the plan; a paid run or a resume follows one."""
    lines = _agent_refusals(a)
    if lines:
        for line in lines:
            print(line)
        return 2
    a.concurrency = a.concurrency or AGENT_CONCURRENCY
    a.base_url = a.base_url or "http://localhost:7777"
    if a.dry and a.latency_tail is None:
        a.latency_tail = 0  # a tail chat ingests alone; a paid run takes the plan's
    a.ingest_concurrency = 1  # a chat's groups go in order
    scale = a.scale if a.dry else _planned_scale(a)
    if not a.out:
        a.out = f"/tmp/loom_beam_{scale}_{time.strftime('%Y%m%d_%H%M%S')}"
    data = f"--data-dir {shlex.quote(a.data_dir)}"
    if a.dry:
        chats = load_chats(Path(a.data_dir), scale, a.limit, _abilities(a))
        if not chats:
            print(
                f"no chats under {Path(a.data_dir) / scale} — use --fetch {scale}:1,2 or clone "
                "the BEAM repo"
            )
            return 2
        adapter = BeamAdapter({item_id_of(c): c for c in chats}, scale, command_args=data)
        items = list(adapter.items(list(adapter.chats), a.org or "dev").values())
        for it in items:
            print(
                f"{it.item_id}: {len(it.threads)} batches, {len(it.write_bodies):,} groups, "
                f"{it.chars:,} chars, {len(it.questions)} questions"
            )
        sizes = [len(it.write_bodies) for it in items]
        print(schedule_line("beam", adapter.title, sizes, a.concurrency))
        return dry_run(adapter, items, a, Path(a.out))
    chats = load_chats(Path(a.data_dir), scale, 0, ABILITIES) if scale else []
    adapter = BeamAdapter({item_id_of(c): c for c in chats}, scale, command_args=data)
    return await run_stage(adapter, a, adapter.items, transport=transport)


def _abilities(a: argparse.Namespace) -> tuple[str, ...]:
    if not a.abilities:
        return ABILITIES
    return tuple(x.strip() for x in a.abilities.split(",") if x.strip())


async def main_async(a: argparse.Namespace) -> int:
    data_dir = Path(a.data_dir)
    abilities = _abilities(a)
    unknown = [x for x in abilities if x not in ABILITIES]
    if unknown:
        print(f"unknown abilities: {unknown}; known: {', '.join(ABILITIES)}", file=sys.stderr)
        return 2
    if a.fetch:
        async with httpx.AsyncClient() as client:
            n = await fetch_chats(client, data_dir, a.fetch)
        print(f"fetched {n} files into {data_dir}")
    if a.answerer == "agent":
        return await _run_agent(a)
    a.scale = a.scale or "100K"
    a.org = a.org or "dev"
    a.reader_model = a.reader_model or _DEFAULT_READER
    a.judge_model = a.judge_model or _DEFAULT_JUDGE
    a.concurrency = a.concurrency or READER_CONCURRENCY
    async with httpx.AsyncClient() as client:
        chats = load_chats(data_dir, a.scale, a.limit, abilities)
        if not chats:
            print(
                f"no chats under {data_dir / a.scale} — use --fetch 100K:1,2 or clone the BEAM repo",
                file=sys.stderr,
            )
            return 2
        for c in chats:
            print(
                f"{c.name}: {len(c.sessions)} sessions, {c.chars:,} chars, {len(c.questions)} questions"
            )
        if a.dry:
            return 0
        missing = missing_keys(a.reader_model, a.judge_model)
        if missing:
            print(
                f"{' and '.join(missing)} required for the reader {a.reader_model} and the "
                f"judge {a.judge_model}",
                file=sys.stderr,
            )
            return 2
        if not a.base_url:
            print("--base-url is required (or --dry)", file=sys.stderr)
            return 2
        sem = asyncio.Semaphore(max(1, a.concurrency))

        async def post(path: str, body: dict[str, Any]) -> dict[str, Any]:
            return await _post(client, a.base_url + path, body, a.token)

        async with erase_on_exit(post, org=a.org, keep=a.keep_namespaces):
            outs = await asyncio.gather(*(run_chat(client, a, c, sem) for c in chats))
    results = [r for rs, _ in outs for r in rs]
    builds = [b for _, b in outs]
    summary = summarize(results)
    summary["build"] = {
        "chats": len(builds),
        "chars": sum(b["chars"] for b in builds),
        "memories_written": sum(b["written"] for b in builds),
        "tokens_in": sum(b["tin"] for b in builds),
        "calls": sum(b["calls"] for b in builds),
        "seconds": round(sum(b["seconds"] for b in builds), 1),
    }
    summary["config"] = {
        "scale": a.scale,
        "top_k": a.top_k,
        "search_mode": a.search_mode,
        "rerank": a.rerank,
        "answerer": a.answerer,
        "ask_json": a.ask_json,
        "reader_model": a.reader_model,
        "judge_model": a.judge_model,
        "credit": a.credit,
    }
    print_summary(summary)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(
            json.dumps({"summary": summary, "results": [r.__dict__ for r in results]}, indent=1)
        )
        print(f"wrote {a.out}")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument(
        "--data-dir",
        required=True,
        help="directory holding <scale>/<n>/chat.json (a BEAM checkout's chats/)",
    )
    ap.add_argument(
        "--fetch", default="", help="pull chats first, e.g. '100K:1,2,3' or '100K:1;500K:2'"
    )
    ap.add_argument(
        "--scale",
        default=None,
        help="100K | 500K | 1M | 10M (default 100K; --answerer agent --dry needs it, a paid "
        "agent run reads it from the plan)",
    )
    ap.add_argument("--limit", type=int, default=0, help="chats to run (0 = all present)")
    ap.add_argument("--abilities", default="", help="comma list; default all ten")
    # The retrieval flags of --answerer reader and loom-ask; the agent arms set their own.
    ap.add_argument("--top-k", type=int, default=15, help="reader and loom-ask: top_k")
    ap.add_argument("--search-mode", default="rrf", help="reader and loom-ask: search_mode")
    ap.add_argument("--rerank", default="builtin:openai", help="reader: memory.search rerank")
    ap.add_argument("--answerer", choices=["reader", "loom-ask", "agent"], default="reader")
    ap.add_argument(
        "--ask-json",
        default="",
        help='memory.ask overrides for --answerer loom-ask, e.g. \'{"depth": "raw"}\'',
    )
    ap.add_argument("--reader-model", default="", help=f"default {_DEFAULT_READER}")
    ap.add_argument("--judge-model", default="", help=f"default {_DEFAULT_JUDGE}")
    ap.add_argument(
        "--base-url",
        default=os.environ.get("LOOM_BASE_URL", ""),
        help="--answerer agent defaults to http://localhost:7777",
    )
    ap.add_argument("--token", default=os.environ.get("LOOM_API_KEY", ""))
    ap.add_argument(
        "--concurrency",
        type=int,
        default=None,
        help=f"chats at once (default {READER_CONCURRENCY}; --answerer agent {AGENT_CONCURRENCY})",
    )
    ap.add_argument(
        "--out",
        default="",
        help="the reader's JSON file; --answerer agent's run folder "
        "(default /tmp/loom_beam_<scale>_<time>)",
    )
    ap.add_argument(
        "--keep-namespaces",
        action="store_true",
        help="do not erase this run's beam-* namespaces when it ends",
    )
    ap.add_argument(
        "--credit",
        action="store_true",
        help="send the server's crediting defaults (search auto_touch, ask reinforce) "
        "instead of the evaluation-read fields",
    )
    # The agent answerer's plan holds --repeats and --gate-min-delta; None = not given.
    ap.add_argument("--seed", type=int, default=42, help="--answerer agent: the plan's item order")
    ap.add_argument("--repeats", type=int, default=None, help="--answerer agent (default 3)")
    ap.add_argument(
        "--gate-min-delta",
        type=float,
        default=None,
        help="--answerer agent: the gate margin in pp (default -5 at 500K; other scales "
        "are descriptive)",
    )
    ap.add_argument(
        "--gate-failure-limit",
        type=float,
        default=DEFAULT_FAILURE_LIMIT,
        help="--answerer agent: the share of broken questions (a broken chat breaks every "
        "question it holds) that withholds the comparison",
    )
    # --dry here also serves the reader: load and count, no network.
    add_agent_arguments(ap, stages=("beam",))
    a = ap.parse_args(argv)
    a.out_given = bool(a.out)
    return asyncio.run(main_async(a))


if __name__ == "__main__":
    sys.exit(main())
