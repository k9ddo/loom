"""One private draft from a current gap's currently eligible normalized questions, and
the check that says whether a gap may still be drafted from: `knowledge.gaps.draft` and
the curator's question walk both decide it through `eligibility`."""

import time
from collections.abc import Sequence
from dataclasses import dataclass

from fastapi import HTTPException

from server.core.datetimes import as_aware_utc
from server.core.errors import LLMDisabledError
from server.knowledge.api.models_gaps import KnowledgeGapsDraftInput, KnowledgeGapsDraftOutput
from server.knowledge.app import gaps
from server.knowledge.store import gaps as repo
from server.memory.app.definition_drafts import draft
from server.observability import capture_consent
from server.settings import settings

# Why nothing may be drafted from a gap: an erasure may have deleted a question it
# groups, or any other rule no longer holds.
ERASURE = "erasure"
INELIGIBLE = "gap_ineligible"
# Enough people asked a question of the gap, and too few of them through a search
# recorded under the mirror rule: what a caller that counts marked askers alone is told.
OLDER_MISSES = "older_misses"


@dataclass(frozen=True, slots=True)
class BuiltGap:
    """One gap of a namespace's latest build."""

    gap_id: str
    head: str
    samples: tuple[str, ...]


async def validity(org: str, namespace: str, since_s: int, minimum: int) -> str:
    """Why nothing may be drafted from the namespace's gaps, '' when a draft may be:
    gaps are on, the asker floor is still `minimum`, the namespace's capture level is
    not `off`, and no erasure that may have deleted a question was unfinished at
    `since_s` or has finished since (`gaps.erasure_since`, which counts an unreadable
    ledger as one). A consent that cannot be read raises."""
    if not settings.knowledge_gaps_enabled or minimum != settings.knowledge_gaps_min_askers:
        return INELIGIBLE
    if await capture_consent.level_uncached(org, namespace) == "off":
        return INELIGIBLE
    if await gaps.erasure_since(org, namespace, since_s, None):
        return ERASURE
    return ""


async def eligibility(
    org: str, namespace: str, gap_id: str, since_s: int, minimum: int, *, marked_only: bool = False
) -> tuple[str, list[str]]:
    """Whether a draft may rest on the gap, and on which of its questions: '' with the
    normalized questions of the gap that `minimum` distinct people still asked, counted
    again from the stored misses, or why not with none. A gap that left the latest
    build, or whose every question fell under the floor, is `INELIGIBLE`.

    With `marked_only`, a person counts only through a miss recorded under the mirror
    rule (`RECORDED_RULE_MIRROR`), which is how the curator counts in a namespace with a
    mirrored source. A gap that reaches the floor only with its other misses is
    `OLDER_MISSES`: one unmarked miss never helps a question reach the floor, and never
    holds back one that enough marked askers support."""
    code = await validity(org, namespace, since_s, minimum)
    if code:
        return code, []
    row = await repo.gap_for_draft(org, namespace, gap_id)
    counted = (
        await repo.draft_queries(org, namespace, [row["head"], *row["samples"]], minimum)
        if row
        else []
    )
    if not marked_only:
        queries = [query for query, _, _ in counted]
        return ("" if queries else INELIGIBLE), queries
    # At most a gap's head and samples: the statement counted, this picks.
    queries = [query for query, _, marked in counted if marked >= minimum]
    if queries:
        return "", queries
    return (OLDER_MISSES if counted else INELIGIBLE), []


async def kept_questions(org: str, namespace: str, gap_ids: Sequence[str]) -> dict[str, str]:
    """The question of each of `gap_ids` that `knowledge.gaps.list` shows this request
    now: a gap of the namespace's latest finished build, while gaps are on, every
    replica erases them and the request may keep query text (`gaps.listed`). A gap that
    left the build is absent, and so is every gap while the list shows none."""
    wanted = sorted({gap_id for gap_id in gap_ids if gap_id})
    if not wanted or not gaps.listed():
        return {}
    return await repo.gap_heads(org, namespace, wanted)


async def most_asked(org: str, namespace: str, limit: int) -> tuple[int, list[BuiltGap]]:
    """The namespace's latest finished build: the epoch second it was built at and its
    `limit` most asked gaps, most askers first. `(0, [])` for a namespace with no
    build."""
    rows = await repo.latest_gaps(org, namespace, limit=limit)
    marker = next((r for r in rows if not r["gap_id"]), None)
    built_at = as_aware_utc(marker["built_at"]) if marker else None
    if built_at is None:
        return 0, []
    built = [
        BuiltGap(str(r["gap_id"]), str(r["head"]), tuple(str(s) for s in r["samples"]))
        for r in rows
        if r["gap_id"]
    ]
    return int(built_at.timestamp()), built


async def handle_gap_draft(input: KnowledgeGapsDraftInput) -> KnowledgeGapsDraftOutput:
    if settings.llm_disabled():
        # The server's LLM writes the draft: refused before the gap is read.
        raise LLMDisabledError(
            "knowledge.gaps.draft is written by the server's LLM, and LOOM_LLM_PROVIDER=none "
            "runs no server-side LLM job"
        )
    started = int(time.time())
    minimum = settings.knowledge_gaps_min_askers

    async def valid() -> bool:
        return not await validity(input.org, input.namespace, started, minimum)

    _, queries = await eligibility(input.org, input.namespace, input.gap_id, started, minimum)
    if not queries:
        raise HTTPException(status_code=404, detail={"code": "RESOURCE_NOT_FOUND"})
    cid = await draft(
        input.org,
        input.namespace,
        kind="knowledge_gap",
        resource_id=input.gap_id,
        evidence={"queries": queries},
        rests_on={"gap_id": input.gap_id},
        supporters=minimum,
        still_valid=valid,
    )
    return KnowledgeGapsDraftOutput(candidate_id=cid)
