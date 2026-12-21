"""`code.rename_plan`: the checks a call answers before any read, the plan at a stable
indexed head (built, or read from the per-commit cache), its page, and the trace row.

The plan is keyed by the target's qualified name, the new name, the digest of
`changed_paths` and the graph stamp, at the indexed head: the key and the commit fix the
plan, so a page of a cached plan is the page of the plan a build would make now. A build
whose stamp moved under it, or that met a degradation, is served and not kept."""

from __future__ import annotations

import hashlib
import re
import time
from collections.abc import Sequence
from dataclasses import replace
from functools import partial
from typing import Any

from server.code.api.models_rename import CodeRenamePlanInput, CodeRenamePlanOutput
from server.code.app.commit_cache import CommitCache
from server.code.app.common import (
    new_trace_run_id,
    require_code_intel,
    resolve_code_identity,
    schedule_code_trace,
)
from server.code.app.rename import reply as replies
from server.code.app.rename.build import Request, build, cheap_refusal, fold, resolve_target
from server.code.app.spans import current_stage_ms, start_stage_wall
from server.code.app.stable_head import at_stable_head, indexed_head, indexed_state
from server.code.domain.index.graph_stamp import graph_stamp
from server.code.domain.rename import assemble
from server.code.domain.rename.causes import DIFF_VERDICTS
from server.code.domain.rename.plan import Plan
from server.code.store.index import CodeRepo
from server.core.errors import ValidationError
from server.core.ttl_cache import TtlCache
from server.observability import degradations, invocation

_PLAN_L1: TtlCache[tuple[str, str, str, str], str] = TtlCache(
    900, name="code.commit.rename_plan", maxsize=256, weigh=len, maxweight=32 << 20
)
PLAN_CACHE = CommitCache("rename_plan", version=3, l1=_PLAN_L1)
_DRIVE = re.compile(r"[A-Za-z]:")

type _Planned = tuple[Plan, str, dict[str, bytes]]  # (plan, route, old contents by blob id)


def changed_paths(paths: Sequence[str]) -> frozenset[str]:
    """The checkout's changed paths, repository-relative with `/`; ValidationError naming
    the first entry that is not."""
    out: set[str] = set()
    for i, raw in enumerate(paths):
        path = raw.strip().replace("\\", "/")
        while path.startswith("./"):
            path = path[2:]
        if (
            not path
            or path.startswith("/")
            or _DRIVE.match(path)
            or "\0" in path
            or ".." in path.split("/")
        ):
            raise ValidationError(f"changed_paths[{i}]: must be repository-relative")
        out.add(path)
    return frozenset(out)


async def handle_code_rename_plan(input: CodeRenamePlanInput) -> CodeRenamePlanOutput:
    require_code_intel()
    started = time.monotonic()
    start_stage_wall()
    org, ns = resolve_code_identity(input.org, input.namespace)
    if not input.name.strip() and not input.symbol_id.strip():
        raise ValidationError("name or symbol_id is required")
    changed = changed_paths(input.changed_paths)
    if input.format == "patch" and invocation.declared("transport") == "mcp":
        raise ValidationError(
            "format=patch is served over HTTP and by the CLI; over MCP run patch_command"
        )
    repo = CodeRepo()
    req = Request(repo, org, ns, input.new_name, changed, started)
    head = await indexed_head(repo, org, ns)
    planned: _Planned = (assemble.refusal("no_index_head", "", None), "rename_plan_refused", {})
    if head:
        planned, _head, _kept = await at_stable_head(
            repo, org, ns, partial(_plan_at, req, input), what="planning the rename", head=head
        )
    plan, route, blobs = planned
    ask = replies.Ask(
        org=org,
        ns=ns,
        include_mentions=input.include_mentions,
        offset=input.offset,
        patch=input.format == "patch",
        trace_run_id=new_trace_run_id(),
    )
    page = await replies.reply(plan, ask, blobs)
    _trace(input, req, plan, route, page)
    return page.out


async def _plan_at(req: Request, input: CodeRenamePlanInput, head: str) -> _Planned:
    """The plan at `head`: a cheap refusal, the cached plan, or a build."""
    found = await resolve_target(req, name=input.name, symbol_id=input.symbol_id)
    if isinstance(found, Plan):  # ambiguous
        return replace(found, as_of=head), "rename_plan_refused", {}
    if cause := cheap_refusal(found):
        return assemble.refusal(cause, head, found.info), "rename_plan_refused", {}
    stamp = graph_stamp(await indexed_state(req.repo, req.org, req.ns))
    parts = {
        "target": fold(found.info.qualified_name),
        "new": req.new,
        # joined by NUL, which changed_paths refuses in a path: no two lists share a digest
        "changed": hashlib.sha256("\0".join(sorted(req.changed)).encode()).hexdigest()[:32],
        "stamp": stamp,
    }
    # The old contents a build in this call read, by blob id: its pages render from them.
    # A call that joined another's build has none and reads its page from the mirror.
    read: dict[str, bytes] = {}

    async def fill() -> dict[str, Any]:
        plan, sources = await build(req, found, head)
        read.update(sources)
        if graph_stamp(await indexed_state(req.repo, req.org, req.ns)) != stamp:
            degradations.unkeepable()  # served, not kept: the graph moved under the build
        return plan.to_payload()

    payload, built = await PLAN_CACHE.get_or_build(req.org, req.ns, parts, commit=head, build=fill)
    try:
        plan = Plan.from_payload(payload)
    except ValueError:
        # a stored plan this build cannot read: build it here; the stored entry stays
        plan, sources = await build(req, found, head)
        read.update(sources)
        built = True
    return plan, "rename_plan" if built else "rename_plan_cached", read


def _trace(
    input: CodeRenamePlanInput, req: Request, plan: Plan, route: str, page: replies.Page
) -> None:
    t = plan.target
    abstain = plan.verdict not in DIFF_VERDICTS
    old = t.old_name if t else (input.symbol_id.strip() or input.name.strip())
    schedule_code_trace(
        org=req.org,
        ns=req.ns,
        op="code.rename_plan",
        query=f"{old} -> {req.new}",
        route=route,
        returned_ids=[t.symbol_id] if t else [],
        returned_paths=page.paths,
        returned_scores=[],
        top_k=len(page.paths),
        tokens_returned=page.tokens,
        abstain=abstain,
        retrieval_risk="abstain" if abstain else "low",
        embedding_model="",
        started_monotonic=req.started,
        trace_run_id=page.out.trace_run_id,
        consumer=input.consumer,
        agent=input.agent,
        user_id=input.user_id,
        verdict=plan.verdict,
        reason=",".join(page.out.causes),
        args={
            "new_name": req.new,
            "include_mentions": input.include_mentions,
            "changed_paths": len(req.changed),
            "offset": input.offset,
        },
        stage_ms=current_stage_ms(),
    )
