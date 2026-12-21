"""code.diagram: one Mermaid flowchart of the index, kept per indexed commit and graph
stamp, so a second identical call at the same index state does no graph work.

A miss builds the kind's graph at a stable head (`at_stable_head`), fits the reply to
the size every MCP client takes inline (`fit_to_reply`), checks the text against the
builder's own grammar, and stores the reply only when nothing degraded the build, or the
resolution of a change's source before it, and the graph stamp did not move during it. A
service diagram spans a repository group's members, so it is kept in this process alone,
keyed by every member's graph stamp. A change drawn from a raw diff is the caller's
session content: it is kept in this process alone, under the caller (`DIFF_CACHE`).
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import time
from typing import Any

from pydantic import ValidationError as PydanticValidationError

from server.code.api.models_diagram import CodeDiagramInput, CodeDiagramOutput, DiagramNode
from server.code.app import groups
from server.code.app.common import (
    answer_args,
    new_trace_run_id,
    require_code_intel,
    resolve_code_identity,
    schedule_code_trace,
)
from server.code.app.diagram import service
from server.code.app.diagram.cache import DIAGRAM_CACHE, DIFF_CACHE, SERVICE_CACHE
from server.code.app.diagram.calls import build_calls
from server.code.app.diagram.change import build_change, change_source
from server.code.app.diagram.module import build_module
from server.code.app.spans import (
    code_span,
    current_stage_ms,
    set_code_span_attributes,
    start_stage_wall,
)
from server.code.app.stable_head import at_stable_head, indexed_state
from server.code.domain.diagram import (
    CALLS_DEPTH,
    CALLS_DEPTH_TOP,
    MODULE_DEPTH,
    DiagramGraph,
    summary_for,
    trim,
)
from server.code.domain.dir_scope import normalize_prefix
from server.code.domain.index.graph_stamp import graph_stamp
from server.code.domain.index.repos import repo_for_namespace
from server.code.domain.mermaid import (
    TEXT_BUDGET,
    check_flowchart,
    decode_label,
    escape_label,
    node_ids,
    render_flowchart,
)
from server.code.domain.units import estimate_tokens, reply_chars, reply_max_chars, utf16_len
from server.code.store.index import CodeRepo
from server.core.errors import LoomServerError, NotFoundError, ValidationError
from server.memory.app.provenance import label_actor
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape

logger = logging.getLogger(__name__)

# not a setting: each fit round keeps at most this share of each list, so the loop ends.
FIT_MARGIN = 0.9
# The fit measures the reply as `_served` sends it: with a trace_run_id as long as the one
# `new_trace_run_id` gives (a uuid4 hex), and `cached` false, the longer of its values.
SERVED_TRACE_RUN_ID = "0" * 32


async def handle_code_diagram(input: CodeDiagramInput) -> CodeDiagramOutput:
    require_code_intel()
    started = time.monotonic()
    start_stage_wall()
    org, ns = resolve_code_identity(input.org, input.namespace)
    args = normalized_args(input, org, ns)
    note_budget_shape("change" if input.kind == "change" else "")
    if input.kind == "service":
        return await _service(input, org, ns, args, started=started)
    repo = CodeRepo()
    state = await indexed_state(repo, org, ns)
    head = str((state.get("git_head") or {}).get("value") or "")
    if not head:
        raise NotFoundError(f"namespace {ns!r} has no indexed commit; code.index_status says why")
    source, source_kept = None, True
    if input.kind == "change":
        # a source named while a read degraded (a mirror lookup that failed may name a
        # merged PR as an open one) is drawn and not kept
        with degradations.unit():
            source = await change_source(repo, org, ns, input)
            source_kept = degradations.keepable()
    parts = {**args, **(source.cache_parts if source else {})}
    parts |= {"max_nodes": input.max_nodes, "max_edges": input.max_edges}
    parts["stamp"] = graph_stamp(state)
    # the caller's own diff is kept under the caller, in this process only
    private = None
    if source is not None and not source.pr_number:
        private = (org, ns, label_actor(), DIAGRAM_CACHE.key(parts), head)
    if (out := await _cached(org, ns, parts, head, private)) is not None:
        return _served(input, org, ns, args, out, cached=True, started=started)

    async def build(at: str) -> tuple[DiagramGraph, str]:
        if source is not None:
            graph = await build_change(repo, org, ns, input, source, head=at)
        elif input.kind == "module":
            graph = await build_module(
                repo, org, ns, args, max_nodes=input.max_nodes, max_edges=input.max_edges
            )
        else:
            graph = await build_calls(repo, org, ns, args, input=input)
        return graph, graph_stamp(await indexed_state(repo, org, ns))

    (graph, stamp), at, keepable = await at_stable_head(
        repo, org, ns, build, what="drawing", head=head
    )
    out = await _drawn(
        graph, input.kind, as_of=at, comment=f"code.diagram {input.kind} at {at[:7]}"
    )
    if keepable and source_kept and stamp == parts["stamp"]:
        if private is None:
            payload = out.model_dump(exclude={"cached", "trace_run_id"})
            await DIAGRAM_CACHE.put(org, ns, parts, commit=at, payload=payload)
        else:
            DIFF_CACHE.put(private, out)
    return _served(input, org, ns, args, out, cached=False, started=started)


async def _cached(
    org: str,
    ns: str,
    parts: dict[str, Any],
    head: str,
    private: tuple[str, str, str, str, str] | None,
) -> CodeDiagramOutput | None:
    """The reply kept for `parts` at `head`: in the shared per-commit cache, or under the
    caller in this process (`private`); None on a miss or a reply this build cannot read."""
    if private is None:
        hit = await DIAGRAM_CACHE.get(org, ns, parts, commit=head)
        return None if hit is None else _validated(hit)
    return DIFF_CACHE.get(private)


async def _service(
    input: CodeDiagramInput, org: str, ns: str, args: dict[str, Any], *, started: float
) -> CodeDiagramOutput:
    """The service diagram of `args["repo_group"]`: the group authorized on every call,
    before its cache is read, the member `groups.lead_of` picks highlighted, and the
    reply kept only when nothing degraded the build and no member's graph stamp moved
    during it."""
    group = str(args["repo_group"])
    members = await groups.authorize(org, group, op="code.diagram")
    lead = groups.lead_of(org, group, members, input.named_namespace, op="code.diagram")
    repo = CodeRepo()
    stamps = await service.member_stamps(repo, org, members)
    key = (org, group, lead, tuple(sorted(stamps.items())), input.max_nodes, input.max_edges)
    if (hit := SERVICE_CACHE.get(key)) is not None:
        return _served(input, org, ns, args, hit, cached=True, started=started)
    with degradations.unit():
        graph = await service.build_service(
            org,
            members,
            group=group,
            lead=lead,
            max_nodes=input.max_nodes,
            max_edges=input.max_edges,
        )
        keepable = degradations.keepable()
    as_of = service.members_as_of(stamps)
    out = await _drawn(graph, "service", as_of=as_of, comment=f"code.diagram service of {group}")
    if keepable and await service.member_stamps(repo, org, members) == stamps:
        SERVICE_CACHE.put(key, out)
    return _served(input, org, ns, args, out, cached=False, started=started)


async def _drawn(graph: DiagramGraph, kind: str, *, as_of: str, comment: str) -> CodeDiagramOutput:
    """The reply for `graph`, fitted to its size bounds and checked against the builder's
    own grammar."""
    with code_span("diagram.render"):
        out = await asyncio.to_thread(fit_to_reply, graph, as_of=as_of, comment=comment)
    if problems := check_flowchart(out.mermaid):  # a builder bug: never send text outside it
        logger.error("code.diagram %s failed its grammar check: %s", kind, problems[:5])
        raise LoomServerError("diagram failed its grammar check; reported")
    return out


def normalized_args(input: CodeDiagramInput, org: str, ns: str) -> dict[str, Any]:
    """The arguments the kind reads, with their defaults, so two requests that differ
    only in what the kind ignores share a cache entry; a request missing what its kind
    needs is refused here, after the namespace gate."""
    group = input.repo_group.strip()
    if input.kind == "service":
        if not group:
            raise ValidationError("service needs repo_group")
        return {"kind": "service", "repo_group": group}
    if group:
        raise ValidationError("repo_group applies to kind service")
    if input.kind == "module":
        prefix = normalize_prefix(input.prefix)
        if prefix is None:
            raise ValidationError(f"prefix {input.prefix!r} is not a repository-relative path")
        return {
            "kind": "module",
            "prefix": prefix,
            "depth": input.depth or MODULE_DEPTH,
            "indexed": _indexed(org, ns),
        }
    if input.kind == "change":
        if bool(input.pr_number) == bool(input.diff.strip()):
            raise ValidationError(
                "change takes pr_number or diff, not both"
                if input.pr_number
                else "change needs pr_number or diff"
            )
        named = (
            {"pr_number": input.pr_number}
            if input.pr_number
            else {"diff_sha256": hashlib.sha256(input.diff.encode()).hexdigest()}
        )
        return {"kind": "change", **named, "indexed": _indexed(org, ns)}
    if not (input.symbol_id or input.name):
        raise ValidationError("calls needs name or symbol_id")
    if (input.depth or CALLS_DEPTH) > CALLS_DEPTH_TOP:
        raise ValidationError(f"calls depth is 1 to {CALLS_DEPTH_TOP}")
    subject = {"symbol_id": input.symbol_id} if input.symbol_id else {"name": input.name}
    return {
        "kind": "calls",
        **subject,
        "depth": input.depth or CALLS_DEPTH,
        "direction": input.direction,
    }


def _indexed(org: str, ns: str) -> list[str]:
    """The repository entry's indexed path prefixes, which the module and change kinds read
    the files within: a change of them is another cache key."""
    cfg = repo_for_namespace(org, ns)
    return list(cfg.path_prefixes) if cfg is not None else []


def fit_to_reply(graph: DiagramGraph, *, as_of: str, comment: str) -> CodeDiagramOutput:
    """The reply for `graph`, its whole payload as `_served` sends it at most the reply's
    character budget (`units.reply_max_chars`) as the transport writes it, and its text at
    most TEXT_BUDGET UTF-16 units. Each round keeps the share of nodes and edges the
    measured overshoot allows, less FIT_MARGIN, and at least one fewer of a list that is not
    empty, so the loop ends by the `more` node alone at the latest, whose reply fits by
    construction."""
    max_chars = reply_max_chars()
    while True:
        out = _output(graph, as_of=as_of, comment=comment)
        served = out.model_dump() | {"trace_run_id": SERVED_TRACE_RUN_ID}
        size, units = reply_chars(served), utf16_len(out.mermaid)
        if size <= max_chars and units <= TEXT_BUDGET:
            return out
        n, e = len(graph.nodes), len(graph.edges)
        if not n and not e:  # unreachable while the floor's parts keep their caps
            logger.error("code.diagram floor reply over the cap: %d chars, %d units", size, units)
            return out
        share = FIT_MARGIN * min(max_chars / size, TEXT_BUDGET / units)
        graph = trim(
            graph,
            keep_nodes=min(n - 1, math.floor(n * share)) if n else 0,
            keep_edges=min(e - 1, math.floor(e * share)) if e else 0,
        )


def _output(graph: DiagramGraph, *, as_of: str, comment: str) -> CodeDiagramOutput:
    nodes = graph.mermaid_nodes()
    text = render_flowchart(
        nodes, graph.edges, direction=graph.direction, subgraphs=graph.subgraphs, comment=comment
    )
    ids, _ = node_ids(nodes, graph.subgraphs)
    index = [
        DiagramNode(
            id=ids[n.key],
            label=decode_label(escape_label(n.label)),
            path=n.path,
            line=n.line,
            symbol_id=graph.symbol_ids.get(n.key, ""),
            touched=n.cls == "touched",
        )
        for n in sorted(nodes, key=lambda n: int(ids[n.key][1:]))
    ]
    return CodeDiagramOutput(
        summary=summary_for(graph),
        as_of=as_of,
        tier=graph.tier,
        epistemic=graph.epistemic,
        causes=graph.causes,
        mermaid=text,
        nodes=len(graph.nodes),
        edges=len(graph.edges),
        truncated=graph.truncated,
        omitted_nodes=graph.omitted_nodes,
        omitted_edges=graph.omitted_edges,
        node_index=index,
        unplaced=graph.unplaced,
    )


def _validated(hit: dict[str, Any]) -> CodeDiagramOutput | None:
    """A stored reply, or None for one this build cannot read (drawn again)."""
    try:
        return CodeDiagramOutput.model_validate(hit)
    except PydanticValidationError as e:
        logger.warning("code.diagram: a cached reply does not validate, drawing again: %s", e)
        return None


def _served(
    input: CodeDiagramInput,
    org: str,
    ns: str,
    args: dict[str, Any],
    out: CodeDiagramOutput,
    *,
    cached: bool,
    started: float,
) -> CodeDiagramOutput:
    """`out` with its trace row and span, hit or built."""
    route = f"diagram_{input.kind}"
    empty = out.nodes == 0
    risk = "abstain" if empty else ("medium" if out.tier in ("treesitter", "mixed") else "low")
    trace_run_id = new_trace_run_id()
    schedule_code_trace(
        org=org,
        ns=ns,
        op="code.diagram",
        query=_query(args),
        route=route,
        returned_ids=[n.symbol_id for n in out.node_index if n.symbol_id],
        returned_paths=list(dict.fromkeys(n.path for n in out.node_index if n.path)),
        returned_scores=[],
        top_k=input.max_nodes,
        tokens_returned=estimate_tokens(out.mermaid),
        abstain=empty,
        retrieval_risk=risk,
        embedding_model="",
        started_monotonic=started,
        trace_run_id=trace_run_id,
        consumer=input.consumer,
        agent=input.agent,
        user_id=input.user_id,
        reason=",".join(out.causes) if empty else "",
        args=answer_args(
            input,
            "kind",
            "max_nodes",
            "max_edges",
            "repo_group",
            depth=args.get("depth"),
            direction=args.get("direction"),
            pr_number=input.pr_number or None,
            diff_bytes=len(input.diff) or None,
            cached=cached,
        ),
        stage_ms=current_stage_ms(),
    )
    set_code_span_attributes(
        route=route,
        kind=input.kind,
        source="cache" if cached else "built",
        results=out.nodes,
        edges=out.edges,
        depth=args.get("depth"),
        truncated=out.truncated,
        tier=out.tier,
        abstain=empty,
        retrieval_risk=risk,
        consumer=input.consumer,
    )
    return out.model_copy(update={"cached": cached, "trace_run_id": trace_run_id})


def _query(args: dict[str, Any]) -> str:
    """The trace row's query: the prefix, the subject, the group, the PR, or `diff` (never
    its text)."""
    if args["kind"] == "change":
        return f"pr {args['pr_number']}" if "pr_number" in args else "diff"
    return str(
        args.get("prefix")
        or args.get("symbol_id")
        or args.get("name")
        or args.get("repo_group")
        or "/"
    )
