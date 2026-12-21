"""code.diagram: one Mermaid flowchart drawn from index rows."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.code.api.models_common import _NamedNamespace
from server.core.content_tag import CONTENT
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars


class CodeDiagramInput(_NamedNamespace, ReplyChars, PerItemInput):
    """One Mermaid flowchart drawn from index rows."""

    kind: Literal["module", "calls", "service", "change"] = Field(
        description="module: directories and their calls; calls: a symbol's callers and "
        "callees; service: a group's repositories and contracts; change: what a PR or diff "
        "touches."
    )
    prefix: str = Field(
        "",
        max_length=1024,
        description="module: the directory prefix to draw; '' (default) is the repository root.",
    )
    depth: int | None = Field(
        None,
        ge=1,
        le=4,
        description="module: directory levels (default 2, at most 4); calls: hops (default "
        "1, at most 3).",
    )
    name: str = Field(
        "",
        max_length=1024,
        description="calls: the symbol as a name, path:symbol or path:line, as code.symbol "
        "takes it.",
    )
    symbol_id: str = Field(
        "", max_length=512, description="calls: an index symbol id; wins over `name`."
    )
    direction: Literal["callers", "callees", "both"] = Field(
        "both", description="calls: which side of the symbol to walk (default both)."
    )
    repo_group: str = Field(
        "",
        max_length=63,
        description="service: the repository group to draw (code.repo_group.list names them); "
        "a namespace the request names must be one of its members, and is highlighted.",
    )
    pr_number: int = Field(
        0,
        ge=0,
        description="change: a pull request merged inside the indexed commit, or an open one "
        "whose head the mirror holds.",
    )
    diff: str = Field(
        "",
        max_length=200_000,
        description="change: a unified diff against the indexed commit, as code.impact takes it.",
    )
    max_nodes: int = Field(
        60,
        ge=5,
        le=200,
        description="The most nodes drawn (default 60); the rest fold into one 'N more not "
        "shown' node.",
    )
    max_edges: int = Field(120, ge=5, le=400, description="The most edges drawn (default 120).")


class DiagramNode(BaseModel):
    # The node's Mermaid id (`n1`...), as `mermaid` writes it.
    id: str
    # The label the diagram shows, unescaped.
    label: Annotated[str, CONTENT]
    # A symbol's file, a directory (ending in '/', '' for the repository root), or '' for
    # a symbol outside the index or a repository.
    path: Annotated[str, CONTENT] = ""
    # A symbol's first line; 0 for a directory or a repository.
    line: int = 0
    symbol_id: str = ""
    # The symbol the diagram is of, one the change touched, or the member the request
    # named in a service diagram.
    touched: bool = False


class CodeDiagramOutput(BaseModel):
    # One line: what was drawn, what was cut and, when something was, how to narrow.
    summary: str
    # The indexed commit the diagram was drawn at; for service, every member's, as
    # `<namespace>@<first 12 hex>`, or `<namespace>@unindexed` for a member with no
    # indexed commit, sorted by namespace and joined by ", ".
    as_of: str
    # scip when every edge is compiler-resolved, treesitter when none is, mixed, contract
    # for service, or '' without edges.
    tier: str
    # exact or lower_bound: whether the diagram may miss nodes or edges.
    epistemic: str
    # Why it may: truncated and the coverage causes of code.callers; calls_only,
    # module_edges_skipped, module_edges_capped (module); contract_match,
    # deployment_unknown (service); touched_symbols_capped, drifted_since_merge, diff_cut
    # (change). A change also carries code.impact's causes for the lines it did not place.
    causes: list[str] = []
    # The flowchart; paste it unchanged into a code block whose language is mermaid.
    mermaid: Annotated[str, CONTENT]
    # The nodes drawn, the `more` node aside.
    nodes: int
    # The edges drawn.
    edges: int
    # Something was cut: nodes folded into the `more` node or edges not drawn.
    truncated: bool
    # The nodes the `more` node stands for.
    omitted_nodes: int = 0
    # The edges read but not drawn: past the cap, or with an end not drawn.
    omitted_edges: int = 0
    # One row per node in id order, the `more` node included.
    node_index: list[DiagramNode] = []
    # change: "path:line" of each run of changed lines no touched symbol holds, at its
    # first old line, or its first new line if it only adds lines (a merged PR's diff runs
    # from the merge to its parent); at most 50 entries and 6,000 characters. A merged
    # PR's files changed since the merge follow them, at a line of the merge. In a PR's
    # file read on its new side, a function whose name the file holds a different number
    # of times on each side (an overload or a property setter added or removed) holds none
    # of the lines added in it, so a run there is listed even when the function is touched.
    unplaced: Annotated[list[str], CONTENT] = []
    # Served from the per-commit cache; for service, and for change from a diff, from this
    # replica's own cache.
    cached: bool = False
    # Id of this call's trace row; pass it to `code.outcome`.
    trace_run_id: str = ""
