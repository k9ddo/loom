"""Argument defaults that apply only when a model calls an op over MCP,
the options `loom_search` clamps instead of refusing, and the built-in Read tool's
words a `code.read` call is read in.

HTTP callers keep an op's own defaults: the SDK's capability discovery reads
`ops` / `request_fields` from `code.index_status`, the plugins' session start
reads it, and outside consumers may read its `state`. A model asking "is the
index fresh?" needs none of that. The full answer runs to 15–30k tokens on
a large repository, where the brief one carries the
watermarks, lags and tiers. So over MCP the op defaults to `brief: true`,
and a model that wants the rest passes `brief: false`.

`code.search` runs with the same body mode and token budget over MCP and HTTP:
automatic bodies by default, with no token cap unless configured or supplied by the caller.
The reply is then shaped as places unless the call asks for source
(`server.transport.code_lean`); the bodies the op read supply the matching lines, so
for that reply the op runs without a budget and the call's bounds the places
(`server.transport.mcp_call._validated_input`).

`code.symbol` over MCP leaves out each definition's `recent_prs` rows (about a third of
a definition's tokens): they serve a review, not a where/how lookup, and a model that
wants them passes `include_history`. The `lead` block still names the definition's
changing PRs, at most three with their titles and merge dates. The lessons stay: up to
three complete memories linked to that symbol within `code_result_lessons_tokens`
(unlimited by default). `code.search`, `code.callers`, `code.callees`, `code.impact`,
`code.outline` and a task's `code.context_pack` carry
the memories of their top files (`server.code.app.result_lessons`): as many as fit in
`code_result_lessons_tokens` (unlimited by default), each whole or left out.
Coding connections also default to indexed tests with source excerpts at the definition.

`code.grep` over MCP answers ten matches a page (each with its enclosing
function), the cursor for the rest: in paired runs an agent's grep through the
index cost about three times the shell grep it stood in for.
Coding connections give distinct literal patterns a first-page slot and ask for related
source on a call expression miss or a call prefix. An excerpt can use its line budget
for a complete short declaration when the indexed source covers it.
"""

from __future__ import annotations

from typing import Any

from server.code.api.models_symbol import EDIT_TEST_CONTEXT_LINES
from server.core.read_envelope import Applied
from server.operations.toolsets import resolve_toolset, toolset_parts

MCP_DEFAULT_ARGUMENTS: dict[str, dict[str, Any]] = {
    "code.index_status": {"brief": True},
    "code.symbol": {"include_history": False},
    "code.grep": {"limit": 10},
}

_CODING_ARGUMENT_DEFAULTS: dict[str, dict[str, Any]] = {
    "code.symbol": {
        "test_examples_only": True,
        "example_context_lines": EDIT_TEST_CONTEXT_LINES,
    },
    "code.grep": {
        "prioritize_patterns": True,
        "related_on_miss": True,
        "related_on_prefix": True,
        "include_dependencies": True,
        "prefer_complete_context": True,
    },
}


def mcp_argument_defaults(op_name: str, toolset: str | None = None) -> dict[str, Any]:
    defaults = MCP_DEFAULT_ARGUMENTS.get(op_name, {})
    coding_defaults = _CODING_ARGUMENT_DEFAULTS.get(op_name)
    if coding_defaults:
        from server.settings import settings

        if "coding" in toolset_parts(resolve_toolset(toolset, settings.mcp_toolset)):
            return {**defaults, **coding_defaults}
    return defaults


def mcp_default_arguments(op_name: str, arguments: Any, *, toolset: str | None = None) -> Any:
    """`arguments` with the op's MCP defaults filled in where the caller gave
    none; anything that is not a dict is returned untouched for the
    validator to reject."""
    defaults = mcp_argument_defaults(op_name, toolset)
    if not defaults or not isinstance(arguments, dict):
        return arguments
    return {**defaults, **arguments}


# The lines the built-in Read tool reads when its call names no `limit`.
READ_TOOL_LINES = 2000


def coerce_read_arguments(arguments: dict[str, Any]) -> None:
    """A `code.read` call in the built-in Read tool's words rewritten in place as the
    range it names: `path` with `offset`, the first line (default 1), and `limit`, the
    line count (default `READ_TOOL_LINES`). Agents carry that spelling over, and the op
    would refuse the call. A range past the file's end reads to the end, marked
    `partial` as any such range is. A call that names a range of its own (`start_line`,
    `end_line`, `ranges` or `prefix`), or an `offset` or `limit` that is not a
    non-negative whole number, is left for the op to read or refuse."""
    if (
        not arguments.get("path")
        or arguments.get("ranges")
        or any(arguments.get(k) is not None for k in ("start_line", "end_line", "prefix"))
    ):
        return
    offset = _whole_number(arguments.get("offset", 1))
    limit = _whole_number(arguments.get("limit", READ_TOOL_LINES))
    if offset is None or limit is None or limit < 1:
        return
    start = max(offset, 1)
    arguments.pop("offset", None)
    arguments.pop("limit", None)
    arguments["start_line"] = start
    arguments["end_line"] = min(start + limit - 1, _LAST_LINE)


# The op's highest line number.
_LAST_LINE = 2**32 - 1


def _whole_number(value: Any) -> int | None:
    """`value` as an int when it is a non-negative one or up to ten decimal digits,
    else None. Ten digits hold every line number, and `int()` refuses a string past
    4,300."""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 10:
        return int(value)
    return None


def coerce_search_arguments(arguments: dict[str, Any]) -> list[Applied]:
    """`loom_search`'s options clamped in place to values `search.query`
    accepts, where HTTP would refuse them: a `top_k` past `search_top_k_max`
    reads the setting and one below 1 reads 1, an unknown `recipe` the
    server's default, an unknown `bodies` an excerpt, any scope but `this` the
    fan-out, a `tags` that is not a list none, a `page` handle trimmed to its
    bound, and a blank `contains` none. Bodies default to a 200-character
    excerpt over MCP, a decision or constraint as stored (`memory.get` returns
    a full body on demand). The `top_k` clamp is returned, for the reply's
    `applied`."""
    from typing import get_args

    from server.memory.api.models_loom_search import SearchInput
    from server.settings import settings

    fields = SearchInput.model_fields
    applied: list[Applied] = []
    cap = settings.search_top_k_max
    try:
        sent = int(arguments.get("top_k", 5))
    except (TypeError, ValueError):
        sent = 5
    top_k = max(1, min(cap, sent))
    if sent > cap:
        applied.append(
            Applied(field="top_k", requested=sent, served=top_k, setting="search_top_k_max")
        )
    elif sent < 1:
        applied.append(Applied(field="top_k", requested=sent, served=top_k))
    arguments["top_k"] = top_k
    # A search at another time reads one namespace: with a time field an unset scope is
    # `this`, and a scope the caller named is kept for the op to refuse.
    timed = arguments.get("known_as_of") is not None or arguments.get("as_of") is not None
    unset = "this" if timed else "all_mine"
    arguments["namespace_scope"] = (
        "this" if arguments.get("namespace_scope", unset) == "this" else "all_mine"
    )
    raw_tags = arguments.get("tags") or []
    arguments["tags"] = [str(t) for t in raw_tags if t] if isinstance(raw_tags, list) else []
    recipe = str(arguments.get("recipe") or "")
    arguments["recipe"] = recipe if recipe in get_args(fields["recipe"].annotation) else ""
    bodies = str(arguments.get("bodies") or "excerpt")
    arguments["bodies"] = bodies if bodies in get_args(fields["bodies"].annotation) else "excerpt"
    arguments["explain"] = bool(arguments.get("explain") or False)
    arguments["page"] = str(arguments.get("page") or "").strip()[:120]
    if not str(arguments.get("contains") or "").strip():
        arguments.pop("contains", None)
    return applied
