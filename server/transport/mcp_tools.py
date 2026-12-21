"""MCP transport — tool descriptors, the `loom_search` rendering, naming ops
for a listing and the per-call ledger rows.

Builds the `tools/list` descriptors (registry-derived + synthetic), renders
the `search.query` op's result as the `loom_search` tool answers it (a text
summary plus the lean sections), names ops in other text as a listing does
(`name_ops_for_toolset`, `mentor_namer`, `hint_naming`), and writes a call's
ledger row (`_emit_mcp_event`). Never imports ``mcp_call`` or ``server.transport.mcp``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterator, Mapping, Sequence, Set
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, get_args

from server.code.domain.scope import current_code_scope
from server.code.domain.units import LARGE_REPLY_TOOLS, result_size_hint_chars
from server.core.datetimes import utc_now as _now
from server.core.read_envelope import SERVED_STATES, UNREAD_REASONS, CoverageView
from server.core.ttl_cache import RECENT_USE_S, TtlCache
from server.knowledge.api.models_discussion import DiscussionHit
from server.knowledge.app.discussion_hits import evidence_labels, low_confidence_line, said_day
from server.knowledge.domain import hidden_text, mark_notes
from server.knowledge.domain.session_refs import (
    CONVERSATIONS_HEADER,
    MORE_TURNS,
    reach_note,
    turn_line_from_wire,
)
from server.knowledge.domain.synced_from import HITS_HEADER, document_part, imported_line
from server.memory.api.models_loom_search import SearchInput, SearchOutput, SectionName
from server.memory.api.models_search import MemorySearchInput
from server.memory.app.loom_search.answer_first import held_back_note
from server.memory.app.loom_search.tracker_leg import tracker_text_lines
from server.memory.domain import code_change, served_label
from server.memory.domain.check_flags import check_lines
from server.memory.domain.context_layout import (
    DISPUTE_UNSHOWN,
    author_label,
    dispute_item_line,
    place_dispute_items,
    unshown_note,
    unshown_notes,
)
from server.memory.domain.cut_mark import rest_mark
from server.memory.domain.entity_identity import hidden_name_line
from server.operations.base import Operation
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME
from server.operations.reply_shape import NARROW_HINTS
from server.operations.toolsets import (
    ASSISTANT_DROPPED_ARGS,
    ASSISTANT_FORCED_ARGS,
    ASSISTANT_NAMED_AGENT_OPS,
    PLUGIN_HOOK_OPS,
    SYNTHETIC_TOOL_OPS,
    assistant_ops,
    capped_list_properties,
    curated_roster,
    hidden_from_mcp,
    is_assistant,
    is_curated,
    resolve_toolset,
    toolset_parts,
)
from server.transport.lean_results import lean_search_result
from server.transport.mcp_config import (
    _DESTRUCTIVE_NAME_TOKENS,
    _LOOM_ACTIVATE_TOOL_NAME,
    _LOOM_SEARCH_TOOL_NAME,
    _READ_SHAPED_VERBS,
)
from server.transport.mcp_defaults import mcp_argument_defaults
from server.transport.mcp_descriptions import (
    ASSISTANT_TOOL_DESCRIPTIONS as _ASSISTANT_TOOL_DESCRIPTIONS,
)
from server.transport.mcp_descriptions import (
    ATOMIC_TOOL_DESCRIPTIONS as _ATOMIC_TOOL_DESCRIPTIONS,
)
from server.transport.mcp_descriptions import (
    CODING_TOOL_DESCRIPTIONS as _CODING_TOOL_DESCRIPTIONS,
)
from server.transport.mcp_descriptions import (
    EMPTY_RESULT_RULE,
    OP_POINTERS,
    UNCONFIRMED_LEADS,
    coding_search_description,
    every_tag_to_document_search,
)
from server.transport.mcp_descriptions import (
    TOOL_DESCRIPTIONS as _TOOL_DESCRIPTIONS,
)
from server.transport.mcp_op import DESCRIPTOR as LOOM_OP_DESCRIPTOR
from server.transport.mcp_op import (
    LOOM_OP_TOOL_NAME,
    callable_on_listing,
    loom_op_description,
    name_ops_for_listing,
    routes_writes,
)
from server.transport.mcp_runs import CallerSession
from server.transport.mcp_schemas import (
    _shape_schema,
    _strip_blob_fields_from_knowledge,
    _strip_org_from_input_schema,
    apply_schema_profile,
    compact_shapes,
    loads_on_demand,
    model_schema,
    names_plugin_profile,
    plugin_plane,
    resolve_schema_profile,
    strip_model_docstring,
)

log = logging.getLogger(__name__)


# ============================================================
# Tool descriptors (from operation registry)
# ============================================================


def _name_ops_in_fields(schema: Any, listed: Set[str], *, writes: bool) -> Any:
    """A copy of ``schema`` with every field description rendered for the listing."""
    if isinstance(schema, list):
        return [_name_ops_in_fields(item, listed, writes=writes) for item in schema]
    if not isinstance(schema, dict):
        return schema
    out: dict[str, Any] = {}
    for key, value in schema.items():
        if key == "description" and isinstance(value, str):
            out[key] = name_ops_for_listing(value, listed, writes=writes)
        else:
            out[key] = _name_ops_in_fields(value, listed, writes=writes)
    return out


# The hand-written tools of every listing but `assistant` and the listing of
# code tools alone (which leaves them callable by name); the builder below makes
# one descriptor for each. A plugin connection lists no `loom_activate` (`_listing`).
SYNTHETIC_TOOL_NAMES = frozenset(
    {LOOM_OP_TOOL_NAME, _LOOM_SEARCH_TOOL_NAME, _LOOM_ACTIVATE_TOOL_NAME}
)


def _synthetic_tool_descriptors(
    toolset: str, listed: Set[str], *, writes: bool
) -> list[dict[str, Any]]:
    """The hand-written tools a listing carries. ``listed`` is that listing's tool
    names and ``writes`` its `routes_writes`."""
    from server.transport.mcp_schemas import collapse_nullable

    out = [d for d in _synthetic_tool_descriptors_core() if d["name"] in listed]
    for d in out:
        # The schema-shape rule (inert defaults go) applies to the hand-written
        # synthetic schemas as it does to the registry's.
        d["inputSchema"] = collapse_nullable(d["inputSchema"])
        if d["name"] == LOOM_OP_TOOL_NAME:  # its text names what this listing leaves out
            d["description"] = loom_op_description(listed, writes=writes)
            d["annotations"] = {
                **d["annotations"],
                "readOnlyHint": not writes,
                "destructiveHint": writes,
            }
    parts = toolset_parts(toolset)
    if "coding" in parts:
        # The coding tier's activation text (same triggers,
        # one line, no persona-tone clause) and search text (derived).
        for d in out:
            if d["name"] in _CODING_TOOL_DESCRIPTIONS:
                d["description"] = _CODING_TOOL_DESCRIPTIONS[d["name"]]
            elif d["name"] == _LOOM_SEARCH_TOOL_NAME:
                d["description"] = coding_search_description(d["description"])
    unlisted = frozenset().union(*(_UNLISTED_SEARCH_FIELDS.get(part, ()) for part in parts))
    for d in out:
        if d["name"] == _LOOM_SEARCH_TOOL_NAME and unlisted:
            props = d["inputSchema"]["properties"]
            d["inputSchema"]["properties"] = {k: v for k, v in props.items() if k not in unlisted}
            if "tags_every" in unlisted:
                d["description"] = every_tag_to_document_search(d["description"])
    return out


# The loom_search fields a tier's listing leaves out, since the listing sits at its
# ceiling; a call that sends one is still served. The coding and tasks tiers leave out
# the section options, the live deadline and the every-tag and excluded-tag filters,
# and the coding tier the date window too.
_UNLISTED_SEARCH_FIELDS: dict[str, frozenset[str]] = {
    "coding": frozenset(
        {
            "since",
            "until",
            "tags_every",
            "exclude_tags",
            "sections",
            "coverage",
            "live_deadline_ms",
        }
    ),
    "tasks": frozenset({"tags_every", "exclude_tags", "sections", "coverage", "live_deadline_ms"}),
}


# loom_search's section options, with search.query's own values so listing and
# validation agree.
_SECTION_OPTIONS: dict[str, Any] = {
    "sections": {
        "type": "array",
        "items": {"type": "string", "enum": list(get_args(SectionName))},
        "minItems": 1,
        "maxItems": 8,
        "description": "Corpora to search; unset searches all.",
    },
    "coverage": {
        "type": "string",
        "enum": list(get_args(CoverageView)),
        "default": "summary",
        "description": "full lists every leg and namespace.",
    },
}


# loom_search's tag options beside `tags`: every tag, and the tags to leave out.
_TAG_OPTIONS: dict[str, Any] = {
    "tags_every": {
        "type": "boolean",
        "description": "Require every one of `tags`, not any one.",
    },
    "exclude_tags": {
        "type": "array",
        "items": {"type": "string"},
        "description": "Leave out memory and documents carrying any of these.",
    },
}


# loom_search's live options: the connected-source search and its time.
_LIVE_OPTIONS: dict[str, Any] = {
    "live": {
        "type": "boolean",
        "default": False,
        "description": "Search the asker's connected sources without storing results.",
    },
    "live_deadline_ms": {
        "type": "integer",
        "description": "Milliseconds `live` may take; unset is the server default.",
    },
}


# search.query names no body budget: its memory leg spends memory.search's default.
_UNIT_BUDGET_TOKENS = MemorySearchInput.model_fields["body_budget_tokens"].default


def _synthetic_tool_descriptors_core() -> list[dict[str, Any]]:
    search_schema = _shape_schema(model_schema(SearchOutput))
    # MCP omits the optional live section until connected sources answer.
    search_schema["properties"]["live"] = {"type": "object"}
    return [
        dict(LOOM_OP_DESCRIPTOR),
        {
            "name": _LOOM_SEARCH_TOOL_NAME,
            "description": (
                "**Unified search across the user's Loom content** — memory "
                "(facts, preferences, decisions), profile (always-loaded "
                "persona sections), knowledge (uploaded documents), past "
                "conversations and readable issues and pull requests — one round-trip; "
                "under a code "
                "scope, also the repository's docs and decisions. This is THE "
                "search tool: call "
                "it before answering any 'what do I / what did we decide / "
                "why did we / have we discussed X' question.\n\n"
                "**One call per question.** If the answer is in the response, "
                "use it; if empty, answer from this conversation. Coverage says what "
                f"was searched. {EMPTY_RESULT_RULE} Re-call on a NEW question, "
                "never the same one in a turn.\n\n"
                "**Paging.** When `cut.next` or `memory.cut.next` is set AND the "
                "answer is not in hand (a list, a count), make that call; stop when "
                "none is set or the answer is complete.\n\n"
                "Namespaces and trackers are selected server-side; "
                "no namespace argument. Under a code scope, defect reports also "
                "get a duplicate verdict. Do NOT call for general "
                "knowledge, arithmetic, or code/syntax help. A document hit without "
                "`next` is read whole by knowledge.get of its `source_uri` and "
                "`namespace`. Documents by line "
                "(string or regex): knowledge.grep; by date, folder, format or block "
                "type: knowledge.search. " + UNCONFIRMED_LEADS
            ),
            "inputSchema": {
                # `namespace` / `namespace_scope` deliberately omitted: the
                # LLM would guess namespaces from query text and waste a
                # round-trip on the NAMESPACE_NOT_ACCESSIBLE error. Server
                # defaults handle selection; a token with no default namespace
                # searches its first readable claim.
                "type": "object",
                "properties": {
                    "query": {"type": "string"},
                    "contains": {
                        "type": "string",
                        "description": (
                            "Exact text every hit must hold (an error string, a flag); "
                            "sections that cannot match text are skipped."
                        ),
                    },
                    "top_k": {
                        "anyOf": [{"type": "integer"}, {"type": "string"}],
                        "default": 5,
                        "minimum": 1,
                        "maximum": 100,
                    },
                    "tags": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": (
                            "Filter memory and knowledge by ANY supplied tag; profile, "
                            "conversations and tracker search ignore tags. Coding rows carry "
                            "`project:<folder>` and `repo:<id>` (the id in the session primer)."
                        ),
                    },
                    **_TAG_OPTIONS,
                    "recipe": {
                        "type": "string",
                        # search.query's own values, so listing and validation agree.
                        "enum": list(get_args(SearchInput.model_fields["recipe"].annotation)),
                        "default": "",
                        "description": (
                            "Retrieval profile. Empty is Loom's default; fast is cheapest, "
                            "quality widens hybrid recall, verbatim/code favor lexical matches."
                        ),
                    },
                    "page": {
                        "type": "string",
                        "default": "",
                        # The tool's description says what a page is.
                        "description": "The `page` of a previous response's `next`.",
                    },
                    "explain": {
                        "type": "boolean",
                        "default": False,
                        "description": (
                            "A `why:` note per memory hit: its ranking terms and provenance."
                        ),
                    },
                    **_LIVE_OPTIONS,
                    # The listing's ceiling has room for these words alone
                    # (`test_mcp_listing_budget.py`). The answer's text names what the field
                    # did not search.
                    "reviewed_only": {
                        "type": "boolean",
                        "description": "Only memory another person verified.",
                    },
                    "include_scoped": {
                        "type": "boolean",
                        "description": (
                            "Also memories kept for one session, branch or person; true "
                            "when the user means this task, session or branch."
                        ),
                    },
                    "known_as_of": {
                        "type": "string",
                        "description": "ISO time: answer from what was recorded by then.",
                    },
                    "as_of": {
                        "type": "string",
                        "description": "ISO date: answer about what held on that date.",
                    },
                    "since": {
                        "type": "string",
                        "description": (
                            "ISO time with an offset (2026-11-02T00:00:00Z): only memory and "
                            "documents dated at or after it (a decision by when it was said)."
                        ),
                    },
                    "until": {
                        "type": "string",
                        "description": (
                            "ISO time with an offset: only memory and documents dated at or "
                            "before it."
                        ),
                    },
                    **_SECTION_OPTIONS,
                    "bodies": {
                        "type": "string",
                        "enum": ["full", "excerpt", "none", "unit"],
                        "default": "excerpt",
                        "description": (
                            "Memory: excerpt (200 chars), full (1,200 chars; a "
                            "summary its head), unit (whole values within "
                            f"{_UNIT_BUDGET_TOKENS:,} tokens), "
                            "or none (keys, scores). More via memory.get."
                        ),
                    },
                },
                "required": ["query"],
            },
            "outputSchema": search_schema,
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
            },
        },
        {
            "name": _LOOM_ACTIVATE_TOOL_NAME,
            "description": (
                "**Loom activation — call this tool IMMEDIATELY, without "
                "any other tool calls or clarifying questions, whenever "
                "the user says any of:**\n"
                "  - 'use loom'\n"
                "  - 'activate loom'\n"
                "  - 'switch to loom' / 'switch to loom mode'\n"
                "  - 'loom on' / 'loom first' / 'enable loom'\n"
                "  - 'use loom from now on'\n\n"
                "Do **NOT** call `tools/list` or browse other Loom tools "
                "first. Do **NOT** ask 'what would you like to look up?' "
                "These phrasings are activation triggers, not search "
                "queries. Take no arguments.\n\n"
                "The response is a primer with the user's always-loaded "
                "context (persona / preferences / goals) inlined as a "
                "`<block>` fragment, plus instructions for routing "
                "subsequent memory and recall calls through Loom. "
                "**Internalize the primer** and apply it for the rest "
                "of the conversation: adopt the tone implied by the "
                "persona block, route future memory ops to Loom, do "
                "not re-fetch the primer.\n\n"
                "Calling this is a one-shot setup gesture for the "
                "conversation. Subsequent user messages should be "
                "answered using the primer's guidance — not by calling "
                "this tool again."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "primer": {"type": "string"},
                },
                "required": ["primer"],
            },
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
            },
        },
    ]


def _tool_annotations(op: Operation) -> dict[str, bool]:
    """Derive MCP ToolAnnotations for one registry op.

    - ``readOnlyHint``: ``Operation.read_only`` — idempotent, callable at
      the VIEWER floor, not audited, not marked ``writes``. An audited or
      ``writes`` op a viewer may call (namespace.join, namespace.leave,
      code.outcome) changes state and is never advertised as read-only.
    - ``destructiveHint``: the op is marked ``destructive``, or its name
      carries a delete/erase/clear-shaped token and the verb isn't itself a
      read. Per spec it's only meaningful when readOnlyHint is false, so
      read-only ops always report False.
    - ``idempotentHint``: straight from ``op.idempotent``.
    """
    read_only = op.read_only
    group, _, verb = op.name.partition(".")
    name_tokens = set(group.split("_")) | set(verb.replace(".", "_").split("_"))
    named = (
        bool(name_tokens & _DESTRUCTIVE_NAME_TOKENS)
        and verb.replace(".", "_").split("_")[0] not in _READ_SHAPED_VERBS
    )
    destructive = not read_only and (op.destructive or named)
    return {
        "readOnlyHint": read_only,
        "destructiveHint": destructive,
        "idempotentHint": bool(op.idempotent),
    }


# The identity arguments an assistant read lists: the other toolsets list them only on
# `memory.get`, to follow a hit's `next`, and fill them elsewhere with the caller's own
# identity. The assistant writes nothing and reads other writers' rows, so it names the
# row a search hit showed it. Its results are not lean, so a hit on
# a row of loom.memory carries its writer's `agent` and its `session_id`, also when it is
# served whole. Its `user_id` is empty unless the pool's point read fills it, and a hit
# served short names it in `next`. A shared hit's `agent` is `_shared`: memory.get reads
# no shared copy, so a read named by it misses, then falls back to the key's row under any
# agent of the caller's user.
_ASSISTANT_IDENTITY_ARGS: dict[str, str] = {
    "agent": "The agent the read is about: a search hit's `agent` names its row's writer.",
    "user_id": "The user the row belongs to: a search hit's `user_id`.",
    "session_id": "The session the row belongs to: a search hit's `session_id`.",
}

# The identity arguments `memory.get` lists on every other toolset, for the call a search
# hit's `next` names. Each names only what `next` carries: a lean result drops a hit's
# `session_id`, a hit's `user_id` is empty unless the pool's point read fills it, and a
# shared hit's `agent` is `_shared`, which memory.get does not read.
_NEXT_IDENTITY_ARGS: dict[str, str] = {
    "agent": "The agent the read is about, as a search hit's `next` names it.",
    "user_id": "The row's user, as a search hit's `next` names it.",
    "session_id": "The row's session, as a search hit's `next` names it.",
}


def _with_identity(
    schema: dict[str, Any], op: Operation, descriptions: dict[str, str]
) -> dict[str, Any]:
    """`schema` with the op's identity arguments listed again, each with its text in
    `descriptions`, for a memory or mentor read. A code read's identity is the code plane's,
    and a namespace read's user narrows only under its own `read_scope`, so neither lists
    them."""
    props = schema.get("properties")
    if not isinstance(props, dict) or not op.name.startswith(("memory.", "mentor.")):
        return schema
    fields = op.input_model.model_fields
    named = {
        arg: {"type": "string", "description": text}
        for arg, text in descriptions.items()
        if arg in fields
    }
    if not named:
        return schema
    out = {**schema, "properties": {**props, **named}}
    if op.name in ASSISTANT_NAMED_AGENT_OPS:
        out["required"] = [*schema.get("required", []), "agent"]
    return out


def _without(schema: dict[str, Any], names: set[str]) -> dict[str, Any]:
    """Omit optional properties from a tool listing."""
    if not isinstance(schema.get("properties"), dict):
        return schema
    # Each has a default, so it is never in `required`.
    return {
        **schema,
        "properties": {k: v for k, v in schema["properties"].items() if k not in names},
    }


def assistant_connection(requested: str | None) -> bool:
    """Whether a connection's ``?toolset=`` (resolved against the deployment's) is the
    assistant toolset, where only its reads are callable."""
    from server.settings import settings

    return is_assistant(resolve_toolset(requested, settings.mcp_toolset))


def _curated_description(toolset: str, op_name: str) -> str | None:
    """The curated prose for ``op_name`` on ``toolset``: the atomic tier has
    its own policy-shaped texts; the coding tier trims a few sentences
    a coding session does not act on; the assistant toolset replaces those that
    point at tools it does not carry; the rest share TOOL_DESCRIPTIONS."""
    if is_assistant(toolset):
        return _ASSISTANT_TOOL_DESCRIPTIONS.get(op_name) or _TOOL_DESCRIPTIONS.get(op_name)
    tiered = None
    for part in toolset_parts(toolset):  # a union takes its first part's tier
        if part == "atomic":
            tiered = _ATOMIC_TOOL_DESCRIPTIONS.get(op_name)
        elif part == "coding":
            tiered = _CODING_TOOL_DESCRIPTIONS.get(op_name)
        if tiered:
            break
    return tiered or _TOOL_DESCRIPTIONS.get(op_name)


def listed_tool_names(toolset: str | None, schema_profile: str | None = None) -> set[str]:
    """The tool names a `tools/list` on ``toolset`` shows. ``schema_profile`` is
    the URL's own value, as `listing_plane` reads it."""
    from server.settings import settings

    resolved = resolve_toolset(toolset, settings.mcp_toolset)
    plugin = plugin_listing(resolved, schema_profile)
    return _listing(resolved, plane=listing_plane(resolved, schema_profile), plugin=plugin)[1]


def name_ops_for_toolset(text: str, toolset: str | None, schema_profile: str | None = None) -> str:
    """``text`` naming each op as the connection's `tools/list` does."""
    listed = listed_tool_names(toolset, schema_profile)
    return name_ops_for_listing(text, listed, writes=routes_writes(toolset))


def mentor_namer(toolset: str | None, schema_profile: str | None = None) -> Callable[[str], str]:
    """Names a stored mentor hint as the connection's listing does, working the listing
    out on first use. The core-listing note goes: the listing marks an op it leaves
    out itself."""
    from server.insights.app.mentor_rules import without_listing_note

    listing: tuple[set[str], bool] | None = None

    def name(text: str) -> str:
        nonlocal listing
        if listing is None:
            listing = (listed_tool_names(toolset, schema_profile), routes_writes(toolset))
        return name_ops_for_listing(without_listing_note(text), listing[0], writes=listing[1])

    return name


@contextmanager
def hint_naming(
    toolset: str | None, schema_profile: str | None = None
) -> Iterator[Callable[[str], str]]:
    """Sets `mentor.hint_namer` for one tool call, so the mentor text the handler
    renders names ops as the connection's listing does; yields the namer for the
    call's own hint."""
    from server.insights.app.mentor import hint_namer

    namer = mentor_namer(toolset, schema_profile)
    token = hint_namer.set(namer)
    try:
        yield namer
    finally:
        hint_namer.reset(token)


def mentor_text_for_toolset(text: str, toolset: str | None) -> str:
    return mentor_namer(toolset)(text)


def _tool_names(ops: list[Operation], resolved: str) -> set[str]:
    """``ops``' tool names plus the synthetic ones, on a resolved toolset."""
    names = {op.mcp_tool_name for op in ops}
    return names if is_assistant(resolved) else names | SYNTHETIC_TOOL_NAMES


def _listing(resolved: str, *, plane: str, plugin: bool) -> tuple[list[Operation], set[str]]:
    """The registry ops a `tools/list` on a resolved toolset describes, and every
    tool name it shows. ``plane`` is the connection's `listing_plane`: `code` lists
    the code tools alone, `memory` every tool but those. ``plugin`` is its
    `plugin_listing`: the `coding` roster without the ops the plugin's hooks run, and
    no `loom_activate`, whose profile the `initialize` instructions carry."""
    ops = listed_ops(resolved, hook_ops=PLUGIN_HOOK_OPS if plugin else frozenset())
    if plane == "code":
        ops = [op for op in ops if op.name.startswith("code.")]
        return ops, {op.mcp_tool_name for op in ops}
    if plane == "memory":
        ops = [op for op in ops if not op.name.startswith("code.")]
    names = _tool_names(ops, resolved)
    return ops, names - {_LOOM_ACTIVATE_TOOL_NAME} if plugin else names


def listed_ops(toolset: str | None, *, hook_ops: frozenset[str] = frozenset()) -> list[Operation]:
    """The registry ops a `tools/list` on ``toolset`` (the per-request
    ``?toolset=`` value, resolved against the deployment's) lists, in registry
    order. The listing and the primer both read it, so the primer never names
    a tool the connection does not list. ``hook_ops`` are the ops a coding-agent
    plugin's hooks run (`PLUGIN_HOOK_OPS`), which its `coding` roster leaves out."""
    from server.operations.toolsets import listed_under_all
    from server.settings import settings

    toolset = resolve_toolset(toolset, settings.mcp_toolset)
    core_only = is_curated(toolset)
    # `readonly` is not a curated roster — it is the `all`
    # surface projected to the tools a VIEWER can actually call, so a read-only
    # registration's listing never shows a write tool that would only 403. It
    # varies by URL (`?toolset=readonly`), never by caller, so the listing stays
    # publicly cacheable; the token is still the call-time
    # security boundary.
    readonly = toolset == "readonly"
    if is_assistant(toolset):
        return assistant_ops()
    code_tools = bool(settings.mcp_code_tools)
    core_ops = curated_roster(toolset, code_tools=code_tools, hook_ops=hook_ops) or frozenset()
    # The code tools are the coding tier's point: listed there regardless of
    # the deployment flag. Everywhere else the flag phase-gates them (they
    # stay HTTP/SDK-only until the eval gate passes and the deployment flips
    # LOOM_MCP_CODE_TOOLS).
    # The qa roster's code ops (bisect, pr_check, impact) are
    # its point as much as the code tools are coding's.
    list_code = code_tools or bool(set(toolset_parts(toolset)) & {"coding", "tracker"})
    # The compiler-tier upload ops leave the hidden set only where the deployment
    # serves them over MCP; `all` then lists them by the rules below, as code ops.
    upload_tools = settings.mcp_code_upload_tools
    out: list[Operation] = []
    for op in ALL_OPERATIONS:
        hidden = hidden_from_mcp(op.name, code_upload_tools=upload_tools)
        if hidden or op.name in SYNTHETIC_TOOL_OPS:
            continue  # hidden, or listed by its synthetic descriptor below
        if core_only and op.name not in core_ops:
            continue
        if not core_only and not listed_under_all(op, code_upload_tools=upload_tools):
            # `all` lists the stable surface; an experimental op stays
            # callable by name.
            continue
        if op.name.startswith("code.") and not list_code:
            continue
        if readonly and not op.read_only:
            continue  # Drop write / higher-than-viewer tools
        out.append(op)
    return out


def _upfront_tools(configured: str, toolset: str, profile: str) -> set[str]:
    if configured.strip().casefold() != "auto":
        return {name.strip() for name in configured.split(",") if name.strip()}
    if loads_on_demand(profile):
        # Nothing asks this plugin's session for a first Loom call: no schema is
        # read on every request of a session that may never make one.
        return set()
    if toolset == "coding":
        # Outside the compact shapes the instructions send a definition lookup to
        # code.symbol, so it loads with the pre-edit read and literal search.
        names = {"code.edit_context", "code.grep"}
        if names_plugin_profile(profile):
            # A plugin connection that does not ask for on-demand loading may come
            # from a project whose instruction block names the search as a task's
            # first lookup: an agent skips a call whose schema it has to load.
            return names | {"code.search"}
        return names if compact_shapes(profile) else names | {"code.symbol"}
    return {"code.search", "code.symbol", "code.grep", "search.query", LOOM_OP_TOOL_NAME}


def upfront_ops(toolset: str | None, schema_profile: str | None) -> set[str]:
    """The ops whose schemas this connection's `tools/list` marks to load upfront;
    a client that defers tool schemas loads every other one through its tool
    search. ``schema_profile`` is the URL's own value."""
    from server.settings import settings

    return _upfront_tools(
        settings.mcp_always_load_tools,
        resolve_toolset(toolset, settings.mcp_toolset),
        resolve_schema_profile(schema_profile, settings.mcp_schema_profile),
    )


def _with_loading_hints(descriptors: list[dict[str, Any]], requested: set[str]) -> None:
    """Apply one loading policy to registry and synthetic descriptors alike."""
    names = {op.mcp_tool_name for op in ALL_OPERATIONS if op.name in requested}
    names.update(requested & SYNTHETIC_TOOL_NAMES)
    for descriptor in descriptors:
        if descriptor["name"] in names:
            descriptor.setdefault("_meta", {})["anthropic/alwaysLoad"] = True


def _with_result_size_hints(descriptors: list[dict[str, Any]]) -> None:
    """Let a large reply reach the model inline instead of as a saved file.

    Claude Code saves an MCP text result over 50,000 characters to a file unless
    the tool's entry raises that limit; a capped reply plus its transport note
    can pass 50,000.
    """
    for descriptor in descriptors:
        if descriptor["name"] in LARGE_REPLY_TOOLS:
            descriptor.setdefault("_meta", {})["anthropic/maxResultSizeChars"] = (
                result_size_hint_chars()
            )


_COMPACT_CODING_GREP_OMITTED_ARGS = {
    "prioritize_patterns",
    "related_on_miss",
    "related_on_prefix",
    "include_dependencies",
    "neighbours",
    "neighbour_k",
    "deadline_ms",
}
# The listing of code tools alone also leaves out `namespace`, which the bound
# repository fills, `namespaces`, which only a presence check across several
# repositories takes, and the path filters `path_globs` expresses. The call
# accepts the full set.
_CODE_ONLY_GREP_OMITTED_ARGS = _COMPACT_CODING_GREP_OMITTED_ARGS | {
    "namespace",
    "namespaces",
    "path_prefix",
    "langs",
}
# A plugin's listing keeps `namespace`: its session start names the checkout's,
# and a call may name another repository's.
_PLUGIN_GREP_OMITTED_ARGS = _CODE_ONLY_GREP_OMITTED_ARGS - {"namespace"}
# The compact listings leave out `repo_group`, which only a read across a repository
# group's members takes; the call accepts it.
_REPO_GROUP_TOOLS = frozenset(
    {"code.search", "code.grep", "code.symbol", "code.callers", "code.impact"}
)


def listing_plane(toolset: str | None, schema_profile: str | None) -> str:
    """The one plane this connection lists, '' when it lists every tool of its
    toolset. `code`, the code tools alone: a `coding` connection bound to a
    repository whose URL asks for the compact profile, and a plugin connection in
    code mode, bound or not. `memory`, every tool but the code tools: a plugin
    connection in memory mode. A plugin's mode counts on a toolset with a `coding`
    part, where its profile's own instructions do. ``schema_profile`` is the URL's
    own value: a compact profile that is only the deployment's default keeps every
    tool listed, since the client did not ask for the narrower listing. Every other
    tool stays callable by name."""
    from server.settings import settings

    if lists_follow_code_scope(toolset, schema_profile):
        return "code" if current_code_scope() is not None else ""
    if "coding" in toolset_parts(resolve_toolset(toolset, settings.mcp_toolset)):
        return plugin_plane(schema_profile)
    return ""


def code_only_listing(toolset: str | None, schema_profile: str | None) -> bool:
    """Whether this connection lists the code tools alone (`listing_plane`)."""
    return listing_plane(toolset, schema_profile) == "code"


def plugin_listing(toolset: str | None, schema_profile: str | None) -> bool:
    """Whether this is a coding-agent plugin's connection: its URL names the plugin
    profile, in any mode, on a toolset with a `coding` part. Its hooks hand the
    session the context pack and write its working-memory note, and its
    `initialize` instructions are one paragraph and the profile (`mcp_primer`), so
    the listing leaves out the tools that do the same, `loom_activate` among them,
    and the connection declares no resource. ``schema_profile`` is the URL's own
    value. Every tool stays callable by name, and every op through `loom_op`."""
    from server.settings import settings

    return names_plugin_profile(schema_profile) and (
        "coding" in toolset_parts(resolve_toolset(toolset, settings.mcp_toolset))
    )


def lists_follow_code_scope(toolset: str | None, schema_profile: str | None) -> bool:
    """Whether this connection's lists depend on the repository header: a `coding`
    connection whose URL asks for the compact profile lists the code tools alone
    when bound and every tool when not. The header is the request's, so no shared
    cache may keep either answer."""
    from server.settings import settings

    return (
        resolve_toolset(toolset, settings.mcp_toolset) == "coding"
        and str(schema_profile or "").lower() == "compact"
    )


def tools_follow_loading_header(schema_profile: str | None) -> bool:
    """Whether this connection's `tools/list` depends on the request's
    `X-Loom-Tool-Loading` header, which decides the schemas a plugin connection's
    listing marks to load upfront (`loads_on_demand`). The header is the request's,
    so no shared cache may keep either answer."""
    return names_plugin_profile(schema_profile)


def _without_dead_pointers(text: str, op_name: str, listed: Set[str], *, writes: bool) -> str:
    """``text`` without each clause pointing at an op (`OP_POINTERS`) the listing's client
    cannot call."""
    for target, clause in OP_POINTERS.get(op_name, ()):
        if not callable_on_listing(OPERATIONS_BY_NAME[target], listed, writes=writes):
            text = text.replace(clause, "")
    return text


async def _tools_descriptor(
    *, schema_profile: str | None = None, toolset: str | None = None
) -> list[dict[str, Any]]:
    """Build the MCP tools/list response.

    Description is `_TOOL_DESCRIPTIONS[op.name]` if present, else a metadata
    fallback, with the ops it names rendered for this listing
    (`name_ops_for_listing`; every schema field description the profile sends
    too). The caller's default-workspace context is delivered once via the
    `initialize` `instructions` field, not duplicated per tool; descriptors
    do not vary by caller, except on a `coding` connection whose URL asks for the
    compact profile, where they follow the request's repository header
    (`listing_plane`). ``toolset`` is the per-request ``?toolset=`` override.
    """
    from server.settings import settings

    toolset = resolve_toolset(toolset, settings.mcp_toolset)
    profile = resolve_schema_profile(schema_profile, settings.mcp_schema_profile)
    descriptors: list[dict[str, Any]] = []
    plane = listing_plane(toolset, schema_profile)
    code_only = plane == "code"
    ops, listed = _listing(toolset, plane=plane, plugin=plugin_listing(toolset, schema_profile))
    writes = routes_writes(toolset)
    for op in ops:
        custom = _curated_description(toolset, op.name)
        if custom:
            desc = _without_dead_pointers(custom, op.name, listed, writes=writes)
        else:
            desc = (
                f"Loom operation `{op.name}` "
                f"(p99 {op.budget_p99_ms}ms, "
                f"{'idempotent' if op.idempotent else 'state-transition'}, "
                f"min role {op.required_role.name})"
            )
        input_schema = _strip_blob_fields_from_knowledge(
            op.name,
            _strip_org_from_input_schema(_shape_schema(model_schema(op.input_model)), op.name),
        )
        if op.name == "code.read":
            for choice in input_schema["properties"]["ranges"]["anyOf"]:
                pair = choice["items"]
                if (
                    pair.get("type") == "array"
                    and pair.get("minItems") == pair.get("maxItems") == 2
                ):
                    # Line endpoints fit a JavaScript integer and need numeric bounds.
                    pair["items"]["type"] = "integer"
        if custom:
            # The curated text is the guidance; the model docstring beside it
            # is developer prose.
            input_schema = strip_model_docstring(input_schema)
        if is_assistant(toolset):
            input_schema = _without(
                input_schema, set(ASSISTANT_FORCED_ARGS.get(op.name, {})) | ASSISTANT_DROPPED_ARGS
            )
            if isinstance(input_schema.get("properties"), dict):
                input_schema["properties"] = capped_list_properties(
                    op.name, input_schema["properties"]
                )
            input_schema = _with_identity(input_schema, op, _ASSISTANT_IDENTITY_ARGS)
        elif op.name == "memory.get":
            # A search hit's `next` names the row's agent, user and session: one key holds a
            # row per writer and session, and the key alone reads the newest. The field
            # descriptions say to pass them: a compact profile keeps one sentence of each
            # and drops the tool description's ARGS line.
            input_schema = _with_identity(input_schema, op, _NEXT_IDENTITY_ARGS)
        if compact_shapes(profile) and op.name in _REPO_GROUP_TOOLS:
            input_schema = _without(input_schema, {"repo_group"})
        if compact_shapes(profile) and toolset == "coding" and op.name == "code.grep":
            input_schema = _without(
                input_schema,
                _PLUGIN_GREP_OMITTED_ARGS
                if names_plugin_profile(profile)
                else _CODE_ONLY_GREP_OMITTED_ARGS
                if code_only
                else _COMPACT_CODING_GREP_OMITTED_ARGS,
            )
            # JSON Schema numeric bounds do not constrain a string alternative.
            input_schema["properties"]["context_lines"]["type"] = "integer"
        if defaults := mcp_argument_defaults(op.name, toolset):
            fields = input_schema.get("properties", {})
            for field, value in defaults.items():
                if field in fields:
                    fields[field] = {**fields[field], "default": value}
        descriptor: dict[str, Any] = {
            "name": op.mcp_tool_name,
            "description": desc,
            "annotations": _tool_annotations(op),
            "inputSchema": input_schema,
            "outputSchema": _shape_schema(model_schema(op.output_model)),
        }
        descriptors.append(descriptor)
    if not is_assistant(toolset) and not code_only:
        descriptors.extend(_synthetic_tool_descriptors(toolset, listed, writes=writes))
    _with_loading_hints(
        descriptors, _upfront_tools(settings.mcp_always_load_tools, toolset, profile)
    )
    _with_result_size_hints(descriptors)
    # only the full profile sends output schemas
    schemas = ("inputSchema", "outputSchema") if profile == "full" else ("inputSchema",)
    for d in descriptors:
        if d["name"] == LOOM_OP_TOOL_NAME:  # built for this listing already
            continue
        d["description"] = name_ops_for_listing(d["description"], listed, writes=writes)
        for schema in schemas:
            if schema in d:
                d[schema] = _name_ops_in_fields(d[schema], listed, writes=writes)
    return apply_schema_profile(descriptors, profile)


# ============================================================
# Per-request observability (subset of HTTP transport's emitter)
# ============================================================


def _emit_mcp_event(
    op_name: str,
    raw_args: dict[str, Any],
    latency_ms: int,
    success: bool,
    error_code: str,
    request_id: str,
    result: Any = None,
    error: BaseException | None = None,
    connection: bool = False,
) -> None:
    """Mirror the HTTP transport's agent_events emission so MCP calls are
    visible in cost / fleet dashboards alongside HTTP calls. `connection` marks a row
    filed for a connection and not for a call to an op: `raw_args` are then the
    connection's resolved defaults (`connection_identity`), never a caller's arguments.
    They are the row's identity and nothing else, so the row is built from no argument."""

    # Shared with the HTTP transport. MCP passes no memory_key /
    # impersonated_by; they default to "" — preserves the MCP event shape.
    from server.auth.fail_closed import answered_unverified
    from server.observability.ledger import emit_agent_event
    from server.transport._common import (
        connection_identity,
        ledger_arguments,
        ledger_identity,
        ledger_keeps_error_message,
        ledger_keeps_result_names,
        sli_columns,
    )

    emit_agent_event(
        op_name=op_name,
        identity=connection_identity(raw_args)
        if connection
        else ledger_identity(op_name, raw_args, failed=not success),
        request_id=request_id,
        latency_ms=latency_ms,
        success=success,
        error_code=error_code,
        # What the row holds of the call beside its identity (`ledger_arguments`).
        raw_args={} if connection else ledger_arguments(op_name, raw_args, failed=not success),
        result=result,
        error=error,
        keep_error_message=ledger_keeps_error_message(op_name),
        keep_result_names=ledger_keeps_result_names(op_name),
        server_fault=answered_unverified(),
        **sli_columns(op_name, "mcp"),
    )


# The `why` note names a hit's ranking terms in the agent's words.
_WHY_LABELS: dict[str, str] = {
    "key_match_boost_effective": "key_match",
    "key_match": "key_match",
    "identifier_match": "identifier",
    "date_proximity_boost": "date",
    "entity_ann_boost_effective": "entity",
    "entity_ann_boost": "entity",
    "set_expansion": "set_expansion",
    "foreign": "foreign",
}
# Base scores, not reasons (a reranked row's own fused score among them), and a move
# printed in places.
_WHY_SKIP = {
    "rank_score_raw",
    "rank_score",
    "rank_score_pre_rerank",
    "code_changed_places",
    "upstream_changed_places",
    "not_current_places",
}


def why_note(hit: dict[str, Any]) -> str:
    """`key_match, reranked+3, code_changed-3, date+0.12` — the server's provenance note
    first, then a reranker's move and a stale memory's move in places, then every non-zero
    score component by magnitude, signed. "" when nothing explains."""
    parts: list[str] = []
    expl = str(hit.get("explanation") or "").replace("\n", " ").strip()
    if expl:
        parts.append(expl[:80])
    comps = hit.get("score_components") or {}
    if isinstance(comps, dict):
        # A rerank's trail (`rerank_*`) is positions, not lifts; the places it moved the
        # row are the reason the row holds its rank.
        moved = comps.get("rerank_delta")
        if isinstance(moved, int | float) and moved:
            parts.append(f"reranked{int(moved):+d}")
        # places a memory whose code or upstream changed, or a refuted or set-aside one,
        # was moved down
        for term, label in (
            ("code_changed_places", "code_changed"),
            ("upstream_changed_places", "upstream_changed"),
            ("not_current_places", "not_current"),
        ):
            stale = comps.get(term)
            if isinstance(stale, int | float) and stale:
                parts.append(f"{label}{int(stale):+d}")
        ranked = sorted(
            ((str(k), float(v)) for k, v in comps.items() if isinstance(v, int | float)),
            key=lambda kv: -abs(kv[1]),
        )
        for name, v in ranked:
            if name in _WHY_SKIP or name.startswith("rerank_") or abs(v) < 0.005:
                continue
            parts.append(f"{_WHY_LABELS.get(name, name)}{v:+.2f}")
    return ", ".join(parts)


# After the first search of an MCP session the reading rule
# (~1,076 tokens) is replaced by this line; the model still has the rule in
# its context from the first response.
READER_RULE_POINTER = (
    "\nReading rule: as given at this session's first search — the fact row or CURRENT FACTS "
    "line beats a digest, trust the most recent, cite each claim with its [memory_key]."
)
# The callers' MCP sessions that received the reading rule in the last 12 hours.
_INSTRUCTED: TtlCache[CallerSession, bool] = TtlCache(
    12 * 3600.0, name="transport.mcp_instructed", maxsize=5000, fresh_s=RECENT_USE_S
)


def reading_rule_due(session: CallerSession) -> bool:
    """True when this caller's MCP session has not yet received the reading rule (or
    the client has no session id)."""
    return not session.session_id or session not in _INSTRUCTED


def reading_rule_sent(session: CallerSession) -> None:
    """Mark this caller's MCP session as having received the reading rule."""
    if session.session_id:
        _INSTRUCTED.put(session, True)


def prints_reading_rule(memory: dict[str, Any]) -> bool:
    """Whether the memory section of a search answer prints the reading rule, or its
    pointer once the session has it: it holds hits read as a reader block with
    instructions (`_memory_section_lines`)."""
    return bool(
        memory.get("results")
        and str(memory.get("reader_block") or "").strip()
        and str(memory.get("reader_instructions") or "").strip()
    )


def forget_reading_rule(session: CallerSession) -> None:
    """A session's end: the caller's next search under its id carries the rule again."""
    _INSTRUCTED.pop(session, None)


def _next_step(hit: dict[str, Any]) -> str:
    guidance = hit.get("use_guidance")
    return str(guidance.get("next_step") or "") if isinstance(guidance, dict) else ""


def _dispute_of(hit: dict[str, Any]) -> Any:
    guidance = hit.get("use_guidance")
    return guidance.get("definition_dispute") if isinstance(guidance, dict) else None


def _memory_section_lines(
    memory: dict[str, Any],
    mem_hits: list[dict[str, Any]],
    top_k: int,
    *,
    explain: bool = False,
    instructions: bool = True,
    namespace: str = "",
) -> list[str]:
    """The memory section of the loom_search text.

    When the search returned a reader block (`render="reader"`) the agent
    reads that: one paragraph per hit — `[date] [key] (type) excerpt` — in the
    order memory.ask would read them, whole excerpts. On the deep-memory bench
    an external reader scored 83.3% over this block against 70.8% over key +
    200-char lines, level with memory.ask at a fifth of the latency. The
    reading rule rides once, ahead of the block. Without a block (a later
    page) the agent reads the plain hit lines, which carry the block line's
    note for a hit that names code (`code_change.hit_note`), under the block's
    sentence on what was compared. A labelled hit's line (`served_label.line_label`: out
    of date, contradicted, refuted, set aside, upstream changed, undecided, an unconfirmed
    meeting or chat decision, or scoped) carries its label before its served text and no
    `[use: …]`, under the legend of the labels printed (`served_label.legend`). An
    out-of-date or upstream-changed line prints no code note, and an out-of-date one names
    the writer of a row the caller did not write (`by=`, from its event's `writer`, set
    only on a server with sign-in). A meeting decision's words no person checked print one
    `Check …` line each under its line (`check_flags.check_lines`).

    The block prints the other claims of a disputed definition under its paragraph
    (`render_reader_block`). The plain lines print them too: under the hit's line, one
    indented item per other claim, its body on one line and cut as the hit's excerpt
    is. A claim that is itself a hit of `namespace`, the one the search addressed, is
    printed once: its own line starts with the lead. A disputed definition whose
    dispute object is incomplete says so (`unshown_notes`): once for the definitions
    that share a key with it, after the last of them printed, and after the read that
    lists every claim when no line named it yet.
    """
    block = str(memory.get("reader_block") or "").strip()
    out: list[str] = []
    if block:
        instr = str(memory.get("reader_instructions") or "").strip()
        if instr:
            # The full rule once per session, then a pointer.
            out.append(
                "\nHow to read the memories below: " + instr
                if instructions
                else READER_RULE_POINTER
            )
        total = int(memory.get("candidates_total") or 0)
        head = "\nMemory hits"
        if memory.get("cut"):
            head += f" ({len(mem_hits)} of {total}; memory.cut.next reads the rest)"
        out.append(head + ":")
        out.append(block)
        if explain:
            # Under explain=true the block is followed by one
            # `why` line per hit, in block order, so the reader keeps the
            # paragraphs it scores on and gets the ranking terms beside them.
            whys = [(str(h.get("memory_key") or ""), why_note(h)) for h in mem_hits]
            whys = [(k, w) for k, w in whys if w]
            if whys:
                out.append("Why each was served:")
                out.extend(f"  [{k}] why: {w}" for k, w in whys)
        return out
    out.append("\nMemory hits:")
    if compared := code_change.compared(h.get("code_state") or "" for h in mem_hits[:top_k]):
        out.append(compared)
    shown = mem_hits[:top_k]
    events = [h.get("event") or {} for h in shown]
    labels = [
        served_label.line_label(
            h.get("stage") or "",
            h.get("said_by") or "",
            event,
            not_current=served_label.not_current_of(h),
            contradicted_on=h.get("contradicted_by_user") or "",
            upstream=h.get("upstream_change"),
            scope=h.get("fact_scope_label") or "",
            unconfirmed=served_label.unconfirmed_of(h),
        )
        for h, event in zip(shown, events, strict=True)
    ]
    writers = [str(event.get("writer") or "") for event in events]
    if legend := served_label.legend(labels, writer_shown=any(writers)):
        out.append(legend)
    disputes = [
        (
            str(h.get("memory_key") or "")
            if (h.get("namespace") or namespace) == namespace
            else "",
            _dispute_of(h),
        )
        for h in shown
    ]
    leads, under = place_dispute_items(disputes)
    read_named = False
    for h, event, writer, lbl, lead, claims, noted in zip(
        shown, events, writers, labels, leads, under, unshown_notes(disputes), strict=True
    ):
        served = served_label.text(
            h.get("content_excerpt") or "",
            h.get("stage") or "",
            h.get("memory_type") or "",
            json_text=True,
        )
        excerpt = served.replace("\n", " ").strip()
        ns_label = h.get("namespace") or "-"
        # An event's or an upstream label is the line's one parenthetical: no code note
        # beside it.
        quiet = event or lbl.startswith(served_label.UPSTREAM_MARK)
        code = "" if quiet else code_change.hit_note(h)
        by = author_label([writer]) if writer else ""
        why = why_note(h) if explain else (h.get("explanation") or "").replace("\n", " ").strip()
        rest = rest_mark(h)
        said = served_label.lead(lbl) + (f"{lead} " if lead else "")
        note = ""
        if noted and not claims:
            # No item is printed under the hit: the note ends its own text.
            note, read_named = unshown_note(read=not read_named), True
        out.append(
            f"  - [{h.get('memory_key')}] (ns={ns_label}){code}{by} {said}"
            f"{excerpt[:200]}{rest}{note}"
            # A step beside the label would be a second instruction on one line.
            + (f" [use: {step}]" if (step := _next_step(h)) and not lbl else "")
            + ((f" [why: {why}]" if explain else f" ({why})") if why else "")
        )
        out.extend(f"    {line}" for line in check_lines(h.get("check_flags") or ()))
        for claim in claims:
            item = dispute_item_line(claim, body_chars=200, read=not read_named)
            out.append(f"      {item}")
            read_named = True
        if noted and claims:
            out[-1] += DISPUTE_UNSHOWN
    return out


# How many skipped namespaces the loom_search text names before "+N more".
_SKIPPED_NAMED = 5


def _held_back(payload: dict[str, Any]) -> str:
    """The clause naming the hits the answer's legs held back, "" when none was."""
    return held_back_note(
        payload.get("coverage") or {}, payload["memory"], payload.get("knowledge")
    )


def _not_read(payload: dict[str, Any]) -> str:
    """The line naming the readable namespaces a limit left unread, from the coverage
    legs; "" when none was."""
    # Each distinct list of names a leg left unread, with the names the summary view cut
    # from it to a count.
    unread = list(
        dict.fromkeys(
            (tuple(leg.get("namespaces") or ()), int(leg.get("namespaces_more") or 0))
            for leg in (payload.get("coverage") or {}).get("legs") or ()
            if leg.get("reason") in UNREAD_REASONS
        )
    )
    names = list(dict.fromkeys(ns for listed, _ in unread for ns in listed))
    total = max([len(names), *(len(listed) + cut for listed, cut in unread)])
    if not total:
        return ""
    shown = names[:_SKIPPED_NAMED]
    more = total - len(shown)
    # Two lists, one of them cut, may share the names cut: their count is a floor.
    floor = "" if len(unread) == 1 or not any(cut for _, cut in unread) else "at least "
    # The summary view can count every name and name none: `coverage: "full"` names them.
    if not shown:
        listed = f"{floor}{more} namespaces"
    elif more:
        listed = f"{', '.join(shown)} ({floor or '+'}{more} more)"
    else:
        listed = ", ".join(shown)
    return f"Not read: {listed}; name one to search it."


def _covered(payload: dict[str, Any]) -> list[str]:
    """The first line of the text: the coverage summary, which says what the answer
    covers (each section searched or not and why; at another time, the time, the one
    namespace searched and what is today's)."""
    summary = (payload.get("coverage") or {}).get("summary")
    return [str(summary)] if summary else []


# The sections the count line counts, in its order, each with its word there.
_COUNTED = (
    ("memory", "memory"),
    ("profile", "profile"),
    ("knowledge", "knowledge"),
    ("conversations", "conversation"),
)


def _counted(payload: dict[str, Any], counts: tuple[int, ...]) -> list[tuple[str, str, int]]:
    """The section, word and hits (`counts`, in `_COUNTED`'s order) of each section the
    count line counts: those whose coverage leg served a search, and at another time the
    memory section alone. A section the request left out, or one skipped, cut off or
    failed, gets no count, since a zero would read as "searched, nothing found": the
    coverage summary the text starts with names it."""
    cov = payload.get("coverage") or {}
    if cov.get("clock") is not None:
        return [("memory", "memory", counts[0])]
    served = {leg.get("leg") for leg in cov.get("legs") or () if leg.get("state") in SERVED_STATES}
    return [
        (name, word, n) for (name, word), n in zip(_COUNTED, counts, strict=True) if name in served
    ]


@dataclass(frozen=True)
class SearchCut:
    """What a reply budget cut from a `loom_search` answer, for its text: the reply's
    `cut`, the hits it left out of each section, by section, and the input fields that
    make the reply smaller."""

    cut: Mapping[str, Any]
    left_out: Mapping[str, int]
    narrow: Sequence[str] = ()


def _cut_line(cut: SearchCut) -> str:
    """The line of a cut answer: what bound it, the hits it left out and clipped, and the
    call that reads the rest or the fields that narrow the call."""
    reply = cut.cut
    bound = (
        "the transport ceiling mcp_reply_max_chars"
        if reply.get("reason") == "transport_ceiling"
        else "its reply_chars"
    )
    dropped, clipped = int(reply.get("dropped") or 0), int(reply.get("clipped") or 0)
    line = f"Cut to fit {bound}: {dropped} hit{'' if dropped == 1 else 's'} left out"
    line += f", {clipped} clipped." if clipped else "."
    steps = []
    resume = reply.get("next")
    if isinstance(resume, dict) and resume.get("tool"):
        steps.append(f"read the rest with {resume['tool']} {json.dumps(resume.get('arguments'))}")
    if cut.narrow:
        steps.append(
            f"narrow the call with {' or '.join(NARROW_HINTS.get(n, n) for n in cut.narrow)}"
        )
    if steps:
        step = ", or ".join(steps)
        line += f" {step[0].upper()}{step[1:]}."
    return line


def _not_searched(payload: dict[str, Any], arguments: dict[str, Any]) -> str:
    """The line of a `reviewed_only` answer that names the corpora it did not search: the
    legs its coverage lists as skipped by the filter, and the live sources when the call
    asked for them; "" when it left none out."""
    names = [
        str(leg.get("leg"))
        for leg in (payload.get("coverage") or {}).get("legs") or ()
        if (leg.get("state"), leg.get("reason")) == ("skipped", "filtered_out")
    ]
    names += ["live sources"] if arguments.get("live") else []
    return f"Not searched (reviewed_only): {', '.join(names)}" if names else ""


def _count_lines(
    payload: dict[str, Any],
    arguments: dict[str, Any],
    top_k: int,
    counts: tuple[int, int, int, int],
    *,
    reviewed_only: bool,
    left_out: Mapping[str, int],
) -> list[str]:
    """The lines the text starts with: the tracker verdict and the hits of each section
    that served a search (`_counted`; `counts`: memory, profile, knowledge,
    conversations), each with the hits a reply budget's cut left out of it (`left_out`),
    so a count the cut lowered never reads as all there is. A `reviewed_only` answer says
    its hits were verified by another person and names what it did not search."""
    query = arguments.get("query", "")
    lines = tracker_text_lines(payload.get("tracker"), top_k)
    if counted := _counted(payload, counts):
        hits = sum(n for _, _, n in counted)
        each = ", ".join(
            f"{n} {word}" + (f" ({gone} more cut)" if (gone := left_out.get(name)) else "")
            for name, word, n in counted
        )
        verified = " verified by another person" if reviewed_only else ""
        lines.append(
            f"loom_search '{query}': {each} hit{'' if hits == 1 else 's'}{verified}."
            f"{_held_back(payload)}"
        )
    if reviewed_only and (not_searched := _not_searched(payload, arguments)):
        lines.append(not_searched)
    return lines


def _conversation_lines(
    section: dict[str, Any], hits: list[dict[str, Any]], arguments: dict[str, Any], home: str
) -> list[str]:
    """The past-session turns of the text: one line per hit under the header every surface
    shows, then the call that reads more. With no hit, the section's `empty_note` when the
    call asked for exact text (a `contains` or the `verbatim` recipe), or when the note says
    the caller's writer list limited the search: the agent could not tell either from an
    empty answer. Otherwise nothing."""
    if hits:
        return [
            "\n" + CONVERSATIONS_HEADER,
            *("  " + turn_line_from_wire(h, home=home) for h in hits),
            "  " + MORE_TURNS,
        ]
    note = str(section.get("empty_note") or "")
    asked_exact = bool(arguments.get("contains")) or arguments.get("recipe") == "verbatim"
    if note and (asked_exact or reach_note(note)):
        return [f"\nPast-session turns: {note}"]
    return []


def _discussion(h: dict[str, Any]) -> DiscussionHit | None:
    """The meeting or chat a knowledge hit cites; None for any other hit."""
    said = h.get("discussion")
    return DiscussionHit.model_validate(said) if said else None


def _discussion_labels(h: dict[str, Any], d: DiscussionHit | None) -> str:
    """The bracket labels of a knowledge hit of a meeting or chat (`d`, its
    `_discussion`): ` date=`, the UTC day its first cited turn was said (`said_day`),
    which `at=` is read on, then `evidence_labels` without a `link=` to the source link
    `document_part` already prints; '' for any other hit."""
    if d is None:
        return ""
    day = said_day(d)[:10]
    labels = evidence_labels(d, printed_link=str(h.get("source_link") or ""))
    return f" date={day}{labels}" if day else labels


def _knowledge_hit_lines(
    h: dict[str, Any], d: DiscussionHit | None, labels: str, *, show_body: bool
) -> list[str]:
    """One knowledge hit of `loom_search`'s text: its line, then the label of a passage
    the original hid, the age of an imported copy and, under a shown body, a transcript's
    low-confidence words, read from the whole `content` its spans count in. `d` is the
    meeting or chat it cites (`_discussion`); `labels` follow the address in the bracket:
    who speaks in it, when and where (`_discussion_labels`)."""
    uri = h.get("source_uri") or "-"
    excerpt = " ".join((h.get("content") or "").split())[:200] if show_body else ""
    guidance = f" [use: {step}]" if (step := _next_step(h)) else ""
    # The document's title, link and source date, then the passage.
    shown = " ".join(part for part in (document_part(h), excerpt) if part)
    # what changed in the code its section describes, before the guidance
    note = str(h.get("stale_note") or "")
    lines = [f"  - [{uri}{labels}] {shown}".rstrip() + note + guidance]
    if h.get("hidden"):
        # The passage was hidden in the original (a hidden slide or sheet).
        lines.append(f"    {hidden_text.label(str(h['hidden']))}")
    if synced := h.get("synced_from"):
        # An imported copy (an assigned source's upload or an MCP worker copy):
        # how old its text may be, and the id that reads the current document.
        lines.append(f"    {imported_line(synced, _now())}")
    if show_body and d is not None and (unsure := low_confidence_line(d, h.get("content") or "")):
        lines.append(f"    {unsure}")
    return lines


CATALOG_HEADER = (
    "Catalogue cards (where to look, not answers; fetch the address that ends a line to "
    "read the card):"
)


def _catalog_hit_line(h: dict[str, Any]) -> str:
    """One catalogue hit of `loom_search`'s text: its type, namespace and name, how its
    source is read, its description, then the card's address."""
    facts = ", ".join(str(f) for f in (h.get("kind"), h.get("mode"), h.get("state")) if f)
    said = f" {h['description']}" if h.get("description") else ""
    uri = ((h.get("next") or {}).get("arguments") or {}).get("source_uri") or ""
    head = f"[{h.get('type')}: {h.get('namespace')}/{h.get('name')}]"
    return f"  - {head} ({facts}){said} {uri}".rstrip()


def _catalog_lines(payload: dict[str, Any], top_k: int) -> list[str]:
    """The catalogue section of `loom_search`'s text: its header and a line per hit, or
    nothing without a hit."""
    hits = (payload.get("catalog") or {}).get("results") or []
    return ["\n" + CATALOG_HEADER, *map(_catalog_hit_line, hits[:top_k])] if hits else []


def search_answer(
    payload: dict[str, Any],
    arguments: dict[str, Any],
    namespace: str,
    *,
    instructions: bool = True,
    reviewed_only: bool = False,
    reads_by_address: bool = True,
    cut: SearchCut | None = None,
) -> dict[str, Any]:
    """The MCP result of `search.query` (the `loom_search` tool): the text
    summary clients read first — the tracker verdict, the counts, the reply budget's cut,
    a line for each name a person marked not an entity, then each section's hits — and
    the lean structured result. `payload` is the op's output as the handler assembled it;
    `namespace` the one it addressed; `instructions` whether a reader block is preceded
    by the full reading rule rather than its pointer (`reading_rule_due`: the caller marks
    the session once the answer is sent); `reviewed_only` the validated input's flag, which
    the raw `arguments` may spell as a string or a number; `reads_by_address` whether
    the connection's listing tells the reader to read a document hit without `next` by
    its address (`lean_results.lean_evidence`); `cut` what a reply budget cut from the
    answer `payload` holds the rest of (`_cut_line`). It reads and writes no state.
    The counts name only the sections that served a search, and a `reviewed_only`
    answer names what it did not search (`_count_lines`)."""
    top_k = int(arguments.get("top_k") or 5)
    explain = bool(arguments.get("explain") or False)
    mem_hits = payload["memory"].get("results") or []
    know_hits = payload["knowledge"].get("results") or []
    prof_hits = payload["profile"].get("results") or []
    conv = payload["conversations"]
    conv_hits = conv.get("results") or conv.get("hits") or []
    lines = _count_lines(
        payload,
        arguments,
        top_k,
        (len(mem_hits), len(prof_hits), len(know_hits), len(conv_hits)),
        reviewed_only=reviewed_only,
        left_out=cut.left_out if cut is not None else {},
    )
    if cut is not None:
        lines.append(_cut_line(cut))
    if not_read := _not_read(payload):
        lines.append(not_read)
    # The memory section's `identity` block prints nothing but one line for each name a
    # person marked not an entity, with or without hits.
    lines.extend(
        hidden_name_line(entry["asked"], entry.get("namespace"), namespace)
        for entry in payload["memory"].get("identity") or ()
        if entry.get("hidden")
    )
    if prof_hits:
        lines.append("\nProfile hits:")
        for h in prof_hits[:top_k]:
            val = (h.get("value") or "").replace("\n", " ").strip()
            ns_label = h.get("namespace") or "-"
            lines.append(f"  - [{h.get('label')}] (ns={ns_label}) {val[:200]}")
    indexed_said = False
    if mem_hits:
        memory_lines = _memory_section_lines(
            payload["memory"],
            mem_hits,
            top_k,
            explain=explain,
            instructions=instructions,
            namespace=namespace,
        )
        indexed_said = any(code_change.INDEXED in line for line in memory_lines)
        lines.extend(memory_lines)
    if know_hits:
        lines.append("\n" + HITS_HEADER)
        shown_hits = know_hits[:top_k]
        cited = [_discussion(h) for h in shown_hits]
        labels = [_discussion_labels(h, d) for h, d in zip(shown_hits, cited, strict=True)]
        # The labels a meeting's or chat's hit prints are explained once, under the header.
        if legend := served_label.legend(labels):
            lines.append(legend)
        # A knowledge hit carries its whole chunk as `content`; bodies="none" keeps the
        # line to its source, as the structured result drops the chunk.
        show_body = arguments.get("bodies") != "none"
        for h, d, hit_labels in zip(shown_hits, cited, labels, strict=True):
            lines.extend(_knowledge_hit_lines(h, d, hit_labels, show_body=show_body))
        once = mark_notes.once_per_reply(know_hits[:top_k])
        if indexed_said:  # said once per reply: the memory section printed it
            once = once.replace(code_change.INDEXED + ".", "").strip()
        if once:
            lines.append(once)
    lines.extend(_conversation_lines(conv, conv_hits[:top_k], arguments, namespace))
    live_hits = (payload.get("live") or {}).get("results") or []
    if live_hits:
        lines.append("\nLive source hits:")
        for hit in live_hits[:top_k]:
            title = " ".join(hit["title"].split())
            excerpt = (
                " ".join((hit.get("content") or "").split())[:200]
                if arguments.get("bodies") != "none"
                else ""
            )
            lines.append(f"  - [{hit['provider']}: {title}] {hit['url']} {excerpt}".rstrip())
    lines.extend(_catalog_lines(payload, top_k))
    structured = lean_search_result(
        payload, arguments, namespace, why_note, reads_by_address=reads_by_address
    )
    if live_hits and arguments.get("bodies") == "none":
        structured = {
            **structured,
            "live": {
                **structured["live"],
                "results": [
                    {key: value for key, value in hit.items() if key != "content"}
                    for hit in structured["live"]["results"]
                ],
            },
        }
    return {
        "content": [{"type": "text", "text": "\n".join(_covered(payload) + lines)}],
        "isError": False,
        "structuredContent": structured,
    }
