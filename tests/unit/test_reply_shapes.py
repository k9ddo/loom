"""Every read op takes `reply_chars` and has a reply shape the transport fits it by; the
declared shapes name real input fields, a cut names a continuation (a parker's, the op's own
hook, or the replay an `offset` shape and a `ReplyResume` input make) unless its op counts
dropped rows (`NO_RESUME`), fits or pages itself (`FITS_ITSELF`, `PAGES_ITSELF`) or is never
cut (`WHOLE_ONLY`), a relevance search never replays, and the refusal words its next step by
the bound that set the budget."""

from __future__ import annotations

import dataclasses
import re

import pytest

from server.core.errors import ReplyBudgetTooSmallError
from server.core.paths import REPO_ROOT
from server.operations.base import MCP_HIDDEN
from server.operations.registry import ALL_OPERATIONS
from server.operations.reply_shape import (
    NARROW_HINTS,
    OFFSET,
    REPLY_CHARS_WIRE_MAX,
    ReplyResume,
)
from server.settings import Settings
from server.transport.reply_budget import DEFAULT_SHAPE, PARKERS, shape_of
from tests.unit.tracked_files import tracked

BY_NAME = {op.name: op for op in ALL_OPERATIONS}
# The ops whose reply is never cut, each with why.
WHOLE_ONLY = {
    "erasure.speaker_preview": "a confirmation erases what the preview lists",
    "memory.chain": "its edges name its nodes, and its own boolean `cut` is the walk's",
}
# The write ops that take `reply_chars` and ignore it, each with why.
WRITES_WITH_THE_FIELD = {
    "erasure.speaker_preview": "its preview is refused rather than served past the budget",
}
# The ops whose cut names no continuation: each counts the rows it dropped.
NO_RESUME = {"insights.query": "counts dropped rows"}
# The searches that rank their hits: a cut parks the hits it left out, since a replay would
# rank again and a write between pages would repeat or skip a hit.
RELEVANCE_SEARCHES = ("search.query", "knowledge.search", "conversation.search", "memory.search")
# The ops that fit themselves to the budget and name what they left out in their own
# answer, with no continuation.
FITS_ITSELF = {
    name: "its own cursor or range reads on: it fits through the code reply's budget"
    for name in ("code.read", "code.diagram", "code.rename_plan")
}
# The ops that fit themselves and name the call that reads on in a `cut.next` of their
# answer, each with the reads they serve with none.
PAGES_ITSELF = {
    "knowledge.get": (
        "a read with `include_turns` pages its turns by `turns_cursor`, and a cut the "
        "transport still makes of it names no continuation"
    ),
    "live.query": (
        "each call's cut pages its stored rows by handle; a call cut only by its `max_rows`, "
        "or whose rows were not stored, names no `next`, and an answer still past its budget "
        "loses calls from the end with no continuation"
    ),
}
# The shapes declared on the ops a client reads most, as the transport cuts them.
DECLARED = {
    "search.query": (
        "items",
        ("memory.results", "knowledge.results", "conversations.results", "tracker.results"),
        ("top_k", "sections", "bodies"),
    ),
    "knowledge.search": ("items", ("results",), ("top_k",)),
    "memory.search": ("items", ("results",), ("top_k", "bodies")),
    "knowledge.list": ("items", ("rows",), ("limit",)),
    "ops.capabilities": ("items", ("ops",), ()),
    "insights.query": ("rows", ("rows",), ("limit", "sql")),
    "context.fetch": ("ranges", ("content",), ("limit", "pattern")),
    "knowledge.get": ("self", ("content",), ("chars", "lines")),
    "knowledge.outline": ("items", ("sections",), ("section_path", "include_children")),
    "skill.get": ("items", ("files",), ("include_files", "path", "history", "include_evidence")),
    "conversation.search": ("items", ("hits",), ("top_k",)),
    "code.read": ("self", (), ()),
    "code.diagram": ("self", (), ()),
    "code.rename_plan": ("self", (), ()),
    "erasure.speaker_preview": ("whole", (), ("namespaces",)),
    "memory.chain": ("whole", (), ("depth", "direction")),
}


def test_every_read_op_takes_reply_chars_and_has_a_shape():
    for op in ALL_OPERATIONS:
        if not op.read_only:
            continue
        assert "reply_chars" in op.input_model.model_fields, op.name
        assert shape_of(op) is not None, op.name


def test_a_write_op_takes_reply_chars_only_for_a_named_reason():
    writes = {
        op.name
        for op in ALL_OPERATIONS
        if not op.read_only and "reply_chars" in op.input_model.model_fields
    }
    assert writes == set(WRITES_WITH_THE_FIELD)


def test_the_declared_shapes():
    for name, (kind, paths, narrow) in DECLARED.items():
        shape = BY_NAME[name].reply_shape
        assert shape is not None, name
        assert (shape.kind, shape.paths, shape.narrow) == (kind, paths, narrow), name


def test_only_the_listed_ops_are_served_whole():
    whole = {op.name for op in ALL_OPERATIONS if op.reply_shape and op.reply_shape.kind == "whole"}
    assert whole == set(WHOLE_ONLY)
    for name in whole:
        shape = BY_NAME[name].reply_shape
        assert shape is not None and shape.narrow and shape.resume is None, name
        assert name not in PARKERS, name
        assert "reply_chars" in BY_NAME[name].input_model.model_fields, name


def _resumes_by_offset(op) -> bool:
    shape = shape_of(op)
    return shape is not None and shape.resume == OFFSET


def test_a_cut_names_a_continuation_unless_its_op_is_listed_with_why():
    fitted = {op.name for op in ALL_OPERATIONS if shape_of(op) is not None}
    hooked = {
        op.name: op for op in ALL_OPERATIONS if op.reply_shape and callable(op.reply_shape.resume)
    }
    replayed = {op.name for op in ALL_OPERATIONS if _resumes_by_offset(op)}
    listed = {*PARKERS, *PAGES_ITSELF, *FITS_ITSELF, *WHOLE_ONLY}
    assert set(NO_RESUME) == fitted - set(hooked) - replayed - listed
    assert set(NO_RESUME) == {n for n in fitted if shape_of(BY_NAME[n]).kind == "rows"}
    assert set(NO_RESUME.values()) == {"counts dropped rows"}
    assert all(PAGES_ITSELF.values()) and all(FITS_ITSELF.values())
    # An op that pages itself fits itself, and types the cut it writes as the envelope's.
    for name in PAGES_ITSELF:
        op = BY_NAME[name]
        assert op.reply_shape is not None and op.reply_shape.kind == "self", name
        assert {"truncated", "cut"} <= set(op.output_model.model_fields), name
    # A resume hook's continuation also sets the answer's own cursor field.
    for name, op in hooked.items():
        assert op.reply_shape is not None and op.reply_shape.resume_field is not None, name
        field, argument = op.reply_shape.resume_field
        assert field in op.output_model.model_fields, name
        assert argument in op.input_model.model_fields, name


def test_a_derived_field_follows_a_part_the_shape_cuts():
    """A field rendered from a list's items, or from a text, is named under one of the
    shape's paths, so a cut that shortens the list or the text leaves it out."""
    derived = {
        op.name: op.reply_shape
        for op in ALL_OPERATIONS
        if op.reply_shape and op.reply_shape.derived
    }
    assert set(derived) == {"search.query", "memory.search", "knowledge.get"}
    for name, shape in derived.items():
        for path, fields in shape.derived:
            assert path in shape.paths and fields, name


def test_a_span_field_is_one_a_cut_of_the_paged_text_leaves_out():
    """A shape's `span` names a field of its op's answer, declared on each op that pages a
    text itself and on no other, and rendered from the text it pages, so a page the
    transport cuts in its text holds no span and reads as an answer its op did not page."""
    spans = {op.name: op for op in ALL_OPERATIONS if op.reply_shape and op.reply_shape.span}
    assert set(spans) == {n for n in PAGES_ITSELF if BY_NAME[n].reply_shape.paths}
    for name, op in spans.items():
        shape = op.reply_shape
        assert shape is not None and shape.span is not None and shape.paths, name
        assert shape.span in op.output_model.model_fields, name
        assert shape.span in dict(shape.derived).get(shape.paths[0], ()), name


def test_rows_have_no_continuation():
    for op in ALL_OPERATIONS:
        shape = shape_of(op)
        if shape is not None and shape.kind == "rows":
            assert shape.resume is None and op.name not in PARKERS, op.name


def test_every_narrow_name_is_an_input_field():
    for op in ALL_OPERATIONS:
        if op.reply_shape is None:
            continue
        for name in op.reply_shape.narrow:
            assert name in op.input_model.model_fields, (op.name, name)
    assert set(NARROW_HINTS) <= {n for op in ALL_OPERATIONS for n in op.input_model.model_fields}


def _offset_shape_problems(op) -> list[str]:
    """What breaks the offset rule for `op`: an `offset` shape exactly when its input takes
    `ReplyResume` (`knowledge.get`, which pages itself, takes it with no such shape), and
    never on a relevance search."""
    problems = []
    takes = issubclass(op.input_model, ReplyResume)
    if takes != _resumes_by_offset(op) and op.name != "knowledge.get":
        problems.append(f"{op.name}: offset shape and ReplyResume input disagree")
    if op.name in RELEVANCE_SEARCHES and (takes or _resumes_by_offset(op)):
        problems.append(f"{op.name}: a relevance search replays")
    return problems


def test_an_offset_shape_goes_with_a_resume_input_and_never_with_a_relevance_search():
    problems = [p for op in ALL_OPERATIONS for p in _offset_shape_problems(op)]
    assert problems == []
    assert issubclass(BY_NAME["knowledge.get"].input_model, ReplyResume)
    for name in RELEVANCE_SEARCHES:
        assert name in PARKERS, name


def test_an_offset_shape_on_a_relevance_search_is_caught():
    op = BY_NAME["memory.search"]
    assert op.reply_shape is not None
    seeded = dataclasses.replace(op, reply_shape=dataclasses.replace(op.reply_shape, resume=OFFSET))
    assert _offset_shape_problems(seeded) == [
        "memory.search: offset shape and ReplyResume input disagree",
        "memory.search: a relevance search replays",
    ]


def test_a_whole_op_takes_no_resume_fields():
    for name in WHOLE_ONLY:
        assert not issubclass(BY_NAME[name].input_model, ReplyResume), name
        assert name not in NO_RESUME, name


def test_the_continuation_fields_are_hidden_from_mcp_listings():
    """The listing test (`test_mcp_listing_budget.py`) leaves every `MCP_HIDDEN` field out
    of each listed tool's schema: a `cut.next` alone sends these."""
    for op in ALL_OPERATIONS:
        if issubclass(op.input_model, ReplyResume):
            for name in ("reply_offset", "reply_item_offset", "reply_set"):
                assert op.input_model.model_fields[name].json_schema_extra == MCP_HIDDEN


def test_a_lead_is_a_text_served_before_the_items_of_an_offset_shape():
    leads = {op.name: op for op in ALL_OPERATIONS if op.reply_shape and op.reply_shape.lead}
    assert set(leads) == {"knowledge.outline", "skill.get"}
    for name, op in leads.items():
        shape = op.reply_shape
        assert shape is not None and shape.kind == "items" and shape.resume == OFFSET, name
        assert shape.lead in op.output_model.model_fields, name


def test_a_read_op_with_no_declared_shape_takes_the_measured_default():
    for name in ("memory.get", "memory.recall", "audit.list"):
        assert BY_NAME[name].reply_shape is None
        assert shape_of(BY_NAME[name]) is DEFAULT_SHAPE
    assert DEFAULT_SHAPE.kind == "items" and DEFAULT_SHAPE.paths == ()
    assert DEFAULT_SHAPE.resume == OFFSET
    declared_items = [
        op.name for op in ALL_OPERATIONS if op.reply_shape and op.reply_shape.kind == "items"
    ]
    for name in declared_items:
        shape = BY_NAME[name].reply_shape
        assert shape is not None and shape.paths, name


def test_the_wire_maximum_is_the_ceiling_setting_maximum():
    field = Settings.model_fields["mcp_reply_max_chars"]
    bounds = {type(m).__name__: m for m in field.metadata}
    assert bounds["Le"].le == REPLY_CHARS_WIRE_MAX
    assert bounds["Ge"].ge == 8_000
    assert field.default == 48_000


@pytest.mark.parametrize(
    ("bound_by", "retry"),
    [("call", True), ("connection", False), ("transport_ceiling", False)],
)
def test_the_refusal_offers_a_larger_reply_chars_only_when_the_call_set_the_budget(bound_by, retry):
    refused = ReplyBudgetTooSmallError(
        min_reply_chars=9_100, bound_by=bound_by, chars=4_000, narrow=("top_k", "bodies")
    )
    step = refused.extra["next_step"]
    assert ("Retry with reply_chars of at least 9100" in step) is retry
    assert "with top_k or bodies" in step
    assert refused.message.endswith(step)
    assert refused.status_code == 422 and refused.code == "VALIDATION_FAILED"
    assert refused.extra["min_reply_chars"] == 9_100
    assert refused.extra["bound_by"] == bound_by


def test_a_refusal_with_nothing_to_narrow_says_narrow_the_call():
    refused = ReplyBudgetTooSmallError(
        min_reply_chars=100, bound_by="connection", chars=50, narrow=()
    )
    assert refused.extra["next_step"].startswith("Narrow the call;")
    assert refused.extra["narrow"] == []


def test_no_module_names_the_retired_reply_constant():
    retired = re.compile(r"(?<![A-Z_])MCP_REPLY_MAX" + "_CHARS")
    listed = tracked("server", "sdk", "integrations", "docs")
    sources = [name for name in listed if name.endswith((".py", ".ts", ".md", ".json"))]
    assert sources, "no tracked source was listed"
    for name in sources:
        text = (REPO_ROOT / name).read_text(encoding="utf-8", errors="ignore")
        assert not retired.search(text), name
