"""Every string-like field of every op's output is classified as content or not, and
`Operation.returns_content` follows from that classification (`server.operations.content`).

A field nothing classifies fails here: tag it `Annotated[..., CONTENT]` in its model when
a document, memory, record, code file or upstream wrote it, or give it a reason in the
census with `python scripts/codegen/content_census.py --write`.
"""

from __future__ import annotations

import copy
import enum
import functools
import operator
import types
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Annotated, Any, Literal, NewType, NotRequired, Union, get_args, get_origin
from uuid import UUID

import pytest
import typing_extensions
from pydantic import BaseModel, ConfigDict, JsonValue, create_model, with_config
from typing_extensions import ReadOnly, TypedDict

from scripts.codegen.content_census import COMMAND, output_fields, problems
from server.code.api.models_status import CodeRecentCommitRow
from server.knowledge.api.models_catalog import SourceCardSummary
from server.knowledge.api.models_knowledge import KnowledgeAddInput
from server.memory.api.models_facts import FactRow
from server.operations import content
from server.operations.content import (
    CONTENT,
    EXTRA,
    NOT_CONTENT_NAMES,
    NOT_CONTENT_SUFFIXES,
    REASONS,
    ContentTag,
    classify,
    content_fields,
    field_key,
    unclassified,
)
from server.operations.content_census import NOT_CONTENT
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME

# The read ops whose answers must stay content, so no review of their fields can take
# them out of what a reader's permission governs.
REQUIRED_CONTENT_OPS = frozenset({
    "search.query", "knowledge.search", "knowledge.list", "knowledge.get", "knowledge.query",
    "insights.query", "memory.search", "memory.get", "memory.get_by_id", "memory.list",
    "memory.history", "memory.record.query", "memory.record.history", "memory.ask",
    "context.pack", "code.search", "code.read", "code.grep", "code.first_build",
    "code.backport_gap", "code.backport_gaps", "conflicts.list", "namespace.guide_get",
    "knowledge.corrections.list", "stewardship.get", "assistant.ask",
    # A card describes a mirrored source's items; live rows are upstream content.
    "knowledge.catalog", "live.query",
    # A draft quotes the guide, tags, names and code symbols it rests on.
    "namespace.tune",
})  # fmt: skip

# The content paths each of those ops must keep, whatever a review decides about the
# other fields. A renamed model field fails here, and its path changes with it.
REQUIRED_CONTENT_PATHS: Mapping[str, frozenset[str]] = {
    "knowledge.catalog": frozenset({"sources[].description", "sources[].items[].description"}),
    # A plane's hit keeps its text in keys the hit does not declare.
    "search.query": frozenset({f"memory.results[].{EXTRA}"}),
    # A call, a handle page and a reduction all answer their rows there.
    "live.query": frozenset({"calls[].rows"}),
    "namespace.tune": frozenset(
        {
            "proposals[].title",
            "proposals[].current",
            "proposals[].proposed",
            "proposals[].limits",
            "proposals[].evidence.code_symbols[].path",
            "proposals[].evidence.code_symbols[].qualified_name",
        }
    ),
}

# A code op whose answer holds no code, summary or answer, and why.
CODE_NO_CONTENT: Mapping[str, str] = {
    "code.agent_sessions": "answers session ids, clients and namespaces",
    "code.calibrate": "answers the search thresholds measured on the index",
    "code.coverage": "answers what the index covers: languages, tiers and times",
    "code.coverage.unwatch": "answers the commit and the inbox no longer watched",
    "code.hook_events": "answers how many hook events were recorded or dropped",
    "code.outcome": "answers whether the outcome was recorded",
    "code.paths_ingest": "answers the shipment batch's progress",
    "code.paths_status": "answers the shipment batch's state, the entry's shape and its stamps",
    "code.refresh": "answers the head commit before and after",
    "code.reindex": "answers the head commit before and after",
    "code.repo.add": "answers the repository's names, remote and index stage",
    "code.repo.add_branch": "answers the repository's names, remote and index stage",
    "code.repo.remote_branches": "answers the remote's branch names",
    "code.repo.remove": "answers what was removed and the erasure id",
    "code.repo.remove_all": "answers each branch removed or refused, by name and error code",
    "code.repo.set_access": "answers the repository's classification and join policy",
    "code.repo.set_pr_decisions": "answers the pull request settings and their effects",
    "code.repo.set_source": "answers the tracker namespaces the repository reads",
    "code.repo_group.delete": "answers the group's name and its members",
    "code.scip_ingest": "answers the upload batch's progress",
    "code.scip_status": "answers the upload batch's state",
}


@pytest.fixture
def fresh_cache() -> Iterator[None]:
    """A test that edits the census clears the verdicts cached meanwhile."""
    yield
    content._verdicts.cache_clear()
    content._holds_content.cache_clear()


def test_every_string_field_of_an_output_is_classified() -> None:
    missing = sorted(
        {
            f"{v.key} ({op.name}: {v.path})"
            for op in ALL_OPERATIONS
            for v in unclassified(op.output_model)
        }
    )
    assert not missing, (
        "tag each field `Annotated[..., CONTENT]` in its model when a document, memory, "
        f"record, code file or upstream wrote it, else run {COMMAND} and give it a reason:\n"
        + "\n".join(missing)
    )


def test_a_content_field_marks_its_op() -> None:
    for op in ALL_OPERATIONS:
        assert op.returns_content == bool(content_fields(op.output_model)), op.name


def test_required_read_ops_return_content() -> None:
    assert REQUIRED_CONTENT_OPS <= set(OPERATIONS_BY_NAME), REQUIRED_CONTENT_OPS - set(
        OPERATIONS_BY_NAME
    )
    without = sorted(n for n in REQUIRED_CONTENT_OPS if not OPERATIONS_BY_NAME[n].returns_content)
    assert not without, f"these reads answer no content field: {without}"
    for name, paths in REQUIRED_CONTENT_PATHS.items():
        assert name in REQUIRED_CONTENT_OPS
        lost = paths - set(content_fields(OPERATIONS_BY_NAME[name].output_model))
        assert not lost, f"{name} no longer answers {sorted(lost)} as content"


def test_every_code_op_returns_content_or_says_why() -> None:
    code_ops = {op.name: op for op in ALL_OPERATIONS if op.name.startswith("code.")}
    silent = sorted(
        n for n, op in code_ops.items() if not op.returns_content and n not in CODE_NO_CONTENT
    )
    assert not silent, f"tag their content fields, or name them in CODE_NO_CONTENT: {silent}"
    for name, why in CODE_NO_CONTENT.items():
        assert name in code_ops, f"CODE_NO_CONTENT names {name}, which is not a code op"
        assert why.strip(), name
        assert not code_ops[name].returns_content, f"{name} answers content: drop it"


def test_the_census_names_live_unclassified_fields_only() -> None:
    assert not problems(NOT_CONTENT, output_fields())


def test_the_census_refuses_a_bad_entry() -> None:
    fields = output_fields()
    tagged = next(k for k, v in fields.items() if v.why == "tag")
    named = next(k for k, v in fields.items() if v.why == "name")
    reviewed = next(iter(NOT_CONTENT))
    for bad in (
        {"server.nowhere:Gone.field": "id"},  # no such field
        {tagged: "id"},  # content is a tag, never an entry
        {named: "?"},  # not reviewed
        {reviewed: "because"},  # no such reason
        {reviewed: "not_content: "},  # no words for why
    ):
        assert problems(bad, fields), bad
    assert not problems({reviewed: "not_content:the request's filter, echoed"}, fields)


class _Colour(enum.StrEnum):
    RED = "red"


class _Inner(BaseModel):
    text: str
    note: Annotated[str, CONTENT]
    shade: _Colour
    count: int
    flag: Literal["a", "b"]


class _Parent(BaseModel):
    memory_key: str
    title: str = ""


class _Entry(TypedDict, total=False, extra_items=Annotated[Any, CONTENT]):
    body: str
    seen_at: NotRequired[str]
    source: Annotated[str, CONTENT]
    origin: ReadOnly[str]


@with_config(ConfigDict(extra="allow"))
class _Open(TypedDict, total=False):
    count: int


class _Loose(BaseModel):
    model_config = ConfigDict(extra="allow")


@dataclass
class _Point:
    x: int


_Handle = NewType("_Handle", str)
# typing_extensions' alias class, which pydantic's JsonValue is made with
_Notes = typing_extensions.TypeAliasType("_Notes", list[Annotated[str, CONTENT]])  # noqa: UP040


class _Outer(_Parent):
    items: list[_Inner]
    by_key: dict[str, _Inner]
    weights: dict[str, float]
    by_rank: dict[int, float]
    again: _Inner | None = None
    lines: list[Annotated[str, CONTENT]]
    scores: Annotated[list[float], CONTENT]
    loose: dict[str, Any]
    other: str
    entries: list[_Entry]
    later: _Later | None = None  # defined below: the walk resolves it first
    raw: JsonValue = None
    notes: _Notes = []
    handle: _Handle = _Handle("")
    point: _Point | None = None
    counts: _Open | None = None
    spare: _Loose | None = None
    amount: Decimal = Decimal(0)
    day: date | None = None
    uid: UUID | None = None


class _Later(BaseModel):
    excerpt: str


@pytest.mark.filterwarnings("ignore:.*`ReadOnly` qualifier:UserWarning")
def test_the_walker_reads_tags_names_rules_and_nesting() -> None:
    assert not _Outer.__pydantic_complete__
    verdicts = {v.path: (v.verdict, v.why) for v in classify(_Outer)}
    assert verdicts == {
        "memory_key": ("not_content", "id"),
        "title": ("content", "name"),
        "items[].text": ("content", "name"),
        "items[].note": ("content", "tag"),
        # a mapping's keys are text as much as its values are
        "by_key": ("not_content", "id"),
        "weights": ("unclassified", ""),
        "lines": ("content", "tag"),
        "scores": ("content", "tag"),
        "loose": ("unclassified", ""),
        "other": ("unclassified", ""),
        "entries[].body": ("content", "name"),
        "entries[].seen_at": ("not_content", "time"),
        "entries[].source": ("content", "tag"),
        "entries[].origin": ("unclassified", ""),
        "entries[].*": ("content", "tag"),
        "later.excerpt": ("content", "name"),
        # a type the walk does not know counts as text
        "raw": ("unclassified", ""),
        "notes": ("content", "tag"),
        "handle": ("unclassified", ""),
        "point": ("unclassified", ""),
        # undeclared keys a record allows are one more field
        "counts.*": ("unclassified", ""),
        "spare.*": ("unclassified", ""),
    }
    # an inherited field keeps its declaring model's key
    assert field_key(_Outer, "title") == f"{__name__}:_Parent.title"
    assert field_key(_Outer, "other") == f"{__name__}:_Outer.other"


def test_a_census_entry_overrides_a_name_and_yields_to_a_tag(
    fresh_cache: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Card(BaseModel):
        title: str
        note: Annotated[str, CONTENT]

    monkeypatch.setitem(NOT_CONTENT, field_key(Card, "title"), "own_name")
    monkeypatch.setitem(NOT_CONTENT, field_key(Card, "note"), "own_name")
    assert {v.path: v.why for v in classify(Card)} == {"title": "own_name", "note": "tag"}
    assert content_fields(Card) == ["note"]


def test_the_rules_give_known_reasons() -> None:
    assert set(NOT_CONTENT_NAMES.values()) <= REASONS
    assert set(NOT_CONTENT_SUFFIXES.values()) <= REASONS


def _strip(tp: Any) -> Any:
    """`tp` without any content tag, at any depth."""
    origin, args = get_origin(tp), get_args(tp)
    if origin is Annotated:
        meta = [m for m in tp.__metadata__ if not isinstance(m, ContentTag)]
        inner = _strip(tp.__origin__)
        return Annotated[inner, *meta] if meta else inner
    if not args or origin is Literal:
        return tp
    bare = tuple(_strip(a) for a in args)
    return (
        functools.reduce(operator.or_, bare) if origin in (Union, types.UnionType) else origin[bare]
    )


def _untagged(model: type[BaseModel]) -> type[BaseModel]:
    fields: dict[str, Any] = {}
    for name, info in model.model_fields.items():
        bare = copy.copy(info)
        bare.metadata = [m for m in info.metadata if not isinstance(m, ContentTag)]
        fields[name] = (_strip(info.annotation), bare)
    return create_model(
        model.__name__,
        __config__=model.model_config,
        __doc__=model.__doc__,
        __module__=model.__module__,
        **fields,
    )


@pytest.mark.parametrize("model", [CodeRecentCommitRow, FactRow, SourceCardSummary])
def test_the_tag_changes_no_schema(model: type[BaseModel]) -> None:
    assert any(isinstance(m, ContentTag) for f in model.model_fields.values() for m in f.metadata)
    bare = _untagged(model)
    assert not any(
        isinstance(m, ContentTag) for f in bare.model_fields.values() for m in f.metadata
    )
    for mode in ("validation", "serialization"):
        assert model.model_json_schema(mode=mode) == bare.model_json_schema(mode=mode)


def test_the_tag_defines_no_schema_hook() -> None:
    for hook in ("__get_pydantic_core_schema__", "__get_pydantic_json_schema__"):
        assert not hasattr(ContentTag, hook)


def test_input_models_can_be_walked() -> None:
    assert {"content", "title"} <= set(content_fields(KnowledgeAddInput))
