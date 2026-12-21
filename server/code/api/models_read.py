"""Read exact UTF-8 source ranges from indexed Git files."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field

from server.code.api.models_common import _CodeIdentity, _LessonsOut, _ResultLessons
from server.code.domain.bundle import (
    DEFAULT_BUDGET,
    HTTP_MAX,
    MCP_FILL,
    MCP_MAX,
    MIN_BUDGET,
)
from server.code.domain.units import TOKENIZER_NOTE
from server.core.content_tag import CONTENT
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

# not a setting: the request schema publishes this string length.
CODE_READ_RANGE_TEXT_MAX_CHARS = 1024
# not a setting: the request schema publishes this batch size.
CODE_READ_MAX_RANGES = 32
# A bundle's files are the indexed ones; a checkout may differ.
BUNDLE_LOCAL_NOTE = "Files that differ locally from as_of must be read locally."

_FilePath = Annotated[str, Field(min_length=1, max_length=1024)]
_SourceLine = Annotated[int, Field(ge=1, lt=2**32)]
_RangeText = Annotated[str, Field(max_length=CODE_READ_RANGE_TEXT_MAX_CHARS)]
_RangePair = Annotated[list[_SourceLine], Field(min_length=2, max_length=2)]


class CodeReadRangeInput(BaseModel):
    path: _FilePath
    start_line: _SourceLine
    end_line: _SourceLine | None = None


class CodeReadInput(_CodeIdentity, _ResultLessons, ReplyChars, PerItemInput):
    # Inclusive one-based ranges as path:start-end strings, objects with path and line
    # bounds, or [start, end] pairs sharing the top-level path.
    ranges: (
        Annotated[list[_RangeText], Field(max_length=CODE_READ_MAX_RANGES)]
        | Annotated[list[CodeReadRangeInput | _RangeText], Field(max_length=CODE_READ_MAX_RANGES)]
        | Annotated[list[_RangePair], Field(max_length=CODE_READ_MAX_RANGES)]
    ) = Field(default_factory=list)
    # Repository-relative file for a single range or a batch of line pairs.
    path: _FilePath | None = None
    # First line of a single range, one-based.
    start_line: _SourceLine | None = None
    # Inclusive last line, defaulting to start_line.
    end_line: _SourceLine | None = None
    prefix: str | None = Field(
        None,
        max_length=1024,
        description=(
            "Path prefix to read as one bundle ('' = whole repository); not with path or ranges."
        ),
    )
    token_budget: int | None = Field(
        None,
        ge=MIN_BUDGET,
        le=HTTP_MAX,
        description=(
            f"Bundle cap in estimated tokens: default {DEFAULT_BUDGET}; over MCP at most "
            f"{MCP_MAX} and the reply budget, filled to {MCP_FILL:.0%}."
        ),
    )
    count_only: bool = Field(
        False,
        description=(
            "With prefix: token counts per child directory and whether the bundle fits, no source."
        ),
    )


class CodeReadWindow(BaseModel):
    start_line: int
    end_line: int
    text: str


class CodeReadRange(BaseModel):
    path: Annotated[str, CONTENT]
    start_line: int
    end_line: int
    status: Literal["complete", "partial", "not_indexed", "out_of_range", "unavailable"]
    indexed_commit: str = ""
    windows: list[CodeReadWindow] = Field(default_factory=list)


class BundleFile(BaseModel):
    path: Annotated[str, CONTENT]
    # The indexed blob the text is, so a checkout can tell whether its file differs.
    blob: str
    # `full`: the whole file. `outline`: one `<start>-<end> <kind> <name><signature>` line
    # per declaration, then each carried body after a `--- body <start>-<end> <name>
    # (fan-in <n>)` line.
    mode: Literal["full", "outline"]
    tokens: int
    text: str


class BundleLeftOut(BaseModel):
    path: Annotated[str, CONTENT]
    # The whole file's estimated tokens.
    tokens: int
    # `budget`: it did not fit; `unreadable`: its source could not be read here (a
    # notebook, a file past the per-file read cap, a generated file the index declares
    # without its text, a row without a blob id, no mirror on this server, a blob the read
    # did not return, or a blob that is not UTF-8) and the bundle holds no outline of it.
    reason: Literal["budget", "unreadable"] = "budget"


class BundleBlock(BaseModel):
    summary: str
    files: list[BundleFile]
    # In path order, up to the room the bundle keeps for them (at most 500).
    left_out: list[BundleLeftOut] = Field(default_factory=list)
    # Every left-out file, listed or not.
    left_out_count: int = 0
    # An upper bound on the reply's estimated tokens, never over the effective budget:
    # `budget` x `fill`, and over MCP at most 12000.
    total_tokens: int
    budget: int
    fill: float
    tokenizer: str = TOKENIZER_NOTE
    local_note: str = BUNDLE_LOCAL_NOTE


class CountChild(BaseModel):
    # A child directory ending in `/`; the prefix's own directory holds its direct files.
    dir: Annotated[str, CONTENT]
    files: int
    tokens: int


class CountBlock(BaseModel):
    # Every file under the prefix whole, estimated as a bundle costs it.
    total_tokens: int
    files: int
    # Most tokens first, at most 200.
    children: list[CountChild] = Field(default_factory=list)
    children_more: int = 0
    budget: int
    # Whether every file whole fits the effective budget (`budget` x 0.85 over MCP, at most
    # 12000) by its size estimate, the scope is within 2000 files and holds no file a
    # bundle does not read whole (a notebook, a file past the per-file read cap, a
    # generated file the index declares without its text, a row without a blob id), and
    # the budget leaves a bundle room for its own fields (else the bundle is a 422). A
    # bundle then reads each whole, given its source; a file whose JSON-escaped text runs
    # longer than the estimate (tabs, quotes, non-ASCII) can still come back as an outline.
    fits: bool


class CodeReadOutput(_LessonsOut):
    # Empty for a bundle or a count.
    results: list[CodeReadRange]
    as_of: dict[str, Any]
    # Joins this read to the code trace and request ledger.
    trace_run_id: str = ""
    # `prefix`: the scope bundle; a scope past 2000 files gives `counts` and no files.
    bundle: BundleBlock | None = None
    # `count_only`, or a scope past 2000 files.
    counts: CountBlock | None = None
