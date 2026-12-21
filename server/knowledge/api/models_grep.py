"""knowledge.grep's wire models: every line of the readable namespaces' documents that
matches a pattern, a page at a time."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.core.content_tag import CONTENT
from server.knowledge.api.models_knowledge import NamedNamespaces
from server.operations.arguments import PerItemInput
from server.operations.base import MCP_HIDDEN
from server.operations.reply_shape import ReplyChars


class KnowledgeGrepInput(ReplyChars, PerItemInput):
    """Every line of the namespace's documents that matches a pattern, in path and line order."""

    org: str
    namespace: str
    # The text to find in a line: a literal string, or an RE2 regular expression with
    # `mode: "regex"`; a line never holds its line break.
    pattern: str = Field(min_length=1, max_length=500)
    # `literal` (the default) matches `pattern` as written; `regex` reads it as RE2, which has
    # no backreferences or lookaround.
    mode: Literal["literal", "regex"] = "literal"
    # Only documents whose source_uri starts with one of these prefixes (up to 8); empty
    # greps every document.
    uri_prefix: list[str] = Field(default_factory=list, max_length=8)
    # Also grep these readable namespaces (or `@me`), each checked as a read; empty greps
    # `namespace` alone.
    namespaces: NamedNamespaces = Field(default_factory=list)
    # Match regardless of case, as RE2's (?i) folds it; default false.
    ignore_case: bool = False
    # Lines to return before and after each matching line, 0 to 3; default 0.
    context: int = Field(default=0, ge=0, le=3)
    # At most this many matching lines a call (1-1,000, default 100); `next_cursor` continues.
    limit: int = Field(default=100, ge=1, le=1000)
    # The `next_cursor` of the call before, sent with the same pattern, mode, ignore_case,
    # uri_prefix, namespaces and include_hidden.
    cursor: str | None = None
    # Hidden text
    # Also grep the passages the original file hid; each line in one says why in `hidden`.
    # A person's token over HTTP only; refused to agents and over MCP.
    include_hidden: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)


class GrepLine(BaseModel):
    # The namespace that holds the document.
    namespace: str
    # The document's address.
    source_uri: str
    # The line's number, from 1, as knowledge.get `lines` counts it.
    line: int
    # The line without its line break; a line over 500 characters is cut around the match
    # and marked with "…".
    text: str
    # The lines just before it, in order, at most `context`; a line this answer already
    # returned is not repeated.
    context_before: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # The lines just after it, at most `context`, stopping before the next matching line.
    context_after: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # Why the original hid the passage the line lies in (`hidden_slide`, `hidden_sheet`;
    # any reason with include_hidden); '' for none.
    hidden: str = ""


class KnowledgeGrepOutput(BaseModel):
    # Matching lines in path order (namespace, then source_uri), then line order.
    lines: list[GrepLine]
    # True when the call stopped before the end (its `limit`, or the time and bytes one call
    # may spend): send `next_cursor` as `cursor` to go on; an empty page can be truncated.
    truncated: bool
    # Documents whose text this call examined; a document the caller cannot read is never
    # counted.
    scanned_documents: int
    # The cursor of the next page; null when the scan reached the end.
    next_cursor: str | None = None
