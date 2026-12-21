"""The evidence a search hit carries beside its text: when the item was created, how far
its source is graded to be relied on, how it matched, where its text sits in the
document a fetch serves, where the copy came from and the hit's stable ref; and what a
fetch served of a document's text (`FetchEvidence`).

A value Loom does not know is null, never a guess, and no time before 1971 is served:
an upstream that sends 0 for an unknown time, or a stored epoch, reads null.

No I/O: every plane's domain and api code may import this module.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any, Literal, get_args

from pydantic import BaseModel, Field

from server.core.read_envelope import NextCall

# An admin's grade of how far readers may rely on a source.
Authority = Literal["primary", "authoritative", "corroborating", "unrated"]
# How much of the item a reply holds: a hit is a passage found, never the whole item.
EvidenceLevel = Literal["discovery", "complete", "partial"]
# How a hit matched the request: the literal string, the query's words, its meaning, an
# identifier the query names, the item's title.
MatchedBy = Literal["literal", "words", "meaning", "key", "title"]
# The order `matched_by` lists its kinds in, the most exact first.
MATCH_ORDER: tuple[MatchedBy, ...] = get_args(MatchedBy)
# No served time is earlier than this: an earlier one is an unknown time written as 0.
EPOCH_FLOOR = datetime(1971, 1, 1, tzinfo=UTC)
REF_PREFIX = "doc:"
_REF_HEX = 24  # not a setting: 96 bits of a hit ref's digest
_HIT_REF = re.compile(rf"{REF_PREFIX}[0-9a-f]{{{_REF_HEX}}}")
# Why a copy folded into a hit: the same chunk text, the same link at its source at the
# same chunk, or a document the hit's document replaces.
FoldReason = Literal["same_text", "same_link", "replaced"]


class SyncedFrom(BaseModel):
    """Where a hit's copy came from: the source that wrote it, read once per page."""

    # The source's name in the hit's namespace; a repository's documents are named
    # `repo:<id>`.
    name: str = ""
    # The kind of origin: the source's kind (`gdrive`, `slack`, ...), the reader an
    # assigned worker ran, `mcp_mapped` for an MCP worker copy, `repo_file` for a
    # repository's file.
    kind: str = ""
    # The host's id of the document: what the host's own read tool takes (an MCP worker
    # copy's selected resource id).
    document_id: str = ""
    # How old the copy's text is at most, ISO UTC: when the source last confirmed the copy
    # current (its last turn without an error, a channel's last listing, an assigned
    # source's last verified turn, an MCP worker copy's last matching read). '' when no
    # turn has, the source's sync state could not be read, or the origin keeps no such
    # time.
    synced_at: str = ""
    # The worker subject that uploaded the copy; '' for any other copy.
    uploaded_by: str = ""


class Alternate(BaseModel):
    """A copy of a hit's passage the search folded into the hit: one the caller reads, at
    another address."""

    # The copy's own hit ref, which `exclude` takes.
    ref: str
    namespace: str
    source_uri: str
    # The copy's document title; '' when it has none or its row was not read.
    title: str = ""
    # Where the copy came from, for a copy a source wrote; null for any other.
    synced_from: SyncedFrom | None = None
    why: FoldReason


class TextRange(BaseModel):
    """A span of the text `knowledge.get` serves of a document: where a hit's text sits,
    or what a read served. Characters count from 0, `char_end` exclusive, and lines from
    1, both ends inclusive."""

    char_start: int = Field(ge=0)
    char_end: int = Field(ge=0)
    # Null for a chunk whose metadata records no `line_start`, and for a span that holds
    # no character.
    line_start: int | None = Field(default=None, ge=1)
    line_end: int | None = Field(default=None, ge=1)


class FetchEvidence(BaseModel):
    """What a document read served of the text: where it is held, how long the text is,
    the span `content` holds and whether the pages read cover all of it."""

    # The namespace the document is read in: for a mirrored copy, the reader's.
    namespace: str | None = None
    # Characters in the whole text the read serves from: without the passages the
    # original hid, or with them under `include_hidden`.
    body_total: int | None = Field(default=None, ge=0)
    # How many lines the whole text holds, split at each line feed.
    line_count: int | None = Field(default=None, ge=0)
    # The span `content` holds in that text; its lines are null when it holds no
    # character.
    range: TextRange | None = None
    # True when the pages of this read, this one included, cover the whole text of one
    # version: the span starts at 0, this page ends at `body_total`, and every page read
    # the same version.
    complete: bool | None = None
    # `complete` when `complete` is true, else `partial`.
    evidence: Literal["complete", "partial"] | None = None


def as_partial(page: Mapping[str, Any]) -> dict[str, Any]:
    """`page`, a dumped `FetchEvidence` answer, once a cut has left out part of the text it
    served: its pages no longer cover the whole text."""
    return {**page, "complete": False, "evidence": "partial"}


class AuthorRef(BaseModel):
    """One author of a hit's passage: who wrote or said it, when, and its link."""

    name: str
    # ISO UTC; null when unknown.
    at: str | None = None
    # The passage's own link (a chat message); null when it has none.
    permalink: str | None = None


class Evidence(BaseModel):
    """The evidence fields of a search hit."""

    # The hit's stable ref: the same namespace, address, chunk and document version give
    # the same ref on every search. It names no stored or mirror address.
    ref: str = ""
    # When the item was created at its source, ISO UTC; null when the source does not say.
    created_at: str | None = None
    # How far readers may rely on the hit's source, as its namespace's admin graded it;
    # `unrated` for a source with no grade and for a hit no source wrote.
    authority: Authority = "unrated"
    # `discovery`: the hit is a passage found by a search, not the whole item.
    evidence: EvidenceLevel = "discovery"
    # How the hit matched, the most exact first (`literal`, `words`, `meaning`, `key`,
    # `title`); empty for a hit of a listing by date with no query words and no literal.
    matched_by: list[MatchedBy] = Field(default_factory=list)
    # Where the hit's text sits in the text `knowledge.get` serves of its document; null
    # when the chunk records no place (an ingested file's chunk, placed by its locator),
    # or when a passage that read leaves out comes before the chunk's end.
    text_range: TextRange | None = None
    # The score the reranker gave the hit; null when no reranker ordered it, or the
    # reranker gives no score (`builtin:openai` orders without one).
    rerank_score: float | None = None
    # What ordered the hit: `fusion`, or `rerank:<name>` for a hit the reranker ordered;
    # null on a search ordered by date.
    ranked_by: str | None = None
    # The read that opens the hit's whole document.
    next: NextCall | None = None


def clean_time(value: datetime | None) -> datetime | None:
    """`value` in UTC (a naive one is taken as UTC); None for None, for a time before
    EPOCH_FLOOR and for one whose offset moves it past the range of `datetime` (a stored
    value is never trusted on the way out)."""
    if value is None:
        return None
    try:
        at = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    except OverflowError:
        return None
    return at if at >= EPOCH_FLOOR else None


def clean_iso(value: object) -> str | None:
    """`value`, a time or its ISO 8601 text, as ISO 8601 in UTC (`clean_time`); None for
    anything that is no time."""
    if isinstance(value, str) and value:
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    at = clean_time(value)
    return at.isoformat() if at is not None else None


def hit_ref(namespace: str, source_uri: str, chunk: int, doc_version: int) -> str:
    """The ref of the hit at this namespace, address, chunk and document version:
    `doc:` and 24 hex characters of a digest over the four."""
    key = json.dumps([namespace, source_uri, chunk, doc_version], separators=(",", ":"))
    return REF_PREFIX + hashlib.sha256(key.encode()).hexdigest()[:_REF_HEX]


def is_hit_ref(text: str) -> bool:
    """Whether `text` has the form of a `hit_ref`. A ref is a digest: it names its hit
    only to a search that serves the hit again."""
    return _HIT_REF.fullmatch(text) is not None


def ordered_matches(found: Iterable[str]) -> list[MatchedBy]:
    """The match kinds of `found`, each once, in MATCH_ORDER; a value that is none is
    left out."""
    held = set(found)
    return [kind for kind in MATCH_ORDER if kind in held]


__all__ = [
    "EPOCH_FLOOR",
    "MATCH_ORDER",
    "REF_PREFIX",
    "Alternate",
    "AuthorRef",
    "Authority",
    "Evidence",
    "EvidenceLevel",
    "FetchEvidence",
    "FoldReason",
    "MatchedBy",
    "SyncedFrom",
    "TextRange",
    "as_partial",
    "clean_iso",
    "clean_time",
    "hit_ref",
    "is_hit_ref",
    "ordered_matches",
]
