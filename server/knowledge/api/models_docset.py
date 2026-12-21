"""The document-set filter's request fields, one type per field, so every op that takes
one validates it alike, and `DocSetSpec`, a named set of documents those fields select.
`WholeIdentifier` also carries the field's description, the one the tool schemas and the
reference show; each op describes its other fields in the comment above each."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import AwareDatetime, Field, field_validator

from server.core.input_bounds import ClosedModel
from server.core.tag_sql import BlankFreeTags

# A literal string the text must hold, in any case (1-200 characters).
LiteralText = Annotated[str | None, Field(min_length=1, max_length=200)]
WholeIdentifier = Annotated[
    bool,
    Field(
        description=(
            "With contains: match the literal only where no ASCII letter, digit, '_', '-', "
            "or '.' or ':' before a letter or digit continues it on either side; default false."
        )
    ),
]
# Whether the query's identifiers also run as whole-identifier passes (the literal leg).
LiteralPass = Literal["auto", "off"]
# What a search's literal passes did: `filter` when the request's `contains` is its
# literal, `ran` when the literal leg ran, `dropped` when it failed and the search went on
# without it.
LiteralOutcome = Literal["filter", "ran", "dropped"]
# A registered source's name, as `sources` names it.
SourceName = Annotated[str, Field(min_length=1, max_length=256)]
# The most `sources` or `kinds` entries a request may name: the maximum of
# `search_sources_max`, which bounds each call at run time.
SOURCE_FILTER_WIRE_MAX = 1000  # not a setting: the wire bound of the setting
# The date `since` and `until` compare: a document's last change, or its creation.
DateBasis = Literal["modified", "created"]
# The most `uri_prefix` entries a search takes, and the longest one.
URI_PREFIXES_MAX = 8  # not a setting: one OR arm each in every leg's statement
_URI_PREFIX_MAX_CHARS = 1024  # not a setting: a stored address is no longer


def clean_uri_prefixes(prefixes: list[str]) -> list[str]:
    """`uri_prefix` as a search reads it: each entry stripped and named once, in order. A
    blank entry or one over 1,024 characters is refused."""
    out: list[str] = []
    for p in prefixes:
        p = (p or "").strip()
        if not p:
            raise ValueError("uri_prefix entries must be non-empty")
        if len(p) > _URI_PREFIX_MAX_CHARS:
            raise ValueError("uri_prefix entries must be at most 1024 characters")
        if p not in out:
            out.append(p)
    return out


class DocSetSpec(ClosedModel):
    """The documents of one named set: those of the namespace, and the mirrored copies
    of its sources the caller may read, that every field sent keeps, as `knowledge.search`
    with `order: "recent"` keeps them. A spec with no field keeps every document."""

    # Keep documents whose text or context holds a word of this text (any word; every
    # word with `match: "all"`), 1-500 characters. Unset = no word filter.
    query: str | None = Field(default=None, min_length=1, max_length=500)
    # any: one word of `query` is enough; all: every word, at most 32.
    match: Literal["any", "all"] = "any"
    # Keep documents whose text holds this exact string, in any case (1-200 characters).
    contains: LiteralText = None
    contains_whole: WholeIdentifier = False
    # Keep documents carrying at least one of these tags, exact case (every one with
    # `tags_every`). Empty = no tag filter.
    tags: BlankFreeTags = Field(default_factory=list, fail_fast=True)
    tags_every: bool = False
    # Keep documents whose address starts with one of these prefixes, at most 8.
    uri_prefix: list[str] = Field(default_factory=list, max_length=URI_PREFIXES_MAX)
    # Keep documents of these sources, by name, their mirrored copies included; a name the
    # caller cannot read is refused (`unknown_source`). At most `search_sources_max`.
    sources: list[SourceName] = Field(default_factory=list, max_length=SOURCE_FILTER_WIRE_MAX)
    # Keep documents of sources of these kinds; with `sources`, both must hold.
    kinds: list[SourceName] = Field(default_factory=list, max_length=SOURCE_FILTER_WIRE_MAX)
    # Keep documents dated at or after this time, ISO 8601 with an offset, by `date`.
    since: AwareDatetime | None = None
    # Keep documents dated at or before this time, by `date`; one earlier than `since` is
    # refused.
    until: AwareDatetime | None = None
    # The date `since` and `until` compare: modified (the source's last change, else the
    # write time) or created (a document with no creation time is left out).
    date: DateBasis = "modified"

    @field_validator("uri_prefix")
    @classmethod
    def _clean_prefixes(cls, v: list[str]) -> list[str]:
        return clean_uri_prefixes(v)
