"""The document-set filter's request fields, one type per field, so every op that takes
one validates it alike. `WholeIdentifier` also carries the field's description, the one
the tool schemas and the reference show; each op describes its other fields in the
comment above each."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field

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
# A ref a search does not serve again, as `exclude` names it: a document hit's or a
# conversation turn's `ref`, or a memory key.
SeenRef = Annotated[str, Field(min_length=1, max_length=512)]
# The most `exclude` entries a request may name: the maximum of `search_exclude_max`,
# which bounds each call at run time.
EXCLUDE_WIRE_MAX = 2000  # not a setting: the wire bound of the setting
# The date `since` and `until` compare: a document's last change, or its creation.
DateBasis = Literal["modified", "created"]
# A bounded ranking preference of a search (`prefer`): a newer passage, a passage of a
# document neither replaced nor archived, a passage of a source graded authoritative.
Preference = Literal["recent", "current", "authoritative"]
# Whether a search also ranks by a model's hypothetical answer to its query (`rewrite`).
Rewrite = Literal["off", "on"]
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
