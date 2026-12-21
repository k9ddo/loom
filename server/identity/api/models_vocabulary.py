"""The team vocabulary a startup `context.pack` hands a coding-agent plugin, so its hooks
match prompts and files without a request: the first-token index of every term's keys,
each term's lines for this reader, and the files its code refs point at
(docs/architecture/team-vocabulary.md#the-manifest)."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel

from server.core.content_tag import CONTENT


class VocabularyKey(BaseModel):
    # The key's folded tokens after the first, which `first` is keyed by.
    rest: list[str]
    # Matches only a word written as code: one common word.
    code_only: bool
    # The term's index in `entries`.
    entry: int
    # The alias the key folds, "" for the name.
    alias: str = ""


class VocabularyManifestEntry(BaseModel):
    # '<kind>/<name>'.
    id: str
    # The term has code refs you can read: a governed definition of the same term does not
    # replace it.
    has_refs: bool
    # The line a prompt that names the term delivers, for this reader; "" past
    # `lines_complete`.
    line: Annotated[str, CONTENT] = ""
    # The line a read of one of its files delivers: no Code part; "" when it has no ref
    # you can read, or past `paths_complete`.
    file_line: Annotated[str, CONTENT] = ""
    # The tokens of each line, counted as the pack counts them.
    tokens: int = 0
    file_tokens: int = 0


class VocabularyManifest(BaseModel):
    version: Literal[1] = 1
    # The block's first two lines.
    label: str
    lead: str
    entries: list[VocabularyManifestEntry]
    # First folded token -> the keys starting with it, longest first.
    first: dict[str, list[VocabularyKey]]
    # '<repo_id>:<path>' -> the entries whose readable refs point at the file, at their
    # current or their declared place.
    paths: Annotated[dict[str, list[int]], CONTENT]
    # Every term's keys are here; false past the keys' byte bound.
    complete: bool
    # Every term here carries its lines; false past the lines' byte bound.
    lines_complete: bool
    # Every readable ref's file is here; false past the paths' byte bound.
    paths_complete: bool
    # The tokens a prompt's block may use, its label and lead included.
    prompt_tokens: int
