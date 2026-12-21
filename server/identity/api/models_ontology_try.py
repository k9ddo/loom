"""namespace.try_ontology: which team vocabulary terms a prompt, or a read of a file,
would give an agent, with the exact text, and the line of a term as an edit would leave
it (docs/features/team-vocabulary.md#try-a-prompt)."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.core.content_tag import CONTENT
from server.core.input_bounds import ClosedModel
from server.identity.api.models_namespace_catalog import (
    _OntologyKind,
    _OntologyStatus,
    _Spelling,
)
from server.identity.domain.code_refs import REF_TEXT_MAX
from server.identity.domain.relations import ALIASES_MAX
from server.identity.domain.vocabulary import CODE_REFS_MAX, USAGE_NOTES_MAX
from server.operations.reply_shape import ReplyResume


class TryEntry(ClosedModel):
    # The fields of namespace.register_ontology that make the line, with its limits. A
    # field not sent takes the stored entry's value, as a register would keep it.
    kind: _OntologyKind
    name: str = Field(min_length=1, max_length=200)
    status: _OntologyStatus | None = None
    description: str | None = None
    usage_notes: str | None = Field(default=None, max_length=USAGE_NOTES_MAX)
    code_refs: list[Annotated[str, Field(min_length=1, max_length=REF_TEXT_MAX)]] | None = Field(
        default=None, max_length=CODE_REFS_MAX
    )
    transitive: bool | None = None
    # The aliases as the edit leaves them; they make no part of the line, only `code_only`.
    aliases: list[_Spelling] | None = Field(default=None, max_length=ALIASES_MAX)


class NamespaceTryOntologyInput(ReplyResume):
    """Show which team vocabulary terms a prompt, or a read of a file, would give an
    agent, with the exact text, as the coding-agent plugins and context.pack deliver
    them. Reads no memory, so a governed definition that would replace a term without
    code refs is not shown."""

    org: str
    namespace: str
    # The prompt to try, at most 2000 characters.
    prompt: str = Field(default="", max_length=2000)
    # A repository-relative path an agent reads; empty for none.
    file_path: str = Field(default="", max_length=1000)
    # The repository of file_path, any form --repo takes; empty: the namespace's one
    # repository you can read.
    repo: str = Field(default="", max_length=500)
    # Entry ids ('<kind>/<name>') already delivered in this session, left out of both
    # blocks, at most 200.
    seen: list[Annotated[str, Field(max_length=420)]] = Field(default_factory=list, max_length=200)
    # An entry as an edit would leave it, rendered without saving anything: its line, its
    # per-file line and their tokens. Sent alone, without prompt or file_path.
    entry: TryEntry | None = None


class _TriedEntry(BaseModel):
    id: str
    name: str
    # How it matched: "name" or "alias:<alias>" in `matched`; "file" in `file_matched`.
    why: str
    line: Annotated[str, CONTENT]
    tokens: int


class _SkippedEntry(BaseModel):
    id: str
    name: str
    # common_word_guard: the prompt writes a common word in prose; over_budget: the line
    # does not fit budget_tokens; entry_cap: past the 5 terms a prompt delivers.
    reason: Literal["common_word_guard", "over_budget", "entry_cap"]
    # With common_word_guard: the key the guard held, "name" or "alias:<alias>", the
    # first one in the prompt.
    why: str = ""
    # With common_word_guard: true when no name or alias of the term matches plain prose
    # (each is a single common word), false when another of them does.
    code_only: bool = False


class TryPreview(BaseModel):
    # The line a prompt that names the entry delivers, its Code part as a block of this
    # one entry prints it (the refs listed when no form fits), and its tokens.
    line: Annotated[str, CONTENT]
    tokens: int
    # "full": the refs are listed; "count": they do not fit the budget and the line says
    # "Code: n refs; read them with ..."; "none": no ref you can read.
    code: Literal["full", "count", "none"]
    # The line an agent reading one of the entry's files gets (no Code part), and its
    # tokens.
    file_line: Annotated[str, CONTENT]
    file_tokens: int
    # Whether agents are told the entry: accepted, with notes or refs, delivery on,
    # within vocabulary_entries_max, and a line that fits budget_tokens. False with `why`:
    # "pending", "retired", "no_notes_or_refs", "delivery_off", "over_cap" or
    # "over_budget".
    delivered: bool
    why: str = ""
    # True when the name and every alias are each one common word: a prompt matches the
    # entry only when it writes the word as code, and a file read through its refs.
    code_only: bool = False
    # The sent refs as the server resolved them, display and id form, in order.
    code_refs: Annotated[list[str], CONTENT] = Field(default_factory=list)
    code_refs_declared: Annotated[list[str], CONTENT] = Field(default_factory=list)


class NamespaceTryOntologyOutput(BaseModel):
    # The prompt's delivery: the terms the prompt hook gives the agent, within
    # budget_tokens.
    matched: list[_TriedEntry] = Field(default_factory=list)
    # Terms the prompt names that are not delivered, with the reason. A governed
    # definition that replaces a term without code refs is not listed: that needs a
    # memory search, which this op does not make.
    skipped: list[_SkippedEntry] = Field(default_factory=list)
    # The exact block an agent would read after the prompt, "" for none.
    text: str = ""
    tokens: int = 0
    # With file_path: what the agent then gets when it opens that file, apart from the
    # prompt's block: the terms whose code refs point at it (at most 3), less the ones the
    # prompt's block delivered, each line without its Code part; the exact block and its
    # tokens. Its limits are the file hook's (3 lines, each at most 200 tokens), not
    # budget_tokens.
    file_matched: list[_TriedEntry] = Field(default_factory=list)
    file_text: Annotated[str, CONTENT] = ""
    file_tokens: int = 0
    # False when delivery is off on this server (vocabulary_section_tokens is 0).
    enabled: bool
    # How many entries this namespace delivers (accepted, with notes or refs, up to
    # vocabulary_entries_max); 0 when none.
    entries: int = 0
    # Deliverable entries past vocabulary_entries_max, which agents are not told.
    capped: int = 0
    # The tokens a prompt's block may use, label and lead included.
    budget_tokens: int = 0
    # With `entry`: what an agent would read for it; null otherwise.
    preview: TryPreview | None = None
