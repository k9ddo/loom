"""knowledge.covering's wire models: the document sections that describe a file or a
symbol of a repository, nearest first, and the shapes the file hook serves them in
(memory.for_file with `include_documents`)."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.code.domain.index.remote import RepoReference
from server.core.content_tag import CONTENT
from server.knowledge.api.models_anchors import CheckStateOut, MarkOut
from server.knowledge.domain.mark_notes import WriteMode
from server.knowledge.domain.text_owner import TextOwner
from server.memory.domain.use_guidance import UseGuidance
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars


class KnowledgeCoveringInput(ReplyChars, PerItemInput):
    """The sections that describe one file or one symbol of a repository."""

    org: str
    # The session namespace; the transport checks it as a read.
    namespace: str
    # The file's path from the repository root, as the code index names it. Exactly one of
    # `path` and `symbol`.
    path: str = Field(default="", max_length=1024)
    # A qualified name (`Invoice.total`, `auth::verify`) or `path#Name`. Exactly one of
    # `path` and `symbol`.
    symbol: str = Field(default="", max_length=512)
    # The repository: its id (`repo:<10 hex>` or the 10 hex), any of its code namespaces,
    # or its owner/name or remote URL.
    repo: RepoReference = Field(min_length=1, max_length=256)
    # Other readable namespaces or collections to read beside the default scope; each is
    # checked as a read (403 for the first the caller cannot read). `@me` is your own files.
    namespaces: list[Annotated[str, Field(min_length=1, max_length=256)]] = Field(
        default_factory=list, max_length=16
    )
    # At most this many rows, nearest first (1-50, default 10).
    limit: int = Field(default=10, ge=1, le=50)


class CoveringAnchor(BaseModel):
    """The anchor that ties a section to the file or symbol."""

    # The declaration as written: `#Invoice.total`, `src/billing/**`, `validateToken`.
    declared: Annotated[str, CONTENT]
    channel: Literal["frontmatter", "inline", "automatic"]
    kind: Literal["symbol", "file", "glob"]
    # Where it resolved: the file (symbol, file) or the glob's literal prefix ('' for none).
    path: Annotated[str, CONTENT] = ""
    # A symbol's name without its module part (`Invoice.total`); '' otherwise.
    name: Annotated[str, CONTENT] = ""
    # A symbol's lines at the commit the anchor was last checked at; 0 otherwise.
    start_line: int = 0
    end_line: int = 0
    # True when it follows code changes; false for coverage only (globs, files with no
    # cited name).
    tracks: bool


class CoveringRow(BaseModel):
    """One section that describes the file or symbol, by its nearest anchor."""

    namespace: str
    source_uri: str
    title: str
    # Where the document's text is changed.
    text_owner: TextOwner
    # How lines name the section: `docs/specs/auth.md › Token validation` for a
    # repository document, else `[source_uri] Title › Heading`.
    location: Annotated[str, CONTENT]
    # The section's address (heading, or path joined with ` > `, `[2]` for a duplicate);
    # '' for the document level.
    section: Annotated[str, CONTENT]
    section_path: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # 1 unless the section is the n-th of siblings with the same heading path.
    section_ordinal: int = 1
    # The section's body hash on trunk (normalized as `section_sha256` everywhere).
    section_sha256: str
    anchor: CoveringAnchor
    # The nearest anchor's class: symbol, then file, then glob.
    rank_class: Literal["symbol", "file", "glob"]
    # The section's open mark: its code mark, or for the document level its source mark
    # when it has no code mark; the demoting one when two qualify. Null when unmarked.
    mark: MarkOut | None = None
    use_guidance: UseGuidance
    # Whether coding sessions' file hooks offer this row, and why not: its namespace is not
    # one your sessions read (`not_taken_up`), the coding agent loads the file by itself
    # (`host_loaded`), or its glob has no literal directory (`glob_without_prefix`).
    in_hook: bool
    not_in_hook: Literal["", "not_taken_up", "host_loaded", "glob_without_prefix"] = ""


class KnowledgeCoveringOutput(BaseModel):
    # The repository's id (10 hex); the request's `repo` as read when it is unknown.
    repo: str
    # Its trunk code namespace; '' when unknown or unreadable.
    code_namespace: str
    # Nearest first: symbol anchors, file anchors, then globs (longest literal prefix
    # first); inside each, marked sections first.
    rows: list[CoveringRow]
    # Readable covering sections before `limit`.
    total: int
    # The repository's check state: whether the marks follow its code.
    checked: CheckStateOut


# ---- The file hook's shapes (memory.for_file with `include_documents`) ----


class CheckoutLinesOut(BaseModel):
    """What the hook may say of a marked repository section once it compares the
    checkout's copy."""

    # The mark's latest commit (40 hex): the checkout holds it when
    # `git merge-base --is-ancestor <marking_commit> HEAD` succeeds.
    marking_commit: str
    # Names the section's text cites that no longer resolve on trunk.
    gone_names: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # The lines the hook chooses among, as it prints them: the checkout changes the
    # section; it changes it but still names a gone name (by that name); it predates the
    # commit that marked the section.
    changes: Annotated[str, CONTENT]
    still_names: Annotated[dict[str, str], CONTENT] = Field(default_factory=dict)
    predates: Annotated[str, CONTENT]


class HookDocumentRow(CoveringRow):
    """A covering row as the file hook prints it."""

    # `  - <location> (<anchor>)`, naming the writer when an agent wrote the section.
    line: Annotated[str, CONTENT]
    # `  - <location>`: the line once the session's document budget is spent.
    short_line: Annotated[str, CONTENT]
    # The section's text whole, each line indented four spaces; '' unless it is the
    # nearest row whose text holds no section with a demoting mark and it fits
    # `document_token_budget`.
    text: str = ""
    # Printed above `text` when nearer sections are marked and this row's text is shown in
    # their place: "(nearer sections are possibly stale; showing <location>)"; '' otherwise.
    substituted: Annotated[str, CONTENT] = ""
    # Who wrote the section's revision, and its source class.
    author_kind: Literal["person", "agent", "worker"] = "person"
    source_class: str = ""
    # Where to read the section: the local file and heading for a repository document,
    # else a knowledge.outline call.
    pointer: Annotated[str, CONTENT]
    # The mark's note for this reader, indented; '' when unmarked.
    note: Annotated[str, CONTENT] = ""
    # A repository document of the requested repository whose note words an open code
    # mark: that mark's checkout lines (the section's own mark first).
    checkout: CheckoutLinesOut | None = None
    # A repository document of the requested repository (a file of the caller's
    # checkout): its path from the repository root; '' otherwise.
    local_path: Annotated[str, CONTENT] = ""


class HookMarkRow(BaseModel):
    """An open mark of the repository document read."""

    location: Annotated[str, CONTENT]
    section: Annotated[str, CONTENT]
    section_path: Annotated[list[str], CONTENT] = Field(default_factory=list)
    section_ordinal: int = 1
    # The section's current trunk hash (its parse record).
    section_sha256: str
    # `  - <location>: <note>`.
    line: Annotated[str, CONTENT]
    # `  - <location>`: the line once the session's document budget is spent.
    short_line: Annotated[str, CONTENT]
    mark: MarkOut
    checkout: CheckoutLinesOut


class AnchoredSection(BaseModel):
    """A section that describes a symbol of the file read."""

    namespace: str
    source_uri: str
    section: Annotated[str, CONTENT]
    location: Annotated[str, CONTENT]
    section_path: Annotated[list[str], CONTENT] = Field(default_factory=list)
    ordinal: int = 1
    text_owner: TextOwner
    mark: MarkOut | None = None
    # How the reader changes the section's text.
    write_mode: WriteMode
    # The line before an edit of the symbol: `<location> describes <symbol> in this file`
    # and what the change asks of the section.
    edit_line: Annotated[str, CONTENT]
    # `<location> describes <symbol> in this file.`
    edit_line_short: Annotated[str, CONTENT]


class AnchoredSymbol(BaseModel):
    """A symbol of the file read that sections describe."""

    # The name without its module part, as lines print it.
    symbol: Annotated[str, CONTENT]
    qualified_name: str
    # The last component, which an edit's text is searched for.
    name: Annotated[str, CONTENT]
    # Its lines in the indexed blob.
    start_line: int
    end_line: int
    # The indexed blob of the file and the commit it was parsed at.
    blob_sha: str
    indexed_commit: str
    sections: list[AnchoredSection]


class AnchoredMoreOut(BaseModel):
    """The edit line's overflow: the call that lists every section."""

    one: str  # for one more section
    many: str  # for more, with the literal `{n}` for their number


class RepositoryDocumentsOut(BaseModel):
    """A repository whose own Markdown files are not documents."""

    repo: str  # its trunk code namespace, as `--repo` takes it
    repo_id: str  # 10 hex
    state: Literal["off"]
    can_enable: bool  # the caller administers the trunk code namespace
    # What the person is told, the same for every client; holds no instruction to an agent.
    notice: str
    # For the agent alone, never relayed: only a person turns repository documents on.
    agent_note: str
