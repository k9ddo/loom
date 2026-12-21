"""Wire models of `code.draft_doc`: a cited document of a directory, a file or a tree of
modules, drafted from the code index and held as a draft until a person publishes it; and
of `code.draft_targets`, the scopes Explore offers to draft for a file. Field order is
reply order."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field

from server.code.api.models_common import _KeepsNamedNamespace
from server.code.domain.draft_doc import DraftTargetKind
from server.code.domain.index.remote import RepoReference
from server.core.content_tag import CONTENT
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

# Why a tree call stopped before its bound: a drafts cap; '' none.
Stopped = Literal["", "author_drafts_max", "namespace_drafts_max"]


class CodeDraftDocInput(_KeepsNamedNamespace, PerItemInput):
    """Draft a cited document of a directory, a file or a tree of modules."""

    org: str = Field(
        default="",
        max_length=128,
        description="Your org; '' takes the deployment's code org (LOOM_CODE_ORG).",
    )
    namespace: str = Field(
        default="",
        max_length=256,
        description="The namespace written to; '' (default) is the repository's trunk, where "
        "a maintainer publishes them; an SDK Agent sends its own namespace unless you send ''.",
    )
    repo: RepoReference = Field(
        default="",
        max_length=512,
        description="The repository: owner/name, host/owner/name, repo:<id>, a git remote or "
        "one of its code namespaces; '' takes the MCP connection's code scope "
        "(X-Loom-Code-Scope); required otherwise.",
    )
    path: str = Field(
        default="",
        max_length=1024,
        description="A directory (its files and those under it) or a file of the repository; "
        "'' or '.' (default) is the root.",
    )
    tree: bool = Field(
        default=False,
        description="Draft one document per module under `path`, then an index page, "
        "`max_documents` a call; resume with `cursor`.",
    )
    max_documents: int = Field(
        default=10,
        ge=1,
        le=20,
        description="Documents considered this call (drafted, unchanged, skipped or edited), "
        "1 to 20 (default 10).",
    )
    cursor: str | None = Field(
        default=None,
        max_length=2048,
        description="The next_cursor of the previous call of this tree, to resume after its "
        "last module.",
    )
    again: bool = Field(
        default=False,
        description="Draft even a document whose last draft a person rejected at these same "
        "inputs; acts on every document of the call, so send it for one path.",
    )
    replace_edits: bool = Field(
        default=False,
        description="Draft over a published document people edited since its last draft; "
        "acts on every document of the call, so send it for one path.",
    )


class DraftDocRejection(BaseModel):
    # Who rejected it, as the review names a person or agent: "alice (person)".
    by: str
    # When, ISO 8601 UTC.
    at: str
    # The reject note.
    note: Annotated[str, CONTENT]


class DraftDocRow(BaseModel):
    # The document's address in `namespace`.
    source_uri: str
    # The directory or file it covers; '' is the root.
    path: Annotated[str, CONTENT]
    # draft: a draft was written; unchanged: its inputs match an open draft or the live
    # document, nothing written; skipped: see skip_reason; edited_since_draft: people
    # edited the live document since its last draft, nothing written.
    outcome: Literal["draft", "unchanged", "skipped", "edited_since_draft"]
    # 'rejected' when a person rejected a draft at these inputs (see `rejected`); ''.
    skip_reason: Literal["", "rejected"] = ""
    # With skip_reason 'rejected': who, when and why.
    rejected: DraftDocRejection | None = None
    # The draft written, or the one still waiting for review; '' none.
    draft_id: str = ""
    # Fact lines in the written draft.
    facts: int = 0
    # Citations the verifier checked for it.
    citations_checked: int = 0
    # Lines dropped because their citation failed.
    citations_dropped: int = 0
    # Where its Purpose came from; '' when nothing was drafted.
    purpose_from: Literal["", "docstring", "readme", "model", "none"] = ""
    # Model spend for its purpose, USD.
    cost_usd: float = 0.0
    # Where a person reviews the draft; '' none.
    review_url: str = ""
    # For skipped and edited_since_draft: the one-path command that drafts it anyway.
    command: str = ""
    # One sentence for the agent to relay to the user.
    note: str


class CodeDraftDocOutput(BaseModel):
    # The namespace written to.
    namespace: str
    # The repository, owner/name.
    repo: str
    # One row per document considered, in path order; the index page last.
    documents: list[DraftDocRow] = Field(default_factory=list)
    # The indexed head the drafts describe (branch, commit, indexed_at, stale, ...).
    as_of: dict[str, Any] = Field(default_factory=dict)
    # Pass as `cursor` to continue the tree; None when it is done.
    next_cursor: str | None = None
    # Modules of the tree not considered yet; a lower bound with `remaining_lower_bound`.
    remaining: int = 0
    # True when more than 2,000 modules lay past the call's cursor, where the count stops:
    # `remaining` is then a lower bound.
    remaining_lower_bound: bool = False
    # Why the call stopped before its bound: a drafts cap; '' none.
    stopped: Stopped = ""
    # Parts left out: purpose_model_skipped, files_truncated, called_by_unread,
    # calls_into_unread, tests_unread, decisions_truncated, protected_skipped and
    # paths_refused_skipped. A tree passes over a document a person protected against
    # agents' writes, and a module whose path a document's `paths` entry cannot hold.
    degraded: list[str] = Field(default_factory=list)
    # Model spend of the call, USD.
    cost_usd: float = 0.0


# Whether a draft of a target waits for review, as its reader may know.
DraftTargetState = Literal["none", "waiting", "unknown"]


class CodeDraftTargetsInput(ReplyChars, PerItemInput):
    """The scopes Explore offers to draft for the file a person views."""

    org: str = Field(
        default="",
        max_length=128,
        description="Your org; '' takes the deployment's code org (LOOM_CODE_ORG).",
    )
    repo: RepoReference = Field(
        min_length=1,
        max_length=512,
        description="The repository: owner/name, host/owner/name, repo:<id>, a git remote or "
        "one of its code namespaces.",
    )
    path: str = Field(
        min_length=1,
        max_length=1024,
        description="The file viewed, from the repository root, as the code index names it.",
    )


class DraftTarget(BaseModel):
    # The directory a document would cover; '' is the repository root.
    path: Annotated[str, CONTENT]
    # directory: the file's directory; module: the module above it.
    kind: DraftTargetKind
    # Live indexed files under it at the trunk's indexed head.
    files: int
    # The document's address in the trunk.
    source_uri: str
    # waiting: a draft of it waits for review (draft_id, review_url); none: no draft
    # waits; unknown: not read (drafts are listed to maintainers only, or the read failed).
    state: DraftTargetState
    # The waiting draft; '' otherwise.
    draft_id: str = ""
    # Where a person reviews the waiting draft; '' otherwise.
    review_url: str = ""
    # The command that drafts it into the trunk; add --namespace for another namespace.
    command: str


class CodeDraftTargetsOutput(BaseModel):
    # The repository, owner/name.
    repo: str
    # Its trunk code namespace, where the dashboard drafts.
    namespace: str
    # Whether the caller may draft into the trunk: a maintainer of the repository.
    may_draft: bool
    # The file's directory, then its module when that is a directory above it, each
    # holding a file of a code language; empty when the file is not in the trunk's index.
    targets: list[DraftTarget] = Field(default_factory=list)
    # Parts left out: drafts_unread.
    degraded: list[str] = Field(default_factory=list)
