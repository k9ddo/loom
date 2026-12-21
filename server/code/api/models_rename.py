"""Wire models of `code.rename_plan`: a rename as a diff `git apply` takes, with what the
plan could not bind. Field order is reply order."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.code.api.models_common import _CodeIdentity
from server.code.domain.rename.patch import APPLY_LINE
from server.core.content_tag import CONTENT
from server.operations.arguments import PerItemInput
from server.operations.base import MCP_HIDDEN
from server.operations.reply_shape import ReplyChars

RenameVerdict = Literal[
    "complete",
    "review_unresolved",
    "capped",
    "invalid_identifier",
    "shadowing",
    "ambiguous",
    "unavailable",
]


class CodeRenamePlanInput(_CodeIdentity, ReplyChars, PerItemInput):
    name: str = Field(default="", description="Definition name, or path:line of its own line.")
    symbol_id: str = ""  # an index symbol id; wins over name
    # The definition's new name; a name its language or scope does not allow is refused.
    new_name: str = Field(min_length=1, max_length=200)
    changed_paths: list[str] = Field(
        default_factory=list,
        max_length=5_000,
        description="Paths you changed since as_of; never edited.",
    )
    # Not listed over MCP, where every listed field is paid for on every turn: the reply's
    # `mentions_unlisted` step names it, and MCP accepts it by name.
    include_mentions: bool = Field(
        default=False,
        description="List the comments, strings and other files that name the definition.",
        json_schema_extra=MCP_HIDDEN,
    )
    offset: int = Field(default=0, ge=0, description="next_offset of the previous page.")
    # Not listed over MCP, which refuses `patch`: a whole plan can pass the reply size.
    format: Literal["json", "patch"] = Field(
        default="json",
        description="`patch`: every page's diff in one `diff`, unpaged (HTTP and the CLI).",
        json_schema_extra=MCP_HIDDEN,
    )


class RenameTarget(BaseModel):
    symbol_id: str
    qualified_name: str
    kind: str
    site: Annotated[str, CONTENT] = Field(description="path:line of the definition.")
    tier: str
    scope: Literal["module", "member", "nested"]
    old_name: Annotated[str, CONTENT]
    new_name: str


class RenameUnresolved(BaseModel):
    site: Annotated[str, CONTENT] = Field(
        description="path:line:text of the site, the text cut to 100 characters."
    )
    cause: str = Field(description="Its step is the reply's next_steps[cause].")


class RenameCandidate(BaseModel):
    symbol_id: str
    site: Annotated[str, CONTENT]
    qualified_name: str = ""
    kind: str = ""


class RenameFile(BaseModel):
    path: Annotated[str, CONTENT]
    old_blob: str
    new_blob: str
    edits: int = 0


class CodeRenamePlanOutput(BaseModel):
    verdict: RenameVerdict
    epistemic: Literal["exact", "lower_bound"] = "lower_bound"
    causes: list[str] = Field(default_factory=list)
    next_steps: dict[str, str] = Field(default_factory=dict)
    as_of: str = ""
    target: RenameTarget | None = None
    files_count: int = 0
    edits_count: int = 0
    unresolved_count: int = 0
    mentions_count: int = 0
    # complete on page 1, empty on later pages
    unresolved: list[RenameUnresolved] = Field(default_factory=list)
    # page 1 with include_mentions
    mentions: Annotated[list[str], CONTENT] = Field(default_factory=list)
    candidates: list[RenameCandidate] = Field(default_factory=list)  # ambiguous only
    files: list[RenameFile] = Field(default_factory=list)  # this page's files
    diff: Annotated[str, CONTENT] = ""
    next_offset: int | None = None
    plan_id: str = ""
    trace_run_id: str = ""
    patch_command: Annotated[str, CONTENT] = ""
    apply: str = APPLY_LINE
    local_check: str = ""
