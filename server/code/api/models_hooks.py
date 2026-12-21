"""Wire models of the code hook's own server calls."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.code.api.models_common import _CodeIdentity
from server.core.content_tag import CONTENT
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

# The most paths `code.changed_paths` lists; a longer diff answers `capped`.
CHANGED_PATHS_CAP = 5_000  # not a setting: the op's wire reference states it (reason `capped`)
# Why `code.changed_paths` lists no paths ('' when it lists them all).
ChangedPathsReason = Literal["", "base_unknown", "no_mirror", "capped", "as_of_unknown"]


class CodeChangedPathsInput(_CodeIdentity, ReplyChars, PerItemInput):
    """Paths that differ between a commit the checkout holds and the indexed commit.
    Read from this host's mirror of the repository."""

    base_commit: str = Field(
        pattern=r"^[0-9a-f]{40}$",
        description="A commit the checkout holds: its merge base with the indexed branch, or HEAD.",
    )
    as_of: str = Field(
        "",
        pattern=r"^([0-9a-f]{40})?$",
        description="The indexed commit to compare with; '' = the namespace's indexed head.",
    )


class CodeChangedPathsOutput(BaseModel):
    # True exactly when `paths` is the complete list; false means nothing is known.
    known: bool
    # Why the list is not known: base_unknown (the mirror lacks `base_commit`), no_mirror
    # (no mirror here, or git failed on it), capped (more than 5,000 paths differ) or
    # as_of_unknown (no indexed head, or the mirror lacks it).
    reason: ChangedPathsReason = ""
    # The request's `base_commit`.
    base_commit: str
    # The indexed commit compared: the request's `as_of`, else the namespace's indexed
    # head ('' when it has none).
    as_of: str
    # Repo-relative paths added, modified or deleted between the two commits, sorted; a
    # rename lists both names. Empty unless `known`.
    paths: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # len(paths) when known, else 0.
    count: int = 0
    # True only with reason `capped`.
    truncated: bool = False
