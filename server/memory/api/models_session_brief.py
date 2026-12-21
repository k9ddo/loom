"""session.brief_* — the condensed, resumable state of a line of work.

`session.brief_save` revises a brief from the events a session produced
since its last save (the coding plugins send them at PreCompact and
SessionEnd, zero model tokens on the client) or from sections an agent wrote
itself. `session.brief_get` hands the brief to the session that carries the
work on; `session.brief_list` shows which briefs a namespace holds;
`session.brief_delete` removes one at its writer's request.
`session.brief_close` closes or reopens a workstream brief (`work/<name>`), a person's
act that no brief save undoes.

A brief is working state, not retrieval memory: it is never embedded, ranked
or returned by `memory.search`. It is namespace-scoped, so any agent that
reads the namespace — a teammate, Codex after Claude Code — can resume it.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.code.domain.index.remote import RepoReference
from server.core.content_tag import CONTENT
from server.memory.api.models_common import _Identity
from server.memory.domain.session_brief import (
    BRIEF_KEY_PATTERN,
    STORED_KEY_MAX,
    STORED_KEY_PATTERN,
    BriefCheckout,
    BriefEvent,
    BriefSections,
)
from server.operations.arguments import PerItemInput
from server.operations.base import MCP_HIDDEN
from server.operations.reply_shape import ReplyChars

MAX_EVENTS = 4000
# Each prefix is one primary-key range of the list's read.
KEY_PREFIXES_MAX = 4  # not a setting: the wire contract
_KEY_OR_EMPTY = r"^$|" + STORED_KEY_PATTERN

Trigger = Literal["precompact", "session_end", "stop", "manual", "model"]


class SessionBriefSaveInput(_Identity, PerItemInput):
    """Revise (or start) one brief. Give `events` (what happened since the
    last save) or `sections` (a brief you wrote yourself), or both."""

    # The run the session works under, in this namespace: the done items and dead ends
    # this save adds to the brief join its change summary, unless run.complete sent that
    # summary. Empty or "-" names none.
    run_id: str = Field(default="", max_length=128, json_schema_extra=MCP_HIDDEN)
    # The brief's address in the namespace. Empty = `auto/<project>/<branch>`
    # (every session on the same line of work revises the same brief), or
    # `session/<session_id>` when neither is known.
    brief_key: str = Field(default="", max_length=STORED_KEY_MAX, pattern=_KEY_OR_EMPTY)
    # Project the work belongs to; with `branch` it forms the automatic key.
    # Empty keeps the stored brief's project.
    project: str = Field(default="", max_length=120)
    # Repository the work is in, stored on the brief, a URL read without its user info;
    # empty keeps the stored value.
    repo: RepoReference = Field(default="", max_length=300)
    # Branch the work is on; with `project` it forms the automatic key.
    # Empty keeps the stored brief's branch.
    branch: str = Field(default="", max_length=200)
    # Commit the checkout was at when saving; empty keeps the stored value.
    head_sha: str = Field(default="", max_length=64)
    # Local Git observations for this save. Omit when the checkout is unknown.
    checkout: BriefCheckout | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # What prompted the save: `manual` and `model` always save; the automatic `precompact`,
    # `session_end` and `stop` store nothing while the namespace's recording is off.
    trigger: Trigger = "manual"
    # What happened since the last save (at most 4000 events), condensed into the revision.
    events: list[BriefEvent] = Field(default_factory=list, max_length=MAX_EVENTS, fail_fast=True)
    # A brief the calling agent wrote from its own context: filled sections
    # replace the stored ones, constraints and pointers merge into them, and
    # decisions, dead ends and done items append.
    sections: BriefSections | None = None
    # Opaque client position the events end at (a transcript line index). A
    # save repeating the previous save's session and cursor is a retry and
    # writes nothing.
    event_cursor: str = Field(default="", max_length=200, json_schema_extra=MCP_HIDDEN)
    # Refuse (409) unless the stored revision is this one, read again under the
    # brief's claim just before the insert.
    if_revision: int | None = Field(default=None, ge=0, json_schema_extra=MCP_HIDDEN)
    # Force the deterministic builder (False) or the model (True); None =
    # the deployment setting. Under an operator's extraction policy the builder
    # never runs: a save of events alone with no model to call writes nothing
    # (`not-revised`).
    use_llm: bool | None = Field(default=None, json_schema_extra=MCP_HIDDEN)


class SessionBriefStats(BaseModel):
    events_in: int = 0
    windows: int = 0
    events_total: int = 0
    source_chars: int = 0
    brief_chars: int = 0
    # source_chars / brief_chars over the brief's whole life.
    compression_ratio: float = 0.0
    dropped_ungrounded: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    llm_model: str = ""


class SessionBriefSaveOutput(BaseModel):
    # The key the brief was saved under (the resolved automatic key when none was given).
    brief_key: str
    # The brief's revision after this call (the stored one when unchanged; 0 when none is live).
    revision: int
    # True when a new revision was written; False when `reason` says why not.
    changed: bool
    # "llm" (revised by the model), "deterministic" (no model configured, or
    # it failed; never under an operator's extraction policy), "model" (the
    # calling agent wrote the sections).
    author: str = ""
    # Why nothing was written: `nothing-to-save`, `recording_off`, `already-saved` or
    # `not-revised` (an operator's extraction policy is in force and there is no model
    # to revise the brief); empty when `changed`.
    reason: str = ""
    # The brief as text, ready to show; the stored one when nothing changed.
    rendered: Annotated[str, CONTENT] = ""
    # Counts for this save: events, windows, sizes, tokens and the model used.
    stats: SessionBriefStats = Field(default_factory=SessionBriefStats)


class SessionBriefGetInput(_Identity, ReplyChars, PerItemInput):
    """Load a brief: by `brief_key`, else the newest brief a given session
    wrote (`from_session`), else the newest for `project`."""

    # The brief to load; takes precedence over `from_session` and `project`.
    # A namespace-wide token may pass a `~<user>~…` key as session.brief_list shows it.
    # An owner-scoped token may pass its own stored key when reading a snapshot.
    brief_key: str = Field(default="", max_length=STORED_KEY_MAX, pattern=_KEY_OR_EMPTY)
    # Load the newest brief this session id contributed to.
    from_session: str = Field(default="", max_length=200)
    # Load the newest brief of this project (used when `brief_key` and
    # `from_session` are empty).
    project: str = Field(default="", max_length=120)
    # 0 = the current revision; N = that revision from the history.
    revision: int = Field(default=0, ge=0)
    # The stored snapshot identifier. A handoff uses it with revision.
    snapshot_id: str = Field(
        default="", pattern=r"^(?:[1-9][0-9]{0,19}\.[0-9a-f]{64})?$", json_schema_extra=MCP_HIDDEN
    )
    # Also return the structured `sections`; False returns only `rendered`.
    include_sections: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Append the client's own summary from its last
    # compaction, verbatim, below the brief (up to ~15k chars more).
    full: bool = False


class SessionBriefGetOutput(BaseModel):
    # False when no brief matched, the brief is deleted, or the revision is not in its history.
    found: bool
    # Key of the brief that matched.
    brief_key: str = ""
    # The revision returned (the current one unless `revision` was asked for).
    revision: int = 0
    # The stored version and content digest of the returned snapshot.
    snapshot_id: str = ""
    # The stored key used to address this snapshot across caller scopes.
    snapshot_key: str = ""
    # The brief as text: for a workstream brief (`work/<name>`) a first line names it, its
    # state and its branches; the client's compaction summary is appended when `full`.
    rendered: Annotated[str, CONTENT] = ""
    # The structured brief; None unless `include_sections` was set.
    sections: BriefSections | None = None
    # Project stored on the brief.
    project: str = ""
    # Branch stored on the brief.
    branch: str = ""
    # Commit the checkout was at when this revision was saved.
    head_sha: str = ""
    # Who wrote the revision: `llm`, `deterministic` or `model` (the calling agent).
    author: str = ""
    # What prompted the revision's save (`precompact`, `session_end`, `stop`,
    # `manual` or `model`).
    trigger: str = ""
    # The principal that saved the revision (`human:<subject>` / `process:<subject>`):
    # a namespace-wide writer may save to a user's own `~<user>~` brief.
    actor: str = ""
    # Session ids that contributed to the brief, oldest first (the last 20).
    source_sessions: list[str] = Field(default_factory=list)
    # When the returned revision was saved.
    updated_at: datetime | None = None
    # Seconds since `updated_at`.
    age_seconds: int = 0
    # How many revisions the brief's history holds.
    revisions: int = 0
    # Events condensed into the brief over its whole life.
    events_total: int = 0
    # Characters of event text condensed into the brief over its whole life.
    source_chars: int = 0
    # Length of `rendered` as stored, in characters.
    brief_chars: int = 0
    # True when the brief was deleted by its writer; nothing else is served then.
    deleted: bool = False
    # When a person closed this workstream brief; None while open and for any other brief.
    closed_at: datetime | None = None
    # Who closed it, as `actor` reads.
    closed_by: str = ""
    # The branches its revisions were saved from since it was created, first reached first.
    branches: list[str] = Field(default_factory=list)
    # The repositories its revisions were saved from since it was created, first reached first.
    repos: list[str] = Field(default_factory=list)


class SessionBriefListInput(_Identity, ReplyChars, PerItemInput):
    # Only briefs of this project; empty = every project.
    project: str = Field(default="", max_length=120)
    # True = only the calling agent's briefs; default every agent's.
    mine_only: bool = False
    # Only briefs this session id contributed to; empty = no session filter.
    from_session: str = Field(default="", max_length=200, json_schema_extra=MCP_HIDDEN)
    # At most this many briefs (1-50).
    limit: int = Field(default=10, ge=1, le=50)
    # Only briefs whose key starts with one of these (at most 4), such as `work/`; empty = every
    # key.
    key_prefixes: list[Annotated[str, Field(pattern=BRIEF_KEY_PATTERN)]] = Field(
        default_factory=list, max_length=KEY_PREFIXES_MAX
    )
    # `open` leaves out closed workstreams, `closed` keeps only them; `any` = both.
    state: Literal["any", "open", "closed"] = "any"
    # Only briefs saved from this repository: the newest save's, or with `branch` the repository
    # of that branch's revision.
    repo: RepoReference = Field(default="", max_length=300)
    # Only briefs with a revision saved from this branch (and `repo`, when given) since the brief
    # was created; a revision that stores no branch never matches, though `branches` adds the
    # head's, and `HEAD` matches but is never in `branches`.
    branch: str = Field(default="", max_length=200)
    # Only briefs saved within this many days: with `branch`, a revision from it; else the newest
    # save. 0 = any age.
    saved_within_days: int = Field(default=0, ge=0, le=365)


class SessionBriefSummary(BaseModel):
    brief_key: str
    revision: int
    project: str = ""
    branch: str = ""
    agent: str = ""
    goal: Annotated[str, CONTENT] = ""
    status: Annotated[str, CONTENT] = ""
    author: str = ""
    # The principal that saved the revision, as on session.brief_get.
    actor: str = ""
    updated_at: datetime | None = None
    age_seconds: int = 0
    brief_chars: int = 0
    # Repository of the newest save.
    repo: str = ""
    # How many branches its revisions were saved from since it was created.
    branches_count: int = 0
    # Those branches, first reached first, at most 10.
    branches: list[str] = Field(default_factory=list)
    # The repositories its revisions were saved from since it was created, first reached first,
    # at most 5.
    repos: list[str] = Field(default_factory=list)
    # When a person closed this workstream brief; None while open and for any other brief.
    closed_at: datetime | None = None
    # Who closed it, as `actor` reads.
    closed_by: str = ""
    # When the newest revision from the requested `branch` (and `repo`) was saved; None without
    # `branch`.
    branch_saved_at: datetime | None = None
    # True when the caller saved the newest revision, and for every brief on a server without
    # sign-in.
    mine: bool = False


class SessionBriefListOutput(BaseModel):
    # Live briefs, most recently saved first; empty when the namespace holds none.
    briefs: list[SessionBriefSummary] = Field(default_factory=list)
    # One line per brief, ready to show.
    rendered: Annotated[str, CONTENT] = ""


class SessionBriefDeleteInput(_Identity):
    # The brief to delete, as session.brief_list shows it.
    brief_key: str = Field(..., min_length=1, max_length=STORED_KEY_MAX, pattern=STORED_KEY_PATTERN)


class SessionBriefDeleteOutput(BaseModel):
    # False when no live brief has this key (unknown or already deleted).
    deleted: bool
    # Echo of the input `brief_key`.
    brief_key: str
    # The revision the brief was at when deleted; 0 when nothing was deleted.
    revision: int = 0


class SessionBriefCloseInput(_Identity):
    """Close a workstream brief (`work/<name>`) or reopen it. A person's act: MCP refuses it."""

    # The workstream brief, as session.brief_list shows it.
    brief_key: str = Field(..., min_length=1, max_length=STORED_KEY_MAX, pattern=STORED_KEY_PATTERN)
    # `closed` records a person's close of the workstream; `open` reopens it. No brief save
    # changes it.
    state: Literal["closed", "open"]


class SessionBriefCloseOutput(BaseModel):
    # Echo of the input `brief_key`.
    brief_key: str
    # The state now recorded.
    state: Literal["closed", "open"]
    # When the state was recorded.
    at: datetime
    # The principal that recorded it (`human:<subject>` or `process:<subject>`).
    by: str = ""
