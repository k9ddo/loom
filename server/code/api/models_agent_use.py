"""Wire models of `code.agent_use`, how coding agents used the code index per
repository, client and week, of `code.agent_sessions`, the sessions behind it that the
caller may see, and of `code.session_timeline`, one such session's steps in order. The
report's rows, notes and closed sets and a timeline's steps are domain values
(`server.code.domain.agent_use`, `server.code.domain.session_timeline`), which the fold
and the merge build; this module is their import surface for the ops' readers."""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Literal, Self

from pydantic import BaseModel, Field, field_validator, model_validator

from server.code.api.models_common import _KeepsNamedNamespace
from server.code.domain.agent_use import (
    EMPTY_REASONS,
    NEW_OP_KEYS,
    NOTE_CODES,
    AgentUseNote,
    AgentUseRow,
    Ratio,
    TopPath,
)
from server.code.domain.clients import CLIENT_IDS, ID_RE
from server.code.domain.session_timeline import CompareBlock, TimelineStep, TouchedSet
from server.core.naming import SENTINEL, named
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

__all__ = [
    "EMPTY_REASONS",
    "NEW_OP_KEYS",
    "NOTE_CODES",
    "AgentUseNote",
    "AgentUseRow",
    "CodeAgentSessionsInput",
    "CodeAgentSessionsOutput",
    "CodeAgentUseInput",
    "CodeAgentUseOutput",
    "CodeSessionTimelineInput",
    "CodeSessionTimelineOutput",
    "CompareBlock",
    "Ratio",
    "SessionRow",
    "TimelineStep",
    "TopPath",
    "TouchedSet",
    "client_filter",
]

_ID = re.compile(ID_RE)


def client_filter(v: str) -> str:
    """'' (every client) or one of CLIENT_IDS."""
    if v and v not in CLIENT_IDS:
        raise ValueError(f"client must be one of {', '.join(CLIENT_IDS)}")
    return v


class CodeAgentUseInput(_KeepsNamedNamespace, ReplyChars, PerItemInput):
    """How coding agents used the code index, per repository, client and week.

    The scope is one repository (namespace, and branch for one of its branches), a
    repository group (repo_group), or every repository the caller reads (neither)."""

    org: str = ""
    namespace: str = Field(
        "",
        description=(
            "Any branch namespace of the repository; the report covers every indexed branch of it."
        ),
    )
    branch: str = Field(
        "", description="One branch namespace of that repository, to report it alone."
    )
    repo_group: str = Field(
        "",
        description=(
            "A repository group to report, exclusive with namespace; with neither, every "
            "repository you can read."
        ),
    )
    since_days: int = Field(28, ge=1, le=180, description="Days back from now the report covers.")
    client: str = Field("", description="Report one client id only.")

    _client = field_validator("client")(client_filter)


class CodeAgentUseOutput(BaseModel):
    summary: str = Field(description="One sentence on the report, or why it is empty.")
    scope: Literal["repository", "repo_group", "readable"] = Field(
        description="The form of the request's scope: one repository, a group, or all."
    )
    since: date = Field(description="The first day the report covers, UTC.")
    first_event: date | None = Field(
        description="The day of the scope's first hook event in the window; null with none."
    )
    rows: list[AgentUseRow] = Field(
        description="One per repository, client and week with any activity."
    )
    totals: list[AgentUseRow] = Field(
        description=(
            "One per client: its rows' counts summed, and its sessions counted once across "
            "repositories and weeks."
        )
    )
    top_paths: list[TopPath] = Field(
        description="Up to 20 answered paths agents re-ran or worked around most."
    )
    sessions_visible: Literal["all", "own"] = Field(
        description=(
            "Whose sessions the scope shows the caller: everyone's to a maintainer of "
            "every repository in it, else the caller's own."
        )
    )
    empty_reason: str = Field("", description="Why rows is empty; '' when it is not.")
    notes: list[AgentUseNote] = Field(
        default_factory=list, description="What the counts leave out, and the next step."
    )
    method: str = Field(description="How the token estimate is computed.")


class CodeAgentSessionsInput(_KeepsNamedNamespace, ReplyChars):
    """The coding-agent sessions of a scope the caller may see, latest activity first.

    The caller sees everyone's sessions on the namespaces it maintains, its own elsewhere.

    The scope is one repository (namespace, and branch for one of its branches), a
    repository group (repo_group), or every repository the caller reads (neither)."""

    org: str = ""
    namespace: str = Field(
        "",
        description=(
            "Any branch namespace of the repository; lists sessions on every indexed branch of it."
        ),
    )
    branch: str = Field(
        "", description="One branch namespace of that repository, to list its sessions alone."
    )
    repo_group: str = Field(
        "",
        description=(
            "A repository group, exclusive with namespace; with neither, every repository "
            "you can read."
        ),
    )
    since_days: int = Field(28, ge=1, le=180, description="Days back from now the list covers.")
    client: str = Field("", description="List one client id's sessions only.")
    limit: int = Field(50, ge=1, le=200, description="Sessions per page.")
    cursor: str = Field(
        "", description="next_cursor of the previous page, sent with the same filters."
    )

    _client = field_validator("client")(client_filter)


class SessionRow(BaseModel):
    session_id: str = Field(description="The coding agent's session id.")
    client: str = Field(description="The client of the session's latest event or call.")
    actor: str = Field(description="Who ran the session: the principal of its latest row.")
    own: bool = Field(description="The session is the caller's own.")
    first_ts: datetime = Field(description="The session's first activity in the window.")
    last_ts: datetime = Field(description="The session's latest activity in the window.")
    namespaces: list[str] = Field(description="The session's namespaces, the first 16 by name.")
    checked: int = Field(description="Local reads and searches a code hook checked.")
    answered: int = Field(description="Local reads and searches the index answered.")
    re_ran: int = Field(description="Calls the agent ran again after an answer.")
    worked_around: int = Field(description="Answered paths the agent read another way.")
    mcp_calls: int = Field(description="Code ops the agent called itself.")


class CodeAgentSessionsOutput(BaseModel):
    sessions: list[SessionRow] = Field(description="One page of sessions, latest activity first.")
    next_cursor: str = Field("", description="Pass as cursor for the next page; '' at the end.")
    visible: Literal["all", "own"] = Field(
        description=(
            "Whose sessions the list holds: everyone's to a maintainer of every repository "
            "in the scope, else the caller's own and everyone's on the namespaces it "
            "maintains."
        )
    )
    empty_reason: str = Field("", description="Why page 1 is empty; '' when it is not.")


class CodeSessionTimelineInput(ReplyChars, PerItemInput):
    """One coding-agent session's code calls and code hook decisions in order, across every
    code namespace you read: every session on a namespace you maintain, your own
    elsewhere. Name the session (session_id) or a run whose session it is (run_id)."""

    org: str = ""
    session_id: str = Field(
        default="",
        max_length=128,
        description="The session to show; give exactly one of session_id and run_id.",
    )
    run_id: str = Field(
        default="",
        max_length=128,
        description=(
            "A run whose session to show, read from an hour before the run began to an hour "
            "after it ended, within since_hours; give exactly one of session_id and run_id."
        ),
    )
    client: str = Field(default="", description="Show one client id's steps only.")
    since_hours: int = Field(
        default=720, ge=1, le=4320, description="Hours back from now the timeline covers."
    )
    compare_with: str = Field(
        default="",
        max_length=128,
        description=(
            "A second session id; the paths and symbols only one session touched are marked."
        ),
    )
    limit: int = Field(default=200, ge=1, le=500, description="Steps per page.")
    cursor: str = Field(
        default="", description="next_cursor of the previous page, sent with the same filters."
    )

    _client = field_validator("client")(client_filter)

    @field_validator("session_id", "run_id")
    @classmethod
    def _sentinel_names_none(cls, v: str) -> str:
        """SENTINEL, the identity tuple's "none", is no target: an SDK Agent stamps it on
        both fields and merges the caller's body over them, so the one not given is '-'."""
        return named(v) or ""

    # The rule that exactly one of session_id and run_id is given is the handler's: a model
    # rule would answer a caller before the transport's gates refuse it.
    @model_validator(mode="after")
    def _session_ids(self) -> Self:
        for name in ("session_id", "compare_with"):
            value = getattr(self, name)
            if value and not _ID.fullmatch(value):
                raise ValueError(
                    f"{name} must be 1 to 128 ASCII letters, digits, '_', '.', ':' or '-'"
                )
        if self.compare_with == SENTINEL:  # the stored marker of a row that named no session
            raise ValueError("compare_with '-' marks rows of no session; name a session")
        if self.compare_with and self.compare_with == self.session_id:
            raise ValueError("compare_with names the session itself; give another session id")
        return self


class CodeSessionTimelineOutput(BaseModel):
    session_id: str = Field(description="The session shown; '' when a run names none you see.")
    client: str = Field(description="The client of the session's last step.")
    actor: str = Field(description="Who ran the session: the principal of its last step.")
    own: bool = Field(default=False, description="The session is the caller's own.")
    first_ts: datetime | None = Field(
        description="When the first step on any page was taken; null when none."
    )
    last_ts: datetime | None = Field(
        description="When the last step on any page was taken; null when none."
    )
    steps: list[TimelineStep] = Field(description="This page of the session's steps, in order.")
    next_cursor: str = Field(
        default="", description="Pass as cursor for the next page; '' at the end."
    )
    total_steps: int = Field(
        description="How many steps the session has across every page, at most 5,000."
    )
    truncated: bool = Field(description="The session has more than its first 5,000 steps.")
    unattributed: list[TimelineStep] = Field(
        description=(
            "Up to 200 code calls of the session's person in its time span that named no "
            "session; never merged into steps."
        )
    )
    compare: CompareBlock | None = Field(
        default=None,
        description=(
            "What only one of the two sessions touched; null without compare_with or when "
            "you see no step of that session."
        ),
    )
    empty_reason: str = Field(
        default="", description="Why steps is empty: no_such_session or trace_log_off; '' when not."
    )
