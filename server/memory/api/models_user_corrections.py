"""Wire models of the user-correction ops (`ops_user_corrections`): the turns where a user
corrected the coding agent, which session captures record as private events."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, model_validator

from server.core.content_tag import CONTENT
from server.memory.api.models_common import _Identity
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars


class UserCorrectionEvent(BaseModel):
    """One user correction a session capture recorded."""

    # The event's id, stable across replays of its capture.
    event_id: str
    # When the correcting turn was said (else the capture's observation date).
    observed_at: datetime
    # The session the turn is in, which is also its Conversations thread.
    session_id: str
    # Who corrected the agent: the person behind the capture's credential (`kind:subject`).
    author: str
    # The snake_case name of what was wrong, as a memory key names it.
    subject: str
    # What was wrong, one line of at most 80 characters.
    claim: Annotated[str, CONTENT]
    # What to do instead, one line of at most 80 characters.
    instruction: Annotated[str, CONTENT]
    # The correcting turn's text, at most 400 characters; '' when the namespace was not
    # recording conversations at capture time.
    excerpt: str = ""
    # The memory the user said is wrong; '' when the correction names none.
    memory_key: str = ""
    # True when the session was served that memory (its plugin's served keys, or a read
    # under its session or run).
    served: bool = False
    # The memory that already states the instruction.
    stated_key: str = ""
    # The turn's id in its Conversations thread.
    msg_id: str = ""
    # True once the author or an admin dismissed the event.
    dismissed: bool = False
    # The offer the event counts toward: corrections in one repository that name the same
    # stated memory, else the same contradicted memory, else the same subject, share it.
    offer_id: str


# An offer's id: `uc_` and the 16 hex of its group.
OFFER_ID_PATTERN = r"^uc_[0-9a-f]{16}$"


class UserCorrectionSession(BaseModel):
    """One session in which the caller gave an offer's correction."""

    session_id: str
    # The day of the session's first correction of the offer.
    at: date
    # The goal of the session's run, at most 80 characters; '' when no run is recorded.
    goal: Annotated[str, CONTENT] = ""


class UserCorrectionOffer(BaseModel):
    """A correction the caller gave in two or more sessions, offered to pin as a memory."""

    # The id `memory.user_corrections.accept` and `.decline` take.
    offer_id: str
    # How many sessions the correction was given in.
    n: int
    # The newest correction's subject, what was wrong and what to do instead.
    subject: Annotated[str, CONTENT]
    claim: Annotated[str, CONTENT]
    instruction: Annotated[str, CONTENT]
    # The memory that already states the instruction, which an accept pins or copies.
    stated_key: str = ""
    # The newest sessions the correction was given in, at most 5.
    sessions: list[UserCorrectionSession] = Field(default_factory=list)
    # When the caller last reopened it with `memory.user_corrections.undecline`; null when
    # never.
    reopened_at: datetime | None = None


class UserCorrectionsListInput(ReplyChars, PerItemInput):
    """List the user corrections session captures recorded in a namespace, with the
    namespace's totals. A reader sees their own; an admin may ask for every author's; a
    token narrowed below the namespace reads the totals only."""

    org: str
    namespace: str
    # "mine" lists the caller's own corrections; "all" lists every author's for an admin of
    # the namespace and answers totals only to anyone else; default "mine".
    scope: Literal["mine", "all"] = "mine"
    # How many ISO weeks back, this one included, the totals and events reach (1-12);
    # default 12.
    weeks: int = Field(default=12, ge=1, le=12)
    # True also lists dismissed corrections; default false.
    include_dismissed: bool = False
    # The most events returned, newest first (1-200); default 50.
    limit: int = Field(default=50, ge=1, le=200)
    # True answers the caller's open offers in place of events; default false.
    offers_only: bool = False


class UserCorrectionsListOutput(BaseModel):
    """A namespace's correction totals and the events the caller may read."""

    # Whether a session capture here that declares it counts user corrections now: the
    # server settings allow it, the namespace's switch is not off and every replica is ready.
    counting: bool
    # "own" (the caller's events), "all" (every author's) or "totals" (no event).
    shown: Literal["own", "all", "totals"]
    # The namespace's corrections over `weeks`, dismissed ones left out; 0 with
    # `offers_only`, which reads no totals.
    corrections: int
    # The namespace's user turns captures examined over `weeks`; 0 with `offers_only`.
    turns: int
    # The events `shown` names, newest first; empty for totals and with `offers_only`.
    events: list[UserCorrectionEvent] = Field(default_factory=list)
    # With `offers_only`, the caller's open offers, newest correction first, at most 20;
    # empty for a token narrowed below the namespace.
    offers: list[UserCorrectionOffer] = Field(default_factory=list)


class UserCorrectionsDismissInput(BaseModel):
    """Dismiss user corrections: one event, or the corrections of a served memory that
    still holds. A memory is no longer marked contradicted once its corrections are
    dismissed. The author dismisses their own; an admin of the namespace any author's."""

    org: str
    namespace: str
    # The event to dismiss; send exactly one of `event_id` and `memory_key`.
    event_id: str = Field(default="", max_length=64)
    # The memory whose served corrections to dismiss: the caller's, or every author's for
    # an admin.
    memory_key: str = Field(default="", max_length=200)

    @model_validator(mode="after")
    def _one_target(self) -> UserCorrectionsDismissInput:
        if bool(self.event_id) == bool(self.memory_key):
            raise ValueError("send exactly one of event_id and memory_key")
        return self


class UserCorrectionsDismissOutput(BaseModel):
    # The corrections dismissed.
    dismissed: int
    # "not_found" when nothing the caller may dismiss matched; else "".
    reason: str = ""


class UserCorrectionsAcceptInput(_Identity):
    """Accept one of the caller's offers, on the user's yes: pin the correction as a memory
    for the caller alone (`me`) or for everyone in the namespace (`team`)."""

    # The offer, as `memory.user_corrections.list` with `offers_only` names it.
    offer_id: str = Field(pattern=OFFER_ID_PATTERN)
    # "me" (default) pins it for the caller's own sessions; "team" for every member of the
    # namespace: ask the user before sending it.
    apply_to: Literal["me", "team"] = "me"


class UserCorrectionsAcceptOutput(BaseModel):
    # The key written or pinned; with `already_accepted`, `team_key_held`, `merged` or
    # `duplicate`, the key that holds it when the caller may read it.
    memory_key: str = ""
    # "stored", "proposed" (waits for an admin's review), "pinned" (a memory already
    # stating it, or the one the write merged into), or "" when nothing was written.
    status: str = ""
    # Who the pin applies to; "" when nothing was written.
    applied_to: Literal["me", "team", ""] = ""
    # One sentence for the user on what happened.
    says: str = ""
    # "" on success; "not_found", "already_accepted", "team_key_held", "merged" or
    # "duplicate" (another memory the caller may not pin holds it), or the refusal code of
    # the write.
    reason: str = ""


class UserCorrectionsDeclineInput(BaseModel):
    """Decline one of the caller's offers, on the user's no: it is not offered again until
    the caller gives the correction in another session."""

    org: str
    namespace: str
    # The offer, as `memory.user_corrections.list` with `offers_only` names it.
    offer_id: str = Field(pattern=OFFER_ID_PATTERN)


class UserCorrectionsDeclineOutput(BaseModel):
    declined: bool
    # "not_found" when the offer is not one of the caller's open offers; else "".
    reason: str = ""


class UserCorrectionsUndeclineInput(BaseModel):
    """Undo the caller's declines of an offer, so it is offered again while it is open."""

    org: str
    namespace: str
    # The declined offer's subject or its offer id.
    subject: str = Field(min_length=3, max_length=80)


class UserCorrectionsUndeclineOutput(BaseModel):
    # The declines undone.
    undeclined: int
