"""Wire models of `erasure.speaker_preview`, where one person's words and items are across
a namespace's sources and what an erasure of them would change, and of
`erasure.suppressions_list` and `erasure.suppressions_remove`, the words a speaker erasure
keeps out of later writes (docs/architecture/speaker-erasure.md)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from server.core.content_tag import CONTENT
from server.core.hashing import valid_unicode
from server.core.input_bounds import ClosedModel
from server.erasure.domain.person_hash import name_tokens, strong_tokens
from server.erasure.domain.scopes import MAX_PREVIEW_DOCUMENTS, MAX_SPEAKER_NAMESPACES
from server.erasure.domain.speaker_match import UPSTREAM_KINDS, DocRole, Step
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

# How a document names the person, strongest first (`speaker_match.STRONG_BASES`, then a
# name alone).
MatchBasis = Literal["email", "uid", "slack_id", "name_only"]
UncheckedReason = Literal[
    "no_participant_emails",
    "no_participants_stored",
    "slack_email_scope_missing",
    "slack_unreachable",
    "names_only",
    "directory_unreadable",
    "no_author_ids",
    "edits_unattributed",
]
# A row of a repository's change history: a merged change, a review comment, an issue, or
# a change's description read back for decisions.
CodeRowKind = Literal["change", "review_comment", "issue", "read_back"]
MAX_IDENTIFIERS = 20  # not a setting: wire contract, per identifier kind
_MAX_UPSTREAM_ID_CHARS = 256  # not a setting: wire contract, one `<kind>:<id>`
# What an answer carried into a later preview holds. A namespace lists at most
# MAX_PREVIEW_DOCUMENTS live and as many deleted documents.
_MAX_ADDRESSES = 2 * MAX_PREVIEW_DOCUMENTS
_MAX_ADDRESS_CHARS = 2_048  # not a setting: wire contract, a document's source address
_MAX_NAMES = 200  # not a setting: wire contract, the matched names of one document
_MAX_NAME_CHARS = 1_024  # not a setting: wire contract, one speaker label
_MAX_TURNS = 50_000  # not a setting: wire contract, the selected turns of one document
_Address = Annotated[str, Field(max_length=_MAX_ADDRESS_CHARS)]
_Names = Annotated[
    list[Annotated[str, Field(max_length=_MAX_NAME_CHARS)]],
    Field(max_length=_MAX_NAMES, fail_fast=True),
]
_TurnHashes = Annotated[
    list[Annotated[str, Field(max_length=64)]], Field(max_length=_MAX_TURNS, fail_fast=True)
]
_AddressCount = Field(max_length=_MAX_ADDRESSES, fail_fast=True)
_NamesByAddress = Annotated[dict[_Address, _Names], _AddressCount]
_TurnsByAddress = Annotated[dict[_Address, _TurnHashes], _AddressCount]
_RevisionByAddress = Annotated[dict[_Address, Annotated[int, Field(ge=0)]], _AddressCount]
_SlackId = Annotated[str, Field(pattern=r"^[UW][A-Z0-9]{2,20}$")]


class SpeakerIdentifiersInput(ClosedModel):
    """One person's identifiers. Send at least one."""

    emails: list[Annotated[str, Field(min_length=3, max_length=320)]] = Field(
        default_factory=list,
        max_length=MAX_IDENTIFIERS,
        description="Email addresses of the person, the most precise identifier: they match "
        "Zoom participants and Slack members.",
    )
    slack_user_ids: list[_SlackId] = Field(
        default_factory=list,
        max_length=MAX_IDENTIFIERS,
        description="Slack member ids (U…); usually not needed, since Loom finds them from the "
        "email when the Slack app may read emails.",
    )
    speaker_names: list[Annotated[str, Field(min_length=2, max_length=120)]] = Field(
        default_factory=list,
        max_length=MAX_IDENTIFIERS,
        description="Names exactly as transcripts show them; a name can match other people "
        "of the same name.",
    )
    upstream_ids: list[Annotated[str, Field(min_length=3, max_length=_MAX_UPSTREAM_ID_CHARS)]] = (
        Field(
            default_factory=list,
            max_length=MAX_IDENTIFIERS,
            description="The person's accounts in sources that name authors by an account, each "
            "KIND:ID as the source writes it (github:octo), at most 20. Default [].",
        )
    )
    left_out_slack_user_ids: list[_SlackId] = Field(
        default_factory=list,
        max_length=MAX_IDENTIFIERS,
        description="Slack member ids the preview found from an email that are not this "
        "person's, such as another member's account under a reused email: they match no "
        "document, though one that stores the email beside them still matches by the email, "
        "and an erasure built from the answer leaves them out. Default [].",
    )

    @model_validator(mode="after")
    def _checked(self) -> SpeakerIdentifiersInput:
        if not (self.emails or self.slack_user_ids or self.speaker_names or self.upstream_ids):
            raise ValueError(
                "identifiers: give at least one email, Slack member id, name or upstream id"
            )
        for email in self.emails:
            local, at, domain = email.strip().partition("@")
            if not at or not local or not domain or not valid_unicode(email):
                raise ValueError("identifiers.emails: each value is an email address")
        for name in self.speaker_names:
            if not valid_unicode(name) or not strong_tokens(name_tokens(name)):
                raise ValueError(
                    "identifiers.speaker_names: each name has at least 3 letters, as "
                    "transcripts show it"
                )
        _check_upstream_ids(self.upstream_ids)
        if set(self.slack_user_ids) & set(self.left_out_slack_user_ids):
            raise ValueError(
                "identifiers: a Slack member id is given in slack_user_ids or left out in "
                "left_out_slack_user_ids, not both"
            )
        return self


def _check_upstream_ids(values: list[str]) -> None:
    """Each value is `<kind>:<id>` of a kind a preview searches."""
    for value in values:
        kind, sep, ident = value.partition(":")
        if not sep or kind not in UPSTREAM_KINDS or not ident.strip() or not valid_unicode(value):
            raise ValueError(
                "identifiers.upstream_ids: each is KIND:ID, KIND one of "
                f"{', '.join(UPSTREAM_KINDS)}; give a chat member id as slack_user_ids"
            )


class ErasureSpeakerPreviewInput(ReplyChars, PerItemInput):
    """Preview one person's words and items across the sources of one or more namespaces:
    the meeting, chat and issue documents and turns that match, each upstream id
    matched with the step that found it, a repository's change-history rows by the
    person's login, the mirrors of per-item sources, what could not be checked, names the
    person may appear under, titles that name them, documents on legal hold, and the
    decisions that quote or name them. Writes the preview record, which a confirmation
    reads by the answer's preview_id (addresses, revisions and hashes, kept 90 days), and
    an audit row with hashed identifiers. ["*"] over more namespaces with meetings, chats
    or the person's change history in the caller's view than
    erasure_preview_org_max_namespaces is refused 422 preview_org_too_large. A later minor
    release stops serving it over MCP: a person previews on the dashboard's Erasures tab or
    with `loom erasure speaker preview`."""

    org: str
    namespaces: list[Annotated[str, Field(min_length=1, max_length=256)]] = Field(
        min_length=1,
        max_length=MAX_SPEAKER_NAMESPACES,
        description='Namespaces to search; ["*"] searches the first 500 namespaces, by name, '
        "that hold meetings, chats or the person's change history (org admin) and lists the "
        "rest in unchecked_namespaces.",
    )
    identifiers: SpeakerIdentifiersInput = Field(
        description="The person to look for: at least one email, Slack member id, name or "
        "upstream id, at most 20 of each kind."
    )
    selection: dict[str, _NamesByAddress] = Field(
        default_factory=dict,
        max_length=MAX_SPEAKER_NAMESPACES,
        fail_fast=True,
        description="Names to erase per namespace and address (at most 2,000) of an earlier "
        "answer; [] leaves a document out, an address not named erases all its names. "
        "Default {}.",
    )
    earlier: dict[str, _TurnsByAddress] = Field(
        default_factory=dict,
        max_length=MAX_SPEAKER_NAMESPACES,
        fail_fast=True,
        description="Per namespace and address of an earlier answer, its turn_sha256s, which "
        "the answer's changes compare with. Default {}; at most 2,000 addresses a namespace.",
    )
    earlier_revisions: dict[str, _RevisionByAddress] = Field(
        default_factory=dict,
        max_length=MAX_SPEAKER_NAMESPACES,
        fail_fast=True,
        description="Per namespace and address of an earlier answer, its revision; a "
        "document still at it is not reported as changed. Default {}; at most 2,000 a "
        "namespace.",
    )

    @model_validator(mode="after")
    def _star_alone(self) -> ErasureSpeakerPreviewInput:
        if "*" in self.namespaces and self.namespaces != ["*"]:
            raise ValueError('namespaces: ["*"] stands alone')
        return self


class SpeakerPreviewDocument(BaseModel):
    source_uri: str
    title: str
    item_time: datetime | None = None
    item_type: str
    source_name: str = ""
    revision: int
    matched_names: list[str]  # every label matched
    selected_names: list[str]  # the labels an erasure removes; [] = left out
    match_basis: MatchBasis
    turns: int  # selected turns
    turn_sha256s: list[str]  # the selected turns' hashes, sorted
    participant_only: bool = False  # matched as a participant, with no turn
    on_hold: bool = False
    hold_ids: list[str] = Field(default_factory=list)  # "H-7"
    deleted: bool = False  # restorable until erased; an erasure purges it whole
    deleted_at: datetime | None = None  # the tombstone's superseded_at
    # spoke: a meeting or chat; authored or commented: a written item's body or comments;
    # participant: listed with no turn of the person's (participant_only).
    role: DocRole = "spoke"


class SpeakerUnchecked(BaseModel):
    source_name: str
    # None where the source's documents are not counted: no_author_ids, directory_unreadable.
    documents: int | None = None
    reason: UncheckedReason
    hint: str


class SpeakerMatchedId(BaseModel):
    """One of the person's upstream ids, answered to the requester only and never stored."""

    kind: str
    id: str  # as the stored items write it
    # person_hash(org, "uid", "<kind>:<id>"): how a keep-out entry's upstream ids hold it.
    # The audit row hashes only the identifiers given, a member id given as a "slack_id".
    id_sha256: str
    # How it was found; `resolved` names the workspace whose lookup found a `slack_id` one.
    step: Step
    # A chat member id's speaker labels in the turns this preview lists.
    display_names: list[str] = Field(default_factory=list)
    # A chat member id's name as the chat source shows it now; '' when not read.
    current_name: str = ""
    # A chat member id with no display name in the listed turns and no current name.
    no_display_name: bool = False


class SpeakerCodeRow(BaseModel):
    repository: str
    number: int  # the change's or issue's number
    row_kind: CodeRowKind
    time: datetime | None = None  # merged, commented, opened or queued


class SpeakerMirrorLine(BaseModel):
    """A mirror that keeps copies of a namespace's per-item sources.

    Answered whether or not the person has items there. A person erasure leaves the
    copies; removing the source or erasing the namespace removes them. The copies of a
    source no longer at `mirrored` access are being retired by the switch and need no
    action."""

    code: str  # the mirror's namespace
    sources: list[str]  # the namespace's sources whose copies it holds
    # Of `sources`, those no longer at `mirrored` access, whose copies the switch is retiring.
    retiring: list[str] = Field(default_factory=list)
    count: int | None = None  # the person's live documents there: for a platform admin only


class SpeakerResolved(BaseModel):
    """The chat member ids found from one of the person's emails.

    Every block the chat member ids key lists them all."""

    email: str
    # The workspace whose lookup found them; '' for the ids only a chat map stores beside
    # the email (S8).
    workspace: str
    member_ids: list[str]


class SpeakerSuggestionSource(BaseModel):
    name: str
    items: int


class SpeakerNameSuggestion(BaseModel):
    label: Annotated[str, CONTENT]
    sources: list[SpeakerSuggestionSource]
    sample_turn: Annotated[str, CONTENT]


class SpeakerTitle(BaseModel):
    source_uri: str
    title: str
    matched_text: Annotated[str, CONTENT]
    can_retitle: bool  # False for Slack: Slack owns the channel name
    decisions_citing: int = 0


class SpeakerHeld(BaseModel):
    source_uri: str
    hold_ids: list[str]


class SpeakerQuotingDecision(BaseModel):
    memory_id: str
    namespace: str
    memory_key: str
    outcome: Annotated[str, CONTENT]  # its first 200 characters
    frozen: bool
    frozen_by: str = ""  # pinned | attested | edited | outcome | restored
    source_uri: str = ""


class SpeakerNamingDecision(BaseModel):
    memory_id: str
    namespace: str
    outcome: Annotated[str, CONTENT]


class SpeakerPreviewNamespace(BaseModel):
    namespace: str
    documents: list[SpeakerPreviewDocument]
    # The documents past the listed ones whose turn map names one of the person's keys.
    documents_more: int = 0
    unchecked: list[SpeakerUnchecked]
    resolved: list[SpeakerResolved]
    name_suggestions: list[SpeakerNameSuggestion]
    titles_naming: list[SpeakerTitle]
    held: list[SpeakerHeld]
    decisions_quoting: list[SpeakerQuotingDecision]
    decisions_naming: list[SpeakerNamingDecision]
    # Decisions that quote or name the person in namespaces the caller does not
    # administer: counted, never listed.
    decisions_outside_scope: int = 0
    mentions: int
    changes: Annotated[list[str], CONTENT]
    matched_ids: list[SpeakerMatchedId] = Field(default_factory=list)
    # The person's rows of this repository's change history, newest first, by the matched
    # logins; past MAX_PREVIEW_DOCUMENTS the rest are counted in code_rows_more.
    code_rows: list[SpeakerCodeRow] = Field(default_factory=list)
    code_rows_more: int = 0
    mirrors: list[SpeakerMirrorLine] = Field(default_factory=list)


class ErasureSpeakerPreviewOutput(BaseModel):
    namespaces: list[SpeakerPreviewNamespace]
    # The preview record's id: the erasure request names it, with only the edits of the
    # selection; a request for a record more than 89 days old answers preview_stale.
    preview_id: str
    preview_sha256: str
    # Nothing matched and something could not be checked: an unchecked line, a namespace
    # left unsearched, or a mirror line whose count the caller may not see.
    leads_with_unchecked: bool
    as_of: datetime
    truncated: bool = False  # more matches than listed, or namespaces left unchecked
    # Left unsearched: past the deadline, past the 500 namespaces of ["*"], holding more
    # chat member ids stored beside the person's emails than one read answers a namespace,
    # holding more documents waiting for delivery to ClickHouse than one read lists,
    # holding a mirror past the 200 whose copies one preview counts, or
    # whose chat member ids would take the person's past the 20 an erasure request takes.
    unchecked_namespaces: list[str] = Field(default_factory=list)
    # Every form a text may name the person by, each once: what an identifier search
    # reads. The emails, then each upstream id's forms, then each chat member id's display
    # and current names and mention forms, then the names given. Answered to the requester
    # only and never stored.
    search_forms: list[str] = Field(default_factory=list)


class ErasureSuppressionsListInput(BaseModel):
    """The words kept out after speaker erasures in one namespace: one entry per erased
    person, with counts and never an identifier."""

    org: str
    namespace: str
    limit: int = Field(
        default=50, ge=1, le=200, description="Entries per page, 1 to 200; default 50."
    )
    cursor: str | None = Field(default=None, description="next_cursor of the previous page.")
    person_email: str = Field(
        default="",
        max_length=320,
        description="List only the entry of the person with this email; Loom matches the "
        "email's hash and stores no email.",
    )

    @field_validator("person_email")
    @classmethod
    def _an_email(cls, value: str) -> str:
        if value and "@" not in value:
            raise ValueError("person_email: an email address")
        return value


class SuppressionIdentifierCounts(BaseModel):
    emails: int
    slack_user_ids: int
    speaker_names: int
    # The person's upstream author ids the entry keeps out (a login and a numeric id count
    # as two).
    upstream_ids: int = 0


class SuppressionEntryOut(BaseModel):
    entry_id: str
    identifiers: SuppressionIdentifierCounts
    erasure_id: str
    reference: str
    created_at: datetime
    # The erasure's requester as `erasure.status` answers it; '' once its record is past
    # the ledger's 90 days, or when the caller may not read that erasure.
    requester: str = ""
    # Each document counted once, at its largest drop; drops in a mirrored source's copies
    # are counted for nobody.
    turns_dropped: int
    # Change-history rows written without their text: a change's or an issue's own text
    # once, and its review comments, each counted at its largest drop. Not in
    # `documents_dropped`.
    comments_dropped: int = 0
    # The documents it kept turns out of.
    documents_dropped: int
    last_dropped_at: datetime | None = None
    retitle_later: bool


class ErasureSuppressionsListOutput(BaseModel):
    # Newest first.
    entries: list[SuppressionEntryOut]
    # Pass as `cursor` for the next page; None when this page is the last.
    next_cursor: str | None = None


class ErasureSuppressionsRemoveInput(BaseModel):
    """Stop keeping one erased person's words out of later syncs."""

    org: str
    namespace: str
    entry_id: str = Field(
        pattern=r"^sx_[0-9a-f]{12}$", description="The entry id from erasure.suppressions_list."
    )
    confirm: str = Field(default="", description="The entry id again; required.")


class ErasureSuppressionsRemoveOutput(BaseModel):
    removed: bool  # False: the entry was already removed
    # What removal changes: documents already rewritten stay as they are; later syncs and
    # uploads include the person's turns again.
    returns: str


__all__ = [
    "MAX_IDENTIFIERS",
    "CodeRowKind",
    "ErasureSpeakerPreviewInput",
    "ErasureSpeakerPreviewOutput",
    "ErasureSuppressionsListInput",
    "ErasureSuppressionsListOutput",
    "ErasureSuppressionsRemoveInput",
    "ErasureSuppressionsRemoveOutput",
    "MatchBasis",
    "SpeakerCodeRow",
    "SpeakerHeld",
    "SpeakerIdentifiersInput",
    "SpeakerMatchedId",
    "SpeakerMirrorLine",
    "SpeakerNameSuggestion",
    "SpeakerNamingDecision",
    "SpeakerPreviewDocument",
    "SpeakerPreviewNamespace",
    "SpeakerQuotingDecision",
    "SpeakerResolved",
    "SpeakerSuggestionSource",
    "SpeakerTitle",
    "SpeakerUnchecked",
    "SuppressionEntryOut",
    "SuppressionIdentifierCounts",
    "UncheckedReason",
]
