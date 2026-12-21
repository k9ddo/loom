"""Wire models of `knowledge.source.*`: the document sources a namespace's admins, or
its writers from their own connected accounts, register for Loom to pull from. No
output carries a credential."""

from __future__ import annotations

from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
)

from server.code.domain.index.remote import OptionalRepoReference, RepoReference
from server.core.content_tag import CONTENT
from server.core.input_bounds import ClosedModel
from server.knowledge.api.models_archive_import import KnowledgeSourceArchiveImport
from server.knowledge.api.models_catalog import (
    ArchivedOnField,
    AuthorityField,
    CardDescriptionField,
    CardTagsField,
    ExamplesField,
    ItemDescriptionsField,
    ItemTagsField,
    KnowledgeSourceRate,
    PreferredSourcesField,
    SourceCardSummary,
)
from server.knowledge.api.models_inspect import CascadeCounts
from server.knowledge.api.models_knowledge import DocumentChecksHeld
from server.knowledge.api.models_legal_holds import HOLD_FIELDS, omit_none
from server.knowledge.domain.assigned_source import (
    DEFAULT_MAX_DOCUMENTS,
    MAX_ASSIGNED_DOCUMENTS,
    MAX_ASSIGNED_ITEMS,
    MAX_ITEM_ID_BYTES,
)
from server.knowledge.domain.mcp_worker_source import WorkerMode
from server.knowledge.domain.rate_budget import CLASSES_MAX, METHOD_CLASS_RE, RPS_MAX, RPS_MIN
from server.knowledge.domain.removal_request import MAX_REQUESTER
from server.knowledge.domain.removals import Reason
from server.knowledge.domain.screen import ALLOW_PATTERN_CHARS_MAX, ALLOW_PATTERNS_MAX
from server.knowledge.domain.source_controls import MAX_RETENTION_DAYS
from server.knowledge.domain.source_crawl import MAX_PEOPLE
from server.knowledge.domain.source_exclusions import MAX_ADDRESSES
from server.knowledge.domain.source_rules import MAX_RULE_CHANGES, NOTE_CHARS
from server.knowledge.domain.sources import (
    MAX_BACKFILL_DAYS,
    MAX_CONFIRM_CHANNELS,
    MAX_DEPTH,
    MAX_FOLLOW_GLOBS,
    MAX_GLOB_CHARS,
    MAX_ITEMS,
    MAX_PAGE_STORE_IDS,
    MAX_PROJECTS,
    MAX_SLACK_CHANNELS,
    MAX_WALK_FOLDERS,
)
from server.operations.base import CREDENTIAL
from server.operations.reply_shape import ReplyChars

# A pasted link is short; anything longer is no link to a folder or a page.
MAX_LINK_CHARS = 2048  # not a setting: the wire's bound on one link
_Link = Annotated[str, Field(max_length=MAX_LINK_CHARS)]


# ---------------------------------------------------------------------------------------
# Source retention (`knowledge.source.set_retention`; docs/architecture/source-governance.md)
# ---------------------------------------------------------------------------------------


class RetentionByType(BaseModel):
    """Documents by item type."""

    meeting_transcript: int = 0
    slack_thread: int = 0
    slack_channel_day: int = 0
    other_document: int = 0


class StoreCheck(BaseModel):
    """A recording source's Zoom check: Loom asked Zoom about each transcript it holds, the
    evidence follow-the-store is turned on against."""

    state: Literal["none", "running", "done", "failed", "stale"] = Field(
        ...,
        description="none: never checked; running; done; failed (error says why); stale: done "
        "more than 7 days ago, so it no longer turns follow_store on.",
    )
    check_id: str = Field(
        "",
        description="The check's id, as the next.check_id of the store_check change confirmed "
        "against it names it; '' when no check ran.",
    )
    checked: int = Field(0, description="Transcripts the check has asked Zoom about.")
    total: int = Field(0, description="Transcripts Loom held when the check started.")
    missing_at_store: int = Field(
        0,
        description="Transcripts Zoom answered it no longer has, while it still shows the meeting.",
    )
    started_at: AwareDatetime | None = Field(None, description="When the check started, UTC.")
    finished_at: AwareDatetime | None = Field(None, description="When it finished, UTC.")
    usable_until: AwareDatetime | None = Field(
        None, description="Until when a done check turns follow_store on, UTC."
    )
    error: str = Field("", description="Why a failed check stopped; '' otherwise.")


class WouldDelete(BaseModel):
    """What a retention change deletes for good when it applies, counted as of `as_of`."""

    documents: int = Field(
        ...,
        description="Documents the change deletes for good when it applies; held documents "
        "are counted in documents_on_hold instead.",
    )
    by_type: RetentionByType = Field(..., description="documents by item type.")
    decisions_deleted: int = Field(
        ..., description="Mined decisions deleted with them, those no person kept."
    )
    restorable: Literal[False] = Field(
        False, description="Always false: these deletions cannot be restored."
    )
    decisions_kept: int = Field(
        ...,
        description="Mined decisions a person kept (pinned, confirmed, edited or with an "
        "outcome), which stay and read 'source gone'.",
    )
    decisions_exact: bool = Field(
        True,
        description="False when the change deletes more than 5,000 documents: "
        "decisions_deleted and decisions_kept then count the decisions of the first 5,000 "
        "only and are lower bounds.",
    )
    documents_on_hold: int | None = Field(
        None,
        description="Counted documents under a legal hold, deleted when the hold is "
        "released; namespace admins only.",
    )
    unknown_time: int = Field(
        ..., description="Documents in scope with no item time, which retention never deletes."
    )
    shortened: int = Field(
        0,
        description="Chat threads kept with their newer messages that lose those past "
        "retention when the change applies, every earlier version included; held threads "
        "are counted in shortened_on_hold instead.",
    )
    shortened_on_hold: int | None = Field(
        None,
        description="Chat threads under a legal hold that lose their messages past "
        "retention when the hold is released; namespace admins only.",
    )
    as_of: AwareDatetime = Field(..., description="The moment the counts describe, UTC.")
    expires_at: AwareDatetime = Field(
        ..., description="When the preview's hash stops confirming the change, UTC."
    )
    preview_sha256: str = Field(
        "", description="The hash a confirming call sends; only a dry run answers one."
    )
    store_check: StoreCheck | None = Field(
        None,
        description="Turning follow_store on: the Zoom check these documents come from; null "
        "otherwise.",
    )


class PendingChange(BaseModel):
    """A confirmed change that deletes a source's documents when its hour has passed."""

    id: str = Field(..., description="The change's id, as `cancel_pending` names it.")
    cause: str = Field(
        ...,
        description="retention, store_check, or rule:<rule id> (rule alone for a non-admin).",
    )
    deletes_at: AwareDatetime = Field(
        ..., description="When the change applies and its documents are deleted, UTC."
    )
    documents: int = Field(..., description="Documents it deletes then, never counting a held one.")
    by_type: RetentionByType = Field(..., description="documents by item type.")
    previous: dict[str, Any] | None = Field(
        None, description="The values a cancel keeps; namespace admins only."
    )
    next: dict[str, Any] | None = Field(
        None, description="The values the change sets when it applies; namespace admins only."
    )
    confirmed_by: str | None = Field(None, description="Who confirmed it; namespace admins only.")


class EffectiveRetention(BaseModel):
    """The retention that deletes a source's documents first."""

    days: int = Field(..., description="Days the documents are kept.")
    owner: Literal["source", "namespace", "org"] = Field(
        ..., description="Whose setting it is: the source's, the namespace's or the org's."
    )
    clock: Literal["item_time", "ingest_time"] = Field(
        ...,
        description="What the days count from: an item's own time (source retention) or "
        "when Loom stored it (namespace and org retention).",
    )


class SourceRetentionInput(BaseModel):
    """The retention a source starts with (`knowledge.source.add`)."""

    retention_days: int | None = Field(
        None,
        ge=0,
        le=MAX_RETENTION_DAYS,
        description="Days after an item's own time its copy is deleted for good; 0 or unset: "
        "no source retention.",
    )
    retention_scope: Literal["discussions", "all"] | None = Field(
        None,
        description="discussions (meeting transcripts and Slack items) or all documents; "
        "unset: the kind's default (discussions on gdrive, all elsewhere; notion and linear "
        "need all).",
    )
    follow_store: bool | None = Field(
        None,
        description="Recording sources: delete copies of transcripts Zoom deleted, on from the "
        "first sync pass (a new source stores nothing to check); unset: off.",
    )


class KnowledgeSourceSetRetentionInput(BaseModel):
    """Set, preview or cancel one source's retention: a partial update. A change that
    deletes stored documents, or older messages of a chat thread it keeps, needs `confirm`
    equal to the source's name and the `preview_sha256` of an unexpired dry run, and waits
    one hour as a pending change that `cancel_pending` cancels. Turning `follow_store` on
    takes two steps: `start_store_check` first, then, once the check is done, a dry run and
    a confirm of the transcripts it found Zoom deleted. Namespace admin; not served on MCP."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")
    retention_days: int | None = Field(
        None,
        ge=0,
        le=MAX_RETENTION_DAYS,
        description="Days after an item's own time its copy is deleted for good; 0 clears "
        "source retention; unset leaves it.",
    )
    retention_scope: Literal["discussions", "all"] | None = Field(
        None, description="discussions or all; unset leaves it."
    )
    cancel_pending: str = Field(
        "",
        max_length=32,
        description="The id of the source's pending retention change to cancel; nothing else "
        "may be sent with it; default none.",
    )
    dry_run: bool = Field(
        False, description="Answer would_delete and a preview_sha256, and write nothing."
    )
    confirm: str = Field(
        "",
        max_length=64,
        description="The source's name; needed when the change deletes at least one document "
        "or older messages of a chat thread.",
    )
    preview_sha256: str = Field(
        "", max_length=64, description="The hash of an unexpired dry run of the same values."
    )
    follow_store: bool | None = Field(
        None,
        description="Recording sources: delete copies of transcripts Zoom deleted; turning it "
        "on needs a finished store check; unset leaves it.",
    )
    start_store_check: bool = Field(
        False,
        description="Recording sources: start a store check, or answer the one running; "
        "writes nothing else; default false.",
    )


class RetentionValues(BaseModel):
    retention_days: int
    retention_scope: str
    follow_store: bool = False


_FOLLOW_STORE = (
    "Recording sources: whether Loom deletes its copies of transcripts Zoom deleted; false "
    "for every other kind, whose documents deleted at the store are always removed."
)
_STORE_CHECK = (
    "Recording sources, namespace admins only: the Zoom check follow_store is turned on "
    "against; absent for everyone else and for another kind."
)
_SECRET_POLICY = (
    "What the source's document writes do with a credential-shaped value: redact, hold or "
    "refuse; '' for the deployment default (`knowledge_secret_policy_default`)."
)
_SECRET_ALLOW_PATTERNS = (
    "How many allow patterns the source keeps: identifiers that look like credentials and "
    "are kept as written. The patterns themselves are not answered."
)
# A source read's counts of an assigned source's access lists, answered only to a namespace
# admin and dropped when None, and what each says.
ACCESS_COUNT_FIELDS = ("access_missing", "access_stale", "withheld_n1")
_ACCESS_MISSING = (
    "Documents the source's last turn could not store for want of a usable access list "
    "(mirrored sources); namespace admins only."
)
_ACCESS_STALE = (
    "Copies whose access list is past the source's bound now, so no reader is shown them "
    "(mirrored sources; 0 for a namespace source); namespace admins only, and left out when "
    "the count could not be read."
)
_WITHHELD_N1 = (
    "Documents the worker kept back in its last turn because the server stored no access "
    "lists; namespace admins only."
)
# The fields a source read answers only to a namespace admin, dropped when None.
_ADMIN_FIELDS = (
    *HOLD_FIELDS,
    *ACCESS_COUNT_FIELDS,
    "store_check",
    "retirements",
    "rate",
    "rate_budget",
)
_RETENTION_UNREADABLE = (
    "True when Loom could not read the source's stored retention: retention_days and "
    "retention_scope then show the defaults, not the stored values, and the source stays "
    "blocked until its retention is saved again."
)


class KnowledgeSourceSetRetentionOutput(BaseModel):
    name: str = Field(..., description="The source name.")
    retention_days: int = Field(
        ..., description="Days in force now; a pending change's value is in pending_change.next."
    )
    retention_scope: str = Field(..., description="The scope in force now.")
    effective_retention: EffectiveRetention | None = Field(
        None, description="The retention that deletes the source's documents first; null: none."
    )
    changed: bool = Field(..., description="Whether the call wrote anything.")
    would_delete: WouldDelete | None = Field(
        None, description="A dry run's counts; null otherwise."
    )
    pending_change: PendingChange | None = Field(
        None, description="The source's pending retention change; null: none."
    )
    previous: RetentionValues | None = Field(
        None,
        description="The values in force before a call that changed them at once; null otherwise.",
    )
    restored: str = Field("", description="What a cancel kept, as a sentence.")
    retention_unreadable: bool = Field(False, description=_RETENTION_UNREADABLE)
    follow_store: bool = Field(
        False, description="Whether copies of transcripts Zoom deleted are deleted, in force now."
    )
    store_check: StoreCheck | None = Field(
        None,
        description="The source's Zoom check, answered to a call that starts one or turns "
        "follow_store on; null otherwise.",
    )


# ---------------------------------------------------------------------------------------
# Exclusion rules (`knowledge.source.set_rules`; docs/architecture/source-governance.md)
# ---------------------------------------------------------------------------------------

RuleKind = Literal[
    "title_contains",
    "participant",
    "meeting",
    "occurrence",
    "thread",
    "document",
    "author",
    "label",
    "container",
    "path_prefix",
    "min_length",
]
_RuleValue = Annotated[str, Field(max_length=MAX_LINK_CHARS)]


def _reason(default: str) -> Any:
    return Field(None, description=f"Why: privacy, legal, quality or other; default {default}.")


def _requester() -> Any:
    return Field(
        "",
        max_length=MAX_REQUESTER,
        description="Who asked: an email address or a Loom principal (user:<id>); default the "
        "caller. Erased with that user.",
    )


class RuleInput(BaseModel):
    """One exclusion rule to add."""

    kind: RuleKind = Field(
        ..., description="What the rule matches; each source kind takes some kinds."
    )
    value: dict[str, _RuleValue] = Field(
        ...,
        max_length=3,
        description="The kind's typed value: {text}, {email} | {slack_user_id} | "
        "{speaker_name}, {meeting_id}, {meeting_id, date, timezone}, {permalink} | "
        "{channel_id, thread_ts}, {address}: a document's stored address, or a Drive or "
        "Slack link to it, which the server resolves to the address; {author_id}: the "
        'upstream account id of who started or wrote the item | {non_human: "true"}: any '
        "bot, app, integration or webhook; {label}: 1 to 100 characters, any case; "
        "{container_id}: a channel, project, space, folder or repository id, not its name; "
        "{path}: a path from the container's root, matching it and everything below; or "
        "{chars}: 1 to 1,000,000, keeping out an item whose text is shorter.",
        fail_fast=True,
    )
    note: str = Field(
        default="",
        max_length=NOTE_CHARS,
        description="Why the rule exists, for namespace admins; default none, and a mirrored "
        "source's rule keeps none.",
    )
    # A `document` rule's alone, which removes the document for good; refused on the other
    # kinds (`field_not_for_kind`).
    reason: Reason | None = _reason("privacy, on a document rule only")
    requester: str = _requester()


class RuleSample(BaseModel):
    """A stored item a rule matches."""

    title: str = Field(..., description="The stored item's title.")
    first_line: Annotated[str, CONTENT] = Field(
        default="",
        description="A recording's topic, or a Slack message's first line; '' otherwise.",
    )
    item_time: AwareDatetime | None = Field(default=None, description="The item's own time, UTC.")
    matched_field: str = Field(
        ...,
        description="What matched: topic, title, first_line, participant, meeting_id, "
        "starts_at, thread, address, author, label, container, path or length.",
    )
    matched_text: Annotated[str, CONTENT] = Field(
        ..., description="The matched field's value, at most 200 characters."
    )


class RuleUnchecked(BaseModel):
    count: int = Field(default=0, description="Stored items the rule cannot be decided on.")
    reason: str = Field(
        default="",
        description="Why: no_participant_data, no_participant_emails, no_slack_ids, "
        "no_topic, text_not_read, no_author, no_labels, no_container, no_path or no_chars; "
        "'' with count 0.",
    )


class RulePreview(BaseModel):
    """What one added or removed rule matches among the stored items."""

    index: int | None = Field(
        default=None, description="The rule's position in `add`; null for a removal."
    )
    rule_id: str = Field(
        default="",
        description="An existing rule: one removed, or the stored rule an added one repeats; "
        "on a call that wrote, the id an added rule was written under.",
    )
    kind: str = Field(
        default="", description="The rule's kind; '' for a rule this server cannot read."
    )
    matches: int = Field(..., description="Stored items the rule deletes whole.")
    partial: int = Field(
        default=0,
        description="Stored items some, not all, of whose messages the rule matches: the "
        "sync removes those messages from each an hour after the confirm and keeps the rest "
        "(Slack channel-days).",
    )
    sample: list[RuleSample] = Field(
        default_factory=list, description="The first 20 matches, in address order."
    )
    unchecked: RuleUnchecked = Field(
        default_factory=RuleUnchecked,
        description="Stored items the rule cannot be decided on; they stay.",
    )
    warnings: list[Literal["name_only", "over_half"]] = Field(
        default_factory=list,
        description="name_only: a participant rule by a speaker's name, which matches anyone "
        "shown with it; over_half: the rule matches more than half the stored items.",
    )
    meeting_id: str = Field(
        default="",
        description="For a document rule on a recording source's transcript: the meeting id "
        "of its series (from the transcript's metadata or title), so a client can offer a "
        "meeting rule for the whole series; '' otherwise.",
    )


class RuleOut(BaseModel):
    """One active exclusion rule; served to namespace admins only."""

    rule_id: str = Field(..., description="The rule's id, as `remove` names it.")
    kind: str = Field(
        ..., description="The rule's kind; unreadable for a rule this server cannot read."
    )
    value: dict[str, str] = Field(
        ...,
        description="The rule's typed value; {} when unreadable, and for a mirrored source's "
        "rule, whose address names a copy only the readers its access admits may know of.",
    )
    note: Annotated[str, CONTENT] = Field(
        default="", description="Why the rule exists; a document rule's note is its title."
    )
    created_by: str = Field(default="", description="Who added it.")
    created_at: AwareDatetime | None = Field(default=None, description="When it was added, UTC.")
    removed: int = Field(default=0, description="Stored items the rule deleted.")
    excluded: int = Field(
        default=0, description="Items it kept out of the store's current listing window."
    )
    unchecked: int = Field(
        default=0, description="Items the last listing could not check against it."
    )
    pending_change: str = Field(
        default="", description="The id of its pending change; '' when none."
    )


class KnowledgeSourceSetRulesInput(BaseModel):
    """Add, preview, remove or cancel one source's exclusion rules. A rule stops matching
    items before they are fetched, from the moment it is saved; it deletes the stored
    items it matches for good, an hour after the confirm (a `document` rule at once).
    Adding a rule that deletes stored items, and removing one, needs `confirm` equal to
    the source's name; adding one that deletes also needs the `preview_sha256` of an
    unexpired dry run. Sending a stored `document` rule again removes its copy when an
    earlier confirm stopped before it did. A mirrored source takes `document` rules alone,
    and its answers name no copy's title. Namespace admin; not served on MCP."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")
    add: list[RuleInput] = Field(
        default_factory=list,
        max_length=MAX_RULE_CHANGES,
        description="Rules to add, at most 20; default none.",
    )
    remove: list[Annotated[str, Field(max_length=32)]] = Field(
        default_factory=list,
        max_length=MAX_RULE_CHANGES,
        description="Ids of rules to remove, at most 20; default none.",
    )
    dry_run: bool = Field(
        default=False,
        description="Answer previews, would_delete, returns_now and a preview_sha256, and "
        "write nothing.",
    )
    confirm: str = Field(
        default="",
        max_length=64,
        description="The source's name; needed to remove a rule or to add one that deletes "
        "stored items.",
    )
    preview_sha256: str = Field(
        default="", max_length=64, description="The hash of an unexpired dry run of the same call."
    )
    cancel_pending: str = Field(
        default="",
        max_length=32,
        description="The id of a rule's pending change: removes that rule and deletes "
        "nothing; send it alone.",
    )


class KnowledgeSourceSetRulesOutput(BaseModel):
    name: str = Field(..., description="The source name.")
    rules: list[RuleOut] = Field(
        default_factory=list, description="The source's active rules after the call."
    )
    previews: list[RulePreview] = Field(
        default_factory=list,
        description="One entry per added rule, then one per removed rule: a dry run's counts "
        "and samples; on a call that wrote, each added rule's id.",
    )
    would_delete: WouldDelete | None = Field(
        default=None,
        description="A dry run's counts over every added rule; on a call that added a "
        "document rule, what it deleted at once, without a hash; null otherwise.",
    )
    returns_now: int = Field(
        default=0,
        description="Items a removed rule excluded that the store still lists inside "
        "retention, read again at the next sync pass.",
    )
    returns_now_exact: bool = Field(
        default=True,
        description="False when a removed rule excluded more items than Loom records per "
        "rule (500): returns_now is then a lower bound.",
    )
    pending_changes: list[PendingChange] = Field(
        default_factory=list, description="The changes this call opened."
    )
    removed: str = Field(default="", description="What a removal or a cancel did, as a sentence.")
    changed: bool = Field(..., description="Whether the call wrote anything.")


class KnowledgeSourceChannel(BaseModel):
    """One channel of a slack source."""

    # The channel's id (C…).
    id: str
    # Its name without '#', as the last probe or sync pass read it; '' before the first.
    name: str = ""
    # ok, channel_private, channel_external, archived, not_in_channel or
    # channel_not_found.
    status: str = "ok"
    # When reading started (add or read_again), ISO UTC; threads whose first message is up
    # to backfill_days earlier are read too. '' in a probe's answer.
    read_from: str = ""
    # The UTC day (YYYY-MM-DD) reading reaches back to: backfill_days before read_from,
    # never before the source retention's cut-off. '' in a probe's answer.
    read_floor: str = ""
    # The UTC day (YYYY-MM-DD) of the oldest message Slack returned for the channel in its
    # last completed walk; '' before one, and when that walk returned no message.
    oldest_seen: str = ""
    # Stored copies older than oldest_seen that Slack no longer returns and Loom keeps, as
    # the last completed walk counted them: Slack's history stops showing old messages,
    # which is no evidence that they were deleted.
    beyond_api_window: int = 0
    # A channel the follow item found: pending_notice (nothing read until its notice is
    # confirmed), reading, stopped (the app left it, or a pattern no longer matches; its
    # copies retired), follow_capped (past knowledge_source_follow_max_channels: nothing new
    # read, its copies kept) or overlap (an older source of the workspace reads it); '' for
    # a channel item.
    follow: str = ""
    # With `follow`: when the follow item first matched the channel, when it began to wait
    # for its notice, and the confirmation it is read from, ISO UTC; '' otherwise.
    followed_since: str = ""
    pending_since: str = ""
    confirmed_at: str = ""


_PARTICIPANTS = Literal["", "available", "unavailable"]
_SOURCE_PARTICIPANTS = (
    "Recording source: whether the credential reads meeting participants, as its last sync "
    "pass found; `unavailable` names the missing scope; '' for other kinds and before the "
    "first sync pass."
)
_MISSING_SCOPE = "With participants `unavailable`: the scope the credential lacks; '' otherwise."
_CARD_WRITTEN = (
    "The source's card as stored after the call, with this call's lint advice; null when "
    "the call set no card field. A call that sets the card answers the items, `include`, "
    "`config` and `recording_links` of a shared source, and leaves them empty for a "
    "connected, crawl or worker source."
)
_CARD_ADDED = (
    "The card the add stores, with this call's lint advice; a dry run answers the card it "
    "would store. Null when the call set no card field."
)
_RECORDING_LINKS = (
    "Recording source only: whether citations of its transcripts carry the meeting's Zoom "
    "share link with no passcode; false for other kinds."
)
_OPTOUT_REACTION = (
    "slack only: the emoji name whose reaction on a thread's first message keeps the "
    "thread out of Loom; '' when none is set, for other kinds, and when the source's "
    "controls cannot be read."
)
_DISCOVER_ORG_WIDE = (
    "Namespace admins only, and on a crawl source one who also holds org_admin or "
    "platform_admin: true shows the source's org-wide and link-shared copies in search and "
    "listing to every reader their access list admits"
)


class KnowledgeSourceProbe(BaseModel):
    """What a probe that succeeded found; a probe that fails refuses the call."""

    # Documents the source lists now: the first page, 1000 at most, of the folders, of
    # each shared drive and of each filter, and each file item (gdrive); at most 1000
    # (recording); each project's first page (linear); the listed pages and the first
    # 100 pages of each of up to three databases (notion); slack: 0 (a probe reads no
    # message).
    documents: int = 0
    # True when more documents match than were listed, so `documents` is a lower bound.
    more: bool = False
    # Up to five document titles, most recently changed first; [] for slack, whose
    # channels are in `channels`.
    sample: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # Items the probe checked: every item of the probed set while there are at most 20,
    # else the 20 given or added last; every channel of a slack source.
    checked: int = 0
    # True when the probed items were more than the 20 checked.
    sampled: bool = False
    # Slack only: every channel probed, with the name and status Slack answered;
    # `read_from` ''.
    channels: list[KnowledgeSourceChannel] = Field(default_factory=list)
    # Slack: `available` when the token holds users:read and users:read.email (members'
    # names and emails); recording: `available` when it reads past meetings'
    # participants; else `unavailable`; '' for other kinds.
    participants: _PARTICIPANTS = ""
    # With `participants` `unavailable`: the scope the token lacks (Slack: the first of
    # the two).
    missing_scope: str = ""


class KnowledgeSourceFollow(BaseModel):
    """A Slack source's follow item and how its last resolution went."""

    # The item's channel-name patterns: a joined channel is followed when an include
    # pattern matches its name (every one without any) and no exclude pattern does.
    include: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    # The last resolution that read the app's whole channel list, ISO UTC; '' before one.
    resolved_at: str = ""
    # How the last resolution's listing ended: ok or failed (nothing new followed, nothing
    # retired); '' before one.
    read: str = ""
    # Channels waiting for their notice (`slack_follow.waits`: the patterns still match and
    # no confirmation of the notice as it reads now started them), and since when the
    # longest has waited, ISO UTC ('' when none waits).
    pending: int = 0
    oldest_pending_since: str = ""
    # The channels left out past knowledge_source_follow_max_channels, and their names in
    # name order, at most 1,000: knowledge.source.inspect answers the names, list only the
    # count.
    skipped_count: int = 0
    skipped: list[str] = Field(default_factory=list)
    # Names of the matched channels an older source of the workspace reads instead.
    overlap: list[str] = Field(default_factory=list)


_FOLLOW = (
    "Slack only, to a caller shown the items: the follow item's patterns and its last "
    "resolution; null without a follow item."
)


class KnowledgeSourceSyncFields(BaseModel):
    """What the field profile of a source's worker did in its last sync pass."""

    dropped: int = Field(
        default=0, description="Fields the profile left out of the records the reader read."
    )
    redactions: dict[str, int] = Field(
        default_factory=dict,
        description="Values redacted in the fields it kept, by form: domain (an email "
        "address's domain kept), mask (replaced with `masked`) and drop (deleted).",
    )
    refused: int = Field(
        default=0,
        description="Documents not sent: their record does not have the shape the profile "
        "needs, so none of it left the worker.",
    )


class FailedCountsOut(BaseModel):
    """A source's failed items by class, derived from the waits its last turn read."""

    item: int = Field(0, ge=0, description="Items given up for their own failure.")
    dependency: int = Field(
        0,
        ge=0,
        description="Items given up while a dependency (the embedder, an extractor, the "
        "store, the upstream) did not answer.",
    )
    queued: int = Field(
        0,
        ge=0,
        description="Items waiting for another try, those a retry or a recovery re-queued "
        "included.",
    )


class DependencyHoldOut(BaseModel):
    """The dependency a source's sync waits for while it does not answer. Every field has
    a default, so a record a later build adds to still reads."""

    dependency: str = Field(
        "",
        description="The dependency that did not answer: embedder, extractor, store or upstream.",
    )
    since: str = Field("", description="When the outage was first confirmed, ISO UTC.")
    until: str = Field("", description="When the hold ends and the next try starts, ISO UTC.")
    backoff_s: float = Field(
        0.0, ge=0, description="The hold's length in seconds, doubling on each renewal."
    )


class KnowledgeSourceDisabled(BaseModel):
    """What an upstream answered when its admin turned its API off."""

    reason: str = Field(
        ...,
        max_length=64,
        description="The fixed reason code the upstream answered, for example "
        "accessnotconfigured; never upstream text.",
    )
    action: str = Field(
        ...,
        max_length=200,
        description="What an admin of the upstream account does to turn the API back on.",
    )
    at: str = Field(..., description="When Loom recorded the disabled answer, ISO UTC.")


class KnowledgeSourceSync(BaseModel):
    """A source's sync state: the request waiting for the worker, and what its last
    pass over the source did."""

    # When `knowledge.source.sync_now` or an update asked for a sync pass that has not
    # finished yet, ISO UTC; '' = none waiting. The request worker starts the sync pass of
    # a source shared with the whole namespace within a minute, the sync worker's next
    # pass starts every other; the sync pass has finished once this is empty again.
    requested_at: str = ""
    # When the worker last finished a sync pass on the source, ISO UTC; '' = never.
    last_synced_at: str = ""
    # How that sync pass ended: ok, failed, rate_limited, credential_invalid,
    # credential_revoked (a Slack token refused as revoked for a day: see
    # `revoked_purge_at`), upstream_budget_unavailable (the budget store did not answer,
    # so nothing was sent; the next pass retries), dependency_hold (a dependency did not
    # answer, so the pass stopped and charged no item: see `dependency_hold`),
    # upstream_disabled (the upstream's admin turned its API off: no turn runs until an
    # admin updates the source, asks for a sync or a check of the upstream API passes;
    # `disabled` names what to do), or blocked while Loom cannot read what governs the
    # source's documents (nothing is fetched, written or deleted until it can); for a
    # source assigned to a worker subject ok, importing (the listing goes on in the next
    # sync pass), failed (retried by itself), needs_reconnect, blocked or
    # upstream_disabled (a person must act, then ask for a sync) or revoked (access was
    # withdrawn at the provider: assign the source again); '' = never run, or released by
    # a passing check and not synced since.
    status: str = ""
    # Why the source is `blocked`: retention_unreadable, exclusion_rules_unreadable,
    # holds_unreadable or suppression_unreadable for a source whose copies live in the
    # namespace (the first one found); for an assigned source tool_not_allowed,
    # server_off or mapping_changed, or why its sync pass `failed` (rate_limited,
    # upstream_unavailable, timeout, protocol, internal); '' otherwise.
    reason: str = ""
    # When an assigned source's worker last completed a sync pass without an error, ISO
    # UTC; '' = never, and for every other source.
    verified_at: str = ""
    copies_expired_at: str = Field(
        default="",
        description="When the source's copies were last retired because its connection had "
        "not been verified within the bound, ISO UTC; empty when never.",
    )
    last_full_at: str = Field(
        default="",
        description="Only for a source assigned to a worker subject: when a sync pass that "
        "lists every document last completed its listing, ISO UTC; empty when none has, and "
        "while such a listing has started and not completed.",
    )
    absent_held: int = Field(
        default=0,
        description="Only for a source assigned to a worker subject: how many copies its "
        "last full listing no longer named and did not retire, because they were more than "
        "the share one sync pass may retire. They stay searchable until "
        "`knowledge.source.sync_now` with `accept_absent` accepts the loss, or a full "
        "listing names them again. 0 when none is held.",
    )
    copies: int = Field(
        default=0,
        description="With `absent_held` above 0: the copies the source held when that "
        "listing was measured. 0 otherwise.",
    )
    silent: bool = Field(
        default=False,
        description="Only for a source assigned to a worker subject: true while it is not "
        "paused, its last sync pass ended ok or importing, and nobody verified it for more "
        "than a day; its copies are still stored.",
    )
    copies_withheld_at: str = Field(
        default="",
        description="Only for a source assigned to a worker subject: when its copies stop "
        "being served unless its worker verifies the connection first, ISO UTC to the "
        "second; a time in the past has happened. Empty for every other source.",
    )
    copies_delete_at: str = Field(
        default="",
        description="Only for a source assigned to a worker subject: when its copies are "
        "deleted unless its worker verifies the connection first, ISO UTC to the second; "
        "once it has passed, `copies_expired_at` says when the retirement was queued. "
        "Empty for every other source.",
    )
    copies_withheld: int | None = Field(
        default=None,
        description="How many live copies of an assigned source are withheld now, as a "
        "count of documents: present while `copies_withheld_at` has passed and "
        "`copies_delete_at` has not, and 0 when the source holds no copy. None for a "
        "source that is not withheld, for one past its deletion time, and for every other "
        "kind of source.",
    )
    verified_gap_seconds: int = Field(
        default=0,
        description="Seconds between the last two sync passes of an assigned source that "
        "ended without an error; until the first sync pass of its second listing of the "
        "source, the seconds between sync passes its schedule gives. 0 for every other "
        "source.",
    )
    outside_bound: str = Field(
        default="",
        description="`withhold` when the source's sync passes arrive less often than the "
        "bound past which its copies are withheld, `delete` when less often than the bound past "
        "which they are deleted; empty when neither, and for every other source.",
    )
    next_due_at: str = Field(
        default="",
        description="For a source assigned to a worker subject: when its next sync pass is "
        "due, ISO UTC; empty while it waits for a person or is paused. Empty for every "
        "other source.",
    )
    paused_until: str = Field(
        default="",
        description="When the last sync pass ended rate_limited: when the source's upstream "
        "budget lets the next request out, ISO UTC. Empty otherwise.",
    )
    reader_stats: dict[str, int] = Field(
        default_factory=dict,
        description="Only for a source assigned to a worker subject: what its reader counted "
        "in the last sync pass that reported it, by name, such as Markdown fallbacks and "
        "redirects followed or refused. Empty for every other source.",
    )
    profile_changed: bool = Field(
        default=False,
        description="Only for a source assigned to a worker subject: the field profile its "
        "worker's reader reads through changed after copies were made, so some may hold what "
        "the earlier one let leave. False once a full listing that reads through the new one "
        "completes with every document it listed sent again or already current, an absence "
        "check that ran to its end and every copy it found absent retired, and for every "
        "other source.",
    )
    fields: KnowledgeSourceSyncFields | None = Field(
        default=None,
        description="Only for a source assigned to a worker subject whose reader has a field "
        "profile: what the profile left out, redacted and refused in the last sync pass. "
        "Null when it did none of them, for every other source, and for a source whose "
        "copies are in a mirror.",
    )
    slack_changes_reflected_at: str = Field(
        default="",
        description="Slack only: every change Slack's history shows (a message deleted or "
        "edited, a thread deleted, a reply added or deleted) made before this time is "
        "reflected in Loom, ISO UTC. It moves about once a day, once Loom has reread each "
        "readable channel. Empty until each was reread once.",
    )
    slack_reply_edits_reflected_at: str = Field(
        default="",
        description="Slack only: every edit of a reply made before this time, in a thread "
        "with a message in the last 7 days, is reflected in Loom, ISO UTC; usually about 20 "
        "hours behind now. Empty until Loom has reread every such thread once.",
    )
    slack_old_reply_edits_reflected_at: str = Field(
        default="",
        description="Slack only: the same for threads with no message in the last 7 days; "
        "usually 7 days or more behind now.",
    )
    revoked_since: str = Field(
        default="",
        description="Slack only: since when every sync pass found the source's token "
        "revoked, ISO UTC; the status reads credential_revoked once that is a day ago. "
        "Empty while the token is not refused as revoked, and after a rotation.",
    )
    revoked_purge_at: str = Field(
        default="",
        description="With `revoked_since`: when the source's copies are deleted for good "
        "unless the token is rotated first, `revoked_since` plus "
        "LOOM_KNOWLEDGE_SOURCE_REVOKED_PURGE_DAYS, ISO UTC. Empty otherwise.",
    )
    # Files the sync pass's listing returned (every file on a full listing, else those
    # changed since the last complete one).
    documents_seen: int = 0
    # Documents the sync pass wrote: new or changed files.
    changed: int = 0
    # Documents the sync pass retired: files the source no longer has; for a source
    # assigned to a worker subject the copies its commits retired, and with revoked access every
    # copy the source held.
    removed: int = 0
    # Files not ingested: the store gave no https link, no extractor serves their
    # format, the extractor or the source refused them, they are over
    # LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_FILE_BYTES, or they were given up after three
    # passes on the same revision.
    unconverted: int = 0
    # Why, as reason -> files: no_address (no https link), no_extractor, too_large,
    # http_<status> (the source refused or failed that file), unreachable,
    # extraction_failed:<code>, extractor_unavailable, fetch_failed:<error>,
    # write_refused:<code>, write_failed:<error>; for a source assigned to a worker
    # subject too_large, failed, over_cap (the source is at its document limit) and
    # over_budget (the model gateway refused the embedding call for the namespace's
    # identity).
    unconverted_reasons: dict[str, int] = Field(default_factory=dict)
    too_large: int = Field(
        default=0,
        description="How many of the source's files are given up for their size: past "
        "LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_FILE_BYTES, a Drive spreadsheet whose export passes "
        "10 MiB, or a Drive document or spreadsheet whose export the store refuses for size. "
        "Each is tried again as any file given up is: when it changes, or on a full sync "
        "request. 0 when none is.",
    )
    comments_cut: int = Field(
        default=0,
        description="Drive only, with `kind_options.include_comments`: the files the last "
        "sync pass wrote with only their first 500 comments, the section's last line "
        "saying more are not shown. 0 otherwise.",
    )
    comments_unread: int = Field(
        default=0,
        description="Drive only, with `kind_options.include_comments`: the files the last "
        "sync pass wrote without their comments, because the store refused or failed to "
        "list them; each gets them at its next change. 0 otherwise.",
    )
    secrets_masked: int = Field(
        default=0,
        description="The credential-shaped values the last sync pass masked in the "
        "documents it wrote (`[secret removed: <kind>]`), a link that lost a credential's "
        "signature counted as one.",
    )
    secrets_held: int = Field(
        default=0,
        description="The credential-shaped values the last sync pass held: each document "
        "stores a placeholder, and the value is kept sealed apart, out of search and fetch.",
    )
    documents_refused: int = Field(
        default=0,
        description="The documents the last sync pass did not write because they hold a "
        "credential-shaped value and the source's secret policy is `refuse`; each is given "
        "up on its revision and tried again when it changes.",
    )
    # Files not written because a live document at their address is another writer's
    # or another source's.
    skipped: int = 0
    # Why the sync pass failed (an error class and HTTP status, `http_403`, never the
    # source's response text), or what a sync pass that did not fail noted (the pass bound,
    # an incomplete listing, an unreadable item, new files held back at the bound);
    # '' when neither.
    error: str = ""
    checks_held: list[DocumentChecksHeld] = Field(
        default_factory=list,
        description="The files whose write a required regression suite holds, by address, "
        "at most 20: each with the suite, its revision, the state and counts of the "
        "file's text under it, and the `content_sha256` results are recorded under. A "
        "held file of a source Loom syncs is not fetched again until the suite passes "
        "its text or stops covering it, or the file changes; its stored copy stays "
        "served. A source assigned to a worker subject lists the documents whose upload "
        "the suite refused, each with the state and counts of its last refused upload. "
        "Empty when none is held, and for a source whose copies are in a mirror.",
    )
    checks_held_total: int = Field(
        default=0,
        description="How many files a required regression suite holds, the ones "
        "`checks_held` does not list included. 0 when none is held, and for a source "
        "whose copies are in a mirror.",
    )
    held_now: int | None = Field(
        default=None,
        description="How many credential-shaped values the source's documents hold aside "
        "(`hold` secret policy), counted to 201: `knowledge.source.held` lists them. "
        "`knowledge.source.list` fills it; null there for a source whose copies are in a "
        "mirror, whose list leaves out the documents a reader may not read, and when the "
        "count could not be read (noted in `degraded`); null on every other read.",
    )
    dependency_hold: DependencyHoldOut | None = Field(
        default=None,
        description="The dependency the source's sync waits for while it does not answer; "
        "null when none is held.",
    )
    disabled: KnowledgeSourceDisabled | None = Field(
        default=None,
        description="With status upstream_disabled: the reason, what an admin does and when "
        "it was recorded; null otherwise.",
    )
    probe: dict[str, str | int] | None = Field(
        default=None,
        description="The passing check that released the source from upstream_disabled: "
        "{status, at, failures, reason}; null before one.",
    )
    failed_counts: FailedCountsOut | None = Field(
        default=None,
        description="The source's failed items by class; null before a turn that read its "
        "waits, and for a source whose copies are in a mirror.",
    )
    cut_reason: str = Field(
        default="",
        description="Which bound cut the last sync pass short: documents (the worker "
        "pass's document limit), time (the worker pass's time limit), rate_limited (the "
        "source limited the requests), reader_bound (the reader stopped before the end of "
        "its listing) or absence_check (an assigned source's worker ran out of time while it "
        "checked which copies a full listing no longer names); empty when the sync pass ran "
        "to its end, for one written by a build without the field, and for a source whose "
        "copies are in a mirror.",
    )
    # Documents whose stored revision is not yet mined for decisions, as of the last pass.
    pending_extract: int = 0
    # When the worker last mined the source's written documents for decisions, ISO
    # UTC; '' = never.
    last_extracted_at: str = ""
    # Documents that last mining pass read through, each with or without a decision.
    extracted: int = 0
    # Decision rows it tagged source-changed rather than rewriting them (pinned,
    # attested, or with a recorded outcome): their document now says otherwise.
    flagged_pinned: int = 0
    # Documents given up on: three failed tries, or too large for a pass; tried again
    # once the sync writes them again.
    unextracted: int = 0
    # Why an extraction failed: not_run (it could not run on the document, such as one
    # with no chunks for the current embedding model), refused (a read or write it
    # needed was refused for a reason of the moment, or failed), out_of_time (its model
    # reads ran past the pass's read deadline), too_large_for_pass (it ran out of a
    # whole pass's read time) or failed:<error>; or why documents wait: over_cap,
    # switched_off, switch_unread, no_model, held, held:<code> or pass_bound. '' when
    # none.
    extract_error: str = ""


class KnowledgeSourceAccessRule(BaseModel):
    """Who reads the copies a source stores, as codes each surface words
    (docs/features/knowledge.md, Who reads a source's copies)."""

    # `collection_wide`: every reader of the namespace or collection reads every copy,
    # whatever the provider permits; `source_permission_checked`: at most a reader of
    # the place whom the provider's permissions, as the last complete listing read them,
    # admit, while that listing is current; `owner_only`: at most the source's owner;
    # `current_team_access`: a source worker's live source, read by its owner and by each
    # member who links their own account, through that account; `unavailable`: nobody,
    # for `reason`; `not_stated`: this answer does not say, which never means nobody. A
    # client reads a code it does not know as `not_stated`.
    reader_policy: str
    # Why nobody reads an `unavailable` source: `auth_off` (the deployment requires no
    # sign-in, so no reader can be checked), `mirrored_sources_off`
    # (LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED is off), or, for a source worker's
    # registration, `worker_copies_off` (it keeps a copy and
    # LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED is off) or `worker_paused` (it is
    # paused); '' for another policy.
    reason: str = ""
    # Whether the source stores copies of what it reads: false for a source worker's
    # `live` registration; None when `not_stated`, and for a source worker's registration
    # with sign-in off, paused in a copied mode, or with its copies turned off.
    stores_copy: bool | None = None
    # Whether a later pass may bring in documents the items do not name now: false when
    # every item of a gdrive source is one file, true for any other items; None when the
    # caller is not shown the items, or when `not_stated`. Always false for a source
    # worker's registration with a stated policy: it reads the resources it selected.
    later_matches: bool | None = None
    # The provider's shares the permission check does not follow: `groups_not_expanded`
    # (a share to a group admits nobody), `selected_groups_only` (a share to a group
    # admits its members only when the crawl selects the group), `link_shares_not_read`
    # (a share to anyone with the link admits nobody); [] when none.
    limits: list[str] = Field(default_factory=list)
    # For a source assigned to a worker with mirrored access, the seconds a copy's access
    # list is trusted after the worker read it, as every read applies it now: the source's
    # own bound or the deployment's default, never above the cap
    # LOOM_KNOWLEDGE_SOURCE_PERMISSION_LAG_MAX_SECONDS. None for any other source.
    permission_lag_bound_s: int | None = None
    # Whether the source's own bound is above that cap, so reads apply the cap; once a
    # platform admin raises the cap above it, the source's own bound applies again.
    capped: bool = False


class KnowledgeSourceWorker(BaseModel):
    """A source worker's registration: how it reads, and for its operators what it runs on.

    Its owner with the writer role and a namespace administrator see the worker and
    profile; that owner alone sees the account, the registration's id and its team
    access."""

    # How it reads: `live` at query time, `snapshot` once, `selected_refresh` on an
    # interval.
    mode: WorkerMode
    # Seconds between refreshes of a `selected_refresh` registration; None for another
    # mode.
    interval_seconds: int | None = None
    # How many resources the registration selected.
    resource_count: int = 0
    # The worker it runs on; None unless the caller is its owner with the writer role or a
    # namespace administrator.
    worker_id: UUID | None = None
    # The worker profile's digest; '' unless the caller is its owner with the writer role
    # or a namespace administrator.
    profile_digest: str = ""
    # The owner's account on that profile; None unless the caller is its owner with the
    # writer role.
    connection_id: UUID | None = None
    # That account's generation as exact decimal text; '' unless the caller is its owner
    # with the writer role.
    connection_generation: str = ""
    # How the source's last sync pass ended, when it ended and the stamp of a refresh
    # request that waits, ISO UTC. None unless the caller is its owner with the writer role or a
    # namespace administrator; '' to them when nothing is recorded yet.
    status: str | None = None
    last_synced_at: str | None = None
    requested_at: str | None = None
    # When a sync pass last read a resource early because its server said it had
    # changed, ISO UTC. None unless the caller is its owner with the writer role or a namespace
    # administrator; '' to them when none did.
    hinted_at: str | None = None
    # The selected resource ids in stored order, on inspect alone; None on the list and
    # unless the caller is its owner with the writer role.
    resources: list[str] | None = None
    # The registration's id, which a replacement of its selection sends as `replaces`,
    # and whether other members read it through their own accounts; None unless the
    # caller is its owner with the writer role.
    source_id: UUID | None = None
    team_access: bool | None = None


class KnowledgeSourceAssignment(BaseModel):
    """What the subject that assigned a source to a worker subject wrote for it, answered
    to that subject alone."""

    # The host's id of the connection the worker reads through.
    ref: str
    # The connection's generation at the host.
    generation: int
    # The digest of the reader profile the assignment approved.
    profile_digest: str
    # `selected`: the items are the documents; `listed`: the one item is a container.
    selection: str
    # Whether a pass asks the container only for what changed since the last one.
    changed_since: bool


_CARD = (
    "The source's card: the admin's description, tags and grade, and to a namespace admin "
    "the lint findings on its description; null when it could not be read."
)
_CARD_INSPECTED = (
    "The source's card: the admin's description, tags and grade, and to a namespace admin "
    "its item descriptions, item tags and the lint findings on it; null when it could not "
    "be read."
)
# `copies` on an answer that changes a worker source, a closed set: `kept` (the action
# removes no stored copy and starts no expiry), `retiring` (the stored copies are being
# removed), `expiring` (the copies stay until two times pass, which the answer carries),
# `none` (nothing is stored for the source); '' for a source that is not a worker source.
_COPIES = (
    "What the call does to a worker source's stored copies: `kept`, `retiring`, `expiring` "
    "or `none`; '' for any other source."
)


Rps = Annotated[float, Field(ge=RPS_MIN, le=RPS_MAX)]
_RATE = (
    "The source's upstream budget as the budget store holds it, to a namespace admin, and "
    "a connected source's only to an admin who owns it; absent for everyone else, and when "
    "the store did not answer (noted rate_unread)."
)


class KnowledgeSourceRateBudget(ClosedModel):
    """A namespace admin's declared upstream limit for the source's calls. Agents have no
    say: setting it needs admin on the namespace, and for a connected source its owner."""

    declared_rps: Rps | None = Field(
        None,
        description="Requests a second, 0.01 to 10000, of each kind of request the source's "
        "client sends that `classes` does not name; null: the documented rate, else a learned "
        "one.",
    )
    burst: float | None = Field(
        None,
        ge=1,
        le=RPS_MAX,
        description="Requests sent back to back at most, with declared_rps or classes set, up "
        "to 100 times the lowest of those rates; null: the larger of 1 and the rate.",
    )
    classes: dict[str, Rps] = Field(
        default_factory=dict,
        max_length=CLASSES_MAX,
        description="Requests a second, 0.01 to 10000, per method class of the kind's "
        "client, such as a chat method; a class not named runs at declared_rps, else its "
        "documented rate.",
        fail_fast=True,
    )

    # The names are checked here, not as a key pattern: every SDK reads the field as a
    # plain map.
    @field_validator("classes")
    @classmethod
    def _class_names(cls, classes: dict[str, float]) -> dict[str, float]:
        for name in classes:
            if not METHOD_CLASS_RE.fullmatch(name):
                raise ValueError(
                    f"{name[:64]!r} is no method class: a letter, then letters, digits, "
                    "'_' or '.', 64 characters at most"
                )
        return classes


class KnowledgeSourceKindOptions(ClosedModel):
    """Options of a shared source of a native kind.

    The native kinds are `gdrive`, `linear`, `notion`, `recording` and `slack`. Each null
    keeps the stored value on update and takes the kind's default on add."""

    author_tags: bool | None = Field(
        default=None,
        description="Whether the source's documents of every item type are tagged "
        "`author:<name>` from their stamped author; the copies already stored are retagged; "
        "null keeps the stored value on update.",
    )
    include_comments: bool | None = Field(
        default=None,
        description="gdrive only: whether each file's copy ends with a Comments section, "
        "each comment's author name, time and text with its replies, at most 500 comments; "
        "a file takes a change at its next write. Default false; null keeps the stored "
        "value on update.",
    )


_KIND_OPTIONS = (
    "A shared source of a native kind's options, each as stored, null where the kind's "
    "default applies; None for a source that takes none (connected, crawl, a worker "
    "source) and for a caller not shown the items."
)
_AUTHOR_TAG_TYPES = (
    "The document item types (metadata `source_item_type`, '' for a kind's plain "
    "documents) the stored `author_tags` choice covers; None when `kind_options` is."
)


class KnowledgeSourceEntry(BaseModel):
    # The source's name, unique in the namespace.
    name: str
    # The source's kind (`gdrive`: a shared folder of docs, slides, spreadsheets, PDFs,
    # .pptx decks, .docx documents, .xlsx workbooks and Markdown, text, CSV and HTML
    # files; `linear`: a project tracker's project documents; `notion`: a
    # page store's pages and databases; `recording`: the transcripts of a meeting
    # store's recordings; `mcp`: a source worker's registration, or a source assigned to a
    # worker subject, which this build lists, inspects, pauses, resumes, refreshes and
    # removes, and reads live when it is a registration; its other operations refuse it
    # with `SOURCE_WORKER_OWNED`).
    kind: str
    # The registration's credential class; never the credential or account identity.
    credential_mode: str = "shared"
    # Whether the caller is this source's canonical owner: a connected source's, or a
    # source worker's registration's in a declared session (the caller the answer shows
    # `worker.connection_id`). False when that cannot be verified and for a source
    # assigned to a worker subject. Its private details may still be withheld (no items,
    # empty sync).
    owned_by_caller: bool = False
    # Whether a worker source is paused: a registration takes no sync pass and serves no
    # copy, an assigned source is not claimed by its worker subject. False for any other
    # source.
    paused: bool = False
    # Namespace-wide or checked mirrored document access.
    access: str = "namespace"
    # Crawl selectors, only for a current org and namespace administrator.
    crawl_options: dict[str, Any] = Field(default_factory=dict)
    # Who connected a connected source: answered to its owner whose standing holds and
    # to an administrator of the namespace; '' to anyone else, with sign-in off, and
    # for every other source.
    owner_subject: str = ""
    # The things the source reads (folders, files, shared drives, filters, pages,
    # databases, projects); [] for a recording source.
    items: list[dict[str, Any]] = Field(default_factory=list)
    # The file kinds a gdrive source reads; [] for another kind.
    include: list[str] = Field(default_factory=list)
    # The source's config in the form that names ids per kind, or {} when an item
    # has no place in it; never a credential.
    config: dict[str, Any] = Field(default_factory=dict)
    # Token subject of whoever added it (a connected source's owner); '' with auth off.
    created_by: str = ""
    # When it was added, ISO UTC.
    created_at: str = ""
    # The source's sync state: a waiting request and the last pass.
    sync: KnowledgeSourceSync = Field(default_factory=KnowledgeSourceSync)
    # Who reads the source's copies; None from a build that does not state it.
    access_rule: KnowledgeSourceAccessRule | None = None
    # The subject whose token syncs a source assigned to a worker subject; '' for every
    # other source.
    worker_subject: str = ""
    # The reader an assigned source's worker subject runs; '' for every other source.
    reader: str = ""
    reader_options: dict[str, Any] | None = Field(
        default=None,
        description="The reader profile's options as the worker last reported them, on a "
        "source assigned to a worker subject; None for every other source, and before the "
        "first sync pass that reports them.",
    )
    # The subject that assigned the source, which alone changes it; '' for every other
    # source.
    managed_by: str = ""
    # The documents an assigned source keeps, at most; 0 for every other source.
    max_documents: int = 0
    # The start of the `source_uri` of every copy an assigned source keeps,
    # `source-doc:<source id>:`: a search's `uri_prefix` for that source alone, and with
    # the SHA-256 hex of a document id a copy's address; '' for every other source.
    uri_prefix: str = ""
    # Whether the sync worker mines the source's documents for decisions; false for a
    # shared source with mining turned off, and for a mirrored source and one assigned
    # to a worker subject, which are never mined.
    mine_decisions: bool = False
    # Whether search and listing show the source's org-wide and link-shared copies to
    # every reader their access list admits (`discover_org_wide`); false while they show
    # them only to a reader the list names.
    discover_org_wide: bool = False
    # The repository id the source's documents are tagged `repo:<id>` with; '' none.
    repo: str = ""
    kind_options: KnowledgeSourceKindOptions | None = Field(default=None, description=_KIND_OPTIONS)
    author_tag_types: list[str] | None = Field(default=None, description=_AUTHOR_TAG_TYPES)
    # A source worker's registration: how it reads and what it runs on; None for every other
    # source.
    worker: KnowledgeSourceWorker | None = None
    # How many documents the source's exclusion list keeps out of it
    # (`knowledge.source.exclude`); 0 for a list that cannot be read, and for a mirrored
    # source, whose list is not shown.
    excluded: int = 0
    # Slack only, to a caller shown the items: each channel with its name, status, when
    # reading started, its read floor, the oldest day Slack returned and the copies kept
    # that Slack no longer returns, then each followed one read; [] otherwise. `follow`
    # counts the other followed channels, and inspect names them.
    channels: list[KnowledgeSourceChannel] = Field(default_factory=list)
    # Slack only, to a caller shown the items: how many days before each channel was added
    # its threads are also read; None otherwise.
    backfill_days: int | None = None
    # Slack only, to a caller shown the items: the backfill window in days, or the source
    # retention when shorter, which counts back from today, not from a channel's
    # read_from; each channel's read_floor is the day it reads back to. None otherwise.
    read_floor_days: int | None = None
    # Slack only, to a caller shown the items: the notice to post in each channel, as it
    # reads for the source now; '' otherwise, and when it could not be built.
    notice: str = ""
    follow: KnowledgeSourceFollow | None = Field(default=None, description=_FOLLOW)
    # Legal holds, answered to a namespace admin only: whether a hold names the source
    # (its documents can't be deleted or moved), the holds that name it ("H-7"), how
    # many of its documents any hold preserves (by the source or by address), and per
    # cause the deletions of its documents that wait on a hold.
    on_hold: bool | None = None
    hold_ids: list[str] | None = None
    documents_on_hold: int | None = None
    deferred_deletions: dict[str, int] | None = None
    # Source retention (docs/architecture/source-governance.md); a source whose copies live
    # elsewhere takes none and answers the defaults.
    retention_days: int = Field(
        0, description="Days after an item's own time its copy is deleted for good; 0: none."
    )
    retention_scope: str = Field(
        "",
        description="What retention reaches: discussions or all; '' for a source that takes "
        "no retention.",
    )
    effective_retention: EffectiveRetention | None = Field(
        None,
        description="The retention that deletes the source's documents first: its own, its "
        "namespace's or its org's; null: none.",
    )
    retention_unknown_time: int = Field(
        0,
        description="Documents in scope with no item time, which retention never deletes, "
        "as of the source's last governance pass.",
    )
    retention_pending: int = Field(
        0,
        description="Documents past retention and not deleted yet, and held chat threads "
        "that lose their messages past it once the hold ends, as of the source's last "
        "governance pass; held ones count for namespace admins only.",
    )
    pending_changes: list[PendingChange] = Field(
        default_factory=list,
        description="Confirmed changes that delete the source's documents when their hour "
        "has passed; previous, next and confirmed_by for namespace admins only.",
    )
    retention_unreadable: bool = Field(False, description=_RETENTION_UNREADABLE)
    follow_store: bool = Field(False, description=_FOLLOW_STORE)
    store_check: StoreCheck | None = Field(None, description=_STORE_CHECK)
    recording_links: bool = Field(default=False, description=_RECORDING_LINKS)
    optout_reaction: str = Field(default="", description=_OPTOUT_REACTION)
    secret_policy: str = Field(default="", description=_SECRET_POLICY)
    secret_allow_pattern_count: int = Field(default=0, description=_SECRET_ALLOW_PATTERNS)
    participants: _PARTICIPANTS = Field(default="", description=_SOURCE_PARTICIPANTS)
    missing_scope: str = Field(default="", description=_MISSING_SCOPE)
    rule_counts: dict[str, int] = Field(
        default_factory=dict,
        description="Active exclusion rules by kind; served to every reader.",
    )
    excluded_items: dict[str, int] = Field(
        default_factory=dict,
        description="Items exclusion rules kept out of the store's current listing window, "
        "by rule kind; served to every reader.",
    )
    rules: list[RuleOut] | None = Field(
        None,
        description="The source's active exclusion rules with their values and notes; "
        "namespace admins only, null otherwise.",
    )
    cascade: CascadeCounts | None = Field(
        None,
        description="Decisions mined from this source's documents that were retired, deleted "
        "for good or kept after their document was removed; null when the counts could not "
        "be read.",
    )
    card: SourceCardSummary | None = Field(default=None, description=_CARD)
    rate: KnowledgeSourceRate | None = Field(default=None, description=_RATE)
    access_missing: int | None = Field(default=None, description=_ACCESS_MISSING)
    access_stale: int | None = Field(default=None, description=_ACCESS_STALE)
    withheld_n1: int | None = Field(default=None, description=_WITHHELD_N1)

    @model_serializer(mode="wrap")
    def _omit_admin_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return omit_none(handler(self), _ADMIN_FIELDS)


class KnowledgeSourceListInput(ReplyChars):
    """A namespace's document sources, each with its sync state and who reads its copies.
    Any reader of the namespace may list them; the credential is never returned."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the sources live in.")


class KnowledgeSourceCopyCounts(BaseModel):
    """What the namespace's sources assigned to a worker subject count, from the sync
    states the list shows."""

    expired_sources_week: int = Field(
        default=0,
        description="Assigned sources whose copies were retired for their age "
        "(`sync.copies_expired_at`) within the last seven days.",
    )
    silent_sources: int = Field(
        default=0, description="Assigned sources for which `sync.silent` holds."
    )
    withheld_sources: int = Field(
        default=0,
        description="Assigned sources whose copies are withheld now with their deletion "
        "still ahead (`sync.copies_withheld` is a number), whether or not they hold a copy.",
    )


class KnowledgeSourceListOutput(BaseModel):
    # The namespace's active sources, by name.
    sources: list[KnowledgeSourceEntry] = Field(default_factory=list)
    copy_counts: KnowledgeSourceCopyCounts = Field(
        default_factory=KnowledgeSourceCopyCounts,
        description="How many of the listed assigned sources are silent, how many lost "
        "their copies to the age bound this week, and how many have withheld copies; zeros "
        "in a namespace with none.",
    )
    # Whether this deployment runs the sync worker (LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED);
    # false: sources are stored and probed, but nothing pulls from them.
    enabled: bool = False
    # False where add would refuse the namespace (PERSONAL_NAMESPACE, NAMESPACE_INACTIVE).
    accepts_sources: bool = True
    # Whether knowledge.source.add and rotate answer on this deployment
    # (LOOM_KNOWLEDGE_SOURCE_SELF_SERVICE_ENABLED); the page offers neither when false.
    self_service: bool = True


_ITEMS_DESCRIPTION = (
    f"The things the source reads, each an object with a `type`: "
    f"1-{MAX_ITEMS} for gdrive, 1-{MAX_PROJECTS} for linear, 1-{MAX_PAGE_STORE_IDS} "
    f"for notion and 1-{MAX_SLACK_CHANNELS} for slack; gdrive: "
    f"{{type: folder, id, recursive (default false; subfolders to a depth of "
    f"{MAX_DEPTH}, at most {MAX_WALK_FOLDERS} subfolders per source)}}, "
    f"{{type: file, id}}, "
    f"{{type: shared_drive, id}} (a folder of the same id given beside it adds nothing), "
    f"{{type: filter, any of name_contains (the store matches it at the start of a word in "
    f"the name), kinds (as include), modified_after (YYYY-MM-DD), in (a folder id)}}; "
    f"notion: {{type: page | database, id}}; "
    f"linear: {{type: project, id (a UUID) or slug_id (the 12 hex characters a project "
    f"link ends with)}}; slack: {{type: channel, id (C…)}}, and at most one {{type: follow, "
    f"include, exclude}}: lists of at most {MAX_FOLLOW_GLOBS} channel-name patterns of "
    f"a-z, 0-9, -, _, * and ? up to {MAX_GLOB_CHARS} characters, which reads every joined "
    f"public channel whose name an include pattern matches (every one without include) "
    f"and no exclude pattern does, each once a person confirms its notice "
    f"(knowledge.source.update confirm_channels); it counts as one item."
)
_LINKS_DESCRIPTION = (
    "Links to folders, files, documents, slides, pages, databases, projects or Slack "
    "channels, read as items (`knowledge.source.parse_links`); an unreadable link refuses "
    "the call (BAD_LINK)."
)


class KnowledgeSourceCrawlSubject(ClosedModel):
    """An explicitly selected Workspace person or group, resolved through Directory."""

    type: Literal["person", "group"] = Field(
        ...,
        description="`person`, or `group`, which the Directory expands to its members.",
    )
    email: str = Field(
        ...,
        max_length=512,
        description="The selected person's address, or a group's primary address.",
    )


class KnowledgeSourceCrawlOptions(ClosedModel):
    """Delegation identity and the complete bounded union of selected people."""

    directory_subject: str = Field(
        ..., max_length=512, description="The delegated Directory reader's address."
    )
    subjects: list[KnowledgeSourceCrawlSubject] = Field(
        ...,
        min_length=1,
        max_length=MAX_PEOPLE,
        description="The people and groups to expand, at most 2000 people in total.",
        fail_fast=True,
    )


class KnowledgeSourceCrawlProof(BaseModel):
    """The read-only delegation proof, without person addresses or credentials."""

    # Each configured subject as a keyed hash of `kind:address`, so the proof names no
    # address.
    subject_hashes: list[str]
    # The read-only scopes the delegation granted.
    read_scopes: list[str]
    # The write scopes the store refused the delegation.
    write_denials: list[str]
    # The eligible people the selection expanded to.
    members: int


class KnowledgeSourceAddInput(BaseModel):
    """Register a document source on a namespace, read with a shared credential, the
    caller's connected account, or a delegated Workspace crawl. It names a kind and what
    it reads (items and links, or a config). A namespace admin may with a shared
    credential, and a writer with their own connected account. Access is probed (a check
    of every item, or of the 20 given last, and a listing) before anything is stored; a
    probe that fails stores nothing. A name is refused while documents the sync worker
    wrote for an earlier source of that name are live. A shared credential is stored
    encrypted and never returned; a connected source stores none. A crawl source
    requires current org and namespace administration, and its probe checks the
    delegation, not the items: each sync pass checks the items as each selected
    person."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(
        ...,
        description=(
            "The namespace or collection the documents live in; a person's own "
            "(personal-…, single sign-on u-<name>-<hash>, col-me-…, or one claimed at "
            "sign-up) is refused."
        ),
    )
    name: str = Field(
        ...,
        description="Source name: 2-32 lower-case letters, digits, - or _, starting with a "
        "letter; trimmed and lower-cased.",
    )
    kind: str = Field(
        ...,
        description="The source kind: `gdrive` (a shared-folder store), `linear` (a project "
        "tracker's project documents), `notion` (a page store's pages and databases), "
        "`recording` (Zoom recording transcripts) or `slack` (public Slack channels, read "
        "with an internal app's bot token). Meet transcripts and notes use `gdrive`.",
    )
    items: list[dict[str, Any]] | None = Field(
        None, max_length=MAX_ITEMS, description=_ITEMS_DESCRIPTION
    )
    links: list[_Link] | None = Field(None, max_length=MAX_ITEMS, description=_LINKS_DESCRIPTION)
    config: dict[str, Any] | None = Field(
        None,
        description="What the source reads in the form that names ids per kind, instead of "
        "items or links; gdrive: {folder_ids: [1-20 folder ids], include: [docs, slides, pdf, "
        "pptx, docx, sheets, xlsx, md, txt, csv, html] (default docs, slides, pdf, pptx)}; "
        "linear: {project_ids: [1-20 project ids, "
        "UUIDs]}; notion: {page_ids: [...], database_ids: [...]} (1-20 ids in all); "
        "recording (config only): {provider: zoom, ids: [1-20 meeting ids]}.",
    )
    include: list[str] | None = Field(
        None,
        description="gdrive with items or links: the file kinds read, of docs, slides, pdf, "
        "pptx, docx, sheets (every tab of a native spreadsheet), xlsx, md, txt, csv, html "
        "(default docs, slides, pdf, pptx).",
        fail_fast=True,
    )
    credential_mode: Literal["shared", "connected", "crawl"] = Field(
        "shared",
        description=(
            "Use shared credentials, your connected account, or approved Workspace delegation."
        ),
    )
    crawl_options: KnowledgeSourceCrawlOptions | None = Field(
        None,
        description="Crawl only: delegation identity and explicit people or groups; default none.",
    )
    credential: str = Field(
        "",
        description="The source's read-only credential (gdrive: a service account's JSON key, "
        "with the folders shared to the account read-only; linear: a read-only API key of an "
        "account that sees the projects; notion: an integration token with read content "
        "access, the pages and databases shared to it; recording: a server-to-server app's "
        "{account_id, client_id, client_secret} with read-only "
        "scopes; slack: the bot token (xoxb-…) of an internal app with channels:history and "
        "channels:read, optionally users:read, users:read.email and reactions:read, and no "
        'other scope, bare or as {"bot_token": "xoxb-…"}); stored encrypted, never returned.',
        json_schema_extra=CREDENTIAL,
    )
    mine_decisions: bool = Field(
        True,
        description="Shared credential only: whether the sync worker mines the source's "
        "documents for decisions; false writes the documents and mines none. Default true. "
        "A connected or crawl source is mirrored and never mined.",
    )
    repo: RepoReference = Field(
        "",
        max_length=256,
        description="Shared credential only: the repository the source's documents describe "
        "(a repository id, `owner/name` or a remote URL you read); each document is tagged "
        "with it, so the names it writes as code become anchors there. Default none.",
    )
    kind_options: KnowledgeSourceKindOptions | None = Field(
        default=None,
        description="Shared credential and a native kind only: the kind's options (BAD_CONFIG "
        "with reason `kind_options` for another source, a key the kind does not take, or a "
        "value its option refuses); default each kind's.",
    )
    members_notified: bool = Field(
        False,
        description="slack only: true says the person adding the source posted the notice (the "
        "dry run's `notice`) in each channel; required for a slack source with a channel item "
        "unless dry_run (a follow item reads nothing before each channel's notice is "
        "confirmed), recorded in the audit log with the caller and time.",
    )
    backfill_days: int | None = Field(
        None,
        ge=0,
        le=MAX_BACKFILL_DAYS,
        description="slack only: how many days before each channel is added its threads are "
        "also read, 0-3,650; default 30; used for channels added later, and changed with "
        "knowledge.source.update. Above 365 it waits until every Loom process knows the "
        "bound (503 until then). A thread is read when its first message is inside the "
        "window; one started earlier is never read, even when people reply to it later.",
    )
    retention: SourceRetentionInput | None = Field(
        None,
        description="Shared credential only: retention in force before the source's first "
        "sync pass; default none.",
    )
    rules: list[RuleInput] | None = Field(
        None,
        max_length=MAX_RULE_CHANGES,
        description="Shared credential only: exclusion rules in force before the source's "
        "first sync pass, at most 20; a document rule is refused (a new source holds no "
        "document yet); default none.",
    )
    recording_links: bool = Field(
        default=False,
        description="Recording source only: whether citations of its transcripts carry the "
        "meeting's Zoom share link with no passcode; default false. The dashboard's form "
        "sends true.",
    )
    description: CardDescriptionField = None
    tags: CardTagsField = None
    item_descriptions: ItemDescriptionsField = None
    item_tags: ItemTagsField = None
    authority: AuthorityField = None
    archived_on: ArchivedOnField = None
    preferred_sources: PreferredSourcesField = None
    rate_budget: KnowledgeSourceRateBudget | None = Field(
        None,
        description="Namespace admins only: the source's declared upstream rate; refused for "
        "a crawl source. Default none: each request runs at its documented rate.",
    )
    discover_org_wide: bool | None = Field(
        None, description=_DISCOVER_ORG_WIDE + "; default false."
    )
    dry_run: bool = Field(False, description="Probe and write nothing.")


class KnowledgeSourceAddOutput(BaseModel):
    # Crawl only: checked scope and keyed-subject proof; None for another credential mode.
    crawl_proof: KnowledgeSourceCrawlProof | None = None
    # The registered source's name, normalised.
    name: str
    # The source kind, normalised.
    kind: str
    # The namespace the source was registered on.
    namespace: str
    # The items as stored; [] for a recording source.
    items: list[dict[str, Any]] = Field(default_factory=list)
    # The file kinds a gdrive source reads; [] for another kind.
    include: list[str] = Field(default_factory=list)
    # The config in the form that names ids per kind, or {} when an item has no place in it.
    config: dict[str, Any] = Field(default_factory=dict)
    # What the probe with the credential found.
    probe: KnowledgeSourceProbe = Field(default_factory=KnowledgeSourceProbe)
    # True when the call only probed.
    dry_run: bool = False
    # Who reads the source's copies; None from a build that does not state it.
    access_rule: KnowledgeSourceAccessRule | None = None
    # The repository id the source's documents are tagged `repo:<id>` with; '' none.
    repo: str = ""
    kind_options: KnowledgeSourceKindOptions | None = Field(default=None, description=_KIND_OPTIONS)
    author_tag_types: list[str] | None = Field(default=None, description=_AUTHOR_TAG_TYPES)
    # Slack only: each channel with its name and status; a real add also says when
    # reading started and its read floor. [] for other kinds.
    channels: list[KnowledgeSourceChannel] = Field(default_factory=list)
    # Slack only: how many days before each channel is added its threads are also read;
    # None for other kinds.
    backfill_days: int | None = None
    notice: str = Field(
        default="",
        description="slack only: the notice to post in each channel before members_notified is "
        "sent: what Loom reads, who can see it, how long it is kept and how to exclude a "
        "thread. '' for other kinds, and when it could not be built.",
    )
    recording_links: bool = Field(default=False, description=_RECORDING_LINKS)
    card: SourceCardSummary | None = Field(default=None, description=_CARD_ADDED)


class KnowledgeSourceUpdateInput(BaseModel):
    """Add items to a registered document source or remove them, change a gdrive
    source's file kinds, turn a shared source's decision mining on or off
    (`mine_decisions`), a recording source's recording links (`recording_links`, turned
    on with `confirm`), or a Slack source's opt-out reaction (`optout_reaction`, set
    with `confirm`) and backfill window (`backfill_days`: a wider one is read over the
    next sync passes, a narrower one removes nothing, and one over 365 days answers 503
    until every Loom process knows the bound). A Slack source's follow item is set or
    replaced by a follow item in `add_items` and removed by one in `remove_items`, with no
    attestation; `confirm_channels`, with `members_notified` and nothing else, starts
    reading the follow item's channels that wait for their notice. A namespace admin may
    for a shared source, and its owner, with writer, for a connected one. The added items
    are probed with the source's credential or its owner's connection (every one, or the
    20 given last) before anything is stored, and a changed `include` probes the file
    items the source keeps; a probe that fails stores nothing. Removing every item is
    refused: remove the source instead. A crawl update requires org and namespace
    administration and reapproves its exact selectors, items and credential for a fresh
    generation; it probes the delegation, not the items, which each sync pass checks as
    each selected person. `paused` pauses or resumes a worker source, which takes no
    other change but its card and, assigned to a worker subject, `rate_budget`: a source
    worker's registration for its owner, with writer, or a namespace admin, and a source
    assigned to a worker subject for the subject that assigned it
    (SOURCE_MANAGED_BY_REGISTRANT for anyone else), whose resume also needs admin. The
    card fields (`description`, `tags`, `item_descriptions`, `item_tags`, `authority`,
    `examples`) set the source's card, of any kind, for a namespace admin, sent with no
    other change; a text that instructs agents or links to another origin, or a tag Loom
    sets itself, is refused and nothing is written. Changed `examples` are run at once,
    as a plain reader of the namespace, and the catalogue card shows the outcome.
    `rate_budget` sets the source's declared upstream rate, for a namespace admin, and
    for a connected source its owner, sent with no other change but `paused` on a source
    assigned to a worker subject."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")
    add_items: list[dict[str, Any]] = Field(
        default_factory=list,
        max_length=MAX_ITEMS,
        description="Items to add, of the forms add takes; one of the same type and id "
        "replaces the stored one, and a folder of the id of a shared drive the source keeps "
        "or is given adds nothing.",
    )
    add_links: list[_Link] = Field(
        default_factory=list,
        max_length=MAX_ITEMS,
        description=(
            "Links to add, read as items; a link to something the source holds names it as "
            "held (a recursive folder, a drive at its root), and an add_items entry for the "
            "same thing wins."
        ),
    )
    remove_items: list[dict[str, Any]] = Field(
        default_factory=list,
        max_length=MAX_ITEMS,
        description=(
            "Items to remove, matched by type and id (a filter by its fields); a folder "
            "entry also removes a shared drive of the same id the source holds. One the "
            "source does not hold is refused (BAD_CONFIG), so a retry after a timeout "
            "inspects the source first."
        ),
    )
    remove_links: list[_Link] = Field(
        default_factory=list,
        max_length=MAX_ITEMS,
        description=(
            "Links to remove, read as items; a folder link also removes a shared drive of "
            "the same id the source holds."
        ),
    )
    crawl_options: KnowledgeSourceCrawlOptions | None = Field(
        None,
        description="Crawl only: replace the explicit delegation selectors; default unchanged.",
    )
    include: list[str] | None = Field(
        None,
        description="gdrive only: the file kinds read, of docs, slides, pdf, pptx, docx, "
        "sheets, xlsx, md, txt, csv, html, replacing the stored ones; default unchanged.",
        fail_fast=True,
    )
    mine_decisions: bool | None = Field(
        None,
        description="Shared source only: whether the sync worker mines the source's "
        "documents for decisions; default unchanged. false stops mining from the next "
        "document and leaves the decisions already mined; true is refused (BAD_CONFIG) for "
        "a mirrored source and for one assigned to a worker subject, which are never mined.",
    )
    paused: bool | None = Field(
        None,
        description="Worker source only: true pauses it and false resumes it; default "
        "unchanged. Sent with no other change; refused (BAD_CONFIG) for any other source.",
    )
    repo: OptionalRepoReference = Field(
        None,
        max_length=256,
        description="Shared source only: the repository its documents describe, as add takes "
        "it; '' clears it and None keeps it. Its live documents are tagged again over the "
        "next sync passes, their text untouched.",
    )
    kind_options: KnowledgeSourceKindOptions | None = Field(
        default=None,
        description="Shared source of a native kind only: the options to set, each null or "
        "absent kept as stored (BAD_CONFIG with reason `kind_options` for another source, a "
        "key the kind does not take, or a value its option refuses); default unchanged.",
    )
    members_notified: bool | None = Field(
        None,
        description="slack only: true says the caller posted the notice in each channel "
        "added, read again or confirmed, or in every channel when backfill_days widens the "
        "window; required with channels in add_items or add_links, read_again, "
        "confirm_channels or a wider backfill_days on a slack source (without it the call "
        "checks the channels and answers the notice, writing nothing), recorded in the audit "
        "log, and refused on MCP: a person gives it.",
    )
    backfill_days: int | None = Field(
        None,
        ge=0,
        le=MAX_BACKFILL_DAYS,
        description="slack only: a new backfill window, 0-3,650 days, default unchanged; a "
        "wider one needs members_notified.",
    )
    read_again: list[str] = Field(
        default_factory=list,
        max_length=MAX_SLACK_CHANNELS,
        description="slack only: channel ids the source holds to check and read again from "
        "now, each with its backfill_days before; after a channel turned private, was shared, "
        "deleted, archived or the app was removed. Needs members_notified.",
    )
    confirm_channels: list[str] = Field(
        default_factory=list,
        max_length=MAX_CONFIRM_CHANNELS,
        description="slack only: ids of the follow item's channels waiting for their notice "
        "(follow pending_notice) to start reading, after a person posted the source's notice "
        "in each; needs members_notified true and no other change in the call; a channel "
        "that no longer waits refuses the call (not_pending, naming it in detail.channels). "
        "Recorded in the audit log, and refused on MCP: a person gives it.",
    )
    expected_notice_sha256: str = Field(
        default="",
        max_length=64,
        description="With confirm_channels: the SHA-256 hex of the notice the person posted; "
        "a different current notice refuses the call (notice_changed) with the new text. '' "
        "checks nothing.",
    )
    optout_reaction: str | None = Field(
        None,
        max_length=100,
        description="slack only: an emoji name; a thread whose first message carries it from "
        "anyone is not read, and removed with its decisions if stored; an unthreaded message "
        "that carries it is left out of its day. A new non-empty name needs confirm = the "
        "source name. '' clears it; default unchanged. Needs the reactions:read scope. A "
        "non-empty name is refused on MCP: a person sets it.",
    )
    recording_links: bool | None = Field(
        default=None,
        description="Recording source only: whether citations of its transcripts carry the "
        "recording's Zoom share link with no passcode; default unchanged. Turning it on needs "
        "confirm equal to the source's name and adds links over the next sync passes; "
        "turning it off stops serving them at once.",
    )
    confirm: str = Field(
        default="",
        max_length=200,
        description="The source's name, to confirm a change that exposes or lets content "
        "back in (turning recording links on), or to set a Slack source's `optout_reaction`.",
    )
    description: CardDescriptionField = None
    tags: CardTagsField = None
    item_descriptions: ItemDescriptionsField = None
    item_tags: ItemTagsField = None
    authority: AuthorityField = None
    examples: ExamplesField = None
    archived_on: ArchivedOnField = None
    preferred_sources: PreferredSourcesField = None
    rate_budget: KnowledgeSourceRateBudget | None = Field(
        None,
        description="Namespace admins only, and for a connected source its owner, sent with "
        "no other change (beside `paused` for a source assigned to a worker): the source's "
        "declared upstream rate; {} clears it, null leaves it as stored. Refused for a "
        "crawl source.",
    )
    secret_policy: Literal["", "redact", "hold", "refuse"] | None = Field(
        None,
        description="Namespace admins only, sent with no other change but "
        "`secret_allow_patterns`: what the source's document writes do with a "
        "credential-shaped value. redact masks it, hold keeps it out of search and fetch "
        "behind a placeholder, refuse stores no such document; '' uses the deployment "
        "default (`knowledge_secret_policy_default`); null leaves it as stored.",
    )
    secret_allow_patterns: (
        list[Annotated[str, Field(min_length=1, max_length=ALLOW_PATTERN_CHARS_MAX)]] | None
    ) = Field(
        None,
        max_length=ALLOW_PATTERNS_MAX,
        description="Namespace admins only, sent with no other change but `secret_policy`: "
        "RE2 patterns of identifiers that look like credentials and are not; a detected "
        "value a pattern matches whole is kept as written. [] clears them; null leaves them "
        "as stored.",
    )
    discover_org_wide: bool | None = Field(
        None, description=_DISCOVER_ORG_WIDE + "; null leaves it as stored."
    )


class KnowledgeSourceUpdateOutput(BaseModel):
    # Crawl only: checked scope and keyed-subject proof; None for another credential mode.
    crawl_proof: KnowledgeSourceCrawlProof | None = None
    # The source updated.
    name: str
    # The source's items as now stored.
    items: list[dict[str, Any]] = Field(default_factory=list)
    # The file kinds a gdrive source reads; [] for another kind.
    include: list[str] = Field(default_factory=list)
    # The config in the form that names ids per kind, or {} when an item has no place in it.
    config: dict[str, Any] = Field(default_factory=dict)
    # The items this call added.
    added: list[dict[str, Any]] = Field(default_factory=list)
    # The items this call removed, as the source held them.
    removed: list[dict[str, Any]] = Field(default_factory=list)
    # Slack only: the channels confirm_channels started reading; [] otherwise.
    confirmed: list[str] = Field(default_factory=list)
    # The repository id the source's documents are tagged `repo:<id>` with; '' none.
    repo: str = ""
    kind_options: KnowledgeSourceKindOptions | None = Field(default=None, description=_KIND_OPTIONS)
    author_tag_types: list[str] | None = Field(default=None, description=_AUTHOR_TAG_TYPES)
    # What the probe of the added items found, or with none added, of the kept file items
    # a changed `include` probes; nothing checked when neither ran.
    probe: KnowledgeSourceProbe = Field(default_factory=KnowledgeSourceProbe)
    copies: str = Field(default="", description=_COPIES)
    copies_withheld_at: str = Field(
        default="",
        description="With `copies` `expiring`: when the paused source's copies stop being "
        "served unless it is resumed and verified first, ISO UTC; '' otherwise.",
    )
    copies_delete_at: str = Field(
        default="",
        description="With `copies` `expiring`: when the paused source's copies are deleted "
        "unless it is resumed and verified first, ISO UTC; '' otherwise.",
    )
    # Slack only: each channel as now stored, with its name, status, when reading
    # started, its read floor, the oldest day Slack returned and the copies kept that
    # Slack no longer returns; [] for other kinds.
    channels: list[KnowledgeSourceChannel] = Field(default_factory=list)
    # Slack only: how many days before each channel was added its threads are read, as in
    # force after the call; None for other kinds.
    backfill_days: int | None = None
    # Slack only: the backfill window in days after the call, or the source retention when
    # shorter, which counts back from today, not from a channel's read_from; each
    # channel's read_floor is the day it reads back to. None for other kinds.
    read_floor_days: int | None = None
    # Slack only: the notice to post in each channel as it reads after the update, so a
    # client can tell when it changed; '' for other kinds, and when it could not be built.
    notice: str = ""
    optout_reaction: str | None = Field(
        default=None,
        description="Slack only: the opt-out reaction this call stored, '' when it cleared "
        "one; null when the call left the reaction as it was, and for other kinds.",
    )
    recording_links: bool = Field(
        default=False,
        description="Recording source only: whether citations of its transcripts carry the "
        "meeting's Zoom share link with no passcode, as in force after the call; false for "
        "other kinds.",
    )
    card: SourceCardSummary | None = Field(default=None, description=_CARD_WRITTEN)


class KnowledgeSourceParseLinksInput(ReplyChars):
    """Read pasted links as a source's items, with no request to any store and
    nothing written: each link answers its kind and item, or why it is unreadable.
    Any reader of the namespace may."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source would live in.")
    links: list[_Link] = Field(
        ..., min_length=1, max_length=MAX_ITEMS, description=f"1-{MAX_ITEMS} links."
    )


class KnowledgeSourceParsedLink(BaseModel):
    # The link as given.
    link: str
    # The source kind that reads it (gdrive, notion, linear); '' when unreadable.
    kind: str = ""
    # The item it names; {} when unreadable.
    item: dict[str, Any] = Field(default_factory=dict)
    # Why the link names no item (another host, no id, a spreadsheet, a single
    # issue); '' when it does.
    unreadable: str = ""


class KnowledgeSourceParseLinksOutput(BaseModel):
    # Each link, in the order given.
    links: list[KnowledgeSourceParsedLink] = Field(default_factory=list)


class KnowledgeSourceInspectInput(ReplyChars):
    """One document source: its items, sync state, documents and who reads its copies.
    The documents are the 200 most recently ingested. Any reader of the namespace may;
    the credential is never returned."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")


class KnowledgeSourceDocument(BaseModel):
    # The document's address in loom.documents (the source's own link to it).
    source_uri: str
    # The document's title.
    title: str = ""
    # The source's own revision stamp of the ingested copy.
    source_revision: str = ""
    # When the copy was ingested, ISO UTC.
    ingested_at: str = ""
    # The upstream's id of the document, as an exclusion of it would keep it: the id
    # the copy's metadata names, else the address; '' for a mirrored source's document.
    document_id: str = ""
    # Whether a legal hold preserves the document, and which ("H-7"); namespace admins
    # only.
    on_hold: bool | None = None
    hold_ids: list[str] | None = None
    item_time: str = Field(
        default="",
        description="The document's source date, ISO UTC (a meeting's start, a file's last "
        "change); '' when unknown or, for a mirrored source, before its turn map exists.",
    )
    time_precision: str = Field(
        default="",
        description="Its turn map's precision: turn, marker or section; '' with no map (as "
        "for a document that is no meeting or chat) or for a caller not shown the source's "
        "details.",
    )

    @model_serializer(mode="wrap")
    def _omit_hold_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return omit_none(handler(self), HOLD_FIELDS)


class KnowledgeSourceExclusion(BaseModel):
    # The address of the copy that was excluded: what `remove` of
    # `knowledge.source.exclude` names to let the document back in.
    source_uri: str
    # The upstream's id of the document; for a source that reads the upstream itself,
    # the address.
    document_id: str = ""
    # The copy's title when it was excluded.
    title: str = ""


class RetirementCount(BaseModel):
    # How the documents' removal was decided: listing (absent from a complete listing),
    # lookup (the item's own answer), feed (a worker's or feed's report), scope_change,
    # retention, rule, privacy_exclusion, opt_out, source_removed, revocation or erasure;
    # '' for records written before removals named one.
    mechanism: str
    # Why the documents went, as their removal records name it.
    cause: str
    # The documents removed, purged or waiting on a legal hold with this mechanism and cause.
    count: int
    # When the newest of them was recorded, ISO UTC.
    last_at: str


class ListingDecision(BaseModel):
    # When the listing decided, ISO UTC.
    at: str
    # The sync pass that read the listing.
    pass_id: str
    # How many items the listing held.
    listing_count: int
    # The sha256 over the listing's distinct item ids, sorted, each followed by a newline.
    listing_digest: str
    # The reader profile digest the source ran under; '' for a source with none.
    profile_digest: str
    # The documents it retired.
    retired: int


class SourceRetirements(BaseModel):
    """How a source's documents were retired and removed over a window of days."""

    # The days counted, back from now.
    days: int
    # The retirements and removals by mechanism and cause.
    counts: list[RetirementCount] = Field(default_factory=list)
    # The newest retirement a listing decided in the window; None when there was none.
    last_listing: ListingDecision | None = None


class SourceDecisions(BaseModel):
    """Decisions mined from a source's live documents, by what a removal would do."""

    unfrozen: int = 0
    frozen: int = 0


class KnowledgeSourceInspectOutput(BaseModel):
    # The source's name.
    name: str
    # The source's kind.
    kind: str
    # The registration's credential class; never the credential or account identity.
    credential_mode: str = "shared"
    # Whether the caller is this source's canonical owner: a connected source's, or a
    # source worker's registration's in a declared session (the caller the answer shows
    # `worker.connection_id`). False when that cannot be verified and for a source
    # assigned to a worker subject. Its private details may still be withheld (no items,
    # empty sync).
    owned_by_caller: bool = False
    # Whether a worker source is paused: a registration takes no sync pass and serves no
    # copy, an assigned source is not claimed by its worker subject. False for any other
    # source.
    paused: bool = False
    # Namespace-wide or checked mirrored document access.
    access: str = "namespace"
    # Crawl selectors, only for a current org and namespace administrator.
    crawl_options: dict[str, Any] = Field(default_factory=dict)
    # Who connected a connected source: answered to its owner whose standing holds and
    # to an administrator of the namespace; '' to anyone else, with sign-in off, and
    # for every other source.
    owner_subject: str = ""
    # The things the source reads; [] for a recording source.
    items: list[dict[str, Any]] = Field(default_factory=list)
    # The file kinds a gdrive source reads; [] for another kind.
    include: list[str] = Field(default_factory=list)
    # The source's config in the form that names ids per kind, or {} when an item
    # has no place in it; never a credential.
    config: dict[str, Any] = Field(default_factory=dict)
    # Token subject of whoever added it (a connected source's owner); '' with auth off.
    created_by: str = ""
    # When it was added, ISO UTC.
    created_at: str = ""
    # The source's sync state: a waiting request and the last pass.
    sync: KnowledgeSourceSync = Field(default_factory=KnowledgeSourceSync)
    # The source's live documents, most recently ingested first, at most 200.
    documents: list[KnowledgeSourceDocument] = Field(default_factory=list)
    # Who reads the source's copies; None from a build that does not state it.
    access_rule: KnowledgeSourceAccessRule | None = None
    # Whether the read check holds a current listing of the provider's permissions
    # (`fresh`, `stale` or `unknown`), to a connected source's owner and, for a source no
    # person owns, the namespace's administrators; '' to anyone else. `stale`: it holds
    # none, so nobody reads the copies, one code for any cause; `unknown`: the state
    # could not be read. The owner is answered while their standing holds; an
    # administrator, for a shared or crawl source whose copies those permissions decide.
    # '' is also what sign-in off and a source with no such state answer, so it confirms
    # nothing.
    permission_evidence: str = ""
    # The subject whose token syncs a source assigned to a worker subject; '' for every
    # other source.
    worker_subject: str = ""
    # The reader an assigned source's worker subject runs; '' for every other source.
    reader: str = ""
    reader_options: dict[str, Any] | None = Field(
        default=None,
        description="The reader profile's options as the worker last reported them, on a "
        "source assigned to a worker subject; None for every other source, and before the "
        "first sync pass that reports them.",
    )
    # The subject that assigned the source, which alone changes it; '' for every other
    # source.
    managed_by: str = ""
    # The documents an assigned source keeps, at most; 0 for every other source.
    max_documents: int = 0
    # The start of the `source_uri` of every copy an assigned source keeps,
    # `source-doc:<source id>:`: a search's `uri_prefix` for that source alone, and with
    # the SHA-256 hex of a document id a copy's address; '' for every other source.
    uri_prefix: str = ""
    # Whether the sync worker mines the source's documents for decisions; false for a
    # shared source with mining turned off, and for a mirrored source and one assigned
    # to a worker subject, which are never mined.
    mine_decisions: bool = False
    # Whether search and listing show the source's org-wide and link-shared copies to
    # every reader their access list admits (`discover_org_wide`); false while they show
    # them only to a reader the list names.
    discover_org_wide: bool = False
    # The repository id the source's documents are tagged `repo:<id>` with; '' none.
    repo: str = ""
    kind_options: KnowledgeSourceKindOptions | None = Field(default=None, description=_KIND_OPTIONS)
    author_tag_types: list[str] | None = Field(default=None, description=_AUTHOR_TAG_TYPES)
    # A source worker's registration: how it reads and what it runs on; None for every other
    # source.
    worker: KnowledgeSourceWorker | None = None
    # The assignment of a source assigned to a worker subject, as the subject that
    # assigned it wrote it; None for any other caller and every other source.
    assignment: KnowledgeSourceAssignment | None = None
    # The documents the source's exclusion list keeps out of it, in the order they
    # were excluded, at most 1,000; [] for a list that cannot be read, and for a mirrored
    # source, whose list is withheld. Its entries name copies only the readers each copy's
    # access admits may know of.
    exclusions: list[KnowledgeSourceExclusion] = Field(default_factory=list)
    # Slack only, to a caller shown the items: each channel with its name, status, when
    # reading started, its read floor, the oldest day Slack returned and the copies kept
    # that Slack no longer returns, then each followed one; [] otherwise. A followed
    # channel's `follow` names its state.
    channels: list[KnowledgeSourceChannel] = Field(default_factory=list)
    # Slack only, to a caller shown the items: how many days before each channel was added
    # its threads are also read; None otherwise.
    backfill_days: int | None = None
    # Slack only, to a caller shown the items: the backfill window in days, or the source
    # retention when shorter, which counts back from today, not from a channel's
    # read_from; each channel's read_floor is the day it reads back to. None otherwise.
    read_floor_days: int | None = None
    # Slack only, to a caller shown the items: the notice to post in each channel, as it
    # reads for the source now; '' otherwise, and when it could not be built.
    notice: str = ""
    follow: KnowledgeSourceFollow | None = Field(default=None, description=_FOLLOW)
    # Legal holds, answered to a namespace admin only: whether a hold names the source
    # (its documents can't be deleted or moved), the holds that name it ("H-7"), how
    # many of its documents any hold preserves (by the source or by address), and per
    # cause the deletions of its documents that wait on a hold.
    on_hold: bool | None = None
    hold_ids: list[str] | None = None
    documents_on_hold: int | None = None
    deferred_deletions: dict[str, int] | None = None
    # The source's retirements and removals over the last 30 days, by mechanism and cause,
    # and its newest listing decision, for its namespace's admins; absent for other
    # callers, and for a mirrored source unless the caller is a platform admin.
    retirements: SourceRetirements | None = None
    # Source retention (docs/architecture/source-governance.md); a source whose copies live
    # elsewhere takes none and answers the defaults.
    retention_days: int = Field(
        0, description="Days after an item's own time its copy is deleted for good; 0: none."
    )
    retention_scope: str = Field(
        "",
        description="What retention reaches: discussions or all; '' for a source that takes "
        "no retention.",
    )
    effective_retention: EffectiveRetention | None = Field(
        None,
        description="The retention that deletes the source's documents first: its own, its "
        "namespace's or its org's; null: none.",
    )
    retention_unknown_time: int = Field(
        0,
        description="Documents in scope with no item time, which retention never deletes, "
        "as of the source's last governance pass.",
    )
    retention_pending: int = Field(
        0,
        description="Documents past retention and not deleted yet, and held chat threads "
        "that lose their messages past it once the hold ends, as of the source's last "
        "governance pass; held ones count for namespace admins only.",
    )
    pending_changes: list[PendingChange] = Field(
        default_factory=list,
        description="Confirmed changes that delete the source's documents when their hour "
        "has passed; previous, next and confirmed_by for namespace admins only.",
    )
    retention_unreadable: bool = Field(False, description=_RETENTION_UNREADABLE)
    follow_store: bool = Field(False, description=_FOLLOW_STORE)
    store_check: StoreCheck | None = Field(None, description=_STORE_CHECK)
    recording_links: bool = Field(default=False, description=_RECORDING_LINKS)
    optout_reaction: str = Field(default="", description=_OPTOUT_REACTION)
    secret_policy: str = Field(default="", description=_SECRET_POLICY)
    secret_allow_pattern_count: int = Field(default=0, description=_SECRET_ALLOW_PATTERNS)
    participants: _PARTICIPANTS = Field(default="", description=_SOURCE_PARTICIPANTS)
    missing_scope: str = Field(default="", description=_MISSING_SCOPE)
    time_precision_counts: dict[str, int] = Field(
        default_factory=dict,
        description="Meeting and chat documents of the source by the time precision of their "
        "turn map: turn, marker, section, and pending for those with no map (an older build's "
        "transcript the backfill has not reached, or a document whose map write failed); {} "
        "for a source with none, for a caller not shown its details, and for a mirrored "
        "source, whose documents are counted for nobody.",
    )
    rule_counts: dict[str, int] = Field(
        default_factory=dict,
        description="Active exclusion rules by kind; served to every reader.",
    )
    excluded_items: dict[str, int] = Field(
        default_factory=dict,
        description="Items exclusion rules kept out of the store's current listing window, "
        "by rule kind; served to every reader.",
    )
    rules: list[RuleOut] | None = Field(
        None,
        description="The source's active exclusion rules with their values and notes; "
        "namespace admins only, null otherwise.",
    )
    # Decisions mined from this source's documents that the cascade retired, deleted for
    # good or kept after their document was removed.
    cascade: CascadeCounts = Field(default_factory=CascadeCounts)
    # Decisions mined from this source's live documents: those a removal would retire or
    # delete, and those a person stands behind that would stay. Approximate: a row a
    # person edited counts as unfrozen here; knowledge.inspect `decisions_of` is exact.
    decisions: SourceDecisions = Field(default_factory=SourceDecisions)
    card: SourceCardSummary | None = Field(default=None, description=_CARD_INSPECTED)
    rate_budget: KnowledgeSourceRateBudget | None = Field(
        default=None,
        description="The source's declared upstream rate as stored, with nulls for none, "
        "to a namespace admin for a source that takes one, and a connected source's only to "
        "an admin who owns it; absent otherwise.",
    )
    rate: KnowledgeSourceRate | None = Field(default=None, description=_RATE)
    archive_imports: list[KnowledgeSourceArchiveImport] = Field(
        default_factory=list,
        description="A chat source's newest five archive import jobs, newest first; namespace "
        "admins only, [] for anyone else.",
    )
    access_missing: int | None = Field(default=None, description=_ACCESS_MISSING)
    access_stale: int | None = Field(default=None, description=_ACCESS_STALE)
    withheld_n1: int | None = Field(default=None, description=_WITHHELD_N1)

    @model_serializer(mode="wrap")
    def _omit_admin_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return omit_none(handler(self), _ADMIN_FIELDS)


class KnowledgeSourceCheckInput(BaseModel):
    """Probe a registered document source with its stored credential or its owner's
    connection now (a check of every item, or of the 20 added last, and a listing). A
    namespace admin may; a connected owner may also check their own source. An
    administrator checking another person's connection receives source-level standing
    only. A crawl check requires org and namespace administration and proves delegated
    scope standing without returning item titles or counts. An API the upstream's admin
    turned off is answered `upstream_disabled`. Nothing is written but the release of a
    source in that status by a probe of the API its turns call; a check of standing
    alone says to sync such a source now."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")


class KnowledgeSourceCheckOutput(BaseModel):
    # The source checked.
    name: str
    # False when the probe failed; `summary` says why.
    reachable: bool = True
    # Documents the source lists now: the first page, 1000 at most, of the folders, of
    # each shared drive and of each filter, and each file item (gdrive); at most 1000
    # (recording); each project's first page (linear); the listed pages and the first
    # 100 pages of each of up to three databases (notion).
    documents: int = 0
    # True when more documents match than were listed, so `documents` is a lower bound.
    more: bool = False
    # Up to five document titles, most recently changed first.
    sample: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # Items the probe checked: every item while there are at most 20, else the 20
    # added last.
    checked: int = 0
    # True when the source holds more items than were checked.
    sampled: bool = False
    # One line: what was found, or why it failed; for slack how many channels are readable
    # and why the others are not, in words.
    summary: str = ""
    # When the probe ran, ISO UTC.
    checked_at: str = ""
    # Slack only: every channel probed, with the name and status Slack answered;
    # `read_from` ''. A channel's state never makes a slack source unreachable.
    channels: list[KnowledgeSourceChannel] = Field(default_factory=list)
    # Slack: `available` when the token holds users:read and users:read.email (members'
    # names and emails); recording: `available` when it reads past meetings'
    # participants; else `unavailable`; '' for other kinds.
    participants: _PARTICIPANTS = ""
    # With `participants` `unavailable`: the scope the token lacks (Slack: the first of
    # the two).
    missing_scope: str = ""


class KnowledgeSourceRotateInput(BaseModel):
    """Replace a registered document source's credential. A namespace admin may;
    the new credential is probed first, and a probe that fails stores nothing. A
    crawl credential requires current org and namespace administration and a
    fresh exact-source delegation approval."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")
    credential: str = Field(
        ...,
        description="The replacement credential, of the same form as add's; stored "
        "encrypted, never returned.",
        json_schema_extra=CREDENTIAL,
    )


class KnowledgeSourceRotateOutput(BaseModel):
    # Crawl only: checked scope and keyed-subject proof; None for another credential mode.
    crawl_proof: KnowledgeSourceCrawlProof | None = None
    # The source whose credential was replaced.
    name: str
    # What the probe with the new credential found.
    probe: KnowledgeSourceProbe = Field(default_factory=KnowledgeSourceProbe)
    # When the credential was replaced, ISO UTC.
    rotated_at: str = ""


class KnowledgeSourceRemoveInput(BaseModel):
    """Retire a registered document source: its registry row goes inactive and its
    credential is cleared. Without `delete_documents` a namespace source's documents stay,
    and a mirrored or assigned source's copies are retired restorably. With
    `delete_documents` true every copy of the source's documents is removed for good and
    cannot be restored: the call records `reason` and `requester` on the source's change
    row, removes copies for up to 20 seconds, answers how many are still live in
    `documents_pending`, and the sync worker removes the rest. A person gives it, so MCP
    refuses it, and it waits until every live server runs the version that records them
    (503 OVERLOADED, reason rollout_incomplete). With it the call also takes a source
    already retired (removed keeping its documents, or retired with its namespace), so
    those documents can still go; without it such a source answers SOURCE_NOT_FOUND. A
    namespace admin may, a connected or worker source's owner with writer, and for a
    crawl source only an admin who also holds the org-wide role; `confirm` must equal
    the name. A worker source keeps its stored registration. A mirrored source, a
    worker source included, always queues retirement of its own copies and answers no
    document count. A crawl source an offline restore retired answers CREDENTIAL_REFUSED:
    the restore already queued its copies. A source assigned to a worker subject is
    removed only by the subject that assigned it or by a platform admin
    (SOURCE_MANAGED_BY_REGISTRANT for anyone else, a namespace administrator included).
    Its copies always go: the call retires them for up to 20 seconds, answers how many are
    still live in `documents_pending`, and the retirement worker retires the rest."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")
    confirm: str = Field(..., description="Type the source name to confirm.")
    delete_documents: bool = Field(
        False,
        description="Remove every copy of the source's documents for good (default false); "
        "MCP refuses it.",
    )
    # With `delete_documents` alone (`needs_delete_documents` otherwise).
    reason: Reason | None = _reason("privacy, with delete_documents only")
    requester: str = _requester()


class KnowledgeSourceRemoveOutput(BaseModel):
    # The source retired.
    name: str
    # Live documents still to go that the call did not remove or retire itself: a
    # namespace source's with `delete_documents` (zero without it), and an assigned
    # source's copies; always zero for a mirrored source because its counts are withheld.
    # That includes a worker source in a mirror.
    documents_pending: int = 0
    # With `delete_documents`: the source's live documents a legal hold preserves. They
    # stay until the hold is released, then are removed. Zero without it.
    documents_on_hold: int = 0
    copies: str = Field(default="", description=_COPIES)
    # True when a removal for good of a mirrored source's documents answers no count: a
    # mirror's counts are withheld, and the change row keeps it.
    documents_withheld: bool = False
    # With `delete_documents`: the source's change that records the removal, with its
    # reason, requester and the copies it found. '' without it.
    change_id: str = ""


class KnowledgeSourceExcludeInput(BaseModel):
    """Keep documents of one source out of it, or let them back in. `add` and `remove`
    name documents by address, the `source_uri` of the source's copy, 1 to 100 over both
    lists. Each address in `add` must hold a live copy of this source, or be on the
    list already: the copy is retired at once. `remove` drops entries and records a full
    sync request, so the documents return at the source's next full sync pass. The list
    holds at most 1,000 documents and 256 KiB. A call on a list that cannot be read writes it
    again from `add` alone. It serves a source whose copies live in the namespace itself,
    and a mirrored source, whose copies live in the namespace's mirror. One assigned to a
    worker subject stores a listed document no more, and only the subject that assigned it
    or a platform admin may change its list (SOURCE_MANAGED_BY_REGISTRANT for anyone
    else). Any other is changed by whoever may remove it (a connected source's owner or a
    namespace admin, a crawl source's current operator, otherwise a namespace admin), and
    the sync worker stores a listed document no more. A mirrored
    source's list keeps each copy's address alone and is not shown by
    knowledge.source.inspect, and changing it waits until every live server enforces it
    (503 OVERLOADED, reason rollout_incomplete). It records why (`reason`) and who asked
    (`requester`); `mode: privacy` is refused: a removal for good is a document rule
    (knowledge.source.set_rules)."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")
    add: list[_Link] = Field(
        default_factory=list,
        max_length=MAX_ADDRESSES,
        description="Addresses (`source_uri`) of the source's copies to exclude; default none.",
    )
    remove: list[_Link] = Field(
        default_factory=list,
        max_length=MAX_ADDRESSES,
        description="Addresses of excluded documents to let back in; default none.",
    )
    mode: Literal["restorable", "privacy"] = Field(
        "restorable",
        description="restorable (default). privacy is refused here: a removal for good is a "
        "document rule (knowledge.source.set_rules) with its dry run and confirm.",
    )
    reason: Reason | None = _reason("other")
    requester: str = _requester()


class KnowledgeSourceExcludeOutput(BaseModel):
    # The source the list belongs to.
    name: str
    # How many documents the list holds now; 0 for a mirrored source, whose list is
    # withheld as knowledge.source.list and inspect withhold it.
    excluded: int = 0
    # The addresses of the copies this call retired.
    retired: list[str] = Field(default_factory=list)


class KnowledgeSourceSyncNowInput(BaseModel):
    """Record a request to sync one document source in its sync state. Nothing is
    fetched on the request. The request worker starts the sync pass of a source shared
    with the whole namespace within a minute, once
    `knowledge_source_sync_request_gap_seconds` have passed since its last sync pass
    (`starts_after`); the sync worker starts its next round with every other source, and
    with one whose last sync pass did not end ok. The sync pass has finished once
    `sync.requested_at` is empty again. A
    namespace admin may, a connected source's owner with writer, and for a crawl source
    only an admin who also holds the org-wide role. A source assigned to a worker
    subject takes the request from any writer of the namespace, one waiting at a time:
    the worker's next claim starts the sync pass. A source worker's registration that
    keeps copies takes it from its owner, with writer, or a namespace admin, one waiting
    at a time: its next sync pass in the sync worker's round reads every selected
    resource once, `full` is ignored, and a `live` one stores nothing to refresh
    (BAD_CONFIG). A paused worker source of either kind answers SOURCE_PAUSED.
    `accept_absent` accepts the retirement an assigned source's sync pass held
    (`sync.absent_held`): it always records a
    request of its own, in place of one that waits, and only the subject that assigned
    the source or a platform admin may send it (SOURCE_MANAGED_BY_REGISTRANT for anyone
    else)."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace the source's documents live in.")
    name: str = Field(..., description="The source name.")
    full: bool = Field(
        False,
        description="Ask for a sync pass that lists every document, not only those changed "
        "since the last sync pass.",
    )
    accept_absent: bool = Field(
        False,
        description="Ask for a full sync pass that may retire every copy the source's "
        "listing no longer names, whatever share of the source they are: the one sync pass "
        "that starts with this request. Default false. A source that is not assigned to a "
        "worker subject holds no retirement and takes it as `full`.",
    )
    retry: list[Literal["item", "dependency"]] | None = Field(
        default=None,
        min_length=1,
        max_length=2,
        description="Give the source's items given up with these failure classes one more "
        "try in the next full listing, keeping every other failure. `dependency`: items "
        "that failed because a dependency (the embedder, an extractor, the store, the "
        "upstream) did not answer; `item`: the items' own failures. A class sent before the "
        "listing starts joins a class already asked for. A full listing reads every item "
        "of the source, so on a large source it can take several turns before every item "
        "is tried. A namespace administrator's option; refused for a source a worker syncs, "
        "and with `full` or `accept_absent`.",
    )

    @field_validator("retry")
    @classmethod
    def _retry_once(cls, v: list[str] | None) -> list[str] | None:
        if v is not None and len(set(v)) != len(v):
            raise ValueError("retry names each class once")
        return v


class KnowledgeSourceSyncNowOutput(BaseModel):
    # The source the request was recorded for.
    name: str
    # Whether this deployment runs the sync worker; false: the request waits until it does.
    # Always true for a source assigned to a worker subject, which that subject syncs. For
    # a source worker's registration it also needs the deployment to keep worker copies.
    enabled: bool = False
    starts_after: str = Field(
        "",
        description="The earliest time the request worker starts this source's sync pass, "
        "ISO UTC; empty when the request waits for the sync worker's next round (a source "
        "that is not shared with the whole namespace, or one whose last sync pass did not "
        "end ok).",
    )
    copies: str = Field(default="", description=_COPIES)
    requeued: dict[str, int] | None = Field(
        default=None,
        description="With `retry`: the items of each class asked for that get one more "
        "try, counted when the request was recorded. A class asked for while a retry "
        "request for another waits joins that request, and a full request already waiting "
        "tries them too. Null without `retry`.",
    )


class KnowledgeSourceAssignedItem(BaseModel):
    # The account host's opaque id of one document, or of the one container of a `listed`
    # source; shown to every reader of the namespace, so never a secret.
    id: str = Field(..., max_length=MAX_ITEM_ID_BYTES)


class KnowledgeSourceWorkerAssignInput(BaseModel):
    """Assign a document source to a worker subject, or change that assignment: the
    subject's own token then syncs the source into this namespace, where every reader of
    the namespace reads its copies, or with `access: mirrored` into the namespace's
    mirror, where each copy is read by the readers its upload's access list admits; a
    mirrored assignment answers 503 OVERLOADED `rollout_incomplete` until every live
    process stores access lists. Another `access` switches a held source: its copies at
    the previous home are retired and its next turn, once they are gone, sends every
    document again to the new one. A switch to `mirrored` applies at once; a switch to
    `namespace` widens who reads the copies, so it needs the `preview_sha256` of
    knowledge.source.worker_assign_preview for the switch (409 PRECONDITION_FAILED,
    `reason` `preview_required` without it, `preview_changed` when the preview no longer
    holds); a switch while the previous one's copies are being retired answers
    SOURCE_RETIRING, and one that waits for every live process to read a switch answers
    503 OVERLOADED `rollout_incomplete`. A namespace administrator other than the worker
    subject assigns, and the subject's kind decides the namespace
    (SOURCE_WORKER_NAMESPACE): an agent's subject syncs only the agent's own namespace;
    any other subject, a service account that runs a worker for a team, syncs only a
    shared namespace, one that is no agent's own and takes a shared source. Only a
    service account calling as itself is ever given a sync pass, so a source that names
    a person is accepted and never synced. The assignment names a reader, the host's id
    of a connection and the documents; its own fields hold no address, tool name or
    credential, which the host's tool channel adds, and an item id is the host's opaque
    id, shown to every reader of the namespace. A call that changes nothing writes
    nothing. Only the subject that assigned the source changes it
    (SOURCE_MANAGED_BY_REGISTRANT); another worker subject, reader or connection is a
    remove and a new assignment (SOURCE_REPLACED), under another name or, once the
    removed source's copies are retired, the same one: until then the name answers
    SOURCE_RETIRING. Refused while the agent has lent its namespace to another agent
    (SOURCE_WORKER_NAMESPACE_SHARED)."""

    org: str = Field(..., description="The org.")
    namespace: str = Field(
        ...,
        description="The namespace the copies live in: the agent's own, or a shared one "
        "for a subject that is no agent's.",
    )
    name: str = Field(..., max_length=64, description="The source name, unique in the namespace.")
    worker_subject: str = Field(
        ...,
        max_length=256,
        description="The subject whose token syncs the source: an agent's "
        "(sa:<trust>:<agent>), or a service account's that is no agent's.",
    )
    reader: str = Field(
        ...,
        max_length=32,
        description="The reader the worker runs: a lower-case letter, then letters, digits or _.",
    )
    ref: str = Field(
        ...,
        max_length=64,
        description="The host's id of the connection: lower-case letters, digits and -.",
    )
    generation: int = Field(..., description="The connection's generation at the host, from 1.")
    profile_digest: str = Field(
        ..., max_length=64, description="The approved reader profile's SHA-256, 64 hex digits."
    )
    selection: str = Field(
        ...,
        max_length=16,
        description="`selected`: the items are the documents; `listed`: the one item is a "
        "container the worker lists on each pass.",
    )
    changed_since: bool = Field(
        False, description="Ask the container only for what changed since the last pass."
    )
    items: list[KnowledgeSourceAssignedItem] = Field(
        ...,
        max_length=MAX_ASSIGNED_ITEMS,
        description=f"1-{MAX_ASSIGNED_ITEMS} distinct ids of at most {MAX_ITEM_ID_BYTES} bytes "
        "for `selected`, or one container id for `listed`; every reader of the namespace "
        "is shown them, so never a secret.",
    )
    max_documents: int = Field(
        DEFAULT_MAX_DOCUMENTS,
        description="The documents the source keeps, at most; from 1 to the deployment's "
        f"LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS, and never above {MAX_ASSIGNED_DOCUMENTS:,}.",
    )
    paused: bool = Field(False, description="Keep the assignment and stop its sync.")
    access: Literal["namespace", "mirrored"] | None = Field(
        None,
        description="`namespace`: every reader of the namespace reads the copies. "
        "`mirrored`: each copy is read only by the readers its upload's access list admits, "
        "through the namespace's mirror. Left out: `namespace` for a new source, and a held "
        "source keeps its own access and its permission_lag_bound_s.",
    )
    permission_lag_bound_s: int | None = Field(
        None,
        ge=60,
        le=604_800,
        description="Seconds a copy's access list is trusted after the worker read it: at "
        "least twice the sync interval and at most "
        "LOOM_KNOWLEDGE_SOURCE_PERMISSION_LAG_MAX_SECONDS. Sent only with access=mirrored; "
        "access=mirrored without it resets the bound to the deployment's default, "
        "LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS raised to twice the sync interval, and a "
        "call that leaves access out keeps the held source's bound.",
    )
    discover_org_wide: bool | None = Field(
        None, description=_DISCOVER_ORG_WIDE + "; null: off for a new source, kept for a held one."
    )
    preview_sha256: str = Field(
        "",
        pattern=r"^([0-9a-f]{64})?$",
        description="Required when the call widens who reads the copies (mirrored to "
        "namespace): the preview_sha256 of knowledge.source.worker_assign_preview for the "
        "switch, which holds while the source's version, the access and the live grants made "
        "on the namespace itself are unchanged. Ignored by the preview and by any other call.",
    )


# How an assignment switches a held source's access: `narrow`, namespace to mirrored;
# `widen`, mirrored to namespace; '' for none.
AccessSwitch = Literal["", "narrow", "widen"]


class KnowledgeSourceWorkerAssignOutput(BaseModel):
    # The source assigned.
    name: str
    # The registration's id: the same across changes, new after a remove.
    source_id: str
    # Whether this call made the source.
    created: bool = False
    # Whether this call wrote a row; false when the assignment was already as sent.
    changed: bool = False
    switch: AccessSwitch = Field(
        "",
        description="How this call switched who reads the source's copies: `narrow` "
        "(namespace to mirrored) or `widen` (mirrored to namespace); '' for no switch. The "
        "copies at the previous home are being retired, and the next turn, once they are "
        "gone, sends every document again.",
    )


class KnowledgeSourceWorkerAssignPreviewInput(KnowledgeSourceWorkerAssignInput):
    """Preview an assignment of a document source to a worker subject and write nothing.
    Send the exact input of knowledge.source.worker_assign: the call makes every check
    the assignment makes, answers the refusal the assignment would, and otherwise says
    who will read the source's copies, whether a copy is stored, whether documents that
    match later are included and how many items are named. For a switch of a held
    source's `access` it also says which way, the copies the source holds now and, for a
    switch to `namespace`, the readers it adds and the `preview_sha256` the assignment
    confirms it with. It takes no lease, so it describes the moment it read: the
    assignment makes every check again."""


class KnowledgeSourceWorkerAssignPreviewOutput(BaseModel):
    # The source's name as the assignment would store it.
    name: str
    # The stored source's id when the assignment would change it or leave it as it is;
    # '' when it would make the source, whose id the assignment makes.
    source_id: str = ""
    # Whether the assignment would make the source.
    created: bool
    # Whether the assignment would write a row; false when the stored assignment is
    # already as sent.
    changed: bool
    # Who will read the copies, as knowledge.source.list and knowledge.source.inspect
    # then answer it for the source.
    access_rule: KnowledgeSourceAccessRule
    # Whether a copy of each document is stored; true for an assigned source.
    stores_copy: bool
    # Whether documents the items do not name now are included later: true for `listed`,
    # whose container the worker lists on each pass; false for `selected`.
    includes_later_matches: bool
    # How many items the assignment names.
    item_count: int
    # For a mirrored assignment, the deployment's limits of `permission_lag_bound_s` in
    # seconds: its least (twice the sync interval), its most and the bound a copy's list
    # gets when none is sent; 0 each for a namespace assignment.
    permission_lag_bound_min_s: int = 0
    permission_lag_bound_max_s: int = 0
    permission_lag_bound_default_s: int = 0
    switch: AccessSwitch = Field(
        "",
        description="How the assignment switches a held source's access: `narrow` "
        "(namespace to mirrored: the copies stop being shown to every reader at once, and "
        "each document is sent again with its list), `widen` (mirrored to namespace: every "
        "reader of the namespace then reads the copies); '' for no switch.",
    )
    copies: int = Field(
        0, description="With a switch: the source's live copies now, where they live now."
    )
    access_stale: int = Field(
        0,
        description="With a switch of a mirrored source: of `copies`, those whose access list "
        "is past the source's bound now; 0 otherwise.",
    )
    readers: int = Field(
        0,
        description="With a widening: the live grants made on the namespace itself, whose "
        "holders then read the copies; 0 otherwise. Readers by another path (a group's "
        "members, a grant on a collection the namespace sits under, a service account that "
        "inherits its creator's grants, a token's own claims) are not counted.",
    )
    preview_sha256: str = Field(
        "",
        description="With a widening: send it with knowledge.source.worker_assign to confirm "
        "the switch; '' otherwise. It covers the source, its version, the access it takes "
        "and the live grants made on the namespace itself (those `readers` counts), never "
        "the counts.",
    )
