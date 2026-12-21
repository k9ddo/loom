"""Wire models of `knowledge.reports.*`."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from server.core.content_tag import CONTENT
from server.core.input_bounds import ClosedModel
from server.core.naming import named
from server.core.request_ids import CALLER_REQUEST_ID
from server.memory.api.models_common import IdentityName
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

ReportKindWire = Literal["missing", "incorrect", "outdated", "remove"]
# knowledge.reports.submit files these; a removal request comes from request_removal.
SubmitKindWire = Literal["missing", "incorrect", "outdated"]
RemoveWhatWire = Literal["item", "my_words"]
ResolutionActionKindWire = Literal[
    "excluded", "deleted_for_good", "rule_added", "speaker_erasure", "declined"
]
ReportStateWire = Literal["open", "taken", "needs_evidence", "resolved", "dismissed"]
TargetKindWire = Literal["", "memory", "document"]
ReportActionWire = Literal["take", "release", "request_evidence", "resolve", "dismiss", "reopen"]
# What `knowledge.reports.list` folds its answer by: the revision a report is about.
GroupByWire = Literal["target"]
# What a resolved report with no target names: a memory row stored under no user, the
# namespace's shared copy of a key, or the namespace's own document; empty for none.
ResolutionKindWire = Literal["", "memory", "shared", "document"]

# The ops whose answer a search reference reports.
SearchOpWire = Literal["search.query", "memory.search", "knowledge.search"]
HitKindWire = Literal["memory", "document"]
# The request ids the transports accept from a caller.
REQUEST_ID_PATTERN = f"^{CALLER_REQUEST_ID.pattern}$"
# Code-shaped text and no closed list: a code a newer build serves is kept.
_CODE_PATTERN = r"^[a-z_]{0,40}$"

_EVIDENCE_HELP = (
    "References only, never copied text: gap:<id>, reflection:<id>, run:<id> or"
    " schema_check:<result id>."
)


def _version_number(v: int | str, name: str) -> int:
    """A version sent as a number or as decimal text, inside the UInt64 it is stored in."""
    if isinstance(v, str):
        if not (v.isascii() and v.isdigit()):
            raise ValueError(f"`{name}` is a version number")
        v = int(v)
    if not 0 <= v < 2**64:
        raise ValueError(f"`{name}` is a version number")
    return v


class KnowledgeReportSearchHit(ClosedModel):
    """One hit of the search a report names."""

    kind: HitKindWire
    key: str = Field(
        min_length=1, max_length=512, description="The memory key, or the document's source URI."
    )
    version: int | str = Field(
        default=0,
        description="The hit's version or revision; a decimal string keeps a memory version"
        " exact in JavaScript.",
    )

    @field_validator("version")
    @classmethod
    def _decimal(cls, v: int | str) -> int:
        return _version_number(v, "version")


class KnowledgeReportSearch(ClosedModel):
    """What a search that found nothing usable answered, as its caller reports it: the
    request id and the verdict fields of the answer, never the query text."""

    request_id: str = Field(
        pattern=REQUEST_ID_PATTERN,
        description="The X-Request-Id of the search's response.",
    )
    op: SearchOpWire = Field(description="The op that searched.")
    abstain_code: str = Field(
        default="", pattern=_CODE_PATTERN, description="The answer's abstain_code."
    )
    term_leg: str = Field(default="", pattern=_CODE_PATTERN, description="The answer's term_leg.")
    retrieval_risk: str = Field(
        default="", pattern=_CODE_PATTERN, description="The answer's retrieval_risk."
    )
    degraded: list[Annotated[str, Field(max_length=200)]] = Field(
        default_factory=list, max_length=8, description="The answer's degraded entries."
    )
    hits: list[KnowledgeReportSearchHit] = Field(
        default_factory=list,
        max_length=20,
        description="The hits the answer served that were not usable.",
    )


class KnowledgeReportsSubmitInput(BaseModel):
    """Report that a memory claim or a document passage is incorrect or outdated, or that
    knowledge is missing. A report never edits its target: a maintainer reviews it and
    resolves it with the revision that fixed the target, or dismisses it with a reason.
    A retry with the same Idempotency-Key returns the same report."""

    org: str
    namespace: str
    agent: str = "-"
    user_id: IdentityName = "-"
    session_id: IdentityName = "-"
    run_id: str = Field(
        default="",
        max_length=128,
        description="The run that hit the problem; '-' and the empty string both mean no run.",
    )
    kind: SubmitKindWire
    target_kind: TargetKindWire = Field(
        default="", description="memory or document; empty for a missing-knowledge report."
    )
    target_key: str = Field(
        default="", max_length=512, description="The memory key, or the document's source URI."
    )
    # The column is UInt64: a larger number must fail here, not at the insert. A decimal
    # string is accepted, as memory.delete_version's version: a memory version is a
    # nanosecond timestamp above 2^53, which a JavaScript number rounds.
    target_version: int | str = Field(
        default=0,
        description="The memory version or document revision you read; a decimal string"
        " keeps a memory version exact in JavaScript.",
    )
    target_sha256: str = Field(
        default="",
        pattern=r"^([0-9a-f]{64})?$",
        description="The content_sha256 an op returned for the target, empty when you have"
        " none: memory.get's for a memory, the document row's for a document.",
    )
    target_doc_id: str = Field(
        default="",
        max_length=64,
        description="For a document: the doc_id knowledge.get returned for the copy you read;"
        " required for a document.",
    )
    problem: str = Field(min_length=1, max_length=2000, description="What is wrong or missing.")
    suggested_correction: str = Field(default="", max_length=4000)
    evidence: list[str] = Field(default_factory=list, description=_EVIDENCE_HELP, fail_fast=True)
    related: list[str] = Field(
        default_factory=list, description="Other report ids about the same problem.", fail_fast=True
    )
    search: KnowledgeReportSearch | None = Field(
        default=None,
        description="For a report with no target: the search that found nothing usable, as"
        " you report it. Stored once, with the first filing.",
    )

    @field_validator("run_id")
    @classmethod
    def _no_run(cls, v: str) -> str:
        # The SDKs send "-" on a call that names no run: stored and checked as none.
        return named(v) or ""

    @field_validator("target_version")
    @classmethod
    def _decimal(cls, v: int | str) -> int:
        return _version_number(v, "target_version")


class KnowledgeReportsSubmitOutput(BaseModel):
    report_id: str
    state: ReportStateWire
    version: int


class KnowledgeReportsGetInput(ReplyChars, PerItemInput):
    """One report, with the problem, the suggested correction and the evidence, when you
    can read its target. A mirrored document's words need the revision it reports."""

    org: str
    namespace: str
    report_id: str = Field(min_length=1, max_length=64)


class ResolutionActionWire(ClosedModel):
    """What an admin did about a removal request."""

    kind: ResolutionActionKindWire = Field(
        description="excluded (out of Loom's reads, restorable), deleted_for_good (a"
        " document rule), rule_added (a meeting or thread rule), speaker_erasure, or declined."
    )
    ref: str = Field(
        default="",
        max_length=128,
        description="The rule id (r_<n>) for rule_added and, optionally, deleted_for_good;"
        " the erasure id for speaker_erasure; empty otherwise.",
    )
    reason: Annotated[str, CONTENT] = Field(
        default="", max_length=500, description="For declined: why, shown to the requester."
    )


class KnowledgeReport(BaseModel):
    report_id: str
    version: int
    kind: ReportKindWire
    state: ReportStateWire
    target_kind: TargetKindWire = ""
    target_key: str = ""
    target_version: int = 0
    # The same version as a decimal string, exact for a JavaScript caller (a memory
    # version is above 2^53, which JSON.parse rounds). Set from `target_version`.
    target_version_text: str = ""
    reporter: str
    assignee: str = ""
    created_at: datetime
    updated_at: datetime
    remove_what: str = Field(
        default="",
        description="For a removal request: item (the meeting or thread) or my_words.",
    )
    resolution_action: ResolutionActionWire | None = Field(
        default=None,
        description="For a removal request: what was done, or why it was declined; none"
        " while nothing was.",
    )

    @model_validator(mode="after")
    def _target_version_text(self) -> KnowledgeReport:
        self.target_version_text = str(self.target_version)
        return self


class KnowledgeReportSearchHitServed(BaseModel):
    kind: str
    key: str
    version: int = 0
    # The same version as a decimal string, exact for a JavaScript caller.
    version_text: str = ""
    recorded: bool = Field(
        default=False,
        description="True when, as the report was filed, the read record held this item"
        " under the report's request id and the reporter's token.",
    )

    @model_validator(mode="after")
    def _version_text(self) -> KnowledgeReportSearchHitServed:
        self.version_text = str(self.version)
        return self


class KnowledgeReportSearchServed(BaseModel):
    """The search a report names, as its reporter stated it. The server confirms no field
    of it; `recorded` on a hit is the one thing it adds."""

    client_reported: bool = Field(
        default=True, description="Always true: the caller stated these fields."
    )
    request_id: str
    # Text, so a stored value never fails a read.
    op: str
    abstain_code: str = ""
    term_leg: str = ""
    retrieval_risk: str = ""
    degraded: list[str] = Field(default_factory=list)
    hits: list[KnowledgeReportSearchHitServed] = Field(
        default_factory=list,
        description="The hits the reporter named that you may know of; the rest are left"
        " out with no count.",
    )


class KnowledgeReportDetail(KnowledgeReport):
    # True when the target changed or was deleted since the report was filed.
    target_changed: bool = False
    problem: Annotated[str, CONTENT]
    suggested_correction: Annotated[str, CONTENT] = ""
    run_id: str = ""
    evidence: Annotated[list[str], CONTENT] = Field(default_factory=list)
    related: list[str] = Field(default_factory=list)
    reason: Annotated[str, CONTENT] = ""
    resolution_revision: str = Field(
        default="",
        description="The revision the report was resolved with: the target's, or the one"
        " the server read at the reference below.",
    )
    resolution_kind: ResolutionKindWire = Field(
        default="",
        description="For a resolved report with no target: what holds the knowledge now,"
        " memory, shared or document; empty otherwise.",
    )
    resolution_key: str = Field(
        default="", description="That memory's key or that document's source URI."
    )
    resolution_agent: str = Field(
        default="", description="For kind memory: the agent the row is stored under."
    )
    # False when the caller cannot read the target now, or it is gone: a maintainer then
    # sees the report without its words, as for a mirrored copy that changed since.
    target_readable: bool = True
    filed_by_me: bool = Field(
        default=False, description="True when the person behind your token filed this report."
    )
    target_agent: str = Field(
        default="",
        description="The agent of the memory row the report is about; empty for a document,"
        " no target, or a row you cannot read now.",
    )
    target_user_id: str = Field(
        default="", description="The user_id of that memory row; empty as target_agent is."
    )
    target_session_id: str = Field(
        default="", description="The session_id of that memory row; empty as target_agent is."
    )
    search: KnowledgeReportSearchServed | None = Field(
        default=None,
        description="For a report with no target: the search its reporter named; none"
        " when they named none.",
    )
    requester_email: str = Field(
        default="",
        description="To the namespace's admins, for a removal request: the reporter's"
        " verified email; empty when they have none.",
    )
    cited_document: str = Field(
        default="",
        description="To the namespace's admins, for a removal request about a decision: the"
        " address of the meeting or thread it cites; empty when it cites none.",
    )


class KnowledgeReportsGetOutput(BaseModel):
    found: bool
    report: KnowledgeReportDetail | None = None


class KnowledgeReportsListInput(ReplyChars, PerItemInput):
    """The namespace's report queue, newest change first: every report for an admin, the
    reports you filed for anyone else. Rows carry no problem text, correction or target
    state: open one with knowledge.reports.get. group_by ["target"] counts the reports,
    reporters and runs of each reported revision instead."""

    org: str
    namespace: str
    states: list[ReportStateWire] = Field(default_factory=list, fail_fast=True)
    kinds: list[ReportKindWire] = Field(default_factory=list, fail_fast=True)
    target_kind: TargetKindWire = ""
    target_key: str = Field(default="", max_length=512)
    assignee: str = Field(default="", max_length=256)
    reporter: str = Field(default="", max_length=256)
    assigned_to_me: bool = Field(
        default=False,
        description="Only reports whose assignee is the person behind your token; not"
        " accepted beside `assignee`.",
    )
    filed_by_me: bool = Field(
        default=False,
        description="Only reports the person behind your token filed; not accepted beside"
        " `reporter`.",
    )
    # A number or decimal text, as the submit's `target_version`. None is no filter; 0 is
    # one: a document that was never numbered is reported at revision 0.
    target_version: int | str | None = Field(
        default=None,
        description="Only reports about this version or revision of `target_key`, which"
        " it is sent with; a decimal string keeps a memory version exact in JavaScript."
        " Default: every revision.",
    )
    group_by: list[GroupByWire] = Field(
        default_factory=list,
        max_length=1,
        description='["target"] answers `targets`, one row for each reported revision'
        " with its counts, in place of `reports`. Default: the reports.",
    )
    limit: int = Field(default=50, ge=1, le=200)

    @field_validator("target_version")
    @classmethod
    def _decimal(cls, v: int | str | None) -> int | None:
        return None if v is None else _version_number(v, "target_version")

    @model_validator(mode="after")
    def _one_person_filter_each(self) -> KnowledgeReportsListInput:
        # The server folds the token onto the stored person; a name beside it would be a
        # second, possibly different, person for the same column.
        if self.assigned_to_me and self.assignee:
            raise ValueError("send `assigned_to_me` or `assignee`, not both")
        if self.filed_by_me and self.reporter:
            raise ValueError("send `filed_by_me` or `reporter`, not both")
        return self

    @model_validator(mode="after")
    def _a_revision_of_one_item(self) -> KnowledgeReportsListInput:
        # A revision alone would match reports about documents whose address and revision
        # the caller is not served, and so say their revision. With the key, the copies
        # the caller may know of are chosen before any report is matched.
        if self.target_version is not None and not self.target_key:
            raise ValueError("send `target_key` with `target_version`")
        return self


class KnowledgeReportTarget(BaseModel):
    """One reported revision: how many reports name it, from how many reporters and runs,
    and when the newest was filed. It holds counts and no one's words."""

    target_kind: Literal["memory", "document"]
    target_key: str = Field(
        default="",
        description="The memory key, or the document's source URI; empty for a document"
        " you may not know of.",
    )
    target_version: int = 0
    # The same version as a decimal string, exact for a JavaScript caller. Set from
    # `target_version`.
    target_version_text: str = ""
    target_agent: str = Field(
        default="",
        description="The agent of the memory row the reports are about, as they store it;"
        " empty for a document.",
    )
    target_user_id: str = Field(
        default="", description="The user_id of that memory row; empty as target_agent is."
    )
    target_session_id: str = Field(
        default="", description="The session_id of that memory row; empty as target_agent is."
    )
    report_count: int
    reporter_count: int
    run_count: int = Field(
        description="The distinct runs the reports name; a report that names none adds none."
    )
    last_reported_at: datetime

    @model_validator(mode="after")
    def _target_version_text(self) -> KnowledgeReportTarget:
        self.target_version_text = str(self.target_version)
        return self


class KnowledgeReportsListOutput(BaseModel):
    reports: list[KnowledgeReport] = Field(default_factory=list)
    targets: list[KnowledgeReportTarget] = Field(
        default_factory=list,
        description="With `group_by` target: the reported revisions, the one reported"
        " last first; `reports` is then empty.",
    )
    truncated: bool = Field(
        default=False,
        description="True when more reports, or with `group_by` more reported revisions,"
        " match than `limit`, or the read reached its scan cap before it saw every"
        " matching report; narrow the filters to see the rest.",
    )


class KnowledgeReportsUpdateInput(BaseModel):
    """A maintainer takes, releases, asks for evidence on, resolves, dismisses or reopens
    a report, or links related reports. dismiss, request_evidence and reopen need a
    reason. resolve names the published revision that corrected the target; a report with
    no target is resolved by naming the memory or document that now holds the knowledge;
    a removal request is resolved or declined with resolution_action."""

    org: str
    namespace: str
    report_id: str = Field(min_length=1, max_length=64)
    action: ReportActionWire | None = None
    reason: str = Field(default="", max_length=2000)
    resolution_revision: str = Field(
        default="",
        max_length=128,
        description="For a report about a memory or document: the revision that corrected"
        " it. Send none with resolution_kind: the server reads that revision.",
    )
    resolution_kind: ResolutionKindWire = Field(
        default="",
        description="For a report with no target: what holds the knowledge now, memory (a"
        " row stored under no user), shared (the namespace's shared copy) or document.",
    )
    resolution_key: str = Field(
        default="",
        max_length=512,
        description="With resolution_kind: the memory key, or the document's source URI.",
    )
    resolution_agent: str = Field(
        default="",
        max_length=256,
        description="With resolution_kind memory: the agent the row is stored under.",
    )
    resolution_action: ResolutionActionWire | None = Field(
        default=None,
        description="For a removal request: what was done; resolves it with no revision."
        " Kind declined goes with action dismiss.",
    )
    related: list[str] = Field(
        default_factory=list, description="Report ids to link.", fail_fast=True
    )
    expected_version: int | None = Field(
        default=None, ge=1, description="Refuse when the report changed since this version."
    )


class KnowledgeReportsUpdateOutput(BaseModel):
    report_id: str
    state: ReportStateWire
    version: int


class RemovalTarget(ClosedModel):
    """The meeting transcript, chat thread or discussion decision a removal request is
    about: exactly one of the two fields."""

    source_uri: str = Field(
        default="",
        max_length=512,
        description="A transcript's or thread's address, or a Slack or Drive link to it.",
    )
    memory_id: str = Field(
        default="", max_length=64, description="A discussion decision's memory id."
    )

    @model_validator(mode="after")
    def _exactly_one(self) -> RemovalTarget:
        if bool(self.source_uri.strip()) == bool(self.memory_id.strip()):
            raise ValueError("send exactly one of `source_uri` and `memory_id`")
        return self


class KnowledgeReportsRequestRemovalInput(BaseModel):
    """Ask this namespace's admins to remove a meeting or thread, or your words in it. Your
    request reaches them with your name and email; you see what they did under Reports
    you filed. Asking again returns the same request; a declined one opens again."""

    org: str
    namespace: str
    target: RemovalTarget
    remove_what: RemoveWhatWire = Field(
        description="item keeps the meeting or thread out of Loom; my_words removes your"
        " words from it."
    )
    note: str = Field(default="", max_length=2000, description="An optional note for the admins.")


class KnowledgeReportsRequestRemovalOutput(BaseModel):
    report_id: str
    state: ReportStateWire


class KnowledgeReportsEvidenceInput(BaseModel):
    """The reporter adds evidence to their own report, for example after a maintainer
    asked for it. The report goes back to its maintainer, or to the queue."""

    org: str
    namespace: str
    report_id: str = Field(min_length=1, max_length=64)
    evidence: list[str] = Field(min_length=1, description=_EVIDENCE_HELP, fail_fast=True)


class KnowledgeReportsEvidenceOutput(BaseModel):
    report_id: str
    state: ReportStateWire
    version: int
