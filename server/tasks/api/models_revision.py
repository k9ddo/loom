"""Wire models of `run.revision_runs`, the revisions of one item that reads were served,
and of `run.compare_revisions`, two of them compared by their runs."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, model_validator

from server.core.input_bounds import ClosedModel
from server.knowledge.api.models_knowledge import NamedNamespaces
from server.operations.reply_shape import ReplyResume
from server.tasks.domain.revision_comparison import NOTE, TASK_SET_VALUES


class RunRevisionRunsInput(ReplyResume):
    """The revisions of one memory, document or skill that reads were served in a window,
    with the reads and readers of each and the runs that read it, by grade and by reliance.

    The item is named by `kind` and `key`, or by `report_id`, the problem report that is
    about it. The revisions come from the read record alone: an item that was never
    served and one that does not exist answer alike. The runs come from the run rows of
    `namespace` and of `run_namespaces`. A namespace admin also reads how many problem
    reports name each revision."""

    org: str
    # The namespace that holds the item.
    namespace: str
    # What `key` names; not sent with `report_id`.
    kind: Literal["memory", "document", "skill"] = "memory"
    # The memory key, the document's source URI or the skill's name; sent unless
    # `report_id` is, and never with it.
    key: str = Field(default="", max_length=4096)
    # The id of a problem report (`knowledge.reports.submit`), sent instead of `kind` and
    # `key`: the answer is the one for the memory key or document the report is about.
    report_id: str = Field(default="", max_length=64)
    # Start of the window; unset = 30 days before `until`. A window spans at most
    # `retention_read_receipts_days` (190 by default), as long as a read receipt is kept.
    since: datetime | None = None
    # End of the window, exclusive; unset or later than now = now.
    until: datetime | None = None
    # Revisions listed, the most recently served first (1–50).
    limit: int = Field(default=10, ge=1, le=50)
    # Also read run rows in these namespaces (`@me` is the end user's personal
    # collection). Each must be one the caller may read as a viewer, else the call is
    # refused (403). Empty: the item's namespace alone.
    run_namespaces: NamedNamespaces = Field(default_factory=list)

    @model_validator(mode="after")
    def _one_way_to_name_the_item(self) -> RunRevisionRunsInput:
        if self.report_id and (self.key or "kind" in self.model_fields_set):
            raise ValueError("name the item by kind and key, or a report by report_id, not both")
        if not self.report_id and not self.key:
            raise ValueError("name the item by key, or a report by report_id")
        return self


class RunRevisionRunsFlag(BaseModel):
    # `repeated_failures`: two or more readable runs of the revision were graded fail.
    # `problem_reported`: a problem report names the revision; set for a namespace admin.
    code: str
    # The flag in words.
    title: str


class RunRevisionRunsReports(BaseModel):
    # Problem reports that name the revision and are open, taken or awaiting evidence.
    open: int
    # Problem reports that name the revision and are resolved or dismissed.
    closed: int
    # The ids of up to 20 of those reports, newest filed first.
    ids: list[str] = Field(default_factory=list)


class RunRevisionRunsReport(BaseModel):
    # The problem report the call named.
    report_id: str
    # The report's state: open, taken, needs_evidence, resolved or dismissed.
    state: str
    # The version of the item the report named, as decimal text; empty when it named
    # none or the answer lists no revision.
    target_version: str = ""
    # The version that resolved the report, as decimal text; empty while it is
    # unresolved or the answer lists no revision.
    resolution_revision: str = ""


class RunRevisionRunsListedRun(BaseModel):
    # The namespace that holds the run's row.
    namespace: str
    run_id: str
    status: str
    # `pass`, `fail` or another stored grade; empty when the run is not graded.
    grade: str
    # Who graded the run; empty when it is not graded.
    grade_source: str
    # When the run was graded, ISO UTC; empty when it is not graded.
    graded_at: str
    duration_ms: int
    # For a memory and a run stored in the item's namespace, whether the run's report
    # (`memories_used`) names the key. Null otherwise.
    reported: bool | None = None


class RunRevisionRunsRevision(BaseModel):
    # The stored versions of the content, ascending, as decimal text. Empty: the record
    # holds the revision by its content alone, or this is the unrecorded entry.
    versions: list[str] = Field(default_factory=list)
    # When a memory revision was written, ISO UTC: the time its lowest version encodes.
    # Null when that version is no write time, and for a document or a skill, whose
    # versions are revision numbers.
    written_at: str | None = None
    # True when the revision has a version, so a comparison can name it.
    comparable: bool
    # False for the one entry that holds the reads whose revision was not recorded.
    revision_recorded: bool
    # The oldest and the newest read of the revision in the window, ISO UTC.
    first_served_at: str
    last_served_at: str
    # Reads of the revision in the window. Reads made by an inspecting client (the
    # dashboard, the assistant, the inspecting command line) are not counted, here or in
    # any other count.
    receipts: int
    # Those reads that named no run.
    unlabelled_receipts: int
    # Distinct run labels the reads carried, an MCP session's own run left out.
    # `runs_readable + runs_elsewhere + runs_ambiguous` equals it.
    runs: int
    # Runs whose row is held by exactly one of the namespaces read. Grades are read
    # when the call is made.
    runs_readable: int = 0
    # The readable runs by grade, under exactly the keys `pass`, `fail` and `ungraded`
    # (not graded, or a stored grade that is neither); they sum to `runs_readable`.
    grades: dict[str, int] = Field(default_factory=dict)
    # For a memory, the readable runs stored in the item's namespace whose report
    # (`memories_used`) names the key, and those whose report does not; with
    # `reliance_unknown` they sum to `runs_readable`. Null for a document and a skill.
    reported: int | None = None
    retrieved_only: int | None = None
    # For a memory, the readable runs stored in another namespace: a report names keys
    # of its run's own namespace, so such a run cannot report the item. Null for a
    # document and a skill.
    reliance_unknown: int | None = None
    # Runs with no row in the namespaces read: stored in a namespace the call did not
    # name, erased, or never opened. The count is all the answer holds of them.
    runs_elsewhere: int = 0
    # Run labels that rows of two or more of the namespaces read hold; none takes a grade.
    runs_ambiguous: int = 0
    # The problem reports that name this revision, by the content hash or the version
    # each report stored. Null unless the caller is an admin of the namespace, and
    # null for a skill and for the entry whose revision was not recorded.
    reports: RunRevisionRunsReports | None = None
    # The ids of up to 20 problem reports this revision resolved, newest filed first.
    # Null where `reports` is null.
    resolved_reports: list[str] | None = None
    # What the counts warrant a look at.
    flags: list[RunRevisionRunsFlag] = Field(default_factory=list)
    # The 50 readable runs served the revision most recently, newest first.
    runs_listed: list[RunRevisionRunsListedRun] = Field(default_factory=list)
    # Distinct MCP sessions that read the revision under the session's own run, which
    # holds no grade.
    session_runs: int
    # Distinct readers: the user a read ran as, else the token's subject.
    readers: int
    # The same facts in sentences.
    statement: str


class RunRevisionRunsOutput(BaseModel):
    # False when the record holds no served read of the item in the window, whether or
    # not the item exists; `revisions` is then empty.
    found: bool
    # The item's kind and key; both empty when `reason` is set.
    kind: str
    key: str
    # The problem report the call named by `report_id`; null when the call named none,
    # or the caller may not read the report or the address of what it is about.
    report: RunRevisionRunsReport | None = None
    # Why a call that named a report lists no revision: `report_not_found`,
    # `report_names_no_item` or `report_names_a_mirrored_copy`; empty otherwise.
    reason: str = ""
    # The window read, ISO UTC: `until` is exclusive.
    since: str
    until: str
    # One entry per revision served, the most recently served first, at most `limit`.
    # Reads whose revision was not recorded are one entry.
    revisions: list[RunRevisionRunsRevision] = Field(default_factory=list)
    # The number of entries the window holds; null when the item has more than 512
    # served (version, content) pairs in the window, so the total is not known.
    revisions_total: int | None = 0
    # True when the pairs were cut at 512 (the oldest served are left out), or when
    # there are more entries than `limit`.
    truncated: bool = False
    # Problem reports on the item that name no revision listed here: one outside the
    # window or past `limit`, a version two listed revisions hold, or no revision.
    # Null unless the caller is an admin of the namespace, and null for a skill.
    reports_on_other_revisions: int | None = None
    # True when the item has more than 500 problem reports: the counts cover the 500
    # filed most recently.
    reports_truncated: bool = False
    # The same facts in sentences.
    statement: str


# One version of a revision, as decimal text: a memory version is above 2^53, so a JSON
# number cannot carry it.
_Version = Annotated[str, Field(pattern=r"^[0-9]{1,20}$")]
_TaskSetValues = Annotated[
    list[Annotated[str, Field(max_length=256)]], Field(max_length=TASK_SET_VALUES)
]


class RunCompareRevisionsTaskSet(ClosedModel):
    """The runs a comparison counts, by what their run rows hold. Each field lists up
    to 20 exact values; an empty list takes any value, and an empty string in a list
    takes the runs that recorded none."""

    # A field that is not one of the four is refused: ignored, it would filter nothing.

    # The agents whose runs are counted.
    agent: _TaskSetValues = Field(default_factory=list)
    # The environments (`run.begin`'s `environment`) whose runs are counted.
    environment: _TaskSetValues = Field(default_factory=list)
    # The models whose runs are counted.
    model: _TaskSetValues = Field(default_factory=list)
    # The consumers (the client a run was opened from) whose runs are counted.
    consumer: _TaskSetValues = Field(default_factory=list)


class RunCompareRevisionsInput(ReplyResume):
    """Two revisions of one memory, document or skill compared by the runs each was
    served in a window: for each, the runs by grade, the pass share with its 95% Wilson
    interval and the durations. Each side also lists the agents, environments, models
    and consumers of its runs.

    A side holds the runs that were served its revision and not the other, have one row
    in `namespace` or `run_namespaces`, and are inside `task_set`. The answer states an
    association: the runs of the two sides differ in more than the revision they were
    served, and it gives no verdict."""

    org: str
    # The namespace that holds the item.
    namespace: str
    # What `key` names.
    kind: Literal["memory", "document", "skill"] = "memory"
    # The memory key, the document's source URI or the skill's name.
    key: str = Field(min_length=1, max_length=4096)
    # One version of the baseline revision, as decimal text: copy it from the `versions`
    # of a `run.revision_runs` answer.
    baseline: _Version
    # One version of the revision compared against the baseline, as decimal text: copy
    # it from the `versions` of a `run.revision_runs` answer.
    compared: _Version
    # The runs counted, by agent, environment, model and consumer; unset counts every run.
    task_set: RunCompareRevisionsTaskSet = Field(default_factory=RunCompareRevisionsTaskSet)
    # Also read run rows in these namespaces (`@me` is the end user's personal
    # collection). Each must be one the caller may read as a viewer, else the call is
    # refused (403). Empty: the item's namespace alone.
    run_namespaces: NamedNamespaces = Field(default_factory=list)
    # Start of the window; unset = 30 days before `until`. A window spans at most
    # `retention_read_receipts_days` (190 by default), as long as a read receipt is kept.
    since: datetime | None = None
    # End of the window, exclusive; unset or later than now = now.
    until: datetime | None = None

    @model_validator(mode="after")
    def _two_versions(self) -> RunCompareRevisionsInput:
        for name in ("baseline", "compared"):
            if not int(getattr(self, name)):
                raise ValueError(f"{name} must be a version above 0")
        if int(self.baseline) == int(self.compared):
            raise ValueError("baseline and compared are one version; name two revisions")
        return self


class RunCompareRevisionsInterval(BaseModel):
    # The low bound of the 95% Wilson interval, rounded to 4 places.
    low: float
    # The high bound of the 95% Wilson interval, rounded to 4 places.
    high: float


class RunCompareRevisionsValue(BaseModel):
    # One value the side's run rows hold; empty for the runs that recorded none.
    value: str
    # The side's runs that hold the value.
    runs: int


class RunCompareRevisionsValues(BaseModel):
    # Up to ten values, the most frequent first and ties by value.
    top: list[RunCompareRevisionsValue] = Field(default_factory=list)
    # The side's runs that hold any other value.
    other: int = 0


class RunCompareRevisionsSideValues(BaseModel):
    # The agents of the side's runs.
    agent: RunCompareRevisionsValues
    # The environments of the side's runs.
    environment: RunCompareRevisionsValues
    # The models of the side's runs.
    model: RunCompareRevisionsValues
    # The consumers of the side's runs.
    consumer: RunCompareRevisionsValues


class RunCompareRevisionsCost(BaseModel):
    # What the turns of the side's runs with a known cost cost in USD, rounded to 6
    # places; null means unknown: no run of the side has a known cost.
    agent_execution_usd: float | None = None
    # The recorded turns of the side's runs with a known cost.
    turns: int = 0
    # The side's runs whose cost is known: every turn recorded in the run's session
    # from its start to its end has a price.
    runs_with_cost: int = 0
    # The side's runs whose cost is unknown; with `runs_with_cost` it sums to `runs`.
    runs_cost_unknown: int = 0


class RunCompareRevisionsSuiteCounts(BaseModel):
    # The result sets the suite revision holds for the side's content.
    sets: int
    # The cases of the newest of those sets that passed.
    passed: int
    # The cases of the newest of those sets that failed.
    failed: int
    # The cases of the newest of those sets that could not run.
    unavailable: int


class RunCompareRevisionsSuite(BaseModel):
    # The regression suite's name.
    suite: str
    # The suite's revision that the result sets were recorded for.
    revision: int
    # The result sets recorded for the baseline's content; null when the suite revision
    # holds none.
    baseline: RunCompareRevisionsSuiteCounts | None = None
    # The result sets recorded for the compared content; null when the suite revision
    # holds none.
    compared: RunCompareRevisionsSuiteCounts | None = None


class RunCompareRevisionsSide(BaseModel):
    # The stored versions of the revision's content, ascending, as decimal text.
    versions: list[str]
    # The runs that were served this revision and not the other, have exactly one row
    # in the namespaces read and are inside the task set.
    runs: int
    # The side's runs by grade, under exactly the keys `pass`, `fail` and `ungraded`
    # (not graded, or a stored grade that is neither); they sum to `runs`. Grades are
    # read when the call is made.
    grades: dict[str, int]
    # `pass` over `pass` plus `fail`, rounded to 4 places; null when no run of the side
    # is graded. An ungraded run is counted and takes no share.
    pass_share: float | None = None
    # The 95% Wilson interval of `pass_share` over the graded runs; null when none is graded.
    pass_share_interval: RunCompareRevisionsInterval | None = None
    # For a memory, the side's runs stored in the item's namespace whose report
    # (`memories_used`) names the key; with `retrieved_only` and `reliance_unknown` it
    # sums to `runs`. Null for a document and a skill.
    reported: int | None = None
    # For a memory, the side's runs stored in the item's namespace whose report does not
    # name the key. Null for a document and a skill.
    retrieved_only: int | None = None
    # For a memory, the side's runs stored in another namespace, whose report cannot
    # name the item. Null for a document and a skill.
    reliance_unknown: int | None = None
    # The median duration in milliseconds of the side's runs that hold a duration above
    # 0: the exact quantile, a duration one of the runs holds. Null when none holds one.
    duration_ms_p50: int | None = None
    # The 0.9 quantile of the same durations, as exact; null when no run holds one.
    duration_ms_p90: int | None = None
    # The side's runs that hold no duration; they take no quantile.
    runs_without_duration: int = 0
    # The agents, environments, models and consumers of the side's runs.
    values: RunCompareRevisionsSideValues
    # Run labels that were served this revision and not the other, an MCP session's own
    # run left out: `runs`, `runs_elsewhere`, `runs_ambiguous` and this side's part of
    # `outside_task_set` sum to it.
    runs_examined: int
    # Of `runs_examined`, the labels with no row in the namespaces read: stored in a
    # namespace the call did not name, erased, or never opened. The count is all the
    # answer holds of them.
    runs_elsewhere: int = 0
    # Of `runs_examined`, the labels that rows of two or more of the namespaces read
    # hold; none takes a grade.
    runs_ambiguous: int = 0
    # Distinct MCP sessions that read the revision under the session's own run, which
    # holds no grade and is in no other count.
    session_runs: int = 0
    # What the side's runs cost in agent execution, where that was recorded.
    cost: RunCompareRevisionsCost


class RunCompareRevisionsOutput(BaseModel):
    # False when the record holds no served read of `baseline` or of `compared` in the
    # window, whether or not the item exists; both sides are then null.
    found: bool
    # The item's kind: `memory`, `document` or `skill`.
    kind: str
    # The item's key, as the call named it.
    key: str
    # Start of the window read, ISO UTC.
    since: str
    # End of the window read, ISO UTC, exclusive.
    until: str
    # The runs served the baseline revision alone; null when not found.
    baseline: RunCompareRevisionsSide | None = None
    # The runs served the compared revision alone; null when not found.
    compared: RunCompareRevisionsSide | None = None
    # The sides whose version no revision of the record holds: `baseline`, `compared`
    # or both; empty when found.
    missing: list[str] = Field(default_factory=list)
    # True when the item has more than 512 served (version, content) pairs in the
    # window: the oldest served were not read, so a version among them is not found and
    # a run served only those is in no side.
    truncated: bool = False
    # Run labels that were served both revisions; they are in neither side, whatever
    # their rows hold.
    served_both: int = 0
    # Runs with exactly one row in the namespaces read that were served one revision
    # alone and that the task set left out.
    outside_task_set: int = 0
    # The fields among `agent`, `environment`, `model` and `consumer`, in that order,
    # whose sets of values differ between the two sides; empty unless both hold a run.
    differs: list[str] = Field(default_factory=list)
    # The work a side's `cost` leaves out: the figure is agent execution only.
    cost_not_included: list[str]
    # How work done once for both revisions is charged: `not attributed`, to neither.
    shared_preparation: str
    # For a memory, to an administrator of its namespace, each regression suite revision
    # that holds a result set recorded for either content, by suite name then newest
    # revision first, at most 50; empty when none holds one, and null for any other
    # caller, a document, a skill and an answer that is not found.
    suites: list[RunCompareRevisionsSuite] | None = None
    # How result sets are matched to the two contents; empty when `suites` is null.
    suites_note: str = ""
    # True when more than 50 suite revisions hold a result set for either content.
    suites_truncated: bool = False
    # The same facts in sentences.
    statement: str
    # What the counts can and cannot show: an association, not a cause.
    note: str = NOTE
