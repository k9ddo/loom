"""Wire models for `curator.status`: what in a namespace needs a person. The proposal
queue's counts, the accepted facts that were reported harmful or failed graded runs, the
facts whose linked code or source document changed, the startup budget the guide and the
pinned facts spend, and the facts to pin or unpin, each finding with the write that
applies it; whether the curator's scheduled pass runs in the namespace, with its newest
pass, how many repeated questions that pass gave each code and what the curator still
needs there; the opinions a pass in `assist` mode stored
on the pending proposals; the namespace's daily cost cap with the curator's share of
it; and the items under stewardship by state, with the inbox of the weekly reminder and
the newest reminder posted there; and the curator's drafted answers that wait for review,
each with the question it answers and the passage it quotes. The operation stores nothing
and calls no model."""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, Field

from server.core.content_tag import CONTENT
from server.identity.api.models_namespace_tune import TuneApply
from server.memory.domain.curator import DRAFT_OPEN_MAX, State, StatusSection
from server.operations.arguments import PerItemInput


class CuratorStatusInput(PerItemInput):
    """Report what in a namespace needs a person and what its sessions start with.
    The proposal queue, the facts that need a second look, the startup budget and the
    facts to pin or unpin, whether the curator's scheduled pass runs there and what it
    still needs, the opinions a pass in `assist` mode stored on whether each pending
    proposal fits the namespace's guide, the daily cost cap with the curator's share
    of it, the items under stewardship by state with the weekly reminder's inbox, and
    the curator's drafted answers that wait for review, each with the question it
    answers and the passage it quotes.
    Read-only, for a namespace admin: nothing is changed, no model is called, and
    each finding names the write that applies it for a person to run."""

    org: str
    namespace: str
    # The sections to compute: `proposals`, `flagged`, `stale`, `primer`, `pin`, `unpin`,
    # `opinions`, `budget`, `stewardship`, `drafts`; empty (the default) computes all of
    # them.
    sections: list[StatusSection] = Field(default_factory=list, fail_fast=True)
    # Findings returned per section, 1 to 50 (default 20); the `opinions` section
    # returns that many opinions and that many withheld entries.
    limit: int = Field(default=20, ge=1, le=50)
    # The proposals whose opinions the `opinions` section returns, at most 100: every one
    # of them that has an opinion or a withheld one, whatever `limit` is. Empty (the
    # default) returns the opinions on the newest proposals and the newest withheld
    # entries, `limit` of each.
    memory_ids: list[str] = Field(default_factory=list, max_length=100)
    # The review candidates the `drafts` section lists, at most 100: those of them that
    # are drafted answers waiting for review. Empty (the default) lists every one.
    candidate_ids: list[str] = Field(default_factory=list, max_length=100)


class CuratorProposals(BaseModel):
    """The proposal queue in counts; no proposal's value is read."""

    # Proposals waiting for a decision.
    pending: int = 0
    # Days the oldest pending proposal has waited; 0 when none is pending.
    oldest_days: int = 0
    # Facts first written as a proposal in the last 7 days, whatever was decided since.
    filed_7d: int = 0
    # Decisions on proposals in the last 7 days that stand: `accepted_7d` plus
    # `rejected_7d`.
    decided_7d: int = 0
    # True when `pending` is over the most proposals memory.proposals reads for one
    # listing (`memory_proposals_scan_cap`): the listing shows the newest of them, or the
    # oldest with `order="oldest"`.
    over_scan_cap: bool = False
    # Pending proposals with a model opinion on their current content at the guide's
    # current revision: what the `opinions` section lists under `items` when it is
    # asked for without `memory_ids` and `limit`.
    with_opinion: int = 0
    # Pending proposals whose stored opinion is not served: what the `opinions` section
    # lists under `withheld` when it is asked for without `memory_ids` and `limit`.
    opinion_withheld: int = 0
    # Why the section could not be computed, or "".
    unavailable: str = ""
    # Proposals accepted, and rejected, in the last 7 days: one for each decision the
    # audit log holds, whoever made it, except a rejection that was undone (reopened),
    # whose proposal waits again and counts in `pending`. `decided_7d` is their sum.
    accepted_7d: int = 0
    rejected_7d: int = 0
    # The same over the last 30 days.
    accepted_30d: int = 0
    rejected_30d: int = 0
    # Decisions a person made against the model's stored opinion, in the last 30 days
    # or since `overridden_since` when that is later: an acceptance of a proposal the
    # model said does not fit the guide, or a rejection of one it said fits that was not
    # undone.
    overridden_30d: int = 0
    # How far back the stored opinions behind `overridden_30d` reach, UTC to the
    # millisecond: a decision before it is not counted. Null when no stored opinion
    # was read.
    overridden_since: str | None = None
    # `too_large` when `overridden_30d` was not computed: it is then 0, and
    # `overridden_since` null.
    overridden_unavailable: str = ""


class CuratorPrimer(BaseModel):
    """What every session of the namespace starts with, against its startup budgets.
    The guide and the pinned facts in estimated tokens, each against the startup
    context's budget for it. It names no write: a person edits the guide with
    `namespace.guide_set`, and the `unpin` section lists the pins to lift."""

    # The namespace's guide as the startup context shows it; 0 when it has none.
    guide_tokens: int
    # The startup context's budget for the guide.
    guide_budget_tokens: int
    # The served facts that are pinned.
    pinned: int
    # Their values, each as the startup context prints it.
    pinned_tokens: int
    # The startup context's budget for its memories section, which the pinned facts lead.
    pinned_budget_tokens: int
    # True when the guide or the pinned facts are over their budget.
    over: bool
    # `too_large` when the namespace holds more pinned facts than the section reads:
    # `pinned` and `pinned_tokens` are then 0, not computed, and `over` is true, since
    # that many pins are over their budget. "" when the section was computed.
    unavailable: str = ""


class CuratorCorrectionLink(BaseModel):
    """The newest correction that names a reported fact's report: its id and where it
    stands, in codes. No word of the fact, the report or a plan is served."""

    # The correction's id, the one `knowledge.corrections.get` reads.
    correction_id: str
    # `open` while the correction is being prepared, then `closed` or `cancelled`.
    state: str
    # How a closed correction ended, such as `awaiting_review`, `no_correction_needed`,
    # `evidence_unavailable` or `budget_exhausted`; '' for one that is open or cancelled.
    result: str = ""
    # Where its plan stands: `awaiting_review`, `partly_applied`, `applied`, `rejected`
    # or `stale`; '' for a correction with no plan.
    plan_state: str = ""
    # Whether the curator's pass opened it; false for one an agent or a person opened.
    by_curator: bool = False


class CuratorFinding(BaseModel):
    """One fact that needs a second look, and the write that applies the finding."""

    # The fact's stable id, the one `memory.update_by_id` is addressed by.
    memory_id: str
    # The fact's key.
    memory_key: str
    # Why the fact is listed: `problem_reported`, `harm_reported`, `graded_fails`,
    # `stale_link`, `source_changed`, `source_gone`, `served_often`, `unused_pin` or
    # `over_budget_pin`.
    code: str
    # The code in words, the same on every surface.
    title: str
    # How many open `incorrect` or `outdated` reports the fact has (`problem_reported`),
    # how many harm reports or failed runs, the days of the last 7 the
    # served-read log holds for it (`served_often`: below 3 for a fact listed for its
    # readers alone, and 0 when every read of it was one the log leaves out) or its
    # `used` labels of the last 30 days (`over_budget_pin`); 0 for a code that counts
    # nothing.
    count: int = 0
    # For `served_often`, from the read record of the last 7 days: the distinct readers
    # the fact's key was served to, a reader being the user a read named, else the
    # token's subject. Null when they were not counted: the section carries `partial`,
    # several live rows hold the key, or the record holds too few reads of it. Null for
    # every other code.
    readers: int | None = None
    # For `served_often`: the distinct pairs of reader and session among those reads
    # that named a session; 0 when none did. Null whenever `readers` is.
    sessions: int | None = None
    # What the finding points at: for `problem_reported` the id of the fact's newest
    # open report, the one `knowledge.reports.get` reads; for `stale_link` the linked
    # file and definition; for a fact whose cited document changed (`source_changed`)
    # or has no live head (`source_gone`), `document:` and the document's address, or
    # `knowledge:<namespace>/<address>` for a mined decision's document in another
    # namespace.
    ref: Annotated[str, CONTENT] = ""
    # The write that applies the finding. For a flagged or stale fact and for a pin
    # candidate it carries the content hash memory.get serves for the fact, and leaves
    # the value to the person. Null for such a fact whose hash a report does not cite: a
    # high-sensitivity fact, or a value over `namespace_report_hash_max_bytes`. An unpin
    # carries no hash and is complete.
    apply: TuneApply | None = None
    # For `problem_reported`, the correction that changed last among those that name
    # the report in `ref`, whoever opened it. Null when no correction names the report,
    # when the corrections were not read (`flagged.corrections_unavailable`), and for
    # every other code.
    correction: CuratorCorrectionLink | None = None


class CuratorCode(BaseModel):
    """A code of a closed set and the words for it, the same on every surface."""

    code: str
    title: str


class CuratorFindings(BaseModel):
    """One section's findings, or why it has none to show."""

    items: list[CuratorFinding] = Field(default_factory=list)
    # `too_large` when a read behind the section reached its scan cap: `items` is empty
    # because a cut list would read as complete. `no_usage_labels` for the `unpin`
    # section of a namespace where no fact has a `used` label: a pin without one is not
    # known to be unused there. "" when the section was computed.
    unavailable: str = ""
    # What a listed section leaves out, on `pin` alone: `breadth_unread` when the read
    # record could not be counted, so `items` holds the facts served on 3 of the last 7
    # days, each with null `readers`, and none listed for its readers alone. Null when
    # nothing is left out, and whenever `unavailable` is set.
    partial: CuratorCode | None = None
    # On `stale` alone, why no fact is listed for its cited document: `too_large` when
    # more facts cite a document than the section reads, `unavailable` when the cited
    # documents could not be read. `items` then holds the other stale facts. "" when
    # those facts were judged.
    citing_unavailable: str = ""


class CuratorReportedDocument(BaseModel):
    """A document of the namespace with an open `incorrect` or `outdated` report."""

    # The document's address, the one `knowledge.get` reads.
    source_uri: str
    # The open `incorrect` and `outdated` reports on the document.
    count: int
    # The id of the newest of them, the one `knowledge.reports.get` reads.
    ref: str


class CuratorReports(BaseModel):
    """The namespace's open problem reports in counts, and the documents they are about.
    A report is open until it is resolved or dismissed. No word of a report is served."""

    # The open reports of each kind. A `missing` report flags no fact and no document, nor
    # does a `remove` one (a removal request, which the Reports tab resolves).
    missing: int = 0
    incorrect: int = 0
    outdated: int = 0
    remove: int = 0
    # When the oldest open report of any kind was filed, in UTC to the millisecond; null
    # when none is open.
    oldest_at: str | None = None
    # The namespace's own documents with an open `incorrect` or `outdated` report, most
    # reports first, at most `limit`; a deleted document the namespace still holds is
    # listed.
    documents: list[CuratorReportedDocument] = Field(default_factory=list)
    # Reported facts and documents the answer cannot list: a fact that was deleted, is a
    # proposal or is in a conflict, a document read in a mirrored copy, and an address
    # the namespace holds no document at. Those `limit` cut are not counted here.
    not_listed: int = 0
    # `too_large` when more facts and documents, or more open reports on them, are reported
    # than the section reads: no `problem_reported` item and no document is listed,
    # `not_listed` is 0, and the counts by kind and `oldest_at` are served. `unreadable`
    # when a report read failed: no `problem_reported` item is listed and every figure is 0,
    # not computed. "" when the reports were read.
    unavailable: str = ""


class CuratorFlagged(CuratorFindings):
    """The `flagged` section: its findings, and the namespace's open problem reports."""

    # The open reports, served whatever the section's own `unavailable` says; null from
    # a build that does not state them, which is not a namespace with no report.
    reports: CuratorReports | None = None
    # True when the corrections on the listed reports could not be read: every
    # `correction` is then null, which is not a fact with no correction.
    corrections_unavailable: bool = False


class CuratorOpinion(BaseModel):
    """What the deployment's model answered about one pending proposal: whether it fits
    the namespace's guide. It is a second reading for the reviewer. It changes no advice
    and no count, and `memory.proposal_decide` never reads it."""

    # The proposal's stable id, the one `memory.proposals` lists it under.
    memory_id: str
    # The proposal's key.
    memory_key: str
    # `fits`, `does_not_fit` or `unclear`.
    verdict: CuratorCode
    # Why: `in_scope`, `outside_scope`, `not_durable`, `sensitive` or `unclear`.
    reason: CuratorCode
    # The revision of the guide the model read.
    guide_revision: int
    # The version of the prompt the model was asked with.
    prompt_version: int


class CuratorWithheldOpinion(BaseModel):
    """A pending proposal whose stored opinion is not served: the model read other text
    or another revision of the guide. It carries no verdict; the next pass asks again."""

    # The proposal's stable id, the one `memory.proposals` lists it under.
    memory_id: str
    # The proposal's key.
    memory_key: str
    # `proposal_changed` when the proposal holds other text than the model read, also
    # when the guide changed as well; `evidence_changed` when the text is the one the
    # model read and the guide has another revision.
    reason: str
    # The words for `reason`, the same on every surface.
    title: str


class CuratorRequest(BaseModel):
    """The namespace's newest request for the model's opinion on chosen proposals, from
    its row of the run ledger. The curator's worker serves a request at its next tick."""

    # The request row's id. `run.get` and `run.list` do not serve the row.
    request_id: str
    # `queued` until a worker takes the request, then `running`; `done` once its row
    # holds the opinions; `mode_changed` when the namespace left `assist` mode before a
    # call; `expired` when no worker took it in 20 minutes; `abandoned` when its worker
    # stopped or its model work failed. Only `queued` and `running` are open.
    state: str
    # When the request was filed, as the run ledger serves a time.
    filed_at: str
    # The proposals the request names.
    asked: int = 0
    # The opinions its row stores.
    answered: int = 0
    # The model calls it made.
    calls: int = 0
    # What those calls cost, in USD; null when a call's model has no price.
    usd: float | None = 0.0
    # Why the model work stopped before the last proposal: `no_provider`, `off`,
    # `over_cap` or `unavailable`, as `last_pass.model` states them. "" otherwise.
    model: str = ""
    # The words for `model`, the same on every surface. "" with "".
    model_title: str = ""


class CuratorOpinions(BaseModel):
    """The opinions on the namespace's pending proposals, the newest proposal first."""

    # One for each pending proposal whose content is what the model read, at the
    # revision the guide has now. A proposal marked `high` or filed under a user or a
    # session has none.
    items: list[CuratorOpinion] = Field(default_factory=list)
    # One for each pending proposal with a stored opinion and none on its content now at
    # the guide's revision now, in the order of `items`.
    withheld: list[CuratorWithheldOpinion] = Field(default_factory=list)
    # `too_large` when more proposals are pending than one listing reads
    # (`memory_proposals_scan_cap`): both lists are empty because a cut list would read
    # as complete. "" when the section was computed.
    unavailable: str = ""
    # The namespace's newest request for opinions on chosen proposals, in every mode
    # and whatever `unavailable` says; null for a namespace with none.
    request: CuratorRequest | None = None


class CuratorOpinionsRequestInput(BaseModel):
    """Ask the deployment's model whether each named pending proposal fits the
    namespace's guide, for a namespace admin. The curator's worker serves the request
    at its next check: it sends the guide and each proposal's text, cut to 2,000
    characters, to the deployment's model provider, and `curator.status` then serves
    the opinions. The default `dry_run=true` answers the plan and the estimated cost,
    sends nothing and stores nothing. A sent request cannot be withdrawn."""

    org: str
    namespace: str
    # The proposals to ask about, 1 to 20, by the id `memory.proposals` lists each under.
    memory_ids: list[str] = Field(min_length=1, max_length=20)
    # True (the default) answers the plan and the estimated cost and stores nothing;
    # false files the request.
    dry_run: bool = True


class CuratorAsked(BaseModel):
    """A proposal a request asks about."""

    # The proposal's stable id.
    memory_id: str
    # The proposal's key.
    memory_key: str


class CuratorPassedOver(BaseModel):
    """A named id a request does not ask about; it costs nothing."""

    # The id as sent.
    memory_id: str
    # The proposal's key; "" for `not_pending`.
    memory_key: str = ""
    # The first that holds: `not_pending` (no pending proposal of this namespace has the
    # id), `sensitive` (marked `high`, or its text reads as sensitive), `scoped` (filed
    # under a user or a session), `no_text` (its value is empty), `has_opinion` (an
    # opinion on this text at the guide's revision is stored).
    code: str
    # The words for `code`, the same on every surface.
    title: str


class CuratorEstimate(BaseModel):
    """What the model calls of a request are estimated to cost: four characters a token
    of each prompt and the whole output limit of each call, so it leans high."""

    # The model calls the request makes: one for each proposal asked about.
    calls: int = 0
    # The estimated cost in USD; null when the model has no listed price.
    usd: float | None = 0.0
    # Whether the model has a listed price.
    priced: bool = True


class CuratorOpinionsRequestOutput(BaseModel):
    """The plan of a request for opinions, and for a sent one the row that was filed."""

    # As sent.
    dry_run: bool
    # The proposals the request asks about, in the order sent, each id once.
    asked: list[CuratorAsked] = Field(default_factory=list)
    # The ids it does not ask about, each with why.
    passed_over: list[CuratorPassedOver] = Field(default_factory=list)
    # What the calls for the proposals asked about are estimated to cost: `calls`, `usd`
    # (null for a model with no listed price) and `priced`.
    estimate: CuratorEstimate = Field(default_factory=CuratorEstimate)
    # The longest the request waits before the curator's worker reads it, in seconds.
    starts_within_s: int
    # The id of the request filed, which `curator.status` reports under
    # `opinions.request`; "" for a plan and when nothing was asked.
    request_id: str = ""
    # `queued` when the request was filed; `nothing_to_ask` when every id was passed
    # over, which files nothing; "" for a plan.
    state: str = ""


class CuratorSetup(BaseModel):
    """One thing the curator needs in the namespace, and who can change it.
    Read on every call, in every mode; one that cannot be read is not met."""

    # `deployment_on`, `fleet_ready`, `mode` or `restricted_serve`, which a scheduled
    # pass needs; `provider`, `model_on`, `under_cap` or `guide`, which the model's
    # opinions need as well; `gaps_on` or `capture_on`, without which a pass counts no
    # repeated question as `draftable`; `shared_documents`, without which it counts no
    # question as `draftable`, a missing-knowledge report included; `under_draft_cap`,
    # without which a pass drafts no answer to one.
    code: str
    # What holds when it is met, the same words on every surface.
    title: str
    # `pass`, `opinions`, `drafts`, or `repeated_questions` for one that a draft from a
    # repeated question needs and a draft from a missing-knowledge report does not.
    needed_for: str
    # Whether it holds now.
    met: bool
    # The role that can change it: `operator`, `org_admin` or `namespace_admin`.
    changed_by: str


class CuratorBudget(BaseModel):
    """The namespace's daily cost cap and the curator's share of it, in USD."""

    # The cap on the namespace's model and embedding spend over the current hour and the
    # 24 before it: its own, else the deployment's default; 0 for a namespace with no cap.
    cap_usd: float = 0.0
    # What the namespace spent over the current hour and the 24 before it.
    spent_24h_usd: float = 0.0
    # The most the curator's model calls may spend of the cap: `cap_usd` times the
    # deployment's curator share; 0 for a namespace with no cap.
    curator_cap_usd: float = 0.0
    # What the curator's model calls spent over the current hour and the 24 before it.
    curator_spent_24h_usd: float = 0.0
    # `unreadable` when the cap or the spend could not be read: every figure is then 0,
    # not computed. "" when the section was computed.
    unavailable: str = ""


class CuratorLastReminder(BaseModel):
    """The newest weekly reminder task of the namespace in its reminder inbox."""

    # The task's id, the one `task.get` serves it under.
    task_id: str
    # The ISO week the reminder was posted for, as its brief names it.
    week: str
    # The task's status now: `blocked` while it waits, else what ended it.
    status: str
    # When the task was posted, in UTC to the millisecond.
    created_at: str


class CuratorStewardship(BaseModel):
    """The namespace's items under stewardship in counts, and where its weekly reminder
    goes. It holds no key, no account and no content."""

    # Items per stewardship state, exactly `stewardship.list`'s `counts.by_state`; a
    # state with no item is left out.
    by_state: dict[str, int] = Field(default_factory=dict)
    # Items that have a state and name nobody who can act.
    nobody_to_act: int = 0
    # The task inbox the namespace named for its weekly reminder; "" when it named none.
    reminder_inbox: str = ""
    # True when an inbox is named and is still a task inbox the namespace owns; false
    # when none is named. A reminder is posted only to an inbox the namespace owns.
    inbox_ok: bool = False
    # The newest reminder in that inbox, whatever its status; null when no inbox is
    # named or none was posted.
    last_reminder: CuratorLastReminder | None = None
    # `too_large` when the namespace holds more items than one derivation reads: the
    # counts are not computed and the three reminder fields are. `unreadable` when a
    # read of the section failed: no field is filled. "" when the section was computed.
    unavailable: str = ""


class CuratorDraftEvidence(BaseModel):
    """Whether the quotes a draft rests on stand in the document revision it cites,
    checked on this call under the caller's token, as `knowledge.citations.check`
    decides it. `found` says the quoted words are in the cited text, not that they
    support the draft."""

    # `found` when every quote stands in the cited text; `not_in_cited_revision` when
    # one was compared and does not; `unchecked` when one was not compared.
    verdict: str
    # Why, for a verdict other than `found`: a reason of `knowledge.citations.check`,
    # such as `superseded` for a document that changed since the draft, `missing` for
    # one that is gone or a draft that holds no quote to check, and `unreadable` for
    # one the caller may not read. "" with `found`.
    reason: str = ""
    # With `found`: the document's text around the quotes, in the form quotes are
    # compared in; excerpts that do not touch are set apart by an empty line. Plain
    # text, never markup. Empty with any other verdict.
    passage: Annotated[str, CONTENT] = ""
    # With `found`: each quote's [start, end] in code points of `passage`, in order;
    # quotes that overlap are one span.
    quote_spans: list[list[int]] = Field(default_factory=list)


class CuratorDraft(BaseModel):
    """One drafted answer that waits for review: the candidate `learnings.list` serves
    with its text, here beside what a reviewer checks it against."""

    # The candidate's id, the one `learnings.review` decides it by.
    candidate_id: str
    # The key an accepted draft is stored under.
    memory_key: str
    # The server's hash of the draft's text, the one `learnings.list` serves: a
    # reviewer approves the text they read by echoing it as `approved_sha256`.
    content_sha256: str
    # The question the draft answers; null when `question_state` is `expired`, and
    # for a draft that answers a report.
    question: Annotated[str | None, CONTENT] = None
    # `current` while `knowledge.gaps.list` shows the question; `expired` once it does
    # not: the question left the namespace's gaps, or the gaps are not shown. Always
    # `current` for a draft that answers a report.
    question_state: str
    # The missing-knowledge report the draft answers, as `knowledge.reports.get` reads
    # it; "" for a draft that answers a repeated question. The report's words are not
    # served here.
    report_id: str = ""
    # The address and the revision of the shared document the draft cites.
    source_uri: str = ""
    revision: int = 0
    # Who wrote the cited revision, the class of its content and when it was written,
    # in UTC to the millisecond; "" and null unless the check compared that revision's
    # text. A later revision that holds the same text is compared too, and its writer
    # is not served here.
    source_actor: str = ""
    source_class: str = ""
    source_ingested_at: str | None = None
    # The pass that drafted the answer, as `run.get` serves it.
    run_id: str = ""
    evidence: CuratorDraftEvidence


class CuratorDrafts(BaseModel):
    """The curator's drafted answers of the namespace that wait for review."""

    # How many wait, counted up to `cap`.
    open: int = 0
    # The most that may wait: a pass drafts no answer while this many do.
    cap: int = DRAFT_OPEN_MAX
    # The drafts that wait, newest first, at most `cap`; those named by
    # `candidate_ids` when the call names any.
    items: list[CuratorDraft] = Field(default_factory=list)
    # `unreadable` when a read of the section failed: no draft is listed and `open` is
    # 0, not computed, and the answer says so in `degraded`. "" when the section was
    # computed.
    unavailable: str = ""
    # The namespace's drafts decided in the last 30 days: accepted as written,
    # rejected, and rewritten by the reviewer, which stores the draft as rejected with
    # the fact that replaced it. Each decided draft is in one of the three.
    accepted_30d: int = 0
    rejected_30d: int = 0
    rewritten_30d: int = 0


class CuratorQuestionCount(BaseModel):
    """How many of its questions a pass decided one way: the questions people keep
    asking, and the namespace's open missing-knowledge reports."""

    # `draftable` for a question a shared document could answer and the pass did not
    # take up, else why not: `gaps_off` or `capture_off`, which hold for every repeated
    # question of the pass and for no report; `gap_ineligible`; `older_misses`, in a
    # namespace with a mirrored source, for a question enough people asked but too few
    # through a search that is counted there; `erasure`, `definition_draft_exists`,
    # `already_drafted`, `drafted_other_wording`, `no_evidence`, `sensitive_passage`,
    # or `sensitive_report` for a report whose text reads as sensitive. For a question
    # the pass took up to draft an
    # answer to: `drafted`; `unchanged`, `answer_none`, `invalid_output`,
    # `sensitive_value`, `unquoted_link`, `quote_not_found`, `duplicate_of_fact`,
    # `blacklisted`, `key_holds_fact`, `pinned_conflict` or `write_refused`, which hold
    # until the passages change; `model_error`, `timeout`, `over_cap`, `time_bound`,
    # `store_busy` or `draft_cap`, after which the next pass takes it up again;
    # `report_closed` for a report that was no longer open when its draft was to be
    # stored.
    code: str
    # The code in words, the same on every surface.
    title: str
    # The questions the pass decided so.
    count: int


class CuratorCorrectionCount(BaseModel):
    """How many of the namespace's reported facts the correction step of a pass ended
    one way."""

    # `prepared` for a fact with a new correction plan that awaits review, else why
    # none was prepared: `awaiting_review`, `in_progress` or `unchanged` for a fact with
    # an earlier correction; `no_correction_needed` or `evidence_unavailable` for what
    # the shared documents say of it; `sensitive`, `private_scope`,
    # `type_not_supported` or `too_long` for a fact the step does not take up;
    # `report_closed`, `attempts_exhausted`, `waiting` or `unreadable`; or the reason a
    # correction was cancelled with or a plan was refused with, such as `timeout`,
    # `invalid_output`, `quote_not_found` or `target_changed`.
    code: str
    # The code in words, the same on every surface; the code itself for one with no
    # title of its own.
    title: str
    # The reported facts the step ended so.
    count: int


class CuratorLastPass(BaseModel):
    """The namespace's newest scheduled pass, from its row of the run ledger."""

    # The pass row's id, the one `run.get` and `run.list` serve it under.
    run_id: str
    # When the pass started, as the run ledger serves it.
    started_at: str
    # The row's status: `active` while the pass runs, then `completed` or `failed`.
    status: str
    # How the pass ended: `ok`, `time_bound`, `mode_changed`, `erasure`, `error` or
    # `abandoned`; '' while it runs, and for a row whose metadata cannot be read.
    outcome: str
    # Milliseconds from the pass's start to the write that closed its row; 0 while it runs.
    duration_ms: int
    # The mode the pass ran in; '' for a row whose metadata cannot be read.
    mode: str
    # What the pass counted, by section; a section it did not count has no entry.
    counts: dict[str, int] = Field(default_factory=dict)
    # How the model work of the pass ended: `ok`; `not_called` for a pass that made no
    # call, and for every pass outside `assist` mode; `no_provider` when the deployment
    # has no model provider; `off` when the org's model calls are switched off or the
    # switch could not be read; `over_cap` when the curator's share of the namespace's
    # daily cost cap is spent or the spend could not be read; `unavailable` after three
    # calls in a row raised or ran out of time. '' from a build that does not state it.
    model: str = ""
    # The model calls the pass made.
    llm_calls: int = 0
    # What those calls cost, in USD.
    spend_usd: float = 0.0
    # What a pass in `assist` mode decided of the namespace's 20 most asked knowledge
    # gaps, the questions people keep asking: `draftable` first, 0 when none is, then a
    # count for each other code that holds a question. No question's text is served.
    # Empty for a pass that did not decide them: every pass outside `assist` mode, and
    # one made while the org's model calls were off or the curator's share of the daily
    # cost cap was spent.
    questions: list[CuratorQuestionCount] = Field(default_factory=list)
    # What the correction step of a pass in `assist` mode did with the namespace's
    # reported facts: a count for each code that holds a fact. No fact, report or
    # correction is named. Empty for a pass that took up no reported fact.
    corrections: list[CuratorCorrectionCount] = Field(default_factory=list)


class CuratorStatusOutput(BaseModel):
    """The state of the scheduled pass and each section asked for.

    The state comes with the namespace's newest pass and what the curator needs there;
    a section not asked for is null."""

    # The curator mode the namespace's registry row holds, `off` for a namespace that set
    # none or takes none; '' from a build that does not state it.
    mode: str = ""
    # Whether the scheduled pass runs in the namespace: the first of `off`,
    # `deployment_off`, `waiting`, `overdue`, `failed`, `ok` that holds; null from a build
    # that does not state it.
    state: State | None = None
    # When the next pass is due: the newest pass's start plus the cadence, or the time of
    # the call for a namespace with no pass. Null when the state is `off` or
    # `deployment_off`.
    next_due_at: str | None = None
    # The newest pass, whatever the mode is now; null when the namespace has none.
    last_pass: CuratorLastPass | None = None
    # What the curator needs before it runs in the namespace, each with whether it is
    # met and who can change it; empty from a build that does not state it.
    setup: list[CuratorSetup] = Field(default_factory=list)
    # Whether the namespace has an active mirrored document source, or the registration
    # could not be read. A pass then counts a repeated question's askers only through
    # searches that do not read the mirror.
    mirrored_source: bool = False
    # Which searches count in a namespace with a mirrored source, in words every surface
    # prints as sent; "" when `mirrored_source` is false.
    mirrored_source_note: str = ""

    # The proposal queue in counts: how many wait, how long the oldest has waited, and how
    # many were filed and decided in the last 7 days.
    proposals: CuratorProposals | None = None
    # Accepted facts with an open `incorrect` or `outdated` report, most open reports
    # first, then those with a harm report, most reports first, then those that runs
    # graded `fail` relied on, most failed runs first. A conflicted fact is left to the
    # conflicts list. `reports` counts the namespace's open reports by kind and lists
    # the reported documents.
    flagged: CuratorFlagged | None = None
    # Served facts with a stale code link, newest check first, then those tagged
    # `source-changed`, newest write first, then those whose cited document changed or
    # is gone, newest write first.
    stale: CuratorFindings | None = None
    # The tokens the guide and the pinned facts spend of the startup context's budgets.
    primer: CuratorPrimer | None = None
    # Served facts that are not pinned and were served on at least 3 of the last 7 days,
    # or to at least 3 readers in them: most days first, then most readers. Each carries
    # its days as `count` and its `readers` and `sessions`; `partial` says when the
    # readers could not be counted.
    pin: CuratorFindings | None = None
    # Pinned facts with no `used` label in 30 days, then, while the other pins are over
    # the budget, the least used of them first.
    unpin: CuratorFindings | None = None
    # What the model answered about each pending proposal of a namespace in `assist`
    # mode, from its passes and requests for opinions, and its newest request; both
    # lists are empty in any other mode, without a guide and with no pending proposal.
    opinions: CuratorOpinions | None = None
    # The namespace's daily cost cap and its spend over the current hour and the 24 before
    # it, with the curator's share of each.
    budget: CuratorBudget | None = None
    # The items under stewardship by state, the inbox of the namespace's weekly reminder
    # and the newest reminder posted there.
    stewardship: CuratorStewardship | None = None
    # The curator's drafted answers that wait for review, each with the question it
    # answers and whether its quotes still stand in the document it cites, with the
    # passage around them.
    drafts: CuratorDrafts | None = None
