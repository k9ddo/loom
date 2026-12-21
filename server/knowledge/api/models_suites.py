"""Wire models of `knowledge.suites.publish`, `get` and `list` (handlers in
server/knowledge/app/suites.py, the rules between fields in
server/knowledge/domain/suites.py), of `add_draft` and `dismiss_drafts` (handlers in
server/knowledge/app/suite_drafts.py), and of `submit_results` and `results` (handlers
in server/knowledge/app/suite_results.py, rules in
server/knowledge/domain/suite_state.py)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, StringConstraints, model_validator

from server.core.content_tag import CONTENT
from server.core.naming import NAMESPACE_MAX_LEN
from server.operations.arguments import PerItemInput

# A suite's name: lower-case letters, digits, `_`, `.` and `-`, at most 64 characters.
_SuiteName = Annotated[str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9_.-]{0,63}$")]
_MemoryKey = Annotated[str, StringConstraints(min_length=1, max_length=1024)]
_KeyPrefix = Annotated[str, StringConstraints(min_length=1, max_length=256)]
# A document's address, its `source_uri` exactly as it is stored, and a prefix of one.
_SourceUri = Annotated[str, StringConstraints(min_length=1, max_length=1024)]
_SourceUriPrefix = Annotated[str, StringConstraints(min_length=1, max_length=256)]

CaseKind = Literal["expect", "decline", "must_not_state"]
# What a pin names: a document's revision, a memory key's version, or an indexed file at a
# commit.
PinKind = Literal["document_revision", "memory_version", "commit"]


class SuiteOrigin(BaseModel):
    # The namespace that holds the run or the report.
    namespace: str = Field(min_length=1, max_length=NAMESPACE_MAX_LEN)
    # The run the case was written from; empty in an entry that names a report.
    run_id: str = Field(default="", max_length=128)
    # The report the case was written from, by the id `knowledge.reports.submit`
    # answered when you filed it: 32 lower-case hex characters. Empty in an entry that
    # names a run: an entry names a run or a report, exactly one.
    report_id: str = Field(default="", pattern=r"^([0-9a-f]{32})?$")


class SuitePin(BaseModel):
    # `document_revision`: a document of the namespace by its address. `memory_version`:
    # a memory key the namespace itself holds, under no user and no session. `commit`:
    # an indexed file of the namespace's repository by its path.
    kind: PinKind
    # The namespace that holds the item; empty means the suite's own, the only one a pin
    # may name.
    namespace: str = Field(default="", max_length=NAMESPACE_MAX_LEN)
    # The document's address (`source_uri`) or the memory key; empty for `commit`.
    key: str = Field(default="", max_length=1024)
    # The indexed file's path, for `commit` only.
    path: Annotated[str, CONTENT] = Field(default="", max_length=1024)
    # The revision pinned: a document's revision or a memory version as a decimal
    # number, or the commit the file was indexed at. Empty pins the current one, which
    # the server fills in; another value must be the current one.
    revision: str = Field(default="", pattern=r"^([0-9]{1,20}|[0-9a-f]{40}|[0-9a-f]{64})?$")
    # The item's content digest at the pinned revision, set by the server (a value sent
    # with a publish is replaced): the SHA-256 of a document's title and text or of a
    # memory value as a read serves it, or a file's git blob id.
    digest: str = Field(default="", pattern=r"^([0-9a-f]{40}|[0-9a-f]{64})?$")


class SuiteCase(BaseModel):
    # The case's id inside its suite; it stays the same across revisions.
    case_id: str = Field(pattern=r"^[a-zA-Z0-9_.:-]{1,128}$")
    # `expect`: the answer must show `expectation`. `decline`: the agent must decline.
    # `must_not_state`: the answer must not make the statement in `withdrawn`.
    kind: CaseKind
    # What the evaluation job asks the agent.
    prompt: Annotated[str, CONTENT] = Field(min_length=1, max_length=4000)
    # The expected behaviour or the rubric a grader follows; required for `expect`.
    expectation: Annotated[str, CONTENT] = Field(default="", max_length=4000)
    # The statement the answer must not make; required for `must_not_state`, and empty
    # for the other kinds.
    withdrawn: Annotated[str, CONTENT] = Field(default="", max_length=2000)
    # The runs and reports the case was written from. The server keeps the entries a
    # case was drafted or first published with, and a read serves only those whose run
    # or report the caller can read.
    origin: list[SuiteOrigin] = Field(default_factory=list, max_length=8)
    # The evidence the case rests on, at most 8 items of the suite's namespace. A
    # publish stores each pin's current revision and digest; once an item changes, the
    # case reads drifted and leaves the pass and fail counts until a revision pins the
    # current evidence. A pin that names a stored pin of the case with its revision keeps
    # it as stored.
    pins: list[SuitePin] = Field(default_factory=list, max_length=8)


class SuiteCaseDraft(BaseModel):
    """A case as a writer drafts it: the fields of a suite's case without its id, which
    the server issues."""

    # `expect`: the answer must show `expectation`. `decline`: the agent must decline.
    # `must_not_state`: the answer must not make the statement in `withdrawn`.
    kind: CaseKind
    # What the evaluation job asks the agent.
    prompt: str = Field(min_length=1, max_length=4000)
    # The expected behaviour or the rubric a grader follows; required for `expect`.
    expectation: str = Field(default="", max_length=4000)
    # The statement the answer must not make; required for `must_not_state`, and empty
    # for the other kinds.
    withdrawn: str = Field(default="", max_length=2000)
    # The runs and reports the case was written from, stored as sent. A read serves
    # only those whose run or report its caller can read.
    origin: list[SuiteOrigin] = Field(default_factory=list, max_length=8)


# The id the server issues for a draft: `draft-` and 12 hex characters.
_DraftId = Annotated[str, StringConstraints(pattern=r"^draft-[0-9a-f]{12}$")]


class KnowledgeSuitesAddDraftInput(BaseModel):
    """File a draft case for the regression suite that covers a memory key. A maintainer
    of the namespace adds the draft to the suite or dismisses it; until then no revision
    holds it. Write the case in your own words: a draft's text stays stored until the
    namespace is erased."""

    org: str
    namespace: str
    # The memory key the case is about. The suite that covers it takes the draft.
    memory_key: _MemoryKey
    # The case, without an id.
    case: SuiteCaseDraft


class KnowledgeSuitesAddDraftOutput(BaseModel):
    # The id the server issued for the draft: `draft-` and 12 hex characters. The case
    # keeps it when a maintainer adds it to the suite.
    case_id: str


class KnowledgeSuitesDismissDraftsInput(BaseModel):
    """Dismiss pending drafts of one suite. A dismissed draft cannot be restored, and
    its text stays stored until the namespace is erased."""

    org: str
    namespace: str
    # The suite whose drafts are dismissed.
    suite: _SuiteName
    # The drafts to dismiss, by the id `add_draft` answered, at most 200. An id that
    # names no pending draft of the suite is skipped.
    case_ids: list[_DraftId] = Field(min_length=1, max_length=200)


class KnowledgeSuitesDismissDraftsOutput(BaseModel):
    # How many of the named drafts were pending and are now dismissed.
    dismissed: int


class SuiteDraft(BaseModel):
    # The id the server issued for the draft.
    case_id: str
    # The draft as a case, under that id; its `origin` holds only the runs and reports
    # the caller can read.
    case: SuiteCase
    # The actor that filed the draft, and when (UTC).
    drafted_by: str
    drafted_at: datetime


class KnowledgeSuitesPublishInput(BaseModel):
    """Publish one frozen revision of a namespace's regression suite: the memory keys,
    key prefixes and documents it covers, and the cases a change to them must not break."""

    org: str
    namespace: str
    # The suite's name: lower-case letters, digits, `_`, `.` and `-`, at most 64
    # characters. The audit log records it, so it must not carry an expectation.
    suite: _SuiteName
    # The revision this document was made from; 0 creates the suite. A suite that has
    # moved past it refuses the write and answers with its current revision.
    expected_revision: int = Field(ge=0, le=2**32 - 1)
    # Exact memory keys the suite covers, at most 200.
    memory_keys: list[_MemoryKey] = Field(max_length=200)
    # Prefixes of memory keys the suite covers, at most 50. A suite whose key lists and
    # document lists are all empty is retired: it then covers nothing.
    memory_key_prefixes: list[_KeyPrefix] = Field(max_length=50)
    # Addresses of documents the suite covers, at most 200, each a document's
    # `source_uri` exactly as it is stored; omitted keeps the suite's addresses, and a
    # list, an empty one included, replaces them. Check the answer's `ignored_args`: a
    # server that does not hold the field ignores it.
    source_uris: list[_SourceUri] | None = Field(default=None, max_length=200)
    # Prefixes of document addresses the suite covers, at most 50, each covering every
    # address that starts with it; omitted keeps the suite's prefixes, and a list, an
    # empty one included, replaces them.
    source_uri_prefixes: list[_SourceUriPrefix] | None = Field(default=None, max_length=50)
    # The whole set of cases of the new revision, at most 200. A case under the id of a
    # pending draft of the suite adds that draft, with the origin its drafter stored;
    # no other new case may take an id that starts with `draft-`.
    cases: list[SuiteCase] = Field(max_length=200)
    # Whether accepting a proposal on a covered key needs satisfied checks for its exact
    # content at this revision; omitted keeps the suite's value, and a new suite is not
    # required. A change writes a revision, so results recorded before it read
    # `outdated`. Check the answer's `required`: a server that does not hold the field
    # ignores it.
    required: bool | None = None


class KnowledgeSuitesPublishOutput(BaseModel):
    # True when this call wrote a new revision.
    written: bool
    # True when the suite moved past `expected_revision` and this document differs from
    # its current one: nothing was written.
    conflict: bool = False
    # The suite's current revision after the call, which the next publish passes as
    # `expected_revision`.
    revision: int
    # Whether the suite is required after the call.
    required: bool = False


class KnowledgeSuitesGetInput(PerItemInput):
    org: str
    namespace: str
    # The suite to read, by name.
    suite: _SuiteName
    # A past revision to read; 0 (the default) reads the current one.
    revision: int = Field(default=0, ge=0, le=2**32 - 1)


class KnowledgeSuitesGetOutput(BaseModel):
    # False when the suite or the revision does not exist.
    found: bool
    # The revision read; 0 when it does not exist.
    revision: int = 0
    # The exact memory keys the revision covers.
    memory_keys: list[str] = Field(default_factory=list)
    # The prefixes of memory keys the revision covers.
    memory_key_prefixes: list[str] = Field(default_factory=list)
    # The document addresses the suite covers as of the revision read.
    source_uris: list[str] = Field(default_factory=list)
    # The prefixes of document addresses the suite covers as of the revision read.
    source_uri_prefixes: list[str] = Field(default_factory=list)
    # The revision's cases, sorted by id.
    cases: list[SuiteCase] = Field(default_factory=list)
    # The actor (`human:<subject>` or `process:<subject>`) that published the revision.
    written_by: str = ""
    # When the revision was published (UTC); None when it does not exist.
    written_at: datetime | None = None
    # The suite's pending drafts, oldest first: filed by `add_draft`, not dismissed and
    # in no revision. Served with the current revision (`revision` 0); empty on a read
    # that names a revision.
    drafts: list[SuiteDraft] = Field(default_factory=list)
    # Whether accepting a proposal on a key the suite covers needs satisfied checks, as
    # of the revision read.
    required: bool = False
    # The ids of the revision's cases whose pinned evidence changed or is gone, sorted.
    drifted: list[str] = Field(default_factory=list)


class KnowledgeSuitesListInput(BaseModel):
    org: str
    namespace: str


class _SuiteHead(BaseModel):
    # The suite's name.
    suite: str
    # The suite's current revision.
    revision: int
    # The exact memory keys the current revision covers.
    memory_keys: list[str]
    # The key prefixes the current revision covers.
    memory_key_prefixes: list[str]
    # The document addresses the suite covers.
    source_uris: list[str] = Field(default_factory=list)
    # The prefixes of document addresses the suite covers; the two key lists and the two
    # document lists are all empty for a retired suite.
    source_uri_prefixes: list[str] = Field(default_factory=list)
    # Cases of the current revision by kind.
    case_counts: dict[str, int]
    # The actor that published the current revision, and when (UTC).
    written_by: str
    written_at: datetime
    # How many drafts of the suite are pending.
    pending_drafts: int = 0
    # Whether accepting a proposal on a key the suite covers needs satisfied checks.
    required: bool = False


class KnowledgeSuitesListOutput(BaseModel):
    # The current revision of every suite of the namespace, by name; no case text or id.
    suites: list[_SuiteHead] = Field(default_factory=list)


Outcome = Literal["pass", "fail", "unavailable"]
_ContentSha256 = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


def _one_target(memory_key: str | None, source_uri: str | None) -> None:
    """Refuse a result request that names a memory key and a document, or neither."""
    if (memory_key is None) == (source_uri is None):
        raise ValueError("name exactly one of memory_key and source_uri")


class SuiteCaseOutcome(BaseModel):
    # The case, by its id in the suite's revision.
    case_id: str = Field(pattern=r"^[a-zA-Z0-9_.:-]{1,128}$")
    # How the case went with the candidate content; `unavailable` when it could not run.
    candidate: Outcome
    # How the case went on the published state in the same run; omit when it was not run.
    baseline: Outcome | None = None


class KnowledgeSuitesSubmitResultsInput(BaseModel):
    """Record how every case of a suite's current revision went for one exact content of
    a memory key or a document the suite covers. Each call stores one result set;
    nothing is replaced."""

    org: str
    namespace: str
    # The suite whose cases were run.
    suite: _SuiteName
    # The revision whose cases were run; it must be the suite's current revision.
    revision: int = Field(ge=1, le=2**32 - 1)
    # The memory key the candidate content is proposed for, which the suite must cover;
    # name this or `source_uri`, exactly one.
    memory_key: _MemoryKey | None = None
    # The document the candidate content is a revision of, by its `source_uri` exactly as
    # it is stored, which the suite must cover; name this or `memory_key`, exactly one.
    source_uri: _SourceUri | None = None
    # The `content_sha256` the server served for the candidate content: 64 lower-case
    # hex characters. For a document it is the `content_sha256` `knowledge.get` serves
    # for a stored revision.
    content_sha256: _ContentSha256
    # One entry for every case of the revision, each case once.
    outcomes: list[SuiteCaseOutcome] = Field(min_length=1, max_length=200)
    # What produced the outcomes, at most 16 pairs: a key of 1 to 32 lower-case letters,
    # digits and `_`, a value of at most 128 characters. `model` is required; `grader`,
    # `trials` and `candidate_read` are the other documented keys. The audit log records
    # the keys, never a value.
    config: dict[str, str] = Field(max_length=16, fail_fast=True)

    @model_validator(mode="after")
    def _target(self) -> KnowledgeSuitesSubmitResultsInput:
        _one_target(self.memory_key, self.source_uri)
        return self


class KnowledgeSuitesSubmitResultsOutput(BaseModel):
    # What the recorded set says, as `knowledge.suites.results` reads it for this
    # content: `failed` when a case failed, `missing` when none failed and one could not
    # run or drifted, `satisfied` when every case passed.
    state: Literal["satisfied", "failed", "missing"]
    # Cases of the set by their outcome with the candidate, a drifted case left out.
    passed: int
    failed: int
    unavailable: int
    # The revision's cases whose pinned evidence changed or is gone: no evidence until a
    # revision pins the current evidence.
    drifted: int = 0


class KnowledgeSuitesResultsInput(BaseModel):
    org: str
    namespace: str
    # The memory key to read results for; name this or `source_uri`, exactly one.
    memory_key: _MemoryKey | None = None
    # The document to read results for, by its `source_uri` exactly as it is stored;
    # name this or `memory_key`, exactly one.
    source_uri: _SourceUri | None = None
    # The `content_sha256` of the content to read results for. For a document it is
    # the `content_sha256` `knowledge.get` serves for a stored revision.
    content_sha256: _ContentSha256

    @model_validator(mode="after")
    def _target(self) -> KnowledgeSuitesResultsInput:
        _one_target(self.memory_key, self.source_uri)
        return self


class SuiteCaseResult(BaseModel):
    case_id: str
    # The case's kind in the suite's current revision.
    kind: CaseKind
    # The outcome on the published state; empty when the runner sent none.
    baseline: Literal["pass", "fail", "unavailable", ""]
    # The outcome with the candidate content.
    candidate: Outcome
    # `fixed`: the baseline failed and the candidate passed. `regressed`: the reverse.
    # `same`: both sides agree. `unavailable`: either side could not run.
    # `no_baseline`: the runner sent no baseline.
    change: Literal["fixed", "regressed", "same", "unavailable", "no_baseline"]
    # True when the case's pinned evidence changed or is gone: its outcome is not
    # counted in `passed`, `failed` or `unavailable`.
    drifted: bool = False


class KnowledgeSuitesResultsOutput(BaseModel):
    # False when no suite of the namespace covers the key or the document; every other
    # field is then empty.
    covered: bool
    # The suite that covers the key or the document, and its current revision.
    suite: str = ""
    revision: int = 0
    # Whether accepting a proposal on this key needs the state `satisfied` for the
    # proposal's content.
    required: bool = False
    # `satisfied`, `failed` and `missing` describe the newest result set for this
    # content at the current revision; `missing` is also the state when the key or the
    # document has no result set, and `outdated` when its only sets are for other
    # content or an earlier revision. Empty when not covered.
    state: Literal["satisfied", "failed", "missing", "outdated", ""] = ""
    # Cases of the deciding set by their outcome with the candidate, a drifted case left
    # out; zeros without one.
    passed: int = 0
    failed: int = 0
    unavailable: int = 0
    # The current revision's cases whose pinned evidence changed or is gone. They are no
    # evidence: with no failing case, the state is `missing` until a revision pins the
    # current evidence.
    drifted: int = 0
    # The actor that recorded the deciding set, what it said produced the outcomes, and
    # when the server stored it (UTC); empty and None without one.
    runner: str = ""
    config: dict[str, str] = Field(default_factory=dict)
    recorded_at: datetime | None = None
    # Older result sets for the same content and revision, and how many of them hold a
    # failed case.
    earlier: int = 0
    earlier_failed: int = 0
    # The deciding set's cases, by id; empty without one.
    cases: list[SuiteCaseResult] = Field(default_factory=list)
    # The current revision's cases by kind, every kind named.
    kinds: dict[str, int] = Field(default_factory=dict)
