"""Wire models of `knowledge.source.worker.*`: the ops a worker subject opens and
closes one turn of one assigned document source with, and reads and uploads the source's
copies inside it. No model carries a credential, and no validation error echoes an
input: a claim is a bearer secret for one turn, and a payload is a document's text.

A turn paces its reader's steps, each counted as one upstream call, to a share of its
source's upstream budget: an exchange that sends `budget_want_rps` is answered a
`budget`, which a later exchange, or `knowledge.source.worker.renew` when no other is
due, renews before it ends. A rate-limit answer the turn met rides its next `put`,
`commit` or `renew` as one of `rate_limit_answers`: the allowed header names alone, each
value printable ASCII of at most 64 characters. `stored` takes none: the name holds
`limit`, a field `stored` has, and a build without the field would refuse it as a
misspelling of that field."""

from __future__ import annotations

import re
from typing import Annotated, Any, Literal, get_args

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

from server.core import gcra
from server.core.input_bounds import ClosedModel
from server.knowledge.api.models_access import AccessListIn
from server.knowledge.domain.assigned_source import MAX_ITEM_ID_BYTES
from server.knowledge.domain.source_contract import WORDS, Word
from server.knowledge.domain.source_exclusions import MAX_ENTRIES
from server.knowledge.domain.source_fields import MAX_AUTHOR_CHARS, MAX_DATE_CHARS
from server.knowledge.domain.source_worker_observations import (
    MAX_PAYLOAD_CHARS,
    MAX_TAG_CHARS,
    MAX_TAGS,
    MAX_TITLE_CHARS,
)
from server.knowledge.domain.source_worker_schedule import MAX_CHECKPOINT_BYTES

_PRIVATE = ConfigDict(hide_input_in_errors=True)
STORED_PAGE_MAX = 500  # not a setting: the stored op's wire contract
READER_KEYS_MAX = 16  # not a setting: the commit op's wire contract
READER_OPTIONS_MAX_BYTES = 4096  # not a setting: the commit op's wire contract
_READER_KEY = re.compile(r"[a-z][a-z0-9_]{0,39}")


def _reader_key(key: str) -> str:
    # Checked here and not as a pattern of the key: a map's JSON Schema keeps
    # `additionalProperties`, which every SDK generator reads as a map.
    if not _READER_KEY.fullmatch(key):
        raise ValueError(
            "a key is a lower-case letter, then up to 39 lower-case letters, digits or _"
        )
    return key


_ReaderKey = Annotated[str, AfterValidator(_reader_key)]
_ReaderLeaf = (
    bool | Annotated[int, Field(ge=0, le=10_000_000)] | Annotated[str, Field(max_length=200)]
)
_ReaderKeys = Field(max_length=READER_KEYS_MAX, fail_fast=True)
_ReaderOptionValue = _ReaderLeaf | Annotated[dict[_ReaderKey, _ReaderLeaf], _ReaderKeys] | None

WANT_RPS_MAX = 1_000  # not a setting: the most requests a second a turn asks for
RATE_LIMIT_ANSWERS_MAX = 16  # not a setting: the rate-limit answers one exchange carries
# The headers of an upstream's answer that say how it limits its callers: the IETF
# RateLimit fields and their older forms, the X-RateLimit convention, Retry-After and the
# Date a Retry-After date is read against. No other header of an answer is taken.
RateHeader = Literal[
    "retry-after",
    "date",
    "ratelimit",
    "ratelimit-policy",
    "ratelimit-limit",
    "ratelimit-remaining",
    "ratelimit-reset",
    "x-ratelimit-limit",
    "x-ratelimit-remaining",
    "x-ratelimit-reset",
    "x-ratelimit-window",
]
_RateValue = Annotated[
    str, StringConstraints(max_length=gcra.HEADER_VALUE_MAX, pattern=r"^[\x20-\x7e]*$")
]


class KnowledgeSourceWorkerRateLimitAnswer(ClosedModel):
    """One upstream answer that limited the turn's calls: its status and its rate-limit
    headers. Every process that calls the upstream with the source's credential waits as
    it says."""

    model_config = _PRIVATE

    status: int = Field(..., ge=100, le=599, description="The upstream answer's HTTP status.")
    headers: dict[RateHeader, _RateValue] = Field(
        default_factory=dict,
        max_length=len(get_args(RateHeader)),
        fail_fast=True,
        description="The answer's rate-limit headers by lower-case name, each value printable "
        f"ASCII of at most {gcra.HEADER_VALUE_MAX} characters.",
    )


class KnowledgeSourceWorkerBudget(BaseModel):
    """The share of the source's upstream budget the turn may spend: the worker starts at
    most `rps` steps of its reader a second, each counted as one upstream call, and none
    once the share ends unless an exchange renewed it."""

    # Reader steps a second; 0 while the budget is paused or another caller holds it.
    rps: float
    # Seconds from this answer until the share ends.
    ends_in_s: float
    # Seconds the upstream asked every caller of the credential to wait; 0 for none.
    paused_for_s: float = 0.0
    # Whether a namespace admin declared the source's rate: a reader whose upstream answers
    # no rate limit paces only to a declared rate.
    declared: bool = False


def _want_rps() -> Any:
    return Field(
        None,
        gt=0,
        le=WANT_RPS_MAX,
        description="The reader steps a second the turn could use, sent when its budget "
        "share is due for renewal; the answer's `budget` is the share it may spend. Left out, "
        "the answer carries no budget.",
    )


def _share() -> Any:
    """An answer's `budget`: left out of the answer when the exchange asked for none, so a
    worker that sends no budget field reads the same answer as before."""
    return Field(None, exclude_if=lambda share: share is None)


def _rate_limit_answers() -> Any:
    return Field(
        default_factory=list,
        max_length=RATE_LIMIT_ANSWERS_MAX,
        description=f"The upstream's rate-limit answers the turn met since its last exchange, "
        f"at most {RATE_LIMIT_ANSWERS_MAX}; every process that calls the upstream with the "
        "source's credential waits as they say.",
    )


class KnowledgeSourceWorkerClaimInput(BaseModel):
    """Ask for one turn of one document source assigned to the calling worker subject.
    Only a service account calling as itself is answered with a turn; any other caller,
    and a subject no source is assigned to, is answered `none`. An agent's subject is
    offered the sources of its own namespace; any other subject is offered the sources
    that name it across the org, 2,000 at most, in the namespaces where its token holds
    the writer role. The answer names the source due longest whose reader and profile
    digest the call lists, with a `claim` that proves the turn to
    `knowledge.source.worker.commit` until the turn ends: by its last commit, by its age,
    or by any rewrite of the source's registration."""

    model_config = _PRIVATE

    org: str = Field(..., description="The org.")
    readers: list[str] = Field(
        ...,
        min_length=1,
        max_length=16,
        description="The readers this worker runs, 1-16 names; a source of another reader "
        "is not offered.",
    )
    profile_digests: list[str] = Field(
        ...,
        min_length=1,
        max_length=64,
        description="The SHA-256 digests of the reader profiles this worker holds, 1-64; a "
        "source approved on another profile is not offered.",
    )
    budget_want_rps: float | None = _want_rps()


class KnowledgeSourceWorkerItem(BaseModel):
    # The account host's opaque id of one document, or of the one container of a `listed`
    # source.
    id: str


class KnowledgeSourceWorkerQualify(BaseModel):
    """The server asks the turn to qualify its source's spec: run the conformance harness
    on the spec's recorded fixtures and against the upstream before the listing, and send
    the report with the turn's last commit."""

    # Where the harness runs: `live`, the recorded fixtures and then the upstream.
    stage: Literal["live"] = "live"
    # `first`: no report is stored for the spec's digest; `retry`: the stored one failed a
    # word on what a later run may not meet, such as the upstream's answer to a live check.
    reason: Literal["first", "retry"]


class KnowledgeSourceWorkerTurn(BaseModel):
    """The source a claimed turn syncs, as its assignment registered it."""

    # The namespace the source's copies live in, and its name there.
    namespace: str
    name: str
    # The registration's id.
    source_id: str
    # The reader to run, the host's id of the connection and that connection's generation.
    reader: str
    ref: str
    generation: int
    # The approved reader profile's SHA-256.
    profile_digest: str
    # `selected`: the items are the documents; `listed`: the one item is a container.
    selection: str
    # Whether a turn that is not `full` asks the container only for what changed.
    changed_since: bool
    items: list[KnowledgeSourceWorkerItem] = Field(default_factory=list)
    # Whether this turn lists everything: asked for, owed by age, or the registration
    # changed.
    full: bool
    # The cursor the worker's last commit stored for this registration; '' = none.
    checkpoint: str = ""
    # Documents the source may still keep.
    remaining_documents: int = 0
    # The host's ids of the documents on the source's exclusion list, as this claim
    # read it: the turn skips them, and an upload of one stores nothing.
    excluded: list[str] = Field(default_factory=list, max_length=MAX_ENTRIES)
    # `namespace`: every reader of the namespace reads the copies; `mirrored`: each copy is
    # read by the readers its upload's access list admits, and an upload without one is
    # not stored.
    access: Literal["namespace", "mirrored"] = "namespace"
    # With `mirrored`: seconds a stored list is trusted after its `checked_at`; every
    # turn lists everything, and a document whose stored list is older than half of this
    # is uploaded again. 0 for `namespace`.
    permission_lag_bound_s: int = 0
    # From a server that lists `contract_v2`: qualify the spec before this turn's listing.
    # None asks for no qualification.
    qualify: KnowledgeSourceWorkerQualify | None = Field(
        None, exclude_if=lambda qualify: qualify is None
    )


class KnowledgeSourceWorkerAttention(BaseModel):
    """A source assigned to the caller that no turn starts on until a person acts."""

    namespace: str
    name: str
    # `needs_reconnect`, `blocked`, `revoked` or `upstream_disabled`.
    status: str
    # The error code a `blocked` source ended on; '' for another status.
    reason: str = ""


class KnowledgeSourceWorkerClaimOutput(BaseModel):
    # `claimed`: a turn is the caller's; `none`: nothing to do now.
    status: str
    # With `none`: seconds until the caller's next source is due, 15 at least and the
    # deployment's sync interval at most.
    retry_after_s: int = 0
    # With `claimed`: the turn's proof, sent with every commit. A secret of the turn.
    claim: str = ""
    # With `claimed`: seconds until the turn ends by its age.
    turn_ends_in_s: int = 0
    # With `claimed`: the source to sync.
    source: KnowledgeSourceWorkerTurn | None = None
    # With `none`: up to 8 of the caller's sources that wait for a person.
    attention: list[KnowledgeSourceWorkerAttention] = Field(default_factory=list)
    # What this server serves of the worker protocol, one word each: a worker sends a field
    # only when its word is listed. `budget_reservations`: the turn ops answer and renew a
    # `budget`, and `knowledge.source.worker.renew` is served. `access_lists`: a put takes
    # `access` and stores it, and a mirrored source's turn is offered. `discoverability`:
    # a put's `access` takes `discoverability` and stores it. `contract_v2`: a turn may
    # name `qualify`, and the last commit's `qualification` is stored. `put_dates`: a put
    # takes `created_at` and `source_author` and stores them. `upstream_disabled`: a commit
    # takes that error code and `disabled_action`.
    server_features: list[str] = Field(default_factory=list, max_length=32)
    # With `claimed` and `budget_want_rps`: the turn's share of its source's upstream budget.
    budget: KnowledgeSourceWorkerBudget | None = _share()


class KnowledgeSourceWorkerCounts(BaseModel):
    """What a turn did so far, in documents."""

    model_config = _PRIVATE

    listed: int = Field(default=0, ge=0, description="Documents the listing returned.")
    uploaded: int = Field(default=0, ge=0, description="Documents written: new or changed.")
    unchanged: int = Field(default=0, ge=0, description="Documents already stored as listed.")
    too_large: int = Field(default=0, ge=0, description="Documents over the size a copy may have.")
    failed: int = Field(default=0, ge=0, description="Documents the worker could not read or send.")
    over_cap: int = Field(
        default=0, ge=0, description="Documents not imported: the source is at its limit."
    )
    over_cap_moved: int = Field(
        default=0,
        ge=0,
        description="Documents among `over_cap` that moved and hold a copy the limit left as "
        "it was made: at the id listed, when the limit kept out the id they moved to, or at "
        "the id they moved to, when the id listed holds none.",
    )
    over_budget: int = Field(
        default=0,
        ge=0,
        description="Documents not imported: the model gateway refused the embedding call "
        "for the namespace's identity.",
    )
    absent: int = Field(
        default=0,
        ge=0,
        description="Copies the turn's complete listing no longer names, all of them: the "
        "total its `absent` observations add up to over the turn's commits; 0 until the "
        "listing completed.",
    )
    access_missing: int = Field(
        default=0,
        ge=0,
        description="Documents not stored: a mirrored source's upload had no usable access list.",
    )
    withheld_n1: int = Field(
        default=0,
        ge=0,
        description="Documents the worker kept back: they carry an access list and the "
        "server stores none.",
    )
    fields_dropped: int = Field(
        default=0,
        ge=0,
        description="Fields the reader's field profile left out of the records it read.",
    )
    redactions_domain: int = Field(
        default=0,
        ge=0,
        description="Values the field profile replaced with an email address's domain.",
    )
    redactions_mask: int = Field(
        default=0, ge=0, description="Values the field profile replaced with `masked`."
    )
    redactions_drop: int = Field(
        default=0, ge=0, description="Values the field profile deleted from a kept field."
    )
    profile_refused: int = Field(
        default=0,
        ge=0,
        description="Documents not sent: their record does not have the shape the reader's "
        "field profile needs.",
    )


class KnowledgeSourceWorkerObservation(BaseModel):
    """One document the upstream no longer serves to the source's connection."""

    model_config = _PRIVATE

    document_id: str = Field(
        ...,
        min_length=1,
        max_length=MAX_ITEM_ID_BYTES,
        description="The host's id of the document, as it was uploaded.",
    )
    kind: Literal["gone", "absent", "denied"] = Field(
        ...,
        description="`gone`: the upstream said the id no longer exists; `denied`: it "
        "refused the document to the connection; `absent`: a listing did not return it.",
    )


REPORT_REASON_MAX = 64  # not a setting: the commit op's bound on a report's reason
REPORT_FIXTURE_MAX = 128  # not a setting: the commit op's bound on a fixture's name
REPORT_VERSION_MAX = 64  # not a setting: the commit op's bound on a report's API version
REPORT_CHECKS_MAX = 4  # not a setting: the checks a report carries beside its words
_REASON = r"^[a-z0-9_:.-]*$"


class KnowledgeSourceWorkerWordResult(ClosedModel):
    """One capability word as the conformance harness judged it."""

    model_config = _PRIVATE

    word: Word = Field(..., description="The capability word.")
    outcome: Literal["proven", "failed", "not_claimed"] = Field(
        ...,
        description="`proven`: its criterion held; `failed`: it did not; `not_claimed`: the "
        "spec does not claim the word.",
    )
    reason: str = Field(
        "",
        max_length=REPORT_REASON_MAX,
        pattern=_REASON,
        description="With `failed`: the rule the word broke, a code; '' otherwise.",
    )
    fixture: str = Field(
        "",
        max_length=REPORT_FIXTURE_MAX,
        pattern=r"^[A-Za-z0-9_./-]*$",
        description="The name of the fixtures directory the word was judged on; '' for none.",
    )


class KnowledgeSourceWorkerCheck(ClosedModel):
    """A check the report carries beside its words, which proves no word."""

    model_config = _PRIVATE

    name: Literal["mcp_conformance"] = Field(..., description="The check.")
    outcome: Literal["passed", "failed", "not_run"] = Field(..., description="Its outcome.")
    reason: str = Field(
        "",
        max_length=REPORT_REASON_MAX,
        pattern=_REASON,
        description="With `failed`: the rule it broke, a code; '' otherwise.",
    )


class KnowledgeSourceWorkerQualification(ClosedModel):
    """The conformance report of the spec a turn ran: every capability word once."""

    model_config = _PRIVATE

    spec_digest: str = Field(
        ..., pattern=r"^[0-9a-f]{64}$", description="The SHA-256 of the spec the report judged."
    )
    stage: Literal["offline", "live"] = Field(
        ...,
        description="`offline`: on the recorded fixtures alone; `live`: on them and then "
        "against the upstream.",
    )
    api_version: str = Field(
        "",
        max_length=REPORT_VERSION_MAX,
        pattern=r"^[A-Za-z0-9._:-]*$",
        description="The upstream API version the report ran against; '' when unknown.",
    )
    results: list[KnowledgeSourceWorkerWordResult] = Field(
        ...,
        min_length=1,
        max_length=len(WORDS),
        description=f"Each capability word once, {len(WORDS)} at most.",
    )
    checks: list[KnowledgeSourceWorkerCheck] = Field(
        default_factory=list,
        max_length=REPORT_CHECKS_MAX,
        description=f"Checks beside the words, at most {REPORT_CHECKS_MAX}.",
    )
    ran_at: AwareDatetime = Field(..., description="When the harness ran, with an offset.")

    @model_validator(mode="after")
    def _each_word_once(self) -> KnowledgeSourceWorkerQualification:
        if len({r.word for r in self.results}) != len(self.results):
            raise ValueError("results name each word once")
        return self


class KnowledgeSourceWorkerCommitInput(BaseModel):
    """Record a claimed turn's progress, and with `done` its outcome, which ends the
    turn. The claim must still be current: 409 CLAIM_LOST once the turn ran past its
    bound, the source's registration was rewritten, or for any caller but the source's
    worker subject, and nothing is written. A commit whose `seq` is not above the turn's
    last one changes nothing and answers `ok`, so a retry is safe. `observations` name
    documents the upstream no longer serves: the source's copy of each is retired before
    the checkpoint is stored. An `absent` one is accepted only in a `full` turn of a
    `listed` source, with `listing: complete`, no `error` and `counts.listed` above 0;
    anywhere else the whole commit is refused. When the turn's absent total
    (`counts.absent`, or the `absent` observations sent so far when that is larger) is
    over the deployment's `LOOM_KNOWLEDGE_SOURCE_ABSENT_SHARE_MAX` of a source of 20
    copies or more, the commit's `absent` observations retire nothing, the commit is
    recorded and the answer's `absent_held` is that total, until
    `knowledge.source.sync_now` with `accept_absent` accepts the loss for one turn.
    `error: access_revoked` retires every copy of the source."""

    model_config = _PRIVATE

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace of the claimed source.")
    name: str = Field(..., max_length=64, description="The claimed source's name.")
    claim: str = Field(..., max_length=256, description="The claim the turn was answered with.")
    seq: int = Field(..., ge=1, description="This commit's number in the turn, from 1, rising.")
    checkpoint: str = Field(
        "",
        max_length=MAX_CHECKPOINT_BYTES,
        description=f"The worker's cursor, at most {MAX_CHECKPOINT_BYTES} bytes; the next "
        "claim of this registration returns it.",
    )
    # What the turn did so far, in documents.
    counts: KnowledgeSourceWorkerCounts = Field(default_factory=KnowledgeSourceWorkerCounts)
    done: bool = Field(False, description="End the turn with this commit.")
    listing: Literal["complete", "partial"] = Field(
        "partial",
        description="With `done`: `complete` when the listing reached its end, `partial` "
        "when more is left for the next turn.",
    )
    error: str = Field(
        "",
        max_length=32,
        description="With `done`: why the turn failed, one of reconnect_required, "
        "tool_not_allowed, server_off, mapping_changed, rate_limited, upstream_unavailable, "
        "timeout, protocol, internal, access_revoked, upstream_disabled; '' when it did not.",
    )
    disabled_action: str = Field(
        "",
        max_length=200,
        description="With `error: upstream_disabled` (the upstream's admin turned its API "
        "off, so no turn is offered until a person asks for a sync): what an admin of the "
        "upstream does to turn it back on, as the reader's mapping names it; '' gives the "
        "default.",
    )
    observations: list[KnowledgeSourceWorkerObservation] = Field(
        default_factory=list,
        description="Documents the upstream no longer serves, at most the deployment's "
        "`LOOM_KNOWLEDGE_SOURCE_RETIRE_DOCUMENTS_PER_PASS` (40) a commit and never more "
        "than 500; one the source holds no copy of is ignored.",
        fail_fast=True,
    )
    absence_cut: bool = Field(
        False,
        description="With `done`, where an `absent` observation is accepted, from a turn "
        "that reported none: the turn's time cut its absence check, so a held retirement "
        "stays held; any other commit is refused.",
    )
    absence_checked: bool = Field(
        False,
        description="With `done`, where an `absent` observation is accepted: the turn's "
        "absence check ran to its end over a listing its reader read whole, so every copy "
        "the listing did not name was reported `absent`. Without it, as after a listing "
        "resumed from a checkpoint, the listing clears neither a held retirement nor "
        "`profile_changed`. Read on no other commit, nor with `absence_cut`.",
    )
    fields_digest: str | None = Field(
        None,
        pattern=r"^([0-9a-f]{64})?$",
        description="The digest of the field profile the turn's reader reads through, '' "
        "for a reader without one; a digest other than the one the source's last commit "
        "named marks it `profile_changed`. None, from a turn that bound no reader, changes "
        "nothing.",
    )
    reader_options: Annotated[dict[_ReaderKey, _ReaderOptionValue], _ReaderKeys] | None = Field(
        default=None,
        description="With `done`: the reader profile's options as the worker reads them, "
        "shown on the source; at most 16 keys of `[a-z][a-z0-9_]`, up to 40 characters, one "
        "level of nesting and 4,096 bytes as JSON; None keeps what the last turn sent.",
    )
    reader_stats: Annotated[dict[_ReaderKey, Annotated[int, Field(ge=0)]], _ReaderKeys] | None = (
        Field(
            default=None,
            description="With `done`: the reader's own counts for the turn, such as Markdown "
            "fallbacks and redirects followed or refused; None keeps the last turn's.",
        )
    )
    qualification: KnowledgeSourceWorkerQualification | None = Field(
        None,
        description="With `done`, on a turn whose claim named `qualify`: the conformance "
        "report of the spec the turn ran, stored when its `spec_digest` is the assigned "
        "profile's digest.",
    )
    budget_want_rps: float | None = _want_rps()
    rate_limit_answers: list[KnowledgeSourceWorkerRateLimitAnswer] = _rate_limit_answers()


class KnowledgeSourceWorkerCommitOutput(BaseModel):
    # `ok`: recorded, or already recorded by an earlier commit of the turn.
    status: str
    # After `done`: seconds until the source's next turn is due; 0 otherwise.
    next_due_s: int = 0
    # The registration's id.
    source_id: str = ""
    # Copies this commit retired: the accepted observations the source held a copy of,
    # and with `access_revoked` the copies retired before the answer.
    retired: int = 0
    # The turn's absent total while its `absent` observations are held, over the share
    # of the source's copies one turn may retire: none of them was retired, and the
    # turn sends no further one. 0 when none is held.
    absent_held: int = 0
    # For a commit that carried `qualification`: `stored`; `other_digest` when the report
    # judged another spec than the assigned one, which is not stored; `not_last_commit`
    # for a commit without `done`. '' for a commit without one.
    qualification: Literal["", "stored", "other_digest", "not_last_commit"] = ""
    # With `budget_want_rps`, unless the commit ended the turn: the turn's renewed share;
    # a resend under the same idempotency key answers it again when the budget may no
    # longer hold it, so a worker takes no share from a resend's answer.
    budget: KnowledgeSourceWorkerBudget | None = _share()


class KnowledgeSourceWorkerStoredInput(BaseModel):
    """Read one page of what a claimed source holds: for each copy the host's document
    id, the revision it was uploaded at, its stored hash and whether it is searchable.
    With `document_ids` the pages hold the source's copies of those documents and no
    other: a document the source holds no copy of is left out. No document text is
    answered. The claim must be current: 409 CLAIM_LOST otherwise, and for any caller
    but the source's worker subject."""

    model_config = _PRIVATE

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace of the claimed source.")
    name: str = Field(..., max_length=64, description="The claimed source's name.")
    claim: str = Field(..., max_length=256, description="The claim the turn was answered with.")
    after: str = Field(
        "", max_length=64, description="The `next` of the page before; '' for the first page."
    )
    limit: int = Field(
        STORED_PAGE_MAX,
        ge=1,
        le=STORED_PAGE_MAX,
        description=f"Copies a page holds at most, 1-{STORED_PAGE_MAX}; a page also stops "
        "at 1,000,000 bytes.",
    )
    document_ids: list[
        Annotated[str, StringConstraints(min_length=1, max_length=MAX_ITEM_ID_BYTES)]
    ] = Field(
        default_factory=list,
        max_length=STORED_PAGE_MAX,
        description=f"The host's ids of the documents to answer the copies of, at most "
        f"{STORED_PAGE_MAX}; empty for every copy of the source.",
    )
    budget_want_rps: float | None = _want_rps()


class KnowledgeSourceWorkerStoredItem(BaseModel):
    # The host's id of the document, as it was uploaded.
    document_id: str
    # The revision the copy was uploaded at.
    revision: str
    # The stored document's hash, computed by the server; opaque to the worker.
    content_sha256: str
    # Whether the copy's chunks are live: one that is not is uploaded again.
    searchable: bool
    # When the copy's access list was read upstream, ISO 8601; '' for a copy stored
    # without one.
    access_checked_at: str = ""


class KnowledgeSourceWorkerStoredOutput(BaseModel):
    items: list[KnowledgeSourceWorkerStoredItem] = Field(default_factory=list)
    # The `after` of the next page; '' when this page ends the source.
    next: str = ""
    # With `budget_want_rps`: the turn's renewed share; a resend under the same
    # idempotency key answers it again when the budget may no longer hold it, so a worker
    # takes no share from a resend's answer.
    budget: KnowledgeSourceWorkerBudget | None = _share()


class KnowledgeSourceWorkerPutInput(BaseModel):
    """Upload one document of a claimed source: its text becomes the source's copy of
    `document_id`, an imported document every reader of the namespace can search. The
    claim must be current: 409 CLAIM_LOST otherwise, and for any caller but the source's
    worker subject. `status` says what happened: `stored`; `unchanged` (the stored copy
    is searchable and has this title and text: at this revision, compared with spacing,
    line breaks and compatibility characters folded, nothing is written; at another one,
    compared character for character and with the same tags, its document row alone,
    naming this revision); `too_large` (the text is over 4,000,000 bytes); `over_cap` (a
    new document, and the source is at its `max_documents`); `over_budget` (the model
    gateway refused the embedding call for the namespace's identity). Only `stored`
    embeds the text and writes chunks. 409 SOURCE_ADDRESS_TAKEN when a
    document another writer made is at the copy's address. The copy carries the three
    tags that mark it as its source's (`source-kind:design_doc`, `source:<name>`,
    `source-id:<id>`) and after them the upload's `tags`. On a mirrored source (the
    claim's `access`) the copy is stored in the namespace's mirror, read by the readers
    `access` admits, and a document without `access`, or with one this server cannot
    store, is not stored and answers `access_missing` with its `reason`; at the same
    revision, text and tags, a changed list, or one older than half the turn's
    `permission_lag_bound_s`, rewrites the document row alone and answers `unchanged`. On
    a namespace source `access` is refused as invalid input."""

    model_config = _PRIVATE

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace of the claimed source.")
    name: str = Field(..., max_length=64, description="The claimed source's name.")
    claim: str = Field(..., max_length=256, description="The claim the turn was answered with.")
    document_id: str = Field(
        ...,
        min_length=1,
        max_length=MAX_ITEM_ID_BYTES,
        description=f"The host's id of the document, at most {MAX_ITEM_ID_BYTES} bytes.",
    )
    revision: str = Field(
        ...,
        max_length=MAX_ITEM_ID_BYTES,
        description=f"The host's revision of the document, at most {MAX_ITEM_ID_BYTES} bytes.",
    )
    text_sha256: str = Field(
        ...,
        pattern=r"^[0-9a-f]{64}$",
        description="The SHA-256 of the document's text as UTF-8, lower-case hex.",
    )
    title: str = Field(
        ...,
        max_length=4096,
        description=f"The document's title; stored without control characters, cut at "
        f"{MAX_TITLE_CHARS} characters.",
    )
    source_link: str = Field(
        "",
        max_length=2048,
        description="An https link to the document at the host, with no user name; '' for none.",
    )
    mime_type: str = Field(
        ...,
        pattern=r"^text/(plain|markdown)$",
        description="What the text is: text/plain or text/markdown.",
    )
    modified_at: str = Field(
        "",
        max_length=MAX_DATE_CHARS,
        description="When the host last changed the document, ISO 8601 with an offset; "
        "'' for unknown, and not stored when before 1970 or from 2100 on.",
    )
    created_at: str = Field(
        "",
        max_length=MAX_DATE_CHARS,
        description="When the host created the document, ISO 8601 with an offset; '' for "
        "unknown, and not stored at the epoch instant, before 1970 or from 2100 on.",
    )
    source_author: str = Field(
        "",
        max_length=512,
        description="Who created the document at the host, as a display name; stored on one "
        f"line cut at {MAX_AUTHOR_CHARS} characters, and not stored when it holds an email "
        "address.",
    )
    tags: list[Annotated[str, StringConstraints(min_length=1, max_length=MAX_TAG_CHARS)]] = Field(
        default_factory=list,
        max_length=MAX_TAGS,
        description=f"The reader's tags, at most {MAX_TAGS} of 1-{MAX_TAG_CHARS} characters "
        "each; one that starts with `source:`, `source-id:` or `source-kind:` is refused as "
        "invalid input.",
    )
    payload: str = Field(
        ...,
        max_length=MAX_PAYLOAD_CHARS,
        description="The document's text (`identity`), or base64 of one gzip member of it "
        f"(`gzip`), at most {MAX_PAYLOAD_CHARS:,} characters; a longer payload is refused as "
        "invalid input.",
    )
    payload_encoding: Literal["identity", "gzip"] = Field(
        "identity", description="How `payload` carries the text."
    )
    access: AccessListIn | None = Field(
        None,
        description="Who may read the document, as the upstream listed it: required on a "
        "mirrored source, refused on a namespace source.",
    )
    budget_want_rps: float | None = _want_rps()
    rate_limit_answers: list[KnowledgeSourceWorkerRateLimitAnswer] = _rate_limit_answers()


class KnowledgeSourceWorkerPutOutput(BaseModel):
    # `stored`, `unchanged`, `too_large`, `over_cap`, `over_budget` or `access_missing`.
    status: str
    # With `stored` and `unchanged`: the copy's address in the namespace, or in its mirror.
    source_uri: str = ""
    # With `access_missing`: `absent`, `too_many_entries` or `checked_at`. Left out of
    # every other answer, so a worker that sends no list reads the answer it read before.
    reason: str = Field(default="", exclude_if=lambda reason: not reason)
    # With `budget_want_rps`: the turn's renewed share.
    budget: KnowledgeSourceWorkerBudget | None = _share()


class KnowledgeSourceWorkerRenewInput(BaseModel):
    """Renew a claimed turn's share of its source's upstream budget, and report the
    rate-limit answers the turn met since its last exchange. A worker calls it when its
    share is due for renewal and no other exchange is: it writes no turn state and holds
    no lock of the namespace. The claim must be current: 409 CLAIM_LOST otherwise, and for
    any caller but the source's worker subject."""

    model_config = _PRIVATE

    org: str = Field(..., description="The org.")
    namespace: str = Field(..., description="The namespace of the claimed source.")
    name: str = Field(..., max_length=64, description="The claimed source's name.")
    claim: str = Field(..., max_length=256, description="The claim the turn was answered with.")
    budget_want_rps: float = Field(
        ...,
        gt=0,
        le=WANT_RPS_MAX,
        description="The reader steps a second the turn could use; the answer's `budget` "
        "is the share it may spend.",
    )
    rate_limit_answers: list[KnowledgeSourceWorkerRateLimitAnswer] = _rate_limit_answers()


class KnowledgeSourceWorkerRenewOutput(BaseModel):
    # The registration's id.
    source_id: str
    # The turn's renewed share.
    budget: KnowledgeSourceWorkerBudget
