"""Wire models for `knowledge.inspect`: what a namespace's documents are, which of their
versions ClickHouse reads as live, and what was extracted from them, read from what is
stored."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.code.domain.index.remote import RepoReference
from server.core.content_tag import CONTENT
from server.identity.api.models_findings import FindingContract, ReportCoverage
from server.knowledge.api.models_anchors import (
    AnchorOut,
    CheckStateOut,
    DerivedFromOut,
    DerivedIntoOut,
    MarkOut,
)
from server.knowledge.domain.check_rules import (
    CHECK_TEXTS_BYTES_MAX,
    CHECK_TEXTS_MAX,
    DOCUMENT_BUDGET_BYTES,
    REPO_PATH_CHARS_MAX,
    SECTION_BUDGET_BYTES,
)
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

InspectSeverity = Literal["info", "warning"]
# not a setting: the wire bound of `decisions_of`, the addresses one removal preview reads
DECISIONS_OF_MAX = 50
# Why an ingestion job's last attempt failed, from its error_code (and, for an outage, the
# class of its message; the message itself is not returned):
# extractor_unavailable: no extractor took the format, or the one routed to it is
#   unreachable, slow past its timeout or failing (failed, or pending to retry), or
#   answered an artifact that breaks the contract (`invalid_artifact`); for audio and
#   video, no transcriber is routed (`no_extractor`), the remote one has no price
#   (`stt_unpriced`), or the job waits for one that cannot be reached;
# missing_access: the stored original could not be read (`original_gone`), or the
#   extractor refused the server's credential (401, 403, 407);
# bad_content: the extractor rejected the file, or the server refused what it made of it
#   (an incomplete extraction without allow_partial, no text, too many chunks, a row
#   Postgres cannot store);
# retrying: an open job whose last attempt hit another outage (a store or embedder), a
#   retried job a worker is running again, a published transcript's job waiting out a
#   store outage to write its turn map (`turn_map_retrying`, its document served), or an
#   audio or video job's other wait (its error_code names it: the quota, the spend share,
#   a busy transcriber, an unread opt-out list);
#   retries_exhausted: failed after such an outage used up knowledge_ingest_max_attempts,
#   or after runs cut off before they finished;
# revision_conflict: a later write of the source landed first; cancelled (a pending job
#   with a cancel requested is cancelled already, unless it is a published transcript's
#   waiting to write its turn map); internal: a server defect; "" when it did not fail.
FailureClass = Literal[
    "",
    "extractor_unavailable",
    "missing_access",
    "bad_content",
    "retrying",
    "retries_exhausted",
    "revision_conflict",
    "cancelled",
    "internal",
]


class CheckTextIn(BaseModel):
    """One Markdown file of a checkout, checked as the repository mirror would store it."""

    # The repository the file belongs to: its code namespace, owner/name, host/owner/name,
    # remote URL or id.
    repo: RepoReference = Field(min_length=1, max_length=256)
    # The file's path from the repository root, written with /.
    repo_path: str = Field(min_length=1, max_length=REPO_PATH_CHARS_MAX)
    # The file's text as the checkout holds it; the texts of one call hold at most 1 MiB.
    content: str = Field(max_length=CHECK_TEXTS_BYTES_MAX)


class KnowledgeInspectInput(ReplyChars, PerItemInput):
    """Report a namespace's documents, read-only.

    Counts by format, source and revision; the newest live documents with their live chunks,
    the decisions recorded from them, what the extractor kept and their knowledge.ingest
    jobs; the namespace's jobs, among them sources with a job and no live document (a first
    ingest, or one after a delete, queued or failed); findings on the chunks, the jobs and
    the extractions; the document check's findings on anchors, links, built-from sources,
    near-duplicate sections and size budgets, each naming its documents and sections; and
    the namespace audit's findings on memories shaped like documents. It reads what is
    stored and parses only the texts `check_texts` sends. A section that cannot be read is
    named in `skipped` and its fields are null or empty.
    """

    org: str
    namespace: str
    # Newest live documents listed with their chunks and decisions, and the most sample URIs
    # per finding, 0 to 100 (default 20).
    sample_limit: int = Field(default=20, ge=0, le=100)
    # Report this one document, live or deleted, with its `revisions` and the document
    # check's findings over it; every other section, the chunk checks among them, is left
    # unread and named in `skipped`. Empty = the namespace's report.
    source_uri: str = Field(default="", max_length=2048)

    # Document check

    # Report this one document-check code alone (anchor_broken, anchor_invalid,
    # document_link_broken, derived_from_gone, anchor_precision_low,
    # near_duplicate_sections, document_over_budget, section_over_budget), its places
    # paged from `sample_cursor`; with `source_uri`, over that one document.
    # near_duplicate_sections alone or with source_uri compares up to 20,000 sections, the
    # full report 5,000.
    finding: str = Field(default="", max_length=64)
    # Where the places of `finding` resume: a finding's `next_sample_cursor`. The finding's
    # count then covers the places from there on.
    sample_cursor: str | None = Field(default=None, max_length=4096)
    # document_over_budget: a document written as text or a repository's document larger
    # than this, in UTF-8 bytes, is reported; 1,024 to 16,777,216 (default 32,768).
    document_budget_bytes: int = Field(default=DOCUMENT_BUDGET_BYTES, ge=1024, le=16_777_216)
    # section_over_budget: a section of such a document larger than this, in UTF-8 bytes,
    # is reported; 256 to 4,194,304 (default 8,192).
    section_budget_bytes: int = Field(default=SECTION_BUDGET_BYTES, ge=256, le=4_194_304)
    # Check these Markdown files of a checkout as the repository mirror would parse them,
    # against the trunk code index, storing nothing: at most 50, 1 MiB of text in all. The
    # answer holds `check_results` and no other section; send it without source_uri,
    # finding and sample_cursor.
    check_texts: list[CheckTextIn] = Field(default_factory=list, max_length=CHECK_TEXTS_MAX)
    # Answer, for up to 50 addresses of the namespace, what removing each would do to the
    # decisions mined from it (`removal_effects`); every other section is skipped. Empty
    # (the default) = the namespace's report. Does not combine with `source_uri`.
    decisions_of: list[str] = Field(default_factory=list, max_length=DECISIONS_OF_MAX)


class RemovalEffect(BaseModel):
    """What removing one document would do to the decisions mined from it."""

    source_uri: str
    # Decisions mined from it that a removal would retire or delete: no person stood behind
    # them, and no other live document supports them.
    decisions_unfrozen: int
    # Decisions mined from it that would stay, read as "source gone": pinned, attested,
    # edited by a person, with a recorded outcome, or restored by a person.
    decisions_frozen: int


class CascadeCounts(BaseModel):
    """Decisions of the namespace the cascade handled after their documents were removed."""

    retired: int = 0
    deleted: int = 0
    kept: int = 0


class DocumentCount(BaseModel):
    # The value counted: the row's format (knowledge.ingest sets it), else the format a
    # source sync converted it from, else its content type or file extension; or a
    # source_uri scheme. "(none)" when the document names none.
    name: str
    # Live documents with that value.
    live: int
    # Deleted documents (knowledge.delete) with that value.
    deleted: int


class DocumentTotals(BaseModel):
    """The namespace's documents, one row each (its current version)."""

    # Live documents; null when the read failed.
    live: int | None = None
    # Deleted documents, whose row is kept with `superseded_at` set; null when the read
    # failed.
    deleted: int | None = None
    # The newest `ingested_at` among live documents.
    newest_ingested_at: datetime | None = None
    # By the format the row records (knowledge.ingest sets it), else the format a source
    # sync converted it from (transcript, markdown, slides, or the extractor's pdf,
    # pptx or docx), else the stored content type, else the file extension of the
    # original filename or the source_uri, most live first.
    by_format: list[DocumentCount] = Field(default_factory=list)
    # By the source_uri's scheme (`https`, `gdrive`, ...), most live first.
    by_source_scheme: list[DocumentCount] = Field(default_factory=list)
    # Published revisions before each document's current one, from the row's `revision`
    # (1, 2, ...); null when the read failed.
    earlier_revisions: int | None = None
    # Documents whose row no write numbered (`revision` 0), whose earlier revisions are
    # not counted; null when the read failed.
    unnumbered: int | None = None
    # Chunk versions retired, once per document and version: the revisions a later write
    # or a delete replaced, and every knowledge.ingest attempt that inserted chunks and
    # never published (failed, cancelled, or beaten by a later write), which no revision
    # numbers. Null when the read failed.
    retired_versions: int | None = None


class ChunkModelCount(BaseModel):
    # The embedding model the chunks were written under.
    model: str
    # Live chunks under that model.
    live: int
    # Those that carry a vector.
    embedded: int


class ChunkTotals(BaseModel):
    """The namespace's live chunks (of live versions)."""

    # The embedding model this server embeds queries with; knowledge.search reads only
    # the chunks written under it. Empty when the embedder could not be built.
    embedder_model: str = ""
    # Live chunks under any model; null when the read failed.
    live: int | None = None
    # Live chunks under `embedder_model` that carry a vector: what search reads (under the
    # Postgres authority it serves the current version's alone, a document written before
    # heads excepted).
    searchable: int | None = None
    # Live chunks with no vector, under any model.
    unembedded: int | None = None
    # Live chunks per embedding model, most first.
    by_model: list[ChunkModelCount] = Field(default_factory=list)


# complete: a check found the postings of every chunk stored, and a search ranks the
# namespace from them; filling: the postings fill is writing them, or its last check wrote
# some; none: no check of the namespace has ended. A search ranks a namespace that is
# filling or none from chunk text.
PostingsStateName = Literal["none", "filling", "complete"]


class PostingsState(BaseModel):
    """The state of a namespace's postings, each chunk's stored term counts.

    The worker that completes and checks them records it. Lexical search ranks a
    namespace from its postings when the state is `complete` and `chunk_rows` is not
    below `rankable_chunks`, and from chunk text otherwise: the scores are the same
    either way and the cost is not. A search at a past time ranks from chunk text. The
    block is read at each call, where a search keeps the state for 30 s and the two
    counts for as long as its corpus statistics, so it can follow this block by that
    long."""

    state: PostingsStateName = "none"
    # Chunk rows of the postings, one a chunk whose postings are stored, of versions
    # that are not retired: the count a search compares with `rankable_chunks`. It can
    # exceed it by the postings of chunks that are gone or no longer ranked.
    chunk_rows: int = 0
    # Live chunks under the server's embedding model that have text and carry a vector:
    # the chunks lexical search ranks.
    rankable_chunks: int = 0
    # When the last check of the namespace's chunks against its postings ended; null
    # before the first, and while a sweep under way or a reset has replaced the row
    # that held its counts.
    checked_at: datetime | None = None
    # Chunks whose postings that check had to write.
    filled_by_last_check: int = 0
    # Document versions that check found with postings and no chunk, at most 500; a later
    # read that still finds them removes their postings.
    orphans_found_by_last_check: int = 0
    # When a reset was asked for whose delete of the postings is still to come; null with
    # none. The worker deletes the namespace's postings and writes them again.
    reset_requested_at: datetime | None = None


class DocumentChunks(BaseModel):
    """One document's live chunks."""

    # Live chunks under any model.
    live: int
    # Those under the server's embedding model that carry a vector.
    searchable: int
    # Those with no vector.
    unembedded: int
    # Those under another embedding model, which search does not read.
    other_model: int
    # Distinct document versions among the live chunks under the server's model; more
    # than one means ClickHouse reads two versions of the document as live: search serves
    # both under the ClickHouse authority, the current one alone under the Postgres one
    # (a document written before heads excepted).
    versions: int
    # Characters per live chunk: smallest, median, largest.
    min_chars: int
    median_chars: int
    max_chars: int
    # The embedding models the live chunks were written under.
    models: list[str] = Field(default_factory=list)


class DecisionStage(BaseModel):
    """The decision rows of one stage."""

    # Decision rows at this stage.
    total: int
    # A person's confirmation at the current content (a correction they confirmed
    # included). For a proposed row that is the proposal, not a choice.
    confirmed: int
    # Pinned, with no person's confirmation.
    pinned: int = 0
    # The rest: confirmed + pinned + unconfirmed = total.
    unconfirmed: int
    # Of the unconfirmed, those a service account checked.
    process_checked: int = 0
    # Tagged `source-changed`: the document no longer says what the row says.
    source_changed: int
    # With a recorded outcome (decision.outcome).
    outcome_known: int


class DocumentDecisions(BaseModel):
    """Decision rows citing one document, or every document, by stage.

    Live decision rows in this namespace whose `source_resource_id` cites a section of
    one document, or of any document of the namespace."""

    # Recorded as chosen (the default stage).
    decided: DecisionStage
    # Recorded as put forward and not yet chosen or built (tagged `decision:proposed`).
    proposed: DecisionStage


class DocumentRevision(BaseModel):
    """One ingestion of a document: the chunks one write published."""

    # The ingestion's stamp; `knowledge.get` reads the document as of its time.
    doc_version: int
    # The document revision its chunks record; 0 for chunks written before they
    # recorded one.
    revision: int
    # The stamp as a time.
    recorded_at: datetime
    # When a later write or a delete retired it; null while it is live.
    retired_at: datetime | None = None
    # Its chunks under the embedding model it was written with.
    passages: int
    # What the revision's write changes and why, as sent, and the person who published
    # it from an agent's draft ('' for a direct write): the live revision's, and an
    # earlier one's while its published draft is kept (30 days).
    change_note: Annotated[str, CONTENT] = ""
    published_by: str = ""


class InspectDocument(BaseModel):
    """One live document, or with `source_uri` the one asked for, live or deleted."""

    source_uri: str
    title: str
    # The format the row records, else the format a source sync converted it from, else
    # the stored content type, else the file extension; "(none)" when none is known.
    format: str
    # The source_uri's scheme; "(none)" when it has none.
    source_scheme: str
    # The document row's version (knowledge.get serves it); a metadata edit raises it
    # without new chunks.
    version: int
    # Its published revision (1, 2, ...; 0 on a row no write numbered).
    revision: int
    # The knowledge.ingest job that published it; empty for a text write
    # (knowledge.add, upsert). Re-cut an ingested document with knowledge.ingest: a text
    # write turns it into a text document.
    ingestion_id: str = ""
    ingested_at: datetime
    # Chunk versions of this document that were retired, failed or cancelled ingest
    # attempts included; null when the read failed.
    retired_versions: int | None = None
    # Its live chunks; null when the read failed.
    chunks: DocumentChunks | None = None
    # The decision rows citing it; null when the read failed or was not made.
    decisions: DocumentDecisions | None = None
    # What the extractor kept of the live revision; null for a text write (knowledge.add,
    # upsert, a source sync), which no extractor read.
    extraction: ExtractionCoverage | None = None
    # The knowledge.ingest jobs of its source_uri, among them a newer one still open or one
    # that failed while this revision stayed live; null when there is none or the read
    # failed (`skipped` says which).
    jobs: SourceJobs | None = None
    # Its ingestions, newest first, at most 50; an ingestion an erasure reached is left
    # out. Null when the read failed (`skipped` says why) and for a mirrored copy.
    revisions: list[DocumentRevision] | None = None
    # On a report of one document (`source_uri`): when it was deleted; null while it is
    # live.
    deleted_at: datetime | None = None
    # On a report of one document (`source_uri`): every episode of its stale marks, open
    # and closed, newest first, each closed one with `closed` (when, how, by whom, through
    # which client); null on a report of a namespace or when the read failed (`skipped`
    # says why).
    stale_history: list[MarkOut] | None = None
    # True when the document has more episodes than `stale_history` lists.
    stale_history_more: bool = False
    # The documents it was built from, each with its state now, as you may know of them;
    # null when the read failed (`skipped` says why).
    derived_from: list[DerivedFromOut] | None = None
    # The live documents built from it that you can read, by address, at most 100; null
    # when the read failed. Those you cannot read are not counted.
    derived_into: list[DerivedIntoOut] | None = None
    # True when more documents you can read were built from it than `derived_into` lists.
    derived_into_more: bool = False

    # Living documents

    # Its anchors, with the code details of a repository you cannot read left out, and its
    # open marks. Null when the read failed (`skipped` says why) and for a deleted document.
    anchors: list[AnchorOut] | None = None
    marks: list[MarkOut] | None = None


class IngestJob(BaseModel):
    """One knowledge.ingest job, as knowledge.ingest_status reads it, without its message."""

    # Pass it to knowledge.ingest_status or knowledge.ingest_cancel.
    ingestion_id: str
    # pending, processing, ready, partial, failed or cancelled; a pending job with a cancel
    # requested reads cancelled, the state knowledge.ingest_status answers for it.
    state: str
    # parse, embed or publish: where a processing job is or last ran; empty once published.
    stage: str
    # Runs started, counted against knowledge_ingest_max_attempts.
    attempts: int
    # The job's error_code ("" when its last attempt did not fail; `retrying` on a pending
    # job an outage put back).
    error_code: str
    failure_class: FailureClass
    # When knowledge.ingest queued it.
    queued_at: datetime
    # Its row's last change, as knowledge.ingest_status serves it; a cancel of a pending job
    # is a row of its own and does not change it.
    updated_at: datetime
    # When it ended (ready, partial, failed or cancelled): its row's last change, which for
    # a pending job cancelled is before the cancel; null while open.
    ended_at: datetime | None = None
    # When a pending job's next attempt is due; null once it is not pending.
    next_attempt_at: datetime | None = None
    # Processing, and no worker has updated it within its lease: the worker stopped, and a
    # later pass runs it again from its first stage.
    stalled: bool = False


class SourceJobs(BaseModel):
    """The knowledge.ingest jobs of one source_uri the job rows still hold (30 days)."""

    source_uri: str
    # Jobs of the source.
    jobs: int
    # Of those, pending or processing.
    open_jobs: int
    # The oldest open job, the one a worker runs next or is running ("" when none is
    # open): pass it to knowledge.ingest_status or knowledge.ingest_cancel.
    open_ingestion_id: str = ""
    # The newest job of the source.
    latest: IngestJob
    # The open job when one is (the source waits on it), else the newest: the job the
    # findings judge, unless `replaced`.
    current: IngestJob
    # No job is open and the source's document row was written or deleted after the newest
    # ended (a text write or a delete, which write no job row): that job's outcome no longer
    # says what search serves, and no finding counts the source. A metadata edit without
    # reindex keeps the row's ingested_at and replaces nothing; a reindex rewrites the
    # document and counts as a write.
    replaced: bool = False


class ExtractionCoverage(BaseModel):
    """What the extractor reported for a published revision, from its artifact's coverage."""

    # What the format is made of: lines, statements, keys, chars, pages, ...
    unit: str
    # Units in the source, and units extracted.
    total: int
    extracted: int
    # Units the parser could not extract.
    failed: int
    # Capabilities the artifact cannot serve for this source (sql_structure, exact_keys,
    # section_path, ...).
    lost: list[str] = Field(default_factory=list)
    # Every unit extracted, none failed and nothing lost.
    complete: bool


class DecisionTotals(BaseModel):
    """Decision rows that cite the namespace's documents."""

    # Which rows are counted, in one sentence.
    definition: str
    # The exact field, citation format, command, op and tag the definition names in words.
    refs: list[str] = Field(default_factory=list)
    # Across every document of the namespace; null when the read failed or was not made.
    all_documents: DocumentDecisions | None = None


class FindingSection(BaseModel):
    """One place a finding names: a document and a section of it."""

    source_uri: str
    # The section's address: its heading text when no other heading has it, else its
    # heading path joined with " > ", with " [n]" for the n-th of duplicate siblings;
    # "(preamble)" for the text above the first heading; "" for the whole document.
    section: Annotated[str, CONTENT]
    # What is wrong there, in one line: the anchor as declared and its state, the warning,
    # the link as written, or the source's state.
    detail: Annotated[str, CONTENT] = ""
    # The link's 1-based line in the stored text; 0 when the finding has none.
    line: int = 0
    # near_duplicate_sections: the group of near-identical sections the place is in,
    # numbered from 1 in the report; 0 for other findings.
    group: int = 0
    # near_duplicate_sections: true when the group's text is in 5 or more documents,
    # shared boilerplate the finding lists once and does not count.
    boilerplate: bool = False


class LowPrecision(BaseModel):
    """One repository and kind whose marks were mostly confirmed rather than fixed."""

    # The repository id the documents declare.
    repo: str
    dimension: Literal["channel", "change_kind"]
    # frontmatter, inline or automatic; signature or body.
    value: str
    # Closes by a text or anchor change over closes by those and by a confirm, 0 to 1.
    precision: float
    # The closes counted (by a text or anchor change, and by a confirm) in the window.
    closed: int
    remedy: str


class DocumentFinding(FindingContract):
    """A finding on the namespace's documents and chunks.

    `kind` is `system_state` for the server's own state (chunks missing, unembedded, or
    under another model, postings a search does not rank from), `contract_violation` for a
    declared anchor, link or source that resolves to nothing, and `usage_heuristic` for a
    pattern in how the documents were written or marked."""

    code: str
    severity: InspectSeverity
    # Live documents that match; for `lexical_ranks_from_text`, the namespace's rankable
    # chunks, which is its population too.
    count: int
    # count / population (live documents).
    share: float = Field(ge=0.0, le=1.0)
    # The source_uri of documents that match, at most `sample_limit`.
    samples: list[str] = Field(default_factory=list)
    # Of `count`, the documents knowledge.ingest published, whose remedy is
    # knowledge.ingest, and their source_uri (at most `sample_limit`).
    ingested: int = 0
    ingested_samples: Annotated[list[str], CONTENT] = Field(default_factory=list)
    detail: Annotated[str, CONTENT]
    remedy: str
    # Each exact name the text above says in words (an op, setting, command, code or field).
    refs: list[str] = Field(default_factory=list)
    # A document-check finding: each place it names, at most `sample_limit`, in the rule's
    # order (`samples` holds their documents).
    sections: list[FindingSection] = Field(default_factory=list)
    # Pass it as `sample_cursor` with `finding: <code>` for the next places; null when the
    # places listed are all of them, when `sample_limit` is 0, or when the last one's
    # document address is too long for a cursor (`skipped` says so).
    next_sample_cursor: str | None = None
    # anchor_precision_low: each repository and kind below one half, with its remedy.
    repositories: list[LowPrecision] = Field(default_factory=list)


class IngestFinding(FindingContract):
    """A finding on the namespace's knowledge.ingest jobs or on what its extractions kept.

    `kind` is `system_state` for the deployment's state (a backlog, an extractor that is
    not there, access it lacks, a job that failed on the server's side); a file the
    extractor rejected is a `contract_violation` and a published revision that lost
    structure a `usage_heuristic`."""

    code: str
    severity: InspectSeverity
    # Sources (source_uri) that match.
    count: int
    # count / population: sources with a job for the job findings, live documents with an
    # extraction for `extraction_incomplete`.
    share: float = Field(ge=0.0, le=1.0)
    # The source_uri of sources that match, at most `sample_limit`.
    samples: list[str] = Field(default_factory=list)
    # The job each sample names, in the same order (the open one, else the newest): pass
    # it to knowledge.ingest_status. Empty for `extraction_incomplete`.
    ingestion_ids: list[str] = Field(default_factory=list)
    # Of `count`, sources with a job and no live document (a first ingest, or one after a
    # delete, queued or failed).
    without_document: int = 0
    detail: Annotated[str, CONTENT]
    remedy: str
    # Each exact name the text above says in words (an op, setting, command, code or field).
    refs: list[str] = Field(default_factory=list)


class IngestionTotals(BaseModel):
    """The namespace's knowledge.ingest jobs the job rows still hold (30 days)."""

    # Sources with a job; null when the read failed.
    sources: int | None = None
    # Of those, sources with no live document, not counting ones `replaced`.
    without_document: int | None = None
    # Sources whose document row was written or deleted after their newest job ended, none
    # open: no finding counts them.
    replaced: int | None = None
    # Jobs by state, over every job.
    pending: int | None = None
    processing: int | None = None
    # Processing jobs no worker has updated within their lease.
    stalled: int | None = None
    ready: int | None = None
    partial: int | None = None
    failed: int | None = None
    cancelled: int | None = None
    # When the oldest open job was queued; null when none is open.
    oldest_open_queued_at: datetime | None = None
    # This server's settings: the ingest worker runs (LOOM_KNOWLEDGE_INGEST_ENABLED), and a
    # document extractor is configured (LOOM_DOCUMENT_EXTRACTOR_URL, or a document format's
    # route in LOOM_DOCUMENT_EXTRACTORS_JSON; a transcriber's `audio` or `video` route does
    # not count). Another replica may be set otherwise; the jobs say what happened.
    worker_enabled: bool
    # Null when the extractor settings could not be read (`skipped` says why).
    extractor_configured: bool | None = None
    # Sources with no live document and not `replaced`, newest job first, at most
    # `sample_limit`.
    without_document_listed: list[SourceJobs] = Field(default_factory=list)


class ExtractionTotals(BaseModel):
    """What the extractor kept of the live documents knowledge.ingest published."""

    # Live documents with an extraction's coverage; null when the read failed.
    documents: int | None = None
    # Of those, the ones not complete.
    incomplete: int | None = None
    # Per capability `coverage.lost` names, the live documents that lost it, most first.
    lost: list[DocumentCount] = Field(default_factory=list)


class HiddenReasonCount(BaseModel):
    """The live documents holding a passage their original hid for one reason."""

    reason: str
    # What a read prints beside such a passage.
    label: str
    # Whether default reads leave such a passage out: false for a hidden slide or sheet,
    # which is served, labelled.
    excluded: bool
    documents: int
    # The source_uri of documents holding one, at most `sample_limit`.
    samples: list[str] = Field(default_factory=list)


class HiddenTextTotals(BaseModel):
    """Hidden text in the namespace's live documents. Only DOCX, HTML and PDF files Loom
    extracted are checked; text written to Loom and mirrored Markdown are not. Each count
    is null when its read failed."""

    # Live documents of a checked format.
    checkable: int | None = None
    # Live documents holding a passage their original hid (a detected reason).
    holding: int | None = None
    # Of a checked format, and their latest extraction did not check:
    # `loom docs recheck-hidden` checks them.
    not_checked: int | None = None
    # Of those, the ones without a stored original, which a recheck cannot help.
    not_checked_no_original: int | None = None
    # Holding a hidden passage that arrived since a person chose which ones agents read.
    new_since_review: int | None = None
    by_reason: list[HiddenReasonCount] = Field(default_factory=list)
    # The source_uri of not-checked documents, and of those without an original, at most
    # `sample_limit` each.
    not_checked_listed: list[str] = Field(default_factory=list)
    no_original_listed: list[str] = Field(default_factory=list)
    # The configured extractor routes that do not detect hidden text, as
    # "<setting> (<formats>)"; empty when every route does or none was read yet.
    extractors_without: list[str] = Field(default_factory=list)


class MemoryFindingRef(BaseModel):
    """A namespace.audit finding on memory rows shaped like documents.

    Cited by code and count; namespace.audit returns its samples and evidence."""

    code: str
    kind: str
    severity: str
    rule_version: int
    # Always `namespace.audit`.
    source_op: str
    # Rows that match.
    count: int
    share: float
    detail: Annotated[str, CONTENT]
    remedy: str


class AnchorStateCount(BaseModel):
    """The live anchors of one state and channel."""

    state: str
    channel: str
    anchors: int
    # Of them, the ones that track code.
    tracking: int


class AnchorTotals(BaseModel):
    # Live documents with a live anchor; anchors by state and channel; open marks, and by
    # cause and state ("code.changed": 3). Null when the read failed (`skipped` says why).
    anchored_documents: int | None = None
    anchors: list[AnchorStateCount] = Field(default_factory=list)
    open_marks: int | None = None
    open_marks_by_state: dict[str, int] = Field(default_factory=dict)


class MarkTrendDay(BaseModel):
    """One UTC day of a repository's open code marks."""

    day: date
    # Open at the day's end, opened during it, and closed during it.
    open: int
    raised: int
    cleared: int


class PrecisionBucket(BaseModel):
    """The code marks of one kind closed in the window."""

    # channel (frontmatter, inline, automatic), state (changed, missing, unresolved, moved),
    # change_kind (signature, body), def_kind (leaf, container) or closer (mirror, person,
    # agent, worker).
    dimension: Literal["channel", "state", "change_kind", "def_kind", "closer"]
    value: str
    # Parts closed by a text or anchor change (or by removing the section of code that is
    # gone), and by a confirm (or by turning automatic anchors off).
    by_text: int
    by_confirm: int
    # Beside the ratio: text changes that changed no visible word, parts whose code had
    # returned to the text when they closed, and the rest (replaced, deleted, moved, a
    # removed section whose code had changed).
    format_only: int = 0
    returned: int = 0
    other: int = 0
    # by_text / (by_text + by_confirm); null under 10 such closes.
    precision: float | None = None


class ConfirmShares(BaseModel):
    # Confirms in the window, by a person and by an agent (a person through the CLI
    # without a terminal is counted with agents).
    confirms: int
    by_person: int
    by_agent: int
    # by_agent / confirms; null without a confirm.
    agent_share: float | None = None


class RepoPrecision(BaseModel):
    """Flag precision of a repository's code marks in the namespaces you can read."""

    window_days: int = 30
    buckets: list[PrecisionBucket] = Field(default_factory=list)
    confirms: ConfirmShares
    # Open code marks of the repository whose oldest open alarm predates the window:
    # never closed, so never judged.
    open_over_window: int


class RepoAnchorTotals(BaseModel):
    """One repository you can read that the namespace's documents describe, across every
    namespace you can read. A repository you cannot read is not listed."""

    repo: str
    checked: CheckStateOut
    # Open code marks and the last 30 days (UTC, oldest first), in the namespaces you can
    # read.
    open_marks: int = 0
    trend: list[MarkTrendDay] = Field(default_factory=list)
    # Flag precision over the last 30 days; null when the document check did not read it.
    precision: RepoPrecision | None = None


class CheckTextAnchor(BaseModel):
    """One anchor of a checked text, as resolved at the trunk's indexed head."""

    # The section's address; '' for the document level.
    section: Annotated[str, CONTENT]
    # The anchor with its code details: you read the repository.
    anchor: AnchorOut
    # A glob anchor's pattern as code.search matches a path (RE2, search semantics); ''
    # for another kind.
    glob_re2: Annotated[str, CONTENT] = ""
    # The path the declaration names: a file anchor's file, or the file of a path#Name
    # symbol; '' for a glob or a #Name symbol.
    declared_path: Annotated[str, CONTENT] = ""
    # anchor_broken when the anchor resolves to nothing at the trunk's indexed head; ''
    # otherwise, a name written as code that is still pending included.
    finding: Literal["", "anchor_broken"] = ""


class CheckTextWarning(BaseModel):
    """An anchor declaration a write of the text could not use (anchor_invalid)."""

    # bad_syntax, no_repository_scope, limit_exceeded or repository_unknown.
    code: str
    declared: Annotated[str, CONTENT]
    channel: str
    section: Annotated[str, CONTENT]
    text: str


class CheckTextLink(BaseModel):
    """A Markdown link of a checked text to a Loom document that does not exist for you."""

    section: Annotated[str, CONTENT]
    # The link's 1-based line in the text.
    line: int
    # The target as written.
    link: str
    # For a relative link, the repository path it resolves to: a file the checkout holds
    # there is not broken. '' for a knowledge: link.
    target_path: Annotated[str, CONTENT] = ""


class CheckTextResult(BaseModel):
    """What one checked text holds, in the order `check_texts` sent it."""

    repo: str  # as read
    repo_path: Annotated[str, CONTENT]
    # False when the repository is unknown to this server or you cannot read it, which
    # answer alike: the text was not checked.
    known: bool
    # Whether the repository's document paths select the file, so its mirror stores it.
    selected: bool = False
    # The trunk commit of the repository's index the anchors resolved at; '' when it has
    # none.
    indexed_commit: str = ""
    anchors: list[CheckTextAnchor] = Field(default_factory=list)
    warnings: list[CheckTextWarning] = Field(default_factory=list)
    links_broken: list[CheckTextLink] = Field(default_factory=list)


class KnowledgeInspectOutput(BaseModel):
    org: str
    namespace: str
    # When the report started (UTC).
    computed_at: datetime
    # Live and deleted documents by format and source scheme, and retired versions.
    documents: DocumentTotals
    # Live chunks by embedding model, and how many knowledge.search reads (under the
    # Postgres authority it serves the current version's alone, a document written before
    # heads excepted).
    chunks: ChunkTotals
    # The state of the namespace's postings and the counts behind it; null when the read
    # failed or was not made (`skipped` says which).
    postings: PostingsState | None = None
    # Decision rows citing a document of the namespace, by stage.
    decisions: DecisionTotals
    # The newest live documents, at most `sample_limit`, newest first.
    listed: list[InspectDocument] = Field(default_factory=list)
    # True when `listed` holds every live document and the count was read, and, under the
    # Postgres authority, every document commit of the namespace was published and the
    # listed rows were checked against it.
    listed_complete: bool = False
    # One per check that ran over the documents and chunks, then one per document-check
    # code; a clean check is an `info` finding with count 0. `lexical_ranks_from_text` is
    # listed only when it holds: an `info` finding whose count is the namespace's rankable
    # chunks.
    findings: list[DocumentFinding] = Field(default_factory=list)
    # Which document checks ran and which were skipped.
    coverage: ReportCoverage
    # knowledge.ingest jobs by state, and the sources with a job and no live document (a
    # first ingest, or one after a delete, queued or failed).
    ingestions: IngestionTotals
    # What the extractor kept of the live ingested documents.
    extraction: ExtractionTotals
    # One per ingestion and extraction check that ran: a backlog, an extractor unavailable,
    # missing access, content the extractor rejected, jobs that failed on the server's side,
    # extractions that lost structure. A clean check is an `info` finding with count 0.
    ingest_findings: list[IngestFinding] = Field(default_factory=list)
    # namespace.audit's `oversized_values` and `episodic_blobs`, the memory rows that
    # may belong in documents; mentor.brief reports the same shape per agent as
    # `documents_as_memories`.
    memory_findings: list[MemoryFindingRef] = Field(default_factory=list)
    # Text the originals hid (white text, hidden runs, invisible PDF text).
    hidden_text: HiddenTextTotals = Field(default_factory=HiddenTextTotals)

    # Living documents

    # The namespace's anchors and open marks.
    anchors: AnchorTotals = Field(default_factory=AnchorTotals)
    # Each repository you can read that the namespace's documents describe, by name.
    repositories: list[RepoAnchorTotals] = Field(default_factory=list)
    # One per `check_texts` entry, in its order; empty without check_texts.
    check_results: list[CheckTextResult] = Field(default_factory=list)
    # With `decisions_of`: one per address, in request order; empty otherwise.
    removal_effects: list[RemovalEffect] = Field(default_factory=list)
    # The namespace report: decisions retired, deleted for good and kept after their
    # document was removed; null with `source_uri` or `decisions_of`, or when unread.
    cascade: CascadeCounts | None = None
    # Sections not read or read in part (under the Postgres authority, also what a read
    # section may miss), as "section: reason"; an unread section's fields are null or
    # empty, not zero.
    skipped: list[str] = Field(default_factory=list)
