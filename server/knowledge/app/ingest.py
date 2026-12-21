"""knowledge.ingest / ingest_status / ingest_cancel / ingest_retry: a job that has the
extractor service extract an upload, or the server convert a transcript upload, and
publishes it as a document revision (`ingest_run`); knowledge.formats: the formats those
services read, and the ones the server converts.

An ingest names an upload of the same namespace that the caller made and that
has not expired; the job carries the caller's authorship, so the worker writes
the document as theirs. A status read is the namespace's viewers'; a cancel
the namespace's writers'; a retry of a failed job, from its stored upload, the
namespace's administrators'.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime
from typing import Any

from server.auth import machines
from server.core import org_quota, pg
from server.core.ch import get_client
from server.core.datetimes import as_aware_utc, utc_now
from server.core.document_formats import (
    DEFAULT_FORMAT,
    KNOWN_FORMATS,
    MEDIA_FORMATS,
    SERVER_FORMATS,
    legacy_extensions,
    names_of,
    read_format,
)
from server.core.errors import NotFoundError, PreconditionFailedError, ValidationError
from server.knowledge.api.models_knowledge import (
    KnowledgeFormat,
    KnowledgeFormatsInput,
    KnowledgeFormatsOutput,
    KnowledgeIngestCancelInput,
    KnowledgeIngestCancelOutput,
    KnowledgeIngestInput,
    KnowledgeIngestMediaStatus,
    KnowledgeIngestOutput,
    KnowledgeIngestRetryInput,
    KnowledgeIngestRetryOutput,
    KnowledgeIngestStatusInput,
    KnowledgeIngestStatusOutput,
    KnowledgeIngestTranscription,
)
from server.knowledge.app import (
    discussion_hits,
    document_rules,
    extractors,
    hidden_visible,
    ingest_jobs,
    legal_holds,
    screening,
)
from server.knowledge.app import media as app_media
from server.knowledge.domain import hidden_text, mark_notes, media
from server.knowledge.domain.ingest_states import (
    OPEN_STATES,
    TURN_MAP_RETRYING,
    published_waiting,
)
from server.knowledge.domain.sources import json_object
from server.knowledge.store import ingestions, pg_uploads
from server.settings import settings


def _uuid(value: str) -> str | None:
    try:
        return str(uuid.UUID(value))
    except ValueError:
        return None


# What a recheck takes: the document's address and the caller's identity. The other fields
# describe an upload, and a recheck keeps the live document's (`upload_id` is refused apart).
_RECHECK_FIELDS = frozenset(
    {"org", "namespace", "source_uri", "recheck_hidden", "upload_id", "agent", "session_id"}
)


def _queued(row: dict[str, Any], ignored: list[str] | None = None) -> KnowledgeIngestOutput:
    return KnowledgeIngestOutput(
        ingestion_id=row["ingestion_id"],
        state=row["state"],
        source_uri=row["source_uri"],
        namespace=row["namespace"],
        ignored_args=ignored or [],
    )


async def _recheck(input: KnowledgeIngestInput) -> KnowledgeIngestOutput:
    """A job that re-extracts the live document from its stored original to check it for
    hidden text (`ingest_run._run_recheck`). It carries the document's identity tuple and
    actor, not the caller's: it writes no text of the caller's, and a synced document
    stays its sync's. A field that describes an upload is refused (422 `recheck_fields`)."""
    # not served: a write's prior row; the write serves no text
    from server.knowledge.store import documents as documents_repo

    if sent := sorted(input.model_fields_set - _RECHECK_FIELDS):
        raise ValidationError(
            mark_notes.refusal_text("recheck_fields", fields=", ".join(sent)),
            reason="recheck_fields",
            fields=sent,
        )
    await hidden_visible.require_fleet()  # an older worker would publish a new revision
    live = await documents_repo.get_one(
        input.org, input.namespace, input.source_uri, own_write=True
    )
    if live is None:
        raise NotFoundError("no live document at this source_uri")
    metadata = json_object(live.metadata)
    rendering = hidden_text.rendering_of(live.format, metadata)
    if rendering is None:
        raise ValidationError(mark_notes.refusal_text("not_extracted"), reason="not_extracted")
    if not documents_repo.serves_original(live):
        raise PreconditionFailedError(mark_notes.refusal_text("no_original"), reason="no_original")
    fmt = live.format or str(metadata["ingested_format"])
    row = ingestions.ingestion_row(
        org=input.org,
        namespace=input.namespace,
        ingestion_id=str(uuid.uuid4()),
        source_uri=input.source_uri,
        upload_id="",
        sha256=live.blob_path,
        filename=live.original_filename,
        content_type=live.blob_content_type,
        title=live.title,
        description=live.description,
        tags=list(live.tags),
        metadata=live.metadata,
        options=json.dumps({"format": fmt, "recheck_hidden": True, "rendering": rendering}),
        expected_revision=live.revision,
        allow_partial=True,
        state="pending",
        agent=live.agent,
        user_id=live.user_id,
        session_id=live.session_id,
        actor=live.actor,
        source_class=live.source_class,
    )
    await ingest_jobs.submit(row)
    return _queued(row)


# An audio or video upload holds its file only until a job of it ends (`ingestions.HELD_SQL`,
# `pg_uploads.held_among`), so the sweep may have taken it.
RELEASED_TEXT = (
    "a job of this upload has ended, so its file is no longer kept; upload the file again"
)


async def _queue_media(
    input: KnowledgeIngestInput, upload: dict[str, Any], author: dict[str, str], fmt: str
) -> KnowledgeIngestOutput:
    """The job of an audio or video upload, for the transcribe worker, once every live
    replica transcribes (503 `rollout_incomplete` before: no job is written). An upload a
    job of which has ended is refused (409), as an expired one is: that end released its
    file. One no transcriber of the deployment takes, or past knowledge_stt_max_media_bytes,
    is written already failed, so its status says why at once; one whose transcriber cannot
    be read now waits for it."""
    await machines.require_fleet(get_client(), media.MEDIA_MIGRATION)
    transcription = input.transcription or KnowledgeIngestTranscription()
    try:
        opts = media.parse_media_options(transcription.model_dump(mode="json"))
    except media.MediaOptionsInvalid as e:
        raise ValidationError(f"transcription.{e}", reason="transcription_invalid") from e
    if await ingest_jobs.upload_ended(input.org, input.namespace, upload["upload_id"]):
        raise PreconditionFailedError(RELEASED_TEXT)
    ended = ""
    try:
        async with asyncio.timeout(extractors.CAPABILITIES_READ_S):
            if await extractors.media_route(fmt, upload["content_type"]) is None:
                ended = "no_extractor"
    except (extractors.ExtractorUnavailable, TimeoutError):
        pass  # configured and unread now: the job waits for it
    size, bound = int(upload["size"]), settings.knowledge_stt_max_media_bytes
    if not ended and size > bound:
        ended = "too_large"
    text = (
        media.too_large_text(size, bound)
        if ended == "too_large"
        else media.CODE_TEXT.get(ended, "")
    )
    title, description = await screening.masked_all(
        [input.title or upload["filename"], input.description]
    )
    # The job's format is its row's alone, never declared in its options: an older build
    # sends a declared audio or video format to its transcriber as it is, outside every
    # bound of this build, and reads an undeclared one by its file name as a document, which
    # its extractor refuses.
    options = {
        **input.options.model_dump(mode="json", exclude={"format"}),
        "transcription": opts.to_json(),
    }
    row = ingestions.ingestion_row(
        **author,
        org=input.org,
        namespace=input.namespace,
        ingestion_id=str(uuid.uuid4()),
        source_uri=input.source_uri,
        upload_id=upload["upload_id"],
        sha256=upload["sha256"],
        filename=upload["filename"],
        content_type=upload["content_type"],
        title=title,
        description=description,
        tags=input.tags,
        metadata=json.dumps(input.metadata, sort_keys=True),
        options=json.dumps(options, sort_keys=True),
        expected_revision=-1 if input.expected_revision is None else input.expected_revision,
        allow_partial=input.allow_partial,
        state="failed" if ended else "pending",
        stage="" if ended else ingestions.TRANSCRIBE,
        error_code=ended,
        error_message=text,
        format=fmt,
        media=media.MediaJob().to_json(),
    )
    await ingest_jobs.submit(row)
    return _queued(row)


async def handle_knowledge_ingest(input: KnowledgeIngestInput) -> KnowledgeIngestOutput:
    # not served: a write's prior row; the write serves no text
    from server.core.ch import own_write_reads
    from server.knowledge.app.writes import authorship, folded_metadata
    from server.knowledge.store import documents as documents_repo

    if bool(input.upload_id) == input.recheck_hidden:
        raise ValidationError(
            mark_notes.refusal_text("upload_or_recheck"), reason="upload_or_recheck"
        )
    if input.recheck_hidden:
        return await _recheck(input)

    # A link or a date the document cannot store is refused here, before the job is queued.
    input = input.model_copy(update={"metadata": folded_metadata(input)})
    author = authorship(input)
    # Under the Postgres authority a key a commit cannot store is refused here (422),
    # before the job spends an extraction and an embedding to fail at its publish.
    documents_repo.check_storable(
        [{"org": input.org, "namespace": input.namespace, "source_uri": input.source_uri, **author}]
    )
    prior = await documents_repo.get_one(
        input.org, input.namespace, input.source_uri, include_superseded=True
    )
    # New text on a repository's document, and an agent's on a protected one, is refused
    # before the job is queued (423), as is an agent's over a published document under
    # Agent drafts (403 review_required: a draft holds text, not an original); the
    # publish judges again under the source's claim.
    await document_rules.judge(
        "knowledge.ingest",
        org=input.org,
        namespace=input.namespace,
        uri=input.source_uri,
        actor=author["actor"],
        prior=prior,
        write_tags=input.tags,
    )
    # So is one dropping a held document's source:* tag (423), checked again at the publish.
    await legal_holds.assert_tags_kept(
        input.org, input.namespace, {input.source_uri: (prior, input.tags)}
    )
    room = await org_quota.room(input.org, org_quota.DOCUMENTS)
    if room is not None and room <= 0:
        # A new source of an org at its documents limit is refused before the job is
        # queued; a new version of a live one is not.
        new = documents_repo.new_source(prior)
        org_quota.refuse_past_room(input.org, org_quota.DOCUMENTS, new, room)
    upload_id = _uuid(input.upload_id)
    upload = None
    if upload_id and pg.enabled():
        upload = await pg_uploads.get(input.org, input.namespace, upload_id)
    elif upload_id:
        # The upload's replica wrote the row; this call may land on another one.
        with own_write_reads():
            upload = await ingestions.get_upload(input.org, input.namespace, upload_id)
    # Another writer's upload is not found either: an upload is its uploader's to ingest.
    if upload is None or upload["actor"] != author["actor"]:
        raise NotFoundError("no upload of this id in the namespace")
    if upload["expires_at"] <= datetime.now(UTC).replace(tzinfo=None):
        raise PreconditionFailedError("the upload expired; upload the file again")
    # '' for a name refused by name when the job runs (`unsupported_format`).
    fmt = read_format(upload["filename"], upload["content_type"], input.options.format)
    if fmt in MEDIA_FORMATS:
        return await _queue_media(input, upload, author, fmt)
    ignored = ["transcription"] if input.transcription is not None else []
    # A file the server converts has its format named in the job's options, so an older
    # worker, which converts none, fails the job `unsupported_format` instead of storing
    # its bytes as text. Its title stays empty when the ingest names none: the conversion
    # takes the file's own title, else its name (`ingest_run._converted`).
    converted = fmt if fmt in SERVER_FORMATS else ""
    options = input.options.model_copy(update={"format": converted}) if converted else input.options
    # Masked as a write's are, so the job row holds no value either (`ingest_run._parse`
    # masks them again for a job any build queued).
    title, description = await screening.masked_all(
        [input.title or ("" if converted else upload["filename"]), input.description]
    )
    row = ingestions.ingestion_row(
        **author,
        org=input.org,
        namespace=input.namespace,
        ingestion_id=str(uuid.uuid4()),
        source_uri=input.source_uri,
        upload_id=upload["upload_id"],
        sha256=upload["sha256"],
        filename=upload["filename"],
        content_type=upload["content_type"],
        title=title,
        description=description,
        tags=input.tags,
        metadata=json.dumps(input.metadata, sort_keys=True),
        options=options.model_dump_json(),
        expected_revision=-1 if input.expected_revision is None else input.expected_revision,
        allow_partial=input.allow_partial,
        state="pending",
    )
    await ingest_jobs.submit(row)
    return _queued(row, ignored)


async def _media_format(fmt: str, *, gated: bool) -> KnowledgeFormat:
    """Audio or video as the formats list answers it: unknown while its route cannot be
    read; else available when the route declares it and every live replica transcribes
    (`gated`), with the effective length bound."""
    exts, media_types = names_of(fmt)
    try:
        async with asyncio.timeout(extractors.CAPABILITIES_READ_S):
            route = await extractors.media_route(fmt)
    except (extractors.ExtractorUnavailable, TimeoutError):
        return KnowledgeFormat(format=fmt, extensions=exts, media_types=media_types)
    bound = (
        None
        if route is None
        else media.effective_max_seconds(settings.knowledge_stt_max_media_seconds, route)
    )
    return KnowledgeFormat(
        format=fmt,
        extensions=exts,
        media_types=media_types,
        available=route is not None and gated,
        max_media_seconds=bound,
    )


def _retrieval(state: str) -> str:
    return {"ready": "ready", "partial": "ready", "failed": "failed", "cancelled": "cancelled"}.get(
        state, "pending"
    )


def _status(job: dict[str, Any], cancelled: bool) -> KnowledgeIngestStatusOutput:
    """The job as the status op answers it. A pending job with a cancel is
    `cancelled` already: no worker will run it (`take_and_run` ends it), unless it
    published and waits only to write its turn map, which a cancel does not undo."""
    waiting = published_waiting(job)
    if cancelled and job["state"] == "pending" and not waiting:
        job = {**job, "state": "cancelled", "error_code": "cancelled"}
        job["error_message"] = "cancelled before it ran"
    expected = int(job["expected_revision"])
    waits = job["state"] == "pending" and (
        job["error_code"] in ("retrying", TURN_MAP_RETRYING) or job["error_code"] in media.Waits
    )
    return KnowledgeIngestStatusOutput(
        found=True,
        ingestion_id=job["ingestion_id"],
        source_uri=job["source_uri"],
        state=job["state"],
        stage=job["stage"],
        attempts=int(job["attempts"]),
        error_code=job["error_code"],
        error_message=job["error_message"],
        format=job["format"],
        coverage=json.loads(job["coverage"]) if job["coverage"] else None,
        warnings=list(job["warnings"]),
        chunks=int(job["chunks"]),
        revision=int(job["revision"]),
        expected_revision=None if expected < 0 else expected,
        filename=job["filename"],
        retrieval="ready" if waiting else _retrieval(job["state"]),
        cancel_requested=cancelled,
        created_at=job["created_at"],
        updated_at=job["updated_at"],
        media=_media_status(job) if job["format"] in MEDIA_FORMATS else None,
        next_attempt_at=job["next_attempt_at"] if waits else None,
    )


def _media_status(job: dict[str, Any]) -> KnowledgeIngestMediaStatus:
    """An audio or video job's length and transcriber, once transcribed."""
    try:
        record = app_media.media_job(job)
    except ValueError:  # a record no build wrote: nothing to say of it
        return KnowledgeIngestMediaStatus()
    return KnowledgeIngestMediaStatus(
        seconds=record.seconds,
        transcribed_by=discussion_hits.transcribed_by_out(record.transcribed_by),
    )


async def handle_knowledge_ingest_status(
    input: KnowledgeIngestStatusInput,
) -> KnowledgeIngestStatusOutput:
    from server.core.ch import own_write_reads

    job_id = _uuid(input.ingestion_id)
    with own_write_reads():
        job = await ingest_jobs.get(input.org, input.namespace, job_id) if job_id else None
        if job is None:
            return KnowledgeIngestStatusOutput(found=False, ingestion_id=input.ingestion_id)
        cancelled = await ingest_jobs.cancel_requested(
            input.org, input.namespace, job["ingestion_id"]
        )
    return _status(job, cancelled)


async def handle_knowledge_ingest_cancel(
    input: KnowledgeIngestCancelInput,
) -> KnowledgeIngestCancelOutput:
    """A pending job is cancelled at once; a running one stops before it
    publishes; a finished one, or one that published and waits only to write its turn
    map, stays as it is. The cancel is recorded apart from the job's versions
    (`ingest_jobs.request_cancel`), and the job is read again after it is written:
    still pending then and not published, no worker has started it, and the one that
    takes it reads the cancel first."""
    from server.core.ch import own_write_reads
    from server.knowledge.app.writes import authorship_of

    job_id = _uuid(input.ingestion_id)
    with own_write_reads():
        job = await ingest_jobs.get(input.org, input.namespace, job_id) if job_id else None
        if job is None:
            return KnowledgeIngestCancelOutput(found=False)
        # A published job waiting to write its turn map has nothing left to cancel.
        if job["state"] not in OPEN_STATES or published_waiting(job):
            return KnowledgeIngestCancelOutput(found=True, state=job["state"], cancelled=False)
        job_id = job["ingestion_id"]
        author = authorship_of(
            agent="", session_id="", source_class=None, actor=document_rules.review_actor()
        )
        await ingest_jobs.request_cancel(input.org, input.namespace, job_id, author)
        job = await ingest_jobs.get(input.org, input.namespace, job_id)
    if job is None:  # erased meanwhile
        return KnowledgeIngestCancelOutput(found=False)
    if published_waiting(job):  # it published between the two reads
        return KnowledgeIngestCancelOutput(found=True, state=job["state"], cancelled=False)
    if job["state"] == "pending":
        return KnowledgeIngestCancelOutput(found=True, state="cancelled", cancelled=True)
    if job["state"] == "processing":
        return KnowledgeIngestCancelOutput(found=True, state="processing", cancelled=True)
    # It ended between the two reads: a published revision stays published.
    return KnowledgeIngestCancelOutput(
        found=True, state=job["state"], cancelled=job["state"] == "cancelled"
    )


async def handle_knowledge_ingest_retry(
    input: KnowledgeIngestRetryInput,
) -> KnowledgeIngestRetryOutput:
    """Queue a failed job again from its stored upload (`ingest_jobs.reopen`). A job
    of another namespace answers as a missing one does. A job in any other state is
    answered as it is, and a second call finds the job pending and queues nothing."""
    from server.core.ch import own_write_reads

    job_id = _uuid(input.ingestion_id)
    with own_write_reads():
        job = await ingest_jobs.get(input.org, input.namespace, job_id) if job_id else None
        if job is None:
            return KnowledgeIngestRetryOutput(found=False)
        if job["state"] != "failed":
            return KnowledgeIngestRetryOutput(
                found=True, state=job["state"], next_attempt_at=_due(job)
            )
        await _require_rerunnable(job)
        if not await ingest_jobs.reopen(job):  # queued again or taken meanwhile
            job = await ingest_jobs.get(input.org, input.namespace, job["ingestion_id"])
            if job is None:
                return KnowledgeIngestRetryOutput(found=False)
            return KnowledgeIngestRetryOutput(
                found=True, state=job["state"], next_attempt_at=_due(job)
            )
    return KnowledgeIngestRetryOutput(
        found=True, state="pending", retried=True, next_attempt_at=utc_now()
    )


def _due(job: dict[str, Any]) -> datetime | None:
    """When a pending job runs next, as aware UTC; None for a job in any other state."""
    return as_aware_utc(job.get("next_attempt_at")) if job.get("state") == "pending" else None


async def _require_rerunnable(job: dict[str, Any]) -> None:
    """409 with a `reason` for a failed job that cannot run again as it is: cancelled,
    its upload no longer stored, or a later write of its document landed since it was
    submitted, which its older file would overwrite."""
    from server.knowledge.store import blobs
    from server.knowledge.store import documents as documents_repo

    # not served: the live row's write time alone is compared; no text reaches the caller
    org, ns = job["org"], job["namespace"]
    if await ingest_jobs.cancel_requested(org, ns, job["ingestion_id"]):
        raise PreconditionFailedError(
            "the job was cancelled; ingest the file again to run it", reason="cancel_requested"
        )
    if await blobs.locate(org, ns, job["sha256"]) is None:
        raise PreconditionFailedError(
            "the uploaded original is no longer stored; upload the file again with "
            "knowledge.ingest",
            reason="original_gone",
        )
    live = await documents_repo.get_one(org, ns, job["source_uri"])
    if live is not None and as_aware_utc(live.ingested_at) > as_aware_utc(job["created_at"]):
        raise PreconditionFailedError(
            "a later write of this document landed after the job was submitted; ingest the "
            "file again to replace it",
            reason="superseded",
        )


async def handle_knowledge_formats(input: KnowledgeFormatsInput) -> KnowledgeFormatsOutput:
    """Each known format with the names that select it and whether a configured
    extractor declares it: unknown (None) while the service it goes to cannot be read.
    A format the server converts itself is always available. Audio and video are
    available once their transcriber declares them and every live replica transcribes,
    with the longest media transcribed."""
    gated = await machines.fleet_at_cached(media.MEDIA_MIGRATION)
    # The services and the media routes are read at once, each within its bound.
    media_formats = asyncio.gather(*(_media_format(fmt, gated=gated) for fmt in MEDIA_FORMATS))
    served, formats = await asyncio.gather(extractors.format_availability(), media_formats)
    for fmt in KNOWN_FORMATS + SERVER_FORMATS:
        exts, media_types = names_of(fmt)
        url = "server" if fmt in SERVER_FORMATS else served[fmt]
        formats.append(
            KnowledgeFormat(
                format=fmt,
                extensions=exts,
                media_types=media_types,
                available=None if url is None else bool(url),
            )
        )
    formats.sort(key=lambda f: f.format)
    return KnowledgeFormatsOutput(
        formats=formats,
        max_upload_bytes=settings.knowledge_upload_max_bytes,
        refused_extensions=legacy_extensions(),
        default_format=DEFAULT_FORMAT,
    )
