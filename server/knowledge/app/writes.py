"""knowledge.add / upsert / bulk_add / update_metadata / delete / bulk_delete: documents and
their chunks written to `loom.documents` / `loom.chunks`, embedded inline by the configured
embedder.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import logging
import time
import uuid
from collections import Counter
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager, nullcontext
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from itertools import islice
from typing import TYPE_CHECKING, Any, Final, Literal

from server.core import governance_journal, org_quota, pg
from server.core.ch import own_write_reads
from server.core.datetimes import naive_utc_now_ms
from server.core.error_summary import error_summary
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    ChecksRequiredError,
    DocumentLockedError,
    DraftLimitError,
    HoldsUnreadableError,
    LegalHoldError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.hashing import sha256_document_text as _content_sha256
from server.core.pg_lease import PublicationPending
from server.core.token_counter import TokenCounter
from server.core.vectors import codes_state
from server.embedding import get_embedder
from server.knowledge.api.models_anchors import ConfirmResultOut, DecisionWarningOut, MarkRef
from server.knowledge.api.models_knowledge import (
    DocumentChecksHeld,
    KnowledgeAddInput,
    KnowledgeAddOutput,
    KnowledgeBulkAddInput,
    KnowledgeBulkAddOutput,
    KnowledgeBulkDeleteInput,
    KnowledgeBulkDeleteOutput,
    KnowledgeDeleteInput,
    KnowledgeDeleteOutput,
    KnowledgeIngestInput,
    KnowledgeUpdateMetadataInput,
    KnowledgeUpdateMetadataOutput,
    KnowledgeUpsertInput,
    KnowledgeUpsertOutput,
    _KnowledgeBulkDeleteResult,
    _KnowledgeBulkEntry,
    _KnowledgeBulkEntryOutcome,
    _KnowledgeBulkEntryResult,
    _KnowledgeEntryRefusal,
)
from server.knowledge.app import anchoring as anchoring_app
from server.knowledge.app import (
    chunk_writes,
    client_channel,
    datasets,
    decision_links,
    discussion_writes,
    document_effects,
    document_gate,
    document_rules,
    drafts,
    hidden_reads,
    hidden_visible,
    legal_holds,
    link_targets,
    marks_confirm,
    protection,
    screening,
    source_claims,
    vector_reuse,
    window_settings,
)
from server.knowledge.app.anchoring import AnchorOutcome
from server.knowledge.app.document_effects import WriteContext
from server.knowledge.app.link_targets import LinkPlan
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.app.vector_reuse import ReusePath
from server.knowledge.domain import (
    access_list,
    document_review,
    hidden_text,
    mark_notes,
    source_fields,
    write_outcome,
)
from server.knowledge.domain.chunking import (
    Chunk,
    TextShape,
    chunk_document,
    embedding_text,
    turn_spans,
)
from server.knowledge.domain.discussion import discussion_kind
from server.knowledge.domain.document_gate import NO_NEW_TEXT, DocumentAdmission
from server.knowledge.domain.frontmatter import Refused, merge_decisions
from server.knowledge.domain.sources import (
    SOURCE_METADATA_OWNERS,
    SYNC_WORKER_ACTOR,
    json_object,
    require_live_card_writer,
    source_metadata,
    source_tags,
)
from server.knowledge.domain.text_owner import owned_outside_loom
from server.knowledge.store import chunks as knowledge_repo
from server.knowledge.store import datasets as datasets_repo
from server.knowledge.store import documents as documents_repo
from server.knowledge.store import held_items
from server.knowledge.store.pg_documents import DocumentErased, HeadMoved
from server.memory.app.provenance import acting_actor, writer_actor
from server.memory.domain.lineage import source_name_of
from server.observability import audit, metrics
from server.observability.otel import traced
from server.settings import settings

log = logging.getLogger(__name__)


if TYPE_CHECKING:
    from server.embedding import Embedder
    from server.knowledge.domain.discussion import TurnMap
    from server.knowledge.store.chunks import ChunkInsertRow
    from server.knowledge.store.documents import DocumentInsertRow, DocumentRow

# The routes of a text write, which its effects name (`document_effects`).
TextRoute = Literal["knowledge.add", "knowledge.upsert"]
# A write's original: (blob_path, blob_size, blob_content_type, original_filename).
_Original = tuple[str, int, str, str]


def authorship(
    input: KnowledgeAddInput | KnowledgeBulkAddInput | KnowledgeIngestInput,
) -> dict[str, str]:
    """`authorship_of` the body's agent, session and declared class, written by the actor
    the review judges (`document_rules.review_actor`)."""
    return authorship_of(
        agent=input.agent,
        session_id=input.session_id,
        source_class=input.source_class,
        actor=document_rules.review_actor(),
    )


def authorship_of(
    *, agent: str, session_id: str, source_class: str | None, actor: str | None = None
) -> dict[str, str]:
    """Who writes a document and what it is. The end user comes from the
    request's identity, never its body (an end-user token's `sub`, a token's
    `read_user_id`), so no body can make a row erasable as someone else's; the
    agent is the one an end-user token signs in when it names one, else the
    body's; the session (a chat, an agent run) is the body's; the class is
    the operation's `asserted` unless the body declares a downgrade
    (`derived`, `external`, `imported`), as `memory.set` takes it. The actor is
    `actor`, else `writer_actor()`."""
    from server.auth.context import current_auth
    from server.memory.domain.provenance import source_class_for

    auth = current_auth()
    asserted = auth.agent_principal.removeprefix("agent:") if auth is not None else ""
    return {
        "agent": asserted or agent.strip() or "-",
        "user_id": (auth.read_user_id if auth is not None else "") or "-",
        "session_id": session_id.strip() or "-",
        "actor": writer_actor() if actor is None else actor,
        "source_class": source_class_for(default="asserted", requested=source_class),
    }


_AUTHOR_COLUMNS = ("agent", "user_id", "session_id", "actor", "source_class")


def folded_metadata(
    body: KnowledgeAddInput | _KnowledgeBulkEntry | KnowledgeIngestInput,
) -> dict[str, Any]:
    """The `metadata` a write stores: `body`'s, with its `source_link` and
    `source_modified_at` under their keys (`source_fields.fold`). Every later step of a
    write reads them there: the lock on a sync's `source_*` keys, the document row and
    each chunk row. A write that names neither keeps the metadata it gave, so it clears
    a link an earlier write stored."""
    return source_fields.fold(
        body.metadata, source_link=body.source_link, source_modified_at=body.source_modified_at
    )


def _fresh_sha(input: KnowledgeAddInput) -> str:
    """The sha256 of the original a write uploads; '' for none (a malformed
    one is refused when it is stored)."""
    if not input.original_bytes_b64:
        return ""
    try:
        return hashlib.sha256(base64.b64decode(input.original_bytes_b64, validate=True)).hexdigest()
    except (binascii.Error, ValueError):
        return ""


def published_anyway(e: BaseException) -> bool:
    """Whether a document write that raised `e` may still serve its row: committed under
    the Postgres authority (the worker publishes it), its row in with only the
    retirement failed, or a commit whose answer was lost. Its chunks then stay."""
    from server.knowledge.store.documents import OlderNotRetired

    return isinstance(e, PublicationPending | OlderNotRetired) or pg.may_have_committed(e)


async def _drop_own_chunks(
    org: str,
    namespace: str,
    own: list[tuple[str, int]],
    refusal: BaseException,
    now: datetime,
    embedding_model: str,
) -> None:
    """The chunks of a write whose document did not land (`own`: each (source, version)
    this write inserted, embedded with `embedding_model`) serve no published version and
    go before the error answers: retired, by rows that also cover chunks of an insert
    still to land, and deleted when an erasure removed the document the write was built
    from, so its text and author do not outlive the erasure. The index rows the write
    put in first are then removed: a namespace whose method is `hnsw` is asked to build
    its index again, and one with no index loses its partitions of the index table."""
    if isinstance(refusal, DocumentErased):  # first, and whatever the retirement does
        try:
            with governance_journal.not_journalled("erasure.fence"):
                await knowledge_repo.delete_versions(org, namespace, own)
        except Exception as e:  # noqa: BLE001 — the write's own error is the answer, not this
            log.warning("knowledge write: its erased chunks stay: %s", error_summary(e))
        await chunk_writes.reset_after_erasure(org, namespace)
    try:
        with governance_journal.not_journalled("knowledge.reingest"):
            await knowledge_repo.retire_versions(
                org, namespace, own, embedding_models=[embedding_model], when=now
            )
    except Exception as e:  # noqa: BLE001 — the write's own error is the answer, not this one
        log.warning(
            "knowledge write: its unpublished chunks of %d sources stay: %s",
            len(own),
            error_summary(e),
        )


# Clock skew between hosts allowed for when an orphan's age is judged by its writer's
# `time_ns` version stamp.
_CLOCK_SKEW_MARGIN_S = 300  # not a setting: the orphan age setting widens the window


async def _retire_orphans(
    org: str, namespace: str, source_uris: list[str], now: datetime
) -> dict[str, int]:
    """Retire the chunks of sources with no document row whose version (a `time_ns`
    stamp) is older than the orphan age, and answer how many each source had: every
    writer inserts a new source's chunks before its row, so a younger version may be a
    first write's still to commit, which keeps its chunks; one that fails retires its own.
    The age is LOOM_KNOWLEDGE_ORPHAN_CHUNK_MIN_AGE_SECONDS, never less than an ingest
    pass and a margin for clock skew, the longest a writer holds chunks before its row."""
    if not source_uris:
        return {}
    age_s = max(
        settings.knowledge_orphan_chunk_min_age_seconds,
        settings.knowledge_ingest_max_pass_seconds + _CLOCK_SKEW_MARGIN_S,
    )
    cut = time.time_ns() - int(age_s * 1_000_000_000)
    old = await knowledge_repo.count_active_by_uri(org, namespace, source_uris, before_version=cut)
    if old:
        with governance_journal.not_journalled("knowledge.reingest"):
            superseded = dict.fromkeys(old, cut)
            await knowledge_repo.mark_docs_superseded(org, namespace, superseded, when=now)
    return old


async def _retire_leftovers(
    org: str, namespace: str, source_uri: str, *, below: int | None = None
) -> int | None:
    """Retire a deleted document's leftover chunks, under the source's claim, which the
    delete holds (as restore holds it from its read to its write-back), read again under
    it (the caller's reads are sequentially consistent): one a writer that takes no claim
    (an older build's) wrote again meanwhile is live then, keeps them, and this answers
    None. They go up to its version (a write that inserted newer chunks and has not
    committed keeps them), or with `below` only the versions older than that one, stamped
    at its delete as its tombstone retires them: under the Postgres authority that
    retirement may still be owed, and restore finds the delete by that stamp. Answers how
    many it retired. A source with no document row is `_retire_orphans`'s."""
    # not served: a write's prior row; the write serves no text
    doc = await documents_repo.get_one(org, namespace, source_uri, include_superseded=True)
    if doc is None or doc.superseded_at is None:
        return None  # written again since
    before = doc.version + 1 if below is None else below
    counts = await knowledge_repo.count_active_by_uri(
        org, namespace, [source_uri], before_version=before
    )
    await knowledge_repo.mark_doc_superseded(
        org, namespace, source_uri, before_version=before, when=doc.superseded_at
    )
    return counts.get(source_uri, 0)


async def _retire_late_chunks(
    org: str, namespace: str, tombstones: dict[str, int]
) -> dict[str, int]:
    """Under the ClickHouse authority, a delete's second look once its rows are in
    (`tombstones`: the version of each source's), under the claims the delete holds: a
    write that takes no claim (an older build's) and stamped an older version can insert
    its chunks after the tombstone's retirement ran and read the source before the
    tombstone's row landed, so neither retires them. One read of the sources' live
    chunks older than the newest of the tombstones, sequentially consistent as the
    caller's reads are (the insert may have landed on another replica); a source that
    holds any has those older than its own tombstone retired, as a second delete of it
    retires its leftovers (`_retire_leftovers`). Chunks at a
    tombstone's own version stay, as its first retirement leaves them: a write that
    stamped the same version is not the delete's to retire. Answers how many went at
    each such source. A failure is the delete's: its repeat retires them. Under the
    Postgres authority that write is refused, and drops its own chunks."""
    if pg.enabled() or not tombstones:
        return {}
    late = await knowledge_repo.count_active_by_uri(
        org, namespace, list(tombstones), before_version=max(tombstones.values())
    )
    return {
        uri: await _retire_leftovers(org, namespace, uri, below=tombstones[uri]) or 0
        for uri in late
    }


def _live_id(prior: DocumentRow | None) -> str:
    """The `doc_id` of the live document a write carries columns from (its original, its
    author), which an erasure since refuses (`documents.insert_one`'s `built_from`)."""
    return prior.doc_id if prior is not None and prior.superseded_at is None else ""


def _author_for(
    prior: DocumentRow | None, content: str, author: dict[str, str], fresh_sha: str = ""
) -> dict[str, str]:
    """`author`, unless the write leaves a live document as it was (a re-save,
    a title or tag edit, with no original or the same one): then the document
    stays whoever wrote that text and file, so the writer's erasure still
    finds it. A new original makes its uploader the author, whatever the text."""
    same_file = not fresh_sha or (prior is not None and fresh_sha == prior.blob_path)
    if prior is not None and prior.superseded_at is None and prior.content == content and same_file:
        return {c: str(getattr(prior, c)) for c in _AUTHOR_COLUMNS}
    return author


def _require_source_tags_kept(
    prior: DocumentRow | None, writer: str, author_actor: str, tags: list[str]
) -> None:
    """Refuse a change to the `source:*` tags of a sync-written document by another
    writer that keeps the worker as its author (see `SYNC_WORKER_ACTOR`)."""
    if prior is None or author_actor != SYNC_WORKER_ACTOR or writer == SYNC_WORKER_ACTOR:
        return
    if source_tags(tags) != source_tags(prior.tags):
        raise ValidationError(
            f"{prior.source_uri!r} was written by a document source's sync; its source:* "
            "tags belong to the sync and cannot be changed here",
            code="SOURCE_TAGS_LOCKED",
        )


def _require_source_metadata_kept(
    prior: DocumentRow | None, writer: str, author_actor: str, metadata: dict[str, Any]
) -> None:
    """Refuse a change to the `source_*` metadata of a document a sync or the code
    pass's documents leg wrote, by another writer that keeps that actor as its author:
    a search hit says where a copy came from out of those keys of the row, and its
    writer reads the revision and the link it compares there."""
    if prior is None or author_actor not in SOURCE_METADATA_OWNERS or writer == author_actor:
        return
    if source_metadata(metadata) != source_metadata(json_object(prior.metadata)):
        raise ValidationError(
            f"{prior.source_uri!r} was written by {SOURCE_METADATA_OWNERS[author_actor]}; its "
            "source_* metadata belongs to that writer and cannot be changed here",
            code="SOURCE_METADATA_LOCKED",
        )


def next_revision(prior: DocumentRow | None) -> int:
    """The revision a new version of the source publishes: one past the latest, deleted
    or not. Every write of a source numbers it under the source's claim from the head it
    read there (`source_claims`), so no two number the same one. A write of an older build
    takes no claim: under the Postgres authority the second of two racing writes of a
    source is refused (`HeadMoved`), and under ClickHouse's both can number the same
    revision (the later version row wins)."""
    return (prior.revision if prior is not None else 0) + 1


def _original_of(prior: DocumentRow | None, author: dict[str, str]) -> DocumentRow | None:
    """The prior row whose original a write without fresh bytes may carry:
    not one an end user uploaded when someone else writes new text, so that
    user's erasure finds every original of theirs."""
    if prior is not None and prior.user_id not in ("-", author["user_id"]):
        return None
    return prior


def _original_names(
    body: KnowledgeAddInput | _KnowledgeBulkEntry, carried: DocumentRow | None
) -> tuple[str, str]:
    """The media type and file name a version of `body` stores for its original: the sent
    ones, and with no fresh bytes each one left empty taken from the original it carries
    from `carried` (`_original_of`), when that one is served. A bulk entry sends none."""
    if not isinstance(body, KnowledgeAddInput):
        media, name = "", ""
    else:
        media, name = (body.blob_content_type or "").strip(), body.original_filename or ""
        if body.original_bytes_b64:
            return media, name
    if carried is None or not documents_repo.serves_original(carried):
        return media, name
    return media or carried.blob_content_type or "", name or carried.original_filename or ""


async def _resolve_blob(
    input: KnowledgeAddInput, prior: DocumentRow | None, *, uploader: str
) -> tuple[str, int, str, str]:
    """Resolve the blob columns for a knowledge write. Fresh bytes win (the
    prior original stays until the sweep finds no live document naming it, so a
    write that fails after this keeps the old download); otherwise a prior blob
    carries forward so a metadata-only edit doesn't drop the user's download.
    Only a live, unerased prior carries: a deleted one's original is the sweep's
    and an erased one's is gone (carrying it would answer 410 or be residue).
    `uploader` is the writing user's id (`authorship`), recorded with fresh
    bytes. Returns (blob_path, blob_size, blob_content_type, original_filename)."""
    blob_path = ""
    blob_size = 0
    blob_content_type, original_filename = _original_names(input, prior)
    if input.original_bytes_b64:
        try:
            raw = base64.b64decode(input.original_bytes_b64, validate=True)
        except (binascii.Error, ValueError) as e:
            raise ValidationError(f"original_bytes_b64 is not valid base64: {e}") from e
        from server.knowledge.store import blobs

        blob_path = await blobs.put(input.org, input.namespace, raw, uploader=uploader)
        blob_size = len(raw)
    elif prior is not None and documents_repo.serves_original(prior):
        blob_path = prior.blob_path
        blob_size = prior.blob_size or 0
    return blob_path, blob_size, blob_content_type, original_filename


def embedding_texts(chunks: Sequence[Chunk]) -> list[str]:
    """Each chunk's embedding input: its context (stored on its row, the one its window was
    counted with), then its text, which stays unchanged so search snippets read
    naturally."""
    return [embedding_text(c.context, c.text) for c in chunks]


_NO_SHAPE: TextShape = TextShape()


def shape_of(
    body: KnowledgeAddInput | _KnowledgeBulkEntry,
    carried: DocumentRow | None,
    turn_map: TurnMap | None = None,
) -> TextShape:
    """The shape a write of `body` windows by, as `window_settings.stored_shape` reads the
    version it stores: its title and description, the media type and file name it stores
    for its original (`_original_names`, `carried` the row whose original it carries),
    else its source_uri for a name, the discussion kind of its metadata, and the turns of
    `turn_map`, the map of its text, which its windows snap to."""
    media, name = _original_names(body, carried)
    return TextShape(
        title=body.title,
        description=body.description,
        mime_type=media,
        name=name or body.source_uri,
        kind=discussion_kind(body.metadata),
        turns=turn_spans(turn_map),
    )


def chunk_text(
    content: str,
    *,
    what: str = "the content",
    marks: hidden_text.HiddenMarks | None = None,
    shape: TextShape = _NO_SHAPE,
    counter: TokenCounter | None = None,
) -> list[Chunk]:
    """Chunk a document into the windows of its content class (`content_class`) in the
    tokens of `counter`, the serving embedder by default, with `shape`'s title and
    description in each chunk's context, each passage of `marks` (the text's hidden
    passages) apart, and the windows snapped to whole turns of `shape.turns` (a chat's or
    a transcript's turn spans). Empty content is one empty chunk. Counting is CPU work: an
    async caller uses `plan_text`.
    More chunks than `knowledge_ingest_max_chunks` refuse the write (422, reason
    `too_large`, the message naming `what`) before anything is embedded or stored, as the
    ingest job refuses them; planning stops at the first chunk past the cap."""
    spec = window_settings.window_spec(content, shape, counter or get_embedder())
    apart = marks.ranges() if marks is not None else ()
    cap = settings.knowledge_ingest_max_chunks
    chunks = chunk_document(content, spec=spec, apart=apart, turns=shape.turns, max_chunks=cap)
    if len(chunks) > cap:
        raise ValidationError(
            f"{what} makes more than the {cap} chunks one source may hold "
            "(knowledge_ingest_max_chunks); split it into several sources",
            reason="too_large",
            limit=cap,
        )
    return chunks


async def plan_text(
    content: str,
    *,
    what: str = "the content",
    marks: hidden_text.HiddenMarks | None = None,
    shape: TextShape = _NO_SHAPE,
    counter: TokenCounter | None = None,
) -> list[Chunk]:
    """`chunk_text` in a worker thread: counting a large text's tokens must not hold the
    event loop. A caller that embeds the chunks passes its embedder as `counter`, so they
    are counted by the one that embeds them."""
    return await asyncio.to_thread(
        chunk_text, content, what=what, marks=marks, shape=shape, counter=counter
    )


def rewrite_plan(
    body: KnowledgeAddInput, head: DocumentRow, turn_map: TurnMap | None, counter: TokenCounter
) -> list[Chunk]:
    """The windows a write of `body`, `head`'s own text sent again (`loom rechunk`), cuts,
    as `prepare_text` plans them: with the media type and file name of `head`'s original,
    the hidden passages the same text keeps (`_marks`), and `turn_map`, the map
    `discussion_writes.carried_maps` carries. A plan equal to the live chunks' embedding
    inputs means the write would change nothing. CPU work, as `chunk_text`."""
    return chunk_text(
        body.content,
        marks=_marks(None, head, body.content),
        shape=shape_of(body, head, turn_map),
        counter=counter,
    )


async def _storable_and_admitted(
    input: KnowledgeUpsertInput | KnowledgeAddInput, author: dict[str, str]
) -> DocumentAdmission:
    """The two checks a single-document write makes before it stores anything: the row
    is one the store can hold (`check_storable`), and no required regression suite
    holds its title and text (`document_gate.require`, 409 `CHECKS_REQUIRED`). Both
    come before the original's bytes, the embedding call and any chunk row. Returns the
    admission the document insert takes."""
    documents_repo.check_storable(
        [{**author, "org": input.org, "namespace": input.namespace, "source_uri": input.source_uri}]
    )
    return await document_gate.require(
        input.org,
        input.namespace,
        input.source_uri,
        _content_sha256(f"{input.title}\n{input.content}"),
    )


async def _duplicate_of(input: KnowledgeUpsertInput) -> str:
    """The live document under another `source_uri` with this title and content, or ''."""
    found = await knowledge_repo.find_doc_by_content_sha256(
        input.org,
        input.namespace,
        _content_sha256(f"{input.title}\n{input.content}"),
        excluding_source_uri=input.source_uri,
    )
    return str(found["source_uri"]) if found else ""


def _marks(
    hidden: hidden_text.HiddenMarks | None,
    head: DocumentRow | None,
    content: str,
    screened: screening.Screened | None = None,
) -> hidden_text.HiddenMarks | None:
    """The hidden passages a write of `content` over `head` stores: those its extraction
    marked (`hidden`, the source sync's), else the head's when the text is the same, so
    a reindex, a rechunk or a sync that sends the text again keeps them hidden; with the
    screen's (`screened`: comments, hidden elements, held placeholders) in place of the
    ones the screen made before."""
    base = hidden if hidden is not None else hidden_text.carried(head, content)
    return screening.combined(base, screened.spans, content) if screened is not None else base


def _held_chunks(chunk_marks: Sequence[hidden_text.ChunkMark] | None) -> frozenset[int]:
    """The indexes of the chunks that hold a held value's placeholder: never embedded."""
    return frozenset(i for i, m in enumerate(chunk_marks or ()) if m.reason == hidden_text.HELD)


async def screened_body[B: (KnowledgeAddInput, KnowledgeUpsertInput)](
    body: B, policy: screening.ScreenPolicy | None = None
) -> tuple[B, screening.Screened]:
    """`body` with its text, title and description as the screen stores them
    (`screening.screen_text`, under `policy`, else the deployment default). A body whose
    text was masked, held or lost a link's signature sends no original: its bytes still
    hold what the text no longer does. SecretRefusedError (422) when the policy refuses."""
    s = await screening.screen_text(
        org=body.org,
        namespace=body.namespace,
        source_uri=body.source_uri,
        content=body.content,
        title=body.title,
        description=body.description,
        policy=policy,
    )
    update: dict[str, Any] = {"content": s.content, "title": s.title, "description": s.description}
    if s.drop_original:
        update |= {"original_bytes_b64": None, "original_filename": "", "blob_content_type": ""}
    return body.model_copy(update=update), s


async def _held_rows(
    s: screening.Screened | None,
    *,
    org: str,
    namespace: str,
    source_uri: str,
    revision: int,
    chunks: Sequence[Chunk],
    author: Mapping[str, str],
    actor: str,
    at: datetime,
) -> list[dict[str, Any]]:
    """The held rows a write's text describes (`screening.held_rows`), placed in its
    windows. Inserted before the document row lands."""
    return await screening.held_rows(
        s,
        org=org,
        namespace=namespace,
        source_uri=source_uri,
        revision=revision,
        chunk_of=held_items.chunk_in(chunks),
        author=author,
        actor=actor,
        at=at,
    )


def _chunk_marks(
    marks: hidden_text.HiddenMarks | None, chunks: list[Chunk], prior: DocumentRow | None
) -> list[hidden_text.ChunkMark] | None:
    """Each chunk's mark by its overlap with `marks`' passages and the passages a person
    shows on `prior`, whose choice the new row keeps (`STICKY_COLUMNS`): a chunk cut
    without a passage the head now holds is left out of default reads, never served."""
    if marks is None:
        return None
    ranges = [(c.char_start, c.char_start + len(c.text)) for c in chunks]
    return hidden_text.chunk_marks(ranges, marks.spans, prior.hidden_visible if prior else ())


@dataclass(frozen=True)
class _Plan:
    """What a write of new text stores over one head: the revision it numbers and the
    author its rows record."""

    revision: int
    author: dict[str, str]


def _plan(
    head: DocumentRow | None,
    body: KnowledgeAddInput | _KnowledgeBulkEntry,
    stamp: dict[str, str],
    fresh_sha: str = "",
) -> _Plan:
    """The plan of writing `body` over `head` as `stamp` (the writer's authorship), once
    the source's locks let it (`_require_source_tags_kept`, `_require_source_metadata_kept`
    and `require_live_card_writer` raise). Pure: made on the read before the claim, and
    again on a head that moved since, under the claim."""
    author = _author_for(head, body.content, stamp, fresh_sha)
    if body.derived_from is not None:  # the sent list decides the class, whoever wrote the text
        author = {**author, "source_class": _class_of(stamp, body)}
    _require_source_tags_kept(head, stamp["actor"], author["actor"], body.tags)
    _require_source_metadata_kept(head, stamp["actor"], author["actor"], body.metadata)
    require_live_card_writer(body.source_uri, stamp["actor"])
    return _Plan(next_revision(head), author)


def _class_of(stamp: dict[str, str], body: KnowledgeAddInput | _KnowledgeBulkEntry) -> str:
    """`derived` for text built from the documents it names, unless the writer declared
    another downgrade; the writer's class otherwise ([] names none)."""
    declared = stamp["source_class"]
    return "derived" if body.derived_from and declared == "asserted" else declared


def _proposed(
    body: KnowledgeAddInput | _KnowledgeBulkEntry, stamp: dict[str, str], fresh_sha: str = ""
) -> write_outcome.Proposed:
    """What writing `body` as `stamp` would store, as `write_outcome.is_unchanged` compares
    it with the live document: with `derived_from`, the class the list decides
    (`_class_of`); a bulk entry carries no original."""
    source_class = _class_of(stamp, body) if body.derived_from is not None else ""
    if isinstance(body, _KnowledgeBulkEntry):
        return write_outcome.Proposed(
            title=body.title,
            content=body.content,
            description=body.description,
            tags=tuple(body.tags),
            metadata=body.metadata,
            source_class=source_class,
        )
    return write_outcome.Proposed(
        title=body.title,
        content=body.content,
        description=body.description,
        tags=tuple(body.tags),
        metadata=body.metadata,
        source_class=source_class,
        sends_original=bool(body.original_bytes_b64),
        original_sha256=fresh_sha,
        blob_content_type=body.blob_content_type.strip(),
        original_filename=body.original_filename,
    )


def settle_text(
    body: KnowledgeAddInput | _KnowledgeBulkEntry,
    head: DocumentRow | None,
    stamp: dict[str, str],
    fresh_sha: str = "",
) -> write_outcome.Settled | None:
    """`write_outcome.settle` for writing `body` over `head` as `stamp`: `unchanged` only
    for a guarded write or one that sends `derived_from` or `replaces` (its list still
    applies), since an unguarded one that sends the text the document holds means to store
    it again (a reindex, a rechunk): a window whose embedding input is unchanged keeps its
    stored vector, so only a new embedding model embeds it again."""
    # `replaces: []` counts: it ends the links the document's field declares.
    sends_link_fields = body.derived_from is not None or body.replaces is not None
    decides = body.expected_revision is not None or sends_link_fields
    unchanged = decides and write_outcome.is_unchanged(head, _proposed(body, stamp, fresh_sha))
    return write_outcome.settle(
        body.expected_revision, write_outcome.live_of(head), unchanged=unchanged
    )


async def _settled_after_head_moved(
    org: str, namespace: str, source_uri: str
) -> write_outcome.Settled:
    """The conflict of a guarded write a Postgres commit refused (`HeadMoved`): only a
    writer that takes no claim, an older build's during a rolling upgrade, moves a head
    under a claim holder. It names the head read now, sequentially consistent."""
    # not served: a write's prior row; the write serves no text
    with own_write_reads():
        head = await documents_repo.get_one(org, namespace, source_uri, include_superseded=True)
    live = write_outcome.live_of(head)
    return write_outcome.Settled("conflict", live, live.current())


@dataclass(frozen=True)
class _Embedded:
    """A text's chunks and their vectors."""

    chunks: list[Chunk]
    vectors: list[list[float]]


async def _embedded(
    embedder: Embedder,
    chunks: list[Chunk],
    *,
    org: str,
    namespace: str,
    source_uris: Sequence[str],
    copies_of: Sequence[str],
    path: ReusePath,
    reuse: bool = True,
    held: frozenset[int] = frozenset(),
) -> _Embedded:
    """A document's chunks and their vectors, in one upstream call for the windows whose
    stored vector is not reused (`vector_reuse.embed_reusing`, which reads `source_uris`
    and, in a mirror, the other sources' copies of `copies_of` first). Each window fits
    the embedder's limit by its own count, so none is cut; one past it is refused (422).
    The chunks of `held` (indexes) hold a held value's placeholder: none is embedded, and
    each takes an empty vector."""
    sent = [c for i, c in enumerate(chunks) if i not in held]
    with traced("embed.chunks", model=embedder.model_name, chunk_count=len(sent)):
        got = await vector_reuse.embed_reusing(
            org,
            namespace,
            embedder,
            embedding_texts(sent),
            source_uris=source_uris,
            copies_of=copies_of,
            path=path,
            reuse=reuse,
        )
    return _Embedded(chunks, with_held(got.vectors, len(chunks), held))


def with_held(
    vectors: Sequence[list[float]], count: int, held: frozenset[int] | set[int]
) -> list[list[float]]:
    """The vectors of the chunks not `held`, in order, with an empty one at each held
    index, `count` in all."""
    if not held:
        return list(vectors)
    got = iter(vectors)
    return [[] if i in held else next(got) for i in range(count)]


def _version_rows(
    org: str,
    namespace: str,
    body: KnowledgeAddInput | _KnowledgeBulkEntry,
    text: _Embedded,
    *,
    prior: DocumentRow | None,
    plan: _Plan,
    version: int,
    original: _Original,
    embedder: Embedder,
    now: datetime,
    access_json: str = "",
    marks: hidden_text.HiddenMarks | None = None,
    published_by: str = "",
    sticky: Mapping[str, Any] | None = None,
    tag_runs: int = 0,
) -> tuple[DocumentInsertRow, list[ChunkInsertRow]]:
    """One document version's row over `prior` (None for a new address) and its chunk
    rows, which all record the version, the plan's revision and its author, and the
    text's hidden passages (`marks`); the row keeps the write's change note and the
    person who published it from a draft. `sticky`: the sticky columns the row stores
    in place of `prior`'s (`_moved_settings`). `tag_runs`: the tag-character runs the
    screen removed, which each chunk counts among its document's hidden spans."""
    metadata = json.dumps(body.metadata, sort_keys=True)
    blob_path, blob_size, blob_content_type, original_filename = original
    # The builder sets every loom.documents column, content_sha256 included so
    # cross-URI dedup can match.
    doc_row = documents_repo.build_document_row(
        **plan.author,
        prior=prior,
        org=org,
        namespace=namespace,
        source_uri=body.source_uri,
        doc_id=str(uuid.uuid4()),
        title=body.title,
        description=body.description,
        content=body.content,
        tags=body.tags,
        metadata=metadata,
        version=version,
        ingested_at=now,
        blob_path=blob_path,
        blob_size=blob_size,
        blob_content_type=blob_content_type,
        original_filename=original_filename,
        revision=plan.revision,
        access_json=access_json,
        hidden_checked=int(marks.checked) if marks is not None else 0,
        hidden_json=marks.json() if marks is not None else "",
        change_note=body.change_note,
        published_by=published_by,
        **(sticky or {}),
    )
    chunk_rows = knowledge_repo.build_chunk_rows(
        org=org,
        namespace=namespace,
        source_uri=body.source_uri,
        title=body.title,
        chunks=text.chunks,
        contexts=[c.context for c in text.chunks],
        embeddings=text.vectors,
        tags=body.tags,
        metadata=metadata,
        doc_version=version,
        revision=plan.revision,
        doc_format="",
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
        now=now,
        author=plan.author,
        hidden=_chunk_marks(marks, text.chunks, prior),
        hidden_spans=_hidden_count(marks, prior) + tag_runs,
    )
    return doc_row, chunk_rows


def _hidden_count(marks: hidden_text.HiddenMarks | None, prior: DocumentRow | None) -> int:
    """The passages of `marks` default reads leave out of the text over `prior`."""
    visible = prior.hidden_visible if prior is not None else ()
    return sum(hidden_text.excluded(sp, visible) for sp in marks.spans) if marks else 0


@dataclass(frozen=True)
class DraftPublish:
    """A person's publish of an agent's draft: who publishes it, the draft and the version
    of it the write holds, the client it was decided through, and what the draft's dry run
    anchored each code namespace at and closed."""

    published_by: str
    draft_id: str
    draft_version: int
    channel: str
    anchor_at: Mapping[str, str]
    draft_clears: frozenset[tuple[str, str]]


@dataclass(frozen=True)
class PreparedText:
    """A text write as `prepare_text` leaves it for `commit_text`: everything it computes
    before its source's claim. A write judged a draft there is neither admitted nor
    embedded (`admission` and `text` None): a draft stores the text and the links the
    write sent, nothing embedded."""

    route: TextRoute
    # The route the review judges the write as (`document_rules.judge`): `route`, or the
    # internal route of an in-process writer.
    review_route: str
    body: KnowledgeAddInput
    # The writer's authorship (`authorship`).
    stamp: dict[str, str]
    # The source's newest row read before the claim, a deleted one included.
    prior: DocumentRow | None
    plan: _Plan
    # The sha256 of the original the write uploads; '' for none.
    fresh_sha: str
    admission: DocumentAdmission | None
    original: _Original
    text: _Embedded | None
    embedder: Embedder
    access_json: str
    now: datetime
    # The hidden passages the caller's extraction marked in the text; None for a write
    # that keeps the head's when the text is the same (`_marks`).
    hidden: hidden_text.HiddenMarks | None = None
    # The write's resolved `derived_from` and `replaces` (`link_targets.resolve`); None:
    # neither sent.
    links: LinkPlan | None = None
    # A person's publish of an agent's draft; None for any other write.
    publish: DraftPublish | None = None
    # False for a speaker erasure's rewrite: the head's original bytes, which hold the
    # removed turns, do not carry to the new version.
    carry_original: bool = True
    # The turn map the windows snap to: the caller's, or the prior's carried over its own
    # text (`discussion_writes.carried_map`); None for none.
    turn_map: TurnMap | None = None
    # What the screen made of the write's text (`screened_body`); None for a write that
    # is not screened here.
    screened: screening.Screened | None = None


@dataclass(frozen=True)
class CommitResult:
    """What `commit_text` stored: the revision, the version and the `doc_id` of the
    document's new row, the content hash of each of its chunks, and what its anchoring
    answers."""

    revision: int
    version: int
    doc_id: str
    chunk_hashes: list[str]
    anchors: AnchorOutcome


async def prepare_text(
    body: KnowledgeAddInput,
    *,
    route: TextRoute,
    stamp: dict[str, str],
    commit_guard: Callable[[], AbstractAsyncContextManager[None]] | None = None,
    permissions: access_list.AccessList = access_list.UNREAD,
    review_route: str = "",
    hidden: hidden_text.HiddenMarks | None = None,
    links: LinkPlan | None = None,
    publish: DraftPublish | None = None,
    carry_original: bool = True,
    turn_map: TurnMap | None = None,
    embed_path: ReusePath = "upsert",
    reuse_vectors: bool = True,
    screened: screening.Screened | None = None,
) -> PreparedText | write_outcome.Settled:
    """What a text write does before its source's claim, and takes none for: it reads the
    source (the read under the claim decides; this one refuses early), judges the write
    and the documents its `replaces` names (`_verdict`, as `review_route` or `route`: 423
    for new text on a repository's document; a draft's publish by a person, `publish`,
    is not judged), plans it over the source (the source's locks refuse here): refusals
    that hold whatever revision the write names come first; then it answers a guarded
    write the document already holds or whose `expected_revision` is not live
    (`write_outcome.Settled`, nothing embedded), refuses a row the store cannot hold,
    text a required regression suite holds (409 `CHECKS_REQUIRED`) and a source past the
    org's documents limit, then stores the original's new bytes (inside `commit_guard`)
    and chunks and embeds the text, its windows snapped to the turns of `turn_map`, or of
    the prior's map when the write stores the prior's own discussion text again, as the
    write path `embed_path` and reusing stored vectors unless `reuse_vectors` is false
    (`vector_reuse.embed_reusing`). A write judged a draft is checked as storable and goes
    no further. A refusal stores nothing. `screened`: what the screen made of `body`, whose
    text it is (`screened_body`): its hidden spans join the marks, and a chunk that holds a
    held value's placeholder is not embedded."""
    # not served: a write's prior row; the write serves no text
    embedder = get_embedder()
    await codes_state.refuse_width("chunks", embedder.dim)
    # Read even when nothing is live: a deleted document's revision still counts. A
    # guarded write may answer from this read, so it reads every write that landed.
    with own_write_reads() if body.expected_revision is not None else nullcontext():
        prior = await documents_repo.get_one(
            body.org, body.namespace, body.source_uri, include_superseded=True
        )
    review_route = review_route or route
    verdict = await _verdict(review_route, body, stamp, prior, publish, links)
    fresh_sha = _fresh_sha(body)
    plan = _plan(prior, body, stamp, fresh_sha)
    # Before the claim, so a refused write spends no embedding; again under it.
    await legal_holds.assert_tags_kept(
        body.org, body.namespace, {body.source_uri: (prior, body.tags)}
    )
    if settled := settle_text(body, prior, stamp, fresh_sha):
        return settled
    if verdict == "draft":
        return _prepared_draft(
            body, route, review_route, stamp, prior, plan, embedder, links, screened
        )
    # Refused or held before anything is written, the original's bytes included.
    admission = await _storable_and_admitted(body, plan.author)
    await org_quota.refuse(body.org, org_quota.DOCUMENTS, documents_repo.new_source(prior))
    carried = _original_of(prior, plan.author) if carry_original else None
    if turn_map is None:  # the prior's own text again keeps its turns, and so its windows
        turn_map = await discussion_writes.carried_map(prior, body.content, body.metadata)
    marks = _marks(hidden, prior, body.content, screened)
    with traced("chunk.text", content_len=len(body.content)):
        chunks = await plan_text(
            body.content,
            marks=marks,
            shape=shape_of(body, carried, turn_map),
            counter=embedder,
        )
    # New bytes are stored now, content-addressed; without them the prior's original
    # carries forward, so a metadata-only edit keeps the user's download.
    async with commit_guard() if commit_guard is not None else nullcontext():
        original = await _resolve_blob(
            body,
            carried,
            uploader=stamp["user_id"],  # the writer's, even when the document keeps its author
        )
    # Only a live document's address holds chunks to reuse; a new one would cost a read.
    # In a mirror, the other sources' copies of the item are read whether or not this
    # address holds a live document.
    text = await _embedded(
        embedder,
        chunks,
        org=body.org,
        namespace=body.namespace,
        source_uris=[body.source_uri] if _live_id(prior) else [],
        copies_of=[body.source_uri],
        path=embed_path,
        reuse=reuse_vectors,
        held=_held_chunks(_chunk_marks(marks, chunks, prior)),
    )
    return PreparedText(
        route=route,
        review_route=review_route,
        body=body,
        stamp=stamp,
        prior=prior,
        plan=plan,
        fresh_sha=fresh_sha,
        admission=admission,
        original=original,
        text=text,
        embedder=embedder,
        access_json=access_list.to_json(permissions),
        now=datetime.now(UTC).replace(tzinfo=None),
        hidden=hidden,
        links=links,
        publish=publish,
        carry_original=carry_original,
        turn_map=turn_map,
        screened=screened,
    )


async def _verdict(
    review_route: str,
    body: KnowledgeAddInput,
    stamp: Mapping[str, str],
    head: DocumentRow | None,
    publish: DraftPublish | None,
    links: LinkPlan | None,
) -> str:
    """The review's decision on `stamp`'s text write of `body` over `head` through
    `review_route`: its own document, then the documents its `replaces` and its text's
    frontmatter name (`document_rules.judge` raises the refusals): `publish` or `draft`. A
    write judged a draft that sends an original, or a `replaces` no draft holds
    (`drafts.holds_replaces`), is refused 403 `review_required`. A person's publish of a
    draft (`publish`) is not judged."""
    if publish is not None:
        return "publish"
    verdict = await document_rules.judge(
        review_route,
        org=body.org,
        namespace=body.namespace,
        uri=body.source_uri,
        actor=stamp["actor"],
        prior=head,
        write_tags=body.tags,
        links=links,
        text=body.content,
    )
    if verdict.decision == "draft" and (
        body.original_bytes_b64
        or not (await drafts.holds_replaces(body.org, [(body.replaces, head)]))[0]
    ):
        raise document_rules.review_required(review_route, body.namespace)
    return verdict.decision


def _prepared_draft(
    body: KnowledgeAddInput,
    route: TextRoute,
    review_route: str,
    stamp: dict[str, str],
    prior: DocumentRow | None,
    plan: _Plan,
    embedder: Embedder,
    links: LinkPlan | None,
    screened: screening.Screened | None,
) -> PreparedText:
    """A write judged a draft before its claim: storable, and neither admitted, chunked
    nor embedded; its `links` judged again under the claim."""
    documents_repo.check_storable(
        [
            {
                **plan.author,
                "org": body.org,
                "namespace": body.namespace,
                "source_uri": body.source_uri,
            }
        ]
    )
    return PreparedText(
        route=route,
        review_route=review_route,
        body=body,
        stamp=stamp,
        prior=prior,
        plan=plan,
        fresh_sha="",
        admission=None,
        original=("", 0, "", ""),
        text=None,
        embedder=embedder,
        access_json="",
        now=datetime.now(UTC).replace(tzinfo=None),
        links=links,
        screened=screened,
    )


def proposal_of(
    body: KnowledgeAddInput | _KnowledgeBulkEntry, screened: screening.Screened | None = None
) -> drafts.Proposal:
    """What a write held as a draft proposes, its link fields as sent; with `screened`, the
    screen of its text, each value held there masked (`screening.draft_text`)."""
    sources = body.derived_from
    return drafts.Proposal(
        title=body.title,
        description=body.description,
        content=screening.draft_text(screened) if screened is not None else body.content,
        tags=tuple(body.tags),
        metadata=json.dumps(body.metadata, sort_keys=True),
        change_note=body.change_note,
        expected_draft_sha256=body.expected_draft_sha256,
        replaces=tuple(body.replaces) if body.replaces is not None else None,
        derived_from=(
            json.dumps([s.model_dump() for s in sources], sort_keys=True)
            if sources is not None
            else ""
        ),
    )


async def _draft_links(
    org: str,
    namespace: str,
    stamp: Mapping[str, str],
    bodies: Sequence[KnowledgeAddInput | _KnowledgeBulkEntry],
) -> dict[str, dict[str, Any]]:
    """By source_uri, the link fields each of `bodies` that builds on its author's open
    draft (`expected_draft_sha256`) leaves out, as the draft holds them
    (`drafts.sent_links`): a write that builds on a draft keeps the draft's links, as one
    over a document keeps the document's, so it is judged, stored and published with
    them."""
    named = {
        b.source_uri: b.expected_draft_sha256
        for b in bodies
        if b.expected_draft_sha256 and (b.replaces is None or b.derived_from is None)
    }
    sent = await drafts.sent_links(org, namespace, named, stamp=stamp) if named else {}
    return {b.source_uri: _left_out(b, sent[b.source_uri]) for b in bodies if b.source_uri in sent}


def _left_out(
    body: KnowledgeAddInput | _KnowledgeBulkEntry, draft: drafts.SentLinks
) -> dict[str, Any]:
    """The link fields `body` leaves out that its `draft` holds."""
    out: dict[str, Any] = {}
    if body.replaces is None and draft.replaces is not None:
        out["replaces"] = draft.replaces
    if body.derived_from is None and draft.derived_from is not None:
        out["derived_from"] = draft.derived_from
    return out


async def _building_on_draft[B: KnowledgeAddInput](body: B, stamp: Mapping[str, str]) -> B:
    """`body` with the link fields it leaves out taken from the draft it builds on
    (`_draft_links`)."""
    kept = await _draft_links(body.org, body.namespace, stamp, [body])
    return body.model_copy(update=kept.get(body.source_uri, {}))


def _moved_settings(moved_from: DocumentRow | None, head: DocumentRow | None) -> dict[str, Any]:
    """The sticky columns a write over `head`, which is not live, takes from
    `moved_from`, the live document it replaces under another address: every one of
    them as stored, with the protection a deleted document keeps at the address when
    `moved_from` holds none (`protection.kept`). Empty for a write that replaces no
    document."""
    if moved_from is None:
        return {}
    carried = {c: getattr(moved_from, c) for c in documents_repo.STICKY_COLUMNS}
    return {**carried, **protection.kept(moved_from, head)}


async def _replaced_now(org: str, ns: str, moved_from: DocumentRow | None) -> DocumentRow | None:
    """`moved_from`, the live document a write replaces under another address, as the
    store holds it once the write has its claim: its address read again in the write's
    org and namespace, as an own write. None when the address holds no live document
    by then, or one of another writer than the row the caller read."""
    if moved_from is None:
        return None
    # not served: the settings of the document a write replaces
    now = await documents_repo.get_one(org, ns, moved_from.source_uri, own_write=True)
    return now if now is not None and now.actor == moved_from.actor else None


def _rules_changed(namespace: str) -> OverloadedError:
    """503 `rules_changed`: a write judged a draft before it embedded and publish under
    its claim has no embedding to store; a retry embeds."""
    return OverloadedError(
        mark_notes.refusal_text("rules_changed", ns=namespace),
        retry_after_s=1,
        reason="rules_changed",
    )


async def commit_text(
    p: PreparedText,
    *,
    read_version: int | None = None,
    commit_guard: Callable[[], AbstractAsyncContextManager[None]] | None = None,
    turn_map: TurnMap | None = None,
    moved_from: DocumentRow | None = None,
) -> CommitResult | write_outcome.Settled | drafts.DraftStored:
    """What a text write does inside its source's claim, which its caller holds beside
    the claim of `moved_from`'s address (this takes none): it reads the source's head
    again, refuses a head that is not `read_version` (HeadMoved, 409), judges the write
    again over that head and the documents its `replaces` names (`_verdict`, first, as
    `prepare_text` does), plans and settles it again over a head that moved since
    `prepare_text` read it (a guarded write stores nothing when it is `unchanged` or a
    `conflict` there). A write judged a `draft`
    is held for a person (`drafts.store_draft`, `unchanged` when the head holds it), and a
    publish without the embedding of an earlier draft verdict is 503 `rules_changed`;
    any other stores the chunks and the document row over that head, so the write lands
    above it with the next revision number. A guarded write whose Postgres commit is
    refused (HeadMoved) is a `conflict`. A draft's publish (`p.publish`) records the
    person as its publisher and anchors and closes as the draft's dry run did. Once the
    row is in, `turn_map` is written at the revision it landed as; without one, a write
    of a discussion head's own text carries the head's map: the one `prepare_text` read
    for the prior when the head is the prior, else the head's, read again here
    (`discussion_writes.carried_map`). `moved_from`, the live document the write
    replaces under another address, is read again here for a row stored over a head
    that is not live (`_replaced_now`): the row takes the sticky columns that document
    holds now (`_moved_settings`) and names it as the document it is built from, and
    takes none when it is no longer a live document of the same writer. A live head
    keeps its own, and nothing is read."""
    body = p.body
    org, ns, uri = body.org, body.namespace, body.source_uri
    heads = await source_claims.heads_under_claim(org, ns, {uri: p.prior})
    head = heads.rows[uri]
    await legal_holds.assert_tags_kept(org, ns, {uri: (head, body.tags)})  # a hold placed since
    over = documents_repo.version_of(head)
    if read_version is not None and over != read_version:
        raise HeadMoved(uri)
    verdict = await _verdict(p.review_route, body, p.stamp, head, p.publish, p.links)
    plan, original = p.plan, p.original
    if uri in heads.moved:
        plan = _plan(head, body, p.stamp, p.fresh_sha)
        if settled := settle_text(body, head, p.stamp, p.fresh_sha):  # its embedding goes unused
            return settled
        if not body.original_bytes_b64:  # the columns carried from the head, no I/O
            original = await _resolve_blob(
                body,
                _original_of(head, plan.author) if p.carry_original else None,
                uploader=p.stamp["user_id"],
            )
    if verdict == "draft":
        return await drafts.store_draft(
            org=org,
            namespace=ns,
            source_uri=uri,
            prior=head,
            stamp=p.stamp,
            proposal=proposal_of(body, p.screened),
            at=naive_utc_now_ms(),
        )
    if p.text is None or p.admission is None:
        raise _rules_changed(ns)
    replaced = None if _live_id(head) else await _replaced_now(org, ns, moved_from)
    doc_row, chunk_rows = _version_rows(
        org,
        ns,
        body,
        p.text,
        prior=head,
        plan=plan,
        # Stamped under the claim, once embedded: a version is the clock when its chunks
        # are written, which a delete's orphan age measures (`_retire_orphans`).
        version=documents_repo.version_past(over),
        original=original,
        embedder=p.embedder,
        now=p.now,
        access_json=p.access_json,
        marks=_marks(p.hidden, head, body.content, p.screened),
        published_by=p.publish.published_by if p.publish is not None else "",
        sticky=_moved_settings(replaced, head),
        tag_runs=p.screened.tag_runs if p.screened is not None else 0,
    )
    if turn_map is None:  # the same text at the next revision keeps the head's turns
        turn_map = (
            await discussion_writes.carried_map(head, body.content, body.metadata)
            if uri in heads.moved
            else p.turn_map
        )
    held = await screening.held_write(
        await _held_rows(
            p.screened,
            org=org,
            namespace=ns,
            source_uri=uri,
            revision=plan.revision,
            chunks=p.text.chunks,
            author=plan.author,
            actor=p.stamp["actor"],
            at=p.now,
        )
    )
    try:
        await _store_text(
            p,
            p.admission,
            doc_row,
            chunk_rows,
            head,
            commit_guard,
            built_from=_live_id(replaced or head),
            held=held,
        )
    except HeadMoved:  # `_store_text` dropped its chunks
        if body.expected_revision is None:
            raise
        return await _settled_after_head_moved(org, ns, uri)
    except (PublicationPending, documents_repo.OlderNotRetired):  # the row is in
        metrics.record_knowledge_windows(p.text.chunks[0].content_class, len(p.text.chunks))
        await discussion_writes.record_turn_map(doc_row, turn_map)
        await screening.after_stored(org, ns, {uri: (p.screened, head)})
        raise
    metrics.record_knowledge_windows(p.text.chunks[0].content_class, len(p.text.chunks))
    await discussion_writes.record_turn_map(doc_row, turn_map)
    await screening.after_stored(org, ns, {uri: (p.screened, head)})
    if p.hidden is not None:  # an extraction's or a bundle's, not the head's kept again
        hidden_reads.count_marked(p.hidden.spans, head.hidden_visible if head else ())
    anchors = await document_effects.after_publish(_stored_context(p, doc_row, head))
    return CommitResult(
        revision=plan.revision,
        version=int(doc_row["version"]),
        doc_id=str(doc_row["doc_id"]),
        chunk_hashes=[str(r["content_sha256"]) for r in chunk_rows],
        anchors=anchors,
    )


def _stored_context(
    p: PreparedText, doc_row: DocumentInsertRow, head: DocumentRow | None
) -> WriteContext:
    """The effects' view of a stored text write: a draft's publish is the person's act,
    anchored at the draft's commits and closing only the parts its dry run closed."""
    pub = p.publish
    if pub is None:
        return WriteContext.stored(
            doc_row, route=p.route, actor=p.stamp["actor"], prior=head, links=p.links
        )
    return WriteContext.stored(
        doc_row,
        route="knowledge.draft_decide",
        actor=pub.published_by,
        prior=head,
        client_channel=pub.channel,
        links=p.links,
        published_draft_id=pub.draft_id,
        anchor_at=pub.anchor_at,
        draft_clears=pub.draft_clears,
    )


async def publish_links(head: DocumentRow, links: LinkPlan, pub: DraftPublish) -> AnchorOutcome:
    """A person's publish of a draft whose text the live `head` holds, under the source's
    claim, which the caller holds: the draft's `links` applied to `head` as a rebuild
    applies them, as the person's act (`_stored_context`)."""
    ctx = WriteContext(
        head.org,
        head.namespace,
        head.source_uri,
        "knowledge.draft_decide",
        pub.published_by,
        head,
        head,
        pub.channel,
        links,
        published_draft_id=pub.draft_id,
        anchor_at=pub.anchor_at,
        draft_clears=pub.draft_clears,
    )
    return await document_effects.after_publish(ctx)


async def _store_text(
    p: PreparedText,
    admission: DocumentAdmission,
    doc_row: DocumentInsertRow,
    chunk_rows: list[ChunkInsertRow],
    head: DocumentRow | None,
    commit_guard: Callable[[], AbstractAsyncContextManager[None]] | None,
    *,
    built_from: str,
    held: screening.HeldWrite = screening.NO_HELD,
) -> None:
    """The new version's chunks and `held` rows first, then its document row over `head`,
    and only then the older versions' chunks retired: a store that fails or is busy leaves
    the current version searchable, not its chunks retired with no new version. The
    chunks of a row that did not land go before the error answers, and its held rows are
    taken back (`HeldWrite.undo`). `built_from`: the `doc_id` of the live document the row
    carries columns from, '' for none."""
    body = p.body
    try:
        async with commit_guard() if commit_guard is not None else nullcontext():
            # Inside the cleanup: a chunk insert that timed out may land later.
            with traced("ch.insert.chunks", table="loom.chunks", chunk_count=len(chunk_rows)):
                await chunk_writes.insert_chunks(chunk_rows)
            # Before the document row: a person's list of held values joins on its revision.
            await held.insert()
            with traced("ch.insert.documents", table="loom.documents"):
                await documents_repo.insert_one(
                    doc_row,
                    admission=admission,
                    # Under the Postgres authority a write of the source that committed
                    # since the head was read refuses this one (`HeadMoved`).
                    over=documents_repo.version_of(head),
                    # An address serves one document: an add replaces the one it
                    # holds, as an upsert does.
                    retire_older=True,
                    built_from=built_from,
                    chunked=True,
                )
    except BaseException as e:  # re-raised: the chunks of a write that did not land go first
        if not published_anyway(e):
            # Shielded: a cancelled request's cleanup still runs.
            await asyncio.shield(
                _drop_own_chunks(
                    body.org,
                    body.namespace,
                    [(body.source_uri, int(doc_row["version"]))],
                    e,
                    p.now,
                    p.embedder.model_name,
                )
            )
            await asyncio.shield(held.undo())
        raise


@dataclass(frozen=True)
class _Rebuilt:
    """A write that stored no text (`unchanged`) and whose `derived_from` or `replaces`
    applied."""

    settled: write_outcome.Settled
    anchors: AnchorOutcome


def _rebuilds(r: object, links: LinkPlan | None) -> bool:
    return isinstance(r, write_outcome.Settled) and r.outcome == "unchanged" and links is not None


async def _rebuild(
    body: KnowledgeAddInput,
    links: LinkPlan,
    *,
    route: TextRoute,
    review_route: str,
    stamp: dict[str, str],
) -> write_outcome.Settled | _Rebuilt | drafts.DraftStored:
    """Under the source's claim: the head read again and judged as `review_route` with
    the documents the write's `replaces` names, first, as `commit_text` judges, since a
    rebuild changes the page's links. While the head still holds the text sent, the
    write's links apply to it as the live row (a rebuild), or for a write judged a draft
    are held with that text as the author's draft (`drafts.store_draft`, `unchanged` for
    links no draft carries, a bare `replaces: []`); a guarded write over a head that
    moved settles again (`conflict`). An unguarded write over a head that now holds other
    text is HeadMoved (409, retried): its text was never embedded, so there is nothing to
    store."""
    # not served: a write's prior row; the write serves no text
    org, ns, uri = body.org, body.namespace, body.source_uri
    with own_write_reads():
        head = await documents_repo.get_one(org, ns, uri, include_superseded=True)
    verdict = await _verdict(review_route, body, stamp, head, None, links)
    settled = settle_text(body, head, stamp, _fresh_sha(body))
    if settled is None or head is None:
        raise HeadMoved(uri)
    if settled.outcome != "unchanged":
        return settled
    if verdict == "draft":
        return await drafts.store_draft(
            org=org,
            namespace=ns,
            source_uri=uri,
            prior=head,
            stamp=stamp,
            proposal=proposal_of(body),
            at=naive_utc_now_ms(),
        )
    ctx = WriteContext(org, ns, uri, route, stamp["actor"], head, head, None, links)
    return _Rebuilt(settled, await document_effects.after_publish(ctx))


def _claim_of(
    body: KnowledgeAddInput, moved_from: DocumentRow | None
) -> AbstractAsyncContextManager[None]:
    """The claim a text write of `body` holds: its source's, and with it the address of
    `moved_from`, the live document it replaces under another address. 503 `source_busy`
    when another write holds either past the wait; nothing is written then."""
    if moved_from is None:
        return source_claims.holding_source(body.org, body.namespace, body.source_uri)
    return source_claims.holding_sources(
        body.org, body.namespace, [body.source_uri, moved_from.source_uri]
    )


async def _commit_or_rebuild(
    p: PreparedText | write_outcome.Settled,
    body: KnowledgeAddInput,
    links: LinkPlan | None,
    *,
    route: TextRoute,
    stamp: dict[str, str],
    review_route: str = "",
    read_version: int | None = None,
    commit_guard: Callable[[], AbstractAsyncContextManager[None]] | None = None,
    turn_map: TurnMap | None = None,
    moved_from: DocumentRow | None = None,
) -> CommitResult | write_outcome.Settled | _Rebuilt | drafts.DraftStored:
    """`commit_text` under the source's claim, and a write that settles `unchanged` with
    links rebuilt there, judged as `review_route` ('': `route`); any other settled write
    takes no claim. A write that names `moved_from` holds that document's address with
    its own as one claim: it reads the document there and stores its sticky columns, so
    a user erasure that rewrote a name at that address waits for this write too."""
    if isinstance(p, write_outcome.Settled) and not _rebuilds(p, links):
        return p
    async with _claim_of(body, moved_from):
        r = (
            p
            if isinstance(p, write_outcome.Settled)
            else await commit_text(
                p,
                read_version=read_version,
                commit_guard=commit_guard,
                turn_map=turn_map,
                moved_from=moved_from,
            )
        )
        if links is not None and _rebuilds(r, links):
            return await _rebuild(
                body, links, route=route, review_route=review_route or route, stamp=stamp
            )
        return r


def _with_decisions[I: (KnowledgeAddInput, KnowledgeUpsertInput)](
    input: I,
) -> tuple[I, tuple[Refused, ...]]:
    """`input` with its `decisions` merged into `content` (`frontmatter.merge_decisions`),
    before the review verdict, so a draft carries them; and the items not merged, which
    only the answer names. 422 decisions_need_text when it sends decisions with no text."""
    if not input.decisions:
        return input, ()
    if not input.content.strip():
        reason = "decisions_need_text"
        raise ValidationError(mark_notes.REFUSALS[reason], reason=reason)
    merged = merge_decisions(input.content, input.decisions, home_ns=input.namespace)
    return input.model_copy(update={"content": merged.text, "decisions": []}), merged.refused


async def _decision_warnings(
    body: KnowledgeAddInput, refused: Sequence[Refused], anchors: AnchorOutcome | None, actor: str
) -> list[DecisionWarningOut]:
    """What a write answers of its `decisions`: the argument items not merged, then the
    entries its effects stored but did not link (`anchors`, None when they did not run)."""
    out = decision_links.merge_warnings_out(refused)
    if anchors is not None:
        out += await document_effects.decision_warnings_out(
            anchors,
            org=body.org,
            namespace=body.namespace,
            loom_held=not owned_outside_loom(body.source_uri, body.tags, actor),
        )
    return out


async def _unstored[A: (KnowledgeAddOutput, KnowledgeUpsertOutput)](
    answer: type[A],
    body: KnowledgeAddInput,
    r: write_outcome.Settled | _Rebuilt,
    *,
    refused: Sequence[Refused],
    actor: str,
    **own: Any,
) -> A:
    """The `answer` of an add or an upsert that stored nothing: the live document's id and
    revision and, for a conflict, the live document and the sentence for the agent; for a
    rebuild, the marks its links settled and left open. `refused`: the `decisions`
    argument items not merged, by `actor`. `own`: the fields only `answer` has (an
    upsert's `chunks_superseded`)."""
    embedder = get_embedder()
    settled = r.settled if isinstance(r, _Rebuilt) else r
    anchors = r.anchors if isinstance(r, _Rebuilt) else None
    own["decision_warnings"] = await _decision_warnings(body, refused, anchors, actor)
    if isinstance(r, _Rebuilt):
        own |= {
            "marks_cleared": r.anchors.marks_cleared,
            "marks_open": r.anchors.marks_open,
            "link_warnings": document_effects.link_warnings_out(r.anchors),
        }
    current = settled.current
    note = (
        mark_notes.conflict_note(body.source_uri, current, expected=body.expected_revision)
        if current is not None and body.expected_revision is not None
        else ""
    )
    return answer(
        doc_id=settled.live.doc_id,
        chunks_created=0,
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
        namespace=body.namespace,
        source_uri=body.source_uri,
        outcome=settled.outcome,
        revision=settled.live.revision,
        written=False,
        conflict=current is not None,
        current=current,
        note=note,
        **own,
    )


async def _drafted[A: (KnowledgeAddOutput, KnowledgeUpsertOutput)](
    answer: type[A],
    body: KnowledgeAddInput,
    d: drafts.DraftStored,
    *,
    refused: Sequence[Refused],
    **own: Any,
) -> A:
    """The `answer` of an add or an upsert held as a draft, or refused as a conflict with
    the author's drafts: nothing published, the live revision, the draft to build on and
    the sentence for the agent; a draft links nothing, so of its `decisions` only the
    argument items not merged (`refused`). `own`: the fields only `answer` has."""
    embedder = get_embedder()
    head, row = d.head, d.draft
    org, ns, uri = body.org, body.namespace, body.source_uri
    built = row if d.outcome == "draft" or d.conflict_reason == "own_draft" else None
    return answer(
        doc_id=head.doc_id,
        chunks_created=0,
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
        namespace=ns,
        source_uri=uri,
        outcome=d.outcome,
        revision=head.revision,
        written=False,
        conflict=d.outcome == "conflict",
        current=head.current() if d.outcome == "conflict" else None,
        note=drafts.stored_note(body.source_uri, d),
        marks_open=await anchoring_app.marks_open(org, ns, uri) if d.outcome == "draft" else [],
        draft_id=built.draft_id if built is not None else "",
        content_sha256=built.content_sha256 if built is not None else "",
        last_decision=drafts.stored_decision(d),
        decision_warnings=decision_links.merge_warnings_out(refused),
        **own,
    )


def _upsert_stamp(
    input: KnowledgeUpsertInput, stamp: dict[str, str] | None, *, author: str, drafted_by: str
) -> tuple[KnowledgeUpsertInput, dict[str, str]]:
    """The authorship an upsert stores: `stamp`, else the caller's, with the drafter's agent,
    and for a source worker's turn the sync worker's actor and the subject in its metadata."""
    stamp = dict(stamp) if stamp is not None else authorship(input)
    if drafted_by:
        stamp["agent"] = drafted_by
    if author:
        stamp["actor"] = SYNC_WORKER_ACTOR
        input = input.model_copy(
            update={"metadata": {**input.metadata, "source_worker_subject": author}}
        )
    return input, stamp


async def handle_knowledge_upsert(
    input: KnowledgeUpsertInput,
    *,
    read_version: int | None = None,
    permissions: access_list.AccessList = access_list.UNREAD,
    commit_guard: Callable[[], AbstractAsyncContextManager[None]] | None = None,
    author: str = "",
    duplicate_hints: bool = True,
    review_route: str = "",
    hidden: hidden_text.HiddenMarks | None = None,
    turn_map: TurnMap | None = None,
    drafted_by: str = "",
    stamp: dict[str, str] | None = None,
    carry_original: bool = True,
    moved_from: DocumentRow | None = None,
    embed_path: ReusePath = "upsert",
    reuse_vectors: bool = True,
    screen_policy: screening.ScreenPolicy | None = None,
    screened: screening.Screened | None = None,
    rewrite: bool = False,
) -> KnowledgeUpsertOutput:
    """Insert new chunks for `source_uri`; soft-supersede prior chunks.

    Used when an upstream source changes after initial ingestion. Searches
    return the new content by default; superseded chunks remain queryable
    with explicit `include_superseded=true`.

    Dedup is warn-don't-block: a canonical sha256 over content+title and
    over each chunk surfaces `duplicate_of_uri` (a live doc under a
    different `source_uri` with the same doc hash) and
    `duplicate_chunk_count` (newly-inserted chunks whose hash already
    lives under a different source_uri).

    The write is chunked and embedded first (`prepare_text`), then stored under the
    source's claim over the head read there (`commit_text`). With `expected_revision` it
    stores nothing when the document already holds what it sends (`unchanged`) or its
    live revision is another (`conflict`).

    `read_version`: the version an in-process caller built `input` from (a reindex, a
    rechunk); a source written since refuses the write under either authority
    (HeadMoved, 409), so the caller's copy never replaces a newer write.

    `permissions`: a mirrored document's permission list, for the sync's turn to pass;
    never a field of the op, so no request writes one.

    `commit_guard`: an internal source authority check held through storage writes,
    reacquired after embedding so a retired connection cannot publish late content.

    `author`: the worker subject whose proved turn of an assigned source uploads the
    document, for `source_worker_turns` alone to pass; never a field of the op, so no other
    request writes as the sync worker. The row's actor is then `SYNC_WORKER_ACTOR`, whatever
    the token, and its metadata names the subject (`source_worker_subject`).

    `duplicate_hints`: false for a sync write, whose answer no caller reads: it runs
    neither read over the namespace's hashes and answers no hint, so its reads do not
    grow with what other writers stored there. Never a field of the op.

    `review_route`: the internal route (`document_review.ROUTES`) an in-process writer's
    review judges the write as; '' judges it as `knowledge.upsert`. Never a field of the op.

    `hidden`: the hidden passages an extraction marked in `input.content`, for the source
    sync and an instance import to pass, counted once stored; None keeps the head's when
    the text is the same. Never a field of the op.

    `turn_map`: the turn map of a meeting or chat item the source sync writes
    (`discussion_writes.write_item`), which its windows snap to, stored after the row at
    the revision it lands as; None carries the head's when the text is the same. Never a
    field of the op.

    `drafted_by`: the agent an in-process drafter stamps on what it writes
    (`drafts.CODE_DRAFT_AGENT` for `code_drafts.write_code_draft`), whatever the token's
    agent; the actor stays the caller's. Never a field of the op, so no request sets it.

    `stamp`: the authorship an in-process rewrite stores (a speaker erasure's rewrite keeps
    the head's identity and writes as `process:erasure`); None stamps the caller's
    (`authorship`). Never a field of the op, and refused beside `author`.

    `carry_original`: false for a speaker erasure's rewrite, whose new version serves no
    original download (the head's bytes hold the removed turns). Never a field of the op.

    `moved_from`: the live document of the same org and namespace this write replaces
    under another address, for the repository documents leg to pass: the write holds
    that address with its own as one claim (503 `source_busy` when another write holds
    either), and a write at an address that holds no live document reads it again under
    the claim and stores the sticky columns (`STICKY_COLUMNS`) it then holds, none when
    it is no longer a live document of the same writer, and a live document at the
    address keeps its own. The
    caller leaves out a document that was under legal hold, or that an erasure waited
    on, when it read the namespace's holds, and sends no `hidden`. Never a field of the
    op, so no request copies another document's settings.

    `embed_path`: the write path an in-process writer embeds as (`vector_reuse.ReusePath`,
    a metric label). `reuse_vectors`: false for a writer that must embed its text again
    whatever its chunks hold; by default a window whose embedding input the namespace's
    live chunks hold under the same model keeps that vector. Neither is a field of the op.

    `screen_policy`: the secret policy of the source a sync or a source worker writes
    for (`screening.policy_for`); None applies the deployment default. The text, title
    and description are screened before anything else reads them (`screened_body`), and
    `hidden` and `turn_map` are carried onto the screened text. `screened`: the screen a
    caller already ran, whose text, title and description `input` sends (a source
    worker's put hashes what the write stores). `rewrite`: an internal rewrite of a
    stored document (a speaker erasure's, a rechunk's, a reindex's, an instance
    import's), screened with no `screen_policy` under that of the source its tags name,
    where a refuse policy masks (`screening.owner_policy`). None is a field of the op.
    """
    if stamp is not None and author:
        raise ValueError("stamp and author are exclusive")
    if moved_from is not None and (
        not _live_id(moved_from)
        or (moved_from.org, moved_from.namespace) != (input.org, input.namespace)
    ):
        raise ValueError("moved_from names a live document of the write's org and namespace")
    input = input.model_copy(update={"metadata": folded_metadata(input)})
    input, refused = _with_decisions(input)
    input, stamp = _upsert_stamp(input, stamp, author=author, drafted_by=drafted_by)
    input = await _building_on_draft(input, stamp)
    if screened is None:
        if screen_policy is None and rewrite:
            screen_policy = await screening.owner_policy(input.org, input.namespace, input.tags)
        input, screened = await screened_body(input, screen_policy)
    hidden, turn_map = screened.remapped(hidden), screened.turn_map(turn_map)
    carry_original = carry_original and not screened.drop_original
    org, ns, uri = input.org, input.namespace, input.source_uri
    links = await link_targets.resolve(
        org, ns, uri, derived_from=input.derived_from, replaces=input.replaces, tags=input.tags
    )
    p = await prepare_text(
        input,
        route="knowledge.upsert",
        stamp=stamp,
        commit_guard=commit_guard,
        permissions=permissions,
        review_route=review_route,
        hidden=hidden,
        links=links,
        carry_original=carry_original,
        turn_map=turn_map,
        embed_path=embed_path,
        reuse_vectors=reuse_vectors,
        screened=screened,
    )
    duplicate_of_uri, superseded_count = "", 0
    if isinstance(p, PreparedText) and p.text is not None:  # a draft publishes nothing
        duplicate_of_uri = await _duplicate_of(input) if duplicate_hints else ""
        superseded_count = await knowledge_repo.count_active_for_doc(org, ns, uri)
    r = await _commit_or_rebuild(
        p,
        input,
        links,
        route="knowledge.upsert",
        stamp=stamp,
        review_route=review_route,
        read_version=read_version,
        commit_guard=commit_guard,
        turn_map=turn_map,
        moved_from=moved_from,
    )
    if isinstance(r, drafts.DraftStored):
        return await _drafted(KnowledgeUpsertOutput, input, r, refused=refused, chunks_superseded=0)
    if not isinstance(r, CommitResult):
        return await _unstored(
            KnowledgeUpsertOutput,
            input,
            r,
            refused=refused,
            actor=stamp["actor"],
            chunks_superseded=0,
        )
    assert isinstance(p, PreparedText)  # a commit came from a prepared write
    await _retire_overtaken(org, ns, {uri: r.version}, p.now, p.embedder.model_name)
    duplicate_chunk_count = (
        await knowledge_repo.count_matching_chunk_hashes(
            org, ns, r.chunk_hashes, excluding_source_uri=uri
        )
        if duplicate_hints
        else 0
    )
    return KnowledgeUpsertOutput(
        doc_id=r.doc_id,
        chunks_created=len(r.chunk_hashes),
        chunks_superseded=superseded_count,
        embedding_model=p.embedder.model_name,
        embedding_dim=p.embedder.dim,
        duplicate_of_uri=duplicate_of_uri,
        duplicate_chunk_count=duplicate_chunk_count,
        namespace=ns,
        source_uri=uri,
        outcome="published",
        revision=r.revision,
        written=True,
        anchor_warnings=document_effects.warnings_out(r.anchors),
        properties_skipped=r.anchors.properties_skipped,
        link_warnings=document_effects.link_warnings_out(r.anchors),
        decision_warnings=await _decision_warnings(input, refused, r.anchors, stamp["actor"]),
        marks_cleared=r.anchors.marks_cleared,
        marks_open=r.anchors.marks_open,
        note=mark_notes.warnings_note(r.anchors.warnings),
    )


async def handle_knowledge_add(input: KnowledgeAddInput) -> KnowledgeAddOutput:
    """Store a document's text: chunked and embedded first (`prepare_text`), then stored
    under the source's claim over the head read there (`commit_text`); with
    `expected_revision`, only over that live revision. An earlier version at the
    address is retired, as an upsert retires it."""
    input = input.model_copy(update={"metadata": folded_metadata(input)})
    input, refused = _with_decisions(input)
    stamp = authorship(input)
    input = await _building_on_draft(input, stamp)
    input, screened = await screened_body(input)
    org, ns, uri = input.org, input.namespace, input.source_uri
    links = await link_targets.resolve(
        org, ns, uri, derived_from=input.derived_from, replaces=input.replaces, tags=input.tags
    )
    p = await prepare_text(
        input,
        route="knowledge.add",
        stamp=stamp,
        links=links,
        carry_original=not screened.drop_original,
        screened=screened,
    )
    r = await _commit_or_rebuild(p, input, links, route="knowledge.add", stamp=stamp)
    if isinstance(r, drafts.DraftStored):
        return await _drafted(KnowledgeAddOutput, input, r, refused=refused)
    if not isinstance(r, CommitResult):
        return await _unstored(KnowledgeAddOutput, input, r, refused=refused, actor=stamp["actor"])
    assert isinstance(p, PreparedText)  # a commit came from a prepared write
    await _retire_overtaken(org, ns, {uri: r.version}, p.now, p.embedder.model_name)
    return KnowledgeAddOutput(
        doc_id=r.doc_id,
        chunks_created=len(r.chunk_hashes),
        embedding_model=p.embedder.model_name,
        embedding_dim=p.embedder.dim,
        namespace=ns,
        source_uri=uri,
        outcome="published",
        revision=r.revision,
        written=True,
        anchor_warnings=document_effects.warnings_out(r.anchors),
        properties_skipped=r.anchors.properties_skipped,
        link_warnings=document_effects.link_warnings_out(r.anchors),
        decision_warnings=await _decision_warnings(input, refused, r.anchors, stamp["actor"]),
        marks_cleared=r.anchors.marks_cleared,
        marks_open=r.anchors.marks_open,
        note=mark_notes.warnings_note(r.anchors.warnings),
    )


# ============================================================
# knowledge.delete — per-(namespace, source_uri) soft-delete
# ============================================================


async def handle_knowledge_delete(
    input: KnowledgeDeleteInput, *, review_route: str = "knowledge.delete"
) -> KnowledgeDeleteOutput:
    """Tombstone a live document, chunks or none; its publication retires the older chunk
    versions, and once its row is in the ones a write stored after that retirement go
    too, and are counted (`_retire_late_chunks`). A source with no document row has its
    chunks older than the orphan age retired (`_retire_orphans`), and answers how many.
    deleted=False for a source with nothing, one with no document row whose chunks are
    all younger than the orphan age, one already deleted with no active chunks, or none
    up to its tombstone (a newer ingest's still to commit; only its leftover datasets
    go), or one a write that takes no claim wrote again meanwhile (`_retire_leftovers`);
    an already-deleted source with leftover chunks has them retired up to its tombstone
    and answers deleted=True when any were.
    The delete holds the source's claim from its first read to its last retirement, and
    every read is sequentially consistent, as a restore's are, so a delete right after a
    write sees it on any replica. Under the Postgres authority the document read is not:
    the source's head answers for the caller's own write (`own_write` of
    `documents.get_many_by_uris`). With `expected_revision` a live document at another
    revision is kept and answered as a `conflict`. An agent's delete of a protected
    document is refused (423); `review_route` is the internal route
    (`document_review.ROUTES`) an in-process deleter is judged as. Never a field of the op.
    A live source's schema card is deleted by its cards writer alone (`LIVE_CARD_LOCKED`).
    """
    require_live_card_writer(input.source_uri, writer_actor())
    await legal_holds.assert_not_held(input.org, input.namespace, [input.source_uri], verb="delete")
    with own_write_reads():
        async with source_claims.holding_source(input.org, input.namespace, input.source_uri):
            return await _delete(input, review_route)


# What the document store raises when it refuses a tombstone before it writes anything: a
# head that moved since its read, an erasure of the document, a legal hold placed since the
# call's check, or holds it could not read. Such a removal removed nothing, so under the
# Postgres authority its governance record is dropped (`removed_nothing`).
STORE_REFUSALS: Final = (HeadMoved, DocumentErased, LegalHoldError, HoldsUnreadableError)


def _removal(path: str, org: str, namespace: str, uris: list[str]) -> Any:
    """The governance removal of the sources at `uris`, named by their address hashes (a
    record per page of them); a Postgres-held head writes its records in the tombstone's
    commit, and a removal that writes before that commit, or makes none, writes them first
    (`governance_journal.record_pending`)."""
    return governance_journal.removal(
        path,
        org=org,
        namespace=namespace,
        body=governance_journal.paged("addresses", [address_sha256(u) for u in uris]),
        actor=writer_actor(),
        in_pg_commit=pg.enabled(),
    )


def _delete_answer(
    doc: DocumentRow | None, *, deleted: bool, chunks: int, cleared: list[MarkRef] | None = None
) -> KnowledgeDeleteOutput:
    """`knowledge.delete`'s answer: `deleted` when it deleted anything, else `unchanged`,
    with the live revision of `doc`, the source's head the delete read last (0 after a
    delete), and the marks its tombstone closed (`cleared`)."""
    outcome: write_outcome.ChangeOutcome = "deleted" if deleted else "unchanged"
    return KnowledgeDeleteOutput(
        deleted=deleted,
        chunks_tombstoned=chunks,
        outcome=outcome,
        revision=0 if deleted else write_outcome.live_of(doc).revision,
        written=write_outcome.written(outcome),
        marks_cleared=cleared or [],
    )


def _delete_conflict(current: write_outcome.DocumentCurrent) -> KnowledgeDeleteOutput:
    """`knowledge.delete`'s answer when the live revision, `current`, is not the one it
    named: the document is kept."""
    return KnowledgeDeleteOutput(
        deleted=False,
        chunks_tombstoned=0,
        outcome="conflict",
        revision=current.revision,
        written=False,
        conflict=True,
        current=current,
    )


async def _delete(input: KnowledgeDeleteInput, review_route: str) -> KnowledgeDeleteOutput:
    # not served: a write's prior row; the write serves no text
    now = datetime.now(UTC).replace(tzinfo=None)

    active = await knowledge_repo.count_active_for_doc(
        input.org,
        input.namespace,
        input.source_uri,
    )

    # The doc row regardless of chunk count: a doc whose chunks were never embedded still
    # needs its tombstone, or it lingers in the Documents list.
    doc = await documents_repo.get_one(
        input.org,
        input.namespace,
        input.source_uri,
        include_superseded=True,
        own_write=True,
    )
    live = write_outcome.live_of(doc)
    if live.exists and (current := write_outcome.guard(input.expected_revision, live)):
        return _delete_conflict(current)
    if doc is None and active == 0:
        return _delete_answer(doc, deleted=False, chunks=0)
    if doc is not None and doc.superseded_at is None:
        await document_rules.judge(
            review_route,
            org=input.org,
            namespace=input.namespace,
            uri=input.source_uri,
            actor=document_rules.review_actor(),
            prior=doc,
        )
    # Recorded once the source holds something to delete and the delete is allowed: a
    # conflict, a missing source or a refusal writes no record.
    async with _removal("knowledge.delete", input.org, input.namespace, [input.source_uri]):
        return await _delete_found(input, doc, active, now)


async def _delete_found(
    input: KnowledgeDeleteInput, doc: DocumentRow | None, active: int, now: datetime
) -> KnowledgeDeleteOutput:
    """`_delete` of a source with a document row or `active` chunks, once judged, inside
    its removal."""
    # not served: a write's prior row; the write serves no text
    if doc is None or doc.superseded_at is not None:
        # No tombstone to commit, whose transaction would carry the record: it goes first.
        await governance_journal.record_pending()
    if doc is None:
        # No document, chunks left (a failed write's cleanup that failed too, a crash, a
        # TTL that took the row): those old enough to belong to no write still to commit go.
        old = await _retire_orphans(input.org, input.namespace, [input.source_uri], now)
        n = old.get(input.source_uri, 0)
        return _delete_answer(doc, deleted=n > 0, chunks=n)

    # Re-delete of an already-deleted doc: deleted=False lets callers
    # distinguish a real first delete from a re-ask on something gone.
    if active == 0 and doc.superseded_at is not None:
        # A snapshot an earlier delete could not reach (one an approval wrote as it
        # ran, or one N-1 left) goes now; one catalog read when there is none.
        await datasets_repo.forget_published(
            input.org, input.namespace, {input.source_uri: doc.version}
        )
        return _delete_answer(doc, deleted=False, chunks=0)

    cleared: list[MarkRef] = []
    if doc.superseded_at is None:
        # The tombstone retires the chunks once it is the source's head, so a delete
        # that loses the head to another write leaves that write's chunks alone.
        tombstone = documents_repo.version_past(doc.version)
        try:
            await documents_repo.insert_one(
                documents_repo.build_document_row(doc, version=tombstone, superseded_at=now),
                admission=NO_NEW_TEXT,
                over=doc.version,
                retire_older=True,
            )
        except PublicationPending:  # committed: its datasets go now, as on success
            await datasets_repo.forget_published(
                input.org, input.namespace, {input.source_uri: doc.version}
            )
            raise
        except STORE_REFUSALS as refused:
            # The tombstone was refused before it wrote anything: no record.
            governance_journal.removed_nothing()
            if not isinstance(refused, HeadMoved) or input.expected_revision is None:
                raise
            moved = await _settled_after_head_moved(input.org, input.namespace, input.source_uri)
            return _delete_conflict(moved.live.current())
        effects = await document_effects.after_delete(
            WriteContext.deleted(doc, route="knowledge.delete", actor=writer_actor())
        )
        late = await _retire_late_chunks(input.org, input.namespace, {input.source_uri: tombstone})
        active += late.get(input.source_uri, 0)
        cleared = effects.marks_cleared
    elif active > 0:
        # Counted by what went: a newer write's chunks, still to commit, stay.
        left = await _retire_leftovers(input.org, input.namespace, input.source_uri)
        if left is None:  # written again meanwhile: nothing of it is deleted
            again = await documents_repo.get_one(
                input.org, input.namespace, input.source_uri, own_write=True
            )
            return _delete_answer(again, deleted=False, chunks=0)
        active = left
    # Unserved once the document is gone; deleted without waiting.
    await datasets_repo.forget_published(
        input.org, input.namespace, {input.source_uri: doc.version}
    )

    # A re-ask on a deleted source whose only chunks are a newer write's still to commit
    # deleted nothing, as `active == 0` above.
    deleted = doc.superseded_at is None or active > 0
    return _delete_answer(doc, deleted=deleted, chunks=active, cleared=cleared)


# ============================================================
# knowledge.update_metadata — title / description / tags edit
# ============================================================


async def _carry_and_edit(
    live: DocumentRow, row: DocumentInsertRow, admission: DocumentAdmission, *, rechunked: bool
) -> None:
    """A metadata edit of an ingested document, under the source's claim (which an
    ingest's publish and a dataset approval take too): its datasets are carried to the
    new version first, so the edit keeps serving them and no approval lands between the
    carry and the row. `rechunked`: the edit copied the revision's chunks to the row's
    version (re-flagged), so the older versions' chunks are retired."""
    org, ns, uri = live.org, live.namespace, live.source_uri
    version = int(row["version"])
    documents_repo.check_storable([row])  # refused before the datasets are carried
    await datasets.carry(org, ns, uri, live.version, version)
    try:
        await documents_repo.insert_one(
            row,
            admission=admission,
            over=live.version,
            retire_older=rechunked,
            chunked=rechunked,
        )
    except BaseException as e:  # re-raised: an edit that did not land forgets them
        if not published_anyway(e):
            # Shielded: a cancelled request's cleanup still runs.
            await asyncio.shield(datasets_repo.forget(org, ns, [uri], only=version))
        raise


def _not_found(input: KnowledgeUpdateMetadataInput) -> Exception:
    from fastapi import HTTPException

    return HTTPException(
        status_code=404,
        detail={
            "code": "NOT_FOUND",
            "message": (
                f"no live document with source_uri={input.source_uri!r} "
                f"in {input.org}/{input.namespace}"
            ),
        },
    )


async def _masked_heads(input: KnowledgeUpdateMetadataInput, row: DocumentRow) -> dict[str, str]:
    """The new title and description the edit sends, screened as a write's are: each
    value masked, never held, but one an allow pattern of the source `row` is of
    (`screening.owner_policy`) matches whole; off the event loop, and nothing read when
    the edit sends neither."""
    edited = {"title": input.title, "description": input.description}
    sent = {k: v for k, v in edited.items() if v is not None}
    if not sent:
        return {}
    allow = (await screening.owner_policy(row.org, row.namespace, row.tags)).allow
    return dict(zip(sent, await screening.masked_all(list(sent.values()), allow), strict=True))


def _edits(
    input: KnowledgeUpdateMetadataInput,
    row: DocumentRow,
    heads: Mapping[str, str],
    shield: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], bool]:
    """The title, description, tags, automatic-anchor switch, content-check switch and
    protection the edit leaves on `row` (None keeps the stored one; `heads`, the new title
    and description masked by `_masked_heads`; `shield`, the protection columns
    `protection.protection_fields` answered), and whether any changed. A change of a
    sync-written document's `source:*` tags is refused (`_require_source_tags_kept`)."""
    off = row.auto_anchors_off if input.auto_anchors is None else int(not input.auto_anchors)
    check_off = row.check_off if input.check is None else int(not input.check)
    stored = {
        "title": row.title,
        "description": row.description,
        "tags": list(row.tags),
        "auto_anchors_off": row.auto_anchors_off,
        "check_off": row.check_off,
        **protection.columns_of(row),
    }
    edited: dict[str, Any] = {
        **stored,
        **heads,
        "tags": list(row.tags if input.tags is None else input.tags),
        "auto_anchors_off": off,
        "check_off": check_off,
        **(shield or {}),
    }
    _require_source_tags_kept(row, writer_actor(), row.actor, edited["tags"])
    return edited, edited != stored


async def _title_admission(edited: dict[str, Any], row: DocumentRow) -> DocumentAdmission:
    """A changed title is new text under the address, which a required regression suite
    holds; a description or tag edit keeps the head's hash and passes."""
    return await document_gate.require(
        row.org, row.namespace, row.source_uri, _content_sha256(f"{edited['title']}\n{row.content}")
    )


def _refuse_ingested_reindex(input: KnowledgeUpdateMetadataInput, row: DocumentRow) -> None:
    """422 for a reindex of an ingested document: its chunks were cut from the extracted
    artifact (keys, lines, blocks), and re-cutting the rendered text would turn it into
    a text document. A synced document a recheck stamped with its job's id keeps its
    text chunks, so the test is the format."""
    if input.reindex and row.format:
        raise ValidationError(
            "this document was ingested from a file: ingest it again (knowledge.ingest)"
            " to re-index it with the new title and description"
        )


@dataclass(frozen=True)
class _Edit:
    """What a metadata edit did under the source's claim."""

    # The document as the claim read it.
    live: DocumentRow
    edited: dict[str, Any]
    changed: bool
    # The version a reindex rewrites over: the edit's new row's, else `live`'s.
    version: int
    # The edit committed and its row is still owed to ClickHouse (Postgres authority).
    pending: PublicationPending | None = None
    # The edit stored nothing: `unchanged`, or a `conflict` with `expected_revision`.
    settled: write_outcome.Settled | None = None
    # What the stored row's effects did to the document's anchors and marks.
    anchors: AnchorOutcome | None = None
    # The call's `confirm`: on a conflict, nothing of the call was written.
    confirmed: marks_confirm.ConfirmPlan | None = None
    # The call's `hidden_visible`, planned over `live`: set only once the edit's row is
    # stored (published or still owed).
    shown: hidden_visible.VisibleEdit | None = None


async def _shown_plan(
    input: KnowledgeUpdateMetadataInput, live: DocumentRow
) -> hidden_visible.VisibleEdit | None:
    """The call's `hidden_visible` over `live`, planned from the chunks its revision
    serves: nothing is written yet."""
    # not served: the chunks' text is only located in the head's text, to flag them
    if input.hidden_visible is None:
        return None
    chunks = await knowledge_repo.revision_chunks(
        live.org,
        live.namespace,
        live.source_uri,
        revision=live.revision,
        upto_version=live.version,
        content=True,
    )
    return hidden_visible.plan_visible(
        live, input.hidden_visible, chunks, by=writer_actor(), at=naive_utc_now_ms()
    )


async def _store_edit(
    live: DocumentRow,
    row: DocumentInsertRow,
    admission: DocumentAdmission,
    flags: knowledge_repo.ChunkFlags | None,
) -> None:
    """The edit's row over `live`, after the revision's chunks re-flagged at its version
    when `flags` is set; those chunks go again when the row did not land."""
    org, ns, uri, version = live.org, live.namespace, live.source_uri, int(row["version"])
    rechunked = flags is not None
    try:
        if flags is not None and not await chunk_writes.copy_revision(
            org,
            ns,
            uri,
            revision=live.revision,
            upto_version=live.version,
            to_namespace=ns,
            to_version=version,
            to_revision=live.revision,
            flags=flags,
        ):
            raise BackendUnavailableError(
                "the re-marked chunks did not all land", operation="knowledge.update_metadata"
            )
        if live.ingestion_id:
            await _carry_and_edit(live, row, admission, rechunked=rechunked)
        else:
            await documents_repo.insert_one(
                row,
                admission=admission,
                over=live.version,
                retire_older=rechunked,
                chunked=rechunked,
            )
    except BaseException as e:
        if rechunked and not published_anyway(e):
            # Shielded: a cancelled request's cleanup still runs.
            await asyncio.shield(
                _drop_own_chunks(
                    org, ns, [(uri, version)], e, naive_utc_now_ms(), get_embedder().model_name
                )
            )
        raise


async def store_edits(
    lives: Sequence[DocumentRow],
    rows: Sequence[DocumentInsertRow],
    admission: DocumentAdmission,
    *,
    route: str,
    actor: str,
) -> None:
    """One namespace's tag rewrites of sync and repository copies, each row over its head
    in `lives` (the same order), under the sources' claims: every revision's chunks copied
    to its row's version with the row's tags first, in one statement, then the rows in one
    insert that retires the older chunk versions, then their effects as `route` by `actor`.
    No text is embedded. No head is an ingested document, whose edit carries its datasets
    (`_carry_and_edit`): the caller leaves one out. The copies of a write that did not
    land go again; a write left to the publication worker (`PublicationPending`) runs no
    effects here."""
    if not rows:
        return
    org, ns = lives[0].org, lives[0].namespace
    moves = [
        knowledge_repo.RevisionMove(
            live.source_uri, live.revision, live.version, int(row["version"]), list(row["tags"])
        )
        for live, row in zip(lives, rows, strict=True)
    ]
    try:
        if not await chunk_writes.copy_revisions(org, ns, moves):
            raise BackendUnavailableError("the retagged chunks did not all land", operation=route)
        await documents_repo.insert_many(
            list(rows),
            admission=admission,
            over={live.source_uri: live.version for live in lives},
            retire_older={live.source_uri for live in lives},
            chunked=True,
        )
    except BaseException as e:
        if not published_anyway(e):
            own = [(m.source_uri, m.to_version) for m in moves]
            # Shielded: a cancelled pass's cleanup still runs.
            await asyncio.shield(
                _drop_own_chunks(org, ns, own, e, naive_utc_now_ms(), get_embedder().model_name)
            )
        raise
    await document_effects.after_publish_many(
        [
            WriteContext.stored(row, route=route, actor=actor, prior=live)
            for live, row in zip(lives, rows, strict=True)
        ]
    )


async def _confirm_plan(
    input: KnowledgeUpdateMetadataInput, live: DocumentRow
) -> marks_confirm.ConfirmPlan:
    """The call's `confirm` over `live`, planned: nothing is written yet."""
    actor = acting_actor()
    return await marks_confirm.plan_confirm(
        live,
        [
            marks_confirm.ConfirmEntry(
                i, c.section, c.seen_commit, c.seen_source, c.mark_id, c.seen_decision
            )
            for i, c in enumerate(input.confirm or [])
        ],
        note=input.note,
        actor=actor,
        channel=client_channel.resolve(input.client_channel, actor=actor),
        at=naive_utc_now_ms(),
    )


async def _edit_under_claim(
    input: KnowledgeUpdateMetadataInput,
    existing: DocumentRow,
    masked_heads: Mapping[str, str],
    admission: DocumentAdmission | None,
    links: LinkPlan | None,
) -> _Edit:
    """The edit inside the source's claim, which the caller holds: the document read
    again (404 once nothing is live, 422 for a reindex once an ingest published it), the
    edit made again over it (the source's locks refuse first), settled (`unchanged` with
    nothing to change, reindex or link, then a `conflict` with `expected_revision`), the
    `confirm` planned, and its row stored over it when anything changed, then the
    confirm: a refused or conflicting confirm, or a row the head refuses, writes nothing
    of the call. `masked_heads`: the new title and description `_masked_heads` gave for
    `existing`, masked again only when the live row names another source. `admission`:
    the suites' answer for the edit of `existing`, read again when the document moved
    since. `links`: the resolved `replaces`, applied to the live row when nothing else
    changed."""
    org, ns, uri = input.org, input.namespace, input.source_uri
    heads = await source_claims.heads_under_claim(org, ns, {uri: existing})
    live = heads.rows[uri]
    if live is None or live.superseded_at is not None:
        raise _not_found(input)
    _refuse_ingested_reindex(input, live)
    actor = document_rules.review_actor()
    channel = client_channel.resolve(input.client_channel, actor=actor)
    shield = await protection.protection_fields(
        input, live, actor=actor, channel=channel, at=naive_utc_now_ms()
    )
    if source_name_of(live.tags) != source_name_of(existing.tags):  # other allow patterns
        masked_heads = await _masked_heads(input, live)
    edited, changed = _edits(input, live, masked_heads, shield)
    shown = await _shown_plan(input, live)
    if shown is not None:
        edited |= shown.fields
        changed = changed or bool(shown.fields) or shown.flags is not None
    await legal_holds.assert_tags_kept(
        org, ns, {uri: (live, edited["tags"])}
    )  # a hold placed since
    settled = write_outcome.settle(
        input.expected_revision,
        write_outcome.live_of(live),
        unchanged=not changed and not input.reindex and not input.confirm and links is None,
    )
    if settled is not None:
        return _Edit(live, edited, changed, live.version, settled=settled)
    # A person passes; an agent's edit or confirm of a protected document, or a
    # `replaces` naming one, is refused.
    await document_rules.judge(
        "knowledge.update_metadata",
        org=org,
        namespace=ns,
        uri=uri,
        actor=actor,
        prior=live,
        confirm=bool(input.confirm),
        links=links,
    )
    if changed and (admission is None or uri in heads.moved):
        admission = await _title_admission(edited, live)  # refused before the confirm
    confirmed = await _confirm_plan(input, live) if input.confirm else None
    conflict = confirmed is not None and confirmed.conflict
    if not changed or conflict:
        # no row: no version piles up for an applied edit, and a conflicting confirm
        # writes nothing of the call (`apply` skips its plan)
        await marks_confirm.apply(confirmed)
        anchors = None
        if links is not None and not conflict:  # after the confirm: the effects read marks
            anchors = await _relinked(input, live, links)
        return _Edit(live, edited, changed, live.version, anchors=anchors, confirmed=confirmed)
    assert admission is not None  # read above for every changed edit
    version = documents_repo.version_past(live.version)
    row = documents_repo.build_document_row(live, version=version, **edited)
    pending: PublicationPending | None = None
    try:
        await _store_edit(live, row, admission, shown.flags if shown else None)
    except PublicationPending as e:  # committed: the confirm, the audits and a reindex still run
        pending = e
    except HeadMoved:  # neither the row nor the confirm is written
        if input.expected_revision is None:
            raise
        settled = await _settled_after_head_moved(org, ns, uri)
        return _Edit(live, edited, changed, live.version, settled=settled)
    await marks_confirm.apply(confirmed)  # before the effects, which read the marks it closes
    # The change is stored: its audit rows come before any effect can fail.
    if shield:
        await audit.emit(
            "knowledge.protection",
            org=org,
            namespace=ns,
            actor=actor,
            subject={
                "source_uri": uri,
                "from": bool(live.protected_by),
                "to": bool(shield["protected_by"]),
                "channel": channel,
            },
        )
    await _audit_shown(input, live, shown)
    if pending is not None:
        return _Edit(live, edited, changed, version, pending, confirmed=confirmed, shown=shown)
    anchors = await document_effects.after_publish(
        WriteContext.stored(
            row,
            route="knowledge.update_metadata",
            actor=writer_actor(),
            prior=live,
            client_channel=input.client_channel,
            links=links,
        )
    )
    return _Edit(live, edited, changed, version, anchors=anchors, confirmed=confirmed, shown=shown)


async def _audit_shown(
    input: KnowledgeUpdateMetadataInput, live: DocumentRow, shown: hidden_visible.VisibleEdit | None
) -> None:
    """The audit row of a stored edit that changed a person's choice of hidden passages:
    hashes, never text."""
    if shown is None or not shown.fields:
        return
    await audit.emit(
        "knowledge.hidden_visible",
        org=live.org,
        namespace=live.namespace,
        actor=writer_actor(),
        subject={
            "source_uri": live.source_uri,
            "revision": live.revision,
            "visible": list(shown.visible),
            "reviewed": len(shown.fields["hidden_reviewed"]),
            "all_current": input.hidden_visible == "all_current",
        },
    )


async def _relinked(
    input: KnowledgeUpdateMetadataInput, live: DocumentRow, links: LinkPlan
) -> AnchorOutcome:
    """`links` applied to the live row, which the edit leaves as it is (a rebuild)."""
    org, ns, uri = input.org, input.namespace, input.source_uri
    route, actor = "knowledge.update_metadata", writer_actor()
    ctx = WriteContext(org, ns, uri, route, actor, live, live, input.client_channel, links)
    return await document_effects.after_publish(ctx)


async def _reindex(input: KnowledgeUpdateMetadataInput, edit: _Edit) -> KnowledgeUpsertOutput:
    """Re-run upsert with unchanged content but the edited title and description, so each
    chunk's context (embedded and lexically scored) is current: over the version the edit
    left, so a write of the source since refuses it. Outside the edit's claim: the upsert
    takes its own."""
    upsert_in = KnowledgeUpsertInput(
        org=input.org,
        namespace=input.namespace,
        source_uri=input.source_uri,
        content=edit.live.content,
        title=edit.edited["title"],
        description=edit.edited["description"],
        tags=edit.edited["tags"],
        metadata=(json.loads(edit.live.metadata) if edit.live.metadata else {}),
    )
    # The same text: `knowledge.upsert` keeps its author (`_author_for`), and screens it
    # as the stored text it is (`rewrite`), under its source's policy and allow patterns.
    try:
        return await handle_knowledge_upsert(
            upsert_in, read_version=edit.version, review_route="internal:reindex", rewrite=True
        )
    except HeadMoved:
        if not edit.changed:  # this call wrote nothing
            raise
        # The edit committed (published or still owed): only the reindex was refused.
        raise PreconditionFailedError(
            "the metadata was committed; its reindex was refused because another write"
            " took the source since: call knowledge.update_metadata with reindex=true"
            " again"
        ) from None


def _confirm_conflict(
    edit: _Edit, p: marks_confirm.ConfirmPlan, shown: list[str] | None
) -> KnowledgeUpdateMetadataOutput:
    """`knowledge.update_metadata`'s answer when a confirmed section's code changed again
    since the commit its entry named: nothing of the call was written."""
    live = edit.live
    return KnowledgeUpdateMetadataOutput(
        updated=False,
        title=live.title,
        description=live.description,
        tags=list(live.tags),
        auto_anchors=not live.auto_anchors_off,
        check=not live.check_off,
        outcome="conflict",
        revision=live.revision,
        written=False,
        conflict=True,
        current=write_outcome.live_of(live).current(),
        marks_open=p.still_open,
        confirm_results=_confirm_results(p),
        note=p.moved_on,
        hidden_visible=shown,
        **_protection_of(live),
    )


def _confirm_results(p: marks_confirm.ConfirmPlan | None) -> list[ConfirmResultOut]:
    return [ConfirmResultOut(**asdict(r)) for r in p.results] if p is not None else []


def _visible_answer(input: KnowledgeUpdateMetadataInput, edit: _Edit) -> list[str] | None:
    """The answer's `hidden_visible` whenever the call sent it, as a server that applied
    the field always answers it (`APPLIED_FIELDS`): the passages served after the call,
    the edit's choice when its row was stored, else the one `live` holds."""
    if input.hidden_visible is None:
        return None
    return list(edit.shown.visible if edit.shown is not None else edit.live.hidden_visible)


def _metadata_settled(
    live: DocumentRow, settled: write_outcome.Settled, shown: list[str] | None
) -> KnowledgeUpdateMetadataOutput:
    """`knowledge.update_metadata`'s answer when it stored nothing: the document `live`,
    as the claim read it."""
    return KnowledgeUpdateMetadataOutput(
        updated=False,
        title=live.title,
        description=live.description,
        tags=list(live.tags),
        auto_anchors=not live.auto_anchors_off,
        check=not live.check_off,
        chunks_reindexed=0,
        outcome=settled.outcome,
        revision=settled.live.revision,
        written=False,
        conflict=settled.current is not None,
        current=settled.current,
        hidden_visible=shown,
        **_protection_of(live),
    )


def _protection_of(row: DocumentRow) -> dict[str, Any]:
    """The protection fields of an update_metadata answer that left `row` as it is."""
    return {
        "protected": bool(row.protected_by),
        "protected_by": row.protected_by,
        "protected_at": row.protected_at,
    }


async def handle_knowledge_update_metadata(
    input: KnowledgeUpdateMetadataInput,
) -> KnowledgeUpdateMetadataOutput:
    """Update doc-level metadata without touching chunks.

    Insert a new ReplacingMergeTree(version) row on `documents` with
    edited fields applied and existing fields carried forward. Chunks
    stay untouched: their stored context (the old title and description)
    and their embeddings remain as-is, so both search legs keep matching
    the old context until `reindex=True` or a re-upload (`knowledge.upsert`).
    The row is written under the source's claim, over the document read there; with
    `expected_revision`, only when that is the live revision. A live source's schema card
    is refused (`LIVE_CARD_LOCKED`).
    """
    # not served: a write's prior row; the write serves no text
    require_live_card_writer(input.source_uri, writer_actor())
    if input.hidden_visible is not None:
        await hidden_visible.require_person_on_fleet()
    existing = await documents_repo.get_one(input.org, input.namespace, input.source_uri)
    if existing is None:
        raise _not_found(input)
    _refuse_ingested_reindex(input, existing)
    masked_heads = await _masked_heads(input, existing)
    edited, changed = _edits(input, existing, masked_heads)
    await legal_holds.assert_tags_kept(
        input.org, input.namespace, {input.source_uri: (existing, edited["tags"])}
    )
    links = await link_targets.resolve(
        input.org,
        input.namespace,
        input.source_uri,
        derived_from=None,
        replaces=input.replaces,
        tags=edited["tags"],
    )
    # Held before the claim, the datasets' carry and the row.
    admission = await _title_admission(edited, existing) if changed else None
    with own_write_reads():
        async with source_claims.holding_source(input.org, input.namespace, input.source_uri):
            edit = await _edit_under_claim(input, existing, masked_heads, admission, links)
    shown = _visible_answer(input, edit)
    if edit.settled is not None:
        return _metadata_settled(edit.live, edit.settled, shown)
    confirmed = edit.confirmed
    if confirmed is not None and confirmed.conflict:
        return _confirm_conflict(edit, confirmed, shown)
    # A retry after a reindex that did not finish completes it.
    reindexed = await _reindex(input, edit) if input.reindex else None
    if edit.pending is not None:
        raise edit.pending
    cleared, still = _marks_answer(edit)
    updated = edit.changed or (edit.anchors is not None and edit.anchors.links_changed)
    # a confirm whose sections had no open mark, with nothing else to do, stored nothing
    stored = updated or reindexed is not None or bool(cleared)
    return KnowledgeUpdateMetadataOutput(
        updated=updated,
        title=edit.edited["title"],
        description=edit.edited["description"],
        tags=edit.edited["tags"],
        auto_anchors=not edit.edited["auto_anchors_off"],
        check=not edit.edited["check_off"],
        chunks_reindexed=0 if reindexed is None else reindexed.chunks_superseded,
        outcome="updated" if stored else "unchanged",
        revision=edit.live.revision if reindexed is None else reindexed.revision,
        written=stored,
        marks_cleared=cleared,
        marks_open=still,
        confirm_results=_confirm_results(confirmed),
        hidden_visible=shown,
        protected=bool(edit.edited["protected_by"]),
        protected_by=edit.edited["protected_by"],
        protected_at=edit.edited["protected_at"],
    )


def _marks_answer(edit: _Edit) -> tuple[list[MarkRef], list[MarkRef]]:
    """The marks an edit settled (its confirm's, then its effects') and those open after
    it: as its effects read them once the row was stored, else (no row, or effects
    deferred) as its confirm left them."""
    confirmed, anchors = edit.confirmed, edit.anchors
    cleared = [
        *(confirmed.cleared if confirmed else []),
        *(anchors.marks_cleared if anchors else []),
    ]
    if anchors is not None and not anchors.deferred:
        return cleared, anchors.marks_open
    return cleared, confirmed.still_open if confirmed is not None else []


# ============================================================
# knowledge.bulk_add — batched ingestion
# ============================================================


def _bulk_plans(
    input: KnowledgeBulkAddInput,
    entries: list[_KnowledgeBulkEntry],
    priors: Mapping[str, DocumentRow],
    stamp: dict[str, str],
) -> dict[str, _Plan]:
    """Each of `entries`' plan over the row read before the claims, once the entry passed
    the checks a single add makes: a sync-written document keeps its `source:*` tags and
    `source_*` metadata, and the row's key columns are storable."""
    plans = {e.source_uri: _plan(priors.get(e.source_uri), e, stamp) for e in entries}
    documents_repo.check_storable(
        [
            {**plan.author, "org": input.org, "namespace": input.namespace, "source_uri": uri}
            for uri, plan in plans.items()
        ]
    )
    return plans


def _guarded_reads(entries: list[_KnowledgeBulkEntry]) -> AbstractContextManager[None]:
    """Sequentially consistent reads when one of `entries` is guarded: it may answer
    `unchanged` or `conflict` from them, so they read every write that landed."""
    guarded = any(e.expected_revision is not None for e in entries)
    return own_write_reads() if guarded else nullcontext()


def _leaves_as_is(entry: _KnowledgeBulkEntry, head: DocumentRow, stamp: dict[str, str]) -> bool:
    """Whether a replacing load's `entry`, written as `stamp`, would leave the live `head`
    as it is: an unguarded one when `head` holds the fields an entry sends, whatever its
    original, as the `replace` field promises; a guarded one by the rule of every guarded
    write (`write_outcome.is_unchanged`)."""
    proposed = _proposed(entry, stamp)
    if entry.expected_revision is None:
        return write_outcome.holds_fields(head, proposed)
    return write_outcome.is_unchanged(head, proposed)


async def _unchanged(
    org: str,
    namespace: str,
    entries: list[_KnowledgeBulkEntry],
    heads: Mapping[str, DocumentRow | None],
    embedding_model: str,
    stamp: dict[str, str],
) -> set[str]:
    """The sources a replacing load leaves as they are: the live document (of `heads`)
    holds the entry's title, description, content, tags and metadata (`_leaves_as_is`),
    and the source's live chunks under `embedding_model` are that document version's
    alone. A source with an older version still live, with no chunks under the model, or
    whose row a metadata edit rewrote without its chunks is written again, which retires
    the rest."""
    same = {
        e.source_uri: head.version
        for e in entries
        if (head := heads.get(e.source_uri)) is not None and _leaves_as_is(e, head, stamp)
    }
    with _guarded_reads(entries):
        live = await knowledge_repo.live_versions_by_uri(
            org, namespace, list(same), embedding_model=embedding_model
        )
    return {uri for uri, version in same.items() if live.get(uri) == {version}}


async def _retire_overtaken(
    org: str,
    namespace: str,
    own: dict[str, int],
    now: datetime,
    embedding_model: str,
    *,
    replacing: bool = False,
) -> None:
    """Under the ClickHouse authority, retire a write's chunks (`own`: the version it
    wrote of each source) at the sources where it finds, once its row is in, a tombstone
    newer than that version and, for a `replacing` load, a newer live row. That delete
    or write retired what loom.chunks held when it ran, which misses chunks this write
    inserted after; its row is newer, so this write reads it here, once, sequentially
    consistent: it may have landed on another replica. Under the Postgres authority the
    second of two writes of a source is refused, and drops its own chunks.

    A newer tombstone retires them while they are live: the ones its delete retired stay
    that delete's alone, which a restore brings back. A newer live row retires a
    replacing load's when it holds chunks of its own version; one that holds none is a
    metadata edit of the load's document, whose chunks stay."""
    # not served: a write's prior row; the write serves no text
    if pg.enabled():
        return
    try:
        with own_write_reads():
            live = await documents_repo.live_versions(org, namespace, list(own))
            # The rest have no live row and are read whatever their state. That read
            # takes each row's text, so it reads them alone: none, unless a delete raced.
            rest = await documents_repo.get_many_by_uris(
                org, namespace, [u for u in own if u not in live], include_superseded=True
            )
            # The version whose live chunks decide: under a tombstone, this write's own.
            decides = {
                d.source_uri: own[d.source_uri]
                for d in rest
                if d.superseded_at is not None and d.version > own[d.source_uri]
            }
            if replacing:
                # One written again between the two reads is live by now.
                live |= {d.source_uri: d.version for d in rest if d.superseded_at is None}
                decides |= {u: v for u, v in live.items() if v > own[u]}  # the newer row's
            chunked = await knowledge_repo.live_versions_by_uri(
                org, namespace, list(decides), embedding_model=embedding_model
            )
        with governance_journal.not_journalled("knowledge.reingest"):
            await knowledge_repo.retire_versions(
                org,
                namespace,
                [(uri, own[uri]) for uri, v in decides.items() if v in chunked.get(uri, ())],
                embedding_models=[embedding_model],
                when=now,
            )
    except Exception as e:  # any failure: the rows are in, and the caller must know
        raise documents_repo.OlderNotRetired(e) from e


@dataclass
class _Bulk:
    """One `knowledge.bulk_add` call as it stands before its sources' claims. Under them
    `_store_bulk_under_claim` updates its dicts: a moved source's plan in `plans`, and in
    `outcomes` each entry it settles, `unchanged` or `conflict`. The answer is built from
    `outcomes`."""

    input: KnowledgeBulkAddInput
    stamp: dict[str, str]
    embedder: Embedder
    now: datetime
    # Each source's newest row read before the claims.
    priors: dict[str, DocumentRow]
    plans: dict[str, _Plan]
    admission: DocumentAdmission
    outcomes: dict[str, _KnowledgeBulkEntryOutcome]
    # Each entry's resolved `derived_from` and `replaces` (`link_targets.resolve_many`);
    # None: neither sent.
    links: dict[str, LinkPlan | None]
    # The turn map of each entry that stores its prior's own discussion text again, read
    # before the claims (`discussion_writes.carried_maps`): its windows snap to it.
    carried: dict[str, TurnMap]
    # What the screen made of each entry's text, by source_uri (`_screened_entries`).
    screens: dict[str, screening.Screened] = field(default_factory=dict)


def _applied_links(b: _Bulk) -> list[LinkPlan]:
    """The link plans of the entries written or rebuilt."""
    return [
        p
        for u, p in b.links.items()
        if p is not None and (b.outcomes[u].written or b.outcomes[u].outcome == "unchanged")
    ]


@dataclass(frozen=True)
class _BulkStored:
    """One entry's version as `_store_bulk_under_claim` stores it."""

    entry: _KnowledgeBulkEntry
    doc_row: DocumentInsertRow
    chunk_rows: list[ChunkInsertRow]
    # The version of the head it is written over; 0 for none.
    over: int
    built_from: str
    chunks: list[Chunk]  # the windows `chunk_rows` were built from


def _entry_outcome(
    uri: str,
    outcome: write_outcome.BulkOutcome,
    revision: int,
    refused: _KnowledgeEntryRefusal | None = None,
    anchors: AnchorOutcome | None = None,
) -> _KnowledgeBulkEntryOutcome:
    anchored = anchors if anchors is not None else AnchorOutcome()
    return _KnowledgeBulkEntryOutcome(
        source_uri=uri,
        outcome=outcome,
        revision=revision,
        written=write_outcome.written(outcome),
        refused=refused,
        anchor_warnings=document_effects.warnings_out(anchored),
        properties_skipped=anchored.properties_skipped,
        link_warnings=document_effects.link_warnings_out(anchored),
        marks_cleared=anchored.marks_cleared,
        marks_open=anchored.marks_open,
    )


def _entry_settled(uri: str, settled: write_outcome.Settled) -> _KnowledgeBulkEntryOutcome:
    """The outcome of an entry that stored nothing: `unchanged`, or a `conflict` naming
    the live document."""
    return _KnowledgeBulkEntryOutcome(
        source_uri=uri,
        outcome=settled.outcome,
        revision=settled.live.revision,
        written=False,
        conflict=settled.current is not None,
        current=settled.current,
    )


def _settle_entry(
    replace: bool,
    entry: _KnowledgeBulkEntry,
    head: DocumentRow | None,
    same: Collection[str],
    stamp: dict[str, str],
) -> write_outcome.Settled | None:
    """`settle_text` for a bulk entry over `head`, written as `stamp`; with `replace`,
    `unchanged` is a source of `same` (`_unchanged`), guarded or not."""
    if not replace:
        return settle_text(entry, head, stamp)
    return write_outcome.settle(
        entry.expected_revision,
        write_outcome.live_of(head),
        unchanged=entry.source_uri in same,
    )


def _refuse_repeated(uris: list[str]) -> None:
    """One row per source per commit (`pg_documents.commit` refuses a repeat): refused
    before anything is written."""
    repeated = sorted(u for u, n in Counter(uris).items() if n > 1)
    if repeated:
        named = ", ".join(repeated[:5])
        more = f" and {len(repeated) - 5} more" if len(repeated) > 5 else ""
        raise ValidationError(f"entries name a source_uri more than once: {named}{more}")


async def _kept_back(
    input: KnowledgeBulkAddInput,
    entries: list[_KnowledgeBulkEntry],
    priors: Mapping[str, DocumentRow],
    embedding_model: str,
    stamp: dict[str, str],
    held: Collection[str] = (),
) -> tuple[dict[str, _KnowledgeBulkEntryOutcome], DocumentAdmission]:
    """The entries of `entries` not to write, each with its outcome, before any is
    chunked: those that settle (`_settle_entry`: with `replace`, those the live document
    already holds, `unchanged`; a guarded one the document holds, `unchanged`, or whose
    revision is not live, `conflict`); then, from one read of the required regression
    suites over the rest, those a suite holds (`refused`, `CHECKS_REQUIRED`), which are
    listed while the rest are written. The entries `held` as drafts are not read against
    the suites: a draft's publish is."""
    org, ns = input.org, input.namespace
    same = (
        await _unchanged(org, ns, entries, priors, embedding_model, stamp)
        if input.replace
        else set()
    )
    outcomes = {
        e.source_uri: _entry_settled(e.source_uri, settled)
        for e in entries
        if (settled := _settle_entry(input.replace, e, priors.get(e.source_uri), same, stamp))
    }
    admission = await document_gate.admit(
        org,
        ns,
        [
            (e.source_uri, _content_sha256(f"{e.title}\n{e.content}"))
            for e in entries
            if e.source_uri not in outcomes and e.source_uri not in held
        ],
    )
    for kept in admission.held:
        uri = kept.source_uri
        outcomes[uri] = _entry_outcome(
            uri,
            "refused",
            write_outcome.live_of(priors.get(uri)).revision,
            _KnowledgeEntryRefusal(code=ChecksRequiredError.code),
        )
    return outcomes, admission


@dataclass(frozen=True)
class _Judged:
    """The review's verdicts on a batch's entries: those it refuses, each with its
    outcome, and those it holds as drafts."""

    refused: dict[str, _KnowledgeBulkEntryOutcome]
    drafts: frozenset[str]


async def _judged(
    input: KnowledgeBulkAddInput,
    entries: list[_KnowledgeBulkEntry],
    heads: Mapping[str, DocumentRow | None],
    actor: str,
    links: Mapping[str, LinkPlan | None],
) -> _Judged:
    """The entries of `entries` the review refuses over their heads (`document_rules.judge`:
    new text on a repository's document, an agent's on a protected one) or for a protected
    document their `replaces` or their text's frontmatter names
    (`document_rules.replaced_refusals`), each `refused` with the refusal's code, reason,
    refused action and named entry, and those it holds as drafts (an agent's under Agent
    drafts); an entry judged a draft that sends a `replaces` no draft holds
    (`drafts.holds_replaces`) is refused `review_required`. The others are written. The
    rules are read once, for an agent, and so are the fields `replaces: []` would end."""
    refused: dict[str, _KnowledgeBulkEntryOutcome] = {}
    drafted: list[tuple[_KnowledgeBulkEntry, DocumentRow | None]] = []
    org, ns, route = input.org, input.namespace, "knowledge.bulk_add"
    plans = [links[e.source_uri] for e in entries]
    if document_review.rules_decide(route, actor=actor):
        declared = await asyncio.gather(
            *(link_targets.declared_of((ns, e.source_uri), e.tags, e.content) for e in entries)
        )
        plans = await link_targets.judged(org, declared, plans)
    rules = await document_rules.rules_of_writes(
        route, org=org, namespace=ns, plans=plans, actor=actor
    )
    replaced = await document_rules.replaced_refusals(
        org, plans, route_name=route, actor=actor, rules=rules
    )
    for e, plan, by_replaced in zip(entries, plans, replaced, strict=True):
        uri, head = e.source_uri, heads.get(e.source_uri)
        no: DocumentLockedError | AuthInsufficientError | None = by_replaced
        try:
            verdict = await document_rules.judge(
                route,
                org=org,
                namespace=ns,
                uri=uri,
                actor=actor,
                prior=head,
                write_tags=e.tags,
                rules=rules.get(ns, document_review.NO_RULES),
                replaces_existing=document_rules.replaces_live(plan),
            )
        except DocumentLockedError as own:
            no = own  # the entry's own document answers first, as for a single write
        else:
            if verdict.decision == "draft" and no is None:
                drafted.append((e, head))
        if no is not None:
            refused[uri] = _entry_refused(uri, head, no)
    holds = await drafts.holds_replaces(org, [(e.replaces, head) for e, head in drafted])
    held: set[str] = set()
    for (e, head), ok in zip(drafted, holds, strict=True):
        if ok:
            held.add(e.source_uri)
        else:
            no = document_rules.review_required(route, ns)
            refused[e.source_uri] = _entry_refused(e.source_uri, head, no)
    return _Judged(refused, frozenset(held))


def _entry_refused(
    uri: str, head: DocumentRow | None, no: DocumentLockedError | AuthInsufficientError
) -> _KnowledgeBulkEntryOutcome:
    """The outcome of an entry the review refuses with `no`."""
    why = _KnowledgeEntryRefusal(
        code=no.code,
        reason=str(no.extra.get("reason") or ""),
        refused_action=str(no.extra.get("refused_action") or ""),
        declared=str(no.extra.get("declared") or ""),
    )
    return _entry_outcome(uri, "refused", write_outcome.live_of(head).revision, why)


def _entry_drafted(uri: str, d: drafts.DraftStored) -> _KnowledgeBulkEntryOutcome:
    """The outcome of an entry held as a draft, or refused as a conflict with the author's
    drafts."""
    built = d.draft if d.outcome == "draft" or d.conflict_reason == "own_draft" else None
    conflict = d.outcome == "conflict"
    return _KnowledgeBulkEntryOutcome(
        source_uri=uri,
        outcome=d.outcome,
        revision=d.head.revision,
        written=False,
        conflict=conflict,
        current=d.head.current() if conflict else None,
        draft_id=built.draft_id if built is not None else "",
        content_sha256=built.content_sha256 if built is not None else "",
    )


async def _hold_drafts(
    b: _Bulk, entries: list[_KnowledgeBulkEntry], heads: Mapping[str, DocumentRow | None]
) -> None:
    """Under the claims: each of `entries` held as its author's draft over its head (or
    `unchanged`, when the head holds it and it sends no links a draft carries), the drafts
    limits counted over the batch, and every draft version written by one insert; an entry
    past the limits is `refused` DRAFT_LIMIT."""
    batch = drafts.DraftBatch(
        b.input.org,
        b.input.namespace,
        [e.source_uri for e in entries],
        stamp=b.stamp,
        at=naive_utc_now_ms(),
    )
    for e in entries:
        uri, head = e.source_uri, heads.get(e.source_uri)
        try:
            d = await batch.store(uri, head, proposal_of(e, b.screens.get(uri)))
        except DraftLimitError as no:
            why = _KnowledgeEntryRefusal(code=no.code, reason=str(no.extra.get("reason") or ""))
            b.outcomes[uri] = _entry_outcome(
                uri, "refused", write_outcome.live_of(head).revision, why
            )
            continue
        if isinstance(d, write_outcome.Settled):
            b.outcomes[uri] = _entry_settled(uri, d)
        else:
            b.outcomes[uri] = _entry_drafted(uri, d)
    await batch.flush()


async def _embed_entries(
    org: str,
    namespace: str,
    entries: list[_KnowledgeBulkEntry],
    embedder: Embedder,
    priors: Mapping[str, DocumentRow],
    plans: Mapping[str, _Plan],
    carried: Mapping[str, TurnMap],
    screens: Mapping[str, screening.Screened],
) -> list[tuple[_KnowledgeBulkEntry, _Embedded]]:
    """Every entry chunked before any is embedded, so one past the chunk cap refuses the
    batch, then every entry's windows embedded in one call before any version is stamped,
    a window whose stored vector is reused left out (`vector_reuse.embed_reusing`). Only
    the addresses that hold a live document are read for stored vectors: a new address
    holds none, and reading it would still cost a granule. In a mirror, the copies the
    other sources keep of every entry's item are read too. An entry that sends its head's
    text keeps its hidden passages apart (`_marks`) and its windows snap to the head's
    turns (`carried`, by source_uri), and it is windowed by the original it carries
    (`_bulk_version`). The screen's hidden spans join each entry's marks (`screens`, by
    source_uri), and a chunk that holds a held value's placeholder is not embedded."""
    cut: list[list[Chunk]] = []
    held: list[frozenset[int]] = []
    for i, entry in enumerate(entries):
        prior = priors.get(entry.source_uri)
        marks = _marks(None, prior, entry.content, screens.get(entry.source_uri))
        chunks = await plan_text(
            entry.content,
            what=f"entries[{i}] ({entry.source_uri})",
            marks=marks,
            shape=shape_of(
                entry,
                _original_of(prior, plans[entry.source_uri].author),
                carried.get(entry.source_uri),
            ),
            counter=embedder,
        )
        cut.append(chunks)
        held.append(_held_chunks(_chunk_marks(marks, chunks, prior)))
    live = [e.source_uri for e in entries if _live_id(priors.get(e.source_uri))]
    sent = [
        text
        for chunks, skip in zip(cut, held, strict=True)
        for i, text in enumerate(embedding_texts(chunks))
        if i not in skip
    ]
    with traced("embed.chunks", model=embedder.model_name, chunk_count=len(sent)):
        got = await vector_reuse.embed_reusing(
            org,
            namespace,
            embedder,
            sent,
            source_uris=live,
            copies_of=[e.source_uri for e in entries],
            path="bulk_add",
        )
    vectors = iter(got.vectors)
    return [
        (
            entry,
            _Embedded(
                chunks,
                with_held(list(islice(vectors, len(chunks) - len(skip))), len(chunks), skip),
            ),
        )
        for entry, chunks, skip in zip(entries, cut, held, strict=True)
    ]


def _bulk_version(
    b: _Bulk, entry: _KnowledgeBulkEntry, text: _Embedded, head: DocumentRow | None
) -> _BulkStored:
    """The entry's new version over `head`. Like knowledge.add without fresh bytes: a
    re-added URI keeps the head's download (blob columns carry forward)."""
    plan = b.plans[entry.source_uri]
    screened = b.screens.get(entry.source_uri)
    # A text the screen changed serves no original: the head's bytes may hold the value.
    dropped = screened is not None and screened.drop_original
    carried = None if dropped else _original_of(head, plan.author)
    original: _Original = (
        (carried.blob_path, carried.blob_size, carried.blob_content_type, carried.original_filename)
        if carried is not None and documents_repo.serves_original(carried)
        else ("", 0, "", "")
    )
    over = documents_repo.version_of(head)
    doc_row, chunk_rows = _version_rows(
        b.input.org,
        b.input.namespace,
        entry,
        text,
        prior=head,
        plan=plan,
        # Stamped under the claims, once embedded, as a single write's.
        version=documents_repo.version_past(over),
        original=original,
        embedder=b.embedder,
        now=b.now,
        marks=_marks(None, head, entry.content, screened),
        tag_runs=screened.tag_runs if screened is not None else 0,
    )
    return _BulkStored(entry, doc_row, chunk_rows, over, _live_id(head), text.chunks)


def _rebuilds_entry(b: _Bulk, uri: str) -> bool:
    """Whether the entry at `uri` settled `unchanged` with `derived_from` or `replaces`:
    its lists apply to the live row (a rebuild)."""
    settled = b.outcomes.get(uri)
    return b.links[uri] is not None and settled is not None and settled.outcome == "unchanged"


def _rebuilt(b: _Bulk, uri: str, head: DocumentRow | None) -> WriteContext:
    """The effects context of rebuilding the entry at `uri` over its live `head`."""
    assert head is not None  # an entry settles `unchanged` only over a live head
    actor, links = b.stamp["actor"], b.links[uri]
    return WriteContext(
        b.input.org, b.input.namespace, uri, "knowledge.bulk_add", actor, head, head, None, links
    )


async def _store_bulk_under_claim(
    b: _Bulk,
    writing: list[tuple[_KnowledgeBulkEntry, _Embedded]],
    rebuilding: list[_KnowledgeBulkEntry],
    held: list[_KnowledgeBulkEntry],
) -> list[_BulkStored]:
    """The entries of `writing` stored, those of `rebuilding` rebuilt and those `held` as
    drafts before the claims (not embedded) stored as drafts, inside their sources'
    claims, which the caller holds: each source's head read again; every entry judged
    again over its head (`_judged`, first, as before the claims), a rebuild too; the plan
    of one that moved made again over it, and the entry settled again over it
    (`_settle_entry`), a rebuild that no longer settles `unchanged` there refusing the
    batch (HeadMoved: its text was not embedded); the entries judged drafts stored as
    drafts (`_hold_drafts`), a rebuild among them with the live text and its links, and
    one held before the claims that would now publish refused `OVERLOADED`
    `rules_changed`, having no embedding; then one insert of every
    chunk and one of every document row, each over its head (`_insert_bulk`), and the
    effects of the committed entries and of every entry not judged a draft that settles
    `unchanged` with `derived_from` or `replaces`, which their `published` and `unchanged`
    outcomes answer. Answers the entries committed."""
    org, ns = b.input.org, b.input.namespace
    every = [e for e, _ in writing] + rebuilding + held
    heads = await source_claims.heads_under_claim(
        org, ns, {e.source_uri: b.priors.get(e.source_uri) for e in every}
    )
    await legal_holds.assert_tags_kept(  # a hold placed since the check before the claims
        org, ns, {e.source_uri: (heads.rows[e.source_uri], e.tags) for e in every}
    )
    judged = await _judged(b.input, every, heads.rows, b.stamp["actor"], b.links)
    b.outcomes.update(judged.refused)
    moved = [e for e in every if e.source_uri in heads.moved and e.source_uri not in judged.refused]
    for entry in moved:  # the source's locks refuse the batch here, as before the claims
        b.plans[entry.source_uri] = _plan(heads.rows[entry.source_uri], entry, b.stamp)
    same = (
        await _unchanged(org, ns, moved, heads.rows, b.embedder.model_name, b.stamp)
        if b.input.replace
        else set()
    )
    unembedded = {e.source_uri for e in rebuilding}
    for entry in moved:
        uri = entry.source_uri
        if settled := _settle_entry(b.input.replace, entry, heads.rows[uri], same, b.stamp):
            b.outcomes[uri] = _entry_settled(uri, settled)
        elif uri in unembedded:
            raise HeadMoved(uri)
    await _hold_drafts(
        b,
        [
            e
            for e in every
            if e.source_uri in judged.drafts
            and (e.source_uri not in b.outcomes or _rebuilds_entry(b, e.source_uri))
        ],
        heads.rows,
    )
    for e in held:
        if e.source_uri not in b.outcomes:  # held before the claims, would publish now
            why = _KnowledgeEntryRefusal(code=OverloadedError.code, reason="rules_changed")
            revision = write_outcome.live_of(heads.rows[e.source_uri]).revision
            b.outcomes[e.source_uri] = _entry_outcome(e.source_uri, "refused", revision, why)
    stored = [
        _bulk_version(b, entry, text, heads.rows[entry.source_uri])
        for entry, text in writing
        if entry.source_uri not in b.outcomes
    ]
    # The heads whose own text an entry stores again keep their turns: a head that did not
    # move keeps the map read before the claims, and one read covers the heads that did.
    carried = {u: m for u, m in b.carried.items() if u not in heads.moved}
    carried |= await discussion_writes.carried_maps(
        [
            (heads.rows[s.entry.source_uri], s.entry.content, s.entry.metadata)
            for s in stored
            if s.entry.source_uri in heads.moved
        ]
    )
    values = await screening.held_write(
        [
            row
            for st in stored
            for row in await _held_rows(
                b.screens.get(st.entry.source_uri),
                org=org,
                namespace=ns,
                source_uri=st.entry.source_uri,
                revision=b.plans[st.entry.source_uri].revision,
                chunks=st.chunks,
                author=b.plans[st.entry.source_uri].author,
                actor=b.stamp["actor"],
                at=b.now,
            )
        ]
    )
    committed = await _insert_bulk(b, stored, carried, heads.rows, values)
    published = [
        WriteContext.stored(
            s.doc_row,
            route="knowledge.bulk_add",
            actor=b.stamp["actor"],
            prior=heads.rows[s.entry.source_uri],
            links=b.links[s.entry.source_uri],
        )
        for s in committed
    ]
    rebuilt = [  # a draft's links apply only at its publish
        _rebuilt(b, e.source_uri, heads.rows[e.source_uri])
        for e in every
        if e.source_uri not in judged.drafts and _rebuilds_entry(b, e.source_uri)
    ]
    anchors = await document_effects.after_publish_many(published + rebuilt)
    for i, (c, a) in enumerate(zip(published + rebuilt, anchors, strict=True)):
        how: write_outcome.BulkOutcome = "published" if i < len(published) else "unchanged"
        assert c.row is not None  # a stored or rebuilt entry has its row
        b.outcomes[c.source_uri] = _entry_outcome(c.source_uri, how, c.row.revision, anchors=a)
    return committed


async def _insert_bulk(
    b: _Bulk,
    stored: list[_BulkStored],
    carried: Mapping[str, TurnMap],
    heads: Mapping[str, DocumentRow | None],
    held: screening.HeldWrite = screening.NO_HELD,
) -> list[_BulkStored]:
    """The chunks and `held` rows first, then the document rows in one commit
    (`_commit_bulk_rows`), each over its head in `heads` (by source_uri), then for the
    rows that are in their turn maps `carried` and what follows their screens
    (`screening.after_stored`); the entries committed. A commit that answers
    PUBLICATION_PENDING is published by the delivery worker, which publishes the document
    rows alone. The chunks of rows that did not land go before the error answers, and
    their held rows are taken back (`HeldWrite.undo`), but for an entry the commit left
    out, whose chunks and held rows went already."""
    if not stored:
        return []
    pending = list(stored)  # `_commit_bulk_rows` takes out each entry it leaves out
    try:
        # Inside the cleanup: a chunk insert that timed out may land later.
        await chunk_writes.insert_chunks([r for s in pending for r in s.chunk_rows])
        # Before the document rows: a person's list of held values joins on their revisions.
        await held.insert()
        await _commit_bulk_rows(b, pending, held)
    except BaseException as e:  # re-raised: the chunks of a write that did not land go first
        if isinstance(e, PublicationPending | documents_repo.OlderNotRetired):  # rows in
            await _rows_in(b, pending, carried, heads)
        if not published_anyway(e):
            own = [(s.entry.source_uri, int(s.doc_row["version"])) for s in pending]
            await asyncio.shield(
                _drop_own_chunks(
                    b.input.org, b.input.namespace, own, e, b.now, b.embedder.model_name
                )
            )
            await asyncio.shield(held.undo({uri for uri, _ in own}))
        raise
    # After the try: the rows are in, so nothing past here takes their chunks back.
    await _rows_in(b, pending, carried, heads)
    return pending


async def _rows_in(
    b: _Bulk,
    pending: list[_BulkStored],
    carried: Mapping[str, TurnMap],
    heads: Mapping[str, DocumentRow | None],
) -> None:
    """What follows the document rows of `pending` once they are in: their windows
    counted, their turn maps `carried`, and what follows their screens over the heads they
    replaced (`screening.after_stored`). Never raises."""
    for s in pending:
        metrics.record_knowledge_windows(s.chunks[0].content_class, len(s.chunks))
    await discussion_writes.record_turn_maps(_carried_pairs(pending, carried))
    await screening.after_stored(
        b.input.org,
        b.input.namespace,
        {
            s.entry.source_uri: (b.screens.get(s.entry.source_uri), heads[s.entry.source_uri])
            for s in pending
        },
    )


def _carried_pairs(
    pending: list[_BulkStored], carried: Mapping[str, TurnMap]
) -> list[tuple[DocumentInsertRow, TurnMap]]:
    return [
        (s.doc_row, carried[s.entry.source_uri]) for s in pending if s.entry.source_uri in carried
    ]


async def _commit_bulk_rows(
    b: _Bulk, pending: list[_BulkStored], held: screening.HeldWrite = screening.NO_HELD
) -> None:
    """The document rows of `pending` in one commit, each over its head. Under the
    Postgres authority the commit is refused whole when a writer that takes no claim (an
    older build's) moved one of the heads (`HeadMoved`): a guarded entry there answers
    `conflict` and is taken out of `pending`, its chunks dropped and its `held` rows taken
    back, and the rest are committed again; an unguarded one refuses the call."""
    org, ns = b.input.org, b.input.namespace
    while pending:
        uris = {s.entry.source_uri for s in pending}
        try:
            await documents_repo.insert_many(
                [s.doc_row for s in pending],
                admission=b.admission,
                over={s.entry.source_uri: s.over for s in pending},
                built_from=[s.built_from for s in pending if s.built_from],
                retire_older=uris,  # with `replace` or without, as an add's
                chunked=True,
            )
            return
        except HeadMoved as moved:
            gone = next((s for s in pending if s.entry.source_uri == moved.source_uri), None)
            if gone is None or gone.entry.expected_revision is None:
                raise
            pending.remove(gone)
            own = [(moved.source_uri, int(gone.doc_row["version"]))]
            # Shielded: a cancelled request's cleanup still runs.
            await asyncio.shield(
                _drop_own_chunks(org, ns, own, moved, b.now, b.embedder.model_name)
            )
            await asyncio.shield(held.undo({moved.source_uri}))
            settled = await _settled_after_head_moved(org, ns, moved.source_uri)
            b.outcomes[moved.source_uri] = _entry_settled(moved.source_uri, settled)


def _refuse_access_lists(entries: Sequence[Any]) -> None:
    """Refuse the whole call, before any read, for an entry that carries an access list:
    only a mirrored source's upload stores one, and a bulk write names no source."""
    for i, entry in enumerate(entries):
        if entry.access is not None:
            raise ValidationError(
                f"entries[{i}].access: a bulk write names no source, and only an upload "
                "to a mirrored source stores an access list",
                field="source",
                reason="access_needs_source",
            )


async def _screened_entries(
    org: str, namespace: str, entries: Sequence[_KnowledgeBulkEntry]
) -> tuple[list[_KnowledgeBulkEntry], dict[str, screening.Screened]]:
    """Each entry with its text, title and description as the screen stores them, and
    what the screen made of each, by source_uri, screened together under the deployment
    default (`screening.screen_texts`). An entry the policy refuses refuses the whole
    call (SecretRefusedError naming the entry), as one past the chunk cap does."""
    screened = await screening.screen_texts(
        org, namespace, [(e.source_uri, e.content, e.title, e.description) for e in entries]
    )
    out = [
        e.model_copy(update={"content": s.content, "title": s.title, "description": s.description})
        for e, s in zip(entries, screened, strict=True)
    ]
    return out, {e.source_uri: s for e, s in zip(entries, screened, strict=True)}


async def handle_knowledge_bulk_add(
    input: KnowledgeBulkAddInput,
) -> KnowledgeBulkAddOutput:
    """One CH insert for documents, one for all chunks (across all entries).
    Chunking + embedding still per-doc per the configured policy. Each entry replaces
    the document at its source, as an add does; with `replace` an entry its live
    document already matches (`_unchanged`) is neither embedded nor written; so is an
    entry with `expected_revision` the document already holds or whose revision is not
    live. An entry of new text on a repository's document is refused (`_judged`), the
    others proceed. The entries written are stored under their sources' claims, held
    together (`_store_bulk_under_claim`); every entry answers its outcome. Each entry is
    screened first (`_screened_entries`)."""
    # not served: a write's prior row; the write serves no text
    _refuse_access_lists(input.entries)
    stamp = authorship(input)
    uris = [e.source_uri for e in input.entries]
    _refuse_repeated(uris)
    org, ns = input.org, input.namespace
    drafted = await _draft_links(org, ns, stamp, input.entries)
    folded = [
        e.model_copy(update={"metadata": folded_metadata(e), **drafted.get(e.source_uri, {})})
        for e in input.entries
    ]
    folded, screens = await _screened_entries(org, ns, folded)
    input = input.model_copy(update={"entries": folded})
    sent = [
        link_targets.LinkEntry(e.source_uri, e.derived_from, e.replaces, e.tags)
        for e in input.entries
    ]
    links = dict(zip(uris, await link_targets.resolve_many(org, ns, sent), strict=True))
    embedder = get_embedder()
    await codes_state.refuse_width("chunks", embedder.dim)
    with _guarded_reads(input.entries):
        priors = {
            d.source_uri: d
            for d in await documents_repo.get_many_by_uris(org, ns, uris, include_superseded=True)
        }
    # Every entry is checked before any is chunked or embedded: a refusal writes nothing.
    # The review's refusals come first, as for a single write, and refuse only their entry;
    # the entries it holds as drafts are not embedded.
    judged = await _judged(input, input.entries, priors, stamp["actor"], links)
    kept = [e for e in input.entries if e.source_uri not in judged.refused]
    plans = _bulk_plans(input, kept, priors, stamp)
    await legal_holds.assert_tags_kept(
        org, ns, {e.source_uri: (priors.get(e.source_uri), e.tags) for e in kept}
    )
    outcomes, admission = await _kept_back(
        input, kept, priors, embedder.model_name, stamp, judged.drafts
    )
    outcomes.update(judged.refused)
    held = [e for e in kept if e.source_uri in judged.drafts and e.source_uri not in outcomes]
    writing = [
        e for e in kept if e.source_uri not in outcomes and e.source_uri not in judged.drafts
    ]
    new_sources = sum(documents_repo.new_source(priors.get(e.source_uri)) for e in writing)
    await org_quota.refuse(org, org_quota.DOCUMENTS, new_sources)
    carried = await discussion_writes.carried_maps(
        [(priors.get(e.source_uri), e.content, e.metadata) for e in writing]
    )
    embedded = await _embed_entries(org, ns, writing, embedder, priors, plans, carried, screens)
    now = datetime.now(UTC).replace(tzinfo=None)
    b = _Bulk(
        input, stamp, embedder, now, priors, plans, admission, outcomes, links, carried, screens
    )
    rebuilding = [e for e in input.entries if _rebuilds_entry(b, e.source_uri)]
    stored: list[_BulkStored] = []
    if writing or rebuilding or held:
        claimed = [e.source_uri for e in writing + rebuilding + held]
        async with source_claims.holding_sources(org, ns, claimed):
            stored = await _store_bulk_under_claim(b, embedded, rebuilding, held)
    own = {s.entry.source_uri: int(s.doc_row["version"]) for s in stored}
    await _retire_overtaken(org, ns, own, now, embedder.model_name, replacing=input.replace)
    applied = _applied_links(b)
    return KnowledgeBulkAddOutput(
        written=[
            _KnowledgeBulkEntryResult(
                source_uri=s.entry.source_uri,
                doc_id=str(s.doc_row["doc_id"]),
                chunks_created=len(s.chunk_rows),
            )
            for s in stored
        ],
        unchanged=[u for u in uris if input.replace and b.outcomes[u].outcome == "unchanged"],
        skipped_checks_required=[
            DocumentChecksHeld(**entry) for entry in document_gate.held_wire(admission)
        ],
        outcomes=[b.outcomes[u] for u in uris],
        sources_linked=sum(len(p.derived_from or ()) for p in applied),
        replaces_linked=sum(len(p.replaces or ()) for p in applied),
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
    )


# ============================================================
# knowledge.bulk_delete — batched tombstone
# ============================================================


async def handle_knowledge_bulk_delete(
    input: KnowledgeBulkDeleteInput, *, review_route: str = "knowledge.bulk_delete"
) -> KnowledgeBulkDeleteOutput:
    """Delete the listed sources: one tombstone row per live document in a single
    commit, whose publication retires each source's chunks up to its tombstone, as
    `knowledge.delete` does, chunks or none, with its second look once the rows are in
    (`_retire_late_chunks`). First it retires the leftovers of an already-deleted
    source up to that tombstone (`_retire_leftovers`; one written again meanwhile by a
    write that takes no claim counts 0), and a source with no document row's old enough chunks
    (`_retire_orphans`), as `knowledge.delete` does. Answers per-uri chunk counts, and deletes
    the datasets of the versions the tombstones retire. It holds every source's claim, as
    `knowledge.delete` holds one, and every read is sequentially consistent, as
    `knowledge.delete`'s. A document under legal hold refuses the whole call first, and
    an agent's call naming a protected document is refused whole before anything goes
    (423, naming up to ten refused sources); `review_route` as `knowledge.delete`'s."""
    uris = list(dict.fromkeys(input.source_uris))  # a source named twice is deleted once
    writer = writer_actor()
    for uri in uris:  # a live source's schema card refuses the whole call
        require_live_card_writer(uri, writer)
    await legal_holds.assert_not_held(input.org, input.namespace, uris, verb="delete")
    with own_write_reads():
        async with source_claims.holding_sources(input.org, input.namespace, uris):
            return await _bulk_delete(input, uris, review_route)


async def _bulk_delete(
    input: KnowledgeBulkDeleteInput, uris: list[str], review_route: str
) -> KnowledgeBulkDeleteOutput:
    # not served: a write's prior row; the write serves no text
    # Each source's latest row before this delete, superseded or not: the datasets
    # of the versions up to it go, so a source deleted before (by this build or an
    # older one, or as an approval landed) loses what is left. An ingest running
    # meanwhile writes a later version, which this leaves to it.
    latest = await documents_repo.get_many_by_uris(
        input.org, input.namespace, uris, include_superseded=True
    )
    existing_docs = [d for d in latest if d.superseded_at is None]
    await document_rules.judge_all(
        review_route,
        org=input.org,
        namespace=input.namespace,
        targets=[(d.source_uri, d) for d in existing_docs],
        actor=document_rules.review_actor(),
    )
    # Recorded once the call is allowed, every named source found or not: a refused
    # call writes no record.
    async with _removal("knowledge.bulk_delete", input.org, input.namespace, uris):
        return await _bulk_delete_judged(input, uris, latest, existing_docs)


async def _bulk_delete_judged(
    input: KnowledgeBulkDeleteInput,
    uris: list[str],
    latest: list[DocumentRow],
    existing_docs: list[DocumentRow],
) -> KnowledgeBulkDeleteOutput:
    """`_bulk_delete` of the sources `uris`, whose latest rows are `latest` (the live
    ones `existing_docs`), once judged, inside its removal."""
    # not served: a write's prior row; the write serves no text
    now = datetime.now(UTC).replace(tzinfo=None)
    retired = {d.source_uri: d.version for d in latest}
    counts = await knowledge_repo.count_active_by_uri(
        input.org,
        input.namespace,
        uris,
    )
    live_uris = {d.source_uri for d in existing_docs}
    orphans = [u for u in uris if counts.get(u, 0) and u not in retired]
    # Each deleted source's leftovers, as `knowledge.delete`'s.
    leftovers = [u for u in uris if u not in live_uris and u in retired and counts.get(u, 0)]
    if orphans or leftovers or not existing_docs:
        # Written before the tombstones' commit, or with none to carry the record: it goes
        # first.
        await governance_journal.record_pending()
    old = await _retire_orphans(input.org, input.namespace, orphans, now)  # as the delete's
    for u in orphans:  # counted by what went: a first write's young chunks stay
        counts[u] = old.get(u, 0)
    for u in leftovers:
        left = await _retire_leftovers(input.org, input.namespace, u)
        if left is None:  # written again meanwhile: nothing of it is deleted
            counts.pop(u)
            retired.pop(u)
        else:  # counted by what went, as a delete's
            counts[u] = left
    if existing_docs:
        # Supersede the live document rows: re-INSERT with superseded_at set and bumped
        # versions; each tombstone retires its source's chunks (`documents.publish`).
        tombstones = {d.source_uri: documents_repo.version_past(d.version) for d in existing_docs}
        doc_rows = [
            documents_repo.build_document_row(
                d, version=tombstones[d.source_uri], superseded_at=now
            )
            for d in existing_docs
        ]
        try:
            await documents_repo.insert_many(
                doc_rows,
                admission=NO_NEW_TEXT,
                over={d.source_uri: d.version for d in existing_docs},
                retire_older=live_uris,
            )
        except PublicationPending:  # committed: their datasets go now, as on success
            await datasets_repo.forget_published(input.org, input.namespace, retired)
            raise
        except STORE_REFUSALS:
            # Refused before they wrote anything: no record, unless one went first for the
            # retirements above.
            governance_journal.removed_nothing()
            raise
        actor = writer_actor()
        await document_effects.after_delete_many(
            [
                WriteContext.deleted(d, route="knowledge.bulk_delete", actor=actor)
                for d in existing_docs
            ]
        )
        late = await _retire_late_chunks(input.org, input.namespace, tombstones)
        for u, n in late.items():
            counts[u] = counts.get(u, 0) + n
    total = sum(counts.values())
    await datasets_repo.forget_published(input.org, input.namespace, retired)

    deleted_results = [
        _KnowledgeBulkDeleteResult(
            source_uri=uri,
            chunks_tombstoned=counts.get(uri, 0),
        )
        for uri in input.source_uris
    ]
    return KnowledgeBulkDeleteOutput(
        deleted=deleted_results,
        total_chunks_tombstoned=total,
    )
