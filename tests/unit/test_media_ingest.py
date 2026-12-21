"""An audio or video upload's job: `knowledge.ingest` queues it for the transcribe lane
once every replica transcribes, the transcribe stage admits it within the namespace's
quota and cost share, streams the media to its transcriber under a watch that cuts the
call once the job is erased, cancelled or unreadable, books the call and hands the stored
transcript to the ingest queue, which publishes it as a meeting transcript. Over the
in-memory stores of `test_knowledge_ingest`, with a stub transcriber served in process."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from typing import Any

import httpx
import pytest
from pydantic import ValidationError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from loom_extractor import service
from server.auth import machines
from server.core.errors import BackendUnavailableError, OverloadedError, PreconditionFailedError
from server.core.errors import ValidationError as LoomValidationError
from server.knowledge.api.models_discussion import DiscussionHit
from server.knowledge.api.models_knowledge import (
    KnowledgeFormatsInput,
    KnowledgeIngestInput,
    KnowledgeIngestStatusInput,
    KnowledgeIngestTranscription,
)
from server.knowledge.app import (
    attribution_optout,
    discussion_hits,
    extractors,
    ingest,
    ingest_jobs,
    ingest_run,
    screening,
)
from server.knowledge.app import media as app_media
from server.knowledge.domain import media, screen
from server.knowledge.domain.attribution_optout import OptOut, entry_of
from server.knowledge.domain.discussion import CitedSpan, TurnMap
from server.knowledge.domain.ingest_states import OPEN_STATES, JobFailed
from server.knowledge.store import blobs, held_items, transcribed_audio
from server.knowledge.store.ingestions import Lane
from server.observability import budget
from tests.unit.test_ingest_transcript import Maps, maps  # noqa: F401
from tests.unit.test_knowledge_ingest import (  # noqa: F401
    World,
    _now,
    _run,
    _upload,
    world,
)

URI = "uploads/standup"
AUDIO = b"ID3" + bytes(range(256)) * 4
TOKEN = "t" * 24
MEDIA_BLOCK: dict[str, Any] = {
    "speakers": True,
    "word_times": True,
    "word_confidence": True,
    "languages": ["en", "pt-BR"],
    "max_media_seconds": 7_200,
    "backend": "local",
    "model": "transducer-0.6b-int8",
    "profile": "cpu",
}
OPTIONS = ["language", "diarize", "max_media_seconds", "deadline_factor"]
TURNS = [
    {
        "speaker": "Speaker 1",
        "start": 0.0,
        "end": 4.0,
        "text": "We ship the pricing page on Friday.",
        "words": [
            {"text": w, "start": 0.5 * i, "confidence": 0.95}
            for i, w in enumerate("We ship the pricing page on Friday.".split())
        ],
    },
    {
        "speaker": "Speaker 2",
        "start": 4.0,
        "end": 6.5,
        "text": "Fine by me.",
        "words": [
            {"text": w, "start": 4.0 + 0.5 * i, "confidence": 0.95}
            for i, w in enumerate("Fine by me.".split())
        ],
    },
]


def _artifact(turns: list[dict[str, Any]] = TURNS, seconds: int = 95, fmt: str = "audio") -> bytes:
    return json.dumps(
        {
            "schema_version": 1,
            "format": fmt,
            "parser": "stub-transcriber",
            "parser_version": "1",
            "coverage": {"unit": "seconds", "total": seconds, "extracted": seconds, "lost": []},
            "blocks": [],
            "transcript": {"turns": turns},
        }
    ).encode()


class Transcriber:
    """The stub transcriber's calls and what its next one answers; `book` is the ledger
    the quota reads, `running`, `over_cap` and `fleet` what admission and the gate read."""

    def __init__(self) -> None:
        self.calls: list[tuple[dict[str, str], bytes]] = []
        self.answer: Callable[[], Response] = lambda: Response(_artifact())
        self.hold: asyncio.Event | None = None  # a call waits for it
        self.started = asyncio.Event()
        self.media = dict(MEDIA_BLOCK)
        self.formats = ("audio",)  # the formats it declares
        self.book: list[dict[str, Any]] = []
        self.used = 0.0
        self.oldest = None
        self.running = 0
        self.over_cap = False
        self.shares: list[float] = []  # the cap share each budget read asked for
        self.fleet = True
        self.ledger_fails = 0
        self.ledger_error: Exception | None = None  # every booking try raises it
        self.tokens: list[str] = []  # the token each booking try named
        self.cut = 0  # calls cancelled while they ran
        self.max_bytes = 1 << 30  # the byte bound the transcriber declares

    def app(self) -> Starlette:
        async def capabilities(request: Request) -> Response:
            entries = [{"format": f, "options": OPTIONS, "media": self.media} for f in self.formats]
            return JSONResponse(
                {
                    "contract_version": 1,
                    "extractor": {"name": "stub"},
                    "max_bytes": self.max_bytes,
                    "formats": entries,
                }
            )

        async def extract(request: Request) -> Response:
            body = await request.body()
            self.calls.append((dict(request.query_params), body))
            self.started.set()
            if self.hold is not None:
                try:
                    await self.hold.wait()
                except asyncio.CancelledError:
                    self.cut += 1
                    raise
            return self.answer()

        return Starlette(
            routes=[
                Route("/v1/capabilities", capabilities),
                Route("/v1/extract", extract, methods=["POST"]),
            ]
        )


class _Hosts(httpx.AsyncBaseTransport):
    def __init__(self, apps: dict[str, Starlette]) -> None:
        self.apps = apps

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        app = self.apps.get(request.url.host)
        if app is None:
            raise httpx.ConnectError("unreachable", request=request)
        return await httpx.ASGITransport(app=app).handle_async_request(request)


@pytest.fixture
def stt(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    settings_override: Any,
) -> Transcriber:
    t = Transcriber()
    reference = service.create_app(service.Config(token=TOKEN))
    monkeypatch.setattr(extractors, "transport", _Hosts({"extractor": reference, "stt": t.app()}))
    settings_override(document_extractors_json='{"audio": "http://stt", "video": "http://stt"}')
    extractors._declared.clear()
    extractors._unreadable.clear()
    machines._fleet.clear()

    @contextlib.asynccontextmanager
    async def stream(org: str, ns: str, sha: str, **_: Any) -> AsyncIterator[AsyncIterator[bytes]]:
        data = world.originals[sha]

        async def chunks() -> AsyncIterator[bytes]:
            for i in range(0, len(data), 100):
                yield data[i : i + 100]

        yield chunks()

    real_fleet_state = machines.fleet_state

    async def fleet_state(ch: Any, migration: int) -> bool | None:
        if migration != media.MEDIA_MIGRATION:
            return await real_fleet_state(ch, migration)
        return t.fleet

    async def seconds_today(org: str, ns: str, **_: Any) -> Any:
        return t.used + sum(float(r["args"]["audio_seconds"]) for r in t.book), t.oldest

    async def write_worker_event(**kw: Any) -> None:
        t.tokens.append(kw["token"])
        if t.ledger_error is not None:
            raise t.ledger_error
        if t.ledger_fails:
            t.ledger_fails -= 1
            raise BackendUnavailableError("insert refused", operation="insert")
        t.book.append(kw)

    async def upload_ended(org: str, ns: str, upload_id: str) -> bool:
        latest = (world.job(j["ingestion_id"]) for j in world.jobs)
        return any(
            j and j["upload_id"] == upload_id and j["state"] not in OPEN_STATES for j in latest
        )

    async def running_in_lane(*a: Any, **k: Any) -> int:
        return t.running

    async def over_share(*a: Any, **k: Any) -> bool:
        assert k["serve"] == "uncached"  # the bookings just written count
        t.shares.append(k["share"])
        return t.over_cap

    # The transcript fixture forbids extractor calls; a media job makes one, to its route.
    monkeypatch.setattr(ingest_run, "extract", extractors.extract)
    monkeypatch.setattr(blobs, "stream", stream)
    monkeypatch.setattr(machines, "fleet_state", fleet_state)
    monkeypatch.setattr(transcribed_audio, "seconds_today", seconds_today)
    monkeypatch.setattr(app_media, "write_worker_event", write_worker_event)
    monkeypatch.setattr(ingest_jobs, "running_in_lane", running_in_lane)
    monkeypatch.setattr(ingest_jobs, "upload_ended", upload_ended)
    monkeypatch.setattr(budget, "operation_over_share", over_share)
    monkeypatch.setattr(app_media, "LEDGER_TRIES", (0.0, 0.0, 0.0))
    yield t
    extractors._declared.clear()
    extractors._unreadable.clear()
    machines._fleet.clear()


def _media_upload(w: World, data: bytes = AUDIO, filename: str = "standup.mp3", **over: Any) -> str:
    return _upload(w, data, filename=filename, content_type="audio/mpeg", format="audio", **over)


def _ingest(w: World, upload_id: str, **over: Any) -> Any:
    args = {"org": "o", "namespace": "ns", "upload_id": upload_id, "source_uri": URI}
    return asyncio.run(ingest.handle_knowledge_ingest(KnowledgeIngestInput(**{**args, **over})))


def _transcribe(w: World, job_id: str) -> str | None:
    """A transcribe pass running the job once it is due."""
    job = w.job(job_id)
    assert job is not None
    if job["state"] == "pending" and job["next_attempt_at"] > _now():
        job["next_attempt_at"] = _now() - timedelta(seconds=1)
    return asyncio.run(ingest_run.take_and_run(job, lane=Lane.TRANSCRIBE))


def _job(w: World, job_id: str) -> dict[str, Any]:
    job = w.job(job_id)
    assert job is not None
    return job


def _status(job_id: str) -> Any:
    return asyncio.run(
        ingest.handle_knowledge_ingest_status(
            KnowledgeIngestStatusInput(org="o", namespace="ns", ingestion_id=job_id)
        )
    )


# ---- the whole path -------------------------------------------------------------


def test_an_audio_upload_is_transcribed_beside_the_queue_and_published_as_its_transcript(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
) -> None:
    started = "2026-03-02T09:30:00+00:00"
    out = _ingest(
        world,
        _media_upload(world),
        transcription=KnowledgeIngestTranscription(
            language="pt-BR",
            vocabulary=["Acme"],
            participants=[{"name": "Ana Silva", "email": "ana@example.com"}],
            started_at=started,
        ),
    )
    assert (out.state, out.ignored_args) == ("pending", [])
    job_id = out.ingestion_id
    queued = _job(world, job_id)
    assert (queued["stage"], queued["format"], queued["transcript_sha256"]) == (
        "transcribe",
        "audio",
        "",
    )
    # The ingest queue never runs it: it waits in the transcribe lane.
    assert _run(world, job_id) is None and stt.calls == []

    assert _transcribe(world, job_id) == "pending"
    ((query, body),) = stt.calls
    assert body == AUDIO
    # The lower of the setting (4 hours) and the transcriber's 2 hours bounds the call.
    assert query == {
        "format": "audio",
        "name": "standup.mp3",
        "language": "pt-BR",
        "diarize": "true",
        "max_media_seconds": "7200",
        "deadline_factor": "1",
    }
    handed = _job(world, job_id)
    assert (handed["state"], handed["stage"], handed["attempts"]) == ("pending", "parse", 0)
    stored = json.loads(world.originals[handed["transcript_sha256"]])
    assert [t["speaker"] for t in stored["turns"]] == ["Speaker 1", "Speaker 2"]
    record = app_media.media_job(handed)
    assert record.seconds == 95.0 and record.transcribed_by is not None
    assert record.transcribed_by.lost == ()
    ((booked),) = stt.book
    assert booked["operation"] == "worker.knowledge_transcribe" and booked["private"] is False
    assert booked["args"]["audio_seconds"] == "95.000"
    assert booked["args"]["ingestion_id"] == job_id and booked["cost_usd"] == 0.0
    assert booked["args"]["outcome"] == "transcribed"

    # The ingest queue publishes the stored transcript as an uploaded one's.
    assert _run(world, job_id) == "ready"
    (doc,) = world.documents
    assert (doc["format"], doc["blob_path"]) == ("audio", handed["transcript_sha256"])
    assert doc["original_filename"] == "standup.transcript.json"
    assert "Speaker 1: We ship the pricing page on Friday." in doc["content"]
    metadata = json.loads(doc["metadata"])
    assert metadata["ingested_format"] == "transcript"
    assert metadata["transcribed_by"]["backend"] == "local"
    assert metadata["transcribed_by"]["model"] == "transducer-0.6b-int8"
    assert metadata["source_modified_at"].startswith("2026-03-02T09:30:00")
    turn_map = maps.written[(URI, doc["revision"])]
    assert [t.speaker for t in turn_map.turns] == ["Speaker 1", "Speaker 2"]
    assert [p.name for p in turn_map.participants] == ["Ana Silva"]

    status = _status(job_id)
    assert (status.state, status.stage, status.next_attempt_at) == ("ready", "", None)
    assert status.media.seconds == 95.0
    assert status.media.transcribed_by.backend == "local"


def _hit_discussion(doc: dict[str, Any], turn_map: TurnMap) -> DiscussionHit:
    """The discussion block of a search hit citing `doc`'s whole text, its transcriber read
    from the row as `hit_documents.fill` reads it."""
    span = CitedSpan(
        namespace="ns",
        source_uri=URI,
        revision=doc["revision"],
        doc_start=0,
        doc_end=len(doc["content"]),
        narrow=None,
        base=0,
        limit=None,
        kind="meeting",
        title=doc["title"],
        source_link=None,
        item_time=None,
        link_source=None,
        transcribed_by=media.transcribed_by_of(doc["format"], json.loads(doc["metadata"])),
    )
    return discussion_hits.hit_discussion(turn_map, span, all_turns=False, link_on=False)


def test_a_video_is_published_partial_as_its_transcript_holds_no_picture(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
) -> None:
    """A transcript loses what a video shows: its coverage names `visual`, so the job ends
    `partial`, and its document is searchable all the same."""
    stt.formats = ("audio", "video")
    stt.answer = lambda: Response(_artifact(fmt="video"))
    upload = _upload(world, AUDIO, filename="standup.mp4", content_type="video/mp4", format="video")
    job_id = str(_ingest(world, upload).ingestion_id)
    assert _transcribe(world, job_id) == "pending"
    assert _run(world, job_id) == "partial"
    (doc,) = world.documents
    assert (doc["format"], json.loads(doc["coverage"])["lost"]) == ("video", ["visual"])
    status = _status(job_id)
    assert (status.state, status.retrieval, status.coverage["lost"]) == (
        "partial",
        "ready",
        ["visual"],
    )
    assert status.media.transcribed_by.lost == ["visual"]


def test_a_route_without_speakers_or_word_times_publishes_partial_naming_both(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
) -> None:
    """What the route cannot give is lost: the job ends `partial`, searchable, and a hit's
    discussion names what its transcript lacks."""
    stt.media.update(speakers=False, word_times=False)
    untimed = [
        {**t, "speaker": "", "words": [{"text": w["text"], "confidence": 0.95} for w in t["words"]]}
        for t in TURNS
    ]
    stt.answer = lambda: Response(_artifact(turns=untimed))
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    assert stt.calls[0][0]["diarize"] == "false"
    assert _run(world, job_id) == "partial"
    (doc,) = world.documents
    hit = _hit_discussion(doc, maps.written[(URI, doc["revision"])])
    assert hit.transcribed_by is not None
    assert hit.transcribed_by.lost == ["speakers", "word_times"]
    status = _status(job_id)
    assert (status.state, status.retrieval, status.coverage["lost"]) == (
        "partial",
        "ready",
        ["speakers", "word_times"],
    )


def test_options_for_another_format_are_named_ignored(world: World, stt: Transcriber) -> None:  # noqa: F811
    upload = _upload(world, b"# Notes\n", filename="notes.md", content_type="text/markdown")
    out = _ingest(world, upload, transcription=KnowledgeIngestTranscription(language="en"))
    assert (out.state, out.ignored_args) == ("pending", ["transcription"])
    assert _job(world, out.ingestion_id)["media"] == ""


def test_until_every_replica_transcribes_an_audio_ingest_writes_no_job(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    stt.fleet = False
    with pytest.raises(OverloadedError) as e:
        _ingest(world, _media_upload(world))
    assert e.value.extra == {"retry_after_s": 30, "reason": "rollout_incomplete"}
    assert world.jobs == []
    formats = asyncio.run(
        ingest.handle_knowledge_formats(KnowledgeFormatsInput(org="o", namespace="ns"))
    )
    audio = next(f for f in formats.formats if f.format == "audio")
    assert (audio.available, audio.max_media_seconds) == (False, 7_200)
    assert ".mp3" in audio.extensions or "mp3" in audio.extensions


def test_formats_list_audio_and_video_with_the_bound_in_force(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    settings_override(knowledge_stt_max_media_seconds=3_600)
    formats = asyncio.run(
        ingest.handle_knowledge_formats(KnowledgeFormatsInput(org="o", namespace="ns"))
    )
    by = {f.format: f for f in formats.formats}
    assert (by["audio"].available, by["audio"].max_media_seconds) == (True, 3_600)
    # Routed, but the transcriber declares no video.
    assert (by["video"].available, by["video"].max_media_seconds) == (False, None)
    assert by["markdown"].max_media_seconds is None


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"filename": "talk.mov", "content_type": "video/quicktime"}, "no_extractor"),
        ({"size": 2 * 1024**3 + 1}, "too_large"),
    ],
)
def test_an_upload_no_transcriber_takes_is_failed_when_it_is_queued(
    world: World,  # noqa: F811
    stt: Transcriber,
    change: dict[str, Any],
    code: str,
) -> None:
    upload = _media_upload(world)
    world.uploads[upload].update(change)
    out = _ingest(world, upload)
    assert out.state == "failed"
    job = _job(world, out.ingestion_id)
    assert (job["state"], job["error_code"]) == ("failed", code)
    assert "MiB" in job["error_message"] if code == "too_large" else job["error_message"]
    assert stt.calls == []


def test_an_upload_whose_job_ended_is_refused_as_its_file_is_released(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """A job's end releases its media upload, so another ingest of it waits on no sweep: it
    is refused, as an expired upload is. One whose job is still open is taken."""
    upload = _media_upload(world)
    first = _ingest(world, upload).ingestion_id
    second = _ingest(world, upload, source_uri=f"{URI}-again").ingestion_id
    assert _job(world, second)["state"] == "pending"
    stt.answer = lambda: Response(_artifact(turns=[]))
    assert _transcribe(world, first) == "failed"
    with pytest.raises(PreconditionFailedError, match="upload the file again"):
        _ingest(world, upload, source_uri=f"{URI}-third")
    assert ingest.RELEASED_TEXT.endswith("upload the file again")
    assert {j["ingestion_id"] for j in world.jobs} == {first, second}


@pytest.mark.parametrize(
    "transcription",
    [
        {"language": "English"},
        {"vocabulary": ["x" * 65]},
        {"vocabulary": ["term"] * 101},
        {"participants": [{"name": ""}]},
        {"recording_link": "http://example.com/rec"},
        {"started_at": "2026-03-02T09:30:00"},
        {"speakers": 2},
    ],
)
def test_transcription_options_out_of_bounds_are_refused(
    world: World,  # noqa: F811
    stt: Transcriber,
    transcription: dict[str, Any],
) -> None:
    with pytest.raises((ValidationError, LoomValidationError)):
        _ingest(world, _media_upload(world), transcription=transcription)
    assert world.jobs == []


# ---- waits and ends -----------------------------------------------------------------


def _queued(w: World, **over: Any) -> str:
    return str(_ingest(w, _media_upload(w), **over).ingestion_id)


def test_a_spent_quota_waits_until_its_oldest_booking_leaves_the_day(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    settings_override(knowledge_stt_daily_audio_seconds=3_600)
    stt.used, stt.oldest = 3_600.0, _now() - timedelta(hours=2)
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    job = _job(world, job_id)
    assert (job["error_code"], job["attempts"], job["stage"]) == ("over_quota", 0, "transcribe")
    assert abs(job["next_attempt_at"] - (stt.oldest + timedelta(days=1))) < timedelta(seconds=5)
    assert stt.calls == []
    status = _status(job_id)
    assert status.error_code == "over_quota" and status.next_attempt_at == job["next_attempt_at"]


def test_running_transcriptions_are_reserved_at_the_bound(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    settings_override(knowledge_stt_daily_audio_seconds=10_000)
    stt.used, stt.running = 3_000.0, 1  # 3,000 + 7,200 reserved reaches 10,000
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    job = _job(world, job_id)
    assert job["error_code"] == "over_quota"
    assert job["next_attempt_at"] - _now() < timedelta(seconds=61)
    stt.running = 0
    assert _transcribe(world, job_id) == "pending" and len(stt.calls) == 1


def test_a_quota_of_zero_transcribes_nothing(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    settings_override(knowledge_stt_daily_audio_seconds=0)
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    job = _job(world, job_id)
    assert job["error_code"] == "over_quota"
    assert job["next_attempt_at"] - _now() > timedelta(minutes=59)


def test_an_unread_quota_or_a_spent_share_waits(
    world: World,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
    settings_override: Any,
) -> None:
    settings_override(knowledge_stt_cap_share=0.25)

    async def unread(*a: Any, **k: Any) -> Any:
        raise BackendUnavailableError("read refused", operation="query")

    job_id = _queued(world)
    for module, name in ((transcribed_audio, "seconds_today"), (budget, "operation_over_share")):
        with monkeypatch.context() as m:
            m.setattr(module, name, unread)  # the audio quota, then the spend total
            assert _transcribe(world, job_id) == "pending"
        job = _job(world, job_id)
        assert (job["error_code"], job["attempts"]) == ("quota_unread", 0), name
        assert job["error_message"] == media.WAIT_TEXT[media.Waits.QUOTA_UNREAD]
    stt.over_cap = True
    assert _transcribe(world, job_id) == "pending"
    job = _job(world, job_id)
    assert (job["error_code"], job["attempts"]) == ("over_budget", 0)
    assert stt.shares == [0.25] and stt.calls == []


def test_a_held_job_keeps_its_wait_while_its_route_is_down(
    world: World,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
    settings_override: Any,
) -> None:
    """Fails when a job its spend share or quota holds back waits `extractor_unavailable`
    once its recheck meets a route that cannot be read: the queue's age leaves only the
    holds out, so it would count the job from its queue time, and a short route outage
    would page `LoomTranscriberQueueOld` for a job no route would run. A job nothing holds,
    or whose holds cannot be read, waits on its route."""
    stt.over_cap = True
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    assert _job(world, job_id)["error_code"] == "over_budget"
    settings_override(document_extractors_json='{"audio": "http://down"}')
    extractors._declared.clear()

    def waits() -> str:
        """The code of the wait a run left the job in, in force: the age leaves a hold out."""
        assert _transcribe(world, job_id) == "pending"
        job = _job(world, job_id)
        assert job["attempts"] == 0 and job["next_attempt_at"] > _now()
        return str(job["error_code"])

    assert waits() == "over_budget"
    stt.over_cap = False
    assert waits() == "extractor_unavailable"
    stt.over_cap = True

    async def unread(*a: Any, **k: Any) -> Any:
        raise BackendUnavailableError("read refused", operation="query")

    monkeypatch.setattr(transcribed_audio, "seconds_today", unread)
    assert waits() == "extractor_unavailable"
    settings_override(knowledge_stt_daily_audio_seconds=0)  # asked before any read
    assert waits() == "over_quota"
    assert stt.calls == []


def test_a_job_that_can_never_run_fails_while_its_route_is_down(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    """Fails when an upload past the byte bound, or one no longer stored, waits on its
    namespace's quota while its route cannot be read: neither check needs the route, so the
    job fails as it does with the route up, not once the hold ends a day later."""
    large = _media_upload(world, b"ID3" + b"\0" * (2 * 1024**2))
    gone = _media_upload(world, AUDIO + b"gone")
    job_id, gone_id = (
        str(_ingest(world, u, source_uri=f"{URI}-{n}").ingestion_id)
        for n, u in enumerate((large, gone))
    )
    del world.originals[world.uploads[gone]["sha256"]]
    settings_override(
        document_extractors_json='{"audio": "http://down"}',
        knowledge_stt_max_media_bytes=1024**2,
        knowledge_stt_daily_audio_seconds=0,
    )
    extractors._declared.clear()
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert job["error_code"] == "too_large" and app_media.media_job(job).bound == 1024**2
    assert _transcribe(world, gone_id) == "failed"
    assert _job(world, gone_id)["error_code"] == "original_gone"
    assert stt.calls == []


def test_a_remote_route_without_a_price_is_never_called(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    stt.media["backend"] = "openai_compatible"
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert (job["error_code"], job["error_message"]) == ("stt_unpriced", media.STT_UNPRICED_TEXT)
    assert stt.calls == []


def test_a_priced_remote_route_books_its_cost(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    settings_override(knowledge_stt_price_per_minute_usd=0.006)
    stt.media["backend"] = "openai_compatible"
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    ((booked),) = stt.book
    assert booked["cost_usd"] == pytest.approx(95 / 60 * 0.006)
    assert booked["args"]["backend"] == "openai_compatible"


def test_media_past_the_bound_fails_too_long_naming_both_bounds(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    stt.answer = lambda: JSONResponse(
        {"error": {"code": "too_long", "message": "the media is 9000 s"}}, status_code=422
    )
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert job["error_code"] == "too_long"
    assert "7,200 s" in job["error_message"]
    assert "knowledge_stt_max_media_seconds (14,400 s)" in job["error_message"]
    assert app_media.media_job(job).bound == 7_200


def test_a_busy_transcriber_is_waited_for_without_spending_an_attempt(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    stt.answer = lambda: Response(b"", status_code=429, headers={"Retry-After": "45"})
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    job = _job(world, job_id)
    assert (job["error_code"], job["attempts"]) == ("extractor_busy", 0)
    assert timedelta(seconds=40) < job["next_attempt_at"] - _now() <= timedelta(seconds=45)


def test_media_with_no_speech_fails_and_its_call_is_booked(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """The route was paid for the call: its seconds count against the quota and the cost
    share though no transcript is stored."""
    blank = [{"speaker": "", "start": 0.0, "end": 1.0, "text": " "}]
    stt.answer = lambda: Response(_artifact(turns=blank))
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert (job["error_code"], job["transcript_sha256"]) == ("no_speech", "")
    ((booked),) = stt.book
    assert booked["args"]["outcome"] == "no_speech"
    assert booked["args"]["audio_seconds"] == "95.000"


@pytest.mark.parametrize("code", ["corrupt", "format_mismatch"])
def test_media_the_transcriber_cannot_decode_fails_on_its_first_attempt(
    world: World,  # noqa: F811
    stt: Transcriber,
    code: str,
) -> None:
    stt.answer = lambda: JSONResponse(
        {"error": {"code": code, "message": "ffmpeg exited 1"}}, status_code=422
    )
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert (job["error_code"], job["attempts"]) == (code, 1)
    assert job["error_message"] == media.CODE_TEXT[code]  # Loom's text, not the transcriber's


def test_a_transcript_naming_a_person_is_refused_as_invalid(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    named = [{**TURNS[0], "speaker": "Ana Silva"}]
    stt.answer = lambda: Response(_artifact(turns=named))
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert job["error_code"] == "invalid_artifact" and "Speaker N" in job["error_message"]
    ((booked),) = stt.book  # the call was paid though its transcript is refused
    assert (booked["args"]["outcome"], booked["args"]["audio_seconds"]) == (
        "invalid_artifact",
        "95.000",
    )


@pytest.mark.parametrize(
    ("answer", "code"),
    [(_artifact(fmt="video"), "invalid_artifact"), (b" " * 2_048, "resource_limit")],
)
def test_an_answer_refused_unread_is_booked_at_the_bound(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
    answer: bytes,
    code: str,
) -> None:
    """A 200 answer out of contract (an artifact of another format) or past the artifact
    bound was served and paid for, but holds no length the server read: it is booked at
    the effective bound, the most the call may have cost."""
    settings_override(
        document_extractor_max_artifact_bytes=1_024, knowledge_stt_price_per_minute_usd=0.006
    )
    stt.media["backend"] = "openai_compatible"
    stt.answer = lambda: Response(answer)
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert (job["error_code"], job["transcript_sha256"]) == (code, "")
    ((booked),) = stt.book
    assert (booked["args"]["outcome"], booked["args"]["audio_seconds"]) == (code, "7200.000")
    assert booked["cost_usd"] == pytest.approx(7_200 / 60 * 0.006)


def test_a_booking_that_cannot_be_written_hands_nothing_on(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    stt.ledger_fails = len(app_media.LEDGER_TRIES)
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    job = _job(world, job_id)
    # The ledger is a store: its outage holds the job, its attempt not spent.
    assert (job["error_code"], job["transcript_sha256"]) == ("dependency_hold", "")
    assert job["failure_class"] == "dependency"
    # Tried again, the booking lands on its second try.
    stt.ledger_fails = 1
    assert _transcribe(world, job_id) == "pending"
    assert _job(world, job_id)["transcript_sha256"] != "" and len(stt.book) == 1
    # Every try of one call names it by the job and its attempt, so an insert that landed
    # but answered an error is not booked twice; the next run's call is another.
    first, second = (f"worker.knowledge_transcribe:{job_id}:{n}" for n in (1, 2))
    assert stt.tokens == [first] * len(app_media.LEDGER_TRIES) + [second] * 2


def test_a_booking_that_no_retry_can_mend_ends_the_job_on_its_first_try(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """Only a store that cannot answer is tried again: any other failure would fail every
    retry of the run after a paid call."""
    stt.ledger_error = ValueError("a mirror's or a reserved namespace's event")
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert (job["error_code"], job["transcript_sha256"]) == ("internal", "")
    assert len(stt.tokens) == 1 and len(stt.calls) == 1


def test_a_cancel_cuts_a_running_call(
    world: World,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ingest_run, "WATCH_S", 0.01)
    job_id = _queued(world)

    async def scenario() -> str | None:
        stt.hold = asyncio.Event()
        run = asyncio.ensure_future(
            ingest_run.take_and_run(_job(world, job_id), lane=Lane.TRANSCRIBE)
        )
        await asyncio.wait_for(stt.started.wait(), timeout=5)
        world.cancels.append(job_id)
        return await asyncio.wait_for(run, timeout=5)

    assert asyncio.run(scenario()) == "cancelled"
    job = _job(world, job_id)
    assert (job["state"], job["error_code"], job["transcript_sha256"]) == (
        "cancelled",
        "cancelled",
        "",
    )
    assert stt.book == []


def _held(w: World, stt: Transcriber, job_id: str, during: Callable[[], Any]) -> str | None:
    """A transcribe run whose call is held open until it is cut, `during` run once the call
    started; the call is let go once `during` returns True."""

    async def scenario() -> str | None:
        stt.hold = asyncio.Event()
        run = asyncio.ensure_future(ingest_run.take_and_run(_job(w, job_id), lane=Lane.TRANSCRIBE))
        await asyncio.wait_for(stt.started.wait(), timeout=5)
        if await during():
            stt.hold.set()
        return await asyncio.wait_for(run, timeout=5)

    return asyncio.run(scenario())


def test_an_erasure_cuts_a_running_call(
    world: World,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ingest_run, "WATCH_S", 0.01)
    job_id = _queued(world)

    async def erased() -> bool:
        world.jobs = [j for j in world.jobs if j["ingestion_id"] != job_id]
        return False

    assert _held(world, stt, job_id, erased) is None  # JobGone: nothing more is written
    assert stt.cut == 1 and world.jobs == [] and stt.book == []
    assert not any(json.loads(d).get("turns") for d in world.originals.values() if d[:1] == b"{")


def test_a_running_call_saves_its_job_every_few_reads(
    world: World,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ingest_run, "WATCH_S", 0.01)
    job_id = _queued(world)
    ticks = heartbeats = 0
    cancelled, save = ingest_run._cancelled, ingest_run._save
    watched_long = asyncio.Event()

    async def counted_cancelled(job: dict[str, Any]) -> bool:
        nonlocal ticks
        ticks += stt.started.is_set() and not stt.hold.is_set()  # the watch's, while held
        if ticks >= 3 * ingest_run.HEARTBEAT_TICKS:
            watched_long.set()
        return await cancelled(job)

    async def counted_save(job: dict[str, Any], **fields: Any) -> dict[str, Any]:
        nonlocal heartbeats
        heartbeats += not fields  # the watch saves the run's own copy as it is
        return await save(job, **fields)

    monkeypatch.setattr(ingest_run, "_cancelled", counted_cancelled)
    monkeypatch.setattr(ingest_run, "_save", counted_save)

    async def watched() -> bool:
        await asyncio.wait_for(watched_long.wait(), timeout=5)
        return True

    assert _held(world, stt, job_id, watched) == "pending"
    assert heartbeats == ticks // ingest_run.HEARTBEAT_TICKS >= 3
    assert _job(world, job_id)["transcript_sha256"] != "" and stt.cut == 0


@pytest.mark.parametrize(
    ("reads", "cut"),
    [
        ([False] * ingest_run.WATCH_MISSES, True),
        ([False] * (ingest_run.WATCH_MISSES - 1) + [True] + [False] * 3, False),
    ],
)
def test_reads_that_fail_in_a_row_cut_a_running_call(
    world: World,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
    reads: list[bool],
    cut: bool,
) -> None:
    """The watch's reads (`True` answers, `False` fails); one that answers in between
    keeps the call."""
    monkeypatch.setattr(ingest_run, "WATCH_S", 0.01)
    monkeypatch.setattr(ingest_run, "HEARTBEAT_TICKS", 1_000)
    job_id = _queued(world)
    script, current = list(reads), ingest_run._current
    done = asyncio.Event()

    async def scripted(job: dict[str, Any]) -> dict[str, Any]:
        if stt.started.is_set() and script:
            if not script.pop(0):
                raise BackendUnavailableError("read refused", operation="query")
        elif stt.started.is_set():
            done.set()
        return await current(job)

    monkeypatch.setattr(ingest_run, "_current", scripted)

    async def watched() -> bool:
        await asyncio.wait_for(done.wait(), timeout=5)
        return True

    if cut:
        assert _held(world, stt, job_id, watched) == "pending"
        job = _job(world, job_id)
        # The reads' store did not answer: the job is held, not charged.
        assert (job["error_code"], job["transcript_sha256"]) == ("dependency_hold", "")
        assert stt.cut == 1 and stt.book == []
    else:
        assert _held(world, stt, job_id, watched) == "pending"
        assert _job(world, job_id)["transcript_sha256"] != "" and stt.cut == 0


def test_a_run_cancelled_while_its_cut_call_ends_stops(monkeypatch: pytest.MonkeyPatch) -> None:
    """The watch waits for the call it cut; a cancel of the run meanwhile is the run's own."""
    monkeypatch.setattr(ingest_run, "WATCH_S", 0.01)
    ending = asyncio.Event()

    async def current(job: dict[str, Any]) -> dict[str, Any]:
        return job

    async def cancel_asked(job: dict[str, Any]) -> bool:
        return True

    async def call() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            ending.set()
            await asyncio.sleep(1)  # a call slow to end once cut

    monkeypatch.setattr(ingest_run, "_current", current)
    monkeypatch.setattr(ingest_run, "_cancelled", cancel_asked)

    async def scenario() -> None:
        run = asyncio.ensure_future(ingest_run._watched({"ingestion_id": "j"}, call()))
        await asyncio.wait_for(ending.wait(), timeout=5)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run

    asyncio.run(scenario())


def test_a_transcriber_that_fails_is_tried_again_until_its_attempts_are_spent(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """Each 5xx spends an attempt of the transcribe stage; the hand-off starts the ingest
    queue's count again."""
    failing = [Response(b"down", status_code=503) for _ in range(4)]
    stt.answer = lambda: failing.pop(0) if failing else Response(_artifact())
    job_id = _queued(world)
    for attempt in range(1, 5):
        assert _transcribe(world, job_id) == "pending"
        job = _job(world, job_id)
        assert (job["error_code"], job["attempts"], job["stage"]) == (
            "retrying",
            attempt,
            "transcribe",
        )
    assert _transcribe(world, job_id) == "pending"
    handed = _job(world, job_id)
    assert (handed["stage"], handed["attempts"], handed["transcript_sha256"] != "") == (
        "parse",
        0,
        True,
    )
    assert len(stt.calls) == 5 and len(stt.book) == 1
    assert _run(world, job_id) == "ready" and _job(world, job_id)["attempts"] == 1

    stt.answer = lambda: Response(b"down", status_code=503)
    second = str(_ingest(world, _media_upload(world), source_uri=URI + "-2").ingestion_id)
    for _ in range(5):
        _transcribe(world, second)
    job = _job(world, second)
    assert (job["state"], job["error_code"]) == ("failed", "retries_exhausted")


def test_a_call_a_crash_left_processing_runs_again_once(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """A process that died mid-call left the job processing: the queue offers it once its
    lease lapses, and the run counts one attempt more."""
    from server.knowledge.store import ingestions

    job_id = _queued(world)
    crashed = ingestions.ingestion_row(
        _job(world, job_id), state="processing", stage="transcribe", attempts=1
    )
    crashed["updated_at"] -= timedelta(seconds=ingest_run.JOB_LEASE_S + 1)
    world.jobs.append(crashed)
    assert _transcribe(world, job_id) == "pending"
    job = _job(world, job_id)
    assert (job["stage"], job["transcript_sha256"] != "") == ("parse", True)
    assert len(stt.calls) == 1 and len(stt.book) == 1
    # The attempt the rerun counted is in its saves: 1 left by the crash, 2 for the rerun.
    rerun = [j["attempts"] for j in world.jobs if j["ingestion_id"] == job_id]
    assert 2 in rerun and max(rerun) == 2


def test_an_upload_past_the_byte_bound_fails_before_the_quota_is_read(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    """The order: unpriced, then too_large, then the quota: an upload too large never
    waits a day before it fails."""
    large = [_media_upload(world, b"ID3" + bytes([n]) * (2 * 1024**2)) for n in range(2)]
    job_id, second = (
        str(_ingest(world, u, source_uri=f"{URI}-{n}").ingestion_id) for n, u in enumerate(large)
    )
    settings_override(knowledge_stt_max_media_bytes=1024**2, knowledge_stt_daily_audio_seconds=0)
    assert _transcribe(world, job_id) == "failed"
    assert _job(world, job_id)["error_code"] == "too_large" and stt.calls == []
    stt.media["backend"] = "openai_compatible"
    extractors._declared.clear()
    assert _transcribe(world, second) == "failed"
    assert _job(world, second)["error_code"] == "stt_unpriced"


def test_formats_answer_audio_unknown_while_its_transcriber_cannot_be_read(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    settings_override(document_extractors_json='{"audio": "http://down", "video": "http://stt"}')
    formats = asyncio.run(
        ingest.handle_knowledge_formats(KnowledgeFormatsInput(org="o", namespace="ns"))
    )
    by = {f.format: f for f in formats.formats}
    assert (by["audio"].available, by["audio"].max_media_seconds) == (None, None)
    assert by["video"].available is False  # read: its transcriber declares no video
    assert [f.format for f in formats.formats] == sorted(by)


def test_an_audio_job_an_older_build_queued_is_never_sent_to_an_extractor(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """A build that does not transcribe queued it as any file, with no format of its own:
    it is in the ingest lane, and fails before its original is read."""
    from server.knowledge.store import ingestions

    upload = world.uploads[_media_upload(world)]
    row = ingestions.ingestion_row(
        org="o",
        namespace="ns",
        ingestion_id="22222222-2222-2222-2222-222222222222",
        source_uri=URI,
        upload_id=upload["upload_id"],
        sha256=upload["sha256"],
        filename="standup.mp3",
        content_type="audio/mpeg",
        state="pending",
    )
    asyncio.run(ingest_jobs.submit(row))
    assert _transcribe(world, row["ingestion_id"]) is None  # not the transcribe lane's
    assert _run(world, row["ingestion_id"]) == "failed"
    job = _job(world, row["ingestion_id"])
    assert (job["error_code"], job["error_message"]) == ("unsupported_format", media.UNQUEUED_TEXT)
    assert stt.calls == []


def test_the_deadline_factor_is_the_settings(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    settings_override(knowledge_stt_timeout_factor=2.0)
    assert _transcribe(world, _queued(world)) == "pending"
    ((query, _),) = stt.calls
    assert query["deadline_factor"] == "2"


def test_a_stored_upload_past_the_byte_bound_fails_before_its_call(
    world: World,  # noqa: F811
    stt: Transcriber,
    settings_override: Any,
) -> None:
    """The bound is read again when the job runs: one lowered after the ingest holds."""
    data = b"ID3" + b"\0" * (2 * 1024**2)
    job_id = str(_ingest(world, _media_upload(world, data)).ingestion_id)
    settings_override(knowledge_stt_max_media_bytes=1024**2)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert job["error_code"] == "too_large"
    assert job["error_message"].startswith("the file is 3 MiB, larger than the 1 MiB")
    assert app_media.media_job(job).bound == 1024**2
    assert stt.calls == []


def test_a_too_large_end_stores_the_bound_its_admission_compared(
    world: World,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Never the setting read again after it: a live change between the two would store a
    bound the job never met."""

    async def admit(job: Any, route: Any, *, size: int, lease_s: float) -> None:
        raise JobFailed("too_large", media.too_large_text(size, 1_000), bound=1_000)

    monkeypatch.setattr(app_media, "admit", admit)
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    assert app_media.media_job(_job(world, job_id)).bound == 1_000


def test_a_media_jobs_options_declare_no_format(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """The format is the row's alone. An older build sends a declared audio format to its
    transcriber as it is, with none of this build's bounds, and reads an undeclared one by
    its file name as a document, which its extractor refuses: no option may declare it,
    even one the ingest gave."""
    job_id = str(_ingest(world, _media_upload(world), options={"format": "audio"}).ingestion_id)
    job = _job(world, job_id)
    options = json.loads(job["options"])
    assert "format" not in options and "transcription" in options
    assert job["format"] == "audio" and media.in_transcribe_lane(job)


def test_a_transcribers_own_byte_bound_ends_too_large_with_no_setting_bound(
    world: World,  # noqa: F811
    stt: Transcriber,
) -> None:
    """Past the transcriber's declared max_bytes, under knowledge_stt_max_media_bytes: the
    job stores Loom's text for the transcriber's bound, and no bound of the setting."""
    stt.max_bytes = len(AUDIO) - 1
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    job = _job(world, job_id)
    assert (job["error_code"], job["error_message"]) == ("too_large", media.CODE_TEXT["too_large"])
    assert app_media.media_job(job).bound is None
    assert stt.calls == [] and stt.book == []


PEOPLE = [
    {"name": "Ana Silva", "email": "ana@example.com"},
    {"name": "Ben Ode", "email": "ben@example.com"},
]


def _opt_out(monkeypatch: pytest.MonkeyPatch, *emails: str) -> list[str]:
    """The namespace's attribution opt-out list naming `emails`; the reads it answers."""
    listed = OptOut("o", tuple(entry_of("o", e, actor="", at=_now()) for e in emails))
    reads: list[str] = []

    async def read(org: str, ns: str) -> OptOut:
        reads.append(ns)
        return listed

    monkeypatch.setattr(attribution_optout, "read", read)
    return reads


def test_a_listed_participant_leaves_the_transcripts_turn_map(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The uploader names the people (a transcriber names none), and the opt-out list,
    read once a parse, takes a listed one out of the map."""
    reads = _opt_out(monkeypatch, "ana@example.com")
    link = "https://meet.example.com/rec/42"
    transcription = KnowledgeIngestTranscription(
        participants=PEOPLE, started_at="2026-03-02T09:30:00+00:00", recording_link=link
    )
    job_id = _queued(world, transcription=transcription)
    assert _transcribe(world, job_id) == "pending" and reads == []
    assert _run(world, job_id) == "ready"
    assert reads == ["ns"]
    (doc,) = world.documents
    turn_map = maps.written[(URI, doc["revision"])]
    assert [(p.name, p.email) for p in turn_map.participants] == [("Ben Ode", "ben@example.com")]
    assert [t.speaker for t in turn_map.turns] == ["Speaker 1", "Speaker 2"]
    assert "Ana" not in doc["content"] and "ana@example.com" not in doc["content"]
    assert turn_map.item_time is not None and turn_map.item_time.hour == 9
    assert turn_map.recording_link == link


def test_an_unreadable_opt_out_list_makes_a_transcribed_job_wait(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A paid transcript is never failed for a list that is down: the handed-on job goes
    back to pending, its attempt refunded, and nothing is published until the list reads."""
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"

    async def unreadable(org: str, ns: str) -> OptOut:
        raise attribution_optout.OptOutUnreadable("RuntimeError")

    for _ in range(2):  # a second outage on the next run refunds its attempt again
        with monkeypatch.context() as m:
            m.setattr(attribution_optout, "read", unreadable)
            assert _run(world, job_id) == "pending"
        job = _job(world, job_id)
        assert (job["state"], job["error_code"], job["attempts"]) == (
            "pending",
            "optout_unreadable",
            0,
        )
        assert job["error_message"] == media.WAIT_TEXT[media.Waits.OPTOUT_UNREADABLE]
        wait = job["next_attempt_at"] - _now()
        assert timedelta(seconds=55) < wait <= timedelta(seconds=60)
        assert world.documents == []
    assert _status(job_id).next_attempt_at == _job(world, job_id)["next_attempt_at"]
    assert _run(world, job_id) == "ready" and len(world.documents) == 1
    assert len(stt.calls) == 1  # the wait never calls the transcriber again


def test_a_map_written_after_the_publish_leaves_a_listed_participant_out(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The publish's map write fails and the next step writes it: that map is relabelled
    too, though no text names the people a transcriber's map lists."""
    reads = _opt_out(monkeypatch, "ana@example.com")
    job_id = _queued(world, transcription=KnowledgeIngestTranscription(participants=PEOPLE))
    assert _transcribe(world, job_id) == "pending"
    maps.fail = 1
    assert _run(world, job_id) == "ready"
    assert reads == ["ns", "ns"]  # the publish's read, then the map's
    (doc,) = world.documents
    turn_map = maps.written[(URI, doc["revision"])]
    assert [(p.name, p.email) for p in turn_map.participants] == [("Ben Ode", "ben@example.com")]
    assert turn_map.time_precision == "turn"


def test_a_map_whose_opt_out_list_is_unreadable_waits_with_its_attempt_refunded(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The document is published and served while its map waits for the list."""
    _opt_out(monkeypatch, "ana@example.com")
    job_id = _queued(world, transcription=KnowledgeIngestTranscription(participants=PEOPLE))
    assert _transcribe(world, job_id) == "pending"
    maps.fail = 1
    listed = attribution_optout.read
    answered = 0

    async def once(org: str, ns: str) -> OptOut:
        nonlocal answered
        answered += 1
        if answered > 1:  # the map's read, after the publish's
            raise attribution_optout.OptOutUnreadable("RuntimeError")
        return await listed(org, ns)

    with monkeypatch.context() as m:
        m.setattr(attribution_optout, "read", once)
        assert _run(world, job_id) == "pending"
    job = _job(world, job_id)
    assert (job["error_code"], job["attempts"]) == ("turn_map_retrying", 0)
    assert job["error_message"] == media.WAIT_TEXT[media.Waits.OPTOUT_UNREADABLE]
    assert timedelta(seconds=55) < job["next_attempt_at"] - _now() <= timedelta(seconds=60)
    assert len(world.documents) == 1 and maps.written == {}
    status = _status(job_id)
    assert (status.retrieval, status.next_attempt_at) == ("ready", job["next_attempt_at"])
    assert _run(world, job_id) == "ready"
    (doc,) = world.documents
    turn_map = maps.written[(URI, doc["revision"])]
    assert [p.name for p in turn_map.participants] == ["Ben Ode"]


@pytest.fixture
def screened(monkeypatch: pytest.MonkeyPatch, settings_override: Any) -> Callable[[str], None]:
    """Every replica screens; the hold key and the decisions stubbed. Call it with the
    deployment's secret policy."""

    async def opened() -> bool:
        return True

    async def key() -> bytes:
        return b"k" * 32

    async def none(*_: Any, **__: Any) -> Any:
        return {}

    monkeypatch.setattr(screening, "screen_open", opened)
    monkeypatch.setattr(screening, "hold_key", key)
    monkeypatch.setattr(held_items, "decisions_for", none)
    screening._owner_policies.clear()

    def policy(name: str) -> None:
        settings_override(jwt_secret="unit-test-secret", knowledge_secret_policy_default=name)

    return policy


CLOUD = "AKIA" + "Q7" * 8  # a credential-shaped value, joined while the test runs


def _keyed_turn() -> dict[str, Any]:
    """The first turn saying CLOUD, with its words timed and scored as the others."""
    said = f"The deploy key is {CLOUD} for now."
    words = [{"text": w, "start": 0.5 * i, "confidence": 0.95} for i, w in enumerate(said.split())]
    return {**TURNS[0], "text": said, "words": words}


def test_a_credential_in_a_turn_is_masked_and_the_later_turns_keep_their_place(
    world: World,  # noqa: F811
    maps: Maps,  # noqa: F811
    stt: Transcriber,
    screened: Callable[[str], None],
) -> None:
    screened("redact")
    stt.answer = lambda: Response(_artifact(turns=[_keyed_turn(), TURNS[1]]))
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    assert _run(world, job_id) == "ready"
    (doc,) = world.documents
    content = doc["content"]
    assert CLOUD not in content and screen.mask("cloud_key") in content
    first, second = maps.written[(URI, doc["revision"])].turns
    assert screen.mask("cloud_key") in content[first.char_start : first.char_end]
    assert content[second.char_start : second.char_end].endswith("Fine by me.")


def test_a_credential_in_a_turn_under_refuse_fails_the_job(
    world: World,  # noqa: F811
    stt: Transcriber,
    screened: Callable[[str], None],
) -> None:
    screened("refuse")
    stt.answer = lambda: Response(_artifact(turns=[_keyed_turn(), TURNS[1]]))
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    assert _run(world, job_id) == "failed"
    assert _job(world, job_id)["error_code"] == "secret_refused"
    assert world.documents == []
