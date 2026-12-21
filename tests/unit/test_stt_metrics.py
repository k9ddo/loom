"""The transcribe stage reports itself without a file's name or text: each run's end is
counted once in loom.knowledge.stt.jobs by state and backend, an answered call's seconds in
loom.knowledge.stt.audio_seconds, and for audio and video each the age of the oldest open
job, with whether a route of the format answers, in loom.knowledge.stt.queue_age_seconds,
which LoomTranscriberQueueOld reads. Work in a mirror records none of them. Over the
in-memory stores and the stub transcriber of `test_media_ingest`."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Iterator, Sequence
from datetime import timedelta
from typing import Any

import pytest

from server.core import org_registry
from server.core.datetimes import naive_utc_now
from server.core.errors import BackendUnavailableError
from server.core.leases import LeaseLost
from server.knowledge.app import extractors, ingest_jobs, ingest_run, private_sync
from server.knowledge.app.extractors import (
    ExtractionFailed,
    ExtractorBusy,
    ExtractorUnavailable,
    FormatUnavailable,
    SourceReadFailed,
    SourceSizeMismatch,
)
from server.knowledge.domain import media
from server.knowledge.domain.ingest_states import JobFailed
from server.knowledge.store.ingestions import Lane
from server.knowledge.workers import transcribe
from server.observability import metrics, metrics_gauges
from server.observability.otel import traced
from tests.unit.test_ingest_transcript import Maps, maps  # noqa: F401
from tests.unit.test_knowledge_ingest import World, world  # noqa: F401
from tests.unit.test_media_ingest import (  # noqa: F401
    Transcriber,
    _artifact,
    _held,
    _Hosts,
    _job,
    _queued,
    _transcribe,
    stt,
)

Counted = list[tuple[str, dict[str, Any]]]


@pytest.fixture
def counted(monkeypatch: pytest.MonkeyPatch) -> Counted:
    """What the stage recorded, in order: ("job", attributes) and ("seconds", ...)."""
    seen: Counted = []
    monkeypatch.setattr(metrics, "record_stt_job", lambda **kw: seen.append(("job", kw)))
    monkeypatch.setattr(metrics, "record_stt_seconds", lambda **kw: seen.append(("seconds", kw)))
    return seen


def _ends(seen: Counted) -> list[dict[str, Any]]:
    return [kw for kind, kw in seen if kind == "job"]


# ---- each run's end, counted once ----------------------------------------------------


def test_a_transcribed_run_counts_its_seconds_and_its_end(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    counted: Counted,
) -> None:
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    assert counted == [
        ("seconds", {"seconds": 95.0, "backend": "local"}),
        ("job", {"state": "transcribed", "backend": "local"}),
    ]


def test_a_run_that_waits_counts_waiting(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    counted: Counted,
) -> None:
    from starlette.responses import Response

    stt.answer = lambda: Response(b"", status_code=429, headers={"Retry-After": "45"})
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    assert _job(world, job_id)["error_code"] == "extractor_busy"
    assert counted == [("job", {"state": "waiting", "backend": "local"})]


def test_a_route_that_cannot_be_read_counts_waiting_under_no_backend(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    counted: Counted,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job_id = _queued(world)
    extractors._declared.clear()
    extractors._unreadable.clear()
    monkeypatch.setattr(extractors, "transport", _Hosts({}))
    assert _transcribe(world, job_id) == "pending"
    assert _job(world, job_id)["error_code"] == media.Waits.EXTRACTOR_UNAVAILABLE
    assert counted == [("job", {"state": "waiting", "backend": "none"})]


def test_a_failed_run_counts_failed(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    counted: Counted,
) -> None:
    from starlette.responses import Response

    blank = [{"speaker": "", "start": 0.0, "end": 1.0, "text": " "}]
    stt.answer = lambda: Response(_artifact(turns=blank))
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "failed"
    assert _ends(counted) == [{"state": "failed", "backend": "local"}]


def test_a_run_tried_again_counts_retried(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    counted: Counted,
) -> None:
    from server.knowledge.app import media as app_media

    stt.ledger_fails = len(app_media.LEDGER_TRIES)
    job_id = _queued(world)
    assert _transcribe(world, job_id) == "pending"
    # The ledger is a store: its outage holds the job, which runs again as a retry.
    assert _job(world, job_id)["error_code"] == "dependency_hold"
    assert _ends(counted) == [{"state": "retried", "backend": "local"}]


class _Span:
    def __init__(self, attributes: dict[str, Any]) -> None:
        self.attributes = dict(attributes)

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[key] = value


@pytest.fixture
def spans(monkeypatch: pytest.MonkeyPatch) -> list[_Span]:
    """The `knowledge.transcribe` spans the stage opened, in order."""
    opened: list[_Span] = []

    @contextlib.contextmanager
    def traced(name: str, **attributes: Any) -> Iterator[_Span]:
        assert name == "knowledge.transcribe"
        opened.append(_Span(attributes))
        yield opened[-1]

    monkeypatch.setattr(ingest_run, "traced", traced)
    return opened


def test_an_answered_or_a_busy_call_names_its_outcome_on_its_span(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    spans: list[_Span],
) -> None:
    """Fails when a call's span carries a file's name, or ends without an outcome."""
    from starlette.responses import Response

    assert _transcribe(world, _queued(world)) == "pending"
    stt.answer = lambda: Response(b"", status_code=429, headers={"Retry-After": "45"})
    assert _transcribe(world, _queued(world)) == "pending"
    route = {"backend": "local", "model": "transducer-0.6b-int8"}
    assert [s.attributes for s in spans] == [
        {**route, "seconds": 95.0, "outcome": "answered"},
        {**route, "outcome": "busy"},
    ]


@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        (ExtractionFailed("no_speech", "m"), "no_speech"),
        (ingest_run.JobGone(), "cut"),
        (JobFailed("cancelled", "m"), "cut"),
        (ExtractorBusy("m", 45.0), "busy"),
        (FormatUnavailable("m"), "no_extractor"),
        (ExtractorUnavailable("m"), "unavailable"),
        (SourceReadFailed("m"), "source_read"),
        (SourceSizeMismatch("m"), "source_read"),
        (LeaseLost(), "lease_lost"),
        (JobFailed("too_large", "m"), "too_large"),
        (RuntimeError("defect"), "error"),
    ],
)
def test_every_way_a_call_ends_has_its_span_outcome(error: Exception, outcome: str) -> None:
    assert ingest_run._call_outcome(error) == outcome


def test_an_erased_or_cancelled_run_counts_cut(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    counted: Counted,
    spans: list[_Span],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a call an erasure or a cancel stopped leaves its span without an
    outcome, or counts as another end."""
    monkeypatch.setattr(ingest_run, "WATCH_S", 0.01)
    erased_id = _queued(world)

    async def erased() -> bool:
        world.jobs = [j for j in world.jobs if j["ingestion_id"] != erased_id]
        return False

    assert _held(world, stt, erased_id, erased) is None
    stt.started = asyncio.Event()  # the next run's loop
    cancelled_id = _queued(world)

    async def cancelled() -> bool:
        world.cancels.append(cancelled_id)
        return False

    assert _held(world, stt, cancelled_id, cancelled) == "cancelled"
    assert stt.cut == 2
    assert counted == [
        ("job", {"state": "cut", "backend": "local"}),
        ("job", {"state": "cut", "backend": "local"}),
    ]
    assert [span.attributes.get("outcome") for span in spans] == ["cut", "cut"]


def test_a_call_whose_own_run_is_cancelled_names_stopped_on_its_span(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    spans: list[_Span],
) -> None:
    """Fails when a call cut by a cancel of its own run (its worker stopping, or its pass
    cut) leaves its span without an outcome: the cancel is no Exception."""
    job_id = _queued(world)

    async def scenario() -> None:
        stt.hold = asyncio.Event()
        run = asyncio.ensure_future(
            ingest_run.take_and_run(_job(world, job_id), lane=Lane.TRANSCRIBE)
        )
        await asyncio.wait_for(stt.started.wait(), timeout=5)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run

    asyncio.run(scenario())
    assert stt.cut == 1
    assert [span.attributes.get("outcome") for span in spans] == ["stopped"]


# ---- what the instruments carry --------------------------------------------------------


class _Counter:
    def __init__(self) -> None:
        self.added: list[tuple[float, dict[str, str]]] = []

    def add(self, value: float, attributes: dict[str, str]) -> None:
        self.added.append((value, attributes))


def test_the_counters_carry_the_state_and_the_backend_alone_and_nothing_in_a_mirror(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an attribute is added (a file name, a namespace) or a value runs long, or
    when a job in a mirror is counted."""
    jobs, seconds = _Counter(), _Counter()
    monkeypatch.setattr(metrics, "_stt_jobs", jobs)
    monkeypatch.setattr(metrics, "_stt_audio_seconds", seconds)
    metrics.record_stt_job(state="transcribed", backend="openai_compatible")
    metrics.record_stt_seconds(seconds=95.5, backend="local")
    assert jobs.added == [(1, {"state": "transcribed", "backend": "openai_compatible"})]
    assert seconds.added == [(95.5, {"backend": "local"})]
    metrics.record_stt_job(state="x" * 40, backend="y" * 40)
    assert jobs.added[-1][1] == {"state": "x" * 16, "backend": "y" * 24}
    with private_sync.scope():
        metrics.record_stt_job(state="transcribed", backend="local")
        metrics.record_stt_seconds(seconds=95.5, backend="local")
        # The call's span is not opened either.
        with traced("knowledge.transcribe", backend="local", model="m") as span:
            assert span is None
    assert len(jobs.added) == 2 and len(seconds.added) == 1


# ---- the queue's age ---------------------------------------------------------------------


class _Meter:
    def __init__(self) -> None:
        self.gauges: dict[str, tuple[Any, str]] = {}

    def create_observable_gauge(
        self, *, name: str, callbacks: Any, unit: str = "", **_: Any
    ) -> None:
        self.gauges[name] = (callbacks[0], unit)

    def __getattr__(self, _name: str) -> Any:
        return lambda **_kw: None


@pytest.fixture
def age_gauge(monkeypatch: pytest.MonkeyPatch) -> Any:
    """The queue-age gauge's callback as the meter registers it, from no reading."""
    monkeypatch.setattr(metrics_gauges, "_stt_queue_age", {})
    monkeypatch.setattr(transcribe, "_aged_at", None)
    meter = _Meter()
    metrics_gauges._register_worker_gauges(meter)
    callback, unit = meter.gauges["loom.knowledge.stt.queue_age_seconds"]
    # Read by Prometheus as loom_knowledge_stt_queue_age_seconds, the alert's series.
    assert unit == "s"
    return callback


def _read(callback: Any) -> list[tuple[float, dict[str, str]]]:
    return [(o.value, dict(o.attributes)) for o in callback(None)]


def test_the_age_ages_since_its_reading_and_goes_stale_after_its_freshness(
    age_gauge: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [1_000_000.0]
    monkeypatch.setattr(metrics_gauges.time, "time", lambda: now[0])
    metrics_gauges.set_stt_queue_age("audio", 3_700.0, route_up=False, fresh_s=600.0)
    assert _read(age_gauge) == [(3_700.0, {"format": "audio", "route": "down"})]
    now[0] += 60
    assert _read(age_gauge) == [(3_760.0, {"format": "audio", "route": "down"})]
    now[0] += 541
    assert _read(age_gauge) == []
    # An empty queue stays at 0, whatever time passes.
    metrics_gauges.set_stt_queue_age("video", 0.0, route_up=True, fresh_s=600.0)
    now[0] += 300
    assert _read(age_gauge) == [(0.0, {"format": "video", "route": "up"})]


@pytest.mark.parametrize(("idle_s", "fresh_s"), [(30, 600.0), (1_800, 3_720.0)])
def test_a_reading_stands_past_two_of_the_longest_gaps_between_readings(
    age_gauge: Any,
    monkeypatch: pytest.MonkeyPatch,
    settings_override: Any,
    idle_s: int,
    fresh_s: float,
) -> None:
    """Fails when an idle interval longer than the freshness drops the series between two
    readings, so the alert's `for` never completes while nothing runs."""
    settings_override(knowledge_transcribe_idle_interval_seconds=idle_s)
    now = [1_000_000.0]
    monkeypatch.setattr(metrics_gauges.time, "time", lambda: now[0])
    _stub_reading(monkeypatch, {"audio": naive_utc_now() - timedelta(hours=2)}, {})
    asyncio.run(transcribe._read_queue_age())
    now[0] += fresh_s
    assert {a["format"] for _, a in _read(age_gauge)} == {"audio", "video"}
    now[0] += 1
    assert _read(age_gauge) == []


def _stub_reading(
    monkeypatch: pytest.MonkeyPatch,
    oldest: dict[str, Any],
    declared: dict[str, Any],
    refused_orgs: Sequence[str] | None = (),
) -> list[tuple[Lane, list[str]]]:
    """The stores and the routes a reading asks, as given, with `refused_orgs` the orgs the
    passes refuse (None: unknown); the lanes it read, each with the orgs it left out."""
    reads: list[tuple[Lane, list[str]]] = []

    async def work_refused() -> list[str] | None:
        return None if refused_orgs is None else list(refused_orgs)

    async def oldest_open(lane: Lane, *, refused: list[str]) -> dict[str, Any]:
        reads.append((lane, refused))
        return oldest

    async def available_formats(formats: Any, **_: Any) -> dict[str, str]:
        assert tuple(formats) == ("audio", "video")
        return {f: url for f, url in declared.items() if f in formats and url}

    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    monkeypatch.setattr(ingest_jobs, "oldest_open", oldest_open)
    monkeypatch.setattr(extractors, "available_formats", available_formats)
    return reads


def test_a_pass_reads_each_formats_age_with_whether_its_own_route_answers(
    age_gauge: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when one format's live route makes another's old jobs read up, the reading
    runs at every pass, a format with no open job reads an age, or the age counts the jobs
    of an org the passes refuse."""
    hour_ago = naive_utc_now() - timedelta(hours=1)
    declared = {"audio": "http://stt", "video": ""}
    oldest = {"audio": hour_ago, "video": hour_ago}
    reads = _stub_reading(monkeypatch, oldest, declared, refused_orgs=["suspended"])
    asyncio.run(transcribe._read_queue_age())
    by = {a["format"]: (age, a["route"]) for age, a in _read(age_gauge)}
    assert by["audio"][1] == "up" and by["video"][1] == "down"
    assert all(3_600 <= age < 3_700 for age, _ in by.values())
    assert reads == [(Lane.TRANSCRIBE, ["suspended"])]
    # Within AGE_EVERY_S, a pass reads nothing.
    declared["video"] = "http://stt"
    asyncio.run(transcribe._read_queue_age())
    assert len(reads) == 1
    transcribe._aged_at = None
    _stub_reading(monkeypatch, {"audio": hour_ago}, declared)
    asyncio.run(transcribe._read_queue_age())
    by = {a["format"]: (age, a["route"]) for age, a in _read(age_gauge)}
    assert by["video"] == (0.0, "up") and by["audio"][1] == "up"


@pytest.mark.parametrize(
    "error", [BackendUnavailableError("down", operation="query"), RuntimeError("defect")]
)
def test_a_reading_that_fails_sets_nothing_and_raises_nothing(
    age_gauge: Any, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """The reading runs inside the pass that holds the running calls: no failure of it may
    end the pass, which would cut them. The gauge goes stale instead."""

    async def unanswered(lane: Lane, **_: Any) -> Any:
        raise error

    _stub_reading(monkeypatch, {}, {})
    monkeypatch.setattr(ingest_jobs, "oldest_open", unanswered)
    asyncio.run(transcribe._read_queue_age())
    assert _read(age_gauge) == []


def test_a_reading_while_the_refused_orgs_are_unknown_sets_nothing(
    age_gauge: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the age is read while the orgs the passes refuse are unknown: a suspended
    org's old job, which no pass takes, would count and page."""
    reads = _stub_reading(monkeypatch, {"audio": naive_utc_now()}, {}, refused_orgs=None)
    asyncio.run(transcribe._read_queue_age())
    assert reads == [] and _read(age_gauge) == []


def test_a_route_set_by_media_type_alone_reads_up(
    world: World,  # noqa: F811
    stt: Transcriber,  # noqa: F811
    age_gauge: Any,
    monkeypatch: pytest.MonkeyPatch,
    settings_override: Any,
) -> None:
    """A deployment that routes audio by its media type alone transcribes it (a job goes by
    its content type): its route reads up. One that cannot be read reads down."""
    settings_override(
        document_extractors_json='{"audio/mpeg": "http://stt", "video": "http://gone"}'
    )
    hour_ago = naive_utc_now() - timedelta(hours=1)
    monkeypatch.setattr(org_registry, "work_refused", lambda: _answer([]))
    monkeypatch.setattr(
        ingest_jobs,
        "oldest_open",
        lambda lane, **_: _answer({"audio": hour_ago, "video": hour_ago}),
    )
    asyncio.run(transcribe._read_queue_age())
    assert {a["format"]: a["route"] for _, a in _read(age_gauge)} == {
        "audio": "up",
        "video": "down",
    }


async def _answer(value: Any) -> Any:
    return value
