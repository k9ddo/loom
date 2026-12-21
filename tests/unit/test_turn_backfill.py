"""`discussion_turn_backfill`: a transcript an older build wrote gets the turn map of its
revision, from one read of the store while it has the transcript or from a Meet
export's stored text, and nothing else of it changes. A map never names a person a
speaker erasure keeps out of the namespace. The documents, maps, states,
leases and registry are in-memory fakes, every other statement reaches a recording
client, and the store answers through the recording tests' mock transport. Every
response is written here."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx
import pytest

from server.clients import recording
from server.core import leases, org_registry
from server.core.ch import sequential_reads_active
from server.knowledge.app import mirrors, private_sync, source_controls, source_sync_recording
from server.knowledge.app import sources as source_ops
from server.knowledge.app import turn_backfill as bf
from server.knowledge.domain.discussion import TurnMap
from server.knowledge.domain.source_controls import ControlsUnreadable
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource, turn_lease_name
from server.knowledge.store import discussion_turns
from server.knowledge.store import documents as documents_repo
from server.knowledge.store import sources as source_store
from server.knowledge.store.discussion_turns import PendingDoc
from server.knowledge.workers import turn_backfill as worker
from server.settings import settings
from server.workers import pass_context
from tests.unit.ch_fake import RecordingCH
from tests.unit.test_drive_transcript_turns import MARKERS
from tests.unit.test_knowledge_source_recordings import (
    MEETING,
    PARTICIPANTS_SCOPE,
    ZOOM_SCOPES,
    _Stores,
    _zoom_recording,
)

pytestmark = pytest.mark.usefixtures("draw_scope")

ORG, NS = "acme", "calls-ns"
MIRROR = "acl-" + "1" * 24
STARTED = "2026-11-03T14:00:00Z"
SECOND_URL = "https://files.zoom.us/rec/download/def"
SECOND_VTT = "WEBVTT\n\n00:00:02.000 --> 00:00:05.000\nBen Ode: After the restart.\n"
LOG = "loom.knowledge.turn_backfill"


def _uri(uuid: str) -> str:
    return f"https://api.zoom.us/v2/meetings/{recording.uuid_path(uuid)}/recordings"


def _zoom_src(name: str = "calls", **changed: Any) -> KnowledgeSource:
    fields: dict[str, Any] = {
        "config": {"provider": "zoom", "ids": [MEETING]},
        "credential_enc": "sealed",
    }
    return KnowledgeSource(ORG, NS, name, "recording", f"id-{name}", **(fields | changed))


def _drive_src(name: str = "drive", **changed: Any) -> KnowledgeSource:
    return KnowledgeSource(ORG, NS, name, "gdrive", f"id-{name}", **changed)


def _mirrored(name: str = "shared-drive") -> KnowledgeSource:
    return _drive_src(name, access=MIRRORED_ACCESS)


def _key(src: KnowledgeSource) -> str:
    return f"{src.org}/{src.namespace}/{src.name}"


@dataclass
class _Doc:
    namespace: str
    source_uri: str
    content: str
    tags: tuple[str, ...]
    metadata: dict[str, Any]
    revision: int = 1
    version: int = 10


class _Zoom(_Stores):
    """The recording tests' store, with a download's status and a recording read's
    whole answer settable."""

    def __init__(self) -> None:
        super().__init__()
        self.download_status: dict[str, int] = {}
        self.recording_answer: dict[str, httpx.Response] = {}

    def answer(self, request: httpx.Request) -> httpx.Response:
        url, path = str(request.url), request.url.path
        if (status := self.download_status.get(url)) is not None:
            self.requests.append(request)
            return httpx.Response(status)
        if request.url.host == "api.zoom.us" and path.startswith("/v2/meetings/"):
            uuid = unquote(unquote(request.url.raw_path.decode().split("/")[3]))
            if (answer := self.recording_answer.get(uuid)) is not None:
                self.requests.append(request)
                return answer
        return super().answer(request)

    def fetches(self) -> list[str]:
        """The instances whose recording was read, in order."""
        return [
            unquote(unquote(r.url.raw_path.decode().split("/")[3]))
            for r in self.requests
            if r.url.host == "api.zoom.us" and r.url.path.startswith("/v2/meetings/")
        ]

    def downloads(self) -> int:
        return sum(r.url.host == "files.zoom.us" for r in self.requests)


@dataclass
class _World:
    zoom: _Zoom
    sources: list[KnowledgeSource] = field(default_factory=list)
    docs: dict[tuple[str, str], _Doc] = field(default_factory=dict)
    maps: dict[tuple[str, str, int], TurnMap] = field(default_factory=dict)
    # Each write_turn_maps call: (namespace, source_uri, revision, precision) of its maps.
    inserts: list[list[tuple[str, str, int, str]]] = field(default_factory=list)
    states: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    state_writes: list[tuple[str, str]] = field(default_factory=list)
    sync_states: dict[str, dict[str, Any]] = field(default_factory=dict)
    links_on: bool | Exception = False
    mirror: str = MIRROR
    lease_error: dict[str, BaseException] = field(default_factory=dict)  # by source name
    # The store reads in order, each with whether it ran with sequential consistency.
    reads: list[tuple[str, bool]] = field(default_factory=list)
    # What a read raises, by its name and namespace.
    fail: dict[tuple[str, str], BaseException] = field(default_factory=dict)
    events: list[str] = field(default_factory=list)  # scope, mirror read and lease order
    credentials: list[str] = field(default_factory=list)  # sources whose credential was read
    rewritten: dict[str, int] = field(default_factory=dict)  # uri -> revision a reread finds
    ch: RecordingCH = field(default_factory=RecordingCH)

    # -- documents

    def zoom_doc(self, uuid: str, *, content: str | None = None, src: str = "calls") -> _Doc:
        """A transcript an older build wrote for `uuid` without its map, and its recording
        in the store; its text is the store's render unless `content` is given."""
        self.zoom.recordings.setdefault(uuid, _zoom_recording())
        doc = _Doc(
            NS,
            _uri(uuid),
            content if content is not None else _rendered(self, uuid),
            ("source-kind:design_doc", f"source:{src}"),
            {
                "source_kind": "recording",
                "source_name": src,
                "source_revision": STARTED,
                "ingested_from": uuid,
                "ingested_format": "transcript",
                "source_modified_at": STARTED,
            },
        )
        self.docs[(NS, doc.source_uri)] = doc
        return doc

    def drive_doc(
        self, n: int, *, content: str = MARKERS, src: str = "drive", namespace: str = NS
    ) -> _Doc:
        tag = f"source:{src}" if namespace == NS else f"source-id:id-{src}"
        doc = _Doc(
            namespace,
            f"gdrive:file-{n:04d}",
            content,
            ("source-kind:design_doc", f"source:{src}", tag),
            {
                "source_kind": "gdrive",
                "source_name": src,
                "ingested_format": "transcript",
                "source_modified_at": "2026-11-03T15:00:00Z",
            },
        )
        self.docs[(namespace, doc.source_uri)] = doc
        return doc

    def precisions(self) -> dict[str, str]:
        return {uri: tm.time_precision for (_ns, uri, _rev), tm in sorted(self.maps.items())}

    def _read(self, what: str, namespace: str) -> None:
        self.reads.append((what, sequential_reads_active()))
        if (error := self.fail.get((what, namespace))) is not None:
            raise error

    def _mine(self, namespace: str, tag: str) -> list[_Doc]:
        return sorted(
            (d for d in self.docs.values() if d.namespace == namespace and tag in d.tags),
            key=lambda d: d.source_uri,
        )

    # -- the stores' functions

    async def all_active_sources(self) -> list[KnowledgeSource]:
        return list(self.sources)

    async def inactive_namespaces(self, pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
        return set()

    async def read_backfill_state(self, org: str, namespace: str, key: str) -> dict[str, Any]:
        self._read("state", namespace)
        return json.loads(json.dumps(self.states.get((namespace, key), {})))

    async def write_backfill_state(
        self, org: str, namespace: str, key: str, detail: dict[str, Any]
    ) -> None:
        self.state_writes.append((namespace, key))
        # Stored as `source_store.write_backfill_state` stores it: keys sorted, the
        # failure counts' included.
        self.states[(namespace, key)] = json.loads(json.dumps(detail, sort_keys=True))

    async def read_states(self, org: str, namespace: str, names: dict[str, str], **_: Any) -> Any:
        self._read("sync_state", namespace)
        return {
            n: {"state_value": "", "detail": json.dumps(self.sync_states[n])}
            for n in names
            if n in self.sync_states
        }

    async def source_max_version(self, org: str, namespace: str, tag: str) -> int:
        self._read("max_version", namespace)
        return max((d.version for d in self._mine(namespace, tag)), default=0)

    def _pending(self, namespace: str, tag: str) -> list[_Doc]:
        return [
            d
            for d in self._mine(namespace, tag)
            if d.metadata.get("ingested_format") == "transcript"
            and (namespace, d.source_uri, d.revision) not in self.maps
        ]

    async def pending_documents(
        self, org: str, namespace: str, tag: str, *, after: str, limit: int
    ) -> list[PendingDoc]:
        self._read("pending", namespace)
        found = [d for d in self._pending(namespace, tag) if d.source_uri > after][:limit]
        return [
            PendingDoc(
                ORG,
                namespace,
                d.source_uri,
                d.revision,
                "",
                "-",
                "-",
                "-",
                json.dumps(d.metadata),
                d.version,
            )
            for d in found
        ]

    async def pending_count(self, org: str, namespace: str, tag: str) -> int:
        self._read("pending_count", namespace)
        return len(self._pending(namespace, tag))

    async def write_turn_maps(self, items: list[tuple[PendingDoc, TurnMap]]) -> None:
        if not items:
            return
        self.inserts.append(
            [(r.namespace, r.source_uri, r.revision, tm.time_precision) for r, tm in items]
        )
        for r, tm in items:
            self.maps[(r.namespace, r.source_uri, r.revision)] = tm

    def _stored(self, namespace: str, uri: str) -> SimpleNamespace | None:
        doc = self.docs.get((namespace, uri))
        if doc is None:
            return None
        revision = self.rewritten.get(uri, doc.revision)
        return SimpleNamespace(source_uri=uri, revision=revision, content=doc.content)

    async def get_one(self, org: str, namespace: str, uri: str) -> Any:
        self._read("document", namespace)
        return self._stored(namespace, uri)

    async def get_many_by_uris(self, org: str, namespace: str, uris: list[str]) -> list[Any]:
        self._read("documents", namespace)
        return [s for u in uris if (s := self._stored(namespace, u)) is not None]

    # -- around the sources

    def credential_of(self, src: KnowledgeSource, *, warn: bool = True) -> str:
        assert warn is False
        self.credentials.append(src.name)
        return '{"account_id": "acc", "client_id": "zc", "client_secret": "zs"}'

    async def live_mirror(self, org: str, namespace: str) -> str:
        self.events.append("live_mirror")
        return self.mirror

    @contextlib.asynccontextmanager
    async def cluster_lease(self, name: str, *, ttl_s: float, **_: Any) -> AsyncIterator[None]:
        assert ttl_s == 120.0
        self.events.append(f"lease:{name}")
        source = name.rsplit("/", 1)[-1]
        if (error := self.lease_error.get(source)) is not None:
            raise error
        yield

    async def controls_of(self, src: KnowledgeSource) -> Any:
        if isinstance(self.links_on, Exception):
            raise self.links_on
        return SimpleNamespace(recording_links=self.links_on)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World(_Zoom())
    client = httpx.AsyncClient(transport=httpx.MockTransport(w.zoom.answer))
    monkeypatch.setattr(recording, "get_client", lambda: client)
    for name in (
        "all_active_sources",
        "inactive_namespaces",
        "read_backfill_state",
        "write_backfill_state",
        "read_states",
    ):
        monkeypatch.setattr(source_store, name, getattr(w, name))
    for name in (
        "source_max_version",
        "pending_documents",
        "pending_count",
        "write_turn_maps",
    ):
        monkeypatch.setattr(discussion_turns, name, getattr(w, name))
    monkeypatch.setattr(documents_repo, "get_one", w.get_one)
    monkeypatch.setattr(documents_repo, "get_many_by_uris", w.get_many_by_uris)
    monkeypatch.setattr(source_ops, "credential_of", w.credential_of)
    monkeypatch.setattr(source_controls, "controls_of", w.controls_of)
    monkeypatch.setattr(org_registry, "work_refused", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        org_registry, "takes_work", lambda org, refused: refused is not None and org not in refused
    )
    monkeypatch.setattr(leases, "cluster_lease", w.cluster_lease)
    monkeypatch.setattr(mirrors, "live_mirror", w.live_mirror)
    real_scope = private_sync.scope

    @contextlib.contextmanager
    def scope() -> Iterator[None]:
        w.events.append("scope")
        with real_scope():
            yield

    monkeypatch.setattr(private_sync, "scope", scope)
    w.ch.install(monkeypatch)
    return w


def _listing(uuid: str) -> Any:
    return source_sync_recording.listing_meta(
        {"id": uuid, "uri": _uri(uuid), "modifiedTime": STARTED, "name": "", "meeting_id": ""}
    )


def _rendered(world: _World, uuid: str, *, first_file: bool = False) -> str:
    """The text the store's recording of `uuid` renders to now (with `first_file`, its
    first transcript file alone, as a build that read one file wrote it)."""
    session = source_sync_recording.Session("zoom", "tok", frozenset(ZOOM_SCOPES.split()))
    source = source_sync_recording.ZoomDiscussionSource(_zoom_src(), session, recording_links=False)
    described, rec = asyncio.run(source.describe(_listing(uuid)))
    texts = asyncio.run(source.download(rec))
    if first_file:
        rec, texts = (
            source_sync_recording.ZoomRecording(rec.topic, "", rec.files[:1], ()),
            texts[:1],
        )
    world.zoom.requests.clear()
    return source.render(described, rec, texts, new=False).text


def _two_files() -> dict[str, Any]:
    """A recording stopped and started again: two transcript files, each with its start."""
    rec = _zoom_recording(recording_start=STARTED)
    first = rec["recording_files"][1]
    second = {
        **first,
        "id": "f2",
        "download_url": SECOND_URL,
        "recording_start": "2026-11-03T14:20:00Z",
    }
    rec["recording_files"].append(second)
    return rec


def _run(deadline_s: float = 600.0, *, resume: str = "") -> tuple[bf.BackfillResult, Any]:
    """One pass in a fresh pass context, which `asyncio.run` copies into its task: no
    caller holds a pass, so `ensure_pass` opens one."""
    with pass_context.ensure_pass(bf.WORKER) as ctx:
        ctx.resume_cursor = resume
        result = asyncio.run(bf.run_backfill(deadline_s=deadline_s))
    return result, ctx


def _state(world: _World, src: KnowledgeSource) -> dict[str, Any]:
    return world.states.get((NS, f"discussion_turn_backfill:{src.name}"), {})


# -- Zoom: one read of the store


def test_a_transcript_rendered_again_to_its_stored_text_gets_its_turn_map(world: _World) -> None:
    src = _zoom_src()
    world.sources = [src]
    doc = world.zoom_doc("r000")
    before = (doc.content, dict(doc.metadata), doc.revision, doc.version)
    result, ctx = _run()
    assert world.inserts == [[(NS, doc.source_uri, 1, "turn")]]
    tm = world.maps[(NS, doc.source_uri, 1)]
    assert tm.recording_files == 1 and tm.recording_link == ""
    assert tm.item_time is not None and tm.item_time.isoformat() == "2026-11-03T14:00:00+00:00"
    # Nothing of the document changed, and no statement reached ClickHouse: no document,
    # chunk or memory row was written.
    assert (doc.content, doc.metadata, doc.revision, doc.version) == before
    assert "source_meeting_id" not in doc.metadata
    assert world.ch.calls == []
    # The read was whole and mapped every transcript: the state says so, with no count.
    assert _state(world, src) == {
        "cursor": "",
        "done_at": 10,
        "failures": {},
        "source_id": src.source_id,
    }
    assert "pending_count" not in [what for what, _ in world.reads]
    assert all(sequential for _, sequential in world.reads)
    assert ctx.public_counts == {"turn": 1, "marker": 0, "section": 0, "pending": 0}
    assert (result.failed, result.errors, ctx.idle) == (0, [], False)
    assert world.events == [f"lease:{turn_lease_name(ORG, NS, 'calls')}"]


def test_a_transcript_written_from_its_first_file_is_mapped_from_that_file(world: _World) -> None:
    world.sources = [_zoom_src()]
    world.zoom.recordings["r000"] = _two_files()
    world.zoom.files[SECOND_URL] = SECOND_VTT
    doc = world.zoom_doc("r000", content=_rendered(world, "r000", first_file=True))
    assert doc.content != _rendered(world, "r000")
    _run()
    assert world.precisions() == {doc.source_uri: "turn"}
    assert world.maps[(NS, doc.source_uri, 1)].recording_files == 1
    # One download a file: the first file's render reads no file again.
    assert world.zoom.downloads() == 2


def test_a_transcript_whose_text_changed_in_the_store_reads_section(world: _World) -> None:
    world.sources = [_zoom_src()]
    doc = world.zoom_doc(
        "r000", content="# 00:01–00:09: An older text.\n\nAna Lima: An older text."
    )
    _run()
    assert world.precisions() == {doc.source_uri: "section"}
    tm = world.maps[(NS, doc.source_uri, 1)]
    assert tm.turns == () and tm.item_time is not None


@pytest.mark.parametrize(
    "lost", ["recording-gone", "download-404", "download-off-host", "first-file-too-large"]
)
def test_a_transcript_the_store_no_longer_has_reads_section_at_once(
    world: _World, lost: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.sources = [_zoom_src()]
    doc = world.zoom_doc("r000")
    if lost == "recording-gone":
        world.zoom.recordings["r000"] = None
    elif lost == "download-404":
        world.zoom.download_status["https://files.zoom.us/rec/download/abc"] = 404
    elif lost == "download-off-host":
        world.zoom.recordings["r000"] = _zoom_recording(download_url="https://example.com/t.vtt")
    else:
        monkeypatch.setattr(settings, "knowledge_source_sync_max_file_bytes", 10)
    result, _ = _run()
    assert world.precisions() == {doc.source_uri: "section"}
    assert _state(world, _zoom_src())["failures"] == {}
    assert (result.failed, result.refused, result.rate_limited) == (0, 0, 0)


@pytest.mark.parametrize("stop", ["429", "rate-limit-403", "401", "token-429"])
def test_a_rate_limit_or_a_401_stops_the_source_before_the_transcript(
    world: _World, stop: str
) -> None:
    src = _zoom_src()
    world.sources = [src]
    first, second = world.zoom_doc("r000"), world.zoom_doc("r001")
    if stop == "429":
        world.zoom.recording_status["r000"] = 429
    elif stop == "rate-limit-403":
        body = {"error": {"status": "RESOURCE_EXHAUSTED"}}
        world.zoom.recording_answer["r000"] = httpx.Response(403, json=body)
    elif stop == "401":
        world.zoom.recording_status["r000"] = 401
    else:
        world.zoom.token_status = 429
    result, ctx = _run()
    assert world.inserts == [] and world.maps == {}
    # No try is counted and the cursor stays before the transcript: the next pass reads
    # it first.
    assert _state(world, src).get("failures", {}) == {}
    assert _state(world, src).get("cursor", "") == ""
    assert world.zoom.fetches() == ([] if stop == "token-429" else ["r000"])
    assert result.rate_limited == (0 if stop == "401" else 1)
    assert (result.refused, result.failed) == (0, 0)
    assert ctx.public_counts["pending"] == 2
    world.zoom.recording_status.clear()
    world.zoom.recording_answer.clear()
    world.zoom.token_status = 200
    _run()
    assert world.precisions() == {first.source_uri: "turn", second.source_uri: "turn"}


@pytest.mark.parametrize(
    "where",
    ["recording-403", "recording-400", "recording-422", "download-403"],
)
def test_a_refused_read_counts_one_try_and_stops_the_source_past_it(
    world: _World, where: str, caplog: pytest.LogCaptureFixture
) -> None:
    src = _zoom_src()
    world.sources = [src]
    refused, after = world.zoom_doc("r000"), world.zoom_doc("r001")
    kind, status = where.split("-")
    if kind == "recording":
        world.zoom.recording_status["r000"] = int(status)
    else:
        world.zoom.recordings["r000"] = _zoom_recording(download_url=SECOND_URL)
        world.zoom.download_status[SECOND_URL] = int(status)
    with caplog.at_level(logging.WARNING, logger=LOG):
        result, _ = _run()
    assert world.maps == {}
    assert (result.refused, result.failed) == (1, 0)
    # The source stops for the pass: the next transcript is not read.
    assert world.zoom.fetches() == ["r000"]
    state = _state(world, src)
    assert state["failures"] == {f"{refused.source_uri}@1": 1}
    assert state["cursor"] == refused.source_uri
    assert [r.getMessage() for r in caplog.records if r.name == LOG] == [
        f"discussion_turn_backfill: {_key(src)}: recording read refused: http_{status}"
    ]
    # The next pass starts after the refused transcript.
    world.zoom.requests.clear()
    _run()
    assert world.zoom.fetches()[0] == "r001"
    assert world.precisions() == {after.source_uri: "turn"}


def test_a_transcript_refused_on_five_passes_reads_section(world: _World) -> None:
    src = _zoom_src()
    world.sources = [src]
    doc = world.zoom_doc("r000")
    world.zoom.recording_status["r000"] = 403
    for n in range(1, bf.MAX_ATTEMPTS):
        _run()
        assert world.maps == {} and _state(world, src)["failures"] == {f"{doc.source_uri}@1": n}
    result, _ = _run()
    assert world.precisions() == {doc.source_uri: "section"}
    assert _state(world, src)["failures"] == {} and result.refused == 1


def test_a_credential_refused_for_every_recording_takes_four_laps_before_any_section(
    world: _World,
) -> None:
    """A credential rotated to an app without the recording scope answers 403 for every
    recording: one try a pass, so 30 transcripts keep waiting for 120 passes, time to
    rotate it, and the first reads `section` on pass 121."""
    world.sources = [_zoom_src()]
    for n in range(30):
        world.zoom_doc(f"r{n:03d}")
        world.zoom.recording_status[f"r{n:03d}"] = 403
    for _ in range(120):
        world.zoom.requests.clear()
        result, _ctx = _run()
        assert len(world.zoom.fetches()) == 1 and result.refused == 1
    assert world.maps == {}
    _run()
    assert world.precisions() == {_uri("r000"): "section"}


def test_past_failures_kept_the_smallest_address_is_dropped_and_the_largest_reach_section(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """More transcripts keep failing than the state keeps counts for (4 with 3 kept, 2
    read a pass). The state is stored with sorted keys, and each pass drops the smallest
    address it has not tried yet, never the oldest entry: the largest address keeps its
    count across laps and reads `section` on its fifth try."""
    monkeypatch.setattr(bf, "FAILURES_KEPT", 3)
    monkeypatch.setattr(bf, "ZOOM_FETCHES_PER_SOURCE", 2)
    src = _zoom_src()
    world.sources = [src]
    uris = []
    for n in range(4):
        uris.append(world.zoom_doc(f"r{n:03d}").source_uri)
        world.zoom.recording_status[f"r{n:03d}"] = 503
    counts = []
    for _ in range(9):
        _run()
        failures = _state(world, src)["failures"]
        assert len(failures) <= 3 and world.maps == {}
        counts.append({uris.index(key.rsplit("@", 1)[0]): n for key, n in failures.items()})
    # Pass 2 adds the fourth count and drops the first address; pass 4 adds the third
    # address back and drops the first again, not the fourth, the oldest entry.
    assert counts[1] == {1: 1, 2: 1, 3: 1}
    assert counts[2] == {0: 1, 1: 1, 3: 1}
    assert counts[3] == {1: 1, 2: 1, 3: 2}
    assert counts[7] == {1: 1, 2: 1, 3: 4}
    _run()
    assert world.precisions() == {uris[3]: "section"}


@pytest.mark.parametrize("failure", ["participants-503", "recording-503", "recording-not-json"])
def test_a_failed_read_counts_one_try_and_the_source_goes_on(world: _World, failure: str) -> None:
    src = _zoom_src()
    world.sources = [src]
    world.zoom.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    failing, good = world.zoom_doc("r000"), world.zoom_doc("r001")
    if failure == "participants-503":
        world.zoom.participants_status["r000"] = 503
    elif failure == "recording-503":
        world.zoom.recording_status["r000"] = 503
    else:
        world.zoom.recording_answer["r000"] = httpx.Response(200, text="not json")
    result, ctx = _run()
    assert world.precisions() == {good.source_uri: "turn"}
    assert _state(world, src)["failures"] == {f"{failing.source_uri}@1": 1}
    assert (result.failed, result.refused, ctx.public_counts["pending"]) == (0, 0, 1)


def test_a_transcript_failing_five_passes_reads_section_and_its_count_is_cleared(
    world: _World,
) -> None:
    src = _zoom_src()
    world.sources = [src]
    world.zoom.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    doc = world.zoom_doc("r000")
    world.zoom.participants_status["r000"] = 503
    for _ in range(bf.MAX_ATTEMPTS - 1):
        _run()
    # Never mapped as if the meeting had no participants while it may still be read.
    assert world.maps == {}
    _run()
    assert world.precisions() == {doc.source_uri: "section"}
    assert _state(world, src)["failures"] == {}


@pytest.mark.parametrize("answer", ["404", "400-code-200", "400-code-12702"])
def test_participants_the_store_does_not_report_leave_a_map_without_them(
    world: _World, answer: str
) -> None:
    world.sources = [_zoom_src()]
    world.zoom.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    doc = world.zoom_doc("r000")
    status, _, code = answer.partition("-code-")
    world.zoom.participants_answer["r000"] = httpx.Response(
        int(status), json={"code": int(code or 0), "message": "not reported"}
    )
    _run()
    tm = world.maps[(NS, doc.source_uri, 1)]
    assert (tm.time_precision, tm.participants) == ("turn", ())


def test_a_map_carries_the_participants_and_their_keyed_names(world: _World) -> None:
    world.sources = [_zoom_src()]
    world.zoom.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    doc = world.zoom_doc("r000")
    world.zoom.participants["r000"] = [[{"name": "Ana Lima", "user_email": "ana@example.com"}]]
    _run()
    tm = world.maps[(NS, doc.source_uri, 1)]
    assert [(p.name, p.email) for p in tm.participants] == [("Ana Lima", "ana@example.com")]
    keys = tm.speaker_keys()
    assert keys and all(k.startswith(("email:", "name:")) for k in keys)
    assert "email:ana@example.com" in keys


def test_failing_transcripts_ahead_of_a_good_one_do_not_hold_it_back(world: _World) -> None:
    src = _zoom_src()
    world.sources = [src]
    world.zoom.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    for n in range(25):
        world.zoom_doc(f"r{n:03d}")
        world.zoom.participants_status[f"r{n:03d}"] = 503
    good = world.zoom_doc("r025")
    _run()
    assert world.maps == {} and len(world.zoom.fetches()) == bf.ZOOM_FETCHES_PER_SOURCE
    _run()
    assert world.precisions() == {good.source_uri: "turn"}


def test_a_transcript_written_again_since_it_was_listed_is_passed(world: _World) -> None:
    src = _zoom_src()
    world.sources = [src]
    doc = world.zoom_doc("r000")
    world.rewritten[doc.source_uri] = 2
    result, ctx = _run()
    # Not this revision's map, and no try counted: the new revision is read on its own.
    assert world.maps == {} and _state(world, src).get("failures", {}) == {}
    assert (result.failed, ctx.public_counts["pending"]) == (0, 1)


def test_a_settled_source_costs_two_keyed_reads_a_pass(world: _World) -> None:
    src = _zoom_src()
    world.sources = [src]
    world.zoom_doc("r000")
    _run()
    world.reads.clear()
    world.zoom.requests.clear()
    writes = len(world.state_writes)
    result, ctx = _run()
    assert [what for what, _ in world.reads] == ["state", "max_version"]
    assert world.zoom.requests == [] and len(world.state_writes) == writes
    assert ctx.public_counts == {"turn": 0, "marker": 0, "section": 0, "pending": 0}
    assert ctx.idle and not result.counted.any()
    # A new transcript moves the documents' highest version past `done_at`.
    world.zoom_doc("r001").version = 11
    _run()
    assert world.precisions() == {_uri("r000"): "turn", _uri("r001"): "turn"}


def test_both_reads_of_the_pending_list_run_with_sequential_consistency(world: _World) -> None:
    src = _drive_src()
    world.sources = [src]
    for n in range(3):
        world.drive_doc(n)
    world.states[(NS, "discussion_turn_backfill:drive")] = {
        "source_id": src.source_id,
        "cursor": "gdrive:file-0001",
    }
    _run()
    # Past the cursor, then from the start up to it.
    pending = [sequential for what, sequential in world.reads if what == "pending"]
    assert pending == [True, True]
    # A stored text read on a lagging replica is at most an older revision, which is
    # passed; every other read is sequential.
    assert all(sequential for what, sequential in world.reads if what != "documents")
    assert len(world.precisions()) == 3


def test_a_full_read_reads_the_pending_count(world: _World) -> None:
    src = _drive_src()
    world.sources = [src]
    for n in range(bf.DRIVE_EXPORTS_PER_SOURCE + 5):
        world.drive_doc(n)
    _, ctx = _run()
    # One insert of the pass's share, the rest counted by a read of their own.
    assert [len(rows) for rows in world.inserts] == [bf.DRIVE_EXPORTS_PER_SOURCE]
    assert [what for what, _ in world.reads].count("pending_count") == 1
    assert ctx.public_counts["marker"] == bf.DRIVE_EXPORTS_PER_SOURCE
    assert ctx.public_counts["pending"] == 5
    assert _state(world, src)["cursor"] == f"gdrive:file-{bf.DRIVE_EXPORTS_PER_SOURCE - 1:04d}"
    assert _state(world, src)["done_at"] == 0
    _run()
    assert len(world.maps) == bf.DRIVE_EXPORTS_PER_SOURCE + 5


def test_a_zoom_source_reads_at_most_its_share_of_recordings_a_pass(world: _World) -> None:
    world.sources = [_zoom_src()]
    for n in range(bf.ZOOM_FETCHES_PER_SOURCE + 5):
        world.zoom_doc(f"r{n:03d}")
    _, ctx = _run()
    assert len(world.zoom.fetches()) == bf.ZOOM_FETCHES_PER_SOURCE
    assert [len(rows) for rows in world.inserts] == [bf.ZOOM_FETCHES_PER_SOURCE]
    assert ctx.public_counts["pending"] == 5


def test_a_state_another_source_of_the_name_wrote_reads_empty(world: _World) -> None:
    assert bf.BackfillState.of(
        {"source_id": "other", "cursor": "x", "done_at": 10}, "id-drive"
    ) == (bf.BackfillState("id-drive"))
    src = _drive_src()
    world.sources = [src]
    world.drive_doc(0)
    # A settled state of an earlier source of the name would skip this one's documents.
    world.states[(NS, "discussion_turn_backfill:drive")] = {"source_id": "other", "done_at": 10}
    _run()
    assert world.precisions() == {"gdrive:file-0000": "marker"}
    assert _state(world, src)["source_id"] == src.source_id


# -- Drive: Meet exports from their stored text


def test_a_meet_export_reads_marker_and_other_text_section(world: _World) -> None:
    src = _drive_src()
    world.sources = [src]
    world.drive_doc(0)
    world.drive_doc(1, content="# Notes\n\nNothing timed here.")
    _, ctx = _run()
    assert world.precisions() == {"gdrive:file-0000": "marker", "gdrive:file-0001": "section"}
    marker = world.maps[(NS, "gdrive:file-0000", 1)]
    assert (
        marker.item_time is not None and marker.item_time.isoformat() == "2026-11-03T15:00:00+00:00"
    )
    assert all(t.offset_end_ms is None for t in marker.turns)
    assert world.credentials == [] and world.zoom.requests == []
    assert ctx.public_counts == {"turn": 0, "marker": 1, "section": 1, "pending": 0}


# -- mirrors, failures and bounds


def test_a_mirrored_source_is_mapped_in_its_mirror_inside_its_private_scope(world: _World) -> None:
    src = _mirrored()
    world.sources = [src]
    world.drive_doc(0, src=src.name, namespace=MIRROR)
    result, ctx = _run()
    assert world.inserts == [[(MIRROR, "gdrive:file-0000", 1, "marker")]]
    # The scope first, then the mirror, then the source's own turn lease.
    assert world.events == ["scope", "live_mirror", f"lease:{turn_lease_name(ORG, NS, src.name)}"]
    assert ctx.private_work and result.private_work
    # The state lives under the mirror by source id, none in the namespace.
    assert list(world.states) == [(MIRROR, f"discussion_turn_backfill:{src.source_id}")]
    # Its figures leave nothing on the pass; it is never idle.
    assert ctx.public_counts == {"turn": 0, "marker": 0, "section": 0, "pending": 0}
    assert not result.counted.any() and not ctx.idle
    # The registration's namespace on the pass row, never the mirror's.
    assert ctx.namespace == NS
    assert world.credentials == []


def test_a_mirrored_source_with_no_live_mirror_is_passed(world: _World) -> None:
    world.sources = [_mirrored()]
    world.mirror = ""
    result, _ = _run()
    assert world.events == ["scope", "live_mirror"]
    assert (result.failed, world.reads) == (0, [])


def test_served_and_mirrored_sources_count_the_served_ones_alone(world: _World) -> None:
    served, mirrored = _drive_src(), _mirrored()
    world.sources = [served, mirrored]
    for n in range(3):
        world.drive_doc(n)
        world.drive_doc(n, src=mirrored.name, namespace=MIRROR)
    with pass_context.ensure_pass(bf.WORKER) as ctx:
        result = asyncio.run(worker.run_pass())
    assert len(world.maps) == 6
    assert ctx.public_counts == {"turn": 0, "marker": 3, "section": 0, "pending": 0}
    # A pass that reached a mirror keeps its code alone.
    assert ctx.outcome == {"code": "ok"} and result.private_work


def test_a_failed_mirrored_source_is_one_code_and_no_log(
    world: _World, caplog: pytest.LogCaptureFixture
) -> None:
    src = _mirrored()
    world.sources = [src]
    world.drive_doc(0, src=src.name, namespace=MIRROR)
    world.fail[("pending", MIRROR)] = RuntimeError(f"{MIRROR} gdrive:file-0000 failed")
    with caplog.at_level(logging.DEBUG):
        result, _ = _run()
    assert result.failed == 1 and result.errors == [f"{_key(src)}: SYNC_FAILED"]
    assert [r for r in caplog.records if r.name.startswith("loom")] == []
    with caplog.at_level(logging.DEBUG):
        with pass_context.ensure_pass(bf.WORKER) as ctx:
            asyncio.run(worker.run_pass())
    assert [r.getMessage() for r in caplog.records if r.name.startswith("loom")] == [
        "discussion_turn_backfill: SYNC_FAILED"
    ]
    # The pass's one source failed: the pass notes it, so its private row reads the code.
    assert ctx.count == 1 and ctx.outcome == {"code": "SYNC_FAILED"}
    assert world.states == {}


def test_a_mirrored_source_whose_lease_is_held_adds_no_busy_figure(world: _World) -> None:
    src = _mirrored()
    world.sources = [src]
    world.lease_error[src.name] = leases.LeaseBusy("held")
    result, _ = _run()
    assert (result.busy, result.failed, result.errors) == (0, 0, [])


@pytest.mark.parametrize(
    "src",
    [
        _zoom_src(access=MIRRORED_ACCESS),
        _zoom_src(credential_mode="connected"),
        _zoom_src(config={"provider": "meet", "ids": ["x"]}),
        KnowledgeSource(ORG, NS, "pages", "notion", "id-pages"),
        KnowledgeSource(ORG, NS, "chat", "slack", "id-chat"),
    ],
    ids=["mirrored-recording", "connected-recording", "not-zoom", "another-kind", "slack"],
)
def test_a_source_the_backfill_does_not_map_is_passed(world: _World, src: KnowledgeSource) -> None:
    world.sources = [src]
    world.zoom_doc("r000", content="text", src=src.name)
    result, ctx = _run()
    assert world.events == [] and world.reads == [] and world.credentials == []
    assert ctx.idle and not result.private_work


def test_one_source_s_failure_or_held_lease_leaves_the_others_mapped(
    world: _World, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken, held, good = _drive_src("a-broken"), _drive_src("b-held"), _drive_src("c-good")
    world.sources = [broken, held, good]
    world.drive_doc(0, src=good.name)
    read = world.source_max_version

    async def max_version(org: str, namespace: str, tag: str) -> int:
        if tag == "source:a-broken":
            raise RuntimeError("store down")
        return await read(org, namespace, tag)

    monkeypatch.setattr(discussion_turns, "source_max_version", max_version)
    world.lease_error[held.name] = leases.LeaseLost()
    with caplog.at_level(logging.WARNING, logger=LOG):
        result, ctx = _run()
    assert (result.failed, result.busy) == (1, 1)
    assert result.errors == [f"{_key(broken)}: RuntimeError"]
    assert world.precisions() == {"gdrive:file-0000": "marker"}
    # One of the org's two handled sources failed: not most of them, so no pass failure.
    assert not ctx.idle and ctx.count == 0
    assert [r.getMessage() for r in caplog.records if r.name == LOG] == [
        f"discussion_turn_backfill: {_key(broken)} failed: RuntimeError"
    ]


def test_sources_failing_for_most_orgs_note_a_failure_of_the_pass(world: _World) -> None:
    """As a sync pass: the backfill of every source failing is no healthy pass, though
    each source's failure is caught."""
    world.sources = [_drive_src("a"), _drive_src("b")]
    world.drive_doc(0, src="a")
    world.fail[("max_version", NS)] = RuntimeError("store down")
    result, ctx = _run()
    assert result.failed == 2 and ctx.count == 1
    [(leg, kind, message)] = ctx.failures
    assert (leg, kind) == ("backfill", "SourcesFailed")
    assert "most often RuntimeError" in message


def test_an_unanswered_lease_fails_the_source_and_the_next_is_mapped(world: _World) -> None:
    first, second = _drive_src("a"), _drive_src("b")
    world.sources = [first, second]
    world.drive_doc(0, src="b")
    world.lease_error["a"] = leases.LeaseUnavailable("keeper down")
    result, _ = _run()
    assert result.failed == 1 and result.errors == [f"{_key(first)}: LeaseUnavailable"]
    assert world.precisions() == {"gdrive:file-0000": "marker"}


def test_a_stopped_pass_writes_nothing_more_and_declares_its_counts(world: _World) -> None:
    world.sources = [_drive_src()]
    world.drive_doc(0)
    with pass_context.ensure_pass(bf.WORKER) as ctx:
        ctx.stopped.set()
        with pytest.raises(pass_context.PassStopped):
            asyncio.run(bf.run_backfill(deadline_s=600.0))
    assert world.inserts == [] and world.states == {}
    assert ctx.public_counts == {"turn": 0, "marker": 0, "section": 0, "pending": 0}


def test_a_pass_resumes_at_the_source_after_the_one_it_stopped_in(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    a, b, c = _drive_src("a"), _drive_src("b"), _drive_src("c")
    world.sources = [a, b, c]
    _, ctx = _run(resume=_key(b))
    leased = [e.rsplit("/", 1)[-1] for e in world.events]
    assert leased == ["b", "c", "a"] and ctx.cursor == _key(b)
    # Out of time after the first source: the next pass starts at the second.
    world.events.clear()
    clock = itertools.chain([0.0, 1.0], itertools.repeat(1_000.0))
    monkeypatch.setattr(bf, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    _, ctx = _run(deadline_s=10.0, resume=_key(a))
    assert [e.rsplit("/", 1)[-1] for e in world.events] == ["a"]
    assert ctx.cursor == _key(b)


# -- recording links


@pytest.mark.parametrize(
    ("switch", "stored", "linked"),
    [
        (True, True, True),
        (True, False, False),
        (False, True, False),
        (ControlsUnreadable("bad"), True, False),
    ],
    ids=["on-and-stored", "on-not-stored", "off", "controls-unreadable"],
)
def test_a_map_holds_the_link_only_once_the_sync_state_says_links_are_stored(
    world: _World, switch: bool | Exception, stored: bool, linked: bool
) -> None:
    src = _zoom_src()
    world.sources = [src]
    doc = world.zoom_doc("r000")
    world.links_on = switch
    world.sync_states[src.name] = {"links": {"applied": True, "stored": stored, "cursor": ""}}
    _run()
    link = world.maps[(NS, doc.source_uri, 1)].recording_link
    assert link == ("https://zoom.us/rec/share/x" if linked else "")


def test_an_unread_sync_state_fails_the_source_and_writes_nothing(world: _World) -> None:
    src = _zoom_src()
    world.sources = [src]
    world.zoom_doc("r000")
    world.fail[("sync_state", NS)] = RuntimeError("store down")
    result, _ = _run()
    assert result.failed == 1 and world.inserts == [] and world.states == {}


def test_a_served_pass_records_its_figures_as_its_outcome(world: _World) -> None:
    world.sources = [_drive_src(), _drive_src("held")]
    world.drive_doc(0)
    world.lease_error["held"] = leases.LeaseBusy("held")
    with pass_context.ensure_pass(bf.WORKER) as ctx:
        asyncio.run(worker.run_pass())
    assert ctx.outcome == {
        "turn": 0,
        "marker": 1,
        "section": 0,
        "pending": 0,
        "busy": 1,
        "rate_limited": 0,
        "refused": 0,
        "failed": 0,
    }


# -- the speaker suppression a backfilled map applies


def _pending(d: Any, *, revision: int = 2) -> PendingDoc:
    return PendingDoc(
        d.row.org, d.row.namespace, d.source_uri, revision, "", "-", "-", "-", "{}", 1
    )


class _Suppression:
    """One entry keeping Ana out of `sw.NS`, the stored documents a check reads, the holds
    by source name and by address, and the reads made."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from server.erasure.app import speaker_entries
        from server.knowledge.app import legal_holds
        from server.knowledge.domain.legal_holds import HeldSet
        from tests.unit import speaker_world as sw

        self.entry = sw.entry_of(sw.stored(sw.request()))
        self.docs: dict[str, Any] = {}
        self.sources: dict[str, tuple[int, ...]] = {}
        self.holds: dict[str, tuple[int, ...]] = {}
        self.hold_reads: list[str] = []  # the namespaces whose held set was read
        self.doc_reads: list[list[str]] = []

        async def active_entries(org: str, ns: str) -> tuple[Any, ...]:
            return (self.entry,)

        async def held_set(org: str, ns: str) -> HeldSet:
            self.hold_reads.append(ns)
            return HeldSet(self.sources, self.holds)

        async def held_documents(
            org: str, ns: str, uris: list[str], *, held: HeldSet | None = None
        ) -> dict[str, tuple[int, ...]]:
            held = held or HeldSet(self.sources, self.holds)
            names = {u: d.source_names for u, d in self.docs.items()}
            return {u: nos for u in uris if (nos := held.covers(names.get(u), u))}

        async def get_many_by_uris(org: str, ns: str, uris: list[str]) -> list[Any]:
            self.doc_reads.append(list(uris))
            return [self.docs[u].row for u in uris if u in self.docs]

        monkeypatch.setattr(speaker_entries, "active_entries", active_entries)
        monkeypatch.setattr(legal_holds, "held_set", held_set)
        monkeypatch.setattr(legal_holds, "held_documents", held_documents)
        monkeypatch.setattr(documents_repo, "get_many_by_uris", get_many_by_uris)

    def add(self, d: Any) -> tuple[PendingDoc, TurnMap]:
        self.docs[d.source_uri] = d
        return _pending(d), d.turn_map


def _speaker_src(**changed: Any) -> KnowledgeSource:
    from tests.unit import speaker_world as sw

    return KnowledgeSource(
        org=sw.ORG, namespace=sw.NS, name="calls", kind="recording", source_id="s1", **changed
    )


async def test_a_map_the_persons_turns_are_in_reads_section(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The backfill never changes a stored text, so a map an entry would change the text
    of names no one."""
    from tests.unit import speaker_world as sw

    s = _Suppression(monkeypatch)
    spoke = s.add(sw.meeting("zoom://m/1", [("Ana Ruiz", sw.SHIP), ("Ben Ode", sw.DEMO)]))
    out = await bf._suppressed_maps(_speaker_src(), sw.NS, [spoke])
    [(row, tm)] = out.maps
    assert row == spoke[0] and tm.time_precision == "section" and tm.participants == ()
    assert out.applied == {s.entry.entry_id} and out.held == []


async def test_a_silent_attendees_map_is_kept_without_them(monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.unit import speaker_world as sw

    s = _Suppression(monkeypatch)
    silent = s.add(sw.meeting("zoom://m/2", [("Ben Ode", sw.DEMO)]))
    [(_row, tm)] = (await bf._suppressed_maps(_speaker_src(), sw.NS, [silent])).maps
    assert tm.time_precision == "turn" and [p.name for p in tm.participants] == ["Ben Ode"]


async def test_a_held_documents_map_is_kept_and_its_turns_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.unit import speaker_world as sw

    s = _Suppression(monkeypatch)
    spoke = s.add(sw.meeting("zoom://m/1", [("Ana Ruiz", sw.SHIP)]))
    s.holds = {"zoom://m/1": (6,)}
    out = await bf._suppressed_maps(_speaker_src(), sw.NS, [spoke])
    assert out.maps == [spoke]
    [(uri, result, hold_ids)] = out.held
    assert (uri, hold_ids, result.kept_for_holds) == ("zoom://m/1", (6,), 1)


async def test_a_document_written_again_since_its_map_was_built_stays_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.unit import speaker_world as sw

    s = _Suppression(monkeypatch)
    row, tm = s.add(sw.meeting("zoom://m/1", [("Ana Ruiz", sw.SHIP)], revision=3))
    section = bf._section(row)
    out = await bf._suppressed_maps(_speaker_src(), sw.NS, [(row, tm), (row, section)])
    assert out.maps == [(row, section)]  # a section map names no one and reads nothing
    assert s.doc_reads == [["zoom://m/1"]]


async def test_a_mirrored_sources_held_copy_keeps_its_map_and_its_turns_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mirrored source's copies are judged by the holds of its mirror, which reads its
    namespace's source targets alone: a copy held through its source keeps its map as
    built."""
    from tests.unit import speaker_world as sw

    s = _Suppression(monkeypatch)
    src = _speaker_src(access=MIRRORED_ACCESS, mirror=MIRROR)
    spoke = s.add(sw.meeting("zoom://m/1", [("Ana Ruiz", sw.SHIP)], ns=MIRROR, source=src.name))
    s.sources = {src.name: (6,)}
    out = await bf._suppressed_maps(src, MIRROR, [spoke])
    assert s.hold_reads == [MIRROR] and out.maps == [spoke]
    [(uri, _result, hold_ids)] = out.held
    assert (uri, hold_ids) == ("zoom://m/1", (6,))


async def test_a_mirrored_sources_unheld_copy_reads_section(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.unit import speaker_world as sw

    s = _Suppression(monkeypatch)
    spoke = s.add(sw.meeting("zoom://m/1", [("Ana Ruiz", sw.SHIP)], ns=MIRROR))
    src = _speaker_src(access=MIRRORED_ACCESS, mirror=MIRROR)
    out = await bf._suppressed_maps(src, MIRROR, [spoke])
    assert s.hold_reads == [MIRROR] and out.maps[0][1].time_precision == "section"


def test_an_erasure_registered_after_the_maps_were_built_writes_nothing_this_pass(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the turn lease the backfill reads the entry ids again: a suppression entry
    written since the maps were checked against them leaves every map pending."""
    from server.erasure.app import speaker_entries

    world.sources = [_zoom_src()]
    world.zoom_doc("r000")

    async def suppressed(src: Any, namespace: str, maps: Any) -> Any:
        return bf._Suppressed(list(maps), frozenset(), [])

    async def entry_ids(org: str, ns: str) -> frozenset[str]:
        return frozenset({"sx_000000000001"})

    monkeypatch.setattr(bf, "_suppressed_maps", suppressed)
    monkeypatch.setattr(speaker_entries, "entry_ids", entry_ids)
    _run()
    assert world.inserts == [] and world.maps == {}
