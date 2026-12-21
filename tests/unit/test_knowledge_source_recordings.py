"""A `recording` source: its config, the transcript conversion, the Zoom
client and its sync turn, over the in-memory registry and documents of
test_knowledge_source_sync and meeting stores answered by a mock transport: every
transcript file of an instance, its topic title, its participants and its share link.
Every response is written here; none is a recording of real content."""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import Callable
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import unquote

import httpx
import pytest

from server.clients import _http, recording
from server.core.errors import BadConfigError
from server.core.secrets_at_rest import seal
from server.knowledge.app import discussion_hits, source_probes, source_sync, source_sync_recording
from server.knowledge.domain import source_fields
from server.knowledge.domain import sources as domain
from server.knowledge.domain.discussion import CitedSpan, ItemMeta, offset_text
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR, KnowledgeSource
from server.knowledge.domain.transcripts import Entry, parse_vtt, transcript_markdown
from server.knowledge.store import sources as source_store
from server.settings import settings
from tests.unit.test_knowledge_source_sync import (  # noqa: F401
    NS,
    ORG,
    _detail,
    _World,
    rules_in_force,
    world,
)
from tests.unit.upstream_budget_fake import FakeBudgets

# A kind's calls outside a whole sync turn run in the draw scope its turn opens.
pytestmark = pytest.mark.usefixtures("draw_scope")

MEET_KEY = json.dumps(
    {"type": "authorized_user", "client_id": "c", "client_secret": "s", "refresh_token": "r"}
)
ZOOM_KEY = json.dumps({"account_id": "acc", "client_id": "zc", "client_secret": "zs"})
ZOOM_SCOPES = (
    "cloud_recording:read:list_recording_files:admin meeting:read:list_past_instances:admin"
)
PARTICIPANTS_SCOPE = "meeting:read:list_past_participants:admin"
SPACE = "jQCFfuBOdN5z"
MEETING = "85746065432"

VTT = """WEBVTT

1
00:00:01.000 --> 00:00:04.500
Ana Lima: We keep the hash join.

2
00:00:05.000 --> 00:00:09.000
Ana Lima: The planner pass moves later.

3
00:06:10.000 --> 00:06:15.000
Ben Ode: # not a heading, a hash sign
"""


class _Stores:
    """Zoom answers; no retired provider has a transport route."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.instances: list[dict[str, Any]] = []
        self.recordings: dict[str, dict[str, Any] | None] = {}
        self.meeting_status: dict[str, int] = {}
        self.recording_status: dict[str, int] = {}
        self.vtt = VTT
        self.on_download: Callable[[], None] | None = None
        self.token_status = 200
        self.scopes: dict[str, str | None] = {"zoom.us": ZOOM_SCOPES}
        # A file's text by its download URL; any other URL answers `vtt`.
        self.files: dict[str, str] = {}
        # The participants pages of an instance, by uuid, or a status it answers, or a
        # whole answer (or a transport error) that stands for the store's.
        self.participants: dict[str, list[dict[str, Any]]] = {}
        self.participants_status: dict[str, int] = {}
        self.participants_answer: dict[str, httpx.Response | Exception] = {}

    def answer(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        host, path = request.url.host, request.url.path
        if host == "zoom.us" and path.endswith("/token"):
            if self.token_status != 200:
                return httpx.Response(self.token_status, json={"error": "invalid_grant"})
            answer: dict[str, Any] = {"access_token": "tok"}
            if self.scopes[host] is not None:
                answer["scope"] = self.scopes[host]
            return httpx.Response(200, json=answer)
        if host == "api.zoom.us":
            return self._zoom(path.removeprefix("/v2/"), request)
        if host == "files.zoom.us":
            if self.on_download is not None:
                self.on_download()
            return httpx.Response(200, text=self.files.get(str(request.url), self.vtt))
        return httpx.Response(404)

    def _zoom(self, path: str, request: httpx.Request) -> httpx.Response:
        if path.startswith("past_meetings/") and path.endswith("/participants"):
            uuid = unquote(unquote(request.url.raw_path.decode().split("/")[3]))
            if (answer := self.participants_answer.get(uuid)) is not None:
                if isinstance(answer, Exception):
                    raise answer
                return answer
            if (status := self.participants_status.get(uuid, 200)) != 200:
                return httpx.Response(status, text="not json")
            pages = self.participants.get(uuid, [])
            token = request.url.params.get("next_page_token", "")
            at = int(token or 0)
            more = str(at + 1) if at + 1 < len(pages) else ""
            return httpx.Response(
                200, json={"participants": pages[at] if pages else [], "next_page_token": more}
            )
        if path.startswith("past_meetings/") and path.endswith("/instances"):
            meeting = path.split("/")[1]
            if (status := self.meeting_status.get(meeting, 200)) != 200:
                return httpx.Response(status)
            return httpx.Response(200, json={"meetings": self.instances})
        if path.startswith("meetings/") and path.endswith("/recordings"):
            uuid = unquote(unquote(request.url.raw_path.decode().split("/")[3]))
            if (status := self.recording_status.get(uuid, 200)) != 200:
                return httpx.Response(status)
            found = self.recordings.get(uuid)
            if found is None:
                return httpx.Response(404, json={"code": 3301})
            return httpx.Response(200, json=found)
        return httpx.Response(404)


def _zoom_recording(**file: Any) -> dict[str, Any]:
    transcript = {
        "id": "f1",
        "file_type": "TRANSCRIPT",
        "file_extension": "VTT",
        "status": "completed",
        "download_url": "https://files.zoom.us/rec/download/abc",
        **file,
    }
    return {
        "share_url": "https://zoom.us/rec/share/x",
        "recording_files": [
            {
                "id": "m1",
                "file_type": "MP4",
                "download_url": "https://files.zoom.us/rec/download/mp4",
            },
            transcript,
        ],
    }


@pytest.fixture
def stores(world: _World, monkeypatch: pytest.MonkeyPatch) -> _Stores:  # noqa: F811
    s = _Stores()
    client = httpx.AsyncClient(transport=httpx.MockTransport(s.answer))
    monkeypatch.setattr(recording, "get_client", lambda: client)
    return s


def _source(provider: str, ids: list[str], key: str) -> KnowledgeSource:
    return KnowledgeSource(
        org=ORG,
        namespace=NS,
        name="calls",
        kind="recording",
        source_id="id-calls",
        config={"provider": provider, "ids": ids},
        credential_enc=seal("knowledge_sources.credential", key),
    )


def _meta(uuid: str = "rec1", started: str = "2026-11-03T14:00:00Z") -> ItemMeta:
    return source_sync_recording.listing_meta(
        {
            "id": uuid,
            "uri": f"https://api.zoom.us/v2/meetings/{uuid}/recordings",
            "name": f"Meeting {MEETING} {started[:10]} {started[11:16]} UTC",
            "modifiedTime": started,
            "meeting_id": MEETING,
        }
    )


def _zoom_source(*, links: bool = False, scopes: str = ZOOM_SCOPES) -> Any:
    session = source_sync_recording.Session("zoom", "tok", frozenset(scopes.split()))
    src = _source("zoom", [MEETING], ZOOM_KEY)
    return source_sync_recording.ZoomDiscussionSource(src, session, recording_links=links)


# config


def test_a_recording_config_keeps_zoom_ids_and_refuses_the_rest() -> None:
    assert domain.parse_config(
        "recording", {"provider": "zoom", "ids": [85746065432, MEETING]}
    ) == {
        "provider": "zoom",
        "ids": [MEETING],
    }
    for bad in (
        {"provider": "meet", "ids": ["spaces/ab-C_1"]},
        {"provider": "meet", "ids": ["ab-C_1"]},
        {"provider": "other", "ids": ["x"]},
        {"provider": "zoom", "ids": ["abc"]},
        {"provider": "zoom", "ids": [True]},
        {"provider": "zoom", "ids": []},
        {"provider": "zoom", "ids": [str(100000000 + i) for i in range(21)]},
        {"provider": "zoom", "ids": [MEETING], "host": "h"},
    ):
        with pytest.raises(BadConfigError):
            domain.parse_config("recording", bad)


def _ago(hours: float) -> str:
    """A store time `hours` before now, so a recording is recent or settled whatever
    day the test runs."""
    return (datetime.now(UTC) - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


# the conversion


def test_a_vtt_file_becomes_timed_sections_with_its_speakers() -> None:
    entries = parse_vtt(VTT)
    assert entries[0] == Entry(1.0, 4.5, "Ana Lima", "We keep the hash join.")
    text = transcript_markdown(entries)
    assert text.split("\n\n") == [
        "# 00:01–00:09: We keep the hash join.",
        "Ana Lima: We keep the hash join. The planner pass moves later.",
        "# 06:10–06:15: # not a heading, a hash sign",
        "Ben Ode: # not a heading, a hash sign",
    ]


def test_a_voice_span_names_the_speaker_and_a_line_never_reads_as_structure() -> None:
    vtt = (
        "WEBVTT\n\n01:02:03.000 --> 01:02:05.000\n<v Ana>Agreed.</v>\n\n"
        "01:02:06.000 --> 01:02:07.000\n&lt;div&gt; stays text\n\n"
        "01:02:08.000 --> 01:02:09.000\n<v Ana>Yes.</v>\n\n"
        "01:02:10.000 --> 01:02:11.000\n# no speaker\n"
    )
    text = transcript_markdown(parse_vtt(vtt))
    assert text.split("\n\n") == [
        "# 62:03–62:11: Agreed.",
        "Ana: Agreed.",
        "\\<div> stays text",
        "Ana: Yes.",
        "\\# no speaker",
    ]
    assert transcript_markdown([]) == ""


def test_a_vtt_file_s_bom_entities_bad_timings_and_run_on_cues_are_read() -> None:
    vtt = (
        "﻿WEBVTT\n\n"
        "1\n00:00:01.000 --> 00:00:02.000\nAna: Fish &amp; chips.\n"
        "2\n00:00:03.000 --> 00:00:04.000\nBen: Run on.\n"
        "00:00:05.000 --> 00:00:06.000\nAna: No id, no blank.\n\n"
        "3\n00:0x:07.000 --> 00:00:08.000\nAna: A timing that cannot be read.\n\n"
        "4\n00:00:09.000 --> 00:00:10.000\nBen: Last.\n"
    )
    assert parse_vtt(vtt) == [
        Entry(1.0, 2.0, "Ana", "Fish & chips."),
        Entry(3.0, 4.0, "Ben", "Run on."),
        Entry(5.0, 6.0, "Ana", "No id, no blank."),
        Entry(9.0, 10.0, "Ben", "Last."),
    ]


def test_a_name_prefix_is_a_speaker_only_when_most_cues_have_one() -> None:
    vtt = (
        "WEBVTT\n\n00:00:01.000 --> 00:00:02.000\nNote: the build is green.\n\n"
        "00:00:03.000 --> 00:00:04.000\nWe ship on Friday.\n\n"
        "00:00:05.000 --> 00:00:06.000\nThen we rest.\n"
    )
    assert [(e.speaker, e.text) for e in parse_vtt(vtt)] == [
        ("", "Note: the build is green."),
        ("", "We ship on Friday."),
        ("", "Then we rest."),
    ]


# the stores' clients


def test_a_zoom_token_uses_the_account_grant_and_a_uuid_is_encoded_as_asked(
    stores: _Stores,
) -> None:
    got = asyncio.run(recording.zoom_token(ZOOM_KEY))
    assert (got.token, got.scopes) == ("tok", frozenset(ZOOM_SCOPES.split()))
    assert "tok" not in repr(got)
    sent = stores.requests[-1]
    assert sent.headers["authorization"] == "Basic " + base64.b64encode(b"zc:zs").decode()
    assert b"grant_type=account_credentials" in sent.content and b"account_id=acc" in sent.content
    assert recording.uuid_path("ab+c==") == "ab%2Bc%3D%3D"
    assert recording.uuid_path("/ab//c") == "%252Fab%252F%252Fc"
    with pytest.raises(recording.CredentialRefused):
        asyncio.run(recording.zoom_token('{"client_id": "x"}'))


@pytest.mark.parametrize(
    "scope",
    [
        f"{ZOOM_SCOPES} cloud_recording:delete:recording_file:admin",
        "recording:write:admin",
        "",
        None,
    ],
)
def test_a_token_with_more_than_read_scopes_is_refused(stores: _Stores, scope: str | None) -> None:
    stores.scopes["zoom.us"] = scope
    with pytest.raises(recording.CredentialRefused, match="read-only"):
        asyncio.run(recording.zoom_token(ZOOM_KEY))


def test_a_transcript_download_goes_only_to_the_store_s_hosts() -> None:
    assert recording.zoom_download_allowed("https://files.zoom.us/rec/download/a")
    assert recording.zoom_download_allowed("https://zoom.us/rec/download/a")
    for url in ("http://zoom.us/a", "https://zoom.us.example.com/a", "https://example.com/zoom.us"):
        assert not recording.zoom_download_allowed(url)


_LINK = "https://zoom.us/rec/download/a"
_FILES = "https://files.zoom.us/rec/a.vtt"


def _moved(hops: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> list[httpx.Request]:
    """Makes the recording client's `get_client` a client of the shared factory whose
    transport answers an address in `hops` a 302 to its value and any other address a
    transcript; returns the requests it is sent."""
    seen: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        to = hops.get(str(request.url))
        if to:
            return httpx.Response(302, headers={"Location": to})
        return httpx.Response(200, text="WEBVTT\n\nhello")

    client = _http._build(transport=httpx.MockTransport(answer))
    monkeypatch.setattr(recording, "get_client", lambda: client)
    return seen


def test_a_link_that_redirects_within_the_store_is_read_there_without_the_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a transcript link that answers a redirect to another of the store's
    hosts is not read there, or the read there carries the token."""
    seen = _moved({_LINK: _FILES}, monkeypatch)
    text = asyncio.run(recording.zoom_download("tok", _LINK, max_bytes=1000))
    assert text == "WEBVTT\n\nhello"
    assert [str(r.url) for r in seen] == [_LINK, _FILES]
    assert seen[0].headers["Authorization"] == "Bearer tok"
    assert "Authorization" not in seen[1].headers


def test_a_link_that_redirects_off_the_store_is_not_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a transcript link that answers a redirect to a host that is not the
    store's gets a request there, or the error names that host."""
    seen = _moved({_LINK: "https://elsewhere.example/a.vtt"}, monkeypatch)
    with pytest.raises(recording.VendorError, match="^transcript download: http_302$") as error:
        asyncio.run(recording.zoom_download("tok", _LINK, max_bytes=1000))
    assert [str(r.url) for r in seen] == [_LINK]
    assert error.value.status == 302 and not error.value.refused


def test_a_second_redirect_of_a_link_is_not_followed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the address a transcript link redirects to redirects once more to
    another host, and that host gets a request."""
    seen = _moved({_LINK: _FILES, _FILES: "https://cdn.zoom.us/a.vtt"}, monkeypatch)
    with pytest.raises(recording.VendorError, match="^transcript download: http_302$"):
        asyncio.run(recording.zoom_download("tok", _LINK, max_bytes=1000))
    assert [str(r.url) for r in seen] == [_LINK, _FILES]


def test_a_refused_account_token_is_a_refused_credential(stores: _Stores) -> None:
    stores.token_status = 400
    with pytest.raises(recording.CredentialRefused):
        asyncio.run(recording.zoom_token(ZOOM_KEY))


def test_a_rate_limit_reason_in_a_403_is_a_rate_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    def _quota(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, json={"error": {"errors": [{"reason": "quotaExceeded"}]}})

    client = httpx.AsyncClient(transport=httpx.MockTransport(_quota))
    monkeypatch.setattr(recording, "get_client", lambda: client)
    session = source_sync_recording.Session("zoom", "tok")
    with pytest.raises(recording.RateLimited):
        asyncio.run(source_sync_recording.list_recordings(session, [MEETING]))


# the sync turn


def test_zoom_transcripts_keep_import_metadata_and_a_recent_one_is_checked_again(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    first, second = _ago(5), _ago(3)
    stores.instances = [
        {"uuid": "rec1", "start_time": first},
        {"uuid": "rec2", "start_time": second},
    ]
    stores.recordings = {"rec1": _zoom_recording(), "rec2": None}
    result = asyncio.run(source_sync.run_sync())
    assert (result.changed, result.unconverted, result.failed) == (1, 1, 0)
    ((inp, actor),) = world.upserts
    assert actor == SYNC_WORKER_ACTOR
    assert inp.source_uri == "https://api.zoom.us/v2/meetings/rec1/recordings"
    assert inp.content.split("\n\n") == [
        "# 00:01–00:09: We keep the hash join.",
        "Ana Lima: We keep the hash join. The planner pass moves later.",
        "# 06:10–06:15: # not a heading, a hash sign",
        "Ben Ode: # not a heading, a hash sign",
    ]
    assert inp.title == f"Meeting {MEETING} {first[:10]} {first[11:16]} UTC"
    assert inp.metadata["ingested_format"] == "transcript"
    assert inp.metadata["source_kind"] == "recording"
    assert inp.source_class == "imported"
    assert "source:calls" in inp.tags
    detail = _detail(world, "calls")
    assert detail["status"] == "ok"
    assert detail["unconverted_reasons"] == {"no_transcript": 1}
    assert detail["documents_seen"] == 2
    assert detail["file_waits"] == {}
    assert not any(r.url.path.endswith("/mp4") for r in stores.requests)
    assert world.states["calls"]["state_value"] == second

    stores.recordings["rec2"] = _zoom_recording()
    world.upserts.clear()
    stores.requests.clear()
    asyncio.run(source_sync.run_sync())
    assert [i.source_uri for i, _ in world.upserts] == [
        "https://api.zoom.us/v2/meetings/rec2/recordings"
    ]
    assert not any("/rec1/" in r.url.path for r in stores.requests)
    assert _detail(world, "calls")["unconverted_reasons"] == {}


def test_a_zoom_transcript_is_written_with_its_turn_map_and_dated_by_its_start(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    started = _ago(5)
    stores.instances = [{"uuid": "rec1", "start_time": started}]
    stores.recordings = {"rec1": _zoom_recording(recording_start="2026-11-03T14:00:00Z")}
    asyncio.run(source_sync.run_sync())
    ((inp, _actor),) = world.upserts
    # The text is the transcript as before, byte for byte.
    assert inp.content == transcript_markdown(parse_vtt(VTT))
    tm = world.turn_maps[inp.source_uri]
    assert (tm.kind, tm.time_precision, tm.recording_files) == ("meeting", "turn", 1)
    assert tm.recording_start == datetime(2026, 11, 3, 14, 0, tzinfo=UTC)
    assert [(t.speaker, t.offset_start_ms) for t in tm.turns] == [
        ("Ana Lima", 1000),
        ("Ben Ode", 370000),
    ]
    assert [inp.content[t.char_start : t.char_end] for t in tm.turns] == [
        "Ana Lima: We keep the hash join. The planner pass moves later.",
        "Ben Ode: # not a heading, a hash sign",
    ]
    assert tm.turns[1].said_at == datetime(2026, 11, 3, 14, 6, 10, tzinfo=UTC)
    assert tm.item_time == datetime.fromisoformat(started)
    # The item's start dates the document.
    assert inp.source_modified_at == source_fields.stored_date(started)


def test_the_listing_says_what_an_instance_is_before_its_transcript() -> None:
    meta = source_sync_recording.listing_meta(
        {
            "id": "rec1",
            "uri": "https://api.zoom.us/v2/meetings/rec1/recordings",
            "name": "Meeting 1",
            "modifiedTime": "2026-11-03T14:00:00Z",
            "meeting_id": MEETING,
        }
    )
    assert (meta.item_time, meta.starts_at) == (datetime(2026, 11, 3, 14, 0, tzinfo=UTC),) * 2
    assert (meta.meeting_id, meta.participants_known, meta.item_type) == (
        MEETING,
        False,
        "meeting_transcript",
    )


@pytest.mark.parametrize("provider", ["meet", "unknown", ""])
def test_retired_or_unknown_provider_refuses_every_dispatch_before_transport(
    stores: _Stores, provider: str
) -> None:
    expected = "retired" if provider == "meet" else "unsupported"
    session = source_sync_recording.Session(provider, "tok")
    with pytest.raises(recording.VendorError, match=expected):
        asyncio.run(source_sync_recording.open_session(provider, MEET_KEY))
    with pytest.raises(recording.VendorError, match=expected):
        asyncio.run(source_sync_recording.list_recordings(session, [SPACE]))
    with pytest.raises(source_probes.SourceUnreachable, match=expected):
        asyncio.run(
            source_probes.probe(
                "recording", {"provider": provider, "ids": [SPACE]}, MEET_KEY, items=[]
            )
        )
    assert stores.requests == []


def test_a_settled_recording_without_a_transcript_is_given_up_until_a_full_listing(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(49)}]
    asyncio.run(source_sync.run_sync())
    detail = _detail(world, "calls")
    assert detail["unconverted_reasons"] == {"no_transcript": 1}
    assert detail["file_waits"]["rec1"][2] == "no_transcript"
    stores.requests.clear()
    asyncio.run(source_sync.run_sync())
    assert not any("/rec1/" in r.url.path for r in stores.requests)
    stores.recordings["rec1"] = _zoom_recording()
    asyncio.run(source_sync.run_sync(full=True))
    assert list(world.docs) == ["https://api.zoom.us/v2/meetings/rec1/recordings"]


@pytest.mark.parametrize("hours", [3, 50])
def test_unrecorded_instances_ahead_of_a_recorded_one_do_not_hold_it_back(
    world: _World,  # noqa: F811
    stores: _Stores,
    monkeypatch: pytest.MonkeyPatch,
    hours: float,
) -> None:
    monkeypatch.setattr(source_sync.settings, "knowledge_source_sync_documents_per_turn", 2)
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": f"none{i}", "start_time": _ago(hours + i)} for i in range(3)]
    stores.instances.append({"uuid": "rec1", "start_time": _ago(hours + 3)})
    stores.recordings = {"rec1": _zoom_recording()}
    for _ in range(3):
        asyncio.run(source_sync.run_sync())
    assert len(world.docs) == 1
    detail = _detail(world, "calls")
    assert (detail["status"], detail["error"], detail["unconverted"]) == ("ok", "", 3)
    assert world.states["calls"]["state_value"]  # the turn completed: the stamp moved


def test_a_recording_source_at_its_bound_holds_new_ones_and_unrecorded_take_no_room(
    world: _World,  # noqa: F811
    stores: _Stores,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(source_sync.settings, "knowledge_source_max_documents", 1)
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "none0", "start_time": _ago(3)}]
    stores.instances += [{"uuid": f"rec{i}", "start_time": _ago(4 + i)} for i in (1, 2)]
    stores.recordings = {"rec1": _zoom_recording(), "rec2": _zoom_recording()}
    asyncio.run(source_sync.run_sync())
    assert len(world.docs) == 1
    assert _detail(world, "calls")["error"] == "too_many_documents: 1 new files past 1"


def test_a_recording_the_store_no_longer_lists_is_kept(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(2)}]
    stores.recordings = {"rec1": _zoom_recording()}
    asyncio.run(source_sync.run_sync())
    stores.instances = []
    result = asyncio.run(source_sync.run_sync(full=True))
    assert result.removed == 0
    assert list(world.docs) == ["https://api.zoom.us/v2/meetings/rec1/recordings"]
    assert world.audits == []


def test_a_meeting_the_account_lost_fails_the_turn_and_the_others_are_written(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    lost = "123456789"
    world.sources = [_source("zoom", [lost, MEETING], ZOOM_KEY)]
    stores.meeting_status = {lost: 404}
    stores.instances = [{"uuid": "rec1", "start_time": _ago(2)}]
    stores.recordings = {"rec1": _zoom_recording()}
    asyncio.run(source_sync.run_sync())
    detail = _detail(world, "calls")
    assert (detail["status"], detail["error"]) == ("failed", f"meeting {lost}: http_404")
    assert len(world.docs) == 1
    assert world.states["calls"]["state_value"] == ""


def test_zoom_instances_with_a_transcript_are_written_and_the_rest_given_up(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [
        {"uuid": "/ab//c==", "start_time": _ago(100)},
        {"uuid": "noRec+1==", "start_time": _ago(99)},
        {"uuid": "elsewhere1", "start_time": _ago(98)},
    ]
    stores.recordings = {
        "/ab//c==": _zoom_recording(),
        "noRec+1==": None,
        "elsewhere1": _zoom_recording(download_url="https://example.com/t.vtt"),
    }
    result = asyncio.run(source_sync.run_sync())
    assert (result.changed, result.unconverted) == (1, 2)
    ((inp, _),) = world.upserts
    assert (
        inp.source_uri == "https://api.zoom.us/v2/meetings/%252Fab%252F%252Fc%253D%253D/recordings"
    )
    assert inp.content.startswith("# 00:01–00:09: We keep the hash join.\n\nAna Lima: We keep")
    assert inp.metadata["ingested_from"] == "/ab//c=="
    detail = _detail(world, "calls")
    assert detail["unconverted_reasons"] == {"no_transcript": 1, "transcript_off_host": 1}
    assert {k: v[2] for k, v in detail["file_waits"].items()} == {
        "noRec+1==": "no_transcript",
        "elsewhere1": "transcript_off_host",
    }
    # The bearer token went to the store's hosts only, and the media was never fetched.
    hosts = {r.url.host for r in stores.requests if "authorization" in r.headers}
    assert hosts <= {"zoom.us", "api.zoom.us", "files.zoom.us"}
    assert not any(r.url.path.endswith("/mp4") for r in stores.requests)


def test_a_refused_credential_a_wide_scope_or_a_rate_limit_is_the_turn_s(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.token_status = 401
    asyncio.run(source_sync.run_sync())
    assert _detail(world, "calls")["status"] == "credential_invalid"
    stores.token_status = 429
    asyncio.run(source_sync.run_sync())
    assert _detail(world, "calls")["status"] == "rate_limited"
    stores.token_status = 200
    stores.scopes["zoom.us"] = "meeting:write:admin"
    stores.requests.clear()
    asyncio.run(source_sync.run_sync())
    assert _detail(world, "calls")["status"] == "credential_invalid"
    assert [r.url.host for r in stores.requests] == ["zoom.us"]


def test_the_probe_counts_recordings_and_refuses_an_unseen_id_or_a_wide_scope(
    stores: _Stores,
) -> None:
    first, second = _ago(5), _ago(4)
    stores.instances = [
        {"uuid": "rec1", "start_time": first},
        {"uuid": "rec2", "start_time": second},
    ]
    config = {"provider": "zoom", "ids": [MEETING]}
    found = asyncio.run(source_probes.probe("recording", config, ZOOM_KEY, items=[]))
    assert (found.documents, found.sample) == (
        2,
        [
            f"Meeting {MEETING} {second[:10]} {second[11:16]} UTC",
            f"Meeting {MEETING} {first[:10]} {first[11:16]} UTC",
        ],
    )
    stores.meeting_status = {MEETING: 404}
    with pytest.raises(source_probes.SourceUnreachable):
        asyncio.run(source_probes.probe("recording", config, ZOOM_KEY, items=[]))
    with pytest.raises(source_probes.CredentialRefused):
        asyncio.run(source_probes.probe("recording", config, "{}", items=[]))
    stores.scopes["zoom.us"] = "meeting:write:admin"
    with pytest.raises(source_probes.CredentialRefused):
        asyncio.run(source_probes.probe("recording", config, ZOOM_KEY, items=[]))


def test_a_session_never_shows_its_token() -> None:
    assert "secret-token" not in repr(source_sync_recording.Session("zoom", "secret-token"))


def test_a_zoom_full_listing_reads_the_last_thirty_days_and_keeps_older_documents(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [
        {"uuid": "old1", "start_time": _ago(24 * 31)},
        {"uuid": "new1", "start_time": _ago(24 * 29)},
    ]
    stores.recordings = {"old1": _zoom_recording(), "new1": _zoom_recording()}
    asyncio.run(source_sync.run_sync())
    assert [d["metadata"]["ingested_from"] for d in world.docs.values()] == ["new1"]
    # A document written from an instance that has since aged out stays.
    stores.instances = [{"uuid": "new1", "start_time": _ago(24 * 31)}]
    result = asyncio.run(source_sync.run_sync(full=True))
    assert (result.removed, len(world.docs)) == (0, 1)
    assert _detail(world, "calls")["documents_seen"] == 0


def test_a_vtt_speaker_name_reads_as_one_line(stores: _Stores) -> None:
    stores.vtt = "WEBVTT\n\n00:00:05.000 --> 00:00:06.000\n<v Ana\n  # Lima>Hello.</v>\n"
    stores.recordings = {"rec1": _zoom_recording()}
    got = asyncio.run(_zoom_source().fetch(_meta()))
    assert got.text.split("\n\n") == ["# 00:05–00:06: Hello.", "Ana # Lima: Hello."]
    assert got.turn_map is not None
    assert [t.speaker for t in got.turn_map.turns] == ["Ana # Lima"]


def test_a_meeting_the_account_may_not_read_is_lost_not_a_refused_credential(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    closed = "123456789"
    world.sources = [_source("zoom", [closed, MEETING], ZOOM_KEY)]
    stores.meeting_status = {closed: 403}
    stores.instances = [{"uuid": "rec1", "start_time": _ago(2)}]
    stores.recordings = {"rec1": _zoom_recording()}
    asyncio.run(source_sync.run_sync(full=True))
    detail = _detail(world, "calls")
    assert (detail["status"], detail["error"]) == ("failed", f"meeting {closed}: http_403")
    assert list(world.docs) == ["https://api.zoom.us/v2/meetings/rec1/recordings"]
    assert world.states["calls"]["state_value"] == ""
    assert world.audits == []
    config = {"provider": "zoom", "ids": [closed, MEETING]}
    with pytest.raises(source_probes.SourceUnreachable, match=f"meeting {closed}: http_403"):
        asyncio.run(source_probes.probe("recording", config, ZOOM_KEY, items=[]))


def test_a_401_on_a_meeting_after_the_token_exchange_is_the_turn_s_credential(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.meeting_status = {MEETING: 401}
    stores.instances = [{"uuid": "rec1", "start_time": _ago(2)}]
    stores.recordings = {"rec1": _zoom_recording()}
    asyncio.run(source_sync.run_sync())
    detail = _detail(world, "calls")
    assert (detail["status"], detail["error"]) == (
        "credential_invalid",
        f"meeting {MEETING}: http_401",
    )
    assert world.docs == {} and world.upserts == []


def test_a_401_on_recording_files_stops_the_turn(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [
        {"uuid": "rec1", "start_time": _ago(5)},
        {"uuid": "rec2", "start_time": _ago(4)},
    ]
    stores.recordings = {"rec1": _zoom_recording(), "rec2": _zoom_recording()}
    # The newer instance is read first.
    stores.recording_status = {"rec2": 401}
    asyncio.run(source_sync.run_sync())
    detail = _detail(world, "calls")
    assert (detail["status"], detail["error"]) == ("credential_invalid", "recording: http_401")
    assert world.upserts == []
    assert not any("/rec1/" in r.url.path for r in stores.requests)
    assert world.states["calls"]["state_value"] == ""


def test_a_zoom_transcript_keeps_its_download_size_bound(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    stores.vtt = "WEBVTT\n\n00:00:01.000 --> 00:00:02.000\nAna: " + "a" * 1200 + "\n"
    stores.recordings = {"rec1": _zoom_recording()}
    size = len(stores.vtt.encode())
    monkeypatch.setattr(settings, "knowledge_source_sync_max_file_bytes", size)
    got = asyncio.run(_zoom_source().fetch(_meta()))
    assert "Ana: " + "a" * 1200 in got.text
    monkeypatch.setattr(settings, "knowledge_source_sync_max_file_bytes", size - 1)
    with pytest.raises(recording.TooLarge):
        asyncio.run(_zoom_source().fetch(_meta()))


def test_a_meeting_s_listing_error_names_the_configured_id(monkeypatch: pytest.MonkeyPatch) -> None:
    def _answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    client = httpx.AsyncClient(transport=httpx.MockTransport(_answer))
    monkeypatch.setattr(recording, "get_client", lambda: client)
    session = source_sync_recording.Session("zoom", "tok")
    with pytest.raises(recording.VendorError, match=f"^meeting {MEETING}: http_500$"):
        asyncio.run(source_sync_recording.list_recordings(session, [MEETING]))


def test_two_meeting_ids_listing_one_instance_write_it_once(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", ["123456789", MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(2)}]
    stores.recordings = {"rec1": _zoom_recording()}
    asyncio.run(source_sync.run_sync())
    assert len(world.upserts) == 1
    assert _detail(world, "calls")["documents_seen"] == 1
    assert sum("/rec1/" in r.url.path for r in stores.requests) == 1


def test_a_transcript_is_mined_for_decisions_by_the_same_leg(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(5)}]
    stores.recordings = {"rec1": _zoom_recording()}
    result = asyncio.run(source_sync.run_sync())
    uri = "https://api.zoom.us/v2/meetings/rec1/recordings"
    assert [u for u, actor, _ in world.mined] == [uri] and result.extracted == 1
    assert world.mined[0][1] == SYNC_WORKER_ACTOR
    revision = world.docs[uri]["metadata"]["source_revision"]
    assert _detail(world, "calls")["mined"] == {uri: revision}
    asyncio.run(source_sync.run_sync())
    assert len(world.mined) == 1


def test_a_transcript_whose_address_is_taken_during_the_fetch_is_counted_skipped(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(2)}]
    stores.recordings = {"rec1": _zoom_recording()}
    uri = "https://api.zoom.us/v2/meetings/rec1/recordings"

    def _during_download() -> None:
        world.docs[uri] = {"actor": "human:ann", "tags": [], "metadata": {}}

    stores.on_download = _during_download
    asyncio.run(source_sync.run_sync())
    detail = _detail(world, "calls")
    assert world.upserts == []
    assert world.docs[uri]["actor"] == "human:ann"
    assert (detail["skipped"], detail["changed"]) == (1, 0)


@pytest.mark.parametrize("provider", ["meet", "unknown"])
def test_a_stored_unsupported_provider_preserves_config_and_turn_bookkeeping(
    monkeypatch: pytest.MonkeyPatch, provider: str
) -> None:
    source = _source(provider, [SPACE], MEET_KEY)
    source_before = deepcopy(source)
    state = {
        "state_value": "2026-01-02T10:00:00Z",
        "detail": json.dumps({"file_waits": {"old-record": [1, 2, "no_transcript"]}, "full": True}),
    }
    state_before = deepcopy(state)

    def _must_not_run(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("retired provider touched credentials, wait bookkeeping or documents")

    monkeypatch.setattr(source_sync_recording.source_ops, "credential_of", _must_not_run)
    monkeypatch.setattr(source_sync_recording.sync, "start_waits", _must_not_run)
    monkeypatch.setattr(source_sync_recording.sync, "stored_copies_with_room", _must_not_run)
    monkeypatch.setattr(recording, "get_client", _must_not_run)
    run: Any = object()
    result = asyncio.run(source_sync_recording.turn(source, state, run))
    assert result.status == ("provider_removed" if provider == "meet" else "failed")
    assert result.complete is False
    assert result.waits_read is False
    assert result.full is False
    assert result.kind_state == {}
    assert source == source_before
    assert state == state_before
    assert domain.stored_config(source) == source_before.config


def test_a_quiet_turn_sends_the_stated_number_of_requests(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    """Fails when a quiet turn of a shared recording source (one meeting with one
    settled recording) sends more or fewer requests than
    tests/unit/source_quiet_turns.py and the page state."""
    from tests.unit.source_quiet_turns import by_name

    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(100)}]
    stores.recordings = {"rec1": _zoom_recording()}
    first = asyncio.run(source_sync.run_sync())
    assert (first.changed, _detail(world, "calls")["status"]) == (1, "ok")
    stores.requests.clear()
    world.upserts.clear()
    quiet = asyncio.run(source_sync.run_sync())
    assert (quiet.changed, quiet.removed, world.upserts) == (0, 0, [])
    assert len(stores.requests) == by_name("recording").requests


def test_a_turn_whose_budget_store_is_down_sends_nothing(
    world: _World,  # noqa: F811
    stores: _Stores,
    upstream_budgets: FakeBudgets,
) -> None:
    """The store-down case of each kind's turn lives beside its fixture, as its quiet turn
    does: only the token exchange, which draws nothing, goes out."""
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(100)}]
    stores.recordings = {"rec1": _zoom_recording()}
    upstream_budgets.down = True
    asyncio.run(source_sync.run_sync())
    assert [r.url.path for r in stores.requests] == ["/oauth/token"]
    assert world.upserts == []
    detail = _detail(world, "calls")
    assert (detail["status"], detail["paused_until"]) == (domain.BUDGET_UNAVAILABLE, "")
    assert detail["status"] in source_store.PASSED_STATUSES  # the failing-sources read skips it


# every transcript file, the topic, the participants and the share link

FIRST = "WEBVTT\n\n00:00:01.000 --> 00:00:04.000\nAna Lima: We keep the hash join.\n"
SECOND = "WEBVTT\n\n00:00:05.000 --> 00:00:08.000\nBen Ode: Back again after the stop.\n"
ACROSS = (
    "WEBVTT\n\n00:00:01.000 --> 00:00:04.000\nAna Lima: We keep the hash join.\n\n"
    "00:19:50.000 --> 00:19:55.000\nBen Ode: Stopping the recording now.\n"
)


def _file(n: int, start: str | None) -> dict[str, Any]:
    f: dict[str, Any] = {
        "id": f"t{n}",
        "file_type": "TRANSCRIPT",
        "file_extension": "VTT",
        "status": "completed",
        "download_url": f"https://files.zoom.us/rec/download/t{n}",
    }
    if start is not None:
        f["recording_start"] = start
    return f


def _zoom_files(*files: dict[str, Any], topic: str = "", share_url: str = "") -> dict[str, Any]:
    return {
        "topic": topic,
        "share_url": share_url or "https://zoom.us/rec/share/AbC123?pwd=s3cret&startTime=1",
        "recording_files": [
            {"id": "m1", "file_type": "MP4", "download_url": "https://files.zoom.us/rec/mp4"},
            *files,
        ],
    }


def _two_files(stores: _Stores, first: str = FIRST, *, reverse: bool = False) -> None:
    files = [_file(1, "2026-11-03T14:00:00Z"), _file(2, "2026-11-03T14:20:00Z")]
    stores.files = {
        "https://files.zoom.us/rec/download/t1": first,
        "https://files.zoom.us/rec/download/t2": SECOND,
    }
    stores.recordings = {"rec1": _zoom_files(*(reversed(files) if reverse else files))}


def test_a_meeting_stopped_and_started_is_one_document_whose_turns_name_their_file(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(5)}]
    _two_files(stores)
    asyncio.run(source_sync.run_sync())
    ((inp, _),) = world.upserts
    # The second file's section is headed on the first file's timeline.
    assert inp.content.split("\n\n") == [
        "# 00:01–00:04: We keep the hash join.",
        "Ana Lima: We keep the hash join.",
        "# 20:05–20:08: Back again after the stop.",
        "Ben Ode: Back again after the stop.",
    ]
    tm = world.turn_maps[inp.source_uri]
    assert tm.recording_files == 2
    assert [(t.recording_file, t.offset_start_ms) for t in tm.turns] == [(1, 1000), (2, 5000)]
    assert tm.turns[1].said_at == datetime(2026, 11, 3, 14, 20, 5, tzinfo=UTC)
    assert _detail(world, "calls")["transcript_files_skipped"] == 0
    # Each file is downloaded once.
    downloads = [r.url.path for r in stores.requests if r.url.host == "files.zoom.us"]
    assert downloads == ["/rec/download/t1", "/rec/download/t2"]
    # A hit on the second file's turn says where it is in that file.
    span = CitedSpan(
        namespace=NS,
        source_uri=inp.source_uri,
        revision=1,
        doc_start=inp.content.index("Ben Ode"),
        doc_end=len(inp.content),
        narrow=None,
        base=0,
        limit=None,
        kind="meeting",
        title=inp.title,
        source_link=None,
        item_time=None,
        link_source=None,
    )
    hit = discussion_hits.hit_discussion(tm, span, all_turns=False, link_on=True)
    assert hit.offset_text == "0:05 into recording 2 of 2"
    assert " offset=2/0:05" in discussion_hits.evidence_labels(hit)


def test_one_speaker_across_the_stop_is_two_turns_and_files_are_numbered_by_start(
    stores: _Stores,
) -> None:
    _two_files(stores, ACROSS, reverse=True)
    item = asyncio.run(_zoom_source().fetch(_meta()))
    tm = item.turn_map
    assert tm is not None
    assert [(t.speaker, t.recording_file, t.offset_start_ms) for t in tm.turns] == [
        ("Ana Lima", 1, 1000),
        ("Ben Ode", 1, 1190000),
        ("Ben Ode", 2, 5000),
    ]


def test_a_last_file_with_no_cues_still_counts_among_the_recordings(stores: _Stores) -> None:
    # Zoom's share page plays the silent segment too: the second file stays "2 of 3".
    _two_files(stores)
    stores.files["https://files.zoom.us/rec/download/t3"] = "WEBVTT\n"
    stores.recordings["rec1"]["recording_files"].append(_file(3, "2026-11-03T14:40:00Z"))
    tm = asyncio.run(_zoom_source().fetch(_meta())).turn_map
    assert tm is not None and tm.recording_files == 3
    last = tm.turns[-1]
    assert last.offset_start_ms is not None
    said = offset_text(
        last.offset_start_ms, tm.time_precision, file=last.recording_file, files=tm.recording_files
    )
    assert said == "0:05 into recording 2 of 3"


def test_a_file_without_its_start_writes_the_first_alone_and_counts_it(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(5)}]
    stores.files = {
        "https://files.zoom.us/rec/download/t1": FIRST,
        "https://files.zoom.us/rec/download/t2": SECOND,
    }
    stores.recordings = {"rec1": _zoom_files(_file(1, "2026-11-03T14:00:00Z"), _file(2, None))}
    asyncio.run(source_sync.run_sync())
    ((inp, _),) = world.upserts
    assert "Back again" not in inp.content
    assert world.turn_maps[inp.source_uri].recording_files == 1
    assert _detail(world, "calls")["transcript_files_skipped"] == 1


def test_a_later_file_past_the_bound_writes_the_first_and_a_first_past_it_is_too_large(
    world: _World,  # noqa: F811
    stores: _Stores,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec1", "start_time": _ago(5)}]
    _two_files(stores)
    monkeypatch.setattr(settings, "knowledge_source_sync_max_file_bytes", len(FIRST.encode()) + 10)
    asyncio.run(source_sync.run_sync())
    ((inp, _),) = world.upserts
    assert "Back again" not in inp.content
    assert _detail(world, "calls")["transcript_files_skipped"] == 1
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.instances = [{"uuid": "rec2", "start_time": _ago(4)}]
    stores.recordings["rec2"] = stores.recordings["rec1"]
    monkeypatch.setattr(settings, "knowledge_source_sync_max_file_bytes", 10)
    asyncio.run(source_sync.run_sync(full=True))
    assert _detail(world, "calls")["unconverted_reasons"] == {"too_large": 1}


def test_a_new_instance_is_titled_by_its_topic_and_a_stored_one_keeps_its_title(
    stores: _Stores,
) -> None:
    stores.recordings = {"rec1": {**_zoom_recording(), "topic": "  Weekly\tsync\x07 "}}
    new = asyncio.run(_zoom_source().fetch(_meta(), new=True))
    assert new.title == "Weekly sync · 2026-11-03 14:00 UTC"
    assert new.turn_map is not None and new.turn_map.topic == "Weekly sync"
    assert new.metadata == {"source_meeting_id": MEETING}
    kept = asyncio.run(_zoom_source().fetch(_meta(), new=False))
    assert kept.title == f"Meeting {MEETING} 2026-11-03 14:00 UTC"
    stores.recordings = {"rec1": _zoom_recording()}
    untitled = asyncio.run(_zoom_source().fetch(_meta(), new=True))
    assert untitled.title == f"Meeting {MEETING} 2026-11-03 14:00 UTC"


def test_links_on_store_the_share_link_without_its_passcode_and_never_in_metadata(
    stores: _Stores,
) -> None:
    stores.recordings = {"rec1": _zoom_files(_file(1, "2026-11-03T14:00:00Z"))}
    stores.files = {"https://files.zoom.us/rec/download/t1": FIRST}
    on = asyncio.run(_zoom_source(links=True).fetch(_meta()))
    assert on.turn_map is not None
    assert on.turn_map.recording_link == "https://zoom.us/rec/share/AbC123"
    assert "pwd" not in json.dumps(on.metadata) and "s3cret" not in on.text
    off = asyncio.run(_zoom_source(links=False).fetch(_meta()))
    assert off.turn_map is not None and off.turn_map.recording_link == ""


def test_render_reads_only_the_texts_and_a_transcript_with_no_words_is_none(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    stores.recordings = {"rec1": _zoom_recording()}
    source = _zoom_source()
    described, rec = asyncio.run(source.describe(_meta()))

    def _no_request() -> Any:
        raise AssertionError("render made a request")

    monkeypatch.setattr(recording, "get_client", _no_request)
    assert source.render(described, rec, (VTT,), new=True).text
    for empty in ("WEBVTT\n", "WEBVTT\n\n00:00:01.000 --> 00:00:02.000\n   \n"):
        with pytest.raises(source_sync_recording.NoTranscript):
            source.render(described, rec, (empty,), new=True)


def test_participants_are_read_with_their_scope_deduplicated_and_lower_cased(
    stores: _Stores,
) -> None:
    stores.recordings = {"rec1": _zoom_recording()}
    stores.participants = {
        "rec1": [
            [
                {"id": "u1", "name": "Ana Lima", "user_email": "Ana@Example.com"},
                {"id": "u1", "name": "Ana L.", "user_email": "ana@example.com"},
            ],
            [
                {"id": "", "name": "Ben  Ode", "user_email": ""},
                {"id": "", "name": "ben ode", "user_email": ""},
                {"id": "", "name": "", "user_email": ""},
            ],
        ]
    }
    scoped = _zoom_source(scopes=f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}")
    described, rec = asyncio.run(scoped.describe(_meta()))
    assert described.participants_known is True
    assert described.participant_emails == ("ana@example.com",)
    assert described.participant_names == ("Ana Lima", "Ben  Ode")
    assert [p.email for p in rec.participants] == ["ana@example.com", ""]
    # Without the scope: no request, none known.
    stores.requests.clear()
    described, _ = asyncio.run(_zoom_source().describe(_meta()))
    assert (described.participants_known, described.participant_names) == (False, ())
    assert not any(r.url.path.endswith("/participants") for r in stores.requests)
    assert source_sync_recording.participants_state(_zoom_source().session) == (
        "unavailable",
        PARTICIPANTS_SCOPE,
    )
    assert source_sync_recording.participants_state(scoped.session) == ("available", "")


@pytest.mark.parametrize("status", [404, 403, 400, 422])
def test_a_participants_refusal_writes_the_instance_with_none_known(
    world: _World,  # noqa: F811
    stores: _Stores,
    status: int,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    stores.instances = [{"uuid": "rec1", "start_time": _ago(5)}]
    stores.recordings = {"rec1": _zoom_recording()}
    stores.participants_status = {"rec1": status}
    asyncio.run(source_sync.run_sync())
    ((inp, _),) = world.upserts
    assert world.turn_maps[inp.source_uri].participants == ()
    assert _detail(world, "calls")["participants"] == {"state": "available", "missing_scope": ""}


def test_a_participants_rate_limit_stops_the_turn_and_writes_nothing(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    stores.instances = [{"uuid": "rec1", "start_time": _ago(5)}]
    stores.recordings = {"rec1": _zoom_recording()}
    stores.participants_status = {"rec1": 429}
    asyncio.run(source_sync.run_sync())
    assert world.upserts == []
    assert _detail(world, "calls")["status"] == "rate_limited"


def test_a_participants_401_is_the_turn_s_refused_credential(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    stores.instances = [
        {"uuid": "rec1", "start_time": _ago(5)},
        {"uuid": "rec2", "start_time": _ago(4)},
    ]
    stores.recordings = {"rec1": _zoom_recording(), "rec2": _zoom_recording()}
    # The newer instance is read first.
    stores.participants_status = {"rec2": 401}
    asyncio.run(source_sync.run_sync())
    assert world.upserts == []
    assert _detail(world, "calls")["status"] == "credential_invalid"
    # The turn stops: the next instance is not read.
    assert not any("/rec1/" in r.url.path for r in stores.requests)


# What a participants read that gets no answer looks like: a 5xx, a timeout, a 200 whose
# body is not JSON.
NO_ANSWER: dict[str, Callable[[], httpx.Response | Exception]] = {
    "503": lambda: httpx.Response(503, text="not json"),
    "500": lambda: httpx.Response(500),
    "timeout": lambda: httpx.ConnectTimeout("slow"),
    "not-json": lambda: httpx.Response(200, text="<html>maintenance</html>"),
}


@pytest.mark.parametrize("answer", list(NO_ANSWER))
def test_a_participants_read_with_no_answer_waits_and_the_next_instance_is_written(
    world: _World,  # noqa: F811
    stores: _Stores,
    answer: str,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    stores.instances = [
        {"uuid": "rec1", "start_time": _ago(5)},
        {"uuid": "rec2", "start_time": _ago(4)},
    ]
    stores.recordings = {"rec1": _zoom_recording(), "rec2": _zoom_recording()}
    stores.participants_answer = {"rec1": NO_ANSWER[answer]()}
    asyncio.run(source_sync.run_sync())
    assert [i.source_uri for i, _ in world.upserts] == [
        "https://api.zoom.us/v2/meetings/rec2/recordings"
    ]
    detail = _detail(world, "calls")
    assert detail["file_waits"]["rec1"][2] == "participants_unreadable"
    # It waits: the next pass reads it again and writes it once the read answers.
    stores.participants_answer = {}
    asyncio.run(source_sync.run_sync())
    assert "https://api.zoom.us/v2/meetings/rec1/recordings" in world.docs


def test_participants_with_no_answer_for_three_passes_are_given_up_never_written_as_none(
    world: _World,  # noqa: F811
    stores: _Stores,
) -> None:
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    stores.instances = [{"uuid": "rec1", "start_time": _ago(5)}]
    stores.recordings = {"rec1": _zoom_recording()}
    stores.participants_status = {"rec1": 503}
    for _ in range(3):
        asyncio.run(source_sync.run_sync())
    detail = _detail(world, "calls")
    assert detail["file_waits"]["rec1"][1:] == [3, "participants_unreadable"]
    assert detail["unconverted_reasons"] == {"participants_unreadable": 1}
    assert world.upserts == []
    # Given up: a later pass asks nothing of it, and writes nothing without participants.
    stores.requests.clear()
    asyncio.run(source_sync.run_sync())
    assert not any("/rec1/" in r.url.path for r in stores.requests)
    assert world.upserts == []
    # A full sync request reads it again, and its answer is what is written.
    stores.participants_status = {}
    stores.participants = {"rec1": [[{"id": "u1", "name": "Ana", "user_email": "ana@x.io"}]]}
    asyncio.run(source_sync.run_sync(full=True))
    ((inp, _),) = world.upserts
    assert [p.email for p in world.turn_maps[inp.source_uri].participants] == ["ana@x.io"]


# exclusion rules judged on what describe answers


def _described(stores: _Stores, uuid: str, topic: str, emails: tuple[str, ...] = ()) -> None:
    """An instance with a transcript at its own download URL, its topic and attendees."""
    stores.instances.append({"uuid": uuid, "start_time": _ago(len(stores.instances) + 5)})
    url = f"https://files.zoom.us/rec/download/{uuid}"
    stores.recordings[uuid] = {**_zoom_recording(download_url=url), "topic": topic}
    stores.participants[uuid] = [[{"id": e, "name": e, "user_email": e} for e in emails]]


def _downloads(stores: _Stores) -> list[str]:
    return [r.url.path.rsplit("/", 1)[-1] for r in stores.requests if r.url.host == "files.zoom.us"]


def test_a_rule_matching_what_describe_answers_downloads_nothing_and_the_next_listing_skips(
    world: _World,  # noqa: F811
    stores: _Stores,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an instance a title or attendee rule matches is downloaded, or when a
    later listing describes it again."""
    kept = rules_in_force(
        monkeypatch,
        "recording",
        ("title_contains", {"text": "1:1"}),
        ("participant", {"email": "ana@example.com"}),
    )
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]
    stores.scopes["zoom.us"] = f"{ZOOM_SCOPES} {PARTICIPANTS_SCOPE}"
    _described(stores, "rec1", "1:1 Ana and Ben", ("ben@example.com",))
    _described(stores, "rec2", "Board sync", ("ben@example.com",))
    _described(stores, "rec3", "Planning", ("ana@example.com", "ben@example.com"))
    asyncio.run(source_sync.run_sync())
    assert [i.source_uri for i, _ in world.upserts] == [
        "https://api.zoom.us/v2/meetings/rec2/recordings"
    ]
    assert _downloads(stores) == ["rec2"]
    assert sorted((r["item_id"], r["reason"]) for r in kept) == [("rec1", "r_1"), ("rec3", "r_2")]
    assert {r: sorted(ids) for r, ids in _detail(world, "calls")["kept_out"].items()} == {
        "r_1": ["rec1"],
        "r_2": ["rec3"],
    }
    stores.requests.clear()
    asyncio.run(source_sync.run_sync(full=True))
    described = {
        r.url.path.split("/")[3] for r in stores.requests if r.url.path.startswith("/v2/meetings/")
    }
    assert described.isdisjoint({"rec1", "rec3"}) and _downloads(stores) == []
    assert len(world.upserts) == 1


def test_an_instance_with_no_attendee_data_is_written_and_counted_unchecked(
    world: _World,  # noqa: F811
    stores: _Stores,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    kept = rules_in_force(monkeypatch, "recording", ("participant", {"email": "ana@example.com"}))
    world.sources = [_source("zoom", [MEETING], ZOOM_KEY)]  # no participants scope
    _described(stores, "rec1", "Planning", ("ana@example.com",))
    asyncio.run(source_sync.run_sync())
    assert [i.source_uri for i, _ in world.upserts] == [
        "https://api.zoom.us/v2/meetings/rec1/recordings"
    ]
    assert kept == [] and _detail(world, "calls")["kept_unchecked"] == {"r_1": 1}


def test_a_share_link_keeps_its_path_on_a_store_host_and_nothing_else() -> None:
    assert (
        recording.zoom_share_link("https://zoom.us/rec/share/AbC.123?pwd=s3cret#frag")
        == "https://zoom.us/rec/share/AbC.123"
    )
    assert recording.zoom_share_link("https://Acme.Zoom.us/rec/share/x") == (
        "https://acme.zoom.us/rec/share/x"
    )
    for bad in (
        "http://zoom.us/rec/share/x",
        "https://zoom.us.example.com/rec/share/x",
        "https://example.com/rec/share/x",
        "https://zoom.us/",
        "",
    ):
        assert recording.zoom_share_link(bad) == ""


def test_a_participants_page_that_names_no_one_ends_the_read(stores: _Stores) -> None:
    row = {"id": "u", "name": "Ana", "user_email": "ana@example.com"}
    # Every page after the first names no one and still offers a next page.
    stores.participants = {"rec1": [[row], *([[]] * 50)]}
    assert len(asyncio.run(recording.zoom_participants("tok", "rec1"))) == 1
    assert sum(r.url.path.endswith("/participants") for r in stores.requests) == 2


def test_participant_pages_stop_at_the_last_page_and_at_the_bound(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = {"id": "u", "name": "Ana", "user_email": "ana@example.com"}
    stores.participants = {"rec1": [[row] * 3, [row] * 2]}
    assert len(asyncio.run(recording.zoom_participants("tok", "rec1"))) == 5
    pages = [r for r in stores.requests if r.url.path.endswith("/participants")]
    assert [r.url.params.get("next_page_token", "") for r in pages] == ["", "1"]
    assert pages[0].url.params["page_size"] == "300"
    monkeypatch.setattr(recording, "MAX_PARTICIPANTS", 4)
    stores.participants = {"rec1": [[row] * 3, [row] * 3, [row] * 3]}
    stores.requests.clear()
    assert len(asyncio.run(recording.zoom_participants("tok", "rec1"))) == 4
    assert sum(r.url.path.endswith("/participants") for r in stores.requests) == 2


# a stored instance gone from the store


def test_a_stored_instance_is_gone_only_when_the_store_says_so(stores: _Stores) -> None:
    source = _zoom_source()
    address = "https://api.zoom.us/v2/meetings/rec1/recordings"
    stores.recordings = {"rec1": _zoom_recording()}
    assert asyncio.run(source.gone(address)) is False
    stores.recordings = {}  # 404 with code 3301
    assert asyncio.run(source.gone(address)) is True
    stores.recording_status = {"rec1": 503}
    assert asyncio.run(source.gone(address)) is None
    stores.recording_status = {"rec1": 403}
    assert asyncio.run(source.gone(address)) is None
    assert asyncio.run(source.gone("https://docs.google.com/document/d/1/edit")) is None


@pytest.mark.parametrize("uuid", ["/abc==", "ab//c+d=", "AbC+d/e=="])
def test_a_stored_address_gives_back_its_instance_uuid(uuid: str) -> None:
    """Fails when an address `uuid_path` encoded once or twice does not decode to the uuid
    the store is asked about."""
    address = f"https://api.zoom.us/v2/meetings/{recording.uuid_path(uuid)}/recordings"
    assert source_sync_recording._uuid_of(address) == uuid
    assert source_sync_recording._uuid_of("https://api.zoom.us/v2/meetings/x/other") is None


# the store check's question


def test_a_recordings_state_is_its_transcript_file_or_the_stores_404(stores: _Stores) -> None:
    stores.recordings = {
        "rec1": _zoom_recording(),
        "rec2": {"recording_files": [{"id": "m1", "file_type": "MP4"}]},
        "rec3": _zoom_recording(status="processing"),
    }
    stores.recording_status = {"rec5": 403, "rec6": 429, "rec7": 502}

    def state(uuid: str) -> str:
        return asyncio.run(recording.recording_state("tok", uuid))

    assert state("rec1") == "present"
    assert state("rec2") == "no_transcript"
    assert state("rec3") == "no_transcript"
    assert state("rec4") == "not_found"
    with pytest.raises(recording.CredentialRefused):
        state("rec5")
    with pytest.raises(recording.RateLimited):
        state("rec6")
    with pytest.raises(recording.VendorError):
        state("rec7")


def test_a_check_slice_asks_once_per_transcript_and_downloads_nothing(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.app import document_removals
    from server.knowledge.app import store_check as app
    from server.knowledge.domain import store_check as check
    from server.knowledge.store import store_check as check_store
    from server.knowledge.store.store_check import Transcript

    src = _source("zoom", [MEETING], ZOOM_KEY)
    stores.instances = [{"uuid": f"rec{i}", "start_time": _ago(400)} for i in (1, 2, 3)]
    stores.recordings = {"rec1": _zoom_recording(), "rec3": _zoom_recording()}
    copies = [
        Transcript(f"https://api.zoom.us/v2/meetings/rec{i}/recordings", "", f"rec{i}", "", None)
        for i in (1, 2, 3)
    ]
    recorded: list[list[str]] = []

    async def stored(*_: Any, after: str, **__: Any) -> list[Transcript]:
        return [t for t in copies if t.uri > after]

    async def record(org: str, ns: str, uris: Any, **kw: Any) -> int:
        recorded.append(list(uris))
        return len(uris)

    async def nap(_: float) -> None:
        return None

    monkeypatch.setattr(check_store, "stored_transcripts", stored)
    monkeypatch.setattr(document_removals, "record_candidates", record)
    monkeypatch.setattr(app, "_sleep", nap)
    running = check.CheckState(state="running", check_id="sc_1", total=3)
    lane = app.Lane()
    state, tally = asyncio.run(app.check_slice(src, running, lane, app._clock() + 60))
    asked = [r for r in stores.requests if r.url.path.endswith("/recordings")]
    assert len(asked) == 3
    assert not any(r.url.host == "files.zoom.us" for r in stores.requests)
    assert recorded == [["https://api.zoom.us/v2/meetings/rec2/recordings"]]
    assert (state.state, state.checked, state.missing_at_store, tally.missing) == ("done", 3, 1, 1)
