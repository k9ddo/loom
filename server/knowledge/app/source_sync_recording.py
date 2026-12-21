"""One sync turn of a Zoom `recording` source: transcripts, never audio or video.

The shared pass owns bounds, waits and state. Ended meeting instances are listed
by stable API address and start time; an unchanged stored revision is skipped.
Unfinished transcripts are retried until SETTLE_S, then on completed full listings
or a full sync request. Off-host transcript links are refused.

A full listing covers ZOOM_LISTING_DAYS; incremental listings reach SETTLE_S before
the stamp. A recording no longer listed is never retired, unless follow-the-store is
on: then Loom asks Zoom about each stored transcript and removes those Zoom deleted
(`store_check`, governance). An inaccessible meeting fails the turn while other ids can
be written. Rate limits and refused credentials stop the turn.

An instance is described before its transcript is read (`ZoomDiscussionSource`): its
topic, its share link and its past participants when the token holds a participants
scope. Every completed transcript file is read, and a meeting stopped and started is
one document whose turns name their own file. A new instance is titled by its topic.

A source's recording links follow its controls. Reads stop serving them the moment they
are off; the turn then blanks the stored links before it opens the store (`_links_off_leg`),
and with links on adds them to the maps written without one (`_links_on_leg`). The sync
state's `links` says whether the on walk finished (`applied`), where it stands (`cursor`)
and whether any link may be stored (`stored`), which is written before any link is.

Stored Meet configs stay intact and report retirement before provider access.
"""

from __future__ import annotations

import functools
import logging
import time
import unicodedata
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NamedTuple
from urllib.parse import unquote, urlsplit

from server.clients import recording
from server.core.ch import own_write_reads
from server.core.errors import ChecksRequiredError, ValidationError
from server.knowledge.app import discussion_writes, source_controls, source_gate
from server.knowledge.app import source_sync as sync
from server.knowledge.app import sources as source_ops
from server.knowledge.domain.discussion import (
    DiscussionItem,
    ItemMeta,
    Participant,
    normalize_name,
)
from server.knowledge.domain.source_controls import ControlsUnreadable
from server.knowledge.domain.sources import KnowledgeSource, home, json_object
from server.knowledge.domain.transcripts import (
    MergedTranscript,
    merge_transcript_files,
    parse_time,
    parse_vtt,
    recording_turn_map,
)
from server.knowledge.store import discussion_turns
from server.settings import settings
from server.workers import pass_context

log = logging.getLogger("loom.knowledge.source_sync")
# How far before the stamp an incremental listing reaches: the time a store may take
# to finish a transcript after the meeting.
SETTLE_S = 86400.0  # not a setting: the stores' processing delay, the same on every deployment
# Bound full listings; older documents stay when an instance is no longer listed.
ZOOM_LISTING_DAYS = 30  # not a setting: the full listing's history window
TOPIC_CHARS = 200  # not a setting: a topic's bound in a title and a turn map
NAME_CHARS = 200  # not a setting: a participant's name's bound in a turn map
# Maps one statement of the off leg blanks: 10,000 links in 20 batches in one pass.
LINK_BLANK_BATCH = 500  # not a setting: a bound on one statement
LINK_FETCHES_PER_TURN = 20  # not a setting: the store's request quota one turn spends on links
# The turn statuses that mean the store refuses more requests this turn.
_STORE_STOPPED = ("rate_limited", "credential_invalid")


class NoTranscript(Exception):
    """The store has no finished transcript for this recording (yet)."""


class TranscriptOffHost(Exception):
    """The recording's transcript link is not on the store's own hosts, so the
    token is never sent to it."""


class ParticipantsUnreadable(Exception):
    """A participants read that got no answer (a 5xx, a timeout, a body that does not
    decode): the instance waits, and is never written as having no participants."""


@dataclass(frozen=True)
class Session:
    provider: str
    # Kept out of repr, so a logged or raised session never shows the token.
    token: str = field(repr=False)
    scopes: frozenset[str] = frozenset()

    @property
    def participants_readable(self) -> bool:
        """Whether the token holds a scope that reads past participants."""
        return bool(self.scopes & recording.PARTICIPANT_SCOPES)


@dataclass(frozen=True, slots=True)
class ZoomRecording:
    """What an instance's recording says of itself before its transcript is read."""

    topic: str  # whitespace collapsed, control characters removed, at most TOPIC_CHARS
    share_url: str  # as the store gave it; stored only through `recording.zoom_share_link`
    files: tuple[Mapping[str, Any], ...]  # its completed transcript files, in listing order
    participants: tuple[Participant, ...]  # deduplicated; () when unknown


def _provider_error(provider: object) -> str:
    if provider == "meet":
        return "Meet recording sync is retired; use gdrive for exported transcript documents"
    return "unsupported recording provider; only zoom is supported"


async def open_session(provider: str, credential: str) -> Session:
    """A store session from the credential; recording.CredentialRefused when refused."""
    if provider != "zoom":
        raise recording.VendorError(_provider_error(provider))
    got = await recording.zoom_token(credential)
    return Session(provider, got.token, got.scopes)


class ParticipantsState(NamedTuple):
    """Whether the credential reads past meetings' participants, and the scope it lacks
    when it does not: what probe, check, list and inspect answer as `participants` and
    `missing_scope`."""

    state: Literal["available", "unavailable"]
    missing_scope: str


def participants_state(session: Session) -> ParticipantsState:
    """The credential's participant reads, from its scopes alone."""
    if session.participants_readable:
        return ParticipantsState("available", "")
    return ParticipantsState("unavailable", recording.PARTICIPANTS_SCOPE_NAMED)


def _since(stamp: str) -> str:
    """`stamp` less SETTLE_S, as the stores write times; '' for a full listing."""
    seen = parse_time(stamp) if stamp else None
    if seen is None:
        return ""
    return (seen - timedelta(seconds=SETTLE_S)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _day(stamp: str) -> str:
    """`2026-01-02 10:00 UTC` from an RFC 3339 time."""
    seen = parse_time(stamp)
    return seen.strftime("%Y-%m-%d %H:%M UTC") if seen is not None else stamp


async def list_recordings(
    session: Session, ids: list[str], *, stamp: str = ""
) -> tuple[list[dict[str, Any]], list[str]]:
    """The recordings of every configured id, every one (no `stamp`) or those since
    the stamp, and the errors of the ids the account cannot see or read
    (`<what>: http_404`, `<what>: http_403`). Any other failure raises: the
    listing is the turn's."""
    if session.provider != "zoom":
        raise recording.VendorError(_provider_error(session.provider))
    since = _since(stamp)
    items: list[dict[str, Any]] = []
    lost: list[str] = []
    for one in ids:
        try:
            items.extend(await _zoom_listing(session.token, one, since))
        except recording.NotFound as e:
            lost.append(str(e))
        except recording.CredentialRefused as e:
            # A 403 on one id is that meeting lost to the account, not a
            # refused credential: the token exchange said the credential holds, and
            # the other ids are still read.
            if e.status != 403:
                raise
            lost.append(str(e))
    # An instance listed under multiple configured ids is handled once.
    unique: dict[str, dict[str, Any]] = {}
    for f in items:
        unique.setdefault(f["id"], f)
    return list(unique.values()), lost


async def _zoom_listing(token: str, meeting_id: str, since: str) -> list[dict[str, Any]]:
    if not since:
        oldest = datetime.now(UTC) - timedelta(days=ZOOM_LISTING_DAYS)
        since = oldest.strftime("%Y-%m-%dT%H:%M:%SZ")
    out = []
    for instance in await recording.zoom_instances(token, meeting_id):
        uuid = str(instance.get("uuid") or "")
        started = str(instance.get("start_time") or "")
        if not recording.valid_uuid(uuid) or started < since:
            continue
        out.append(
            {
                "id": uuid,
                "name": f"Meeting {meeting_id} {_day(started)}",
                "modifiedTime": started,
                "uri": f"https://api.zoom.us/v2/meetings/{recording.uuid_path(uuid)}/recordings",
                "meeting_id": meeting_id,
            }
        )
    return out


def listing_meta(f: Mapping[str, Any]) -> ItemMeta:
    """What a listed meeting instance says of itself before its transcript is read: its
    start is its item time. A listing names no topic and no participant."""
    when = parse_time(str(f.get("modifiedTime") or ""))
    return ItemMeta(
        item_id=str(f["id"]),
        address=str(f["uri"]),
        item_type="meeting_transcript",
        item_time=when,
        title=str(f.get("name") or ""),
        meeting_id=str(f.get("meeting_id") or ""),
        starts_at=when,
    )


def _topic(raw: object) -> str:
    """A meeting's topic as Loom keeps it: whitespace collapsed, control characters
    removed, at most TOPIC_CHARS."""
    spaced = " ".join(str(raw or "").split())  # a tab or a line break is a space
    text = "".join(c for c in spaced if not unicodedata.category(c).startswith("C"))
    return " ".join(text.split())[:TOPIC_CHARS]


def _transcript_files(found: Mapping[str, Any] | None) -> list[Mapping[str, Any]]:
    """A recording's completed transcript files, in listing order."""
    return [
        f
        for f in (found or {}).get("recording_files") or []
        if isinstance(f, dict)
        and f.get("file_type") == "TRANSCRIPT"
        and f.get("status", "completed") == "completed"
    ]


def _participants_of(rows: Sequence[Mapping[str, Any]]) -> tuple[Participant, ...]:
    """The store's participant rows as people: an email lower-cased, deduplicated by
    email, else by name (`normalize_name`); a row with neither is dropped."""
    people: dict[tuple[str, str], Participant] = {}
    for row in rows:
        name = str(row.get("name") or "").strip()[:NAME_CHARS]
        email = str(row.get("user_email") or "").strip().lower()
        key = ("email", email) if email else ("name", normalize_name(name))
        if key[1]:
            people.setdefault(key, Participant(name, email, str(row.get("id") or "")))
    return tuple(people.values())


def _uuid_of(address: str) -> str | None:
    """The instance uuid of a stored recording's address; None for any other address."""
    parts = urlsplit(address).path.split("/")
    if len(parts) < 2 or parts[-1] != "recordings":
        return None
    uuid = parts[-2]
    # `uuid_path` encodes a uuid twice when it starts with `/` or holds `//`; a uuid
    # holds no `%`, so decoding until none is left gives it back.
    for _ in range(2):
        if "%" in uuid:
            uuid = unquote(uuid)
    return uuid if recording.valid_uuid(uuid) else None


class ZoomDiscussionSource:
    """The discussion contract (`discussion.DiscussionSource`) for a Zoom source: the
    listing, then per instance `describe` (topic, share link, participants), `download`
    (every completed transcript file) and `render` (the text and its turn map)."""

    def __init__(self, src: KnowledgeSource, session: Session, *, recording_links: bool) -> None:
        self.src = src
        self.session = session
        self.recording_links = recording_links
        self.listed: dict[str, dict[str, Any]] = {}  # the listing's raw items, by id
        self.lost: list[str] = []  # the configured ids the account cannot read
        self.files_skipped = 0  # instances written from their first file alone

    async def list_items(self, since: datetime | None) -> list[ItemMeta]:
        """Every listed instance (all of ZOOM_LISTING_DAYS when `since` is None, else
        since `since` less SETTLE_S), as its listing describes it."""
        stamp = since.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ") if since else ""
        ids = list(self.src.config.get("ids") or [])
        items, self.lost = await list_recordings(self.session, ids, stamp=stamp)
        self.listed = {f["id"]: f for f in items}
        return [listing_meta(f) for f in items]

    async def describe(self, meta: ItemMeta) -> tuple[ItemMeta, ZoomRecording]:
        """The instance's recording: its topic and participants on its meta (the
        listing's title kept), its share link and its transcript files. NoTranscript
        when it was not recorded or has no completed transcript file."""
        found = await recording.zoom_recording(self.session.token, meta.item_id)
        files = _transcript_files(found)
        if found is None or not files:
            raise NoTranscript(meta.item_id)
        topic = _topic(found.get("topic"))
        people, known = await self._participants(meta.item_id)
        described = replace(
            meta,
            topic=topic,
            participant_emails=tuple(sorted({p.email for p in people if p.email})),
            participant_names=tuple(p.name for p in people),
            participants_known=known,
        )
        return described, ZoomRecording(
            topic, str(found.get("share_url") or ""), tuple(files), people
        )

    async def _participants(self, uuid: str) -> tuple[tuple[Participant, ...], bool]:
        """The instance's participants and whether the store has participant data for
        this credential. A refusal (a 4xx other than 401 and 429: a plan or an age the
        store does not report) is none known; a rate limit and a 401 raise for the
        turn; no answer raises ParticipantsUnreadable."""
        if not self.session.participants_readable:
            return (), False
        try:
            rows = await recording.zoom_participants(self.session.token, uuid)
        except recording.RateLimited:
            raise
        except recording.VendorError as e:
            if e.status == 401:
                raise
            if e.refused:  # the status decides; no body is kept
                return (), False
            raise ParticipantsUnreadable(sync.client_error(e)) from None
        return _participants_of(rows), True

    async def download(self, rec: ZoomRecording) -> tuple[str, ...]:
        """Each transcript file's text, in listing order, under one size bound shared by
        the files: TooLarge when the first alone passes it; a later file past it ends
        the downloads with the files read so far. TranscriptOffHost before any download
        when a file's link is off the store's hosts."""
        urls = [str(f.get("download_url") or "") for f in rec.files]
        if not all(recording.zoom_download_allowed(url) for url in urls):
            raise TranscriptOffHost()
        left = int(settings.knowledge_source_sync_max_file_bytes)
        texts: list[str] = []
        for url in urls:
            if left <= 0:
                break
            try:
                text = await recording.zoom_download(self.session.token, url, max_bytes=left)
            except recording.TooLarge:
                if not texts:
                    raise
                break
            texts.append(text)
            left -= len(text.encode())
        return tuple(texts)

    def render(
        self, meta: ItemMeta, rec: ZoomRecording, texts: Sequence[str], *, new: bool
    ) -> DiscussionItem:
        """The instance's document from its downloaded `texts`, with no I/O: the
        transcript and its turn map (the link only with recording links on), titled by
        its topic and start when it is `new`, else by its listing name. Its metadata
        names the meeting id alone. NoTranscript for a transcript with no spoken text."""
        merged = self._merged(rec, texts)
        if not any(e.text for e in merged.entries):
            raise NoTranscript(meta.item_id)
        link = recording.zoom_share_link(rec.share_url) if self.recording_links else ""
        text, turn_map = recording_turn_map(
            merged.entries,
            recording_start=merged.recording_start,
            item_time=meta.item_time,
            topic=rec.topic,
            participants=rec.participants,
            recording_link=link,
            files=merged.files,
            file_shifts_ms=merged.shifts_ms,
        )
        # A changed title would mark the decisions citing a stored instance changed, and
        # an instance's revision never changes: only a new one takes its topic.
        title = meta.title
        if new and rec.topic and meta.item_time is not None:
            title = f"{rec.topic} · {meta.item_time:%Y-%m-%d %H:%M} UTC"
        meeting = meta.meeting_id
        metadata = {"source_meeting_id": meeting} if meeting.isascii() and meeting.isdigit() else {}
        return DiscussionItem(meta, title, text, turn_map, metadata)

    def _merged(self, rec: ZoomRecording, texts: Sequence[str]) -> MergedTranscript:
        """Every file's cues on the first file's timeline, when every file was read and
        names its recording start; else the first file alone, counted skipped."""
        starts = [parse_time(str(f.get("recording_start") or "")) for f in rec.files]
        if len(rec.files) > 1 and (len(texts) < len(rec.files) or None in starts):
            self.files_skipped += 1
            return merge_transcript_files([(starts[0], parse_vtt(texts[0]))])
        return merge_transcript_files(
            [(start, parse_vtt(text)) for start, text in zip(starts, texts, strict=True)]
        )

    async def fetch(self, meta: ItemMeta, *, new: bool = True) -> DiscussionItem:
        """`describe`, `download`, then `render`."""
        described, rec = await self.describe(meta)
        return self.render(described, rec, await self.download(rec), new=new)

    async def gone(self, address: str) -> bool | None:
        """True when the store answers that the stored instance is gone (404, code
        3301); False when it answers with the recording; None when it cannot tell."""
        uuid = _uuid_of(address)
        if uuid is None:
            return None
        try:
            found = await recording.zoom_recording(self.session.token, uuid)
        except recording.VendorError:
            return None
        return found is None


async def turn(src: KnowledgeSource, state: dict[str, str], run: sync.Pass) -> sync.TurnResult:
    """List the source's recordings and write the transcripts not stored yet; with
    recording links off, first blank every stored link, and with them on, mark them
    stored before any is written and add them to maps written without one."""
    detail = json_object(state.get("detail", ""))
    stamp = state.get("state_value", "")
    result = sync.TurnResult()
    provider = src.config.get("provider")
    if provider != "zoom":
        status = "provider_removed" if provider == "meet" else "failed"
        result.fail(status, _provider_error(provider))
        return result
    links, applied = await _links_first(src, detail, run, result)
    result.full = bool(detail.get("full")) or parse_time(stamp) is None or sync.full_due(detail)
    sync.start_waits(result, detail)
    credential = source_ops.credential_of(src)
    if not credential:
        # Fail closed: a credential that no longer opens is never read as "no auth".
        result.fail("credential_invalid", "the stored credential no longer opens; rotate it")
        return result
    listed_at = datetime.now(UTC)
    try:
        session = await open_session(src.config["provider"], credential)
        source = ZoomDiscussionSource(src, session, recording_links=links)
        metas = await source.list_items(None if result.full else parse_time(stamp))
    except recording.RateLimited:
        result.fail("rate_limited", "rate_limited")
        return result
    except recording.CredentialRefused as e:
        result.fail("credential_invalid", sync.client_error(e))
        return result
    except recording.VendorError as e:
        result.fail("failed", sync.client_error(e))
        return result
    result.kind_state["participants"] = participants_state(session)._asdict()
    if source.lost:
        result.fail("failed", source.lost[0][:200])
    items = list(source.listed.values())
    result.documents_seen = len(items)
    newest = max((f["modifiedTime"] for f in items), default="")
    result.newest = sync.capped(newest, listed_at)
    if result.full and result.complete:
        listed_ids = {f["id"] for f in items}
        result.waits = {k: v for k, v in result.waits.items() if k in listed_ids}
    stored = await sync.stored_copies_with_room(src, result, listed=[f["uri"] for f in items])
    # Newest first: a turn cut at its document bound leaves the oldest for the next.
    metas = sorted(
        metas, key=lambda m: sync.listed_revision(source.listed[m.item_id]), reverse=True
    )
    for meta in metas:
        f = source.listed[meta.item_id]
        prior = stored.get(f["id"])
        fetch_and_write = functools.partial(
            _fetch_and_write, src, source, f, meta, run, result, new=prior is None
        )
        if not await sync.sync_item(
            src, f, f["uri"], prior, run, result, fetch_and_write, meta=meta
        ):
            break
    # This turn's count: the instances written from their first transcript file alone.
    result.kind_state["transcript_files_skipped"] = source.files_skipped
    # A turn the store stopped (its rate limit, a refused token) asks it nothing more.
    if links and not applied["applied"] and result.status not in _STORE_STOPPED:
        result.kind_state["links"] = await _links_on_leg(src, source, applied, run)
    return result


async def _links_first(
    src: KnowledgeSource, detail: Mapping[str, Any], run: sync.Pass, result: sync.TurnResult
) -> tuple[bool, dict[str, Any]]:
    """The turn's links work before the credential is read, since an admin who turned
    links off may have revoked the app too: with links off, blank every stored link;
    with them on, mark them stored before any is written. Answers whether links are on
    and the state's `links` as the turn goes on with them."""
    gate = source_gate.current()
    links = gate.controls.recording_links if gate is not None else await _links_on(src)
    applied = _applied_links(detail)
    if not links and (applied["applied"] or applied["stored"]):
        result.kind_state["links"] = await _links_off_leg(src, run, applied)
    if links and not applied["stored"]:
        applied = await _mark_links_stored(src, applied)
    if links:
        result.kind_state["links"] = applied
    return links, applied


def _settled(f: dict[str, Any]) -> bool:
    """Whether a recording's revision is more than SETTLE_S ago: a transcript still
    missing then is given up on."""
    seen = parse_time(str(f.get("modifiedTime") or ""))
    if seen is None:
        return True
    return (datetime.now(UTC) - seen).total_seconds() > SETTLE_S


async def _fetch_and_write(
    src: KnowledgeSource,
    source: ZoomDiscussionSource,
    f: dict[str, Any],
    meta: ItemMeta,
    run: sync.Pass,
    result: sync.TurnResult,
    *,
    new: bool,
) -> str:
    """Read and write one recording's transcript: `written`, `skipped` (another writer
    took the address during the fetch), `waiting`, `given_up`, `no_transcript` (a
    recent recording with none yet, its check given back to the pass bound) or
    `stop`, as `sync.sync_item` expects."""
    try:
        described, rec = await source.describe(meta)
        # `described` holds the topic and participants: what a title or participant rule
        # judges of the instance before any transcript file is downloaded. A match is
        # remembered, so the next listing skips it with no describe.
        if (gate := source_gate.current()) is not None and (reason := gate.check(described)):
            gate.remember(reason, described)
            result.skipped += 1
            return "skipped"
        item = source.render(described, rec, await source.download(rec), new=new)
    except NoTranscript:
        if _settled(f):
            return sync.give_up(f, result, "no_transcript")
        run.left += 1  # a check that found no transcript fetched no document
        result.unconverted_for("no_transcript")
        return "no_transcript"
    except TranscriptOffHost:
        return sync.give_up(f, result, "transcript_off_host")
    except recording.RateLimited:
        result.fail("rate_limited", "rate_limited")
        return "stop"
    except ParticipantsUnreadable as e:
        why = "participants_unreadable: " + sync.client_error(e)
        return sync.wait(f, result, "participants_unreadable", why)
    except recording.TooLarge:
        return sync.give_up(f, result, "too_large")
    except recording.VendorError as e:
        if e.status == 401:
            result.fail("credential_invalid", sync.client_error(e))
            return "stop"
        if e.refused:
            return sync.give_up(f, result, f"http_{e.status}")
        # A 5xx, a timeout, an answer that is not JSON: it may read next time.
        reason = f"http_{e.status}" if e.status else "unreachable"
        return sync.wait(f, result, reason, sync.client_error(e))
    except Exception as e:  # noqa: BLE001 — one transcript's conversion must not stop the others
        log.warning("knowledge_source_sync: reading %s failed: %s", f["id"], e)
        return sync.wait(f, result, f"fetch_failed:{type(e).__name__}", type(e).__name__)
    await sync.require_current(src)
    try:
        written = await discussion_writes.write_item(src, f, item, ingested_format="transcript")
    except ChecksRequiredError as e:
        return sync.hold_for_checks(f, result, e)
    except ValidationError as e:
        # The write refuses this transcript whatever the pass: it will not go through.
        code = e.to_detail().get("code") or "invalid"
        return sync.give_up(f, result, f"write_refused:{code}")
    except Exception as e:  # noqa: BLE001 — one transcript's write must not stop the others
        log.warning("knowledge_source_sync: writing %s failed: %s", f["id"], e)
        return sync.wait(f, result, f"write_failed:{type(e).__name__}", type(e).__name__)
    return sync.counted(result, written)


# ======================================================================================
# Recording links
# ======================================================================================


async def _links_on(src: KnowledgeSource) -> bool:
    """The source's switch read outside a gated turn; off when its controls do not
    decode or cannot be read."""
    try:
        return (await source_controls.controls_of(src)).recording_links
    except ControlsUnreadable:
        return False


def _applied_links(detail: Mapping[str, Any]) -> dict[str, Any]:
    """The sync state's `links`: whether the on walk finished, whether a link may be
    stored, and where the walk stands."""
    stored = detail.get("links")
    return {
        "applied": False,
        "stored": False,
        "cursor": "",
        **(stored if isinstance(stored, dict) else {}),
    }


async def links_stored(src: KnowledgeSource, detail: Mapping[str, Any]) -> bool:
    """Whether a map written outside a turn may hold the recording link: the sync state's
    `detail` says links may be stored, so a turn with links off blanks it, and the switch
    is on. Off when the controls cannot be read."""
    return bool(_applied_links(detail)["stored"]) and await _links_on(src)


async def _save_links(src: KnowledgeSource, links: dict[str, Any]) -> dict[str, Any]:
    """Write `links` into the source's sync state now, every other key kept. A turn that
    raises or stops records no `kind_state`, so what the legs rely on is written before
    they act. SourceGone for a source removed meanwhile; a failed write raises out of the
    turn."""
    if not await source_ops.save_sync_detail(src, {"links": links}):
        raise sync.SourceGone(f"{src.org}/{src.namespace}/{src.name}")
    return links


async def _mark_links_stored(src: KnowledgeSource, applied: dict[str, Any]) -> dict[str, Any]:
    """`stored` in the sync state before any link is written, by `render` or the on
    walk."""
    return await _save_links(src, {**applied, "stored": True})


async def _links_off_leg(
    src: KnowledgeSource, run: sync.Pass, applied: dict[str, Any]
) -> dict[str, Any]:
    """Blank every stored link of the source's maps, LINK_BLANK_BATCH a statement, until
    none is left, the pass's budget is spent or a blanked map reads linked still. Before
    the first blank, the state forgets the on walk (`applied`, `cursor`), so a change
    back to on walks again from the start. `stored` clears only on a turn whose first
    read finds no link."""
    namespace, tag = home(src)
    first = True
    while True:
        pass_context.check_stop()
        if run.budget.exhausted():
            break
        keys = await discussion_turns.linked_keys(src.org, namespace, tag, limit=LINK_BLANK_BATCH)
        if not keys:
            applied = {**applied, "applied": False, "cursor": "", "stored": not first}
            break
        if applied["applied"] or applied["cursor"]:
            applied = await _save_links(src, {"applied": False, "stored": True, "cursor": ""})
        first = False
        pairs = [(uri, revision) for uri, revision, _ in keys]
        version = max(time.time_ns(), max(v for _, _, v in keys) + 1)
        await discussion_turns.blank_links(src.org, namespace, pairs, version=version)
        with own_write_reads():
            left = await discussion_turns.linked_among(src.org, namespace, pairs)
        if left:
            log.warning(
                "knowledge_source_sync: %d recording links of %s/%s read linked after blanking",
                len(left),
                src.namespace,
                src.name,
            )
            break
    return applied


async def _links_on_leg(
    src: KnowledgeSource, source: ZoomDiscussionSource, applied: dict[str, Any], run: sync.Pass
) -> dict[str, Any]:
    """Add the recording link to up to LINK_FETCHES_PER_TURN maps written without one,
    from the cursor in address order, each read back. A rate limit, a 401, no answer or a
    map that does not read back ends the leg with the cursor before it; an instance the
    store refuses or that has no share link is passed. Fewer maps than reads left
    finishes the walk (`applied`). A stopped pass raises before the next map."""
    namespace, tag = home(src)
    cursor = str(applied["cursor"])
    keys = await discussion_turns.unlinked_keys(
        src.org, namespace, tag, after=cursor, limit=LINK_FETCHES_PER_TURN
    )
    for key in keys:
        pass_context.check_stop()
        if run.budget.exhausted() or not await _link_one(src, source, namespace, key):
            return {**applied, "cursor": cursor}
        cursor = key.source_uri
    if len(keys) < LINK_FETCHES_PER_TURN:
        return {**applied, "applied": True, "cursor": ""}
    return {**applied, "cursor": cursor}


async def _link_one(
    src: KnowledgeSource,
    source: ZoomDiscussionSource,
    namespace: str,
    key: discussion_turns.UnlinkedKey,
) -> bool:
    """Set one map's link from its recording; False when the walk stops before it."""
    try:
        found = await recording.zoom_recording(source.session.token, key.item_id)
    except recording.RateLimited:
        return False
    except recording.VendorError as e:
        if e.status == 401 or not e.refused:
            return False
        found = None
    except ValueError:  # not an instance uuid: no recording to ask for
        found = None
    link = recording.zoom_share_link(str((found or {}).get("share_url") or ""))
    if not link:
        return True
    version = max(time.time_ns(), key.version + 1)
    await discussion_turns.set_link(
        src.org, namespace, key.source_uri, key.revision, link, version=version
    )
    where = (namespace, key.source_uri, key.revision)
    with own_write_reads():
        read = await discussion_turns.turn_maps_many(src.org, [where], with_turns=False)
    if (tm := read.get(where)) is None or tm.recording_link != link:
        log.warning("knowledge_source_sync: the link of %s did not read back", key.source_uri)
        return False
    return True


__all__ = [
    "LINK_BLANK_BATCH",
    "LINK_FETCHES_PER_TURN",
    "SETTLE_S",
    "ZOOM_LISTING_DAYS",
    "NoTranscript",
    "ParticipantsState",
    "ParticipantsUnreadable",
    "Session",
    "TranscriptOffHost",
    "ZoomDiscussionSource",
    "ZoomRecording",
    "links_stored",
    "list_recordings",
    "listing_meta",
    "open_session",
    "participants_state",
    "turn",
]
