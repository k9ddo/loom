"""Calls to the extractor services that turn an original into an artifact. The
server parses no original itself: each format goes to the service
LOOM_DOCUMENT_EXTRACTORS_JSON routes it to, else LOOM_DOCUMENT_EXTRACTOR_URL,
and is extracted only if that service's capabilities declare it. There is no
in-process fallback: a format with no service that declares it raises
ExtractorUnavailable. Audio and video go only to a route of their own, a
transcriber whose capabilities declare what its transcripts hold (`media_route`),
and are streamed to it with their size.

What a service returns is untrusted: a call is bounded in time as a whole,
its response in size while it is read, and `parse_artifact` checks the
artifact before anything uses it. The wire contract is
docs/reference/extractor-contract.md.

Whether each service a checked format (DOCX, HTML, PDF) goes to detects hidden
text is kept in a snapshot a background loop refreshes, which health and
`ops.capabilities` read without I/O.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections.abc import AsyncIterable, AsyncIterator, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import httpx

from server.clients._http import new_client
from server.core.ch import set_query_tag
from server.core.document_formats import MEDIA_FORMATS, media_type_of, routed_format_of
from server.knowledge.domain import hidden_text
from server.knowledge.domain.extract import (
    KNOWN_FORMATS,
    SCHEMA_VERSION,
    Artifact,
    InvalidArtifact,
    format_of,
    parse_artifact,
    refuse_past_source,
)
from server.knowledge.domain.media import MediaCapabilities, media_capabilities_of
from server.observability import degradations
from server.settings import settings

logger = logging.getLogger("loom.knowledge.extractors")

# How long a service's declared formats are trusted before they are read again.
_CAPABILITIES_TTL_S = 60.0  # not a setting: a redeployed extractor is seen within it
_CAPABILITIES_MAX_BYTES = 64 * 1024  # not a setting: a declaration is a short list
_ERROR_MAX_BYTES = 64 * 1024  # not a setting: a refusal is a code and a short message
_CODE = re.compile(r"[a-z_]{1,40}")
_MESSAGE_CHARS = 500  # not a setting: the most of a refusal's message kept
# A service's own refusals that say it cannot take the format now, not that the
# source is bad: the source can be tried again.
_UNAVAILABLE_CODES = frozenset({"format_unavailable"})
# The 4xx answers that say nothing about the source: a refused credential (also a
# proxy's), a request timed out on the way.
_UNAVAILABLE_4XX = frozenset({401, 403, 407, 408})
# The wait a 429 asks for in Retry-After, in whole seconds, clamped to these bounds; the
# default when it names none (or an HTTP date, which is not read).
_BUSY_WAIT_S = 30.0  # not a setting: the wait when a 429 names none
_BUSY_MIN_S, _BUSY_MAX_S = 1, 300  # not a setting: bounds on a service's hint


class ExtractorUnavailable(Exception):
    """No extractor can take this source now: none is configured for its format,
    none declares it, or the service is unreachable, slow past the timeout,
    refuses the server's token, answers out of contract or fails. Retrying
    later may succeed. `url`: the service that did not take it, '' when none was asked."""

    failure_dependency: str | None = "extractor"  # a background pass holds on it

    def __init__(self, message: str = "", *, url: str = "") -> None:
        super().__init__(message)
        self.url = url


class ExtractorBusy(ExtractorUnavailable):
    """The service answered 429: every slot it has is taken (a transcriber runs one long
    job a slot). `retry_after_s` is the wait it asked for."""

    def __init__(self, message: str, retry_after_s: float, *, url: str = "") -> None:
        super().__init__(message, url=url)
        self.retry_after_s = retry_after_s


class SourceSizeMismatch(Exception):
    """A streamed source gave more or fewer bytes than the size it was sent with."""


class SourceReadFailed(Exception):
    """A streamed source raised while it was read (its download failed, say): the
    source's own failure, never the extractor's. Its message names the error's type."""


class FormatUnavailable(ExtractorUnavailable):
    """No configured extractor takes this format: none is routed for it, the one
    it is routed to does not declare it, or that one answers `format_unavailable`.
    A deployment's configuration, not an outage: a caller that retries only
    outages (an ingestion job) fails the source with `format_unavailable` instead.
    Still an ExtractorUnavailable, as adding an extractor makes it extractable."""

    failure_dependency = None  # the deployment's configuration: no outage to wait out


class ExtractionFailed(Exception):
    """This source cannot be extracted. `code` is the contract's (e.g.
    `format_mismatch`, `encoding`, `corrupt`, `too_large`, `timeout`,
    `resource_limit`, `unsupported_format`, `invalid_option`; a transcriber's
    `too_long`, `no_speech`), or `invalid_artifact` for a response that breaks
    the contract. `answered`: the service answered 200 and the body is what was
    refused (out of contract, or past the artifact bound), so the call was served."""

    def __init__(self, code: str, message: str, *, answered: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.answered = answered


@dataclass(frozen=True)
class Capabilities:
    name: str
    formats: frozenset[str]
    max_bytes: int
    # `hidden_text: true`: its DOCX, HTML and PDF artifacts say in
    # `attrs.hidden_checked` whether they checked the whole file for hidden text.
    hidden_text: bool = False
    # What each audio or video format it declares delivers; such a format is in `formats`.
    media: Mapping[str, MediaCapabilities] = field(default_factory=dict)


_declared: dict[str, tuple[float, Capabilities]] = {}


def endpoint_for(fmt: str, media_type: str = "") -> str:
    """The base URL of the service `fmt` goes to, or '' when none is set. A
    media type's route applies only to a source of that media type's format.
    Audio and video take only a route of their own, never
    LOOM_DOCUMENT_EXTRACTOR_URL: a document extractor transcribes nothing."""
    routes = settings.document_extractor_routes()
    media = media_type_of(media_type)
    by_media = routes.get(media) if routed_format_of(media) == fmt else None
    default = "" if fmt in MEDIA_FORMATS else settings.document_extractor_url
    return (routes.get(fmt) or by_media or default).rstrip("/")


def transcribes() -> bool:
    """Whether a route of the deployment can take audio or video: one of a media format,
    or of a media type of one. A read of the settings alone: with none, no audio or video
    job is queued (`ingest._queue_media` fails it `no_extractor`)."""
    return any(
        url and (key in MEDIA_FORMATS or routed_format_of(key) in MEDIA_FORMATS)
        for key, url in settings.document_extractor_routes().items()
    )


def _token(url: str) -> str:
    return settings.document_extractor_token_map().get(url) or settings.document_extractor_token


# The transport calls go through; None is the network. Tests set an in-process one.
transport: httpx.AsyncBaseTransport | None = None


def _client(url: str, timeout_s: float) -> httpx.AsyncClient:
    """A client for the service at `url`. `timeout_s` bounds each read too: a
    transcriber sends nothing until its whole job is done."""
    token = _token(url)
    return new_client(
        timeout=timeout_s,
        # Uncompressed: the size bounds count the bytes the server holds.
        headers={"Accept-Encoding": "identity"}
        | ({"Authorization": f"Bearer {token}"} if token else {}),
        transport=transport,
    )


def _uncompressed(response: httpx.Response, url: str) -> None:
    """A compressed answer (a compressing proxy in front of the service at `url`, say)
    is out of contract whatever its status: the service is unavailable, and no source
    is refused for it."""
    encoding = response.headers.get("content-encoding", "identity").strip().lower()
    if encoding not in ("", "identity"):
        raise ExtractorUnavailable(
            f"the extractor answered with {encoding[:20]!r} encoding", url=url
        )


class _TooLarge(Exception):
    pass


async def _read(response: httpx.Response, cap: int) -> bytes:
    out = bytearray()
    # Raw bytes: the bound counts what was received.
    async for chunk in response.aiter_raw():
        out += chunk
        if len(out) > cap:
            raise _TooLarge(f"the extractor's response is over {cap} bytes")
    return bytes(out)


def _capabilities(data: bytes) -> Capabilities:
    d = json.loads(data)
    version = d.get("contract_version") if isinstance(d, dict) else None
    if type(version) is not int or version != SCHEMA_VERSION:  # not `true`, not `1.0`
        raise ValueError(f"contract_version is not {SCHEMA_VERSION}")
    formats = d.get("formats")
    if not isinstance(formats, list):
        raise ValueError("formats is not a list")
    max_bytes = d.get("max_bytes")
    if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes < 1:
        raise ValueError("max_bytes is not a positive integer")
    extractor = d.get("extractor")
    name = extractor.get("name") if isinstance(extractor, dict) else None
    entries = [f for f in formats if isinstance(f, dict)]
    documents = [f["format"] for f in entries if f.get("format") in KNOWN_FORMATS]
    # A media format is declared only with every capability a call needs read.
    media = {
        f["format"]: caps
        for f in entries
        if f.get("format") in MEDIA_FORMATS and (caps := media_capabilities_of(f)) is not None
    }
    return Capabilities(
        name=name[:100] if isinstance(name, str) else "",
        formats=frozenset([*documents, *media]),
        max_bytes=max_bytes,
        hidden_text=d.get("hidden_text") is True,
        media=media,
    )


async def capabilities(url: str) -> Capabilities:
    """What the service at `url` declares, read at most once a minute."""
    hit = _declared.get(url)
    if hit is not None and hit[0] > time.monotonic():
        return hit[1]
    try:
        async with (
            asyncio.timeout(settings.document_extractor_timeout_s),
            _client(url, settings.document_extractor_timeout_s) as client,
            client.stream("GET", f"{url}/v1/capabilities") as r,
        ):
            _uncompressed(r, url)
            if r.status_code != 200:
                raise ExtractorUnavailable(
                    f"the extractor's capabilities answered {r.status_code}", url=url
                )
            caps = _capabilities(await _read(r, _CAPABILITIES_MAX_BYTES))
    except TimeoutError as e:
        raise ExtractorUnavailable(
            "the extractor's capabilities took past the timeout", url=url
        ) from e
    except httpx.HTTPError as e:
        raise ExtractorUnavailable(
            f"the extractor is unreachable: {type(e).__name__}", url=url
        ) from e
    # ValueError: also a body that is not JSON; RecursionError: one nested too deep.
    except (ValueError, RecursionError, _TooLarge) as e:
        raise ExtractorUnavailable(
            f"the extractor's capabilities are not the contract's: {type(e).__name__}", url=url
        ) from e
    _declared[url] = (time.monotonic() + _CAPABILITIES_TTL_S, caps)
    _unreadable.pop(url, None)  # read again (by an ingest, say): the listing counts it
    return caps


def _endpoints(fmt: str) -> list[str]:
    """Every service a source of `fmt` can go to: its format's own route alone
    when it has one, else the default URL (never for audio or video) and the
    route of each media type that names `fmt`."""
    routes = settings.document_extractor_routes()
    if fmt in routes:  # a format's own route hides its media types', as in endpoint_for
        return [routes[fmt].rstrip("/")]
    by_media = [url for key, url in routes.items() if routed_format_of(key) == fmt]
    return list(dict.fromkeys(u.rstrip("/") for u in [endpoint_for(fmt), *by_media] if u))


def _origin(url: str) -> str:
    """`scheme://host:port` of a URL: a URL setting is a secret, as its user
    info, path or query can carry a credential."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc.rpartition('@')[2]}"


# How long a listing of the formats, or a report, waits for the services' capabilities.
CAPABILITIES_READ_S = 5.0  # not a setting: a read that must not hold its caller
# Each service whose last read for a listing failed, until it is read again: a down
# service costs one wait a minute, not one per listing.
_unreadable: dict[str, float] = {}


async def _formats_within(url: str, timeout_s: float) -> frozenset[str] | None:
    """What the service at `url` declares, or None when it is not read within
    `timeout_s` (logged)."""
    try:
        async with asyncio.timeout(timeout_s):
            return (await capabilities(url)).formats
    except (ExtractorUnavailable, TimeoutError) as e:
        degradations.partial("knowledge", "extractor_formats_unread", e)
        logger.warning("document extractor %s: %s", _origin(url), str(e) or "timed out")
        return None


async def _declared_within(url: str, timeout_s: float) -> frozenset[str] | None:
    """`_formats_within` for a listing: None for a service not read, which is not
    read again for a minute (unless a capabilities read of it succeeds first)."""
    # A fresh read (an ingest's) wins over a mark a slower read left after it.
    hit = _declared.get(url)
    if hit is not None and hit[0] > time.monotonic():
        return hit[1].formats
    if _unreadable.get(url, 0.0) > time.monotonic():
        return None
    formats = await _formats_within(url, timeout_s)
    if formats is None:
        _unreadable[url] = time.monotonic() + _CAPABILITIES_TTL_S
    return formats


async def format_availability(
    formats: Sequence[str] = KNOWN_FORMATS, *, timeout_s: float = CAPABILITIES_READ_S
) -> dict[str, str | None]:
    """Each of `formats` (the known formats unless given): the URL of the first service
    it can go to that declares it (`_endpoints`: its own route, else the default service
    and the routes of the media types that name it; a media type's route serves uploads
    of that media type), '' when every such service was read and none does, or None when
    none declares it and one could not be read. The services are read at once, within
    `timeout_s`."""
    endpoints = {fmt: _endpoints(fmt) for fmt in formats}
    unique = sorted({url for urls in endpoints.values() for url in urls})
    read = await asyncio.gather(*(_declared_within(u, timeout_s) for u in unique))
    declared = dict(zip(unique, read, strict=True))
    out: dict[str, str | None] = {}
    for fmt, urls in endpoints.items():
        hit = next((u for u in urls if fmt in (declared[u] or frozenset())), "")
        out[fmt] = hit if hit or all(declared[u] is not None for u in urls) else None
    return out


async def available_formats(
    formats: Sequence[str] = KNOWN_FORMATS, *, timeout_s: float = CAPABILITIES_READ_S
) -> dict[str, str]:
    """Each of `formats` some service it can go to declares, with that service's URL."""
    availability = await format_availability(formats, timeout_s=timeout_s)
    return {fmt: url for fmt, url in availability.items() if url}


@dataclass(frozen=True)
class Service:
    """One configured extractor service, as a report names it."""

    # The setting that names it: LOOM_DOCUMENT_EXTRACTOR_URL, or a key of
    # LOOM_DOCUMENT_EXTRACTORS_JSON (`LOOM_DOCUMENT_EXTRACTORS_JSON["pdf"]`), the first
    # in that order when two name one URL.
    setting: str
    # Its base URL: a secret (it can carry a credential), never returned.
    url: str
    # The formats it declares; None when its capabilities could not be read.
    formats: frozenset[str] | None


def _setting_names() -> dict[str, str]:
    """Each configured service's base URL with the setting that names it (`Service`)."""
    named: dict[str, str] = {}
    if settings.document_extractor_url:
        named[settings.document_extractor_url.rstrip("/")] = "LOOM_DOCUMENT_EXTRACTOR_URL"
    for key, url in sorted(settings.document_extractor_routes().items()):
        named.setdefault(url.rstrip("/"), f"LOOM_DOCUMENT_EXTRACTORS_JSON[{json.dumps(key)}]")
    return named


async def configured_services(*, timeout_s: float) -> list[Service]:
    """Every configured service with what it declares, each read once and all at once, so
    the whole read takes at most `timeout_s` (a service slower than that reads as
    unread)."""

    async def read(url: str, setting: str) -> Service:
        return Service(setting, url, await _formats_within(url, timeout_s))

    return list(await asyncio.gather(*(read(u, s) for u, s in _setting_names().items())))


async def answers(services: Collection[str] = ()) -> dict[str, bool]:
    """Whether each of `services` (every configured service when none is named) answers
    its capabilities now, by its URL, each read past the minute's cache: the check that
    confirms an extractor outage before a background pass holds on it, asked of the
    services the failures came from, so one route down never makes another's failures an
    outage."""
    urls = sorted({u for u in services if u}) or list(_setting_names())

    async def answered(url: str) -> bool:
        _declared.pop(url, None)
        try:
            await capabilities(url)
        except ExtractorUnavailable:
            return False
        return True

    return dict(zip(urls, await asyncio.gather(*map(answered, urls)), strict=True))


@dataclass(frozen=True)
class HiddenTextRoute:
    """One configured service a checked format goes to, as health and
    `ops.capabilities` name it."""

    setting: str  # as `Service.setting`; never the URL
    # The checked formats a source can go to it as (`_endpoints`) that it declares; all
    # of them when its capabilities were not read.
    formats: tuple[str, ...]
    hidden_text: bool | None  # None: its capabilities were not read


# The last refresh's routes; None before the first one ends.
_hidden_routes: tuple[HiddenTextRoute, ...] | None = None


async def refresh_hidden_text_routes() -> None:
    """Read the capabilities of every service a checked format can go to, all at once
    within CAPABILITIES_READ_S, into the snapshot `hidden_text_routes` serves. Never
    raises: a service not read is kept with `hidden_text` None."""
    global _hidden_routes
    named = _setting_names()
    candidates: dict[str, list[str]] = {}
    for fmt in hidden_text.CHECKED_FORMATS:
        for url in _endpoints(fmt):
            candidates.setdefault(url, []).append(fmt)

    async def read(url: str, formats: list[str]) -> HiddenTextRoute | None:
        try:
            async with asyncio.timeout(CAPABILITIES_READ_S):
                caps = await capabilities(url)
        except (ExtractorUnavailable, TimeoutError):
            return HiddenTextRoute(named.get(url, ""), tuple(formats), None)
        declared = tuple(f for f in formats if f in caps.formats)
        return HiddenTextRoute(named.get(url, ""), declared, caps.hidden_text) if declared else None

    read_all = await asyncio.gather(*(read(u, f) for u, f in candidates.items()))
    _hidden_routes = tuple(r for r in read_all if r is not None)


def hidden_text_routes() -> tuple[HiddenTextRoute, ...] | None:
    """The snapshot's routes; None before the first refresh ends."""
    return _hidden_routes


def hidden_text_missing() -> tuple[str, ...] | None:
    """`<setting> (docx, pdf)` for each route whose service declares a checked format
    and not `hidden_text`; None before the first refresh ends."""
    if _hidden_routes is None:
        return None
    return tuple(
        f"{r.setting} ({', '.join(r.formats)})" for r in _hidden_routes if r.hidden_text is False
    )


async def capabilities_refresh_loop() -> None:
    """Refresh the hidden-text snapshot every _CAPABILITIES_TTL_S, for as long as the
    process serves."""
    set_query_tag("knowledge.extractor_capabilities")
    while True:
        try:
            await refresh_hidden_text_routes()
        except Exception as e:  # noqa: BLE001 — the snapshot must outlive one bad refresh
            logger.warning("extractor capabilities refresh failed: %s", type(e).__name__)
        await asyncio.sleep(_CAPABILITIES_TTL_S)


async def media_route(fmt: str, media_type: str = "") -> MediaCapabilities | None:
    """What the route an audio or video source of `fmt` (and `media_type`, routed as
    `extract` routes it) goes to declares for the format; None when no route is set
    or it does not declare the format. ExtractorUnavailable when its capabilities
    could not be read."""
    url = endpoint_for(fmt, media_type)
    if not url:
        return None
    return (await capabilities(url)).media.get(fmt)


def _retry_after(header: str | None) -> float:
    """The seconds a 429's Retry-After asks for (`_BUSY_WAIT_S` and its bounds)."""
    text = (header or "").strip()
    if not (text.isascii() and text.isdigit()):
        return _BUSY_WAIT_S
    # A longer run of digits is past the bound: it is not converted.
    seconds = int(text) if len(text) <= 9 else _BUSY_MAX_S
    return float(min(max(seconds, _BUSY_MIN_S), _BUSY_MAX_S))


async def _sized(chunks: AsyncIterable[bytes], size: int) -> AsyncIterator[bytes]:
    """`chunks` as they are sent; SourceSizeMismatch once they pass `size` bytes, or end
    short of it, so the service never reads a body its Content-Length misstated.
    SourceReadFailed when reading `chunks` raises, so the call's own handlers never
    read the source's failure (an HTTP error, a timeout) as the extractor's."""
    sent = 0
    stream = aiter(chunks)
    while True:
        try:
            chunk = await anext(stream, None)
        except Exception as e:  # any error of the caller's stream is the source's
            raise SourceReadFailed(f"the source raised {type(e).__name__}") from e
        if chunk is None:
            break
        sent += len(chunk)
        if sent > size:
            raise SourceSizeMismatch(f"the source gave more than its {size} bytes")
        yield chunk
    if sent != size:
        raise SourceSizeMismatch(f"the source gave {sent} of its {size} bytes")


def _refusal(status: int, data: bytes) -> ExtractionFailed | ExtractorUnavailable:
    try:
        err = json.loads(data)["error"]
        code, message = err["code"], err["message"]
    except (ValueError, RecursionError, KeyError, TypeError):
        code, message = "", ""
    if not isinstance(code, str) or not _CODE.fullmatch(code):
        code = "refused"
    if not isinstance(message, str):
        message = ""
    message = message[:_MESSAGE_CHARS] or f"the extractor answered {status}"
    if code in _UNAVAILABLE_CODES:
        return FormatUnavailable(message)
    return ExtractionFailed(code, message)


async def extract(
    data: bytes | AsyncIterable[bytes],
    *,
    size: int | None = None,
    name: str,
    media_type: str = "",
    declared_format: str = "",
    options: Mapping[str, str] | None = None,
    timeout_s: float | None = None,
) -> Artifact:
    """The artifact of one original, extracted by the service its format goes
    to and checked. `data` is the original's bytes, or a stream of them sent as
    it is read with its `size` as the Content-Length (SourceSizeMismatch when it
    gives more or fewer, SourceReadFailed when reading it raises). An audio or
    video source is sent only when `declared_format` names its format.
    `timeout_s` bounds the call in place of LOOM_DOCUMENT_EXTRACTOR_TIMEOUT_S.
    ExtractionFailed: the source cannot be extracted (refused by name here or by
    the service, or answered with an artifact out of contract).
    ExtractorUnavailable: no service could take it now; ExtractorBusy when it
    answered 429."""
    if isinstance(data, bytes):
        if size is not None and size != len(data):
            raise ValueError(f"size {size} is not the {len(data)} bytes given")
        size = len(data)
    elif size is None:
        raise ValueError("a stream is sent with its size")
    try:
        fmt = format_of(name, media_type, declared_format)
    except ValueError as e:
        raise ExtractionFailed("unsupported_format", str(e)) from e
    if fmt in MEDIA_FORMATS and fmt != declared_format:
        # A transcriber is sent a call only with the bound the caller declared it for.
        raise ExtractionFailed("unsupported_format", f"{fmt} is sent only as a declared format")
    url = endpoint_for(fmt, media_type)
    if not url:
        raise FormatUnavailable(f"no extractor is configured for {fmt}")
    caps = await capabilities(url)
    if fmt not in caps.formats:
        raise FormatUnavailable(f"the extractor for {fmt} does not declare it")
    if size > caps.max_bytes:
        raise ExtractionFailed("too_large", f"the source is over the extractor's {caps.max_bytes}")
    params = {**(options or {}), "format": fmt, "name": name}
    cap = settings.document_extractor_max_artifact_bytes
    timeout = timeout_s or settings.document_extractor_timeout_s
    try:
        async with (
            asyncio.timeout(timeout),
            _client(url, timeout) as client,
            client.stream(
                "POST",
                f"{url}/v1/extract",
                params=params,
                content=data if isinstance(data, bytes) else _sized(data, size),
                headers={
                    "Content-Type": "application/octet-stream",
                    "Content-Length": str(size),
                },
            ) as r,
        ):
            _uncompressed(r, url)
            if r.status_code == 429:  # before the unavailable 4xx: the wait is the answer
                wait = _retry_after(r.headers.get("retry-after"))
                raise ExtractorBusy(f"the extractor is busy; it asks for {wait:g} s", wait, url=url)
            # The status first: only an artifact is read up to the artifact bound, and a
            # proxy's long error page is not mistaken for one.
            if 400 <= r.status_code < 500 and r.status_code not in _UNAVAILABLE_4XX:
                try:
                    refusal = await _read(r, _ERROR_MAX_BYTES)
                except _TooLarge:
                    refusal = b""
                raise _refusal(r.status_code, refusal)
            if r.status_code != 200:  # a redirect, another 2xx, a refused token, a 5xx
                raise ExtractorUnavailable(f"the extractor answered {r.status_code}", url=url)
            body = await _read(r, cap)
    except TimeoutError as e:
        raise ExtractorUnavailable("the extraction took past the timeout", url=url) from e
    except httpx.HTTPError as e:
        raise ExtractorUnavailable(
            f"the extractor is unreachable: {type(e).__name__}", url=url
        ) from e
    except _TooLarge as e:  # the artifact, not the original: the service's own code for it
        raise ExtractionFailed("resource_limit", str(e), answered=True) from e
    try:
        # Off the event loop: decoding and checking up to the artifact bound takes a while.
        return await asyncio.to_thread(_checked, body, fmt, cap, size)
    except InvalidArtifact as e:
        raise ExtractionFailed("invalid_artifact", str(e), answered=True) from e


def _checked(body: bytes, fmt: str, cap: int, size: int) -> Artifact:
    """The artifact in `body`, read through the contract, its locators within a
    `size`-byte original."""
    artifact = parse_artifact(body, fmt=fmt, max_bytes=cap)
    refuse_past_source(artifact, size)
    return artifact
