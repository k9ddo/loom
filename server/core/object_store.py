"""Document originals in an S3-compatible bucket (`document_s3_bucket`).

The bucket client the knowledge store writes through and erasure deletes and
counts through.

Each write of an original is its own immutable object,
`<prefix>/<org>/<namespace>/<sha256>/<write id>`, and the catalog row in
`loom.document_blobs` names it in `location` (`s3://<bucket>/<key>`); a sweep
deleting one write's object never deletes another's. The org and namespace
segments are percent-encoded, so a `/` in a name cannot place an object under
another namespace's prefix.

Under the Postgres authority a context offload's bytes are an object too,
`<prefix>-offloads/<org>/<namespace>/<user_id>/<write id>`, beside the originals'
root (`offload_root`), named by its head's `location`
(server/memory/store/pg_context_offloads.py).

The bucket is written with the store's own SHA-256 check, so bytes that do not
hash to the given sha are refused by the store, not kept.

Under the Postgres authority the bucket also holds the parts of compiler-tier uploads
placed there, under a root of their own beside the originals' (`scip_root`), so the
originals' sweep, erasure and census never list them. Each upload job keeps its parts
under a prefix of its own, `<scip root><org>/<namespace>/<placement>/`, drawn when the
job is created and recorded with it, and each put is an object `<seq>-<put id>` there.

boto3 is synchronous: every call runs in a worker thread. Credentials come from
boto3's chain (environment, profile, instance role); none is a Loom setting.
"""

from __future__ import annotations

import asyncio
import base64
import contextvars
import functools
import importlib.util
import logging
import re
import threading
import time
import uuid
import weakref
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Collection, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import quote, unquote

from server.core import hosts, pg
from server.core.errors import BackendUnavailableError, ValidationError
from server.core.slots import acquire_slot, loop_semaphore
from server.settings import settings

log = logging.getLogger(__name__)

SCHEME = "s3://"
# The error codes a store answers for an object that is not there.
_MISSING = ("404", "NoSuchKey", "NotFound")
_SHA = re.compile(r"[0-9a-f]{64}")
# Bytes per read of a streamed download.
_STREAM_CHUNK = 1024 * 1024
# The longest key written, in ASCII (the names are percent-quoted), under S3's 1,024 bytes.
# The bucket sweep keeps the last key it read as its cursor, so a key also fits
# `pass_context.MAX_CURSOR`.
# not a setting: a lower one refuses uploads to namespaces it accepted, whose keys are longer
MAX_KEY = 512
# Keys per DeleteObjects request.
_DELETE_BATCH = 1000  # not a setting: the S3 API's limit


class ObjectStoreError(BackendUnavailableError):
    """The bucket refused or failed a request; the caller fails closed. The
    message names the operation and the store's error code, never the bucket
    or a key (the log line has them)."""


def _failed(what: str, where: str, e: Exception) -> ObjectStoreError:
    log.warning("object store: %s %s failed: %s", what, where, e)
    return ObjectStoreError(
        f"object store {what} failed ({_code(e) or type(e).__name__})", operation=what
    )


@dataclass(frozen=True)
class Location:
    bucket: str
    key: str

    def uri(self) -> str:
        return f"{SCHEME}{self.bucket}/{self.key}"

    @classmethod
    def parse(cls, uri: str) -> Location:
        if not uri.startswith(SCHEME) or "/" not in uri[len(SCHEME) :]:
            raise ValueError(f"not an object location: {uri!r}")
        bucket, key = uri[len(SCHEME) :].split("/", 1)
        return cls(bucket, key)


def roots() -> list[str]:
    """Every root this cell writes under, each ending in '/': the originals', the
    compiler-tier upload parts' and the context offloads'."""
    return [root_prefix(), scip_root(), offload_root()]


def root_prefix() -> str:
    return f"{settings.document_s3_prefix}/"


def namespace_prefix(org: str, namespace: str) -> str:
    """The key prefix every object of the namespace sits under, ending in '/'."""
    return f"{root_prefix()}{quote(org, safe='')}/{quote(namespace, safe='')}/"


def scope_of(key: str) -> tuple[str, str, str] | None:
    """The (org, namespace, sha256) of a key under `root_prefix()`, or None for
    a key that is not an original's."""
    root = root_prefix()
    if not key.startswith(root):
        return None
    parts = key[len(root) :].split("/")
    if len(parts) != 4 or not all(parts) or not _SHA.fullmatch(parts[2]):
        return None
    return unquote(parts[0]), unquote(parts[1]), parts[2]


def in_namespaces(key: str, org: str, namespaces: Collection[str]) -> bool:
    """Whether `key` is an original of `org` in one of `namespaces`. A key under a
    namespace's prefix may be another scope's after a prefix change: with the
    prefix moved up from `loom/originals` to `loom`, the old key
    `loom/originals/acme/docs/<sha>/<id>` sits under the prefix of org `originals`,
    namespace `acme`."""
    scope = scope_of(key)
    return scope is not None and scope[0] == org and scope[1] in namespaces


def offload_root() -> str:
    """The key prefix every context offload's object sits under: beside the originals'
    root, not under it, so the originals' sweep and erasure never list one."""
    return f"{settings.document_s3_prefix}-offloads/"


def offload_prefix(org: str, *scope: str) -> str:
    """The prefix of an org's offload objects, or of a namespace's and a user's in it
    (`scope`: the namespace, then the user), ending in '/'."""
    return offload_root() + "".join(f"{quote(part, safe='')}/" for part in (org, *scope))


def offload_scope_of(key: str) -> tuple[str, str, str, str] | None:
    """The (org, namespace, user_id, write id) of a key under `offload_root()`, or None
    for a key that is not an offload's."""
    root = offload_root()
    if not key.startswith(root):
        return None
    parts = key[len(root) :].split("/")
    if len(parts) != 4 or not all(parts) or len(parts[3]) != _WRITE_ID_LEN:
        return None
    return unquote(parts[0]), unquote(parts[1]), unquote(parts[2]), parts[3]


def offload_location(org: str, namespace: str, user_id: str, write_id: str) -> Location:
    """Where an offload's bytes go: `<offload root><org>/<namespace>/<user_id>/<write id>`.
    Refuses names whose key would pass MAX_KEY, the bucket walk's cursor."""
    key = f"{offload_prefix(org, namespace, user_id)}{write_id}"
    if len(key) > MAX_KEY:
        raise ValidationError(
            f"the org, namespace and user names are too long for an object key "
            f"({len(key)} > {MAX_KEY})"
        )
    return Location(settings.document_s3_bucket, key)


def original_prefix(org: str, namespace: str, sha: str) -> str:
    """The prefix holding every write of one original: `<namespace prefix><sha>/`."""
    return f"{namespace_prefix(org, namespace)}{sha}/"


_WRITE_ID_LEN = 32  # not a setting: the length of a uuid4 hex


def check_key_fits(org: str, namespace: str) -> None:
    """Refuse an org and namespace whose originals' keys would pass MAX_KEY: a key's
    sha and write id have fixed lengths, so the names alone decide."""
    length = len(original_prefix(org, namespace, "0" * 64)) + _WRITE_ID_LEN
    if length > MAX_KEY:
        raise ValidationError(
            f"the org and namespace names are too long for an object key ({length} > {MAX_KEY})"
        )


def new_location(org: str, namespace: str, sha: str) -> Location:
    check_key_fits(org, namespace)
    return Location(
        settings.document_s3_bucket, f"{original_prefix(org, namespace, sha)}{uuid.uuid4().hex}"
    )


# A compiler-tier upload's part below its namespace's prefix: `<placement>/<seq>-<put id>`.
_SCIP_PART = re.compile(r"[0-9a-f]{32}/\d+-[0-9a-f]{32}")
_S3_MAX_KEY = 1024  # not a setting: the S3 API's limit


def scip_root() -> str:
    """The root of the compiler-tier upload parts: beside `root_prefix()`, not under it."""
    return f"{settings.document_s3_prefix}-scip/"


def scip_bucket() -> str:
    """The bucket compiler-tier upload parts may be in, '' for none: only the Postgres
    authority keeps them there, and ClickHouse-only lists nothing under their root."""
    return settings.document_s3_bucket if pg.enabled() else ""


def scip_org_prefix(org: str) -> str:
    return f"{scip_root()}{quote(org, safe='')}/"


def scip_namespace_prefix(org: str, namespace: str) -> str:
    return f"{scip_org_prefix(org)}{quote(namespace, safe='')}/"


def new_scip_placement(org: str, namespace: str, max_seq: int) -> Location:
    """A new upload job's own prefix in the bucket, `<namespace prefix><placement>/`: the
    placement is drawn at random, so a job made again under the same id never shares the
    old job's objects. Refuses an org and namespace whose part keys, up to seq `max_seq`,
    would pass the S3 key limit: the rest of a key has a fixed length."""
    key = f"{scip_namespace_prefix(org, namespace)}{uuid.uuid4().hex}/"
    length = len(key) + len(f"{max_seq}-") + _WRITE_ID_LEN
    if length > _S3_MAX_KEY:
        raise ValidationError(
            f"the org and namespace names are too long for an object key ({length} > {_S3_MAX_KEY})"
        )
    return Location(settings.document_s3_bucket, key)


def scip_part_location(placement: Location, seq: int, put_id: uuid.UUID) -> Location:
    """Where one put of a part goes under its job's `placement`: a name of its own, so a
    re-upload never overwrites the object a job recorded, and a late put deletes only its
    own."""
    return Location(placement.bucket, f"{placement.key}{seq}-{put_id.hex}")


def is_scip_part(key: str) -> bool:
    """Whether `key` ends as a part's does, `<placement>/<seq>-<put id>`, under any root:
    a job's recorded placement may sit under a former prefix."""
    tail = key.rsplit("/", 2)[-2:]
    return len(tail) == 2 and _SCIP_PART.fullmatch("/".join(tail)) is not None


def in_scip_scope(key: str, org: str, namespaces: Collection[str] | None = None) -> bool:
    """Whether `key` is a compiler-tier upload part of `org` under `scip_root()`, in one of
    `namespaces` when they are given."""
    root = scip_root()
    if not key.startswith(root):
        return False
    parts = key[len(root) :].split("/", 2)
    if len(parts) != 3 or not all(parts) or not _SCIP_PART.fullmatch(parts[2]):
        return False
    return unquote(parts[0]) == org and (namespaces is None or unquote(parts[1]) in namespaces)


_CLIENT_LOCK = threading.Lock()
# Bucket calls run on threads of their own, so a stalled bucket holds these and
# not the threads every other `asyncio.to_thread` caller shares.
_THREADS = 16  # not a setting: a bound on blocked threads, not a throughput knob
_EXECUTOR = ThreadPoolExecutor(max_workers=_THREADS, thread_name_prefix="loom-object-store")
# The bucket threads are split into slots per event loop, so no class of call takes
# a thread another was promised; every slot is held until the threads it started are
# done (`Lease`).
# - Streams: a fixed share, so a burst of large downloads holds a bounded number of
#   connections and threads.
STREAM_SLOTS = 4  # not a setting: a share of the thread bound
_STREAMS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    weakref.WeakKeyDictionary()
)
# - Listings and deletes (erasure and its census, the sweep): a fixed share. Background
#   work waits for one rather than failing.
LISTING_SLOTS = 4  # not a setting: a share of the thread bound
_LISTINGS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    weakref.WeakKeyDictionary()
)
# - Whole-object transfers (an upload, a download up to its 4 MB buffer): the rest, so
#   a stalled bucket answers a burst of them 503 while erasure and the sweep still run.
_TRANSFER_SLOTS = _THREADS - STREAM_SLOTS - LISTING_SLOTS  # not a setting: the rest
_TRANSFERS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    weakref.WeakKeyDictionary()
)


@functools.lru_cache(maxsize=4)
def _client_for(endpoint: str, region: str, connect_s: float, read_s: float) -> Any:
    """A client for the endpoint, region and timeouts, cached. Each build makes its own
    session; the lock serialises building the session and the client, as botocore
    loads its data files and credential chain then and is not reliably safe to do
    so in two threads at once. The cache does not hold the lock, so two first
    calls may each build a client and one is kept."""
    import boto3

    config = _client_config(connect_s, read_s)
    with _CLIENT_LOCK:
        session = boto3.session.Session()
        return hosts.guard_boto_client(
            session.client(
                "s3", endpoint_url=endpoint or None, region_name=region or None, config=config
            )
        )


def _client_config(connect_s: float, read_s: float) -> Any:
    from botocore.config import Config

    return Config(
        connect_timeout=connect_s,
        read_timeout=read_s,
        retries={"max_attempts": 3, "mode": "standard"},
        max_pool_connections=_THREADS,  # one connection per bucket thread
        # Checksums only where a request needs one (`put` sends its SHA-256 itself):
        # boto3's default of one on every request is refused by some S3-compatible stores.
        # botocore takes these from 1.36.
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
    )


def _client() -> Any:
    return _client_for(
        settings.document_s3_endpoint_url,
        settings.document_s3_region,
        settings.document_s3_connect_timeout_s,
        settings.document_s3_read_timeout_s,
    )


class Lease:
    """A slot held for a block and for every bucket thread the block started: a
    cancelled caller cannot stop a thread, so its slot comes back only when the
    block has ended and each of its threads is done."""

    def __init__(self, slots: asyncio.Semaphore) -> None:
        self._slots = slots
        self._jobs = 0  # threads started under it and not yet done
        self._open = True  # its block has not ended
        self._released = False

    def hold(self, job: Future[Any]) -> None:
        loop = asyncio.get_running_loop()
        self._jobs += 1

        def done(_: Future[Any]) -> None:
            try:
                loop.call_soon_threadsafe(self._job_done)
            except RuntimeError:  # a thread that outlived a shut-down server's loop
                pass

        job.add_done_callback(done)

    def _job_done(self) -> None:
        self._jobs -= 1
        self._release_when_idle()

    def close(self) -> None:
        self._open = False
        self._release_when_idle()

    def _release_when_idle(self) -> None:
        if not self._open and self._jobs == 0 and not self._released:
            self._released = True
            self._slots.release()


def _submit[T](fn: Callable[[], T], lease: Lease) -> Future[T]:
    # The caller's context, as asyncio.to_thread passes it: botocore runs the egress check here.
    job = _EXECUTOR.submit(contextvars.copy_context().run, fn)
    lease.hold(job)
    return job


async def _thread[T](fn: Callable[[], T], lease: Lease) -> T:
    return await asyncio.wrap_future(_submit(fn, lease))


async def _s3(method: str, *, lease: Lease, **kwargs: Any) -> Any:
    """One S3 call on a bucket thread; the client is built there too, since its
    first build imports boto3 and walks the credential chain."""
    return await _thread(lambda: getattr(_client(), method)(**kwargs), lease)


def _store_errors() -> tuple[type[Exception], ...]:
    """What a boto3 call raises for a refused or failed request (botocore comes
    with boto3, which `_client` has imported by then)."""
    from botocore.exceptions import BotoCoreError, ClientError

    return (BotoCoreError, ClientError)


def _code(e: Exception) -> str:
    response = getattr(e, "response", None) or {}
    return str(response.get("Error", {}).get("Code", ""))


async def put(loc: Location, data: bytes, sha: str, lease: Lease) -> None:
    """Write `data` at `loc`, checked by the store against `sha`, under `lease`:
    the transfer slot (`transfer`) the caller holds around this object's write."""
    checksum = base64.b64encode(bytes.fromhex(sha)).decode()
    try:
        await _s3(
            "put_object",
            lease=lease,
            Bucket=loc.bucket,
            Key=loc.key,
            Body=data,
            ChecksumSHA256=checksum,
        )
    except _store_errors() as e:
        raise _failed("write", loc.uri(), e) from e


async def put_by(loc: Location, data: bytes, sha: str, lease: Lease, landed_by: float) -> bool:
    """`put` for a write that must land by `landed_by` (`time.monotonic()`). One that ends
    later deletes its object again: a written one answers False, and a failed one, which
    may have left its object, raises its error. A bucket thread cannot be stopped, so the
    write runs in a shielded task: a caller cancelled while it runs still has its object
    deleted when it ends late."""
    task = asyncio.ensure_future(_put_by(loc, data, sha, lease, landed_by))
    task.add_done_callback(_settled)
    return await asyncio.shield(task)


async def _put_by(loc: Location, data: bytes, sha: str, lease: Lease, landed_by: float) -> bool:
    try:
        await put(loc, data, sha, lease)
    except Exception:
        if time.monotonic() > landed_by:
            await _withdraw(loc)
        raise
    if time.monotonic() <= landed_by:
        return True
    await _withdraw(loc)
    return False


async def _withdraw(loc: Location) -> None:
    try:
        await delete(loc.bucket, [loc.key])
    except Exception:
        log.error("object store: a write that ended past its bound left %s", loc.uri())
        raise


def _settled(task: asyncio.Future[Any]) -> None:
    """Read a shielded write's outcome, so one its cancelled caller never awaits is not
    reported as lost: `put` and `_withdraw` logged any failure."""
    if not task.cancelled():
        task.exception()


def require_client() -> None:
    """Refuse to serve with a bucket configured and no boto3 installed, or one too
    old for the client's options: a write would fail only when it reached the
    bucket. Checked at server startup, not on every settings load, so the CLI alone
    runs without the `aws` extra."""
    if not settings.document_s3_bucket:
        return
    if importlib.util.find_spec("boto3") is None:
        raise RuntimeError("LOOM_DOCUMENT_S3_BUCKET needs boto3 (the `aws` extra)")
    try:
        _client_config(settings.document_s3_connect_timeout_s, settings.document_s3_read_timeout_s)
    except TypeError as e:  # an option this botocore does not know
        raise RuntimeError("LOOM_DOCUMENT_S3_BUCKET needs boto3 1.36 or later") from e


@asynccontextmanager
async def transfer() -> AsyncIterator[Lease]:
    """One of the loop's transfer slots, held for the block and for the bucket
    threads started under it, or 503 OVERLOADED after `ch_pool_wait_ms`."""
    lease = Lease(
        await _acquire_or_overload(_TRANSFERS, _TRANSFER_SLOTS, "document bucket transfer")
    )
    try:
        yield lease
    finally:
        lease.close()


async def _acquire_or_overload(
    registry: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore],
    size: int,
    what: str,
) -> asyncio.Semaphore:
    """One of the loop's slots in `registry`, held until the caller releases it."""
    slots = loop_semaphore(registry, size)
    await acquire_slot(slots, what)
    return slots


async def _listing_or_delete(method: str, **kwargs: Any) -> Any:
    """One S3 call under one of the loop's listing and delete slots, waited for."""
    async with _listing_slot() as lease:
        return await _s3(method, lease=lease, **kwargs)


@asynccontextmanager
async def _listing_slot() -> AsyncIterator[Lease]:
    """One of the loop's listing and delete slots, waited for."""
    slots = loop_semaphore(_LISTINGS, LISTING_SLOTS)
    await slots.acquire()
    lease = Lease(slots)
    try:
        yield lease
    finally:
        lease.close()


async def read(loc: Location) -> bytes | None:
    """The object's bytes, or None when it is gone, under one of the loop's
    transfer slots: a stalled bucket answers a burst of downloads 503 OVERLOADED after
    `ch_pool_wait_ms`, as ClickHouse's own reads do, rather than queueing them
    on the bucket threads."""

    def fetch() -> bytes:
        # One thread from request to close: a cancelled caller leaves no second
        # thread closing a body the first is still reading.
        body = _client().get_object(Bucket=loc.bucket, Key=loc.key)["Body"]
        try:
            return bytes(body.read())
        finally:
            body.close()  # a failed read still gives its connection back

    async with transfer() as lease:
        try:
            return await _thread(fetch, lease)
        except _store_errors() as e:
            if _code(e) in _MISSING:
                return None
            raise _failed("read", loc.uri(), e) from e


async def stream(loc: Location) -> AsyncGenerator[bytes, None]:
    """The object's bytes as chunks, under one of the stream slots; none when it
    is gone. A store that fails partway raises, as a failed read does."""
    lease = Lease(await _acquire_or_overload(_STREAMS, STREAM_SLOTS, "document bucket stream"))
    job: Future[Any] = _submit(
        lambda: _client().get_object(Bucket=loc.bucket, Key=loc.key)["Body"], lease
    )
    body: Any = None
    try:
        try:
            body = await asyncio.wrap_future(job)
        except _store_errors() as e:
            if _code(e) in _MISSING:
                return
            raise _failed("read", loc.uri(), e) from e
        try:
            while True:
                job = _submit(lambda: body.read(_STREAM_CHUNK), lease)
                chunk = await asyncio.wrap_future(job)
                if not chunk:
                    break
                yield bytes(chunk)
        except _store_errors() as e:
            raise _failed("read", loc.uri(), e) from e
    finally:
        # Shielded: a server cancels a gone client's response more than once, and a
        # second cancel must stop only this wait, never the close or the release.
        cleanup = asyncio.ensure_future(_close_after(job, body, lease))
        cleanup.add_done_callback(_retrieve)
        await asyncio.shield(cleanup)


def _retrieve(task: asyncio.Future[Any]) -> None:
    if not task.cancelled() and (e := task.exception()) is not None:
        log.warning("object store: closing a stream failed: %s", e)


async def _close_after(job: Future[Any], body: Any, lease: Lease) -> None:
    """Close the stream's body (None while `job` is its request) once `job`,
    the stream's last call, is done, then give the slot back: a consumer that
    stopped mid-call waits for it rather than closing the body under it, and a
    request it left running still gives its connection back."""
    try:
        if not job.done():
            waited = asyncio.wrap_future(job)
            await asyncio.wait({waited})
            if not waited.cancelled():
                waited.exception()  # read, so a failure no consumer awaits is not logged as lost
        if body is None:
            if job.cancelled() or job.exception() is not None:
                return
            body = job.result()
        await _thread(body.close, lease)
    finally:
        lease.close()


@dataclass(frozen=True)
class Listed:
    key: str
    modified: datetime  # UTC, as the store reports it


@dataclass(frozen=True)
class Page:
    objects: list[Listed]
    more: bool  # more keys follow
    at: datetime  # the store's clock when it answered (its `Date` header): see `_store_time`


async def list_page(
    bucket: str, prefix: str, *, start_after: str = "", max_keys: int = 1000
) -> Page:
    """Up to `max_keys` objects under `prefix` after the key `start_after`, in
    key order, whether more follow, and the store's time: object ages are read
    against the clock that stamped them, not this host's."""
    args: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": max_keys}
    if start_after:
        args["StartAfter"] = start_after
    try:
        page = await _listing_or_delete("list_objects_v2", **args)
    except _store_errors() as e:
        raise _failed("list", f"s3://{bucket}/{prefix}", e) from e
    listed = [Listed(str(o["Key"]), o["LastModified"]) for o in page.get("Contents", [])]
    return Page(listed, bool(page.get("IsTruncated")), _store_time(page))


# A store that sends no `Date`: this host's clock, less the most two clocks can
# differ while S3 signatures still pass (SigV4 refuses past 15 minutes), so an
# object can only look younger than it is.
_SIGNATURE_SKEW_S = 900  # not a setting: the signature protocol's own bound


def _store_time(response: dict[str, Any]) -> datetime:
    date = response.get("ResponseMetadata", {}).get("HTTPHeaders", {}).get("date", "")
    try:
        return parsedate_to_datetime(date).astimezone(UTC)
    except (TypeError, ValueError):
        return datetime.now(UTC) - timedelta(seconds=_SIGNATURE_SKEW_S)


async def _pages(bucket: str, prefix: str) -> AsyncGenerator[list[str], None]:
    """The keys under `prefix`, a listing page at a time. A page's keys may be
    deleted before the next is read: the listing resumes after the last key."""
    after = ""
    while True:
        listing = await list_page(bucket, prefix, start_after=after)
        if listing.objects:
            yield [o.key for o in listing.objects]
        if not listing.more or not listing.objects:
            return
        after = listing.objects[-1].key


async def sub_prefixes(bucket: str, prefix: str) -> AsyncGenerator[list[str], None]:
    """The prefixes one level below `prefix` (up to the next '/'), a listing page at a
    time: one entry for each, however many objects it holds."""
    token = ""
    while True:
        args: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix, "Delimiter": "/"}
        if token:
            args["ContinuationToken"] = token
        try:
            page = await _listing_or_delete("list_objects_v2", **args)
        except _store_errors() as e:
            raise _failed("list", f"s3://{bucket}/{prefix}", e) from e
        found = [str(p["Prefix"]) for p in page.get("CommonPrefixes", [])]
        if found:
            yield found
        token = str(page.get("NextContinuationToken") or "")
        if not page.get("IsTruncated") or not token:
            return


async def keys_under(bucket: str, prefix: str) -> list[str]:
    """Every key under `prefix`: for a prefix known to hold few."""
    return [k async for keys in _pages(bucket, prefix) for k in keys]


# The permission each read of `bucket_rules` needs, named when the store refuses it.
_VERSIONING = "s3:GetBucketVersioning"
_LIFECYCLE = "s3:GetLifecycleConfiguration"
_REPLICATION = "s3:GetReplicationConfiguration"
# The code of an S3-compatible store that does not implement a bucket-rules read: one
# without versioning keeps no noncurrent version, one without lifecycle rules or
# replication has none.
_UNSUPPORTED = "NotImplemented"
# The codes of a read the store, or a gateway or policy in front of it, refused: the read
# may hold a rule, so the caller is told which permission it needs.
_REFUSED = frozenset({"AccessDenied", "MethodNotAllowed"})


@dataclass(frozen=True, slots=True)
class ReplicaRule:
    """A bucket an Enabled replication rule copies the document prefix into: whether
    every such rule replicates delete markers (without them the replica keeps a deleted
    object as its current version), and the fewest days after which its lifecycle
    expires every noncurrent version under the prefix (`covering_days`; None when no
    rule does, or when its lifecycle was not read, `readable` False)."""

    destination: str
    delete_markers: bool
    days: int | None
    readable: bool


@dataclass(frozen=True, slots=True)
class BucketRules:
    """What a bucket does with a deleted object: whether it keeps it as a noncurrent
    version (`versioned`, suspended versioning included), the fewest days after which
    an Enabled rule expires every noncurrent version under the prefix (`days`, None when
    no rule does), and the buckets it replicates the prefix into (`replicas`). `error` is
    the store's code, or the error's type, of the first read that failed, and `refused`
    the permission it needs when it was refused (`_REFUSED`); both '' when every read
    answered."""

    versioned: bool
    days: int | None
    replicas: tuple[ReplicaRule, ...] = ()
    error: str = ""
    refused: str = ""


def bound_hours(days: int) -> int:
    """The longest, in hours, an object deleted at any moment stays as a noncurrent
    version under a rule of `days`: the store counts the days from the deletion, rounds
    up to the next midnight UTC and removes expired versions asynchronously, a day
    allowed for each of the last two."""
    return (days + 2) * 24


def covering_days(lifecycle: Mapping[str, Any], prefix: str) -> int | None:
    """The fewest NoncurrentDays of an Enabled rule that expires every noncurrent version
    under `prefix`: NoncurrentDays of 1 or more and no NewerNoncurrentVersions (which keeps
    versions with no bound), and a filter that is empty, a Prefix, or an And holding only
    a Prefix (a tag or size filter covers some objects only), whose prefix `prefix` starts
    with. A rule's top-level Prefix counts as a filter's."""
    found: int | None = None
    for rule in lifecycle.get("Rules") or []:
        if not isinstance(rule, Mapping) or rule.get("Status") != "Enabled":
            continue
        expiry = rule.get("NoncurrentVersionExpiration") or {}
        days = expiry.get("NoncurrentDays")
        if not isinstance(days, int) or isinstance(days, bool) or days < 1:
            continue
        if "NewerNoncurrentVersions" in expiry:
            continue
        scope = _rule_scope(rule)
        if scope is None or not prefix.startswith(scope):
            continue
        found = days if found is None else min(found, days)
    return found


def _rule_scope(rule: Mapping[str, Any]) -> str | None:
    """The prefix under which a lifecycle rule covers every object; None for a filter that
    covers some objects only."""
    if "Filter" not in rule:
        return str(rule.get("Prefix") or "")
    given = rule.get("Filter") or {}
    if "And" in given and set(given) == {"And"}:
        given = given.get("And") or {}
    if set(given) <= {"Prefix"}:
        return str(given.get("Prefix") or "")
    return None


def bucket_rules(bucket: str, prefix: str, *, replicas: bool = True) -> BucketRules:
    """Read the bucket's versioning and, for a versioned bucket, its lifecycle rules
    (NoSuchLifecycleConfiguration: none) and, once one covers `prefix` and `replicas` is
    set, its replication rules (ReplicationConfigurationNotFoundError: none) and each
    destination's lifecycle, with the document store's client. A bucket no rule covers
    keeps erased originals whatever its replicas do, so its replication is not read. A
    store that does not implement versioning (`_UNSUPPORTED`) reads as not versioned, and
    one that does not implement lifecycle rules or replication as having none. Never
    raises for a failed read: it sets `error`, and `refused` when the read was refused, and
    the caller grades it; a destination's failed read sets its `readable` False."""
    client = _client()
    errors = _store_errors()

    def failed(
        e: Exception, permission: str, *, versioned: bool = True, days: int | None = None
    ) -> BucketRules:
        code = _code(e)
        refused = permission if code in _REFUSED else ""
        return BucketRules(versioned, days, error=code or type(e).__name__, refused=refused)

    def replica(destination: str, delete_markers: bool) -> ReplicaRule:
        try:
            lifecycle = client.get_bucket_lifecycle_configuration(Bucket=destination)
        except errors as e:
            readable = _code(e) == "NoSuchLifecycleConfiguration"
            return ReplicaRule(destination, delete_markers, None, readable)
        return ReplicaRule(destination, delete_markers, covering_days(lifecycle, prefix), True)

    try:
        status = str(client.get_bucket_versioning(Bucket=bucket).get("Status") or "")
    except errors as e:
        if _code(e) != _UNSUPPORTED:
            return failed(e, _VERSIONING, versioned=False)
        status = ""
    if status not in ("Enabled", "Suspended"):
        return BucketRules(False, None)
    try:
        days = covering_days(client.get_bucket_lifecycle_configuration(Bucket=bucket), prefix)
    except errors as e:
        if _code(e) not in ("NoSuchLifecycleConfiguration", _UNSUPPORTED):
            return failed(e, _LIFECYCLE)
        days = None
    if days is None or not replicas:
        return BucketRules(True, days)
    try:
        replication = client.get_bucket_replication(Bucket=bucket)
    except errors as e:
        if _code(e) in ("ReplicationConfigurationNotFoundError", _UNSUPPORTED):
            return BucketRules(True, days)
        return failed(e, _REPLICATION, days=days)
    destinations = _destinations(replication.get("ReplicationConfiguration") or {}, prefix)
    return BucketRules(True, days, tuple(replica(d, m) for d, m in destinations.items()))


async def bucket_rules_async(bucket: str, prefix: str) -> BucketRules:
    """`bucket_rules` of the bucket itself, its replicas left unread, on a bucket thread
    under one of the loop's listing slots, as the erasure census's other reads are."""
    async with _listing_slot() as lease:
        return await _thread(lambda: bucket_rules(bucket, prefix, replicas=False), lease)


async def noncurrent_left(bucket: str, prefix: str, owned: Callable[[str], bool]) -> int:
    """The noncurrent versions (IsLatest false) of `owned` keys on the first version
    listing page (1,000 entries) under `prefix` that holds any: "at least" that many, as
    the census counts current keys. Held keys, or after a prefix change another scope's,
    can fill the pages before them. A delete marker holds no bytes and is not counted. A
    refused listing raises ObjectStoreError."""
    markers: dict[str, str] = {}
    while True:
        try:
            page = await _listing_or_delete(
                "list_object_versions", Bucket=bucket, Prefix=prefix, MaxKeys=1000, **markers
            )
        except _store_errors() as e:
            raise _failed("list versions", f"s3://{bucket}/{prefix}", e) from e
        found = sum(
            1
            for v in page.get("Versions", [])
            if not v.get("IsLatest") and owned(str(v.get("Key") or ""))
        )
        if found or not page.get("IsTruncated") or not page.get("NextKeyMarker"):
            return found
        markers = {"KeyMarker": page["NextKeyMarker"]}
        if page.get("NextVersionIdMarker"):
            markers["VersionIdMarker"] = page["NextVersionIdMarker"]


def _destinations(replication: Mapping[str, Any], prefix: str) -> dict[str, bool]:
    """Each bucket (its ARN's last part) an Enabled replication rule copies objects under
    `prefix` into, and whether every such rule into it replicates delete markers. A rule
    whose filter has no prefix (a tag filter) may copy any object, so it counts."""
    found: dict[str, bool] = {}
    for rule in replication.get("Rules") or []:
        if not isinstance(rule, Mapping) or rule.get("Status") != "Enabled":
            continue
        given = rule.get("Filter") if "Filter" in rule else {"Prefix": rule.get("Prefix")}
        given = given or {}
        scope = str((given.get("And") or given).get("Prefix") or "")
        if not (prefix.startswith(scope) or scope.startswith(prefix)):
            continue  # it copies objects outside the prefix only
        destination = str((rule.get("Destination") or {}).get("Bucket") or "").rpartition(":")[2]
        markers = (rule.get("DeleteMarkerReplication") or {}).get("Status") == "Enabled"
        found[destination] = found.get(destination, True) and markers
    return found


async def count_under(bucket: str, prefix: str) -> int:
    """How many objects are under `prefix`."""
    return sum([len(keys) async for keys in _pages(bucket, prefix)])


async def delete(bucket: str, keys: list[str]) -> None:
    """Delete `keys`; a key already gone is not an error, any other refusal is."""
    for i in range(0, len(keys), _DELETE_BATCH):
        batch = keys[i : i + _DELETE_BATCH]
        try:
            response = await _listing_or_delete(
                "delete_objects",
                Bucket=bucket,
                Delete={"Objects": [{"Key": k} for k in batch], "Quiet": True},
            )
        except _store_errors() as e:
            raise _failed("delete", f"s3://{bucket}", e) from e
        errors = [x for x in response.get("Errors", []) if x.get("Code") != "NoSuchKey"]
        if errors:
            log.warning(
                "object store: s3://%s kept %d object(s): %s", bucket, len(errors), errors[0]
            )
            raise ObjectStoreError(
                f"object store delete kept {len(errors)} object(s) ({errors[0].get('Code', '')})",
                operation="delete",
            )


async def delete_locations(locations: Collection[str]) -> None:
    """The objects among `locations` (`s3://<bucket>/<key>`), by bucket; any other location
    is not an object and is passed over."""
    keys: dict[str, list[str]] = {}
    for location in locations:
        if location.startswith(SCHEME):
            loc = Location.parse(location)
            keys.setdefault(loc.bucket, []).append(loc.key)
    for bucket, batch in keys.items():
        await delete(bucket, batch)


async def delete_under(bucket: str, prefixes: list[str], owned: Callable[[str], bool]) -> None:
    """Delete every object under each prefix that `owned` accepts, a batch of keys
    at a time."""
    held: list[str] = []
    for prefix in prefixes:
        async for keys in _pages(bucket, prefix):
            held.extend(k for k in keys if owned(k))
            while len(held) >= _DELETE_BATCH:
                await delete(bucket, held[:_DELETE_BATCH])
                held = held[_DELETE_BATCH:]
    await delete(bucket, held)
