"""Payloads one indexed commit fixes (a diagram, a scope bundle or its count, a rename
plan, the paths changed since a base commit), cached at two levels: the caller's own
process cache, then `loom.code_commit_cache`, which every replica reads. The key and the
commit fix the answer, so an entry is never stale; only space bounds it. For an entry
another Loom instance indexes the key holds the shipment it applied last too.

Each kind's process cache is the caller's module-level `TtlCache` named
`code.commit.<kind>` (listed in `CACHE_NAMES`), conventionally 900 s, 256 entries and
32 MiB weighed by length."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from collections.abc import Awaitable, Callable, Mapping
from functools import partial
from typing import Any

from server.code.store.index import CodeRepo
from server.core.background import TaskSet
from server.core.ttl_cache import TtlCache
from server.observability import degradations
from server.settings import settings

logger = logging.getLogger(__name__)

_KIND = re.compile(r"[a-z][a-z0-9_]{0,31}")
_COMMIT = re.compile(r"[0-9a-f]{40}")
# (org, namespace, key, commit): one entry of one kind
type _Entry = tuple[str, str, str, str]
# What a fill answers: the payload's canonical JSON, the degradation notes its build took
# (none for a payload read from the table), and whether it was built.
type _Filled = tuple[str, list[degradations.Entry], bool]
# The fill (a table read, then a build on a miss) of each entry in flight in this process
_RUNNING: dict[_Entry, asyncio.Task[_Filled]] = {}
# The table writes of built payloads, which their callers do not wait for
_TASKS = TaskSet()
# One JSON text for a value whatever order its mappings were built in. Unescaped, it can
# hold a lone surrogate (a label read from JSON), so it is hashed and measured with
# `surrogatepass`; the store refuses such a row, which costs one rebuild.
_CANONICAL: dict[str, Any] = {"sort_keys": True, "separators": (",", ":"), "ensure_ascii": False}


def canonical_json(value: Any) -> str:
    """`value` as its canonical JSON, a value JSON cannot encode written as its `str()`."""
    return json.dumps(value, default=str, **_CANONICAL)


class CommitCache:
    """One kind of per-commit payload. Every entry is keyed by (org, namespace), so one
    namespace's entry never serves another."""

    def __init__(
        self, kind: str, *, version: int, l1: TtlCache[tuple[str, str, str, str], str]
    ) -> None:
        if not _KIND.fullmatch(kind):
            raise ValueError(f"commit cache kind {kind!r} is not [a-z][a-z0-9_]{{0,31}}")
        if version < 1:
            raise ValueError(f"commit cache {kind}: version {version} is below 1")
        if l1.name != f"code.commit.{kind}":
            raise ValueError(f"commit cache {kind}: its process cache is named {l1.name!r}")
        self.kind = kind
        self.version = version
        self._l1 = l1

    def key(self, parts: Mapping[str, Any]) -> str:
        """`commit:<kind>:v<version>:<digest of parts>`; a new version is a new key. A part
        JSON cannot encode raises `TypeError`: the `str()` of a set follows the process's
        hash seed, so each replica would key it differently."""
        text = json.dumps(parts, **_CANONICAL)
        digest = hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()[:32]
        return f"commit:{self.kind}:v{self.version}:{digest}"

    async def _entry(self, org: str, ns: str, parts: Mapping[str, Any], commit: str) -> _Entry:
        """The entry of `parts` at `commit`. For an entry another Loom instance indexes the
        key also holds the shipment the call's read before names as applied last: a
        complete snapshot of the commit the index is at rewrites rows and leaves the
        commit where it was."""
        from server.code.app import shipments

        if shipments.external(org, ns):
            rnd = await shipments.begin(CodeRepo(), org, [ns])
            if rnd is not None:
                parts = {**parts, "shipment": rnd.watch(ns).applied}
        return (org, ns, self.key(parts), commit)

    async def get(
        self, org: str, ns: str, parts: Mapping[str, Any], *, commit: str
    ) -> dict[str, Any] | None:
        """The payload stored for `parts` at `commit` (a full sha), a fresh object on every
        call; None on a miss, a failed read or a malformed commit."""
        entry = await self._entry(org, ns, parts, commit)
        if (text := self._l1.get(entry)) is None:
            text = await self._read(entry)
        return None if text is None else _payload(text)

    async def _read(self, entry: _Entry) -> str | None:
        """The table's text for `entry`, put in the process cache; None on a miss, a failed
        read, a row that is no JSON object or a malformed commit."""
        org, ns, key, commit = entry
        if not _COMMIT.fullmatch(commit):
            return None
        try:
            text = await CodeRepo().commit_cache_row(org, ns, key, commit=commit)
        except Exception as e:  # noqa: BLE001 — a cache read never fails the build it saves
            logger.debug("commit cache %s: read failed: %s", self.kind, e)
            return None
        if text is None or _payload(text) is None:
            return None
        self._l1.put(entry, text)
        return text

    async def put(
        self, org: str, ns: str, parts: Mapping[str, Any], *, commit: str, payload: dict[str, Any]
    ) -> None:
        """Store `payload` for `parts` at `commit` in both levels; a payload over
        `code_search_memo_max_payload_bytes` stays in the process cache only."""
        entry = await self._entry(org, ns, parts, commit)
        text = canonical_json(payload)
        if self._keep(entry, text):
            await self._write(entry, text)

    def _keep(self, entry: _Entry, text: str) -> bool:
        """Put `text` in the process cache; True when the table takes it too. A malformed
        commit is kept nowhere, a payload over the cap in the process cache only."""
        if not _COMMIT.fullmatch(entry[3]):
            return False
        self._l1.put(entry, text)
        cap = settings.code_search_memo_max_payload_bytes
        if cap and (size := len(text.encode("utf-8", "surrogatepass"))) > cap:
            logger.debug("commit cache %s: %d bytes kept in process only", self.kind, size)
            return False
        return True

    async def _write(self, entry: _Entry, text: str) -> None:
        org, ns, key, commit = entry
        try:
            await CodeRepo().insert_commit_cache_row(
                org, ns, key, commit=commit, kind=self.kind, payload=text
            )
        except Exception as e:  # noqa: BLE001 — a lost cache row costs one rebuild
            logger.debug("commit cache %s: write failed: %s", self.kind, e)

    async def get_or_build(
        self,
        org: str,
        ns: str,
        parts: Mapping[str, Any],
        *,
        commit: str,
        build: Callable[[], Awaitable[dict[str, Any]]],
    ) -> tuple[dict[str, Any], bool]:
        """(payload, built): the stored payload, else `build()`'s, as a fresh object parsed
        from its canonical JSON on either path, so a built answer has the shape a stored
        one has, and whether this call waited on a build. Past the process cache,
        concurrent calls for one entry in this process share one fill: one table read and,
        on a miss, one build, which a caller's cancellation does not stop. A failed build
        raises in each of them, and the next call builds again. The build is stored only
        when it noted no degradation and called no `degradations.unkeepable()` (as a build
        whose graph stamp moved does), each caller's response lists its notes, and its
        table write runs in the background."""
        entry = await self._entry(org, ns, parts, commit)
        built = False
        if (text := self._l1.get(entry)) is None:
            text, built = await self._join(entry, build)
        payload: dict[str, Any] = json.loads(text)
        return payload, built

    async def _join(
        self, entry: _Entry, build: Callable[[], Awaitable[dict[str, Any]]]
    ) -> tuple[str, bool]:
        """The text of the entry's fill in flight, else of one this call starts, and
        whether the fill built it. The fill is registered before the first await, so a
        concurrent call joins it instead of starting a fill of its own."""
        if (task := _RUNNING.get(entry)) is None:
            task = asyncio.create_task(self._fill(entry, build), name=f"code.commit.{self.kind}")
            _RUNNING[entry] = task
            task.add_done_callback(partial(_finished, entry))
        text, noted, built = await asyncio.shield(task)
        degradations.restore(noted)
        return text, built

    async def _fill(self, entry: _Entry, build: Callable[[], Awaitable[dict[str, Any]]]) -> _Filled:
        if (text := await self._read(entry)) is not None:
            return text, [], False
        with degradations.scoped() as noted:
            text = canonical_json(await build())
            kept = degradations.keepable()
        if kept and self._keep(entry, text):
            _TASKS.spawn(self._write(entry, text), name=f"code.commit.{self.kind}.put")
        return text, noted, True


def _finished(entry: _Entry, task: asyncio.Task[_Filled]) -> None:
    """Forget a finished fill. Its failure is each waiter's; reading it here keeps a fill
    every waiter left from being logged as a failure nobody retrieved."""
    _RUNNING.pop(entry, None)
    if not task.cancelled():
        task.exception()


def _payload(text: str) -> dict[str, Any] | None:
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None
