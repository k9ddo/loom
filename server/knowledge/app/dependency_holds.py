"""Holds of the dependencies a background pass shares: the embedder, the extractors and
the stores (`failures.SHARED`).

A failure that names a dependency holds the pass only once the dependency is confirmed
down (`down`): one item that draws a 5xx every time must not hold every pass for good.
A confirmed outage holds the dependency in this process (`hold`) for `failures.HOLD_FIRST_S`,
doubling on each renewal up to `failures.HOLD_MAX_S`: the ingest worker takes no job
and the sync worker starts no turn until the hold ends, and nothing is charged to an
item meanwhile. Each process learns of an outage itself and sends at most one try per
hold, so nothing replica-wide lives here. An upstream hold is one source's, stored in its
sync state (`source_sync`), never in this registry.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime, timedelta

import httpx

from server import embedding
from server.clients._http_errors import CredentialsRefused
from server.core import object_store, pg
from server.core.ch_errors import clickhouse_answers
from server.core.datetimes import utc_now
from server.embedding.outage import Outage
from server.knowledge.app import extractors, source_probes
from server.knowledge.app import sources as source_ops
from server.knowledge.domain import failures
from server.knowledge.domain.failures import Dependency
from server.knowledge.domain.sources import KnowledgeSource
from server.llm import customer

log = logging.getLogger(__name__)

# How long the stores have to answer the check that confirms their outage.
_STORE_CHECK_S = 5.0  # not a setting: a trivial request; past this the store is not serving
# An embedder probe refused for one org (its model calls switched off or held, its identity
# unread, its key refused): the org's state, not an outage.
_ORG_REFUSED: tuple[type[Exception], ...] = (*customer.HOLDS, CredentialsRefused)


@dataclass(frozen=True, slots=True)
class Hold:
    dependency: Dependency
    since: datetime  # when the outage was first confirmed, kept across renewals
    until: datetime
    backoff_s: float

    def record(self) -> dict[str, str | float]:
        """The hold as a sync state stores it and the surfaces show it."""
        return {
            "dependency": self.dependency,
            "since": self.since.isoformat(),
            "until": self.until.isoformat(),
            "backoff_s": self.backoff_s,
        }


# Each shared dependency held now or lately: its last hold, which the next renewal
# doubles and keeps the start of.
_LAST: dict[str, Hold] = {}
# When each shared dependency last answered after a hold.
_RECOVERED_AT: dict[str, datetime] = {}
# The extractor services a hold of the extractors waits on: each confirmed down by a check
# and not answered since. The hold ends once none is left, so one service's answer never
# ends a hold another one's outage set.
_EXTRACTORS_DOWN: set[str] = set()


def hold(dep: Dependency, previous: Hold | None = None) -> Hold:
    """Hold `dep` from now for the next backoff after its last hold, keeping the outage's
    start. A shared dependency's hold is kept here: confirmed again while it runs (by
    another job or turn of this process), it stands as it is, and one that ended more
    than `failures.HOLD_MAX_S` ago was another outage, so the backoff starts over. An
    upstream hold renews `previous`, the one the source's state keeps."""
    now = utc_now()
    last = previous
    if dep in failures.SHARED:
        last = _LAST.get(dep)
        if last is not None and last.until > now:
            return last
        if last is not None and now - last.until > timedelta(seconds=failures.HOLD_MAX_S):
            last = None
    backoff = failures.next_hold_s(last.backoff_s if last is not None else None)
    held = Hold(
        dep, last.since if last is not None else now, now + timedelta(seconds=backoff), backoff
    )
    if dep in failures.SHARED:
        _LAST[dep] = held
        # Once per hold this process starts, not per job or turn that confirms it.
        log.log(
            logging.WARNING if last is None else logging.INFO,
            "knowledge passes: %s unavailable; held until %s",
            dep,
            held.until.isoformat(),
        )
    return held


def answered(*deps: Dependency) -> None:
    """`deps` answered: a hold of each ends, and its backoff starts over."""
    for dep in deps:
        if _LAST.pop(dep, None) is not None:
            _RECOVERED_AT[dep] = utc_now()


def held_shared() -> Hold | None:
    """The shared dependency held now with the latest end, if any."""
    now = utc_now()
    return max((h for h in _LAST.values() if h.until > now), key=lambda h: h.until, default=None)


def recovered_since(at: datetime | None) -> frozenset[str]:
    """The shared dependencies that answered again after a hold later than `at` (every
    one that did, when `at` is None)."""
    return frozenset(d for d, ended in _RECOVERED_AT.items() if at is None or ended > at)


async def down(
    dep: Dependency, *, src: KnowledgeSource | None = None, services: Collection[str] = ()
) -> bool:
    """Whether `dep` does not answer now. The embedder: a probe of the deployment's
    embedder goes unanswered (`Outage.probe`). An extractor: one of `services`, the
    extractor services the failures came from (`ExtractorUnavailable.url`; every configured
    one when none is named), does not answer its capabilities, read past their cache. A
    store: ClickHouse, Postgres when it is the authority, or the document bucket when one
    is configured does not answer a trivial request within `_STORE_CHECK_S`, so a statement
    that fails on its own input (a write past its deadline) is the item's. The upstream:
    the kind's probe of `src` with its stored credential gets no answer (`_unanswered`); a
    source with no stored credential or no probe of its kind is not confirmed down.

    A check of the embedder, an extractor or a store that raises counts as down, except
    an embedder probe refused for one org (`_ORG_REFUSED`): that is the org's state, not
    an outage, so its item is charged as before and no other org's work is held. An
    upstream probe that raises does not count as down, so a probe that cannot run never
    keeps a source's failures from being charged. A dependency that answers ends its hold
    (`answered`); the extractors' ends once no service it waits on is left
    (`_EXTRACTORS_DOWN`)."""
    if dep == "upstream":
        return src is not None and await _upstream_down(src)
    try:
        if dep == "store":
            async with asyncio.timeout(_STORE_CHECK_S):
                is_down = not await _stores_answer()
        elif dep == "embedder":
            is_down = not await Outage().probe(embedding.get_embedder())
        else:
            is_down = await _extractor_down(services)
    except _ORG_REFUSED:
        return False
    except Exception:  # noqa: BLE001 — a check that cannot answer holds; it never charges an item
        return True
    if not is_down and (dep != "extractor" or not _EXTRACTORS_DOWN):
        answered(dep)
    return is_down


async def _extractor_down(services: Collection[str]) -> bool:
    """Whether one of `services` does not answer; each one asked is noted down or off the
    services the extractors' hold waits on."""
    asked = await extractors.answers(services)
    for url, ok in asked.items():
        if ok:
            _EXTRACTORS_DOWN.discard(url)
        else:
            _EXTRACTORS_DOWN.add(url)
    return not all(asked.values())


def extractor_answered(url: str) -> None:
    """The extractor service at `url` served an extraction: off the services a hold of the
    extractors waits on, which ends once none is left."""
    _EXTRACTORS_DOWN.discard(url)
    if not _EXTRACTORS_DOWN:
        answered("extractor")


async def _stores_answer() -> bool:
    """Whether every store a knowledge write reaches answers: ClickHouse, Postgres when it
    is the authority, and the document bucket when one is configured."""
    return (
        await clickhouse_answers()
        and (not pg.enabled() or await pg.answers())
        and await object_store.answers()
    )


async def _upstream_down(src: KnowledgeSource) -> bool:
    try:
        credential = source_ops.credential_of(src, warn=False)
        if not credential or src.kind not in source_probes.PROBES:
            return False  # nothing to probe with: the failure is the item's to carry
        await source_probes.probe(
            src.kind,
            await source_ops.probe_config(src),
            credential,
            items=source_probes.sample(src.items, src.kind),
        )
    except source_probes.SourceUnreachable as e:
        return _unanswered(e.__cause__ or e.__context__)
    except Exception:  # noqa: BLE001 — the probe answered or could not run: the items carry their failures
        return False
    return False


def _unanswered(cause: BaseException | None) -> bool:
    """Whether a probe's refusal came from an upstream that did not answer: a timeout, a
    connection that failed, or a 5xx (`failures.dependency_of`). A refusal that names an
    item (not found, not shared) is the source's own and holds nothing."""
    if cause is None:
        return False
    if isinstance(cause, TimeoutError | httpx.TransportError):
        return True
    return failures.dependency_of(cause) == "upstream"


def _reset_for_tests() -> None:
    _LAST.clear()
    _RECOVERED_AT.clear()
    _EXTRACTORS_DOWN.clear()
