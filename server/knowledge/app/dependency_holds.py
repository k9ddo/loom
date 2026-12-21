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

from dataclasses import dataclass
from datetime import datetime, timedelta

import httpx

from server.core.datetimes import utc_now
from server.knowledge.domain import failures
from server.knowledge.domain.failures import Dependency
from server.knowledge.domain.sources import KnowledgeSource
from server.workers.holds import Held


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


_HELD: Held[str] = Held()
# Each shared dependency held now or lately: its last hold, which the next renewal
# doubles and keeps the start of.
_LAST: dict[str, Hold] = {}
# When each shared dependency last answered after a hold.
_RECOVERED_AT: dict[str, datetime] = {}


def hold(dep: Dependency, previous: Hold | None = None) -> Hold:
    """Hold `dep` again: the next backoff after its last hold (`previous` for an upstream
    hold, which the caller keeps), from now. A shared dependency's hold is kept here."""
    last = _LAST.get(dep) if dep in failures.SHARED else previous
    backoff = failures.next_hold_s(last.backoff_s if last is not None else None)
    now = utc_now()
    held = Hold(
        dep, last.since if last is not None else now, now + timedelta(seconds=backoff), backoff
    )
    if dep in failures.SHARED:
        _LAST[dep] = held
        _HELD.hold([dep], backoff)
    return held


def answered(dep: Dependency) -> None:
    """`dep` answered: a hold of it ends, and its backoff starts over."""
    if _LAST.pop(dep, None) is not None:
        _RECOVERED_AT[dep] = utc_now()


def held_shared() -> Hold | None:
    """The shared dependency held now with the latest end, if any."""
    current = [_LAST[d] for d in _HELD.current() if d in _LAST]
    return max(current, key=lambda h: h.until, default=None)


def recovered_since(at: datetime | None) -> bool:
    """Whether a shared dependency answered again after a hold later than `at` (always,
    when `at` is None and one did)."""
    return any(at is None or ended > at for ended in _RECOVERED_AT.values())


async def down(dep: Dependency, *, src: KnowledgeSource | None = None) -> bool:
    """Whether `dep` does not answer now. The embedder: a probe of the deployment's
    embedder goes unanswered (`Outage.probe`), or its key is refused, a configuration
    held like an outage. An extractor: a configured service does not answer its
    capabilities, read past their cache. A store: always, as a store failure is never
    an item's. The upstream: the kind's probe of `src` with its stored credential gets no
    answer (`_unanswered`); a source with no stored credential or no probe of its kind is
    not confirmed down. An embedder or extractor probe that raises counts as down; an
    upstream probe that raises does not, so a probe that cannot run never keeps a
    source's failures from being charged."""
    if dep == "store":
        return True
    if dep == "upstream":
        return src is not None and await _upstream_down(src)
    try:
        if dep == "embedder":
            from server.embedding import get_embedder
            from server.embedding.outage import Outage

            return not await Outage().probe(get_embedder())
        from server.knowledge.app import extractors

        return not await extractors.reachable()
    except Exception:  # noqa: BLE001 — a probe that cannot answer holds; it never charges an item
        return True


async def _upstream_down(src: KnowledgeSource) -> bool:
    from server.knowledge.app import source_probes
    from server.knowledge.app import sources as source_ops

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
