"""Revalidation: the last phase of a source's sync turn that reads the upstream, which
hands a kind's revalidator the stored copies its listing cannot vouch for, oldest-checked
first (docs/architecture/document-sources.md#revalidation).

Some kinds list or feed changes in a way that cannot report a deletion, a move, or an edit
to a child record that leaves the parent's stamp alone. Such a kind registers a
`Revalidator` at import. After each turn of one of its sources that ended ok, while the
pass's bounds are not reached, the pass reads the source's copies in address order from
where the last pass stopped, picks up to `LOOM_KNOWLEDGE_REVALIDATE_ITEMS_PER_PASS` that the
revalidator selects among those last checked or written at least
`LOOM_KNOWLEDGE_REVALIDATE_AGE_DAYS` ago, and hands them over inside the turn's sync gate,
in an upstream budget scope of its own on the turn's budget: a budget store outage during
the pass ends the pass and leaves the turn's status as it was. The revalidator writes a
changed child record as a new version through its kind's write path. A copy it reports
gone or moved is counted and kept as stored: the pass retires nothing and writes no alias.

Where the rotation stands is kept in the source's sync state under `revalidate`
(`server/knowledge/domain/revalidation.py`), over the entry the turn read, so a key a
later build adds survives. A mirrored source runs no pass.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Literal, NamedTuple, Protocol

from server.clients import upstream_draw
from server.core.ch import current_query_tag, query_tag
from server.core.datetimes import as_aware_utc
from server.core.datetimes import utc_now as _now
from server.knowledge.app import source_draw, source_sync
from server.knowledge.app.source_sync import Pass, TurnResult
from server.knowledge.domain.revalidation import (
    PAGE,
    SCAN_PAGES,
    Rotation,
    advance,
    due,
    iso,
    resting,
    rotation_of,
)
from server.knowledge.domain.sources import KnowledgeSource, home, json_object
from server.knowledge.store import sources as store
from server.observability.metrics import record_revalidation
from server.settings import settings

log = logging.getLogger("loom.knowledge.revalidation")

STATE_KEY = "revalidate"  # the sync state's key of the rotation
# Appended to the turn's `log_comment`, so the pass's statements group under the turn.
QUERY_TAG = "knowledge.revalidation"


@dataclass(frozen=True, slots=True)
class RevalidationCopy:
    """A stored copy the pass hands a revalidator: its address, the item id its listing
    names (`ingested_from`), its revision, its link, when its live version was written,
    and the string values of its metadata. Never its text."""

    source_uri: str
    file_id: str
    revision: str
    link: str
    written_at: datetime
    metadata: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class Moved:
    """A copy the upstream moved: the revalidator wrote it at `new_uri` before it
    reported the move."""

    file_id: str
    new_uri: str


@dataclass
class RevalidateResult:
    """How far a revalidator got through the copies it was handed, from the first:
    `checked + skipped + len(gone) + len(moved)` of them. `changed` counts the checked
    copies it wrote again, and `stopped` says why it ended before the last copy: the
    turn's bounds (`deadline`) or the upstream's rate (`rate_limited`). `gone` and `moved`
    name copies by item id, not by count, so that applying a confirmed removal or move
    can find each copy; this pass only counts them and keeps every copy as stored."""

    checked: int = 0
    changed: int = 0
    skipped: int = 0
    gone: list[str] = field(default_factory=list)
    moved: list[Moved] = field(default_factory=list)
    stopped: Literal["", "deadline", "rate_limited"] = ""


@dataclass
class RevalidationRun:
    """What a revalidator takes from the turn it runs in: `turn`, which the kind's write
    path records each write in, and the turn's bounds (`cut_by`)."""

    turn: TurnResult
    _pass: Pass = field(repr=False)

    def cut_by(self) -> str:
        """Which bound of the turn's pass is reached, the document bound
        (`CUT_DOCUMENTS`) or its time (`CUT_TIME`); '' while neither is."""
        return self._pass.cut_by()


class Revalidator(Protocol):
    """A kind's re-read of the copies its listing cannot vouch for, registered once per
    kind (`register`). `selects` says which copies it re-reads. `revalidate` re-reads
    the copies it is handed, in that order, and answers how far it got:

    - It draws each upstream call from the pass's open budget scope
      (`upstream_draw.draw`), and checks `run.cut_by()` before each copy, ending with
      `stopped="deadline"` once it is set. A rate limit, a budget refusal past the
      scope's wait and a budget store that cannot answer end it with
      `stopped="rate_limited"`.
    - It names a copy in `gone` only when the upstream answered 404 or 410 for it; a
      401, a 403, a 5xx, a timeout or a rate limit is never `gone`, nor is absence
      from a listing.
    - It writes a changed child record through its kind's write path with `run.turn`,
      which writes a new version whenever it is called, and counts it in `changed` as
      well as `checked`. A write refused for that copy alone (another writer took the
      address, the exclusion list names it, a required suite holds the new text, the
      write is invalid) is mapped as the sync maps it per item and counted in
      `skipped`, so one copy cannot hold the rotation in place; only a failure that is
      not about one copy, such as a store failure, propagates.
    """

    kind: str

    def selects(self, copy: RevalidationCopy) -> bool: ...

    async def revalidate(
        self, src: KnowledgeSource, copies: Sequence[RevalidationCopy], run: RevalidationRun
    ) -> RevalidateResult: ...


_REGISTRY: dict[str, Revalidator] = {}


def register(revalidator: Revalidator) -> None:
    """Register `revalidator` for its kind, at import. A second one for a kind raises
    ValueError: a programming error, never a runtime path."""
    if revalidator.kind in _REGISTRY:
        raise ValueError(f"a revalidator is already registered for kind {revalidator.kind!r}")
    _REGISTRY[revalidator.kind] = revalidator


def revalidator_for(kind: str) -> Revalidator | None:
    """The revalidator registered for `kind`, if any."""
    return _REGISTRY.get(kind)


async def run_phase(
    src: KnowledgeSource, state: Mapping[str, str], run: Pass, turn: TurnResult
) -> None:
    """The source's revalidation pass, the last phase of its turn that reads the upstream,
    from the sync state `state` the turn started on: hand up to the setting's count of due
    copies to the kind's revalidator, and record the rotation in `turn.kind_state`.
    Nothing runs for a kind with no revalidator, with the setting at 0, for a mirrored
    source, after a turn that does not end ok or once the pass's bounds are reached. A
    failure records the pass as `error` and leaves the rotation as stored; the turn's
    status stands, a budget store outage during the pass included."""
    rv = revalidator_for(src.kind)
    limit = settings.knowledge_revalidate_items_per_pass
    if rv is None or limit == 0 or source_sync._mirrored(src) or not _ends_ok(turn):
        return
    if run.cut_by():
        return
    stored = json_object(state.get("detail", "")).get(STATE_KEY)
    r = rotation_of(stored)
    now = _now()
    age = timedelta(days=settings.knowledge_revalidate_age_days)
    if resting(r, now=now, age=age):
        return
    if not r.after and not r.rotation_started_at:
        r = replace(r, rotation_started_at=iso(now))
    result = RevalidateResult()
    try:
        # A scope of its own on the turn's budget: a store outage it meets sticks to this
        # scope, so it ends the pass and never the turn (`source_sync._budget_ending`).
        with (
            source_draw.sync_scope(src, deadline=source_sync._pass_end(run)),
            query_tag(f"{current_query_tag()} {QUERY_TAG}".lstrip()),
        ):
            scan = await _pick(src, rv, r, run, now=now, age=age, limit=limit)
            if scan.picked:
                result = await rv.revalidate(src, scan.picked, RevalidationRun(turn, run))
    except source_sync.SourceGone:
        raise  # the turn stops and records nothing
    except Exception as e:  # noqa: BLE001 — the turn's own work is recorded; the pass retries next turn
        log.warning("knowledge_revalidation: %s: %s", src.source_id, type(e).__name__)
        record_revalidation(src.kind, {"error": 1})
        _record(turn, stored, None, "error", RevalidateResult())
        return
    if result.stopped:
        # Past the copies the revalidator got through: the first it did not reach is
        # handed first next time.
        n = _processed(scan.picked, result)
        r = advance(r, scan.picked[n - 1].source_uri if n else r.after, ended=False, now=now)
    else:
        r = advance(r, scan.scanned_to, ended=scan.ended, now=now)
    partial = bool(result.stopped) or scan.cut
    outcome = "partial" if partial else "complete"
    _record(turn, stored, r, outcome, result)
    record_revalidation(
        src.kind,
        {
            "checked": result.checked,
            "changed": result.changed,
            "gone": len(result.gone),
            "moved": len(result.moved),
            "skipped": result.skipped,
            "partial": int(partial),
        },
    )
    log.info(
        "knowledge_revalidation: %s: checked=%d changed=%d gone=%d moved=%d skipped=%d pass=%s",
        src.source_id,
        result.checked,
        result.changed,
        len(result.gone),
        len(result.moved),
        result.skipped,
        outcome,
    )


def _ends_ok(turn: TurnResult) -> bool:
    """Whether the turn ends ok: its status says so, and its draw scope met no budget
    store outage, which ends it `upstream_budget_unavailable` (`source_sync._budget_ending`)."""
    draws = upstream_draw.current()
    return turn.status == "ok" and not (draws is not None and draws.unavailable)


class _Scan(NamedTuple):
    """What `_pick` read: the due copies it picked, in address order; the last address
    the read is done with; whether it reached the source's last address; and whether the
    turn's bounds stopped it before a page read."""

    picked: list[RevalidationCopy]
    scanned_to: str
    ended: bool = False
    cut: bool = False


async def _pick(
    src: KnowledgeSource,
    rv: Revalidator,
    r: Rotation,
    run: Pass,
    *,
    now: datetime,
    age: timedelta,
    limit: int,
) -> _Scan:
    """The due copies `rv` selects past the rotation's cursor, in address order, at most
    `limit` from at most `SCAN_PAGES` pages, each read while the turn's bounds are not
    reached."""
    namespace, tag = home(src)
    slack_s = settings.knowledge_source_sync_max_pass_seconds
    picked: list[RevalidationCopy] = []
    scanned_to = r.after
    for _ in range(SCAN_PAGES):
        if run.cut_by():
            return _Scan(picked, scanned_to, cut=True)  # the copies picked are still handed
        rows, last = await store.revalidation_page(src.org, namespace, tag, scanned_to, PAGE)
        if not last:
            return _Scan(picked, scanned_to, ended=True)
        for row in rows:
            uri, written_at = row["source_uri"], as_aware_utc(row["ingested_at"])
            verdict = due(r, uri, written_at, now=now, age=age, slack_s=slack_s)
            if verdict == "young_check":
                return _Scan(picked, scanned_to)  # every later copy was checked later still
            # Metadata is parsed for a due copy alone: a long scan reads mostly young ones.
            if verdict == "due" and rv.selects(copy := _copy(row, written_at)):
                picked.append(copy)
            scanned_to = uri
            if len(picked) == limit:
                return _Scan(picked, scanned_to)
        scanned_to = last  # past the page's retired addresses too
    return _Scan(picked, scanned_to)


def _processed(picked: Sequence[RevalidationCopy], result: RevalidateResult) -> int:
    """How many of `picked`, from the first, the revalidator got through."""
    got = result.checked + result.skipped + len(result.gone) + len(result.moved)
    return max(0, min(len(picked), got))


def _copy(row: Mapping[str, Any], written_at: datetime) -> RevalidationCopy:
    """The copy a page row holds, its item id, revision and link read from its metadata."""
    metadata = {k: v for k, v in json_object(row["metadata"]).items() if isinstance(v, str)}
    return RevalidationCopy(
        source_uri=row["source_uri"],
        file_id=metadata.get("ingested_from", ""),
        revision=metadata.get("source_revision", ""),
        link=metadata.get("source_link", ""),
        written_at=written_at,
        metadata=metadata,
    )


def _record(
    turn: TurnResult, stored: Any, r: Rotation | None, outcome: str, result: RevalidateResult
) -> None:
    """The rotation `r` (None: as stored) and the pass's outcome, over the stored entry."""
    entry = dict(stored) if isinstance(stored, Mapping) else {}
    if r is not None:
        entry.update(asdict(r))
    entry["last"] = {
        "pass": outcome,
        "checked": result.checked,
        "changed": result.changed,
        "skipped": result.skipped,
        "gone": len(result.gone),
        "moved": len(result.moved),
    }
    turn.kind_state[STATE_KEY] = entry
