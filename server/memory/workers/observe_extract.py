"""Deferred-extraction worker for the ambient-capture (observe) plane.

`observe.record` writes raw tool-trace observations into the episodic plane
with no LLM/embedding. `observe.crystallize` tags a session's observations
READY (`crystallize:ready`). This worker picks up READY rows per session,
replays their narratives through `memory.set_from_messages` (LLM extraction
+ embedding + conflict-surfacing + blacklist), and rewrites each source row
`crystallize:done` so the next pass skips it — idempotent. A row deleted or
given new text during the replay is left as it now is.

Off by default (`LOOM_OBSERVE_EXTRACT_ENABLED`); requires LLM credentials.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, NamedTuple

from server.core import ch_params, org_registry
from server.core.error_summary import error_summary
from server.core.errors import BACKEND_NOT_NOW, LLMDisabledError
from server.core.pg import PostgresUnavailableError
from server.llm import customer
from server.memory.app.observe_replay import _extract_replay, replay_messages
from server.memory.domain.observation_tags import (
    CRYSTALLIZE_DONE_TAG,
    CRYSTALLIZE_READY_TAG,
    OBSERVATION_TAG,
)
from server.memory.domain.sensitivity import value_reads_high
from server.memory.domain.trust import subject_of
from server.memory.store.pg_memory import AdmissionContendedError
from server.memory.store.rows import MemoryRow, identity_key, next_version, version_over
from server.settings import settings
from server.workers.holds import hold_seconds
from server.workers.status import record_pass

log = logging.getLogger(__name__)


class _Wait(NamedTuple):
    until: float  # time.monotonic
    wait: float  # the failure wait the next failure doubles; 0 after a hold alone


# A ready session whose distillation failed, or that loaded nothing, waits before a pass
# takes it again: its rank does not move, so it would take its slot every pass. Kept per
# process, like structured_profile's backoff: a restart retries at once.
_backoff: dict[tuple[str, ...], _Wait] = {}


# Loom's own stores busy, slow or down, or a stale switch or policy copy (`SwitchUnread`, a
# BackendUnavailableError): none is the session's doing, and each holds every session
# alike, so none waits.
_NOT_THE_SESSIONS = (*BACKEND_NOT_NOW, PostgresUnavailableError, AdmissionContendedError)


def _session_key(session: dict[str, Any]) -> tuple[str, ...]:
    return tuple(
        str(session.get(k) or "") for k in ("org", "namespace", "agent", "user_id", "session_id")
    )


def _note_failure(session: dict[str, Any]) -> None:
    key = _session_key(session)
    last = _backoff.get(key)
    wait = min(
        float(settings.observe_extract_backoff_cap_seconds),
        last.wait * 2
        if last and last.wait
        else float(settings.observe_extract_backoff_base_seconds),
    )
    _backoff[key] = _Wait(time.monotonic() + wait, wait)


def _note_hold(session: dict[str, Any], e: BaseException) -> None:
    """A held call waits its hold, and the next failure's wait stays as it was."""
    key = _session_key(session)
    last = _backoff.get(key)
    _backoff[key] = _Wait(time.monotonic() + hold_seconds(e), last.wait if last else 0.0)


def _waiting() -> list[tuple[str, ...]]:
    """The sessions still waiting; an entry a cap past its wait is dropped."""
    now = time.monotonic()
    cap = settings.observe_extract_backoff_cap_seconds
    for key in [k for k, w in _backoff.items() if w.until + cap < now]:
        del _backoff[key]
    return sorted(k for k, w in _backoff.items() if w.until > now)


@dataclass(frozen=True)
class ObserveExtractConfig:
    # Max sessions distilled per pass (each session = one extraction call).
    max_sessions_per_pass: int = 10
    # Max observations replayed per session into one extraction call.
    max_observations_per_session: int = 100
    # Optional scope filters — tests pass these to keep the scan
    # deterministic under shared CH state; production runs unscoped.
    org_filter: str | None = None
    namespace_filter: str | None = None
    # Buffer threshold: None = server setting; 0 disables.
    buffer_chars: int | None = None
    buffer_min_observations: int | None = None


@dataclass(frozen=True, slots=True)
class DistilledSession:
    """What one session's distillation wrote."""

    org: str
    namespace: str
    session_id: str
    observations: int
    written: int
    events: int
    notes: int
    extra_failures: tuple[str, ...]


@dataclass
class ObserveExtractResult:
    distilled_sessions: list[DistilledSession] = field(default_factory=list)
    written_memories: int = 0
    observations_consumed: int = 0
    failures: list[str] = field(default_factory=list)
    # The event and note pools written next to the facts.
    events_written: int = 0

    @property
    def distilled_count(self) -> int:
        return len(self.distilled_sessions)


async def find_ready_sessions(
    cfg: ObserveExtractConfig,
    ch: Any | None = None,
    *,
    refused: Sequence[str],
) -> list[dict[str, Any]]:
    """Return the (org, namespace, agent, user_id, session_id) tuples that
    have at least one READY-but-not-DONE episodic observation. One tuple = one
    extraction batch. The slots alternate between the sessions with the fewest
    pending observations and those whose oldest pending one is oldest: a short
    session is finished in one slot, and a session that writes faster than a pass
    distils still moves, since a pass distils its oldest observations first. A
    session waiting out a failure or a hold is left out before the ranking, so its
    slot goes to the next session in the same list.

    FINAL collapses the RMT so the tag state read is the latest version.
    """
    from server.core.ch import get_client

    ch = ch or get_client()
    scope = ""
    params: dict[str, Any] = {
        "obs_tag": OBSERVATION_TAG,
        "ready_tag": CRYSTALLIZE_READY_TAG,
        "done_tag": CRYSTALLIZE_DONE_TAG,
        "lim": cfg.max_sessions_per_pass,
    }
    if cfg.org_filter is not None:
        scope += " AND org = {org_f:String}"
        params["org_f"] = cfg.org_filter
    if cfg.namespace_filter is not None:
        scope += " AND namespace = {ns_f:String}"
        params["ns_f"] = cfg.namespace_filter
    # An org whose model calls are switched off, or that is not active (`refused`), waits
    # and takes no slot.
    off = sorted(await customer.switched_off_orgs() | set(refused))
    scope += org_registry.ch_refused_sql("org", off, params, "off")
    for i, some in enumerate(ch_params.chunks(_waiting())):
        params[f"waiting{i}"] = some
        scope += (
            " AND (org, namespace, agent, user_id, session_id) NOT IN "
            f"{{waiting{i}:Array(Tuple(String, String, String, String, String))}}"
        )
    rows = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id,
               count() AS n, max(created_at) AS last_at,
               row_number() OVER (ORDER BY n, last_at DESC) AS by_size,
               row_number() OVER (ORDER BY min(created_at), n) AS by_age
        FROM loom.memory FINAL
        WHERE memory_type = 'episodic'
          AND has(tags, {{obs_tag:String}})
          AND has(tags, {{ready_tag:String}})
          AND NOT has(tags, {{done_tag:String}})
          AND tombstoned_at IS NULL
          {scope}
        GROUP BY org, namespace, agent, user_id, session_id
        ORDER BY least(by_size, by_age), by_size
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    out = [{**dict(r), "trigger": "ready"} for r in rows]

    # Buffer threshold: sessions whose un-distilled
    # observations have grown past `buffer_chars` are distilled without an
    # explicit READY, the way a short-term buffer flushes when full. Sessions
    # already listed above are not repeated.
    from server.settings import settings

    buf_chars = (
        cfg.buffer_chars if cfg.buffer_chars is not None else settings.observe_extract_buffer_chars
    )
    buf_min = (
        cfg.buffer_min_observations
        if cfg.buffer_min_observations is not None
        else settings.observe_extract_buffer_min_observations
    )
    if buf_chars and buf_chars > 0 and len(out) < cfg.max_sessions_per_pass:
        seen = {(r["org"], r["namespace"], r["agent"], r["user_id"], r["session_id"]) for r in out}
        params2 = {**params, "buf_chars": int(buf_chars), "buf_min": int(max(1, buf_min))}
        params2.pop("ready_tag", None)
        more = await ch.query_all(
            f"""
            SELECT org, namespace, agent, user_id, session_id,
                   count() AS n, max(created_at) AS last_at,
                   sum(length(value)) AS chars
            FROM loom.memory FINAL
            WHERE memory_type = 'episodic'
              AND has(tags, {{obs_tag:String}})
              AND NOT has(tags, {{done_tag:String}})
              AND tombstoned_at IS NULL
              {scope}
            GROUP BY org, namespace, agent, user_id, session_id
            HAVING chars >= {{buf_chars:UInt64}} AND n >= {{buf_min:UInt32}}
            ORDER BY chars DESC
            LIMIT {{lim:UInt32}}
            """,
            params=params2,
        )
        for r in more:
            key = (r["org"], r["namespace"], r["agent"], r["user_id"], r["session_id"])
            if key in seen or len(out) >= cfg.max_sessions_per_pass:
                continue
            seen.add(key)
            out.append({**dict(r), "trigger": "buffer"})
    return out


async def _load_session_observations(
    session: dict[str, Any],
    cfg: ObserveExtractConfig,
    ch: Any,
) -> list[Any]:
    """Full-projection rows for one session's READY observations, oldest
    first (chronological replay order). The DONE rewrite re-reads each head
    before it writes; the `content_sha256` read here is what it compares against."""
    import server.memory.store as memory_repo

    rows = await ch.query_all(
        f"""{memory_repo._MEMORY_FINAL_PROJECTION}
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND agent = {{agent:String}}
          AND user_id = {{uid:String}}
          AND session_id = {{sid:String}}
          AND memory_type = 'episodic'
          AND has(tags, {{obs_tag:String}})
          AND (has(tags, {{ready_tag:String}}) OR {{buffer_trigger:UInt8}} = 1)
          AND NOT has(tags, {{done_tag:String}})
          AND tombstoned_at IS NULL
        ORDER BY created_at ASC
        LIMIT {{lim:UInt32}}
        """,
        params={
            "org": session["org"],
            "ns": session["namespace"],
            "agent": session["agent"],
            "uid": session["user_id"],
            "sid": session["session_id"],
            "obs_tag": OBSERVATION_TAG,
            "ready_tag": CRYSTALLIZE_READY_TAG,
            "done_tag": CRYSTALLIZE_DONE_TAG,
            "lim": cfg.max_observations_per_session,
            # A buffer-triggered session distils every un-done observation,
            # READY-tagged or not.
            "buffer_trigger": 1 if session.get("trigger") == "buffer" else 0,
        },
    )
    # ClickHouse's copies, swapped for the authority's heads; a head deleted or marked
    # DONE since is left out.
    return await memory_repo.current_heads(
        [memory_repo._hydrate(r) for r in rows], lambda _, h: _still_pending(h)
    )


def _still_pending(head: MemoryRow) -> bool:
    """Whether a head is still a live observation not marked DONE, as the session's
    listing selects it (only the DONE mark removes the READY tag). One relabelled to
    another type since is no observation any more and is left alone."""
    tags = head.tags or []
    return (
        head.tombstoned_at is None
        and head.memory_type == "episodic"
        and OBSERVATION_TAG in tags
        and CRYSTALLIZE_DONE_TAG not in tags
    )


def _writer(observations: list[Any]) -> str:
    """The newest principal whose observations can be sent to the model."""
    for o in sorted(observations, key=lambda o: int(o.version), reverse=True):
        if _sendable(o.sensitivity, o.value):
            if subject := subject_of(str(getattr(o, "actor", "") or "")):
                return subject
    return ""


async def _distill_session(
    session: dict[str, Any],
    observations: list[Any],
) -> DistilledSession:
    """Replay one session's observations through memory.set_from_messages
    (one synthetic `user` turn per narrative) and mark the sources DONE, except a
    source deleted or given new text since it was read."""
    import server.memory.store as memory_repo

    # An observation that holds a high shape is never sent to the model, labelled or not:
    # capture writes it unlabelled and only the sweep labels it later. It is still marked
    # DONE below.
    readable = [o for o in observations if _sendable(o.sensitivity, o.value)]
    msgs = replay_messages(readable, agent=str(session.get("agent") or ""))
    # observation_date anchor: use the newest valid_at the capture path
    # stamped, if any, so relative time refs resolve.
    observation_date = ""
    for o in observations:
        va = getattr(o, "valid_at", None)
        if va is not None:
            observation_date = va.date().isoformat()

    # LOOM_LLM_PROVIDER=none keeps the replay from extracting when it is in force before
    # the replay or takes effect before the extract step has its client: the step then
    # asks no model and `_extract_replay` raises LLMDisabledError, or the client factory
    # raises it. No source is marked DONE, and the session is taken again once an LLM is
    # in force; a replay that wrote no fact adds none when it runs again, though it writes
    # its turns' evidence rows again. One whose replay returns after its extract step
    # asked the model, or that the defer list queued, is marked DONE below whatever is
    # then in force: an extraction run again is worded anew, and a fact's hash check drops
    # only the same text.
    if settings.llm_disabled():
        raise LLMDisabledError("LOOM_LLM_PROVIDER=none: the session waits for an LLM")
    written = await _extract_replay(session, msgs, observation_date)
    # The transition events and the two session notes, from the same observations,
    # before they are marked DONE. Fail-open: the facts are already written, and a
    # failed note is a count, not a lost pass. A note none keeps from its model is such
    # a failure (`_distill_extras` records the LLMDisabledError).
    # A call the switch holds (`customer.HOLDS`: switched off since the session was
    # picked, or a copy too old to read) propagates instead: the sources stay
    # un-DONE and the whole session is distilled again once the org is back on.
    # Its events and hints are keyed by the session, so the rerun replaces them; its
    # facts are extracted again, and only one worded as before is dropped by its hash.
    context = await _load_session_context(session, ch=get_client_for_context())
    extras = await _distill_extras(session, readable, context=context)

    # Mark sources DONE from the head as it is now: a key deleted or rewritten during the
    # replay is skipped. The stamp is drawn first so a later write wins.
    from server.core.ch import get_client

    ch = get_client()
    version = next_version()
    keys = [identity_key(o) for o in observations]
    for _ in range(settings.pg_admission_rounds):
        heads = await memory_repo.memory_rows_by_identity_keys(keys, ch=ch, sequential=True)
        version_rows = []
        read = []
        for key, existing in zip(keys, observations, strict=True):
            head = heads.get(key)
            if head is None or head.content_sha256 != existing.content_sha256:
                continue
            new_tags = [t for t in (head.tags or []) if t != CRYSTALLIZE_READY_TAG]
            if CRYSTALLIZE_DONE_TAG not in new_tags:
                new_tags.append(CRYSTALLIZE_DONE_TAG)
            row_version = version_over(head, version)
            version_rows.append(
                memory_repo.build_memory_version_row(head, version=row_version, tags=new_tags)
            )
            read.append(head)
        try:
            # Over the heads just read: under Postgres a head written since answers 503,
            # and the marks are read and written again, not the replay.
            await memory_repo.insert_versions_over_heads(version_rows, read, ch=ch)
            break
        except AdmissionContendedError:
            continue
    else:
        raise AdmissionContendedError("the observations' heads kept changing")

    return DistilledSession(
        org=str(session["org"]),
        namespace=str(session["namespace"]),
        session_id=str(session["session_id"]),
        observations=len(version_rows),
        written=written,
        events=int(extras.events_written),
        notes=int(extras.procedure_written) + int(extras.hint_written),
        extra_failures=tuple(extras.failures),
    )


def get_client_for_context() -> Any:
    from server.core.ch import get_client

    return get_client()


async def _load_session_context(session: dict[str, Any], *, ch: Any) -> list[Any]:
    """Every observation of the session so far — the ones earlier passes
    already distilled and the ones this pass is about to — as
    `trajectory_notes.Observation`s, oldest first, bounded, with no skipped, redacted or
    high row; under Postgres only those the authority still serves (`served_rows`,
    keeping ClickHouse's row under a newer head `_same_observation` accepts). [] when the
    read fails; the caller then falls back to this pass's rows."""
    import server.memory.store as memory_repo
    from server.memory.app import trajectory_notes as tn

    try:
        rows = await ch.query_all(
            """
            SELECT toString(memory_id) AS memory_id, org, namespace, agent, user_id,
                   session_id, memory_key, value, created_at, valid_at, version, redacted_at,
                   toString(content_sha256) AS content_sha256
            FROM loom.memory FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND agent = {agent:String} AND user_id = {uid:String}
              AND session_id = {sid:String}
              AND memory_type = 'episodic' AND has(tags, {obs_tag:String})
              AND NOT arrayExists(t -> startsWith(t, 'skipped:'), tags)
              AND sensitivity != 'high'
              AND tombstoned_at IS NULL AND redacted_at IS NULL
            ORDER BY created_at ASC
            LIMIT {lim:UInt32}
            """,
            params={
                "org": session["org"],
                "ns": session["namespace"],
                "agent": session["agent"],
                "uid": session["user_id"],
                "sid": session["session_id"],
                "obs_tag": OBSERVATION_TAG,
                "lim": int(settings.memory_observe_extract_session_context_limit),
            },
        )
        rows = await memory_repo.served_rows(rows, _same_observation)
    except Exception as e:  # noqa: BLE001 — the session distills without context
        log.debug("session context read skipped: %s", error_summary(e))
        return []
    return [
        tn.observation_from_row(SimpleNamespace(**r))  # it reads attributes, not keys
        for r in rows
        if not value_reads_high(r.get("value"))
    ]


def _same_observation(row: dict[str, Any], head: dict[str, Any]) -> bool:
    """Whether a newer head is still the observation `_load_session_context` read: the
    same memory and text (by hash, so ClickHouse's value is the head's), not labelled
    high, and still one its statement selects (an earlier pass's DONE mark changes only
    the tags)."""
    tags = head.get("tags") or []
    return (
        str(head.get("memory_id")) == row["memory_id"]
        and str(head.get("content_sha256")) == row["content_sha256"]
        and head.get("sensitivity") != "high"
        and head.get("memory_type") == "episodic"
        and OBSERVATION_TAG in tags
        and not any(str(t).startswith("skipped:") for t in tags)
    )


def _sendable(sensitivity: str, value: Any) -> bool:
    """Whether an observation may go to the model: neither labelled 'high' nor reading as
    high, whatever level its writer set."""
    return sensitivity != "high" and not value_reads_high(value)


async def _distill_extras(
    session: dict[str, Any], observations: list[Any], *, context: list[Any] | None = None
) -> Any:
    """Events + notes for one session; a missing model or any error leaves an
    empty result, except a call the switch holds (`customer.HOLDS`), which
    propagates so the session is not marked done. With `context` the events
    are numbered over, and the notes written from, the WHOLE session so far;
    only this pass's observations get new events."""
    from server.memory.app import trajectory_notes as tn
    from server.settings import settings

    res = tn.ExtrasResult()
    obs = [tn.observation_from_row(o) for o in observations]
    if all(o.trivial for o in obs):
        return res  # tool names only: nothing to learn from
    new_keys = {o.memory_key for o in obs}
    only_after: set[str] | None = None
    if context:
        known = {o.memory_key for o in context}
        # this pass's rows may not be visible to the context read yet
        obs = list(context) + [o for o in obs if o.memory_key not in known]
        only_after = new_keys
    try:
        from server.llm.client import get_llm_client

        llm = get_llm_client()
    except Exception as e:  # noqa: BLE001 — recorded as this session's failure, never raised
        res.failures.append(f"llm: {type(e).__name__}: {e}")
        return res
    await tn.distill_events(
        session,
        obs,
        llm=llm,
        max_events=int(settings.observe_extract_max_events_per_session),
        res=res,
        only_after=only_after,
    )
    await tn.distill_notes(session, obs, llm=llm, res=res)
    return res


async def run_pass(
    cfg: ObserveExtractConfig | None = None,
) -> ObserveExtractResult:
    """One scan-and-distill pass. Picks up READY observation sessions and
    runs the deferred extraction for each, taking none past half of the pass
    deadline. Returns the result for logging/metrics."""
    from server.core.ch import get_client
    from server.workers.registry import pass_deadline_seconds

    cfg = cfg or ObserveExtractConfig()
    result = ObserveExtractResult()
    ch = get_client()

    with record_pass("observe_extract") as rec:
        refused = await org_registry.work_refused()
        # None: a shut cell gate, nothing may be taken.
        sessions = [] if refused is None else await find_ready_sessions(cfg, ch=ch, refused=refused)
        # No session starts in the second half of the deadline, which leaves the one in
        # flight that half to finish: a cut session is distilled again from the start.
        stop_at = time.monotonic() + pass_deadline_seconds("observe_extract") / 2
        for session in sessions:
            # LOOM_LLM_PROVIDER=none reached mid-pass: no session is taken for a model
            # that will not answer.
            if time.monotonic() >= stop_at or settings.llm_disabled():
                break
            if not org_registry.takes_work(str(session["org"]), refused):
                continue
            try:
                observations = await _load_session_observations(session, cfg, ch)
                if not observations:
                    _note_failure(session)  # listed, but every head is done (a mark not delivered)
                    continue
                with customer.for_org(
                    str(session["org"]),
                    namespace=str(session["namespace"]),
                    subject=_writer(observations),
                    user_id=str(session.get("user_id") or ""),
                ):
                    distilled = await _distill_session(session, observations)
                _backoff.pop(_session_key(session), None)
                result.distilled_sessions.append(distilled)
                result.written_memories += distilled.written
                result.observations_consumed += distilled.observations
                result.events_written += distilled.events
                result.failures.extend(distilled.extra_failures)
            except LLMDisabledError:
                break  # no failure and no wait: no observation is marked done
            except Exception as e:
                log.exception(
                    "observe_extract failed for %s/%s/%s",
                    session.get("org"),
                    session.get("namespace"),
                    session.get("session_id"),
                )
                result.failures.append(f"{type(e).__name__}: {e}")
                if isinstance(e, customer.GROUP_HOLDS):
                    _note_hold(session, e)
                elif not isinstance(e, _NOT_THE_SESSIONS):
                    _note_failure(session)
                # Keep going — one bad session shouldn't stop the pass.
        rec.outcome = {
            "distilled_sessions": result.distilled_count,
            "written_memories": result.written_memories,
            "observations_consumed": result.observations_consumed,
            "failed": len(result.failures),
        }

    if result.distilled_count or result.failures:
        log.info(
            "observe_extract: distilled=%d sessions, %d memories, %d observations done, %d failed",
            result.distilled_count,
            result.written_memories,
            result.observations_consumed,
            len(result.failures),
        )
    return result


__all__ = [
    "ObserveExtractConfig",
    "ObserveExtractResult",
    "find_ready_sessions",
    "run_pass",
]
