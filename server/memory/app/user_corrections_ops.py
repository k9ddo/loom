"""Handlers of the user-correction ops. An event is private to its author and the
namespace's admins; any other reader, and a token narrowed below the namespace, reads the
namespace's totals only. An offer is a correction its author gave in two or more sessions:
only its author sees, accepts or declines it, and an id the caller may not touch answers
`not_found` (docs/features/memory/user-corrections.md)."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Literal, NamedTuple

from fastapi import HTTPException

from server.auth.authz import row_in_scope
from server.core import pg
from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.core.errors import LoomServerError, wire_code
from server.core.hashing import served_content_sha256
from server.core.instances import every_live_replica_at
from server.identity.app.request_scope import request_narrowed, request_scope
from server.memory.api.models_admin import UserCorrectionRate, UserCorrectionWeek
from server.memory.api.models_crud import MemorySetInput, MemorySetOutput, MemoryUpdateInput
from server.memory.api.models_user_corrections import (
    OFFER_ID_PATTERN,
    UserCorrectionEvent,
    UserCorrectionOffer,
    UserCorrectionsAcceptInput,
    UserCorrectionsAcceptOutput,
    UserCorrectionsDeclineInput,
    UserCorrectionsDeclineOutput,
    UserCorrectionsDismissInput,
    UserCorrectionsDismissOutput,
    UserCorrectionSession,
    UserCorrectionsListInput,
    UserCorrectionsListOutput,
    UserCorrectionsUndeclineInput,
    UserCorrectionsUndeclineOutput,
)
from server.memory.app.get_output import set_input_from_row
from server.memory.app.provenance import session_owner, writer_actor
from server.memory.app.search import pg_validation, user_contradicted
from server.memory.app.user_corrections import blank_forgotten, counts_now
from server.memory.domain import fact_scope
from server.memory.domain import user_corrections as uc
from server.memory.domain.temporal_sql import served_statuses
from server.memory.domain.trust import row_content_sha256
from server.memory.store import pg_held, reads
from server.memory.store import user_corrections as store
from server.memory.store.rows import MemoryRow, version_time
from server.observability import audit, degradations
from server.operations.base import Role
from server.tasks.app.run import run_goals

log = logging.getLogger(__name__)

ACCEPT_OP = "memory.user_corrections.accept"
_PROPOSALS = (
    "it serves nothing until an admin of {ns} accepts it in the dashboard under "
    "Review queue → Proposals."
)
_SAYS = {
    "me": "Pinned for you: your sessions in this namespace get it at start.",
    "team": "Pinned for everyone in {ns}.",
    "stated_team": "Pinned {key} for everyone in {ns}.",
    "me_proposed": "Proposed for you: " + _PROPOSALS,
    "team_proposed": "Proposed for everyone in {ns}: " + _PROPOSALS,
    "team_key_held": (
        "The team already has {key} with other text: read it with memory.get and change it "
        "with memory.update_by_id, or accept for me."
    ),
    "already_accepted": "Already accepted as {key}.",
    "held": "Not pinned: another memory you cannot pin already holds it.",
}
# The statuses of the row at a team key a retried accept answers from.
_RETRIED = served_statuses(include_duplicates=True, include_proposed=True)


class _Offer(NamedTuple):
    """An offer as the handlers keep it: the wire offer and the repository its group is
    of."""

    offer: UserCorrectionOffer
    repo: str


def _midnight(day: date) -> datetime:
    return datetime.combine(day, datetime.min.time())


def _first_week(weeks: int) -> date:
    """The Monday `weeks` ISO weeks back, this one included."""
    return uc.week_start(naive_utc_now().date()) - timedelta(weeks=weeks - 1)


async def _shown(input: UserCorrectionsListInput) -> Literal["own", "all", "totals"]:
    if request_narrowed():
        return "totals"
    if input.scope == "mine":
        return "own"
    if await row_in_scope(input.org, input.namespace, Role.ADMIN, hides_answer=False):
        return "all"
    return "totals"


async def _none() -> list[Any]:
    return []


async def handle_user_corrections_list(
    input: UserCorrectionsListInput,
) -> UserCorrectionsListOutput:
    """The namespace's totals over the requested weeks, with the caller's own corrections
    or every author's for an admin who asks for `all`; or, with `offers_only`, the caller's
    open offers alone, which a session start reads."""
    since = _midnight(_first_week(input.weeks))
    shown = await _shown(input)
    owner = session_owner()
    # Independent reads under one latency budget: together, not in turn.
    weeks, rows, offers, on = await asyncio.gather(
        _none() if input.offers_only else store.weekly_counts(input.org, input.namespace, since),
        store.corrections(
            input.org,
            input.namespace,
            author=owner if shown == "own" else None,
            since=since,
            include_dismissed=input.include_dismissed,
            limit=input.limit,
        )
        if shown != "totals" and not input.offers_only
        else _none(),
        _open_offers(input.org, input.namespace, owner, goals=True)
        if input.offers_only and not request_narrowed()
        else _none(),
        counts_now(input.org, input.namespace),
    )
    return UserCorrectionsListOutput(
        counting=on,
        shown=shown,
        corrections=sum(int(w["corrections"]) for w in weeks),
        turns=sum(int(w["turns"]) for w in weeks),
        events=[_event(r) for r in rows],
        offers=[o.offer for o in offers],
    )


def _event(r: dict[str, Any]) -> UserCorrectionEvent:
    return UserCorrectionEvent(
        event_id=str(r["event_id"]),
        observed_at=r["observed_at"],
        session_id=str(r["session_id"]),
        author=str(r["author"]),
        subject=str(r["subject"]),
        claim=str(r["claim"]),
        instruction=str(r["instruction"]),
        excerpt=str(r["excerpt"]),
        memory_key=str(r["memory_key"]),
        served=bool(r["served"]),
        stated_key=str(r["stated_key"]),
        msg_id=str(r["msg_id"]),
        dismissed=bool(r["dismissed"]),
        offer_id=uc.offer_id(str(r["group_key"])),
    )


async def _open_offers(org: str, namespace: str, author: str, *, goals: bool) -> list[_Offer]:
    """`author`'s open offers, each with its newest sessions; with `goals`, each session
    with its run's goal (a failed read of the goals leaves them '')."""
    rows = await store.open_offers(org, namespace, author)
    if not rows:
        return []
    sessions = await store.offer_sessions(
        org, namespace, author, [str(r["group_key"]) for r in rows]
    )
    goal_of: dict[str, str] = {}
    if goals:
        try:
            goal_of = await run_goals(org, namespace, [str(s["run_id"]) for s in sessions])
        except Exception as e:  # noqa: BLE001 — an offer is shown without its sessions' goals
            degradations.partial("memory.user_corrections.list", "goals_unread", e)
    by_group: dict[str, list[UserCorrectionSession]] = defaultdict(list)
    for s in sessions:
        by_group[str(s["group_key"])].append(
            UserCorrectionSession(
                session_id=str(s["session_id"]),
                at=s["at"].date(),
                goal=" ".join(goal_of.get(str(s["run_id"]), "").split())[: uc.GOAL_CHARS],
            )
        )
    return [
        _Offer(
            UserCorrectionOffer(
                offer_id=uc.offer_id(str(r["group_key"])),
                n=int(r["n"]),
                subject=str(r["subject"]),
                claim=str(r["claim"]),
                instruction=str(r["instruction"]),
                stated_key=str(r["stated_key"]),
                sessions=by_group[str(r["group_key"])],
                reopened_at=version_time(r["reopened"]) if int(r["reopened"] or 0) else None,
            ),
            str(r["repo_tag"]),
        )
        for r in rows
    ]


async def _own_offer(org: str, namespace: str, owner: str, offer_id: str) -> _Offer | None:
    """The caller's open offer `offer_id`; None for any other id, and for a token narrowed
    below the namespace, which reads no event."""
    if request_narrowed():
        return None
    offers = await _open_offers(org, namespace, owner, goals=False)
    return next((o for o in offers if o.offer.offer_id == offer_id), None)


async def _rewrite(rows: list[dict[str, Any]], **changes: Any) -> None:
    """Write `rows` again with `changes`, at a version above every capture's, so a
    replayed capture never revives them."""
    version = time.time_ns()
    fresh = [store.event_row(**{**r, **changes, "version": version}) for r in rows]
    await blank_forgotten(fresh)
    await store.insert(fresh)


async def handle_user_corrections_dismiss(
    input: UserCorrectionsDismissInput,
) -> UserCorrectionsDismissOutput:
    """Dismiss the event, or the served corrections of the memory: the caller's own, or
    any author's for an admin of the namespace. A dismissed correction no longer marks
    its memory, counts toward an offer or counts in the rate."""
    if request_narrowed():
        return UserCorrectionsDismissOutput(dismissed=0, reason="not_found")
    admin = await row_in_scope(input.org, input.namespace, Role.ADMIN, hides_answer=False)
    rows = await store.rows_to_rewrite(
        input.org,
        input.namespace,
        "event" if input.event_id else "key",
        author=None if admin else session_owner(),
        events=[input.event_id] if input.event_id else (),
        key=input.memory_key,
    )
    if not rows:
        return UserCorrectionsDismissOutput(dismissed=0, reason="not_found")
    await _rewrite(rows, dismissed=1, dismissed_by=writer_actor())
    user_contradicted.forget_namespace(input.org, input.namespace)
    return UserCorrectionsDismissOutput(dismissed=len(rows))


async def handle_user_corrections_decline(
    input: UserCorrectionsDeclineInput,
) -> UserCorrectionsDeclineOutput:
    """Decline the caller's open offer: it is not offered again until a correction of it
    said after the decline."""
    owner = session_owner()
    found = await _own_offer(input.org, input.namespace, owner, input.offer_id)
    if found is None:
        return UserCorrectionsDeclineOutput(declined=False, reason="not_found")
    group = uc.offer_group(input.offer_id)
    version = time.time_ns()
    await store.insert(
        [
            store.event_row(
                org=input.org,
                namespace=input.namespace,
                kind="decline",
                author=owner,
                group_key=group,
                event_id=uc.decision_id(
                    input.org, input.namespace, owner, group, "decline", str(version)
                ),
                observed_at=naive_utc_now(),
                subject=found.offer.subject,
                repo_tag=found.repo,
                actor=writer_actor(),
                version=version,
            )
        ]
    )
    return UserCorrectionsDeclineOutput(declined=True)


async def handle_user_corrections_undecline(
    input: UserCorrectionsUndeclineInput,
) -> UserCorrectionsUndeclineOutput:
    """Undo the caller's declines of the offer `subject` names (its subject or its id)."""
    if request_narrowed():
        return UserCorrectionsUndeclineOutput(undeclined=0)
    rows = await store.rows_to_rewrite(
        input.org,
        input.namespace,
        "decline",
        author=session_owner(),
        subject=input.subject,
        group=uc.offer_group(input.subject),
    )
    if rows:
        await _rewrite(rows, dismissed=1, dismissed_by=writer_actor())
    return UserCorrectionsUndeclineOutput(undeclined=len(rows))


def undecline_audit_subject(input: UserCorrectionsUndeclineInput, response: Any) -> dict[str, Any]:
    """What an undecline's audit row records: an offer id as sent, and a subject, model
    output from the user's session text, only as its digest, because `loom.audit_log`
    outlives an erasure of the events."""
    named = (
        {"offer_id": input.subject}
        if re.fullmatch(OFFER_ID_PATTERN, input.subject)
        else {"subject": audit.digest(input.subject)}
    )
    return {**named, "undeclined": response.get("undeclined", 0)}


async def handle_user_corrections_accept(
    input: UserCorrectionsAcceptInput,
) -> UserCorrectionsAcceptOutput:
    """Accept the caller's open offer: pin the memory that already states it, or write
    one, for the caller (`me`) or for everyone in the namespace (`team`), through
    `memory.pin` or `memory.set`. A refused write is answered with its code and records
    no accept, so the offer stays open; so is a write another memory absorbed that the
    caller may not pin (`_settled`)."""
    owner = session_owner()
    found = await _own_offer(input.org, input.namespace, owner, input.offer_id)
    group = uc.offer_group(input.offer_id)
    if found is None:
        key = (
            None
            if request_narrowed()
            else await store.accepted_key(input.org, input.namespace, owner, group)
        )
        if key is None:
            return UserCorrectionsAcceptOutput(reason="not_found")
        return UserCorrectionsAcceptOutput(
            memory_key=key,
            reason="already_accepted",
            says=_SAYS["already_accepted"].format(key=key),
        )
    try:
        out = await _accept(input, found.offer, found.repo, owner)
    except (LoomServerError, HTTPException) as e:
        # A refusal (a 4xx) is answered with the code the wire names it by, and none of
        # its message; any other failure raises.
        if not 400 <= e.status_code < 500:
            raise
        return UserCorrectionsAcceptOutput(reason=wire_code(e, ""))
    if not out.reason:
        await store.insert(
            [
                store.event_row(
                    org=input.org,
                    namespace=input.namespace,
                    agent=input.agent,
                    user_id=input.user_id,
                    session_id=input.session_id,
                    run_id=input.run_id,
                    kind="accept",
                    author=owner,
                    group_key=group,
                    event_id=uc.decision_id(input.org, input.namespace, owner, group, "accept"),
                    observed_at=naive_utc_now(),
                    subject=found.offer.subject,
                    memory_key=out.memory_key,
                    repo_tag=found.repo,
                    actor=writer_actor(),
                    version=time.time_ns(),
                )
            ]
        )
    return out


async def _accept(
    input: UserCorrectionsAcceptInput, offer: UserCorrectionOffer, repo: str, owner: str
) -> UserCorrectionsAcceptOutput:
    """The write an accept makes. A stated offer's row is pinned only by a `team` accept
    of a row that applies everywhere or a `me` accept of the caller's own person row; a
    `me` accept of any other stated row writes the caller's own row with its words."""
    row = await _stated_row(input, offer.stated_key, owner) if offer.stated_key else None
    if row is not None:
        if (pinned := await _pin_covered(input, row)) is not None:
            return pinned
        if input.apply_to == "me":
            return await _write_me(input, offer, repo, owner, row.value, row.memory_type)
    if input.apply_to == "me":
        return await _write_me(input, offer, repo, owner, offer.instruction, "semantic")
    return await _write_team(input, offer, repo, owner)


def _answer(
    input: UserCorrectionsAcceptInput, key: str, status: str, says: str
) -> UserCorrectionsAcceptOutput:
    return UserCorrectionsAcceptOutput(
        memory_key=key,
        status=status,
        applied_to=input.apply_to,
        says=_SAYS[says].format(key=key, ns=input.namespace),
    )


async def _pin_covered(
    input: UserCorrectionsAcceptInput, row: MemoryRow
) -> UserCorrectionsAcceptOutput | None:
    """Pin `row` when the yes covers it: a `team` accept of a row that applies everywhere
    or a `me` accept of the caller's own person row; None for any other row."""
    scope = fact_scope.fact_scope_of(row.tags)
    if (input.apply_to, scope) not in (("team", "everywhere"), ("me", "person")):
        return None
    proposed = (await _pin(row)).status == "proposed"
    says = (
        f"{input.apply_to}_proposed"
        if proposed
        else ("stated_team" if input.apply_to == "team" else "me")
    )
    return _answer(input, row.memory_key, "proposed" if proposed else "pinned", says)


async def _settled(
    input: UserCorrectionsAcceptInput, key: str, out: MemorySetOutput, owner: str
) -> UserCorrectionsAcceptOutput:
    """The answer to the write at `key`. A write that left no served row there, a merge
    into another key's row (`noop`) or a duplicate of another row, pins that row when
    the yes covers it, as for a stated row; else it answers `merged` or `duplicate` and
    records no accept."""
    merged = out.noop
    if not merged and out.status != "duplicate":
        proposed = out.status == "proposed"
        says = f"{input.apply_to}_proposed" if proposed else input.apply_to
        return _answer(input, key, "proposed" if proposed else "stored", says)
    holder = out.memory_id if merged else out.duplicate_of
    row = await _readable_row(input, holder, owner) if holder else None
    pinned = await _pin_covered(input, row) if row is not None else None
    return pinned or UserCorrectionsAcceptOutput(
        memory_key=row.memory_key if row is not None else "",
        says=_SAYS["held"],
        reason="merged" if merged else "duplicate",
    )


async def _stated_row(input: UserCorrectionsAcceptInput, key: str, owner: str) -> MemoryRow | None:
    """The one live row at the stated key the caller may read (`_readable_row`); None
    when the key is gone or live under several identities."""
    from server.memory.app.update import live_rows_for_key

    live = await live_rows_for_key(
        MemoryUpdateInput(org=input.org, namespace=input.namespace, memory_key=key),
        get_client(),
    )
    return await _readable_row(input, str(live[0]["memory_id"]), owner) if len(live) == 1 else None


async def _readable_row(
    input: UserCorrectionsAcceptInput, memory_id: str, owner: str
) -> MemoryRow | None:
    """The live row `memory_id` the caller may read; None for any other id and for
    another person's person row, whose words are never copied or pinned."""
    row = await reads.get_by_id(
        memory_id,
        scope=request_scope(),
        org=input.org,
        namespace=input.namespace,
        fresh=True,
        strong=True,
    )
    if row is None:
        return None
    mine = fact_scope.person_tag(input.org, owner)
    return None if "scope:person" in row.tags and mine not in row.tags else row


async def _pin(row: MemoryRow) -> MemorySetOutput:
    """Pin the row at its own identity, refused when it changed since it was read."""
    from server.memory.app.handlers import handle_memory_pin

    return await handle_memory_pin(
        set_input_from_row(row, pinned=True, if_match_sha256=row_content_sha256(row))
    )


def _accepted_set(input: UserCorrectionsAcceptInput, **fields: Any) -> MemorySetInput:
    """A pinned `memory.set` at the caller's identity, derived from the offer."""
    return MemorySetInput(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        user_id=input.user_id,
        session_id=input.session_id,
        run_id=input.run_id,
        pinned=True,
        source_class="derived",
        **fields,
    )


async def _write_me(
    input: UserCorrectionsAcceptInput,
    offer: UserCorrectionOffer,
    repo: str,
    owner: str,
    value: Any,
    memory_type: Any,
) -> UserCorrectionsAcceptOutput:
    """The caller's own pinned row at their `me` key; a repeat of the same value restates
    it."""
    from server.memory.app.write import handle_memory_set

    key = uc.me_key(uc.offer_group(offer.offer_id), input.org, owner)
    tags = [uc.TAG, repo, "scope:person", fact_scope.person_tag(input.org, owner)]
    out = await handle_memory_set(
        _accepted_set(
            input, memory_key=key, memory_type=memory_type, value=value, tags=[t for t in tags if t]
        ),
        op=ACCEPT_OP,
    )
    return await _settled(input, key, out, owner)


async def _write_team(
    input: UserCorrectionsAcceptInput, offer: UserCorrectionOffer, repo: str, owner: str
) -> UserCorrectionsAcceptOutput:
    """The team row at the group's key, written only where the key is free: a key that
    holds other text (another author's row, a proposal, a hand-written row) or this text
    in a row that serves nothing (rejected, superseded) is never written over, and a key
    holding this text (a retry) is answered as it stands."""
    from server.memory.app.write import handle_memory_set

    key = uc.team_key(uc.offer_group(offer.offer_id))
    dates = ", ".join(s.at.isoformat() for s in offer.sessions)
    value = f"{offer.instruction} (the user corrected this in {offer.n} sessions: {dates})"
    async with pg_validation.published_reads(input.org, [input.namespace]):
        rows = await reads.rows_at_keys(input.org, input.namespace, [key])
    live = [r for r in rows if r["tombstoned_at"] is None]
    # A write held to the key, under any identity, takes it as that write committed would.
    waiting = pg.enabled() and bool(await pg_held.writes_held_to(input.org, input.namespace, [key]))
    if (
        waiting
        or any(r["content_sha256"] != served_content_sha256(value) for r in live)
        or (live and live[0]["status"] not in _RETRIED)
    ):
        return UserCorrectionsAcceptOutput(
            memory_key=key,
            reason="team_key_held",
            says=_SAYS["team_key_held"].format(key=key),
        )
    if live:
        # A retry: answered as the write that stored the row would have been, so a
        # duplicate pins the row it repeats.
        stored = MemorySetOutput(
            version=0, status=str(live[0]["status"]), duplicate_of=str(live[0]["duplicate_of"])
        )
        return await _settled(input, key, stored, owner)
    out = await handle_memory_set(
        _accepted_set(
            input,
            memory_key=key,
            value=value,
            tags=[t for t in (uc.TAG, repo) if t],
            if_match_sha256="absent",
        ),
        op=ACCEPT_OP,
    )
    return await _settled(input, key, out, owner)


async def user_corrections_rate(org: str, namespace: str, weeks: int) -> UserCorrectionRate | None:
    """The namespace's corrections per 100 user turns and per session, by ISO week over
    the last `weeks`, oldest first. None before every replica keeps the events, and when
    the counts could not be read."""
    if not every_live_replica_at(uc.MIGRATION):
        return None
    first = _first_week(weeks)
    try:
        rows = await store.weekly_counts(org, namespace, _midnight(first))
    except Exception as e:  # noqa: BLE001 — memory.health answers without the rate
        degradations.partial("memory.health", "user_corrections_unread", e)
        log.warning("memory.health: user corrections of %s/%s unread: %s", org, namespace, e)
        return None
    by_week = {r["week"]: r for r in rows}
    series = []
    for i in range(weeks):
        start = first + timedelta(weeks=i)
        r = by_week.get(start, {})
        turns, sessions, corrections = (
            int(r.get(c) or 0) for c in ("turns", "sessions", "corrections")
        )
        series.append(
            UserCorrectionWeek(
                week=uc.iso_week(start),
                start=start,
                turns=turns,
                sessions=sessions,
                corrections=corrections,
                per_100_turns=round(100 * corrections / turns, 1) if turns else None,
                per_session=round(corrections / sessions, 2) if sessions else None,
            )
        )
    return UserCorrectionRate(counting=await counts_now(org, namespace), weeks=series)
