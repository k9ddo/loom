"""memory.move — rename a key, leaving the old key readable.

Deleting keys a running agent still reads breaks it: its exact-key `memory.get` answers
`found: false` and the agent falls back to its own storage. A move is a rename that keeps
the old key answering. It is a duplicate the caller declared: the destination is written
through the real `memory.set` path and the SOURCE row gains a version with
`status='duplicate'` and `duplicate_of` = the destination's memory_id — exactly the shape a
hash-collapsed duplicate has (search and list hide it, `memory.get(follow: true)` serves the
canonical), so every reader that already understands duplicates understands a move.

The upstream notes (`server.memory.app.upstream`) read across a move. The watched edges
out of the old key, what the moved row rests on, are copied to the new key with their
write times and declaring authors, every author's row of an edge, and leave the old key
only with its last live row. An edge into the new key itself is not copied, since a key
never links to itself, and still leaves the old key with the others. The
edges into the old key belong to the rows resting on it and stay: the rule follows the
source's `duplicate_of` to the destination. When either kind of edge exists, or a marked
move wrote the source (a later version of it no longer carries the marker), the
destination's trace ends in the lineage marker naming the source row
(`delete_marks.move_trace`), so the rule reads the source's history as the moved row's own
and the move neither raises nor settles a note; a row with none has no note to keep. A
destination write that merged into a row the store already held stores nothing at the new
key, so it carries no edge.

A requirement, hypothesis, experiment or decision row's kind status and set-aside tags go
with it: the destination holds the source's, never the caller's nor those of a row its
writer already holds at the new key. A set-aside decision's destination trace carries
memory.set_aside's prefix (`delete_marks.SET_ASIDE_TRACE`), which marks a version where a
decision's set-aside state changes. An experiment's live evidence edges move as its
watched edges do, unlisted in the answer, so the hypotheses it assessed keep their
status, now naming the new key: the source's retirement, written after the copies,
recomputes them (`lifecycle`'s hook). The edges into a moved hypothesis stay at the old
key.
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

import server.memory.store as memory_repo
from server.core import governance_journal, org_quota
from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.core.errors import ChecksRequiredError, LoomServerError, ValidationError
from server.core.hashing import served_content_sha256
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import WHOLE_NAMESPACE, row_in_read_scope
from server.memory.api.models_crud import MemorySetInput
from server.memory.api.models_move import CarriedEdge, MemoryMoveInput, MemoryMoveOutput
from server.memory.app import conflicts as _conflicts
from server.memory.app import handlers as _mem
from server.memory.app import held_writes, kind_status, upstream, webhooks
from server.memory.app import ops as _ops
from server.memory.app import set_chunks as _set_chunks
from server.memory.app import write as write_mod
from server.memory.app.kind_records import require_kinds_open
from server.memory.domain import lock as _lock
from server.memory.domain import provenance as _prov
from server.memory.domain import review_policy
from server.memory.domain.delete_marks import (
    carried_trace,
    move_trace,
    moved_from,
    set_aside_trace,
)
from server.memory.domain.memory_types import KIND_TYPES, is_searchable_type
from server.memory.domain.record_kinds import (
    EVIDENCE_RELATIONS,
    RESERVED,
    SET_ASIDE,
    holds_reserved,
    is_reserved,
    state_writer,
)
from server.memory.domain.resolved_head import stale_hash_refusal
from server.memory.domain.upstream import WATCHED, counted
from server.memory.domain.webhook_events import memory_change
from server.memory.store import operator_edges, upstream_reads
from server.memory.store.rows import serves_unread_text, version_over

if TYPE_CHECKING:
    from server.memory.store import MemoryRow

log = logging.getLogger(__name__)

_PREVIEW_CHARS = 200
_SECOND = timedelta(seconds=1)


def _refuse(status: int, code: str, message: str, **extra: Any) -> HTTPException:
    return HTTPException(status_code=status, detail={"code": code, "message": message, **extra})


def _value_text(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, default=str)


async def _load_source(input: MemoryMoveInput) -> MemoryRow:
    """The live source row, or the refusal the contract names: 400 on a
    self-move, 404 when the key is missing or tombstoned, 409
    ALREADY_REDIRECTED when it is already a duplicate (a second move of the
    same key), 409 PRECONDITION_FAILED on a hash mismatch or while a write is held to the
    key (`held_writes.refuse_condition_over_held`)."""
    if input.from_key == input.to_key:
        raise _refuse(400, "SAME_KEY", "from_key and to_key are the same key")
    identity = memory_repo.Identity(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        user_id=input.user_id,
        session_id=input.session_id,
    )
    # fresh: a move right after the set that wrote the key must see it.
    source = await memory_repo.get_by_key(
        identity, input.from_key, fresh=True, strong=True, scope=WHOLE_NAMESPACE
    )
    if source is None or source.tombstoned_at is not None:
        raise _refuse(404, "NOT_FOUND", f"no live row under {input.from_key!r}")
    if str(source.status or "") == "duplicate":
        raise _refuse(
            409,
            "ALREADY_REDIRECTED",
            f"{input.from_key!r} already redirects to another row; move that row instead",
            duplicate_of=str(source.duplicate_of or ""),
        )
    if input.if_match_sha256:
        await held_writes.refuse_condition_over_held(source)
        current = served_content_sha256(source.value)
        if current != input.if_match_sha256:
            raise stale_hash_refusal(source, current)
    return source


def _carries_state(source: MemoryRow) -> bool:
    """A kind row holding reserved tags (kind status, set-aside and decision people), which
    its destination keeps."""
    return source.memory_type in KIND_TYPES and holds_reserved(source.tags or ())


def _set_aside_decision(set_input: MemorySetInput) -> bool:
    """The destination is a decision that carries set-aside tags."""
    return set_input.memory_type == "decision" and any(
        t.startswith(SET_ASIDE) for t in set_input.tags
    )


def _destination_input(input: MemoryMoveInput, source: MemoryRow) -> Any:
    """The memory.set that writes the destination: the source's columns
    unless an override says otherwise, under the source row's own identity
    (a rename stays with the row's writer). `source_class` is carried only
    when the source's class is one a caller may declare (external / imported
    / derived); the server stamps every other class from the token and the
    op, so an `asserted` source lands `asserted` again. The reserved tags (kind status,
    set-aside and decision people) are the source's own when it is a kind row
    (`_carries_state`), else none; never the caller's. Raises the 422 of a write where
    the value to carry is a string the source does not hold (`serves_unread_text`)."""
    from server.core.errors import AuthInsufficientError
    from server.memory.domain.proposal_review import pending_review

    if pending_review(source):
        raise AuthInsufficientError("An unreviewed proposal must be reviewed before it is moved")
    if input.value is None and serves_unread_text(source):
        raise write_mod.nested_value_refusal()
    source_class = str(getattr(source, "source_class", "") or "")
    tags = list(source.tags or []) if input.tags is None else list(input.tags)
    state = [t for t in source.tags if t.startswith(RESERVED)] if _carries_state(source) else []
    tags = [*(t for t in tags if not is_reserved(t)), *state]
    return MemorySetInput(
        org=source.org,
        namespace=source.namespace,
        agent=source.agent,
        user_id=source.user_id,
        session_id=source.session_id,
        run_id=input.run_id,
        memory_key=input.to_key,
        memory_type=input.memory_type or source.memory_type,
        value=source.value if input.value is None else input.value,
        tags=tags,
        entities=list(source.entities or []) if input.entities is None else list(input.entities),
        confidence=float(source.confidence),
        # A row an older build restored from a delete_version tombstone still holds its
        # marker, which no write may carry; the move's row drops it, as the row builder does.
        source_trace=carried_trace(source.source_trace),
        source_class=source_class if source_class in _prov.CALLER_DECLARABLE else None,
        source_resource_id=input.source_resource_id or (source.source_resource_id or ""),
        valid_at=input.valid_at if input.valid_at is not None else source.valid_at,
        valid_to=source.valid_to,
        pinned=bool(source.pinned),
        char_limit=source.char_limit,
        sensitivity=str(getattr(source, "sensitivity", "") or ""),  # type: ignore[arg-type]
        classify=False,
    )


@dataclass(frozen=True, slots=True)
class _EdgeMove:
    """What a move does with the watched edges of its keys: whether the destination
    carries the lineage marker, the edge rows written at the new key before the source is
    retired and the removals written at the old key after it, and the fields of the same
    names it answers (`MemoryMoveOutput`)."""

    marked: bool = False
    copies: tuple[dict[str, Any], ...] = ()
    removals: tuple[dict[str, Any], ...] = ()
    edges_carried: tuple[CarriedEdge, ...] = ()
    edges_refreshed: tuple[CarriedEdge, ...] = ()
    old_edges_kept: bool = False
    rows_sharing_edges: int = 0


async def _edge_move(source: MemoryRow, to_key: str, ch: Any) -> _EdgeMove:
    """The edges' part of the move, read before the destination is written: the counted
    edges out of the old key and an experiment's live evidence edges, with them the edges
    the new key stores and the rows of both keys. With no other live row left at the old
    key, the edges it carries are removed from it. With no counted edge out of it, the
    destination is marked only to keep a chain the rule follows (`_keeps_chain`). The
    answer lists the counted edges alone."""
    org, namespace, from_key = source.org, source.namespace, source.memory_key
    relations = WATCHED | EVIDENCE_RELATIONS if source.memory_type == "experiment" else WATCHED
    out_rows = await operator_edges.watched_edge_rows(
        org, namespace, from_key, relations=relations, ch=ch
    )
    # `watched_edge_rows` reads every column `ops.edge_row` writes but these two.
    head = {"org": org, "namespace": namespace}
    rows = [{**head, **r} for r in out_rows]
    out = [r for r in rows if counted(operator_edges.as_edge(r))]
    # The hypotheses an experiment assessed keep their status under its new key.
    evidence = [
        r for r in rows if r["relation"] in EVIDENCE_RELATIONS and r["tombstoned_at"] is None
    ]
    if not out and not evidence:
        return _EdgeMove(marked=await _keeps_chain(source, ch))
    stored, read = await asyncio.gather(
        operator_edges.watched_edge_rows(org, namespace, to_key, relations=relations, ch=ch),
        upstream.read_keys(org, namespace, [from_key, to_key], scope=WHOLE_NAMESPACE),
    )
    copies, carried, refreshed = _copies([*out, *evidence], stored, to_key)
    now = datetime.now(UTC)
    writer = (source.agent, source.user_id, source.session_id)
    # An edge belongs to the key pair, so every writer's row at the old key keeps it; the
    # answer counts only the rows at the new key the caller may read.
    kept = any(i[:3] != writer for i in upstream.live_identities(read, from_key, now))
    scope = request_scope()
    sharing = sum(
        1
        for i in upstream.live_identities(read, to_key, now)
        if i[:3] != writer and row_in_read_scope(scope, i[1], i[2])
    )
    removed = naive_utc_now()
    removals = (
        []
        if kept
        else [{**r, "created_at": removed, "tombstoned_at": removed} for r in (*out, *evidence)]
    )
    return _EdgeMove(
        marked=bool(out) or await _keeps_chain(source, ch),
        copies=copies,
        removals=tuple(removals),
        edges_carried=carried,
        edges_refreshed=refreshed,
        old_edges_kept=kept and bool(out),
        rows_sharing_edges=sharing if out else 0,
    )


async def _keeps_chain(source: MemoryRow, ch: Any) -> bool:
    """Whether a row with no edge out of its key is moved with the marker: a row rests on
    the old key, or a marked move wrote the source. The marker is on that move's version
    alone (a verify or a pin since drops it), so the source's history is read for it."""
    if moved_from(source.source_trace) is not None:
        return True
    org, namespace, key = source.org, source.namespace, source.memory_key
    # Only the versions' move markers are read: no state.
    into, (versions, _) = await asyncio.gather(
        operator_edges.edges_into(org, namespace, [key], ch=ch),
        upstream_reads.ladder_versions(
            org, namespace, [key], scope=WHOLE_NAMESPACE, states=False, ch=ch
        ),
    )
    mine = str(source.memory_id)
    return any(map(counted, into)) or any(
        v.moved_from for v in versions.get(key, []) if v.memory_id == mine
    )


def _copies(
    out: list[dict[str, Any]], stored: list[dict[str, Any]], to_key: str
) -> tuple[tuple[dict[str, Any], ...], tuple[CarriedEdge, ...], tuple[CarriedEdge, ...]]:
    """The old key's edge rows `out`, every author's, copied to `to_key`, each with its
    write time and author; every watched edge as the answer lists it, once; and those of
    them written later than their own write time. An edge any author holds live at the new
    key is left as it is. One into `to_key` is neither copied nor listed: a key never
    links to itself. Where the new key stores a newer row of the same author (a removal),
    the copy is written one second after it, or the removal would outrank it."""
    at_new = {(str(r["to_key"]), str(r["relation"]), str(r["author"])): r for r in stored}
    live_at_new = {(t, rel) for (t, rel, _), r in at_new.items() if r["tombstoned_at"] is None}
    copies = []
    carried: dict[tuple[str, str], CarriedEdge] = {}
    refreshed: dict[tuple[str, str], CarriedEdge] = {}
    for r in out:
        edge = (str(r["to_key"]), str(r["relation"]))
        if edge[0] == to_key:
            continue
        present = edge in live_at_new
        listed = None
        if r["relation"] in WATCHED:
            listed = carried.setdefault(
                edge,
                CarriedEdge(
                    from_key=to_key, to_key=edge[0], relation=r["relation"], already_present=present
                ),
            )
        if present:
            continue
        written = r["created_at"]
        there = at_new.get((*edge, str(r["author"])))
        if there is not None and there["created_at"] >= written:
            written = there["created_at"] + _SECOND
            if listed is not None:
                refreshed.setdefault(edge, listed)
        copies.append({**r, "from_key": to_key, "created_at": written})
    return tuple(copies), tuple(carried.values()), tuple(refreshed.values())


async def _redirect_source(source: MemoryRow, dest_id: str, ch: Any) -> None:
    """The redirect: a new version of the SOURCE row with `status='duplicate'` and
    `duplicate_of` = the destination, every other column carried forward (the builder + the
    typed insert). The search mirror is re-emitted with the same status so the dense leg's own
    predicate hides the row before the sort (the `dedup_collapse` pattern); the source's
    verbatim chunks are tombstoned. Both fail-open: the loom.memory version is the record of
    the move."""
    now = naive_utc_now()
    row = memory_repo.build_memory_version_row(
        source,
        version=version_over(source),
        status="duplicate",
        duplicate_of=dest_id,
        updated_at=now,
    )
    await memory_repo.insert_versions_over_heads([row], [source], ch=ch, exact=True)
    # The source key now reads as a redirect to the destination.
    await webhooks.announce([("memory.revised", row)])
    try:
        mirror = await memory_repo.embedding_mirror_for_keys(
            source.org, source.namespace, [source.memory_key], ch=ch
        )
        mine = [
            r
            for r in mirror
            if (str(r.get("agent")), str(r.get("user_id")), str(r.get("session_id")))
            == (source.agent, source.user_id, source.session_id)
        ]
        await memory_repo.restamp_embedding_rows(
            mine, status="duplicate", version=row["version"], ch=ch
        )
    except Exception as e:  # noqa: BLE001 — the move stands
        log.warning(
            "memory.move: mirror restamp failed for %s (non-fatal): %s", source.memory_key, e
        )
    if is_searchable_type(source.memory_type):
        await _set_chunks.tombstone_row_chunks_fail_open(source, ch=ch)


async def _tombstone_source(source: MemoryRow, dest_id: str) -> None:
    """`keep_redirect: false` — the delete path, which carries the mirror and
    the chunk tombstones itself. The tombstone names the destination in
    `duplicate_of`, as the redirect does, so the upstream rule follows the row
    to its new key."""
    version = version_over(source)
    with governance_journal.not_journalled("memory.move"):
        await _mem._write_tombstone_row(source, version=version, exact=True, moved_to=dest_id)
    try:
        with governance_journal.not_journalled("memory.move"):
            await _mem._retire_derived(source, version=version, op="memory.move")
    finally:
        if await webhooks.announce([("memory.tombstoned", memory_change(source, version))]):
            _mem.note_webhook_shape()


async def _destination_id(set_out: Any, set_input: Any, source: MemoryRow) -> str:
    """The destination row's memory_id: memory.set's (on a `merge`, the row the write
    merged into), or the live row under the key when the merge names no row. Never the
    source's own: retired into itself, the row would be hidden from every read, or
    deleted, with nothing written in its place."""
    dest_id = str(getattr(set_out, "memory_id", "") or "")
    if not dest_id:
        identity = memory_repo.Identity(
            org=set_input.org,
            namespace=set_input.namespace,
            agent=set_input.agent,
            user_id=set_input.user_id,
            session_id=set_input.session_id,
        )
        dest = await memory_repo.get_by_key(
            identity, set_input.memory_key, fresh=True, strong=True, scope=WHOLE_NAMESPACE
        )
        if dest is None:
            raise _refuse(
                409,
                "DESTINATION_NOT_WRITTEN",
                f"memory.set left no live row under {set_input.memory_key!r}; "
                "the source is unchanged",
            )
        dest_id = str(dest.memory_id)
    if dest_id == str(source.memory_id):
        raise LoomServerError(
            f"the write of {set_input.memory_key!r} answered the row under "
            f"{source.memory_key!r} itself; the source is unchanged"
        )
    return dest_id


async def handle_memory_move(input: MemoryMoveInput) -> MemoryMoveOutput:
    if input.agent == "*":
        raise ValidationError("memory.move needs a concrete agent, not '*'")
    source = await _load_source(input)
    # A redirect changes the source row's lifecycle, not its value; a
    # `no_delete` lock permits it, `read_only` does not. The delete path
    # asserts its own action.
    if input.keep_redirect:
        _lock.assert_unlocked(source, "value", op="memory.move")
    else:
        _lock.assert_unlocked(source, "delete", op="memory.move")
    set_input = _destination_input(input, source)
    if input.dry_run:
        return MemoryMoveOutput(
            from_key=input.from_key,
            to_key=input.to_key,
            redirected=False,
            dry_run=True,
            memory_type=str(set_input.memory_type),
            # a high value is read by key only, through an audited read
            value_preview=""
            if source.sensitivity == "high"
            else _value_text(set_input.value)[:_PREVIEW_CHARS],
            sensitivity=source.sensitivity,
        )
    if _carries_state(source):
        # The destination writes reserved tags, which wait until no build that drops them
        # serves. Writing none needs no gate.
        await require_kinds_open()
    ch = get_client()
    edges = await _edge_move(source, input.to_key, ch)
    trace = set_input.source_trace
    if edges.marked:
        trace = move_trace(trace, str(source.memory_id), source.memory_key)
    if _set_aside_decision(set_input):
        # The destination sets the decision aside at the new key, so it carries the prefix
        # that marks such a version (`SET_ASIDE_TRACE`).
        trace = set_aside_trace(trace)
    if trace != set_input.source_trace:
        set_input._trace = trace
    try:
        # Without a redirect the source is deleted next: the move adds no head, so it
        # is admitted whatever the org holds.
        # The destination is served or the move is refused: the source is retired for it.
        # A rename is one fact under a new key: the write is not judged against the
        # row it replaces. Its reserved tags replace those of a row the writer already
        # holds at the new key, which belong to that row's claim.
        with (
            org_quota.retiring(0 if input.keep_redirect else 1),
            review_policy.replacing(),
            _conflicts.renaming(source.memory_key),
            state_writer(RESERVED),
            # A moved hypothesis keeps the status it carries.
            kind_status.caller_sets_status(),
        ):
            set_out = await write_mod.handle_memory_set(set_input)
    except ChecksRequiredError as e:
        # The request named a row, not a value: the hash of a `high` row stays unserved.
        e.mark_value_carried(False)
        raise
    dest_id = await _destination_id(set_out, set_input, source)
    if set_out.noop:
        # Merged into a row the store held: the write stored no row at the new key to
        # carry the edges or the marker, so the old key keeps its edges and the source
        # reads as departed.
        edges = _EdgeMove(old_edges_kept=bool(edges.edges_carried))
    # The copies land before the source is retired and the old key's edges go after it:
    # a move that fails between them leaves the source live and resting on its edges.
    if edges.copies:
        await _ops.link_edge(*edges.copies)
    if input.keep_redirect:
        await _redirect_source(source, dest_id, ch)
    else:
        await _tombstone_source(source, dest_id)
    if edges.removals:
        await _ops.link_edge(*edges.removals)
    return MemoryMoveOutput(
        from_key=input.from_key,
        to_key=input.to_key,
        redirected=bool(input.keep_redirect),
        memory_id=dest_id,
        version=int(getattr(set_out, "version", 0) or 0),
        content_sha256=str(getattr(set_out, "content_sha256", "") or ""),
        advisories=list(getattr(set_out, "advisories", []) or []),
        memory_type=str(set_input.memory_type),
        edges_carried=list(edges.edges_carried),
        edges_refreshed=list(edges.edges_refreshed),
        old_edges_kept=edges.old_edges_kept,
        rows_sharing_edges=edges.rows_sharing_edges,
    )
