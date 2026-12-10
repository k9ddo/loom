"""The user-correction decision ops: an offer is a correction its author gave in two or
more sessions, offered to its author alone; accept pins the row that already states it or
writes one, for the caller or for the namespace; decline quiets it until a newer
correction; dismiss takes a correction out of every count and mark. CH-free."""

from __future__ import annotations

import inspect
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from server.core.errors import PreconditionFailedError
from server.core.hashing import served_content_sha256
from server.memory.api.models_crud import MemorySetOutput
from server.memory.api.models_user_corrections import (
    UserCorrectionsAcceptInput,
    UserCorrectionsDeclineInput,
    UserCorrectionsDismissInput,
    UserCorrectionsListInput,
    UserCorrectionsUndeclineInput,
)
from server.memory.app import user_corrections_ops as ops
from server.memory.app.search import user_contradicted
from server.memory.domain import fact_scope
from server.memory.domain import user_corrections as uc
from server.memory.store import user_corrections as store
from server.memory.store.rows import MemoryRow
from server.operations.base import Role

DANA = "human:dana@example.com"
EVE = "human:eve@example.com"
GROUP = "0123456789abcdef"
OFFER = f"uc_{GROUP}"
AT = datetime(2026, 11, 18, 10)
REPO = "repo:abc"


def _group(n: int = 2, **over: Any) -> dict[str, Any]:
    """One row of Q6: an open group with `n` sessions."""
    return {
        "group_key": GROUP,
        "n": n,
        "subject": "package_manager",
        "claim": "install with npm",
        "instruction": "use pnpm, not npm",
        "stated_key": "",
        "repo_tag": REPO,
        "reopened": 0,
        **over,
    }


def _session(i: int) -> dict[str, Any]:
    return {
        "group_key": GROUP,
        "session_id": f"S-{i}",
        "run_id": f"run-{i}",
        "at": AT.replace(day=i),
    }


class _Store:
    """The user-correction table as the ops read and write it: the open groups of each
    author, their sessions, accepts and the rows a rewrite reads; every insert kept."""

    def __init__(self) -> None:
        self.groups: dict[str, list[dict[str, Any]]] = {}
        self.sessions = [_session(3), _session(1)]
        self.accepted: dict[str, str] = {}
        self.rewrite: list[dict[str, Any]] = []
        self.rewrites: list[dict[str, Any]] = []
        self.inserted: list[dict[str, Any]] = []

    async def open_offers(self, org: str, namespace: str, author: str) -> list[dict[str, Any]]:
        assert (org, namespace) == ("o", "n")
        return self.groups.get(author, [])

    async def offer_sessions(
        self, org: str, namespace: str, author: str, groups: list[str]
    ) -> list[dict[str, Any]]:
        return [s for s in self.sessions if s["group_key"] in groups]

    async def accepted_key(self, org: str, namespace: str, author: str, group: str) -> str | None:
        return self.accepted.get(author)

    async def rows_to_rewrite(
        self, org: str, namespace: str, by: str, **kw: Any
    ) -> list[dict[str, Any]]:
        self.rewrites.append({"by": by, **kw})
        return list(self.rewrite)

    async def insert(self, rows: list[dict[str, Any]], **kw: Any) -> None:
        self.inserted.extend(rows)


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> _Store:
    t = _Store()
    for name in ("open_offers", "offer_sessions", "accepted_key", "rows_to_rewrite", "insert"):
        monkeypatch.setattr(store, name, getattr(t, name))

    async def goals(org: str, namespace: str, run_ids: list[str]) -> dict[str, str]:
        return {"run-3": "fix the\nimporter " + "x" * 200}

    async def unchanged(rows: list[dict[str, Any]]) -> None:
        return None

    monkeypatch.setattr(ops, "run_goals", goals)
    monkeypatch.setattr(ops, "blank_forgotten", unchanged)
    return t


def _caller(
    monkeypatch: pytest.MonkeyPatch,
    owner: str = DANA,
    *,
    admin: bool = False,
    narrowed: bool = False,
) -> list[Any]:
    asked: list[Any] = []

    async def row_in_scope(org: str, namespace: str, role: Any, **kw: Any) -> bool:
        asked.append((org, namespace, role, kw))
        return admin

    monkeypatch.setattr(ops, "row_in_scope", row_in_scope)
    monkeypatch.setattr(ops, "session_owner", lambda: owner)
    monkeypatch.setattr(ops, "request_narrowed", lambda: narrowed)
    monkeypatch.setattr(ops, "writer_actor", lambda: f"user:{owner}")
    return asked


# --- offers --------------------------------------------------------------------


async def test_two_sessions_one_offer(monkeypatch: pytest.MonkeyPatch, table: _Store) -> None:
    from server.memory.app.user_corrections_ops import handle_user_corrections_list

    _caller(monkeypatch)
    table.groups[DANA] = [_group()]

    async def weekly(*a: Any, **kw: Any) -> list[dict[str, Any]]:
        raise AssertionError("a session start's read of the offers reads no totals")

    async def counts_now(org: str, namespace: str) -> bool:
        return True

    monkeypatch.setattr(store, "weekly_counts", weekly)
    monkeypatch.setattr(ops, "counts_now", counts_now)
    out = await handle_user_corrections_list(
        UserCorrectionsListInput(org="o", namespace="n", offers_only=True)
    )
    (offer,) = out.offers
    assert (offer.offer_id, offer.n, offer.instruction) == (OFFER, 2, "use pnpm, not npm")
    # The newest sessions first, each with its run's goal on one line, cut to 80 characters.
    assert [(s.session_id, s.at.day) for s in offer.sessions] == [("S-3", 3), ("S-1", 1)]
    assert (
        offer.sessions[0].goal.startswith("fix the importer x")
        and len(offer.sessions[0].goal) == 80
    )
    assert offer.sessions[1].goal == "" and offer.reopened_at is None
    assert (out.events, out.corrections, out.turns) == ([], 0, 0)
    # Another author, and a token narrowed below the namespace, are offered nothing.
    _caller(monkeypatch, EVE)
    assert (
        await handle_user_corrections_list(
            UserCorrectionsListInput(org="o", namespace="n", offers_only=True)
        )
    ).offers == []
    _caller(monkeypatch, narrowed=True)
    assert (
        await handle_user_corrections_list(
            UserCorrectionsListInput(org="o", namespace="n", offers_only=True)
        )
    ).offers == []


def test_open_offers_needs_two_sessions_no_accept_and_a_correction_after_the_decline() -> None:
    """Q6 groups the author's corrections, never dismissed ones, and holds a group open
    while it has two sessions, no accept and a correction newer than its last decline. A
    decline an undecline rewrote is dismissed: the newest one's version is `reopened`."""
    sql = inspect.getsource(store.open_offers)
    assert "maxIf(version, kind = 'decline' AND dismissed = 1) AS reopened" in sql
    assert "HAVING {_OPEN_OFFERS_HAVING}" in sql
    assert store._OPEN_OFFERS_HAVING == "n >= 2 AND accepted = 0 AND last_correction > last_decline"
    assert "uniqExactIf(session_id, {live})" in sql and "dismissed = 0" in sql
    assert "author = {{author:String}}" in sql


async def test_goals_unread_leaves_the_offer(
    monkeypatch: pytest.MonkeyPatch, table: _Store
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]

    async def broken(*a: Any) -> dict[str, str]:
        raise RuntimeError("runs unread")

    monkeypatch.setattr(ops, "run_goals", broken)
    ((offer, repo),) = await ops._open_offers("o", "n", DANA, goals=True)
    assert [s.goal for s in offer.sessions] == ["", ""] and repo == REPO


async def test_an_undeclined_offer_says_when_it_was_reopened(
    monkeypatch: pytest.MonkeyPatch, table: _Store
) -> None:
    """Q6 answers the version of the newest decline an undecline rewrote: the plugin keys
    the item on it, so a reopened offer is shown again at the same count."""
    _caller(monkeypatch)
    table.groups[DANA] = [_group(reopened=1_795_000_000_123_456_789)]
    ((offer, _),) = await ops._open_offers("o", "n", DANA, goals=False)
    assert offer.reopened_at == datetime(2026, 11, 18, 11, 6, 40, 123456)


async def test_third_repeat_same_offer(monkeypatch: pytest.MonkeyPatch, table: _Store) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group(3)]
    ((offer, _),) = await ops._open_offers("o", "n", DANA, goals=False)
    assert (offer.offer_id, offer.n) == (OFFER, 3)


async def test_decline_quiet_until_new_correction(
    monkeypatch: pytest.MonkeyPatch, table: _Store
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    out = await ops.handle_user_corrections_decline(
        UserCorrectionsDeclineInput(org="o", namespace="n", offer_id=OFFER)
    )
    assert out.declined is True
    (row,) = table.inserted
    assert (row["kind"], row["author"], row["group_key"], row["subject"], row["repo_tag"]) == (
        "decline",
        DANA,
        GROUP,
        "package_manager",
        REPO,
    )
    # A capture's rows are version 1; a decision is newer than every one of them.
    assert row["version"] > 1 and row["claim"] == "" and row["instruction"] == ""
    # A second decline is a second row: Q6 compares the newest of them.
    await ops.handle_user_corrections_decline(
        UserCorrectionsDeclineInput(org="o", namespace="n", offer_id=OFFER)
    )
    assert table.inserted[1]["event_id"] != row["event_id"]
    # An id that is not the caller's open offer declines nothing.
    _caller(monkeypatch, EVE)
    out = await ops.handle_user_corrections_decline(
        UserCorrectionsDeclineInput(org="o", namespace="n", offer_id=OFFER)
    )
    assert (out.declined, out.reason) == (False, "not_found")


async def test_undecline_by_subject_or_offer_id(
    monkeypatch: pytest.MonkeyPatch, table: _Store
) -> None:
    _caller(monkeypatch)
    table.rewrite = [
        store.event_row(
            org="o", namespace="n", kind="decline", author=DANA, group_key=GROUP, event_id="d" * 32
        )
    ]
    out = await ops.handle_user_corrections_undecline(
        UserCorrectionsUndeclineInput(org="o", namespace="n", subject=OFFER)
    )
    assert out.undeclined == 1
    assert table.rewrites[-1] == {"by": "decline", "author": DANA, "subject": OFFER, "group": GROUP}
    (rewritten,) = table.inserted
    assert rewritten["dismissed"] == 1 and rewritten["version"] > 1
    await ops.handle_user_corrections_undecline(
        UserCorrectionsUndeclineInput(org="o", namespace="n", subject="package_manager")
    )
    assert table.rewrites[-1]["subject"] == "package_manager"
    table.rewrite = []
    assert (
        await ops.handle_user_corrections_undecline(
            UserCorrectionsUndeclineInput(org="o", namespace="n", subject="nothing")
        )
    ).undeclined == 0


def test_decisions_are_audited_with_ids_and_a_subject_digest() -> None:
    """`loom.audit_log` outlives an erasure of the events: an undecline keeps an offer id
    as sent and a subject, model output from the user's session text, as its digest."""
    from server.memory.api import ops_user_corrections
    from server.observability import audit

    subject = ops_user_corrections.user_corrections_undecline.audit_subject
    assert subject is not None

    def undecline(named: str, undeclined: int) -> dict[str, Any]:
        sent = UserCorrectionsUndeclineInput(org="o", namespace="n", subject=named)
        return subject(sent, {"undeclined": undeclined})

    assert undecline("use_internal_db01_host", 1) == {
        "subject": audit.digest("use_internal_db01_host"),
        "undeclined": 1,
    }
    assert undecline(OFFER, 0) == {"offer_id": OFFER, "undeclined": 0}
    # An id followed by a newline is a subject: the whole text must be the id.
    assert undecline(f"{OFFER}\n", 0) == {"subject": audit.digest(f"{OFFER}\n"), "undeclined": 0}
    for op in ops_user_corrections.OPERATIONS:
        if op.audit and op.audit_subject is None:
            # Shaped by `audit.input_subject`, which keeps a naming field as sent.
            assert "subject" not in op.input_model.model_fields, op.name


# --- dismiss -------------------------------------------------------------------


async def test_dismiss_permissions(monkeypatch: pytest.MonkeyPatch, table: _Store) -> None:
    """The author dismisses their own corrections, an admin anyone's; a narrowed token
    and an id nobody's rows hold answer not_found. A dismiss forgets the namespace's
    cached marks."""
    forgot: list[tuple[str, str]] = []
    monkeypatch.setattr(
        user_contradicted, "forget_namespace", lambda org, ns: forgot.append((org, ns))
    )
    event = store.event_row(
        org="o", namespace="n", kind="correction", author=EVE, event_id="e" * 32, version=1
    )
    table.rewrite = [event]

    asked = _caller(monkeypatch, DANA)
    out = await ops.handle_user_corrections_dismiss(
        UserCorrectionsDismissInput(org="o", namespace="n", event_id="e" * 32)
    )
    assert out.dismissed == 1
    assert table.rewrites[-1] == {"by": "event", "author": DANA, "events": ["e" * 32], "key": ""}
    # The admin check decides only whose rows are read: it never refuses the call.
    assert asked == [("o", "n", Role.ADMIN, {"hides_answer": False})]
    (rewritten,) = table.inserted
    assert (rewritten["dismissed"], rewritten["dismissed_by"]) == (1, f"user:{DANA}")
    assert rewritten["version"] > event["version"]
    assert forgot == [("o", "n")]

    _caller(monkeypatch, DANA, admin=True)
    await ops.handle_user_corrections_dismiss(
        UserCorrectionsDismissInput(org="o", namespace="n", memory_key="package_manager")
    )
    assert table.rewrites[-1] == {
        "by": "key",
        "author": None,
        "events": (),
        "key": "package_manager",
    }

    table.rewrite = []
    out = await ops.handle_user_corrections_dismiss(
        UserCorrectionsDismissInput(org="o", namespace="n", event_id="f" * 32)
    )
    assert (out.dismissed, out.reason) == (0, "not_found")

    _caller(monkeypatch, DANA, narrowed=True)
    reads = len(table.rewrites)
    out = await ops.handle_user_corrections_dismiss(
        UserCorrectionsDismissInput(org="o", namespace="n", event_id="e" * 32)
    )
    assert (out.dismissed, out.reason) == (0, "not_found") and len(table.rewrites) == reads


def test_dismiss_takes_exactly_one_target() -> None:
    with pytest.raises(ValueError):
        UserCorrectionsDismissInput(org="o", namespace="n")
    with pytest.raises(ValueError):
        UserCorrectionsDismissInput(org="o", namespace="n", event_id="e" * 32, memory_key="k")


async def test_replay_keeps_dismiss(monkeypatch: pytest.MonkeyPatch, table: _Store) -> None:
    """A capture writes version 1; the dismiss writes at the clock, so a replayed capture
    of the same turn loses to it in the ReplacingMergeTree."""
    _caller(monkeypatch)
    table.rewrite = [
        store.event_row(
            org="o", namespace="n", kind="correction", author=DANA, event_id="e" * 32, version=1
        )
    ]
    before = time.time_ns()
    await ops.handle_user_corrections_dismiss(
        UserCorrectionsDismissInput(org="o", namespace="n", event_id="e" * 32)
    )
    assert table.inserted[0]["version"] >= before


# --- accept --------------------------------------------------------------------


def _row(
    key: str, tags: list[str], value: str = "Use pnpm for every install.", **over: Any
) -> MemoryRow:
    return MemoryRow(
        memory_id="m-1",
        org="o",
        namespace="n",
        agent="claude-code",
        user_id="-",
        session_id="S-1",
        memory_key=key,
        memory_type="semantic",
        value=value,
        confidence=1.0,
        version=7,
        pinned=False,
        created_at=datetime(2026, 11, 1, tzinfo=UTC),
        expires_at=None,
        tags=tags,
        content_sha256="c" * 64,
        **over,
    )


class _Writes:
    """The memory ops an accept calls: the live rows at the stated key, the row read by
    id, the rows at the team key, and every pin and set with the answer each gives."""

    def __init__(self) -> None:
        self.live: list[dict[str, Any]] = []
        self.row: MemoryRow | None = None
        self.held: list[dict[str, Any]] = []
        self.pins: list[Any] = []
        self.sets: list[tuple[Any, str]] = []
        self.status = "stored"
        # More of the set's answer: a merge's `noop` and `memory_id`, a `duplicate_of`.
        self.answer: dict[str, Any] = {}
        self.refusal: Exception | None = None

    async def live_rows_for_key(self, input: Any, ch: Any) -> list[dict[str, Any]]:
        return self.live

    async def get_by_id(self, memory_id: str, **kw: Any) -> MemoryRow | None:
        return self.row if self.row is not None and self.row.memory_id == memory_id else None

    async def rows_at_keys(self, org: str, namespace: str, keys: list[str]) -> list[dict[str, Any]]:
        return self.held

    async def pin(self, input: Any) -> MemorySetOutput:
        if self.refusal is not None:
            raise self.refusal
        self.pins.append(input)
        return MemorySetOutput.model_construct(status=self.status)

    async def set(self, input: Any, *, op: str = "") -> MemorySetOutput:
        if self.refusal is not None:
            raise self.refusal
        self.sets.append((input, op))
        return MemorySetOutput.model_construct(status=self.status, **self.answer)


@pytest.fixture
def writes(monkeypatch: pytest.MonkeyPatch) -> _Writes:
    from server.memory.app import handlers, update, write

    w = _Writes()
    monkeypatch.setattr(update, "live_rows_for_key", w.live_rows_for_key)
    monkeypatch.setattr(ops.reads, "get_by_id", w.get_by_id)
    monkeypatch.setattr(ops.reads, "rows_at_keys", w.rows_at_keys)
    monkeypatch.setattr(handlers, "handle_memory_pin", w.pin)
    monkeypatch.setattr(write, "handle_memory_set", w.set)
    monkeypatch.setattr(ops, "get_client", lambda: None)
    return w


async def _accept(apply_to: str = "me", **kw: Any) -> Any:
    return await ops.handle_user_corrections_accept(
        UserCorrectionsAcceptInput(
            org="o", namespace="n", agent="claude-code", offer_id=OFFER, apply_to=apply_to, **kw
        )
    )


# The team row `_group()`'s accept writes.
TEAM_VALUE = "use pnpm, not npm (the user corrected this in 2 sessions: 2026-11-03, 2026-11-01)"


def _held(sha: str, status: str = "active", duplicate_of: str = "") -> dict[str, Any]:
    """A live row at the team key as `reads.rows_at_keys` answers it."""
    return {
        "tombstoned_at": None,
        "content_sha256": sha,
        "status": status,
        "duplicate_of": duplicate_of,
    }


def _stated(table: _Store, writes: _Writes, row: MemoryRow) -> None:
    table.groups[DANA] = [_group(stated_key=row.memory_key)]
    writes.live = [{"memory_id": row.memory_id}]
    writes.row = row


async def test_stated_offer_team_pins_no_second_row(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    _stated(table, writes, _row("package manager", []))
    out = await _accept("team")
    (pin,) = writes.pins
    # Pinned at its own identity, refused if it changed since it was read.
    assert (pin.memory_key, pin.session_id, pin.pinned, pin.if_match_sha256) == (
        "package manager",
        "S-1",
        True,
        "c" * 64,
    )
    assert writes.sets == []
    assert (out.memory_key, out.status, out.applied_to) == ("package manager", "pinned", "team")
    assert out.says == "Pinned package manager for everyone in n."
    (accept,) = table.inserted
    assert (accept["kind"], accept["memory_key"], accept["author"]) == (
        "accept",
        "package manager",
        DANA,
    )


async def test_stated_offer_me_writes_person_row(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    _stated(table, writes, _row("package manager", []))
    out = await _accept()
    assert writes.pins == []
    ((written, op),) = writes.sets
    key = uc.me_key(GROUP, "o", DANA)
    assert (written.memory_key, written.value, written.pinned, op) == (
        key,
        "Use pnpm for every install.",
        True,
        ops.ACCEPT_OP,
    )
    assert set(written.tags) == {uc.TAG, REPO, "scope:person", fact_scope.person_tag("o", DANA)}
    assert written.source_class == "derived"
    assert (out.memory_key, out.status, out.says) == (
        key,
        "stored",
        "Pinned for you: your sessions in this namespace get it at start.",
    )


async def test_stated_own_person_row(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    _stated(table, writes, _row("my editor", ["scope:person", fact_scope.person_tag("o", DANA)]))
    out = await _accept()
    assert [p.memory_key for p in writes.pins] == ["my editor"] and writes.sets == []
    assert out.says.startswith("Pinned for you")
    # For the team, the person row stays as it is and the team row is written.
    table.inserted.clear()
    out = await _accept("team")
    assert len(writes.pins) == 1
    ((written, _),) = writes.sets
    assert written.memory_key == uc.team_key(GROUP) == out.memory_key


async def test_stated_scoped_row_team_writes_team_row(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    _stated(table, writes, _row("staging url", ["scope:session"]))
    await _accept("team")
    assert writes.pins == []
    ((written, _),) = writes.sets
    assert written.memory_key == uc.team_key(GROUP) and written.if_match_sha256 == "absent"
    assert written.value == TEAM_VALUE
    assert "scope:person" not in written.tags


@pytest.mark.parametrize(
    "live", [[], [{"memory_id": "m-1"}, {"memory_id": "m-2"}]], ids=["gone", "ambiguous"]
)
async def test_stated_key_missing_or_ambiguous_writes_new_row(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes, live: list[dict[str, Any]]
) -> None:
    _caller(monkeypatch)
    _stated(table, writes, _row("package manager", []))
    writes.live = live
    await _accept()
    ((written, _),) = writes.sets
    assert (written.memory_key, written.value) == (uc.me_key(GROUP, "o", DANA), "use pnpm, not npm")
    assert writes.pins == []


async def test_stated_other_person_row_not_pinned(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    _stated(
        table,
        writes,
        _row("their editor", ["scope:person", fact_scope.person_tag("o", EVE)], value="vim"),
    )
    for apply_to in ("me", "team"):
        await _accept(apply_to)
    assert writes.pins == []
    # Never their words: the instruction is the value.
    assert [w.value for w, _ in writes.sets][0] == "use pnpm, not npm"
    assert all("vim" not in str(w.value) for w, _ in writes.sets)


async def test_two_authors_accept_me_keep_two_rows(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    table.groups = {DANA: [_group()], EVE: [_group()]}
    for owner in (DANA, EVE):
        _caller(monkeypatch, owner)
        await _accept()
    keys = [w.memory_key for w, _ in writes.sets]
    assert keys == [uc.me_key(GROUP, "o", DANA), uc.me_key(GROUP, "o", EVE)] and keys[0] != keys[1]
    assert all(k.startswith(f"{uc.KEY_PREFIX}{GROUP}_") for k in keys)
    assert uc.team_key(GROUP) == f"{uc.KEY_PREFIX}{GROUP}"


async def test_team_accept_refuses_held_key(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.held = [_held("f" * 64)]
    out = await _accept("team")
    key = uc.team_key(GROUP)
    assert (out.reason, out.memory_key) == ("team_key_held", key)
    assert out.says.startswith(f"The team already has {key} with other text")
    assert writes.sets == [] and table.inserted == []


async def test_team_accept_refuses_a_key_a_write_is_held_to(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    """Under the Postgres authority a write held to the team key, under any identity, takes
    it as that write committed would."""
    from contextlib import asynccontextmanager

    from server.memory.app.search import pg_validation

    asked: list[Any] = []

    @asynccontextmanager
    async def published_reads(*_: Any, **__: Any) -> Any:
        yield

    async def writes_held_to(org: str, namespace: str, keys: list[str]) -> list[dict[str, Any]]:
        asked.append((org, namespace, keys))
        return [{"agent": "other", "user_id": "u9", "session_id": "-", "memory_key": keys[0]}]

    monkeypatch.setattr(pg_validation, "published_reads", published_reads)
    monkeypatch.setattr(ops, "pg", SimpleNamespace(enabled=lambda: True))
    monkeypatch.setattr(ops.pg_held, "writes_held_to", writes_held_to)
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    out = await _accept("team")
    assert (out.reason, out.memory_key) == ("team_key_held", uc.team_key(GROUP))
    assert asked == [("o", "n", [uc.team_key(GROUP)])]
    assert writes.sets == [] and table.inserted == []


async def test_the_team_key_is_read_inside_the_barrier(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    """Under the Postgres authority the team key's rows are read once ClickHouse holds
    every revision the namespace committed, sequentially while a write is recent: the
    store's read asks for no sequential consistency of its own there."""
    from contextlib import asynccontextmanager

    from server.memory.app.search import pg_validation

    events: list[str] = []

    @asynccontextmanager
    async def published_reads(org: str, namespaces: list[str], *a: Any, **k: Any) -> Any:
        events.append(f"barrier {org} {namespaces}")
        yield
        events.append("barrier ends")

    async def rows_at_keys(org: str, namespace: str, keys: list[str]) -> list[dict[str, Any]]:
        events.append(f"read {keys}")
        return writes.held

    monkeypatch.setattr(pg_validation, "published_reads", published_reads)
    monkeypatch.setattr(ops.reads, "rows_at_keys", rows_at_keys)
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.held = [_held("f" * 64)]
    assert (await _accept("team")).reason == "team_key_held"
    assert events == ["barrier o ['n']", f"read {[uc.team_key(GROUP)]}", "barrier ends"]


@pytest.mark.parametrize("status", ["rejected", "superseded"])
async def test_team_accept_refuses_a_key_holding_this_text_in_a_row_that_serves_nothing(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes, status: str
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.held = [_held(served_content_sha256(TEAM_VALUE), status)]
    out = await _accept("team")
    assert (out.reason, out.memory_key) == ("team_key_held", uc.team_key(GROUP))
    assert writes.sets == [] and table.inserted == []


async def test_team_accept_retry_writes_accept_row(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.held = [_held(served_content_sha256(TEAM_VALUE))]
    out = await _accept("team")
    assert writes.sets == [] and out.reason == "" and out.says == "Pinned for everyone in n."
    (accept,) = table.inserted
    assert accept["memory_key"] == uc.team_key(GROUP)


async def test_a_me_write_merged_into_the_callers_own_row_pins_it(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    """The caller's own person row at another key already holds the words, and the offer
    names no stated memory: the write merges into it and leaves nothing at the `me` key,
    so the accept pins that row and records its key."""
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.status, writes.answer = "", {"noop": True, "memory_id": "m-1"}
    writes.row = _row("my editor", ["scope:person", fact_scope.person_tag("o", DANA)])
    out = await _accept()
    assert [p.memory_key for p in writes.pins] == ["my editor"]
    assert (out.memory_key, out.status, out.reason) == ("my editor", "pinned", "")
    assert out.says.startswith("Pinned for you")
    (accept,) = table.inserted
    assert accept["memory_key"] == "my editor"


async def test_a_team_write_stored_as_a_duplicate_pins_the_row_it_repeats(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.status, writes.answer = "duplicate", {"duplicate_of": "m-1"}
    writes.row = _row("package manager", [])
    out = await _accept("team")
    assert [p.memory_key for p in writes.pins] == ["package manager"]
    assert (out.memory_key, out.status) == ("package manager", "pinned")
    assert out.says == "Pinned package manager for everyone in n."
    assert [r["memory_key"] for r in table.inserted] == ["package manager"]


@pytest.mark.parametrize(
    "status, answer, reason",
    [
        ("", {"noop": True, "memory_id": ""}, "merged"),
        ("duplicate", {"duplicate_of": ""}, "duplicate"),
    ],
    ids=["merged_unreadable", "duplicate_unreadable"],
)
async def test_a_write_absorbed_by_a_row_the_caller_cannot_pin_records_no_accept(
    monkeypatch: pytest.MonkeyPatch,
    table: _Store,
    writes: _Writes,
    status: str,
    answer: dict[str, Any],
    reason: str,
) -> None:
    """A row outside the caller's read scope absorbed the write: the set names no id, so
    nothing is pinned, the answer says so and the offer stays open."""
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.status, writes.answer = status, answer
    out = await _accept()
    assert (out.reason, out.status, out.memory_key) == (reason, "", "")
    assert out.says == "Not pinned: another memory you cannot pin already holds it."
    assert writes.pins == [] and table.inserted == []


async def test_a_retried_team_accept_held_as_a_duplicate_pins_the_row_it_repeats(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    """The first accept's team row was stored as a duplicate and its accept row was not
    written: the retry pins the row the duplicate names and records the accept at its
    key, with no second write."""
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.held = [_held(served_content_sha256(TEAM_VALUE), "duplicate", duplicate_of="m-1")]
    writes.row = _row("package manager", [])
    out = await _accept("team")
    assert [p.memory_key for p in writes.pins] == ["package manager"] and writes.sets == []
    assert (out.memory_key, out.status, out.reason) == ("package manager", "pinned", "")
    assert out.says == "Pinned package manager for everyone in n."
    assert [r["memory_key"] for r in table.inserted] == ["package manager"]


async def test_accept_twice_answers_already_accepted(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    first = await _accept()
    # An accepted group is no offer any more (Q6), and Q12 names the key it wrote.
    table.groups[DANA] = []
    table.accepted[DANA] = first.memory_key
    again = await _accept()
    assert (again.reason, again.memory_key) == ("already_accepted", first.memory_key)
    assert again.says == f"Already accepted as {first.memory_key}."
    assert len(writes.sets) == 1
    # The accept row's id is stable, so a retried accept row replaces the first.
    assert table.inserted[0]["event_id"] == uc.decision_id("o", "n", DANA, GROUP, "accept")


async def test_accept_team_under_review_rule(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.status = "proposed"
    out = await _accept("team")
    assert out.status == "proposed"
    assert out.says == (
        "Proposed for everyone in n: it serves nothing until an admin of n accepts it in the "
        "dashboard under Review queue → Proposals."
    )


@pytest.mark.parametrize(
    "refusal, reason",
    [
        (PreconditionFailedError("held by m-1"), "PRECONDITION_FAILED"),
        (
            HTTPException(409, detail={"code": "PINNED_CONFLICT", "message": "pinned by m-1"}),
            "PINNED_CONFLICT",
        ),
        (HTTPException(409, detail="held by m-1"), "CONFLICT"),
    ],
    ids=["loom_error", "coded_detail", "no_code"],
)
async def test_accept_stated_key_holds_fact(
    monkeypatch: pytest.MonkeyPatch,
    table: _Store,
    writes: _Writes,
    refusal: Exception,
    reason: str,
) -> None:
    """A refused write is answered with the code the wire names the refusal by, and with
    none of its message."""
    _caller(monkeypatch)
    _stated(table, writes, _row("package manager", []))
    writes.refusal = refusal
    out = await _accept("team")
    assert (out.reason, out.memory_key) == (reason, "")
    assert "m-1" not in out.model_dump_json()
    assert table.inserted == [], "a refused write records no accept: the offer stays open"


@pytest.mark.parametrize(
    "failure",
    [RuntimeError("store away"), HTTPException(503, detail={"code": "BACKEND_UNAVAILABLE"})],
    ids=["unexpected", "not_now"],
)
async def test_accept_raises_a_server_failure(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes, failure: Exception
) -> None:
    _caller(monkeypatch)
    table.groups[DANA] = [_group()]
    writes.refusal = failure
    with pytest.raises(type(failure)):
        await _accept()
    assert table.inserted == []


async def test_accept_other_author_not_found(
    monkeypatch: pytest.MonkeyPatch, table: _Store, writes: _Writes
) -> None:
    table.groups[DANA] = [_group()]
    _caller(monkeypatch, EVE)
    out = await _accept()
    assert (out.reason, out.memory_key, out.says) == ("not_found", "", "")
    assert writes.sets == [] and table.inserted == []
    # A narrowed token reads no event: not found, and no accept is looked up.
    _caller(monkeypatch, DANA, narrowed=True)
    table.accepted[DANA] = "k"
    assert (await _accept()).reason == "not_found"


# --- the skill -------------------------------------------------------------------


def test_skill_names_user_corrections() -> None:
    """The memory skill tells the agent a correction is counted and offered, and keeps
    the knowledge correction for a fact already there."""
    from server.core.paths import REPO_ROOT

    for rel in (
        "integrations/claude-code-plugin/skills/loom-memory/SKILL.md",
        "server/transport/served_skills/loom-memory/SKILL.md",
    ):
        text = " ".join(Path(REPO_ROOT, rel).read_text().split())
        assert (
            "When the user corrects you, fix the work: Loom counts it as a user correction" in text
        ), rel
        assert "offers a pin once it repeats" in text, rel
        assert "changed by a knowledge correction (`knowledge.corrections.open`" in text, rel
