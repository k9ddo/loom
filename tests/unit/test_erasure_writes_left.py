"""A user erasure's scope is the rows filed under the user id; what the person wrote under
their own account is filed under another user id (usually `-`) and stays. `erasure.request`
and `erasure.status` of a user erasure name those memories by namespace
(`memories_written_left`), so an answer never reads as if nothing of the person were left
while their own writes are. The read on clickhouse-local, its Postgres form, and the
handlers over a stand-in for it."""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime
from typing import Any

import pytest

from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core import mode_steps, pg
from server.erasure.api.erasure import (
    ErasureRequestInput,
    ErasureRequestOutput,
    ErasureStatusInput,
    ErasureStatusOutput,
)
from server.erasure.app import handlers
from server.erasure.store import writes_left
from server.erasure.store.exports import Shown
from server.observability import degradations
from server.operations.base import Role
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

ORG = "adm"
USER = "ben@adm.test"
_AT = datetime(2026, 1, 2, tzinfo=UTC).replace(tzinfo=None)
_ID = "00000000-0000-4000-8000-000000000001"


# ============================================================
# The read
# ============================================================

# The person's tokens: one revoked after it wrote (a person leaving revokes every token
# they made before their erasure runs), and one made by it, which names the person in its
# lineage. (name, sa_subject, created_by, lineage, revoked)
_TOKEN = "sa:Ben-Agent-1a2b"
_CHILD = "sa:Ben-Child-3c4d"
_TOKENS = [
    ("ben-agent", _TOKEN, "Ben@ADM.test", ["Ben@ADM.test"], True),
    ("ben-child", _CHILD, _TOKEN, ["Ben@ADM.test", _TOKEN], False),
    ("ann-agent", "sa:ann-agent-9f9f", "ann@adm.test", ["ann@adm.test"], False),
]
# (namespace, agent, user_id, key, version, actor, tombstoned)
_ROWS = [
    # The person's own writes, filed under no user id: counted.
    ("team-x", "a", "-", "ben-team-1", 1, "human:ben@adm.test", False),
    ("team-x", "a", "-", "ben-team-2", 1, "human:Ben@ADM.test", False),
    # Deleted: its row and versions keep the text, so it is counted too.
    ("team-x", "a", "-", "gone", 1, "human:ben@adm.test", True),
    # Through a service-account token whose subject is the person's spelling: counted.
    ("team-y", "a", "-", "ci-note", 1, "process:ben@adm.test", False),
    # Through the person's revoked token, and through the token it made: counted.
    ("team-y", "a", "-", "agent-note", 1, f"process:{_TOKEN}", False),
    ("team-y", "a", "-", "child-note", 1, f"process:{_CHILD}", False),
    # Filed under the user id: the erasure's own scope, not counted here.
    ("team-x", "a", USER, "about-ben", 1, "human:ben@adm.test", False),
    # Written by someone else, by another person's token, or last rewritten by someone
    # else: not counted.
    ("team-x", "a", "-", "ann-note", 1, "human:ann@adm.test", False),
    ("team-y", "a", "-", "ann-agent-note", 1, "process:sa:ann-agent-9f9f", False),
    ("team-x", "a", "-", "taken-over", 1, "human:ben@adm.test", False),
    ("team-x", "a", "-", "taken-over", 2, "human:ann@adm.test", False),
    # A namespace hidden from the caller: not counted.
    ("vault", "a", "-", "secret", 1, "human:ben@adm.test", False),
]


class _Local:
    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_k: Any) -> list:
        values = ", ".join(
            f"('{ORG}', '{ns}', '{agent}', '{uid}', '-', '{key}', '\"v\"', {version},"
            f" '{actor}', {'now()' if gone else 'NULL'})"
            for ns, agent, uid, key, version, actor, gone in _ROWS
        )
        insert = (
            "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key,"
            f" value, version, actor, tombstoned_at) VALUES {values}"
        )
        tokens = ", ".join(
            f"('{ORG}', '{name}', '{sub}', '{by}', {lineage}, {'now()' if revoked else 'NULL'})"
            for name, sub, by, lineage, revoked in _TOKENS
        )
        made = (
            "INSERT INTO loom.service_accounts (org, name, sa_subject, created_by, lineage,"
            f" revoked_at) VALUES {tokens}"
        )
        return run([ddl("memory"), insert, ddl("service_accounts"), made], sql, params)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_read_counts_the_memories_the_person_wrote_outside_the_scope(monkeypatch) -> None:
    """Run on clickhouse-local: the heads, deleted ones included, written in any case by the
    person, a service account of the person's spelling or a token the person made, revoked
    or made below a token of theirs, filed under another user id, by namespace, less a
    hidden namespace. Fails when a deleted memory, a write through a revoked token or a
    write through a token the person's token made is left out."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    counts, truncated = asyncio.run(
        writes_left.memories_written_left(
            ORG, USER, [USER], shown=Shown(hidden=("vault",)), ch=_Local()
        )
    )
    assert counts == [("team-x", 3), ("team-y", 3)] and not truncated


def test_the_read_lists_at_most_its_bound_and_says_more_exist(monkeypatch) -> None:
    class _Many:
        async def query_all(self, sql, params=None, **_k):
            assert params["lim"] == writes_left.NAMESPACES_MAX + 1
            return [{"namespace": f"n{i:03d}", "n": 1} for i in range(params["lim"])]

    monkeypatch.setattr(pg, "enabled", lambda: False)
    counts, truncated = asyncio.run(
        writes_left.memories_written_left(ORG, USER, [USER], shown=Shown(), ch=_Many())
    )
    assert len(counts) == writes_left.NAMESPACES_MAX and truncated


def test_under_postgres_the_read_counts_the_authoritys_heads(monkeypatch) -> None:
    """Under the Postgres authority the person's tokens are read first, each creator on the
    column the server lowers and each lineage lowered in Python, as lowerUTF8 lowers them,
    then the heads are counted by the writer in their stored row, and the writes held for a
    later admission by theirs, a key once, with the same visibility; a user id Postgres
    cannot store sends nothing."""
    seen: list[tuple[str, tuple[object, ...]]] = []
    tokens = [
        {"sa_subject": "sa:mine", "created_by_folded": "bén@adm.test", "lineage": ["BÉN@adm.test"]},
        {
            "sa_subject": "sa:below",
            "created_by_folded": "sa:mine",
            "lineage": ["BÉN@adm.test", "sa:mine"],
        },
        # A lineage the statement's ASCII fold cannot rule out, which is another person's.
        {
            "sa_subject": "sa:theirs",
            "created_by_folded": "sa:other",
            "lineage": ["ÁNN@adm.test", "sa:other"],
        },
    ]

    async def _fetch(sql, *args):
        seen.append((sql, args))
        if "FROM loom.service_accounts" in sql:
            return tokens
        return [{"namespace": "team-x", "n": 2}]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", _fetch)
    spellings = [USER, "bén@adm.test"]
    counts, _ = asyncio.run(
        writes_left.memories_written_left(
            ORG, USER, [*spellings, "bad\x00"], shown=Shown(hidden=("vault",))
        )
    )
    assert counts == [("team-x", 2)]
    [(made, made_args), (sql, args)] = seen
    # Every token made by a spelling or below one, revoked or expired too.
    assert made == writes_left._PG_TOKENS_MADE and made_args == (ORG, spellings)
    assert "revoked_at" not in made and "expires_at" not in made
    assert "FROM loom.memory_current" in sql and "user_id <> $2" in sql
    assert "tombstoned_at" not in sql  # a deleted head keeps its text: it counts
    assert "regexp_replace(row->>'actor', '^(human:(user:)?|process:)', '')) = ANY($3)" in sql
    assert (
        "lower(row->>'actor') IN (SELECT lower('process:' || s) FROM unnest($5::text[]) AS s)"
        in sql
    )
    assert (
        "UNION SELECT namespace, agent, user_id, session_id, memory_key "
        "FROM loom.memory_held_writes WHERE org = $1 AND user_id <> $2 "
        "AND (lower(regexp_replace(actor, '^(human:(user:)?|process:)', '')) = ANY($3) "
        "OR lower(actor) IN (SELECT lower('process:' || s) FROM unnest($5::text[]) AS s)"
    ) in sql
    assert "AND verdict = 'held' AND NOT (namespace = ANY($6::text[]))" in sql
    assert sql.count("NOT (namespace = ANY($6::text[]))") == 2
    assert args[:6] == (
        ORG,
        USER,
        spellings,
        writes_left.NAMESPACES_MAX + 1,
        ["sa:mine", "sa:below"],
        ["vault"],
    )
    assert asyncio.run(writes_left.memories_written_left(ORG, "u\x00", ["u"], shown=Shown())) == (
        [],
        False,
    )
    assert len(seen) == 2


# ============================================================
# The handlers
# ============================================================


class _Left:
    """A stand-in for the read and the directory, recording what the read was asked."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.asked: list[tuple[str, str, list[str], Shown]] = []
        self.fail = False
        self.hidden: list[str] = ["vault"]

        async def read(org: str, user_id: str, spellings: list[str], *, shown: Shown):
            self.asked.append((org, user_id, spellings, shown))
            if self.fail:
                raise TimeoutError("read timed out")
            return [("team-x", 2)], False

        async def spellings(org: str, user_id: str) -> list[str]:
            return ["ben", user_id.lower()]  # sorted, as `folded_spellings`

        async def hidden(org: str) -> list[str]:
            return self.hidden

        async def collections(org: str) -> list[str]:
            return ["col-b", "col-a"]

        async def sources(org: str) -> tuple[list, bool]:
            return [], False

        monkeypatch.setattr(handlers.writes_left, "memories_written_left", read)
        monkeypatch.setattr(handlers, "folded_spellings", spellings)
        monkeypatch.setattr(handlers.auth_context, "org_wide_read_hidden", hidden)
        monkeypatch.setattr(handlers.auth_context, "readable_collections", collections)
        monkeypatch.setattr(handlers, "_sources_left", sources)


@pytest.fixture
def left(monkeypatch: pytest.MonkeyPatch):
    degradations.begin()
    set_current_auth(
        AuthInfo(
            subject="annadmin",
            org=ORG,
            namespaces=("*",),
            roles=(Role.ORG_ADMIN,),
            is_service_account=False,
        )
    )
    yield _Left(monkeypatch)
    set_current_auth(None)


def _row(scope_type: str, scope_value: str) -> dict[str, Any]:
    return {
        "id": _ID,
        "org": ORG,
        "scope_type": scope_type,
        "scope_value": scope_value,
        "requester": "annadmin",
        "status": "completed",
        "current_step": 99,
        "failure_reason": "",
        "requested_at": _AT,
        "completed_at": _AT,
        "residue_count": 0,
        "verified_at": _AT,
        "residue": "{}",
        "census": '{"loom.memory": 0}',
        "purge": False,
    }


async def _status(monkeypatch: pytest.MonkeyPatch, row: dict[str, Any]) -> ErasureStatusOutput:
    async def fetch(*_: Any, **__: Any) -> dict[str, Any]:
        return row

    async def authorize(*_: Any, **__: Any) -> bool:
        return True

    async def no_holds(*_: Any, **__: Any) -> dict:
        return {}

    monkeypatch.setattr(handlers.erasure_ledger, "fetch_request_status", fetch)
    monkeypatch.setattr(handlers, "_authorize_status_read", authorize)
    monkeypatch.setattr(handlers, "_hold_fields", no_holds)
    return await handlers.handle_erasure_status(ErasureStatusInput(erasure_id=_ID))


async def test_a_user_erasures_status_names_the_memories_the_person_wrote(
    monkeypatch: pytest.MonkeyPatch, left: _Left
) -> None:
    """Fails when the status of a completed user erasure says nothing of the person's own
    writes, or counts them in a namespace the caller may not read."""
    out = await _status(monkeypatch, _row("user_id", USER))
    assert [(m.namespace, m.memories) for m in out.memories_written_left or []] == [("team-x", 2)]
    assert out.memories_written_left_truncated is False
    [(org, user_id, writers, shown)] = left.asked
    # The user's spellings: the read finds the tokens made under any of them.
    assert (org, user_id, writers) == (ORG, USER, ["ben", USER])
    assert shown == Shown(hidden=("vault",), collections=("col-a", "col-b"))
    assert degradations.current() == []


@pytest.mark.parametrize("cause", ["read", "hidden", "tokens_uncopied"])
async def test_a_failed_read_answers_the_status_with_the_counts_null(
    monkeypatch: pytest.MonkeyPatch, left: _Left, cause: str
) -> None:
    """A read that fails, a hidden set that could not be read, or, under Postgres, a token
    table its upgrade has not copied yet answers null and notes it: never "none"."""
    if cause == "read":
        left.fail = True
    elif cause == "hidden":
        left.hidden = ["*"]
    else:

        async def uncopied(step: str) -> None:
            raise RuntimeError(f"{step} has not passed")

        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(mode_steps, "ready", uncopied)
    out = await _status(monkeypatch, _row("user_id", USER))
    assert out.memories_written_left is None and out.status == "completed"
    assert degradations.current() == ["erasure.status: memories_written_left_unread"]


async def test_another_scope_reads_nothing(monkeypatch: pytest.MonkeyPatch, left: _Left) -> None:
    out = await _status(monkeypatch, _row("namespace", "team-x"))
    assert out.memories_written_left == [] and left.asked == []


async def test_a_user_erasures_answer_names_the_memories_the_person_wrote(
    monkeypatch: pytest.MonkeyPatch, left: _Left
) -> None:
    """`erasure.request` of a user answers the counts beside the saga's outcome; another
    scope's answer holds none."""

    async def begin(input: ErasureRequestInput):
        return input, {}, _ID, _AT

    async def saga(**_: Any) -> ErasureRequestOutput:
        return ErasureRequestOutput(erasure_id=_ID, status="completed", steps=[], requested_at=_AT)

    async def nothing(*_: Any, **__: Any) -> bool:
        return True

    @contextlib.asynccontextmanager
    async def session():
        yield

    monkeypatch.setattr(handlers, "begin_erasure", begin)
    monkeypatch.setattr(handlers, "run_saga", saga)
    monkeypatch.setattr(handlers, "saga_session", session)
    monkeypatch.setattr(handlers.hold_waits, "require_holds_rollout", nothing)
    monkeypatch.setattr(handlers, "_admin_of_scope_namespace", nothing)
    monkeypatch.setattr(handlers.authz, "org_wide_admin", lambda *_a: True)
    out = await handlers.handle_erasure_request(
        ErasureRequestInput(org=ORG, scope_type="user_id", scope_value=USER, requester="a")
    )
    assert [(m.namespace, m.memories) for m in out.memories_written_left or []] == [("team-x", 2)]
    out = await handlers.handle_erasure_request(
        ErasureRequestInput(org=ORG, scope_type="namespace", scope_value="team-x", requester="a")
    )
    assert out.memories_written_left == [] and len(left.asked) == 1
