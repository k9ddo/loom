"""memory.verify — attestation bound to content, actor decided by the token.

The state is derived, never stored: human/process while the attested hash
equals the live hash, stale once the content moves, none when never attested.
The handler writes one full version row (every column carried forward) for
every attestation, and nothing for a revoke of a row that has none.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi import HTTPException

from server.auth import authz
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import AuthInsufficientError, PreconditionFailedError
from server.core.hashing import sha256_value_json
from server.memory.api.models_crud import MemoryVerifyInput, MemoryVerifyOutput
from server.memory.app import after_write
from server.memory.app import verify as mv
from server.memory.domain import trust
from server.memory.store import MEMORY_PERSISTED_COLS, MemoryRow
from server.operations.base import Role
from tests.unit.single_user import NOT_LOCAL, NOT_THE_USER, from_peer, serve

_NOW = datetime(2026, 9, 11, 12, 0, 0)


def _sha(value: Any) -> str:
    return sha256_value_json(json.dumps(value, default=str))


def _row(**over: Any) -> MemoryRow:
    base: dict[str, Any] = {
        "memory_id": "11111111-1111-1111-1111-111111111111",
        "org": "o",
        "namespace": "ns",
        "agent": "claude-code",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "deploy_window",
        "memory_type": "semantic",
        "value": "Tue and Thu only; never Friday.",
        "confidence": 1.0,
        "version": 100,
        "pinned": False,
        "created_at": _NOW - timedelta(days=2),
        "expires_at": None,
    }
    base.update(over)
    return MemoryRow(**base)


def _token(subject: str, sa: bool = False, allowed: bool = True) -> AuthInfo:
    """A flat WRITER token of org "o" whose claim names `ns` when allowed."""
    return AuthInfo(
        subject=subject,
        org="o",
        namespaces=("ns",) if allowed else ("elsewhere",),
        roles=(Role.WRITER,),
        is_service_account=sa,
    )


def past_expiry(row: MemoryRow) -> bool:
    return row.expires_at is not None and to_naive_utc(row.expires_at) <= naive_utc_now()


class _CH:
    def __init__(self) -> None:
        self.inserted: list[tuple[str, list[dict[str, Any]]]] = []

    async def insert(
        self, table: str, rows: list[dict[str, Any]], settings: dict[str, Any] | None = None
    ) -> None:
        self.inserted.append((table, rows))


_GRANTS: dict[tuple[str, str, str], Role] = {}


@pytest.fixture(autouse=True)
def _clear_auth(monkeypatch: pytest.MonkeyPatch):
    """No namespace is restricted; grants come from `_GRANTS`."""

    async def _plain(org: str, ns: str) -> bool:
        return False

    async def _grant(org: str, ns: str, subject: str) -> Role | None:
        return _GRANTS.get((org, ns, subject))

    monkeypatch.setattr(authz, "may_be_restricted", _plain)
    monkeypatch.setattr(authz, "_lookup_grant", _grant)
    _GRANTS.clear()
    set_current_auth(None)
    yield
    set_current_auth(None)
    _GRANTS.clear()


def _wire(monkeypatch: pytest.MonkeyPatch, row: MemoryRow | None) -> _CH:
    from server.memory import store as memory_repo

    async def _by_id(memory_id: str, *, org: str | None = None, **kw: Any) -> MemoryRow | None:
        assert kw.get("strong")  # the attestation is built from this row
        return row if row is not None and memory_id == row.memory_id else None

    async def _by_key(identity: Any, key: str, **kw: Any) -> MemoryRow | None:
        assert kw.get("strong")
        if row is None or key != row.memory_key:
            return None
        # As the store's keyed read: a row past its expiry is hidden from a read that
        # asks for none.
        return None if not kw.get("include_expired", True) and past_expiry(row) else row

    async def _holders(org: str, memory_id: str, *, strong: bool) -> list[str]:
        assert strong  # an attestation acts on the holder it finds
        return [row.namespace] if row is not None and memory_id == row.memory_id else []

    monkeypatch.setattr(memory_repo, "get_by_id", _by_id)
    monkeypatch.setattr(memory_repo, "namespaces_of_id", _holders)
    monkeypatch.setattr(memory_repo, "get_by_key", _by_key)
    ch = _CH()

    async def head_versions(*args: Any, **kw: Any) -> list[dict[str, Any]]:
        # The head read is the one PREWHERE read that is not the refusal policy read.
        if "PREWHERE" not in args[0] or "loom.memory_refusals" in args[0]:
            return []
        return [] if row is None else [memory_repo.build_memory_version_row(row)]

    monkeypatch.setattr(ch, "query_all", head_versions, raising=False)
    monkeypatch.setattr(mv, "get_client", lambda: ch)
    return ch


# ---------------- state derivation ----------------


def test_state_is_derived_against_the_live_hash() -> None:
    sha = _sha("v1")
    assert trust.verification_state("", "", sha) == "none"
    assert trust.verification_state("human:alice", sha, sha) == "human"
    assert trust.verification_state("process:ci", sha, sha) == "process"
    # content moved after the attestation → stale, not silently still verified
    assert trust.verification_state("human:alice", sha, _sha("v2")) == "stale"
    # an attestation that cannot be confirmed confers nothing
    assert trust.verification_state("human:alice", sha, "") == "stale"
    assert trust.verification_state("human:alice", "", sha) == "stale"
    assert trust.verification_state("human:alice", "0", "0") == "stale"


def test_actor_kind_comes_from_the_token_kind() -> None:
    assert trust.actor_for("alice", is_service_account=False) == "human:alice"
    assert trust.actor_for("ci-bot", is_service_account=True) == "process:ci-bot"
    assert trust.is_valid_actor("human:x") and trust.is_valid_actor("process:y")
    assert not trust.is_valid_actor("agent/claude") and not trust.is_valid_actor("human:")


# ---------------- handler ----------------


@pytest.mark.asyncio
async def test_verify_writes_one_full_version_row_bound_to_content(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(_token("alice"))

    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="process:spoof")
    )

    assert out.found and out.changed
    assert out.verified_by == "human:alice"  # body's actor ignored under auth
    assert out.verification == "human"
    assert out.content_sha256 == _sha(row.value)
    assert out.version > row.version

    ((table, rows),) = ch.inserted
    assert table == "loom.memory" and len(rows) == 1
    new = rows[0]
    # every persisted column present — no silent zeroing under FINAL
    assert set(MEMORY_PERSISTED_COLS) <= set(new)
    assert new["verified_by"] == "human:alice"
    assert new["verified_sha256"] == _sha(row.value) == new["content_sha256"]
    assert new["verified_at"] is not None and new["version"] == out.version
    # untouched columns carried forward, not reset
    # A hand-built row has no stored text, so the version row
    # carries the bytes memory.set writes for the value — quoted, not raw
    assert new["memory_key"] == "deploy_window" and new["value"] == json.dumps(row.value)
    assert json.loads(new["value"]) == row.value
    assert new["pinned"] == 0 and new["confidence"] == 1.0


@pytest.mark.asyncio
async def test_service_account_attests_as_process(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _row()
    _wire(monkeypatch, row)
    set_current_auth(_token("ci-bot", sa=True))
    out = await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
    assert out.verified_by == "process:ci-bot" and out.verification == "process"


@pytest.mark.asyncio
async def test_dev_mode_requires_a_well_formed_actor(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    with pytest.raises(HTTPException) as ei:
        await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
    assert ei.value.status_code == 422 and ch.inserted == []
    with pytest.raises(HTTPException):
        await mv.handle_memory_verify(
            MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="claude")
        )
    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="human:dev")
    )
    assert out.verified_by == "human:dev"


@pytest.mark.asyncio
async def test_no_actor_422_names_process_actor(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the refusal an agent gets without sign-in or an actor names a `human:`
    actor, which a server with no single user records as given."""
    row = _row()
    _wire(monkeypatch, row)
    set_current_auth(None)
    with pytest.raises(HTTPException) as ei:
        await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
    message = ei.value.detail["message"]
    assert ei.value.status_code == 422
    assert "process:you" in message and "human:" not in message


@pytest.mark.asyncio
async def test_addressing_by_identity_and_key(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _row()
    _wire(monkeypatch, row)
    set_current_auth(_token("alice"))
    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", namespace="ns", agent="claude-code", memory_key="deploy_window")
    )
    assert out.found and out.verification == "human"
    with pytest.raises(HTTPException) as ei:
        await mv.handle_memory_verify(MemoryVerifyInput(org="o"))
    assert ei.value.status_code == 422


@pytest.mark.asyncio
async def test_not_found_and_forbidden(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(_token("alice"))
    assert (
        await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id="nope"))
    ).found is False
    set_current_auth(_token("intruder", allowed=False))
    # By org-wide id: a row the caller cannot reach answers exactly as a missing id
    # does — a 403 naming its namespace would confirm the id exists.
    foreign = await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
    assert foreign == MemoryVerifyOutput(found=False) and ch.inserted == []
    # By (namespace, key): refused before the lookup, whether or not the key exists.
    for key in (row.memory_key, "no_such_key"):
        with pytest.raises(HTTPException) as ei:
            await mv.handle_memory_verify(
                MemoryVerifyInput(org="o", namespace="ns", agent="claude-code", memory_key=key)
            )
        assert ei.value.status_code == 403
    assert ch.inserted == []


_REFUSED = {
    # Named in the claim, but a viewer: reading is not attesting.
    "viewer": AuthInfo(
        subject="alice", org="o", namespaces=("ns",), roles=(Role.VIEWER,), is_service_account=False
    ),
    # Flat WRITER, but its authoritative map says viewer on ns.
    "scoped-viewer": AuthInfo(
        subject="sa:bot",
        org="o",
        namespaces=("ns",),
        roles=(Role.WRITER,),
        is_service_account=True,
        ns_roles=(("ns", "viewer"),),
    ),
    # Another tenant, whose subject shares a name with a writer here.
    "other-tenant": AuthInfo(
        subject="bob", org="other", namespaces=("*",), roles=(Role.ADMIN,), is_service_account=False
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("who", sorted(_REFUSED))
async def test_attesting_needs_writer_on_the_rows_namespace(
    monkeypatch: pytest.MonkeyPatch, who: str
) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    _GRANTS[("o", "ns", "bob")] = Role.WRITER
    set_current_auth(_REFUSED[who])
    by_id = await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
    assert by_id == MemoryVerifyOutput(found=False)
    with pytest.raises(HTTPException) as ei:
        await mv.handle_memory_verify(
            MemoryVerifyInput(
                org="o", namespace="ns", agent="claude-code", memory_key="deploy_window"
            )
        )
    assert ei.value.status_code == 403
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_a_writer_grant_admits_a_token_that_does_not_name_the_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    _GRANTS[("o", "ns", "carol")] = Role.WRITER
    set_current_auth(_token("carol", allowed=False))
    out = await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
    assert out.found and out.changed and len(ch.inserted) == 1


@pytest.mark.asyncio
async def test_a_reverify_writes_a_fresh_attestation_and_edit_makes_it_stale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a repeat verify by the same actor writes nothing: its new `verified_at`
    is what clears an out-of-date mark from an event after the first attestation."""
    sha = _sha("Tue and Thu only; never Friday.")
    live = _row(
        verified_by="human:alice", verified_sha256=sha, verified_at=_NOW, content_sha256=sha
    )
    ch = _wire(monkeypatch, live)
    set_current_auth(_token("alice"))
    out = await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=live.memory_id))
    assert out.found and out.changed and out.verification == "human"
    ((_, (new,)),) = ch.inserted
    assert new["verified_by"] == "human:alice" and new["verified_sha256"] == sha
    assert new["verified_at"] > _NOW

    # the same attestation on a row whose content moved reads stale, and a
    # re-verify writes a fresh binding
    edited = _row(
        value="Fridays are fine now.",
        verified_by="human:alice",
        verified_sha256=sha,
        verified_at=_NOW,
    )
    ch = _wire(monkeypatch, edited)
    assert (
        trust.verification_state(edited.verified_by, edited.verified_sha256, _sha(edited.value))
        == "stale"
    )
    out = await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=edited.memory_id))
    assert out.changed and out.verification == "human" and out.content_sha256 == _sha(edited.value)
    assert ch.inserted[0][1][0]["verified_sha256"] == _sha(edited.value)


@pytest.mark.asyncio
async def test_revoke_clears_and_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    sha = _sha("Tue and Thu only; never Friday.")
    live = _row(verified_by="human:alice", verified_sha256=sha, verified_at=_NOW)
    ch = _wire(monkeypatch, live)
    set_current_auth(_token("someone-else"))
    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=live.memory_id, revoke=True)
    )
    assert out.changed and out.verification == "none" and out.verified_by == ""
    new = ch.inserted[0][1][0]
    assert new["verified_by"] == "" and new["verified_at"] is None and new["verified_sha256"] == ""

    ch = _wire(monkeypatch, _row())
    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=_row().memory_id, revoke=True)
    )
    assert out.found and out.changed is False and ch.inserted == []


# ---------------- the hash the caller read ----------------


def _record_mirrors(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, ...]]:
    """Record each scheduled embeddings mirror in place of running it."""
    scheduled: list[tuple[Any, ...]] = []

    def record(*args: Any, **kw: Any) -> None:
        scheduled.append(args)

    monkeypatch.setattr(mv, "_schedule_mirror", record)
    return scheduled


@pytest.mark.asyncio
async def test_another_hash_than_the_live_one_is_refused_and_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    scheduled = _record_mirrors(monkeypatch)
    set_current_auth(_token("alice"))
    live = mv.current_content_sha256(row)

    with pytest.raises(PreconditionFailedError) as ei:
        await mv.handle_memory_verify(
            MemoryVerifyInput(
                org="o", memory_id=row.memory_id, if_match_sha256=_sha("what alice read")
            )
        )

    assert ei.value.extra["current_sha256"] == live
    assert live not in ei.value.message
    assert ch.inserted == [] and scheduled == []


@pytest.mark.asyncio
async def test_a_refusal_on_a_high_row_carries_no_hash(monkeypatch: pytest.MonkeyPatch) -> None:
    """The refusal writes no audit row, so it serves nothing the audited read serves."""
    row = _row(sensitivity="high")
    ch = _wire(monkeypatch, row)
    scheduled = _record_mirrors(monkeypatch)
    set_current_auth(_token("alice"))

    with pytest.raises(PreconditionFailedError) as ei:
        await mv.handle_memory_verify(
            MemoryVerifyInput(
                org="o", memory_id=row.memory_id, if_match_sha256=_sha("what alice read")
            )
        )

    assert ei.value.extra["current_sha256"] == ""
    assert ch.inserted == [] and scheduled == []


@pytest.mark.asyncio
async def test_the_live_hash_is_refused_while_a_write_is_held_to_the_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres a write held to the key could fail the condition once committed: the
    attestation answers 409 `held_write` and writes nothing."""
    from types import SimpleNamespace

    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(_token("alice"))
    asked: list[Any] = []

    async def _held_keys(identity: Any, keys: list[str]) -> set[str]:
        asked.append((identity, keys))
        return set(keys)

    monkeypatch.setattr(mv.held_writes, "pg", SimpleNamespace(enabled=lambda: True))
    monkeypatch.setattr(mv.held_writes.pg_held, "held_keys", _held_keys)
    with pytest.raises(PreconditionFailedError) as refused:
        await mv.handle_memory_verify(
            MemoryVerifyInput(
                org="o", memory_id=row.memory_id, if_match_sha256=mv.current_content_sha256(row)
            )
        )
    assert refused.value.extra["reason"] == "held_write"
    assert asked == [(("o", "ns", "claude-code", "-", "-"), ["deploy_window"])]
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_the_live_hash_attests(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    scheduled = _record_mirrors(monkeypatch)
    set_current_auth(_token("alice"))

    out = await mv.handle_memory_verify(
        MemoryVerifyInput(
            org="o", memory_id=row.memory_id, if_match_sha256=mv.current_content_sha256(row)
        )
    )

    assert out.changed and out.verification == "human"
    ((table, rows),) = ch.inserted
    assert table == "loom.memory" and len(rows) == 1
    assert len(scheduled) == 1


@pytest.mark.asyncio
async def test_a_repeat_verify_still_checks_the_hash(monkeypatch: pytest.MonkeyPatch) -> None:
    """A repeat verify by the same actor writes too, so it is refused on a moved hash."""
    sha = _sha("Tue and Thu only; never Friday.")
    attested = _row(verified_by="human:alice", verified_sha256=sha, verified_at=_NOW)
    ch = _wire(monkeypatch, attested)
    set_current_auth(_token("alice"))

    with pytest.raises(PreconditionFailedError) as ei:
        await mv.handle_memory_verify(
            MemoryVerifyInput(
                org="o", memory_id=attested.memory_id, if_match_sha256=_sha("an earlier text")
            )
        )

    assert ei.value.extra["current_sha256"] == sha and ch.inserted == []


@pytest.mark.asyncio
async def test_a_revoke_checks_the_hash_when_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    sha = _sha("Tue and Thu only; never Friday.")
    attested = _row(verified_by="human:alice", verified_sha256=sha, verified_at=_NOW)
    ch = _wire(monkeypatch, attested)
    scheduled = _record_mirrors(monkeypatch)
    set_current_auth(_token("someone-else"))

    with pytest.raises(PreconditionFailedError):
        await mv.handle_memory_verify(
            MemoryVerifyInput(
                org="o",
                memory_id=attested.memory_id,
                revoke=True,
                if_match_sha256=_sha("an earlier text"),
            )
        )
    assert ch.inserted == [] and scheduled == []

    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=attested.memory_id, revoke=True, if_match_sha256=sha)
    )
    assert out.changed and out.verification == "none" and len(ch.inserted) == 1


@pytest.mark.asyncio
async def test_a_missing_row_answers_not_found_whatever_the_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(_token("alice"))
    missing = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id="nope", if_match_sha256=_sha("anything"))
    )
    assert missing == MemoryVerifyOutput(found=False)
    # A row the caller cannot write reads as missing: no 409 carries its hash.
    set_current_auth(_token("intruder", allowed=False))
    foreign = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=row.memory_id, if_match_sha256=_sha("anything"))
    )
    assert foreign == MemoryVerifyOutput(found=False) and ch.inserted == []


# ---------------- a row past its expiry ----------------


def _address(row: MemoryRow, by_id: bool) -> dict[str, str]:
    if by_id:
        return {"memory_id": row.memory_id}
    return {"namespace": row.namespace, "agent": row.agent, "memory_key": row.memory_key}


@pytest.mark.asyncio
@pytest.mark.parametrize("by_id", [True, False], ids=["by id", "by key"])
@pytest.mark.parametrize("revoke", [False, True], ids=["attest", "revoke"])
@pytest.mark.parametrize("read", ["live", "stale"])
async def test_a_row_past_its_expiry_reads_as_not_found(
    monkeypatch: pytest.MonkeyPatch, by_id: bool, revoke: bool, read: str
) -> None:
    """Fails when the op attests, revokes or answers 409 on a row `memory.get` no longer
    finds: nothing is written and no mirror is scheduled, whatever hash is sent."""
    sha = _sha("Tue and Thu only; never Friday.")
    row = _row(
        expires_at=naive_utc_now() - timedelta(seconds=1),
        verified_by="human:alice",
        verified_sha256=sha,
        verified_at=_NOW,
    )
    ch = _wire(monkeypatch, row)
    scheduled = _record_mirrors(monkeypatch)
    set_current_auth(_token("alice"))

    out = await mv.handle_memory_verify(
        MemoryVerifyInput(
            org="o",
            **_address(row, by_id),
            revoke=revoke,
            if_match_sha256=sha if read == "live" else _sha("an earlier text"),
        )
    )

    assert out == MemoryVerifyOutput(found=False)
    assert ch.inserted == [] and scheduled == []


@pytest.mark.asyncio
@pytest.mark.parametrize("by_id", [True, False], ids=["by id", "by key"])
async def test_a_row_with_a_later_expiry_attests(
    monkeypatch: pytest.MonkeyPatch, by_id: bool
) -> None:
    row = _row(expires_at=naive_utc_now() + timedelta(hours=1))
    ch = _wire(monkeypatch, row)
    scheduled = _record_mirrors(monkeypatch)
    set_current_auth(_token("alice"))

    out = await mv.handle_memory_verify(MemoryVerifyInput(org="o", **_address(row, by_id)))

    assert out.found and out.changed and out.verification == "human"
    ((table, rows),) = ch.inserted
    assert table == "loom.memory" and len(rows) == 1
    assert to_naive_utc(rows[0]["expires_at"]) == row.expires_at  # the expiry is carried
    assert len(scheduled) == 1


# ---------------- surfaces ----------------


def test_registered_audited_and_callable_by_name_over_mcp() -> None:
    from server.operations import toolsets
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_descriptions

    op = OPERATIONS_BY_NAME["memory.verify"]
    assert op.required_role.name == "WRITER" and op.audit is True and op.idempotent is True
    # A transport may fill `namespace` on a call by id: the handler authorizes, and a
    # token scoped to namespaces is admitted on its best namespace role.
    assert op.skip_namespace_authz is True and op.row_scoped is True
    assert "memory.verify" not in toolsets._MCP_HIDDEN_OPS
    assert "memory.verify" not in toolsets._MCP_CORE_OPS  # a human act, not a chat-loop verb
    assert "stale" in mcp_descriptions.TOOL_DESCRIPTIONS["memory.verify"]
    assert "if_match_sha256" in mcp_descriptions.TOOL_DESCRIPTIONS["memory.verify"]


def test_get_outputs_carry_the_derived_state() -> None:
    from server.memory.api.models_crud import MemoryGetByIdOutput, MemoryGetOutput, _MemoryListEntry

    for model in (MemoryGetOutput, MemoryGetByIdOutput):
        fields = model.model_fields
        assert {"verified_by", "verified_at", "verification"} <= set(fields)
        assert fields["verification"].default == "none"
    assert {"verified_by", "verification"} <= set(_MemoryListEntry.model_fields)


def test_persisted_columns_include_attestation_and_projection_matches() -> None:
    from server.memory import store as memory_repo

    for col in ("verified_by", "verified_at", "verified_sha256"):
        assert col in MEMORY_PERSISTED_COLS
        assert col in memory_repo._MEMORY_FINAL_PROJECTION
    r = _row(
        verified_by="human:x",
        verified_sha256="abc",
        verified_at=datetime.now(UTC).replace(tzinfo=None),
    )
    built = memory_repo.build_memory_version_row(r, version=1)
    assert built["verified_by"] == "human:x" and built["verified_sha256"] == "abc"


# ---------------- the answer waits for the durable insert only ----------------


@pytest.mark.asyncio
async def test_verify_answers_before_the_embeddings_mirror_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The attestation row is committed and the answer returns; the mirror
    into memory_embeddings (a FINAL read and a second committed insert) runs
    afterwards as an `after_write` task."""
    import asyncio

    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(_token("alice"))
    started = asyncio.Event()
    release = asyncio.Event()
    mirrored: list[tuple[str, bool, int, str]] = []

    async def slow_mirror(
        r: MemoryRow, *, verified: bool, version: int, content_sha256: str
    ) -> None:
        started.set()
        await release.wait()
        mirrored.append((r.memory_key, verified, version, content_sha256))

    monkeypatch.setattr(mv, "_mirror_verified_to_embeddings", slow_mirror)
    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="")
    )
    assert out.found and out.changed
    assert [t for t, _ in ch.inserted] == [
        "loom.memory"
    ]  # the durable insert, and the answer is back
    await asyncio.wait_for(started.wait(), 1.0)  # the mirror was scheduled…
    assert mirrored == []  # …and has not finished: the answer did not wait for it
    release.set()
    await after_write.drain()
    assert mirrored == [("deploy_window", True, out.version, out.content_sha256)]


@pytest.mark.asyncio
async def test_a_failing_mirror_never_fails_the_verify(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(_token("alice"))

    async def boom(r: MemoryRow, *, verified: bool, version: int, content_sha256: str) -> None:
        raise RuntimeError("embeddings unavailable")

    monkeypatch.setattr(mv, "_mirror_verified_to_embeddings", boom)
    out = await mv.handle_memory_verify(
        MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="")
    )
    assert out.changed and len(ch.inserted) == 1
    await after_write.drain()  # the failure is logged, not raised


async def test_the_mirror_re_emits_every_live_row_of_the_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One private row per embedding model is re-emitted whole with `verified` set,
    keeping the columns the verify input never carried (reinforcement, mention times)."""
    from server.memory.store import (
        EMBEDDING_PERSISTED_COLS,
        build_memory_version_row,
        reemit_embedding_rows_for_keys,
    )
    from server.memory.store.rows import identity_key

    expiry = _NOW + timedelta(hours=2)
    row = _row(expires_at=expiry)
    stored = [
        {
            **{c: v for c, v in EMBEDDING_PERSISTED_COLS.items()},
            "org": row.org,
            "namespace": row.namespace,
            "agent": row.agent,
            "user_id": row.user_id,
            "session_id": row.session_id,
            "memory_key": row.memory_key,
            "content_sha256": _sha(row.value),
            "scope": scope,
            "embedding_model": model,
            "embedding_dim": 2,
            "embedding": [0.5, 0.5],
            "last_reinforced_at": datetime(2026, 1, 2),
            "mentioned_at": datetime(2026, 1, 3),
            "expires_at": _NOW,
            "version": 7,
        }
        for scope, model in (("private", "m1"), ("private", "m2"))
    ]
    inserted: list[dict[str, Any]] = []

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            if "FROM loom.memory_refusals" in sql:
                return []
            if "FROM loom.memory FINAL" in sql:
                return [build_memory_version_row(row)]
            assert "FROM loom.memory_embeddings FINAL" in sql
            return [dict(r) for r in stored]

        async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
            assert table == "loom.memory_embeddings"
            inserted.extend(rows)
            stored[:] = rows

    ch = _CH()
    monkeypatch.setattr(mv, "get_client", lambda: ch)
    await mv._mirror_verified_to_embeddings(
        row, verified=True, version=123, content_sha256=_sha(row.value)
    )
    # Touch committed before verification, but its older mirror resumes afterward.
    key = identity_key(row)
    await reemit_embedding_rows_for_keys(
        [(key, {"expires_at": expiry, "version": 122})],
        ch=ch,
        of_content={key: _sha(row.value)},
    )
    assert [(r["scope"], r["embedding_model"]) for r in inserted] == [
        ("private", "m1"),
        ("private", "m2"),
    ]
    assert all(r["verified"] == 1 and r["version"] == 123 for r in inserted)
    assert all(r["expires_at"] == expiry for r in inserted)
    assert all(r["mentioned_at"] == datetime(2026, 1, 3) for r in inserted)


async def test_verify_mirror_does_not_attest_concurrently_edited_embedding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.store import EMBEDDING_PERSISTED_COLS

    row = _row()
    stored = {
        **EMBEDDING_PERSISTED_COLS,
        **{
            name: getattr(row, name)
            for name in ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
        },
        "content_sha256": _sha("concurrent edit"),
        "version": 101,
    }
    inserted: list[Any] = []

    class CH:
        async def query_all(self, sql: str, **kwargs: Any) -> list[dict[str, Any]]:
            return [stored]

        async def insert(self, table: str, rows: list[dict[str, Any]], **kwargs: Any) -> None:
            inserted.extend(rows)

    monkeypatch.setattr(mv, "get_client", lambda: CH())
    await mv._mirror_verified_to_embeddings(
        row, verified=True, version=123, content_sha256=_sha(row.value)
    )
    assert inserted == []


@pytest.mark.asyncio
async def test_the_local_single_user_attests_as_you(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the dashboard's verify (no actor, no token) on a single-user server only
    this machine reaches answers 422 instead of attesting as `human:you`, when the user
    can attest as another person (`human:dev`), or when `human:you` or a `process:`
    actor named explicitly no longer attests."""
    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(None)
    serve(monkeypatch)
    with from_peer():
        out = await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
        assert out.verified_by == "human:you" and out.verification == "human"
        written = len(ch.inserted)
        with pytest.raises(AuthInsufficientError):
            await mv.handle_memory_verify(
                MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="human:dev")
            )
        assert len(ch.inserted) == written
        for actor in ("human:you", "process:ci"):
            out = await mv.handle_memory_verify(
                MemoryVerifyInput(org="o", memory_id=row.memory_id, actor=actor)
            )
            assert out.verified_by == actor


@pytest.mark.asyncio
@pytest.mark.parametrize("peer", ["172.18.0.1", "", "127.0.0.1"])
async def test_the_container_stack_verifies_as_plain_auth_off(
    monkeypatch: pytest.MonkeyPatch, peer: str
) -> None:
    """Fails when the compose stack (port published on a loopback LOOM_BIND_HOST, uvicorn
    listening on LOOM_LISTEN_HOST 0.0.0.0) refuses a `human:` actor the host's CLI names,
    which reaches it through the Docker gateway: no single user exists there, and the
    body's actor attests as with auth off on any server."""
    row = _row()
    _wire(monkeypatch, row)
    set_current_auth(None)
    serve(monkeypatch, bind_host="127.0.0.1")
    monkeypatch.setenv("LOOM_LISTEN_HOST", "0.0.0.0")
    with from_peer(peer):
        out = await mv.handle_memory_verify(
            MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="human:dev")
        )
        assert out.verified_by == "human:dev"
        with pytest.raises(HTTPException) as ei:
            await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
        assert ei.value.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("posture", "peer"),
    [*((p, "127.0.0.1") for p in NOT_LOCAL), *(("local", h) for h in NOT_THE_USER.values())],
)
async def test_no_single_user_attestation_elsewhere(
    monkeypatch: pytest.MonkeyPatch, posture: str, peer: str
) -> None:
    """Fails when a verify without a token or an actor attests on a server others can
    reach or with sign-in on, or from another host or the MCP transport of a local one."""
    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(None)
    serve(monkeypatch, **NOT_LOCAL.get(posture, {}))
    with from_peer(peer), pytest.raises(HTTPException) as ei:
        await mv.handle_memory_verify(MemoryVerifyInput(org="o", memory_id=row.memory_id))
    assert ei.value.status_code == 422 and ch.inserted == []


@pytest.mark.asyncio
@pytest.mark.parametrize("peer", NOT_THE_USER.values())
async def test_a_named_person_attests_on_a_local_server_only_from_the_http_peer(
    monkeypatch: pytest.MonkeyPatch, peer: str
) -> None:
    """Fails when a call without a token from the MCP transport or another host of a local
    single-user server attests as a person by naming a `human:` actor, which would let an
    agent's tool connection verify what agents wrote. A `process:` actor still attests."""
    row = _row()
    ch = _wire(monkeypatch, row)
    set_current_auth(None)
    serve(monkeypatch)
    with from_peer(peer):
        for actor in ("human:you", "human:dev"):
            with pytest.raises(AuthInsufficientError):
                await mv.handle_memory_verify(
                    MemoryVerifyInput(org="o", memory_id=row.memory_id, actor=actor)
                )
        assert ch.inserted == []
        out = await mv.handle_memory_verify(
            MemoryVerifyInput(org="o", memory_id=row.memory_id, actor="process:ci")
        )
    assert out.verified_by == "process:ci" and out.verification == "process"
