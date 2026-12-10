"""Holding a write instead of refusing it, under the Postgres authority.

The `memory.set` and `memory.update_by_id` ops (never an in-process caller of the write
path, which needs its commit) hold a write that failed in one of two ways: its embedder did
not answer (ProviderUnavailableError, after its retries or with this server's retries past
their share: a write calls no other model), or its admission check reached
`pg_admission_deadline_ms` (memory.set's only), its verdict still moving
(AdmissionDeadlineError) or the commits it must measure not yet in ClickHouse
(AdmissionBehindError). The write is stored in `loom.memory_held_writes` (`pg_held.hold`)
and answers `admission: "held"` with its `held_id`; reads serve what the key held before,
and `memory.held_status` answers what became of it. A write that is not held answers the
error it failed with; which writes are never held:
docs/architecture/storage-authority.md#held-writes.
"""

from __future__ import annotations

import dataclasses
import json
from typing import Any

from server.auth.authz import row_in_scope
from server.auth.context import current_auth
from server.auth.jwt import AuthInfo
from server.core import instances, pg
from server.core.errors import PreconditionFailedError, ProviderUnavailableError
from server.core.hashing import sha256_value
from server.core.principals import USER, principal_id
from server.identity.app.namespace_autoregister import ownerless_advisory
from server.identity.app.policy_gate import gate_row
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import row_in_read_scope
from server.memory.api.models_crud import (
    MemoryHeldStatusInput,
    MemoryHeldStatusOutput,
    MemorySetInput,
    MemorySetOutput,
    MemoryUpdateByIdInput,
    MemoryUpdateByIdOutput,
)
from server.memory.app import provenance as app_provenance
from server.memory.app.pg_admission import AdmissionBehindError
from server.memory.store import MemoryRow, pg_held, pg_publish
from server.memory.store.pg_memory import AdmissionDeadlineError
from server.memory.store.rows import identity_key, row_field
from server.operations.base import Role
from server.settings import settings

# What a write may be held on; any other failure, another contention included, answers its
# own error. memory.update_by_id reaches no deadline: it is held on its embedder only.
HOLDABLE: tuple[type[Exception], ...] = (
    AdmissionDeadlineError,
    AdmissionBehindError,
    ProviderUnavailableError,
)

_ADVICE = "held_advice"


def note_advice(error: Exception, advisories: list[str]) -> None:
    """Keep on `error`, for the held answer, the advisories its failed pass earned: the
    review rule's, and those of the type the classify hook resolved."""
    setattr(error, _ADVICE, advisories)


def _hold_reason(error: Exception) -> str:
    return "embedder_unreachable" if isinstance(error, ProviderUnavailableError) else "deadline"


# The number of the ClickHouse migration at which a build admits the held writes and its
# commits supersede or carry them (`<number>_memory_held_admission.sql`, which has no
# statement); tests/unit/test_held_admission.py ties it to the file.
ADMISSION_MIGRATION = 306


def holding() -> bool:
    """Whether this deployment holds new writes: the Postgres authority, with both bounds
    above 0, once every live replica runs `ADMISSION_MIGRATION` (an older one's commits
    neither supersede nor carry held writes as this build's do, its memory.clear for one; an
    unread fleet holds nothing). The admission runs either way, so bounds at 0 drain the
    table."""
    return (
        pg.enabled()
        and settings.pg_held_writes_per_namespace > 0
        and settings.pg_held_writes_per_org > 0
        and instances.every_live_replica_at(ADMISSION_MIGRATION)
    )


def claims_of(auth: AuthInfo | None) -> dict[str, Any]:
    """`auth`'s claims as a hold stores them, as the token carried them: what the admission
    checks again (its grants, its revocation by token, session, subject or parent, and the
    signing key it was verified with); none with auth off. The key's identity is sealed
    under the root secret: an HMAC key's fingerprint is a hash of the key."""
    if auth is None:
        return {}
    claims = dataclasses.asdict(auth)
    signing = claims["signing_authority"]
    claims["signing_authority"] = pg_held.sealed_signing(signing) if signing else None
    return claims


def _checkable(auth: AuthInfo | None) -> bool:
    """Whether the admission can check `auth` again as the verifier checked its token: not
    for an on-behalf call whose trusted caller is an end user, since the call keeps no
    record of the issuer that signed that token (`gateway.effective_auth` moves the caller
    to `impersonated_by`, where an end user's own token names its issuer)."""
    return auth is None or not principal_id(auth.impersonated_by, USER)


def _round_trips(input: MemorySetInput | MemoryUpdateByIdInput) -> bool:
    """False when a field holds NaN or infinity, which JSON cannot keep: the stored
    request would not be the write its hash names."""
    try:
        json.dumps(input.model_dump(), default=str, allow_nan=False)
    except ValueError:
        return False
    return True


async def has_held_write(row: Any) -> bool:
    """Under the Postgres authority, whether a write is held to the key of `row`, a memory
    row or a write's input, under its identity."""
    if not pg.enabled():
        return False
    org, namespace, agent, user_id, session_id, key = identity_key(row)
    return bool(await pg_held.held_keys((org, namespace, agent, user_id, session_id), [key]))


async def refuse_condition_over_held(row: Any) -> None:
    """A write conditioned on the hash of the head at `row`'s key (that head, or a
    memory.set's input) answers 409 while a write is held to that key under `row`'s
    identity (`has_held_write`): committed first, the held write could fail the condition,
    which cannot be judged before its verdict."""
    if await has_held_write(row):
        raise PreconditionFailedError(
            f"a write held to this key for user_id {row_field(row, 'user_id')!r} waits for "
            "its admission: send this write again once memory.get of the key as that user "
            "answers no held_version",
            reason="held_write",
        )


async def hold_set(input: MemorySetInput, error: Exception) -> MemorySetOutput:
    """Hold `input`, a memory.set that failed with `error`, or raise `error` when it
    cannot be held: one whose op committed a revision before the failure is not. Text an
    erasure refused raises that refusal instead (`pg_held.hold`)."""
    if (
        not holding()
        or input.dry_run
        or input.if_match_sha256
        or input.pinned
        or pg_publish.committed_in_watch()
        or not _round_trips(input)
        or not _checkable(current_auth())
    ):
        raise error
    sha = sha256_value(input.value)
    # As a committed answer carries them (`note_advice`); stored with the answer, so a
    # retry replays them.
    advisories = getattr(error, _ADVICE, [])
    if ownerless := ownerless_advisory(input.org, input.namespace):
        advisories = [*advisories, ownerless]
    answer = MemorySetOutput(
        version=0,
        namespace=input.namespace,
        memory_key=input.memory_key,
        content_sha256=sha,
        admission="held",
        advisories=advisories,
    )
    write = pg_held.HeldWrite(
        key=identity_key(input),
        operation="memory.set",
        request=input.model_dump(mode="json"),
        principal=claims_of(current_auth()),
        actor=app_provenance.writer_actor(),
        source_class=app_provenance.set_source_class(input),
        content_sha256=sha,
        reason=_hold_reason(error),
    )
    held = await pg_held.hold(write, answer.model_dump(mode="json"))
    if held is None:
        raise error
    answer.held_id = held
    return answer


async def hold_update_by_id(
    input: MemoryUpdateByIdInput, head: MemoryRow, error: Exception
) -> MemoryUpdateByIdOutput:
    """Hold `input`, a memory.update_by_id of `head` that failed with `error`, under
    `head`'s key, or raise `error` when it cannot be held. A conditional update is not
    held, as a conditional memory.set is not: its condition is about the head now; nor is
    one that sends no value, whose text the hold's refusal check would not see. Text an
    erasure refused raises that refusal instead (`pg_held.hold`)."""
    if (
        not holding()
        or input.if_match_sha256
        or input.value is None
        or pg_publish.committed_in_watch()
        or not _round_trips(input)
        or not _checkable(current_auth())
    ):
        raise error
    sha = sha256_value(input.value)
    answer = MemoryUpdateByIdOutput(updated=False, content_sha256=sha, admission="held")
    # The reviser's actor, as a committed revision stamps it; a caller's revision keeps the
    # row's class.
    actor = app_provenance.writer_actor(fallback=head.actor)
    source_class = str(head.source_class or "")
    write = pg_held.HeldWrite(
        key=identity_key(head),
        operation="memory.update_by_id",
        request=input.model_dump(mode="json"),
        principal=claims_of(current_auth()),
        actor=actor,
        source_class=source_class,
        content_sha256=sha,
        reason=_hold_reason(error),
        over_version=int(head.version),
    )
    held = await pg_held.hold(write, answer.model_dump(mode="json"))
    if held is None:
        raise error
    answer.held_id = held
    return answer


async def handle_memory_held_status(input: MemoryHeldStatusInput) -> MemoryHeldStatusOutput:
    """What became of a held write. Addressed by an org-wide id: a write outside the
    caller's namespaces or its read scope answers as one that does not exist, and the
    rules of the write's namespace judge the call, whose ledger row is filed there."""
    row = await pg_held.status(input.org, input.held_id) if pg.enabled() else None
    if row is None or not row_in_read_scope(request_scope(), row["user_id"], row["session_id"]):
        return MemoryHeldStatusOutput(found=False)
    if not await row_in_scope(input.org, row["namespace"], Role.VIEWER, files_row=True):
        return MemoryHeldStatusOutput(found=False)
    await gate_row("memory.held_status")
    revision = row["revision"] or {}
    return MemoryHeldStatusOutput(
        found=True,
        held_id=row["held_id"],
        status=row["verdict"],
        namespace=row["namespace"],
        memory_key=row["memory_key"],
        operation=row["operation"],
        content_sha256=row["content_sha256"],
        reason=row["reason"],
        held_at=row["held_at"],
        decided_at=row["verdict_at"],
        memory_id=str(revision.get("memory_id") or ""),
        version=int(revision.get("version") or 0),
        detail=row["detail"],
    )
