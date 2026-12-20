"""Which writes keep no replay of their answer.

A keyed call of any op that is not read-only stores its answer for a resend under the
same key, so an op whose answer must not be stored declares `replays=False`: a resend
runs it again. These are the writes whose answer carries an invite link, a token, a
pending challenge, a source worker's work or budget share, a read under the caller's
access now, other orgs' rows, or a status that asks the caller to retry, and two admin
reads that are idempotent but keep no replay for the same reasons.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any, Literal, get_args, get_origin

import pytest

from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME

# The answer statuses that ask the caller to send the call again.
_RETRY_STATUSES = frozenset({"overloaded", "timeout"})


def _statuses(model: Any) -> set[str]:
    """The values a `status` Literal of an output model can take."""
    field = getattr(model, "model_fields", {}).get("status")
    return set(_literals(field.annotation)) if field is not None else set()


def _literals(annotation: Any) -> Iterator[str]:
    if get_origin(annotation) is Literal:
        yield from (a for a in get_args(annotation) if isinstance(a, str))
    else:
        for arg in get_args(annotation):
            yield from _literals(arg)


# Each write that runs again on a resend, and what its answer holds.
NO_REPLAY_WRITES = {
    "knowledge.source.push_configure": "a pending challenge",
    "knowledge.source.push_confirm": "a pending challenge",
    "knowledge.source.worker.claim": "work a source worker holds, kept out of every store",
    "knowledge.source.worker.put": "work a source worker holds, kept out of every store",
    "knowledge.source.worker.renew": "a share of an upstream budget that ends within seconds",
    "grants.invite": "an invite link",
    "org.scim.issue": "a token, kept out of every store",
    "assistant.ask": "a read under the caller's access now",
    "instance.export": "other orgs' rows",
    "instance.import": "other orgs' rows",
    "instance.absorb": "other orgs' rows",
    "knowledge.source.worker_enroll": "a status that asks for a retry",
    "knowledge.source.worker_link": "a status that asks for a retry",
    "knowledge.source.worker_preview": "a status that asks for a retry",
    "knowledge.source.worker_register": "a status that asks for a retry",
}


@pytest.mark.parametrize("name", sorted(NO_REPLAY_WRITES))
def test_a_write_whose_answer_must_not_be_stored_runs_again(name: str) -> None:
    op = OPERATIONS_BY_NAME[name]
    assert not op.idempotent and not op.read_only
    assert not op.replays, f"{name} answers {NO_REPLAY_WRITES[name]}"


# Two admin reads that are idempotent and keep no replay, and what each answer holds.
# Other idempotent ops keep none either (`knowledge.source.worker_resources`,
# `usage.month`, ...); this set does not list them.
NO_REPLAY_READS = {
    "knowledge.source.push_status": "a pending challenge",
    "knowledge.source.worker_assign_preview": "a read under the caller's access now",
}


@pytest.mark.parametrize("name", sorted(NO_REPLAY_READS))
def test_a_read_whose_answer_must_not_be_stored_is_safe_to_resend(name: str) -> None:
    """It only reads, so it is idempotent: its 5xx answers stay retryable and SDKs retry it.
    A keyed call stores no answer. The admin role keeps it from being read-only: its MCP
    `readOnlyHint` stays false and the `readonly` toolset leaves it out."""
    op = OPERATIONS_BY_NAME[name]
    assert op.idempotent and not op.read_only and not op.audit
    assert not op.replays, f"{name} answers {NO_REPLAY_READS[name]}"


def test_every_other_write_that_is_not_idempotent_replays() -> None:
    writes = {op.name for op in ALL_OPERATIONS if not op.idempotent and not op.replays}
    assert writes == set(NO_REPLAY_WRITES)


def test_a_write_that_answers_a_retry_status_keeps_no_replay() -> None:
    """A 200 answer that asks for a retry (`overloaded`, `timeout`) stored for a day would
    answer every resend under the key with the same refusal, so such an op that is not
    idempotent runs again instead."""
    asks_retry = [
        op.name
        for op in ALL_OPERATIONS
        if not op.idempotent
        and not op.read_only
        and op.replays
        and _RETRY_STATUSES & _statuses(op.output_model)
    ]
    assert asks_retry == []


def test_a_write_that_keeps_no_payload_keeps_no_replay() -> None:
    kept = [
        op.name
        for op in ALL_OPERATIONS
        if op.retains_no_payload and not op.read_only and op.replays
    ]
    assert kept == []


def test_the_catalogue_names_the_ops_whose_resend_runs_again() -> None:
    """`GET /v1/operations` and `ops.capabilities` say which ops replay a keyed resend, so a
    client can tell that a resend of a read or of one of these writes runs again."""
    from server.operations.capabilities import capability_snapshot, operation_rows

    runs_again = {op.name for op in ALL_OPERATIONS if op.read_only or not op.replays}
    assert set(NO_REPLAY_WRITES) <= runs_again
    assert {row["name"] for row in operation_rows() if not row["replays"]} == runs_again
    ops = capability_snapshot()["ops"]
    assert {name for name, spec in ops.items() if not spec["replays"]} == runs_again
