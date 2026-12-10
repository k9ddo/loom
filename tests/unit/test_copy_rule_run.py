"""`memory.copy_rule.run` with `dry_run: false`: the gates that admit a run, the bound
on a rule's undecided proposals, how one row's refusal is reported, and the trace only a
run writes.

The reads are the stubs of `test_copy_rule_preview.py`, and the write of one proposal
(`copy_ops.copy_one`) is a stub that records its call, so each test names the rows a run
may write and fails when another is written.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.api.models_crud import MemorySetInput
from server.memory.app import copy_rules
from server.memory.app.copy_ops import copied_memory_row
from server.memory.domain.copy_outcome import Outcome
from server.memory.domain.copy_rules import MAX_CANDIDATES, MAX_PENDING
from server.memory.domain.delete_marks import caller_trace, copy_rule_trace, set_aside_trace
from server.memory.store.pg_memory import AdmissionContendedError
from tests.unit.clickhouse_local import LocalCH, ddl
from tests.unit.principals import ORG, acting_as, principal
from tests.unit.single_user import NOT_LOCAL, NOT_THE_USER, from_peer, serve
from tests.unit.test_copy_rule_preview import (
    H1,
    H2,
    NOW,
    SOURCE,
    TEAM,
    _memory,
    _rule,
    mid,
    needs_clickhouse,
    run,
)
from tests.unit.test_copy_rule_preview import preview as preview
from tests.unit.test_copy_rule_preview import stubbed as stubbed

BOTH = (TEAM, SOURCE)
# The rule's owner, signed in; another person; and the owner's own service account.
ALICE = principal("writer", subject="alice", namespaces=BOTH, service_account=False)
BOB = principal("admin", subject="bob", namespaces=BOTH, service_account=False)
ROBOT = principal("admin", subject="alice", namespaces=BOTH, service_account=True)


@pytest.fixture
def writes(stubbed: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    """An enabled rule at revision 3 and a `copy_one` that records the key it is asked
    to copy and answers `applied`, or raises what `stubbed.raises` holds for the key.
    The rule's claim is recorded in `stubbed.claims` and held while `stubbed.claimed`,
    and the run rows stored in `stubbed.run_rows`, on a fleet that runs their table."""
    stubbed.rules["runbooks"] = _rule(enabled=True)
    stubbed.written, stubbed.named, stubbed.raises = [], [], {}
    stubbed.claims, stubbed.claimed, stubbed.run_rows = [], True, []

    async def copy_one(row: Any, **named: Any) -> Outcome:
        stubbed.written.append((row.memory_key, named["namespace"], named["origin"]))
        stubbed.named.append({k: named[k] for k in ("scope", "actor", "audit_actor", "trigger")})
        if row.memory_key in stubbed.raises:
            raise stubbed.raises[row.memory_key]
        return Outcome("applied", "", f"copy-of-{row.memory_key}")

    @asynccontextmanager
    async def holding(name: str, **named: Any) -> Any:
        stubbed.claims.append((name, named))
        yield stubbed.claimed

    async def insert(row: dict[str, Any], **_: Any) -> None:
        stubbed.run_rows.append(row)

    async def next_run_version(*_: Any) -> int:
        return len(stubbed.run_rows) + 1

    async def every_replica(_ch: Any, _migration: int) -> bool:
        return True

    monkeypatch.setattr(copy_rules, "copy_one", copy_one)
    monkeypatch.setattr(copy_rules.leases, "holding", holding)
    monkeypatch.setattr(copy_rules.run_repo, "insert", insert)
    monkeypatch.setattr(copy_rules.run_repo, "next_run_version", next_run_version)
    monkeypatch.setattr(copy_rules, "fleet_at", every_replica)
    return stubbed


async def real(auth: Any = ALICE, revision: int | None = 3, **over: Any) -> Any:
    return await run(auth, dry_run=False, revision=revision, **over)


# ---------------------------------------------------------------- the gates


async def test_a_caller_with_no_subject_cannot_run_a_rule(writes: Any) -> None:
    """A call with no principal, and a service account's token that names no subject,
    are refused before the source is asked for."""
    writes.read = [_memory("a")]
    nameless = principal("admin", subject="", namespaces=BOTH, service_account=True)
    for caller in (None, nameless):
        with pytest.raises(AuthInsufficientError, match="a person runs a copy rule"):
            await real(caller)
    assert (writes.asked, writes.calls, writes.written) == ([], [], [])


async def test_a_service_account_under_the_owners_subject_runs_no_rule_without_a_schedule(
    writes: Any,
) -> None:
    """A service account is no owner, whatever subject it carries: its run is the
    requested one, which a rule with no live schedule refuses before a memory is
    read."""
    writes.read = [_memory("a")]
    with pytest.raises(AuthInsufficientError, match="has no live schedule"):
        await real(ROBOT)
    assert (writes.asked, writes.calls, writes.written) == ([], [], [])
    # The same service account previews.
    assert (await run(ROBOT)).would_apply == 1


async def test_a_manual_run_passes_the_requests_scope_and_actor(writes: Any) -> None:
    """The owner's run reads in the scope of the owner's token and proposes under the
    token's actor. A run that passed the whole namespace for a token bounded to its own
    user would copy rows the token cannot read."""
    writes.read = [_memory("a")]
    bounded = principal(
        "writer",
        subject="alice",
        namespaces=BOTH,
        service_account=False,
        read_scope="own_user",
        read_user_id="u-alice",
    )
    await real(bounded)
    assert writes.named == [
        {
            "scope": ReadFilters(scope="own_user", user_id="u-alice", session_id=None),
            "actor": "human:alice",
            "audit_actor": "alice",
            "trigger": "manual",
        }
    ]
    assert writes.calls[0][-1] == "own_user"


async def test_only_the_owner_runs_a_rule(writes: Any) -> None:
    writes.read = [_memory("a")]
    with pytest.raises(AuthInsufficientError, match="only its owner runs a copy rule"):
        await real(BOB)
    assert (writes.asked, writes.calls, writes.written) == ([], [], [])
    out = await real(ALICE)
    assert (out.applied, writes.written) == (1, [("a", TEAM, "copy_rule:runbooks@3")])


async def test_a_run_names_the_revision_it_previewed(writes: Any) -> None:
    writes.read = [_memory("a")]
    with pytest.raises(ValidationError, match="a run names the revision it previewed"):
        await real(revision=None)
    with pytest.raises(PreconditionFailedError) as stale:
        await real(revision=2)
    assert str(stale.value) == "the rule changed: preview revision 3 and run that"
    assert (writes.asked, writes.calls, writes.written) == ([], [], [])
    assert (await real(revision=3)).applied == 1


async def test_a_paused_rule_previews_and_writes_nothing(writes: Any) -> None:
    writes.rules["runbooks"] = _rule(enabled=False)
    writes.read = [_memory("a")]
    with pytest.raises(PreconditionFailedError, match="the rule is paused"):
        await real()
    assert (writes.asked, writes.calls, writes.written) == ([], [], [])
    out = await run(ALICE)
    assert (out.dry_run, out.would_apply, out.applied, writes.written) == (True, 1, 0, [])


async def test_a_rule_too_wide_writes_nothing(writes: Any) -> None:
    """A run never covers a part of what the rule selects: one row more than an
    evaluation judges refuses the run before the destination is read."""
    writes.read = [_memory(f"k{n:04d}") for n in range(MAX_CANDIDATES + 1)]
    with pytest.raises(ValidationError) as wide:
        await real()
    assert wide.value.extra == {"reason": "rule_too_wide"}
    assert [call[0] for call in writes.calls] == ["candidates"]
    assert writes.written == []
    # The same rows preview, truncated.
    assert (await run(ALICE)).truncated is True


# ---------------------------------------------------------------- the writes


async def test_a_run_writes_each_new_match_and_names_it(writes: Any) -> None:
    writes.read = [_memory("a"), _memory("b", sensitivity="high"), _memory("c")]
    out = await real(limit=1)
    assert writes.written == [(key, TEAM, "copy_rule:runbooks@3") for key in ("a", "c")]
    assert (out.dry_run, out.matched, out.would_apply, out.applied, out.refused) == (
        False,
        3,
        0,
        2,
        1,
    )
    # Every proposal written is in the answer, past the limit; the refused row is not.
    assert [(r.memory_key, r.status, r.target_memory_id) for r in out.rows] == [
        ("a", "applied", "copy-of-a"),
        ("c", "applied", "copy-of-c"),
    ]


async def test_a_persons_run_is_stored_as_the_rules_last_run(
    writes: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Fails when a person's run that wrote stores no run row, so `memory.copy_rule.list`
    answers the rule as never run; when a preview stores one; when the row is not
    recorded as an unattended run's would be; or when a row that cannot be stored fails
    the run that wrote."""
    writes.read = [_memory("a"), _memory("b")]
    writes.copies["pending"] = 1
    await run(ALICE)
    assert writes.run_rows == []
    await real()
    (row,) = writes.run_rows
    assert {k: row[k] for k in ("rule_id", "revision", "trigger", "started_at")} == {
        "rule_id": "runbooks",
        "revision": 3,
        "trigger": "manual",
        "started_at": NOW,
    }
    # After the run: the proposals it found undecided and the ones it wrote.
    assert (row["outcome"], row["reason"], row["applied"], row["failed"], row["pending"]) == (
        "ran",
        "",
        2,
        0,
        3,
    )
    # A run the rule's bound deferred whole is recorded `waiting`.
    writes.copies["pending"] = MAX_PENDING
    await real()
    assert [(r["outcome"], r["reason"], r["applied"]) for r in writes.run_rows[1:]] == [
        ("waiting", "deferred", 0)
    ]
    writes.copies["pending"] = 0

    # A row that cannot be stored is logged, and the run that wrote answers as made.
    async def unstored(*_: Any, **__: Any) -> None:
        raise BackendUnavailableError("the run row was not stored")

    monkeypatch.setattr(copy_rules.run_repo, "insert", unstored)
    with caplog.at_level("WARNING", logger=copy_rules.__name__):
        assert (await real()).applied == 2
    assert "the owner's run was not recorded: BackendUnavailableError" in caplog.text

    # Where a replica does not run the table yet, the run is made and stores no row.

    async def not_yet(_ch: Any, _migration: int) -> bool:
        return False

    monkeypatch.setattr(copy_rules, "fleet_at", not_yet)
    assert (await real()).applied == 2
    assert len(writes.run_rows) == 2


async def test_a_rule_holds_at_most_its_bound_of_undecided_proposals(writes: Any) -> None:
    """With 20 of the rule's proposals undecided a run writes the first five new
    matches in candidate order and defers the rest; a preview says the same."""
    writes.read = [_memory(f"k{n:02d}") for n in range(8)]
    writes.copies = {"pending": MAX_PENDING - 5, "stopped": 0, "stopped_rows": []}
    seen = await run(ALICE)
    assert (seen.would_apply, seen.noop, seen.reasons) == (5, 3, {"deferred": 3})
    out = await real()
    assert [key for key, _, _ in writes.written] == [f"k{n:02d}" for n in range(5)]
    assert (out.applied, out.noop, out.pending, out.reasons) == (
        5,
        3,
        MAX_PENDING - 5,
        {"deferred": 3},
    )
    assert [r.memory_key for r in out.rows if r.reason == "deferred"] == ["k05", "k06", "k07"]
    # A rule at its bound writes nothing.
    writes.copies["pending"], writes.written = MAX_PENDING, []
    full = await real()
    assert (full.applied, full.noop, writes.written) == (0, 8, [])


async def test_a_second_run_of_a_rule_at_once_writes_nothing(writes: Any) -> None:
    """Runs of one rule write one at a time, so each reads the proposals the one before
    it wrote: a run that finds the rule's claim held answers 503 before a memory is
    read. A preview takes no claim."""
    writes.read = [_memory("a")]
    writes.claimed = False
    with pytest.raises(OverloadedError, match="another run of this copy rule is writing"):
        await real()
    assert (writes.calls, writes.written) == ([], [])
    name = 'copy-rule-run:["acme", "team", "runbooks"]'
    assert writes.claims == [(name, {"ttl_s": copy_rules.RUN_CLAIM_TTL_S})]
    assert (await run(ALICE)).would_apply == 1
    assert len(writes.claims) == 1
    writes.claimed = True
    assert ((await real()).applied, len(writes.claims)) == (1, 2)


@pytest.mark.parametrize("read", ["rows_at_keys", "copies"])
async def test_a_read_that_fails_fails_the_run_and_nothing_is_written(
    writes: Any, monkeypatch: pytest.MonkeyPatch, read: str
) -> None:
    """The destination's rows and the rule's copies are read before the first write. A
    read that fails is the call's failure: no answer and no write come from the reads
    that did answer."""
    writes.read = [_memory("a"), _memory("b")]

    async def down(*_: Any, **__: Any) -> Any:
        raise BackendUnavailableError("the read did not answer")

    owner = copy_rules.memory_repo if read == "rows_at_keys" else copy_rules.repo
    monkeypatch.setattr(owner, read, down)
    with pytest.raises(BackendUnavailableError):
        await real()
    assert writes.written == []


async def test_one_refused_row_does_not_fail_the_run(writes: Any) -> None:
    """Each refusal of a row's write is that row's outcome and the run goes on: a 403,
    409, 422 or 423 is `refused` with a code, anything else is `failed`."""
    keys = ["a-removed", "b-blacklisted", "c-held", "d-moved", "e-held-back", "f-broke", "g-ok"]
    writes.read = [_memory(key) for key in keys]
    writes.raises = {
        "a-removed": ValidationError("refused by a previous deletion", reason="forgotten"),
        "b-blacklisted": HTTPException(422, detail={"code": "BLACKLISTED", "message": "m"}),
        "c-held": HTTPException(423, detail={"code": "LOCKED", "message": "m"}),
        "d-moved": AdmissionContendedError("the memory changed while it was read"),
        "e-held-back": BackendUnavailableError("intake waits for an unfinished erasure"),
        "f-broke": RuntimeError("a statement with another row's text"),
    }
    out = await real()
    assert [key for key, _, _ in writes.written] == keys
    assert {r.memory_key: (r.status, r.reason) for r in out.rows} == {
        "a-removed": ("refused", "removed"),
        "b-blacklisted": ("refused", "blacklisted"),
        "c-held": ("refused", "held"),
        "d-moved": ("failed", "admission_contended"),
        "e-held-back": ("failed", "backend_unavailable"),
        "f-broke": ("failed", "internal_error"),
        "g-ok": ("applied", ""),
    }
    assert (out.applied, out.refused, out.failed, out.matched) == (1, 3, 3, 7)
    assert "another row's text" not in out.model_dump_json()


async def test_a_copy_whose_source_stopped_matching_is_reported_and_kept(writes: Any) -> None:
    """The rule's accepted copies whose source it no longer selects are counted and
    listed after the candidates, and no write is made for them."""
    writes.read = [_memory("a")]
    gone = ("z/old", "copy-of-z", mid("z/old"))
    writes.copies = {"pending": 0, "stopped": 3, "stopped_rows": [gone]}
    out = await real()
    assert writes.written == [("a", TEAM, "copy_rule:runbooks@3")]
    assert (out.matched, out.applied, out.noop, out.reasons) == (1, 1, 3, {"stopped_matching": 3})
    last = out.rows[-1]
    assert (last.memory_key, last.status, last.reason) == ("z/old", "noop", "stopped_matching")
    assert (last.memory_id, last.target_memory_id) == (mid("z/old"), "copy-of-z")
    assert (last.agent, last.session_id, last.content_sha256) == ("", "", "")


async def test_the_run_row_records_each_proposal_written(writes: Any) -> None:
    from server.memory.api.models_copy_rules import MemoryCopyRuleRunInput
    from server.memory.api.ops_copy_rules import memory_copy_rule_run as op

    writes.read = [_memory("a"), _memory("b", status="proposed")]
    out = await real()
    sent = MemoryCopyRuleRunInput(
        org=ORG, namespace=TEAM, rule_id="runbooks", dry_run=False, revision=3
    )
    subject = op.audit_subject(sent, out.model_dump(mode="json"))
    assert (subject["dry_run"], subject["revision"], subject["applied"]) == (False, 3, 1)
    # What started the run, the trace its proposals carry and whose authority it ran on.
    assert (subject["trigger"], subject["executed_as"], subject["authorized_by"]) == (
        "manual",
        "copy_rule:runbooks@3",
        "alice",
    )
    assert (subject["refused"], subject["reasons"]) == (1, {"pending_review": 1})
    assert subject["applied_rows"] == [
        {"memory_key": "a", "target_memory_id": "copy-of-a", "content_sha256": "a" * 64}
    ]


# ---------------------------------------------------------------- the trace


def test_a_callers_trace_cannot_claim_a_rule() -> None:
    assert copy_rule_trace("runbooks", 3) == "copy_rule:runbooks@3"
    assert copy_rule_trace("runbooks") == "copy_rule:runbooks@"
    with pytest.raises(ValueError, match="may not start with 'copy_rule:'"):
        caller_trace("copy_rule:runbooks@3")
    assert caller_trace("ticket:42") == "ticket:42"
    body = {"org": ORG, "namespace": TEAM, "agent": "a", "memory_key": "k", "value": "v"}
    with pytest.raises(ValueError, match="copy_rule:"):
        MemorySetInput(**body, source_trace="copy_rule:runbooks@3")


def test_a_copy_of_a_rule_made_copy_carries_no_rule_origin() -> None:
    def copied(src: Any, **named: Any) -> dict[str, Any]:
        return copied_memory_row(
            src,
            org=ORG,
            namespace="elsewhere",
            agent="-",
            memory_key=src.memory_key,
            memory_id=mid("copy"),
            version=2,
            value='"text"',
            from_memory_id=src.memory_id,
            from_namespace=src.namespace,
            actor="human:alice",
            **named,
        )

    made = _memory("a", source_trace="copy_rule:runbooks@3")
    assert copied(made)["source_trace"] == ""
    # Any other trace is carried, as before.
    assert copied(_memory("a", source_trace="ticket:42"))["source_trace"] == "ticket:42"
    # A run's own row names the rule and is a proposal; a copy by hand is neither.
    row = copied(_memory("a", source_trace="ticket:42"), proposed=True, origin="copy_rule:r@1")
    assert (row["source_trace"], row["status"], row["requires_review"]) == (
        "copy_rule:r@1",
        "proposed",
        1,
    )
    plain = copied(_memory("a"))
    assert (plain["status"], plain["requires_review"]) == ("active", 0)


# ---------------------------------------------------------------- one proposal's write


@pytest.fixture
def one(monkeypatch: pytest.MonkeyPatch) -> Any:
    """`copy_one` over a source and a destination head the test sets, with the insert
    and the audit row recorded instead of sent."""
    import server.memory.store as memory_repo
    from server.memory.app import copy_ops

    state = SimpleNamespace(source=_memory("a"), head=None, inserts=[], audits=[], checked=[])

    async def get_by_key(identity: Any, key: str, **named: Any) -> Any:
        assert (identity.namespace, identity.agent, key) == (SOURCE, "writer", "a")
        assert (named["fresh"], named["scope"]) == (True, WHOLE_NAMESPACE)
        return state.source

    async def heads(keys: list[Any], **named: Any) -> dict[Any, Any]:
        assert keys == [(ORG, TEAM, "-", "-", "-", "a")]
        assert (named["sequential"], named["include_tombstoned"]) == (True, True)
        return {} if state.head is None else {keys[0]: state.head}

    async def insert(rows: list[Any], read: list[Any], **named: Any) -> int:
        state.inserts.append((rows[0], read[0], {k: v for k, v in named.items() if k != "ch"}))
        return 0

    async def enforce(**named: Any) -> None:
        state.checked.append((named["namespace"], named["value"]))

    async def emit(**named: Any) -> str:
        state.audits.append(named)
        return ""

    monkeypatch.setattr(memory_repo, "get_by_key", get_by_key)
    monkeypatch.setattr(memory_repo, "memory_rows_by_identity_keys", heads)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", insert)
    monkeypatch.setattr("server.memory.app.blacklist_guard.enforce_on_insert", enforce)
    monkeypatch.setattr("server.observability.audit.emit", emit)

    async def copy() -> Outcome:
        with acting_as(ALICE):
            return await copy_ops.copy_one(
                _memory("a"),
                namespace=TEAM,
                origin="copy_rule:runbooks@3",
                selects=lambda src: "runbook" in src.tags,
                scope=WHOLE_NAMESPACE,
                actor="human:alice",
                audit_actor="sa:scheduler",
                trigger="request",
                now=NOW,
                ch=None,
            )

    state.copy = copy
    return state


def _held(**over: Any) -> Any:
    """The destination's row at the copy identity: this source's copy unless overridden."""
    fields: dict[str, Any] = {
        "namespace": TEAM,
        "agent": "-",
        "memory_id": mid("the-copy"),
        "version": 9,
        "cross_promoted_from_memory_id": mid("a"),
        "cross_promoted_from_namespace": SOURCE,
    }
    return _memory("a", **{**fields, **over})


async def test_a_new_match_is_written_as_the_owners_proposal(one: Any) -> None:
    out = await one.copy()
    [(row, head, named)] = one.inserts
    assert (out.status, out.target_memory_id) == ("applied", row["memory_id"])
    # The key is held to the head read, the row's value is not recorded as refused, and a
    # write held to the key since the check commits over the copy.
    assert (head, named) == (None, {"exact": True, "carry_held": True})
    assert (row["namespace"], row["agent"], row["user_id"], row["session_id"]) == (
        TEAM,
        "-",
        "-",
        "-",
    )
    assert (row["status"], row["requires_review"], row["actor"], row["source_class"]) == (
        "proposed",
        1,
        "human:alice",
        "imported",
    )
    assert (row["source_trace"], row["cross_promoted_from_namespace"]) == (
        "copy_rule:runbooks@3",
        SOURCE,
    )
    assert (str(row["cross_promoted_from_memory_id"]), row["content_sha256"]) == (mid("a"), H1)
    assert one.checked == [(TEAM, '"text"')]
    [audit] = one.audits
    # The audit row is the requester's; the proposal above is the owner's.
    assert (audit["event_type"], audit["namespace"], audit["actor"]) == (
        "memory.copy_to",
        TEAM,
        "sa:scheduler",
    )
    assert audit["subject"] == {
        "from_namespace": SOURCE,
        "from_memory_key": "a",
        "to_namespace": TEAM,
        "to_memory_id": row["memory_id"],
        "memory_key": "a",
        "memory_type": "semantic",
        "rationale": "",
        "proposed": True,
        "copy_rule": "runbooks@3",
        "trigger": "request",
        "executed_as": "copy_rule:runbooks@3",
        "authorized_by": "alice",
    }


@pytest.mark.parametrize(
    "source",
    [
        None,
        _memory("a", content_sha256=H2),
        _memory("a", sensitivity="high"),
        _memory("a", tags=[]),
        _memory("a", memory_id=mid("another")),
    ],
    ids=["gone", "edited", "excluded", "unselected", "replaced"],
)
async def test_a_source_that_changed_since_the_evaluation_is_refused(one: Any, source: Any) -> None:
    one.source = source
    assert await one.copy() == Outcome("refused", "changed", "")
    assert (one.inserts, one.audits, one.checked) == ([], [], [])


async def test_the_head_is_judged_again_before_the_write(one: Any) -> None:
    """A copy another run proposed since the evaluation is reported and not rewritten."""
    one.head = _held(status="proposed")
    assert await one.copy() == Outcome("noop", "pending", mid("the-copy"))
    one.head = _held(tombstoned_at=NOW)
    assert await one.copy() == Outcome("refused", "removed", mid("the-copy"))
    assert (one.inserts, one.audits) == ([], [])


async def test_a_copy_over_a_rejected_copy_keeps_its_id_and_one_over_a_tombstone_does_not(
    one: Any,
) -> None:
    one.head = _held(status="rejected", content_sha256=H2)
    kept = await one.copy()
    one.head = _held(tombstoned_at=NOW, content_sha256=H2)
    fresh = await one.copy()
    (first, first_head, _), (second, second_head, _) = one.inserts
    assert (kept.target_memory_id, first["memory_id"]) == (mid("the-copy"), mid("the-copy"))
    assert fresh.target_memory_id == second["memory_id"] != mid("the-copy")
    # Each lands above the head it was judged against.
    assert first["version"] > first_head.version and second["version"] > second_head.version
    assert (first["status"], second["tombstoned_at"]) == ("proposed", None)


async def test_a_locked_head_is_not_replaced(one: Any) -> None:
    locked = {"lock_mode": "read_only", "lock_reason": "kept as it is"}
    one.head = _held(status="rejected", content_sha256=H2, **locked)
    with pytest.raises(HTTPException) as refused:
        await one.copy()
    assert refused.value.status_code == 423
    assert one.inserts == []


# ---------------------------------------------------------------- the copies statement


@needs_clickhouse
async def test_the_copies_read_counts_this_rules_copies_alone() -> None:
    """One row for each thing the statement tells apart: only a live row at the copy
    identity whose trace names this rule, a set-aside's prefix aside, and whose lineage
    names the source counts."""
    columns = (
        "org, namespace, agent, user_id, session_id, memory_key, value, version, status, "
        "memory_id, source_trace, cross_promoted_from_memory_id, "
        "cross_promoted_from_namespace, tombstoned_at"
    )

    def row(key: str, status: str = "active", **over: Any) -> str:
        f = {"agent": "-", "trace": "copy_rule:runbooks@3", "source": SOURCE, "gone": "NULL"}
        f.update(over)
        return (
            f"('{ORG}', '{TEAM}', '{f['agent']}', '-', '-', '{key}', '\"v\"', 1, '{status}', "
            f"'{mid('copy/' + key)}', '{f['trace']}', '{mid(key)}', '{f['source']}', "
            f"{f['gone']})"
        )

    rows = [
        row("a/pending", "proposed"),
        row("b/pending-older-revision", "proposed", trace="copy_rule:runbooks@1"),
        row("c/accepted-and-selected"),
        row("d/accepted-and-stopped"),
        row("d/set-aside-since", trace=set_aside_trace("copy_rule:runbooks@3")),
        row("e/also-stopped", "superseded"),
        row("f/rejected", "rejected"),
        row("g/deleted", gone="'2029-01-01 00:00:00'"),
        row("h/another-rule", "proposed", trace="copy_rule:runbooks-2@1"),
        row("i/by-hand", trace=""),
        row("j/forged-trace-without-lineage", source=""),
        row("k/another-source", source="bob-notes"),
        row("l/another-identity", "proposed", agent="planner"),
    ]
    setup = (ddl("memory"), f"INSERT INTO loom.memory ({columns}) VALUES " + ", ".join(rows))
    selected = [mid("c/accepted-and-selected")]

    async def read(listed: int) -> Any:
        return await copy_rules.repo.copies(
            ORG, TEAM, "runbooks", SOURCE, selected, listed=listed, ch=LocalCH(*setup)
        )

    assert await read(100) == {
        "pending": 2,
        "stopped": 3,
        "stopped_rows": [
            (key, mid("copy/" + key), mid(key))
            for key in ("d/accepted-and-stopped", "d/set-aside-since", "e/also-stopped")
        ],
    }
    # The list is cut, the count is not.
    cut = await read(1)
    assert (cut["stopped"], [r[0] for r in cut["stopped_rows"]]) == (3, ["d/accepted-and-stopped"])


async def test_the_local_single_user_runs_its_rules(
    writes: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the one user of a single-user server only this machine reaches cannot
    run the rule it owns, or runs another owner's; or when any other server runs one for
    a call without a token."""
    writes.read = [_memory("a")]
    for posture in NOT_LOCAL.values():
        serve(monkeypatch, **posture)
        writes.rules["runbooks"] = _rule(enabled=True, owner="you")
        with pytest.raises(AuthInsufficientError, match="a person runs a copy rule"):
            await real(None)
    serve(monkeypatch)
    writes.rules["runbooks"] = _rule(enabled=True)
    with pytest.raises(AuthInsufficientError, match="only its owner runs a copy rule"):
        await real(None)
    assert (writes.asked, writes.calls, writes.written) == ([], [], [])
    writes.rules["runbooks"] = _rule(enabled=True, owner="you")
    with from_peer():
        out = await real(None)
    assert (out.applied, writes.written) == (1, [("a", TEAM, "copy_rule:runbooks@3")])
    # The proposal row and its audit row name the user who ran it: the row as the actor,
    # the audit row as the subject, as for a signed-in owner's run.
    assert [(n["actor"], n["audit_actor"]) for n in writes.named] == [("human:you", "you")]


@pytest.mark.parametrize("peer", NOT_THE_USER.values())
async def test_a_run_the_single_user_s_agent_starts_names_no_person(
    writes: Any, monkeypatch: pytest.MonkeyPatch, peer: str
) -> None:
    """Fails when a run of the single user's rule started over MCP or from another host
    stores its proposals under no actor (or the person `human:you`) while the audit row
    names `you`: the agent ran it, and both rows say so."""
    writes.read = [_memory("a")]
    serve(monkeypatch)
    writes.rules["runbooks"] = _rule(enabled=True, owner="you")
    with from_peer(peer):
        out = await real(None)
    assert out.applied == 1
    assert [(n["actor"], n["audit_actor"]) for n in writes.named] == [("process:you", "you")]
