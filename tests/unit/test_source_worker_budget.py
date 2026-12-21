"""A worker turn's share of its source's upstream budget: the claim reserves it, put,
stored and commit renew it, `knowledge.source.worker.renew` renews it between them, the
last commit releases it, and put, commit and renew teach the budget the rate-limit
answers the worker reports before the share. A replica of the build before reads none
of the new fields as a misspelling. The registry and the leases are the worker ops'
in-memory world; the budgets are the in-memory store every unit test draws from."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from typing import Any

import pydantic
import pytest

from server.core import gcra, ratelimit, upstream_budget
from server.core.errors import LoomServerError
from server.core.upstream_budget import BudgetKey
from server.knowledge.api.models_source_worker import (
    RATE_LIMIT_ANSWERS_MAX,
    KnowledgeSourceWorkerClaimInput,
    KnowledgeSourceWorkerCommitInput,
    KnowledgeSourceWorkerPutInput,
    KnowledgeSourceWorkerRenewInput,
    KnowledgeSourceWorkerStoredInput,
)
from server.knowledge.app import source_draw, source_worker_budget
from server.knowledge.app import source_worker_turns as turns
from server.knowledge.app import sources as source_ops
from server.knowledge.app.source_worker_budget import WORKER_FEATURES
from server.knowledge.domain import rate_budget
from server.settings import settings
from server.transport import arg_check
from tests.unit.principals import acting_as
from tests.unit.test_source_worker_ops import (
    HOME,
    ORG,
    WORKER,
    _claim,
    _commit,
    _done,
    _put,
    _stored,
    _upload,
    _worker,
    _World,
)
from tests.unit.test_source_worker_ops import library as library  # the fixture
from tests.unit.test_source_worker_ops import world as world  # the fixture
from tests.unit.upstream_budget_fake import FakeBudgets

_THROTTLED = {"status": 429, "headers": {"retry-after": "30"}}


def _renew(claim: str, want: float = 1.0, *, name: str = "notes", **fields: Any) -> Any:
    body = {"org": ORG, "namespace": HOME, "name": name, "claim": claim, **fields}
    body["budget_want_rps"] = want

    async def call() -> Any:
        with acting_as(_worker()):
            return await turns.handle_knowledge_source_worker_renew(
                KnowledgeSourceWorkerRenewInput(**body)
            )

    return asyncio.run(call())


def _store_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The budget store's calls from here on, by name, in order."""
    calls: list[str] = []
    for name in ("reserve", "release", "report"):
        real = getattr(upstream_budget, name)

        async def spy(*args: Any, _name: str = name, _real: Any = real, **kwargs: Any) -> Any:
            calls.append(_name)
            return await _real(*args, **kwargs)

        monkeypatch.setattr(upstream_budget, name, spy)
    return calls


def _key(world: _World, name: str = "notes") -> BudgetKey:
    credential, upstream = source_draw.key_parts(world.rows[name])
    return BudgetKey(ORG, credential, upstream)


def _claimed(want: float = 1.0) -> str:
    answer = _claim(budget_want_rps=want)
    assert answer.status == "claimed"
    return str(answer.claim)


def _declare(world: _World, rps: float, name: str = "notes") -> None:
    """Write the rate a namespace admin declared for an assigned source into its sync
    detail, where the source's settings op keeps it."""
    detail = {**world.detail(name), rate_budget.DETAIL_KEY: {"declared_rps": rps}}
    world.states[name] = {"state_value": "", "detail": json.dumps(detail)}


def test_a_worker_source_draws_on_its_subjects_connection(world: _World) -> None:
    """Fails when an assigned source's budget is named by its connection id alone, which
    the worker subject chose and another subject can choose too, or when the subject is
    stored in clear in the budget's key."""
    world.assign()
    credential, _ = source_draw.key_parts(world.rows["notes"])
    assert credential == f"connection:{upstream_budget.share_key(WORKER)}/notes-1"
    assert WORKER not in credential


def test_every_claim_answers_the_servers_features(world: _World) -> None:
    """Fails when a claim answer, `none` included, leaves out the protocol words this
    server serves: a worker would then send no budget field to a server that reads them."""
    none = _claim(budget_want_rps=1.0)
    assert none.status == "none"
    assert none.server_features == list(WORKER_FEATURES)
    assert WORKER_FEATURES == (
        "budget_reservations",
        "contract_v2",
        "put_dates",
        "upstream_disabled",
    )
    world.assign()
    claimed = _claim()
    assert claimed.status == "claimed"
    assert "budget_reservations" in claimed.server_features


def test_a_claim_that_asks_reserves_a_share_for_the_turn(
    world: _World, upstream_budgets: FakeBudgets
) -> None:
    """Fails when the claim's answer carries no share, when the share lasts other than
    one lease of the budget, or when no hold names the turn."""
    world.assign()
    answer = _claim(budget_want_rps=1.0)
    assert answer.budget is not None
    assert answer.budget.rps == 1.0
    assert answer.budget.ends_in_s == pytest.approx(settings.upstream_budget_lease_seconds)
    assert (answer.budget.paused_for_s, answer.budget.declared) == (0.0, False)
    holds = upstream_budgets.holds(_key(world))
    assert list(holds) == [turns._holder(answer.claim)]


def test_a_claim_that_does_not_ask_holds_no_share(
    world: _World, library: Any, upstream_budgets: FakeBudgets, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a worker that sends no `budget_want_rps`, one built before shares,
    takes a share it never paces to: the share would idle the budget's other callers;
    when its answers carry a `budget` key it never read before; or when an exchange of
    its turn before the last reads the budget at all."""
    world.assign()
    read: list[str] = []
    of = turns.TurnBudget.of

    def counted(src: Any, holder: str, detail: Any) -> turns.TurnBudget:
        read.append(holder)
        return of(src, holder, detail)

    monkeypatch.setattr(turns.TurnBudget, "of", counted)
    answer = _claim()
    assert answer.status == "claimed" and answer.budget is None
    assert "budget" not in answer.model_dump(mode="json")
    assert "budget" not in _stored(answer.claim).model_dump(mode="json")
    assert "budget" not in _put(answer.claim).model_dump(mode="json")
    assert "budget" not in _commit(answer.claim).model_dump(mode="json")
    assert read == []
    assert not upstream_budgets.holds(_key(world))


def test_a_declared_rate_bounds_every_answer(
    world: _World, library: Any, upstream_budgets: FakeBudgets
) -> None:
    """Fails when a turn of a source with a declared rate is granted more than it, or
    when any exchange's answer does not say the rate is declared."""
    world.assign()
    _declare(world, 2.0)
    claimed = _claim(budget_want_rps=50.0)
    claim = claimed.claim
    assert all(hold.rps <= 2.0 for hold in upstream_budgets.holds(_key(world)).values())
    answers = [
        claimed.budget,
        _renew(claim, 50.0).budget,
        _stored(claim, budget_want_rps=50.0).budget,
        _put(claim, _upload(budget_want_rps=50.0)).budget,
        _commit(claim, budget_want_rps=50.0).budget,
    ]
    assert all(budget.declared and budget.rps <= 2.0 for budget in answers)


def test_an_undeclared_rate_says_so(world: _World, upstream_budgets: FakeBudgets) -> None:
    world.assign()
    claim = _claimed()
    assert _renew(claim).budget.declared is False


def test_put_and_stored_renew_the_share(
    world: _World, library: Any, upstream_budgets: FakeBudgets
) -> None:
    """Fails when an exchange that asks for a share answers none, or keeps the hold's
    end where the claim left it."""
    world.assign()
    claim = _claimed()
    key = _key(world)
    first = upstream_budgets.holds(key)[turns._holder(claim)].until
    upstream_budgets.advance(2.0)
    assert _stored(claim, budget_want_rps=2.0).budget.rps == 2.0
    stored = upstream_budgets.holds(key)[turns._holder(claim)].until
    assert stored == pytest.approx(first + 2.0)
    upstream_budgets.advance(2.0)
    assert _put(claim, _upload(budget_want_rps=3.0)).budget.rps == 3.0
    assert upstream_budgets.holds(key)[turns._holder(claim)].until == pytest.approx(stored + 2.0)
    # An exchange that asks for none renews nothing and answers none.
    assert _stored(claim).budget is None


def test_renew_writes_no_turn_state_and_takes_no_sources_lease(
    world: _World, upstream_budgets: FakeBudgets, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a renewal waits for the namespace's sources lease, which every write
    of its sources waits for, writes the sync state or moves the turn's commit
    sequence: the next commit would be refused as a replay."""
    world.assign()
    claim = _claimed()
    assert _commit(claim, 1).status == "ok"
    taken: list[str] = []

    @contextlib.asynccontextmanager
    async def spy(org: str, namespace: str, **_: Any) -> AsyncIterator[None]:
        taken.append(namespace)
        yield

    monkeypatch.setattr(source_ops, "sources_lease", spy)
    writes, before = world.state_writes, world.detail()
    answer = _renew(claim, 2.0)
    assert answer.source_id == world.rows["notes"].source_id
    assert answer.budget.rps == 2.0
    assert (taken, world.state_writes, world.detail()) == ([], writes, before)
    assert _commit(claim, 2).status == "ok"
    assert world.detail()["turn_seq"] == 2


def test_renew_with_a_claim_that_is_not_current_is_claim_lost(world: _World) -> None:
    """Fails when a renewal tells a caller anything a commit would not: a claim that is
    not current and a source that does not exist get the same refusal."""
    world.assign()
    claim = _claimed()
    for name, sent in (("notes", claim.rsplit(".", 1)[0] + ".other"), ("gone", claim)):
        with pytest.raises(LoomServerError) as refused:
            _renew(sent, name=name)
        assert (refused.value.status_code, refused.value.to_detail()["code"]) == (
            409,
            "CLAIM_LOST",
        )


def test_renew_requires_the_rate_it_asks_for() -> None:
    base = {"org": ORG, "namespace": HOME, "name": "notes", "claim": "w1.1.x"}
    with pytest.raises(pydantic.ValidationError):
        KnowledgeSourceWorkerRenewInput(**base)
    for want in (0, -1, 1_001):
        with pytest.raises(pydantic.ValidationError):
            KnowledgeSourceWorkerRenewInput(**base, budget_want_rps=want)


def test_a_commit_renews_and_the_last_commit_releases(
    world: _World, upstream_budgets: FakeBudgets
) -> None:
    """Fails when a commit that is not the turn's last answers no share, or when the last
    one leaves the turn's hold for its lease to end."""
    world.assign()
    claim = _claimed()
    key = _key(world)
    assert _commit(claim, 1, budget_want_rps=2.0).budget.rps == 2.0
    assert turns._holder(claim) in upstream_budgets.holds(key)
    last = _done(claim, 2, budget_want_rps=2.0)
    assert last.budget is None
    assert not upstream_budgets.holds(key)
    # A retry of the last commit releases again and answers no share.
    assert _done(claim, 2, budget_want_rps=2.0).budget is None


def test_the_last_commit_releases_whether_or_not_the_worker_paces(
    world: _World, upstream_budgets: FakeBudgets, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the last commit of a turn that sends no budget field leaves the share
    its claim reserved for the lease to end, or reserves another: a worker whose reader
    paces itself sends none after its claim."""
    world.assign()
    claim = _claimed()
    calls = _store_calls(monkeypatch)
    assert _done(claim).budget is None
    assert calls == ["release"]
    assert not upstream_budgets.holds(_key(world))


def test_a_reported_throttle_pauses_the_budget_before_the_share(
    world: _World, upstream_budgets: FakeBudgets
) -> None:
    """Fails when a rate-limit answer the worker reports is taught after the share is
    reserved, or not at all: the worker would call again inside the upstream's wait."""
    world.assign()
    claim = _claimed()
    answer = _renew(claim, rate_limit_answers=[_THROTTLED])
    assert answer.budget.rps == 0.0
    assert answer.budget.paused_for_s == pytest.approx(30.0, abs=1.0)
    assert upstream_budgets.paused(_key(world)) == pytest.approx(30.0, abs=1.0)
    # Every later share waits out the pause too.
    assert _commit(claim, 1, budget_want_rps=1.0).budget.rps == 0.0


def test_an_exchanges_answers_are_counted_each_and_taught_in_one_write(
    world: _World, upstream_budgets: FakeBudgets, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the rate-limit answers a worker reports are left out of the throttle
    and unreadable-header metrics `LoomUpstreamThrottled` reads, or cost the exchange a
    write of the budget each: a slow store would hold a renewal of 16 answers 16 times."""
    world.assign()
    claim = _claimed()
    counted: list[tuple[bool, int]] = []

    def record(*, kind: str, method_class: str, throttled: bool, unparsed: int) -> None:
        assert (kind, method_class) == (_key(world).upstream, "default")
        counted.append((throttled, unparsed))

    monkeypatch.setattr(source_worker_budget, "record_upstream_answer", record)
    calls = _store_calls(monkeypatch)
    later = {"status": 429, "headers": {"retry-after": "90"}}
    unread = {"status": 200, "headers": {"x-ratelimit-limit": "soon"}}
    answer = _renew(claim, rate_limit_answers=[_THROTTLED, later, unread])
    assert counted == [(True, 0), (True, 0), (False, 1)]
    assert calls == ["report", "reserve"]
    assert answer.budget.paused_for_s == pytest.approx(90.0, abs=1.0)


def test_folded_answers_teach_what_each_would() -> None:
    """Fails when the one observation an exchange's answers are taught as loses a
    throttle, a wait or a limit one of them carries: throttled when any was, the longest
    wait, the lowest limit and the longest reset of an answer with no calls left."""
    seen = [
        gcra.Observation(False, None, 5.0, 7, 99.0),
        gcra.Observation(True, 30.0, 2.0, 0, 10.0),
        gcra.Observation(True, 60.0, None, 0, 20.0, unparsed=("date",)),
        gcra.Observation(False, 600.0, None, None, None),
    ]
    assert source_worker_budget._folded(seen) == gcra.Observation(True, 60.0, 2.0, 0, 20.0)
    assert source_worker_budget._folded(seen[:1]).empty is False
    assert source_worker_budget._folded([gcra.Observation(False, 9.0, None, 4, 1.0)]).empty


def test_two_turns_on_one_connection_split_one_share(
    world: _World, upstream_budgets: FakeBudgets
) -> None:
    """Fails when two turns on one worker connection are given a budget each: together
    they would call the upstream past its limit."""
    world.assign("notes")
    world.assign("wiki")
    assert _key(world, "notes") == _key(world, "wiki")
    first, second = _claim(budget_want_rps=100.0), _claim(budget_want_rps=100.0)
    assert {first.source.name, second.source.name} == {"notes", "wiki"}
    holds = upstream_budgets.holds(_key(world))
    assert len(holds) == 2
    assert {hold.principal for hold in holds.values()} == {upstream_budget.share_key("sync")}
    assert sum(hold.rps for hold in holds.values()) <= settings.upstream_budget_unknown_rps


def test_a_store_that_does_not_answer_grants_nothing_for_a_lease(
    world: _World, upstream_budgets: FakeBudgets
) -> None:
    """Fails when an unanswered budget store refuses the exchange, which would end the
    turn, grants a share no store holds, or answers one shorter than a lease: the worker
    renews at 60 to 80% of it, and every turn would renew faster while the store is down."""
    world.assign()
    claim = _claimed()
    upstream_budgets.down = True
    answer = _renew(claim)
    lease_s = settings.upstream_budget_lease_seconds
    assert (answer.budget.rps, answer.budget.ends_in_s) == (0.0, lease_s)
    # The last commit still lands: the release is never raised.
    assert _done(claim, 1).status == "ok"


def test_a_claim_whose_reservation_fails_keeps_no_lease(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a claim that cannot answer its share keeps the turn lease nobody was
    told of: the source would start no turn until the lease ends."""
    world.assign()

    async def broken(self: Any, want: float) -> None:
        raise RuntimeError("the reservation failed")

    monkeypatch.setattr(turns.TurnBudget, "lease", broken)
    with pytest.raises(RuntimeError):
        _claim(budget_want_rps=1.0)
    assert not world.leases


@pytest.mark.parametrize(
    "answers",
    [
        [{"status": 429, "headers": {"x-request-id": "abc"}}],
        [{"status": 429, "headers": {"retry-after": "9" * 65}}],
        [{"status": 429, "headers": {"retry-after": "3\n0"}}],
        [{"status": 42, "headers": {}}],
        [_THROTTLED] * (RATE_LIMIT_ANSWERS_MAX + 1),
    ],
)
def test_a_rate_limit_answer_past_its_bounds_is_refused(answers: list[Any]) -> None:
    """Fails when a header outside the allow-list, a long or unprintable value, a status
    that is no HTTP status or too many answers reach the budget."""
    scope = {"org": ORG, "namespace": HOME, "name": "notes", "claim": "w1.1.x"}
    for model, extra in (
        (KnowledgeSourceWorkerRenewInput, {"budget_want_rps": 1.0}),
        (KnowledgeSourceWorkerCommitInput, {"seq": 1}),
        (KnowledgeSourceWorkerPutInput, _upload()),
    ):
        with pytest.raises(pydantic.ValidationError):
            model(**scope, **extra, rate_limit_answers=answers)


def test_renew_draws_on_the_workers_poll_bucket() -> None:
    """Fails when a renewal spends the bucket the turn's puts and commits draw on: a
    turn's renewals alone would run it dry."""
    assert ratelimit.op_class_for("knowledge.source.worker.renew") == "source.worker.poll"


# The fields this build added to the turn ops' inputs. A replica of the build before
# declares none of them, and refuses a write whose unknown key closely matches a field it
# does declare as a misspelling (`arg_check.refusal`), with nothing served.
_ADDED = frozenset({"budget_want_rps", "rate_limit_answers"})


@pytest.mark.parametrize(
    "model",
    [
        KnowledgeSourceWorkerClaimInput,
        KnowledgeSourceWorkerStoredInput,
        KnowledgeSourceWorkerPutInput,
        KnowledgeSourceWorkerCommitInput,
    ],
)
def test_no_added_field_reads_as_a_misspelling_to_the_build_before(model: Any) -> None:
    """Fails when a field this build added to a turn op is a close match of a field the
    build before declares: a worker of this build that sends it to a replica of that
    build would be refused 422 UNKNOWN_ARGUMENT, and its turn would end."""
    before = sorted(set(model.model_fields) - _ADDED)
    added = sorted(set(model.model_fields) & _ADDED)
    assert added
    assert {key: arg_check.closest_field(key, before) for key in added} == dict.fromkeys(added)
