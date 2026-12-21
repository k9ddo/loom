"""The calls of a live request share the reply budget by water-filling: no share passes its
call's need or the budget, what a small call does not need goes to the others, and calls
of equal need are given equal shares whatever their order."""

from __future__ import annotations

import random

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from server.live.domain.fairshare import allocate

_needs = st.lists(st.integers(min_value=0, max_value=1_000_000), max_size=16)
_budget = st.integers(min_value=0, max_value=2_000_000)
# Fixed examples, so a run on a loaded machine is the run CI makes.
_GENERATED = settings(
    max_examples=200,
    derandomize=True,
    database=None,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)


@_GENERATED
@given(_needs, _budget)
def test_no_share_passes_its_need_and_the_shares_fit_the_budget(
    needs: list[int], budget: int
) -> None:
    shares = allocate(needs, budget)
    assert len(shares) == len(needs)
    assert all(0 <= s <= n for s, n in zip(shares, needs, strict=True))
    assert sum(shares) <= budget


@_GENERATED
@given(_needs, _budget)
def test_the_whole_budget_is_spent_until_every_need_is_met(needs: list[int], budget: int) -> None:
    shares = allocate(needs, budget)
    assert sum(shares) == min(budget, sum(needs))
    if sum(needs) <= budget:
        assert shares == needs


@_GENERATED
@given(_needs, _budget, st.randoms(use_true_random=False))
def test_a_share_depends_on_the_need_not_the_position(
    needs: list[int], budget: int, rnd: random.Random
) -> None:
    order = list(range(len(needs)))
    rnd.shuffle(order)
    shuffled = allocate([needs[i] for i in order], budget)
    by_need: dict[int, set[int]] = {}
    for i, share in zip(order, shuffled, strict=True):
        by_need.setdefault(needs[i], set()).add(share)
    for need, shares in by_need.items():
        # Equal needs differ by at most the one unit an uneven split leaves.
        assert max(shares) - min(shares) <= 1, need
    assert sorted(shuffled) == sorted(allocate(needs, budget))


def test_three_small_calls_answer_whole_beside_a_large_one_in_either_order() -> None:
    assert allocate([200_000, 2_000, 2_000, 2_000], 40_000) == [34_000, 2_000, 2_000, 2_000]
    assert allocate([2_000, 2_000, 2_000, 200_000], 40_000) == [2_000, 2_000, 2_000, 34_000]


def test_two_large_calls_split_what_the_small_one_leaves() -> None:
    assert allocate([50_000, 1_000, 50_000], 21_000) == [10_000, 1_000, 10_000]


def test_no_call_and_no_budget() -> None:
    assert allocate([], 1_000) == []
    assert allocate([10, 20], 0) == [0, 0]
    assert allocate([10, 20], -5) == [0, 0]
