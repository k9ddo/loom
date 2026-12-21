"""How a reply budget is shared among the calls of one live request: equal shares, and
what a call does not need goes back to the others in equal parts, so a small call is
answered whole beside a large one."""

from __future__ import annotations

from collections.abc import Sequence


def allocate(needs: Sequence[int], budget: int) -> list[int]:
    """Each call's share of `budget`, by water-filling: the calls are taken from the
    smallest need up, each given the lower of its need and an equal part of what is left
    among the calls not yet given theirs. Each share is at most its need, they sum to at
    most `budget`, and equal needs are given in index order. O(n log n)."""
    shares = [0] * len(needs)
    left = max(0, budget)
    order = sorted(range(len(needs)), key=needs.__getitem__)
    for taken, i in enumerate(order):
        share = min(max(0, needs[i]), left // (len(order) - taken))
        shares[i] = share
        left -= share
    return shares
