"""The upstream budget a source worker's turn paces its own calls to
(docs/architecture/upstream-budgets.md#remote-holders).

A worker calls its upstream itself, outside every Loom process, so it cannot draw a call
at a time as a native turn does: its turn holds a reservation instead. The claim reserves
a share for the turn, each later exchange that asks for one renews it (`put`, `stored`,
`commit` and `knowledge.source.worker.renew`), and the turn's last commit releases it.
The share is the `sync` principal's, so every turn on one worker connection, and a native
turn on the same budget, split one share; it runs at the rate a namespace admin declared
for the source when there is one. The rate-limit answers an exchange reports are counted
as the server's own draws count theirs, and taught to the budget in one write before the
share is renewed, so the share it is given already waits as the upstream asked. Every
time on the wire is relative: the worker's clock is not the store's.
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from server.core import gcra, upstream_budget
from server.core.upstream_budget import BudgetKey, Declared
from server.knowledge.api.models_source_worker import (
    KnowledgeSourceWorkerBudget,
    KnowledgeSourceWorkerRateLimitAnswer,
)
from server.knowledge.app import source_draw
from server.knowledge.app.conformance import CONTRACT_V2
from server.knowledge.domain.sources import UPSTREAM_DISABLED, KnowledgeSource
from server.observability.metrics import record_upstream_answer
from server.settings import settings

# The word that says a put takes `created_at` and `source_author` and stores them.
PUT_DATES: Final = "put_dates"
# The words every claim answers as `server_features`: what this server serves of the
# worker protocol. A worker sends a field only when its word is listed. The claim adds
# a word that holds only while every live process serves it, as `access_lists`.
# `upstream_disabled`: a commit takes that error code and its `disabled_action`.
WORKER_FEATURES: Final = ("budget_reservations", CONTRACT_V2, PUT_DATES, UPSTREAM_DISABLED)
# Whom a worker turn's reservation is held for: the share every sync turn of the budget
# splits.
PRINCIPAL: Final = "sync"


@dataclass(frozen=True, slots=True)
class TurnBudget:
    """One worker turn's hold on its source's upstream budget: the budget, the turn as
    the hold names it, and the rate a namespace admin declared for the source."""

    key: BudgetKey
    holder: str
    declared: Declared | None

    @classmethod
    def of(cls, src: KnowledgeSource, holder: str, detail: Mapping[str, Any]) -> TurnBudget:
        """The hold of the turn `holder` on `src`, with the rate declared in `detail`, the
        sync state its caller read. A worker turn draws one method class."""
        credential, upstream = source_draw.key_parts(src)
        declared = source_draw.declared_of(src, detail).get("default")
        return cls(BudgetKey(src.org, credential, upstream), holder, declared)

    async def observe(self, answers: Sequence[KnowledgeSourceWorkerRateLimitAnswer]) -> None:
        """Count each rate-limit answer of an exchange, then teach the budget all of them
        in one write (`_folded`); never raised: answers the store did not take cost only
        what they would have taught."""
        if not answers:
            return
        now = time.time()
        # Copied: the model keys its headers by the allowed names, a narrower type.
        seen = [
            gcra.parse_headers(a.status, {name: v for name, v in a.headers.items()}, now=now)
            for a in answers
        ]
        for one in seen:
            record_upstream_answer(
                kind=self.key.upstream,
                method_class=self.key.method_class,
                throttled=one.throttled,
                unparsed=len(one.unparsed),
            )
        await upstream_budget.report(self.key, _folded(seen), declared=self.declared)

    async def lease(self, want_rps: float) -> KnowledgeSourceWorkerBudget:
        """Reserve up to `want_rps` for the turn, replacing its share. A store that does
        not answer grants nothing: the share is 0 for one lease, so the worker waits and
        asks again as often as it renews a granted share, and an outage multiplies no
        renewal."""
        declared = self.declared is not None
        try:
            got = await upstream_budget.reserve(
                self.key,
                "sync",
                principal=PRINCIPAL,
                holder=self.holder,
                want_rps=want_rps,
                declared=self.declared,
            )
        except upstream_budget.Unavailable:
            lease_s = float(settings.upstream_budget_lease_seconds)
            return KnowledgeSourceWorkerBudget(rps=0.0, ends_in_s=lease_s, declared=declared)
        # A pause is answered only while it runs, so it ends after `at`.
        paused = (got.paused_until - got.at).total_seconds() if got.paused_until else 0.0
        return KnowledgeSourceWorkerBudget(
            rps=got.rps,
            ends_in_s=(got.until - got.at).total_seconds(),
            paused_for_s=paused,
            declared=declared,
        )

    async def end(self) -> None:
        """Release the turn's share; never raised: a share left behind ends by itself."""
        await upstream_budget.release(self.key, holder=self.holder)


def _folded(seen: Sequence[gcra.Observation]) -> gcra.Observation:
    """The answers of one exchange as one observation, which teaches the budget what each
    would (`gcra.observe`): throttled when any was, the longest wait any asked for and the
    lowest limit any stated. A worker's turn ends at its first rate limit, so the
    throttles of one exchange count once."""
    waits = [one.retry_after_s for one in seen if one.throttled and one.retry_after_s is not None]
    resets = [one.reset_s for one in seen if one.remaining == 0 and one.reset_s]
    return gcra.Observation(
        throttled=any(one.throttled for one in seen),
        retry_after_s=max(waits, default=None),
        limit_rps=min((one.limit_rps for one in seen if one.limit_rps), default=None),
        remaining=0 if resets else None,
        reset_s=max(resets, default=None),
    )
