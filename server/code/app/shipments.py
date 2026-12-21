"""The state reads behind the freshness of an entry another Loom instance indexes.

Another process applies such an entry's shipments. A shipment names itself in the
entry's state (`SHIPMENT_UNFINISHED_KEY`) right before its first write to the index,
and at its end records itself as the last one applied (`SHIPMENT_KEY`), moves the head
and empties that row. So an answer of such an entry reads the entry's state twice: once
before its first read of index rows and once after its last, each sequentially
consistent. A shipment that wrote any row between the two shows in one of them
(`ShipmentWatch.moved`), and the answer is then labelled stale.

A code call makes those two statements for every externally indexed namespace it reads
together: a search fan-out or a repository group reads the state of all its members in
one statement before and one after (`Round`, `fan_out_round`). Everything the answer
says of such a namespace's state is built from these rows, so nothing about it is cached
per process. A namespace this deployment indexes itself reads nothing here.

The read after is made by the task that made the round, once its reads are done. A task
it starts (a fan-out's member, a lead block's leg) may end while another still reads, so
its own block is provisional, from the read before, and is replaced or dropped by the
task that made the round. A check that compares the two reads itself (a build at one
head, an answer at the head's commit) makes a read after of its own.

A round lasts as long as the request, or the worker pass, it was made in (its work bag,
`server.core.request_work`): a later one in the same task starts its own. Calls one
request makes one after another share it, each still reading after its own last read.

When the first read shows a shipment applied less than `ch_read_your_writes_window_s`
ago, the call's data reads of that namespace run sequentially consistent too (`recent`):
a replica that has not fetched the last round's parts then cannot serve an answer both
reads call settled.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from server.code.domain.index.repos import externally_indexed, repo_for_namespace
from server.code.domain.index.state import (
    SHIPMENT_KEY,
    IndexState,
    shipment_unfinished,
)
from server.core import request_work
from server.core.ch import sequential_reads
from server.observability import degradations
from server.settings import settings

# The stale_reason of a block whose rows were, or may have been, read while a shipment
# was half applied.
SHIPMENT_UNFINISHED = "shipment_unfinished"


@dataclass(frozen=True)
class ShipmentWatch:
    """The shipment marks of an entry another Loom instance indexes, as one statement
    read them: whether its state names a shipment that is not applied to its end, its
    head, and the shipment it applied last. `unread`: the state could not be read, so
    nothing is known of the rows read after it."""

    unfinished: bool = False
    head: str = ""
    applied: str = ""
    unread: bool = False

    def moved(self, later: ShipmentWatch) -> bool:
        """Whether a shipment was being applied at this read or at `later`, or was
        applied whole between them. One that begins and ends in between names no
        shipment at either read, but leaves another last shipment, and another head
        unless it is a complete snapshot of the head's own commit."""
        named = self.unfinished or later.unfinished
        return named or (self.head, self.applied) != (later.head, later.applied)


def marks_of(state: IndexState | None) -> ShipmentWatch:
    """The marks in state rows one statement read; `unread` for None."""
    if state is None:
        return ShipmentWatch(unread=True)
    return ShipmentWatch(
        unfinished=shipment_unfinished(state, external=True),
        head=str((state.get("git_head") or {}).get("value") or ""),
        applied=str((state.get(SHIPMENT_KEY) or {}).get("value") or ""),
    )


def external(org: str, ns: str) -> bool:
    """Whether another Loom instance indexes the namespace's entry."""
    return externally_indexed(repo_for_namespace(org, ns))


@dataclass
class Round:
    """The two state reads of one code call over the externally indexed namespaces it
    reads. `before` holds each namespace's rows as the read before the call's first
    index read gave them, `after` as the newest read after gave them; None for a read
    that failed. `deferred`: a fan-out made the round and reads `after` once every member
    has answered (`fan_out_round`)."""

    repo: Any
    org: str
    deferred: bool = False
    before: dict[str, IndexState | None] = field(default_factory=dict)
    after: dict[str, IndexState | None] = field(default_factory=dict)
    # ClickHouse's clock in ns at the read before, 0 when no row was read
    clock_ns: int = 0
    # the task that made the round, which alone makes an answer's read after
    owner: asyncio.Task[Any] | None = field(default_factory=asyncio.current_task)
    # the work bag of the request or worker pass that made the round; None outside both
    work: request_work.RequestWork | None = field(default_factory=request_work.current)

    def reads_after(self) -> bool:
        """Whether an answer this task makes reads after: in the task that made the round,
        unless a fan-out made it and reads after itself."""
        return not self.deferred and asyncio.current_task() is self.owner

    def covers(self, ns: str) -> bool:
        return ns in self.before

    def watch(self, ns: str) -> ShipmentWatch:
        """The marks the read before gave."""
        return marks_of(self.before.get(ns))

    def latest(self, ns: str) -> IndexState | None:
        """The rows of the newest read of `ns`: after, once it is read."""
        return self.after[ns] if ns in self.after else self.before.get(ns)

    def recent(self, ns: str) -> bool:
        """Whether the read before shows the namespace's last shipment applied less than
        `ch_read_your_writes_window_s` ago, on ClickHouse's clock."""
        window_ns = float(settings.ch_read_your_writes_window_s) * 1e9
        row = (self.before.get(ns) or {}).get(SHIPMENT_KEY) or {}
        version = int(row.get("version") or 0)
        if window_ns <= 0 or not row.get("value") or not version or not self.clock_ns:
            return False
        return self.clock_ns - version < window_ns

    async def read_before(self, namespaces: list[str]) -> None:
        """The read before, in one statement, of those of `namespaces` this round has
        not read yet. Fail-open: a failed read is noted and leaves them unread."""
        missing = [ns for ns in dict.fromkeys(namespaces) if ns not in self.before]
        if not missing:
            return
        try:
            with sequential_reads():
                states, clock_ns = await self.repo.state_with_clock(self.org, missing)
        except Exception as err:  # noqa: BLE001 — unknown freshness, not an error
            degradations.partial("code_index", "as_of_unread", err)
            self.before.update(dict.fromkeys(missing))
            return
        self.before.update({ns: states.get(ns, {}) for ns in missing})
        self.clock_ns = clock_ns or self.clock_ns

    async def settle(self, namespaces: list[str]) -> None:
        """The read after, in one statement, of those of `namespaces` this round covers.
        Fail-open as `read_before`."""
        wanted = [ns for ns in dict.fromkeys(namespaces) if ns in self.before]
        if not wanted:
            return
        try:
            with sequential_reads():
                states, _ = await self.repo.state_with_clock(self.org, wanted)
        except Exception as err:  # noqa: BLE001 — unknown freshness, not an error
            degradations.partial("code_index", "as_of_unread", err)
            self.after.update(dict.fromkeys(wanted))
            return
        self.after.update({ns: states.get(ns, {}) for ns in wanted})


# The round of the code call this task serves; a task a fan-out starts inherits it.
_ROUND: ContextVar[Round | None] = ContextVar("code_shipment_round", default=None)


def current(org: str) -> Round | None:
    """The call's round for `org`, None when the call has none: a round an earlier
    request or worker pass left in this task is not the call's."""
    rnd = _ROUND.get()
    if rnd is None or rnd.org != org or rnd.work is not request_work.current():
        return None
    return rnd


async def begin(repo: Any, org: str, namespaces: list[str]) -> Round | None:
    """The call's round, with the read before made for every externally indexed
    namespace of `namespaces` it has not read: one statement, none when every namespace
    is indexed here or already read. None when the call reads no externally indexed
    namespace."""
    shipped = [ns for ns in dict.fromkeys(namespaces) if external(org, ns)]
    rnd = current(org)
    if not shipped:
        return rnd
    if rnd is None:
        rnd = Round(repo, org)
        _ROUND.set(rnd)
    await rnd.read_before(shipped)
    return rnd


@asynccontextmanager
async def fan_out_round(repo: Any, org: str, namespaces: list[str]) -> AsyncIterator[Round | None]:
    """The round of a fan-out over `namespaces`: the read before for all its externally
    indexed members in one statement, and members that read nothing after. The fan-out
    reads after once every member has answered (`Round.settle`) and makes each such
    member's block again from it. None, and no statement, when no member is externally
    indexed. The call's round is restored when the fan-out ends."""
    shipped = [ns for ns in dict.fromkeys(namespaces) if external(org, ns)]
    if not shipped:
        yield None
        return
    rnd = Round(repo, org, deferred=True)
    token = _ROUND.set(rnd)
    try:
        await rnd.read_before(shipped)
        yield rnd
    finally:
        _ROUND.reset(token)


def recorded_state(org: str, ns: str) -> IndexState | None:
    """The newest rows the call's round read for an externally indexed namespace, None
    when the call read none (or the read failed). What a reader that compares an
    external entry's recorded stamps takes instead of a state read of its own."""
    rnd = current(org)
    return rnd.latest(ns) if rnd is not None else None
