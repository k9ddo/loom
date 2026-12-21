"""A bounded set of sync tasks in flight: a worker copy turn's requests, the mirrored
phase's worker copy turns, and a pass's namespace source turns. The caller starts each task
once `room` returns and its own checks (the budget, a stop, the first error) allow it; `run`
then waits for those still in flight, or cancels them when it is cancelled, and raises the
first error a task raised, a stop before any other."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any


class InFlight:
    """Tasks in flight, at most `limit` at once."""

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.running: set[asyncio.Task[Any]] = set()
        self.error: BaseException | None = None  # an error a task raised, a stop first

    def start(self, work: Coroutine[Any, Any, Any]) -> None:
        self.running.add(asyncio.create_task(work))

    async def room(self) -> None:
        """Take the finished tasks' outcomes, waiting until another may start."""
        await self.settle(self.limit - 1)

    async def settle(self, until: int) -> None:
        """Take the outcome of every finished task, waiting until at most `until` are
        still in flight."""
        while True:
            for task in [t for t in self.running if t.done()]:
                self.running.discard(task)
                if task.cancelled():
                    continue
                if (error := task.exception()) is not None and _outranks(error, self.error):
                    self.error = error
            if len(self.running) <= until:
                return
            await asyncio.wait(self.running, return_when=asyncio.FIRST_COMPLETED)

    async def cancel(self) -> None:
        """Cancel every task in flight and wait until each has stopped."""
        for task in self.running:
            task.cancel()
        if self.running:
            await asyncio.wait(self.running)
        for task in self.running:
            # A task that raised just before the cancel: read its error so it is not
            # reported as never retrieved; the cancel is what ends the work.
            if not task.cancelled():
                task.exception()
        self.running.clear()

    async def finish(self) -> None:
        """Wait for the tasks still in flight, or cancel them when the wait is cancelled,
        so none outlives the caller."""
        try:
            await self.settle(0)
        except asyncio.CancelledError:
            await self.cancel()
            raise

    async def run(self, starts: Callable[[InFlight], Awaitable[None]]) -> None:
        """Run `starts`, which starts the tasks; then wait for those in flight and raise
        the error one kept. A cancel reaches every task in flight."""
        try:
            await starts(self)
        except asyncio.CancelledError:
            await self.cancel()
            raise
        finally:
            await self.finish()
        if self.error is not None:
            raise self.error


def _outranks(error: BaseException, kept: BaseException | None) -> bool:
    """Whether `error` replaces the one kept: only a stop (`PassStopped`, not an
    `Exception`) replaces an ordinary error, which the pass must see rather than record as
    a failure. Among ordinary errors the first taken stays."""
    return kept is None or (isinstance(kept, Exception) and not isinstance(error, Exception))
