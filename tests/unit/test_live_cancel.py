"""A run statement still running at its leg's deadline is killed by its query id while its
response is still open, on its pinned host and then on every replica, within the time the
broker leaves before its cut. The leg is cut off at the deadline either way; its stats say
whether a kill's answer, or the target's own time limit, proved the statement stopped."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Coroutine
from dataclasses import replace
from typing import Any

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from server.clients import upstream_draw
from server.core.logging_config import request_id_var
from server.live.app import broker
from server.live.app.engines import clickhouse
from server.live.domain.model import Estimate, Leg, LegContext, LegResult, SourceRow
from server.observability import metrics
from tests.fixtures.live.clickhouse import (
    HANG,
    ScriptedClient,
    ch_operation,
    clickhouse_registration,
    compact,
    serve,
    source_row,
)
from tests.fixtures.live.registrations import reach

REG = clickhouse_registration()
OP = ch_operation()
HEADER = list(OP.columns)
REPLICAS = ["r1.example.com", "r2.example.com"]
QID = "loom_req-1_0a1b2c3d_2_0_run"
NOTHING_TO_KILL = DatabaseError(
    "Code: 785. DB::Exception: There is no query to kill. (NOTHING_TO_KILL) (version 26.12.2.9)"
)
TIMED_OUT = (
    b"Code: 159. DB::Exception: Timeout exceeded: elapsed 1.0 seconds, maximum: 1. "
    b"(TIMEOUT_EXCEEDED) (version 26.12.2.9)\n"
)


@pytest.fixture
def cancels(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """Each `loom.live.cancel_total` tick, by whether it was confirmed."""
    seen: list[bool] = []
    monkeypatch.setattr(metrics, "record_live_cancel", lambda *, confirmed: seen.append(confirmed))
    return seen


def _hosts(monkeypatch: pytest.MonkeyPatch, **clients: ScriptedClient) -> SourceRow:
    """A source on `pinned` with replicas `r1` and `r2`, each host's client the one
    named after it."""
    row = source_row(REG, replica_hosts=REPLICAS)
    by_host = {"ch.example.com": clients["pinned"], REPLICAS[0]: clients["r1"]}
    by_host[REPLICAS[1]] = clients["r2"]
    serve(monkeypatch, row, clients["pinned"])

    async def build(target: Any, **_: Any) -> ScriptedClient:
        return by_host[target["host"]]

    monkeypatch.setattr(clickhouse.remote_clickhouse, "client", build)
    return row


def _clients(*running: str) -> dict[str, ScriptedClient]:
    """A client per host, the statement running on each host named."""
    made = {h: ScriptedClient(compact(HEADER)) for h in ("pinned", "r1", "r2")}
    for host in running:
        made[host].running[QID] = asyncio.Event()
    return made


def _ctx() -> LegContext:
    now = time.monotonic()
    return LegContext(
        org="acme",
        request_id="req-1",
        index=2,
        deadline=now + 30,
        request_deadline=now + 31,
        principal="p-alice",
        traceparent="",
        nonce="0a1b2c3d",
    )


async def _cancel(row: SourceRow, *, within: float = 2.0) -> bool:
    return await clickhouse.cancel(row, _ctx(), QID, op=OP.id, until=time.monotonic() + within)


async def test_a_kill_the_pinned_host_confirms_asks_no_replica(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients = _clients("pinned")
    assert await _cancel(_hosts(monkeypatch, **clients)) is True
    assert [c.kills() for c in clients.values()] == [[QID], [], []]
    assert clients["pinned"].running[QID].is_set()


async def test_a_statement_the_pinned_host_does_not_list_is_killed_on_every_replica(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A statement the pinned host no longer lists may run on a replica its connection
    reached: only a kill's answer that lists it proves it stopped."""
    clients = _clients("r2")
    assert await _cancel(_hosts(monkeypatch, **clients)) is True
    assert [c.kills() for c in clients.values()] == [[QID], [QID], [QID]]


async def test_nothing_to_kill_anywhere_is_unconfirmed_and_quiet(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=clickhouse.__name__)
    clients = _clients()
    for c in clients.values():
        c.kill_error = NOTHING_TO_KILL
    assert await _cancel(_hosts(monkeypatch, **clients)) is False
    assert caplog.records == []


async def test_a_kill_the_target_refuses_is_unconfirmed_and_logged_by_its_name(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=clickhouse.__name__)
    held = ScriptedClient(compact(HEADER))
    held.kill_error = DatabaseError(
        "Code: 497. DB::Exception: loom_reader: Not enough privileges on ch.example.com. "
        "(ACCESS_DENIED) (version 26.12.2.9)"
    )
    row = source_row(REG)
    serve(monkeypatch, row, held)
    assert await _cancel(row) is False
    [record] = caplog.records
    assert record.getMessage() == "live clickhouse kill failed: ACCESS_DENIED"
    assert "loom_reader" not in caplog.text and "ch.example.com" not in caplog.text


async def test_a_kill_with_no_time_left_sends_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    clients = _clients("pinned")
    assert await _cancel(_hosts(monkeypatch, **clients), within=0.0) is False
    assert [c.kills() for c in clients.values()] == [[], [], []]


async def test_a_kill_names_the_statement_and_is_tagged_as_its_kill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients = _clients("pinned")
    await _cancel(_hosts(monkeypatch, **clients))
    [kill] = clients["pinned"].queries
    assert kill["sql"] == clickhouse.KILL_SQL
    assert kill["parameters"] == {"qid": QID}
    assert kill["settings"]["query_id"] == QID.removesuffix("_run") + "_kill"


# ---- through the broker


def _leg() -> Leg:
    return Leg(
        id="c0",
        registration=REG,
        kind="op",
        runner=clickhouse.run_operation,
        operation=OP,
        params={"service": "api"},
        named=True,
    )


async def _run(*legs: Leg, wait_s: float = 1.0) -> list[LegResult]:
    return await broker.run(list(legs), time.monotonic() + wait_s, reach())


def _served(monkeypatch: pytest.MonkeyPatch, *bodies: Any) -> ScriptedClient:
    return serve(monkeypatch, source_row(REG), ScriptedClient(*bodies))


async def test_a_hanging_statement_is_killed_inside_its_window(
    monkeypatch: pytest.MonkeyPatch, cancels: list[bool]
) -> None:
    client = _served(monkeypatch, HANG)
    started = time.monotonic()
    [result] = await _run(_leg())
    assert time.monotonic() - started < 1.0
    assert (result.state, result.reason) == ("cut_off", "deadline")
    assert result.stats is not None and result.stats.cancel_confirmed is True
    [run] = client.calls
    assert client.kills() == [run["settings"]["query_id"]]
    assert result.stats.remote_query_id == run["settings"]["query_id"]
    assert result.stats.upstream_calls == 2
    assert cancels == [True]


async def test_the_kill_is_sent_while_the_response_is_open(
    monkeypatch: pytest.MonkeyPatch, cancels: list[bool]
) -> None:
    """Closed first, a statement that stopped on the close would leave nothing to kill,
    and the kill could not prove it stopped."""
    client = _served(monkeypatch, [compact(HEADER, ["2026-01-01", "1"]), HANG])
    [result] = await _run(_leg())
    assert (result.state, result.reason) == ("cut_off", "deadline")
    assert result.stats is not None and result.stats.cancel_confirmed is True
    [body] = client.opened
    assert body.closed and client.running == {}
    assert cancels == [True]


async def test_a_kill_that_proves_nothing_still_cuts_the_leg(
    monkeypatch: pytest.MonkeyPatch, cancels: list[bool]
) -> None:
    client = _served(monkeypatch, HANG)
    client.kill_error = NOTHING_TO_KILL
    [result] = await _run(_leg())
    assert (result.state, result.reason) == ("cut_off", "deadline")
    assert result.stats is not None and result.stats.cancel_confirmed is False
    assert cancels == [False]


@pytest.mark.parametrize(
    "body",
    [
        DatabaseError(TIMED_OUT.decode()),
        [compact(HEADER, ["2026-01-01", "1"]), b"__exception__\n", TIMED_OUT],
    ],
    ids=["before-rows", "after-rows"],
)
async def test_a_statement_the_target_timed_out_is_cut_and_confirmed(
    monkeypatch: pytest.MonkeyPatch, cancels: list[bool], body: Any
) -> None:
    client = _served(monkeypatch, body)
    [result] = await _run(_leg(), wait_s=5.0)
    assert (result.state, result.reason, result.table) == ("cut_off", "deadline", None)
    assert result.stats is not None and result.stats.cancel_confirmed is True
    assert client.kills() == [] and cancels == []


async def test_each_kill_names_only_its_own_statement(
    monkeypatch: pytest.MonkeyPatch, cancels: list[bool]
) -> None:
    """Two requests that share a request id (an SDK's retry) on one target: the first
    one's deadline kills only its own statement, which the attempt's nonce tells apart,
    and the other runs on to its answer."""
    release = asyncio.Event()
    client = _served(monkeypatch, [compact(HEADER, ["2026-01-01", "1"]), release])
    token = request_id_var.set("req-7")
    try:
        first = asyncio.create_task(_run(_leg()))
        second = asyncio.create_task(_run(_leg(), wait_s=10.0))
    finally:
        request_id_var.reset(token)
    [cut] = await first
    assert (cut.state, cut.reason) == ("cut_off", "deadline")
    assert cut.stats is not None and cut.stats.cancel_confirmed is True
    assert client.kills() == [cut.stats.remote_query_id]
    [running] = client.running
    release.set()
    [answered] = await second
    assert (answered.state, answered.rows) == ("searched", 1)
    assert answered.stats is not None and answered.stats.remote_query_id == running
    assert client.kills() == [cut.stats.remote_query_id] and running not in client.kills()
    assert cancels == [True]


@pytest.mark.parametrize("late", ["estimate", "draw"])
async def test_a_leg_out_of_time_before_its_run_sends_no_statement(
    monkeypatch: pytest.MonkeyPatch, cancels: list[bool], late: str
) -> None:
    """An estimate that answers at the deadline, or a run's budget draw that reaches it,
    leaves the leg no time: it is cut with its estimate, and neither a statement nor a
    kill is sent."""
    client = _served(monkeypatch, HANG)
    ctx = replace(_ctx(), deadline=time.monotonic() + 0.05)
    found = Estimate(600, 1, 1, 1_000, True, False)
    draws: list[str] = []

    async def past_deadline() -> None:
        await asyncio.sleep(ctx.remaining_s() + 0.01)

    async def estimate(*_: Any) -> tuple[Estimate, bool]:
        if late == "estimate":
            await past_deadline()
        return found, False

    async def draw(scope: str) -> None:
        draws.append(scope)
        await past_deadline()

    monkeypatch.setattr(clickhouse, "estimate", estimate)
    monkeypatch.setattr(upstream_draw, "draw", draw)
    answer = await clickhouse.run_operation(_leg(), ctx)
    assert (answer.state, answer.reason, answer.estimate) == ("cut_off", "deadline", found)
    assert answer.stats is not None
    assert (answer.stats.upstream_calls, answer.stats.cancel_confirmed) == (1, None)
    assert draws == ([] if late == "estimate" else ["default"])
    assert client.calls == [] and client.kills() == [] and cancels == []


async def test_a_leg_the_broker_cuts_kills_its_statement_after_answering(
    monkeypatch: pytest.MonkeyPatch, cancels: list[bool]
) -> None:
    """Cut past its deadline, the leg's read is closed at once and the kill runs on: its
    answer reaches only the metric."""
    client = _served(monkeypatch, HANG)
    deferred: list[Coroutine[Any, Any, None]] = []
    monkeypatch.setattr(clickhouse, "create_deferred_task", lambda coro, **_: deferred.append(coro))
    row = source_row(REG)
    sent = clickhouse.statement_settings(row, _ctx(), time.monotonic() + 30, "run", op=OP.id)
    task = asyncio.create_task(
        clickhouse._run(row, _ctx(), _leg(), clickhouse.statement_of(OP), OP, sent)
    )
    await client.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    [kill] = deferred
    await kill
    assert client.kills() == [sent["query_id"]]
    assert len(cancels) == 1
