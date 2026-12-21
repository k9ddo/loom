"""ClickHouse client hygiene and backpressure.

Every statement carries its class deadline; an INSERT is retried after a
dropped socket only under a per-batch deduplication token; a reconnect is a
generation change that no task can trigger twice and that never closes a
client under a statement still running on it; the pool has a slot gate that
fails fast with 503 OVERLOADED and reports its waiters, and best-effort work
never waits for a slot.
"""

from __future__ import annotations

import asyncio
import time
from contextlib import AsyncExitStack
from typing import Any

import pytest
from clickhouse_connect.driver.binding import use_form_encoding
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError

import server.core.ch as ch_mod
from server.core import ch_errors, ch_writes
from server.core.errors import BackendTimeoutError, BackendUnavailableError, OverloadedError
from server.core.tenant_pool import TenantPool
from server.settings import settings
from tests.unit.clock_fake import ManualClock, idle_time

_NET = "Network Error: Server disconnected"


class _Result:
    column_names = ("name", "type")
    result_rows = [("a", "Int64"), ("b", "String")]


class _FakeAsync:
    """One driver client. `plan` maps a statement prefix to a list of behaviours consumed
    per call: an exception instance (raised), a float (seconds to hang), an asyncio.Event
    (hang until it is set), or None (succeed)."""

    def __init__(self, gen: int = 0, plan: dict[str, list[Any]] | None = None) -> None:
        self.gen = gen
        self.plan = plan or {}
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.closed = False

    async def _act(self, kind: str, key: str, settings: dict[str, Any] | None) -> None:
        self.calls.append((kind, key, dict(settings or {})))
        for prefix, steps in self.plan.items():
            if key.startswith(prefix) and steps:
                step = steps.pop(0)
                if isinstance(step, BaseException):
                    raise step
                if isinstance(step, asyncio.Event):
                    await step.wait()
                if isinstance(step, (int, float)) and step > 0:
                    await asyncio.sleep(float(step))
                return

    async def query(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
        await self._act("query", sql, settings)
        return _Result()

    async def command(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
        await self._act("command", sql, settings)

    async def insert(
        self,
        table: str,
        data: Any,
        column_names: Any = None,
        column_type_names: Any = None,
        settings: Any = None,
    ) -> None:
        await self._act("insert", table, settings)

    async def raw_query(self, sql: str, parameters: Any = None, settings: Any = None) -> bytes:
        await self._act("raw_query", sql, settings)
        return b"body"

    async def raw_stream(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
        await self._act("raw_stream", sql, settings)
        return _Stream()

    async def close(self) -> None:
        self.closed = True


class _Stream:
    async def __aenter__(self) -> _Stream:
        return self

    async def __aexit__(self, *_a: Any) -> None:
        return None


def _client(monkeypatch: pytest.MonkeyPatch, fake: _FakeAsync, **over: Any) -> Any:
    for k, v in over.items():
        monkeypatch.setattr(settings, k, v)
    c = ch_mod.CHClient()
    c._client = fake
    c.fakes = [fake]

    async def _connect() -> None:
        nf = _FakeAsync(gen=len(c.fakes))
        c.fakes.append(nf)
        c._client = nf

    monkeypatch.setattr(c, "connect", _connect)
    return c


@pytest.fixture(autouse=True)
def _fresh_cache() -> Any:
    ch_mod.describe_cache_clear()
    yield
    ch_mod.describe_cache_clear()


# ---------------------------------------------------------------- classes


def test_statement_classes_follow_the_leading_keyword() -> None:
    assert ch_mod.statement_class("SELECT 1") == "read"
    assert ch_mod.statement_class("  -- note\n WITH a AS (SELECT 1) SELECT * FROM a") == "read"
    assert ch_mod.statement_class("DESCRIBE TABLE loom.memory") == "read"
    assert ch_mod.statement_class("INSERT INTO loom.t (a) VALUES (1)") == "write"
    assert ch_mod.statement_class("/* lw */ UPDATE loom.t SET a = 1 WHERE b = 2") == "write"
    assert ch_mod.statement_class("ALTER TABLE loom.t UPDATE a = 1 WHERE 1") == "ddl"
    assert ch_mod.statement_class("DELETE FROM loom.t WHERE 1") == "ddl"
    assert ch_mod.statement_class("OPTIMIZE TABLE loom.t FINAL") == "ddl"
    assert ch_mod.statement_class("CREATE TABLE IF NOT EXISTS x (a Int8) ENGINE = Memory") == "ddl"
    assert ch_mod.statement_class("SYSTEM FLUSH LOGS") == "ddl"


def test_class_deadlines_come_from_settings_and_a_scope_wins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "ch_timeout_read_s", 30.0)
    monkeypatch.setattr(settings, "ch_timeout_write_s", 60.0)
    monkeypatch.setattr(settings, "ch_timeout_ddl_s", 300.0)
    assert (
        ch_mod.class_timeout_s("read"),
        ch_mod.class_timeout_s("write"),
        ch_mod.class_timeout_s("ddl"),
    ) == (30.0, 60.0, 300.0)
    with ch_mod.statement_timeout(1800):
        assert ch_mod.class_timeout_s("read") == 1800.0
    assert ch_mod.class_timeout_s("read") == 30.0
    monkeypatch.setattr(settings, "ch_timeout_read_s", 0.0)
    assert ch_mod.class_timeout_s("read") == 0.0
    assert "max_execution_time" not in ch_mod.statement_settings("SELECT 1")


async def test_every_statement_sends_its_class_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeAsync()
    c = _client(
        monkeypatch, fake, ch_timeout_read_s=30.0, ch_timeout_write_s=60.0, ch_timeout_ddl_s=300.0
    )
    await c.query_all("SELECT 1")
    await c.execute("ALTER TABLE loom.t UPDATE a = 1 WHERE 1")
    await c.insert("loom.t", [{"a": 1, "b": "x"}])
    by_kind = {k: s for k, _key, s in fake.calls if k != "query" or "DESCRIBE" not in _key}
    assert by_kind["query"]["max_execution_time"] == 30
    assert by_kind["command"]["max_execution_time"] == 300
    assert by_kind["insert"]["max_execution_time"] == 60
    describe = [s for k, key, s in fake.calls if key.startswith("DESCRIBE")]
    assert describe and describe[0]["max_execution_time"] == 30
    # A caller's own bound is kept.
    assert (
        ch_mod.statement_settings("SELECT 1", {"max_execution_time": 5})["max_execution_time"] == 5
    )


async def test_the_driver_read_timeout_is_the_largest_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    async def _fake_get_async_client(**kw: Any) -> Any:
        captured.update(kw)

        class _C:
            async def close(self) -> None: ...

        return _C()

    monkeypatch.setattr(ch_mod.clickhouse_connect, "get_async_client", _fake_get_async_client)
    monkeypatch.setattr(settings, "ch_timeout_read_s", 30.0)
    monkeypatch.setattr(settings, "ch_timeout_write_s", 60.0)
    monkeypatch.setattr(settings, "ch_timeout_ddl_s", 300.0)
    await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 300
    # A bound off (0) counts as the driver's own default, never 1 s.
    monkeypatch.setattr(settings, "ch_timeout_ddl_s", 0.0)
    await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 300
    with ch_mod.statement_timeout(5):
        await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 300
    # A read bound above the ddl one is not cut short by the backstop.
    monkeypatch.setattr(settings, "ch_timeout_read_s", 600.0)
    await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 600
    monkeypatch.setattr(settings, "ch_timeout_read_s", 30.0)
    monkeypatch.setattr(settings, "ch_timeout_ddl_s", 120.0)
    await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 120
    # A client rebuilt inside a short scope still serves every later caller.
    with ch_mod.statement_timeout(5):
        await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 120
    with ch_mod.statement_timeout(600):
        await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 600
    with ch_mod.statement_timeout(450.7):  # never below the statement's own deadline
        await ch_mod.CHClient().connect()
    assert captured["send_receive_timeout"] == 451


# ------------------------------------------------------------- retries


def test_transient_network_predicate_sees_the_driver_wrapper() -> None:
    assert ch_errors.is_transient_network_error(OperationalError(_NET))
    assert ch_errors.is_transient_network_error(ConnectionResetError("peer"))
    assert not ch_errors.is_transient_network_error(DatabaseError("Code: 60. Table missing"))
    assert not ch_errors.is_transient_network_error(OperationalError("Code: 241. Memory limit"))
    assert not ch_errors.is_transient_network_error(TimeoutError())  # loom's own deadline


async def test_insert_retries_a_dropped_socket_under_one_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"loom.t": [OperationalError(_NET)]})
    c = _client(monkeypatch, fake)
    rows = [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
    await c.insert("loom.t", rows)
    first = [s for k, _t, s in fake.calls if k == "insert"]
    second = [s for k, _t, s in c.fakes[1].calls if k == "insert"]
    assert len(first) == 1 and len(second) == 1 and len(c.fakes) == 2
    assert first[0]["insert_deduplication_token"] == second[0]["insert_deduplication_token"]
    assert first[0]["insert_deduplicate"] == 1 and second[0]["insert_deduplicate"] == 1
    # A second batch of identical content is a different batch.
    await c.insert("loom.t", rows)
    third = [s for k, _t, s in c.fakes[1].calls if k == "insert"]
    assert third[1]["insert_deduplication_token"] != third[0]["insert_deduplication_token"]


async def test_exhausted_read_reconnect_is_an_actionable_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"SELECT": [OperationalError(_NET)]})
    c = _client(monkeypatch, fake)

    async def _failed_reconnect(_seen: int) -> None:
        raise OperationalError(_NET)

    monkeypatch.setattr(c, "_reconnect", _failed_reconnect)
    with pytest.raises(BackendUnavailableError) as exc:
        await c.query_all("SELECT 1")
    assert exc.value.status_code == 503
    assert exc.value.code == "BACKEND_UNAVAILABLE"
    assert exc.value.extra["outcome_unknown"] is False


async def test_a_callers_token_names_every_attempt_of_the_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A token naming the row's identity, not the batch, lands two writers of one
    row once; a retry still sends it unchanged."""
    fake = _FakeAsync(plan={"loom.t": [OperationalError(_NET)]})
    c = _client(monkeypatch, fake)
    await c.insert("loom.t", [{"a": 1}], settings={"insert_deduplication_token": "turn:1"})
    await c.insert("loom.t", [{"a": 2}], settings={"insert_deduplication_token": "turn:1"})
    sent = [s for f in c.fakes for k, _t, s in f.calls if k == "insert"]
    assert [s["insert_deduplication_token"] for s in sent] == ["turn:1"] * 3
    assert all(s["insert_deduplicate"] == 1 for s in sent)


async def test_async_batches_deduplicate_through_the_async_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync()
    c = _client(monkeypatch, fake)
    await c.insert(
        "loom.t", [{"a": 1, "b": "x"}], settings={"async_insert": 1, "wait_for_async_insert": 0}
    )
    s = [s for k, _t, s in fake.calls if k == "insert"][0]
    assert s["async_insert"] == 1 and s["async_insert_deduplicate"] == 1
    assert s["insert_deduplication_token"] and "insert_deduplicate" not in s


def test_a_token_the_caller_set_is_kept() -> None:
    # A replay names its batch itself, so a second attempt is dropped as a repeat.
    out = ch_writes.dedup_settings("nonce", {"insert_deduplication_token": "replay:t"})
    assert out["insert_deduplication_token"] == "replay:t" and out["insert_deduplicate"] == 1


def test_token_is_stable_for_a_batch_and_distinct_across_nonces() -> None:
    rows = [{"a": 1, "v": [0.1] * 1536}, {"a": 2, "v": [0.2] * 1536}]
    t1 = ch_writes.insert_dedup_token("loom.t", ["a", "v"], rows, "n1")
    assert t1 == ch_writes.insert_dedup_token("loom.t", ["a", "v"], rows, "n1")
    assert t1 != ch_writes.insert_dedup_token("loom.t", ["a", "v"], rows, "n2")
    assert t1 != ch_writes.insert_dedup_token("loom.u", ["a", "v"], rows, "n1")
    assert t1 != ch_writes.insert_dedup_token("loom.t", ["a", "v"], rows[:1], "n1")
    assert len(t1) == 40


def test_token_reads_a_long_value_by_its_length_and_prefix() -> None:
    """An uploaded original is not hashed whole on the event loop: the nonce
    already tells batches apart."""
    big = b"%PDF" + b"\0" * (8 << 20)
    token = ch_writes.insert_dedup_token
    assert token("loom.t", ["d"], [{"d": big}], "n") == token(
        "loom.t", ["d"], [{"d": big[:-1] + b"x"}], "n"
    )
    assert token("loom.t", ["d"], [{"d": big}], "n") != token(
        "loom.t", ["d"], [{"d": big[:-1]}], "n"
    )
    assert token("loom.t", ["d"], [{"d": "x"}], "n") != token("loom.t", ["d"], [{"d": b"x"}], "n")


async def test_execute_insert_gets_a_token_and_a_mutation_does_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync()
    c = _client(monkeypatch, fake)
    await c.execute("INSERT INTO loom.t (a) SELECT 1")
    await c.execute("ALTER TABLE loom.t UPDATE a = 1 WHERE 1")
    ins, alt = (s for k, _t, s in fake.calls if k == "command")
    assert ins["insert_deduplicate"] == 1 and ins["insert_deduplication_token"]
    assert "insert_deduplication_token" not in alt


async def test_an_insert_sent_without_dedup_gets_no_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an `INSERT … SELECT` that selects only what it has not written carries
    a token: ClickHouse names each block of it by its index, so a retry after a cut
    attempt would drop its first blocks as the attempt's, whatever they hold."""
    fake = _FakeAsync()
    c = _client(monkeypatch, fake)
    bounds = {"min_insert_block_size_rows": 10}
    await c.execute("INSERT INTO loom.t (a) SELECT 1", settings=bounds, dedup=False)
    [sent] = (s for k, _t, s in fake.calls if k == "command")
    assert "insert_deduplication_token" not in sent and "insert_deduplicate" not in sent
    assert sent["min_insert_block_size_rows"] == 10


async def test_execute_answers_the_rows_its_summary_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an `INSERT … SELECT` caller cannot read what the statement wrote: the
    summary's `written_rows`, and 0 for an answer without one or with form parameters."""
    from types import SimpleNamespace

    fake = _FakeAsync()
    answers = iter([SimpleNamespace(summary={"written_rows": "12"}), None])

    async def command(sql: str, parameters: Any = None, settings: Any = None) -> Any:
        await fake._act("command", sql, settings)
        return next(answers)

    monkeypatch.setattr(fake, "command", command)
    c = _client(monkeypatch, fake)
    assert await c.execute("INSERT INTO loom.t (a) SELECT 1") == 12
    assert await c.execute("INSERT INTO loom.t (a) SELECT 1") == 0
    alter = "ALTER TABLE loom.t UPDATE a = {a:String} WHERE 1"
    assert await c.execute(alter, {"a": "x"}, form_params=True) == 0


async def test_form_params_send_long_parameters_in_the_body_under_the_class_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a statement asking for form parameters goes through `command`, which
    keeps every parameter in the URL, loses its class deadline, or when the driver stops
    moving parameters past 4 KiB into the body."""
    fake = _FakeAsync()
    c = _client(monkeypatch, fake, ch_timeout_ddl_s=300.0)
    alter = "ALTER TABLE loom.t UPDATE a = {a:String} WHERE 1"
    await c.execute(alter, {"a": "x"}, form_params=True)
    [(kind, sql, sent)] = fake.calls
    assert (kind, sql, sent["max_execution_time"]) == ("raw_query", alter, 300)
    # What `raw_query` asks before it moves the parameters into form fields.
    assert not use_form_encoding(alter, {"param_a": "x" * 1024})
    assert use_form_encoding(alter, {"param_a": "x" * 5 * 1024})


async def test_a_raw_insert_and_a_read_retry_a_dropped_socket_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"INSERT": [OperationalError(_NET)]})
    c = _client(monkeypatch, fake)
    await c.execute("INSERT INTO loom.t (a) SELECT 1")
    assert len(c.fakes) == 2
    first = [s for k, _t, s in fake.calls if k == "command"]
    second = [s for k, _t, s in c.fakes[1].calls if k == "command"]
    assert first[0]["insert_deduplication_token"] == second[0]["insert_deduplication_token"]
    # A read on the same failure is retried once on a fresh connection.
    c.fakes[1].plan = {"SELECT": [OperationalError(_NET)]}
    assert await c.query_all("SELECT 1") == [
        {"name": "a", "type": "Int64"},
        {"name": "b", "type": "String"},
    ]
    assert len(c.fakes) == 3


# ------------------------------------------------------------ deadlines


async def test_a_hung_statement_is_cut_at_the_class_deadline_and_not_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"SELECT": [5.0]})
    c = _client(monkeypatch, fake, ch_timeout_read_s=0.05, ch_pool_maxsize=4, ch_pool_wait_ms=500)
    before = ch_mod.pool_reading()["timeouts_total"]
    t0 = time.perf_counter()
    with pytest.raises(BackendTimeoutError) as ei:
        await c.query_all("SELECT sleep(5)")
    assert time.perf_counter() - t0 < 1.0
    assert ei.value.status_code == 504 and ei.value.code == "BACKEND_TIMEOUT"
    assert ei.value.to_detail()["statement_class"] == "read"
    assert len([1 for k, _t, _s in fake.calls if k == "query"]) == 1 and len(c.fakes) == 1
    r = ch_mod.pool_reading()
    assert r["in_use"] == 0 and r["timeouts_total"] == before + 1


# ------------------------------------------------------------ slot gate


async def test_slot_gate_fails_fast_with_503_and_counts_waiters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"SELECT slow": [0.4, 0.4]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=1, ch_pool_wait_ms=60, ch_timeout_read_s=30.0)
    holder = asyncio.create_task(c.query_all("SELECT slow 1"))
    await asyncio.sleep(0.02)
    assert ch_mod.pool_reading()["in_use"] == 1
    seen_waiters: list[int] = []

    async def _watch() -> None:
        for _ in range(10):
            await asyncio.sleep(0.005)
            seen_waiters.append(ch_mod.pool_reading()["waiters"])

    watcher = asyncio.create_task(_watch())
    t0 = time.perf_counter()
    with pytest.raises(OverloadedError) as ei:
        await c.query_all("SELECT 2")
    waited = time.perf_counter() - t0
    await watcher
    assert 0.05 <= waited < 0.5
    assert ei.value.status_code == 503 and ei.value.code == "OVERLOADED"
    assert ei.value.to_detail()["retry_after_s"] == 1
    assert max(seen_waiters) == 1
    await holder
    r = ch_mod.pool_reading()
    assert r["in_use"] == 0 and r["waiters"] == 0
    # The refused statement never reached the driver.
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT slow 1"]


async def _until(condition: Any) -> None:
    """Wait for `condition`, failing in 2 s rather than hanging."""
    async with asyncio.timeout(2):
        while True:
            if condition():
                return
            await asyncio.sleep(0.001)


async def test_pool_has_room_counts_free_slots_and_refuses_behind_a_waiter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when optional work is told that the pool has room for statements that would
    wait for a slot: more than are free, or any while another statement waits."""
    fake = _FakeAsync(plan={"SELECT slow": [0.3, 0.3, 0.3]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=2, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    assert ch_mod.pool_has_room(2) and not ch_mod.pool_has_room(3)
    holders = [asyncio.create_task(c.query_all("SELECT slow 1"))]
    await _until(lambda: ch_mod.pool_reading()["in_use"] == 1)
    assert ch_mod.pool_has_room(1) and not ch_mod.pool_has_room(2)
    holders += [asyncio.create_task(c.query_all(f"SELECT slow {n}")) for n in (2, 3)]
    await _until(lambda: ch_mod.pool_reading()["waiters"] == 1)
    assert not ch_mod.pool_has_room(0)
    await asyncio.gather(*holders)
    assert ch_mod.pool_has_room(2)
    # With the gate off no statement waits for a slot.
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 0)
    assert ch_mod.pool_has_room(1000)


def test_a_read_in_a_stops_when_cut_block_is_sent_read_only() -> None:
    """Fails when a read of the block lacks `readonly = 2`, without which ClickHouse does
    not stop a statement whose client closed its connection, when a write of the block
    carries it and is refused, or when it outlives the block."""
    write = "INSERT INTO loom.t (a) VALUES (1)"
    assert "readonly" not in ch_mod.statement_settings("SELECT 1")
    with ch_mod.stops_when_cut():
        assert ch_mod.statement_settings("SELECT 1")["readonly"] == 2
        assert ch_mod.statement_settings("WITH 1 AS a SELECT a")["readonly"] == 2
        assert "readonly" not in ch_mod.statement_settings(write)
        # The caller's own value stands.
        assert ch_mod.statement_settings("SELECT 1", {"readonly": 1})["readonly"] == 1
    assert "readonly" not in ch_mod.statement_settings("SELECT 1")


def test_shared_work_started_in_a_stops_when_cut_block_is_sent_as_any_read() -> None:
    """Fails when a cache fill or a task other requests join, started inside the block,
    carries the block's `readonly = 2`: that work's answer is every request's, so a
    profile that refuses the setting would fail a read every request shares."""
    with ch_mod.stops_when_cut():
        with ch_mod.shared_work():
            assert "readonly" not in ch_mod.statement_settings("SELECT 1")
        assert "readonly" not in ch_mod.shared_context().run(ch_mod.statement_settings, "SELECT 1")
        assert ch_mod.statement_settings("SELECT 1")["readonly"] == 2


async def test_the_fact_legs_shared_probes_are_not_sent_as_a_cut_callers_read() -> None:
    """Fails when the key-axis probe or the patch-part probe, awaited inside a
    `stops_when_cut()` block, carries the block's `readonly = 2`: each keeps a refused
    read as every search's reading."""
    from server.core.vectors import patch_parts
    from server.memory.app.retrieval import key_axis

    sent: list[bool] = []

    class _Probe:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            sent.append("readonly" in ch_mod.statement_settings("SELECT 1"))
            return []

    with ch_mod.stops_when_cut():
        await key_axis.key_axis_auto("org", "ns-read-when-cut", ch=_Probe())
        await patch_parts.probe_patch_parts(_Probe())
    assert sent == [False, False]


async def test_best_effort_work_holds_its_kinds_slots_and_never_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A best-effort statement (the code ops' lead block) past its kind's slots is refused
    at once with BusyError, before it is sent, while a request's own read still runs."""
    fake = _FakeAsync(plan={"SELECT slow": [0.3]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    slots = ch_mod.BestEffortSlots(limit=1)
    first, second = (ch_mod.BestEffortClaim(slots, asyncio.Semaphore(1)) for _ in range(2))

    async def _held() -> None:
        with ch_mod.best_effort(first):
            await c.query_all("SELECT slow")

    holder = asyncio.create_task(_held())
    await asyncio.sleep(0.02)
    assert slots.in_use == 1
    with ch_mod.best_effort(second), pytest.raises(ch_mod.BusyError) as ei:
        await c.query_all("SELECT refused")
    assert ei.value.status_code == 503
    assert second.refused and not first.refused
    await c.query_all("SELECT own")
    await holder
    assert slots.in_use == 0
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT slow", "SELECT own"]


async def test_best_effort_work_is_refused_at_once_when_the_pool_is_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A full pool refuses a best-effort statement without the `ch_pool_wait_ms` wait a
    request's own read takes, so it never queues for the slot that read is waiting on."""
    fake = _FakeAsync(plan={"SELECT slow": [0.3]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=1, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    holder = asyncio.create_task(c.query_all("SELECT slow"))
    await asyncio.sleep(0.02)
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=8), asyncio.Semaphore(4))
    with ch_mod.best_effort(claim), pytest.raises(ch_mod.BusyError):
        await c.query_all("SELECT refused")
    assert claim.refused and not claim.held
    await holder
    with ch_mod.best_effort(claim):
        await c.query_all("SELECT later")
    assert claim.held and claim.slots.in_use == 0
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT slow", "SELECT later"]


async def test_a_cancelled_best_effort_statement_gives_its_slots_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"SELECT slow": [5.0]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=2, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=1), asyncio.Semaphore(1))

    async def _leg() -> None:
        with ch_mod.best_effort(claim):
            await c.query_all("SELECT slow")

    leg = asyncio.create_task(_leg())
    await asyncio.sleep(0.02)
    assert claim.slots.in_use == 1 and ch_mod.pool_reading()["in_use"] == 1
    leg.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leg
    assert claim.slots.in_use == 0 and ch_mod.pool_reading()["in_use"] == 0
    assert not claim.refused


async def test_a_cancelled_statement_gives_back_only_the_width_it_took(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A statement cancelled while it waits for its caller's width releases nothing; one
    cancelled in flight gives its width back with its share."""
    fake = _FakeAsync(plan={"SELECT slow": [5.0]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    slots, width = ch_mod.BestEffortSlots(limit=4), asyncio.Semaphore(1)

    async def _leg(sql: str) -> None:
        with ch_mod.best_effort(ch_mod.BestEffortClaim(slots, width)):
            await c.query_all(sql)

    running = asyncio.create_task(_leg("SELECT slow"))
    await asyncio.sleep(0.02)
    waiting = asyncio.create_task(_leg("SELECT waits"))
    await asyncio.sleep(0.02)
    assert width.locked() and slots.in_use == 1
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert width.locked() and slots.in_use == 1
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    assert not width.locked() and slots.in_use == 0
    assert ch_mod.pool_reading()["in_use"] == 0
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT slow"]


async def test_a_callers_statements_past_its_width_wait_for_its_own_slots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Claims sharing a `width` hold at most that many slots at once: a statement past it
    waits for one of them and is not refused, so one caller's own gather never reads busy."""
    fake = _FakeAsync(plan={"SELECT slow": [0.1, 0.1]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=8, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    slots, width = ch_mod.BestEffortSlots(limit=2), asyncio.Semaphore(1)
    claims = [ch_mod.BestEffortClaim(slots, width) for _ in range(2)]
    peak = 0

    async def _leg(claim: Any) -> None:
        nonlocal peak
        with ch_mod.best_effort(claim):
            await asyncio.sleep(0)
            peak = max(peak, slots.in_use)
            await c.query_all("SELECT slow")

    async def _watch() -> None:
        nonlocal peak
        for _ in range(20):
            peak = max(peak, slots.in_use)
            await asyncio.sleep(0.01)

    await asyncio.gather(*(_leg(claim) for claim in claims), _watch())
    assert peak == 1 and slots.in_use == 0 and not any(cl.refused for cl in claims)
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT slow"] * 2


def test_a_best_effort_statement_is_bounded_by_what_is_left_of_its_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = ManualClock()
    monkeypatch.setattr(ch_mod.time, "monotonic", clock.monotonic)
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=1), asyncio.Semaphore(1), 0.75)
    with ch_mod.statement_timeout(5.0), ch_mod.best_effort(claim):
        assert ch_mod.class_timeout_s("read") == 0.75
        clock.advance(0.25)
        assert ch_mod.class_timeout_s("read") == 0.5
        clock.advance(1.0)
        assert ch_mod.class_timeout_s("read") == ch_mod._PAST_DEADLINE_S


def test_a_best_effort_deadline_caps_the_class_default_and_never_raises_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = ManualClock()
    monkeypatch.setattr(ch_mod.time, "monotonic", clock.monotonic)
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=1), asyncio.Semaphore(1), 5.0)
    with ch_mod.best_effort(claim):
        monkeypatch.setattr(settings, "ch_timeout_read_s", 0.25)
        assert ch_mod.class_timeout_s("read") == 0.25
        monkeypatch.setattr(settings, "ch_timeout_read_s", 0.0)
        assert ch_mod.class_timeout_s("read") == 5.0


async def test_work_shared_beyond_a_best_effort_block_runs_outside_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deferred write or a held task a best-effort block starts outlives it, and a
    process-wide cache it fills inline is every request's: none takes the block's pool slots
    or its deadline, while a `statement_timeout()` around the block (a claim's bound) still
    reaches them."""
    from server.core.background import TaskSet, create_deferred_task

    async def _scope() -> tuple[Any, float]:
        return ch_mod._best_effort_var.get(), ch_mod.class_timeout_s("write")

    monkeypatch.setattr(ch_mod.time, "monotonic", ManualClock().monotonic)
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=1), asyncio.Semaphore(1), 0.75)
    with ch_mod.statement_timeout(5.0), ch_mod.best_effort(claim):
        inside = await asyncio.ensure_future(_scope())
        held = await TaskSet().spawn(_scope(), name="t")
        deferred = await create_deferred_task(_scope(), name="d")
        with ch_mod.shared_work():
            inline = await _scope()
        after = ch_mod._best_effort_var.get()
    assert inside == (claim, 0.75)
    assert held == deferred == inline == (None, 5.0)
    assert after is claim


async def test_an_open_stream_holds_no_pool_slot_and_streams_have_their_own_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A download the client reads slowly cannot take the pool from every
    other request: it waits on `STREAM_SLOTS`, which refuse with 503 when full."""
    c = _client(monkeypatch, _FakeAsync(), ch_pool_maxsize=1, ch_pool_wait_ms=60)
    async with AsyncExitStack() as stack:
        for _ in range(ch_mod.STREAM_SLOTS):
            await stack.enter_async_context(c.raw_stream("SELECT data FORMAT RawBLOB"))
        assert ch_mod.pool_reading()["in_use"] == 0
        assert await c.raw_bytes("SELECT data FORMAT RawBLOB") == b"body"
        with pytest.raises(OverloadedError):
            async with c.raw_stream("SELECT data FORMAT RawBLOB"):
                pass
    async with c.raw_stream("SELECT data FORMAT RawBLOB"):
        pass


async def test_slot_gate_off_queues_instead_of_refusing(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeAsync(plan={"SELECT slow": [0.1]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=1, ch_pool_wait_ms=0)
    a = asyncio.create_task(c.query_all("SELECT slow"))
    await asyncio.sleep(0.01)
    await c.query_all("SELECT 2")  # no gate: runs alongside
    await a
    assert ch_mod.pool_reading()["in_use"] == 0


# ---------------------------------------------------------------- the pool's share


class _CountingAsync(_FakeAsync):
    """A driver that records the most statements it ran at once."""

    def __init__(self, plan: dict[str, list[Any]] | None = None) -> None:
        super().__init__(plan=plan)
        self.running = 0
        self.most = 0

    async def _act(self, kind: str, key: str, settings: dict[str, Any] | None) -> None:
        self.running += 1
        self.most = max(self.most, self.running)
        try:
            await super()._act(kind, key, settings)
        finally:
            self.running -= 1


async def _in_share(c: Any, sql: str) -> Any:
    with ch_mod.bulk_share():
        return await c.query_all(sql)


async def test_share_statements_past_the_share_wait_and_are_never_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fan-out wider than the pool waits for the share's slots instead of being refused
    after `ch_pool_wait_ms`; the same fan-out outside the share is refused."""
    gate = asyncio.Event()
    fake = _CountingAsync(plan={"SELECT slow": [0.2] * 8 + [gate] * 4})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=60, ch_timeout_read_s=30.0)
    refused = ch_mod.pool_reading()["overloaded_total"]
    fan = asyncio.gather(*(_in_share(c, f"SELECT slow {i}") for i in range(8)))
    out = await asyncio.wait_for(fan, timeout=5.0)
    assert len(out) == 8
    assert fake.most == 2  # half the pool
    assert ch_mod.pool_reading()["overloaded_total"] == refused
    r = ch_mod.pool_reading()
    assert r["share_in_use"] == 0 and r["share_waiters"] == 0 and r["in_use"] == 0
    outside = [asyncio.create_task(c.query_all(f"SELECT slow {i}")) for i in range(8)]
    with pytest.raises(OverloadedError):
        await asyncio.gather(*outside)
    gate.set()
    await asyncio.wait_for(asyncio.gather(*outside, return_exceptions=True), timeout=2.0)


async def test_a_request_read_takes_a_slot_at_once_while_the_share_is_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    held = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [held] * 10})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=60, ch_timeout_read_s=5.0)
    fan = asyncio.gather(*(_in_share(c, f"SELECT slow {i}") for i in range(10)))
    await asyncio.sleep(0.02)
    assert ch_mod.pool_reading()["share_waiters"] == 8
    await asyncio.wait_for(c.query_all("SELECT own"), timeout=1.0)  # while the share is full
    held.set()
    await asyncio.wait_for(fan, timeout=5.0)
    sent = [key for k, key, _s in fake.calls if k == "query"]
    assert sent[2] == "SELECT own"


async def test_shared_work_inside_a_share_is_outside_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A process-wide fill a share statement's request awaits, inline or in a task other
    requests join, never queues behind that request's share."""
    held = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [held] * 2})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=60, ch_timeout_read_s=5.0)
    fan = asyncio.gather(*(_in_share(c, f"SELECT slow {i}") for i in range(2)))
    await asyncio.sleep(0.02)
    assert ch_mod.pool_reading()["share_in_use"] == 2
    with ch_mod.bulk_share():
        with ch_mod.shared_work():
            await c.query_all("SELECT inline fill")
        joined = ch_mod.shared_context().run(asyncio.ensure_future, c.query_all("SELECT load"))
        await joined
        assert ch_mod.pool_reading()["share_in_use"] == 2  # both ran beside the holders
        assert ch_mod._bulk_share_var.get()
    held.set()
    await fan


async def test_a_refusal_counts_on_the_request(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import request_work

    held = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [held]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=1, ch_pool_wait_ms=30, ch_timeout_read_s=5.0)
    bag = request_work.RequestWork()
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=8), asyncio.Semaphore(4))
    with request_work.bind(bag):
        holder = asyncio.create_task(c.query_all("SELECT slow"))
        await asyncio.sleep(0.02)
        with pytest.raises(OverloadedError):
            await c.query_all("SELECT refused")
        assert bag.ch_refused == 1
        with ch_mod.best_effort(claim), pytest.raises(ch_mod.BusyError):
            await c.query_all("SELECT lead")
        held.set()
        await holder
    assert bag.ch_refused == 2


@pytest.mark.asyncio(loop_scope="function")
async def test_a_share_holder_tries_its_pool_wait_once_more(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A share statement that finds the pool full of other requests' reads waits for it a
    second time, as long, after the refusal's retry-after, and is refused, counted once,
    only when that wait runs out too. The loop runs on an idle clock, so the waits are exact
    and CPU load cannot stretch them."""
    from server.core import request_work

    first, second = asyncio.Event(), asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [first, first, second, second]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=2, ch_pool_wait_ms=700, ch_timeout_read_s=30.0)
    loop = asyncio.get_running_loop()
    waits: list[tuple[float, float]] = []  # when each of `c`'s pool waits started, how long
    real_acquire = ch_mod._Waiting.acquire

    async def _counted(waiting: Any, pool: Any, key: str, timeout_s: float) -> bool:
        if pool is c._slots:  # not another client's, such as the schema guard's ledger read
            waits.append((loop.time(), timeout_s))
            if len(waits) == 2 and not first.is_set():
                first.set()  # the first holders end before the second wait starts
                await asyncio.gather(*holders)
        return await real_acquire(waiting, pool, key, timeout_s)

    refused = ch_mod.pool_reading()["overloaded_total"]
    bag = request_work.RequestWork()
    with idle_time(loop, ManualClock(t=loop.time())), request_work.bind(bag):
        holders = [asyncio.create_task(c.query_all("SELECT slow")) for _ in range(2)]
        await asyncio.sleep(0.02)
        monkeypatch.setattr(ch_mod._Waiting, "acquire", _counted)
        await asyncio.wait_for(_in_share(c, "SELECT after"), timeout=10.0)
        (t0, w0), (t1, w1) = waits  # the pool wait, the retry-after, the same wait again
        assert (w0, w1) == (0.7, 0.7) and t1 - t0 == pytest.approx(1.7)
        await asyncio.gather(*holders)
        assert ch_mod.pool_reading()["overloaded_total"] == refused
        assert bag.ch_refused == 0
        holders = [asyncio.create_task(c.query_all("SELECT slow")) for _ in range(2)]
        await asyncio.sleep(0.02)
        waits.clear()
        with pytest.raises(OverloadedError):
            await asyncio.wait_for(_in_share(c, "SELECT refused"), timeout=10.0)
        (t0, w0), (t1, w1) = waits  # once more, not again and again
        assert (w0, w1) == (0.7, 0.7) and t1 - t0 == pytest.approx(1.7)
        second.set()
        await asyncio.gather(*holders)
    assert ch_mod.pool_reading()["overloaded_total"] == refused + 1
    assert bag.ch_refused == 1
    assert ch_mod.pool_reading()["share_in_use"] == 0


def _reconnects_with(monkeypatch: pytest.MonkeyPatch, c: Any, probe: Any) -> None:
    """Make `c` reconnect through the real `connect()`, onto a new fake driver each time,
    with `probe` as its vector probe."""

    async def _driver(_configuration: Any, *, connector_limit: int) -> _FakeAsync:
        nf = _FakeAsync(gen=len(c.fakes))
        c.fakes.append(nf)
        return nf

    async def _nothing(_client: Any) -> None:
        return None

    monkeypatch.delattr(c, "connect")  # back to the real CHClient.connect
    monkeypatch.setattr(ch_mod, "_make_driver", _driver)
    monkeypatch.setattr(ch_mod, "connection_kwargs", dict)
    monkeypatch.setattr(ch_mod, "_turn_off_unsafe_condition_cache", _nothing)
    monkeypatch.setattr(ch_mod, "_probe_vector_state", probe)


async def test_a_reconnect_inside_a_full_share_completes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reconnect runs the vector probe inside a statement that holds a share slot: the
    probe runs as shared work, so it never waits on a share its own caller holds."""

    class _DropsBoth(_FakeAsync):
        """Both statements fail only once both hold their share slots."""

        async def _act(self, kind: str, key: str, settings: dict[str, Any] | None) -> None:
            await asyncio.sleep(0.02)
            raise OperationalError(_NET)

    c = _client(monkeypatch, _DropsBoth(), ch_pool_maxsize=4, ch_pool_wait_ms=500)

    async def _probe(client: Any) -> None:
        assert c._share_slots.full()  # both share slots are held by the probe's callers
        await client.query_all("SELECT probe")

    _reconnects_with(monkeypatch, c, _probe)
    out = await asyncio.wait_for(
        asyncio.gather(_in_share(c, "SELECT x 1"), _in_share(c, "SELECT x 2")), timeout=10.0
    )
    assert len(out) == 2 and c.generation == 1
    assert [key for k, key, _s in c.fakes[1].calls if k == "query"][0] == "SELECT probe"
    assert ch_mod.pool_reading()["share_in_use"] == 0


async def test_a_reconnect_inside_a_best_effort_claim_completes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reconnect inside a best-effort statement runs the vector probe as shared work, so
    the probe never waits on the claim's width slot its own caller holds."""

    class _Drops(_FakeAsync):
        async def _act(self, kind: str, key: str, settings: dict[str, Any] | None) -> None:
            raise OperationalError(_NET)

    c = _client(monkeypatch, _Drops(), ch_pool_maxsize=4, ch_pool_wait_ms=500)
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=8), asyncio.Semaphore(1))

    async def _probe(client: Any) -> None:
        assert claim.width.locked()  # the probe's caller holds the claim's only width slot
        await client.query_all("SELECT probe")

    _reconnects_with(monkeypatch, c, _probe)
    with ch_mod.best_effort(claim):
        await asyncio.wait_for(c.query_all("SELECT lead"), timeout=10.0)
    assert c.generation == 1
    assert [key for k, key, _s in c.fakes[1].calls if k == "query"] == [
        "SELECT probe",
        "SELECT lead",
    ]
    assert claim.slots.in_use == 0 and not claim.width.locked()


async def test_a_share_wait_past_the_class_deadline_is_refused_and_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each share holder is bounded by its own deadlines, but the queue in front of a waiter
    can outlast its deadline: the wait is refused there, counted as a pool refusal, and kept
    as the request's longest share wait."""
    from server.core import request_work

    done = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [done, done]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=2, ch_pool_wait_ms=500, ch_timeout_read_s=0.4)
    refused = ch_mod.pool_reading()["overloaded_total"]
    bag = request_work.RequestWork()
    with ch_mod.statement_timeout(30.0):  # the statements ahead outlast the queued one
        ahead = [asyncio.create_task(_in_share(c, "SELECT slow")) for _ in range(2)]
    await asyncio.sleep(0.01)
    with request_work.bind(bag):  # the queued statement's wait alone
        t0 = time.perf_counter()
        with pytest.raises(OverloadedError) as ei:
            await asyncio.wait_for(_in_share(c, "SELECT queued"), timeout=10.0)
        waited = time.perf_counter() - t0
    done.set()
    await asyncio.wait_for(asyncio.gather(*ahead), timeout=2.0)
    assert waited >= 0.35
    assert ei.value.code == "OVERLOADED"
    assert ch_mod.pool_reading()["overloaded_total"] == refused + 1
    assert bag.ch_refused == 1
    assert bag.ch_share_wait_ms >= 350
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT slow", "SELECT slow"]


async def test_a_share_wait_has_no_ceiling_when_its_class_has_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [release]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=2, ch_pool_wait_ms=60, ch_timeout_read_s=0)
    held = asyncio.create_task(_in_share(c, "SELECT slow"))
    await asyncio.sleep(0.01)
    queued = asyncio.create_task(_in_share(c, "SELECT queued"))
    await asyncio.sleep(0.2)
    assert not queued.done()  # still waiting for the share, past ch_pool_wait_ms
    release.set()
    await asyncio.wait_for(asyncio.gather(held, queued), timeout=2.0)
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT slow", "SELECT queued"]


async def test_a_pool_of_one_slot_has_a_share_of_one(monkeypatch: pytest.MonkeyPatch) -> None:
    held = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT a": [held]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=1, ch_pool_wait_ms=60, ch_timeout_read_s=5.0)
    first = asyncio.create_task(_in_share(c, "SELECT a"))
    await asyncio.sleep(0.01)
    second = asyncio.create_task(_in_share(c, "SELECT b"))
    await asyncio.sleep(0.2)  # past ch_pool_wait_ms: the second waits on the share, unrefused
    r = ch_mod.pool_reading()
    assert (r["share_in_use"], r["share_waiters"]) == (1, 1)
    held.set()
    await asyncio.wait_for(asyncio.gather(first, second), timeout=2.0)
    assert [key for k, key, _s in fake.calls if k == "query"] == ["SELECT a", "SELECT b"]


async def test_an_unbounded_pool_has_no_share(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _CountingAsync(plan={"SELECT slow": [0.1] * 4})
    c = _client(monkeypatch, fake, ch_pool_maxsize=0, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    await asyncio.gather(*(_in_share(c, f"SELECT slow {i}") for i in range(4)))
    assert c._share_slots is None and fake.most == 4


async def test_a_heartbeat_inside_a_share_takes_no_share_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync()
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=60, ch_timeout_read_s=30.0)
    c._share_slots = TenantPool(lambda: 1)
    assert c._share_slots.take()  # a share that never frees
    with ch_mod.bulk_share(), ch_mod.heartbeat_slot():
        await asyncio.wait_for(c.query_all("SELECT beat"), timeout=1.0)


async def test_the_share_is_off_while_the_pool_gate_is(monkeypatch: pytest.MonkeyPatch) -> None:
    """`ch_pool_wait_ms` is read at each wait, as the pool reads it: at 0 no statement waits
    on the share either."""
    fake = _CountingAsync(plan={"SELECT slow": [0.1] * 4})
    c = _client(monkeypatch, fake, ch_pool_maxsize=2, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 0)
    await asyncio.gather(*(_in_share(c, f"SELECT slow {i}") for i in range(4)))
    assert fake.most == 4
    assert ch_mod.pool_reading()["share_in_use"] == 0


async def test_a_best_effort_statement_inside_a_share_skips_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    held = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [held] * 2})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=500, ch_timeout_read_s=5.0)
    fan = asyncio.gather(*(_in_share(c, f"SELECT slow {i}") for i in range(2)))
    await asyncio.sleep(0.02)
    claim = ch_mod.BestEffortClaim(ch_mod.BestEffortSlots(limit=8), asyncio.Semaphore(4))
    with ch_mod.bulk_share(), ch_mod.best_effort(claim):
        await asyncio.wait_for(c.query_all("SELECT lead"), timeout=1.0)
        assert ch_mod.pool_reading()["share_in_use"] == 2  # it ran beside the holders
    held.set()
    await fan


async def test_a_cancelled_share_statement_gives_its_slot_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling a share holder or a share waiter leaves the share as it found it."""
    fake = _FakeAsync(plan={"SELECT slow": [asyncio.Event()]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=2, ch_pool_wait_ms=500, ch_timeout_read_s=30.0)
    holder = asyncio.create_task(_in_share(c, "SELECT slow"))
    await asyncio.sleep(0.02)
    waiter = asyncio.create_task(_in_share(c, "SELECT waiting"))
    await asyncio.sleep(0.02)
    assert ch_mod.pool_reading()["share_waiters"] == 1
    waiter.cancel()
    holder.cancel()
    for task in (waiter, holder):
        with pytest.raises(asyncio.CancelledError):
            await task
    r = ch_mod.pool_reading()
    assert r["share_in_use"] == 0 and r["share_waiters"] == 0 and r["in_use"] == 0
    # a leaked slot would hold the second statement for its 30 s class deadline
    await asyncio.wait_for(
        asyncio.gather(_in_share(c, "SELECT a"), _in_share(c, "SELECT b")), timeout=1.0
    )


async def test_the_share_peak_is_the_requests_own(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import request_work

    held = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT other": [held]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=60, ch_timeout_read_s=5.0)
    other = asyncio.create_task(_in_share(c, "SELECT other"))  # another request's holder
    await asyncio.sleep(0.01)
    bag = request_work.RequestWork()
    with request_work.bind(bag):
        await asyncio.wait_for(_in_share(c, "SELECT own"), timeout=1.0)
    held.set()
    await asyncio.wait_for(other, timeout=1.0)
    assert bag.ch_share_peak == 1


class _Meter:
    """Keeps each observable gauge's callback by name."""

    def __init__(self) -> None:
        self.callbacks: dict[str, Any] = {}

    def create_observable_gauge(self, name: str, callbacks: list[Any], **_: Any) -> None:
        self.callbacks[name] = callbacks[0]


async def test_share_waits_show_in_pool_reading_and_on_the_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import request_work
    from server.observability import metrics_gauges

    meter = _Meter()
    metrics_gauges._register_process_gauges(meter)

    held = asyncio.Event()
    fake = _FakeAsync(plan={"SELECT slow": [held] * 6})
    c = _client(monkeypatch, fake, ch_pool_maxsize=4, ch_pool_wait_ms=60, ch_timeout_read_s=5.0)
    seen: list[dict[str, int]] = []
    waits: list[float] = []

    async def _timed(i: int) -> None:
        t0 = time.perf_counter()
        await _in_share(c, f"SELECT slow {i}")
        waits.append((time.perf_counter() - t0) * 1000.0)

    async def _watch() -> None:
        await asyncio.sleep(0.02)
        seen.append(ch_mod.pool_reading())
        for key in ("share_in_use", "share_waiters"):
            [reading] = meter.callbacks[f"loom.ch.pool.{key}"](None)
            seen[0][f"gauge_{key}"] = reading.value
        held.set()

    bag = request_work.RequestWork()
    with request_work.bind(bag):
        await asyncio.wait_for(asyncio.gather(_watch(), *(_timed(i) for i in range(6))), 5.0)
    assert seen[0]["share_waiters"] == 4 and seen[0]["waiters"] == 0
    assert seen[0]["share_in_use"] == 2
    assert (seen[0]["gauge_share_in_use"], seen[0]["gauge_share_waiters"]) == (2, 4)
    assert 0 < bag.ch_share_wait_ms <= max(waits) + 0.05  # the bag rounds to 0.1 ms
    assert bag.ch_share_peak == 2 and bag.ch_share_in_use == 0


# ---------------------------------------------------------- generations


async def test_many_tasks_failing_together_cost_one_reconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"SELECT": [OperationalError(_NET)] * 5})
    c = _client(monkeypatch, fake, ch_pool_maxsize=16, ch_pool_wait_ms=500)
    out = await asyncio.gather(*(c.query_all(f"SELECT {i}") for i in range(5)))
    assert len(out) == 5 and len(c.fakes) == 2  # one reconnect, not five
    assert c.generation == 1
    retried = [key for k, key, _s in c.fakes[1].calls if k == "query"]
    assert sorted(retried) == [f"SELECT {i}" for i in range(5)]


async def test_a_reconnect_for_a_generation_already_replaced_is_a_noop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _client(monkeypatch, _FakeAsync())
    await c._reconnect(seen=0)
    assert c.generation == 1 and len(c.fakes) == 2
    await c._reconnect(seen=0)  # stale view of the world: nothing happens
    assert c.generation == 1 and len(c.fakes) == 2
    await c._reconnect()  # unconditional (boot-time callers) still works
    assert c.generation == 2 and len(c.fakes) == 3


async def test_the_old_client_closes_after_its_last_statement_not_under_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"SELECT slow": [0.2], "SELECT fail": [OperationalError(_NET)]})
    c = _client(monkeypatch, fake, ch_pool_maxsize=8, ch_pool_wait_ms=500)
    slow = asyncio.create_task(c.query_all("SELECT slow"))
    await asyncio.sleep(0.02)
    await c.query_all("SELECT fail")  # fails on generation 0, retried on 1
    assert c.generation == 1 and len(c.fakes) == 2
    assert not fake.closed, "generation 0 is still serving the slow statement"
    await slow
    assert fake.closed, "generation 0 closes when its last statement finishes"
    assert c._retired == {}


async def test_a_reconnect_with_no_statement_in_flight_closes_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeAsync(plan={"SELECT": [OperationalError(_NET)]})
    c = _client(monkeypatch, fake)
    await c.query_all("SELECT 1")
    assert fake.closed and c.generation == 1


async def test_disconnect_closes_retired_and_current(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeAsync(plan={"SELECT slow": [0.2], "SELECT fail": [OperationalError(_NET)]})
    c = _client(monkeypatch, fake)
    slow = asyncio.create_task(c.query_all("SELECT slow"))
    await asyncio.sleep(0.02)
    await c.query_all("SELECT fail")
    await c.disconnect()
    assert fake.closed and c.fakes[1].closed and c._client is None
    await slow


async def test_a_refused_insert_is_not_rerun_by_the_redescribe_ladder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core.errors import OverloadedError

    fake = _FakeAsync(plan={"loom.t": [OverloadedError("pool full")]})
    c = _client(monkeypatch, fake)
    with pytest.raises(OverloadedError):
        await c.insert("loom.t", [{"a": 1, "b": "x"}])
    assert len([k for k, _t, _s in fake.calls if k == "insert"]) == 1


async def test_a_graph_table_insert_notes_its_namespaces(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.memory.app import graph_write_marks

    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(graph_write_marks, "note_write", lambda org, ns: noted.append((org, ns)))
    fake = _FakeAsync()
    c = _client(monkeypatch, fake)
    await c.insert("loom.entity_edges", [{"org": "o", "namespace": "n", "a": 1}])
    assert noted == [("o", "n")]


class _OwnedStream:
    """A response that knows its client and notes whether that client was
    closed when the caller entered it."""

    def __init__(self, owner: _GatedAsync) -> None:
        self.owner = owner
        self.closed_on_enter: bool | None = None

    async def __aenter__(self) -> _OwnedStream:
        self.closed_on_enter = self.owner.closed
        self.owner.open_streams += 1
        return self

    async def __aexit__(self, *_a: Any) -> None:
        self.owner.open_streams -= 1
        if not self.owner.open_streams:
            self.owner.drained.set()


class _GatedAsync(_FakeAsync):
    """A driver whose stream opening waits on `gate`; with `drain`, close()
    waits until no stream of it is open, as a pooled HTTP client does."""

    def __init__(self, gen: int = 0, *, drain: bool = False) -> None:
        super().__init__(gen)
        self.gate = asyncio.Event()
        self.opening = asyncio.Event()
        self.drain = drain
        self.open_streams = 0
        self.drained = asyncio.Event()
        self.drained.set()

    async def raw_stream(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
        self.opening.set()
        await self.gate.wait()
        self.drained.clear()
        return _OwnedStream(self)

    async def close(self) -> None:
        if self.drain:
            await self.drained.wait()
        self.closed = True


@pytest.mark.parametrize("drain", [False, True], ids=["plain-close", "drain-on-close"])
async def test_a_stream_keeps_the_client_it_opened_on_through_a_reconnect(
    monkeypatch: pytest.MonkeyPatch, drain: bool
) -> None:
    """A reconnect lands while the stream's opening call is suspended: the
    response is read from the client that opened it, which closes only once
    the stream ends (a draining close must not stall the caller either)."""
    fake = _GatedAsync(drain=drain)
    c = _client(monkeypatch, fake)

    async def _read() -> _OwnedStream:
        async with c.raw_stream("SELECT data FORMAT RawBLOB") as s:
            assert not fake.closed, "the stream's client closed under it"
            return s

    reader = asyncio.create_task(_read())
    await asyncio.wait_for(fake.opening.wait(), 1)
    await c._reconnect()  # generation 0 is retired while it opens the stream
    assert c.generation == 1 and not fake.closed
    fake.gate.set()
    stream = await asyncio.wait_for(reader, 2)
    assert stream.owner is fake and stream.closed_on_enter is False
    assert fake.closed and c._retired == {}, "generation 0 closes once its stream ends"
