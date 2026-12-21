"""A dependency outage holds a background pass without charging its items
(`server.knowledge.app.dependency_holds`): the shared holds and their backoff, how each
dependency is confirmed down, and what a source sync turn does with a failure that names
a dependency."""

from __future__ import annotations

import asyncio
import functools
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.clients._vendor import NotFound, VendorError
from server.knowledge.app import dependency_holds, ingest_jobs, source_probes, source_sync
from server.knowledge.app import sources as source_ops
from server.knowledge.app.in_flight import InFlight
from server.knowledge.domain import failures
from server.knowledge.workers import ingest as ingest_worker
from server.settings import settings
from server.workers import pass_context, registry, supervisor
from tests.unit.test_embedding_worker_batching import _stubs as memory_stubs
from tests.unit.test_embedding_worker_batching import _unavailable as memory_unavailable
from tests.unit.test_embedding_worker_batching import stub_store as stub_store  # the fixture
from tests.unit.test_embedding_worker_fence import worker_env as worker_env  # stub_store's
from tests.unit.test_knowledge_source_sync import DOCS, PDF, _detail, _file, _source, _World
from tests.unit.test_knowledge_source_sync import world as world  # the fixture

# ---- the shared holds -----------------------------------------------------------

_EPOCH = datetime(2030, 1, 1, tzinfo=UTC)


class _Clock:
    """The holds' clock, moved by the test."""

    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> datetime:
        return _EPOCH + timedelta(seconds=self.t)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    c = _Clock()
    monkeypatch.setattr(dependency_holds, "utc_now", c)
    return c


def test_a_shared_hold_doubles_on_renewal_and_keeps_its_start(clock: _Clock) -> None:
    first = dependency_holds.hold("embedder")
    clock.t += first.backoff_s
    second = dependency_holds.hold("embedder")
    assert (first.backoff_s, second.backoff_s) == (30.0, 60.0)
    assert second.since == first.since and second.until > first.until
    assert dependency_holds.held_shared() == second


def test_an_outage_confirmed_again_while_its_hold_runs_keeps_that_hold(clock: _Clock) -> None:
    """Concurrent jobs and turns of one process each confirm the same outage: the hold
    stands, and its backoff doubles once per renewal, not once per confirmation."""
    first = dependency_holds.hold("store")
    clock.t += 10
    assert dependency_holds.hold("store") == dependency_holds.hold("store") == first
    clock.t += 20
    assert dependency_holds.hold("store").backoff_s == 60.0


def test_a_hold_after_an_answer_shows_its_own_end(clock: _Clock) -> None:
    dependency_holds.hold("embedder")
    clock.t += 30
    dependency_holds.hold("embedder")  # 60 s, until t=90
    dependency_holds.answered("embedder")
    clock.t += 1
    fresh = dependency_holds.hold("embedder")
    assert fresh.backoff_s == failures.HOLD_FIRST_S
    assert dependency_holds.held_shared() == fresh
    clock.t += failures.HOLD_FIRST_S
    assert dependency_holds.held_shared() is None, "no older, longer end outlives it"


def test_a_hold_that_ended_long_ago_was_another_outage(clock: _Clock) -> None:
    """A process that never sees the dependency answer (no item it handles exercises it)
    starts the next outage's backoff over, with its own start."""
    first = dependency_holds.hold("extractor")
    clock.t += first.backoff_s + failures.HOLD_MAX_S + 1
    later = dependency_holds.hold("extractor")
    assert later.backoff_s == failures.HOLD_FIRST_S and later.since > first.since


def test_the_held_shared_dependency_is_the_one_held_longest(clock: _Clock) -> None:
    clock.t += dependency_holds.hold("store").backoff_s
    dependency_holds.hold("store")  # 60 s
    dependency_holds.hold("extractor")  # 30 s
    held = dependency_holds.held_shared()
    assert held is not None and held.dependency == "store"


def test_an_answer_ends_a_hold_and_starts_its_backoff_over(clock: _Clock) -> None:
    before = clock()
    clock.t += dependency_holds.hold("extractor").backoff_s
    dependency_holds.hold("extractor")
    assert not dependency_holds.recovered_since(None)
    clock.t += 1
    dependency_holds.answered("extractor", "store")
    assert dependency_holds.held_shared() is None
    assert dependency_holds.recovered_since(None) == {"extractor"}
    assert dependency_holds.recovered_since(before) == {"extractor"}
    assert not dependency_holds.recovered_since(clock() + timedelta(seconds=1))
    assert dependency_holds.hold("extractor").backoff_s == failures.HOLD_FIRST_S


def test_an_answer_of_a_dependency_never_held_records_no_recovery() -> None:
    dependency_holds.answered("store")
    assert not dependency_holds.recovered_since(None)


def test_an_upstream_hold_is_the_caller_s_and_holds_no_pass() -> None:
    first = dependency_holds.hold("upstream")
    second = dependency_holds.hold("upstream", first)
    assert (first.backoff_s, second.backoff_s) == (30.0, 60.0) and second.since == first.since
    assert dependency_holds.held_shared() is None
    assert dependency_holds.hold("upstream").backoff_s == 30.0, "nothing kept here"
    assert set(second.record()) == {"dependency", "since", "until", "backoff_s"}


# ---- confirming a dependency down -------------------------------------------------


@pytest.mark.parametrize(
    ("answer", "down"), [(True, False), (False, True), (RuntimeError("refused"), True)]
)
def test_the_store_is_down_when_it_does_not_answer_its_check(
    monkeypatch: pytest.MonkeyPatch, answer: Any, down: bool
) -> None:
    from server.knowledge.store import liveness

    async def answers(**_: Any) -> bool:
        if isinstance(answer, Exception):
            raise answer
        return bool(answer)

    monkeypatch.setattr(liveness, "answers", answers)
    assert asyncio.run(dependency_holds.down("store")) is down


def test_a_store_that_answers_past_the_check_s_deadline_is_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.store import liveness

    async def slow(**_: Any) -> bool:
        await asyncio.sleep(1)
        return True

    monkeypatch.setattr(liveness, "answers", slow)
    monkeypatch.setattr(dependency_holds, "_STORE_CHECK_S", 0.01)
    assert asyncio.run(dependency_holds.down("store"))


@pytest.mark.parametrize(
    ("authority", "pg_answer", "answers"),
    [("clickhouse", None, True), ("postgres", 1, True), ("postgres", None, False)],
)
def test_the_store_check_asks_each_store_the_deployment_writes(
    monkeypatch: pytest.MonkeyPatch, authority: str, pg_answer: Any, answers: bool
) -> None:
    from server.core import pg
    from server.knowledge.store import liveness

    class _CH:
        async def query_one(self, sql: str, **_: Any) -> dict[str, Any]:
            assert sql == "SELECT 1 AS one"
            return {"one": 1}

    async def fetchval(sql: str) -> Any:
        assert sql == "SELECT 1"
        return pg_answer

    monkeypatch.setattr(pg, "enabled", lambda: authority == "postgres")
    monkeypatch.setattr(pg, "fetchval", fetchval)
    assert asyncio.run(liveness.answers(ch=_CH())) is answers  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("answer", "down"), [(True, False), (False, True), (RuntimeError("no probe"), True)]
)
def test_the_embedder_is_down_when_its_probe_goes_unanswered(
    monkeypatch: pytest.MonkeyPatch, answer: Any, down: bool
) -> None:
    from server.embedding import outage

    async def probe(self: Any, embedder: Any) -> bool:
        if isinstance(answer, Exception):
            raise answer
        return bool(answer)

    monkeypatch.setattr(outage.Outage, "probe", probe)
    monkeypatch.setattr("server.embedding.get_embedder", lambda: object())
    assert asyncio.run(dependency_holds.down("embedder")) is down


@pytest.mark.parametrize(
    ("answer", "down"), [(True, False), (False, True), (RuntimeError("unread"), True)]
)
def test_an_extractor_is_down_when_a_configured_service_does_not_answer(
    monkeypatch: pytest.MonkeyPatch, answer: Any, down: bool
) -> None:
    from server.knowledge.app import extractors

    asked: list[Any] = []

    async def reachable(services: Any = ()) -> bool:
        asked.append(set(services))
        if isinstance(answer, Exception):
            raise answer
        return bool(answer)

    monkeypatch.setattr(extractors, "reachable", reachable)
    assert asyncio.run(dependency_holds.down("extractor", services={"http://pdf"})) is down
    assert asked == [{"http://pdf"}], "the service the failure came from"


def test_an_extractor_check_reads_the_services_named_past_their_cache(
    monkeypatch: pytest.MonkeyPatch, settings_override: Any
) -> None:
    """A route down or misconfigured does not make a healthy service's failure an outage:
    the check reads the services named, each past the minute's cache; with none named,
    every configured one."""
    from server.knowledge.app import extractors

    settings_override(
        document_extractor_url="http://default",
        document_extractors_json='{"pdf": "http://pdf"}',
    )
    read: list[str] = []

    async def capabilities(url: str) -> Any:
        read.append(url)
        assert url not in extractors._declared, "read past the cache"
        if url == "http://pdf":
            raise extractors.ExtractorUnavailable("the extractor is unreachable", url=url)
        return None

    monkeypatch.setattr(extractors, "capabilities", capabilities)
    extractors._declared["http://default"] = (float("inf"), None)  # type: ignore[assignment]
    assert asyncio.run(extractors.reachable({"http://default", ""}))
    assert not asyncio.run(extractors.reachable({"http://pdf"}))
    assert not asyncio.run(extractors.reachable())
    assert read == ["http://default", "http://pdf", "http://default", "http://pdf"]


def _connect_error() -> BaseException:
    return httpx.ConnectError("no route")


@pytest.mark.parametrize(
    ("cause", "down"),
    [
        (None, False),
        (TimeoutError(), True),
        (httpx.ReadTimeout("slow"), True),
        (_connect_error(), True),
        (VendorError("bad gateway", status=502), True),
        (VendorError("no status"), True),
        (NotFound("not shared", status=404), False),
        (ValueError("an item's"), False),
    ],
)
def test_a_probe_refusal_is_an_outage_only_when_the_upstream_did_not_answer(
    cause: BaseException | None, down: bool
) -> None:
    assert dependency_holds._unanswered(cause) is down


def _upstream(monkeypatch: pytest.MonkeyPatch, credential: str, probe: Any) -> None:
    monkeypatch.setattr(source_ops, "credential_of", lambda src, **_: credential)

    async def config(src: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(source_ops, "probe_config", config)
    monkeypatch.setattr(source_probes, "probe", probe)


def _raises(e: BaseException, cause: BaseException | None = None) -> Any:
    async def probe(*a: Any, **k: Any) -> Any:
        raise e from cause

    return probe


@pytest.mark.parametrize(
    ("credential", "probe", "down"),
    [
        ("key", _raises(source_probes.SourceUnreachable("no answer"), TimeoutError()), True),
        (
            "key",
            _raises(source_probes.SourceUnreachable("not found"), NotFound("x", status=404)),
            False,
        ),
        ("key", _raises(source_probes.SourceUnreachable("no cause")), False),
        ("key", _raises(source_probes.CredentialRefused("refused")), False),
        ("key", _raises(RuntimeError("the probe broke")), False),
        ("", _raises(source_probes.SourceUnreachable("no answer"), TimeoutError()), False),
    ],
    ids=["timeout", "not-found", "no-cause", "refused", "broken", "no-credential"],
)
def test_the_upstream_is_down_only_when_its_probe_gets_no_answer(
    monkeypatch: pytest.MonkeyPatch, credential: str, probe: Any, down: bool
) -> None:
    _upstream(monkeypatch, credential, probe)
    assert asyncio.run(dependency_holds.down("upstream", src=_source())) is down


def test_an_upstream_with_no_source_or_no_probe_of_its_kind_is_not_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _upstream(monkeypatch, "key", _raises(source_probes.SourceUnreachable("x"), TimeoutError()))
    assert not asyncio.run(dependency_holds.down("upstream"))
    monkeypatch.setattr(source_probes, "PROBES", {})
    assert not asyncio.run(dependency_holds.down("upstream", src=_source()))


# ---- a sync turn ------------------------------------------------------------------


def _down(monkeypatch: pytest.MonkeyPatch, *deps: str) -> list[str]:
    """`deps` do not answer their check; every other dependency does. Answers the checks
    asked, in order."""
    asked: list[str] = []

    async def down(dep: str, **_: Any) -> bool:
        asked.append(dep)
        return dep in deps

    monkeypatch.setattr(dependency_holds, "down", down)
    return asked


def _fetched(world: _World, file_id: str) -> int:
    return sum(file_id in r.url.path for r in world.requests)


def _expire_hold(world: _World) -> None:
    detail = _detail(world)
    past = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    detail["dependency_hold"]["until"] = past
    world.states["decks"]["detail"] = json.dumps(detail)


def test_an_upstream_that_does_not_answer_holds_the_source_and_charges_no_item(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _down(monkeypatch, "upstream")
    world.files = [
        _file("bad1", DOCS, "2026-01-01T00:00:00.000Z"),
        _file("bad2", DOCS, "2026-01-02T00:00:00.000Z"),
    ]
    world.file_answers["bad1"] = world.file_answers["bad2"] = httpx.Response(503)
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert asked == ["upstream"], "asked once at the turn's end"
    assert (detail["status"], detail["error"]) == ("dependency_hold", "upstream unavailable")
    hold = detail["dependency_hold"]
    assert (hold["dependency"], hold["backoff_s"]) == ("upstream", failures.HOLD_FIRST_S)
    assert detail["file_waits"] == {}, "no item charged"
    assert detail["failed_counts"] == {"item": 0, "dependency": 0, "queued": 0}
    assert world.states["decks"]["state_value"] == "", "the stamp holds"
    # The hold keeps the source out of the next pass, and the shared ones stay clear. That
    # pass is not idle: the source turns again at the next one, not the idle one after.
    sent = len(world.requests)
    ctx = pass_context.begin(source_sync.WORKER)
    try:
        asyncio.run(source_sync.run_sync())
    finally:
        pass_context.clear()
    assert len(world.requests) == sent and dependency_holds.held_shared() is None
    assert not ctx.idle


def test_a_request_made_after_an_upstream_hold_began_ends_it(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _down(monkeypatch, "upstream")
    world.files = [_file("bad1", DOCS, "2026-01-01T00:00:00.000Z")]
    world.file_answers["bad1"] = httpx.Response(503)
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    detail.update(source_ops._asked(full=False))
    world.states["decks"]["detail"] = json.dumps(detail)
    asyncio.run(source_sync.run_sync())
    assert _fetched(world, "bad1") == 2 and asked == ["upstream", "upstream"]
    # The renewal doubles the stored hold and keeps its start.
    renewed = _detail(world)["dependency_hold"]
    assert renewed["backoff_s"] == 60.0 and renewed["since"] == detail["dependency_hold"]["since"]


def test_an_upstream_that_answers_its_check_charges_the_item_with_class_dependency(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _down(monkeypatch)
    world.files = [_file("bad1", DOCS, "2026-01-01T00:00:00.000Z")]
    world.file_answers["bad1"] = httpx.Response(503)
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert asked == ["upstream"] and "dependency_hold" not in detail
    assert detail["status"] == "failed" and detail["file_waits"]["bad1"][1:] == [1, "http_503"]
    assert detail["failed_counts"] == {"item": 0, "dependency": 0, "queued": 1}
    for _ in range(failures.GIVE_UP_PASSES - 1):
        asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["status"] == "ok"
    assert detail["failed_counts"] == {"item": 0, "dependency": 1, "queued": 0}


def test_an_item_written_after_a_failure_charges_it_without_a_check(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _down(monkeypatch, "upstream")
    # The failing file is the newer, handled first.
    world.files = [
        _file("bad1", DOCS, "2026-01-02T00:00:00.000Z"),
        _file("doc2", DOCS, "2026-01-01T00:00:00.000Z"),
    ]
    world.file_answers["bad1"] = httpx.Response(503)
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert asked == [], "the upstream answered doc2"
    assert detail["file_waits"]["bad1"][1:] == [1, "http_503"]
    assert detail["status"] == "failed" and "dependency_hold" not in detail


def test_failures_in_a_row_stop_the_turn_before_it_fetches_more(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    _down(monkeypatch)
    ids = [f"bad{i}" for i in range(failures.STREAK + 1)]
    # Newest first: the files in the order of `ids`.
    world.files = [_file(i, DOCS, f"2026-01-0{9 - n}T00:00:00.000Z") for n, i in enumerate(ids)]
    for i in ids:
        world.file_answers[i] = httpx.Response(503)
    asyncio.run(source_sync.run_sync())
    assert [_fetched(world, i) for i in ids] == [1] * failures.STREAK + [0]
    assert sorted(_detail(world)["file_waits"]) == ids[: failures.STREAK]


def test_an_item_failure_is_charged_at_once_and_holds_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _down(monkeypatch, "upstream")
    world.files = [_file("bad1", DOCS, "2026-01-01T00:00:00.000Z")]
    world.file_answers["bad1"] = httpx.Response(404)
    asyncio.run(source_sync.run_sync())
    assert asked == [] and "dependency_hold" not in _detail(world)


def test_an_extractor_outage_holds_every_later_pass_until_it_answers(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.app import extractors

    _down(monkeypatch, "extractor")
    world.files = [_file("pdf1", PDF, "2026-01-01T00:00:00.000Z")]
    world.extract_errors["pdf1"] = extractors.ExtractorUnavailable("no answer")
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["status"] == "dependency_hold" and detail["file_waits"] == {}
    assert detail["dependency_hold"]["dependency"] == "extractor"
    held = dependency_holds.held_shared()
    assert held is not None and held.dependency == "extractor"

    sent = len(world.requests)
    ctx = pass_context.begin(source_sync.WORKER)
    try:
        result = asyncio.run(source_sync.run_sync())
    finally:
        pass_context.clear()
    assert result.held == {"dependency": "extractor", "until": held.until.isoformat()}
    assert len(world.requests) == sent and ctx.behind
    spec = registry.worker_spec(source_sync.WORKER)
    wait = supervisor.next_interval_seconds(spec, ctx)
    assert wait == settings.knowledge_source_sync_held_interval_seconds
    assert wait < spec.interval_seconds

    dependency_holds.answered("extractor")
    world.extract_errors.clear()
    asyncio.run(source_sync.run_sync())
    assert _detail(world)["status"] == "ok" and _fetched(world, "pdf1") == 2


def test_an_extractor_failure_is_checked_at_the_service_it_came_from(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.app import extractors

    asked: list[tuple[str, set[str]]] = []

    async def down(dep: str, *, services: Any = (), **_: Any) -> bool:
        asked.append((dep, set(services)))
        return False

    monkeypatch.setattr(dependency_holds, "down", down)
    world.files = [_file("pdf1", PDF, "2026-01-01T00:00:00.000Z")]
    world.extract_errors["pdf1"] = extractors.ExtractorUnavailable("no answer", url="http://pdf")
    asyncio.run(source_sync.run_sync())
    assert asked == [("extractor", {"http://pdf"})]
    assert _detail(world)["file_waits"]["pdf1"][1:] == [1, "extractor_unavailable"]


def test_a_hold_a_mirrored_turn_set_starts_no_other_mirrored_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started: list[str] = []

    async def one(src: Any, run: Any, result: Any, **_: Any) -> None:
        started.append(src.name)
        dependency_holds.hold("embedder")

    monkeypatch.setattr(source_sync, "_sync_one", one)
    monkeypatch.setattr(source_sync, "worker_copied", lambda src: False)
    run = source_sync.Pass(budget=source_sync._budget(), left=10)
    starts = functools.partial(
        source_sync._start_mirrored,
        [_source("a"), _source("b")],
        run,
        source_sync.PassResult(),
    )
    asyncio.run(InFlight(2).run(starts))
    assert started == ["a"]


# ---- F33.1: a 10-minute embedder outage, every item written within 15 minutes after ----

_OUTAGE_S = 600.0  # the embedder or extractor answers nothing for 10 minutes
_RECOVERY_S = 900.0  # every item is written within 15 minutes of its recovery


def test_sync_pass_cadence_after_hold(
    world: _World, monkeypatch: pytest.MonkeyPatch, clock: _Clock
) -> None:
    """Passes run as the supervisor runs them, each `supervisor.next_interval_seconds`
    after the last, while the extractor answers nothing for 10 minutes. No pass of the
    outage waits the interval or the idle interval, and no item spends a pass; once it
    answers, the first pass that turns starts within the longest hold plus the held
    interval, and every item is written within 15 minutes."""
    from server.knowledge.app import extractors

    async def down(dep: str, **_: Any) -> bool:
        return dep == "extractor" and clock.t < _OUTAGE_S

    monkeypatch.setattr(dependency_holds, "down", down)
    ids = [f"pdf{i:02d}" for i in range(20)]
    world.files = [_file(i, PDF, "2026-01-01T00:00:00.000Z") for i in ids]
    spec = registry.worker_spec(source_sync.WORKER)
    held_interval = float(settings.knowledge_source_sync_held_interval_seconds)
    turned: list[float] = []
    while len(world.docs) < len(ids):
        assert clock.t <= _OUTAGE_S + _RECOVERY_S, f"{len(world.docs)} written"
        down_now = clock.t < _OUTAGE_S
        world.extract_errors = {
            i: extractors.ExtractorUnavailable("no answer") for i in ids if down_now
        }
        sent = len(world.requests)
        ctx = pass_context.begin(spec.name)
        try:
            asyncio.run(source_sync.run_sync())
        finally:
            pass_context.clear()
        if len(world.requests) > sent:
            turned.append(clock.t)
        if down_now:
            assert _detail(world)["file_waits"] == {}, "no item spent a pass"
            wait = supervisor.next_interval_seconds(spec, ctx, partial=bool(ctx.count))
            assert wait <= held_interval < spec.interval_seconds
        else:
            wait = supervisor.next_interval_seconds(spec, ctx, partial=bool(ctx.count))
        clock.t += wait
    first_after = min(t for t in turned if t >= _OUTAGE_S)
    assert first_after - _OUTAGE_S <= failures.HOLD_MAX_S + held_interval
    assert len(turned) > 2, "the outage was checked again as each hold ended"


class _DownUntil:
    """An embedder that answers nothing until `clock` reaches `up_at`."""

    model_name, dim = "fake-test", 3

    def __init__(self, clock: Any, up_at: float) -> None:
        self.clock, self.up_at = clock, up_at

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        if self.clock.t < self.up_at:
            raise memory_unavailable()
        return [[1.0, 2.0, 3.0] for _ in texts]


@pytest.mark.asyncio
async def test_memory_rows_not_charged(
    stub_store: tuple[dict[str, Any], Any, Any],
) -> None:
    """The memory embedding worker keeps its own outage handling (`Outage`), apart from
    the knowledge holds: through a 10-minute outage, each pass the supervisor's interval
    after the last, no row spends an attempt, and every row is embedded within 15 minutes
    of recovery."""
    env, mclock, one_pass = stub_store
    env["stubs"][:] = memory_stubs("a", "b", "c")
    up_at = mclock.t + _OUTAGE_S
    env["embedder"] = _DownUntil(mclock, up_at)
    spec = registry.worker_spec("embedding_worker")
    while env["stubs"]:
        assert mclock.t <= up_at + _RECOVERY_S
        ctx = pass_context.begin(spec.name)
        try:
            await one_pass()
        finally:
            pass_context.clear()
        assert all(
            (s["embed_attempts"], s.get("embed_failed_at")) == (0, None) for s in env["stubs"]
        )
        mclock.advance(supervisor.next_interval_seconds(spec, ctx, partial=bool(ctx.count)))
    assert mclock.t > up_at


def test_code_rows_not_charged() -> None:
    """The same for code embedding recovery: through a 10-minute outage no stub is
    rewritten (no attempt, no failed stamp), and every stub is embedded within 15
    minutes of recovery."""
    from server.code.workers import embed_recovery
    from tests.unit.test_code_embed_recovery_outage import _Down as _CodeDown
    from tests.unit.test_code_embed_recovery_outage import _embed
    from tests.unit.test_code_embed_recovery_outage import _stub as code_stub

    stubs = [code_stub("acme", i) for i in range(4)]
    embedder = _CodeDown()
    spec = registry.worker_spec("code_embed_recovery")
    t = 0.0
    while stubs:
        assert t <= _OUTAGE_S + _RECOVERY_S
        embedder.down = t < _OUTAGE_S
        ctx = pass_context.begin(spec.name)
        try:
            repo = asyncio.run(
                _embed([dict(s) for s in stubs], embedder, embed_recovery.CodeEmbedRecoveryResult())
            )
        finally:
            pass_context.clear()
        assert all(r["embedding_dim"] == embedder.dim for r in repo.written), "only vectors"
        written = {r["context_text"] for r in repo.written}
        stubs = [s for s in stubs if s["context_text"] not in written]
        t += supervisor.next_interval_seconds(spec, ctx, partial=bool(ctx.count))
    assert t > _OUTAGE_S


def test_a_clean_turn_after_a_hold_retries_the_items_given_up_on_a_dependency(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """bad1 is given up on a 5xx its upstream answered; bad2 then meets an outage. Once
    the upstream answers again, a clean turn records a retry request for the dependency
    class, and the next turn lists in full and gives bad1 one more try."""
    _down(monkeypatch)
    world.files = [_file("bad1", DOCS, "2026-01-01T00:00:00.000Z")]
    world.file_answers["bad1"] = httpx.Response(503)
    for _ in range(failures.GIVE_UP_PASSES):
        asyncio.run(source_sync.run_sync())
    assert _detail(world)["failed_counts"]["dependency"] == 1

    _down(monkeypatch, "upstream")
    world.files.append(_file("bad2", DOCS, "2026-01-02T00:00:00.000Z"))
    world.file_answers["bad2"] = httpx.Response(503)
    asyncio.run(source_sync.run_sync())
    assert _detail(world)["status"] == "dependency_hold"

    _down(monkeypatch)
    world.file_answers.clear()
    _expire_hold(world)
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["status"] == "ok" and "dependency_hold" not in detail
    assert (detail["full"], detail["retry_classes"]) == (True, ["dependency"])
    assert detail["requested_at"]
    assert _fetched(world, "bad1") == failures.GIVE_UP_PASSES

    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert _fetched(world, "bad1") == failures.GIVE_UP_PASSES + 1
    assert not {"requested_at", "retry_classes", "retry_for"} & set(detail)
    assert detail["failed_counts"] == {"item": 0, "dependency": 0, "queued": 0}


@pytest.mark.parametrize(
    ("recovered", "fails", "asks"),
    [("extractor", False, True), ("extractor", True, False), ("embedder", False, False)],
    ids=["clean", "failing", "another-dependency"],
)
def test_a_shared_recovery_retries_the_failures_it_caused_after_a_clean_turn_only(
    world: _World, monkeypatch: pytest.MonkeyPatch, recovered: str, fails: bool, asks: bool
) -> None:
    """A shared hold that ended since the source's last turn counts as a recovery of the
    items given up because that dependency failed: a failing turn's stamp must not read as a
    request, and another dependency's recovery buys them no further fetch."""
    from server.knowledge.app import extractors

    _down(monkeypatch)
    world.files = [_file("pdf1", PDF, "2026-01-01T00:00:00.000Z")]
    world.extract_errors["pdf1"] = extractors.ExtractorUnavailable("no answer")
    for _ in range(failures.GIVE_UP_PASSES):
        asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["failed_counts"]["dependency"] == 1 and "requested_at" not in detail
    dependency_holds.hold(recovered)  # type: ignore[arg-type]
    dependency_holds.answered(recovered)  # type: ignore[arg-type]
    if fails:
        world.files.append(_file("bad2", DOCS, "2026-01-02T00:00:00.000Z"))
        world.file_answers["bad2"] = httpx.Response(401)
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["status"] == ("credential_invalid" if fails else "ok")
    assert ("requested_at" in detail) is asks
    if asks:
        assert detail["retry_classes"] == ["dependency"]


# ---- the ingest worker ------------------------------------------------------------


def test_an_ingest_pass_takes_no_job_while_a_shared_dependency_is_held(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def due(*a: Any, **k: Any) -> Any:
        raise AssertionError("a held pass reads no queue")

    monkeypatch.setattr(ingest_jobs, "due", due)
    dependency_holds.hold("store")
    ctx = pass_context.begin("knowledge_ingest")
    try:
        result = asyncio.run(ingest_worker.run_pass())
    finally:
        pass_context.clear()
    assert result.state is None and ctx.idle
