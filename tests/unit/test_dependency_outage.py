"""A dependency outage holds a background pass without charging its items
(`server.knowledge.app.dependency_holds`): the shared holds and their backoff, how each
dependency is confirmed down, and what a source sync turn does with a failure that names
a dependency."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.clients._vendor import NotFound, VendorError
from server.knowledge.app import dependency_holds, ingest_jobs, source_probes, source_sync
from server.knowledge.app import sources as source_ops
from server.knowledge.domain import failures
from server.knowledge.workers import ingest as ingest_worker
from server.settings import settings
from server.workers import pass_context, registry, supervisor
from tests.unit.test_knowledge_source_sync import DOCS, PDF, _detail, _file, _source, _World
from tests.unit.test_knowledge_source_sync import world as world  # the fixture

# ---- the shared holds -----------------------------------------------------------


def test_a_shared_hold_doubles_on_renewal_and_keeps_its_start() -> None:
    first = dependency_holds.hold("embedder")
    second = dependency_holds.hold("embedder")
    assert (first.backoff_s, second.backoff_s) == (30.0, 60.0)
    assert second.since == first.since and second.until > first.until
    assert dependency_holds.held_shared() == second


def test_the_held_shared_dependency_is_the_one_held_longest() -> None:
    dependency_holds.hold("store")
    dependency_holds.hold("store")
    dependency_holds.hold("extractor")
    held = dependency_holds.held_shared()
    assert held is not None and held.dependency == "store"


def test_an_answer_ends_a_hold_and_starts_its_backoff_over() -> None:
    before = datetime.now(UTC)
    dependency_holds.hold("extractor")
    dependency_holds.hold("extractor")
    assert not dependency_holds.recovered_since(None)
    dependency_holds.answered("extractor")
    assert dependency_holds.held_shared() is None
    assert dependency_holds.recovered_since(None) and dependency_holds.recovered_since(before)
    assert not dependency_holds.recovered_since(datetime.now(UTC) + timedelta(seconds=1))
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


def test_a_store_failure_is_always_the_store_s() -> None:
    assert asyncio.run(dependency_holds.down("store"))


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

    async def reachable() -> bool:
        if isinstance(answer, Exception):
            raise answer
        return bool(answer)

    monkeypatch.setattr(extractors, "reachable", reachable)
    assert asyncio.run(dependency_holds.down("extractor")) is down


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

    async def down(dep: str, *, src: Any = None) -> bool:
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
    # The hold keeps the source out of the next pass, and the shared ones stay clear.
    sent = len(world.requests)
    asyncio.run(source_sync.run_sync())
    assert len(world.requests) == sent and dependency_holds.held_shared() is None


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
    world.files = [
        _file("bad1", DOCS, "2026-01-01T00:00:00.000Z"),
        _file("doc2", DOCS, "2026-01-02T00:00:00.000Z"),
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
    world.files = [_file(i, DOCS, f"2026-01-0{n + 1}T00:00:00.000Z") for n, i in enumerate(ids)]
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


@pytest.mark.parametrize("fails", [False, True], ids=["clean", "failing"])
def test_a_shared_recovery_retries_dependency_failures_after_a_clean_turn_only(
    world: _World, monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    """A shared hold that ended since the source's last turn counts as a recovery too; a
    failing turn's stamp must not read as a request."""
    _down(monkeypatch)
    world.files = [_file("bad1", DOCS, "2026-01-01T00:00:00.000Z")]
    world.file_answers["bad1"] = httpx.Response(503)
    for _ in range(failures.GIVE_UP_PASSES):
        asyncio.run(source_sync.run_sync())
    assert "requested_at" not in _detail(world)
    dependency_holds.hold("embedder")
    dependency_holds.answered("embedder")
    if fails:
        world.files.append(_file("bad2", DOCS, "2026-01-02T00:00:00.000Z"))
        world.file_answers["bad2"] = httpx.Response(401)
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["status"] == ("credential_invalid" if fails else "ok")
    assert ("requested_at" in detail) is not fails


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
