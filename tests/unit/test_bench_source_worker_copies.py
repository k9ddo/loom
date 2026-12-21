"""The source worker copy capacity harness: its configuration and the source and fault
layout, the metrics and their fixed shape, the run and pass loops with stubbed setup, sync
and worker, and the sync hooks it wraps to time each worker request and turn."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import yaml

import bench.source_worker_copies as swc
from bench.source_worker_copies import (
    FAULT_KINDS,
    SCHEMA,
    SETUP_ALLOWANCE_SECONDS,
    SETUP_OPS,
    SUMMARY_KEYS,
    Config,
    Exchange,
    PassRecord,
    TurnRecord,
    build_metrics,
    faults_ready,
    listing_state,
    main,
    not_reached,
    parse_config,
    parse_faults,
    pass_cut,
    percentile,
    plan_faults,
    plan_sources,
    summarize,
    validate_metrics,
    write_metrics,
)

_REQUIRED = ["--base-url", "http://127.0.0.1:7777", "--harness", "h.json", "--out", "m.json"]


def test_faults_parse_to_every_kind():
    assert parse_faults("") == dict.fromkeys(FAULT_KINDS, 0)
    assert parse_faults("none") == dict.fromkeys(FAULT_KINDS, 0)
    assert parse_faults("denied=1, slow=2,denied=1") == {
        **dict.fromkeys(FAULT_KINDS, 0),
        "denied": 2,
        "slow": 2,
    }


@pytest.mark.parametrize("spec", ["broken=1", "denied", "denied=-1", "denied=x", "slow=1.5"])
def test_faults_refuse_an_unknown_kind_or_count(spec):
    with pytest.raises(ValueError):
        parse_faults(spec)


def test_config_defaults():
    config = parse_config(_REQUIRED)
    assert config == Config(
        base_url="http://127.0.0.1:7777",
        harness=Path("h.json"),
        out=Path("m.json"),
        sources=40,
        resources=20,
        passes=6,
        pass_interval=60.0,
        refresh_interval=300,
        faults={
            **dict.fromkeys(FAULT_KINDS, 0),
            "denied": 1,
            "unsupported": 1,
            "timeout": 1,
            "unavailable": 1,
            "slow": 2,
        },
        registered=0,
        setup_allowance=900.0,
    )


def test_passes_and_setup_fit_the_step_budget():
    assert parse_config([*_REQUIRED, "--passes", "60", "--pass-interval", "60"]).passes == 60
    assert parse_config([*_REQUIRED, "--passes", "100", "--pass-interval", "0"]).passes == 100
    assert parse_config([*_REQUIRED, "--passes", "1", "--pass-interval", "3600"]).passes == 1
    longer = [*_REQUIRED, "--setup-allowance", "3780", "--passes", "4", "--pass-interval", "180"]
    assert parse_config(longer).setup_allowance == 3780.0  # 3780 + 720 is the whole step
    assert parse_config([*_REQUIRED, "--registered", "20000"]).registered == 20_000


@pytest.mark.parametrize(
    "extra",
    [
        ["--passes", "61", "--pass-interval", "60"],
        ["--passes", "2", "--pass-interval", "3600"],
        ["--sources", "0"],
        ["--sources", "2001"],
        ["--resources", "241"],
        ["--passes", "0"],
        ["--pass-interval", "-1"],
        ["--refresh-interval", "299"],
        ["--faults", "nope=1"],
        ["--sources", "1", "--resources", "2", "--faults", "denied=3"],
        ["--registered", "-1"],
        ["--registered", "20001"],
        ["--setup-allowance", "59"],
        ["--setup-allowance", "4501", "--passes", "1", "--pass-interval", "0"],
        ["--setup-allowance", "3781", "--passes", "4", "--pass-interval", "180"],
    ],
)
def test_config_refuses_out_of_range_inputs(extra, capsys):
    with pytest.raises(SystemExit) as stopped:
        parse_config([*_REQUIRED, *extra])
    assert stopped.value.code == 2
    assert "error" in capsys.readouterr().err


def test_sources_cover_both_modes_and_profiles_in_every_collection():
    from server.knowledge.domain.mcp_identity import ResourceIdentity
    from server.knowledge.domain.mcp_worker_setup import checked_worker_selection
    from server.tracker.domain.sources import SOURCE_NAME_RE

    plans = plan_sources(8, 3, 2)
    assert [(p.mode, p.kind, p.collection) for p in plans[:4]] == [
        ("snapshot", "resource", 0),
        ("selected_refresh", "resource", 1),
        ("snapshot", "mapped", 0),
        ("selected_refresh", "mapped", 1),
    ]
    assert len({p.name for p in plans}) == 8
    ids = [rid for p in plans for rid in p.resources]
    assert len(set(ids)) == 24
    for plan in plans:
        assert SOURCE_NAME_RE.fullmatch(plan.name)
        selection = tuple(ResourceIdentity(type="resource", id=rid) for rid in plan.resources)
        assert checked_worker_selection(selection, plan.mode) == selection


def test_faults_land_on_distinct_sources_first_and_never_on_source_zero_first():
    plans = plan_sources(4, 2, 1)
    faults = plan_faults(plans, {"denied": 1, "unsupported": 1, "timeout": 1, "slow": 1})
    assert faults == {
        plans[1].resources[0]: "denied",
        plans[2].resources[0]: "unsupported",
        plans[3].resources[0]: "timeout",
        plans[0].resources[0]: "slow",
    }
    # Past one per source, the second resource of each takes the next.
    more = plan_faults(plans, {"unavailable": 5})
    assert list(more) == [*(p.resources[0] for p in (*plans[1:], plans[0])), plans[1].resources[1]]
    assert plan_faults(plans, dict.fromkeys(FAULT_KINDS, 0)) == {}
    with pytest.raises(ValueError):
        plan_faults(plans, {"denied": 9})


def test_percentile_is_nearest_rank():
    values = [float(v) for v in range(1, 11)]
    assert percentile(values, 50) == 5.0
    assert percentile(values, 90) == 9.0
    assert percentile(values, 99) == 10.0
    assert percentile(values, 100) == 10.0
    assert percentile([7.0], 50) == 7.0
    with pytest.raises(ValueError):
        percentile([], 50)
    with pytest.raises(ValueError):
        percentile(values, 0)


def test_summary_keys_are_fixed_with_or_without_values():
    assert tuple(summarize([])) == SUMMARY_KEYS
    assert set(summarize([]).values()) == {0, None}
    summary = summarize([3.0, 1.0, 2.0, 10.0])
    assert tuple(summary) == SUMMARY_KEYS
    assert summary == {"count": 4, "mean": 4.0, "p50": 2.0, "p90": 10.0, "p99": 10.0, "max": 10.0}


def test_listing_is_served_inside_the_stale_window():
    at = datetime(2030, 1, 1, tzinfo=UTC)
    listed = {
        "fresh": (at - timedelta(seconds=59)).isoformat(),
        "edge": (at - timedelta(seconds=60)).isoformat(),
    }
    state = listing_state(listed, ["fresh", "edge", "none"], at, 60)
    assert state == {"served": ["fresh"], "unserved": ["edge"], "never": ["none"]}


def _config() -> Config:
    return parse_config(_REQUIRED)


def _record() -> PassRecord:
    record = PassRecord(index=0, started_s=0.0, seconds=12.5, sources=3)
    record.exchanges = [
        Exchange("copy", 40.0, "confirmed"),
        Exchange("check", 10.0, "confirmed"),
        Exchange("check", 30.0, "overloaded"),
        Exchange("check", 20.0, "denied_upstream"),
    ]
    record.turns = [
        TurnRecord("cap00000", "ok", False, 1, 0, 1.0),
        TurnRecord("cap00001", "overloaded", True, 0, 1, 2.0),
    ]
    record.listing = {"served": ["cap00000"], "unserved": ["cap00001"], "never": []}
    record.lapsed = ["cap00001"]
    record.worker_counts = {"/v1/check-access": {"200": 1, "429": 1}}
    record.worker_ms = {"/v1/check-access": [4.0, 6.0]}
    return record


def test_metrics_carry_the_fixed_shape_and_the_pass_figures():
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=[_record()], errors=[]
    )
    assert validate_metrics(metrics) == []
    assert metrics["schema"] == SCHEMA
    json.dumps(metrics)  # serializable as written
    entry = metrics["passes"][0]
    assert entry["copies"]["confirmed"] == 1 and entry["checks"]["attempted"] == 3
    assert entry["checks"]["outcomes"] == {"confirmed": 1, "denied_upstream": 1, "overloaded": 1}
    assert entry["checks"]["latency_ms"]["count"] == 1  # refusals are not timed as checks
    assert entry["pass_bound_marks"] == 1 and entry["overloaded"] == 1
    assert entry["listing"]["lapses"] == 1 and entry["worker"]["status_429"] == 1
    assert entry["written"] == 1 and entry["retired"] == 1
    totals = metrics["totals"]
    assert totals["confirmed"] == 2 and totals["worker_429"] == 1 and totals["lapses"] == 1
    assert totals["worker_latency_ms"]["/v1/check-access"]["p50"] == 4.0
    assert entry["turn_seconds"]["count"] == 2 and entry["turn_seconds"]["max"] == 2.0
    assert totals["turn_seconds"]["p50"] == 1.0


def test_a_pass_that_leaves_a_source_unreached_is_cut():
    record = _record()  # three sources, two turns, one of them cut
    assert not_reached(record) == 1 and pass_cut(record)
    record.turns = [TurnRecord(f"cap{i:05d}", "ok", False, 0, 0, 1.0) for i in range(3)]
    assert not_reached(record) == 0 and not pass_cut(record)
    record.turns[1].cut = True
    assert pass_cut(record)
    # A source with two recorded turns counts once.
    record.turns = [TurnRecord("cap00000", "ok", False, 0, 0, 1.0)] * 2
    assert not_reached(record) == 2
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=[_record(), record], errors=[]
    )
    assert validate_metrics(metrics) == []
    assert [p["sources_not_reached"] for p in metrics["passes"]] == [1, 2]
    assert [p["cut"] for p in metrics["passes"]] == [True, True]
    assert metrics["totals"]["sources_not_reached"] == 3
    assert metrics["totals"]["passes_cut"] == 2


def test_metrics_without_passes_still_conform():
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=[], errors=["setup failed"]
    )
    assert validate_metrics(metrics) == []
    assert metrics["totals"]["copy_latency_ms"]["count"] == 0


def test_validation_names_each_departure():
    good = build_metrics(config=_config(), environment={}, setup={}, passes=[_record()], errors=[])
    missing = json.loads(json.dumps(good))
    del missing["totals"]["lapses"]
    assert any("totals" in p for p in validate_metrics(missing))
    flagged = json.loads(json.dumps(good))
    flagged["passes"][0]["turns"] = True
    assert validate_metrics(flagged) == ["passes[0].turns: expected int"]
    renamed = json.loads(json.dumps(good))
    renamed["schema"] = "other"
    assert validate_metrics(renamed) == [f"schema: expected {SCHEMA}"]
    summary = json.loads(json.dumps(good))
    summary["totals"]["check_latency_ms"] = {"count": 0}
    assert validate_metrics(summary) == [
        f"totals.check_latency_ms: summary keys must be {SUMMARY_KEYS}"
    ]
    assert validate_metrics([]) == ["metrics: not an object"]


def test_metrics_replace_the_file_whole(tmp_path):
    out = tmp_path / "m.json"
    write_metrics(out, {"first": 1})
    write_metrics(out, {"second": 2})
    assert json.loads(out.read_text()) == {"second": 2}
    assert [p.name for p in tmp_path.iterdir()] == ["m.json"]  # no temporary left behind


def _paths(tmp_path) -> list[str]:
    harness = tmp_path / "harness.json"
    return [
        "--base-url",
        "http://127.0.0.1:9",
        "--harness",
        str(harness),
        "--out",
        str(tmp_path / "m.json"),
        "--sources",
        "2",
        "--resources",
        "1",
        "--faults",
        "none",
    ]


def test_an_unreadable_harness_file_is_a_recorded_harness_error(tmp_path, capsys):
    assert main(_paths(tmp_path)) == 1
    metrics = json.loads((tmp_path / "m.json").read_text())
    assert validate_metrics(metrics) == []
    [error] = metrics["harness_errors"]
    assert error.startswith("harness file: FileNotFoundError")
    assert "harness error" in capsys.readouterr().err


_SEED = swc.seed_registrations  # the real one, which the autouse fixture stands in for


@pytest.fixture(autouse=True)
def _no_seeding(monkeypatch) -> None:
    # Seeding writes to ClickHouse; the tests of it call `_SEED` against a recording client.
    async def counted(config, _harness, _orgs, plans):
        return {"registered": len(plans) + config.registered, "eligible": len(plans)}

    monkeypatch.setattr(swc, "seed_registrations", counted)


@pytest.fixture(autouse=True)
def _fixture_routes(tmp_path, monkeypatch) -> None:
    # The driver refuses to run on any routes file but the fixture's.
    from server.settings import settings

    monkeypatch.setattr(
        settings, "knowledge_source_worker_routes_file", str(tmp_path / "routes.json")
    )


def _harness(tmp_path) -> None:
    (tmp_path / "harness.json").write_text(
        json.dumps(
            {
                "orgs": ["o"],
                "collections": 1,
                "faults_file": str(tmp_path / "faults.json"),
                "routes_file": str(tmp_path / "routes.json"),
                "worker": {},
            }
        )
    )


def _copies_on(_harness: dict) -> dict:
    loom = {
        "knowledge_source_worker_copies_enabled": True,
        "knowledge_source_worker_copy_concurrency": 1,
        "knowledge_source_worker_turn_concurrency": 1,
        "knowledge_source_sync_max_pass_seconds": 180,
    }
    return {"loom": loom, "worker": {}}


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectError("refused"),
        httpx.ReadTimeout("slow"),
        httpx.HTTPStatusError(
            "bad",
            request=httpx.Request("GET", "http://x"),
            response=httpx.Response(500, request=httpx.Request("GET", "http://x")),
        ),
    ],
)
def test_an_http_failure_is_a_recorded_harness_error(tmp_path, monkeypatch, failure):
    _harness(tmp_path)

    async def fail(*_args):
        raise failure

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", fail)
    metrics = asyncio.run(swc._run(parse_config(_paths(tmp_path)), ["o"]))
    assert validate_metrics(metrics) == []
    assert metrics["harness_errors"] == [f"{type(failure).__name__}: {failure}"]


def test_the_document_is_written_after_every_pass(tmp_path, monkeypatch):
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))
    seen: list[int] = []

    class _Done:
        def report(self, *_args):
            return {"seconds": 0.0}

    async def setup(*_args):
        return _Done()

    async def passes(_config, _harness, _orgs, plans, _client, _state, records, on_pass, _deadline):
        for index in range(2):
            records.append(PassRecord(index=index, started_s=0.0, seconds=1.0, sources=2))
            on_pass()
            seen.append(len(json.loads(config.out.read_text())["passes"]))
        raise swc.HarnessError("stopped after two passes")

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", setup)
    monkeypatch.setattr(swc, "run_passes", passes)
    metrics = asyncio.run(swc._run(config, ["o"]))
    assert seen == [1, 2]
    assert len(metrics["passes"]) == 2
    assert metrics["harness_errors"] == ["HarnessError: stopped after two passes"]
    assert not (tmp_path / "faults.json").exists()  # the stubbed passes switched none on


def test_a_turn_that_raises_is_recorded_and_reached():
    recorder = swc._Recorder()
    recorder.current = record = PassRecord(index=0, started_s=0.0, seconds=0.0, sources=2)

    async def failing(src, state, run):
        raise RuntimeError("turn failed")

    async def passing(src, state, run):
        return SimpleNamespace(
            kind_state={
                "listed": "2030-01-01T00:00:00+00:00",
                "copies": {"d1": {"sha": "x", "copied_at": "t"}, "d2": {"retry_at": "t"}},
            },
            status="ok",
            cut=True,
            changed=2,
            removed=1,
        )

    with pytest.raises(RuntimeError):
        asyncio.run(
            recorder.timed_turn(failing, "listed", "copies")(SimpleNamespace(name="a"), {}, None)
        )
    asyncio.run(
        recorder.timed_turn(passing, "listed", "copies")(SimpleNamespace(name="b"), {}, None)
    )
    failed, done = record.turns
    assert (failed.source, failed.status, failed.cut, failed.changed) == (
        "a",
        "raised:RuntimeError",
        False,
        0,
    )
    assert (done.status, done.cut, done.changed, done.removed) == ("ok", True, 2, 1)
    assert recorder.listed == {"b": "2030-01-01T00:00:00+00:00"}
    assert recorder.stored == {"b": {"d1"}}  # only an entry with a digest holds a copy
    assert not_reached(record) == 0
    record.turns = [failed]
    assert not_reached(record) == 1 and pass_cut(record)
    record.turns = [failed, TurnRecord("b", "ok", False, 0, 0, 1.0)]
    assert not pass_cut(record)  # a raised turn alone never cuts the pass


def _document(path: Path) -> dict:
    return json.loads(path.read_text())


def _stub_setup(seen: list, out: Path):
    class _Done:
        def report(self, *_args):
            return {"seconds": 0.0}

    async def setup(*_args):
        seen.append(("setup", _document(out)))
        return _Done()

    return setup


def test_an_unexpected_error_keeps_the_finished_passes(tmp_path, monkeypatch):
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))

    async def passes(_config, _harness, _orgs, _plans, _client, _state, records, on_pass, _end):
        records.append(PassRecord(index=0, started_s=0.0, seconds=1.0, sources=2))
        on_pass()
        raise RuntimeError("unexpected")

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", _stub_setup([], config.out))
    monkeypatch.setattr(swc, "run_passes", passes)
    metrics = asyncio.run(swc._run(config, ["o"]))
    assert len(metrics["passes"]) == 1
    assert metrics["harness_errors"] == ["RuntimeError: unexpected"]
    assert validate_metrics(metrics) == []


def test_the_document_is_written_before_and_after_setup(tmp_path, monkeypatch):
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))
    seen: list = []

    async def passes(*_args):
        seen.append(("passes", _document(config.out)))

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", _stub_setup(seen, config.out))
    monkeypatch.setattr(swc, "run_passes", passes)
    asyncio.run(swc._run(config, ["o"]))
    (before_name, before), (after_name, after) = seen
    assert (before_name, before["setup"], before["passes"]) == ("setup", {}, [])
    # Setup's report carries the counts seeding read back from the registry.
    setup = {"seconds": 0.0, "registered": 2, "eligible": 2}
    assert (after_name, after["setup"]) == ("passes", setup)
    assert validate_metrics(before) == [] and validate_metrics(after) == []


def test_setup_ops_are_served():
    from server.operations.registry import OPERATIONS_BY_NAME

    assert set(SETUP_OPS) <= set(OPERATIONS_BY_NAME)


def test_faults_are_ready_once_every_faulted_resource_is_stored():
    owner = {"r1": "a", "r2": "b"}
    faults = {"r1": "denied", "r2": "unsupported"}
    assert not faults_ready({}, owner, {"a": {"r1"}}, str)
    assert not faults_ready(faults, owner, {"a": {"r1"}}, str)
    assert not faults_ready(faults, owner, {"a": {"r1"}, "b": {"r1"}}, str)
    assert faults_ready(faults, owner, {"a": {"r1"}, "b": {"r2", "r9"}}, str)
    assert faults_ready(faults, owner, {"a": {"#r1"}, "b": {"#r2"}}, lambda r: "#" + r)


def _stats():
    async def stats():
        return {"counts": {}, "duration_ms": {}}

    return stats


def _loop(
    tmp_path, recorder, sync, plans, *, max_pass=5.0, deadline_in=600.0, faults=None, orgs=("o",)
):
    return swc.PassLoop(
        sync=sync,
        stats=_stats(),
        recorder=recorder,
        digest=lambda resource: resource,
        max_pass_seconds=max_pass,
        stale_seconds=60,
        deadline=time.monotonic() + deadline_in,
        faults=plan_faults(plans, faults or {}),
        faults_file=tmp_path / "faults.json",
        orgs=orgs,
    )


def _drive(tmp_path, passes, loop, plans):
    config = parse_config([*_paths(tmp_path), "--passes", str(passes), "--pass-interval", "0"])
    state, records = swc.RunState(), []
    asyncio.run(swc.drive_passes(config, plans, loop, state, records, lambda: None))
    return state, records


def test_each_pass_takes_its_own_worker_counts_and_not_setups(tmp_path):
    plans = plan_sources(1, 1, 1)
    recorder = swc._Recorder()
    reads = iter(
        [
            {"counts": {"/v1/check-access": {"200": 9}}, "duration_ms": {"/v1/check-access": [5]}},
            {"counts": {"/v1/live": {"200": 1}}, "duration_ms": {"/v1/live": [7]}},
            {"counts": {"/v1/live": {"200": 2}}, "duration_ms": {"/v1/live": [8, 9]}},
        ]
    )

    async def stats():
        return next(reads)

    async def sync():
        recorder.current.turns.append(TurnRecord(plans[0].name, "ok", False, 0, 0, 0.1))
        return SimpleNamespace(errors=[])

    loop = _loop(tmp_path, recorder, sync, plans)
    loop.stats = stats
    _, records = _drive(tmp_path, 2, loop, plans)
    # Setup's requests are drained before pass 0; each pass keeps only its own read.
    assert [r.worker_counts for r in records] == [
        {"/v1/live": {"200": 1}},
        {"/v1/live": {"200": 2}},
    ]
    assert [r.worker_ms for r in records] == [{"/v1/live": [7]}, {"/v1/live": [8, 9]}]


def test_faults_switch_on_only_after_every_faulted_resource_is_stored(tmp_path):
    plans = plan_sources(2, 2, 1)
    recorder = swc._Recorder()
    faulted = plans[1].resources[0]  # plan_faults gives the one fault to source 1
    faults_file = tmp_path / "faults.json"
    seen: list[bool] = []

    async def sync():
        seen.append(faults_file.exists())
        # Source 1's first resource is stored only in the second pass.
        stored = {plans[0].resources[0]} | ({faulted} if len(seen) >= 2 else set())
        for plan in plans:
            recorder.current.turns.append(TurnRecord(plan.name, "ok", False, 0, 0, 0.1))
            recorder.stored[plan.name] = {r for r in plan.resources if r in stored}
        return SimpleNamespace(errors=[])

    loop = _loop(tmp_path, recorder, sync, plans, faults={"denied": 1})
    state, records = _drive(tmp_path, 3, loop, plans)
    assert seen == [False, False, True]
    assert state.faults_on_after_pass == 1 and state.faults_planned == 1
    assert [r.faults_on for r in records] == [False, False, True]
    assert json.loads(faults_file.read_text()) == {faulted: "denied"}
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=records, errors=[], state=state
    )
    assert validate_metrics(metrics) == []
    assert metrics["run"]["faults_on_after_pass"] == 1
    assert [p["faults_on"] for p in metrics["passes"]] == [False, False, True]


def test_faults_that_never_reach_a_stored_copy_are_never_switched_on(tmp_path):
    plans = plan_sources(2, 1, 1)
    recorder = swc._Recorder()

    async def sync():
        return SimpleNamespace(errors=[])

    loop = _loop(tmp_path, recorder, sync, plans, faults={"timeout": 1})
    state, records = _drive(tmp_path, 2, loop, plans)
    assert state.faults_on_after_pass is None and len(records) == 2
    assert not (tmp_path / "faults.json").exists()
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=records, errors=[], state=state
    )
    assert metrics["run"]["faults_on_after_pass"] is None and validate_metrics(metrics) == []


def test_a_pass_past_its_bound_is_recorded_as_timed_out(tmp_path):
    plans = plan_sources(1, 1, 1)

    async def slow():
        await asyncio.sleep(5)

    loop = _loop(tmp_path, swc._Recorder(), slow, plans, max_pass=0.05)
    state, records = _drive(tmp_path, 2, loop, plans)
    assert [r.timed_out for r in records] == [True, True] and state.stopped == ""
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=records, errors=[], state=state
    )
    assert metrics["run"]["timed_out_passes"] == 2 and metrics["harness_errors"] == []


def test_a_timeout_inside_a_pass_is_a_harness_error(tmp_path):
    plans = plan_sources(1, 1, 1)

    async def failing():
        raise TimeoutError("a read inside the pass")

    loop = _loop(tmp_path, swc._Recorder(), failing, plans)
    with pytest.raises(swc.HarnessError, match="pass 0 raised TimeoutError"):
        _drive(tmp_path, 1, loop, plans)


def test_no_pass_starts_that_could_end_past_the_step(tmp_path):
    plans = plan_sources(1, 1, 1)

    async def quick():
        return SimpleNamespace(errors=[])

    loop = _loop(tmp_path, swc._Recorder(), quick, plans, max_pass=1.0, deadline_in=0.5)
    state, records = _drive(tmp_path, 3, loop, plans)
    assert records == [] and state.stopped == "step_time"

    async def steady():
        await asyncio.sleep(0.6)
        return SimpleNamespace(errors=[])

    # The first pass fits; after its 0.6 s, one more bound of 1 s would end past 1.5 s.
    loop = _loop(tmp_path, swc._Recorder(), steady, plans, max_pass=1.0, deadline_in=1.5)
    state, records = _drive(tmp_path, 3, loop, plans)
    assert len(records) == 1 and state.stopped == "step_time"
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=records, errors=[], state=state
    )
    assert metrics["run"] == {
        "passes_run": 1,
        "stopped": "step_time",
        "timed_out_passes": 0,
        "faults_planned": 0,
        "faults_on_after_pass": None,
    }


def test_setup_past_its_allowance_stops_the_run_with_a_record(tmp_path, monkeypatch):
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))
    ran: list[str] = []

    async def slow_setup(*_args):
        await asyncio.sleep(5)

    async def passes(*_args):
        ran.append("passes")

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", slow_setup)
    monkeypatch.setattr(swc, "run_passes", passes)
    metrics = asyncio.run(swc._run(dataclasses.replace(config, setup_allowance=0.05), ["o"]))
    assert ran == []
    assert metrics["run"]["stopped"] == "setup_time"
    assert metrics["harness_errors"] == ["HarnessError: setup ran past its 0.05 s allowance"]
    assert validate_metrics(metrics) == []


def test_a_failure_after_the_run_keeps_its_document(tmp_path, monkeypatch):
    import server.cli._ch as ch

    _harness(tmp_path)
    argv = _paths(tmp_path)
    config = parse_config(argv)

    def run_then_fail(*_args, **_kwargs):
        # The run wrote its document; closing the connection then failed.
        write_metrics(
            config.out,
            build_metrics(config=config, environment={}, setup={}, passes=[_record()], errors=[]),
        )
        raise RuntimeError("disconnect")

    monkeypatch.setattr(ch, "run_connected", run_then_fail)
    assert main(argv) == 1
    kept = _document(config.out)
    assert len(kept["passes"]) == 1
    assert kept["harness_errors"] == ["connection: RuntimeError: disconnect"]


def test_an_earlier_runs_document_is_never_taken_for_this_one(tmp_path, monkeypatch):
    import server.cli._ch as ch

    _harness(tmp_path)
    argv = _paths(tmp_path)
    config = parse_config(argv)
    earlier = build_metrics(config=config, environment={}, setup={}, passes=[_record()], errors=[])
    write_metrics(config.out, earlier)

    def connect_fails(*_args, **_kwargs):
        raise RuntimeError("refused")

    monkeypatch.setattr(ch, "run_connected", connect_fails)
    assert main(argv) == 1
    fresh = _document(config.out)
    assert fresh["passes"] == []
    assert fresh["harness_errors"] == ["connection: RuntimeError: refused"]


def test_the_run_writes_its_final_document_before_returning(tmp_path, monkeypatch):
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))

    async def passes(_config, _harness, _orgs, _plans, _client, _state, records, _on_pass, _end):
        records.append(PassRecord(index=0, started_s=0.0, seconds=1.0, sources=2))
        # No per-pass write here: only the final one can leave this pass on disk.
        raise RuntimeError("after the pass")

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", _stub_setup([], config.out))
    monkeypatch.setattr(swc, "run_passes", passes)
    returned = asyncio.run(swc._run(config, ["o"]))
    assert _document(config.out) == returned
    assert len(returned["passes"]) == 1


def test_a_timeout_inside_setup_is_not_its_allowance(tmp_path, monkeypatch):
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))

    async def setup_times_out(*_args):
        raise TimeoutError("a read inside setup")

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", setup_times_out)
    metrics = asyncio.run(swc._run(config, ["o"]))
    assert metrics["harness_errors"] == ["TimeoutError: a read inside setup"]
    assert metrics["run"]["stopped"] == ""


def test_totals_sum_the_pass_counts():
    metrics = build_metrics(
        config=_config(), environment={}, setup={}, passes=[_record(), _record()], errors=[]
    )
    totals = metrics["totals"]
    assert (totals["written"], totals["retired"], totals["errors"]) == (2, 2, 0)
    record = _record()
    record.errors = 3
    totals = build_metrics(config=_config(), environment={}, setup={}, passes=[record], errors=[])[
        "totals"
    ]
    assert totals["errors"] == 3


def test_a_routes_file_other_than_the_fixtures_is_a_harness_error(tmp_path, monkeypatch) -> None:
    # Every turn would answer unavailable, which would read as a figure.
    from server.settings import settings

    _harness(tmp_path)
    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(settings, "knowledge_source_worker_routes_file", "")
    metrics = asyncio.run(swc._run(parse_config(_paths(tmp_path)), ["o"]))
    assert validate_metrics(metrics) == []
    assert any("ROUTES_FILE" in e for e in metrics["harness_errors"])


def test_the_environment_records_the_copy_concurrency(monkeypatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "knowledge_source_worker_copy_concurrency", 3)
    environment = swc._environment({"worker": {"concurrent_per_org": 4}})
    assert environment["loom"]["knowledge_source_worker_copy_concurrency"] == 3


def test_a_copy_concurrency_past_the_workers_per_org_limit_is_a_harness_error(
    tmp_path, monkeypatch
) -> None:
    # A turn with more requests in flight would answer overloaded, read as a figure.
    _harness(tmp_path)

    def environment(harness: dict) -> dict:
        on = _copies_on(harness)
        on["loom"]["knowledge_source_worker_copy_concurrency"] = 5
        on["worker"] = {"concurrent_per_org": 4}
        return on

    monkeypatch.setattr(swc, "_environment", environment)
    metrics = asyncio.run(swc._run(parse_config(_paths(tmp_path)), ["o"]))
    assert validate_metrics(metrics) == []
    assert any("COPY_CONCURRENCY 5" in e for e in metrics["harness_errors"])


def test_the_environment_records_the_turn_concurrency(monkeypatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "knowledge_source_worker_turn_concurrency", 3)
    environment = swc._environment({"worker": {"concurrent_per_org": 4}})
    assert environment["loom"]["knowledge_source_worker_turn_concurrency"] == 3


def test_turns_times_copies_past_the_workers_per_org_limit_is_a_harness_error(
    tmp_path, monkeypatch
) -> None:
    # Two turns of three requests each would answer overloaded past a limit of four.
    _harness(tmp_path)

    def environment(harness: dict) -> dict:
        on = _copies_on(harness)
        on["loom"]["knowledge_source_worker_copy_concurrency"] = 3
        on["loom"]["knowledge_source_worker_turn_concurrency"] = 2
        on["worker"] = {"concurrent_per_org": 4}
        return on

    monkeypatch.setattr(swc, "_environment", environment)
    metrics = asyncio.run(swc._run(parse_config(_paths(tmp_path)), ["o"]))
    assert validate_metrics(metrics) == []
    assert any("TURN_CONCURRENCY 2" in e for e in metrics["harness_errors"])


def test_the_workflow_passes_the_turn_concurrency_through_the_environment() -> None:
    text = (
        Path(__file__).parents[2] / ".github/workflows/mcp-source-worker-capacity.yml"
    ).read_text()
    workflow = yaml.safe_load(text)
    inputs = workflow[True]["workflow_dispatch"]["inputs"]
    assert (
        inputs["turn_concurrency"]["default"] * inputs["copy_concurrency"]["default"]
        <= inputs["worker_concurrent_per_org"]["default"]
    )
    [job] = workflow["jobs"].values()
    assert (
        job["env"]["LOOM_KNOWLEDGE_SOURCE_WORKER_TURN_CONCURRENCY"]
        == "${{ inputs.turn_concurrency }}"
    )


def test_the_workflow_passes_the_copy_concurrency_through_the_environment() -> None:
    text = (
        Path(__file__).parents[2] / ".github/workflows/mcp-source-worker-capacity.yml"
    ).read_text()
    workflow = yaml.safe_load(text)
    # PyYAML reads the `on` key as True.
    inputs = workflow[True]["workflow_dispatch"]["inputs"]
    assert inputs["copy_concurrency"]["default"] <= inputs["worker_concurrent_per_org"]["default"]
    [job] = workflow["jobs"].values()
    assert (
        job["env"]["LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_CONCURRENCY"]
        == "${{ inputs.copy_concurrency }}"
    )
    # An input reaches a script only through the environment, never interpolated into it.
    assert not any("inputs." in step.get("run", "") for step in job["steps"])


def test_the_step_budget_is_the_workflows_measure_step() -> None:
    # The driver stops in time only if its budget is the Measure step's own limit.
    workflow = yaml.safe_load(
        (Path(__file__).parents[2] / ".github/workflows/mcp-source-worker-capacity.yml").read_text()
    )
    [job] = workflow["jobs"].values()
    [measure] = [step for step in job["steps"] if step.get("name") == "Measure"]
    assert measure["timeout-minutes"] * 60 == swc.STEP_BUDGET_SECONDS
    assert job["timeout-minutes"] > measure["timeout-minutes"]  # the job outlasts the step


def test_the_connected_run_loads_the_signing_keyring_first(monkeypatch) -> None:
    """Setup mints tokens, which need a loaded keyring; outside the server only `_connected`
    loads it, and an unreadable one signs as kid `default`."""
    import jwt

    from server.auth import keyring
    from server.auth.jwt import verify_token
    from server.core.errors import BackendUnavailableError

    monkeypatch.setattr(keyring, "_view", keyring._View())  # never read; restored after
    with pytest.raises(BackendUnavailableError):
        swc._bearer("capacity-admin", "org", ["*"], "org_admin")

    class _Unreadable:
        async def query_all(self, *_args, **_kwargs):
            raise ConnectionError("no keyring table here")

    minted: list[str] = []

    async def run(_config, _orgs):
        minted.append(swc._bearer("capacity-admin", "org", ["*"], "org_admin"))
        return {}

    monkeypatch.setattr(swc, "_run", run)
    assert asyncio.run(swc._connected(_Unreadable(), None, ["o"])) == {}
    [token] = minted
    assert jwt.get_unverified_header(token)["kid"] == "default"
    verified = verify_token(token)
    assert verified.subject == "capacity-admin" and verified.session_id


def _worker_source(monkeypatch):
    """An owner-only snapshot registration the sync copies, with copies switched on."""
    from uuid import UUID

    from server.knowledge.domain.mcp_identity import ResourceIdentity
    from server.knowledge.domain.mcp_worker_source import (
        WorkerSourceConfig,
        encode_worker_source,
    )
    from server.settings import settings

    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", True)
    config = WorkerSourceConfig(
        version=1,
        worker_id=UUID(int=3),
        profile_digest="b" * 64,
        approval_generation=7,
        owner_connection_id=UUID(int=4),
        owner_connection_generation=9,
        selection_generation=1,
        mode="snapshot",
        reader_policy="owner_only",
    )
    return encode_worker_source(
        org="org",
        namespace="team",
        name="cap00000",
        source_id=UUID(int=5),
        owner="alice",
        config=config,
        selection=tuple(ResourceIdentity(type="resource", id=i) for i in ("doc:one", "doc:two")),
    )


def test_the_sync_runs_the_wrapped_turn(monkeypatch):
    from server.knowledge.app import source_sync, source_sync_worker

    async def sentinel(src, state, run):
        return None

    monkeypatch.setattr(source_sync_worker, "turn", sentinel)
    assert source_sync._turn_of(_worker_source(monkeypatch)) is sentinel


def test_a_copy_the_turn_writes_is_one_the_recorder_counts_as_stored(monkeypatch):
    """The fault switch reads stored copies from the turn's copy state: a copy `_write`
    stores, which `_keep` then records, is what `timed_turn` counts."""
    import hashlib
    from uuid import uuid4

    from server.knowledge.app import source_sync, source_sync_worker
    from server.knowledge.app.mcp_worker_read import WorkerDocument, WorkerReading
    from server.knowledge.domain.mcp_identity import ResourceIdentity, resource_digest
    from server.knowledge.domain.mcp_worker_source import WORKER_COPIES

    src = _worker_source(monkeypatch)

    async def current(_src):
        return None

    async def written(*_args, **_kwargs):
        return True

    monkeypatch.setattr(source_sync_worker, "require_current", current)
    monkeypatch.setattr(source_sync, "write_document", written)
    result = source_sync.TurnResult()
    turn = source_sync_worker._Turn(src, None, None, result)
    stored = source_sync_worker._Copy(
        ResourceIdentity(type="resource", id="doc:one"), "u1", False, {}
    )
    waiting = source_sync_worker._Copy(
        ResourceIdentity(type="resource", id="doc:two"), "u2", False, {"retry_at": "later"}
    )
    text = "synthetic text"
    reading = WorkerReading(
        status="ok",
        request_id=uuid4(),
        fetched_at=int(time.time()),
        content_sha256=hashlib.sha256(text.encode()).hexdigest(),
        document=WorkerDocument(
            resource_id="doc:one",
            title="one",
            text=text,
            revision=None,
            source_link=None,
            mime_type="text/plain",
        ),
    )
    asyncio.run(turn._write(stored, reading))
    assert stored.stored and result.changed == 1
    source_sync_worker._keep(result, [stored, waiting])

    async def finished(_src, _state, _run):
        return result

    recorder = swc._Recorder()
    timed = recorder.timed_turn(finished, source_sync_worker._LISTED, WORKER_COPIES)
    asyncio.run(timed(src, {}, None))
    assert recorder.stored == {src.name: {resource_digest("doc:one")}}


def test_a_worker_request_a_turn_makes_is_recorded_with_its_outcome(monkeypatch):
    from server.knowledge.app import source_sync, source_sync_worker
    from server.knowledge.app.mcp_worker_read import WorkerReadRefused
    from server.knowledge.domain.mcp_identity import ResourceIdentity

    async def times_out(self, item, *, content):
        raise WorkerReadRefused("timeout")

    # Replaced before the recorder wraps it, and put back by monkeypatch after.
    monkeypatch.setattr(source_sync_worker._Turn, "_exchange", times_out)
    recorder = swc._Recorder()
    restore = recorder.install()
    try:
        recorder.current = PassRecord(index=0, started_s=0.0, seconds=0.0, sources=1)
        result = source_sync.TurnResult()
        turn = source_sync_worker._Turn(
            _worker_source(monkeypatch), None, SimpleNamespace(left=1), result
        )
        copy = source_sync_worker._Copy(
            ResourceIdentity(type="resource", id="doc:one"), "u1", False, {}
        )
        # A resource with no copy is read for its content; a timeout lets the turn go on.
        asyncio.run(turn.visit(copy, datetime.now(UTC)))
        assert result.status == "ok"
    finally:
        restore()
    [exchange] = recorder.current.exchanges
    assert (exchange.operation, exchange.outcome) == ("copy", "timeout")
    assert exchange.ms >= 0
    assert result.note == "timeout" and "retry_at" in copy.entry


def test_main_wires_the_composition_root_before_it_connects(tmp_path, monkeypatch):
    # Without the wiring no namespace directory exists and every turn refuses its source.
    import server.auth.directory as directory_module
    import server.cli._ch as ch_module

    _harness(tmp_path)
    monkeypatch.setattr(directory_module, "_directory", None)
    seen: list[object] = []

    def connected(command, *, orgs):
        seen.append(directory_module.directory())  # raises DirectoryNotWired if unwired
        return build_metrics(config=_config(), environment={}, setup={}, passes=[], errors=[])

    monkeypatch.setattr(ch_module, "run_connected", connected)
    main(_paths(tmp_path))
    assert len(seen) == 1


def _seeding(*extra: str) -> Config:
    return parse_config(
        [*_REQUIRED, "--sources", "2", "--resources", "2", "--faults", "none", *extra]
    )


@pytest.mark.parametrize(
    ("sources", "registered", "collections", "quota", "refused"),
    [
        (2, 0, 4, 1, ""),  # nothing to seed, nothing to check
        (4, 9000, 4, 2251, ""),  # 1 + 2250 in collection 0
        (4, 9000, 4, 2250, "past its quota of 2250"),
        (5, 9001, 4, 2253, ""),  # 2 + 2251: collection 0 holds the most of both
        (5, 9001, 4, 2252, "past its quota of 2252"),
        (3, 1, 4, 100, "at least one source per collection"),
    ],
)
def test_seeding_stays_within_each_collections_quota(
    sources, registered, collections, quota, refused
):
    argv = [*_REQUIRED, "--sources", str(sources), "--registered", str(registered)]
    config = parse_config(argv)
    if not refused:
        swc.require_seed_room(config, collections, quota)
        return
    with pytest.raises(swc.HarnessError, match=refused):
        swc.require_seed_room(config, collections, quota)


def test_a_run_past_a_collections_quota_is_a_harness_error(tmp_path, monkeypatch):
    from server.settings import settings

    _harness(tmp_path)  # one collection
    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(settings, "knowledge_connected_sources_max_per_namespace", 2000)
    monkeypatch.setattr(settings, "knowledge_connected_sources_max_per_person", 3)
    metrics = asyncio.run(swc._run(parse_config([*_paths(tmp_path), "--registered", "2"]), ["o"]))
    assert validate_metrics(metrics) == []
    assert metrics["harness_errors"] == [
        "HarnessError: a collection would hold 4 sources, past its quota of 3"
        " (LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_NAMESPACE or _PER_PERSON)"
    ]


def _registry(monkeypatch, plans, orgs=("o",)):
    """A recording ClickHouse that holds `plans` as `knowledge.source.worker_register`
    stores them, each in its org of `orgs`, and answers the reads seeding makes from the
    rows inserted so far."""
    from uuid import UUID

    from server.knowledge.domain.mcp_identity import ResourceIdentity
    from server.knowledge.domain.mcp_worker_source import WorkerSourceConfig, encode_worker_source
    from server.knowledge.store import sources as store
    from server.settings import settings
    from tests.unit.ch_fake import RecordingCH

    ch = RecordingCH()

    def stored(*_args):
        return ch.inserted("knowledge_sources")

    def named(_sql, params):
        wanted = (params["org"], params["ns"], params["name"])
        return [r for r in stored() if (r["org"], r["namespace"], r["name"]) == wanted]

    ch.on("AND name = {name:String}", named)
    ch.on("WHERE active ORDER BY org, namespace, name", stored)
    ch.install(monkeypatch)
    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", True)
    for plan in plans:
        c = plan.collection
        # Each collection's source has its own account, profile and mode, so a row bound
        # to the wrong collection's source, or keeping its refresh interval, shows.
        config = WorkerSourceConfig(
            version=1,
            worker_id=UUID(int=3),
            profile_digest=f"{c + 10:x}" * 64,
            approval_generation=7 + c,
            owner_connection_id=UUID(int=40 + c),
            owner_connection_generation=9 + c,
            selection_generation=1 + c,
            mode=plan.mode,
            reader_policy="owner_only",
            interval_seconds=600 if plan.mode == "selected_refresh" else None,
        )
        row = encode_worker_source(
            org=orgs[plan.org],
            namespace=swc.collection_name(c),
            name=plan.name,
            source_id=UUID(int=500 + plan.index),
            owner=f"owner-{plan.org}-{c}",
            config=config,
            selection=tuple(ResourceIdentity(type="resource", id=r) for r in plan.resources),
        )
        asyncio.run(store.insert_worker_registration(row))
    return ch


def test_seeding_writes_live_registrations_through_the_store_writer(monkeypatch):
    from server.knowledge.domain.mcp_worker_source import decode_worker_source, worker_copied
    from server.knowledge.store import sources as store

    plans = plan_sources(2, 2, 2)
    ch = _registry(monkeypatch, plans)
    written: list = []
    real = store.insert_worker_registration

    async def through_the_store(row, **kwargs):
        written.append(row)
        await real(row, **kwargs)

    monkeypatch.setattr(store, "insert_worker_registration", through_the_store)
    counts = asyncio.run(_SEED(_seeding("--registered", "5"), {"collections": 2}, ["o"], plans))
    assert len(written) == 5
    assert (counts["registered"], counts["eligible"]) == (7, 2)
    assert (counts["ineligible"], counts["ineligible_mode"]) == (5, "live")
    assert counts["seeding_seconds"] >= 0
    # Every row as stored, read back by the registry's own row reader and decoder.
    rows = [store._source(r) for r in ch.inserted("knowledge_sources")]
    templates = {p.collection: decode_worker_source(rows[p.index])[0] for p in plans}
    assert templates[1].interval_seconds == 600  # a refresh source's binding is copied too
    seeded = rows[len(plans) :]
    assert [s.name for s in seeded] == [swc.registration_name(j) for j in range(5)]
    assert len({s.source_id for s in seeded}) == 5
    for j, source in enumerate(seeded):
        bound, items = decode_worker_source(source)
        assert source.namespace == swc.collection_name(j % 2) and source.active
        assert source.owner_subject == f"owner-0-{j % 2}"
        assert bound.mode == "live" and bound.interval_seconds is None
        same = {"mode", "interval_seconds"}
        assert bound.model_dump(exclude=same) == templates[j % 2].model_dump(exclude=same)
        expected = [swc.resource_id(plans[j % 2].kind, 2 + j, r) for r in range(2)]
        assert [i.id for i in items] == expected
        assert not worker_copied(source)  # registered, and never copied


def test_seeding_refuses_a_registry_that_holds_other_counts(monkeypatch):
    from server.knowledge.store import sources as store

    plans = plan_sources(2, 2, 2)
    _registry(monkeypatch, plans)

    async def dropped(_row, **_kwargs):
        return None  # a write that never reached the registry

    monkeypatch.setattr(store, "insert_worker_registration", dropped)
    config = _seeding("--registered", "3")
    refused = "^o holds 2 registrations, 2 eligible; planned 5, 2 eligible$"
    with pytest.raises(swc.HarnessError, match=refused):
        asyncio.run(_SEED(config, {"collections": 2}, ["o"], plans))


def test_seeding_without_registrations_still_counts_the_registry(monkeypatch):
    plans = plan_sources(2, 2, 2)
    _registry(monkeypatch, plans)
    counts = asyncio.run(_SEED(_seeding(), {"collections": 2}, ["o"], plans))
    assert (counts["registered"], counts["eligible"], counts["ineligible"]) == (2, 2, 0)


def test_seeding_time_includes_the_count_read_back(monkeypatch):
    from server.knowledge.store import sources as store

    plans = plan_sources(2, 2, 2)
    _registry(monkeypatch, plans)
    scan = store.all_active_sources

    async def slow_scan(**kwargs):
        await asyncio.sleep(0.2)
        return await scan(**kwargs)

    monkeypatch.setattr(store, "all_active_sources", slow_scan)
    counts = asyncio.run(_SEED(_seeding(), {"collections": 2}, ["o"], plans))
    assert counts["seeding_seconds"] >= 0.2


def test_seeding_builds_each_row_only_when_a_writer_takes_it(monkeypatch):
    from server.knowledge.store import sources as store

    plans = plan_sources(2, 2, 2)
    _registry(monkeypatch, plans)
    built: list[int] = []
    real_rows = swc.seed_rows

    def counted_rows(*args):
        for row in real_rows(*args):
            built.append(1)
            yield row

    at_first_write: list[int] = []
    real_insert = store.insert_worker_registration

    async def insert(row, **kwargs):
        at_first_write.append(len(built))
        await real_insert(row, **kwargs)

    monkeypatch.setattr(swc, "seed_rows", counted_rows)
    monkeypatch.setattr(store, "insert_worker_registration", insert)
    counts = asyncio.run(_SEED(_seeding("--registered", "40"), {"collections": 2}, ["o"], plans))
    assert counts["registered"] == 42 and len(built) == 40
    # Each writer holds one row at a time, so no more than one per writer exists yet.
    assert at_first_write[0] <= swc._SEED_CONCURRENCY


def test_the_pass_records_its_source_scan_and_choice(monkeypatch):
    from server.knowledge.app import source_sync
    from server.knowledge.store import sources as store

    async def scan():
        return ["a", "b", "c"]

    async def choose(found):
        return found[:1]

    monkeypatch.setattr(store, "all_active_sources", scan)
    monkeypatch.setattr(source_sync, "_active", choose)
    recorder = swc._Recorder()
    restore = recorder.install_scan()
    try:
        recorder.current = record = PassRecord(index=0, started_s=0.0, seconds=0.0, sources=1)
        # Called as `run_sync` calls them.
        found = asyncio.run(source_sync.store.all_active_sources())
        assert asyncio.run(source_sync._active(found)) == ["a"]
    finally:
        restore()
    assert store.all_active_sources is scan and source_sync._active is choose
    assert (record.scan_rows, record.usable) == (3, 1)
    assert record.scan_seconds >= 0 and record.select_seconds >= 0
    metrics = build_metrics(config=_config(), environment={}, setup={}, passes=[record], errors=[])
    assert validate_metrics(metrics) == []
    assert metrics["passes"][0]["scan"]["rows"] == 3
    assert metrics["passes"][0]["scan"]["usable"] == 1
    assert metrics["totals"]["scan_seconds"]["count"] == 1


def test_the_workflow_passes_registrations_and_the_setup_allowance_through_the_env() -> None:
    workflow = yaml.safe_load(
        (Path(__file__).parents[2] / ".github/workflows/mcp-source-worker-capacity.yml").read_text()
    )
    inputs = workflow[True]["workflow_dispatch"]["inputs"]
    assert inputs["registered"]["default"] == 0
    assert inputs["setup_allowance"]["default"] == SETUP_ALLOWANCE_SECONDS
    [job] = workflow["jobs"].values()
    assert job["env"]["REGISTERED"] == "${{ inputs.registered }}"
    assert job["env"]["SETUP_ALLOWANCE"] == "${{ inputs.setup_allowance }}"
    [measure] = [step for step in job["steps"] if step.get("name") == "Measure"]
    assert '--registered "$REGISTERED"' in measure["run"]
    assert '--setup-allowance "$SETUP_ALLOWANCE"' in measure["run"]
    assert "inputs." not in measure["run"]


def test_a_setup_allowance_leaves_room_for_the_first_pass():
    # The step, less its end margin, the first pass's start margin and one pass bound.
    swc.require_setup_room(4230, 180)
    with pytest.raises(swc.HarnessError, match="at most 4230 s"):
        swc.require_setup_room(4231, 180)
    with pytest.raises(swc.HarnessError, match="at most 3810 s"):
        swc.require_setup_room(3811, 600)


def test_setup_may_run_no_later_than_leaves_one_pass_bound():
    assert swc.setup_limit(900, deadline=5000, now=1000, max_pass_seconds=180) == 900
    # 500 s to the deadline, less one 180 s pass bound and the 30 s start margin.
    assert swc.setup_limit(900, deadline=1500, now=1000, max_pass_seconds=180) == 290


def test_an_allowance_with_no_room_for_a_pass_is_a_harness_error(tmp_path, monkeypatch):
    _harness(tmp_path)

    def long_passes(harness: dict) -> dict:
        on = _copies_on(harness)
        on["loom"]["knowledge_source_sync_max_pass_seconds"] = 600
        return on

    ran: list[str] = []

    async def setup(*_args):
        ran.append("setup")

    monkeypatch.setattr(swc, "_environment", long_passes)
    monkeypatch.setattr(swc, "run_setup", setup)
    config = parse_config([*_paths(tmp_path), "--setup-allowance", "3900", "--passes", "1"])
    metrics = asyncio.run(swc._run(config, ["o"]))
    assert ran == [] and validate_metrics(metrics) == []
    assert metrics["harness_errors"] == [
        "HarnessError: --setup-allowance 3900.0 s leaves no 600.0 s pass before the step ends;"
        " at most 3810.0 s"
    ]


def _slow_seeding(seconds: float):
    async def seeding(*_args):
        await asyncio.sleep(seconds)
        return {}

    return seeding


def test_seeding_time_counts_against_the_setup_allowance(tmp_path, monkeypatch):
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))
    ran: list[str] = []

    async def passes(*_args):
        ran.append("passes")

    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", _stub_setup([], config.out))
    monkeypatch.setattr(swc, "seed_registrations", _slow_seeding(5))
    monkeypatch.setattr(swc, "run_passes", passes)
    metrics = asyncio.run(swc._run(dataclasses.replace(config, setup_allowance=0.05), ["o"]))
    assert ran == [] and metrics["run"]["stopped"] == "setup_time"
    assert metrics["harness_errors"] == ["HarnessError: setup ran past its 0.05 s allowance"]


def test_setup_stops_where_the_step_leaves_one_pass_bound(tmp_path, monkeypatch):
    """The allowance fits the step up front; time spent before setup starts comes off it, so
    setup stops in time for one pass rather than running into the step's own limit."""
    _harness(tmp_path)
    config = parse_config(_paths(tmp_path))
    # One second of setup, the start margin and one 180 s pass bound are all the step holds.
    step = swc.END_MARGIN_SECONDS + swc.PASS_START_MARGIN_SECONDS + 180 + 1.0
    monkeypatch.setattr(swc, "STEP_BUDGET_SECONDS", step)

    class _Clock:
        """Half a second passes between the run's start and setup's."""

        perf_counter = staticmethod(time.perf_counter)

        def __init__(self) -> None:
            self.reads = 0

        def monotonic(self) -> float:
            self.reads += 1
            return time.monotonic() + (0.5 if self.reads > 1 else 0.0)

    ran: list[str] = []

    async def passes(*_args):
        ran.append("passes")

    monkeypatch.setattr(swc, "time", _Clock())
    monkeypatch.setattr(swc, "_environment", _copies_on)
    monkeypatch.setattr(swc, "run_setup", _stub_setup([], config.out))
    monkeypatch.setattr(swc, "seed_registrations", _slow_seeding(0.8))
    monkeypatch.setattr(swc, "run_passes", passes)
    metrics = asyncio.run(swc._run(dataclasses.replace(config, setup_allowance=1.0), ["o"]))
    assert ran == [] and metrics["run"]["stopped"] == "setup_time"
    [error] = metrics["harness_errors"]
    allowed = float(error.removeprefix("HarnessError: setup ran past its ").split()[0])
    assert 0 < allowed < 0.6


def test_a_setup_at_its_cap_still_leaves_the_first_pass_room_to_start(tmp_path, monkeypatch):
    """A setup that ends just inside the largest allowance the step takes, then the steps
    before the first pass (the setup document, the sync hooks, the worker runtime and a slow
    first stats read): the real pass loop still starts a pass."""
    import contextlib

    from server.knowledge.app import mcp_worker_runtime, source_sync
    from server.settings import settings

    config = parse_config([*_paths(tmp_path), "--passes", "1", "--pass-interval", "0"])
    max_pass = 0.5
    monkeypatch.setattr(swc, "END_MARGIN_SECONDS", 0.125)
    monkeypatch.setattr(swc, "PASS_START_MARGIN_SECONDS", 0.375)
    # Room for a 1 s allowance and nothing more.
    monkeypatch.setattr(swc, "STEP_BUDGET_SECONDS", 0.125 + 0.375 + max_pass + 1.0)
    monkeypatch.setattr(settings, "knowledge_source_sync_max_pass_seconds", max_pass)
    (tmp_path / "harness.json").write_text(
        json.dumps(
            {
                "orgs": ["o"],
                "collections": 1,
                "faults_file": str(tmp_path / "faults.json"),
                "routes_file": str(tmp_path / "routes.json"),
                "stats_url": "http://127.0.0.1:9/stats",
                "worker": {},
            }
        )
    )

    def environment(harness: dict) -> dict:
        on = _copies_on(harness)
        on["loom"]["knowledge_source_sync_max_pass_seconds"] = max_pass
        return on

    stats_reads: list[int] = []

    async def stats(_client, _url):
        stats_reads.append(1)
        if len(stats_reads) == 1:
            await asyncio.sleep(0.25)  # the read before the first pass is slow
        return {"counts": {}, "duration_ms": {}}

    async def sync(**_kwargs):
        return SimpleNamespace(errors=[])

    @contextlib.asynccontextmanager
    async def runtime(_routes):
        yield

    swc.require_setup_room(1.0, max_pass)
    with pytest.raises(swc.HarnessError):
        swc.require_setup_room(1.01, max_pass)
    monkeypatch.setattr(swc, "_environment", environment)
    monkeypatch.setattr(swc, "run_setup", _stub_setup([], config.out))
    monkeypatch.setattr(swc, "seed_registrations", _slow_seeding(0.9))
    monkeypatch.setattr(swc, "_worker_stats", stats)
    monkeypatch.setattr(source_sync, "run_sync", sync)
    monkeypatch.setattr(mcp_worker_runtime, "source_worker_runtime", runtime)
    metrics = asyncio.run(swc._run(dataclasses.replace(config, setup_allowance=1.0), ["o"]))
    assert metrics["harness_errors"] == []
    assert metrics["run"]["stopped"] == "" and metrics["run"]["passes_run"] == 1


# --- several orgs ----------------------------------------------------------------------

_ORGS = ["org-a", "org-b", "org-c"]


def _org_harness(collections: int = 2) -> dict:
    """`harness.json` as the fixture writes it for three orgs."""
    accounts = [
        {
            "org": org,
            "collection": c,
            "owner": f"owner-{k}-{c}",
            "kind": kind,
            "connection_id": f"conn-{k}-{c}-{kind}",
        }
        for k, org in enumerate(_ORGS)
        for c in range(collections)
        for kind in swc.KINDS
    ]
    return {
        "orgs": list(_ORGS),
        "collections": collections,
        "worker_id": "w",
        "profiles": {"resource": "dr", "mapped": "dm"},
        "accounts": accounts,
    }


def test_sources_spread_round_robin_over_the_orgs_each_laid_out_as_one_org():
    plans = plan_sources(12, 1, 2, orgs=3)
    assert [p.org for p in plans] == [0, 1, 2] * 4
    one = [(p.mode, p.kind, p.collection) for p in plan_sources(4, 1, 2)]
    for k in range(3):
        assert [(p.mode, p.kind, p.collection) for p in plans if p.org == k] == one
    assert len({rid for p in plans for rid in p.resources}) == 12
    # One org is the layout without orgs.
    assert plan_sources(8, 3, 2, orgs=1) == plan_sources(8, 3, 2)
    assert {p.org for p in plan_sources(8, 3, 2)} == {0}


@pytest.mark.parametrize(
    ("sources", "registered", "quota", "refused"),
    [
        # Three orgs of two collections: six collections in all.
        (12, 600, 102, ""),  # 2 + 100 in the first collection of the first org
        (12, 600, 101, "past its quota of 101"),
        (13, 601, 104, ""),  # 3 + 101: that collection holds the most of both
        (13, 601, 103, "past its quota of 103"),
        (5, 1, 100, "2 in each of 3 orgs"),  # one org's collection would have no source
    ],
)
def test_seeding_room_counts_each_orgs_collections(sources, registered, quota, refused):
    argv = [*_REQUIRED, "--sources", str(sources), "--registered", str(registered)]
    config = parse_config(argv)
    if not refused:
        swc.require_seed_room(config, 2, quota, 3)
        return
    with pytest.raises(swc.HarnessError, match=refused):
        swc.require_seed_room(config, 2, quota, 3)


def _profiles_offered() -> httpx.Response:
    offered = [
        {
            "worker_id": "w",
            "profile_digest": digest,
            "provisioned_modes": ["live", "snapshot", "selected_refresh"],
            "approval_generation": 1,
        }
        for digest in ("dr", "dm")
    ]
    return httpx.Response(200, json={"profiles": offered})


def _setup_calls(monkeypatch, harness: dict, plans: list) -> tuple[dict, list]:
    """Run `run_setup` against a recording server; the identities it seeds by org, and
    each call as (op, org, bearer, body). A bearer reads `subject@org`."""
    seeded: dict[str, list[str]] = {}

    async def identities(org, subjects):
        seeded[org] = subjects

    monkeypatch.setattr(swc, "_seed_identities", identities)
    monkeypatch.setattr(swc, "_bearer", lambda subject, org, _ns, _role: f"{subject}@{org}")
    calls: list[tuple[str, str, str, dict]] = []

    def answer(request: httpx.Request) -> httpx.Response:
        op, body = request.url.path.removeprefix("/v1/"), json.loads(request.content)
        bearer = request.headers["authorization"].removeprefix("Bearer ")
        calls.append((op, body["org"], bearer, body))
        if op == "knowledge.source.worker_profiles":
            return _profiles_offered()
        if op == "knowledge.source.worker_preview":
            return httpx.Response(200, json={"fingerprint": "f", "evidence": "e"})
        return httpx.Response(200, json={})

    config = parse_config([*_REQUIRED, "--sources", str(len(plans)), "--faults", "none"])

    async def go():
        transport = httpx.MockTransport(answer)
        async with httpx.AsyncClient(base_url="http://loom", transport=transport) as client:
            await swc.run_setup(config, harness, harness["orgs"], plans, client)

    asyncio.run(go())
    return seeded, calls


def test_setup_runs_in_each_org_as_its_own_admin_and_owners(monkeypatch):
    harness = _org_harness()
    plans = plan_sources(12, 1, 2, orgs=3)
    seeded, calls = _setup_calls(monkeypatch, harness, plans)
    admins = [swc.admin_name(k) for k in range(3)]
    assert len(set(admins)) == 3 and admins[0] == "capacity-admin"
    assert seeded == {
        org: [admins[k], f"owner-{k}-0", f"owner-{k}-1"] for k, org in enumerate(_ORGS)
    }
    by_admin = {
        "collection.create",
        "grants.create",
        "knowledge.source.worker_profiles",
        "knowledge.source.worker_approve",
    }
    collection_of = {swc.collection_name(c): c for c in range(2)}
    for k, org in enumerate(_ORGS):
        mine = [call for call in calls if call[1] == org]
        created = [body["namespace"] for op, _, _, body in mine if op == "collection.create"]
        assert created == [swc.collection_name(0), swc.collection_name(1)]
        approved = [op for op, *_ in mine if op == "knowledge.source.worker_approve"]
        assert len(approved) == 2 * len(swc.KINDS)
        for op, _, bearer, body in mine:
            owner = f"owner-{k}-{collection_of[body['namespace']]}"
            assert bearer == f"{admins[k] if op in by_admin else owner}@{org}"
        enrolled = {b["connection_id"] for op, _, _, b in mine if op.endswith("worker_enroll")}
        assert enrolled == {a["connection_id"] for a in harness["accounts"] if a["org"] == org}
    registered = [call for call in calls if call[0] == "knowledge.source.worker_register"]
    assert [body["name"] for *_, body in registered] == [p.name for p in plans]
    for plan, (_, org, _, body) in zip(plans, registered, strict=True):
        k = plan.index % 3
        assert org == _ORGS[k]
        assert body["namespace"] == swc.collection_name(plan.collection)
        assert body["connection_id"] == f"conn-{k}-{plan.collection}-{plan.kind}"


def test_setup_refuses_an_org_without_an_account_per_collection_and_profile(monkeypatch):
    harness = _org_harness()
    harness["accounts"] = [
        a for a in harness["accounts"] if a["connection_id"] != "conn-1-1-mapped"
    ]
    with pytest.raises(swc.HarnessError, match="in org-b"):
        _setup_calls(monkeypatch, harness, plan_sources(12, 1, 2, orgs=3))


def test_seeding_spreads_registrations_over_the_orgs_and_counts_each(monkeypatch):
    from server.knowledge.domain.mcp_worker_source import worker_copied
    from server.knowledge.store import sources as store

    plans = plan_sources(6, 2, 2, orgs=3)
    ch = _registry(monkeypatch, plans, tuple(_ORGS))
    config = _seeding("--sources", "6", "--registered", "7")
    counts = asyncio.run(_SEED(config, {"collections": 2}, _ORGS, plans))
    assert (counts["registered"], counts["eligible"]) == (13, 6)
    assert counts["by_org"] == {
        "org-a": {"registered": 5, "eligible": 2},  # registrations 0, 3 and 6
        "org-b": {"registered": 4, "eligible": 2},
        "org-c": {"registered": 4, "eligible": 2},
    }
    rows = [store._source(r) for r in ch.inserted("knowledge_sources")]
    by_name = {s.name: s for s in rows[len(plans) :]}
    assert set(by_name) == {swc.registration_name(j) for j in range(7)}
    for j in range(7):
        source, k, c = by_name[swc.registration_name(j)], j % 3, (j // 3) % 2
        assert (source.org, source.namespace) == (_ORGS[k], swc.collection_name(c))
        # The binding copied is that of the first source in the same org's collection.
        assert source.owner_subject == f"owner-{k}-{c}"
        assert not worker_copied(source)


def test_seeding_refuses_registrations_that_land_in_another_org(monkeypatch):
    from server.knowledge.store import sources as store

    plans = plan_sources(6, 2, 2, orgs=3)
    _registry(monkeypatch, plans, tuple(_ORGS))
    real = store.insert_worker_registration

    async def all_in_the_first_org(row, **kwargs):
        await real(dataclasses.replace(row, org=_ORGS[0]), **kwargs)

    monkeypatch.setattr(store, "insert_worker_registration", all_in_the_first_org)
    config = _seeding("--sources", "6", "--registered", "3")
    # The totals are the planned ones; only the counts by org show the misplaced rows.
    with pytest.raises(swc.HarnessError, match="org-a holds 5 registrations, 2 eligible"):
        asyncio.run(_SEED(config, {"collections": 2}, _ORGS, plans))


def test_each_pass_counts_its_listing_by_org(tmp_path):
    plans = plan_sources(3, 1, 1, orgs=2)
    recorder = swc._Recorder()

    async def sync():
        now = datetime.now(UTC).isoformat()
        for plan in plans[:2]:  # the first source of each org lists; the third never does
            recorder.listed[plan.name] = now
            recorder.current.turns.append(TurnRecord(plan.name, "ok", False, 0, 0, 0.1))
        return SimpleNamespace(errors=[])

    loop = _loop(tmp_path, recorder, sync, plans, orgs=("org-a", "org-b"))
    _, [record] = _drive(tmp_path, 1, loop, plans)
    assert swc.pass_metrics(record)["listing"]["by_org"] == {
        "org-a": {"served": 1, "unserved": 0, "never": 1},
        "org-b": {"served": 1, "unserved": 0, "never": 0},
    }


def test_an_org_with_no_source_still_counts_its_listing_as_zeros(tmp_path):
    plans = plan_sources(2, 1, 1, orgs=3)  # fewer sources than orgs: org-c holds none
    recorder = swc._Recorder()

    async def sync():
        recorder.listed[plans[0].name] = datetime.now(UTC).isoformat()
        for plan in plans:
            recorder.current.turns.append(TurnRecord(plan.name, "ok", False, 0, 0, 0.1))
        return SimpleNamespace(errors=[])

    loop = _loop(tmp_path, recorder, sync, plans, orgs=tuple(_ORGS))
    _, [record] = _drive(tmp_path, 1, loop, plans)
    assert swc.pass_metrics(record)["listing"]["by_org"] == {
        "org-a": {"served": 1, "unserved": 0, "never": 0},
        "org-b": {"served": 0, "unserved": 0, "never": 1},
        "org-c": {"served": 0, "unserved": 0, "never": 0},
    }


def test_the_harness_orgs_are_one_to_sixteen_distinct_names():
    assert swc.harness_orgs({"orgs": ["a", "b"]}) == ["a", "b"]
    for orgs in ([], ["a", "a"], [""], "a", [f"o{k}" for k in range(swc.MAX_ORGS + 1)]):
        with pytest.raises(ValueError):
            swc.harness_orgs({"orgs": orgs})


def test_main_connects_declaring_every_org_of_the_harness(tmp_path, monkeypatch):
    import server.cli._ch as ch_module

    _harness(tmp_path)
    harness = json.loads((tmp_path / "harness.json").read_text())
    (tmp_path / "harness.json").write_text(json.dumps({**harness, "orgs": _ORGS}))
    declared: list[tuple[str, ...]] = []

    def connected(_command, *, orgs):
        declared.append(orgs)
        return build_metrics(config=_config(), environment={}, setup={}, passes=[], errors=[])

    monkeypatch.setattr(ch_module, "run_connected", connected)
    main(_paths(tmp_path))
    assert declared == [tuple(_ORGS)]


def test_the_workflow_passes_the_org_count_to_the_fixture_through_the_env() -> None:
    workflow = yaml.safe_load(
        (Path(__file__).parents[2] / ".github/workflows/mcp-source-worker-capacity.yml").read_text()
    )
    inputs = workflow[True]["workflow_dispatch"]["inputs"]
    assert inputs["orgs"]["default"] == 1  # one org unless a dispatch asks for more
    [job] = workflow["jobs"].values()
    assert job["env"]["ORGS"] == "${{ inputs.orgs }}"
    [prepare] = [s for s in job["steps"] if s.get("name", "").startswith("Prepare the worker")]
    assert '--orgs "$ORGS"' in prepare["run"]
    assert "inputs." not in prepare["run"]
