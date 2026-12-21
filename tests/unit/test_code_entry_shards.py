"""In Postgres mode every workers pod runs the code workers that read an entry's mirror
over the code entries it owns: the rendezvous winner of an entry's mirror among the pods
whose presence row was renewed within `code_shard_grace_s`. A pod that does not lead
starts only those workers, which run while it does not stand aside, whatever the workers
lease says, and resume at its own cursor. A pod keeps only its shard's mirrors, and those
of an entry a run here still works on. The pods of a forming cell join before their
warm-ups. Of the PR history pass, each pod syncs its own entries, each under its lease,
and only the leader walks history.
ClickHouse-only, and an operator command in a workers pod, run every entry and send no
statement for it (server/code/app/index/shards.py)."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import os
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterator
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from server.code.app.index import compiler_tier, entry_lock, mirrors, repo_registry, shards
from server.code.app.index import ingest_pass as ingest_worker
from server.code.workers.scip_py_delta import CodeScipPyDeltaResult
from server.core import election_fence, leases, pg
from server.observability import metrics_gauges
from server.settings import settings
from server.workers import leader, pass_context, status_store
from server.workers import supervisor as sup
from server.workers.registry import WorkerSpec
from tests.unit.claims_fake import FakeLeaseRows, install_lease_rows, lease_rows
from tests.unit.code_fixtures import repo_config
from tests.unit.test_code_ingest_pass_budget import _cfg, _Clock, _wire_run
from tests.unit.test_code_tier_round_robin import _ingest_plans, _StateRepo

PODS = ("loom-workers-0", "loom-workers-1", "loom-workers-2")
GRACE_S = 600
FORMING_S = 300


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    shards._reset_for_tests()
    monkeypatch.setattr(settings, "code_shard_grace_s", GRACE_S)
    monkeypatch.setattr(settings, "code_shard_forming_s", FORMING_S)
    yield
    shards._reset_for_tests()


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> FakeLeaseRows:
    """A workers pod in Postgres mode, with the three pods' presence rows renewed now."""
    rows = lease_rows(monkeypatch)
    monkeypatch.setattr(leader, "runs_shards", lambda: True)
    for pod in PODS:
        rows.seed(shards.MEMBER_PREFIX + pod, f"{pod}:1")
    return rows


def _on(monkeypatch: pytest.MonkeyPatch, pod: str) -> None:
    monkeypatch.setattr(shards, "host", lambda: pod)


def _repos(count: int = 12, branches: int = 2) -> list[Any]:
    """`count` repositories of `branches` branches each; a repository's branches share
    its mirror."""
    return [
        repo_config(org="o", namespace=f"code-r{r}-b{b}", git_dir=f"/repos/o__r{r}.git")
        for r in range(count)
        for b in range(branches)
    ]


async def _owners(monkeypatch: pytest.MonkeyPatch, entries: list[Any]) -> dict[str, list[str]]:
    """Each pod's `owned` view of `entries`."""
    out = {}
    for pod in (*PODS, "loom-workers-3"):
        _on(monkeypatch, pod)
        out[pod] = [c.namespace for c in await shards.owned(entries)]
    return out


# ---------------------------------------------------------------------------
# ownership
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_with_three_ready_pods_each_entry_has_one_owner_and_branches_share_it(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    entries = _repos()
    owners = await _owners(monkeypatch, entries)
    held = [ns for pod in PODS for ns in owners[pod]]
    assert sorted(held) == sorted(c.namespace for c in entries), "one owner each"
    assert all(owners[pod] for pod in PODS), "every pod owns some"
    assert owners["loom-workers-3"] == [], "a pod with no presence row owns nothing"
    for pod in PODS:
        repos = {ns.split("-b")[0] for ns in owners[pod]}
        assert len(owners[pod]) == 2 * len(repos), "a repository's branches stay together"


@pytest.mark.asyncio
async def test_a_pod_past_the_grace_owns_nothing_and_only_its_entries_move(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    entries = _repos()
    before = await _owners(monkeypatch, entries)
    table.age(shards.MEMBER_PREFIX + PODS[2], GRACE_S + 1)
    after = await _owners(monkeypatch, entries)
    assert after[PODS[2]] == []
    for pod in PODS[:2]:
        assert set(before[pod]) <= set(after[pod]), "the others keep what they had"
    assert sorted(after[PODS[0]] + after[PODS[1]]) == sorted(c.namespace for c in entries)


@pytest.mark.asyncio
async def test_a_restart_within_the_grace_moves_no_entry(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    entries = _repos()
    before = await _owners(monkeypatch, entries)
    name = shards.MEMBER_PREFIX + PODS[1]
    # Its process stopped five minutes ago: the row is past its TTL, inside the grace.
    table.age(name, 300)
    assert not table.live(name)
    assert await _owners(monkeypatch, entries) == before
    # The restarted process takes the row back once its warm-up is done.
    assert await leases.take(name, ttl_s=60, holder=f"{PODS[1]}:2") is not None
    assert await _owners(monkeypatch, entries) == before


@pytest.mark.asyncio
async def test_clickhouse_only_owns_every_entry_and_sends_no_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = install_lease_rows(monkeypatch)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    _workers_pod(monkeypatch)
    leader.serve_shards()
    entries = _repos(3)
    assert not leader.runs_shards()
    assert await shards.owned(entries) == entries
    assert await shards.owned_namespaces([("o", "code-r0-b0")]) == [("o", "code-r0-b0")]
    assert await shards.kept(entries) == entries
    assert await shards.long_unkept(entries) == []
    assert await shards.heirs(entries) is None
    with shards.running(entries):
        assert not shards._running
    assert shards.start_presence() is None
    assert rows.sent == []


def _workers_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(leader, "_SHARDS", False)  # restored after the test
    monkeypatch.setattr(settings, "serves_traffic", False)
    monkeypatch.setattr(settings, "deployment", True)
    monkeypatch.setattr(settings, "background_workers", "auto")
    monkeypatch.setattr(settings, "workers_process", "inline")


def test_only_the_lifespan_of_a_postgres_workers_pod_runs_shards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _workers_pod(monkeypatch)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    # An operator command in the pod inherits its environment and runs no lifespan.
    assert not leader.runs_shards()
    leader.serve_shards()
    assert leader.runs_shards()
    for name, value in (
        ("serves_traffic", True),
        ("workers_process", "child"),
        ("background_workers", "on"),
    ):
        with monkeypatch.context() as m:
            m.setattr(settings, name, value)
            leader.serve_shards()
            assert not leader.runs_shards(), name
    monkeypatch.setattr(pg, "enabled", lambda: False)
    leader.serve_shards()
    assert not leader.runs_shards()


@pytest.mark.asyncio
async def test_an_operator_tier_run_in_a_workers_pod_runs_every_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`kubectl exec sts/loom-workers -- loom code scip-delta` runs no lifespan, so its
    pass is not limited to the pod's shard and asks Postgres for no member."""
    rows = install_lease_rows(monkeypatch)
    _workers_pod(monkeypatch)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    entries = _repos(3)
    assert await shards.owned(entries) == entries
    assert rows.sent == []


def test_the_code_workers_that_read_an_entrys_mirror_and_the_source_sync_are_sharded() -> None:
    from server.workers.registry import _WORKERS

    assert {w.name for w in _WORKERS if w.sharded} == {
        "knowledge_source_sync",
        "code_ingest",
        "code_scip_delta",
        "code_scip_ts_delta",
        "code_scip_py_delta",
        "code_scip_go_delta",
        "code_scip_jvm_delta",
        "code_scip_full",
        "memory_code_links",
        "code_doc_anchors",
        "code_pr_history",
        "code_backport_gaps",
        "code_coverage_notify",
        "ontology_code_refs",
    }


# ---------------------------------------------------------------------------
# the passes run their shard
# ---------------------------------------------------------------------------


def _mine(monkeypatch: pytest.MonkeyPatch, *namespaces: str) -> None:
    """This workers pod owns `namespaces` alone."""

    async def owned(entries: list[Any]) -> list[Any]:
        return [c for c in entries if c.namespace in namespaces]

    monkeypatch.setattr(leader, "runs_shards", lambda: True)
    monkeypatch.setattr(shards, "owned", owned)


@pytest.mark.asyncio
async def test_a_tier_pass_runs_only_its_shards_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    _mine(monkeypatch, "code-b")
    monkeypatch.setattr(compiler_tier, "pg", SimpleNamespace(enabled=lambda: False))
    ran: list[str] = []

    async def run_repo(repo: Any, cfg: Any, result: Any) -> None:
        ran.append(cfg.namespace)
        assert dict(shards._running) == {shards.mirror_key(cfg): 1}, "the sweep keeps it"

    entries = [
        repo_config(org="o", namespace=n, git_dir=f"/repos/{n}.git")
        for n in ("code-a", "code-b", "code-c")
    ]
    pass_context.begin("code_scip_py_delta")
    try:
        with (
            patch("server.code.store.index.CodeRepo", return_value=_StateRepo()),
            patch("server.code.domain.index.repos.configured_repos", return_value=entries),
            patch.object(compiler_tier, "worker_owns", AsyncMock(return_value=True)),
        ):
            await compiler_tier.run_tier(
                "code_scip_py_delta",
                "python",
                "scip_commit_py",
                CodeScipPyDeltaResult(),
                run_repo,
            )
    finally:
        pass_context.clear()
    assert ran == ["code-b"]
    assert not shards._running


def test_an_ingest_pass_runs_only_its_shards_entries_and_a_refresh_any(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a, b = _cfg("code-a"), _cfg("code-b")
    order = _wire_run(monkeypatch, [a, b], _ingest_plans(a, b), _Clock())
    monkeypatch.setattr(
        ingest_worker,
        "selected_repos",
        lambda org="", namespace="": [c for c in (a, b) if namespace in ("", c.namespace)],
    )
    monkeypatch.setattr(ingest_worker, "pg", SimpleNamespace(enabled=lambda: False))
    _mine(monkeypatch, "code-b")
    asyncio.run(ingest_worker.run_pass())
    assert [step for step in order if step.startswith("commits:")] == ["commits:code-b"]
    order.clear()
    asyncio.run(ingest_worker.run_pass("o", "code-a"))
    assert [step for step in order if step.startswith("commits:")] == ["commits:code-a"]


def test_a_postgres_ingest_pass_keeps_the_mirrors_it_serves_until_it_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a, b = _cfg("code-a", git_dir="/repos/a.git"), _cfg("code-b", git_dir="/repos/b.git")
    _wire_run(monkeypatch, [a, b], _ingest_plans(a, b), _Clock())
    _mine(monkeypatch, "code-a", "code-b")
    seen: list[dict[str, int]] = []
    run_repo = ingest_worker._run_repo

    async def commits(cfg: Any, result: Any, budget: Any = None) -> Any:
        seen.append(dict(shards._running))
        return await run_repo(cfg, result, budget)

    class _Held:
        name, held, lost = "code_refresh", True, False

        async def release(self) -> None:
            return None

    @contextlib.asynccontextmanager
    async def leased(repos: list[Any], result: Any) -> AsyncIterator[dict[Any, Any]]:
        yield {(c.org, c.namespace): _Held() for c in repos}

    monkeypatch.setattr(ingest_worker, "_run_repo", commits)
    monkeypatch.setattr(ingest_worker, "_refresh_leases", leased)
    monkeypatch.setattr(ingest_worker, "pg", SimpleNamespace(enabled=lambda: True))
    asyncio.run(ingest_worker.run_pass())
    assert seen == [{"/repos/a.git": 1, "/repos/b.git": 1}] * 2
    assert not shards._running


# ---------------------------------------------------------------------------
# the supervisor on a workers pod
# ---------------------------------------------------------------------------


async def _until(check: Callable[[], bool], timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not check():
        assert time.monotonic() < deadline, "timed out"
        await asyncio.sleep(0.01)


class _StaleLease:
    """A workers lease this process does not hold."""

    held, reason, error, given_up = False, "held by another process", "", ""

    def remaining_s(self) -> float:
        return 0.0

    def fresh(self) -> bool:
        return False

    def term(self) -> election_fence.Term:
        return election_fence.NO_TERM


@pytest.fixture
def pod(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[bool]]:
    """A workers pod that does not lead, with one sharded and one leader-only worker; each
    pass records whether a stop was requested."""
    passes: dict[str, list[bool]] = {"code": [], "other": []}

    def _pass(name: str) -> Callable[[], Any]:
        async def run() -> None:
            passes[name].append(pass_context.stop_requested())

        return run

    async def _no_stagger(_spec: Any) -> Any:
        return 0.0, sup.LoopState()

    async def _drained() -> None:
        return None

    monkeypatch.setattr(leader, "runs_shards", lambda: True)
    monkeypatch.setattr(leader, "_CURRENT", _StaleLease())
    monkeypatch.setattr(leader, "stand_aside_reason", lambda: "")
    monkeypatch.setattr(sup, "_begin_loop", _no_stagger)
    monkeypatch.setattr(sup, "_STALE_LEASE_RECHECK_SECONDS", 0.01)
    monkeypatch.setattr(status_store, "drain", _drained)
    monkeypatch.setattr(sup, "_record_status_row", lambda *a, **k: None)
    monkeypatch.setattr(
        sup,
        "enabled_workers",
        lambda: [
            WorkerSpec("code", 0.01, _pass("code"), sharded=True),
            WorkerSpec("other", 0.01, _pass("other")),
        ],
    )
    return passes


@pytest.mark.asyncio
async def test_a_workers_pod_that_does_not_lead_runs_only_the_sharded_workers(
    pod: dict[str, list[bool]],
) -> None:
    s = sup.WorkerSupervisor()
    s.start_all(sharded_only=True)
    await _until(lambda: len(pod["code"]) >= 2)
    assert [t.get_name() for t in s._tasks] == ["loom-worker:code"]
    assert pod["other"] == []
    assert not any(pod["code"]), "a stale workers lease stops no sharded pass"
    await s.stop_all(drain_timeout_s=1)


@pytest.mark.asyncio
async def test_a_lost_lease_stops_the_leaders_workers_and_keeps_the_sharded_ones(
    monkeypatch: pytest.MonkeyPatch, pod: dict[str, list[bool]]
) -> None:
    monkeypatch.setattr(leader, "_CURRENT", None)  # the lease is held: every worker runs
    s = sup.WorkerSupervisor()
    s.start_all()
    await _until(lambda: bool(pod["code"]) and bool(pod["other"]))
    code_task = next(t for t in s._tasks if t.get_name() == "loom-worker:code")
    await s.stop_all(drain_timeout_s=1, keep_sharded=True)
    assert not code_task.done()
    ran = len(pod["code"])
    await _until(lambda: len(pod["code"]) > ran)
    # The lease again: the sharded worker is not started twice.
    s.start_all()
    assert [t.get_name() for t in s._tasks].count("loom-worker:code") == 1
    assert next(t for t in s._tasks if t.get_name() == "loom-worker:code") is code_task
    await s.stop_all(drain_timeout_s=1)
    assert code_task.done()


@pytest.mark.asyncio
async def test_a_sharded_pass_stops_when_the_pod_stands_aside(
    monkeypatch: pytest.MonkeyPatch, pod: dict[str, list[bool]]
) -> None:
    aside = [""]
    monkeypatch.setattr(leader, "stand_aside_reason", lambda: aside[0])
    spec = WorkerSpec("code", 1, AsyncMock(), sharded=True)
    assert sup._lease_fresh(spec)
    assert not sup._lease_fresh(WorkerSpec("other", 1, AsyncMock()))
    pass_context.begin("code", sharded=True)
    try:
        assert not pass_context.stop_requested()
        aside[0] = "configuration differs from the deployment's"
        assert pass_context.stop_requested()
        assert not sup._lease_fresh(spec)
    finally:
        pass_context.clear()


def test_clickhouse_only_a_sharded_worker_follows_the_workers_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(leader, "_CURRENT", _StaleLease())
    assert not sup._lease_fresh(WorkerSpec("code_ingest", 1, AsyncMock(), sharded=True))


# ---------------------------------------------------------------------------
# presence
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_pod_joins_after_its_warm_up_keeps_its_row_through_a_drain_and_leaves_aside(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    from server.core import readiness

    monkeypatch.setattr(shards, "_PRESENCE_CHECK_S", 0.01)
    monkeypatch.setattr(settings, "code_intel_enabled", True)
    me = "loom-workers-3"
    _on(monkeypatch, me)
    name = shards.MEMBER_PREFIX + me
    aside, draining = [""], [False]
    monkeypatch.setattr(leader, "stand_aside_reason", lambda: aside[0])
    monkeypatch.setattr(readiness, "draining", lambda: draining[0])
    task = shards.start_presence()
    assert task is not None
    try:
        await asyncio.sleep(0.05)
        assert table.holder(name) is None, "not before the warm-up"
        shards.warmed()
        await _until(lambda: table.live(name))
        assert me in await shards.members()
        draining[0], aside[0] = True, "this process is draining"
        await asyncio.sleep(0.05)
        assert table.live(name), "a drain is a restart: the row stays"
        draining[0], aside[0] = False, "configuration differs from the deployment's"
        await _until(lambda: table.holder(name) is None)
        assert me not in await shards.members()
        aside[0] = ""
        await _until(lambda: table.live(name))
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


# ---------------------------------------------------------------------------
# mirrors follow the shard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_mirror_not_kept_for_the_grace_is_dropped_and_one_kept_again_is_not(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    entries = _repos(6, 1)
    _on(monkeypatch, PODS[0])
    mine = {c.namespace for c in await shards.kept(entries)}
    others = [c for c in entries if c.namespace not in mine]
    assert mine and others
    now = [1000.0]
    monkeypatch.setattr(shards, "time", SimpleNamespace(monotonic=lambda: now[0]))
    assert await shards.long_unkept(entries) == []
    now[0] += GRACE_S - 1
    assert await shards.long_unkept(entries) == []
    now[0] += 1
    assert await shards.long_unkept(entries) == others
    # Pod 1 leaves: pod 0 keeps some of its mirrors again, and their clock starts over.
    table.age(shards.MEMBER_PREFIX + PODS[1], GRACE_S + 1)
    regained = {c.namespace for c in await shards.kept(entries)} - mine
    assert regained
    assert {c.namespace for c in await shards.long_unkept(entries)} == {
        c.namespace for c in others
    } - regained


@pytest.mark.asyncio
async def test_the_sweep_removes_the_mirror_and_checkouts_of_an_entry_not_kept(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    from server.code.domain.index import repos
    from server.code.store import index as store

    root = tmp_path / "repos"
    monkeypatch.setattr(settings, "code_repos_root", str(root))
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    kept = repo_config(
        org="o",
        namespace="code-kept",
        git_dir=str(root / "o__kept.git"),
        scip_checkout_dir=str(root / "checkout-code-kept"),
    )
    # The entry of a registry row: the row names the same mirror and checkout. Its remote
    # decides its repository's key: the port is in the key and not in the name.
    row = {
        "org": "o",
        "namespace": "code-gone",
        "repo": "git.example/acme/gone",
        "git_remote": "https://git.example:8443/acme/gone.git",
        "active": True,
    }
    gone = repo_registry.row_to_config(row)
    for path in (kept.git_dir, gone.git_dir, kept.scip_checkout_dir, gone.scip_checkout_dir):
        os.makedirs(path)
        os.utime(path, (time.time() - 3600, time.time() - 3600))
    os.makedirs(gone.scip_checkout_dir + ".python")
    os.utime(gone.scip_checkout_dir + ".python", (time.time() - 3600, time.time() - 3600))

    class _Repo:
        async def registry_rows(self) -> list[dict[str, Any]]:
            return [row]

    async def long_unkept(entries: list[Any]) -> list[Any]:
        return [c for c in entries if c.namespace == "code-gone"]

    monkeypatch.setattr(store, "CodeRepo", _Repo)
    monkeypatch.setattr(repos, "configured_repos", lambda: [kept, gone])
    monkeypatch.setattr(repos, "config_error_count", lambda: 0)
    monkeypatch.setattr(shards, "long_unkept", long_unkept)
    removed = {os.path.basename(p) for p in await mirrors.sweep()}
    checkout = os.path.basename(gone.scip_checkout_dir)
    assert removed == {os.path.basename(gone.git_dir), checkout, f"{checkout}.python"}


@pytest.mark.asyncio
async def test_the_warm_up_clones_only_the_shards_mirrors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.domain.index import repos
    from server.code.store import index as store

    entries = [
        repo_config(
            org="o",
            namespace=f"code-{n}",
            git_dir=f"/nowhere/o__{n}.git",
            git_remote=f"https://github.com/o/{n}.git",
        )
        for n in ("a", "b")
    ]

    class _Repo:
        async def get_state(self, org: str, ns: str, key: str) -> str:
            return "h" * 40

    async def kept(cfgs: list[Any]) -> list[Any]:
        return [c for c in cfgs if c.namespace == "code-b"]

    async def nothing() -> None:
        return None

    monkeypatch.setattr(store, "CodeRepo", _Repo)
    monkeypatch.setattr(repos, "configured_repos", lambda: entries)
    monkeypatch.setattr(mirrors.repo_registry, "refresh_db_repos", nothing)
    monkeypatch.setattr(settings, "code_history_clone_on_read", True)
    monkeypatch.setattr(shards, "kept", kept)
    assert [c.namespace for c in await mirrors._clone_candidates()] == ["code-b"]


def _write_packs(git_dirs: Any, size: int) -> None:
    """One pack of `size` bytes in each mirror."""
    for git_dir in git_dirs:
        os.makedirs(os.path.join(git_dir, "objects", "pack"))
        with open(os.path.join(git_dir, "objects", "pack", "p.pack"), "wb") as f:
            f.write(b"x" * size)


@pytest.mark.asyncio
async def test_the_mirror_gauge_shares_the_used_disk_out_by_heir(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows, tmp_path: Any
) -> None:
    """The used bytes count the checkouts and unswept mirrors too; a root no clone has
    made yet is measured on the disk it will be on, its nearest directory's."""
    monkeypatch.setattr(metrics_gauges, "_code_mirror_bytes", {})
    monkeypatch.setattr(metrics_gauges, "_code_mirror_disk", None)
    monkeypatch.setattr(settings, "code_repos_root", str(tmp_path / "self"))
    entries = [
        repo_config(org="o", namespace=f"code-r{r}", git_dir=str(tmp_path / f"o__r{r}.git"))
        for r in range(48)  # enough that this pod wins some, whatever `tmp_path` is
    ]
    _on(monkeypatch, PODS[0])
    heirs = await shards.heirs(entries)
    assert heirs and set(heirs.values()) <= set(PODS[1:])
    _write_packs(heirs, 100)
    measured: list[str] = []

    def disk_usage(path: str) -> Any:
        measured.append(path)
        return SimpleNamespace(total=10_000, used=4_000, free=6_000)

    monkeypatch.setattr(mirrors.shutil, "disk_usage", disk_usage)
    await mirrors._publish_mirror_bytes(entries)
    by_heir, disk = metrics_gauges.code_mirror_bytes()
    assert measured == [str(tmp_path)]
    assert by_heir.pop("all") == 4_000 and disk == 10_000
    counts = Counter(heirs.values())
    assert by_heir == {heir: 4_000 * n // len(heirs) for heir, n in counts.items()}


@pytest.mark.asyncio
async def test_the_mirror_gauge_publishes_nothing_off_a_workers_pod(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(metrics_gauges, "_code_mirror_bytes", {})
    monkeypatch.setattr(metrics_gauges, "_code_mirror_disk", None)
    await mirrors._publish_mirror_bytes(_repos(2))
    assert metrics_gauges.code_mirror_bytes() == ({}, None)


# ---------------------------------------------------------------------------
# a cold cell, and a run in flight
# ---------------------------------------------------------------------------


async def _starts(monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows, pod: str) -> float | None:
    """`pod` starts: how long its `join_cold_cell` waits for a forming cell, with its
    presence row then taken as its presence loop would; None when it joins after its
    warm-up instead."""
    shards._reset_for_tests()
    _on(monkeypatch, pod)
    task = asyncio.create_task(shards.join_cold_cell())
    await _until(lambda: task.done() or shards._warm.is_set())
    if task.done():
        await task
        return None
    wait = shards._forming_until - time.monotonic()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    table.seed(shards.MEMBER_PREFIX + pod, f"{pod}:2")
    return wait


@pytest.mark.parametrize(("forming_s", "joins_first"), [(0.05, True), (0, False)])
@pytest.mark.asyncio
async def test_on_a_cell_with_no_member_a_pod_joins_before_its_warm_up_clones(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows, forming_s: float, joins_first: bool
) -> None:
    """With `code_shard_forming_s` 0 (a single workers pod) it clones first instead."""
    monkeypatch.setattr(settings, "code_shard_forming_s", forming_s)
    for pod in PODS:
        table.age(shards.MEMBER_PREFIX + pod, GRACE_S + 1)
    joined_first: list[bool] = []

    async def candidates() -> list[Any]:
        joined_first.append(shards._warm.is_set())
        return []

    monkeypatch.setattr(mirrors, "_clone_candidates", candidates)
    await mirrors.warm_up()
    assert joined_first == [joins_first]


@pytest.mark.asyncio
async def test_the_pods_starting_within_the_forming_window_split_a_cold_cells_warm_up(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    """The cell has no member and its pods start minutes apart. Each that starts within
    `code_shard_forming_s` of the first joins before its warm-up and waits until then, so
    every warm-up places its mirrors among all of them; one that starts later joins after
    its warm-up, as one added to a running cell does."""
    for pod in PODS:
        table.age(shards.MEMBER_PREFIX + pod, GRACE_S + 1)
    first = await _starts(monkeypatch, table, PODS[0])
    table.advance(40)
    second = await _starts(monkeypatch, table, PODS[1])
    table.advance(200)
    third = await _starts(monkeypatch, table, PODS[2])
    assert first == pytest.approx(FORMING_S, abs=1)
    assert second == pytest.approx(FORMING_S - 40, abs=1)
    assert third == pytest.approx(FORMING_S - 240, abs=1)
    table.advance(100)
    assert await _starts(monkeypatch, table, "loom-workers-3") is None
    entries = _repos(30, 1)
    kept: dict[str, list[str]] = {}
    for pod in PODS:
        _on(monkeypatch, pod)
        kept[pod] = [c.namespace for c in await shards.kept(entries)]
    assert sorted(ns for pod in PODS for ns in kept[pod]) == sorted(c.namespace for c in entries)
    assert all(0 < len(kept[pod]) < len(entries) for pod in PODS), "no pod keeps every mirror"


@pytest.mark.asyncio
async def test_a_pod_waiting_for_a_forming_cell_runs_no_entry(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    for pod in PODS:
        table.age(shards.MEMBER_PREFIX + pod, GRACE_S + 1)
    wait = await _starts(monkeypatch, table, PODS[0])
    assert wait is not None
    entries = _repos(6, 1)
    assert PODS[0] in await shards.members()
    assert await shards.owned(entries) == [], "a member, but the cell is still forming"
    later = time.monotonic() + wait + 1
    monkeypatch.setattr(shards, "time", SimpleNamespace(monotonic=lambda: later))
    assert await shards.owned(entries) == entries, "alone in the cell once it formed"


@pytest.mark.asyncio
async def test_with_an_older_member_or_its_own_row_a_pod_joins_after_its_warm_up(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    # A restart: the pod's own row still counts, however young the others are.
    assert await _starts(monkeypatch, table, PODS[0]) is None
    # A pod added to a running cell, whose members took their rows long ago.
    for pod in PODS:
        table.seed(shards.MEMBER_PREFIX + pod, f"{pod}:1", held_s=FORMING_S)
    assert await _starts(monkeypatch, table, "loom-workers-3") is None
    assert not shards._warm.is_set()


@pytest.mark.asyncio
async def test_members_that_all_restarted_keep_their_join_time_and_the_cell_is_not_forming(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    """A rolling restart, or a Postgres outage past the presence TTL: each member's next
    process takes its expired row again, which keeps the time the host joined, so a pod
    added then joins after its warm-up rather than into a cell it takes for forming."""
    monkeypatch.setattr(settings, "code_intel_enabled", True)
    monkeypatch.setattr(leader, "stand_aside_reason", lambda: "")
    for pod in PODS:
        name = shards.MEMBER_PREFIX + pod
        table.seed(name, f"{pod}:1", held_s=FORMING_S + 100)
        table.age(name, shards._PRESENCE_TTL_S + 1)
        # The pod's next process: its presence loop takes the row after the warm-up.
        _on(monkeypatch, pod)
        task = shards.start_presence()
        assert task is not None
        try:
            shards.warmed()
            await _until(functools.partial(table.live, name))
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert await _starts(monkeypatch, table, "loom-workers-3") is None
    assert not shards._warm.is_set()


@pytest.mark.asyncio
async def test_a_mirror_whose_entry_runs_here_stays_until_a_grace_after_the_run(
    monkeypatch: pytest.MonkeyPatch, table: FakeLeaseRows
) -> None:
    """A pod joined and took an entry while a long compiler run on it went on here."""
    entries = _repos(6, 1)
    _on(monkeypatch, PODS[0])
    mine = {c.namespace for c in await shards.kept(entries)}
    moved = next(c for c in entries if c.namespace not in mine)
    now = [1000.0]
    monkeypatch.setattr(shards, "time", SimpleNamespace(monotonic=lambda: now[0]))
    with shards.running([moved]):
        assert moved not in await shards.long_unkept(entries)
        now[0] += 2 * GRACE_S
        assert moved not in await shards.long_unkept(entries)
    assert not shards._running
    now[0] += GRACE_S - 1
    assert moved not in await shards.long_unkept(entries)
    now[0] += 1
    assert moved in await shards.long_unkept(entries)


# ---------------------------------------------------------------------------
# the per-repository code workers run their shard
# ---------------------------------------------------------------------------


def _mine_namespaces(monkeypatch: pytest.MonkeyPatch, *namespaces: str) -> None:
    """This pod owns the repositories of `namespaces` alone."""

    async def owned_namespaces(pairs: list[tuple[str, str]]) -> list[tuple[str, str]]:
        return [p for p in pairs if p[1] in namespaces]

    monkeypatch.setattr(shards, "owned_namespaces", owned_namespaces)


@pytest.mark.asyncio
async def test_a_link_recheck_runs_only_the_repositories_of_its_shard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import code_link_pass, code_link_recheck
    from server.memory.store import code_links as store

    async def namespaces() -> list[tuple[str, str]]:
        return [("o", "code-a"), ("o", "code-b")]

    async def no_gap(org: str, cns: str, result: Any) -> bool:
        return False

    ran: list[str] = []

    async def recheck(org: str, cns: str, budget: Any, result: Any) -> None:
        ran.append(cns)

    @contextlib.asynccontextmanager
    async def lease(name: str) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_link_recheck, "repo_for_namespace", lambda org, cns: object())
    monkeypatch.setattr(code_link_recheck, "_no_mirror", no_gap)
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)
    _mine_namespaces(monkeypatch, "code-b")
    await code_link_recheck.recheck_all(code_link_pass.PassResult())
    assert ran == ["code-b"]


async def _pr_history_legs(
    monkeypatch: pytest.MonkeyPatch, holders: list[str] | None = None
) -> list[tuple[str, str]]:
    """One PR history pass over two GitHub entries: (leg, namespace) for each leg it ran,
    the history walk as ("walk", the namespaces it was handed). `holders` gets the entry
    lease each leg ran under ('' for none)."""
    from server.code.app.index import bootstrap
    from server.code.workers import pr_history

    entries = [
        repo_config(org="o", namespace=n, git_remote="https://github.com/Org/Repo.git")
        for n in ("code-a", "code-b")
    ]
    ran: list[tuple[str, str]] = []

    def leg(name: str, answer: Any = None) -> Callable[..., Any]:
        async def run(cfg: Any, *_a: Any) -> Any:
            ran.append((name, cfg.namespace))
            if holders is not None:
                holders.append(entry_lock.current_holder())
            return answer

        return run

    async def walk(repos: list[Any], *_a: Any) -> None:
        ran.append(("walk", ",".join(c.namespace for c in repos)))

    async def not_first(cfg: Any, repo: Any) -> bool:
        return False

    monkeypatch.setattr("server.code.domain.index.repos.configured_repos", lambda: entries)
    monkeypatch.setattr("server.code.store.index.CodeRepo", lambda: object())
    monkeypatch.setattr(bootstrap, "awaits_first_index", not_first)
    monkeypatch.setattr(pr_history, "_sync_repo", leg("sync", True))
    monkeypatch.setattr(pr_history, "_sync_items", leg("items"))
    monkeypatch.setattr(pr_history, "_fill_pr_heads", leg("heads"))
    monkeypatch.setattr(pr_history.run_links, "resolve_pending", leg("links"))
    monkeypatch.setattr(pr_history, "_backfill_windows", walk)
    await pr_history._run(pr_history.CodePrHistoryResult())
    return ran


@pytest.mark.asyncio
async def test_a_workers_pod_syncs_its_shards_entries_in_order_and_walks_only_as_leader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The head fill and the link resolution read the mirror after the entry's sync and
    items, so each pod runs all four for its own entries, one after another; the walk
    spends one process's hourly share, so only the holder of the workers lease walks, every
    entry."""
    _mine(monkeypatch, "code-b")
    own = [("sync", "code-b"), ("items", "code-b"), ("heads", "code-b"), ("links", "code-b")]
    monkeypatch.setattr(leader, "_CURRENT", _StaleLease())
    assert await _pr_history_legs(monkeypatch) == [*own, ("walk", "")]
    monkeypatch.setattr(leader, "_CURRENT", SimpleNamespace(fresh=lambda: True))
    assert await _pr_history_legs(monkeypatch) == [*own, ("walk", "code-a,code-b")]


@pytest.mark.asyncio
async def test_a_pr_history_entry_runs_under_its_lease_and_one_another_pod_holds_is_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two pods whose reads of the members differ may both reach an entry, so its sync,
    items sync, head fill and link resolution run under its `code_pr_history:` lease: a
    head fill never writes back an open PR the other pod's items sync wrote merged."""
    table = lease_rows(monkeypatch)
    table.seed("code_pr_history:o/code-a", "loom-workers-1:1")
    _mine(monkeypatch, "code-a", "code-b")
    monkeypatch.setattr(leader, "_CURRENT", _StaleLease())
    holders: list[str] = []
    assert await _pr_history_legs(monkeypatch, holders) == [
        ("sync", "code-b"),
        ("items", "code-b"),
        ("heads", "code-b"),
        ("links", "code-b"),
        ("walk", ""),
    ]
    assert len(set(holders)) == 1 and holders[0], "one lease held through the four legs"
    assert table.holder("code_pr_history:o/code-b") is None, "released after them"
    assert table.holder("code_pr_history:o/code-a") == "loom-workers-1:1"


@pytest.mark.asyncio
async def test_clickhouse_only_a_pr_history_pass_runs_every_leg_for_every_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = install_lease_rows(monkeypatch)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(leader, "_CURRENT", None)
    holders: list[str] = []
    assert await _pr_history_legs(monkeypatch, holders) == [
        ("sync", "code-a"),
        ("items", "code-a"),
        ("heads", "code-a"),
        ("links", "code-a"),
        ("sync", "code-b"),
        ("items", "code-b"),
        ("heads", "code-b"),
        ("links", "code-b"),
        ("walk", "code-a,code-b"),
    ]
    assert set(holders) == {""} and rows.sent == [], "no entry lease"


@pytest.mark.asyncio
async def test_a_leader_that_loses_the_workers_lease_stops_its_history_walk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.workers import pr_history

    fresh = [True]
    monkeypatch.setattr(leader, "runs_shards", lambda: True)
    monkeypatch.setattr(leader, "_CURRENT", SimpleNamespace(fresh=lambda: fresh[0]))
    stops: list[bool] = []

    async def walkable(cfg: Any, repo: Any, limited: set[str]) -> bool:
        return True

    async def walk(cfg: Any, repo: Any, *, stop: Callable[[], bool], **_k: Any) -> Any:
        stops.append(stop())
        fresh[0] = False
        stops.append(stop())
        return pr_history.WindowStep()

    monkeypatch.setattr(pr_history, "_walked", [])  # this process's hour: nothing read yet
    monkeypatch.setattr(pr_history, "_walkable", walkable)
    monkeypatch.setattr(pr_history, "walk_window", walk)
    budget = SimpleNamespace(exhausted=lambda: False)
    entries = [repo_config(namespace=n) for n in ("code-a", "code-b")]
    await pr_history._backfill_windows(entries, object(), budget, pr_history.CodePrHistoryResult())
    assert stops == [False, True], "the walk stops, and the next entry's is not started"


@pytest.mark.parametrize("sharded", [True, False])
@pytest.mark.asyncio
async def test_a_leaders_walk_skips_an_entry_that_awaits_its_first_index(
    monkeypatch: pytest.MonkeyPatch, sharded: bool
) -> None:
    """On a workers pod the leader walks entries another pod syncs, so the walk asks each
    for its first index; elsewhere the entry's own sync asked, and the walk does not."""
    from server.code.app.index import bootstrap, erasing
    from server.code.workers import pr_history

    asked: list[str] = []

    async def awaits(cfg: Any, repo: Any) -> bool:
        asked.append(cfg.namespace)
        return cfg.namespace == "code-a"

    async def not_erased(org: str, ns: str) -> bool:
        return False

    monkeypatch.setattr(leader, "runs_shards", lambda: sharded)
    monkeypatch.setattr(bootstrap, "awaits_first_index", awaits)
    monkeypatch.setattr(erasing, "being_erased", not_erased)
    entries = [
        repo_config(namespace=n, git_remote="https://github.com/Org/Repo.git", github_token="t")
        for n in ("code-a", "code-b")
    ]
    walked = [await pr_history._walkable(c, object(), set()) for c in entries]
    assert walked == ([False, True] if sharded else [True, True])
    assert asked == (["code-a", "code-b"] if sharded else [])


# ---------------------------------------------------------------------------
# a sharded worker resumes at its own pod's cursor
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_sharded_worker_resumes_at_the_cursor_its_own_host_left(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[tuple[str, dict[str, str]]] = []

    class _CH:
        async def query_one(self, sql: str, params: dict[str, str]) -> dict[str, str]:
            asked.append((sql, params))
            return {"cursor": "o/code-b"}

    monkeypatch.setattr(status_store, "_stamps", lambda: {"instance": "loom-workers-1:42"})
    assert await status_store.resume_cursor("code_ingest", this_host=True, ch=_CH()) == "o/code-b"
    assert await status_store.resume_cursor("code_ingest", ch=_CH()) == "o/code-b"
    assert asked == [
        (status_store.HOST_RESUME_CURSOR_SQL, {"worker": "code_ingest", "host": "loom-workers-1:"}),
        (status_store.RESUME_CURSOR_SQL, {"worker": "code_ingest"}),
    ]


@pytest.mark.asyncio
async def test_the_supervisor_reads_a_sharded_workers_cursor_by_host_on_a_workers_pod(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[tuple[str, bool]] = []

    async def resume_cursor(worker: str, *, this_host: bool = False) -> str:
        asked.append((worker, this_host))
        return ""

    monkeypatch.setattr(sup, "first_pass_delay", lambda spec: 0.0)
    monkeypatch.setattr(status_store, "resume_cursor", resume_cursor)
    code, other = WorkerSpec("code", 1, AsyncMock(), sharded=True), WorkerSpec("o", 1, AsyncMock())
    await sup._begin_loop(code)
    monkeypatch.setattr(leader, "runs_shards", lambda: True)
    await sup._begin_loop(code)
    await sup._begin_loop(other)
    assert asked == [("code", False), ("code", True), ("o", False)]
