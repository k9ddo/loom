"""Sync passes of several processes over one deployment's sources, against Postgres on a
database of the test's own (LOOM_PG_DSN) and the ClickHouse the run names: two workers
pods with four turns each run eight turns at once between them, each source once and
never two turns of one source at once, the second pod meeting the first's turn lease or
its state write; a pass in leader mode beside a pod never turns a source while the pod
does; and a turn lease the store cannot answer runs no turn, writes no state and counts
the failure (server/knowledge/app/source_sync.py, `run_sync`). Each process is spawned,
so the leases and sync states one process holds or writes reach another only through
the stores."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import multiprocessing as mp
import os
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from server.code.app.index import shards
from server.core import leases, mode_steps, pg, pg_code_repos
from server.knowledge.app import source_sync
from server.knowledge.domain.sources import SYNC_STATE_COPY, KnowledgeSource
from server.knowledge.store import sources
from server.settings import settings
from server.workers import leader
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.skipif(
    not os.environ.get("LOOM_CH_HOST"),
    reason="LOOM_CH_HOST not set — integration tests require a live CH",
)

NS = "team"
SOURCES = [f"src{i}" for i in range(8)]
# How long a turn of a pass without a barrier runs: long enough for the other process's
# pass to reach the same source while it does.
TURN_S = 0.3


def _pod(dsn: str, pod: str, sharded: bool, barrier: Any, out: str) -> None:
    """One process's pass, as a workers pod (`sharded`) or a process in leader mode, ranked
    by its host name `pod` and holding no deployment lease. Each turn records its start and
    its end, and waits on `barrier` in between when there is one; the pass's turns and
    failures go to the file `out`."""
    settings.pg_dsn = dsn
    settings.storage_authority = "postgres"
    settings.knowledge_source_sync_concurrency = 4
    # The repository registry's head was copied, as a boot leaves it.
    mode_steps._passed = {pg_code_repos.STEP}
    shards.host = lambda: pod
    leader.runs_shards = lambda: sharded
    leader.leading_term = lambda: None
    turns: list[dict[str, Any]] = []

    async def _turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        turn = {"source": src.name, "pod": pod, "start": time.monotonic(), "end": None}
        turns.append(turn)
        if barrier is None:
            await asyncio.sleep(TURN_S)
        else:
            # On a thread: a blocking wait would hold the pod's other turns.
            await asyncio.to_thread(barrier.wait)
        turn["end"] = time.monotonic()
        return source_sync.TurnResult()

    source_sync._turn_of = lambda src: _turn

    async def _pass() -> source_sync.PassResult:
        from server.core.ch import get_client

        ch = get_client()
        await ch.connect()
        try:
            return await source_sync.run_sync()
        finally:
            await ch.disconnect()
            await pg.close_pool()

    result = asyncio.run(_pass())
    Path(out).write_text(json.dumps({"turns": turns, "errors": result.errors}))


def _source(org: str, name: str) -> KnowledgeSource:
    return KnowledgeSource(
        org=org,
        namespace=NS,
        name=name,
        kind="gdrive",
        source_id=f"00000000-0000-4000-8000-{SOURCES.index(name):012d}",
        items=[{"type": "folder", "id": f"f-{name}"}],
        credential_enc="sealed-credential",
        created_by="ana",
    )


@pytest.fixture
async def deployment(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[str, str]]:
    """A database holding eight active sources of one namespace, whose sync rows' copy has
    ended, as a serving deployment's does: its DSN and the sources' org."""
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(mode_steps, "_passed", {pg_code_repos.STEP})
        org = unique_org("sync-pods")
        try:
            await pg.execute(
                "INSERT INTO loom.cursors (org, consumer, namespace, scope, value) "
                "VALUES ('', $1, '', '', 'done')",
                SYNC_STATE_COPY,
            )
            for name in SOURCES:
                await sources.insert_source(_source(org, name))
            yield dsn, org
        finally:
            await pg.close_pool()


def _run_pods(dsn: str, tmp: Path, pods: list[tuple[str, bool]], barrier: Any) -> list[Any]:
    """Each pod's pass in a process of its own, started together: what each recorded."""
    ctx = mp.get_context("spawn")
    outs = [tmp / f"{pod}.json" for pod, _ in pods]
    procs = [
        ctx.Process(target=_pod, args=(dsn, pod, sharded, barrier, str(out)))
        for (pod, sharded), out in zip(pods, outs, strict=True)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=120)
    assert [p.exitcode for p in procs] == [0] * len(procs)
    return [json.loads(out.read_text()) for out in outs]


def _never_overlap(turns: list[dict[str, Any]]) -> None:
    """Each source's turns, whichever process ran them, one after another."""
    for name in SOURCES:
        ran = sorted((t["start"], t["end"]) for t in turns if t["source"] == name)
        for (_, ended), (started, _) in itertools.pairwise(ran):
            assert ended <= started, (name, ran)


async def _synced(org: str) -> dict[str, str]:
    """Each source's `last_synced_at`, as its sync state holds it."""
    states = await sources.read_states_across(
        {(org, NS, name): _source(org, name).source_id for name in SOURCES}
    )
    return {
        key[2]: json.loads(state.get("detail") or "{}").get("last_synced_at", "")
        for key, state in states.items()
    }


async def test_two_pods_turn_eight_sources_at_once_and_each_source_once(
    deployment: tuple[str, str], tmp_path: Path
) -> None:
    dsn, org = deployment
    # Every turn waits until all eight run: two pods of four turns each.
    barrier = mp.get_context("spawn").Barrier(8, timeout=30)
    ran = await asyncio.to_thread(
        _run_pods, dsn, tmp_path, [("pod-a", True), ("pod-b", True)], barrier
    )
    turns = [t for pod in ran for t in pod["turns"]]
    # No turn broke the barrier, so eight ran at once; each source ran once, on one pod, the
    # other meeting its turn lease or, after, its recent turn.
    assert [pod["errors"] for pod in ran] == [[], []]
    assert all(t["end"] is not None for t in turns), turns
    assert sorted(t["source"] for t in turns) == SOURCES
    assert {t["pod"] for t in turns} == {"pod-a", "pod-b"}
    synced = await _synced(org)
    assert sorted(synced) == SOURCES and all(synced.values()), synced


async def test_a_leader_mode_pass_and_a_workers_pod_never_turn_one_source_at_once(
    deployment: tuple[str, str], tmp_path: Path
) -> None:
    """A leader of the previous build runs its own pass beside the workers pods: both take
    each source's turn lease without waiting."""
    dsn, _ = deployment
    ran = await asyncio.to_thread(
        _run_pods, dsn, tmp_path, [("leader", False), ("pod-b", True)], None
    )
    turns = [t for pod in ran for t in pod["turns"]]
    assert [pod["errors"] for pod in ran] == [[], []]
    assert {t["source"] for t in turns} == set(SOURCES)
    _never_overlap(turns)


async def test_a_turn_lease_that_cannot_be_read_runs_no_turn(
    deployment: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, org = deployment

    @contextlib.asynccontextmanager
    async def _down(name: str, **_: Any) -> AsyncIterator[Any]:
        raise leases.LeaseUnavailable("the lease store did not answer")
        yield  # pragma: no cover

    ran: list[str] = []

    async def _turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        ran.append(src.name)
        return source_sync.TurnResult()

    monkeypatch.setattr(leases, "cluster_lease", _down)
    monkeypatch.setattr(source_sync, "_turn_of", lambda src: _turn)
    monkeypatch.setattr(leader, "runs_shards", lambda: True)
    monkeypatch.setattr(leader, "leading_term", lambda: None)
    result = await source_sync.run_sync()
    assert ran == [] and not any((await _synced(org)).values())
    assert result.failed == len(SOURCES)
    assert sorted(result.errors) == sorted(f"{org}/{NS}/{n}: LeaseUnavailable" for n in SOURCES)
