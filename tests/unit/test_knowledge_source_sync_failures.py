"""What a pass of the source sync tells the worker supervisor about its sources' failures.

A source whose turn failed has its failure in its own sync state (`status`, `error`),
which its namespace's readers see; the pass notes no failure for it. Each leg of the
pass (the sync turns, the mining, the retirement of removed sources) notes one failure
only when most of the orgs it serves had most of their units (sources, or the documents
mining tried) fail: an outage of what every source relies on, or a deployment with a
single org. One org's failures, however many of the sources are its own, are no failure
of the worker every org shares. A retirement, which no tenant fails, serves only the
orgs it retired for."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.code.app.index.pass_budget import PassBudget
from server.core import leases
from server.knowledge.app import source_sync
from server.knowledge.domain.sources import KnowledgeSource
from server.settings import settings
from server.workers import pass_context
from tests.unit.test_knowledge_source_sync import FOLDER, NS, ORG, _detail, _source, _World
from tests.unit.test_knowledge_source_sync import world as world  # the fixture
from tests.unit.test_knowledge_source_sync_mirror import _mirrored
from tests.unit.test_knowledge_source_sync_order import _POD, _as_pods, _TurnLeases


def _sources(world: _World, *names: str) -> None:
    world.sources = [_source(name) for name in names]


def _noted(leg: str, kind: str, orgs: str = "1 of 1") -> list[tuple[str, str, str]]:
    unit = "documents" if leg == "mining" else "sources"
    msg = f"failed for most {unit} in {orgs} orgs (most often {kind})"
    return [(leg, "SourcesFailed", msg)]


_KIND = {"status": "failed", "raises": "ConnectionError"}


def _turns(monkeypatch: pytest.MonkeyPatch, failing: set[str], *, how: str = "status") -> None:
    """Each source's turn: those in `failing` end `failed` (`status`), or their state write
    raises (`raises`); the others end ok."""

    async def turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        out = source_sync.TurnResult()
        if src.name in failing and how == "status":
            out.fail("failed", "ConnectionError")
        return out

    monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)
    if how != "raises":
        return
    write_state = source_sync._write_state

    async def state(src: KnowledgeSource, read: Any, turn: Any, *, wait_s: float) -> None:
        if src.name in failing:
            raise ConnectionError("state store down")
        await write_state(src, read, turn, wait_s=wait_s)

    monkeypatch.setattr(source_sync, "_write_state", state)


async def _supervised(
    *, full: bool = False
) -> tuple[source_sync.PassResult, pass_context.PassContext]:
    """One pass under a pass context, as the supervisor binds it."""
    ctx = pass_context.begin(source_sync.WORKER)
    try:
        return await source_sync.run_sync(full=full), ctx
    finally:
        pass_context.clear()


@pytest.mark.parametrize("how", ["status", "raises"])
def test_one_failing_source_of_three_notes_no_pass_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    _sources(world, "a", "b", "c")
    _turns(monkeypatch, {"b"}, how=how)

    result, ctx = asyncio.run(_supervised())

    assert (ctx.count, ctx.failures) == (0, [])
    assert result.failed == 1 and len(result.errors) == 1
    assert result.errors[0].startswith(f"{ORG}/{NS}/b: ")
    if how == "status":
        # The failure is the source's own, in the sync state its readers see.
        assert _detail(world, "b")["status"] == "failed"
        assert _detail(world, "a")["status"] == "ok"


@pytest.mark.parametrize("how", ["status", "raises"])
def test_two_failing_sources_of_three_note_one_pass_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    _sources(world, "a", "b", "c")
    _turns(monkeypatch, {"a", "c"}, how=how)

    result, ctx = asyncio.run(_supervised())

    assert (ctx.count, ctx.failures) == (1, _noted("sync", _KIND[how]))
    assert result.failed == 2 and len(result.errors) == 2


def test_the_only_source_failing_notes_one_pass_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deployment with one source still builds the worker's streak, however many orgs
    it has besides: an org with no source the pass syncs is not one it serves."""
    _sources(world, "a")
    _turns(monkeypatch, {"a"})

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("sync", "failed")


@pytest.mark.parametrize("other_fails", [False, True], ids=["other-ok", "other-fails"])
def test_one_orgs_failing_sources_are_not_the_others_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch, other_fails: bool
) -> None:
    """Most of the pass's sources are one org's, and all of them fail: the other org's
    source syncs, so the worker has not failed. Both orgs failing is the worker's."""
    world.sources = [
        _source("a"),
        _source("b"),
        dataclasses.replace(_source("c"), org="other"),
    ]
    _turns(monkeypatch, {"a", "b", "c"} if other_fails else {"a", "b"})

    result, ctx = asyncio.run(_supervised())

    assert result.failed == (3 if other_fails else 2)
    assert ctx.failures == (_noted("sync", "failed", "2 of 2") if other_fails else [])


def test_an_org_the_pass_does_not_sync_does_not_dilute_an_outage(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The other org's only source is in an inactive namespace: the pass syncs nothing of
    it, so every org the pass serves failing is still the worker's failure."""
    world.sources = [_source("a"), _source("b"), dataclasses.replace(_source("c"), org="other")]
    world.inactive = {("other", NS)}
    _turns(monkeypatch, {"a", "b", "c"})

    result, ctx = asyncio.run(_supervised())

    assert result.failed == 2
    assert ctx.failures == _noted("sync", "failed")


def test_refused_credentials_in_most_orgs_are_no_failure_of_the_worker(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refused credential is its org's to rotate, however many orgs hold one (dormant
    accounts whose credentials lapsed): it never counts toward the worker's failure."""
    world.sources = [
        _source("a"),
        dataclasses.replace(_source("b"), org="o2"),
        dataclasses.replace(_source("c"), org="o3"),
    ]

    async def turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        out = source_sync.TurnResult()
        if src.name in {"a", "b"}:
            out.fail("credential_invalid", "the provider refused the credential")
        return out

    monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)

    result, ctx = asyncio.run(_supervised())

    assert result.failed == 2 and _detail(world, "a")["status"] == "credential_invalid"
    assert ctx.failures == []


def test_dormant_orgs_whose_credentials_are_refused_do_not_hide_an_outage(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three orgs hold only refused credentials and the two active orgs' sources fail:
    an org whose every turn was refused tells nothing of the worker, so it is not one
    the pass counts, and the outage of the active orgs is noted."""
    world.sources = [
        dataclasses.replace(_source(name), org=org)
        for name, org in (("d1", "o1"), ("d2", "o2"), ("d3", "o3"), ("a", ORG), ("b", "o5"))
    ]

    async def turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        out = source_sync.TurnResult()
        if src.name.startswith("d"):
            out.fail("credential_invalid", "the provider refused the credential")
        else:
            out.fail("failed", "ConnectionError")
        return out

    monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("sync", "failed", "2 of 2")


def test_credentials_the_deployment_no_longer_opens_are_the_workers_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stored credential the deployment's secret does not open (a secret rotated
    without its previous one) is the deployment's failure, not its org's: every org's
    only source ending `credential_invalid` so notes one."""
    world.sources = [
        dataclasses.replace(_source(name), org=org, credential_enc="sealed-elsewhere")
        for name, org in (("a", ORG), ("b", "o2"))
    ]

    async def turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        out = source_sync.TurnResult()
        out.fail("credential_invalid", "the stored credential no longer opens; rotate it")
        return out

    monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("sync", "credential_invalid", "2 of 2")


def test_a_mining_note_names_the_reason_of_most_failed_documents(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each failed document counts under its own reason, not its source's first: one
    `refused` and four `not_run` documents note `not_run`."""
    from server.memory.app import decision_extract
    from server.memory.app.decision_extract import ExtractReport

    world.sources = [
        dataclasses.replace(_source(name), org=org) for name, org in (("a", ORG), ("b", "o2"))
    ]
    docs = {"source:a": 3, "source:b": 2}

    async def ok(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        return source_sync.TurnResult()

    async def revisions(at: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        return [
            {"source_uri": f"https://docs.example.com/{tag}/{i}", "source_revision": "r1"}
            for i in range(docs.get(tag, 0))
        ]

    async def down(org: str, ns: str, uri: str, **kw: Any) -> ExtractReport:
        if uri.endswith("source:a/0"):
            return ExtractReport(uri, False, refused=["k: refused: busy"])
        return ExtractReport(uri, False, error="model down")

    monkeypatch.setattr(source_sync, "_turn_of", lambda src: ok)
    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    monkeypatch.setattr(decision_extract, "extract_document", down)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("mining", "not_run", "2 of 2")


@pytest.mark.parametrize(("dormant_docs", "orgs"), [(False, "2 of 2"), (True, "5 of 5")])
def test_dormant_orgs_do_not_hide_a_model_outage_of_the_active_ones(
    world: _World, monkeypatch: pytest.MonkeyPatch, dormant_docs: bool, orgs: str
) -> None:
    """An org whose every turn was refused counts only in a leg that ran for it: the
    active orgs' changed documents all failing to mine is noted against them alone, and
    the dormant orgs' stored documents still to mine count those orgs too."""
    from server.memory.app import decision_extract
    from server.memory.app.decision_extract import ExtractReport

    world.sources = [
        dataclasses.replace(_source(name), org=org)
        for name, org in (("d1", "o1"), ("d2", "o2"), ("d3", "o3"), ("a", ORG), ("b", "o5"))
    ]

    async def turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        out = source_sync.TurnResult()
        if src.name.startswith("d"):
            out.fail("credential_invalid", "the provider refused the credential")
        return out

    async def revisions(at: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        if tag.startswith("source:d") and not dormant_docs:
            return []
        return [{"source_uri": f"https://docs.example.com/{tag}/0", "source_revision": "r1"}]

    async def down(org: str, ns: str, uri: str, **kw: Any) -> ExtractReport:
        return ExtractReport(uri, False, error="model down")

    monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)
    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    monkeypatch.setattr(decision_extract, "extract_document", down)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("mining", "not_run", orgs)


def test_a_pass_cut_inside_one_orgs_failing_sources_is_not_the_others_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pass bound ends the turns after one org's failing sources: the org whose
    source the pass did not reach has not failed."""
    world.sources = [_source("a"), _source("b"), dataclasses.replace(_source("c"), org="other")]
    _turns(monkeypatch, {"a", "b"})
    ran: list[str] = []
    sync_one = source_sync._sync_one

    async def counted(src: KnowledgeSource, *args: Any, **kw: Any) -> Any:
        ran.append(src.name)
        return await sync_one(src, *args, **kw)

    monkeypatch.setattr(source_sync, "_sync_one", counted)
    # The pass's time runs out once two turns started.
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: len(ran) >= 2)

    result, ctx = asyncio.run(_supervised())

    assert ran == ["a", "b"] and result.cut and result.failed == 2
    assert result.cut_reason == "time"
    assert ctx.failures == []


def test_half_the_sources_failing_is_not_most_of_them(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    _sources(world, "a", "b")
    _turns(monkeypatch, {"a"})

    result, ctx = asyncio.run(_supervised())

    assert ctx.count == 0 and result.failed == 1


def test_a_lost_folder_counts_toward_the_sync_leg(world: _World) -> None:
    """A folder the account no longer sees ends its source's turn `failed`, which counts as
    a provider's error does: it is not a refused credential (`PassResult.refused_orgs`)."""
    world.lost_folders = {FOLDER}

    result, ctx = asyncio.run(_supervised(full=True))

    assert _detail(world)["status"] == "failed" and result.refused_orgs == set()
    assert ctx.failures == _noted("sync", "failed")


def test_a_source_another_copy_holds_is_not_counted(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only the sources whose turn ran count: one another copy syncs is neither."""
    _sources(world, "a", "b", "c")
    _turns(monkeypatch, {"a"})
    held = leases.cluster_lease

    @contextlib.asynccontextmanager
    async def busy(name: str, **kw: Any) -> Any:
        if not name.endswith("/a"):
            raise leases.LeaseBusy(name)
        async with held(name, **kw) as lease:
            yield lease

    monkeypatch.setattr(leases, "cluster_lease", busy)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("sync", "failed")


def test_every_turn_failing_on_two_workers_pods_notes_a_failure_on_each(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two workers pods split eight orgs' sources, four turns each at once, and every turn
    fails: each pod judges the orgs of the turns it ran, not those of the sources it left
    to the other pod, so the outage reaches both pods' streaks."""
    _as_pods(monkeypatch)
    monkeypatch.setattr(settings, "knowledge_source_sync_concurrency", 4)
    world.sources = [dataclasses.replace(_source(f"s{i}"), org=f"o{i}") for i in range(8)]
    monkeypatch.setattr(leases, "cluster_lease", _TurnLeases().lease)

    async def _on(pod: str) -> tuple[source_sync.PassResult, pass_context.PassContext]:
        _POD.set((pod, True))  # this task's own context
        return await _supervised()

    async def _both() -> list[tuple[source_sync.PassResult, pass_context.PassContext]]:
        everyone = asyncio.Barrier(8)  # every turn ends once all eight run

        async def turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
            async with asyncio.timeout(5):
                await everyone.wait()
            out = source_sync.TurnResult()
            out.fail("failed", "ConnectionError")
            return out

        monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)
        return list(await asyncio.gather(_on("pod-a"), _on("pod-b")))

    for result, ctx in asyncio.run(_both()):
        assert result.failed == 4 and len(result.left_to_others) == 4
        assert ctx.failures == _noted("sync", "failed", "4 of 4")


def test_mirrored_failures_count_toward_the_pass_with_their_one_code(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.sources = [_mirrored(name="m1"), _mirrored(name="m2"), _source("plain")]
    _turns(monkeypatch, {"m1", "m2"})

    result, ctx = asyncio.run(_supervised())

    assert result.private_work and ctx.private_work
    assert result.errors == [f"{ORG}/{NS}/m1: SYNC_FAILED", f"{ORG}/{NS}/m2: SYNC_FAILED"]
    assert result.failed == 0  # a mirrored turn contributes its code, never a figure
    assert ctx.failures == _noted("sync", "SYNC_FAILED")


def test_one_mirrored_failure_of_three_notes_no_pass_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.sources = [_mirrored(name="m1"), _source("a"), _source("b")]
    _turns(monkeypatch, {"m1"})

    result, ctx = asyncio.run(_supervised())

    assert result.errors == [f"{ORG}/{NS}/m1: SYNC_FAILED"]
    assert ctx.count == 0


def test_a_worker_copys_failure_counts_with_the_one_mirrored_code(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An owner's worker copy is written into the mirror like a mirrored source: a turn
    whose state write raises is tallied under `SYNC_FAILED`, never its exception's class."""
    from server.settings import settings
    from tests.unit.test_worker_source_copies import _source as _worker_source

    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", True)
    src = _worker_source()
    world.sources = [src]
    _turns(monkeypatch, {src.name}, how="raises")

    result, ctx = asyncio.run(_supervised())

    assert result.private_work and ctx.private_work
    assert result.errors == [f"{src.org}/{src.namespace}/{src.name}: SYNC_FAILED"]
    assert ctx.failures == _noted("sync", "SYNC_FAILED")


def test_a_worker_copy_whose_owner_disconnected_is_no_failure_of_the_worker(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A disconnect is its owner's own act: the copied source's turn fails
    `owner_unavailable` in its own sync state, on every pass until the source is removed,
    and the pass leaves it out of the tally and of its errors, as a refused credential."""
    from server.knowledge.app import source_sync_worker
    from server.settings import settings
    from tests.unit import test_worker_source_copies as copies

    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", True)
    monkeypatch.setattr(settings, "knowledge_source_acl_stale_seconds", 3600)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    owner = copies._World(monkeypatch)
    owner.account_active = False
    owner.stored = {copies._uri(i) for i in copies._IDS}
    src = owner.src
    world.sources = [src]
    # Each copy's check is due: confirmed more than half the stale window ago.
    due = copies._detail(datetime.now(UTC) - timedelta(seconds=2000))

    async def turn(src: KnowledgeSource, state: Any, run: Any) -> source_sync.TurnResult:
        out = source_sync.TurnResult()
        await source_sync_worker._sync_copies(src, due, run, out)
        return out

    monkeypatch.setattr(source_sync, "_turn_of", lambda src: turn)

    result, ctx = asyncio.run(_supervised())

    assert _detail(world, src.name)["status"] == "owner_unavailable"
    assert (result.errors, ctx.failures) == ([], [])
    assert (result.turns.ran, result.refused_orgs) == ({}, {src.org})
    assert not owner.worker.calls and not owner.retired


def test_a_failed_store_read_every_source_shares_notes_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The mining leg's read of each source's documents is the store's: when it fails
    for every source, the leg notes one failure, though every turn was ok."""
    _sources(world, "a", "b", "c")
    _turns(monkeypatch, set())

    async def down(*args: Any, **kw: Any) -> Any:
        raise ConnectionError("store down")

    monkeypatch.setattr(source_sync.store, "source_revisions", down)

    result, ctx = asyncio.run(_supervised())

    assert (ctx.count, ctx.failures) == (1, _noted("mining", "ConnectionError"))
    assert result.errors == [f"{ORG}/{NS}/{n}: extraction ConnectionError" for n in "abc"]


@pytest.mark.parametrize("failing", ["b", "abc"])
def test_a_documents_failed_mining_is_its_sources_unless_most_fail(
    world: _World, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    """One document that fails to mine is retried for `failures.GIVE_UP_PASSES` passes, as many as
    the worker's streak needs: it is its source's failure, in its sync state. Every
    source's mining failing (the model) is the worker's."""
    from server.memory.app.decision_extract import ExtractReport

    _sources(world, "a", "b", "c")
    _turns(monkeypatch, set())

    async def revisions(org: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        return [{"source_uri": f"https://docs.example.com/{tag}", "source_revision": "r1"}]

    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    world.mine_answer = lambda uri: (
        ExtractReport(uri, False, error="no chunks") if uri[-1] in failing else None
    )

    result, ctx = asyncio.run(_supervised())

    assert len(world.mined) == 3 and result.failed == len(failing)
    assert _detail(world, "b")["extract_error"] == "not_run"
    assert ctx.failures == (_noted("mining", "not_run") if failing == "abc" else [])


@pytest.mark.parametrize("failing", ["1", "123"])
def test_one_failing_document_does_not_fail_its_source(
    world: _World, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    """A deployment with one source of three documents: one document that fails to mine
    is that document's, in its source's `extract_error`; most of them failing is the
    source's mining failing."""
    from server.memory.app.decision_extract import ExtractReport

    _sources(world, "a")
    _turns(monkeypatch, set())

    async def revisions(org: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        return [
            {"source_uri": f"https://docs.example.com/{tag}/{i}", "source_revision": "r1"}
            for i in "123"
        ]

    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    world.mine_answer = lambda uri: (
        ExtractReport(uri, False, error="no chunks") if uri[-1] in failing else None
    )

    result, ctx = asyncio.run(_supervised())

    assert len(world.mined) == 3 and result.failed == len(failing)
    assert ctx.failures == (_noted("mining", "not_run") if failing == "123" else [])


def test_a_store_read_failing_for_each_orgs_only_source_notes_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read that fails fails the source's mining whole, so it counts however few
    documents an org has: two orgs of one source each are an outage of the store."""
    world.sources = [_source("a"), dataclasses.replace(_source("c"), org="other")]
    _turns(monkeypatch, set())

    async def down(*args: Any, **kw: Any) -> Any:
        raise ConnectionError("store down")

    monkeypatch.setattr(source_sync.store, "source_revisions", down)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("mining", "ConnectionError", "2 of 2")


def test_a_failed_store_read_of_a_deployments_only_source_notes_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The two-try floor is for documents: a read of the only source's documents failing
    every pass is the store's, and the worker's failure, however few sources there are."""
    _sources(world, "a")
    _turns(monkeypatch, set())

    async def down(*args: Any, **kw: Any) -> Any:
        raise ConnectionError("store down")

    monkeypatch.setattr(source_sync.store, "source_revisions", down)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("mining", "ConnectionError")


def test_a_failed_record_write_of_each_orgs_only_source_notes_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each org's only source mines its one document, and the write of what it mined
    fails: a source whose mining raised failed whole, so its org counts though it tried
    a single document."""
    world.sources = [_source("a"), dataclasses.replace(_source("c"), org="other")]
    _turns(monkeypatch, set())

    async def revisions(at: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        return [{"source_uri": f"https://docs.example.com/{tag}/0", "source_revision": "r1"}]

    async def one_try(src: Any, todo: Any, run: Any, result: Any, mined: Any, *a: Any) -> None:
        mined.tries += 1

    async def write(src: Any, mined: Any, *a: Any, **kw: Any) -> None:
        if mined is not None:
            raise ConnectionError("record store down")

    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    monkeypatch.setattr(source_sync, "_extract_all", one_try)
    monkeypatch.setattr(source_sync, "_write_mined", write)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("mining", "ConnectionError", "2 of 2")


def test_a_failed_record_write_of_documents_left_waiting_notes_once(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Documents left for later (mining switched off for the org) still record why they
    wait; that write failing for each org's only source (a store outage) fails the
    source whole."""
    world.sources = [_source("a"), dataclasses.replace(_source("c"), org="other")]
    _turns(monkeypatch, set())

    async def revisions(at: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        return [{"source_uri": f"https://docs.example.com/{tag}/0", "source_revision": "r1"}]

    async def off() -> frozenset[str]:
        return frozenset({ORG, "other"})

    async def write(src: Any, mined: Any, *a: Any, **kw: Any) -> None:
        if mined is None:
            raise ConnectionError("record store down")

    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    monkeypatch.setattr(source_sync.customer, "switched_off_orgs", off)
    monkeypatch.setattr(source_sync, "_write_mined", write)

    _, ctx = asyncio.run(_supervised())

    assert ctx.failures == _noted("mining", "ConnectionError", "2 of 2")


def _documents(monkeypatch: pytest.MonkeyPatch, count: int, org: str = ORG) -> None:
    """Each source of `org` holds `count` unmined documents; another org's none."""

    async def revisions(at: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        if at != org:
            return []
        return [
            {"source_uri": f"https://docs.example.com/{tag}/{i}", "source_revision": "r1"}
            for i in range(count)
        ]

    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)


def test_a_model_outage_on_a_large_source_is_the_workers_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A source of more documents than a pass mines: every document it tried failing is
    its mining failing, however many it has left."""
    from server.memory.app.decision_extract import ExtractReport

    _sources(world, "a")
    _turns(monkeypatch, set())
    _documents(monkeypatch, 100)
    world.mine_answer = lambda uri: ExtractReport(uri, False, error="model down")

    _, ctx = asyncio.run(_supervised())

    assert 1 < len(world.mined) < 100
    assert ctx.failures == _noted("mining", "not_run")


def test_one_orgs_failing_documents_are_not_the_others_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The only org with documents to mine has all of them fail: an org with nothing to
    mine has not failed, so one org never makes the worker fail for the other."""
    from server.memory.app.decision_extract import ExtractReport

    world.sources = [_source("a"), dataclasses.replace(_source("c"), org="other")]
    _turns(monkeypatch, set())
    _documents(monkeypatch, 3)
    world.mine_answer = lambda uri: ExtractReport(uri, False, error="no chunks")

    result, ctx = asyncio.run(_supervised())

    assert len(world.mined) == 3 and result.failed == 3
    assert ctx.failures == []


def test_a_model_outage_on_one_document_of_each_org_is_the_workers_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every org mines one changed document and each fails: three tries in the pass, most
    of every org's failing, is an outage however few each org tried."""
    from server.memory.app import decision_extract
    from server.memory.app.decision_extract import ExtractReport

    world.sources = [
        _source("a"),
        dataclasses.replace(_source("b"), org="o2"),
        dataclasses.replace(_source("c"), org="o3"),
    ]
    _turns(monkeypatch, set())

    async def revisions(at: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        return [{"source_uri": f"https://docs.example.com/{tag}/0", "source_revision": "r1"}]

    async def down(org: str, ns: str, uri: str, **kw: Any) -> ExtractReport:
        return ExtractReport(uri, False, error="model down")

    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    monkeypatch.setattr(decision_extract, "extract_document", down)

    result, ctx = asyncio.run(_supervised())

    assert result.failed == 3
    assert ctx.failures == _noted("mining", "not_run", "3 of 3")


def test_the_only_document_mined_in_a_pass_failing_is_not_the_workers_failure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One changed document of a deployment's only source fails to mine: one try tells
    nothing of the model, so it stays the document's own."""
    from server.memory.app.decision_extract import ExtractReport

    _sources(world, "a")
    _turns(monkeypatch, set())
    _documents(monkeypatch, 1)
    world.mine_answer = lambda uri: ExtractReport(uri, False, error="no chunks")

    result, ctx = asyncio.run(_supervised())

    assert len(world.mined) == 1 and result.failed == 1
    assert ctx.failures == []


def test_orgs_the_document_bound_left_waiting_have_not_failed(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One org's backlog takes every try of the pass while the model is down: the orgs the
    bound left waiting have not failed, so one org's failing backlog never fails the
    worker, and the outage is not noted (each source's `extract_error` shows it)."""
    from server.memory.app.decision_extract import ExtractReport

    world.sources = [
        _source("a"),
        dataclasses.replace(_source("b"), org="o2"),
        dataclasses.replace(_source("c"), org="o3"),
    ]
    _turns(monkeypatch, set())

    async def revisions(at: str, ns: str, tag: str, **kw: Any) -> list[dict[str, str]]:
        return [
            {"source_uri": f"https://docs.example.com/{at}/{i}", "source_revision": "r1"}
            for i in range(100 if at == ORG else 5)
        ]

    monkeypatch.setattr(source_sync.store, "source_revisions", revisions)
    world.mine_answer = lambda uri: ExtractReport(uri, False, error="model down")

    result, ctx = asyncio.run(_supervised())

    assert world.mined and all(f"/{ORG}/" in uri for uri, _, _ in world.mined)
    assert result.extract_deferred == 3  # the rest of a's backlog, and b's and c's documents
    assert ctx.failures == []


@pytest.mark.parametrize("failing", ["b", "abc"])
def test_a_removed_sources_failed_retirement_is_its_own_unless_most_fail(
    world: _World, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    world.sources = [
        dataclasses.replace(_source(name), active=False, pending_delete=True) for name in "abc"
    ]

    async def retire(src: KnowledgeSource, run: Any, result: Any) -> None:
        if src.name in failing:
            raise ConnectionError("store down")

    monkeypatch.setattr(source_sync, "_retire_all", retire)

    result, ctx = asyncio.run(_supervised())

    assert result.failed == len(failing)
    assert ctx.failures == (_noted("retirement", "ConnectionError") if failing == "abc" else [])


@pytest.mark.parametrize("other_retires", [False, True], ids=["alone", "beside_another"])
def test_a_failed_retirement_is_judged_against_the_orgs_it_ran_for(
    world: _World, monkeypatch: pytest.MonkeyPatch, other_retires: bool
) -> None:
    """Nothing a tenant does fails a retirement: it deletes Loom's own copies, with no
    credential. An org with no removed source does not dilute it, so one org's retirement
    failing is the worker's failure when it fails for most of the orgs it retired for."""
    world.sources = [
        dataclasses.replace(_source("gone"), active=False, pending_delete=True),
        dataclasses.replace(
            _source("c"), org="other", active=not other_retires, pending_delete=other_retires
        ),
    ]
    _turns(monkeypatch, set())

    async def retire(src: KnowledgeSource, run: Any, result: Any) -> None:
        if src.org == ORG:
            raise ConnectionError("store down")

    monkeypatch.setattr(source_sync, "_retire_all", retire)

    result, ctx = asyncio.run(_supervised())

    assert result.errors[:1] == [f"{ORG}/{NS}/gone: ConnectionError"]
    assert ctx.failures == ([] if other_retires else _noted("retirement", "ConnectionError"))


def test_a_note_names_the_kind_most_common_among_the_orgs_that_failed() -> None:
    """One org's few rate-limited sources, not most of its own, name no outage of the
    two orgs whose only source failed."""
    tally = source_sync.SourceTally()
    for i in range(7):
        tally.handled(_source(f"a{i}"), kind="rate_limited" if i < 3 else "")
    for org in ("b", "c"):
        tally.handled(dataclasses.replace(_source("x"), org=org), kind="failed")
    ctx = pass_context.begin(source_sync.WORKER)
    try:
        tally.note("sync", set())
    finally:
        pass_context.clear()

    assert ctx.failures == _noted("sync", "failed", "2 of 3")


def test_a_mining_note_names_the_kind_of_most_failed_documents() -> None:
    """A kind weighs the documents that failed of it, not the sources: 40 documents of
    one source failing outweigh two sources whose record write raised."""
    tally = source_sync.SourceTally()
    tally.handled(_source("big"), 40, kind="not_run")
    for name in ("s1", "s2"):
        tally.handled(_source(name), kind="ConnectionError", failed_whole=True)
    ctx = pass_context.begin(source_sync.WORKER)
    try:
        tally.note("mining", set(), unit="documents", least=2)
    finally:
        pass_context.clear()

    assert ctx.failures == _noted("mining", "not_run")
