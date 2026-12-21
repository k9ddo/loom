"""Which bound cut a source's last turn and the sync pass: the pass's document or time
bound, the source's rate limit, or the reader's own bound. The turn's reason is stored
with the turn's stamp and shown for the last turn alone; the pass keeps the first of its
own two bounds. Run on the in-memory registry and folder store of
tests/unit/test_knowledge_source_sync.py."""

from __future__ import annotations

import ast
import asyncio
import json
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app.index.pass_budget import PassBudget
from server.knowledge.app import source_sync
from server.knowledge.domain.sources import (
    CUT_DOCUMENTS,
    CUT_RATE_LIMITED,
    CUT_READER_BOUND,
    CUT_REASONS,
    CUT_TIME,
    SYNC_WORKER_ACTOR,
    sync_of,
    sync_shown,
)
from server.knowledge.workers import source_sync as sync_worker
from server.knowledge.workers.source_sync import outcome
from server.settings import settings
from server.workers.status import get_registry
from tests.unit.source_claims_fake import claims as claims  # the fixture
from tests.unit.test_knowledge_source_requests import _pass as _request_pass
from tests.unit.test_knowledge_source_requests import setup as setup  # the fixture
from tests.unit.test_knowledge_source_sync import (
    DOCS,
    _detail,
    _file,
    _run_out_after,
    _source,
    _uri,
    _World,
)
from tests.unit.test_knowledge_source_sync import world as world  # the fixture
from tests.unit.test_knowledge_source_sync_mirror import _mirrored, _own
from tests.unit.test_knowledge_source_sync_mirror import mirror as mirror  # the fixture

APP = Path(__file__).resolve().parents[2] / "server" / "knowledge" / "app"


def _two_docs(world: _World) -> None:
    world.files = [
        _file("doc1", DOCS, "2026-01-01T00:00:00.000Z"),
        _file("doc2", DOCS, "2026-01-02T00:00:00.000Z"),
    ]


def _shown(world: _World, name: str = "decks") -> dict[str, Any]:
    """What a reader of the namespace is shown of the source's stored sync state."""
    return sync_of(world.states[name]["detail"])


def _cut_by_documents(world: _World, monkeypatch: pytest.MonkeyPatch) -> source_sync.PassResult:
    """A first pass with room for one of the source's two documents."""
    monkeypatch.setattr(settings, "knowledge_source_sync_documents_per_turn", 1)
    _two_docs(world)
    return asyncio.run(source_sync.run_sync())


def test_the_document_bound_is_named_before_the_time_bound() -> None:
    """Fails when `cut_by` reads the clock before the document bound, or `spent` and
    `cut_by` disagree."""
    now = time.monotonic()
    ahead, past = PassBudget(now, now + 600), PassBudget(now - 600, now - 1)
    cases = [
        (source_sync.Pass(budget=ahead, left=3), ""),
        (source_sync.Pass(budget=ahead, left=0), CUT_DOCUMENTS),
        (source_sync.Pass(budget=past, left=3), CUT_TIME),
        (source_sync.Pass(budget=past, left=0), CUT_DOCUMENTS),
    ]
    for run, bound in cases:
        assert run.cut_by() == bound
        assert run.spent() is bool(bound)


def test_the_time_bound_is_named(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a turn the clock stopped stores another word than `time`."""
    world.files = [_file("doc1", DOCS, "2026-01-01T00:00:00.000Z")]
    _run_out_after(monkeypatch, "access_token")
    result = asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["error"] == "pass bound reached"
    assert (detail["cut_reason"], detail["cut_at"]) == (CUT_TIME, detail["last_synced_at"])
    assert _shown(world)["cut_reason"] == CUT_TIME
    assert (result.cut, result.cut_reason) == (True, CUT_TIME)


def test_a_rate_limited_turn_is_named(world: _World) -> None:
    """Fails when the rate limit is read from anything but the turn's status."""
    world.fail_listing = 429
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert (detail["status"], detail["cut_reason"]) == ("rate_limited", CUT_RATE_LIMITED)
    assert _shown(world)["cut_reason"] == CUT_RATE_LIMITED


@pytest.mark.parametrize(
    "mark",
    [
        source_sync.TurnMark.INCOMPLETE_SEARCH,
        source_sync.TurnMark.ITEM_LOST,
        source_sync.TurnMark.INCOMPLETE_RESULT,
    ],
)
def test_a_readers_own_cap_is_named(world: _World, mark: source_sync.TurnMark) -> None:
    """Fails when a listing mark stores no reason, or its text stops being the error."""
    turn = source_sync.TurnResult()
    turn.mark(mark)
    asyncio.run(source_sync._write_state(world.sources[0], {}, turn))
    detail = _detail(world)
    assert (detail["status"], detail["error"]) == ("ok", str(mark))
    assert _shown(world)["cut_reason"] == CUT_READER_BOUND


def test_a_listing_the_store_could_not_search_whole_reads_reader_bound(world: _World) -> None:
    """The same word from a turn that ran: the listing's own mark, set before any file."""
    world.files = [_file("doc1", DOCS, "2026-01-01T00:00:00.000Z")]
    world.incomplete_search = True
    asyncio.run(source_sync.run_sync())
    assert _detail(world)["error"] == "listing: incomplete search"
    assert _shown(world)["cut_reason"] == CUT_READER_BOUND


def test_the_pass_bound_leads_the_reason() -> None:
    """Fails when a listing mark or a rate limit hides the pass bound that cut the turn,
    or a later pass bound replaces the first."""
    listed = source_sync.TurnResult()
    listed.mark(source_sync.TurnMark.ITEM_LOST)
    assert listed.cut_reason == CUT_READER_BOUND
    listed.mark(source_sync.TurnMark.PASS_BOUND, bound=CUT_DOCUMENTS)
    assert listed.cut_reason == CUT_DOCUMENTS

    limited = source_sync.TurnResult()
    limited.fail("rate_limited", "rate_limited")
    assert limited.cut_reason == CUT_RATE_LIMITED
    limited.mark(source_sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
    assert limited.cut_reason == CUT_TIME

    twice = source_sync.TurnResult()
    twice.mark(source_sync.TurnMark.PASS_BOUND, bound=CUT_TIME)
    twice.mark(source_sync.TurnMark.PASS_BOUND, bound=CUT_DOCUMENTS)
    assert (twice.pass_bound, twice.cut_reason) == (CUT_TIME, CUT_TIME)
    assert twice.marks == [source_sync.TurnMark.PASS_BOUND]


def test_an_uncut_turn_clears_the_reason(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a turn that ran to its end leaves the last cut turn's word shown."""
    _cut_by_documents(world, monkeypatch)
    assert _shown(world)["cut_reason"] == CUT_DOCUMENTS
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert sorted(world.docs) == [_uri("doc1"), _uri("doc2")]
    assert (detail["cut_reason"], detail["cut_at"]) == ("", detail["last_synced_at"])
    assert "cut_reason" not in _shown(world)


def test_a_turn_written_without_a_cut_stamp_shows_no_reason(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a reason outlives a turn that did not write it (a build without the
    field moves `last_synced_at` alone), or a word outside the four is answered."""
    _cut_by_documents(world, monkeypatch)
    cut = _detail(world)
    assert _shown(world)["cut_reason"] == CUT_DOCUMENTS
    later = {**cut, "last_synced_at": "2099-01-01T00:00:00+00:00", "error": ""}
    assert "cut_reason" not in sync_of(json.dumps(later))
    assert "cut_reason" not in sync_of(json.dumps({**cut, "cut_reason": "quota"}))
    # A state no turn stamped at all holds no reason either.
    assert "cut_reason" not in sync_of(json.dumps({"cut_reason": CUT_TIME}))
    assert all(
        sync_of(json.dumps({**cut, "cut_reason": w}))["cut_reason"] == w for w in CUT_REASONS
    )


def test_a_mirrored_source_stores_and_shows_no_reason(
    world: _World, mirror: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a mirrored turn the document bound cut writes the reason into the
    namespace row or under the mirror, or the list answers one."""
    monkeypatch.setattr(settings, "knowledge_source_mirror_documents_per_pass", 1)
    src = _mirrored()
    world.sources = [src]
    _two_docs(world)
    asyncio.run(source_sync.run_sync())
    assert len(world.upserts) == 1 and _own(world)["error"].startswith("pass bound reached")
    for row in (_detail(world), _own(world)):
        assert "cut_reason" not in row and "cut_at" not in row
    assert "cut_reason" not in sync_shown(src, world.states[src.name]["detail"])


def test_the_pass_names_its_first_bound(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a site that cuts the pass names no bound, or the wrong one, or a later
    bound replaces the first."""
    twice = source_sync.PassResult()
    twice.cut_on(CUT_DOCUMENTS)
    twice.cut_on(CUT_TIME)
    assert (twice.cut, twice.cut_reason) == (True, CUT_DOCUMENTS)

    # A turn the document bound cut.
    result = _cut_by_documents(world, monkeypatch)
    assert outcome(result)["cut"] is True and outcome(result)["cut_reason"] == CUT_DOCUMENTS

    # A pass out of time before its first source.
    real_budget = source_sync._budget
    spent = SimpleNamespace(started=0.0, stop_after=0.0, exhausted=lambda: True)
    monkeypatch.setattr(source_sync, "_budget", lambda: spent)
    result = asyncio.run(source_sync.run_sync())
    assert (result.synced, outcome(result)["cut_reason"]) == (0, CUT_TIME)
    monkeypatch.setattr(source_sync, "_budget", real_budget)

    # A delete request the document bound cut.
    world.sources = [_source("gone", active=False, pending_delete=True, credential_enc="")]
    for n in ("old1", "old2"):
        world.docs[_uri(n)] = {
            "actor": SYNC_WORKER_ACTOR,
            "tags": ["source:gone"],
            "metadata": {"ingested_from": n, "source_revision": "r"},
        }
    result = asyncio.run(source_sync.run_sync())
    assert (result.retired, outcome(result)["cut_reason"]) == (1, CUT_DOCUMENTS)

    # An uncut pass names none.
    assert outcome(source_sync.PassResult())["cut_reason"] == ""


def test_a_mining_leg_with_too_little_read_time_names_the_time_bound(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the leg that stops before either bound is reached leaves the pass cut
    without a word: it stops for time."""
    world.files = [_file("doc1", DOCS, "2026-01-01T00:00:00.000Z")]
    monkeypatch.setattr(source_sync, "_read_deadline", lambda run: time.monotonic())
    result = asyncio.run(source_sync.run_sync())
    assert (result.changed, result.extract_deferred, world.mined) == (1, 1, [])
    assert outcome(result)["cut"] is True and outcome(result)["cut_reason"] == CUT_TIME
    # The source's own turn ran to its end.
    assert "cut_reason" not in _shown(world)


def test_the_request_workers_pass_names_the_time_bound(setup: Any) -> None:
    """Fails when the request worker's pass, whose own loop stops on the clock alone, is
    cut there without its word."""
    setup.world.sources = []
    for name in ("a", "b"):
        setup.ask(name)

    async def _out_of_time(src: Any) -> None:
        setup.clock.advance(3600)

    setup.turns.during = _out_of_time
    result, _cursor = _request_pass()
    assert setup.turns.ran == ["a"]
    assert outcome(result)["cut"] is True and outcome(result)["cut_reason"] == CUT_TIME


def test_a_private_pass_holds_no_reason_and_the_source_does(
    world: _World, mirror: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass that did private work records more than its code, or the served
    source it cut loses its reason with it."""
    monkeypatch.setattr(settings, "knowledge_source_sync_documents_per_turn", 1)
    world.sources = [_mirrored(name="private"), _source("decks")]
    _two_docs(world)
    get_registry().reset()
    result = asyncio.run(sync_worker.run_pass())
    assert result.private_work and (result.cut, result.cut_reason) == (True, CUT_DOCUMENTS)
    recorded = get_registry().snapshot()[source_sync.WORKER]["last_outcome"]
    assert recorded == {"code": "ok"}
    assert _shown(world)["cut_reason"] == CUT_DOCUMENTS


def test_a_pass_the_supervisor_cancels_keeps_the_last_written_reason(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Chaos: a pass cancelled inside a turn, before its state write, leaves the row as
    the last turn wrote it, so the list still answers that turn's reason."""
    _cut_by_documents(world, monkeypatch)
    before = dict(world.states["decks"])

    async def _cancelled_inside_the_turn() -> None:
        inside = asyncio.Event()

        async def _turn(*a: Any, **kw: Any) -> Any:
            inside.set()
            await asyncio.Event().wait()  # until the supervisor cancels the pass

        monkeypatch.setattr(source_sync, "_turn", _turn)
        sync_pass = asyncio.create_task(source_sync.run_sync())
        await inside.wait()
        sync_pass.cancel()
        await sync_pass

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(_cancelled_inside_the_turn())
    assert world.states["decks"] == before
    assert _shown(world)["cut_reason"] == CUT_DOCUMENTS


def _scopes(tree: ast.AST) -> list[tuple[str, ast.AST]]:
    """Every node of `tree` with the dotted name of the class and function around it."""
    found: list[tuple[str, ast.AST]] = []

    def walk(node: ast.AST, scope: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = scope
            if isinstance(child, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
                inner = f"{scope}.{child.name}".lstrip(".")
            found.append((inner, child))
            walk(child, inner)

    walk(tree, "")
    return found


def _assigned(node: ast.AST) -> list[str]:
    """The attribute names `node` assigns, a tuple's members included."""
    if isinstance(node, ast.Assign):
        targets = node.targets
    elif isinstance(node, ast.AugAssign | ast.AnnAssign):
        targets = [node.target]
    else:
        return []
    flat = [t for target in targets for t in ast.walk(target)]
    return [t.attr for t in flat if isinstance(t, ast.Attribute)]


def test_every_site_that_cuts_a_turn_or_a_pass_names_its_bound() -> None:
    """Fails when a new site marks the pass bound without saying which, sets a pass's
    `cut` without `cut_on`, or sets a turn's status outside `fail`: each would leave a
    cut with no word, or a word nothing derived."""
    files = [*sorted(APP.glob("source_sync*.py")), APP / "source_requests.py"]
    assert len(files) >= 8
    marks, unnamed, stray = 0, [], []
    for path in files:
        for scope, node in _scopes(ast.parse(path.read_text())):
            where = f"{path.name}:{getattr(node, 'lineno', 0)}"
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "mark"
                and node.args
                and isinstance(node.args[0], ast.Attribute)
                and node.args[0].attr == "PASS_BOUND"
            ):
                marks += 1
                if not any(k.arg == "bound" for k in node.keywords):
                    unnamed.append(where)
            names = _assigned(node)
            if "cut" in names and scope != "PassResult.cut_on":
                stray.append(f"{where} assigns cut")
            if "status" in names and scope != "TurnResult.fail":
                stray.append(f"{where} assigns status")
    assert marks >= 12 and unnamed == [] and stray == []
