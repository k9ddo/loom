"""An entry another Loom instance indexes (`indexer: external`): this deployment starts no
git for it. The mirror gates answer that the entry is indexed elsewhere on every host,
no loop of the host names its mirror, the ingest pass and the compiler tiers leave it
alone, and the operations and commands that would move its index or read its mirror
refuse."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from server.code.app.index import bootstrap, mirrors
from server.code.domain.index import repos
from server.observability import degradations
from server.settings import settings

ORG, NS = "acme", "code-x"
HEAD = "d" * 40
ELSEWHERE = "is indexed by another Loom instance"
GAP = f"no_git_mirror: {ORG}/{NS} {ELSEWHERE}"

# The fixture below replaces `bootstrap.clone_mirror` with a recorder; these are the
# functions themselves.
_clone_mirror, _fetch_mirror = bootstrap.clone_mirror, bootstrap.fetch_mirror


@pytest.fixture(autouse=True)
def _an_entry_indexed_elsewhere(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    """The one entry of LOOM_CODE_REPOS_JSON, acme/code-x, with `indexer: external`, a
    remote this host could clone and no mirror directory. A subprocess or a clone the
    test starts is recorded and fails it."""
    started: list[Any] = []

    async def spawn(*argv: Any, **kw: Any) -> Any:
        started.append(argv)
        raise AssertionError(f"a subprocess started: {argv}")

    def run(*argv: Any, **kw: Any) -> Any:
        started.append(argv)
        raise AssertionError(f"a subprocess started: {argv}")

    async def clone(cfg: Any, **kw: Any) -> str:
        started.append(("clone", cfg.git_dir))
        return "refused: a test"

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(bootstrap, "clone_mirror", clone)
    monkeypatch.setattr(bootstrap, "_MIRROR_JOBS", {})
    entry = {
        "org": ORG,
        "namespace": NS,
        "repo": "acme/x",
        "git_dir": str(tmp_path / "x.git"),
        "git_remote": "https://example.invalid/acme/x.git",
        "git_branch": "main",
        "scip_producer": "python",
        "scip_checkout_dir": str(tmp_path / "checkout-code-x"),
        "indexer": "external",
    }
    for name, value in {
        "code_intel_enabled": True,
        "code_self_service_enabled": False,  # the operator's entries alone
        "code_repos_json": json.dumps([entry]),
        "code_repo": "",
        "code_github_token": "",
    }.items():
        monkeypatch.setattr(settings, name, value)
    degradations.begin()
    yield
    assert not started, f"started for an entry indexed elsewhere: {started}"


def _entry() -> Any:
    cfg = repos.repo_for_namespace(ORG, NS)
    assert cfg is not None
    return cfg


@pytest.fixture(params=["absent", "none", "leftover", "mirror_here"])
def host(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """The hosts the gates answer alike on: one without the mirror directory, one that
    keeps no mirrors (LOOM_GIT_HISTORY=none), one with a directory left from the time
    the entry was local, and one whose every mirror a test counts as present."""
    if request.param == "none":
        monkeypatch.setattr(settings, "git_history", "none")
    elif request.param == "leftover":
        os.makedirs(_entry().git_dir)
    elif request.param == "mirror_here":
        request.getfixturevalue("mirror_here")
    return str(request.param)


async def test_the_gates_answer_the_entrys_reason(host: str) -> None:
    from server.code.app import memory_links

    cfg = _entry()
    assert await mirrors.history_dir(cfg) == ("", GAP)
    assert await mirrors.history_dir(cfg, clone=False) == ("", GAP)
    assert await mirrors.history_dir(cfg, op="code.read", head=HEAD) == ("", GAP)
    assert await mirrors.present_dir(cfg) == ""
    assert await mirrors.dir_on_disk(cfg) == ""
    assert not mirrors.clones_here(cfg)  # a read turned away is not one to retry
    # the memory link pass leaves the repository alone, and a lesson read finds no mirror
    assert await memory_links.mirror_gap(ORG, NS) == GAP
    assert await memory_links.mirror_here(ORG, NS, HEAD) is False
    assert await memory_links.descends(ORG, NS, "a" * 40, HEAD) is False


async def test_a_read_that_serves_without_the_mirror_says_the_entry_is_indexed_elsewhere(
    host: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.api.models_read import CodeReadInput
    from server.code.api.models_status import CodeRecentCommitsInput
    from server.code.app import index_status, read

    class Repo:
        async def recent_indexed_commits(self, org: str, ns: str, *, limit: int) -> list[Any]:
            return [{"commit": "a" * 40, "ingested_at": None, "files": 2, "pr_number": 7}]

        async def file_rows_for_paths(self, org: str, ns: str, paths: list[str]) -> Any:
            row = {"indexed_commit": HEAD, "blob_sha": "b" * 40, "chunk_count": 1, "lang": "py"}
            return {"src/a.py": row}

        async def state_with_clock(self, org: str, nss: list[str]) -> Any:
            return {ns: {} for ns in nss}, 0  # the shipment reads: no shipment yet

    async def as_of(*_: Any, **__: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(read, "CodeRepo", Repo)
    monkeypatch.setattr(read, "index_as_of", as_of)
    monkeypatch.setattr(read, "schedule_code_trace", lambda **row: None)
    index_status.reset_repo_status_cache()
    try:
        commits = await index_status.handle_code_recent_commits(
            CodeRecentCommitsInput(org=ORG, namespace=NS, limit=5)
        )
    finally:
        index_status.reset_repo_status_cache()
    [row] = commits.rows
    assert (row.commit, row.subject, row.committed_at, row.files) == ("a" * 40, "", "", 2)
    assert degradations.current() == [f"git_mirror: commit_meta_unread ({GAP})"]

    degradations.begin()
    out = await read.handle_code_read(CodeReadInput(org=ORG, namespace=NS, ranges=["src/a.py:1-2"]))
    [indexed] = out.results
    assert (indexed.status, indexed.windows, indexed.indexed_commit) == ("unavailable", [], HEAD)
    assert degradations.current() == [f"git_mirror: source_unread ({GAP})"]


async def test_no_mirror_loop_names_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The entry is indexed (`git_head`), so the warm-up would clone a local entry's
    mirror; a directory left at its `git_dir` is one the host loop would fetch and gc."""
    from server.code.store import index as store

    class Repo:
        async def get_state(self, org: str, ns: str, key: str) -> str:
            return HEAD

        async def registry_rows(self) -> list[dict[str, Any]]:
            return []

    monkeypatch.setattr(store, "CodeRepo", Repo)
    cfg = _entry()
    assert await mirrors._clone_candidates() == []
    counted = {"ready": 0, "cloning": 0, "failed": {}, "absent": {}, "unpinned_merges": 0}
    assert mirrors.mirror_status() == counted
    assert mirrors.doctor_checks() == [("code_mirrors", "PASS", "0 mirrors present")]
    assert await mirrors._named_paths() == (set(), set())

    os.makedirs(cfg.git_dir)
    await mirrors.host_round()
    assert mirrors.mirror_status() == counted
    # no fetch lock, no gc lock, no mark: the round did not touch the directory
    assert os.listdir(tmp_path) == ["x.git"] and os.listdir(cfg.git_dir) == []


async def test_clone_and_fetch_refuse_an_externally_indexed_entry(tmp_path: Path) -> None:
    cfg = _entry()
    assert await _clone_mirror(cfg) == ELSEWHERE
    assert await _clone_mirror(cfg, pin=True) == ELSEWHERE
    assert await _fetch_mirror(cfg) == ELSEWHERE
    assert os.listdir(tmp_path) == []  # no lock file, no directory


class _State:
    """The entry state a pass reads and writes, keyed as `code_index_state` is."""

    def __init__(self, **values: str) -> None:
        self.values = {(ORG, NS, key): value for key, value in values.items()}
        self.written: list[tuple[str, str, str, str]] = []

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return self.values.get((org, ns, key), "")

    async def set_state(self, org: str, ns: str, key: str, value: str, detail: str = "") -> None:
        self.values[(org, ns, key)] = value
        self.written.append((org, ns, key, value))


async def test_the_ingest_pass_registers_and_skips_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The pass gives the entry its directory row, so that roles can be granted on the
    namespace, and drops the fetch record a time this deployment indexed it left. It
    fetches and walks only the entry beside it."""
    from server.code.app.index import erasing, ingest_pass, registry
    from server.code.store import index as store
    from tests.unit.code_fixtures import repo_config

    external = _entry()
    local = repo_config(org=ORG, namespace="code-y", git_dir=str(tmp_path / "y.git"))
    state = _State(**{"tier_health:fetch": '{"state": "failing"}'})
    seen: dict[str, list[str]] = {"registered": [], "prefetched": [], "ran": []}

    async def registered(cfg: Any, **kw: Any) -> bool:
        seen["registered"].append(cfg.namespace)
        return True

    async def prefetched(cfgs: list[Any], result: Any) -> None:
        seen["prefetched"] += [c.namespace for c in cfgs]

    async def ran(cfg: Any, result: Any, budget: Any = None) -> None:
        seen["ran"].append(cfg.namespace)

    async def inactive() -> set[tuple[str, str]]:
        return set()

    monkeypatch.setattr(store, "CodeRepo", lambda: state)
    monkeypatch.setattr(registry, "ensure_registered", registered)
    monkeypatch.setattr(ingest_pass, "prefetch_mirrors", prefetched)
    monkeypatch.setattr(ingest_pass, "_run_repo", ran)
    monkeypatch.setattr(ingest_pass, "_inactive_namespaces", inactive)
    monkeypatch.setattr(
        ingest_pass, "selected_repos", lambda org="", namespace="": [external, local]
    )
    result = await ingest_pass.run_pass()
    assert seen == {"registered": [NS], "prefetched": ["code-y"], "ran": ["code-y"]}
    assert state.written == [(ORG, NS, "tier_health:fetch", "")] and result.errors == []

    async def erased(org: str, ns: str) -> bool:
        return ns == NS

    # while the namespace is being erased, the pass writes nothing of it
    monkeypatch.setattr(erasing, "being_erased", erased)
    state.values[(ORG, NS, "tier_health:fetch")] = '{"state": "failing"}'
    await ingest_pass.run_pass()
    assert seen["registered"] == [NS] and len(state.written) == 1
    assert seen["ran"] == ["code-y", "code-y"]


async def test_a_compiler_tier_skips_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The entry names the Python tier and holds that tier's failing record from a time
    this deployment indexed it: the tier's pass leaves the entry alone and drops the
    record, so it does not read as failing for ever."""
    from server.code.app.index import compiler_tier
    from server.code.store import index as store

    state = _State(**{"tier_health:python": '{"state": "failing"}'})
    ran: list[str] = []

    class Result:
        repos_checked = deltas_applied = 0

        def __init__(self) -> None:
            self.skipped: list[str] = []
            self.errors: list[str] = []

    async def run_repo(repo: Any, cfg: Any, result: Any) -> bool:
        ran.append(cfg.namespace)
        return True

    monkeypatch.setattr(store, "CodeRepo", lambda: state)
    result = await compiler_tier.run_tier(
        "code_scip_py_delta", "python", "scip_commit_py", Result(), run_repo
    )
    assert ran == [] and (result.repos_checked, result.skipped, result.errors) == (0, [], [])
    assert state.written == [(ORG, NS, "tier_health:python", "")]


async def test_an_externally_indexed_entry_owes_no_repository_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No pass of this deployment is owed to the entry: it is not counted among the
    repositories a job can be owed for, among those nothing indexes after a push, or
    among those whose memory links trail their indexed head."""
    from server.code.app import memory_links
    from server.code.app.index import ingest_trigger, sandbox

    class Stores:
        def __init__(self, ch: Any = None) -> None:
            pass

        async def state_values_for_keys(self, keys: list[str]) -> dict[str, dict[Any, str]]:
            return {key: ({(ORG, NS): HEAD} if key == "git_head" else {}) for key in keys}

    async def no_passes(prefix: str, days: int, *, ch: Any = None) -> list[Any]:
        return []

    assert [c.namespace for c in repos.configured_repos()] == [NS]
    assert repos.known_repo_count() == 0 and repos.local_repos() == []
    monkeypatch.setattr(settings, "code_sandbox_required", False)
    assert not sandbox.job_owed()

    # the poller is off and no pass or refresh is on record
    monkeypatch.setattr(settings, "code_ingest_enabled", False)
    monkeypatch.setattr("server.workers.status_store.pass_summaries", no_passes)
    monkeypatch.setattr("server.code.store.index.CodeRepo", Stores)
    ingest_trigger.reset_for_tests()
    try:
        await ingest_trigger.refresh()
        assert ingest_trigger.untriggered() == 0
    finally:
        ingest_trigger.reset_for_tests()

    # its indexed head is past the mark of its memory links
    monkeypatch.setattr(memory_links, "CodeRepo", Stores)
    assert await memory_links.unchecked_heads() == {}

    # before the self-service registry is first read too
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    monkeypatch.setattr(repos, "_registry_loaded", False)
    assert repos.registry_unread() and repos.known_repo_count() == 0


def test_the_lag_gauges_count_no_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lag probe counts the entries this deployment indexes itself. The entry is
    not among them, so its state rows add to no count and no stale-files read runs."""
    from server.observability import otel_probes
    from server.observability.state_inputs import state_inputs

    assert list(state_inputs().code_repos()) == []
    reads: list[str] = []

    class _Client:
        def query(self, sql: str, parameters: Any = None) -> Any:
            reads.append(sql)
            rows = [(ORG, NS, "git_head", HEAD, None), (ORG, NS, "clone_head", HEAD, None)]
            return type("Res", (), {"result_rows": rows})()

    monkeypatch.setattr(otel_probes, "_probe_client", _Client)
    out = otel_probes._probe_code_state()
    assert reads == [otel_probes._CODE_STATE_SQL]
    assert all(value == 0.0 for points in out.values() for value, _ in points), out


async def test_the_head_fill_reads_no_mirror_of_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A directory left at the entry's `git_dir` is not read for the heads of its open
    pull requests. The forge still fills them when the entry has a token."""
    import dataclasses

    from server.code.app.index import gitrepo
    from server.code.workers import pr_history

    cfg = _entry()
    os.makedirs(cfg.git_dir)
    row = {"number": 7, "head_sha": "", "base_sha": "", "files": []}
    asked: list[str] = []
    written: list[Any] = []

    async def local_pull_heads(git_dir: str) -> dict[int, str]:
        asked.append(git_dir)
        return {7: "7" * 40}

    async def from_the_forge(entry: Any, rows: list[Any], *, limit: int) -> list[Any]:
        return [{**r, "head_sha": "8" * 40} for r in rows]

    class Repo:
        async def open_prs_for_head_fill(self, org: str, ns: str, *, limit: int) -> list[Any]:
            return [row]

        async def insert_rows(self, table: str, rows: list[Any]) -> None:
            written.extend(rows)

    monkeypatch.setattr(gitrepo, "local_pull_heads", local_pull_heads)
    monkeypatch.setattr(pr_history, "_fill_from_github", from_the_forge)
    monkeypatch.setattr(settings, "code_gh_items_enabled", True)
    result = pr_history.CodePrHistoryResult()
    await pr_history._fill_pr_heads(cfg, Repo(), result)
    assert (asked, written, result.heads_filled, result.errors) == ([], [], 0, [])

    await pr_history._fill_pr_heads(dataclasses.replace(cfg, github_token="t"), Repo(), result)
    assert asked == [] and [r["head_sha"] for r in written] == ["8" * 40]
    assert result.heads_filled == 1


async def test_refresh_reindex_and_add_branch_refuse_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each answers a 422 that names the entry's indexer, before it writes a state row,
    starts a pass or asks the remote. This host has no repository-job sandbox, which an
    added branch needs: the refusal still names the indexer."""
    from server.code.api.models_ingest import CodeRefreshInput, CodeReindexInput
    from server.code.api.models_repos import CodeRepoAddBranchInput
    from server.code.app import admin, ingest, repo_admin
    from server.code.app.index import ingest_pass, repo_registry
    from server.code.store import index as store
    from server.core.errors import ValidationError

    state = _State()
    started: list[str] = []

    async def refreshed(**kw: Any) -> list[Any]:
        return []

    async def a_pass(org: str = "", namespace: str = "") -> None:
        started.append("pass")

    async def a_remote_job(*args: Any, **kw: Any) -> str:
        started.append("remote")
        return HEAD

    for module in (ingest, admin, store):
        monkeypatch.setattr(module, "CodeRepo", lambda: state)
    monkeypatch.setattr(ingest_pass, "run_pass", a_pass)
    monkeypatch.setattr(repo_registry, "remote_has_branch", a_remote_job)
    monkeypatch.setattr(repo_registry, "refresh_db_repos", refreshed)
    monkeypatch.setattr(repos, "_registry_repos", [])
    monkeypatch.setattr(repos, "_page_namespaces", frozenset())
    # a branch is added from the page
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    calls: list[tuple[Any, Any, str]] = [
        (
            ingest.handle_code_refresh,
            CodeRefreshInput(org=ORG, namespace=NS),
            f"{ORG}/{NS} {ELSEWHERE}: this deployment runs no ingest pass for it",
        ),
        (
            admin.handle_code_reindex,
            CodeReindexInput(org=ORG, namespace=NS, git_head=HEAD),
            f"{ORG}/{NS} {ELSEWHERE}: its indexed commit moves only when that instance ships",
        ),
        (
            repo_admin.handle_code_repo_add_branch,
            CodeRepoAddBranchInput(org=ORG, namespace=NS, branch="release/1"),
            f"{NS} {ELSEWHERE}: this deployment cannot fetch a branch of it",
        ),
    ]
    for handler, request, message in calls:
        with pytest.raises(ValidationError) as refused:
            await handler(request)
        detail = refused.value.to_detail()
        assert (refused.value.status_code, detail["code"]) == (422, "INDEXED_ELSEWHERE")
        assert detail["message"] == message
    assert state.written == [] and started == []


async def test_repos_and_status_name_the_indexer(monkeypatch: pytest.MonkeyPatch) -> None:
    """`code.index_status` and each `code.repos` row of the entry, the request-only one
    too, say that another instance builds its index. Until an index of it arrives that is
    the one gap its status names: no first pass, mirror fetch or compiler tier of this
    deployment is owed to it."""
    from server.code.api.models_repos import CodeReposInput
    from server.code.app import index_status
    from server.code.app import repos as listing

    indexed = {"head": ""}

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            head = {"value": indexed["head"], "detail": "", "updated_at": None}
            return {"git_head": head} if indexed["head"] else {}

        async def all_state_many(self, pairs: list[tuple[str, str]]) -> dict[Any, Any]:
            return {pair: await self.all_state(*pair) for pair in pairs}

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return {"pyproject.toml"}  # the tree calls for the Python tier, which has not run

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    readable = {"gate": True}

    async def gate(auth: Any, cfg: Any, state: Any) -> bool:
        return readable["gate"]

    async def directory(auth: Any) -> Any:
        key = (ORG, NS)
        return listing._DirectoryState({key: "approval"}, {key: "code"}, {}, {}, None)

    for module in (index_status, listing):
        monkeypatch.setattr(module, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    monkeypatch.setattr(listing, "_listing_gate", gate)
    monkeypatch.setattr(listing, "_repo_directory_state", directory)
    monkeypatch.setattr(listing, "_bound_trackers", nothing)
    cfg = _entry()
    index_status.reset_repo_status_cache()
    try:
        status = await index_status._repo_status(cfg)
        assert status.quality_warnings == [
            "No index of this entry has been received from its indexer yet."
        ]
        assert (status.indexer, status.compiler_candidates) == ("external", ["python"])
        [row] = (await listing.handle_code_repos(CodeReposInput(org=ORG))).repos
        assert (row.readable, row.indexer) == (True, "external")
        readable["gate"] = False
        [row] = (await listing.handle_code_repos(CodeReposInput(org=ORG))).repos
        assert (row.readable, row.indexer) == (False, "external")

        indexed["head"] = HEAD  # an index of the entry has arrived
        assert (await index_status._repo_status(cfg)).quality_warnings == []
    finally:
        index_status.reset_repo_status_cache()


async def test_a_mirror_command_refuses_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each `loom code` command that reads or writes the entry's mirror exits with where
    to run it, before it connects. `backfill --phase embed` reads the database alone and
    still runs."""
    import argparse

    from server.cli import code_backfill, code_maintenance, code_run, code_scip

    sentence = f"{ORG}/{NS} {ELSEWHERE}: run this command on that instance"

    def args(**more: Any) -> argparse.Namespace:
        return argparse.Namespace(org=ORG, namespace=NS, **more)

    connected: list[str] = []

    async def connect(*given: Any, **kw: Any) -> None:
        connected.append("connected")

    for module in (code_maintenance, code_scip, code_backfill):
        monkeypatch.setattr(module, "connect_code_plane", connect)
    for module in (code_maintenance, code_scip):
        monkeypatch.setattr(module, "connect_declared", connect)
    commands: list[tuple[Any, tuple[Any, ...]]] = [
        (code_maintenance._init, (args(),)),
        (code_maintenance._reconcile, (args(),)),
        (code_maintenance._lint_instructions, (args(),)),
        (code_maintenance._repack, (args(),)),
        (code_scip._scip_full, (args(),)),
        (code_backfill._backfill, (args(phase="index", workers=None),)),
        (code_backfill.worker_run, (args(), HEAD, 1)),
    ]
    for command, given in commands:
        with pytest.raises(SystemExit) as refused:
            await command(*given)
        assert str(refused.value) == sentence
    assert connected == []
    with pytest.raises(SystemExit) as refused:
        code_run._local_entry(_entry())
    assert str(refused.value) == sentence

    embedded: list[tuple[str, str]] = []

    async def embed(repo: Any, org: str, ns: str, args: Any) -> int:
        embedded.append((org, ns))
        return 0

    monkeypatch.setattr(code_backfill, "_backfill_embed", embed)
    assert await code_backfill._backfill(args(phase="embed", workers=None)) == 0
    assert embedded == [(ORG, NS)]


async def test_retire_keeps_no_mirror_for_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A directory at the entry's `git_dir` is not its mirror: it keeps no other entry's
    mirror alive, and retiring the entry removes nothing (the sweep takes what no entry
    names)."""
    from server.code.app.index import retire

    cfg = _entry()
    monkeypatch.setattr(settings, "code_repos_root", str(tmp_path))
    os.makedirs(cfg.git_dir)
    assert retire.mirror_still_used(cfg.git_dir, ORG, "code-other", [cfg]) is False
    assert await retire.remove_mirror_if_orphaned(cfg, [cfg]) is False
    assert os.listdir(tmp_path) == ["x.git"]
