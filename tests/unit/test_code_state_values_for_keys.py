"""Other packages read state keys across every namespace through the code index's
reads, not through their own statement on `loom.code_index_state`."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from server.code.app.reads import CodeIndexReads
from server.code.store.index import CodeRepo
from tests.unit import clickhouse_local


class _CH:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.calls.append((" ".join(sql.split()), params))
        return [
            {
                "org": "acme",
                "namespace": "code-a",
                "state_key": "qa_binding",
                "state_value": "tracker-a",
            },
            {"org": "acme", "namespace": "code-b", "state_key": "qa_binding", "state_value": None},
        ]


def test_state_values_for_keys_maps_each_key_to_org_and_namespace() -> None:
    ch = _CH()
    reads: CodeIndexReads = CodeRepo(ch)  # type: ignore[arg-type]
    got = asyncio.run(reads.state_values_for_keys(["qa_binding", "qa_branch_of"]))
    assert got == {
        "qa_binding": {("acme", "code-a"): "tracker-a", ("acme", "code-b"): ""},
        "qa_branch_of": {},
    }
    ((sql, params),) = ch.calls
    assert "SELECT org, namespace, state_key, state_value" in sql
    assert "FROM loom.code_index_state FINAL WHERE state_key IN {keys:Array(String)}" in sql
    assert params == {"keys": ["qa_binding", "qa_branch_of"]}


def test_tracker_binding_overrides_read_through_the_code_index(monkeypatch: Any) -> None:
    import server.code.app.reads as reads_mod
    import server.core.ch as ch_mod
    from server.tracker.app import binding

    ch = _CH()
    monkeypatch.setattr(ch_mod, "get_client", lambda: ch)
    monkeypatch.setattr(reads_mod, "code_index", lambda: CodeRepo(ch))  # type: ignore[arg-type]
    try:
        asyncio.run(binding.refresh_overrides(force=True))
        assert binding._OVERRIDES == {("acme", "code-a"): "tracker-a", ("acme", "code-b"): ""}
        assert [p for _, p in ch.calls] == [{"keys": [binding.OVERRIDE_KEY, binding.BRANCH_OF_KEY]}]
    finally:
        binding.reset_overrides_for_tests()


def test_the_refresh_fills_both_snapshots_from_one_read(monkeypatch: Any) -> None:
    import server.code.app.reads as reads_mod
    import server.core.ch as ch_mod
    from server.settings import settings
    from server.tracker.app import binding

    class _Both:
        def __init__(self) -> None:
            self.calls: list[dict[str, Any]] = []

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            self.calls.append(params)
            return [
                {
                    "org": "acme",
                    "namespace": "code-w-1-2",
                    "state_key": binding.BRANCH_OF_KEY,
                    "state_value": "code-w",
                },
                {
                    "org": "acme",
                    "namespace": "code-x",
                    "state_key": binding.OVERRIDE_KEY,
                    "state_value": "tracker-x",
                },
            ]

    ch = _Both()
    monkeypatch.setattr(ch_mod, "get_client", lambda: ch)
    monkeypatch.setattr(reads_mod, "code_index", lambda: CodeRepo(ch))  # type: ignore[arg-type]
    monkeypatch.setattr(
        settings, "tracker_code_namespace_bindings_json", '{"code-w*": "tracker-w"}'
    )
    monkeypatch.setattr(
        settings,
        "code_repos_json",
        '[{"org": "acme", "namespace": "code-w", "repo": "Acme/w"}]',
    )
    from server.code.domain.index import repos

    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    branch = repos.RepoConfig(
        org="acme",
        namespace="code-w-1-2",
        repo="Acme/w",
        git_dir="",
        git_remote="",
        git_branch="1.2",
        path_prefixes=(),
        github_token="",
        source="registry",
    )
    monkeypatch.setattr(repos, "_registry_repos", repos._registry_repos)
    monkeypatch.setattr(repos, "_registry_namespaces", repos._registry_namespaces)
    repos.set_registry_repos([branch], frozenset())
    try:
        asyncio.run(binding.refresh_overrides(force=True))
        assert len(ch.calls) == 1
        assert binding.tracker_namespaces_for("acme", "code-x") == ["tracker-x"]
        assert binding.tracker_namespaces_for("acme", "code-w-1-2") == ["tracker-w"]
    finally:
        binding.reset_overrides_for_tests()


class _OneRow:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self.row = row

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
        return self.row


def test_get_state_or_none_tells_an_absent_row_from_an_empty_one() -> None:
    """Removal writes "" only over a row that holds a value: an absent `qa_binding` must
    stay absent, or the empty row would read as cleared and hide the operator's map."""

    def read(row: dict[str, Any] | None) -> str | None:
        repo = CodeRepo(_OneRow(row))  # type: ignore[arg-type]
        return asyncio.run(repo.get_state_or_none("acme", "code-a", "qa_binding"))

    assert read(None) is None
    assert read({"state_value": ""}) == ""
    assert read({"state_value": None}) == ""
    assert read({"state_value": "tracker-a"}) == "tracker-a"


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_state_generation_moves_on_each_state_write_of_its_namespace(tmp_path: Path) -> None:
    """A pass that rewrites the name table at a fixed indexed commit records its state, so
    the generation moves although `git_head` does not; another namespace's write does
    not move it."""
    ch = clickhouse_local.KeptCH(tmp_path, clickhouse_local.ddl("code_index_state"))
    repo = CodeRepo(ch)  # type: ignore[arg-type]

    async def run() -> list[int]:
        seen = [await repo.state_generation("acme", "code-a")]
        await repo.set_state("acme", "code-a", "git_head", "h1")
        seen.append(await repo.state_generation("acme", "code-a"))
        await repo.set_state("acme", "code-a", "reconcile", "0")
        seen.append(await repo.state_generation("acme", "code-a"))
        await repo.set_state("acme", "code-b", "reconcile", "0")
        seen.append(await repo.state_generation("acme", "code-a"))
        return seen

    empty, headed, reconciled, other = asyncio.run(run())
    assert empty == 0
    assert 0 < headed < reconciled == other


def test_the_state_generation_leaves_out_entity_state_keys() -> None:
    """Entity resolution and catalogue progress rows share the table; the generation
    code readers cache on does not count them."""
    from tests.unit.ch_fake import RecordingCH

    ch = RecordingCH().on("FROM loom.code_index_state FINAL", [{"generation": 7}])
    repo = CodeRepo(ch)  # type: ignore[arg-type]
    assert asyncio.run(repo.state_generation("acme", "code-a")) == 7
    (stmt,) = ch.statements("FROM loom.code_index_state FINAL")
    assert "AND NOT startsWith(state_key, 'entity_')" in " ".join(stmt.sql.split())
    assert stmt.params == {"org": "acme", "ns": "code-a"}


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_entity_state_row_leaves_the_generation_unchanged(tmp_path: Path) -> None:
    ch = clickhouse_local.KeptCH(tmp_path, clickhouse_local.ddl("code_index_state"))
    repo = CodeRepo(ch)  # type: ignore[arg-type]

    async def run() -> list[int]:
        await repo.set_state("acme", "code-a", "git_head", "h1")
        seen = [await repo.state_generation("acme", "code-a")]
        await repo.set_state("acme", "code-a", "entity_resolution:cursor", "c1")
        await repo.set_state("acme", "code-a", "entity_catalog:people", "p1")
        seen.append(await repo.state_generation("acme", "code-a"))
        await repo.set_state("acme", "code-a", "git_head", "h2")
        seen.append(await repo.state_generation("acme", "code-a"))
        return seen

    headed, with_entity_rows, moved = asyncio.run(run())
    assert headed == with_entity_rows < moved


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_state_write_moves_the_generation_past_a_writer_whose_clock_runs_ahead(
    tmp_path: Path,
) -> None:
    """Two writers' clocks: a worker whose clock runs an hour ahead wrote `clone_head` and
    `name_table`, then a worker on time records its repair. The repair still moves the
    generation, and under FINAL its row replaces the ahead row of its own key."""
    ch = clickhouse_local.KeptCH(tmp_path, clickhouse_local.ddl("code_index_state"))
    repo = CodeRepo(ch)  # type: ignore[arg-type]
    ahead = time.time_ns() + 3600 * 10**9

    def row(key: str) -> dict[str, Any]:
        return {
            "org": "acme",
            "namespace": "code-a",
            "state_key": key,
            "state_value": "h1",
            "detail": "",
            "updated_at": "2026-01-01 00:00:00",
            "version": ahead,
        }

    async def run() -> tuple[int, int, str]:
        await ch.insert("loom.code_index_state", [row("clone_head"), row("name_table")])
        before = await repo.state_generation("acme", "code-a")
        await repo.set_state("acme", "code-a", "name_table", "h1-repaired")
        after = await repo.state_generation("acme", "code-a")
        return before, after, await repo.get_state("acme", "code-a", "name_table")

    before, after, value = asyncio.run(run())
    assert before == 2 * ahead, "one version per key"
    assert after > before
    assert value == "h1-repaired"


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_handoff_back_to_the_previous_build_keeps_its_git_head_writes(tmp_path: Path) -> None:
    """A `clone_head` row an hour ahead, `git_head` written now. This build's `git_head`
    write takes no version from `clone_head`, so the previous build's next write, on its
    own clock, replaces it under FINAL. Each write still moves the generation, though
    both sit behind `clone_head`."""
    ch = clickhouse_local.KeptCH(tmp_path, clickhouse_local.ddl("code_index_state"))
    repo = CodeRepo(ch)  # type: ignore[arg-type]

    def row(key: str, value: str, version: int) -> dict[str, Any]:
        return {
            "org": "acme",
            "namespace": "code-a",
            "state_key": key,
            "state_value": value,
            "detail": "",
            "updated_at": "2026-01-01 00:00:00",
            "version": version,
        }

    async def run() -> tuple[list[int], str]:
        now = time.time_ns()
        await ch.insert(
            "loom.code_index_state",
            [row("clone_head", "c1", now + 3600 * 10**9), row("git_head", "h1", now)],
        )
        seen = [await repo.state_generation("acme", "code-a")]
        await repo.set_state("acme", "code-a", "git_head", "h2")  # this build
        seen.append(await repo.state_generation("acme", "code-a"))
        previous = row("git_head", "h3", time.time_ns() + 10**6)  # the previous build's clock
        await ch.insert("loom.code_index_state", [previous])
        seen.append(await repo.state_generation("acme", "code-a"))
        return seen, await repo.get_state("acme", "code-a", "git_head")

    seen, head = asyncio.run(run())
    assert head == "h3", "the previous build's later write wins"
    assert seen[0] != seen[1] != seen[2], "each write moves the generation"
