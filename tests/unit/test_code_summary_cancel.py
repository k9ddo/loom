"""A code_summary pass cancelled mid fan-out (its deadline, or shutdown) takes
its in-flight cards with it: none keeps running, or writing, after the pass. One
repository's failure does not skip the rest, and LOOM_LLM_PROVIDER=none taking effect
mid-pass takes no further repository or file and records no failure."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.workers.summary import _run_cards
from tests.unit.code_fixtures import repo_config


@pytest.mark.parametrize("candidates", [3, 8])
async def test_cancelling_the_pass_cancels_every_card_in_flight(candidates: int) -> None:
    started: list[str] = []
    cancelled: list[str] = []

    async def _one(path: str) -> None:
        started.append(path)
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            cancelled.append(path)
            raise

    paths = [f"f{i}.py" for i in range(candidates)]
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await _run_cards(paths, _one, 2, lambda: False)
    for _ in range(5):
        await asyncio.sleep(0)
    assert started
    assert sorted(cancelled) == sorted(started)


async def test_one_repositorys_failure_does_not_skip_the_rest(monkeypatch) -> None:
    """A read that raises before the per-file loop (live hashes, the budget
    check, the model client) does not end the pass for every repository after
    it; a cancellation still ends it."""
    import server.code.domain.index.repos as repos
    from server.code.workers import summary as w
    from server.workers import pass_context

    monkeypatch.setattr(
        repos,
        "configured_repos",
        lambda: [repo_config(org="o", namespace=n) for n in ("a", "b", "c")],
    )
    seen: list[str] = []

    async def fake_repo(org, ns, result, **kw):
        seen.append(ns)
        if ns == "a":
            raise RuntimeError("live_file_hashes timed out")
        if ns == "c":
            raise asyncio.CancelledError

    monkeypatch.setattr(w, "_summarize_repo", fake_repo)
    result = w.CodeSummaryResult()
    ctx = pass_context.begin("code_summary")
    try:
        with pytest.raises(asyncio.CancelledError):
            await w._run(result)
    finally:
        pass_context.clear()
    assert seen == ["a", "b", "c"]
    assert result.errors == ["a: RuntimeError: live_file_hashes timed out"] and ctx.count == 1


@pytest.mark.parametrize("when", ["before_the_client", "after_the_repository"])
async def test_none_taking_effect_mid_pass_takes_no_more_repositories(monkeypatch, when) -> None:
    """A configuration that sets LOOM_LLM_PROVIDER=none applied before a repository's
    client is built (the factory refuses), or after a repository: no failure is recorded,
    and no further repository is taken."""
    import server.code.domain.index.repos as repos
    from server.code.workers import summary as w
    from server.llm import client as llm_client
    from server.settings import settings
    from server.workers import pass_context

    def none_takes_effect() -> None:
        monkeypatch.setattr(settings, "llm_provider", "none")
        monkeypatch.setattr(settings, "llm_model", "")
        llm_client.reset()

    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
    monkeypatch.setattr(
        repos,
        "configured_repos",
        lambda: [repo_config(org="o", namespace=n) for n in ("a", "b", "c")],
    )
    seen: list[str] = []

    async def fake_repo(org, ns, result, **kw):
        seen.append(ns)
        if when == "before_the_client":
            none_takes_effect()
        llm_client.get_llm_client_for_model(settings.code_summary_model or None)
        if when == "after_the_repository":
            none_takes_effect()

    monkeypatch.setattr(w, "_summarize_repo", fake_repo)
    result = w.CodeSummaryResult()
    ctx = pass_context.begin("code_summary")
    try:
        await w._run(result)
    finally:
        pass_context.clear()
    assert seen == ["a"]
    assert result.errors == [] and ctx.count == 0


@pytest.mark.parametrize(
    "concurrency, paths, written",
    [
        # One file at a time, an unchanged file after each changed one: the pass stops at
        # the first card and looks at no further file.
        (1, [f"{k}{i}.py" for i in range(10) for k in ("f", "u")], ["f0.py"]),
        # Three in flight: the two other cards already holding a slot land, and the files
        # waiting for one are not sent.
        (3, [f"f{i}.py" for i in range(20)], ["f0.py", "f1.py", "f2.py"]),
    ],
    ids=["sequential", "fan-out"],
)
async def test_none_taking_effect_mid_repository_takes_no_further_file(
    monkeypatch, concurrency, paths, written
) -> None:
    """A configuration that sets LOOM_LLM_PROVIDER=none applied once the first card is
    written: no further file is sent to the model, nothing is counted as an error or a
    failure, and no unchanged file after it is counted as looked at."""
    import server.code.domain.index.repos as repos
    from server.code.store import index as code_index
    from server.code.workers import summary as w
    from server.llm import client as llm_client
    from server.settings import settings
    from server.workers import pass_context

    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
    monkeypatch.setattr(settings, "code_summary_concurrency", concurrency)
    monkeypatch.setattr(settings, "code_summary_max_scopes_per_pass", 100)
    monkeypatch.setattr(
        repos, "configured_repos", lambda: [repo_config(org="o", namespace="code-a")]
    )

    class _Repo:
        async def live_file_hashes(self, org: str, ns: str) -> dict[str, str]:
            return {p: "h" for p in paths}

        async def live_summary_rows(self, *a: Any, **k: Any) -> list[dict[str, Any]]:
            # Every u*.py file has a card for its current content.
            return [
                {"scope_type": "file", "scope_path": p, "summary": "card", "inputs_hash": "h"}
                for p in paths
                if p.startswith("u")
            ]

    class _CodeRepo(code_index.CodeRepo):  # static row helpers stay real for later importers
        def __new__(cls) -> Any:
            return _Repo()

    async def nothing(*a: Any, **k: Any) -> None:
        return None

    async def in_order(*a: Any) -> list[str]:
        return list(paths)

    async def under_cap(org: str, ns: str, *, user_id: str = "") -> bool:
        return False

    sent: list[str] = []

    async def write_card(*a: Any, path: str, **k: Any) -> bool:
        sent.append(path)
        first = len(sent) == 1
        await asyncio.sleep(0)  # the model call: the other files take their slots meanwhile
        if first:
            monkeypatch.setattr(settings, "llm_provider", "none")
            monkeypatch.setattr(settings, "llm_model", "")
            llm_client.reset()
        return True

    monkeypatch.setattr(code_index, "CodeRepo", _CodeRepo)
    monkeypatch.setattr("server.observability.budget.namespace_over_cap", under_cap)
    monkeypatch.setattr(
        "server.embedding.embedder.get_embedder", lambda: SimpleNamespace(model_name="m")
    )
    monkeypatch.setattr(
        "server.llm.client.get_llm_client_for_model", lambda model=None: SimpleNamespace()
    )
    monkeypatch.setattr("server.workers.cost_event.emit_worker_cost_event_for", lambda **k: None)
    monkeypatch.setattr(w, "_dedupe_models", nothing)
    monkeypatch.setattr(w, "_candidate_order", in_order)
    monkeypatch.setattr(w, "_write_card", write_card)
    result = w.CodeSummaryResult()
    ctx = pass_context.begin("code_summary")
    try:
        await w._run(result)
    finally:
        pass_context.clear()
    assert sent == written and result.cards_written == len(written)
    assert result.skipped_unchanged == 0
    assert result.errors == [] and ctx.count == 0
