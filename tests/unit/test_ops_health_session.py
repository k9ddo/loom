"""ops.health's `session_search` checks: a warn for each gap in past-session search (the
extraction worker off, the fake embedder or one that cannot embed, old parts without the
text indexes), one ok when there is none, and a fail when the parts cannot be read."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import pytest

from server.embedding import embedder
from server.insights.api.models_ops import OpsHealthInput
from server.insights.app import ops as ops_mod
from server.knowledge.domain.session_refs import GAP_EXTRACTION_OFF
from server.observability.problems import HealthState, collect_problems
from server.settings import settings


class _CH:
    """Each table's probe keeps `lacking[index]` parts past its text index."""

    def __init__(self, lacking: dict[str, int] | None = None, fails: bool = False) -> None:
        self.lacking, self.fails = lacking or {}, fails

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        if self.fails:
            raise RuntimeError("EXPLAIN is not allowed")
        index = "content_lc_text" if "memory_evidence" in sql else "content_text"
        skip = {"Type": "Skip", "Name": index, "Selected Parts": self.lacking.get(index, 0)}
        plan = [{"Plan": {"Node Type": "ReadFromMergeTree", "Indexes": [skip]}}]
        return [{"explain": json.dumps(plan)}]


def _fake_gap(model: str) -> str:
    """The fake's line: `ops.health` reads the settings, so it names the cause, where a
    client that sees only `fake_embedding` cannot (`GAP_NO_EMBEDDER`)."""
    return (
        f"unavailable: session search by meaning — LOOM_EMBEDDING_MODEL={model} is the fake "
        "n-gram stub, which ranks by character overlap"
    )


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deployment with every part of session search: the worker on, a real embedder."""
    monkeypatch.setattr(settings, "extraction_queue_enabled", True)
    monkeypatch.setattr(embedder, "embedder_is_fake", lambda: False)


async def test_a_deployment_with_no_gap_has_one_ok_check(served: None) -> None:
    [check] = await ops_mod.session_search_checks(_CH())
    assert (check.name, check.status) == ("session_search", "ok")


async def test_each_gap_is_a_warn_naming_who_acts(
    served: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "extraction_queue_enabled", False)
    monkeypatch.setattr(embedder, "embedder_is_fake", lambda: True)
    worker, meaning, parts = await ops_mod.session_search_checks(
        _CH({"content_text": 2, "content_lc_text": 1})
    )
    assert (worker.status, worker.detail) == ("warn", GAP_EXTRACTION_OFF)
    assert (meaning.status, meaning.detail) == ("warn", _fake_gap(settings.embedding_model))
    assert meaning.repair == embedder.FAKE_EMBEDDER_FIX
    assert parts.detail.startswith("partial: session word search — 3 old parts")
    assert parts.data["parts_lacking"] == {
        "conversations": {"content_text": 2},
        "memory_evidence": {"content_lc_text": 1},
    }
    assert all(command in parts.repair for command in ops_mod.SESSION_BUILD_COMMANDS)


class _OpsCH:
    """`ops.health`'s ClickHouse client: the session-search probes find every part
    indexed, and every other read is empty."""

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        if "memory_evidence" in sql or "conversations" in sql:
            return await _CH().query_all(sql, params)
        return []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        return None


@pytest.fixture
def cannot_embed(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None]
) -> Callable[[str], str]:
    """Serve `model` in an environment without OPENAI_API_KEY or fastembed, the worker on;
    returns the code of the problem that names why it cannot embed."""
    monkeypatch.setattr(settings, "extraction_queue_enabled", True)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    fastembed_installed(False)

    def serve(model: str) -> str:
        monkeypatch.setattr(settings, "embedding_model", model)
        assert embedder.no_semantic_embedder() and not embedder.embedder_is_fake()
        return "local_embedder_extra_missing" if model == "local" else "embedder_key_missing"

    return serve


_CANNOT_EMBED = pytest.mark.parametrize(
    ("model", "cause"),
    [
        (
            "text-embedding-3-large",
            "LOOM_EMBEDDING_MODEL=text-embedding-3-large needs OPENAI_API_KEY, which is not set",
        ),
        (
            "local",
            "LOOM_EMBEDDING_MODEL=local runs on the local embedder's fastembed package, "
            "which this environment lacks",
        ),
    ],
    ids=["no-key", "no-fastembed"],
)


@_CANNOT_EMBED
def test_ops_health_reports_an_embedder_that_cannot_embed_with_its_problems_fix(
    monkeypatch: pytest.MonkeyPatch, cannot_embed: Callable[[str], str], model: str, cause: str
) -> None:
    """Fails when `ops.health` says session search reads by meaning on a server whose
    embedder cannot embed, which a replica serves once it applies a refreshed saved
    configuration or a reset without the key or the package, or when the line gives a
    fix other than its problem's, such as setting LOOM_EMBEDDING_MODEL."""
    import server.core.ch as ch_module

    code = cannot_embed(model)
    monkeypatch.setattr(ch_module, "get_client", lambda: _OpsCH())
    out = asyncio.run(ops_mod.handle_ops_health(OpsHealthInput(org="o")))
    [check] = [c for c in out.checks if c.name == "session_search"]
    [problem] = [
        p for p in collect_problems(settings, HealthState(env={}, saved_keys={})) if p.code == code
    ]
    assert problem.severity == "error"
    assert (check.status, check.detail) == (
        "warn",
        f"unavailable: session search by meaning — {cause}",
    )
    assert check.repair == problem.fix
    assert "sets LOOM_EMBEDDING_MODEL" not in check.detail + check.repair


@_CANNOT_EMBED
async def test_where_another_configuration_serves_an_embedder_that_cannot_embed_is_no_gap(
    cannot_embed: Callable[[str], str], model: str, cause: str
) -> None:
    """`loom doctor` grades the environment's settings: where a committed saved
    configuration serves instead (`models_served` False) a missing key is no gap, as that
    configuration carries its own keys, and a missing fastembed package is a warn that
    says it is not checked, as that configuration may serve a local model too; where which
    serves could not be read (None) search by meaning is not checked either. A warn names
    the problem line, never an ok "by meaning"."""
    code = cannot_embed(model)
    [served] = await ops_mod.session_search_checks(_CH(), models_served=False)
    if code == "embedder_key_missing":
        assert (served.status, served.detail) == (
            "ok",
            "session search reads recorded and kept turns by words and by meaning",
        )
    else:
        assert (served.status, served.detail) == (
            "warn",
            "not checked: session search by meaning — the saved model configuration serves, "
            "and whether it runs a local model is not read",
        )
        assert served.repair == f"see the problem:{code} line"
    [unread] = await ops_mod.session_search_checks(_CH(), models_served=None)
    assert (unread.name, unread.status) == ("session_search", "warn")
    assert unread.detail == (
        "not checked: session search by meaning — which model configuration serves could "
        "not be read"
    )
    assert unread.repair == f"see the problem:{code} line"


async def test_the_fake_embedders_gap_follows_which_configuration_serves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an environment fake is a gap where a committed saved configuration
    serves instead: no saved configuration names the fake, so search reads by meaning
    there. Where the environment's settings serve (True) it is the gap with the fake's
    fix; where which serves could not be read (None), search by meaning is not checked."""
    monkeypatch.setattr(settings, "extraction_queue_enabled", True)
    monkeypatch.setattr(settings, "embedding_model", "fake-ngram-384")
    monkeypatch.setattr(settings, "embedding_provider", "")
    [served] = await ops_mod.session_search_checks(_CH(), models_served=True)
    assert (served.status, served.detail) == ("warn", _fake_gap("fake-ngram-384"))
    assert served.repair == embedder.FAKE_EMBEDDER_FIX
    [saved] = await ops_mod.session_search_checks(_CH(), models_served=False)
    assert (saved.status, saved.detail) == (
        "ok",
        "session search reads recorded and kept turns by words and by meaning",
    )
    [unread] = await ops_mod.session_search_checks(_CH(), models_served=None)
    assert (unread.status, unread.detail) == (
        "warn",
        "not checked: session search by meaning — which model configuration serves could "
        "not be read",
    )
    assert unread.repair == "see the problem:fake_embedder line"


async def test_a_probe_that_fails_is_a_fail_check(
    served: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "extraction_queue_enabled", False)
    worker, probe = await ops_mod.session_search_checks(_CH(fails=True))
    assert worker.detail == GAP_EXTRACTION_OFF
    assert (probe.name, probe.status) == ("session_search", "fail")
