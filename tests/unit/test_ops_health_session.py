"""ops.health's `session_search` checks: a warn for each gap in past-session search (the
extraction worker off, no embedder, old parts without the text indexes), one ok when
there is none, and a fail when the parts cannot be read."""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.embedding import embedder
from server.insights.app import ops as ops_mod
from server.knowledge.domain.session_refs import GAP_EXTRACTION_OFF, GAP_NO_EMBEDDER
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


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deployment with every part of session search: the worker on, a real embedder."""
    monkeypatch.setattr(settings, "extraction_queue_enabled", True)
    monkeypatch.setattr(embedder, "no_semantic_embedder", lambda: False)


async def test_a_deployment_with_no_gap_has_one_ok_check(served: None) -> None:
    [check] = await ops_mod.session_search_checks(_CH())
    assert (check.name, check.status) == ("session_search", "ok")


async def test_each_gap_is_a_warn_naming_who_acts(
    served: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "extraction_queue_enabled", False)
    monkeypatch.setattr(embedder, "no_semantic_embedder", lambda: True)
    worker, meaning, parts = await ops_mod.session_search_checks(
        _CH({"content_text": 2, "content_lc_text": 1})
    )
    assert (worker.status, worker.detail) == ("warn", GAP_EXTRACTION_OFF)
    assert (meaning.status, meaning.detail) == ("warn", GAP_NO_EMBEDDER)
    assert meaning.repair == ops_mod.EMBEDDER_GAP_REPAIR
    assert parts.detail.startswith("partial: session word search — 3 old parts")
    assert parts.data["parts_lacking"] == {
        "conversations": {"content_text": 2},
        "memory_evidence": {"content_lc_text": 1},
    }
    assert all(command in parts.repair for command in ops_mod.SESSION_BUILD_COMMANDS)


@pytest.mark.parametrize("models_served", [False, None], ids=["saved-serves", "not-read"])
async def test_no_embedder_gap_is_claimed_where_the_settings_read_may_not_serve(
    served: None, monkeypatch: pytest.MonkeyPatch, models_served: bool | None
) -> None:
    """`loom doctor` reads the environment's embedder: where a saved configuration serves
    instead (or may), the server embeds with the saved one, so no gap is claimed."""
    monkeypatch.setattr(embedder, "no_semantic_embedder", lambda: True)
    [check] = await ops_mod.session_search_checks(_CH(), models_served=models_served)
    assert (check.name, check.status) == ("session_search", "ok")


async def test_a_probe_that_fails_is_a_fail_check(
    served: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "extraction_queue_enabled", False)
    worker, probe = await ops_mod.session_search_checks(_CH(fails=True))
    assert worker.detail == GAP_EXTRACTION_OFF
    assert (probe.name, probe.status) == ("session_search", "fail")
