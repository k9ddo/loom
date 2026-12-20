"""A coding capture that wrote or adopted rows writes one suggestion job, holding the rows'
ids, the capture's line tags and its writer's principals and read scope, never text. Every
other capture writes none and counts why: in the drop ledger, or by metric alone for the
reasons almost every capture outside a coding session gives. A failure to write the job
never fails the capture."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from server.core.errors import AuthInsufficientError
from server.identity.domain.read_scope import ReadFilters
from server.memory.app import link_suggestions
from server.memory.app.pipeline_state import WorkflowState
from server.memory.domain import link_suggestions as domain
from server.memory.store import link_suggestions as store
from server.observability import degradations
from server.settings import settings

ORG, NS = "acme", "team"
# The module's own check, before any fixture stands in for it.
_MODEL_MISSING = link_suggestions.model_missing
SCOPE = ReadFilters(scope="own_user", user_id="ana", session_id=None)
TEXT = "The ledger keeps row ids for every export."


class _Switch:
    def __init__(self, on: bool) -> None:
        self.value = on

    async def on(self, org: str, namespace: str) -> bool:
        return self.value


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Every gate open; the job store, the drop ledger and the metric recorded."""
    seen: dict[str, Any] = {"jobs": [], "drops": [], "metric": [], "switch": _Switch(True)}

    async def put_jobs(rows: list[dict[str, Any]], **_: Any) -> None:
        seen["jobs"].extend(rows)

    monkeypatch.setattr(settings, "memory_link_suggestions_enabled", True)
    monkeypatch.setattr(store, "put_jobs", put_jobs)
    monkeypatch.setattr(link_suggestions, "every_live_replica_at", lambda m: True)
    monkeypatch.setattr(link_suggestions, "model_missing", lambda: None)
    monkeypatch.setattr(link_suggestions, "LINK_SUGGESTIONS", seen["switch"])
    monkeypatch.setattr(link_suggestions, "request_scope", lambda: SCOPE)
    monkeypatch.setattr(link_suggestions, "session_owner", lambda: "human:ana")
    monkeypatch.setattr(link_suggestions, "writer_actor", lambda: "human:ana-token")
    monkeypatch.setattr(link_suggestions, "capture_origin", lambda: "claude-code")
    monkeypatch.setattr(link_suggestions, "record_drop", lambda *a, **k: seen["drops"].append(a[3]))
    monkeypatch.setattr(
        link_suggestions.metrics,
        "record_memory_drop",
        lambda *, stage, reason, n=1: seen["metric"].append((stage, reason)),
    )
    return seen


def _state(**over: Any) -> WorkflowState:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "agent": "claude-code",
        "user_id": "ana",
        "session_id": "sess-1",
        "run_id": "run-1",
        "extra_tags": [
            "source:claude-code",
            "repo:loom",
            "branch:main",
            "lineage:l-1",
            "work:export",
            "source_role:user",
        ],
    }
    state = WorkflowState(**(fields | over))
    state.written = [
        {"memory_key": "ledger_row_ids", "memory_id": "m1", "value": TEXT},
        {"memory_key": "export_deadline", "memory_id": "m2"},
    ]
    return state


def _enqueue(state: WorkflowState) -> None:
    asyncio.run(link_suggestions.enqueue_after_capture(state))


def test_one_job_holds_ids_line_tags_and_principals(wired: dict[str, Any]) -> None:
    """Fails when an open gate writes no job, or the job misses an id, a line tag, a
    principal or the read scope the pass replays."""
    _enqueue(_state())
    [job] = wired["jobs"]
    assert job["memory_ids"] == ["m1", "m2"]
    assert job["line_tags"] == ["repo:loom", "branch:main", "lineage:l-1", "work:export"]
    assert (job["owner"], job["enqueued_by"], job["capture_origin"]) == (
        "human:ana",
        "human:ana-token",
        "claude-code",
    )
    assert json.loads(job["read_scope"]) == {
        "scope": "own_user",
        "user_id": "ana",
        "session_id": None,
    }
    assert (job["state"], job["attempts"], job["session_id"]) == ("owed", 0, "sess-1")
    assert not wired["drops"] and not wired["metric"]


def test_job_holds_no_text(wired: dict[str, Any]) -> None:
    """Fails when a row's text reaches the job, which outlives the capture."""
    _enqueue(_state())
    assert TEXT not in json.dumps(wired["jobs"], default=str)


def test_adopted_rows_join_the_job_once(wired: dict[str, Any]) -> None:
    """Fails when an adopted row's id is left out or a written one counted twice."""
    state = _state()
    state.adopted_links = [("ledger_row_ids", "m1", {}), ("dec:ledger", "m3", {})]
    _enqueue(state)
    assert wired["jobs"][0]["memory_ids"] == ["m1", "m2", "m3"]


def test_job_keeps_at_most_max_job_keys(wired: dict[str, Any]) -> None:
    state = _state()
    state.written = [{"memory_id": f"m{i}"} for i in range(domain.MAX_JOB_KEYS + 5)]
    _enqueue(state)
    assert len(wired["jobs"][0]["memory_ids"]) == domain.MAX_JOB_KEYS


def _no_rows(state: WorkflowState) -> WorkflowState:
    state.written = [{"memory_key": "k", "memory_id": ""}]
    return state


@pytest.mark.parametrize(
    ("reason", "quiet", "change"),
    [
        ("off", True, lambda w, s: setattr(settings, "memory_link_suggestions_enabled", False)),
        ("imported", False, lambda w, s: setattr(s, "source_class", "imported")),
        ("no_session", False, lambda w, s: setattr(s, "session_id", "-")),
        ("not_coding", True, lambda w, s: setattr(s, "extra_tags", ["source:slack"])),
        ("no_rows", True, lambda w, s: _no_rows(s)),
        (
            "fleet",
            False,
            lambda w, s: setattr(link_suggestions, "every_live_replica_at", lambda m: False),
        ),
        (
            "no_model",
            False,
            lambda w, s: setattr(link_suggestions, "model_missing", lambda: "no key"),
        ),
        ("switched_off", False, lambda w, s: setattr(w["switch"], "value", False)),
        ("scope_refused", False, None),
    ],
)
def test_each_gate_writes_no_job_and_counts_why(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch, reason: str, quiet: bool, change: Any
) -> None:
    """Fails when a closed gate writes a job, or its reason is not counted where it
    belongs: by metric alone for the quiet reasons, in the drop ledger for the rest."""
    state = _state()
    # Each gate closed alone; monkeypatch puts back what a case changes.
    monkeypatch.setattr(settings, "memory_link_suggestions_enabled", True)
    monkeypatch.setattr(link_suggestions, "every_live_replica_at", lambda m: True)
    monkeypatch.setattr(link_suggestions, "model_missing", lambda: None)
    if change is None:

        def refused() -> ReadFilters:
            raise AuthInsufficientError("refused")

        monkeypatch.setattr(link_suggestions, "request_scope", refused)
    else:
        change(wired, state)
    _enqueue(state)
    assert wired["jobs"] == []
    if quiet:
        assert wired["metric"] == [(domain.DROP_STAGE, reason)] and not wired["drops"]
    else:
        assert wired["drops"] == [reason] and not wired["metric"]


def test_under_llm_provider_none_a_coding_capture_writes_no_job(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a coding capture with rows writes a job under LOOM_LLM_PROVIDER=none,
    whose pass could never judge it, or when the check builds the client that `none`
    refuses to find that out."""

    built: list[int] = []

    def build() -> Any:
        built.append(1)
        raise AssertionError("the check built a client")

    monkeypatch.setattr(link_suggestions, "model_missing", _MODEL_MISSING)
    monkeypatch.setattr(link_suggestions, "_client", build)
    monkeypatch.setattr(settings, "llm_provider", "none")
    _enqueue(_state())
    assert not built
    assert wired["jobs"] == []
    assert wired["drops"] == ["no_model"] and not wired["metric"]


@pytest.mark.parametrize(
    "change",
    [
        lambda s: setattr(s, "session_id", "-"),
        lambda s: setattr(s, "source_class", "imported"),
    ],
)
def test_a_capture_from_no_coding_session_is_counted_by_metric_alone(
    wired: dict[str, Any], change: Any
) -> None:
    """Fails when a capture from no coding session reaches the drop ledger for having no
    session or a declared source: almost every capture outside a coding plugin has one."""
    state = _state(extra_tags=["source:slack"])
    change(state)
    _enqueue(state)
    assert wired["jobs"] == [] and not wired["drops"]
    assert wired["metric"] == [(domain.DROP_STAGE, "not_coding")]


def test_enqueue_failure_is_partial_not_raised(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a failed job write raises into the capture, or leaves no degradation."""
    noted: list[tuple[str, str]] = []

    async def down(rows: list[dict[str, Any]], **_: Any) -> None:
        raise ConnectionError("clickhouse down")

    monkeypatch.setattr(store, "put_jobs", down)
    monkeypatch.setattr(degradations, "partial", lambda p, e, r="": noted.append((p, e)))
    _enqueue(_state())
    assert noted == [("link_suggestions", "job_not_enqueued")]
