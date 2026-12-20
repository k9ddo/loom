"""The suggestion worker's pass: idle while the pass is off or its model has no key; jobs of
an org not active on the cell never read; a job of a namespace over the pass's cap, or of
an org whose model calls are off, ended skipped, and one whose spend cannot be read left
owed; a job read again before any write, and one erased or taken since the due read left
alone; a claim read back before the call, and a lost one left alone; a hold leaving the
job owed with no attempt spent until it ends, and LOOM_LLM_PROVIDER=none taking effect
mid-pass leaving it owed and due with no attempt spent, and taking no further job; an
error backing off from the failure until the attempts run out, a pass cut mid-call
included; one job's error never stopping another; at most the pass's concurrency of calls
at once; a pass bound inside the job lease; one cost event per job run; stale jobs ended,
unless erased or moved on since their read."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.core import org_registry
from server.core.errors import ModelCallRefused
from server.llm import customer
from server.memory.app import link_suggestions as suggestions
from server.memory.domain import link_suggestions as domain
from server.memory.store import link_suggestions as store
from server.memory.workers import link_suggestions as worker
from server.observability import budget, events
from server.settings import settings
from server.workers import cost_event
from server.workers.holds import hold_seconds

AT = datetime(2026, 12, 1, 9, 0, 0)


def job_row(cid: str, org: str = "acme", ns: str = "team", **over: Any) -> dict[str, Any]:
    return (
        store.job_row(
            org=org,
            namespace=ns,
            agent="claude-code",
            user_id="-",
            session_id="sess-1",
            run_id="-",
            capture_id=cid,
            memory_ids=["m1"],
            line_tags=[],
            owner="human:ana",
            enqueued_by="human:ana",
            capture_origin="",
            read_scope='{"scope": "namespace", "user_id": null, "session_id": null}',
            now=AT,
        )
        | over
    )


class _Emitter:
    async def flush_now(self) -> None:
        return None


class Queue:
    """The job table as the pass sees it: the newest version of each job wins."""

    def __init__(self, *rows: dict[str, Any]) -> None:
        self.versions: list[dict[str, Any]] = list(rows)
        self.due_reads: list[dict[str, Any]] = []
        self.stale: list[dict[str, Any]] = []
        # Claimed by another replica right after this pass's claim.
        self.lost: set[str] = set()
        # Erased by a user erasure right after the due read.
        self.erased: set[str] = set()
        # Moved on (ended or claimed by another pass) right after the due read.
        self.moved: set[str] = set()
        # Whose writes raise.
        self.failing: set[str] = set()

    def current(self, cid: str) -> dict[str, Any] | None:
        mine = [v for v in self.versions if v["capture_id"] == cid]
        return max(mine, key=lambda v: v["version"]) if mine else None

    def written(self, cid: str) -> list[dict[str, Any]]:
        return [v for v in self.versions if v["capture_id"] == cid][1:]


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    q = Queue(job_row("c1"), job_row("c2", ns="other"), job_row("c3", org="gone"))
    seen: dict[str, Any] = {
        "q": q,
        "refused": [],
        "over": {},
        "over_one": False,
        "off": frozenset(),
        "outcome": suggestions.JobOutcome("done", "", n=2, model="m", tokens_in=10),
        "run": [],
        "costs": [],
        "cap_args": [],
    }

    async def due_jobs(*, limit: int, exclude_orgs: list[str], now: datetime, **_: Any):
        q.due_reads.append({"exclude_orgs": exclude_orgs, "limit": limit})
        due = [
            v
            for v in q.versions
            if v["version"] == q.current(v["capture_id"])["version"]  # type: ignore[index]
            and v["org"] not in exclude_orgs
            and v["state"] in ("owed", "running")
        ]
        q.versions = [v for v in q.versions if v["capture_id"] not in q.erased]
        return due

    async def stale_jobs(*, now: datetime, **_: Any) -> list[dict[str, Any]]:
        return list(q.stale)

    async def put_jobs(rows: list[dict[str, Any]], **_: Any) -> None:
        if q.failing & {r["capture_id"] for r in rows}:
            raise ConnectionError("insert")
        q.versions.extend(rows)

    async def job(org: str, ns: str, cid: str, **_: Any) -> dict[str, Any] | None:
        current = q.current(cid)
        if current is not None and (
            cid in q.moved or (cid in q.lost and current["state"] == "running")
        ):
            return current | {"version": current["version"] + 1}
        return current

    async def newest_versions(keys: list[tuple[str, str, str]], **_: Any) -> dict[Any, int]:
        rows = [*q.stale, *q.versions]
        newest = {}
        for key in keys:
            mine = [r["version"] for r in rows if r["capture_id"] == key[2]]
            if mine and key[2] not in q.erased:
                newest[key] = max(mine) + (key[2] in q.moved)
        return newest

    async def work_refused() -> list[str] | None:
        return seen["refused"]

    async def namespaces_over_share(pairs: Any, **kw: Any) -> dict[tuple[str, str], bool]:
        seen["cap_args"].append(kw)
        if seen["over"] is None:
            raise ConnectionError("spend read")
        return {p: seen["over"].get(p, False) for p in pairs}

    async def operation_over_share(org: str, ns: str, **kw: Any) -> bool:
        seen["cap_args"].append(kw)
        if seen["over_one"] is None:
            raise ConnectionError("spend read")
        return bool(seen["over_one"])

    async def switched_off_orgs() -> frozenset[str]:
        return frozenset(seen["off"])

    async def run_job(job: Any) -> suggestions.JobOutcome:
        seen["run"].append(job)
        await asyncio.sleep(seen.get("call_s", 0))
        outcome = seen["outcome"]
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(settings, "memory_link_suggestions_enabled", True)
    monkeypatch.setattr(store, "due_jobs", due_jobs)
    monkeypatch.setattr(store, "stale_jobs", stale_jobs)
    monkeypatch.setattr(store, "put_jobs", put_jobs)
    monkeypatch.setattr(store, "job", job)
    monkeypatch.setattr(store, "newest_versions", newest_versions)
    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: org not in refused)
    monkeypatch.setattr(budget, "namespaces_over_share", namespaces_over_share)
    monkeypatch.setattr(budget, "operation_over_share", operation_over_share)
    monkeypatch.setattr(customer, "switched_off_orgs", switched_off_orgs)
    monkeypatch.setattr(suggestions, "model_missing", lambda: None)
    monkeypatch.setattr(suggestions, "run_job", run_job)
    monkeypatch.setattr(events, "get_emitter", lambda: _Emitter())
    monkeypatch.setattr(
        cost_event, "emit_worker_cost_event_for", lambda **kw: seen["costs"].append(kw)
    )
    return seen


def run_pass() -> dict[str, Any]:
    return asyncio.run(worker.run_pass())


def test_a_pass_runs_each_due_job_once(wired: dict[str, Any]) -> None:
    out = run_pass()
    q = wired["q"]
    assert out == {"done": 3, "skipped": 0, "failed": 0, "suggested": 6, "capped_namespaces": 0}
    ended = q.current("c1")
    assert (ended["state"], ended["attempts"], ended["suggested"], ended["tokens_in"]) == (
        "done",
        1,
        2,
        10,
    )
    claim = q.written("c1")[0]
    assert claim["state"] == "running" and claim["lease_until"] > AT


def test_idle_without_model(wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a pass with no key for the model reads the queue."""
    monkeypatch.setattr(suggestions, "model_missing", lambda: "no key for gpt-6.1-sol")
    assert run_pass()["done"] == 0
    assert wired["q"].due_reads == [] and wired["run"] == []


def test_idle_while_switched_off(wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "memory_link_suggestions_enabled", False)
    run_pass()
    assert wired["q"].due_reads == [] and wired["run"] == []


def test_refused_orgs_not_read(wired: dict[str, Any]) -> None:
    """Fails when the due read takes an org not active on the cell, or a shut gate reads."""
    wired["refused"] = ["gone"]
    run_pass()
    assert wired["q"].due_reads[0]["exclude_orgs"] == ["gone"]
    assert {j.org for j in wired["run"]} == {"acme"}
    wired["refused"] = None
    wired["q"].due_reads.clear()
    run_pass()
    assert wired["q"].due_reads == []


def test_capped_namespace_jobs_skip(wired: dict[str, Any]) -> None:
    """Fails when a job of a namespace over the pass's cap costs a call, or is not ended
    skipped `capped`; or when a cap check reads other than the pass's own arguments."""
    wired["over"] = {("acme", "other"): True}
    out = run_pass()
    assert wired["q"].current("c2")["skip_reason"] == "capped"
    assert {j.capture_id for j in wired["run"]} == {"c1", "c3"}
    assert out["capped_namespaces"] == 1 and out["skipped"] == 1
    first, *each = wired["cap_args"]
    assert first == suggestions.cap_args()
    assert each and all(
        kw == suggestions.cap_args() | {"user_id": "-", "serve": "uncached"} for kw in each
    )


def test_cap_reached_mid_pass_skips_before_the_call(wired: dict[str, Any]) -> None:
    wired["over_one"] = True
    run_pass()
    assert wired["run"] == []
    assert wired["q"].current("c1")["skip_reason"] == "capped"


def test_an_unread_spend_leaves_the_jobs_owed(wired: dict[str, Any]) -> None:
    """Fails when a spend read that fails ends a job, as a reached cap does, or costs a
    call: the batch read's failure ends the pass, a job's own read leaves that job."""
    q = wired["q"]
    before = list(q.versions)
    wired["over"] = None
    with pytest.raises(ConnectionError):
        run_pass()
    assert q.versions == before
    wired["over"], wired["over_one"] = {}, None
    out = run_pass()
    assert q.versions == before and wired["run"] == []
    assert (out["done"], out["skipped"], out["failed"]) == (0, 0, 0)


def test_model_calls_off_skip(wired: dict[str, Any]) -> None:
    wired["off"] = frozenset({"gone"})
    run_pass()
    current = wired["q"].current("c3")
    assert (current["state"], current["skip_reason"]) == ("skipped", "model_calls_off")
    assert "c3" not in {j.capture_id for j in wired["run"]}


@pytest.mark.parametrize("hold", [*customer.HOLDS, *customer.GROUP_HOLDS])
def test_holds_leave_owed_without_attempt(wired: dict[str, Any], hold: type[Exception]) -> None:
    """Fails when a held call spends an attempt, or leaves the job other than owed and due
    once its hold ends."""
    wired["outcome"] = held = hold("held")
    run_pass()
    current = wired["q"].current("c1")
    assert (current["state"], current["attempts"]) == ("owed", 0)
    wait = current["lease_until"] - current["updated_at"]
    assert wait == timedelta(seconds=hold_seconds(held))


def test_none_taking_effect_mid_pass_leaves_the_jobs_owed_with_no_attempt_spent(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a job whose call LOOM_LLM_PROVIDER=none refused after its claim spends
    an attempt, waits a backoff or fails, or when the pass takes another job once none is
    in force."""
    from server.llm import client as llm_client

    monkeypatch.setattr(settings, "memory_link_suggestions_concurrency", 1)
    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")

    async def run_job(job: Any) -> suggestions.JobOutcome:
        wired["run"].append(job)
        # A configuration that sets none is applied after the claim: the call's client
        # is refused.
        monkeypatch.setattr(settings, "llm_provider", "none")
        monkeypatch.setattr(settings, "llm_model", "")
        llm_client.reset()
        suggestions._client()
        raise AssertionError("the factory refuses under none")

    monkeypatch.setattr(suggestions, "run_job", run_job)
    q = wired["q"]
    out = run_pass()
    assert [j.capture_id for j in wired["run"]] == ["c1"]
    current = q.current("c1")
    assert (current["state"], current["attempts"]) == ("owed", 0)
    assert current["lease_until"] == current["updated_at"]  # due again at once
    # The jobs not taken are left as they were, unclaimed.
    assert q.written("c2") == [] and q.written("c3") == []
    assert out == {"done": 0, "skipped": 0, "failed": 0, "suggested": 0, "capped_namespaces": 0}


def test_a_refused_call_waits_its_cooldown(wired: dict[str, Any]) -> None:
    """Fails when a job the gateway refused for ten minutes is due before then: each
    pickup would pay for the embeddings and searches again."""
    wired["outcome"] = ModelCallRefused("refused", hold_s=600.0)
    run_pass()
    current = wired["q"].current("c1")
    assert (current["state"], current["attempts"]) == ("owed", 0)
    assert current["lease_until"] - current["updated_at"] == timedelta(minutes=10)


def test_transient_error_backs_off_then_fails(wired: dict[str, Any]) -> None:
    """Fails when an error does not back off, or a job past its attempts is not failed."""
    wired["outcome"] = ConnectionError("provider")
    run_pass()
    current = wired["q"].current("c1")
    assert (current["state"], current["attempts"]) == ("owed", 1)
    # Counted from the failure, not from the start of the pass.
    assert current["lease_until"] - current["updated_at"] == domain.BACKOFF
    # The fake due read takes an owed job whatever its lease.
    for _ in range(domain.MAX_ATTEMPTS - 1):
        run_pass()
    current = wired["q"].current("c1")
    assert (current["state"], current["skip_reason"]) == ("failed", "error")


def test_job_failed_ends_at_once(wired: dict[str, Any]) -> None:
    wired["outcome"] = suggestions.JobFailed("parse")
    out = run_pass()
    current = wired["q"].current("c1")
    assert (current["state"], current["skip_reason"], current["attempts"]) == ("failed", "parse", 1)
    assert out["failed"] == 3


def test_a_job_cut_mid_call_out_of_attempts_fails_without_a_call(
    wired: dict[str, Any],
) -> None:
    """Fails when a job left running by a cut pass, its attempts spent, is paid for again."""
    q = wired["q"]
    q.versions.append(
        store.job_version(
            store.Job.from_row(q.current("c1")),
            now=AT,
            state="running",
            attempts=domain.MAX_ATTEMPTS,
            lease_until=AT,
        )
    )
    out = run_pass()
    assert "c1" not in {j.capture_id for j in wired["run"]}
    current = q.current("c1")
    assert (current["state"], current["skip_reason"]) == ("failed", "error")
    assert out["failed"] == 1


def test_claim_lost_skips(wired: dict[str, Any]) -> None:
    """Fails when a job another replica claimed since the read is run here too."""
    wired["q"].lost = {"c1"}
    run_pass()
    assert wired["q"].written("c1")[0]["state"] == "running"
    assert "c1" not in {j.capture_id for j in wired["run"]}


def test_lost_job_is_a_lost_claim(wired: dict[str, Any]) -> None:
    """Fails when a job erased since the due read costs a call or an error, or is written
    back with the erased person's principals."""
    q = wired["q"]
    q.erased = {"c1"}
    out = run_pass()
    assert "c1" not in {j.capture_id for j in wired["run"]}
    assert [v for v in q.versions if v["capture_id"] == "c1"] == []
    assert out["failed"] == 0


@pytest.mark.parametrize("over", [False, True])
def test_a_job_moved_on_since_the_due_read_is_not_written(
    wired: dict[str, Any], over: bool
) -> None:
    """Fails when a job another pass ended or claimed since the due read is claimed or
    ended again here."""
    q = wired["q"]
    q.moved = {"c1"}
    wired["over"] = {("acme", "team"): over}
    run_pass()
    assert q.written("c1") == []
    assert "c1" not in {j.capture_id for j in wired["run"]}


def test_one_jobs_write_error_leaves_the_others(wired: dict[str, Any]) -> None:
    """Fails when a job whose claim cannot be written cancels the calls of the jobs in
    flight beside it."""
    wired["q"].failing = {"c1"}
    wired["call_s"] = 0.05
    out = run_pass()
    assert {j.capture_id for j in wired["run"]} == {"c2", "c3"}
    assert out["done"] == 2
    assert [wired["q"].current(c)["state"] for c in ("c2", "c3")] == ["done", "done"]


@pytest.mark.parametrize("slots", [1, 2])
def test_a_pass_makes_at_most_its_concurrency_of_calls_at_once(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch, slots: int
) -> None:
    """Fails when a pass makes more model calls at once than
    memory_link_suggestions_concurrency, or fewer while jobs wait."""
    monkeypatch.setattr(settings, "memory_link_suggestions_concurrency", slots)
    wired["call_s"] = 0.02
    in_flight, peak = 0, 0
    run_job = suggestions.run_job

    async def counted(job: Any) -> suggestions.JobOutcome:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            return await run_job(job)
        finally:
            in_flight -= 1

    monkeypatch.setattr(suggestions, "run_job", counted)
    assert run_pass()["done"] == 3
    assert peak == slots


def test_a_pass_ends_inside_the_lease_of_the_jobs_it_claimed() -> None:
    """Fails when memory_link_suggestions_max_pass_seconds can reach the job lease: another
    pass could then claim a job this one still runs."""
    from pydantic import ValidationError

    from server.settings.catalog import MemorySettings

    lease = domain.LEASE.total_seconds()
    with pytest.raises(ValidationError, match="memory_link_suggestions_max_pass_seconds"):
        MemorySettings(memory_link_suggestions_max_pass_seconds=lease)
    assert MemorySettings().memory_link_suggestions_max_pass_seconds < lease


def test_cost_event_per_job(wired: dict[str, Any]) -> None:
    """Fails when a job run emits no cost event, or one not named for its writer."""
    run_pass()
    assert len(wired["costs"]) == 3
    assert {c["operation"] for c in wired["costs"]} == {"worker.link_suggestions"}
    assert {(c["org"], c["namespace"], c["session_id"]) for c in wired["costs"]} == {
        ("acme", "team", "sess-1"),
        ("acme", "other", "sess-1"),
        ("gone", "team", "sess-1"),
    }


def test_stale_jobs_end_skipped(wired: dict[str, Any]) -> None:
    """Fails when a job past the due window is left owed, or one of an inactive org ended."""
    wired["q"].stale = [job_row("old"), job_row("old-gone", org="gone")]
    wired["refused"] = ["gone"]
    run_pass()
    ended = [v for v in wired["q"].versions if v["capture_id"] == "old"]
    assert [(v["state"], v["skip_reason"]) for v in ended] == [("skipped", "stale")]
    assert not [v for v in wired["q"].versions if v["capture_id"] == "old-gone"]


@pytest.mark.parametrize("change", ["erased", "moved"])
def test_a_stale_job_gone_or_moved_on_is_not_written_back(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """Fails when the sweep ends a job a user erasure deleted, or another pass wrote, since
    the sweep's read: the insert would bring back the erased person's principals."""
    q = wired["q"]
    q.stale = [job_row("old"), job_row("old-kept")]
    setattr(q, change, {"old"})
    written: list[str] = []
    put_jobs = store.put_jobs

    async def recorded(rows: list[dict[str, Any]], **kw: Any) -> None:
        written.extend(r["capture_id"] for r in rows)
        await put_jobs(rows, **kw)

    monkeypatch.setattr(store, "put_jobs", recorded)
    run_pass()
    assert "old" not in written
    assert q.current("old-kept")["skip_reason"] == "stale"  # type: ignore[index]
