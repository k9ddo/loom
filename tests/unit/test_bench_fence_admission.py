"""The fence admission load check (`bench/fence_admission.py`): its report, read from fixed
probe records, run records, query_log statements and server log lines, and its probes and
fake model, on stand-ins for the server functions they wrap."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from bench import fence_admission as fa
from server.core import lease_writes, leases
from server.core.ch import query_tag
from server.erasure.store import refusals as erasure_refusals
from server.memory.store import write_fence

T0 = 1_800_000_000.0
ORG = "fa00"


def _scope_id(kind: str, value: str) -> str:
    """The 8 hex characters a fence id starts with, as storage-authority.md derives them."""
    scope = json.dumps([kind, ORG, value], separators=(",", ":"))
    return hashlib.sha256(scope.encode()).hexdigest()[:8]


ORG_ID = _scope_id("org", "")
DASH_ID = _scope_id("user_id", "-")
NS1_ID = _scope_id("namespace", "ns1")


def _extraction(
    rid: str, start: float, seconds: float, status: str = "200", message: str = ""
) -> dict[str, Any]:
    """A run's record of one `memory.set_from_messages` call."""
    return {
        "rid": rid,
        "ns": "ns0",
        "start": start,
        "end": start + seconds,
        "status": status,
        "message": message,
        "written": 40 if status == "200" else 0,
    }


def _completions(*rids: str, op: str = "memory.set_from_messages") -> list[dict[str, Any]]:
    return [{"kind": "completion", "t": T0, "op": op, "rid": rid} for rid in rids]


def _fence(side: str, start: float, end: float, **more: Any) -> dict[str, Any]:
    """A probe record of one refusal-fenced block, admitted at `end` unless `outcome` says
    otherwise."""
    record: dict[str, Any] = {
        "kind": "fence",
        "t": end,
        "op": "memory.set_from_messages",
        "rid": "r",
        "side": side,
        "fenced_by": "names",
        "start": start,
        "admitted": end,
        "released": end + 0.1,
        "waited_s": end - start,
        "outcome": "admitted",
        "fence": "",
        "restarts": [],
        "names": {},
    }
    record.update(more)
    if record["outcome"] != "admitted":
        record["admitted"] = record["released"] = None
    return record


# --- completions per extraction (k) and the rest of an extraction (w1) -----------------------


def test_k_counts_the_model_completions_of_each_extraction_that_answered() -> None:
    extractions = [
        _extraction("a", T0, 15),
        _extraction("b", T0 + 15, 15),
        _extraction("c", T0 + 30, 60, status="503"),  # its completions are not an extraction's
    ]
    probes = [
        *_completions("a", "a", "b", "b", "b", "c", "c", "c", "c"),
        *_completions("", op="worker.extraction_queue"),  # a deferred capture's
    ]
    assert fa.completions_per_extraction(probes, extractions) == 2.5


def test_k_is_none_when_no_extraction_answered() -> None:
    assert fa.completions_per_extraction([], [_extraction("a", T0, 60, status="503")]) is None


def test_w1_is_the_mean_extraction_time_less_its_model_time() -> None:
    # k = 2.5 completions of 5,000 ms: 12.5 s of model time in each extraction.
    extractions = [_extraction("a", T0, 15.2), _extraction("b", T0 + 16, 15.6)]
    extractions.append(_extraction("c", T0 + 32, 60, status="503"))  # not an extraction's time
    assert fa.rest_of_extraction_s(extractions, k=2.5, delay_ms=5000) == pytest.approx(2.9)


def test_the_model_bound_rate_divides_the_writers_by_an_extraction_cycle() -> None:
    # 32 writers, each extraction 12.5 s of model time and 3 s of the rest: 15.5 s a cycle.
    assert fa.model_bound_per_min(32, k=2.5, delay_ms=5000, w1_s=3.0) == pytest.approx(123.87, 0.01)


# --- the erasure window -------------------------------------------------------------------------


def test_the_erasure_window_opens_one_cycle_before_the_request_and_closes_at_the_saga_end() -> None:
    erasure = {"requested": T0 + 120, "finished": T0 + 130, "status": "completed"}
    assert fa.erasure_window(erasure, cycle_s=15.5, run_end=T0 + 300) == (T0 + 104.5, T0 + 130)


def test_an_erasure_that_did_not_complete_keeps_its_window_open_to_the_run_end() -> None:
    # Its open ledger row refuses the org's intake for the rest of the run.
    erasure = {"requested": T0 + 120, "finished": T0 + 125, "status": "failed"}
    assert fa.erasure_window(erasure, cycle_s=15.5, run_end=T0 + 300) == (T0 + 104.5, T0 + 300)


def test_a_run_without_an_erasure_has_no_window() -> None:
    assert fa.erasure_window(None, cycle_s=15.5, run_end=T0 + 60) is None


def test_throughput_and_refusals_are_counted_outside_the_window_and_listed_apart_inside() -> None:
    window = (T0 + 104.5, T0 + 130)
    deadline = fa.ADMISSION_DEADLINE_MESSAGE
    intake = fa.INTAKE_MESSAGE + " (namespace ns0)"
    extractions = [
        _extraction("a", T0 + 10, 15),
        # inside: waited at admission into the window, then met the open ledger row
        _extraction("w", T0 + 50, 60, status="503", message=intake),
        _extraction("b", T0 + 100, 60, status="503", message=deadline),
        _extraction("c", T0 + 110, 15),  # inside: started in the window
        _extraction("d", T0 + 111, 0.1, status="503", message=intake),
        _extraction("e", T0 + 112, 60, status="503", message=deadline),
        _extraction("f", T0 + 131, 15),
        _extraction("g", T0 + 140, 1, status="503", message=intake),
    ]
    # The writers started requests for 180 s: 25.5 s of it in the window.
    got = fa.throughput(extractions, window, started=T0, stop=T0 + 180)
    assert got["outside"] == {
        "minutes": pytest.approx(154.5 / 60),
        "extractions": 2,
        "per_min": pytest.approx(2 / (154.5 / 60)),
        "refused_503": {"admission_deadline": 1, "intake_waits_for_erasure": 1},
        "other_errors": {},
    }
    assert got["inside"] == {
        "extractions": 1,
        "refused_503": {"admission_deadline": 1, "intake_waits_for_erasure": 2},
        "other_errors": {},
    }


def test_without_a_window_every_extraction_counts() -> None:
    extractions = [_extraction("a", T0, 15), _extraction("b", T0 + 15, 15, "500", "boom")]
    got = fa.throughput(extractions, None, started=T0, stop=T0 + 60)
    assert got["outside"]["extractions"] == 1
    assert got["outside"]["per_min"] == pytest.approx(1.0)
    assert got["outside"]["other_errors"] == {"500 boom": 1}


# --- the query_log cross-check of admission waits -------------------------------------------


def _st(start: float, seconds: float, *, lock: bool = True, read: bool = False, **more: Any) -> Any:
    return fa.Statement(
        start=start,
        end=start + seconds,
        lock=lock,
        read=read,
        busy=more.get("busy", False),
        finished=more.get("finished", True),
        code=more.get("code", 0),
    )


def test_an_admission_is_a_run_of_lock_statements_with_a_read_and_no_other_statement() -> None:
    statements = [
        _st(0.0, 0.004, read=True),  # read, insert: an admission of 0.010 s
        _st(0.005, 0.005),
        _st(0.012, 0.050, lock=False),  # the policy read and the send
        _st(0.070, 0.020, lock=False),
        _st(0.091, 0.010),  # the release, then the next admission: one run, 0.169 s
        _st(0.110, 0.003, read=True, busy=True),
        _st(0.200, 0.003, read=True),
        _st(0.204, 0.056),
        _st(0.300, 0.040, lock=False),
        _st(0.341, 0.010),  # a release alone: no read, so no admission
    ]
    assert fa.admission_runs(statements) == pytest.approx([0.010, 0.169])


def test_a_gap_over_two_seconds_ends_an_admission_and_a_failed_insert_belongs_to_it() -> None:
    statements = [
        _st(0.0, 0.010, read=True),
        _st(0.011, 0.005, finished=False, code=999),  # raced: Node exists
        _st(0.020, 0.010),
        _st(2.5, 0.010, read=True),  # 2.47 s after the last one ended: a new admission
        _st(2.511, 0.010),
    ]
    assert fa.admission_runs(statements) == pytest.approx([0.030, 0.021])


def test_a_request_summary_counts_finished_statements_and_its_quiet_model_time() -> None:
    statements = [
        _st(0.0, 0.010, lock=False),  # fetch the existing memories
        _st(12.6, 0.004, read=True, busy=True),  # 12.59 s with no statement: the model
        _st(12.61, 0.004, finished=False, code=999),
        _st(12.62, 0.004, read=True),
        _st(12.63, 0.004),
        _st(12.64, 0.050, lock=False),
        _st(12.70, 0.010),
    ]
    summary = fa.summarize_request(statements)
    assert summary == {
        "lock": 4,  # the raced insert did not finish
        "other": 2,
        "busy_reads": 1,
        "conflicts": 1,
        "admissions_s": [pytest.approx(0.034)],
        "quiet_s": pytest.approx(12.59),
    }


# --- publisher refusals on a deletion's stripes, by scope ----------------------------------------


def test_a_publisher_refusal_on_a_stripe_a_deletion_held_is_counted_by_its_scope() -> None:
    # A forget at user '-' in ns1 held every stripe of ns1 (its own scope) and one stripe of
    # the org and of user '-' from T0+10 to T0+11.
    forget = _fence(
        "forget",
        T0 + 9,
        T0 + 10,
        released=T0 + 11,
        names={f"{ORG_ID}/3": T0 + 10, f"{DASH_ID}/7": T0 + 10, f"{NS1_ID}/5": T0 + 9.5},
    )
    publish = [
        _fence("publish", T0 + 10.5, T0 + 10.9, fence=f"{ORG_ID}/3"),
        _fence("publish", T0 + 10.2, T0 + 12, fence=f"{DASH_ID}/7"),
        _fence("publish", T0 + 9.6, T0 + 9.8, fence=f"{NS1_ID}/5"),  # held since 9.5
        _fence("publish", T0 + 9.0, T0 + 9.4, fence=f"{NS1_ID}/5"),  # before the forget took it
        _fence("publish", T0 + 11.5, T0 + 12, fence=f"{ORG_ID}/3"),  # after it released
        _fence("publish", T0 + 10.5, T0 + 10.9, fence=f"{ORG_ID}/4"),  # a stripe it never held
        _fence("publish", T0 + 10.5, T0 + 10.9, fence=""),  # a key fence
        _fence(
            "publish", T0 + 10.5, T0 + 70, fence=f"{ORG_ID}/3", outcome="admission_deadline"
        ),  # refused: its admission ended at its deadline
    ]
    got = fa.refusals_on_deletion_stripes([forget, *publish], ORG)
    assert got == {"org": 2, "user '-'": 1, "own": 1}


# --- the log-line verdict (UX4) -------------------------------------------------------------------


def _line(t: float, message: str) -> str:
    return f"{t:.3f} WARNING server.core.lease_writes {message}"


def test_each_refused_slot_or_gate_admission_needs_its_log_line() -> None:
    fences = [
        _fence(
            "publish",
            T0,
            T0 + 60,
            fenced_by="slots",
            outcome="admission_deadline",
            fence="1a2b3c4d/gate",
        ),
        _fence(
            "forget",
            T0,
            T0 + 0.3,
            fenced_by="gates",
            outcome="left_to_expire",
            fence="1a2b3c4d/5",
        ),
        _fence(
            "drain",
            T0,
            T0 + 60,
            fenced_by="gates",
            outcome="admission_deadline",
            fence="1a2b3c4d/6",
        ),
        # A plain admission (main's, a writer mutex's) logs no line and needs none.
        _fence("publish", T0, T0 + 60, outcome="admission_deadline", fence="1a2b3c4d/9"),
    ]
    lines = [
        _line(
            T0 + 60,
            "lease_writes: admission refused: kind=admission_deadline fence=1a2b3c4d/gate "
            "waited_s=60.00 side=publish",
        ),
        _line(
            T0 + 0.3,
            "lease_writes: admission refused: kind=left_to_expire fence=1a2b3c4d/5 "
            "waited_s=0.31 side=delete passes=1 slept_s=0.00 restarts=none",
        ),
        "a line of another logger with no stamp",
    ]
    got = fa.log_line_verdict(fences, lines)
    assert got["refused"] == 3
    assert got["refused_logged"] == 2
    assert got["missing"] == ["admission_deadline 1a2b3c4d/6 side=delete"]
    assert got["passed"] is False


def test_a_deletion_that_restarted_needs_a_waited_again_line_or_a_refused_line_with_its_passes() -> (
    None
):
    fences = [
        _fence("forget", T0, T0 + 13, fenced_by="gates", restarts=["left_to_expire"]),
        _fence(
            "drain",
            T0,
            T0 + 60,
            fenced_by="gates",
            outcome="admission_deadline",
            fence="1a2b3c4d/5",
            restarts=["cap", "cap"],
        ),
        _fence("forget", T0, T0 + 0.2, fenced_by="gates"),  # one pass: no line
        # Restarted, then ended by the lease store or a cancel: no line either.
        _fence(
            "forget", T0, T0 + 5, fenced_by="gates", outcome="LeaseUnavailable", restarts=["cap"]
        ),
        _fence("drain", T0, T0 + 5, fenced_by="gates", outcome="CancelledError", restarts=["cap"]),
    ]
    lines = [
        _line(
            T0 + 13,
            "lease_writes: deletion waited again: passes=2 slept_s=12.40 waited_s=13.02 "
            "restarts=left_to_expire:1a2b3c4d/5",
        ),
        _line(
            T0 + 60,
            "lease_writes: admission refused: kind=admission_deadline fence=1a2b3c4d/5 "
            "waited_s=60.00 side=delete passes=3 slept_s=0.00 "
            "restarts=cap:1a2b3c4d/5,cap:1a2b3c4d/5",
        ),
    ]
    got = fa.log_line_verdict(fences, lines)
    assert (got["restarted"], got["restart_missing"], got["missing"]) == (2, [], [])
    assert got["passed"] is True
    # Without the waited-again line the restarted forget is listed.
    got = fa.log_line_verdict(fences, lines[1:])
    assert got["restart_missing"] == ["admitted after passes=2 side=delete"]
    assert got["passed"] is False


def test_overlapping_holds_of_one_gate_join_into_one_hold() -> None:
    gate, other = "1a2b3c4d/gate", "5e6f7a8b/gate"
    fences = [
        _fence("forget", T0, T0, released=T0 + 1.0, names={gate: T0, "1a2b3c4d/3": T0}),
        _fence("forget", T0, T0 + 0.5, released=T0 + 1.8, names={gate: T0 + 0.5}),
        _fence("forget", T0, T0 + 5, released=T0 + 5.3, names={gate: T0 + 5}),  # apart
        _fence("forget", T0, T0 + 2, released=T0 + 3.0, names={other: T0 + 2}),
        _fence("drain", T0, T0, released=T0 + 9.0, names={gate: T0}),  # a drain's gate
        _fence("forget", T0, T0 + 70, outcome="admission_deadline"),  # never held one
    ]
    assert fa.longest_gate_hold(fences) == pytest.approx(1.8)
    assert fa.longest_gate_hold(fences[-2:]) is None


def _summary_inputs() -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    """A 2-writer run of 180 s with its probe records and a 1-writer baseline: k = 2.5
    completions of 5,000 ms and w1 = 3 s, so a 15.5 s cycle and an erasure window from
    T0+104.5 to T0+130."""
    intake = fa.INTAKE_MESSAGE + " (namespace ns0)"
    gate = f"{NS1_ID[:4]}aaaa/gate"
    summary = {"busy_reads": 1, "conflicts": 0, "admissions_s": [0.01], "quiet_s": 12.5}
    run = {
        "org": ORG,
        "build": "abc",
        "writers": 2,
        "seconds": 180,
        "started": T0,
        "stop": T0 + 180,
        "ended": T0 + 190,
        "extractions": [
            _extraction("a", T0 + 10, 15.5),
            _extraction("b", T0 + 30, 15.5),
            _extraction("c", T0 + 112, 60, status="503", message=intake),
        ],
        "deletes": [
            {"rid": "d1", "start": T0 + 20, "end": T0 + 20.4, "status": "200"},
            {"rid": "d2", "start": T0 + 40, "end": T0 + 40.6, "status": "200"},
            # Inside the window, behind the drain: in no forget measure.
            {"rid": "d3", "start": T0 + 121, "end": T0 + 130, "status": "200"},
        ],
        "erasure": {"requested": T0 + 120, "finished": T0 + 130, "status": "completed"},
        "deferred": [],
        "queue": [],
        "host": {"load_1m_max": 3.0, "cores": 14, "memory_stall_pct_max": 0.0},
        "query_log": {
            "requests": {
                "a": {"lock": 20, "other": 80, **summary},
                "b": {"lock": 28, "other": 80, **summary},
                "c": {"lock": 500, "other": 10, **summary},  # inside the window
            },
            "lock_ms": {"p50": 3.0, "p90": 5.0, "p99": 9.0},
            "key_exists": 0,
            "memory_refusals": 0,
        },
    }
    probes = [
        *_completions("a", "a", "b", "b", "b"),
        _fence("publish", T0 + 11, T0 + 11.02, released=T0 + 11.52),
        _fence("publish", T0 + 31, T0 + 31.05, released=T0 + 31.85),  # H: held 0.8 s
        _fence("forget", T0 + 20, T0 + 20.3, released=T0 + 20.4, names={gate: T0 + 20.3}),
        _fence("forget", T0 + 40, T0 + 40.5, released=T0 + 40.6, names={gate: T0 + 40.5}),
        _fence("publish", T0 + 40.45, T0 + 40.53, released=T0 + 40.63, fence=gate),
        _fence("drain", T0 + 120.1, T0 + 120.2, released=T0 + 120.4),
        # Inside the window: G (held 0.2 s) counts it, no forget wait does.
        _fence("forget", T0 + 121, T0 + 130, released=T0 + 130.2, names={gate: T0 + 130}),
    ]
    baseline = {"writers": 1, "w1_s": 3.0, "k": 2.5, "forget_op_ms": {"p99": 500.0}}
    return run, probes, baseline


def test_the_report_sets_the_window_from_the_cycle_and_judges_each_bound() -> None:
    run, probes, baseline = _summary_inputs()
    servers = [{"kind": "source", "t": T0 - 5, "llm_delay_ms": 5000, "build": "abc"}]
    got = fa.summarize(run, probes, servers, [], baseline)
    assert got["erasure_window"] == pytest.approx((T0 + 104.5, T0 + 130))
    assert (got["k"], got["w1_s"], got["llm_delay_ms_for_later_runs"]) == (2.5, 3.0, 5000)
    assert got["model_bound_per_min"] == pytest.approx(2 * 60 / 15.5)
    assert got["throughput"]["outside"]["extractions"] == 2
    assert got["lock_share"] == pytest.approx(24 / 104)
    assert got["forget_op_ms"]["n"] == 2 and got["forget_op_ms"]["p99"] == pytest.approx(600)
    assert got["forget_admission_wait_s"]["p99"] == pytest.approx(0.5)
    assert got["H_longest_publication_hold_s"] == pytest.approx(0.8)
    assert got["G_longest_forget_gate_hold_s"] == pytest.approx(0.2)
    assert got["forget_admission_wait_bound_s"] == pytest.approx(1.75)  # 2·H + 0.05 + 0.1
    assert got["gated_publisher_wait_bound_s"] == pytest.approx(0.5)  # 2·G + 0.05 + 0.05
    assert got["no_verdict"] == []
    assert got["verdicts"] == {
        "no_admission_deadline_outside": True,
        "publication_admission_wait_p99_at_most_100ms": True,
        "rate_at_least_0_8_of_model_bound": False,  # 0.78/min against 7.7
        "no_intake_refusal_outside": True,
        "forget_admission_wait_p99_within_bound": True,
        # 600 ms ≤ 500 + 500: the forget held 9 s behind the drain is not in its p99.
        "forget_op_p99_within_bound": True,
        "gated_publisher_waits_within_bound": True,
        "user_erasure_drain_at_most_2s": True,
        "log_lines_complete": True,
    }


def test_the_report_gives_no_rate_verdict_when_k_or_the_model_time_moved() -> None:
    run, probes, baseline = _summary_inputs()
    servers = [{"kind": "source", "t": T0 - 5, "llm_delay_ms": 5000, "build": "abc"}]
    got = fa.summarize(run, probes, servers, [], {**baseline, "k": 2.0})
    assert got["verdicts"]["rate_at_least_0_8_of_model_bound"] is None
    # Served at 4,000 ms: 10 s of model time an extraction, not 12.5 s.
    servers[0]["llm_delay_ms"] = 4000
    got = fa.summarize(run, probes, servers, [], baseline)
    assert got["no_verdict"] == [
        "an extraction held 10.0 s of model time, not 12.5 s: serve with --llm-delay-ms 5000"
    ]


def test_a_gated_publisher_fails_its_verdict_when_no_forget_took_a_gate() -> None:
    run, probes, baseline = _summary_inputs()
    servers = [{"kind": "source", "t": T0 - 5, "llm_delay_ms": 5000, "build": "abc"}]
    for p in probes:
        if p["kind"] == "fence" and p["side"] == "forget":
            p["names"] = {}
    got = fa.summarize(run, probes, servers, [], baseline)
    assert got["G_longest_forget_gate_hold_s"] is None
    assert got["verdicts"]["gated_publisher_waits_within_bound"] is False


@pytest.mark.parametrize(
    "setting",
    ["llm_provider", "embedder", "embedder_without_key", "background_workers"],
    ids=lambda s: s,
)
def test_serve_refuses_a_provider_or_worker_that_is_not_free(
    setting: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hosted embedder is refused with its key and without it: without it no fake stands
    in, so the run would measure refused embedding calls."""
    from server.embedding import embedder
    from server.settings import settings

    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(settings, "background_workers", "off")
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "embedding_model", "fake-ngram-1024")
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    if setting == "llm_provider":
        monkeypatch.setattr(settings, "llm_provider", "openai")
    elif setting.startswith("embedder"):
        monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
        key = "" if setting == "embedder_without_key" else "sk-test-not-real"
        monkeypatch.setattr(embedder, "provider_key", lambda p: key)
    elif setting == "background_workers":
        monkeypatch.setattr(settings, "background_workers", "auto")
    args = argparse.Namespace(
        port=0, llm_delay_ms=1.0, probe=str(tmp_path / "probe"), log=str(tmp_path / "log")
    )
    with pytest.raises(SystemExit, match="LOOM_LLM_PROVIDER=fake"):
        fa.serve(args)
    assert not (tmp_path / "probe").exists()


def test_log_lines_are_read_inside_the_run_window_only() -> None:
    refused = (
        "lease_writes: admission refused: kind=admission_deadline fence=1a2b3c4d/gate "
        "waited_s=60.00 side=publish"
    )
    lines = [_line(T0 - 5, refused), _line(T0 + 5, refused), _line(T0 + 500, refused), "torn"]
    assert fa.lines_in_window(lines, (T0, T0 + 300)) == [_line(T0 + 5, refused)]


# --- the probes and the fake model, inside a server process ------------------------------------


class _Lease:
    def __init__(self, name: str, renewed_at: float) -> None:
        self.name = name
        self.renewed_at = renewed_at


STRIPE = "memory_refusal/" + "ab" * 32 + "/3"
GATE = "memory_gate/" + "ab" * 32
KEY = "memory_insert/" + "cd" * 32


def _keep_ordered_admission(monkeypatch: pytest.MonkeyPatch) -> None:
    """Put back, after the test, the ordered deletions' functions a build may have, which
    `install_probes` wraps."""
    for module, name in ((lease_writes, "_admit_ordered"), (leases, "take_ordered")):
        if hasattr(module, name):
            monkeypatch.setattr(module, name, getattr(module, name))


async def test_the_probes_record_each_refusal_fenced_block_with_its_side_and_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Stand-ins that call each other through the module attributes the probes replace.
    async def admit(names: list[str], ttl: float, ch: Any, wait_s: float) -> list[_Lease]:
        busy = "1a2b3c4d/9"
        waits = lease_writes._admissions.get()
        if waits is not None:
            waits.append((0.25, busy))
        if "refuse" in names:
            raise lease_writes.FenceUnavailableError(
                "write fence admission exceeded its deadline", kind="admission_deadline", fence=busy
            )
        return [_Lease(n, renewed_at=1.0) for n in names]

    @asynccontextmanager
    async def fenced_many(names: list[str], **kwargs: Any) -> AsyncIterator[Callable]:
        await lease_writes._admit(names, 60.0, None, kwargs.get("wait_s", 0.0))
        yield lambda uncertain: None

    @asynccontextmanager
    async def checked_write(rows: list[Any], **kwargs: Any) -> AsyncIterator[None]:
        async with lease_writes.fenced_many([KEY, STRIPE], wait_s=60):
            yield

    async def drain(org: str, kind: str, value: str) -> None:
        async with lease_writes.fenced_many([STRIPE], wait_s=60):
            pass

    monkeypatch.setattr(lease_writes, "_admit", admit)
    monkeypatch.setattr(lease_writes, "fenced_many", fenced_many)
    monkeypatch.setattr(write_fence, "checked_write", checked_write)
    monkeypatch.setattr(erasure_refusals, "_drain", drain)
    _keep_ordered_admission(monkeypatch)
    path = tmp_path / "probe.jsonl"
    with path.open("a") as out:
        fa.install_probes(fa.emitter(out))
        with query_tag("memory.set_from_messages rid-1"):
            async with write_fence.checked_write([], refuse_values=False):
                pass
            async with write_fence.checked_write([], refuse_values=True):
                pass
            await erasure_refusals._drain(ORG, "user_id", "u")
            async with lease_writes.fenced_many(["definition.writer/o"], wait_s=1):
                pass  # a writer mutex: no record
            with pytest.raises(lease_writes.FenceUnavailableError):
                async with lease_writes.fenced_many([STRIPE, "refuse"], wait_s=60):
                    pass
    records = [json.loads(line) for line in path.read_text().splitlines()]
    assert [(r["side"], r["outcome"], r["fence"], r["rid"]) for r in records] == [
        ("publish", "admitted", "1a2b3c4d/9", "rid-1"),
        ("forget", "admitted", "1a2b3c4d/9", "rid-1"),
        ("drain", "admitted", "1a2b3c4d/9", "rid-1"),
        ("publish", "admission_deadline", "1a2b3c4d/9", "rid-1"),
    ]
    first, forget, drain_record, refused = records
    assert first["waited_s"] == 0.25 and first["released"] >= first["admitted"]
    # A deletion lists the stripes it held, by fence id, with when it took each; a
    # publisher's names are not kept.
    assert list(forget["names"]) == [f"{'ab' * 4}/3"] and first["names"] == {}
    assert refused["admitted"] is None and refused["released"] is None


async def test_an_ordered_deletion_records_its_gate_and_each_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A build whose deletions take their gates, then their stripes in order.
    async def take_ordered(steps: list[str], *, restarts: list[Any], **kwargs: Any) -> Any:
        restarts.append(("cap", STRIPE, 0.0))
        return [_Lease(GATE, renewed_at=1.0), _Lease(STRIPE, renewed_at=1.5)]

    async def admit_ordered(steps: list[str], ttl: float, ch: Any, wait_s: float) -> Any:
        return await leases.take_ordered(steps, ttl_s=ttl, wait_s=wait_s, restarts=[])

    @asynccontextmanager
    async def fenced_many(names: list[str], **kwargs: Any) -> AsyncIterator[Callable]:
        await lease_writes._admit_ordered([*kwargs["gates"], *names], 60.0, None, 60.0)
        yield lambda uncertain: None

    async def drain(org: str, kind: str, value: str) -> None:
        async with lease_writes.fenced_many([STRIPE], gates=[GATE], wait_s=60):
            pass

    monkeypatch.setattr(leases, "take_ordered", take_ordered, raising=False)
    monkeypatch.setattr(lease_writes, "_admit_ordered", admit_ordered, raising=False)
    monkeypatch.setattr(lease_writes, "_admit", lease_writes._admit)
    monkeypatch.setattr(lease_writes, "fenced_many", fenced_many)
    monkeypatch.setattr(write_fence, "checked_write", write_fence.checked_write)
    monkeypatch.setattr(erasure_refusals, "_drain", drain)
    path = tmp_path / "probe.jsonl"
    with path.open("a") as out:
        fa.install_probes(fa.emitter(out))
        await erasure_refusals._drain(ORG, "user_id", "u")
    (record,) = [json.loads(line) for line in path.read_text().splitlines()]
    assert (record["side"], record["fenced_by"], record["restarts"]) == ("drain", "gates", ["cap"])
    gate, stripe = record["names"].items()
    assert (gate[0], stripe[0]) == (f"{'ab' * 4}/gate", f"{'ab' * 4}/3")
    assert stripe[1] - gate[1] == pytest.approx(0.5)  # each name when it was taken


def test_the_fake_model_turns_each_transcript_sentence_into_a_fact() -> None:
    import random

    messages = fa.transcript(random.Random(1), "w003n00012")
    assert len(messages) == fa.SENTENCES // 2
    prompt = "Existing memories: none.\n" + "\n".join(f"[user] {m['content']}" for m in messages)
    facts = fa.transcript_facts(prompt)["facts"]
    assert len(facts) == fa.SENTENCES
    assert len({f["key"] for f in facts}) == fa.SENTENCES
    assert facts[0]["key"] == "w003n00012_f00"
    assert not facts[0]["value"].startswith("Fact")  # a stored value never reads as a sentence
