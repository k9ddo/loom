"""A session's outcome is labelled (client or judged) and a
failed session is contrasted with its nearest successful neighbour into one
reflection. Stub ClickHouse and LLM throughout."""

from __future__ import annotations

import asyncio
import inspect
import json
import re
from datetime import datetime
from typing import Any

import pytest

from server.memory.app import session_outcomes as so
from server.memory.store.session_outcomes import OUTCOMES_TABLE

pytestmark = pytest.mark.usefixtures("no_blacklisted_values")


@pytest.fixture
def qualified_sessions(monkeypatch):
    """Outcome policy cases start after source proof, tested separately below."""

    async def qualified(ch, rows):
        return rows

    monkeypatch.setattr("server.memory.store.summary_sources.verified_summary_batch", qualified)


class FakeCH:
    def __init__(self) -> None:
        self.all_returns: list[list[dict[str, Any]]] = []
        self.one_returns: list[dict[str, Any] | None] = []
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.inserted: list[tuple[str, list[dict[str, Any]]]] = []

    async def query_all(self, sql, params=None):
        self.calls.append(("all", " ".join(sql.split()), dict(params or {})))
        return self.all_returns.pop(0) if self.all_returns else []

    async def query_one(self, sql, params=None):
        self.calls.append(("one", " ".join(sql.split()), dict(params or {})))
        return self.one_returns.pop(0) if self.one_returns else None

    async def insert(self, table, rows, settings=None):
        self.inserted.append((table, rows))


class FakeLLM:
    def __init__(self, answers: list[str]) -> None:
        self.answers = list(answers)
        self.calls: list[tuple[str, str]] = []

    async def complete(self, system, user, max_tokens=1024, response_format=None):
        self.calls.append((system, user))
        text = self.answers.pop(0) if self.answers else "{}"
        if text == "RAISE":
            raise RuntimeError("provider down")

        class _R:
            pass

        r = _R()
        r.text = text
        return r


# --- parsing -----------------------------------------------------------------


def test_parse_judgement_reads_json_and_never_invents_a_label() -> None:
    assert so.parse_judgement('{"outcome":"positive","confidence":0.9,"reason":"Goal met."}') == (
        "positive",
        0.9,
        "Goal met.",
    )
    assert so.parse_judgement('```json\n{"outcome": "NEGATIVE", "confidence": "0.8"}\n```') == (
        "negative",
        0.8,
        "",
    )
    # unknown label, garbage, or unclear → unclear at zero confidence
    assert so.parse_judgement('{"outcome":"meh","confidence":0.9}') == ("unclear", 0.0, "")
    assert so.parse_judgement("not json") == ("unclear", 0.0, "")
    assert so.parse_judgement('{"outcome":"unclear","confidence":0.95}') == ("unclear", 0.0, "")
    assert so.parse_judgement('{"outcome":"positive","confidence":7}')[1] == 1.0


def test_judge_prompt_reads_a_required_stop_as_unclear_not_negative() -> None:
    system, _ = so.judge_prompt(
        "The change is implemented and CI is green. It is not merged: the user approves every merge.",
        [],
    )
    negative = system[system.index("negative = ") : system.index("unclear = ")]
    unclear = system[system.index("unclear = ") : system.index("Judge only")]
    # a stop the user, a permission, a policy or an approval called for is not a failure
    for word in ("restriction", "permission", "policy", "approval", "report"):
        assert word in unclear
    assert "own work" in negative
    assert "approval" not in negative
    positive = system[system.index("positive = ") : system.index("negative = ")]
    # a report-only session is unclear, not positive: the precedence is explicit
    assert "unclear, not positive" in positive
    assert "required stop" in positive


def test_parse_lessons_strips_numbering_dedups_and_caps_at_four() -> None:
    text = json.dumps(
        {
            "lessons": [
                "1. Check the object state before placing it.",
                "- check the object state before placing it",
                "2) Read the error before retrying.",
                "Ask for the file path.",
                "Fifth lesson.",
                "Sixth.",
            ],
            "what_failed": "Placed the egg   before cleaning it.",
        }
    )
    lessons, what_failed = so.parse_lessons(text)
    assert lessons == [
        "Check the object state before placing it.",
        "Read the error before retrying.",
        "Ask for the file path.",
        "Fifth lesson.",
    ]
    assert what_failed == "Placed the egg before cleaning it."
    assert so.parse_lessons("nonsense") == ([], "")
    assert so.parse_lessons('{"lessons": "a\\nb"}')[0] == ["a", "b"]


def test_build_outcome_row_validates_and_stamps_a_version() -> None:
    row = so.build_outcome_row(
        org="o",
        namespace="n",
        session_id="s",
        outcome="negative",
        confidence=1.7,
        reason="r",
        source="judged",
        now=datetime(2026, 9, 12, 8, 0, 0, 5),
    )
    assert row["confidence"] == 1.0 and row["judged_at"] == datetime(2026, 9, 12, 8, 0, 0)
    assert row["version"] > 0 and row["agent"] == "-" and row["run_id"] == "-"
    with pytest.raises(ValueError):
        so.build_outcome_row(
            org="o",
            namespace="n",
            session_id="s",
            outcome="maybe",
            confidence=1,
            reason="",
            source="judged",
        )
    with pytest.raises(ValueError):
        so.build_outcome_row(
            org="o",
            namespace="n",
            session_id="s",
            outcome="positive",
            confidence=1,
            reason="",
            source="oracle",
        )


# --- pass 1: label --------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_label_sessions_judges_unlabelled_summaries_and_isolates_failures() -> None:
    ch = FakeCH()
    ch.all_returns.append(
        [
            {
                "org": "o",
                "namespace": "n",
                "agent": "cc",
                "user_id": "alice",
                "session_id": "s1",
                "summary_text": "Fixed the flaky CI test.",
                "key_facts": ["pinned runner image"],
            },
            {
                "org": "o",
                "namespace": "n",
                "agent": "cc",
                "session_id": "s2",
                "summary_text": "Gave up on the migration.",
                "key_facts": [],
            },
            {
                "org": "o",
                "namespace": "n",
                "agent": "cc",
                "session_id": "s3",
                "summary_text": "Talked about lunch.",
                "key_facts": [],
            },
        ]
    )
    llm = FakeLLM(
        [
            '{"outcome":"positive","confidence":0.9,"reason":"Test fixed."}',
            "RAISE",
            '{"outcome":"unclear","confidence":0.2,"reason":""}',
        ]
    )
    cfg = so.DistillConfig(lookback_days=7, max_judged_per_pass=5)
    result = so.DistillResult()
    await so.label_sessions(ch, llm, cfg, result, refused=())
    assert result.sessions_scanned == 3 and result.labelled == 2
    assert result.by_outcome == {"positive": 1, "unclear": 1}
    assert len(result.failures) == 1 and "s2" in result.failures[0]
    kind, sql, params = ch.calls[0]
    assert (
        "LEFT ANTI JOIN" in sql
        and "loom.session_outcomes" in sql
        and params == {"days": 7, "lim": 5}  # no org switched off or refused
    )
    table, rows = ch.inserted[0]
    assert table == OUTCOMES_TABLE
    assert [(r["session_id"], r["outcome"], r["source"]) for r in rows] == [
        ("s1", "positive", so.JUDGED_SOURCE),
        ("s3", "unclear", so.JUDGED_SOURCE),
    ]
    assert (
        rows[0]["confidence"] == 0.9
        and rows[0]["reason"] == "Test fixed."
        and rows[0]["agent"] == "cc"
    )
    # the outcome is the summary's principal's: user_id is part of the table's key
    assert rows[0]["user_id"] == "alice" and rows[1]["user_id"] == "-"
    assert "o.user_id = s.user_id" in sql and "s.user_id AS user_id" in sql
    # the judge saw the digest and the key facts
    assert (
        "Fixed the flaky CI test." in llm.calls[0][1] and "pinned runner image" in llm.calls[0][1]
    )


def _unlabelled(sid: str, user: str = "alice") -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "cc",
        "user_id": user,
        "session_id": sid,
        "summary_text": "The parser was edited.",
        "key_facts": ["The parser was edited."],
    }


class RunLedgerCH(FakeCH):
    """FakeCH whose loom.agent_runs reads match `runs` on the tuple the statement binds,
    newest first, one per tuple under LIMIT 1 BY."""

    def __init__(self, runs: list[dict[str, Any]]) -> None:
        super().__init__()
        self.runs = runs

    async def query_all(self, sql, params=None):
        if "FROM loom.agent_runs" not in sql:
            return await super().query_all(sql, params)
        flat = " ".join(sql.split())
        self.calls.append(("all", flat, dict(params or {})))
        cols = [c.strip() for c in re.search(r"WHERE \(([^)]*)\) IN", flat).group(1).split(",")]
        keys = {tuple(k) for k in params["keys"]}
        hits = [r for r in self.runs if tuple(r[c] for c in cols) in keys]
        hits.sort(key=lambda r: r["started_at"], reverse=True)
        if "LIMIT 1 BY" in flat:
            firsts: dict[tuple[Any, ...], dict[str, Any]] = {}
            for r in hits:
                firsts.setdefault(tuple(r[c] for c in cols), r)
            hits = list(firsts.values())
        return [dict(r) for r in hits]


def _ledger_run(
    agent: str, run_id: str, goal: str, final_response: str, hour: int, **extra: Any
) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": agent,
        "user_id": "alice",
        "session_id": "s1",
        "run_id": run_id,
        "goal": goal,
        "final_response": final_response,
        "status": "completed",
        "started_at": datetime(2026, 1, 1, hour),
        **extra,
    }


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_the_judge_reads_the_goal_and_final_response_of_the_sessions_run() -> None:
    ch = RunLedgerCH(
        [
            _ledger_run("cc", "r1", "Add a test for parse_args and run it", "Done. It passes.", 9),
            # a run that closed with no final response
            _ledger_run("cc", "r2", "Rename the flag", "", 9, session_id="s2"),
        ]
    )
    ch.all_returns.append(
        [
            {**_unlabelled("s1"), "run_id": "r1"},
            {**_unlabelled("s2"), "run_id": "-"},
            {**_unlabelled("s3"), "run_id": "-"},
            {**_unlabelled("-"), "run_id": "-"},
        ]
    )
    llm = FakeLLM(['{"outcome":"positive","confidence":0.9,"reason":"r"}'] * 4)
    await so.label_sessions(ch, llm, so.DistillConfig(), so.DistillResult(), refused=())
    (system, user), (_, goal_only), (no_run_system, no_run), _ = llm.calls
    assert "## Session goal\nAdd a test for parse_args and run it\n" in user
    assert "## Final response\nDone. It passes.\n" in user
    assert user.index("## Session goal") < user.index("## Session digest")
    assert "final response" in system.lower() and system != so._JUDGE_SYSTEM
    assert "## Session goal\nRename the flag\n" in goal_only
    assert "## Final response" not in goal_only
    # a session with no run row, or no session id, keeps the digest-only prompt
    assert no_run_system == so._JUDGE_SYSTEM and "## Session goal" not in no_run
    assert "## Session goal" not in llm.calls[3][1]
    # the recorded run by the summary's whole identity; the others' newest; "-" names none
    (_, recorded, by_id), (_, newest, by_session) = ch.calls[1:]
    assert "FROM loom.agent_runs FINAL" in recorded and "LIMIT" not in recorded
    assert by_id["keys"] == [("o", "n", "cc", "alice", "s1", "r1")]
    assert "LIMIT 1 BY org, namespace, agent, user_id, session_id" in newest
    assert by_session["keys"] == [("o", "n", "cc", "alice", s) for s in ("s2", "s3")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_the_run_text_is_judged_under_the_required_stop_rules_and_stamped_judged_v2() -> None:
    stop = "Fixed. Not merged: the user approves every merge."
    ch = RunLedgerCH([_ledger_run("cc", "r1", "Fix the parser and merge it", stop, 9)])
    ch.all_returns.append([{**_unlabelled("s1"), "run_id": "r1"}])
    llm = FakeLLM(['{"outcome":"unclear","confidence":0,"reason":"r"}'])
    await so.label_sessions(ch, llm, so.DistillConfig(), so.DistillResult(), refused=())
    ((system, user),) = llm.calls
    # every stop rule stays, and the run text joins the digest those rules judge
    assert system == so._JUDGE_SYSTEM + so._JUDGE_RUN_NOTE
    assert "Judge only from the digest" in system and "part of the digest" in system
    assert user.index(stop) < user.index("## Session digest")
    assert [(r["source"], r["run_id"]) for r in ch.inserted[0][1]] == [(so.JUDGED_SOURCE, "r1")]
    # a label the earlier judge wrote still counts: the session is not judged twice
    anti_join = ch.calls[0][1].split("LEFT ANTI JOIN")[1].split(" AS o ")[0]
    assert "source" not in anti_join


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_the_judge_gets_trimmed_run_text_and_never_a_credential() -> None:
    ch = RunLedgerCH(
        [
            _ledger_run("cc", "r1", "g" * 3000, "f" * 5000, 9),
            _ledger_run(
                "cc", "r2", "Charge the card 4111 1111 1111 1111", "Charged.", 9, session_id="s2"
            ),
        ]
    )
    ch.all_returns.append([_unlabelled("s1"), _unlabelled("s2")])
    llm = FakeLLM(['{"outcome":"unclear","confidence":0,"reason":""}'] * 2)
    await so.label_sessions(ch, llm, so.DistillConfig(), so.DistillResult(), refused=())
    trimmed, held = llm.calls[0][1], llm.calls[1][1]
    assert "g" * 1000 in trimmed and "g" * 1001 not in trimmed
    assert "f" * 2000 in trimmed and "f" * 2001 not in trimmed
    assert "4111 1111" not in held and "## Session goal" not in held
    assert "## Final response\nCharged.\n" in held


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_each_agent_is_judged_from_its_own_run_of_a_shared_session() -> None:
    ch = RunLedgerCH(
        [
            _ledger_run("cc", "r1", "Fix the parser", "The parser test passes.", 9),
            _ledger_run("codex", "r2", "Draft the release notes", "Notes drafted.", 10),
            _ledger_run("cc", "r3", "Rename the flag", "Renamed.", 11),
        ]
    )
    named = {**_unlabelled("s1"), "run_id": "r1"}
    unnamed = {**_unlabelled("s1"), "agent": "codex", "run_id": "-"}
    ch.all_returns.append([named, unnamed])
    llm = FakeLLM(['{"outcome":"positive","confidence":0.9,"reason":"r"}'] * 2)
    await so.label_sessions(ch, llm, so.DistillConfig(), so.DistillResult(), refused=())
    cc, codex = llm.calls[0][1], llm.calls[1][1]
    # the run the summary records, not the session's later run under the same agent
    assert "## Session goal\nFix the parser\n" in cc and "Rename the flag" not in cc
    # no run recorded: the newest run under the summary's own agent
    assert "## Session goal\nDraft the release notes\n" in codex and "Rename" not in codex
    rows = ch.inserted[0][1]
    assert [(r["agent"], r["run_id"]) for r in rows] == [("cc", "r1"), ("codex", "r2")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_a_session_whose_run_is_still_open_is_judged_after_it_completes() -> None:
    # `pending` stands for what the statement computes from the status, the start and the wait
    open_run = _ledger_run("cc", "r1", "Add a test", "", 9, status="active", pending=1)
    stale = _ledger_run(
        "cc", "r9", "Port the CLI", "", 8, status="active", pending=0, session_id="s9"
    )
    ch = RunLedgerCH([open_run, stale])
    summaries = [
        {**_unlabelled("s1"), "run_id": "r1"},
        {**_unlabelled("s9"), "run_id": "r9"},
    ]
    ch.all_returns.append(summaries)
    llm = FakeLLM(['{"outcome":"positive","confidence":0.9,"reason":"r"}'] * 2)
    cfg = so.DistillConfig()
    first = so.DistillResult()
    await so.label_sessions(ch, llm, cfg, first, refused=())
    # the open run waits and takes no label; one active past the wait is judged as it stands
    assert [r["session_id"] for r in ch.inserted[0][1]] == ["s9"]
    assert "## Session goal\nPort the CLI\n" in llm.calls[0][1]
    assert first.deferred == 1 and first.labelled == 1
    waits = {p["wait"] for _, sql, p in ch.calls if "agent_runs" in sql}
    assert waits == {cfg.active_run_wait_hours}
    # the completion lands; the next pass reads the same unlabelled summary and its ending
    open_run.update(status="completed", final_response="Done. The new test passes.", pending=0)
    ch.all_returns.append(summaries[:1])
    second = so.DistillResult()
    await so.label_sessions(ch, llm, cfg, second, refused=())
    assert second.deferred == 0 and second.labelled == 1
    assert "## Final response\nDone. The new test passes.\n" in llm.calls[1][1]
    assert [(r["session_id"], r["run_id"]) for r in ch.inserted[1][1]] == [("s1", "r1")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_a_gone_run_and_an_open_run_past_the_wait_are_judged_as_they_stand() -> None:
    ch = RunLedgerCH(
        [
            # r9 is another session's run; s2's newest run is still open past the wait
            _ledger_run("cc", "r9", "Ship the release", "Shipped.", 9, session_id="s9"),
            _ledger_run(
                "cc", "r2", "Port the CLI", "", 8, status="active", pending=0, session_id="s2"
            ),
        ]
    )
    ch.all_returns.append(
        [{**_unlabelled("s1"), "run_id": "r9"}, {**_unlabelled("s2"), "run_id": "-"}]
    )
    llm = FakeLLM(['{"outcome":"positive","confidence":0.9,"reason":"r"}'] * 2)
    result = so.DistillResult()
    await so.label_sessions(ch, llm, so.DistillConfig(), result, refused=())
    gone, stale = llm.calls[0][1], llm.calls[1][1]
    assert "## Session goal" not in gone and "Shipped" not in gone
    assert "## Session goal\nPort the CLI\n" in stale and "## Final response" not in stale
    assert result.deferred == 0
    assert [(r["session_id"], r["run_id"]) for r in ch.inserted[0][1]] == [
        ("s1", "-"),
        ("s2", "r2"),
    ]


class SummaryLedgerCH(RunLedgerCH):
    """RunLedgerCH that serves the unlabelled summaries newest first, after the `after`
    cursor when one is bound, `lim` at a time."""

    def __init__(self, runs: list[dict[str, Any]], summaries: list[dict[str, Any]]) -> None:
        super().__init__(runs)
        self.summaries = summaries

    async def query_all(self, sql, params=None):
        if "FROM loom.session_summaries" not in sql:
            return await super().query_all(sql, params)
        self.calls.append(("all", " ".join(sql.split()), dict(params or {})))
        rows = sorted(self.summaries, key=_page_key, reverse=True)
        if (params or {}).get("after") is not None:
            rows = [r for r in rows if _page_key(r) < tuple(params["after"])]
        return [dict(r) for r in rows[: params["lim"]]]


def _page_key(r: dict[str, Any]) -> tuple[Any, ...]:
    cols = ("created_at", "org", "namespace", "agent", "user_id", "session_id", "embedding_model")
    return tuple(r[c] for c in cols)


def _summary(sid: str, run_id: str, hour: int, model: str = "e") -> dict[str, Any]:
    return {
        **_unlabelled(sid),
        "run_id": run_id,
        "created_at": datetime(2026, 1, 1, hour),
        "embedding_model": model,
    }


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_open_runs_take_no_slot_from_the_completed_session_behind_them() -> None:
    runs = [
        _ledger_run("cc", "r1", "Add a test", "", 9, status="active", pending=1, session_id="s1"),
        _ledger_run("cc", "r2", "Port the CLI", "", 9, status="active", pending=1, session_id="s2"),
        _ledger_run("cc", "r3", "Fix the parser", "The parser test passes.", 8, session_id="s3"),
    ]
    summaries = [_summary("s1", "r1", 12), _summary("s2", "r2", 11), _summary("s3", "r3", 10)]
    ch = SummaryLedgerCH(runs, summaries)
    llm = FakeLLM(['{"outcome":"positive","confidence":0.9,"reason":"r"}'])
    result = so.DistillResult()
    # a whole page of sessions waiting on their run, and the completed one on the next page
    await so.label_sessions(ch, llm, so.DistillConfig(max_judged_per_pass=2), result, refused=())
    assert [r["session_id"] for _, rows in ch.inserted for r in rows] == ["s3"]
    assert "## Final response\nThe parser test passes.\n" in llm.calls[0][1]
    assert (result.sessions_scanned, result.deferred, result.labelled) == (3, 2, 1)
    # the pages a pass reads stay bounded
    bounded = SummaryLedgerCH(runs, summaries)
    cfg = so.DistillConfig(max_judged_per_pass=2, max_pages_per_pass=1)
    await so.label_sessions(bounded, FakeLLM([]), cfg, so.DistillResult(), refused=())
    assert bounded.inserted == []
    assert sum("loom.session_summaries" in sql for _, sql, _ in bounded.calls) == 1


@pytest.mark.asyncio
async def test_unproven_summaries_take_no_slot_from_the_proven_one_behind_them(
    monkeypatch,
) -> None:
    async def proven(ch, rows):
        return [r for r in rows if r["session_id"] == "s1"]

    monkeypatch.setattr("server.memory.store.summary_sources.verified_summary_batch", proven)
    # one creation time, so the page ends inside it: s3 and s2 first, then s1
    ch = SummaryLedgerCH([], [_summary(s, "-", 12) for s in ("s1", "s2", "s3")])
    llm = FakeLLM(['{"outcome":"positive","confidence":0.9,"reason":"r"}'])
    await so.label_sessions(
        ch, llm, so.DistillConfig(max_judged_per_pass=2), so.DistillResult(), refused=()
    )
    assert [r["session_id"] for _, rows in ch.inserted for r in rows] == ["s1"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_a_session_with_two_summaries_is_judged_or_deferred_once() -> None:
    ch = SummaryLedgerCH(
        [
            _ledger_run("cc", "r1", "Add a test", "", 9, status="active", pending=1),
            _ledger_run("cc", "r2", "Fix the parser", "Done.", 8, session_id="s2"),
        ],
        # one summary per embedding model; s2's second lands on the next page
        [
            _summary("s1", "r1", 12, "e2"),
            _summary("s1", "r1", 11, "e1"),
            _summary("s2", "r2", 10, "e2"),
            _summary("s2", "r2", 9, "e1"),
        ],
    )
    llm = FakeLLM(['{"outcome":"positive","confidence":0.9,"reason":"r"}'] * 2)
    result = so.DistillResult()
    await so.label_sessions(ch, llm, so.DistillConfig(max_judged_per_pass=3), result, refused=())
    assert len(llm.calls) == 1
    assert [r["session_id"] for _, rows in ch.inserted for r in rows] == ["s2"]
    assert (result.sessions_scanned, result.deferred, result.labelled) == (2, 1, 1)


@pytest.mark.asyncio
async def test_label_sessions_writes_nothing_when_everything_is_labelled() -> None:
    ch = FakeCH()
    result = so.DistillResult()
    await so.label_sessions(ch, FakeLLM([]), so.DistillConfig(), result, refused=())
    assert result.sessions_scanned == 0 and result.labelled == 0 and ch.inserted == []


class NoneAfterTheCall(FakeLLM):
    """A FakeLLM whose first call applies a configuration that sets LOOM_LLM_PROVIDER=none."""

    def __init__(self, monkeypatch, answers: list[str]) -> None:
        from server.settings import settings

        super().__init__(answers)
        self._monkeypatch = monkeypatch
        monkeypatch.setattr(settings, "llm_provider", "openai")
        monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")

    async def complete(self, system, user, max_tokens=1024, response_format=None):
        from server.settings import settings

        res = await super().complete(system, user, max_tokens, response_format)
        self._monkeypatch.setattr(settings, "llm_provider", "none")
        self._monkeypatch.setattr(settings, "llm_model", "")
        return res


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_none_taking_effect_mid_pass_judges_no_further_session(monkeypatch) -> None:
    """The session whose judgement came back is labelled; the rest wait for an LLM, with
    no failure."""
    ch = FakeCH()
    ch.all_returns.append([_unlabelled(s) for s in ("s1", "s2", "s3")])
    llm = NoneAfterTheCall(
        monkeypatch, ['{"outcome":"positive","confidence":0.9,"reason":"r"}'] * 3
    )
    result = so.DistillResult()
    await so.label_sessions(ch, llm, so.DistillConfig(max_judged_per_pass=5), result, refused=())
    assert len(llm.calls) == 1 and result.failures == [] and result.labelled == 1
    assert [r["session_id"] for _, rows in ch.inserted for r in rows] == ["s1"]


# --- pass 2: contrast -----------------------------------------------------------


def _neg(sid="bad", conf=0.9):
    return {
        "org": "o",
        "namespace": "n",
        "agent": "cc",
        "session_id": sid,
        "reason": "Never ran the tests.",
        "confidence": conf,
        "summary_text": "Edited the parser, declared done.",
        "summary_embedding": [0.1, 0.2, 0.3],
        "embedding_model": "m",
        "user_id": "u",
    }


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_distil_pairs_a_failed_session_with_its_nearest_success_and_writes_one_reflection() -> (
    None
):
    ch = FakeCH()
    ch.all_returns.append([_neg()])
    ch.one_returns.append(
        {
            "session_id": "good",
            "summary_text": "Edited the parser, ran the suite, fixed two.",
            "similarity": 0.8,
        }
    )
    llm = FakeLLM(
        [
            json.dumps(
                {
                    "lessons": ["Run the test suite before declaring a parser change done."],
                    "what_failed": "Declared done without running tests.",
                }
            )
        ]
    )
    written: list[dict[str, Any]] = []

    async def writer(**kw):
        written.append(kw)
        return "k"

    cfg = so.DistillConfig(
        min_confidence=0.7, min_pair_similarity=0.55, lookback_days=14, max_contrasts_per_pass=3
    )
    result = so.DistillResult()
    await so.distil_contrasts(ch, llm, cfg, result, writer=writer, refused=())
    assert (
        result.contrast_candidates == 1 and result.reflections_written == 1 and result.unpaired == 0
    )
    # the candidate query excludes sessions that already carry a contrast reflection
    kind, sql, params = ch.calls[0]
    # a summary and a reflection pair with the outcome by the session's identity,
    # not by the session id alone (two principals can share an id)
    assert "s.agent = o.agent" in sql and "r.user_id = s.user_id" in sql
    assert "s.user_id = o.user_id" in sql
    assert (
        "startsWith(memory_key, {prefix:String})" in sql
        and params["prefix"] == "reflection:contrast:"
    )
    assert (
        params["plen"] == len("reflection:contrast:")
        and params["minc"] == 0.7
        and params["lim"] == 3
    )
    # the neighbour query is namespace-scoped, same model, self excluded, positives only,
    # and the failed session's own user: another user's session never feeds these lessons
    kind, sql, params = ch.calls[1]
    assert "outcome = 'positive'" in sql and params["sid"] == "bad" and params["model"] == "m"
    assert "s.user_id = {uid:String}" in sql and params["uid"] == "u"
    assert "o.agent = s.agent" in sql and "o.user_id = s.user_id" in sql
    assert params["q"] == [0.1, 0.2, 0.3]
    # The contrast prompt carries proven digests; an unproven judged reason stays out.
    system, user = llm.calls[0]
    assert "Never ran the tests." not in user
    assert "ran the suite" in user and "declared done" in user
    w = written[0]
    assert (w["neg_session"], w["pos_session"]) == ("bad", "good")
    assert w["lessons"] == ["Run the test suite before declaring a parser change done."]
    assert w["what_failed"] == "Declared done without running tests."
    assert w["confidence"] == 0.8  # min(judge confidence 0.9, pair similarity 0.8)
    assert w["agent"] == "cc" and w["user_id"] == "u" and w["pair_similarity"] == 0.8


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_distil_skips_when_no_neighbour_is_close_enough_or_nothing_was_learned() -> None:
    ch = FakeCH()
    ch.all_returns.append([_neg("a"), _neg("b"), _neg("c")])
    ch.one_returns.append(None)  # a: no positive session at all
    ch.one_returns.append(
        {"session_id": "far", "summary_text": "x", "similarity": 0.3}
    )  # b: below floor
    ch.one_returns.append(
        {"session_id": "good", "summary_text": "y", "similarity": 0.9}
    )  # c: no lessons
    llm = FakeLLM(['{"lessons": [], "what_failed": ""}'])
    written: list[dict[str, Any]] = []

    async def writer(**kw):
        written.append(kw)

    result = so.DistillResult()
    await so.distil_contrasts(ch, llm, so.DistillConfig(), result, writer=writer, refused=())
    assert result.contrast_candidates == 3 and result.unpaired == 3 and written == []
    assert len(llm.calls) == 1  # only the paired session cost a model call


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_a_negative_the_earlier_judge_wrote_seeds_no_reflection() -> None:
    # A label written before the prompt changed (source "judged") may call a
    # required stop a negative: it stays on record but must not seed a reflection.
    # A client's own label and the current judge's label still do.
    ch = FakeCH()
    ch.all_returns.append([])
    await so.distil_contrasts(ch, FakeLLM([]), so.DistillConfig(), so.DistillResult(), refused=())
    _, sql, params = ch.calls[0]
    assert params["seed"] == ["client", so.JUDGED_SOURCE]
    assert "judged" not in params["seed"]
    assert "has({seed:Array(String)}, o.source)" in sql


def test_the_positive_neighbour_is_seeded_only_from_the_same_sources() -> None:
    # The nearest positive is handed to the model as a success and its lessons are
    # written: an earlier "judged" positive, from a report-only session, must not be it.
    assert "has({seed:Array(String)}, source)" in so._NEAREST_POSITIVE_SQL
    assert "judged" not in so.SEEDING_SOURCES


@pytest.mark.asyncio
async def test_writer_lands_one_hidden_reflection_with_its_witnesses(monkeypatch) -> None:
    from server.memory.app import write as write_mod

    captured: list[Any] = []

    async def fake_set(inp):
        captured.append(inp)

    monkeypatch.setattr(write_mod, "handle_memory_set", fake_set)
    monkeypatch.setattr("server.memory.app.write.handle_memory_set", write_mod.handle_memory_set)
    key = await so.write_contrast_reflection(
        org="o",
        namespace="n",
        agent="cc",
        user_id="u",
        neg_session="bad",
        pos_session="good",
        lessons=["Run the tests."],
        what_failed="No tests.",
        confidence=0.8,
        pair_similarity=0.81234,
    )
    assert key == "reflection:contrast:bad"
    inp = captured[0]
    assert inp.memory_type == "reflection" and inp.memory_key == key and inp.session_id == "bad"
    # under the failed session's own identity, so its user's or namespace's erasure removes it
    assert (inp.namespace, inp.agent, inp.user_id) == ("n", "cc", "u")
    assert inp.value["supports"] == ["good"] and inp.value["contradicts"] == ["bad"]
    assert inp.value["lessons"] == ["Run the tests."] and inp.value["source"] == "contrast"
    assert inp.value["pair_similarity"] == 0.8123
    assert set(inp.tags) >= {
        "reflection",
        "contrast",
        "session:bad",
        "session:good",
        "status:failed",
    }
    assert inp.confidence == 0.8 and inp.source_trace == "contrast:bad<good"
    from server.memory.domain.memory_types import HIDDEN_FROM_UNFILTERED_SEARCH

    assert "reflection" in HIDDEN_FROM_UNFILTERED_SEARCH


# --- wiring -------------------------------------------------------------------


def test_erasure_deletes_session_outcomes_and_the_saga_includes_it(monkeypatch) -> None:
    from server.erasure.app import saga as erasure
    from server.erasure.store.steps_memory import delete_session_outcomes_by_namespace

    class _CH:
        def __init__(self) -> None:
            self.executed: list[tuple[str, dict[str, Any]]] = []

        async def query_one(self, sql, params=None):
            return {"n": 1}

        async def execute(self, sql, params=None):
            self.executed.append((" ".join(sql.split()), dict(params or {})))

        async def query_all(self, sql, params=None):
            return [
                {
                    "mutation_id": "mutation_1.txt",
                    "is_done": 1,
                    "parts_to_do": 0,
                    "latest_fail_reason": "",
                }
            ]

    ch = _CH()
    assert asyncio.run(delete_session_outcomes_by_namespace("o", "ns", ch=ch)) == 1
    tables = [sql.split()[2] for sql, _ in ch.executed]
    assert tables == ["loom.session_outcomes_by_user"]
    sql, params = ch.executed[0]
    assert "DELETE WHERE" in sql and "mutations_sync = 0" in sql

    names: list[str] = []

    async def _fake_step(
        *, step_name: str, step_fn: Any, completed: set[str], row: dict[str, Any], **kw: Any
    ) -> Any:
        names.append(step_name)
        return None

    monkeypatch.setattr(erasure, "_do_step", _fake_step)
    monkeypatch.setattr("server.erasure.app.backends.all_backends", lambda: [])
    asyncio.run(erasure._saga_namespace("o", "ns", completed=set(), row={}))
    assert "session_outcomes.delete" in names
    assert names.index("session_outcomes.delete") > names.index("memory.tombstone")


def test_worker_is_default_off_and_registered() -> None:
    from server.settings import Settings
    from server.workers.registry import worker_meta

    s = Settings()
    assert s.reflection_distill_enabled is False
    assert "reflection_distill" in worker_meta()


def test_two_users_sharing_a_session_id_are_two_outcome_rows() -> None:
    """The outcomes table's ReplacingMergeTree key is the session's full
    identity and every writer stamps user_id."""
    from pathlib import Path

    from server.core.schema import table_rebuild as tr
    from server.core.schema.journal import split_statements

    root = Path(__file__).resolve().parents[2]
    sql = (root / "schemas/migrations/016_baseline.sql").read_text()
    [create] = [
        s
        for s in split_statements(sql)
        if s.startswith("CREATE TABLE IF NOT EXISTS " + OUTCOMES_TABLE + "\n")
    ]
    assert tr.layout_of(create).sorting_key == "org, namespace, agent, user_id, session_id"
    stmt = create
    a = so.build_outcome_row(
        org="o",
        namespace="n",
        agent="cc",
        user_id="alice",
        session_id="-",
        outcome="positive",
        confidence=1.0,
        reason="",
        source="client",
    )
    b = so.build_outcome_row(
        org="o",
        namespace="n",
        agent="cc",
        user_id="bob",
        session_id="-",
        outcome="negative",
        confidence=1.0,
        reason="",
        source="client",
    )
    key = [c.strip() for c in tr.layout_of(stmt).sorting_key.split(",")]
    assert tuple(a[c] for c in key) != tuple(b[c] for c in key)


def test_run_complete_labels_the_session_under_its_user() -> None:

    import server.tasks.app.run as run

    src = inspect.getsource(run._label_session)
    assert 'user_id=str(existing.get("user_id") or "-")' in src


def test_user_erasure_deletes_the_users_session_outcomes(monkeypatch) -> None:
    from server.erasure.app import saga_steps
    from server.erasure.store import steps_memory as memory_steps

    seen: list[tuple[str, str, dict]] = []

    async def _scoped(table, *, org, scope_where, params, ch):
        seen.append((table, scope_where, params))
        return 1

    monkeypatch.setattr(memory_steps, "delete_scoped", _scoped)
    assert asyncio.run(memory_steps.delete_session_outcomes_by_user("o", "alice")) == 1
    assert seen == [(OUTCOMES_TABLE, "user_id = {uid:String}", {"uid": "alice"})]
    assert (
        dict(saga_steps.USER_STEPS)["session_outcomes.delete"]
        is memory_steps.delete_session_outcomes_by_user
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("contrast", [False, True])
async def test_an_unproven_session_never_reaches_judgement_or_contrast(contrast):
    ch = FakeCH()
    ch.all_returns.append([_neg()])
    llm = FakeLLM(["{}"])
    result = so.DistillResult()
    if contrast:
        await so.distil_contrasts(ch, llm, so.DistillConfig(), result, refused=())
        assert result.contrast_candidates == 0
    else:
        await so.label_sessions(ch, llm, so.DistillConfig(), result, refused=())
        assert result.sessions_scanned == 0
    assert llm.calls == [] and ch.inserted == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("qualified_sessions")
async def test_none_taking_effect_mid_pass_distils_no_further_pair(monkeypatch) -> None:
    """The pair whose lessons came back is written; the next failed session is not
    paired or sent, and nothing is counted as a failure."""
    ch = FakeCH()
    ch.all_returns.append([_neg("a"), _neg("b")])
    for _ in range(2):
        ch.one_returns.append({"session_id": "good", "summary_text": "y", "similarity": 0.9})
    lessons = json.dumps({"lessons": ["Run the suite first."], "what_failed": "No tests."})
    llm = NoneAfterTheCall(monkeypatch, [lessons] * 2)
    written: list[dict[str, Any]] = []

    async def writer(**kw):
        written.append(kw)

    result = so.DistillResult()
    await so.distil_contrasts(ch, llm, so.DistillConfig(), result, writer=writer, refused=())
    assert [w["neg_session"] for w in written] == ["a"] and len(llm.calls) == 1
    assert (result.reflections_written, result.unpaired, result.failures) == (1, 0, [])
    assert sum(kind == "one" for kind, _, _ in ch.calls) == 1  # b's neighbour is not read
