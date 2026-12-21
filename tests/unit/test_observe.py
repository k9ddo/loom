"""Unit tests for the ambient-capture (observe) plane."""

from __future__ import annotations

import hashlib
import json
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.hashing import sha256_value
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_observe import ObserveCrystallizeInput, ObserveRecordInput
from server.memory.app import observe as observe_handlers
from server.memory.app.observe import handle_observe_crystallize, handle_observe_record
from server.memory.domain.observation_tags import (
    CRYSTALLIZE_DONE_TAG,
    CRYSTALLIZE_READY_TAG,
    OBSERVATION_TAG,
)


class StubCH:
    """Minimal CH stub. Records inserts; stages query_all returns."""

    def __init__(self) -> None:
        self.insert_calls: list[tuple[str, list[dict[str, Any]], dict[str, Any]]] = []
        self.query_all_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_all_returns: list[list[dict[str, Any]]] = []
        self.query_one_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_one_returns: list[dict[str, Any] | None] = []

    async def insert(self, table, rows, settings=None):
        self.insert_calls.append((table, rows, settings or {}))

    async def query_all(self, sql, params=None):
        self.query_all_calls.append((sql, params or {}))
        return self.query_all_returns.pop(0) if self.query_all_returns else []

    async def query_one(self, sql, params=None):
        self.query_one_calls.append((sql, params or {}))
        return self.query_one_returns.pop(0) if self.query_one_returns else None


def _explode_embedder(*_a, **_k):  # pragma: no cover
    raise AssertionError("observe.record must NOT call the embedder on the hot path")


@pytest.fixture
def install_ch(monkeypatch: pytest.MonkeyPatch):
    def _install(ch: StubCH) -> StubCH:
        monkeypatch.setattr(observe_handlers, "get_client", lambda: ch)

        async def _no_pattern(**_: Any) -> None:
            return None

        # No blacklist pattern matches unless a test installs one.
        monkeypatch.setattr("server.memory.app.blacklist_guard.find_match", _no_pattern)
        return ch

    return _install


@pytest.mark.asyncio
async def test_record_single_insert_no_llm_no_embedding(install_ch, monkeypatch):
    ch = install_ch(StubCH())
    monkeypatch.setattr("server.embedding.get_embedder", _explode_embedder)

    out = await handle_observe_record(
        ObserveRecordInput(
            org="clickhouse",
            namespace="ns",
            agent="claude-code",
            session_id="sess-1",
            tool_name="Edit",
            tool_input={"file_path": "server/main.py", "old": "a", "new": "b"},
            tool_output="ok",
        )
    )

    assert len(ch.insert_calls) == 1
    table, rows, settings = ch.insert_calls[0]
    assert table == "loom.memory"
    assert len(rows) == 1
    row = rows[0]
    assert row["memory_type"] == "episodic"
    assert row["source_trace"] == "observe.record"
    assert settings.get("async_insert") == 0
    assert out.kind == "file_edit"
    assert OBSERVATION_TAG in row["tags"]
    assert "file_edit" in row["tags"]


@pytest.mark.asyncio
async def test_record_extracts_file_paths_into_tags_and_entities(install_ch):
    ch = install_ch(StubCH())
    out = await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="a",
            session_id="s",
            tool_name="str_replace_editor",
            tool_input={"path": "src/loom/memory.py"},
            file_paths=["docs/architecture.md"],
        )
    )
    row = ch.insert_calls[0][1][0]
    assert "src/loom/memory.py" in out.file_paths
    assert "docs/architecture.md" in out.file_paths
    assert "src/loom/memory.py" in row["entities"]
    assert "memory.py" in row["tags"]
    assert "architecture.md" in row["tags"]


@pytest.mark.asyncio
async def test_record_error_reclassifies_kind(install_ch):
    ch = install_ch(StubCH())
    out = await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="a",
            session_id="s",
            tool_name="Bash",
            tool_input={"command": "pytest"},
            error="AssertionError: 1 != 2",
        )
    )
    row = ch.insert_calls[0][1][0]
    assert out.kind == "error"
    assert "error" in row["tags"]
    assert "command_run" in row["tags"]
    value = json.loads(row["value"])
    assert value["kind"] == "error"
    assert "AssertionError" in value["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tool_name,expected_kind",
    [
        ("WebFetch", "web_fetch"),
        ("Write", "file_edit"),
        ("Read", "file_read"),
        ("bash", "command_run"),
        ("some_custom_mcp_tool", "tool_use"),
    ],
)
async def test_record_heuristic_kinds(install_ch, tool_name, expected_kind):
    ch = install_ch(StubCH())
    out = await handle_observe_record(
        ObserveRecordInput(org="o", namespace="n", agent="a", session_id="s", tool_name=tool_name)
    )
    assert out.kind == expected_kind
    assert ch.insert_calls[0][1][0]["memory_type"] == "episodic"


@pytest.mark.asyncio
async def test_record_idempotent_key_on_same_content(install_ch):
    install_ch(StubCH())
    payload = dict(
        org="o",
        namespace="n",
        agent="a",
        session_id="sess-X",
        tool_name="Edit",
        tool_input={"file_path": "x.py"},
    )
    out1 = await handle_observe_record(ObserveRecordInput(**payload))
    out2 = await handle_observe_record(ObserveRecordInput(**payload))
    assert out1.memory_key == out2.memory_key
    assert out1.memory_key.startswith("obs:sess-X:")
    assert out1.content_sha256 == out2.content_sha256


@pytest.mark.asyncio
async def test_crystallize_marks_pending_observations_ready(install_ch, monkeypatch):
    ch = install_ch(StubCH())
    keys = ["obs:sess-1:abcd1234", "obs:sess-1:efgh5678"]
    ch.query_all_returns.append([{"memory_key": k} for k in keys])

    from server.memory import store as memory_repo

    def _row(i, key):
        return memory_repo.MemoryRow(
            memory_id=f"1111111{i}-1111-1111-1111-111111111111",
            org="o",
            namespace="n",
            agent="a",
            user_id="-",
            session_id="sess-1",
            memory_key=key,
            memory_type="episodic",
            value={"kind": "file_edit", "narrative": "[file_edit] tool=Edit"},
            confidence=1.0,
            version=123,
            pinned=False,
            created_at=__import__("datetime").datetime(2026, 6, 12),
            expires_at=None,
            tags=[OBSERVATION_TAG, "file_edit"],
            entities=["x.py"],
        )

    reads = []

    async def _fake_get_many_by_keys(identity, memory_keys, **kw):
        reads.append((list(memory_keys), kw))
        return [_row(i, k) for i, k in enumerate(memory_keys)]

    async def _no_point_reads(*a, **kw):
        raise AssertionError("crystallize reads its rows in one bulk read")

    monkeypatch.setattr(memory_repo, "get_many_by_keys", _fake_get_many_by_keys)
    monkeypatch.setattr(memory_repo, "get_by_key", _no_point_reads)

    out = await handle_observe_crystallize(
        ObserveCrystallizeInput(org="o", namespace="n", agent="a", session_id="sess-1")
    )
    assert out.enqueued == 2
    assert [r[0] for r in reads] == [keys]
    assert reads[0][1]["strong"] is True
    assert reads[0][1]["scope"] is WHOLE_NAMESPACE
    assert len(ch.insert_calls) == 1
    written = ch.insert_calls[0][1]
    assert [w["memory_key"] for w in written] == keys
    for w in written:
        assert CRYSTALLIZE_READY_TAG in w["tags"]
        assert OBSERVATION_TAG in w["tags"]
        assert "file_edit" in w["tags"]
        assert w["entities"] == ["x.py"]
    scan_sql = ch.query_all_calls[0][0]
    assert "memory_type = 'episodic'" in scan_sql
    assert "has(tags, {obs_tag:String})" in scan_sql
    assert "NOT has(tags, {ready_tag:String})" in scan_sql


@pytest.mark.asyncio
async def test_crystallize_reads_a_large_flush_in_field_sized_slices(install_ch, monkeypatch):
    """At the 2000-row cap with a long session id, neither the keys nor the read's
    (memory_id, version) pairs go over one ClickHouse field."""
    from server.core.ch_params import FIELD_BYTES, format_bind_value
    from server.memory import store as memory_repo

    ch = install_ch(StubCH())
    sid = "s" * 120
    keys = [f"obs:{sid}:{i:08x}" for i in range(2000)]
    ch.query_all_returns.append([{"memory_key": k} for k in keys])
    batches: list[list[str]] = []

    async def _fake_get_many_by_keys(identity, memory_keys, **kw):
        batches.append(list(memory_keys))
        return []

    monkeypatch.setattr(memory_repo, "get_many_by_keys", _fake_get_many_by_keys)

    await handle_observe_crystallize(
        ObserveCrystallizeInput(
            org="o", namespace="n", agent="a", session_id=sid, max_observations=2000
        )
    )
    assert [k for b in batches for k in b] == keys
    assert len(batches) > 2, "a 120-character session id needs more than two slices"
    widest_pairs = [("6e4944f5-4215-48e7-bd69-36d08ac79a8d", 2**64 - 1)]
    for batch in batches:
        assert len(format_bind_value(batch, top_level=False).encode()) <= FIELD_BYTES
        pairs = format_bind_value(widest_pairs * len(batch), top_level=False)
        assert len(pairs.encode()) <= FIELD_BYTES


@pytest.mark.asyncio
async def test_crystallize_at_the_cap_reads_two_slices_and_writes_sixteen_rows_at_a_time(
    install_ch, monkeypatch
):
    """2,000 keys under a UUID session id are read in two slices and written 16 rows at a
    time, and every row is counted."""
    import datetime as _dt
    import uuid

    from server.memory import store as memory_repo

    sid = "0f8fad5b-d9cb-469f-a165-70867728950e"
    keys = [f"obs:{sid}:{i:08x}" for i in range(2000)]
    reads: list[int] = []
    writes: list[int] = []

    async def _fake_get_many_by_keys(identity, memory_keys, **kw):
        reads.append(len(memory_keys))
        return [
            memory_repo.MemoryRow(
                memory_id=str(uuid.UUID(int=i + 1)),
                org="o",
                namespace="n",
                agent="a",
                user_id="-",
                session_id=sid,
                memory_key=k,
                memory_type="episodic",
                value={"kind": "file_edit"},
                confidence=1.0,
                version=1,
                pinned=False,
                created_at=_dt.datetime(2026, 6, 12),
                expires_at=None,
                tags=[OBSERVATION_TAG],
            )
            for i, k in enumerate(memory_keys)
        ]

    async def _fake_insert(rows, read, **kw):
        assert [r["memory_key"] for r in rows] == [h.memory_key for h in read]
        writes.append(len(rows))
        return len(rows)

    monkeypatch.setattr(memory_repo, "get_many_by_keys", _fake_get_many_by_keys)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _fake_insert)
    ch = install_ch(StubCH())
    ch.query_all_returns.append([{"memory_key": k} for k in keys])

    out = await handle_observe_crystallize(
        ObserveCrystallizeInput(
            org="o", namespace="n", agent="a", session_id=sid, max_observations=2000
        )
    )
    assert reads == [1024, 976]
    assert set(writes) == {16} and sum(writes) == 2000
    assert out.enqueued == 2000


@pytest.mark.asyncio
async def test_crystallize_no_pending_is_noop(install_ch):
    ch = install_ch(StubCH())
    ch.query_all_returns.append([])
    out = await handle_observe_crystallize(
        ObserveCrystallizeInput(org="o", namespace="n", agent="a", session_id="empty")
    )
    assert out.enqueued == 0
    assert ch.insert_calls == []


@pytest.mark.asyncio
async def test_worker_promotes_ready_observation_via_existing_extraction(monkeypatch):
    import datetime as _dt

    from server.memory import store as memory_repo
    from server.memory.workers import observe_extract

    ch = StubCH()
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    # find_ready_sessions scan -> one session
    ch.query_all_returns.append(
        [
            {
                "org": "o",
                "namespace": "n",
                "agent": "a",
                "user_id": "-",
                "session_id": "sess-1",
                "n": 1,
                "last_at": _dt.datetime(2026, 6, 12),
            }
        ]
    )

    ready_row = memory_repo.MemoryRow(
        memory_id="22222222-2222-2222-2222-222222222222",
        org="o",
        namespace="n",
        agent="a",
        user_id="-",
        session_id="sess-1",
        memory_key="obs:sess-1:abcd1234",
        memory_type="episodic",
        value={
            "kind": "error",
            "tool_name": "Bash",
            "narrative": "[error] tool=Bash\nerror: ImportError on server/main.py",
            "error": "ImportError on server/main.py",
        },
        confidence=1.0,
        version=123,
        pinned=False,
        created_at=_dt.datetime(2026, 6, 12),
        expires_at=None,
        valid_at=_dt.datetime(2026, 6, 12),
        tags=[OBSERVATION_TAG, "error", CRYSTALLIZE_READY_TAG],
        entities=["server/main.py"],
    )

    # _load_session_observations: one full-projection read of the session
    stored = memory_repo.build_memory_version_row(ready_row)
    ch.query_all_returns.append([{**stored, "value_text": stored["value"]}])

    # The re-read right before the DONE insert: the head is unchanged.
    async def _heads(keys, **_k):
        return {k: ready_row for k in keys}

    monkeypatch.setattr(memory_repo, "memory_rows_by_identity_keys", _heads)

    calls: dict[str, Any] = {}

    class _FakeWritten:
        def __init__(self, memory_key: str, version: int) -> None:
            self.memory_key = memory_key
            self.version = version

    class _FakeOut:
        written = [_FakeWritten("ci_import_error", 1)]
        # The extract step asked a model, not queued: the replay counts what it wrote.
        llm_provider = "fake"
        deferred = False

    async def _fake_extract(extract_in):
        calls["extract_in"] = extract_in
        return _FakeOut()

    monkeypatch.setattr(
        "server.memory.app.extract.handler.handle_memory_set_from_messages", _fake_extract
    )

    result = await observe_extract.run_pass()

    assert result.distilled_count == 1
    assert result.written_memories == 1
    assert result.observations_consumed == 1
    assert not result.failures

    extract_in = calls["extract_in"]
    assert extract_in.org == "o"
    assert extract_in.session_id == "sess-1"
    assert len(extract_in.messages) == 1
    assert "ImportError" in extract_in.messages[0].content
    assert "crystallized" in extract_in.extra_tags

    done_inserts = [
        rows[0]
        for table, rows, _ in ch.insert_calls
        if table == "loom.memory" and CRYSTALLIZE_DONE_TAG in rows[0]["tags"]
    ]
    assert len(done_inserts) == 1
    done = done_inserts[0]
    assert CRYSTALLIZE_READY_TAG not in done["tags"]
    assert OBSERVATION_TAG in done["tags"]
    assert "error" in done["tags"]
    # Every column is the head's; only tags and version move, and the version is a fresh
    # stamp, so the namespace's change watermark moves with it.
    assert done["version"] > ready_row.version
    assert done == memory_repo.build_memory_version_row(
        ready_row, version=done["version"], tags=[OBSERVATION_TAG, "error", CRYSTALLIZE_DONE_TAG]
    )


@pytest.mark.asyncio
async def test_worker_no_ready_sessions_is_noop(monkeypatch):
    from server.memory.workers import observe_extract

    ch = StubCH()
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    ch.query_all_returns.append([])

    result = await observe_extract.run_pass()
    assert result.distilled_count == 0
    assert result.written_memories == 0
    assert ch.insert_calls == []


@pytest.mark.asyncio
async def test_worker_scan_filters_ready_not_done(monkeypatch):
    from server.memory.workers import observe_extract

    ch = StubCH()
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    ch.query_all_returns.append([])
    await observe_extract.find_ready_sessions(
        observe_extract.ObserveExtractConfig(), ch=ch, refused=()
    )
    sql, _ = ch.query_all_calls[0]
    assert "memory_type = 'episodic'" in sql
    assert "has(tags, {ready_tag:String})" in sql
    assert "NOT has(tags, {done_tag:String})" in sql
    assert "GROUP BY org, namespace, agent, user_id, session_id" in sql


# ---------------------------------------------------------------------------
# The request fields reach the row, and the row's shape reaches the ledger.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_canonical_fields_fill_the_row(install_ch):
    ch = install_ch(StubCH())
    out = await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="claude-code",
            session_id="s",
            tool_name="Bash",
            tool_input={"command": "pytest -q"},
            tool_output="2 failed",
            error="2 failed",
            file_paths=["server/main.py"],
            action_type="command_run",
        )
    )
    row = ch.insert_calls[0][1][0]
    value = json.loads(row["value"])
    assert "pytest -q" in value["narrative"] and "2 failed" in value["narrative"]
    assert value.get("error") == "2 failed"
    assert "server/main.py" in value["file_paths"] and "server/main.py" in out.file_paths
    assert out.kind == "error" and out.has_error is True
    assert out.tool_name == "Bash" and out.narrative_chars == len(value["narrative"])
    assert "action:command_run" in row["tags"]


def test_trajectory_outcomes_ride_the_ledger():
    """out_tool_name / out_has_error / out_narrative_chars on observe.record,
    out_matched / out_procedure_key on procedure.match, out_premise_conflict
    on memory.ask."""
    from server.memory.api.models_observe import ObserveRecordOutput
    from server.memory.api.models_procedure import ProcedureMatchOutput
    from server.observability.event_args import project_result

    obs = project_result(
        ObserveRecordOutput(
            memory_key="k", kind="error", tool_name="Bash", has_error=True, narrative_chars=212
        )
    )
    assert obs["out_tool_name"] == "Bash" and obs["out_has_error"] == "true"
    assert obs["out_narrative_chars"] == "212" and obs["out_kind"] == "error"
    pm = project_result(ProcedureMatchOutput(matches=[], matched=0, procedure_key="", score=0.0))
    assert pm["out_matched"] == "0"
    pm2 = project_result(
        ProcedureMatchOutput(matches=[], matched=2, procedure_key="procedure:deploy", score=0.81)
    )
    assert pm2["out_matched"] == "2" and pm2["out_procedure_key"] == "procedure:deploy"
    from server.observability.event_args import IDENTIFIER_KEYS

    assert "premise_conflict" in IDENTIFIER_KEYS


# --- an observation of the memory plane is not a memory ------


def test_self_referential_tools_match_the_default_globs():
    from server.memory.domain.observation_tags import is_self_referential

    for t in (
        "mcp__loom__loom_memory_set",
        "mcp__loom__loom_memory_delete",
        "mcp__loom__loom_search",
        "loom_knowledge_add",
        "loom_fetch",
        "ToolSearch",
        "AskUserQuestion",
        "todowrite",
    ):
        assert is_self_referential(t), t
    for t in ("Bash", "Edit", "Read", "mcp__github__create_pull_request", "WebFetch", ""):
        assert not is_self_referential(t), t
    assert is_self_referential("Bash", ["bash"]) and not is_self_referential("Bash", [])


@pytest.mark.asyncio
async def test_record_of_a_loom_tool_keeps_the_step_not_the_content(install_ch):
    from server.memory.domain.observation_tags import CRYSTALLIZE_DONE_TAG, SELF_REFERENTIAL_TAG

    ch = install_ch(StubCH())
    out = await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="a",
            session_id="s",
            tool_name="mcp__loom__loom_memory_set",
            tool_input={
                "memory_key": "user.schedule.autumn",
                "value": "physio appointment Tuesday; skipping the company run",
            },
            tool_output={"ok": True},
            file_paths=["/tmp/x.py"],
        )
    )
    row = ch.insert_calls[0][1][0]
    value = json.loads(row["value"])
    assert value["narrative"] == "[tool_use] tool=mcp__loom__loom_memory_set"
    assert "physio" not in row["value"] and "user.schedule" not in row["value"]
    assert value["file_paths"] == [] and row["entities"] == []
    assert SELF_REFERENTIAL_TAG in row["tags"] and CRYSTALLIZE_DONE_TAG in row["tags"]
    assert out.skipped_reason == "self_referential"
    assert out.narrative_chars == len(value["narrative"]) and out.file_paths == []


@pytest.mark.asyncio
async def test_record_of_an_ordinary_tool_is_not_skipped(install_ch):
    ch = install_ch(StubCH())
    out = await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="a",
            session_id="s",
            tool_name="Bash",
            tool_input={"command": "pytest -q"},
            tool_output="3 passed",
        )
    )
    row = ch.insert_calls[0][1][0]
    assert out.skipped_reason == "" and "3 passed" in row["value"]
    assert "skipped:self_referential" not in row["tags"]


def test_path_sweep_drops_url_tails_and_punctuation():
    from server.memory.app.observe import _extract_paths, _looks_like_path

    narrative = (
        'input: {"command":"cd /tmp/blog && T=$(gcloud auth print-access-token) && curl -s '
        'https://docs.googleapis.com/v1/documents/1ClXq?fields=body //  ./gdoc_suggest.py"}'
    )
    paths = _extract_paths({"path": "//"}, ["/", "https://x.y/z.json", "server/main.py"], narrative)
    assert "server/main.py" in paths and "/tmp/blog" in paths and "./gdoc_suggest.py" in paths
    assert not any(p.startswith("//") or "://" in p or p == "/" for p in paths)
    assert not _looks_like_path("//docs.googleapis.com/v1/documents/1ClXq")
    assert not _looks_like_path("/") and not _looks_like_path("ab")
    assert _looks_like_path("a.py") and _looks_like_path("/token") and _looks_like_path("src/x")


def test_skipped_reason_rides_the_ledger():
    from server.memory.api.models_observe import ObserveRecordOutput
    from server.observability.event_args import IDENTIFIER_KEYS
    from server.settings import Settings

    assert "skipped_reason" in IDENTIFIER_KEYS
    assert ObserveRecordOutput.model_fields["skipped_reason"].default == ""
    assert "mcp__loom__*" in Settings.model_fields["observe_skip_tools"].default


# --- a replayed observation is the agent's action -----------


def _obs_row(narrative: str, when):
    from server.memory import store as memory_repo

    return memory_repo.MemoryRow(
        memory_id="33333333-3333-3333-3333-333333333333",
        org="o",
        namespace="n",
        agent="claude-code",
        user_id="-",
        session_id="s",
        memory_key="obs:s:1",
        memory_type="episodic",
        value={"kind": "command_run", "tool_name": "Bash", "narrative": narrative},
        confidence=1.0,
        version=1,
        pinned=False,
        created_at=when,
        expires_at=None,
        valid_at=when,
        tags=["observation"],
        entities=[],
    )


def test_replay_turns_are_spoken_by_the_agent_at_the_observation_time(monkeypatch):
    import datetime as _dt

    from server.memory.app import observe_replay as replay
    from server.memory.app.trajectory_notes import TRAJECTORY_EXTRACTION_INSTRUCTIONS, actor_name

    when = _dt.datetime(2026, 9, 13, 7, 53, 56)
    rows = [_obs_row("[command_run] tool=Bash\ninput: pytest -q\noutput: 1 failed", when)]
    msgs = replay.replay_messages(rows, agent="claude-code")
    assert msgs[0].role == "user" and msgs[0].name == "claude-code"
    assert msgs[0].timestamp == when and "1 failed" in msgs[0].content
    assert replay.replay_instructions() == TRAJECTORY_EXTRACTION_INSTRUCTIONS
    assert 'never to "User"' in TRAJECTORY_EXTRACTION_INSTRUCTIONS
    assert len(TRAJECTORY_EXTRACTION_INSTRUCTIONS) <= 4096  # the field's cap
    # the wildcard agent has no name to speak under
    assert actor_name("*") == "" and actor_name("-") == "" and actor_name(" a ") == "a"
    assert replay.replay_messages(rows, agent="*")[0].name == ""


async def test_the_hooks_observed_at_dates_a_late_flushed_capture(install_ch):
    """The plugin dates each capture as `observed_at`; a
    capture the flush job posts hours later keeps the moment the tool ran.
    `observation_date` still wins when both are given."""
    ch = install_ch(StubCH())
    await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="claude-code",
            session_id="s",
            tool_name="Bash",
            tool_input={"command": "ls"},
            observed_at="2026-09-24T09:15:00.000Z",
        )
    )
    row = ch.insert_calls[0][1][0]
    assert str(row["valid_at"]).startswith("2026-09-24 09:15:00"), row["valid_at"]
    ch2 = install_ch(StubCH())
    await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="claude-code",
            session_id="s",
            tool_name="Bash",
            tool_input={"command": "ls"},
            observation_date="2026-09-20T08:00:00Z",
            observed_at="2026-09-24T09:15:00Z",
        )
    )
    assert str(ch2.insert_calls[0][1][0]["valid_at"]).startswith("2026-09-20 08:00:00")


@pytest.mark.asyncio
async def test_record_stores_no_content_that_a_blacklist_pattern_matches(install_ch, monkeypatch):
    from server.memory.app import blacklist_guard

    ch = install_ch(StubCH())
    seen: dict[str, Any] = {}
    hits: list[str] = []

    async def _match(*, org: str, namespace: str, value: str) -> Any:
        seen["value"] = value
        return SimpleNamespace(pattern_id="p-1") if "sk-live-" in value else None

    async def _note(pattern_id: str) -> None:
        hits.append(pattern_id)

    monkeypatch.setattr(blacklist_guard, "find_match", _match)
    monkeypatch.setattr(blacklist_guard, "note_hit", _note)
    out = await observe_handlers.handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="ns",
            agent="a",
            session_id="s1",
            tool_name="Bash",
            tool_input={"command": "export KEY=sk-live-abc123 && deploy.sh /srv/app.py"},
            tool_output="ok",
        )
    )
    assert "sk-live-abc123" in seen["value"]  # the check ran on the full narrative
    assert out.skipped_reason == "blacklisted" and hits == ["p-1"]
    ((table, rows, _),) = ch.insert_calls
    row = rows[0]
    assert "sk-live" not in row["value"] and "deploy.sh" not in row["value"]
    assert "skipped:blacklisted" in row["tags"] and CRYSTALLIZE_DONE_TAG in row["tags"]
    assert row["entities"] == []


# ---------------------------------------------------------------------------
# The call's duration, id and agent ride in the row's value when the client sends them.
# ---------------------------------------------------------------------------

_CALL_FIELDS = {
    "duration_ms": 1235,
    "tool_use_id": "toolu_01",
    "agent_id": "agent-7",
    "agent_type": "Explore",
}


async def _recorded_value(ch: StubCH, **extra: Any) -> dict[str, Any]:
    await handle_observe_record(
        ObserveRecordInput(
            org="o", namespace="n", agent="a", session_id="s", tool_name="Bash", **extra
        )
    )
    return json.loads(ch.insert_calls[-1][1][0]["value"])


@pytest.mark.asyncio
async def test_record_stores_the_call_fields_in_the_value_not_the_tags(install_ch):
    ch = install_ch(StubCH())
    value = await _recorded_value(ch, metadata={**_CALL_FIELDS, "project": "p", "event": "x"})
    for key, expected in _CALL_FIELDS.items():
        assert value[key] == expected
    # Context keys outside the four are still not stored; nothing reaches the tags.
    assert "project" not in value and "event" not in value
    tags = ch.insert_calls[-1][1][0]["tags"]
    assert not any("toolu_01" in t or "1235" in t or "agent-7" in t for t in tags)


@pytest.mark.asyncio
async def test_record_keeps_the_call_fields_the_client_sent_and_no_others(install_ch):
    ch = install_ch(StubCH())
    value = await _recorded_value(ch, metadata={"tool_use_id": "toolu_02", "duration_ms": 0})
    assert value["tool_use_id"] == "toolu_02" and value["duration_ms"] == 0
    assert "agent_id" not in value and "agent_type" not in value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "metadata",
    [
        {"duration_ms": -1},
        {"duration_ms": 12.5},
        {"duration_ms": "12"},
        {"duration_ms": True},
        {"duration_ms": 7 * 24 * 3600 * 1000 + 1},
        {"tool_use_id": 5},
        {"tool_use_id": ""},
        {"tool_use_id": "x" * 201},
        {"agent_id": ["a"]},
        {"agent_type": {"k": "v"}},
        {"agent_type": None},
        {"other": "value"},
    ],
)
async def test_record_drops_a_call_field_of_the_wrong_kind_or_size(install_ch, metadata):
    ch = install_ch(StubCH())
    value = await _recorded_value(ch, metadata=metadata)
    for key in _CALL_FIELDS:
        assert key not in value


@pytest.mark.asyncio
async def test_record_keeps_an_id_at_the_size_limit(install_ch):
    ch = install_ch(StubCH())
    value = await _recorded_value(ch, metadata={"tool_use_id": "x" * 200})
    assert value["tool_use_id"] == "x" * 200


@pytest.mark.asyncio
async def test_record_without_metadata_stores_the_value_it_always_did(install_ch):
    ch = install_ch(StubCH())
    value = await _recorded_value(ch, tool_input={"command": "ls"})
    assert set(value) == {"kind", "tool_name", "narrative", "file_paths"}


@pytest.mark.asyncio
async def test_record_takes_two_identical_calls_that_differ_only_in_call_id_for_one_observation(
    install_ch,
):
    install_ch(StubCH())
    base = dict(
        org="o", namespace="n", agent="a", session_id="s", tool_name="Bash", tool_input={"c": 1}
    )
    first = await handle_observe_record(
        ObserveRecordInput(**base, metadata={"tool_use_id": "toolu_a"})
    )
    second = await handle_observe_record(
        ObserveRecordInput(**base, metadata={"tool_use_id": "toolu_b", "duration_ms": 5})
    )
    assert first.memory_key == second.memory_key


@pytest.mark.asyncio
async def test_record_keys_a_request_with_call_fields_as_the_build_without_them_does(install_ch):
    # A replay across a rolling upgrade lands on both builds: the key must be the one the
    # build before the call fields computed, from {kind, tool_name, narrative, file_paths}.
    ch = install_ch(StubCH())
    request = dict(
        org="o", namespace="n", agent="a", session_id="s", tool_name="Bash", tool_input={"c": 1}
    )
    out = await handle_observe_record(ObserveRecordInput(**request, metadata=_CALL_FIELDS))
    stored = json.loads(ch.insert_calls[-1][1][0]["value"])
    old_value = {
        "kind": stored["kind"],
        "tool_name": "Bash",
        "narrative": stored["narrative"],
        "file_paths": stored["file_paths"],
    }
    old_sha = hashlib.sha256(
        json.dumps(old_value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert out.memory_key == f"obs:s:{old_sha[:8]}"
    assert stored["duration_ms"] == 1235 and stored["tool_use_id"] == "toolu_01"
    without = await handle_observe_record(ObserveRecordInput(**request))
    assert without.memory_key == out.memory_key


@pytest.mark.asyncio
async def test_record_stores_the_hash_of_the_whole_value_under_the_old_key(install_ch):
    ch = install_ch(StubCH())
    out = await handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="n",
            agent="a",
            session_id="s",
            tool_name="Bash",
            metadata=_CALL_FIELDS,
        )
    )
    row = ch.insert_calls[-1][1][0]
    assert out.content_sha256 == row["content_sha256"]
    assert out.content_sha256 == sha256_value(json.loads(row["value"]))


def _blacklist_on(monkeypatch, label: str) -> list[str]:
    """Install a blacklist whose one pattern matches `label`; return the pattern ids hit."""
    from server.memory.app import blacklist_guard

    hits: list[str] = []

    async def _match(*, org: str, namespace: str, value: str) -> Any:
        return SimpleNamespace(pattern_id="p-1") if label in value else None

    async def _note(pattern_id: str) -> None:
        hits.append(pattern_id)

    monkeypatch.setattr(blacklist_guard, "find_match", _match)
    monkeypatch.setattr(blacklist_guard, "note_hit", _note)
    return hits


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["tool_use_id", "agent_id", "agent_type"])
async def test_record_stores_no_call_field_when_a_blacklist_pattern_matches_only_it(
    install_ch, monkeypatch, key
):
    ch = install_ch(StubCH())
    hits = _blacklist_on(monkeypatch, "blocked-label")
    out = await observe_handlers.handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="ns",
            agent="a",
            session_id="s1",
            tool_name="Bash",
            tool_input={"command": "ls /srv/app.py"},
            metadata={**_CALL_FIELDS, key: "blocked-label"},
        )
    )
    # The narrative is clean: the match is in the metadata alone, and answers as a
    # narrative match does.
    assert out.skipped_reason == "blacklisted" and hits == ["p-1"]
    ((table, rows, _),) = ch.insert_calls
    row = rows[0]
    assert "blocked-label" not in row["value"] and "app.py" not in row["value"]
    stored = json.loads(row["value"])
    assert not set(_CALL_FIELDS) & set(stored)
    assert "skipped:blacklisted" in row["tags"] and CRYSTALLIZE_DONE_TAG in row["tags"]
    assert row["entities"] == []


@pytest.mark.asyncio
async def test_record_stores_the_call_fields_when_no_blacklist_pattern_matches_them(
    install_ch, monkeypatch
):
    ch = install_ch(StubCH())
    hits = _blacklist_on(monkeypatch, "blocked-label")
    value = await _recorded_value(ch, metadata=_CALL_FIELDS)
    for key, expected in _CALL_FIELDS.items():
        assert value[key] == expected
    assert hits == []


_SELF_REFERENTIAL_TOOLS = ["mcp__loom__loom_memory_set", "ToolSearch"]


@pytest.mark.asyncio
@pytest.mark.parametrize("tool_name", _SELF_REFERENTIAL_TOOLS)
@pytest.mark.parametrize("key", ["tool_use_id", "agent_id", "agent_type"])
async def test_record_stores_no_call_field_of_a_self_referential_tool_when_a_blacklist_pattern_matches_only_it(
    install_ch, monkeypatch, tool_name, key
):
    ch = install_ch(StubCH())
    hits = _blacklist_on(monkeypatch, "blocked-label")
    out = await observe_handlers.handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="ns",
            agent="a",
            session_id="s1",
            tool_name=tool_name,
            tool_input={"query": "clean"},
            metadata={**_CALL_FIELDS, key: "blocked-label"},
        )
    )
    # The same answer as an ordinary tool's: the step stays, the call fields do not.
    assert out.skipped_reason == "blacklisted" and hits == ["p-1"]
    ((table, rows, _),) = ch.insert_calls
    row = rows[0]
    assert "blocked-label" not in row["value"]
    assert not set(_CALL_FIELDS) & set(json.loads(row["value"]))
    assert "skipped:blacklisted" in row["tags"] and CRYSTALLIZE_DONE_TAG in row["tags"]


@pytest.mark.asyncio
@pytest.mark.parametrize("tool_name", _SELF_REFERENTIAL_TOOLS)
async def test_record_stores_the_call_fields_of_a_self_referential_tool_when_no_blacklist_pattern_matches_them(
    install_ch, monkeypatch, tool_name
):
    ch = install_ch(StubCH())
    hits = _blacklist_on(monkeypatch, "blocked-label")
    out = await observe_handlers.handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="ns",
            agent="a",
            session_id="s1",
            tool_name=tool_name,
            tool_input={"query": "clean"},
            metadata=_CALL_FIELDS,
        )
    )
    assert out.skipped_reason == "self_referential" and hits == []
    ((table, rows, _),) = ch.insert_calls
    value = json.loads(rows[0]["value"])
    for key, expected in _CALL_FIELDS.items():
        assert value[key] == expected


def _the_key_a_build_without_call_fields_gives(session_id: str, value: dict[str, Any]) -> str:
    """The key of the build before the call fields, from the value it hashed, with its own
    hash written out here so the test does not lean on the code under test."""
    digest = hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return f"obs:{session_id}:{digest[:8]}"


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["tool_use_id", "agent_id", "agent_type"])
@pytest.mark.parametrize("error", ["", "boom"])
async def test_record_keys_a_replay_whose_only_refusal_is_a_call_id_as_the_build_before_did(
    install_ch, monkeypatch, key, error
):
    ch = install_ch(StubCH())
    hits = _blacklist_on(monkeypatch, "blocked-label")
    out = await observe_handlers.handle_observe_record(
        ObserveRecordInput(
            org="o",
            namespace="ns",
            agent="a",
            session_id="s1",
            tool_name="Bash",
            tool_input="ls /tmp/x.txt",
            error=error,
            metadata={key: "blocked-label", "duration_ms": 9},
        )
    )
    kind = "error" if error else "command_run"
    # The row keeps the step only, and the hit is counted once.
    row = ch.insert_calls[-1][1][0]
    stored = json.loads(row["value"])
    assert out.skipped_reason == "blacklisted" and hits == ["p-1"]
    assert stored["narrative"] == f"[{kind}] tool=Bash" and stored["file_paths"] == []
    assert "error" not in stored and "duration_ms" not in stored and key not in stored
    assert out.content_sha256 == sha256_value(stored)
    # The build before read no metadata: it hashed the whole narrative and its paths.
    full = {
        "kind": kind,
        "tool_name": "Bash",
        "narrative": f"[{kind}] tool=Bash\ninput: ls /tmp/x.txt"
        + (f"\nerror: {error}" if error else ""),
        "file_paths": ["/tmp/x.txt"],
    }
    if error:
        full["error"] = error
    assert out.memory_key == _the_key_a_build_without_call_fields_gives("s1", full)


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["tool_use_id", "agent_id", "agent_type"])
async def test_record_keys_a_refused_narrative_or_self_referential_tool_as_the_build_before_did(
    install_ch, monkeypatch, key
):
    install_ch(StubCH())
    _blacklist_on(monkeypatch, "blocked-label")

    async def record(**extra: Any) -> str:
        out = await observe_handlers.handle_observe_record(
            ObserveRecordInput(
                org="o", namespace="ns", agent="a", session_id="s1", error="boom", **extra
            )
        )
        return out.memory_key

    for request in (
        {"tool_name": "Bash", "tool_input": {"command": "echo blocked-label"}},
        {"tool_name": "loom_memory_get", "tool_input": {"key": "k"}},
    ):
        plain = await record(**request)
        assert await record(**request, metadata={key: "blocked-label"}) == plain
        assert await record(**request, metadata={key: "fine", "duration_ms": 3}) == plain
