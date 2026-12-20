"""Unit coverage for the ClickGap → Loom import mapping (server/cli/import_clickgap.py
pure helpers) and the consolidation polarity/kind guard (server/memory/app/ops).

These are the load-bearing, deterministic pieces of the migration: provenance
classification, the tag set that preserves what the flat schema can't (typed
entities, suppression polarity, human-attribution), idempotent ids, the
assertion+reasoning packing, and the guard that stops consolidation from
merging a suppression memory into a positive one.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli.import_clickgap import (
    _CLICKGAP_TYPE_REMAP,
    _clickgap_classify_source,
    _clickgap_memory_id,
    _clickgap_memory_type,
    _clickgap_session_id,
    _clickgap_source_trace,
    _clickgap_tags,
    _clickgap_value_json,
)
from server.memory.app.consolidate import _consolidation_compatible
from server.memory.domain.memory_types import NON_SEARCHABLE_TYPES, is_searchable_type


def test_classify_source_pipeline_default() -> None:
    for src in ("analyst_summary", "consolidated", "issue_learning", "agent", "pattern_extractor"):
        cls, is_human = _clickgap_classify_source(src)
        assert cls == "pipeline"
        assert is_human is False


def test_classify_source_human_is_erasure_relevant() -> None:
    # Person-attributed rows must be flagged so erasure can target them by tag.
    for src in ("mention:amir", "operator", "maintainer_feedback", "maintainer_pushback_ingest"):
        cls, is_human = _clickgap_classify_source(src)
        assert is_human is True, src
        assert cls == "human"


def test_classify_source_session_reviewer_eval() -> None:
    assert _clickgap_classify_source("session_index:h_pr60669_001") == ("session", False)
    assert _clickgap_classify_source("reviewer_reject") == ("reviewer", False)
    assert _clickgap_classify_source("review:pr101307")[0] == "eval"
    assert _clickgap_classify_source("prompt_regression:ci.x:AGENT_BUG")[0] == "eval"


def test_source_trace_keeps_full_source_after_class() -> None:
    assert _clickgap_source_trace("analyst_summary") == "clickgap://pipeline/analyst_summary"
    assert _clickgap_source_trace("mention:amir") == "clickgap://human/mention:amir"
    assert _clickgap_source_trace("") == "clickgap://pipeline/unknown"


def test_session_id_only_for_session_scoped_sources() -> None:
    assert _clickgap_session_id("session_index:fix_pr93876_101708") == "fix_pr93876_101708"
    assert _clickgap_session_id("analyst_summary") == "-"
    assert _clickgap_session_id("") == "-"


def test_tags_false_positive_is_suppression() -> None:
    tags = _clickgap_tags(kind="false_positive", source="reviewer_reject", typed_entities=[])
    assert "polarity:negative" in tags
    assert "source:reviewer" in tags


def test_tags_non_fp_has_no_polarity() -> None:
    tags = _clickgap_tags(kind="observation", source="agent", typed_entities=[])
    assert "polarity:negative" not in tags


def test_tags_carry_kind() -> None:
    # The kind tag is what makes multi-kind recall (kill-list filtering on
    # false_positive OR maintainer_preference) possible — memory.search takes
    # a single memory_type — and is the only surviving copy of the kind once
    # `summary` is remapped to episodic.
    assert "kind:false_positive" in _clickgap_tags(
        kind="false_positive", source="reviewer_reject", typed_entities=[]
    )
    assert "kind:summary" in _clickgap_tags(
        kind="summary", source="analyst_summary", typed_entities=[]
    )


def test_tags_human_source_marks_pii() -> None:
    tags = _clickgap_tags(kind="maintainer_preference", source="mention:amir", typed_entities=[])
    assert "pii:human-attributed" in tags


def test_tags_preserve_typed_entities_and_dedupe() -> None:
    tags = _clickgap_tags(
        kind="principle",
        source="agent",
        typed_entities=[
            ("src/Foo.cpp", "file_path"),
            ("BUG-9", "error_code"),
            ("src/Foo.cpp", "file_path"),
        ],  # duplicate
    )
    assert "entity:file_path:src/Foo.cpp" in tags
    assert "entity:error_code:BUG-9" in tags
    # Untyped entity falls back to a generic prefix, never dropped.
    fallback = _clickgap_tags(kind="observation", source="agent", typed_entities=[("x", "")])
    assert "entity:entity:x" in fallback
    # No duplicate entity tags.
    assert len(tags) == len(set(tags))


def test_memory_id_deterministic_and_unique() -> None:
    a = _clickgap_memory_id("org", "clickgap", 7)
    assert a == _clickgap_memory_id("org", "clickgap", 7)  # idempotent
    assert a != _clickgap_memory_id("org", "clickgap", 8)  # per-lesson
    assert a != _clickgap_memory_id("org", "other", 7)  # per-namespace
    # Valid UUID string.
    import uuid

    assert str(uuid.UUID(a)) == a


def test_value_json_packs_assertion_and_reasoning() -> None:
    packed = _clickgap_value_json("the assertion", "the justification")
    obj = json.loads(packed)
    # get_by_key returns value_json AS value when populated, so the assertion
    # must be recoverable from value_json.text — never lost.
    assert obj["text"] == "the assertion"
    assert obj["reasoning"] == "the justification"


def test_value_json_handles_missing_reasoning() -> None:
    # Most ClickGap lessons have NO reasoning (only ~344/1851). Empty must be
    # valid JSON and keep the assertion intact.
    obj = json.loads(_clickgap_value_json("claim", None))
    assert obj["text"] == "claim"
    assert obj["reasoning"] == ""


# ---- kind → memory_type remap + non-searchable guard --------------------


def test_summary_maps_to_non_searchable_episodic() -> None:
    # ClickGap excludes [SUMMARY] PR-snapshot lessons from recall by default;
    # episodic reproduces that — summaries stay reachable by get/list but
    # never rank in memory.search.
    assert _clickgap_memory_type("summary") == "episodic"
    assert not is_searchable_type(_clickgap_memory_type("summary"))


def test_non_summary_kinds_pass_through_searchable() -> None:
    # The other 9 kinds ride through 1:1 and stay searchable.
    for k in (
        "observation",
        "decision",
        "principle",
        "false_positive",
        "fix_recipe",
        "test_pattern",
        "code_pattern",
        "maintainer_preference",
        "cidb_insight",
    ):
        assert _clickgap_memory_type(k) == k
        assert is_searchable_type(_clickgap_memory_type(k)), k


def test_empty_kind_defaults_to_semantic() -> None:
    assert _clickgap_memory_type("") == "semantic"


def test_remap_only_targets_summary() -> None:
    assert _CLICKGAP_TYPE_REMAP == {"summary": "episodic"}


def test_unintended_non_searchable_collision_raises() -> None:
    # A future kind that happens to equal a non-searchable Loom type (and is
    # NOT in the explicit remap) must fail loudly rather than vanish from
    # search. `profile` is non-searchable and not remapped.
    assert "profile" in NON_SEARCHABLE_TYPES
    assert "profile" not in _CLICKGAP_TYPE_REMAP
    with pytest.raises(ValueError, match="silently excluded"):
        _clickgap_memory_type("profile")


# ---- consolidation guard ------------------------------------------------


def _row(memory_type: str, tags: list[str] | None = None) -> dict:
    return {"memory_type": memory_type, "tags": tags or []}


def test_consolidation_same_type_same_polarity_compatible() -> None:
    assert _consolidation_compatible(_row("observation"), _row("observation"))


def test_consolidation_never_merges_across_kind() -> None:
    # An observation must not collapse into a principle.
    assert not _consolidation_compatible(_row("observation"), _row("principle"))


def test_consolidation_never_merges_across_polarity() -> None:
    # A suppression (false_positive) must not merge into a positive peer even
    # when both share memory_type.
    pos = _row("false_positive")
    neg = _row("false_positive", ["polarity:negative"])
    assert not _consolidation_compatible(pos, neg)
    # Two suppressions of the same type MAY merge.
    assert _consolidation_compatible(neg, _row("false_positive", ["polarity:negative"]))


_LESSON = {
    "id": 7,
    "text": "prefer EXPLAIN before OPTIMIZE",
    "kind": "semantic",
    "source": "pipeline",
    "created_at": "2026-01-01T00:00:00",
    "expires_at": None,
    "last_recalled_at": None,
    "recall_count": 0,
    "evidence_count": 1,
    "reasoning": None,
}


def _map_lesson(monkeypatch: pytest.MonkeyPatch, existing: dict) -> tuple[list, list]:
    """Run one lesson through the window mapper with `existing` as the live
    rows the carry-forward lookup finds."""
    import asyncio
    from datetime import datetime

    import server.memory.store as memory_repo
    from server.cli.import_clickgap import _clickgap_map_lesson_window, _ClickgapWrite

    async def _lookup(keys, *, ch=None):
        return {k: existing[k] for k in keys if k in existing}

    monkeypatch.setattr(memory_repo, "memory_rows_by_identity_keys", _lookup)

    class _Embedder:
        async def embed_many(self, texts: list[str]) -> list[list[float]]:
            return [[0.1, 0.2] for _ in texts]

    w = _ClickgapWrite(
        ch=None,
        org="o",
        ns="n",
        agent="clickgap",
        batch_size=10,
        embedder=_Embedder(),
        live_model="fake",
        now=datetime(2026, 1, 1),
        run_version=2,
        actor="process:cli:import-clickgap",
    )
    return asyncio.run(_clickgap_map_lesson_window(w, [dict(_LESSON)], {}, {}))


def test_lesson_rows_carry_the_import_provenance(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both loom.memory and loom.memory_embeddings rows name the CLI writer
    and the `imported` class — search's trust term reads the embedding copy."""
    mem, emb = _map_lesson(monkeypatch, {})
    assert [(r["actor"], r["source_class"]) for r in mem] == [
        ("process:cli:import-clickgap", "imported")
    ]
    assert [r["source_class"] for r in emb] == ["imported"]


def test_lesson_hash_is_the_one_memory_set_stores(monkeypatch: pytest.MonkeyPatch) -> None:
    """content_sha256 is sha256_value of the value, the hash list/search hand
    out as if_match_sha256 — not a hash of the raw text."""
    from server.core.hashing import sha256_value, sha256_value_json

    (row,), _ = _map_lesson(monkeypatch, {})
    assert row["content_sha256"] == sha256_value(_LESSON["text"])
    assert row["content_sha256"] == sha256_value_json(row["value"])


def test_rerun_keeps_loom_side_columns_of_an_imported_lesson(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A re-run's version row of an already-imported lesson carries the pin,
    the review status and the attestation forward instead of resetting them."""
    from datetime import datetime

    from server.memory.store import MemoryRow

    (fresh,), _ = _map_lesson(monkeypatch, {})
    prior = MemoryRow.from_snapshot(
        fresh,
        version=1,
        pinned=True,
        status="conflicted",
        conflict_with=["lesson_9"],
        verified_by="human:alice",
        verified_at=datetime(2026, 2, 1),
        verified_sha256="abc",
        sensitivity="high",
    )
    key = ("o", "n", "clickgap", "-", fresh["session_id"], "lesson_7")
    (row,), _ = _map_lesson(monkeypatch, {key: prior})
    assert row["pinned"] == 1 and row["status"] == "conflicted"
    assert row["conflict_with"] == ["lesson_9"]
    assert (row["verified_by"], row["verified_sha256"], row["sensitivity"]) == (
        "human:alice",
        "abc",
        "high",
    )
    # the lesson's own columns still come from the export
    assert row["version"] == 2 and row["value"] == fresh["value"]
    assert row["content_sha256"] == fresh["content_sha256"]


def _rerun_over_rejected(
    monkeypatch: pytest.MonkeyPatch, stored_text: str, *, hashed: bool = True
) -> dict:
    """The version a re-run writes for lesson 7 over a rejected row that holds
    `stored_text`, under its hash or under none, with a reason that quotes it."""
    from server.core.hashing import sha256_value
    from server.memory.store import MemoryRow

    (fresh,), _ = _map_lesson(monkeypatch, {})
    prior = MemoryRow.from_snapshot(
        fresh,
        version=1,
        value=json.dumps(stored_text),
        content_sha256=sha256_value(stored_text) if hashed else "",
        status="rejected",
        rejection_reason=f"wrong: {stored_text}",
    )
    key = ("o", "n", "clickgap", "-", fresh["session_id"], "lesson_7")
    (row,), _ = _map_lesson(monkeypatch, {key: prior})
    assert row["value"] == fresh["value"] and row["content_sha256"] == fresh["content_sha256"]
    return row


@pytest.mark.parametrize(
    ("stored_text", "hashed"),
    [("never run OPTIMIZE without EXPLAIN", True), (_LESSON["text"], False)],
    ids=["other-text", "no-stored-hash"],
)
def test_rerun_with_other_text_over_a_rejected_lesson_stores_no_reason(
    monkeypatch: pytest.MonkeyPatch, stored_text: str, hashed: bool
) -> None:
    """Fails when a re-run carries a rejection's reason onto text the reason
    was not given for: the lesson stays rejected and its new version stores no
    reason. A stored row with no hash counts as other text."""
    row = _rerun_over_rejected(monkeypatch, stored_text, hashed=hashed)
    assert (row["status"], row["rejection_reason"]) == ("rejected", "")


def test_rerun_with_the_same_text_over_a_rejected_lesson_keeps_the_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a re-run over the text that was rejected drops the reason
    given for it."""
    text = str(_LESSON["text"])
    row = _rerun_over_rejected(monkeypatch, text)
    assert (row["status"], row["rejection_reason"]) == ("rejected", f"wrong: {text}")


def test_first_import_row_is_a_full_version_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """A new lesson's row carries every persisted column, so the checked
    insert funnel accepts it; the export's own columns are kept."""
    from server.memory.store.inserts import check_memory_rows

    (row,), _ = _map_lesson(monkeypatch, {})
    check_memory_rows([row])
    assert row["duplicate_of"] == "" and row["lock_mode"] == "" and row["valid_to"] is None
    assert row["value"] == json.dumps(_LESSON["text"]) and row["version"] == 2


def test_the_imports_categories_take_the_lease_and_a_version_above_the_row_they_replace(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a category row is inserted outside the claim on its name, or with the
    run's version where a live row of the name is stamped above it."""
    import asyncio
    from collections.abc import AsyncIterator
    from contextlib import asynccontextmanager
    from datetime import datetime

    from server.cli.import_clickgap import _clickgap_write_categories, _ClickgapWrite
    from server.identity.app import namespace_catalog as catalog

    heads = {"billing": 5_000, "ops": 0}
    held: list[str] = []
    written: list[tuple[str, dict[str, Any]]] = []

    @asynccontextmanager
    async def _holding(name: str, **k: Any) -> AsyncIterator[bool]:
        held.append(name)
        yield True
        held.remove(name)

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, int]:
            assert "max(version) + 1" in sql and "FROM loom.categories WHERE" in sql
            assert (params["k0"], params["k1"]) == ("o", "n")
            return {"v": max(1_000, heads[params["k2"]] + 1)}

        async def insert(self, table: str, rows: list[dict[str, Any]]) -> None:
            assert table == "loom.categories"
            written.extend((",".join(held), r) for r in rows)

    class _Embedder:
        async def embed_many(self, texts: list[str]) -> list[list[float]]:
            return [[0.1, 0.2] for _ in texts]

    monkeypatch.setattr(catalog.leases, "holding", _holding)
    w = _ClickgapWrite(
        ch=_CH(),
        org="o",
        ns="n",
        agent="clickgap",
        batch_size=10,
        embedder=_Embedder(),
        live_model="fake",
        now=datetime(2026, 1, 1),
        run_version=2,
        actor="process:cli:import-clickgap",
    )
    meta = {
        "c1": {"name": "billing", "description": "invoices", "summary": ""},
        "c2": {"name": "ops", "description": "runbooks", "summary": ""},
    }
    asyncio.run(_clickgap_write_categories(w, meta))
    capsys.readouterr()

    assert [(lease, r["name"], r["version"]) for lease, r in written] == [
        ('namespace-category:["o", "n", "billing"]', "billing", 5_001),
        ('namespace-category:["o", "n", "ops"]', "ops", 1_000),
    ]
    assert all(r["embedding"] == [0.1, 0.2] and r["embedding_dim"] == 2 for _, r in written)


def _export(tmp_path: Path, lessons: Iterable[tuple[int, str]]) -> str:
    """A ClickGap export at `tmp_path` holding `lessons`, each an (id, text), and no
    entities or categories."""
    import sqlite3

    path = tmp_path / "memory.db"
    sdb = sqlite3.connect(path)
    cols = ", ".join(f"{c} TEXT" for c in _LESSON if c != "id")
    sdb.execute(f"CREATE TABLE lessons (id INTEGER, {cols})")
    sdb.execute("CREATE TABLE lesson_entities (lesson_id INTEGER, entity TEXT, entity_kind TEXT)")
    sdb.execute(
        "CREATE TABLE lesson_categories (id INTEGER, name TEXT, description TEXT, summary TEXT)"
    )
    sdb.execute("CREATE TABLE lesson_category_items (lesson_id INTEGER, category_id INTEGER)")
    for lesson_id, text in lessons:
        row = {**_LESSON, "id": lesson_id, "text": text}
        sdb.execute(
            f"INSERT INTO lessons ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})",
            list(row.values()),
        )
    sdb.commit()
    sdb.close()
    return str(path)


def _args(path: str, *, dry_run: bool) -> SimpleNamespace:
    return SimpleNamespace(
        sqlite=path,
        org="o",
        namespace="n",
        agent=None,
        dry_run=dry_run,
        batch_size=10,
        seed_recall_events=False,
    )


def _no_openai_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """An OpenAI embedder whose key is neither in the environment nor installed."""
    from server.core import provider_keys
    from server.embedding import embedder
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-small")
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "embedding_dim", 1536)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr(provider_keys, "_keys", {})
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    monkeypatch.setattr(embedder, "_cached", None)


async def _nothing(*_a: object, **_k: object) -> None:
    return None


def test_a_run_builds_its_embedder_once_the_saved_configuration_s_key_is_loaded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The OpenAI key is in the saved configuration alone, which `model_command` loads, and
    the run reaches its first write with the embedder built from it. Fails with the
    embedder built before the command enrolls: that build raises `EmbedderKeyMissing`."""
    from collections.abc import AsyncIterator
    from contextlib import asynccontextmanager

    import server.core.ch as ch_mod
    from server.cli import import_clickgap as cli
    from server.core.provider_keys import install_provider_keys
    from server.embedding import embedder

    _no_openai_key(monkeypatch)

    @asynccontextmanager
    async def _model_command() -> AsyncIterator[None]:
        # What applying a saved configuration does: its keys installed, the embedder reset.
        install_provider_keys({"openai": "sk-test-not-real"})
        embedder.reset()
        yield

    class _Reached(Exception):
        """The run went on to its first write."""

    written: list[Any] = []

    async def _first_write(w: Any, _meta: Any) -> None:
        written.append(w)
        raise _Reached

    async def _not_held(*_a: object, **_k: object) -> bool:
        return False

    monkeypatch.setattr(ch_mod, "get_client", lambda: SimpleNamespace())
    monkeypatch.setattr("server.cli._ch.connect_verified", _nothing)
    monkeypatch.setattr("server.cli._ch.check_acceptance", _nothing)
    monkeypatch.setattr("server.cli._ch.disconnect", _nothing)
    monkeypatch.setattr("server.core.background.register_buffer_drainer", lambda *_a: None)
    monkeypatch.setattr("server.insights.app.provider_command.model_command", _model_command)
    monkeypatch.setattr(cli, "_clickgap_held", _not_held)
    monkeypatch.setattr(cli, "_clickgap_write_categories", _first_write)
    try:
        with pytest.raises(_Reached):
            cli._cmd_import_clickgap(_args(_export(tmp_path, [(7, "x")]), dry_run=False))
    finally:
        embedder.reset()
    (w,) = written
    assert type(w.embedder).__name__ == "OpenAIEmbedder"
    assert w.embedder._api_key == "sk-test-not-real"
    assert w.live_model == "text-embedding-3-small"


def test_a_dry_run_without_the_embedder_s_key_reports_it_unreachable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A dry run reads no Loom store and loads no saved configuration: an embedder whose
    key is missing is printed as one that does not answer, with the key the environment
    lacks and that the import reads one saved in Settings → Models & keys, and the report
    ends. Fails with the embedder built outside the probe: the dry run then raises
    `EmbedderKeyMissing`, which the CLI answers with exit 2, before its report."""
    import server.core.ch as ch_mod
    from server.cli import import_clickgap as cli

    _no_openai_key(monkeypatch)
    connected: list[str] = []

    async def _connect(*_a: object, **_k: object) -> None:
        connected.append("connect")

    monkeypatch.setattr(ch_mod, "get_client", lambda: SimpleNamespace())
    monkeypatch.setattr("server.cli._ch.connect_verified", _connect)
    monkeypatch.setattr("server.cli._ch.disconnect", _nothing)
    assert cli._cmd_import_clickgap(_args(_export(tmp_path, [(7, "x")]), dry_run=True)) == 0
    out = capsys.readouterr()
    assert (
        "embedder: text-embedding-3-small — UNREACHABLE: LOOM_EMBEDDING_MODEL="
        "text-embedding-3-small needs OPENAI_API_KEY, which this environment does not set. "
        "The dry run loads no configuration saved in Settings → Models & keys; the import "
        "reads a key saved there."
    ) in out.err
    # The refusal's own fix, which sends the operator to save the key there, is not printed.
    assert "Set it in the server's environment" not in out.err
    assert "(dry-run; no writes)" in out.out
    assert connected == []


@pytest.mark.suite_gate
def test_a_run_with_a_held_lesson_exits_1_with_the_count_and_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the importer writes any row, or embeds anything, in a run one of whose
    lessons a required regression suite of the destination holds, when a run with no
    held lesson is stopped too, or when the suites are read before the command connected
    and verified its stores."""
    import server.core.ch as ch_mod
    from server.cli import import_clickgap as cli
    from server.core.hashing import sha256_value
    from server.memory.domain.suite_gate import Check, SuiteAnswer
    from server.memory.store import suite_gate

    path = _export(tmp_path, ((7, str(_LESSON["text"])), (8, "never OPTIMIZE FINAL in a loop")))
    held_sha = sha256_value(json.loads(_clickgap_value_json(str(_LESSON["text"]), None)))
    satisfied: set[str] = set()
    asked: list[list[tuple[str, str]]] = []

    async def _required(org: str, namespace: str, pairs: Any, _ch: Any) -> SuiteAnswer:
        if not _ch.connected:  # what the client answers a statement before `connect()`
            raise RuntimeError("ClickHouse client not connected; call connect() first")
        asked.append(sorted(pairs))
        state = "satisfied" if held_sha in satisfied else "missing"
        return SuiteAnswer(
            answered=frozenset((org, namespace, key, sha) for key, sha in pairs),
            checks={
                (org, namespace, key, sha): Check("lessons", 1, state)
                for key, sha in pairs
                if key == "lesson_7"
            },
        )

    class _Reached(Exception):
        """The run went on to its first write."""

    async def _enroll(*_a: Any, **_k: Any) -> Any:
        ch.connected = True  # the one place the command connects and verifies its stores
        return SimpleNamespace(model_name="m")

    async def _first_write(*_a: Any, **_k: Any) -> None:
        raise _Reached

    async def _no_heads(keys: Any, **_k: Any) -> dict[Any, Any]:
        return {}

    async def _disconnect(_ch: Any) -> None:
        ch.connected = False

    inserts: list[str] = []
    ch = SimpleNamespace(connected=False, insert=lambda table, *_a, **_k: inserts.append(table))
    monkeypatch.setattr(ch_mod, "get_client", lambda: ch)
    monkeypatch.setattr("server.cli._ch.disconnect", _disconnect)
    monkeypatch.setattr("server.memory.store.memory_rows_by_identity_keys", _no_heads)
    monkeypatch.setattr(cli, "_clickgap_enroll", _enroll)
    monkeypatch.setattr(cli, "_clickgap_write_categories", _first_write)
    args = _args(path, dry_run=False)
    before = suite_gate._reader
    suite_gate.use_reader(_required)
    try:
        assert cli._cmd_import_clickgap(args) == 1
        assert "holds 1 of 2 lessons; nothing was written" in capsys.readouterr().err
        assert inserts == []
        # One read for the whole run, asking for every lesson as the row it would write.
        assert [[key for key, _ in pairs] for pairs in asked] == [["lesson_7", "lesson_8"]]
        assert dict(asked[0])["lesson_7"] == held_sha
        # With passing results for the held text the same run goes on to its writes.
        satisfied.add(held_sha)
        with pytest.raises(_Reached):
            cli._cmd_import_clickgap(args)
    finally:
        suite_gate.use_reader(before)
