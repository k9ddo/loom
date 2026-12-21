"""Read receipts: which revision of an item an agent read's answer carried."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import re
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import background, instances, request_work
from server.core.diagnostics import private_work
from server.core.read_envelope import ReplyBudget, bind_budget
from server.memory.app import after_write, read_batch, served_reads
from server.memory.app import read_receipts as rr
from server.memory.domain.read_receipts import (
    DOCUMENT,
    LIST_ENTRY,
    MEMORY,
    NOT_RECORDED,
    SKILL,
    Item,
    Noted,
    Notes,
    ReceiptedDocument,
    add_note,
    every_noted,
    receipts,
    revision_of,
)
from server.memory.store import read_receipts as store
from server.settings import settings
from tests.unit._search_plan import SEARCHED
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl
from tests.unit.clock_fake import ManualClock, idle_time

ROOT = Path(__file__).resolve().parents[2]
SHA = "a" * 64
OTHER_SHA = "b" * 64
MIRROR = "acl-" + "0" * 24
STORE = "crs-" + "0" * 24
# When a redacted row was redacted: any time, since a note reads only that it is set.
_REDACTED_AT = datetime(2026, 1, 1, tzinfo=UTC)

# Every op whose answer is receipted.
RECEIPTED = {
    "memory.search",
    "memory.ask",
    "memory.brief",
    "search.query",
    "memory.get",
    "memory.get_by_id",
    "memory.bulk_get",
    "context.pack",
    "memory.stack",
    "memory.for_file",
    "procedure.match",
    "knowledge.search",
    "knowledge.get",
    "knowledge.list",
    "memory.list",
    "skill.get",
}


def _notes(*noted: tuple[str, str, str, Noted]) -> Notes:
    notes: Notes = {}
    for kind, namespace, key, revision in noted:
        add_note(notes, kind, namespace, key, revision)
    return notes


# ------------------------------------------------------------------- pairing rules


def test_an_item_with_a_version_records_that_version() -> None:
    notes = _notes((MEMORY, "n", "k", Noted(3, SHA)), (MEMORY, "n", "k", Noted(5, OTHER_SHA)))
    assert revision_of(Item(MEMORY, "n", "k", 5), notes) == Noted(5, OTHER_SHA)
    # a version no read noted is still the answer's own: recorded without a hash, and
    # never the nearest note's
    assert revision_of(Item(MEMORY, "n", "k", 4), notes) == Noted(4)
    assert revision_of(Item(MEMORY, "n", "other", 5), notes) == Noted(5)
    assert revision_of(Item(MEMORY, "m", "k", 5), notes) == Noted(5)


def test_an_item_without_a_version_takes_what_the_notes_of_its_key_agree_on() -> None:
    one = _notes((MEMORY, "n", "k", Noted(3, SHA)), (MEMORY, "n", "k", Noted(0)))
    assert revision_of(Item(MEMORY, "n", "k"), one) == Noted(3, SHA)
    # one row read through two tables: its search document is at another version
    same = _notes((MEMORY, "n", "k", Noted(3, SHA)), (MEMORY, "n", "k", Noted(8, SHA)))
    assert revision_of(Item(MEMORY, "n", "k"), same) == Noted(0, SHA)
    # two writers' rows under one key: the answer does not say which one it printed
    two = _notes((MEMORY, "n", "k", Noted(3, SHA)), (MEMORY, "n", "k", Noted(8, OTHER_SHA)))
    assert revision_of(Item(MEMORY, "n", "k"), two) == NOT_RECORDED
    # a hash one note lacks is not assumed equal
    unknown = _notes((MEMORY, "n", "k", Noted(3, SHA)), (MEMORY, "n", "k", Noted(8)))
    assert revision_of(Item(MEMORY, "n", "k"), unknown) == NOT_RECORDED
    # the read held a passage of the row only
    passage = _notes((MEMORY, "n", "k", Noted(0)))
    assert revision_of(Item(MEMORY, "n", "k"), passage) == NOT_RECORDED
    # no read of the op held a row of this key
    assert revision_of(Item(MEMORY, "n", "other"), one) is None


def test_a_second_note_of_a_version_adds_what_the_first_lacked() -> None:
    notes: Notes = {}
    add_note(notes, MEMORY, "n", "k", Noted(3))
    add_note(notes, MEMORY, "n", "k", Noted(3, SHA))
    add_note(notes, MEMORY, "n", "k", Noted(3, OTHER_SHA))  # the first hash stays
    assert notes == {(MEMORY, "n", "k"): {3: Noted(3, SHA)}}


@pytest.mark.parametrize("withheld_first", [False, True])
def test_a_hash_one_note_withheld_is_not_added_by_another(withheld_first: bool) -> None:
    """A row redacted or labelled between two reads of one version: the read that found
    it so leaves the hash out, and the other read's hash is not recorded for it."""
    held, withheld = Noted(3, SHA), Noted(3, withheld=True)
    notes = _notes(
        *(
            (MEMORY, "n", "k", noted)
            for noted in ([withheld, held] if withheld_first else [held, withheld])
        ),
        (MEMORY, "n", "k", Noted(3, OTHER_SHA)),  # nor a later read's
    )
    # the receipt holds the version and no hash, and nothing of the mark
    assert revision_of(Item(MEMORY, "n", "k", 3), notes) == Noted(3)
    assert revision_of(Item(MEMORY, "n", "k"), notes) == Noted(3)
    assert every_noted(notes) == [(Item(MEMORY, "n", "k", 3), Noted(3))]
    # a hash passed with the mark is dropped too
    assert _notes((MEMORY, "n", "k", Noted(3, SHA, withheld=True))) == {
        (MEMORY, "n", "k"): {3: Noted(3, withheld=True)}
    }


def test_two_stored_versions_of_one_document_revision_are_not_recorded() -> None:
    notes: Notes = {}
    chunk = Item(DOCUMENT, "n", "doc", 2, 0)
    add_note(notes, DOCUMENT, "n", "doc", Noted(2))
    add_note(notes, DOCUMENT, "n", "doc", Noted(2, "", 11))
    add_note(notes, DOCUMENT, "n", "doc", Noted(2, "", 11))
    assert revision_of(chunk, notes) == Noted(2, "", 11)
    # a write that numbered the same revision again: which one a chunk came from is unknown
    add_note(notes, DOCUMENT, "n", "doc", Noted(2, "", 12))
    add_note(notes, DOCUMENT, "n", "doc", Noted(2, "", 11))  # a later note settles nothing
    assert revision_of(chunk, notes) == Noted(2)
    assert every_noted(notes) == [(Item(DOCUMENT, "n", "doc", 2), Noted(2))]


def test_the_receipts_are_of_the_answers_items_not_of_every_note() -> None:
    notes = _notes((MEMORY, "n", "kept", Noted(1, SHA)), (MEMORY, "n", "trimmed", Noted(2, SHA)))
    kept, carried = Item(MEMORY, "n", "kept", 1), Item(MEMORY, "n", "carried", 4)
    named = Item(MEMORY, "n", "named")  # no version in the answer and no note: no receipt
    assert receipts([kept, carried, named], notes) == [(kept, Noted(1, SHA)), (carried, Noted(4))]


def test_a_passage_of_a_row_is_left_out_beside_the_row() -> None:
    notes = _notes((MEMORY, "n", "fact", Noted(6, SHA)))
    passage, row = Item(MEMORY, "n", "fact", 0), Item(MEMORY, "n", "fact", 6)
    assert receipts([passage, row], notes) == [(row, Noted(6, SHA))]
    # alone, the passage is a receipt with no revision, whether its row was noted or not
    assert receipts([passage], notes) == [(passage, NOT_RECORDED)]
    assert receipts([passage], {}) == [(passage, NOT_RECORDED)]


def test_one_receipt_for_each_revision_and_chunk() -> None:
    notes = _notes((MEMORY, "n", "k", Noted(1, SHA)), (DOCUMENT, "n", "doc", Noted(2, "", 9)))
    row = Item(MEMORY, "n", "k", 1)
    first, third = Item(DOCUMENT, "n", "doc", 2, 0), Item(DOCUMENT, "n", "doc", 2, 3)
    assert receipts([row, row, first, third, third], notes) == [
        (row, Noted(1, SHA)),
        (first, Noted(2, "", 9)),
        (third, Noted(2, "", 9)),
    ]


def test_a_key_lookups_answer_is_every_noted_revision() -> None:
    notes = _notes(
        (MEMORY, "n", "k", Noted(1, SHA)),
        (MEMORY, "n", "k", Noted(4)),
        (DOCUMENT, "m", "doc", Noted(2, "", 9)),
    )
    assert every_noted(notes) == [
        (Item(MEMORY, "n", "k", 1), Noted(1, SHA)),
        (Item(MEMORY, "n", "k", 4), Noted(4)),
        (Item(DOCUMENT, "m", "doc", 2), Noted(2, "", 9)),
    ]


# ------------------------------------------------------------------------ the row


def _table_columns(table: str = store.TABLE) -> set[str]:
    """A receipt table's columns as schema.sql has them: the creating migration and every
    migration that adds one."""
    schema = (ROOT / "schemas" / "schema.sql").read_text()
    ddl = schema.split(f"CREATE TABLE IF NOT EXISTS {table}\n", 1)[1].split(";", 1)[0]
    return set(re.findall(r"^\s+`(\w+)` ", ddl, flags=re.M))


def test_the_migration_constant_names_the_file_that_creates_the_table() -> None:
    [path] = (ROOT / "schemas" / "migrations").glob("*_read_receipts.sql")
    assert int(path.name.split("_")[0]) == store.MIGRATION
    assert f"CREATE TABLE IF NOT EXISTS {store.TABLE}" in path.read_text()


def test_the_v2_constant_names_the_file_that_adds_the_private_store() -> None:
    [path] = (ROOT / "schemas" / "migrations").glob("*_read_receipts_private.sql")
    assert int(path.name.split("_")[0]) == store.MIGRATION_V2 == rr.MIGRATION_V2
    assert f"CREATE TABLE IF NOT EXISTS {store.PRIVATE_TABLE}" in path.read_text()


def test_the_private_store_takes_reserved_names() -> None:
    """It holds the receipts of mirrored and code store items, which the ordinary table's
    check refuses."""
    from server.core import naming

    schema = (ROOT / "schemas" / "schema.sql").read_text()
    ddl = schema.split(f"CREATE TABLE IF NOT EXISTS {store.PRIVATE_TABLE}\n", 1)[1]
    assert naming.not_reserved_sql() not in ddl.split(";", 1)[0]


def test_a_private_row_holds_no_content_hash() -> None:
    reader = store.Reader(org="o", operation="memory.search", request_id="r")
    [row] = store.build_rows(reader, [(Item(MEMORY, "n", "k", 3), Noted(3, SHA))], private=True)
    assert row["content_sha256"] == "" and row["version"] == 3


def test_a_row_carries_its_items_source_leg_and_digest_and_the_readers_person() -> None:
    reader = store.Reader(
        org="o",
        operation="knowledge.search",
        bot="sa:helper",
        person="unmapped:U0ACME42",
        audience=("user:ana@acme.com",),
    )
    item = Item(
        DOCUMENT,
        "n",
        "doc://a",
        2,
        source_id="src-1",
        leg="live",
        credential_mode="obo",
        op_digest="d" * 64,
        rows=7,
        bytes=512,
    )
    [row] = store.build_rows(reader, [(item, Noted(2))])
    assert {c: row[c] for c in ("bot", "person", "audience")} == {
        "bot": "sa:helper",
        "person": "unmapped:U0ACME42",
        "audience": ["user:ana@acme.com"],
    }
    assert [row[c] for c in ("source_id", "leg", "credential_mode", "op_digest")] == [
        "src-1",
        "live",
        "obo",
        "d" * 64,
    ]
    assert (row["rows"], row["bytes"]) == (7, 512)


def test_one_item_read_by_two_operations_keeps_a_row_for_each() -> None:
    first = Item(MEMORY, "n", "k", 3, op_digest="a" * 64)
    second = Item(MEMORY, "n", "k", 3, op_digest="b" * 64)
    served = receipts([first, second, first], {})
    assert [item.op_digest for item, _ in served] == ["a" * 64, "b" * 64]


def test_an_item_with_version_0_and_no_note_is_kept() -> None:
    """A live leg or a list entry has no note: its version 0 records "not recorded",
    never the "nobody noted this row" an item without a version reads as."""
    leg = Item(MEMORY, "n", "op:query", 0, leg="live", op_digest="c" * 64, rows=3, bytes=120)
    assert receipts([leg, Item(MEMORY, "n", "unnoted")], {}) == [(leg, Noted())]


def test_the_table_refuses_the_names_the_check_before_the_queue_leaves_out() -> None:
    from server.core import naming

    ddl = (ROOT / "schemas" / "migrations" / f"{store.MIGRATION}_read_receipts.sql").read_text()
    assert f"CHECK {naming.not_reserved_sql()}\n" in ddl


def test_a_row_holds_the_tables_columns_and_no_content() -> None:
    reader = store.Reader(org="o", operation="memory.search", request_id="r", agent="codex")
    memory, document = store.build_rows(
        reader,
        [
            (Item(MEMORY, "n", "k", 3), Noted(3, SHA)),
            (Item(DOCUMENT, "m", "doc://a", 2, 5), Noted(2, "", 11)),
        ],
    )
    assert set(memory) == set(document) == _table_columns()
    assert _table_columns(store.PRIVATE_TABLE) == _table_columns()
    assert not {"value", "content", "content_excerpt", "query", "prompt"} & set(memory)
    assert memory["ts"].microsecond == 0 and memory["ts"].tzinfo is None
    assert isinstance(memory["receipt_id"], uuid.UUID)
    assert memory["receipt_id"] != document["receipt_id"]
    assert {k: v for k, v in memory.items() if k not in ("ts", "receipt_id")} == {
        "org": "o",
        "namespace": "n",
        "kind": MEMORY,
        "item_key": "k",
        "version": 3,
        "content_sha256": SHA,
        "doc_version": 0,
        "chunk_idx": -1,
        "operation": "memory.search",
        "request_id": "r",
        "run_id": "-",
        "actor": "",
        "token_id": "",
        "agent": "codex",
        "user_id": "-",
        "session_id": "-",
        "consumer": "",
        "as_of_ns": 0,
        "bot": "",
        "person": "",
        "audience": [],
        "source_id": "",
        "leg": "indexed",
        "credential_mode": "",
        "op_digest": "",
        "rows": 0,
        "bytes": 0,
    }
    # a document is filed under the namespace that holds it, by revision and chunk
    assert [document[c] for c in ("namespace", "item_key", "version", "doc_version")] == [
        "m",
        "doc://a",
        2,
        11,
    ]
    assert (document["chunk_idx"], document["content_sha256"]) == (5, "")


@pytest.mark.parametrize(
    ("agent", "stored"), [("codex", "codex"), ("", "-"), ("-", "-"), ("*", "-")]
)
def test_a_read_that_names_no_agent_stores_the_sentinel(agent: str, stored: str) -> None:
    """An agent left out, and the `*` of a read across agents, name nobody: the column
    holds `-`, as the user, session and run columns do."""
    reader = store.Reader(org="o", operation="memory.search", agent=agent)
    [row] = store.build_rows(reader, [(Item(MEMORY, "n", "k", 3), Noted(3, SHA))])
    assert row["agent"] == stored


@pytest.mark.parametrize(
    ("batch", "expected"),
    [(rr.RECEIPTS, "loom.read_receipts"), (rr.PRIVATE, "loom.read_receipts_private")],
)
def test_the_insert_is_a_background_async_insert(
    monkeypatch: pytest.MonkeyPatch, batch: Any, expected: str
) -> None:
    """Each batch writes to its own table, in the background window."""
    calls: list[tuple[str, list[dict[str, Any]], dict[str, Any]]] = []

    class _Ch:
        async def insert(self, table: str, rows: list[dict[str, Any]], *, settings: Any) -> None:
            calls.append((table, rows, settings))

    monkeypatch.setattr("server.core.repo_base._default_client", _Ch)
    rows = [{"org": "o"}]
    asyncio.run(batch.insert(rows))
    [(table, sent, sent_settings)] = calls
    assert (table, sent) == (expected, rows)
    assert sent_settings["async_insert"] == 1
    assert sent_settings["async_insert_busy_timeout_max_ms"] == int(
        settings.ch_batched_insert_background_wait_max_ms
    )


# ------------------------------------------------------------------- the wrapper

_INPUT = SimpleNamespace(org="o", namespace="n", agent="codex")


@pytest.fixture
def written(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[list[dict[str, Any]]]]:
    """Receipts on and every live replica able to erase them: the rows of each insert."""
    batches: list[list[dict[str, Any]]] = []

    async def _insert(rows: list[dict[str, Any]], **_kw: Any) -> None:
        batches.append(rows)

    monkeypatch.setattr(rr.RECEIPTS, "insert", _insert)
    monkeypatch.setattr(instances, "live_rows", lambda: [{"schema_version": store.MIGRATION_V2}])
    monkeypatch.setattr(settings, "read_receipts_enabled", True)
    monkeypatch.setattr(read_batch, "_SEND_INTERVAL_S", 0)  # the sender sends at its next turn
    rr._reset_for_tests()
    read_batch._reset_for_tests()
    yield batches
    rr._reset_for_tests()
    read_batch._reset_for_tests()


@pytest.fixture
def private_written(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> list[list[dict[str, Any]]]:
    """The rows of each insert into the private store, beside `written`'s."""
    batches: list[list[dict[str, Any]]] = []

    async def _insert(rows: list[dict[str, Any]], **_kw: Any) -> None:
        batches.append(rows)

    monkeypatch.setattr(rr.PRIVATE, "insert", _insert)
    return batches


def _run(handler: Any, input: Any = _INPUT) -> Any:
    async def _go() -> Any:
        out = await handler(input)
        await after_write.drain()
        return out

    return asyncio.run(_go())


def _op(note: Callable[[], None], out: Any = None, items_of: Any = None) -> Any:
    """A receipted op whose handler makes `note`'s notes and answers `out`."""

    async def handler(_input: Any) -> Any:
        note()
        return out

    return rr.records_receipts(items_of)(handler)


def _note_k() -> None:
    rr.note_memory("n", "k", version=3, sha256=SHA)


def _receipt(
    kind: str,
    namespace: str,
    key: str,
    version: int,
    sha256: str = "",
    doc_version: int = 0,
    chunk_idx: int = -1,
) -> tuple[Any, ...]:
    return (kind, namespace, key, version, sha256, doc_version, chunk_idx)


def _receipts(written: list[list[dict[str, Any]]]) -> list[tuple[Any, ...]]:
    return [
        _receipt(
            r["kind"],
            r["namespace"],
            r["item_key"],
            r["version"],
            r["content_sha256"],
            r["doc_version"],
            r["chunk_idx"],
        )
        for rows in written
        for r in rows
    ]


def test_an_op_writes_a_row_for_each_noted_item_of_its_answer(
    written: list[list[dict[str, Any]]],
) -> None:
    def note() -> None:
        rr.note_memory("n", "kept", version=3, sha256=SHA)
        rr.note_memory("n", "trimmed", version=9, sha256=OTHER_SHA)

    out = SimpleNamespace(rows=[("n", "kept"), ("n", "not_noted")])
    assert _run(_op(note, out, rr.memory_rows(lambda _i, o: o.rows))) is out
    assert _receipts(written) == [_receipt(MEMORY, "n", "kept", 3, SHA)]


def test_a_key_lookup_writes_every_row_it_noted(written: list[list[dict[str, Any]]]) -> None:
    def note() -> None:
        rr.note_memory("n", "a", version=1, sha256=SHA)
        rr.note_document("n", "doc://a", revision=2, doc_version=11)

    _run(_op(note))
    assert _receipts(written) == [
        _receipt(MEMORY, "n", "a", 1, SHA),
        _receipt(DOCUMENT, "n", "doc://a", 2, "", 11),
    ]


def test_the_reader_comes_from_the_request(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    from server.auth import context as auth_context
    from server.core.logging_config import request_id_var
    from server.identity.app import request_scope as scope_mod
    from server.identity.domain.read_scope import ReadFilters
    from server.observability import genai, run_context

    token = SimpleNamespace(subject="Alice@Example.com", token_id="tok-1")
    monkeypatch.setattr(auth_context, "current_auth", lambda: token)
    own = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    monkeypatch.setattr(scope_mod, "request_scope", lambda: own)
    monkeypatch.setattr(genai, "current_operation", lambda: "memory.get")
    # the body names a session and no user: the user is the token's read scope
    input = SimpleNamespace(org="o", namespace="n", agent="codex", user_id="-", session_id="s9")

    async def _go() -> None:
        request_id_var.set("req-1")
        run_context.set_ledger_run("run-1")
        await _op(_note_k)(input)
        await after_write.drain()

    asyncio.run(_go())
    [[row]] = written
    reader = ("operation", "request_id", "run_id", "actor", "token_id", "agent")
    assert [row[c] for c in reader] == [
        "memory.get",
        "req-1",
        "run-1",
        "Alice@Example.com",
        "tok-1",
        "codex",
    ]
    assert (row["org"], row["user_id"], row["session_id"]) == ("o", "u1", "s9")


def test_the_run_is_the_one_every_ledger_files_the_request_under(
    written: list[list[dict[str, Any]]],
) -> None:
    """The request's own `run_id` when it carries one, else the run bound to it: the rule
    of the op ledger and the exposure ledger, so a receipt joins both on the run."""
    from server.observability import run_context

    def reads(run_id: str | None) -> SimpleNamespace:
        return SimpleNamespace(org="o", namespace="n", agent="codex", run_id=run_id)

    async def _go(bound: str, input: Any) -> None:
        run_context.set_ledger_run(bound)
        await _op(_note_k)(input)
        await after_write.drain()
        assert written[-1][0]["run_id"] == (run_context.ledger_run_for(input.run_id) or "-")

    asyncio.run(_go("run-bound", reads("run-named")))
    asyncio.run(_go("run-bound", reads(None)))
    asyncio.run(_go("", reads("run-named")))
    asyncio.run(_go("", reads(None)))
    assert [rows[0]["run_id"] for rows in written] == ["run-named", "run-bound", "run-named", "-"]


def test_a_document_read_names_the_reader_the_request_named(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    from server.observability import genai

    named = {"agent": "planner", "user_id": "carol", "session_id": "s1"}
    monkeypatch.setattr(genai, "admitted_identity", lambda: named)
    input = SimpleNamespace(org="o", namespace="n")  # a document op's input names no reader
    _run(_op(lambda: rr.note_document("n", "doc://a", revision=1)), input)
    [[row]] = written
    assert (row["agent"], row["user_id"], row["session_id"]) == ("planner", "carol", "s1")


@pytest.mark.parametrize("private", [False, True])
def test_a_receipt_made_under_private_work_takes_nothing_from_the_transports_identity(
    written: list[list[dict[str, Any]]],
    private_written: list[list[dict[str, Any]]],
    private: bool,
) -> None:
    """A receipt held under a reply budget is written at the flush, once the private work
    has ended, as the row a direct answer writes: it names no one from the transport's
    identity either, and goes to the same store."""
    from server.core.logging_config import request_id_var
    from server.observability import genai

    stored = private_written if private else written
    op = _op(lambda: rr.note_document("n", "doc://a", revision=1))

    async def _go(held: bool) -> int:
        """Answer once, held or not: the inserts made before the flush."""
        before = len(stored)
        request_id_var.set("req-1")
        genai.set_identity(
            org="o",
            namespace="n",
            agent="planner",
            user_id="carol",
            session_id="s1",
            operation="knowledge.get",
        )
        with contextlib.ExitStack() as budgeted:
            if held:
                budgeted.enter_context(bind_budget(ReplyBudget(1_000, "call")))
                budgeted.enter_context(rr.deferring())
            with private_work() if private else contextlib.nullcontext():
                await op(SimpleNamespace(org="o", namespace="n"))  # its input names no reader
            await after_write.drain()
            at_once = len(stored) - before
            rr.flush_deferred({})
        await after_write.drain()
        return at_once

    # The identity is set in each run's own context: nothing leaks between them.
    assert asyncio.run(_go(held=False)) == 1
    assert asyncio.run(_go(held=True)) == 0, "a held answer is written at the flush"
    assert (written if private else private_written) == []
    [direct], [held] = stored
    reader = ("operation", "request_id", "agent", "user_id", "session_id")
    named = ("-", "-", "-") if private else ("planner", "carol", "s1")
    assert tuple(direct[c] for c in reader) == ("knowledge.get", "req-1", *named)
    own = {"receipt_id", "ts"}  # each row's id, and the second it was built in
    assert {c: v for c, v in held.items() if c not in own} == {
        c: v for c, v in direct.items() if c not in own
    }


def test_a_read_that_names_no_user_is_not_filed_under_the_tokens_subject(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    """A transport traces an unnamed user as the token's subject; a receipt keeps the
    subject in `actor` and the user unset, so reads made as an end user stay apart from
    reads a token of that name made. The traced identity is the same when the request
    names the token's own subject as its user, on an op whose input has no `user_id`:
    that read is filed under `-` too."""
    from server.auth import context as auth_context
    from server.observability import genai

    token = SimpleNamespace(subject="svc-reader", token_id="tok-1")
    monkeypatch.setattr(auth_context, "current_auth", lambda: token)
    traced = {"agent": "planner", "user_id": "svc-reader"}
    monkeypatch.setattr(genai, "admitted_identity", lambda: traced)
    input = SimpleNamespace(org="o", namespace="n")
    _run(_op(lambda: rr.note_document("n", "doc://a", revision=1)), input)
    [[row]] = written
    assert (row["actor"], row["user_id"], row["session_id"]) == ("svc-reader", "-", "-")


def _scope_raises(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    """The request of a token `support-bot` whose read scope raises `error` when read,
    and which named user `u-17` and session `s-4` to the transport."""
    from server.auth import context as auth_context
    from server.identity.app import request_scope as scope_mod
    from server.observability import genai

    def refused() -> Any:
        raise error

    token = SimpleNamespace(subject="support-bot", token_id="tok-7")
    monkeypatch.setattr(auth_context, "current_auth", lambda: token)
    monkeypatch.setattr(scope_mod, "request_scope", refused)
    traced = {"agent": "planner", "user_id": "u-17", "session_id": "s-4"}
    monkeypatch.setattr(genai, "admitted_identity", lambda: traced)


def _unresolved_scopes() -> list[Any]:
    from server.core.errors import AuthInsufficientError, IdentityIncompleteError

    return [
        pytest.param(IdentityIncompleteError("own_session requires session_id"), id="incomplete"),
        pytest.param(AuthInsufficientError("the scope does not allow '*'"), id="refused"),
    ]


@pytest.mark.parametrize("refusal", _unresolved_scopes())
def test_an_unresolved_scope_is_filed_under_the_subject_with_no_user_or_session(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]], refusal: Exception
) -> None:
    """A document op takes no user or session, so a token narrowed to a user or a session
    can be served a read whose scope did not resolve. Nothing validated the user and
    session that request names, in its input or to the transport: the receipt names the
    token alone, with the run, agent and consumer of any receipt."""
    from server.observability import run_context

    _scope_raises(monkeypatch, refusal)
    input = SimpleNamespace(org="o", namespace="n", user_id="u-18", session_id="s-5")

    async def _go() -> None:
        run_context.set_ledger_run("run-1")
        await _op(lambda: rr.note_document("n", "doc://a", revision=1))(input)
        await after_write.drain()

    asyncio.run(_go())
    [[row]] = written
    assert (row["actor"], row["token_id"]) == ("support-bot", "tok-7")
    assert (row["user_id"], row["session_id"]) == ("-", "-")
    assert (row["org"], row["run_id"], row["agent"]) == ("o", "run-1", "planner")
    assert rr._raised == 0


def test_a_scope_that_could_not_be_checked_writes_no_receipt(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    """Only the two refusals of a scope that does not resolve file a read under the
    subject. Any other error says nothing about the token: the read answers, the answer
    has no receipt and the loss is counted."""
    _scope_raises(monkeypatch, RuntimeError("the auth context is gone"))
    out = object()
    assert _run(_op(lambda: rr.note_document("n", "doc://a", revision=1), out)) is out
    assert written == [] and (rr._raised, rr.RECEIPTS.queued) == (1, [])


@pytest.mark.parametrize("refusal", _unresolved_scopes())
def test_no_such_receipt_while_a_replica_cannot_erase_receipts(
    monkeypatch: pytest.MonkeyPatch,
    written: list[list[dict[str, Any]]],
    caplog: pytest.LogCaptureFixture,
    refusal: Exception,
) -> None:
    """The replica gate is asked before the reader is built: a read under a scope that
    does not resolve is counted by the gate's line, like any answer it refuses."""
    _scope_raises(monkeypatch, refusal)
    monkeypatch.setattr(
        instances, "live_rows", lambda: [{"schema_version": store.MIGRATION_V2 - 1}]
    )
    with caplog.at_level("WARNING", logger=rr.__name__):
        _run(_op(lambda: rr.note_document("n", "doc://a", revision=1)))
    assert written == [] and (rr._unrecorded, rr._raised, rr.RECEIPTS.queued) == (1, 0, [])
    assert _said(caplog, "read receipts") == [
        f"read receipts not written: a live replica is older than migration {store.MIGRATION_V2} "
        "(answers not recorded since the process started: 1)"
    ]


def _read_bound_as(raw_args: dict[str, Any], auth: Any) -> None:
    """One receipted read of a request whose consumer the transport bound from its
    arguments and its token, inside the request's own context."""
    from server.observability import consumer

    async def _go() -> None:
        consumer.bind_current_consumer(raw_args, auth)
        await _op(_note_k)(_INPUT)
        await after_write.drain()

    asyncio.run(_go())


@pytest.mark.parametrize(
    ("raw_args", "auth", "stored"),
    [
        # the token's claim, whatever the request names itself
        (
            {"consumer": "loom-ui"},
            SimpleNamespace(subject="sa:qa", consumer="qa-agent"),
            "qa-agent",
        ),
        # the request's own word, stripped
        ({"consumer": " loom-ui "}, SimpleNamespace(subject="alice", consumer=""), "loom-ui"),
        ({"consumer": "billing-bot"}, None, "billing-bot"),
    ],
)
def test_a_row_carries_the_requests_named_consumer(
    written: list[list[dict[str, Any]]], raw_args: dict[str, Any], auth: Any, stored: str
) -> None:
    _read_bound_as(raw_args, auth)
    [[row]] = written
    assert row["consumer"] == stored
    # the agent the request names stays: the client's name is a label beside it
    assert row["agent"] == "codex"


@pytest.mark.parametrize(
    "auth",
    [
        None,  # anonymous
        SimpleNamespace(subject="alice", consumer=""),  # user
        SimpleNamespace(subject="sa:ci", consumer=""),  # service-account
    ],
)
def test_a_request_with_no_named_consumer_stores_an_empty_consumer(
    written: list[list[dict[str, Any]]], auth: Any
) -> None:
    """The ledgers' class fallback names a kind of subject, not a client: a receipt
    stores none of the three, so "named none" is one value."""
    from server.observability import consumer

    assert consumer.resolve_consumer_and_source({}, auth)[1] == consumer.SOURCE_CLASS
    _read_bound_as({}, auth)
    [[row]] = written
    assert row["consumer"] == ""


async def test_a_receipt_written_before_the_consumer_column_exists_is_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A build ahead of the service's schema (an isolated server, the deployment before
    # its boot migration) loses the consumer, not the receipt: the row then reads as
    # naming none and is counted as served.
    from server.core import ch as ch_mod

    live = {"org": "String", "item_key": "String"}
    sent: list[dict[str, Any]] = []

    class Driver:
        async def query(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
            assert sql.startswith("DESCRIBE TABLE ")
            return SimpleNamespace(column_names=["name", "type"], result_rows=list(live.items()))

        async def insert(self, table: str, data: Any, *, column_names: Any, **_: Any) -> None:
            assert table == store.TABLE and not set(column_names) - live.keys()
            sent.extend(dict(zip(column_names, row, strict=True)) for row in data)

    async def table_present(*args: Any, **kwargs: Any) -> None:
        pass

    monkeypatch.setattr(ch_mod, "_COLUMN_TYPES", {})
    monkeypatch.setattr(ch_mod, "_PROJECTION_WARNED", set())
    monkeypatch.setattr(ch_mod, "_INSERT_OBSERVERS", [])
    monkeypatch.setattr(ch_mod, "guard_pending_schema", table_present)
    monkeypatch.setattr(ch_mod.CHClient, "client", property(lambda self: Driver()))

    await store.insert([{"org": "o", "item_key": "k", "consumer": "loom-ui"}], ch=ch_mod.CHClient())
    assert sent == [{"org": "o", "item_key": "k"}]


def test_the_served_fragment_names_every_inspecting_consumer() -> None:
    from server.memory.store import receipt_reads
    from server.observability import consumer

    assert receipt_reads.served_params() == {"inspectors": list(consumer.INSPECTOR_CONSUMERS)}
    assert {"loom-ui", "loom-assistant"} <= set(receipt_reads.served_params()["inspectors"])
    # the list is bound, never written into the statement
    assert receipt_reads.SERVED == "consumer NOT IN {inspectors:Array(String)}"


def test_the_receipted_ops_without_a_user_or_session_field_are_the_seven_the_page_names() -> None:
    """Their receipts name the user and session the request named to the transport: the
    design page lists these ops, and that all but `search.query` have no agent field."""
    from server.operations.registry import OPERATIONS_BY_NAME

    def lacks(name: str, field: str) -> bool:
        return field not in OPERATIONS_BY_NAME[name].input_model.model_fields

    unnamed = {name for name in RECEIPTED if lacks(name, "user_id") or lacks(name, "session_id")}
    assert unnamed == {
        "knowledge.search",
        "knowledge.get",
        "knowledge.list",
        "search.query",
        "memory.get_by_id",
        "memory.for_file",
        "skill.get",
    }
    assert {name for name in unnamed if not lacks(name, "agent")} == {"search.query"}


def test_a_reader_string_utf8_cannot_hold_costs_no_answer_its_receipt(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    """A token's claim can carry a lone surrogate into the run, agent, user and session a
    receipt names (the transports refuse a request that names one), and an insert cannot
    encode one. Each is stored with `?` in its place: the answer keeps its row, and so do
    the answers that share its insert."""
    from server.observability import genai

    async def _encoding(rows: list[dict[str, Any]], **_kw: Any) -> None:
        for row in rows:
            for value in row.values():
                if isinstance(value, str):
                    value.encode("utf-8")  # the client encodes every string it sends
        written.append(rows)

    monkeypatch.setattr(rr.RECEIPTS, "insert", _encoding)
    monkeypatch.setattr(read_batch, "_SEND_INTERVAL_S", 0.5)
    to_transport: dict[str, str] = {}
    monkeypatch.setattr(genai, "admitted_identity", lambda: to_transport)
    lone = "\ud800"
    in_body = SimpleNamespace(
        org="o",
        namespace="n",
        agent=f"a-{lone}",
        user_id=f"u-{lone}",
        session_id=f"s-{lone}",
        run_id=f"r-{lone}",
    )
    op = _op(_note_k)

    async def _go() -> None:
        await op(_INPUT)
        await op(in_body)
        # an op whose input names no reader takes the transport's
        to_transport.update(agent=f"ta-{lone}", user_id=f"tu-{lone}", session_id=f"ts-{lone}")
        await op(SimpleNamespace(org="o", namespace="n"))
        await after_write.drain()

    # On a manual clock the three answers are inside one interval, so they share an insert.
    with asyncio.Runner() as runner, idle_time(runner.get_loop(), ManualClock()):
        runner.run(_go())
    [rows] = written
    assert rr.RECEIPTS.failed == 0
    reader = ("agent", "user_id", "session_id", "run_id")
    assert [[row[c] for c in reader] for row in rows] == [
        ["codex", "-", "-", "-"],
        ["a-?", "u-?", "s-?", "r-?"],
        ["ta-?", "tu-?", "ts-?", "-"],
    ]


def test_an_op_run_inside_another_writes_nothing_itself(
    written: list[list[dict[str, Any]]],
) -> None:
    def note() -> None:
        rr.note_memory("n", "a", version=1, sha256=SHA)
        rr.note_memory("n", "b", version=2, sha256=SHA)

    inner = _op(note)

    async def outer_handler(input: Any) -> Any:
        await inner(input)
        return SimpleNamespace(rows=[("n", "a")])

    outer = rr.records_receipts(rr.memory_rows(lambda _i, o: o.rows))(outer_handler)
    _run(outer)
    # one write, of the outer answer's items, with the revisions the inner read held
    assert [_receipts([rows]) for rows in written] == [[_receipt(MEMORY, "n", "a", 1, SHA)]]


def test_a_note_made_after_the_answer_is_not_the_answers(
    written: list[list[dict[str, Any]]],
) -> None:
    late: list[asyncio.Task[None]] = []

    async def _later() -> None:
        await asyncio.sleep(0)
        rr.note_memory("n", "late", version=2, sha256=SHA)

    async def handler(_input: Any) -> None:
        _note_k()
        late.append(asyncio.get_running_loop().create_task(_later()))

    op = rr.records_receipts()(handler)

    async def _go() -> None:
        await op(_INPUT)
        await asyncio.gather(*late)
        await after_write.drain()

    asyncio.run(_go())
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 3, SHA)]


def test_a_task_the_handler_awaits_notes_into_its_answer(
    written: list[list[dict[str, Any]]],
) -> None:
    async def leg() -> None:
        rr.note_memory("n", "leg", version=2, sha256=SHA)

    async def handler(_input: Any) -> None:
        await asyncio.get_running_loop().create_task(leg())

    _run(rr.records_receipts()(handler))
    assert _receipts(written) == [_receipt(MEMORY, "n", "leg", 2, SHA)]


def test_two_ops_at_once_keep_their_own_notes(written: list[list[dict[str, Any]]]) -> None:
    async def handler(input: Any) -> None:
        rr.note_memory("n", input.key, version=1, sha256=SHA)
        await asyncio.sleep(0)  # the other op notes its row meanwhile

    op = rr.records_receipts()(handler)

    async def _go() -> None:
        first = SimpleNamespace(org="o", namespace="n", agent="a", key="x")
        second = SimpleNamespace(org="o", namespace="n", agent="b", key="y")
        await asyncio.gather(op(first), op(second))
        await after_write.drain()

    asyncio.run(_go())
    rows = sorted((r["agent"], r["item_key"]) for batch in written for r in batch)
    assert rows == [("a", "x"), ("b", "y")]


def test_a_note_outside_a_receipted_op_is_kept_nowhere() -> None:
    _note_k()
    rr.note_document("n", "doc://a", revision=1)
    assert rr._notes.get() is None


# ------------------------------------------------------------------------ the gates


def test_no_receipt_while_the_setting_is_off(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    monkeypatch.setattr(settings, "read_receipts_enabled", False)
    noted: list[Any] = []

    async def handler(_input: Any) -> None:
        _note_k()
        noted.append(rr._notes.get())

    _run(rr.records_receipts()(handler))
    # off costs a read nothing: no note is kept, no row is built
    assert written == [] and noted == [None]


@pytest.mark.parametrize(
    "live",
    [
        [],  # no heartbeat read: unknown counts as no
        [{"schema_version": store.MIGRATION_V2 - 1}],
        [{"schema_version": store.MIGRATION_V2}, {"schema_version": store.MIGRATION_V2 - 1}],
        [{"schema_version": None}],
    ],
)
def test_no_receipt_while_a_live_replica_cannot_erase_it(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]], live: list[Any]
) -> None:
    monkeypatch.setattr(instances, "live_rows", lambda: live)
    assert not instances.every_live_replica_at(store.MIGRATION_V2)
    _run(_op(_note_k))
    # the answer had a row to write: it is counted, and nothing is built or queued
    assert written == [] and (rr._unrecorded, rr.RECEIPTS.queued) == (1, [])


def _said(caplog: pytest.LogCaptureFixture, what: str) -> list[str]:
    return [line for r in caplog.records if what in (line := r.getMessage())]


def test_a_closed_replica_gate_is_counted_and_logged_at_most_once_a_minute(
    monkeypatch: pytest.MonkeyPatch,
    written: list[list[dict[str, Any]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Only the log reports a closed gate. Its line names what closed it and carries how
    many answers were not recorded since the process started, and it is written again
    when the gate is found closed a minute later, however long ago the process first
    logged it."""
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(read_batch.time, "monotonic", clock.monotonic)
    live: list[dict[str, Any]] = []
    monkeypatch.setattr(instances, "live_rows", lambda: live)
    not_written = "read receipts not written"
    with caplog.at_level("WARNING", logger=rr.__name__):
        _run(_op(_note_k))  # the process read no replica list
        clock.advance(59)
        _run(_op(_note_k))  # inside the minute: counted, not logged
        _run(_op(lambda: None))  # an answer with nothing to record is no loss
        assert len(_said(caplog, not_written)) == 1
        live.append({"schema_version": store.MIGRATION_V2})  # the gate opens
        clock.advance(1)
        _run(_op(_note_k))
        assert len(_said(caplog, not_written)) == 1 and len(written) == 1
        # an older replica joins, a minute after the line: closed for the other cause
        live.append({"schema_version": store.MIGRATION_V2 - 1})
        _run(_op(_note_k))
    assert _said(caplog, not_written) == [
        "read receipts not written: no recent read of the replica list "
        "(answers not recorded since the process started: 1)",
        f"read receipts not written: a live replica is older than migration {store.MIGRATION_V2} "
        "(answers not recorded since the process started: 3)",
    ]
    assert rr._unrecorded == 3 and len(written) == 1


def test_receipts_are_written_once_every_live_replica_is_at_the_migration(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    live = [{"schema_version": store.MIGRATION_V2}, {"schema_version": store.MIGRATION_V2 + 3}]
    monkeypatch.setattr(instances, "live_rows", lambda: live)
    _run(_op(_note_k))
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 3, SHA)]


def test_a_request_that_read_a_mirrored_source_writes_nothing(
    written: list[list[dict[str, Any]]],
) -> None:
    async def handler(_input: Any) -> None:
        _note_k()
        assert request_work.mark_mirrored()

    op = rr.records_receipts()(handler)

    async def _go() -> None:
        request_work.begin()
        await op(_INPUT)
        await after_write.drain()

    asyncio.run(_go())
    assert written == []


def test_a_note_made_under_private_work_is_kept_and_routes_the_answer_private(
    written: list[list[dict[str, Any]]], private_written: list[list[dict[str, Any]]]
) -> None:
    """What private work held decides what the answer carries, so its notes are the
    answer's: every row of it goes to the private store, the ordinary row with them."""

    def note() -> None:
        rr.note_memory("n", "public", version=1, sha256=SHA)
        with private_work():
            rr.note_memory("n", "private", version=2, sha256=SHA)
            rr.note_document("n", "doc://private", revision=1)
            rr.note_selected("n", [{"memory_key": "selected", "version": 4}])

    _run(_op(note))
    assert written == []
    assert sorted(_receipts(private_written)) == sorted(
        [
            _receipt(MEMORY, "n", "public", 1),
            _receipt(MEMORY, "n", "private", 2),
            _receipt(DOCUMENT, "n", "doc://private", 1),
            _receipt(MEMORY, "n", "selected", 4),
        ]
    )


@pytest.mark.parametrize("revisions", [(4,), (4, 3)])
def test_a_note_made_outside_private_work_names_a_revision_over_one_made_under_it(
    written: list[list[dict[str, Any]]],
    private_written: list[list[dict[str, Any]]],
    revisions: tuple[int, ...],
) -> None:
    """Private work's notes fill only what no other note names: a render it dropped can
    have noted the address the answer serves at another stored version. Revision 4's
    stored version is the ordinary note's; revision 3, which only private work noted,
    takes that note's."""

    def note() -> None:
        rr.note_document("n", "doc://a", revision=4, doc_version=11)
        with private_work():
            rr.note_document("n", "doc://a", revision=4, doc_version=10)
            rr.note_document("n", "doc://a", revision=3, doc_version=9)

    answer = [Item(DOCUMENT, "n", "doc://a", revision) for revision in revisions]
    _run(_op(note, items_of=lambda _i, _o: answer))
    assert written == []
    assert _receipts(private_written) == [
        _receipt(DOCUMENT, "n", "doc://a", revision, doc_version={4: 11, 3: 9}[revision])
        for revision in revisions
    ]


def test_a_note_under_private_work_outside_a_receipted_op_is_kept_nowhere(
    written: list[list[dict[str, Any]]], private_written: list[list[dict[str, Any]]]
) -> None:
    with private_work():
        _note_k()
    _run(_op(lambda: None))
    assert written == private_written == []


def test_an_answer_made_under_private_work_goes_to_the_private_store(
    written: list[list[dict[str, Any]]], private_written: list[list[dict[str, Any]]]
) -> None:
    """A hit carries its own version, so the answer has its rows, without a hash."""
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput

    async def handler(_input: Any) -> Any:
        return MemorySearchOutput(results=[_hit("k", version=7)], embedding_model="e")

    op = rr.records_receipts(rr.search_items)(handler)

    async def _go() -> None:
        with private_work():
            await op(MemorySearchInput(org="o", namespace="n", query="q"))
        await after_write.drain()

    asyncio.run(_go())
    assert written == []
    assert _receipts(private_written) == [_receipt(MEMORY, "n", "k", 7)]


def test_an_answer_with_an_item_of_a_mirror_or_a_code_store_goes_whole_to_the_private_store(
    written: list[list[dict[str, Any]]], private_written: list[list[dict[str, Any]]]
) -> None:
    """The ordinary table refuses a reserved name with every row of its insert, and one
    answer's rows are never split between the stores."""

    def note() -> None:
        rr.note_memory(MIRROR, "k", version=1, sha256=SHA)
        rr.note_document(MIRROR, "doc://a", revision=1)
        rr.note_memory(STORE, "k", version=1, sha256=SHA)
        _note_k()

    _run(_op(note))
    assert written == []
    assert sorted(_receipts(private_written)) == sorted(
        [
            _receipt(MEMORY, MIRROR, "k", 1),
            _receipt(DOCUMENT, MIRROR, "doc://a", 1),
            _receipt(MEMORY, STORE, "k", 1),
            _receipt(MEMORY, "n", "k", 3),
        ]
    )


def test_an_answer_of_a_request_that_read_a_mirror_goes_to_the_private_store(
    written: list[list[dict[str, Any]]], private_written: list[list[dict[str, Any]]]
) -> None:
    from server.core import request_work

    def note() -> None:
        _note_k()
        assert request_work.mark_mirrored()

    async def _go() -> None:
        with request_work.bind(request_work.begin()):
            await _op(note)(_INPUT)
        await after_write.drain()

    asyncio.run(_go())
    assert written == []
    assert _receipts(private_written) == [_receipt(MEMORY, "n", "k", 3)]


def test_an_unmapped_person_a_trusted_caller_named_is_the_rows_person(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import unmapped_person

    monkeypatch.setattr(unmapped_person, "person", lambda: "unmapped:U0ACME42")
    _run(_op(_note_k))
    [[row]] = written
    assert row["person"] == "unmapped:U0ACME42"


# ------------------------------------------------ a receipt never fails the read


def test_a_failing_handler_raises_as_before_and_writes_nothing(
    written: list[list[dict[str, Any]]],
) -> None:
    async def handler(_input: Any) -> None:
        _note_k()
        raise ValueError("no such row")

    op = rr.records_receipts()(handler)

    async def _go() -> None:
        with pytest.raises(ValueError, match="no such row"):
            await op(_INPUT)
        assert rr._notes.get() is None  # the next op of this context starts clean
        await after_write.drain()

    asyncio.run(_go())
    assert written == []


def test_a_cancelled_handler_writes_nothing(written: list[list[dict[str, Any]]]) -> None:
    started = asyncio.Event()

    async def handler(_input: Any) -> None:
        _note_k()
        started.set()
        await asyncio.Event().wait()  # the caller goes away while the op waits

    op = rr.records_receipts()(handler)

    async def _go() -> None:
        task = asyncio.ensure_future(op(_INPUT))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await after_write.drain()

    asyncio.run(_go())
    assert written == [] and rr.RECEIPTS.queued == []


def test_a_failing_item_read_never_fails_the_answer(written: list[list[dict[str, Any]]]) -> None:
    def broken(_input: Any, _out: Any) -> list[Item]:
        raise RuntimeError("boom")

    out = object()
    assert _run(_op(_note_k, out, broken)) is out
    assert written == []


def test_a_note_that_cannot_read_its_row_never_fails_the_read(
    written: list[list[dict[str, Any]]],
) -> None:
    def note() -> None:
        rr.note_row(object())  # no namespace, key or version
        rr.note_selected("n", [None])  # type: ignore[list-item]
        _note_k()

    out = object()
    assert _run(_op(note, out)) is out
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 3, SHA)]


def test_a_failing_insert_leaves_the_read_answered(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    async def _down(_rows: list[dict[str, Any]], **_kw: Any) -> None:
        raise RuntimeError("store down")

    monkeypatch.setattr(rr.RECEIPTS, "insert", _down)
    out = object()
    assert _run(_op(_note_k, out)) is out
    # the rows are lost, not sent again: a store that is down gets no backlog
    assert (rr.RECEIPTS.failed, rr.RECEIPTS.queued) == (1, [])
    monkeypatch.setattr(rr.RECEIPTS, "insert", _collect(written))
    _run(_op(_note_k))  # the next answer starts a new sender
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 3, SHA)]


def _collect(batches: list[list[dict[str, Any]]]) -> Any:
    async def _insert(rows: list[dict[str, Any]], **_kw: Any) -> None:
        batches.append(rows)

    return _insert


def test_past_the_queue_bound_an_answers_rows_are_dropped_and_counted(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    monkeypatch.setattr(read_batch, "_MAX_QUEUED_ROWS", 1)

    def two() -> None:
        rr.note_memory("n", "a", version=1, sha256=SHA)
        rr.note_memory("n", "b", version=2, sha256=SHA)

    out = object()
    assert _run(_op(two, out)) is out
    assert written == [] and rr.RECEIPTS.dropped == 2
    _run(_op(_note_k))  # an answer that fits is written
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 3, SHA)]


def test_one_sender_carries_the_rows_that_queue_during_its_insert(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    """Receipts hold one connection: the reads answered while an insert is out go in
    the next one."""
    release = asyncio.Event()
    out_at_once: list[int] = []
    sent: list[int] = []

    async def _slow(rows: list[dict[str, Any]], **_kw: Any) -> None:
        out_at_once.append(1)
        assert len(out_at_once) == 1
        await release.wait()
        sent.append(len(rows))
        out_at_once.pop()

    monkeypatch.setattr(rr.RECEIPTS, "insert", _slow)
    op = _op(_note_k)

    async def _go() -> None:
        await op(_INPUT)
        await _sender_turns()  # the sender takes the first answer's row to the store
        for _ in range(5):
            await op(_INPUT)
        release.set()
        await after_write.drain()

    asyncio.run(_go())
    assert sent == [1, 5]


async def _sender_turns() -> None:
    """Let the sender wait out its interval (none in these tests) and start its insert."""
    for _ in range(2):
        await asyncio.sleep(0)


def test_the_answers_of_one_interval_share_an_insert(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    """An insert costs the same whatever it carries, so the sender waits an interval
    before each: reads that arrive one after another do not each pay for one."""
    monkeypatch.setattr(read_batch, "_SEND_INTERVAL_S", 0.5)
    op = _op(_note_k)

    async def _go() -> None:
        for _ in range(4):
            await op(_INPUT)
            await asyncio.sleep(0.1)
        await after_write.drain()

    # The loop runs on a manual clock, which moves only while every task waits: four
    # answers a tenth of a second apart are inside one interval however slow the host.
    with asyncio.Runner() as runner, idle_time(runner.get_loop(), ManualClock()):
        runner.run(_go())
    assert [len(rows) for rows in written] == [4]


def test_an_answer_after_the_interval_goes_in_the_next_insert(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    monkeypatch.setattr(read_batch, "_SEND_INTERVAL_S", 0.5)
    op = _op(_note_k)

    async def _go() -> None:
        for _ in range(3):
            await op(_INPUT)
            await asyncio.sleep(0.2)  # the third answer queues at 0.4, the sender sends at 0.5
        await op(_INPUT)  # at 0.6: the sender is done, so this one starts another
        await after_write.drain()

    with asyncio.Runner() as runner, idle_time(runner.get_loop(), ManualClock()):
        runner.run(_go())
    assert [len(rows) for rows in written] == [3, 1]


def test_a_sender_left_on_a_closed_loop_is_replaced(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    """A loop that closes with the sender mid-insert leaves a task that is never done:
    the next answer starts a sender on its own loop, which sends what had queued too."""

    async def _hang(_rows: list[dict[str, Any]], **_kw: Any) -> None:
        await asyncio.Event().wait()

    # The first sender is never done, so the process's registry of deferred tasks would
    # keep it and every later drain would report work on another loop.
    monkeypatch.setattr(background, "_registered_tasks", set())
    monkeypatch.setattr(rr.RECEIPTS, "insert", _hang)
    op = _op(_note_k)

    async def _first() -> None:
        await op(_INPUT)
        await _sender_turns()  # the sender takes the row to a store that never answers
        await op(_INPUT)  # queued behind it

    loop = asyncio.new_event_loop()
    loop.run_until_complete(_first())
    loop.close()
    assert read_batch._sender is not None and not read_batch._sender.done()
    # asyncio logs a pending task when it is collected, which would be inside a later test.
    read_batch._sender._log_destroy_pending = False
    monkeypatch.setattr(rr.RECEIPTS, "insert", _collect(written))
    _run(op)
    # the row the first sender took is lost with it; the queued one and the new one land
    assert [len(rows) for rows in written] == [2]


def test_the_sender_carries_nothing_of_the_request_that_started_it(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]]
) -> None:
    from server.core.ch import current_query_tag
    from server.core.logging_config import request_id_var

    seen: list[tuple[str | None, str]] = []

    async def _insert(_rows: list[dict[str, Any]], **_kw: Any) -> None:
        seen.append((request_id_var.get(), current_query_tag()))

    monkeypatch.setattr(rr.RECEIPTS, "insert", _insert)

    async def _go() -> None:
        request_id_var.set("req-1")
        await _op(_note_k)(_INPUT)
        await after_write.drain()

    asyncio.run(_go())
    assert seen == [(None, read_batch.SEND_QUERY_TAG)]


def test_each_kind_of_loss_is_logged_at_most_once_a_minute_with_its_total(
    monkeypatch: pytest.MonkeyPatch,
    written: list[list[dict[str, Any]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Only the log reports a loss. An incident is logged when it starts, whatever the
    process lost before it, and a long one does not fill the log. Each line carries the
    total since the process started, so two lines subtract to the loss between them."""
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(read_batch.time, "monotonic", clock.monotonic)

    async def _down(_rows: list[dict[str, Any]], **_kw: Any) -> None:
        raise RuntimeError("store down")

    def two() -> None:
        rr.note_memory("n", "a", version=1, sha256=SHA)
        rr.note_memory("n", "b", version=2, sha256=SHA)

    monkeypatch.setattr(rr.RECEIPTS, "insert", _down)
    monkeypatch.setattr(read_batch, "_MAX_QUEUED_ROWS", 1)
    fits, too_many = _op(_note_k), _op(two)

    def lose() -> None:
        _run(fits)  # its insert fails
        _run(too_many)  # its rows are past the queue bound

    with caplog.at_level("WARNING", logger=read_batch.__name__):
        lose()  # each kind is logged
        clock.advance(59)
        lose()  # inside the minute: counted, not logged
        clock.advance(1)
        lose()  # a minute after the first line: logged again, with the total
    assert _said(caplog, "insert failed") == [
        "loom.read_receipts insert failed (non-fatal; inserts failed since the process "
        "started: 1, rows lost now: 1): store down",
        "loom.read_receipts insert failed (non-fatal; inserts failed since the process "
        "started: 3, rows lost now: 1): store down",
    ]
    assert _said(caplog, "queue bound") == [
        "loom.read_receipts rows dropped past the queue bound (rows dropped since the process "
        "started: 2)",
        "loom.read_receipts rows dropped past the queue bound (rows dropped since the process "
        "started: 6)",
    ]
    assert written == []


def test_a_minute_of_lost_receipts_is_one_line_with_a_count(
    monkeypatch: pytest.MonkeyPatch,
    written: list[list[dict[str, Any]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An answer whose rows cannot be built is one more kind of loss: counted each time,
    logged at most once a minute for every handler together, with the total since the
    process started and the handler of the answer the line is written for."""
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(read_batch.time, "monotonic", clock.monotonic)

    def broken(_input: Any, _out: Any) -> list[Item]:
        raise RuntimeError("boom")

    async def search(_input: Any) -> None:
        _note_k()

    async def get(_input: Any) -> None:
        _note_k()

    lost_search = rr.records_receipts(broken)(search)
    lost_get = rr.records_receipts(broken)(get)
    with caplog.at_level("WARNING", logger=rr.__name__):
        _run(lost_search)  # the first loss is logged
        for _ in range(58):
            clock.advance(1)
            _run(lost_get)  # inside the minute, from another handler: counted, not logged
        assert len(_said(caplog, "not recorded")) == 1
        clock.advance(2)
        _run(lost_get)  # a minute after the first line: logged again, with the total
    assert _said(caplog, "not recorded") == [
        "read receipts of search not recorded (non-fatal; answers lost this way since the "
        "process started: 1): boom",
        "read receipts of get not recorded (non-fatal; answers lost this way since the "
        "process started: 60): boom",
    ]
    assert rr._raised == 60 and written == []
    rr._reset_for_tests()
    assert rr._raised == 0


def test_receipt_inserts_failing_for_a_minute_log_once_and_serve_every_read(
    monkeypatch: pytest.MonkeyPatch,
    written: list[list[dict[str, Any]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A store that refuses every receipt insert for a minute costs no read its answer
    and one line of the log: each read answers, each failed insert is counted, and the
    next line waits out the minute."""
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(read_batch.time, "monotonic", clock.monotonic)

    async def _down(_rows: list[dict[str, Any]], **_kw: Any) -> None:
        raise RuntimeError("store down")

    monkeypatch.setattr(rr.RECEIPTS, "insert", _down)
    out = object()
    op = _op(_note_k, out)
    with caplog.at_level("WARNING", logger=read_batch.__name__):
        for _ in range(60):  # a read a second, each with its own failed insert
            assert _run(op) is out
            clock.advance(0.99)
        assert len(_said(caplog, "insert failed")) == 1
        clock.advance(1)
        assert _run(op) is out
    assert _said(caplog, "insert failed") == [
        "loom.read_receipts insert failed (non-fatal; inserts failed since the process "
        "started: 1, rows lost now: 1): store down",
        "loom.read_receipts insert failed (non-fatal; inserts failed since the process "
        "started: 61, rows lost now: 1): store down",
    ]
    assert (rr.RECEIPTS.failed, rr._raised, rr.RECEIPTS.queued) == (61, 0, []) and written == []


# ------------------------------------------------------------------------- the hash


@pytest.mark.parametrize(
    ("note", "sha256"),
    [
        ({"sha256": SHA}, SHA),
        ({"sha256": SHA, "high": True}, ""),  # a short secret's hash names it
        ({"sha256": SHA, "redacted": True}, ""),  # the stored hash is the removed text's
        ({"sha256": ""}, ""),
        ({"sha256": "A" * 64}, ""),  # not a stored content hash
        ({"sha256": "abc"}, ""),
    ],
)
def test_the_hash_is_recorded_only_when_it_names_content_safely(
    written: list[list[dict[str, Any]]], note: dict[str, Any], sha256: str
) -> None:
    _run(_op(lambda: rr.note_memory("n", "k", version=3, **note)))
    # the version is recorded either way
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 3, sha256)]


def _row(**fields: Any) -> SimpleNamespace:
    row = {
        "namespace": "n",
        "memory_key": "k",
        "version": 4,
        "content_sha256": SHA,
        "value": {"a": None},
        "value_truncated": False,
        "sensitivity": "normal",
        "redacted_at": None,
    }
    return SimpleNamespace(**{**row, **fields})


def test_a_row_is_noted_with_its_stored_hash(written: list[list[dict[str, Any]]]) -> None:
    from server.memory.domain.redaction_lineage import is_content_hash
    from server.memory.domain.trust import row_content_sha256

    unset = _row(memory_key="unset", content_sha256="")

    def note() -> None:
        rr.note_row(_row())
        rr.note_row(unset)  # hashed from the value, as an attestation would
        rr.note_row(_row(memory_key="cut", content_sha256="", value_truncated=True))
        rr.note_row(_row(memory_key="secret", sensitivity="high"))
        rr.note_row(_row(memory_key="redacted", redacted_at=object()))

    _run(_op(note))
    from_value = row_content_sha256(unset)
    assert is_content_hash(from_value) and from_value != SHA
    assert _receipts(written) == [
        _receipt(MEMORY, "n", "k", 4, SHA),
        _receipt(MEMORY, "n", "unset", 4, from_value),
        _receipt(MEMORY, "n", "cut", 4),
        _receipt(MEMORY, "n", "secret", 4),
        _receipt(MEMORY, "n", "redacted", 4),
    ]


def test_a_row_with_a_stored_hash_is_not_encoded_to_note_it() -> None:
    """A note runs on the read's path: only a row whose stored hash is unset has its
    value encoded, to hash it."""
    from server.memory.domain.trust import row_content_sha256, sha256_value_json

    class Value:
        encoded = 0

        def __str__(self) -> str:
            Value.encoded += 1
            return "v"

    assert row_content_sha256(_row(value=Value())) == SHA
    assert Value.encoded == 0
    assert row_content_sha256(_row(value=Value(), content_sha256="")) == sha256_value_json('"v"')
    assert Value.encoded == 1


def test_selected_rows_are_noted_as_the_statement_read_them(
    written: list[list[dict[str, Any]]],
) -> None:
    rows = [
        {"memory_key": "a", "version": 2, "content_sha256": SHA.encode()},
        {"memory_key": "b", "version": 3, "content_sha256": SHA, "redacted_at": object()},
        {"memory_key": "c", "version": 5, "namespace": "m"},  # no hash selected
        {"memory_key": "d", "version": 6, "content_sha256": SHA, "sensitivity": "high"},
        {"memory_key": "", "version": 1},
    ]
    _run(_op(lambda: rr.note_selected("n", rows)))
    assert _receipts(written) == [
        _receipt(MEMORY, "n", "a", 2, SHA),
        _receipt(MEMORY, "n", "b", 3),
        _receipt(MEMORY, "m", "c", 5),
        _receipt(MEMORY, "n", "d", 6),
    ]


# -------------------------------------------------- what each op's answer carried


def _hit(key: str, **fields: Any) -> Any:
    from server.memory.api.models_search import _MemorySearchHit

    row_version = fields.pop("row_version", 0)
    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt="x",
        distance=0.1,
        similarity=0.9,
        **fields,
    )
    hit._row_version = row_version
    return hit


def _document_hit(**fields: Any) -> Any:
    from server.knowledge.api.models_knowledge import _SearchHit

    hit = {
        "source_uri": "doc://a",
        "chunk_idx": 2,
        "content": "c",
        "tags": [],
        "distance": 0.1,
        "similarity": 0.9,
        "revision": 3,
    }
    return _SearchHit(**{**hit, **fields})


def test_a_search_receipts_the_rows_and_passages_its_answer_returns(
    written: list[list[dict[str, Any]]],
) -> None:
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput

    hits = [
        _hit("fact", version=7),
        # a tier row: the wire's version is 0, the stored one is private
        _hit("tier", row_version=4, source="anchor"),
        _hit("chunk:s1:3", parent_memory_key="long", source="chunk"),
        _hit("both", version=2),
        _hit("chunk:s1:4", parent_memory_key="both", source="chunk"),
        _hit("summary", version=1, source="summary"),  # no stored memory row
        _hit("far", version=5, namespace="m"),
        # a whole body read after the search: the answer carries that row's text
        _hit("body", version=8, row_version=9),
    ]

    def note() -> None:
        rr.note_memory("n", "fact", version=7, sha256=SHA)  # the fact leg read its hash
        rr.note_memory("n", "trimmed", version=6, sha256=SHA)  # a candidate that did not rank
        rr.note_memory("n", "body", version=8, sha256=SHA)  # the search document
        rr.note_memory("n", "body", version=9, sha256=OTHER_SHA)  # the row the body came from

    out = MemorySearchOutput(results=hits, embedding_model="e")
    _run(_op(note, out, rr.search_items), MemorySearchInput(org="o", namespace="n", query="q"))
    assert _receipts(written) == [
        _receipt(MEMORY, "n", "fact", 7, SHA),
        _receipt(MEMORY, "n", "tier", 4),
        _receipt(MEMORY, "n", "long", 0),  # a passage: the read held no row version
        _receipt(MEMORY, "n", "both", 2),  # the row, not its passage beside it
        _receipt(MEMORY, "m", "far", 5),
        _receipt(MEMORY, "n", "body", 9, OTHER_SHA),
    ]


def test_a_governed_definition_is_receipted_at_the_shared_copy_it_served(
    written: list[list[dict[str, Any]]],
) -> None:
    from server.memory.api.models_loom_search import SearchInput, SearchOutput
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput

    key = "definition/arr"

    def note() -> None:
        rr.note_memory("n", key, version=12, sha256=SHA)  # the term leg: the shared copy
        rr.note_memory("n", key, version=30, sha256=OTHER_SHA)  # the fact leg: its source row

    out = MemorySearchOutput(
        results=[_hit(key, governed=True, row_version=12)], embedding_model="e"
    )
    ident = {"org": "o", "namespace": "n"}
    _run(_op(note, out, rr.search_items), MemorySearchInput(**ident, query="q"))
    # the source row was edited after the promotion: the answer carried the copy's text
    assert _receipts(written) == [_receipt(MEMORY, "n", key, 12, SHA)]
    # search.query serves the hit dumped, without its stored version, and keeps the model
    wire = SearchOutput.model_validate(
        {"memory": out.model_dump(mode="json"), "coverage": SEARCHED}
    )
    wire._memory_hits = out.results
    _run(_op(note, wire, rr.search_query_items), SearchInput(**ident, query="q"))
    assert _receipts(written)[1:] == [_receipt(MEMORY, "n", key, 12, SHA)]


def test_search_query_receipts_the_row_a_whole_body_came_from(
    written: list[list[dict[str, Any]]],
) -> None:
    """The dumped hit carries the search document's version. The receipt is built from
    the search's model, which holds the row the body was read from."""
    from server.memory.api.models_loom_search import SearchInput, SearchOutput
    from server.memory.api.models_search import MemorySearchOutput

    def note() -> None:
        rr.note_memory("n", "body", version=8, sha256=SHA)  # the search document
        rr.note_memory("n", "body", version=9, sha256=OTHER_SHA)  # the row the body came from

    hits = [_hit("body", version=8, row_version=9)]
    dumped = MemorySearchOutput(results=hits, embedding_model="e").model_dump(mode="json")
    assert dumped["results"][0]["version"] == 8 and "_row_version" not in dumped["results"][0]
    out = SearchOutput.model_validate({"memory": dumped, "coverage": SEARCHED})
    out._memory_hits = hits
    _run(_op(note, out, rr.search_query_items), SearchInput(org="o", namespace="n", query="q"))
    assert _receipts(written) == [_receipt(MEMORY, "n", "body", 9, OTHER_SHA)]
    assert "_memory_hits" not in out.model_dump()


def test_a_cited_keys_version_is_the_one_its_receipt_records() -> None:
    """`memory.ask` answers, for each cited key, the version its receipt holds: a client
    that reports it names a revision the run's record lists."""
    hits = [
        # a row written again with the same content: the hit prints the search
        # document's version, the receipt records the stored row's
        _hit("body", version=8, row_version=9),
        _hit("fact", version=7),
        _hit("chunk:s1:3", parent_memory_key="long", source="chunk"),
        _hit("far", version=5, namespace="m"),
        _hit("summary", version=1, source="summary"),
        # a passage first, then the row itself: the row's version is the key's
        _hit("chunk:s1:4", parent_memory_key="both", source="chunk"),
        _hit("both", version=2),
    ]
    keys = ["fact", "body", "long", "far", "summary", "both", "not-a-hit"]

    versions = rr.cited_versions(keys, hits, "n")

    assert versions == ["7", "9", "0", "0", "0", "2", "0"]
    assert len(versions) == len(keys)
    # Each version is the one `hit_item` gives the receipt of the same hit.
    recorded = {
        item.key: item.version
        for hit in hits
        if (item := rr.hit_item(hit, "n")) is not None and item.namespace == "n" and item.version
    }
    assert recorded == {"body": 9, "fact": 7, "both": 2}
    assert [int(v) for v in versions] == [recorded.get(key, 0) for key in keys]
    assert rr.cited_versions([], hits, "n") == []
    # A wire hit has lost the private version: the function reads the search's models.
    assert rr.cited_versions(["body"], [hits[0].model_dump()], "n") == ["8"]


def _serve_whole_bodies(
    monkeypatch: pytest.MonkeyPatch,
    hits: list[Any],
    leg_notes: dict[str, tuple[int, str]],
    *,
    rows: dict[str, Any] | None = None,
    copies: dict[str, tuple[str, int]] | None = None,
) -> None:
    """Answer a search that serves whole bodies with `hits`. Its legs noted `leg_notes`
    (key: version, hash); the body read of loom.memory returns `rows` and the one of
    loom.shared returns `copies`, each by key."""
    import server.memory.store as memory_repo
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
    from server.memory.app.search import payload
    from server.memory.store import shared as shared_repo

    async def read_rows(identity: Any, keys: list[str], **_kw: Any) -> list[Any]:
        return [row for key, row in (rows or {}).items() if key in keys]

    async def read_copies(org: str, namespace: str, keys: list[str]) -> dict[str, tuple[str, int]]:
        return {key: copy for key, copy in (copies or {}).items() if key in keys}

    monkeypatch.setattr(memory_repo, "get_many_by_keys", read_rows)
    monkeypatch.setattr(shared_repo, "shared_values", read_copies)

    async def handler(input: MemorySearchInput) -> MemorySearchOutput:
        for key, (version, sha256) in leg_notes.items():
            rr.note_memory("n", key, version=version, sha256=sha256)
        await payload._expand_unit_bodies(hits, input)
        return MemorySearchOutput(results=hits, embedding_model="e")

    input = MemorySearchInput(org="o", namespace="n", query="q", bodies="unit")
    _run(rr.records_receipts(rr.search_items)(handler), input)


def _own(key: str, **fields: Any) -> Any:
    """A hit whose leg read its row's identity: a row of loom.memory an agent wrote."""
    hit = _hit(key, **fields)
    hit._row_identity = ("a", "-", "-")
    return hit


def _shared(key: str, **fields: Any) -> Any:
    """A hit of a promoted row: its body is its copy in loom.shared."""
    hit = _hit(key, **fields)
    hit._row_identity = ("_shared", "-", "-")
    return hit


def test_a_whole_body_is_receipted_at_the_row_or_the_shared_copy_it_was_read_from(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A search that serves whole bodies reads each after its legs: a row of loom.memory
    under the hit's identity, a shared row from its copy in loom.shared. The receipt names
    the revision that read returned; a hit the budget cut keeps its leg's."""
    from server.memory.domain.trust import live_sha256

    copy, long_copy = '"the promoted text"', '"' + "s" * 40_000 + '"'
    own, shared, cut = _own("own", version=8), _shared("shared"), _shared("cut", version=5)
    _serve_whole_bodies(
        monkeypatch,
        [own, shared, cut],
        {"own": (8, OTHER_SHA), "cut": (5, OTHER_SHA)},  # the legs: each search document
        rows={"own": _row(memory_key="own", value="the row's text", version=9)},
        copies={"shared": (copy, 4), "cut": (long_copy, 6)},
    )
    assert (own.content_excerpt, shared.content_excerpt) == ("the row's text", "the promoted text")
    assert cut.body_truncated is True
    assert _receipts(written) == [
        _receipt(MEMORY, "n", "own", 9, SHA),
        _receipt(MEMORY, "n", "shared", 4, live_sha256(None, copy)),
        _receipt(MEMORY, "n", "cut", 5, OTHER_SHA),
    ]


def test_a_hit_no_body_read_served_keeps_the_revision_its_leg_noted(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The body step changes a receipt only where it serves a body it read: a governed
    hit carries the copy the term leg read, a row the body read did not return keeps its
    clip, and a shared copy whose text reads as high is not served."""
    governed = _hit("definition/arr", governed=True, version=9, row_version=12)
    gone, secret = _own("gone", version=5), _shared("secret", version=3)
    _serve_whole_bodies(
        monkeypatch,
        [governed, gone, secret],
        {"definition/arr": (12, SHA), "gone": (5, SHA), "secret": (3, SHA)},
        copies={"secret": (json.dumps({"password": "hunter2xyz"}), 4)},
    )
    assert (governed.content_excerpt, gone.content_excerpt, secret.content_excerpt) == ("x",) * 3
    assert _receipts(written) == [
        _receipt(MEMORY, "n", "definition/arr", 12, SHA),  # not its search document's 9
        _receipt(MEMORY, "n", "gone", 5, SHA),
        _receipt(MEMORY, "n", "secret", 3, SHA),  # not the copy's version 4
    ]


def test_a_row_redacted_before_its_body_read_is_receipted_without_the_hash_its_leg_noted(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction between a search's legs and its body read keeps the row's version. The
    leg noted the removed text's hash; the answer carries the redacted row."""
    hit = _own("own", version=8)
    redacted = _row(memory_key="own", value="[redacted]", version=8, redacted_at=_REDACTED_AT)
    _serve_whole_bodies(monkeypatch, [hit], {"own": (8, SHA)}, rows={"own": redacted})
    assert hit.content_excerpt == "[redacted]"
    assert _receipts(written) == [_receipt(MEMORY, "n", "own", 8)]


class _Evidence:
    """Answers the two reads of a source passage: a fact's links, then the passages."""

    def __init__(self, links: dict[str, str], passages: dict[str, str]) -> None:
        self.links, self.passages = links, passages

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        if "loom.memory_belief_sources" in sql:
            return [
                {"namespace": "n", "memory_key": key, "evidence_id": eid}
                for key, eid in self.links.items()
            ]
        return [{"eid": eid, "body": body} for eid, body in self.passages.items()]


def test_a_hit_served_its_source_passage_is_receipted_as_the_fact_row_it_is(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """`bodies="source"` puts the passage a fact was extracted from in the hit's text.
    The hit is still that fact row: its receipt names the row's revision as the search
    held it, and the passage, which has no revision, gets none."""
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
    from server.memory.app.search import payload

    eid = "11111111-1111-4111-8111-111111111111"
    evidence = _Evidence({"fact": eid}, {eid: "the transcript turn the fact came from"})
    monkeypatch.setattr(payload, "get_client", lambda: evidence)
    hit = _hit("fact", version=7)

    async def handler(input: MemorySearchInput) -> MemorySearchOutput:
        rr.note_memory("n", "fact", version=7, sha256=SHA)  # the fact leg
        assert await payload._expand_source_bodies([hit], input) == (1, 0)
        return MemorySearchOutput(results=[hit], embedding_model="e")

    input = MemorySearchInput(org="o", namespace="n", query="q", bodies="source")
    _run(rr.records_receipts(rr.search_items)(handler), input)
    assert hit.content_excerpt == "the transcript turn the fact came from"
    assert _receipts(written) == [_receipt(MEMORY, "n", "fact", 7, SHA)]


def test_a_later_pages_hit_is_receipted_at_the_version_the_page_kept(
    written: list[list[dict[str, Any]]],
) -> None:
    """A page parked for a later request keeps each hit's version and no hash, and that
    request runs no leg: its receipt names the version and leaves the hash out."""
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
    from server.memory.app import search_pages

    back = search_pages.unparked(search_pages.parked_row(_own("fact", version=7)))
    assert back is not None
    out = MemorySearchOutput(results=[back], embedding_model="e")
    _run(
        _op(lambda: None, out, rr.search_items),
        MemorySearchInput(org="o", namespace="n", query="q"),
    )
    assert _receipts(written) == [_receipt(MEMORY, "n", "fact", 7)]


def test_a_document_search_receipts_each_chunk_at_its_revision(
    written: list[list[dict[str, Any]]],
) -> None:
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput, KnowledgeSearchOutput

    hits = [
        _document_hit(),
        _document_hit(chunk_idx=4),
        _document_hit(source_uri="doc://b", revision=1, namespace="m"),
        _document_hit(source_uri="doc://unnumbered", revision=0),
    ]

    def note() -> None:
        rr.note_document("n", "doc://a", revision=3, doc_version=11)
        rr.note_document("m", "doc://b", revision=1, doc_version=5)
        rr.note_document("n", "doc://unnumbered", revision=0, doc_version=8)
        rr.note_document("n", "doc://trimmed", revision=2, doc_version=6)

    out = KnowledgeSearchOutput(results=hits, embedding_model="e")
    input = KnowledgeSearchInput(org="o", namespace="n", query="q")
    _run(_op(note, out, rr.knowledge_items), input)
    assert _receipts(written) == [
        _receipt(DOCUMENT, "n", "doc://a", 3, "", 11, 2),
        _receipt(DOCUMENT, "n", "doc://a", 3, "", 11, 4),
        _receipt(DOCUMENT, "m", "doc://b", 1, "", 5, 2),
        _receipt(DOCUMENT, "n", "doc://unnumbered", 0, "", 8, 2),
    ]


def test_a_versionless_answer_records_the_hash_of_a_row_read_through_two_tables(
    written: list[list[dict[str, Any]]],
) -> None:
    """A context pack names a row of its memory stack by key. One read noted the row's
    search document, at that document's version, and another the memory row."""
    from server.memory.api.models_context import ContextPackInput, ContextPackOutput

    def note() -> None:
        rr.note_selected("n", [{"memory_key": "k", "version": 8, "content_sha256": SHA}])
        rr.note_row(_row(version=3))

    pack = ContextPackOutput(rendered="", sections={}, section_count=0, token_budget=1)
    pack._served_items = [Item(MEMORY, "n", "k")]
    input = ContextPackInput(org="o", namespace="n", agent="a", query="q")
    _run(_op(note, pack, rr.pack_items), input)
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 0, SHA)]


class _Selected:
    """Answers the columns a statement selects of each stored row, as ClickHouse does."""

    def __init__(self, *stored: dict[str, Any]) -> None:
        self.stored = stored

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        selected = set(re.findall(r"\w+", sql.split("FROM")[0]))
        return [
            {name: value for name, value in row.items() if name in selected} for row in self.stored
        ]


@pytest.mark.parametrize("redacted", [False, True])
@pytest.mark.parametrize("section", ["_stack_pinned", "_stack_recent"])
def test_a_stack_records_the_stored_revision_of_the_rows_it_selects(
    written: list[list[dict[str, Any]]], section: str, redacted: bool
) -> None:
    """A stack's entries carry no revision: the statement that selects a pinned or a
    recalled row notes the revision it read, and no hash of a redacted row."""
    from server.memory.api.models_lifecycle import MemoryStackInput
    from server.memory.app import stack
    from server.memory.app.served_reads import stack_keys

    stored = {"memory_key": "k", "value": "v", "version": 6, "content_sha256": SHA}
    stored["memory_id"] = "00000000-0000-0000-0000-00000000000a"
    stored["redacted_at"] = _REDACTED_AT if redacted else None

    async def handler(input: MemoryStackInput) -> Any:
        fill = stack._StackFill(budget=100)
        await getattr(stack, section)(_Selected(stored), input, fill)
        return SimpleNamespace(entries=fill.entries)

    input = MemoryStackInput(org="o", namespace="n", agent="a")
    _run(rr.records_receipts(rr.memory_rows(stack_keys))(handler), input)
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 6, "" if redacted else SHA)]


@pytest.mark.parametrize("redacted", [False, True])
def test_a_file_lookup_records_the_stored_revision_of_the_rows_it_selects(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch, redacted: bool
) -> None:
    """A lookup's hits carry no revision: the statement that selects the rows of a file
    notes the revision it read, and no hash of a redacted row."""
    from server.memory.api.models_for_file import MemoryForFileInput
    from server.memory.app import for_file
    from server.memory.app.served_reads import printed_rows

    stored = {
        "memory_id": "id-k",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": '"v"',
        "tags": [],
        "confidence": 1.0,
        "pinned": 0,
        "status_text": "active",
        "agent": "a",
        "matched_files": ["src/a.py"],
        "version": 6,
        "content_sha256": SHA,
        "redacted_at": _REDACTED_AT if redacted else None,
    }
    monkeypatch.setattr(for_file, "get_client", lambda: _Selected(stored))
    input = MemoryForFileInput(org="o", namespace="n", path="src/a.py")
    handler = rr.records_receipts(rr.memory_rows(printed_rows))(for_file.handle_memory_for_file)
    _run(handler, input)
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 6, "" if redacted else SHA)]


def test_a_file_row_behind_its_head_leaves_no_receipt(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres memory authority a lookup serves a row only at its head, and
    notes the rows it keeps. A row behind its head has no receipt; a served row's receipt
    names the revision its guidance was built on."""
    from server.memory.api.models_for_file import MemoryForFileInput
    from server.memory.app import for_file
    from server.memory.app.served_reads import printed_rows

    def stored(key: str) -> dict[str, Any]:
        return {
            "memory_id": f"id-{key}",
            "memory_key": key,
            "memory_type": "semantic",
            "value": '"v"',
            "tags": [],
            "confidence": 1.0,
            "pinned": 0,
            "status_text": "active",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "matched_files": ["src/a.py"],
            "version": 6,
            "content_sha256": SHA,
            "redacted_at": None,
        }

    head_versions = {"served": 6, "behind": 7}

    async def heads(keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], dict[str, Any]]:
        return {
            key: {
                "memory_id": f"id-{key[-1]}",
                "version": head_versions[key[-1]],
                "content_sha256": SHA,
                "status": "conflicted",  # the head's, which the stored row does not say
                "sensitivity": "normal",
            }
            for key in keys
        }

    monkeypatch.setattr(for_file.pg, "enabled", lambda: True)
    monkeypatch.setattr(for_file.memory_reads, "guidance_heads", heads)
    monkeypatch.setattr(
        for_file, "get_client", lambda: _Selected(stored("served"), stored("behind"))
    )
    input = MemoryForFileInput(org="o", namespace="n", path="src/a.py")
    handler = rr.records_receipts(rr.memory_rows(printed_rows))(for_file.handle_memory_for_file)
    out = _run(handler, input)
    assert [(h.memory_key, h.use_guidance.lifecycle.status) for h in out.hits] == [
        ("served", "conflicted")
    ]
    assert _receipts(written) == [_receipt(MEMORY, "n", "served", 6, SHA)]


def _fact_hit(key: str, *, version: int) -> Any:
    """A fact hit as its leg leaves it: its writer, and the hash of the body it read."""
    hit = _hit(key, version=version)
    hit._row_identity = ("a", "-", "-")
    hit._row_content_sha256 = SHA
    return hit


def test_a_search_hit_its_head_no_longer_serves_leaves_no_receipt(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A search reads each fact's head before it answers. A hit whose head is deleted, or
    holds another body at the version the hit served, is left out of the answer, so the
    revision its leg noted has no receipt. A served hit's receipt names the search document
    it was read from, with the content hash of the head its guidance was built on: a write
    that copied the row and left its content alone moved the head past the document, and
    the hash still names one revision of the content."""
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
    from server.memory.app.search import guidance

    head_of: dict[str, dict[str, Any]] = {
        "served": {"version": 7, "content_sha256": SHA},
        "copied": {"version": 9, "content_sha256": SHA},
        "deleted": {"version": 8, "content_sha256": SHA, "tombstoned_at": _REDACTED_AT},
        "rewritten": {"version": 7, "content_sha256": OTHER_SHA},
    }

    async def heads(keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], dict[str, Any]]:
        return {
            key: {"status": "active", "source_class": "asserted", "tags": [], "files": []}
            | head_of[key[-1]]
            for key in keys
        }

    monkeypatch.setattr(guidance, "guidance_heads", heads)
    hits = [_fact_hit(key, version=7) for key in head_of]

    async def handler(input: MemorySearchInput) -> MemorySearchOutput:
        for hit in hits:  # the leg that ranked the hit read its document
            rr.note_memory("n", hit.memory_key, version=7, sha256=SHA)
        served = await guidance.attach_search_guidance(input, hits)
        return MemorySearchOutput(results=served, embedding_model="e")

    input = MemorySearchInput(org="o", namespace="n", query="q")
    out = _run(rr.records_receipts(rr.search_items)(handler), input)
    assert _receipts(written) == [
        _receipt(MEMORY, "n", "served", 7, SHA),
        _receipt(MEMORY, "n", "copied", 7, SHA),
    ]
    assert [
        (h.memory_key, h._guidance_head_version, h._guidance_content_sha256, bool(h.use_guidance))
        for h in out.results
    ] == [("served", 7, SHA, True), ("copied", 9, SHA, True)]


def test_a_matched_procedure_records_the_stored_revision_of_its_body(
    written: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A match names its procedure by key: the read of the body it is built from notes
    the revision."""
    import server.memory.store as memory_repo
    from server.memory.api.models_procedure import ProcedureMatchInput
    from server.memory.app import procedure
    from server.memory.app.served_reads import procedure_keys

    async def bodies(identity: Any, keys: list[str], **_kw: Any) -> list[Any]:
        return [_row(memory_key=key, value={"steps": ["a"]}, version=9) for key in keys]

    monkeypatch.setattr(memory_repo, "get_many_by_keys", bodies)

    async def handler(input: ProcedureMatchInput) -> Any:
        rows = await procedure._procedure_rows(input, {"n": ["procedure_p"]})
        matches = [SimpleNamespace(namespace=ns, memory_key=key) for ns, key in rows]
        return SimpleNamespace(matches=matches)

    input = ProcedureMatchInput(org="o", namespace="n", agent="a", situation="s")
    _run(rr.records_receipts(rr.memory_rows(procedure_keys))(handler), input)
    assert _receipts(written) == [_receipt(MEMORY, "n", "procedure_p", 9, SHA)]


def _answers() -> dict[str, tuple[Any, Any, Callable[[], None], list[tuple[Any, ...]]]]:
    """Per receipted op: a real input, a real answer that carries memory `k` (and, where
    the op serves documents, a chunk of `doc://a`: a hit of a document search, or a
    passage a packed answer shows), the notes its read makes, and the receipts it must
    write."""
    from server.knowledge.api.models_knowledge import (
        KnowledgeListInput,
        KnowledgeListOutput,
        KnowledgeSearchInput,
        KnowledgeSearchOutput,
    )
    from server.memory.api.models_ask import MemoryAskInput, MemoryAskOutput
    from server.memory.api.models_brief import MemoryBriefInput, MemoryBriefOutput
    from server.memory.api.models_context import ContextPackInput, ContextPackOutput
    from server.memory.api.models_crud import MemoryListInput, MemoryListOutput
    from server.memory.api.models_for_file import MemoryForFileInput, MemoryForFileOutput
    from server.memory.api.models_lifecycle import MemoryStackInput, MemoryStackOutput
    from server.memory.api.models_loom_search import SearchInput, SearchOutput
    from server.memory.api.models_procedure import ProcedureMatchInput, ProcedureMatchOutput
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput

    def note_row() -> None:
        rr.note_memory("n", "k", version=7, sha256=SHA)

    def note_document() -> None:
        rr.note_document("n", "doc://a", revision=3, doc_version=11)

    def note_both() -> None:
        note_row()
        note_document()

    def note_skill() -> None:
        rr.note_skill("n", "deploy-notes", revision=2, sha256=SHA)

    row = [_receipt(MEMORY, "n", "k", 7, SHA)]
    chunk = [_receipt(DOCUMENT, "n", "doc://a", 3, "", 11, 2)]
    document = [_receipt(DOCUMENT, "n", "doc://a", 3, "", 11)]

    ident = {"org": "o", "namespace": "n", "agent": "codex"}
    lookup = SimpleNamespace(**ident)
    search = MemorySearchOutput(results=[_hit("k", version=7)], embedding_model="e")
    documents = KnowledgeSearchOutput(results=[_document_hit()], embedding_model="e")
    passage = Item(DOCUMENT, "n", "doc://a", 3, 2)
    ask = MemoryAskOutput(answer="", results=[_hit("k", version=7)])
    ask._knowledge_passages = [_document_hit()]
    brief = MemoryBriefOutput()
    brief._evidence_hits = [_hit("k", version=7)]
    brief._knowledge_passages = [_document_hit()]
    pack = ContextPackOutput(rendered="", sections={}, section_count=0, token_budget=1)
    pack._served_items = [Item(MEMORY, "n", "k", 7), passage]
    for_file = MemoryForFileOutput(
        path="a.py",
        total=1,
        hits=[],
        printed=[{"namespace": "n", "memory_key": "k", "line": "- k: v"}],
    )
    stack = MemoryStackOutput.model_validate(
        {
            "entries": [
                {"section": "pinned", "memory_key": "k", "tokens": 1},
                {"section": "knowledge", "memory_key": "doc://a", "tokens": 1},
            ],
            "tokens_used": 2,
            "tokens_budget": 10,
            "truncated": False,
            "section_counts": {},
        }
    )
    stack.entries[1]._document = passage
    match = ProcedureMatchOutput.model_validate(
        {
            "matches": [
                {
                    "name": "p",
                    "situation": "s",
                    "steps": [],
                    "similarity": 0.9,
                    "memory_key": "k",
                    "namespace": "n",
                }
            ]
        }
    )
    both = SearchOutput.model_validate(
        {
            "memory": search.model_dump(mode="json"),
            "knowledge": documents.model_dump(mode="json"),
            "coverage": SEARCHED,
        }
    )
    both._memory_hits = search.results
    listed = KnowledgeListOutput.model_validate(
        {
            "rows": [
                {
                    "namespace": "n",
                    "source_uri": "doc://a",
                    "title": "a",
                    "tags": [],
                    "ingested_at": _REDACTED_AT,
                    "chunk_count": 1,
                    "superseded": False,
                }
            ]
        }
    )
    listed.rows[0]._receipt = ReceiptedDocument("n", "doc://a", 3)
    entries = MemoryListOutput.model_validate(
        {
            "entries": [
                {
                    "memory_key": "k",
                    "memory_type": "semantic",
                    "confidence": 1.0,
                    "version": 7,
                    "created_at": _REDACTED_AT,
                }
            ],
            "truncated": False,
        }
    )
    return {
        "memory.search": (MemorySearchInput(**ident, query="q"), search, note_row, row),
        "memory.ask": (MemoryAskInput(**ident, query="q"), ask, note_both, row + chunk),
        "memory.brief": (MemoryBriefInput(**ident, query="q"), brief, note_both, row + chunk),
        "search.query": (SearchInput(**ident, query="q"), both, note_both, row + chunk),
        "memory.get": (lookup, object(), note_row, row),
        "memory.get_by_id": (lookup, object(), note_row, row),
        "memory.bulk_get": (lookup, object(), note_row, row),
        "context.pack": (ContextPackInput(**ident, query="q"), pack, note_both, row + chunk),
        "memory.stack": (MemoryStackInput(**ident), stack, note_both, row + chunk),
        "memory.for_file": (
            MemoryForFileInput(org="o", namespace="n", path="a.py"),
            for_file,
            note_row,
            row,
        ),
        "procedure.match": (ProcedureMatchInput(**ident, situation="s"), match, note_row, row),
        "knowledge.search": (
            KnowledgeSearchInput(org="o", namespace="n", query="q"),
            documents,
            note_document,
            chunk,
        ),
        "knowledge.get": (lookup, SimpleNamespace(_source_copy=None), note_document, document),
        # A list's entry pairs with no note of a recalled row: it is a list read's own kind.
        "knowledge.list": (
            KnowledgeListInput(org="o", namespace="n"),
            listed,
            note_document,
            [_receipt(LIST_ENTRY, "n", "doc://a", 3)],
        ),
        "memory.list": (
            MemoryListInput(**ident),
            entries,
            note_row,
            [_receipt(LIST_ENTRY, "n", "k", 7)],
        ),
        "skill.get": (lookup, object(), note_skill, [_receipt(SKILL, "n", "deploy-notes", 2, SHA)]),
    }


def _receipts_wrapper(handler: Any) -> Any:
    """The `records_receipts` wrapper among a handler's wrappers, or None (a wrapper
    keeps the handler's name, so it is told by the file its code is in)."""
    while handler is not None:
        code = getattr(handler, "__code__", None)
        if code is not None and code.co_filename == rr.__file__:
            return handler
        handler = getattr(handler, "__wrapped__", None)
    return None


def test_exactly_the_recall_and_list_ops_are_receipted() -> None:
    """A read that inspects (memory.keys, an export) and a search an op runs for its own
    use carry no wrapper; neither does a write."""
    from server.operations.registry import OPERATIONS_BY_NAME

    receipted = {
        name for name, op in OPERATIONS_BY_NAME.items() if _receipts_wrapper(op.handler) is not None
    }
    assert receipted == RECEIPTED == set(_answers())


def test_an_mcp_sessions_run_labels_every_receipted_op() -> None:
    """Over MCP the session's run is bound for an op whose input has `run_id`, and by
    name for a receipted op whose input has none. A receipt is filed under the label of
    its request and cannot take one later, so no receipted op is left without it: the
    design page names the ops labelled by name. A receipted op is labelled, never
    stamped: a `run_id` the transport added would narrow the read to that run's rows."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.mcp_runs import _LABELLED_READS, stamps_run, takes_run

    ops = OPERATIONS_BY_NAME
    assert {name for name in RECEIPTED if not takes_run(ops[name])} == set()
    assert {name for name in RECEIPTED if stamps_run(ops[name])} == set()
    without_field = {n for n in RECEIPTED if "run_id" not in ops[n].input_model.model_fields}
    assert (
        without_field
        == _LABELLED_READS
        == {
            "search.query",
            "knowledge.search",
            "knowledge.get",
            "knowledge.list",
            "memory.get_by_id",
            "memory.for_file",
            "procedure.match",
            "skill.get",
        }
    )
    # An op labelled by name has no `run_id` for the transport to add, so it is a read:
    # a write would be refused for an argument its input does not declare.
    assert {name for name in _LABELLED_READS if not ops[name].read_only} == set()


def _serve(monkeypatch: pytest.MonkeyPatch, name: str) -> list[tuple[Any, ...]]:
    """Run the registered op `name` with its read stood in by its answer of `_answers`,
    check that the op returns that answer, and return the receipts it must write."""
    from server.memory.store import served
    from server.operations.registry import OPERATIONS_BY_NAME

    input, answer, note, expected = _answers()[name]

    async def _no_served_rows(*_a: Any, **_kw: Any) -> int:
        return 0

    async def _read(_input: Any) -> Any:
        note()
        # a row the answer does not carry: a candidate that did not rank
        lookups = {
            "memory.get",
            "memory.get_by_id",
            "memory.bulk_get",
            "knowledge.get",
            "skill.get",
        }
        if name not in lookups:
            rr.note_memory("n", "not_served", version=2, sha256=OTHER_SHA)
        return answer

    monkeypatch.setattr(served, "record_served", _no_served_rows)
    handler = OPERATIONS_BY_NAME[name].handler
    monkeypatch.setattr(_receipts_wrapper(handler), "__wrapped__", _read)
    assert _run(handler, input) is answer
    return expected


@pytest.mark.parametrize("name", sorted(RECEIPTED))
def test_each_receipted_op_writes_what_its_answer_carried(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]], name: str
) -> None:
    """Through the registered op's own handler, its read stood in: the op pairs the
    answer's real wire model with the notes and writes the revision the read held. A
    renamed field would make an extractor find nothing, with every stand-in test green."""
    expected = _serve(monkeypatch, name)
    assert _receipts(written) == expected


# The packed answers: each shows document passages beside its memory rows.
_PACKED = ["context.pack", "memory.stack", "memory.ask", "memory.brief"]


@pytest.mark.parametrize("name", _PACKED[:2])
def test_no_passage_receipt_while_a_replica_cannot_erase_receipts(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]], name: str
) -> None:
    """A live replica without the table's erasure step closes the write for a passage
    as for a memory row: the answer is served, counted once, and nothing is queued."""
    monkeypatch.setattr(
        instances, "live_rows", lambda: [{"schema_version": store.MIGRATION_V2 - 1}]
    )
    _serve(monkeypatch, name)
    assert written == [] and (rr._unrecorded, rr.RECEIPTS.queued) == (1, [])


def _insert_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _down(_rows: list[dict[str, Any]], **_kw: Any) -> None:
        raise RuntimeError("store down")

    monkeypatch.setattr(rr.RECEIPTS, "insert", _down)


@pytest.mark.parametrize("name", _PACKED[:2])
def test_a_failed_receipt_insert_does_not_fail_the_pack(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]], name: str
) -> None:
    """The store raises on the insert that carries the answer's memory and passage
    rows: the pack and the stack are answered, and the loss is counted."""
    _insert_fails(monkeypatch)
    _serve(monkeypatch, name)
    assert written == [] and (rr.RECEIPTS.failed, rr.RECEIPTS.queued) == (1, [])


@pytest.mark.parametrize("name", _PACKED[2:])
def test_a_failed_receipt_insert_does_not_fail_the_ask(
    monkeypatch: pytest.MonkeyPatch, written: list[list[dict[str, Any]]], name: str
) -> None:
    _insert_fails(monkeypatch)
    _serve(monkeypatch, name)
    assert written == [] and (rr.RECEIPTS.failed, rr.RECEIPTS.queued) == (1, [])


def test_a_passage_item_names_the_namespace_that_holds_its_document() -> None:
    """The item of one hit: a hit that names a namespace is filed there, one that names
    none under the request's, and a hit with no address is no item."""
    hit = _document_hit(namespace="hr")
    assert rr.document_item(hit, "n") == Item(DOCUMENT, "hr", "doc://a", 3, 2)
    assert rr.document_item(_document_hit(), "n") == Item(DOCUMENT, "n", "doc://a", 3, 2)
    assert rr.document_item(hit.model_dump(), "n") == Item(DOCUMENT, "hr", "doc://a", 3, 2)
    assert rr.document_item(SimpleNamespace(source_uri="", chunk_idx=0), "n") is None
    assert rr.document_item(SimpleNamespace(source_uri="doc://a"), "") is None
    assert rr.document_item(SimpleNamespace(source_uri="doc://a"), "n") == Item(
        DOCUMENT, "n", "doc://a", 0, -1
    )


def test_an_answer_no_model_made_names_no_passage() -> None:
    """An ask that ended before synthesis carries no passage: its items are its hits."""
    from server.memory.api.models_ask import MemoryAskOutput

    out = MemoryAskOutput(answer="", results=[_hit("k", version=7)])
    assert rr.ask_items(SimpleNamespace(namespace="n"), out) == [Item(MEMORY, "n", "k", 7)]
    assert "_knowledge_passages" not in out.model_dump()


def test_the_served_reads_log_and_the_receipts_name_the_same_rows() -> None:
    """An answer that names its rows without a version is read by the served-reads
    extractor, so the two records cannot disagree on what an answer carried."""
    out = SimpleNamespace(matches=[SimpleNamespace(memory_key="p", namespace="")])
    input = SimpleNamespace(namespace="n")
    assert rr.memory_rows(served_reads.procedure_keys)(input, out) == [Item(MEMORY, "n", "p")]


# ------------------------------------------------- the match of a request's items


class _Statements:
    """A client that keeps each statement it is sent and answers no row."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any], **_: Any) -> list[Any]:
        self.sent.append((" ".join(sql.split()), params))
        return []


def test_the_request_match_is_scoped_and_bounded() -> None:
    """The statement reads only the items asked for, in the org and namespace, of the
    last day, under the request id and the actor, compares no version and carries a
    limit; it takes at most `MATCH_ITEMS` distinct pairs and is not sent for none."""
    ch = _Statements()
    items = [(MEMORY, "k"), (DOCUMENT, "doc://a"), (MEMORY, "k")]
    asyncio.run(store.request_items("o", "n", "req-1", "alice", items, ch=ch))
    [(sql, params)] = ch.sent
    for predicate in (
        "FROM loom.read_receipts WHERE",
        "org = {org:String}",
        "namespace = {ns:String}",
        "(kind, item_key) IN {items:Array(Tuple(String, String))}",
        "ts >= now() - INTERVAL 1 DAY",
        "request_id = {rid:String}",
        "actor = {actor:String}",
        "LIMIT 1 BY kind, item_key LIMIT {n:UInt32}",
    ):
        assert predicate in sql, predicate
    assert " OR " not in sql and "version" not in sql
    assert params == {
        "org": "o",
        "ns": "n",
        "items": [(MEMORY, "k"), (DOCUMENT, "doc://a")],
        "rid": "req-1",
        "actor": "alice",
        "n": 20,
    }
    assert store.MATCH_ITEMS == 20
    many = [(MEMORY, f"k{i}") for i in range(25)]
    asyncio.run(store.request_items("o", "n", "req-1", "alice", many, ch=ch))
    assert ch.sent[1][1]["items"] == many[:20]
    assert asyncio.run(store.request_items("o", "n", "req-1", "alice", [], ch=ch)) == set()
    assert len(ch.sent) == 2


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_request_match_finds_only_the_caller_s_receipts_of_the_request() -> None:
    """Run against the table: a receipt matches only under the same org, namespace, item,
    request id and actor and within a day, whatever version it holds."""

    def receipt(key: str, **other: Any) -> str:
        row = {
            "ts": "now() - INTERVAL 1 HOUR",
            "org": "'o'",
            "namespace": "'n'",
            "kind": f"'{MEMORY}'",
            "item_key": f"'{key}'",
            "version": "7",
            "operation": "'memory.search'",
            "request_id": "'req-1'",
            "actor": "'alice'",
            **other,
        }
        return (
            f"INSERT INTO loom.read_receipts ({', '.join(row)}) VALUES ({', '.join(row.values())})"
        )

    ch = LocalCH(
        ddl("read_receipts"),
        receipt("held"),
        # The same passage recorded for two chunks is one item.
        receipt("held", chunk_idx="2"),
        receipt("other-version", version="9"),
        receipt("as-document", kind=f"'{DOCUMENT}'"),
        receipt("other-org", org="'o2'"),
        receipt("other-namespace", namespace="'n2'"),
        receipt("other-request", request_id="'req-2'"),
        receipt("other-actor", actor="'bob'"),
        receipt("no-actor", actor="''"),
        receipt("too-old", ts="now() - INTERVAL 25 HOUR"),
    )
    keys = (
        "held",
        "other-version",
        "as-document",
        "other-org",
        "other-namespace",
        "other-request",
        "other-actor",
        "no-actor",
        "too-old",
        "never-served",
    )
    items = [(MEMORY, key) for key in keys]
    found = asyncio.run(store.request_items("o", "n", "req-1", "alice", items, ch=ch))
    assert found == {(MEMORY, "held"), (MEMORY, "other-version")}
    # With authentication off every caller is the empty actor.
    found = asyncio.run(store.request_items("o", "n", "req-1", "", items, ch=ch))
    assert found == {(MEMORY, "no-actor")}


def test_the_match_and_the_receipt_name_one_subject(monkeypatch: pytest.MonkeyPatch) -> None:
    """`recorded` asks for the subject a receipt of the same token is written under, and
    reads nothing while receipts are off or for no item."""
    from server.auth import context as auth_context

    asked: list[tuple[Any, ...]] = []

    async def request_items(*args: Any, **_: Any) -> set[tuple[str, str]]:
        asked.append(args)
        return {(MEMORY, "k")}

    monkeypatch.setattr(store, "request_items", request_items)
    monkeypatch.setattr(settings, "read_receipts_enabled", True)
    token = SimpleNamespace(subject="Alice@Example.com", token_id="tok-1")
    monkeypatch.setattr(auth_context, "current_auth", lambda: token)
    items = [(MEMORY, "k"), (DOCUMENT, "doc://a")]
    assert asyncio.run(rr.recorded("o", "n", "req-1", items)) == {(MEMORY, "k")}
    assert asked == [("o", "n", "req-1", "Alice@Example.com", items)]
    assert rr._request_reader(SimpleNamespace(org="o")).actor == "Alice@Example.com"
    # No token (authentication off) is the empty subject on both sides.
    monkeypatch.setattr(auth_context, "current_auth", lambda: None)
    asyncio.run(rr.recorded("o", "n", "req-1", items))
    assert asked[1][3] == "" == rr._request_reader(SimpleNamespace(org="o")).actor
    assert asyncio.run(rr.recorded("o", "n", "req-1", [])) == set()
    monkeypatch.setattr(settings, "read_receipts_enabled", False)
    assert asyncio.run(rr.recorded("o", "n", "req-1", items)) == set()
    assert len(asked) == 2


# ------------------------------------------------------------------- under a reply budget


def _memory_op(*keys: str) -> Any:
    """A receipted op that notes and answers the memory rows `keys`."""

    def note() -> None:
        for i, key in enumerate(keys, start=1):
            rr.note_memory("n", key, version=i, sha256=SHA)

    out = SimpleNamespace(rows=[("n", key) for key in keys])
    return _op(note, out, rr.memory_rows(lambda _i, o: o.rows))


def _budgeted(go: Callable[[], Any]) -> None:
    """`go` under a reply budget and the receipts it holds, then the writes it queued."""

    async def _run_it() -> None:
        with bind_budget(ReplyBudget(1_000, "call")), rr.deferring():
            await go()
        await after_write.drain()

    asyncio.run(_run_it())


def test_under_a_budget_an_item_the_cut_left_out_has_no_receipt(
    written: list[list[dict[str, Any]]],
) -> None:
    op = _memory_op("a", "b", "c")

    async def go() -> None:
        await op(_INPUT)
        await after_write.drain()
        assert written == [], "the receipts wait for the fitted reply"
        rr.flush_deferred(
            {"results": [{"memory_key": "a"}], "truncated": True},
            dropped=[{"memory_key": "b"}, {"memory_key": "c"}],
        )

    _budgeted(go)
    assert _receipts(written) == [_receipt(MEMORY, "n", "a", 1, SHA)]


def test_a_reply_that_is_not_cut_keeps_every_receipt(
    written: list[list[dict[str, Any]]],
) -> None:
    op = _memory_op("a", "b")

    async def go() -> None:
        await op(_INPUT)
        rr.flush_deferred({"results": [{"memory_key": "a"}, {"memory_key": "b"}]})

    _budgeted(go)
    assert sorted(_receipts(written)) == [
        _receipt(MEMORY, "n", "a", 1, SHA),
        _receipt(MEMORY, "n", "b", 2, SHA),
    ]


def test_a_document_passage_left_out_loses_its_receipt_and_its_neighbour_keeps_it() -> None:
    kept = {"results": [{"source_uri": "doc/a", "chunk_idx": 0}]}
    dropped = [{"source_uri": "doc/a", "chunk_idx": 1}, {"source_uri": "doc/b", "chunk_idx": 0}]
    keep = rr._not_left_out(dropped, kept)
    assert keep(Item(DOCUMENT, "n", "doc/a", 1, 0))
    assert not keep(Item(DOCUMENT, "n", "doc/a", 1, 1))
    assert not keep(Item(DOCUMENT, "n", "doc/b", 1, 0))
    assert keep(Item(DOCUMENT, "n", "doc/c", 1, 0)), "an item no dropped entry names"


def _knowledge_hit(uri: str, chunk: int) -> dict[str, Any]:
    return {"source_uri": uri, "chunk_idx": chunk, "revision": 2, "content": "passage"}


def test_a_passage_the_mcp_lean_shape_left_out_loses_its_receipt(
    written: list[list[dict[str, Any]]],
) -> None:
    """The lean shape drops `chunk_idx`: a dropped passage is matched by its address."""
    from server.transport.lean_results import lean

    hits = [_knowledge_hit("doc://a", 3), _knowledge_hit("doc://b", 5)]

    def note() -> None:
        rr.note_document("n", "doc://a", revision=2, doc_version=11)
        rr.note_document("n", "doc://b", revision=2, doc_version=12)

    op = _op(note, SimpleNamespace(results=hits), rr.knowledge_items)
    leaned = [lean(hit) for hit in hits]
    assert all("chunk_idx" not in hit for hit in leaned)

    async def go() -> None:
        await op(_INPUT)
        rr.flush_deferred({"results": leaned[:1], "truncated": True}, dropped=leaned[1:])

    _budgeted(go)
    assert _receipts(written) == [_receipt(DOCUMENT, "n", "doc://a", 2, "", 11, 3)]


def test_a_refused_reply_records_no_receipt(written: list[list[dict[str, Any]]]) -> None:
    op = _memory_op("a")

    async def go() -> None:
        await op(_INPUT)  # the reply is refused: nothing is flushed

    _budgeted(go)
    assert written == []


def test_without_a_budget_an_answer_records_at_once(written: list[list[dict[str, Any]]]) -> None:
    op = _memory_op("a")

    async def go() -> None:
        with rr.deferring():
            await op(_INPUT)
        await after_write.drain()

    asyncio.run(go())
    assert _receipts(written) == [_receipt(MEMORY, "n", "a", 1, SHA)]


def test_a_note_made_after_a_held_answer_is_not_the_answers(
    written: list[list[dict[str, Any]]],
) -> None:
    late: list[asyncio.Task[None]] = []

    async def _later() -> None:
        await asyncio.sleep(0)
        rr.note_memory("n", "late", version=2, sha256=SHA)

    async def handler(_input: Any) -> None:
        _note_k()
        late.append(asyncio.get_running_loop().create_task(_later()))

    op = rr.records_receipts()(handler)

    async def go() -> None:
        await op(_INPUT)
        await asyncio.gather(*late)
        rr.flush_deferred({})

    _budgeted(go)
    assert _receipts(written) == [_receipt(MEMORY, "n", "k", 3, SHA)]


def _listed(*uris: str) -> Any:
    """A knowledge.list page of `uris`, the second a source's copy stored elsewhere."""
    from server.knowledge.api.models_knowledge import KnowledgeListOutput

    rows = [
        {
            "namespace": "n",
            "source_uri": uri,
            "title": f"title of {uri}",
            "tags": [],
            "ingested_at": _REDACTED_AT,
            "chunk_count": 1,
            "superseded": False,
        }
        for uri in uris
    ]
    listed = KnowledgeListOutput.model_validate({"rows": rows})
    for row, uri in zip(listed.rows, uris, strict=True):
        row._receipt = ReceiptedDocument("n", uri, 3)
    listed.rows[1]._receipt = ReceiptedDocument("mirror", "stored://copy-of-b", 4, "src-1")
    return listed


@pytest.mark.parametrize(
    "fields",
    [None, ["title"]],
    ids=["whole rows", "rows projected without their address"],
)
def test_a_cut_list_page_receipts_the_rows_it_kept_by_position(
    written: list[list[dict[str, Any]]], fields: list[str] | None
) -> None:
    """A source's copy is receipted where it is stored, not at the address the row lists,
    and a projected row may carry no address: the rows a cut kept are found by position."""
    listed = _listed("doc://a", "doc://b", "doc://c")
    op = _op(lambda: None, listed, rr.knowledge_list_items)
    wire = [
        {k: v for k, v in row.items() if fields is None or k in fields}
        for row in listed.model_dump(mode="json")["rows"]
    ]

    async def go() -> None:
        await op(_INPUT)
        rr.flush_deferred({"rows": wire[:1]}, dropped=wire[1:], kept={"rows": (0, 1, 3)})

    _budgeted(go)
    assert _receipts(written) == [_receipt(LIST_ENTRY, "n", "doc://a", 3)]


def test_an_answer_that_cannot_be_cut_to_the_reply_records_nothing_and_does_not_raise(
    written: list[list[dict[str, Any]]],
) -> None:
    """A receipt must not fail a read the transport already fitted: an answer whose list
    cannot be replaced (a frozen model) records no receipt rather than one for every row."""

    @dataclasses.dataclass(frozen=True)
    class _Frozen:
        rows: list[tuple[str, str]]

    def note() -> None:
        for i, key in enumerate(("a", "b"), start=1):
            rr.note_memory("n", key, version=i, sha256=SHA)

    op = _op(note, _Frozen(rows=[("n", "a"), ("n", "b")]), rr.memory_rows(lambda _i, o: o.rows))

    async def go() -> None:
        await op(_INPUT)
        rr.flush_deferred({"rows": [{"memory_key": "a"}]}, kept={"rows": (0, 1, 2)})

    _budgeted(go)
    assert written == []


def test_a_list_the_reply_reshaped_is_not_cut_by_position() -> None:
    """A reply list of another length than the answer's is no view of it: the answer's list
    is left whole, and the dropped entries' addresses decide."""
    out = SimpleNamespace(rows=["a", "b", "c"], other=["x"])
    assert rr._kept_view(out, {"rows": (0, 1, 3)}).rows == ["a"]
    assert rr._kept_view(out, {"rows": (0, 1, 4)}) is out
    nested = {"memory": {"results": [1, 2, 3]}, "knowledge": {"results": [4]}}
    view = rr._kept_view(nested, {"memory.results": (0, 2, 3), "knowledge.results": (0, 0, 1)})
    assert view == {"memory": {"results": [1, 2]}, "knowledge": {"results": []}}
    assert nested["memory"]["results"] == [1, 2, 3], "the answer itself is unchanged"


def test_a_cut_search_receipts_the_memory_hits_its_reply_kept(
    written: list[list[dict[str, Any]]],
) -> None:
    """search.query's receipts are the search's models of the section's rows: a reply cut
    to its first hit receipts that hit alone, whatever fields the reply carries."""
    from server.memory.api.models_loom_search import SearchInput, SearchOutput
    from server.memory.api.models_search import MemorySearchOutput

    def note() -> None:
        for i, key in enumerate(("a", "b", "c"), start=1):
            rr.note_memory("n", key, version=i, sha256=SHA)

    hits = [_hit(key, version=i) for i, key in enumerate(("a", "b", "c"), start=1)]
    dumped = MemorySearchOutput(results=hits, embedding_model="e").model_dump(mode="json")
    out = SearchOutput.model_validate({"memory": dumped, "coverage": SEARCHED})
    out._memory_hits = hits
    op = _op(note, out, rr.search_query_items)

    async def go() -> None:
        await op(SearchInput(org="o", namespace="n", query="q"))
        rr.flush_deferred(
            {"memory": {"results": [{"content_excerpt": "x"}]}},
            dropped=[{"content_excerpt": "x"}] * 2,
            kept={"memory.results": (0, 1, 3)},
        )

    _budgeted(go)
    assert _receipts(written) == [_receipt(MEMORY, "n", "a", 1, SHA)]
