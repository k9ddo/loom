"""`-- loom: rebuild-if-empty <table>`: a migration declares a sort or
partition key, the runner rebuilds an empty table in place and refuses one
with rows, and the operator tool reads the same target statement."""

from __future__ import annotations

import datetime
import uuid
from pathlib import Path
from typing import Any

import pytest

from server.core.schema import migrate as _migrate
from server.core.schema import table_rebuild as tr
from server.core.schema import vector_codec_ddl
from server.core.schema.journal import split_statements
from tests.unit.clickhouse_local import CLICKHOUSE, run

TARGET = """CREATE TABLE loom.t
(
    `k` String,
    `path` String,
    `version` UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (k, path)
SETTINGS index_granularity = 1024"""

FILE = f"-- why\n-- loom: rebuild-if-empty t\n\n{TARGET};\n"


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.result_rows = rows


class _CH:
    """Answers the few system-table reads the runner makes; records commands and the
    settings sent with each."""

    def __init__(self, tables: dict[str, tuple[str, str, int]]) -> None:
        self.tables = dict(tables)  # name -> (sorting key, partition key, rows)
        self.columns = [("k", "String", "", "", ""), ("version", "UInt64", "", "", "")]
        self.commands: list[str] = []
        self.sent: dict[str, Any] = {}  # command -> its settings
        self.race_rows = 0

    def query(
        self, sql: str, parameters: dict[str, Any] | None = None, settings: Any = None
    ) -> _Result:
        name = (parameters or {}).get("t")
        if "system.tables" in sql:
            t = self.tables.get(str(name))
            return _Result([(t[0], t[1])] if t else [])
        if "system.columns" in sql:
            return _Result(self.columns)
        if "system.settings" in sql:  # this user may turn the codec and a chain on
            return _Result(
                [
                    ("enable_quantized_codec", "0", 0, None, None, []),
                    ("allow_suspicious_codecs", "0", 0, None, None, []),
                ]
            )
        table = sql.split("FROM loom.", 1)[1].split()[0]
        return _Result([(self.tables[table][2],)])

    def command(self, stmt: str, settings: Any = None) -> None:
        self.commands.append(" ".join(stmt.split()))
        self.sent[self.commands[-1]] = settings
        if stmt.startswith("CREATE TABLE loom.t_rebuild"):
            self.tables["t_rebuild"] = ("k, path", "", 0)
        elif stmt.startswith("EXCHANGE TABLES"):
            self.tables["t"], self.tables["t_rebuild"] = self.tables["t_rebuild"], self.tables["t"]
            if self.race_rows:
                old = self.tables["t_rebuild"]
                self.tables["t_rebuild"] = (old[0], old[1], self.race_rows)
        elif stmt.startswith("DROP TABLE loom.t_rebuild"):
            self.tables.pop("t_rebuild")


def test_the_directive_and_its_target_statement_are_parsed() -> None:
    assert tr.declared_tables(FILE) == ["t"]
    assert tr.declared_tables(
        "--loom:rebuild-if-empty a -- why\n-- loom: rebuild-if-empty b\n"
    ) == [
        "a",
        "b",
    ]
    assert tr.declared_tables("-- rebuild-if-empty a without the prefix\n") == []
    assert tr.target_table(TARGET) == "t"
    assert tr.target_table("CREATE TABLE IF NOT EXISTS loom.t (k String)") is None
    assert tr.created_table(TARGET) == "t"
    assert tr.created_table("CREATE TABLE IF NOT EXISTS loom.t (k String)") == "t"
    assert tr.created_table("CREATE TABLE other.t (k String)") is None
    assert tr.targets_in(FILE, split_statements(FILE)) == {TARGET: "t"}


@pytest.mark.parametrize(
    ("clauses", "sorting", "partition"),
    [
        ("ORDER BY (org, namespace, path)", "org, namespace, path", ""),
        (
            "PARTITION BY toYYYYMM(merged_at)\nORDER BY (org, `namespace`)",
            "org, namespace",
            "toYYYYMM(merged_at)",
        ),
        ("PARTITION BY tuple()\nORDER BY k", "k", ""),
        (
            "PARTITION BY (org, namespace)\nORDER BY (org, cityHash64(a, b))",
            "org, cityHash64(a, b)",
            "org, namespace",
        ),
        ("ORDER BY (a) + (b)", "(a) + (b)", ""),
    ],
)
def test_layouts_read_the_way_system_tables_prints_them(
    clauses: str, sorting: str, partition: str
) -> None:
    stmt = (
        f"CREATE TABLE loom.t\n(\n    `k` String\n)\nENGINE = MergeTree\n{clauses}\nSETTINGS x = 1"
    )
    assert tr.layout_of(stmt) == tr.Layout(sorting, partition)


@pytest.mark.parametrize(
    ("engine", "version"),
    [
        ("ReplacingMergeTree(version)", "version"),
        ("ReplacingMergeTree(`created_at`)", "created_at"),
        ("ReplacingMergeTree(version, is_deleted)", "version"),
        ("ReplacingMergeTree", ""),
        ("MergeTree", ""),
    ],
)
def test_the_version_column_is_the_engines_first_argument(engine: str, version: str) -> None:
    assert tr.version_column(f"CREATE TABLE loom.t\n(\n    `k` String\n)\nENGINE = {engine}") == (
        version
    )


def test_without_partition_key_drops_the_line_layout_of_reads() -> None:
    stmt = "CREATE TABLE loom.t\n(\n    `k` String\n)\nENGINE = MergeTree\n"
    keyed = stmt + "PARTITION BY toYYYYMM(ts)\nORDER BY k"
    assert tr.without_partition_key(keyed) == stmt + "ORDER BY k"
    assert tr.layout_of(tr.without_partition_key(keyed)) == tr.Layout("k", "")
    assert tr.without_partition_key(stmt + "ORDER BY k") == stmt + "ORDER BY k"


def test_the_twin_statement_renames_only_the_table() -> None:
    twin = tr.twin_statement(TARGET, "t", "t_rebuild")
    assert twin.startswith("CREATE TABLE loom.t_rebuild\n") and twin.count("loom.") == 1
    with pytest.raises(ValueError):
        tr.twin_statement(TARGET, "other", "other_rebuild")


VECTOR_TARGET = """CREATE TABLE loom.t
(
    `k` String,
    `embedding` Array(BFloat16) DEFAULT [] CODEC(NONE),
    `version` UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (k, path)"""


def _coded(monkeypatch: pytest.MonkeyPatch, codec: str, chain: str | None = None) -> _CH:
    """An empty `loom.t` in the old layout whose vector column `embedding` has `codec`."""
    monkeypatch.setitem(vector_codec_ddl.CODED_TABLES, "t", (("embedding",), chain))
    ch = _CH({"t": ("path, k", "", 0)})
    ch.columns = [
        ("k", "String", "", "", ""),
        ("embedding", "Array(BFloat16)", "DEFAULT", "[]", codec),
        ("version", "UInt64", "", "", ""),
    ]
    return ch


@pytest.mark.parametrize(
    ("codec", "settings"),
    [
        # coded while the chain could not be on: the twin gains no chain now that it can
        ("CODEC(Quantized('rabitq', 1024, 0))", {"enable_quantized_codec": 1}),
        (
            "CODEC(Quantized('rabitq', 768, 0), LZ4)",
            {"enable_quantized_codec": 1, "allow_suspicious_codecs": 1},
        ),
        ("CODEC(NONE)", {}),
    ],
)
def test_the_twin_takes_the_live_vector_column(
    monkeypatch: pytest.MonkeyPatch, codec: str, settings: dict[str, int]
) -> None:
    # The install decides the codec and its width, so the file states the plain column.
    stmt, sent = tr.twin_ddl(_coded(monkeypatch, codec, chain="LZ4"), "t", VECTOR_TARGET)
    assert stmt.startswith("CREATE TABLE loom.t_rebuild\n")
    assert f"`embedding` Array(BFloat16) DEFAULT [] {codec}," in stmt
    assert sent == settings


def test_an_empty_coded_table_is_rebuilt_with_the_codec_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _coded(monkeypatch, "CODEC(Quantized('rabitq', 1024, 0))")
    tr.apply(ch, "t", VECTOR_TARGET)
    create = next(c for c in ch.commands if c.startswith("CREATE TABLE loom.t_rebuild"))
    assert ch.sent[create] == {"enable_quantized_codec": 1}


REBUILD_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "rebuild_migrations"


def test_a_declaring_file_names_one_target_per_rebuilt_table() -> None:
    for table in ("code_test_facets", "code_pr_reviews", "code_pr_history"):
        name, stmt = tr.find_target(table, REBUILD_FIXTURE)
        assert name == "008_sort_keys.sql" and tr.target_table(stmt) == table
    assert tr.layout_of(tr.find_target("code_test_facets", REBUILD_FIXTURE)[1]) == tr.Layout(
        "org, namespace, path, facet_kind, name, ordinal", ""
    )
    assert tr.layout_of(tr.find_target("code_pr_history", REBUILD_FIXTURE)[1]).partition_key == ""
    with pytest.raises(LookupError):
        tr.find_target("memory", REBUILD_FIXTURE)


def test_the_repo_declares_no_rebuild_the_baseline_has_not_folded_in() -> None:
    # A database whose ledger holds the baseline has every target layout.
    with pytest.raises(LookupError):
        tr.find_target("code_test_facets")


def test_a_table_on_the_target_layout_is_left_alone() -> None:
    ch = _CH({"t": ("k, path", "", 5)})
    assert tr.preflight(ch, FILE) == {"t": ("matches", 0)}
    tr.apply(ch, "t", TARGET)
    assert ch.commands == []


def test_an_empty_table_is_exchanged_for_the_target_and_dropped() -> None:
    ch = _CH({"t": ("path, k", "toYYYYMM(x)", 0)})
    tr.apply(ch, "t", TARGET)
    heads = [c.split(" (")[0] for c in ch.commands]
    assert heads == [
        "CREATE TABLE loom.t_rebuild",
        "EXCHANGE TABLES loom.t AND loom.t_rebuild",
        "DROP TABLE loom.t_rebuild SYNC",
    ]
    assert ch.tables == {"t": ("k, path", "", 0)}


def test_a_write_that_races_the_exchange_is_moved_over() -> None:
    ch = _CH({"t": ("path, k", "", 0)})
    ch.race_rows = 2
    tr.apply(ch, "t", TARGET)
    assert (
        "INSERT INTO loom.t (`k`, `version`) SELECT `k`, `version` FROM loom.t_rebuild"
        in ch.commands
    )


def test_a_table_with_rows_fails_before_any_change_and_names_the_tool() -> None:
    ch = _CH({"t": ("path, k", "", 7)})
    with pytest.raises(
        tr.RebuildBlocked,
        match=r"loom.t \(7 rows\).*scripts/ops/table_rebuild.py.*--dry-run`, then .*`--yes`",
    ):
        tr.preflight(ch, FILE)
    with pytest.raises(tr.RebuildBlocked, match=r"--dry-run, then --yes"):
        tr.apply(ch, "t", TARGET)
    assert ch.commands == []


def test_a_twin_with_rows_is_an_operator_run_in_progress() -> None:
    ch = _CH({"t": ("path, k", "", 0), "t_rebuild": ("k, path", "", 3)})
    with pytest.raises(tr.RebuildBlocked, match="in progress"):
        tr.apply(ch, "t", TARGET)
    assert ch.commands == []


@pytest.fixture
def on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "storage", "chdb")


@pytest.mark.usefixtures("on_chdb")
def test_on_chdb_a_table_with_rows_is_copied_into_the_target(tmp_path: Path) -> None:
    # Loom Lite ships no rebuild tool, and one process opens its store.
    path = tmp_path / "999_keys.sql"
    path.write_text(FILE)
    ch = _CH({"t": ("path, k", "", 7)})
    _migrate._apply_file(ch, path, dry=False)
    heads = [c.split(" (")[0] for c in ch.commands]
    assert heads == [
        "CREATE TABLE loom.t_rebuild",
        "INSERT INTO loom.t_rebuild",
        "EXCHANGE TABLES loom.t AND loom.t_rebuild",
        "DROP TABLE loom.t_rebuild SYNC",
    ]
    assert ch.commands[1].endswith("SELECT `k`, `version` FROM loom.t")
    assert ch.tables == {"t": ("k, path", "", 0)}


@pytest.mark.usefixtures("on_chdb")
def test_on_chdb_the_copy_of_a_stopped_boot_is_dropped_and_made_again() -> None:
    ch = _CH({"t": ("path, k", "", 7), "t_rebuild": ("k, path", "", 3)})
    tr.apply(ch, "t", TARGET)
    assert ch.commands[0] == "DROP TABLE loom.t_rebuild SYNC"
    assert ch.commands[2].startswith("INSERT INTO loom.t_rebuild ")


@pytest.mark.usefixtures("on_chdb")
def test_on_chdb_the_old_table_a_stopped_boot_exchanged_out_is_dropped(
    capsys: pytest.CaptureFixture[str],
) -> None:
    ch = _CH({"t": ("k, path", "", 7), "t_rebuild": ("path, k", "", 7)})
    assert tr.preflight(ch, FILE) == {"t": ("matches", 0)}
    out = capsys.readouterr().out
    assert "loom.t_rebuild, is dropped" in out
    assert "nothing to do" not in out
    tr.apply(ch, "t", TARGET)
    assert ch.commands == ["DROP TABLE loom.t_rebuild SYNC"]
    assert ch.tables == {"t": ("k, path", "", 7)}


def test_on_a_server_the_old_table_the_tool_exchanged_out_is_kept(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The tool's state between EXCHANGE and RENAME: the old table, kept for --rollback.
    ch = _CH({"t": ("k, path", "", 7), "t_rebuild": ("path, k", "", 7)})
    tr.preflight(ch, FILE)
    assert "is dropped" not in capsys.readouterr().out
    tr.apply(ch, "t", TARGET)
    assert ch.commands == []
    assert "t_rebuild" in ch.tables


def test_a_directive_without_its_target_statement_is_an_error() -> None:
    with pytest.raises(ValueError, match="without a"):
        tr.preflight(_CH({}), "-- loom: rebuild-if-empty t\nSELECT 1;\n")


def test_the_runner_routes_the_target_through_the_rebuild(tmp_path: Path) -> None:
    path = tmp_path / "999_keys.sql"
    path.write_text(FILE)
    ch = _CH({"t": ("path, k", "", 0)})
    _migrate._apply_file(ch, path, dry=False)
    assert "CREATE TABLE loom.t (" not in " ".join(ch.commands)
    assert ch.tables["t"][0] == "k, path"


STEP = "INSERT INTO loom.t SELECT k, path, version FROM loom.t WHERE version = 0"
STEPPED = f"-- loom: rebuild-if-empty t\n\n{STEP};\n\n{TARGET};\n\nSELECT 1;\n"


def test_the_statements_before_a_target_are_its_tables_steps() -> None:
    stmts = split_statements(STEPPED)
    assert tr.steps_before(stmts, tr.targets_in(STEPPED, stmts)) == {STEP: "t"}
    two = f"SELECT 1;\n{TARGET};\nSELECT 2;\n{TARGET.replace('loom.t', 'loom.u')};\n"
    stmts = split_statements(two)
    assert tr.steps_before(stmts, {stmts[1]: "t", stmts[3]: "u"}) == {
        "SELECT 1": "t",
        "SELECT 2": "u",
    }


@pytest.mark.parametrize(
    ("storage", "live", "ran", "said"),
    [
        ("chdb", ("path, k", "", 7), True, False),
        ("clickhouse", ("k, path", "", 7), False, True),
        ("clickhouse", ("path, k", "", 0), False, False),
    ],
    ids=["chdb_copies_the_rows", "after_the_tools_swap", "empty"],
)
def test_a_step_runs_only_where_the_runner_copies_the_rows(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    storage: str,
    live: tuple[str, str, int],
    ran: bool,
    said: bool,
) -> None:
    # After the tool's swap N-1 writes on the new key, where the step would misread its rows.
    # Only a table on the target layout says why it is left out: an empty one has no row.
    from server.settings import settings

    monkeypatch.setattr(settings, "storage", storage)
    path = tmp_path / "999_keys.sql"
    path.write_text(STEPPED)
    ch = _CH({"t": live})
    _migrate._apply_file(ch, path, dry=False)
    assert (STEP in ch.commands) is ran
    assert ("left out; they ran with the copy" in capsys.readouterr().out) is said
    assert "SELECT 1" in ch.commands  # a statement after the target runs as ever
    if ran:
        assert ch.commands.index(STEP) < ch.commands.index(
            next(c for c in ch.commands if c.startswith("INSERT INTO loom.t_rebuild"))
        )


def test_a_dry_run_reports_a_blocked_rebuild_as_a_failure(tmp_path: Path) -> None:
    path = tmp_path / "999_keys.sql"
    path.write_text(FILE)
    ch = _CH({"t": ("path, k", "", 9)})
    with pytest.raises(tr.RebuildBlocked):
        _migrate._apply_file(ch, path, dry=True)
    assert ch.commands == []


@pytest.mark.parametrize(("storage", "flushed"), [("clickhouse", True), ("chdb", False)])
def test_the_swap_flushes_the_async_queue_only_where_one_runs(
    monkeypatch: pytest.MonkeyPatch, storage: str, flushed: bool
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "storage", storage)
    ch = _CH({"t": ("k", "", 3), "t_rebuild": ("k, path", "", 3)})
    tr.swap_in(ch, "t")
    assert ("SYSTEM FLUSH ASYNC INSERT QUEUE loom.t" in ch.commands) is flushed
    assert "EXCHANGE TABLES loom.t AND loom.t_rebuild" in ch.commands


@pytest.mark.parametrize("char", ["x", "語"])
def test_a_key_list_is_split_by_count_and_by_bytes(char: str) -> None:
    """At most `REPAIR_BATCH` keys and `REPAIR_BYTES` bytes of UTF-8 literals to a condition,
    so each statement stays inside ClickHouse's `max_query_size`, which counts bytes (a CJK
    character takes three); a key longer than that alone."""
    many = tr.keys_in(["k"], [(i,) for i in range(tr.REPAIR_BATCH + 1)])
    assert len(many) == 2 and many[1] == f"(k) IN (({tr.REPAIR_BATCH}))"
    width = len(char.encode())
    long = char * (tr.REPAIR_BYTES // 2 // width - 10)
    split = tr.keys_in(["k"], [(long,)] * 3)
    assert [c.count(long) for c in split] == [2, 1]
    assert all(len(c.encode()) <= tr.REPAIR_BYTES + len("(k) IN ()") for c in split)
    huge = char * (tr.REPAIR_BYTES // width + 1)
    assert len(tr.keys_in(["k"], [(huge,), ("a",)])) == 2
    assert tr.keys_in(["o", "id"], [("o", uuid.UUID(int=1))]) == [
        "(o, id) IN (('o', toUUID('00000000-0000-0000-0000-000000000001')))"
    ]


def test_a_literal_names_each_type_a_sort_key_holds_and_refuses_others() -> None:
    """A date, a datetime to the microsecond, a bool, bytes (a FixedString) and a UUID each
    read back as their value; a value with no literal, None among them, refuses instead of
    naming something else."""
    when = datetime.datetime(2026, 1, 2, 3, 4, 5)
    assert tr.sql_literal(when) == "toDateTime('2026-01-02 03:04:05')"
    assert tr.sql_literal(when.replace(microsecond=123000)) == (
        "toDateTime64('2026-01-02 03:04:05.123000', 6)"
    )
    assert tr.sql_literal(datetime.date(2026, 1, 2)) == "toDate('2026-01-02')"
    assert tr.sql_literal(True) == "true" and tr.sql_literal(7) == "7"
    assert tr.sql_literal(b"a'\\\xff") == "'\\x61\\x27\\x5c\\xff'"
    assert tr.sql_literal(uuid.UUID(int=1)) == "toUUID('00000000-0000-0000-0000-000000000001')"
    for value in (None, [1], object()):
        with pytest.raises(TypeError, match="no ClickHouse literal"):
            tr.sql_literal(value)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_literals_of_a_key_match_its_rows() -> None:
    """Each literal `keys_in` writes matches the row it names in ClickHouse: a Date, a
    DateTime64(3) with its milliseconds, a Bool, a UUID, a string with a quote and a
    FixedString as the driver returns it, bytes padded with NULs (`memory_chunks` sorts by
    one)."""
    key = ["d", "ts", "b", "id", "s", "h"]
    row = (
        datetime.date(2026, 1, 2),
        datetime.datetime(2026, 1, 2, 3, 4, 5, 123000),
        True,
        uuid.UUID(int=1),
        "it's",
        b"it's" + bytes(60),
    )
    setup = [
        "CREATE TABLE loom.t (d Date, ts DateTime64(3), b Bool, id UUID, s String, "
        "h FixedString(64)) ENGINE = MergeTree ORDER BY tuple()",
        "INSERT INTO loom.t VALUES ('2026-01-02', '2026-01-02 03:04:05.123', true, "
        "'00000000-0000-0000-0000-000000000001', 'it\\'s', 'it\\'s'), "
        "('2026-01-02', '2026-01-02 03:04:05.124', true, "
        "'00000000-0000-0000-0000-000000000001', 'it\\'s', 'it\\'s'), "
        "('2026-01-02', '2026-01-02 03:04:05.123', true, "
        "'00000000-0000-0000-0000-000000000001', 'it\\'s', 'its')",
    ]
    (where,) = tr.keys_in(key, [row])
    assert run(setup, f"SELECT count() AS n FROM loom.t WHERE {where}") == [{"n": 1}]
