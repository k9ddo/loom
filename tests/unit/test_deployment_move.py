"""`loom deployment move`'s pure parts: the direction a move may take, its steps, the
target URL, the database its clients name, the tables each copy leaves out, the row hashes
and the Postgres copy order (server/cli/deployment_move.py, move_ch.py, move_pg.py), and the
scenario its gate seeds and verifies (scripts/gates/deployment_scenario.py). CH-free."""

from __future__ import annotations

import argparse
import asyncio
import base64
import itertools
import re
import shlex
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from scripts.gates import deployment_scenario
from server import boot
from server.cli import deployment_move as dm
from server.cli import move_ch, move_pg
from server.cli.move_ch import Column, MoveRefused, Partition, ServerAddress, Table
from server.core import lite_command, moved_away
from server.core.paths import PG_MIGRATIONS_DIR
from server.settings import settings
from tests.unit.schema_ddl import columns, ddl, engine, schema_text, tables


def _endpoint(name: str) -> move_ch.Endpoint:
    return move_ch.Endpoint(name, "loom", lambda: None, "server")


def _side(shape: str, host: str = "a", pg: str = "") -> dm.Side:
    if shape == dm.LITE:
        return dm.Side(dm.LITE, _endpoint("lite"), None, "")
    address = ServerAddress(host, 8123, "loom", "", False, "loom")
    return dm.Side(shape, _endpoint(host), address, pg)


# ---- the target URL ----------------------------------------------------------------------


def test_a_cloud_url_takes_tls_port_8443_and_database_loom() -> None:
    a = move_ch.parse_clickhouse_url("https://default@abc.eu-west-1.aws.clickhouse.cloud", "pw")
    assert (a.host, a.port, a.secure, a.user, a.password, a.database) == (
        "abc.eu-west-1.aws.clickhouse.cloud",
        8443,
        True,
        "default",
        "pw",
        "loom",
    )


def test_a_url_password_wins_and_its_path_names_the_database() -> None:
    a = move_ch.parse_clickhouse_url("http://loom:s%40cret@localhost:18125/other", "env")
    assert (a.port, a.secure, a.password, a.database) == (18125, False, "s@cret", "other")


def test_a_bare_host_is_https() -> None:
    assert move_ch.parse_clickhouse_url("host.example").secure


@pytest.mark.parametrize(
    ("url", "printed"),
    [
        ("tcp://loom:hunter2@host:9000", "tcp:***@host:9000"),
        ("https://loom:hunter2@[::1:8443/loom", "https://loom:***@[::1:8443/loom"),
        ("https://loom:hunter2@host:port/loom", "https://loom:***@host:port/loom"),
        ("https://loom:hunter2@host:99999/loom", "https://loom:***@host:99999/loom"),
        ("loom:hunter2@host:port/loom", "loom:***@host:port/loom"),
        ("https://loom:hun@ter2@host:port/loom", "https://loom:***@host:port/loom"),
        ("loom:hun@ter2@[::1:8443", "loom:***@[::1:8443"),
        ("loom:hun://ter2@host:port/loom", "loom:***@host:port/loom"),
        ("https://loom:hun://ter2@host:port/loom", "https://loom:***@host:port/loom"),
        # User `loom`, password `//hunter2`.
        ("loom://hunter2@host:8443/loom", "loom:***@host:8443/loom"),
        ("HTTPS://loom:hunter2@host:port/loom", "HTTPS://loom:***@host:port/loom"),
    ],
)
def test_a_url_that_names_no_clickhouse_is_refused_without_its_password(
    url: str, printed: str
) -> None:
    with pytest.raises(MoveRefused) as e:
        move_ch.parse_clickhouse_url(url)
    assert str(e.value).endswith(f": {printed}")
    assert "hun" not in str(e.value).replace("https://", "")


def test_an_ipv6_host_is_described_in_brackets() -> None:
    a = move_ch.parse_clickhouse_url("https://loom@[::1]:8443/loom")
    assert a.host == "::1"
    assert a.describe() == "ClickHouse https://loom@[::1]:8443/loom"


@pytest.mark.parametrize(
    ("dsn", "printed"),
    [
        ("postgres://loom:hunter2@db:5432/loom", "postgres://loom:***@db:5432/loom"),
        (
            "postgres://loom@db/loom?sslmode=require&password=hunter2",
            "postgres://loom@db/loom?sslmode=require&password=***",
        ),
        ("host=db password=hunter2", "<the target's Postgres DSN>"),
    ],
)
def test_a_dsn_is_printed_without_its_password(dsn: str, printed: str) -> None:
    assert dm._masked_dsn(dsn) == printed


@pytest.mark.parametrize(
    "dsn",
    [
        "postgres://loom:hunter2@db:5432/loom",
        "postgres://loom@db:5432/loom?password=hunter2",
        "host=db port=5432 password=hunter2",
    ],
)
def test_a_move_records_where_postgres_is_and_no_credential(dsn: str) -> None:
    described = _side(dm.POSTGRES, pg=dsn).describe()
    assert "hunter2" not in described and "loom@" not in described
    assert described.endswith(("+ Postgres db:5432/loom", "+ Postgres (a DSN in key=value form)"))


# ---- direction and steps -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("source", "target"),
    [
        (_side(dm.CLICKHOUSE), _side(dm.LITE)),
        (_side(dm.POSTGRES, pg="p"), _side(dm.CLICKHOUSE, "b")),
    ],
)
def test_no_move_goes_down(source: dm.Side, target: dm.Side) -> None:
    with pytest.raises(MoveRefused, match="down"):
        dm.check_direction(source, target)


def test_a_move_onto_its_own_stores_is_refused() -> None:
    with pytest.raises(MoveRefused, match="own stores"):
        dm.check_direction(_side(dm.CLICKHOUSE), _side(dm.CLICKHOUSE))
    with pytest.raises(MoveRefused, match="own stores"):
        dm.check_direction(_side(dm.POSTGRES, pg="p"), _side(dm.POSTGRES, pg="p"))


@pytest.mark.parametrize("release", [False, True])
def test_a_cell_refuses_a_move_and_a_release_before_it_reads_a_store(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], release: bool
) -> None:
    def no_store() -> dm.Side:
        raise AssertionError("a cell read its stores")

    monkeypatch.setattr(settings, "cell", "c1")
    monkeypatch.setattr(dm, "source_side", no_store)
    args = type("Args", (), {"release_source": release})()
    assert dm._cmd_move(args) == 1
    assert "moves with `loom cell`" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("source", "target", "steps"),
    [
        # Lite to a server, and a server to ClickHouse Cloud
        (_side(dm.LITE), _side(dm.CLICKHOUSE, "b"), (True, False, False)),
        (_side(dm.CLICKHOUSE), _side(dm.CLICKHOUSE, "b"), (True, False, False)),
        # Postgres added beside the deployment's own ClickHouse, or with a new one
        (_side(dm.CLICKHOUSE), _side(dm.POSTGRES, pg="p"), (False, False, True)),
        (_side(dm.LITE), _side(dm.POSTGRES, "b", pg="p"), (True, False, True)),
        # both stores to managed ones, or Postgres alone
        (_side(dm.POSTGRES, pg="p"), _side(dm.POSTGRES, "b", pg="q"), (True, True, False)),
        (_side(dm.POSTGRES, pg="p"), _side(dm.POSTGRES, pg="q"), (False, True, False)),
    ],
)
def test_each_move_takes_its_steps(
    source: dm.Side, target: dm.Side, steps: tuple[bool, bool, bool]
) -> None:
    dm.check_direction(source, target)
    s = dm.steps_for(source, target)
    assert (s.copy_clickhouse, s.copy_postgres, s.switch_authority) == steps


def test_a_child_step_runs_under_the_target_stores(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOOM_CHDB_PATH", "/data/lite")
    monkeypatch.setenv("LOOM_PG_DSN", "postgres://source")
    target = dm.Side(
        dm.POSTGRES,
        _endpoint("t"),
        ServerAddress("t.cloud", 8443, "default", "pw", True, "loom"),
        "postgres://target",
    )
    monkeypatch.setenv("LOOM_CH_ANALYST_HOST", "compute-2.source")
    steps = dm.Steps(copy_clickhouse=True, copy_postgres=False, switch_authority=True)
    env = dm._target_env(target, "postgres", steps)
    assert "LOOM_CHDB_PATH" not in env
    assert env["LOOM_CH_ANALYST_HOST"] == ""  # the source's second compute
    kept = dm.Steps(copy_clickhouse=False, copy_postgres=False, switch_authority=True)
    assert dm._target_env(target, "postgres", kept)["LOOM_CH_ANALYST_HOST"] == "compute-2.source"
    assert env["LOOM_STORAGE"] == "clickhouse"
    assert (env["LOOM_CH_HOST"], env["LOOM_CH_PORT"], env["LOOM_CH_SECURE"]) == (
        "t.cloud",
        "8443",
        "true",
    )
    assert env["LOOM_PG_DSN"] == "postgres://target"
    assert "LOOM_PG_DSN" not in dm._target_env(target, "clickhouse", steps)


# ---- the ClickHouse copy -----------------------------------------------------------------


def test_a_move_client_names_its_endpoint_s_database_for_the_alias(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The move's source and target are not the database this process's settings name: a
    statement that names the `loom` alias reaches each endpoint's own database."""
    sent: list[str] = []

    class Driver:
        def query(self, sql: str, **_: Any) -> None:
            sent.append(sql)

    monkeypatch.setattr(settings, "ch_database", "acme-loom")
    on_loom = move_ch.connect(move_ch.Endpoint("a", "loom", Driver, "server"))
    on_loom.query("SELECT count() FROM loom.memory")
    on_loom.query("SELECT count() FROM `loom`.`memory`")
    on_other = move_ch.connect(move_ch.Endpoint("b", "other", Driver, "server"))
    on_other.query("SELECT count() FROM loom.memory")
    on_other.query("SELECT count() FROM `other`.`memory`")
    assert sent == [
        "SELECT count() FROM loom.memory",
        "SELECT count() FROM `loom`.`memory`",
        "SELECT count() FROM other.memory",
        "SELECT count() FROM `other`.`memory`",
    ]


# The migration runner's own tables, which the schema dump leaves out.
_RUNNER_TABLES = {"_migrations", "_migration_lock", "_provider_participants"}


def test_every_table_left_out_of_the_clickhouse_copy_exists_and_says_why() -> None:
    schema = tables()
    assert not set(move_ch.NOT_COPIED) - schema - _RUNNER_TABLES
    assert all(len(why) > 20 for why in move_ch.NOT_COPIED.values())
    # the deployment's content is copied
    assert {"memory", "memory_versions", "documents", "audit_log", "storage_authority"} <= (
        schema - set(move_ch.NOT_COPIED)
    )


class _Catalog:
    """A ClickHouse whose database holds `names`, each a ReplacingMergeTree of one column."""

    def __init__(self, *names: str) -> None:
        self.names = names

    def query(self, sql: str, parameters: object = None) -> Any:
        if "system.tables" in sql:
            rows = [(n, "ReplacingMergeTree", "", "org") for n in self.names]
        else:
            rows = [(n, "org", "LowCardinality(String)", "") for n in self.names]
        return type("Result", (), {"result_rows": rows})()


def test_a_table_rebuild_s_rollback_copy_and_twin_are_left_out_and_a_twin_refuses() -> None:
    src = _Catalog(
        "code_chunks", "code_chunks_pre_rebuild", "memory", "memory_rebuild", "notes_rebuild"
    )
    # A name that only ends like a twin, with no table beside it, is a table of its own.
    assert set(move_ch.inventory(src, "loom")) == {"code_chunks", "memory", "notes_rebuild"}
    assert move_ch.rebuild_copies(src, "loom") == {
        "code_chunks_pre_rebuild": move_ch.ROLLBACK,
        "memory_rebuild": move_ch.TWIN,
    }
    with pytest.raises(
        MoveRefused, match=r"a table rebuild runs on the source.*loom\.memory_rebuild"
    ):
        move_ch.refuse_rebuilding(src, "loom")
    # The rollback copy an upgrade's rebuild leaves stays on the source and refuses nothing.
    move_ch.refuse_rebuilding(_Catalog("code_chunks", "code_chunks_pre_rebuild"), "loom")


def test_the_engine_s_own_tables_are_left_out() -> None:
    assert ".inner_id.1234".startswith(move_ch._OWN_PREFIXES)
    assert "_move_ab12_memory".startswith(move_ch._OWN_PREFIXES)


def _table(name: str, *cols: tuple[str, str, str], engine: str = "MergeTree") -> Table:
    return Table(name, engine, tuple(Column(*c) for c in cols))


def test_the_row_hash_covers_every_stored_column_in_one_tuple() -> None:
    t = _table(
        "t",
        ("a", "String", ""),
        ("b", "Nullable(UInt64)", ""),
        ("j", "JSON", ""),
        ("s", "AggregateFunction(uniq, String)", ""),
        ("m", "UInt8", "MATERIALIZED"),
        ("x", "String", "ALIAS"),
    )
    assert move_ch.hash_expr(t.stored) == "sum(cityHash64(tuple(`a`, `b`, toString(`j`), `m`)))"
    assert move_ch.hash_expr(()) == "toUInt64(0)"


def test_a_read_with_final_hashes_each_aggregate_state_by_its_result() -> None:
    t = _table(
        "t",
        ("k", "String", ""),
        ("df", "AggregateFunction(uniqExact, UUID)", ""),
        ("q", "AggregateFunction(quantiles(0.5, 0.95), UInt32)", ""),
        ("s", "SimpleAggregateFunction(groupUniqArrayArray, Array(String))", ""),
        ("u", "AggregateFunction(groupUniqArray, String)", ""),
        ("hwm", "SimpleAggregateFunction(max, DateTime64(3))", ""),
        engine="AggregatingMergeTree",
    )
    assert move_ch.hash_expr(t.stored, final=True) == (
        "sum(cityHash64(tuple(`k`, finalizeAggregation(`df`), arraySort(`s`), "
        "arraySort(finalizeAggregation(`u`)), `hwm`)))"
    )
    assert move_ch.hash_expr(t.stored) == "sum(cityHash64(tuple(`k`, `s`, `hwm`)))"


# What a read with FINAL hashes of an aggregate's result: one result whatever the order of
# the merges, as `move_ch.row_hash` says, for sums over integers and decimals alone.
_EXACT_RESULTS = {"any", "anyLast", "count", "max", "min", "sum", "uniqExact"}
_SKETCHES = {"uniqCombined", "uniqCombined64"}
# Of each table that stores a sketch or an unhashed state, the column each write to it
# raises, with its function: a sketch may read the same after a row folds in.
_RAISED_BY_EACH_WRITE = {
    # Each event the roll-up folds counts.
    "agent_cost_rollup_daily": ("ops_state", "count"),
    # Each refresh folds versions past the mark, which no key's watermark exceeds.
    "memory_spelling_freq": ("ts_hwm", "max"),
    # Each written turn counts in its month's document row (term 0).
    "session_term_freq": ("rows", "sum"),
    # Each folded request counts.
    "loom_telemetry.sli_minute": ("requests", "sum"),
}
# The SLI roll-up's database, which a move and an absorb copy beside the schema.
_TELEMETRY_TABLES = {
    f"loom_telemetry.{n}"
    for n in re.findall(r"^CREATE TABLE IF NOT EXISTS loom_telemetry\.(\w+)", schema_text(), re.M)
}


def test_every_aggregate_the_schema_stores_reads_the_same_after_any_merge() -> None:
    """An absorb records a collapsing unit's rows as a read with FINAL sees them, and after
    its Postgres commit a unit whose rows read otherwise refuses once the source wrote to
    its partition (`consolidate_ch._after_commit`). Each function the schema stores gives
    one result whatever the order of the merges; a sum over floats would read differently
    after a merge. A table whose state may read the same after a write, a sketch or one
    left out of the hash, keeps a column each write raises."""
    classified = _EXACT_RESULTS | _SKETCHES | move_ch.UNHASHED_STATES | move_ch.SET_VALUED
    seen: set[str] = set()
    loose: set[str] = set()
    assert _TELEMETRY_TABLES
    for name in sorted(tables() | _TELEMETRY_TABLES):
        cols = columns(name)
        fns = {c: move_ch.aggregate_function(t) for c, t in cols.items()}
        for c, fn in fns.items():
            if fn is None:
                continue
            seen.add(fn)
            assert fn in classified, f"{name}.{c}: classify {fn} for move_ch.row_hash"
            if fn == "sum":
                assert "Float" not in cols[c], f"{name}.{c}: a float sum depends on merge order"
        if set(fns.values()) & (_SKETCHES | move_ch.UNHASHED_STATES):
            loose.add(name)
    assert move_ch.UNHASHED_STATES <= seen, "an unhashed state the schema no longer stores"
    assert loose == set(_RAISED_BY_EACH_WRITE), "name the column each write raises"
    for name, (column, fn) in _RAISED_BY_EACH_WRITE.items():
        assert move_ch.aggregate_function(columns(name)[column]) == fn, f"{name}.{column}"


def test_a_table_the_source_s_views_append_to_after_its_stop_sums_no_float() -> None:
    """The source's refreshable views append to their tables after its processes stop, so
    after the Postgres commit their marks rise in a partition whose rows only merged; a
    float a summing engine adds there would read differently after the merge, and the
    absorb would refuse a unit no one wrote to."""
    appended = set(
        re.findall(r"REFRESH EVERY [^\n]*? APPEND TO (loom(?:_telemetry)?\.\w+)", schema_text())
    )
    assert appended
    for name in appended:
        if engine(name).startswith(("SummingMergeTree", "AggregatingMergeTree")):
            floats = [c for c, t in columns(name).items() if "Float" in t]
            assert not floats, f"{name}: {floats}"


def test_the_clickhouse_schemas_must_store_the_same_columns() -> None:
    ours = {
        "a": _table("a", ("k", "String", "")),
        "kv": _table("kv", ("k", "String", ""), engine="KeeperMap('/x')"),
        "instances": _table("instances", ("h", "String", "")),
    }
    theirs = {"a": _table("a", ("k", "LowCardinality(String)", ""))}
    problems = move_ch.check_columns(ours, theirs)
    assert len(problems) == 1 and "loom.a stores other columns" in problems[0]
    assert move_ch.check_columns(ours, {"a": ours["a"]}) == []


def test_a_table_copied_whole_is_recorded_by_every_partition_s_part_set() -> None:
    a = {"1": Partition("1", "x", 2, 10), "2": Partition("2", "y", 3, 20)}
    whole = move_ch.part_sets(a)
    assert (whole.id, whole.rows, whole.bytes) == (move_ch.WHOLE, 5, 30)
    assert move_ch.part_sets(dict(reversed(list(a.items())))) == whole
    assert move_ch.part_sets({**a, "2": Partition("2", "z", 3, 20)}).parts != whole.parts
    assert not whole.masked
    assert move_ch.part_sets({**a, "2": Partition("2", "y", 3, 20, masked=True)}).masked


def test_a_lightweight_update_s_patch_part_counts_toward_the_partition_it_applies_to() -> None:
    """A patch part is listed under `patch-<hash>-<partition id>`: it is no partition to copy,
    and its name and number go to its partition, which a read then counts."""
    base = ["202612", ["202612_1_1_0"], 2, 100, 0, 1]
    patch = [
        "patch-9ecb3b0d0f3f5f3358e49a4106e7f690-202612",
        ["patch-9ecb-202612_3_3_0_2"],
        1,
        9,
        0,
        3,
    ]
    before = move_ch.partitions(_Listing([base]), "loom", "memory")
    after = move_ch.partitions(
        _Listing([base, patch, ["202611", ["202611_2_2_0"], 4, 50, 0, 2]]), "loom", "memory"
    )
    assert set(after) == {"202611", "202612"}
    p = after["202612"]
    assert (p.rows, p.bytes, p.mark, p.masked) == (2, 109, 3, True)
    assert p.parts != before["202612"].parts
    assert not before["202612"].masked and before["202612"].mark == 1
    assert not after["202611"].masked


class _Listing:
    """A ClickHouse whose system.parts holds `rows`, grouped by partition id."""

    def __init__(self, rows: list[list[Any]]) -> None:
        self.rows = rows

    def query(self, sql: str, parameters: dict[str, Any]) -> Any:
        assert "FROM system.parts" in sql and parameters == {"db": "loom", "t": "memory"}
        return _Rows(self.rows)


class _Counting:
    """A source whose count() answers `n` and records the statement."""

    def __init__(self, n: int) -> None:
        self.n = n
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def query(self, sql: str, parameters: dict[str, Any]) -> Any:
        self.sent.append((sql, parameters))
        return type("R", (), {"result_rows": [[self.n]]})()


def test_a_partition_a_lightweight_delete_masked_expects_the_rows_a_read_returns() -> None:
    # The parts store the deleted key's row until a merge; the stream reads none of it,
    # so the parts' stored count is not what the target receives.
    src = _Counting(0)
    masked = Partition("all", "x", 1, 10, masked=True)
    assert move_ch.readable_rows(src, "loom", "signing_keys", masked, "all") == 0
    assert src.sent == [
        ("SELECT count() FROM `loom`.`signing_keys` WHERE _partition_id = {p:String}", {"p": "all"})
    ]
    assert move_ch.readable_rows(_Counting(3), "loom", "t", masked, None) == 3
    plain = _Counting(99)
    assert move_ch.readable_rows(plain, "loom", "t", Partition("all", "x", 4, 10), "all") == 4
    assert plain.sent == []


class _Unhashed:
    """A source whose hash read raises `error` and whose count() answers 7."""

    def __init__(self, error: str) -> None:
        self.error = error

    def query(self, sql: str, parameters: dict[str, Any], settings: Any = None) -> Any:
        if "count()," in sql:
            raise RuntimeError(self.error)
        return _Rows([[7]])


def test_a_partition_whose_hash_takes_a_type_it_cannot_read_is_counted_alone() -> None:
    """Only ILLEGAL_TYPE_OF_ARGUMENT (43) leaves a partition counted without its hash: a
    code that starts with 43 is another error, raised as it is."""
    t = _table("t", ("k", "UInt64", ""))
    illegal = "Code: 43. DB::Exception: Illegal type (ILLEGAL_TYPE_OF_ARGUMENT)"
    counted = move_ch.tally(_Unhashed(illegal), "loom", t, "all", hashed=True)
    assert counted == move_ch.Tally(7, None)
    busy = "Code: 439. DB::Exception: Cannot schedule a task (CANNOT_SCHEDULE_TASK)"
    with pytest.raises(RuntimeError, match="Code: 439"):
        move_ch.tally(_Unhashed(busy), "loom", t, "all", hashed=True)


class _Rows:
    def __init__(self, rows: list[list[Any]]) -> None:
        self.result_rows = rows


class _Views:
    """A store's `system.tables` as `move_ch.telemetry_database` reads it: the refresh views
    named `sli_minute_refresh`, each with the ledger it folds."""

    def __init__(self, views: dict[str, str]) -> None:
        self.views = views

    def query(self, sql: str, parameters: Any = None, **_: Any) -> _Rows:
        assert "system.tables" in sql and parameters == {"v": "sli_minute_refresh"}
        return _Rows(
            [
                [db, f"CREATE MATERIALIZED VIEW {db}.sli_minute_refresh ... FROM {ledger} WHERE"]
                for db, ledger in self.views.items()
            ]
        )


@pytest.mark.parametrize(
    ("views", "database", "found"),
    [
        ({"loom_telemetry": "loom.agent_events"}, "loom", "loom_telemetry"),
        # Two schemas on one service, each with its own roll-up: a name that ends in
        # another's is not it.
        ({"loom_telemetry": "loom.agent_events", "b_t": "b.agent_events"}, "b", "b_t"),
        ({"t": "myloom.agent_events"}, "loom", None),
        ({"t": "loom.agent_events_v2"}, "loom", None),
        ({"t": "`team-a`.agent_events"}, "team-a", "t"),
        ({}, "loom", None),
    ],
)
def test_the_sli_roll_up_s_database_is_the_one_whose_view_folds_the_schema_s_ledger(
    views: dict[str, str], database: str, found: str | None
) -> None:
    assert move_ch.telemetry_database(_Views(views), database) == found


def test_two_sli_roll_ups_folding_one_ledger_refuse_and_name_both() -> None:
    views = _Views({"t2": "loom.agent_events", "t1": "loom.agent_events", "b_t": "b.agent_events"})
    with pytest.raises(move_ch.MoveRefused, match=r"of t1, t2 all fold loom's ledger"):
        move_ch.telemetry_database(views, "loom")


_ONE = {"t": "loom.agent_events"}
_TWO = {"t1": "loom.agent_events", "t2": "loom.agent_events"}


@pytest.mark.parametrize(
    ("there", "here", "refused"),
    [
        (_ONE, {}, "this deployment holds no SLI roll-up beside loom"),
        (_TWO, _ONE, "of t1, t2 all fold loom's ledger"),
        (_ONE, _TWO, "of t1, t2 all fold loom's ledger"),
        ({}, _TWO, "of t1, t2 all fold loom's ledger"),
        ({}, {}, None),
        ({}, _ONE, None),
        (_ONE, _ONE, None),
    ],
)
def test_an_absorb_refuses_an_sli_roll_up_it_has_nowhere_to_take_before_any_copy(
    there: dict[str, str], here: dict[str, str], refused: str | None
) -> None:
    from server.cli import instance_absorb as ia

    if refused is None:
        ia._check_roll_ups(_Views(there), "loom", _Views(here), "loom")
        return
    with pytest.raises(ia.AbsorbRefused, match=refused):
        ia._check_roll_ups(_Views(there), "loom", _Views(here), "loom")


class _Statements:
    """A driver that keeps the statements it was sent."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    def query(self, sql: str, **_: Any) -> _Rows:
        self.sent.append(sql)
        return _Rows([])


@pytest.mark.parametrize("schema", ["loom", "team_b"])
def test_a_client_of_the_sli_roll_up_s_database_names_the_schema_s_records(schema: str) -> None:
    """The copy of the roll-up's database records in the schema's `move_partitions`: on a
    client of that database the `loom` alias still names the schema's."""
    driver = _Statements()
    endpoint = move_ch.Endpoint("x", schema, lambda: driver, "server")
    move_ch.recorded(move_ch.connect(move_ch.in_database(endpoint, "telemetry_b")), schema, "m")
    move_ch.connect(move_ch.in_database(endpoint, "telemetry_b")).query("SELECT 1 FROM loom.t")
    assert f"`{schema}`.move_partitions" in driver.sent[0]
    assert driver.sent[1] == f"SELECT 1 FROM {schema}.t"


class _Store:
    """A ClickHouse holding tables of rows in one partition each, read by the copy's
    statements: the part set, the tallies, and a stream that hands the target the rows the
    source holds as it is read."""

    def __init__(self, tables: dict[str, list[tuple[Any, ...]]]) -> None:
        self.tables = tables
        self.parts: dict[str, list[str]] = {t: [f"all_1_1_0_{t}"] for t in tables}
        self.sent: list[str] = []
        self.tallied: list[str] = []
        self.inserts: list[tuple[str, list[list[Any]]]] = []
        self.on_parts: list[Any] = []  # callables run as the part set is read, one a read
        self.feed: Any = None  # the source the target's insert reads, as it streams

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> _Rows:
        if "FROM system.parts" in sql:
            if self.on_parts:
                self.on_parts.pop(0)()
            t = parameters["t"]
            if not self.tables.get(t):
                return _Rows([])
            return _Rows([["all", self.parts[t], len(self.tables[t]), 10, 0, 1]])
        table = re.search(r"FROM `loom`\.`([^`]+)`", sql)
        assert table is not None, sql
        rows = self.tables.get(table.group(1), [])
        self.tallied.append(table.group(1))
        if sql.startswith("SELECT count(), "):
            return _Rows([[len(rows), sum(hash(r) & 0xFFFF for r in rows)]])
        return _Rows([[len(rows)]])

    def command(self, sql: str, parameters: Any = None, settings: Any = None) -> None:
        self.sent.append(sql)
        if sql.startswith("TRUNCATE TABLE"):
            self.tables[sql.split(".")[-1].strip("`")] = []

    def raw_stream(self, sql: str, **_: Any) -> Any:
        return type("S", (), {"read": lambda self, n: b"", "close": lambda self: None})()

    def raw_insert(self, *, table: str, insert_block: Any, **_: Any) -> Any:
        list(insert_block)
        rows = list(self.feed.tables["t"])
        self.tables[table.split(".")[-1].strip("`")] = rows
        return type("Summary", (), {"written_rows": len(rows)})()

    def insert(self, table: str, rows: list[list[Any]], **_: Any) -> None:
        self.inserts.append((table, rows))


def _copy_one(src: _Store, dst: _Store) -> move_ch.TableReport:
    table = Table("t", "MergeTree", (Column("a", "UInt64", ""),), "tuple()")
    clients = type("C", (), {"source": src, "target": dst})()
    dst.feed = src
    tr = move_ch.TableReport("t")
    options = move_ch.CopyOptions("m1", "r1")
    move_ch._copy_partition(
        clients, _endpoint("src"), _endpoint("dst"), table, "all", "_move_r1_t", options, tr
    )
    return tr


def test_a_copy_is_checked_in_staging_and_the_target_s_partition_is_not_read_back() -> None:
    # The target's own refreshable view appends to its table on its schedule, so a read of
    # the target's partition after the replace may hold more than the copy.
    src = _Store({"t": [(1,), (2,), (3,)]})
    dst = _Store({"t": [(9,)] * 5})
    tr = _copy_one(src, dst)
    assert "t" not in dst.tallied
    assert dst.tallied == ["_move_r1_t"]
    assert any("REPLACE PARTITION ID {p:String} FROM `loom`.`_move_r1_t`" in s for s in dst.sent)
    [(_, [record])] = dst.inserts
    read = move_ch.partitions(src, "loom", "t")["all"].parts
    assert record[:5] == ["m1", "t", "all", read, 3]
    assert (tr.partitions, tr.rows) == (1, 3)


def test_a_source_that_changed_while_it_was_read_and_checked_is_read_again() -> None:
    src = _Store({"t": [(1,), (2,)]})
    dst = _Store({"t": []})

    def appended() -> None:
        # A view of the source folds what it took last, after the stream and the check.
        src.tables["t"].append((3,))
        src.parts["t"] = ["all_1_2_1"]

    src.on_parts = [lambda: None, appended]
    tr = _copy_one(src, dst)
    assert sum(s.startswith("TRUNCATE TABLE") for s in dst.sent) == 2
    [(_, [record])] = dst.inserts
    assert record[4] == 3 and tr.rows == 3


def test_a_staging_copy_that_differs_from_the_source_is_refused_before_the_replace() -> None:
    src = _Store({"t": [(1,), (2,)]})
    dst = _Store({"t": []})

    class Short(_Store):
        def raw_insert(self, *, table: str, insert_block: Any, **_: Any) -> Any:
            list(insert_block)
            self.tables[table.split(".")[-1].strip("`")] = [(1,), (7,)]
            return type("Summary", (), {"written_rows": 2})()

    short = Short({"t": []})
    with pytest.raises(RuntimeError, match="the copy holds 2 rows"):
        _copy_one(src, short)
    assert not any("REPLACE PARTITION" in s for s in short.sent)
    assert short.inserts == [] and dst.inserts == []


def test_a_lite_store_s_running_refreshes_finish_then_every_view_stops() -> None:
    class Engine:
        def __init__(self) -> None:
            self.sent: list[str] = []

        def query(self, sql: str, **_: Any) -> _Rows:
            assert "system.view_refreshes" in sql
            return _Rows([["loom", "agent_cost_rollup_refresh"], ["loom_telemetry", "sli"]])

        def command(self, sql: str, **_: Any) -> None:
            self.sent.append(sql)
            if "agent_cost_rollup_refresh" in sql:
                raise RuntimeError("Code: 1001. the previous refresh failed")

    engine = Engine()
    move_ch.hold_views(engine)
    assert engine.sent == [
        "SYSTEM WAIT VIEW `loom`.`agent_cost_rollup_refresh`",
        "SYSTEM WAIT VIEW `loom_telemetry`.`sli`",
        "SYSTEM STOP VIEWS",
    ]


def test_the_lite_endpoint_holds_the_store_s_views_before_it_hands_out_a_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import chdb

    held: list[Any] = []
    client = object()
    monkeypatch.setattr(chdb, "sync_client", lambda **_: client)
    monkeypatch.setattr(move_ch, "hold_views", held.append)
    assert move_ch.lite_endpoint("/data/lite").driver() is client
    assert held == [client]


class _Refreshes:
    """A stopped server whose views fold what its processes took last after `lagging`
    reads of its refreshes."""

    def __init__(self, lagging: list[list[str]], fail: bool = False) -> None:
        self.lagging = lagging
        self.fail = fail
        self.sent: list[Any] = []

    def query(self, sql: str, parameters: Any = None, **_: Any) -> _Rows:
        if self.fail:
            raise RuntimeError("Code: 497. Not enough privileges")
        self.sent.append((sql, parameters))
        return _Rows([[v] for v in (self.lagging.pop(0) if self.lagging else [])])


def test_a_last_pass_waits_until_the_source_s_roll_ups_fold_what_it_took_last() -> None:
    client = _Refreshes([["agent_cost_rollup_refresh"], ["a"]])
    said: list[str] = []
    slept: list[float] = []
    behind = move_ch.settle_roll_ups(client, "loom", said.append, sleep=slept.append)
    assert behind == [] and len(slept) == 2
    assert said == [
        "  waiting for the source's roll-ups to fold its last rows: agent_cost_rollup_refresh"
    ]
    sql, params = client.sent[0]
    assert "APPEND TO" in sql and "max(heartbeat_at) FROM `loom`.instances" in sql
    assert params == {"dbs": ["loom"], "lag": move_ch.FOLD_LAG_S, "beat": 0}
    # The SLI roll-up's view is waited for beside the schema's, and a last beat in the
    # source's Postgres bounds the wait as one in its ClickHouse does.
    client = _Refreshes([])
    move_ch.settle_roll_ups(
        client, "loom", said.append, telemetry="loom_telemetry", beat_ms=1_700_000_000_000
    )
    assert "last_success_time < fromUnixTimestamp64Milli({beat:Int64})" in client.sent[0][0]
    assert client.sent[0][1] == {
        "dbs": ["loom", "loom_telemetry"],
        "lag": move_ch.FOLD_LAG_S,
        "beat": 1_700_000_000_000,
    }


def test_a_source_s_roll_ups_still_behind_at_the_deadline_are_named_and_the_copy_goes_on() -> None:
    client = _Refreshes([["v"]] * 3)
    assert move_ch.settle_roll_ups(client, "loom", lambda _: None, timeout_s=0) == ["v"]
    said: list[str] = []
    assert move_ch.settle_roll_ups(_Refreshes([], fail=True), "loom", said.append) == []
    assert said[0].startswith("  the source's view refreshes could not be read")


class _Ledger:
    """A stopped server whose ledger's newest row was taken at `newest` (ms) and whose
    ledger roll-ups read the (mark, floor) pairs of `marks`, one read after another, the
    last again."""

    def __init__(self, newest: int, marks: list[dict[str, tuple[int, int]]]) -> None:
        self.newest = newest
        self.marks = marks
        self.sent: list[Any] = []

    def query(self, sql: str, parameters: Any = None, **_: Any) -> _Rows:
        self.sent.append((sql, parameters))
        if "max(ingested_at)" in sql:
            return _Rows([[self.newest]])
        marks = self.marks.pop(0) if len(self.marks) > 1 else self.marks[0]
        return _Rows([[ms for pair in marks.values() for ms in pair]])


class _Clock:
    """Monotonic time that moves only as the wait sleeps."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.now += s


_HOUR = 3_600_000
_MINUTE = 60_000
_COST, _SPEND, _SLI = (
    "agent_cost_rollup_refresh",
    "agent_spend_hourly_refresh",
    "sli_minute_refresh",
)


def _marks(
    cost: int, spend: int, sli: int, floors: tuple[int, int] = (0, 0)
) -> dict[str, tuple[int, int]]:
    """Each view's mark, and the spend and SLI floors (the cost roll-up has none)."""
    return {_COST: (cost, 0), _SPEND: (spend, floors[0]), _SLI: (sli, floors[1])}


def _settle(client: _Ledger, timeout_s: float, **kw: Any) -> tuple[list[str], _Clock, list[str]]:
    clock, said = _Clock(), []
    behind = move_ch.settle_ledger(
        client,
        "loom",
        said.append,
        telemetry="loom_telemetry",
        timeout_s=timeout_s,
        sleep=clock.sleep,
        clock=lambda: clock.now,
        **kw,
    )
    return behind, clock, said


def test_a_last_pass_waits_while_the_ledger_roll_ups_gain_on_the_newest_row() -> None:
    """A refresh folds an hour of rows at most: a view three hours behind takes three,
    each moving the deadline on, and the wait names how far each view trails."""
    newest = 100 * _HOUR
    client = _Ledger(
        newest,
        [
            _marks(newest - 3 * _HOUR, newest, newest - _HOUR),
            _marks(newest - 2 * _HOUR, newest + _MINUTE, newest),
            _marks(newest - _HOUR, newest + 2 * _MINUTE, newest + _MINUTE),
            _marks(newest, newest + 3 * _MINUTE, newest + 2 * _MINUTE),
        ],
    )
    behind, clock, said = _settle(client, 4)
    assert behind == [] and len(clock.slept) == 3
    assert said == [
        "  waiting for the source's ledger roll-ups to fold its last rows: "
        "agent_cost_rollup_refresh (3h 0m behind), sli_minute_refresh (1h 0m behind)"
    ]
    # The newest row is looked for past the lowest mark only, once: the source is stopped.
    newest_reads = [p for sql, p in client.sent if "max(ingested_at)" in sql]
    assert newest_reads == [{"floor": newest - 3 * _HOUR}]
    marks_sql = client.sent[0][0]
    assert "`loom`.agent_cost_rollup_daily" in marks_sql
    assert "`loom_telemetry`.sli_minute" in marks_sql


def test_a_ledger_roll_up_that_stops_gaining_is_named_once_the_wait_runs_out() -> None:
    """The views that caught up write a higher mark each refresh, which is no gain of the
    one still behind: once it stops gaining, the wait runs out."""
    newest = 100 * _HOUR
    reads = [
        _marks(newest - _HOUR + min(i, 39) * _MINUTE, newest + i * _MINUTE, newest + i * _MINUTE)
        for i in range(200)
    ]
    behind, clock, said = _settle(_Ledger(newest, reads), 60)
    assert behind == [_COST]
    # Each gain moved the deadline on: 39 reads gained, then a minute without a gain.
    assert len(clock.slept) == 39 + 60 / move_ch._SETTLE_POLL_S
    # A line a minute while it waits.
    assert said[1:] and all(line.startswith("  still folding: agent_cost") for line in said[1:])
    assert len(said) - 1 == int(clock.now // 60)


def test_a_stalled_roll_up_below_its_floor_runs_the_wait_out_as_the_floor_rises() -> None:
    """A floor rises with the clock, so the spend roll-up's mark, read under it, rises at
    every read while its refresh writes none: only the mark a refresh writes is a gain."""
    newest = 100 * _HOUR
    floor = newest - 25 * _HOUR
    reads = [
        _marks(newest, 0, newest, floors=(floor + i * 5_000, newest - 31 * 24 * _HOUR))
        for i in range(100)
    ]
    behind, clock, _ = _settle(_Ledger(newest, reads), 60)
    assert behind == [_SPEND]
    assert len(clock.slept) == 60 / move_ch._SETTLE_POLL_S


def test_the_ledger_wait_ends_when_the_pass_is_stopped() -> None:
    newest = 100 * _HOUR
    stops = iter([False, False, True])
    behind, clock, _ = _settle(
        _Ledger(newest, [_marks(newest - _HOUR, newest, newest)]), 600, stop=lambda: next(stops)
    )
    assert behind == [_COST] and len(clock.slept) == 2


def test_a_source_without_an_sli_roll_up_waits_on_the_schema_s_ledger_roll_ups_alone() -> None:
    client = _Ledger(0, [{_COST: (5, 0), _SPEND: (5, 0)}])
    assert move_ch.settle_ledger(client, "loom", lambda _: None) == []
    assert "sli_minute" not in client.sent[0][0]
    assert set(move_ch.ledger_marks("loom", None)) == {_COST, _SPEND}


def _landing() -> Any:
    from server.cli import instance_absorb as ia

    source = move_ch.server_endpoint(ServerAddress("h", 8123, "loom", "", False, "team_a"))
    return ia._Landing(
        ("src", source), ("dst", source), ["acme"], "absorb:d:*", None, None, None,  # type: ignore[arg-type]
        ia._Telemetry("team_a_telemetry", "loom_telemetry"),
    )  # fmt: skip


def test_an_absorb_refuses_a_last_pass_whose_ledger_roll_ups_stay_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.cli import instance_absorb as ia

    seen: list[Any] = []

    def settle(client: Any, db: str, say: Any, *, telemetry: str | None, stop: Any) -> list[str]:
        seen.append((client, db, telemetry, stop()))
        return [_COST]

    monkeypatch.setattr(move_ch, "settle_ledger", settle)
    monkeypatch.setattr(move_ch, "settle_roll_ups", lambda *a, **k: seen.append("roll-ups") or [])
    with pytest.raises(ia.AbsorbRefused, match="agent_cost_rollup_refresh have not folded"):
        _landing()._settle(lambda _: None, lambda: False)
    assert seen == [("src", "team_a", "team_a_telemetry", False)]


def test_an_absorb_stopped_while_it_waits_for_the_roll_ups_ends_to_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.cli import instance_absorb as ia

    monkeypatch.setattr(move_ch, "settle_ledger", lambda *a, **k: [_COST])
    with pytest.raises(ia.AbsorbRefused, match="stopped part way; run it again to resume"):
        _landing()._settle(lambda _: None, lambda: True)


# ---- the Postgres copy -------------------------------------------------------------------


def _pg_tables() -> set[str]:
    text = "\n".join(p.read_text() for p in PG_MIGRATIONS_DIR.glob("*.sql"))
    return set(re.findall(r"CREATE (?:UNLOGGED )?TABLE (?:IF NOT EXISTS )?loom\.(\w+)", text))


def test_the_roll_up_wait_follows_the_appending_views_lag_and_schedule() -> None:
    """`FOLD_LAG_S` is the widest lag an appending view of the schema or of the SLI
    roll-up's database leaves to a later refresh, and `SETTLE_S` covers it and one refresh:
    a migration that widens a lag or slows a schedule fails here, as the last pass would
    stop waiting too soon."""
    lags: list[int] = []
    schedules: set[str] = set()
    views: set[str] = set()
    for stmt in re.split(r";\s*\n", schema_text()):
        m = re.search(
            r"CREATE MATERIALIZED VIEW (?:IF NOT EXISTS )?(loom(?:_telemetry)?\.\S+)\s+"
            r"REFRESH (EVERY [^\n]*?) APPEND TO",
            stmt,
        )
        if m:
            views.add(m.group(1))
            schedules.add(m.group(2))
            lags += [int(n) for n in re.findall(r"toIntervalSecond\((\d+)\)", stmt)]
    assert "loom_telemetry.sli_minute_refresh" in views
    assert lags and max(lags) == move_ch.FOLD_LAG_S
    assert schedules == {"EVERY 1 MINUTE"}
    assert move_ch.SETTLE_S >= move_ch.FOLD_LAG_S + 60


def test_every_postgres_table_left_out_exists() -> None:
    pg_tables = _pg_tables()
    assert not set(move_pg.NOT_COPIED) - pg_tables - {"pg_migrations"}
    assert not set(move_pg.CELL_TABLES) - pg_tables


def test_a_referenced_table_is_copied_in_an_earlier_round() -> None:
    refs = {"deliveries": {"revisions"}, "items": {"ledger"}, "parts": {"jobs"}}
    rounds = move_pg.levels(["deliveries", "revisions", "items", "ledger", "jobs", "parts"], refs)
    assert rounds == [["jobs", "ledger", "revisions"], ["deliveries", "items", "parts"]]


def test_a_reference_to_a_table_not_copied_orders_nothing() -> None:
    assert move_pg.levels(["a"], {"a": {"leases"}}) == [["a"]]


def test_a_foreign_key_cycle_is_refused() -> None:
    with pytest.raises(MoveRefused, match="cycle"):
        move_pg.levels(["a", "b"], {"a": {"b"}, "b": {"a"}})


def test_the_postgres_schemas_must_hold_the_same_columns() -> None:
    def t(name: str, *cols: str) -> move_pg.PgTable:
        return move_pg.PgTable(name, False, cols, False)

    source: dict[str, Any] = {
        "a": t("a", "x", "y"),
        "b": t("b", "x"),
        "leases": t("leases", "k"),
        "cell_first": t("cell_first", "k"),
    }
    problems = move_pg.check_columns(source, {"a": t("a", "x")})
    assert problems == [
        "a: columns differ (source only ['y'], target only [])",
        "b: not on the target (migrate it to this build)",
    ]


# ---- the records each store keeps --------------------------------------------------------


class _Recorder:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[list[Any]], list[str]]] = []

    def insert(
        self, table: str, rows: list[list[Any]], *, column_names: list[str], **_: Any
    ) -> None:
        self.inserts.append((table, rows, column_names))


def _columns(table: str) -> list[str]:
    return re.findall(r"^    `(\w+)` ", ddl(table), re.M)


def test_a_move_record_writes_every_column_of_loom_deployment_moves() -> None:
    client = _Recorder()
    source, target = _side(dm.LITE), _side(dm.POSTGRES, "b", pg="postgres://u:secret@db/loom")
    started = dm.datetime.now(dm.UTC)
    dm._write_move(
        client,
        "loom",
        move_id="m1",
        role="target",
        source=source,
        target=target,
        state="copying",
        started=started,
    )
    [(table, [row], names)] = client.inserts
    assert table == "loom.deployment_moves"
    assert names == _columns("deployment_moves")
    written = dict(zip(names, row, strict=True))
    assert (written["move_id"], written["role"], written["state"]) == ("m1", "target", "copying")
    assert (written["from_shape"], written["to_shape"]) == (dm.LITE, dm.POSTGRES)
    assert written["started_at"] == started and "secret" not in written["target"]


@pytest.mark.parametrize(
    ("database", "options", "name"),
    [
        ("loom", move_ch.CopyOptions("m1", "r"), "memory"),
        # The SLI roll-up's database is recorded in the schema's records, under its alias.
        (
            "telemetry_b",
            move_ch.CopyOptions("m1", "r", records="loom", alias="loom_telemetry"),
            "loom_telemetry.memory",
        ),
    ],
)
def test_a_copied_partition_record_writes_every_column_of_loom_move_partitions(
    database: str, options: move_ch.CopyOptions, name: str
) -> None:
    client = _Recorder()
    part = Partition("202612", "abc", 7, 100)
    target = move_ch.Endpoint("x", database, lambda: None, "server")
    move_ch._record(client, target, options, "memory", part, move_ch.Tally(7, 42))
    [(table, [row], names)] = client.inserts
    assert table == "loom.move_partitions"
    assert names == _columns("move_partitions")
    assert dict(zip(names, row[:-1], strict=False)) == {
        "move_id": "m1",
        "table_name": name,
        "partition_id": "202612",
        "source_parts": "abc",
        "rows": 7,
        "checksum": 42,
    }


class _MoveStore:
    """A store's `loom.deployment_moves`: what the move and the release read, and what
    they write, kept in order."""

    def __init__(self, *rows: dict[str, Any]) -> None:
        self.rows = [dict(_MOVE_ROW, **r) for r in rows]
        self.inserts: list[dict[str, Any]] = []
        self.insert_settings: list[dict[str, Any] | None] = []

    def query(self, sql: str, parameters: Any = None) -> Any:
        from server.identity.store.deployment_moves import MOVE_COLUMNS

        found = [r for r in self.rows if r["role"] == "source" and r["state"] == "moved"]
        assert "role = 'source' AND state = 'moved'" in sql
        return type("R", (), {"result_rows": [tuple(r[c] for c in MOVE_COLUMNS) for r in found]})

    def insert(
        self,
        table: str,
        rows: list[list[Any]],
        *,
        column_names: list[str],
        settings: dict[str, Any] | None = None,
    ) -> None:
        self.inserts.extend(dict(zip(column_names, r, strict=True)) for r in rows)
        self.insert_settings.append(settings)


_MOVE_ROW = {
    "move_id": "m1",
    "source": "",
    "target": "ClickHouse https://default@new:8443/loom",
    "from_shape": dm.CLICKHOUSE,
    "to_shape": dm.CLICKHOUSE,
    "started_at": dm.datetime(2000, 1, 1, tzinfo=dm.UTC),
    "updated_at": dm.datetime(2000, 1, 1, tzinfo=dm.UTC),
    "actor": "process:cli:op",
}


def _stores(
    monkeypatch: pytest.MonkeyPatch, source: dm.Side, there: _MoveStore, here: _MoveStore
) -> None:
    by_host = {source.clickhouse.describe: there}
    monkeypatch.setattr(dm.move_ch, "connect", lambda ep: by_host.get(ep.describe, here))
    monkeypatch.setattr(dm, "_moves", lambda client, database: [dict(r) for r in client.rows])


def test_a_move_refuses_a_source_whose_sli_roll_up_is_ambiguous_before_it_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source, target = _side(dm.CLICKHOUSE, "a"), _side(dm.CLICKHOUSE, "b")
    views = _Views(_TWO)
    by_host = {source.clickhouse.describe: views}
    monkeypatch.setattr(dm.move_ch, "connect", lambda ep: by_host.get(ep.describe, _MoveStore()))
    monkeypatch.setattr(dm, "_moves", lambda client, database: [])
    monkeypatch.setattr(dm, "source_side", lambda: source)
    monkeypatch.setattr(dm, "target_side", lambda args, src: target)
    monkeypatch.setattr(dm, "check_version", lambda side: None)
    monkeypatch.setattr(dm, "_check_targets", lambda *a: None)
    monkeypatch.setattr(dm, "_check_stopped", lambda side: None)
    prepared: list[Any] = []
    monkeypatch.setattr(dm, "_prepare_targets", lambda *a: prepared.append(a))
    args = type("Args", (), {"apply": True, "allow_live": False})()
    with pytest.raises(MoveRefused, match="of t1, t2 all fold loom's ledger"):
        dm._move(args)
    assert prepared == []


def test_a_move_refuses_a_target_whose_sli_roll_up_is_ambiguous_before_the_first_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The target's migrations ran first, so its roll-ups are read once they did: before
    the move's record or any row is written there."""
    source, target = _side(dm.CLICKHOUSE, "a"), _side(dm.CLICKHOUSE, "b")
    by_host = {source.clickhouse.describe: _Views(_ONE), target.clickhouse.describe: _Views(_TWO)}
    monkeypatch.setattr(dm.move_ch, "connect", lambda ep: by_host[ep.describe])
    monkeypatch.setattr(dm, "_moves", lambda client, database: [])
    monkeypatch.setattr(dm, "source_side", lambda: source)
    monkeypatch.setattr(dm, "target_side", lambda args, src: target)
    monkeypatch.setattr(dm, "check_version", lambda side: None)
    monkeypatch.setattr(dm, "_check_targets", lambda *a: None)
    monkeypatch.setattr(dm, "_check_stopped", lambda side: None)
    done: list[str] = []
    monkeypatch.setattr(dm, "_prepare_targets", lambda *a: done.append("prepared"))
    monkeypatch.setattr(dm, "_write_move", lambda *a, **k: done.append("recorded"))
    monkeypatch.setattr(dm, "_copy_clickhouse", lambda *a: done.append("copied"))
    args = type("Args", (), {"apply": True, "allow_live": False})()
    with pytest.raises(MoveRefused, match="of t1, t2 all fold loom's ledger"):
        dm._move(args)
    assert done == ["prepared"]


def test_a_move_s_plan_marks_an_ambiguous_sli_roll_up_as_a_refusal(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    source, target = _side(dm.CLICKHOUSE, "a"), _side(dm.CLICKHOUSE, "b")
    monkeypatch.setattr(dm.move_ch, "connect", lambda ep: _Views(_TWO))
    monkeypatch.setattr(dm.move_ch, "inventory", lambda client, db: {})
    monkeypatch.setattr(dm, "_source_size", lambda client, db, names: (0, 0))
    args = type("Args", (), {"apply": False, "allow_live": False})()
    dm._print_plan(source, target, dm.steps_for(source, target), args)
    out = capsys.readouterr().out
    assert (
        "    3. ✗ copy every ClickHouse table: the SLI roll-ups of t1, t2 all fold loom's "
        "ledger: drop `sli_minute_refresh` in each database LOOM_CH_TELEMETRY_DATABASE does "
        "not name; --apply refuses"
    ) in out
    assert "could not be read" not in out


def test_a_pre_copy_plan_lists_only_what_the_pre_copy_runs(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`--allow-live` stops after the ClickHouse copy: its plan names no Postgres copy, no
    authority switch and no first boot step, which the run without it takes."""

    def unread(ep: Any) -> Any:
        raise OSError("down")

    monkeypatch.setattr(dm.move_ch, "connect", unread)
    live = type("Args", (), {"apply": False, "allow_live": True})()
    for source, target in [
        (_side(dm.CLICKHOUSE, "a"), _side(dm.POSTGRES, "b", "postgres://t")),
        (_side(dm.POSTGRES, "a", "postgres://s"), _side(dm.POSTGRES, "b", "postgres://t")),
    ]:
        dm._print_plan(source, target, dm.steps_for(source, target), live)
        out = capsys.readouterr().out
        assert out.splitlines()[1:] == [
            "    1. prepare the target ClickHouse: loom ch-setup and this build's migrations",
            "    2. copy every ClickHouse table (the source could not be read: down)",
            "    3. prepare the target Postgres: this build's migrations",
            "    4. stop: a pre-copy pass, which the run without --allow-live completes",
        ]


def test_a_move_that_keeps_the_clickhouse_refuses_a_pre_copy_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A move to Postgres on the deployment's own ClickHouse copies no ClickHouse table, so
    `--allow-live` would record a pass that copied nothing: it refuses before the plan."""
    source, target = _side(dm.CLICKHOUSE, "a"), _side(dm.POSTGRES, "a", "postgres://t")
    monkeypatch.setattr(dm, "source_side", lambda: source)
    monkeypatch.setattr(dm, "target_side", lambda args, src: target)
    monkeypatch.setattr(dm, "check_version", lambda side: None)
    args = type("Args", (), {"apply": False, "allow_live": True})()
    with pytest.raises(MoveRefused, match="this move keeps the ClickHouse"):
        dm._move(args)


def test_the_settings_after_a_move_clear_the_source_s_second_compute(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`LOOM_CH_ANALYST_HOST` names a compute on the source's storage: after a move to
    another ClickHouse the settings say to clear it, and on the same ClickHouse they keep
    it."""
    monkeypatch.setattr(settings, "ch_analyst_host", "compute-2.source")
    source = _side(dm.CLICKHOUSE, "a")
    for target, named in [
        (_side(dm.CLICKHOUSE, "b"), True),
        (_side(dm.POSTGRES, "a", "pg"), False),
    ]:
        dm._print_next(source, target, dm.steps_for(source, target))
        line = "  LOOM_CH_ANALYST_HOST=<empty, or a second compute on the target's storage>"
        assert (line in capsys.readouterr().out.splitlines()) is named


def test_the_settings_after_a_move_name_the_release_the_source_takes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A moved source refuses to serve its copy: the release named after a move from a Lite
    directory runs under Lite, with the Lite package's command and the `loom` CLI's, on that
    directory; after a server's under its own settings."""
    target = _side(dm.CLICKHOUSE, "b")
    monkeypatch.setattr(settings, "chdb_path", "~/.loom/lite")
    lite = "--move --release-source"
    for source, release in (
        (_side(dm.LITE), f"`clickhouse-loom-lite {lite}` (`loom lite {lite}` with the `loom` CLI)"),
        (_side(dm.CLICKHOUSE, "a"), "`loom deployment move --release-source`"),
    ):
        dm._print_next(source, target, dm.steps_for(source, target))
        assert f"{release} lets it serve again" in capsys.readouterr().out
    # A directory other than the default, which a release without `--path` would miss.
    data = tmp_path / "team lite"
    monkeypatch.setattr(settings, "chdb_path", str(data))
    dm._print_next(_side(dm.LITE), target, dm.steps_for(_side(dm.LITE), target))
    path = shlex.quote(str(data.resolve()))
    pathed = f"--move --path {path} --release-source"
    assert f"`clickhouse-loom-lite {pathed}` (`loom lite {pathed}`" in capsys.readouterr().out
    assert lite_command.lite_flags("~/.loom/lite") == ""


def test_a_lite_directory_moved_without_its_settings_is_named_in_the_lite_move(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`loom deployment move` refuses a Lite source run outside Loom Lite, whose settings and
    root secret are in the directory, and names the Lite move of that directory, `--path`
    included, which a directory set in a settings file needs: `loom lite` reads `--path`."""
    data = tmp_path / "team lite"
    monkeypatch.setattr(settings, "chdb_path", str(data))
    monkeypatch.setattr(dm, "source_side", lambda: _side(dm.LITE))
    monkeypatch.setattr(type(settings), "jwt_secret_is_dev_default", lambda self: True)
    monkeypatch.delenv(dm.PG_DSN_ENV, raising=False)
    path = f"--move --path {shlex.quote(str(data.resolve()))}"
    # A move that names a target Postgres is named as the Lite move to ClickHouse and
    # Postgres, which it asked for.
    for dsn, to in (
        (None, "--to-clickhouse URL"),
        ("postgres://pg/loom", "--to-clickhouse URL --to-postgres DSN"),
    ):
        with pytest.raises(dm.MoveRefused) as refused:
            dm._sides(argparse.Namespace(to_postgres=dsn))
        move = f"{path} {to}"
        assert f"with `clickhouse-loom-lite {move}` (`loom lite {move}` with the `loom` CLI)" in (
            str(refused.value)
        )


def test_a_lite_directory_on_windows_is_named_in_double_quotes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """cmd.exe passes single quotes through as part of an argument, so on Windows a
    directory with a space in its name is named in double quotes."""
    data = tmp_path / "team lite"
    monkeypatch.setattr(lite_command.sys, "platform", "win32")
    assert lite_command.lite_flags(str(data)) == f' --path "{data}"'


def test_a_rerun_after_the_target_recorded_the_move_writes_the_source_s_record_alone(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    source, target = _side(dm.CLICKHOUSE, "a"), _side(dm.CLICKHOUSE, "b")
    there = _MoveStore()
    here = _MoveStore({"role": "target", "state": "moved", "source": source.describe()})
    _stores(monkeypatch, source, there, here)
    monkeypatch.setattr(dm, "source_side", lambda: source)
    monkeypatch.setattr(dm, "target_side", lambda args, src: target)
    monkeypatch.setattr(dm, "check_version", lambda side: None)
    args = type("Args", (), {"apply": True, "allow_live": False})()
    assert dm._move(args) == 0
    (fence,) = there.inserts
    assert (fence["move_id"], fence["role"], fence["state"]) == ("m1", "source", "moved")
    assert here.inserts == []  # nothing copied again: the target refuses another deployment
    assert "the source's record is written now" in capsys.readouterr().out


def test_a_source_released_or_fenced_since_is_left_as_it_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source, target = _side(dm.CLICKHOUSE, "a"), _side(dm.CLICKHOUSE, "b")
    here = _MoveStore({"role": "target", "state": "moved", "source": source.describe()})
    for state in ("moved", "released"):
        _stores(monkeypatch, source, _MoveStore({"role": "source", "state": state}), here)
        assert dm._unfenced(here, target, source) is None


def test_a_release_keeps_where_the_move_went_and_when(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = _side(dm.CLICKHOUSE, "a")
    there = _MoveStore({"role": "source", "state": "moved", "source": source.describe()})
    _stores(monkeypatch, source, there, _MoveStore())
    monkeypatch.setattr(dm, "source_side", lambda: source)
    assert dm._release_source() == 0
    (released,) = there.inserts
    assert released["state"] == "released"
    # Written before it says so: the next boot reads the row.
    assert there.insert_settings == [{"async_insert": 0}]
    for kept in ("move_id", "target", "from_shape", "to_shape", "started_at"):
        assert released[kept] == there.rows[0][kept]
    assert released["updated_at"] > there.rows[0]["updated_at"]


class _Moves:
    """A store's `loom.deployment_moves` as the boot's check reads it: a row, none, or a
    store migrated before the table existed."""

    def __init__(self, answer: dict[str, Any] | None | Exception) -> None:
        self.answer = answer

    async def query_one(self, sql: str) -> dict[str, Any] | None:
        assert "role = 'source' AND state = 'moved'" in sql
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def test_a_boot_refuses_stores_moved_away_from_and_names_where_they_went(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    moved = _Moves({"target": "ClickHouse https://default@new:8443/loom", "updated_at": "now"})
    with pytest.raises(RuntimeError, match="moved to ClickHouse https://default@new:8443/loom"):
        asyncio.run(boot.refuse_moved_away(moved))
    # The release that lets the copy serve again: a Lite directory's runs under Lite.
    lite = moved_away.lite_release(settings.chdb_path)
    for storage, release in (("clickhouse", moved_away.RELEASE), ("chdb", lite)):
        monkeypatch.setattr(settings, "storage", storage)
        assert f"run {release} to serve" in str(asyncio.run(moved_away.moved_refusal(moved)))
    assert "`clickhouse-loom-lite --move --release-source" in lite
    for serving in (_Moves(None), _Moves(Exception("Code: 60. Unknown table"))):
        asyncio.run(boot.refuse_moved_away(serving))
    with pytest.raises(Exception, match="Code: 241"):
        asyncio.run(moved_away.moved_refusal(_Moves(Exception("Code: 241. Memory limit"))))


# ---- the scenario the gate seeds and verifies --------------------------------------------


class _Deployment(deployment_scenario.Api):
    """A deployment that keeps what the scenario writes in each org and namespace: a memory
    under its key with its versions, every other write as it was sent, which each listing,
    search and other read answers."""

    def __init__(self) -> None:
        super().__init__("http://loom.test", "")
        self.memories: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        self.written: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self._ids = itertools.count(1)

    def call(self, op: str, body: dict[str, Any], *, timeout: float = 60) -> Any:
        if op == "memory.update_by_id":
            [row] = [r for r in self.memories.values() if r["memory_id"] == body["memory_id"]]
            row["versions"].append(body["value"])
            return {}
        scope = (body["org"], body["namespace"])
        key = (*scope, body.get("agent", ""), body.get("memory_key", ""))
        if op in ("memory.set", "memory.pin"):
            row = self.memories.setdefault(
                key, {"memory_id": f"m{next(self._ids)}", "versions": []}
            )
            row["versions"].append(body["value"])
            return {"memory_id": row["memory_id"]}
        if op == "memory.delete":
            del self.memories[key]
            return {}
        if op in ("memory.get", "memory.history"):
            if key not in self.memories:
                return {"found": False}
            row = self.memories[key]
            versions = row["versions"] if op == "memory.history" else row["versions"][-1:]
            return {"memory_id": row["memory_id"], "versions": versions}
        if op.endswith((".get", ".list", ".search")):
            held = [r["versions"][-1] for k, r in self.memories.items() if k[:2] == scope]
            return {"results": [*held, *self.written.get(scope, [])]}
        self.written.setdefault(scope, []).append(body)
        return {"run_id": f"r{next(self._ids)}", "task_id": f"t{next(self._ids)}"}

    def download(self, base: dict[str, str], source_uri: str) -> bytes | None:
        """The original file `knowledge.add` sent with the document."""
        for body in self.written.get((base["org"], base["namespace"]), []):
            if body.get("source_uri") == source_uri and "original_bytes_b64" in body:
                return base64.b64decode(body["original_bytes_b64"])
        return None

    def rename_org(self, old: str, new: str) -> None:
        """Every row of org `old` under org `new`, as a merge that renames the org."""
        self.memories = {
            (new if k[0] == old else k[0], *k[1:]): r for k, r in self.memories.items()
        }
        self.written = {(new if k[0] == old else k[0], k[1]): r for k, r in self.written.items()}


def _seeded() -> tuple[_Deployment, dict[str, Any]]:
    deployment = _Deployment()
    expected = deployment_scenario.seed(
        deployment, org="acme", tag="a", namespaces=["team"], owner="owner@example.com"
    )
    return deployment, expected


def test_the_scenario_reads_back_every_seeded_item_under_the_org_a_merge_renamed() -> None:
    deployment, expected = _seeded()
    deployment.rename_org("acme", "merged")
    report = deployment_scenario.Report()
    deployment_scenario.verify(deployment, expected, {"acme": "merged"}, report)
    # Four memories, the deleted one, the history, the pinned one, two searches, the
    # refusal, the document and its original file, the grant, the run, the task, the
    # conversation, the procedure and a write after the change.
    assert (report.failures, report.passed) == ([], 18)


def test_a_merged_org_is_checked_for_what_a_merge_carries_alone() -> None:
    deployment, expected = _seeded()
    deployment.rename_org("acme", "merged")
    for row in deployment.memories.values():
        del row["versions"][:-1]  # the merge lands each memory's live version alone
    report = deployment_scenario.Report()
    deployment_scenario.verify(deployment, expected, {"acme": "merged"}, report, merged=True)
    # The eighteen checks but the grant, the run, the task, the conversation and the
    # procedure, which a merge leaves behind.
    assert (report.failures, report.passed) == ([], 13)
    report = deployment_scenario.Report()
    deployment_scenario.verify(deployment, expected, {"acme": "merged"}, report)
    assert report.failures == ["merged/team (a): memory history of fact-a-0 keeps its revisions"]


def test_the_scenario_names_a_lost_value_and_an_undone_delete() -> None:
    deployment, expected = _seeded()
    deployment.memories["acme", "team", "agent-a", "fact-a-2"]["versions"] = ["another value"]
    undone = expected["namespaces"]["team"]["memories"]["fact-a-1"].replace("a1x", "a4x")
    deployment.memories["acme", "team", "agent-a", "fact-a-4"] = {
        "memory_id": "m0",
        "versions": [undone],
    }
    report = deployment_scenario.Report()
    deployment_scenario.verify(deployment, expected, {}, report)
    assert report.failures == [
        "acme/team (a): memory fact-a-2 reads its last value",
        "acme/team (a): deleted memory fact-a-4 stays deleted",
    ]


def test_a_source_still_serves_while_a_process_beats_in_its_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority a process beats in Postgres, not in the ClickHouse
    process table, so the stop check reads both; a ClickHouse source reads no Postgres."""
    monkeypatch.setattr(dm.move_ch, "connect", lambda ep: None)
    monkeypatch.setattr(dm.move_ch, "live_processes", lambda client, database, window: [])
    read: list[str] = []

    def on_postgres(source: dm.Side, work: Any) -> Any:
        read.append(source.pg_dsn)
        return [("h1", "blue", "abc")]

    monkeypatch.setattr(dm, "_on_postgres", on_postgres)
    with pytest.raises(MoveRefused, match=r"the source still serves.*h1 \(blue, abc\)"):
        dm._check_stopped(_side(dm.POSTGRES, pg="postgresql://source/loom"))
    assert read == ["postgresql://source/loom"]
    dm._check_stopped(_side(dm.CLICKHOUSE))
    assert read == ["postgresql://source/loom"]


def test_the_clickhouse_stop_check_reads_the_processes_beating_in_the_window() -> None:
    """One read of the source's process table serves the move and the absorb: rows not
    stopped, beating within the window, sent in milliseconds."""
    sent: list[tuple[str, Any]] = []

    class Client:
        def query(self, sql: str, parameters: Any = None) -> Any:
            sent.append((sql, parameters))
            return SimpleNamespace(result_rows=[("h1", "blue", "abc")])

    assert move_ch.live_processes(Client(), "lo`om", 7.5) == [("h1", "blue", "abc")]
    ((sql, params),) = sent
    assert "FROM `lo``om`.instances WHERE stopped = 0" in sql
    assert "heartbeat_at > now64(3) - toIntervalMillisecond({w:UInt64})" in sql
    assert params == {"w": 7500}


def test_the_roll_ups_wait_past_the_source_s_last_postgres_beat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the source's processes last beat in its Postgres: the
    move and the absorb hand that beat to the roll-ups' wait, and a ClickHouse source 0."""
    import argparse
    import dataclasses

    seen: list[int] = []

    class Waited(Exception):
        pass

    def settle(*args: Any, beat_ms: int = -1, **kwargs: Any) -> list[str]:
        seen.append(beat_ms)
        raise Waited

    monkeypatch.setattr(move_ch, "settle_roll_ups", settle)
    monkeypatch.setattr(move_ch, "settle_ledger", lambda *a, **k: [])
    monkeypatch.setattr(dm.move_ch, "connect", lambda ep: None)
    monkeypatch.setattr(dm.move_ch, "telemetry_database", lambda client, db: None)
    monkeypatch.setattr(dm, "_on_postgres", lambda source, work: 1_700_000_000_000)
    args = argparse.Namespace(allow_live=False)
    for source in (_side(dm.POSTGRES, pg="postgresql://source/loom"), _side(dm.CLICKHOUSE)):
        with pytest.raises(Waited):
            dm._copy_clickhouse(source, _side(dm.POSTGRES, "b", pg="p"), "m", args)

    class Side:
        def last_beat_ms(self) -> int:
            return 1_600_000_000_000

    for side in (Side(), None):
        with pytest.raises(Waited):
            dataclasses.replace(_landing(), side=side)._settle(lambda _: None, lambda: False)
    assert seen == [1_700_000_000_000, 0, 1_600_000_000_000, 0]


class _RepackConn:
    """A target Postgres whose pg_repack extension answers `versions`, or raises `error`."""

    def __init__(self, versions: tuple[str, str] | None, error: Exception | None = None) -> None:
        self.versions, self.error, self.closed = versions, error, False

    async def fetchrow(self, sql: str) -> dict[str, str]:
        from server.core.key_rewrite import VERSIONS

        assert sql == VERSIONS
        if self.error is not None:
            raise self.error
        assert self.versions is not None
        return {"lib": self.versions[0], "sql": self.versions[1]}

    async def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize(
    ("versions", "refusal"),
    [
        (("1.5.3", "1.5.3"), ""),
        (None, "its pg_repack extension cannot be read"),
        (("1.5.3", "1.5.2"), "its pg_repack library is 1.5.3 and its SQL extension 1.5.2"),
    ],
    ids=["ready", "no-extension", "versions-differ"],
)
def test_a_move_to_postgres_refuses_a_target_whose_pg_repack_cannot_serve_an_erasure(
    versions: tuple[str, str] | None, refusal: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority an erasure rewrites the key partition with pg_repack, so
    a target without the extension, or with its library and SQL at two versions, would serve
    and fail every such erasure: the move refuses before it writes, and closes its
    connection whatever the read answers."""
    import asyncpg

    missing = asyncpg.InvalidSchemaNameError('schema "repack" does not exist')
    conn = _RepackConn(versions, error=None if versions else missing)

    async def connect(dsn: str, password: str | None = None) -> _RepackConn:
        assert dsn == "postgres://target"
        return conn

    async def held(dsn: str, tables: tuple[str, ...]) -> dict[str, int]:
        return {}

    monkeypatch.setattr(dm.move_pg, "connect", connect)
    monkeypatch.setattr(dm.move_pg, "held_rows", held)
    source = _side(dm.CLICKHOUSE, "a")
    target = _side(dm.POSTGRES, "a", pg="postgres://target")
    steps = dm.steps_for(source, target)
    assert steps.switch_authority
    if refusal:
        with pytest.raises(MoveRefused, match=re.escape(refusal)) as refused:
            dm._check_targets(object(), target, steps)
        assert "CREATE EXTENSION pg_repack" in str(refused.value)
    else:
        dm._check_targets(object(), target, steps)
    assert conn.closed
