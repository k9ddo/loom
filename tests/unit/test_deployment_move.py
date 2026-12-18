"""`loom deployment move`'s pure parts: the direction a move may take, its steps, the
target URL, the database its clients name, the tables each copy leaves out, the row hashes
and the Postgres copy order (server/cli/deployment_move.py, move_ch.py, move_pg.py), and the
scenario its gate seeds and verifies (scripts/gates/deployment_scenario.py). CH-free."""

from __future__ import annotations

import asyncio
import base64
import itertools
import re
from typing import Any

import pytest

from scripts.gates import deployment_scenario
from server import boot
from server.cli import deployment_move as dm
from server.cli import move_ch, move_pg
from server.cli.move_ch import Column, MoveRefused, Partition, ServerAddress, Table
from server.core import moved_away
from server.core.paths import PG_MIGRATIONS_DIR
from server.settings import settings
from tests.unit.schema_ddl import ddl, tables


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


def test_a_url_of_another_scheme_is_refused_without_its_password() -> None:
    with pytest.raises(MoveRefused) as e:
        move_ch.parse_clickhouse_url("tcp://loom:hunter2@host:9000")
    assert "hunter2" not in str(e.value)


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
    env = dm._target_env(target, "postgres")
    assert "LOOM_CHDB_PATH" not in env
    assert env["LOOM_STORAGE"] == "clickhouse"
    assert (env["LOOM_CH_HOST"], env["LOOM_CH_PORT"], env["LOOM_CH_SECURE"]) == (
        "t.cloud",
        "8443",
        "true",
    )
    assert env["LOOM_PG_DSN"] == "postgres://target"
    assert "LOOM_PG_DSN" not in dm._target_env(target, "clickhouse")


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
            rows = [(n, "ReplacingMergeTree", "") for n in self.names]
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


# ---- the Postgres copy -------------------------------------------------------------------


def _pg_tables() -> set[str]:
    text = "\n".join(p.read_text() for p in PG_MIGRATIONS_DIR.glob("*.sql"))
    return set(re.findall(r"CREATE (?:UNLOGGED )?TABLE (?:IF NOT EXISTS )?loom\.(\w+)", text))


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


def test_a_copied_partition_record_writes_every_column_of_loom_move_partitions() -> None:
    client = _Recorder()
    part = Partition("202612", "abc", 7, 100)
    move_ch._record(client, "loom", "m1", "memory", part, move_ch.Tally(7, 42))
    [(table, [row], names)] = client.inserts
    assert table == "loom.move_partitions"
    assert names == _columns("move_partitions")
    assert dict(zip(names, row[:-1], strict=False)) == {
        "move_id": "m1",
        "table_name": "memory",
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

    def query(self, sql: str, parameters: Any = None) -> Any:
        from server.identity.store.deployment_moves import MOVE_COLUMNS

        found = [r for r in self.rows if r["role"] == "source" and r["state"] == "moved"]
        assert "role = 'source' AND state = 'moved'" in sql
        return type("R", (), {"result_rows": [tuple(r[c] for c in MOVE_COLUMNS) for r in found]})

    def insert(
        self, table: str, rows: list[list[Any]], *, column_names: list[str], **_: Any
    ) -> None:
        self.inserts.extend(dict(zip(column_names, r, strict=True)) for r in rows)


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


def test_a_boot_refuses_stores_moved_away_from_and_names_where_they_went() -> None:
    moved = _Moves({"target": "ClickHouse https://default@new:8443/loom", "updated_at": "now"})
    with pytest.raises(RuntimeError, match="moved to ClickHouse https://default@new:8443/loom"):
        asyncio.run(boot.refuse_moved_away(moved))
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
