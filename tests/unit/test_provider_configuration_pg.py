"""The model provider configurations under the Postgres authority
(`server.insights.store.pg_provider_configuration`): a write applies only above the stored
version and bumps the deployment's `providers` generation in its transaction, with no
ClickHouse statement; the refresh loop reads the rows again only once that generation
moved, and applies and coordinates the rows it holds every pass; until the upgrade's copy
has passed, the migration fence admits the files on the ClickHouse rows and copies them
only once it does; the key rotation reseals the Postgres rows, and refuses before the copy;
and ClickHouse-only sends what it always sent, with no Postgres statement."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from server import boot
from server.auth import keyring, oauth_store
from server.cli import secrets
from server.cli.signing_keys import publish_later
from server.core import mode_steps, pg, pg_code_repos, pg_generations
from server.core.secrets_at_rest import seal, unseal
from server.erasure.domain.scopes import Unfinished
from server.insights.app import provider_barrier, provider_coordinator, provider_runtime
from server.insights.app.provider_rebuild_runner import _checkpoint
from server.insights.store import pg_provider_configuration as pg_pc
from server.insights.store import provider_configuration as store
from server.memory.store import pg_held
from server.settings import settings
from tests.unit.test_runtime_overrides_pg import _bump_sites

ROOT = Path(__file__).resolve().parents[2]
_AT = datetime(2026, 1, 2, 3, 4, 5, 678901)


def _row(state: str = "active", version: int = 10, **changes: Any) -> dict[str, Any]:
    row = {
        "config_id": uuid4(),
        "parent_id": UUID(int=0),
        "state": state,
        "envelope": "sealed",
        "progress": "{}",
        "error_code": "",
        "created_at": _AT,
        "version": version,
    }
    return row | changes


class _Refusing:
    """A ClickHouse client no statement may reach."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a ClickHouse call under Postgres: {name}")


class _Postgres:
    """The table and the generation rows, with every statement logged in order; a
    transaction's statements are logged as one entry."""

    def __init__(self) -> None:
        self.rows: dict[UUID, dict[str, Any]] = {}
        self.generations: dict[tuple[str, str], int] = {}
        self.log: list[Any] = []

    def put(self, row: dict[str, Any]) -> None:
        stored = dict(row, created_at=row["created_at"].replace(tzinfo=UTC))
        self.rows[UUID(str(row["config_id"]))] = stored

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if sql == pg_generations._KIND_OF:
            kind, orgs = args
            self.log.append(("generation", kind))
            return [
                {"org": o, "generation": self.generations[(o, kind)]}
                for o in orgs
                if (o, kind) in self.generations
            ]
        assert sql == pg_pc._ROWS
        self.log.append("rows")
        return sorted((dict(r) for r in self.rows.values()), key=lambda r: -r["version"])

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_Conn]:
        conn = _Conn(self)
        yield conn
        self.log.append(conn.sent)


class _Conn:
    def __init__(self, db: _Postgres) -> None:
        self.db = db
        self.sent: list[tuple[Any, ...]] = []

    async def fetchval(self, sql: str, *args: Any) -> int:
        assert sql == pg_generations._BUMP
        org, kind = args
        self.sent.append(("bump", org, kind))
        generation = self.db.generations.get((org, kind), 0) + 1
        self.db.generations[(org, kind)] = generation
        return generation

    async def execute(self, sql: str, *args: Any) -> str:
        names = store._COLUMNS
        if sql == pg_pc._UPSERT:
            row = dict(zip(names, args, strict=True))
            self.sent.append(("upsert", row["config_id"]))
            old = self.db.rows.get(row["config_id"])
            if old is not None and row["version"] <= old["version"]:
                return "INSERT 0 0"
            self.db.rows[row["config_id"]] = row
            return "INSERT 0 1"
        assert sql == pg_pc._COPY
        added = 0
        for values in zip(*args, strict=True):
            row = dict(zip(names, values, strict=True))
            self.sent.append(("copy", row["config_id"]))
            if row["config_id"] not in self.db.rows:
                self.db.rows[row["config_id"]] = row
                added += 1
        return f"INSERT 0 {added}"


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> _Postgres:
    db = _Postgres()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", db.fetch)
    monkeypatch.setattr(pg, "transaction", db.transaction)
    return db


# -- the store ------------------------------------------------------------------------------


async def test_a_write_stores_the_row_and_bumps_providers_in_one_transaction(
    db: _Postgres,
) -> None:
    row = _row(created_at=datetime.now(UTC))
    await store.write_configuration(row, ch=_Refusing())
    assert db.log == [[("upsert", row["config_id"]), ("bump", "", "providers")]]
    stored = db.rows[row["config_id"]]
    assert stored["envelope"] == "sealed" and stored["version"] == 10


async def test_a_write_at_or_below_the_stored_version_leaves_the_row_and_bumps_nothing(
    db: _Postgres,
) -> None:
    row = _row(version=10)
    await store.write_configuration(row)
    db.log.clear()
    await store.write_configuration({**row, "state": "failed", "version": 9})
    await store.write_configuration({**row, "state": "failed", "version": 10})
    assert db.log == [[("upsert", row["config_id"])], [("upsert", row["config_id"])]]
    assert db.rows[row["config_id"]]["state"] == "active"
    assert db.generations == {("", "providers"): 1}


async def test_the_reads_are_postgres_newest_first_with_naive_utc_times(db: _Postgres) -> None:
    old, new = _row(version=5), _row(state="queued", version=7)
    db.put(old)
    db.put(new)
    got = await store.configurations(ch=_Refusing())
    assert [r["config_id"] for r in got] == [new["config_id"], old["config_id"]]
    assert got[0]["created_at"] == _AT and got[0]["created_at"].tzinfo is None


async def test_a_rebuild_checkpoint_bumps_providers_once_and_never_config(
    db: _Postgres,
) -> None:
    row = _row(state="rebuilding")
    await store.write_configuration(row)
    db.log.clear()
    await _checkpoint(store.write_configuration, row, {"phase": "rebuild"}, "rebuilding")
    assert db.log == [[("upsert", row["config_id"]), ("bump", "", "providers")]]
    assert ("", "config") not in db.generations


def test_only_the_configuration_writes_bump_providers() -> None:
    """A `providers` bump makes every process read the configurations again: their write
    and copy alone take it."""
    providers = {
        site
        for site, args in _bump_sites().items()
        if any("PROVIDERS" in a or "'providers'" in a for a in args)
    }
    assert providers == {
        "server/insights/store/pg_provider_configuration.py::write",
        "server/insights/store/pg_provider_configuration.py::copy_rows",
    }


def test_the_postgres_table_has_the_clickhouse_columns() -> None:
    schema = (ROOT / "schemas/schema.sql").read_text()
    clickhouse = schema.split("CREATE TABLE IF NOT EXISTS loom.provider_configuration\n(\n", 1)[1]
    names = [line.split("`")[1] for line in clickhouse.split("\n)", 1)[0].splitlines()]
    migration = (ROOT / "schemas/pg_migrations/118_provider_configuration.sql").read_text()
    body = migration.split("CREATE TABLE IF NOT EXISTS loom.provider_configuration (", 1)[1]
    columns = [line.split()[0] for line in body.split("\n)", 1)[0].strip().splitlines()]
    assert columns == names == list(store._COLUMNS)
    assert "config_id uuid PRIMARY KEY" in migration


_LIVE = (
    "SELECT config_id, parent_id, state, envelope, progress, error_code, created_at, version "
    "FROM loom.provider_configuration FINAL ORDER BY version DESC"
)


class _ClickHouseTable:
    """The ClickHouse table: its live rows newest first (`_LIVE`) and the copy's page read
    in `config_id` order, each statement logged."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = sorted(rows, key=lambda r: str(r["config_id"]))
        self.sent: list[str] = []
        self.reads: list[Any] = []

    def settle(self, row: dict[str, Any]) -> None:
        """A newer version of a row, as a build writing ClickHouse stores it."""
        self.rows = [r for r in self.rows if r["config_id"] != row["config_id"]] + [row]
        self.rows.sort(key=lambda r: str(r["config_id"]))

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
        self.sent.append(sql)
        assert "system.tables" in sql
        return {"n": 1}

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sent.append(sql)
        if sql == _LIVE:
            return sorted(self.rows, key=lambda r: -r["version"])
        assert "FROM loom.provider_configuration FINAL" in sql and "ORDER BY config_id" in sql
        after = params.get("after")
        assert ("{after:UUID}" in sql) is (after is not None)
        self.reads.append(after)
        found = [r for r in self.rows if after is None or str(r["config_id"]) > after]
        return found[: params["n"]]


async def _run(step: mode_steps.Step, db: _Postgres) -> int:
    """The pages of a step as `mode_steps.run_once` runs them, each in a transaction, the
    cursor through JSON, as a resumed run reads it from `loom.mode_step_passes`."""
    after, copied = None, 0
    while True:
        read = await step.page(after)
        async with db.transaction() as conn:
            if read.insert is not None:
                copied += await read.insert(conn)
        if read.last is None:
            return copied
        after = json.loads(json.dumps(read.last))


async def test_the_copy_takes_every_row_page_by_page_and_bumps_providers(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(store, "_COPY_PAGE", 2)
    rows = [_row(version=v) for v in (1, 2, 3)]
    ch = _ClickHouseTable(rows)
    first = ch.rows[0]
    # A row an earlier pass copied, which the copy leaves as it is.
    db.put({**first, "state": "failed", "version": 9})
    copied = await _run(boot.MODE_STEPS[boot.COPY_PROVIDERS](ch, Unfinished()), db)
    assert copied == 2
    assert db.rows[first["config_id"]]["state"] == "failed"
    assert {r["config_id"] for r in rows} == set(db.rows)
    assert db.rows[ch.rows[2]["config_id"]]["created_at"].tzinfo is UTC
    # A cursor past each full page, and a bump with each page that added a row.
    assert ch.reads == [None, str(ch.rows[1]["config_id"])]
    assert db.generations == {("", "providers"): 2}

    # A page run a second time (the last one may be, after a stop) adds and bumps nothing.
    assert await _run(store.copy_step(ch), db) == 0
    assert db.generations == {("", "providers"): 2}


async def test_a_copy_of_nothing_bumps_nothing(db: _Postgres) -> None:
    assert await _run(store.copy_step(_ClickHouseTable([])), db) == 0
    assert db.generations == {}


# -- the refresh loop -----------------------------------------------------------------------


class _Stop(Exception):
    pass


async def _refresh(
    monkeypatch: pytest.MonkeyPatch, passes: int, write: Any = None
) -> list[list[dict[str, Any]]]:
    """Run `refresh_loop` for `passes` passes, `write` (if any) awaited after the first
    pass; the rows each pass applied, which are those it coordinated."""
    applied: list[list[dict[str, Any]]] = []
    coordinated: list[list[dict[str, Any]]] = []
    left = [passes]

    async def sleep(_s: float) -> None:
        if not left[0]:
            raise _Stop
        left[0] -= 1

    async def load(rows: list[dict[str, Any]]) -> None:
        applied.append(rows)
        if write is not None and len(applied) == 1:
            await write()

    async def coordinate(rows: list[dict[str, Any]]) -> None:
        coordinated.append(rows)

    monkeypatch.setattr(provider_runtime, "asyncio", SimpleNamespace(sleep=sleep))
    monkeypatch.setattr(provider_runtime, "load_active_configuration", load)
    monkeypatch.setattr(provider_coordinator, "coordinate_once", coordinate)
    with pytest.raises(_Stop):
        await provider_runtime.refresh_loop()
    assert coordinated == applied
    return applied


async def test_the_loop_reads_the_rows_once_and_applies_them_every_pass(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    held = _row(state="queued")
    db.put(held)
    applied = await _refresh(monkeypatch, 3)
    assert db.log == [("generation", "providers"), "rows"] + [("generation", "providers")] * 2
    # A setup held back or a drain still running is retried at the next pass on these rows.
    assert len(applied) == 3 and all(rows == applied[0] for rows in applied)
    assert [r["config_id"] for r in applied[0]] == [held["config_id"]]


async def test_a_write_from_another_process_is_read_at_the_next_pass(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.put(_row(version=5))

    async def save() -> None:  # another process's save
        await store.write_configuration(_row(state="queued", version=6))

    applied = await _refresh(monkeypatch, 3, save)
    assert [len(rows) for rows in applied] == [1, 2, 2]
    assert db.log.count("rows") == 2


async def test_a_failed_generation_read_keeps_the_rows_and_retries(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    db.put(_row())
    reads = [0]

    async def flaky(sql: str, *args: Any) -> Any:
        if sql == pg_generations._KIND_OF:
            reads[0] += 1
            if reads[0] == 2:
                raise pg.PostgresUnavailableError("Postgres did not answer")
        return await db.fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", flaky)
    applied = await _refresh(monkeypatch, 3)
    assert len(applied) == 2 and db.log.count("rows") == 1
    assert "retaining last successfully loaded settings" in caplog.text


async def test_clickhouse_only_reads_clickhouse_every_pass_and_no_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _CH:
        sent: list[str] = []

        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            self.sent.append(sql)
            return []

    async def refused(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    for name in ("fetch", "fetchval", "fetchrow", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refused)
    ch = _CH()
    monkeypatch.setattr(store, "_default_client", lambda: ch)
    assert len(await _refresh(monkeypatch, 3)) == 3
    assert ch.sent == [_LIVE] * 3


async def test_clickhouse_only_store_sends_clickhouse_and_no_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    async def refused(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    for name in ("fetch", "fetchval", "fetchrow", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refused)
    client = AsyncMock()
    row = _row()
    await store.write_configuration(row, ch=client)
    await store.configurations(ch=client)
    client.insert.assert_awaited_once_with("loom.provider_configuration", [row])
    client.query_all.assert_awaited_once_with(_LIVE)
    assert await store.generation() is None


# -- the migration fence --------------------------------------------------------------------


@pytest.fixture
def steps(db: _Postgres, monkeypatch: pytest.MonkeyPatch) -> set[str]:
    """The one-time steps passed; `open_steps` and `run_once` log into `db.log`."""
    passed: set[str] = set()

    async def open_steps(names: list[str]) -> list[str]:
        db.log.append(("open_steps", list(names)))
        return [n for n in names if n not in passed]

    async def run_once(name: str, step: mode_steps.Step) -> int:
        db.log.append(("run_once", name))
        copied = await _run(step, db)
        passed.add(name)
        return copied

    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    monkeypatch.setattr(mode_steps, "run_once", run_once)
    return passed


def _failed_change() -> tuple[dict[str, Any], dict[str, Any]]:
    """An active configuration and a change that failed at its `rebuild` step."""
    active = _row(state="active", version=5)
    failed = _row(
        state="failed",
        version=6,
        parent_id=active["config_id"],
        progress=json.dumps({"phase": "rebuild"}),
        error_code="rebuild_failed",
    )
    return active, failed


async def test_the_fence_reads_clickhouse_and_copies_once_it_admits(
    db: _Postgres, steps: set[str]
) -> None:
    ch = _ClickHouseTable([_row()])
    assert await boot._admit(ch, discard_failed=False) is None
    assert ch.sent[0] == _LIVE
    assert db.log[0] == ("open_steps", [boot.COPY_PROVIDERS])
    assert db.log[1] == ("run_once", boot.COPY_PROVIDERS)
    assert set(db.rows) == {r["config_id"] for r in ch.rows}
    # Once the step passed, the fence reads Postgres alone.
    db.log.clear()
    ch.sent.clear()
    assert await boot._admit(ch, discard_failed=False) is None
    assert db.log == [("open_steps", [boot.COPY_PROVIDERS]), "rows"]
    assert ch.sent == []


async def test_a_refused_fence_copies_nothing_and_admits_once_clickhouse_settled_the_change(
    db: _Postgres, steps: set[str]
) -> None:
    """The release's first `loom migrate` under a change pending in ClickHouse: the files
    are refused with nothing copied, the build that started the change settles it in
    ClickHouse, and the next migrate copies the settled rows."""
    active, failed = _failed_change()
    ch = _ClickHouseTable([active, {**failed, "state": "rebuilding"}])
    with pytest.raises(RuntimeError) as refused:
        await boot._admit(ch, discard_failed=True)
    assert str(refused.value) == boot.MIGRATIONS_REFUSED
    assert db.rows == {} and db.generations == {} and steps == set()
    ch.settle({**failed, "state": "active", "progress": "{}", "version": 7})
    assert await boot._admit(ch, discard_failed=False) is None
    assert db.rows[failed["config_id"]]["state"] == "active"
    assert db.rows[failed["config_id"]]["version"] == 7
    assert steps == {boot.COPY_PROVIDERS}


async def test_a_failed_change_refuses_and_the_discard_flag_copies_it_for_the_discard(
    db: _Postgres, steps: set[str]
) -> None:
    active, failed = _failed_change()
    ch = _ClickHouseTable([active, failed])
    with pytest.raises(RuntimeError) as refused:
        await boot._admit(ch, discard_failed=False)
    assert str(refused.value) == boot.MIGRATIONS_REFUSED + boot.DISCARDABLE
    assert db.rows == {}
    # `--discard-failed-model-change` lets it through and copies it, for the discard after
    # the files to find it in Postgres.
    found = await boot._admit(ch, discard_failed=True)
    assert found is not None and found["config_id"] == failed["config_id"]
    assert db.rows[failed["config_id"]]["state"] == "failed"
    assert db.log.count(("run_once", boot.COPY_PROVIDERS)) == 1


async def test_the_boot_check_refuses_before_enrolling_and_copies_nothing(
    db: _Postgres, steps: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    enrolled: list[Any] = []

    async def enroll(ch: Any) -> None:
        enrolled.append(ch)

    monkeypatch.setattr(provider_barrier, "enroll_before_migrations", enroll)
    active, failed = _failed_change()
    ch = _ClickHouseTable([active, {**failed, "state": "rebuilding"}])
    with pytest.raises(RuntimeError, match="A model change is pending"):
        await boot.run_fenced_boot_migrations(
            ch, lambda _files: 0, enabled=True, pending=lambda: ["999_new.sql"]
        )
    assert enrolled == []
    assert ("run_once", boot.COPY_PROVIDERS) not in db.log and db.rows == {}


async def test_clickhouse_only_fence_reads_clickhouse_and_sends_no_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def refused(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    for name in ("fetch", "fetchval", "fetchrow", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refused)
    monkeypatch.setattr(mode_steps, "open_steps", refused)
    monkeypatch.setattr(mode_steps, "run_once", refused)
    active, failed = _failed_change()
    ch = _ClickHouseTable([active, failed])
    found = await boot._admit(ch, discard_failed=True)
    assert found is not None and found["config_id"] == failed["config_id"]
    assert ch.sent == [_LIVE]


# -- the key rotation -----------------------------------------------------------------------


async def test_the_reseal_rewrites_the_postgres_envelope_and_the_recipe_views_alone(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret-long-enough-to-seal-with")
    envelope = seal("model-provider-configuration", '{"setup": 1}')
    views = seal("provider-rebuild-views", "[]")
    progress = json.dumps(
        {"phase": "rebuild", "recipe": {"fingerprint": "f", "views": views}, "cursor": 3},
        sort_keys=True,
    )
    monkeypatch.setattr(settings, "jwt_secret_previous", settings.jwt_secret)
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret-long-enough-to-seal-with")
    config_id = uuid4()
    written: list[tuple[str, list[tuple[str, ...]]]] = []

    class _Page:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "FROM loom.provider_configuration" not in sql:
                return []
            return [{"config_id": str(config_id), "envelope": envelope, "progress": progress}]

        async def executemany(self, sql: str, args: list[tuple[str, ...]]) -> None:
            written.append((sql, list(args)))

    @asynccontextmanager
    async def transaction() -> AsyncIterator[_Page]:
        yield _Page()

    async def no_held_writes(*, dry_run: bool, limit: int) -> tuple[int, list[str]]:
        return 0, []

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg_held, "reseal_signing", no_held_writes)
    counts, lost = await secrets.reseal_postgres(dry_run=False)
    assert counts["loom.provider_configuration.envelope"] == 1
    assert counts["loom.provider_configuration.progress"] == 1 and lost == {}
    (envelope_sql, [(key, new_envelope, read)]), (progress_sql, [change]) = written
    assert "SET envelope = $2 WHERE config_id::text = $1 AND envelope = $3" in envelope_sql
    assert (key, read) == (str(config_id), envelope)
    assert "SET progress = $2" in progress_sql and change[0] == str(config_id)
    new_views = json.loads(change[1])["recipe"]["views"]
    # Every other byte of the progress stays as it was.
    assert change[1] == progress.replace(views, new_views) and change[2] == progress
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    assert unseal("model-provider-configuration", new_envelope) == '{"setup": 1}'
    assert unseal("provider-rebuild-views", new_views) == "[]"


class _ResealClickHouse:
    """The ClickHouse reads of a reseal, each logged; no row anywhere."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    async def query_one(self, sql: str, params: Any = None) -> None:
        return None

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sent.append(sql)
        return []


async def test_the_reseal_reads_no_clickhouse_configuration_under_postgres(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Once copied, the ClickHouse rows are a copy nothing reads: resealing them would
    count values that no process opens."""
    assert "loom.provider_configuration" in secrets._IN_POSTGRES

    async def skip(table: str, *args: Any, **kwargs: Any) -> tuple[int, list[str]] | None:
        return None

    async def no_root(kid: str) -> str:
        return ""

    monkeypatch.setattr(secrets, "_reseal_registry", skip)
    monkeypatch.setattr("server.auth.pg_keyring.root_record", no_root)
    # The repository registry's head was copied, as a boot leaves it.
    monkeypatch.setattr(mode_steps, "_passed", {pg_code_repos.STEP})
    monkeypatch.setattr(secrets, "_LEASED", {})
    ch = _ResealClickHouse()
    await secrets.reseal_all(ch, dry_run=True)
    assert ch.sent and not [sql for sql in ch.sent if "provider_configuration" in sql]
    # The pending-change check reads Postgres.
    assert db.log == ["rows"]

    monkeypatch.setattr(pg, "enabled", lambda: False)
    db.log.clear()
    ch.sent.clear()
    await secrets.reseal_all(ch, dry_run=True)
    assert [sql for sql in ch.sent if "loom.provider_configuration" in sql] == [
        _LIVE,
        "SELECT * FROM loom.provider_configuration FINAL WHERE envelope != ''",
        "SELECT * FROM loom.provider_configuration FINAL WHERE progress != ''",
    ]
    assert db.log == []


@pytest.mark.parametrize(("dry_run", "check"), [(True, False), (False, True), (False, False)])
def test_the_reseal_and_its_check_refuse_before_the_copy_with_the_publish_advice(
    db: _Postgres,
    steps: set[str],
    dry_run: bool,
    check: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Until the copy passed, ClickHouse holds the only rows, which the reseal skips. The
    publish hook of the upgrade that copies runs `--dry-run` before any process of the new
    build copied: it refuses at once, with no wait and no ClickHouse read, and says to
    publish the root change with a later upgrade."""
    import argparse
    import asyncio

    async def no_wait(seconds: float) -> None:
        raise AssertionError("waited before refusing")

    steps |= {keyring.STEP, oauth_store.STEP}
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    monkeypatch.setattr(secrets.asyncio, "sleep", no_wait)
    ch = _Refusing()
    monkeypatch.setattr(secrets, "run_connected", lambda go, **_: asyncio.run(go(ch)))
    assert secrets._cmd_reseal(argparse.Namespace(dry_run=dry_run, check=check)) == 1
    advice = publish_later("the model provider configurations")
    assert capsys.readouterr().err == f"✗ {advice}\n"
    assert db.log == [
        ("open_steps", [keyring.STEP]),
        ("open_steps", [oauth_store.STEP]),
        ("open_steps", [boot.COPY_PROVIDERS]),
    ]


def test_a_clickhouse_only_reseal_reads_no_copy_step(monkeypatch: pytest.MonkeyPatch) -> None:
    import argparse
    import asyncio

    async def refused(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    async def nothing(*args: Any, **kwargs: Any) -> Any:
        return {}, {}, True

    async def none_in_flight(ch: Any) -> tuple[int, int]:
        return 0, 0

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(mode_steps, "open_steps", refused)
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    monkeypatch.setattr(secrets, "reseal_all", nothing)
    monkeypatch.setattr(secrets, "in_flight", none_in_flight)
    monkeypatch.setattr(secrets, "run_connected", lambda go, **_: asyncio.run(go(object())))
    assert secrets._cmd_reseal(argparse.Namespace(dry_run=True, check=False)) == 0
