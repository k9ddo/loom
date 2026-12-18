"""`loom instance absorb` between two deployments under the Postgres authority: each
Postgres table of an org is copied, drained first, left behind or derived again, and the
copy lands before the identity tables, so nobody of the orgs signs in to a half copy
(server/cli/consolidate_pg.py)."""

from __future__ import annotations

import re
from typing import Any

import pytest

from server.cli import absorb_objects, move_ch
from server.cli import consolidate_ch as cc
from server.cli import consolidate_pg as cp
from server.cli.secrets import PG_SEALED
from server.code.domain.index import scip_jobs
from server.erasure.store import org_scope
from server.identity.domain import transfer_jobs
from tests.unit._pg_tables import migrated_sql


def _pg_org_tables() -> dict[str, str]:
    """Each Postgres table with an `org` column: its body."""
    return {
        name: body
        for name, body in re.findall(
            r"CREATE (?:UNLOGGED )?TABLE IF NOT EXISTS loom\.(\w+) \((.*?)\n\)[^;\n]*;",
            migrated_sql(),
            re.S,
        )
        if re.search(r"^\s*org ", body, re.M)
    }


def test_every_org_table_of_postgres_has_one_absorb_class() -> None:
    classes = [set(cp.CARRIED), set(cp.DRAINED), set(cp.LEFT_BEHIND), set(cp.REBUILT)]
    erased = {t.table for t in org_scope.PG_ORG_BATCHES} | set(org_scope.PG_ORG_KEPT)
    erased |= {org_scope.PG_ORG_PUBLISHED}
    assert set().union(*classes) == {t.removeprefix("loom.") for t in erased}
    assert set().union(*classes) == set(_pg_org_tables())
    assert sum(len(c) for c in classes) == len(set().union(*classes)), "a table has two classes"
    for reason in [*cp.DRAINED.values(), *cp.LEFT_BEHIND.values(), *cp.REBUILT.values()]:
        assert len(reason) >= 20, reason


def test_what_refuses_the_last_pass_reads_columns_its_table_has() -> None:
    bodies = _pg_org_tables()
    keywords = {"true", "not", "and", "is", "null", "in"}
    for table, (cond, what) in cp.OWED.items():
        assert table in bodies, table
        words = set(re.findall(r"[a-z_]+", re.sub(r"'[^']*'", "", cond.lower()))) - keywords
        for column in words:
            assert re.search(rf"^\s*{column} ", bodies[table], re.M), f"{table}.{column}"
        assert what


def test_every_trigger_on_a_carried_table_is_known() -> None:
    sql = migrated_sql()
    found = set(re.findall(r"CREATE TRIGGER (\w+)\s+[^;]*?\bON loom\.(\w+)", sql, re.S))
    on_carried = {name for name, table in found if table in cp.CARRIED}
    assert on_carried == set(cp.KNOWN_TRIGGERS)


def test_the_job_kinds_left_behind_are_the_ones_whose_bytes_stay_at_the_source() -> None:
    assert set(cp.LEFT_JOB_KINDS) == {transfer_jobs.KIND, scip_jobs.KIND}
    assert "kind <> ALL($2)" in cp.where("jobs")
    for child in ("job_users", "job_memories", "job_part_hashes"):
        assert cp.where(child).startswith("org = ANY($1) AND (org, job_id) IN")
        assert re.search(r"FOREIGN KEY \(org, job_id\) REFERENCES loom\.jobs", migrated_sql())
    assert cp.where("tasks") == "org = ANY($1)"


def test_the_tables_whose_rows_name_a_bucket_object_are_the_ones_that_can() -> None:
    named = {t for t, body in _pg_org_tables().items() if re.search(r"^\s*location ", body, re.M)}
    assert named == set(absorb_objects.PG_TABLES)


def test_every_sealed_carried_column_is_sealed_again() -> None:
    carried = {t.removeprefix("loom.") for t, *_ in PG_SEALED} & cp.CARRIED
    assert set(cp.sealed_columns()) == carried == {"org_oidc_connections"}
    assert cp.sealed_columns()["org_oidc_connections"] == (
        "client_secret_sealed",
        "org_oidc_connections.client_secret",
    )


def test_a_source_that_owes_its_clickhouse_says_how_to_drain_it() -> None:
    text = cp._owed_text({"revisions not yet in its ClickHouse (memory_deliveries)": 3})
    assert "3 revisions not yet in its ClickHouse" in text
    assert "workers alone" in text


class _Rows:
    """A source Postgres for the resealing copy: its rows, and what the target took."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.copied: list[tuple[Any, ...]] = []

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        return self.rows

    async def copy_records_to_table(self, table: str, **kw: Any) -> None:
        self.copied.extend(kw["records"])


@pytest.mark.parametrize("secret", [True, False])
async def test_a_sign_in_connection_whose_secret_cannot_be_sealed_again_lands_disabled(
    secret: bool,
) -> None:
    table = cp.PgTable(
        "org_oidc_connections", False, ("org", "client_secret_sealed", "enabled"), False
    )
    src = _Rows([{"org": "globex", "client_secret_sealed": "sealed-there", "enabled": True}])
    reseal = (lambda purpose, enc: f"sealed-here:{enc}") if secret else None
    n = await cp._copy_resealed(
        src, src, table, ["globex"], cp.sealed_columns()["org_oidc_connections"], reseal
    )
    assert n == 1
    expected = ("globex", "sealed-here:sealed-there", True) if secret else ("globex", "", False)
    assert src.copied == [expected]


async def test_a_value_the_given_root_does_not_open_refuses_the_copy() -> None:
    table = cp.PgTable("org_oidc_connections", False, ("org", "client_secret_sealed"), False)
    src = _Rows([{"org": "globex", "client_secret_sealed": "sealed-there"}])
    with pytest.raises(move_ch.MoveRefused, match="does not open"):
        await cp._copy_resealed(
            src, src, table, ["globex"], ("client_secret_sealed", "p"), lambda p, e: None
        )


def test_the_postgres_copy_runs_once_before_the_first_identity_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []
    tables = {n: object() for n in ("memory", "tasks", "namespaces", "org_directory")}
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(cc, "org_tables", lambda client, db: tables)
    monkeypatch.setattr(move_ch, "check_columns", lambda source, target: [])
    monkeypatch.setattr(cc, "recorded", lambda client, db, absorb_id: {})
    monkeypatch.setattr(cc, "sealed_columns", dict)

    class Unit:
        def __init__(self, a: Any, src: Any, dst: Any, st: Any, t: Any, sealed: Any) -> None:
            self.name = next(n for n, v in tables.items() if v is t)

        def absorb(self, done: Any, tr: Any) -> None:
            seen.append(self.name)

    monkeypatch.setattr(cc, "_Unit", Unit)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")

    def run(final: bool) -> list[str]:
        seen.clear()
        a = cc.Absorb(endpoint, endpoint, ["globex"], "r", "absorb:d:globex", None, final=final)
        a.before_identity = lambda: seen.append("postgres")
        a.progress = lambda line: None
        cc.absorb_all(a)
        return list(seen)

    assert run(True) == ["memory", "tasks", "postgres", "namespaces", "org_directory"]
    # A pass while the source serves copies neither the identity tables nor Postgres.
    assert run(False) == ["memory", "tasks"]
