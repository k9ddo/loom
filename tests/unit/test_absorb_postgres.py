"""`loom instance absorb` between two deployments under the Postgres authority: each
Postgres table of an org is copied, drained first, left behind or derived again, and the
copy lands before the identity tables, so nobody of the orgs signs in to a half copy
(server/cli/consolidate_pg.py)."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli import absorb_objects, instance_absorb, move_ch
from server.cli import consolidate_ch as cc
from server.cli import consolidate_pg as cp
from server.cli.secrets import PG_SEALED, SEALED
from server.code.domain.index import paths_jobs, scip_jobs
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
    assert set(cp.LEFT_JOB_KINDS) == {transfer_jobs.KIND, scip_jobs.KIND, paths_jobs.KIND}
    assert "kind <> ALL($2)" in cp.where("jobs")
    # Every table whose rows hang off a job stays or goes with it.
    children = {t for t, body in _pg_org_tables().items() if "REFERENCES loom.jobs" in body}
    assert children == set(cp._JOB_CHILDREN)
    for child in children:
        assert cp.where(child).startswith("org = ANY($1) AND (org, job_id) IN")
    assert cp.where("tasks") == "org = ANY($1)"


def test_the_tables_whose_rows_name_a_bucket_object_are_the_ones_that_can() -> None:
    named = {t for t, body in _pg_org_tables().items() if re.search(r"^\s*location ", body, re.M)}
    assert named == set(absorb_objects.PG_TABLES)


def test_the_state_this_deployment_s_workers_write_is_carried_over_by_its_key() -> None:
    tables = _pg_org_tables()
    for table, key in cp.WORKER_STATE.items():
        assert table in cp.CARRIED
        assert re.search(rf"PRIMARY KEY \({', '.join(key)}\)", tables[table]), table


async def test_what_finds_an_earlier_copy_reads_no_state_this_deployment_s_workers_write() -> None:
    asked: list[str] = []

    class Conn:
        async def fetchval(self, sql: str, *args: object) -> int:
            asked.append(sql)
            return 0

    assert await cp.held(Conn(), ["acme"]) == {}
    assert len(asked) == len(cp.CARRIED - cp.WORKER_STATE.keys())
    assert not [sql for sql in asked for table in cp.WORKER_STATE if f'"{table}"' in sql]
    assert [sql for sql in asked if '"namespaces"' in sql]  # the names are quoted so


def test_every_sealed_carried_column_is_sealed_again() -> None:
    """The Postgres registry's sealed columns, and those of the ClickHouse registry's tables
    the Postgres authority holds in Postgres, each a column of its carried table there."""
    sealed = cp.sealed_columns()
    in_pg = {t.removeprefix("loom.") for t, *_ in PG_SEALED}
    in_ch = {t.removeprefix("loom.") for t, _c, path, *_ in SEALED if not path}
    assert set(sealed) == (in_pg | in_ch) & cp.CARRIED
    # A value sealed at a JSON path inside a column is not sealed again: no carried table
    # holds one, or the copy would land it sealed under the source's root.
    at_path = {t for t, _k, _c, path, *_ in PG_SEALED if path}
    at_path |= {t for t, _c, path, *_ in SEALED if path}
    assert not {t.removeprefix("loom.") for t in at_path} & cp.CARRIED
    assert set(sealed) == {
        "org_oidc_connections",
        "code_repos",
        "knowledge_sources",
        "knowledge_source_push",
    }
    bodies = _pg_org_tables()
    for table, columns in sealed.items():
        for column in columns:
            assert re.search(rf"^\s*{column} ", bodies[table], re.M), f"{table}.{column}"
    assert sealed["org_oidc_connections"] == {
        "client_secret_sealed": "org_oidc_connections.client_secret"
    }
    assert sealed["knowledge_sources"] == {
        "credential_enc": "knowledge_sources.credential",
        "secret_enc": "knowledge_sources.secret",
        "approval_enc": "knowledge_crawl.approval",
    }
    # cleared, as the ClickHouse copy clears it: the source is approved again here
    assert ("knowledge_sources", "approval_enc") in cc.CLEARED


def test_a_bot_lands_under_a_name_no_other_org_holds_here_and_never_with_platform_admin() -> None:
    assert cp.where(cc.BOTS) == "org = ANY($1) AND NOT platform_admin AND name <> ALL($2)"
    assert cp._args(cc.BOTS, ["globex"], ["deployer"]) == (["globex"], ["deployer"])
    assert cp._args(cc.BOTS, ["globex"]) == (["globex"], [])  # the plan's and held's reads
    assert cp._tally_sql(cp.PgTable(cc.BOTS, False, ("org", "name"), False), set()).endswith(
        "WHERE org = ANY($1) AND NOT platform_admin AND name <> ALL($2)"
    )


async def test_the_names_held_here_are_other_orgs_bots() -> None:
    class Here:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            assert sql == (
                'SELECT DISTINCT name FROM "loom"."machine_identities" WHERE org <> ALL($1)'
            )
            assert args == (["globex"],)
            return [{"name": "deployer"}]

    assert await cp.held_bots(Here(), ["globex"]) == ["deployer"]


async def test_each_org_whose_repositories_landed_is_marked_changed_here() -> None:
    """The source's change seqs mean nothing here: a process whose cursor is past them
    would never read the copied repositories."""

    class Here:
        def __init__(self) -> None:
            self.sent: list[tuple[str, tuple[Any, ...]]] = []

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            assert "FROM loom.code_repos WHERE org = ANY($1)" in sql and args == (["a", "b"],)
            return [{"org": "a"}]

        async def execute(self, sql: str, *args: Any) -> None:
            self.sent.append((sql, args))

    here = Here()
    await cp._rebuild(here, ["a", "b"])
    lock, mark = here.sent
    assert "pg_advisory_xact_lock" in lock[0]
    assert "nextval('loom.code_repos_change_seq')" in mark[0] and mark[1] == ("a",)


async def test_the_security_mirror_owed_counts_every_org_and_the_rest_the_absorbed() -> None:
    """An org whose first namespace the source's ClickHouse has not received is not in the
    absorb's list: its mirror delivery still holds the last pass back."""

    class Source:
        def __init__(self) -> None:
            self.asked: dict[str, str] = {}

        async def fetchval(self, sql: str, *args: Any) -> int:
            table = sql.split('"loom".', 1)[1].split()[0].strip('"')
            self.asked[table] = sql
            # Each statement is sent the arguments it reads and no more, as Postgres asks.
            assert args == (() if "$1" not in sql else (["globex"],))
            return 2 if table == "mirror_deliveries" else 0

    src = Source()
    assert await cp.owed(src, ["globex"]) == {
        "security mirror rows not yet in its ClickHouse (mirror_deliveries)": 2
    }
    assert "WHERE true AND true" in src.asked["mirror_deliveries"]
    assert all(
        "org = ANY($1)" in sql for table, sql in src.asked.items() if table != "mirror_deliveries"
    )


async def test_the_orgs_of_a_postgres_source_are_its_postgres_namespaces() -> None:
    class Source:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            assert sql.startswith("SELECT DISTINCT org FROM loom.namespaces")
            assert args == (["", "-", "*"],)
            return [{"org": "acme"}, {"org": "globex"}]

    assert await cp.source_orgs(Source()) == ["acme", "globex"]


def test_a_source_that_owes_its_clickhouse_says_how_to_drain_it() -> None:
    text = cp.owed_text({"revisions not yet in its ClickHouse (memory_deliveries)": 3})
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
            src, src, table, ["globex"], {"client_secret_sealed": "p"}, lambda p, e: None
        )


async def test_a_connection_without_a_secret_lands_as_it_was() -> None:
    table = cp.PgTable(
        "org_oidc_connections", False, ("org", "client_secret_sealed", "enabled"), False
    )
    src = _Rows([{"org": "globex", "client_secret_sealed": "", "enabled": True}])
    sealed = cp.sealed_columns()["org_oidc_connections"]
    assert await cp._copy_resealed(src, src, table, ["globex"], sealed, None) == 1
    assert src.copied == [("globex", "", True)]


@pytest.mark.parametrize("secret", [True, False])
async def test_a_document_source_lands_resealed_with_its_crawl_approval_cleared(
    secret: bool,
) -> None:
    cols = ("org", "credential_enc", "secret_enc", "approval_enc", "url")
    table = cp.PgTable("knowledge_sources", False, cols, False)
    src = _Rows(
        [
            {
                "org": "globex",
                "credential_enc": "cred-there",
                "secret_enc": "",
                "approval_enc": "approval-there",
                "url": "https://docs.example.com",
            }
        ]
    )
    reseal = (lambda purpose, enc: f"here:{purpose}:{enc}") if secret else None
    sealed = cp.sealed_columns()["knowledge_sources"]
    assert await cp._copy_resealed(src, src, table, ["globex"], sealed, reseal) == 1
    cred = "here:knowledge_sources.credential:cred-there" if secret else ""
    assert src.copied == [("globex", cred, "", "", "https://docs.example.com")]


def test_the_postgres_copy_runs_once_before_the_first_identity_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []
    names = ("memory", "tasks", "document_blobs", "blob_uploads", "namespaces", "org_directory")
    tables = {n: object() for n in names}
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(cc, "org_tables", lambda client, db: tables)
    monkeypatch.setattr(move_ch, "check_columns", lambda source, target, alias: [])
    monkeypatch.setattr(cc, "recorded", lambda client, db, absorb_id: {})
    monkeypatch.setattr(cc, "sealed_columns", dict)
    monkeypatch.setattr(move_ch, "appended_tables", lambda client, db: frozenset())

    class Unit:
        def __init__(self, a: Any, src: Any, dst: Any, st: Any, t: Any, sealed: Any) -> None:
            self.name = next(n for n, v in tables.items() if v is t)

        def absorb(self, done: Any, tr: Any) -> None:
            seen.append(self.name)

    monkeypatch.setattr(cc, "_Unit", Unit)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")

    def run(final: bool, after_copy: frozenset[str] = frozenset()) -> list[str]:
        seen.clear()
        a = cc.Absorb(endpoint, endpoint, ["globex"], "r", "absorb:d:globex", None, final=final)
        a.commit = lambda: seen.append("postgres")
        a.after_copy = after_copy
        a.progress = lambda line: None
        cc.absorb_all(a)
        return list(seen)

    identity = ["namespaces", "org_directory"]
    content = ["blob_uploads", "document_blobs", "memory", "tasks"]
    assert run(True) == [*content, "postgres", *identity]
    # A pass while the source serves copies neither the identity tables nor Postgres.
    assert run(False) == content
    # The originals' rows land after the Postgres copy, whose catalog names them, and in
    # the last pass alone: this deployment's blob GC deletes a bytes row no catalog row
    # names. The identity tables land first, right after the copy that admits the orgs.
    late = frozenset(absorb_objects.CH_TABLES)
    assert run(True, late) == ["memory", "tasks", "postgres", *identity, *sorted(late)]
    assert run(False, late) == ["memory", "tasks"]


def test_the_units_after_the_postgres_copy_take_the_absorb_as_committed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The Postgres side's copy marks the absorb committed once it returns, so every unit
    after it in the pass takes the path that deletes no row of the orgs here."""
    tables = {n: object() for n in ("memory", "namespaces")}
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(cc, "org_tables", lambda client, db: tables)
    monkeypatch.setattr(move_ch, "check_columns", lambda source, target, alias: [])
    monkeypatch.setattr(cc, "recorded", lambda client, db, absorb_id: {})
    monkeypatch.setattr(cc, "sealed_columns", dict)
    monkeypatch.setattr(move_ch, "appended_tables", lambda client, db: frozenset())
    seen: list[tuple[str, bool]] = []

    class Unit:
        def __init__(self, a: Any, src: Any, dst: Any, st: Any, t: Any, sealed: Any) -> None:
            self.a, self.name = a, next(n for n, v in tables.items() if v is t)

        def absorb(self, done: Any, tr: Any) -> None:
            seen.append((self.name, self.a.committed))

    async def absorb_postgres(*args: Any, **kw: Any) -> SimpleNamespace:
        return SimpleNamespace(copied_before=True, rows=3)

    monkeypatch.setattr(cc, "_Unit", Unit)
    monkeypatch.setattr(cp, "absorb_postgres", absorb_postgres)
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    a = cc.Absorb(endpoint, endpoint, ["globex"], "r", "absorb:d:globex", None, final=True)
    side = instance_absorb._PgSide("postgres://loom@there/loom", None, "postgres://here/loom")
    a.commit = lambda: side.copy(a, None)
    a.progress = lambda line: None
    cc.absorb_all(a)
    assert seen == [("memory", False), ("namespaces", True)]


@pytest.mark.parametrize("postgres", [False, True])
def test_a_pass_under_the_postgres_authority_lands_the_originals_after_its_copy(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    from server.cli import instance_absorb as ia

    seen: list[Any] = []
    monkeypatch.setattr(ia, "_record_move", lambda client, db, row, say: None)
    monkeypatch.setattr(ia._Landing, "_track_orgs", lambda self, done, committed, say: None)
    monkeypatch.setattr(absorb_objects, "here", lambda: None)
    monkeypatch.setattr(cc, "absorb_all", lambda a: seen.append(a) or cc.AbsorbReport())
    monkeypatch.setattr(
        cc, "absorb_telemetry", lambda a, roll_ups: seen.append(("sli", roll_ups)) or None
    )
    endpoint = move_ch.Endpoint("x", "loom", lambda: None, "server")
    landing = ia._Landing(
        there=(object(), endpoint),
        here=(object(), endpoint),
        orgs=["globex"],
        absorb_id="absorb:d:globex",
        landed=None,
        side=object() if postgres else None,  # type: ignore[arg-type]
        fence=object(),  # type: ignore[arg-type]
        telemetry=ia._Telemetry("team_telemetry", "loom_telemetry"),
    )
    request = ia.Request(clickhouse="http://source:8123", live=True, dry_run=False)
    lines: list[str] = []
    landing.run(request, {}, {}, lines.append, lambda: False)
    # The SLI roll-up first, in a pass while the source serves too.
    sli, a = seen
    assert sli == ("sli", ("team_telemetry", "loom_telemetry"))
    assert a.after_copy == (frozenset(absorb_objects.CH_TABLES) if postgres else frozenset())
    # Run before the identity tables: the Postgres copy, or with ClickHouse alone the copy
    # of the orgs' token revocations.
    assert a.commit is not None
    waits = "Postgres, the originals' rows, accounts" if postgres else "accounts"
    held = "bots, grants and sign-in links wait for the last run, with the source stopped"
    assert lines[-1] == f"  {waits}, {held}"
    if not postgres:
        from server.cli import absorb_revocations

        monkeypatch.setattr(absorb_revocations, "carry_ch", lambda *args: 2)
        a.commit()
        assert lines[-1] == "  ✓ revoked_tokens: 2 revocation(s) of the orgs and their bots"


@pytest.mark.parametrize("postgres", [False, True])
def test_the_plan_of_a_pass_while_the_source_serves_marks_what_waits_for_the_last_run(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    from server.cli import instance_absorb as ia

    names = ("memory", "document_blobs", "namespaces")
    sli = "team_telemetry"
    monkeypatch.setattr(
        cc,
        "org_tables",
        lambda client, db: {"sli_minute": None} if db == sli else dict.fromkeys(names),
    )
    monkeypatch.setattr(cc, "org_tally", lambda client, db, table, orgs, part: (2, 0))
    monkeypatch.setattr(cc, "sealed_columns", dict)
    monkeypatch.setattr(move_ch, "appended_tables", lambda client, db: frozenset())
    lines: list[str] = []
    request = ia.Request(clickhouse="http://source:8123", live=True, source_root="root")
    source = move_ch.Endpoint("team", "loom", lambda: None, "server")
    ia._plan(None, source, ["globex"], request, False, lines.append, sli=sli, postgres=postgres)
    last = " (with the last run)"
    accounts = f"  namespaces: 2 rows{last}"
    if postgres:  # the originals land after the accounts, the Postgres copy before both
        expected = ["  memory: 2 rows", accounts, f"  document_blobs: 2 rows{last}"]
    else:
        expected = ["  document_blobs: 2 rows", "  memory: 2 rows", accounts]
    # The SLI roll-up first, under its alias, in every pass.
    assert lines[1:6] == ["  loom_telemetry.sli_minute: 2 rows", *expected, "  8 rows in all"]
    # A later pass replaces the orgs' rows in each unit it copies again, a token's included.
    assert lines[-2:] == [
        "  until the last run lands, use no token for these orgs here: each pass replaces",
        "  their rows in the partitions it copies again, rows such a token wrote included",
    ]
    lines.clear()
    stopped = ia.Request(clickhouse="http://source:8123", source_root="root")
    ia._plan(None, source, ["globex"], stopped, False, lines.append, sli=sli, postgres=postgres)
    assert not any("use no token" in line for line in lines)


class _StepsConn:
    """A Postgres connection that answers the first boot's step records: the steps passed,
    and whether the thread and saved-message copies ended."""

    def __init__(self, passed: set[str], threads: bool, saved: bool) -> None:
        self.passed, self.threads, self.saved = passed, threads, saved

    async def fetch(self, sql: str, steps: list[str]) -> list[dict[str, str]]:
        return [{"step": s} for s in steps if s in self.passed]

    async def fetchval(self, sql: str) -> bool:
        return self.threads if "threads_backfill" in sql else self.saved


def test_the_first_boot_s_open_steps_are_read_on_the_postgres_named() -> None:
    """An absorb reads the source's step records on its connection, not this deployment's
    pool: every step passed and both copies ended is none open, and each one missing is
    named in the order the boot runs them."""
    import asyncio

    from server import boot
    from server.cli._ch import open_mode_steps
    from server.knowledge.app import saved_boot, threads_boot

    steps = list(boot.MODE_STEPS)
    done = _StepsConn(set(steps), threads=True, saved=True)
    assert asyncio.run(open_mode_steps(done)) == []
    half = _StepsConn(set(steps[1:]), threads=False, saved=False)
    assert asyncio.run(open_mode_steps(half)) == [steps[0], threads_boot.STEP, saved_boot.STEP]


def test_an_absorb_reads_each_side_s_first_boot_steps_on_that_side_s_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The source's open steps come from the source's DSN and this deployment's from its
    own, so the refusal names the side whose step is open."""
    from server import boot
    from server.cli import move_pg

    steps = list(boot.MODE_STEPS)
    conns = {
        "postgres://loom@there/loom": _StepsConn(set(steps[1:]), threads=True, saved=True),
        "postgres://here/loom": _StepsConn(set(steps), threads=False, saved=True),
    }

    class _Closing:
        def __init__(self, conn: _StepsConn) -> None:
            self.conn = conn

        async def fetch(self, sql: str, steps: list[str]) -> list[dict[str, str]]:
            return await self.conn.fetch(sql, steps)

        async def fetchval(self, sql: str) -> bool:
            return await self.conn.fetchval(sql)

        async def close(self) -> None:
            pass

    async def connect(dsn: str, password: str | None = None) -> _Closing:
        return _Closing(conns[dsn])

    monkeypatch.setattr(move_pg, "connect", connect)
    side = instance_absorb._PgSide("postgres://loom@there/loom", None, "postgres://here/loom")
    assert side.open_steps() == ([steps[0]], ["threads_copied"])


@pytest.mark.parametrize(
    ("there", "here", "words"),
    [
        (
            ["heads_copied:records"],
            [],
            "the source's Postgres-mode step heads_copied:records has not passed: run this "
            "build's `loom migrate` on the source",
        ),
        (
            [],
            ["threads_copied"],
            "this deployment's Postgres-mode step threads_copied has not passed: run this "
            "build's `loom migrate` here",
        ),
    ],
    ids=["source", "here"],
)
def test_an_absorb_refuses_while_a_first_boot_step_is_open_on_either_side(
    there: list[str], here: list[str], words: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority the copy carries the source's Postgres rows as its
    one-time steps left them, a record head half built say, and this deployment ran its own
    once: the absorb refuses before it reads the orgs while a step is open on either side."""

    def unread(*args: object) -> list[str]:
        raise AssertionError("the orgs were read before the steps were checked")

    monkeypatch.setattr(instance_absorb, "_refuse_this_deployment", lambda request: True)
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(move_ch, "refuse_rebuilding", lambda client, database: None)
    monkeypatch.setattr(instance_absorb, "_source_checks", lambda client, database, pg: "d1")
    monkeypatch.setattr(instance_absorb, "_check_versions", lambda *args: None)
    monkeypatch.setattr(instance_absorb, "_held_there", unread)
    monkeypatch.setattr(instance_absorb._PgSide, "open_steps", lambda self: (there, here))
    request = instance_absorb.Request(
        clickhouse="https://team-a:8443/loom", postgres="postgres://loom@team-a/loom"
    )
    with pytest.raises(instance_absorb.AbsorbRefused, match=re.escape(words)):
        instance_absorb.source_orgs(request)


@pytest.mark.parametrize(
    ("there", "here", "refused"),
    [(False, True, True), (True, True, False), (False, False, False)],
    ids=["source-plain", "both-sealed", "neither-sealed"],
)
def test_an_absorb_refuses_a_source_whose_plain_rows_wait_for_a_seal_already_run_here(
    there: bool, here: bool, refused: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A source `loom migrate` upgraded but no server of this build booted holds memory rows
    stored plain. This deployment's boot ran the seal once, so rows copied plain would stay
    plain here: the absorb refuses before it reads the orgs, naming a boot on the source.
    Where neither side sealed, this deployment's next boot seals what the copy brought."""

    class Past(Exception):
        pass

    def past(*args: object) -> object:
        raise Past

    monkeypatch.setattr(instance_absorb, "_refuse_this_deployment", lambda request: True)
    monkeypatch.setattr(move_ch, "connect", lambda endpoint: object())
    monkeypatch.setattr(move_ch, "refuse_rebuilding", lambda client, database: None)
    monkeypatch.setattr(instance_absorb, "_source_checks", lambda client, database, pg: "d1")
    monkeypatch.setattr(instance_absorb, "_check_versions", lambda *args: None)
    monkeypatch.setattr(instance_absorb, "_check_roll_ups", past)
    monkeypatch.setattr(instance_absorb._PgSide, "open_steps", lambda self: ([], []))
    monkeypatch.setattr(instance_absorb._PgSide, "seal_marks", lambda self: (there, here))
    request = instance_absorb.Request(
        clickhouse="https://team-a:8443/loom", postgres="postgres://loom@team-a/loom"
    )
    if refused:
        with pytest.raises(
            instance_absorb.AbsorbRefused,
            match=re.escape("start a server on the source and wait until it serves"),
        ):
            instance_absorb.source_orgs(request)
    else:
        with pytest.raises(Past):
            instance_absorb.source_orgs(request)


def test_an_absorb_reads_each_side_s_seal_mark_on_that_side_s_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The source's mark comes from the source's DSN and this deployment's from its own."""
    from server.cli import move_pg
    from server.memory.app import content_seal

    class Conn:
        def __init__(self, marked: bool) -> None:
            self.marked = marked

        async def fetchval(self, sql: str) -> bool:
            assert sql == content_seal.MARKED
            return self.marked

        async def close(self) -> None:
            pass

    conns = {"postgres://loom@there/loom": Conn(False), "postgres://here/loom": Conn(True)}

    async def connect(dsn: str, password: str | None = None) -> Conn:
        return conns[dsn]

    monkeypatch.setattr(move_pg, "connect", connect)
    side = instance_absorb._PgSide("postgres://loom@there/loom", None, "postgres://here/loom")
    assert side.seal_marks() == (False, True)


@pytest.mark.parametrize("fails", ["connect", "work", "close"])
def test_each_postgres_connection_is_closed_whatever_fails(
    monkeypatch: pytest.MonkeyPatch, fails: str
) -> None:
    """The absorb's two connections, the source's and this deployment's: a second connect
    that fails closes the first, work that fails closes both, and a close that fails still
    closes the other."""
    from server.cli import move_pg

    closed: list[str] = []

    class Conn:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

        async def close(self) -> None:
            closed.append(self.dsn)
            if fails == "close" and self.dsn.startswith("postgres://here"):
                raise RuntimeError("close failed")

    async def connect(dsn: str, *, password: str | None = None) -> Conn:
        if fails == "connect" and dsn.startswith("postgres://here"):
            raise OSError("refused")
        return Conn(dsn)

    async def work(conn: Conn, here: Conn) -> int:
        if fails == "work":
            raise ValueError("work failed")
        return 1

    monkeypatch.setattr(move_pg, "connect", connect)
    side = instance_absorb._PgSide("postgres://loom@there/loom", None, "postgres://here/loom")
    if fails == "connect":
        with pytest.raises(instance_absorb.AbsorbRefused, match="could not be reached"):
            side._run(work)
        assert closed == ["postgres://loom@there/loom"]
    else:
        failed = (ValueError, "work failed") if fails == "work" else (RuntimeError, "close failed")
        with pytest.raises(failed[0], match=failed[1]):
            side._run(work)
        assert closed == ["postgres://here/loom", "postgres://loom@there/loom"]
