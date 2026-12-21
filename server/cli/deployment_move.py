"""`loom deployment move`: move this deployment onto other stores, every row with it
(docs/operations/deployment-moves.md, docs/architecture/deployment-moves.md).

A deployment has one of three shapes, and moves up them or sideways, never down
(`server.identity.domain.deployment_shapes`).

The source is the deployment this process's settings name (for Lite, `loom lite --move`
runs this command under Lite's settings and key). The target is a ClickHouse URL, a
Postgres DSN, or both. In order, `--apply`:

1. refuses while a process of the source serves (`--allow-live` makes the run a pre-copy
   pass that leaves the cutover only what changes after it);
2. refuses a deployment whose stores are not at this build's version: an upgrade keeps
   a deployment's type and a move changes it, never both at once
   (`server.identity.domain.deployment_versions`); prepares the target with this build's
   `loom ch-setup` and migrations, run as children under the target's settings;
3. copies every ClickHouse table partition by partition and verifies each
   (`server/cli/move_ch.py`), and under the Postgres authority every Postgres table
   (`server/cli/move_pg.py`);
4. moving from ClickHouse to Postgres, switches the memory authority on the target
   (`loom authority switch`) and runs the Postgres authority's first-boot steps;
5. records the move in both stores: the source refuses to serve its stale copy from then
   on (`server.core.moved_away`) until `--release-source`.

Nothing is deleted from the source."""

from __future__ import annotations

import argparse
import asyncio
import os
import subprocess
import sys
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from typing import Any

from server.cli import move_ch, move_pg
from server.cli.move_ch import Endpoint, MoveRefused, ServerAddress
from server.core import ch_errors, moved_away
from server.core.lite_command import lite_flags
from server.identity.domain.deployment_shapes import CLICKHOUSE, LITE, POSTGRES, RANK

# A table or database a store does not hold: it holds none of the rows read there.
MISSING = (ch_errors.UNKNOWN_TABLE_CODE, ch_errors.UNKNOWN_DATABASE_CODE)

# Each store's record of the moves it took part in (`server.core.moved_away` reads it).
MOVES_TABLE = "deployment_moves"
# Where a target password is read when its URL or DSN carries none.
CH_PASSWORD_ENV = "LOOM_MOVE_CH_PASSWORD"
PG_DSN_ENV = "LOOM_MOVE_PG_DSN"
# The Loom content tables a deployment writes as soon as it serves: a target holding rows
# in any is another deployment, which takes this one in by `loom instance absorb` instead.
_CONTENT = ("namespaces", "memory", "documents", "audit_log")
# The same for a target Postgres.
_PG_CONTENT = ("memory_current", "memory_journal", "knowledge_heads", "orgs")


def add_move_parser(dsub: Any) -> None:
    p = dsub.add_parser(
        "move",
        help="Move this deployment onto another ClickHouse, add Postgres, or both, every "
        "row with it: Loom Lite to a ClickHouse server, a server to ClickHouse Cloud, "
        "ClickHouse to ClickHouse and Postgres. Dry run by default.",
    )
    p.add_argument(
        "--to-clickhouse",
        metavar="URL",
        help="the target ClickHouse, https://user@host:8443[/database]; its password from "
        f"the URL or {CH_PASSWORD_ENV}. Omitted: the deployment stays on its ClickHouse",
    )
    p.add_argument(
        "--to-postgres",
        metavar="DSN",
        help="the target Postgres (the memory authority), or set "
        f"{PG_DSN_ENV} to keep the password out of the process list",
    )
    p.add_argument("--parallel", type=int, default=4, help="tables copied at once (default 4)")
    p.add_argument(
        "--verify",
        choices=["hash", "count"],
        default="hash",
        help="check each copied partition by its row count and a sum of row hashes "
        "(hash, the default) or by its row count alone",
    )
    p.add_argument(
        "--allow-live",
        action="store_true",
        help="copy while the source serves: a pre-copy pass, which records the partitions "
        "it copied; the run without it, with the source stopped, copies only what changed "
        "since and completes the move",
    )
    p.add_argument(
        "--release-source",
        action="store_true",
        help="let this deployment's stores serve again after they were moved away from",
    )
    p.add_argument(
        "--apply",
        action="store_true",
        help="move; without it the plan is printed and nothing written",
    )
    p.set_defaults(func=_cmd_move)


# ---- the plan ----------------------------------------------------------------------------


@dataclass(frozen=True)
class Side:
    shape: str
    clickhouse: Endpoint
    address: ServerAddress | None  # None for Loom Lite
    pg_dsn: str

    def describe(self) -> str:
        """Where the stores are, as the record keeps it: no user, password or option."""
        from server.identity.domain.deployment_shapes import postgres_address

        if not self.pg_dsn:
            return self.clickhouse.describe
        where = postgres_address(self.pg_dsn) or "(a DSN in key=value form)"
        return f"{self.clickhouse.describe} + Postgres {where}"


def _masked_dsn(dsn: str) -> str:
    """A Postgres URL with its password, in the user part or the query, shown as ***."""
    import urllib.parse

    parsed = urllib.parse.urlsplit(dsn)
    if parsed.scheme not in ("postgres", "postgresql"):
        return "<the target's Postgres DSN>"
    userinfo, at, hostport = parsed.netloc.rpartition("@")
    if ":" in userinfo:
        userinfo = userinfo.split(":", 1)[0] + ":***"
    query = urllib.parse.urlencode(
        [
            (k, "***" if k == "password" else v)
            for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
        ],
        safe="*",
    )
    return urllib.parse.urlunsplit(parsed._replace(netloc=f"{userinfo}{at}{hostport}", query=query))


def source_side() -> Side:
    from server.core import pg
    from server.settings import settings

    pg_dsn = settings.pg_dsn if pg.enabled() else ""
    if settings.storage == "chdb":
        return Side(LITE, move_ch.lite_endpoint(settings.chdb_path, settings.ch_database), None, "")
    from server.core.ch_target import ch_secure

    address = ServerAddress(
        settings.ch_host,
        int(settings.ch_port),
        settings.ch_user,
        settings.ch_password,
        ch_secure(),
        settings.ch_database,
    )
    shape = POSTGRES if pg.enabled() else CLICKHOUSE
    return Side(shape, move_ch.server_endpoint(address), address, pg_dsn)


def target_dsn(args: argparse.Namespace) -> str:
    """The target Postgres the move names, or ''."""
    return str(args.to_postgres or os.environ.get(PG_DSN_ENV, ""))


def target_side(args: argparse.Namespace, source: Side) -> Side:
    pg_dsn = target_dsn(args)
    if args.to_clickhouse:
        address = move_ch.parse_clickhouse_url(
            args.to_clickhouse, os.environ.get(CH_PASSWORD_ENV, "")
        )
    elif source.address is not None and pg_dsn:
        address = source.address  # Postgres added beside the deployment's own ClickHouse
    else:
        raise MoveRefused(
            "name the target: --to-clickhouse URL, --to-postgres DSN, or both "
            "(Loom Lite moves to a ClickHouse server)"
        )
    if source.shape == POSTGRES and not pg_dsn:
        raise MoveRefused(
            "this deployment keeps its memory in Postgres: a move keeps it there, so name "
            "the target Postgres too (--to-postgres); no move goes back to ClickHouse alone"
        )
    shape = POSTGRES if pg_dsn else CLICKHOUSE
    return Side(shape, move_ch.server_endpoint(address), address, pg_dsn)


def same_clickhouse(a: Side, b: Side) -> bool:
    return (
        a.address is not None
        and b.address is not None
        and (a.address.host, a.address.port, a.address.database)
        == (b.address.host, b.address.port, b.address.database)
    )


def check_direction(source: Side, target: Side) -> None:
    if RANK[target.shape] < RANK[source.shape]:
        raise MoveRefused(f"no move goes from {source.shape} down to {target.shape}")
    if same_clickhouse(source, target) and source.pg_dsn == target.pg_dsn:
        raise MoveRefused("the target is the deployment's own stores: nothing to move")


def check_version(source: Side) -> None:
    """The deployment runs this build's version on the type it has: a move never upgrades."""
    from server.cli.deployment_version import standings
    from server.identity.domain.deployment_versions import move_refusal

    client = move_ch.connect(source.clickhouse)
    if why := move_refusal(standings(client, source.clickhouse.database, source.pg_dsn)):
        raise MoveRefused(why)


@dataclass(frozen=True)
class Steps:
    copy_clickhouse: bool
    copy_postgres: bool
    switch_authority: bool


def steps_for(source: Side, target: Side) -> Steps:
    return Steps(
        copy_clickhouse=not same_clickhouse(source, target),
        copy_postgres=source.shape == POSTGRES,
        switch_authority=source.shape != POSTGRES and target.shape == POSTGRES,
    )


# ---- child processes ---------------------------------------------------------------------


def _target_env(target: Side, authority: str, steps: Steps) -> dict[str, str]:
    """This process's environment with the target's stores in place of the source's:
    a variable set here wins over the settings file both read. A second compute of the
    source's ClickHouse (`LOOM_CH_ANALYST_HOST`) is not one of the target's."""
    assert target.address is not None
    a = target.address
    env = {k: v for k, v in os.environ.items() if k not in ("LOOM_CHDB_PATH",)}
    env.update(
        LOOM_STORAGE="clickhouse",
        LOOM_CH_HOST=a.host,
        LOOM_CH_PORT=str(a.port),
        LOOM_CH_USER=a.user,
        LOOM_CH_PASSWORD=a.password,
        LOOM_CH_SECURE="true" if a.secure else "false",
        LOOM_CH_DATABASE=a.database,
        LOOM_STORAGE_AUTHORITY=authority,
    )
    if steps.copy_clickhouse:
        env["LOOM_CH_ANALYST_HOST"] = ""
    if authority == "postgres":
        env["LOOM_PG_DSN"] = target.pg_dsn
    else:
        env.pop("LOOM_PG_DSN", None)
    # A process that reads the move's own target exits before the next starts: no label
    # is shared with a serving replica.
    env.setdefault("LOOM_INSTANCE_LABEL", "cli:deployment-move")
    return env


def _run(step: list[str], env: Mapping[str, str], what: str) -> None:
    print(f"→ {what}: loom {' '.join(step)}", flush=True)
    done = subprocess.run([sys.executable, "-m", "server.cli", *step], env=dict(env), check=False)
    if done.returncode:
        raise MoveRefused(f"{what} failed (loom {' '.join(step)} exited {done.returncode})")


# ---- the stores' records -----------------------------------------------------------------


def _moves(client: Any, database: str) -> list[dict[str, Any]]:
    try:
        rows = client.query(
            f"SELECT move_id, role, source, target, state FROM `{database}`.{MOVES_TABLE} "
            "FINAL ORDER BY started_at"
        ).named_results()
    except Exception as e:  # a store without the table or database holds no move
        if ch_errors.error_code(e) not in MISSING:
            raise
        return []
    return list(rows)


def _write_move(
    client: Any,
    database: str,
    *,
    move_id: str,
    role: str,
    source: Side,
    target: Side,
    state: str,
    started: datetime,
) -> None:
    client.insert(
        f"{database}.{MOVES_TABLE}",
        [
            [
                move_id,
                role,
                source.describe(),
                target.describe(),
                source.shape,
                target.shape,
                state,
                started,
                datetime.now(UTC),
                f"process:cli:{os.environ.get('USER', '')}",
            ]
        ],
        column_names=[
            "move_id",
            "role",
            "source",
            "target",
            "from_shape",
            "to_shape",
            "state",
            "started_at",
            "updated_at",
            "actor",
        ],
        settings={"async_insert": 0},
    )


def _target_content(client: Any, database: str) -> dict[str, int]:
    """Rows the target already holds in the content tables, before any migration."""
    try:
        rows = client.query(
            "SELECT name, total_rows FROM system.tables "
            "WHERE database = {db:String} AND name IN {names:Array(String)}",
            parameters={"db": database, "names": list(_CONTENT)},
        ).result_rows
    except Exception:  # noqa: BLE001 — an unreachable target fails its own preparation
        return {}
    return {str(n): int(r or 0) for n, r in rows if r}


def _on_postgres(source: Side, work: Callable[[Any], Awaitable[Any]]) -> Any:
    """`work` run on a connection to the source's Postgres, where under the Postgres
    authority its processes beat."""

    async def go() -> Any:
        conn = await move_pg.connect(source.pg_dsn)
        try:
            return await work(conn)
        finally:
            await conn.close()

    return asyncio.run(go())


# ---- the command -------------------------------------------------------------------------


def _cmd_move(args: argparse.Namespace) -> int:
    from server.settings import settings

    try:
        if settings.cell:
            raise MoveRefused("a cell of a cells deployment moves with `loom cell`, not alone")
        if args.release_source:
            return _release_source()
        return _move(args)
    except MoveRefused as e:
        print(f"✗ {e}", file=sys.stderr)
        return 1


def _release_source() -> int:
    from server.identity.store.deployment_moves import MOVE_COLUMNS

    source = source_side()
    client = move_ch.connect(source.clickhouse)
    database = source.clickhouse.database
    held = {m["move_id"] for m in _moves(client, database) if m["role"] == "source"}
    rows = (
        client.query(
            f"SELECT {', '.join(MOVE_COLUMNS)} FROM `{database}`.{MOVES_TABLE} FINAL "
            "WHERE role = 'source' AND state = 'moved'"
        ).result_rows
        if held
        else []
    )
    if not rows:
        print("✓ this deployment was not moved away; it serves as it is")
        return 0
    for r in rows:
        # The record keeps where it moved to and when; only its state changes.
        m = dict(zip(MOVE_COLUMNS, r, strict=True))
        m |= {
            "state": "released",
            "updated_at": datetime.now(UTC),
            "actor": f"process:cli:{os.environ.get('USER', '')}",
        }
        client.insert(
            f"{database}.{MOVES_TABLE}",
            [[m[c] for c in MOVE_COLUMNS]],
            column_names=list(MOVE_COLUMNS),
            settings={"async_insert": 0},
        )
        print(f"✓ released: this copy serves again (it moved to {m['target']})")
    return 0


def _sides(args: argparse.Namespace) -> tuple[Side, Side, Steps]:
    """The source, the target and the steps between them, or the refusal of the move."""
    from server.settings import settings

    source = source_side()
    if source.shape == LITE and settings.jwt_secret_is_dev_default():
        # The children would migrate and record under another root than the one that
        # sealed Lite's saved credentials and signs its tokens.
        from server.identity.domain.deployment_versions import move_command

        upper = POSTGRES if target_dsn(args) else CLICKHOUSE
        move = move_command(LITE, upper, lite_flags(settings.chdb_path))
        raise MoveRefused(
            "Loom Lite keeps its settings and root secret in its data directory: move it "
            f"with {move}, which runs this command under them"
        )
    target = target_side(args, source)
    check_direction(source, target)
    check_version(source)
    steps = steps_for(source, target)
    if args.allow_live and not steps.copy_clickhouse:
        raise MoveRefused(
            "--allow-live is a pre-copy pass of the ClickHouse tables, and this move keeps "
            "the ClickHouse: stop every process of the source and run it without --allow-live"
        )
    return source, target, steps


def _move(args: argparse.Namespace) -> int:
    source, target, steps = _sides(args)
    print(f"Move this deployment ({source.shape} → {target.shape})")
    print(f"  from: {source.describe()}")
    print(f"  to:   {target.describe()}")
    if not args.apply:
        _print_plan(source, target, steps, args)
        print("dry run: nothing was written; run again with --apply to move", file=sys.stderr)
        return 0
    started = datetime.now(UTC)
    tgt = move_ch.connect(target.clickhouse)
    if steps.copy_clickhouse and (landed := _unfenced(tgt, target, source)):
        # The target recorded the move and the source's fence did not follow (unreachable,
        # refused, or the process ended between the two): write it alone.
        _write_move(
            move_ch.connect(source.clickhouse),
            source.clickhouse.database,
            move_id=str(landed["move_id"]),
            role="source",
            source=source,
            target=target,
            state="moved",
            started=started,
        )
        print("✓ the move had landed here; the source's record is written now: it refuses to serve")
        _print_next(source, target, steps)
        return 0
    resuming = _resumable(tgt, target, source)
    if not resuming:
        _check_targets(tgt, target, steps)
    if not args.allow_live:
        _check_stopped(source)
    if steps.copy_clickhouse and source.clickhouse.kind == "server":
        # Before anything is written: a source whose SLI roll-up is ambiguous refuses.
        move_ch.telemetry_database(move_ch.connect(source.clickhouse), source.clickhouse.database)
    _prepare_targets(source, target, steps, resuming)
    if steps.copy_clickhouse:
        # The target's too, now migrated: before the first row is copied.
        move_ch.telemetry_database(tgt, target.clickhouse.database)
    move_id = _move_id(tgt, target, source)
    record = partial(_write_move, source=source, target=target, started=started, move_id=move_id)
    record(tgt, target.clickhouse.database, role="target", state="copying")
    if steps.copy_clickhouse:
        _copy_clickhouse(source, target, move_id, args)
    if args.allow_live:
        print(
            "✓ pre-copy pass done. Stop every process of the source, then run this "
            "command again without --allow-live: it copies only what changed since."
        )
        return 0
    if steps.copy_postgres:
        _copy_postgres(tgt, source, target, args)
    if steps.switch_authority:
        # Run as the mover runs: under the ClickHouse authority, naming the Postgres.
        env = _target_env(target, "clickhouse", steps)
        env["LOOM_PG_DSN"] = target.pg_dsn
        _run(["authority", "switch", "--apply"], env, "switch the memory authority to Postgres")
    if target.shape == POSTGRES:
        env = _target_env(target, "postgres", steps)
        _run(["migrate"], env, "run the Postgres authority's first boot steps")
    record(tgt, target.clickhouse.database, role="target", state="moved")
    if steps.copy_clickhouse:
        # The source's ClickHouse is the target's when only Postgres moved: the epoch
        # fences the source's Postgres there, and this record would refuse the target.
        record(
            move_ch.connect(source.clickhouse),
            source.clickhouse.database,
            role="source",
            state="moved",
        )
    _print_next(source, target, steps)
    return 0


def _check_targets(tgt: Any, target: Side, steps: Steps) -> None:
    """Refuse a target that holds another deployment, before anything is written."""
    if steps.copy_clickhouse:
        held = _target_content(tgt, target.clickhouse.database)
        if held:
            raise MoveRefused(
                f"the target ClickHouse holds another deployment ({held}): to bring two "
                "deployments together, absorb one into the other with `loom instance absorb`"
            )
    if target.pg_dsn and (steps.copy_postgres or steps.switch_authority):
        held = asyncio.run(move_pg.held_rows(target.pg_dsn, _PG_CONTENT))
        if held:
            raise MoveRefused(
                f"the target Postgres holds another deployment ({held}): give the move an "
                "empty database"
            )
        problem = asyncio.run(_repack_problem(target.pg_dsn))
        if problem:
            raise MoveRefused(
                f"the target Postgres cannot run an erasure's key rewrite: {problem}. An "
                "administrator creates the extension (`CREATE EXTENSION pg_repack`) at the "
                "version of the `pg_repack` client beside each server"
            )


async def _repack_problem(dsn: str) -> str:
    """Why the target Postgres's pg_repack extension cannot serve an erasure, '' when it
    can: readable, its library and SQL at one version. The client beside each server, which
    must match them, is that server's boot check (`key_rewrite.check_pg_repack`)."""
    import asyncpg

    from server.core.errors import caller_text
    from server.core.key_rewrite import VERSIONS

    conn = await move_pg.connect(dsn)
    try:
        row = await conn.fetchrow(VERSIONS)
    except asyncpg.PostgresError as e:  # a missing extension or grant is the answer
        return f"its pg_repack extension cannot be read ({caller_text(e)})"
    finally:
        await conn.close()
    if row["lib"] != row["sql"]:
        return f"its pg_repack library is {row['lib']} and its SQL extension {row['sql']}"
    return ""


def _check_stopped(source: Side) -> None:
    """No process of the source serves; Loom Lite's own lock refuses a running Lite."""
    if source.shape == LITE:
        return
    from server.core.instances import live_window_s

    window = live_window_s()
    client = move_ch.connect(source.clickhouse)
    rows = move_ch.live_processes(client, source.clickhouse.database, window)
    if source.pg_dsn:
        rows += _on_postgres(source, lambda conn: move_pg.live_processes(conn, window))
    live = [f"{h} ({lbl}, {commit})" for h, lbl, commit in rows]
    if live:
        raise MoveRefused(
            "the source still serves; stop every process first, or pass --allow-live "
            "for a pre-copy pass: " + ", ".join(live)
        )


def _prepare_targets(source: Side, target: Side, steps: Steps, resuming: bool) -> None:
    if steps.copy_clickhouse and not resuming:
        # Under the source's authority, so each table takes the partitions it has at the
        # source (a switch to Postgres keeps them, as on the deployment's own ClickHouse);
        # the copy rearranges a table the source laid out otherwise. A resumed move skips
        # it: the target then holds the source's authority record, which the Postgres
        # check of `loom migrate` reads before the copy brings Postgres's own.
        env = _target_env(target, _authority(source), steps)
        _run(["ch-setup"], env, "prepare the target ClickHouse")
        _run(["migrate"], env, "migrate the target ClickHouse")
    if target.pg_dsn and (steps.copy_postgres or steps.switch_authority):
        print("→ prepare the target Postgres: this build's migrations", flush=True)
        applied = move_pg.prepare(target.pg_dsn)
        print(f"  ✓ {len(applied)} migration(s) applied")


def _copy_clickhouse(source: Side, target: Side, move_id: str, args: argparse.Namespace) -> None:
    print(f"→ copy every ClickHouse table (move {move_id})", flush=True)
    if source.clickhouse.kind == "server" and not args.allow_live:
        # A Lite store's views are held still as the move opens it (`move_ch.hold_views`).
        src, db = move_ch.connect(source.clickhouse), source.clickhouse.database
        telemetry = move_ch.telemetry_database(src, db)
        beat = _on_postgres(source, move_pg.last_beat_ms) if source.pg_dsn else 0
        if behind := move_ch.settle_roll_ups(src, db, print, telemetry=telemetry, beat_ms=beat):
            print(
                f"  the source's roll-ups {', '.join(behind)} have not refreshed since its "
                "processes stopped: the target's own views fold what they lack"
            )
    options = move_ch.CopyOptions(
        move_id=move_id,
        run_id=uuid.uuid4().hex[:8],
        parallel=args.parallel,
        hashed=args.verify == "hash",
    )
    report = move_ch.copy_all(source.clickhouse, target.clickhouse, options)
    if sli := move_ch.copy_telemetry(source.clickhouse, target.clickhouse, options):
        report.tables += sli.tables
        report.failures += sli.failures
        report.seconds += sli.seconds
    print(
        f"  {len(report.tables)} tables, {report.rows:,} rows, "
        f"{move_ch.size_text(report.bytes)} in {report.seconds:.1f} s"
    )
    if report.failures:
        raise MoveRefused(
            f"{len(report.failures)} table(s) did not copy; run again to resume: "
            + "; ".join(report.failures[:5])
        )


def _copy_postgres(tgt: Any, source: Side, target: Side, args: argparse.Namespace) -> None:
    print("→ copy every Postgres table", flush=True)
    report = move_pg.copy_all(
        source.pg_dsn, target.pg_dsn, parallel=args.parallel, hashed=args.verify == "hash"
    )
    print(
        f"  {len(report.tables)} tables, {report.rows:,} rows, "
        f"{move_ch.size_text(report.bytes)} in {report.seconds:.1f} s, "
        f"{report.sequences} sequences"
    )
    _next_epoch(tgt, target)


def _next_epoch(tgt: Any, target: Side) -> None:
    """The copied authority record takes the next epoch, in ClickHouse first: a process
    pointed at the target ClickHouse and the source's Postgres refuses to start."""
    db = target.clickhouse.database
    ch_epoch = int(
        tgt.query(f"SELECT max(epoch) FROM `{db}`.storage_authority").result_rows[0][0] or 0
    )
    deployment, epoch = asyncio.run(move_pg.next_epoch_async(target.pg_dsn, ch_epoch))
    tgt.insert(
        f"{db}.storage_authority",
        [["postgres", epoch, deployment]],
        column_names=["authority", "epoch", "deployment_id"],
        settings={"async_insert": 0},
    )
    asyncio.run(move_pg.set_epoch_async(target.pg_dsn, epoch))
    print(f"  ✓ the deployment's authority record is at epoch {epoch} on the target")


def _authority(side: Side) -> str:
    return "postgres" if side.shape == POSTGRES else "clickhouse"


def _resumable(tgt: Any, target: Side, source: Side) -> bool:
    """Whether the target is in the middle of a move of this source."""
    return any(
        m["role"] == "target" and m["source"] == source.describe() and m["state"] != "moved"
        for m in _moves(tgt, target.clickhouse.database)
    )


def _unfenced(tgt: Any, target: Side, source: Side) -> dict[str, Any] | None:
    """A move of this source the target finished whose record on the source is missing: the
    source would still serve. A source released since keeps its record, and serves."""
    finished = [
        m
        for m in _moves(tgt, target.clickhouse.database)
        if m["role"] == "target" and m["source"] == source.describe() and m["state"] == "moved"
    ]
    if not finished:
        return None
    there = {
        m["move_id"]
        for m in _moves(move_ch.connect(source.clickhouse), source.clickhouse.database)
        if m["role"] == "source"
    }
    return next((m for m in reversed(finished) if m["move_id"] not in there), None)


def _move_id(tgt: Any, target: Side, source: Side) -> str:
    """The move this target is in the middle of for this source, else a new one."""
    for m in reversed(_moves(tgt, target.clickhouse.database)):
        if m["role"] == "target" and m["source"] == source.describe() and m["state"] != "moved":
            return str(m["move_id"])
    return uuid.uuid4().hex[:16]


def _print_plan(source: Side, target: Side, steps: Steps, args: argparse.Namespace) -> None:
    n = 1
    print("  steps:")
    if not args.allow_live:
        print(
            f"    {n}. check that no process of the source serves, and that its stores are at "
            "this build's version"
        )
        n += 1
    if steps.copy_clickhouse:
        print(f"    {n}. prepare the target ClickHouse: loom ch-setup and this build's migrations")
        n += 1
        try:
            src, db = move_ch.connect(source.clickhouse), source.clickhouse.database
            tables = move_ch.copied(move_ch.inventory(src, db))
            rows, size = _source_size(src, db, [t.name for t in tables])
            if telemetry := move_ch.telemetry_database(src, db):
                sli = move_ch.copied(move_ch.inventory(src, telemetry))
                more = _source_size(src, telemetry, [t.name for t in sli])
                tables, rows, size = [*tables, *sli], rows + more[0], size + more[1]
            held = f"{rows:,} rows, {move_ch.size_text(size)}"
            print(f"    {n}. copy {len(tables)} ClickHouse tables ({held})")
            for name, kind in move_ch.rebuild_copies(src, db).items():
                print(
                    f"       loom.{name}, a table rebuild's rollback copy, stays on the source"
                    if kind == move_ch.ROLLBACK
                    else f"       ✗ loom.{name}: a table rebuild runs on the source, or stopped "
                    "part way; --apply refuses until it is finished or cleared"
                )
        except MoveRefused as e:
            print(f"    {n}. ✗ copy every ClickHouse table: {e}; --apply refuses")
        except Exception as e:  # noqa: BLE001 — the plan still prints; --apply fails on it
            print(f"    {n}. copy every ClickHouse table (the source could not be read: {e})")
        n += 1
    if target.pg_dsn and (steps.copy_postgres or steps.switch_authority):
        print(f"    {n}. prepare the target Postgres: this build's migrations")
        n += 1
    if steps.copy_postgres and not args.allow_live:
        print(f"    {n}. copy every table of the Postgres schema loom, then fence the source's")
        n += 1
    if steps.switch_authority and not args.allow_live:
        print(
            f"    {n}. switch the memory authority to Postgres: copy the state Postgres "
            "holds from ClickHouse (loom authority switch)"
        )
        n += 1
    if target.shape == POSTGRES and not args.allow_live:
        print(f"    {n}. run the Postgres authority's first boot steps (loom migrate)")
        n += 1
    if args.allow_live:
        print(f"    {n}. stop: a pre-copy pass, which the run without --allow-live completes")
    else:
        print(f"    {n}. record the move" + _source_fate(steps))


def _source_size(client: Any, database: str, tables: list[str]) -> tuple[int, int]:
    row = client.query(
        "SELECT sum(rows), sum(bytes_on_disk) FROM system.parts "
        "WHERE database = {db:String} AND table IN {tables:Array(String)} AND active",
        parameters={"db": database, "tables": tables},
    ).result_rows[0]
    return int(row[0] or 0), int(row[1] or 0)


def _source_fate(steps: Steps) -> str:
    if steps.copy_clickhouse:
        return "; the source refuses to serve its copy from then on"
    if steps.copy_postgres:
        return "; the source's Postgres is fenced by the authority epoch"
    return ""


def _print_next(source: Side, target: Side, steps: Steps) -> None:
    from server.settings import settings

    assert target.address is not None
    a = target.address
    if steps.copy_clickhouse or steps.copy_postgres:
        print("\n✓ moved. Start Loom on the target with these settings in place of the source's:")
    else:
        print("\n✓ switched. Start Loom again with these settings added:")
    print(f"  LOOM_CH_HOST={a.host}")
    print(f"  LOOM_CH_PORT={a.port}")
    print(f"  LOOM_CH_USER={a.user}")
    print("  LOOM_CH_PASSWORD=<the target's password>")
    print(f"  LOOM_CH_SECURE={'true' if a.secure else 'false'}")
    if a.database != "loom":
        print(f"  LOOM_CH_DATABASE={a.database}")
    if steps.copy_clickhouse and settings.ch_analyst_host:
        print("  LOOM_CH_ANALYST_HOST=<empty, or a second compute on the target's storage>")
    if target.shape == POSTGRES:
        print("  LOOM_STORAGE_AUTHORITY=postgres")
        print(f"  LOOM_PG_DSN={_masked_dsn(target.pg_dsn)}")
        print(
            "  LOOM_PG_DURABILITY=local, unless the target Postgres runs a synchronous "
            "standby (the default, synchronous, refuses to start without one)"
        )
    print(f"  LOOM_EMBEDDING_MODEL={settings.embedding_model}")
    if source.shape == LITE:
        print(
            f"  LOOM_JWT_SECRET=<the root secret in {settings.chdb_path}/loom.key, unless "
            "LOOM_JWT_SECRET was set for Lite>"
        )
    else:
        print("  LOOM_JWT_SECRET=<the same root secret as the source>")
    if steps.copy_clickhouse:
        release = (
            moved_away.lite_release(settings.chdb_path)
            if source.shape == LITE
            else moved_away.RELEASE
        )
        print(
            f"The source keeps its copy, and refuses to serve it from now on: {release} "
            "lets it serve again."
        )
    elif steps.copy_postgres:
        print("The source's Postgres keeps its copy; a process pointed at it refuses to start.")
    else:
        print(
            "A process without LOOM_STORAGE_AUTHORITY=postgres refuses to start: the "
            "deployment's ClickHouse records the Postgres authority."
        )
