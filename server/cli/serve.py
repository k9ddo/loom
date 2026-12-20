"""`loom serve` (boot the control plane under uvicorn), `loom lite` (the same on
embedded chDB) and `loom migrate` (apply schema migrations through
`server.core.schema.migrate`, under the provider fence).
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Callable
from typing import Any


def _cmd_serve(args: argparse.Namespace) -> int:
    import sys

    import uvicorn

    from server.core import tls
    from server.core.paths import REPO_ROOT
    from server.settings import settings

    try:
        tls_options = tls.uvicorn_options()
    except tls.TLSRefused as e:
        print(f"loom serve: {e}", file=sys.stderr)
        return 2
    # Every process outside the compose deployment carries a
    # label; `loom serve` names itself when the operator did not.
    os.environ.setdefault("LOOM_INSTANCE_LABEL", f"cli:serve:{args.port}")
    # The startup checks read the address actually bound, --host included
    # (the env var reaches a --reload child).
    host = args.host or settings.bind_host
    os.environ["LOOM_BIND_HOST"] = host
    settings.bind_host = host
    uvicorn.run(
        "server.main:app",
        host=host,
        port=args.port,
        # the stdlib loop: uvloop forks the whole process for each git spawn
        loop=os.environ.get("LOOM_UVICORN_LOOP") or "asyncio",
        proxy_headers=True,
        forwarded_allow_ips=settings.trusted_proxies,
        log_level=args.log_level,
        reload=args.reload,
        # only this package: a checkout can hold worktrees under .claude/worktrees/
        reload_dirs=[str(REPO_ROOT / "server")] if args.reload else None,
        **tls_options,
    )
    return 0


def _cmd_lite(args: argparse.Namespace) -> int:
    import sys

    from server.cli import lite

    if sum((args.restore_cleanup, args.move, args.export)) > 1:
        print(
            "loom lite: --restore-cleanup, --move and --export are separate runs", file=sys.stderr
        )
        return 2
    misplaced = _lite_misplaced(args)
    if misplaced:
        print(f"loom lite: {misplaced}", file=sys.stderr)
        return 2
    if args.restore_cleanup:
        return lite.restore_cleanup(args)
    if args.move:
        return lite.move(args)
    if args.export:
        return lite.export(args)
    return lite.run(args)


def _cmd_lite_service(args: argparse.Namespace) -> int:
    from server.cli import lite, lite_service

    args.port = lite.port_of(args)
    return lite_service.run(args)


def _lite_location(parser: argparse.ArgumentParser, *, port_note: str = "") -> None:
    parser.add_argument(
        "--port", type=int, help=f"Loopback port to serve on (default: 7777){port_note}"
    )
    parser.add_argument("--path", help="Data directory (default: LOOM_CHDB_PATH, ~/.loom/lite)")


def _add_lite_service(parser: argparse.ArgumentParser) -> None:
    service = parser.add_subparsers().add_parser(
        "service", help="Run Lite at login for this user on Windows, macOS or Linux."
    )
    service.set_defaults(func=_cmd_lite_service)
    commands = service.add_subparsers(dest="subcommand", required=True)
    # Keep the location parsed before `service install` unless explicitly overridden.
    install = commands.add_parser(
        "install", help="Install and start the user service.", argument_default=argparse.SUPPRESS
    )
    _lite_location(install)
    commands.add_parser("status", help="Show the service, its data directory and server health.")
    commands.add_parser("start", help="Start the installed service.")
    commands.add_parser("stop", help="Stop the service until the next login or start.")
    commands.add_parser("restart", help="Restart the service to read loom.env again.")
    commands.add_parser("uninstall", help="Stop and remove the service, keeping the data.")
    logs = commands.add_parser("logs", help="Show recent service logs.")
    logs.add_argument("--follow", action="store_true", help="Keep printing new log lines.")


def _lite_misplaced(args: argparse.Namespace) -> str:
    """A `loom lite` flag given without the mode it goes with."""
    if args.ephemeral and (args.path or args.restore_cleanup or args.move or args.export):
        # An ephemeral start makes the directory it removes: it never removes a named one.
        return "--ephemeral goes without --path, --restore-cleanup, --move and --export"
    if args.apply and not (args.restore_cleanup or args.move):
        return "--apply goes with --restore-cleanup or --move"
    if (args.to_clickhouse or args.to_postgres or args.release_source) and not args.move:
        return "--to-clickhouse, --to-postgres and --release-source go with --move"
    if args.release_source and (args.to_clickhouse or args.to_postgres or args.apply):
        # A release writes one row in the directory: there is no target and no plan.
        return "--release-source goes without --to-clickhouse, --to-postgres and --apply"
    if (args.out or args.orgs or args.namespaces) and not args.export:
        return "--out, --org and --namespace go with --export"
    if (args.open or args.ready_file or args.stop_on_stdin_close) and (
        args.restore_cleanup or args.move or args.export
    ):
        # These runs serve nothing: no dashboard opens, no ready file is written.
        return "--open, --ready-file and --stop-on-stdin-close go with a start that serves"
    return ""


# `loom migrate` mirrors server/core/schema/migrate.py's flags explicitly:
# an argparse.REMAINDER positional after a subparser rejects a leading
# `--status`, so the help advertised flags the command could not take.
_MIGRATE_STORE_TRUE: tuple[tuple[str, str], ...] = (
    ("status", "Show applied/pending; do not change anything"),
    ("dry-run", "List what would apply; do not change anything"),
    ("strict", "With --dry-run/--status: exit 1 on a ledger-only file or checksum drift"),
)


def _add_migrate_flags(p_migrate: argparse.ArgumentParser) -> None:
    for flag, help_text in _MIGRATE_STORE_TRUE:
        p_migrate.add_argument(f"--{flag}", action="store_true", help=help_text)
    p_migrate.add_argument(
        "--target", type=int, default=None, help="Apply migrations through NNN only"
    )
    p_migrate.add_argument(
        "--migrations-dir", default=None, help="Directory containing NNN_*.sql files"
    )
    p_migrate.add_argument(
        "--discard-failed-model-change",
        action="store_true",
        help="Apply the files beside a model change that failed before publication, "
        "then discard it",
    )


def _migrate_argv(args: argparse.Namespace) -> list[str]:
    """The argv `loom migrate` hands `server.core.schema.migrate.main` — only what the
    user passed, so the runner's own defaults stay authoritative."""
    argv = [f"--{flag}" for flag, _ in _MIGRATE_STORE_TRUE if getattr(args, flag.replace("-", "_"))]
    if args.target is not None:
        argv += ["--target", str(args.target)]
    if args.migrations_dir:
        argv += ["--migrations-dir", args.migrations_dir]
    return argv


def _cmd_migrate(args: argparse.Namespace) -> int:
    """Pending files apply under the provider fence (`run_fenced_migrations`); under
    Postgres, Postgres's pending files apply first (`run_postgres_migrations`), after the
    ClickHouse preflight, and the copy of the document source sync states and the first
    Postgres boot's one-time steps run last (`run_postgres_copies`)."""

    from server.cli._ch import run_fenced_migrations, run_postgres_copies, run_postgres_migrations
    from server.core import pg
    from server.core.schema.migrate import main as migrate_main
    from server.settings import settings

    if args.discard_failed_model_change and (
        args.status or args.dry_run or args.target is not None or args.migrations_dir
    ):
        import sys

        # A preview changes nothing, and the discard follows every file of this build.
        print(
            "  ✗ --discard-failed-model-change applies every pending file, then discards: "
            "it goes without --status, --dry-run, --target and --migrations-dir",
            file=sys.stderr,
        )
        return 2
    fenced: list[bool] = []

    def fence(apply: Callable[[], int]) -> int:
        fenced.append(True)
        return run_fenced_migrations(
            apply,
            wait_s=settings.boot_migrate_lease_wait_s,
            discard_failed=args.discard_failed_model_change,
        )

    rc = migrate_main(
        _migrate_argv(args),
        fence=fence,
        prepare=run_postgres_migrations if pg.enabled() else None,
    )
    if rc == 0 and args.discard_failed_model_change and not fenced:
        # No file was pending: the flag still discards (a rerun after a cut-short discard).
        rc = fence(lambda: 0)
    if rc == 0 and pg.enabled() and not (args.status or args.dry_run):
        # Once every file applied, before any server starts: a boot then finds it ended. A
        # migration to a target version leaves the one-time steps to the boot.
        rc = run_postgres_copies(one_time_steps=args.target is None)
    return rc


def _add_serve_and_migrate_parsers(sub: Any) -> None:
    """The `serve`, `lite` and `migrate` subcommands."""
    p_serve = sub.add_parser("serve", help="Boot the control plane (uvicorn).")
    p_serve.add_argument(
        "--host", default=None, help="Address to bind (default: LOOM_BIND_HOST, 127.0.0.1)"
    )
    p_serve.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("LOOM_BIND_PORT", "7777")),
        help="Port to bind (default: LOOM_BIND_PORT, 7777)",
    )
    p_serve.add_argument("--log-level", default="info", help="uvicorn's log level")
    p_serve.add_argument(
        "--reload",
        action="store_true",
        help="Auto-reload on code changes (dev only).",
    )
    p_serve.set_defaults(func=_cmd_serve)

    p_lite = sub.add_parser(
        "lite",
        help="Run Loom Lite: the server on embedded chDB, for one user on this machine.",
    )
    _lite_location(p_lite, port_note=". 0 takes a free port, for a start in the foreground")
    p_lite.add_argument(
        "--open", action="store_true", help="Open the dashboard in a browser once it is up"
    )
    p_lite.add_argument(
        "--ephemeral",
        action="store_true",
        help="Serve a new temporary directory, removed when Lite stops, on a free port "
        "unless --port names one: for a test or a run that keeps nothing",
    )
    p_lite.add_argument(
        "--ready-file",
        metavar="FILE",
        help='Once Lite serves, write {"pid", "server_pid", "port", "url", "path"} to FILE, '
        "and remove it when Lite stops. A FILE an earlier start left is removed first",
    )
    p_lite.add_argument(
        "--stop-on-stdin-close",
        action="store_true",
        help="Stop Lite when its standard input closes, for a caller that holds a pipe to "
        "it: Lite then stops when the caller closes the pipe or exits",
    )
    p_lite.add_argument(
        "--restore-cleanup",
        action="store_true",
        help="With Lite stopped, after restoring its data directory from a backup: apply "
        "this release's migrations, then run `loom restore-cleanup` on it under Lite's "
        "settings and key. The cleanup is a dry run unless --apply, and the migrations "
        "apply either way; serves nothing",
    )
    p_lite.add_argument(
        "--move",
        action="store_true",
        help="With Lite stopped: move its data directory onto a ClickHouse server "
        "(--to-clickhouse), with the Postgres memory authority beside it or not "
        "(--to-postgres), every row with it: `loom deployment move` under Lite's settings "
        "and key. A dry run unless --apply; serves nothing",
    )
    p_lite.add_argument(
        "--to-clickhouse",
        metavar="URL",
        help="With --move: the target ClickHouse, https://user@host:8443[/database]; its "
        "password from the URL or LOOM_MOVE_CH_PASSWORD",
    )
    p_lite.add_argument(
        "--to-postgres",
        metavar="DSN",
        help="With --move: the target Postgres, or set LOOM_MOVE_PG_DSN to keep the "
        "password out of the process list",
    )
    p_lite.add_argument(
        "--release-source",
        action="store_true",
        help="With --move, after a move: let this data directory serve again (the target "
        "thrown away, say): `loom deployment move --release-source` under Lite's settings; "
        "serves nothing",
    )
    p_lite.add_argument(
        "--apply",
        action="store_true",
        help="With --restore-cleanup: apply the cleanup; with --move: move",
    )
    p_lite.add_argument(
        "--export",
        action="store_true",
        help="With Lite stopped: write its orgs into a bundle directory (--out) for `loom "
        "instance merge --from-bundle` or `loom instance import` on another Loom Lite, "
        "under Lite's settings and key; serves nothing. To reach a server, use --move",
    )
    p_lite.add_argument("--out", metavar="DIR", help="With --export: a new or empty directory")
    p_lite.add_argument(
        "--org",
        dest="orgs",
        action="append",
        default=None,
        help="With --export: an org to export (repeat; default: Lite's own)",
    )
    p_lite.add_argument(
        "--namespace",
        dest="namespaces",
        action="append",
        default=None,
        help="With --export: only this namespace (repeat; default: every one)",
    )
    p_lite.set_defaults(func=_cmd_lite)
    _add_lite_service(p_lite)

    p_migrate = sub.add_parser(
        "migrate",
        help="Apply schema migrations against the configured CH.",
    )
    _add_migrate_flags(p_migrate)
    p_migrate.set_defaults(func=_cmd_migrate)
