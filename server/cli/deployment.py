"""`loom deployment publish`: publish this env's configuration as the
deployment's, the one step that replaces its root secret or a MUST_MATCH value
(`server.core.deployment_config`). Every replica that still runs the old one
stops being ready until it is restarted with this env.

`loom deployment status` prints what `deployment.status` answers; `loom deployment
move` moves the deployment onto other stores (`server.cli.deployment_move`).
"""

from __future__ import annotations

import argparse
import socket
import sys
from typing import Any

from server.cli._ch import OrgFree, reads, run_connected, writes


def _cmd_publish(args: argparse.Namespace) -> int:
    from server.core import deployment_config
    from server.settings import settings

    if not settings.deployment:
        print("✗ run with the deployment's env (LOOM_DEPLOYMENT=1)", file=sys.stderr)
        return 2

    async def _go(ch: Any) -> int:
        stored = await deployment_config.read_published(ch)
        changes = deployment_config.compare(settings, stored) if stored else []
        for change in changes:
            print(f"  • {change}")
        if args.check:
            if changes:
                print("✗ this env differs from the published configuration", file=sys.stderr)
                return 2
            print("✓ this env matches the published configuration")
            return 0
        if changes and not args.yes:
            print(
                "✗ the replicas that run the published configuration stop being ready "
                "until they run this env; pass --yes to publish it",
                file=sys.stderr,
            )
            return 2
        mine = deployment_config.snapshot(settings)
        if stored == mine:
            print("✓ already published")
            return 0
        try:
            await deployment_config.write(ch, mine, published_by=f"cli:{socket.gethostname()}")
        except Exception as e:  # noqa: BLE001 — reported with a failing exit
            print(f"✗ publish failed: {e}", file=sys.stderr)
            return 1
        print("✓ published")
        return 0

    return run_connected(_go, org_free=_publish_org_free(args))


def _cmd_status(args: argparse.Namespace) -> int:
    from server.identity.app.deployment_status import deployment_status

    async def _go(ch: Any) -> int:
        status = await deployment_status(args.moves)
        if args.json:
            print(status.model_dump_json(indent=2))
            return 0
        _print_status(status)
        return 0

    return run_connected(_go, org_free=reads("the deployment's stores and moves"))


def _print_status(status: Any) -> None:
    held = "Postgres" if status.authority == "postgres" else "ClickHouse"
    epoch = f", authority epoch {status.authority_epoch}" if status.authority_epoch else ""
    print(f"shape: {status.shape} (live memory in {held}{epoch})")
    print(f"loom {status.version}, build {status.build_commit or 'unknown'}")
    if status.deployment_id:
        print(f"deployment {status.deployment_id}")
    for store in (status.clickhouse, status.postgres):
        if store is not None:
            tls = "" if store.kind == "chdb" else (", TLS required" if store.secure else "")
            address = store.address or "(a DSN that is not a URL)"
            print(f"  {store.kind}: {address} {store.version}{tls}")
    print("moves:" if status.moves else "moves: none")
    for m in status.moves:
        role = "moved from here" if m.role == "source" else "moved here"
        print(f"  {m.started_at:%Y-%m-%d %H:%M} {m.from_shape} → {m.to_shape}, {role}, {m.state}")
        print(f"    {m.source} → {m.target}")
    print("moves open to this deployment (a dry run until --apply, with every process stopped):")
    for n in status.next_moves:
        print(f"  {n.to_shape}: {n.what}")
        print(f"    {n.command}")
    if status.bring_in:
        print("bring another installation here (a dry run until --apply):")
    for b in status.bring_in:
        print(f"  {b.what}")
        print(f"    {b.command}")


def register_deployment_cli(sub: Any) -> None:
    p = sub.add_parser(
        "deployment",
        help="The configuration every replica checks itself against, and moving the "
        "deployment onto other stores.",
    )
    dsub = p.add_subparsers(dest="deployment_cmd", required=True)
    pub = dsub.add_parser(
        "publish",
        help="Publish this env's configuration as the deployment's, replacing its root "
        "secret or LOOM_EMBEDDING_MODEL/DIM on purpose.",
    )
    pub.add_argument("--yes", action="store_true", help="Replace what must match")
    pub.add_argument(
        "--check",
        action="store_true",
        help="Write nothing; exit 2 when this env differs from the published configuration",
    )
    pub.set_defaults(func=_cmd_publish)
    st = dsub.add_parser(
        "status",
        help="The deployment's shape, stores, memory authority and moves, and the moves "
        "open to it with their commands.",
    )
    st.add_argument("--json", action="store_true", help="Print the deployment.status answer")
    st.add_argument(
        "--moves",
        type=int,
        choices=range(1, 201),
        default=20,
        metavar="N",
        help="The latest moves listed, 1 to 200 (default 20)",
    )
    st.set_defaults(func=_cmd_status)
    from server.cli.deployment_move import add_move_parser

    add_move_parser(dsub)


def _publish_org_free(args: argparse.Namespace) -> OrgFree:
    """What this run does to the cell's stores: its read-only mode reads."""
    if args.check:
        return reads("compares this env with the published configuration")
    return writes("the deployment's published configuration")
