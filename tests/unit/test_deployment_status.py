"""`deployment.status`, its ladder of shapes, and the Lite move's command."""

from __future__ import annotations

import argparse
import shlex
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.cli.deployment import register_deployment_cli
from server.cli.instance import register_instance_cli
from server.cli.serve import _add_serve_and_migrate_parsers
from server.core.errors import AuthInsufficientError
from server.identity.api.models_deployment import DeploymentStatusInput
from server.identity.app import deployment_status as ds
from server.identity.domain import deployment_shapes as shapes
from server.settings import Settings


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="loom")
    sub = p.add_subparsers(dest="cmd", required=True)
    register_deployment_cli(sub)
    _add_serve_and_migrate_parsers(sub)
    register_instance_cli(sub)
    return p


@pytest.mark.parametrize(
    ("storage", "authority", "shape"),
    [
        ("chdb", "clickhouse", shapes.LITE),
        ("clickhouse", "clickhouse", shapes.CLICKHOUSE),
        ("clickhouse", "postgres", shapes.POSTGRES),
    ],
)
def test_the_settings_give_the_shape(storage: str, authority: str, shape: str) -> None:
    assert shapes.shape_of(storage, authority) == shape


@pytest.mark.parametrize("shape", [shapes.LITE, shapes.CLICKHOUSE, shapes.POSTGRES])
@pytest.mark.parametrize("path", ["", "/data/team lite"])
def test_each_move_open_goes_up_or_sideways_with_a_command_the_cli_takes(
    shape: str, path: str
) -> None:
    """A Lite directory moves with the Lite package's command, `clickhouse-loom-lite` (which
    a pipx or uv install of Loom Lite alone puts on PATH), on the directory it serves."""
    moves = shapes.next_moves(shape, f" --path {shlex.quote(path)}" if path else "")
    assert moves
    parser = _parser()
    for m in moves:
        assert shapes.RANK[m.to_shape] >= shapes.RANK[shape]
        argv = shlex.split(m.command)
        if shape == shapes.LITE:
            assert argv[0] == "clickhouse-loom-lite"
            args = parser.parse_args(["lite", *argv[1:]])
            assert args.path == (path or None)
        else:
            assert argv[0] == "loom"
            args = parser.parse_args(argv[1:])
        # A dry run: the person adds --apply once the plan reads right.
        assert args.apply is False
        if shape == shapes.LITE:
            assert args.move and args.to_clickhouse
        else:
            assert args.deployment_cmd == "move"
        assert bool(getattr(args, "to_postgres", None)) == (m.to_shape == shapes.POSTGRES)


@pytest.mark.parametrize("shape", [shapes.LITE, shapes.CLICKHOUSE, shapes.POSTGRES])
def test_each_way_to_bring_an_installation_in_is_a_dry_run_the_cli_takes(shape: str) -> None:
    ways = shapes.bring_in(shape)
    parser = _parser()
    commands = []
    for b in ways:
        argv = shlex.split(b.command)
        assert argv[:2] == ["loom", "instance"]
        args = parser.parse_args(argv[1:])
        assert args.dry_run is True  # the person adds --apply once the plan reads right
        commands.append(argv[2])
        if argv[2] == "absorb":
            # Each side's live memory is where its authority keeps it.
            assert bool(args.from_postgres) == (shape == shapes.POSTGRES)
    assert commands == ([] if shape == shapes.LITE else ["absorb", "merge"])


def test_no_move_goes_from_postgres_back_to_clickhouse_alone() -> None:
    assert {m.to_shape for m in shapes.next_moves(shapes.POSTGRES)} == {shapes.POSTGRES}


@pytest.mark.parametrize(
    ("dsn", "address", "tls"),
    [
        (
            "postgres://loom:secret@pg.example:6432/loom?sslmode=require",
            "pg.example:6432/loom",
            True,
        ),
        ("postgresql://loom@pg.example/loom", "pg.example:5432/loom", False),
        ("postgres://loom:s@pg.example:5432/loom?sslmode=prefer", "pg.example:5432/loom", False),
        ("postgres://u:p@h/db?sslmode=disable&sslmode=verify-full", "h:5432/db", True),
        ("host=pg.example user=loom password=secret", "", False),
    ],
)
def test_a_postgres_address_names_no_user_or_password(dsn: str, address: str, tls: bool) -> None:
    assert shapes.postgres_address(dsn) == address
    assert "secret" not in shapes.postgres_address(dsn)
    assert shapes.postgres_requires_tls(dsn) is tls


class _Fakes:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.recent_limit: int | None = None

        async def record(ch: Any, *, warn: bool = True) -> dict[str, Any]:
            return {"authority": "postgres", "epoch": 3, "deployment_id": "d-1"}

        async def recent(limit: int, *, ch: Any = None) -> list[dict[str, Any]]:
            self.recent_limit = limit
            at = datetime(2026, 12, 1, tzinfo=UTC)
            return [
                {
                    "move_id": "m-1",
                    "role": "target",
                    "source": "ClickHouse http://loom@old:8123/loom",
                    "target": "ClickHouse https://default@new:8443/loom",
                    "from_shape": "clickhouse",
                    "to_shape": "clickhouse+postgres",
                    "state": "moved",
                    "started_at": at,
                    "updated_at": at,
                    "actor": "ops@bastion",
                }
            ]

        async def version(*, ch: Any = None) -> str:
            return "26.11.20.21"

        async def pg_version() -> str:
            return "18.1"

        monkeypatch.setattr(ds, "_default_client", lambda: object())
        monkeypatch.setattr(ds.pg_profile, "ch_record_if_migrated", record)
        monkeypatch.setattr(ds.store, "recent", recent)
        monkeypatch.setattr(ds.store, "clickhouse_version", version)
        monkeypatch.setattr(ds.store, "postgres_version", pg_version)
        monkeypatch.setattr(ds.pg, "enabled", lambda: True)
        monkeypatch.setattr(ds.settings, "storage", "clickhouse")
        monkeypatch.setattr(ds.settings, "storage_authority", "postgres")
        monkeypatch.setattr(ds.settings, "ch_host", "ch.example")
        monkeypatch.setattr(ds.settings, "ch_port", 8443)
        monkeypatch.setattr(ds.settings, "ch_password", "ch-secret")
        monkeypatch.setattr(
            ds.settings, "pg_dsn", "postgres://loom:pg-secret@pg.example:5432/loom?sslmode=require"
        )


@pytest.mark.asyncio
async def test_with_auth_off_the_status_names_the_stores_and_moves_and_no_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fakes = _Fakes(monkeypatch)
    monkeypatch.setattr(type(ds.settings), "auth_actually_required", lambda self: False)
    out = await ds.handle_deployment_status(DeploymentStatusInput(moves_limit=5))
    assert fakes.recent_limit == 5
    assert out.shape == "clickhouse+postgres"
    assert (out.authority, out.authority_epoch, out.deployment_id) == ("postgres", 3, "d-1")
    assert out.clickhouse.address == "ch.example:8443/loom" and out.clickhouse.secure
    assert out.postgres is not None
    assert (out.postgres.address, out.postgres.version, out.postgres.secure) == (
        "pg.example:5432/loom",
        "18.1",
        True,
    )
    assert [m.state for m in out.moves] == ["moved"]
    assert {m.to_shape for m in out.next_moves} == {"clickhouse+postgres"}
    dumped = out.model_dump_json()
    assert "ch-secret" not in dumped and "pg-secret" not in dumped


@pytest.mark.asyncio
async def test_with_auth_on_a_token_that_does_not_wield_platform_admin_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _Fakes(monkeypatch)
    monkeypatch.setattr(type(ds.settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(ds.authz, "is_platform_admin", lambda auth: False)
    with pytest.raises(AuthInsufficientError):
        await ds.handle_deployment_status(DeploymentStatusInput())
    monkeypatch.setattr(ds.authz, "is_platform_admin", lambda auth: True)
    assert (await ds.handle_deployment_status(DeploymentStatusInput())).shape == shapes.POSTGRES


@pytest.mark.asyncio
@pytest.mark.parametrize("default", [True, False])
async def test_a_lite_status_shows_moves_that_run_on_the_directory_it_serves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, default: bool
) -> None:
    """A Lite directory other than the default is named with `--path` in each move the
    status shows, so the move runs on the directory the status reports."""
    _Fakes(monkeypatch)
    monkeypatch.setattr(type(ds.settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(ds.pg, "enabled", lambda: False)
    monkeypatch.setattr(ds.settings, "storage", "chdb")
    monkeypatch.setattr(ds.settings, "storage_authority", "clickhouse")
    here = Settings.model_fields["chdb_path"].default if default else str(tmp_path / "team lite")
    monkeypatch.setattr(ds.settings, "chdb_path", here)
    out = await ds.handle_deployment_status(DeploymentStatusInput())
    assert out.shape == shapes.LITE and out.clickhouse.address == here
    assert out.next_moves
    parser = _parser()
    for m in out.next_moves:
        argv = shlex.split(m.command)
        assert argv[0] == "clickhouse-loom-lite"
        args = parser.parse_args(["lite", *argv[1:]])
        assert args.path == (None if default else here)


@pytest.mark.parametrize(
    ("argv", "said"),
    [
        (["lite", "--move"], "needs --to-clickhouse URL"),
        (["lite", "--move", "--restore-cleanup"], "separate runs"),
        (["lite", "--export", "--move"], "separate runs"),
        (["lite", "--to-clickhouse", "https://h"], "go with --move"),
        (["lite", "--export", "--to-postgres", "postgres://h/db"], "go with --move"),
        (["lite", "--release-source"], "go with --move"),
        (["lite", "--move", "--release-source", "--apply"], "--release-source goes without"),
        (
            ["lite", "--move", "--release-source", "--to-clickhouse", "https://h"],
            "--release-source goes without",
        ),
        (["lite", "--apply"], "goes with --restore-cleanup or --move"),
        (["lite", "--export", "--apply"], "goes with --restore-cleanup or --move"),
        (["lite", "--export"], "needs --out DIR"),
        (["lite", "--out", "b"], "go with --export"),
        (["lite", "--org", "dev"], "go with --export"),
        (["lite", "--move", "--to-clickhouse", "https://h", "--open"], "a start that serves"),
        (["lite", "--export", "--out", "b", "--ready-file", "r.json"], "a start that serves"),
        (["lite", "--restore-cleanup", "--stop-on-stdin-close"], "a start that serves"),
    ],
)
def test_loom_lite_takes_each_mode_s_flags_only_with_that_mode(
    argv: list[str], said: str, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import lite

    # A mode or a start that got past its refusal would run on the real data directory.
    monkeypatch.setattr(lite, "_under_lite", lambda *a: pytest.fail("a mode ran"))
    monkeypatch.setattr(lite, "run", lambda *a: pytest.fail("Lite started"))
    args = _parser().parse_args(argv)
    assert args.func(args) == 2
    assert said in capsys.readouterr().err


def test_loom_lite_releases_a_moved_directory_under_lite(monkeypatch: pytest.MonkeyPatch) -> None:
    """A moved Lite directory is one this process's settings do not name: its release runs
    `loom deployment move --release-source` under Lite's settings, on that directory."""
    from server.cli import lite

    ran: list[list[list[str]]] = []
    monkeypatch.setattr(lite, "_under_lite", lambda args, steps: ran.append(steps) or 0)
    args = _parser().parse_args(["lite", "--move", "--release-source"])
    assert args.func(args) == 0
    assert ran == [[["deployment", "move", "--release-source"]]]
