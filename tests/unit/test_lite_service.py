"""The Lite user service, with real files, sockets and locks in a private directory."""

from __future__ import annotations

import argparse
import json
import os
import plistlib
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from server.cli import _entrypoint, lite
from server.cli import lite_service as service


@pytest.fixture
def home(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.setattr(os, "geteuid", lambda: 501, raising=False)
    monkeypatch.setattr(os, "getuid", lambda: 501, raising=False)
    monkeypatch.setattr(service.shutil, "which", lambda name: name)
    return tmp_path


def test_lite_entry_points(
    monkeypatch: pytest.MonkeyPatch, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(lite, "run", lambda args: 42)
    monkeypatch.setattr(sys, "argv", ["clickhouse-loom-lite"])
    assert _entrypoint.lite_main() == 42
    assert _entrypoint.main(["lite"]) == 42
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(sys, "argv", ["clickhouse-loom-lite", "service", "status"])
    assert _entrypoint.lite_main() == 0
    assert "not installed" in capsys.readouterr().out
    assert _entrypoint.main(["lite", "service", "status"]) == 0
    assert "not installed" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("platform", "label", "separate"),
    [
        ("darwin", "com.clickhouse.loom-lite", False),
        ("darwin", "terminal", True),
        ("linux", "com.clickhouse.loom-lite", True),
    ],
)
def test_launchd_can_reap_both_children_after_a_supervisor_crash(
    monkeypatch: pytest.MonkeyPatch, platform: str, label: str, separate: bool
) -> None:
    sessions: list[bool] = []

    def spawn(argv: list[str], **kwargs: Any) -> None:
        sessions.append(kwargs.get("start_new_session", False))

    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(lite, "_WINDOWS", False)
    monkeypatch.setenv("XPC_SERVICE_NAME", label)
    monkeypatch.setattr(subprocess, "Popen", spawn)
    for module in ("loom_extractor", "server.cli"):
        lite._child(module, [], {})
    assert sessions == [separate, separate]


def test_install_keeps_the_location_on_either_side_of_the_subcommand(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    parsed: list[tuple[str | None, int]] = []

    def capture(args: argparse.Namespace) -> int:
        parsed.append((args.path, args.port))
        return 0

    monkeypatch.setattr(service, "run", capture)
    flags = ["--path", str(tmp_path), "--port", "7612"]
    assert _entrypoint.main(["lite", *flags, "service", "install"]) == 0
    assert _entrypoint.main(["lite", "service", "install", *flags]) == 0
    assert _entrypoint.main(["lite", "service", "install"]) == 0
    assert parsed == [(str(tmp_path), 7612), (str(tmp_path), 7612), (None, 7777)]


def _args(action: str, data: Path, port: int = 7777) -> argparse.Namespace:
    return argparse.Namespace(
        subcommand=action,
        path=str(data),
        port=port,
        open=False,
        restore_cleanup=False,
        ephemeral=False,
        ready_file=None,
        stop_on_stdin_close=False,
        apply=False,
        move=False,
        to_clickhouse=None,
        to_postgres=None,
        release_source=False,
        export=False,
        out=None,
        orgs=None,
        namespaces=None,
        follow=True,
    )


@pytest.mark.parametrize(
    ("flags", "named"),
    [
        (["--move", "--to-clickhouse", "https://u@ch:8443"], "--move, --to-clickhouse"),
        (["--move", "--to-postgres", "postgres://h/db"], "--move, --to-postgres"),
        (
            ["--export", "--out", "bundle", "--org", "a", "--namespace", "n"],
            "--export, --out, --org, --namespace",
        ),
        (["--restore-cleanup", "--apply"], "--apply, --restore-cleanup"),
        (["--move", "--release-source"], "--move, --release-source"),
    ],
)
def test_a_service_refuses_the_flags_of_a_run_that_serves_nothing(
    monkeypatch: pytest.MonkeyPatch,
    home: Path,
    capsys: pytest.CaptureFixture[str],
    flags: list[str],
    named: str,
) -> None:
    """A move's, an export's or a cleanup's flags before `service` would install a service
    that serves and runs none of them."""
    monkeypatch.setattr(service, "_manager", lambda: pytest.fail("a service was reached"))
    assert _entrypoint.main(["lite", *flags, "service", "install"]) == 2
    assert capsys.readouterr().err.strip() == f"Run service without {named}"


@pytest.mark.parametrize("entry", ["clickhouse-loom-lite", "loom"])
@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_definition_keeps_arguments_and_no_secrets(
    home: Path, monkeypatch: pytest.MonkeyPatch, platform: str, entry: str
) -> None:
    binary = home / "program files" / entry
    monkeypatch.setattr(sys, "argv", [str(binary)])
    monkeypatch.setenv("LOOM_JWT_SECRET", "never-in-the-unit")
    monkeypatch.setattr(sys, "platform", platform)
    target = service._Config(home / '文\u2028A\u2029B\u0085C & "quotes" \\ $HOME %h %% s', 9123)
    argv = [
        str(binary),
        *([] if entry == "clickhouse-loom-lite" else ["lite"]),
        "--path",
        str(target.data),
        "--port",
        "9123",
    ]
    manager = service._manager()
    definition = manager.definition(target)
    assert "never-in-the-unit" not in definition and "Environment" not in definition
    if platform == "darwin":
        assert manager.path == home / "Library/LaunchAgents/com.clickhouse.loom-lite.plist"
        agent = plistlib.loads(definition.encode())
        assert agent["ProgramArguments"] == argv
        assert agent["RunAtLoad"] and agent["KeepAlive"] and agent["ExitTimeOut"] == 35
        assert agent["StandardOutPath"] == agent["StandardErrorPath"] == str(target.log)
    else:
        assert manager.path == home / ".config/systemd/user/loom-lite.service"
        lines = definition.split("\n")
        line = next(s for s in lines if s.startswith("ExecStart=:"))
        assert r"\"quotes\" \\ $HOME %%h %%%% s" in line
        assert {
            "TimeoutStopSec=35",
            "Restart=on-failure",
            "WantedBy=default.target",
            "KillMode=mixed",
        } <= set(lines)
    assert manager.arguments(definition) == argv


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_user_service_lifecycle(
    home: Path, monkeypatch: pytest.MonkeyPatch, platform: str, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "platform", platform)
    manager = service._manager()
    data = home / "my data"
    port = lite._free_port()
    url = f"http://127.0.0.1:{port}"
    commands: list[tuple[str, ...]] = []
    pid = 0
    starts = 0
    ready = iter([False, True])

    def control(*args: str) -> str:
        nonlocal pid, starts
        if args[:2] == ("launchctl", "print"):
            return f"  pid = {pid}\n" if pid else ""
        if args[:3] == ("systemctl", "--user", "show"):
            load = "loaded" if manager.path.exists() else "not-found"
            return f"LoadState={load}\nMainPID={pid}\n"
        commands.append(args)
        if {"bootout", "disable", "stop"} & set(args):
            pid = 0
        if {"bootstrap", "enable", "start", "restart"} & set(args):
            if not pid or "restart" in args:
                starts += 1
                pid = 100 + starts
            (data / "lite.json").write_text(json.dumps({"pid": pid, "server_pid": 55, "url": url}))
        return ""

    def gone(pid: int, sig: int) -> None:
        assert sig == 0
        raise ProcessLookupError

    monkeypatch.setattr(service, "_control", control)
    monkeypatch.setattr(os, "kill", gone)
    monkeypatch.setattr(
        lite, "_running", lambda url: {"instance": "local:55", "status": "degraded"}
    )
    monkeypatch.setattr(lite, "_readiness", lambda url: (next(ready, True), []))
    monkeypatch.setattr(service.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(lite, "_OTHER_START_S", 1)
    install = _args("install", data, port)
    assert service.run(install) == 0
    assert next(ready, None) is None
    assert url in capsys.readouterr().out
    assert manager.path.stat().st_mode & 0o777 == 0o600
    assert data.stat().st_mode & 0o777 == 0o700
    if platform == "darwin":
        assert ("launchctl", "bootstrap", "gui/501", str(manager.path)) in commands
        assert (data / "logs").is_dir()
    else:
        assert ("systemctl", "--user", "daemon-reload") in commands
        assert ("systemctl", "--user", "enable", "--now", "loom-lite.service") in commands
    key = data / "loom.key"
    key.write_text("kept")
    lock = lite._lock(data)
    assert lock is not None
    try:
        assert service.run(install) == 0 and starts == 1
    finally:
        os.close(lock)
    assert service.run(_args("status", home)) == 0
    status = capsys.readouterr().out
    assert "101" in status and url in status and str(data) in status and "degraded" in status
    assert service.run(_args("restart", home)) == 0 and starts == 2
    assert service.run(_args("stop", home)) == 0 and pid == 0 and manager.path.exists()
    assert service.run(_args("start", home)) == 0 and starts == 3
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        new_port = busy.getsockname()[1]
        change = _args("install", data, new_port)
        assert service.run(change) == 1 and pid == 103
        assert service._installed(manager) == service._Config(data, port)
    url = f"http://127.0.0.1:{new_port}"
    assert service.run(change) == 0 and starts == 4
    assert service._installed(manager) == service._Config(data, new_port)
    assert service.run(_args("uninstall", home)) == 0 and pid == 0
    assert not manager.path.exists() and key.read_text() == "kept"
    if platform == "darwin":
        assert ("launchctl", "bootout", "gui/501/com.clickhouse.loom-lite") in commands
    else:
        assert ("systemctl", "--user", "disable", "--now", "loom-lite.service") in commands


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_logs_follow_the_installed_service(
    home: Path, monkeypatch: pytest.MonkeyPatch, platform: str
) -> None:
    monkeypatch.setattr(sys, "platform", platform)
    manager = service._manager()
    target = service._Config(home / "custom directory", 7778)
    manager.path.parent.mkdir(parents=True)
    manager.path.write_text(manager.definition(target))
    commands: list[list[str]] = []

    def log(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        commands.append(command)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(service.subprocess, "run", log)
    logs = _args("logs", home)
    assert service.run(logs) == 0
    logs.follow = False
    assert service.run(logs) == 0
    follow, once = commands
    assert "-f" in follow and "-f" not in once
    if platform == "darwin":
        assert follow[0] == "tail" and follow[-1] == str(target.log)
    else:
        assert follow[0] == "journalctl" and "--user" in follow and "loom-lite.service" in follow


@pytest.mark.parametrize("reason", ["port", "lock", "root", "unsupported", "no-systemd", "no-bus"])
def test_install_refusals(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], reason: str
) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    manager = service._manager()
    data = home / "lite"
    data.mkdir()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        port = sock.getsockname()[1]
        lock = lite._lock(data) if reason == "lock" else None
        if reason == "root":
            monkeypatch.setattr(os, "geteuid", lambda: 0)
        if reason == "unsupported":
            monkeypatch.setattr(sys, "platform", "freebsd")
        if reason == "no-systemd":
            monkeypatch.setattr(service.shutil, "which", lambda _: None)

        def systemctl(argv: tuple[str, ...], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            assert argv[:3] == ("systemctl", "--user", "show")
            return subprocess.CompletedProcess(argv, int(reason == "no-bus"), "", "no user bus")

        monkeypatch.setattr(service.subprocess, "run", systemctl)
        try:
            assert service.run(_args("install", data, port)) == 1
        finally:
            if lock is not None:
                os.close(lock)
    message = capsys.readouterr().err
    assert {"lock": "holds", "port": str(port), "root": "root"}.get(reason, "foreground") in message
    assert not manager.path.exists()


def test_a_service_refuses_port_0(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A service is found at the port its unit names, so it takes no free one."""
    monkeypatch.setattr(sys, "platform", "linux")
    manager = service._manager()
    data = home / "lite"
    data.mkdir()

    def systemctl(argv: tuple[str, ...], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(service.subprocess, "run", systemctl)
    assert service.run(_args("install", data, 0)) == 1
    assert "--port must be between 1 and 65535" in capsys.readouterr().err
    assert not manager.path.exists()


def test_status_requires_both_the_supervisor_and_its_server(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = service._Config(home, 7777)
    monkeypatch.setattr(lite, "_running", lambda url: {"instance": "local:55", "status": "ok"})
    for pid, server_pid, url in [(11, 55, config.url), (10, 56, config.url), (10, 55, "wrong")]:
        (home / "lite.json").write_text(json.dumps(dict(pid=pid, server_pid=server_pid, url=url)))
        assert config.health(10) is None
