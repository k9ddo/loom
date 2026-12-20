"""Run the ordinary Lite supervisor at login for the current user."""

from __future__ import annotations

import argparse
import json
import os
import plistlib
import re
import shlex
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol
from xml.parsers.expat import ExpatError

from server.cli import lite
from server.cli._paths import write_private

_UNIT = "loom-lite.service"
_TIMEOUT = int(lite._STOP_S) + 5
_MANUAL = "Run clickhouse-loom-lite in a terminal to serve in the foreground."
# The `loom lite` flags a service refuses, by argparse name: those of a start in the
# foreground, and those of a run that serves nothing (a restore cleanup, a move, an export).
_SERVICE_REFUSES = {
    "open": "--open",
    "apply": "--apply",
    "restore_cleanup": "--restore-cleanup",
    "ephemeral": "--ephemeral",
    "ready_file": "--ready-file",
    "stop_on_stdin_close": "--stop-on-stdin-close",
    "move": "--move",
    "to_clickhouse": "--to-clickhouse",
    "to_postgres": "--to-postgres",
    "release_source": "--release-source",
    "export": "--export",
    "out": "--out",
    "orgs": "--org",
    "namespaces": "--namespace",
}


class ServiceError(Exception):
    """A service command the user can correct or retry."""


def _executable() -> list[str]:
    # Keep the invoking environment even when the login PATH has no pipx or uv.
    if sys.platform == "win32":
        return [sys.executable, "-m", "server.cli", "lite"]
    entry = Path(sys.argv[0])
    if entry.name in {"clickhouse-loom-lite", "loom"}:
        path = Path(shutil.which(sys.argv[0]) or entry).absolute()
        return [str(path)] if entry.name == "clickhouse-loom-lite" else [str(path), "lite"]
    return [sys.executable, "-m", "server.cli", "lite"]


@dataclass(frozen=True)
class _Config:
    data: Path
    port: int

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def log(self) -> Path:
        return self.data / "logs" / "lite.log"

    def command(self) -> list[str]:
        return [*_executable(), "--path", str(self.data), "--port", str(self.port)]

    def health(self, pid: int) -> str | None:
        # A foreground start or a stale file must not make a failed service look ready.
        known = lite._running_file(self.data)
        if not pid or not known or known.get("pid") != pid or known.get("url") != self.url:
            return None
        body = lite._running(self.url)
        if body and lite._is_process(body, known["server_pid"]):
            return str(body["status"])
        return None


@dataclass(frozen=True)
class _State:
    loaded: bool
    pid: int = 0
    failed: bool = False
    created: str = ""  # Windows checks the process creation time before a forced stop.


def _control(*command: str) -> str:
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode:
        # launchctl print reports an absent service with EX_NO_SUCH_SERVICE.
        if command[:2] == ("launchctl", "print") and result.returncode == 113:
            return ""
        if (
            command[:3] == ("systemctl", "--user", "show")
            and "LoadState=not-found" in result.stdout
        ):
            return result.stdout
        raise ServiceError(f"{' '.join(command)} failed: {result.stderr.strip()}. {_MANUAL}")
    return result.stdout


class _LaunchAgent:
    def __init__(self) -> None:
        self.path = Path.home() / "Library/LaunchAgents" / f"{lite.LAUNCH_AGENT_LABEL}.plist"
        self.domain = f"gui/{os.getuid()}"
        self.target = f"{self.domain}/{lite.LAUNCH_AGENT_LABEL}"

    def definition(self, config: _Config) -> str:
        return plistlib.dumps(
            {
                "Label": lite.LAUNCH_AGENT_LABEL,
                "ProgramArguments": config.command(),
                "RunAtLoad": True,
                "KeepAlive": True,
                "ExitTimeOut": _TIMEOUT,
                "StandardOutPath": str(config.log),
                "StandardErrorPath": str(config.log),
            }
        ).decode()

    def arguments(self, text: str) -> list[str]:
        plist = plistlib.loads(text.encode())
        if plist["Label"] != lite.LAUNCH_AGENT_LABEL:
            raise ValueError("unexpected launch agent label")
        return list(plist["ProgramArguments"])

    def state(self) -> _State:
        info = _control("launchctl", "print", self.target)
        match = re.search(r"^\s*pid = (\d+)$", info, re.MULTILINE)
        failed = not match and "last exit code = " in info and "(never exited)" not in info
        return _State(bool(info), int(match[1]) if match else 0, failed)

    def stop(self, state: _State) -> None:
        if not state.loaded:
            return
        # Unload before starting again. KeepAlive would respawn a stopped job.
        _control("launchctl", "bootout", self.target)
        deadline = time.monotonic() + _TIMEOUT
        while time.monotonic() < deadline:
            if not self.state().loaded:
                if not state.pid:
                    return
                try:
                    os.kill(state.pid, 0)
                except ProcessLookupError:
                    return
            time.sleep(lite._HEALTH_POLL_S)
        raise ServiceError("launchd did not finish stopping Loom Lite")

    def start(self, state: _State, action: str) -> None:
        if action == "restart":
            self.stop(state)
        if not state.loaded or action == "restart":
            _control("launchctl", "bootstrap", self.domain, str(self.path))
        elif not state.pid:
            _control("launchctl", "kickstart", self.target)

    def uninstall(self, state: _State) -> None:
        self.stop(state)
        self.path.unlink()

    def logs(self, config: _Config, follow: bool) -> int:
        command = ["tail", "-n", "50", str(config.log)]
        if follow:
            command.insert(1, "-f")
        return subprocess.run(command, check=False).returncode


class _Systemd:
    def __init__(self) -> None:
        root = os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config"
        self.path = Path(root) / "systemd/user" / _UNIT

    def definition(self, config: _Config) -> str:
        # Double quotes and backslashes use C escapes. ':' disables $ expansion,
        # while %% quotes a literal percent for the unit specifier pass.
        argv = config.command()
        command = " ".join(json.dumps(arg, ensure_ascii=False) for arg in argv).replace("%", "%%")
        return (
            "[Unit]\nDescription=Loom Lite\n\n[Service]\n"
            f"ExecStart=:{command}\n"
            "Restart=on-failure\nRestartSec=5\nKillMode=mixed\n"
            f"TimeoutStopSec={_TIMEOUT}\n\n[Install]\nWantedBy=default.target\n"
        )

    def arguments(self, text: str) -> list[str]:
        # Unicode line separators can be part of a quoted path.
        command = next((s for s in text.split("\n") if s.startswith("ExecStart=:")), "")
        return shlex.split(command.removeprefix("ExecStart=:").replace("%%", "%"))

    def state(self) -> _State:
        info = _control("systemctl", "--user", "show", "-p", "LoadState,ActiveState,MainPID", _UNIT)
        fields = dict(line.split("=", 1) for line in info.splitlines() if "=" in line)
        return _State(
            fields.get("LoadState") == "loaded",
            int(fields.get("MainPID", 0)),
            fields.get("ActiveState") in {"inactive", "failed"},
        )

    def stop(self, state: _State) -> None:
        _control("systemctl", "--user", "stop", _UNIT)

    def start(self, state: _State, action: str) -> None:
        if action == "install":
            _control("systemctl", "--user", "daemon-reload")
            _control("systemctl", "--user", "enable", "--now", _UNIT)
        else:
            _control("systemctl", "--user", action, _UNIT)

    def uninstall(self, state: _State) -> None:
        _control("systemctl", "--user", "disable", "--now", _UNIT)
        self.path.unlink()
        _control("systemctl", "--user", "daemon-reload")

    def logs(self, config: _Config, follow: bool) -> int:
        command = ["journalctl", "--user", "-u", _UNIT, "-n", "50", "--no-pager"]
        if follow:
            command.insert(1, "-f")
        return subprocess.run(command, check=False).returncode


class _Manager(Protocol):
    path: Path

    def definition(self, config: _Config) -> str: ...
    def arguments(self, text: str) -> list[str]: ...
    def state(self) -> _State: ...
    def start(self, state: _State, action: str) -> None: ...
    def stop(self, state: _State) -> None: ...
    def uninstall(self, state: _State) -> None: ...
    def logs(self, config: _Config, follow: bool) -> int: ...


def _manager() -> _Manager:
    if sys.platform == "win32":
        from server.cli._lite_windows import WindowsService

        return WindowsService()
    if sys.platform not in {"linux", "darwin"}:
        raise ServiceError(
            f"User services need Windows, macOS or Linux with systemd --user. {_MANUAL}"
        )
    if os.geteuid() == 0:
        raise ServiceError("Run the service as your own user, without root or sudo")
    if sys.platform == "darwin":
        return _LaunchAgent()
    if not shutil.which("systemctl"):
        raise ServiceError(f"systemd --user is unavailable. {_MANUAL}")
    return _Systemd()


def _installed(manager: _Manager, *, interpreter: Path | None = None) -> _Config | None:
    try:
        if manager.path.is_symlink():
            raise ServiceError(f"Refusing to manage a symlink at {manager.path}")
        text = manager.path.read_text(encoding="utf-8")
        argv = manager.arguments(text)
        match argv:
            case [exe, *prefix, "--path", data, "--port", port] if Path(data).is_absolute():
                # A delayed Windows sign-in must not run a replacement environment's
                # store. Compare directories without resolving virtual environment links.
                if interpreter is not None and Path(exe).parent != interpreter.parent:
                    return None
                if (
                    (Path(exe).name == "clickhouse-loom-lite" and not prefix)
                    or (Path(exe).name == "loom" and prefix == ["lite"])
                    or prefix == ["-m", "server.cli", "lite"]
                ):
                    return _Config(Path(data), int(port))
        raise ValueError("unexpected arguments")
    except FileNotFoundError:
        return None
    except (KeyError, TypeError, ValueError, ExpatError, plistlib.InvalidFileException) as exc:
        raise ServiceError(f"Cannot read a Lite service from {manager.path}") from exc


def _check_start(config: _Config, running: _Config | None) -> None:
    if not 1 <= config.port <= 65535:
        raise ServiceError("--port must be between 1 and 65535")
    lite._prepare_data(config.data)
    if not running or running.data != config.data:
        lock = lite._lock(config.data)
        if lock is None:
            raise ServiceError(f"Another Loom Lite holds {config.data}. Stop it first.")
        os.close(lock)
    if (not running or running.port != config.port) and (exc := lite._port_error(config.port)):
        raise ServiceError(f"Port {config.port} is unavailable. Pass --port. {exc}") from exc


def _wait_ready(manager: _Manager, config: _Config) -> None:
    deadline = time.monotonic() + lite._OTHER_START_S
    logs = "journalctl --user -u " + _UNIT if isinstance(manager, _Systemd) else str(config.log)
    print(f"Waiting for Loom Lite at {config.url}. Logs: {logs}", flush=True)
    while time.monotonic() < deadline:
        state = manager.state()
        if config.health(state.pid) is not None and lite._readiness(config.url)[0]:
            print(f"Loom Lite is ready at {config.url}")
            return
        # Windows start has already waited for the PID or the process to exit.
        if not state.loaded or state.failed or (sys.platform == "win32" and not state.pid):
            break
        time.sleep(lite._HEALTH_POLL_S)
    raise ServiceError(f"Loom Lite did not become ready. Check {logs}")


def _start(manager: _Manager, args: argparse.Namespace, installed: _Config | None) -> _Config:
    state = manager.state()
    config = installed
    if args.subcommand == "install":
        if state.loaded and not installed:
            raise ServiceError(f"Another service is loaded without {manager.path}")
        config = _Config(lite._data(args), args.port)
        if any(ord(c) < 32 for arg in config.command() for c in arg):
            raise ServiceError("Use paths without control characters")
    assert config is not None
    if sys.platform == "win32" and config.data.is_relative_to(manager.path.parent.resolve()):
        raise ServiceError("Use a data directory outside the service control directory")
    _check_start(config, installed if state.pid else None)
    if isinstance(manager, _LaunchAgent):
        config.log.parent.mkdir(mode=0o700, exist_ok=True)
    if args.subcommand == "install":
        text = manager.definition(config)
        if sys.platform == "win32":
            from server.cli._lite_windows import WindowsService

            assert isinstance(manager, WindowsService)
            state = manager.install(state, text)
        elif not installed or manager.path.read_text(encoding="utf-8") != text:
            if installed and state.loaded:
                manager.stop(state)
                state = _State(False)
            write_private(manager.path, text)
    manager.start(state, args.subcommand)
    return config


def _manage(manager: _Manager, args: argparse.Namespace) -> int | _Config:
    action = args.subcommand
    installed = _installed(manager)
    if action == "install":
        return _start(manager, args, installed)
    elif installed is None:
        if action not in {"status", "uninstall"}:
            raise ServiceError("Run loom lite service install first")
        if action == "uninstall" and sys.platform == "win32":
            # The Startup link can outlive a missing service definition.
            manager.uninstall(manager.state())
        print("Loom Lite service is not installed")
    elif action == "status":
        state = manager.state()
        print(f"Installed: {manager.path}")
        print(f"Loaded: {state.loaded}  Running: {bool(state.pid)}  PID: {state.pid or '-'}")
        print(f"URL: {installed.url}\nData: {installed.data}")
        print(f"Health: {installed.health(state.pid) or 'unavailable'}")
    elif action == "logs":
        return manager.logs(installed, args.follow)
    elif action == "uninstall":
        manager.uninstall(manager.state())
        print(f"Removed the Loom Lite service. Data kept in {installed.data}")
    elif action == "stop":
        manager.stop(manager.state())
        print("Stopped Loom Lite")
    else:
        return _start(manager, args, installed)
    return 0


def run(args: argparse.Namespace) -> int:
    lite._configure_output()
    given = [flag for name, flag in _SERVICE_REFUSES.items() if getattr(args, name)]
    if given:
        print(f"Run service without {', '.join(given)}", file=sys.stderr)
        return 2
    try:
        manager = _manager()
        if sys.platform == "win32" and args.subcommand not in {"status", "logs"}:
            from server.cli._lite_windows import WindowsService

            assert isinstance(manager, WindowsService)
            with manager.changing():
                result = _manage(manager, args)
        else:
            result = _manage(manager, args)
        if isinstance(result, _Config):
            # Release the command lock before waiting so stop can interrupt startup.
            _wait_ready(manager, result)
            return 0
        return result
    except (OSError, ServiceError) as exc:
        print(f"loom lite service: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
