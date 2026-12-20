"""Windows sign-in, service identity and shutdown with a private home and real file locks."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from dotenv import dotenv_values

from server.cli import _lite_windows as windows
from server.cli import lite, local_llm_preset
from server.cli import lite_service as service
from server.cli._paths import write_private
from server.core.llm_provider import KEY_ENV_BY_PROVIDER


def test_sign_in_and_extractor_can_import_a_per_user_install(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    flags = windows._LOGIN[: windows._LOGIN.index("-m")]
    probe = "from sys import flags as f; print(f.ignore_environment, f.safe_path, f.no_user_site)"
    result = subprocess.check_output([sys.executable, *flags, "-c", probe], text=True)
    assert result.strip() == "1 True 0"

    child = Mock()
    monkeypatch.setattr(lite, "_WINDOWS", True)
    monkeypatch.setattr(lite, "_child", child)
    monkeypatch.setenv("APPDATA", str(tmp_path))
    monkeypatch.setenv("LOOM_JWT_SECRET", "private")
    lite._Extractor(tmp_path / "extractor.log").start()
    env = child.call_args.args[2]
    assert env["APPDATA"] == str(tmp_path)
    assert "LOOM_JWT_SECRET" not in env


@pytest.fixture
def manager(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> windows.WindowsService:
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(lite, "_check_private", lambda data: None)
    python = tmp_path / "Program Files" / "python.exe"
    python.parent.mkdir()
    python.with_name("pythonw.exe").touch()
    monkeypatch.setattr(sys, "executable", str(python))
    monkeypatch.setattr(windows, "_created", lambda handle=None: "100.0")
    monkeypatch.setattr(windows, "_logon", lambda: "first")
    result = service._manager()
    assert isinstance(result, windows.WindowsService)
    return result


def _args(action: str, data: Path, port: int) -> argparse.Namespace:
    return argparse.Namespace(
        subcommand=action,
        path=str(data),
        port=port,
        open=False,
        apply=False,
        restore_cleanup=False,
        ephemeral=False,
        ready_file=None,
        stop_on_stdin_close=False,
        local_llm=None,
        follow=False,
    )


def test_windows_service_lifecycle(
    manager: windows.WindowsService,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data = tmp_path / "Loom Ω & 100%"
    port = lite._free_port()
    url = f"http://127.0.0.1:{port}"
    monkeypatch.setenv("LOOM_JWT_SECRET", "keep-this-out-of-the-definition")
    monkeypatch.setattr(sys, "argv", ["clickhouse-loom-lite.exe"])
    shortcuts: list[Path | None] = []

    def shortcut(python: Path | None, *, check_only: bool = False) -> None:
        if not check_only:
            shortcuts.append(python)

    monkeypatch.setattr(windows, "_shortcut", shortcut)
    starts: list[Path] = []
    locks: list[int] = []

    def spawn(python: Path, launch: str) -> Mock:
        assert Path(launch).is_dir()
        assert not locks
        starts.append(python)
        for directory in (manager.path.parent, data):
            fd = lite._lock(directory)
            assert fd is not None
            locks.append(fd)
        pid = 100 + len(starts)
        write_private(manager.pid, f"{pid} 100.0")
        write_private(data / "lite.json", json.dumps(dict(pid=pid, server_pid=77, url=url)))
        return Mock(pid=99, poll=lambda: None)

    def drain(seconds: float) -> None:
        assert manager.request.read_text() == manager.pid.read_text().split()[0]
        assert not (data / "lite.stop").exists()
        manager.pid.unlink()
        manager.request.unlink()
        (data / "lite.json").unlink()
        while locks:
            os.close(locks.pop())

    monkeypatch.setattr(windows, "_spawn", spawn)
    monkeypatch.setattr(windows.time, "sleep", drain)
    monkeypatch.setattr(lite, "_running", lambda url: {"instance": "test:77", "status": "ok"})
    monkeypatch.setattr(lite, "_readiness", lambda url: (True, []))
    install = _args("install", data, port)
    try:
        for name in ("", "windows.json", "stop", "supervisor.pid", "lite.lock", "sub/store"):
            reserved = manager.path.parent / name
            assert service.run(_args("install", reserved, port)) == 1
            assert not manager.path.exists()
        assert not shortcuts and not starts
        assert service.run(install) == 0
        binary = Path(sys.executable).with_name("pythonw.exe")
        assert starts == shortcuts == [binary]
        assert "keep-this-out" not in manager.path.read_text()
        assert service._installed(manager) == service._Config(data, port)
        assert service.run(install) == 0 and starts == [binary]
        assert service.run(_args("status", tmp_path, 1)) == 0
        status = capsys.readouterr().out
        assert url in status and "PID: 101" in status and "Health: ok" in status
        assert service.run(_args("restart", tmp_path, 1)) == 0 and len(starts) == 2
        assert service.run(_args("stop", tmp_path, 1)) == 0 and not locks
        assert manager.path.exists() and shortcuts[-1] == binary
        assert service.run(_args("start", tmp_path, 1)) == 0 and len(starts) == 3
        write_private(data / "loom.key", "preserve")
        assert service.run(_args("uninstall", tmp_path, 1)) == 0 and not locks
        assert not manager.path.exists() and shortcuts[-1] is None
        assert (data / "loom.key").read_text() == "preserve"
    finally:
        for fd in locks:
            os.close(fd)


@pytest.mark.parametrize("running", [True, False])
def test_reinstall_and_uninstall_cannot_race_to_update_the_shortcut(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    running: bool,
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    if running:
        write_private(manager.pid, "123 100.0")
    lock = lite._lock(manager.path.parent) if running else None
    attempts: list[int] = []

    def shortcut(python: Path | None, *, check_only: bool = False) -> None:
        assert python is not None
        attempts.append(service.run(_args("uninstall", config.data, config.port)))
        assert manager.path.is_file()

    def ready(current: windows.WindowsService, installed: service._Config) -> None:
        with current.changing():
            assert installed == config

    monkeypatch.setattr(windows, "_shortcut", shortcut)
    monkeypatch.setattr(windows, "_spawn", Mock())
    monkeypatch.setattr(service, "_wait_ready", ready)
    try:
        assert service.run(_args("install", config.data, config.port)) == 0
        assert attempts == [1]
    finally:
        if lock is not None:
            os.close(lock)


def test_stale_pid_cannot_stop_foreground_lite(
    manager: windows.WindowsService,
    tmp_path: Path,
) -> None:
    config = service._Config(tmp_path, 7777)
    write_private(manager.path, manager.definition(config))
    write_private(manager.pid, "13 100.0")
    write_private(manager.request, "13")
    write_private(tmp_path / "lite.json", json.dumps(dict(pid=13, server_pid=55, url=config.url)))
    assert manager.state().pid == 0
    assert not manager.pid.exists() and not manager.request.exists()
    manager.stop(manager.state())
    assert not manager.request.exists() and not (tmp_path / "lite.stop").exists()


def test_start_holds_the_command_lock_until_a_delayed_child_publishes_its_pid(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    locks: list[int] = []
    attempts: list[int] = []

    def delayed_child(seconds: float) -> None:
        attempts.append(service.run(_args("stop", config.data, config.port)))
        lock = lite._lock(manager.path.parent)
        assert lock is not None
        locks.append(lock)
        write_private(manager.pid, "123 100.0")

    def ready(current: windows.WindowsService, installed: service._Config) -> None:
        with current.changing():
            assert current.state().pid == 123

    monkeypatch.setattr(windows, "_spawn", Mock(return_value=Mock(poll=lambda: None)))
    monkeypatch.setattr(windows.time, "sleep", delayed_child)
    monkeypatch.setattr(service, "_wait_ready", ready)
    try:
        assert service.run(_args("start", config.data, config.port)) == 0
        assert attempts == [1]
    finally:
        for fd in locks:
            os.close(fd)


@pytest.mark.parametrize("replacement", ["456 100.0", "123 110.0"])
def test_start_without_a_pid_can_join_a_concurrent_sign_in(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    replacement: str,
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    monkeypatch.setattr(windows, "_spawn", Mock(return_value=Mock(poll=lambda: 0)))
    manager.start(manager.state(), "start")
    lock = lite._lock(manager.path.parent)
    assert lock is not None
    try:
        write_private(manager.pid, "123 100.0")
        assert manager.state().pid == 123
        write_private(manager.pid, replacement)
        with pytest.raises(service.ServiceError, match="replaced"):
            manager.state()
    finally:
        os.close(lock)


def test_timed_out_launch_cannot_start_after_a_successful_stop(
    manager: windows.WindowsService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    process = Mock(poll=lambda: None)
    start = Mock(return_value=process)
    monkeypatch.setattr(windows, "_spawn", start)
    monkeypatch.setattr(windows, "_TIMEOUT", 0)
    run = Mock()
    monkeypatch.setattr(lite, "run", run)
    assert service.run(_args("start", config.data, config.port)) == 1
    process.kill.assert_called_once()
    process.wait.assert_called_once()
    assert service.run(_args("stop", config.data, config.port)) == 0
    assert manager.serve(start.call_args.args[1]) == 1
    run.assert_not_called()
    assert not manager.pid.exists()


@pytest.mark.parametrize("replaced", [True, False])
def test_joining_start_fails_promptly_if_sign_in_exits_or_is_replaced(
    manager: windows.WindowsService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replaced: bool
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    write_private(manager.pid, "123 100.0")
    lock = lite._lock(manager.path.parent)
    assert lock is not None
    locks = [lock]

    def exit_during_start(seconds: float) -> None:
        assert locks, "readiness waited again after the sign-in supervisor exited"
        if replaced:
            assert manager.pid.read_text() == "123 100.0", (
                "readiness followed a different supervisor"
            )
            write_private(manager.pid, "456 100.0")
            return
        manager.pid.unlink()
        os.close(locks.pop())

    monkeypatch.setattr(windows.time, "sleep", exit_during_start)
    try:
        assert service.run(_args("start", config.data, config.port)) == 1
        assert bool(locks) == replaced
    finally:
        for fd in locks:
            os.close(fd)


def test_restart_after_crash_does_not_accept_the_previous_supervisors_pid(
    manager: windows.WindowsService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    write_private(manager.pid, "123 100.0")
    lock = lite._lock(manager.path.parent)
    assert lock is not None
    locks = [lock]

    def crash_then_start(seconds: float) -> None:
        if locks:
            assert manager.request.read_text() == "123"
            os.close(locks.pop())  # Exit without clearing either marker.
        else:
            assert not manager.pid.exists() and not manager.request.exists()
            new_lock = lite._lock(manager.path.parent)
            assert new_lock is not None
            locks.append(new_lock)
            write_private(manager.pid, "456 100.0")

    monkeypatch.setattr(windows.time, "sleep", crash_then_start)
    monkeypatch.setattr(windows, "_spawn", Mock(return_value=Mock(poll=lambda: None)))
    try:
        manager.start(manager.state(), "restart")
        assert manager.state().pid == 456
    finally:
        for fd in locks:
            os.close(fd)


@pytest.mark.parametrize("reused", [False, True])
def test_stop_escalates_only_for_the_same_hung_supervisor(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    reused: bool,
) -> None:
    write_private(manager.path, manager.definition(service._Config(tmp_path, 7777)))
    write_private(manager.pid, "123 100.0")
    lock = lite._lock(manager.path.parent)
    assert lock is not None
    locks = [lock]

    def terminate(handle: int, code: int) -> None:
        assert handle == 42 and manager.request.read_text() == "123"
        os.close(locks.pop())

    api = Mock(error=OSError)
    api.OpenProcess.return_value = 42
    api.TerminateProcess.side_effect = terminate
    con = Mock(PROCESS_QUERY_LIMITED_INFORMATION=1, PROCESS_TERMINATE=2, SYNCHRONIZE=4)
    event = Mock(WAIT_OBJECT_0=0)
    event.WaitForSingleObject.return_value = 0
    monkeypatch.setitem(sys.modules, "win32api", api)
    monkeypatch.setitem(sys.modules, "win32con", con)
    monkeypatch.setitem(sys.modules, "win32event", event)
    monkeypatch.setattr(windows, "_created", lambda handle: "101.0" if reused else "100.0")
    monkeypatch.setattr(windows, "_TIMEOUT", 0)
    try:
        assert service.run(_args("stop", tmp_path, 7777)) == int(reused)
        api.CloseHandle.assert_called_once_with(42)
        if reused:
            api.TerminateProcess.assert_not_called()
        else:
            api.TerminateProcess.assert_called_once_with(42, 1)
            assert not manager.pid.exists() and not manager.request.exists()
    finally:
        for fd in locks:
            os.close(fd)


@pytest.mark.parametrize("times_out", [False, True])
def test_restart_and_retries_wait_for_the_server_after_its_supervisor_exits(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    times_out: bool,
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    write_private(manager.pid, "123 100.0")
    supervisor = lite._lock(manager.path.parent)
    server = lite._lock(manager.path.parent, "server.lock")
    assert supervisor is not None and server is not None
    locks = [server, supervisor]
    launch = Mock()
    shortcut = Mock()
    monkeypatch.setattr(service, "_manager", lambda: manager)
    monkeypatch.setattr(manager, "_launch", launch)
    monkeypatch.setattr(windows, "_shortcut", shortcut)
    monkeypatch.setattr(windows, "_TIMEOUT", 0)
    monkeypatch.setattr(lite, "_STOP_S", 0 if times_out else 30)
    monkeypatch.setattr(windows, "_terminate_supervisor", lambda state: os.close(locks.pop()))
    monkeypatch.setattr(windows.time, "sleep", lambda seconds: os.close(locks.pop()))
    try:
        if times_out:
            for action in ("restart", "stop", "restart", "uninstall"):
                assert service.run(_args(action, config.data, config.port)) == 1
                assert manager.path.exists() and locks == [server]
                launch.assert_not_called()
                shortcut.assert_not_called()
            os.close(locks.pop())
            assert service.run(_args("stop", config.data, config.port)) == 0
        else:
            manager.start(manager.state(), "restart")
            launch.assert_called_once()
            assert not locks
    finally:
        for fd in locks:
            os.close(fd)


def test_start_reports_a_draining_server_even_without_a_supervisor_pid(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    launch = Mock()
    monkeypatch.setattr(service, "_manager", lambda: manager)
    monkeypatch.setattr(manager, "_launch", launch)
    monkeypatch.setattr(lite, "_STOP_S", 0)
    server = lite._lock(manager.path.parent, "server.lock")
    assert server is not None
    try:
        assert service.run(_args("start", config.data, config.port)) == 1
        assert "Retry the service command" in capsys.readouterr().err
        launch.assert_not_called()
    finally:
        os.close(server)


def test_queued_sign_in_honors_stop_until_start_or_next_login(
    manager: windows.WindowsService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = service._Config(tmp_path / "store", 7777)
    write_private(manager.path, manager.definition(config))
    run = Mock(return_value=0)
    monkeypatch.setattr(lite, "run", run)
    assert service.run(_args("stop", config.data, config.port)) == 0
    assert manager.serve() == 0
    run.assert_not_called()
    assert manager.serve(str(tmp_path)) == 0
    run.assert_called_once()
    assert service.run(_args("stop", config.data, config.port)) == 0
    monkeypatch.setattr(windows, "_logon", lambda: "next")
    assert manager.serve() == 0
    assert run.call_count == 2


def test_stop_during_sign_in_cannot_claim_success_before_the_pid_is_published(
    manager: windows.WindowsService, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    write_private(manager.path, manager.definition(service._Config(tmp_path, 7777)))
    lock = lite._lock(manager.path.parent)
    assert lock is not None
    try:
        assert service.run(_args("stop", tmp_path, 7777)) == 1
        result = capsys.readouterr()
        assert "Retry" in result.err and "Stopped" not in result.out
    finally:
        os.close(lock)


def test_failed_definition_write_leaves_the_link_alone_and_uninstall_removes_an_orphan(
    manager: windows.WindowsService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shortcut = Mock()
    monkeypatch.setattr(windows, "_shortcut", shortcut)
    monkeypatch.setattr(windows, "write_private", Mock(side_effect=PermissionError("read only")))
    assert service.run(_args("install", tmp_path / "store", lite._free_port())) == 1
    shortcut.assert_called_once_with(Path(sys.executable).with_name("pythonw.exe"), check_only=True)
    assert not manager.path.exists()
    assert service.run(_args("uninstall", tmp_path, 7777)) == 0
    shortcut.assert_called_with(None)


def test_install_reports_a_shared_profile_before_registering(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def check(directory: Path) -> None:
        if directory == manager.path.parent:
            raise SystemExit(f"Use a private Loom Lite directory: {directory}")

    shortcut = Mock()
    monkeypatch.setattr(windows, "_shortcut", shortcut)
    monkeypatch.setattr(lite, "_check_private", check)
    with pytest.raises(SystemExit, match="private Loom Lite directory"):
        service.run(_args("install", tmp_path / "private", lite._free_port()))
    shortcut.assert_not_called()
    assert not manager.path.exists()


def test_login_owns_the_pid_and_writes_both_streams(
    manager: windows.WindowsService,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = service._Config(tmp_path / "store", 7512)
    write_private(manager.path, manager.definition(config))
    monkeypatch.setattr(lite, "_WINDOWS", True)

    def supervisor(args: argparse.Namespace) -> int:
        assert manager.state().pid == os.getpid()
        assert args.path == str(config.data) and args.port == config.port
        assert manager.serve() == 0  # A second login cannot run two supervisors.
        for i in range(60):
            print(i)
        print("last message", file=sys.stderr)
        manager.request.touch()
        with pytest.raises(KeyboardInterrupt):
            lite._check_stop(config.data, args.service_stop)
        lite._check_stop(config.data)  # A foreground supervisor ignores a service stop.
        return 0

    monkeypatch.setattr(lite, "run", supervisor)
    assert manager.serve() == 0
    assert manager.state().pid == 0 and not manager.request.exists()
    assert manager.logs(config, False) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 50 and lines[0] == "11" and lines[-1] == "last message"


@pytest.mark.parametrize("local_models", ["", "ollama"])
def test_sign_in_runs_the_local_llm_step_with_no_option_and_no_stdin(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    local_models: str,
) -> None:
    """The sign-in start's arguments carry no `--local-llm`, and pythonw gives it no
    stdin, so the step reads LOOM_LOCAL_MODELS alone and never asks."""
    config = service._Config(tmp_path / "store", lite._free_port())
    write_private(manager.path, manager.definition(config))
    preset = local_llm_preset.preset(local_llm_preset.LITE_BASE_URL)
    for name in ("LOOM_ENV_FILE", "LOOM_LLM_PROVIDER", "LOOM_LLM_MODEL", "LOOM_JWT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    for name in (*KEY_ENV_BY_PROVIDER.values(), *preset):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_LOCAL_MODELS", local_models)
    monkeypatch.setattr(sys, "stdin", None)
    # A terminal would be asked: Ollama answers on a new directory with no LLM chosen.
    monkeypatch.setattr(local_llm_preset, "ollama_answers", lambda: True)
    monkeypatch.setattr(local_llm_preset, "served_models", lambda base_url: None)
    # Stubs for what starts the server: its port probe, its model fetch, its children.
    monkeypatch.setattr(lite, "_running", lambda url: None)
    monkeypatch.setattr(lite, "_fetch_model", lambda settings, env, service_stop: True)
    started: list[Any] = []

    def supervise(args: argparse.Namespace, settings: Any, *rest: object) -> int:
        started.append(settings)
        return 0

    monkeypatch.setattr(lite, "_supervise", supervise)
    assert manager.serve() == 0
    assert len(started) == 1
    settings_file = config.data / lite.SETTINGS_FILE
    log = config.log.read_text(encoding="utf-8")
    assert "Traceback" not in log
    if not local_models:
        assert not settings_file.exists() and started[0].llm_provider != "local"
        return
    assert dotenv_values(settings_file) == preset
    assert started[0].llm_provider == "local"
    assert local_llm_preset.CHOSEN.format(model=local_llm_preset.model()) in log


def test_invalid_windows_service_does_not_launch_a_command(
    manager: windows.WindowsService,
    tmp_path: Path,
) -> None:
    write_private(
        manager.path, json.dumps(["other.exe", "--path", str(tmp_path), "--port", "7777"])
    )
    with pytest.raises(service.ServiceError, match="Cannot read"):
        service._installed(manager)


@pytest.mark.parametrize("conflict", [True, False])
def test_failed_registration_preserves_the_previous_install(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    conflict: bool,
) -> None:
    old = service._Config(tmp_path / "old", lite._free_port())
    write_private(manager.path, manager.definition(old))
    failure = service.ServiceError("occupied")
    shortcut = Mock(side_effect=[failure] if conflict else [None, failure])
    monkeypatch.setattr(windows, "_shortcut", shortcut)
    install = _args("install", tmp_path / "new", lite._free_port())
    assert service.run(install) == 1
    assert service._installed(manager) == old
    assert shortcut.call_count == (1 if conflict else 2)


@pytest.mark.parametrize("failed_write", [True, False])
def test_failed_reinstall_relaunches_the_old_service_after_unlocking(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failed_write: bool,
) -> None:
    old = service._Config(tmp_path / "old", lite._free_port())
    write_private(manager.path, manager.definition(old))
    write_private(manager.pid, "123 100.0")
    lock = lite._lock(manager.path.parent)
    assert lock is not None
    locks = [lock]

    def drain(seconds: float) -> None:
        manager.pid.unlink()
        manager.request.unlink()
        os.close(locks.pop())

    def save(path: Path, text: str) -> None:
        if failed_write and path == manager.path:
            raise PermissionError("read only")
        write_private(path, text)

    def spawn(python: Path, launch: str) -> Mock:
        with manager._idle():
            assert service._installed(manager) == old
        return Mock()

    start = Mock(side_effect=spawn)
    monkeypatch.setattr(windows.time, "sleep", drain)
    monkeypatch.setattr(windows, "write_private", save)
    monkeypatch.setattr(windows, "_shortcut", Mock(side_effect=[None, OSError("link denied")]))
    monkeypatch.setattr(windows, "_spawn", start)
    try:
        assert service.run(_args("install", tmp_path / "new", lite._free_port())) == 1
        start.assert_called_once()
        assert start.call_args.args[0] == Path(sys.executable).with_name("pythonw.exe")
    finally:
        for fd in locks:
            os.close(fd)


def test_old_sign_in_cannot_start_a_replacement_environment(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = service._Config(tmp_path / "store", 7512)
    write_private(manager.path, manager.definition(config))
    current = Path(sys.executable).with_name("pythonw.exe")
    run = Mock(return_value=0)
    monkeypatch.setattr(lite, "run", run)
    monkeypatch.setattr(sys, "executable", str(tmp_path / "old" / "pythonw.exe"))
    assert manager.serve() == 1
    run.assert_not_called()
    assert not manager.pid.exists() and not config.data.exists()

    monkeypatch.setattr(sys, "executable", str(current))
    lock = lite._lock(manager.path.parent)
    assert lock is not None
    locks = [lock]
    monkeypatch.setattr(windows.time, "sleep", lambda seconds: os.close(locks.pop()))
    try:
        assert manager.serve() == 0
        run.assert_called_once()
    finally:
        for fd in locks:
            os.close(fd)


def test_uninstall_wins_before_sign_in_takes_the_lock(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = service._Config(tmp_path / "store", 7512)
    write_private(manager.path, manager.definition(config))
    lock = lite._lock

    def after_removal(directory: Path) -> int | None:
        manager.path.unlink()
        return lock(directory)

    run = Mock(return_value=0)
    monkeypatch.setattr(lite, "run", run)
    monkeypatch.setattr(lite, "_lock", after_removal)
    assert manager.serve() == 1
    run.assert_not_called()


@pytest.mark.parametrize("failure", [SystemExit("damaged key"), RuntimeError("startup failed")])
def test_windowless_startup_errors_reach_the_log(
    manager: windows.WindowsService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: BaseException,
) -> None:
    config = service._Config(tmp_path / "store", 7512)
    write_private(manager.path, manager.definition(config))
    monkeypatch.setattr(lite, "run", Mock(side_effect=failure))
    with pytest.raises(type(failure)):
        manager.serve()
    assert str(failure) in config.log.read_text(encoding="utf-8")
    assert manager.state().pid == 0


def test_stop_during_model_download_closes_the_pipe_and_reaps_the_child(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import MagicMock

    settings = argparse.Namespace(
        embedding_model="local:bge-small", local_embedding_model_dir=tmp_path
    )
    request = tmp_path / "stop"
    proc = MagicMock()
    proc.__enter__.return_value = proc
    proc.poll.return_value = None
    child = Mock(return_value=proc)
    monkeypatch.setattr(lite, "_child", child)
    monkeypatch.setattr(lite, "_WINDOWS", True)
    monkeypatch.setattr(lite.signal, "signal", lambda *args: None)

    def interrupt(seconds: float) -> None:
        staging = Path(child.call_args.args[1][0])
        (staging / "model.partial").write_bytes(b"partial")
        (staging.parent / "other.partial").touch()
        request.touch()

    monkeypatch.setattr(lite.time, "sleep", interrupt)
    with pytest.raises(KeyboardInterrupt):
        lite._fetch_model(settings, {}, request)
    assert child.call_args.kwargs["stderr"] is sys.stderr
    assert child.call_args.args[0] == "server.embedding.local_models"
    staging = Path(child.call_args.args[1][0])
    assert not staging.exists()
    assert (staging.parent / "other.partial").exists()
    proc.stdin.close.assert_called_once()
    proc.wait.assert_called_once()
