"""A per-user Windows Startup shortcut and the Lite supervisor it starts."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
import traceback
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

from server.cli import lite
from server.cli._paths import write_private
from server.cli.lite_service import _TIMEOUT, ServiceError, _Config, _installed, _State

# Ignore PYTHON* and the working directory while keeping pip's user site.
_LOGIN = ["-E", "-P", "-m", "server.cli._lite_windows"]


def _shortcut(python: Path | None, *, check_only: bool = False) -> None:
    """Register the windowless interpreter, or remove only our own link."""
    import pythoncom
    from win32com.shell import shell

    try:
        startup = Path(shell.SHGetKnownFolderPath(shell.FOLDERID_Startup))
        path = startup / "ClickHouse Loom Lite.lnk"
        link: Any = pythoncom.CoCreateInstance(
            shell.CLSID_ShellLink, None, pythoncom.CLSCTX_INPROC_SERVER, shell.IID_IShellLink
        )
        file = link.QueryInterface(pythoncom.IID_IPersistFile)
        arguments = subprocess.list2cmdline(_LOGIN)
        if path.is_symlink():
            raise ServiceError(f"Refusing to manage a symlink at {path}")
        if path.exists():
            file.Load(str(path))
            if link.GetArguments() != arguments:
                raise ServiceError(f"Another shortcut occupies {path}")
        if check_only:
            return
        if python is None:
            path.unlink(missing_ok=True)
            return
        link.SetPath(str(python))
        link.SetArguments(arguments)
        link.SetWorkingDirectory(str(python.parent))
        link.SetDescription("Run ClickHouse Loom Lite at sign-in")
        file.Save(str(path), True)
    except pythoncom.com_error as exc:
        raise ServiceError(f"Cannot manage the Loom Lite Startup shortcut: {exc}") from exc


def _windowless(executable: str) -> Path:
    python = Path(executable).with_name("pythonw.exe")
    if not python.is_file():
        raise ServiceError(f"Cannot find {python}. Reinstall Lite with Windows Python.")
    return python


def _spawn(python: Path, launch: str) -> subprocess.Popen[bytes]:
    # Match sign-in even on the initial start. Do not inherit the installing shell's keys.
    import win32api
    import win32con
    import win32profile
    import win32security

    try:
        token = win32security.OpenProcessToken(
            win32api.GetCurrentProcess(), win32con.TOKEN_QUERY | win32con.TOKEN_DUPLICATE
        )
        env = win32profile.CreateEnvironmentBlock(int(token), False)
    except win32api.error as exc:
        raise ServiceError(f"Cannot load the Windows user environment: {exc}") from exc
    return subprocess.Popen(
        [str(python), *_LOGIN, launch],
        cwd=python.parent,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _created(handle: int | None = None) -> str:
    import win32api
    import win32process

    if handle is None:
        handle = win32api.GetCurrentProcess()
    return str(win32process.GetProcessTimes(handle)["CreationTime"].timestamp())


def _logon() -> str:
    """Distinguish a delayed Startup shortcut from the next sign-in."""
    import win32api
    import win32con
    import win32security

    try:
        token = win32security.OpenProcessToken(win32api.GetCurrentProcess(), win32con.TOKEN_QUERY)
        stats = win32security.GetTokenInformation(token, win32security.TokenStatistics)
        logon = stats["AuthenticationId"]
        # A logon ID is unique only until the machine restarts.
        session: object = win32security.LsaGetLogonSessionData(logon)
        if not isinstance(session, dict) or not session.get("LogonTime"):
            raise ServiceError("Run Loom Lite as a signed-in Windows user")
        return f"{logon} {session['LogonTime'].timestamp()}"
    except win32api.error as exc:
        raise ServiceError(f"Cannot identify this Windows sign-in: {exc}") from exc


def _terminate_supervisor(state: _State) -> None:
    """After the grace period, close the supervisor's pipes by ending it."""
    import win32api
    import win32con
    import win32event

    access = (
        win32con.PROCESS_QUERY_LIMITED_INFORMATION
        | win32con.PROCESS_TERMINATE
        | win32con.SYNCHRONIZE
    )
    try:
        handle = win32api.OpenProcess(access, False, state.pid)
        try:
            # Compare and terminate through the same handle. Windows reuses PIDs.
            if _created(handle) != state.created:
                raise ServiceError("The supervisor PID now belongs to another process")
            win32api.TerminateProcess(handle, 1)
            if win32event.WaitForSingleObject(handle, 5000) != win32event.WAIT_OBJECT_0:
                raise ServiceError("Windows did not finish stopping Loom Lite")
        finally:
            win32api.CloseHandle(handle)
    except win32api.error as exc:
        raise ServiceError(f"Cannot stop the Windows supervisor: {exc}") from exc


class WindowsService:
    def __init__(self) -> None:
        root = Path.home() / ".loom" / "service"
        if root.exists():
            # The saved interpreter runs under this user's account.
            lite._check_private(root)
        self.path = root / "windows.json"
        self.pid = root / "supervisor.pid"
        self.request = root / "stop"
        self.stopped = root / "stopped-logon"
        self._expected: _State | None = None

    def definition(self, config: _Config) -> str:
        return json.dumps(config.command())

    def arguments(self, text: str) -> list[str]:
        argv = json.loads(text)
        if (
            not isinstance(argv, list)
            or not all(isinstance(arg, str) for arg in argv)
            or len(argv) != 8
            or not Path(argv[0]).is_absolute()
            or argv[1:4] != ["-m", "server.cli", "lite"]
        ):
            raise ValueError("unexpected Windows service command")
        return argv

    def _wait_for_server(self) -> None:
        # The server can outlive a hung supervisor. Its own lock also protects
        # later retries if it takes longer to drain than this command waits.
        deadline = time.monotonic() + lite._STOP_S
        while (lock := lite._lock(self.path.parent, "server.lock")) is None:
            if time.monotonic() >= deadline:
                raise ServiceError("The server is still stopping. Retry the service command.")
            time.sleep(lite._HEALTH_POLL_S)
        os.close(lock)

    def _clear_markers(self) -> None:
        """Remove stale state while holding the supervisor lock."""
        self.pid.unlink(missing_ok=True)
        self.request.unlink(missing_ok=True)

    def state(self) -> _State:
        # A venv launcher can have a different PID. Only trust the PID while the
        # supervisor holds its own lock, independent of the foreground data lock.
        loaded = self.path.is_file()
        # A server may still be draining after its supervisor removed the PID.
        # Report a timeout here, before starting a windowless interpreter.
        if self.pid.is_file() or (self.path.parent / "server.lock").is_file():
            lock = lite._lock(self.path.parent)
            if lock is None:
                try:
                    number, created = self.pid.read_text().split()
                    pid = int(number)
                except FileNotFoundError:
                    return _State(loaded)
                except ValueError as exc:
                    raise ServiceError(f"Invalid supervisor PID in {self.pid}") from exc
                if pid <= 0:
                    raise ServiceError(f"Invalid supervisor PID in {self.pid}")
                observed = _State(loaded, pid, created=created)
                if self._expected is not None:
                    if self._expected.pid and observed != self._expected:
                        raise ServiceError("Another supervisor replaced Loom Lite during startup")
                    self._expected = observed
                return observed
            try:
                self._wait_for_server()
                # Clear crash residue only after both processes have exited.
                self._clear_markers()
            finally:
                os.close(lock)
        return _State(loaded)

    @contextmanager
    def changing(self) -> Iterator[None]:
        # Reinstall can refresh a link while the supervisor holds its own lock.
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        lock = lite._lock(self.path.parent, "command.lock")
        if lock is None:
            raise ServiceError("Another Loom Lite service command is in progress. Retry shortly.")
        try:
            yield
        finally:
            os.close(lock)

    @contextmanager
    def _idle(self) -> Iterator[None]:
        # The supervisor acquires this lock before publishing its PID.
        lock = lite._lock(self.path.parent)
        if lock is None:
            raise ServiceError("Loom Lite is starting or stopping. Retry the service command.")
        try:
            self._wait_for_server()
            yield
        finally:
            os.close(lock)

    def install(self, state: _State, text: str) -> _State:
        python = _windowless(sys.executable)
        old = self.path.read_text(encoding="utf-8") if state.loaded else None
        if old == text:
            _shortcut(python)
            return state
        # Detect a conflict before stopping an existing service.
        _shortcut(python, check_only=True)
        if state.pid:
            self.stop(state)
        try:
            with self._idle():
                write_private(self.path, text)
                try:
                    _shortcut(python)
                except (OSError, ServiceError):
                    if old is None:
                        self.path.unlink(missing_ok=True)
                    else:
                        write_private(self.path, old)
                    raise
        except (OSError, ServiceError):
            # Release the lifetime lock before relaunching the previous service.
            if state.pid and self.path.read_text(encoding="utf-8") == old:
                self.start(_State(True), "start")
            raise
        return _State(True)

    def start(self, state: _State, action: str) -> None:
        argv = self.arguments(self.path.read_text(encoding="utf-8"))
        python = _windowless(argv[0])
        if action == "restart":
            self.stop(state)
        if not state.pid or action == "restart":
            self._launch(python)
            state = self.state()
        # When sign-in is still starting, bind the first PID and creation time
        # that readiness observes. Windows can reuse a PID between polls.
        self._expected = state

    def _launch(self, python: Path) -> None:
        # A venv launcher and its Python process can have different PIDs. The
        # latter must see this launch's directory before it can publish a PID.
        with tempfile.TemporaryDirectory(dir=self.path.parent, prefix="launch-") as launch:
            process = _spawn(python, launch)
            deadline = time.monotonic() + _TIMEOUT
            while not self.pid.is_file() and process.poll() is None:
                if time.monotonic() >= deadline:
                    break
                time.sleep(lite._HEALTH_POLL_S)
            else:
                return
        # An interpreter that already took the supervisor lock may be serving.
        # Only terminate an unpublished launch while excluding that transition.
        with self._idle():
            if process.poll() is None:
                process.kill()
                process.wait()
        raise ServiceError("Windows did not report a Loom Lite supervisor PID in time")

    def stop(self, state: _State) -> None:
        self._expected = None
        logon = _logon()
        if not state.pid:
            with self._idle():
                write_private(self.stopped, logon)
                self._clear_markers()
                return
        write_private(self.stopped, logon)
        write_private(self.request, str(state.pid))
        deadline = time.monotonic() + _TIMEOUT
        while (lock := lite._lock(self.path.parent)) is None:
            if time.monotonic() >= deadline:
                _terminate_supervisor(state)
                lock = lite._lock(self.path.parent)
                if lock is None:
                    raise ServiceError("Another supervisor is starting. Retry the service command.")
                break
            time.sleep(lite._HEALTH_POLL_S)
        try:
            self._wait_for_server()
            # A supervisor that crashed on the way out cannot clear its own PID.
            self._clear_markers()
        finally:
            os.close(lock)

    def uninstall(self, state: _State) -> None:
        if state.pid:
            self.stop(state)
        with self._idle():
            _shortcut(None)
            self.stopped.unlink(missing_ok=True)
            self._clear_markers()
            self.path.unlink(missing_ok=True)

    def logs(self, config: _Config, follow: bool) -> int:
        with config.log.open(encoding="utf-8", errors="replace") as log:
            for line in deque(log, maxlen=50):
                print(line, end="", flush=follow)
            while follow:
                if line := log.readline():
                    print(line, end="", flush=True)
                else:
                    time.sleep(lite._HEALTH_POLL_S)
        return 0

    def serve(self, launch: str | None = None) -> int:
        if not self.path.parent.exists():
            return 1
        # A previous environment's queued sign-in may briefly hold the lock
        # before it sees the new definition and exits without publishing a PID.
        deadline = time.monotonic() + _TIMEOUT
        while (lock := lite._lock(self.path.parent)) is None:
            if self.pid.is_file():
                return 0
            if time.monotonic() >= deadline:
                return 1
            time.sleep(lite._HEALTH_POLL_S)
        try:
            if launch is not None and not Path(launch).is_dir():
                return 1  # The requesting command timed out before we started.
            config = _installed(self, interpreter=Path(sys.executable))
            if config is None:
                return 1
            if launch is None and self.stopped.is_file() and self.stopped.read_text() == _logon():
                return 0
            self._wait_for_server()
            self.stopped.unlink(missing_ok=True)
            self.request.unlink(missing_ok=True)
            write_private(self.pid, f"{os.getpid()} {_created()}")
            lite._prepare_data(config.data)
            lite._check_private(config.data)
            config.log.parent.mkdir(mode=0o700, exist_ok=True)
            args = argparse.Namespace(
                path=str(config.data),
                port=config.port,
                open=False,
                local_llm=None,
                service_stop=self.request,
            )
            with config.log.open("a", encoding="utf-8", buffering=1) as log:
                with redirect_stdout(log), redirect_stderr(log):
                    try:
                        return lite.run(args)
                    except (Exception, SystemExit):  # pythonw has no console after redirection
                        traceback.print_exc(file=log)
                        raise
        finally:
            try:
                self._clear_markers()
            finally:
                os.close(lock)


if __name__ == "__main__":
    raise SystemExit(WindowsService().serve(sys.argv[1] if len(sys.argv) > 1 else None))
