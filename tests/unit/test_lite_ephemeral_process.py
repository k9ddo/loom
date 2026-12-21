"""`loom lite --ephemeral` as real processes: this tree's supervisor, with a stand-in
for the server it starts, is stopped by its pipe closing, by a termination signal, and
by the death of the application that started it through `loom.lite.ephemeral`. Each
time Lite leaves no directory, no ready file and no server. A killed application
leaves its own temporary directory, which holds Lite's output.

A case that starts the supervisor takes a few seconds, most of it the supervisor's
imports. The cases stay in the unit job: they need this tree alone, no ClickHouse and
no Loom server, and no other test runs the supervisor as a process of its own.

No stand-in is in the test run's session, so the terminal's Ctrl-C and hangup reach
none, and only a Lite started with `--stop-on-stdin-close` on a pipe from the run
notices the run's end. The process ID of each stand-in is recorded as it starts, and
when a case ends, passed or failed, what was recorded and still runs is killed."""

from __future__ import annotations

import contextlib
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable, Iterator
from functools import partial
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals and sessions")

ROOT = Path(__file__).resolve().parents[2]
_WAIT_S = 60.0
_PIDS = "stand_in.pids"  # in a case's `tmp_path`: the processes it started, one a line

# How a stand-in begins: its process ID goes to the file its run names, by which the
# run stops it. A process forked from one records itself the same way. The server is
# recorded by the supervisor that starts it, which can end before the server's first
# line runs.
_RECORD = """
import os


def record(pid=None):
    with open(os.environ["STAND_IN_PIDS"], "a") as said:
        print(pid or os.getpid(), file=said)


record()
"""

# In place of `loom serve --port N`: it answers the health probes as the server does,
# is ready unless told not to be, and dies on SIGTERM.
_SERVER = """
import json, os, sys
from http.server import BaseHTTPRequestHandler, HTTPServer


class Probes(BaseHTTPRequestHandler):
    def do_GET(self):
        ready = self.path != "/v1/health/ready" or os.environ["STAND_IN_READY"] == "1"
        body = {"status": "ok", "instance": f"stand-in:{os.getpid()}", "failing": []}
        self.send_response(200 if ready else 503)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def log_message(self, *args):
        pass


server = HTTPServer(("127.0.0.1", int(sys.argv[1])), Probes)
print(f"stand-in up {os.getpid()}", flush=True)
server.serve_forever()
"""

# `clickhouse-loom-lite <flags>` from this tree, its server child replaced by the stand-in.
# Told to, it takes a termination signal as its server starts (the server's process ID
# goes to the file named), once the start returned, before an ephemeral directory's
# removal, or inside a destructor once it serves. Ctrl-C and the hangup reach it as they
# do a start from a terminal, whatever the test run itself started with; told to, it
# starts out ignoring the hangup, as under `nohup`.
_LITE = """
import os, signal, subprocess, sys
from server.cli import app, lite

signal.signal(signal.SIGINT, signal.default_int_handler)
nohup = os.environ.get("STAND_IN_IGNORES_THE_HANGUP")
signal.signal(signal.SIGHUP, signal.SIG_IGN if nohup else signal.SIG_DFL)


def signalled():
    os.kill(os.getpid(), signal.SIGTERM)
    for _ in range(1000):  # the handler runs in here
        pass


def child(module, args, env, **kwargs):
    assert module == "server.cli", module
    port = args[args.index("--port") + 1]
    server = subprocess.Popen(
        [sys.executable, sys.argv[1], port], env=env, start_new_session=True, **kwargs
    )
    record(server.pid)
    if started := os.environ.get("STAND_IN_SIGNAL_AS_THE_SERVER_STARTS"):
        with open(started, "w") as said:
            said.write(str(server.pid))
        signalled()
    return server


def start(args, started=lite._start):
    code = started(args)
    signalled()
    return code


class Signalled:
    def __del__(self):  # Python drops what a handler raises in here
        signalled()


def banner(*args, said=lite._banner, **kwargs):
    said(*args, **kwargs)
    Signalled()


lite._child = child
if os.environ.get("STAND_IN_SIGNAL_BEFORE_REMOVAL"):
    lite._start = start
if os.environ.get("STAND_IN_SIGNAL_IN_DESTRUCTOR"):
    lite._banner = banner
raise SystemExit(app.main(["lite", *sys.argv[2:]]))
"""

# An application that holds an ephemeral Lite and never leaves the block. Given a file,
# it forks a worker first, which records itself, writes its process ID there and
# outlives it.
_APPLICATION = """
import os, sys, time
from loom import lite

lite.command = lambda: [sys.executable, *sys.argv[1:3]]
with lite.ephemeral() as url:
    if sys.argv[3:] and os.fork() == 0:
        record()
        with open(sys.argv[3], "w") as said:
            said.write(str(os.getpid()))
        time.sleep(120)
        os._exit(0)
    time.sleep(120)
"""

# An application that holds an ephemeral Lite on the local LLM and never leaves the block.
_LOCAL_APPLICATION = """
import sys, time
from loom import lite

lite.command = lambda: [sys.executable, *sys.argv[1:3]]
with lite.ephemeral(local_llm="ollama") as url:
    time.sleep(120)
"""

# What `uvx` is to Lite: a process that starts the command and waits for it.
_LAUNCHER = """
import subprocess, sys

raise SystemExit(subprocess.call([sys.executable, *sys.argv[1:]]))
"""


class _Run:
    """One test's scripts, home directory and temporary directory."""

    def __init__(self, tmp_path: Path, *, ready: bool = True) -> None:
        self.case_dir, self.home, self.tmp = tmp_path, tmp_path / "home", tmp_path / "tmp"
        self.home.mkdir()
        self.tmp.mkdir()
        self.log = tmp_path / "lite.log"
        # Beside the two directories, whose contents the cases assert.
        self.pids = tmp_path / _PIDS
        self.lite = [self.script("lite", _LITE), self.script("server", _SERVER, records=False)]
        # None of the session's Loom settings, and no network: a fake embedder, no
        # bundled extractor, no local model server to ask about (a closed port where the
        # local-LLM preset's start asks whether the model is pulled).
        kept = {k: v for k, v in os.environ.items() if not k.startswith("LOOM_")}
        self.env = kept | {
            "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "sdk" / "python")]),
            "HOME": str(self.home),
            "TMPDIR": str(self.tmp),
            "LOOM_ENV_FILE": "",
            "LOOM_EMBEDDING_MODEL": "fake-ngram-1024",
            "LOOM_DOCUMENT_EXTRACTOR_URL": "http://127.0.0.1:9",
            "LOOM_LOCAL_LLM_BASE_URL": "http://127.0.0.1:9/v1",
            "LOOM_ASSISTANT_ENABLED": "false",
            "OTEL_SDK_DISABLED": "true",
            "STAND_IN_READY": "1" if ready else "0",
            "STAND_IN_PIDS": str(self.pids),
        }

    def script(self, name: str, body: str, *, records: bool = True) -> str:
        """The file of the stand-in `name`: `body`, after the lines that record it
        unless what starts it does."""
        # Named apart from the packages they import: a script's directory is searched first.
        file = self.case_dir / f"stand_in_{name}.py"
        file.write_text((_RECORD + body) if records else body)
        return str(file)

    def start(
        self, script: list[str], *flags: str, piped_output: bool = False
    ) -> subprocess.Popen[bytes]:
        """`script` on a pipe this test holds, its output in the log, or its standard
        output on a second pipe."""
        with self.log.open("ab") as out:
            return subprocess.Popen(
                [sys.executable, *script, *flags],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE if piped_output else out,
                stderr=out,
                env=self.env,
                cwd=self.home,
                start_new_session=True,
            )

    def until(self, what: str, done: Any, proc: subprocess.Popen[bytes] | None = None) -> Any:
        """`done()` once it is truthy, within `_WAIT_S` and while `proc` runs."""
        deadline = time.monotonic() + _WAIT_S
        while not (found := done()):
            alive = proc is None or proc.poll() is None
            assert alive and time.monotonic() < deadline, f"{what}:\n{self.said()}"
            time.sleep(0.05)
        return found

    def said(self) -> str:
        return self.log.read_text(errors="replace") if self.log.exists() else ""

    def stopped(self, proc: subprocess.Popen[bytes]) -> int:
        """The exit code of `proc`, which exits within `_WAIT_S`; what it said, when
        it does not."""
        self.until("it did not stop", lambda: proc.poll() is not None)
        return int(proc.returncode)

    def directories(self) -> list[Path]:
        """The directories ephemeral starts hold under this run's temporary directory."""
        return [p for p in self.tmp.glob("loom-lite-*") if not p.name.startswith("loom-lite-sdk-")]


def _serving(file: Path) -> dict[str, Any]:
    """What a ready file names, {} until it is written."""
    try:
        return dict(json.loads(file.read_text()))
    except (OSError, ValueError):
        return {}


def _answers(url: str) -> bool:
    try:
        with urllib.request.urlopen(f"{url}/v1/health", timeout=2) as answer:
            return bool(json.load(answer)["status"] == "ok")
    except OSError:
        return False


def _end(*procs: subprocess.Popen[bytes]) -> None:
    """End what a failed test left running: by a termination first, on which a
    supervisor stops its server."""
    for proc in procs:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(_WAIT_S)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def _recorded(file: Path) -> list[int]:
    """The process IDs `file` records, in the order they were recorded."""
    try:
        return [int(pid) for pid in file.read_text().split()]
    except FileNotFoundError:  # no stand-in started
        return []


def _runs(pid: int) -> bool:
    """Whether a process the run may signal has the ID `pid` and has not ended. One
    that ended runs nothing and holds no port, and answers a signal until its parent
    waits for it: its state says it ended, where the system tells it."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_bytes()
    except OSError:  # no such file on this system, or no such process: the signal says which
        stat = b""
    # The state follows the command's name, which is in brackets and can hold a bracket.
    if stat.rpartition(b")")[2].split()[:1] == [b"Z"]:
        return False
    # Signalled last: a process waited for since the read no longer exists, and the signal says so.
    try:
        os.kill(pid, 0)
    # Every stand-in runs as the run's user, so a process the run may not signal is
    # none of them: one that exited left its ID to a process of another user.
    except (ProcessLookupError, PermissionError):
        return False
    return True


def _still_running(file: Path) -> list[int]:
    """The processes `file` records that still run, in the order they were recorded."""
    return [pid for pid in _recorded(file) if _runs(pid)]


def _stop_recorded(file: Path) -> None:
    """Kill the processes `file` records until none runs. The file is read at each
    look: between a look and its kills, a process can record one it just started. A
    process is recorded before it starts another, so from its kill on it starts no
    more."""
    deadline = time.monotonic() + _WAIT_S
    while left := _still_running(file):
        assert time.monotonic() < deadline, (
            f"sent SIGKILL, and still answering a signal after {_WAIT_S:g} s: {left}"
        )
        for pid in left:
            with contextlib.suppress(ProcessLookupError, PermissionError):  # as `_runs`
                os.kill(pid, signal.SIGKILL)
        time.sleep(0.05)


@pytest.fixture(autouse=True)
def stop_stand_ins(tmp_path: Path) -> Iterator[Callable[[], None]]:
    """No recorded process outlives its case: one that failed before it stopped its own, or
    whose supervisor left a server, would leave them running on the machine. What this
    yields is what runs as the case ends, for a case to call sooner. A case fails when
    a recorded process runs after that."""
    file = tmp_path / _PIDS
    stop = partial(_stop_recorded, file)
    yield stop
    stop()
    left = _still_running(file)
    assert not left, f"recorded, and running after the cleanup: {left}"


_STOPS = ["its pipe closes", "its pipe and its output close", "a termination signal"]


@pytest.mark.parametrize("stop", _STOPS)
def test_a_real_ephemeral_start_serves_and_leaves_nothing_once_stopped(
    tmp_path: Path, stop: str
) -> None:
    run = _Run(tmp_path)
    ready = tmp_path / "ready.json"
    flags = ["--ephemeral", "--ready-file", str(ready)]
    if "pipe" in stop:
        flags.append("--stop-on-stdin-close")
    lite = run.start(run.lite, *flags, piped_output="output" in stop)
    try:
        known = run.until("Lite did not serve", lambda: _serving(ready), lite)
        data = Path(known["path"])
        assert run.directories() == [data] and data.stat().st_mode & 0o777 == 0o700
        assert (data / "loom.key").exists() and known["pid"] == lite.pid
        assert _answers(known["url"])
        assert lite.stdin is not None
        if lite.stdout is not None:
            # A caller that read the banner from its pipe, then went with both pipes.
            banner = b""
            while b"Ctrl-C" not in banner:
                assert (line := lite.stdout.readline()), run.said()
                banner += line
            assert known["url"].encode() in banner
            lite.stdout.close()
        if "pipe" in stop:
            lite.stdin.close()
        else:
            lite.send_signal(signal.SIGTERM)
        assert run.stopped(lite) == 0, run.said()
        assert list(run.tmp.iterdir()) == [] and list(run.home.iterdir()) == []
        assert not ready.exists() and not _answers(known["url"])
        with pytest.raises(ProcessLookupError):
            os.kill(known["server_pid"], 0)
        assert ("Standard input closed" in run.said()) == (stop == "its pipe closes")
    finally:
        _end(lite)


def test_a_real_ephemeral_start_stops_by_its_pipe_before_it_serves(tmp_path: Path) -> None:
    run = _Run(tmp_path, ready=False)
    ready = tmp_path / "ready.json"
    lite = run.start(run.lite, "--ephemeral", "--stop-on-stdin-close", "--ready-file", str(ready))
    try:
        # Its server is up and never ready: the supervisor waits, its directory made.
        up = run.until(
            "the server did not start", lambda: re.search(r"stand-in up (\d+)", run.said()), lite
        )
        (data,) = run.directories()
        assert (data / "loom.key").exists() and not ready.exists()
        assert lite.stdin is not None
        lite.stdin.close()
        assert run.stopped(lite) == 0, run.said()
        assert list(run.tmp.iterdir()) == [] and list(run.home.iterdir()) == []
        assert not ready.exists() and "Standard input closed" in run.said()
        with pytest.raises(ProcessLookupError):
            os.kill(int(up[1]), 0)
    finally:
        _end(lite)


def test_a_stop_signal_just_before_the_removal_does_not_interrupt_it(tmp_path: Path) -> None:
    """The children were stopped: the signal repeats the stop request and is only
    recorded, so the start's exit code stands."""
    run = _Run(tmp_path)
    run.env["STAND_IN_SIGNAL_BEFORE_REMOVAL"] = "1"
    ready = tmp_path / "ready.json"
    lite = run.start(run.lite, "--ephemeral", "--stop-on-stdin-close", "--ready-file", str(ready))
    try:
        known = run.until("Lite did not serve", lambda: _serving(ready), lite)
        assert run.directories() == [Path(known["path"])]
        assert lite.stdin is not None
        lite.stdin.close()
        assert run.stopped(lite) == 0, run.said()
        assert run.directories() == [] and not _answers(known["url"])
    finally:
        _end(lite)


def test_a_termination_signal_that_lands_in_a_destructor_still_stops_lite(
    tmp_path: Path,
) -> None:
    """Python drops what a signal handler raises there: the handler raises nothing,
    and the supervisor finds the signal at its next look."""
    run = _Run(tmp_path)
    run.env["STAND_IN_SIGNAL_IN_DESTRUCTOR"] = "1"
    ready = tmp_path / "ready.json"
    lite = run.start(run.lite, "--ephemeral", "--ready-file", str(ready))
    try:
        assert run.stopped(lite) == 0, run.said()
        assert "Exception ignored" not in run.said() and "Stopping Loom Lite" in run.said()
        assert run.directories() == [] and not ready.exists()
    finally:
        _end(lite)


def test_a_stop_signal_as_the_server_starts_leaves_no_server(tmp_path: Path) -> None:
    """The signal is handled before the supervisor holds the server's process: a
    handler that raised there would leave the server running with no supervisor."""
    run = _Run(tmp_path)
    started = tmp_path / "server.pid"
    run.env["STAND_IN_SIGNAL_AS_THE_SERVER_STARTS"] = str(started)
    lite = run.start(run.lite, "--ephemeral")
    try:
        assert run.stopped(lite) == 0, run.said()
        server = int(started.read_text())
        with pytest.raises(ProcessLookupError):
            os.kill(server, 0)
        assert "Stopping Loom Lite" in run.said() and list(run.tmp.iterdir()) == []
    finally:
        _end(lite)


@pytest.mark.parametrize(
    "together",
    [("SIGTERM", "SIGHUP"), ("SIGTERM", "SIGINT")],  # by name: Windows has no SIGHUP
    ids=["two terminations", "a termination and Ctrl-C"],
)
def test_two_stop_signals_at_once_still_stop_the_server(
    tmp_path: Path, together: tuple[str, str]
) -> None:
    """Both are pending when the supervisor runs again. After a first handler that raised,
    Python would run the second as the stop of the children begins, and interrupt it."""
    run = _Run(tmp_path)
    ready = tmp_path / "ready.json"
    lite = run.start(run.lite, "--ephemeral", "--ready-file", str(ready))
    try:
        known = run.until("Lite did not serve", lambda: _serving(ready), lite)
        # Held while both are sent, so neither is handled before the other is pending.
        os.kill(lite.pid, signal.SIGSTOP)
        try:
            for name in together:
                os.kill(lite.pid, getattr(signal, name))
        finally:
            os.kill(lite.pid, signal.SIGCONT)
        assert run.stopped(lite) == 0, run.said()
        with pytest.raises(ProcessLookupError):
            os.kill(known["server_pid"], 0)
        assert "Stopping Loom Lite" in run.said()
        assert list(run.tmp.iterdir()) == [] and not ready.exists()
    finally:
        _end(lite)


def test_a_hangup_does_not_stop_a_lite_that_started_out_ignoring_it(tmp_path: Path) -> None:
    """As under `nohup`. A termination signal still stops it."""
    run = _Run(tmp_path)
    run.env["STAND_IN_IGNORES_THE_HANGUP"] = "1"
    ready = tmp_path / "ready.json"
    lite = run.start(run.lite, "--ephemeral", "--ready-file", str(ready))
    try:
        known = run.until("Lite did not serve", lambda: _serving(ready), lite)
        os.kill(lite.pid, signal.SIGHUP)
        # A Lite that took the hangup begins its stop within a quarter second and exits.
        with pytest.raises(subprocess.TimeoutExpired):
            lite.wait(2)
        assert _answers(known["url"]), run.said()
        os.kill(lite.pid, signal.SIGTERM)
        assert run.stopped(lite) == 0, run.said()
        with pytest.raises(ProcessLookupError):
            os.kill(known["server_pid"], 0)
        assert list(run.tmp.iterdir()) == [] and not ready.exists()
    finally:
        _end(lite)


def test_a_server_left_with_no_supervisor_is_stopped_from_the_record(
    tmp_path: Path, stop_stand_ins: Callable[[], None]
) -> None:
    """What ends every case, called here. The supervisor is killed, so nothing else
    stops its server, whose process ID the case reads from the ready file, not from
    the record."""
    run = _Run(tmp_path)
    ready = tmp_path / "ready.json"
    lite = run.start(run.lite, "--ephemeral", "--ready-file", str(ready))
    try:
        known = run.until("Lite did not serve", lambda: _serving(ready), lite)
        # The supervisor by itself, the server by the supervisor.
        assert {lite.pid, known["server_pid"]} <= set(_recorded(run.pids))
        lite.kill()  # no stop of the server runs
        lite.wait()
        assert _runs(known["server_pid"])
        stop_stand_ins()
        assert not _runs(known["server_pid"])
    finally:
        _end(lite)


def test_a_recorded_process_id_the_run_may_not_signal_is_left_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A recorded process that exited can leave its ID to a process the run may not
    signal, one of another user. The cleanup takes that one for gone, at its look and
    at its kill."""
    # Not the file of this case, whose own cleanup then signals nothing. The ID is above
    # any system's largest, and no signal is sent.
    record = tmp_path / "another.pids"
    record.write_text(f"{2**30}\n")
    sent: list[int] = []

    def kill(pid: int, sig: int) -> None:
        sent.append(sig)
        if len(sent) > 1:  # after the first look, the ID is another user's
            raise PermissionError(pid)

    monkeypatch.setattr(os, "kill", kill)
    _stop_recorded(record)
    assert sent == [0, signal.SIGKILL, 0]


def test_a_process_recorded_while_the_cleanup_kills_is_killed_at_its_next_look(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A process the cleanup kills can have started another, which is recorded after
    the cleanup read the file. The cleanup reads the file again at every look."""
    # As in the case above: not the file of this case, IDs above any system's largest,
    # and no signal sent.
    record = tmp_path / "another.pids"
    first, second = 2**30, 2**30 + 1
    record.write_text(f"{first}\n")
    killed: list[int] = []

    def kill(pid: int, sig: int) -> None:
        if pid in killed:  # gone once it was killed
            raise ProcessLookupError(pid)
        if sig == signal.SIGKILL:
            if not killed:  # the first one had started another, recorded as it is killed
                with record.open("a") as said:
                    print(second, file=said)
            killed.append(pid)

    monkeypatch.setattr(os, "kill", kill)
    _stop_recorded(record)
    assert killed == [first, second]


def test_a_case_gets_the_cleanup_without_asking_for_it(request: pytest.FixtureRequest) -> None:
    """A case that had to ask for it would leave its stand-ins once it forgot. This
    one starts none, and the cleanup then finds no record."""
    assert "stop_stand_ins" in request.fixturenames


def test_an_ended_process_nobody_waited_for_does_not_run_where_its_state_is_told() -> None:
    """It answers a signal until its parent waits for it: this case, which does not
    yet. Where the system tells a process's state, `_runs` says it ended; where it
    does not, the signal's answer stands."""
    ended = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        tells = Path("/proc/self/stat").exists()
        if tells:
            # Returns once the process ended, and leaves it to be waited for.
            os.waitid(os.P_PID, ended.pid, os.WEXITED | os.WNOWAIT)
        os.kill(ended.pid, 0)  # it answers
        assert _runs(ended.pid) != tells
    finally:
        ended.wait()


def test_a_pipe_closing_reaches_the_supervisor_through_a_launcher(tmp_path: Path) -> None:
    run = _Run(tmp_path)
    ready = tmp_path / "ready.json"
    flags = ["--ephemeral", "--stop-on-stdin-close", "--ready-file", str(ready)]
    launched = run.start([run.script("launcher", _LAUNCHER), *run.lite], *flags)
    try:
        known = run.until("Lite did not serve", lambda: _serving(ready), launched)
        assert known["pid"] != launched.pid and _answers(known["url"])
        # The launcher, the Lite it started and that Lite's server.
        assert {launched.pid, known["pid"], known["server_pid"]} <= set(_recorded(run.pids))
        assert launched.stdin is not None
        launched.stdin.close()
        assert run.stopped(launched) == 0, run.said()
        assert list(run.tmp.iterdir()) == [] and list(run.home.iterdir()) == []
        assert not ready.exists() and not _answers(known["url"])
    finally:
        _end(launched)


@pytest.mark.parametrize("forks", [False, True])
def test_an_ephemeral_lite_stops_when_the_application_holding_it_is_killed(
    tmp_path: Path, forks: bool
) -> None:
    """With `forks`, a worker forked from the application lives on: it holds no end of
    Lite's pipe."""
    run = _Run(tmp_path)
    application, worker = run.script("application", _APPLICATION), tmp_path / "worker.pid"
    holder = run.start([application, *run.lite, *([str(worker)] if forks else [])])
    try:
        # The file is there, whole, once Lite serves.
        ready = run.until("Lite did not serve", lambda: list(run.tmp.glob("*/ready.json")), holder)
        known = _serving(ready[0])
        (data,) = run.directories()
        assert data == Path(known["path"]) and _answers(known["url"])
        # The application, its Lite and that Lite's server.
        started = {holder.pid, known["pid"], known["server_pid"]}
        if forks:
            forked = int(
                run.until(
                    "no worker was forked", lambda: worker.exists() and worker.read_text(), holder
                )
            )
            started.add(forked)  # nothing but the record stops it
        assert started <= set(_recorded(run.pids))
        holder.kill()  # no `finally` of the application runs
        holder.wait()
        run.until("Lite outlived the application", lambda: not run.directories())
        assert not ready[0].exists() and not _answers(known["url"])
        assert list(run.home.iterdir()) == []
        # What stays is the application's own: the directory that holds Lite's output.
        assert [p.name for p in run.tmp.glob("*/*")] == ["lite.log"]
        if forks:
            # Still running. The cleanup stops it, and checks that it did.
            assert _runs(forked)
    finally:
        _end(holder)


def test_an_ephemeral_lite_on_the_local_llm_takes_the_preset_for_that_run_alone(
    tmp_path: Path,
) -> None:
    """`loom.lite.ephemeral(local_llm="ollama")`: the preset is written into the directory
    Lite made, the banner names that file as the settings read at start, and once the
    application is killed the directory is gone and the stand-in server answers no more."""
    from dotenv import dotenv_values

    from server.cli.local_llm_preset import PULL, lite_preset, model

    run = _Run(tmp_path)
    del run.env["LOOM_ENV_FILE"]  # Lite writes the preset into its own directory's file
    application = run.script("application", _LOCAL_APPLICATION)
    holder = run.start([application, *run.lite])
    try:
        ready = run.until("Lite did not serve", lambda: list(run.tmp.glob("*/ready.json")), holder)
        known = _serving(ready[0])
        (data,) = run.directories()
        assert data == Path(known["path"]) and _answers(known["url"])
        settings_file = data.resolve() / "loom.env"
        assert dotenv_values(settings_file) == lite_preset()
        (output,) = run.tmp.glob("loom-lite-sdk-*/lite.log")
        # The banner ends with a flush, after the ready file is written.
        said = run.until("no banner", lambda: "Ctrl-C" in (t := output.read_text()) and t, holder)
        assert f"  Written to {settings_file}\n" in said
        assert f"Settings:   {settings_file} (read at start)" in said
        # The environment's base URL, a closed port, wins over the file's, and no model
        # server answered with the model. Which one the check asks is pinned in
        # test_lite_local_llm.py.
        assert "! LOOM_LOCAL_LLM_BASE_URL in Lite's environment wins over loom.env\n" in said
        assert PULL.format(model=model()) in said
        holder.kill()
        holder.wait()
        run.until("Lite outlived the application", lambda: not run.directories())
        assert not ready[0].exists() and not _answers(known["url"])
        assert list(run.home.iterdir()) == []
    finally:
        _end(holder)
