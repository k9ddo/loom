"""`loom lite`'s supervisor (`server.cli.lite`) with fake children and fake health:
what it starts, how it tells the Loom serving its directory from any other, when it
calls a server up, and how it stops."""

from __future__ import annotations

import argparse
import io
import itertools
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import urllib.request
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from server.cli import lite
from server.settings import Settings

_PIDS = itertools.count(5000)


class _Proc:
    """A child that runs for `polls` polls, then exits 0; terminate ends it at once
    unless it ignores SIGTERM, when only kill does."""

    def __init__(
        self, argv: list[str], env: dict[str, str], polls: int, *, ignores_term: bool = False
    ) -> None:
        self.argv, self.env, self.polls = argv, env, polls
        self.pid = next(_PIDS)
        self.returncode: int | None = None
        self.terminated = self.killed = False
        self.ignores_term = ignores_term

    def poll(self) -> int | None:
        if self.polls > 0:
            self.polls -= 1
            return None
        self.returncode = 0 if self.returncode is None else self.returncode
        return self.returncode

    def terminate(self) -> None:
        self.terminated = True
        if not self.ignores_term:
            self.polls = 0

    def wait(self, timeout: float | None = None) -> int | None:
        if self.polls > 0 and timeout is not None:
            raise subprocess.TimeoutExpired(self.argv, timeout)
        return self.poll()

    def kill(self) -> None:
        self.killed, self.polls = True, 0


def _deliver(signum: int) -> None:
    """Run the handler installed for `signum`, as Python does when the signal comes."""
    handler = signal.getsignal(signum)
    assert callable(handler)
    handler(signum, None)


def _short_sleep(seconds: float) -> None:
    """Stands in for `time.sleep`: a longer sleep is a wait in which a recorded stop
    signal goes unseen."""
    assert seconds <= lite._HEALTH_POLL_S


def _lite(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    *,
    health: list[dict[str, Any] | None],
    ready: list[tuple[bool, list[str]]] | None = None,
    server_polls: int = 5,
    env: dict[str, str] | None = None,
    proc: type[_Proc] = _Proc,
    flags: dict[str, Any] | None = None,
    local_llm: str | None = None,
    ollama: bool = False,
    models: set[str] | None = None,
    probed: list[str] | None = None,
) -> tuple[list[_Proc], list[str], int]:
    """Run `loom lite` on `data` with fake children and a fake answer per health and
    readiness call (the last one repeats). An `instance` of "server" in a health body
    is the server's, the last one started. `flags` replace the start's own (`--port
    7781` on `data`, `--local-llm` as `local_llm`). Ollama answers the first-start probe
    when `ollama`, and the model server lists `models` (None: none answers), so no test
    reaches a real one; the base URL of each model-server probe is added to `probed`.
    The server's admin routes, which the banner reads, hold no override and report no
    model setup. The started children, what the running file said while the banner
    printed, and the exit code."""
    started: list[_Proc] = []
    shown: list[str] = []
    ready = ready or [(True, [])]

    def popen(argv: list[str], **kwargs: Any) -> _Proc:
        server = "server.cli" in argv
        started.append(proc(argv, kwargs["env"], server_polls if server else 1000))
        return started[-1]

    def running(url: str) -> dict[str, Any] | None:
        body = health.pop(0) if len(health) > 1 else health[0]
        if body is not None and body.get("instance") == "server":
            server = [p for p in started if "server.cli" in p.argv][-1]
            body = {**body, "instance": f"host:{server.pid}"}
        return body

    def readiness(url: str) -> tuple[bool, list[str]]:
        return ready.pop(0) if len(ready) > 1 else ready[0]

    monkeypatch.setattr(lite.subprocess, "Popen", popen)
    monkeypatch.setattr(lite, "_running", running)
    monkeypatch.setattr(lite, "_readiness", readiness)
    monkeypatch.setattr(lite, "_fetch_model", lambda settings, env, service_stop: True)
    monkeypatch.setattr(lite.time, "sleep", _short_sleep)
    monkeypatch.setattr(
        lite, "print_connect", lambda **kw: shown.append((data / "lite.json").read_text())
    )
    monkeypatch.setattr(lite.local_llm_preset, "ollama_answers", lambda: ollama)

    def served(base_url: str) -> set[str] | None:
        if probed is not None:
            probed.append(base_url)
        return models

    monkeypatch.setattr(lite.local_llm_preset, "served_models", served)

    def admin(request: Any, timeout: float) -> Any:
        listed = isinstance(request, urllib.request.Request)  # settings.list is a POST
        return io.BytesIO(json.dumps({"settings": []} if listed else {}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", admin)
    for name in (
        "LOOM_LOCAL_MODELS",
        "LOOM_INSTANCE_LABEL",
        "LOOM_JWT_SECRET",
        "LOOM_DOCUMENT_EXTRACTOR_URL",
        "LOOM_DOCUMENT_EXTRACTOR_TOKEN",
        "LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON",
        "LOOM_ADOPTION_TELEMETRY_ENABLED",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_EMBEDDING_MODEL", "fake-ngram-1024")
    for name, value in (env or {}).items():
        monkeypatch.setenv(name, value)
    args = {"port": 7781, "path": str(data), "open": False, "local_llm": local_llm}
    code = lite.run(argparse.Namespace(**(args | (flags or {}))))
    return started, shown, code


_UP = {"status": "ok", "instance": "server", "build_commit": "abc"}


@pytest.fixture(autouse=True)
def started_from_a_terminal() -> Iterator[None]:
    """Each test starts with neither Ctrl-C nor the hangup ignored, as a start from a
    terminal has them, whatever this test run started with (a script's background job
    starts out ignoring Ctrl-C, `nohup` the hangup), and leaves the stop signals'
    handlers as it found them, and no signal recorded. The termination signals get a
    handler that does nothing: their default action would end the test run, at a signal
    a start did not take or when the run's terminal closes."""
    before = {s: signal.getsignal(s) for s in (signal.SIGINT, *lite._TERMINATION)}
    signal.signal(signal.SIGINT, signal.default_int_handler)
    for signum in lite._TERMINATION:
        signal.signal(signum, lambda signum, frame: None)
    yield
    for signum, handler in before.items():
        signal.signal(signum, handler)
    lite._STOPPING.clear()


def test_lite_starts_the_server_and_its_extractor_on_loopback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-not-for-the-extractor")
    monkeypatch.setenv("LOOM_EXTRACTOR_MEMORY_MB", "512")
    data = tmp_path / "lite"
    (extractor, server), shown, code = _lite(monkeypatch, data, health=[None, None, _UP])
    assert code == 0
    assert server.argv[-5:] == ["serve", "--host", "127.0.0.1", "--port", "7781"]
    assert server.env["LOOM_STORAGE"] == "chdb" and server.env["LOOM_CHDB_PATH"] == str(data)
    assert server.env["LOOM_INSTANCE_LABEL"] == "lite:7781"
    assert server.env["LOOM_EMBEDDING_MODEL"] == "fake-ngram-1024"  # the environment wins
    # The directory's own secret, owner-only, made once.
    key = data / "loom.key"
    assert server.env["LOOM_JWT_SECRET"] == key.read_text() and len(key.read_text()) == 64
    assert (key.stat().st_mode & 0o777, data.stat().st_mode & 0o777) == (0o600, 0o700)
    # The extractor on loopback with this start's token, and nothing else of this
    # environment: a parser it runs can read it. Its children may not read the data.
    assert extractor.argv[-2:] == ["-m", "loom_extractor"]
    host, token = extractor.env["LOOM_EXTRACTOR_HOST"], extractor.env["LOOM_EXTRACTOR_TOKEN"]
    url = f"http://{host}:{extractor.env['LOOM_EXTRACTOR_PORT']}"
    assert host == "127.0.0.1" and server.env["LOOM_DOCUMENT_EXTRACTOR_URL"] == url
    assert json.loads(server.env["LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON"]) == {url: token}
    assert "LOOM_DOCUMENT_EXTRACTOR_TOKEN" not in server.env
    assert set(extractor.env) == {
        "PATH",
        "LOOM_EXTRACTOR_HOST",
        "LOOM_EXTRACTOR_PORT",
        "LOOM_EXTRACTOR_TOKEN",
        "LOOM_EXTRACTOR_MEMORY_MB",
        "LOOM_EXTRACTOR_PRIVATE_DIR",
    }
    assert extractor.env["LOOM_EXTRACTOR_PRIVATE_DIR"] == str(data)
    # Named while it runs, for a second start or the SDK; stopped with it.
    assert [json.loads(s) for s in shown] == [
        {"pid": os.getpid(), "server_pid": server.pid, "port": 7781, "url": "http://127.0.0.1:7781"}
    ]
    assert not (data / "lite.json").exists() and extractor.terminated


def test_lite_keeps_the_secret_and_extractor_the_settings_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    own = {"LOOM_JWT_SECRET": "s" * 40, "LOOM_DOCUMENT_EXTRACTOR_URL": "http://x.internal:8790"}
    started, _, _ = _lite(monkeypatch, data, health=[None, _UP], env=own)
    (server,) = started
    assert {k: server.env[k] for k in own} == own and not (data / "loom.key").exists()
    assert "LOOM_DOCUMENT_EXTRACTOR_TOKEN" not in server.env


@pytest.mark.parametrize(
    ("routes", "bundled"),
    [
        # A transcriber's routes name no document extractor: documents still need one.
        ({"audio": "http://transcriber:8790", "video/mp4": "http://transcriber:8790"}, True),
        ({"pdf": "http://pdf-extractor:8790"}, False),
        ({"application/pdf": "http://pdf-extractor:8790"}, False),
    ],
)
def test_lite_starts_its_extractor_unless_a_route_serves_documents(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, routes: dict[str, str], bundled: bool
) -> None:
    env = {"LOOM_DOCUMENT_EXTRACTORS_JSON": json.dumps(routes)}
    started, _, code = _lite(monkeypatch, tmp_path / "lite", health=[None, _UP], env=env)
    server = started[-1]
    assert code == 0 and len(started) == 1 + bundled
    assert ("LOOM_DOCUMENT_EXTRACTOR_URL" in server.env) is bundled


def test_lite_names_its_extractors_token_by_url_beside_a_transcribers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The shared token stays the operator's, which the transcriber's route reads, and
    this start's token is held under the reference extractor's URL alone."""
    routes = {"audio": "http://transcriber:8790", "video": "http://video-transcriber:8790"}
    env = {
        "LOOM_DOCUMENT_EXTRACTORS_JSON": json.dumps(routes),
        "LOOM_DOCUMENT_EXTRACTOR_TOKEN": "a" * 24,
        "LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON": json.dumps({routes["video"]: "v" * 24}),
    }
    (extractor, server), _, code = _lite(
        monkeypatch, tmp_path / "lite", health=[None, _UP], env=env
    )
    url, token = server.env["LOOM_DOCUMENT_EXTRACTOR_URL"], extractor.env["LOOM_EXTRACTOR_TOKEN"]
    assert code == 0 and server.env["LOOM_DOCUMENT_EXTRACTOR_TOKEN"] == "a" * 24
    tokens = json.loads(server.env["LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON"])
    assert tokens == {routes["video"]: "v" * 24, url: token}
    # The server takes them: the bundled URL is one LOOM_DOCUMENT_EXTRACTOR_URL names.
    named = {k.removeprefix("LOOM_").lower(): server.env[k] for k in env}
    settings = Settings(_env_file=None, document_extractor_url=url, **named)  # type: ignore[call-arg]
    assert settings.document_extractor_token_map() == tokens


def test_an_existing_directory_is_made_owner_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    data.mkdir(mode=0o755)
    os.chmod(data, 0o755)
    _lite(monkeypatch, data, health=[None, _UP])
    assert data.stat().st_mode & 0o777 == 0o700


def test_lite_reports_the_lite_serving_its_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = tmp_path / "lite"
    data.mkdir()
    (data / "lite.json").write_text(
        json.dumps({"pid": 1, "server_pid": 4242, "url": "http://127.0.0.1:7790"})
    )
    started, _, code = _lite(monkeypatch, data, health=[{"status": "ok", "instance": "h:4242"}])
    assert (started, code) == ([], 0) and (data / "lite.json").exists()
    assert f"Loom Lite on {data} is already running at http://127.0.0.1:7790" in (
        capsys.readouterr().out
    )


@pytest.mark.parametrize(
    ("running", "answers"),
    [
        # Another process answers at the URL the file names: the file outlived its Lite.
        (
            json.dumps({"pid": 1, "server_pid": 99, "url": "http://127.0.0.1:7790"}),
            [{"status": "ok", "instance": "h:7"}],
        ),
        ("", []),  # empty, or cut short
        ('{"pid": 1, "url"', []),
        ("[1]", []),
    ],
)
def test_a_running_file_that_names_no_live_server_is_ignored(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    running: str,
    answers: list[dict[str, Any] | None],
) -> None:
    data = tmp_path / "lite"
    data.mkdir()
    (data / "lite.json").write_text(running)
    # Then nothing answers on the port until this start's own server.
    started, shown, code = _lite(monkeypatch, data, health=[*answers, None, _UP])
    assert code == 0 and len(started) == 2 and len(shown) == 1


def test_a_port_another_loom_holds_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = tmp_path / "lite"
    started, _, code = _lite(monkeypatch, data, health=[{"status": "ok", "instance": "h:7"}])
    assert (started, code) == ([], 1) and not (data / "loom.key").exists()
    assert f"port 7781 is held by another Loom, not Loom Lite on {data}: pass --port" in (
        capsys.readouterr().err
    )


def test_another_servers_answer_does_not_call_this_one_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Another Loom takes the port while this server boots: this server then exits.
    data = tmp_path / "lite"
    (extractor, server), shown, code = _lite(
        monkeypatch, data, health=[None, {"status": "ok", "instance": "h:7"}], server_polls=4
    )
    assert shown == [] and code == 1 and not (data / "lite.json").exists()
    assert extractor.terminated


def test_a_ready_server_is_up_whatever_its_problems_and_a_not_ready_one_is_not(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    degraded = {
        **_UP,
        "status": "degraded",
        "problems": [
            {"severity": "error", "message": "the LLM failed", "fix": "check OPENAI_API_KEY"},
            {"severity": "warn", "message": "a warning", "fix": "nothing"},
        ],
    }
    ready = [(False, ["migrations"]), (False, ["migrations"]), (True, [])]
    _, shown, code = _lite(
        monkeypatch, tmp_path / "lite", health=[None, degraded], ready=ready, server_polls=8
    )
    assert code == 0 and len(shown) == 1
    out = capsys.readouterr().out
    assert "! the LLM failed: check OPENAI_API_KEY" in out and "a warning" not in out


def test_a_server_that_never_serves_gets_no_running_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    clock = itertools.count(0.0, 3.0)
    monkeypatch.setattr(lite.time, "monotonic", lambda: next(clock))
    data = tmp_path / "lite"
    _, shown, code = _lite(
        monkeypatch, data, health=[None, _UP], ready=[(False, ["keyring"])], server_polls=12
    )
    assert shown == [] and code == 1 and not (data / "lite.json").exists()
    assert "… waiting on keyring" in capsys.readouterr().out


def test_lite_stops_its_extractor_when_the_server_fails_to_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (extractor, server), shown, _ = _lite(
        monkeypatch, tmp_path / "lite", health=[None], server_polls=2
    )
    assert shown == [] and extractor.terminated and not server.terminated


class _Stubborn(_Proc):
    """A server that ignores SIGTERM: a Ctrl-C comes once it serves, and a second
    signal while the supervisor waits on it (a second Ctrl-C, or a service manager's
    repeat)."""

    def __init__(self, argv: list[str], env: dict[str, str], polls: int) -> None:
        super().__init__(argv, env, polls, ignores_term="server.cli" in argv)
        self.calls = 0

    def poll(self) -> int | None:
        self.calls += 1
        if self.ignores_term and self.calls == 20:
            _deliver(signal.SIGINT)
        return super().poll()

    def wait(self, timeout: float | None = None) -> int | None:
        if self.ignores_term and self.terminated and not self.killed:
            _deliver(signal.SIGTERM)
            assert self.killed, "a signal while the children stop kills them at once"
        return super().wait(timeout)


def test_a_termination_signal_stops_lite_at_its_next_look(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"

    class Signalled(_Proc):
        """A termination signal comes once the server serves. Its handler raises
        nothing, wherever it runs: Python drops what one raises in a destructor."""

        looks = 0

        def poll(self) -> int | None:
            if "server.cli" not in self.argv or self.terminated:
                return super().poll()
            self.looks += 1
            if self.looks == 5:
                _deliver(signal.SIGTERM)
            assert self.looks < 10, "the request was lost"
            return None

    (extractor, server), shown, code = _lite(monkeypatch, data, health=[None, _UP], proc=Signalled)
    assert code == 0 and len(shown) == 1 and server.terminated and extractor.terminated
    assert not (data / "lite.json").exists() and lite._STOPPING == []


def test_a_second_signal_while_stopping_kills_both_children_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    before = signal.getsignal(signal.SIGTERM)
    (extractor, server), shown, code = _lite(
        monkeypatch, data, health=[None, _UP], server_polls=10**6, proc=_Stubborn
    )
    # The server ran until stopped: the banner came, then the supervisor was told to stop.
    assert len(shown) == 1
    assert server.killed and extractor.terminated and extractor.returncode is not None
    assert not (data / "lite.json").exists()
    assert signal.getsignal(signal.SIGTERM) is before


def test_a_stop_signal_is_recorded_and_its_handler_raises_nothing() -> None:
    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            lite._record_stop(signum, None)
    except KeyboardInterrupt:  # left to pytest, it would end the run with no failure
        pytest.fail("the handler of a stop signal raised")
    assert lite._STOPPING == [signal.SIGTERM, signal.SIGINT]
    with pytest.raises(KeyboardInterrupt):
        lite._check_stop(Path("no-such-directory"))


@pytest.mark.parametrize("child", ["loom_extractor", "server.cli"])
def test_a_stop_signal_as_a_child_starts_stops_that_child_too(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, child: str
) -> None:
    """A handler that raised there would lose the child: the supervisor cannot stop a
    process whose start never returned it."""
    data = tmp_path / "lite"

    class StartedUnderASignal(_Proc):
        def __init__(self, argv: list[str], env: dict[str, str], polls: int) -> None:
            super().__init__(argv, env, polls)
            if child in argv:
                try:
                    _deliver(signal.SIGTERM)
                except KeyboardInterrupt:
                    pytest.fail("the signal cut the start of a child short")

    started, shown, code = _lite(
        monkeypatch, data, health=[None, _UP], server_polls=10**6, proc=StartedUnderASignal
    )
    assert [("server.cli" in p.argv, p.terminated) for p in started] == [
        (False, True),
        (True, True),
    ]
    assert code == 0 and shown == [] and not (data / "lite.json").exists()
    assert lite._STOPPING == []


@pytest.mark.parametrize("second", [lite._TERMINATION[-1], signal.SIGINT])
def test_a_stop_signal_that_comes_with_another_does_not_interrupt_the_stop(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, second: int
) -> None:
    """Both are pending when the supervisor wakes. After a first handler that raised,
    Python would run the second as the stop of the children begins, and interrupt it."""
    data = tmp_path / "lite"
    real = lite._stop

    def stop(procs: list[Any]) -> None:
        _deliver(second)
        real(procs)

    class Signalled(_Proc):
        looks = 0

        def poll(self) -> int | None:
            if "server.cli" not in self.argv or self.terminated:
                return super().poll()
            self.looks += 1
            if self.looks == 5:
                _deliver(signal.SIGTERM)
            assert self.looks < 10, "the request was lost"
            return None

    monkeypatch.setattr(lite, "_stop", stop)
    (extractor, server), shown, code = _lite(monkeypatch, data, health=[None, _UP], proc=Signalled)
    assert code == 0 and len(shown) == 1 and server.terminated and extractor.terminated
    assert not (data / "lite.json").exists() and lite._STOPPING == []


def _signalled_once_it_serves(data: Path, signum: int) -> tuple[type[_Proc], list[int]]:
    """A server that gets `signum`, a real signal, at its first poll once Lite serves
    `data`, and what it got."""
    sent: list[int] = []

    class Signalled(_Proc):
        def poll(self) -> int | None:
            if "server.cli" in self.argv and (data / "lite.json").exists() and not sent:
                sent.append(signum)
                signal.raise_signal(signum)
            return super().poll()

    return Signalled, sent


@pytest.mark.parametrize("signum", [signal.SIGINT, *lite._TERMINATION[1:]])  # a hangup off Windows
@pytest.mark.parametrize("ignored", [False, True])
def test_ctrl_c_or_a_hangup_stops_a_serving_lite_unless_the_process_started_out_ignoring_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, signum: int, ignored: bool
) -> None:
    data = tmp_path / "lite"
    signalled, sent = _signalled_once_it_serves(data, signum)
    # A handler of the test's own where it is not ignored: the signal's default action
    # would end the test run if the start did not take it.
    given: Any = signal.SIG_IGN if ignored else (lambda signum, frame: None)
    signal.signal(signum, given)
    (extractor, server), shown, code = _lite(monkeypatch, data, health=[None, _UP], proc=signalled)
    assert code == 0 and len(shown) == 1 and sent == [signum]
    # Ignored, it stops nothing: the server runs until it exits by itself.
    assert server.terminated is not ignored and extractor.terminated
    assert signal.getsignal(signum) is given


def test_a_stop_signal_as_the_server_becomes_ready_shows_no_banner(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    real = lite._is_process

    def is_process(body: dict[str, Any], pid: int) -> bool:
        _deliver(signal.SIGTERM)  # the signal arrives with the server's answer
        return real(body, pid)

    monkeypatch.setattr(lite, "_is_process", is_process)
    (extractor, server), shown, code = _lite(
        monkeypatch, data, health=[None, _UP], server_polls=10**6
    )
    assert code == 0 and shown == [] and server.terminated and extractor.terminated
    assert not (data / "lite.json").exists() and lite._STOPPING == []


def test_a_browser_that_stays_open_does_not_hold_the_serving_loop(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`--open` with a browser that runs in the terminal, which returns when it is
    closed: a stop signal meanwhile stops Lite."""
    data = tmp_path / "lite"
    closed, returned = threading.Event(), threading.Event()
    opened: list[tuple[str, bool, bool]] = []

    def browse(url: str) -> bool:
        # On a daemon thread: one that is not would hold the process at its exit.
        opened.append((url, threading.current_thread().daemon, closed.wait(5)))
        returned.set()
        return True

    monkeypatch.setattr("webbrowser.open", browse)
    signalled, sent = _signalled_once_it_serves(data, signal.SIGTERM)
    try:
        (_, server), _, code = _lite(
            monkeypatch, data, health=[None, _UP], proc=signalled, flags={"open": True}
        )
    finally:
        closed.set()
    assert code == 0 and sent == [signal.SIGTERM] and server.terminated
    # Closed once Lite had stopped: a start the browser held would have waited it out.
    assert returned.wait(5) and opened == [("http://127.0.0.1:7781/", True, True)]


def test_a_termination_stops_a_serving_lite_that_started_out_ignoring_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    signalled, sent = _signalled_once_it_serves(data, signal.SIGTERM)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    (extractor, server), shown, code = _lite(monkeypatch, data, health=[None, _UP], proc=signalled)
    assert code == 0 and len(shown) == 1 and sent == [signal.SIGTERM]
    assert server.terminated and extractor.terminated
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_IGN


@pytest.mark.parametrize("signum", [signal.SIGINT, *lite._TERMINATION[1:]])  # a hangup off Windows
def test_ctrl_c_or_a_hangup_the_process_started_out_ignoring_stays_ignored_while_lite_stops(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, signum: int
) -> None:
    data = tmp_path / "lite"
    killed_at_the_signal: list[bool] = []

    class Waited(_Proc):
        """A server that ignores SIGTERM. A termination comes once it serves, and
        `signum`, a real signal, as the supervisor waits for it to stop."""

        def __init__(self, argv: list[str], env: dict[str, str], polls: int) -> None:
            super().__init__(argv, env, polls, ignores_term="server.cli" in argv)
            self.asked = False

        def poll(self) -> int | None:
            if self.ignores_term and (data / "lite.json").exists() and not self.asked:
                self.asked = True
                _deliver(signal.SIGTERM)
            return super().poll()

        def wait(self, timeout: float | None = None) -> int | None:
            if self.ignores_term and not killed_at_the_signal:
                signal.raise_signal(signum)
                killed_at_the_signal.append(self.killed)
            return super().wait(timeout)

    signal.signal(signum, signal.SIG_IGN)
    (extractor, server), shown, code = _lite(
        monkeypatch, data, health=[None, _UP], server_polls=10**6, proc=Waited
    )
    # Acted on, the signal would have killed the server at once: it ran to the deadline.
    assert code == 0 and len(shown) == 1 and killed_at_the_signal == [False] and server.killed
    assert extractor.terminated and signal.getsignal(signum) is signal.SIG_IGN


def test_a_start_while_another_holds_the_directory_waits_for_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = tmp_path / "lite"
    data.mkdir()
    other = lite._lock(data)
    assert other is not None and lite._lock(data) is None
    named = iter([False, False, False, True])

    def already_running(d: Path) -> str | None:
        return "http://127.0.0.1:7790" if next(named, True) else None

    monkeypatch.setattr(lite, "_already_running", already_running)
    try:
        started, _, code = _lite(monkeypatch, data, health=[None])
    finally:
        os.close(other)
    assert (started, code) == ([], 0)
    out = capsys.readouterr().out
    assert "starting on" in out and "already running at http://127.0.0.1:7790" in out


def test_a_start_after_another_ended_without_serving_starts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    data.mkdir()
    other = lite._lock(data)
    assert other is not None
    real_lock = lite._lock
    tries = iter([None])

    def lock(d: Path) -> int | None:
        if next(tries, 0) is None:
            return None  # the first try finds it held
        os.close(other)  # then the other start ends
        return real_lock(d)

    monkeypatch.setattr(lite, "_lock", lock)
    started, shown, code = _lite(monkeypatch, data, health=[None, _UP])
    assert code == 0 and len(started) == 2 and len(shown) == 1


def test_the_secret_is_made_once_and_a_damaged_one_refused(tmp_path: Path) -> None:
    key = lite.secret(tmp_path)
    assert len(key) == 64 and lite.secret(tmp_path) == key
    assert (tmp_path / "loom.key").stat().st_mode & 0o777 == 0o600
    assert [p.name for p in tmp_path.iterdir()] == ["loom.key"]  # no temp file left
    (tmp_path / "loom.key").write_text("")
    with pytest.raises(SystemExit, match="loom.key is empty or damaged: restore it"):
        lite.secret(tmp_path)


def test_a_secret_another_start_made_first_is_kept(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    real_link = os.link

    def link(src: str, dst: str) -> None:
        Path(dst).write_text("k" * 64)  # the other start linked its key first
        real_link(src, dst)

    monkeypatch.setattr(lite.os, "link", link)
    assert lite.secret(tmp_path) == "k" * 64


def test_the_extractor_starts_again_later_after_each_exit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    now = [100.0]
    starts: list[_Proc] = []
    monkeypatch.setattr(lite.time, "monotonic", lambda: now[0])

    def popen(argv: list[str], **kwargs: Any) -> _Proc:
        starts.append(_Proc(argv, kwargs["env"], 0))  # exits at its first poll
        return starts[-1]

    monkeypatch.setattr(lite.subprocess, "Popen", popen)
    extractor = lite._Extractor(tmp_path / "extractor.log")
    extractor.start()
    for restarts, wait in enumerate((2.0, 4.0), start=1):
        extractor.keep_up()  # it exited: the next start waits `wait` seconds
        now[0] += wait - 0.5
        extractor.keep_up()
        assert len(starts) == restarts
        now[0] += 0.5
        extractor.keep_up()
        assert len(starts) == restarts + 1


def test_an_extractor_that_refused_to_start_is_said_once_and_not_restarted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from loom_extractor import __main__ as entry

    assert lite._EXTRACTOR_REFUSED == entry.EXIT_REFUSED_TO_START
    now = [100.0]
    starts: list[_Proc] = []
    monkeypatch.setattr(lite.time, "monotonic", lambda: now[0])

    def popen(argv: list[str], **kwargs: Any) -> _Proc:
        starts.append(_Proc(argv, kwargs["env"], 0))
        starts[-1].returncode = lite._EXTRACTOR_REFUSED  # a kernel without Landlock, say
        return starts[-1]

    monkeypatch.setattr(lite.subprocess, "Popen", popen)
    extractor = lite._Extractor(tmp_path / "extractor.log")
    extractor.start()
    for _ in range(5):
        extractor.keep_up()
        now[0] += lite._RESTART_MAX_S
    assert len(starts) == 1
    out = capsys.readouterr().out
    assert out.count("! the extractor cannot run here") == 1
    assert "documents are stored but not extracted" in out


class _SignalledAtFirstPoll(_Proc):
    """A child the supervisor stops while a second Ctrl-C comes: the signal arrives as
    `_stop` first looks at it."""

    def __init__(self) -> None:
        super().__init__(["server.cli"], {}, 10**6, ignores_term=True)
        self.signalled = False

    def poll(self) -> int | None:
        if not self.signalled:
            self.signalled = True
            _deliver(signal.SIGINT)
            assert self.killed, "a signal as the stop begins kills the child at once"
        return super().poll()


def test_a_signal_as_the_stop_begins_kills_the_child_and_does_not_interrupt_it() -> None:
    child = _SignalledAtFirstPoll()
    try:
        lite._stop([child, None])  # type: ignore[list-item]
    except KeyboardInterrupt:
        pytest.fail("the signal interrupted the stop, which left its child running")
    assert child.killed


def test_the_running_file_is_removed_when_the_stop_is_interrupted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def interrupted(procs: list[Any]) -> None:
        for p in procs:
            if p is not None:
                p.kill()
        raise KeyboardInterrupt

    monkeypatch.setattr(lite, "_stop", interrupted)
    data = tmp_path / "lite"
    _, shown, code = _lite(monkeypatch, data, health=[None, _UP])
    assert len(shown) == 1 and code == 0 and not (data / "lite.json").exists()


def test_a_ctrl_c_while_another_start_holds_the_directory_exits_cleanly(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    data.mkdir()
    other = lite._lock(data)
    assert other is not None
    waits = iter([None])

    def already_running(d: Path) -> str | None:
        if next(waits, "ctrl-c") == "ctrl-c":
            raise KeyboardInterrupt
        return None

    monkeypatch.setattr(lite, "_already_running", already_running)
    try:
        started, _, code = _lite(monkeypatch, data, health=[None])
    except KeyboardInterrupt:
        pytest.fail("the Ctrl-C left `loom lite` as a traceback")
    finally:
        os.close(other)
    assert (started, code) == ([], 130)


def test_a_ctrl_c_during_the_model_fetch_exits_cleanly_and_frees_the_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    real_settings = lite._settings

    def fetch(settings: Any, env: dict[str, str], service_stop: Path | None) -> bool:
        raise KeyboardInterrupt

    def settings_then_fetch(args: argparse.Namespace) -> Any:
        monkeypatch.setattr(lite, "_fetch_model", fetch)  # after _lite stubs it
        return real_settings(args)

    monkeypatch.setattr(lite, "_settings", settings_then_fetch)
    try:
        started, _, code = _lite(monkeypatch, data, health=[None])
    except KeyboardInterrupt:
        pytest.fail("the Ctrl-C left `loom lite` as a traceback")
    assert (started, code) == ([], 130)
    lock = lite._lock(data)
    assert lock is not None
    os.close(lock)


class _Download:
    """A model fetch that has ended with 0, as `subprocess.Popen` gives it."""

    returncode: int | None = 0

    def __enter__(self) -> _Download:
        return self

    def __exit__(self, *raised: object) -> None:
        return None

    def poll(self) -> int | None:
        return self.returncode

    def kill(self) -> None:
        raise AssertionError("a fetch that ended is not killed")


@pytest.mark.parametrize("came", ["a stop signal", "Ctrl-C"])
@pytest.mark.parametrize(
    "then", ["the download goes on", "the download ends too", "a second Ctrl-C"]
)
def test_a_stop_request_during_the_model_fetch_ends_the_download_and_the_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, came: str, then: str
) -> None:
    """An ephemeral start has its handlers in, which raise nothing, so the fetch looks
    for the signal as it waits, and once more when the download has ended: a terminal's
    Ctrl-C reaches both. A start that keeps its data has Python's own Ctrl-C. A
    download that still runs gets a moment to remove its unfinished file and is then
    killed, whatever ends that moment."""

    class Download(_Download):
        returncode = None
        looks, killed = 0, False

        def __init__(self, argv: list[str], **kwargs: Any) -> None:
            self.waited: list[float] = []

        def poll(self) -> int | None:
            self.looks += 1
            if self.looks == 3:
                if then == "the download ends too":
                    self.returncode = -signal.SIGINT
                if came == "Ctrl-C":
                    raise KeyboardInterrupt
                lite._record_stop(signal.SIGTERM, None)
            assert self.looks < 10, "the request was lost"
            return self.returncode

        def wait(self, timeout: float) -> int:
            if self.returncode is not None:
                return self.returncode
            self.waited.append(timeout)
            if then == "a second Ctrl-C":
                raise KeyboardInterrupt
            raise subprocess.TimeoutExpired("fetch", timeout)

        def kill(self) -> None:
            self.killed = self.returncode is None  # nothing for one that ended, as `Popen.kill`

    made: list[Download] = []
    monkeypatch.setattr(
        lite.subprocess, "Popen", lambda argv, **kw: made.append(Download(argv)) or made[-1]
    )
    monkeypatch.setattr(lite.time, "sleep", _short_sleep)
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        storage="chdb",
        embedding_model="local",
        local_embedding_model_dir=str(tmp_path),
    )
    with pytest.raises(KeyboardInterrupt):
        lite._fetch_model(settings, {})
    running = then != "the download ends too"
    waited = [lite._DOWNLOAD_EXIT_S] if running else []
    assert [(d.killed, d.waited, d.looks) for d in made] == [(running, waited, 3)]


def test_the_local_model_is_fetched_before_the_server_only_when_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from server.embedding.local_models import PINNED

    fetched: list[list[str]] = []

    class Download(_Download):
        def __init__(self, argv: list[str], **kwargs: Any) -> None:
            fetched.append(argv)

    monkeypatch.setattr(lite.subprocess, "Popen", Download)
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        storage="chdb",
        embedding_model="local",
        local_embedding_model_dir=str(tmp_path),
    )
    assert lite._fetch_model(settings, {})
    assert fetched[0][-2:] == ["fetch", "bge-small"]
    where = tmp_path / "bge-small" / PINNED["bge-small"].revision
    where.mkdir(parents=True)
    for name in PINNED["bge-small"].files:
        (where / name).touch()
    assert lite._fetch_model(settings, {}) and len(fetched) == 1
    hosted = Settings(_env_file=None, storage="chdb", embedding_model="fake-ngram-1024")  # type: ignore[call-arg]
    assert lite._fetch_model(hosted, {}) and len(fetched) == 1


def test_a_model_server_line_says_whether_it_serves_the_model() -> None:
    root = "http://localhost:11434/v1"
    said = lite._served("Ask AI runs", "qwen3:8b", root, {"qwen3:8b"})
    assert said == f"  Ask AI runs qwen3:8b at {root}"
    said = lite._served("Ask AI runs", "qwen3:8b", root, set())
    assert said == f"! Ask AI runs qwen3:8b, which {root} does not serve: ollama pull qwen3:8b"
    said = lite._served("Ask AI runs", "qwen3:8b", root, None)
    assert (
        said.startswith("! Ask AI runs qwen3:8b on a local model server")
        and "install Ollama" in said
    )
    said = lite._served("The model jobs run", "qwen3:4b", root, {"qwen3:4b"})
    assert said == f"  The model jobs run qwen3:4b at {root}"


@pytest.mark.parametrize("named", [None, "~/lite/loom.env"], ids=["loom.env", "named from ~"])
def test_the_extractor_takes_its_own_settings_from_lite_s_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, named: str | None
) -> None:
    """`LOOM_EXTRACTOR_*` lines in `<data>/loom.env` reach the extractor, under the
    shell's; nothing else of the file does. A `LOOM_ENV_FILE` from `~` names the same
    file, as the server's settings read it."""
    data = tmp_path / "lite"
    data.mkdir()
    (data / lite.SETTINGS_FILE).write_text(
        "LOOM_EXTRACTOR_OCR_LANGUAGES=deu\nLOOM_EXTRACTOR_MEMORY_MB=256\nOPENAI_API_KEY=sk-file\n"
    )
    monkeypatch.delenv("LOOM_ENV_FILE", raising=False)
    monkeypatch.delenv("LOOM_EXTRACTOR_OCR_LANGUAGES", raising=False)
    monkeypatch.setenv("LOOM_EXTRACTOR_MEMORY_MB", "512")
    home = {"HOME": str(tmp_path), "USERPROFILE": str(tmp_path)}
    env = {"LOOM_ENV_FILE": named, **home} if named else None
    (extractor, _server), _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0
    assert extractor.env["LOOM_EXTRACTOR_OCR_LANGUAGES"] == "deu"
    assert extractor.env["LOOM_EXTRACTOR_MEMORY_MB"] == "512"
    assert "OPENAI_API_KEY" not in extractor.env


def test_lite_reads_its_data_directorys_settings_not_the_start_directorys(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Wherever it starts, Lite reads `<data>/loom.env`, and its server is told the same
    file; LOOM_ENV_FILE names another, and empty reads none."""
    start, data = tmp_path / "project", tmp_path / "lite"
    start.mkdir()
    data.mkdir()
    (start / ".env").write_text("LOOM_ASSISTANT_MODEL=from-the-project\n")
    (data / lite.SETTINGS_FILE).write_text("LOOM_ASSISTANT_MODEL=qwen3:4b\n")
    monkeypatch.chdir(start)
    for name in ("LOOM_ENV_FILE", "LOOM_ASSISTANT_MODEL", "LOOM_CHDB_PATH"):
        monkeypatch.delenv(name, raising=False)
    args = argparse.Namespace(port=7781, path=str(data), open=False)
    assert lite._settings(args).assistant_model == "qwen3:4b"
    started, _, _ = _lite(monkeypatch, data, health=[None, _UP])
    assert started[-1].env["LOOM_ENV_FILE"] == str(data / lite.SETTINGS_FILE)
    monkeypatch.setenv("LOOM_CHDB_PATH", str(data))  # no --path: the same directory
    assert lite._settings(argparse.Namespace(path=None)).assistant_model == "qwen3:4b"
    monkeypatch.setenv("LOOM_ENV_FILE", str(start / ".env"))
    assert lite._settings(args).assistant_model == "from-the-project"
    monkeypatch.setenv("LOOM_ENV_FILE", "")
    assert lite._settings(args).assistant_model == "qwen3:8b"  # Lite's own default


def test_the_lite_command_puts_no_start_directory_env_file_in_its_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from server.cli import app

    (tmp_path / ".env").write_text("ANTHROPIC_API_KEY=sk-from-the-project\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("LOOM_ENV_FILE", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    seen: list[str | None] = []
    monkeypatch.setattr(
        lite, "run", lambda args: seen.append(os.environ.get("ANTHROPIC_API_KEY")) or 0
    )
    assert app.main(["lite", "--path", str(tmp_path / "lite")]) == 0
    assert seen == [None]


def test_the_banner_names_ask_ais_model_as_the_server_holds_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A model changed in the dashboard outlives a restart in the server, not in the
    settings this start read, so with no answer there is no model to name."""
    rows: Any = {
        "assistant_": [{"name": "assistant_model", "value": "qwen3:4b", "live": True}],
        "local_llm_": [{"name": "local_llm_base_url", "value": "http://h:1/v1", "live": True}],
    }

    def urlopen(request: Any, timeout: float) -> Any:
        if rows is None:
            raise ConnectionRefusedError
        prefix = json.loads(request.data)["prefix"]
        return io.BytesIO(json.dumps({"settings": rows[prefix]}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    start = Settings(storage="chdb", assistant_model="qwen3:8b")
    held = lite._held_assistant(start, "http://127.0.0.1:7781")
    assert (held.assistant_model, held.local_llm_base_url) == ("qwen3:4b", "http://h:1/v1")
    rows = None
    assert lite._held_assistant(start, "http://127.0.0.1:7781") is None


def _restored(tmp_path: Path) -> Path:
    """A data directory as a Lite start leaves it, with the engine's metadata/."""
    data = tmp_path / "lite"
    (data / "metadata").mkdir(parents=True)
    return data


def _restore_cleanup(
    monkeypatch: pytest.MonkeyPatch, data: Path, *, apply: bool = False, codes: tuple[int, ...] = ()
) -> tuple[list[tuple[list[str], dict[str, str]]], int]:
    """Run `loom lite --restore-cleanup` on `data` with each child it runs recorded and
    exiting with the next of `codes` (0 past them); the children and the exit code."""
    ran: list[tuple[list[str], dict[str, str]]] = []
    exits = iter(codes)

    def run(argv: list[str], *, env: dict[str, str], check: bool) -> Any:
        ran.append((argv, env))
        return subprocess.CompletedProcess(argv, next(exits, 0))

    def no_start(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the restore cleanup starts no server, extractor or model fetch")

    monkeypatch.setattr(lite.subprocess, "run", run)
    monkeypatch.setattr(lite.subprocess, "Popen", no_start)
    monkeypatch.setattr(lite, "_fetch_model", no_start)
    for name in ("LOOM_JWT_SECRET", "LOOM_ENV_FILE", "LOOM_CHDB_PATH"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_EMBEDDING_MODEL", "fake-ngram-1024")
    args = argparse.Namespace(
        port=7781, path=str(data), open=False, restore_cleanup=True, apply=apply
    )
    return ran, lite.restore_cleanup(args)


@pytest.mark.parametrize("apply", [False, True])
def test_the_restore_cleanup_migrates_then_cleans_under_lites_settings_and_key(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, apply: bool
) -> None:
    data = _restored(tmp_path)
    key = lite.secret(data)
    ran, code = _restore_cleanup(monkeypatch, data, apply=apply)
    assert code == 0
    assert [argv[-2:] if argv[-1].startswith("--") else argv[-1:] for argv, _ in ran] == [
        ["migrate"],
        ["restore-cleanup", "--apply" if apply else "--dry-run"],
    ]
    for argv, env in ran:
        assert argv[:3] == [lite.sys.executable, "-m", "server.cli"]
        assert env["LOOM_STORAGE"] == "chdb" and env["LOOM_CHDB_PATH"] == str(data)
        assert env["LOOM_ENV_FILE"] == str(data / lite.SETTINGS_FILE)
        assert env["LOOM_JWT_SECRET"] == key


def test_the_restore_cleanup_stops_at_the_first_failing_step(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = _restored(tmp_path)
    lite.secret(data)
    ran, code = _restore_cleanup(monkeypatch, data, apply=True, codes=(1,))
    assert code == 1 and [argv[-1] for argv, _ in ran] == ["migrate"]
    ran, code = _restore_cleanup(monkeypatch, data, apply=True, codes=(0, 2))
    assert code == 2 and len(ran) == 2


def test_the_restore_cleanup_refuses_a_held_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = _restored(tmp_path)
    lite.secret(data)
    other = lite._lock(data)
    try:
        ran, code = _restore_cleanup(monkeypatch, data)
    finally:
        os.close(other)
    assert (ran, code) == ([], 1)
    assert f"another loom lite holds {data}" in capsys.readouterr().err
    # A server its killed supervisor left serving holds it too.
    monkeypatch.setattr(lite, "_already_running", lambda d: "http://127.0.0.1:7781")
    ran, code = _restore_cleanup(monkeypatch, data)
    assert (ran, code) == ([], 1)


def test_the_restore_cleanup_refuses_a_directory_without_its_key(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = _restored(tmp_path)
    ran, code = _restore_cleanup(monkeypatch, data)
    assert (ran, code) == ([], 2)
    assert "has no loom.key" in capsys.readouterr().err
    assert not (data / lite.SECRET_FILE).exists()  # no new key that opens nothing


@pytest.mark.parametrize("made", [False, True])
def test_the_restore_cleanup_refuses_a_directory_lite_never_started_on(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    made: bool,
) -> None:
    # A wrong --path, even one holding a key, would get a new empty store.
    data = tmp_path / "lite"
    if made:
        data.mkdir()
        lite.secret(data)
    ran, code = _restore_cleanup(monkeypatch, data)
    assert (ran, code) == ([], 2)
    assert "is not a Loom Lite data directory" in capsys.readouterr().err


def test_apply_without_the_restore_cleanup_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from server.cli import app

    monkeypatch.setattr(lite, "run", lambda args: 0)
    assert app.main(["lite", "--path", str(tmp_path / "lite"), "--apply"]) == 2


def test_the_local_llm_preset_is_refused_with_the_restore_cleanup(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The cleanup serves nothing, so nothing would read the preset it wrote."""
    from server.cli import app

    def no_run(args: argparse.Namespace) -> int:
        raise AssertionError("refused before it runs")

    monkeypatch.setattr(lite, "run", no_run)
    monkeypatch.setattr(lite, "restore_cleanup", no_run)
    argv = ["lite", "--path", str(tmp_path / "lite"), "--restore-cleanup", "--local-llm", "off"]
    assert app.main(argv) == 2
    assert "--local-llm goes without --restore-cleanup" in capsys.readouterr().err


def test_the_directory_lock_is_exclusive_until_close(tmp_path: Path) -> None:
    for _ in range(2):
        held = lite._lock(tmp_path)
        assert held is not None
        try:
            assert lite._lock(tmp_path) is None
        finally:
            os.close(held)


def test_a_windows_start_waits_for_the_interpreter_and_drains_by_pipe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from unittest.mock import Mock

    server = Mock(pid=501)
    server.poll.return_value = None
    start = Mock(return_value=server)
    monkeypatch.setattr(lite, "_WINDOWS", True)
    monkeypatch.setattr(lite.subprocess, "Popen", start)
    assert lite._child("server.cli", ["serve"], {}) is server
    assert start.call_args.kwargs["stdin"] == subprocess.PIPE
    assert start.call_args.args[0][-3:] == ["server.cli._lite_child", "server.cli", "serve"]
    (tmp_path / "lite.pid").write_text("502")
    replies = iter([{"instance": "host:501"}, {"instance": "host:502"}, None])
    monkeypatch.setattr(lite, "_running", lambda url: next(replies))
    monkeypatch.setattr(lite, "_readiness", lambda url: (True, []))
    monkeypatch.setattr(lite.time, "sleep", _short_sleep)
    assert lite._wait_until_serving(server, "http://localhost", tmp_path) == {
        "instance": "host:502"
    }
    monkeypatch.setattr(lite.signal, "signal", lambda *args: None)
    lite._stop([server])
    server.stdin.close.assert_called_once()
    server.wait.assert_called_once()
    server.terminate.assert_not_called()
    server.kill.assert_not_called()


def test_windows_stops_both_children_while_readiness_still_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "store"

    class Child(_Proc):
        def __init__(self, argv: list[str], env: dict[str, str], polls: int):
            super().__init__(argv, env, polls)
            self.stdin = self
            self.closed = False
            if "server.cli" in argv:
                (data / "lite.pid").write_text(str(self.pid))

        def close(self) -> None:
            self.closed = True
            self.polls = 0

    def stop_after_readiness(body: dict[str, Any], pid: int) -> bool:
        (data / "lite.stop").touch()
        return True

    monkeypatch.setattr(lite, "_WINDOWS", True)
    monkeypatch.setattr(lite, "_is_process", stop_after_readiness)
    children, shown, code = _lite(
        monkeypatch, data, health=[None, _UP], ready=[(False, ["sandbox"])], proc=Child
    )
    assert code == 0 and not shown
    assert len(children) == 2
    assert all(isinstance(p, Child) and p.closed and not p.killed for p in children)
    assert not any((data / f"lite.{suffix}").exists() for suffix in ("pid", "json", "stop"))


def test_windows_serving_and_restore_share_utf8_migrations(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(lite, "_WINDOWS", True)
    monkeypatch.setenv("PYTHONUTF8", "0")
    monkeypatch.setenv("PYTHONIOENCODING", "cp1252")
    env = lite._server_env(Settings(_env_file=None), tmp_path)
    assert env["PYTHONUTF8"] == "1"
    assert env["PYTHONIOENCODING"] == "utf-8"


def test_windows_supervisor_uses_server_encoding_for_redirected_logs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "lite.log"
    monkeypatch.setattr(lite, "_WINDOWS", True)
    monkeypatch.setattr(lite, "_settings", lambda _: None)
    with (
        log.open("a", encoding="cp1252") as out,
        log.open("a", encoding="cp1252") as err,
        monkeypatch.context() as patch,
    ):
        patch.setattr(lite.sys, "stdout", out)
        patch.setattr(lite.sys, "stderr", err)
        assert lite.run(argparse.Namespace()) == 2
        print("✓", file=out, flush=True)
        print("Stopping Loom Lite…", file=err)
    assert log.read_text(encoding="utf-8").splitlines() == ["✓", "Stopping Loom Lite…"]


def _free_ports(monkeypatch: pytest.MonkeyPatch, *ports: int) -> None:
    """The free ports the supervisor is given, in the order it asks: its extractor's
    first, then, for `--port 0`, its server's."""
    given = iter(ports)
    monkeypatch.setattr(lite, "_free_port", lambda: next(given))


def test_port_0_serves_on_a_free_port_picked_as_the_server_starts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    _free_ports(monkeypatch, 7801, 7802)
    # A Loom answering wherever it is asked: no port is named, so none is checked for one.
    foreign = {"status": "ok", "instance": "h:7"}
    (extractor, server), shown, code = _lite(
        monkeypatch, data, health=[foreign, _UP], flags={"port": 0}
    )
    assert code == 0 and extractor.env["LOOM_EXTRACTOR_PORT"] == "7801"
    assert server.argv[-2:] == ["--port", "7802"]
    assert server.env["LOOM_INSTANCE_LABEL"] == "lite:7802"
    # A directory that is kept reports as any installation does.
    assert "LOOM_ADOPTION_TELEMETRY_ENABLED" not in server.env
    assert [json.loads(s) for s in shown] == [
        {"pid": os.getpid(), "server_pid": server.pid, "port": 7802, "url": "http://127.0.0.1:7802"}
    ]


def test_a_free_port_for_the_server_is_never_the_extractors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Both are picked before either is bound, so the same one can come up twice."""
    _free_ports(monkeypatch, 7801, 7801, 7802)
    (extractor, server), _, code = _lite(
        monkeypatch, tmp_path / "lite", health=[None, _UP], flags={"port": 0}
    )
    assert code == 0 and extractor.env["LOOM_EXTRACTOR_PORT"] == "7801"
    assert server.argv[-2:] == ["--port", "7802"]


def _lost(monkeypatch: pytest.MonkeyPatch, *ports: int) -> None:
    """The ports another process holds by the time the server would bind them."""
    monkeypatch.setattr(
        lite, "_port_error", lambda port: OSError("in use") if port in ports else None
    )


def test_a_picked_port_another_process_took_is_picked_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The server binds at the end of its boot: the port picked for it can be gone."""
    data = tmp_path / "lite"
    _free_ports(monkeypatch, 7801, 7802, 7803)
    _lost(monkeypatch, 7802)
    # The first server exits without serving; the second answers from its first poll.
    started, shown, code = _lite(
        monkeypatch, data, health=[None, None, _UP], server_polls=2, flags={"port": 0}
    )
    first, second = (p for p in started if "server.cli" in p.argv)
    assert code == 0 and first.argv[-2:] == ["--port", "7802"]
    assert second.argv[-2:] == ["--port", "7803"]
    assert second.env["LOOM_INSTANCE_LABEL"] == "lite:7803"
    # Only the server started again: the extractor has a port of its own.
    assert len(started) == 3
    assert [json.loads(s)["port"] for s in shown] == [7803]
    assert "! port 7802 went to another process as the server started" in capsys.readouterr().out


def test_a_stop_signal_after_a_port_was_picked_again_stops_lite(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    _free_ports(monkeypatch, 7801, 7802, 7803)
    _lost(monkeypatch, 7802)

    class Signalled(_Proc):
        """The server on the second port stays up, and a termination signal comes once
        it serves."""

        looks = 0

        def poll(self) -> int | None:
            if self.argv[-1] != "7803" or self.terminated:
                return super().poll()
            self.looks += 1
            if self.looks == 5:
                _deliver(signal.SIGTERM)
            assert self.looks < 10, "the request was lost"
            return None

    (extractor, _, second), shown, code = _lite(
        monkeypatch,
        data,
        health=[None, None, _UP],
        server_polls=2,
        proc=Signalled,
        flags={"port": 0},
    )
    assert code == 0 and [json.loads(s)["port"] for s in shown] == [7803]
    assert second.terminated and extractor.terminated
    assert not (data / "lite.json").exists()


def test_a_start_gives_up_once_every_picked_port_was_taken(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _free_ports(monkeypatch, 7801, 7802, 7803, 7804)
    _lost(monkeypatch, 7802, 7803, 7804)
    started, shown, code = _lite(
        monkeypatch, tmp_path / "lite", health=[None], server_polls=2, flags={"port": 0}
    )
    # The extractor, and a server on each of the three picks.
    assert (code, shown) == (1, []) and len(started) == 1 + lite._PORT_PICKS
    said = capsys.readouterr().out
    assert all(
        f"! port {port} went to another process as the server started" in said
        for port in (7802, 7803, 7804)
    )
    assert not (tmp_path / "lite" / "lite.json").exists()


@pytest.mark.parametrize(
    ("flags", "taken"),
    [
        ({"port": 0}, ()),  # the server failed for a reason of its own
        ({}, (7781,)),  # a named port is the caller's choice
    ],
)
def test_a_server_that_exits_is_started_again_only_for_a_picked_port_that_was_taken(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, flags: dict[str, Any], taken: tuple[int, ...]
) -> None:
    _free_ports(monkeypatch, 7801, 7802)
    _lost(monkeypatch, *taken)
    started, shown, code = _lite(
        monkeypatch, tmp_path / "lite", health=[None], server_polls=2, flags=flags
    )
    assert (code, shown) == (1, []) and len(started) == 2


def test_a_port_is_taken_while_a_process_holds_it() -> None:
    import socket

    with socket.socket() as held:
        held.bind(("127.0.0.1", 0))
        port = held.getsockname()[1]
        assert isinstance(lite._port_error(port), OSError)
        held.listen()
        assert isinstance(lite._port_error(port), OSError)
    assert lite._port_error(port) is None


@pytest.mark.skipif(os.name != "posix", reason="a closed connection holds a port on POSIX")
def test_a_port_is_not_taken_by_the_connections_its_server_closed() -> None:
    """A server that answered a poll and then exited leaves them: it failed for a
    reason of its own, and a start on another port would fail the same way."""
    import socket

    with socket.socket() as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", 0))
        server.listen()
        port = server.getsockname()[1]
        with socket.create_connection(("127.0.0.1", port)) as caller:
            answered, _ = server.accept()
            answered.close()  # the server closes first, as it does after a health poll
            assert caller.recv(1) == b""
    assert lite._port_error(port) is None


def test_a_named_port_is_served_as_named(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _free_ports(monkeypatch, 7781)  # the extractor's, which a named port may equal
    (_, server), _, code = _lite(monkeypatch, tmp_path / "lite", health=[None, _UP])
    assert code == 0 and server.argv[-2:] == ["--port", "7781"]


@pytest.mark.parametrize(
    ("flags", "port"),
    [
        ({"port": None}, 7777),
        ({"port": 7790}, 7790),
        ({"port": 0}, 0),
        ({"ephemeral": True, "port": None}, 0),  # it shares no port with the user's Lite
        ({"ephemeral": True, "port": 7790}, 7790),
    ],
)
def test_a_start_asks_for_its_named_port_else_the_default_or_a_free_one(
    flags: dict[str, Any], port: int
) -> None:
    assert lite.port_of(argparse.Namespace(**flags)) == port


def _ephemeral(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """The directory the next ephemeral start makes."""
    scratch = tmp_path / "loom-lite-ephemeral"

    def mkdtemp(
        suffix: str | None = None, prefix: str | None = None, dir: str | None = None
    ) -> str:
        assert prefix == "loom-lite-"
        scratch.mkdir(mode=0o700)
        return str(scratch)

    monkeypatch.setattr(lite.tempfile, "mkdtemp", mkdtemp)
    return scratch


_EPHEMERAL = {"ephemeral": True, "port": None, "path": None}


def test_an_ephemeral_start_serves_a_new_directory_on_a_free_port_and_removes_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)
    _free_ports(monkeypatch, 7801, 7802)
    # The environment's directory is the default of a start that keeps its data.
    env = {"LOOM_CHDB_PATH": str(tmp_path / "kept")}
    before = signal.getsignal(signal.SIGTERM)
    (extractor, server), shown, code = _lite(
        monkeypatch, scratch, health=[None, _UP], env=env, flags=_EPHEMERAL
    )
    assert code == 0 and server.argv[-2:] == ["--port", "7802"]
    assert server.env["LOOM_CHDB_PATH"] == str(scratch)
    # A throwaway directory is no installation for the adoption collector to count.
    assert server.env["LOOM_ADOPTION_TELEMETRY_ENABLED"] == "false"
    assert extractor.env["LOOM_EXTRACTOR_PRIVATE_DIR"] == str(scratch)
    assert [json.loads(s)["url"] for s in shown] == ["http://127.0.0.1:7802"]
    out = capsys.readouterr().out
    assert f"Data:       {scratch} (removed when Loom Lite stops)" in out
    assert "Settings:   no settings file" in out
    assert not scratch.exists() and not (tmp_path / "kept").exists()
    assert signal.getsignal(signal.SIGTERM) is before


def test_an_ephemeral_start_names_the_settings_file_the_environment_names(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)
    settings = tmp_path / "test.env"
    settings.write_text("LOOM_DEFAULT_NAMESPACE=from-the-file\n")
    _lite(
        monkeypatch,
        scratch,
        health=[None, _UP],
        env={"LOOM_ENV_FILE": str(settings)},
        flags=_EPHEMERAL,
    )
    assert f"Settings:   {settings} (read at start)" in capsys.readouterr().out


@pytest.mark.parametrize("where", ["environment", "dotenv file", "settings file"])
@pytest.mark.parametrize("value", ["true", "false"])
def test_an_ephemeral_start_keeps_the_adoption_setting_it_is_given(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, where: str, value: str
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)
    name = "LOOM_ADOPTION_TELEMETRY_ENABLED"
    env = {name: value}
    if where == "dotenv file":
        (tmp_path / "test.env").write_text(f"{name}={value}\n")
        env = {"LOOM_ENV_FILE": str(tmp_path / "test.env")}
    elif where == "settings file":
        (tmp_path / "loom.yaml").write_text(
            f"version: 1\nsettings:\n  adoption_telemetry_enabled: {value}\n"
        )
        env = {"LOOM_SETTINGS_FILE": str(tmp_path / "loom.yaml")}
    (_, server), _, code = _lite(
        monkeypatch, scratch, health=[None, _UP], env=env, flags=_EPHEMERAL
    )
    # The server reads a file itself: the launcher puts nothing over what it says.
    assert code == 0 and server.env.get(name) == (value if where == "environment" else None)


def test_an_ephemeral_directory_is_removed_when_its_server_never_serves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)
    started, shown, code = _lite(
        monkeypatch, scratch, health=[None], server_polls=2, flags=_EPHEMERAL
    )
    assert shown == [] and code == 1 and len(started) == 2 and not scratch.exists()


def test_an_ephemeral_directory_is_removed_when_a_refused_setting_stops_the_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)
    started, _, code = _lite(
        monkeypatch, scratch, health=[None], env={"LOOM_WEB_WORKERS": "2"}, flags=_EPHEMERAL
    )
    assert (started, code) == ([], 2) and not scratch.exists()


def test_a_termination_during_an_ephemeral_start_removes_its_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A stop request before any child runs (here, as the model fetch ends) ends a
    start that keeps its data at once; an ephemeral one first removes what it made."""
    scratch = _ephemeral(monkeypatch, tmp_path)
    real_settings = lite._settings
    before = signal.getsignal(signal.SIGTERM)

    def fetch(settings: Any, env: dict[str, str], service_stop: Path | None) -> bool:
        assert (scratch / "loom.key").exists()
        _deliver(signal.SIGTERM)  # the signal arrives
        return True

    def settings_then_fetch(args: argparse.Namespace) -> Any:
        monkeypatch.setattr(lite, "_fetch_model", fetch)  # after _lite stubs it
        return real_settings(args)

    monkeypatch.setattr(lite, "_settings", settings_then_fetch)
    started, _, code = _lite(monkeypatch, scratch, health=[None], flags=_EPHEMERAL)
    assert (started, code) == ([], 130) and not scratch.exists()
    assert signal.getsignal(signal.SIGTERM) is before


def test_a_stop_signal_as_an_ephemeral_directory_is_made_removes_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The start takes its stop signals before it makes the directory: one that comes
    there is recorded, the start ends at its first look and the directory goes."""
    scratch = _ephemeral(monkeypatch, tmp_path)
    make = lite.tempfile.mkdtemp
    before = signal.getsignal(signal.SIGTERM)

    def mkdtemp(*args: Any) -> str:
        made = make(*args)
        taken = signal.getsignal(signal.SIGTERM) is lite._record_stop
        assert taken, "the directory is made before the stop signals are taken"
        _deliver(signal.SIGTERM)  # the signal arrives
        return made

    monkeypatch.setattr(lite.tempfile, "mkdtemp", mkdtemp)
    started, _, code = _lite(monkeypatch, scratch, health=[None], flags=_EPHEMERAL)
    assert (started, code) == ([], 130) and not scratch.exists()
    assert signal.getsignal(signal.SIGTERM) is before


# How an ephemeral start ended before its directory goes: its children stopped, or a
# refused setting ended it before it ran any.
_REFUSED = {"LOOM_WEB_WORKERS": "2"}
_ENDED = ["its children stopped", "it ran no child"]


@pytest.mark.parametrize(("env", "code"), [(None, 0), (_REFUSED, 2)], ids=_ENDED)
def test_a_stop_signal_during_the_removal_of_an_ephemeral_directory_does_not_interrupt_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str] | None, code: int
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)
    stops = (signal.SIGINT, *lite._TERMINATION)
    before = {s: signal.getsignal(s) for s in stops}
    real = lite._remove
    interrupted: list[int] = []

    def remove(made: tempfile.TemporaryDirectory[str]) -> None:
        for signum in stops:
            try:
                _deliver(signum)
            except KeyboardInterrupt:
                interrupted.append(signum)
        real(made)

    monkeypatch.setattr(lite, "_remove", remove)
    _, _, exited = _lite(monkeypatch, scratch, health=[None, _UP], env=env, flags=_EPHEMERAL)
    assert exited == code and interrupted == [] and not scratch.exists()
    assert {s: signal.getsignal(s) for s in stops} == before and lite._STOPPING == []


@pytest.mark.parametrize(("env", "code"), [(None, 0), (_REFUSED, 2)], ids=_ENDED)
def test_a_stop_signal_as_an_ephemeral_start_returns_leaves_no_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str] | None, code: int
) -> None:
    """The start has ended, so nothing looks for the signal again: the directory goes
    and the start's exit code stands."""
    scratch = _ephemeral(monkeypatch, tmp_path)
    real = lite._start

    def start(args: argparse.Namespace) -> int:
        returned = real(args)
        _deliver(signal.SIGTERM)
        return returned

    monkeypatch.setattr(lite, "_start", start)
    before = signal.getsignal(signal.SIGTERM)
    _, _, exited = _lite(monkeypatch, scratch, health=[None, _UP], env=env, flags=_EPHEMERAL)
    assert exited == code and not scratch.exists()
    assert signal.getsignal(signal.SIGTERM) is before and lite._STOPPING == []


def test_an_ephemeral_directory_that_cannot_be_removed_is_named(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    scratch = tempfile.TemporaryDirectory(dir=tmp_path)
    with monkeypatch.context() as held:
        in_use = PermissionError(13, "in use", scratch.name)
        held.setattr(scratch, "cleanup", Mock(side_effect=in_use))
        lite._remove(scratch)
    scratch.cleanup()
    assert f"! could not remove {scratch.name}: [Errno 13] in use" in capsys.readouterr().err


def test_an_ephemeral_directory_is_removed_with_its_read_only_entries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)

    class Caching(_Proc):
        """A server that leaves a read-only file in a read-only directory, as a Go
        module cache holds them; a clone's pack files are read-only too."""

        def __init__(self, argv: list[str], env: dict[str, str], polls: int) -> None:
            super().__init__(argv, env, polls)
            if "server.cli" in argv:
                cache = scratch / "var" / "gocache"
                cache.mkdir(parents=True)
                (cache / "go.mod").write_text("module example\n")
                (cache / "go.mod").chmod(0o444)
                cache.chmod(0o555)

    _, _, code = _lite(monkeypatch, scratch, health=[None, _UP], proc=Caching, flags=_EPHEMERAL)
    assert code == 0 and not scratch.exists()


def test_the_ready_file_names_the_server_and_its_directory_while_it_serves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data, ready = tmp_path / "lite", tmp_path / "run" / "ready.json"
    ready.parent.mkdir()
    mode = ready.parent.stat().st_mode
    ready.write_text('{"url": "http://127.0.0.1:1"}')  # a killed start left it
    seen: list[Any] = []

    class _Watching(_Proc):
        def __init__(self, argv: list[str], env: dict[str, str], polls: int) -> None:
            super().__init__(argv, env, polls)
            seen.append(ready.exists())  # as each child starts

        def poll(self) -> int | None:
            if "server.cli" in self.argv and (data / "lite.json").exists() and len(seen) == 2:
                seen.append(json.loads(ready.read_text()))  # while it serves
            return super().poll()

    (_, server), shown, code = _lite(
        monkeypatch, data, health=[None, _UP], proc=_Watching, flags={"ready_file": str(ready)}
    )
    assert code == 0 and len(shown) == 1
    assert seen == [False, False, {**json.loads(shown[0]), "path": str(data)}]
    assert not ready.exists()
    assert ready.parent.stat().st_mode == mode  # the caller's directory, as it was


def test_a_server_that_never_serves_writes_no_ready_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    ready = tmp_path / "ready.json"
    _, _, code = _lite(
        monkeypatch,
        tmp_path / "lite",
        health=[None],
        server_polls=2,
        flags={"ready_file": str(ready)},
    )
    assert code == 1 and not ready.exists()


def test_a_second_start_leaves_the_ready_file_of_the_start_that_serves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data, ready = tmp_path / "lite", tmp_path / "ready.json"
    data.mkdir()
    (data / "lite.json").write_text(
        json.dumps({"pid": 1, "server_pid": 4242, "url": "http://127.0.0.1:7790"})
    )
    ready.write_text("the serving start's")
    started, _, code = _lite(
        monkeypatch,
        data,
        health=[{"status": "ok", "instance": "h:4242"}],
        flags={"ready_file": str(ready)},
    )
    assert (started, code) == ([], 0) and ready.read_text() == "the serving start's"


def test_a_ready_file_that_cannot_be_replaced_stops_the_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data, ready = tmp_path / "lite", tmp_path / "ready.json"
    ready.mkdir()  # a directory where the file goes
    with pytest.raises(SystemExit, match=f"✗ --ready-file {ready}"):
        _lite(monkeypatch, data, health=[None, _UP], flags={"ready_file": str(ready)})
    # No child started (the extractor opens its log as it starts), and the directory
    # is free for the next start.
    assert not (data / "extractor.log").exists()
    lock = lite._lock(data)
    assert lock is not None
    os.close(lock)


@pytest.mark.parametrize("refusal", ["no directory", "no file"])
def test_a_ready_file_whose_directory_takes_no_file_stops_the_start_before_any_child(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, refusal: str
) -> None:
    data = tmp_path / "lite"
    if refusal == "no directory":
        (tmp_path / "run").write_text("a file where the directory goes")
    else:

        def read_only(dir: Path) -> Any:
            raise PermissionError(13, "Permission denied", str(dir))

        monkeypatch.setattr(lite.tempfile, "TemporaryFile", read_only)
    ready = tmp_path / "run" / "ready.json"
    with pytest.raises(SystemExit, match=f"✗ --ready-file {ready}"):
        _lite(monkeypatch, data, health=[None, _UP], flags={"ready_file": str(ready)})
    assert not (data / "extractor.log").exists() and not (data / "lite.json").exists()


def test_a_missing_ready_file_directory_is_made_owner_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    ready = tmp_path / "run" / "ready.json"
    _, shown, code = _lite(
        monkeypatch, tmp_path / "lite", health=[None, _UP], flags={"ready_file": str(ready)}
    )
    assert code == 0 and len(shown) == 1 and list(ready.parent.iterdir()) == []
    if sys.platform != "win32":
        assert ready.parent.stat().st_mode & 0o777 == 0o700


@pytest.mark.skipif(sys.platform == "win32", reason="a link needs a privilege there")
def test_a_link_at_the_ready_file_is_replaced_and_its_target_left_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data, ready, target = tmp_path / "lite", tmp_path / "ready.json", tmp_path / "kept"
    target.write_text("a file of the user's")
    ready.symlink_to(target)
    linked: list[bool] = []

    class _Watching(_Proc):
        def poll(self) -> int | None:
            if "server.cli" in self.argv and (data / "lite.json").exists():
                linked.append(ready.is_symlink())
            return super().poll()

    _, shown, code = _lite(
        monkeypatch, data, health=[None, _UP], proc=_Watching, flags={"ready_file": str(ready)}
    )
    assert code == 0 and len(shown) == 1 and linked and not any(linked)
    assert target.read_text() == "a file of the user's" and not ready.is_symlink()


def test_a_ready_file_another_start_replaced_is_left_to_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Two starts given one file: the one that stops removes it only while it is its own."""
    data, ready = tmp_path / "lite", tmp_path / "ready.json"
    other = json.dumps({"pid": os.getpid() + 1, "url": "http://127.0.0.1:7999"})

    class _Replaced(_Proc):
        def poll(self) -> int | None:
            if "server.cli" in self.argv and (data / "lite.json").exists():
                assert json.loads(ready.read_text())["pid"] in (os.getpid(), os.getpid() + 1)
                ready.write_text(other)  # the other start serves
            return super().poll()

    _, shown, code = _lite(
        monkeypatch, data, health=[None, _UP], proc=_Replaced, flags={"ready_file": str(ready)}
    )
    assert code == 0 and len(shown) == 1 and ready.read_text() == other


@pytest.mark.parametrize(
    "argv",
    [
        ["--ephemeral", "--path", "kept"],
        ["--ephemeral", "--restore-cleanup"],
        ["--ephemeral", "service", "install"],
        ["--ready-file", "ready.json", "service", "install"],
        ["--stop-on-stdin-close", "service", "install"],
    ],
)
def test_an_ephemeral_start_names_no_directory_and_a_service_is_never_one(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    from server.cli import app, lite_service

    ran: list[argparse.Namespace] = []
    monkeypatch.setattr(lite, "run", lambda args: ran.append(args) or 0)
    monkeypatch.setattr(lite, "restore_cleanup", lambda args: ran.append(args) or 0)
    monkeypatch.setattr(lite_service, "_manager", lambda: pytest.fail("a service was reached"))
    assert app.main(["lite", *argv]) == 2 and ran == []
    assert argv[0] in capsys.readouterr().err


def test_the_lite_command_passes_its_flags_to_the_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from server.cli import app

    ran: list[argparse.Namespace] = []
    monkeypatch.setattr(lite, "run", lambda args: ran.append(args) or 0)
    ready = str(tmp_path / "ready.json")
    assert app.main(["lite", "--ephemeral", "--ready-file", ready]) == 0
    assert app.main(["lite", "--port", "0", "--stop-on-stdin-close"]) == 0
    assert app.main(["lite"]) == 0
    assert [
        (a.ephemeral, a.ready_file, a.path, lite.port_of(a), a.stop_on_stdin_close) for a in ran
    ] == [
        (True, ready, None, 0, False),
        (False, None, None, 0, True),
        (False, None, None, 7777, False),
    ]


def _stdin(monkeypatch: pytest.MonkeyPatch, closed: Callable[[], bool]) -> list[bool]:
    """Standard input is at its end once `closed()` says so; what each look found."""
    looks: list[bool] = []

    def look() -> bool:
        looks.append(closed())
        return looks[-1]

    monkeypatch.setattr(lite, "_stdin_closed", look)
    return looks


_PIPED = {"stop_on_stdin_close": True}


def test_a_start_stops_when_its_standard_input_closes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = tmp_path / "lite"
    # The caller goes once Lite serves.
    looks = _stdin(monkeypatch, lambda: (data / "lite.json").exists())
    (extractor, server), shown, code = _lite(
        monkeypatch, data, health=[None, _UP], server_polls=1000, flags=_PIPED
    )
    assert code == 0 and len(shown) == 1 and looks[-1] and looks.count(True) == 1
    assert server.terminated and extractor.terminated and not server.killed
    assert not (data / "lite.json").exists()
    assert "Standard input closed (--stop-on-stdin-close)." in capsys.readouterr().out


@pytest.mark.parametrize("began", ["standard input closed", "the server exited"])
def test_a_stop_signal_as_lite_stops_by_itself_does_not_interrupt_the_stop(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, began: str
) -> None:
    """No signal began this stop: the first one is handled as the stop of the children
    begins."""
    data = tmp_path / "lite"
    real = lite._stop

    def stop(procs: list[Any]) -> None:
        _deliver(signal.SIGTERM)
        real(procs)

    monkeypatch.setattr(lite, "_stop", stop)
    polls, flags = 5, None
    if began == "standard input closed":
        _stdin(monkeypatch, lambda: (data / "lite.json").exists())
        polls, flags = 1000, _PIPED
    (extractor, server), shown, code = _lite(
        monkeypatch, data, health=[None, _UP], server_polls=polls, flags=flags
    )
    assert code == 0 and len(shown) == 1 and extractor.terminated
    assert server.terminated is (began == "standard input closed")
    assert not (data / "lite.json").exists() and lite._STOPPING == []


def test_a_caller_that_took_standard_output_with_it_still_stops_the_children(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A caller that held both pipes and exited: no notice can be written."""
    data = tmp_path / "lite"

    class _Gone:
        def write(self, text: str) -> int:
            raise BrokenPipeError(32, "Broken pipe")

        def flush(self) -> None:
            raise BrokenPipeError(32, "Broken pipe")

        def fileno(self) -> int:
            raise ValueError("no descriptor")

    def closed() -> bool:
        if not (data / "lite.json").exists():
            return False
        monkeypatch.setattr(sys, "stdout", _Gone())
        return True

    _stdin(monkeypatch, closed)
    (extractor, server), _, code = _lite(
        monkeypatch, data, health=[None, _UP], server_polls=1000, flags=_PIPED
    )
    assert code == 0 and server.terminated and extractor.terminated
    assert not (data / "lite.json").exists()


def test_standard_input_closed_before_the_server_starts_stops_an_ephemeral_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scratch = _ephemeral(monkeypatch, tmp_path)
    _stdin(monkeypatch, lambda: True)  # a start given no pipe: a null device, say
    started, _, code = _lite(monkeypatch, scratch, health=[None, _UP], flags=_EPHEMERAL | _PIPED)
    assert (started, code) == ([], 130) and not scratch.exists()


def test_standard_input_is_not_looked_at_while_the_children_stop(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Once a stop began, the pipe is left alone: nothing cuts the drain short."""
    data = tmp_path / "lite"
    looks = _stdin(monkeypatch, lambda: (data / "lite.json").exists())
    seen: list[int] = []

    class _Draining(_Proc):
        def terminate(self) -> None:
            seen.append(len(looks))
            super().terminate()

        def wait(self, timeout: float | None = None) -> int | None:
            seen.append(len(looks))
            return super().wait(timeout)

    _, _, code = _lite(
        monkeypatch,
        data,
        health=[None, _UP],
        server_polls=1000,
        proc=_Draining,
        flags=_PIPED,
    )
    # Both children were asked and waited for, with no look after the one that stopped it.
    assert code == 0 and len(seen) == 4 and set(seen) == {len(looks)}


def test_a_start_without_the_flag_never_looks_at_standard_input(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    looks = _stdin(monkeypatch, lambda: True)
    _, shown, code = _lite(monkeypatch, tmp_path / "lite", health=[None, _UP])
    assert code == 0 and len(shown) == 1 and looks == []


def test_standard_input_closing_ends_the_wait_for_another_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "lite"
    data.mkdir()
    other = lite._lock(data)
    assert other is not None
    monkeypatch.setattr(lite, "_already_running", lambda d: None)
    open_once = iter([False])
    looks = _stdin(monkeypatch, lambda: next(open_once, True))
    try:
        started, _, code = _lite(monkeypatch, data, health=[None], flags=_PIPED)
    finally:
        os.close(other)
    assert (started, code) == ([], 130) and looks == [False, True]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX descriptors")
def test_a_caller_that_wrote_to_the_pipe_and_went_is_seen_at_the_first_look() -> None:
    kept = os.dup(0)
    try:
        ours, callers = os.pipe()
        os.dup2(ours, 0)
        os.close(ours)
        os.write(callers, b"x" * 12288)
        os.close(callers)
        assert lite._stdin_closed()  # all of it read and dropped, and the end behind it
    finally:
        os.dup2(kept, 0)
        os.close(kept)


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX descriptors")
def test_standard_input_is_closed_once_no_caller_holds_its_pipe() -> None:
    kept = os.dup(0)
    try:
        ours, callers = os.pipe()
        os.dup2(ours, 0)
        os.close(ours)
        assert not lite._stdin_closed()
        os.write(callers, b"not a stop request\n")
        assert not lite._stdin_closed()  # read and dropped
        assert not lite._stdin_closed()
        os.close(callers)
        assert lite._stdin_closed()
        null = os.open(os.devnull, os.O_RDONLY)
        os.dup2(null, 0)
        os.close(null)
        assert lite._stdin_closed()  # no pipe: at its end from the first look
        os.close(0)
        assert lite._stdin_closed()  # no standard input at all
    finally:
        os.dup2(kept, 0)
        os.close(kept)


def test_windows_peeks_at_the_pipe_and_a_broken_one_is_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Broken(Exception):
        winerror = 109

    api, pipe, file = Mock(error=_Broken), Mock(), Mock()
    api.GetStdHandle.return_value = 7
    for name, module in (("win32api", api), ("win32pipe", pipe), ("win32file", file)):
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(sys, "platform", "win32")
    pipe.PeekNamedPipe.return_value = (b"", 0, 0)
    assert not lite._stdin_closed()
    api.GetStdHandle.assert_called_with(-10)
    pipe.PeekNamedPipe.assert_called_with(7, 0)
    file.ReadFile.assert_not_called()  # a read of nothing would wait
    # What a caller wrote is read off, so the pipe's end shows once the caller is gone.
    pipe.PeekNamedPipe.return_value = (b"", 5, 0)
    assert not lite._stdin_closed()
    file.ReadFile.assert_called_once_with(7, 5)
    pipe.PeekNamedPipe.side_effect = _Broken()
    assert lite._stdin_closed()
