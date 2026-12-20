"""`loom.lite.start`: the Loom Lite serving a data directory, found through the file it
keeps there or started as its own program, with fake processes and health. And
`loom.lite.ephemeral`: a Loom Lite that keeps nothing, started for one block and stopped
with it."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest
from loom import lite

URL = "http://127.0.0.1:7790"


class _Proc:
    def __init__(self, code: int | None) -> None:
        self.returncode = code

    def poll(self) -> int | None:
        return self.returncode


def _serve(monkeypatch: pytest.MonkeyPatch, answers: dict[str, tuple[int, Any]]) -> list[list[str]]:
    """Fake health answers by URL, a fake clock and Popen; the commands started."""
    started: list[list[str]] = []
    clock = [0.0]

    def tick() -> float:
        clock[0] += 1.0
        return clock[0]

    monkeypatch.setattr(lite, "_get", lambda url: answers.get(url, (0, None)))
    monkeypatch.setattr(lite.shutil, "which", lambda name: f"/bin/{name}")
    monkeypatch.setattr(lite.time, "sleep", lambda s: None)
    monkeypatch.setattr(lite.time, "monotonic", tick)
    monkeypatch.setattr(
        lite.subprocess, "Popen", lambda argv, **kw: started.append(argv) or _Proc(None)
    )
    return started


def _lite_serves(
    answers: dict[str, tuple[int, Any]], data: Path, *, url: str = URL, pid: int = 41
) -> None:
    """`data`'s running file names server `pid` at `url`, which answers as it and is ready."""
    data.mkdir(parents=True, exist_ok=True)
    (data / "lite.json").write_text(json.dumps({"pid": 40, "server_pid": pid, "url": url}))
    answers[f"{url}/v1/health"] = (200, {"status": "ok", "instance": f"host:{pid}"})
    answers[f"{url}/v1/health/ready"] = (200, {"ready": True, "failing": []})


def test_start_finds_the_lite_running_on_the_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answers: dict[str, tuple[int, Any]] = {}
    started = _serve(monkeypatch, answers)
    _lite_serves(answers, tmp_path)
    assert lite.start(tmp_path) == URL and started == []


def test_a_degraded_lite_that_is_ready_serves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answers: dict[str, tuple[int, Any]] = {}
    started = _serve(monkeypatch, answers)
    _lite_serves(answers, tmp_path)
    answers[f"{URL}/v1/health"] = (200, {"status": "degraded", "instance": "host:41"})
    assert lite.start(tmp_path) == URL and started == []


def test_start_waits_on_a_lite_that_is_not_ready_and_names_its_checks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answers: dict[str, tuple[int, Any]] = {}
    started = _serve(monkeypatch, answers)
    _lite_serves(answers, tmp_path)
    answers[f"{URL}/v1/health/ready"] = (503, {"ready": False, "failing": ["migrations"]})
    with pytest.raises(TimeoutError, match=r"within 5 s \(failing: migrations\)"):
        lite.start(tmp_path, timeout_s=5)
    assert started == []  # it is this directory's Lite: no second one is started


@pytest.mark.parametrize(
    "running",
    [
        # Another process answers at the URL the file names: the file outlived its Lite.
        json.dumps({"pid": 40, "server_pid": 99, "url": URL}),
        "",  # empty, or cut short by a crash
        '{"pid": 40, "url"',
        "[1]",
    ],
)
def test_a_running_file_that_names_no_live_server_starts_lite(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, running: str
) -> None:
    answers: dict[str, tuple[int, Any]] = {}
    started = _serve(monkeypatch, answers)
    _lite_serves(answers, tmp_path, pid=41)
    (tmp_path / "lite.json").write_text(running)
    with pytest.raises(TimeoutError):
        lite.start(tmp_path, timeout_s=3)
    assert started == [["/bin/clickhouse-loom-lite", "--path", str(tmp_path), "--port", "7777"]]


def test_start_runs_lite_on_the_directory_and_waits_for_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = tmp_path / "app-loom"
    answers: dict[str, tuple[int, Any]] = {}
    started = _serve(monkeypatch, answers)
    polls = iter(range(3))

    def poll(self: _Proc) -> int | None:
        if next(polls, 2) == 2:  # the third poll: Lite is up and has named itself
            _lite_serves(answers, data, url="http://127.0.0.1:7781")
        return None

    monkeypatch.setattr(_Proc, "poll", poll)
    assert lite.start(data, port=7781) == "http://127.0.0.1:7781"
    assert started == [["/bin/clickhouse-loom-lite", "--path", str(data), "--port", "7781"]]
    assert data.stat().st_mode & 0o777 == 0o700 and (data / "lite.log").exists()


@pytest.mark.parametrize("local_llm", [None, "ollama", "off"])
def test_start_passes_the_local_llm_choice_to_the_lite_it_starts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, local_llm: Any
) -> None:
    """`local_llm` is Lite's LOOM_LOCAL_MODELS; None leaves the environment as it is."""
    _serve(monkeypatch, {})
    monkeypatch.setenv("LOOM_LOCAL_MODELS", "off")
    envs: list[dict[str, str] | None] = []
    monkeypatch.setattr(
        lite.subprocess, "Popen", lambda argv, **kw: envs.append(kw["env"]) or _Proc(None)
    )
    with pytest.raises(TimeoutError):
        lite.start(tmp_path, timeout_s=2, local_llm=local_llm)
    if local_llm is None:
        assert envs == [None]
    else:
        assert len(envs) == 1 and envs[0] is not None
        assert envs[0] == {**os.environ, "LOOM_LOCAL_MODELS": local_llm}


def test_start_refuses_another_local_llm_before_it_starts_anything(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    started = _serve(monkeypatch, {})
    with pytest.raises(ValueError, match="local_llm takes 'ollama' or 'off'"):
        lite.start(tmp_path / "x", local_llm="llama")  # type: ignore[arg-type]
    assert started == [] and not (tmp_path / "x").exists()


def test_start_defaults_to_the_directory_lite_defaults_to(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answers: dict[str, tuple[int, Any]] = {}
    started = _serve(monkeypatch, answers)
    _lite_serves(answers, tmp_path / "x")
    monkeypatch.setenv("LOOM_CHDB_PATH", str(tmp_path / "x"))
    assert lite.start() == URL and started == []


def test_start_runs_lite_through_uvx_at_the_sdks_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    found = {"uvx": "/bin/uvx"}
    monkeypatch.setattr(lite.shutil, "which", lambda name: found.get(name))
    # An interpreter Lite's wheels cover, whatever uv's default is.
    assert lite.command() == [
        "/bin/uvx",
        "--python",
        ">=3.12,<3.14",
        f"clickhouse-loom-lite=={lite.__version__}",
    ]
    found.clear()
    with pytest.raises(FileNotFoundError, match="pipx install --python 3.13 clickhouse-loom-lite"):
        lite.command()


@pytest.mark.parametrize(
    ("version", "package"),
    [
        ("1.5.0", "clickhouse-loom-lite==1.5.0"),
        # A candidate publishes no Lite: its SDK runs the newest one.
        ("1.5.0rc1", "clickhouse-loom-lite@latest"),
        ("1.5.0.dev3", "clickhouse-loom-lite@latest"),
    ],
)
def test_a_candidate_sdk_runs_the_newest_lite(version: str, package: str) -> None:
    assert lite._lite_release(version) == package


def test_start_names_the_log_when_lite_exits_without_serving(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _serve(monkeypatch, {})
    monkeypatch.setattr(
        lite.subprocess, "Popen", lambda argv, **kw: _Proc(1)
    )  # another Loom on the port
    with pytest.raises(
        RuntimeError,
        match="could not be installed, port 7777 is taken, or its settings refused the start",
    ) as e:
        lite.start(tmp_path)
    assert str(tmp_path / "lite.log") in str(e.value)


def test_start_gives_up_past_its_timeout(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _serve(monkeypatch, {})
    with pytest.raises(TimeoutError, match="within 5 s; see"):
        lite.start(tmp_path, timeout_s=5)


def test_start_on_port_0_asks_lite_for_a_free_port_and_takes_the_one_it_names(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answers: dict[str, tuple[int, Any]] = {}
    started = _serve(monkeypatch, answers)
    monkeypatch.setattr(
        _Proc, "poll", lambda self: _lite_serves(answers, tmp_path, url="http://127.0.0.1:7802")
    )
    assert lite.start(tmp_path, port=0) == "http://127.0.0.1:7802"
    assert started == [["/bin/clickhouse-loom-lite", "--path", str(tmp_path), "--port", "0"]]


def test_start_on_port_0_blames_no_port_when_lite_exits_without_serving(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _serve(monkeypatch, {})
    monkeypatch.setattr(lite.subprocess, "Popen", lambda argv, **kw: _Proc(1))
    with pytest.raises(
        RuntimeError, match=r"\(Lite could not be installed, or its settings refused the start\)"
    ):
        lite.start(tmp_path, port=0)


_SERVING = {"pid": 4000, "server_pid": 4001, "port": 7802, "url": "http://127.0.0.1:7802"}


class _Ephemeral:
    """A fake `clickhouse-loom-lite --ephemeral --stop-on-stdin-close --ready-file FILE`:
    it writes FILE on its `serves_at`-th poll (never, for 0) and removes it when it
    stops, as Lite does. Its pipe closing stops it unless it is `busy` (it does not
    look at the pipe), when a termination does, unless it `hangs`, when only a kill
    does."""

    def __init__(
        self,
        argv: list[str],
        out: Any,
        *,
        serves_at: int = 2,
        code: int | None = None,
        busy: bool = False,
        hangs: bool = False,
    ) -> None:
        self.argv, self.returncode, self.busy, self.hangs = argv, code, busy or hangs, hangs
        self.ready = Path(argv[argv.index("--ready-file") + 1])
        self.polls, self.serves_at = 0, serves_at
        self.asked: list[str] = []
        self.stdin = self
        out.write(b"\xe2\x9c\x97 the reason Lite gave\n")

    def poll(self) -> int | None:
        self.polls += 1
        if self.returncode is None and self.polls == self.serves_at:
            self.ready.write_text(json.dumps({**_SERVING, "path": "/tmp/loom-lite-x"}))
        return self.returncode

    def stop(self, how: str, heard: bool) -> None:
        self.asked.append(how)
        if heard and self.returncode is None:
            self.ready.unlink(missing_ok=True)
            self.returncode = -9 if how == "kill" else 0

    def close(self) -> None:
        self.stop("its pipe", not self.busy)

    def terminate(self) -> None:
        self.stop("terminate", not self.hangs)

    def kill(self) -> None:
        self.stop("kill", True)

    def wait(self, timeout: float | None = None) -> int:
        self.asked.append(f"wait {timeout:g}" if timeout else "wait")
        if self.returncode is None:
            raise subprocess.TimeoutExpired(self.argv, timeout or 0)
        return self.returncode


@pytest.fixture(autouse=True)
def _temporary_files_under_tmp_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """`lite.ephemeral` keeps Lite's output under the system's temporary directory."""
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))


def _ephemeral(monkeypatch: pytest.MonkeyPatch, **how: Any) -> list[_Ephemeral]:
    """Fake Popen and clock for `lite.ephemeral`; the Lites it started."""
    started: list[_Ephemeral] = []
    clock = iter(range(10**6))
    monkeypatch.setattr(lite.shutil, "which", lambda name: f"/bin/{name}")
    monkeypatch.setattr(lite.time, "sleep", lambda s: None)
    monkeypatch.setattr(lite.time, "monotonic", lambda: float(next(clock)))

    def popen(argv: list[str], **kw: Any) -> _Ephemeral:
        assert kw["stdout"] is kw["stderr"]
        # Lite holds a pipe from the application, in a session of its own.
        assert kw["stdin"] is subprocess.PIPE and kw["start_new_session"] is True
        started.append(_Ephemeral(argv, kw["stdout"], **how))
        return started[-1]

    monkeypatch.setattr(lite.subprocess, "Popen", popen)
    return started


def test_ephemeral_serves_for_its_block_and_stops_lite_with_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = _ephemeral(monkeypatch)
    with lite.ephemeral() as url:
        (proc,) = started
        scratch = proc.ready.parent
        # Where `tempfile.tempdir` names: the Lite smoke moves it to check what is left.
        assert scratch.parent == Path(tempfile.gettempdir())
        assert url == _SERVING["url"] and proc.asked == []
        assert proc.argv == [
            "/bin/clickhouse-loom-lite",
            "--ephemeral",
            "--stop-on-stdin-close",
            "--port",
            "0",
            "--ready-file",
            str(scratch / "ready.json"),
        ]
        assert (scratch / "lite.log").read_bytes().startswith(b"\xe2\x9c\x97")
        assert proc.stdin in lite._PIPES
    # Its pipe closes, which reaches the supervisor whatever launcher stands before it.
    assert proc.asked == ["its pipe", "wait 60"] and not scratch.exists()


def test_a_process_forked_from_the_application_closes_its_copy_of_each_pipe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """It would hold the pipe open, and Lite running, after the application ended."""
    started = _ephemeral(monkeypatch)
    with lite.ephemeral(), lite.ephemeral():
        first, second = started
        lite._close_pipes()  # what the fork hook runs in the forked process
        assert (first.asked, second.asked) == (["its pipe"], ["its pipe"])


def test_a_process_forked_from_the_block_that_leaves_it_stops_and_removes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker that ends by an exception or `sys.exit` unwinds through the block."""
    started = _ephemeral(monkeypatch)
    worker = os.getpid() + 1
    with monkeypatch.context() as forked, lite.ephemeral():
        (proc,) = started
        forked.setattr(lite.os, "getpid", lambda: worker)
    assert proc.asked == [] and (proc.ready.parent / lite.LOG_FILE).exists()


def test_ephemeral_on_a_named_port_asks_lite_for_it(monkeypatch: pytest.MonkeyPatch) -> None:
    started = _ephemeral(monkeypatch)
    with lite.ephemeral(port=7790):
        assert started[0].argv[3:5] == ["--port", "7790"]


@pytest.mark.parametrize("local_llm", [None, "ollama", "off"])
def test_ephemeral_passes_local_llm_as_lites_option(
    monkeypatch: pytest.MonkeyPatch, local_llm: Any
) -> None:
    """The option, not `start`'s LOOM_LOCAL_MODELS: its directory is new each time, so
    the preset applies to that Lite alone. None leaves the environment's choice."""
    started = _ephemeral(monkeypatch)
    envs: list[Any] = []
    popen = lite.subprocess.Popen
    monkeypatch.setattr(
        lite.subprocess, "Popen", lambda argv, **kw: envs.append(kw.get("env")) or popen(argv, **kw)
    )
    with lite.ephemeral(local_llm=local_llm):
        (proc,) = started
    assert proc.argv[7:] == ([] if local_llm is None else ["--local-llm", local_llm])
    assert envs == [None]


def test_ephemeral_refuses_another_local_llm_before_it_starts_anything(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    started = _ephemeral(monkeypatch)
    # Its scratch directory would be made here, so an empty directory shows none was.
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    with pytest.raises(ValueError, match="local_llm takes 'ollama' or 'off'"):
        with lite.ephemeral(local_llm="llama"):  # type: ignore[arg-type]
            pass
    assert started == [] and list(tmp_path.iterdir()) == []


def test_ephemeral_stops_lite_when_its_block_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    started = _ephemeral(monkeypatch)
    with pytest.raises(ZeroDivisionError), lite.ephemeral():
        1 / 0  # noqa: B018 — the block fails
    assert started[0].asked == ["its pipe", "wait 60"]
    assert not started[0].ready.parent.exists()


def test_ephemeral_warns_with_lites_output_when_it_fails_during_the_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = _ephemeral(monkeypatch)
    said = "exited with 3 during the block:\n✗ the reason Lite gave"
    with pytest.warns(RuntimeWarning, match=said), lite.ephemeral():
        started[0].returncode = 3


def test_ephemeral_leaves_a_directory_it_cannot_remove_and_raises_what_the_block_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A killed Lite's child can still hold its output file open, and Windows removes
    no open file."""
    started = _ephemeral(monkeypatch)
    real = os.unlink

    def unlink(path: Any, **how: Any) -> None:
        if str(path).endswith(lite.LOG_FILE):
            raise PermissionError(13, "in use", str(path))
        real(path, **how)

    monkeypatch.setattr(os, "unlink", unlink)
    with pytest.raises(RuntimeError, match="the block's own"), lite.ephemeral():
        raise RuntimeError("the block's own")
    assert (started[0].ready.parent / lite.LOG_FILE).exists()


def test_ephemeral_raises_with_lites_output_when_it_exits_without_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = _ephemeral(monkeypatch, code=1)
    with (
        pytest.raises(RuntimeError, match="exited with 1 without serving:\n✗ the reason Lite gave"),
        lite.ephemeral(),
    ):
        pytest.fail("no Lite served")
    assert started[0].asked == ["its pipe", "wait 60"] and not started[0].ready.parent.exists()


def test_ephemeral_gives_up_past_its_timeout_and_stops_the_lite_it_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = _ephemeral(monkeypatch, serves_at=0)
    with (
        pytest.raises(TimeoutError, match="did not serve within 5 s:\n✗ the reason Lite gave"),
        lite.ephemeral(timeout_s=5),
    ):
        pytest.fail("no Lite served")
    # It named no server yet: the pipe reaches a start at any point.
    assert started[0].asked == ["its pipe", "wait 60"] and started[0].returncode == 0


def test_ephemeral_terminates_a_lite_that_did_not_see_its_pipe_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One that downloads the model, or whose pipe a forked process still holds."""
    started = _ephemeral(monkeypatch, busy=True)
    with lite.ephemeral():
        pass
    assert started[0].asked == ["its pipe", "wait 60", "terminate", "wait 60"]
    assert started[0].returncode == 0


def test_ephemeral_kills_a_lite_that_does_not_stop(monkeypatch: pytest.MonkeyPatch) -> None:
    started = _ephemeral(monkeypatch, hangs=True)
    with lite.ephemeral():
        pass
    assert started[0].asked == ["its pipe", "wait 60", "terminate", "wait 60", "kill", "wait"]


def test_the_end_of_lites_output_is_read_as_utf_8_whatever_the_locale(tmp_path: Path) -> None:
    """Lite writes UTF-8; a Windows locale, or the C locale here, would garble its `✗`."""
    log = tmp_path / "lite.log"
    log.write_bytes("first\n✗ the reason Lite gave\n".encode())
    script = (
        "import sys; from pathlib import Path; from loom import lite; "
        "sys.stdout.buffer.write(lite._tail(Path(sys.argv[1])).encode())"
    )
    env = {
        **os.environ,
        "PYTHONPATH": str(Path(lite.__file__).parents[1]),
        "LC_ALL": "C",
        "PYTHONCOERCECLOCALE": "0",
        "PYTHONUTF8": "0",
    }
    done = subprocess.run(
        [sys.executable, "-c", script, str(log)], env=env, capture_output=True, check=True
    )
    assert done.stdout.decode() == "first\n✗ the reason Lite gave"


def test_lite_names_the_files_the_server_keeps() -> None:
    from server.cli import lite as server_lite

    assert (lite.RUNNING_FILE, lite.DEFAULT_PATH) == (server_lite.RUNNING_FILE, "~/.loom/lite")
    from server.settings.catalog import ClickHouseSettings

    default: Any = ClickHouseSettings.model_fields["chdb_path"].default
    assert default == lite.DEFAULT_PATH
