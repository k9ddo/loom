"""Loom Lite for an application on this machine: `start()` returns the URL of the Loom
Lite serving a data directory, starting one when none is, for `Agent(base_url=...)`.

    from loom import Agent, lite

    async with Agent(namespace="my-app", base_url=lite.start()) as agent:
        ...

Lite runs as its own program (`clickhouse-loom-lite`, from PATH, or through `uvx` at
this SDK's version, the newest for a candidate SDK), so its pinned dependencies never
meet the application's. It outlives the application: the next `start()` on the same
directory finds it through the file it keeps there while it runs, and `loom lite` in a
terminal finds it too.

A test, or a run that keeps nothing, takes `ephemeral()` instead: a Loom Lite on a new
temporary directory and a free port, stopped and removed when the block ends, or when
the application ends any other way.

    @pytest.fixture(scope="session")
    def loom_url():
        with lite.ephemeral() as url:
            yield url
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import warnings
import weakref
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO, Any, Literal

from loom._version import __version__

DEFAULT_PATH = "~/.loom/lite"
# What Loom Lite keeps in its data directory while it serves:
# {"pid", "server_pid", "port", "url"}.
RUNNING_FILE = "lite.json"
LOG_FILE = "lite.log"
# The interpreters Lite's pinned wheels are built and tested for.
PYTHON = ">=3.12,<3.14"
_POLL_S = 0.25
# Lite gives its server and extractor 30 s to stop, then removes an ephemeral directory.
_STOP_S = 60.0
# The pipes `ephemeral` holds to its Lites. A process forked from this one closes its
# copies, or it would hold each open, and its Lite running, after this one ended.
_PIPES: weakref.WeakSet[IO[bytes]] = weakref.WeakSet()


def _close_pipes() -> None:
    for pipe in list(_PIPES):
        pipe.close()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_close_pipes)


def _get(url: str) -> tuple[int, Any]:
    """(status, JSON body) of a GET, a 503 included; (0, None) when nothing answers."""
    try:
        with urllib.request.urlopen(url, timeout=2) as answer:
            return answer.status, json.load(answer)
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.load(e)
        except ValueError:
            return e.code, None
    except (OSError, ValueError):
        return 0, None


def _named(data: Path) -> str | None:
    """The URL of the Loom Lite server `data`'s running file names, when the process
    answering there is that server."""
    try:
        known = json.loads((data / RUNNING_FILE).read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(known, dict) or not isinstance(known.get("server_pid"), int):
        return None
    url = str(known.get("url", ""))
    if not url:
        return None
    _, body = _get(f"{url}/v1/health")
    instance = str(body.get("instance", "")) if isinstance(body, dict) else ""
    return url if instance.rpartition(":")[2] == str(known["server_pid"]) else None


def _failing(url: str) -> list[str] | None:
    """None when the server at `url` serves (`/v1/health/ready` answers 200), else
    the required checks it fails."""
    status, body = _get(f"{url}/v1/health/ready")
    if status == 200:
        return None
    failing = body.get("failing") if isinstance(body, dict) else None
    return [str(f) for f in failing] if isinstance(failing, list) else []


def _lite_release(version: str) -> str:
    """The Lite package `uvx` runs for an SDK at `version`: that release, or for a
    candidate (`1.5.0rc1`), for which no Lite is published, the newest one."""
    final = version.replace(".", "").isdigit()
    # @latest: a bare name reuses whatever Lite uvx cached.
    return f"clickhouse-loom-lite=={version}" if final else "clickhouse-loom-lite@latest"


def command() -> list[str]:
    """How to run Loom Lite here: the installed `clickhouse-loom-lite`, else `uvx` with
    the Lite `_lite_release` names, on an interpreter it supports."""
    if installed := shutil.which("clickhouse-loom-lite"):
        return [installed]
    if uvx := shutil.which("uvx"):
        return [uvx, "--python", PYTHON, _lite_release(__version__)]
    raise FileNotFoundError(
        "Loom Lite is not installed: `pipx install --python 3.13 clickhouse-loom-lite`, or "
        "install uv (https://docs.astral.sh/uv/) to run it through uvx"
    )


def _check_local_llm(local_llm: object) -> None:
    if local_llm not in (None, "ollama", "off"):
        raise ValueError(f"local_llm takes 'ollama' or 'off', not {local_llm!r}")


def start(
    path: str | os.PathLike[str] | None = None,
    *,
    port: int = 7777,
    timeout_s: float = 600.0,
    local_llm: Literal["ollama", "off"] | None = None,
) -> str:
    """The URL of Loom Lite on the data directory `path` (default: the environment's
    `LOOM_CHDB_PATH`, else `~/.loom/lite`; Loom Lite reads that directory's `loom.env`,
    not the application's `.env`): the one already serving there, else one started on
    `port` (0: a free one) and waited for (a first start downloads the local embedding
    model and applies the schema).
    `local_llm` is `LOOM_LOCAL_MODELS` for the Lite this call starts: "ollama" writes
    the local-LLM preset into that `loom.env` on the first start of a new data
    directory with no LLM chosen, so Loom's model jobs run on the Ollama of this machine
    and a later start keeps the file's edits. An LLM is chosen by `LOOM_LLM_PROVIDER`, a
    non-empty `LOOM_LLM_MODEL`, `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`, set in the
    application's environment or in Lite's settings file (that `loom.env`, or the file
    `LOOM_ENV_FILE` names). A key alone chooses its provider, so with one in the
    application's environment the preset writes nothing and extraction runs on that
    provider. A key only in Lite's settings file counts as chosen too, but the server
    Lite starts does not choose its provider from it and runs the fake LLM unless one is
    saved in Models & keys; `lite.log` names the fix, which is to export the key or set
    `LOOM_LLM_PROVIDER` in that file. On a directory Lite has served the preset writes
    nothing either. When it writes nothing, `lite.log` says so, except where Lite
    already runs the local provider with the preset's lines (the models and keys guide,
    under Loom Lite, gives the rule). With `LOOM_ENV_FILE` naming another file or empty,
    that first start writes nothing either: Lite exits, and `lite.log` gives the lines
    to set in that file or in the application's environment.
    "off" leaves the preset out; a Lite already serving keeps its settings.
    Raises ValueError for any other `local_llm`, before anything starts; RuntimeError
    when the started Lite exits instead, with its log named; and TimeoutError past
    `timeout_s`, with the checks it still failed.

    Port 0 needs a Loom Lite that takes `--port 0`. One from an older release (an
    installed `clickhouse-loom-lite`, or the newest published one, which `uvx` runs for
    a candidate SDK) serves a port it does not name, so the call ends at `timeout_s`.
    That Lite stays up and holds the directory: stop its process before the next start."""
    _check_local_llm(local_llm)
    # None passes the application's environment on as it is. A started Lite has no
    # terminal, so it never asks.
    env = None if local_llm is None else {**os.environ, "LOOM_LOCAL_MODELS": local_llm}
    data = Path(path or os.environ.get("LOOM_CHDB_PATH") or DEFAULT_PATH).expanduser().resolve()
    log = data / LOG_FILE
    proc: subprocess.Popen[bytes] | None = None
    failing: list[str] | None = []
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        url = _named(data)
        if url is not None and (failing := _failing(url)) is None:
            return url
        if url is None and proc is None:
            data.mkdir(mode=0o700, parents=True, exist_ok=True)
            with log.open("ab") as out:
                proc = subprocess.Popen(
                    [*command(), "--path", str(data), "--port", str(port)],
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=out,
                    stderr=out,
                    start_new_session=True,  # outlive the application and its terminal
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
        elif url is None and proc is not None and proc.poll() is not None:
            if _named(data):  # another start on this directory won
                continue
            taken = f", port {port} is taken" if port else ""
            raise RuntimeError(
                f"Loom Lite exited with {proc.returncode} without serving {data}; {log} says "
                f"why (Lite could not be installed{taken}, or its settings refused the start)"
            )
        time.sleep(_POLL_S)
    waiting = f" (failing: {', '.join(failing)})" if failing else ""
    raise TimeoutError(f"Loom Lite did not serve {data} within {timeout_s:g} s{waiting}; see {log}")


def _ready(file: Path) -> dict[str, Any]:
    """What Loom Lite wrote to its `--ready-file`: {} until it serves."""
    try:
        known = json.loads(file.read_text())
    except (OSError, ValueError):
        return {}
    return known if isinstance(known, dict) else {}


def _tail(log: Path) -> str:
    """The end of Lite's output, for an error raised after its directory is gone."""
    try:
        text = log.read_text(encoding="utf-8", errors="replace")  # Lite writes UTF-8
        return "\n".join(text.splitlines()[-20:])
    except OSError:
        return ""


def _stop(proc: subprocess.Popen[bytes]) -> None:
    """Stop the Loom Lite `ephemeral` started, and wait until it has. Closing its pipe
    asks its supervisor, whatever launcher (uvx) stands before it, to drain the server
    and extractor and remove the directory. A Lite still running `_STOP_S` later has
    not seen the pipe close: it looks while it waits and serves, not during a model
    download. It is sent a termination signal, which stops it the same way, and killed
    `_STOP_S` after that. On Windows that signal ends the supervisor at once: its
    children stop as their pipes close, and its directory stays."""
    if proc.stdin is not None:
        proc.stdin.close()
    try:
        proc.wait(_STOP_S)
    except subprocess.TimeoutExpired:
        proc.terminate()
        try:
            proc.wait(_STOP_S)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


@contextmanager
def ephemeral(
    *,
    port: int = 0,
    timeout_s: float = 600.0,
    local_llm: Literal["ollama", "off"] | None = None,
) -> Iterator[str]:
    """The URL of a Loom Lite that keeps nothing, for a test or a one-off run: it serves
    a new temporary directory on a free port (or `port`), and leaving the block stops
    it, which removes the directory. It stops the same way when this process ends
    without leaving the block (a kill, a crash): Lite holds a pipe from it. Only this
    process's own temporary directory, which holds Lite's output, then stays. Two of
    them run side by side.

    Its settings come from the environment, and it sends no adoption report unless
    `LOOM_ADOPTION_TELEMETRY_ENABLED` is set. `local_llm` is Lite's `--local-llm`
    option: "ollama" writes the local-LLM preset into the new directory, so that Lite's
    model jobs run on the Ollama of this machine, over a provider key in the
    environment. Lite exits instead (RuntimeError) while the environment sets
    `LOOM_LLM_PROVIDER` or `LOOM_LLM_MODEL` to another LLM, or sets `LOOM_ENV_FILE`.
    "off" leaves the preset out; None leaves it to `LOOM_LOCAL_MODELS` in the
    environment. The local embedding model stays in the directory every Lite shares
    (`LOOM_LOCAL_EMBEDDING_MODEL_DIR`, by default `~/.loom/models`), so only the first
    start on a machine downloads it.
    Raises RuntimeError when Lite exits instead of serving (one from an older release,
    as under `start`, refuses `--ephemeral`) and TimeoutError past `timeout_s`, each
    with the end of Lite's output. A Lite that fails during the block is a
    RuntimeWarning with the end of its output as the block ends. A process forked from
    the block that leaves it stops nothing and removes nothing. Raises ValueError for
    any other `local_llm`, before anything starts."""
    _check_local_llm(local_llm)
    owner = os.getpid()
    scratch = tempfile.mkdtemp(prefix="loom-lite-sdk-")
    ready, log = Path(scratch, "ready.json"), Path(scratch, LOG_FILE)
    proc: subprocess.Popen[bytes] | None = None
    try:
        argv = [*command(), "--ephemeral", "--stop-on-stdin-close"]
        argv += ["--port", str(port), "--ready-file", str(ready)]
        if local_llm is not None:
            # The option, not `start`'s LOOM_LOCAL_MODELS: a new directory at every start
            # has no edits for a later start to keep, and the option says why it refuses.
            argv += ["--local-llm", local_llm]
        with log.open("ab") as out:
            proc = subprocess.Popen(
                argv,
                # Lite stops when this pipe closes: `_stop` closes it, and so does the
                # end of this process, however it comes.
                stdin=subprocess.PIPE,
                stdout=out,
                stderr=out,
                # The pipe is its one stop request: a terminal's Ctrl-C reaches it as the
                # block ends, after the code in the block has used it for the last time.
                start_new_session=True,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        if proc.stdin is not None:
            _PIPES.add(proc.stdin)
        deadline = time.monotonic() + timeout_s
        while not (url := str(_ready(ready).get("url", ""))):
            if proc.poll() is not None:
                raise RuntimeError(
                    f"Loom Lite exited with {proc.returncode} without serving:\n{_tail(log)}"
                )
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Loom Lite did not serve within {timeout_s:g} s:\n{_tail(log)}")
            time.sleep(_POLL_S)
        try:
            yield url
        finally:
            if proc.poll():  # it failed while the block ran; its output is removed next
                warnings.warn(
                    f"Loom Lite exited with {proc.returncode} during the block:\n{_tail(log)}",
                    RuntimeWarning,
                    stacklevel=3,
                )
    finally:
        # Lite and this directory belong to the process that started them, not to one
        # forked from the block, which can leave the block too.
        if os.getpid() == owner:
            if proc is not None:
                _stop(proc)
            # A Lite that was killed can still hold its output file open, and Windows
            # removes no open file: the directory then stays.
            shutil.rmtree(scratch, ignore_errors=True)
