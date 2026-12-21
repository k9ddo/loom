"""`loom lite`: Loom Lite, the server on embedded chDB for one user on this machine
(docs/architecture/loom-lite.md).

This process supervises two children: the server (`loom serve` on loopback with
`LOOM_STORAGE=chdb`) and, unless the settings name an extractor, the reference
extractor (`python -m loom_extractor`) on a free loopback port with a token made for
this start, restarted if it exits. It holds `LOCK_FILE` for its life, so one start at
a time runs on a data directory. Before it takes the lock, it writes the local-LLM
preset (`server.cli.local_llm_preset`) into the directory's `SETTINGS_FILE` when
`--local-llm ollama` asks; on the first start of a new directory with no LLM chosen,
when `LOOM_LOCAL_MODELS=ollama` asks or, on a terminal that finds Ollama answering, the
person says yes; an ephemeral start, and one that stops on stdin close, never ask.
Before the server starts, the data directory gets its secret (`SECRET_FILE`) and the
local embedding model is fetched once. While the server serves, `RUNNING_FILE` names
it, so a second `loom lite` or `loom.lite.start()` on the same directory finds it.
`--ready-file` names a second copy of it, for a start whose directory the caller does
not know: `--ephemeral` serves a new temporary directory, on a free port unless one is
named, and removes it on the way out. `--stop-on-stdin-close` ties a start to the
caller that holds a pipe to it.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from importlib.util import find_spec
from pathlib import Path
from typing import Any

from server.cli import local_llm_preset
from server.cli._client import server_shown
from server.cli._paths import write_private
from server.cli.up import _http_get_json, print_connect
from server.core.document_formats import serves_documents
from server.core.env_file import env_file_path
from server.core.file_lock import lock_exclusive
from server.core.llm_provider import (
    DEFAULT_MODEL_BY_PROVIDER,
    KEY_ENV_BY_PROVIDER,
    resolve_llm_provider,
)

# Under the data directory: the root secret the server signs with and seals the keys
# saved in the dashboard with (kept with the data it decrypts); the running server's
# {"pid" (this supervisor), "server_pid", "port", "url"}; and the lock a supervisor
# holds while it runs.
SECRET_FILE = "loom.key"
RUNNING_FILE = "lite.json"
LOCK_FILE = "lite.lock"
# The data directory's settings, read in place of a `.env` in the start directory.
SETTINGS_FILE = "loom.env"
LAUNCH_AGENT_LABEL = "com.clickhouse.loom-lite"
DEFAULT_PORT = 7777
_WINDOWS = sys.platform == "win32"
_TERMINATION: tuple[signal.Signals, ...] = (signal.SIGTERM,)
if sys.platform != "win32":
    _TERMINATION += (signal.SIGHUP,)
_SECRET_MIN_BYTES = 32  # server.auth.keyring.MIN_HMAC_BYTES
_HEALTH_POLL_S = 0.25  # not a setting: a poll interval of this command
# not a setting: what `subprocess.run` gives a child to act on the terminal's Ctrl-C
_DOWNLOAD_EXIT_S = 0.25
_PROGRESS_S = 10.0  # not a setting: how often this command says what it waits for
# The stop bound of Lite's children, above the server's stop at Lite's ready delay of 0.
_STOP_S = 30.0  # not a setting: this command's grace for the processes it started
_RESTART_MAX_S = 60.0  # not a setting: the ceiling of this command's restart pause
_EXTRACTOR_REFUSED = 78  # loom_extractor.__main__.EXIT_REFUSED_TO_START
# How long a start waits for another start on the same directory to serve it.
_OTHER_START_S = 600.0  # not a setting: a wait of one command-line run, not of serving
# How many free ports a `--port 0` start tries, each lost to another process in turn.
_PORT_PICKS = 3  # not a setting: a bound on this command's own retry


def _running(url: str) -> dict[str, Any] | None:
    """The health body of a Loom answering at `url`, or None."""
    _, body = _http_get_json(f"{url}/v1/health", timeout=2.0)
    return body if body is not None and "status" in body else None


def _readiness(url: str) -> tuple[bool, list[str]]:
    """Whether the server at `url` serves (`/v1/health/ready` answers 200, the
    criterion a load balancer reads), and the required checks it still fails."""
    status, body = _http_get_json(f"{url}/v1/health/ready", timeout=2.0)
    failing = (body or {}).get("failing")
    return status == 200, [str(f) for f in failing] if isinstance(failing, list) else []


def _is_process(body: dict[str, Any], pid: int) -> bool:
    """Whether a health body came from process `pid` (`instance` is hostname:pid)."""
    return str(body.get("instance", "")).rpartition(":")[2] == str(pid)


def secret(data: Path) -> str:
    """This data directory's root secret, made on its first start. It is published
    whole (written and synced, then linked into place), so a crash leaves no partial
    key, and a key that is there is never replaced: the keys saved in the dashboard
    are sealed with it."""
    path = data / SECRET_FILE
    if not path.exists():
        fd, tmp = tempfile.mkstemp(dir=data, prefix=f".{SECRET_FILE}.")  # 0600
        try:
            with os.fdopen(fd, "w") as f:
                f.write(secrets.token_hex(32))
                f.flush()
                os.fsync(f.fileno())
            try:
                os.link(tmp, path)
            except FileExistsError:
                pass  # another start made it first: its key is the one
        finally:
            os.unlink(tmp)
    value = path.read_text().strip()
    if len(value.encode()) < _SECRET_MIN_BYTES:
        raise SystemExit(
            f"✗ {path} is empty or damaged: restore it from your backup, as the keys saved "
            "in the dashboard need it; delete it only if this directory holds no data yet"
        )
    return value


def _check_private(data: Path) -> None:
    """Windows mode bits say nothing about who may read the store or its signing key."""
    if sys.platform != "win32":
        return
    import win32api
    import win32con
    import win32security as security

    token = security.OpenProcessToken(win32api.GetCurrentProcess(), win32con.TOKEN_QUERY)
    user, _ = security.GetTokenInformation(token, security.TokenUser)
    trusted = (
        user,
        security.CreateWellKnownSid(security.WinLocalSystemSid),
        security.ConvertStringSidToSid("S-1-3-4"),  # OWNER RIGHTS in mkdir(0700)
        security.CreateWellKnownSid(security.WinBuiltinAdministratorsSid),
    )
    info = security.GetNamedSecurityInfo(
        str(data),
        security.SE_FILE_OBJECT,
        security.DACL_SECURITY_INFORMATION | security.OWNER_SECURITY_INFORMATION,
    )
    acl = info.GetSecurityDescriptorDacl()
    if acl is not None and info.GetSecurityDescriptorOwner() in trusted:
        for index in range(acl.GetAceCount()):
            ace = acl.GetAce(index)
            if ace[0][0] == security.ACCESS_DENIED_ACE_TYPE:
                continue
            if ace[0][0] != security.ACCESS_ALLOWED_ACE_TYPE or ace[-1] not in trusted:
                break
        else:
            return
    raise SystemExit(f"Use a private Loom Lite directory. Check who can access {data}.")


def _lock(data: Path, name: str = LOCK_FILE) -> int | None:
    """An open descriptor holding this directory's lock, or None while another
    `loom lite` holds it. Not inherited by the children (PEP 446)."""
    _check_private(data)
    fd = os.open(data / name, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        lock_exclusive(fd)
    except BlockingIOError:
        os.close(fd)
        return None
    except OSError:
        os.close(fd)
        raise
    return fd


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _server_port(extractor: _Extractor | None) -> int:
    """A free port for the server: not the extractor's, which is picked and not bound yet."""
    while (port := _free_port()) == (extractor.port if extractor else 0):
        pass
    return port


def _port_error(port: int) -> OSError | None:
    """Why a server cannot listen on loopback `port` now (another process holds it),
    or None when it can."""
    with socket.socket() as probe:
        # As the server binds: connections a server closed before it exited hold
        # nothing. On Windows SO_REUSEADDR can take over another listener's port.
        if not _WINDOWS:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
            probe.listen()
        except OSError as exc:
            return exc
    return None


def port_of(args: argparse.Namespace) -> int:
    """The port a start asks for: `--port`, else a free one (0) for an ephemeral start
    and `DEFAULT_PORT` for any other."""
    if args.port is not None:
        return int(args.port)
    return 0 if getattr(args, "ephemeral", False) else DEFAULT_PORT


def _local_alias(settings: Any) -> str | None:
    """The local model alias the server will embed with, or None for a hosted one."""
    from server.settings.catalog import DEFAULT_LOCAL_EMBEDDING_MODEL

    name = settings.embedding_model
    if name == "local" or name.startswith("local:"):
        return name.partition(":")[2].strip() or DEFAULT_LOCAL_EMBEDDING_MODEL
    return DEFAULT_LOCAL_EMBEDDING_MODEL if settings.embedding_provider == "local" else None


def _fetch_model(settings: Any, env: dict[str, str], service_stop: Path | None = None) -> bool:
    """Fetch the local model before the server starts, so the first write does not wait
    on it; False when the fetch failed. A model already on disk is not fetched again."""
    from server.embedding.local_models import PINNED

    alias = _local_alias(settings)
    if alias is None or alias not in PINNED:
        return True  # hosted, or an alias the server itself refuses with its own message
    where = Path(settings.local_embedding_model_dir).expanduser() / alias / PINNED[alias].revision
    if all((where / name).exists() for name in PINNED[alias].files):
        return True
    print(f"Fetching the local embedding model {alias} into {where} (once)…", flush=True)
    if service_stop is not None:
        # Reap the downloader before removing its own unfinished files. Keep
        # them on the model's volume so a verified file can land atomically.
        where.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(dir=where) as staging,
            _child(
                "server.embedding.local_models",
                [staging, "fetch", alias],
                env,
                stdout=subprocess.DEVNULL,
                stderr=sys.stderr,
            ) as proc,
        ):
            while proc.poll() is None:
                if service_stop.is_file():
                    _stop([proc])
                    raise KeyboardInterrupt
                time.sleep(_HEALTH_POLL_S)
            return proc.returncode == 0
    fetch = [sys.executable, "-m", "server.embedding.local_models", "fetch", alias]
    with subprocess.Popen(fetch, env=env, stdout=subprocess.DEVNULL) as proc:
        try:
            while proc.poll() is None:
                _check_signalled()  # an ephemeral start has its handlers in by now
                time.sleep(_HEALTH_POLL_S)
            _check_signalled()  # a signal that ended the download too ends the start
        except BaseException:
            # A stop request or a Ctrl-C ends the download with the start. A terminal's
            # Ctrl-C reached the download too: it gets a moment to remove its unfinished
            # file, and is killed even when a second Ctrl-C ends that wait.
            try:
                with contextlib.suppress(subprocess.TimeoutExpired):
                    proc.wait(_DOWNLOAD_EXIT_S)
            finally:
                proc.kill()
            raise
    return proc.returncode == 0


def _child(
    module: str, args: list[str], env: dict[str, str], **kwargs: Any
) -> subprocess.Popen[bytes]:
    """Isolate children from the terminal. Windows uses a pipe to request a clean stop."""
    command = [sys.executable, "-m"]
    if _WINDOWS:
        command.append("server.cli._lite_child")
        if Path(sys.executable).stem.lower() == "pythonw":
            # The login service has a log file but no inherited console handles.
            kwargs.setdefault("stdout", sys.stdout)
            kwargs.setdefault("stderr", sys.stderr)
        kwargs["stdin"] = subprocess.PIPE
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        env["PYTHONIOENCODING"] = "utf-8"
    else:
        # launchd reaps the job's process group if the supervisor dies before _stop.
        kwargs["start_new_session"] = not (
            sys.platform == "darwin" and os.environ.get("XPC_SERVICE_NAME") == LAUNCH_AGENT_LABEL
        )
    return subprocess.Popen([*command, module, *args], env=env, **kwargs)


class _Extractor:
    """The reference extractor on loopback, from an environment that holds its own
    settings and token alone: a parser it runs can read its environment
    (`loom_extractor.child.sandbox`). Its children may not read the data directory
    (`LOOM_EXTRACTOR_PRIVATE_DIR`)."""

    def __init__(self, log: Path, env_file: str | None = None) -> None:
        self.env_file = env_file
        self.port = _free_port()
        self.token = secrets.token_hex(32)
        self.url = f"http://127.0.0.1:{self.port}"
        self.log = log
        self.proc: subprocess.Popen[bytes] | None = None
        self.restarts = 0
        self.next_start = 0.0
        self.refused = False

    def start(self) -> None:
        from dotenv import dotenv_values

        # Its own settings from Lite's settings file, the shell's over them.
        read = dotenv_values(self.env_file) if self.env_file else {}
        env = {k: v for k, v in read.items() if k.startswith("LOOM_EXTRACTOR_") and v is not None}
        env |= {k: v for k, v in os.environ.items() if k.startswith("LOOM_EXTRACTOR_")}
        env |= {
            "PATH": os.defpath,
            "LOOM_EXTRACTOR_HOST": "127.0.0.1",
            "LOOM_EXTRACTOR_PORT": str(self.port),
            "LOOM_EXTRACTOR_TOKEN": self.token,
            "LOOM_EXTRACTOR_PRIVATE_DIR": str(self.log.parent),
        }
        if _WINDOWS:
            # Python locates packages installed with pip --user under APPDATA.
            env.update(
                {
                    k: os.environ[k]
                    for k in ("SYSTEMROOT", "APPDATA", "LOCALAPPDATA", "USERPROFILE", "TEMP", "TMP")
                    if k in os.environ
                }
            )
        with self.log.open("ab") as out:
            self.proc = _child(
                "loom_extractor",
                [],
                env,
                cwd=Path(sys.executable).anchor,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=out,
            )

    def keep_up(self) -> None:
        """Start it again once it has exited, waiting longer after each exit; one that
        refused to start (its privileges, the kernel, its settings) would refuse again,
        so it is said once and left stopped."""
        if self.proc is None or self.proc.poll() is None or self.refused:
            return
        if self.proc.returncode == _EXTRACTOR_REFUSED:
            self.refused = True
            print(
                f"! the extractor cannot run here, {self.log} says why: documents are stored "
                "but not extracted",
                flush=True,
            )
            return
        now = time.monotonic()
        if not self.next_start:
            self.restarts += 1
            self.next_start = now + min(_RESTART_MAX_S, 2.0**self.restarts)
            print(f"! the extractor exited ({self.proc.returncode}); see {self.log}", flush=True)
        elif now >= self.next_start:
            self.next_start = 0.0
            self.start()


def _stop(procs: list[subprocess.Popen[bytes] | None]) -> None:
    """Ask each child to stop (pipe EOF on Windows, SIGTERM elsewhere), then kill after
    `_STOP_S`, one deadline for all. A signal that comes meanwhile (a second Ctrl-C,
    a service manager's repeat) kills them at once, so no child is left running."""
    children = [p for p in procs if p is not None]

    def escalate(signum: int, frame: object) -> None:
        for p in children:
            if p.poll() is None:
                p.kill()

    for signum in _stop_signals():
        signal.signal(signum, escalate)
    live = [p for p in children if p.poll() is None]
    if live:
        _say("\nStopping Loom Lite…")
    for p in live:
        if _WINDOWS and p.stdin is not None:
            p.stdin.close()
        else:
            p.terminate()
    deadline = time.monotonic() + _STOP_S
    for p in live:
        try:
            p.wait(max(0.0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def _say(notice: str) -> None:
    """Print a notice on the way out. Standard output can be a pipe the caller closed,
    or that closed with the caller: a notice that cannot be written must not keep the
    stop from reaching the children."""
    try:
        print(notice, flush=True)
    except OSError:
        # Python flushes what is buffered once more as it exits: point that nowhere.
        with contextlib.suppress(OSError, ValueError), open(os.devnull, "w") as null:
            os.dup2(null.fileno(), sys.stdout.fileno())


# The stop signals that came; empty until one does. A handler only records
# its signal and raises nothing, so no call is cut short: the start of a child, which
# would then run with no supervisor, the stop of the children, the making and the
# removal of an ephemeral directory. The supervisor looks here where it waits, and stops
# as on a foreground Ctrl-C. A list, not an event: a handler can run inside another,
# where a lock is not free.
_STOPPING: list[int] = []


def _record_stop(signum: int, frame: object) -> None:
    _STOPPING.append(signum)


def _check_signalled() -> None:
    if _STOPPING:
        raise KeyboardInterrupt


def _stop_signals() -> list[int]:
    """Ctrl-C and the termination signals Lite acts on. A Ctrl-C or a hangup the process
    started out ignoring (a script's background job, `nohup`) stays ignored. SIGTERM is
    always acted on: it is the request to stop."""
    return [
        signum
        for signum in (signal.SIGINT, *_TERMINATION)
        if signum == signal.SIGTERM or signal.getsignal(signum) is not signal.SIG_IGN
    ]


def _take_stop_signals() -> None:
    for signum in _stop_signals():
        signal.signal(signum, _record_stop)


def _settings(args: argparse.Namespace) -> Any:
    """Lite's settings, or None once a refused one is reported."""
    from pydantic import ValidationError

    from server.settings import Settings

    data = _data(args)
    try:
        return Settings(_env_file=_env_file(data), storage="chdb", chdb_path=str(data))
    except ValidationError as e:
        print(f"✗ {e.errors()[0]['msg']}", file=sys.stderr)
        return None


def _data(args: argparse.Namespace) -> Path:
    """The data directory: `--path`, else LOOM_CHDB_PATH, else the default. Not read from
    a settings file, which lives in it."""
    from server.settings import Settings

    default = Settings.model_fields["chdb_path"].default
    return Path(args.path or os.environ.get("LOOM_CHDB_PATH") or default).expanduser().resolve()


def _env_file(data: Path) -> str | None:
    """The dotenv file Lite reads: LOOM_ENV_FILE when set, a `~` expanded as the settings
    expand it (empty reads none), else the data directory's own, wherever Lite is
    started."""
    return env_file_path() if "LOOM_ENV_FILE" in os.environ else str(data / SETTINGS_FILE)


def _running_file(data: Path) -> dict[str, Any] | None:
    try:
        known = json.loads((data / RUNNING_FILE).read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(known, dict) or not isinstance(known.get("server_pid"), int):
        return None
    return known


def _already_running(data: Path) -> str | None:
    """The URL of the Loom Lite serving `data`: the server `RUNNING_FILE` names,
    when the process answering at its URL is that server."""
    if (known := _running_file(data)) is None:
        return None
    url = str(known.get("url", ""))
    body = _running(url) if url else None
    return url if body is not None and _is_process(body, known["server_pid"]) else None


def _held_by_another_start(
    data: Path, service_stop: Path | None = None, stop_on_stdin_close: bool = False
) -> tuple[int | None, str | None]:
    """This directory's lock, or, while another `loom lite` holds it, the URL it
    serves once it does (None when it has not within `_OTHER_START_S`)."""
    if (fd := _lock(data)) is not None:
        return fd, None
    if known := _already_running(data):
        return None, known
    print(f"Loom Lite is starting on {data} in another process; waiting for it…", flush=True)
    deadline = time.monotonic() + _OTHER_START_S
    while time.monotonic() < deadline:
        if service_stop and service_stop.is_file():
            raise KeyboardInterrupt
        _check_stdin(stop_on_stdin_close)
        if known := _already_running(data):
            return None, known
        if (fd := _lock(data)) is not None:  # that start ended without serving
            return fd, None
        time.sleep(_HEALTH_POLL_S)
    return None, None


def _server_env(settings: Any, data: Path, *, ephemeral: bool = False) -> dict[str, str]:
    """What every child on `data` runs under. The instance label is added where the port
    is known (`_labelled`): a free port is picked as the server starts."""
    env = {**os.environ, "LOOM_STORAGE": "chdb", "LOOM_CHDB_PATH": str(data)}
    if _WINDOWS:
        # The server and the restore commands must read identical UTF-8 migration bytes.
        env.update(PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    env.setdefault("LOOM_ENV_FILE", str(data / SETTINGS_FILE))
    if settings.jwt_secret_is_dev_default():
        env["LOOM_JWT_SECRET"] = secret(data)
    if ephemeral and "adoption_telemetry_enabled" not in settings.model_fields_set:
        # Each new directory is a new installation to the adoption collector, and a
        # test run is none: no report unless the environment or its settings file asks.
        env["LOOM_ADOPTION_TELEMETRY_ENABLED"] = "false"
    return env


def _labelled(env: dict[str, str], port: int) -> dict[str, str]:
    return {"LOOM_INSTANCE_LABEL": f"lite:{port}", **env}


def restore_cleanup(args: argparse.Namespace) -> int:
    """`loom lite --restore-cleanup`: on a stopped Lite's data directory, apply this
    release's migrations, then `loom restore-cleanup` (with `--apply` when given), each a
    child under the settings and key the server would get. The cleanup runs on the
    schema it was written for, so a dry run migrates the copy too, as its next start
    would. Nothing is served."""
    settings = _settings(args)
    if settings is None:
        return 2
    data = Path(settings.chdb_path).expanduser().resolve()
    # Every Lite start leaves metadata/; a directory without it would get a new, empty
    # store that the cleanup finds nothing in.
    if not (data / "metadata").is_dir():
        print(f"✗ {data} is not a Loom Lite data directory", file=sys.stderr)
        return 2
    lock = _lock(data)
    try:
        if lock is None or _already_running(data):
            print(f"✗ another loom lite holds {data}: stop it first", file=sys.stderr)
            return 1
        if settings.jwt_secret_is_dev_default() and not (data / SECRET_FILE).exists():
            # A new key would open none of the credentials the cleanup revokes.
            print(
                f"✗ {data} has no {SECRET_FILE}: restore it with the directory, or set the "
                "LOOM_JWT_SECRET it was written with",
                file=sys.stderr,
            )
            return 2
        env = _labelled(_server_env(settings, data), port_of(args))
        cleanup = ["restore-cleanup", "--apply" if args.apply else "--dry-run"]
        for step in (["migrate"], cleanup):
            done = subprocess.run([sys.executable, "-m", "server.cli", *step], env=env, check=False)
            if done.returncode:
                return done.returncode
        return 0
    finally:
        if lock is not None:
            os.close(lock)


def _bundled_extractor(settings: Any, data: Path, env: dict[str, str]) -> _Extractor | None:
    """The reference extractor, named in the server's `env` with its token, unless the
    settings name a document extractor of their own or none is installed. A
    transcriber's route alone keeps it: audio and video never go to it."""
    routes = settings.document_extractor_routes()
    if settings.document_extractor_url or any(map(serves_documents, routes)):
        return None
    if find_spec("loom_extractor") is None:
        print("! no extractor is installed: documents are stored but not extracted", flush=True)
        return None
    extractor = _Extractor(data / "extractor.log", _env_file(data))
    env["LOOM_DOCUMENT_EXTRACTOR_URL"] = extractor.url
    # Its token by its URL: the shared token stays the operator's, which a transcriber's
    # route reads, and this start's token goes to no other service.
    tokens = settings.document_extractor_token_map() | {extractor.url: extractor.token}
    env["LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON"] = json.dumps(tokens)
    return extractor


def _prepare_data(data: Path) -> None:
    data.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not _WINDOWS:
        os.chmod(data, 0o700)  # an existing directory too: it holds the data and its key


def _on_terminal() -> bool:
    """Whether a person at a terminal can answer: stdin and stdout are each a terminal,
    and on POSIX this process is in its foreground group, since a read from a background
    job (`clickhouse-loom-lite &`) stops it until `fg`. pythonw, which the Windows login
    service runs, starts with neither stream."""
    if not all(stream is not None and stream.isatty() for stream in (sys.stdin, sys.stdout)):
        return False
    if _WINDOWS:
        return True
    try:
        return os.tcgetpgrp(sys.stdin.fileno()) == os.getpgrp()
    except OSError:  # no controlling terminal: nobody to answer
        return False


def _llm_chosen(settings: Any) -> bool:
    """Whether Lite's settings choose an LLM that the server Lite starts chooses as well: a
    provider or a model, or a provider's key in the environment. A key only in Lite's
    settings file is `_key_only_in_file`'s."""

    if settings.llm_provider_source() != "nothing set":
        return True
    # With nothing else set, an empty LOOM_LLM_MODEL loads as the fake provider's model,
    # so any other model is one the settings name.
    return bool(settings.llm_model != DEFAULT_MODEL_BY_PROVIDER["fake"])


def _key_only_in_file(settings: Any, env_file: str | None) -> tuple[str, str] | None:
    """The provider and key that `env_file`, Lite's settings file, sets while nothing else
    chooses an LLM: the first key there in the order the server infers a provider from
    keys, else None. The server Lite starts does not choose its provider from such a key,
    as the note from `_llm_kept` says."""
    from dotenv import dotenv_values

    if settings.llm_provider_source() != "nothing set":
        return None
    read = dotenv_values(env_file) if env_file and os.path.isfile(env_file) else {}
    return next(((p, key) for p, key in KEY_ENV_BY_PROVIDER.items() if read.get(key)), None)


def _local_chosen(settings: Any) -> bool:
    """Whether Lite's settings run the local provider with the preset's lines, edits made
    since included: every preset key set, whatever its value, in Lite's environment, the
    dotenv file it reads or the YAML file LOOM_SETTINGS_FILE names, as the settings' load
    recorded them. A bare LOOM_LLM_PROVIDER=local, in any of them, runs without the
    preset's other lines."""
    if settings.llm_provider != "local":
        return False
    supplied = frozenset().union(
        *(settings.loaded_from(source) for source in ("env", "env_file", "settings_file"))
    )
    # A key present, whatever its value: the user's edits to the lines count as theirs.
    # The provider those keys set is the one the settings resolved to `local` above.
    return all(
        key.removeprefix("LOOM_").lower() in supplied for key in local_llm_preset.lite_preset()
    )


def _environ(key: str) -> tuple[str, str] | None:
    """`key`'s spelling and value in Lite's environment, found as the server's settings
    find it: in any letter case, the last spelling winning. None when unset."""
    # The server Lite starts finds them so too: it loads its settings before it copies
    # loom.env into its environment.
    found = None
    for name, value in os.environ.items():
        if name.upper() == key:
            found = (name, value)
    return found


def _reads_as_preset(key: str, value: str) -> bool:
    """Whether the server's settings read `value`, set for the preset key `key` over the
    preset's other lines, as the preset's own value. LOOM_LLM_PROVIDER and LOOM_LLM_MODEL
    count as the server resolves the pair: an empty provider is another LLM, while an
    empty model or `Local` is the preset's own. Any other key is validated as its settings
    field is, so `False` or `0` reads as false and `1800.0` as 1800."""
    from server.settings import Settings
    from server.settings._live import coerce

    values = local_llm_preset.lite_preset()

    def runs(pair: dict[str, str]) -> tuple[str, str]:
        resolved = resolve_llm_provider(pair["LOOM_LLM_PROVIDER"], pair["LOOM_LLM_MODEL"])
        return resolved.provider, resolved.model

    if key in ("LOOM_LLM_PROVIDER", "LOOM_LLM_MODEL"):
        return runs({**values, key: value}) == runs(values)
    name = key.removeprefix("LOOM_").lower()
    # Lite's start has loaded its settings from this environment, so `value` parses.
    return bool(coerce(Settings, name, value) == coerce(Settings, name, values[key]))


def _llm_shadowing() -> list[str]:
    """The spellings of LOOM_LLM_PROVIDER and LOOM_LLM_MODEL that Lite's environment, which
    wins over every settings file, sets, when over the preset's lines the server resolves
    them to a provider other than the preset's `local`: the preset would not choose the
    server's provider. Empty otherwise; a model the local provider runs in place of the
    preset's is named by the write's warning (`_reads_as_preset`)."""

    found = [hit for key in ("LOOM_LLM_PROVIDER", "LOOM_LLM_MODEL") if (hit := _environ(key))]
    pair = {**local_llm_preset.lite_preset(), **{name.upper(): value for name, value in found}}
    if resolve_llm_provider(pair["LOOM_LLM_PROVIDER"], pair["LOOM_LLM_MODEL"]).provider == "local":
        return []
    return [name for name, _ in found]


def _shadowed(names: list[str]) -> tuple[str, str]:
    """Why the preset would not choose the server's LLM, said of `names` (`_llm_shadowing`),
    and the pronoun of what to unset."""
    one = len(names) == 1
    why = (
        f"{' and '.join(names)} in Lite's environment {'wins' if one else 'win'} over every "
        "settings file, so the local-LLM preset would not choose the LLM"
    )
    return why, "it" if one else "them"


def _llm_kept(
    settings: Any, named: str | None, data: Path, elsewhere: bool, ephemeral: bool
) -> list[str] | None:
    """The sentences saying why LOOM_LOCAL_MODELS=ollama and the question leave Lite's LLM
    as it is, each with its fix; None while they may write it. A directory Lite has
    served (every start leaves metadata/) can hold an LLM saved in Models & keys, which
    its store keeps and a start does not read. With `elsewhere`, Lite's settings come
    from `named`, a file it does not write, or from no file: the option refuses there, so
    the LOOM_ENV_FILE sentence (`_writes_only`), said last, replaces its fix."""
    option = "the `--local-llm ollama` option writes the local-LLM preset"
    if names := _llm_shadowing():
        why, them = _shadowed(names)  # the option refuses until it is unset
        then = "" if elsewhere else ", then start with the `--local-llm ollama` option"
        said = [f"{why} (unset {them}{then})"]
    elif found := _key_only_in_file(settings, named):
        provider, key = found
        file = (named if elsewhere else None) or SETTINGS_FILE
        fix = f"export {key}, or set LOOM_LLM_PROVIDER={provider} in {file}"
        # A served directory's store can hold an LLM saved in Models & keys, which the
        # server runs over the fake one.
        saved = " unless an LLM is saved in Models & keys" if (data / "metadata").is_dir() else ""
        said = [
            f"{key} in {file} counts as choosing its provider, but the server Lite starts "
            "chooses its provider before it copies that file's keys into its environment, so "
            f"it runs the fake LLM{saved} ({fix}{'' if elsewhere else f'; {option} over it'})"
        ]
    elif elsewhere and (_llm_chosen(settings) or (data / "metadata").is_dir()):
        said = []  # their fix is the option, which refuses there
    elif _llm_chosen(settings):
        # The YAML file is named where it sets the provider or the model, which the
        # environment and loom.env may leave to it.
        where = f"the environment or {SETTINGS_FILE}"
        if {"llm_provider", "llm_model"} & settings.loaded_from("settings_file"):
            where = f"the environment, {SETTINGS_FILE} or the file LOOM_SETTINGS_FILE names"
        said = [f"{where} chooses an LLM ({option} over it)"]
    elif (data / "metadata").is_dir():
        said = [
            "Lite has served this directory, which can hold an LLM saved in Models & keys "
            f"({option})"
        ]
    else:
        return None
    if elsewhere:
        said.append(_writes_only(named, data / SETTINGS_FILE, ephemeral))
    return said


def _writes_only(named: str | None, target: Path, ephemeral: bool) -> str:
    """Why Lite writes no preset while its settings come from `named`, a file other than
    `target`, the directory's own, or from no file."""
    where = f"LOOM_ENV_FILE names {named}" if named else "LOOM_ENV_FILE is empty"
    # Not an ephemeral directory's path, which is gone once the start exits.
    own = f"its temporary directory's {SETTINGS_FILE}" if ephemeral else str(target)
    return f"{where}, and Lite writes the local-LLM preset only into {own}"


def _offered_local_llm(args: argparse.Namespace, data: Path, target: Path) -> bool:
    """Whether the person takes the local-LLM preset, asked only on a terminal while
    Ollama answers. Enter or an answer starting with y takes it, the blanks around it
    dropped as install.sh's `read` drops them; end of input declines. Never asked of an
    ephemeral start, whose answer would go with its directory and be asked again at the
    next, or of one that stops on stdin close, whose standard input is its caller's, nor
    where Lite's settings would refuse the preset (`_preset_refused`): a yes would end the
    start, and the next would ask again."""
    if getattr(args, "ephemeral", False) or getattr(args, "stop_on_stdin_close", False):
        return False
    if not _on_terminal() or not local_llm_preset.ollama_answers():
        return False
    if _preset_refused(data, target):
        return False
    try:
        answer = input(local_llm_preset.OFFER.format(model=local_llm_preset.model()))
    except EOFError:
        print()
        return False
    return answer.strip()[:1] in ("", "y", "Y")


def _preset_refused(data: Path, target: Path) -> bool:
    """Whether Lite's settings would refuse `target` with the preset's lines set, as
    `_write_local_llm` would write it (`_refused_with`). A file that cannot be read is left
    to that write to report."""
    try:
        _, text, _ = _preset_edit(data, target.resolve(), rewritten=False)
    except (OSError, ValueError):
        return False
    return _refused_with(text, data) is not None


def _preset_edit(data: Path, path: Path, *, rewritten: bool) -> tuple[str, str, list[str]]:
    """The text of the settings file at `path` ('' while it is missing), that text with
    the preset's lines set, and the keys whose lines the preset replaces. The data
    directory must be private, and with `rewritten`, as the file is to be replaced, the
    directory it is written in too: one that is not ends the start (SystemExit).
    Otherwise raises what a read that fails raises."""
    # The file can hold keys. The settings check copies its text into the data directory,
    # and on Windows a rewrite takes the access list of the directory it is written in,
    # which a symlink can put outside the data directory: each is checked before the read.
    for directory in dict.fromkeys((data, path.parent) if rewritten else (data,)):
        _check_private(directory)
    try:
        with path.open(encoding="utf-8", newline="") as f:
            old = f.read()
    except FileNotFoundError:
        old = ""
    text, changed = local_llm_preset.updated(old, local_llm_preset.lite_preset())
    return old, text, changed


def _refused_with(text: str, data: Path) -> str | None:
    """Why Lite's settings refuse to load with `text` as its settings file, from a temp
    file in `data`; None when they load."""
    from pydantic import ValidationError

    from server.settings import Settings

    fd, check = tempfile.mkstemp(prefix=f".{SETTINGS_FILE}.", suffix=".check", dir=data)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            f.write(text)
        Settings(_env_file=check, storage="chdb", chdb_path=str(data))
    except ValidationError as e:
        return str(e.errors()[0]["msg"])
    finally:
        Path(check).unlink(missing_ok=True)
    return None


def _write_local_llm(data: Path, target: Path) -> bool | None:
    """Set the preset's lines in `target` and keep every other line as it is, a symlink
    followed rather than replaced. Whether the file changed; None once a failure is
    said."""

    path = target.resolve()
    values = local_llm_preset.lite_preset()
    # Read again after a question's answer, which can wait while the file changes.
    try:
        old, text, changed = _preset_edit(data, path, rewritten=True)
    except (OSError, ValueError) as e:
        print(f"✗ cannot read {path}: {e}", file=sys.stderr)
        return None
    for key in values:
        if (binding := _environ(key)) and not _reads_as_preset(key, binding[1]):
            print(f"! {binding[0]} in Lite's environment wins over {SETTINGS_FILE}")
    if text == old:
        return False
    # Checked before the write: a file Lite's settings refuse would stop every later
    # start, `--local-llm off` included, before the option is read.
    if (why := _refused_with(text, data)) is not None:
        print(f"✗ the local-LLM preset is not written to {path}: {why}", file=sys.stderr)
        return None
    try:
        write_private(path, text, newline="")
    except OSError as e:
        print(f"✗ cannot write {path}: {e}", file=sys.stderr)
        return None
    # The model the server runs: the environment's, which wins over loom.env and which
    # the preset's local provider runs (`_llm_shadowing`), else the preset's.
    env_model = _environ("LOOM_LLM_MODEL")
    model = (
        resolve_llm_provider("local", env_model[1]).model if env_model else values["LOOM_LLM_MODEL"]
    )
    print(local_llm_preset.CHOSEN.format(model=model))
    # Key names alone: an old base URL can carry a credential.
    print(f"  Written to {path}" + (f", replacing {', '.join(changed)}" if changed else ""))
    print(local_llm_preset.JOBS_OFF)
    if (data / "metadata").is_dir():
        print(local_llm_preset.SAVED_WINS.format(file=SETTINGS_FILE))
    # The model server the server calls unless an override or a saved setup holds another
    # (`SAVED_WINS`): the environment's, which wins over loom.env, else the preset's.
    env_base_url = _environ("LOOM_LOCAL_LLM_BASE_URL")
    base_url = env_base_url[1] if env_base_url else values["LOOM_LOCAL_LLM_BASE_URL"]
    if model not in (local_llm_preset.served_models(base_url) or ()):
        print(local_llm_preset.PULL.format(model=model))
    print(local_llm_preset.CONTEXT)
    return True


def _local_llm(args: argparse.Namespace, settings: Any, data: Path) -> bool | None:
    """Write the local-LLM preset into the directory's settings file: on `--local-llm
    ollama`, over any LLM the file or a provider key chooses, refused while Lite's
    environment chooses another provider; on LOOM_LOCAL_MODELS=ollama (which
    `loom.lite.start(local_llm=...)` sets at each start it makes) or the person's yes, only
    on the first start of a new directory with no LLM chosen, so a repeated start keeps the
    file's edits and the model it names. `off` never asks. Whether the file changed; None
    once a refusal is said."""
    flag = args.local_llm
    choice = flag or os.environ.get("LOOM_LOCAL_MODELS") or ""
    if choice not in ("", *local_llm_preset.CHOICES):
        print(f"✗ LOOM_LOCAL_MODELS takes ollama or off: {choice}", file=sys.stderr)
        return None
    if choice == "off":
        return False
    # Before LOOM_ENV_FILE's refusal: the environment wins over every settings file, so
    # the fix that refusal gives, the preset's lines in another file, would lose to it too.
    if flag and (names := _llm_shadowing()):
        why, them = _shadowed(names)
        print(f"✗ {why}: unset {them}, then start again", file=sys.stderr)
        return None
    target = data / SETTINGS_FILE
    named = _env_file(data)
    # Whether Lite's settings come from another file, or from no file.
    elsewhere = named is None or Path(named).resolve() != target.resolve()
    ephemeral = getattr(args, "ephemeral", False)
    if not flag and (said := _llm_kept(settings, named, data, elsewhere, ephemeral)) is not None:
        # Quiet once the environment and the settings file hold every preset line, as
        # after the preset's write: a bare local provider runs without the others.
        if choice and not _local_chosen(settings):
            print(f"! LOOM_LOCAL_MODELS=ollama writes nothing: {'; '.join(said)}")
        return False
    if elsewhere:
        if not choice:
            return False  # its settings come from a file this command does not edit
        there = "in the file it names" if named else "in Lite's environment"
        # The option refuses here whatever that place holds; a start without it reads them.
        if flag:
            there += " and start without the `--local-llm` option"
        lines = local_llm_preset.lite_preset().items()
        print(
            f"✗ {_writes_only(named, target, ephemeral)}: unset LOOM_ENV_FILE, or set these "
            f"lines {there}:\n" + "\n".join(f"  {k}={v}" for k, v in lines),
            file=sys.stderr,
        )
        return None
    if not choice and not _offered_local_llm(args, data, target):
        return False
    return _write_local_llm(data, target)


def _restart_hint(changed: bool) -> None:
    """A Lite that already holds the directory read its settings file when it started.
    The hint names the subcommand alone: Lite starts as `loom lite`, `clickhouse-loom-lite`
    or `npx @clickhouse/loom-lite`, which runs a `clickhouse-loom-lite` off PATH, so no
    command name this process sees is sure to run."""
    if changed:
        print(
            f"{SETTINGS_FILE} changed: restart that Lite to read it (the `service restart` "
            "subcommand restarts the user service)"
        )


def _configure_output() -> None:
    if _WINDOWS:
        # Piped output from an SDK launch can have a legacy Windows encoding.
        for stream in (sys.stdout, sys.stderr):
            if hasattr(stream, "reconfigure"):
                stream.reconfigure(encoding="utf-8", errors="backslashreplace")


def run(args: argparse.Namespace) -> int:
    _configure_output()
    try:
        if getattr(args, "ephemeral", False):
            return _start_ephemeral(args)
        return _start(args)
    finally:
        _STOPPING.clear()


def _start_ephemeral(args: argparse.Namespace) -> int:
    """`_start` on a new directory, which goes when the start ends."""
    previous = {s: signal.getsignal(s) for s in (signal.SIGINT, *_TERMINATION)}
    scratch: tempfile.TemporaryDirectory[str] | None = None
    try:
        # Taken before the directory is made: a stop signal during the model fetch or
        # the wait for the server stops the start too, and none cuts the making or the
        # removal of the directory short.
        _take_stop_signals()
        scratch = tempfile.TemporaryDirectory(prefix="loom-lite-")  # 0700
        return _start(argparse.Namespace(**{**vars(args), "path": scratch.name}))
    except KeyboardInterrupt:
        return 130
    finally:
        if scratch is not None:
            _remove(scratch)
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def _remove(scratch: tempfile.TemporaryDirectory[str]) -> None:
    try:
        # Read-only entries go too: a clone's pack files, which Windows does not
        # unlink as they are, and the directories of a Go module cache.
        scratch.cleanup()
    except OSError as e:
        print(f"! could not remove {scratch.name}: {e}", file=sys.stderr)


def _start(args: argparse.Namespace) -> int:
    settings = _settings(args)
    if settings is None:
        return 2
    port = port_of(args)
    data = Path(settings.chdb_path).expanduser().resolve()
    _prepare_data(data)
    service_stop = getattr(args, "service_stop", None)
    stop_on_stdin_close = getattr(args, "stop_on_stdin_close", False)
    try:
        # Before the lock, so a Lite that holds the directory gets the preset too.
        changed = _local_llm(args, settings, data)
        if changed is None:
            return 2
        if changed and (settings := _settings(args)) is None:
            return 2
        lock, known = _held_by_another_start(data, service_stop, stop_on_stdin_close)
    except KeyboardInterrupt:  # Ctrl-C at the question, or while another start held it
        return 130
    if lock is None:
        if known:
            print(f"Loom Lite on {data} is already running at {known}")
            _restart_hint(changed)
            return 0
        print(f"✗ another loom lite holds {data} and does not serve it", file=sys.stderr)
        _restart_hint(changed)
        return 1
    previous = {s: signal.getsignal(s) for s in (signal.SIGINT, *_TERMINATION)}
    try:
        # Its supervisor is gone, but the server it started may still serve.
        if known := _already_running(data):
            print(f"Loom Lite on {data} is already running at {known}")
            _restart_hint(changed)
            return 0
        if port and _running(f"http://127.0.0.1:{port}") is not None:
            print(
                f"✗ port {port} is held by another Loom, not Loom Lite on {data}: pass --port",
                file=sys.stderr,
            )
            return 1
        if _WINDOWS:
            (data / "lite.stop").unlink(missing_ok=True)
        ready = _ready_file(args)
        env = _server_env(settings, data, ephemeral=getattr(args, "ephemeral", False))
        _check_stop(data, service_stop, stop_on_stdin_close)
        if not _fetch_model(settings, env, service_stop):
            print(
                "✗ could not fetch the local embedding model; see the error above", file=sys.stderr
            )
            return 1
        extractor = _bundled_extractor(settings, data, env)
        _check_stop(data, service_stop, stop_on_stdin_close)
        _take_stop_signals()
        try:
            return _supervise(args, settings, data, env, extractor, port, ready)
        except KeyboardInterrupt:
            return 0
    except KeyboardInterrupt:  # Ctrl-C before a child started (the model fetch, say)
        return 130
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
        os.close(lock)


def _ready_file(args: argparse.Namespace) -> Path | None:
    """`--ready-file`, once the start holds its directory: the file an earlier start
    left is removed, so from here on the file names this start or none. A file that
    cannot be replaced, or a directory that takes no file, stops the start here
    rather than once the server is up."""
    named = getattr(args, "ready_file", None)
    if not named:
        return None
    # Not resolved: a link at FILE is replaced, and what it points to is left alone.
    ready = Path(named).expanduser().absolute()
    try:
        ready.unlink(missing_ok=True)
        ready.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=ready.parent):
            pass
    except OSError as e:
        raise SystemExit(f"✗ --ready-file {ready}: {e}") from None
    return ready


def _forget(ready: Path | None) -> None:
    """Remove the ready file while it names this start: another start given the same
    file has replaced it with its own."""
    if ready is None:
        return
    try:
        if json.loads(ready.read_text()).get("pid") == os.getpid():
            ready.unlink()
    except (OSError, ValueError, AttributeError):
        pass  # gone, or another's


def _server_pid(server: subprocess.Popen[bytes], data: Path) -> int:
    # A Windows virtual environment may put a launcher between Popen and Python.
    if _WINDOWS:
        try:
            return int((data / "lite.pid").read_text())
        except (OSError, ValueError):
            return -1
    return server.pid


def _check_stop(
    data: Path, service_stop: Path | None = None, stop_on_stdin_close: bool = False
) -> None:
    _check_signalled()
    if _WINDOWS and ((data / "lite.stop").is_file() or (service_stop and service_stop.is_file())):
        raise KeyboardInterrupt  # Same shutdown path as a foreground Ctrl-C.
    _check_stdin(stop_on_stdin_close)


def _check_stdin(stop_on_stdin_close: bool) -> None:
    """`--stop-on-stdin-close`: standard input at its end stops Lite as a foreground
    Ctrl-C does. It is looked at where a start waits, never while it stops, so a pipe
    closed after another stop request does not cut the drain short."""
    if stop_on_stdin_close and _stdin_closed():
        _say("Standard input closed (--stop-on-stdin-close).")
        raise KeyboardInterrupt


def _stdin_closed() -> bool:
    """Whether standard input is at its end: the caller that held a pipe to it closed
    the pipe or exited. A null device or a closed descriptor is at its end from the
    first look. A terminal is at its end on Ctrl-D, and on Windows, where a console is
    no pipe, from the first look."""
    if sys.platform == "win32":
        import win32api
        import win32file
        import win32pipe

        try:
            pipe = win32api.GetStdHandle(-10)  # STD_INPUT_HANDLE
            # Peeked first: a read that waits can stall a child that inherits the handle.
            written = win32pipe.PeekNamedPipe(pipe, 0)[1]
            if written:
                win32file.ReadFile(pipe, written)  # dropped, so the end shows behind it
        except win32api.error:
            return True
        return False
    import select

    try:
        # What a caller writes is read and dropped; an empty read is the end. One look
        # reads up to 1 MiB, 16 times a pipe's usual size, so the end shows behind it.
        for _ in range(16):
            if not select.select([0], [], [], 0)[0]:
                return False
            if not os.read(0, 65536):
                return True
        return False
    except OSError:
        return True


def _wait_until_serving(
    server: subprocess.Popen[bytes],
    url: str,
    data: Path,
    service_stop: Path | None = None,
    stop_on_stdin_close: bool = False,
) -> dict[str, Any] | None:
    """The health body of `server` once it serves at `url`, or None when it exits
    first. Every `_PROGRESS_S` it says which required checks still fail."""
    started = said = time.monotonic()
    failing: list[str] = []
    while server.poll() is None:
        _check_stop(data, service_stop, stop_on_stdin_close)
        body = _running(url)
        if body is not None and _is_process(body, _server_pid(server, data)):
            ready, failing = _readiness(url)
            if ready:
                return _running(url) or body
        if (now := time.monotonic()) >= said + _PROGRESS_S:
            state = f"waiting on {', '.join(failing)}" if failing else "starting"
            print(f"  … {state} ({now - started:.0f} s)", flush=True)
            said = now
        time.sleep(_HEALTH_POLL_S)
    return None


def _supervise(
    args: argparse.Namespace,
    settings: Any,
    data: Path,
    env: dict[str, str],
    extractor: _Extractor | None,
    named: int,
    ready: Path | None,
) -> int:
    """Run the children until the server exits, then stop them; the running file, and
    `ready` (the `--ready-file` copy of it, which also names the directory), name the
    server while it serves. `named` is the port to serve; 0 takes a free one, picked
    here, after the extractor's."""
    running = data / RUNNING_FILE
    # A fresh process: the settings this one loaded name no chDB.
    serve = ["serve", "--host", "127.0.0.1", "--port"]
    server: subprocess.Popen[bytes] | None = None
    wrote = False
    try:
        if extractor is not None:
            extractor.start()
        service_stop = getattr(args, "service_stop", None)
        stop_on_stdin_close = getattr(args, "stop_on_stdin_close", False)
        if _WINDOWS and service_stop is not None:
            serve[:0] = ["--service-dir", str(service_stop.parent)]
        picks = _PORT_PICKS
        while True:
            port = named or _server_port(extractor)
            url = f"http://127.0.0.1:{port}"
            if _WINDOWS:
                (data / "lite.pid").unlink(missing_ok=True)
            server = _child("server.cli", [*serve, str(port)], _labelled(env, port))
            body = _wait_until_serving(server, url, data, service_stop, stop_on_stdin_close)
            # The server binds its port at the end of its boot, after the schema is
            # applied: a picked port can go to another process first. Only the server
            # starts again; the extractor has a port of its own.
            if body is not None or named or _port_error(port) is None:
                break
            print(f"! port {port} went to another process as the server started", flush=True)
            if not (picks := picks - 1):
                break
        if body is None:
            return server.returncode or 1
        # A stop request that came with the server's last answers: no banner follows it.
        _check_stop(data, service_stop, stop_on_stdin_close)
        known = {
            "pid": os.getpid(),
            "server_pid": _server_pid(server, data),
            "port": port,
            "url": url,
        }
        write_private(running, json.dumps(known))
        wrote = True
        if ready is not None:
            write_private(ready, json.dumps({**known, "path": str(data)}))
        _banner(settings, url, body, ephemeral=getattr(args, "ephemeral", False))
        if args.open:
            import webbrowser

            # On a thread of its own: a browser that runs in the terminal returns when
            # it is closed, and the supervisor looks for a stop request meanwhile.
            threading.Thread(target=webbrowser.open, args=(f"{url}/",), daemon=True).start()
        return _until_exit(server, extractor, data, service_stop, stop_on_stdin_close)
    finally:
        try:
            _stop([server, extractor.proc if extractor else None])
        finally:
            if wrote:
                running.unlink(missing_ok=True)
                _forget(ready)
            if _WINDOWS:
                (data / "lite.pid").unlink(missing_ok=True)
                (data / "lite.stop").unlink(missing_ok=True)


def _until_exit(
    server: subprocess.Popen[bytes],
    extractor: _Extractor | None,
    data: Path,
    service_stop: Path | None,
    stop_on_stdin_close: bool,
) -> int:
    """The exit code of `server`, once it exits; the extractor is kept up until then."""
    while server.poll() is None:
        _check_stop(data, service_stop, stop_on_stdin_close)
        if extractor is not None:
            extractor.keep_up()
        # Kept short: a sleep goes on after a stop signal, whose handler raises nothing.
        time.sleep(_HEALTH_POLL_S)
    return server.returncode


def _banner(settings: Any, url: str, health: dict[str, Any], *, ephemeral: bool = False) -> None:
    build_commit = str(health.get("build_commit") or "unknown")
    if not settings.auth_actually_required():
        print_connect(
            base_url=url,
            mode="single-user",
            org=settings.self_signup_org,
            namespace=settings.default_namespace,
            token="",
            build_commit=build_commit,
        )
    else:
        print(f"\n✓ Loom is up at {url} (build {build_commit}); sign in or sign up at {url}/")
    for problem in health.get("problems") or []:
        if isinstance(problem, dict) and problem.get("severity") == "error":
            print(f"\n! {problem.get('message')}: {problem.get('fix')}")
    # With sign-in on, this start holds no token to ask the server what its model-server
    # lines need, so none prints (`_local_models` says why).
    if not settings.auth_actually_required():
        for line in _local_models(_held_assistant(settings, url), health, url):
            print(line)
    data = Path(settings.chdb_path)
    named = _env_file(data)
    # A directory made for this start holds a settings file only once the local-LLM
    # preset wrote one there.
    if ephemeral and named == str(data / SETTINGS_FILE) and not Path(named).is_file():
        named = None
    print(f"\n  Settings:   {named or 'no settings file'} (read at start)")
    if ephemeral:
        print(f"  Data:       {data} (removed when Loom Lite stops)")
    print("\n  Press Ctrl-C to stop.", flush=True)


def _held_assistant(settings: Any, url: str) -> Any | None:
    """`settings` with Ask AI's live settings as the server at `url` holds them; None when
    the server does not say (a model change in progress answers 503). The server lists a
    URL with its credential as `***` (`settings_display.shown`), so a held value equal to
    this start's as the server lists it is taken as this start's own, credential included;
    a masked one that differs hides a credential this start does not know, and
    `_local_models` leaves it out."""
    import urllib.request

    from server.core import settings_display

    held: dict[str, Any] = {}
    for prefix in ("assistant_", "local_llm_"):
        request = urllib.request.Request(
            f"{url}/v1/admin/settings.list",
            data=json.dumps({"prefix": prefix}).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                rows = json.loads(response.read()).get("settings", [])
        except (OSError, ValueError, AttributeError):
            return None
        held |= {
            r["name"]: r["value"]
            for r in rows
            if isinstance(r, dict)
            and r.get("live")
            and r.get("name") in type(settings).model_fields
            and r.get("value") != settings_display.shown(r["name"], getattr(settings, r["name"]))
        }
    return settings.model_copy(update=held)


def _local_models(live: Any | None, health: dict[str, Any], url: str) -> list[str]:
    """The banner's lines on the models a local model server runs: Ask AI's, on the live
    settings' base URL, and the model jobs', from the server's health, on the root the
    server at `url` says they call (`_jobs_root`). Admin → Settings changes Ask AI's
    settings and a setup saved in Models & keys the jobs' model and root, and both outlive
    a restart in the server but not in this start's settings, so a line the server does not
    answer for (`live` None, for Ask AI's) is left out rather than name a server or model
    no longer used."""
    from server.core import settings_display

    runs: list[tuple[str, str, str]] = []
    if live is not None and live.assistant_enabled and live.assistant_provider == "local":
        runs.append(("Ask AI runs", live.assistant_model, live.local_llm_base_url))
    jobs = str(health.get("llm_model") or "") if health.get("llm_provider") == "local" else ""
    if jobs and (root := _jobs_root(live, url)):
        runs.append(("The model jobs run", jobs, root))
    # A root still masked hides a credential this start does not know (`_held_assistant`):
    # probed with the mask, it would be refused, and the line would say no server answers.
    runs = [run for run in runs if not settings_display.holds_masked_url(run[2])]
    lines = [""] if runs else []
    listed: dict[str, set[str] | None] = {}
    for what, model, base_url in runs:
        root = base_url.rstrip("/")
        if root not in listed:  # one probe per model server
            listed[root] = local_llm_preset.served_models(root)
        # Printed without its `user:password@`: a base URL can carry a credential.
        lines.append(_served(what, model, server_shown(root), listed[root]))
    return lines


def _jobs_root(live: Any | None, url: str) -> str | None:
    """The API root the model jobs call, as `settings.local_llm_root()` picks it: the root the
    server at `url` reports, for a local server saved in Models & keys or the environment's.
    The live settings' base URL is taken only for an environment root the report leaves out
    because it carries a credential; `_held_assistant` gives that credential where it is
    this start's. None when the server does not say, or when that environment root is
    needed and the server did not list its live settings."""
    import urllib.request

    try:
        with urllib.request.urlopen(f"{url}/v1/admin/models", timeout=5) as response:
            status = json.loads(response.read())
        provider, source = status.get("llm_provider"), status.get("llm_source")
        reported = str(status.get("llm_base_url") or "")
    except (OSError, ValueError, AttributeError):
        return None
    if provider != "local":
        return None
    if reported:
        return reported
    return str(live.local_llm_base_url) if source == "environment" and live is not None else None


def _served(subject: str, model: str, root: str, listed: set[str] | None) -> str:
    """Whether the model server at `root`, which lists `listed` (None when none answers),
    serves `model`: the line that says so, or the fix. `subject` is what runs the model,
    its verb included (`Ask AI runs`)."""
    if listed is None:
        return (
            f"! {subject} {model} on a local model server, and none answers at {root}: "
            f"install Ollama (https://ollama.com), then run: ollama pull {model}"
        )
    if model not in listed:
        return f"! {subject} {model}, which {root} does not serve: ollama pull {model}"
    return f"  {subject} {model} at {root}"
