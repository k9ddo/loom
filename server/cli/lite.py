"""`loom lite`: Loom Lite, the server on embedded chDB for one user on this machine
(docs/architecture/loom-lite.md).

This process supervises two children: the server (`loom serve` on loopback with
`LOOM_STORAGE=chdb`) and, unless the settings name an extractor, the reference
extractor (`python -m loom_extractor`) on a free loopback port with a token made for
this start, restarted if it exits. It holds `LOCK_FILE` for its life, so one start at
a time runs on a data directory. Before the server starts, the data directory gets
its secret (`SECRET_FILE`) and the local embedding model is fetched once. While the
server serves, `RUNNING_FILE` names it, so a second `loom lite` or `loom.lite.start()`
on the same directory finds it. `--ready-file` names a second copy of it, for a start
whose directory the caller does not know: `--ephemeral` serves a new temporary
directory, on a free port unless one is named, and removes it on the way out.
`--stop-on-stdin-close` ties a start to the caller that holds a pipe to it.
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

from server.cli._paths import write_private
from server.cli.up import _http_get_json, print_connect
from server.core.document_formats import serves_documents
from server.core.file_lock import lock_exclusive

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
        read = dotenv_values(Path(self.env_file).expanduser()) if self.env_file else {}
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
    """The dotenv file Lite reads: LOOM_ENV_FILE when set (empty reads none), else the
    data directory's own, wherever Lite is started."""
    named = os.environ.get("LOOM_ENV_FILE")
    return (named or None) if named is not None else str(data / SETTINGS_FILE)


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
    release's migrations, then `loom restore-cleanup` (with `--apply` when given). The
    cleanup runs on the schema it was written for, so a dry run migrates the copy too, as
    its next start would. Nothing is served."""
    cleanup = ["restore-cleanup", "--apply" if args.apply else "--dry-run"]
    return _under_lite(args, [["migrate"], cleanup])


def move(args: argparse.Namespace) -> int:
    """`loom lite --move`: `loom deployment move` from a stopped Lite's data directory to a
    ClickHouse server, with Postgres beside it or not (docs/operations/deployment-moves.md).
    A dry run unless `--apply`. Nothing is served; in the directory only the record that it
    moved changes, and the roll-ups of the refreshes that come due when the engine opens.
    With `--release-source`, that record is set released, so the directory serves again."""
    if args.release_source:
        return _under_lite(args, [["deployment", "move", "--release-source"]])
    if not args.to_clickhouse:
        print("✗ loom lite --move needs --to-clickhouse URL", file=sys.stderr)
        return 2
    step = ["deployment", "move", "--to-clickhouse", args.to_clickhouse]
    if args.to_postgres:
        step += ["--to-postgres", args.to_postgres]
    if args.apply:
        step.append("--apply")
    return _under_lite(args, [step])


def export(args: argparse.Namespace) -> int:
    """`loom lite --export`: write a stopped Lite's orgs (its own by default) into a bundle
    directory, for `loom instance merge --from-bundle` or `loom instance import` on another
    Loom Lite: a bundle imports only into a deployment of its own type
    (docs/operations/consolidation.md). This release's migrations apply first,
    as its next start would apply them; nothing else in the directory changes."""
    if not args.out:
        print("✗ loom lite --export needs --out DIR", file=sys.stderr)
        return 2
    settings = _settings(args)
    if settings is None:
        return 2
    step = ["instance", "export", "--out", args.out]
    step += [f"--org={org}" for org in args.orgs or [settings.self_signup_org]]
    step += [f"--namespace={ns}" for ns in args.namespaces or ()]
    return _under_lite(args, [["migrate"], step])


def _under_lite(args: argparse.Namespace, steps: list[list[str]]) -> int:
    """Run each `loom` command in turn, as a child under the settings and key Lite's server
    would get, while this process holds the stopped data directory's lock."""
    settings = _settings(args)
    if settings is None:
        return 2
    data = Path(settings.chdb_path).expanduser().resolve()
    # Every Lite start leaves metadata/; a directory without it would get a new, empty
    # store that the command finds nothing in.
    if not (data / "metadata").is_dir():
        print(f"✗ {data} is not a Loom Lite data directory", file=sys.stderr)
        return 2
    lock = _lock(data)
    try:
        if lock is None or _already_running(data):
            print(f"✗ another loom lite holds {data}: stop it first", file=sys.stderr)
            return 1
        if settings.jwt_secret_is_dev_default() and not (data / SECRET_FILE).exists():
            # A new key would open none of the credentials the dashboard saved.
            print(
                f"✗ {data} has no {SECRET_FILE}: restore it with the directory, or set the "
                "LOOM_JWT_SECRET it was written with",
                file=sys.stderr,
            )
            return 2
        env = _labelled(_server_env(settings, data), port_of(args))
        for step in steps:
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
        lock, known = _held_by_another_start(data, service_stop, stop_on_stdin_close)
    except KeyboardInterrupt:  # Ctrl-C while another start held the directory
        return 130
    if lock is None:
        if known:
            print(f"Loom Lite on {data} is already running at {known}")
            return 0
        print(f"✗ another loom lite holds {data} and does not serve it", file=sys.stderr)
        return 1
    previous = {s: signal.getsignal(s) for s in (signal.SIGINT, *_TERMINATION)}
    try:
        # Its supervisor is gone, but the server it started may still serve.
        if known := _already_running(data):
            print(f"Loom Lite on {data} is already running at {known}")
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
    # The server fills a call without a token only under this provider, whatever the
    # auth setting.
    if settings.effective_identity_provider() == "single-user":
        print_connect(
            base_url=url,
            mode="single-user",
            org=settings.self_signup_org,
            namespace=settings.default_namespace,
            token="",
            build_commit=build_commit,
            filled=f"{settings.self_signup_org}/{settings.default_namespace}",
        )
    elif settings.auth_actually_required():
        print(f"\n✓ Loom is up at {url} (build {build_commit}); sign in or sign up at {url}/")
    else:
        print(
            f"\n✓ Loom is up at {url} (build {build_commit}); the dashboard opens without "
            "sign-in, and a call without a token must name its org and namespace"
        )
    for problem in health.get("problems") or []:
        if isinstance(problem, dict) and problem.get("severity") == "error":
            print(f"\n! {problem.get('message')}: {problem.get('fix')}")
    # A change in the dashboard outlives a restart in the server, not in this start's view.
    live = settings if settings.auth_actually_required() else _held_assistant(settings, url)
    if live.assistant_enabled and live.assistant_provider == "local":
        print(_ask_ai(live.local_llm_base_url, live.assistant_model))
    data = Path(settings.chdb_path)
    # A directory made for this start holds no settings file of its own.
    named = (os.environ.get("LOOM_ENV_FILE") or None) if ephemeral else _env_file(data)
    print(f"\n  Settings:   {named or 'no settings file'} (read at start)")
    if ephemeral:
        print(f"  Data:       {data} (removed when Loom Lite stops)")
    print("\n  Press Ctrl-C to stop.", flush=True)


def _held_assistant(settings: Any, url: str) -> Any:
    """`settings` with Ask AI's live settings as the server at `url` holds them, which this
    process never reads; `settings` as they are when the server does not say."""
    import urllib.request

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
            return settings
        held |= {
            r["name"]: r["value"]
            for r in rows
            if isinstance(r, dict)
            and r.get("live")
            and r.get("name") in type(settings).model_fields
        }
    return settings.model_copy(update=held)


def _ask_ai(base_url: str, model: str) -> str:
    """Whether the local model server Ask AI calls serves its model, and if not, the fix."""
    import urllib.request

    root = base_url.rstrip("/")
    try:
        with urllib.request.urlopen(f"{root}/models", timeout=2) as r:
            served = {m.get("id") for m in json.load(r).get("data", [])}
    except (OSError, ValueError, AttributeError):
        return (
            f"\n! Ask AI runs {model} on a local model server, and none answers at {root}: "
            f"install Ollama (https://ollama.com), then run: ollama pull {model}"
        )
    if model not in served:
        return f"\n! Ask AI runs {model}, which {root} does not serve: ollama pull {model}"
    return f"\n  Ask AI answers with {model} at {root}"
