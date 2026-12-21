"""The one isolation boundary for repository jobs (clone, fetch, submodules,
dependency installs, compiler-tier harnesses): they run what a repository ships.
`run_job` runs each inside bubblewrap on Linux and under a Seatbelt profile on macOS
when the host supports it, else as a plain child process; `sandbox_available()` says
which. What the sandbox mounts, limits and lets out is in
docs/operations/code-index-operations.md (repository job sandbox).
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import os
import platform
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Required, TypedDict, Unpack

from server.code.app.index import git_proxy, output_mask
from server.code.domain.index.remote import remote_host
from server.code.domain.index.state import (
    EGRESS_REMOTE_REFUSAL,
    GIT_PROXY_SANDBOX_REFUSAL,
    SANDBOX_REQUIRED_REFUSAL,
    UNCHECKED_NETWORK_REFUSAL,
)
from server.core import hosts, readiness
from server.core.errors import EgressRefused
from server.settings import settings

logger = logging.getLogger("loom.code_index.sandbox")

# Inside the sandbox: the relay listens here and forwards to the egress proxy.
RELAY_PORT = 3128
RELAY_URL = f"http://127.0.0.1:{RELAY_PORT}"
_RELAY_SCRIPT = Path(__file__).with_name("egress_relay.py")
_RELAY_INSIDE = "/run/loom-relay.py"
_EGRESS_INSIDE = "/run/loom-egress"
_HOME_INSIDE = "/tmp/home"

# Output the parent holds: a `keep_stdout` job's stdout whole up to this (a big
# repository's `ls-remote` of PR heads is ~6 MB), past it the job is killed; any other
# stream keeps only its last _TAIL_BYTES. The child's rlimits do not bound the parent.
_STDOUT_LIMIT = 64 * 1024 * 1024  # not a setting: the parent's memory bound against a hostile job
_TAIL_BYTES = 1024 * 1024
_READ_CHUNK = 64 * 1024
# What a value the job's `forwarded` names reads as in its output.
FORWARDED_MASK = b"<forwarded-value>"
# What a job's output reads as when a value its `forwarded` names is too short to mask
# (`output_mask.maskable`).
FORWARDED_WITHHELD = b"output withheld: a forwarded value is too short to mask reliably"
# How long a killed job's pipes may stay open. Outside the sandbox a process that
# left the job's session (setsid) can hold them for as long as it runs.
_REAP_GRACE_S = 5.0

# Read-only from the host: programs, libraries, CA certificates and the user
# database ssh and git look themselves up in. Nothing else of /etc.
_SYSTEM_PATHS = (
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/libx32",
    "/etc/alternatives",
    "/etc/ca-certificates",
    "/etc/ssl",
    "/etc/ld.so.cache",
    "/etc/ld.so.conf",
    "/etc/ld.so.conf.d",
    "/etc/passwd",
    "/etc/group",
    "/etc/nsswitch.conf",
)

# macOS: each job runs under a Seatbelt profile (`_seatbelt_profile`), started by
# seatbelt_exec.py, in place of bwrap.
_SEATBELT = sys.platform == "darwin"
# Linux: each job starts at OOM score 1000 (`oom_argv`); macOS has no such score.
_LINUX = sys.platform == "linux"
_SEATBELT_EXEC = Path(__file__).with_name("seatbelt_exec.py")
# What a macOS job may read besides its own paths, the toolchains, the server's python
# and /dev's sinks and random sources (`_SEATBELT_BASE`): the system, the command line
# tools, the user database and CA certificates ssh and git look themselves up in, and
# the links /bin/sh and /etc/localtime go through. Nothing else of /etc, /private/var,
# /Users, /Volumes or /opt.
_SEATBELT_SYSTEM = (
    "/System",
    "/usr",
    "/bin",
    "/sbin",
    "/Library/Developer",
    "/private/etc/ssl",
    "/private/etc/passwd",
    "/private/etc/group",
    "/private/etc/services",
    "/private/etc/protocols",
    "/private/var/db/timezone",
    "/private/var/select",
)
_XCODE_SELECT_LINK = "/private/var/db/xcode_select_link"
_XCODE_SELECT = "/usr/bin/xcode-select"
_XCODE_DEFAULT = "/Applications/Xcode.app/Contents/Developer"
# `(deny default)` refuses what no rule names, but not every operation: on macOS 26
# process information, System V shared memory and I/O Registry properties stay allowed
# under it, so every refusal a job relies on is named as well. Among rules on one
# operation the last that matches applies. A job forks, reads sysctls (node, go and
# rustc abort without) but not another process's arguments or environment
# (kern.procargs), and opens POSIX named semaphores (Python's multiprocessing locks; a
# job can open one of the uid's whose name it knows). It signals, inspects and takes the
# task ports (what a debugger or `ps` uses) of its own processes alone. Reads: nothing
# but the root directory itself and /dev's sinks and random sources, then what
# `_SEATBELT_SYSTEM` and the job's paths add; any file's metadata (stat, readlink) stays
# readable, so a path resolves. Programs run only where reads are allowed: Seatbelt
# checks process-exec apart from file-read-data, so `_seatbelt_profile` names it beside
# them. No other device: the uid's terminals (/dev/ttys*) would show what the operator
# types. Writes: only /dev's sinks and the job's writable paths. No network but what the
# profile adds for a network job (`_seatbelt_profile`), no Mach service (the user
# database, DNS, the keychain), no shared memory, POSIX or System V, which any process
# of the uid could open by name or key (Linux's own ipc namespace), no device driver and
# no I/O Registry property (the host's serial number and hardware UUID). A hard link,
# clone or rename of a file needs the write or read access these rules already refuse
# outside the job.
_SEATBELT_BASE = """(version 1)
(deny default)
(allow process-fork sysctl-read ipc-posix-sem)
(deny network*)
(deny mach-lookup)
(deny ipc-posix-shm* ipc-sysv*)
(deny iokit-open iokit-get-properties)
(deny signal process-info* mach-priv-task-port mach-task-read mach-task-inspect
  mach-task-name)
(allow signal process-info* mach-priv-task-port mach-task-read mach-task-inspect
  mach-task-name (target same-sandbox))
(deny sysctl-read (sysctl-name-prefix "kern.procargs"))
(deny file-read*)
(allow file-read-metadata)
(allow file-read* (literal "/") (literal "/dev/null") (literal "/dev/zero")
  (literal "/dev/random") (literal "/dev/urandom") (literal "/dev/tty")
  (literal "/dev/dtracehelper") (subpath "/dev/fd"))
(deny file-write*)
(allow file-write* (literal "/dev/null") (literal "/dev/zero") (literal "/dev/tty")
  (literal "/dev/dtracehelper") (subpath "/dev/fd"))
"""

# seccomp: syscalls a repository job never needs, as (x86_64, aarch64) numbers.
_DENIED_SYSCALLS = {
    "ptrace": (101, 117),
    "mount": (165, 40),
    "umount2": (166, 39),
    "pivot_root": (155, 41),
    "unshare": (272, 97),
    "setns": (308, 268),
    "keyctl": (250, 219),
    "add_key": (248, 217),
    "request_key": (249, 218),
    "bpf": (321, 280),
    "perf_event_open": (298, 241),
    "kexec_load": (246, 104),
    "init_module": (175, 105),
    "finit_module": (313, 273),
    "delete_module": (176, 106),
    "userfaultfd": (323, 282),
    "open_by_handle_at": (304, 265),
    "process_vm_readv": (310, 270),
    "process_vm_writev": (311, 271),
}
# clone is allowed unless its flags ask for a new user namespace (unshare's
# loophole); clone3 passes its flags in memory seccomp cannot read, so it gets
# ENOSYS and glibc falls back to clone.
_CLONE = (56, 220)
_CLONE3 = (435, 435)
CLONE_NEWUSER = 0x10000000
_MACHINES = ("x86_64", "aarch64")
_AUDIT_ARCH = {"x86_64": 0xC000003E, "aarch64": 0xC00000B7}
_X32_SYSCALL_BIT = 0x40000000
_BPF_LD_W_ABS = 0x20
_BPF_JEQ = 0x15
_BPF_JGE = 0x35
_BPF_JSET = 0x45
_BPF_RET = 0x06
_ARG0_LOW = 16  # seccomp_data.args[0], low 32 bits (little-endian)
SECCOMP_RET_KILL_PROCESS = 0x80000000
SECCOMP_RET_ERRNO_EPERM = 0x00050000 | 1
SECCOMP_RET_ERRNO_ENOSYS = 0x00050000 | 38
SECCOMP_RET_ALLOW = 0x7FFF0000


@dataclass(frozen=True)
class JobResult:
    """A repository job's exit and its output, the values it carries masked
    (`run_job`). Only the tiers' failure classification reads stdout as printed
    (`printed`)."""

    returncode: int
    stdout: bytes
    stderr: bytes
    _printed: output_mask.Unmasked | None = field(default=None, repr=False, compare=False)

    def printed(self) -> output_mask.Unmasked:
        """stdout as the job printed it, for failure classification: it gives out only
        a kind or masked text (`output_mask.Unmasked`)."""
        if self._printed is not None:
            return self._printed
        return output_mask.Unmasked(self.stdout)  # nothing was masked


def seccomp_filter(machine: str = "") -> bytes:
    """The classic-BPF program bwrap installs with `--seccomp`: kill a process
    calling with another architecture's numbers (and x32 ones on x86_64, which
    would bypass the list), EPERM for each denied syscall and for a clone with
    CLONE_NEWUSER, ENOSYS for clone3, allow the rest."""
    machine = machine or platform.machine()
    prog = [
        (_BPF_LD_W_ABS, 0, 0, 4),  # seccomp_data.arch
        (_BPF_JEQ, 1, 0, _AUDIT_ARCH[machine]),
        (_BPF_RET, 0, 0, SECCOMP_RET_KILL_PROCESS),
        (_BPF_LD_W_ABS, 0, 0, 0),  # seccomp_data.nr
    ]
    if machine == "x86_64":
        prog += [(_BPF_JGE, 0, 1, _X32_SYSCALL_BIT), (_BPF_RET, 0, 0, SECCOMP_RET_ERRNO_EPERM)]
    column = _MACHINES.index(machine)
    for numbers in _DENIED_SYSCALLS.values():
        nr = numbers[column]
        prog += [(_BPF_JEQ, 0, 1, nr), (_BPF_RET, 0, 0, SECCOMP_RET_ERRNO_EPERM)]
    prog += [(_BPF_JEQ, 0, 1, _CLONE3[column]), (_BPF_RET, 0, 0, SECCOMP_RET_ERRNO_ENOSYS)]
    prog += [
        (_BPF_JEQ, 0, 3, _CLONE[column]),
        (_BPF_LD_W_ABS, 0, 0, _ARG0_LOW),
        (_BPF_JSET, 0, 1, CLONE_NEWUSER),
        (_BPF_RET, 0, 0, SECCOMP_RET_ERRNO_EPERM),
    ]
    prog.append((_BPF_RET, 0, 0, SECCOMP_RET_ALLOW))
    return b"".join(struct.pack("=HBBI", *ins) for ins in prog)


_available: bool | None = None
_disable_userns = False


def sandbox_available() -> bool:
    """Whether repository jobs run inside the sandbox on this host (Linux: bwrap and
    prlimit installed, a seccomp table for the architecture; macOS: Seatbelt; on
    either, a trivial job runs). Probed once per process."""
    global _available
    if _available is None:
        _available = _probe()
        if not _available and settings.code_sandbox_required:
            logger.warning(
                "repository jobs are REFUSED: LOOM_CODE_SANDBOX_REQUIRED is set and the "
                "sandbox cannot run here (sandbox probe failed)"
            )
        elif not _available:
            logger.warning(
                "repository jobs run UNSANDBOXED: the sandbox cannot run here (sandbox "
                "probe failed); build-based tiers execute repository code on this host"
            )
    return _available


def job_owed() -> bool:
    """A repository job can be owed: this deployment indexes a repository itself and the
    poller is on, or the deployment requires the sandbox."""
    from server.code.domain.index.repos import known_repo_count

    return settings.code_sandbox_required or (
        settings.code_ingest_enabled and known_repo_count() > 0
    )


async def probe_where_owed() -> None:
    """Probe, off the event loop, once a repository job can be owed here. `/v1/health`
    reports only what this process has probed, and a web process runs no repository job
    that would probe it."""
    if _available is None and job_owed():
        await asyncio.to_thread(sandbox_available)


def sandbox_state() -> bool | None:
    """The probe's answer if this process has probed, else None (no probe here:
    `/v1/health` must not spawn processes)."""
    return _available


SEATBELT_SSH_REFUSAL = (
    "an ssh remote cannot be reached from a repository job on macOS: its sandbox keeps "
    "ssh from the user database and the server's keys; use an https remote with an "
    "access token"
)


def remote_refusal(remote: str) -> str:
    """Why a repository job on this host cannot reach `remote`, '' when it can: under
    the macOS profile ssh fails before it connects, as it cannot look its own user up
    (no Mach service)."""
    from server.code.app.index.gitrepo import is_local_remote

    ssh = not remote.startswith("https://") and not is_local_remote(remote)
    return SEATBELT_SSH_REFUSAL if _SEATBELT and _available and ssh else ""


# What `/v1/health` and `/v1/health/ready` (no token) say of a layout refusal, which
# names a host path; `loom doctor` and the log name the path.
LAYOUT_REFUSED = "a sandbox mount is inside Loom's data (`loom doctor` names it)"


def readiness_check() -> readiness.CheckResult:
    """With LOOM_CODE_SANDBOX_REQUIRED, ready once the probe found a sandbox."""
    if not settings.code_sandbox_required:
        return readiness.CheckResult(True)
    if layout_refusal():
        return readiness.CheckResult(False, LAYOUT_REFUSED)
    if _available is None:
        return readiness.CheckResult(False, "sandbox probe not finished")
    return readiness.result(_available, "LOOM_CODE_SANDBOX_REQUIRED and no sandbox here")


def _probe() -> bool:
    if _SEATBELT:
        return _probe_seatbelt()
    return _probe_bwrap()


def _probe_seatbelt() -> bool:
    """A trivial job under a profile like every job's."""
    scratch = tempfile.mkdtemp(prefix="loom-probe-")
    try:
        argv = _seatbelt_argv(["true"], _seatbelt_profile([Path(scratch)], [], None), budget=False)
        done = subprocess.run(
            argv,
            capture_output=True,
            timeout=10,  # not a setting: a probe that runs `true`
            env={"PATH": os.defpath},
            cwd=scratch,
            start_new_session=True,
        )
    except (OSError, subprocess.SubprocessError) as e:
        logger.warning("sandbox probe failed: %s", e)
        return False
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    if done.returncode != 0:
        logger.warning("sandbox probe failed: %s", done.stderr.decode(errors="replace")[-300:])
    return done.returncode == 0


def _probe_bwrap() -> bool:
    global _disable_userns
    bwrap = shutil.which("bwrap")
    missing = [name for name in ("bwrap", "prlimit") if not shutil.which(name)]
    if not bwrap or missing or platform.machine() not in _AUDIT_ARCH:
        if missing:
            logger.warning("sandbox probe failed: %s not on PATH", " and ".join(missing))
        else:
            logger.warning("sandbox probe failed: no seccomp table for %s", platform.machine())
        return False
    try:
        help_text = subprocess.run(
            [bwrap, "--help"],
            capture_output=True,
            text=True,
            timeout=10,  # not a setting: a local binary's help
        ).stdout
        _disable_userns = "--disable-userns" in help_text
        done = _probe_job()
        if _disable_userns and b"max_user_namespaces" in done.stderr:
            # --disable-userns writes user.max_user_namespaces, which an AppArmor
            # profile may refuse (loom-repo-sandbox's /proc/sys rules do). It is
            # a second lock only: the seccomp filter already refuses the job new
            # user namespaces.
            logger.info(
                "bwrap --disable-userns refused here (%s); jobs run without it, the "
                "seccomp filter refusing new user namespaces",
                done.stderr.decode(errors="replace").strip()[-300:],
            )
            _disable_userns = False
            done = _probe_job()
    except (OSError, subprocess.SubprocessError) as e:
        logger.warning("sandbox probe failed: %s", e)
        return False
    if done.returncode != 0:
        logger.warning("sandbox probe failed: %s", done.stderr.decode(errors="replace")[-300:])
    return done.returncode == 0


def _probe_job() -> subprocess.CompletedProcess[bytes]:
    scratch = tempfile.mkdtemp(prefix="loom-probe-")
    try:
        fd = _seccomp_fd()
        try:
            argv = _bwrap_argv(["true"], scratch=scratch, binds=[], fd=fd)
            return subprocess.run(
                argv,
                pass_fds=(fd,),
                capture_output=True,
                timeout=10,  # not a setting: a probe that runs `true`
                env={"PATH": os.defpath},
            )
        finally:
            os.close(fd)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def _seccomp_fd() -> int:
    """A file descriptor holding the seccomp program, for `--seccomp FD`."""
    if sys.platform != "linux":  # memfd_create is Linux-only; bwrap is too
        raise OSError("no memfd_create on this platform")
    fd = os.memfd_create("loom-seccomp", 0)
    os.write(fd, seccomp_filter())
    os.lseek(fd, 0, os.SEEK_SET)
    return fd


def _system_binds() -> list[str]:
    out: list[str] = []
    for p in _SYSTEM_PATHS:
        if os.path.islink(p):
            out += ["--symlink", os.readlink(p), p]
        elif os.path.exists(p):
            out += ["--ro-bind", p, p]
    return out


def _bwrap_argv(argv: Sequence[str], *, scratch: str, binds: list[str], fd: int) -> list[str]:
    args = [
        shutil.which("bwrap") or "bwrap",
        "--unshare-user",
        "--unshare-pid",
        "--unshare-net",
        "--unshare-ipc",
        "--unshare-uts",
        "--unshare-cgroup-try",
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
    ]
    if _disable_userns:
        args.append("--disable-userns")
    args += _system_binds()
    args += ["--proc", "/proc", "--dev", "/dev", "--bind", scratch, "/tmp", "--dir", _HOME_INSIDE]
    args += binds
    args += ["--seccomp", str(fd)]
    # RLIMIT_NPROC is set here, inside bwrap's user namespace, where the kernel
    # counts only the job's own tasks; outside it would count every task of the
    # uid on the host. prlimit is under /usr, which the sandbox mounts.
    nproc = settings.code_sandbox_max_pids
    prlimit = shutil.which("prlimit") or "prlimit"
    return [*args, "--", prlimit, f"--nproc={nproc}:{nproc}", "--", *argv]


def _quoted(path: str) -> str:
    """`path` as a Seatbelt string literal."""
    return '"' + path.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _forms(path: Path | str) -> list[str]:
    """The spellings a Seatbelt rule names for `path`: as given and resolved (the
    kernel matches the resolved one; /tmp and /var are links into /private)."""
    given = os.path.abspath(path)
    return sorted({given, os.path.realpath(given)})


def _developer_dirs() -> tuple[str, ...]:
    """The Xcodes whose tools /usr/bin/git and the other xcrun shims run, each as its
    bundle (the command line tools are under /Library/Developer): the one `xcode-select`
    chose (its link), else the one xcrun's search finds, and DEVELOPER_DIR, which a
    tier may forward to a job. Nothing that is not a directory: a git job then fails,
    and none runs unconfined."""
    linked = os.path.islink(_XCODE_SELECT_LINK)
    chosen = os.path.realpath(_XCODE_SELECT_LINK) if linked else _xcode_select_default()
    out = [_XCODE_SELECT_LINK] if linked else []
    for path in (chosen, os.environ.get("DEVELOPER_DIR", "")):
        if not (os.path.isabs(path) and os.path.isdir(path)):
            continue
        head, sep, _ = os.path.realpath(path).partition(".app/")
        bundle = head + ".app" if sep else head
        if bundle not in out:
            out.append(bundle)
    return tuple(out)


@functools.cache
def _xcode_select_default() -> str:
    """The developer directory xcrun picks with no link: what `xcode-select -p` prints
    (Xcode.app, else the command line tools), run once outside any job and without the
    server's DEVELOPER_DIR, which a job does not carry and which would replace the
    answer; the default Xcode when it fails. Never raises: the probe builds a profile,
    and a probe that fails leaves every job unconfined."""
    env = {k: v for k, v in os.environ.items() if k != "DEVELOPER_DIR"}
    try:
        done = subprocess.run(
            [_XCODE_SELECT, "-p"],
            capture_output=True,
            text=True,
            env=env,
            timeout=10,  # not a setting: a local binary that prints a path
        )
    except (OSError, subprocess.SubprocessError):
        return _XCODE_DEFAULT
    answer = done.stdout.strip()
    usable = done.returncode == 0 and os.path.isabs(answer) and os.path.isdir(answer)
    return answer if usable else _XCODE_DEFAULT


def _seatbelt_profile(
    writable: Sequence[Path], readonly: Sequence[Path], network: tuple[int, str] | None
) -> str:
    """A macOS job's profile: `_SEATBELT_BASE`, the system paths, then Loom's data and
    the job's paths in `_binds`'s order (parents before children, read-only last at
    equal depth), each later rule winning where it covers an earlier one. Loom's data
    is readable only where the job's own paths lie inside it (its checkout or mirror),
    as under bwrap. With `network` = (relay port, proxy socket) the job may connect to
    those two alone."""
    rules = [_SEATBELT_BASE]
    if network is not None:
        port, sock = network
        rules.append(
            f'(allow network-outbound (remote ip "localhost:{port}")\n'
            f"  (remote unix-socket (path-literal {_quoted(os.path.realpath(sock))})))\n"
        )
    system = [form for p in (*_SEATBELT_SYSTEM, *_developer_dirs()) for form in _forms(p)]
    rules.append(
        "(allow file-read* process-exec"
        + "".join(f" (subpath {_quoted(p)})" for p in system)
        + ")\n"
    )
    # One operation set throughout: a rule on file-read-data outranks one on
    # file-read* wherever it sits, so the order decides only among equals.
    reads = "file-read-data file-read-xattr process-exec"
    deny = f"(deny {reads} file-write* (subpath {{}}))"
    allow_rw = f"(allow {reads} file-write* (subpath {{}}))"
    allow_ro = f"(allow {reads} (subpath {{0}}))\n(deny file-write* (subpath {{0}}))"
    entries = [(form, 0, deny) for p in _protected_paths(readonly) for form in _forms(p)]
    entries += [(form, 1, allow_rw) for p in writable for form in _forms(p)]
    entries += [(form, 2, allow_ro) for p in readonly for form in _forms(p)]
    entries.sort(key=lambda entry: (len(Path(entry[0]).parts), entry[1]))
    rules += [rule.format(_quoted(form)) + "\n" for form, _, rule in entries]
    return "".join(rules)


def _seatbelt_argv(argv: Sequence[str], profile: str, *, budget: bool = True) -> list[str]:
    """seatbelt_exec.py setting the job's rlimits and running `argv` confined to
    `profile`: macOS has no prlimit, and no Python of the server's runs between fork and
    exec. No memory limit: macOS refuses to lower RLIMIT_DATA and RLIMIT_AS. Without
    `budget` (the probe) `nproc` is null and the uid's process count is not checked: a
    busy uid at start must not read as no sandbox, which would leave every later job
    unconfined. The launcher refuses limits that leave `nproc` out."""
    mib = 1024 * 1024
    limits = {
        "cpu": settings.code_sandbox_cpu_seconds,
        "fsize": settings.code_sandbox_max_file_mb * mib,
        "nproc": settings.code_sandbox_max_pids if budget else None,
    }
    return [sys.executable, "-I", str(_SEATBELT_EXEC), json.dumps(limits), profile, "--", *argv]


def tool_mounts(path: Path) -> list[Path]:
    """What to mount for a tool at `path` (a binary or its directory): a `bin`
    directory's parent when that is safe (node's lib, go's pkg sit beside it),
    else `path` itself, else nothing (logged)."""
    candidates = [path.parent, path] if path.name in ("bin", ".bin") else [path]
    for candidate in candidates:
        if not _exposes_data(candidate):
            return [candidate]
    logger.info("toolchain %s not mounted: it holds or sits in Loom's data", path)
    return []


def _data_paths() -> list[Path]:
    """Where Loom keeps what no job may read: repository mirrors and
    checkouts and the env file."""
    from server.core.env_file import env_file_path

    named = [settings.code_repos_root, settings.code_scip_checkout_dir]
    return [Path(p).absolute() for p in [*named, env_file_path() or ""] if p]


def _exposes_data(path: Path) -> bool:
    """Whether mounting `path` as a toolchain could show a job Loom's data: it
    is or holds a data path, var/, the install root or HOME, or it sits inside
    a data path. A directory may not sit in var/ or under HOME either (a file,
    such as var/bin/scip-clang, may)."""
    from server.core.paths import REPO_ROOT

    data = [q for d in _data_paths() for q in _spellings(d)]
    no_dirs_under = [q for d in _var_and_home() for q in _spellings(d)]
    held = [*data, *no_dirs_under, *_spellings(REPO_ROOT)]
    for p in _spellings(path):
        if any(q.is_relative_to(p) for q in held):
            return True
        if any(p.is_relative_to(q) for q in data):
            return True
        if p.is_dir() and any(p.is_relative_to(q) for q in no_dirs_under):
            return True
    return False


def _spellings(path: Path) -> set[Path]:
    """`path` as given, resolved and as the volume spells it, the forms a containment
    check compares. APFS by default matches names case-insensitively, and so does
    Seatbelt: a PATH entry spelled `/Users/x/LIBRARY` or `/USERS/x` is the server's
    HOME or inside it, though no string comparison of the given spelling says so."""
    return {path.absolute(), path.resolve(), _on_disk(path)}


def _on_disk(path: Path) -> Path:
    """`path` resolved, on macOS in the spelling the volume holds (fcntl F_GETPATH on
    its longest existing part); elsewhere, or when that part cannot be opened, resolved
    alone."""
    resolved = path.resolve()
    if sys.platform != "darwin":
        return resolved
    import fcntl

    found, tail = resolved, []
    while not found.exists() and found != found.parent:
        tail.append(found.name)
        found = found.parent
    try:
        fd = os.open(found, os.O_EVTONLY)  # no read permission needed
    except OSError:
        return resolved
    try:
        spelled = fcntl.fcntl(fd, fcntl.F_GETPATH, bytes(1024))  # MAXPATHLEN
    except OSError:
        return resolved
    finally:
        os.close(fd)
    return Path(os.fsdecode(spelled.split(b"\0", 1)[0])).joinpath(*reversed(tail))


def mount_refusal(path: Path, home: Collection[Path] | None = None) -> str:
    """Why no job mounts `path` read-only, '' when a job does: `home` for the server's
    HOME or a directory above it, `system` for a path inside one every job already sees
    of the host's system, `missing` for one that is not there. `home` is HOME's
    spellings, for a caller that asks of several paths."""
    p = path.absolute()
    if home is None:
        home = _spellings(Path.home())
    if any(h.is_relative_to(q) for h in home for q in _spellings(p)):
        return "home"
    if any(p.is_relative_to(d) for d in _system_paths()):
        return "system"
    return "" if p.exists() else "missing"


def _readonly_paths(env: Mapping[str, str], readonly: Sequence[Path]) -> list[Path]:
    """The caller's read-only paths, the server's python (harness converters and
    the relay run it) and the toolchains on the job's PATH (absolute entries
    only, through `tool_mounts`). Never the server's HOME or a directory above it
    (`mount_refusal`)."""
    home = _spellings(Path.home())
    found = [Path(p) for p in env.get("PATH", "").split(":") if p.startswith("/")]
    from_path = [mount for p in found for mount in tool_mounts(p)]
    _refuse_in_data(_own_mounts())
    paths = [*readonly, *_python_mounts(), *from_path]
    out: list[Path] = []
    for p in paths:
        p = p.absolute()
        if p not in out and not mount_refusal(p, home):
            out.append(p)
    return out


def _python_mounts() -> list[Path]:
    """The server's python (harness converters and the relay run it)."""
    return [Path(sys.prefix), Path(sys.base_prefix)]


def _system_paths() -> tuple[str, ...]:
    """What every job on this platform sees of the host's system."""
    return _SEATBELT_SYSTEM if _SEATBELT else _SYSTEM_PATHS


def _own_mounts() -> list[Path]:
    """The mounts Loom adds on its own: the server's python and the system paths."""
    return [*_python_mounts(), *map(Path, _system_paths())]


def _data_spellings() -> list[Path]:
    """Every spelling (`_spellings`) of each of Loom's data paths."""
    return [q for d in _data_paths() for q in _spellings(d)]


def in_data(path: Path, data: Sequence[Path] | None = None) -> bool:
    """Whether `path`, in any spelling, is one of Loom's data paths or sits inside one.
    `data` is `_data_spellings()`, for a caller that asks of several paths."""
    if data is None:
        data = _data_spellings()
    return any(p.is_relative_to(q) for p in _spellings(path) for q in data)


def _refuse_in_data(paths: Sequence[Path]) -> None:
    """A mount Loom adds on its own (the server's python, the system paths) that
    is or sits inside a data path (`in_data`) would show that data, and no empty
    mount over it can help: such a host layout runs no sandboxed job. The job's own
    checkout and mirror sit there by design and are not passed here."""
    data = _data_spellings()
    for path in paths:
        if in_data(path, data):
            raise PermissionError(f"sandbox: {path} is inside Loom's data; refusing to mount it")


def layout_refusal() -> str:
    """Why this host's layout runs no sandboxed job ('' when it may): path checks
    only, so `/v1/health` can ask."""
    try:
        _refuse_in_data(_own_mounts())
    except PermissionError as e:
        return str(e)
    return ""


def _binds(writable: Sequence[Path], readonly: Sequence[Path], egress_dir: str) -> list[str]:
    """Parents before children (bwrap mounts in order, and a later mount hides
    what it covers): a read-only parent cannot hide a writable checkout, and a
    read-only path inside a writable one (a checkout's .git) stays read-only.
    At equal depth a read-only bind comes last and wins. Loom's data under any
    mounted directory is covered by an empty mount (`_hidden`), placed by the
    same order: after the bind that shows it, before the job's own paths inside it."""
    sources = [(os.path.abspath(p), 1, "--bind") for p in writable]
    sources += [(os.path.abspath(p), 2, "--ro-bind") for p in readonly]
    mounts = [(dest, rank, [flag, dest, dest]) for dest, rank, flag in sources]
    system = [p for p in _SYSTEM_PATHS if not os.path.islink(p) and os.path.exists(p)]
    hidden = _hidden([*system, *(dest for dest, _, _ in sources)], readonly)
    mounts += [(dest, 0, args) for dest, args in hidden]
    mounts.sort(key=lambda mount: (len(Path(mount[0]).parts), mount[1]))
    out = [arg for _, _, args in mounts for arg in args]
    if egress_dir:
        out += [
            "--ro-bind",
            egress_dir,
            _EGRESS_INSIDE,
            "--ro-bind",
            str(_RELAY_SCRIPT),
            _RELAY_INSIDE,
        ]
    return out


def _var_and_home() -> list[Path]:
    from server.core.paths import REPO_ROOT

    return [Path("var").absolute(), REPO_ROOT / "var", Path.home().absolute()]


# A prefix whose var/ a system mount shows (Homebrew on an Intel Mac).
_SYSTEM_PREFIXES = ("/usr/local",)


def _protected_paths(readonly: Sequence[Path]) -> list[Path]:
    """What no job may read wherever it sits: Loom's data, var/, the server's HOME, and
    the var/ of /usr/local and of each of the job's read-only mounts. A package
    manager keeps the data of the services it runs there, beside the bin/ whose parent
    `tool_mounts` mounts (Homebrew's var/postgresql@17, var/mysql). Such a prefix's
    etc/ stays readable: Homebrew's TLS libraries read their CA certificates there. The
    install root is not covered: the server's python may run from it."""
    state = [p / "var" for p in [*map(Path, _SYSTEM_PREFIXES), *readonly]]
    return [*_data_paths(), *_var_and_home(), *state]


def _hidden(sources: Sequence[str], readonly: Sequence[Path]) -> list[tuple[str, list[str]]]:
    """(path, bwrap args) covering each protected path (`_protected_paths` of the job's
    `readonly` mounts) that lies strictly inside a mounted source (blobs inside a python
    prefix, var/ under /usr or a toolchain's prefix): an empty tmpfs over a directory,
    /dev/null over a file. A source that is itself inside a protected path (the job's
    checkout or mirror) is the job's own and stays."""
    out: dict[str, list[str]] = {}
    for protected in _protected_paths(readonly):
        for source in sources:
            dest = _inside(protected, Path(source))
            if dest is None or dest in out:
                continue
            if os.path.isdir(dest):
                out[dest] = ["--tmpfs", dest]
            elif os.path.exists(dest):
                out[dest] = ["--ro-bind", "/dev/null", dest]
    return list(out.items())


def _inside(protected: Path, source: Path) -> str | None:
    """Where `protected` shows inside the sandbox through a bind of `source`
    (mounted at its own path), if it lies strictly under it; symlinks either side."""
    for p in {protected.absolute(), protected.resolve()}:
        for s in {source.absolute(), source.resolve()}:
            if p != s and p.is_relative_to(s):
                return str(source.absolute() / p.relative_to(s))
    return None


def _network_env(env: dict[str, str], relay_url: str, relay: str, sock: str, home: str) -> None:
    """Point git, curl, go, npm and ssh at the relay (`relay_url`; for ssh the script
    at `relay` and the proxy's socket `sock`, as the job sees them); plain http has no
    route."""
    from server.code.app.index.gitrepo import add_git_config

    for key in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY"):
        env[key] = relay_url
    # Modern Yarn reads its own proxy settings.
    env["YARN_HTTP_PROXY"] = env["YARN_HTTPS_PROXY"] = relay_url
    env["NO_PROXY"] = env["no_proxy"] = ""
    add_git_config(env, "http.proxy", relay_url)
    proxy = f"{sys.executable} -I {relay} connect %h %p {sock}"
    env["GIT_SSH_COMMAND"] = (
        f"ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "
        f"-o UserKnownHostsFile={home}/known_hosts -o 'ProxyCommand={proxy}'"
    )


def _rlimits() -> list[tuple[str, int]]:
    """(prlimit option, value) for each job rlimit. Memory is RLIMIT_DATA, not
    RLIMIT_AS: node (scip-typescript, scip-python, npm) reserves far more address
    space than it uses."""
    mib = 1024 * 1024
    return [
        ("--cpu", settings.code_sandbox_cpu_seconds),
        ("--data", settings.code_sandbox_memory_mb * mib),
        ("--fsize", settings.code_sandbox_max_file_mb * mib),
    ]


def _prlimit_argv() -> list[str]:
    """`prlimit` setting the rlimits before it execs bwrap; the job inherits them
    (all but RLIMIT_NPROC, which `_bwrap_argv` sets inside the sandbox)."""
    prlimit = shutil.which("prlimit") or "prlimit"
    return [prlimit, *(f"{option}={value}:{value}" for option, value in _rlimits()), "--"]


@functools.cache
def _choom() -> str | None:
    """util-linux's `choom`, looked up once per process."""
    choom = shutil.which("choom")
    if choom is None:
        logger.warning(
            "choom not on PATH: repository jobs and git gc start at the server's OOM score"
        )
    return choom


def oom_argv() -> list[str]:
    """`choom` starting a job at OOM score 1000 before it execs; each process it forks
    inherits that. The kernel ranks a process by its memory plus score/1000 of the
    memory the OOM applies to, so the job gets a head start of (1000 - the server's
    score)/1000 of it: more than all of it in a Guaranteed pod, about an eighth in a
    default Burstable one. Nothing off Linux or without choom: the job then runs at the
    server's score."""
    if not _LINUX or (choom := _choom()) is None:
        return []
    return [choom, "-n", "1000", "--"]


class JobOptions(TypedDict, total=False):
    """`run_job`'s options. `writable` and `readonly` are host paths mounted at
    the same place; they must exist. With `network` the job reaches public
    hosts on 443, 22 and `allow_remote_port` through the egress proxy. The
    environment is exactly `env` (inside the sandbox HOME and TMPDIR point into
    the job's scratch directory). `timeout_s` kills the tree (TimeoutError).
    `keep_stdout`: the caller parses stdout (ls-remote), so it is kept whole up to
    _STDOUT_LIMIT and the job killed past it; otherwise only its tail is kept.
    `network_git` is set by the git helpers alone, for git talking to a network remote:
    with LOOM_CODE_GIT_PROXY_URL such a job connects through that proxy (`git_proxy`)
    or is refused. A harness job never carries it, so no build sees the proxy's password.
    `forwarded`: the values `env` carries from the worker's own environment
    (`compiler_tier.forwarded_values`); each is masked in every spelling
    `output_mask.spellings` gives, in stdout and stderr alike. When one is too short to
    mask (`output_mask.maskable`), both read FORWARDED_WITHHELD instead."""

    env: Required[Mapping[str, str]]
    timeout_s: Required[float]
    writable: Sequence[Path]
    readonly: Sequence[Path]
    cwd: Path | None
    network: bool
    allow_remote_port: int | None
    stdin: bytes | None
    merge_stderr: bool
    keep_stdout: bool
    network_git: git_proxy.NetworkGit
    forwarded: Sequence[str]


async def run_sandboxed(argv: Sequence[str], **job: Unpack[JobOptions]) -> JobResult:
    """Run `argv` inside the sandbox. GitProxyRefused for network git while
    LOOM_CODE_GIT_PROXY_URL is set: the egress proxy below dials the remote itself, and
    the operator's proxy is not chained behind it."""
    from server.code.app.index import egress

    if "network_git" in job and git_proxy.configured():
        raise git_proxy.GitProxyRefused(GIT_PROXY_SANDBOX_REFUSAL)
    network = job.get("network", False)
    outer = await asyncio.to_thread(tempfile.mkdtemp, prefix="loom-job-")
    scratch = os.path.join(outer, "tmp")
    egress_dir = os.path.join(outer, "egress") if network else ""
    # Under Seatbelt the job sees the host's paths: HOME and TMPDIR are in its scratch.
    home = os.path.join(scratch, "home") if _SEATBELT else _HOME_INSIDE
    job_env = {**job["env"], "HOME": home, "TMPDIR": scratch if _SEATBELT else "/tmp"}
    proxy = None
    listener = None
    reach: tuple[int, str] | None = None  # Seatbelt: the relay's port, the proxy's socket
    try:
        await asyncio.to_thread(os.mkdir, scratch, 0o700)
        if _SEATBELT:
            await asyncio.to_thread(os.mkdir, home, 0o700)
        if network:
            await asyncio.to_thread(os.mkdir, egress_dir, 0o700)
            sock = f"{egress_dir}/proxy.sock"
            proxy = await egress.start_proxy(sock, job.get("allow_remote_port"))
            idle = str(settings.code_egress_idle_timeout_s)
            if _SEATBELT:
                listener = _relay_listener()
                reach = (listener.getsockname()[1], sock)
                url = f"http://127.0.0.1:{reach[0]}"
                _network_env(job_env, url, str(_RELAY_SCRIPT), sock, home)
                relay = [sys.executable, "-I", str(_RELAY_SCRIPT), "serve-fd"]
                argv = [*relay, str(listener.fileno()), sock, idle, "--", *argv]
            else:
                inside = f"{_EGRESS_INSIDE}/proxy.sock"
                _network_env(job_env, RELAY_URL, _RELAY_INSIDE, inside, _HOME_INSIDE)
                relay = [sys.executable, "-I", _RELAY_INSIDE, "serve", str(RELAY_PORT)]
                argv = [*relay, inside, idle, "--", *argv]
        readonly = _readonly_paths(job["env"], job.get("readonly", ()))
        if _SEATBELT:
            proc = await _start_seatbelt(argv, job, job_env, scratch, readonly, listener, reach)
        else:
            proc = await _start_bwrap(argv, job, job_env, scratch, readonly, egress_dir)
        return await _result(proc, job, _forwarded_spellings(job))
    finally:
        if listener is not None:
            listener.close()
        if proxy is not None:
            await proxy.close()
        await asyncio.to_thread(shutil.rmtree, outer, True)


async def _start_bwrap(
    argv: Sequence[str],
    job: JobOptions,
    env: Mapping[str, str],
    scratch: str,
    readonly: Sequence[Path],
    egress_dir: str,
) -> asyncio.subprocess.Process:
    binds = _binds(job.get("writable", ()), readonly, egress_dir)
    if (cwd := job.get("cwd")) is not None:
        binds += ["--chdir", str(cwd)]
    fd = _seccomp_fd()
    try:
        return await asyncio.create_subprocess_exec(
            *oom_argv(),
            *_prlimit_argv(),
            *_bwrap_argv(argv, scratch=scratch, binds=binds, fd=fd),
            env=env,
            pass_fds=(fd,),
            **_pipes(job),
        )
    finally:
        os.close(fd)


def _relay_listener() -> socket.socket:
    """The relay's listening socket on a free loopback port, bound here so the job's
    environment can name the port: on macOS the job shares the host's network stack,
    so no fixed port is free for it."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(4096)  # the kernel caps it at kern.ipc.somaxconn
    except OSError:
        listener.close()
        raise
    return listener


async def _start_seatbelt(
    argv: Sequence[str],
    job: JobOptions,
    env: Mapping[str, str],
    scratch: str,
    readonly: Sequence[Path],
    listener: socket.socket | None,
    network: tuple[int, str] | None,
) -> asyncio.subprocess.Process:
    """The job under its Seatbelt profile, in `cwd` or else its scratch directory. A
    network job (`network` = the relay's port, the proxy's socket) may connect to those
    two alone, and reads the relay script and the proxy's directory."""
    writable = [*job.get("writable", ()), Path(scratch)]
    if network is not None:
        readonly = [*readonly, Path(network[1]).parent, _RELAY_SCRIPT]
    profile = _seatbelt_profile(writable, readonly, network)
    return await asyncio.create_subprocess_exec(
        *_seatbelt_argv(argv, profile),
        env=env,
        cwd=job.get("cwd") or scratch,
        pass_fds=(listener.fileno(),) if listener is not None else (),
        **_pipes(job),
    )


def _pipes(job: JobOptions) -> dict[str, Any]:
    """The child's stdio, and its own session so a kill reaches its whole tree."""
    pipe = asyncio.subprocess.PIPE
    stdin = pipe if job.get("stdin") is not None else asyncio.subprocess.DEVNULL
    stderr = asyncio.subprocess.STDOUT if job.get("merge_stderr") else pipe
    return {"stdin": stdin, "stdout": pipe, "stderr": stderr, "start_new_session": True}


async def _result(
    proc: asyncio.subprocess.Process, job: JobOptions, secrets: Sequence[bytes]
) -> JobResult:
    """Wait for the job with its output bounded, never cutting it inside one of
    `secrets`. On the timeout, a cancellation or an error the whole process group is
    killed and reaped."""
    try:
        out, err = await asyncio.wait_for(
            _talk_and_wait(proc, job, secrets), timeout=job["timeout_s"]
        )
    except BaseException:
        await _kill_group(proc)
        raise
    if out is None:
        logger.warning("repository job killed: stdout passed %d bytes", _STDOUT_LIMIT)
        reason = f"loom: job killed, its stdout passed {_STDOUT_LIMIT} bytes\n"
        return JobResult(-signal.SIGKILL, b"", err + reason.encode())
    return JobResult(proc.returncode or 0, out, err)


async def _talk_and_wait(
    proc: asyncio.subprocess.Process, job: JobOptions, secrets: Sequence[bytes]
) -> tuple[bytes | None, bytes]:
    """Output to EOF, then the exit: a job that closes its pipes and keeps
    running is still inside the deadline."""
    keep_stdout = job.get("keep_stdout", False)
    done = await _talk(proc, job.get("stdin"), keep_stdout=keep_stdout, secrets=secrets)
    await proc.wait()
    return done


async def _talk(
    proc: asyncio.subprocess.Process,
    stdin: bytes | None,
    *,
    keep_stdout: bool,
    secrets: Sequence[bytes],
) -> tuple[bytes | None, bytes]:
    """Feed stdin and read stdout and stderr to EOF, each into a bounded buffer.
    stdout is None when it passed _STDOUT_LIMIT (the job was killed then)."""
    feed = None
    if stdin is not None and proc.stdin is not None:
        feed = asyncio.create_task(_feed(proc.stdin, stdin))
    errs = (
        asyncio.create_task(_read(proc, proc.stderr, keep_all=False, secrets=secrets))
        if proc.stderr
        else None
    )
    tasks = [task for task in (feed, errs) if task is not None]
    try:
        assert proc.stdout is not None
        out = await _read(proc, proc.stdout, keep_all=keep_stdout, secrets=secrets)
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        # a reader still pending would race `_kill_group`'s drain of the same pipe
        await asyncio.gather(*tasks, return_exceptions=True)
    return out, (errs.result() or b"") if errs else b""


async def _feed(pipe: asyncio.StreamWriter, data: bytes) -> None:
    with contextlib.suppress(BrokenPipeError, ConnectionResetError):
        pipe.write(data)
        await pipe.drain()
    pipe.close()


async def _read(
    proc: asyncio.subprocess.Process,
    stream: asyncio.StreamReader,
    *,
    keep_all: bool,
    secrets: Sequence[bytes],
) -> bytes | None:
    """A stream to EOF: with `keep_all` all of it, else only its last _TAIL_BYTES
    (`_cut`). A `keep_all` stream past _STDOUT_LIMIT kills the job and gives None; the
    rest is read and dropped, as asyncio's wait() waits for the pipes to close."""
    buf = bytearray()
    overflowed = False
    while chunk := await stream.read(_READ_CHUNK):
        if overflowed:
            continue
        buf += chunk
        if keep_all and len(buf) > _STDOUT_LIMIT:
            overflowed = True
            buf.clear()
            _signal_group(proc)
        elif not keep_all and len(buf) > _TAIL_BYTES:
            if secrets:  # a long run of copies takes time: off the event loop
                await asyncio.to_thread(_cut, buf, secrets)
            else:
                del buf[: len(buf) - _TAIL_BYTES]
    return None if overflowed else bytes(buf)


def _cut(buf: bytearray, secrets: Sequence[bytes]) -> None:
    """Drop all but the last _TAIL_BYTES of `buf`, and with them the rest of any of
    `secrets` the cut would split: the part left at the head would match no spelling
    when the output is masked."""
    cut = len(buf) - _TAIL_BYTES
    moved = True
    while moved:
        moved = False
        for secret in secrets:
            # the last copy that starts before the cut and ends after it
            at = buf.rfind(secret, max(0, cut - len(secret) + 1), cut + len(secret) - 1)
            if 0 <= at < cut:
                cut, moved = at + len(secret), True
    del buf[:cut]


def _signal_group(proc: asyncio.subprocess.Process) -> None:
    """SIGKILL the job's process group (it runs in its own session)."""
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(proc.pid, signal.SIGKILL)
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()


async def _kill_group(proc: asyncio.subprocess.Process) -> None:
    """Kill the job and reap it. Its pipes are drained first: a reader that
    stopped mid-flood leaves the pipe paused, and wait() needs it closed. Pipes
    still open after _REAP_GRACE_S are closed on our side."""
    _signal_group(proc)
    try:
        await asyncio.wait_for(_drain_and_wait(proc), _REAP_GRACE_S)
    except TimeoutError:
        logger.warning("repository job %d: a process outside its group holds its output", proc.pid)
        # asyncio has no public way to drop a child's pipes; close() is what wait() waits on
        proc._transport.close()  # type: ignore[attr-defined]
        await proc.wait()


async def _drain_and_wait(proc: asyncio.subprocess.Process) -> None:
    for stream in (proc.stdout, proc.stderr):
        if stream is not None:
            while await stream.read(_READ_CHUNK):
                pass
    await proc.wait()


class SandboxRequiredError(RuntimeError):
    """A repository job refused: LOOM_CODE_SANDBOX_REQUIRED is set and this host
    cannot run the sandbox."""


async def run_job(argv: Sequence[str], **job: Unpack[JobOptions]) -> JobResult:
    """A repository job: inside the sandbox when the host has one, else a plain
    child process with the same environment, timeout and process-group kill,
    unless LOOM_CODE_SANDBOX_REQUIRED says to refuse instead. Without the
    sandbox a process that left the job's session (setsid) is not killed, and
    while it holds the job's output the job ends as a timeout.

    Network git (`network_git`) under LOOM_CODE_GIT_PROXY_URL runs here, as a plain
    process, with the proxy and its credentials in a copy of the environment
    (`git_proxy.job_env`) and the password taken out of what git says; GitProxyRefused
    when it cannot go through the proxy. A plain network job has no egress proxy to check
    its hosts, so it passes the outbound host check before it starts
    (`_plain_egress_refusal`): EgressRefused with one of `state.EGRESS_REFUSALS` when
    that refuses.

    On either path the values in `forwarded` are masked in the job's output, once and
    in a worker thread, before a tier logs it, keeps it in the entry's tier-health record
    or puts it in an error; when one of them is too short to mask, the job's output
    is withheld whole (`_withheld`). stdout as printed stays in the result for the
    tiers' failure classification alone (`JobResult.printed`)."""
    if sandbox_available():
        done = await run_sandboxed(argv, **job)
    else:
        done = await _run_plain(argv, **job)
    forwarded = _forwarded_spellings(job)
    if not forwarded:
        return done
    if not all(map(output_mask.maskable, job.get("forwarded", ()))):
        return _withheld(done)
    return await asyncio.to_thread(_mask_forwarded, done, forwarded)


def _withheld(done: JobResult) -> JobResult:
    """`done` with each stream that printed anything read as FORWARDED_WITHHELD. A value
    of one or two bytes inside longer base64 text cannot be masked, and any output can
    hold such text, so no part of it is shown. stdout as printed is kept for the tiers'
    failure classification, which gives out only a kind or FORWARDED_WITHHELD."""
    stdout = FORWARDED_WITHHELD if done.stdout else b""
    stderr = FORWARDED_WITHHELD if done.stderr else b""
    printed = output_mask.Unmasked(done.stdout, withheld=stdout)
    return JobResult(done.returncode, stdout, stderr, printed)


def _mask_forwarded(done: JobResult, forwarded: Sequence[bytes]) -> JobResult:
    """`done` with the spellings in `forwarded` masked in stdout and stderr, one pass
    each (`output_mask.redact` is not idempotent), and stdout as printed kept for the
    tiers' failure classification."""
    printed = output_mask.Unmasked.masking(done.stdout, forwarded, FORWARDED_MASK)
    stderr = output_mask.redact(done.stderr, forwarded, FORWARDED_MASK)
    return JobResult(done.returncode, printed.masked(), stderr, printed)


def _forwarded_spellings(job: JobOptions) -> tuple[bytes, ...]:
    """Every spelling of the job's `forwarded` values, longest first."""
    forms = {form for value in job.get("forwarded", ()) for form in output_mask.spellings(value)}
    return tuple(sorted(forms, key=len, reverse=True))


def _plain_egress_refusal(job: JobOptions) -> str:
    """Why `job` may not reach the network as a plain process, '' when it may. No egress
    proxy sees its connections: a git job's remote passes `egress_check` before git
    starts, and a network job that names no remote (a harness, a submodule update) has no
    host to check, so enforce refuses it. A fixed sentence: the caller records it where
    the entry's viewers read it, and the check's observers have the host."""
    if not job.get("network", False):
        return ""
    host = remote_host(job["network_git"].remote) if "network_git" in job else ""
    if host:
        return EGRESS_REMOTE_REFUSAL if hosts.egress_check(host) else ""
    return UNCHECKED_NETWORK_REFUSAL if settings.outbound_hosts_mode == "enforce" else ""


async def _run_plain(argv: Sequence[str], **job: Unpack[JobOptions]) -> JobResult:
    """`run_job` without the sandbox, unless LOOM_CODE_SANDBOX_REQUIRED or the outbound
    host check refuses it."""
    if settings.code_sandbox_required:
        raise SandboxRequiredError(SANDBOX_REQUIRED_REFUSAL)
    if refused := _plain_egress_refusal(job):
        raise EgressRefused(refused)
    env = dict(job["env"])
    secrets: tuple[bytes, ...] = ()
    if "network_git" in job and git_proxy.configured():
        env, secrets = await git_proxy.job_env(env, job["network_git"])
    proc = await asyncio.create_subprocess_exec(
        *oom_argv(), *argv, env=env, cwd=job.get("cwd"), **_pipes(job)
    )
    done = await _result(proc, job, (*secrets, *_forwarded_spellings(job)))
    # Stdout the caller parses is the remote's refs, which git never mixes its own
    # words into: masking a ref that happens to spell the password would corrupt it.
    parsed = job.get("keep_stdout", False) and not job.get("merge_stderr", False)
    return await asyncio.to_thread(_masked, done, secrets, git_proxy.REDACTED, parsed_stdout=parsed)


def _masked(
    done: JobResult, secrets: Sequence[bytes], mask: bytes, *, parsed_stdout: bool
) -> JobResult:
    """`done` with every spelling in `secrets` replaced by `mask`; stdout left as it
    is when `parsed_stdout`."""
    if not secrets:
        return done
    stdout = done.stdout if parsed_stdout else output_mask.redact(done.stdout, secrets, mask)
    return JobResult(done.returncode, stdout, output_mask.redact(done.stderr, secrets, mask))


__all__ = [
    "FORWARDED_MASK",
    "FORWARDED_WITHHELD",
    "RELAY_URL",
    "JobOptions",
    "JobResult",
    "SandboxRequiredError",
    "in_data",
    "layout_refusal",
    "mount_refusal",
    "oom_argv",
    "run_job",
    "run_sandboxed",
    "sandbox_available",
    "sandbox_state",
    "seccomp_filter",
    "tool_mounts",
]
