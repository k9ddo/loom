"""The repository-job sandbox's pieces that need no bubblewrap: the seccomp
program, the mounts a job gets, and the fallback when the host has no sandbox.
Linux's sandbox on any host (macOS's Seatbelt one: test_repo_job_seatbelt.py)."""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from server.code.app.index import bootstrap, gitrepo, sandbox
from server.code.app.index.output_mask import Unmasked
from tests.fixtures.bpf import run_bpf
from tests.unit.code_fixtures import ample_disk_space, git_config, repo_config

EPERM = sandbox.SECCOMP_RET_ERRNO_EPERM
KILL = sandbox.SECCOMP_RET_KILL_PROCESS
ALLOW = sandbox.SECCOMP_RET_ALLOW


@pytest.fixture(autouse=True)
def _bwrap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sandbox, "_SEATBELT", False)


@pytest.mark.parametrize(("machine", "column"), [("x86_64", 0), ("aarch64", 1)])
def test_seccomp_refuses_each_denied_syscall_and_allows_the_rest(machine: str, column: int) -> None:
    program = sandbox.seccomp_filter(machine)
    arch = sandbox._AUDIT_ARCH[machine]
    for name, numbers in sandbox._DENIED_SYSCALLS.items():
        assert run_bpf(program, arch, numbers[column]) == EPERM, name
    # read, write, openat, clone, execve stay allowed
    allowed = {"x86_64": (0, 1, 257, 56, 59), "aarch64": (63, 64, 56, 220, 221)}[machine]
    for nr in allowed:
        assert run_bpf(program, arch, nr) == ALLOW


@pytest.mark.parametrize(
    ("machine", "clone", "clone3"), [("x86_64", 56, 435), ("aarch64", 220, 435)]
)
def test_seccomp_refuses_a_clone_into_a_new_user_namespace(
    machine: str, clone: int, clone3: int
) -> None:
    """unshare is denied, so clone(CLONE_NEWUSER) must be too; clone3's flags are
    out of seccomp's reach, so it reports ENOSYS and glibc falls back to clone."""
    program = sandbox.seccomp_filter(machine)
    arch = sandbox._AUDIT_ARCH[machine]
    fork_flags = 0x01200011  # CLONE_CHILD_SETTID | CLONE_CHILD_CLEARTID | SIGCHLD
    assert run_bpf(program, arch, clone, fork_flags) == ALLOW
    assert run_bpf(program, arch, clone, fork_flags | sandbox.CLONE_NEWUSER) == EPERM
    assert run_bpf(program, arch, clone3) == sandbox.SECCOMP_RET_ERRNO_ENOSYS


def test_seccomp_kills_another_architecture_and_x32_calls() -> None:
    program = sandbox.seccomp_filter("x86_64")
    i386 = 0x40000003
    assert run_bpf(program, i386, 26) == KILL  # ptrace by its i386 number
    x32_unshare = 0x40000000 | 272
    assert run_bpf(program, sandbox._AUDIT_ARCH["x86_64"], x32_unshare) == EPERM


def test_seccomp_names_the_syscalls_the_plan_lists() -> None:
    assert set(sandbox._DENIED_SYSCALLS) == {
        "ptrace", "mount", "umount2", "pivot_root", "unshare", "setns", "keyctl",
        "add_key", "request_key", "bpf", "perf_event_open", "kexec_load", "init_module",
        "finit_module", "delete_module", "userfaultfd", "open_by_handle_at",
        "process_vm_readv", "process_vm_writev",
    }  # fmt: skip


def test_bwrap_isolates_every_namespace_and_drops_capabilities(monkeypatch) -> None:
    monkeypatch.setattr(sandbox, "_disable_userns", True)
    argv = sandbox._bwrap_argv(["true"], scratch="/tmp/s", binds=[], fd=7)
    for flag in (
        "--unshare-user",
        "--unshare-pid",
        "--unshare-net",
        "--unshare-ipc",
        "--unshare-uts",
        "--die-with-parent",
        "--new-session",
        "--disable-userns",
    ):
        assert flag in argv
    assert argv[argv.index("--cap-drop") + 1] == "ALL"
    assert argv[argv.index("--seccomp") + 1] == "7"
    assert argv[argv.index("--bind") + 1 : argv.index("--bind") + 3] == ["/tmp/s", "/tmp"]
    assert argv[-2:] == ["--", "true"]
    mounted = {argv[i + 1] for i, a in enumerate(argv) if a in ("--ro-bind", "--bind")}
    assert not any(m.startswith(("/home", "/root", "/var/run", "/run")) for m in mounted)
    assert "/etc" not in mounted and "/etc/shadow" not in mounted


def test_a_read_only_path_inside_a_writable_one_stays_read_only(tmp_path: Path) -> None:
    checkout = tmp_path / "checkout"
    binds = sandbox._binds([checkout], [checkout / ".git"], "")
    assert binds == ["--bind", str(checkout), str(checkout)] + [
        "--ro-bind",
        str(checkout / ".git"),
        str(checkout / ".git"),
    ]


def test_a_writable_checkout_under_a_read_only_parent_stays_writable(tmp_path: Path) -> None:
    """bwrap mounts in order: a read-only parent after the checkout would hide it."""
    checkout = tmp_path / "tools" / "repos" / "checkout"
    binds = sandbox._binds([checkout], [tmp_path / "tools", checkout / ".git"], "")
    assert binds == [
        *("--ro-bind", str(tmp_path / "tools"), str(tmp_path / "tools")),
        *("--bind", str(checkout), str(checkout)),
        *("--ro-bind", str(checkout / ".git"), str(checkout / ".git")),
    ]


@pytest.fixture
def loom_dirs(tmp_path: Path, monkeypatch) -> Path:
    """A server run from `tmp_path` with the default data settings."""
    from server.settings import settings

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("LOOM_ENV_FILE", str(tmp_path / "srv" / ".env"))
    for field in ("code_repos_root", "code_scip_checkout_dir"):
        monkeypatch.setattr(settings, field, type(settings).model_fields[field].default)
    for d in ("var/bin", "var/code_repos/self", "home/bin", "srv/bin", "opt/x/bin"):
        (tmp_path / d).mkdir(parents=True)
    (tmp_path / "var/bin/scip-clang").write_text("")
    (tmp_path / "srv/.env").write_text("")
    return tmp_path


def test_a_toolchain_is_never_mounted_with_loom_data(loom_dirs: Path) -> None:
    root = loom_dirs
    # the default scip-clang is mounted as that one file, never var/ or var/bin
    assert sandbox.tool_mounts(root / "var/bin/scip-clang") == [root / "var/bin/scip-clang"]
    assert sandbox.tool_mounts(root / "var/bin") == []
    assert sandbox.tool_mounts(root / "var/code_repos/self/checkout-x/node_modules/.bin") == []
    assert sandbox.tool_mounts(root / "home/bin") == []
    # srv/ holds the env file: only its bin directory is mounted
    assert sandbox.tool_mounts(root / "srv/bin") == [root / "srv/bin"]
    assert sandbox.tool_mounts(root / "srv/.env") == []
    assert sandbox.tool_mounts(root / "opt/x/bin") == [root / "opt/x"]
    assert sandbox.tool_mounts(root / "opt/x/bin" / ".." / ".." / "..") == []


def test_toolchains_on_path_are_mounted_but_nothing_under_the_server_home(
    tmp_path: Path, monkeypatch
) -> None:
    home = tmp_path / "home"
    tools = tmp_path / "opt" / "node" / "bin"
    for d in (home / ".local" / "bin", tools):
        d.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    paths = sandbox._readonly_paths({"PATH": f"{home}/.local/bin:{tools}:/usr/bin"}, [])
    assert tools.parent in paths  # a bin directory's parent: node's lib sits beside it
    assert not any(p.is_relative_to(home) for p in paths)
    assert Path(sys.prefix).absolute() in paths or Path(sys.prefix).is_relative_to("/usr")


def test_network_jobs_reach_the_relay_only() -> None:
    env = {"YARN_HTTP_PROXY": "", "YARN_HTTPS_PROXY": ""}
    sock = f"{sandbox._EGRESS_INSIDE}/proxy.sock"
    sandbox._network_env(env, sandbox.RELAY_URL, sandbox._RELAY_INSIDE, sock, "/tmp/home")
    assert env["HTTPS_PROXY"] == env["https_proxy"] == sandbox.RELAY_URL
    assert env["YARN_HTTP_PROXY"] == env["YARN_HTTPS_PROXY"] == sandbox.RELAY_URL
    assert git_config(env)["http.proxy"] == sandbox.RELAY_URL
    assert "ProxyCommand=" in env["GIT_SSH_COMMAND"]
    assert "connect %h %p" in env["GIT_SSH_COMMAND"]


@pytest.mark.skipif(sys.platform != "linux", reason="the sandbox is Linux-only")
async def test_the_relay_is_given_the_live_idle_timeout(monkeypatch, tmp_path) -> None:
    from server.settings import settings

    monkeypatch.setattr(sandbox, "_available", True)
    monkeypatch.setattr(settings, "code_egress_idle_timeout_s", 42.0)
    seen: list[str] = []

    async def capture(*argv, **_kw):
        seen.extend(argv)
        raise OSError("not started")

    monkeypatch.setattr(sandbox.asyncio, "create_subprocess_exec", capture)
    with pytest.raises(OSError, match="not started"):
        await sandbox.run_sandboxed(
            ["true"], env={"PATH": "/usr/bin:/bin"}, timeout_s=5, cwd=tmp_path, network=True
        )
    serve = seen.index("serve")
    assert seen[serve + 2 : serve + 5] == [f"{sandbox._EGRESS_INSIDE}/proxy.sock", "42.0", "--"]


async def test_without_the_sandbox_a_job_runs_as_a_plain_child(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    done = await sandbox.run_job(
        ["sh", "-c", "echo $ONLY; echo err >&2"],
        env={"PATH": "/usr/bin:/bin", "ONLY": "given"},
        timeout_s=10,
        cwd=tmp_path,
    )
    assert (done.returncode, done.stdout, done.stderr) == (0, b"given\n", b"err\n")


async def test_a_job_past_its_timeout_is_killed(monkeypatch) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    with pytest.raises(TimeoutError):
        await sandbox.run_job(["sleep", "30"], env={"PATH": "/usr/bin:/bin"}, timeout_s=0.2)


async def test_a_detached_process_holding_stdout_does_not_outlast_the_timeout(
    monkeypatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(sandbox, "_REAP_GRACE_S", 0.3)
    pidfile = tmp_path / "pid"
    loop = asyncio.get_running_loop()
    started = loop.time()
    try:
        with pytest.raises(TimeoutError):
            await sandbox.run_job(
                ["sh", "-c", f"setsid sleep 30 & echo $! > {pidfile}; echo hi; sleep 30"],
                env={"PATH": "/usr/bin:/bin"},
                timeout_s=0.2,
            )
        assert loop.time() - started < 5
    finally:
        # outside the sandbox nothing kills a process that left the session
        with contextlib.suppress(OSError, ValueError):
            os.kill(int(pidfile.read_text()), signal.SIGKILL)


def test_the_probe_says_no_without_bwrap(monkeypatch) -> None:
    monkeypatch.setattr(sandbox.shutil, "which", lambda _name: None)
    assert sandbox._probe() is False


def test_prlimit_sets_the_rlimits_in_front_of_bwrap_and_nproc_inside(monkeypatch) -> None:
    """No Python runs between fork and exec (preexec_fn can deadlock a threaded
    server). Memory is RLIMIT_DATA: node reserves far more address space than
    RLIMIT_AS would allow."""
    from server.settings import settings

    monkeypatch.setattr(settings, "code_sandbox_cpu_seconds", 60)
    monkeypatch.setattr(settings, "code_sandbox_memory_mb", 1)
    monkeypatch.setattr(settings, "code_sandbox_max_pids", 64)
    monkeypatch.setattr(settings, "code_sandbox_max_file_mb", 2)
    monkeypatch.setattr(sandbox.shutil, "which", lambda name: f"/usr/bin/{name}")
    assert sandbox._prlimit_argv() == [
        "/usr/bin/prlimit",
        "--cpu=60:60",
        "--data=1048576:1048576",
        "--fsize=2097152:2097152",
        "--",
    ]
    # RLIMIT_NPROC inside bwrap's user namespace: there it counts only the job's tasks.
    argv = sandbox._bwrap_argv(["true"], scratch="/tmp/s", binds=[], fd=7)
    assert argv[-5:] == ["--", "/usr/bin/prlimit", "--nproc=64:64", "--", "true"]


_SYSCTL_REFUSED = b"bwrap: sysctl user.max_user_namespaces = 1: Permission denied"


@pytest.mark.parametrize(
    ("help_text", "stderr", "available", "tried"),
    [
        # An AppArmor profile may refuse the sysctl write --disable-userns makes;
        # the seccomp filter still refuses the job new user namespaces.
        ("--disable-userns", {True: _SYSCTL_REFUSED}, True, [True, False]),
        ("--disable-userns", {}, True, [True]),
        ("--disable-userns", {True: _SYSCTL_REFUSED, False: b"bwrap: x"}, False, [True, False]),
        # any other failure is not the flag's: no retry
        ("--disable-userns", {True: b"bwrap: mount: Permission denied"}, False, [True]),
        ("--unshare-user", {}, True, [False]),
    ],
)
def test_the_probe_retries_without_disable_userns_when_the_sysctl_is_refused(
    monkeypatch, help_text: str, stderr: dict[bool, bytes], available: bool, tried: list[bool]
) -> None:
    monkeypatch.setattr(sandbox.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(sandbox.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(
        sandbox.subprocess,
        "run",
        lambda *a, **k: subprocess.CompletedProcess(a, 0, stdout=f"  {help_text}  ..."),
    )
    runs = []

    def job():
        runs.append(sandbox._disable_userns)
        err = stderr.get(sandbox._disable_userns, b"")
        return subprocess.CompletedProcess([], int(bool(err)), b"", err)

    monkeypatch.setattr(sandbox, "_probe_job", job)
    monkeypatch.setattr(sandbox, "_disable_userns", False)
    assert sandbox._probe() is available
    assert runs == tried and sandbox._disable_userns is tried[-1]


def test_the_probe_says_no_without_prlimit(monkeypatch) -> None:
    monkeypatch.setattr(sandbox.shutil, "which", lambda name: None if name == "prlimit" else name)
    assert sandbox._probe() is False


CHOOM = ["/usr/bin/choom", "-n", "1000", "--"]


def _spawns(monkeypatch: pytest.MonkeyPatch, *, run: bool) -> list[list[str]]:
    """The argv of each job started; with `run` the job runs, else its start fails."""
    real = asyncio.create_subprocess_exec
    seen: list[list[str]] = []

    async def spawn(*argv, **kw):
        seen.append(list(argv))
        if not run:
            raise OSError("not started")
        return await real(*argv, **kw)

    monkeypatch.setattr(sandbox.asyncio, "create_subprocess_exec", spawn)
    return seen


@pytest.mark.skipif(sys.platform != "linux", reason="the sandbox is Linux-only")
async def test_choom_starts_a_sandboxed_job_in_front_of_prlimit(monkeypatch, tmp_path) -> None:
    """The score is set before the job's first instruction, so every process it
    forks inherits it: no write after the spawn, which would race that fork."""
    from server.settings import settings

    monkeypatch.setattr(settings, "code_sandbox_cpu_seconds", 60)
    monkeypatch.setattr(sandbox, "_available", True)
    monkeypatch.setattr(sandbox.shutil, "which", lambda name: f"/usr/bin/{name}")
    seen = _spawns(monkeypatch, run=False)
    with pytest.raises(OSError, match="not started"):
        await sandbox.run_sandboxed(
            ["true"], env={"PATH": "/usr/bin:/bin"}, timeout_s=5, cwd=tmp_path
        )
    assert seen[0][:6] == [*CHOOM, "/usr/bin/prlimit", "--cpu=60:60"]


@pytest.mark.parametrize(("linux", "prefix"), [(True, CHOOM), (False, [])])
async def test_without_the_sandbox_choom_starts_the_job_on_linux(
    monkeypatch, linux: bool, prefix: list[str]
) -> None:
    monkeypatch.setattr(sandbox, "_LINUX", linux)
    monkeypatch.setattr(sandbox.shutil, "which", lambda name: f"/usr/bin/{name}")
    seen = _spawns(monkeypatch, run=False)
    with pytest.raises(OSError, match="not started"):
        await sandbox.run_job(["true"], env={"PATH": "/usr/bin:/bin"}, timeout_s=5)
    assert seen == [[*prefix, "true"]]


async def test_without_choom_jobs_run_at_the_servers_score_after_one_warning(
    monkeypatch, caplog
) -> None:
    monkeypatch.setattr(sandbox, "_LINUX", True)
    monkeypatch.setattr(sandbox.shutil, "which", lambda _name: None)
    seen = _spawns(monkeypatch, run=True)
    for _ in range(2):
        done = await sandbox.run_job(["true"], env={"PATH": "/usr/bin:/bin"}, timeout_s=10)
        assert done.returncode == 0
    assert seen == [["true"], ["true"]]
    warned = [r for r in caplog.records if "choom not on PATH" in r.getMessage()]
    assert len(warned) == 1 and warned[0].levelname == "WARNING"


def test_the_probe_needs_no_choom(monkeypatch) -> None:
    monkeypatch.setattr(
        sandbox.shutil, "which", lambda name: None if name == "choom" else f"/usr/bin/{name}"
    )
    monkeypatch.setattr(sandbox.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(
        sandbox.subprocess, "run", lambda *a, **k: subprocess.CompletedProcess(a, 0, stdout="")
    )
    monkeypatch.setattr(sandbox, "_probe_job", lambda: subprocess.CompletedProcess([], 0, b"", b""))
    monkeypatch.setattr(sandbox, "_disable_userns", False)
    assert sandbox._probe() is True


def _own_score() -> str:
    return Path("/proc/self/oom_score_adj").read_text()


@pytest.mark.skipif(
    sys.platform != "linux" or not shutil.which("choom"), reason="choom sets the score on Linux"
)
async def test_a_plain_job_and_what_it_forks_start_at_oom_score_1000(monkeypatch) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    own = _own_score()
    script = "cat /proc/self/oom_score_adj; sh -c 'cat /proc/self/oom_score_adj'"
    done = await sandbox.run_job(["sh", "-c", script], env={"PATH": "/usr/bin:/bin"}, timeout_s=10)
    assert (done.returncode, done.stdout) == (0, b"1000\n1000\n")
    assert _own_score() == own


def test_a_relative_or_home_holding_path_entry_mounts_nothing(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "home" / "loom"
    home.mkdir(parents=True)
    (tmp_path / "home" / "bin").mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(tmp_path)
    paths = sandbox._readonly_paths({"PATH": f".:bin:{tmp_path}/home/bin:/usr/bin"}, [home])
    # `.` is the server's cwd; /home/bin's tool root /home holds HOME
    assert tmp_path not in paths and tmp_path / "home" not in paths
    assert home not in paths


def test_without_the_sandbox_the_ingest_pass_skips_self_registered_network_entries(
    monkeypatch,
) -> None:
    from types import SimpleNamespace

    from server.code.app.index import compiler_tier, ingest_pass
    from server.code.app.index.pass_budget import CodeIngestResult

    entries = [
        SimpleNamespace(org="o", namespace=ns, repo="acme/a", source=source, git_remote=remote)
        for ns, source, remote in [
            ("operator-net", "config", "https://github.com/a/b.git"),
            ("self-net", "registry", "https://evil.example:8123/a.git"),
            ("self-ssh", "registry", "git@evil.example:a/b.git"),
            ("self-local", "registry", "/srv/mirrors/a.git"),
        ]
    ]
    monkeypatch.setattr(sandbox, "_available", False)
    result = CodeIngestResult()
    kept = ingest_pass._without_unsandboxed(entries, result)
    assert [c.namespace for c in kept] == ["operator-net", "self-local"]
    assert result.note == f"self-ssh: {compiler_tier.UNSANDBOXED_NETWORK_SKIP}"
    monkeypatch.setattr(sandbox, "_available", True)
    assert ingest_pass._without_unsandboxed(entries, CodeIngestResult()) == entries


def test_the_git_waiver_lets_only_the_git_callers_reach_a_self_registered_network_entry(
    monkeypatch,
) -> None:
    """LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED keeps a self-registered network entry
    in the ingest pass and lets a history read clone and fetch it. A compiler tier
    asks without `git_only` and keeps its skip, and LOOM_CODE_SANDBOX_REQUIRED
    still refuses every entry."""
    from types import SimpleNamespace

    from server.code.app.index import bootstrap, compiler_tier, ingest_pass
    from server.code.app.index.pass_budget import CodeIngestResult
    from server.settings import settings

    network, local = (
        SimpleNamespace(
            org="o", namespace=ns, repo="acme/widgets", source="registry", git_remote=remote
        )
        for ns, remote in [
            ("self-net", "https://git.example:8443/acme/widgets.git"),
            ("self-local", "/srv/mirrors/widgets.git"),
        ]
    )
    monkeypatch.setattr(sandbox, "_available", False)
    assert bootstrap.network_refusal(network) == compiler_tier.UNSANDBOXED_NETWORK_SKIP
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", True)
    result = CodeIngestResult()
    assert ingest_pass._without_unsandboxed([network, local], result) == [network, local]
    assert result.note == ""
    assert bootstrap.network_refusal(network) == ""
    tier = compiler_tier.unsandboxed_skip(network, "code_scip_py_delta")
    assert tier == compiler_tier.UNSANDBOXED_TIER_SKIP
    build = compiler_tier.unsandboxed_skip(network, "scip-full", runs_repo_code=True)
    assert build == compiler_tier.UNSANDBOXED_SKIP
    # a local mirror's entry is as without the setting: static tiers, no build tier
    assert compiler_tier.unsandboxed_skip(local, "code_scip_py_delta") == ""
    assert compiler_tier.unsandboxed_skip(local, "code_scip_delta", runs_repo_code=True)
    monkeypatch.setattr(settings, "code_sandbox_required", True)
    assert ingest_pass._without_unsandboxed([network, local], CodeIngestResult()) == []
    assert bootstrap.network_refusal(network) == compiler_tier.SANDBOX_REQUIRED_SKIP


def test_the_git_waiver_loads_only_where_platform_admins_alone_name_a_remote() -> None:
    """Without the sandbox nothing vets the host a git job connects to, so the waiver
    is refused at load unless only platform admins name a remote: without the
    platform-admin rule, and in each mode that admits a request without a principal.
    It is refused beside LOOM_CODE_SANDBOX_REQUIRED too, which lets no job run as a
    plain process."""
    from server.settings import Settings

    with pytest.raises(ValueError, match="needs LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY"):
        Settings(code_self_service_git_unsandboxed=True)
    for field, value in (
        ("auth_required", False),
        ("identity_provider", "single-user"),
        ("mcp_auth_mode", "open"),
    ):
        with pytest.raises(ValueError, match="needs authentication on every transport"):
            Settings(
                code_self_service_git_unsandboxed=True,
                code_self_service_platform_admin_only=True,
                **{field: value},
            )
    # MCP discovery without a bearer is no call: `tools/call` still needs one.
    Settings(
        code_self_service_git_unsandboxed=True,
        code_self_service_platform_admin_only=True,
        mcp_auth_mode="discovery_only",
    )
    with pytest.raises(ValueError, match="contradicts LOOM_CODE_SANDBOX_REQUIRED"):
        Settings(
            code_self_service_git_unsandboxed=True,
            code_self_service_platform_admin_only=True,
            code_sandbox_required=True,
        )
    both = Settings(
        code_self_service_git_unsandboxed=True, code_self_service_platform_admin_only=True
    )
    assert both.code_self_service_git_unsandboxed and both.code_self_service_platform_admin_only
    # The platform-admin rule stands alone, with the sandbox required or not.
    Settings(code_self_service_platform_admin_only=True, code_sandbox_required=True)


async def test_a_required_sandbox_skips_every_entry_before_any_fetch(
    tmp_path: Path, monkeypatch
) -> None:
    """Two entries sharing a mirror would be fetched once in prefetch_mirrors;
    with the sandbox required and missing, the pass skips them first instead of
    the fetch's SandboxRequiredError ending the pass."""
    from server.code.app.index import compiler_tier, gitrepo, ingest_pass, pass_fetch
    from server.code.app.index.pass_budget import CodeIngestResult
    from server.settings import settings

    mirror = tmp_path / "shared.git"
    mirror.mkdir()
    entries = [
        repo_config(
            namespace=ns,
            git_dir=str(mirror),
            git_remote="https://github.com/a/b.git",
            git_branch=branch,
        )
        for ns, branch in [("code-main", "main"), ("code-rel", "release")]
    ]
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(settings, "code_sandbox_required", True)
    fetched = []

    async def fetch_many(*a, **k):
        fetched.append(a)

    monkeypatch.setattr(gitrepo, "fetch_many", fetch_many)
    result = CodeIngestResult()
    kept = ingest_pass._without_unsandboxed(entries, result)
    assert kept == [] and result.note.endswith(compiler_tier.SANDBOX_REQUIRED_SKIP)
    assert await pass_fetch.prefetch_mirrors(kept, result) == 0 and fetched == []
    # the operator entries are skipped too, not only self-registered ones
    assert compiler_tier.unsandboxed_skip(entries[0], "code_scip_delta", runs_repo_code=True)


async def test_a_refused_clone_records_an_error_stage(tmp_path: Path, monkeypatch) -> None:
    from unittest.mock import AsyncMock

    from server.code.app.index import bootstrap
    from server.settings import settings

    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(settings, "code_sandbox_required", True)
    cfg = repo_config(git_dir=str(tmp_path / "m.git"), git_remote=str(tmp_path / "src.git"))
    repo = AsyncMock()
    repo.get_state.return_value = ""  # not indexed yet: the card shows the stage
    assert await bootstrap.clone_if_missing(cfg, repo) is False
    stage = repo.set_state.await_args_list[-1]
    assert stage.args[2:4] == (bootstrap.STAGE_KEY, "error")
    assert "LOOM_CODE_SANDBOX_REQUIRED" in stage.kwargs["detail"]


async def test_a_parsed_stdout_past_its_limit_kills_the_job(monkeypatch) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(sandbox, "_STDOUT_LIMIT", 4096)
    done = await sandbox.run_job(
        ["sh", "-c", "head -c 1000000 /dev/zero; sleep 30"],
        env={"PATH": "/usr/bin:/bin"},
        timeout_s=20,
        keep_stdout=True,
    )
    assert done.returncode != 0 and done.stdout == b""
    assert b"stdout passed 4096 bytes" in done.stderr


async def test_diagnostic_output_keeps_a_bounded_tail(monkeypatch) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(sandbox, "_TAIL_BYTES", 100)
    flood = "head -c 1000000 /dev/zero | tr '\\0' x"
    done = await sandbox.run_job(
        ["sh", "-c", f"{flood}; echo out-end; {flood} >&2; echo err-end >&2"],
        env={"PATH": "/usr/bin:/bin"},
        timeout_s=20,
    )
    assert done.returncode == 0
    assert len(done.stdout) == 100 and done.stdout.endswith(b"out-end\n")
    assert len(done.stderr) == 100 and done.stderr.endswith(b"err-end\n")


async def test_stdin_reaches_the_job_and_stdout_is_kept_whole(monkeypatch) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(sandbox, "_TAIL_BYTES", 10)
    payload = b"refs/heads/main\n" * 1000
    done = await sandbox.run_job(
        ["cat"], env={"PATH": "/usr/bin:/bin"}, timeout_s=10, stdin=payload, keep_stdout=True
    )
    assert (done.returncode, done.stdout) == (0, payload)


def test_loom_data_inside_a_mounted_python_prefix_is_hidden(tmp_path: Path, monkeypatch) -> None:
    """Checkouts, the env file and var/ under the server's python prefix: each mount that
    shows them is followed by an empty one over them; the job's own checkout inside
    the checkout directory is still mounted after it."""
    from server.settings import settings

    prefix = tmp_path / "py"
    for d in ("checkouts/b", "var", "bin"):
        (prefix / d).mkdir(parents=True)
    (prefix / ".env").write_text("SECRET=1")
    monkeypatch.chdir(prefix)
    monkeypatch.setattr(sys, "prefix", str(prefix))
    monkeypatch.setattr(sys, "base_prefix", str(prefix))
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(prefix / "checkouts"))
    monkeypatch.setenv("LOOM_ENV_FILE", str(prefix / ".env"))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    checkout = prefix / "checkouts" / "b"
    readonly = sandbox._readonly_paths({"PATH": "/usr/bin"}, [])
    assert prefix in readonly
    argv = sandbox._binds([checkout], readonly, "")

    def at(*args: str) -> int:
        return next(i for i in range(len(argv)) if argv[i : i + len(args)] == list(args))

    shown = at("--ro-bind", str(prefix), str(prefix))
    assert shown < at("--tmpfs", str(prefix / "checkouts")) < at("--bind", str(checkout))
    assert shown < at("--tmpfs", str(prefix / "var"))
    assert shown < at("--ro-bind", "/dev/null", str(prefix / ".env"))
    assert str(prefix / "bin") not in argv


def test_a_path_holding_no_loom_data_gets_no_cover(tmp_path: Path, monkeypatch) -> None:
    tools = tmp_path / "tools"
    tools.mkdir()
    monkeypatch.chdir(tmp_path)
    assert sandbox._hidden([str(tools), "/usr"], [tools]) == []


def test_a_read_only_prefix_is_mounted_without_its_var(tmp_path: Path, monkeypatch) -> None:
    """A toolchain's prefix (Homebrew's, whose bin/ is on PATH) is mounted whole, and an
    empty mount after it covers the var/ its services keep their data in."""
    prefix = tmp_path / "brew"
    for d in ("bin", "etc", "var/postgresql@17"):
        (prefix / d).mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    argv = sandbox._binds([], sandbox.tool_mounts(prefix / "bin"), "")
    shown = argv.index(str(prefix))
    assert argv[shown - 1 : shown + 2] == ["--ro-bind", str(prefix), str(prefix)]
    assert argv[argv.index("--tmpfs", shown) + 1] == str(prefix / "var")
    assert str(prefix / "etc") not in argv


@pytest.mark.parametrize("where", ["checkouts", "checkouts/py"])
def test_a_python_prefix_that_is_or_sits_in_loom_data_is_refused(
    where: str, tmp_path: Path, monkeypatch
) -> None:
    from server.settings import settings

    (tmp_path / "checkouts" / "py").mkdir(parents=True)
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(tmp_path / "checkouts"))
    monkeypatch.setattr(sys, "prefix", str(tmp_path / where))
    with pytest.raises(PermissionError):
        sandbox._readonly_paths({"PATH": "/usr/bin"}, [])


def test_a_system_path_inside_loom_data_is_refused(tmp_path: Path, monkeypatch) -> None:
    from server.settings import settings

    (tmp_path / "checkouts" / "usr").mkdir(parents=True)
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(tmp_path / "checkouts"))
    monkeypatch.setattr(sandbox, "_SYSTEM_PATHS", (str(tmp_path / "checkouts" / "usr"),))
    with pytest.raises(PermissionError):
        sandbox._readonly_paths({"PATH": "/usr/bin"}, [])


async def test_a_job_that_closes_its_output_still_dies_at_its_timeout(monkeypatch) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(TimeoutError):
        await sandbox.run_job(
            ["sh", "-c", "exec 1>&- 2>&-; sleep 30"], env={"PATH": "/usr/bin:/bin"}, timeout_s=0.3
        )
    assert loop.time() - started < 5


@pytest.mark.parametrize("spawn_delay_s", [0.0, 0.4])
async def test_cancelling_a_job_that_closed_its_output_kills_and_reaps_it(
    monkeypatch, spawn_delay_s: float
) -> None:
    monkeypatch.setattr(sandbox, "_available", False)
    output_closed = asyncio.Event()
    pids: list[int] = []
    real_exec = asyncio.create_subprocess_exec

    async def spy(*args, **kwargs):
        await asyncio.sleep(spawn_delay_s)
        proc = await real_exec(*args, **kwargs)
        pids.append(proc.pid)
        try:
            assert proc.stdout is not None and proc.stderr is not None
            assert await proc.stdout.read() == b""
            assert await proc.stderr.read() == b""
            output_closed.set()
        finally:
            if not output_closed.is_set():
                await sandbox._kill_group(proc)
        return proc

    monkeypatch.setattr(sandbox.asyncio, "create_subprocess_exec", spy)
    job = asyncio.ensure_future(
        sandbox.run_job(
            ["sh", "-c", "exec 1>&- 2>&-; sleep 30"], env={"PATH": "/usr/bin:/bin"}, timeout_s=30
        )
    )
    try:
        # EOF proves both outputs closed before cancellation reaches the child.
        async with asyncio.timeout(5):
            await output_closed.wait()
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
        with pytest.raises(ProcessLookupError):  # killed and reaped: no such pid any more
            os.kill(pids[0], 0)
    finally:
        if not job.done():
            job.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await job


def test_a_refused_layout_is_a_health_problem(tmp_path: Path, monkeypatch) -> None:
    from server.observability.problems import HealthState, collect_problems
    from server.settings import settings

    (tmp_path / "checkouts").mkdir()
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(tmp_path / "checkouts"))
    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    assert sandbox.layout_refusal() == ""
    monkeypatch.setattr(sys, "prefix", str(tmp_path / "checkouts"))
    refusal = sandbox.layout_refusal()
    assert "inside Loom's data" in refusal
    problems = collect_problems(
        settings, HealthState(repo_sandbox=True, repo_sandbox_refusal=refusal)
    )
    assert [p.code for p in problems if p.code.startswith("repo_")] == [
        "repo_sandbox_layout_refused"
    ]


def _layout_codes(monkeypatch, tmp_path: Path, probed, bwrap_on_path: bool, macos=False):
    from server.observability import problems as problems_mod
    from server.observability.problems import HealthState, collect_problems
    from server.settings import settings

    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    monkeypatch.setattr(problems_mod, "_SEATBELT_HOST", macos)
    found = "/usr/bin/bwrap" if bwrap_on_path else None
    monkeypatch.setattr(problems_mod.shutil, "which", lambda name: found)
    state = HealthState(repo_sandbox=probed, repo_sandbox_refusal="sandbox: /x is inside")
    return [(p.code, p.severity) for p in collect_problems(settings, state) if "sandbox" in p.code]


def test_a_refused_layout_before_the_probe_is_an_error_only_with_bwrap(
    tmp_path: Path, monkeypatch
) -> None:
    error = [("repo_sandbox_layout_refused", "error")]
    warn = [("repo_sandbox_layout_refused", "warn")]
    assert _layout_codes(monkeypatch, tmp_path, None, bwrap_on_path=True) == error
    # No bwrap: jobs will run unsandboxed and succeed, so health is not degraded.
    assert _layout_codes(monkeypatch, tmp_path, None, bwrap_on_path=False) == warn
    assert _layout_codes(monkeypatch, tmp_path, True, bwrap_on_path=False) == error
    # macOS has its sandbox without bwrap: there jobs will fail.
    assert _layout_codes(monkeypatch, tmp_path, None, bwrap_on_path=False, macos=True) == error


def test_the_layout_check_and_the_mount_refusal_read_one_list(tmp_path: Path, monkeypatch) -> None:
    from server.settings import settings

    (tmp_path / "checkouts").mkdir()
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(tmp_path / "checkouts"))
    monkeypatch.setattr(sandbox, "_own_mounts", lambda: [tmp_path / "checkouts"])
    assert "inside Loom's data" in sandbox.layout_refusal()
    with pytest.raises(PermissionError):
        sandbox._readonly_paths({"PATH": "/usr/bin"}, [])


async def test_a_required_sandbox_refuses_the_job_instead_of_running_it_plain(
    tmp_path: Path, monkeypatch
) -> None:
    from server.settings import settings

    monkeypatch.setattr(sandbox, "_available", False)
    marker = tmp_path / "ran"
    argv = ["sh", "-c", f"touch {marker}"]
    env = {"PATH": "/usr/bin:/bin"}
    monkeypatch.setattr(settings, "code_sandbox_required", True)
    with pytest.raises(sandbox.SandboxRequiredError, match="LOOM_CODE_SANDBOX_REQUIRED"):
        await sandbox.run_job(argv, env=env, timeout_s=10)
    assert not marker.exists()
    monkeypatch.setattr(settings, "code_sandbox_required", False)
    assert (await sandbox.run_job(argv, env=env, timeout_s=10)).returncode == 0
    assert marker.exists()


@pytest.mark.parametrize(("required", "severity"), [(True, "error"), (False, "warn")])
def test_a_missing_sandbox_is_an_error_only_when_required(
    monkeypatch, required: bool, severity: str
) -> None:
    from server.observability.problems import HealthState, collect_problems
    from server.settings import settings

    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    monkeypatch.setattr(settings, "code_sandbox_required", required)
    problems = collect_problems(settings, HealthState(repo_sandbox=False))
    assert [(p.code, p.severity) for p in problems if p.code == "repo_jobs_unsandboxed"] == [
        ("repo_jobs_unsandboxed", severity)
    ]


def test_the_missing_sandbox_warning_says_what_the_git_waiver_changes(monkeypatch) -> None:
    """Health keeps the warning with LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED: git then
    reaches remotes nothing vets. Its text stops saying that self-registered
    repositories are neither added nor fetched."""
    from server.observability.problems import HealthState, Problem, collect_problems
    from server.settings import settings

    def warning() -> Problem:
        problems = collect_problems(settings, HealthState(repo_sandbox=False))
        (found,) = [p for p in problems if p.code == "repo_jobs_unsandboxed"]
        return found

    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    refusing = warning()
    assert refusing.severity == "warn"
    assert "are not cloned or fetched" in refusing.message
    assert "adding one from the page is refused" in refusing.message
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", True)
    waived = warning()
    assert (waived.severity, waived.fix) == ("warn", refusing.fix)
    assert "LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED" in waived.message
    assert "no compiler tier" in waived.message and "plain processes" in waived.message
    assert "not cloned or fetched" not in waived.message and "refused" not in waived.message


def _tiers(monkeypatch, on: str | None = None) -> None:
    """Every compiler tier switched off, but `on`."""
    from server.observability.problems import COMPILER_TIER_SWITCHES
    from server.settings import settings

    for switch in COMPILER_TIER_SWITCHES:
        monkeypatch.setattr(settings, switch, switch == on)


@pytest.mark.parametrize(
    ("waived", "proxy", "tier_on", "severity"),
    [
        (True, "http://proxy.example:3128", None, "info"),
        # Each condition alone keeps the warning: git that reaches remotes directly, a
        # deployment whose self-registered repositories are not fetched, and any tier
        # whose jobs would run here.
        (True, "", None, "warn"),
        (False, "http://proxy.example:3128", None, "warn"),
        (True, "http://proxy.example:3128", "code_scip_delta_enabled", "warn"),
        (True, "http://proxy.example:3128", "code_scip_ts_delta_enabled", "warn"),
        (True, "http://proxy.example:3128", "code_scip_py_delta_enabled", "warn"),
        (True, "http://proxy.example:3128", "code_scip_go_delta_enabled", "warn"),
        (True, "http://proxy.example:3128", "code_scip_jvm_delta_enabled", "warn"),
        (True, "http://proxy.example:3128", "code_scip_full_enabled", "warn"),
    ],
)
def test_the_missing_sandbox_is_info_where_proxied_git_is_the_only_background_job(
    monkeypatch, waived: bool, proxy: str, tier_on: str | None, severity: str
) -> None:
    """With the git waiver, the operator's proxy and every compiler-tier worker off, the
    only repository jobs a background worker runs are git jobs that connect to the
    proxy, and the dashboard's banner does not carry the report. The report still names
    the build `loom code scip-full` runs by hand, which no switch stops."""
    from server.observability.problems import HealthState, collect_problems
    from server.settings import settings

    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", waived)
    monkeypatch.setattr(settings, "code_git_proxy_url", proxy)
    _tiers(monkeypatch, tier_on)
    problems = collect_problems(settings, HealthState(repo_sandbox=False))
    (found,) = [p for p in problems if p.code == "repo_jobs_unsandboxed"]
    assert found.severity == severity
    if severity == "info":
        assert "LOOM_CODE_GIT_PROXY_URL" in found.message
        assert "no background job" in found.message
        assert "`loom code scip-full`, run by hand, still runs" in found.message
        assert "no egress proxy" not in found.message
        assert "execute repository code" not in found.message


def test_a_required_sandbox_is_an_error_whatever_else_is_set(monkeypatch) -> None:
    from server.observability.problems import HealthState, collect_problems
    from server.settings import settings

    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    monkeypatch.setattr(settings, "code_sandbox_required", True)
    monkeypatch.setattr(settings, "code_git_proxy_url", "http://proxy.example:3128")
    _tiers(monkeypatch)
    problems = collect_problems(settings, HealthState(repo_sandbox=False))
    (found,) = [p for p in problems if p.code == "repo_jobs_unsandboxed"]
    assert found.severity == "error"


def test_the_tier_switches_are_those_of_the_workers_that_run_a_compiler_tier() -> None:
    """A new tier worker joins the list, or its jobs would run behind an `info` and on
    the chart's web pods (`scripts/gates/helm_compiler_tiers.py`). A tier worker is one
    whose module runs the compiler-tier pass."""
    from importlib.util import find_spec

    from server.observability.problems import COMPILER_TIER_SWITCHES
    from server.workers.registry import _WORKERS

    def runs_a_tier(module: str) -> bool:
        spec = find_spec(module)
        assert spec is not None and spec.origin is not None
        return "compiler_tier import" in Path(spec.origin).read_text()

    tiers = {row.enabled for row in _WORKERS if runs_a_tier(row.module)}
    assert tiers == set(COMPILER_TIER_SWITCHES)


@pytest.mark.parametrize(
    ("proxy", "sandboxed", "reported"),
    [
        ("http://proxy.example:3128", True, True),
        ("http://proxy.example:3128", False, False),
        ("http://proxy.example:3128", None, False),  # not probed yet: unknown, not a guess
        ("", True, False),
    ],
)
def test_a_git_proxy_on_a_host_that_runs_the_sandbox_is_a_health_error(
    monkeypatch, proxy: str, sandboxed: bool | None, reported: bool
) -> None:
    """The sandbox's network does not go through the operator's proxy, so network git
    is refused there (`run_sandboxed`) and health says why."""
    from server.observability.problems import HealthState, collect_problems, derive_status
    from server.settings import settings

    monkeypatch.setattr(settings, "code_git_proxy_url", proxy)
    problems = collect_problems(settings, HealthState(repo_sandbox=sandboxed))
    found = [p for p in problems if p.code == "repo_git_proxy_sandboxed"]
    assert [p.severity for p in found] == (["error"] if reported else [])
    if reported:
        assert "LOOM_CODE_GIT_PROXY_URL" in found[0].message
        assert derive_status(True, found) == "degraded"


@pytest.mark.parametrize(("required", "rc", "ran"), [(True, 1, False), (False, 1, True)])
async def test_scip_full_runs_its_harness_as_a_gated_repository_job(
    tmp_path: Path, monkeypatch, required: bool, rc: int, ran: bool
) -> None:
    """The weekly full pass runs the repository's CMake: through run_harness
    (the sandbox), and not at all where the sandbox is required and missing."""
    import argparse
    from unittest.mock import AsyncMock

    from server.cli import code_scip
    from server.code.app.index import compiler_tier, scip_full
    from server.code.store import index as store_index
    from server.settings import settings

    for d in ("checkout", "bare.git"):
        (tmp_path / d).mkdir()
    (tmp_path / "scip-clang").touch()
    monkeypatch.setattr(settings, "code_scip_clang_path", str(tmp_path / "scip-clang"))
    monkeypatch.setattr(settings, "code_sandbox_required", required)
    monkeypatch.setattr(sandbox, "_available", False)
    repo = AsyncMock()
    repo.get_state.return_value = "a" * 40
    monkeypatch.setattr(store_index, "CodeRepo", lambda: repo)
    monkeypatch.setattr(scip_full, "move_checkout", AsyncMock())
    ample_disk_space(monkeypatch)
    harness = AsyncMock(return_value=(1, "harness output\n", Unmasked(b"harness output\n")))
    monkeypatch.setattr(compiler_tier, "run_harness", harness)
    cfg = repo_config(
        git_dir=str(tmp_path / "bare.git"), scip_checkout_dir=str(tmp_path / "checkout")
    )
    args = argparse.Namespace(checkout="", jobs=0, apply_delta="", keep_delta="")
    assert await code_scip._scip_full_locked(args, "o", "code-x", cfg) == rc
    assert harness.await_count == int(ran)
    if ran:
        assert harness.await_args.args[2] == ["--full", "", "-"]


@pytest.mark.asyncio
async def test_scip_full_runs_in_the_clang_tree_when_clang_is_an_extra_tier(
    tmp_path: Path, monkeypatch
) -> None:
    import argparse
    from unittest.mock import AsyncMock

    from server.cli import code_scip
    from server.code.app.index import compiler_tier, scip_full
    from server.code.store import index as store_index
    from server.settings import settings

    for d in ("checkout", "checkout.clang", "bare.git"):
        (tmp_path / d).mkdir()
    (tmp_path / "scip-clang").touch()
    monkeypatch.setattr(settings, "code_scip_clang_path", str(tmp_path / "scip-clang"))
    monkeypatch.setattr(sandbox, "_available", True)
    repo = AsyncMock()
    repo.get_state.return_value = "a" * 40
    monkeypatch.setattr(store_index, "CodeRepo", lambda: repo)
    monkeypatch.setattr(scip_full, "move_checkout", AsyncMock())
    ample_disk_space(monkeypatch)
    harness = AsyncMock(return_value=(1, "harness output\n", Unmasked(b"harness output\n")))
    monkeypatch.setattr(compiler_tier, "run_harness", harness)
    cfg = repo_config(
        git_dir=str(tmp_path / "bare.git"),
        scip_checkout_dir=str(tmp_path / "checkout"),
        scip_producer="python",
        scip_extra_producers=("clang",),
    )
    args = argparse.Namespace(checkout="", jobs=0, apply_delta="", keep_delta="")
    await code_scip._scip_full_locked(args, "o", "code-x", cfg)
    assert harness.await_args.args[1] == (tmp_path / "checkout.clang").resolve()


@pytest.mark.asyncio
async def test_scip_full_moves_its_checkout_as_sandboxed_jobs(tmp_path: Path, monkeypatch) -> None:
    """The fetch reads the bare clone, which the sandbox mounts only when named,
    and the submodule pins come from the network with the repository's token, so
    a private submodule of the repository's owner is fetched."""
    from server.code.app.index import compiler_tier, scip_full

    calls: list[tuple[tuple[str, ...], dict]] = []

    async def _git(cwd: Path, *args: str, **kw: object) -> None:
        calls.append((args, kw))

    monkeypatch.setattr(compiler_tier, "git", _git)
    bare = tmp_path / "bare.git"
    cfg = repo_config(
        github_token="ghs_test",
        git_remote="https://github.com/o/private",
        git_proxy_identity="acme.widgets-indexer",
    )
    await scip_full.move_checkout(tmp_path / "checkout", bare, "a" * 40, cfg)
    fetch, _checkout, *steps = calls
    assert fetch[0][0] == "fetch" and fetch[1]["local_remote"] == bare
    assert "token" not in fetch[1]
    # the URLs are synced from the target's .gitmodules, locally, before each update
    assert [a[:2] for a, _ in steps] == [("submodule", "sync"), ("submodule", "update")] * 2
    assert not any(kw.get("network") or kw.get("token") for a, kw in steps if a[1] == "sync")
    submodules = steps[-1]
    assert submodules[1]["network"] is True and submodules[1]["retries"] == 1
    assert submodules[1]["token"] == "ghs_test"
    assert submodules[1]["remote"] == "https://github.com/o/private"
    assert submodules[1]["proxy_identity"] == "acme.widgets-indexer"


@pytest.mark.asyncio
async def test_a_networked_compiler_tier_git_authenticates_to_the_repository_owner(
    tmp_path: Path, monkeypatch
) -> None:
    """`git(..., token=, remote=)` hands the job the token as an extraheader for the
    remote's owner, never in argv; without a token the job carries no credential."""
    from server.code.app.index import compiler_tier

    envs: list[dict[str, str]] = []
    argvs: list[list[str]] = []

    async def _run_job(argv: list[str], **kw: object) -> sandbox.JobResult:
        argvs.append(argv)
        envs.append(kw["env"])  # type: ignore[arg-type]
        return sandbox.JobResult(0, b"", b"")

    monkeypatch.setattr(compiler_tier, "run_job", _run_job)
    args = ("submodule", "update", "--init")
    await compiler_tier.git(
        tmp_path, *args, network=True, token="ghs_test", remote="https://github.com/o/r"
    )
    await compiler_tier.git(tmp_path, *args, network=True)
    with_token, without = envs
    header = git_config(with_token)["http.https://github.com/o/.extraheader"]
    assert header.startswith("AUTHORIZATION: basic ")
    assert not any("ghs_test" in a for a in argvs[0])
    assert not any(k.endswith(".extraheader") for k in git_config(without))


@pytest.mark.asyncio
async def test_a_local_remote_entry_keeps_the_file_transport_off_its_submodules(
    tmp_path: Path, monkeypatch
) -> None:
    """An entry whose remote is a local mirror path must not open `file://`
    `.gitmodules` URLs to its networked submodule update."""
    from server.code.app.index import compiler_tier

    envs: list[dict[str, str]] = []

    async def _run_job(argv: list[str], **kw: object) -> sandbox.JobResult:
        envs.append(kw["env"])  # type: ignore[arg-type]
        return sandbox.JobResult(0, b"", b"")

    monkeypatch.setattr(compiler_tier, "run_job", _run_job)
    await compiler_tier.git(tmp_path, "submodule", "update", network=True, remote="/srv/m.git")
    await compiler_tier.git(
        tmp_path, "submodule", "update", network=True, token="t", remote="/srv/m.git"
    )
    for env in envs:
        assert "protocol.file.allow" not in git_config(env)


@pytest.mark.asyncio
async def test_a_scip_full_harness_timeout_is_reported_as_one(tmp_path: Path, monkeypatch) -> None:

    from server.code.app.index import compiler_tier, scip_full, tier_health

    async def _timed_out(*_a: object, **_k: object) -> tuple[int, str, Unmasked]:
        raise tier_health.ToolOutputError("harness timed out after 21600s")

    monkeypatch.setattr(compiler_tier, "run_harness", _timed_out)
    rc, out, printed = await scip_full.run_full_harness(
        tmp_path, tmp_path / "scip-clang", tmp_path / "delta.json", cfg=repo_config(), timeout_s=1
    )
    assert rc == 124
    assert "timed out after 21600s" in out  # the tier's own words, kept for its fix
    assert printed.kind("harness exit 124: ", chars=2000) == "timeout"


@pytest.mark.asyncio
async def test_a_scip_full_harness_error_gives_its_kind_and_logs_its_text(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    from server.code.app.index import compiler_tier, scip_full

    async def _stopped(*_a: object, **_k: object) -> tuple[int, str, Unmasked]:
        raise RuntimeError("no sandbox: /srv/loom-secret-path/bwrap missing")

    monkeypatch.setattr(compiler_tier, "run_harness", _stopped)
    with caplog.at_level("WARNING", logger="loom.code_index.scip_full"):
        rc, out, printed = await scip_full.run_full_harness(
            tmp_path,
            tmp_path / "scip-clang",
            tmp_path / "delta.json",
            cfg=repo_config(),
            timeout_s=1,
        )
    assert rc == 124
    assert out == "RuntimeError"
    assert "loom-secret-path" not in out + printed.masked().decode()
    assert printed.masked() == b"RuntimeError"
    assert "loom-secret-path" in caplog.text  # the operator log keeps the original


@pytest.mark.asyncio
async def test_scip_full_hands_the_sandbox_an_absolute_checkout(
    tmp_path: Path, monkeypatch
) -> None:
    """A relative --checkout names a directory from the caller's working
    directory, which bwrap leaves: every path the job gets is absolute."""
    import argparse
    from unittest.mock import AsyncMock

    from server.cli import code_scip
    from server.code.app.index import compiler_tier, scip_full
    from server.code.store import index as store_index
    from server.settings import settings

    for d in ("checkout", "bare.git", "elsewhere"):
        (tmp_path / d).mkdir()
    (tmp_path / "scip-clang").touch()
    monkeypatch.chdir(tmp_path / "elsewhere")
    monkeypatch.setattr(settings, "code_scip_clang_path", str(tmp_path / "scip-clang"))
    monkeypatch.setattr(settings, "code_sandbox_required", False)
    monkeypatch.setattr(sandbox, "_available", False)
    repo = AsyncMock()
    repo.get_state.return_value = "a" * 40
    monkeypatch.setattr(store_index, "CodeRepo", lambda: repo)
    move = AsyncMock()
    monkeypatch.setattr(scip_full, "move_checkout", move)
    ample_disk_space(monkeypatch)
    harness = AsyncMock(return_value=(1, "", Unmasked(b"")))
    monkeypatch.setattr(compiler_tier, "run_harness", harness)
    cfg = repo_config(git_dir=str(tmp_path / "bare.git"), scip_checkout_dir="")
    args = argparse.Namespace(checkout="../checkout", jobs=0, apply_delta="", keep_delta="")
    await code_scip._scip_full_locked(args, "o", "code-x", cfg)
    checkout = (tmp_path / "checkout").resolve()
    assert move.await_args.args[0] == checkout
    assert harness.await_args.args[1] == checkout


@pytest.mark.parametrize(
    ("remote", "named"),
    [
        ("mirror.git", "{cwd}/mirror.git"),
        ("../up/x.git", "{parent}/up/x.git"),
        ("file:///abs/x.git", "file:///abs/x.git"),
        ("file://rel/x.git", "file://rel/x.git"),
        ("/abs/x.git", "/abs/x.git"),
        ("https://github.com/o/r.git", "https://github.com/o/r.git"),
        ("git@github.com:o/r.git", "git@github.com:o/r.git"),
    ],
)
def test_a_job_names_a_local_remote_by_its_absolute_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, remote: str, named: str
) -> None:
    monkeypatch.chdir(tmp_path)
    expected = named.format(cwd=tmp_path, parent=tmp_path.parent)
    assert gitrepo.job_remote(remote) == expected
    if gitrepo.is_local_remote(remote):
        assert gitrepo.remote_access(remote)["readonly"] == [Path(expected.removeprefix("file://"))]


@pytest.mark.parametrize(
    ("remote", "mounted"),
    [
        ("{work}/src/team/widgets", "{work}/src"),
        ("file://{work}/src/team/widgets", "{work}/src"),
        ("{work}/src", "{work}/src"),
        ("{work}/src/deep/widgets.git", "{work}/src/deep"),  # the longest listed directory
        # under no listed directory: the path itself
        ("{work}/src-old/widgets", "{work}/src-old/widgets"),
        ("/srv/mirrors/widgets.git", "/srv/mirrors/widgets.git"),
        ("file:///srv/mirrors/widgets.git", "/srv/mirrors/widgets.git"),
        # under a listed directory that is not there, which no job mounts: the path itself
        ("{work}/gone/widgets", "{work}/gone/widgets"),
    ],
)
def test_a_job_mounts_the_listed_directory_that_holds_a_local_remote(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, remote: str, mounted: str
) -> None:
    """Fails when a job reading a path under a directory LOOM_CODE_LOCAL_ROOTS lists
    mounts the path itself: a link put at the path after it was admitted would then be
    mounted through, out of the listed directory. It mounts the listed directory, the
    longest that holds the path, and nothing else of the host; a path under no listed
    directory, or under one no job mounts, is mounted itself, and no remote job has
    the network."""
    from server.settings import settings

    base = Path(os.path.realpath(tmp_path))
    work = base / "work"
    (work / "src" / "deep").mkdir(parents=True)
    (base / "home").mkdir()
    monkeypatch.setenv("HOME", str(base / "home"))
    remote, mounted = remote.format(work=work), mounted.format(work=work)
    monkeypatch.setattr(settings, "code_local_roots", f"{work}/src,{work}/src/deep,{work}/gone")
    assert gitrepo.remote_access(remote) == {"readonly": [Path(mounted)]}
    monkeypatch.setattr(settings, "code_local_roots", "")
    assert gitrepo.remote_access(remote) == {"readonly": [Path(remote.removeprefix("file://"))]}


def test_a_read_of_a_local_remote_asks_git_to_fetch_no_missing_object() -> None:
    """Fails when the environment of a job that reads a path lacks GIT_NO_LAZY_FETCH=1:
    the repository at the path has a config of its own, which can name a remote for its
    missing objects. A network remote's job does not carry it."""
    for remote in ("/srv/mirrors/widgets.git", "file:///srv/mirrors/widgets.git", "mirror.git"):
        assert gitrepo.auth_env("", remote)["GIT_NO_LAZY_FETCH"] == "1", remote
    for remote in ("https://github.com/o/r.git", "git@github.com:o/r.git"):
        assert "GIT_NO_LAZY_FETCH" not in gitrepo.auth_env("", remote), remote
    assert "GIT_NO_LAZY_FETCH" not in gitrepo.auth_env()


def test_a_path_no_job_mounts_is_told_why(tmp_path: Path, monkeypatch) -> None:
    """Fails when `mount_refusal` and the mounts of a job disagree: the server's HOME
    and each directory above it, a path of the host's system and a path that is not
    there are refused, each with its kind, and are the paths `_readonly_paths` leaves
    out; a directory under HOME and one beside it are mounted."""
    home = tmp_path / "home" / "loom"
    (home / "src").mkdir(parents=True)
    (tmp_path / "work").mkdir()
    monkeypatch.setenv("HOME", str(home))
    kinds = {
        home: "home",
        home.parent: "home",
        Path("/"): "home",
        Path("/usr"): "system",
        Path("/usr/share"): "system",
        tmp_path / "absent": "missing",
        home / "src": "",
        tmp_path / "work": "",
    }
    for path, kind in kinds.items():
        assert sandbox.mount_refusal(path) == kind, path
    mounted = sandbox._readonly_paths({"PATH": ""}, list(kinds))
    for path, kind in kinds.items():
        assert (path in mounted) is (kind == ""), path


def test_a_path_in_loom_data_is_told_from_one_beside_it(tmp_path: Path, monkeypatch) -> None:
    """Fails when `in_data` misses a mirror, a checkout or the directories that hold
    them, in any spelling, or names a path beside them: it is the test the mounts Loom
    adds on its own are refused by."""
    from server.settings import settings

    for d in ("repos/acme/widgets.git", "checkouts/acme", "beside"):
        (tmp_path / d).mkdir(parents=True)
    (tmp_path / "link").symlink_to(tmp_path / "repos" / "acme")
    monkeypatch.setattr(settings, "code_repos_root", str(tmp_path / "repos"))
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(tmp_path / "checkouts"))
    for inside in ("repos", "repos/acme/widgets.git", "checkouts/acme", "repos/absent", "link"):
        assert sandbox.in_data(tmp_path / inside), inside
    for outside in ("beside", "repos-old", "."):
        assert not sandbox.in_data(tmp_path / outside), outside
    with pytest.raises(PermissionError, match="is inside Loom's data"):
        sandbox._refuse_in_data([tmp_path / "beside", tmp_path / "link"])
    sandbox._refuse_in_data([tmp_path / "beside"])


async def test_relative_mirror_and_remote_reach_the_job_absolute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A macOS job runs in its scratch directory: every path it is given is absolute,
    as the paths it may read and write are."""
    jobs: list[tuple[list[str], dict[str, Any]]] = []

    async def run_job(argv: list[str], **kw: Any) -> sandbox.JobResult:
        jobs.append((argv, kw))
        return sandbox.JobResult(0, b"", b"")

    monkeypatch.setattr(sandbox, "run_job", run_job)
    monkeypatch.chdir(tmp_path)
    await gitrepo.fetch("mirror.git", "source", "main")
    cfg = repo_config(git_dir="clone.git", git_remote="source")
    assert await bootstrap.clone_mirror(cfg) == ""
    (fetch_argv, fetch_kw), (clone_argv, clone_kw) = jobs
    assert fetch_argv[fetch_argv.index("--git-dir") + 1] == str(tmp_path / "mirror.git")
    assert str(tmp_path / "source") in fetch_argv and "source" not in fetch_argv
    assert fetch_kw["writable"] == [tmp_path / "mirror.git"]
    assert str(tmp_path / "source") in clone_argv
    assert Path(clone_argv[-1]).is_absolute() and clone_kw["writable"] == [Path(clone_argv[-1])]
    assert fetch_kw["readonly"] == clone_kw["readonly"] == [tmp_path / "source"]
