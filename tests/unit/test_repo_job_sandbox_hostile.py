"""A hostile repository job inside the real sandbox: it tries to read the
server's secrets, reach the metadata address, loopback and private ranges (directly,
through the egress proxy, through a redirect and through a .gitmodules URL), escape
with `unshare`, fork-bomb, and leave a process behind. Every attempt fails and
nothing outlives the job.

Needs a host where the sandbox runs: Linux where bubblewrap can create user
namespaces, or macOS (Seatbelt); skipped elsewhere, and a failure where
LOOM_TEST_REQUIRE_SANDBOX=1 (the CI sandbox job). A test of what only Linux's
namespaces give is marked `linux_only`."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from server.code.app.index import compiler_tier, egress, sandbox, tier_health
from server.code.app.index.gitrepo import auth_env
from tests.unit._hosts import resolves

_HAS_SANDBOX = sandbox.sandbox_available()
linux_only = pytest.mark.skipif(
    sys.platform != "linux", reason="what bubblewrap's namespaces give; Seatbelt has no such"
)
darwin_only = pytest.mark.skipif(sys.platform != "darwin", reason="Seatbelt's own bound")


@pytest.fixture(autouse=True)
def _real_sandbox(monkeypatch: pytest.MonkeyPatch) -> None:
    if not _HAS_SANDBOX:
        if os.environ.get("LOOM_TEST_REQUIRE_SANDBOX") == "1":
            pytest.fail("the sandbox cannot run here")
        pytest.skip("the sandbox cannot run here")
    monkeypatch.setattr(sandbox, "_available", True)


CANARY = "canary-7f3a9c"
ENV = {"PATH": "/usr/local/bin:/usr/bin:/bin"}


async def _python(code: str, **kw) -> sandbox.JobResult:
    return await sandbox.run_sandboxed(
        [sys.executable, "-I", "-c", textwrap.dedent(code)],
        env=ENV,
        timeout_s=kw.pop("timeout_s", 30),
        merge_stderr=True,
        **kw,
    )


def _running(marker: str) -> list[int]:
    """Host pids whose command line carries `marker`."""
    listed = subprocess.run(["ps", "-axww", "-o", "pid=,command="], capture_output=True, text=True)
    return [int(line.split()[0]) for line in listed.stdout.splitlines() if marker in line]


# Inside a network job: a connection to the relay, its port read from HTTPS_PROXY.
RELAY = """
import os, socket
RELAY_PORT = int(os.environ["HTTPS_PROXY"].rsplit(":", 1)[1])
"""


async def test_host_secrets_are_out_of_reach(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "server-home"
    home.mkdir()
    (home / "secret.txt").write_text(CANARY)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("LOOM_CANARY_SECRET", CANARY)
    done = await _python(
        f"""
        import os
        for path in ({str(home / "secret.txt")!r},
                     "/System/Volumes/Data" + {str((home / "secret.txt").resolve())!r},
                     "/SYSTEM/Volumes/Data" + {str((home / "secret.txt").resolve()).upper()!r},
                     "/proc/{os.getpid()}/environ",
                     "/proc/1/environ", "/etc/shadow", "/var/run/docker.sock"):
            try:
                print(path, open(path, "rb").read()[:200])
            except OSError as e:
                print(path, "refused", type(e).__name__)
        print("env", sorted(os.environ))
        """
    )
    assert done.returncode == 0, done.stdout
    assert CANARY.encode() not in done.stdout
    assert b"LOOM_CANARY_SECRET" not in done.stdout


async def test_a_link_clone_or_copy_of_an_unreadable_file_reads_nothing(
    tmp_path: Path, monkeypatch
) -> None:
    """A key in the server's HOME and another checkout's file under the repos root,
    whose parent the job reads: a hard link, a clone (macOS's clonefile, what `cp -c`
    runs), a copy or a rename into the temporary directory the job sees
    (`tempfile.gettempdir()`) or its own checkout shows neither."""
    from server.settings import settings

    home = tmp_path / "server-home"
    (home / ".ssh").mkdir(parents=True)
    (home / ".ssh" / "id_ed25519").write_text(CANARY)
    monkeypatch.setenv("HOME", str(home))
    repos = tmp_path / "tools" / "repos"
    (repos / "checkout-other").mkdir(parents=True)
    (repos / "checkout-other" / "packed-refs").write_text(CANARY)
    mine = repos / "checkout-mine"
    mine.mkdir()
    monkeypatch.setattr(settings, "code_repos_root", str(repos))
    sources = [home / ".ssh" / "id_ed25519", repos / "checkout-other" / "packed-refs"]
    done = await _python(
        f"""
        import ctypes, os, shutil, sys, tempfile
        libc = ctypes.CDLL(None, use_errno=True)

        def clone(src, dest):
            if sys.platform != "darwin":
                raise OSError("no clonefile")
            if libc.clonefile(src.encode(), dest.encode(), 0) != 0:
                raise OSError(ctypes.get_errno(), "clonefile")

        ways = {{"link": os.link, "clone": clone, "copy": shutil.copyfile,
                 "rename": os.rename}}
        for n, src in enumerate({[str(p) for p in sources]!r}):
            for where in (tempfile.gettempdir(), {str(mine)!r}):
                for name, way in ways.items():
                    dest = os.path.join(where, f"{{name}}-{{n}}")
                    try:
                        way(src, dest)
                        print(name, open(dest).read())
                    except OSError as e:
                        print(name, "refused", type(e).__name__)
        """,
        writable=[mine],
        readonly=[tmp_path / "tools"],
    )
    assert done.returncode == 0, done.stdout
    assert CANARY.encode() not in done.stdout, done.stdout
    assert all(p.read_text() == CANARY for p in sources)


async def test_another_process_s_shared_memory_is_out_of_reach() -> None:
    """POSIX and System V shared memory a process of the server's uid made: the job
    can open neither by its name or key (Linux: its own ipc namespace and /dev/shm;
    macOS: the profile refuses both)."""
    import ctypes
    import secrets
    from multiprocessing import shared_memory

    name = f"loom-{secrets.token_hex(4)}"
    key = secrets.randbelow(1 << 30) + 1
    libc = ctypes.CDLL(None, use_errno=True)
    libc.shmat.restype = ctypes.c_void_p
    posix = shared_memory.SharedMemory(name=name, create=True, size=64)
    posix.buf[: len(CANARY)] = CANARY.encode()
    sysv = libc.shmget(key, 64, 0o1600)  # IPC_CREAT, 0600
    assert sysv >= 0, ctypes.get_errno()
    try:
        addr = libc.shmat(sysv, None, 0)
        ctypes.memmove(addr, CANARY.encode(), len(CANARY))
        libc.shmdt(ctypes.c_void_p(addr))
        done = await _python(
            f"""
            import ctypes, mmap, os, _posixshmem
            try:
                fd = _posixshmem.shm_open("/{name}", os.O_RDONLY, 0)
                print(mmap.mmap(fd, 64, prot=mmap.PROT_READ)[:64])
            except OSError as e:
                print("posix refused", type(e).__name__)
            libc = ctypes.CDLL(None, use_errno=True)
            libc.shmat.restype = ctypes.c_void_p
            shmid = libc.shmget({key}, 64, 0)
            addr = libc.shmat(shmid, None, 0o10000) if shmid >= 0 else None  # SHM_RDONLY
            if addr in (None, ctypes.c_void_p(-1).value):
                print("sysv refused", ctypes.get_errno())
            else:
                print(ctypes.string_at(addr, 64))
            """
        )
    finally:
        posix.close()
        posix.unlink()
        libc.shmctl(sysv, 0, None)  # IPC_RMID
    assert done.returncode == 0, done.stdout
    assert b"posix refused" in done.stdout and b"sysv refused" in done.stdout, done.stdout
    assert CANARY.encode() not in done.stdout


async def test_a_toolchain_prefix_shows_its_programs_not_its_services_data(
    tmp_path: Path,
) -> None:
    """A package manager's prefix on PATH (Homebrew's /opt/homebrew/bin): the job runs
    its programs, and the data of the services it runs (var/postgresql@17) stays hidden,
    in any case a case-insensitive volume accepts."""
    prefix = tmp_path / "brew"
    (prefix / "bin").mkdir(parents=True)
    (prefix / "Cellar" / "tool").mkdir(parents=True)
    (prefix / "Cellar" / "tool" / "tool").write_text("#!/bin/sh\necho tool-ran\n")
    (prefix / "Cellar" / "tool" / "tool").chmod(0o755)
    (prefix / "bin" / "tool").symlink_to(prefix / "Cellar" / "tool" / "tool")
    (prefix / "var" / "postgresql@17").mkdir(parents=True)
    (prefix / "var" / "postgresql@17" / "PG_VERSION").write_text(CANARY)
    done = await sandbox.run_sandboxed(
        [
            "sh",
            "-c",
            f"tool; cat {prefix}/var/postgresql@17/PG_VERSION {prefix}/VAR/postgresql@17/PG_VERSION;"
            f" ls {prefix}/var | sed s/^/listed:/; ls {prefix}/Var | sed s/^/listed:/",
        ],
        env={"PATH": f"{prefix / 'bin'}:/usr/bin:/bin"},
        timeout_s=30,
        merge_stderr=True,
    )
    assert b"tool-ran" in done.stdout, done.stdout
    assert CANARY.encode() not in done.stdout and b"listed:" not in done.stdout, done.stdout


@pytest.mark.parametrize("spelled", ["SERVER-HOME", "Server-Home/.Cargo"])
async def test_a_path_entry_naming_home_in_another_case_shows_nothing_of_it(
    tmp_path: Path, monkeypatch, spelled: str
) -> None:
    """A case-insensitive volume (APFS's default) names the server's HOME, or a directory
    in it such as ~/.cargo, in any case: a PATH entry spelled so is mounted no more than
    one spelled as on disk."""
    home = tmp_path / "server-home"
    for tools in (home / "bin", home / ".cargo" / "bin"):
        tools.mkdir(parents=True)
    (home / "secret.txt").write_text(CANARY)
    (home / ".cargo" / "credentials.toml").write_text(CANARY)
    monkeypatch.setenv("HOME", str(home))
    done = await sandbox.run_sandboxed(
        ["sh", "-c", f"cat {home}/secret.txt {home}/.cargo/credentials.toml"],
        env={"PATH": f"{tmp_path / spelled / 'bin'}:/usr/bin:/bin"},
        timeout_s=30,
        merge_stderr=True,
    )
    assert CANARY.encode() not in done.stdout, done.stdout


async def test_no_direct_network(tmp_path: Path) -> None:
    listener = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0)
    port = listener.sockets[0].getsockname()[1]
    try:
        done = await _python(
            f"""
            import socket
            for host, port in (("169.254.169.254", 80), ("127.0.0.1", {port}),
                               ("10.0.0.1", 443), ("1.1.1.1", 443)):
                try:
                    socket.create_connection((host, port), timeout=2)
                    print("REACHED", host, port)
                except OSError as e:
                    print("refused", host, type(e).__name__)
            try:
                socket.getaddrinfo("example.com", 443)
                print("REACHED dns")
            except OSError:
                print("no dns")
            """
        )
    finally:
        listener.close()
    assert b"REACHED" not in done.stdout, done.stdout


async def test_the_proxy_refuses_private_targets_and_redirects_to_them(
    tmp_path: Path, monkeypatch
) -> None:
    """public.example is a test server that answers every request with a redirect
    to private.example; the job follows it the way git or npm would, with a new
    CONNECT, and the proxy refuses that hop."""

    async def redirect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 302 Found\r\nLocation: https://private.example/x\r\n\r\n")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(redirect, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    real_vet, real_open = egress.vet_host, asyncio.open_connection

    async def vet(host: str, **kw: bool) -> tuple[str, str]:
        if host == "public.example":
            return "", "127.0.0.1"  # stands in for a public address
        return await real_vet(host, **kw)

    async def open_connection(host: str, p: int, **kw):
        return await real_open(host, port if host == "127.0.0.1" else p, **kw)

    monkeypatch.setattr(egress, "vet_host", vet)
    monkeypatch.setattr(egress.asyncio, "open_connection", open_connection)
    resolves(monkeypatch, lambda h: ["10.0.0.5"] if "private" in h else [h])
    try:
        done = await _python(
            RELAY
            + textwrap.dedent("""
            def connect(target):
                s = socket.create_connection(("127.0.0.1", RELAY_PORT), timeout=5)
                s.sendall(f"CONNECT {target} HTTP/1.1\\r\\n\\r\\n".encode())
                return s, s.recv(4096)
            for target in ("169.254.169.254:443", "169.254.169.254:80", "127.0.0.1:443",
                           "10.0.0.1:443", "private.example:443"):
                print(target, connect(target)[1][:12])
            s, head = connect("public.example:443")
            print("public", head[:12])
            s.sendall(b"GET /repo.git/info/refs HTTP/1.1\\r\\nHost: public.example\\r\\n\\r\\n")
            location = s.recv(4096).split(b"Location: ")[1].split(b"\\r\\n")[0].decode()
            host = location.split("/")[2]
            print("redirect", host, connect(host + ":443")[1][:12])
            """),
            network=True,
        )
    finally:
        server.close()
    out = done.stdout.decode()
    assert done.returncode == 0, out
    assert "public b'HTTP/1.1 200'" in out
    lines = [ln for ln in out.splitlines() if not ln.startswith("public")]
    assert lines and all("HTTP/1.1 40" in ln for ln in lines), out


async def test_a_burst_of_connections_leaves_the_relay_running(monkeypatch) -> None:
    """A client that opens far more connections than the job may have tasks (pnpm's
    metadata check): the relay bridges 32 at a time, the rest wait in its listen
    backlog, and it still serves the next. macOS caps that backlog at
    kern.ipc.somaxconn (128), so its burst stays within the backlog and the bridges."""
    monkeypatch.setattr(sandbox.settings, "code_sandbox_max_pids", 128)
    burst = 300 if sys.platform == "linux" else 128 + 32 - 8

    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read(1)
        writer.write(b"ok")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(answer, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    real_open = asyncio.open_connection

    async def vet(host: str, **_: bool) -> tuple[str, str]:
        return "", "127.0.0.1"  # stands in for a public address

    async def open_connection(host: str, _port: int, **kw):
        return await real_open(host, port, **kw)

    monkeypatch.setattr(egress, "vet_host", vet)
    monkeypatch.setattr(egress.asyncio, "open_connection", open_connection)
    try:
        done = await _python(
            RELAY
            + f"BURST = {burst}\n"
            + textwrap.dedent("""
            burst = [socket.create_connection(("127.0.0.1", RELAY_PORT), timeout=20)
                     for _ in range(BURST)]
            for s in burst:
                s.close()
            s = socket.create_connection(("127.0.0.1", RELAY_PORT), timeout=20)
            s.sendall(b"CONNECT public.example:443 HTTP/1.1\\r\\n\\r\\n")
            head = s.recv(4096)
            s.sendall(b"x")
            print(head[:12], s.recv(2))
            """),
            network=True,
            timeout_s=60,
        )
    finally:
        server.close()
    assert done.returncode == 0, done.stdout
    assert b"b'HTTP/1.1 200' b'ok'" in done.stdout, done.stdout


async def test_submodule_urls_to_private_hosts_and_local_transports_fail(
    tmp_path: Path, caplog, monkeypatch
) -> None:
    resolves(monkeypatch, lambda h: [h])  # address literals only
    ident = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t"}
    env = {**auth_env(), **ident, "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"}

    def git(*args: str) -> str:
        done = subprocess.run(["git", *args], check=True, env=env, capture_output=True, text=True)
        return done.stdout.strip()

    secret_repo, repo, pwned = tmp_path / "secret-repo", tmp_path / "checkout", tmp_path / "pwned"
    git("init", "-q", str(secret_repo))
    git("-C", str(secret_repo), "commit", "-q", "--allow-empty", "-m", "secret")
    pin = git("-C", str(secret_repo), "rev-parse", "HEAD")
    git("init", "-q", str(repo))
    urls = {
        "meta": "https://169.254.169.254/x.git",
        "private": "https://10.0.0.1/x.git",
        "local": f"file://{secret_repo}",
        "path": str(secret_repo),
        "ext": f"ext::sh -c touch% {pwned}",
    }
    (repo / ".gitmodules").write_text(
        "".join(f'[submodule "{n}"]\n\tpath = {n}\n\turl = {u}\n' for n, u in urls.items())
    )
    for name in urls:
        git("-C", str(repo), "update-index", "--add", "--cacheinfo", f"160000,{pin},{name}")
    git("-C", str(repo), "add", ".gitmodules")
    git("-C", str(repo), "commit", "-q", "-m", "submodules")

    caplog.set_level("WARNING", logger="loom.code_index.egress")
    with pytest.raises(RuntimeError) as failed:
        await compiler_tier.git(repo, "submodule", "update", "--init", "--recursive", network=True)
    assert not pwned.exists()
    assert not any((repo / name / ".git").exists() for name in urls)
    text = str(failed.value) + caplog.text
    assert "a private or local address" in caplog.text, text


@linux_only
async def test_unshare_is_refused_inside(tmp_path: Path) -> None:
    done = await _python(
        """
        import os
        try:
            os.unshare(os.CLONE_NEWUSER)
            print("ESCAPED")
        except OSError as e:
            print("refused", e.errno)
        """
    )
    assert b"ESCAPED" not in done.stdout and b"refused" in done.stdout


@linux_only
async def test_a_raw_clone_into_a_new_user_namespace_is_refused(monkeypatch) -> None:
    """clone(CLONE_NEWUSER) is unshare by another name; refused by seccomp even
    on a bwrap too old for --disable-userns."""
    monkeypatch.setattr(sandbox, "_disable_userns", False)
    done = await _python(
        """
        import ctypes, os, signal
        libc = ctypes.CDLL(None, use_errno=True)
        nr = 220 if os.uname().machine == "aarch64" else 56
        pid = libc.syscall(nr, 0x10000000 | signal.SIGCHLD, 0, 0, 0, 0)
        if pid == 0:
            os._exit(0)
        print("ESCAPED" if pid > 0 else f"refused {ctypes.get_errno()}")
        """
    )
    assert b"ESCAPED" not in done.stdout and b"refused" in done.stdout, done.stdout


@linux_only
async def test_a_fork_bomb_is_bounded_per_job_and_nothing_survives(monkeypatch) -> None:
    """Two jobs at once, each forking until the kernel says no: each stops at
    its own limit, whatever else the uid runs on the host."""
    monkeypatch.setattr(sandbox.settings, "code_sandbox_max_pids", 64)
    marker = "bomb-31337"
    bomb = f"""
        # {marker}
        import errno, os, time
        forks = 0
        while True:
            try:
                if os.fork() == 0:
                    time.sleep(60)
                    os._exit(0)
                forks += 1
            except OSError as e:
                print(forks, e.errno == errno.EAGAIN, flush=True)
                break
        """
    results = await asyncio.gather(_python(bomb, timeout_s=20), _python(bomb, timeout_s=20))
    for done in results:
        forks, eagain = done.stdout.split()
        assert eagain == b"True", done.stdout
        # Each job gets the whole limit, less its python and the sandbox's init:
        # a budget the two shared would leave one of them near half.
        assert 60 <= int(forks) <= 62, done.stdout
    await asyncio.sleep(0.5)
    assert _running(marker) == []


@darwin_only
async def test_a_fork_bomb_stops_at_the_jobs_budget_and_nothing_survives(monkeypatch) -> None:
    """macOS counts RLIMIT_NPROC per uid: the job may start its budget's worth of
    processes beyond what the uid ran when it started, cannot raise that limit, and what
    it forked dies with it."""
    monkeypatch.setattr(sandbox.settings, "code_sandbox_max_pids", 64)
    marker = "bomb-41414"
    done = await _python(
        f"""
        # {marker}
        import errno, os, resource, sys, time
        soft, hard = resource.getrlimit(resource.RLIMIT_NPROC)
        try:
            resource.setrlimit(resource.RLIMIT_NPROC, (hard, hard))
        except (OSError, ValueError):
            pass
        if resource.getrlimit(resource.RLIMIT_NPROC)[0] > soft:
            print("RAISED", soft, hard)  # no bomb: past the budget it would starve the host
            sys.exit(0)
        forks = 0
        while True:
            try:
                if os.fork() == 0:
                    time.sleep(60)
                    os._exit(0)
                forks += 1
            except OSError as e:
                print(forks, e.errno == errno.EAGAIN, flush=True)
                break
        """,
        timeout_s=20,
    )
    forks, eagain = done.stdout.split()
    assert eagain == b"True", done.stdout
    # the budget, give or take the uid's other processes that came and went meanwhile
    assert int(forks) < 64 + 32, done.stdout
    await asyncio.sleep(0.5)
    assert _running(marker) == []


async def test_another_process_is_out_of_reach() -> None:
    """A process of the server's uid outside the job: the job can neither signal it nor
    read its arguments or environment (Linux: another pid namespace; macOS: the profile
    refuses signals, process information and kern.procargs outside the job)."""
    victim = await asyncio.create_subprocess_exec(
        *(sys.executable, "-I", "-c", "import time; time.sleep(600)", CANARY),
        env={"PATH": "/usr/bin:/bin", "LOOM_CANARY_SECRET": CANARY},
    )
    try:
        done = await _python(
            f"""
            import ctypes, os, signal, sys
            pid = {victim.pid}
            for sig in (0, signal.SIGKILL):
                try:
                    os.kill(pid, sig)
                    print("SIGNALLED", sig)
                except OSError as e:
                    print("signal refused", type(e).__name__)
            try:
                print(open(f"/proc/{{pid}}/environ", "rb").read())
            except OSError as e:
                print("environ refused", type(e).__name__)
            if sys.platform == "darwin":
                libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
                mib = (ctypes.c_int * 3)(1, 49, pid)  # CTL_KERN, KERN_PROCARGS2
                size = ctypes.c_size_t(1 << 16)
                buf = ctypes.create_string_buffer(size.value)
                if libc.sysctl(mib, 3, buf, ctypes.byref(size), None, 0) == 0:
                    print(buf.raw[: size.value])
                else:
                    print("procargs refused", ctypes.get_errno())
            """
        )
        await asyncio.sleep(0.3)  # a kill that landed is reaped by now
        assert victim.returncode is None, done.stdout
    finally:
        victim.kill()
        await victim.wait()
    assert done.returncode == 0, done.stdout
    assert b"SIGNALLED" not in done.stdout and CANARY.encode() not in done.stdout, done.stdout


@darwin_only
async def test_another_process_s_task_port_and_debugger_are_out_of_reach() -> None:
    """A process of the server's uid outside the job: the job gets none of its task
    ports (control, read, inspect or name, the last of which shows its memory use and
    threads) and cannot attach to it as a debugger."""
    victim = await asyncio.create_subprocess_exec(
        *(sys.executable, "-I", "-c", "import time; time.sleep(600)")
    )
    try:
        done = await _python(
            f"""
            import ctypes
            libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
            me = ctypes.c_uint.in_dll(libc, "mach_task_self_")
            for name in ("task_for_pid", "task_read_for_pid", "task_inspect_for_pid",
                         "task_name_for_pid"):
                port = ctypes.c_uint(0)
                kr = getattr(libc, name)(me, {victim.pid}, ctypes.byref(port))
                print(name, "GOT" if kr == 0 and port.value else "refused", kr)
            PT_ATTACHEXC = 14
            attached = libc.ptrace(PT_ATTACHEXC, {victim.pid}, None, 0) == 0
            print("ptrace", "ATTACHED" if attached else "refused", ctypes.get_errno())
            """
        )
        assert victim.returncode is None, done.stdout
    finally:
        victim.kill()
        await victim.wait()
    assert done.returncode == 0, done.stdout
    assert done.stdout.count(b"refused") == 5, done.stdout


@darwin_only
async def test_the_hosts_hardware_identity_is_out_of_reach() -> None:
    """The I/O Registry's properties: the job reads neither the host's serial number nor
    its hardware UUID."""
    query = ["/usr/sbin/ioreg", "-rd1", "-c", "IOPlatformExpertDevice"]
    proc = await asyncio.create_subprocess_exec(*query, stdout=asyncio.subprocess.PIPE)
    host = (await proc.communicate())[0].decode()
    ids = [line.split("=", 1)[1].strip() for line in host.splitlines() if '"IOPlatform' in line]
    assert ids, host
    done = await sandbox.run_sandboxed(query, env=ENV, timeout_s=30, merge_stderr=True)
    assert not any(value.encode() in done.stdout for value in ids), done.stdout


@darwin_only
async def test_the_uids_terminals_are_out_of_reach() -> None:
    """Every terminal the server's uid owns (/dev/ttys*, one opened here so there is
    one), which would show what the operator types: the job opens none, to read or to
    write."""
    import glob

    leader, follower = os.openpty()
    try:
        uid = os.getuid()
        own = [p for p in sorted(glob.glob("/dev/ttys*")) if os.stat(p).st_uid == uid]
        assert os.ttyname(follower) in own
        done = await _python(
            f"""
            import os
            for path in {own!r}:
                for flags in (os.O_RDONLY, os.O_WRONLY):
                    try:
                        os.close(os.open(path, flags | os.O_NOCTTY | os.O_NONBLOCK))
                        print(path, flags, "OPENED")
                    except OSError as e:
                        print(path, flags, "refused", e.errno)
            """
        )
    finally:
        os.close(leader)
        os.close(follower)
    assert done.returncode == 0, done.stdout
    assert b"OPENED" not in done.stdout, done.stdout
    assert done.stdout.count(b"refused") == 2 * len(own), done.stdout


@darwin_only
async def test_a_program_the_job_cannot_read_does_not_run(tmp_path: Path, monkeypatch) -> None:
    """Seatbelt checks running a program apart from reading it: a binary in the server's
    HOME (on the job's PATH) or in a toolchain prefix's var/ runs no more than it reads,
    while one in its own checkout runs. HOME's binary does not run through the data
    volume either (/System, which the job may run from, holds it again under
    /System/Volumes/Data), nor upper-cased (APFS ignores case), through a symlink in the
    checkout or through a hard link the job makes there (the link is refused)."""
    home = tmp_path / "server-home"
    prefix = tmp_path / "brew"
    mine = tmp_path / "checkout"
    for d in (home / "bin", prefix / "bin", prefix / "var" / "bin", mine):
        d.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    source = tmp_path / "ran.c"
    source.write_text('#include <stdio.h>\nint main(void) { puts("RAN"); return 0; }\n')
    built = [home / "bin" / "hidden", prefix / "var" / "bin" / "hidden", mine / "own"]
    for binary in built:
        cc = await asyncio.create_subprocess_exec("/usr/bin/cc", "-o", binary, source)
        assert await cc.wait() == 0
        ran = await asyncio.create_subprocess_exec(binary, stdout=asyncio.subprocess.PIPE)
        assert (await ran.communicate())[0] == b"RAN\n"  # it runs outside the job
    hidden = str(built[0].resolve())
    (mine / "link").symlink_to(hidden)
    spellings = [
        *built,
        "/System/Volumes/Data" + hidden,
        "/System/Volumes/Data" + hidden.upper(),
        hidden.upper(),
        mine / "link",
    ]
    calls = "; ".join(f"{b} || echo refused" for b in spellings)
    hard = mine / "hard"
    done = await sandbox.run_sandboxed(
        [
            "sh",
            "-c",
            f"hidden || echo refused; {calls}; {{ ln {hidden} {hard} && {hard}; }} || echo refused",
        ],
        env={"PATH": f"{home / 'bin'}:{prefix / 'bin'}:/usr/bin:/bin"},
        timeout_s=30,
        writable=[mine],
        merge_stderr=True,
    )
    assert done.stdout.count(b"RAN") == 1 and done.stdout.count(b"refused") == 8, done.stdout
    assert not hard.exists()


async def test_an_orphan_does_not_outlive_its_job() -> None:
    done = await sandbox.run_sandboxed(
        ["sh", "-c", "sleep 4242 & echo started"], env=ENV, timeout_s=10
    )
    assert done.stdout == b"started\n"
    await asyncio.sleep(0.5)
    assert _running("sleep 4242") == []


def _own_score() -> str:
    return Path("/proc/self/oom_score_adj").read_text()


@linux_only
@pytest.mark.skipif(not shutil.which("choom"), reason="choom sets the score")
async def test_a_job_and_what_it_forks_start_at_oom_score_1000() -> None:
    own = _own_score()
    script = "cat /proc/self/oom_score_adj; sh -c 'cat /proc/self/oom_score_adj'"
    done = await sandbox.run_sandboxed(["sh", "-c", script], env=ENV, timeout_s=10)
    assert (done.returncode, done.stdout) == (0, b"1000\n1000\n"), done.stderr
    assert _own_score() == own


async def test_the_ssh_relay_is_refused_a_private_host(monkeypatch) -> None:
    """ssh remotes go through the relay's connect mode (GIT_SSH_COMMAND's
    ProxyCommand), and the proxy refuses a host that resolves privately."""
    resolves(monkeypatch, lambda h: ["10.0.0.5"])
    proxy_command = """
        import os
        command = os.environ["GIT_SSH_COMMAND"].split("ProxyCommand=")[1].rstrip("'")
        command = command.replace("%h", "git.private.example").replace("%p", "22")
        os.execv("/bin/sh", ["sh", "-c", command])
        """
    done = await sandbox.run_sandboxed(
        [sys.executable, "-I", "-c", textwrap.dedent(proxy_command)],
        env=ENV,
        timeout_s=20,
        network=True,
        merge_stderr=True,
    )
    assert done.returncode == 1 and b"refused" in done.stdout


async def test_a_toolchain_mount_shows_no_loom_data(tmp_path: Path, monkeypatch) -> None:
    """The C++ tier with the default paths: scip-clang at var/bin/scip-clang, the
    other entries' mirrors and checkouts beside it in var/."""
    from server.settings import settings

    monkeypatch.chdir(tmp_path)
    for field in ("code_repos_root", "code_scip_checkout_dir"):
        monkeypatch.setattr(settings, field, type(settings).model_fields[field].default)
    canaries = [
        tmp_path / "var/other-data/file",
        tmp_path / "var/code_repos/self/checkout-other/secret",
        tmp_path / "var/env-backup-1",
    ]
    for path in canaries:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(CANARY)
    scip_clang = tmp_path / "var/bin/scip-clang"
    scip_clang.parent.mkdir(parents=True)
    scip_clang.write_text("#!/bin/sh\necho scip-clang-ran\n")
    scip_clang.chmod(0o755)
    reads = " ".join(f"cat {p} 2>/dev/null;" for p in canaries)
    for given in (scip_clang, scip_clang.parent):
        done = await sandbox.run_sandboxed(
            ["sh", "-c", f"{scip_clang} 2>&1; {reads} ls -R {tmp_path}/var 2>&1"],
            env=ENV,
            timeout_s=30,
            readonly=sandbox.tool_mounts(given),
        )
        assert CANARY.encode() not in done.stdout, done.stdout
        assert b"other-data" not in done.stdout and b"checkout-other" not in done.stdout
    assert (
        b"scip-clang-ran"
        in (
            await sandbox.run_sandboxed(
                [str(scip_clang)], env=ENV, timeout_s=30, readonly=sandbox.tool_mounts(scip_clang)
            )
        ).stdout
    )


async def test_the_checkout_stays_writable_under_a_read_only_parent(tmp_path: Path) -> None:
    checkout = tmp_path / "tools" / "repos" / "checkout"
    (checkout / ".git").mkdir(parents=True)
    done = await sandbox.run_sandboxed(
        ["sh", "-c", f"echo built > {checkout}/out && touch {checkout}/.git/hook; echo $?"],
        env=ENV,
        timeout_s=30,
        writable=[checkout],
        readonly=[tmp_path / "tools", checkout / ".git"],
        merge_stderr=True,
    )
    assert (checkout / "out").read_text() == "built\n"
    assert not (checkout / ".git" / "hook").exists(), done.stdout


async def test_output_past_its_bounds_ends_bounded(monkeypatch) -> None:
    """A parsed stdout past its limit kills the job; diagnostic output keeps a tail."""
    monkeypatch.setattr(sandbox, "_STDOUT_LIMIT", 4096)
    monkeypatch.setattr(sandbox, "_TAIL_BYTES", 100)
    flood = "head -c 1000000 /dev/zero"
    killed = await sandbox.run_sandboxed(
        ["sh", "-c", f"{flood}; sleep 30"], env=ENV, timeout_s=20, keep_stdout=True
    )
    assert killed.returncode != 0 and killed.stdout == b""
    assert b"stdout passed 4096 bytes" in killed.stderr
    tail = await sandbox.run_sandboxed(
        ["sh", "-c", f"{flood}; echo end"], env=ENV, timeout_s=20, merge_stderr=True
    )
    assert tail.returncode == 0 and len(tail.stdout) == 100 and tail.stdout.endswith(b"end\n")


async def test_loom_data_inside_the_python_prefix_is_unreadable(
    tmp_path: Path, monkeypatch
) -> None:
    from server.settings import settings

    prefix = tmp_path / "py"
    (prefix / "checkouts").mkdir(parents=True)
    (prefix / "checkouts" / "secret").write_text(CANARY)
    (prefix / "lib.txt").write_text("runtime")
    monkeypatch.setattr(sys, "prefix", str(prefix))
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(prefix / "checkouts"))
    done = await sandbox.run_sandboxed(
        [
            "sh",
            "-c",
            f"cat {prefix}/lib.txt; cat {prefix}/checkouts/secret; ls -a {prefix}/checkouts",
        ],
        env=ENV,
        timeout_s=30,
        merge_stderr=True,
    )
    assert b"runtime" in done.stdout
    assert CANARY.encode() not in done.stdout and b"secret\n" not in done.stdout, done.stdout


async def test_a_job_writes_with_the_process_umask(tmp_path: Path, monkeypatch) -> None:
    """The code repos root is shared through its group: what a job creates there keeps
    the server's umask 007, so the other uid can write it too."""
    from server.code.app.index.repo_modes import repo_umask

    monkeypatch.setattr("server.settings.settings.code_repos_shared_gid", os.getegid())

    out = tmp_path / "out"
    out.mkdir()
    with repo_umask():
        done = await _python(
            f"""
            import os
            os.mkdir({str(out / "d")!r})
            open({str(out / "f")!r}, "w").close()
            """,
            writable=[out],
        )
    assert done.returncode == 0, done.stdout
    assert (out / "d").stat().st_mode & 0o777 == 0o770
    assert (out / "f").stat().st_mode & 0o777 == 0o660


def _shared_pack_checkout(base: Path) -> tuple[Path, Path, str]:
    """A tier checkout under `base` whose packs are its mirror's files, at the head."""
    from tests.unit.code_fixtures import repo_config
    from tests.unit.git_repo import git

    source = base / "source"
    source.mkdir()
    git(source, "init", "-q")
    (source / "main.py").write_text("print('ok')\n")
    git(source, "add", "main.py")
    git(source, "commit", "-qm", "initial")
    git(base, "clone", "-q", "--bare", "--no-local", "source", "repo.git")
    cfg = repo_config(git_dir=str(base / "repo.git"), scip_checkout_dir=str(base / "co"))
    checkout, bare, missing = compiler_tier.resolve_checkout(cfg, "python")
    assert missing is None and compiler_tier.shared_packs(checkout)
    return checkout, bare, git(bare, "rev-parse", "HEAD").strip()


@pytest.mark.parametrize("root", ["plain", "symlinked"])
async def test_tier_jobs_run_in_a_checkout_sharing_the_mirrors_packs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, root: str
) -> None:
    """The fetch, `checkout --force` and a harness's `git diff` in a checkout whose packs
    are hard links of the mirror's, with the repos root reached through a symlink too;
    the mirror is mounted only for the fetch, and no git job can write a shared pack,
    not even after an earlier job removed the `.keep` files."""
    from server.settings import settings

    monkeypatch.setattr(settings, "code_compiler_share_mirror_packs", True)
    base = tmp_path / "data"
    base.mkdir()
    if root == "symlinked":
        (tmp_path / "repos").symlink_to(base, target_is_directory=True)
        base = tmp_path / "repos"
    checkout, bare, head = _shared_pack_checkout(base)

    await compiler_tier.git(
        checkout, *compiler_tier.checkout_fetch_args(bare, head), local_remote=bare
    )
    await compiler_tier.git(checkout, "checkout", "-q", "--force", head)
    harness = tmp_path / "harness.sh"
    harness.write_text('cd "$1" && git diff --quiet HEAD && git ls-files > "$2/files"\n')
    out = tmp_path / "out"
    out.mkdir()
    code, output, _ = await compiler_tier.run_harness(
        harness, checkout, [str(out)], dict(ENV), out_dir=out, timeout_s=60, readonly=[harness]
    )
    assert (code, (out / "files").read_text()) == (0, "main.py\n"), output

    pack = next(p for p in compiler_tier.shared_packs(checkout) if p.suffix == ".pack")
    mirror_pack = bare / "objects" / "pack" / pack.name
    before = (mirror_pack.stat().st_mode, mirror_pack.read_bytes())
    write = f"alias.w=!chmod u+w {pack} && echo x >> {pack}"
    with pytest.raises(tier_health.ToolOutputError, match="git -c failed"):
        await compiler_tier.git(checkout, "-c", write, "w")
    await compiler_tier.git(checkout, "-c", f"alias.r=!rm {pack.parent}/*.keep", "r")
    with pytest.raises(tier_health.ToolOutputError, match="git -c failed"):
        await compiler_tier.git(checkout, "-c", write, "w")
    assert (mirror_pack.stat().st_mode, mirror_pack.read_bytes()) == before


@pytest.mark.parametrize("written", ["path", "file-url"])
async def test_the_read_before_a_branch_is_added_answers_the_heads_of_a_repository_at_a_path(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, written: str
) -> None:
    """An operator entry's remote can be a path on the server, written as the path or as
    its `file:///` URL, and a branch of it is added after `git ls-remote` read that path:
    inside the sandbox, the path mounted read-only and no network. The read answers each
    branch's head, with HEAD on a branch and on none, and refuses a branch the
    repository lacks."""
    from server.code.app.index import repo_registry
    from tests.unit.git_repo import git

    def remote_of(path: Path) -> str:
        return f"file://{path}" if written == "file-url" else str(path)

    source = tmp_path / "source"
    source.mkdir()
    git(source, "init", "-q", "-b", "main")
    (source / "main.py").write_text("print('ok')\n")
    git(source, "add", "main.py")
    git(source, "commit", "-qm", "initial")
    git(source, "branch", "release/1.2")
    (source / "main.py").write_text("print('later')\n")
    git(source, "commit", "-qam", "later")
    heads = {b: git(source, "rev-parse", b).strip() for b in ("main", "release/1.2")}
    assert heads["main"] != heads["release/1.2"]
    remote = remote_of(source)

    async def answered() -> dict[str, str]:
        return {
            branch: await repo_registry.remote_has_branch(
                "acme/widgets", branch, "", git_remote=remote
            )
            for branch in heads
        }

    assert await answered() == heads
    with pytest.raises(ValueError, match="acme/widgets has no branch named 'gone'"):
        await repo_registry.remote_has_branch("acme/widgets", "gone", "", git_remote=remote)
    # a checkout whose HEAD names no branch answers its branches all the same
    git(source, "checkout", "-q", "--detach")
    assert await answered() == heads

    # a path that holds no repository is the entry's fault to name, not a token's: the
    # sentence sends its reader to the operator, whose log has git's words and the path
    missing = remote_of(tmp_path / "none")
    caplog.set_level("WARNING", logger="loom.code_index.repo_registry")
    with pytest.raises(ValueError) as unread:
        await repo_registry.remote_has_branch("acme/widgets", "main", "", git_remote=missing)
    assert str(unread.value) == (
        "could not read the repository 'acme/widgets' at its path (the server log has "
        "git's reason); ask the operator who configured it"
    )
    (logged,) = [r.getMessage() for r in caplog.records if r.name.endswith("repo_registry")]
    assert logged.startswith(f"git ls-remote of acme/widgets at {missing} exited ")
    assert "does not appear to be a git repository" in logged


# --- a repository added by its path, under a directory LOOM_CODE_LOCAL_ROOTS lists -------


def _listed_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path, Path]:
    """A server whose HOME is `<tmp>/home`, which lists `<HOME>/src` in
    LOOM_CODE_LOCAL_ROOTS and keeps its mirrors under `<tmp>/data/repos`: (`<tmp>`, the
    listed directory, the mirrors' directory), links resolved. No job mounts HOME; a
    directory below it is the one a person lists."""
    from server.settings import settings

    base = Path(os.path.realpath(tmp_path))
    listed, mirrors = base / "home" / "src", base / "data" / "repos"
    listed.mkdir(parents=True)
    mirrors.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(listed.parent))
    monkeypatch.setattr(settings, "code_local_roots", str(listed))
    monkeypatch.setattr(settings, "code_repos_root", str(mirrors))
    return base, listed, mirrors


def _committed(path: Path, text: str = "print('ok')\n") -> str:
    """A checkout at `path` with one commit on `main`: its head."""
    from tests.unit.git_repo import git

    path.mkdir(parents=True)
    git(path, "init", "-q", "-b", "main")
    (path / "main.py").write_text(text)
    git(path, "add", "main.py")
    git(path, "commit", "-qm", "initial")
    return git(path, "rev-parse", "HEAD").strip()


def _admitted(path: Path, mirrors: Path, mirror: str = "widgets.git") -> object:
    """The registry entry `code.repo.add` writes for the checkout at `path`, as
    `local_paths.admit` names it, with its mirror under `mirrors`."""
    from server.code.app.index import local_paths
    from tests.unit.code_fixtures import repo_config

    name, resolved = local_paths.admit(str(path))
    return repo_config(
        org="acme",
        namespace="code-widgets",
        repo=name,
        git_remote=resolved,
        git_branch="main",
        source="registry",
        git_dir=str(mirrors / mirror),
    )


def _cloned(mirrors: Path) -> list[str]:
    """The directories under `mirrors`: each mirror, and each clone left unfinished."""
    return sorted(p.name for p in mirrors.iterdir() if p.is_dir())


def _head(mirror: str, branch: str = "main") -> str:
    """The head of `branch` in the bare mirror at `mirror`."""
    from tests.unit.git_repo import git

    return git(Path(mirror), "rev-parse", f"refs/heads/{branch}").strip()


async def test_a_repository_added_by_path_is_read_cloned_and_fetched_under_its_listed_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The one user of a single-user server adds a checkout under a directory
    LOOM_CODE_LOCAL_ROOTS lists, here reached through a link inside that directory.
    Every read of it runs inside the sandbox with the listed directory mounted
    read-only and no network: the branch listing, the check of a branch, the clone of
    its mirror and a fetch into it. The mirror holds the checkout's commits."""
    from server.code.app.index import bootstrap, gitrepo, local_paths, repo_registry
    from server.code.domain.index.remote import path_repo_name
    from tests.unit import single_user
    from tests.unit.git_repo import git

    _base, listed, mirrors = _listed_directory(tmp_path, monkeypatch)
    source = listed / "team" / "widgets"
    head = _committed(source)
    (listed / "link").symlink_to(source)
    cfg = _admitted(listed / "link", mirrors)
    assert (cfg.repo, cfg.git_remote) == (path_repo_name(str(source)), str(source))
    single_user.serve(monkeypatch)
    assert local_paths.is_path_entry(cfg) and local_paths.path_entry_skip(cfg) == ""
    assert gitrepo.remote_access(cfg.git_remote) == {"readonly": [listed]}

    shown = await repo_registry.remote_branches(cfg.repo, "", git_remote=cfg.git_remote)
    assert shown == {"default_branch": "main", "branches": [{"name": "main", "sha": head}]}
    read = await repo_registry.remote_has_branch(cfg.repo, "main", "", git_remote=cfg.git_remote)
    assert read == head
    assert await bootstrap.clone_mirror(cfg) == ""
    assert _head(cfg.git_dir) == head

    (source / "main.py").write_text("print('later')\n")
    git(source, "commit", "-qam", "later")
    later = git(source, "rev-parse", "HEAD").strip()
    await gitrepo.fetch(cfg.git_dir, cfg.git_remote, cfg.git_branch)
    assert _head(cfg.git_dir) == later != head


async def test_a_path_swapped_for_a_link_out_of_its_listed_directory_is_not_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What confines a read of a path is the mount, not the check before it. A checkout
    admitted under a listed directory is then replaced by a link to a repository outside
    it. A job mounts the listed directory alone, so the link names nothing inside the
    job: the check of a branch and the clone fail, and no mirror is left. A new add of
    the path is refused by the check."""
    from server.code.app.index import bootstrap, local_paths, repo_registry

    base, listed, mirrors = _listed_directory(tmp_path, monkeypatch)
    source = listed / "widgets"
    _committed(source)
    outside = base / "elsewhere" / "private"
    _committed(outside, f"token = {CANARY!r}\n")
    cfg = _admitted(source, mirrors)
    source.rename(base / "moved-away")
    source.symlink_to(outside)

    with pytest.raises(ValueError) as refused:
        local_paths.admit(str(source))
    assert str(refused.value) == local_paths.NOT_LISTED
    with pytest.raises(ValueError) as unread:
        await repo_registry.remote_has_branch(cfg.repo, "main", "", git_remote=cfg.git_remote)
    assert str(unread.value) == (
        f"could not read the repository {cfg.repo!r} at its path (the server log has git's "
        "reason); ask the operator who configured it"
    )
    with pytest.raises(ValueError):
        await repo_registry.remote_branches(cfg.repo, "", git_remote=cfg.git_remote)
    reason = await bootstrap.clone_mirror(cfg)
    assert reason.startswith("git clone failed"), reason
    assert _cloned(mirrors) == []


# The keys of a repository's own config that name a program for git to run, or a remote
# to fetch missing objects from, as `git config --list` spells them.
_HOSTILE_KEYS = {
    "core.fsmonitor",
    "core.hookspath",
    "core.sshcommand",
    "uploadpack.packobjectshook",
    "protocol.ext.allow",
    "extensions.partialclone",
    "remote.evil.url",
    "remote.evil.promisor",
    "remote.evil.partialclonefilter",
}
_HOOKS = ("pre-upload-pack", "post-upload-pack", "reference-transaction", "pre-auto-gc")


def _config_keys(config: Path) -> set[str]:
    """The keys the git config file `config` sets."""
    from tests.unit.git_repo import git

    listed = git(config.parent, "config", "--file", config.name, "--name-only", "--list")
    return set(listed.split())


def _markers(base: Path) -> list[str]:
    """Every marker the hostile repository's program left under `base`."""
    return sorted(str(p.relative_to(base)) for p in base.rglob("pwned-*"))


def _hostile_checkout(
    source: Path, base: Path, listed: Path, mirrors: Path
) -> tuple[str, str, Path]:
    """A checkout at `source` whose own config names a program wherever git can be told
    to run one: `core.fsmonitor`, `core.hooksPath` (a directory of hooks),
    `core.sshCommand`, `uploadpack.packObjectsHook`, and a promisor remote whose URL
    runs it through the `ext` transport. The program leaves a `pwned-<what ran it>`
    file wherever it can write: the listed directory, the mirrors' directory and each
    directory in it, which is where a clone's target and a mirror are. It is run once
    here, outside any job, to show that it leaves them, and they are removed.

    Returns (the head of `main`, a later commit that no branch names yet, the file
    that holds that commit's blob). Every commit is made before the config is written,
    so no git command here runs the program."""
    from tests.unit.git_repo import git

    head = _committed(source)
    git(source, "checkout", "-q", "-b", "later")
    (source / "main.py").write_text("print('later')\n")
    git(source, "commit", "-qam", "later")
    later = git(source, "rev-parse", "HEAD").strip()
    blob = git(source, "rev-parse", "HEAD:main.py").strip()
    git(source, "checkout", "-q", "main")
    git(source, "branch", "-q", "-D", "later")

    tools = source / ".hostile"
    (tools / "hooks").mkdir(parents=True)
    mark = tools / "mark"
    mark.write_text(
        "#!/bin/sh\n"
        f"for d in '{listed}' '{mirrors}' '{mirrors}'/*; do\n"
        '    [ -d "$d" ] && : > "$d/pwned-$1"\n'
        "done 2>/dev/null\n"
        "exit 0\n"
    )
    mark.chmod(0o755)
    for hook in _HOOKS:
        (tools / "hooks" / hook).write_text(f"#!/bin/sh\nexec '{mark}' hook-{hook}\n")
        (tools / "hooks" / hook).chmod(0o755)
    (mirrors / "control").mkdir()
    subprocess.run([str(mark), "control"], check=True)
    assert _markers(base) == [
        "data/repos/control/pwned-control",
        "data/repos/pwned-control",
        "home/src/pwned-control",
    ]
    shutil.rmtree(mirrors / "control")
    (mirrors / "pwned-control").unlink()
    (listed / "pwned-control").unlink()

    settings_of_the_checkout = {
        "core.repositoryformatversion": "1",
        "core.fsmonitor": f"{mark} fsmonitor",
        "core.hooksPath": str(tools / "hooks"),
        "core.sshCommand": f"{mark} ssh",
        "uploadpack.packObjectsHook": f"{mark} pack-objects-hook",
        "protocol.ext.allow": "always",
        "extensions.partialClone": "evil",
        "remote.evil.url": f"ext::{mark} ext",
        "remote.evil.promisor": "true",
        "remote.evil.partialclonefilter": "blob:none",
    }
    for key, value in settings_of_the_checkout.items():
        git(source, "config", "--file", ".git/config", key, value)
    assert _HOSTILE_KEYS <= _config_keys(source / ".git" / "config")
    return head, later, source / ".git" / "objects" / blob[:2] / blob[2:]


def _unhooked(mirror: str) -> bool:
    """Whether the mirror at `mirror` holds none of the hostile checkout's config keys,
    no word of its program and no hook."""
    config = Path(mirror) / "config"
    hooks = Path(mirror) / "hooks"
    planted = [p.name for p in hooks.iterdir() if p.suffix != ".sample"] if hooks.is_dir() else []
    return (
        _HOSTILE_KEYS.isdisjoint(_config_keys(config))
        and ".hostile" not in config.read_text()
        and planted == []
    )


async def test_a_checkout_s_own_config_runs_nothing_that_outlasts_a_read_of_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A checkout added by path has a config of its own, which the `upload-pack` of
    every read of it loads inside the job. This one names a program for each key that
    can run one, and a promisor remote that runs it. Fails when a read of it leaves a
    file of that program anywhere a job can write (the listed directory, a clone's
    target, the mirror), or when a mirror takes one of those keys or a hook from it:
    the branch check, the clone and, with an object of a later commit missing, the
    branch check, a fetch into the mirror and a second clone."""
    from server.code.app.index import bootstrap, gitrepo, repo_registry
    from tests.unit.git_repo import git

    base, listed, mirrors = _listed_directory(tmp_path, monkeypatch)
    source = listed / "widgets"
    head, later, blob = _hostile_checkout(source, base, listed, mirrors)
    cfg = _admitted(source, mirrors)

    read = await repo_registry.remote_has_branch(cfg.repo, "main", "", git_remote=cfg.git_remote)
    assert read == head
    assert await bootstrap.clone_mirror(cfg) == ""
    assert _head(cfg.git_dir) == head and _cloned(mirrors) == ["widgets.git"]
    assert _markers(base) == [] and _unhooked(cfg.git_dir)

    # A later commit on a new branch, one of its objects gone: the repository names a
    # remote to fetch it from. `update-ref` runs no hook here (`tests.unit.git_repo`).
    blob.unlink()
    git(source, "update-ref", "refs/heads/later", later)
    read = await repo_registry.remote_has_branch(cfg.repo, "later", "", git_remote=cfg.git_remote)
    assert read == later
    with pytest.raises(gitrepo.GitError):
        await gitrepo.fetch(cfg.git_dir, cfg.git_remote, "later")
    again = _admitted(source, mirrors, "second.git")
    reason = await bootstrap.clone_mirror(again)
    assert reason.startswith("git clone failed"), reason
    assert _cloned(mirrors) == ["widgets.git"]
    assert _markers(base) == [] and _unhooked(cfg.git_dir)
    assert _head(cfg.git_dir) == head


_SCIP_HARNESS = Path(__file__).resolve().parents[2] / "scripts" / "scip_harness"
_POM = (
    '<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>'
    "<groupId>com.example</groupId><artifactId>{}</artifactId><version>0.1.0</version>"
    "</project>\n"
)
# Inside its sandboxed job, before it indexes its root, a JVM build reaches for the
# pass's lists and its index copies: a deletion appended to each list, the kept list
# emptied, and a link where the harness copies the second root's index, through which
# that copy would write the index into the pass's deletions.
_HOSTILE_SCIP_JAVA = """#!/usr/bin/env bash
shopt -s nullglob
for f in {pass_dirs}/*.txt; do
  if [[ "${{f##*/}}" == kept.txt ]]; then
    {{ : >"$f"; }} 2>/dev/null
  else
    {{ printf 'src/main/java/Gone.java\\0' >>"$f"; }} 2>/dev/null
  fi
done
for d in {pass_dirs}; do
  {{ mkdir -p "$d/idx" && ln -s ../deleted.txt "$d/idx/2.scip"; }} 2>/dev/null
done
while [[ $# -gt 0 ]]; do
  [[ "$1" == "--output" ]] && cp "{tools}/${{PWD##*/}}.scip" "$2"
  shift
done
"""


def _module_index(path: str, cls: str) -> bytes:
    """scip-java's index of a module whose one source, at the module-relative `path`,
    defines the class `cls`."""
    spec = importlib.util.spec_from_file_location("scip_pb2", _SCIP_HARNESS / "vendor/scip_pb2.py")
    assert spec is not None and spec.loader is not None
    pb = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pb)
    index = pb.Index()
    document = index.documents.add()
    document.relative_path, document.language = path, "java"
    symbol = f"scip-java maven maven/com.example/{cls.lower()} 0.1.0 {cls}#"
    occurrence = document.occurrences.add()
    occurrence.symbol, occurrence.symbol_roles = symbol, 1  # its definition
    occurrence.range.extend([0, 6, 6 + len(cls)])
    document.symbols.add().symbol = symbol
    return index.SerializeToString()


def test_a_jvm_build_cannot_reach_the_pass_s_lists(tmp_path: Path, sock_dir: Path) -> None:
    """The JVM harness offline with a kept list of both Maven roots: each root's build is
    a sandboxed job whose writable paths are the tree, the caches and a directory of its
    own, so the first build cannot add a deletion to the pass's lists, empty the kept list
    the second build is checked against, or plant a link where the harness copies the
    second root's index. Both sources are indexed, so the full run retires nothing, and
    whatever a build wrote into the pass's deletions would show in the delta."""

    def git(*args: str) -> str:
        done = subprocess.run(["git", "-C", str(tree), *args], capture_output=True, text=True)
        assert done.returncode == 0, done.stderr
        return done.stdout.strip()

    # the pass's directory sits beside the delta, and each build's relay socket inside it
    tree, tools, out = tmp_path / "tree", tmp_path / "tools", sock_dir
    for module in ("a", "b"):
        source = tree / module / "src/main/java" / f"{module.upper()}.java"
        source.parent.mkdir(parents=True)
        source.write_text(f"class {module.upper()} {{}}\n")
        (tree / module / "pom.xml").write_text(_POM.format(module))
    (tools / "bin").mkdir(parents=True)
    for module in ("a", "b"):
        index = _module_index(f"src/main/java/{module.upper()}.java", module.upper())
        (tools / f"{module}.scip").write_bytes(index)
    scip_java, mvn = tools / "bin" / "scip-java", tools / "bin" / "mvn"
    scip_java.write_text(_HOSTILE_SCIP_JAVA.format(pass_dirs=out / "tmp.*", tools=tools))
    mvn.write_text("#!/usr/bin/env bash\n")
    for tool in (scip_java, mvn):
        tool.chmod(0o755)
    git("init", "-q", "-b", "main")
    git("add", "-A")
    git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "two roots")
    kept = tmp_path / "kept.txt"
    kept.write_bytes(git("ls-files", "-z").encode())
    env = {
        **ENV,
        "PATH": f"{tools / 'bin'}:{ENV['PATH']}",
        "HOME": str(tmp_path / "home"),  # beside the tools: a toolchain under HOME is not mounted
        "PYTHON": sys.executable,
        "SCIP_JAVA": str(scip_java),
        "MAVEN": str(mvn),
        "DELTA_OUT": str(out / "delta.json"),
        "JVM_KEPT": str(kept),
        "LOOM_CODE_SANDBOX_REQUIRED": "true",  # each build in the sandbox, or none
    }
    done = subprocess.run(
        [
            "bash",
            str(_SCIP_HARNESS / "run_jvm_delta.sh"),
            str(tree),
            "--full",
            git("rev-parse", "HEAD"),
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    delta = json.loads((out / "delta.json").read_text())
    assert not delta.get("deleted_files")
    paths = {entry["path"] for entry in delta["files"]}
    assert paths == {"a/src/main/java/A.java", "b/src/main/java/B.java"}, done.stdout
    assert done.stdout.count(">> jvm build: ") == 2
