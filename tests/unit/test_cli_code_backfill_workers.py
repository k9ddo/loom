"""`loom code backfill --workers N`.

The hand-out (`Workers`) is tested against workers on real pipes run by threads:
batches come back in batch order, the header batches are written before a source
batch starts, nothing is handed out after a hold, and a worker that dies names its
batch. The rest runs the real command, `loom code backfill`, in spawned processes on
stubbed stores: a worker runs its batches under the same bindings as the command's own
batch, it stops inside its batch and then retires when the command, its workers or
their whole process group is signalled or killed, and a worker that cannot start or
retire fails the command. They need no ClickHouse and no server, so they are unit
tests; each starts three interpreters and takes a few seconds. Two workers cut 1000
files every 125 and 600 every 75; one process cuts them every 200 and 150."""

from __future__ import annotations

import contextvars
import dataclasses
import functools
import json
import logging
import math
import multiprocessing
import os
import signal
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli import code_backfill_workers as pool

# --- the hand-out, against threads on real pipes -------------------------------------


class _Exited:
    """A worker process that has exited with `code` (its sentinel reads at once)."""

    def __init__(self, code: int) -> None:
        self._r, w = os.pipe()
        os.close(w)
        self.exitcode = code

    @property
    def sentinel(self) -> int:
        return self._r

    def join(self) -> None:
        return None


def _thread_workers(
    n: int, log: list[str], *, slow: str = "", held: str = "", dies: str = ""
) -> pool.Workers:
    """N workers, each a thread on its own pipe: it logs when each batch starts and ends,
    counts a file per path, holds the batch whose first path is `held`, and exits (code
    9) in the batch whose first path is `dies`."""
    lock = threading.Lock()
    workers = []
    for i in range(1, n + 1):
        mine, theirs = multiprocessing.Pipe()

        def _serve(conn: Any = theirs) -> None:
            while True:
                try:
                    _kind, group, paths = conn.recv()
                except EOFError:
                    return
                with lock:
                    log.append(f"start {paths[0]} {group}")
                if paths[0] == dies:
                    conn.close()
                    return
                if paths[0] == slow:
                    time.sleep(0.3)
                with lock:
                    log.append(f"end {paths[0]}")
                conn.send(("done", {"files": len(paths)}, "held" if paths[0] == held else ""))

        threading.Thread(target=_serve, daemon=True).start()
        workers.append(pool._Worker(number=i, process=_Exited(9), conn=mine))
    return pool.Workers(workers)


async def _index(workers: pool.Workers, batches: list[tuple[int, list[str]]]) -> list[Any]:
    return [(b, c["files"], h) async for b, _p, c, h in workers.index_batches(batches)]


def test_batches_come_back_in_batch_order_and_headers_are_written_first() -> None:
    import asyncio

    log: list[str] = []
    workers = _thread_workers(3, log, slow="b.h")
    batches = [(0, ["a.h"]), (1, ["b.h", "c.h"]), (3, ["x.cpp"]), (4, ["y.cpp", "z.cpp"])]
    assert asyncio.run(_index(workers, batches)) == [(0, 1, ""), (1, 2, ""), (3, 1, ""), (4, 2, "")]
    sources = [i for i, e in enumerate(log) if e.startswith(("start x.cpp", "start y.cpp"))]
    assert min(sources) > log.index("end b.h")  # the slow header batch ended first
    # each batch names its group, so a worker knows when to read the headers again
    assert {e.split()[2] for e in log if e.startswith("start")} == {"headers", "sources"}


def test_nothing_is_handed_out_after_a_held_batch_and_what_ran_beside_it_is_counted() -> None:
    import asyncio

    log: list[str] = []
    workers = _thread_workers(2, log, slow="a.py", held="b.py")
    batches = [(i, [f"{c}.py"]) for i, c in enumerate("abcdef")]
    # b is held while a still runs: a comes back first, then b, and nothing else ran
    assert asyncio.run(_index(workers, batches)) == [(0, 1, ""), (1, 1, "held")]
    assert sorted(e for e in log if e.startswith("start")) == [
        "start a.py sources",
        "start b.py sources",
    ]


def test_a_worker_that_exits_in_a_batch_names_the_batch_and_its_exit_code() -> None:
    import asyncio

    workers = _thread_workers(2, [], dies="c.py")
    batches = [(0, ["a.py"]), (200, ["c.py", "d.py"])]
    with pytest.raises(SystemExit, match=r"exited 9 during the index batch at 200 \(2 files\)"):
        asyncio.run(_index(workers, batches))


def test_the_edge_pass_takes_its_batches_in_any_order() -> None:
    import asyncio

    log: list[str] = []
    workers = _thread_workers(2, log, slow="a.py")
    got = asyncio.run(workers.edge_batches([(0, ["a.py"]), (1, ["b.py", "c.py"])]))
    assert sorted(c["files"] for c in got) == [1, 2]
    assert {e.split()[2] for e in log if e.startswith("start")} == {"edges"}


# --- the real command, in spawned processes ------------------------------------------


def _note(path: str, **event: Any) -> None:
    with open(path, "a") as f:
        f.write(json.dumps({"pid": os.getpid(), **event}) + "\n")


def _events(path: Path) -> list[dict[str, Any]]:
    return [json.loads(ln) for ln in path.read_text().splitlines()] if path.exists() else []


def _plain(value: Any) -> Any:
    """A context value as it can be compared across processes."""
    if value is None or isinstance(value, str | int | float | bool):
        return value
    if isinstance(value, tuple | list):
        return [_plain(v) for v in value]
    if type(value) is dict:
        return {str(k): _plain(v) for k, v in value.items()}
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _plain(getattr(value, f.name)) for f in dataclasses.fields(value)}
    return type(value).__qualname__  # a span, a decimal context: per process by nature


def _context_probe(run: Any) -> dict[str, Any]:
    """What a batch runs under: every context variable, and the process-wide state the
    command sets up (logging, the SIGTERM handler, the umask, the wired seams, the
    enrollment and model-work admission)."""
    from server.auth.directory import directory
    from server.core import retirement
    from server.core.model_work_gate import get_model_work_gate

    umask = os.umask(0)
    os.umask(umask)
    try:
        directory()
        wired = True
    except Exception:  # noqa: BLE001 — unwired is what the probe reports
        wired = False
    root = logging.getLogger()
    return {
        "context": {
            v.name: _plain(x) for v, x in contextvars.copy_context().items() if v.name != "_task"
        },
        "log_level": root.level,
        "stderr_handler": any(getattr(h, "stream", None) is sys.stderr for h in root.handlers),
        "sigterm": getattr(signal.getsignal(signal.SIGTERM), "__name__", ""),
        "umask": umask,
        "wired": wired,
        "admitted": (get_model_work_gate().active, retirement.get_gate().active),
        "namespace": run.cfg.namespace,
        "model": run.model,
    }


def _prepare(log: str, opts: dict[str, Any]) -> None:
    """The stores and providers of a spawned command or worker: a client that only
    opens, a registry holding acme/code-x, an active configuration whose model is
    a fake model, a checkout of 1000 paths, and a run whose batches note the context
    they run in. The workers this process starts are prepared the same way."""
    import asyncio

    from server.cli import _ch, code_backfill
    from server.code.app.index import bootstrap, repo_registry
    from server.code.store.index import CodeRepo
    from server.core import ch as ch_mod
    from server.core import pg_profile, settings_overrides
    from server.core.ch import sequential_reads_active
    from server.embedding import embedder
    from server.embedding.fake import FakeNGramEmbedder
    from server.insights.app import provider_command
    from server.settings import settings

    role = "worker" if opts.get("is_worker") else "command"
    settings.code_self_service_enabled = True
    settings.code_repos_root = opts["root"]
    row = {"org": "acme", "namespace": "code-x", "repo": "acme/x", "active": True}
    os.makedirs(repo_registry.row_git_dir(row), exist_ok=True)

    class _Client:
        connected = False

        async def connect(self) -> None:
            self.connected = True

        async def disconnect(self) -> None:
            self.connected = False

    client = _Client()
    saved = Path(opts["root"]) / "state.json"  # the namespace's state rows, kept across runs
    state: dict[str, str] = json.loads(saved.read_text()) if saved.exists() else {}

    async def _noop(*_a: object, **_k: object) -> None:
        return None

    async def _true(*_a: object, **_k: object) -> bool:
        return True

    async def _rows(self: object) -> list[dict[str, Any]]:
        if opts.get("unread") and role == "worker":
            raise RuntimeError("registry unreachable")
        _note(log, role=role, event="registry read")
        return [row]

    async def _enroll() -> None:
        from server.core import retirement

        _note(log, role=role, event="enrolled")
        retirement.get_gate().enrolled = True

    async def _load() -> None:
        embedder._cached = FakeNGramEmbedder(dim=384)

    async def _retire(*_a: object) -> bool:
        _note(log, role=role, event="retired")
        return not (opts.get("retire_fails") and role == "worker")

    async def _get_state(self: object, org: str, ns: str, key: str) -> str:
        return state.get(key, "")

    async def _set_state(self: object, org: str, ns: str, key: str, value: str, **_k: Any) -> None:
        state[key] = value
        saved.write_text(json.dumps(state))
        _note(log, role=role, event="state", key=key, value=value)

    async def _close_index(_repo: object, counters: dict[str, int], *_a: object, **k: Any) -> None:
        _note(log, role=role, event="closed", files=counters["files"])
        if k.get("republish", True):
            await _republish(_repo)

    async def _republish(*_a: object) -> None:
        _note(log, role=role, event="republished")

    class _Run:
        def __init__(self, repo: Any, cfg: Any, args: Any, kw: dict[str, Any]) -> None:
            self.repo, self.cfg, self.args, self.org, self.ns = repo, cfg, args, kw["org"], kw["ns"]
            emb = kw["embedder"]
            self.model = self.model_name = emb.model_name if emb else ""
            self.counters = code_backfill.index_counters()
            self.edges = code_backfill.edge_counters()

        async def batch(self, paths: list[str]) -> str:
            _note(log, role=role, event="batch", first=paths[0], probe=_context_probe(self))
            if opts.get("live"):
                await _write_and_resolve(self, paths)
            if opts.get("block"):
                try:
                    await asyncio.sleep(120)
                finally:
                    _note(log, role=role, event="cancelled")
                    # what a round writes on its way out (`RoundReads.__aexit__`)
                    await asyncio.sleep(1.0)
                    _note(log, role=role, event="flushed")
            if paths[0] == opts.get("slow"):
                await asyncio.sleep(1.0)
            if paths[0] == opts.get("held"):
                return "acme's model calls are switched off"
            self.counters["files"] += len(paths)
            return ""

        async def edge_batch(self, paths: list[str]) -> str:
            live = await _resolve(self, paths[0]) if opts.get("live") else None
            seq = sequential_reads_active()
            _note(log, role=role, event="edges", first=paths[0], live=live, seq=seq)
            if paths[0] == opts.get("slow"):
                await asyncio.sleep(1.0)
            self.edges["files"] += len(paths)
            if paths[0] == opts.get("edge_fails"):
                # an edge write failed in this batch, in one file's ingest
                self.edges["errors"] += 1
                code_backfill.count_unwritten(self.edges, {"code_edges": 3})
            return code_backfill.write_failed(self.edges)

    written = Path(opts["root"]) / "written.txt"

    async def _live_path_set(self: object, org: str, ns: str) -> list[str]:
        return written.read_text().split() if written.exists() else []

    async def _file_identities(self: object, org: str, ns: str) -> list[tuple[str, str, str]]:
        return []  # the namespace holds no file the commit lacks

    rewritten = ["Base"] if opts.get("rebind") else []

    async def _rewritten(
        self: object, org: str, ns: str, since: int, **_k: Any
    ) -> list[tuple[str, str]]:
        # the classes whose bases the edge pass wrote; the round after it writes none
        assert sequential_reads_active()  # read after the workers' inserts
        found, rewritten[:] = [(cls, "f1.py") for cls in rewritten], []
        return found

    async def _python(self: object, org: str, ns: str, lang: str) -> list[str]:
        return [f"f{i}.py" for i in range(opts.get("files", 1000))]

    async def _subclasses(
        self: object, org: str, ns: str, ids: list[str], **_k: Any
    ) -> list[dict[str, Any]]:
        assert sequential_reads_active()
        row = {"path": "f7.py", "from_symbol_id": "Sub", "to_symbol_id": "Base"}
        return [row] if "Base" in ids else []

    async def _resolve(run: Any, path: str) -> int:
        # the import resolver's own oracle, as a file's ingest reads it
        from server.code.app.index.ingest_resolve import _live_paths

        live = await _live_paths(run.repo, "acme", "code-x", SimpleNamespace(path=path))
        return len(live or ())

    async def _write_and_resolve(run: Any, paths: list[str]) -> None:
        await _resolve(run, paths[0])  # this batch's files resolve against the set as read
        _append(paths)  # and then land in the index
        await asyncio.sleep(0.3)

    def _append(paths: list[str]) -> None:
        with written.open("a") as f:
            f.write("\n".join(paths) + "\n")

    async def _open(cls: object, repo: object, cfg: Any, args: Any, head: str, **kw: Any) -> Any:
        return _Run(repo, cfg, args, kw)

    async def _head(*_a: object) -> str:
        return "f" * 40

    async def _paths(*_a: object) -> tuple[list[str], list[str]]:
        paths = [f"f{i}.py" for i in range(opts.get("files", 1000))]
        return paths, paths

    ch_mod.get_client = lambda: client
    pg_profile.check_configured = _noop
    _ch.check_acceptance = _noop
    settings_overrides.refresh = _noop
    CodeRepo.registry_rows = _rows
    CodeRepo.get_state = _get_state
    CodeRepo.set_state = _set_state
    CodeRepo.live_path_set = _live_path_set
    CodeRepo.file_identities = _file_identities
    CodeRepo.inherits_written_since = _rewritten
    CodeRepo.edges_for_symbols = _subclasses
    CodeRepo.live_paths_for_lang = _python
    provider_command.register_process = _enroll
    provider_command.load_active_configuration = _load
    provider_command.drain_task_sets = _true
    provider_command.flush_registered_buffers = _true
    provider_command._retire_until = _retire
    code_backfill.connect_code_plane = _noop
    code_backfill._backfill_head = _head
    code_backfill._backfill_paths = _paths
    code_backfill._close_index = _close_index
    code_backfill._republish_counts = _republish
    bootstrap.record_backfill_stamps = _noop
    code_backfill._Run.open = classmethod(_open)  # type: ignore[method-assign,assignment]
    if not opts.get("is_worker"):
        # The workers this command starts run `_worker`, which stubs them the same way.
        worker = functools.partial(_worker, log, {**opts, "is_worker": True})
        pool._worker_main = worker  # type: ignore[assignment]


def _worker(log: str, opts: dict[str, Any], command: Any) -> None:
    """A worker process on the stubbed stores, entered as the pool enters one."""
    _prepare(log, opts)
    pool._worker_main(command)


def _command(argv: list[str], log: str, opts: dict[str, Any]) -> None:
    """`loom <argv>` in this process, on the stubbed stores; in its own process group
    when `group` is set, so a test can signal the command and its workers together."""
    if opts.get("group"):
        os.setpgid(0, 0)
    _prepare(log, opts)
    from server.cli.app import main

    sys.exit(main(argv))


def _spawn(tmp_path: Path, workers: int, **opts: Any) -> tuple[Any, Path]:
    log = tmp_path / f"events-{workers}.jsonl"
    argv = ["code", "backfill", "--org", "acme", "--namespace", "code-x", "--embed"]
    argv += ["--allow-fake-embedder", "--no-fetch", "--workers", str(workers)]
    proc = multiprocessing.get_context("spawn").Process(
        target=_command, args=(argv, str(log), {"root": str(tmp_path / "repos"), **opts})
    )
    proc.start()
    return proc, log


def _wait_for(check: Any, timeout: float = 60.0) -> Any:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        got = check()
        if got:
            return got
        time.sleep(0.1)
    raise AssertionError("timed out")


def _gone(pid: int) -> bool:
    """Whether `pid` has exited (a zombie waiting for its reaper has)."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    stat = Path(f"/proc/{pid}/stat")
    if not stat.exists():
        return False  # alive, and no /proc to tell a zombie: not gone
    try:
        status = stat.read_text()
    except FileNotFoundError:
        return True  # The process can be reaped after the existence check.
    return status.rsplit(")", 1)[1].split()[0] == "Z"


@pytest.mark.parametrize(
    ("read_error", "gone"), [(FileNotFoundError, True), (PermissionError, False)]
)
def test_worker_status_read_handles_reaping(
    monkeypatch: pytest.MonkeyPatch, read_error: type[OSError], gone: bool
) -> None:
    class _Stat:
        def exists(self) -> bool:
            return True

        def read_text(self) -> str:
            raise read_error

    monkeypatch.setattr(os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(f"{__name__}.Path", lambda _path: _Stat())
    if gone:
        assert _gone(12345)
    else:
        with pytest.raises(read_error):
            _gone(12345)


def test_a_worker_runs_its_batches_under_the_bindings_the_command_s_own_batch_runs_under(
    tmp_path: Path,
) -> None:
    """The same command with one process and with two: every context variable and the
    process-wide setup a batch sees is the same in a worker, so a binding added to the
    command reaches the workers without a list to keep."""
    one, one_log = _spawn(tmp_path, 1, files=10)
    two, two_log = _spawn(tmp_path, 2, files=1000)
    one.join(120)
    two.join(120)
    assert (one.exitcode, two.exitcode) == (0, 0)
    [command] = [e["probe"] for e in _events(one_log) if e["event"] == "batch"]
    in_workers = [e for e in _events(two_log) if e["event"] == "batch"]
    assert {e["role"] for e in in_workers} == {"worker"} and len(in_workers) == 8
    assert len({e["pid"] for e in in_workers}) == 2
    for e in in_workers:
        assert e["probe"] == command
    assert command["context"]["loom_traffic_class"] == ["background", "cli:code"]
    assert (command["namespace"], command["model"], command["wired"]) == (
        "code-x",
        "fake-ngram-384",
        True,
    )
    # each worker read the registry once enrolled, and retired when the run closed
    per_worker: dict[int, list[str]] = {}
    for e in _events(two_log):
        if e["role"] == "worker" and e["event"] in ("enrolled", "registry read", "retired"):
            per_worker.setdefault(e["pid"], []).append(e["event"])
    assert list(per_worker.values()) == [["enrolled", "registry read", "retired"]] * 2


def test_a_held_batch_on_real_workers_starts_nothing_more_and_what_ran_beside_it_is_counted(
    tmp_path: Path,
) -> None:
    proc, log = _spawn(tmp_path, 2, slow="f0.py", held="f125.py")
    proc.join(120)
    assert proc.exitcode == 1
    events = _events(log)
    assert sorted(e["first"] for e in events if e["event"] == "batch") == ["f0.py", "f125.py"]
    cursor = [e["value"] for e in events if e.get("key") == "backfill_cursor:index"]
    assert cursor == ["125"]
    assert [e["files"] for e in events if e["event"] == "closed"] == [125]
    # the held run republishes once, after its last state write
    written = [e["event"] for e in events if e["event"] in ("state", "republished")]
    assert written[-1] == "republished" and written.count("republished") == 1
    # the edge pass the run owes stays recorded for the next run
    owed = [e["value"] for e in events if e.get("key") == "backfill_edges_owed:index"]
    assert owed == ["workers"]


def test_an_edge_batch_that_fails_a_write_stops_the_run_and_a_resume_runs_the_pass(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    """A worker's edge batch returns with a failed write while another still runs. No
    third batch is handed out, and the run exits 1 naming the rows the worker counted,
    with no watermark, its cursor at the end of the index phase and the pass owed. A
    resume with one process runs the pass, and only that clean pass clears the record."""
    first, first_log = _spawn(tmp_path, 2, files=600, slow="f75.py", edge_fails="f0.py")
    first.join(120)
    assert first.exitcode == 1  # one failed file in 600 would not fail the run; the rows do
    assert (
        "failed writes left up to 3 rows out of the index (second edge pass: code_edges 3)"
        in capfd.readouterr().err
    )
    events = _events(first_log)
    assert sorted(e["first"] for e in events if e["event"] == "edges") == ["f0.py", "f75.py"]
    state = {e["key"]: e["value"] for e in events if e["event"] == "state"}
    assert state == {"backfill_edges_owed:index": "workers", "backfill_cursor:index": "600"}
    resume, resume_log = _spawn(tmp_path, 1, files=600)
    resume.join(120)
    assert resume.exitcode == 0
    events = _events(resume_log)
    assert [e["first"] for e in events if e["event"] == "batch"] == []
    firsts = [e["first"] for e in events if e["event"] == "edges"]
    assert firsts == ["f0.py", "f150.py", "f300.py", "f450.py"]
    owed = [e["value"] for e in events if e.get("key") == "backfill_edges_owed:index"]
    assert owed == [""]  # cleared once the pass ran without errors


def test_a_run_with_another_worker_count_resumes_at_the_cursor(tmp_path: Path) -> None:
    """Two workers cut 1000 files every 125 and stop at the batch held at 250, one
    batch running beside it. One process, which cuts every 200, resumes at 250: it
    indexes every file from there once and none before it."""
    first, first_log = _spawn(tmp_path, 2, held="f250.py")
    first.join(120)
    assert first.exitcode == 1
    cursor = [e["value"] for e in _events(first_log) if e.get("key") == "backfill_cursor:index"]
    assert cursor == ["125", "250"]
    resume, resume_log = _spawn(tmp_path, 1)
    resume.join(120)
    assert resume.exitcode == 0
    events = _events(resume_log)
    firsts = [e["first"] for e in events if e["event"] == "batch"]
    assert firsts == ["f250.py", "f400.py", "f600.py", "f800.py"]
    cursor = [e["value"] for e in events if e.get("key") == "backfill_cursor:index"]
    assert cursor == ["400", "600", "800", "1000", ""]
    assert [e["files"] for e in events if e["event"] == "closed"] == [750]


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGKILL])
def test_a_terminated_or_killed_command_leaves_no_worker_running(
    tmp_path: Path, sig: signal.Signals
) -> None:
    """Both workers are in a two-minute batch. SIGTERM: the command stops them, they
    retire, and it exits 143 at once. SIGKILL: the command cannot, and its closed pipes
    stop them just the same."""
    proc, log = _spawn(tmp_path, 2, block=True)

    def _in_batches() -> list[int]:
        pids = [e["pid"] for e in _events(log) if e["event"] == "batch"]
        return pids if len(pids) == 2 else []

    pids = _wait_for(_in_batches)
    started = time.monotonic()
    os.kill(proc.pid, sig)
    proc.join(60)
    assert proc.exitcode == (143 if sig == signal.SIGTERM else -signal.SIGKILL)
    _wait_for(lambda: all(_gone(p) for p in pids))
    assert time.monotonic() - started < 60
    retired = {e["pid"] for e in _events(log) if e["event"] == "retired"}
    assert set(pids) <= retired


def test_a_worker_whose_retirement_fails_fails_the_command(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    """The command still writes its durable end (the owed pass cleared, `git_head`,
    the counts) before it reports the workers that did not retire, as one process
    retires after its command has returned: a rerun repeats nothing."""
    proc, log = _spawn(tmp_path, 2, files=400, retire_fails=True)
    proc.join(120)
    assert proc.exitcode == 1
    assert "backfill workers did not retire cleanly (worker 1 exited 1" in capfd.readouterr().err
    events = [e for e in _events(log) if e["role"] == "command"]
    state = {e["key"]: e["value"] for e in events if e["event"] == "state"}
    assert state["git_head"] == "f" * 40 and state["backfill_edges_owed:index"] == ""
    kinds = [e["event"] for e in events]
    watermark = next(i for i, e in enumerate(events) if e.get("key") == "git_head")
    assert "republished" in kinds[watermark:]  # the counts carry the new watermark


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_to_the_whole_group_stops_each_batch_before_its_worker_retires(
    tmp_path: Path, sig: signal.Signals
) -> None:
    """A terminal's Ctrl-C, `timeout` and a systemd stop signal every process of the
    group: each worker's own handler cancels its command, and the batch, awaited in
    that command's task, unwinds before the worker retires."""
    proc, log = _spawn(tmp_path, 2, block=True, group=True)

    def _in_batches() -> list[int]:
        pids = [e["pid"] for e in _events(log) if e["event"] == "batch"]
        return pids if len(pids) == 2 else []

    pids = _wait_for(_in_batches)
    os.killpg(proc.pid, sig)
    proc.join(60)
    assert proc.exitcode != 0
    _wait_for(lambda: all(_gone(p) for p in pids))
    for pid in pids:
        mine = [e["event"] for e in _events(log) if e["pid"] == pid]
        # cancelled once: the batch's own cleanup completes before the worker retires
        assert mine.index("cancelled") < mine.index("flushed") < mine.index("retired")


async def test_a_sigterm_after_the_parent_pipe_closes_lets_the_batch_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from collections.abc import Callable

    from server.cli._proc import cancel_on_sigterm

    loop = asyncio.get_running_loop()
    on_term: Callable[[], None] | None = None
    flushed = False

    def _install(sig: signal.Signals, handler: Callable[[], None]) -> None:
        nonlocal on_term
        assert sig == signal.SIGTERM
        on_term = handler

    monkeypatch.setattr(loop, "add_signal_handler", _install)
    monkeypatch.setattr(loop, "remove_signal_handler", lambda _sig: None)
    reader, writer = multiprocessing.Pipe()

    async def _batch() -> None:
        nonlocal flushed
        try:
            writer.close()
            await asyncio.Future()
        finally:
            assert on_term is not None
            on_term()
            await asyncio.sleep(0)
            flushed = True

    with reader, writer, pytest.raises(SystemExit, match="run stopped during its batch"):
        await cancel_on_sigterm(pool._until_closed(reader, _batch(), 1))
    assert flushed


async def test_parent_pipe_close_stops_a_batch_during_timeout_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from collections.abc import Callable

    from server.cli._proc import cancel_on_sigterm

    loop = asyncio.get_running_loop()
    add_reader = loop.add_reader
    pipe_seen = asyncio.Event()
    reader, writer = multiprocessing.Pipe()

    def _watch_pipe(fd: int, callback: Callable[[], None]) -> None:
        def _on_readable() -> None:
            callback()
            pipe_seen.set()

        add_reader(fd, _on_readable)

    monkeypatch.setattr(loop, "add_reader", _watch_pipe)

    async def _batch() -> None:
        try:
            async with asyncio.timeout(0):
                try:
                    await asyncio.Future()
                finally:
                    writer.close()
                    await pipe_seen.wait()
        except TimeoutError:
            return  # the timeout alone lets the worker continue

    with reader, writer, pytest.raises(SystemExit, match="run stopped during its batch"):
        await cancel_on_sigterm(pool._until_closed(reader, _batch(), 1))
    assert pipe_seen.is_set()


def test_the_edge_pass_in_a_worker_resolves_imports_to_files_another_worker_wrote(
    tmp_path: Path,
) -> None:
    """The import resolver caches the namespace's live paths per process. Two workers
    write their batches; in the edge pass each one resolves against every file written,
    its own and the other's, as one process would."""
    proc, log = _spawn(tmp_path, 2, live=True)
    proc.join(120)
    assert proc.exitcode == 0
    edges = [e for e in _events(log) if e["event"] == "edges"]
    assert {e["role"] for e in edges} == {"worker"} and len({e["pid"] for e in edges}) == 2
    assert {e["live"] for e in edges} == {1000}


def test_the_files_below_a_rewritten_class_are_resolved_again_across_the_workers(
    tmp_path: Path,
) -> None:
    """Once the pass ends, a file below a class whose bases it wrote goes to a worker
    once more, and the round after it finds nothing to redo."""
    proc, log = _spawn(tmp_path, 2, rebind=True)
    proc.join(120)
    assert proc.exitcode == 0
    edges = [e for e in _events(log) if e["event"] == "edges"]
    again = [e for e in edges if e["first"] == "f7.py"]
    assert len(again) == 1 and again[0]["role"] == "worker"
    assert edges[-1] == again[0]  # after every batch of the pass
    assert again[0]["seq"] and not any(e["seq"] for e in edges[:-1])


def test_a_write_that_fails_when_a_file_is_resolved_again_fails_the_run_and_keeps_the_pass_owed(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    """The rows a worker's failed write left out in the second resolution count as the
    pass's: the run exits 1 naming them, and the pass stays owed for a resume."""
    proc, log = _spawn(tmp_path, 2, rebind=True, edge_fails="f7.py")
    proc.join(120)
    assert proc.exitcode == 1
    assert "(second edge pass: code_edges 3)" in capfd.readouterr().err
    owed = [e["value"] for e in _events(log) if e.get("key") == "backfill_edges_owed:index"]
    assert owed == ["workers"]  # recorded before the pass, never cleared


def test_a_worker_that_cannot_open_its_run_fails_the_command_with_its_reason(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    proc, log = _spawn(tmp_path, 2, unread=True)
    proc.join(120)
    assert proc.exitcode == 1
    err = capfd.readouterr().err
    assert "exited 1 before its run opened; its error is above" in err
    assert "BrokenPipeError" not in err  # the other worker leaves quietly
    assert "repository registry" in err.lower()  # the worker's own one-line reason
    assert not [e for e in _events(log) if e["event"] == "batch"]


def test_a_run_starts_no_more_workers_than_either_pass_has_batches() -> None:
    import argparse
    import contextlib

    from server.cli.code_backfill import _workers_for

    args = argparse.Namespace(workers=4)
    assert isinstance(_workers_for(args, "h", 1, 1), contextlib.nullcontext)
    assert isinstance(_workers_for(args, "h", 0, 0), contextlib.nullcontext)


def test_each_worker_is_told_how_many_the_run_started(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its share of the CPUs is among the workers started, not the count asked for."""
    import argparse

    from server.cli.code_backfill import _workers_for

    opened: list[int] = []
    monkeypatch.setattr(pool, "opened", lambda n, _args, _head: opened.append(n))
    _workers_for(argparse.Namespace(workers=8), "h", 2, 0)
    assert opened == [2]

    commands: list[Any] = []
    end = SimpleNamespace(close=lambda: None)
    process = SimpleNamespace(start=lambda: None)
    spawn = SimpleNamespace(
        Pipe=lambda: (end, end),
        Process=lambda *, target, args, name: commands.append(args[0]) or process,
    )
    monkeypatch.setattr(pool, "_SPAWN", spawn)
    pool._start(1, 2, argparse.Namespace(workers=8), "h")
    assert (commands[0].workers, commands[0].backfill_worker.started) == (8, 2)


def _host(monkeypatch: pytest.MonkeyPatch, *, cpus: int, free_gib: int) -> None:
    """A host with `cpus` CPUs and `free_gib` GiB of free memory, room for as many
    processes."""
    from server.core import web_workers

    def _default_workers(*, free: bool) -> int:
        assert free  # the memory still free, not the limit
        return min(cpus, free_gib, web_workers.MAX_WORKERS)

    monkeypatch.setattr(web_workers, "default_workers", _default_workers)
    monkeypatch.setattr(web_workers, "cpu_limit", lambda: cpus)
    monkeypatch.setattr(web_workers, "free_memory", lambda: float(free_gib * 1024**3))


@pytest.mark.parametrize(
    ("cpus", "free_gib", "files", "workers", "embedding"),
    [
        (64, 60, 50_000, 8, 8),  # at most 8
        (32, 60, 50_000, 8, 4),
        (16, 60, 50_000, 8, 2),
        (15, 60, 50_000, 7, 1),
        (8, 60, 50_000, 4, 1),  # one per two CPUs, one per eight that embed
        (2, 60, 50_000, 1, 1),
        (1, 60, 50_000, 1, 1),
        (32, 3, 50_000, 3, 3),  # one per GiB of free memory
        (32, 0, 50_000, 1, 1),
        (32, 60, 99, 1, 1),  # a small repair stays in this process
        (32, 60, 120, 2, 2),  # one per 50 files
        (32, 60, 0, 1, 1),
    ],
)
def test_a_run_that_names_no_count_is_sized_from_the_host_and_its_files(
    monkeypatch: pytest.MonkeyPatch,
    cpus: int,
    free_gib: int,
    files: int,
    workers: int,
    embedding: int,
) -> None:
    """`embedding` is the count when a local model embeds the run's chunks inline: a
    worker is started only for eight CPUs of its own to embed on. One with a token budget
    runs one inference at a time on every CPU, and a worker would hold another copy."""
    from server.embedding.local_models import PINNED

    _host(monkeypatch, cpus=cpus, free_gib=free_gib)
    small, budgeted = PINNED["bge-small"], PINNED["qwen3-0.6b"]
    assert pool.sized(files, hosted=False, model=None, reused=False) == workers
    assert pool.sized(files, hosted=False, model=None, reused=True) == workers
    assert pool.sized(files, hosted=False, model=small, reused=True) == workers
    assert pool.sized(files, hosted=False, model=small, reused=False) == embedding
    assert pool.sized(files, hosted=True, model=None, reused=False) == 1  # provider calls
    assert pool.sized(files, hosted=False, model=budgeted, reused=False) == 1
    assert pool.sized(files, hosted=False, model=budgeted, reused=True) == 1


@pytest.mark.parametrize(
    ("cpus", "free_gib", "embedding", "reused"),
    [
        (32, 60, 4, 8),  # a copy for every worker the CPUs give
        (32, 12, 4, 4),  # 12.9 GB less 32 streams' 3.5 GB holds four 2.25 GB copies
        (32, 9, 2, 2),  # 9.7 GB less 3.5 GB holds two (three at 85 MB a stream)
        (32, 8, 2, 2),  # 8.6 GB less 3.5 GB holds two
        (32, 6, 1, 1),  # 6.4 GB less 3.5 GB holds one
        (32, 2, 1, 1),  # not even the streams fit: the command's own process
        (8, 6, 1, 2),  # 6.4 GB less 8 streams' 0.9 GB holds two
    ],
)
def test_a_model_too_large_for_a_worker_s_gib_has_a_copy_for_each_worker_in_free_memory(
    monkeypatch: pytest.MonkeyPatch, cpus: int, free_gib: int, embedding: int, reused: int
) -> None:
    """`local:arctic-m-v2` counts 2.25 GB loaded and 110 MB more for each stream
    embedding a long text. The run's streams are one per CPU whatever its worker count,
    and each worker that embeds a chunk loads its own copy, whether the run embeds most of
    its chunks or few."""
    from server.embedding.local_models import PINNED

    _host(monkeypatch, cpus=cpus, free_gib=free_gib)
    arctic = PINNED["arctic-m-v2"]
    assert arctic.footprint is not None and arctic.max_batch_tokens is None
    assert pool.sized(50_000, hosted=False, model=arctic, reused=False) == embedding
    assert pool.sized(50_000, hosted=False, model=arctic, reused=True) == reused


def test_a_model_s_footprint_bounds_no_count_where_free_memory_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """There `default_workers` already counts one, and nothing is divided by infinity."""
    from server.core import web_workers
    from server.embedding.local_models import PINNED

    _host(monkeypatch, cpus=32, free_gib=60)
    monkeypatch.setattr(web_workers, "default_workers", lambda *, free: 1)
    monkeypatch.setattr(web_workers, "free_memory", lambda: math.inf)
    assert pool.sized(50_000, hosted=False, model=PINNED["arctic-m-v2"], reused=True) == 1


@pytest.mark.parametrize(
    ("flag", "setting", "model", "reused", "edge_pass", "workers"),
    [
        (None, 0, "local:bge-small", False, True, 4),  # sized for the model's streams
        (None, 0, "local:qwen3-0.6b", False, True, 1),  # a token budget: no streams
        (None, 0, "local:qwen3-0.6b", True, True, 1),  # each worker would load the model
        (2, 0, "local:qwen3-0.6b", False, True, 2),  # the flag still wins
        (None, 0, "local:arctic-m-v2", False, True, 4),  # 60 GiB holds a copy for each
        (None, 0, "local:arctic-m-v2", True, True, 8),
        (None, 0, "local", True, True, 8),  # the default alias, bge-small
        (None, 0, "local:bge-small", True, True, 8),  # vectors copied: sized for extraction
        (None, 0, None, False, True, 8),  # no inline embedding: no provider call to multiply
        (None, 0, "text-embedding-3-small", False, True, 1),  # a hosted embedder
        (None, 0, "text-embedding-3-small", True, True, 1),  # it embeds what is not copied
        (None, 0, "local:bge-small", False, False, 1),  # workers would add an edge pass
        (None, 3, "local:bge-small", False, True, 3),  # the operator's setting
        (None, 3, "text-embedding-3-small", False, False, 3),
        (2, 3, "local:bge-small", False, True, 2),  # the flag wins
        (1, 3, "local:bge-small", True, True, 1),
        (12, 0, "local:bge-small", False, True, 12),
        (12, 0, "text-embedding-3-small", False, False, 12),
    ],
)
def test_the_flag_then_the_setting_then_the_host_set_the_worker_count(
    monkeypatch: pytest.MonkeyPatch,
    flag: int | None,
    setting: int,
    model: str | None,
    reused: bool,
    edge_pass: bool,
    workers: int,
) -> None:
    import argparse

    from server.cli.code_backfill import _worker_count
    from server.settings import settings

    _host(monkeypatch, cpus=32, free_gib=60)
    monkeypatch.setattr(settings, "code_backfill_workers", setting)
    monkeypatch.setattr(settings, "embedding_provider", "")
    embedder = SimpleNamespace(model_name=model) if model else None
    args = argparse.Namespace(workers=flag)
    count = _worker_count(args, 50_000, embedder, edge_pass=edge_pass, reused=reused)
    assert count == workers


def test_the_command_names_no_worker_count_by_default() -> None:
    import argparse

    from server.cli.code import register_code_cli

    parser = argparse.ArgumentParser()
    register_code_cli(parser.add_subparsers(dest="cmd"))
    assert parser.parse_args(["code", "backfill"]).workers is None
    assert parser.parse_args(["code", "backfill", "--workers", "3"]).workers == 3


def test_a_worker_killed_by_a_signal_is_named_so_not_sent_to_an_error_that_is_not_there() -> None:
    assert pool._ended(-9) + pool._above(-9) == "was killed by SIGKILL (out of memory?)"
    assert pool._ended(1) + pool._above(1) == "exited 1; its error is above"
