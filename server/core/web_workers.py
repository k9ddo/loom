"""Default uvicorn worker count for the image (run as a module it prints the
count, which `scripts/serve.sh` uses when LOOM_WEB_WORKERS is unset): one per
CPU this process may run on, bounded by the memory it may use, and never more
than `MAX_WORKERS`.

CPUs: the scheduler affinity (a cpuset; `nproc` would read OMP_NUM_THREADS),
lowered by the tightest CPU quota on this process's own cgroup path, v2
`cpu.max` or v1 `cpu.cfs_quota_us`, at every level up to the mount root. The
path comes from /proc/self/cgroup, so a container in the host's cgroup
namespace still finds its limit. Memory: the tightest of `memory.max` /
`memory.limit_in_bytes` along the same path and MemTotal, at
`WORKER_MEMORY_BYTES` per process. Never below one.

`loom code backfill` sizes its worker processes with the same count, on the
memory still free (`free=True`, `free_memory`): it starts beside a running server
or ClickHouse, so what they hold is not its to use.
"""

from __future__ import annotations

import math
import os
import sys
from collections.abc import Callable
from pathlib import Path

# Memory budget per web process: a busy one with a real embedder and an
# indexed code namespace holds several hundred MB.
WORKER_MEMORY_BYTES = 1024 * 1024 * 1024
# Each process opens its own ClickHouse pool and calibrates its embedder at boot;
# past this, more processes add load on a shared host rather than throughput.
MAX_WORKERS = 8
_UNLIMITED = 1 << 60
CGROUP_ROOT = Path("/sys/fs/cgroup")


def _read(p: Path) -> str | None:
    try:
        return p.read_text().strip()
    except OSError:
        return None


def _cgroup_dirs(proc_cgroup: str, root: Path, controller: str) -> list[Path]:
    """The process's cgroup directory for `controller` and each ancestor up to the
    mount root, most specific first ("" = the v2 unified hierarchy)."""
    out: list[Path] = []
    for line in proc_cgroup.splitlines():
        parts = line.split(":", 2)
        if len(parts) != 3:
            continue
        _, ctrls, rel = parts
        if controller == "":
            if ctrls != "":
                continue
            base = root
        else:
            if controller not in ctrls.split(","):
                continue
            base = root / ctrls
            if not base.is_dir():
                base = root / controller
        p = base / rel.lstrip("/")
        while True:
            out.append(p)
            if p == base:
                break
            p = p.parent
    return out


def _min_limit(dirs: list[Path], read: Callable[[Path], float | None]) -> float:
    vals = [v for v in (read(d) for d in dirs) if v is not None]
    return min(vals) if vals else math.inf


def _number(raw: str | None) -> float | None:
    """A cgroup value as a number; None (no limit) when it does not parse."""
    try:
        return float(raw) if raw else None
    except ValueError:
        return None


def _v2_cpu(d: Path) -> float | None:
    quota, _, period = (_read(d / "cpu.max") or "").partition(" ")
    q, p = _number(quota), _number(period)
    return q / p if q and p else None


def _v1_cpu(d: Path) -> float | None:
    q, p = _number(_read(d / "cpu.cfs_quota_us")), _number(_read(d / "cpu.cfs_period_us"))
    return q / p if q and q > 0 and p else None


def _v2_mem(d: Path) -> float | None:
    return _number(_read(d / "memory.max"))  # "max" does not parse: no limit


def _v1_mem(d: Path) -> float | None:
    limit = _number(_read(d / "memory.limit_in_bytes"))
    return None if limit is None or limit >= _UNLIMITED else limit


def _working_set(d: Path, usage: str, inactive: str) -> float:
    """What the cgroup holds that the kernel cannot drop: its usage less the file
    cache on the inactive list."""
    used = _number(_read(d / usage)) or 0.0
    for line in (_read(d / "memory.stat") or "").splitlines():
        name, _, value = line.partition(" ")
        if name == inactive:
            return max(0.0, used - (_number(value) or 0.0))
    return used


def _v2_mem_free(d: Path) -> float | None:
    limit = _v2_mem(d)
    return None if limit is None else limit - _working_set(d, "memory.current", "inactive_file")


def _v1_mem_free(d: Path) -> float | None:
    limit = _v1_mem(d)
    if limit is None:
        return None
    return limit - _working_set(d, "memory.usage_in_bytes", "total_inactive_file")


def _meminfo_bytes(meminfo: str, field: str) -> float:
    for line in meminfo.splitlines():
        if line.startswith(field + ":"):
            kib = _number(line.split()[1])
            if kib is not None:
                return kib * 1024
    return math.inf


def available_cpus() -> int:
    """CPUs this process may run on (Linux affinity; elsewhere the CPU count)."""
    if sys.platform == "linux":
        return len(os.sched_getaffinity(0))
    return os.cpu_count() or 1


def cpu_limit(
    *, cpus: int | None = None, proc_cgroup: str | None = None, root: Path = CGROUP_ROOT
) -> int:
    """CPUs this process may keep busy: the affinity, lowered by the CPU quota
    (rounded down, at least one)."""
    if cpus is None:
        cpus = available_cpus()
    if proc_cgroup is None:
        proc_cgroup = _read(Path("/proc/self/cgroup")) or ""
    quota = min(
        _min_limit(_cgroup_dirs(proc_cgroup, root, ""), _v2_cpu),
        _min_limit(_cgroup_dirs(proc_cgroup, root, "cpu"), _v1_cpu),
    )
    return max(1, cpus if quota == math.inf else min(cpus, math.floor(quota)))


def memory_limit(
    *, proc_cgroup: str | None = None, meminfo: str | None = None, root: Path = CGROUP_ROOT
) -> float:
    """Bytes this process may use: the tightest cgroup memory limit, else MemTotal
    (infinite where neither can be read)."""
    if proc_cgroup is None:
        proc_cgroup = _read(Path("/proc/self/cgroup")) or ""
    if meminfo is None:
        meminfo = _read(Path("/proc/meminfo")) or ""
    return min(
        _min_limit(_cgroup_dirs(proc_cgroup, root, ""), _v2_mem),
        _min_limit(_cgroup_dirs(proc_cgroup, root, "memory"), _v1_mem),
        _meminfo_bytes(meminfo, "MemTotal"),
    )


def process_share(memory: float | None = None, *, chdb: bool, workers: int) -> float:
    """Bytes of `memory` (`memory_limit()` by default) one web process may count as its
    own: half of it on chDB, whose engine shares the process, else an equal share among
    the container's `workers` processes. Infinite when the limit cannot be read."""
    if memory is None:
        memory = memory_limit()
    return memory / 2 if chdb else memory / max(1, workers)


def free_memory(
    *, proc_cgroup: str | None = None, meminfo: str | None = None, root: Path = CGROUP_ROOT
) -> float:
    """Bytes still free to this process: the least of MemAvailable and each cgroup
    limit less the cgroup's working set (infinite where none can be read)."""
    if proc_cgroup is None:
        proc_cgroup = _read(Path("/proc/self/cgroup")) or ""
    if meminfo is None:
        meminfo = _read(Path("/proc/meminfo")) or ""
    return min(
        _min_limit(_cgroup_dirs(proc_cgroup, root, ""), _v2_mem_free),
        _min_limit(_cgroup_dirs(proc_cgroup, root, "memory"), _v1_mem_free),
        _meminfo_bytes(meminfo, "MemAvailable"),
    )


def default_workers(
    *,
    cpus: int | None = None,
    proc_cgroup: str | None = None,
    meminfo: str | None = None,
    root: Path = CGROUP_ROOT,
    free: bool = False,
) -> int:
    """`free` counts the memory still free instead of the limits (`free_memory`).
    Where it cannot be read (no /proc/meminfo and no cgroup limit, as off Linux) the
    free count is one: nothing says a second process fits."""
    if proc_cgroup is None:
        proc_cgroup = _read(Path("/proc/self/cgroup")) or ""
    if meminfo is None:
        meminfo = _read(Path("/proc/meminfo")) or ""
    if free:
        mem = free_memory(proc_cgroup=proc_cgroup, meminfo=meminfo, root=root)
    else:
        mem = memory_limit(proc_cgroup=proc_cgroup, meminfo=meminfo, root=root)
    n = float(min(cpu_limit(cpus=cpus, proc_cgroup=proc_cgroup, root=root), MAX_WORKERS))
    if mem == math.inf:
        return 1 if free else int(n)
    n = min(n, mem // WORKER_MEMORY_BYTES)
    return max(1, int(n))


if __name__ == "__main__":
    print(default_workers())
