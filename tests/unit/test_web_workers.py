"""The image's default web worker count (`server.core.web_workers`)."""

from __future__ import annotations

import math
import os
import sys
from pathlib import Path

import pytest

from server.core import web_workers
from server.core.web_workers import MAX_WORKERS, WORKER_MEMORY_BYTES, default_workers

GB = 1024**3
BIG_MEM = "MemTotal:       134217728 kB\n"  # 128 GiB


def _w(root: Path, rel: str, name: str, value: str) -> None:
    d = root / rel.lstrip("/")
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text(value + "\n")


def test_unlimited_container_gets_one_per_cpu(tmp_path: Path) -> None:
    _w(tmp_path, "/", "cpu.max", "max 100000")
    assert default_workers(cpus=6, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 6


def test_a_large_host_is_capped(tmp_path: Path) -> None:
    got = default_workers(cpus=64, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path)
    assert got == MAX_WORKERS


def test_cpu_quota_rounds_down_to_at_least_one(tmp_path: Path) -> None:
    """A worker past the quota is throttled, not served."""
    _w(tmp_path, "/", "cpu.max", "250000 100000")
    assert default_workers(cpus=32, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 2
    _w(tmp_path, "/", "cpu.max", "50000 100000")
    assert default_workers(cpus=32, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 1


def test_memory_limit_bounds_the_count(tmp_path: Path) -> None:
    _w(tmp_path, "/", "memory.max", str(WORKER_MEMORY_BYTES // 2))
    assert default_workers(cpus=6, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 1
    _w(tmp_path, "/", "memory.max", str(3 * WORKER_MEMORY_BYTES + 1))
    assert default_workers(cpus=6, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 3


def test_host_memory_bounds_the_count(tmp_path: Path) -> None:
    meminfo = f"MemTotal:       {2 * GB // 1024} kB\n"
    assert default_workers(cpus=6, proc_cgroup="0::/\n", meminfo=meminfo, root=tmp_path) == 2


def test_host_memory_counts_as_read(tmp_path: Path) -> None:
    """A small host gets no worker its memory cannot hold."""
    small = f"MemTotal:       {int(3.3 * GB) // 1024} kB\n"
    assert default_workers(cpus=8, proc_cgroup="0::/\n", meminfo=small, root=tmp_path) == 3
    eight = "MemTotal:        8029428 kB\n"  # an 8 GiB host, a little under nominal
    assert default_workers(cpus=8, proc_cgroup="0::/\n", meminfo=eight, root=tmp_path) == 7


def test_a_cgroup_value_that_does_not_parse_is_no_limit(tmp_path: Path) -> None:
    _w(tmp_path, "/", "cpu.max", "garbage 100000")
    _w(tmp_path, "/", "memory.max", "unexpected")
    assert default_workers(cpus=3, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 3


def test_never_below_one(tmp_path: Path) -> None:
    _w(tmp_path, "/", "memory.max", str(64 * 1024 * 1024))
    assert default_workers(cpus=4, proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 1


def test_host_cgroup_namespace_reads_the_process_path(tmp_path: Path) -> None:
    # --cgroupns=host: the mount root is unlimited, the limit sits on the scope.
    _w(tmp_path, "/", "cpu.max", "max 100000")
    _w(tmp_path, "/system.slice/docker-abc.scope", "cpu.max", "100000 100000")
    cg = "0::/system.slice/docker-abc.scope\n"
    assert default_workers(cpus=14, proc_cgroup=cg, meminfo=BIG_MEM, root=tmp_path) == 1


def test_an_ancestor_limit_binds(tmp_path: Path) -> None:
    _w(tmp_path, "/kubepods/pod1", "cpu.max", "200000 100000")
    _w(tmp_path, "/kubepods/pod1/ctr", "cpu.max", "max 100000")
    cg = "0::/kubepods/pod1/ctr\n"
    assert default_workers(cpus=16, proc_cgroup=cg, meminfo=BIG_MEM, root=tmp_path) == 2


def test_cgroup_v1_quota_and_memory(tmp_path: Path) -> None:
    cg = "12:memory:/docker/abc\n4:cpu,cpuacct:/docker/abc\n1:name=systemd:/docker/abc\n"
    _w(tmp_path, "/cpu,cpuacct/docker/abc", "cpu.cfs_quota_us", "200000")
    _w(tmp_path, "/cpu,cpuacct/docker/abc", "cpu.cfs_period_us", "100000")
    _w(tmp_path, "/memory", "memory.limit_in_bytes", str(9223372036854771712))
    assert default_workers(cpus=8, proc_cgroup=cg, meminfo=BIG_MEM, root=tmp_path) == 2
    _w(tmp_path, "/memory/docker/abc", "memory.limit_in_bytes", str(WORKER_MEMORY_BYTES))
    assert default_workers(cpus=8, proc_cgroup=cg, meminfo=BIG_MEM, root=tmp_path) == 1


def test_cgroup_v1_namespaced_mount_reads_the_root(tmp_path: Path) -> None:
    # The controller mount is the container's own group; /proc still names /docker/<id>.
    cg = "4:cpu,cpuacct:/docker/abc\n"
    _w(tmp_path, "/cpu,cpuacct", "cpu.cfs_quota_us", "100000")
    _w(tmp_path, "/cpu,cpuacct", "cpu.cfs_period_us", "100000")
    assert default_workers(cpus=8, proc_cgroup=cg, meminfo=BIG_MEM, root=tmp_path) == 1


def test_cgroup_v1_unlimited_quota(tmp_path: Path) -> None:
    cg = "4:cpu,cpuacct:/\n"
    _w(tmp_path, "/cpu,cpuacct", "cpu.cfs_quota_us", "-1")
    _w(tmp_path, "/cpu,cpuacct", "cpu.cfs_period_us", "100000")
    assert default_workers(cpus=6, proc_cgroup=cg, meminfo=BIG_MEM, root=tmp_path) == 6


@pytest.mark.skipif(sys.platform != "linux", reason="scheduler affinity is Linux-only")
def test_affinity_not_omp_threads(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("OMP_NUM_THREADS", "64")
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: {0})
    assert default_workers(proc_cgroup="0::/\n", meminfo=BIG_MEM, root=tmp_path) == 1


def test_cpus_default_to_this_platforms_count(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(web_workers, "available_cpus", lambda: 3)
    assert default_workers(proc_cgroup="", meminfo=BIG_MEM, root=tmp_path) == 3


def test_cpu_limit_is_the_affinity_lowered_by_the_quota(tmp_path: Path) -> None:
    _w(tmp_path, "/", "cpu.max", "250000 100000")
    assert web_workers.cpu_limit(cpus=32, proc_cgroup="0::/\n", root=tmp_path) == 2
    assert web_workers.cpu_limit(cpus=1, proc_cgroup="0::/\n", root=tmp_path) == 1


def test_free_memory_counts_what_the_host_has_left(tmp_path: Path) -> None:
    """A process that starts beside others (`free`) is sized by MemAvailable."""
    meminfo = BIG_MEM + f"MemAvailable:   {int(3.5 * GB) // 1024} kB\n"
    assert default_workers(cpus=6, proc_cgroup="0::/\n", meminfo=meminfo, root=tmp_path) == 6
    args = {"cpus": 6, "proc_cgroup": "0::/\n", "meminfo": meminfo, "root": tmp_path}
    assert default_workers(**args, free=True) == 3


def test_free_memory_is_the_least_of_what_the_host_and_its_cgroups_have_left(
    tmp_path: Path,
) -> None:
    meminfo = BIG_MEM + f"MemAvailable:   {3 * GB // 1024} kB\n"
    args = {"proc_cgroup": "0::/\n", "meminfo": meminfo, "root": tmp_path}
    assert web_workers.free_memory(**args) == 3 * GB
    _w(tmp_path, "/", "memory.max", str(6 * GB))
    _w(tmp_path, "/", "memory.current", str(5 * GB))
    assert web_workers.free_memory(**args) == GB  # the cgroup's limit less its usage
    assert web_workers.free_memory(proc_cgroup="", meminfo="", root=tmp_path) == math.inf


def test_free_memory_that_cannot_be_read_counts_one(tmp_path: Path) -> None:
    """No /proc/meminfo and no cgroup limit: nothing says a second process fits beside
    what already runs. The limits' own count stays bounded by the CPUs."""
    args = {"cpus": 10, "proc_cgroup": "", "meminfo": "", "root": tmp_path}
    assert default_workers(**args, free=True) == 1
    assert default_workers(**args) == MAX_WORKERS
    total_only = {**args, "meminfo": BIG_MEM}  # MemTotal, no MemAvailable
    assert default_workers(**total_only, free=True) == 1


def test_free_memory_is_a_cgroup_limit_less_its_working_set(tmp_path: Path) -> None:
    """The container's limit, less what its processes hold; the file cache the kernel
    can drop is not held."""
    meminfo = BIG_MEM + "MemAvailable:   134217728 kB\n"
    _w(tmp_path, "/", "memory.max", str(6 * GB))
    _w(tmp_path, "/", "memory.current", str(5 * GB))
    _w(tmp_path, "/", "memory.stat", f"anon {3 * GB}\ninactive_file {GB + GB // 2}\n")
    args = {"cpus": 8, "proc_cgroup": "0::/\n", "meminfo": meminfo, "root": tmp_path}
    assert default_workers(**args) == 6
    assert default_workers(**args, free=True) == 2  # 6 - (5 - 1.5) = 2.5 GiB
    _w(tmp_path, "/", "memory.current", str(7 * GB))  # over its limit: still one
    assert default_workers(**args, free=True) == 1


def test_free_memory_under_cgroup_v1(tmp_path: Path) -> None:
    cg = "12:memory:/docker/abc\n"
    meminfo = BIG_MEM + "MemAvailable:   134217728 kB\n"
    _w(tmp_path, "/memory/docker/abc", "memory.limit_in_bytes", str(4 * GB))
    _w(tmp_path, "/memory/docker/abc", "memory.usage_in_bytes", str(3 * GB))
    _w(tmp_path, "/memory/docker/abc", "memory.stat", f"total_inactive_file {2 * GB}\n")
    args = {"cpus": 8, "proc_cgroup": cg, "meminfo": meminfo, "root": tmp_path}
    assert default_workers(**args, free=True) == 3  # 4 - (3 - 2) = 3 GiB
