"""Loom Lite's pinned dependencies (lite/hatch_build.py): the lock's pins for the
server's extras, and an extra with wheels on some platforms only, under its marker.
The hook imports hatchling, which the test environment does not install, so a stub
stands in for its base class."""

from __future__ import annotations

import importlib.util
import sys
import tomllib
import types
from pathlib import Path
from typing import Any

import pytest

from server.core import paths
from tests.unit.workflow_expressions import expression_value

LITE = paths.REPO_ROOT / "lite"


@pytest.fixture
def hook(monkeypatch: pytest.MonkeyPatch) -> Any:
    interface = types.ModuleType("hatchling.metadata.plugin.interface")
    interface.MetadataHookInterface = object  # type: ignore[attr-defined]
    for name in ("hatchling", "hatchling.metadata", "hatchling.metadata.plugin"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, interface.__name__, interface)
    spec = importlib.util.spec_from_file_location("lite_hatch_build", LITE / "hatch_build.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_platform_extra_adds_its_pins_under_its_marker(
    hook: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock = {
        ("aws",): ["boto3==1.44.13", "tzdata==2026.4 ; sys_platform == 'win32'"],
        ("aws", "lemma"): [
            "boto3==1.44.13",
            "lemmagen3==3.5.2",
            "pybind11==3.1.0 ; python_full_version < '3.14'",
            "tzdata==2026.4 ; sys_platform == 'win32'",
        ],
    }
    monkeypatch.setattr(hook, "locked", lambda root, extras: lock[tuple(extras)])
    marker = "sys_platform == 'darwin'"
    assert hook.pinned(Path("."), ["aws"], {"lemma": marker}) == [
        "boto3==1.44.13",
        "tzdata==2026.4 ; sys_platform == 'win32'",
        "lemmagen3==3.5.2 ; sys_platform == 'darwin'",
        "pybind11==3.1.0 ; (python_full_version < '3.14') and (sys_platform == 'darwin')",
    ]


def test_lite_pins_the_engine_release_the_preflight_names_and_says_when_pypi_lacks_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    import urllib.error

    from scripts.gates import lite_engine
    from server.core import chdb

    output = tmp_path / "github_output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    assert lite_engine.pinned() == chdb.MIN_CHDB_CORE
    monkeypatch.setattr(lite_engine, "published", lambda version: False)
    assert lite_engine.main([]) == 1
    assert capsys.readouterr().out.startswith(
        f"::error title=chdb-core {chdb.MIN_CHDB_CORE} is not on PyPI::"
    )
    assert lite_engine.main(["--report"]) == 0  # a pull request's warning
    assert lite_engine.main(["--release"]) == 0  # a release before it: no Lite, no wait
    monkeypatch.setattr(lite_engine, "published", lambda version: True)
    assert lite_engine.main([]) == 0
    assert output.read_text().split() == ["published=false"] * 3 + ["published=true"]

    def outage(version: str) -> bool:
        raise urllib.error.URLError("temporary failure in name resolution")

    # A PyPI outage warns in a report and fails a strict check: it proves nothing. A
    # release fails on it too, or the run would end green with its SDK held.
    monkeypatch.setattr(lite_engine, "published", outage)
    capsys.readouterr()
    assert lite_engine.main(["--report"]) == 0
    assert capsys.readouterr().out.startswith("::warning title=PyPI did not answer::")
    assert lite_engine.main(["--release"]) == 1
    assert capsys.readouterr().out.startswith("::error title=PyPI did not answer::")
    assert output.read_text().split()[-2:] == ["published=unknown"] * 2
    with pytest.raises(urllib.error.URLError):
        lite_engine.main([])


def _runs(job: dict[str, Any]) -> list[str]:
    return [str(s.get("run", "")) for s in job["steps"]]


def test_the_lite_workflow_waits_on_the_engine_and_runs_for_all_the_wheel_ships() -> None:
    import ast
    import re
    from fnmatch import fnmatch

    import yaml

    workflow = yaml.safe_load((paths.REPO_ROOT / ".github/workflows/lite.yml").read_text())
    jobs = workflow["jobs"]
    # One line when the engine is not on PyPI, not one install failure per cell, and
    # then no smoke.
    (engine,) = [s for s in jobs["engine"]["steps"] if s.get("id") == "engine"]
    assert engine["run"] == 'python3 scripts/gates/lite_engine.py "$MODE"'

    # A warning everywhere but a manual run of lite.yml itself, whose integration job
    # needs the engine: a release before it is published publishes no Lite instead,
    # and fails only when PyPI does not answer.
    def mode(event: str, **inputs: bool) -> object:
        known = {"github.event_name": event, **{f"inputs.{k}": v for k, v in inputs.items()}}
        # An input the run does not set reads as null, as on GitHub.
        context = {"N": None, "C": lambda name: known.get(name)}
        return expression_value(engine["env"]["MODE"], context)

    for event in ("pull_request", "push", "schedule"):
        assert mode(event) == "--report", event
    assert mode("workflow_dispatch") == ""
    # release.yml calls lite.yml from its tag push and from its manual dispatch.
    for event in ("push", "workflow_dispatch"):
        for dry_run in (True, False):
            assert mode(event, release=True, dry_run=dry_run) == "--release", (event, dry_run)
    assert jobs["integration"]["needs"] == "engine"
    assert jobs["smoke"]["if"] == "${{ needs.engine.outputs.published == 'true' }}"
    assert "engine" in jobs["smoke"]["needs"]
    cells = next(s["run"] for s in jobs["engine"]["steps"] if s.get("id") == "cells")
    assert '"windows-latest"' in cells
    selector = cells.split("lite='", 1)[1].split("'", 1)[0]
    for path in (
        "server/cli/_lite_child.py",
        "server/cli/lite_service.py",
        "server/cli/_lite_windows.py",
        "server/cli/serve.py",
        "server/cli/local_llm_preset.py",
        "server/core/file_lock.py",
    ):
        assert re.search(selector, path), path
    assert jobs["smoke"]["defaults"]["run"]["shell"] == "bash"
    (smoke,) = [s for s in jobs["smoke"]["steps"] if "lite_smoke.py" in s.get("run", "")]
    assert smoke["working-directory"] == "${{ runner.temp }}"
    triggers = workflow[True]  # YAML reads the key `on` as True
    pr = triggers["pull_request"]["paths"]
    # Everything the server wheel ships (hatch_build.py), and the SDK the smoke drives.
    tree = ast.parse((paths.REPO_ROOT / "hatch_build.py").read_text())
    (shipped,) = [
        ast.literal_eval(n.value)
        for n in tree.body
        if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "SHIPPED"
    ]
    for path in [*shipped, "server/x.py", "extractor/x.py", "docs/x.md", "sdk/python/loom/x.py"]:
        probe = f"{path}/x" if not Path(path).suffix else path
        assert any(fnmatch(probe, pattern) for pattern in pr), path
    assert triggers["push"]["branches"] == ["main"] and triggers["schedule"]


def test_only_lite_its_npx_launcher_and_the_python_sdk_wait_for_the_engine() -> None:
    import yaml

    jobs = yaml.safe_load((paths.REPO_ROOT / ".github/workflows/release.yml").read_text())["jobs"]
    # Preflight warns. Lite's engine check holds the wheels and their consumers.
    assert "python3 scripts/gates/lite_engine.py --report" in _runs(jobs["preflight"])
    assert "needs.pypi-lite.result == 'success'" in jobs["pypi"]["if"]
    assert "needs.pypi-lite.result == 'success'" in jobs["npm-lite"]["if"]

    def needs(job: dict) -> list[str]:
        value = job.get("needs", [])
        return [value] if isinstance(value, str) else list(value)

    waiting = {name for name, job in jobs.items() if {"lite", "pypi-lite"} & set(needs(job))}
    assert waiting == {"pypi-lite", "npm-lite", "pypi"}


@pytest.mark.parametrize("minor", [12, 13])
def test_lite_has_a_locked_re2_wheel_for_macos_14_on_apple_silicon(minor: int) -> None:
    from packaging.tags import cpython_tags, mac_platforms
    from packaging.utils import parse_wheel_filename

    lock = tomllib.loads((paths.REPO_ROOT / "uv.lock").read_text())
    (re2,) = [pkg for pkg in lock["package"] if pkg["name"] == "google-re2"]
    platforms = list(mac_platforms((14, 0), "arm64"))
    supported = set(cpython_tags((3, minor), abis=[f"cp3{minor}"], platforms=platforms))
    assert any(
        supported.intersection(parse_wheel_filename(Path(wheel["url"]).name)[3])
        for wheel in re2["wheels"]
    ), re2["version"]


def test_lite_runs_the_images_extras_and_lemma_where_it_has_wheels() -> None:
    config = tomllib.loads((LITE / "pyproject.toml").read_text())["tool"]["hatch"]["metadata"]
    hooks = config["hooks"]["custom"]
    server = next(r for r in hooks["requires"] if r.startswith("clickhouse-loom-server["))
    assert set(server.split("[")[1].split("]")[0].split(",")) == {
        "extractor",
        "local-embedder",
        "code",
        "aws",
    }
    # lemmagen3 publishes no Linux arm64 wheel, and Lite installs from wheels alone.
    assert hooks["platform_extras"] == {
        "lemma": "sys_platform == 'darwin' or (sys_platform == 'linux' and platform_machine == 'x86_64')"
    }
