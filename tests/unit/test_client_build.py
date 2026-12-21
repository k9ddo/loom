"""server/core/client_build.py: the build `X-Loom-SDK` names, and the first build of each
first-party client that serves the per-item read defaults."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType

import pytest

from server.core import client_build
from server.core.client_build import PER_ITEM_RELEASE, ClientBuild, at_least, parse

ROOT = Path(__file__).resolve().parents[2]
PREVIOUS = json.loads((ROOT / "tests/fixtures/previous_release.json").read_text())["clients"]


def _script(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, ROOT / f"scripts/release/{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


prepare = _script("prepare")
previous_release = _script("previous_release")


def _version(version: str) -> tuple[int, int, int]:
    build = parse(f"any/{version}")
    assert build is not None, version
    return build.version


@pytest.mark.parametrize(
    ("header", "build"),
    [
        ("loom-py/1.5.0", ClientBuild("loom-py", (1, 5, 0))),
        ("loom-ts/1.5", ClientBuild("loom-ts", (1, 5, 0))),
        ("loom-go/0.2.0-rc.1", ClientBuild("loom-go", (0, 2, 0))),
        ("loom-java/0.1.0-SNAPSHOT", ClientBuild("loom-java", (0, 1, 0))),
        ("loom-py/1.5.0+local.3", ClientBuild("loom-py", (1, 5, 0))),
        ("loom-py/1.5.0.dev1", ClientBuild("loom-py", (1, 5, 0))),
        ("loom-py/123456789.0.0", ClientBuild("loom-py", (123456789, 0, 0))),
        ("loom-py/1234567890.0.0", None),
        # Past the digits `int` converts: no build, never a failed request.
        (f"loom-py/{'1' * 5000}.0.0", None),
        (f"loom-py/1.5.{'3' * 5000}", None),
        ("loom-py/1.5.0.1", None),
        ("loom-py/1.5.0 extra", None),
        ("Loom-Py/1.5.0", None),
        ("loom-py/v1.5.0", None),
        ("loom-py", None),
        (f"{'x' * 33}/1.0.0", None),
        ("", None),
        (None, None),
    ],
)
def test_the_header_parses_as_the_pattern_says(
    header: str | None, build: ClientBuild | None
) -> None:
    assert parse(header) == build


def test_a_client_the_map_does_not_name_is_no_build() -> None:
    assert not at_least(parse("my-script/99.0.0"))
    assert not at_least(None)


@pytest.mark.parametrize(
    ("client", "older"), [("loom-go", "0.1.9"), ("loom-ruby", "0.1.0"), ("loom-rust", "0.1.2")]
)
def test_a_build_below_its_clients_entry_is_an_earlier_one(client: str, older: str) -> None:
    assert not at_least(parse(f"{client}/{older}"))
    assert at_least(parse(f"{client}/0.2.0"))
    assert at_least(parse(f"{client}/0.2.1"))


def test_each_entry_is_the_next_minor_above_the_highest_released_version() -> None:
    assert set(PER_ITEM_RELEASE) == set(PREVIOUS)
    for client, released in PREVIOUS.items():
        major, minor, _ = _version(released)
        assert _version(PER_ITEM_RELEASE[client]) == (major, minor + 1, 0), client


def test_this_tree_gives_every_other_client_its_entry() -> None:
    """The clients that keep their version across server releases already name it here."""
    for client, (path, pattern) in previous_release.CLIENTS.items():
        if client in prepare.ENTRIES:
            continue
        match = pattern.search((ROOT / path).read_text())
        assert match is not None, path
        assert _version(match["v"]) >= _version(PER_ITEM_RELEASE[client]), (client, match["v"])


def test_the_release_check_holds_the_clients_that_carry_the_servers_version() -> None:
    """`prepare.py check` refuses a release below their entry and accepts the entry."""
    assert set(prepare.ENTRIES) | set(previous_release.CLIENTS) == set(PER_ITEM_RELEASE)
    for client, pin in prepare.ENTRIES.items():
        entry = PER_ITEM_RELEASE[client]
        assert prepare.read(pin) == entry
        major, minor, _ = _version(entry)
        below = f"{major}.{minor - 1}.9" if minor else f"{major - 1}.99.0"
        assert prepare.below_entries(entry) == []
        assert (
            pin.path,
            f"{client}'s per-item entry is {entry}: the release {below} is below it",
        ) in (prepare.below_entries(below))


def test_the_earlier_automatic_reads_are_reads() -> None:
    from server.core.per_item_scope import CensusClass
    from server.operations.content import CENSUS

    assert {CENSUS.get(name) for name in client_build.EARLIER_AUTOMATIC_READS} == {CensusClass.READ}
