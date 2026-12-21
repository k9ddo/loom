#!/usr/bin/env python3
"""Write `tests/fixtures/previous_release.json`: each first-party client's name and the
highest version any release tag gives it, read from the tags' trees.

`server/core/client_build.py` takes each client's per-item entry as the next minor above
that version, and `tests/unit/test_client_build.py` recomputes the entries from this file.
The file stays pinned so later servers keep the entries: run by hand (`make
previous-release`), never in CI. Standard library only.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "tests" / "fixtures" / "previous_release.json"

# A release tag: a final or a candidate.
_TAG = re.compile(r"v\d+\.\d+\.\d+(-rc\.\d+)?")
# Where each client names its version in a tree, and the pattern that reads it.
CLIENTS: dict[str, tuple[str, re.Pattern[str]]] = {
    "loom-go": ("sdk/go/client.go", re.compile(r'^const Version = "(?P<v>[^"]+)"$', re.M)),
    "loom-py": (
        "sdk/python/loom/_version.py",
        re.compile(r'^__version__ = "(?P<v>[^"]+)"$', re.M),
    ),
    "loom-ruby": (
        "sdk/ruby/lib/clickhouse/loom/version.rb",
        re.compile(r'^\s*VERSION = "(?P<v>[^"]+)"$', re.M),
    ),
    "loom-rust": ("sdk/rust/Cargo.toml", re.compile(r'^version = "(?P<v>[^"]+)"$', re.M)),
    "loom-ts": (
        "sdk/typescript/package.json",
        re.compile(r'^  "version": "(?P<v>[^"]+)",$', re.M),
    ),
}


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout


def _release(version: str) -> tuple[int, int, int]:
    """A version as (major, minor, patch), its suffix dropped."""
    major, minor, patch = (re.split(r"[-+]", version, maxsplit=1)[0].split(".") + ["0"])[:3]
    return int(major), int(minor), int(patch)


def _version_at(tag: str, path: str, pattern: re.Pattern[str]) -> str | None:
    """The version `path` names in `tag`'s tree; None where the tree has no such file."""
    shown = subprocess.run(
        ["git", "show", f"{tag}:{path}"], cwd=ROOT, capture_output=True, text=True
    )
    if shown.returncode != 0:
        return None
    match = pattern.search(shown.stdout)
    return match["v"] if match else None


def highest() -> dict[str, str]:
    """Each client's highest version over every release tag that names one."""
    tags = [t for t in _git("tag", "--list", "v*").split() if _TAG.fullmatch(t)]
    found: dict[str, str] = {}
    for tag in tags:
        for client, (path, pattern) in CLIENTS.items():
            version = _version_at(tag, path, pattern)
            held = found.get(client)
            if version and (held is None or _release(version) > _release(held)):
                found[client] = version
    return dict(sorted(found.items()))


def main() -> int:
    clients = highest()
    if set(clients) != set(CLIENTS):
        print(f"no release tag names {sorted(set(CLIENTS) - set(clients))}", file=sys.stderr)
        return 1
    held = json.loads(OUT.read_text()) if OUT.exists() else {}
    OUT.write_text(json.dumps({**held, "clients": clients}, indent=2) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}: {clients}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
