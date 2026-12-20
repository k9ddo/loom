"""A sender of the server, the extractor or the source worker sends its credential and
its body to the address it was given. One place asks a client to follow a redirect: the
factory of the shared clients in `server/clients/_http.py`, which follow one within the
scheme, host and port of the request. Two modules read an address a redirect names:
`server/clients/recording.py`, a transcript link on the store's hosts, without the
token, and the source worker's sitemap reader, one redirect within its own origin. These
scans read every module of the three packages, the client commands of `server/cli` with
them; the commands' use of the standard library's openers is the one scan
`test_cli_no_redirect.py` holds."""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path

from tests.unit.opener_names import opener_names

ROOT = Path(__file__).resolve().parents[2]
_PACKAGES = ("server", "extractor/loom_extractor", "source_worker/loom_source_worker")
# The keyword a client library takes for whether it follows a redirect.
_FOLLOW = frozenset({"follow_redirects", "allow_redirects"})
# The keyword's name as a text or as an attribute a module assigns: no keyword to read.
_FOLLOW_UNREAD = re.compile(
    r"""["'](follow|allow)_redirects["']|\.(follow|allow)_redirects\s*=(?!=)"""
)
# Client libraries beside the one the senders use.
_OTHER_LIBRARIES = ("requests", "aiohttp", "urllib3", "httpcore", "http.client")


def _modules() -> Iterator[tuple[str, str, ast.Module]]:
    """Each module of the three packages: its path from the repository root, its text
    and its tree."""
    for package in _PACKAGES:
        for path in sorted((ROOT / package).rglob("*.py")):
            name = path.relative_to(ROOT).as_posix()
            text = path.read_text(encoding="utf-8")
            yield name, text, ast.parse(text)


def _of_another_library(dotted: str) -> bool:
    return any(dotted == lib or dotted.startswith(f"{lib}.") for lib in _OTHER_LIBRARIES)


def _taken(tree: ast.Module) -> list[str]:
    """Each name `tree` takes from a library in `_OTHER_LIBRARIES`, sorted: once where
    it is imported and once for each use, a use that is called ending in `()`."""
    found: list[str] = []
    bound: dict[str, str] = {}  # a name of the module -> the dotted name it stands for
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.partition(".")[0]
                if _of_another_library(alias.name):
                    found.append(alias.name)
                    bound[alias.asname or top] = alias.name if alias.asname else top
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            for alias in node.names:
                dotted = f"{node.module}.{alias.name}"
                if _of_another_library(dotted):
                    found.append(dotted)
                    bound[alias.asname or alias.name] = dotted
    if not bound:
        return found
    called = {id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)}
    inner = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name | ast.Attribute) and id(node) not in inner:
            head, dot, rest = ast.unparse(node).partition(".")
            dotted = f"{bound.get(head, '')}{dot}{rest}"
            if head in bound and _of_another_library(dotted):
                found.append(f"{dotted}()" if id(node) in called else dotted)
    return sorted(found)


def test_the_standard_library_opens_a_request_only_to_fetch_pinned_models() -> None:
    """Fails when a module names a function or class of the standard library that
    opens a request, called or not: such a request follows a redirect with every
    header it holds. `local_models.py` reads pinned model files with no credential,
    checks each by hash and each redirect's host before it follows it; the extractor's
    `stt/models.py` fetches pinned model files at image build with no credential and
    checks each by hash; `py_library_methods.py` holds the names as text, in a table
    of library names. The client commands are left to the scan of
    `test_cli_no_redirect.py`, which holds the openers they name."""
    found = {
        name: names
        for name, _, tree in _modules()
        if not name.startswith("server/cli/") and (names := opener_names(tree))
    }
    assert found == {
        "extractor/loom_extractor/stt/models.py": ["urlopen()"],
        "server/code/domain/extract/py_library_methods.py": [
            "build_opener",
            "install_opener",
            "urlopen",
            "urlretrieve",
        ],
        "server/embedding/local_models.py": ["build_opener()"],
    }


def test_only_the_shared_client_factory_asks_a_client_to_follow_a_redirect() -> None:
    """Fails when a call asks a client to follow a redirect, or leaves it to a value
    the scan cannot read, outside the factory of the shared clients (`True`, which its
    own send narrows to the request's scheme, host and port) and the tracker's read
    (`False`, or the client's default); when a module beside the factory holds the
    keyword's name as a text or assigns an attribute of that name; or when a module
    follows a redirect by hand that is not one of three, by the names those use. The
    factory reads the request a redirect names. `_vendor.py` raises `Redirected` with the
    address a redirect names, and `recording.py` reads that address. The sitemap reader
    also follows one by hand, by the status and `Location` this scan does not read, and
    its profile option shares the keyword's name: it sends through a transport, which
    follows none, and `test_sitemap_reader.py` holds it to one hop within its origin."""
    asked: dict[str, set[str]] = {}
    unread, hops, moved = set(), set(), set()
    for name, text, tree in _modules():
        for node in ast.walk(tree):
            if isinstance(node, ast.keyword) and node.arg in _FOLLOW:
                asked.setdefault(name, set()).add(ast.unparse(node.value))
        if _FOLLOW_UNREAD.search(text):
            unread.add(name)
        if re.search(r"\bnext_request\b", text):
            hops.add(name)
        if re.search(r"\b(Redirected|has_redirect_location)\b", text):
            moved.add(name)
    assert {name: values for name, values in asked.items() if values != {"False"}} == {
        "server/clients/_http.py": {"True", "False"},
        "server/clients/linear.py": {"False if strict else httpx.USE_CLIENT_DEFAULT"},
    }
    assert unread == {
        "server/clients/_http.py",
        "source_worker/loom_source_worker/readers/sitemap.py",
    }
    assert hops == {"server/clients/_http.py"}
    assert moved == {"server/clients/_vendor.py", "server/clients/recording.py"}


def test_no_other_http_client_library_is_imported() -> None:
    """Fails when a module takes a name from a client library whose senders these
    scans do not read, or one of the five modules that do takes another name or uses
    its name once more. The cloud credential refresh opens the one session its
    credential library sends with, and the classifier of another ClickHouse's failures
    names one error class of its driver. The three command modules name error and message
    classes of the standard library's client and open no connection with it."""
    found = {name: names for name, _, tree in _modules() if (names := _taken(tree))}
    assert found == {
        "server/cli/_client.py": [
            "http.client",
            "http.client.HTTPException",
            "http.client.HTTPMessage",
            "http.client.InvalidURL",
            "http.client.InvalidURL.__name__",
        ],
        "server/cli/_ingest_http.py": [
            "http.client",
            "http.client.InvalidURL",
            "http.client.InvalidURL",
            "http.client.InvalidURL.__name__",
        ],
        "server/cli/local_llm_preset.py": [
            "http.client",
            "http.client.HTTPException",
            "http.client.HTTPException",
        ],
        "server/core/remote_ch.py": ["aiohttp", "aiohttp.ClientConnectionError"],
        "server/llm/vertex_auth.py": ["requests.Session", "requests.Session()"],
    }
