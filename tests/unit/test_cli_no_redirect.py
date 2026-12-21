"""A client command of the server package sends each request to the address it was
given: a redirect is an answer with its status and one fixed sentence, and no request
goes to the address it names."""

from __future__ import annotations

import argparse
import ast
import contextlib
import json
import threading
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

import server.cli
from server.cli import _client, _ingest_http, app
from tests.unit.login_session import empty_home, refreshes, sign_in
from tests.unit.opener_names import opener_names

_TOKEN = "made-up-token"
_REDIRECTS = (301, 302, 303, 307, 308)
# What a sender answers a redirect with, whatever the answering party wrote.
_NOT_FOLLOWED = (
    "the address answers a redirect, which loom commands do not follow: "
    "give the address it redirects to"
)
# Where the `Location` of a redirect points: another host name and port, the answering
# server's own address with another path, and a path alone.
_LOCATIONS = ("another host", "the same host", "a relative path")
# One request as a server got it: its method, `Authorization` and declaration header.
_Got = tuple[str, str | None, str | None]


@dataclass
class _Stage:
    """Two servers on loopback ports. `first` answers every request `status` with a
    reason phrase that holds the address of `second`, a `Location` that points where
    `to` says and a JSON body whose `detail` repeats the `Location`; `second` answers
    200 with a JSON object. Each keeps what reached it."""

    first: str = ""
    second: str = ""
    status: int = 302
    to: str = "another host"
    at_first: list[_Got] = field(default_factory=list)
    at_second: list[_Got] = field(default_factory=list)

    def location(self, path: str) -> str:
        """The `Location` the first server answers a request for `path` with."""
        return {
            "another host": f"{self.second}{path}",
            "the same host": f"{self.first}/elsewhere{path}",
            "a relative path": f"/elsewhere{path}",
        }[self.to]

    def named_in(self, text: str) -> bool:
        """Whether `text` holds what a redirect of the first server names: the address
        of the second server, or the path its `Location` adds."""
        return self.second in text or "/elsewhere" in text


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args: Any) -> None:
        pass

    def got(self) -> _Got:
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        headers = self.headers
        return self.command, headers.get("Authorization"), headers.get("X-Loom-Session-Protection")

    def answer(
        self, status: int, body: bytes, location: str = "", phrase: str | None = None
    ) -> None:
        self.send_response(status, phrase)
        if location:
            self.send_header("Location", location)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture
def stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Stage]:
    """The two servers, under an empty home; both are closed when the case ends."""
    held = _Stage()

    class First(_Handler):
        def redirect(self) -> None:
            held.at_first.append(self.got())
            there = held.location(self.path)
            body = json.dumps({"detail": there}).encode()
            self.answer(held.status, body, there, f"see {held.second}/login")

        do_GET = do_POST = redirect

    class Second(_Handler):
        def keep(self) -> None:
            held.at_second.append(self.got())
            self.answer(200, b'{"stored": 1}')

        do_GET = do_POST = keep

    empty_home(monkeypatch, tmp_path)
    # The machine's own choices: a declaration the case did not make, and a proxy that
    # would stand between the case and its servers.
    monkeypatch.delenv("LOOM_SESSION_PROTECTION", raising=False)
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    with contextlib.ExitStack() as stack:
        servers = []
        for handler in (First, Second):
            one = ThreadingHTTPServer(("127.0.0.1", 0), handler)
            stack.callback(one.server_close)
            # `shutdown` waits one poll of the serving loop, so the poll is short.
            threading.Thread(
                target=one.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
            ).start()
            stack.callback(one.shutdown)
            servers.append(one)
        held.first = f"http://127.0.0.1:{servers[0].server_port}"
        # Another host name and another port than the first.
        held.second = f"http://localhost:{servers[1].server_port}"
        yield held


def _headers() -> dict[str, str]:
    return {"Content-Type": "application/json", "Authorization": f"Bearer {_TOKEN}"}


def _status_and_sentence(status: int) -> Any:
    return status, {"detail": _NOT_FOLLOWED}


def _line(status: int) -> str:
    return f"HTTP {status} {_NOT_FOLLOWED}"


# Each sender: its method, the call, and what it answers a redirect.
_SENDERS: dict[str, tuple[str, Callable[[str], Any], Callable[[int], Any]]] = {
    "_client.get_json": (
        "GET",
        lambda base: _client.get_json(f"{base}/v1/admin/workers.status", _TOKEN),
        _status_and_sentence,
    ),
    "_client.post_json": (
        "POST",
        lambda base: _client.post_json(f"{base}/v1/run.list", {}, _TOKEN),
        _status_and_sentence,
    ),
    "_client.post_bytes": (
        "POST",
        lambda base: _client.post_bytes(f"{base}/v1/knowledge.upload", b"text", _TOKEN),
        _status_and_sentence,
    ),
    "_client.post_op": (
        "POST",
        lambda base: _client.post_op(base, "run.list", {}, _TOKEN),
        _status_and_sentence,
    ),
    "_ingest_http.post_op": (
        "POST",
        lambda base: _ingest_http.post_op(base, _headers(), "run.list", {}, timeout=5.0),
        lambda status: _ingest_http.OpReply(status, {}, _line(status), 6),
    ),
    "_ingest_http.post_turn": (
        "POST",
        lambda base: _ingest_http.post_turn(
            base, _headers(), {}, use_import=False, thread_id="t", index=0, written=0
        ),
        lambda status: (6, {}, True),
    ),
}


@pytest.mark.parametrize("to", _LOCATIONS)
@pytest.mark.parametrize("status", _REDIRECTS)
@pytest.mark.parametrize("sender", _SENDERS)
def test_a_sender_answered_a_redirect_sends_nothing_to_the_address_it_names(
    sender: str, status: int, to: str, stage: _Stage, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a sender answered a redirect sends a request to the address the
    redirect names, on another host or on its own, sends its own request more than once,
    reads the redirect as anything but its status with the one sentence, or keeps the
    redirect's reason phrase, `Location` or body in what it answers or prints."""
    method, send, answered = _SENDERS[sender]
    stage.status, stage.to = status, to
    answer = send(stage.first)
    out = capsys.readouterr()
    assert stage.at_second == []
    assert stage.at_first == [(method, f"Bearer {_TOKEN}", None)]
    assert answer == answered(status)
    assert not stage.named_in(f"{answer!r}{out.out}{out.err}")
    if sender == "_ingest_http.post_turn":
        assert out.err == f"ERROR: thread t turn 0 failed: {_line(status)}\n"


def _exit_code(argv: list[str]) -> Any:
    """What the process of `loom <argv>` exits with."""
    parser = argparse.ArgumentParser(prog="loom")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for add in app._SUBCOMMAND_BUILDERS:
        add(sub)
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except SystemExit as stop:
        return stop.code


# Commands signed by the stored session: the op their line names, their words and the
# method of their request.
_SIGNED = {
    "workers.status": (["workers", "status"], "GET"),
    "knowledge.source.list": (
        ["knowledge", "source", "list", "--namespace", "docs", "--org", "acme"],
        "POST",
    ),
}


@pytest.mark.parametrize("to", _LOCATIONS)
@pytest.mark.parametrize("op", _SIGNED)
def test_a_session_token_reaches_only_the_server_it_signed_in_to(
    op: str,
    to: str,
    stage: _Stage,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a command signed by a stored session, whose server answers a redirect,
    sends the session's token or its declaration to the address the redirect names,
    prints that address's answer as the operation's, asks a refresh, or ends other than
    with exit 1 and the line of the redirect's status and the one sentence."""
    words, method = _SIGNED[op]
    stage.to = to
    sign_in(tmp_path, default=(stage.first, "T1"))
    asked = refreshes(monkeypatch)
    monkeypatch.setenv("LOOM_SESSION_PROTECTION", "v1")
    code = _exit_code(words)
    out = capsys.readouterr()
    assert code == 1
    assert f"{op} → HTTP 302 Found: {_NOT_FOLLOWED}\n" in out.err
    assert "stored" not in out.out and not stage.named_in(out.out + out.err)
    assert stage.at_second == [] and asked == []
    assert stage.at_first == [(method, "Bearer T1", "v1")]


# Commands given the first server as their address: their words before it, the one
# request they send, and the line they end with.
_GIVEN: dict[str, tuple[list[str], _Got, str]] = {
    "init": (
        ["init", "--agent", "bot", "--no-files", "--server-url"],
        ("POST", None, None),
        f"ERROR: HTTP 302: {_NOT_FOLLOWED}\n",
    ),
    "demo": (
        ["demo", "--token", _TOKEN, "--file", "note.md", "--base-url"],
        ("GET", f"Bearer {_TOKEN}", None),
        f"✗ GET /v1/health: HTTP 302 {_NOT_FOLLOWED}\n",
    ),
    "import-native-memory": (
        ["import-native-memory", "--client", "claude-code", "--undo", "imp_0123456789abcdef"]
        + ["--org", "acme", "--namespace", "docs", "--token", _TOKEN, "--server-url"],
        ("POST", f"Bearer {_TOKEN}", None),
        f"ERROR: HTTP 302: {_NOT_FOLLOWED}\n",
    ),
}


@pytest.mark.parametrize("command", _GIVEN)
def test_a_command_answered_a_redirect_says_so_and_sends_nothing_more(
    command: str,
    stage: _Stage,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a command whose address answers a redirect ends other than with exit 1
    and a line that holds the status and the one sentence, sends a second request, to
    its own address or to the one the redirect names, or prints what the redirect
    names."""
    words, sent, line = _GIVEN[command]
    monkeypatch.chdir(tmp_path)
    (tmp_path / "note.md").write_text("# a note\n")
    code = _exit_code([*words, stage.first])
    out = capsys.readouterr()
    assert code == 1
    assert out.err.endswith(line)
    assert not stage.named_in(out.out + out.err)
    assert stage.at_second == []
    assert stage.at_first == [sent]


@pytest.mark.parametrize("kind", ["file", "data"])
def test_the_one_opener_opens_no_request_that_is_not_http(kind: str, tmp_path: Path) -> None:
    """Fails when `open_request` opens a request whose address is no `http` or `https`
    address with a host: the standard library reads a `file:` address from the disk and
    a `data:` address from the address itself, and either would read as an answer."""
    held = tmp_path / "answer.json"
    held.write_text('{"stored": 1}')
    url = {"file": held.as_uri(), "data": 'data:application/json,{"stored": 1}'}[kind]
    with pytest.raises(urllib.error.URLError) as refused:
        _client.open_request(urllib.request.Request(url), timeout=1)
    assert refused.value.reason == f"{url} is not an http or https address with a host"


def test_the_sources_of_the_package_name_a_standard_library_opener_in_three_modules_only() -> None:
    """Fails when a module of `server/cli` names a function or class of the standard
    library that opens a request, called or not, under its own name or as an import:
    a request opened beside `open_request` follows a redirect. Three modules do, and
    only `_client.py`'s requests carry a token: `_client.py`, which builds the one
    opener; `lite.py`, whose two calls go to the Lite server it started; and
    `local_llm_preset.py`, whose opener asks a model server whether it answers and which
    models it lists, past any proxy for a loopback address, as install.sh's `curl
    --noproxy` does. A base URL's `user:password@` goes there in a header, which it
    sends again only on a redirect within the same origin, and it follows no other."""
    root = Path(server.cli.__file__).parent
    found = {}
    for path in sorted(root.rglob("*.py")):
        names = opener_names(ast.parse(path.read_text(encoding="utf-8")))
        if names:
            found[path.relative_to(root).as_posix()] = names
    assert found == {
        "_client.py": ["OpenerDirector", "build_opener()"],
        "lite.py": ["urlopen()", "urlopen()"],
        "local_llm_preset.py": ["build_opener()"],
    }
