"""A command line the server package's `loom` prints for the person to run next: one
printer in `server/cli/_client.py` builds it, with the options its run was given, and
every function of `server/cli` that holds a command's words prints through it. A
printed command of the SDK names the server its run reached, a line shows a server
address without a credential, and a placeholder left as a value is refused."""

from __future__ import annotations

import argparse
import ast
import asyncio
import json
import os
import re
import shlex
import socket
import sqlite3
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import _address, cli_output, credentials
from loom import cli as sdk_cli
from loom import transport as sdk_transport

import server.cli
from server.cli import (
    _client,
    _ingest_http,
    _ingest_sessions,
    app,
    code_backfill,
    code_maintenance,
    import_recall,
    knowledge_source,
    login,
    okf,
)
from server.core import http_redirects
from tests.unit import test_sdk_cli_declaration as sdk_pin
from tests.unit import test_sdk_hardening as address_pin
from tests.unit.cli_commands import session_of
from tests.unit.login_session import TOKEN_SOURCES, empty_home, jwt, sign_in, token_at
from tests.unit.sdk_signin_header import NOT_HEADER_TEXT, no_part

GIVEN = ["--server-url", "https://staging.example", "--profile", "work", "--org", "acme"]


def server_parser() -> argparse.ArgumentParser:
    """The server package's parser, every subcommand registered."""
    parser = argparse.ArgumentParser(prog="loom")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for add in app._SUBCOMMAND_BUILDERS:
        add(sub)
    return parser


def parsed(line: str) -> argparse.Namespace:
    """The arguments a run of the printed `line` parses: the line split as a POSIX shell
    splits it, less the program word. A line the parser refuses exits."""
    words = shlex.split(line)
    return server_parser().parse_args(words[words.index("loom") + 1 :])


# The functions that hold a command's words and print no option of the run, each with
# why. `<module>` is the text a module holds outside its functions. No entry is a
# `loom` command a person copies.
_SENTENCE = "names a command in a sentence: what wrote a file, a refusal, where to run it"
_HELP = "a parser's help, passed by name"
_LABEL = "the label stored with a status row"
_FILE = "the text of a file `loom install` writes"
_OTHER_PROGRAM = "the words of another program's command"
_NO_OPTIONS = {
    "_client.<module>": _SENTENCE,
    "authority_switch.check_erasures_ended": _SENTENCE,
    "code_backfill._record_manual_pass": _LABEL,
    "demo._cmd_demo": _SENTENCE,
    "init._cmd_init": _SENTENCE,
    "init.connect_lines": _SENTENCE,
    "install._cmd_remove": _SENTENCE,
    "install._install_claude_code_mcp": _SENTENCE,
    "install._install_one": _SENTENCE,
    "install_hooks.<module>": _FILE,
    "install_hooks._load": _SENTENCE,
    "install_hooks._opencode_plugin": _FILE,
    "install_hooks._remove": _SENTENCE,
    "knowledge._record": _LABEL,
    "knowledge_source._register_exclude": _HELP,
    "login.<module>": _HELP,
    "up._claude_mcp_add_line": _OTHER_PROGRAM,
    "up.mint_token_via_container": _OTHER_PROGRAM,
}

# The functions of `_client` that return the session words of a printed command.
_WORDS = ("session_words", "sdk_words", "login_words")
_PRINTERS = {
    ("_client", name) for name in (*_WORDS, "session_tail", "printed_command", "typed_command")
}


def _trees(root: Path) -> dict[str, ast.Module]:
    """Each module below `root` parsed, named by its dotted path below it: `_client`,
    `_transcripts.model`, and a subpackage's `__init__` by the subpackage's name."""
    trees = {}
    for path in sorted(root.rglob("*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        if len(parts) > 1 and parts[-1] == "__init__":
            parts = parts[:-1]
        trees[".".join(parts)] = ast.parse(path.read_text(encoding="utf-8"))
    return trees


def _commands() -> set[str]:
    """The first word of each command a printed line can name with an option that
    selects where it acts: the SDK's commands, the commands of this package that take
    `--server-url` or `--base-url`, and `loom code`, which takes `--org` and
    `--namespace`. `loom doctor` checks this machine."""
    named = {*login.SDK_COMMANDS, "code"}
    for words, leaf in sdk_pin._leaves(server_parser()):
        if {"--server-url", "--base-url"} & set(leaf._option_string_actions):
            named.add(words.split()[0])
    return named - {"doctor"}


def test_every_printed_command_of_the_server_package_goes_through_the_one_printer() -> None:
    """Fails when a function of `server/cli` holds the words of a command and prints
    them without the options its run was given: the command, run as printed, acts on the
    server, session or org the shell resolves.

    The rules of the SDK's pin, with its scan. The printer alone joins the words of a
    command: no module but `_client` calls `shlex.join`, and no function that takes the
    session words calls `" ".join`. A top-level function that holds a text in which
    `loom <command>` starts, or the word `loom` in a list, calls `_client.session_words`,
    `sdk_words`, `login_words`, `session_tail`, `printed_command` or `typed_command`, or
    `_NO_OPTIONS` says why not.
    Fails too when the table names a function that is gone or that the rule does not name.

    Every module below `server/cli` is read, a subpackage's included, each named by
    its dotted path below the package.

    Limits, as there: which options a line carries is held by the cases of each family,
    and a command held in a method is read as its module's text."""
    root = Path(server.cli.__file__).parent
    trees = _trees(root)
    for folder in sorted(p for p in root.iterdir() if (p / "__init__.py").is_file()):
        assert any(name.startswith(f"{folder.name}.") for name in trees), folder.name
    assert sdk_pin._shlex_joins(trees, "_client") == [], "print the command through _client"
    bare, spaced = sdk_pin._unprinted(
        trees,
        "_client",
        _PRINTERS,
        package="server.cli",
        commands=_commands(),
        reads_command=False,
        own=True,
        words=_WORDS,
    )
    assert sorted(spaced) == [], "join the words with _client.printed_command"
    assert sorted(bare - set(_NO_OPTIONS)) == [], "print the command through _client"
    assert sorted(set(_NO_OPTIONS) - bare) == [], "gone, or it calls the printer: remove it"


WORDS = [
    ["loom", "call", "memory.get"],
    ["loom", "knowledge", "source", "list", "--namespace", "team docs"],
    ["loom", "call", "memory.get", "memory_key=it's"],
    ["loom", "call", "memory.get", "memory_key=a\nb"],
    ["loom", "call", "memory.get", "memory_key=\x1b[31mred"],
]


@pytest.mark.parametrize("words", WORDS, ids=["plain", "space", "quote", "line feed", "escape"])
def test_the_printer_quotes_and_escapes_as_the_sdk_printer_does(words: list[str]) -> None:
    """Fails when a word that holds a space, a quote, a line feed or an escape character
    is printed other than the SDK's printer prints it, so one of the two prints a line a
    shell splits into other words or a character that drives the terminal."""
    session = ["--org", "acme"]
    after = ["--data", "@results.json"]
    assert _client.printed_command(words, session, after) == cli_output.printed_command(
        words, session, after
    )
    assert _client.printed_command(words) == cli_output.printed_command(words, ())
    assert _client.typed_command(words) == cli_output.typed_command(words, ())
    assert _client.session_tail(words) == cli_output.session_tail(words)
    # A command printed back as typed is the exact text a shell splits into its words.
    assert shlex.split(_client.typed_command([*words, *session])) == [*words, *session]
    # Words of an answer follow the typed ones, quoted and escaped.
    answered = _client.typed_command(session, words)
    assert answered == cli_output.typed_command(session, (), words)
    assert answered.isprintable() and answered.startswith("--org acme ")


def test_a_word_of_an_answer_in_a_command_printed_again_is_escaped() -> None:
    """Fails when a command printed back as typed prints a word the server answered with
    its exact bytes: a control character in it reaches the terminal on the line the
    person copies."""
    typed = ["loom", "knowledge", "source", "add", "--name", "a\tb"]
    line = _client.typed_command(typed, ["--backfill-days", "3 0\x1b[31m"])
    assert line == ("loom knowledge source add --name 'a\tb' --backfill-days '3 0\\x1b[31m'")


def test_an_option_value_that_begins_with_a_dash_is_one_word() -> None:
    """Fails when an option's value that begins with `-` is printed as a word of its
    own, which the parser of the printed command reads as an option."""
    for flag, value in (("--org", "-acme"), ("--org", "acme"), ("--server-url", "--x")):
        assert _client.option(flag, value) == cli_output.option(flag, value)
    args = argparse.Namespace(server_url=None, profile=None, org="-acme")
    assert _client.session_words(args) == ["--org=-acme"]


ADDRESSES = [
    "https://robot:s3cret@loom.example",
    "https://robot:s3cret@loom.example/prefix?key=s3cret#s3cret",
    "https://robot:s3cret@host:port",
    "robot:s3cret@loom.example",
    "https://loom.example/@team",
    "http://[::1]:7777",
    "https://loom.example/prefix",
    "HTTPS://Loom.Example:443/prefix?key=s3cret",
    # A user with no password, a password with no user, two `@`, an `@` only in the
    # query, a credential before an IPv6 host, no scheme, and a scheme that is not HTTP.
    "https://robot@loom.example",
    "https://:s3cret@loom.example",
    "https://robot:s3@cret@loom.example",
    "https://loom.example/prefix?next=robot@s3cret",
    "https://robot:s3cret@[::1]:7777",
    "//robot:s3cret@loom.example",
    "ftp://robot:s3cret@loom.example",
]


@pytest.mark.parametrize("address", ADDRESSES)
def test_a_printed_server_address_holds_no_credential(address: str) -> None:
    """Fails when a server address is printed with its `user:password@`, query or
    fragment, when `--server-url` is left out for a run that gave it, or when this
    printer and the SDK's show one address differently."""
    sdk = cli_output.session_words(argparse.Namespace(org=None, server=address, profile=None))
    args = argparse.Namespace(server_url=address, profile=None, org=None)
    own = _client.session_words(args, _client.SDK_OPTIONS)
    assert own == sdk and len(own) == 2
    assert _client.session_words(args) == ["--server-url", sdk[1]]
    assert "s3cret" not in own[1] and "robot" not in own[1] and "cret" not in own[1]
    assert _client.SERVER_PLACEHOLDER == _address.SERVER_PLACEHOLDER
    if not set("@?#") & set(address):
        assert own[1] == address


@pytest.mark.parametrize(
    "row", [("--base-url", "base_url"), ("--to", "base_url"), ("--base-url", "target")]
)
def test_a_server_row_is_shown_without_a_credential_whatever_its_option_is_called(
    row: tuple[str, str],
) -> None:
    """Fails when a caller's row for a server under another option name, or read from
    another attribute, is printed as given: the address rule would hold only for the
    rows of this module's tables."""
    address = "https://robot:s3cret@loom.example"
    args = argparse.Namespace(base_url=address, target=address)
    assert _client.session_words(args, (row,)) == [row[0], "https://loom.example"]


def _exit_code(argv: list[str]) -> Any:
    """What the process of `loom <argv>` exits with: the code of its `SystemExit`, or
    the command's own answer."""
    args = server_parser().parse_args(argv)
    try:
        return args.func(args)
    except SystemExit as stop:
        return stop.code


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty home that is also the working directory, holding the file a printed
    `--data @results.json` reads, with every connection refused."""
    (tmp_path / "results.json").write_text("{}")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
    for name in ("LOOM_ORG", "LOOM_NAMESPACE"):
        monkeypatch.delenv(name, raising=False)

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the command opened a connection")

    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)
    monkeypatch.setattr(socket.socket, "connect", refuse)
    return empty_home(monkeypatch, tmp_path)


_SERVER_LEFT = (
    "--server-url is the placeholder <server-url>: write the server's address in its place"
)
_TOKEN_LEFT = "--token is the placeholder <token>: write your Loom token in its place"
_TOKEN_PATH_LEFT = (
    "--token-path is the placeholder <token>: write the file the token is saved to in its place"
)
_LIST = ["knowledge", "source", "list", "--namespace", "docs", "--org", "acme"]
_PLACEHOLDER = ["--server-url", "<server-url>", "--token", "t"]
_INIT = ["init", "--agent", "bot", "--no-files"]
_LEFT = {
    "knowledge source list": ([*_LIST, *_PLACEHOLDER], _SERVER_LEFT),
    "knowledge source sync-now": (
        ["knowledge", "source", "sync-now", "--namespace", "docs", "--name", "s", *_PLACEHOLDER],
        _SERVER_LEFT,
    ),
    "knowledge vector-search status": (
        ["knowledge", "vector-search", "status", "--namespace", "docs", *_PLACEHOLDER],
        _SERVER_LEFT,
    ),
    "knowledge query-history list": (
        ["knowledge", "query-history", "list", "--namespace", "docs", *_PLACEHOLDER],
        _SERVER_LEFT,
    ),
    "workers status": (["workers", "status", *_PLACEHOLDER], _SERVER_LEFT),
    "ingest-transcript --undo": (
        ["ingest-transcript", "--undo", "imp_0123456789abcdef", "--namespace", "docs"]
        + _PLACEHOLDER,
        _SERVER_LEFT,
    ),
    "memory-search": (
        ["memory-search", "--namespace", "docs", "--query", "q", *_PLACEHOLDER],
        _SERVER_LEFT,
    ),
    "spelled --server": ([*_LIST, "--server", "<server-url>", "--token", "t"], _SERVER_LEFT),
    # `loom init` takes no `--token`.
    "init": ([*_INIT, "--server-url", "<server-url>"], _SERVER_LEFT),
    "init, spelled --server": ([*_INIT, "--server", "<server-url>"], _SERVER_LEFT),
    "the token": (
        [*_LIST, "--server-url", "https://loom.example", "--token", "<token>"],
        _TOKEN_LEFT,
    ),
    "both": (
        [*_LIST, "--server-url", "<server-url>", "--token", "<token>"],
        f"{_SERVER_LEFT}; {_TOKEN_LEFT}",
    ),
    # A value is judged as the command uses it: a token without the white space around
    # it, an address without that and without its trailing slashes.
    "the token, padded": (
        [*_LIST, "--server-url", "https://loom.example", "--token", " <token> "],
        _TOKEN_LEFT,
    ),
    "the address, a slash after it": (
        [*_LIST, "--server-url", "<server-url>/", "--token", "t"],
        _SERVER_LEFT,
    ),
    "init, a slash after the address": ([*_INIT, "--server-url", "<server-url>/"], _SERVER_LEFT),
    # argparse reads the `--token` of `loom init` as its `--token-path`.
    "init, --token": (["init", "--agent", "bot", "--token", "<token>"], _TOKEN_PATH_LEFT),
    "init, --token-path": (
        ["init", "--agent", "bot", "--token-path", "<token>"],
        _TOKEN_PATH_LEFT,
    ),
}


@pytest.mark.parametrize("case", _LEFT)
def test_a_command_given_the_placeholder_sends_no_request(
    case: str, home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command of this package run with the placeholder a printed command
    holds in place of its address or its token reads a stored session, opens a
    connection, sends the word as a bearer, writes a file, or ends other than with exit
    2 and the one line that names the option to write."""
    sign_in(home, default=("https://session.example", "T1"))

    def no_session() -> Any:
        raise AssertionError("the command read a stored session")

    monkeypatch.setattr(_client, "_sessions", no_session)
    argv, left = _LEFT[case]
    assert _exit_code(argv) == 2
    out = capsys.readouterr()
    assert out.err == f"ERROR: {left}. Nothing was written.\n" and out.out == ""
    assert list((home / ".loom").iterdir()) == [home / ".loom" / "credentials"]
    assert sorted(path.name for path in home.iterdir()) == [".loom", "results.json"]


@pytest.mark.parametrize("source", ["LOOM_BASE_URL", "config"])
def test_a_placeholder_the_run_was_not_given_is_judged_where_the_option_defaults_to_it(
    source: str, home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command that calls `connect` refuses a placeholder the environment
    or the config file holds, on its first or its second call, naming a flag the person
    did not pass; or when `loom init`, whose `--server-url` defaults to the resolved
    address, signs up at the word."""
    if source == "config":
        (home / ".loom" / "config.json").write_text(json.dumps({"url": "<server-url>"}))
    else:
        monkeypatch.setenv("LOOM_BASE_URL", "<server-url>")
    args = server_parser().parse_args([*_LIST, "--token", "t"])
    for _call in range(2):
        assert _client.connect(args) == ("t", "--token")
        assert (args.server_url, args.server_url_given) == ("<server-url>", None)
    assert capsys.readouterr().err == ""
    assert _exit_code(_INIT) == 2
    assert capsys.readouterr().err == f"ERROR: {_SERVER_LEFT}. Nothing was written.\n"


def test_a_run_that_resolves_no_server_is_not_refused(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the placeholder check runs outside `connect`: a dry run of a file
    resolves no server and sends nothing, whatever its `--server-url` holds."""
    (home / "chat.md").write_text("# user\nhello\n")
    argv = ["ingest-transcript", "--file", "chat.md", "--dry-run", "--namespace", "docs"]
    assert _exit_code([*argv, *_PLACEHOLDER]) == 0
    out = capsys.readouterr()
    assert "would ingest 1 turns" in out.out and "placeholder" not in out.err


# ---- the server a printed command of the SDK reaches --------------------------------

_FLAG, _ENV = "https://flag.example", "https://env.example"
_SESSION, _CONFIG = "https://session.example", "https://config.example"
_DEFAULT = _client.DEFAULT_BASE_URL
_AGENT = {"LOOM_CLIENT_ID": "ci", "LOOM_WORKLOAD_TOKEN": "proof"}
_PERSON = {"default": (_SESSION, "T1")}
_WORK = {"work": (_SESSION, "W1")}
_READ = ("LOOM_BASE_URL", "LOOM_PROFILE")
# Where a run finds its server: the options it is given, the environment, the `.env`
# file of the working directory, the config file's `url`, whether `~/.loom/token` holds
# a token, the stored sessions, whether the SDK is installed, and the server `connect`
# resolves. Then what a printed command says of it: the words a `loom call` carries
# after `--org`, and the words of a `loom login`.
_STATES: dict[str, dict[str, Any]] = {
    "flag": {
        "argv": ["--server-url", f"{_FLAG}/"],
        "reached": _FLAG,
        "call": ["--server", f"{_FLAG}/"],
        "login": ["--server", f"{_FLAG}/"],
    },
    # The session of the profile the run read signs the call at the flag's server.
    "flag and LOOM_PROFILE": {
        "argv": ["--server-url", f"{_FLAG}/"],
        "env": {"LOOM_PROFILE": "work"},
        "sessions": {"work": (_FLAG, "W1")},
        "reached": _FLAG,
        "call": ["--server", f"{_FLAG}/", "--profile", "work"],
        "login": ["--server", f"{_FLAG}/", "--profile", "work"],
    },
    "LOOM_BASE_URL": {
        "env": {"LOOM_BASE_URL": _ENV},
        "sessions": _PERSON,
        "reached": _ENV,
        "call": ["--server", _ENV],
        "login": ["--server", _ENV],
    },
    "LOOM_BASE_URL in .env": {
        "dotenv": {"LOOM_BASE_URL": _ENV},
        "reached": _ENV,
        "call": ["--server", _ENV],
        "login": ["--server", _ENV],
    },
    # `connect` reads past a variable that holds white space alone; a command of the SDK
    # takes it.
    "a blank LOOM_BASE_URL": {
        "env": {"LOOM_BASE_URL": "  "},
        "sessions": _PERSON,
        "config": _CONFIG,
        "reached": _SESSION,
        "call": ["--server", _SESSION],
        "login": ["--server", _SESSION],
    },
    "LOOM_PROFILE in .env": {
        "dotenv": {"LOOM_PROFILE": "work"},
        "sessions": _WORK,
        "reached": _SESSION,
        "call": ["--profile", "work"],
        "login": ["--server", _SESSION, "--profile", "work"],
    },
    "session": {
        "sessions": _PERSON,
        "config": _CONFIG,
        "reached": _SESSION,
        "call": [],
        "login": ["--server", _SESSION],
    },
    "LOOM_PROFILE": {
        "env": {"LOOM_PROFILE": "work"},
        "sessions": _WORK,
        "reached": _SESSION,
        "call": ["--profile", "work"],
        "login": ["--server", _SESSION, "--profile", "work"],
    },
    "LOOM_PROFILE, no session of it": {
        "env": {"LOOM_PROFILE": "work"},
        "sessions": _PERSON,
        "config": _CONFIG,
        "reached": _CONFIG,
        "call": ["--server", _CONFIG],
        "login": ["--server", _CONFIG, "--profile", "work"],
    },
    # `LOOM_API_KEY` signs the call ahead of the session, whose server the run reaches.
    "LOOM_PROFILE and LOOM_API_KEY": {
        "env": {"LOOM_PROFILE": "work", "LOOM_API_KEY": "K1"},
        "sessions": _WORK,
        "reached": _SESSION,
        "call": ["--server", _SESSION],
        "login": ["--server", _SESSION, "--profile", "work"],
    },
    "LOOM_BASE_URL and LOOM_PROFILE": {
        "env": {"LOOM_BASE_URL": f"{_ENV}/", "LOOM_PROFILE": "work"},
        "sessions": {"work": (_ENV, "W1")},
        "reached": _ENV,
        "call": ["--profile", "work"],
        "login": ["--server", _ENV, "--profile", "work"],
    },
    "--profile": {
        "argv": ["--profile", "work"],
        "sessions": _WORK,
        "reached": _SESSION,
        "call": ["--profile", "work"],
        "login": ["--server", _SESSION, "--profile", "work"],
    },
    "config": {
        "config": _CONFIG,
        "reached": _CONFIG,
        "call": ["--server", _CONFIG],
        "login": ["--server", _CONFIG],
    },
    "config and a token file": {
        "config": _CONFIG,
        "token": True,
        "reached": _CONFIG,
        "call": ["--server", _CONFIG],
        "login": ["--server", _CONFIG],
    },
    "config, a session of another profile": {
        "config": _CONFIG,
        "sessions": _WORK,
        "reached": _CONFIG,
        "call": ["--server", _CONFIG],
        "login": ["--server", _CONFIG],
    },
    "config, no SDK": {
        "config": _CONFIG,
        "sessions": _PERSON,
        "sdk": False,
        "reached": _CONFIG,
        "call": ["--server", _CONFIG],
        "login": ["--server", _CONFIG],
    },
    "nothing": {"reached": _DEFAULT, "call": [], "login": []},
    "agent, config, a person's session": {
        "env": _AGENT,
        "config": _CONFIG,
        "sessions": _PERSON,
        "reached": _CONFIG,
        "call": ["--server", _CONFIG],
        "login": ["--server", _CONFIG],
    },
    "agent, a person's session": {
        "env": _AGENT,
        "sessions": _PERSON,
        "reached": _DEFAULT,
        "call": ["--server", _DEFAULT],
        "login": [],
    },
    "agent, LOOM_BASE_URL": {
        "env": {**_AGENT, "LOOM_BASE_URL": _ENV},
        "sessions": _PERSON,
        "reached": _ENV,
        "call": ["--server", _ENV],
        "login": ["--server", _ENV],
    },
    "agent, LOOM_PROFILE": {
        "env": {**_AGENT, "LOOM_PROFILE": "work"},
        "sessions": _WORK,
        "reached": _DEFAULT,
        "call": ["--server", _DEFAULT],
        "login": [],
    },
}


def _from_main(
    argv: list[str], dotenv: dict[str, str], home: Path, monkeypatch: pytest.MonkeyPatch
) -> argparse.Namespace:
    """The arguments `server.cli.main` hands the command of `loom <argv>`, run in a working
    directory whose `.env` file holds `dotenv`: the file's keys are in the environment
    by then."""
    (home / ".env").write_text("".join(f"{name}={value}\n" for name, value in dotenv.items()))
    # The loader writes os.environ itself. setenv first, so monkeypatch restores each
    # name's state after the test, whatever the loader added.
    for name in ("LOOM_ENV_FILE", *dotenv):
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)
    handed: list[argparse.Namespace] = []

    def run_parsed(args: argparse.Namespace) -> int:
        handed.append(args)
        return 0

    monkeypatch.setattr(app, "run_parsed", run_parsed)
    assert server.cli.main(argv) == 0
    assert {name: os.environ.get(name) for name in dotenv} == dotenv
    return handed[0]


def _run(state: dict[str, Any], home: Path, monkeypatch: pytest.MonkeyPatch) -> argparse.Namespace:
    """The arguments of a `loom knowledge source list` run in `state`, once `connect`
    resolved its server. A state with a `.env` file enters through `app.main`, which
    loads it; a state without the SDK cannot import it."""
    for name, value in state.get("env", {}).items():
        monkeypatch.setenv(name, value)
    if state.get("config"):
        (home / ".loom" / "config.json").write_text(json.dumps({"url": state["config"]}))
    if state.get("token"):
        (home / ".loom" / "token").write_text("file.tok\n")
    if state.get("sessions"):
        sign_in(home, **state["sessions"])
    if not state.get("sdk", True):
        monkeypatch.setattr(_client, "_sessions", lambda: None)
    argv = [*_LIST, *state.get("argv", [])]
    if "dotenv" in state:
        args = _from_main(argv, state["dotenv"], home, monkeypatch)
    else:
        args = server_parser().parse_args(argv)
    _client.connect(args)
    assert args.server_url == state["reached"]
    return args


def _shells(state: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Each environment a printed command can be run in: the shell of its run, which
    holds none of the keys the run read from the `.env` file, then a shell that holds
    neither `LOOM_BASE_URL` nor `LOOM_PROFILE`, as after a run that was given them for
    the one command."""
    for name in state.get("dotenv", {}):
        monkeypatch.delenv(name)
    yield "the shell of the run"
    for name in _READ:
        monkeypatch.delenv(name, raising=False)
    yield "a shell without the two variables"


def _sdk_lines(args: argparse.Namespace, capsys: pytest.CaptureFixture[str]) -> list[str]:
    """Each `loom call` and `loom proposals` line a run with `args` prints, from the
    function that prints it: the results of a held file, the proposals of an import, and
    the call that turns recording on."""
    record = knowledge_source._record_results(args).split("with: ")[1].split(" (source_uri")[0]
    args.dry_run, args.no_links, args.prune = True, True, False
    okf._print_import_summary(Counter(), args, 0, 0, 0, prune_skipped=False, waiting=["k"])
    listing = re.search(r"\((loom proposals list .*)\):", capsys.readouterr().out)
    assert listing is not None
    target = _ingest_sessions.import_target(args, "", "imp_0123456789abcdef")
    off = _ingest_sessions.recording_off_line("acme", "docs", None, None, target.session)
    return [record, listing.group(1), off.split("or with ")[1].split(" and an admin token")[0]]


# The token an agent's workload token is exchanged for.
_EXCHANGED = "M1"


@pytest.fixture
def sdk_wire(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """The requests a command of the SDK sends, each answered 200 with no connection
    opened: (the server, the `Authorization` header) of each, an agent's exchange of its
    workload token included."""
    sent: list[tuple[str, str]] = []

    def origin(url: httpx.URL) -> str:
        return f"{url.scheme}://{url.netloc.decode()}"

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append((origin(request.url), request.headers.get("Authorization", "")))
        return httpx.Response(200, json={"ok": True})

    real = httpx.AsyncClient

    def client(*args: Any, **kw: Any) -> httpx.AsyncClient:
        kw["transport"] = httpx.MockTransport(answer)
        kw.pop("http2", None)
        return real(*args, **kw)

    def exchange(url: str, **kw: Any) -> httpx.Response:
        sent.append((origin(httpx.URL(url)), ""))
        answered = {"access_token": _EXCHANGED, "expires_in": 3600}
        return httpx.Response(200, json=answered, request=httpx.Request("POST", url))

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    monkeypatch.setattr("loom.machine.httpx.post", exchange)
    return sent


@pytest.mark.parametrize("state", _STATES)
def test_a_printed_sdk_command_reaches_the_server_its_run_reached(
    state: str,
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    sdk_wire: list[tuple[str, str]],
) -> None:
    """Fails when a `loom call` or `loom proposals` line, run by the SDK's own command
    as printed, in the shell of its run or in one that holds neither `LOOM_BASE_URL` nor
    `LOOM_PROFILE`, sends a request to another server than that run reached, or signs it
    with another token than that run resolved: its session's, `LOOM_API_KEY`, the token
    file's, none, or for an agent the one its workload token is exchanged for at that
    server."""
    args = _run(_STATES[state], home, monkeypatch)
    token, source = _client.connect(args)
    token = _EXCHANGED if source == _client.AGENT_SOURCE else token
    lines = _sdk_lines(args, capsys)
    assert len(lines) == 3
    for shell in _shells(_STATES[state], monkeypatch):
        for line in lines:
            sdk_wire.clear()
            words = shlex.split(line)
            assert sdk_cli.main(words[words.index("loom") + 1 :]) == 0, (shell, line)
            assert {server for server, _ in sdk_wire} == {args.server_url}, (shell, line)
            assert sdk_wire[-1][1] == (f"Bearer {token}" if token else ""), (shell, line)
            assert "--token" not in line


@pytest.mark.parametrize("state", _STATES)
def test_a_printed_loom_login_signs_in_at_the_server_its_run_reached(
    state: str, home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the `loom login` of a sign-in hint, run as printed in the shell of
    its run or in one that holds neither `LOOM_BASE_URL` nor `LOOM_PROFILE`, signs in at
    another server than the run reached, or stores the session under another profile
    than the run reads one of. Fails too when the hint carries `--org`."""
    args = _run(_STATES[state], home, monkeypatch)
    env = {**_STATES[state].get("env", {}), **_STATES[state].get("dotenv", {})}
    reads = args.profile or env.get("LOOM_PROFILE") or "default"
    hint = _client.not_signed_in(args)
    for shell in _shells(_STATES[state], monkeypatch):
        org, server, profile = session_of(hint.split("`")[1])
        at = server or os.environ.get("LOOM_BASE_URL") or credentials.DEFAULT_SERVER
        assert at.rstrip("/") == args.server_url, (shell, hint)
        assert org is None
        # An agent reads no stored session, and is told no `loom login`.
        if "LOOM_CLIENT_ID" not in env:
            assert (profile or credentials.default_profile()) == reads, (shell, hint)


@pytest.mark.parametrize("state", _STATES)
def test_the_words_a_printed_sdk_command_carries_in_each_state(
    state: str, home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a printed `loom call` or `loom login` carries other words than its
    row: the flag's address as given; `--server` for a run that read `LOOM_BASE_URL`,
    the config file or, as an agent, any server but the one the default profile signed
    in to; `--profile` for a run signed by the session of its `LOOM_PROFILE`, beside the
    flag's address when it was given one, and not for a run `LOOM_API_KEY` signed; and
    no server for a run that reached the default profile's session, or the default
    address with no session stored. Fails too for arguments `connect` never resolved."""
    args = _run(_STATES[state], home, monkeypatch)
    call, login = _STATES[state]["call"], _STATES[state]["login"]
    assert _client.sdk_words(args) == ["--org", "acme", *call]
    assert _client.sdk_words(args, _client.SDK_SERVER_OPTIONS) == call
    assert _client.login_words(args) == login
    assert (
        knowledge_source._record_results(args)
        .split("with: ")[1]
        .startswith(
            shlex.join(
                ["loom", "call", "knowledge.suites.submit_results", "--namespace", "docs"]
                + ["--org", "acme", *call]
            )
        )
    )
    unresolved = argparse.Namespace(server_url=None, profile=None, org="acme")
    assert _client.sdk_words(unresolved) == _client.session_words(unresolved, _client.SDK_OPTIONS)
    assert _client.login_words(unresolved) == []


@pytest.mark.parametrize(
    ("address", "shown"),
    [
        ("https://robot:s3cret@loom.example/base?key=word", "https://loom.example/base"),
        ("https://loom.example/@team?x=1", "<server-url>"),
        ("robot:s3cret@loom.example", "<server-url>"),
    ],
)
def test_a_reached_address_is_printed_without_a_credential(
    address: str,
    shown: str,
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when the server a printed `loom call`, `loom proposals` or `loom login`
    names for a run that read it from the config file holds its `user:password@`, query
    or fragment, or when the option is left out for an address that cannot be shown."""
    args = _run({"config": address, "reached": address}, home, monkeypatch)
    assert _client.sdk_words(args) == ["--org", "acme", "--server", shown]
    assert _client.login_words(args) == ["--server", shown]
    for line in (*_sdk_lines(args, capsys), _client.not_signed_in(args)):
        assert f"--server {shlex.quote(shown)}" in line, line
        assert not any(mark in line for mark in ("robot", "s3cret", "key=word", "@team"))


@pytest.mark.parametrize("entry", [{"access_token": "T1"}, "T1"], ids=["no server", "no object"])
def test_a_stored_session_that_names_no_server_is_no_session_to_a_printed_command(
    entry: Any, home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a printed `loom call` or `loom proposals` line is built from a
    credentials file whose entry names no server and the run ends in the error of
    reading it. An agent's run reads no stored session, so its line names the server
    it reached."""
    for name, value in {**_AGENT, "LOOM_API_KEY": "t"}.items():
        monkeypatch.setenv(name, value)
    (home / ".loom" / "credentials").write_text(json.dumps({"profiles": {"default": entry}}))
    args = server_parser().parse_args(_LIST)
    assert _client.connect(args) == ("t", "LOOM_API_KEY")
    assert _client.sdk_words(args) == ["--org", "acme", "--server", _DEFAULT]
    assert all(f" --server {_DEFAULT}" in line for line in _sdk_lines(args, capsys))


def test_an_import_with_no_proposal_reads_no_stored_session(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the summary of an import builds the words of the `loom proposals`
    line, which reads the stored sessions, for a run that stored no proposal and prints
    no such line."""
    args = _run(_STATES["nothing"], home, monkeypatch)

    def no_session() -> Any:
        raise AssertionError("the summary read a stored session")

    monkeypatch.setattr(_client, "_sessions", no_session)
    args.dry_run, args.no_links, args.prune = True, True, False
    okf._print_import_summary(Counter(), args, 0, 0, 0, prune_skipped=False, waiting=[])
    out = capsys.readouterr().out
    assert out.startswith("dry run: ") and "loom proposals" not in out


def test_the_default_server_is_the_sdks() -> None:
    """Fails when this package and the SDK name another default server: a printed
    command would name, or leave out, a server by the wrong comparison."""
    assert _client.DEFAULT_BASE_URL == credentials.DEFAULT_SERVER


# ---- a server address in a line -----------------------------------------------------

_CREDENTIAL = "https://robot:s3cret@loom.example"
# Commands, less the address, whose first request goes through three senders of this
# package: `_client.post_json`, `_client.get_json` and `_ingest_http.post_turn`. None
# reaches `_ingest_http.post_op`, which a case of its own holds.
_UNANSWERED = {
    "init": ["init", "--agent", "bot", "--no-files", "--server-url"],
    "demo": ["demo", "--base-url"],
    "ingest-transcript": (
        ["ingest-transcript", "--file", "chat.md", "--namespace", "docs", "--token", "t"]
        + ["--server-url"]
    ),
    "knowledge source list": [*_LIST, "--token", "t", "--server-url"],
    "workers status": ["workers", "status", "--token", "t", "--server-url"],
}


@pytest.mark.parametrize("port", ["", ":8443"], ids=["no port", "a port"])
@pytest.mark.parametrize("command", _UNANSWERED)
def test_a_command_that_gets_no_answer_prints_no_part_of_a_credential(
    command: str, port: str, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command given a server address that holds a `user:password@` looks
    up a name or opens a connection (the fixture fails the case if one is asked for),
    prints part of the credential beside the address it shows, or ends in an exception
    that holds it."""
    (home / "chat.md").write_text("# user\nhello\n")
    code = _exit_code([*_UNANSWERED[command], f"{_CREDENTIAL}{port}"])
    out = capsys.readouterr()
    assert isinstance(code, int) and code != 0
    assert not any(mark in out.out + out.err for mark in ("robot", "s3cret")), out.err
    if command in ("init", "demo"):
        # The line names the server, and says why it gives no reason.
        assert f"reach https://loom.example{port}" in out.err
        assert _client.REASON_NOT_SHOWN in out.err
    else:
        assert f"https://loom.example{port}" in out.err and _ALONE in out.err


# Addresses that parse as `http` or `https` with a host and hold an `@`, or its escape
# `%40` in the host part, each with what a line shows of it.
_WITH_AT = {
    "https://robot:s3cret@loom.example": "https://loom.example",
    "https://s3cret@loom.example": "https://loom.example",
    "https://robot:s3cret@loom.example:8443": "https://loom.example:8443",
    "http://robot:s3cret@loom.example/base": "http://loom.example/base",
    "https://@loom.example": "https://loom.example",
    "https://loom.example/a@b": "<server-url>",
    "https://robot%40loom.example": "<server-url>",
    "https://robot%3As3cret%40loom.example:8443": "<server-url>",
}
# A value whose host part holds `%40` after a password and no port: no address.
_ESCAPED_AT_NO_PORT = "https://robot:s3cret%40loom.example"
_ALONE = "give the server's address alone, without user:password@"
_PATH_AT = "; an @ in its path is written %40"


def _at_refusal(address: str) -> str:
    """The line that refuses `address`, one of `_WITH_AT`."""
    shown = _WITH_AT[address]
    return f"{shown}: {_ALONE}" + (_PATH_AT if shown == "<server-url>" else "")


# Values that are no `http` or `https` address with a host: no scheme, a text before an
# `@`, a query, and a host with a port, which reads as a scheme.
_NO_ADDRESS = [
    "loom.example/base",
    "s3cret@loom.example/base",
    "robot:s3cret@loom.example/base",
    "s3cret@loom.example:8443/base",
    "loom.example/base?key=s3cret",
    "loom.example:8443",
]
_NOT_AN_ADDRESS = "is not an http or https address with a host"


@pytest.mark.parametrize("address", _NO_ADDRESS)
@pytest.mark.parametrize("command", _UNANSWERED)
def test_a_command_sends_nothing_to_a_value_that_is_no_http_address(
    command: str, address: str, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command given a server address that is no `http` or `https` address
    with a host ends in an exception, opens a connection (the fixture fails the case if
    one is opened), prints part of what stands before an `@` or in a query, or ends
    without the line that says what the address is not."""
    (home / "chat.md").write_text("# user\nhello\n")
    code = _exit_code([*_UNANSWERED[command], address])
    out = capsys.readouterr()
    assert isinstance(code, int) and code != 0
    assert not any(mark in out.out + out.err for mark in ("robot", "s3cret")), out.err
    # `init` and `demo` give no reason beside an address they do not show as given.
    hidden = command in ("init", "demo") and set("@?#") & set(address)
    assert (_client.REASON_NOT_SHOWN if hidden else _NOT_AN_ADDRESS) in out.err


@pytest.mark.parametrize("address", _NO_ADDRESS)
def test_the_senders_of_a_transcript_send_nothing_to_a_value_that_is_no_http_address(
    address: str, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `post_op` or `post_turn` of the ingest module, given a base that is no
    `http` or `https` address with a host, ends in an exception, opens a connection (the
    fixture fails the case if one is opened), or answers other than with the refusal and
    the code of a call that was not sent: the refusal names the base as given when it
    holds no `@`, `?` or `#`, else as the placeholder."""
    shown = "<server-url>" if set("@?#") & set(address) else address
    refusal = f"{shown} {_NOT_AN_ADDRESS}"
    headers = {"Content-Type": "application/json", "Authorization": "Bearer made-up-token"}
    reply = _ingest_http.post_op(address, headers, "run.list", {}, timeout=1)
    assert reply == _ingest_http.OpReply(0, {}, refusal, 7)
    turn = _ingest_http.post_turn(
        address, headers, {}, use_import=False, thread_id="t", index=0, written=0
    )
    assert turn == (7, {}, False)
    out = capsys.readouterr()
    assert (out.out, out.err) == ("", f"ERROR: thread t turn 0: {refusal}\n")


@pytest.mark.parametrize(
    "address",
    [
        *_NO_ADDRESS,
        "https://loom.example/base",
        "http://[::1]:7777",
        "ftp://loom.example",
        "file:///tmp/x",
        *_WITH_AT,
        _ESCAPED_AT_NO_PORT,
        "https://loom.example/a%40b",
        "https://loom.example/base?a=@b",
        "https://loom.example/base#a@b",
        "http://loom.example:port",
        "//loom.example",
        "",
    ],
)
def test_the_address_a_sender_takes_is_the_one_the_sdk_transport_takes(address: str) -> None:
    """Fails when this package, which installs without the SDK and so holds the rule
    itself, takes an address the SDK's transport refuses or refuses one it takes, when
    either takes an address that holds an `@` or `%40` in its host part, when the refusal
    is not empty exactly for an address the rule takes, when a refusal holds part of a
    credential, or when either package shows an address otherwise than the other."""
    taken = _client.http_address(address)
    refusal = _client.address_refusal(address)
    assert taken == _address.sendable(address)
    assert not (taken and ("@" in address or address in _WITH_AT))
    assert (refusal == "") == taken
    assert "robot" not in refusal and "s3cret" not in refusal
    assert _client.server_shown(address) == _address.server_shown(address)


@pytest.mark.parametrize("address", _WITH_AT)
def test_an_address_that_holds_an_at_is_refused_and_shown_without_its_credential(
    address: str,
) -> None:
    """Fails when the refusal of an `http` or `https` address with a host that holds an
    `@`, or `%40` in its host part, is another line than the one that says how to write
    the address, or when a line shows such an address otherwise than without its
    `user:password@`."""
    assert _client.server_shown(address) == _WITH_AT[address]
    assert _client.address_refusal(address) == _at_refusal(address)


def test_a_value_with_an_escaped_at_in_its_host_part_is_never_shown_as_given(
    home: Path,
) -> None:
    """Fails when a value that is no address and holds `%40` in its host part is shown
    as given by either package, by its refusal or by a sender, which opens no connection
    for it (the fixture fails the case if one is asked for)."""
    refusal = f"<server-url> {_NOT_AN_ADDRESS}"
    assert _client.server_shown(_ESCAPED_AT_NO_PORT) == "<server-url>"
    assert _address.server_shown(_ESCAPED_AT_NO_PORT) == "<server-url>"
    assert _client.address_refusal(_ESCAPED_AT_NO_PORT) == refusal
    assert _client.get_json(_ESCAPED_AT_NO_PORT, "made-up-token") == (0, {"detail": refusal})


@pytest.mark.parametrize(
    "address", ["https://loom.example/a%40b", "https://loom.example/base?a=%40b"]
)
def test_an_escaped_at_after_the_host_part_is_taken(address: str) -> None:
    """Fails when an address whose path or query holds `%40`, the way the refusal says
    to write an `@` of a path, is refused by either package."""
    assert _client.http_address(address) and _address.sendable(address)
    assert _client.address_refusal(address) == ""


@pytest.mark.parametrize(
    "address", ["https://loom.example/base?a=@b", "https://loom.example/x#a@b"]
)
def test_an_at_in_a_query_or_a_fragment_is_refused_as_one_in_a_path(address: str) -> None:
    """Fails when an address whose query or fragment holds an `@` is taken, or refused
    without the sentence on how an `@` in a path is written."""
    assert _client.address_refusal(address) == f"<server-url>: {_ALONE}{_PATH_AT}"


@pytest.mark.parametrize("address", _WITH_AT)
def test_the_senders_send_nothing_to_an_address_that_holds_an_at(
    address: str, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a sender through the standard library, given an address that holds an
    `@` or `%40` in its host part, looks up a name or opens a connection (the fixture
    fails the case if one is asked for), hands the address to the library, or answers
    other than with the refusal and the code of a call that was not sent."""
    refusal = _at_refusal(address)
    assert _client.get_json(address, "made-up-token") == (0, {"detail": refusal})
    assert _client.post_json(address, {}, "made-up-token") == (0, {"detail": refusal})
    with pytest.raises(urllib.error.URLError) as unopened:
        _client.open_request(urllib.request.Request(address), 1.0)
    assert unopened.value.reason == refusal
    headers = {"Content-Type": "application/json", "Authorization": "Bearer made-up-token"}
    reply = _ingest_http.post_op(address, headers, "run.list", {}, timeout=1)
    assert reply == _ingest_http.OpReply(0, {}, refusal, 7)
    turn = _ingest_http.post_turn(
        address, headers, {}, use_import=False, thread_id="t", index=0, written=0
    )
    assert turn == (7, {}, False)
    out = capsys.readouterr()
    assert (out.out, out.err) == ("", f"ERROR: thread t turn 0: {refusal}\n")
    assert "robot" not in refusal and "s3cret" not in refusal


# Commands that send through an HTTP client of their own, less the address.
_OWN_CLIENT = {
    "memory-search": ["memory-search", "--namespace", "docs", "--query", "x", "--token", "t"]
    + ["--server-url"],
    "export": ["export", "--namespace", "docs", "--out", "bundle", "--token", "t"]
    + ["--server-url"],
    "import": ["import", "bundle", "--namespace", "docs", "--no-lint", "--token", "t"]
    + ["--server-url"],
    "reextract": ["reextract", "--org", "acme", "--namespace", "docs", "--into", "docs-2"]
    + ["--token", "t", "--base-url"],
}


def _own_client_code(command: str, address: str, home: Path) -> Any:
    """What `command`, given `address` as its server, exits with. `import-recall` and
    `import-brain` reach a server through one function, which is called as they call it."""
    (home / "bundle").mkdir()
    if command != "import-recall":
        return _exit_code([*_OWN_CLIENT[command], address])
    try:
        import_recall._make_http_writer(argparse.Namespace(token="t"), address, timeout_s=1.0)
    except SystemExit as stop:
        return stop.code
    return "a writer was built"


@pytest.mark.parametrize(
    ("address", "refusal"),
    [
        (_CREDENTIAL, f"https://loom.example: {_ALONE}"),
        ("loom.example/base", f"loom.example/base {_NOT_AN_ADDRESS}"),
    ],
    ids=["a user and a password", "no scheme"],
)
@pytest.mark.parametrize("command", [*_OWN_CLIENT, "import-recall"])
def test_a_command_with_its_own_http_client_builds_none_for_a_refused_address(
    command: str,
    address: str,
    refusal: str,
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a command that sends through an HTTP client of its own, given a server
    address the rule refuses, builds a client, opens a connection (the fixture fails the
    case if one is asked for), or ends other than with exit code 1 and the refusal alone
    on standard error."""

    def no_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the command built an HTTP client")

    for name in ("AsyncClient", "Client", "get", "post"):
        monkeypatch.setattr(httpx, name, no_client)
    code = _own_client_code(command, address, home)
    out = capsys.readouterr()
    assert (code, out.out, out.err) == (1, "", f"{refusal}\n")


# The two imports that send through an HTTP client of their own when given `--base-url`,
# less the address.
_IMPORTS = {
    "import-recall": ["import-recall", "--sqlite", "recall.db", "--org", "acme"]
    + ["--namespace", "docs", "--token", "t", "--base-url"],
    "import-brain": ["import-brain", "--dir", "brain", "--org", "acme"]
    + ["--namespace", "docs", "--token", "t", "--base-url"],
}


def _import_inputs(home: Path) -> None:
    """A small input for each of `_IMPORTS` under `home`: one memory row, one section."""
    db = sqlite3.connect(home / "recall.db")
    db.execute("CREATE TABLE memories (id INTEGER PRIMARY KEY, content TEXT, memory_type TEXT)")
    db.execute("INSERT INTO memories VALUES (1, 'a made-up fact', 'semantic')")
    db.commit()
    db.close()
    (home / "brain").mkdir()
    (home / "brain" / "MEMORY.md").write_text("## Made-up\n\nA made-up line.\n")


@pytest.mark.parametrize(
    ("address", "refusal"),
    [
        (_CREDENTIAL, f"https://loom.example: {_ALONE}"),
        ("loom.example/base", f"loom.example/base {_NOT_AN_ADDRESS}"),
    ],
    ids=["a user and a password", "no scheme"],
)
@pytest.mark.parametrize("command", _IMPORTS)
def test_an_import_given_a_refused_base_url_builds_no_http_client(
    command: str,
    address: str,
    refusal: str,
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when `import-recall` or `import-brain`, given a `--base-url` the rule
    refuses and an input that plans a write, builds an HTTP client, opens a connection
    (the fixture fails the case if one is asked for), ends other than with exit code 1
    and the refusal as the one line on standard error, or prints part of a credential
    with its plan."""

    def no_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the command built an HTTP client")

    for name in ("AsyncClient", "Client", "get", "post"):
        monkeypatch.setattr(httpx, name, no_client)
    _import_inputs(home)
    code = _exit_code([*_IMPORTS[command], address])
    out = capsys.readouterr()
    assert (code, out.err) == (1, f"{refusal}\n")
    assert out.out.startswith(f"{command} ") and "(dry-run" not in out.out
    assert not any(mark in out.out for mark in ("robot", "s3cret"))


def _about_to_end(home: Path) -> None:
    """Make each stored session one that a read of its token renews first."""
    held = home / ".loom" / "credentials"
    stored = json.loads(held.read_text())
    for entry in stored["profiles"].values():
        entry["expires_at"] = int(time.time()) + 1
    held.write_text(json.dumps(stored))


@pytest.mark.parametrize("named_by", ["--server-url", "LOOM_BASE_URL", "--profile"])
@pytest.mark.parametrize("command", ["memory-search", "export", "import"])
def test_a_command_with_its_own_http_client_renews_no_session_for_a_refused_address(
    command: str,
    named_by: str,
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a command that sends through an HTTP client of its own, signed by a
    stored session that is about to end and given a server address the rule refuses,
    sends anything: renews the session (which builds an HTTP client), opens a connection
    (the fixture fails the case if one is asked for), or ends other than with exit code
    1 and the refusal alone on standard error."""

    def no_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the command built an HTTP client")

    for name in ("AsyncClient", "Client", "get", "post"):
        monkeypatch.setattr(httpx, name, no_client)
    (home / "bundle").mkdir()
    (home / "bundle" / "index.md").write_text('---\nokf_version: "0.2"\n---\n')
    sign_in(home, default=("https://loom.example", "T1"))
    _about_to_end(home)
    argv = list(_SIGNED[command])
    if named_by == "LOOM_BASE_URL":
        monkeypatch.setenv("LOOM_BASE_URL", _CREDENTIAL)
    else:
        argv += ["--server-url", _CREDENTIAL]
    if named_by == "--profile":
        argv += ["--profile", "default"]
    code = _exit_code(argv)
    out = capsys.readouterr()
    assert (code, out.out, out.err) == (1, "", f"https://loom.example: {_ALONE}\n")


# A `Location` the HTTP library builds no request from: its port is no number.
_MOVED_TO_NO_ADDRESS = "https://elsewhere.example:made-up-0005/v1/made-up-0003"


@pytest.fixture
def moved(monkeypatch: pytest.MonkeyPatch) -> list[httpx.Request]:
    """Every HTTP client a command builds is answered 302 with `_MOVED_TO_NO_ADDRESS`
    as its `Location`, under the client's own hooks; the requests that were sent."""
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(302, headers={"Location": _MOVED_TO_NO_ADDRESS})

    real = httpx.AsyncClient

    def client(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        return real(*args, **{**kwargs, "transport": httpx.MockTransport(handler)})

    monkeypatch.setattr(httpx, "AsyncClient", client)
    return sent


def test_a_command_with_its_own_http_client_reads_no_location_of_a_redirect(
    home: Path, moved: list[httpx.Request], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the HTTP client of `memory-search`, of `loom export` and `loom import`
    or of `import-recall` and `import-brain` hands the HTTP library the `Location` of a
    redirect: for one it builds no request from, the call ends as the library's error,
    which quotes part of the `Location`, and not as the answer with its status."""
    code = _exit_code([*_OWN_CLIENT["memory-search"], "http://loom.example"])
    out = capsys.readouterr()
    assert (code, out.out, out.err) == (1, "", "  ✗ memory.search returned HTTP 302 Found\n")

    async def listed() -> None:
        async with okf._Client(argparse.Namespace(server_url="http://loom.example"), "t") as client:
            await client.post("memory.list", {})

    with pytest.raises(RuntimeError) as refused:
        asyncio.run(listed())
    assert str(refused.value) == "memory.list → HTTP 302 Found"

    async def written() -> None:
        writer, close = import_recall._make_http_writer(
            argparse.Namespace(token="t"), "http://loom.example", timeout_s=1.0
        )
        try:
            await writer("memory.set", {})
        finally:
            await close()

    with pytest.raises(RuntimeError) as failed:
        asyncio.run(written())
    assert str(failed.value) == "HTTP 302 Found"
    assert len(moved) == 3


@pytest.mark.parametrize(
    "status", [200, 204, 300, 301, 302, 303, 304, 305, 306, 307, 308, 404, 503]
)
def test_both_packages_drop_the_location_of_the_same_answers(status: int) -> None:
    """Fails when the response hook of this package's HTTP clients, which install
    without the SDK and so hold the rule themselves, and the SDK transport's drop the
    `Location` header of different answers, when either leaves it on one of the five
    redirect statuses, or when either drops another header or the `Location` of any
    other status."""
    kept = {"X-Request-Id": "rid-made-up-0004"}

    def answer() -> httpx.Response:
        return httpx.Response(status, headers={"Location": _MOVED_TO_NO_ADDRESS, **kept})

    ours, sdks = answer(), answer()
    asyncio.run(http_redirects.drop_location(ours))
    sdk_transport.drop_location(sdks)
    assert ours.headers == sdks.headers
    redirect = status in (301, 302, 303, 307, 308)
    assert dict(ours.headers) == ({} if redirect else {"location": _MOVED_TO_NO_ADDRESS}) | {
        "x-request-id": "rid-made-up-0004"
    }
    assert http_redirects.REDIRECTS == sdk_transport._REDIRECTS == _client.REDIRECTS


@pytest.mark.parametrize(
    "address",
    ["loom.example/base", "ftp://loom.example", "http://loom.example/a b", _CREDENTIAL],
    ids=["no scheme", "another scheme", "no request the library builds", "a credential"],
)
def test_an_import_that_built_no_request_prints_no_undo_line(
    address: str, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `ingest-transcript --file`, given an address no request is built
    from, prints the `undo:` line of a batch no turn of which can have been stored, or
    ends other than with exit code 7 and its one error line."""
    (home / "chat.md").write_text("# user\nhello\n")
    code = _exit_code([*_UNANSWERED["ingest-transcript"], address])
    out = capsys.readouterr()
    assert (code, out.out) == (7, "")
    lines = out.err.splitlines()
    assert len(lines) == 1 and lines[0].startswith("ERROR: thread ")


def test_a_refused_address_is_named_on_one_line() -> None:
    """Fails when the refusal of an address that holds a line break holds it: the line a
    command prints from it would break in two."""
    refusal = _client.address_refusal("http://loom.example\n")
    assert refusal.endswith(_NOT_AN_ADDRESS) and "\n" not in refusal


def test_a_file_address_is_not_opened(tmp_path: Path) -> None:
    """Fails when a sender hands the standard library an address the rule refuses: it
    opens a `file:` address as a local file, whose content would read as an answer."""
    held = tmp_path / "answer.json"
    held.write_text('{"stored": 1}')
    url = held.as_uri()
    assert _client.get_json(url, "") == (0, {"detail": f"{url} {_NOT_AN_ADDRESS}"})


# ---- a session's token a header cannot carry ------------------------------------------

# Commands signed by the stored session, as the words that reach `connect` first.
_SIGNED = {
    "workers status": ["workers", "status"],
    "memory-search": ["memory-search", "--namespace", "n", "--query", "q"],
    "knowledge source list": _LIST,
    "ingest-transcript": ["ingest-transcript", "--file", "chat.md", "--namespace", "docs"],
    "import-native-memory": ["import-native-memory", "--client", "claude-code"],
    "export": ["export", "--namespace", "docs", "--org", "acme", "--out", "exported"],
    # `bundle` passes the lint that runs before `connect`.
    "import": ["import", "bundle", "--namespace", "docs", "--org", "acme"],
}
_INSIDE = {"a line feed": "\n", "a tab": "\t", "U+00E9": "é", "U+20AC": "€"}


def _refused_line(profile: str) -> str:
    return f"the token from login:{profile} {NOT_HEADER_TEXT}\n"


@pytest.mark.parametrize("inside", _INSIDE.values(), ids=_INSIDE)
@pytest.mark.parametrize("command", _SIGNED)
def test_a_session_token_that_is_not_printable_ascii_ends_the_command_before_a_request(
    command: str, inside: str, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command signed by a `loom login` session whose token holds a
    character outside printable ASCII builds a request on it or opens a connection (the
    fixture fails the case if one is opened), ends other than with exit 1 and the SDK's
    reason alone on standard error, or prints a part of the token."""
    (home / "chat.md").write_text("# user\nhello\n")
    (home / "bundle").mkdir()
    (home / "bundle" / "index.md").write_text('---\nokf_version: "0.2"\n---\n')
    token = f"sk-made{inside}up-key"
    sign_in(home, default=(_SESSION, token))
    assert _exit_code(_SIGNED[command]) == 1
    out = capsys.readouterr()
    assert out.err == _refused_line("default") and out.out == ""
    assert no_part(out.err)


@pytest.mark.parametrize("named_by", ["--profile", "LOOM_PROFILE"])
def test_the_refusal_names_the_profile_read_and_no_saved_token_stands_in(
    named_by: str, home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the refusal names another profile than the one whose session was read,
    by the flag or by `LOOM_PROFILE`, or when the command goes on with the config file's
    token or the saved one and opens a connection."""
    token = "sk-made\tup-key"
    sign_in(home, default=(_SESSION, "T1"), staging=(_SESSION, token))
    (home / ".loom" / "config.json").write_text(json.dumps({"token": "cfg.tok"}))
    (home / ".loom" / "token").write_text("file.tok\n")
    argv = ["workers", "status"]
    if named_by == "--profile":
        argv += ["--profile", "staging"]
    else:
        monkeypatch.setenv("LOOM_PROFILE", "staging")
    assert _exit_code(argv) == 1
    out = capsys.readouterr()
    assert out.err == _refused_line("staging") and out.out == ""
    assert no_part(out.err)


def test_both_command_families_refuse_one_stored_token_with_one_reason(
    home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command of this package and a command of the SDK, given one stored
    session whose token holds a character outside printable ASCII, end with different
    exit codes or with reasons that differ after the SDK's `loom <command>: `."""
    token = "sk-made\nup-key"
    sign_in(home, default=(_SESSION, token))
    assert sdk_cli.main(["whoami"]) == 1
    sdk = capsys.readouterr()
    assert _exit_code(["workers", "status"]) == 1
    ours = capsys.readouterr()
    assert sdk.err == "loom whoami: " + ours.err and ours.err == _refused_line("default")
    assert sdk.out == ours.out == ""


# ---- a token that is no session, which a header cannot carry --------------------------

_KEY = "LOOM_API_KEY"
# Commands that resolve a token before they print, as the words that reach it first:
# through `connect`, and `demo` and `install` through `resolve_token`.
_KEYED = {
    "workers status": ["workers", "status"],
    "memory-search": ["memory-search", "--namespace", "n", "--query", "q"],
    "knowledge source list": _LIST,
    "ingest-transcript": ["ingest-transcript", "--file", "chat.md", "--namespace", "docs"],
    "export": ["export", "--namespace", "docs", "--org", "acme", "--out", "bundle"],
    "demo": ["demo"],
    # Its entry is a JSON file under the home.
    "install": ["install", "--client", "cursor"],
}
# One sender of each HTTP client from every source, the other commands from one.
_KEYED_CASES = [
    *(
        (command, source)
        for command in ("workers status", "memory-search")
        for source in TOKEN_SOURCES
    ),
    *((command, _KEY) for command in _KEYED if command not in ("workers status", "memory-search")),
]


def _files(home: Path) -> list[str]:
    return sorted(str(path.relative_to(home)) for path in home.rglob("*"))


@pytest.mark.parametrize("inside", _INSIDE.values(), ids=_INSIDE)
@pytest.mark.parametrize(("command", "source"), _KEYED_CASES)
def test_a_token_that_is_not_printable_ascii_ends_the_command_before_a_request(
    command: str,
    source: str,
    inside: str,
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a command given, from the flag, the environment, a token file or the
    config file, a token that holds a character outside printable ASCII builds a request
    on it or opens a connection (the fixture fails the case if one is opened), writes a
    file under the home (`loom install` its client's entry or the config file), ends
    other than with exit 1 and the one line that names the source alone on standard
    error, or prints a part of the token."""
    (home / "chat.md").write_text("# user\nhello\n")
    token = f"sk-made{inside}up-key"
    flag, env, named = token_at(source, token, home)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    before = _files(home)
    assert _exit_code([*_KEYED[command], *(["--token", flag] if flag else [])]) == 1
    out = capsys.readouterr()
    assert out.err == f"the token from {named} {NOT_HEADER_TEXT}\n" and out.out == ""
    assert no_part(out.err)
    assert _files(home) == before


def test_a_refused_token_file_is_named_on_one_line(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the refusal of a token read from a file whose name holds a line feed
    is more than one line, shows the name other than with that character escaped, or
    holds a part of the token."""
    named = home / "to\nken"
    token = "sk-made\nup-key"
    named.write_text(token)
    monkeypatch.setenv("LOOM_API_KEY_FILE", str(named))
    assert _exit_code(["workers", "status"]) == 1
    out = capsys.readouterr()
    shown = str(home / "to\\nken")
    assert out.err == f"the token from {shown} {NOT_HEADER_TEXT}\n" and out.out == ""
    assert no_part(out.err)


def test_a_dry_run_that_resolves_a_token_is_refused(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a dry run that resolves a token, the session import's listing, goes
    on with one that holds a character outside printable ASCII."""
    token = "sk-made\nup-key"
    monkeypatch.setenv(_KEY, token)
    assert _exit_code(["ingest-transcript", "--discover"]) == 1
    out = capsys.readouterr()
    assert out.err == f"the token from {_KEY} {NOT_HEADER_TEXT}\n" and out.out == ""


def test_a_run_that_resolves_no_token_is_not_refused(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the refusal is made outside the place a token is resolved: a dry run
    of a file resolves none and sends nothing, whatever `LOOM_API_KEY` holds."""
    (home / "chat.md").write_text("# user\nhello\n")
    token = "sk-made\nup-key"
    monkeypatch.setenv(_KEY, token)
    argv = ["ingest-transcript", "--file", "chat.md", "--namespace", "docs", "--dry-run"]
    assert _exit_code(argv) == 0
    out = capsys.readouterr()
    assert "would ingest 1 turns" in out.out and NOT_HEADER_TEXT not in out.err


# The names this package reads a server address under.
_ADDRESS_NAMES = frozenset({"server_url", "base_url", "base"})
# The values read under one of those names that are no client's address, as
# `module.name`, each with what it is.
_NO_CLIENT_ADDRESS = {
    "up.base_url": "the `http://localhost:<port>` that `loom up` builds for its own stack",
    "doctor.base": "ClickHouse's address, built from the host and port settings",
    "restore.base": "the words of a command",
    "native_entries.base": "a memory key",
}


def _address_name(value: ast.expr) -> str:
    """The name `address_pin._reads_an_address` matched in `value`."""
    if isinstance(value, ast.Subscript):
        return str(getattr(value.slice, "value", ""))
    return str(getattr(value, "id", "") or getattr(value, "attr", ""))


def test_every_line_of_the_server_package_shows_a_server_address_through_the_one_rule() -> None:
    """An f-string of `server/cli` that formats a value read under the name
    `server_url`, `base_url` or `base` builds the address of a route: the value opens
    the f-string and `/` follows. A line shows the address through `server_shown`.

    Fails when a message or a printed line formats a server address as given, and names
    its `module:line`; `_NO_CLIENT_ADDRESS` names the values under those names that are
    no client's address, and a row of it that matches nothing fails too. Not seen here,
    and held by the cases of each line: an address read under another name, one passed
    through a call, a text joined without an f-string, and a text that opens with the
    address and a `/`, whatever follows the route."""
    found: dict[str, list[str]] = {}
    for module, tree in _trees(Path(server.cli.__file__).parent).items():
        for node in ast.walk(tree):
            if not isinstance(node, ast.JoinedStr):
                continue
            for at, part in enumerate(node.values):
                if not isinstance(part, ast.FormattedValue):
                    continue
                if not address_pin._reads_an_address(part.value, _ADDRESS_NAMES):
                    continue
                if not address_pin._builds_an_address(node.values, at):
                    name = f"{module}.{_address_name(part.value)}"
                    found.setdefault(name, []).append(f"{module}:{part.value.lineno}")
    as_given = [at for name in set(found) - set(_NO_CLIENT_ADDRESS) for at in found[name]]
    assert sorted(as_given) == [], "show the address through _client.server_shown"
    assert sorted(set(_NO_CLIENT_ADDRESS) - set(found)) == [], "gone: remove it"


def test_session_words_are_what_the_run_was_given(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a printed command names the server `connect` resolved in place of the
    one the run was given, names a server for a run that gave none, or when a table
    returns other flags or another order."""
    monkeypatch.setenv("HOME", str(tmp_path))
    for name in ("LOOM_PROFILE", "LOOM_CONFIG_FILE", "LOOM_API_KEY_FILE", "LOOM_CLIENT_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_API_KEY", "t")
    monkeypatch.setenv("LOOM_BASE_URL", "https://resolved.example")

    typed = argparse.Namespace(server_url="https://staging.example/", token=None, profile=None)
    typed.org = "acme"
    assert _client.connect(typed) == ("t", "LOOM_API_KEY")
    assert typed.server_url == "https://staging.example"
    assert _client.session_words(typed) == [
        "--server-url",
        "https://staging.example/",
        "--org",
        "acme",
    ]
    # A second `connect` on the same arguments keeps the first answer.
    _client.connect(typed)
    assert _client.session_words(typed) == [
        "--server-url",
        "https://staging.example/",
        "--org",
        "acme",
    ]

    resolved = argparse.Namespace(server_url=None, token=None, profile=None, org=None)
    _client.connect(resolved)
    assert resolved.server_url == "https://resolved.example"
    assert _client.session_words(resolved) == []
    _client.connect(resolved)
    assert _client.session_words(resolved) == []

    args = server_parser().parse_args(["knowledge", "source", "list", "--namespace", "n", *GIVEN])
    assert _client.session_words(args) == GIVEN
    assert _client.session_words(args, _client.SDK_OPTIONS) == [
        "--org",
        "acme",
        "--server",
        "https://staging.example",
        "--profile",
        "work",
    ]
    assert _client.session_words(args, _client.SDK_SERVER_OPTIONS) == [
        "--server",
        "https://staging.example",
        "--profile",
        "work",
    ]
    assert _client.session_words(args, (("--org", "org"), ("--namespace", "namespace"))) == [
        "--org",
        "acme",
        "--namespace",
        "n",
    ]


_WORK = "https://loom.work.example"
_ACME = jwt({"sub": "dana", "org": "acme"})
_HELD = {"sources": [{"name": "handbook", "sync": {"absent_held": 3, "copies": 40}}]}


def _token_run(*argv: str) -> argparse.Namespace:
    """The arguments of a `loom knowledge source list` run at `_WORK` given `argv`, once
    `connect` resolved its token."""
    listing = ["knowledge", "source", "list", "--namespace", "docs", "--server-url", _WORK]
    args = server_parser().parse_args([*listing, *argv])
    _client.connect(args)
    return args


def _accept_and_record(args: argparse.Namespace) -> tuple[str, str]:
    """The command that accepts a held retirement, a command of this package, and the
    `loom call` that records results, a command of the SDK, as a run with `args` prints
    them."""
    (held,) = knowledge_source._held_lines(args, _HELD)
    record = knowledge_source._record_results(args).split("with: ")[1].split(" (source_uri")[0]
    return held.split("accept the loss: ")[1], record


def test_a_command_printed_by_a_run_given_a_token_names_the_org_it_signs_for(home: Path) -> None:
    """Fails when a command printed by a run given `--token` and no `--org` leaves out
    the org that token signs for: run as printed, it acts in the org of whatever token
    its shell resolves. Fails too when the line holds the token, or a printed
    `loom login` names the org."""
    saved = jwt({"sub": "dana", "org": "dev"})
    (home / ".loom" / "token").write_text(saved + "\n")
    args = _token_run("--token", _ACME)
    accept, record = _accept_and_record(args)
    assert shlex.split(accept)[-4:] == ["--server-url", _WORK, "--org", "acme"]
    assert knowledge_source._principal(parsed(accept)) == (saved, "acme")
    assert session_of(record) == ("acme", _WORK, None)
    login = _client.not_signed_in(args)
    assert session_of(login.split("`")[1]) == (None, _WORK, None)
    for line in (accept, record, login):
        assert "--token" not in line and _ACME not in line


@pytest.mark.parametrize(
    ("argv", "env", "org"),
    [
        ([], {"LOOM_API_KEY": _ACME}, None),
        (["--token", "t"], {}, None),
        (["--token", _ACME, "--org", "other"], {}, "other"),
    ],
    ids=["a token of the environment", "a token that names no org", "an org beside the token"],
)
def test_a_printed_command_names_no_org_but_the_one_its_run_was_given(
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    env: dict[str, str],
    org: str | None,
) -> None:
    """Fails when a printed command names an org for a run whose token came from the
    environment, which the next command in the same shell reads again, or for a
    `--token` that names none, or names another org than the `--org` given beside the
    token."""
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    accept, record = _accept_and_record(_token_run(*argv))
    assert (parsed(accept).org or None, session_of(record)[0]) == (org, org)


def test_a_sign_in_hint_names_the_server_the_run_was_given() -> None:
    """Fails when the `loom login` a command prints after it found no token signs in to
    another server than the run was given, or carries `--org`, which selects no server.
    The arguments here never went through `connect`."""
    none = argparse.Namespace(server_url=None, profile=None, org="acme")
    assert _client.not_signed_in(none) == "not signed in; run `loom login`"
    given = argparse.Namespace(server_url="https://staging.example", profile=None, org="acme")
    hint = _client.not_signed_in(given)
    assert hint == "not signed in; run `loom login --server https://staging.example`"
    assert session_of(hint.split("`")[1]) == (None, "https://staging.example", None)


CODE = ["--org", "acme", "--namespace", "code-x"]


@pytest.mark.parametrize(
    ("given", "tail"),
    [([], ""), (CODE, " --org acme --namespace code-x"), (CODE[2:], " --namespace code-x")],
    ids=["none", "both", "namespace"],
)
def test_a_printed_loom_code_command_names_the_org_and_namespace_given(
    given: list[str], tail: str
) -> None:
    """Fails when a `loom code` command printed by a run given `--org` or `--namespace`
    leaves it out, so the printed command indexes the deployment's default code
    namespace, or names one the run read from the settings."""
    init = server_parser().parse_args(["code", "init", *given])
    assert code_maintenance.next_line(init) == (
        f"next: loom code backfill --embed{tail}   (or --phase index, then --phase embed)"
    )
    backfill = server_parser().parse_args(["code", "backfill", *given])
    assert code_backfill.embed_line(backfill) == f"run: loom code backfill --phase embed{tail}"
    assert code_backfill.init_hint(backfill) == f"run `loom code init{tail}`"
    for line in (
        code_maintenance.next_line(init).removeprefix("next: ").split("   ")[0],
        code_backfill.embed_line(backfill).removeprefix("run: "),
        code_backfill.init_hint(backfill).split("`")[1],
    ):
        again = parsed(line)
        assert (again.org, again.namespace) == (init.org, init.namespace)
