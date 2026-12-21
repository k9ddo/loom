"""The checkout facts `loom why` reads: the origin in the form the server derives a
repository's id from (never a credential), the path from the checkout's root, the commit
the lines are read at, and whether the file differs from it; the one rule that reads the
origin's URL and a repository reference a person types without the user info of a URL,
held equal for the SDK's function and the server's by one table of forms
(tests/fixtures/repo_reference_rows.json, which the plugins' port reads too); the
repository a `--repo` names, never sent with a credential; and the options of the
commands the SDK package serves that take a repository reference, each read by that
rule."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from loom import _checkout, cli

from server.code.app import repo_scope
from server.code.app.repos import repo_slug
from server.code.domain.index import remote as server_remote
from server.code.domain.index.remote import identity_parts, reference_tag, repo_id_of
from tests.unit import code_registry_fake
from tests.unit.code_fixtures import assert_linear
from tests.unit.git_repo import git

# The rule as the SDK and as the server spell it: one table holds both.
RULES = [_checkout.without_user_info, server_remote.without_user_info]
RULE_IDS = ["sdk", "server"]


@pytest.mark.parametrize(
    "url",
    [
        "https://git.example/Acme/API.git",
        "ssh://git@git.example:22/acme/api",
        "git@git.example:acme/api.git",
        "https://git.example:443/acme/api",
        "https://ci:made-up@git.example/acme/api.git",
        "git.example/acme/api",
    ],
)
def test_the_canonical_remote_is_the_one_the_server_hashes(url: str) -> None:
    canonical = _checkout.canonical_remote(url)
    assert canonical == "git.example/acme/api" and "made-up" not in canonical
    assert reference_tag(url) == reference_tag(canonical) == "repo:f838eeb29e"


def test_a_reference_with_no_host_has_no_canonical_remote() -> None:
    assert _checkout.canonical_remote("acme/api") == ""


def test_a_repo_reference_is_sent_without_a_credential() -> None:
    """What `loom why`, `loom catch-up` and `loom runs` send for `--repo`: a URL as its
    host/owner/name, an owner/name or a code namespace as given, and never a URL that
    names no repository, whose user info can be a credential."""
    assert _checkout.repo_reference("https://sam:tok@github.com/acme/api") == "github.com/acme/api"
    assert [_checkout.repo_reference(ref) for ref in ("acme/api", "code-acme", "")] == [
        "acme/api",
        "code-acme",
        "",
    ]
    for bad in ("https://sam:tok@github.com/acme", "sam@github.com"):
        with pytest.raises(ValueError, match="--repo names no repository"):
            _checkout.repo_reference(bad)


def test_a_repo_reference_with_a_raw_slash_in_its_user_info_names_the_repository() -> None:
    """Fails when the reference sent for a URL whose user info holds a raw `/` holds a
    part of that user info, or when a URL whose port is no number, which names no
    repository once read, is sent."""
    sent = _checkout.repo_reference("https://ci:made/up@git.example/acme/api.git")
    assert sent == "git.example/acme/api"
    with pytest.raises(ValueError, match="--repo names no repository"):
        _checkout.repo_reference("https://git.example:made-up/acme/api@v2.git")


NESTED = "git.example/acme/platform/api"


@pytest.mark.parametrize(
    "ref",
    [
        "https://ci:made-up@git.example/acme/platform/api.git",
        "ci@git.example:acme/platform/api.git",
        "ssh://ci@git.example:22/Acme/Platform/API",
        NESTED,
    ],
)
def test_a_repo_reference_holds_every_part_of_a_path_of_more_than_two_parts(ref: str) -> None:
    """Fails when the reference sent for a repository whose path has more than two parts
    leaves a part out, or holds a part of a user info: the server matches a name by the
    last two parts of what it is sent."""
    assert _checkout.repo_reference(ref) == NESTED


@pytest.mark.parametrize("host", ["git.example", "mirror.example"])
def test_the_reference_sent_names_a_nested_repository_to_the_server(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, host: str
) -> None:
    """Fails when the server does not resolve the reference a command sends, for a
    checkout or a `--repo` of a repository whose path has more than two parts, to that
    repository: by its id under the host the registry holds, and by its name, the last
    two parts, under another host name; or when a checkout is named by another text
    than a `--repo` of its origin's URL. The registry here is the real resolver over
    that repository and one named by the first two parts of the same path."""
    nested = code_registry_fake.entry(
        "code-api", "acme/platform/api", f"https://{NESTED}.git", org="o"
    )
    other = code_registry_fake.entry(
        "code-platform", "acme/platform", "https://other.example/acme/platform.git", org="o"
    )
    code_registry_fake.configure(monkeypatch, nested, other)
    url = f"https://ci:made-up@{host}/acme/platform/api.git"
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", url)
    checkout = _checkout.find(str(work))
    assert checkout is not None
    sent = {"--repo": _checkout.repo_reference(url), "checkout": checkout.remote}
    resolved = {
        how: getattr(repo_scope.resolve_repository("o", reference), "code_namespace", None)
        for how, reference in sent.items()
    }
    assert resolved == {"--repo": "code-api", "checkout": "code-api"}
    assert sent["checkout"] == sent["--repo"]


NAMED = "https://git.example/acme/api.git"
# A repository reference as a person types it, or as an op takes it, and as it is read:
# the rows the plugins' port reads too (integrations/claude-code-plugin/tests).
_ROWS = Path(__file__).resolve().parents[1] / "fixtures" / "repo_reference_rows.json"
_TABLE = json.loads(_ROWS.read_text(encoding="utf-8"))
TYPED: list[tuple[str, str]] = [(typed, read) for typed, read in _TABLE["rows"]]
# A reference and the host/owner/name it names, '' for one that names none.
IDENTITIES: list[tuple[str, str]] = [(ref, named) for ref, named in _TABLE["identities"]]


def _path_or_backslash(ref: str) -> bool:
    """Whether a reference holds a `\\` or starts as a path on the machine does: after
    the remote-helper prefixes it starts with, with `/`, `~/`, `./`, `../`, `file://` in
    any letter case, or one letter followed by `:` and a `/` or a `\\`. A path that
    follows a login holds an `@`, which `UNNAMED` and `_offered` read themselves."""
    address = re.sub(r"^(?:[a-z0-9+.-]+::)*", "", ref, flags=re.IGNORECASE)
    starts = re.match(r"file://|(?:~|\.\.?)?/|[a-z]:[\\/]", address, re.IGNORECASE)
    return "\\" in ref or starts is not None


# A percent-encoded `@`, `?` or `#`, with hex digits in either case.
_ESCAPED = re.compile(r"%(?:40|3[fF]|23)")
# The references of the table that name none and are no plain owner/name or namespace.
UNNAMED = [
    ref
    for ref, named in IDENTITIES
    if not named
    and (
        any(c in ref for c in ("://", "@", "?", "#"))
        or _ESCAPED.search(ref)
        or _path_or_backslash(ref)
    )
]


def _server_reduction(ref: str) -> str:
    """The host/owner/name the server derives the id of a reference from; '' for none."""
    parts = identity_parts(ref)
    return "/".join(parts[:3]) if len(parts) >= 3 else ""


@pytest.mark.parametrize("rule", RULES, ids=RULE_IDS)
@pytest.mark.parametrize(("typed", "read"), TYPED)
def test_a_typed_reference_is_read_without_the_user_info_of_a_url(
    rule: Callable[[str], str], typed: str, read: str
) -> None:
    """Fails when a reference read by the SDK's rule or the server's holds the user info
    of a URL with a scheme (its authority up to the last `@`, after any remote-helper
    prefixes too, a percent-encoded `@` included, and one that holds a raw `/`, `?` or
    `#` after a `:` that no port follows), a character that renders as nothing, or the
    white space around it, or when anything else of the value changes: the scheme as
    typed, a host in brackets, a numeric or empty port and an `@` after it, a name, an
    id, a host/owner/name, the SSH login name of `user@host:path`, a local path and a
    helper address that is no URL are read as typed. A value of white space and
    characters that render as nothing alone is read as the empty value."""
    assert rule(typed) == read


@pytest.mark.parametrize("value", [v for row in TYPED for v in row])
def test_the_server_and_the_sdk_reduce_a_reference_alike(value: str) -> None:
    """Fails when the host/owner/name the server derives the id of a reference from
    differs from the one the SDK sends, for a reference as typed or as read."""
    assert _server_reduction(value) == _checkout.canonical_remote(value)


@pytest.mark.parametrize(("ref", "named"), IDENTITIES)
def test_a_reference_names_one_host_owner_name_on_the_server_and_in_the_sdk(
    ref: str, named: str
) -> None:
    """Fails when the server or the SDK reduces a reference to another host/owner/name
    than its row: a path on the machine names none, a reduction with an `@`, a `?` or a
    `#`, written or percent-encoded, or a `\\` in any part names none, an escape in a
    user info the reader cuts and an escaped `%` cost a reference nothing, the host
    part is read after its last `@`, an empty host names none, the remote-helper
    prefixes a reference starts with and a scheme of any name are no part of the
    reduction, a host written in brackets is one part with the `:` it holds, a `:`
    after the first `/` that follows the host stays in its owner or its name, and a URL
    that ends with its port names none. The id is 10 hex of sha256 over that text, and
    '' where there is none."""
    assert _server_reduction(ref) == named == _checkout.canonical_remote(ref)
    tag = "repo:" + hashlib.sha256(named.encode()).hexdigest()[:10] if named else ""
    assert reference_tag(ref) == tag
    assert repo_id_of(ref) == tag.removeprefix("repo:")


@pytest.mark.parametrize(
    "parts_of", [identity_parts, _checkout._identity_parts], ids=["server", "sdk"]
)
@pytest.mark.parametrize("ref", [ref for ref, named in IDENTITIES if named])
def test_the_host_and_path_a_reference_reduces_to_reduce_to_themselves(
    parts_of: Callable[[str], list[str]], ref: str
) -> None:
    """Fails when the server or the SDK reads other parts in the host and path it
    reduces a reference of the shared section to: a `:` after the host that splits an
    owner or a name, or digits after one that are dropped as a port. A command sends
    that text for a checkout and for a `--repo`, and the server derives from it the id
    the checkout names."""
    parts = parts_of(ref)
    assert len(parts) >= 3
    assert parts_of("/".join(parts)) == parts


# Every value of the shared table: a reference as typed, as read, and each one of the
# section of identities.
TABLE_VALUES = list(
    dict.fromkeys([value for row in TYPED for value in row] + [ref for ref, _ in IDENTITIES])
)


@pytest.mark.parametrize(
    "parts_of", [identity_parts, _checkout._identity_parts], ids=["server", "sdk"]
)
def test_the_text_a_value_of_the_table_reduces_to_reads_as_itself(
    parts_of: Callable[[str], list[str]],
) -> None:
    """Fails when the server or the SDK reads other parts in the text a value of the
    shared table reduces to than the reduction gave: in its host and path, or in the
    first three parts of it, the `host/owner/name`. A value with no identity reduces to
    no text, which has no parts. A first part that holds a `:` outside a host in
    brackets reads as a host and a port, or as a host and a path, so a value that
    reduces to one has no identity: no host stands before the `:` that ends its host
    part."""
    assert len(TABLE_VALUES) > 150
    for value in TABLE_VALUES:
        parts = parts_of(value)
        assert parts_of("/".join(parts)) == parts, ascii(value)
        assert parts_of("/".join(parts[:3])) == parts[:3], ascii(value)


@pytest.mark.parametrize("ref", UNNAMED)
def test_a_reference_that_names_no_host_owner_name_is_not_sent(ref: str) -> None:
    """Fails when `--repo` sends a value that names no host/owner/name and holds `://`,
    an `@`, a `?` or a `#`, written or percent-encoded, or a `\\`, or is a path on the
    machine, or when an owner/name is read from it."""
    with pytest.raises(ValueError, match="--repo names no repository"):
        _checkout.repo_reference(ref)
    assert _checkout.owner_name(ref) == ""


@pytest.mark.parametrize("ref", ["C:\\Users\\ci\\acme\\api", "/srv/api.git", "/acme/api"])
def test_a_path_on_the_machine_with_no_host_owner_name_is_not_sent(ref: str) -> None:
    """Fails when `--repo` sends a path on the machine whose reduction has fewer than
    three parts, written with `\\` or with `/`, or when an owner/name is read from its
    folders."""
    with pytest.raises(ValueError, match="--repo names no repository") as refused:
        _checkout.repo_reference(ref)
    assert not any(part in str(refused.value) for part in ("Users", "srv", "acme"))
    assert _checkout.owner_name(ref) == ""


def _offered(ref: str) -> bool:
    """Whether a reference is a form the refusal of `--repo` offers: a `repo:<id>`, a
    code namespace, an owner/name or a host/owner/name with no `@`, `?` or `#`, or a URL
    of a host, an owner and a name with none of the three after the host. A path on the
    machine is none of them, and neither is a value that holds one of the three
    percent-encoded, which is that character in another spelling. A URL whose
    authority has a `:` and nothing before it, after its user info, has no host. A
    value with a `\\` is counted as not offered by decision: the line does not name
    that character."""
    if _path_or_backslash(ref) or _ESCAPED.search(ref):
        return False
    if not any(c in ref for c in ("://", "@", "?", "#")):
        return True
    _, scheme, rest = ref.partition("://")
    authority, _, path = rest.partition("/")
    host = authority.rpartition("@")[2]
    # A host in brackets holds its `:`; any other ends at the first one.
    hosted = host if host.startswith("[") else host.partition(":")[0]
    named = [part for part in path.split("/") if part]
    return bool(scheme and hosted and len(named) >= 2) and not any(c in host + path for c in "@?#")


@pytest.mark.parametrize("ref", UNNAMED)
def test_the_refusal_offers_no_form_it_refuses(ref: str) -> None:
    """Fails when the line a refused `--repo` ends with offers a form the reference it
    refused has: the forms it names are ones the command takes."""
    assert not _offered(ref)
    with pytest.raises(ValueError) as refused:
        _checkout.repo_reference(ref)
    assert str(refused.value) == (
        "--repo names no repository: pass repo:<id>, a code namespace, an owner/name or "
        "host/owner/name with no @, ? or #, or a URL of a host, an owner and a name with no "
        "@, ? or # after the host"
    )


@pytest.mark.parametrize(
    ("ref", "sent"),
    [
        ("repo:f838eeb29e", "repo:f838eeb29e"),
        ("code-api", "code-api"),
        ("acme/api", "acme/api"),
        ("git.example/acme/api", "git.example/acme/api"),
        ("https://git.example/acme/api.git", "git.example/acme/api"),
        ("https://ci:made-up@git.example/acme/api.git", "git.example/acme/api"),
        ("ssh://ci@git.example:2222/acme/platform/api", "git.example/acme/platform/api"),
    ],
)
def test_each_form_the_refusal_offers_is_taken(ref: str, sent: str) -> None:
    """Fails when `--repo` refuses a form its refusal offers, or sends more of it than
    what names the repository."""
    assert _offered(ref)
    assert _checkout.repo_reference(ref) == sent


def parts_one_release_behind(value: str) -> list[str]:
    """The parts a server replica one release behind reads in `value`, a value with no
    scheme and no remote-helper prefix: after the login of `login@host:path` and a host
    in brackets, it drops a `:` before a `/`, with the digits between them where the
    value has no such login, and then splits at the first `:` left, wherever it stands.
    The first part is read after its last `@`. The rolling-upgrade rule "A remote names
    its host, owner and name whatever its scheme is called, and a `:` ends the host
    only before the first `/`" states the two readings."""
    login = re.match(r"[^@/]+@", value)
    text = value[login.end() :] if login else value
    host = re.match(r"(?:[^@/:\[]*@)*\[[^\]/?#@]*\]", text)
    at = host.end() if host else 0
    port = r":/" if login and ":" not in login.group() else r":(\d+)?/"
    rest = re.sub(port, "/", text[at:], count=1).replace(":", "/", 1)
    reduced = re.sub(r"\.git$", "", (text[:at] + rest).rstrip("/"), flags=re.IGNORECASE)
    parts = [part for part in reduced.rstrip("/").lower().split("/") if part]
    if parts:
        parts[0] = parts[0].rpartition("@")[2]
    return parts


def read_one_release_behind(value: str) -> str:
    """The `host/owner/name` a server replica one release behind reads in `value`: the
    first three of the parts it reads (`parts_one_release_behind`). '' for fewer than
    three parts."""
    parts = parts_one_release_behind(value)
    return "/".join(parts[:3]) if len(parts) >= 3 else ""


# A value a command is given for the server to resolve, and what the command sends for
# it; None where it sends nothing. The first three are written `host:path` with a `:` in
# the path: the two builds that serve during an upgrade read each alike as written, and
# its host and path as two repositories. The last two have a name that ends in `.git`
# twice: the server cuts one `.git` from a name, so it reads another owner/name in the
# host and path of each than in the value.
SENT: list[tuple[str, str | None]] = [
    ("git.example:acme/api:team", "git.example:acme/api:team"),
    ("git@git.example:acme/api:team", None),
    ("git.example:acme:team/api", "git.example:acme:team/api"),
    ("git@git.example:acme/api.git", "git.example/acme/api"),
    ("git.example:acme/api", "git.example/acme/api"),
    ("git.example/acme/api.git.git", "git.example/acme/api.git.git"),
    ("git.example/corp/acme/api.git.git", "git.example/corp/acme/api.git.git"),
]
# The line a command ends with for a value it sends nothing for.
NOT_SENT = (
    "--repo names no repository: pass repo:<id>, a code namespace, an owner/name or "
    "host/owner/name with no @, ? or #, or a URL of a host, an owner and a name with no "
    "@, ? or # after the host"
)


def reads_alike(typed: str, sent: str) -> bool:
    """Whether this build and a server replica one release behind each read in `sent`
    the `host/owner/name` both read in `typed`."""
    named = _checkout.canonical_remote(typed)
    return (
        read_one_release_behind(typed) == named
        and _checkout.canonical_remote(sent) == read_one_release_behind(sent) == named
    )


@pytest.mark.parametrize(("typed", "sent"), SENT)
def test_a_command_sends_a_text_both_builds_read_as_the_typed_repository(
    typed: str, sent: str | None
) -> None:
    """Fails when a command sends, for the server to resolve, the host and path of a
    value written `host:path` whose path holds a `:`: the two builds that serve during
    an upgrade read that text as two repositories, and each reads the value as written
    as the one it names. So such a value goes as read, and one that holds an `@` is sent
    nowhere, with the line that names the option. A host and path that holds no `:`
    after its host is read alike by both."""
    if sent is None:
        with pytest.raises(ValueError) as refused:
            _checkout.repo_sent(typed)
        assert str(refused.value) == NOT_SENT
        return
    assert _checkout.repo_sent(typed) == sent
    assert reads_alike(typed, sent)
    assert not reads_alike("git.example/acme/api:team", "git.example/acme/api:team")


@pytest.mark.parametrize("typed", sorted({row[0] for row in (*TYPED, *IDENTITIES)}))
def test_what_a_command_sends_for_a_reference_names_no_login_and_reads_alike_on_both_builds(
    typed: str,
) -> None:
    """Fails when a command sends, for a reference of the table, a value that holds an
    `@` or a part of a user info of the table, a value other than the reduction
    (`repo_reference`) or the value read, or a reduction that holds a `:` after its
    host, which a server replica one release behind reads as another repository than
    this build does."""
    read = _checkout.without_user_info(typed)
    try:
        sent = _checkout.repo_sent(read)
    except ValueError:
        return
    assert "@" not in sent and "made" not in sent
    if sent == read:
        return
    assert sent == _checkout.repo_reference(read)
    assert ":" not in sent.partition("/")[2]
    assert read_one_release_behind(sent) == _checkout.canonical_remote(sent)


@pytest.mark.parametrize(
    "reduce", [_server_reduction, _checkout.canonical_remote], ids=["server", "sdk"]
)
def test_a_reference_is_judged_in_one_pass(reduce: Callable[[str], str]) -> None:
    """Fails when reducing a reference whose host part holds many `@` costs more than one
    pass over it. The larger value is long enough that a spelling that reads the part
    again for each `@` costs several times the floor."""

    def cost(size: int) -> float:
        value = "a@" * (size // 2) + "h/o/n"
        started = time.process_time()
        assert reduce(value) == "h/o/n"
        return time.process_time() - started

    assert_linear(cost, 100_000, 400_000, floor=0.1)


@pytest.mark.parametrize("rule", RULES, ids=RULE_IDS)
@pytest.mark.parametrize("unit", ["a:x/@", "[a]:x/@", "a[b]:x/@", "a:x@", "a::"])
def test_the_rule_reads_a_value_in_one_pass(rule: Callable[[str], str], unit: str) -> None:
    """Fails when reading a URL costs more than one pass over it: a spelling that reads
    the value again after each cut costs its length once for each cut. The larger value
    is long enough that such a spelling costs several times the floor."""

    def cost(size: int) -> float:
        value = "https://" + unit * (size // len(unit)) + "h/o/n"
        started = time.process_time()
        assert rule(value) == ("https://h/o/n" if "@" in unit else value)
        return time.process_time() - started

    assert_linear(cost, 100_000, 400_000, floor=0.1)


def test_the_host_owner_and_name_of_a_url_are_those_of_the_url_without_its_user_info() -> None:
    """Fails when the host/owner/name of a URL whose user name holds an `@` is not the
    repository's, when the reference `loom why`, `loom catch-up` and `loom runs` send for a
    URL behind a remote-helper prefix, or with a scheme that holds a `-`, differs from the
    one they send for the same URL without user info, or when the owner/name of a URL
    whose path has one part holds a part of its user info."""
    at_in_user = "https://ci@corp.example:made-up@git.example/acme/api.git"
    assert _checkout.canonical_remote(at_in_user) == "git.example/acme/api"
    assert _checkout.repo_reference(at_in_user) == "git.example/acme/api"
    for url in (
        "helper::https://ci:made-up@git.example/acme/api",
        "x-proto://ci:made-up@git.example/acme/api",
    ):
        sent = _checkout.repo_reference(url)
        assert sent == _checkout.repo_reference(url.replace("ci:made-up@", ""))
        assert "ci:" not in sent and "made-up" not in sent
    assert _checkout.owner_name("https://ci:made-up@git.example/api.git") == "git.example/api"


@pytest.mark.parametrize(
    "ref",
    ["ci:made-up@git.example/api", "git@git.example:api.git", "ci@corp@git.example:api.git"],
)
def test_the_owner_name_of_a_reference_holds_no_login(ref: str) -> None:
    """Fails when the owner/name of a reference whose path has one part is not its host
    and its name, the last two parts of its reduction: the login before the host, one
    that holds an `@` too, is no part of it."""
    assert _checkout.owner_name(ref) == "git.example/api"


def test_a_typed_url_with_a_path_of_one_part_is_named_by_its_host_and_name() -> None:
    """Fails when the owner/name the server reduces a typed URL whose path has one part
    to, once read, is not its host and its name, the name the server lists such a
    repository by."""
    assert repo_slug(_checkout.without_user_info("https://made-up@git.example/api.git")) == (
        "git.example/api"
    )


def _repository_options(
    parser: argparse.ArgumentParser, command: tuple[str, ...] = ()
) -> Iterator[tuple[str, argparse.Action]]:
    """(command, option) for each option of `parser` and of its subcommands that is
    `--repo` or `--repository`, or ends in `-repo` or `-repository`."""
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, sub in action.choices.items():
                yield from _repository_options(sub, (*command, name))
        elif any(s.endswith(("-repo", "-repository")) for s in action.option_strings):
            yield " ".join(command), action


def test_every_option_that_takes_a_repository_reference_reads_it_by_the_one_rule() -> None:
    """Fails when an option of a command the SDK package serves (`cli.build_parser()`)
    named `--repo` or `--repository`, or whose name ends in `-repo` or `-repository`, is
    declared without `type=_checkout.without_user_info`, or when the commands that take
    one are not the ones listed here: a new one is declared the same way and added. An
    option that names a repository under another spelling is not seen here; a command
    the server package adds to the `loom` program is held by
    tests/unit/test_repo_reference_fields.py."""
    options = list(_repository_options(cli.build_parser()))
    assert {command for command, _ in options} == {
        "catch-up",
        "docs check",
        "docs confirm",
        "docs covering",
        "docs enable",
        "docs from-code",
        "docs protect",
        "docs stale",
        "docs unprotect",
        "holds place",
        "holds show",
        "holds update",
        "ontology try",
        "pr decisions",
        "runs",
        "skill save",
        "why",
    }
    read = _checkout.without_user_info
    assert [command for command, option in options if option.type is not read] == []


def _origin(tmp_path: Path, url: str) -> Path:
    """A checkout with no commit whose origin is `url`; nothing is fetched."""
    work = tmp_path / "work"
    git(tmp_path, "init", "-b", "main", str(work))
    git(work, "remote", "add", "origin", url)
    return work


# An origin as git prints it and what `origin_repo` returns for it. Each path has two
# parts, so the server reduces both to one owner/name, and it derives one repository id
# from both.
WITH_USER_INFO = [
    ("https://ci:made-up@git.example/acme/api.git", NAMED),
    ("https://made-up@git.example/acme/api.git", NAMED),
    ("https://ci@corp.example:made-up@git.example/acme/api.git", NAMED),
    (
        "HTTPS://ci:made-up@Git.Example:8443/Acme/Api.git/",
        "HTTPS://Git.Example:8443/Acme/Api.git/",
    ),
    ("ssh://git@git.example:2222/acme/api.git", "ssh://git.example:2222/acme/api.git"),
    ("a::b::https://ci:made-up@git.example/acme/api", "a::b::https://git.example/acme/api"),
    (
        "helper::https://ci:made-up@git.example/acme/api",
        "helper::https://git.example/acme/api",
    ),
]
HELPER = WITH_USER_INFO[-1][0]
# The tag the server derives from each origin, as git prints it and as it is read: the
# repository's own in every form, since a remote-helper prefix is no part of the
# reduction.
TAG = "repo:f838eeb29e"
FORMS = [
    "user-and-password",
    "user",
    "at-in-user",
    "case-and-port",
    "ssh-login",
    "two-helper-prefixes",
    "helper-prefix",
]


@pytest.mark.parametrize(("url", "returned"), WITH_USER_INFO, ids=FORMS)
def test_the_origin_is_read_without_the_user_info_of_its_url(
    tmp_path: Path, url: str, returned: str
) -> None:
    """Fails when the origin read holds the user info of a URL with a scheme (its
    authority up to the last `@`, after any remote-helper prefixes too), when anything
    else of the URL differs from what git prints, or when the server would reduce the
    value returned to another owner/name, which `code.repos` matches, or derive another
    repository id from it."""
    assert _checkout.origin_repo(str(_origin(tmp_path, url))) == returned
    assert repo_slug(returned) == repo_slug(url) == "acme/api"
    assert reference_tag(returned) == reference_tag(url) == TAG


def test_an_origin_with_a_path_of_one_part_is_named_by_its_host_and_name(tmp_path: Path) -> None:
    """Fails when the origin read of a URL whose path has one part holds its login, or
    when the server reduces the value returned, or the URL as git prints it, to anything
    but the host and the name."""
    url = "ssh://git@git.example/api.git"
    returned = _checkout.origin_repo(str(_origin(tmp_path, url)))
    assert returned == "ssh://git.example/api.git"
    assert repo_slug(returned) == repo_slug(url) == "git.example/api"


def test_an_origin_with_no_scheme_or_no_user_info_is_read_as_git_prints_it(tmp_path: Path) -> None:
    """Fails when a URL with no user info changes, when the cut reaches an `@` after the
    authority (in the path or the query of a URL with a scheme), when the SSH login name
    of `user@host:path`, an `@` in a local path or a helper address that is no URL is cut,
    or when a checkout without an origin reads one."""
    work = _origin(tmp_path, NAMED)
    for url in (
        NAMED,
        "file:///srv/git/team@corp/api.git",
        "https://git.example/acme/api@v2.git?x=a@b",
        "git@git.example:acme/api.git",
        "/srv/git/team@corp/api.git",
        "ext::ssh git@git.example %S /acme/api.git",
        "helper::address@thing",
    ):
        git(work, "remote", "set-url", "origin", url)
        assert _checkout.origin_repo(str(work)) == url
    git(work, "remote", "remove", "origin")
    assert _checkout.origin_repo(str(work)) == ""


def _repo(tmp_path: Path) -> Path:
    """A checkout with one commit, which its origin's default branch holds."""
    work = tmp_path / "work"
    git(tmp_path, "init", "-b", "main", str(work))
    (work / "src").mkdir()
    (work / "src" / "a.py").write_text("one\ntwo\n")
    git(work, "add", ".")
    git(work, "commit", "-m", "first")
    git(work, "remote", "add", "origin", "https://user:tok@example.com/Acme/Api.git")
    # the remote branch and origin/HEAD, as a clone sets them
    git(work, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(work, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")
    return work


def test_find_reads_the_checkout_and_names_no_credential(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work / "src"))
    assert found is not None
    assert found.remote == "example.com/acme/api" and found.branch == "main"
    assert found.head_sha == git(work, "rev-parse", "HEAD").strip()
    assert Path(found.root).resolve() == work.resolve()
    assert _checkout.find(str(tmp_path)) is None


def test_the_remote_find_reads_holds_no_user_info(tmp_path: Path) -> None:
    """Fails when the remote of an origin whose user name holds an `@` is not the
    repository's host/owner/name, or when the remote of an origin behind a remote-helper
    prefix holds a part of its user info."""
    work = _repo(tmp_path)
    for url, _ in (WITH_USER_INFO[0], WITH_USER_INFO[2]):
        git(work, "remote", "set-url", "origin", url)
        found = _checkout.find(str(work))
        assert found is not None and found.remote == "git.example/acme/api"
    git(work, "remote", "set-url", "origin", HELPER)
    found = _checkout.find(str(work))
    assert found is not None and "made-up" not in found.remote


@pytest.mark.parametrize(
    "origin",
    [
        "ci:made/up/more@git.example/acme/api",
        "/srv/git/acme/api.git",
        "ssh://ci:made-up%40git.example/acme/api.git",
        "ci%40git.example:acme/api.git",
        "https://git.example/acme/api%3Fmade-up",
    ],
)
def test_a_checkout_whose_origin_names_no_host_owner_name_has_no_remote(
    tmp_path: Path, origin: str
) -> None:
    """Fails when `find` reads a remote from an origin whose reduction holds an `@` in a
    part, written or percent-encoded, or a percent-encoded `?`, or from one that is a
    path on the machine: the checkout is read as one with no origin that names a
    repository."""
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", origin)
    found = _checkout.find(str(work))
    assert found is not None and found.remote == ""


def test_digits_after_the_colon_of_login_at_host_are_the_owner(tmp_path: Path) -> None:
    """Fails when the SDK reads the digits after the `:` of `login@host:path` as a port:
    the owner/name, the reference `--repo` sends and the remote of a checkout whose
    origin is written so are those of the repository's URL, where a port is dropped."""
    origin = "git@git.example:1234/api.git"
    urls = ("https://git.example/1234/api.git", "ssh://git@git.example:2222/1234/api.git")
    for ref in (origin, *urls):
        assert _checkout.owner_name(ref) == "1234/api", ref
        assert _checkout.repo_reference(ref) == "git.example/1234/api", ref
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", origin)
    found = _checkout.find(str(work))
    assert found is not None and found.remote == "git.example/1234/api"


def test_a_checkout_of_a_nested_repository_is_named_by_every_part_of_its_path(
    tmp_path: Path,
) -> None:
    """Fails when the remote of a checkout whose origin's path has more than two parts
    leaves a part out or holds a part of the user info; when a `--repo` given as its
    `owner/name`, the last two parts of that path, reads as another repository, or one
    given as the first two parts reads as the checkout; or when the origin's URL does
    not read as the checkout, or a URL of another repository does."""
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", "https://ci:made-up@git.example/acme/1234/api.git")
    found = _checkout.find(str(work))
    assert found is not None and found.remote == "git.example/acme/1234/api"
    repos = (
        "1234/api",
        "acme/1234",
        "https://git.example/acme/1234/api.git",
        "https://git.example/acme/5678/api.git",
    )
    reads = [_checkout.reads_checkout(found, repo, None) for repo in repos]
    assert reads == [True, False, True, False]


@pytest.mark.parametrize(
    ("origin", "reads"),
    [
        (
            "https://ci:made-up@git.example/acme/1234/api.git",
            {
                # The origin's URL, its host and path, its owner/name.
                "https://ci:made-up@git.example/acme/1234/api.git": True,
                "git.example/acme/1234/api": True,
                "1234/api": True,
                # The same origin in the scp-like form, and with a port, another letter
                # case and a trailing slash.
                "git@git.example:acme/1234/api.git": True,
                "https://GIT.example:8443/Acme/1234/API.git/": True,
                # A repository beside it under the same first two parts of the path.
                "https://git.example/acme/1234/team.git": False,
                "git.example/acme/1234/team": False,
                "git@git.example:acme/1234/team.git": False,
                # Parts after the origin's, and the origin's first three parts alone.
                "https://git.example/acme/1234/api/tree/main": False,
                "https://git.example/acme/1234": False,
                # The first two parts of the origin's path, given as an owner/name.
                "acme/1234": False,
            },
        ),
        (
            "https://git.example/acme/api.git",
            {
                "https://git.example/acme/api.git": True,
                "acme/api": True,
                "https://git.example/acme/api/tree/main": False,
                "https://git.example/acme/api/team.git": False,
            },
        ),
        (
            "https://git.example/corp/api.git",
            {
                "corp/api": True,
                # Values `--repo` refuses whose reduction is the origin's owner and name:
                # a login at a host with a path of one part, a URL whose path has one
                # part, two parts with an `@` in the first, a login that holds an `@`,
                # and a URL behind a remote-helper prefix.
                "git@corp:api.git": False,
                "https://corp/api": False,
                "acme@corp/api": False,
                "ci@git@corp:api.git": False,
                "helper::https://corp/api": False,
            },
        ),
    ],
    ids=["a path of three parts", "a path of two parts", "a value that names no repository"],
)
def test_a_repo_that_names_a_host_reads_the_checkout_by_every_part_of_its_path(
    tmp_path: Path, origin: str, reads: dict[str, bool]
) -> None:
    """Fails when a `--repo` that names a host reads as the checkout though a command
    sends another text for it than for the checkout: a repository beside the origin's
    under the same first two parts of the path, a value with parts after the origin's,
    or the first three parts of an origin whose path has more; when a value `--repo`
    refuses (`unnamed`) reads as the checkout because its two parts are the origin's
    owner and name; or when the origin's URL, its host and path or its `owner/name`
    does not read as the checkout."""
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", origin)
    found = _checkout.find(str(work))
    assert found is not None
    assert {repo: _checkout.reads_checkout(found, repo, None) for repo in reads} == reads


@pytest.mark.parametrize(
    "origin",
    [
        # The reduction keeps a `:` or a `.git` in a part.
        "git@git.example:acme/api:1234",
        "git@git.example:acme:1234/api",
        "https://git.example/acme/api.git.git",
        # A path of two parts, a digit owner, a path of three parts.
        "https://git.example/acme/api.git",
        "git@git.example:1234/api.git",
        "https://git.example/acme/1234/api.git",
    ],
)
def test_a_repo_of_the_origins_url_reads_the_checkout(tmp_path: Path, origin: str) -> None:
    """Fails when a checkout is named by another text than a `--repo` of its origin's
    URL sends, or when that `--repo` does not read the checkout: the remote of a
    checkout is one reduction of its origin, compared by every part as it stands."""
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", origin)
    found = _checkout.find(str(work))
    assert found is not None and found.remote == _checkout.repo_reference(origin)
    assert _checkout.reads_checkout(found, origin, None)


@pytest.mark.parametrize(
    ("origin", "tag", "reads"),
    [
        (
            "git@git.example:acme/api:1234",
            "repo:dbc5c6f4f7",
            {
                "git.example/acme/api:1234": True,
                "acme/api:1234": True,
                # The name split at its `:`, and the name without what follows it.
                "api/1234": False,
                "acme/api": False,
            },
        ),
        (
            "git@git.example:acme:1234/api",
            "repo:fa7cd4d6e6",
            {
                "git.example/acme:1234/api": True,
                # No host stands before the `:` of an owner written alone, so the value
                # reads as a host and a port: the `owner/name` of another repository.
                "acme:1234/api": False,
                "acme/api": False,
            },
        ),
    ],
    ids=["a colon in the name", "a colon in the owner"],
)
def test_a_colon_after_the_host_stays_in_the_name_a_checkout_is_read_by(
    tmp_path: Path, origin: str, tag: str, reads: dict[str, bool]
) -> None:
    """Fails when a `:` in the owner or the name of a checkout's origin splits a part of
    the text the checkout is named by: the server then derives another id from that
    text than from the origin, a `--repo` of the origin's host and path does not read
    as the checkout, and one that names the parts around the `:` does. An `owner/name`
    whose owner holds a `:` is the one name that does not read as the checkout: written
    alone it is a host and a path, or a host and a port."""
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", origin)
    found = _checkout.find(str(work))
    assert found is not None and found.remote == next(iter(reads))
    assert reference_tag(found.remote) == reference_tag(origin) == tag
    assert {repo: _checkout.reads_checkout(found, repo, None) for repo in reads} == reads


@pytest.mark.parametrize(("origin", "sent"), SENT)
def test_a_checkout_is_sent_as_its_origin_is_by_the_rule_of_a_typed_repo(
    tmp_path: Path, origin: str, sent: str | None
) -> None:
    """Fails when a command that reads the checkout sends, for an origin written
    `host:path` whose path holds a `:`, the host and path the checkout is compared by
    (`Checkout.remote`), which the two builds that serve during an upgrade read as two
    repositories: the origin goes as read, and one that holds an `@` is sent nowhere,
    with a line that offers the two names that are read as outside the checkout."""
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", origin)
    found = _checkout.find(str(work))
    assert found is not None and found.origin == origin
    if sent is None:
        with pytest.raises(ValueError) as refused:
            _checkout.checkout_sent(found)
        assert str(refused.value) == (
            "this checkout's origin names no repository: pass --repo with repo:<id> or a "
            "code namespace"
        )
        return
    assert _checkout.checkout_sent(found) == sent
    assert reads_alike(origin, sent)


def test_a_checkout_is_sent_without_its_origins_user_info_and_as_nothing_without_a_remote(
    tmp_path: Path,
) -> None:
    """Fails when what a command sends for a checkout holds a part of its origin's user
    info, or when a checkout whose origin names no host, owner and name sends a part of
    that origin."""
    work = _repo(tmp_path)
    git(work, "remote", "set-url", "origin", WITH_USER_INFO[0][0])
    found = _checkout.find(str(work))
    assert found is not None and _checkout.checkout_sent(found) == "git.example/acme/api"
    git(work, "remote", "set-url", "origin", "/srv/git/acme/api.git")
    found = _checkout.find(str(work))
    assert found is not None and _checkout.checkout_sent(found) == ""


def test_the_push_remote_is_the_one_git_pushes_the_branch_to(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the remote a branch is pushed to is not the one git resolves for a push
    (the `branch.<name>.remote` that `git push -u` sets, a `pushRemote` over it, either a
    URL in place of a remote's name) at its push URL and without its user info, or when a
    branch with no remote reads one."""
    # a host's `remote.pushDefault` would name the remote of a branch that sets none
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", os.devnull)
    work = _repo(tmp_path)
    root = str(work)
    assert _checkout.push_remote(root, "main") == ""  # never pushed with -u
    git(work, "config", "branch.main.remote", ".")  # tracks a local branch
    assert _checkout.push_remote(root, "main") == ""
    git(work, "remote", "add", "me", "https://ci:made-up@github.com/Me/api.git")
    git(work, "config", "branch.main.remote", "me")
    assert _checkout.push_remote(root, "main") == "github.com/me/api"
    git(work, "config", "branch.main.pushRemote", "origin")
    assert _checkout.push_remote(root, "main") == "example.com/acme/api"
    git(work, "config", "--unset", "branch.main.pushRemote")
    git(work, "config", "branch.main.remote", "https://ci:made-up@github.com/Them/api.git")
    assert _checkout.push_remote(root, "main") == "github.com/them/api"
    git(work, "config", "branch.main.remote", "me")
    git(work, "remote", "set-url", "--push", "me", "git@github.com:you/api.git")
    assert _checkout.push_remote(root, "main") == "github.com/you/api"


def test_a_path_is_read_from_the_directory_given(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work))
    assert found is not None
    assert _checkout.relative_path(found, "a.py", cwd=str(work / "src")) == "src/a.py"
    assert _checkout.relative_path(found, str(work / "src" / "gone.py")) == "src/gone.py"
    with pytest.raises(ValueError):
        _checkout.relative_path(found, "../elsewhere.py", cwd=str(work))


def test_the_pushed_commit_is_head_once_pushed_and_the_fork_point_before(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work))
    assert found is not None
    pushed = git(work, "rev-parse", "HEAD").strip()
    assert _checkout.pushed_commit(found) == pushed
    (work / "src" / "a.py").write_text("one\ntwo\nthree\n")
    git(work, "commit", "-am", "local")
    assert _checkout.pushed_commit(found) == pushed


def test_with_no_default_branch_known_the_pushed_commit_is_where_the_upstream_meets_head(
    tmp_path: Path,
) -> None:
    """`git remote add` then `git push -u` leaves no `origin/HEAD`: the branch's upstream
    names the pushed commit."""
    work = _repo(tmp_path)
    git(work, "symbolic-ref", "--delete", "refs/remotes/origin/HEAD")
    git(work, "update-ref", "refs/remotes/origin/feature", "HEAD")
    git(work, "branch", "--set-upstream-to", "origin/feature")
    found = _checkout.find(str(work))
    assert found is not None
    pushed = git(work, "rev-parse", "HEAD").strip()
    (work / "src" / "a.py").write_text("one\ntwo\nthree\n")
    git(work, "commit", "-am", "local")
    assert _checkout.pushed_commit(found) == pushed
    git(work, "branch", "--unset-upstream")
    assert _checkout.pushed_commit(found) == ""


def test_differs_counts_edits_and_local_commits(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work))
    assert found is not None
    pushed = git(work, "rev-parse", "HEAD").strip()
    assert not _checkout.differs(found, "src/a.py", pushed)
    (work / "src" / "a.py").write_text("one\nTWO\n")
    assert _checkout.differs(found, "src/a.py", pushed)
    git(work, "commit", "-am", "local")
    assert _checkout.differs(found, "src/a.py", pushed)
    assert not _checkout.differs(found, "src/a.py", "--output=x")
