from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

import pytest

from server.code.app import repo_scope
from server.code.app.index import repo_registry
from server.code.app.repos import repo_slug
from server.code.domain.index.remote import (
    PUBLIC_HOST,
    REFERENCE_CHARS_MAX,
    CredentialInUrl,
    entry_tag,
    host_owner_name,
    identity_parts,
    is_path_repo,
    parse_remote,
    path_repo_name,
    reference_tag,
    remote_parts,
    repo_key,
    repo_tag,
    require_local_file_url,
    server_path,
    written_as_path,
    written_ref,
)
from tests.unit import code_registry_fake
from tests.unit.code_registry_fake import entry

SERVER = Path(__file__).resolve().parents[2] / "server"
REMOTE = "server.code.domain.index.remote"
# The folders of a source tree whose modules can load the server's functions: the
# server, and the benchmark harnesses, which import it and hold no registry entry.
FOLDERS = ("server", "bench")
# What names a registry entry: `entry_tag` and `entry_host_owner_name` take the remote
# and the name of one, and `repo_tag` and `host_owner_name`, which those two call, reduce
# and hash one text.
TAKES_AN_ENTRY = {"entry_tag", "entry_host_owner_name"}
OF_AN_ENTRY = TAKES_AN_ENTRY | {"repo_tag", "host_owner_name"}
# The functions that take an entry's remote and name as their `git_remote` and `repo`
# parameters and pass them.
PASSES_ITS_PARAMETERS = {
    ("server/code/domain/index/repo_documents.py", "repo_id"),
    ("server/code/domain/draft_doc.py", "repo_ref"),
}


@pytest.mark.parametrize(
    ("value", "repo", "url", "provider"),
    [
        ("acme/widget", "acme/widget", "https://github.com/acme/widget.git", "github"),
        (
            "https://github.com/acme/widget.git",
            "acme/widget",
            "https://github.com/acme/widget.git",
            "github",
        ),
        (
            "https://gitlab.com/acme/platform/widget",
            "gitlab.com/acme/platform/widget",
            "https://gitlab.com/acme/platform/widget.git",
            "gitlab",
        ),
        (
            "git@bitbucket.org:acme/widget.git",
            "bitbucket.org/acme/widget",
            "git@bitbucket.org:acme/widget.git",
            "bitbucket",
        ),
        (
            "ssh://git@git.example.com:2222/team/widget",
            "git.example.com/team/widget",
            "ssh://git@git.example.com:2222/team/widget.git",
            "git",
        ),
    ],
)
def test_parse_remote(value: str, repo: str, url: str, provider: str) -> None:
    got = parse_remote(value)
    assert (got.repo, got.url, got.provider) == (repo, url, provider)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "./repo",
        "/srv/repo",
        "file:///srv/repo",
        "https://token@example.com/a/b",
        "https://x/a/../b",
        "acme/.git",
        "acme/.GIT",
        "https://github.com/acme/.GIT",
        "https://github.com/acme/./widget",
        "https://github.com/acme/%2e/widget",
        "https://github.com/acme/x/%2E%2E/widget",
        "https://github.com/acme//widget",
        "https://\uff47ithub.com/acme/widget",
        "git@\uff47ithub.com:acme/widget.git",
        "https://github%2ecom/acme/widget",
    ],
)
def test_parse_remote_refuses_unsafe_or_local_values(value: str) -> None:
    with pytest.raises(ValueError):
        parse_remote(value)


# What `parse_remote` refuses for the credential in a URL's user info: a user name under
# https, a password under https or ssh.
_CREDENTIAL_URLS = [
    "https://x-access-token:ghp_secret@github.com/acme/widget.git",
    "https://ghp_secret@github.com/acme/widget.git",
    "https://user:@git.example.com/team/widget",
    "https://:ghp_secret@git.example.com/team/widget",
    "ssh://git:secret@git.example.com/team/widget",
    "ssh://:secret@git.example.com/team/widget",
]
# What it refuses for another reason, user info or not: the scheme (git reads `git+ssh`
# and `ssh+git` as ssh, where the user name is a login), a query, a URL that cannot be
# split, a path.
_REFUSED_OTHERWISE = [
    "http://ghp_secret@git.example.com/team/widget",
    "git+ssh://git@git.example.com/team/widget.git",
    "ssh+git://git@git.example.com/team/widget.git",
    "git+ssh://git:secret@git.example.com/team/widget.git",
    "https://github.com/acme/widget.git?access_token=ghp_secret",
    "https://user:secret@[x/acme/widget",
    "/srv/mirrors/widget.git",
    "mirrors/user:secret@widget",
    "",
]
# `file` URLs with an `@` in the authority, which can stand after a credential.
_FILE_URLS_WITH_USER_INFO = [
    "file://user@host/srv/mirrors/widget.git",
    "file://user:secret@host/srv/mirrors/widget.git",
    "file://user:secret@[x/srv/mirrors/widget.git",
    "file://@/srv/mirrors/widget.git",
]
# `file` URLs with any other authority.
_FILE_URLS_WITH_A_HOST = [
    "file://host/srv/mirrors/widget.git",
    "file://localhost/srv/mirrors/widget.git",
    "file://user%3Asecret%40host/srv/mirrors/widget.git",
    "file://LOCALHOST/srv/mirrors/widget.git",
    "file://localhost:8080/srv/mirrors/widget.git",
    "file://%6Cocalhost/srv/mirrors/widget.git",
    "file://[::1]/srv/mirrors/widget.git",
    "file://.",
    "file://%2Fsrv/mirrors/widget.git",  # an escaped `/`, which git decodes into the path
]
# `file` URLs with no authority, which the registry holds.
_FILE_URLS_HELD = [
    "file:///srv/mirrors/widget.git",
    "file:///srv/user@host/widget.git",  # an `@` in the path
    "file:///srv/mirrors/widget.git?token=1#top",  # a `?` and a `#` in the path
]


@pytest.mark.parametrize("value", _CREDENTIAL_URLS)
def test_parse_remote_refuses_a_credential_as_one(value: str) -> None:
    with pytest.raises(CredentialInUrl, match="must not contain credentials"):
        parse_remote(value)


@pytest.mark.parametrize(
    "value",
    [*_REFUSED_OTHERWISE, *_FILE_URLS_WITH_USER_INFO, *_FILE_URLS_WITH_A_HOST, *_FILE_URLS_HELD],
)
def test_parse_remote_refuses_no_other_value_as_a_credential(value: str) -> None:
    """One rule says what a credential is, so a caller that words it for its own reader
    does so for the same values: a scheme, a query or a path is refused as itself."""
    with pytest.raises(ValueError) as refused:
        parse_remote(value)
    assert refused.type is ValueError


@pytest.mark.parametrize("remote", _FILE_URLS_WITH_USER_INFO)
def test_a_file_url_with_user_info_is_refused_as_a_credential(remote: str) -> None:
    with pytest.raises(CredentialInUrl):
        require_local_file_url(remote)


@pytest.mark.parametrize("remote", _FILE_URLS_WITH_A_HOST)
def test_a_file_url_with_any_other_authority_is_refused_as_no_credential(remote: str) -> None:
    with pytest.raises(ValueError) as refused:
        require_local_file_url(remote)
    assert refused.type is ValueError


@pytest.mark.parametrize("remote", _FILE_URLS_HELD)
def test_a_file_url_with_no_authority_is_one_the_registry_holds(remote: str) -> None:
    assert require_local_file_url(remote) is None


def test_an_absolute_scp_path_is_kept_as_given() -> None:
    got = parse_remote("git@git.example.com:/srv/team/widget.git")
    assert got.url == "git@git.example.com:/srv/team/widget.git"
    assert got.repo == "git.example.com/srv/team/widget"


def test_a_www_github_remote_parses_as_before() -> None:
    """Rows stored with this spelling keep their provider, slug and mirror."""
    from tests.unit.code_fixtures import repo_config

    got = parse_remote("https://www.github.com/acme/widget")
    assert (got.repo, got.url, got.provider) == (
        "www.github.com/acme/widget",
        "https://www.github.com/acme/widget.git",
        "git",
    )
    cfg = repo_config(repo=got.repo, git_remote=got.url)
    assert cfg.provider == "git"  # no GitHub API call with a www slug


@pytest.mark.parametrize(
    "remote",
    [
        "https://github.com/acme/widget.git",
        "https://github.com/Acme/Widget",
        "https://www.github.com/acme/widget/",
        "https://github.com./acme/widget.GIT",
        "https://github.com:443/acme/widget",
        "ssh://git@ssh.github.com:443/acme/widget.git",
        "ssh://git@github.com:22/acme/widget",
        "git@github.com:acme/widget.git",
        "git@www.github.com:/acme/widget",
        "https://github.com/acme/wid%67et",
        "https://github.com/acme/./widget",
        "https://github.com/acme/%2e/widget",
        "https://github.com/acme/other/%2e%2e/widget",
        "https://github.com/acme//widget",
        "https://\uff47ithub.com/acme/widget",  # fullwidth g
        "https://\uff47ithub.com./acme/widget",  # and a trailing dot
    ],
)
def test_every_spelling_of_a_github_remote_has_one_key(remote: str) -> None:
    assert repo_key("", remote) == repo_key("acme/widget", "") == "github.com/acme/widget"


def test_keys_tell_repositories_and_hosts_apart() -> None:
    assert repo_key("acme/widget", "") != repo_key("other/widget", "")
    assert repo_key("group/tool", "https://gitlab.com/group/tool.git") == "gitlab.com/group/tool"
    assert repo_key("group/tool", "") != repo_key("", "https://gitlab.com/group/tool")
    # every host's path is compared without case
    assert repo_key("", "https://git.example.com/Team/Widget") == "git.example.com/team/widget"
    # a non-default port tells two servers on one host apart; 80, 443 and 22 do not
    assert repo_key("", "https://git.example.com:8443/t/w") == "git.example.com:8443/t/w"
    assert repo_key("", "http://git.example.com:80/t/w") == "git.example.com/t/w"
    # a local path or file:// mirror leaves the entry's repo to decide
    assert repo_key("acme/widget", "/srv/mirrors/widget.git") == "github.com/acme/widget"
    assert repo_key("acme/widget", "file:///srv/mirrors/widget.git") == "github.com/acme/widget"
    mirrored = repo_key("git.example.com/tool", "/srv/mirrors/tool.git")
    assert mirrored == repo_key("", "https://git.example.com/tool.git") == "git.example.com/tool"
    # a host taken from the entry's repo folds as a remote's host does
    assert repo_key("www.github.com/acme/widget", "/srv/m.git") == "github.com/acme/widget"
    assert repo_key("GitLab.example.com./g/t", "/srv/m.git") == "gitlab.example.com/g/t"
    assert repo_key("github.com:443/acme/widget", "/srv/m.git") == "github.com/acme/widget"
    assert repo_key("git.example.com:8443/t", "/srv/m.git") == "git.example.com:8443/t"
    # a port is ASCII decimal digits, as a URL's is: superscript two is a digit and none
    assert repo_key("git.example.com:²/t", "/srv/m.git") == "git.example.com/t"
    # the other hosts' ssh-over-443 names and any port
    assert repo_key("", "ssh://git@altssh.gitlab.com:443/g/t.git") == "gitlab.com/g/t"
    assert repo_key("", "ssh://git@altssh.bitbucket.org:443/a/w") == "bitbucket.org/a/w"
    assert repo_key("", "https://www.gitlab.com/g/t") == "gitlab.com/g/t"
    assert repo_key("", "https://www.bitbucket.org/a/w.git") == "bitbucket.org/a/w"
    assert repo_key("", "https://bitbucket.org:8443/a/w") == "bitbucket.org/a/w"


@pytest.mark.parametrize(
    "remote",
    [
        "git@git.example:1234/api.git",
        "git@git.example:1234/team/api.git",
        "git@git.example:acme/api.git",
        "git@git.example:/srv/git/api.git",
    ],
)
def test_the_reduction_and_the_registry_key_read_login_at_host_alike(remote: str) -> None:
    """Fails when the parts the reduction gives a `login@host:path` remote are not the
    registry key of it: what follows the `:` is the path, an owner of digits alone
    included, and the form has no port."""
    assert "/".join(remote_parts(remote)) == repo_key("", remote)


def test_each_owner_of_a_login_at_host_remote_has_its_own_tag() -> None:
    """Fails when `login@host:path` remotes whose paths differ in their first part
    alone, a first part of digits included, do not each name their own host/owner/name
    and their own tag."""
    remotes = (
        "git@git.example:1234/team/api.git",
        "git@git.example:5678/team/api.git",
        "git@git.example:team/api.git",
    )
    assert [host_owner_name(remote) for remote in remotes] == [
        "git.example/1234/team",
        "git.example/5678/team",
        "git.example/team/api",
    ]
    assert len({repo_tag(remote) for remote in remotes}) == 3


def test_an_entry_of_a_login_at_host_remote_has_the_tag_of_its_url() -> None:
    """Fails when the tag of the entry a `login@host:path` remote with an owner of
    digits alone parses to, read from its remote or from its `repo`, is not the tag of
    the repository's URL."""
    spec = parse_remote("git@git.example:1234/api.git")
    assert (spec.repo, spec.url) == ("git.example/1234/api", "git@git.example:1234/api.git")
    assert repo_tag(spec.url or spec.repo) == repo_tag(spec.repo) == "repo:3fa11b5fb7"
    assert repo_tag("https://git.example/1234/api.git") == "repo:3fa11b5fb7"


@pytest.mark.parametrize(
    "remote",
    [
        "ci@corp@git.example:acme/api.git",
        "ci@corp@git.example:1234/api.git",
        "ci@corp@[2001:db8::1]:acme/api.git",
        "helper::ci@corp@git.example:acme/api.git",
        "https:///made-up@git.example/acme/api",
    ],
)
def test_an_entry_whose_host_part_follows_an_at_sign_has_the_tag_of_its_reference(
    remote: str,
) -> None:
    """Fails when the host part of an entry's remote is not read after its last `@`, a
    login that holds an `@` included, or when the entry's host/owner/name or its tag is
    another than the one a reference to the same remote names."""
    assert "@" not in remote_parts(remote)[0]
    named = host_owner_name(remote)
    assert named and named == "/".join(identity_parts(remote)[:3])
    assert repo_tag(remote) == reference_tag(remote) != ""


@pytest.mark.parametrize("remote", ["/team@corp/acme/api.git", "file:///team@corp/acme/api.git"])
def test_the_reduction_of_a_path_is_read_after_the_at_sign_of_its_first_folder(
    remote: str,
) -> None:
    """Fails when the first part of the reduction of a path on the machine, plain or as a
    `file` URL, is not read after its last `@`, as the first part of every reduction is."""
    assert host_owner_name(remote) == "corp/acme/api"


def test_a_path_of_two_parts_keeps_the_at_sign_of_its_owner() -> None:
    """Fails when the reduction of a path on the machine of two parts, plain or as a
    `file` URL, reads its first part after an `@`: the key of `code.repos` reads a
    path's owner and name from those parts, so the owner would lose what stands before
    its `@` and the key would name another repository. A path of three parts is read as
    every reduction."""
    assert remote_parts("/acme@corp/api.git") == ["acme@corp", "api"]
    assert remote_parts("file:///acme@corp/api.git") == ["acme@corp", "api"]
    assert remote_parts("/acme@corp/team/api.git") == ["corp", "team", "api"]


def _tags(monkeypatch: pytest.MonkeyPatch, *entries: Any) -> list[str]:
    """The `repo:<id>` tag the registry's readers give each of `entries`, the only ones
    the registry holds, asked by its code namespace."""
    code_registry_fake.configure(monkeypatch, *entries)
    return [repo_scope.namespace_repo_tag(e.org, e.namespace) for e in entries]


# A path on the machine as an entry's remote: plain, as a `file` URL, relative, after a
# remote-helper prefix, with a drive letter, and after a login.
PATHS = [
    "/srv/git/acme/api.git",
    "file:///srv/git/acme/api.git",
    "FILE:///srv/git/acme/api.git",
    "../acme/api.git",
    "helper::/srv/git/acme/api.git",
    "helper::file:///srv/git/acme/api.git",
    "C:\\git\\acme\\api.git",
    "git@/srv/git/acme/api.git",
]


@pytest.mark.parametrize("remote", PATHS)
def test_an_entry_over_a_path_on_the_machine_has_the_id_of_its_name(
    monkeypatch: pytest.MonkeyPatch, remote: str
) -> None:
    """Fails when an entry whose remote is a path on the machine does not take its id
    from its name, read as the registry key reads a name: for `host/owner/name` the id a
    checkout of that repository names, for `owner/name` the id of the entry `parse_remote`
    gives that name, on the public host, and none for a name of one part, for a host and
    one part, or for a name that is itself written as a path on the machine, plain or as
    a `file` URL: the folders of a path name no repository in a name either. A reference
    written as the path names no repository."""
    added = parse_remote("acme/api")
    tags = _tags(
        monkeypatch,
        entry("code-named", "git.example/acme/api", remote),
        entry("code-public", "acme/api", remote),
        entry("code-added", added.repo, added.url),
        entry("code-bare", "api", remote),
        entry("code-host", "git.example/api", remote),
        entry("code-path", "/srv/git/acme/api.git", remote),
        entry("code-file", "file:///srv/git/acme/api.git", remote),
    )
    assert tags[0] == reference_tag("https://git.example/acme/api.git") == "repo:f838eeb29e"
    assert tags[1] == tags[2] == repo_tag(f"{PUBLIC_HOST}/acme/api") != ""
    assert tags[3:] == ["", "", "", ""]
    assert identity_parts(remote) == [] and reference_tag(remote) == ""


def test_entries_over_paths_under_the_same_folders_resolve_each_to_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when two entries whose remotes are paths under the same folders do not have
    two ids, or when the name, the code namespace, the id or the remote of one, which
    is matched by its last two parts, resolves to the other; or when the id of the
    folders names an entry."""
    api = entry("code-api", "acme/api", "/srv/git/acme/api.git")
    team = entry("code-team", "acme/team", "/srv/git/acme/team.git")
    assert repo_slug(api.git_remote) == "acme/api"
    tags = _tags(monkeypatch, api, team)
    assert all(tags) and tags[0] != tags[1]
    assert set(repo_scope.repo_names("acme")) == set(tags)
    for cfg, tag in zip((api, team), tags, strict=True):
        for ref in (cfg.repo, cfg.namespace, cfg.git_remote, tag):
            found = repo_scope.resolve_repository("acme", ref)
            assert found is not None, ref
            assert (found.name, found.code_namespace) == (cfg.repo, cfg.namespace), ref
    assert repo_scope.resolve_repository("acme", repo_tag(api.git_remote)) is None


def test_entries_over_paths_whose_first_folders_hold_an_at_sign_have_the_ids_of_their_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an entry over a path whose first folder holds an `@` does not have the
    id of its name: two such entries under two names have two ids, whatever stands
    before and after the `@`."""
    tags = _tags(
        monkeypatch,
        entry("code-api", "acme/api", "/ci@corp/acme/api.git"),
        entry("code-team", "acme/team", "/git@corp/acme/api.git"),
    )
    assert tags == [repo_tag(f"{PUBLIC_HOST}/acme/api"), repo_tag(f"{PUBLIC_HOST}/acme/team")]
    assert all(tags) and tags[0] != tags[1]


@pytest.mark.parametrize(
    ("repo", "remote"),
    [
        ("acme/api", "https://git.example/acme/api.git"),
        ("acme/api", "ssh://git@git.example:2222/acme/api.git"),
        ("acme/api", "git@git.example:acme/api.git"),
        ("acme/api", "helper::https://git.example/acme/api.git"),
        ("corp/team", "https://git.example/acme/api.git"),
    ],
)
def test_an_entry_over_a_url_or_login_at_host_has_the_id_of_its_remote(
    monkeypatch: pytest.MonkeyPatch, repo: str, remote: str
) -> None:
    """Fails when the remote of an entry that is a URL or `login@host:path` does not
    decide its id, whatever the entry is named: the id a checkout of that remote names."""
    assert _tags(monkeypatch, entry("code-api", repo, remote)) == ["repo:f838eeb29e"]


@pytest.mark.parametrize(
    ("repo", "tag"), [("git.example/acme/api", "repo:f838eeb29e"), ("acme/api", ""), ("api", "")]
)
def test_an_empty_remote_is_answered_by_the_reduction_of_the_name(
    monkeypatch: pytest.MonkeyPatch, repo: str, tag: str
) -> None:
    """Fails when the id of an entry is derived from an empty remote by another rule
    than the reduction of the name as written: `host/owner/name` has that id, and a name
    of two parts or of one has none. It pins the answer of the function: the registry's
    loaders give an entry that names no remote the one its `repo` derives."""
    assert _tags(monkeypatch, entry("code-api", repo, "")) == [tag]


def test_a_relative_path_with_no_leading_dot_is_read_by_its_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the remote of an entry that is a relative path written with no leading
    `./` is read as a path on the machine: its text starts as no form of one, so it is
    read as `host/owner/name` and the entry has the id of its first three parts,
    whatever the entry is named. Written with `./`, or absolute, the remote is a path
    and the entry has the id of its name."""
    remote = "srv/git/acme/api.git"
    assert host_owner_name(remote) == "srv/git/acme"
    named = repo_tag(f"{PUBLIC_HOST}/acme/api")
    assert _tags(monkeypatch, entry("code-api", "acme/api", remote)) == [repo_tag("srv/git/acme")]
    assert _tags(monkeypatch, entry("code-api", "acme/api", f"./{remote}")) == [named]
    assert _tags(monkeypatch, entry("code-api", "acme/api", f"/{remote}")) == [named]
    assert named not in ("", repo_tag("srv/git/acme"))


def test_an_entry_over_a_path_named_on_an_alias_of_a_host_has_the_id_of_that_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the host in the name of an entry over a path is not folded as the
    registry key folds it: a name on an alias of a host has the id of that owner and
    name on the host itself, the id an entry named `owner/name` there has."""
    tags = _tags(
        monkeypatch,
        entry("code-alias", f"www.{PUBLIC_HOST}/acme/api", "/srv/git/acme/api.git"),
        entry("code-public", "acme/api", "/srv/git/acme/team.git"),
    )
    assert tags[0] == tags[1] == repo_tag(f"{PUBLIC_HOST}/acme/api") != ""


# A path on the server as `code.repo.add` takes it, and the path Loom then reads: as
# written, with the spaces around it cut; a `file` URL with an empty authority, its
# path percent-decoded. The folders are folded later, when the path is resolved.
_SERVER_PATHS = [
    ("/srv/a", "/srv/a"),
    (" /srv/a/ ", "/srv/a/"),
    ("//srv/a", "//srv/a"),
    ("file:///srv/a", "/srv/a"),
    ("FILE:///srv/a", "/srv/a"),
    ("file:///srv/a%20b", "/srv/a b"),
    ("file:///srv/a@[x]/b", "/srv/a@[x]/b"),
    ("/srv/..a/.b/c..", "/srv/..a/.b/c.."),  # a dot in a name is no dot segment
    ("/srv/a/.git", "/srv/a/.git"),
]
_NOT_A_SERVER_PATH = (
    "a path on the server is written as an absolute path, or as file:/// followed by one"
)
_NOT_A_FILE_URL = (
    "a file URL names a path on the server as file:///<absolute path>: no host (localhost "
    "included), no query, no fragment, and escapes that decode as UTF-8"
)
_NO_CONTROL_CHARACTER = "a path on the server holds no control character"
_NO_DOT_SEGMENT = "a path on the server holds no `.` or `..` segment"
# What is written as a path on the machine and names none on the server.
_WRITTEN_AS_NO_SERVER_PATH = [
    ("file://localhost/srv/a", _NOT_A_FILE_URL),  # every authority, this one included
    ("file://git.example/srv/a", _NOT_A_FILE_URL),
    ("file://%2Fsrv/a", _NOT_A_FILE_URL),  # an authority that decodes to a path
    ("file://[x/a]/b", _NOT_A_FILE_URL),
    ("file://user@/srv/a", _NOT_A_FILE_URL),
    ("file:///srv/a?ref=main", _NOT_A_FILE_URL),
    ("file:///srv/a#main", _NOT_A_FILE_URL),
    ("file:///srv/%ff", _NOT_A_FILE_URL),  # a byte that is not UTF-8
    ("file://", _NOT_A_FILE_URL),
    # A `..` is applied after the links before it are resolved: where such a path ends
    # would say whether a link stands outside the listed directories.
    ("/srv/a/../b", _NO_DOT_SEGMENT),
    ("/srv/a/./b", _NO_DOT_SEGMENT),
    ("/srv/a/..", _NO_DOT_SEGMENT),
    ("/srv/a/.", _NO_DOT_SEGMENT),
    ("/../etc", _NO_DOT_SEGMENT),
    ("file:///srv/a/../b", _NO_DOT_SEGMENT),
    ("file:///srv/a/./b", _NO_DOT_SEGMENT),
    ("file:///srv/a/..", _NO_DOT_SEGMENT),
    ("file:///%2e%2e/etc", _NO_DOT_SEGMENT),
    ("file:///srv/a/%2E/b", _NO_DOT_SEGMENT),
    ("~/src/a", _NOT_A_SERVER_PATH),
    ("./a", _NOT_A_SERVER_PATH),
    ("../a", _NOT_A_SERVER_PATH),
    ("C:/src/a", _NOT_A_SERVER_PATH),
    ("C:\\src\\a", _NOT_A_SERVER_PATH),
    ("ext::/srv/a", _NOT_A_SERVER_PATH),
    ("git@/srv/a", _NOT_A_SERVER_PATH),
    ("\u200b/srv/a", _NOT_A_SERVER_PATH),
]
# What names no path on the server, and the sentence that says so.
_NO_SERVER_PATH = [
    *_WRITTEN_AS_NO_SERVER_PATH,
    ("", _NOT_A_SERVER_PATH),
    ("/srv/a\nb", _NO_CONTROL_CHARACTER),
    ("/srv/a\x7fb", _NO_CONTROL_CHARACTER),
    ("file:///srv/%00", _NO_CONTROL_CHARACTER),
    ("file:///srv/a%0Ab", _NO_CONTROL_CHARACTER),
    ("file:///srv/a%C2%85b", _NO_CONTROL_CHARACTER),
    ("/" + "a" * REFERENCE_CHARS_MAX, f"at most {REFERENCE_CHARS_MAX} characters"),
]


@pytest.mark.parametrize(("value", "path"), _SERVER_PATHS)
def test_a_path_on_the_server_is_an_absolute_path_or_a_file_url_with_no_authority(
    value: str, path: str
) -> None:
    """Fails when a spelling `code.repo.add` takes names another path than the one
    written, or when a `file` URL's path is not percent-decoded once: the path is what
    Loom resolves, stores, mounts and gives git, so it is read here and nowhere else."""
    assert written_as_path(value)
    assert server_path(value) == path


@pytest.mark.parametrize(("value", "why"), _NO_SERVER_PATH)
def test_what_names_no_path_on_the_server_is_refused_with_its_sentence(
    value: str, why: str
) -> None:
    """Fails when a `file` URL with an authority (`localhost` included), a query, a
    fragment or an escape that is not UTF-8, a path with a `.` or `..` segment, written
    or percent-encoded, a relative path, a path with a drive letter or after a
    remote-helper prefix, a path with a control character or a value over the reference
    length names a path on the server, or is refused with another sentence."""
    with pytest.raises(ValueError, match=re.escape(why)):
        server_path(value)


@pytest.mark.parametrize(
    "value", [value for value, _ in (*_SERVER_PATHS, *_WRITTEN_AS_NO_SERVER_PATH)]
)
def test_a_value_written_as_a_path_names_no_remote(value: str) -> None:
    """Fails when a value written as a path on the machine is also one `parse_remote`
    takes: the one user's path and everybody's remote would then be the same text, and
    which rule reads it would depend on who asks."""
    assert written_as_path(value)
    assert not repo_registry.valid_repo(value)


def test_a_relative_name_of_two_parts_is_a_remote_and_no_path() -> None:
    """Fails when `owner/name` is read as a path on the machine: it names a repository
    on the public host, for the one user of a single-user server too."""
    assert not written_as_path("acme/widgets")
    assert repo_registry.valid_repo("acme/widgets")


# A resolved path and the name of the entry added by it.
_PATH_NAMES = [
    ("/work/team/src/a", "local/c2a379371d/a"),
    ("/work/team/src/b", "local/ff2c152f67/b"),
    ("/srv/a", "local/b068a6cef8/a"),
    ("/srv/My Repo.git", "local/410b07617a/my-repo"),
    # No ASCII letter or digit in the last segment: the hash stands in for the slug.
    ("/srv/日本語", "local/add20f0f55/add20f0f55"),
    ("/srv/repo/.git", "local/4b45de8d05/4b45de8d05"),
]


@pytest.mark.parametrize(("resolved", "name"), _PATH_NAMES)
def test_a_path_names_its_entry_by_a_hash_of_the_path_and_a_slug(resolved: str, name: str) -> None:
    """Fails when the name of an entry added by path changes for a path (a registered
    entry is found by it), is not lower case, is one `parse_remote` takes, or gives no
    id or no code namespace: a last segment with no ASCII letter or digit, and a path
    that ends in `/.git`, take the hash as their slug."""
    assert path_repo_name(resolved) == name == name.lower()
    assert is_path_repo(name)
    assert not repo_registry.valid_repo(name)
    assert re.fullmatch(r"repo:[0-9a-f]{10}", entry_tag(resolved, name))
    assert repo_registry.namespace_for(name, "main").startswith("code-")
    assert repo_registry.namespace_for(name, "main") != "code-"


def test_paths_under_the_same_folders_are_two_repositories() -> None:
    """Fails when two paths that share their folders, or their last segment, have one
    name or one id: each path is a repository of its own."""
    names = [path_repo_name(p) for p in ("/work/team/src/a", "/work/team/src/b", "/srv/a")]
    assert len(set(names)) == 3
    ids = [entry_tag(p, n) for p, n in zip(("/x", "/x", "/x"), names, strict=True)]
    assert len(set(ids)) == 3


def test_the_id_of_an_entry_added_by_path_depends_on_its_name_alone() -> None:
    """Fails when the id of an entry added by path changes with the remote it stores:
    the name holds the hash of the path, so the id of a registered entry stays when the
    path is written another way."""
    name = path_repo_name("/work/team/src/a")
    assert entry_tag("/work/team/src/a", name) == entry_tag("/elsewhere", name) == "repo:3182bfdd65"


def test_an_operator_entry_over_a_path_keeps_the_id_of_its_name() -> None:
    """Fails when the id of an entry the operator configured over a path, which is named
    as the operator wrote it, depends on the path: two such entries of one name have one
    id, the id of the name."""
    over_a = entry_tag("/work/team/src/a", "acme/widgets")
    assert over_a == entry_tag("/work/team/src/b", "acme/widgets") == "repo:f60ecdb16e"
    assert not is_path_repo("acme/widgets")


@pytest.mark.parametrize(
    "repo",
    [
        "acme/widgets",
        "local/widgets",
        "local/c2a379371/a",  # nine hex
        "local/C2A379371D/a",
        "local/c2a379371d/A",
        "local/c2a379371d/",
        "local/c2a379371d/a/b",
        "local/c2a379371d/a\n",
        " local/c2a379371d/a",
        "git.example/local/c2a379371d/a",
    ],
)
def test_no_other_name_is_one_of_an_entry_added_by_path(repo: str) -> None:
    """Fails when a name `path_repo_name` does not give is read as the name of an entry
    added by path: the rule that stops a clone or fetch of such an entry would then
    stop an entry the operator configured or one added by its remote."""
    assert not is_path_repo(repo)


_READS_AS_PATH_ENTRY = (
    "repository remote must not read as local/<10 hex>/<name>, the name of a repository "
    "added by path"
)


@pytest.mark.parametrize(
    "remote",
    [
        "https://local/c2a379371d/a",
        "https://local/c2a379371d/a.git",
        "git@local:c2a379371d/a",
        "ssh://git@local/c2a379371d/a.git",
        "https://LOCAL/c2a379371d/A",  # the key folds the letter case
        "https://local/c2a379371d/%61",  # and a percent-escape
        "https://local:8443/c2a379371d/a",  # the name and the id drop the port
        "https://local./c2a379371d/a",  # the key drops the dot after the host
        "https://local/c2a379371d/a/deeper",  # the id is hashed over three parts
        "https://github.com/local/c2a379371d/a",  # a name on the public host has no host
    ],
)
def test_no_remote_reads_as_an_entry_added_by_path(remote: str) -> None:
    """Fails when `parse_remote` takes a remote whose name, key or id is the one of the
    entry added by the path `/work/team/src/a`: that entry and one over the remote
    would share a name, a mirror (named from the key) or an id, and the name would no
    longer tell a repository added by path from one added by its remote."""
    path_name = path_repo_name("/work/team/src/a")
    assert path_name == "local/c2a379371d/a" and is_path_repo(path_name)
    with pytest.raises(ValueError) as refused:
        parse_remote(remote)
    assert str(refused.value) == _READS_AS_PATH_ENTRY
    assert not isinstance(refused.value, CredentialInUrl)
    assert not repo_registry.valid_repo(remote)


@pytest.mark.parametrize(
    "remote",
    [
        "https://local/c2a379371/a",  # nine hex
        "https://local/c2a379371dd/a",  # eleven
        "https://local/c2a379371g/a",  # no hex
        "https://locals/c2a379371d/a",
        "https://local.example/c2a379371d/a",
        "https://git.example/local/c2a379371d/a",
        "https://local/widgets",
    ],
)
def test_a_remote_that_only_looks_like_one_is_taken(remote: str) -> None:
    """Fails when the refusal of a remote that reads as an entry added by path reaches
    a remote that does not: another count of hex digits, another host, a name with a
    host before `local`."""
    spec = parse_remote(remote)
    assert not is_path_repo(spec.repo)
    assert not is_path_repo(repo_key(spec.repo, spec.url))


@pytest.mark.parametrize(
    ("ref", "shown"),
    [
        ("acme/billing", "acme/billing"),
        (" repo:0123456789 ", "repo:0123456789"),
        ("https://user:token@github.com/acme/billing.git", "github.com/acme/billing"),
        ("git@github.com:acme/billing.git", "github.com/acme/billing"),
        ("https://user:token@git.example.com:8443/acme", "git.example.com/acme"),
        ("user:token@git.example.com/acme", "git.example.com/acme"),
        ("https://user:token@git.example.com", "git.example.com"),
        (
            "https://ci@corp.example:made-up@git.example/acme/api.git",
            "git.example/acme/api",
        ),
        ("https://ci:made/up@git.example/acme/api.git", "git.example/acme/api"),
        ("helper::https://ci:made-up@git.example/acme/api", "git.example/acme/api"),
        ("\ufeffhttps://ci:made-up@git.example/acme/api.git", "git.example/acme/api"),
        # a reduction with an `@` in any part names nothing: the text before it can be a
        # part of a user info the reader does not cut
        ("https:///ci:made-up@git.example/acme/api", ""),
        ("ci:made/up@git.example/acme/api", ""),
        ("ci:tok/en/more@git.example/acme/api", ""),
        ("https://proxy.example/https://ci:made-up@git.example/acme/api.git", ""),
        # the host part is read after its last `@`
        ("first.last@corp.example@git.example:acme/api.git", "git.example/acme/api"),
        # a value with a query or a fragment names nothing, with a scheme or without one
        ("https://git.example/acme/api.git?name=value", ""),
        ("https://git.example/acme/api.git#name=value", ""),
        ("acme/api?name=value", ""),
        # a value that holds a percent-encoded `@`, `?` or `#`, hex digits in either
        # case, names nothing, with a scheme or without one, wherever the escape stands
        ("ssh://ci:made-up%40git.example/acme/api.git", ""),
        ("https://ci:made-up%40git.example/acme/api.git", ""),
        ("ci%40git.example:acme/api.git", ""),
        ("https://git.example/acme/api%3Fmade-up", ""),
        ("git.example/acme/api%3fmade-up", ""),
        ("https://git.example/acme/api%23made-up", ""),
        ("git.example/acme/api%40team", ""),
        ("https://git.example/acme/api/team%40made-up", ""),
        ("acme/api%3Fteam", ""),
        ("https://ci%40corp:made-up@git.example/acme/api.git", ""),
        ("https://ci%3Fcorp:made-up@git.example/acme/api.git", ""),
        # an escaped `%` is none of the three
        ("https://git.example/acme/api%2540team", "git.example/acme/api%2540team"),
        # a `file` URL is a path on the machine: its folders name nothing
        ("file:///srv/git/acme/api.git", ""),
    ],
)
def test_a_written_ref_keeps_no_scheme_or_user_info(ref: str, shown: str) -> None:
    """Named in a refusal, a reference keeps no credentials, also when it names no
    owner/name, when its user info holds an `@` or a raw `/`, behind a remote-helper
    prefix, and after a character that renders as nothing; one whose reduction holds an
    `@`, in a part it shows or past them, is not named, nor is one that holds a `?` or
    a `#`, nor one that holds any of the three percent-encoded, nor a `file` URL. An
    `@` in the host part is read as the end of a login, and a remote-helper prefix is
    no part of the name."""
    assert written_ref(ref) == shown


@pytest.mark.parametrize(
    "ref",
    [
        # a path on the machine, as plain text, as a `file` URL, behind a remote-helper
        # prefix and after a login
        "/srv/git/acme/api.git",
        "file:///srv/git/acme/api.git",
        "C:/Users/ci/acme/api",
        "C:\\Users\\ci\\acme\\api",
        "//corp/acme/api",
        "./git/acme/api",
        "../acme/api.git",
        "~/git/acme/api",
        "helper::/srv/git/acme/api.git",
        "ci@/srv/git/acme/api.git",
        "ci@./git/acme/api",
        "\\\\corp\\share\\ci@team/acme/api",
        # a reduction that holds a `\`, typed as plain text, with a scheme and with an `@`
        "git.example/acme/api\\1234",
        "https://git.example/acme/api\\1234",
        "ci@git.example:acme/api\\1234",
    ],
)
def test_a_written_ref_names_no_path_on_the_machine_and_no_reduction_with_a_backslash(
    ref: str,
) -> None:
    """Fails when a refusal names a reference that has no repository identity because
    it is a path on the machine or its reduction holds a `\\`, typed with a scheme, with
    an `@` or as plain text: the refusal then holds a folder of the path."""
    assert identity_parts(ref) == []
    assert written_ref(ref) == ""


@pytest.mark.parametrize("ref", ["acme/api", "code-api", "repo:0123456789", "not a repository"])
def test_a_written_ref_names_plain_text_that_is_no_path_as_typed(ref: str) -> None:
    """Fails when a refusal leaves out a value typed with no scheme and no `@` that is no
    path on the machine and holds no `\\`: a caller reads there which name was refused."""
    assert written_ref(ref) == ref


class _Sources:
    """The modules under the FOLDERS of `root` whose text holds a name a function of
    OF_AN_ENTRY goes by, each parsed once, with the names it binds to one of them by an
    import, each beside the function it stands for."""

    def __init__(self, root: Path) -> None:
        self.root = root
        texts = {
            p: p.read_text(encoding="utf-8")
            for folder in FOLDERS
            for p in sorted((root / folder).rglob("*.py"))
        }
        known = set(OF_AN_ENTRY)
        while True:  # a module can import one of them under another name
            self.paths = {
                self._module(p): p
                for p, text in texts.items()
                if "import *" in text or any(name in text for name in known)
            }
            self.trees = {m: ast.parse(texts[p]) for m, p in self.paths.items()}
            self.bound: dict[str, dict[str, str]] = {REMOTE: {n: n for n in OF_AN_ENTRY}}
            names = set().union(*(self.names(m) for m in self.paths))
            if names <= known:
                break
            known |= names
        self.known = frozenset(known)

    def _module(self, path: Path) -> str:
        parts = path.relative_to(self.root).with_suffix("").parts
        return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)

    def source(self, module: str, node: ast.ImportFrom) -> str:
        """The module a `from ... import` of `module` names, a relative one resolved."""
        if not node.level:
            return node.module or ""
        package = module.split(".")
        if self.paths[module].name != "__init__.py":
            package = package[:-1]
        base = package[: len(package) - node.level + 1]
        return ".".join([*base, *([node.module] if node.module else [])])

    def names(self, module: str) -> dict[str, str]:
        """The names `module` binds to a function of OF_AN_ENTRY, each with that
        function: those in REMOTE, and in another module each one an import statement
        takes, under the name it gives it, from a module that binds it."""
        if module in self.bound or module not in self.trees:
            return self.bound.get(module, {})
        found = self.bound.setdefault(module, {})
        for node in ast.walk(self.trees[module]):
            if not isinstance(node, ast.ImportFrom):
                continue
            there = self.names(self.source(module, node))
            for a in node.names:
                if a.name == "*":
                    found |= there
                elif a.name in there:
                    found[a.asname or a.name] = there[a.name]
        return found

    def modules(self, module: str) -> dict[str, str]:
        """What each name of `module` that can stand for a module stands for: the text of
        a dotted `import`, the name an `import ... as` or a `from ... import` gives, and
        a name assigned in `module` an expression that `resolved` reads through these,
        another such name included."""
        tree, held = self.trees[module], {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                held |= {a.asname or a.name: a.name for a in node.names}
            elif isinstance(node, ast.ImportFrom):
                source = self.source(module, node)
                held |= {a.asname or a.name: f"{source}.{a.name}" for a in node.names}
        assigned = [
            (target.id, node.value)
            for node in ast.walk(tree)
            if isinstance(node, ast.Assign | ast.AnnAssign | ast.NamedExpr) and node.value
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
            if isinstance(target, ast.Name)
        ]
        while True:  # a name assigned a name that was assigned a module
            more = {
                name: named
                for name, value in assigned
                if name not in held and (named := resolved(held, value))
            }
            if not more:
                return held
            held |= more


def resolved(held: dict[str, str], expr: ast.expr) -> str:
    """The dotted name the expression `expr`, a name or a chain of attributes, stands
    for: what its longest leading part in `held` stands for, then the rest of the
    chain; '' for any other expression and for a chain that starts with no such part."""
    parts: list[str] = []
    while isinstance(expr, ast.Attribute):
        parts.insert(0, expr.attr)
        expr = expr.value
    if not isinstance(expr, ast.Name):
        return ""
    parts.insert(0, expr.id)
    for cut in range(len(parts), 0, -1):
        if base := held.get(".".join(parts[:cut])):
            return ".".join([base, *parts[cut:]])
    return ""


def _named_as_text(node: ast.AST, names: frozenset[str]) -> bool:
    """Whether `node` is a `getattr` call whose name argument is one of `names` as a
    string constant, on whatever object."""
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
        and len(node.args) >= 2
        and isinstance(node.args[1], ast.Constant)
        and node.args[1].value in names
    )


def _of_an_entry(loaded: str, call: ast.Call, passes_parameters: bool) -> bool:
    """Whether a call loads a function of TAKES_AN_ENTRY, `loaded`, and gives it, by
    position or by keyword, the remote and the name of one registry entry: the
    `git_remote` and the `repo` field of one expression, or the parameters of those
    names of one of PASSES_ITS_PARAMETERS. `repo_tag` and `host_owner_name` take one
    text, so no call of either is one, whatever it is given."""
    if loaded not in TAKES_AN_ENTRY:
        return False
    given: dict[str | None, ast.expr] = dict(zip(("git_remote", "repo"), call.args, strict=False))
    given |= {k.arg: k.value for k in call.keywords}
    remote, name = given.get("git_remote"), given.get("repo")
    if isinstance(remote, ast.Attribute) and isinstance(name, ast.Attribute):
        fields = (remote.attr, name.attr) == ("git_remote", "repo")
        return fields and ast.dump(remote.value) == ast.dump(name.value)
    return passes_parameters and all(
        isinstance(arg, ast.Name) and arg.id == field
        for field, arg in (("git_remote", remote), ("repo", name))
    )


def _entry_loads(root: Path) -> tuple[int, list[str]]:
    """Every load of a function of OF_AN_ENTRY in the modules under the FOLDERS of `root`
    other than REMOTE that the walk judges: (how many are a call of a function of
    TAKES_AN_ENTRY whose arguments are the remote and the name of one registry entry
    (`_of_an_entry`), each other one as `file:line`). It judges three forms. A name an
    import statement binds to one of them, in REMOTE or in a module that imports it: a
    plain, a relative, a star or a renaming import, read as the function it stands for.
    An attribute of that name on an expression that stands for a module binding it
    (`_Sources.modules`, `resolved`): an imported module, a dotted chain under an
    imported package, or a name assigned one in the same module. And a `getattr` call
    that names one of them as a string constant, which is never counted as a call. A
    name reached any other way (a module handed over as a value from another module, a
    name built at run time) is not judged."""
    sources = _Sources(root)
    calls, other = 0, []
    for module, path in sources.paths.items():
        if module == REMOTE:
            continue
        tree, names, held = sources.trees[module], sources.names(module), sources.modules(module)
        called = {id(n.func): n for n in ast.walk(tree) if isinstance(n, ast.Call)}
        inside = {
            id(n): f.name
            for f in ast.walk(tree)
            if isinstance(f, ast.FunctionDef | ast.AsyncFunctionDef)
            for n in ast.walk(f)
            if isinstance(n, ast.Call)
        }
        where = path.relative_to(root).as_posix()
        for node in ast.walk(tree):
            if _named_as_text(node, sources.known):
                other.append(f"{where}:{node.lineno}")
                continue
            loaded = None
            if isinstance(node, ast.Name):
                loaded = names.get(node.id)
            elif isinstance(node, ast.Attribute):
                loaded = sources.names(resolved(held, node.value)).get(node.attr)
            if loaded is None or not isinstance(node.ctx, ast.Load):
                continue
            call = called.get(id(node))
            passes = (where, inside.get(id(call), "")) in PASSES_ITS_PARAMETERS
            if call is not None and _of_an_entry(loaded, call, passes):
                calls += 1
            else:
                other.append(f"{where}:{node.lineno}")
    return calls, sorted(other)


def test_an_entry_is_named_through_the_one_function_of_its_remote_and_its_name() -> None:
    """Fails when a module of server/ other than remote.py, or one of bench/, reads
    `entry_tag` or `entry_host_owner_name`, in one of the forms `_entry_loads` judges,
    otherwise than to call it with the `git_remote` and the `repo` of one registry entry,
    or reads `repo_tag` or `host_owner_name` at all: the first two give an entry the id
    and the `host/owner/name` of its remote, or of its name where the remote is a path
    on the machine, and the other two reduce and hash one text, which is no entry. A
    reference a request, a document, a command, a checkout or a benchmark seed names is
    reduced by `identity_parts` and hashed by `reference_tag`. The count is every call
    site: a new one is a new reader of an entry's id, and is added here."""
    assert _entry_loads(SERVER.parent) == (15, [])


# A module of a source tree and the lines of it the walk names; none for a module that
# calls `entry_tag` or `entry_host_owner_name` with the remote and the name of one entry.
PLANTED: dict[str, tuple[str, list[int]]] = {
    "server/code/app/memory_links.py": (
        "from server.code.domain.index.remote import entry_tag\n\n"
        "def tags(entries):\n    return [entry_tag(c.git_remote, c.repo) for c in entries]\n",
        [],
    ),
    # by keyword, in either order
    "server/code/app/by_keyword.py": (
        "from server.code.domain.index import remote\n\n"
        "def tag(c):\n    return remote.entry_tag(repo=c.cfg.repo, git_remote=c.cfg.git_remote)\n",
        [],
    ),
    # the remote and the name as one text, the name of another entry, the function of one
    # text given the two fields of one entry, and the remote alone
    "server/code/app/one_text.py": (
        "from server.code.domain.index.remote import entry_tag, repo_tag\n\n"
        "def tags(c, other):\n"
        "    joined = entry_tag(c.git_remote or c.repo, c.repo)\n"
        "    mixed = entry_tag(c.git_remote, other.repo)\n"
        "    older = repo_tag(c.git_remote, c.repo)\n"
        "    return joined, mixed, older, repo_tag(c.git_remote or c.repo)\n",
        [4, 5, 6, 7],
    ),
    # through another module that imports it
    "server/memory/app/event_refs.py": (
        "from server.code.app import memory_links as code\n\n"
        "def tag(found):\n    return code.entry_tag(found.url_repo, found.repo)\n",
        [4],
    ),
    # a bare reference
    "server/memory/app/mapped.py": (
        "from server.code.domain.index.remote import repo_tag\n\n"
        "def tags(urls):\n    return list(map(repo_tag, urls))\n",
        [4],
    ),
    # a keyword call
    "server/memory/app/keyword.py": (
        "from server.code.domain.index import remote\n\n"
        "def tag(url):\n    return remote.repo_tag(remote=url)\n",
        [4],
    ),
    # a dotted import with no alias, a relative import, a star import and another name
    "server/cli/dotted.py": (
        "import server.code.domain.index.remote\n\n"
        "def tag(url):\n    return server.code.domain.index.remote.host_owner_name(url)\n",
        [4],
    ),
    "server/code/domain/index/beside.py": (
        "from . import remote\nfrom .remote import host_owner_name\n\n"
        "def names(url):\n    return host_owner_name(url), remote.repo_tag(url)\n",
        [5, 5],
    ),
    "server/cli/starred.py": (
        "from server.code.domain.index.remote import *\n\n"
        "def tag(url):\n    return repo_tag(url)\n",
        [4],
    ),
    "server/cli/renamed.py": (
        "from server.code.domain.index.remote import entry_tag as tag_of\n\n"
        "def tag(url):\n    git_remote = repo = url\n    return tag_of(git_remote, repo)\n",
        [5],
    ),
    # a dotted chain under an imported package; one that ends at another module is not named
    "server/cli/chained.py": (
        "from server.code.domain import index\nfrom server.memory import domain\n\n"
        "def tag(url, state):\n"
        "    return index.remote.repo_tag(url), domain.user_corrections.repo_tag(state.tags)\n",
        [5],
    ),
    # a name assigned the module, and a name assigned that name; one assigned another
    # module is not named
    "server/cli/assigned.py": (
        "from server.code.domain.index import remote\n"
        "from server.memory.domain import user_corrections\n\n"
        "r = remote\nagain = r\nu = user_corrections\n\n"
        "def tag(url, state):\n"
        "    return r.repo_tag(url), again.host_owner_name(url), u.repo_tag(state.tags)\n",
        [9, 9],
    ),
    # a name of them as text given to getattr; another name, and the text as a key, are not
    "server/cli/by_text.py": (
        "from server.code.domain.index import remote\n\n"
        "def tag(url, row):\n"
        "    key = getattr(remote, 'repo_key')(url)\n"
        "    return getattr(remote, 'repo_tag')(url), key, row['repo_tag']\n",
        [5],
    ),
    # a benchmark seed, which holds a reference and no entry; its own function of the
    # same name is not the registry's
    "bench/seed.py": (
        "from server.code.domain.index.remote import repo_tag\n\n"
        "def repo_id(repo):\n    return repo_tag(repo).removeprefix('repo:')\n",
        [4],
    ),
    "bench/copy.py": (
        "def repo_tag(remote):\n    return remote\n\n"
        "def tag(remote):\n    return repo_tag(remote)\n",
        [],
    ),
    # a function of the same name that another module defines is not the registry's
    "server/memory/domain/user_corrections.py": (
        "def repo_tag(tags):\n    return next(iter(tags), '')\n",
        [],
    ),
    "server/memory/app/user_corrections.py": (
        "from server.memory.domain import user_corrections as uc\n\n"
        "def tag(state):\n    return uc.repo_tag(state.extra_tags), state.repo_tag\n",
        [],
    ),
}


def test_the_walk_names_each_other_way_to_reach_the_registry_reduction(tmp_path: Path) -> None:
    """Fails when the walk passes a load of a function of OF_AN_ENTRY that is no call
    with the remote and the name of one entry: the two given as one text, the name of
    another entry, a call of `repo_tag` with the remote of an entry or with the remote
    and the name of one, one reached through another module that imports it, a bare
    reference passed on, a keyword call with another value, a dotted, a relative or a
    star import, another name given at the import, local variables named `git_remote`
    and `repo`, a dotted chain under an imported package, a name assigned the module or
    assigned such a name, a name given to `getattr` as text, or a call in a module of
    bench/; or when it names a call that gives the two fields of one entry by keyword,
    a function of the same name that another module defines, reached by a chain or an
    assigned name too, a field of that name, another name given to `getattr`, or the
    text of a name used as a key."""
    (tmp_path / "server/code/domain/index").mkdir(parents=True)
    (tmp_path / "server/code/domain/index/remote.py").write_text("def repo_tag(remote): ...\n")
    for name, (text, _) in PLANTED.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text, encoding="utf-8")
    named = sorted(f"{name}:{line}" for name, (_, lines) in PLANTED.items() for line in lines)
    assert _entry_loads(tmp_path) == (2, named)


# The two client packages: the commands of the Python SDK and of the server package.
CLIENTS = ("sdk/python/loom", "server/cli")
# Each function of CLIENTS that asks git for the URL of a remote, with the function of
# the one reduction its value goes through there, before a part of it is compared, sent
# or printed: sdk/python/loom/_checkout.py holds the SDK's, and
# server/code/domain/index/remote.py the server package's.
REMOTE_READERS = {
    ("sdk/python/loom/_checkout.py", "origin_repo"): "without_user_info",
    ("sdk/python/loom/_checkout.py", "push_remote"): "canonical_remote",
    ("server/cli/native_memory.py", "checkout_remote"): "without_user_info",
    ("server/cli/doctor_client.py", "_checkout_slug"): "identity_parts",
}
# The functions of CLIENTS that cut a `.git` suffix, which a pattern that takes an owner
# or a name out of a remote does: the SDK's reduction, and the comparison of the source
# of a plugin marketplace with one name, which sends and prints none of it.
SUFFIX_CUTS = {
    ("sdk/python/loom/_checkout.py", "_identity_parts"),
    ("server/cli/doctor_client.py", "_codex_marketplace_is_ours"),
}
_REMOTE_URL = re.compile(r"remote\.\S*\burl\b|get-url|ls-remote")


def _client_readers(root: Path) -> tuple[dict[tuple[str, str], set[str]], set[tuple[str, str]]]:
    """What the modules under the CLIENTS of `root` hold: ({(file, function): the names
    it calls} for each function that asks git for the URL of a remote, the (file,
    function) of each cut of a `.git` suffix). A read is a text, outside a docstring,
    that names the `url` key of a remote or `get-url` or `ls-remote`, an f-string
    included; a cut is that suffix escaped in a pattern, or given to `removesuffix` or
    `endswith`. A function is named by itself, an enclosed one by its own name, and the
    module's own level as ''."""
    readers: dict[tuple[str, str], set[str]] = {}
    cuts: set[tuple[str, str]] = set()
    for path in sorted(p for folder in CLIENTS for p in (root / folder).rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        if "remote" not in text and ".git" not in text and "get-url" not in text:
            continue
        tree, where = ast.parse(text), path.relative_to(root).as_posix()
        functions = [
            f for f in ast.walk(tree) if isinstance(f, ast.FunctionDef | ast.AsyncFunctionDef)
        ]
        inside = {id(n): f.name for f in functions for n in ast.walk(f)}
        called = {
            f.name: {
                getattr(n.func, "id", "") or getattr(n.func, "attr", "")
                for n in ast.walk(f)
                if isinstance(n, ast.Call)
            }
            for f in functions
        }
        documented = [tree, *functions, *(c for c in ast.walk(tree) if isinstance(c, ast.ClassDef))]
        skipped = {
            id(d.body[0].value)
            for d in documented
            if d.body and isinstance(d.body[0], ast.Expr) and ast.get_docstring(d) is not None
        }
        for node in ast.walk(tree):
            at = (where, inside.get(id(node), ""))
            if isinstance(node, ast.JoinedStr):
                parts = [v.value if isinstance(v, ast.Constant) else "{}" for v in node.values]
                held = "".join(str(part) for part in parts)
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                held = "" if id(node) in skipped else node.value
            else:
                held = ""
            if _REMOTE_URL.search(held):
                readers[at] = called.get(at[1], set())
            suffix = (
                isinstance(node, ast.Call)
                and getattr(node.func, "attr", "") in {"removesuffix", "endswith"}
                and any(isinstance(a, ast.Constant) and a.value == ".git" for a in node.args)
            )
            if suffix or "\\.git" in held:
                cuts.add(at)
    return readers, cuts


def test_a_client_reads_a_remote_through_the_one_reduction_alone() -> None:
    """Fails when a function of sdk/python/loom or server/cli that is not listed asks git
    for the URL of a remote, when a listed one does not pass it to the function of the
    reduction named beside it, or when another function of the two packages cuts a `.git`
    suffix, as a pattern of its own that takes an owner or a name out of a remote does.
    The readers of a remote and of a repository option are the functions of
    sdk/python/loom/_checkout.py and the server's reduction: a new reader goes through
    one of them and is added here."""
    readers, cuts = _client_readers(SERVER.parent)
    assert sorted(readers) == sorted(REMOTE_READERS)
    assert {
        at: through for at, through in REMOTE_READERS.items() if through not in readers[at]
    } == {}
    assert cuts == SUFFIX_CUTS


def test_the_client_walk_names_a_reader_and_a_pattern_of_its_own(tmp_path: Path) -> None:
    """Fails when the walk over the client packages passes a function that asks git for
    the URL of a remote by its config key, by an f-string of it or by `get-url`, or one
    that cuts a `.git` suffix in a pattern or with `removesuffix`; or when it names a
    docstring that holds the key, or a text that names the `.git` folder."""
    planted = {
        "server/cli/slug.py": (
            "import re, subprocess\n\n"
            "def slug(cwd):\n"
            '    """Reads remote.origin.url."""\n'
            '    url = subprocess.run(["git", "config", "--get", "remote.origin.url"]).stdout\n'
            '    return re.search(r"[:/]([^/:]+)/([^/]+?)(?:\\.git)?/?$", url)\n\n'
            "def said():\n"
            '    """Asks for remote.origin.url nowhere."""\n'
            '    return (root / ".git").exists()\n'
        ),
        "sdk/python/loom/named.py": (
            "def pushed(git, name):\n"
            '    return git(["remote", "get-url", "--push", name])\n\n'
            "def any_remote(git, name):\n"
            '    return git(["config", f"remote.{name}.url"]).removesuffix(".git")\n'
        ),
    }
    for name, text in planted.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text, encoding="utf-8")
    readers, cuts = _client_readers(tmp_path)
    assert sorted(readers) == [
        ("sdk/python/loom/named.py", "any_remote"),
        ("sdk/python/loom/named.py", "pushed"),
        ("server/cli/slug.py", "slug"),
    ]
    assert readers["server/cli/slug.py", "slug"] == {"run", "search"}
    assert cuts == {("server/cli/slug.py", "slug"), ("sdk/python/loom/named.py", "any_remote")}
