"""Canonical repository remotes for self-service code indexes."""

from __future__ import annotations

import hashlib
import posixpath
import re
from dataclasses import dataclass
from typing import Annotated
from urllib.parse import unquote, urlsplit, urlunsplit

from pydantic import AfterValidator

from server.core.invisible_chars import strip_invisible

_REPO_ID = re.compile(r"[0-9a-f]{10}")
_SLUG_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_SCP_RE = re.compile(r"^(?P<user>[A-Za-z0-9_.-]+)@(?P<host>[A-Za-z0-9.-]+):(?P<path>[^\s]+)$")
# The remote-helper prefixes (`<helper>::`) a value starts with: any number, none too.
_HELPER_PREFIX = r"(?:[a-z0-9+.-]+::)*"
# A URL's scheme, after any remote-helper prefixes. `user@host:path` has no scheme and
# holds an SSH login name alone.
_SCHEME = re.compile(_HELPER_PREFIX + r"[a-z][a-z0-9+.-]*://", re.IGNORECASE)
# The user info of the authority that follows: all of it up to its last `@`.
_USER = re.compile(r"[^/?#]*@")
# A host and a `:` followed by anything but a port (a run of digits, an empty one too,
# that ends the authority): the `:` stands inside a user info that holds a raw `/`, `?`
# or `#`, which ends at the next `@`. A `[` that opens the authority starts a host in
# brackets, read whole with the `:` it holds; anywhere else it is a character of the run.
_NO_PORT = re.compile(r"(?:\[[^\]/?#@]*\]|(?!\[)[^/?#@:]*):(?![0-9]*(?:[/?#]|$))[^@]*@")
# Above every field's own bound (the largest is 512), which is checked first; only a
# field that declares no bound meets this one. The rule never reads megabytes.
# not a setting: the wire bound of a repository reference
REFERENCE_CHARS_MAX = 1024
# The one host a fork lookup asks (`code.repos`), as `repo_key` spells it.
PUBLIC_HOST = "github.com"
_KNOWN_HOSTS = {
    PUBLIC_HOST: "github",
    "gitlab.com": "gitlab",
    "bitbucket.org": "bitbucket",
}


@dataclass(frozen=True, slots=True)
class RemoteSpec:
    repo: str
    url: str
    provider: str
    host: str


class CredentialInUrl(ValueError):
    """The refusal of a URL for the credential its user info can hold: `parse_remote`'s
    for a user name under https and a password under https or ssh, and
    `require_local_file_url`'s for an `@` in the authority of a `file` URL. A caller whose
    requester did not name the URL catches it and words its own refusal."""


def _clean_path(path: str) -> str:
    clean = path.strip("/")
    if clean.lower().endswith(".git"):
        clean = clean[:-4]
    parts = clean.split("/")
    # A dot segment, spelled out or percent-encoded, names the same repository as the
    # path without it: refused, so one repository has one spelling here.
    if not clean or any(not part or unquote(part) in {".", ".."} for part in parts):
        raise ValueError("repository URL must name a repository path")
    return clean


def parse_remote(value: str) -> RemoteSpec:
    """Return a credential-free canonical identity and clone URL.

    A bare ``owner/name`` is a GitHub repository. HTTPS and
    SSH remotes may point at any host; local paths and URLs containing credentials
    are refused because the registry is shared server state. So is a remote that
    reads as the name of an entry added by path (`_network_spec`).
    """
    raw = (value or "").strip().rstrip("/")
    if not raw or any(c in raw for c in ("\n", "\r", "\0")):
        raise ValueError("repository must be owner/name or an HTTPS/SSH Git URL")
    if (
        _SLUG_RE.fullmatch(raw)
        and ".." not in raw
        and all(part.lower() not in {".", "..", ".git"} for part in raw.split("/"))
    ):
        return RemoteSpec(raw, f"https://github.com/{raw}.git", "github", "github.com")

    scp = _SCP_RE.fullmatch(raw)
    if scp:
        host = scp.group("host").lower()
        path = _clean_path(scp.group("path"))
        provider = _KNOWN_HOSTS.get(host, "git")
        repo = path if provider == "github" else f"{host}/{path}"
        return _network_spec(repo, raw if raw.endswith(".git") else f"{raw}.git", provider, host)

    parsed = urlsplit(raw)
    if parsed.scheme not in {"https", "ssh"} or not parsed.hostname:
        raise ValueError("repository must use HTTPS or SSH; local and file remotes are not allowed")
    if parsed.username and parsed.scheme == "https":
        raise CredentialInUrl(
            "repository URLs must not contain credentials; pass the access token separately"
        )
    if parsed.password or parsed.query or parsed.fragment:
        refusal = CredentialInUrl if parsed.password else ValueError
        raise refusal("repository URL must not contain credentials, a query, or a fragment")
    host = parsed.hostname.lower()
    if not host.isascii() or "%" in host:
        raise ValueError("repository host must be an ASCII name (punycode for any other)")
    path = _clean_path(parsed.path)
    provider = _KNOWN_HOSTS.get(host, "git")
    repo = path if provider == "github" else f"{host}/{path}"
    netloc = host
    if parsed.port:
        netloc = f"{host}:{parsed.port}"
    if parsed.scheme == "ssh" and parsed.username:
        netloc = f"{parsed.username}@{netloc}"
    url = urlunsplit((parsed.scheme, netloc, f"/{path}.git", "", ""))
    return _network_spec(repo, url, provider, host)


def _network_spec(repo: str, url: str, provider: str, host: str) -> RemoteSpec:
    """The spec of a remote reached over the network, or ValueError where it reads as an
    entry added by path (`_PATH_REPO`): in its name, in its key (`repo_key`, which names
    the mirror) or in the text its id is hashed from (`host_owner_name`). The name is
    compared as a key folds it, so another letter case, a percent-escape, a port and a
    dot after the host are refused too. No remote this function takes then gives an
    entry the name, the mirror or the id of one added by path."""
    texts = (repo_key(repo, ""), repo_key(repo, url), host_owner_name(url))
    if any(_PATH_REPO.fullmatch(text) for text in texts):
        raise ValueError(_READS_AS_PATH_ENTRY)
    return RemoteSpec(repo, url, provider, host)


def require_local_file_url(remote: str) -> None:
    """ValueError unless the `file` URL `remote` is one a registry row can hold: one with
    an empty authority, `file:///<path>`. A repository job mounts the text after `file://`
    as the path, so behind an authority, `localhost` included, it mounts no repository.
    Every authority is refused: as `CredentialInUrl` where it holds an `@`, since what
    stands before one can be a credential."""
    authority = remote.removeprefix("file://").split("/", 1)[0]
    if "@" in authority:
        raise CredentialInUrl("a file URL must not contain user info")
    if authority:
        raise ValueError("a file URL names a path on this host and no host, as file:///<path>")


# Hosts that serve one host's repositories under another name, and the hosts that take
# any port for their own. Used by `repo_key` and `public_provider`.
_HOST_ALIASES = {
    "www.github.com": "github.com",
    "www.gitlab.com": "gitlab.com",
    "www.bitbucket.org": "bitbucket.org",
    "ssh.github.com": "github.com",
    "altssh.gitlab.com": "gitlab.com",
    "altssh.bitbucket.org": "bitbucket.org",
}
_ANY_PORT_HOSTS = {"github.com", "gitlab.com", "bitbucket.org"}
_DEFAULT_PORTS = {None, 22, 80, 443}


def _remote_parts(value: str) -> tuple[str, int | None, str] | None:
    """(host, port, path) of a URL or `user@host:path` remote, None for anything else."""
    scp = _SCP_RE.fullmatch(value)
    if scp:
        return scp.group("host"), None, scp.group("path")
    if "://" not in value:
        return None
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme == "file" or not parsed.hostname:
        return None  # a local mirror: the entry's name says which repository it is
    return parsed.hostname, port, parsed.path


def remote_host(remote: str) -> str:
    """The host a URL or `user@host:path` remote names, '' for a local path or anything
    else: the host a git job talking to it connects to."""
    parts = _remote_parts((remote or "").strip())
    return parts[0] if parts else ""


def _host_key(host: str) -> str:
    host = host.lower()
    try:
        host = host.encode("idna").decode("ascii")  # NFKC-maps a fullwidth letter
    except UnicodeError:
        pass
    host = host.rstrip(".")
    return _HOST_ALIASES.get(host, host)


def repo_key(repo: str, git_remote: str) -> str:
    """One key per repository, for telling whether two entries index the same one, and
    for nothing else: clones, mirrors and provider calls use `parse_remote`. The one
    exception is the directory of a registry entry's mirror, which is named from the key
    (`git_dir_for` in server/code/app/index/repo_registry.py), so a change of its result
    renames the mirror. The remote decides when it is a URL or `user@host:path` with a
    host; a local path or `file://` mirror leaves the entry's `repo` to decide (a bare
    `owner/name` is GitHub unless its first segment holds a dot, which makes it the
    host).
    The host is lower-cased and IDNA-folded, its trailing dot, default port (any port on
    github.com, gitlab.com and bitbucket.org) and aliases dropped; the path is
    percent-decoded, its dot segments and empty parts folded, its leading and trailing
    `/` and `.git` dropped, and lower-cased."""
    raw = (repo or "").strip()
    parts = _remote_parts((git_remote or "").strip()) or _remote_parts(raw)
    if parts is None:
        # A GitHub login holds no dot, so a dotted first segment is the host.
        first, _, rest = raw.partition("/")
        if "." in first and rest:
            name, _, digits = first.partition(":")
            # ASCII digits only, as a URL's port: `int` refuses a digit that is no decimal
            parts = (name, int(digits) if digits.isascii() and digits.isdigit() else None, rest)
        else:
            parts = ("github.com" if _SLUG_RE.fullmatch(raw) else "", None, raw)
    host, port, path = parts
    host = _host_key(host)
    if port not in _DEFAULT_PORTS and host not in _ANY_PORT_HOSTS:
        host = f"{host}:{port}"
    path = posixpath.normpath("/" + unquote(path)).strip("/").lower()
    while path.endswith(".git"):
        path = path[:-4].rstrip("/")
    return f"{host}/{path}" if host else path


def stated_repo_key(value: str) -> str:
    """`repo_key` of a value that names its host: a URL, a `user@host:path` remote or
    `host/owner/name` (a dotted first segment). '' for a bare `owner/name`: `repo_key`
    reads that as GitHub's, which the caller did not say."""
    raw = (value or "").strip()
    if _remote_parts(raw) is None:
        first, _, rest = raw.partition("/")
        if "." not in first or not rest:
            return ""
    return repo_key(raw, "")


def _forgejo_repo_url(remote: str) -> tuple[str, str, str]:
    """(`https://<host>[:port]`, owner, name) of a Forgejo remote, HTTPS or SSH: the
    host serves its API and web pages over HTTPS, on the port of an HTTPS remote.
    ValueError for a remote that names no `<owner>/<name>`."""
    spec = parse_remote(remote)
    owner, _, name = spec.repo.removeprefix(f"{spec.host}/").partition("/")
    if not owner or not name or "/" in name:
        raise ValueError("a Forgejo remote names <owner>/<repository>")
    port = urlsplit(spec.url).port if spec.url.startswith("https:") else None
    return f"https://{spec.host}{f':{port}' if port else ''}", owner, name


def forgejo_api_repo(remote: str) -> str:
    """`https://<host>[:port]/api/v1/repos/<owner>/<name>` for a Forgejo remote, HTTPS or
    SSH: the API is served over HTTPS on the remote's host. ValueError for a remote that
    names no `<owner>/<name>`."""
    origin, owner, name = _forgejo_repo_url(remote)
    return f"{origin}/api/v1/repos/{owner}/{name}"


def public_provider(remote: str) -> str:
    """`github`, `gitlab` or `bitbucket` for a remote on one of their hosts, under any of
    its aliases (`altssh.gitlab.com`); '' for any other host and for no URL."""
    parts = _remote_parts((remote or "").strip())
    return _KNOWN_HOSTS.get(_host_key(parts[0]), "") if parts else ""


def pr_web_url(repo: str, number: int, *, git_remote: str, pr_source: str) -> str:
    """The web page of pull request `number`, by where the entry's PR history is read
    (`RepoConfig.pr_source`): Forgejo's `/pulls/N` on the host and port of its
    `git_remote`, the API's own; GitHub's `/pull/N` for an `owner/name` GitHub entry.
    '' for any other source, whose server's link form is not known, and without a
    repository or number."""
    page = "pulls" if pr_source == "forgejo" else "pull"
    return _web_url(repo, number, page, git_remote=git_remote, pr_source=pr_source)


def issue_web_url(repo: str, number: int, *, git_remote: str, pr_source: str) -> str:
    """The web page of issue `number`, `/issues/N` where `pr_web_url` finds a pull
    request's page, and '' where it finds none."""
    return _web_url(repo, number, "issues", git_remote=git_remote, pr_source=pr_source)


def _web_url(repo: str, number: int, page: str, *, git_remote: str, pr_source: str) -> str:
    if not number:
        return ""
    if pr_source == "forgejo" and git_remote:
        try:
            origin, owner, name = _forgejo_repo_url(git_remote)
        except ValueError:
            return ""
        return f"{origin}/{owner}/{name}/{page}/{number}"
    if pr_source != "github" or not repo or "." in repo.split("/", 1)[0]:
        return ""
    return f"https://github.com/{repo}/{page}/{number}"


def without_user_info(remote: str) -> str:
    """A repository reference (a checkout's git remote, or the value an op or a command
    takes) as Loom reads it: every character that renders as nothing removed wherever it
    stands, the white space around the value stripped, then the user info of a URL with
    a scheme, which can be a credential, cut after any remote-helper prefixes. The cut
    takes the authority up to its last `@`; when the authority that remains holds no `@`
    and a `:` followed by anything but a port, it takes the text through the next `@`
    (a user info that holds a raw `/`, `?` or `#`); and it repeats until nothing more is
    cut. Such a user info is kept where it reads as a host and a path: with no `:`
    before the `/`, `?` or `#`, with digits alone or nothing between the `:` and it, or
    opening with a `[` that does not close right before the `:`. A value is read as a
    URL only when it starts with its scheme (after any remote-helper prefix); any other
    text, a `user:password@host/owner/name` without a scheme included, is kept as
    written. Nothing else of the value changes: the scheme as typed, a host in brackets,
    a port, an `@` after the authority, the login of `user@host:path`, an id, a name and
    a local path are read as given. The value is read in one pass. The Python SDK
    (`without_user_info` in loom/_checkout.py) and the coding-agent plugins
    (`withoutUserInfo` in lib/code-shunt.mjs) hold the same rule."""
    value = strip_invisible(remote).strip()
    scheme = _SCHEME.match(value)
    if scheme is None:
        return value
    at = scheme.end()
    # Each cut starts where the last one ended: the value is never rebuilt.
    while cut := _USER.match(value, at) or _NO_PORT.match(value, at):
        at = cut.end()
    return value[: scheme.end()] + value[at:]


# The prefixes `_SCHEME` skips, alone: the pattern matches at the start of every value,
# the empty text where the value starts with none.
_HELPERS = re.compile(_HELPER_PREFIX, re.IGNORECASE)
# A `:` and an `@` after it with no `/`, `\` or `:` between them: `user:password@`.
# `login@host:path` has its `:` after its `@`. The `:` in the class ends a search at the
# next `:`, so the value is searched in one pass.
_PASSWORD = re.compile(r":[^/\\@:]*@")
# It names the one place where the reader cuts a user info, so the one place where a
# reference the type takes may hold one, and then the forms that name a repository with
# no URL: a refused value can hold no user info, and a caller over MCP reads this line
# alone. A refused value can start with its scheme: the text holds for it too. After
# the longest path a typed field has, the text is whole in the error text a request
# ledger row keeps.
_USER_INFO_ELSEWHERE = (
    "a repository reference holds user info only right after the scheme of a URL, such as "
    "ssh://login@host/path; otherwise use repo:<id>, owner/name or a code namespace"
)


def _may_hold_user_info(read: str) -> bool:
    """Whether a value `without_user_info` read may still hold user info: after its
    leading scheme with any remote-helper prefixes, or after the prefixes alone when it
    starts with no scheme, it holds an `@` and either `://`, a `:` followed by an `@`
    with no `/`, `\\` or `:` between them, or, after a scheme other than `file`, a `/`,
    `?` or `#` at its start (an empty authority). The reader cuts a user info only out
    of the authority right after the scheme a value starts with, so one that stands
    anywhere else is still in the value read: after a second scheme, in the path, the
    query or the fragment of a URL, or after an empty authority, where the URL of a
    remote names its host. A `file` URL names a local path, which can hold an `@`. A
    `:` followed by an `@` with a `/` between them does not refuse a URL with a host."""
    if "@" not in read:
        return False
    scheme = _SCHEME.match(read)
    start = scheme or _HELPERS.match(read)
    assert start is not None  # `_HELPERS` matches the empty text
    # Neither a scheme nor a prefix holds an `@`: the one found above stands after them.
    rest = read[start.end() :]
    if "://" in rest or _PASSWORD.search(rest) is not None:
        return True
    # The name of the scheme stands between the last `::` of the prefixes and its `://`.
    return (
        scheme is not None
        and rest.startswith(("/", "?", "#"))
        and scheme.group()[:-3].rpartition("::")[2].lower() != "file"
    )


def reference_or_refusal(value: str) -> tuple[str, str]:
    """(`value` as `without_user_info` reads it, '') for a reference an op takes, or
    ('', why it is refused) with a text that holds none of it: one over
    REFERENCE_CHARS_MAX characters, unread, and one that may still hold user info as
    read, with a scheme at its start or without one (`_may_hold_user_info`). The value
    is read once."""
    if len(value) > REFERENCE_CHARS_MAX:
        return "", f"a repository reference is at most {REFERENCE_CHARS_MAX} characters"
    read = without_user_info(value)
    if _may_hold_user_info(read):
        return "", _USER_INFO_ELSEWHERE
    return read, ""


def stored_reference(value: str) -> str:
    """A stored reference as it is answered or carried into a new row: read as an op
    reads one, and '' for a value the wire type refuses, which a row can hold but no
    answer shows."""
    return reference_or_refusal(value)[0]


def _read_reference(value: str | None) -> str | None:
    """A reference an op takes, read by `without_user_info`; None stays None. One that
    `reference_or_refusal` refuses is refused with its text, which holds none of it."""
    if value is None:
        return None
    read, refused = reference_or_refusal(value)
    if refused:
        raise ValueError(refused)
    return read


# An op field that takes a repository reference is declared with one of these, so what
# the op stores, matches, answers and quotes is the value `without_user_info` reads
# (tests/unit/test_repo_reference_fields.py walks every op's input for it). The type
# refuses a value that may still hold user info as read: one that, after its leading
# scheme and remote-helper prefixes, holds an `@` and either `://`, a `:` followed by
# an `@` with no `/`, `\` or `:` between them, or, after a scheme other than `file`, a
# `/`, `?` or `#` at its start (an empty authority). A repository whose URL is refused
# is named by its `repo:<id>`, its `owner/name` or its code namespace. The bound a
# field declares is checked first, on the value as sent: `RepoReference` for
# `repo: str = Field(...)`, `OptionalRepoReference` for `repo: str | None = Field(...)`,
# and a list item that declares a bound states it before the validator:
# `list[Annotated[str, Field(min_length=1, max_length=N), READ_REFERENCE]]`.
READ_REFERENCE = AfterValidator(_read_reference)
RepoReference = Annotated[str, READ_REFERENCE]
OptionalRepoReference = Annotated[str | None, READ_REFERENCE]


# A host in brackets, after what a login that holds an `@` leaves before it: read whole,
# with the `:` it holds.
_BRACKETED = re.compile(r"(?:[^@/:\[]*@)*\[[^\]/?#@]*\]")
# What a path on the machine starts with, after the remote-helper prefixes (`_address`):
# `file://` in any letter case, `/`, `~/`, `./`, `../`, or one letter followed by `:`
# and a `/` or a `\`. No host is `~`; an owner that starts with one stands after a
# host. git reads a value with no `:` before its first `/` as a path, so such a value
# is one too where its login, the text up to its first `@` that the reduction cuts,
# stands right before `/`, `~/`, `./` or `../`, or holds a `\`: the cut would leave
# the folders that follow it. With a `:` before the first `/` the value names a host.
_LOCAL_PATH = re.compile(
    r"file://|(?:~|\.\.?)?/|[a-z]:[\\/]"
    r"|(?![^/:]*:)(?:[^@/]+@(?:~|\.\.?)?/|[^@/\\]*\\[^@/]*@)",
    re.IGNORECASE,
)
# A percent-encoded `@`, `?` or `#`, with hex digits in either case: that character in
# another spelling, so a reference that holds one in a part has no more identity than
# one that holds the character.
ESCAPED = re.compile(r"%(?:40|3f|23)", re.IGNORECASE)


def _address(remote: str) -> str:
    """A remote or a reference as `without_user_info` reads it, without the
    remote-helper prefixes it starts with."""
    return _HELPERS.sub("", without_user_info(remote or ""), count=1)


def _parts(address: str) -> list[str]:
    """The reduction `remote_parts` describes, of an address (`_address`), so a caller
    that judges the address first reads the value once."""
    # git hands a URL to the program its scheme names, whatever the name: a letter, a
    # digit or a `+`, then any of those, `.` and `-`.
    u, schemes = re.subn(r"^[a-z0-9+][a-z0-9+.-]*://", "", address, flags=re.I)
    login = re.match(r"[^@/]+@", u)
    if login:
        u = u[login.end() :]
    # `login@host:path` has no port number. A `:` before the `@` is a user info written
    # without its scheme, where a port can follow the host.
    portless = not schemes and login is not None and ":" not in login.group()
    host = _BRACKETED.match(u)
    # The host ends at the first `/` after a host in brackets, or after the slashes the
    # value starts with. A `:` ends it only in that text: one after the `/` is a
    # character of the owner or the name it stands in, as git keeps it in the path.
    at = host.end() if host else len(u) - len(u.lstrip("/"))
    head, slash, tail = u[at:].partition("/")
    # A port ends that text, in a URL with a scheme or before the `/`. With neither,
    # the `:` stands between a host and a path, digits alone included.
    ported = not portless and bool(schemes or slash)
    head = re.sub(r":\d*\Z|:" if ported else r":", "/", head, count=1)
    u = u[:at] + head + slash + tail
    u = re.sub(r"\.git$", "", u.rstrip("/"), flags=re.I).rstrip("/").lower()
    parts = [p for p in u.split("/") if p]
    # A path on the machine of two parts has an owner and no host before its name, and
    # the owner keeps its `@`: `repo_slug` in server/code/app/repos.py reads the key of a
    # path from it.
    if parts and not (len(parts) == 2 and _LOCAL_PATH.match(address)):
        parts[0] = parts[0].rpartition("@")[2]
    return parts


def remote_parts(remote: str) -> list[str]:
    """The path parts of a remote or a `host/owner/name` reference as `without_user_info`
    reads it, lower-cased, with the remote-helper prefixes it starts with, the scheme,
    the login of `login@host:path`, a port and `.git` dropped. The prefixes name the
    program git hands the address to, and the address names the repository. A scheme is
    a name of letters, digits, `+`, `.` and `-` before `://` that starts with a letter,
    a digit or a `+`. A port
    stands after the host of a URL with a scheme, of a `host:port/path` written with
    none, and of a value with no scheme whose text before the `@` holds a `:`; in
    `login@host:path` the digits after the `:` are a part of the path, as git reads
    them. A `:` ends the host only before the first `/` that follows the host: one
    after that `/` stays in the owner or the name it stands in, and is read there again
    in the `host/owner/name` the reduction gives. A URL that ends with its port has the
    host alone; with no scheme and no `/`, `host:digits` is a host and a path, as git
    reads it. A host written in brackets is one part, with the `:` it holds. The first
    part is read after its last `@`: a host holds no `@`, so what stands before it is a
    login. Where nothing follows that `@` the first part is the empty text, so no
    later part stands in the host's place. A path on the machine (`_LOCAL_PATH`) that
    has two parts is the one exception: they are an owner and a name, and the owner
    keeps its `@`. A path on the machine is reduced to its
    folders, which name no repository: a registry entry whose remote is one is read by
    its name (`entry_host_owner_name`), and a reference has the parts `identity_parts`
    gives it."""
    return _parts(_address(remote))


def host_owner_name(remote: str) -> str:
    """`host/owner/name` of a remote (`remote_parts`); '' when it has no owner/name. A
    registry entry is read by `entry_host_owner_name`, which gives this function the
    text that names the entry, and a reference a request, a document, a command or a
    checkout names is reduced by `identity_parts`."""
    parts = remote_parts(remote)
    return "/".join(parts[:3]) if len(parts) >= 3 else ""


def repo_tag(remote: str) -> str:
    """The `repo:<id>` tag of a remote: 10 hex of sha256 over its `host/owner/name`. ''
    when the remote has no owner/name. A registry entry is hashed by `entry_tag`, which
    gives this function the text that names the entry, whose id it keeps whatever the
    path of that text holds: a reference is hashed by `reference_tag`."""
    path = host_owner_name(remote)
    return "repo:" + hashlib.sha256(path.encode()).hexdigest()[:10] if path else ""


def _entry_remote(git_remote: str, repo: str) -> str:
    """The text that names the repository of the registry entry `repo` fetched from
    `git_remote`: its remote, and its name where it has none. Where the remote is a path
    on the machine (`_LOCAL_PATH`, after any remote-helper prefix) it is the name as
    `repo_key` reads one: the folders of a path name no repository, so the name decides
    the id as it decides the key. A name that is itself written as such a path is no
    name of a repository either: '' for it, so the entry has no id."""
    if not _LOCAL_PATH.match(_address(git_remote)):
        return git_remote or repo
    return "" if _LOCAL_PATH.match(_address(repo)) else repo_key(repo, "")


def entry_host_owner_name(git_remote: str, repo: str) -> str:
    """`host/owner/name` of the registry entry `repo` fetched from `git_remote`: that of
    its remote, which is the one a checkout of the repository names. An entry whose
    remote is a path on the machine has that of its name: `host/owner/name` as written,
    and `owner/name` on PUBLIC_HOST, as an entry added by that name has. '' when the
    entry names no host, owner and name, as one over a path whose name is neither of the
    two: one part, a host and one part, or a path on the machine."""
    return host_owner_name(_entry_remote(git_remote, repo))


def entry_tag(git_remote: str, repo: str) -> str:
    """The `repo:<id>` tag of the registry entry `repo` fetched from `git_remote`: 10 hex
    of sha256 over its `entry_host_owner_name`, '' when it has none. It is the one
    derivation of an entry's id: tests/unit/test_code_remote_spec.py counts its callers."""
    return repo_tag(_entry_remote(git_remote, repo))


# What no path Loom stores holds: a control character, and a surrogate, which stands in
# a file name for a byte that is not UTF-8. A stored path reaches logs, tier-health text
# and answers.
_UNSTORED = re.compile(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]")
_NOT_A_SERVER_PATH = (
    "a path on the server is written as an absolute path, or as file:/// followed by one"
)
_NOT_A_FILE_URL = (
    "a file URL names a path on the server as file:///<absolute path>: no host (localhost "
    "included), no query, no fragment, and escapes that decode as UTF-8"
)
_DOT_SEGMENT = "a path on the server holds no `.` or `..` segment"
# The name of a repository added by its path: `local/`, 10 hex of the path, a slug.
_PATH_REPO = re.compile(r"local/[0-9a-f]{10}/[a-z0-9._-]+")
# What `parse_remote` answers for a remote that reads as such a name.
_READS_AS_PATH_ENTRY = (
    "repository remote must not read as local/<10 hex>/<name>, the name of a repository "
    "added by path"
)
# not a setting: the readable part of a name, which the hash before it already tells apart
_PATH_SLUG_MAX = 100


def written_as_path(value: str) -> bool:
    """Whether `value` is written as a path on the machine (`_LOCAL_PATH`), read as
    every reference is (`_address`): a `file` URL, a path that starts with `/`, `~/`,
    `./` or `../`, a drive letter. A relative `dir/name` is none: it names a repository
    on PUBLIC_HOST."""
    return _LOCAL_PATH.match(_address(value)) is not None


def storable_path(path: str) -> bool:
    """Whether a path holds nothing a stored path may not (`_UNSTORED`)."""
    return _UNSTORED.search(path) is None


def server_path(value: str) -> str:
    """The absolute path that `value` names on the server, or ValueError with why it
    names none. Two spellings are taken: a path that starts with `/`, as written, and a
    `file` URL with an empty authority and neither a query nor a fragment, whose path is
    percent-decoded here. Every authority is refused, `localhost` included, as
    `require_local_file_url` refuses it: one rule for `file` URLs across the code index.
    The path is what Loom then resolves, stores, mounts and hands to git, never the URL,
    so no program reads the URL a second way. A value over REFERENCE_CHARS_MAX
    characters, and a path that is not absolute after decoding, that holds a control
    character (`storable_path`) or that has a `.` or `..` segment, are refused: nothing
    is read from the disk for them. A `..` is applied after the links before it are
    resolved, so where a path with one ends would tell whether a link stands outside the
    listed directories."""
    if len(value) > REFERENCE_CHARS_MAX:
        raise ValueError(f"a path on the server is at most {REFERENCE_CHARS_MAX} characters")
    path = value.strip()
    if path[:7].lower() == "file://":
        rest = path[7:]
        if not rest.startswith("/") or "?" in rest or "#" in rest:
            raise ValueError(_NOT_A_FILE_URL)
        try:
            path = unquote(rest, errors="strict")
        except UnicodeDecodeError:
            raise ValueError(_NOT_A_FILE_URL) from None
    if not path.startswith("/"):
        raise ValueError(_NOT_A_SERVER_PATH)
    if not storable_path(path):
        raise ValueError("a path on the server holds no control character")
    if any(part in (".", "..") for part in path.split("/")):
        raise ValueError(_DOT_SEGMENT)
    return path


def path_repo_name(resolved: str) -> str:
    """The `repo` of the entry added by the path `resolved`, absolute and with its links
    resolved: `local/<10 hex of sha256 over the path>/<slug>`, so each path is one
    repository whatever folders it shares with another. The slug is the path's last
    segment in lower case without a `.git` suffix, each run of other characters than
    letters, digits, `.`, `_` and `-` written as one `-`, `-` and `.` dropped at both
    ends, cut to `_PATH_SLUG_MAX`; where that leaves no letter or digit (a name in
    another script, a path that ends in `/.git`) the 10 hex stand in, so the name always
    gives an id (`entry_tag`) and a namespace."""
    digest = hashlib.sha256(resolved.encode()).hexdigest()[:10]
    last = resolved.rstrip("/").rpartition("/")[2].lower().removesuffix(".git")
    slug = re.sub(r"[^a-z0-9._-]+", "-", last).strip("-.")[:_PATH_SLUG_MAX].strip("-.")
    return f"local/{digest}/{slug if re.search(r'[a-z0-9]', slug) else digest}"


def is_path_repo(repo: str) -> bool:
    """Whether `repo` is a name `path_repo_name` gives. `parse_remote` refuses a remote
    that reads as one (`_network_spec`), so no remote it takes names an entry so; an
    operator entry is named as the operator wrote it."""
    return _PATH_REPO.fullmatch(repo) is not None


def _unhosted(first: str) -> bool:
    """Whether `first`, the first part of a reduction, holds a `:` outside a host in
    brackets that it starts with. The reduction replaces the `:` that ends the host
    part, so one is left in the first part only where no host stands before that `:`,
    or where brackets follow other text. Read again, such a part is a host and a port,
    or a host and a path: with no identity for it, no `:` of the parts a reference has
    ends a host when they are read again."""
    rest = first[first.find("]") + 1 :] if first.startswith("[") else first
    return ":" in rest


def identity_parts(ref: str) -> list[str]:
    """The parts (`remote_parts`) of a reference that has a repository identity: what a
    request, a document, a command or a checkout names, never a registry entry. The
    host part is read after its last `@` (`remote_parts`), so it holds none. [] for a
    reference with no identity: a path on the machine (`_LOCAL_PATH`), one with an empty
    host, one whose first part holds a `:` outside a host in brackets that it starts
    with (`_unhosted`), or one with an `@`, a `?` or a `#`, written or percent-encoded
    (`ESCAPED`), or a `\\` in any part, the first three or one past them. The folders
    of a path are no host, owner or name, and a `\\` stands between them where the
    reduction splits at `/` alone. The reader cuts a user info only where it knows its
    end, so the text
    before an `@` that is left can be a part of one, and a query or a fragment is no
    part of a repository's name. An escape inside a user info the reader cuts is
    dropped with it. The Python SDK (`_identity_parts` in loom/_checkout.py) holds the
    same rule. The reference is read and reduced once, and each scan of its parts is
    linear in its length."""
    address = _address(ref)
    if _LOCAL_PATH.match(address):
        return []
    parts = _parts(address)
    if (
        not parts
        or not parts[0]
        or _unhosted(parts[0])
        or any(c in part for part in parts for c in "@?#\\")
        or any(ESCAPED.search(part) for part in parts)
    ):
        return []
    return parts


def reference_tag(ref: str) -> str:
    """The `repo:<id>` tag a reference names by itself: 10 hex of sha256 over its
    `host/owner/name`, the first three of its `identity_parts`. '' for a reference with
    no identity or with fewer than three parts."""
    parts = identity_parts(ref)
    if len(parts) < 3:
        return ""
    return "repo:" + hashlib.sha256("/".join(parts[:3]).encode()).hexdigest()[:10]


def written_ref(ref: str) -> str:
    """How a refusal names a repository reference: stripped, and a git remote, or any
    reference with an `@`, reduced by `identity_parts` to `host/owner/name` or to as
    much of it as it names, so no scheme, user info, port or `.git` is kept. '' when the
    reference has no identity, as for an `@` in a part of the reduction, one past the
    three it shows included: the refusal then names no reference. '' as well for a
    value that holds a `?` or a `#`, or a percent-encoded `@`, `?` or `#` (`ESCAPED`)
    anywhere, with a scheme or without one: a query or a fragment is no part of a
    repository's name, an escape is its character in another spelling, and the refusal
    names no reference that holds one. A value typed with no scheme and no `@` is named
    as typed, and by '' where `identity_parts` gives it no part: a path on the machine
    and a value whose reduction holds a `\\` are named by no refusal, which then holds
    no folder of a path."""
    ref = ref.strip()
    if "?" in ref or "#" in ref or ESCAPED.search(ref):
        return ""
    parts = identity_parts(ref)
    if parts and "://" not in ref and "@" not in ref:
        return ref
    return "/".join(parts[:3])


def repo_id_of(ref: str) -> str:
    """The 10-hex id a repository reference names without the registry: `repo:<id>`,
    `<id>`, a git remote URL or `host/owner/name` (`reference_tag`); '' for anything
    else, a reference with no identity included."""
    bare = ref.strip().removeprefix("repo:")
    return bare if _REPO_ID.fullmatch(bare) else reference_tag(ref).removeprefix("repo:")
