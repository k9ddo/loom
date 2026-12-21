"""A repository added by its path on the server (`server.code.app.index.local_paths`):
which directories LOOM_CODE_LOCAL_ROOTS lists, which paths `admit` takes and the
sentence for each it refuses, and the rule every later clone and fetch of such an entry
asks (`path_entry_skip`), which stops them once sign-in is on, the server is opened to
another machine, the sandbox is gone or the directory is taken off the list."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from server.code.app.index import (
    bootstrap,
    compiler_tier,
    gitrepo,
    ingest_pass,
    local_paths,
    mirrors,
    sandbox,
)
from server.code.app.index.pass_budget import CodeIngestResult
from server.code.domain.index.remote import path_repo_name
from server.settings import Settings, catalog, settings
from tests.unit import single_user
from tests.unit.code_fixtures import repo_config
from tests.unit.git_repo import git


@pytest.fixture(autouse=True)
def _directories_resolved_for_this_test() -> Any:
    """The listed directories are resolved once per value in a process; each test
    resolves its own, since its HOME and its links are its own."""
    catalog._local_roots.cache_clear()
    yield
    catalog._local_roots.cache_clear()


def _list(monkeypatch: pytest.MonkeyPatch, *directories: Path | str) -> None:
    """LOOM_CODE_LOCAL_ROOTS lists `directories`, resolved now as the load resolves
    them."""
    monkeypatch.setattr(settings, "code_local_roots", ",".join(map(str, directories)))
    settings.code_local_root_dirs()


@contextlib.contextmanager
def _no_disk(monkeypatch: pytest.MonkeyPatch, under: Path | str = "/") -> Iterator[None]:
    """Inside the block, every call that resolves, stats or opens `under` or a path
    beneath it fails the test: any absolute path, unless the test names one. The block
    ends it: the report of a failure reads source files."""
    top = str(under).rstrip("/")

    def _guarded(real: Any) -> Any:
        def _read(*args: Any, **kwargs: Any) -> Any:
            first = args[0] if args else ""
            asked = os.fsdecode(first) if isinstance(first, str | bytes | os.PathLike) else ""
            if asked == top or asked.startswith(top + "/"):
                raise AssertionError(f"the disk was read: {args}")
            return real(*args, **kwargs)

        return _read

    with monkeypatch.context() as patched:
        patched.setattr(os.path, "realpath", _guarded(os.path.realpath))
        for name in ("stat", "lstat", "open", "readlink", "listdir", "scandir"):
            patched.setattr(os, name, _guarded(getattr(os, name)))
        yield


@pytest.fixture
def host(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    """A server whose HOME is `<tmp>/home`, whose mirrors and checkouts sit under
    `<tmp>/data`, and which lists `~/src`: (HOME, the listed directory)."""
    base = Path(os.path.realpath(tmp_path))
    home, data = base / "home", base / "data"
    src = home / "src"
    src.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(settings, "code_repos_root", str(data / "repos"))
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(data / "checkouts"))
    _list(monkeypatch, "~/src")
    return home, src


def _checkout(path: Path) -> Path:
    """A directory with a `.git` directory, which is all `admit` reads of a checkout."""
    (path / ".git").mkdir(parents=True)
    return path


def _refusal(path: Path | str) -> str:
    with pytest.raises(ValueError) as refused:
        local_paths.admit(str(path))
    return str(refused.value)


# --- the setting ------------------------------------------------------------------------


def _load(**fields: str) -> Settings:
    return Settings(_env_file=None, **fields)  # type: ignore[arg-type]


def test_the_setting_lists_absolute_directories_and_ones_under_the_home(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when an absolute entry or one that starts with `~/` does not load, when
    the accessor does not expand `~/` against the server's HOME or resolve a link in an
    entry, or when a directory listed twice, in two spellings, is answered twice."""
    base = Path(os.path.realpath(tmp_path))
    (base / "home" / "src").mkdir(parents=True)
    (base / "work").mkdir()
    (base / "link").symlink_to(base / "work")
    monkeypatch.setenv("HOME", str(base / "home"))
    loaded = _load(code_local_roots=f" ~/src , {base}/link,,{base}/work/ ,{base}/absent")
    assert loaded.code_local_root_dirs() == (
        str(base / "home" / "src"),
        str(base / "work"),
        str(base / "absent"),
    )


def test_an_empty_setting_lists_no_directory() -> None:
    """Fails when the default lists a directory: a path is refused until an operator
    lists one."""
    assert Settings.model_fields["code_local_roots"].default == ""
    assert _load().code_local_root_dirs() == ()
    assert _load(code_local_roots=" , ").code_local_root_dirs() == ()


@pytest.mark.parametrize(
    "entry",
    ["src", "./src", "../src", "~", "~other/src", "$HOME/src", "/srv/a\x00b", "/srv/a\x85b"],
)
def test_the_setting_refuses_an_entry_that_is_no_absolute_directory(entry: str) -> None:
    """Fails when an entry that is relative, names another user's home, or holds a
    control character loads: what it names would depend on where the server was
    started, or would not be the text an operator reads."""
    with pytest.raises(ValueError, match="LOOM_CODE_LOCAL_ROOTS entry .* must be an absolute"):
        _load(code_local_roots=f"/srv/src,{entry}")


# --- which listed directory holds a path ------------------------------------------------


def test_the_listed_directory_of_a_path_is_the_longest_that_holds_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a path under two listed directories is answered the outer one (a job
    would mount more than it needs), when a sibling whose name starts as a listed
    directory's does, or a path that leaves through `..`, is answered one, or when the
    disk is read to answer."""
    _list(monkeypatch, "/work/src", "/work/src/team", "/srv")
    holds = {
        "/work/src/team/a": "/work/src/team",
        "/work/src/team": "/work/src/team",
        "/work/src/a/b": "/work/src",
        "/work/src//a/./b/": "/work/src",
        "/work/src": "/work/src",
        "/srv/a": "/srv",
        "/work/src-old/a": "",
        "/work": "",
        "/work/src/../etc": "",
        "/": "",
        "/srvx": "",
        "work/src/a": "",
    }
    with _no_disk(monkeypatch):
        answered = {path: gitrepo.listed_root(path) for path in holds}
    assert answered == holds


def test_no_path_is_under_a_listed_directory_while_none_is_listed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a path has a listed directory though the setting is empty."""
    _list(monkeypatch)
    assert gitrepo.listed_root("/work/src/a") == "" and gitrepo.listed_root("/") == ""


def test_a_root_directory_on_the_list_holds_every_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when `/` on the list holds no path: the text test would then admit less
    than the operator listed, silently. `admit` refuses what `/` holds for another
    reason, with its sentence: it is above the server's home."""
    _list(monkeypatch, "/")
    assert gitrepo.listed_root("/work/src/a") == "/" and gitrepo.listed_root("/") == "/"


# --- what `admit` takes -----------------------------------------------------------------


def test_a_checkout_under_a_listed_directory_of_the_home_is_admitted(host: Any) -> None:
    """Fails when a checkout under `~/src` is refused though HOME itself is never
    mounted, or when its name and its stored path are not those of the resolved path,
    whichever way the caller spelled it."""
    _home, src = host
    repo = _checkout(src / "Team Repo")
    (src / "link").symlink_to(repo)
    expected = (path_repo_name(str(repo)), str(repo))
    assert expected[0].endswith("/team-repo")
    assert local_paths.admit(str(repo)) == expected
    assert local_paths.admit(f"{src}/link") == expected
    assert local_paths.admit(f"{src}/./x/../Team Repo/") == expected


def test_a_bare_repository_and_the_listed_directory_itself_are_admitted(host: Any) -> None:
    """Fails when a bare repository (a `HEAD` file and an `objects` directory, no
    `.git`) is refused, or when the listed directory cannot itself be the repository."""
    _home, src = host
    bare = src / "widgets.git"
    (bare / "objects").mkdir(parents=True)
    (bare / "HEAD").write_text("ref: refs/heads/main\n")
    assert local_paths.admit(str(bare)) == (path_repo_name(str(bare)), str(bare))
    _checkout(src)
    assert local_paths.admit(str(src)) == (path_repo_name(str(src)), str(src))


def test_a_real_checkout_and_its_bare_clone_are_admitted(host: Any) -> None:
    """Fails when what git itself writes for a checkout or for a bare clone is not what
    `admit` takes for one."""
    _home, src = host
    repo = src / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "commit", "-q", "--allow-empty", "-m", "initial")
    git(src, "clone", "-q", "--bare", str(repo), "bare.git")
    assert local_paths.admit(str(repo))[1] == str(repo)
    assert local_paths.admit(str(src / "bare.git"))[1] == str(src / "bare.git")


# --- what `admit` refuses, each with its sentence ---------------------------------------


def test_a_path_under_no_listed_directory_is_refused_in_one_sentence(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a path outside the listed directories is admitted, or is answered
    another sentence for a checkout that is there than for a path that is not, or for a
    link under a listed directory that leads out of it: the answer would say what is on
    the disk outside the list."""
    home, src = host
    outside = _checkout(home / "elsewhere" / "repo")
    _checkout(home / "src-old" / "repo")
    (src / "out").symlink_to(outside)
    (src / "up").symlink_to(home / "elsewhere")
    for path in (
        outside,
        home / "elsewhere" / "absent",
        home / "src-old" / "repo",  # a sibling whose name starts as the listed one's
        src / "out",  # a link that leaves the listed directory
        src / "up" / "repo",  # a folder of the path that leaves it
        f"{src}/../elsewhere/repo",
        "/",
    ):
        assert _refusal(path) == local_paths.NOT_LISTED, path
    assert local_paths.NOT_LISTED == (
        "the path is not under a directory LOOM_CODE_LOCAL_ROOTS lists, after its symlinks "
        "are resolved"
    )
    _list(monkeypatch)
    assert _refusal(_checkout(src / "repo")) == local_paths.NOT_LISTED


def test_a_path_outside_the_list_is_refused_before_anything_else_is_read(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `admit` asks anything of a path it has not found under a listed
    directory: whether it is a directory, what its `.git` is, where Loom's data is."""
    home, _src = host
    outside = _checkout(home / "elsewhere" / "repo")

    def _asked(*args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(f"asked of a path outside the list: {args}")

    lstat = os.lstat

    def _lstat(path: Any, **kwargs: Any) -> Any:
        # resolving the path stats each of its folders; nothing inside it is asked for
        if str(path).startswith(f"{outside}/"):
            _asked(path)
        return lstat(path, **kwargs)

    with monkeypatch.context() as patched:
        for name in ("mount_refusal", "in_data"):
            patched.setattr(sandbox, name, _asked)
        for name in ("lexists", "isdir"):
            patched.setattr(os.path, name, _asked)
        patched.setattr(os, "lstat", _lstat)
        patched.setattr(os, "open", _asked)
        refusal = _refusal(outside)
    assert refusal == local_paths.NOT_LISTED


@pytest.mark.parametrize("path", ["src/repo", "./repo", "~/src/repo", "", "/srv/a\nb"])
def test_a_path_that_is_not_absolute_or_holds_a_control_character_is_not_resolved(
    host: Any, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """Fails when `admit` resolves a path that is relative (against the server's
    working directory) or that holds a control character: `server_path` refuses both
    first, and `admit` does not depend on its caller for it."""
    with _no_disk(monkeypatch):
        refusal = _refusal(path)
    assert refusal == local_paths.NOT_LISTED


def test_a_missing_path_and_a_file_under_a_listed_directory_are_named(host: Any) -> None:
    """Fails when a path under a listed directory that is not there, or that is a
    file, is not told so: the one user asked about a directory they listed."""
    _home, src = host
    (src / "notes.txt").write_text("x")
    assert _refusal(src / "absent") == f"{src}/absent does not exist"
    assert _refusal(src / "notes.txt") == f"{src}/notes.txt is not a directory"


def test_a_check_the_server_may_not_make_refuses_the_path(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a check `admit` cannot make (a listed directory under one the server
    may not search, a disk that answers an error) ends the call as an error of the
    server, or when the refusal shows the path the error names: it need not be the one
    the caller sent."""
    _home, src = host
    repo = _checkout(src / "repo")
    answers = {
        PermissionError(13, "Permission denied", "/elsewhere/private"): (
            f"{repo} cannot be checked: the server has no permission to look at it or at a "
            "directory above it"
        ),
        OSError(5, "Input/output error", "/elsewhere/private"): (
            f"{repo} cannot be read by the server (OSError)"
        ),
    }
    for error, answer in answers.items():

        def _failed(*_args: Any, _error: OSError = error, **_kwargs: Any) -> Any:
            raise _error

        with monkeypatch.context() as patched:
            patched.setattr(sandbox, "mount_refusal", _failed)
            refusal = _refusal(repo)
        assert refusal == answer


def test_a_directory_the_server_may_not_search_is_told_so(host: Any) -> None:
    """Fails when a path the server has no permission to look at is answered as a
    missing one or as no repository: a checkout under a directory it may not search,
    that directory itself, and a checkout whose own mode forbids the look at its
    `.git`. The answer shows the path as written and nothing of the error."""
    if os.geteuid() == 0:
        pytest.skip("root searches every directory, so no look is refused")
    _home, src = host
    locked = src / "locked"
    repo = _checkout(locked / "repo")
    closed = _checkout(src / "closed")
    locked.chmod(0)
    closed.chmod(0)
    try:
        refusals = [_refusal(repo), _refusal(locked), _refusal(closed)]
    finally:
        locked.chmod(0o755)
        closed.chmod(0o755)
    said = (
        "cannot be checked: the server has no permission to look at it or at a directory above it"
    )
    assert refusals == [f"{repo} {said}", f"{locked} {said}", f"{closed} {said}"]


def test_a_link_that_leads_back_to_itself_is_refused(host: Any) -> None:
    """Fails when a path whose links never end (two links that name each other, a link
    to itself, a path through one) ends the call as an error of the server: the checks
    after the resolution follow a link, and on such a one without end. A link whose
    target is not there is a missing path, and a loop outside the listed directories,
    named itself or through a link under one, is the one sentence for a path outside
    them."""
    home, src = host
    for name, target in (("a", "b"), ("b", "a"), ("self", "self"), ("dangling", "nowhere")):
        (src / name).symlink_to(src / target)
    said = (
        "cannot be resolved: one of its symlinks leads back to itself, or changed while it was read"
    )
    for path in (src / "a", src / "self", src / "a" / "repo"):
        assert _refusal(path) == f"{path} {said}"
    assert _refusal(src / "dangling") == f"{src}/dangling does not exist"
    outside = home.parent / "outside"
    outside.mkdir()
    (outside / "x").symlink_to(outside / "y")
    (outside / "y").symlink_to(outside / "x")
    (src / "out").symlink_to(outside / "x")
    assert _refusal(outside / "x") == local_paths.NOT_LISTED
    assert _refusal(src / "out") == local_paths.NOT_LISTED


def test_a_listed_home_directory_or_one_above_it_admits_nothing(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a path is admitted under a listed directory that is the server's HOME
    or above it: no repository job mounts that directory, so the clone would fail later
    with no reason. Listing a directory below it beside it admits what that one holds."""
    home, src = host
    repo = _checkout(src / "repo")
    for listed in (home, home.parent, "/"):
        _list(monkeypatch, listed)
        assert _refusal(repo) == (
            f"{listed} is the server's home directory or a directory above it, which no "
            "repository job mounts; list a directory below it in LOOM_CODE_LOCAL_ROOTS"
        )
        # the directory's sentence comes first: a path that is not there gets it too
        assert _refusal(src / "absent").startswith(f"{listed} is the server's home directory")
    _list(monkeypatch, home, "~/src")
    assert local_paths.admit(str(repo)) == (path_repo_name(str(repo)), str(repo))


def test_a_listed_system_path_admits_nothing(host: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a path under a listed system path is admitted: every job sees the
    host's system paths as its own system, never as a repository's directory."""
    _list(monkeypatch, "/usr")
    assert _refusal("/usr/share") == (
        "/usr is a system path, which no repository job mounts as a repository's directory; "
        "list another directory in LOOM_CODE_LOCAL_ROOTS"
    )


def test_a_path_inside_loom_s_data_is_refused(host: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a mirror or a checkout Loom keeps, or the directory that holds them,
    is admitted under a listed directory above it: an entry would index Loom's own copy
    of another repository."""
    home, _src = host
    data = home.parent / "data"
    mirror = data / "repos" / "acme" / "widgets.git"
    (mirror / "objects").mkdir(parents=True)
    (mirror / "HEAD").write_text("ref: refs/heads/main\n")
    checkout = _checkout(data / "checkouts" / "acme" / "widgets")
    _list(monkeypatch, data)
    for path in (mirror, checkout, data / "repos", data / "repos" / "absent"):
        assert _refusal(path) == f"{path} is inside Loom's data directory"
    # beside the data, under the same listed directory, a repository is one
    beside = _checkout(data / "beside")
    assert local_paths.admit(str(beside))[1] == str(beside)


def test_a_path_under_the_var_of_a_listed_directory_is_refused(host: Any) -> None:
    """Fails when a repository under `<listed directory>/var` is admitted: every job
    hides that directory, so its clone would find nothing. A directory whose name only
    starts with `var` is not hidden."""
    _home, src = host
    hidden = _checkout(src / "var" / "repo")
    _checkout(src / "var")
    for path in (hidden, src / "var", src / "var" / "absent"):
        assert _refusal(path) == f"{path} is under {src}/var, which repository jobs cannot read"
    shown = _checkout(src / "variant" / "repo")
    assert local_paths.admit(str(shown))[1] == str(shown)


def test_a_directory_that_holds_no_repository_is_refused(host: Any) -> None:
    """Fails when a directory with no `.git` that is no bare repository either is
    admitted: an empty one, one with a `HEAD` and no `objects`, one whose `HEAD` is a
    directory, or one whose `.git` is neither a directory, a file nor a link."""
    _home, src = host
    plain = src / "plain"
    plain.mkdir()
    head_only = src / "head-only"
    head_only.mkdir()
    (head_only / "HEAD").write_text("ref: refs/heads/main\n")
    head_dir = src / "head-dir"
    (head_dir / "HEAD").mkdir(parents=True)
    (head_dir / "objects").mkdir()
    pipe = src / "pipe"
    pipe.mkdir()
    os.mkfifo(pipe / ".git")
    for path in (plain, head_only, head_dir, pipe):
        assert _refusal(path) == f"{path} is not a git repository"


def test_a_linked_worktree_is_told_its_main_repository(host: Any) -> None:
    """Fails when a linked worktree, as `git worktree add` writes one, is admitted (its
    objects are in the main repository, which a job may not see) or is refused without
    the main repository's path, which is what to add."""
    _home, src = host
    main = src / "main"
    main.mkdir()
    git(main, "init", "-q", "-b", "main")
    git(main, "commit", "-q", "--allow-empty", "-m", "initial")
    git(main, "worktree", "add", "-q", "-b", "side", str(src / "side"))
    assert (src / "side" / ".git").is_file()
    assert _refusal(src / "side") == (
        f"{src}/side is a linked worktree; add its main repository {main} instead"
    )
    assert local_paths.admit(str(main))[1] == str(main)


def test_a_worktree_whose_gitdir_is_relative_names_its_main_repository_absolute(
    host: Any,
) -> None:
    """Fails when the main repository of a worktree whose `.git` file holds a relative
    `gitdir:` is named relative, or against another directory than the worktree."""
    _home, src = host
    side = src / "team" / "side"
    side.mkdir(parents=True)
    (side / ".git").write_text("gitdir: ../../main/.git/worktrees/side\n")
    assert _refusal(side) == (
        f"{side} is a linked worktree; add its main repository {src}/main instead"
    )


@pytest.mark.parametrize(
    "content",
    [
        "gitdir: ../.git/modules/sub\n",  # a submodule
        "gitdir: /elsewhere/repo.git\n",  # `git init --separate-git-dir`
        "not a gitdir line\n",
        "",
        "gitdir: /x\x1b[31m/.git/worktrees/side\n",  # a control character in the line
        "\ngitdir: /x/.git/worktrees/side\n",  # not on the first line
        b"\xff\xfe gitdir: /x/.git/worktrees/side\n",
    ],
)
def test_any_other_git_file_is_refused_without_its_content(host: Any, content: str | bytes) -> None:
    """Fails when a directory whose `.git` is a file that is no linked worktree's is
    admitted, or when the refusal shows any of the file's content: a submodule, a
    separate git directory, a line that is none, and a worktree line that holds a
    control character or is not the first."""
    _home, src = host
    sub = src / "sub"
    sub.mkdir()
    if isinstance(content, bytes):
        (sub / ".git").write_bytes(content)
    else:
        (sub / ".git").write_text(content)
    assert _refusal(sub) == (
        f"{sub} keeps its git directory elsewhere (its .git is a file), which is not read; "
        "add the repository that holds it"
    )


def test_a_git_file_is_read_up_to_its_first_bytes(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when more of a `.git` file is read than the bound: a file of any size is
    answered from its start."""
    _home, src = host
    sub = src / "sub"
    sub.mkdir()
    (sub / ".git").write_text("gitdir: /x/.git/worktrees/side\n" + "x" * 1_000_000)
    read = os.read
    sizes: list[int] = []

    def _read(fd: int, size: int) -> bytes:
        sizes.append(size)
        return read(fd, size)

    monkeypatch.setattr(local_paths.os, "read", _read)
    assert _refusal(sub) == f"{sub} is a linked worktree; add its main repository /x instead"
    assert sizes == [4096]


def test_a_git_link_is_not_followed(host: Any) -> None:
    """Fails when a directory whose `.git` is a link is admitted, to a repository
    under the listed directory or to one outside it: the link is not read."""
    home, src = host
    inside = _checkout(src / "inside")
    outside = _checkout(home / "elsewhere" / "repo")
    for name, target in (("to-inside", inside), ("to-outside", outside), ("dangling", src / "x")):
        linked = src / name
        linked.mkdir()
        (linked / ".git").symlink_to(target / ".git")
        assert _refusal(linked) == (
            f"{linked}/.git is a link, which is not followed; add the repository it points to"
        )


def test_a_link_to_a_path_no_row_stores_is_refused(host: Any) -> None:
    """Fails when a path that resolves to one with a control character is admitted:
    the resolved path is what the row stores and what answers, logs and health text
    then show."""
    _home, src = host
    _checkout(src / "a\nb")
    (src / "plain").symlink_to(src / "a\nb")
    assert _refusal(src / "plain") == (
        f"{src}/plain leads, after its symlinks are resolved, to a path with a control "
        "character or a byte that is not UTF-8, which is not stored"
    )


# --- the rule every later clone and fetch asks ------------------------------------------


def _path_entry(path: Path | str, **fields: Any) -> Any:
    """The registry entry `code.repo.add` writes for the resolved path `path`."""
    name = path_repo_name(str(path))
    return repo_config(
        org="acme", namespace="code-widgets", repo=name, git_remote=str(path),
        git_branch="main", source="registry", **fields,
    )  # fmt: skip


@pytest.fixture
def local_server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """A single-user server only this machine reaches, with the sandbox, whose HOME is
    `<tmp>/home` and which lists the directory `<tmp>/work/src`: that directory. The
    entries of these cases sit under it and are not on the disk."""
    base = Path(os.path.realpath(tmp_path))
    src = base / "work" / "src"
    src.mkdir(parents=True)
    (base / "home").mkdir()
    monkeypatch.setenv("HOME", str(base / "home"))
    single_user.serve(monkeypatch)
    monkeypatch.setattr(sandbox, "_available", True)
    _list(monkeypatch, src)
    return src


def test_an_entry_added_by_path_is_read_where_its_rule_holds_and_its_path_is_never_read(
    local_server: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the rule refuses an entry on a single-user server only this machine
    reaches, with the sandbox and its directory listed, or when answering it resolves,
    stats or opens the entry's path: the rule looks at the listed directory and the
    server's home, and the path may be anything by then."""
    cfg = _path_entry(local_server / "widgets")
    assert local_paths.is_path_entry(cfg)
    with _no_disk(monkeypatch, under=cfg.git_remote):
        answers = (
            local_paths.path_entry_skip(cfg),
            compiler_tier.unsandboxed_skip(cfg, "code_ingest", git_only=True),
            bootstrap.network_refusal(cfg),
        )
    assert answers == ("", "", "")


def test_without_the_sandbox_an_entry_added_by_path_is_not_read(
    local_server: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a host without the sandbox clones or fetches an entry added by path,
    with LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED on too: a plain process is confined by
    no mount, so it would read wherever the path leads by then."""
    cfg = _path_entry(local_server / "widgets")
    monkeypatch.setattr(sandbox, "_available", False)
    for waived in (False, True):
        monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", waived)
        assert local_paths.path_entry_skip(cfg) == local_paths.SANDBOX_SKIP
        assert bootstrap.network_refusal(cfg) == local_paths.SANDBOX_SKIP
    assert local_paths.SANDBOX_SKIP == (
        "repository added by path, no clone or fetch without the sandbox"
    )


@pytest.mark.parametrize("posture", single_user.NOT_LOCAL)
def test_an_entry_added_by_path_is_not_read_once_the_server_is_not_one_user_s(
    local_server: Path, monkeypatch: pytest.MonkeyPatch, posture: str
) -> None:
    """Fails when an entry added by path is cloned or fetched after sign-in is turned
    on, or after the server is bound, published or proxied beyond this machine: the
    path was one user's to name, on a server only they reached."""
    cfg = _path_entry(local_server / "widgets")
    single_user.serve(monkeypatch, **single_user.NOT_LOCAL[posture])
    assert local_paths.path_entry_skip(cfg) == local_paths.SINGLE_USER_SKIP
    assert local_paths.SINGLE_USER_SKIP == (
        "repository added by path, no clone or fetch unless the server is single-user and "
        "only this machine reaches it"
    )


def test_an_entry_added_by_path_is_not_read_on_a_server_launched_on_every_address(
    local_server: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the rule reads the settings alone: the launcher's listen address
    opens the server to other machines too."""
    monkeypatch.setenv("LOOM_LISTEN_HOST", "0.0.0.0")
    cfg = _path_entry(local_server / "widgets")
    assert local_paths.path_entry_skip(cfg) == local_paths.SINGLE_USER_SKIP


def test_an_entry_whose_directory_left_the_list_is_not_read(
    local_server: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an entry added by path is still cloned or fetched after its
    directory is taken off LOOM_CODE_LOCAL_ROOTS, or after the list is emptied: the
    list is what the operator allows to be read, at every read."""
    cfg = _path_entry(local_server / "widgets")
    work = local_server.parent
    (work / "other").mkdir()
    for listed in ((), (work / "other",), (local_server / "widgets" / "deeper",)):
        _list(monkeypatch, *listed)
        assert local_paths.path_entry_skip(cfg) == local_paths.ROOT_SKIP, listed
    assert local_paths.ROOT_SKIP == (
        "repository added by path, no clone or fetch: its path is not under a directory "
        "LOOM_CODE_LOCAL_ROOTS lists that a repository job mounts"
    )
    _list(monkeypatch, work)
    assert local_paths.path_entry_skip(cfg) == ""


def test_the_rule_names_its_first_reason(
    local_server: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the order of the reasons changes: the sandbox, then the server, then
    the list. An operator fixes them in that order."""
    cfg = _path_entry(local_server / "widgets")
    _list(monkeypatch)
    single_user.serve(monkeypatch, **single_user.NOT_LOCAL["sign-in on"])
    assert local_paths.path_entry_skip(cfg) == local_paths.SINGLE_USER_SKIP
    monkeypatch.setattr(sandbox, "_available", False)
    assert local_paths.path_entry_skip(cfg) == local_paths.SANDBOX_SKIP


def test_no_skip_sentence_holds_a_path(local_server: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a reason the rule answers shows the entry's path or its name: a reason
    reaches pass notes and health text, which other principals read once sign-in is
    on."""
    cfg = _path_entry(local_server / "private-name")
    reasons = []
    with monkeypatch.context() as stopped:
        stopped.setattr(sandbox, "_available", False)
        reasons.append(local_paths.path_entry_skip(cfg))
    with monkeypatch.context() as stopped:
        single_user.serve(stopped, **single_user.NOT_LOCAL["sign-in on"])
        reasons.append(local_paths.path_entry_skip(cfg))
    with monkeypatch.context() as stopped:
        _list(stopped, "/work/other")
        reasons.append(local_paths.path_entry_skip(cfg))
    with monkeypatch.context() as stopped:
        _list(stopped, "/")
        reasons.append(local_paths.path_entry_skip(cfg))
    assert len(set(reasons)) == 3 and all(reasons)
    for reason in reasons:
        assert "private-name" not in reason and "/work" not in reason and cfg.repo not in reason
        assert str(local_server.parent.parent) not in reason


# Registry entries with a local remote that no caller named a path for, and an operator's
# entry over a path: a branch `code.repo.add_branch` wrote from an operator entry keeps
# that entry's name, whatever it is.
_NOT_ADDED_BY_PATH = {
    "a-branch-of-an-operator-entry": {"repo": "acme/widgets", "source": "registry"},
    "named-by-host": {"repo": "git.example.com/team/widgets", "source": "registry"},
    "named-local-with-no-hash": {"repo": "local/widgets", "source": "registry"},
    "an-operator-entry": {"repo": "acme/widgets", "source": "config"},
    "an-operator-entry-named-as-a-path-entry": {
        "repo": path_repo_name("/work/src/widgets"),
        "source": "config",
    },
}


@pytest.mark.parametrize("fields", _NOT_ADDED_BY_PATH.values(), ids=_NOT_ADDED_BY_PATH)
def test_any_other_entry_over_a_path_runs_as_before(
    monkeypatch: pytest.MonkeyPatch, fields: dict[str, str]
) -> None:
    """Fails when the rule of an entry added by path reaches another entry whose remote
    is a path: with sign-in on and no directory listed it is cloned and fetched with the
    sandbox, and without it as a plain process, a registry entry's build excepted, as
    before a path could be added. Its job mounts the path itself."""
    cfg = repo_config(
        org="acme", namespace="code-widgets", git_remote="/work/src/widgets", git_branch="main",
        **fields,
    )  # fmt: skip
    single_user.serve(monkeypatch, **single_user.NOT_LOCAL["sign-in on"])
    _list(monkeypatch)
    assert not local_paths.is_path_entry(cfg)
    for available in (True, False):
        monkeypatch.setattr(sandbox, "_available", available)
        assert local_paths.path_entry_skip(cfg) == ""
        assert compiler_tier.unsandboxed_skip(cfg, "code_ingest", git_only=True) == ""
        assert compiler_tier.unsandboxed_skip(cfg, "code_scip_go_delta") == ""
        assert bootstrap.network_refusal(cfg) == ""
    build = compiler_tier.unsandboxed_skip(cfg, "code_scip_delta", runs_repo_code=True)
    assert build == (compiler_tier.UNSANDBOXED_SKIP if fields["source"] == "registry" else "")
    assert gitrepo.remote_access(cfg.git_remote) == {"readonly": [Path("/work/src/widgets")]}


def test_an_entry_named_as_one_added_by_path_over_a_network_remote_is_none() -> None:
    """Fails when the name alone makes an entry one added by path: the rule is for a
    remote that is a path on the server."""
    name = path_repo_name("/work/src/widgets")
    cfg = repo_config(
        repo=name, git_remote="https://git.example/acme/widgets.git", source="registry"
    )
    assert not local_paths.is_path_entry(cfg)


_NOT_MOUNTED = ("home", "above-home", "every-path", "system", "not-there")


@pytest.mark.parametrize("listed", _NOT_MOUNTED)
def test_an_entry_under_a_listed_directory_no_job_mounts_is_not_read(
    host: Any, monkeypatch: pytest.MonkeyPatch, listed: str
) -> None:
    """Fails when an entry added by path is cloned or fetched while the listed
    directory that holds its path is one no job mounts: the server's home, a directory
    above it, `/`, a system path, a directory that is not there. Its job would mount
    the path itself, and nothing would confine the read once a link stands at the
    path. The entry's path is not looked at."""
    home, src = host
    single_user.serve(monkeypatch)
    monkeypatch.setattr(sandbox, "_available", True)
    assert local_paths.path_entry_skip(_path_entry(src / "widgets")) == ""
    gone = home.parent / "gone"
    directory, path = {
        "home": (home, src / "widgets"),
        "above-home": (home.parent, src / "widgets"),
        "every-path": (Path("/"), src / "widgets"),
        "system": (Path("/usr"), Path("/usr/share/widgets")),
        "not-there": (gone, gone / "widgets"),
    }[listed]
    cfg = _path_entry(path)
    _list(monkeypatch, directory)
    assert gitrepo.listed_root(cfg.git_remote) == str(directory)
    with _no_disk(monkeypatch, under=cfg.git_remote):
        answers = (
            gitrepo.mounted_root(cfg.git_remote),
            local_paths.path_entry_skip(cfg),
            compiler_tier.unsandboxed_skip(cfg, "code_ingest", git_only=True),
            bootstrap.network_refusal(cfg),
        )
    assert answers == ("", *[local_paths.ROOT_SKIP] * 3)


@pytest.mark.parametrize("listed", ["home", "every-path", "system"])
def test_an_operator_entry_under_a_listed_directory_no_job_mounts_is_read_at_its_path(
    host: Any, monkeypatch: pytest.MonkeyPatch, listed: str
) -> None:
    """Fails when listing a directory no job mounts stops the read of an operator's
    entry under it: its job mounts the path itself, as with no directory listed, in
    both spellings of the remote, and the rule of an entry added by path is not asked
    of it. Under a listed directory a job mounts, its job mounts that directory."""
    home, src = host
    single_user.serve(monkeypatch)
    monkeypatch.setattr(sandbox, "_available", True)
    directory, remote = {
        "home": (home, f"{home}/mirrors/widgets.git"),
        "every-path": (Path("/"), f"{home.parent}/srv/widgets.git"),
        "system": (Path("/usr"), "/usr/share/widgets.git"),
    }[listed]
    cfg = repo_config(
        org="acme", namespace="code-widgets", repo="acme/widgets", git_remote=remote,
        git_branch="main", source="config",
    )  # fmt: skip
    _list(monkeypatch, directory)
    assert gitrepo.listed_root(remote) == str(directory)
    for spelling in (remote, f"file://{remote}"):
        assert gitrepo.remote_access(spelling) == {"readonly": [Path(remote)]}
    assert local_paths.path_entry_skip(cfg) == ""
    assert compiler_tier.unsandboxed_skip(cfg, "code_ingest", git_only=True) == ""
    _list(monkeypatch, src)
    assert gitrepo.remote_access(f"{src}/mirror.git") == {"readonly": [src]}


# --- after sign-in is turned on ---------------------------------------------------------


@pytest.fixture
def signed_in(local_server: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    """An entry added by path while the server was one user's, on which sign-in has
    since been turned on. Its mirror is not on this host."""
    cfg = _path_entry(local_server / "widgets", git_dir=str(tmp_path / "mirrors" / "widgets.git"))
    single_user.serve(monkeypatch, **single_user.NOT_LOCAL["sign-in on"])
    return cfg


def test_after_sign_in_the_ingest_pass_skips_the_entry_and_notes_why(signed_in: Any) -> None:
    """Fails when the ingest pass keeps an entry added by path after sign-in is turned
    on, or skips it without the reason on the pass note."""
    other = repo_config(
        org="acme", namespace="code-api", repo="acme/api", source="registry",
        git_remote="https://git.example/acme/api.git",
    )  # fmt: skip
    result = CodeIngestResult()
    assert ingest_pass._without_unsandboxed([signed_in, other], result) == [other]
    assert result.note == f"code-widgets: {local_paths.SINGLE_USER_SKIP}"


@pytest.mark.asyncio
async def test_after_sign_in_the_mirror_round_does_not_fetch_the_entry(
    signed_in: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a host's mirror round fetches an entry added by path after sign-in is
    turned on, or names it to be cloned for a read."""
    git_dir = signed_in.git_dir
    await asyncio.to_thread(os.makedirs, git_dir)

    async def _fetch(*args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(f"the mirror round fetched: {args}")

    for name in ("fetch_many", "fetch_pull_heads", "fetch", "local_branch_shas"):
        monkeypatch.setattr(gitrepo, name, _fetch)
    monkeypatch.setattr(settings, "code_mirror_fetch_interval_s", 0.0)
    await mirrors._fetch_round(git_dir, [signed_in])
    assert mirrors._absent_reason(signed_in) == local_paths.SINGLE_USER_SKIP
    assert not mirrors.clones_here(signed_in) and not bootstrap.fetches_into(signed_in)


@pytest.mark.asyncio
async def test_after_sign_in_a_read_does_not_clone_the_entry(
    signed_in: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a history read on a host without the mirror clones an entry added by
    path after sign-in is turned on: `mirror_ready` answers False and starts no job."""

    async def _job(*args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(f"a mirror job was started: {args}")

    monkeypatch.setattr(settings, "git_history", "local")
    monkeypatch.setattr(settings, "code_history_clone_on_read", True)
    monkeypatch.setattr(bootstrap, "mirror_job", _job)
    assert bootstrap.history_enabled()
    assert await bootstrap.mirror_ready(signed_in) is False


# --- the `loom code` commands -----------------------------------------------------------


def _command(monkeypatch: pytest.MonkeyPatch, cfg: Any) -> list[str]:
    """`loom code` commands addressed to `cfg`, with every clone and fetch failing the
    test and the store out of reach. Returns the steps a command reached past its
    entry."""
    from server.cli import code_backfill, code_maintenance
    from server.core import ch as ch_mod

    reached: list[str] = []

    async def _remote(*args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(f"the remote was read: {args}")

    async def _connect(*_args: Any, **_kwargs: Any) -> None:
        reached.append("connect")

    monkeypatch.setattr(code_maintenance, "_repo_cfg", lambda _args: cfg)
    monkeypatch.setattr(bootstrap, "clone_mirror", _remote)
    monkeypatch.setattr(gitrepo, "fetch", _remote)
    monkeypatch.setattr(code_maintenance, "connect_declared", _connect)
    monkeypatch.setattr(code_maintenance, "connect_code_plane", _connect)
    monkeypatch.setattr(code_backfill, "connect_code_plane", _connect)
    monkeypatch.setattr(ch_mod, "get_client", lambda: None)
    return reached


def test_init_reconcile_and_backfill_exit_with_the_reason(
    signed_in: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `loom code init` clones, or `loom code reconcile` or `loom code
    backfill` fetches, an entry added by path whose rule does not hold: each exits with
    the entry and the reason, having read nothing of the remote."""
    from server.cli import code_backfill, code_maintenance

    _command(monkeypatch, signed_in)
    said = f"acme/code-widgets: {local_paths.SINGLE_USER_SKIP}"
    with pytest.raises(SystemExit) as init:
        asyncio.run(code_maintenance._init(argparse.Namespace()))
    assert str(init.value) == said
    with pytest.raises(SystemExit) as reconcile:
        asyncio.run(code_maintenance._reconcile(argparse.Namespace(heal=False, no_fetch=False)))
    assert str(reconcile.value) == said
    with pytest.raises(SystemExit) as backfill:
        asyncio.run(
            code_backfill._backfill_head(signed_in.git_dir, signed_in, argparse.Namespace())
        )
    assert str(backfill.value) == said


def test_a_command_that_reads_the_mirror_alone_does_not_ask(
    signed_in: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a command that reads only the mirror Loom already holds exits for an
    entry added by path: `loom code repack`, `reconcile --no-fetch` and a backfill
    pinned to a commit reach their first step past the entry."""
    from server.cli import code_backfill, code_maintenance
    from server.code.store import index as code_index

    reached = _command(monkeypatch, signed_in)

    class _PastTheEntry(Exception):
        pass

    def _store(*_args: Any, **_kwargs: Any) -> Any:
        raise _PastTheEntry

    async def _resolved(git_dir: str, commit: str) -> str:
        return f"{git_dir}@{commit}"

    async def _head(*_args: Any, **_kwargs: Any) -> str:
        raise _PastTheEntry

    monkeypatch.setattr(code_index, "CodeRepo", _store)
    monkeypatch.setattr(code_maintenance, "_identity", lambda _args: ("acme", "code-widgets"))
    monkeypatch.setattr(gitrepo, "resolve_commit", _resolved)
    with pytest.raises(_PastTheEntry):
        asyncio.run(code_maintenance._repack(argparse.Namespace()))
    # `reconcile --no-fetch` reads the mirror's head where it would have fetched.
    monkeypatch.setattr(code_index, "CodeRepo", lambda: None)
    monkeypatch.setattr(gitrepo, "head_sha", _head)
    with pytest.raises(_PastTheEntry):
        asyncio.run(code_maintenance._reconcile(argparse.Namespace(heal=False, no_fetch=True)))
    assert reached == ["connect", "connect"]
    pinned = argparse.Namespace(commit="abc123")
    head = asyncio.run(code_backfill._backfill_head(signed_in.git_dir, signed_in, pinned))
    assert head == f"{signed_in.git_dir}@abc123"


def test_the_commands_run_an_entry_whose_rule_holds(
    local_server: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when a `loom code` command exits for an entry added by path on a
    single-user server only this machine reaches, with the sandbox and its directory
    listed: `init` reaches the clone."""
    from server.cli import code_maintenance

    cfg = _path_entry(local_server / "widgets", git_dir=str(tmp_path / "mirrors" / "widgets.git"))
    _command(monkeypatch, cfg)
    cloned: list[Any] = []

    async def _clone(entry: Any) -> str:
        cloned.append(entry)
        return "clone failed: stopped here"

    monkeypatch.setattr(bootstrap, "clone_mirror", _clone)
    assert asyncio.run(code_maintenance._init(argparse.Namespace())) == 1
    assert cloned == [cfg]


def test_scip_full_notes_which_rule_skipped_an_entry(
    signed_in: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `loom code scip-full` notes the skip of an entry added by path as one
    for a missing sandbox: this host has the sandbox, and the note's `skipped` says
    which rule stopped the run. An entry skipped for the missing sandbox keeps its
    note."""
    from server.cli import code_scip
    from server.code.store import index as code_index

    class _Store:
        async def get_state(self, _org: str, _namespace: str, _key: str) -> str:
            return "a" * 40

    noted: list[dict[str, Any]] = []
    paths = (Path("/checkout"), Path("/bare"), Path("/scip-clang"), [])
    monkeypatch.setattr(code_index, "CodeRepo", _Store)
    monkeypatch.setattr(code_scip, "_scip_full_paths", lambda _args, _cfg: paths)
    monkeypatch.setattr(code_scip, "_note", lambda **counters: noted.append(counters))
    args = argparse.Namespace(apply_delta="")
    assert asyncio.run(code_scip._scip_full_locked(args, "acme", "code-widgets", signed_in)) == 0
    assert noted == [{"skipped": "path_entry", "reason": local_paths.SINGLE_USER_SKIP}]
    network = repo_config(
        org="acme", namespace="code-api", repo="acme/api", source="registry",
        git_remote="https://git.example/acme/api.git",
    )  # fmt: skip
    monkeypatch.setattr(sandbox, "_available", False)
    assert asyncio.run(code_scip._scip_full_locked(args, "acme", "code-api", network)) == 0
    assert noted[1:] == [{"skipped": "unsandboxed", "reason": compiler_tier.UNSANDBOXED_SKIP}]
