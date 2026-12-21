"""A repository added by its path on the server's disk.

On a single-user server that only this machine reaches, the one user names a path to
`code.repo.add` and `code.repo.remote_branches`, under a directory
LOOM_CODE_LOCAL_ROOTS lists. `admit` says whether a path is one Loom reads and names its
entry; `path_entry_skip` is the rule every later clone and fetch of that entry asks.

What confines a read is the mount, not these checks: a job that reads an entry added by
path mounts the listed directory that holds it read-only (`gitrepo.remote_access`), so
whatever the path has become by the time the job starts, the job reads nothing outside
the listed directory but what every repository job mounts (the host's system paths,
the server's Python, the toolchains on its PATH). The checks give the caller the reason
before a job is spent.
"""

from __future__ import annotations

import errno
import os
import stat
from pathlib import Path
from typing import Any

from server.auth.single_user import reachable_only_locally
from server.code.app.index import sandbox
from server.code.app.index.gitrepo import is_local_remote, listed_root, mounted_root
from server.code.domain.index.remote import is_path_repo, path_repo_name, storable_path
from server.settings import settings

# What `path_entry_skip` answers. Each is a fixed sentence that holds no path: a skip
# reason reaches pass notes, which other principals read once sign-in is on.
SANDBOX_SKIP = "repository added by path, no clone or fetch without the sandbox"
SINGLE_USER_SKIP = (
    "repository added by path, no clone or fetch unless the server is single-user and "
    "only this machine reaches it"
)
ROOT_SKIP = (
    "repository added by path, no clone or fetch: its path is not under a directory "
    "LOOM_CODE_LOCAL_ROOTS lists that a repository job mounts"
)
# The reasons the rule gives, for a caller that tells them from another skip.
PATH_ENTRY_SKIPS = (SANDBOX_SKIP, SINGLE_USER_SKIP, ROOT_SKIP)
# What `code.repo.add_branch` answers a caller that is not the one user, on a server
# where the entry's rule holds.
NOT_THE_USER = (
    "repository added by path, a branch of it is added only by a call without a token "
    "over HTTP from this machine"
)

# One sentence for every path that resolves to outside the listed directories, whether
# it is there or not, one a link leads out of them included: the answer does not say
# what is on the disk there.
NOT_LISTED = (
    "the path is not under a directory LOOM_CODE_LOCAL_ROOTS lists, after its symlinks are resolved"
)
# The most of a `.git` file that is read: a worktree's holds one short line.
_GIT_FILE_BYTES = 4096
_WORKTREES = "/.git/worktrees/"
# The errors that say a path is not there: a missing name, or a file where one of its
# directories should be.
_NOT_THERE = (FileNotFoundError, NotADirectoryError)


def admit(path: str) -> tuple[str, str]:
    """(the entry's name, the path with its links resolved) for the absolute path `path`
    when Loom reads the repository there, else ValueError with the reason. The resolved
    path is what the entry stores, a job mounts under and git is given, so the three
    name one text. It reads the disk: call it in a thread.

    In order: the resolved path is a listed directory or under one (`NOT_LISTED`
    otherwise, with nothing else read); it holds nothing a stored path may not; the
    listed directory is one a job mounts; the path's links end (`_link_refusal`); the
    path is outside Loom's data and outside the listed directory's `var/`, which every
    job hides; it is a directory; it holds a repository of its own (`_git_refusal`). A
    check the server has no permission to make refuses the path in a sentence of its
    own, which shows the path as the caller wrote it and nothing of the error."""
    if not path.startswith("/") or not storable_path(path):
        raise ValueError(NOT_LISTED)
    resolved = os.path.realpath(path)
    root = listed_root(resolved)
    if not root:
        raise ValueError(NOT_LISTED)
    if not storable_path(resolved):
        raise ValueError(
            f"{path} leads, after its symlinks are resolved, to a path with a control "
            "character or a byte that is not UTF-8, which is not stored"
        )
    try:
        refusal = (
            _root_refusal(root)
            or _link_refusal(path, resolved)
            or _place_refusal(path, resolved, root)
            or _git_refusal(path, resolved)
        )
    except PermissionError:
        refusal = (
            f"{path} cannot be checked: the server has no permission to look at it or at "
            "a directory above it"
        )
    except OSError as e:
        # The kind alone: the error's text names a path, which need not be the one the
        # caller sent.
        refusal = f"{path} cannot be read by the server ({type(e).__name__})"
    if refusal:
        raise ValueError(refusal)
    return path_repo_name(resolved), resolved


def _root_refusal(root: str) -> str:
    """Why no job mounts the listed directory `root`, '' when one does. A directory
    that is not there is left to the path's own sentence."""
    why = sandbox.mount_refusal(Path(root))
    if why == "home":
        return (
            f"{root} is the server's home directory or a directory above it, which no "
            "repository job mounts; list a directory below it in LOOM_CODE_LOCAL_ROOTS"
        )
    if why == "system":
        return (
            f"{root} is a system path, which no repository job mounts as a repository's "
            "directory; list another directory in LOOM_CODE_LOCAL_ROOTS"
        )
    return ""


def _link_refusal(path: str, resolved: str) -> str:
    """Why `resolved` is not where the links of `path` end, '' when it is. A link that
    leads back to itself leaves the first resolution standing at a link, which the
    checks after this one would follow without end. So the path is resolved once more,
    strictly: refused where that meets such a link or gives another path, '' where a
    part of it is not there (`_place_refusal` names that)."""
    try:
        if os.path.realpath(resolved, strict=True) == resolved:
            return ""
    except _NOT_THERE:
        return ""
    except OSError as e:
        if e.errno != errno.ELOOP:
            raise
    return (
        f"{path} cannot be resolved: one of its symlinks leads back to itself, or changed "
        "while it was read"
    )


def _mode(path: str) -> int | None:
    """The mode of what is at `path`, links not followed, None where nothing is. Only
    an error that says the name is not there gives None: a name the server may not look
    at is no missing one, and that error is raised."""
    try:
        return os.lstat(path).st_mode
    except _NOT_THERE:
        return None


def _place_refusal(path: str, resolved: str, root: str) -> str:
    """Why a job that mounts `root` cannot read a directory at `resolved`, '' when it
    can: inside Loom's data, under the `var/` every job hides in a directory it mounts
    read-only (`sandbox._protected_paths`), not there, or no directory."""
    if sandbox.in_data(Path(resolved)):
        return f"{path} is inside Loom's data directory"
    var = root.rstrip("/") + "/var"
    if resolved == var or resolved.startswith(var + "/"):
        return f"{path} is under {var}, which repository jobs cannot read"
    mode = _mode(resolved)
    if mode is None:
        return f"{path} does not exist"
    if not stat.S_ISDIR(mode):
        return f"{path} is not a directory"
    return ""


def _git_refusal(path: str, resolved: str) -> str:
    """Why the directory `resolved` holds no repository of its own, '' when it does: a
    `.git` directory, or with no `.git` a bare repository (a `HEAD` file and an
    `objects` directory). A `.git` that is a file keeps the git directory elsewhere,
    which a job that mounts the listed directory may not see: a linked worktree is told
    its main repository, any other is refused. A `.git` that is a link is not
    followed."""
    mode = _mode(os.path.join(resolved, ".git"))
    if mode is None:
        bare = _is(stat.S_ISREG, resolved, "HEAD") and _is(stat.S_ISDIR, resolved, "objects")
        return "" if bare else f"{path} is not a git repository"
    if stat.S_ISDIR(mode):
        return ""
    if stat.S_ISLNK(mode):
        return f"{path}/.git is a link, which is not followed; add the repository it points to"
    if not stat.S_ISREG(mode):
        return f"{path} is not a git repository"
    return _git_file_refusal(path, resolved)


def _is(kind: Any, directory: str, name: str) -> bool:
    """Whether `name` in `directory` is of `kind` (a `stat.S_IS*` test), links not
    followed. False for a name that is not there."""
    mode = _mode(os.path.join(directory, name))
    return mode is not None and bool(kind(mode))


def _git_file_refusal(path: str, resolved: str) -> str:
    """The refusal of a directory whose `.git` is a file. The file is opened without
    following a link and without waiting on a pipe put in its place, checked to be a
    regular file, and at most `_GIT_FILE_BYTES` of it are read. A `gitdir:` line that
    names a directory under some `.git/worktrees/` is a linked worktree's: the sentence
    names the main repository, the text before it made absolute against the worktree.
    A line with a control character names no path the sentence shows."""
    elsewhere = (
        f"{path} keeps its git directory elsewhere (its .git is a file), which is not "
        "read; add the repository that holds it"
    )
    try:
        fd = os.open(os.path.join(resolved, ".git"), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except PermissionError:
        raise
    except OSError as e:
        if e.errno == errno.ELOOP:
            return f"{path}/.git is a link, which is not followed; add the repository it points to"
        return f"{path} is not a git repository"
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return f"{path} is not a git repository"
        text = os.read(fd, _GIT_FILE_BYTES).decode("utf-8", "replace")
    except OSError:
        return f"{path} is not a git repository"
    finally:
        os.close(fd)
    line = text.split("\n", 1)[0].strip()
    if not line.startswith("gitdir:") or _WORKTREES not in line or not storable_path(line):
        return elsewhere
    main = line.removeprefix("gitdir:").strip().partition(_WORKTREES)[0]
    main = os.path.normpath(os.path.join(resolved, main))
    return f"{path} is a linked worktree; add its main repository {main} instead"


def is_path_entry(cfg: Any) -> bool:
    """Whether `cfg` is an entry added by path: a registry entry with a local remote
    whose name is one `path_repo_name` gives. The name tells it from the other registry
    entries with a local remote, which no caller named a path for: a branch added to an
    operator entry over a path keeps that entry's name. A branch of an entry added by
    path copies its name and its remote, so it is one too."""
    return cfg.source == "registry" and is_local_remote(cfg.git_remote) and is_path_repo(cfg.repo)


def path_entry_skip(cfg: Any) -> str:
    """Why no job may clone or fetch `cfg` now, '' when one may and for every entry that
    is not added by path. An entry added by path is read only inside the sandbox, only
    on a single-user server that only this machine reaches, and only while its stored
    path is under a listed directory that a job mounts (`gitrepo.mounted_root`): with
    sign-in turned on, with the server opened to another machine, with the directory
    taken off the list or with a listed directory no job mounts above the path, its
    clone and every fetch stop. Under such a directory a job would mount the path
    itself, as it does for an operator's entry, and nothing would confine the read once
    the path is swapped for a link. The entry's path is compared as text and never
    read; the listed directory and the server's home are resolved, a few stats a caller
    on the event loop may spend. The settings and the launch environment decide the
    rest, so a `loom code` process answers as the server does."""
    if not is_path_entry(cfg):
        return ""
    if not sandbox.sandbox_available():
        return SANDBOX_SKIP
    single_user = settings.effective_identity_provider() == "single-user"
    if not (single_user and reachable_only_locally()):
        return SINGLE_USER_SKIP
    if not mounted_root(cfg.git_remote):
        return ROOT_SKIP
    return ""
