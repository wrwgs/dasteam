# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Git for the queue: its one git command (`git`), a repository's garbage collection by its owner
(`gc_auto`), and the tree of a Git checkout as it is (docs/scheduling.md, "Archive transfer";
docs/deployment.md, "Git server and checkouts").

`write_tree(top, tmp)` writes the tree the checkout at `top` would have if its working tree were
committed now: tracked changes, untracked files and deletions included, ignored files left out by
the checkout's own ignore rules. Submit's commit (`source.snapshot`) is made of it, and
`identity(workspace)` names a checkout's content by it: two trees with equal identities hold the
same sources, whether either is clean or not. It is the whole checkout's tree, not a part of it: a
build reads more than its own directory (a Lake package reads its path dependencies). Paths
outside the checkout (toolchains, another repository) are not in it.

The tree is written through a temporary index and a temporary object directory, with the
checkout's objects as alternates, so the checkout's index, `HEAD`, branch and object store are
never written. The temporary index starts as a copy of the checkout's own (`copy2`, keeping its
mtime: git's stat cache, so only changed files are read, and git's check of entries not older than
the index, "racily clean", which a copy dated now would hide). Stat data is compared by mtime,
size and mode only (`core.checkStat=minimal`): a host that reads the checkout over a network
filesystem sees other device and inode numbers, and would otherwise read every file again.

No identity (None and the reason) when the workspace is not in a Git checkout, `HEAD` has no
commit, the checkout holds a populated submodule (a gitlink whose directory holds files: its
content is not in the tree), or git fails. A gitlink whose directory is empty or absent (a
submodule never initialized) stays in the tree as it is: a checkout of the tree has the same
empty directory.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable, Mapping
from typing import TypeVar

_T = TypeVar("_T")

GITLINK_MODE = b"160000"
GITLINK_REASON = "the tree holds a populated submodule (gitlink)"

# A failed git transport call against the store server is retried only when git's message says the
# transport failed (the network, the connection, a brief store restart, HTTP 502/503/504): that may
# pass. A rejected ref, a denied access, an authentication failure, an HTTP 4xx refusal, and a local
# object error would fail again the same way, so they fail at once. The final verdicts are checked
# first because an authentication failure also ends the connection and a 4xx also says unable to
# access.
_FINAL_GIT_ERROR = re.compile(
    r"rejected|denied|already exists|non-fast-forward|fetch first|cannot lock ref|"
    r"not a valid object|bad object|missing object|does not appear to be a git repository|"
    r"unpack failed|corrupt|authentication failed|could not read username|"
    r"returned error: 4\d\d|\bhttp 4\d\d\b",
    re.I,
)
_TRANSIENT_GIT_ERROR = re.compile(
    r"empty reply from server|connection (reset|refused|closed|timed out)|failed to connect|"
    r"recv failure|timed out|could not resolve|name resolution|network is unreachable|"
    r"early eof|hung up unexpectedly|unexpected disconnect|broken pipe|rpc failed|"
    r"returned error: 50[234]|\bhttp 50[234]\b|ssh: connect to host|kex_exchange_identification|"
    r"could not read from remote repository|unable to access",
    re.I,
)
TRANSPORT_RETRY_DEADLINE_S = 60.0
_TRANSPORT_INITIAL_DELAY_S = 1.0
_TRANSPORT_MAX_DELAY_S = 8.0


class GitError(Exception):
    """A git command failed; the message carries its stderr."""


def is_transient_transport_error(message: str) -> bool:
    """Whether a git error message indicates a transient transport failure (connection drop, empty
    reply, refused/reset, HTTP 502/503/504) that may succeed after a brief store restart."""
    return not _FINAL_GIT_ERROR.search(message) and bool(_TRANSIENT_GIT_ERROR.search(message))


def retry_transport(fn: Callable[[], _T], *, deadline_s: float = TRANSPORT_RETRY_DEADLINE_S,
                    initial_delay_s: float = _TRANSPORT_INITIAL_DELAY_S,
                    max_delay_s: float = _TRANSPORT_MAX_DELAY_S) -> _T:
    """Run `fn()`, retrying `GitError` when `is_transient_transport_error` matches, with capped
    exponential backoff until `deadline_s` of retry time has elapsed."""
    started = time.monotonic()
    waited = 0.0
    delay = initial_delay_s
    while True:
        try:
            return fn()
        except GitError as e:
            if not is_transient_transport_error(str(e)):
                raise
            remaining = min(deadline_s - waited, deadline_s - (time.monotonic() - started))
            if remaining <= 0:
                raise
            pause = min(delay, remaining)
            time.sleep(pause)
            waited += pause
            delay = min(delay * 2.0, max_delay_s)


# The variable a worker hands its runner processes the store server's token in, for the git
# commands they run against an http(s) git server (`remote_env`); a shard's command never gets it
# (`runner.inherited_env`).
GIT_TOKEN_ENV = "DASTEAM_GIT_TOKEN"


def git_env(**extra: str) -> dict[str, str]:
    """The environment for a queue git command: the caller's without its `GIT_*` variables (a
    shard's or hook's `GIT_DIR` must not redirect the queue), no optional locks, never a prompt
    for credentials (a queue git command has no one to answer it), plus `extra`."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_OPTIONAL_LOCKS"] = "0"
    env["GIT_TERMINAL_PROMPT"] = "0"
    env.update(extra)
    return env


def remote_env(url: str, token: str | None) -> dict[str, str]:
    """What a queue git command that talks to the git server at `url` adds to its environment: for
    an http(s) URL (the store server's `/git/`, `daemon.gitserve`) with a `token`, the store's
    bearer token as an `http.<url>.extraHeader` of git's configuration given by environment
    (`GIT_CONFIG_COUNT`), sent to that URL only, and so in no argv, no repository's configuration,
    no URL and no message; nothing for another URL or without a token."""
    if not token or not url.startswith(("http://", "https://")):
        return {}
    return {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": f"http.{url}.extraHeader",
            "GIT_CONFIG_VALUE_0": f"Authorization: Bearer {token}"}


def git(*args: str, cwd: str | os.PathLike[str] | None = None, env: dict[str, str] | None = None,
        input: bytes | None = None, ok_codes: tuple[int, ...] = (0,)) -> bytes:
    """Run git with `args` (stdin `input`, else none); its stdout, or `GitError` with its stderr
    when it exits with a code not in `ok_codes`.
    No command starts git's automatic maintenance (`gc --auto`, `maintenance run --auto`): the
    owner of a repository runs it in the foreground (`gc_auto`)."""
    return _run(("-c", "maintenance.auto=false", "-c", "gc.auto=0", *args), cwd=cwd, env=env, input=input,
                ok_codes=ok_codes)[0]


def gc_auto(git_dir: str | os.PathLike[str]) -> str:
    """Git's automatic garbage collection of the repository `git_dir`, in the foreground
    (`gc --auto`, not detached): it packs and prunes only when the repository's own thresholds
    (`gc.auto`, `gc.autoPackLimit`) are passed, by git's default expiry. The one queue git command
    without `git`'s `gc.auto=0`, which would make it do nothing. Its caller is the repository's
    owner and decides what it runs under (`source.gc`, `CheckoutPool.gc`). Returns the run's log
    line: the repository, the outcome (`ok`, with git's warning if it gave one, or `failed` and
    why) and the elapsed time."""
    t0 = time.monotonic()
    try:
        _, err = _run(("-c", "maintenance.auto=false", "-c", "gc.autoDetach=false",
                       "--git-dir", os.fspath(git_dir), "gc", "--auto", "--quiet"))
        warning = os.fsdecode(err).strip().replace("\n", " ")[:400]
        outcome = f"ok ({warning})" if warning else "ok"
    except GitError as e:
        outcome = f"failed: {e}"
    return f"git gc --auto of {os.fspath(git_dir)}: {outcome} in {time.monotonic() - t0:.1f} s"


def _run(args: tuple[str, ...], *, cwd: str | os.PathLike[str] | None = None, env: dict[str, str] | None = None,
         input: bytes | None = None, ok_codes: tuple[int, ...] = (0,)) -> tuple[bytes, bytes]:
    """Run git with `args`; its stdout and stderr, or `GitError` with its stderr when it exits
    with a code not in `ok_codes`."""
    try:
        res = subprocess.run(["git", *args], cwd=cwd, env=env if env is not None else git_env(),
                             input=input, stdin=subprocess.DEVNULL if input is None else None,
                             capture_output=True, check=False)
    except OSError as e:
        raise GitError(f"git {_verb(args)}: {e}") from e
    if res.returncode not in ok_codes:
        detail = os.fsdecode(res.stderr).strip().replace("\n", " ")[:400]
        raise GitError(f"git {_verb(args)}: {detail or f'exit {res.returncode}'}")
    return res.stdout, res.stderr


def _verb(args: tuple[str, ...]) -> str:
    """The git subcommand of `args` (after the global options `-C`, `-c`, `--git-dir`)."""
    i = 0
    while i < len(args) and args[i].startswith("-"):
        i += 2 if args[i] in ("-C", "-c", "--git-dir") else 1
    return args[i] if i < len(args) else ""


def toplevel(workspace: str | os.PathLike[str]) -> tuple[str | None, str | None]:
    """The root of the Git checkout holding `workspace` (real path) when `HEAD` has a commit, else
    None and the reason."""
    try:
        top = os.path.realpath(git("-C", os.path.realpath(workspace), "rev-parse", "--show-toplevel").decode().strip())
    except GitError:
        return None, "the workspace is not in a Git checkout"
    try:
        git("-C", top, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    except GitError:
        return None, "HEAD has no commit"
    return top, None


def untracked(top: str) -> list[str]:
    """The untracked files of the checkout at `top` that its ignore rules do not exclude (relative
    paths; an embedded repository as its directory with a trailing `/`): the one walk of its
    directories a snapshot makes, as `git status` does."""
    return [os.fsdecode(p) for p in git("-C", top, "ls-files", "-z", "--others", "--exclude-standard").split(b"\0") if p]


def write_tree(top: str, tmp: str, untracked_files: list[str] | None = None) -> tuple[str | None, dict[str, str]]:
    """The tree of the checkout at `top` as it is (module docstring), written through a temporary
    index and object directory in the empty directory `tmp`; None when it holds a populated submodule
    (`GITLINK_REASON`). Also the environment that reads those objects, for further git commands
    on the tree while `tmp` exists. `untracked_files`: `untracked(top)`, when the caller has it.

    The work is what `git status` does: the tracked entries are refreshed by their stat data
    (`add --update`: a file whose mtime, size and mode match its entry is not read), the
    untracked files listed are added by name (`update-index --add`: no second walk), and no
    other file is read. Raises `GitError` or `OSError`."""
    common = git("-C", top, "rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
    index = git("-C", top, "rev-parse", "--path-format=absolute", "--git-path", "index").decode().strip()
    tmp_index = os.path.join(tmp, "index")
    if os.path.isfile(index):
        shutil.copy2(index, tmp_index)
    objects = os.path.join(tmp, "objects")
    os.mkdir(objects)
    env = git_env(GIT_INDEX_FILE=tmp_index, GIT_OBJECT_DIRECTORY=objects,
                  GIT_ALTERNATE_OBJECT_DIRECTORIES=os.path.join(common, "objects"))
    files = untracked(top) if untracked_files is None else untracked_files
    if any(f.endswith("/") for f in files):  # an embedded repository: a populated gitlink
        return None, env
    stat = ("-c", "core.checkStat=minimal", "-c", "core.trustctime=false")
    git("-C", top, *stat, "add", "--update", env=env)  # the whole checkout: `-C top`
    if files:
        git("-C", top, *stat, "update-index", "--add", "-z", "--stdin", env=env,
            input=b"".join(os.fsencode(f) + b"\0" for f in files))
    staged = git("-C", top, "ls-files", "--stage", "-z", env=env)
    links = [e.split(b"\t", 1)[1] for e in staged.split(b"\0") if e.startswith(GITLINK_MODE + b" ")]
    if any(_populated(os.path.join(top, os.fsdecode(p))) for p in links):
        return None, env
    return git("-C", top, "write-tree", env=env).decode().strip(), env


def _populated(path: str) -> bool:
    """Whether the directory `path` (a gitlink's) holds anything."""
    try:
        with os.scandir(path) as it:
            return next(it, None) is not None
    except (FileNotFoundError, NotADirectoryError):
        return False


def identity(workspace: str | os.PathLike[str]) -> tuple[str | None, str | None]:
    """The Git tree of the checkout holding `workspace` as it is now (module docstring), or None
    and the reason."""
    top, why = toplevel(workspace)
    if top is None:
        return None, why
    try:
        with tempfile.TemporaryDirectory(prefix="queue-identity-") as td:
            tree, _ = write_tree(top, td)
    except (GitError, OSError) as e:
        return None, f"git: {e}"
    return (tree, None) if tree is not None else (None, GITLINK_REASON)


def changed_paths(workspace: str | os.PathLike[str], before: str | None, after: str | None) -> list[str] | None:
    """Sorted paths differing between two Git tree identities, or None when Git cannot resolve them.

    `after` names the current workspace, so reconstruct its tree in a temporary object directory for
    the diff and require it to agree. `before` must name an object which still exists; otherwise the
    caller keeps its ordinary unknown-source behavior. Their paths are relative to the Git toplevel,
    not necessarily to `workspace`.
    """
    if before is None or after is None:
        return None
    top, why = toplevel(workspace)
    if top is None:
        return None
    try:
        with tempfile.TemporaryDirectory(prefix="queue-source-changes-") as td:
            current, env = write_tree(top, td)
            if current != after:
                return None
            out = git("-C", top, "diff-tree", "-r", "-z", "--name-only", "--no-renames", before, after, env=env)
    except (GitError, OSError):
        return None
    return sorted((os.fsdecode(part) for part in out.split(b"\0") if part), key=os.fsencode)


def joined_identity(tree: str | None, repositories: Mapping[str, str | None]) -> str | None:
    """The source identity of a job's tree with its second repositories: the workspace's tree,
    then `<name>:<tree>` of each second repository in name order; unknown when any part is (a
    build's outputs are shared only between the same contents of every repository it reads)."""
    if tree is None or any(t is None for t in repositories.values()):
        return None
    return " ".join([tree, *(f"{n}:{repositories[n]}" for n in sorted(repositories))])


def own_tree(identity: str | None) -> str | None:
    """The tree of a job's own repository in its source identity (`joined_identity`)."""
    return None if not identity else identity.split(" ", 1)[0]


def same_sources(a: str | None, b: str | None) -> bool:
    """Whether identities `a` and `b` (`identity`) are both known and equal. An unknown identity
    agrees with nothing."""
    return a is not None and b is not None and a == b
