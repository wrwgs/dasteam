"""The source identity of a Git checkout, as it is (docs/queue.md, "Archive transfer").

`identity(workspace)` names the content of the checkout holding `workspace` by the Git tree it
would have if its working tree were committed now: tracked changes, untracked files and deletions
included, ignored files left out by the checkout's own ignore rules. Two trees with equal
identities hold the same sources, whether either is clean or not. It is the whole checkout's tree,
not a part of it: a build reads more than its own directory (a Lake package reads its path
dependencies), and it equals the tree of the commit submit makes of the same workspace (step 3).
Paths outside the checkout (toolchains, another repository) are not in it.

The tree is written through a temporary index and a temporary object directory, with the
checkout's objects as alternates, so the checkout's index, `HEAD`, branch and object store are
never written. The temporary index starts as a copy of the checkout's own (`copy2`, keeping its
mtime: git's stat cache, so only changed files are read, and git's check of entries not older than
the index, which a copy dated now would hide). Stat data is compared by mtime, size and mode only
(`core.checkStat=minimal`): a host that reads the checkout over a network filesystem sees other
device and inode numbers, and would otherwise read every file again.

No identity (None and the reason) when the workspace is not in a Git checkout, `HEAD` has no
commit, the checkout holds a submodule (its content is not in the tree), or git fails.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile

GITLINK_MODE = b"160000"


class GitError(Exception):
    """A git command failed; the message carries its stderr."""


def git_env(**extra: str) -> dict[str, str]:
    """The environment for a queue git command: the caller's without its `GIT_*` variables (a
    shard's `GIT_DIR` must not redirect the queue), no optional locks, plus `extra`."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_OPTIONAL_LOCKS"] = "0"
    env.update(extra)
    return env


def git(*args: str, env: dict[str, str] | None = None) -> bytes:
    """Run git with `args`; its stdout, or `GitError` with its stderr."""
    try:
        res = subprocess.run(["git", *args], env=env if env is not None else git_env(),
                             stdin=subprocess.DEVNULL, capture_output=True, check=False)
    except OSError as e:
        raise GitError(f"git: {e}") from e
    if res.returncode != 0:
        detail = os.fsdecode(res.stderr).strip().replace("\n", " ")[:400]
        raise GitError(f"git {' '.join(a for a in args if not a.startswith('-'))[:80]}: "
                       f"{detail or f'exit {res.returncode}'}")
    return res.stdout


def identity(workspace: str | os.PathLike[str]) -> tuple[str | None, str | None]:
    """The Git tree of the checkout holding `workspace` as it is now (module docstring), or None
    and the reason."""
    ws = os.path.realpath(workspace)
    try:
        top = os.path.realpath(git("-C", ws, "rev-parse", "--show-toplevel").decode().strip())
    except GitError:
        return None, "the workspace is not in a Git checkout"
    try:
        git("-C", top, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    except GitError:
        return None, "HEAD has no commit"
    try:
        common = git("-C", top, "rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
        index = git("-C", top, "rev-parse", "--path-format=absolute", "--git-path", "index").decode().strip()
        with tempfile.TemporaryDirectory(prefix="queue-identity-") as td:
            tmp_index = os.path.join(td, "index")
            if os.path.isfile(index):
                shutil.copy2(index, tmp_index)
            objects = os.path.join(td, "objects")
            os.mkdir(objects)
            env = git_env(GIT_INDEX_FILE=tmp_index, GIT_OBJECT_DIRECTORY=objects,
                          GIT_ALTERNATE_OBJECT_DIRECTORIES=os.path.join(common, "objects"))
            git("-C", top, "-c", "core.checkStat=minimal", "-c", "core.trustctime=false", "add", "--all", "--", ".",
                env=env)
            staged = git("-C", top, "ls-files", "--stage", "-z", env=env)
            if any(e.startswith(GITLINK_MODE + b" ") for e in staged.split(b"\0")):
                return None, "the checkout holds a submodule (gitlink)"
            return git("-C", top, "write-tree", env=env).decode().strip(), None
    except (GitError, OSError) as e:
        return None, f"git: {e}"


def same_sources(a: str | None, b: str | None) -> bool:
    """Whether identities `a` and `b` (`identity`) are both known and equal. An unknown identity
    agrees with nothing."""
    return a is not None and b is not None and a == b
