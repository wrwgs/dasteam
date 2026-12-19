"""The source identity of directories of a Git checkout, as they are (docs/queue.md, "Archive
transfer").

`identity(workspace, dirs)` names the content of each directory in `dirs` by the Git tree it would
have if the checkout's working tree were committed now: tracked changes, untracked files and
deletions included, ignored files left out by the checkout's own ignore rules. Two trees whose
directories carry equal identities hold the same sources there, whether either is clean or not.

The tree is written through a temporary index and a temporary object directory, with the
checkout's objects as alternates, so the checkout's index, `HEAD`, branch and object store are
never written. The temporary index starts as a copy of the checkout's own (`copy2`, keeping its
mtime: git's stat cache, so only changed files are read, and git's check of entries not older than
the index, which a copy dated now would hide). Stat data is compared by mtime, size and mode only
(`core.checkStat=minimal`): a host that reads the checkout over a network filesystem sees other
device and inode numbers, and would otherwise read every file again.

No identity (None and the reason) when the directories are not in one Git checkout, `HEAD` has no
commit, a directory holds a submodule (its content is not in the tree), or git fails.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from typing import Iterable

GITLINK_MODE = b"160000"
# A directory that does not exist (or holds nothing git would track) has this identity: equal on
# both sides when both lack it.
ABSENT = "absent"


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


def identity(workspace: str | os.PathLike[str], dirs: Iterable[str]) -> tuple[dict[str, str] | None, str | None]:
    """Each directory of `dirs` (paths relative to `workspace`, or absolute under it) by its Git
    tree as the checkout holding `workspace` is now (module docstring), keyed by its path relative
    to `workspace` (`.` for the workspace itself); a directory git has nothing of is `ABSENT`.
    Else None and the reason."""
    ws = os.path.realpath(workspace)
    rels: list[str] = []
    for d in dirs:
        full = os.path.normpath(os.path.join(ws, d))
        rel = os.path.relpath(full, ws)
        if rel == os.pardir or rel.startswith(os.pardir + os.sep):
            return None, f"{d} is outside the workspace"
        if rel not in rels:
            rels.append(rel)
    rels.sort()
    if not rels:
        return {}, None
    try:
        top = os.path.realpath(git("-C", ws, "rev-parse", "--show-toplevel").decode().strip())
    except GitError:
        return None, "the workspace is not in a Git checkout"
    try:
        git("-C", top, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    except GitError:
        return None, "HEAD has no commit"
    in_top = {rel: os.path.relpath(os.path.join(ws, rel), top) for rel in rels}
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
            cfg = ("-c", "core.checkStat=minimal", "-c", "core.trustctime=false")
            present = [p for rel, p in in_top.items() if os.path.isdir(os.path.join(ws, rel))]
            if present:
                git("-C", top, *cfg, "add", "--all", "--", *present, env=env)
                staged = git("-C", top, "ls-files", "--stage", "-z", "--", *present, env=env)
                if any(e.startswith(GITLINK_MODE + b" ") for e in staged.split(b"\0")):
                    return None, "a directory holds a submodule (gitlink)"
            tree = git("-C", top, "write-tree", env=env).decode().strip()
            out: dict[str, str] = {}
            for rel, p in in_top.items():
                if p == os.curdir:
                    out[rel] = tree
                    continue
                try:  # `<tree>:<path>`: a directory git tracks something in (an existing directory)
                    out[rel] = git("-C", top, "rev-parse", "--verify", "--quiet", f"{tree}:{p}",
                                   env=env).decode().strip()
                except GitError:
                    out[rel] = ABSENT
            return out, None
    except (GitError, OSError) as e:
        return None, f"git: {e}"


def same_sources(a: dict[str, str] | None, b: dict[str, str] | None, dirs: Iterable[str]) -> bool:
    """Whether identities `a` and `b` (`identity`) agree on every directory of `dirs`: both known
    and equal there. An unknown identity agrees with nothing."""
    if a is None or b is None:
        return False
    for d in dirs:
        if d not in a or d not in b or a[d] != b[d]:
            return False
    return True
