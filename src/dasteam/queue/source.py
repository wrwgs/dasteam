"""A job's sources as a commit on the queue's git server (`docs/machines.md`, "Git server").

Submit (`snapshot`) turns the Git checkout that holds a job's workspace into one commit, as the
workspace is: tracked changes, untracked files and deletions, ignored files left out by the
checkout's own ignore rules. The commit is made through a temporary index and a temporary object
directory, with the checkout's objects as alternates: the submitter's index, `HEAD`, branch and
object store are never written. The commit's parent is `HEAD`.

The git server is one bare repository per project under the queue's `git_root` on the dispatcher's
host. A project is named by the smallest root commit of `HEAD`'s history, so every clone and
worktree of one repository shares one object store. Submit pushes the commit to
`refs/queue/incoming/<time>-<nonce>` before the job is inserted (so a job never names a commit the
server lacks), then moves that ref to `refs/queue/<job>` once the store has assigned the id. The
server keeps the snapshot's real parent as `refs/queue/base/<parent>`, with an atomic per-base
last-used file beside the bare repository. The dispatcher's sweep (`sweep`) deletes
`refs/queue/<job>` of jobs no longer active, incoming refs older than `INCOMING_TTL_S`, and base
refs unused for `BASE_TTL_S`, except a base of an active job. Workers keep protocol v2 and can
fetch any object the server still holds, even after its ref goes; snapshot-only objects are left
to git's default expiry, while recent real history stays reachable and need not be pushed again.

A job gets no commit, and is placed as a job of a queue without a git server (its shards run in
host trees or the shared workspace, spread per shard), when its workspace is not in a Git checkout,
`HEAD` has no commit, the index has unmerged entries, the tree holds a gitlink (a submodule: its
content would not be in the commit), or git or the server fails; `snapshot` returns the reason. An
untracked, not ignored file over the per-file limit, or untracked files totalling more than the
total limit, refuse the submit (`SnapshotRefused`), naming the file or the total, its size and the
limit; the per-file limit is checked first.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from ..util import UsageError, atomic_write_text

INCOMING = "refs/queue/incoming/"
JOB_REFS = "refs/queue/"
BASE_REFS = f"{JOB_REFS}base/"
INCOMING_TTL_S = 86400.0
BASE_TTL_S = 14 * 86400.0
GITLINK_MODE = "160000"
_COMMITTER = {
    "GIT_AUTHOR_NAME": "dasteam queue", "GIT_AUTHOR_EMAIL": "queue@dasteam.invalid",
    "GIT_COMMITTER_NAME": "dasteam queue", "GIT_COMMITTER_EMAIL": "queue@dasteam.invalid",
}


class SnapshotRefused(UsageError):
    """The workspace cannot become a job's commit as it is (an untracked file over the limit)."""


class GitError(Exception):
    """A git command failed; the message carries its stderr."""


@dataclass(frozen=True)
class Snapshot:
    """A job's commit: its project (bare repository name), commit, tree, the checkout root it was
    taken of, and the incoming ref that holds it on the server until `promote`."""

    project: str
    commit: str
    tree: str
    root: str
    incoming: str

    def manifest_source(self) -> dict[str, str]:
        """What the job's manifest records (`source`)."""
        return {"project": self.project, "commit": self.commit, "tree": self.tree, "root": self.root}


def git_env(**extra: str) -> dict[str, str]:
    """The environment for a queue git command: the caller's without its `GIT_*` variables (a
    shard's or hook's `GIT_DIR` must not redirect the queue), no optional locks, plus `extra`."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_OPTIONAL_LOCKS"] = "0"
    env.update(extra)
    return env


def git(*args: str, cwd: str | os.PathLike[str] | None = None, env: dict[str, str] | None = None,
        input: bytes | None = None) -> bytes:
    """Run git with `args`; its stdout, or `GitError` with its stderr."""
    try:
        res = subprocess.run(["git", *args], cwd=cwd, env=env if env is not None else git_env(),
                             input=input, capture_output=True, check=False)
    except OSError as e:
        raise GitError(f"git {args[0] if args else ''}: {e}") from e
    if res.returncode != 0:
        detail = os.fsdecode(res.stderr).strip().replace("\n", " ")[:400]
        raise GitError(f"git {_verb(args)}: {detail or f'exit {res.returncode}'}")
    return res.stdout


def _verb(args: tuple[str, ...]) -> str:
    """The git subcommand of `args` (after the global options `-C`, `-c`, `--git-dir`)."""
    i = 0
    while i < len(args) and args[i].startswith("-"):
        i += 2 if args[i] in ("-C", "-c", "--git-dir") else 1
    return args[i] if i < len(args) else ""


def bare_path(git_root: str | os.PathLike[str], project: str) -> Path:
    """The bare repository of `project` under `git_root`."""
    return Path(git_root) / f"{project}.git"


def _base_used_path(bare: Path, parent: str) -> Path:
    """The durable, atomically replaced last-use record of one history-base ref."""
    return bare.with_name(f"{bare.name}.base-last-used") / parent


def _bare_config_is_current(path: Path) -> bool:
    """Whether the local config certainly needs no migration, without starting git. Unrecognized
    indirection takes the git-checked path below; this fast path only avoids repeated subprocesses
    for an ordinary bare repository whose reachable-want setting is present and has no expiry."""
    if (path / "config.worktree").exists():
        return False
    try:
        lines = (path / "config").read_text().splitlines()
    except OSError:
        return False
    section = ""
    reachable_want = False
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith(("#", ";")):
            continue
        if line.startswith("["):
            if not line.endswith("]"):
                return False
            section = line[1:-1].strip().lower()
            if section.startswith("include"):
                return False
        elif section == "uploadpack" and line.split("=", 1)[0].strip().lower() == "allowreachablesha1inwant":
            reachable_want = True
        elif section == "gc" and line.split("=", 1)[0].strip().lower() == "pruneexpire":
            return False
    return reachable_want


def ensure_bare(path: Path) -> Path:
    """The bare repository at `path`, created on first use. Protocol-v2 fetches may name any
    object still held (a want is not a protection boundary), and ordinary garbage collection uses
    git's default expiry. An existing repository is configured only to migrate legacy settings."""
    if not (path / "HEAD").is_file():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = Path(tempfile.mkdtemp(prefix=f".{path.name}-", dir=path.parent))
        try:
            git("init", "--quiet", "--bare", str(tmp))
            git("--git-dir", str(tmp), "config", "receive.denyNonFastForwards", "false")
            try:
                os.rename(tmp, path)  # atomic: a concurrent creator's repository wins
            except OSError:
                if not (path / "HEAD").is_file():
                    raise
        finally:
            if tmp.exists():
                shutil.rmtree(tmp, ignore_errors=True)
    if _bare_config_is_current(path):
        return path
    try:
        git("--git-dir", str(path), "config", "--get", "uploadpack.allowReachableSHA1InWant")
    except GitError:
        git("--git-dir", str(path), "config", "uploadpack.allowReachableSHA1InWant", "true")
    try:
        prune_expire = git("--git-dir", str(path), "config", "--get", "gc.pruneExpire").decode().strip()
    except GitError:
        pass
    else:
        if prune_expire.lower() == "never":
            git("--git-dir", str(path), "config", "--unset-all", "gc.pruneExpire")
    return path


def _untracked_sizes(root: str, limit_bytes: int) -> tuple[tuple[str, int] | None, int]:
    """The first untracked, not ignored file of the checkout at `root` larger than `limit_bytes`
    (or None), and the total size of all of them. A symbolic link is a few bytes in the commit,
    whatever it points to."""
    out = git("-C", root, "ls-files", "-z", "--others", "--exclude-standard")
    first: tuple[str, int] | None = None
    total = 0
    for rel in out.split(b"\0"):
        if not rel:
            continue
        path = os.path.join(os.fsencode(root), rel)
        try:
            st = os.lstat(path)
        except OSError:
            continue  # gone since the listing: not in the commit either
        if os.path.islink(path):
            continue
        total += st.st_size
        if first is None and st.st_size > limit_bytes:
            first = (os.fsdecode(rel), st.st_size)
    return first, total


def _mib(n: int) -> str:
    if n < 2**20:
        return f"{n} bytes"
    text = f"{n / 2**20:.1f}"
    return f"{text[:-2] if text.endswith('.0') else text} MiB"


def project_of(root: str) -> str:
    """The project name of the checkout at `root`: the smallest root commit of `HEAD`'s history,
    abbreviated to 16 hex digits (module docstring)."""
    roots = git("-C", root, "rev-list", "--max-parents=0", "HEAD").decode().split()
    if not roots:
        raise GitError("HEAD has no root commit")
    return min(roots)[:16]


def snapshot(workspace: str | os.PathLike[str], git_root: str | os.PathLike[str], *,
             max_untracked_bytes: int, max_untracked_total_bytes: int) -> tuple[Snapshot | None, str | None]:
    """The commit of the checkout holding `workspace`, pushed to its project's bare repository
    under `git_root` (module docstring); else None and the reason the job has no commit.
    Raises `SnapshotRefused` for an untracked file over `max_untracked_bytes`, else for untracked
    files totalling more than `max_untracked_total_bytes`."""
    ws = os.path.realpath(workspace)
    try:
        top = git("-C", ws, "rev-parse", "--show-toplevel").decode().strip()
    except GitError:
        return None, "the workspace is not in a Git checkout"
    root = os.path.realpath(top)
    try:
        git("-C", root, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    except GitError:
        return None, "HEAD has no commit"
    try:
        if git("-C", root, "ls-files", "--unmerged"):
            return None, "the index has unmerged entries"
        big, total = _untracked_sizes(root, max_untracked_bytes)
        if big is not None:
            raise SnapshotRefused(
                f"untracked file {os.path.join(root, big[0])} is {_mib(big[1])}, over the "
                f"{_mib(max_untracked_bytes)} limit for a job's commit (submit_untracked_max_mib); "
                "add it to .gitignore or commit it")
        if total > max_untracked_total_bytes:
            raise SnapshotRefused(
                f"untracked files in {root} total {_mib(total)}, over the "
                f"{_mib(max_untracked_total_bytes)} limit for a job's commit (submit_untracked_total_mib); "
                "add them to .gitignore or commit them")
        common = git("-C", root, "rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
        index = git("-C", root, "rev-parse", "--path-format=absolute", "--git-path", "index").decode().strip()
        project = project_of(root)
        bare = ensure_bare(bare_path(git_root, project))
        with tempfile.TemporaryDirectory(prefix="queue-snapshot-") as td:
            tmp_index = os.path.join(td, "index")
            if os.path.isfile(index):
                # git's stat cache, so only changed files are hashed. The copy keeps the index's
                # mtime: git rechecks the content of an entry not older than its index ("racily
                # clean"), which a copy dated now would hide (a same-size edit within the second of
                # the last index write would be missed).
                shutil.copy2(index, tmp_index)
            objects = os.path.join(td, "objects")
            os.mkdir(objects)
            env = git_env(GIT_INDEX_FILE=tmp_index, GIT_OBJECT_DIRECTORY=objects,
                          GIT_ALTERNATE_OBJECT_DIRECTORIES=os.path.join(common, "objects"), **_COMMITTER)
            git("-C", root, "add", "--all", "--", ".", env=env)
            staged = git("-C", root, "ls-files", "--stage", "-z", env=env)
            if any(entry.startswith(GITLINK_MODE.encode() + b" ") for entry in staged.split(b"\0")):
                return None, "the tree holds a submodule (gitlink)"
            tree = git("-C", root, "write-tree", env=env).decode().strip()
            commit = git("-C", root, "commit-tree", tree, "-p", "HEAD", "-m", f"queue snapshot of {root}",
                         env=env).decode().strip()
            incoming = f"{INCOMING}{int(time.time())}-{os.urandom(6).hex()}"
            git("-C", root, "-c", "core.hooksPath=/dev/null", "-c", "push.negotiate=true",
                "push", "--quiet", "--no-verify", str(bare), f"{commit}:{incoming}", env=env)
    except GitError as e:
        return None, f"git: {e}"
    return Snapshot(project=project, commit=commit, tree=tree, root=root, incoming=incoming), None


def promote(git_root: str | os.PathLike[str], snap: Snapshot, job: str) -> None:
    """Name the job's commit and its real-history base, and drop its incoming ref atomically."""
    bare = bare_path(git_root, snap.project)
    if not re.fullmatch(r"[A-Za-z0-9._-]+", job):
        raise GitError(f"job id {job!r} is no ref name")
    parent = git("--git-dir", str(bare), "rev-parse", "--verify", f"{snap.commit}^").decode().strip()
    # One file per base needs no shared index or lock; replacement is atomic and survives restarts.
    atomic_write_text(_base_used_path(bare, parent), f"{time.time()}\n")
    git("--git-dir", str(bare), "update-ref", "--stdin",
        input=(f"create {JOB_REFS}{job} {snap.commit}\ndelete {snap.incoming}\n"
               f"update {BASE_REFS}{parent} {parent}\n").encode())


def job_ref(job: str) -> str:
    return f"{JOB_REFS}{job}"


def sweep(git_root: str | os.PathLike[str], is_active: Callable[[str], bool], now: float) -> dict[str, int]:
    """Delete inactive-job refs, incoming refs older than `INCOMING_TTL_S`, and base refs unused
    for `BASE_TTL_S` in every bare repository. A base directly under an active job is retained
    regardless of age. Returns the count of refs deleted per repository name."""
    out: dict[str, int] = {}
    root = Path(git_root)
    if not root.is_dir():
        return out
    for bare in sorted(root.glob("*.git")):
        try:
            refs = git("--git-dir", str(bare), "for-each-ref", "--format=%(refname)", JOB_REFS).decode().split()
        except GitError:
            continue
        gone: list[str] = []
        active: list[str] = []
        for ref in refs:
            if ref.startswith(BASE_REFS):
                continue
            if ref.startswith(INCOMING):
                stamp = ref[len(INCOMING):].split("-", 1)[0]
                if not stamp.isdigit() or now - int(stamp) > INCOMING_TTL_S:
                    gone.append(ref)
            elif is_active(ref[len(JOB_REFS):]):
                active.append(ref)
            else:
                gone.append(ref)
        protected = {
            git("--git-dir", str(bare), "rev-parse", "--verify", f"{ref}^").decode().strip()
            for ref in active
        }
        expired_bases: list[str] = []
        for ref in refs:
            if not ref.startswith(BASE_REFS):
                continue
            parent = ref[len(BASE_REFS):]
            if parent in protected:
                continue
            try:
                last_used = float(_base_used_path(bare, parent).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                last_used = 0.0  # an interrupted legacy/crashed record is not retained forever
            if now - last_used > BASE_TTL_S:
                gone.append(ref)
                expired_bases.append(parent)
        if gone:
            git("--git-dir", str(bare), "update-ref", "--stdin",
                input="".join(f"delete {r}\n" for r in gone).encode())
            for parent in expired_bases:
                try:
                    _base_used_path(bare, parent).unlink()
                except OSError:
                    pass
            out[bare.name] = len(gone)
    return out


def describe(source: Any) -> str | None:
    """`project@commit[:12]` of a manifest's `source`, or None."""
    if isinstance(source, dict) and source.get("project") and source.get("commit"):
        return f"{source['project']}@{str(source['commit'])[:12]}"
    return None
