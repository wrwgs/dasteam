# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A job's sources as a commit on the queue's git server (`docs/deployment.md`, "Git server and checkouts").

Submit (`snapshot`) turns the Git checkout that holds a job's workspace into one commit, as the
workspace is: its tree is the checkout's tree as it is (`gittree.write_tree`: tracked changes,
untracked files and deletions, ignored files left out by the checkout's own ignore rules, written
through a temporary index and a temporary object directory, so the submitter's index, `HEAD`,
branch and object store are never written), the tree whose name is the checkout's source identity
(`gittree.identity`). The commit's parent is `HEAD`.

The git server is one bare repository per project under the queue's `git_root` on the coordinator
(the host of the store). Every other machine reaches it at its own `[machine] remote`: the store
server's `http://<coordinator>:7742/git/<queue>` (`daemon.gitserve`; the store's token goes to git
by environment, `gittree.remote_env`), the directory itself where the machine sees it (the fast
path: git copies by path), or any other git URL (`ssh://`); the project's repository is `project_url`. A project is named by the smallest root commit of `HEAD`'s history, so
every clone and worktree of one repository shares one object store. The submitter only pushes: the
coordinator creates a project's repository (`ensure_bare`, asked through the store before the push)
and names the job's commit (`promote`, asked through the store once the job is inserted). Submit
pushes the commit to `refs/queue/incoming/<time>-<nonce>` before the job is inserted (so a job never
names a commit the server lacks), then the coordinator moves that ref to `refs/queue/<job>`. A
clean checkout's commit is its `HEAD`, which submit does not push when the coordinator already has
it (`queue_has_commit`): the coordinator then names it the job's directly. The
server keeps the snapshot's real parent as `refs/queue/base/<parent>`, with an atomic per-base
last-used file beside the bare repository. The dispatcher's sweep (`sweep`) deletes
`refs/queue/<job>` of jobs no longer active, incoming refs older than `INCOMING_TTL_S`, and base
refs unused for `BASE_TTL_S`, except a base of an active job. Workers keep protocol v2 and can
fetch any object the server still holds, even after its ref goes; snapshot-only objects are left
to git's default expiry, while recent real history stays reachable and need not be pushed again.

A job may have second repositories (`queue.toml` `[repositories] <name> = { env = "<VAR>" }`): the
checkout holding the value of `<VAR>` becomes a commit of its own, taken as the workspace's is,
pushed to its own project's repository and named `refs/queue/repos/<name>/<job>` (`repo_ref`); the
sweep deletes those with the job's. The manifest records them under `source["repositories"]`.
With `pin = "<path>"` that file of the job's own commit names, as its first word, the commit the
second repository must be at (`pinned_commit`): submit refuses a checkout at another commit or
with changes, unless the submitter waives the pin with a reason (`--unpinned`).
No queue git command runs git's automatic gc (`gittree.git`); after each sweep the dispatcher runs
it in the foreground for every bare repository (`gc`), which packs and prunes by git's own
thresholds and expiry.

A job gets no commit, and submit refuses it (a worker runs every shard in a checkout of its
job's commit), when its workspace is not in a Git checkout, `HEAD` has no commit,
the index has unmerged entries, the tree holds a gitlink (a submodule: its content would not be in
the commit), or git or the server fails; `snapshot` returns the reason. An
untracked, not ignored file over the per-file limit, or untracked files totalling more than the
total limit, refuse the submit (`SnapshotRefused`), naming the file or the total, its size and the
limit; the per-file limit is checked first.
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Collection, Mapping

from ..util import UsageError, atomic_write_text
from .gittree import (
    GITLINK_REASON,
    GitError,
    gc_auto,
    git,
    remote_env,
    retry_transport,
    toplevel,
    untracked,
    write_tree,
)

INCOMING = "refs/queue/incoming/"
JOB_REFS = "refs/queue/"
BASE_REFS = f"{JOB_REFS}base/"
RESULT_REFS = f"{JOB_REFS}results/"  # a writing shard's result (`results.RESULT_REFS`)
REPO_REFS = f"{JOB_REFS}repos/"  # a job's second repository's commit (`repo_ref`)
# The variables every shard of a job gets, naming its commit and the real-history commit it was
# made from (`snapshot_env`).
SNAPSHOT_ENV = "QUEUE_SNAPSHOT"
SNAPSHOT_BASE_ENV = "QUEUE_SNAPSHOT_BASE"
INCOMING_TTL_S = 86400.0
BASE_TTL_S = 14 * 86400.0
_COMMITTER = {
    "GIT_AUTHOR_NAME": "dasteam queue", "GIT_AUTHOR_EMAIL": "queue@dasteam.invalid",
    "GIT_COMMITTER_NAME": "dasteam queue", "GIT_COMMITTER_EMAIL": "queue@dasteam.invalid",
}


class SnapshotRefused(UsageError):
    """The workspace cannot become a job's commit as it is (an untracked file over the limit)."""


@dataclass(frozen=True)
class Snapshot:
    """A job's commit: its project (bare repository name), commit, tree, the checkout root it was
    taken of, and the incoming ref that holds it on the server until `promote` (None: nothing was
    pushed, the server had the commit). `clean`: the checkout was its `HEAD`'s tree, and the
    commit is `HEAD` itself, real history. `base`: the real-history commit the snapshot was made
    from, `HEAD` (the snapshot's parent; `commit` itself when clean); None where it is not known.
    `files`: the text of the files of the commit the caller asked for (`snapshot`'s `read`), None
    for one it does not hold. `pin`: of a second repository, the commit the workspace pins.
    `trees`: the Git tree of each directory of the checkout the caller asked for (`snapshot`'s
    `dirs`), as `<project>:<path>=<tree>`; one it does not hold is absent."""

    project: str
    commit: str
    tree: str
    root: str
    incoming: str | None
    clean: bool = False
    base: str | None = None
    files: Mapping[str, str | None] = field(default_factory=dict)
    pin: str | None = None
    trees: Mapping[str, str] = field(default_factory=dict)

    def manifest_source(self) -> dict[str, Any]:
        """What the job's manifest records (`source`)."""
        return {"project": self.project, "commit": self.commit, "tree": self.tree, "root": self.root,
                **({"clean": True} if self.clean else {}), **({"base": self.base} if self.base else {}),
                **({"pin": self.pin} if self.pin else {})}


def snapshot_env(src: Mapping[str, Any] | None) -> dict[str, str]:
    """The variables every shard of a job gets, from the job's `manifest["source"]` (`src`):
    `QUEUE_SNAPSHOT`, the job's commit, which the shard's checkout is, and `QUEUE_SNAPSHOT_BASE`,
    the real-history commit it was made from (the commit itself for a clean checkout, else the
    snapshot's parent). A name is absent, not empty, where its value is not known: a job without a
    commit sets neither, and a manifest from before the base was recorded sets the base only when
    it is clean."""
    if not isinstance(src, Mapping) or not src.get("commit"):
        return {}
    commit = str(src["commit"])
    base = src.get("base") or (commit if src.get("clean") else None)
    return {SNAPSHOT_ENV: commit, **({SNAPSHOT_BASE_ENV: str(base)} if base else {})}


def bare_path(git_root: str | os.PathLike[str], project: str) -> Path:
    """The bare repository of `project` under `git_root`."""
    return Path(git_root) / f"{project}.git"


def project_url(remote: str | os.PathLike[str], project: str) -> str:
    """The bare repository of `project` at the git server a machine reaches at `remote`."""
    return f"{os.fspath(remote).rstrip('/')}/{project}.git"


def _base_used_path(bare: Path, parent: str) -> Path:
    """The durable, atomically replaced last-use record of one history-base ref."""
    return bare.with_name(f"{bare.name}.base-last-used") / parent


def ensure_bare(path: Path) -> Path:
    """The bare repository at `path`, created on first use. Protocol-v2 fetches may name any
    object still held (a want is not a protection boundary), and ordinary garbage collection uses
    git's default expiry. Pushes do not start their own gc: the dispatcher owns it. An existing
    repository is written only to migrate legacy settings: a repeat call reads three settings and
    writes none."""
    if not (path / "HEAD").is_file():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = Path(tempfile.mkdtemp(prefix=f".{path.name}-", dir=path.parent))
        try:
            git("init", "--quiet", "--bare", str(tmp))
            git("--git-dir", str(tmp), "config", "receive.denyNonFastForwards", "false")
            git("--git-dir", str(tmp), "config", "receive.autogc", "false")
            try:
                os.rename(tmp, path)  # atomic: a concurrent creator's repository wins
            except OSError:
                if not (path / "HEAD").is_file():
                    raise
        finally:
            if tmp.exists():
                shutil.rmtree(tmp, ignore_errors=True)
    try:
        git("--git-dir", str(path), "config", "--get", "receive.autogc")
    except GitError:
        git("--git-dir", str(path), "config", "receive.autogc", "false")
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


def _untracked_sizes(root: str, files: list[str], limit_bytes: int) -> tuple[tuple[str, int] | None, int]:
    """The first of the untracked, not ignored files `files` of the checkout at `root`
    (`gittree.untracked`) larger than `limit_bytes` (or None), and the total size of all of
    them. A symbolic link is a few bytes in the commit, whatever it points to."""
    first: tuple[str, int] | None = None
    total = 0
    for rel in files:
        path = os.path.join(root, rel)
        try:
            st = os.lstat(path)
        except OSError:
            continue  # gone since the listing: not in the commit either
        if os.path.islink(path):
            continue
        total += st.st_size
        if first is None and st.st_size > limit_bytes:
            first = (rel, st.st_size)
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


def _is_gc_prune_race(error: GitError) -> bool:
    """Whether a push failure matches git receive-pack racing with a concurrent git prune (an
    unreachable loose object older than gc.pruneExpire unlinked before the connectivity check)."""
    msg = str(error)
    return "bad object" in msg or "missing necessary objects" in msg


def _push_incoming(root: str, url: str, commit: str, incoming: str, env: dict[str, str]) -> None:
    """Push `commit` to `incoming` at `url`. Retries once if receive-pack loses a race with a
    concurrent `git prune` (`bad object` / `missing necessary objects`): on the retry the pruned
    object is gone, so git sends it fresh (mirroring `CheckoutPool.fetch` retrying `ESTALE`)."""
    args = ("-C", root, "-c", "core.hooksPath=/dev/null", "-c", "push.negotiate=true",
            "push", "--quiet", "--no-verify", url, f"{commit}:{incoming}")
    try:
        retry_transport(lambda: git(*args, env=env))
    except GitError as e:
        if not _is_gc_prune_race(e):
            raise
        retry_transport(lambda: git(*args, env=env))


def snapshot(workspace: str | os.PathLike[str], remote: str | os.PathLike[str], *,
             ensure_project: Callable[[str], str | None],
             max_untracked_bytes: int, max_untracked_total_bytes: int,
             has_commit: Callable[[str, str], bool] | None = None,
             token: str | None = None, read: Collection[str] = (), dirs: Collection[str] = (),
             accept: Callable[[str, str, bool], None] | None = None) -> tuple[Snapshot | None, str | None]:
    """The commit of the checkout holding `workspace`, pushed to its project's bare repository
    at the git server `remote` (module docstring), which `ensure_project(project)` has the coordinator create
    before the push (it returns why it could not, or None); else None and the reason the job has no
    commit. A checkout at its `HEAD`'s tree (clean) is `HEAD` itself, and it is not pushed when
    the server has it (`has_commit(project, commit)`, asked of the coordinator): a clean tree costs
    what `git status` costs (`gittree.write_tree`). `token`: the store server's, for an http(s)
    `remote` (`gittree.remote_env`). `read`: files of the commit, by path from the checkout's root, to
    return the text of (`Snapshot.files`). `dirs`: directories, by absolute path, whose Git trees to
    return (`Snapshot.trees`; one git command for all). `accept(root, head, clean)` is asked before the push and
    raises to refuse the checkout.
    Raises `SnapshotRefused` for an untracked file over `max_untracked_bytes`, else for untracked
    files totalling more than `max_untracked_total_bytes`."""
    root, why = toplevel(workspace)
    if root is None:
        return None, why
    try:
        if git("-C", root, "ls-files", "--unmerged"):
            return None, "the index has unmerged entries"
        files = untracked(root)
        big, total = _untracked_sizes(root, files, max_untracked_bytes)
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
        project = project_of(root)
        refused = ensure_project(project)
        if refused is not None:
            return None, f"the coordinator has no repository for project {project}: {refused}"
        with tempfile.TemporaryDirectory(prefix="queue-snapshot-") as td:
            tree, env = write_tree(root, td, files)
            if tree is None:
                return None, GITLINK_REASON
            env.update(_COMMITTER)
            head, head_tree = git("-C", root, "rev-parse", "HEAD^{commit}", "HEAD^{tree}", env=env).decode().split()
            clean = tree == head_tree
            if accept is not None:
                accept(root, head, clean)
            texts = {path: _file_text(root, tree, path, env) for path in read}
            trees = _dir_trees(root, project, tree, dirs, env)
            if clean:
                commit = head
            else:
                commit = git("-C", root, "commit-tree", tree, "-p", "HEAD", "-m", f"queue snapshot of {root}",
                             env=env).decode().strip()
            incoming: str | None = None
            if not (clean and has_commit is not None and has_commit(project, commit)):
                incoming = f"{INCOMING}{int(time.time())}-{os.urandom(6).hex()}"
                url = project_url(remote, project)
                _push_incoming(root, url, commit, incoming, {**env, **remote_env(url, token)})
    except GitError as e:
        return None, f"git: {e}"
    return Snapshot(project=project, commit=commit, tree=tree, root=root, incoming=incoming, clean=clean,
                    base=head, files=texts, trees=trees), None


def _path_in(root: str, path: str) -> str | None:
    """`path` relative to `root`, `.` for the root itself; None when it is not in it."""
    rel = os.path.relpath(os.path.realpath(path), os.path.realpath(root))
    return None if rel == ".." or rel.startswith("../") else rel


def _dir_trees(root: str, project: str, tree: str, dirs: Collection[str], env: dict[str, str]) -> dict[str, str]:
    """`Snapshot.trees` of the directories `dirs` in `tree`, the tree of the checkout at `root`."""
    rels = {d: rel for d in dirs if (rel := _path_in(root, d)) is not None and "\n" not in rel}
    if not rels:
        return {}
    asked = "".join(f"{tree}:{'' if rel == '.' else rel}\n" for rel in rels.values())
    out = os.fsdecode(git("-C", root, "cat-file", "--batch-check=%(objecttype) %(objectname)", env=env,
                          input=os.fsencode(asked))).splitlines()
    return {d: f"{project}:{rel}={line.removeprefix('tree ')}"
            for (d, rel), line in zip(rels.items(), out) if line.startswith("tree ")}


def _file_text(root: str, tree: str, path: str, env: dict[str, str]) -> str | None:
    """The text of the file `path` of `tree`; None when the tree holds no file there."""
    try:
        return git("-C", root, "cat-file", "blob", f"{tree}:{path}", env=env).decode("utf-8", "replace")
    except GitError:
        return None


def pinned_commit(snap: Snapshot, name: str, path: str) -> str:
    """The commit the job's commit `snap` pins its second repository `name` to: the first word of
    its file `path`, a full commit id. Raises `SnapshotRefused` when there is none."""
    text = snap.files.get(path)
    if text is None:
        raise SnapshotRefused(f"repository {name}: its pin file {path} is not in the workspace's tree {snap.root} "
                              "(missing, or ignored by git); the job is not queued")
    word = (text.split(maxsplit=1) or [""])[0]
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", word.lower()):
        raise SnapshotRefused(f"repository {name}: the first word of its pin file {path} in {snap.root} is "
                              f"{word[:80]!r}, not a full commit id; the job is not queued")
    return word.lower()


def _require_pin(name: str, path: str, pin: str) -> Callable[[str, str, bool], None]:
    """`snapshot`'s `accept` for the second repository `name` that the file `path` pins to `pin`:
    its checkout is that commit, with nothing changed that would travel."""
    def accept(root: str, head: str, clean: bool) -> None:
        if head != pin or not clean:
            raise SnapshotRefused(
                f"repository {name}: checkout {root} is at {head[:12]} ({'clean' if clean else 'dirty'}), the tree pins "
                f"{pin[:12]} ({path}); check out the pin or submit with --unpinned {name} --unpinned-reason "
                "\"<reason>\"; the job is not queued")
    return accept


def snapshot_repositories(snap: Snapshot, repositories: Mapping[str, str], env: Mapping[str, str],
                          remote: str | os.PathLike[str], *, ensure_project: Callable[[str], str | None],
                          max_untracked_bytes: int, max_untracked_total_bytes: int,
                          has_commit: Callable[[str, str], bool] | None = None,
                          token: str | None = None, pins: Mapping[str, str] | None = None,
                          unpinned: Collection[str] = (), dirs: Collection[str] = ()) -> tuple[dict[str, Snapshot] | None, str | None]:
    """The commits of the job's second repositories (`repositories`: name -> variable), each of
    the checkout holding the variable's value in `env`, taken and pushed as `snapshot` takes the
    workspace's (`snap`); a variable `env` lacks names none. None and the reason when one cannot
    be taken, or when one checkout holds another or the workspace's: then the job has no commit.
    `dirs`: as `snapshot` takes them, those in each repository.
    `pins`: name -> the file of the workspace's commit (which `snap` was asked to `read`) that names
    the commit the repository must be at; `unpinned`: those that may be at another.
    Raises `SnapshotRefused` as `snapshot` does, for a pin file without a commit id, and for a
    repository not at its pin."""
    out: dict[str, Snapshot] = {}
    roots = {"the workspace": snap.root}
    for name, var in sorted(repositories.items()):
        value = env.get(var)
        if not value:
            continue
        path = (pins or {}).get(name)
        pin = pinned_commit(snap, name, path) if path is not None else None
        accept = _require_pin(name, path, pin) if path is not None and pin is not None and name not in unpinned else None
        got, why = snapshot(value, remote, ensure_project=ensure_project, max_untracked_bytes=max_untracked_bytes,
                            max_untracked_total_bytes=max_untracked_total_bytes, has_commit=has_commit, token=token,
                            accept=accept, dirs=dirs)
        if got is None:
            return None, f"repository {name} ({var}={value}): {why}"
        mine = os.path.join(got.root, "")
        for other, root in roots.items():
            theirs = os.path.join(root, "")
            if mine.startswith(theirs) or theirs.startswith(mine):
                return None, f"repository {name} ({var}={value}) is the checkout {got.root}, which holds or is in that of {other} ({root})"
        roots[f"repository {name}"] = got.root
        out[name] = replace(got, pin=pin)
    return out, None


def promote(git_root: str | os.PathLike[str], snap: Snapshot, job: str, repository: str | None = None) -> None:
    """Name the job's commit (`repository`: the commit of that second repository of the job) and
    its real-history base, and drop its incoming ref atomically."""
    bare = bare_path(git_root, snap.project)
    if not re.fullmatch(r"[A-Za-z0-9._-]+", job):
        raise GitError(f"job id {job!r} is no ref name")
    if repository is not None and not re.fullmatch(r"[A-Za-z0-9._-]+", repository):
        raise GitError(f"repository {repository!r} is no ref name")
    ref = job_ref(job) if repository is None else repo_ref(repository, job)
    # The real-history base: a clean commit is real history itself, a snapshot's is its parent.
    parent = git("--git-dir", str(bare), "rev-parse", "--verify",
                 f"{snap.commit}^{{commit}}" if snap.clean else f"{snap.commit}^").decode().strip()
    # One file per base needs no shared index or lock; replacement is atomic and survives restarts.
    atomic_write_text(_base_used_path(bare, parent), f"{time.time()}\n")
    git("--git-dir", str(bare), "update-ref", "--stdin",
        input=(f"create {ref} {snap.commit}\n" + (f"delete {snap.incoming}\n" if snap.incoming else "")
               + f"update {BASE_REFS}{parent} {parent}\n").encode())


def job_ref(job: str) -> str:
    return f"{JOB_REFS}{job}"


def repo_ref(repository: str, job: str) -> str:
    """The ref of job `job`'s commit of its second repository `repository`."""
    return f"{REPO_REFS}{repository}/{job}"


def sweep(git_root: str | os.PathLike[str], is_active: Callable[[str], bool], now: float, *,
          results_kept: Callable[[str], bool] | None = None) -> dict[str, int]:
    """Delete inactive-job refs, incoming refs older than `INCOMING_TTL_S`, base refs unused
    for `BASE_TTL_S`, and the result refs (`refs/queue/results/<job>/...`) of jobs whose results
    need not stay (`results_kept` false: none is waiting to be applied, or the wait expired) in
    every bare repository. A base directly under an active job is retained regardless of age.
    Returns the count of refs deleted per repository name."""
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
        kept: dict[str, bool] = {}
        for ref in refs:
            if ref.startswith(BASE_REFS):
                continue
            if ref.startswith(RESULT_REFS):
                job = ref[len(RESULT_REFS):].split("/", 1)[0]
                if job not in kept:
                    kept[job] = results_kept(job) if results_kept is not None else is_active(job)
                if not kept[job]:
                    gone.append(ref)
                continue
            if ref.startswith(INCOMING):
                stamp = ref[len(INCOMING):].split("-", 1)[0]
                if not stamp.isdigit() or now - int(stamp) > INCOMING_TTL_S:
                    gone.append(ref)
            elif ref.startswith(REPO_REFS):
                (active if is_active(ref.rsplit("/", 1)[-1]) else gone).append(ref)
            elif is_active(ref[len(JOB_REFS):]):
                active.append(ref)
            else:
                gone.append(ref)
        protected: set[str] = set()
        for ref in active:  # a snapshot's base is its parent; a clean job's commit is its own base
            for rev in (f"{ref}^", f"{ref}^{{commit}}"):
                try:
                    protected.add(git("--git-dir", str(bare), "rev-parse", "--verify", "--quiet", rev).decode().strip())
                except GitError:
                    pass  # a root commit has no parent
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


def gc(git_root: str | os.PathLike[str], log: Callable[[str], None]) -> None:
    """Git's automatic garbage collection (`gittree.gc_auto`) of every bare repository under
    `git_root`, in the foreground, with one line to `log` per repository: its elapsed time and
    outcome. No lock is taken: git's own locking lets a gc run beside a push, a ref update and a
    fetch (one gc at a time by `gc.pid`; repack writes the new pack before removing old ones; prune
    removes only unreachable loose objects older than `gc.pruneExpire`), as its automatic gc ran
    before the queue turned it off."""
    root = Path(git_root)
    if not root.is_dir():
        return
    for bare in sorted(root.glob("*.git")):
        if (bare / "HEAD").is_file():
            log(gc_auto(bare))


def describe(source: Any) -> str | None:
    """`project@commit[:12]` of a manifest's `source`, or None."""
    if isinstance(source, dict) and source.get("project") and source.get("commit"):
        return f"{source['project']}@{str(source['commit'])[:12]}"
    return None
