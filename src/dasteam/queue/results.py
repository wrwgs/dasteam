# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A writing shard's results: its declared writes as a commit on the queue's git server, and the
apply of that commit to the submitter's workspace (docs/queue.md, "Writes and results back").

The result of a writing shard W of a job with commit `C` is one commit `R` on the job's bare
repository, under `refs/queue/results/<job>/<shard>.<attempt>` (`result_ref`). Its parent `R^` is
W's base: `C` overlaid, in the order of the job's `after` edges, with the results of the writers W
runs after (`C` itself when there are none); its tree is the base with W's declared paths taken
from the tree W ran in. So the patch, `diff-tree R^ R`, names only W's declared paths: new,
changed and deleted files, as blobs (binary-safe), with git's modes (regular, executable,
symbolic link). R's message records the job, the shard and the declared paths (`META`).

- `make_result` writes R from a tree (a worker's checkout, or the submitter's tree for a writer
  that ran there) through a temporary index and object directory (`commit_result`), and pushes it
  (`push_result`, which a worker does without its checkout's lock). The tree's own
  index is copied only as git's stat cache; its index, `HEAD` and objects are never written.
- `apply_overlays` makes a checkout's content under each overlay's paths that of its result
  (index and working tree) before a shard after those writers runs there; `reset_paths` restores
  a writer's declared paths to the checkout's index before it starts (a retried attempt does not
  see the partial writes of the one before); `undeclared` lists what changed in a checkout outside
  the job's declared writes.
- `apply_result` is a pure function of the workspace's root, the result commit and the bare
  repository: it checks every file of the patch against the workspace first and writes all of
  them, or none when one clashes. It never writes the submitter's index, `HEAD`, stash or objects.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import time
from typing import Any, Iterable

from .gittree import GITLINK_MODE, GitError, git, git_env, remote_env

RESULT_REFS = "refs/queue/results/"
# A kept result stays this long after its job ended (as a history base does), then the sweep deletes it.
RESULT_TTL_S = 14 * 86400.0
# A result that could not be made or returned (EX_IOERR): the writes did not come back.
RESULT_EXIT = 74
LIST_MAX = 200
META = "queue-result: "
# Fixed names and dates: equal inputs give equal base and result commits.
_COMMITTER = {
    "GIT_AUTHOR_NAME": "dasteam queue", "GIT_AUTHOR_EMAIL": "queue@dasteam.invalid",
    "GIT_COMMITTER_NAME": "dasteam queue", "GIT_COMMITTER_EMAIL": "queue@dasteam.invalid",
    "GIT_AUTHOR_DATE": "1700000000 +0000", "GIT_COMMITTER_DATE": "1700000000 +0000",
}
_PUSH_TRIES = 3


class ResultError(Exception):
    """A result cannot be made, returned or applied; the message says why."""


# -- paths ---------------------------------------------------------------------------------------

def rel_path(path: str, workspace: str, root: str) -> str | None:
    """`path` (absolute, as the manifest keeps writes) relative to the repository root `root`
    (a real path), or None when it lies outside it. Symlinks along `path` are resolved so a path
    spelled through a symlink into the repository is accepted while an escaping symlink is
    refused."""
    if not path or not root:
        return None
    p = os.path.realpath(path)
    r = os.path.realpath(root)
    rel = os.path.relpath(p, r)
    if rel == os.curdir:
        return "."
    if rel == os.pardir or rel.startswith(os.pardir + os.sep) or os.path.isabs(rel):
        return None
    return rel


def classify_writes(manifest: dict[str, Any], root: str) -> dict[str, str]:
    """At submit, for a job with a commit (`manifest["source"]`): each shard's declared writes
    relative to the repository root (`source["writes"]`, the shards whose writes all lie inside
    it). Returns, for each task whose writes cannot come back as a result, why
    (`checks.submit_refusals` refuses it): `writes-outside` (a write outside the repository, in a
    second one: a result cannot carry it) or `writes-ignored` (a write the checkout's ignore rules
    exclude: it would not be in the result). Raises `GitError` when git fails."""
    src = manifest["source"]
    ws = str(manifest.get("workspace") or "")
    rels: dict[str, list[str]] = {}
    home: dict[str, str] = {}
    for s in manifest.get("shards") or []:
        writes = [str(w) for w in s.get("writes") or []]
        got = [rel_path(w, ws, root) for w in writes]
        if any(r is None for r in got):
            if s.get("kind") != "build":
                home[s["id"]] = "writes-outside"
            continue
        rel = [r for r in got if r is not None]
        rels[s["id"]] = rel
        if rel and s.get("kind") != "build":
            if "." in rel:
                home[s["id"]] = "writes-ignored"  # the whole repository: its ignored files too
                continue
            out = git("-C", root, "check-ignore", "-z", "--stdin", input=b"".join(os.fsencode(r) + b"\0" for r in rel),
                      ok_codes=(0, 1))
            if out.strip(b"\0"):
                home[s["id"]] = "writes-ignored"
    src["writes"] = rels
    return home


def result_ref(job: str, shard: str, attempt: int) -> str:
    """The ref of shard `shard`'s result in attempt `attempt` of job `job` (module docstring)."""
    if not re.fullmatch(r"[A-Za-z0-9._-]+", job):
        raise ResultError(f"job id {job!r} is no ref name")
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", shard) or "_"
    ref = f"{RESULT_REFS}{job}/{safe}.{int(attempt)}"
    git("check-ref-format", ref)
    return ref


def _under(path: str, roots: Iterable[str]) -> bool:
    return any(r == "." or path == r or path.startswith(r.rstrip("/") + "/") for r in roots)


# -- git helpers ---------------------------------------------------------------------------------

def _common_objects(top: str) -> str:
    common = git("-C", top, "rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
    return os.path.join(common, "objects")


def _tmp_env(tmp: str, alternates: list[str], index: str | None = None) -> dict[str, str]:
    objects = os.path.join(tmp, "objects")
    os.makedirs(objects, exist_ok=True)
    env = git_env(GIT_OBJECT_DIRECTORY=objects, GIT_ALTERNATE_OBJECT_DIRECTORIES=os.pathsep.join(alternates))
    if index is not None:
        env["GIT_INDEX_FILE"] = index
    return env


def _zero(oid: str) -> str:
    return "0" * len(oid)


def _index_entries(top: str, env: dict[str, str], paths: list[str]) -> list[tuple[str, str, str]]:
    """The stage-0 entries (mode, object, path) of the index `env` names under `paths`."""
    if not paths:
        return []
    out = git("-C", top, "--literal-pathspecs", "ls-files", "-s", "-z", "--", *paths, env=env)
    got = []
    for rec in out.split(b"\0"):
        if not rec:
            continue
        meta, path = rec.split(b"\t", 1)
        mode, oid, _stage = meta.decode().split()
        got.append((mode, oid, os.fsdecode(path)))
    return got


def _tree_entries(top: str, env: dict[str, str], commit: str, paths: list[str]) -> list[tuple[str, str, str]]:
    """The entries (mode, object, path) of `commit`'s tree under `paths`."""
    if not paths:
        return []
    out = git("-C", top, "--literal-pathspecs", "ls-tree", "-r", "-z", "--full-tree", commit, "--", *paths, env=env)
    got = []
    for rec in out.split(b"\0"):
        if not rec:
            continue
        meta, path = rec.split(b"\t", 1)
        mode, _typ, oid = meta.decode().split()
        got.append((mode, oid, os.fsdecode(path)))
    return got


def _replace(top: str, env: dict[str, str], paths: list[str], new: list[tuple[str, str, str]]) -> list[str]:
    """Make the index `env` names hold exactly `new` under `paths`; the paths it dropped."""
    old = _index_entries(top, env, paths)
    keep = {p for _, _, p in new}
    dropped = [p for _, _, p in old if p not in keep]
    lines = [f"0 {_zero(oid)}\t{p}".encode() for _, oid, p in old]
    lines += [f"{mode} {oid}\t{p}".encode() for mode, oid, p in new]
    if lines:
        git("-C", top, "update-index", "-z", "--index-info", env=env, input=b"\0".join(lines) + b"\0")
    return dropped


def _base(top: str, env: dict[str, str], commit: str, overlays: list[dict[str, Any]], tmp: str) -> str:
    """W's base commit (module docstring): `commit` overlaid with `overlays` in their order."""
    if not overlays:
        return commit
    index = os.path.join(tmp, "base.index")
    benv = {**env, "GIT_INDEX_FILE": index}
    git("-C", top, "read-tree", commit, env=benv)
    for ov in overlays:
        paths = [str(p) for p in ov.get("paths") or []]
        _replace(top, benv, paths, _tree_entries(top, benv, str(ov["commit"]), paths))
    tree = git("-C", top, "write-tree", env=benv).decode().strip()
    return git("-C", top, "commit-tree", tree, "-p", commit, "-m", "queue result base",
               env={**benv, **_COMMITTER}).decode().strip()


def _diff(top: str, env: dict[str, str], a: str, b: str) -> list[dict[str, str]]:
    """The files that differ between trees or commits `a` and `b`: old/new mode and object, status
    (A, M, D, T) and path."""
    out = git("-C", top, "diff-tree", "-r", "-z", "--no-renames", a, b, env=env)
    parts = out.split(b"\0")
    got = []
    i = 0
    while i + 1 < len(parts):
        meta = parts[i].decode()
        if not meta.startswith(":"):
            i += 1
            continue
        old_mode, new_mode, old, new, status = meta[1:].split()
        got.append({"old_mode": old_mode, "new_mode": new_mode, "old": old, "new": new,
                    "status": status[0], "path": os.fsdecode(parts[i + 1])})
        i += 2
    return got


# -- making a result -----------------------------------------------------------------------------

def make_result(top: str, *, url: str, ref: str, token: str | None = None, alternates: list[str] | None = None,
                **what: Any) -> dict[str, Any]:
    """`commit_result` (`what`: its other arguments), then `push_result`. Raises `ResultError`."""
    with tempfile.TemporaryDirectory(prefix="queue-result-") as tmp:
        got = commit_result(top, tmp, alternates=alternates, **what)
        push_result(top, tmp, got, url=url, ref=ref, token=token, alternates=alternates)
    return got


def commit_result(top: str, tmp: str, *, commit: str, overlays: list[dict[str, Any]], paths: list[str],
                  job: str, shard: str, max_file_bytes: int, max_total_bytes: int,
                  alternates: list[str] | None = None, outputs: list[str] | None = None) -> dict[str, Any]:
    """Shard `shard`'s result from the tree at `top` (module docstring), its new objects in the
    directory `tmp`, which the caller keeps until `push_result`: `{commit, base,
    files: [[status, path]...] (first LIST_MAX), n_files, bytes}`; `commit` None when it changed
    nothing under `paths` (there is nothing to push). `alternates`: object directories besides the
    tree's own that hold `commit` and the overlays (the bare repository, for the
    submitter's tree). `outputs`, for a tree whose files do not otherwise reach the workspace (a
    checkout): the job's build outputs; the files under `paths` the tree's ignore rules exclude,
    other than those, are not in the result and are listed (`ignored`, first LIST_MAX, and
    `n_ignored`). Only this reads the tree's index and files. Raises `ResultError`."""
    try:
        env = _tmp_env(tmp, [_common_objects(top), *(alternates or [])])
        base = _base(top, env, commit, overlays, tmp)
        # The tree's index as git's stat cache (mtime kept), then the declared paths from the
        # working tree: only changed files are read.
        stat_index = os.path.join(tmp, "stat.index")
        real = git("-C", top, "rev-parse", "--path-format=absolute", "--git-path", "index").decode().strip()
        if os.path.isfile(real):
            shutil.copy2(real, stat_index)
        senv = {**env, "GIT_INDEX_FILE": stat_index}
        present = [p for p in paths if p == "." or os.path.lexists(os.path.join(top, p))
                   or _index_entries(top, senv, [p])]
        if present:
            git("-C", top, "--literal-pathspecs", "-c", "core.checkStat=minimal", "-c", "core.trustctime=false",
                "add", "--all", "--", *present, env=senv)
        new = _index_entries(top, senv, paths)
        ignored: list[str] = []
        if outputs is not None and present:
            out = git("-C", top, "--literal-pathspecs", "ls-files", "-z", "--others", "--ignored",
                      "--exclude-standard", "--", *present, env=senv)
            ignored = [p for p in (os.fsdecode(x) for x in out.split(b"\0") if x) if not _under(p, outputs)]
        if any(m == GITLINK_MODE.decode() for m, _, _ in new):
            raise ResultError("a declared write holds a submodule (gitlink)")
        renv = {**env, "GIT_INDEX_FILE": os.path.join(tmp, "result.index")}
        git("-C", top, "read-tree", base, env=renv)
        _replace(top, renv, paths, new)
        tree = git("-C", top, "write-tree", env=renv).decode().strip()
        files = _diff(top, env, base, tree)
        unreturned = {"ignored": ignored[:LIST_MAX], "n_ignored": len(ignored)} if ignored else {}
        if not files:
            return {"commit": None, "base": base, "files": [], "n_files": 0, "bytes": 0, **unreturned}
        sizes = _sizes(top, env, [f["new"] for f in files if f["status"] != "D"])
        total = 0
        for f in files:
            n = sizes.get(f["new"], 0) if f["status"] != "D" else 0
            if n > max_file_bytes:
                raise ResultError(f"written file {f['path']} is {n} bytes, over the {max_file_bytes}-byte limit "
                                  "for a result (submit_untracked_max_mib)")
            total += n
        if total > max_total_bytes:
            raise ResultError(f"written files total {total} bytes, over the {max_total_bytes}-byte limit "
                              "for a result (submit_untracked_total_mib)")
        meta = json.dumps({"job": job, "shard": shard, "paths": paths}, sort_keys=True)
        rc = git("-C", top, "commit-tree", tree, "-p", base, "-m", f"queue result of {job}/{shard}\n\n{META}{meta}",
                 env={**env, **_COMMITTER}).decode().strip()
    except (GitError, OSError) as e:
        raise ResultError(str(e)) from e
    return {"commit": rc, "base": base, "files": [[f["status"], f["path"]] for f in files[:LIST_MAX]],
            "n_files": len(files), "bytes": total, **unreturned}


def push_result(top: str, tmp: str, result: dict[str, Any], *, url: str, ref: str, token: str | None = None,
                alternates: list[str] | None = None) -> None:
    """Push the `result` that `commit_result` left in `tmp` to `url` as `ref` (nothing when it has no
    commit). It reads objects only, neither the index nor the files of the tree at `top`. `token`:
    the store server's, for an http(s) `url` (`gittree.remote_env`). Raises `ResultError`."""
    if not result.get("commit"):
        return
    try:
        env = _tmp_env(tmp, [_common_objects(top), *(alternates or [])])
        _push(top, {**env, **remote_env(url, token)}, url, f"{result['commit']}:{ref}")
    except (GitError, OSError) as e:
        raise ResultError(str(e)) from e


def _sizes(top: str, env: dict[str, str], oids: list[str]) -> dict[str, int]:
    if not oids:
        return {}
    out = git("-C", top, "cat-file", "--batch-check=%(objectname) %(objectsize)", env=env,
              input="".join(f"{o}\n" for o in oids).encode())
    got = {}
    for line in out.decode().splitlines():
        oid, n = line.split()
        got[oid] = int(n)
    return got


# A failed push is tried again only when git's message says the transport failed (the network,
# the connection, the remote end gone): that may pass. A rejected ref, a denied access and a local
# object error would fail again the same way, so they fail at once (exit `RESULT_EXIT`). The
# final verdicts are checked first: an authentication failure also ends the connection, and an
# HTTP server's refusal (4xx) is final.
_PUSH_FINAL = re.compile(r"rejected|denied|already exists|not a valid object|bad object|missing object|"
                         r"does not appear to be a git repository|unpack failed|corrupt|"
                         r"authentication failed|could not read username|returned error: 4\d\d", re.I)
_PUSH_TRANSPORT = re.compile(r"connection (reset|refused|closed|timed out)|timed out|could not resolve|"
                             r"name resolution|network is unreachable|early eof|hung up unexpectedly|"
                             r"broken pipe|rpc failed|ssh: connect to host|kex_exchange_identification|"
                             r"could not read from remote repository|unable to access", re.I)


def _transport_error(message: str) -> bool:
    return not _PUSH_FINAL.search(message) and bool(_PUSH_TRANSPORT.search(message))


def _push(top: str, env: dict[str, str], url: str, refspec: str) -> None:
    """Push `refspec` to `url`; a transport failure is tried again, `_PUSH_TRIES` times in all
    (`_transport_error`), any other fails at once."""
    for i in range(_PUSH_TRIES):
        try:
            git("-C", top, "-c", "core.hooksPath=/dev/null", "-c", "push.negotiate=true",
                "push", "--quiet", "--no-verify", url, refspec, env=env)
            return
        except GitError as e:
            if i + 1 == _PUSH_TRIES or not _transport_error(str(e)):
                raise
            time.sleep(1.0 + i)


# -- a checkout before and after a shard ---------------------------------------------------------

def needs_reset(top: str, paths: list[str]) -> bool:
    """Whether `reset_paths` would change a file of the checkout at `top`. It only reads the
    checkout. Raises `GitError`."""
    if not paths:
        return False
    env = git_env()
    return bool(git("-C", top, "--literal-pathspecs", "ls-files", "-z", "--modified", "--deleted", "--", *paths, env=env)
                or git("-C", top, "--literal-pathspecs", "clean", "-ffdn", "--", *paths, env=env))


def reset_paths(top: str, paths: list[str]) -> None:
    """Restore `paths` of the checkout at `top` to its index: tracked files as there, untracked,
    not ignored files removed. Raises `GitError`."""
    if not paths:
        return
    env = git_env()
    tracked = _index_entries(top, env, paths)
    if tracked:
        git("-C", top, "checkout-index", "-f", "-u", "-z", "--stdin", env=env,
            input=b"".join(os.fsencode(p) + b"\0" for _, _, p in tracked))
    git("-C", top, "--literal-pathspecs", "clean", "-ffdq", "--", *paths, env=env)


def apply_overlays(top: str, overlays: list[dict[str, Any]]) -> None:
    """Make the checkout at `top` hold each overlay's result under its paths, in order: its index
    entries there are the result's, and so are its files (untracked, not ignored files there go).
    The result commits must be in the checkout's objects. Raises `GitError`."""
    env = git_env()
    for ov in overlays:
        paths = [str(p) for p in ov.get("paths") or []]
        new = _tree_entries(top, env, str(ov["commit"]), paths)
        for p in _replace(top, env, paths, new):
            try:
                os.unlink(os.path.join(top, p))
            except FileNotFoundError:
                pass
            except IsADirectoryError:
                shutil.rmtree(os.path.join(top, p))
        git("-C", top, "--literal-pathspecs", "clean", "-ffdq", "--", *paths, env=env)
        if new:
            git("-C", top, "checkout-index", "-f", "-u", "-z", "--stdin", env=env,
                input=b"".join(os.fsencode(p) + b"\0" for _, _, p in new))


def undeclared(top: str, declared: list[str]) -> list[str]:
    """The files of the checkout at `top` that differ from its index, or are untracked and not
    ignored, outside `declared` (paths relative to `top`). Raises `GitError`."""
    out = git("-C", top, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames",
              "--ignore-submodules=all")
    got = []
    for rec in out.split(b"\0"):
        if len(rec) < 4:
            continue
        xy, path = rec[:2].decode(), os.fsdecode(rec[3:])
        if (xy == "??" or xy[1] != " ") and not _under(path, declared):
            got.append(path)
    return got


# -- applying a result to the workspace ----------------------------------------------------------

def result_meta(bare: str, commit: str) -> dict[str, Any]:
    """The job, shard and declared paths result `commit` records (`META`)."""
    msg = git("--git-dir", bare, "log", "-1", "--format=%B", commit).decode()
    for line in msg.splitlines():
        if line.startswith(META):
            got = json.loads(line[len(META):])
            if isinstance(got, dict):
                return got
    raise ResultError(f"{commit} is no queue result")


def _blob_id(data: bytes, oid_len: int) -> str:
    h = hashlib.sha1() if oid_len == 40 else hashlib.sha256()
    h.update(b"blob %d\0" % len(data))
    h.update(data)
    return h.hexdigest()


class _Clash(Exception):
    """A target of the patch changed between the check and the write (the user edited, created or
    removed it): the workspace is put back and the result kept, with that file as the clash."""


class _Blocked(Exception):
    """A component of a path's parent in the workspace is not a directory (a symbolic link, a
    file): nothing is written or deleted through it, whatever `force` says."""


_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_STAGE = ".queue-apply-"


def _open_dir(root_fd: int, parts: list[str], created: list[str] | None = None) -> int:
    """A descriptor of the directory `parts` below `root_fd`, each component opened in the one
    before without following a symbolic link, so that no write or delete through it leaves the
    workspace. `created`: missing components are made and recorded there (paths relative to the
    root, in order); None: a missing one raises `FileNotFoundError`. Raises `_Blocked`."""
    fd = os.dup(root_fd)
    try:
        for i, name in enumerate(parts):
            try:
                try:
                    nfd = os.open(name, _DIR_FLAGS, dir_fd=fd)
                except FileNotFoundError:
                    if created is None:
                        raise
                    os.mkdir(name, 0o777, dir_fd=fd)
                    created.append("/".join(parts[:i + 1]))
                    nfd = os.open(name, _DIR_FLAGS, dir_fd=fd)
            except OSError as e:
                if e.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise _Blocked("/".join(parts[:i + 1])) from e
                raise
            os.close(fd)
            fd = nfd
        return fd
    except BaseException:
        os.close(fd)
        raise


class _Dirs:
    """The parent directories of a patch's files, opened once each (`_open_dir`)."""

    def __init__(self, root: str) -> None:
        self.root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        self.fds: dict[str, int] = {}
        self.created: list[str] = []

    def parent(self, path: str, *, create: bool = False) -> tuple[int, str]:
        """The descriptor of `path`'s parent and `path`'s last component."""
        parts = path.split("/")
        key = "/".join(parts[:-1])
        if key not in self.fds:
            self.fds[key] = _open_dir(self.root_fd, parts[:-1], self.created if create else None)
        return self.fds[key], parts[-1]

    def close(self) -> None:
        for fd in self.fds.values():
            os.close(fd)
        os.close(self.root_fd)


def _ident(st: os.stat_result) -> tuple[int, int, int, int, int]:
    """What tells a file from the same file changed: inode, device, mode, size, modification time.
    (Its change time also moves when it is renamed, so it is compared before the rename.)"""
    return (st.st_ino, st.st_dev, st.st_mode, st.st_size, st.st_mtime_ns)


def _workspace_state(root: str, paths: list[str], oid_len: int,
                     stats: dict[str, os.stat_result] | None = None) -> dict[str, tuple[str, str | None] | None]:
    """Each path's state in the workspace at `root`: None (absent), (`dir`, None), (`blocked`,
    None) when a parent component is not a directory (`_Blocked`), or its git mode and blob id (a
    file hashed as git would add it there, with the checkout's filters). `stats`: the `lstat` of
    each existing path, taken before it is read (`_write` requires it unchanged)."""
    got: dict[str, tuple[str, str | None] | None] = {}
    regular: list[str] = []
    dirs = _Dirs(root)
    try:
        for p in paths:
            try:
                pfd, name = dirs.parent(p)
                st = os.stat(name, dir_fd=pfd, follow_symlinks=False)
            except FileNotFoundError:
                got[p] = None
                continue
            except _Blocked:
                got[p] = ("blocked", None)
                continue
            if stats is not None:
                stats[p] = st
            if stat.S_ISLNK(st.st_mode):
                got[p] = ("120000", _blob_id(os.fsencode(os.readlink(name, dir_fd=pfd)), oid_len))
            elif stat.S_ISDIR(st.st_mode):
                got[p] = ("dir", None)
            elif stat.S_ISREG(st.st_mode):
                got[p] = ("100755" if st.st_mode & stat.S_IXUSR else "100644", None)
                regular.append(p)
            else:
                got[p] = ("other", None)
    finally:
        dirs.close()
    if regular:
        out = git("-C", root, "hash-object", "--stdin-paths", input="".join(f"{p}\n" for p in regular).encode())
        for p, oid in zip(regular, out.decode().split()):
            mode = got[p][0]  # type: ignore[index]
            got[p] = (mode, oid)
    return got


def _same(cur: tuple[str, str | None] | None, mode: str, oid: str) -> bool:
    if set(mode) == {"0"}:
        return cur is None
    return cur is not None and cur == (mode, oid)


def _expected(meta: dict[str, Any], files: list[dict[str, str]], *, job: str, shard: str,
              paths: list[str]) -> None:
    """Refuse a result that is not what the caller expects of shard `shard` of job `job` (from its
    manifest, not from the commit): another job's or shard's, or one with a file outside the
    shard's declared `paths`, or a path that is no plain relative path of the workspace."""
    if meta.get("job") != job or meta.get("shard") != shard:
        raise ResultError(f"the commit is the result of {meta.get('job')}/{meta.get('shard')}, not of {job}/{shard}")
    for f in files:
        p = f["path"]
        parts = p.split("/")
        if any(c in ("", ".", "..") or c.casefold() == ".git" for c in parts):
            raise ResultError(f"the result names {p!r}, which is no path in the workspace")
        if not _under(p, paths):
            raise ResultError(f"the result changes {p}, outside the writes declared for {shard} ({', '.join(paths)})")


def apply_result(root: str, bare: str, commit: str, *, job: str, shard: str, paths: list[str],
                 force: bool = False) -> dict[str, Any]:
    """Apply result `commit` of the bare repository `bare`, expected to be shard `shard`'s of job
    `job` with declared writes `paths` (`_expected`, else nothing is touched), to the workspace
    whose repository root is `root` (module docstring): `{state, files, already, clashes,
    overwritten}`. `state` is `applied` (every file of the patch is now as in the result: `files`
    written, `already` found so) or `kept` (nothing written: `clashes` names each file that is
    neither as in the result's base nor as in the result). `force` writes the clashing files too
    (`overwritten`); a directory where the result has a file, and a file under a parent that is
    not a directory (a symbolic link), stay clashes. Raises `ResultError` (refused, git failed,
    the root is gone, a write failed: then the workspace is as before)."""
    try:
        if not os.path.isdir(root):
            raise ResultError(f"the workspace's repository root {root} is gone")
        meta = result_meta(bare, commit)
        files = _diff(root, git_env(GIT_DIR=bare), f"{commit}^", commit)
        _expected(meta, files, job=job, shard=shard, paths=paths)
        if not files:
            return {"state": "applied", "files": 0, "already": 0, "clashes": [], "overwritten": []}
        seen: dict[str, os.stat_result] = {}
        cur = _workspace_state(root, [f["path"] for f in files], len(commit), seen)
        todo, already, clashes, overwritten = [], 0, [], []
        for f in files:
            c = cur[f["path"]]
            if _same(c, f["new_mode"], f["new"]):
                already += 1
            elif _same(c, f["old_mode"], f["old"]):
                todo.append(f)
            elif force and (c is None or c[0] not in ("dir", "blocked", "other")):
                todo.append(f)
                overwritten.append(f["path"])
            else:
                clashes.append(f["path"])
        if clashes:
            return {"state": "kept", "files": 0, "already": already, "clashes": clashes[:LIST_MAX],
                    "n_clashes": len(clashes), "overwritten": []}
        try:
            _write(root, bare, commit, todo, paths, seen)
        except _Clash as e:
            return {"state": "kept", "files": 0, "already": already, "clashes": [str(e)], "n_clashes": 1,
                    "overwritten": [], "changed_during_apply": True}
    except _Blocked as e:
        raise ResultError(f"{e} in the workspace is no directory: nothing written") from e
    except (GitError, OSError, ValueError) as e:
        raise ResultError(str(e)) from e
    return {"state": "applied", "files": len(todo), "already": already, "clashes": [],
            "overwritten": overwritten[:LIST_MAX]}


def leftover_lines(root: str, bare: str, commit: str, *, job: str, shard: str, paths: list[str]) -> list[str]:
    """Report `.queue-apply-*` entries left by an interrupted apply in the parent directories of
    this result's patch targets, one line each. A name with `-old-` holds an original target set
    aside; another is staged new content. Reading goes through the same no-follow parent
    descriptors as the apply; a missing or blocked parent has nothing to report in this
    workspace. Nothing is restored, deleted or applied here."""
    meta = result_meta(bare, commit)
    files = _diff(root, git_env(GIT_DIR=bare), f"{commit}^", commit)
    _expected(meta, files, job=job, shard=shard, paths=paths)
    dirs = _Dirs(root)
    got: list[str] = []
    seen: set[str] = set()
    try:
        for f in files:
            path = f["path"]
            parent = path.rpartition("/")[0]
            if parent in seen:
                continue
            seen.add(parent)
            try:
                pfd, _ = dirs.parent(path)
            except (FileNotFoundError, _Blocked):
                continue
            for name in os.listdir(pfd):
                if not name.startswith(_STAGE):
                    continue
                rel = f"{parent}/{name}" if parent else name
                if "-old-" in name:
                    what, how = "original file set aside by", "rename it back to"
                else:
                    what, how = "staged new file from", "rename it to"
                got.append(f"{shard}: leftover {rel}: {what} an interrupted apply; inspect it, "
                           f"then {how} its target beside it or delete it yourself")
    finally:
        dirs.close()
    return sorted(got)


def _write(root: str, bare: str, commit: str, todo: list[dict[str, str]], declared: list[str],
           seen: dict[str, os.stat_result]) -> None:
    """Write the patch's files `todo` into the workspace at `root`, all or nothing. Each added or
    changed file is first written beside its target under a temporary name, from a checkout of
    the result outside the workspace (git's modes, symbolic links and filters); a failure there
    removes them and leaves the workspace as it was. Then each target there is renamed aside and
    each new file linked into place (`os.link`, which fails where a file appeared, unlike a
    rename) and its temporary name removed; a failure there puts everything back. A target that
    changed since the check (`seen`, the check's `lstat`: changed before the rename aside, other
    than its name after it, appeared or gone) is put back the same way and raised as `_Clash`,
    so an edit of the user's meanwhile is never lost. A file system that refuses hard links fails
    the apply (there is no rename instead: it would replace a file that appeared). Only then are
    the targets renamed aside (the deleted files among them) removed, and the directories below a
    declared path that became empty. Every step goes through descriptors of the parent
    directories opened without following a symbolic link (`_Dirs`)."""
    put = [f["path"] for f in todo if f["status"] != "D"]
    tag = f"{_STAGE}{os.getpid()}-{time.monotonic_ns()}"
    with tempfile.TemporaryDirectory(prefix="queue-apply-") as tmp:
        staged = os.path.join(tmp, "result")
        if put:
            env = git_env(GIT_DIR=bare, GIT_WORK_TREE=root, GIT_INDEX_FILE=os.path.join(tmp, "index"))
            git("read-tree", commit, env=env)
            git("checkout-index", "-f", "-z", "--stdin", f"--prefix={staged}/", env=env, cwd=root,
                input=b"".join(os.fsencode(p) + b"\0" for p in put))
        dirs = _Dirs(root)
        temps: list[tuple[int, str]] = []  # written beside their targets
        aside: list[tuple[int, str, str]] = []  # (dir, target, its name aside)
        placed: list[tuple[int, str]] = []
        try:
            try:
                for i, p in enumerate(put):
                    pfd, name = dirs.parent(p, create=True)
                    t = f"{tag}-{i}"
                    src = os.path.join(staged, p)
                    if os.path.islink(src):
                        os.symlink(os.readlink(src), t, dir_fd=pfd)
                    else:
                        mode = 0o777 if os.stat(src).st_mode & stat.S_IXUSR else 0o666
                        fd = os.open(t, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode, dir_fd=pfd)
                        temps.append((pfd, t))
                        with os.fdopen(fd, "wb") as out, open(src, "rb") as inp:
                            shutil.copyfileobj(inp, out)
                        continue
                    temps.append((pfd, t))
                for i, f in enumerate(todo):
                    p = f["path"]
                    pfd, name = dirs.parent(p, create=f["status"] != "D")
                    try:
                        st = os.stat(name, dir_fd=pfd, follow_symlinks=False)
                    except FileNotFoundError:
                        if p in seen:
                            raise _Clash(p) from None  # removed meanwhile
                        continue
                    was = seen.get(p)
                    if was is None or _ident(st) != _ident(was) or st.st_ctime_ns != was.st_ctime_ns:
                        raise _Clash(p)  # created or changed meanwhile
                    old = f"{tag}-old-{i}"
                    try:
                        os.rename(name, old, src_dir_fd=pfd, dst_dir_fd=pfd)
                    except FileNotFoundError:
                        raise _Clash(p) from None
                    aside.append((pfd, name, old))
                    if _ident(os.stat(old, dir_fd=pfd, follow_symlinks=False)) != _ident(was):
                        raise _Clash(p)  # changed between the stat and the rename
                for (pfd, t), p in zip(temps, put):
                    name = p.rsplit("/", 1)[-1]
                    try:
                        os.link(t, name, src_dir_fd=pfd, dst_dir_fd=pfd, follow_symlinks=False)
                    except FileExistsError:
                        raise _Clash(p) from None  # created meanwhile
                    except OSError as e:
                        if e.errno in (errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP):
                            raise ResultError(f"the workspace's file system refuses a hard link for {p}: "
                                              f"{e.strerror}") from e
                        raise
                    placed.append((pfd, name))
                    os.unlink(t, dir_fd=pfd)
            except BaseException:
                _undo(dirs, temps, aside, placed)
                raise
            for pfd, _, old in aside:
                os.unlink(old, dir_fd=pfd)
            for p in (f["path"] for f in todo if f["status"] == "D"):
                _prune(dirs, p, declared)
        finally:
            dirs.close()


def _undo(dirs: _Dirs, temps: list[tuple[int, str]], aside: list[tuple[int, str, str]],
          placed: list[tuple[int, str]]) -> None:
    """Put the workspace back as before `_write` (its failure is what is reported)."""
    for pfd, name in reversed(placed):
        os.unlink(name, dir_fd=pfd)
    for pfd, name, old in reversed(aside):
        os.rename(old, name, src_dir_fd=pfd, dst_dir_fd=pfd)
    for pfd, t in temps:
        try:
            os.unlink(t, dir_fd=pfd)
        except FileNotFoundError:
            pass
    for rel in reversed(dirs.created):
        parts = rel.split("/")
        pfd = _open_dir(dirs.root_fd, parts[:-1])
        try:
            os.rmdir(parts[-1], dir_fd=pfd)
        finally:
            os.close(pfd)


def _prune(dirs: _Dirs, path: str, declared: list[str]) -> None:
    """Remove the directories of deleted file `path` that became empty, below a declared path."""
    parts = path.split("/")[:-1]
    while parts and _under("/".join(parts), declared) and "/".join(parts) not in declared:
        try:
            pfd = _open_dir(dirs.root_fd, parts[:-1])
        except (FileNotFoundError, _Blocked):
            return
        try:
            os.rmdir(parts[-1], dir_fd=pfd)
        except OSError:
            return
        finally:
            os.close(pfd)
        parts = parts[:-1]


def reader(root: str, into: str) -> str:
    """An empty bare repository at `into` that borrows the objects of the checkout at `root` (as
    its alternates), into which a machine fetches results from the git server (`fetch`) to apply
    them to that checkout or print their patches: the checkout's own object store is not written,
    and the fetch sends only what it lacks of the job's commit and the result."""
    git("init", "--quiet", "--bare", into)
    common = git("-C", root, "rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
    with open(os.path.join(into, "objects", "info", "alternates"), "w", encoding="utf-8") as f:
        f.write(os.path.join(common, "objects") + "\n")
    return into


def fetch(bare: str, url: str, commit: str, token: str | None = None) -> None:
    """Fetch result `commit` (with its parent, the job's commit) from the project's repository
    `url` on the git server into `bare` (`reader`), with the store server's `token` for an http(s)
    `url` (`gittree.remote_env`); `GitError` when the server no longer has it or cannot be
    reached."""
    git("--git-dir", bare, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", url, commit,
        env=git_env(**remote_env(url, token)))


def diff_text(bare: str, commit: str) -> bytes:
    """Result `commit`'s patch as `git diff --binary` prints it (for `git apply --3way`)."""
    return git("--git-dir", bare, "diff", "--binary", "--no-renames", f"{commit}^", commit)


def summary(result: dict[str, Any] | None, job: str, shard: str) -> str | None:
    """One line for a writing shard's result (`queue status`, the result mail), or None."""
    if not isinstance(result, dict):
        return None
    if result.get("error"):
        return f"writes of {shard} not returned: {result['error']}"
    und = result.get("undeclared") or []
    more = f"{', '.join(und[:5])}{' ...' if len(und) > 5 else ''}"
    if "n_files" not in result:  # no writer: what it wrote undeclared, if anything
        return f"undeclared writes of {shard}, not applied: {more}" if und else None
    parts = []
    ap = result.get("apply") or {}
    n = int(result.get("n_files") or 0)
    state = ap.get("state")
    if result.get("home"):
        parts.append(f"{n} files written in the workspace")
    elif n == 0:
        parts.append("no files written")
    elif state == "applied":
        parts.append(f"applied {n} files" + (f" ({len(ap.get('overwritten') or [])} overwritten)"
                                              if ap.get("overwritten") else ""))
    elif state == "kept" and ap.get("reason"):
        parts.append(f"kept: {ap['reason']} (queue apply {job} --shard {shard})")
    elif state == "kept":
        clashes = ap.get("clashes") or []
        parts.append(f"kept: clash in {', '.join(clashes[:5])}{' ...' if len(clashes) > 5 else ''} "
                     f"(queue apply {job} --shard {shard})")
    elif state == "error":
        parts.append(f"kept: {ap.get('error')} (queue apply {job} --shard {shard})")
    else:
        parts.append(f"{n} files to apply")
    if und:
        parts.append(f"undeclared writes not applied: {more}")
    ign = result.get("ignored") or []
    if ign:
        n = int(result.get("n_ignored") or len(ign))
        parts.append(f"{n} not returned (ignored): {', '.join(ign[:5])}{' ...' if n > 5 else ''}")
    return f"writes of {shard}: " + "; ".join(parts)


def summaries(job: dict[str, Any]) -> list[str]:
    """The `summary` line of each of the job's shards with a result, in row order."""
    got = []
    for sh in job.get("shards") or []:
        if sh.get("instance_of"):
            continue
        line = summary(sh.get("result"), str(job["id"]), str(sh["shard_id"]))
        if line:
            got.append(line)
    return got
