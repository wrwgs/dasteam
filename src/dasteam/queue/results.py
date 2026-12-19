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
  that ran there) through a temporary index and object directory, and pushes it. The tree's own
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

import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import time
from typing import Any, Iterable

from .gittree import GITLINK_MODE, GitError, git, git_env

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
    """`path` (absolute, normalised, as the manifest keeps writes) relative to the repository root
    `root` (a real path), or None when it lies outside it. The workspace may be named through a
    symbolic link; its real path replaces it."""
    ws = os.path.normpath(workspace)
    p = os.path.normpath(path)
    if p == ws or p.startswith(ws.rstrip(os.sep) + os.sep):
        p = os.path.realpath(ws) + p[len(ws):]
    else:
        p = os.path.realpath(p)
    rel = os.path.relpath(p, root)
    if rel == os.curdir:
        return "."
    if rel == os.pardir or rel.startswith(os.pardir + os.sep) or os.path.isabs(rel):
        return None
    return rel


def classify_writes(manifest: dict[str, Any], root: str) -> None:
    """At submit, for a job with a commit (`manifest["source"]`): each shard's declared writes
    relative to the repository root (`source["writes"]`, the shards whose writes all lie inside
    it), and for a writer that is no build and must stay on the submitter's host the reason
    (`source["writes_home"]`): `writes-outside` (a write outside the repository: a result cannot
    carry it) or `writes-ignored` (a write the checkout's ignore rules exclude: it would not be in
    the result). Raises `GitError` when git fails."""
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
    src["writes_home"] = home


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

def make_result(top: str, *, url: str, ref: str, commit: str, overlays: list[dict[str, Any]], paths: list[str],
                job: str, shard: str, max_file_bytes: int, max_total_bytes: int,
                alternates: list[str] | None = None, outputs: list[str] | None = None) -> dict[str, Any]:
    """Shard `shard`'s result from the tree at `top` (module docstring), pushed to `url` as `ref`:
    `{commit, base, files: [[status, path]...] (first LIST_MAX), n_files, bytes}`; `commit` None
    when it changed nothing under `paths` (nothing is pushed). `alternates`: object directories
    besides the tree's own that hold `commit` and the overlays (the bare repository, for the
    submitter's tree). `outputs`, for a tree whose files do not otherwise reach the workspace (a
    checkout): the job's build outputs; the files under `paths` the tree's ignore rules exclude,
    other than those, are not in the result and are listed (`ignored`, first LIST_MAX, and
    `n_ignored`). Raises `ResultError`."""
    try:
        with tempfile.TemporaryDirectory(prefix="queue-result-") as tmp:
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
            _push(top, env, url, f"{rc}:{ref}")
    except (GitError, OSError) as e:
        raise ResultError(str(e)) from e
    return {"commit": rc, "base": base, "files": [[f["status"], f["path"]] for f in files[:LIST_MAX]],
            "n_files": len(files), "bytes": total, **unreturned}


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


def _push(top: str, env: dict[str, str], url: str, refspec: str) -> None:
    """Push `refspec` to `url`; a failure is tried again, `_PUSH_TRIES` times in all (a transport
    error may pass)."""
    for i in range(_PUSH_TRIES):
        try:
            git("-C", top, "-c", "core.hooksPath=/dev/null", "-c", "push.negotiate=true",
                "push", "--quiet", "--no-verify", url, refspec, env=env)
            return
        except GitError:
            if i + 1 == _PUSH_TRIES:
                raise
            time.sleep(1.0 + i)


# -- a checkout before and after a shard ---------------------------------------------------------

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


def _workspace_state(root: str, paths: list[str], oid_len: int) -> dict[str, tuple[str, str | None] | None]:
    """Each path's state in the workspace at `root`: None (absent), (`dir`, None), or its git mode
    and blob id (a file hashed as git would add it there, with the checkout's filters)."""
    got: dict[str, tuple[str, str | None] | None] = {}
    regular: list[str] = []
    for p in paths:
        full = os.path.join(root, p)
        try:
            st = os.lstat(full)
        except FileNotFoundError:
            got[p] = None
            continue
        except NotADirectoryError:
            got[p] = ("blocked", None)  # a parent is a file
            continue
        if stat.S_ISLNK(st.st_mode):
            got[p] = ("120000", _blob_id(os.fsencode(os.readlink(full)), oid_len))
        elif stat.S_ISDIR(st.st_mode):
            got[p] = ("dir", None)
        elif stat.S_ISREG(st.st_mode):
            got[p] = ("100755" if st.st_mode & stat.S_IXUSR else "100644", None)
            regular.append(p)
        else:
            got[p] = ("other", None)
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


def apply_result(root: str, bare: str, commit: str, *, force: bool = False) -> dict[str, Any]:
    """Apply result `commit` of the bare repository `bare` to the workspace whose repository root
    is `root` (module docstring): `{state, files, already, clashes, overwritten}`. `state` is
    `applied` (every file of the patch is now as in the result: `files` written, `already` found
    so) or `kept` (nothing written: `clashes` names each file that is neither as in the result's
    base nor as in the result). `force` writes the clashing files too (`overwritten`); a directory
    where the result has a file stays a clash. Raises `ResultError` (git failed, the root is gone)."""
    try:
        if not os.path.isdir(root):
            raise ResultError(f"the workspace's repository root {root} is gone")
        meta = result_meta(bare, commit)
        files = _diff(root, git_env(GIT_DIR=bare), f"{commit}^", commit)
        if not files:
            return {"state": "applied", "files": 0, "already": 0, "clashes": [], "overwritten": []}
        cur = _workspace_state(root, [f["path"] for f in files], len(commit))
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
        _write(root, bare, commit, todo, [str(p) for p in meta.get("paths") or []])
    except (GitError, OSError, ValueError) as e:
        raise ResultError(str(e)) from e
    return {"state": "applied", "files": len(todo), "already": already, "clashes": [],
            "overwritten": overwritten[:LIST_MAX]}


def _write(root: str, bare: str, commit: str, todo: list[dict[str, str]], declared: list[str]) -> None:
    """Write the patch's files `todo` into the workspace at `root`: added and changed ones through
    a temporary index of the result (git's modes, symbolic links and filters), deleted ones
    unlinked, with the directories below a declared path that became empty."""
    put = [f["path"] for f in todo if f["status"] != "D"]
    gone = [f["path"] for f in todo if f["status"] == "D"]
    for p in gone:
        full = os.path.join(root, p)
        try:
            os.unlink(full)
        except FileNotFoundError:
            pass
        parent = os.path.dirname(p)
        while parent and any(d == "." or parent.startswith(d.rstrip("/") + "/") for d in declared):
            try:
                os.rmdir(os.path.join(root, parent))
            except OSError:
                break
            parent = os.path.dirname(parent)
    if put:
        with tempfile.TemporaryDirectory(prefix="queue-apply-") as tmp:
            env = git_env(GIT_DIR=bare, GIT_WORK_TREE=root, GIT_INDEX_FILE=os.path.join(tmp, "index"))
            git("read-tree", commit, env=env)
            git("checkout-index", "-f", "-z", "--stdin", env=env, cwd=root,
                input=b"".join(os.fsencode(p) + b"\0" for p in put))


def diff_text(bare: str, commit: str) -> bytes:
    """Result `commit`'s patch as `git diff --binary` prints it (for `git apply --3way`)."""
    return git("--git-dir", bare, "diff", "--binary", "--no-renames", f"{commit}^", commit)


def ref_job(ref: str) -> str | None:
    """The job a result ref belongs to."""
    if not ref.startswith(RESULT_REFS):
        return None
    return ref[len(RESULT_REFS):].split("/", 1)[0] or None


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
