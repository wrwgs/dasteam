"""Local mirrors of network directories (`dasteam mirror`).

    dasteam mirror --env VAR [--env VAR ...] -- <cmd> [args]

For each variable named by `--env` (a path list, split on `os.pathsep`), every absolute entry
that is a directory on a network filesystem (`platform.fstype.is_network_fs`, from `statfs`) is
replaced by a local, read-only mirror of that directory, and every entry that is a regular file
there by the same name in the mirror of its directory (a prebuilt artifact, read from local disk);
other entries (local, missing, relative, empty) stay as they are. Then `<cmd>` is
exec'd, so its exit status and signals are its own. Without a mirror root
(`$DASTEAM_MIRROR_ROOT` unset or empty, and no `--root`) nothing is changed: a host whose
directories are local runs the same script unchanged.

Store (`<root>/boot-<boot id>/`, on one local filesystem; a root on a network one is refused):
- `objects/<h[:2]>/<sha256>[.x]`: each content once, read-only (`.x`: executable). A new object
  is written to `tmp/`, then hard-linked to its name, which fails if it exists: a name appears
  only with its complete content, and equal contents are stored once.
- `idents/<ino & 0xff>/<dev>-<ino>-<size>-<mtime_ns>`: a symlink naming the object
  stored for a source file of that identity, for any source (see Freshness).
- `srcs/<key>/`: one mirrored source directory (key: hash of its real path): `lock`,
  `index.json` (the last snapshot: each file's identity and object) and `trees/<id>/`, the
  snapshot as a tree of hard links into the objects (id: hash of its listing, so an unchanged
  directory keeps its tree). A tree is built as `trees/.tmp-*`, made read-only, then renamed
  to its id: a reader never sees a half-built tree. Trees are never changed after that, so a
  reader holding an older tree keeps a consistent view while a newer one is published.
- `jobs/<job>/<entry hash>`: which tree (or none: a local entry) a path-list entry got in a job.
- The boot id namespaces the store: nothing written before a crash or reboot is read again (no
  fsync is needed for that), and the next collection removes the old boot's store.

Freshness. A mirror is a snapshot taken once per queue job on a host: the job id is the queue's
`QUEUE_ID`, which the dispatcher exports to every shard, local and remote. The first shard of a
job to need an entry validates (or builds) the mirror under the source's lock and records the
tree under `jobs/<job>/`; later shards of the job read that record from local disk and do not
touch the network filesystem at all. Outside a queue job (no `QUEUE_ID`) every call validates.
A job that changes a mirrored directory after its first use of it on a host (a build shard
after a test shard, in one job) does not see the change there.
Validation opens each source directory (listing it) and each source file: on NFS an open
revalidates with the server (close-to-open), where `stat` may answer from the attribute cache
(`actimeo`). A file is identified by (device, inode, size, mtime_ns) from `fstat` of that open
descriptor (the device because inode numbers are only unique within one filesystem). This
assumes that a file's content changes only with a new inode, size or mtime: the producer
replaces a file by rename (a new inode) or writes it in place (a new mtime), never rewrites it
in place at the same size and restores its mtime; rsync and make rely on the same. The ctime is
not part of it: making a hard link changes it, and a producer that restores outputs as hard
links of shared files would otherwise invalidate every snapshot of those files on each restore.
A file whose identity is in the source's previous snapshot keeps its object. Else its identity
is looked up in `idents/`, which records the identities of all sources' snapshots; an entry is
used only when its object still exists. Only a file found in neither is read
(through the same descriptor) and stored, and its entry written (a symlink created under a temp
name, renamed into place). Equal identities have equal contents, so entries written by racing
calls name the same object, and a missing or stale entry only costs a read. A file that changes
while it is read fails the snapshot.
NFS cost per job and host, for a directory of ~4,000 files of which a handful changed: ~4,000
OPEN + CLOSE (no delegations), the READDIRs of its subdirectories (~1 MB of listings) and the
bytes of the changed files only; the opens run on `OPEN_THREADS` threads (~1 ms each: ~0.5 s).
Later shards of the job: none. A new source whose files are hard links of already-mirrored
files costs only the opens and listings.

Concurrency. Many shards of one job and of several jobs may start at once. Building a source's
snapshot takes its exclusive `flock` (`srcs/<key>/lock`); a shard waiting on it re-reads the
job record after acquiring it, so one shard per job and source validates. Every call holds a
shared `flock` on `gc.lock` while it resolves its entries; collection takes it exclusively, so
an object found present while a snapshot is built stays until the tree linking it is published.
No lock is held while the command runs.

Cleanup (`collect`, run by `--gc` or opportunistically by a call whose store was not collected
for `GC_EVERY_S`, without waiting for the lock): with `gc.lock` held exclusively (so no call is
resolving or building) it removes the stores of earlier boots, temp files and trees, every tree
not used (resolved for a command) for `max_idle_hours` (default 24) by renaming it away first,
job records older than that or whose tree is gone, a source's index when its tree is gone, a
source with no tree left, every object no tree links (link count 1), and every `idents/` entry
whose identity is in no remaining index or whose object is gone. A command still
running on a removed tree keeps its open files; one that opens new files of a tree it resolved
more than `max_idle_hours` ago may miss them.

Failure. Whatever goes wrong while mirroring, the command runs with the original environment
and one line on stderr says why: a shard never fails because its mirror did.

Writable trees (`dasteam tree sync <workspace> <dest>`, `ensure_tree`). A per-job copy of a
workspace's content to build in on a host's local disk. The workspace is snapshotted like a
mirrored directory (validated by identity, new contents stored once; its source key includes the
excluded names) without the directories and files named in `TREE_EXCLUDE` at any depth (build
outputs and the repository: `.lake`, `target`, `.git`), and its snapshot is materialized at `<dest>`:
the source files are hard links of the read-only objects (mode 0444, or 0555 for an executable),
the directories are writable, so a build creates its outputs beside them, and a write into a
source fails instead of changing the object. `<dest>` must be on the store's filesystem. It is
built under a temporary name and renamed into place; `<dest>.json` beside it records the source and
the snapshot id, and `<dest>.lock` serializes the shards that sync one tree: the first syncs, later
ones reuse the tree and see the outputs of earlier ones. A tree is a snapshot taken when it is
first synced: a later change to the workspace is not seen there. The read-only snapshot tree under
`srcs/` is published as for any source, so collection keeps the objects and identities of a tree
in use like those of a mirror. Job trees live under a worker's host-trees directory
(`job_tree_path`) and are removed at job end by the worker.

A Lake cache on the same volume (restored outputs are hard links into it) is pruned under a cap
by `cache_prune`, not here.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from ..platform import fstype
from ..platform.metrics import boot_id
from ..util import atomic_write_text
from . import gittree

ROOT_ENV = "DASTEAM_MIRROR_ROOT"
JOB_ENV = "QUEUE_ID"
SOURCE_TREE_ENV = "QUEUE_SOURCE_TREE"
DEFAULT_MAX_IDLE_HOURS = 24.0
GC_EVERY_S = 3600.0
OPEN_THREADS = 8
CHUNK = 1 << 20
# Names (directories or files, at any depth) a writable tree does not copy: build outputs and the
# repository (in a git worktree `.git` is a file).
TREE_EXCLUDE = frozenset({".lake", "target", ".git"})
# Delimiters around a path in a command or an environment value (`rewrite_prefix`).
_PATH_DELIMS = " \t\n'\"=:;,()[]{}<>|&`"
INDEX_VERSION = 2  # files: [dev, ino, size, mtime_ns, object]; 1: [ino, size, mtime_ns, ctime_ns, object]

_SAFE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
_OBJECT_RE = re.compile(r"^[0-9a-f]{64}(\.x)?$")


class MirrorError(Exception):
    pass


def _hash(text: str, n: int = 24) -> str:
    return hashlib.sha256(text.encode("utf-8", "surrogateescape")).hexdigest()[:n]


def _safe_name(text: str) -> str:
    return text if _SAFE_RE.match(text) else _hash(text)


def _remove_tree(path: Path) -> None:
    """Remove a directory tree whose directories may be read-only."""
    for dirpath, dirnames, _ in os.walk(path):
        os.chmod(dirpath, 0o700)
        for d in dirnames:
            p = os.path.join(dirpath, d)
            if not os.path.islink(p):
                os.chmod(p, 0o700)
    shutil.rmtree(path)


def _index_files(idx: dict[str, Any]) -> dict[str, list[Any]]:
    """An index's files as [dev, ino, size, mtime_ns, object] (dev None for version 1, whose
    ctime is ignored); empty for an unknown version."""
    try:
        files = idx.get("files") or {}
        if idx.get("version") == INDEX_VERSION:
            return {rel: [e[0], e[1], e[2], e[3], e[4]] for rel, e in files.items()}
        if idx.get("version") == 1:
            return {rel: [None, e[0], e[1], e[2], e[4]] for rel, e in files.items()}
    except (AttributeError, IndexError, KeyError, TypeError):
        pass
    return {}


class MirrorStore:
    """The mirror store under `root` (see the module docstring)."""

    def __init__(self, root: str | Path, *, boot: str | None = None) -> None:
        self.root = Path(os.path.abspath(root))
        self.base = self.root / f"boot-{_safe_name(boot if boot is not None else boot_id())}"
        self.objects = self.base / "objects"
        self.tmp = self.base / "tmp"
        self.srcs = self.base / "srcs"
        self.jobs = self.base / "jobs"
        self.idents = self.base / "idents"
        self.gc_stamp = self.base / "gc.stamp"

    def prepare(self) -> None:
        for d in (self.objects, self.tmp, self.srcs, self.jobs, self.idents):
            d.mkdir(parents=True, exist_ok=True)
        if fstype.is_network_fs(self.base):
            raise MirrorError(f"mirror root {self.root} is on a network filesystem")

    @contextmanager
    def _flock(self, path: Path, op: int) -> Iterator[bool]:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            try:
                fcntl.flock(fd, op)
            except BlockingIOError:
                yield False
                return
            yield True
        finally:
            os.close(fd)  # releases the lock

    def resolving(self) -> Any:
        """Held (shared) while entries are resolved: collection waits for it."""
        return self._flock(self.base / "gc.lock", fcntl.LOCK_SH)

    # ---- resolving one path-list entry ----

    def resolve(self, entry: str, job: str | None) -> str:
        """The path to use for `entry`: its mirror tree when it is a directory on a network
        filesystem, its name in the mirror of its directory when it is a regular file there, else
        `entry`. Call with `resolving()` held."""
        if os.path.isfile(entry) and fstype.is_network_fs(entry):
            parent = os.path.dirname(os.path.normpath(entry))
            tree = self.resolve(parent, job)
            return entry if tree == parent else os.path.join(tree, os.path.basename(entry))
        rec_path = self.jobs / _safe_name(job) / _hash(entry) if job else None
        if rec_path is not None:
            hit = self._job_record(rec_path, entry)
            if hit is not None:
                return hit
        if not os.path.isdir(entry) or not fstype.is_network_fs(entry):
            if rec_path is not None:
                atomic_write_text(rec_path, json.dumps({"entry": entry, "tree": None}))
            return entry
        src = os.path.realpath(entry)
        sdir = self.srcs / _hash(src)
        sdir.mkdir(parents=True, exist_ok=True)
        with self._flock(sdir / "lock", fcntl.LOCK_EX):
            if rec_path is not None:
                hit = self._job_record(rec_path, entry)
                if hit is not None:
                    return hit
            tree, _ = self._snapshot(src, sdir)
            if rec_path is not None:
                rel = str(tree.relative_to(self.base))
                atomic_write_text(rec_path, json.dumps({"entry": entry, "tree": rel}))
        os.utime(tree)
        return str(tree)

    def _job_record(self, rec_path: Path, entry: str) -> str | None:
        """What a job's earlier call resolved `entry` to, when its tree still exists."""
        try:
            rec = json.loads(rec_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if rec.get("entry") != entry:
            return None
        if rec.get("tree") is None:
            return entry
        tree = self.base / rec["tree"]
        try:
            os.utime(tree)  # marks it used; fails when it is gone
        except FileNotFoundError:
            return None
        return str(tree)

    # ---- snapshots ----

    def _load_index(self, sdir: Path, src: str) -> dict[str, list[Any]]:
        try:
            idx = json.loads((sdir / "index.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        if not isinstance(idx, dict) or idx.get("source") != src:
            return {}
        if not (sdir / "trees" / str(idx.get("tree"))).is_dir():
            return {}  # its objects may be gone with it
        return _index_files(idx)

    def _snapshot(self, src: str, sdir: Path, exclude: frozenset[str] = frozenset(),
                  *, max_files: int | None = None, copied_sizes: list[int] | None = None,
                  snapshot_sizes: list[int] | None = None) -> tuple[Path, dict[str, Any]]:
        """Validate `src` (without the names in `exclude`) against its last snapshot, store new
        contents, publish its tree; returns the tree and its listing."""
        old = self._load_index(sdir, src)
        dirs: list[str] = []
        files: list[str] = []
        links: dict[str, str] = {}
        self._walk(src, "", dirs, files, links, exclude, max_files=max_files)
        dirs.sort()
        files.sort()
        with ThreadPoolExecutor(max_workers=OPEN_THREADS) as pool:
            got = list(pool.map(lambda rel: self._ingest(src, rel, old.get(rel), copied_sizes), files))
        entries = {rel: e for rel, e in zip(files, got) if e is not None}
        if snapshot_sizes is not None:
            snapshot_sizes.append(sum(int(e[2]) for e in entries.values()))
        listing = {
            "dirs": dirs,
            "files": {rel: e[4] for rel, e in sorted(entries.items())},
            "links": dict(sorted(links.items())),
        }
        tree_id = _hash(json.dumps(listing, sort_keys=True))
        tree = sdir / "trees" / tree_id
        if not tree.is_dir():
            self._build_tree(sdir / "trees", tree_id, listing)
        if old != entries or not (sdir / "index.json").is_file():
            idx = {"version": INDEX_VERSION, "source": src, "tree": tree_id, "files": entries}
            atomic_write_text(sdir / "index.json", json.dumps(idx))
        return tree, listing

    def _walk(self, src: str, rel: str, dirs: list[str], files: list[str], links: dict[str, str],
              exclude: frozenset[str] = frozenset(), *, max_files: int | None = None) -> None:
        """List `src/rel` recursively (each directory opened, so its listing is revalidated),
        leaving out every entry whose name is in `exclude`."""
        with os.scandir(os.path.join(src, rel) if rel else src) as it:
            for ent in it:
                if ent.name in exclude:
                    continue
                r = f"{rel}/{ent.name}" if rel else ent.name
                if ent.is_symlink():
                    target = os.readlink(ent.path)
                    if not os.path.isabs(target):
                        resolved = os.path.normpath(os.path.join(os.path.dirname(r), target))
                        if resolved == ".." or resolved.startswith("../") or os.path.isabs(resolved):
                            target = os.path.normpath(os.path.join(os.path.dirname(ent.path), target))
                    links[r] = target
                elif ent.is_dir(follow_symlinks=False):
                    dirs.append(r)
                    self._walk(src, r, dirs, files, links, exclude, max_files=max_files)
                elif ent.is_file(follow_symlinks=False):
                    files.append(r)
                    if max_files is not None and len(files) > max_files:
                        raise MirrorError(f"host tree exceeds file limit {max_files}: found {len(files)} regular files")

    def _ingest(self, src: str, rel: str, prev: list[Any] | None,
                copied_sizes: list[int] | None = None) -> list[Any] | None:
        """[dev, ino, size, mtime_ns, object] of a source file, its content stored when its
        identity is new to the source and to `idents/`; None when it is gone or no longer a
        regular file. `prev`: its entry in the source's last snapshot (dev None: an index of
        version 1, which has no device)."""
        try:
            fd = os.open(os.path.join(src, rel), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        except FileNotFoundError:
            return None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                return None
            ident = [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns]
            if prev is not None and prev[0] in (None, ident[0]) and prev[1:4] == ident[1:]:
                if prev[0] is None:  # from a version 1 index: not recorded in `idents/` yet
                    self._record_ident(ident, prev[4], replace=False)
                return [*ident, prev[4]]
            obj = self._known_object(ident)
            if obj is None:
                obj = self._store_object(fd, st, os.path.join(src, rel))
                if copied_sizes is not None:
                    copied_sizes.append(int(st.st_size))
                self._record_ident(ident, obj, replace=True)
            return [*ident, obj]
        finally:
            os.close(fd)

    def _ident_path(self, ident: list[Any]) -> Path:
        """The `idents/` entry of a file identity [dev, ino, size, mtime_ns]."""
        return self.idents / f"{ident[1] & 0xff:02x}" / "-".join(str(x) for x in ident)

    def _known_object(self, ident: list[Any]) -> str | None:
        """The object recorded for a file identity by any source, when it still exists."""
        return self._known_object_at(self._ident_path(ident))

    def _known_object_at(self, path: Path) -> str | None:
        try:
            obj = os.readlink(path)
        except OSError:
            return None
        if not _OBJECT_RE.match(obj) or not (self.objects / obj[:2] / obj).is_file():
            return None  # collected since
        return obj

    def _record_ident(self, ident: list[Any], obj: str, *, replace: bool) -> None:
        """Record `obj` as the content of a file identity; `replace`: over an existing entry,
        which then names an object that is gone (the same identity has the same content)."""
        path = self._ident_path(ident)
        path.parent.mkdir(exist_ok=True)
        if not replace:
            try:
                os.symlink(obj, path)
            except FileExistsError:
                pass
            return
        tmp = self.tmp / f"ident-{uuid.uuid4().hex}"
        os.symlink(obj, tmp)
        try:
            os.replace(tmp, path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise

    def _store_object(self, fd: int, st: os.stat_result, what: str) -> str:
        h = hashlib.sha256()
        tmp = self.tmp / f"obj-{uuid.uuid4().hex}"
        n = 0
        try:
            with open(tmp, "wb") as out:
                while chunk := os.read(fd, CHUNK):
                    h.update(chunk)
                    out.write(chunk)
                    n += len(chunk)
            now = os.fstat(fd)
            if n != st.st_size or (now.st_size, now.st_mtime_ns) != (st.st_size, st.st_mtime_ns):
                raise MirrorError(f"{what} changed while it was copied")
            exe = bool(st.st_mode & 0o111)
            os.chmod(tmp, 0o555 if exe else 0o444)
            name = h.hexdigest() + (".x" if exe else "")
            dst = self.objects / name[:2] / name
            dst.parent.mkdir(exist_ok=True)
            try:
                os.link(tmp, dst)  # never replaces: a name appears only with its whole content
            except FileExistsError:
                pass
            return name
        finally:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass

    def _build_tree(self, trees: Path, tree_id: str, listing: dict[str, Any]) -> None:
        trees.mkdir(exist_ok=True)
        tmp = trees / f".tmp-{uuid.uuid4().hex}"
        os.mkdir(tmp)
        try:
            for rel in listing["dirs"]:
                os.mkdir(tmp / rel)
            for rel, obj in listing["files"].items():
                src = self.objects / obj[:2] / obj
                try:
                    os.link(src, tmp / rel)
                except OSError as e:
                    if e.errno != errno.EMLINK:
                        raise
                    shutil.copyfile(src, tmp / rel)  # the object has as many links as it can
                    os.chmod(tmp / rel, os.stat(src).st_mode & 0o777)
            for rel, target in listing["links"].items():
                os.symlink(target, tmp / rel)
            for rel in reversed(listing["dirs"]):
                os.chmod(tmp / rel, 0o555)
            os.chmod(tmp, 0o555)
            try:
                os.rename(tmp, trees / tree_id)
            except OSError as e:
                if not (trees / tree_id).is_dir():
                    raise MirrorError(f"cannot publish tree {tree_id}: {e}") from e
                _remove_tree(tmp)  # an equal tree was published first
        except BaseException:
            if tmp.exists():
                _remove_tree(tmp)
            raise

    # ---- writable trees ----

    def sync_tree(self, workspace: str | Path, dest: str | Path, exclude: frozenset[str] = TREE_EXCLUDE,
                  *, max_files: int | None = None, metrics: dict[str, int] | None = None) -> tuple[str, int]:
        """Materialize a snapshot of `workspace` (without `exclude`) as the writable tree `dest`,
        which must not exist; returns the snapshot id and regular-file count."""
        src = os.path.realpath(workspace)
        if not os.path.isdir(src):
            raise MirrorError(f"workspace {workspace} is not a directory")
        dest_p = Path(os.path.abspath(dest))
        if os.path.lexists(dest_p):
            raise MirrorError(f"tree {dest_p} exists")
        self.prepare()
        with self.resolving():  # objects found now stay until the tree links them
            sdir = self.srcs / _hash(json.dumps([src, sorted(exclude)]))
            sdir.mkdir(parents=True, exist_ok=True)
            copied_sizes: list[int] = []
            snapshot_sizes: list[int] = []
            with self._flock(sdir / "lock", fcntl.LOCK_EX):
                tree, listing = self._snapshot(src, sdir, exclude, max_files=max_files,
                                               copied_sizes=copied_sizes, snapshot_sizes=snapshot_sizes)
            os.utime(tree)
            self._materialize(listing, dest_p)
            if metrics is not None:
                metrics.update(source_bytes_copied=sum(copied_sizes), snapshot_bytes=snapshot_sizes[0])
        return tree.name, len(listing["files"])

    def _materialize(self, listing: dict[str, Any], dest: Path) -> None:
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.parent / f".tmp-{dest.name}-{uuid.uuid4().hex}"
        os.mkdir(tmp)
        try:
            for rel in listing["dirs"]:
                os.mkdir(tmp / rel)
            for rel, obj in listing["files"].items():
                src = self.objects / obj[:2] / obj
                try:
                    os.link(src, tmp / rel)
                except OSError as e:
                    if e.errno == errno.EXDEV:
                        raise MirrorError(f"tree {dest} is not on the filesystem of the mirror store {self.root}") from e
                    if e.errno != errno.EMLINK:
                        raise
                    shutil.copyfile(src, tmp / rel)
                    os.chmod(tmp / rel, os.stat(src).st_mode & 0o777)
            for rel, target in listing["links"].items():
                os.symlink(target, tmp / rel)
            os.rename(tmp, dest)
        except BaseException:
            _remove_tree(tmp)
            raise

    def refresh_tree(self, workspace: str | Path, dest: str | Path, prev: dict[str, list[Any]],
                     exclude: frozenset[str] = TREE_EXCLUDE, *, max_files: int | None = None,
                     metrics: dict[str, int] | None = None) -> tuple[str, int, dict[str, list[Any]]]:
        """Bring the writable tree `dest` (a persistent generation) to a snapshot of `workspace` in
        place: made as `sync_tree` makes a tree when it does not exist, else only what changed is
        written, a changed file as a copy with the sync time as its mtime, and every entry the
        snapshot does not have is removed except the names in `exclude` (build outputs, kept).
        `prev`: each file as the last refresh left it ([object, inode, mtime_ns]); a file is
        unchanged when its object, inode and mtime are as recorded. Returns the snapshot id, the
        regular-file count and the new record of the files."""
        src = os.path.realpath(workspace)
        if not os.path.isdir(src):
            raise MirrorError(f"workspace {workspace} is not a directory")
        dest_p = Path(os.path.abspath(dest))
        self.prepare()
        with self.resolving():  # objects found now stay until the tree links or copies them
            sdir = self.srcs / _hash(json.dumps([src, sorted(exclude)]))
            sdir.mkdir(parents=True, exist_ok=True)
            copied_sizes: list[int] = []
            snapshot_sizes: list[int] = []
            with self._flock(sdir / "lock", fcntl.LOCK_EX):
                tree, listing = self._snapshot(src, sdir, exclude, max_files=max_files,
                                               copied_sizes=copied_sizes, snapshot_sizes=snapshot_sizes)
            os.utime(tree)
            if dest_p.is_dir() and not dest_p.is_symlink():
                files, changed = self._update(listing, dest_p, prev, exclude)
            else:
                if os.path.lexists(dest_p):
                    os.unlink(dest_p)
                self._materialize(listing, dest_p)
                files = {}
                for rel, obj in listing["files"].items():
                    st = os.lstat(dest_p / rel)
                    files[rel] = [obj, st.st_ino, st.st_mtime_ns]
                changed = len(files)
            if metrics is not None:
                metrics.update(source_bytes_copied=sum(copied_sizes), snapshot_bytes=snapshot_sizes[0],
                               changed_files=changed)
        return tree.name, len(listing["files"]), files

    def _update(self, listing: dict[str, Any], dest: Path, prev: dict[str, list[Any]],
                exclude: frozenset[str]) -> tuple[dict[str, list[Any]], int]:
        """`refresh_tree` on an existing tree: returns the record of its files and how many
        files were written."""
        sync_ns = time.time_ns()
        dirs, want, links = set(listing["dirs"]), listing["files"], listing["links"]
        for dp, dns, fns in os.walk(dest):  # remove what the snapshot no longer has
            base = os.path.relpath(dp, dest)
            prefix = "" if base == "." else f"{base}/"
            keep = []
            for n in dns:
                p, rel = os.path.join(dp, n), prefix + n
                if n in exclude:
                    continue
                if os.path.islink(p):
                    if rel not in links:
                        os.unlink(p)
                elif rel in dirs:
                    keep.append(n)
                else:
                    _remove_tree(Path(p))
            dns[:] = keep
            for n in fns:
                rel = prefix + n
                if n not in exclude and rel not in want and rel not in links:
                    os.unlink(os.path.join(dp, n))
        for rel in listing["dirs"]:  # parents first
            p = dest / rel
            if p.is_symlink() or (os.path.lexists(p) and not p.is_dir()):
                os.unlink(p)
            if not os.path.lexists(p):
                os.mkdir(p)
        files: dict[str, list[Any]] = {}
        changed = 0
        for rel, obj in want.items():
            p = dest / rel
            old = prev.get(rel)
            try:
                st = os.lstat(p)
            except FileNotFoundError:
                st = None
            if (old is not None and old[0] == obj and st is not None and stat.S_ISREG(st.st_mode)
                    and [st.st_ino, st.st_mtime_ns] == list(old[1:])):
                files[rel] = old
                continue
            src = self.objects / obj[:2] / obj
            tmp = p.parent / f".tmp-{p.name}-{uuid.uuid4().hex}"
            shutil.copyfile(src, tmp)
            os.chmod(tmp, os.stat(src).st_mode & 0o777)
            os.utime(tmp, ns=(sync_ns, sync_ns))
            os.replace(tmp, p)
            st = os.lstat(p)
            files[rel] = [obj, st.st_ino, st.st_mtime_ns]
            changed += 1
        for rel, target in links.items():
            p = dest / rel
            if p.is_symlink() and os.readlink(p) == target:
                continue
            if os.path.lexists(p):
                os.unlink(p)
            os.symlink(target, p)
        return files, changed

    # ---- collection ----

    def collect_due(self) -> bool:
        try:
            return time.time() - self.gc_stamp.stat().st_mtime >= GC_EVERY_S
        except FileNotFoundError:
            return True

    def collect(self, max_idle_hours: float = DEFAULT_MAX_IDLE_HOURS, *, wait: bool = True) -> dict[str, int] | None:
        """Remove what is unused (module docstring, Cleanup); None when another call holds the
        store and `wait` is false."""
        self.base.mkdir(parents=True, exist_ok=True)
        with self._flock(self.base / "gc.lock", fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB)) as held:
            if not held:
                return None
            self.gc_stamp.touch()
            return self._collect_locked(time.time() - max_idle_hours * 3600.0)

    def _collect_locked(self, cutoff: float) -> dict[str, int]:
        out = {"boots": 0, "trees": 0, "jobs": 0, "objects": 0, "bytes": 0, "idents": 0}
        for p in self.root.iterdir():
            if p != self.base and p.name.startswith("boot-") and p.is_dir():
                with self._flock(p / "gc.lock", fcntl.LOCK_EX | fcntl.LOCK_NB) as idle:
                    if not idle:
                        continue  # resolving there: its boot id is ours under another name
                    _remove_tree(p)
                out["boots"] += 1
        for p in self.tmp.iterdir() if self.tmp.is_dir() else ():
            if p.is_dir() and not p.is_symlink():
                _remove_tree(p)
            else:
                p.unlink()
        live: set[str] = set()
        live_idents: set[str] = set()
        for sdir in self.srcs.iterdir() if self.srcs.is_dir() else ():
            trees = sdir / "trees"
            for t in trees.iterdir() if trees.is_dir() else ():
                if t.name.startswith("."):
                    _remove_tree(t)  # a build that did not finish
                elif t.stat().st_mtime < cutoff:
                    trash = trees / f".trash-{uuid.uuid4().hex}"
                    os.rename(t, trash)  # gone under its id at once
                    _remove_tree(trash)
                    out["trees"] += 1
                else:
                    live.add(str(t.relative_to(self.base)))
            if not any(x.startswith(str(sdir.relative_to(self.base)) + "/") for x in live):
                _remove_tree(sdir)
                continue
            try:
                idx = json.loads((sdir / "index.json").read_text(encoding="utf-8"))
                keep = str((trees / str(idx.get("tree"))).relative_to(self.base)) in live
                if keep:
                    for e in _index_files(idx).values():
                        if e[0] is not None:  # a version 1 index has no device
                            live_idents.add(self._ident_path(e[:4]).name)
            except (OSError, ValueError, TypeError, AttributeError):
                keep = False
            if not keep:
                (sdir / "index.json").unlink(missing_ok=True)
        for jdir in self.jobs.iterdir() if self.jobs.is_dir() else ():
            for rec in jdir.iterdir():
                try:
                    tree = json.loads(rec.read_text(encoding="utf-8")).get("tree")
                    stale = rec.stat().st_mtime < cutoff or (tree is not None and tree not in live)
                except (OSError, ValueError):
                    stale = True
                if stale:
                    rec.unlink(missing_ok=True)
                    out["jobs"] += 1
            if not any(jdir.iterdir()):
                jdir.rmdir()
        for fan in self.objects.iterdir() if self.objects.is_dir() else ():
            for obj in fan.iterdir():
                st = obj.stat()
                if st.st_nlink <= 1:
                    obj.unlink()
                    out["objects"] += 1
                    out["bytes"] += st.st_size
        for fan in self.idents.iterdir() if self.idents.is_dir() else ():
            for p in fan.iterdir():
                if p.name in live_idents and self._known_object_at(p) is not None:
                    continue
                p.unlink(missing_ok=True)
                out["idents"] += 1
        return out


def job_trees_dir(host_trees: str | Path, job: str) -> Path:
    """The directory of job `job`'s trees under a worker's host-trees directory."""
    return Path(host_trees) / _safe_name(job)


def job_tree_path(host_trees: str | Path, job: str, workspace: str) -> Path:
    """Where a worker keeps job `job`'s writable tree of `workspace`: `<host_trees>/<job>/<key>`,
    the key naming the workspace (its basename and a hash of its path)."""
    ws = os.path.normpath(workspace)
    return job_trees_dir(host_trees, job) / f"{_safe_name(os.path.basename(ws) or 'root')}-{_hash(ws, 12)}"


def source_tree_id(value: object) -> str | None:
    """Accept a full Git tree object name from a host-tree record."""
    if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value):
        return value
    return None


def _clean_git_tree(source: str) -> tuple[str | None, str | None]:
    """Observe the tracked Git tree at source, or return a diagnostic."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_OPTIONAL_LOCKS"] = "0"

    def git(*args: str) -> bytes:
        return subprocess.check_output(
            ["git", "-C", source, *args], env=env, stderr=subprocess.PIPE,
        )

    try:
        identity = git("rev-parse", "--show-toplevel", "HEAD^{tree}")
        top, sep, tree = identity.rstrip(b"\n").rpartition(b"\n")
        if not sep or os.path.realpath(os.fsdecode(top)) != source:
            return None, "workspace is not the checkout root"
        try:
            git("diff", "--quiet", "HEAD", "--")
        except subprocess.CalledProcessError as exc:
            if exc.returncode == 1:
                return None, "tracked changes"
            raise
        value = source_tree_id(os.fsdecode(tree))
        return (value, None) if value else (None, "invalid Git tree ID")
    except subprocess.CalledProcessError as exc:
        detail = os.fsdecode(exc.stderr or b'').strip().replace('\n', ' ')[:300]
        if not os.path.exists(os.path.join(source, '.git')) and 'not a git repository' in detail.lower():
            return None, "no Git metadata"
        return None, f"git error: {detail or exc.returncode}"
    except OSError as exc:
        return None, f"git error: {exc}"


def tree_record(dest: str | Path) -> dict[str, Any] | None:
    """What `<dest>.json` records of a synced tree (`source`, `snapshot`, `job`, `synced_at`, optional `source_tree`), or None."""
    p = Path(dest)
    try:
        rec = json.loads((p.parent / f"{p.name}.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return rec if isinstance(rec, dict) else None


def ensure_tree(root: str | Path, workspace: str | Path, dest: str | Path, *, job: str | None = None,
                max_files: int | None = None, generation: bool = False,
                source_identity: bool = False) -> dict[str, Any]:
    """The writable tree `dest` of `workspace`: synced from the store under `root` by the first
    caller, reused by later ones (module docstring, Writable trees). Returns its record with
    `reused`: whether it existed. `generation`: `dest` is a persistent generation leased to `job`
    (`generations`): the first caller of the job refreshes it in place (`refresh_tree`, its files
    recorded in `<dest>.files.json`) and a failed refresh is recorded as `failed`. `source_identity`:
    the sync also records the source identity of the workspace's checkout as it is
    (`gittree.identity`) as `source_ident` when it is the same before and after the sync, else the
    reason as `source_ident_reason` (archive transfer)."""
    dest_p = Path(os.path.abspath(dest))
    dest_p.parent.mkdir(parents=True, exist_ok=True)
    src = os.path.realpath(workspace)
    marker = dest_p.parent / f"{dest_p.name}.json"
    fd = os.open(dest_p.parent / f"{dest_p.name}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        rec = tree_record(dest_p)
        if (rec is not None and rec.get("source") == src and dest_p.is_dir() and "failed" not in rec
                and (not generation or rec.get("job") == job)):
            if "file_count" not in rec:
                # Markers written by older workers have no count. Exclude generated trees just
                # as the source snapshot does, and retain the result for subsequent shards.
                count = 0
                for _, dirs, files in os.walk(dest_p, followlinks=False):
                    dirs[:] = [d for d in dirs if d not in TREE_EXCLUDE]
                    count += sum(1 for f in files if f not in TREE_EXCLUDE)
                rec["file_count"] = count
                atomic_write_text(marker, json.dumps(rec))
            return {**rec, "reused": True, "source_bytes_copied": 0}
        if not generation and os.path.lexists(dest_p):
            _remove_tree(dest_p)  # an interrupted sync, or the tree of another source
        before, before_reason = _clean_git_tree(src)
        ident_before = gittree.identity(src) if source_identity else None
        metrics: dict[str, int] = {}
        if generation:
            files_p = dest_p.parent / f"{dest_p.name}.files.json"
            try:
                prev = json.loads(files_p.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                prev = {}
            try:
                snap, file_count, files = MirrorStore(root).refresh_tree(
                    src, dest_p, prev if isinstance(prev, dict) else {}, max_files=max_files, metrics=metrics)
            except Exception as e:
                atomic_write_text(marker, json.dumps({"source": src, "job": job, "failed": str(e)}))
                raise
            atomic_write_text(files_p, json.dumps(files))
        else:
            snap, file_count = MirrorStore(root).sync_tree(src, dest_p, max_files=max_files, metrics=metrics)
        rec = {"source": src, "snapshot": snap, "job": job, "synced_at": round(time.time(), 3),
               "file_count": file_count, **metrics}
        after, after_reason = _clean_git_tree(src)
        if before is not None and before == after:
            rec["source_tree"] = before
        else:
            rec["source_tree_reason"] = before_reason or after_reason or "Git tree changed during sync"
        if ident_before is not None:
            ident_after = gittree.identity(src)
            if ident_before[0] is not None and ident_before == ident_after:
                rec["source_ident"] = ident_before[0]
            else:
                rec["source_ident_reason"] = ident_before[1] or ident_after[1] or "sources changed during sync"
        atomic_write_text(marker, json.dumps(rec))
        return {**rec, "reused": False}
    finally:
        os.close(fd)


def remove_tree(path: str | Path) -> None:
    """Remove a job's directory of trees (whatever a build left in it)."""
    p = Path(path)
    if p.is_dir() and not p.is_symlink():
        _remove_tree(p)


def rewrite_run_spec(spec: dict[str, Any], workspace: str, tree: str) -> dict[str, Any]:
    """`spec` for a run in the host tree `tree`: the workspace prefix, as given and as its real path,
    replaced by the tree's path (at path boundaries, `rewrite_prefix`) in its `cwd`, its env
    values and its command. A run that would still name a path in the workspace (`path_residue`)
    is refused (`MirrorError`): in the tree it would read or write the workspace the home build is
    building, so it runs on the home build instead."""
    forms = [os.path.normpath(workspace)]
    real = os.path.realpath(workspace)
    if real not in forms:
        forms.append(real)

    def rw(v: str) -> str:
        for form in forms:
            v = rewrite_prefix(v, form, tree)
        left = next((f for f in forms if path_residue(v.replace(tree, ""), f)), None)
        if left is not None:
            raise MirrorError(f"{v!r} still names a path in the workspace {left}")
        return v

    out = dict(spec)
    out["cwd"] = rw(str(spec.get("cwd") or ""))
    out["env"] = {str(k): rw(str(v)) for k, v in (spec.get("env") or {}).items()}
    cmd = spec.get("cmd")
    out["cmd"] = rw(cmd) if isinstance(cmd, str) else [rw(str(c)) for c in cmd or []]
    return out


def rewrite_prefix(value: str, old: str, new: str) -> str:
    """`value` with each occurrence of the path `old` that stands at path boundaries replaced by
    `new`: preceded by the start or a delimiter (blank, quote, `=`, `:`, ...), and followed by the
    end, `/` or a delimiter, but not by `/..` (a path that may leave `old`). `/w/ws` is mapped in
    `/w/ws/a`, `X=/w/ws` and `a:/w/ws:b`, not in `/w/ws2`, `/w/ws.old`, `/v/w/ws` or `/w/ws/../x`.
    What is not mapped is found by `path_residue`."""
    old = os.path.normpath(old)
    if not old or old == os.sep:
        return value
    delims = re.escape(_PATH_DELIMS)
    pat = re.compile(rf"(?<![^{delims}]){re.escape(old)}(?!/\.\.(?:$|/|[{delims}]))(?=$|/|[{delims}])")
    return pat.sub(lambda _m: new, value)


def path_residue(value: str, old: str) -> bool:
    """Whether `value` still names a path in `old` whatever precedes it (`-I/w/ws/inc`,
    `${X:-/w/ws}`, `@/w/ws/args`, `/w/ws/../x`): followed by the end, `/` or a character that
    does not continue a file name."""
    old = os.path.normpath(old)
    return bool(old and old != os.sep and re.search(re.escape(old) + r"(?=$|/|[^A-Za-z0-9._-])", value))


def mirror_env(env: dict[str, str], names: list[str], store: MirrorStore, job: str | None) -> dict[str, str]:
    """`env` with the network directories in the path lists `names` replaced by their mirrors."""
    store.prepare()
    out = dict(env)
    with store.resolving():
        for name in names:
            value = env.get(name)
            if not value:
                continue
            parts = value.split(os.pathsep)
            out[name] = os.pathsep.join(store.resolve(p, job) if os.path.isabs(p) else p for p in parts)
    return out


def run_mirror(names: list[str], command: list[str], *, root: str | None = None) -> int:
    """Mirror the variables `names`, then exec `command` (returns only when that fails)."""
    root = root if root is not None else os.environ.get(ROOT_ENV, "")
    env = dict(os.environ)
    if root and names:
        try:
            store = MirrorStore(root)
            env = mirror_env(env, names, store, os.environ.get(JOB_ENV) or None)
        except Exception as e:
            print(f"dasteam mirror: {e}; running with the original {', '.join(names)}", file=sys.stderr)
        else:
            try:
                if store.collect_due():
                    store.collect(wait=False)
            except Exception as e:
                print(f"dasteam mirror: collection failed: {e}", file=sys.stderr)
    sys.stdout.flush()
    sys.stderr.flush()
    try:
        os.execvpe(command[0], command, env)
    except OSError as e:
        print(f"dasteam mirror: {command[0]}: {e.strerror or e}", file=sys.stderr)
        return 126 if isinstance(e, PermissionError) else 127
    return 127  # unreachable
