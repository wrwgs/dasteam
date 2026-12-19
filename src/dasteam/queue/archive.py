"""A build's outputs as one archive on the queue's shared directory (docs/queue.md, "Archive
transfer").

    python -m dasteam.queue.archive pack   --dir <archives> --key <key> --root <label>=<tree>... --built-from <tree id> -- <outputs>
    python -m dasteam.queue.archive unpack --dir <archives> --key <key> --root <label>=<tree>...

A second host gets a build's outputs by unpacking the archive the building host packed, instead of
building them again, when its tree holds the same sources (`gittree`). Both run as units of the
job (shards), packing on the building host and unpacking on the fetching one; the tree's source
identity (the Git tree of its checkout as it is) comes from the runner (`IDENT_ENV`), which
computes it for the tree the unit runs in.

Layout, under the queue's shared directory (`remote_dir`) mounted at one path on every host:
- `archives/<key>.tar.zst`: a tar of the build's outputs (its declared `writes`), each named by
  the repository it lies in and its path there (`rooted`): `self/<path>` in the job's own
  repository, `repos/<name>/<path>` in its second repository `<name>`; pack and unpack get each
  label's tree (`--root <label>=<tree>`), so an output goes back to its repository's tree on the
  fetching host wherever that tree is. Compressed by `zstd` at level 3. Written as `archives/.tmp-<key>-<nonce>` and renamed:
  a reader sees a whole archive or none. One archive file is one sequential stream over the mount.
- `archives/<key>.json`, renamed into place after the archive: its size, the source identity it
  was built from, when and by which host. Its mtime is the archive's last use (an unpack touches
  it): the least recently used go first (`evict`).
An archive without its record is not there.

The key (`build_key`) names what a build reads and how: the source identity, its command, working
directory, outputs and environment relative to the job's repositories; it names no job and no host.

Unpack refuses (exit `ARCHIVE_MISS_EXIT`, nothing changed) when the archive is not there, or when
the tree's identity differs from the archive's or is unknown; the queue then builds there instead.
Pack refuses the same way when the tree's identity at pack time differs from the one the build ran
with (a workspace changed since its build): its outputs may be of neither. Unpacking replaces each
file it writes (unlinks it first), so an output that is a hard link into a shared cache is never
written through. Both need the `zstd` binary (`ZSTD`); without it they fail, and the queue builds.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tarfile
import time
import uuid
from pathlib import Path
from typing import Any, Iterable

from . import gittree

# The compressor archives need on every host that packs or unpacks (docs/queue.md).
ZSTD = "zstd"
# The source identity of the tree a unit runs in (a Git tree id), set by the runner.
IDENT_ENV = "QUEUE_SOURCE_IDENT"
# A pack or unpack that refused: the outputs are built there instead (the dispatcher's fallback).
ARCHIVE_MISS_EXIT = 65
# The first estimates of a pack and of a fetch of 9.5 GiB of outputs, before their own history
# (measured 2026-12-18: pack 57 s, copy 5 s and unpack 15 s).
PACK_FIRST_S = 60.0
FETCH_FIRST_S = 30.0
# The queue's variables of one attempt: not part of what a build reads.
_ATTEMPT_ENV = frozenset({"QUEUE_ID", "QUEUE_TOKEN", "QUEUE_SHARD", "QUEUE_ATTEMPT", "QUEUE_OUT", "QUEUE_WHO",
                          IDENT_ENV})
_SUFFIX = ".tar.zst"


def zstd_missing() -> str | None:
    """Why archives cannot be made or read on this host (no `zstd` on `PATH`), or None."""
    return None if shutil.which(ZSTD) else f"the {ZSTD} binary is not on PATH"


# The layout of an archive (`rooted` names); part of the key, so an archive of another layout is
# never read.
LAYOUT = 2


def rooted(path: str, roots: dict[str, str]) -> str | None:
    """`path` named by the repository it lies in (`roots`: label -> tree): `<label>/<path there>`,
    the label alone for the tree itself; None when it lies in none of them."""
    p = os.path.normpath(path)
    for label, root in roots.items():
        r = os.path.normpath(root)
        if p == r:
            return label
        if p.startswith(r.rstrip("/") + "/"):
            return f"{label}/{os.path.relpath(p, r)}"
    return None


def _unroot(name: str, roots: dict[str, str]) -> tuple[Path, str] | None:
    """The tree and the path in it of the archive member `name` (`rooted`), or None."""
    for label in sorted(roots, key=len, reverse=True):
        if name == label:
            return Path(roots[label]), ""
        if name.startswith(label + "/"):
            return Path(roots[label]), name[len(label) + 1:]
    return None


def build_key(ident: str, cmd: Any, cwd: str, writes: Iterable[str], env: dict[str, str], roots: dict[str, str]) -> str:
    """The archive key of a build: a hash of the source identity `ident`, its command, working
    directory, outputs and environment, the paths named by the job's repositories they lie in
    (`roots`, `rooted`: so a host's checkouts of them give the same key), and `LAYOUT`."""
    def rel(v: str) -> str:
        for label, root in roots.items():
            v = v.replace(os.path.normpath(root), f"<{label}>")
        return v

    body = {
        "layout": LAYOUT,
        "source": ident,
        "cmd": [rel(str(c)) for c in cmd] if isinstance(cmd, list) else rel(str(cmd)),
        "cwd": rooted(cwd, roots) or rel(os.path.normpath(cwd)),
        "writes": sorted(rooted(w, roots) or rel(os.path.normpath(w)) for w in writes),
        "env": {k: rel(v) for k, v in sorted(env.items()) if k not in _ATTEMPT_ENV},
    }
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()[:40]


def paths(archive_dir: str | os.PathLike[str], key: str) -> tuple[Path, Path]:
    """The archive and its record."""
    d = Path(archive_dir)
    return d / f"{key}{_SUFFIX}", d / f"{key}.json"


def record(archive_dir: str | os.PathLike[str], key: str) -> dict[str, Any] | None:
    """The record of archive `key`, or None when it is not there (no record or no archive)."""
    arc_p, meta_p = paths(archive_dir, key)
    try:
        meta = json.loads(meta_p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return meta if isinstance(meta, dict) and arc_p.is_file() else None


PACK_CHANGED_PATHS = 5
PACK_UNKNOWN_SOURCES = "the tree's sources changed since its build (or are unknown): not packed"


def pack_refusal(roots: dict[str, str], outputs: Iterable[str], built_from: str | None, ident: str | None) -> str:
    """Name the changed paths of the job's own repository (`self` in `roots`) when the build's
    baseline tree is available. A build that ran with uncommitted changes may no longer have that
    tree object; it keeps the ordinary unknown message. `outputs` are `rooted` names."""
    root = roots.get("self")
    if root is None:
        return PACK_UNKNOWN_SOURCES
    changed = gittree.changed_paths(root, gittree.own_tree(built_from), gittree.own_tree(ident))
    if not changed:
        return PACK_UNKNOWN_SOURCES
    listed = ", ".join(changed[:PACK_CHANGED_PATHS])
    if len(changed) > PACK_CHANGED_PATHS:
        listed += f" (+{len(changed) - PACK_CHANGED_PATHS} more)"
    text = f"{PACK_UNKNOWN_SOURCES}; changed paths: {listed}"
    top, _ = gittree.toplevel(root)
    if top is None:
        return PACK_UNKNOWN_SOURCES
    relative_root = os.path.relpath(os.path.realpath(root), top)
    own = [o[len("self/"):] if o != "self" else "." for o in outputs if o == "self" or o.startswith("self/")]
    declared_outputs = [os.path.normpath(os.path.join(relative_root, declared)) for declared in own]
    for path in changed:
        for output in declared_outputs:
            if output == "." or path == output or path.startswith(output + os.sep):
                return text + "; declared outputs are not ignored by git"
    return text


def pack(archive_dir: str | os.PathLike[str], key: str, roots: dict[str, str], outputs: Iterable[str],
         ident: str | None, built_from: str | None) -> tuple[bool, str]:
    """Pack the outputs `outputs` (`rooted` names in the trees `roots`) as archive `key`, when the
    trees' identity `ident` now equals `built_from`, the one its build ran with. Returns
    (packed, what happened)."""
    if not gittree.same_sources(ident, built_from):
        return False, pack_refusal(roots, outputs, built_from, ident)
    outside = [o for o in outputs if _unroot(o, roots) is None]
    if outside:
        return False, f"outputs outside the job's repositories: {', '.join(outside)}"
    missing = zstd_missing()
    if missing:
        return False, missing
    d = Path(archive_dir)
    d.mkdir(parents=True, exist_ok=True)
    arc_p, meta_p = paths(d, key)
    if record(d, key) is not None:
        os.utime(meta_p)
        return True, "already packed"
    tmp = d / f".tmp-{key}-{uuid.uuid4().hex[:8]}"
    try:
        with open(tmp, "wb") as out:
            z = subprocess.Popen([ZSTD, "-3", "-T0", "-q", "-c"], stdin=subprocess.PIPE, stdout=out)
            assert z.stdin is not None
            try:
                with tarfile.open(fileobj=z.stdin, mode="w|", format=tarfile.PAX_FORMAT) as tf:
                    for name in sorted(set(outputs)):
                        tree, rel = _unroot(name, roots) or (Path("/nonexistent"), name)
                        if os.path.lexists(tree / rel):
                            tf.add(tree / rel, arcname=name, recursive=True)
            finally:
                z.stdin.close()
                rc = z.wait()
            if rc != 0:
                return False, f"{ZSTD} exited {rc}"
            os.fsync(out.fileno())
        size = tmp.stat().st_size
        os.replace(tmp, arc_p)
        meta = {"key": key, "size": size, "source": ident, "outputs": sorted(set(outputs)),
                "packed_at": round(time.time(), 3), "host": socket.gethostname()}
        meta_tmp = d / f".tmp-{key}-{uuid.uuid4().hex[:8]}.json"
        meta_tmp.write_text(json.dumps(meta), encoding="utf-8")
        os.replace(meta_tmp, meta_p)
    finally:
        if tmp.exists():
            tmp.unlink()
    return True, f"packed {size} bytes"


def unpack(archive_dir: str | os.PathLike[str], key: str, roots: dict[str, str],
           ident: str | None) -> tuple[bool, str]:
    """Unpack archive `key` into the trees `roots`, each member into the tree its name labels
    (`rooted`), when the trees' identity `ident` equals the archive's. Returns (unpacked, what
    happened)."""
    meta = record(archive_dir, key)
    if meta is None:
        return False, f"archive {key} is not there"
    if not gittree.same_sources(ident, meta.get("source")):
        return False, f"archive {key} was built from other sources than this tree's"
    missing = zstd_missing()
    if missing:
        return False, missing
    arc_p, meta_p = paths(archive_dir, key)
    os.utime(meta_p)  # its last use (`evict`)
    trees = {label: str(Path(t).resolve()) for label, t in roots.items()}
    n = 0
    with open(arc_p, "rb") as src:
        z = subprocess.Popen([ZSTD, "-d", "-q", "-c"], stdin=src, stdout=subprocess.PIPE)
        assert z.stdout is not None
        try:
            with tarfile.open(fileobj=z.stdout, mode="r|") as tf:
                for m in tf:
                    got = _unroot(m.name, trees)
                    if got is None:
                        return False, f"archive {key} holds {m.name!r}, in none of this job's repositories"
                    tree, rel = got
                    if not rel:  # the tree itself
                        continue
                    target = tree / rel
                    if not m.isdir() and (target.is_symlink() or target.exists()) and not target.is_dir():
                        target.unlink()  # replace, never write through a hard link
                    m.name = rel
                    if m.islnk():  # a hard link names another member: the same tree's, there
                        to = _unroot(m.linkname, trees)
                        if to is None or to[0] != tree:
                            return False, f"archive {key} links {m.name!r} across the job's repositories"
                        m.linkname = to[1]
                    tf.extract(m, tree, filter="tar")
                    n += 1
        finally:
            z.stdout.close()
            rc = z.wait()
    if rc != 0:
        return False, f"{ZSTD} exited {rc} after {n} entries"
    return True, f"unpacked {n} entries"


def evict(archive_dir: str | os.PathLike[str], cap_bytes: int, in_use: Iterable[str] = ()) -> list[str]:
    """Remove the least recently used archives (by their record's mtime) until those left hold at
    most `cap_bytes`, never one of `in_use` (a pack or unpack runs on it); stray temporary files
    older than a day go too. Returns the keys removed."""
    d = Path(archive_dir)
    if not d.is_dir():
        return []
    keep = set(in_use)
    entries: list[tuple[float, str, int]] = []
    now = time.time()
    for p in d.iterdir():
        try:
            st = p.stat()
        except OSError:
            continue
        if p.name.startswith(".tmp-"):
            if now - st.st_mtime > 86400.0:
                p.unlink(missing_ok=True)
            continue
        if p.name.endswith(".json"):
            key = p.name[:-len(".json")]
            try:
                size = paths(d, key)[0].stat().st_size
            except OSError:
                p.unlink(missing_ok=True)  # a record without its archive
                continue
            entries.append((st.st_mtime, key, size))
    total = sum(s for _, _, s in entries)
    gone: list[str] = []
    for _, key, size in sorted(entries):
        if total <= cap_bytes:
            break
        if key in keep:
            continue
        arc_p, meta_p = paths(d, key)
        meta_p.unlink(missing_ok=True)  # the record first: a reader never sees a record without its archive
        arc_p.unlink(missing_ok=True)
        total -= size
        gone.append(key)
    return gone


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m dasteam.queue.archive")
    ap.add_argument("action", choices=("pack", "unpack"))
    ap.add_argument("--dir", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--root", action="append", required=True, metavar="LABEL=TREE",
                    help="the tree of each repository label (`rooted`)")
    ap.add_argument("--built-from", default=None, help="pack: the source identity its build ran with")
    ap.add_argument("outputs", nargs="*")
    # Intermixed: the outputs come after the options (`pack ... -- <outputs>`), which `parse_args`
    # of Python 3.11 refuses once the action has taken the positionals (`*` matched none there).
    a = ap.parse_intermixed_args(argv)
    ident = os.environ.get(IDENT_ENV) or None
    roots = dict(r.split("=", 1) for r in a.root)
    if a.action == "pack":
        ok, what = pack(a.dir, a.key, roots, a.outputs, ident, a.built_from)
    else:
        ok, what = unpack(a.dir, a.key, roots, ident)
    print(f"dasteam archive {a.action} {a.key}: {what}", flush=True)
    return 0 if ok else ARCHIVE_MISS_EXIT


if __name__ == "__main__":
    sys.exit(main())
