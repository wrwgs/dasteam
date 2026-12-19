"""A build's outputs as one archive on the queue's shared directory (docs/queue.md, "Archive
transfer").

    python -m dasteam.queue.archive pack   --dir <archives> --key <key> --root <tree> --built-from <tree id> -- <outputs>
    python -m dasteam.queue.archive unpack --dir <archives> --key <key> --root <tree>

A second host gets a build's outputs by unpacking the archive the building host packed, instead of
building them again, when its tree holds the same sources (`gittree`). Both run as units of the
job (shards), packing on the building host and unpacking on the fetching one; the tree's source
identity (the Git tree of its checkout as it is) comes from the runner (`IDENT_ENV`), which
computes it for the tree the unit runs in.

Layout, under the queue's shared directory (`remote_dir`) mounted at one path on every host:
- `archives/<key>.tar.zst`: a tar of the build's outputs (its declared `writes`), relative to the
  tree root, compressed by `zstd` at level 3. Written as `archives/.tmp-<key>-<nonce>` and renamed:
  a reader sees a whole archive or none. One archive file is one sequential stream over the mount.
- `archives/<key>.json`, renamed into place after the archive: its size, the source identity it
  was built from, when and by which host. Its mtime is the archive's last use (an unpack touches
  it): the least recently used go first (`evict`).
An archive without its record is not there.

The key (`build_key`) names what a build reads and how: the source identity, its command, working
directory, outputs and environment relative to the workspace; it names no job and no host.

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


def build_key(ident: str, cmd: Any, cwd: str, writes: Iterable[str], env: dict[str, str], workspace: str) -> str:
    """The archive key of a build: a hash of the source identity `ident`, its command, working
    directory, outputs and environment, the paths relative to `workspace` (so a host's copy of
    the workspace gives the same key)."""
    ws = os.path.normpath(workspace)

    def rel(v: str) -> str:
        return v.replace(ws, "<ws>")

    body = {
        "source": ident,
        "cmd": [rel(str(c)) for c in cmd] if isinstance(cmd, list) else rel(str(cmd)),
        "cwd": os.path.relpath(os.path.normpath(cwd), ws),
        "writes": sorted(os.path.relpath(os.path.normpath(w), ws) for w in writes),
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


def pack_refusal(root: str | os.PathLike[str], outputs: Iterable[str], built_from: str | None,
                 ident: str | None) -> str:
    """Name the changed paths when the build's baseline tree is available. A build that ran with
    uncommitted changes may no longer have that tree object; it keeps the ordinary unknown message.
    """
    changed = gittree.changed_paths(root, built_from, ident)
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
    declared_outputs = [os.path.normpath(os.path.join(relative_root, declared)) for declared in outputs]
    for path in changed:
        for output in declared_outputs:
            if output == "." or path == output or path.startswith(output + os.sep):
                return text + "; declared outputs are not ignored by git"
    return text


def pack(archive_dir: str | os.PathLike[str], key: str, root: str | os.PathLike[str], outputs: Iterable[str],
         ident: str | None, built_from: str | None) -> tuple[bool, str]:
    """Pack the outputs `outputs` (paths relative to `root`) of the tree at `root` as archive
    `key`, when the tree's identity `ident` now equals `built_from`, the one its build ran with.
    Returns (packed, what happened)."""
    if not gittree.same_sources(ident, built_from):
        return False, pack_refusal(root, outputs, built_from, ident)
    missing = zstd_missing()
    if missing:
        return False, missing
    d = Path(archive_dir)
    d.mkdir(parents=True, exist_ok=True)
    arc_p, meta_p = paths(d, key)
    if record(d, key) is not None:
        os.utime(meta_p)
        return True, "already packed"
    root_p = Path(root)
    tmp = d / f".tmp-{key}-{uuid.uuid4().hex[:8]}"
    try:
        with open(tmp, "wb") as out:
            z = subprocess.Popen([ZSTD, "-3", "-T0", "-q", "-c"], stdin=subprocess.PIPE, stdout=out)
            assert z.stdin is not None
            try:
                with tarfile.open(fileobj=z.stdin, mode="w|", format=tarfile.PAX_FORMAT) as tf:
                    for rel in sorted(set(outputs)):
                        if os.path.lexists(root_p / rel):
                            tf.add(root_p / rel, arcname=rel, recursive=True)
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


def unpack(archive_dir: str | os.PathLike[str], key: str, root: str | os.PathLike[str],
           ident: str | None) -> tuple[bool, str]:
    """Unpack archive `key` into the tree at `root` when the tree's identity `ident` equals the
    archive's. Returns (unpacked, what happened)."""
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
    root_p = Path(root).resolve()
    n = 0
    with open(arc_p, "rb") as src:
        z = subprocess.Popen([ZSTD, "-d", "-q", "-c"], stdin=src, stdout=subprocess.PIPE)
        assert z.stdout is not None
        try:
            with tarfile.open(fileobj=z.stdout, mode="r|") as tf:
                for m in tf:
                    target = root_p / m.name
                    if not m.isdir() and (target.is_symlink() or target.exists()) and not target.is_dir():
                        target.unlink()  # replace, never write through a hard link
                    tf.extract(m, root_p, filter="tar")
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
    ap.add_argument("--root", required=True)
    ap.add_argument("--built-from", default=None, help="pack: the source identity its build ran with")
    ap.add_argument("outputs", nargs="*")
    # Intermixed: the outputs come after the options (`pack ... -- <outputs>`), which `parse_args`
    # of Python 3.11 refuses once the action has taken the positionals (`*` matched none there).
    a = ap.parse_intermixed_args(argv)
    ident = os.environ.get(IDENT_ENV) or None
    if a.action == "pack":
        ok, what = pack(a.dir, a.key, a.root, a.outputs, ident, a.built_from)
    else:
        ok, what = unpack(a.dir, a.key, a.root, ident)
    print(f"dasteam archive {a.action} {a.key}: {what}", flush=True)
    return 0 if ok else ARCHIVE_MISS_EXIT


if __name__ == "__main__":
    sys.exit(main())
