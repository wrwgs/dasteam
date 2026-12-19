"""A build's outputs as one archive on the queue's shared directory (docs/queue.md, "Archive
transfer").

    python -m dasteam.queue.archive pack   --dir <archives> --key <key> --root <tree> --dirs <d,..> -- <outputs>
    python -m dasteam.queue.archive unpack --dir <archives> --key <key> --root <tree> --dirs <d,..>

A second host gets a build's outputs by unpacking the archive the building host packed, instead of
building them again, when its tree holds the same sources (`gittree`). Both run as units of the
job (shards), packing on the building host and unpacking on the fetching one; the tree's source
identity comes from the runner (`IDENT_ENV`, JSON: directory -> Git tree), which computes it for
the tree the unit runs in.

Layout, under the queue's shared directory (`remote_dir`) mounted at one path on every host:
- `archives/<key>.tar`: a tar of the build's outputs (its declared `writes`), relative to the tree
  root. Written as `archives/.tmp-<key>-<nonce>` and renamed: a reader sees a whole archive or
  none. One archive file is one sequential stream over the mount.
- `archives/<key>.json`, renamed into place after the archive: its size, the source identity it
  was built from, when and by which host. Its mtime is the archive's last use (an unpack touches
  it): the least recently used go first (`evict`).
An archive without its record is not there.

The key (`build_key`) names what a build reads and how: the identity of its directories, its
command, working directory, outputs and environment relative to the workspace; it names no job and
no host.

Unpack refuses (exit `ARCHIVE_MISS_EXIT`, nothing changed) when the archive is not there, or when
the tree's identity differs from the archive's in any of the build's directories or is unknown;
the queue then builds there instead. Pack refuses the same way when the tree's identity at pack
time differs from the one the build ran with (a workspace changed since its build): its outputs
may be of neither. Unpacking replaces each file it writes (unlinks it first), so an output that is
a hard link into a shared cache is never written through.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import sys
import tarfile
import time
import uuid
from pathlib import Path
from typing import Any, Iterable

from . import gittree

# The source identity of the tree a unit runs in (JSON: directory -> Git tree), set by the runner.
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


def build_key(ident: dict[str, str], dirs: Iterable[str], cmd: Any, cwd: str, writes: Iterable[str],
              env: dict[str, str], workspace: str) -> str:
    """The archive key of a build: a hash of the identity of its directories `dirs`, its command,
    working directory, outputs and environment, the paths relative to `workspace` (so a host's
    copy of the workspace gives the same key)."""
    ws = os.path.normpath(workspace)

    def rel(v: str) -> str:
        return v.replace(ws, "<ws>") if isinstance(v, str) else v

    body = {
        "sources": {d: ident.get(d) for d in sorted(set(dirs))},
        "cmd": [rel(c) for c in cmd] if isinstance(cmd, list) else rel(str(cmd)),
        "cwd": os.path.relpath(os.path.normpath(cwd), ws),
        "writes": sorted(os.path.relpath(os.path.normpath(w), ws) for w in writes),
        "env": {k: rel(v) for k, v in sorted(env.items()) if k not in _ATTEMPT_ENV},
    }
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()[:40]


def paths(archive_dir: str | os.PathLike[str], key: str) -> tuple[Path, Path]:
    """The archive and its record."""
    d = Path(archive_dir)
    return d / f"{key}.tar", d / f"{key}.json"


def record(archive_dir: str | os.PathLike[str], key: str) -> dict[str, Any] | None:
    """The record of archive `key`, or None when it is not there (no record or no archive)."""
    tar_p, meta_p = paths(archive_dir, key)
    try:
        meta = json.loads(meta_p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return meta if isinstance(meta, dict) and tar_p.is_file() else None


def pack(archive_dir: str | os.PathLike[str], key: str, root: str | os.PathLike[str], outputs: Iterable[str],
         ident: dict[str, str] | None, built_from: dict[str, str] | None, dirs: Iterable[str]) -> tuple[bool, str]:
    """Pack the outputs `outputs` (paths relative to `root`) of the tree at `root` as archive
    `key`, when the tree's identity `ident` now equals `built_from`, the one its build ran with, in
    every directory of `dirs`. Returns (packed, what happened)."""
    dirs = sorted(set(dirs))
    if not gittree.same_sources(ident, built_from, dirs):
        return False, "the tree's sources changed since its build (or are unknown): not packed"
    d = Path(archive_dir)
    d.mkdir(parents=True, exist_ok=True)
    tar_p, meta_p = paths(d, key)
    if record(d, key) is not None:
        os.utime(meta_p)
        return True, "already packed"
    root_p = Path(root)
    tmp = d / f".tmp-{key}-{uuid.uuid4().hex[:8]}"
    try:
        with tarfile.open(tmp, "w", format=tarfile.PAX_FORMAT) as tf:
            for rel in sorted(set(outputs)):
                if os.path.lexists(root_p / rel):
                    tf.add(root_p / rel, arcname=rel, recursive=True)
        size = tmp.stat().st_size
        os.replace(tmp, tar_p)
        meta = {"key": key, "size": size, "sources": {k: (ident or {}).get(k) for k in dirs},
                "outputs": sorted(set(outputs)), "packed_at": round(time.time(), 3), "host": socket.gethostname()}
        meta_tmp = d / f".tmp-{key}-{uuid.uuid4().hex[:8]}.json"
        meta_tmp.write_text(json.dumps(meta), encoding="utf-8")
        os.replace(meta_tmp, meta_p)
    finally:
        if tmp.exists():
            tmp.unlink()
    return True, f"packed {size} bytes"


def unpack(archive_dir: str | os.PathLike[str], key: str, root: str | os.PathLike[str],
           ident: dict[str, str] | None, dirs: Iterable[str]) -> tuple[bool, str]:
    """Unpack archive `key` into the tree at `root` when the tree's identity `ident` equals the
    archive's in every directory of `dirs`. Returns (unpacked, what happened)."""
    dirs = sorted(set(dirs))
    meta = record(archive_dir, key)
    if meta is None:
        return False, f"archive {key} is not there"
    if not gittree.same_sources(ident, meta.get("sources"), dirs):
        return False, f"archive {key} was built from other sources than this tree's"
    tar_p, meta_p = paths(archive_dir, key)
    os.utime(meta_p)  # its last use (`evict`)
    root_p = Path(root).resolve()
    n = 0
    with tarfile.open(tar_p, "r") as tf:
        for m in tf:
            target = root_p / m.name
            if not m.isdir() and (target.is_symlink() or target.exists()) and not target.is_dir():
                target.unlink()  # replace, never write through a hard link
            tf.extract(m, root_p, filter="tar")
            n += 1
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
        if p.suffix == ".json":
            tar_p = p.with_suffix(".tar")
            try:
                size = tar_p.stat().st_size
            except OSError:
                p.unlink(missing_ok=True)  # a record without its archive
                continue
            entries.append((st.st_mtime, p.stem, size))
    total = sum(s for _, _, s in entries)
    gone: list[str] = []
    for _, key, size in sorted(entries):
        if total <= cap_bytes:
            break
        if key in keep:
            continue
        tar_p, meta_p = paths(d, key)
        meta_p.unlink(missing_ok=True)  # the record first: a reader never sees a record without its archive
        tar_p.unlink(missing_ok=True)
        total -= size
        gone.append(key)
    return gone


def _ident_from_env() -> dict[str, str] | None:
    raw = os.environ.get(IDENT_ENV)
    if not raw:
        return None
    try:
        got = json.loads(raw)
    except ValueError:
        return None
    return got if isinstance(got, dict) else None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m dasteam.queue.archive")
    ap.add_argument("action", choices=("pack", "unpack"))
    ap.add_argument("--dir", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--root", required=True)
    ap.add_argument("--dirs", required=True, help="the build's directories, comma-separated")
    ap.add_argument("--built-from", default=None, help="pack: the identity its build ran with (JSON)")
    ap.add_argument("outputs", nargs="*")
    a = ap.parse_args(argv)
    dirs = [d for d in a.dirs.split(",") if d]
    ident = _ident_from_env()
    if a.action == "pack":
        built_from = json.loads(a.built_from) if a.built_from else None
        ok, what = pack(a.dir, a.key, a.root, a.outputs, ident, built_from, dirs)
    else:
        ok, what = unpack(a.dir, a.key, a.root, ident, dirs)
    print(f"dasteam archive {a.action} {a.key}: {what}", flush=True)
    return 0 if ok else ARCHIVE_MISS_EXIT


if __name__ == "__main__":
    sys.exit(main())
