# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A build's outputs as one archive, kept by the build server that packed it and fetched from it
directly (docs/scheduling.md, "Archive transfer").

    python -m dasteam.queue.archive pack  --dir <archives> --key <key> --root <label>=<tree>... --built-from <tree id> -- <outputs>
    python -m dasteam.queue.archive send  --dir <archives> --key <key>
    python -m dasteam.queue.archive serve --dir <archives> --key <key>
    python -m dasteam.queue.archive fetch --from <source JSON> --key <key> --root <label>=<tree>...

A second build server gets a build's outputs by fetching the archive the building server packed,
instead of building them again, when its tree holds the same sources (`gittree`). Pack and fetch
run as units of the job (shards), packing on the building server and fetching on the other; the
tree's source identity (the Git tree of its checkout as it is) comes from the runner
(`IDENT_ENV`), which computes it for the tree the unit runs in.

Layout, under the packing server's own archive directory on its local disk (`<checkouts>/.archives`,
`worker.ARCHIVES`); no other machine reads it as a path:
- `<key>.tar.zst`: a tar of the build's outputs (its declared `writes`), each named by
  the repository it lies in and its path there (`rooted`): `self/<path>` in the job's own
  repository, `repos/<name>/<path>` in its second repository `<name>`; pack and fetch get each
  label's tree (`--root <label>=<tree>`), so an output goes back to its repository's tree on the
  fetching server wherever that tree is. Compressed by `zstd` at level 3,
  in parts that a fetch takes side by side (`archive_parts`). Written as `.tmp-<key>-<nonce>` and renamed,
  without an fsync: a reader sees a whole archive or none while the server runs, and one torn by a
  crash is refused at the fetch.
- `<key>.json`, renamed into place after the archive: its size, the source identity it
  was built from, when and by which host. Its mtime is the archive's last use (a send touches
  it): the least recently used go first (`evict`, run by that server's worker).
An archive without its record is not there.

Transport: the fetching server initiates. It runs `serve` on the packing server over ssh and asks
it for the archive's parts, side by side over several links (`archive_link`), each extracted by a
process of its own (`archive_parts`). From a server of older code it takes one stream: it runs `send` on the packing server over ssh, at the
address that server's machine config names (`[machine] ssh`, `source_command`), and reads the
stream: one line of the archive's record (`{}` when it is not there), then the archive's bytes,
which it decompresses and extracts as they come. A torn stream (the connection or the server
went away) fails `zstd`'s frame check or the tar's end, and the fetch is a miss.

The key (`build_key`) names what a build reads and how: the source identity, its command, working
directory, outputs and environment relative to the job's repositories; it names no job and no host.

Fetch refuses (exit `ARCHIVE_MISS_EXIT`) when the archive is not there or cannot be read from its
server, or when the tree's identity differs from the archive's or is unknown; the queue then builds
there instead. After a fetch that did not succeed, every file it left is whole: the file being
written when extraction stopped is removed (the whole files before it are what the build makes
from the same sources, so the build that then runs there may keep them).
Pack refuses the same way when the tree's identity at pack time differs from the one the build ran
with (a workspace changed since its build): its outputs may be of neither. Unpacking replaces each
file it writes (unlinks it first), so an output that is a hard link into a shared cache is never
written through. It copies archived hard links and makes fetched regular files owner-writable.
Both need the `zstd` binary (`ZSTD`); without it they fail, and the queue builds.

An archive holds what a build declared it produces, never a checkout. So the outputs of a build that
declared none (`outputs_defaulted` in the manifest: its writes are the workspace or its packages) do
not travel, nor does an output that is or holds the root of one of the job's repositories
(`whole_root`): with the products such a tree holds the checkout's `.git` and the ignored files any
other run left there, and what the build made cannot be told from them (a checkout keeps its ignored
files from job to job, so an incremental build leaves good outputs untouched: its changes are not
its outputs). The plan asks for no pack of either build (`scheduler.outputs_travel`), and pack
refuses a whole root. Pack also refuses an output that holds a `.git` at any depth, file or
directory: it belongs to one host's checkout, and the output without it is not what was built (git
run in a clone that lost its `.git` acts on the repository around it).
Fetch trusts no archive to keep this (older code packed them): it refuses one of a whole root, and
stops at the first member that is no plain path, lies under none of the outputs the archive's
record declares, has a `.git` in its path, or would be written through a symbolic link out of its
output (`_member_refusal`), before it touches the file there.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import hmac
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from . import archive_link, archive_parts, gittree
from .archive_parts import Refused
from ..util import host_name

# The compressor archives need on every host that packs or fetches (docs/queue.md).
ZSTD = "zstd"
# The source identity of the tree a unit runs in (a Git tree id), set by the runner.
IDENT_ENV = "QUEUE_SOURCE_IDENT"
# A pack or fetch that refused: the outputs are built there instead (the dispatcher's fallback).
ARCHIVE_MISS_EXIT = 65
# The first estimate of a pack or fetch, before its own history (`first_estimate_s`): a second, and
# its outputs' bytes at the rate measured on 2026-12-19 (9.28 GB of outputs read and compressed in
# 13 s, unpacked in 7.5 s; a fetch streams the archive into its unpack). Outputs of unknown size
# count as that build's.
ARCHIVE_FIRST_S = 1.0
PACK_BYTES_S = 9.28e9 / 13.0
FETCH_BYTES_S = 9.28e9 / 7.5
SEED_BYTES = 9.28e9
# The queue's variables of one attempt: not part of what a build reads.
_ATTEMPT_ENV = frozenset({"QUEUE_ID", "QUEUE_TOKEN", "QUEUE_SHARD", "QUEUE_ATTEMPT", "QUEUE_OUT", "QUEUE_WHO",
                          IDENT_ENV})
_SUFFIX = ".tar.zst"
# The fastest cipher first (hardware AES; ssh's default is several times slower), others where a
# server has it not; a server that went away ends the fetch instead of holding it.
SSH_OPTIONS = tuple(a for o in ("BatchMode=yes", "Ciphers=^aes128-gcm@openssh.com", "ConnectTimeout=10",
                                "ServerAliveInterval=15") for a in ("-o", o))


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


def names_tree(text: str, root: str) -> bool:
    """Whether `text` names the tree `root` or a path in it, anywhere (a sibling whose name only
    starts like it is none)."""
    return re.search(re.escape(os.path.normpath(root)) + r"(?![\w-])", text) is not None


def _unroot(name: str, roots: Mapping[str, str | Path]) -> tuple[Path, str] | None:
    """The tree and the path in it of the archive member `name` (`rooted`), or None."""
    for label in sorted(roots, key=len, reverse=True):
        if name == label:
            return Path(roots[label]), ""
        if name.startswith(label + "/"):
            return Path(roots[label]), name[len(label) + 1:]
    return None


def whole_root(path: str, roots: Mapping[str, str | Path]) -> bool:
    """Whether the output `path` is or holds the root of one of the repositories `roots` (label ->
    tree): a checkout, not what a build produced (module docstring)."""
    p = os.path.normpath(path)
    return any(r == p or r.startswith(p.rstrip("/") + "/") for r in (os.path.normpath(t) for t in roots.values()))


def _has_git(name: str) -> bool:
    return any(part.casefold() == ".git" for part in name.split("/"))  # as git: a filesystem may ignore case


def _is_whole(name: str, roots: Mapping[str, str | Path]) -> bool:
    """`whole_root` of the output `name` (`rooted`)."""
    hit = _unroot(name, roots)
    return hit is not None and whole_root(str(hit[0] / hit[1]), roots)


def first_estimate_s(action: str, out_bytes: int | None) -> float:
    """The first estimate of a pack (`action` "pack") or fetch of outputs of `out_bytes` bytes
    (None: unknown): a second, and the bytes at its measured rate (`PACK_BYTES_S`, `FETCH_BYTES_S`)."""
    size = SEED_BYTES if out_bytes is None else max(0, int(out_bytes))
    return ARCHIVE_FIRST_S + size / (PACK_BYTES_S if action == "pack" else FETCH_BYTES_S)


def output_bytes(paths: list[str]) -> int:
    """The bytes of a build's outputs at `paths` (each a file or a directory, walked without
    following links; one missing is none): what its archive packs."""
    total = 0
    for p in paths:
        try:
            st = os.lstat(p)
        except OSError:
            continue
        if not os.path.isdir(p) or os.path.islink(p):
            total += st.st_size
            continue
        for d, _dirs, files in os.walk(p):
            for f in files:
                try:
                    total += os.lstat(os.path.join(d, f)).st_size
                except OSError:
                    pass
    return total


def build_key(ident: str, cmd: Any, cwd: str, writes: Iterable[str], env: dict[str, str], roots: dict[str, str],
              bound: bool = False) -> str:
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
    if bound:  # outputs bound to their path (`scheduler.outputs_travel`) are other outputs
        body["bound"] = True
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


def _valid_sha256(value: Any) -> str | None:
    """Return lowercase 64-char hex sha256 digest when valid, else None."""
    if not isinstance(value, str):
        return None
    low = value.lower()
    if len(low) != 64 or any(c not in "0123456789abcdef" for c in low):
        return None
    return low


def _decode_part_hashes(value: Any, count: int) -> list[bytes] | None:
    """Decode base64-encoded concatenated 32-byte sha256 digests for `count` parts, or None."""
    if not isinstance(value, str):
        return None
    try:
        raw = base64.b64decode(value.encode("ascii"), validate=True)
    except (UnicodeEncodeError, binascii.Error, ValueError):
        return None
    if len(raw) != count * 32:
        return None
    return [raw[i:i + 32] for i in range(0, len(raw), 32)]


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
    whole = [o for o in outputs if _is_whole(o, roots)]
    if whole:
        return False, (f"outputs that hold a whole repository: {', '.join(whole)}: not packed "
                       "(declare what the build produces as its outputs)")
    missing = zstd_missing()
    if missing:
        return False, missing
    d = Path(archive_dir)
    d.mkdir(parents=True, exist_ok=True)
    arc_p, meta_p = paths(d, key)
    if record(d, key) is not None:
        os.utime(meta_p)
        return True, "already packed"

    def no_git(m: tarfile.TarInfo) -> None:
        if _has_git(m.name):
            raise Refused(f"the outputs hold a Git repository ({m.name}): not packed")

    tmp = d / f".tmp-{key}-{uuid.uuid4().hex[:8]}"
    try:
        named = [(name, hit[0] / hit[1]) for name in sorted(set(outputs)) if (hit := _unroot(name, roots)) is not None]
        found = list(archive_parts.members(named, no_git))
        with open(tmp, "wb") as out:
            parts, sha256, part_digests = archive_parts.write(out, found, [ZSTD, "-3", "-T1", "-q", "-c"])
        # No fsync: the archive is made again from its build's outputs whenever it is lost, and a
        # torn one is refused where it is fetched (`fetch`: its record's size, sha256, zstd's frame
        # check, the tar's end), after which the build runs there instead.
        size = tmp.stat().st_size
        os.replace(tmp, arc_p)
        meta = {"key": key, "size": size, "source": ident, "outputs": sorted(set(outputs)),
                "packed_at": round(time.time(), 3), "host": host_name(), "parts": parts,
                "sha256": sha256, "parts_sha256": base64.b64encode(b"".join(part_digests)).decode("ascii")}
        meta_tmp = d / f".tmp-{key}-{uuid.uuid4().hex[:8]}.json"
        meta_tmp.write_text(json.dumps(meta), encoding="utf-8")
        os.replace(meta_tmp, meta_p)
    except Refused as e:
        return False, str(e)
    finally:
        if tmp.exists():
            tmp.unlink()
    return True, f"packed {size} bytes"


def send(archive_dir: str | os.PathLike[str], key: str, out: Any) -> tuple[bool, str]:
    """Write archive `key` to the binary stream `out` for a fetching server (`fetch`): its record
    as one JSON line, then its bytes; `{}` alone when it is not there."""
    meta = record(archive_dir, key)
    if meta is None:
        out.write(b"{}\n")
        out.flush()
        return False, f"archive {key} is not there"
    arc_p, meta_p = paths(archive_dir, key)
    os.utime(meta_p)  # its last use (`evict`)
    out.write(json.dumps(meta).encode() + b"\n")
    with open(arc_p, "rb") as src:
        shutil.copyfileobj(src, out, 1 << 20)
    out.flush()
    return True, f"sent {meta.get('size')} bytes"


def serve(archive_dir: str | os.PathLike[str], key: str, asked: Any, out: Any) -> tuple[bool, str]:
    """`send` for a fetching server that asks for ranges (`archive_link`)."""
    meta = record(archive_dir, key)
    if meta is None:
        out.write(b"{}\n")
        out.flush()
        return False, f"archive {key} is not there"
    arc_p, meta_p = paths(archive_dir, key)
    os.utime(meta_p)  # its last use (`evict`)
    try:
        archive_link.serve(arc_p, meta, asked, out)
    except BrokenPipeError:
        os.dup2(os.open(os.devnull, os.O_WRONLY), out.fileno())  # what is left to flush goes nowhere
        return True, "the fetching server ended"
    return True, f"served {meta.get('size')} bytes"


def source_command(source: dict[str, Any], key: str, action: str = "send") -> list[str]:
    """The command that streams (`send`) or serves (`serve`) archive `key` from the server `source` describes (`ssh`: the
    address its machine config names; `dir`: its archive directory; `python` and `path`: its
    interpreter and dasteam's source tree there), run by the fetching server (`fetch`)."""
    remote = ["env", f"PYTHONPATH={source['path']}", str(source["python"]), "-m", "dasteam.queue.archive",
              action, "--dir", str(source["dir"]), "--key", key]
    return ["ssh", *SSH_OPTIONS, str(source["ssh"]), shlex.join(remote)]


def _unwanted(meta: dict[str, Any], key: str, roots: dict[str, str], ident: str | None) -> str | None:
    """Why the archive of record `meta` is not extracted into `roots`, whose identity is `ident`."""
    if not meta:
        return f"archive {key} is not there"
    if not gittree.same_sources(ident, meta.get("source")):
        return f"archive {key} was built from other sources than this tree's"
    whole = [str(o) for o in meta.get("outputs") or [] if _is_whole(str(o), roots)]
    if whole:
        return f"archive {key} is of a whole repository ({', '.join(whole)}), not of a build's outputs"
    return None


def fetch_served(cmd: list[str], key: str, roots: dict[str, str], ident: str | None) -> tuple[bool, str] | None:
    """`fetch` from `serve` on the packing server, which `cmd` runs; None when it gave no answer
    (its forced command is of older code): `fetch` from `send` then."""
    missing = zstd_missing()
    if missing:
        return False, missing
    try:
        first = archive_link.SshLink(cmd)
    except OSError as e:
        return False, f"archive {key} cannot be read from its server: {e}"
    try:
        first.open()
        if not first.answered:
            return None
        unwanted = _unwanted(first.meta, key, roots, ident)
        if unwanted is not None:
            return False, unwanted
        outputs = [str(o) for o in first.meta.get("outputs") or []]
        size = int(first.meta.get("size") or 0)
        expected_sha256: str | None = None
        if first.meta.get("sha256") is not None:
            expected_sha256 = _valid_sha256(first.meta.get("sha256"))
            if expected_sha256 is None:
                return False, f"archive {key}: invalid sha256 in record"
        if "parts" not in first.meta:  # packed by code from before parts
            first.ask(0, size)
            first.end()
            return _extract(first.fd, key, roots, outputs, size, stop=first.proc.kill, sha256=expected_sha256)
        listed = archive_parts.listed(first.meta["parts"], size)
        if listed is None:
            return False, f"archive {key}: its record lists no parts of its {size} bytes"
        part_hashes: list[bytes] | None = None
        if first.meta.get("parts_sha256") is not None:
            part_hashes = _decode_part_hashes(first.meta.get("parts_sha256"), len(listed))
            if part_hashes is None:
                return False, f"archive {key}: invalid parts_sha256 in record"
        elif len(listed) == 1 and expected_sha256 is not None:
            part_hashes = [bytes.fromhex(expected_sha256)]
        kind, links = archive_link.workers_links(first, cmd, size, min(archive_parts.workers(), len(listed)))
        ok, what = _extract_parts(links, key, roots, outputs, listed, part_hashes=part_hashes)
        return ok, f"{what} over {len(links)} {kind} links" if ok else what
    finally:
        first.close()


def fetch(cmd: list[str], key: str, roots: dict[str, str], ident: str | None) -> tuple[bool, str]:
    """Fetch archive `key` from the stream `cmd` writes (`send` on the packing server, through
    `source_command`) into the trees `roots`, each member into the tree its name labels
    (`rooted`), when the trees' identity `ident` equals the archive's. Returns (fetched, what
    happened)."""
    missing = zstd_missing()
    if missing:
        return False, missing
    try:
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
    except OSError as e:
        return False, f"archive {key} cannot be read from its server: {e}"
    assert proc.stdout is not None
    ok = False
    try:
        try:
            meta = json.loads(archive_link.read_line(proc.stdout.fileno()) or b"null")
        except ValueError:
            meta = None
        meta = meta if isinstance(meta, dict) else {}
        unwanted = _unwanted(meta, key, roots, ident)
        if unwanted is not None:
            return False, unwanted
        size = int(meta.get("size") or 0)
        expected_sha256: str | None = None
        if meta.get("sha256") is not None:
            expected_sha256 = _valid_sha256(meta.get("sha256"))
            if expected_sha256 is None:
                return False, f"archive {key}: invalid sha256 in record"
        part_checks: list[tuple[int, bytes]] | None = None
        if "parts" in meta and meta.get("parts_sha256") is not None:
            listed = archive_parts.listed(meta["parts"], size)
            if listed is None:
                return False, f"archive {key}: its record lists no parts of its {size} bytes"
            part_hashes = _decode_part_hashes(meta.get("parts_sha256"), len(listed))
            if part_hashes is None:
                return False, f"archive {key}: invalid parts_sha256 in record"
            if len(listed) > 1:
                if expected_sha256 is not None:
                    want_whole = hashlib.sha256(b"".join(part_hashes)).hexdigest()
                    if not hmac.compare_digest(want_whole, expected_sha256):
                        return False, f"archive {key} sha256 mismatch: record sha256 does not match parts_sha256"
                part_checks = [(part_size, digest) for (part_size, _), digest in zip(listed, part_hashes)]
                expected_sha256 = None
        # Parts or not, the stream is one tar (`archive_parts`).
        ok, what = _extract(proc.stdout.fileno(), key, roots, [str(o) for o in meta.get("outputs") or []],
                            size, stop=proc.kill, sha256=expected_sha256, part_checks=part_checks)
    finally:
        if not ok and proc.poll() is None:
            proc.kill()  # refused or torn: the rest of its stream is not wanted
        proc.stdout.close()
        rc = proc.wait()
    if ok and rc != 0:
        return False, f"archive {key}: its server's stream ended with exit status {rc}"
    return ok, what


def _output_of(tree: Path, rel: str, outputs: list[tuple[Path, str]]) -> str | None:
    """The one of `outputs` that `rel` in `tree` is or lies under."""
    return next((o for t, o in outputs if t == tree and (rel == o or rel.startswith(o + "/"))), None)


def _member_refusal(m: tarfile.TarInfo, tree: Path, rel: str, outputs: list[tuple[Path, str]],
                    checked: dict[tuple[Path, str, str], bool] | None = None) -> str | None:
    """Why the archive member `m`, `rel` in `tree`, is not extracted (module docstring), or None.
    `outputs`: the archive's declared outputs, each as its tree and path there. `checked` keeps the
    answer for a directory's members, for a caller that makes no links between its calls."""
    if any(part in ("", ".", "..") for part in rel.split("/")):
        return "no plain path in the repository"
    if _has_git(rel):
        return "part of a Git repository"
    out = _output_of(tree, rel, outputs)
    if out is None:
        return "under none of its declared outputs"
    # Where it would really be written: beside its output's own real place, through no link.
    where = (tree, out, os.path.dirname(rel))
    direct = checked.get(where) if checked is not None else None
    if direct is None:
        base = Path(os.path.realpath((tree / out).parent))
        want = base / os.path.relpath(tree / rel, (tree / out).parent)
        direct = base.is_relative_to(tree) and Path(os.path.realpath((tree / rel).parent)) == want.parent
        if checked is not None:
            checked[where] = direct
    if not direct or (m.isdir() and (tree / rel).is_symlink()):
        return "behind a symbolic link here"
    return None


def _extract_parts(links: list[Callable[[], Any]], key: str, roots: dict[str, str], outputs: list[str],
                   parts: list[tuple[int, int | None]],
                   part_hashes: list[bytes] | None = None) -> tuple[bool, str]:
    """`_extract` of an archive in `parts` (`archive_parts.listed`), side by side, each worker over
    its own one of `links` (`archive_link.workers_links`)."""
    trees = {label: Path(t).resolve() for label, t in roots.items()}
    declared = [hit for o in outputs if (hit := _unroot(o, trees)) is not None]
    checked: dict[tuple[Path, str, str], bool] = {}

    def place(m: tarfile.TarInfo) -> archive_parts.Place:
        hit = _unroot(m.name, trees)
        if hit is None:
            raise Refused(f"holds {m.name!r}, in none of this job's repositories")
        tree, rel = hit
        refusal = _member_refusal(m, tree, rel, declared, checked)
        if refusal is not None:
            raise Refused(f"holds {m.name!r}, {refusal}")
        return archive_parts.Place(str(tree), _output_of(tree, rel, declared) or "", rel)

    def linked(name: str) -> tuple[str, str] | None:
        to = _unroot(name, trees)
        return None if to is None else (str(to[0]), to[1])

    try:
        n = archive_parts.Extraction(place, linked, [(str(t), o) for t, o in declared],
                                     [ZSTD, "-d", "-q", "-c"]).run(parts, links, part_hashes=part_hashes)
        return True, f"fetched {n} entries"
    except Refused as e:
        what = str(e)
    except tarfile.TarError as e:
        what = f"is torn: {e}"
    except OSError as e:
        what = f"could not be extracted: {e}"
    return False, f"archive {key} {what}"


def _extract(fd: int, key: str, roots: dict[str, str], outputs: list[str], size: int,
             stop: Callable[[], None], sha256: str | None = None,
             part_checks: list[tuple[int, bytes]] | None = None) -> tuple[bool, str]:
    """Decompress the archive stream on `fd` and extract it into `roots` (`fetch`), each member
    under one of the archive's declared `outputs` (`_member_refusal`): whole when
    exactly `size` bytes came (its record's), its `sha256` or per-part `part_checks` match when
    given, and both the decompressor and the tar ended well. `stop` ends the stream's source, when
    extraction stops before its end."""
    trees = {label: Path(t).resolve() for label, t in roots.items()}
    declared = [hit for o in outputs if (hit := _unroot(o, trees)) is not None]
    n = 0
    z = subprocess.Popen([ZSTD, "-d", "-q", "-c"], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    assert z.stdin is not None and z.stdout is not None
    got = [0]
    hasher = hashlib.sha256() if sha256 is not None else None
    part_idx = [0]
    part_rem = [part_checks[0][0] if part_checks else 0]
    part_hasher = [hashlib.sha256()] if part_checks else []
    part_mismatch: list[str] = []

    def feed_parts(chunk: bytes) -> None:
        if not part_checks or part_mismatch:
            return
        view = memoryview(chunk)
        while view and part_idx[0] < len(part_checks):
            take = min(len(view), part_rem[0])
            part_hasher[0].update(view[:take])
            view = view[take:]
            part_rem[0] -= take
            if part_rem[0] == 0:
                idx = part_idx[0]
                actual = part_hasher[0].digest()
                expected = part_checks[idx][1]
                if not hmac.compare_digest(actual, expected):
                    part_mismatch.append(f"archive {key} sha256 mismatch in part {idx}")
                    return
                part_idx[0] += 1
                if part_idx[0] < len(part_checks):
                    part_rem[0] = part_checks[part_idx[0]][0]
                    part_hasher[0] = hashlib.sha256()

    def pump() -> None:
        """The stream into the decompressor, counted."""
        try:
            while chunk := os.read(fd, 1 << 20):
                got[0] += len(chunk)
                if hasher is not None:
                    hasher.update(chunk)
                elif part_checks is not None:
                    feed_parts(chunk)
                z.stdin.write(chunk)  # type: ignore[union-attr]
        except (BrokenPipeError, OSError):
            pass
        finally:
            try:
                z.stdin.close()  # type: ignore[union-attr]
            except OSError:
                pass

    feeder = threading.Thread(target=pump, name="archive-fetch", daemon=True)
    feeder.start()
    ok, what = True, ""
    partial: Path | None = None  # the file being written, until it is whole
    extracted_files: set[tuple[Path, str]] = set()
    try:
        with tarfile.open(fileobj=z.stdout, mode="r|") as tf:
            for m in tf:
                hit = _unroot(m.name, trees)
                if hit is None:
                    ok, what = False, f"archive {key} holds {m.name!r}, in none of this job's repositories"
                    break
                tree, rel = hit
                refusal = _member_refusal(m, tree, rel, declared)
                if refusal is not None:
                    ok, what = False, f"archive {key} holds {m.name!r}, {refusal}"
                    break
                target = tree / rel
                m.name = rel
                if m.islnk():  # copy the previously extracted file into an independent inode
                    to = _unroot(m.linkname, trees)
                    if to is None or to[0] != tree:
                        ok, what = False, f"archive {key} links {m.name!r} across the job's repositories"
                        break
                    m = tarfile.tar_filter(m, tree)
                    target = tree / m.name
                    source = tree / to[1]
                    resolved_source = source.resolve()
                    if (to not in extracted_files or not resolved_source.is_relative_to(tree)
                            or source.is_symlink() or not source.is_file() or resolved_source == target.resolve()):
                        ok, what = False, f"archive {key} links {m.name!r} to a file not already extracted"
                        break
                    if target.is_dir() and not target.is_symlink():
                        ok, what = False, f"archive {key} cannot replace directory {m.name!r} with a file"
                        break
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.unlink(missing_ok=True)
                    partial = target
                    shutil.copyfile(source, target)
                    m.mode |= stat.S_IWUSR
                    tf.chown(m, target, numeric_owner=False)
                    tf.chmod(m, target)
                    tf.utime(m, target)
                else:
                    if not m.isdir() and (target.is_symlink() or target.exists()) and not target.is_dir():
                        target.unlink()  # replace, never write through a hard link
                    if m.isfile():
                        m.mode |= stat.S_IWUSR
                        partial = target
                    tf.extract(m, tree, filter="tar")
                partial = None
                if m.isfile() or m.islnk():
                    extracted_files.add(hit)
                else:
                    extracted_files.discard(hit)
                n += 1
        # The tar ends at its end-of-archive block: take what the decompressor still has to write,
        # or closing its pipe kills it (SIGPIPE) and a whole fetch counts as a miss.
        while ok and z.stdout.read(1 << 20):
            pass
    except tarfile.TarError as e:
        ok, what = False, f"archive {key} is torn after {n} entries: {e}"
    except OSError as e:
        ok, what = False, f"archive {key} could not be extracted after {n} entries: {e}"
    finally:
        if partial is not None:  # extraction stopped inside it (module docstring)
            ok = False
            partial.unlink(missing_ok=True)
        if not ok:
            stop()
            z.kill()
        z.stdout.close()
        rc = z.wait()
        feeder.join()
    if not ok:
        return ok, what
    if got[0] != size:
        return False, f"archive {key} is torn: {got[0]} of its {size} bytes came"
    if part_mismatch:
        return False, part_mismatch[0]
    if part_checks is not None and part_idx[0] != len(part_checks):
        return False, f"archive {key} sha256 mismatch: incomplete parts ({part_idx[0]} of {len(part_checks)})"
    if hasher is not None and sha256 is not None:
        actual = hasher.hexdigest()
        if not hmac.compare_digest(actual, sha256):
            return False, f"archive {key} sha256 mismatch: expected {sha256}, got {actual}"
    if rc != 0:
        return False, f"{ZSTD} exited {rc} after {n} entries"
    return True, f"fetched {n} entries"


def evict(archive_dir: str | os.PathLike[str], cap_bytes: int, in_use: Iterable[str] = ()) -> list[str]:
    """Remove the least recently used archives (by their record's mtime) until those left hold at
    most `cap_bytes`, never one of `in_use` (a pack, send or fetch uses it); stray temporary files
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
    ap.add_argument("action", choices=("pack", "send", "serve", "fetch"))
    ap.add_argument("--dir", help="pack, send, serve: this server's archive directory")
    ap.add_argument("--from", dest="source", help="fetch: the packing server, as JSON (`source_command`)")
    ap.add_argument("--key", required=True)
    ap.add_argument("--root", action="append", default=[], metavar="LABEL=TREE",
                    help="pack, fetch: the tree of each repository label (`rooted`)")
    ap.add_argument("--built-from", default=None, help="pack: the source identity its build ran with")
    ap.add_argument("outputs", nargs="*")
    # Intermixed: the outputs come after the options (`pack ... -- <outputs>`), which `parse_args`
    # of Python 3.11 refuses once the action has taken the positionals (`*` matched none there).
    a = ap.parse_intermixed_args(argv)
    if a.action in ("send", "serve"):
        ok, what = (send(a.dir, a.key, sys.stdout.buffer) if a.action == "send"
                    else serve(a.dir, a.key, sys.stdin.buffer, sys.stdout.buffer))
        print(f"dasteam archive {a.action} {a.key}: {what}", file=sys.stderr, flush=True)
        return 0 if ok else ARCHIVE_MISS_EXIT
    ident = os.environ.get(IDENT_ENV) or None
    roots = dict(r.split("=", 1) for r in a.root)
    if a.action == "pack":
        ok, what = pack(a.dir, a.key, roots, a.outputs, ident, a.built_from)
    else:
        src = json.loads(a.source or "{}")
        if not (isinstance(src, dict) and all(src.get(k) for k in ("ssh", "dir", "python", "path"))):
            ok, what = False, "its packing server publishes no address to fetch from ([machine] ssh)"
        else:
            got = fetch_served(source_command(src, a.key, "serve"), a.key, roots, ident) if src.get("serve") else None
            ok, what = got if got is not None else fetch(source_command(src, a.key), a.key, roots, ident)
    print(f"dasteam archive {a.action} {a.key}: {what}", flush=True)
    return 0 if ok else ARCHIVE_MISS_EXIT


if __name__ == "__main__":
    sys.exit(main())
