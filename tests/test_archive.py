# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Build outputs as one archive kept by the server that packed it (`archive`): pack, the stream
another server fetches it by, eviction.

The archive's compressor is the `zstd` binary, which the test host need not have: `zstd_on_path`
puts a stand-in first on `PATH` that frames the stream (a header on compress, checked and removed
on decompress), so a reader that did not decompress fails as it would with zstd's format. A fetch
reads the stream of `send` run here, as the packing server runs it for an ssh connection;
`ssh_on_path` puts a stand-in `ssh` first on `PATH` that runs the remote command on this host."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import io
import json
import os
import socket
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Iterator
from unittest import mock

from dasteam.queue import archive, archive_link, archive_parts, gittree
from dasteam.util import tcp_address

_STAND_IN = """#!{python}
import sys
data = sys.stdin.buffer.read()
magic = b"ZSTD-STAND-IN\\n"
if "-d" in sys.argv[1:]:
    if not data.startswith(magic):
        sys.stderr.write("zstd: not a compressed stream\\n")
        sys.exit(1)
    sys.stdout.buffer.write(data.replace(magic, b""))  # one frame after the other is one stream
else:
    sys.stdout.buffer.write(magic + data)
"""


_SSH_STAND_IN = """#!/bin/sh
# ssh [-o OPTION]... HOST COMMAND: the remote command, run here by the shell as ssh's would.
while [ "$1" = "-o" ]; do shift 2; done
shift
exec sh -c "$*"
"""

_SRC = str(Path(archive.__file__).resolve().parents[2])


@contextlib.contextmanager
def ssh_on_path() -> Iterator[None]:
    """A stand-in `ssh` first on `PATH` (module docstring), for this process and its children."""
    with tempfile.TemporaryDirectory() as td:
        exe = Path(td) / "ssh"
        exe.write_text(_SSH_STAND_IN)
        exe.chmod(0o755)
        with mock.patch.dict(os.environ, {"PATH": f"{td}{os.pathsep}{os.environ.get('PATH', '')}"}):
            yield


def server(archives: Path) -> dict[str, str]:
    """What a packing server's worker publishes for `archives` (`archive.source_command`)."""
    return {"ssh": "packer.test", "dir": str(archives), "python": sys.executable, "path": _SRC}


@contextlib.contextmanager
def zstd_on_path() -> Iterator[None]:
    """A stand-in `zstd` first on `PATH` (module docstring), for this process and its children."""
    with tempfile.TemporaryDirectory() as td:
        exe = Path(td) / archive.ZSTD
        exe.write_text(_STAND_IN.format(python=sys.executable))
        exe.chmod(0o755)
        with mock.patch.dict(os.environ, {"PATH": f"{td}{os.pathsep}{os.environ.get('PATH', '')}"}):
            yield


def _git(ws: Path, *args: str) -> None:
    subprocess.check_output(["git", "-C", str(ws), "-c", "user.name=Queue Test", "-c", "user.email=q@example.com",
                             "-c", "commit.gpgsign=false", *args], stderr=subprocess.STDOUT)


def _checkout(root: Path, files: dict[str, str]) -> Path:
    for rel, text in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    _git(root, "init", "--quiet")
    _git(root, "add", ".")
    _git(root, "commit", "--quiet", "-m", "source")
    return root


SOURCES = {"pkg/A.lean": "def a := 1", "pkg/lean-toolchain": "v4", "dep/B.lean": "def b := 2", ".gitignore": ".lake\n"}
OUTPUTS = ["self/pkg/.lake"]


class ArchiveCase(unittest.TestCase):
    SERVED = False  # fetch ranges side by side (`archive.fetch_served`), not one stream

    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(self._td.name)
        self.archives = self.tmp / "remote" / "archives"
        # The building tree: a dirty workspace (an edit and an untracked file), built.
        self.home = _checkout(self.tmp / "home", SOURCES)
        (self.home / "pkg/A.lean").write_text("def a := 3")
        (self.home / "pkg/New.lean").write_text("def n := 4")
        (self.home / "pkg/.lake/build/lib").mkdir(parents=True)
        (self.home / "pkg/.lake/build/lib/A.olean").write_bytes(b"olean-A" * 100)
        (self.home / "pkg/.lake/build/lib/New.olean").write_bytes(b"olean-N")
        self.built_from = self.ident(self.home)
        self.zstd = zstd_on_path()
        self.zstd.__enter__()
        self.ssh = ssh_on_path()
        self.ssh.__enter__()

    def tearDown(self) -> None:
        self.ssh.__exit__(None, None, None)
        self.zstd.__exit__(None, None, None)
        self._td.cleanup()

    def fetch(self, roots: dict[str, str], ident: str | None, key: str | None = None) -> tuple[bool, str]:
        """Fetch the archive into `roots` from this test's packing server, over (stand-in) ssh."""
        key = key or self.key()
        if self.SERVED:
            got = archive.fetch_served(archive.source_command(server(self.archives), key, "serve"), key, roots, ident)
            assert got is not None
            return got
        return archive.fetch(archive.source_command(server(self.archives), key), key, roots, ident)

    def ident(self, root: Path) -> str:
        got, why = gittree.identity(root)
        self.assertIsNone(why)
        assert got is not None
        return got

    def target(self, changes: dict[str, str] | None = None) -> Path:
        """Another tree with the home workspace's sources as they are (plus `changes`)."""
        files = {**SOURCES, "pkg/A.lean": "def a := 3", "pkg/New.lean": "def n := 4", **(changes or {})}
        return _checkout(self.tmp / f"target-{len(list(self.tmp.iterdir()))}", files)

    def key(self) -> str:
        return archive.build_key(self.built_from, ["lake", "build"], str(self.home / "pkg"),
                                 [str(self.home / "pkg/.lake")], {"PATH": "/bin", "QUEUE_TOKEN": "t"}, {"self": str(self.home)})

    def pack(self) -> tuple[bool, str]:
        return archive.pack(self.archives, self.key(), {"self": str(self.home)}, OUTPUTS, self.ident(self.home),
                            self.built_from)


class TestPackUnpack(ArchiveCase):
    def test_a_dirty_tree_ships(self) -> None:
        ok, what = self.pack()
        self.assertTrue(ok, what)
        self.assertTrue(archive.paths(self.archives, self.key())[0].name.endswith(".tar.zst"))
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        for rel in ("pkg/.lake/build/lib/A.olean", "pkg/.lake/build/lib/New.olean"):
            self.assertEqual((tgt / rel).read_bytes(), (self.home / rel).read_bytes())
        src_st, tgt_st = (self.home / "pkg/.lake/build/lib/A.olean").stat(), (tgt / "pkg/.lake/build/lib/A.olean").stat()
        self.assertEqual(int(src_st.st_mtime), int(tgt_st.st_mtime))

    def test_a_tree_differing_in_one_source_file_does_not(self) -> None:
        # The file is outside the build's directory (pkg/): in dep/, which it reads as a path dependency.
        self.assertTrue(self.pack()[0])
        tgt = self.target({"dep/B.lean": "def b := 5"})
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertFalse(ok)
        self.assertIn("other sources", what)
        self.assertFalse((tgt / "pkg/.lake").exists())

    def test_an_unknown_identity_does_not(self) -> None:
        self.assertTrue(self.pack()[0])
        self.assertFalse(self.fetch({"self": str(self.target())}, None)[0])

    def test_a_lost_archive_is_a_miss(self) -> None:
        self.assertTrue(self.pack()[0])
        archive.paths(self.archives, self.key())[0].unlink()
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertFalse(ok)
        self.assertIn("not there", what)

    def test_pack_refuses_a_workspace_changed_since_its_build(self) -> None:
        (self.home / "dep/B.lean").write_text("def b := 9")
        ok, what = self.pack()
        self.assertFalse(ok)
        self.assertIn("changed since its build", what)
        self.assertIsNone(archive.record(self.archives, self.key()))
        self.assertFalse(self.archives.exists() and any(self.archives.iterdir()))

    def stable_build_identity(self) -> None:
        """Keep the build's tree object, as a checkout or a source snapshot preserves it."""
        _git(self.home, "add", ".")
        _git(self.home, "commit", "--quiet", "-m", "build sources")
        self.built_from = self.ident(self.home)

    def test_pack_refusal_names_changed_sources_and_declared_outputs(self) -> None:
        (self.home / "pkg/build-output.txt").write_text("built output")
        self.stable_build_identity()
        (self.home / "dep/B.lean").write_text("def b := 9")
        (self.home / "dep/New.lean").write_text("def new := 1")
        (self.home / "pkg/build-output.txt").write_text("changed output")
        ok, what = archive.pack(self.archives, self.key(), {"self": str(self.home)}, ["self/pkg/build-output.txt"],
                                self.ident(self.home), self.built_from)
        self.assertFalse(ok)
        self.assertIn("dep/B.lean", what)
        self.assertIn("dep/New.lean", what)
        self.assertIn("pkg/build-output.txt", what)
        self.assertIn("declared outputs are not ignored by git", what)

    def test_declared_outputs_are_mapped_from_pack_root_to_repository_root(self) -> None:
        (self.home / "pkg/build-output.txt").write_text("built output")
        self.stable_build_identity()
        (self.home / "pkg/build-output.txt").write_text("changed output")
        ok, what = archive.pack(self.archives, self.key(), {"self": str(self.home / "pkg")}, ["self/build-output.txt"],
                                self.ident(self.home / "pkg"), self.built_from)
        self.assertFalse(ok)
        self.assertIn("declared outputs are not ignored by git", what)

    def test_a_nested_pack_root_dot_does_not_cover_unrelated_repository_paths(self) -> None:
        self.stable_build_identity()
        (self.home / "dep/B.lean").write_text("def b := 9")
        ok, what = archive.pack(self.archives, self.key(), {"self": str(self.home / "pkg")}, ["self"],
                                self.ident(self.home / "pkg"), self.built_from)
        self.assertFalse(ok)
        self.assertNotIn("declared outputs are not ignored by git", what)

    def test_pack_refusal_bounds_paths_and_reports_the_remainder(self) -> None:
        self.stable_build_identity()
        for i in range(7):
            (self.home / f"pkg/Z{i}.lean").write_text(f"def z{i} := {i}")
        ok, what = self.pack()
        self.assertFalse(ok)
        self.assertIn("changed paths", what)
        self.assertIn("pkg/Z0.lean, pkg/Z1.lean, pkg/Z2.lean, pkg/Z3.lean, pkg/Z4.lean", what)
        self.assertIn("2 more", what)
        self.assertNotIn("Z5.lean", what)
        self.assertNotIn("Z6.lean", what)
        self.assertNotIn("declared outputs are not ignored by git", what)

    def test_unknown_source_pack_refusal_is_unchanged(self) -> None:
        ok, what = archive.pack(self.archives, self.key(), {"self": str(self.home)}, OUTPUTS, self.ident(self.home), None)
        self.assertEqual((ok, what), (False, "the tree's sources changed since its build (or are unknown): not packed"))

    def test_command_line_pack_refusal_is_exit_65_with_paths(self) -> None:
        self.stable_build_identity()
        (self.home / "pkg/A.lean").write_text("def a := 10")
        env = {**os.environ, archive.IDENT_ENV: self.ident(self.home),
               "PYTHONPATH": str(Path(archive.__file__).resolve().parents[2])}
        refused = subprocess.run([sys.executable, "-m", "dasteam.queue.archive", "pack", "--dir", str(self.archives),
                                  "--key", self.key(), "--root", f"self={self.home}", "--built-from", self.built_from,
                                  "--", *OUTPUTS], env=env, capture_output=True, text=True)
        self.assertEqual(refused.returncode, archive.ARCHIVE_MISS_EXIT, refused.stdout)
        self.assertIn("pkg/A.lean", refused.stdout)

    def test_without_zstd_nothing_is_packed_or_unpacked_and_the_binary_is_named(self) -> None:
        self.assertTrue(self.pack()[0])
        tgt = self.target()
        with mock.patch.dict(os.environ, {"PATH": str(self.tmp / "no-bin")}):
            self.assertIn("zstd", str(archive.zstd_missing()))
            ok, what = self.fetch({"self": str(tgt)}, self.built_from)
            self.assertEqual((ok, what), (False, "the zstd binary is not on PATH"))
            self.assertFalse((tgt / "pkg/.lake").exists())

    def test_unpack_replaces_files_and_never_writes_through_a_hard_link(self) -> None:
        self.assertTrue(self.pack()[0])
        tgt = self.target()
        cache = self.tmp / "cache-object"
        cache.write_bytes(b"cached")
        (tgt / "pkg/.lake/build/lib").mkdir(parents=True)
        os.link(cache, tgt / "pkg/.lake/build/lib/A.olean")
        self.assertTrue(self.fetch({"self": str(tgt)}, self.ident(tgt))[0])
        self.assertEqual(cache.read_bytes(), b"cached")
        self.assertEqual((tgt / "pkg/.lake/build/lib/A.olean").read_bytes(), b"olean-A" * 100)

    def test_cached_hardlinks_become_writable_independent_outputs(self) -> None:
        cache = self.tmp / "cache-object"
        cache.write_bytes(b"cache-copy")
        cache.chmod(0o444)
        outputs = ["pkg/.lake/build/lib/A.olean", "pkg/.lake/build/lib/New.olean"]
        for rel in outputs:
            (self.home / rel).unlink()
            os.link(cache, self.home / rel)
        os.symlink("A.olean", self.home / "pkg/.lake/build/lib/Alias.olean")

        self.assertTrue(self.pack()[0])
        packed, _ = archive.paths(self.archives, self.key())
        data = subprocess.check_output([archive.ZSTD, "-d", "-c"], input=packed.read_bytes())
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tf:
            link = tf.getmember(f"self/{outputs[1]}")
            self.assertTrue(link.islnk())
            self.assertEqual(link.linkname, f"self/{outputs[0]}")

        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        for rel in outputs:
            fetched, source = tgt / rel, self.home / rel
            self.assertEqual(fetched.read_bytes(), b"cache-copy")
            self.assertNotEqual(fetched.stat().st_ino, source.stat().st_ino)
            self.assertTrue(stat.S_IMODE(fetched.stat().st_mode) & stat.S_IWUSR)
            self.assertEqual(stat.S_IMODE(source.stat().st_mode), 0o444)
        source_alias = self.home / "pkg/.lake/build/lib/Alias.olean"
        fetched_alias = tgt / "pkg/.lake/build/lib/Alias.olean"
        self.assertTrue(source_alias.is_symlink())
        self.assertTrue(fetched_alias.is_symlink())
        self.assertEqual(os.readlink(fetched_alias), "A.olean")
        self.assertNotEqual((tgt / outputs[0]).stat().st_ino, (tgt / outputs[1]).stat().st_ino)
        self.assertEqual(stat.S_IMODE(cache.stat().st_mode), 0o444)
        (tgt / outputs[0]).write_bytes(b"downstream build wrote this output")
        self.assertEqual((tgt / outputs[1]).read_bytes(), b"cache-copy")
        self.assertEqual(cache.read_bytes(), b"cache-copy")

    def test_fetch_copies_hardlink_members_from_an_existing_archive(self) -> None:
        original, alias = "pkg/.lake/build/lib/A.olean", "pkg/.lake/build/lib/Alias.olean"
        content = b"cached output"
        tar = io.BytesIO()
        with tarfile.open(fileobj=tar, mode="w") as tf:
            file = tarfile.TarInfo(f"self/{original}")
            file.mode = 0o544
            file.mtime = 123456
            file.size = len(content)
            tf.addfile(file, io.BytesIO(content))
            link = tarfile.TarInfo(f"self/{alias}")
            link.type = tarfile.LNKTYPE
            link.linkname = file.name
            link.mode = file.mode
            link.mtime = file.mtime
            tf.addfile(link)

        arc_p, meta_p = archive.paths(self.archives, self.key())
        self.archives.mkdir(parents=True)
        data = subprocess.check_output([archive.ZSTD, "-c"], input=tar.getvalue())
        arc_p.write_bytes(data)
        meta_p.write_text(json.dumps({"size": len(data), "source": self.built_from, "outputs": OUTPUTS}))

        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        a, b = tgt / original, tgt / alias
        self.assertNotEqual(a.stat().st_ino, b.stat().st_ino)
        for fetched in (a, b):
            self.assertEqual(fetched.read_bytes(), content)
            self.assertEqual(stat.S_IMODE(fetched.stat().st_mode), 0o744)
            self.assertEqual(fetched.stat().st_mtime, file.mtime)
        b.write_bytes(b"modified output")
        self.assertEqual(a.read_bytes(), content)

    def test_a_pack_does_not_wait_for_the_disk(self) -> None:
        # The archive is reproducible and a torn one is refused at the fetch: no fsync.
        with mock.patch("os.fsync", side_effect=AssertionError("fsync")):
            ok, what = self.pack()
        self.assertTrue(ok, what)

    def test_bytes_after_the_tar_end_do_not_fail_the_fetch(self) -> None:
        # The tar reader stops at the end-of-archive block while the decompressor may still have
        # padding to write: closing its pipe then killed it, and a whole fetch counted as a miss.
        self.assertTrue(self.pack()[0])
        arc_p, meta_p = archive.paths(self.archives, self.key())
        tar = subprocess.check_output([archive.ZSTD, "-d", "-c"], input=arc_p.read_bytes())
        data = subprocess.check_output([archive.ZSTD, "-c"], input=tar + bytes(1 << 22))
        arc_p.write_bytes(data)
        meta = json.loads(meta_p.read_text())
        del meta["parts"]  # one stream, as older code packed it
        meta.pop("parts_sha256", None)
        meta_p.write_text(json.dumps({**meta, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}))
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)

    def test_a_torn_stream_is_a_miss(self) -> None:
        # The connection or the packing server goes away halfway: the stream ends early.
        self.assertTrue(self.pack()[0])
        size = archive.paths(self.archives, self.key())[0].stat().st_size
        send = archive.source_command(server(self.archives), self.key())
        torn = ["sh", "-c", f'{send[-1]} | head -c {size // 2 + 200}']
        tgt = self.target()
        ok, what = archive.fetch(torn, self.key(), {"self": str(tgt)}, self.ident(tgt))
        self.assertFalse(ok)
        self.assertTrue("torn" in what or "exited" in what, what)

    def test_a_stream_torn_inside_a_file_leaves_no_part_of_it(self) -> None:
        # The stream ends in the middle of an output file: the fetch is a miss, and every file it
        # left is whole (the build that then runs there may take a file it finds as its own).
        big = os.urandom(1 << 18)
        (self.home / "pkg/.lake/build/lib/Big.olean").write_bytes(big)
        self.assertTrue(self.pack()[0])
        at = archive.paths(self.archives, self.key())[0].read_bytes().index(big[:64]) + len(big) // 2
        send = archive.source_command(server(self.archives), self.key())
        tgt = self.target()
        ok, what = archive.fetch(["sh", "-c", f"{send[-1]} | head -c {at}"], self.key(), {"self": str(tgt)},
                                 self.ident(tgt))
        self.assertFalse(ok)
        self.assertIn("torn", what)
        left = [p for p in (tgt / "pkg/.lake").rglob("*") if p.is_file()]
        for p in left:
            self.assertEqual(p.read_bytes(), (self.home / p.relative_to(tgt)).read_bytes(), p)
        self.assertNotIn(tgt / "pkg/.lake/build/lib/Big.olean", left)

    def test_the_stream_is_read_from_the_packing_servers_address(self) -> None:
        cmd = archive.source_command({"ssh": "u@m2", "dir": "/d", "python": "/py", "path": "/src"}, "k")
        self.assertEqual(cmd[:-2], ["ssh", *archive.SSH_OPTIONS])
        self.assertEqual(cmd[-2], "u@m2")
        self.assertEqual(cmd[-1], "env PYTHONPATH=/src /py -m dasteam.queue.archive send --dir /d --key k")

    def test_the_key_names_no_host_tree_and_no_attempt(self) -> None:
        tgt = self.target()
        theirs = archive.build_key(self.ident(tgt), ["lake", "build"], str(tgt / "pkg"), [str(tgt / "pkg/.lake")],
                                   {"PATH": "/bin", "QUEUE_TOKEN": "other"}, {"self": str(tgt)})
        self.assertEqual(theirs, self.key())

    def test_command_line_exit_status(self) -> None:
        env = {**os.environ, archive.IDENT_ENV: self.ident(self.home),
               "PYTHONPATH": str(Path(archive.__file__).resolve().parents[2])}
        base = [sys.executable, "-m", "dasteam.queue.archive"]
        common = ["--dir", str(self.archives), "--key", self.key()]
        rc = subprocess.run([*base, "pack", *common, "--root", f"self={self.home}", "--built-from", self.built_from,
                             "--", *OUTPUTS], env=env, capture_output=True).returncode
        self.assertEqual(rc, 0)
        tgt = self.target({"dep/B.lean": "other"})
        fetch = [*base, "fetch", "--from", json.dumps(server(self.archives)), "--key", self.key(), "--root", f"self={tgt}"]
        miss = subprocess.run(fetch, env={**env, archive.IDENT_ENV: self.ident(tgt)}, capture_output=True)
        self.assertEqual(miss.returncode, archive.ARCHIVE_MISS_EXIT, miss.stdout)
        self.assertIn(b"other sources", miss.stdout)
        tgt = self.target()
        got = subprocess.run([*fetch[:-1], f"self={tgt}"], env={**env, archive.IDENT_ENV: self.ident(tgt)},
                             capture_output=True)
        self.assertEqual(got.returncode, 0, got.stdout + got.stderr)
        self.assertEqual((tgt / "pkg/.lake/build/lib/New.olean").read_bytes(), b"olean-N")
        unnamed = subprocess.run([*fetch[:5], "{}", *fetch[6:]], env={**env, archive.IDENT_ENV: self.ident(tgt)},
                                 capture_output=True)
        self.assertEqual(unnamed.returncode, archive.ARCHIVE_MISS_EXIT)
        self.assertIn(b"[machine] ssh", unnamed.stdout)

    def test_pack_records_sha256_and_fetch_verifies_it(self) -> None:
        ok, what = self.pack()
        self.assertTrue(ok, what)
        arc_p, meta_p = archive.paths(self.archives, self.key())
        data = arc_p.read_bytes()
        meta = json.loads(meta_p.read_text())
        self.assertEqual(meta["sha256"], hashlib.sha256(data).hexdigest())
        raw_parts = base64.b64decode(meta["parts_sha256"])
        self.assertEqual(len(raw_parts), len(meta["parts"]) * 32)
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)

    def test_flipped_byte_is_refused_with_miss_exit(self) -> None:
        ok, what = self.pack()
        self.assertTrue(ok, what)
        arc_p, _ = archive.paths(self.archives, self.key())
        data = bytearray(arc_p.read_bytes())
        # Flip a byte inside the file payload so the stand-in zstd frame check does not catch it.
        idx = data.index(b"olean-A")
        data[idx] ^= 0x01
        arc_p.write_bytes(data)
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertFalse(ok)
        self.assertIn("sha256 mismatch", what)
        env = {**os.environ, archive.IDENT_ENV: self.ident(tgt),
               "PYTHONPATH": str(Path(archive.__file__).resolve().parents[2])}
        src = {**server(self.archives), **({"serve": True} if self.SERVED else {})}
        res = subprocess.run([sys.executable, "-m", "dasteam.queue.archive", "fetch", "--from", json.dumps(src),
                              "--key", self.key(), "--root", f"self={tgt}"], env=env, capture_output=True, text=True)
        self.assertEqual(res.returncode, archive.ARCHIVE_MISS_EXIT, res.stdout)
        self.assertIn("sha256 mismatch", res.stdout)

    def test_missing_sha256_in_older_record_still_works(self) -> None:
        ok, what = self.pack()
        self.assertTrue(ok, what)
        _, meta_p = archive.paths(self.archives, self.key())
        meta = json.loads(meta_p.read_text())
        meta.pop("sha256", None)
        meta.pop("parts_sha256", None)
        meta_p.write_text(json.dumps(meta))
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)

    def test_invalid_sha256_in_record_is_refused(self) -> None:
        ok, what = self.pack()
        self.assertTrue(ok, what)
        _, meta_p = archive.paths(self.archives, self.key())
        meta = json.loads(meta_p.read_text())
        meta["sha256"] = "not-a-valid-sha256"
        meta_p.write_text(json.dumps(meta))
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertFalse(ok)
        self.assertIn("invalid sha256", what)

    def test_single_part_sha256_checked_without_parts_sha256(self) -> None:
        ok, what = self.pack()
        self.assertTrue(ok, what)
        arc_p, meta_p = archive.paths(self.archives, self.key())
        meta = json.loads(meta_p.read_text())
        self.assertEqual(len(meta["parts"]), 1)
        meta.pop("parts_sha256", None)
        meta_p.write_text(json.dumps(meta))
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        data = bytearray(arc_p.read_bytes())
        data[data.index(b"olean-A")] ^= 0x01
        arc_p.write_bytes(data)
        tgt2 = self.target()
        ok, what = self.fetch({"self": str(tgt2)}, self.ident(tgt2))
        self.assertFalse(ok)
        self.assertIn("sha256 mismatch", what)


class TestProductsOnly(ArchiveCase):
    """An archive holds what a build produced, never a checkout, and a fetch touches nothing else
    of the tree it fetches into, whatever the archive holds."""

    LAKE = "self/pkg/.lake"

    def refused_pack(self, roots: dict[str, str], outputs: list[str], why: str) -> None:
        ok, what = archive.pack(self.archives, "k", roots, outputs, self.built_from, self.built_from)
        self.assertFalse(ok, what)
        self.assertIn(why, what)
        self.assertEqual([p.name for p in self.archives.glob("*")] if self.archives.exists() else [], [])

    def refused_fetch(self, tree: Path, why: str, kept: list[Path]) -> None:
        """The fetch of `k` into `tree` is refused, and each file of `kept` is as it was."""
        before = {p: p.read_bytes() for p in kept}
        ok, what = self.fetch({"self": str(tree)}, self.built_from, "k")
        self.assertEqual({p: p.read_bytes() if p.exists() else None for p in kept}, before)
        self.assertFalse(ok, what)
        self.assertIn(why, what)

    def store(self, tar: io.BytesIO, outputs: list[str]) -> None:
        """The archive `k` of the tar `tar`, as code that did not refuse it would have packed it."""
        data = subprocess.check_output([archive.ZSTD, "-c"], input=tar.getvalue())
        arc_p, meta_p = archive.paths(self.archives, "k")
        self.archives.mkdir(parents=True, exist_ok=True)
        arc_p.write_bytes(data)
        meta_p.write_text(json.dumps({"size": len(data), "source": self.built_from, "outputs": outputs,
                                      **({"parts": [len(data)]} if self.SERVED else {})}))

    def store_member(self, name: str) -> None:
        """An archive that declares `LAKE` and holds one file, `name`."""
        tar = io.BytesIO()
        with tarfile.open(fileobj=tar, mode="w") as tf:
            m = tarfile.TarInfo(name)
            m.size = len(b"theirs")
            tf.addfile(m, io.BytesIO(b"theirs"))
        self.store(tar, [self.LAKE])

    def test_a_whole_repository_is_not_packed(self) -> None:
        (self.home / "pkg/.lake/dep").mkdir()
        for roots, outputs in (
                ({"self": str(self.home)}, ["self"]),
                # A second repository is one too, also when an output holds it.
                ({"self": str(self.home), "repos/dep": str(self.home / "pkg/.lake/dep")}, ["repos/dep"]),
                ({"self": str(self.home), "repos/dep": str(self.home / "pkg/.lake/dep")}, [self.LAKE])):
            with self.subTest(outputs=outputs):
                self.refused_pack(roots, outputs, f"hold a whole repository: {outputs[0]}")

    def test_an_output_with_a_git_at_any_depth_is_not_packed(self) -> None:
        nested = self.home / "pkg/.lake/packages/dep"
        (nested / ".git").mkdir(parents=True)  # a clone's
        (nested / ".git/HEAD").write_text("ref: refs/heads/main\n")
        self.refused_pack({"self": str(self.home)}, [self.LAKE], "packages/dep/.git")
        (nested / ".git/HEAD").unlink()
        (nested / ".git").rmdir()
        (nested / ".git").write_text("gitdir: /packer/mirror.git/worktrees/x\n")  # a linked worktree's
        self.refused_pack({"self": str(self.home)}, [self.LAKE], "packages/dep/.git")

    def test_an_archive_of_a_whole_repository_changes_nothing(self) -> None:
        # Both trees are linked worktrees of their host's own mirror, as workers' checkouts are,
        # with ignored files of the runs in them.
        trees = {}
        for host in ("packer", "fetcher"):
            mirror = _checkout(self.tmp / host / "mirror", {**SOURCES, ".gitignore": ".lake\nrun.json\n"})
            trees[host] = self.tmp / host / "checkout"
            _git(mirror, "worktree", "add", "--quiet", "--detach", str(trees[host]))
            (trees[host] / "run.json").write_text(host)
        packer, fetcher = trees["packer"], trees["fetcher"]
        self.built_from = self.ident(packer)
        self.assertNotEqual((packer / ".git").read_bytes(), (fetcher / ".git").read_bytes())
        tar = io.BytesIO()
        with tarfile.open(fileobj=tar, mode="w") as tf:
            tf.add(packer, arcname="self")
        self.store(tar, ["self"])
        self.refused_fetch(fetcher, "is of a whole repository (self)", [fetcher / ".git", fetcher / "run.json"])
        self.assertEqual(self.ident(fetcher), self.built_from)

    def test_a_git_member_is_refused_at_any_depth(self) -> None:
        tgt = self.target()
        dep = tgt / "pkg/.lake/packages/dep"
        dep.mkdir(parents=True)
        (dep / ".git").write_text("ours")
        self.store_member(f"{self.LAKE}/packages/dep/.git")
        self.refused_fetch(tgt, "part of a Git repository", [dep / ".git"])

    def test_a_file_the_archive_does_not_declare_is_not_overwritten(self) -> None:
        tgt = self.target()
        (tgt / "run.json").write_text("ours")
        self.store_member("self/run.json")
        self.refused_fetch(tgt, "under none of its declared outputs", [tgt / "run.json"])

    def test_a_path_outside_the_tree_is_refused_and_the_file_there_kept(self) -> None:
        tgt = self.target()
        (tgt / "pkg/.lake").mkdir()
        victim = tgt.parent / "victim"
        for name in ("self/../victim", f"{self.LAKE}/../../../victim"):
            with self.subTest(name=name):
                victim.write_text("ours")
                self.store_member(name)
                self.refused_fetch(tgt, "no plain path", [victim])

    def test_nothing_is_written_through_a_symbolic_link_out_of_the_output(self) -> None:
        tgt = self.target()
        (tgt / "pkg/.lake").mkdir()
        (tgt / "pkg/.lake/link").symlink_to(tgt / "dep")
        self.store_member(f"{self.LAKE}/link/B.lean")
        self.refused_fetch(tgt, "behind a symbolic link", [tgt / "dep/B.lean"])


class TestSecondRepository(ArchiveCase):
    def test_outputs_in_a_second_repository_go_back_to_its_tree_wherever_it_is(self) -> None:
        # The build wrote into the job's own repository and into its second one, `paired`; the
        # fetching host's trees of both are elsewhere, and the one apart from the other.
        paired = self.tmp / "paired"
        (paired / "target/ci").mkdir(parents=True)
        (paired / "target/ci/move").write_bytes(b"binary")
        roots = {"self": str(self.home), "repos/paired": str(paired)}
        writes = [str(self.home / "pkg/.lake"), str(paired / "target")]
        key = archive.build_key(self.built_from, ["cargo", "build"], str(paired), writes, {}, roots)
        outputs = sorted(archive.rooted(w, roots) or "" for w in writes)
        self.assertEqual(outputs, ["repos/paired/target", "self/pkg/.lake"])
        ok, what = archive.pack(self.archives, key, roots, outputs, self.built_from, self.built_from)
        self.assertTrue(ok, what)
        tgt, tgt_paired = self.target(), self.tmp / "w" / "co-1234"
        tgt_paired.mkdir(parents=True)
        there = {"self": str(tgt), "repos/paired": str(tgt_paired)}
        ok, what = self.fetch(there, self.built_from, key)
        self.assertTrue(ok, what)
        self.assertEqual((tgt_paired / "target/ci/move").read_bytes(), b"binary")
        self.assertEqual((tgt / "pkg/.lake/build/lib/New.olean").read_bytes(), b"olean-N")
        # The key is the same from the other host's trees: it names the repositories, not the paths.
        self.assertEqual(archive.build_key(self.built_from, ["cargo", "build"], str(tgt_paired),
                                           [str(tgt / "pkg/.lake"), str(tgt_paired / "target")], {}, there), key)

    def test_an_output_in_none_of_the_jobs_repositories_is_not_packed(self) -> None:
        ok, what = archive.pack(self.archives, self.key(), {"self": str(self.home)}, ["/elsewhere/target"],
                                self.built_from, self.built_from)
        self.assertEqual((ok, what), (False, "outputs outside the job's repositories: /elsewhere/target"))


class TestEvict(ArchiveCase):
    def _archive(self, key: str, size: int, used: float) -> None:
        self.archives.mkdir(parents=True, exist_ok=True)
        arc_p, meta_p = archive.paths(self.archives, key)
        arc_p.write_bytes(b"x" * size)
        meta_p.write_text(json.dumps({"key": key, "size": size}))
        os.utime(meta_p, (used, used))

    def test_the_cap_evicts_the_least_recently_used_and_keeps_one_in_use(self) -> None:
        now = time.time()
        self._archive("old", 400, now - 300)
        self._archive("busy", 400, now - 200)
        self._archive("mid", 400, now - 100)
        self._archive("new", 400, now)
        gone = archive.evict(self.archives, 900, in_use={"busy"})
        self.assertEqual(gone, ["old", "mid"])
        self.assertIsNone(archive.record(self.archives, "old"))
        self.assertIsNotNone(archive.record(self.archives, "busy"))
        self.assertIsNotNone(archive.record(self.archives, "new"))

    def test_a_fetch_makes_an_archive_recent(self) -> None:
        self.assertTrue(self.pack()[0])
        _, meta_p = archive.paths(self.archives, self.key())
        os.utime(meta_p, (time.time() - 1000, time.time() - 1000))
        self._archive("newer", 10, time.time() - 500)
        tgt = self.target()
        self.assertTrue(self.fetch({"self": str(tgt)}, self.ident(tgt))[0])
        size = archive.record(self.archives, self.key())["size"]  # type: ignore[index]
        self.assertEqual(archive.evict(self.archives, size), ["newer"])

    def test_a_record_without_its_archive_is_dropped(self) -> None:
        self._archive("k", 10, time.time())
        archive.paths(self.archives, "k")[0].unlink()
        archive.evict(self.archives, 10**9)
        self.assertFalse(archive.paths(self.archives, "k")[1].exists())



class TestPackUnpackServed(TestPackUnpack):
    """The same, fetched by ranges side by side."""

    SERVED = True


class TestProductsOnlyServed(TestProductsOnly):
    """The same of an archive in parts, extracted by worker processes."""

    SERVED = True


class TestParts(ArchiveCase):
    """An archive of many parts (`archive_parts`), over ssh and over TCP (`archive_link`)."""

    SERVED = True
    LIB = "pkg/.lake/build/lib"

    def setUp(self) -> None:
        super().setUp()
        for patched in (mock.patch.object(archive_parts, "PART_BYTES", 4096), mock.patch.object(archive_link, "SSH_LINKS", 3),
                        mock.patch.object(archive_link, "SSH_LINKS_BYTES", 0)):
            patched.start()
            self.addCleanup(patched.stop)
        lib = self.home / self.LIB
        self.big = os.urandom(10_000)
        (lib / "Big.olean").write_bytes(self.big)  # split: three parts of contents
        (lib / "Exact.olean").write_bytes(os.urandom(8192))  # split, without padding
        for i in range(8):
            (lib / f"S{i}.olean").write_bytes(os.urandom(1500))
        (lib / "Empty.olean").write_bytes(b"")
        os.link(lib / "Big.olean", lib / "Hard.olean")
        os.symlink("Big.olean", lib / "Sym.olean")
        (lib / "Big.olean").chmod(0o555)
        os.utime(lib / "Big.olean", (1000, 1000))
        os.utime(lib, (2000, 2000))

    def packed(self) -> dict:
        ok, what = self.pack()
        self.assertTrue(ok, what)
        return json.loads(archive.paths(self.archives, self.key())[1].read_text())

    def rewrite(self, **changes: object) -> None:
        meta_p = archive.paths(self.archives, self.key())[1]
        meta_p.write_text(json.dumps({**json.loads(meta_p.read_text()), **changes}))

    def assert_fetched(self, tgt: Path) -> None:
        self.assertEqual(sorted(p.name for p in (tgt / self.LIB).iterdir()),
                         sorted(p.name for p in (self.home / self.LIB).iterdir()))
        for p in (self.home / self.LIB).iterdir():
            self.assertEqual((tgt / self.LIB / p.name).read_bytes(), p.read_bytes(), p.name)
        big = (tgt / self.LIB / "Big.olean").stat()
        self.assertEqual((stat.S_IMODE(big.st_mode), big.st_mtime, big.st_nlink), (0o755, 1000, 1))
        self.assertEqual((tgt / self.LIB).stat().st_mtime, 2000)
        self.assertEqual(os.readlink(tgt / self.LIB / "Sym.olean"), "Big.olean")

    def assert_missed(self, tgt: Path, got: tuple[bool, str], why: str) -> None:
        """A miss that left whole files only, and no temporary ones."""
        self.assertFalse(got[0], got[1])
        self.assertIn(why, got[1])
        for p in (tgt / "pkg/.lake").rglob("*"):
            if p.is_file():
                self.assertEqual(p.read_bytes(), (self.home / p.relative_to(tgt)).read_bytes(), p)
            self.assertFalse(p.name.startswith(archive_parts.TEMP), p)

    def test_parts_side_by_side_are_the_outputs(self) -> None:
        meta = self.packed()
        self.assertEqual([n for _, n in (p for p in meta["parts"] if isinstance(p, list))], [4096, 4096, 2048, 4096, 4096])
        self.assertEqual(sum(p[0] if isinstance(p, list) else p for p in meta["parts"]), meta["size"])
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        self.assertIn("over 3 ssh links", what)
        self.assert_fetched(tgt)
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))  # over what is there
        self.assertTrue(ok, what)
        self.assert_fetched(tgt)

    def test_code_that_knows_no_parts_reads_one_tar(self) -> None:
        self.packed()
        tgt = self.target()
        ok, what = archive.fetch(archive.source_command(server(self.archives), self.key()), self.key(),
                                 {"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        self.assertEqual((tgt / self.LIB / "Big.olean").read_bytes(), self.big)
        self.assertEqual((tgt / self.LIB / "Hard.olean").read_bytes(), self.big)

    def test_a_server_that_does_not_serve_is_asked_for_the_stream(self) -> None:
        # An older forced command refuses `serve`: no answer, and `main` asks for `send`.
        self.packed()
        self.assertIsNone(archive.fetch_served(["sh", "-c", "exit 126"], self.key(), {"self": "/x"}, "t"))
        tgt = self.target()
        with mock.patch.object(archive, "fetch_served", return_value=None) as served, \
                mock.patch.dict(os.environ, {archive.IDENT_ENV: self.ident(tgt)}), mock.patch("builtins.print"):
            rc = archive.main(["fetch", "--from", json.dumps({**server(self.archives), "serve": True}), "--key", self.key(),
                               "--root", f"self={tgt}"])
        self.assertEqual(rc, 0)
        self.assertEqual(served.call_count, 1)
        self.assertEqual((tgt / self.LIB / "Big.olean").read_bytes(), self.big)

    def test_over_tcp(self) -> None:
        self.packed()
        archive_link.publish(self.archives, "127.0.0.1:20000-60000", None)
        tgt = self.target()
        ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        self.assertIn(" tcp links", what)
        self.assert_fetched(tgt)
        # An address nobody can reach: ssh.
        archive_link.publish(self.archives, "127.0.0.1:20000-60000", None)
        tgt = self.target()
        with mock.patch.object(archive_link.TcpLink, "__init__", side_effect=ConnectionRefusedError()):
            ok, what = self.fetch({"self": str(tgt)}, self.ident(tgt))
        self.assertTrue(ok, what)
        self.assertIn(" ssh links", what)
        archive_link.publish(self.archives, None, None)
        self.assertFalse((self.archives / archive_link.LISTEN).exists())

    def test_tcp_serves_only_who_knows_the_token_and_is_believed_only_with_it(self) -> None:
        self.packed()
        archive_link.publish(self.archives, "127.0.0.1:20000-60000", None)
        first = archive_link.SshLink(archive.source_command(server(self.archives), self.key(), "serve"))
        self.addCleanup(first.close)
        first.open()
        self.assertNotIn("tcp", first.meta)
        with self.assertRaises(OSError):
            archive_link.TcpLink({**first.tcp, "token": "0" * 64})
        with socket.create_connection((first.tcp["host"], first.tcp["port"]), timeout=10) as s:
            s.sendall(b"0" * 32 + b"\n" + b"0" * 64 + b"\n0 100\n")
            got = b""
            with contextlib.suppress(ConnectionResetError):
                while more := s.recv(4096):
                    got += more
        self.assertEqual(len(got), 33)  # its nonce, and nothing else
        # Another server at that address: the fetching side does not take it for the right one.
        with socket.create_server(("127.0.0.1", 0)) as other:
            def answer() -> None:
                conn, _ = other.accept()
                with conn:
                    conn.sendall(b"0" * 32 + b"\n" + b"0" * 64 + b"\n")
                    conn.recv(4096)
            t = threading.Thread(target=answer)
            t.start()
            with self.assertRaises(OSError):
                archive_link.TcpLink({**first.tcp, "port": other.getsockname()[1]})
            t.join()

    def test_parts_that_are_not_the_archives_are_a_miss(self) -> None:
        meta = self.packed()
        parts, tgt = meta["parts"], self.target()
        roots, ident = {"self": str(tgt)}, self.ident(tgt)
        for wrong in ([], None, "x", parts[:-1], [*parts, 1], [0, *parts], [[parts[0], 5], *parts[1:]], [True, *parts]):
            with self.subTest(wrong=wrong):
                self.rewrite(parts=wrong)
                self.assert_missed(tgt, self.fetch(roots, ident), "lists no parts")
        i = next(i for i, p in enumerate(parts) if isinstance(p, list))
        for wrong in ([*parts[:i], [parts[i][0], 4095], *parts[i + 1:]],  # contents of another size
                      [*parts[:i], parts[i][0], *parts[i + 1:]],  # contents taken for members
                      [*parts[:-1], [parts[-1], 512]]):  # members taken for contents
            with self.subTest(wrong=wrong):
                self.rewrite(parts=wrong)
                self.assert_missed(tgt, self.fetch(roots, ident), "torn")

    def test_a_damaged_part_is_a_miss(self) -> None:
        self.packed()
        arc_p, _ = archive.paths(self.archives, self.key())
        data = bytearray(arc_p.read_bytes())
        data[data.index(self.big[4096:4160]) - len(b"ZSTD-STAND-IN\n")] ^= 0xFF  # the second of the split file's
        arc_p.write_bytes(data)
        tgt = self.target()
        self.assert_missed(tgt, self.fetch({"self": str(tgt)}, self.ident(tgt)), "torn")
        self.assertFalse((tgt / self.LIB / "Big.olean").exists())

    def test_multipart_tcp_flipped_byte_is_refused(self) -> None:
        self.packed()
        archive_link.publish(self.archives, "127.0.0.1:20000-60000", None)
        self.addCleanup(archive_link.publish, self.archives, None, None)
        arc_p, _ = archive.paths(self.archives, self.key())
        data = bytearray(arc_p.read_bytes())
        idx = data.index(self.big[4096:4160]) + 10
        data[idx] ^= 0x01
        arc_p.write_bytes(data)
        tgt = self.target()
        self.assert_missed(tgt, self.fetch({"self": str(tgt)}, self.ident(tgt)), "sha256 mismatch")
        self.assertFalse((tgt / self.LIB / "Big.olean").exists())

    def test_invalid_parts_sha256_is_a_miss(self) -> None:
        meta = self.packed()
        tgt = self.target()
        roots, ident = {"self": str(tgt)}, self.ident(tgt)
        for bad in ("not-base64!!!", base64.b64encode(b"short").decode("ascii"), 123):
            with self.subTest(bad=bad):
                self.rewrite(parts_sha256=bad)
                self.assert_missed(tgt, self.fetch(roots, ident), "invalid parts_sha256")
        raw_parts = base64.b64decode(meta["parts_sha256"])
        self.assertEqual(len(raw_parts), len(meta["parts"]) * 32)
        self.assertEqual(meta["sha256"], hashlib.sha256(raw_parts).hexdigest())

    def test_multipart_streamed_flipped_byte_is_refused(self) -> None:
        self.packed()
        arc_p, _ = archive.paths(self.archives, self.key())
        data = bytearray(arc_p.read_bytes())
        idx = data.index(self.big[4096:4160]) + 10
        data[idx] ^= 0x01
        arc_p.write_bytes(data)
        tgt = self.target()
        ok, what = archive.fetch(archive.source_command(server(self.archives), self.key()), self.key(),
                                 {"self": str(tgt)}, self.ident(tgt))
        self.assertFalse(ok, what)
        self.assertIn("sha256 mismatch", what)

    def test_a_server_that_goes_away_is_a_miss(self) -> None:
        self.packed()
        size = archive.paths(self.archives, self.key())[0].stat().st_size
        serve = archive.source_command(server(self.archives), self.key(), "serve")
        tgt = self.target()
        cut = self.tmp / "cut.py"  # passes on the first bytes as they come, then ends with its server
        cut.write_text("import os, shlex, subprocess, sys\n"
                       "p = subprocess.Popen(shlex.split(sys.argv[1]), stdout=subprocess.PIPE)\n"
                       f"left = {size // 4}\n"
                       "while left and (d := os.read(p.stdout.fileno(), left)):\n"
                       "    os.write(1, d)\n    left -= len(d)\n"
                       "p.kill()\n")
        cmd = [sys.executable, str(cut), serve[-1]]
        got = archive.fetch_served(cmd, self.key(), {"self": str(tgt)}, self.ident(tgt))
        assert got is not None
        self.assert_missed(tgt, got, "ended")

    def test_a_server_that_stalls_is_a_miss(self) -> None:
        meta = self.packed()
        script = f"import sys, time; print({json.dumps(json.dumps(meta))}, flush=True); time.sleep(60)"
        tgt = self.target()
        with mock.patch.object(archive_link, "STALL_S", 0.2):
            got = archive.fetch_served([sys.executable, "-c", script], self.key(), {"self": str(tgt)}, self.ident(tgt))
        assert got is not None
        self.assert_missed(tgt, got, "ended")

    def test_a_member_twice_and_a_link_out_of_the_output_are_refused(self) -> None:
        name = "self/pkg/.lake/x"
        for second, why in ((tarfile.REGTYPE, "twice"), (tarfile.FIFOTYPE, "neither a file")):
            with self.subTest(why=why):
                tar = io.BytesIO()
                with tarfile.open(fileobj=tar, mode="w") as tf:
                    for kind in (tarfile.REGTYPE, second):
                        m = tarfile.TarInfo(name)
                        m.type = kind
                        tf.addfile(m)
                self.store_archive(tar)
                ok, what = self.fetch({"self": str(self.target())}, self.built_from, "k")
                self.assertFalse(ok, what)
                self.assertIn(why, what)
        # A link the archive brings, and a member behind it: nothing is written where it leads.
        away = self.tmp / "away"
        away.mkdir()
        tar = io.BytesIO()
        with tarfile.open(fileobj=tar, mode="w") as tf:
            for name, to in (("self/pkg/.lake/d", str(away)), ("self/pkg/.lake/d/y", "z")):
                m = tarfile.TarInfo(name)
                m.type, m.linkname = tarfile.SYMTYPE, to
                tf.addfile(m)
        self.store_archive(tar)
        ok, what = self.fetch({"self": str(self.target())}, self.built_from, "k")
        self.assertFalse(ok, what)
        self.assertEqual(list(away.iterdir()), [])

    def store_archive(self, tar: io.BytesIO) -> None:
        data = subprocess.check_output([archive.ZSTD, "-c"], input=tar.getvalue())
        arc_p, meta_p = archive.paths(self.archives, "k")
        self.archives.mkdir(parents=True, exist_ok=True)
        arc_p.write_bytes(data)
        meta_p.write_text(json.dumps({"size": len(data), "source": self.built_from, "outputs": OUTPUTS, "parts": [len(data)]}))

    def test_the_record_of_a_large_archive_stays_one_short_line(self) -> None:
        m = tarfile.TarInfo("self/x")
        m.size = 1 << 40
        with mock.patch.object(archive_parts, "PART_BYTES", 32 << 20):
            parts = [p.size if not p.contents else [p.size, p.size] for p in archive_parts._cut([(m, "/x")] * 2)]
        self.assertLess(len(parts), 1100)
        self.assertLess(len(json.dumps(parts)), 1 << 15)

    def test_the_address_of_archive_tcp(self) -> None:
        self.assertEqual(tcp_address("10.0.0.1:7000-7007"), ("10.0.0.1", 7000, 7007))
        self.assertEqual(tcp_address("10.0.0.1:7000"), ("10.0.0.1", 7000, 7000))
        for bad in ("host:1", "10.0.0.1", "10.0.0.1:0", "10.0.0.1:9-8", "10.1:7000", ":7000"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                tcp_address(bad)


if __name__ == "__main__":
    unittest.main()
