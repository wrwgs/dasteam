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

import contextlib
import io
import json
import os
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path
from typing import Iterator
from unittest import mock

from dasteam.queue import archive, gittree

_STAND_IN = """#!{python}
import sys
data = sys.stdin.buffer.read()
magic = b"ZSTD-STAND-IN\\n"
if "-d" in sys.argv[1:]:
    if not data.startswith(magic):
        sys.stderr.write("zstd: not a compressed stream\\n")
        sys.exit(1)
    sys.stdout.buffer.write(data[len(magic):])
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
        meta_p.write_text(json.dumps({**json.loads(meta_p.read_text()), "size": len(data)}))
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
        self.assertEqual(cmd[:4], ["ssh", "-o", "BatchMode=yes", "u@m2"])
        self.assertEqual(cmd[4], "env PYTHONPATH=/src /py -m dasteam.queue.archive send --dir /d --key k")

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
        meta_p.write_text(json.dumps({"size": len(data), "source": self.built_from, "outputs": outputs}))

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


if __name__ == "__main__":
    unittest.main()
