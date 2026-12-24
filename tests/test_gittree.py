# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Source identity of a checkout's directories as they are (`gittree.identity`)."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from dasteam.queue import gittree


def _git(ws: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(ws), "-c", "user.name=Queue Test", "-c", "user.email=queue@example.com",
         "-c", "commit.gpgsign=false", "-c", "maintenance.auto=false", "-c", "gc.auto=0", *args],
        stderr=subprocess.STDOUT).decode()


def _checkout(root: Path, files: dict[str, str]) -> Path:
    root.mkdir(parents=True)
    for rel, text in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    _git(root, "init", "--quiet")
    _git(root, "add", ".")
    _git(root, "commit", "--quiet", "-m", "source")
    return root


FILES = {"pkg/a.lean": "a", "pkg/lean-toolchain": "v4", "dep/b.lean": "b", "doc/x.md": "x", ".gitignore": ".lake\n"}


class TestIdentity(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(self._td.name)
        self.ws = _checkout(self.tmp / "ws", FILES)

    def tearDown(self) -> None:
        self._td.cleanup()

    def ident(self, ws: Path | None = None) -> str:
        got, why = gittree.identity(ws or self.ws)
        self.assertIsNone(why)
        assert got is not None
        return got

    def test_clean_tree_is_its_commits_tree(self) -> None:
        self.assertEqual(self.ident(), _git(self.ws, "rev-parse", "HEAD^{tree}").strip())

    def test_dirty_tree_equals_a_tree_with_the_same_content(self) -> None:
        # The submitter's tree is dirty (a tracked edit, an untracked file, a deletion); another
        # tree holds the same content committed: equal identities, so its outputs may ship.
        (self.ws / "pkg/a.lean").write_text("a2")
        (self.ws / "pkg/new.lean").write_text("new")
        (self.ws / "dep/b.lean").unlink()
        (self.ws / "dep/c.lean").write_text("c")
        other = _checkout(self.tmp / "other", {**{k: v for k, v in FILES.items() if k != "dep/b.lean"},
                                               "pkg/a.lean": "a2", "pkg/new.lean": "new", "dep/c.lean": "c"})
        self.assertEqual(self.ident(), self.ident(other))
        self.assertNotEqual(self.ident(), _git(self.ws, "rev-parse", "HEAD^{tree}").strip())

    def test_an_edit_outside_the_builds_directory_differs(self) -> None:
        # A build in pkg/ reads dep/ (a path dependency): the identity is the whole checkout's.
        other = _checkout(self.tmp / "other", {**FILES, "dep/b.lean": "b-changed"})
        self.assertNotEqual(self.ident(), self.ident(other))
        self.assertNotEqual(self.ident(self.ws / "pkg"), self.ident(other / "pkg"))
        self.assertTrue(gittree.same_sources(self.ident(), self.ident()))
        self.assertFalse(gittree.same_sources(self.ident(), self.ident(other)))

    def test_same_size_edit_with_same_mtime_is_seen(self) -> None:
        # The copied index keeps its mtime: an entry as new as the index is read again.
        p = self.ws / "pkg/a.lean"
        st = p.stat()
        index = self.ws / ".git/index"
        index_stat = index.stat()
        # Make the index entry exactly as new as the copied index; do not depend on both writes
        # happening in one filesystem timestamp tick.
        os.utime(index, ns=(index_stat.st_atime_ns, st.st_mtime_ns))
        before = self.ident()
        p.write_text("z")
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
        self.assertNotEqual(self.ident(), before)

    def test_ignored_outputs_are_not_sources(self) -> None:
        before = self.ident()
        (self.ws / "pkg/.lake/build").mkdir(parents=True)
        (self.ws / "pkg/.lake/build/a.olean").write_text("out")
        self.assertEqual(self.ident(), before)

    def test_the_checkouts_index_and_objects_are_untouched(self) -> None:
        # Force the automatic maintenance which `git commit` or `git add` can otherwise leave
        # running in the background to run now, before the identity computation.
        _git(self.ws, "config", "gc.auto", "1")
        (self.ws / "obj").mkdir()
        for i in range(300):
            (self.ws / f"obj/{i}").write_text(str(i))
        _git(self.ws, "add", "obj")
        _git(self.ws, "commit", "--quiet", "-m", "loose objects")
        (self.ws / "pkg/new.lean").write_text("new")
        index = self.ws / ".git/index"
        st, data = index.stat(), index.read_bytes()
        objects = sorted(p for p in (self.ws / ".git/objects").rglob("*") if p.is_file())
        gittree.git("-C", str(self.ws), "-c", "gc.autoDetach=false", "gc", "--auto")
        self.assertEqual(sorted(p for p in (self.ws / ".git/objects").rglob("*") if p.is_file()), objects,
                         "gittree.git allowed automatic gc")
        _git(self.ws, "-c", "gc.autoDetach=false", "gc", "--auto")
        self.assertEqual(sorted(p for p in (self.ws / ".git/objects").rglob("*") if p.is_file()), objects,
                         "the test Git command allowed automatic gc")
        self.ident()
        self.assertEqual(index.read_bytes(), data)
        self.assertEqual(index.stat().st_mtime_ns, st.st_mtime_ns)
        self.assertEqual(sorted(p for p in (self.ws / ".git/objects").rglob("*") if p.is_file()), objects,
                         "identity changed the checkout's objects")
        self.assertIn("?? pkg/new.lean", _git(self.ws, "status", "--short"))

    def test_a_workspace_below_the_checkout_root_has_the_checkouts_identity(self) -> None:
        self.assertEqual(self.ident(self.ws / "pkg"), self.ident())

    def test_no_identity_outside_a_checkout(self) -> None:
        plain = self.tmp / "plain"
        plain.mkdir()
        self.assertEqual(gittree.identity(plain), (None, "the workspace is not in a Git checkout"))

    def test_a_submodule_has_no_identity(self) -> None:
        sub = _checkout(self.tmp / "sub", {"f": "f"})
        _git(self.ws, "-c", "protocol.file.allow=always", "submodule", "--quiet", "add", str(sub), "pkg/sub")
        got, why = gittree.identity(self.ws)
        self.assertIsNone(got)
        self.assertIn("submodule", str(why))

    def test_unknown_identity_agrees_with_nothing(self) -> None:
        self.assertFalse(gittree.same_sources(None, None))
        self.assertFalse(gittree.same_sources("t", None))


if __name__ == "__main__":
    unittest.main()
