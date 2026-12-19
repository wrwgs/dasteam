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
         "-c", "commit.gpgsign=false", *args], stderr=subprocess.STDOUT).decode()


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

    def ident(self, ws: Path | None = None, dirs: tuple[str, ...] = ("pkg", "dep")) -> dict[str, str]:
        got, why = gittree.identity(ws or self.ws, dirs)
        self.assertIsNone(why)
        assert got is not None
        return got

    def test_clean_tree_is_its_commits_subtrees(self) -> None:
        got = self.ident()
        self.assertEqual(got["pkg"], _git(self.ws, "rev-parse", "HEAD:pkg").strip())
        self.assertEqual(got["dep"], _git(self.ws, "rev-parse", "HEAD:dep").strip())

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
        self.assertNotEqual(self.ident()["pkg"], _git(self.ws, "rev-parse", "HEAD:pkg").strip())

    def test_one_differing_source_file_differs(self) -> None:
        other = _checkout(self.tmp / "other", {**FILES, "dep/b.lean": "b-changed"})
        mine, theirs = self.ident(), self.ident(other)
        self.assertEqual(mine["pkg"], theirs["pkg"])
        self.assertNotEqual(mine["dep"], theirs["dep"])
        self.assertTrue(gittree.same_sources(mine, theirs, ["pkg"]))
        self.assertFalse(gittree.same_sources(mine, theirs, ["pkg", "dep"]))

    def test_same_size_edit_with_same_mtime_is_seen(self) -> None:
        # The copied index keeps its mtime: an entry as new as the index is read again.
        before = self.ident()
        p = self.ws / "pkg/a.lean"
        st = p.stat()
        p.write_text("z")
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
        self.assertNotEqual(self.ident()["pkg"], before["pkg"])

    def test_ignored_outputs_are_not_sources(self) -> None:
        before = self.ident()
        (self.ws / "pkg/.lake/build").mkdir(parents=True)
        (self.ws / "pkg/.lake/build/a.olean").write_text("out")
        self.assertEqual(self.ident(), before)

    def test_the_checkouts_index_and_objects_are_untouched(self) -> None:
        (self.ws / "pkg/new.lean").write_text("new")
        index = self.ws / ".git/index"
        st, data = index.stat(), index.read_bytes()
        objects = sorted(p for p in (self.ws / ".git/objects").rglob("*") if p.is_file())
        self.ident()
        self.assertEqual(index.read_bytes(), data)
        self.assertEqual(index.stat().st_mtime_ns, st.st_mtime_ns)
        self.assertEqual(sorted(p for p in (self.ws / ".git/objects").rglob("*") if p.is_file()), objects)
        self.assertIn("?? pkg/new.lean", _git(self.ws, "status", "--short"))

    def test_workspace_below_the_checkout_root_and_absent_directory(self) -> None:
        got, why = gittree.identity(self.ws / "pkg", [".", "missing"])
        self.assertIsNone(why)
        assert got is not None
        self.assertEqual(got["."], _git(self.ws, "rev-parse", "HEAD:pkg").strip())
        self.assertEqual(got["missing"], gittree.ABSENT)

    def test_no_identity_outside_a_checkout_or_outside_the_workspace(self) -> None:
        plain = self.tmp / "plain"
        plain.mkdir()
        self.assertEqual(gittree.identity(plain, ["."]), (None, "the workspace is not in a Git checkout"))
        got, why = gittree.identity(self.ws / "pkg", ["../dep"])
        self.assertIsNone(got)
        self.assertIn("outside the workspace", str(why))

    def test_a_submodule_has_no_identity(self) -> None:
        sub = _checkout(self.tmp / "sub", {"f": "f"})
        _git(self.ws, "-c", "protocol.file.allow=always", "submodule", "--quiet", "add", str(sub), "pkg/sub")
        got, why = gittree.identity(self.ws, ["pkg"])
        self.assertIsNone(got)
        self.assertIn("submodule", str(why))
        self.assertTrue(gittree.same_sources(*(gittree.identity(self.ws, ["dep"])[0],) * 2, ["dep"]))

    def test_unknown_identity_agrees_with_nothing(self) -> None:
        self.assertFalse(gittree.same_sources(None, None, []))
        self.assertFalse(gittree.same_sources({"pkg": "t"}, {}, ["pkg"]))


if __name__ == "__main__":
    unittest.main()
