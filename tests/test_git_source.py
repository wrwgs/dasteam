"""The git server (`queue/source.py`): submit by commit through a temporary index, the size limit
for untracked files, and refs per job and their sweep."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.queue import source
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE

ENV = {"GIT_AUTHOR_NAME": "T", "GIT_AUTHOR_EMAIL": "t@example.com",
       "GIT_COMMITTER_NAME": "T", "GIT_COMMITTER_EMAIL": "t@example.com"}


def _git(repo: Path, *args: str) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return subprocess.check_output(["git", "-C", str(repo), *args], env={**env, **ENV},
                                   stderr=subprocess.STDOUT).decode()


def _repo(path: Path, files: dict[str, str]) -> Path:
    path.mkdir(parents=True)
    _git(path, "init", "--quiet", "-b", "main")
    for rel, text in files.items():
        (path / rel).parent.mkdir(parents=True, exist_ok=True)
        (path / rel).write_text(text)
    _git(path, "add", "-A")
    _git(path, "commit", "--quiet", "-m", "c1")
    return path


def _ls_tree(repo: Path, rev: str) -> dict[str, tuple[str, str]]:
    """path -> (mode, content) of commit `rev` (the bare repository or a checkout)."""
    out: dict[str, tuple[str, str]] = {}
    for line in _git(repo, "ls-tree", "-r", rev).splitlines():
        meta, path = line.split("\t", 1)
        mode, _, oid = meta.split()
        out[path] = (mode, _git(repo, "cat-file", "-p", oid))
    return out


class _Case(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(os.path.realpath(self._td.name))
        self.git_root = self.tmp / "git"

    def tearDown(self) -> None:
        self._td.cleanup()


class TestSnapshot(_Case):
    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"a.txt": "a1", "b.txt": "b1", ".gitignore": "out/\n",
                                         "sub/tool.sh": "echo hi\n"})

    def test_the_commit_holds_the_workspace_as_it_is_and_the_repository_is_untouched(self) -> None:
        (self.ws / "a.txt").write_text("a2")  # a tracked change, not staged
        (self.ws / "b.txt").unlink()  # a deletion
        (self.ws / "c.txt").write_text("c1")  # untracked
        (self.ws / "out").mkdir()
        (self.ws / "out" / "x").write_text("built")  # ignored
        os.chmod(self.ws / "sub" / "tool.sh", 0o755)
        os.symlink("a.txt", self.ws / "link")
        _git(self.ws, "add", "c.txt")  # staged in the user's index: the index must stay as it is
        git_dir = self.ws / ".git"
        before = ((git_dir / "index").read_bytes(), _git(self.ws, "rev-parse", "HEAD"),
                  _git(self.ws, "symbolic-ref", "HEAD"), _git(self.ws, "status", "--porcelain"),
                  sorted(p.name for p in (git_dir / "objects").rglob("*") if p.is_file()))

        snap, why = source.snapshot(self.ws / "sub", self.git_root, max_untracked_bytes=2**20)

        self.assertIsNone(why)
        assert snap is not None
        self.assertEqual(snap.root, str(self.ws))
        bare = source.bare_path(self.git_root, snap.project)
        tree = _ls_tree(bare, snap.commit)
        self.assertEqual(tree["a.txt"], ("100644", "a2"))
        self.assertEqual(tree["c.txt"], ("100644", "c1"))
        self.assertEqual(tree["sub/tool.sh"], ("100755", "echo hi\n"))
        self.assertEqual(tree["link"], ("120000", "a.txt"))
        self.assertNotIn("b.txt", tree)
        self.assertNotIn("out/x", tree)
        self.assertEqual(_git(bare, "rev-parse", f"{snap.commit}^").strip(), _git(self.ws, "rev-parse", "HEAD").strip())
        self.assertEqual(_git(bare, "rev-parse", f"{snap.commit}^{{tree}}").strip(), snap.tree)
        self.assertEqual(_git(bare, "for-each-ref", "--format=%(refname)").split(), [snap.incoming])
        after = ((git_dir / "index").read_bytes(), _git(self.ws, "rev-parse", "HEAD"),
                 _git(self.ws, "symbolic-ref", "HEAD"), _git(self.ws, "status", "--porcelain"),
                 sorted(p.name for p in (git_dir / "objects").rglob("*") if p.is_file()))
        self.assertEqual(after, before)

    def test_a_same_size_edit_in_the_second_of_the_last_index_write_is_seen(self) -> None:
        # The index records a.txt unsmudged (written well after the file), then is dated back to the
        # file's mtime: its entry is "racily clean". The edit keeps size and mtime (ctime is not
        # trusted here), so only a content check sees it, which git makes for a racily clean
        # entry, judged by the index file's own mtime.
        _git(self.ws, "config", "core.trustctime", "false")
        past = time.time_ns() - 100 * 10**9
        os.utime(self.ws / "a.txt", ns=(past, past))
        _git(self.ws, "update-index", "--refresh")
        os.utime(self.ws / ".git" / "index", ns=(past, past))
        (self.ws / "a.txt").write_text("a2")
        os.utime(self.ws / "a.txt", ns=(past, past))
        snap, _ = source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20)
        assert snap is not None
        self.assertEqual(_ls_tree(source.bare_path(self.git_root, snap.project), snap.commit)["a.txt"], ("100644", "a2"))

    def test_clones_of_one_repository_share_one_bare_repository(self) -> None:
        clone = self.tmp / "clone"
        _git(self.tmp, "clone", "--quiet", str(self.ws), str(clone))
        _git(clone, "commit", "--quiet", "--allow-empty", "-m", "c2")
        a, _ = source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20)
        b, _ = source.snapshot(clone, self.git_root, max_untracked_bytes=2**20)
        assert a is not None and b is not None
        self.assertEqual(a.project, b.project)
        self.assertEqual([p.name for p in self.git_root.iterdir() if p.name.endswith(".git")], [f"{a.project}.git"])

    def test_an_untracked_file_over_the_limit_refuses_naming_it_and_pushes_nothing(self) -> None:
        (self.ws / "small.bin").write_bytes(b"x" * 1000)
        (self.ws / "big.bin").write_bytes(b"x" * 3 * 2**20)
        (self.ws / "out").mkdir()
        (self.ws / "out" / "huge.bin").write_bytes(b"x" * 4 * 2**20)  # ignored: not an input
        with self.assertRaises(source.SnapshotRefused) as cm:
            source.snapshot(self.ws, self.git_root, max_untracked_bytes=2 * 2**20)
        self.assertEqual(str(cm.exception),
                         f"untracked file {self.ws / 'big.bin'} is 3 MiB, over the 2 MiB limit for a job's commit "
                         "(submit_untracked_max_mib); add it to .gitignore or commit it")
        self.assertFalse(self.git_root.exists())

    def test_no_commit_and_why(self) -> None:
        plain = self.tmp / "plain"
        plain.mkdir()
        self.assertEqual(source.snapshot(plain, self.git_root, max_untracked_bytes=2**20),
                         (None, "the workspace is not in a Git checkout"))
        empty = self.tmp / "empty"
        empty.mkdir()
        _git(empty, "init", "--quiet")
        self.assertEqual(source.snapshot(empty, self.git_root, max_untracked_bytes=2**20), (None, "HEAD has no commit"))
        _repo(self.ws / "nested", {"n.txt": "n"})  # an embedded repository: a gitlink
        self.assertEqual(source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20),
                         (None, "the tree holds a submodule (gitlink)"))

    def test_unmerged_entries_give_no_commit(self) -> None:
        _git(self.ws, "checkout", "--quiet", "-b", "other")
        (self.ws / "a.txt").write_text("other")
        _git(self.ws, "commit", "--quiet", "-am", "other")
        _git(self.ws, "checkout", "--quiet", "main")
        (self.ws / "a.txt").write_text("main")
        _git(self.ws, "commit", "--quiet", "-am", "main")
        with self.assertRaises(subprocess.CalledProcessError):
            _git(self.ws, "merge", "--quiet", "other")
        self.assertEqual(source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20),
                         (None, "the index has unmerged entries"))


class TestRefs(_Case):
    def test_promote_then_sweep_keeps_active_jobs_and_fresh_incoming_refs(self) -> None:
        ws = _repo(self.tmp / "ws", {"a.txt": "a"})
        snaps = []
        for _ in range(3):
            (ws / "a.txt").write_text(f"a{len(snaps)}")
            snap, _ = source.snapshot(ws, self.git_root, max_untracked_bytes=2**20)
            assert snap is not None
            snaps.append(snap)
        source.promote(self.git_root, snaps[0], "j-active")
        source.promote(self.git_root, snaps[1], "j-ended")
        bare = source.bare_path(self.git_root, snaps[0].project)
        _git(bare, "update-ref", f"{source.INCOMING}1000-dead", snaps[2].commit)  # a submitter died long ago
        refs = set(_git(bare, "for-each-ref", "--format=%(refname)").split())
        self.assertEqual(refs, {"refs/queue/j-active", "refs/queue/j-ended", snaps[2].incoming, f"{source.INCOMING}1000-dead"})
        self.assertEqual(_git(bare, "rev-parse", "refs/queue/j-active").strip(), snaps[0].commit)

        deleted = source.sweep(self.git_root, lambda job: job == "j-active", time.time())

        self.assertEqual(deleted, {bare.name: 2})
        self.assertEqual(set(_git(bare, "for-each-ref", "--format=%(refname)").split()),
                         {"refs/queue/j-active", snaps[2].incoming})


class TestSubmitCli(_Case):
    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"a.txt": "a1"})
        self.home = self.tmp / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            f"[queues.default]\ngit_root = \"{self.git_root}\"\nsubmit_untracked_max_mib = 1\n")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        super().tearDown()

    def submit(self) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            rc = queue_cli(["--home", str(self.home), "submit", "--who", "Hector", "--no-notify", "--cwd", str(self.ws),
                            "--no-writes", "--after", "none", "--", "true"])
        return rc, err.getvalue()

    def test_the_job_names_its_commit_under_its_own_ref(self) -> None:
        (self.ws / "a.txt").write_text("a2")
        rc, err = self.submit()
        self.assertEqual((rc, err), (0, ""))
        [job] = self.store.list_jobs(queue_name="default", active_only=True, limit=10)
        src = job["manifest"]["source"]
        bare = source.bare_path(self.git_root, src["project"])
        self.assertEqual(_git(bare, "for-each-ref", "--format=%(refname) %(objectname)").split(),
                         [f"refs/queue/{job['id']}", src["commit"]])
        self.assertEqual(_ls_tree(bare, src["commit"])["a.txt"], ("100644", "a2"))
        self.assertEqual(src["root"], str(self.ws))

    def test_a_large_untracked_file_refuses_the_submit(self) -> None:
        (self.ws / "data.bin").write_bytes(b"x" * 2 * 2**20)
        rc, err = self.submit()
        self.assertEqual(rc, EX_USAGE)
        self.assertIn(f"untracked file {self.ws / 'data.bin'} is 2 MiB, over the 1 MiB limit", err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])

    def test_without_a_commit_the_job_is_queued_with_the_reason(self) -> None:
        _repo(self.ws / "nested", {"n.txt": "n"})
        rc, err = self.submit()
        self.assertEqual(rc, 0)
        self.assertIn("no commit for this job (the tree holds a submodule (gitlink)): it runs from your tree as before", err)
        [job] = self.store.list_jobs(queue_name="default", active_only=True, limit=10)
        self.assertNotIn("source", job["manifest"])


if __name__ == "__main__":
    unittest.main()
