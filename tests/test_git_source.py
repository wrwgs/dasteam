# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The git server (`queue/source.py`): submit by commit through a temporary index, the size limit
for untracked files, and refs per job and their sweep."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import unittest
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import DasteamConfig, MachineConfig, default_local_name, load_config
from dasteam.queue import gittree, results, source
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE, UnknownMethod

ENV = {"GIT_AUTHOR_NAME": "T", "GIT_AUTHOR_EMAIL": "t@example.com",
       "GIT_COMMITTER_NAME": "T", "GIT_COMMITTER_EMAIL": "t@example.com"}


def _git(repo: Path, *args: str) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return subprocess.check_output(
        ["git", "-C", str(repo), "-c", "commit.gpgsign=false",
         "-c", "maintenance.auto=false", "-c", "gc.auto=0", *args],
        env={**env, **ENV}, stderr=subprocess.STDOUT).decode()


def _repo(path: Path, files: dict[str, str]) -> Path:
    path.mkdir(parents=True)
    _git(path, "init", "--quiet", "-b", "main")
    for rel, text in files.items():
        (path / rel).parent.mkdir(parents=True, exist_ok=True)
        (path / rel).write_text(text)
    _git(path, "add", "-A")
    _git(path, "commit", "--quiet", "-m", "c1")
    return path


@contextlib.contextmanager
def _transfer_counts() -> Iterator[list[tuple[str, int]]]:
    """Object counts printed by real push/fetch subprocesses, made visible with --progress."""
    events: list[tuple[str, int]] = []
    real_run = subprocess.run

    def run(cmd, *args, **kwargs):
        operation = "push" if "push" in cmd else "fetch" if "fetch" in cmd else None
        if operation:
            cmd = [part for part in cmd if part != "--quiet"]
            cmd.insert(cmd.index(operation) + 1, "--progress")
            if operation == "fetch":
                cmd[cmd.index("fetch"):cmd.index("fetch")] = ["-c", "fetch.unpackLimit=1"]
            kwargs["env"] = {**(kwargs.get("env") or os.environ), "GIT_PROGRESS_DELAY": "0"}
        result = real_run(cmd, *args, **kwargs)
        if operation:
            stderr = result.stderr or b""
            stderr = os.fsdecode(stderr) if isinstance(stderr, bytes) else stderr
            counts = re.findall(r"(?:Writing|Receiving|Unpacking) objects: 100% \((\d+)/\d+\)", stderr)
            if counts:
                events.append((operation, int(counts[-1])))
        return result

    with mock.patch.object(subprocess, "run", run):
        yield events


def _ls_tree(repo: Path, rev: str) -> dict[str, tuple[str, str]]:
    """path -> (mode, content) of commit `rev` (the bare repository or a checkout)."""
    out: dict[str, tuple[str, str]] = {}
    for line in _git(repo, "ls-tree", "-r", rev).splitlines():
        meta, path = line.split("\t", 1)
        mode, _, oid = meta.split()
        out[path] = (mode, _git(repo, "cat-file", "-p", oid))
    return out


def _ensure_config_calls(bare: Path) -> list[tuple[str, ...]]:
    calls: list[tuple[str, ...]] = []
    real_git = source.git

    def recording_git(*args: str, **kwargs) -> bytes:
        if "config" in args:
            calls.append(args)
        return real_git(*args, **kwargs)

    with mock.patch.object(source, "git", recording_git):
        source.ensure_bare(bare)
    return calls


def coordinator(git_root: Path) -> Any:
    """The coordinator's side of a submit (`LocalStore.queue_project`): it creates the repository."""
    def ensure(project: str) -> None:
        source.ensure_bare(source.bare_path(git_root, project))
    return ensure


def worker_config(cfg: DasteamConfig, remote: str | Path = "ssh://coordinator/git") -> DasteamConfig:
    """`cfg` on a worker's machine, whose `[machine] remote` names the git server `remote` (a
    worker needs one, and a directory for its checkouts)."""
    return dataclasses.replace(cfg, machine=MachineConfig(remote=str(remote)))


def commit_workspace(ws: Path, git_root: Path, manifest: dict[str, Any],
                     machine: str | None = None) -> source.Snapshot:
    """Record in `manifest`, as submit does, the commit of the workspace `ws` on the git server
    `git_root` (a worker runs a shard only in a checkout of one) and the machine it was submitted
    on (`machine`, by default this one's default name: its results are applied there); `ws` is
    made a Git checkout of its files first when it is none. Promote it with `source.promote` once
    the job exists."""
    if not (ws / ".git").exists():
        _git(ws, "init", "--quiet", "-b", "main")
        _git(ws, "add", "-A")
        _git(ws, "commit", "--quiet", "--allow-empty", "-m", "c1")
    snap, why = source.snapshot(ws, git_root, ensure_project=coordinator(git_root),
                                max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
    assert snap is not None, why
    manifest["source"] = {**snap.manifest_source(), "machine": machine or default_local_name()}
    results.classify_writes(manifest, snap.root)
    return snap


def submit_commit(store: LocalStore, git_root: Path, manifest: dict[str, Any], **job: Any) -> None:
    """Submit the job `job` of `manifest` with the commit of its workspace on the git server
    `git_root` (`commit_workspace`), and promote that commit to the job, as submit does."""
    snap = commit_workspace(Path(manifest["workspace"]), git_root, manifest)
    store.submit_job(manifest=manifest, **job)
    source.promote(git_root, snap, str(job["job_id"]))


FAKE_SSH = """#!{python}
import os, shlex, sys
args = sys.argv[1:]
if "-G" in args:  # git asks whether this is OpenSSH
    sys.exit(0)
while args and args[0].startswith("-"):
    args = args[2:] if args[0] in ("-o", "-p", "-l", "-i") else args[1:]
host, command = args[0], " ".join(args[1:])
with open({log!r}, "a") as f:
    f.write(host + " " + command + "\\n")
service, path = shlex.split(command)
if host != "coordinator" or not path.startswith({served!r} + "/"):
    sys.exit("fake ssh: no such repository: " + host + ":" + path)
os.execvp("git", ["git", service.removeprefix("git-"), {root!r} + path[len({served!r}):]])
"""


@contextlib.contextmanager
def over_ssh(tmp: Path, git_root: Path) -> Iterator[tuple[str, Path]]:
    """The git server `git_root` served over ssh as `ssh://coordinator/<path>`, where `<path>` is
    no directory on this machine: an `ssh` first on `PATH` (git runs it by name) maps the path to
    `git_root` and runs the git service there. Yields the URL and the log of the ssh commands."""
    served = f"/nonexistent-{os.urandom(6).hex()}/git"
    assert not os.path.exists(served)
    bin_dir, log = tmp / "ssh-bin", tmp / "ssh.log"
    bin_dir.mkdir()
    (bin_dir / "ssh").write_text(FAKE_SSH.format(python=sys.executable, log=str(log), served=served,
                                                 root=str(git_root)))
    (bin_dir / "ssh").chmod(0o755)
    log.write_text("")
    with mock.patch.dict(os.environ, {"PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"}):
        yield f"ssh://coordinator{served}", log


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

        snap, why = source.snapshot(self.ws / "sub", self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)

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

    def snap(self, **kw: Any) -> source.Snapshot:
        got, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                   max_untracked_bytes=2**20, max_untracked_total_bytes=2**30, **kw)
        assert got is not None, why
        return got

    def test_a_snapshot_walks_the_checkouts_directories_once(self) -> None:
        # As `git status`: one listing of the untracked files, the tracked ones by their stat data.
        (self.ws / "a.txt").write_text("a2")
        (self.ws / "c.txt").write_text("c1")
        run = gittree._run
        walks: list[tuple[str, ...]] = []

        def counting(args, **kw):
            if any(a in args for a in ("--others", "--all", "-A", "status")):
                walks.append(tuple(args))
            return run(args, **kw)
        with mock.patch.object(gittree, "_run", counting):
            snap = self.snap()
        self.assertEqual(len(walks), 1, walks)
        tree = _ls_tree(source.bare_path(self.git_root, snap.project), snap.commit)
        self.assertEqual((tree["a.txt"], tree["c.txt"]), (("100644", "a2"), ("100644", "c1")))

    def test_a_clean_snapshot_reads_no_file_and_is_head(self) -> None:
        # A tracked file no one may read, its stat data unchanged: a snapshot that read it would fail.
        # The files are older than the index first (none "racily clean", which git reads again).
        past = time.time() - 10
        for f in ("a.txt", "b.txt", ".gitignore", "sub/tool.sh"):
            os.utime(self.ws / f, (past, past))
        _git(self.ws, "update-index", "--refresh")
        unreadable = self.ws / "b.txt"
        os.chmod(unreadable, 0)
        try:
            self.assertFalse(os.access(unreadable, os.R_OK))  # not root: the mechanism holds
            snap = self.snap()
        finally:
            os.chmod(unreadable, 0o644)
        head = _git(self.ws, "rev-parse", "HEAD").strip()
        self.assertEqual((snap.commit, snap.clean, snap.tree), (head, True, _git(self.ws, "rev-parse", "HEAD^{tree}").strip()))

    def test_a_clean_snapshot_the_server_has_is_not_pushed_and_its_job_names_head(self) -> None:
        with over_ssh(self.tmp, self.git_root) as (url, log):
            first = source.snapshot(self.ws, url, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                    max_untracked_total_bytes=2**30, has_commit=lambda p, c: False)[0]
            assert first is not None
            self.assertIsNotNone(first.incoming)  # the server lacked it: pushed
            pushed = log.read_text()
            bare = source.bare_path(self.git_root, first.project)
            has = lambda p, c: subprocess.run(["git", "--git-dir", str(bare), "cat-file", "-e", c],  # noqa: E731
                                              capture_output=True).returncode == 0
            second = source.snapshot(self.ws, url, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                     max_untracked_total_bytes=2**30, has_commit=has)[0]
            assert second is not None
            self.assertEqual(log.read_text(), pushed)  # no git command reached the server
        head = _git(self.ws, "rev-parse", "HEAD").strip()
        self.assertEqual((second.commit, second.incoming, second.clean), (head, None, True))
        source.promote(self.git_root, second, "j1")
        self.assertEqual(_git(bare, "rev-parse", "refs/queue/j1").strip(), head)
        self.assertEqual(_git(bare, "rev-parse", f"refs/queue/base/{head}").strip(), head)
        # The sweep keeps the job's commit (a root commit here: it has no parent) and goes on.
        source.sweep(self.git_root, lambda j: j == "j1", time.time())
        self.assertIn("refs/queue/j1", _git(bare, "for-each-ref", "--format=%(refname)"))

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
        snap, _ = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None
        self.assertEqual(_ls_tree(source.bare_path(self.git_root, snap.project), snap.commit)["a.txt"], ("100644", "a2"))

    def test_a_second_same_base_submit_sends_only_its_new_objects(self) -> None:
        with _transfer_counts() as transfers:
            (self.ws / "a.txt").write_text("a2")
            first, why1 = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                         max_untracked_total_bytes=2**30)
            (self.ws / "a.txt").write_text("a3")
            second, why2 = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                          max_untracked_total_bytes=2**30)
        assert first is not None, why1
        assert second is not None, why2
        pushes = [count for operation, count in transfers if operation == "push"]
        self.assertEqual(len(pushes), 2, transfers)
        self.assertGreater(pushes[0], 4)  # the repository's initial history
        self.assertLessEqual(pushes[1], 4, transfers)  # one blob, its tree, and the commit

    def test_clones_of_one_repository_share_one_bare_repository(self) -> None:
        clone = self.tmp / "clone"
        _git(self.tmp, "clone", "--quiet", str(self.ws), str(clone))
        _git(clone, "commit", "--quiet", "--allow-empty", "-m", "c2")
        a, _ = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        b, _ = source.snapshot(clone, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert a is not None and b is not None
        self.assertEqual(a.project, b.project)
        self.assertEqual([p.name for p in self.git_root.iterdir() if p.name.endswith(".git")], [f"{a.project}.git"])

    def test_an_untracked_file_over_the_limit_refuses_naming_it_and_pushes_nothing(self) -> None:
        (self.ws / "small.bin").write_bytes(b"x" * 1000)
        (self.ws / "big.bin").write_bytes(b"x" * 3 * 2**20)
        (self.ws / "out").mkdir()
        (self.ws / "out" / "huge.bin").write_bytes(b"x" * 4 * 2**20)  # ignored: not an input
        with self.assertRaises(source.SnapshotRefused) as cm:
            source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2 * 2**20,
                            max_untracked_total_bytes=2**30)
        self.assertEqual(str(cm.exception),
                         f"untracked file {self.ws / 'big.bin'} is 3 MiB, over the 2 MiB limit for a job's commit "
                         "(submit_untracked_max_mib); add it to .gitignore or commit it")
        self.assertFalse(self.git_root.exists())

    def test_untracked_files_over_the_total_refuse_naming_total_limit_and_setting(self) -> None:
        # Each file is under the per-file limit (1 MiB), together over the total (3 MiB).
        for i in range(4):
            (self.ws / f"part{i}.bin").write_bytes(b"x" * (900 * 1024))
        (self.ws / "out").mkdir()
        (self.ws / "out" / "huge.bin").write_bytes(b"x" * 4 * 2**20)  # ignored: not counted
        with self.assertRaises(source.SnapshotRefused) as cm:
            source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=3 * 2**20)
        self.assertEqual(str(cm.exception),
                         f"untracked files in {self.ws} total 3.5 MiB, over the 3 MiB limit for a job's commit "
                         "(submit_untracked_total_mib); add them to .gitignore or commit them")
        self.assertFalse(self.git_root.exists())

    def test_untracked_files_just_under_the_total_ship(self) -> None:
        for i in range(3):
            (self.ws / f"part{i}.bin").write_bytes(b"x" * (900 * 1024))  # 2.64 MiB of 3
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                    max_untracked_total_bytes=3 * 2**20)
        self.assertIsNone(why)
        assert snap is not None
        self.assertEqual(len(_ls_tree(source.bare_path(self.git_root, snap.project), snap.commit)["part2.bin"][1]), 900 * 1024)

    def test_one_big_file_is_refused_per_file_first_even_when_the_total_is_over_too(self) -> None:
        (self.ws / "big.bin").write_bytes(b"x" * 4 * 2**20)
        (self.ws / "other.bin").write_bytes(b"x" * 900 * 1024)
        with self.assertRaises(source.SnapshotRefused) as cm:
            source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=3 * 2**20)
        self.assertIn(f"untracked file {self.ws / 'big.bin'} is 4 MiB, over the 1 MiB limit", str(cm.exception))
        self.assertIn("submit_untracked_max_mib", str(cm.exception))

    def test_a_worktree_snapshots_as_it_is_and_leaves_its_index_alone(self) -> None:
        wt = self.tmp / "wt"
        _git(self.ws, "worktree", "add", "--quiet", "-b", "wt-branch", str(wt))
        self.assertTrue((wt / ".git").is_file())  # a worktree: .git is a file naming its git dir
        (wt / "a.txt").write_text("a2")
        (wt / "new.txt").write_text("n1")
        (wt / "b.txt").unlink()
        _git(wt, "add", "new.txt")
        git_dir = Path(_git(wt, "rev-parse", "--path-format=absolute", "--git-dir").strip())
        self.assertNotEqual(git_dir, wt / ".git")
        before = ((git_dir / "index").read_bytes(), _git(wt, "rev-parse", "HEAD"), _git(wt, "status", "--porcelain"),
                  (self.ws / ".git" / "index").read_bytes())

        snap, why = source.snapshot(wt, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)

        self.assertIsNone(why)
        assert snap is not None
        self.assertEqual(snap.root, str(wt))
        tree = _ls_tree(source.bare_path(self.git_root, snap.project), snap.commit)
        self.assertEqual({k: v[1] for k, v in tree.items()},
                         {".gitignore": "out/\n", "a.txt": "a2", "new.txt": "n1", "sub/tool.sh": "echo hi\n"})
        after = ((git_dir / "index").read_bytes(), _git(wt, "rev-parse", "HEAD"), _git(wt, "status", "--porcelain"),
                 (self.ws / ".git" / "index").read_bytes())
        self.assertEqual(after, before)

    def test_no_commit_and_why(self) -> None:
        plain = self.tmp / "plain"
        plain.mkdir()
        self.assertEqual(source.snapshot(plain, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30),
                         (None, "the workspace is not in a Git checkout"))
        empty = self.tmp / "empty"
        empty.mkdir()
        _git(empty, "init", "--quiet")
        self.assertEqual(source.snapshot(empty, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30), (None, "HEAD has no commit"))
        _repo(self.ws / "nested", {"n.txt": "n"})  # an embedded repository: a gitlink
        self.assertEqual(source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30),
                         (None, "the tree holds a populated submodule (gitlink)"))

    def test_a_submodule_never_initialized_stays_in_the_commit_and_its_checkout_matches(self) -> None:
        # A gitlink whose directory is empty: a checkout of the commit has the same empty directory.
        sub = _repo(self.tmp / "sub", {"s.txt": "s"})
        link = _git(sub, "rev-parse", "HEAD").strip()
        (self.ws / "vendor").mkdir()
        _git(self.ws, "update-index", "--add", "--cacheinfo", f"160000,{link},vendor")
        _git(self.ws, "commit", "--quiet", "-m", "a submodule")
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                    max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        self.assertIsNotNone(snap, why)
        assert snap is not None
        self.assertEqual(_git(source.bare_path(self.git_root, snap.project), "ls-tree", snap.commit, "vendor").split()[:3],
                         ["160000", "commit", link])
        out = self.tmp / "checkout"
        _git(self.tmp, "clone", "--quiet", "--no-checkout", str(source.bare_path(self.git_root, snap.project)), str(out))
        _git(out, "checkout", "--quiet", "--detach", snap.commit)
        self.assertEqual((sorted(os.listdir(out / "vendor")), gittree.identity(out)[0]),
                         ([], snap.tree))
        # Populated, its files are not in the tree: no commit.
        (self.ws / "vendor" / "s.txt").write_text("s")
        self.assertEqual(source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                         max_untracked_bytes=2**20, max_untracked_total_bytes=2**30),
                         (None, "the tree holds a populated submodule (gitlink)"))

    def test_unmerged_entries_give_no_commit(self) -> None:
        _git(self.ws, "checkout", "--quiet", "-b", "other")
        (self.ws / "a.txt").write_text("other")
        _git(self.ws, "commit", "--quiet", "-am", "other")
        _git(self.ws, "checkout", "--quiet", "main")
        (self.ws / "a.txt").write_text("main")
        _git(self.ws, "commit", "--quiet", "-am", "main")
        with self.assertRaises(subprocess.CalledProcessError):
            _git(self.ws, "merge", "--quiet", "other")
        self.assertEqual(source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30),
                         (None, "the index has unmerged entries"))


class TestConfig(_Case):
    def load(self, text: str):
        home = self.tmp / "home"
        home.mkdir(exist_ok=True)
        (home / "config.toml").write_text(f"[queues.default]\n{text}")
        return load_config(home=home, allow_unsafe_fs=True).queues["default"]

    def test_the_total_limit_defaults_to_500_and_is_configurable_and_positive(self) -> None:
        self.assertEqual(self.load("").submit_untracked_total_mib, 500.0)
        self.assertEqual(self.load("submit_untracked_total_mib = 3\n").submit_untracked_total_mib, 3.0)
        for bad in ("0", "-1"):
            with self.assertRaisesRegex(ValueError, "queues.default.submit_untracked_total_mib must be positive"):
                self.load(f"submit_untracked_total_mib = {bad}\n")


class TestRefs(_Case):
    def test_ensure_bare_writes_no_config_when_already_current(self) -> None:
        bare = source.ensure_bare(self.git_root / "current.git")
        config = bare / "config"
        before = config.read_bytes()
        got_any = subprocess.run(["git", "--git-dir", str(bare), "config", "--get",
                                  "uploadpack.allowAnySHA1InWant"], capture_output=True, check=False)
        self.assertEqual(got_any.returncode, 1)

        for _ in range(2):  # a repeat reads the two settings and writes none
            calls = _ensure_config_calls(bare)
            self.assertEqual([c for c in calls if "--get" not in c], [], calls)
        self.assertEqual(config.read_bytes(), before)

    def test_ensure_bare_migrates_legacy_config_once(self) -> None:
        bare = source.ensure_bare(self.git_root / "legacy.git")
        _git(bare, "config", "uploadpack.allowAnySHA1InWant", "false")
        _git(bare, "config", "gc.pruneExpire", "never")
        _git(bare, "config", "--unset-all", "uploadpack.allowReachableSHA1InWant")

        calls = _ensure_config_calls(bare)
        writes = [call for call in calls if "--get" not in call]
        self.assertEqual(len(writes), 2, calls)
        self.assertEqual(_git(bare, "config", "--get", "uploadpack.allowAnySHA1InWant").strip(), "false")
        self.assertEqual(_git(bare, "config", "--get", "uploadpack.allowReachableSHA1InWant").strip(), "true")
        got_expiry = subprocess.run(["git", "--git-dir", str(bare), "config", "--get", "gc.pruneExpire"],
                                    capture_output=True, check=False)
        self.assertEqual(got_expiry.returncode, 1, (got_expiry.stdout, got_expiry.stderr))
        before = (bare / "config").read_bytes()
        for _ in range(2):
            calls = _ensure_config_calls(bare)
            self.assertEqual([c for c in calls if "--get" not in c], [], calls)
        self.assertEqual((bare / "config").read_bytes(), before)

    def test_promote_then_sweep_keeps_active_jobs_and_fresh_incoming_refs(self) -> None:
        ws = _repo(self.tmp / "ws", {"a.txt": "a"})
        snaps = []
        for _ in range(3):
            (ws / "a.txt").write_text(f"a{len(snaps)}")
            snap, _ = source.snapshot(ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
            assert snap is not None
            snaps.append(snap)
        source.promote(self.git_root, snaps[0], "j-active")
        source.promote(self.git_root, snaps[1], "j-ended")
        bare = source.bare_path(self.git_root, snaps[0].project)
        _git(bare, "update-ref", f"{source.INCOMING}1000-dead", snaps[2].commit)  # a submitter died long ago
        refs = set(_git(bare, "for-each-ref", "--format=%(refname)").split())
        self.assertEqual(refs, {"refs/queue/j-active", "refs/queue/j-ended",
                                f"refs/queue/base/{_git(ws, 'rev-parse', 'HEAD').strip()}",
                                snaps[2].incoming, f"{source.INCOMING}1000-dead"})
        self.assertEqual(_git(bare, "rev-parse", "refs/queue/j-active").strip(), snaps[0].commit)

        deleted = source.sweep(self.git_root, lambda job: job == "j-active", time.time())

        self.assertEqual(deleted, {bare.name: 2})
        self.assertEqual(set(_git(bare, "for-each-ref", "--format=%(refname)").split()),
                         {"refs/queue/j-active", f"refs/queue/base/{_git(ws, 'rev-parse', 'HEAD').strip()}", snaps[2].incoming})

    def test_history_survives_all_job_ref_sweeps_and_default_expiry(self) -> None:
        ws = _repo(self.tmp / "ws", {"a.txt": "a1"})
        parent = _git(ws, "rev-parse", "HEAD").strip()
        (ws / "a.txt").write_text("first snapshot")
        with _transfer_counts() as transfers:
            first, why1 = source.snapshot(ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                         max_untracked_total_bytes=2**30)
        assert first is not None, why1
        source.promote(self.git_root, first, "j-first")
        bare = source.bare_path(self.git_root, first.project)
        first_count = [n for op, n in transfers if op == "push"][0]
        self.assertGreater(first_count, 4)

        self.assertEqual(source.sweep(self.git_root, lambda job: False, time.time()), {bare.name: 1})
        _git(bare, "gc", "--quiet", "--prune=now")
        parent_survived = subprocess.run(["git", "--git-dir", str(bare), "cat-file", "-e", f"{parent}^{{commit}}"],
                                         capture_output=True, check=False).returncode == 0
        refs_after_gc = _git(bare, "for-each-ref", "--format=%(refname)").split()
        with self.assertRaises(subprocess.CalledProcessError):
            _git(bare, "cat-file", "-e", first.commit)

        (ws / "a.txt").write_text("second snapshot")
        with _transfer_counts() as transfers:
            second, why2 = source.snapshot(ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                          max_untracked_total_bytes=2**30)
        assert second is not None, why2
        pushes = [n for op, n in transfers if op == "push"]
        self.assertEqual(pushes, [3])  # one changed blob, its tree, and the snapshot commit
        self.assertTrue(parent_survived)
        self.assertEqual(refs_after_gc, [f"refs/queue/base/{parent}"])
        self.assertNotEqual(_git(ws, "rev-parse", "HEAD").strip(), first.commit)  # the pinned base is genuine history

    def test_base_ref_ttl_refresh_and_active_job_protection(self) -> None:
        ws = _repo(self.tmp / "ws", {"a.txt": "real0"})
        now = time.time()
        parents: list[str] = []
        snaps: list[source.Snapshot] = []
        for i in range(3):
            if i:
                _git(ws, "commit", "--quiet", "-am", f"real{i}")
            parents.append(_git(ws, "rev-parse", "HEAD").strip())
            (ws / "a.txt").write_text(f"snapshot{i}")
            snap, why = source.snapshot(ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                       max_untracked_total_bytes=2**30)
            assert snap is not None, why
            source.promote(self.git_root, snap, f"j{i}")
            snaps.append(snap)
        bare = source.bare_path(self.git_root, snaps[0].project)
        records = bare.with_name(f"{bare.name}.base-last-used")
        self.assertEqual({p.name for p in records.iterdir()}, set(parents))

        # Promoting another job on the same real parent renews its durable use record.
        with mock.patch.object(source.time, "time", return_value=now + 1000):
            source.promote(self.git_root, snaps[2], "j2-again")
        self.assertEqual(float((records / parents[2]).read_text()), now + 1000)
        (records / parents[0]).write_text(str(now - 14 * 86400 - 10))
        (records / parents[1]).write_text(str(now - 14 * 86400 - 10))
        (records / parents[2]).write_text(str(now - 13 * 86400))

        deleted = source.sweep(self.git_root, lambda job: job == "j0", now)
        self.assertEqual(deleted, {bare.name: 4})  # three ended jobs and the other stale base
        refs = set(_git(bare, "for-each-ref", "--format=%(refname)").split())
        self.assertEqual(refs, {"refs/queue/j0", f"refs/queue/base/{parents[0]}",
                                f"refs/queue/base/{parents[2]}"})
        self.assertFalse((records / parents[1]).exists())

        # Once the active job ends, even its stale base expires; a recently used base remains.
        deleted = source.sweep(self.git_root, lambda job: False, now)
        self.assertEqual(deleted, {bare.name: 2})
        self.assertEqual(_git(bare, "for-each-ref", "--format=%(refname)").split(),
                         [f"refs/queue/base/{parents[2]}"])

    def test_protocol_v2_fetches_held_objects_with_default_gc(self) -> None:
        ws = _repo(self.tmp / "ws", {"a.txt": "a1"})
        (ws / "a.txt").write_text("active snapshot")
        active, why = source.snapshot(ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                     max_untracked_total_bytes=2**30)
        assert active is not None, why
        source.promote(self.git_root, active, "j-active")
        bare = source.bare_path(self.git_root, active.project)
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env["GIT_TRACE_PACKET"] = "1"

        def fetch_version_2(mirror: Path, commit: str) -> subprocess.CompletedProcess:
            return subprocess.run(
                ["git", "-C", str(mirror), "-c", "protocol.version=2",
                 "-c", "maintenance.auto=false", "-c", "gc.auto=0",
                 "fetch", "--quiet", str(bare), commit],
                env=env, capture_output=True, check=False)

        # Protocol v2 fetches held objects without unrestricted wants from older protocols.
        _git(bare, "config", "uploadpack.allowAnySHA1InWant", "false")

        mirror = self.tmp / "active.git"
        _git(self.tmp, "init", "--quiet", "--bare", str(mirror))
        fetched = fetch_version_2(mirror, active.commit)
        self.assertEqual(fetched.returncode, 0, fetched.stderr)
        self.assertIn(b"fetch< version 2", fetched.stderr)
        self.assertEqual(_git(mirror, "rev-parse", "FETCH_HEAD").strip(), active.commit)

        (ws / "a.txt").write_text("unreachable snapshot")
        unreachable, why = source.snapshot(ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                          max_untracked_total_bytes=2**30)
        assert unreachable is not None, why
        _git(bare, "update-ref", "-d", unreachable.incoming)
        self.assertNotIn(unreachable.commit, _git(bare, "rev-list", "--all").split())
        held = self.tmp / "held.git"
        _git(self.tmp, "init", "--quiet", "--bare", str(held))
        fetched = fetch_version_2(held, unreachable.commit)
        self.assertEqual(fetched.returncode, 0, fetched.stderr)
        self.assertIn(b"fetch< version 2", fetched.stderr)
        self.assertEqual(_git(held, "rev-parse", "FETCH_HEAD").strip(), unreachable.commit)


class TestSubmitCli(_Case):
    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"a.txt": "a1"})
        self.home = self.tmp / "home"
        self.home.mkdir()
        self.configure(str(self.git_root))  # the coordinator's machine: the fast path
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        super().tearDown()

    def configure(self, remote: str | None) -> None:
        """The config of the store's home: the coordinator's `git_root`, and this machine's
        `[machine] remote` (None: none)."""
        (self.home / "config.toml").write_text(
            (f"[machine]\nremote = \"{remote}\"\n" if remote is not None else "")
            + f"[queues.default]\ngit_root = \"{self.git_root}\"\nsubmit_untracked_max_mib = 1\nsubmit_untracked_total_mib = 3\n")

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
                         [f"refs/queue/{job['id']}", src["commit"],
                          f"refs/queue/base/{_git(self.ws, 'rev-parse', 'HEAD').strip()}",
                          _git(self.ws, "rev-parse", "HEAD").strip()])
        self.assertEqual(_ls_tree(bare, src["commit"])["a.txt"], ("100644", "a2"))
        self.assertEqual(src["root"], str(self.ws))

    def test_the_submitter_only_pushes_the_coordinator_creates_and_promotes(self) -> None:
        # The store (the coordinator's side) is asked to create the repository and to name the
        # commit; the submitter writes nothing into the git server but its push.
        calls: list[tuple[str, dict[str, Any]]] = []
        real_project, real_promote = LocalStore.queue_project, LocalStore.queue_promote

        def project(store: LocalStore, **kw: Any) -> Any:
            calls.append(("queue_project", kw))
            return real_project(store, **kw)

        def promote(store: LocalStore, **kw: Any) -> Any:
            calls.append(("queue_promote", kw))
            return real_promote(store, **kw)

        with mock.patch.object(LocalStore, "queue_project", project), \
                mock.patch.object(LocalStore, "queue_promote", promote):
            rc, err = self.submit()
        self.assertEqual((rc, err), (0, ""))
        [job] = self.store.list_jobs(queue_name="default", active_only=True, limit=10)
        src = job["manifest"]["source"]
        self.assertEqual([c[0] for c in calls], ["queue_project", "queue_promote"])
        self.assertEqual(calls[0][1], {"queue_name": "default", "project": src["project"]})
        self.assertEqual(calls[1][1]["job_id"], job["id"])
        self.assertTrue(calls[1][1]["incoming"].startswith(source.INCOMING))

    def test_a_submit_over_ssh_pushes_to_the_remote_of_the_machine_config(self) -> None:
        # The git server's directory is no path on this machine: the push goes over ssh, to the
        # `[machine] remote` of this machine's config, and the job names its commit.
        (self.ws / "a.txt").write_text("a2")
        with over_ssh(self.tmp, self.git_root) as (url, ssh_log):
            self.configure(url)
            rc, err = self.submit()
        self.assertEqual((rc, err), (0, ""))
        [job] = self.store.list_jobs(queue_name="default", active_only=True, limit=10)
        src = job["manifest"]["source"]
        served = url.removeprefix("ssh://coordinator")
        self.assertIn(f"coordinator git-receive-pack '{served}/{src['project']}.git'", ssh_log.read_text().splitlines())
        bare = source.bare_path(self.git_root, src["project"])
        self.assertEqual(_git(bare, "rev-parse", f"refs/queue/{job['id']}").strip(), src["commit"])
        self.assertEqual(_ls_tree(bare, src["commit"])["a.txt"], ("100644", "a2"))

    def test_without_a_remote_in_the_machine_config_the_submit_is_refused_and_the_store_is_not_asked(self) -> None:
        self.configure(None)
        with mock.patch.object(LocalStore, "queue_project", side_effect=AssertionError("asked")):
            rc, err = self.submit()
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("this machine names no git server: set [machine] remote in its config; the job is not queued",
                      err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])
        self.assertFalse(self.git_root.exists())

    def test_a_store_daemon_without_queue_project_refuses_the_submit(self) -> None:
        # A daemon from before the coordinator created repositories answers "method not allowed":
        # the submit stops and queues nothing, rather than a job without its commit.
        def old_daemon(store: LocalStore, **kw: Any) -> Any:
            raise UnknownMethod("method not allowed: queue_project (this daemon has no such method)")

        with mock.patch.object(LocalStore, "queue_project", old_daemon):
            rc, err = self.submit()
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("the store daemon has no queue_project", err)
        self.assertIn("nothing was submitted", err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=False, limit=10), [])
        self.assertFalse(self.git_root.exists())

    def test_a_coordinator_that_refuses_the_project_refuses_the_submit(self) -> None:
        with mock.patch.object(LocalStore, "queue_project", lambda store, **kw: "no room"):
            rc, err = self.submit()
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("the coordinator has no repository for project", err)
        self.assertIn("no room", err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])
        self.assertFalse(self.git_root.exists())  # the submitter created nothing

    def test_the_store_creates_and_promotes_on_its_own_host(self) -> None:
        self.assertIsNone(self.store.queue_project(queue_name="default", project="0123456789abcdef"))
        self.assertTrue((self.git_root / "0123456789abcdef.git" / "HEAD").is_file())
        self.assertIn("no project name", self.store.queue_project(queue_name="default", project="../x"))
        self.assertIn("has no git_root", self.store.queue_project(queue_name="other", project="0123456789abcdef"))
        self.assertIn("no commit", self.store.queue_promote(queue_name="default", job_id="nope",
                                                            incoming=f"{source.INCOMING}1-a"))

    def test_a_large_untracked_file_refuses_the_submit(self) -> None:
        (self.ws / "data.bin").write_bytes(b"x" * 2 * 2**20)
        rc, err = self.submit()
        self.assertEqual(rc, EX_USAGE)
        self.assertIn(f"untracked file {self.ws / 'data.bin'} is 2 MiB, over the 1 MiB limit", err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])

    def test_untracked_files_over_the_total_refuse_the_submit_and_queue_nothing(self) -> None:
        for i in range(4):
            (self.ws / f"part{i}.bin").write_bytes(b"x" * (900 * 1024))
        rc, err = self.submit()
        self.assertEqual(rc, EX_USAGE)
        self.assertIn(f"untracked files in {self.ws} total 3.5 MiB, over the 3 MiB limit for a job's commit "
                      "(submit_untracked_total_mib)", err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])
        self.assertFalse(self.git_root.exists())  # no ref, no repository

    def test_untracked_files_just_under_the_total_ship(self) -> None:
        for i in range(3):
            (self.ws / f"part{i}.bin").write_bytes(b"x" * (900 * 1024))
        rc, err = self.submit()
        self.assertEqual((rc, err), (0, ""))
        [job] = self.store.list_jobs(queue_name="default", active_only=True, limit=10)
        self.assertIn("source", job["manifest"])

    def test_without_a_commit_the_submit_is_refused_with_the_reason(self) -> None:
        _repo(self.ws / "nested", {"n.txt": "n"})
        rc, err = self.submit()
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("no commit for this job (the tree holds a populated submodule (gitlink)): "
                      "a job runs from a commit of its workspace; the job is not queued", err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])


if __name__ == "__main__":
    unittest.main()
