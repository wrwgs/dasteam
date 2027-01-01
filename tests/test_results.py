# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Writes and results back (`queue/results.py`; docs/queue.md, "Writes and results back"): a
writing shard of a job with a commit runs in a checkout on any host, its declared writes come back
to the submitter's workspace as a result commit, applied only when every file it touches is still
as in the job's commit; a shard after it sees its writes on any host; an undeclared write is
reported and never applied."""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import errno
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import MachineConfig, QueueConfig, load_config
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import checkouts, cli, dispatcher, results, runner, source
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import (
    CandidateShard,
    apply_id,
    _MemLoad,
    _WorkerState,
    job_terminal_state,
    shard_specs,
)
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore

from cluster import BUSY, Cluster, shard_log
from test_git_source import _Case, _git, _repo, coordinator, over_ssh

BINARY = bytes(range(256)) * 4 + b"\0\r\n\xff"

# The writer: in its declared `res`, a new file, a changed one, a deleted one, a binary file, an
# executable bit set and a symbolic link; and a write outside it (`stray.txt`, undeclared).
WRITER = (
    "import os, pathlib, sys\n"
    "p = pathlib.Path('res')\n"
    "(p / 'new.txt').write_text('new from ' + open('src.txt').read())\n"
    "(p / 'b.txt').write_text('b changed')\n"
    "(p / 'c.txt').unlink()\n"
    f"(p / 'bin.dat').write_bytes({BINARY!r})\n"
    "os.chmod(p / 'tool.sh', 0o755)\n"
    "os.symlink('new.txt', p / 'link')\n"
    "pathlib.Path('stray.txt').write_text('undeclared')\n"
    "print('writer cwd', os.getcwd())\n"
)
# A shard after the writer: what it sees of the writer's writes where it runs.
READER = (
    "import os\n"
    "print('reader cwd', os.getcwd())\n"
    "print('sees', open('res/new.txt').read(), '|', open('res/b.txt').read(), '|',\n"
    "      os.path.exists('res/c.txt'), '|', os.readlink('res/link'), '|',\n"
    "      bool(os.stat('res/tool.sh').st_mode & 0o100), '|', os.path.exists('stray.txt'))\n"
)
# A command that breaks its own checkout (its `.git` file points to no repository), on its first
# attempt, or on every one when `always`.
def _breaking(always: bool = False) -> str:
    return ("import os, pathlib\n"
            + ("" if always else "if os.environ['QUEUE_ATTEMPT'] == '1':\n    ")
            + "g = pathlib.Path('.git'); g.unlink(); g.write_text('gitdir: ' + os.getcwd() + '/nowhere\\n')\n")
BUILD = "import pathlib; pathlib.Path('out').mkdir(exist_ok=True); pathlib.Path('out/x').write_text('built')\n"


def _metrics(cores: float = 16.0, avail_gib: float = 40.0) -> HostMetrics:
    return HostMetrics(
        cores_total=int(cores), cores_effective=cores, cpu_busy_pct=5.0, cpu_idle_pct=95.0,
        runq=1, mem_total_gib=64.0, mem_avail_gib=avail_gib, mem_used_gib=64.0 - avail_gib, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=avail_gib - 2.0,
    )


def _workspace_files() -> dict[str, str]:
    return {"src.txt": "v1", ".gitignore": "out/\n*.log\n", "res/b.txt": "b1", "res/c.txt": "c1", "res/tool.sh": "echo\n"}


def _git_state(ws: Path) -> tuple[bytes, str, str, str]:
    """The submitter's index (bytes), `HEAD`, stash list and branch: an apply never changes them."""
    index = Path(_git(ws, "rev-parse", "--path-format=absolute", "--git-path", "index").strip())
    return (index.read_bytes(), _git(ws, "rev-parse", "HEAD"), _git(ws, "stash", "list"),
            _git(ws, "symbolic-ref", "HEAD"))


# -- the result functions alone ------------------------------------------------------------------

COORDINATOR = "coordinator"  # the coordinator's build server (`Cluster`)


class TestCheckoutLock(_Case):
    """What a shard's runner does under its checkout's lock: no fetch, no push, and alone only what
    changes the checkout (6313)."""

    def setUp(self) -> None:
        super().setUp()
        ws = _repo(self.tmp / "ws", {**_workspace_files(), "two/a": "a"})
        snap, why = source.snapshot(ws, self.git_root, ensure_project=coordinator(self.git_root),
                                    max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        self.snap = snap
        self.pool = checkouts.CheckoutPool(self.tmp / "trees", str(self.git_root), limit=2)
        self.top, _ = self.pool.prepare("j1", snap.project, snap.commit, sync=True)
        self.tree = {"checkout": True, "checkouts": str(self.pool.root), "url": str(self.git_root), "job": "j1",
                     "source": {"project": snap.project, "commit": snap.commit}}

    def spec(self, shard: str, path: str, overlays: list[dict] | None = None) -> dict:
        return {"job_id": "j1", "shard_id": shard, "tree": self.tree, "writes_back": {
            "paths": [path], "job_paths": ["res", "two"], "overlays": overlays or [], "commit": self.snap.commit,
            "ref": results.result_ref("j1", shard, 1), "max_file_bytes": 2**20, "max_total_bytes": 2**30}}

    def before(self, spec: dict, spent: dict[str, float] | None = None) -> None:
        self.assertIsNone(runner._checkout_before(self.tree, spec, spec["writes_back"], str(self.top), spent))

    def back(self, spec: dict) -> dict:
        receipt: dict = {"exit_code": 0}
        runner._writes_back(spec, receipt, {"path": str(self.top)}, self.tmp / "log")
        self.assertNotIn("result_error", receipt)
        return receipt["result"]

    def beside(self, target) -> bool:
        """Whether `target`, on a thread of its own, ends while the caller goes no further."""
        t = threading.Thread(target=target, daemon=True)
        t.start()
        t.join(10)
        return not t.is_alive()

    def test_a_shard_that_changes_the_checkout_does_not_wait_for_a_siblings_push(self) -> None:
        self.before(self.spec("W1", "res"))
        (self.top / "res" / "new.txt").write_text("n")
        (self.top / "two" / "a").write_text("left by an attempt before")
        ended: list[bool] = []
        real = results._push

        def push(*args: object) -> None:
            ended.append(self.beside(lambda: self.before(self.spec("W2", "two"))))
            real(*args)

        with mock.patch.object(results, "_push", push):
            got = self.back(self.spec("W1", "res"))
        self.assertEqual((ended, got["files"]), ([True], [["A", "res/new.txt"]]))
        self.assertEqual((self.top / "two" / "a").read_text(), "a")
        bare = source.bare_path(self.git_root, self.snap.project)
        self.assertEqual(_git(bare, "rev-parse", results.result_ref("j1", "W1", 1)).strip(), got["commit"])

    def test_a_shard_does_not_wait_while_a_sibling_fetches_the_results_it_applies(self) -> None:
        (self.top / "res" / "new.txt").write_text("n")
        first = self.back(self.spec("W1", "res"))
        (self.top / "res" / "new.txt").unlink()
        ended: list[bool] = []
        real = checkouts.CheckoutPool.fetch

        def fetch(pool: checkouts.CheckoutPool, project: str, commit: str) -> Path:
            ended.append(self.beside(lambda: self.back(self.spec("W3", "two"))))
            return real(pool, project, commit)

        with mock.patch.object(checkouts.CheckoutPool, "fetch", fetch):
            self.before(self.spec("W2", "two", [{"commit": first["commit"], "paths": ["res"]}]))
        self.assertEqual(ended, [True])
        self.assertEqual((self.top / "res" / "new.txt").read_text(), "n")
        self.assertEqual(self.pool.applied("j1"), {first["commit"]})

    def test_a_writer_takes_the_checkout_alone_only_to_restore_its_declared_paths(self) -> None:
        with self.pool.job_lock("j1", shared=True):  # a sibling makes its result
            self.assertTrue(self.beside(lambda: self.before(self.spec("W1", "res"))))
        res, asked = self.top / "res", []
        real = checkouts.CheckoutPool.job_lock

        def job_lock(pool: checkouts.CheckoutPool, job: str, *, shared: bool = False):
            asked.append(shared)
            return real(pool, job, shared=shared)

        leftovers = {"changed": lambda: (res / "b.txt").write_text("partial"), "deleted": (res / "c.txt").unlink,
                     "new": lambda: (res / "new.txt").write_text("n"), "directory": (res / "empty").mkdir,
                     "mode": lambda: os.chmod(res / "tool.sh", 0o755)}
        for what, leave in leftovers.items():
            with self.subTest(what), mock.patch.object(checkouts.CheckoutPool, "job_lock", job_lock):
                asked.clear()
                leave()
                self.before(self.spec("W1", "res"))
                self.assertEqual(asked, [True, False])
                self.assertFalse(results.needs_reset(str(self.top), ["res"]))
                self.assertEqual(sorted(p.name for p in res.iterdir()), ["b.txt", "c.txt", "tool.sh"])
                self.assertEqual((res / "b.txt").read_text(), "b1")


class TestResultFunctions(_Case):
    """`make_result` and `apply_result` on two clones of one repository: the writer's tree and the
    submitter's workspace."""

    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", _workspace_files())
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        self.snap = snap
        self.bare = str(source.bare_path(self.git_root, snap.project))
        self.tree = self.tmp / "tree"
        _git(self.tmp, "clone", "--quiet", "--no-checkout", self.bare, str(self.tree))
        _git(self.tree, "checkout", "--quiet", "--detach", snap.commit)

    def write(self, **files: str) -> None:
        for rel, text in files.items():
            (self.tree / rel).parent.mkdir(parents=True, exist_ok=True)
            (self.tree / rel).write_text(text)

    def result(self, paths: list[str], overlays: list[dict] | None = None, shard: str = "W") -> dict:
        return results.make_result(
            str(self.tree), url=self.bare, ref=results.result_ref("j1", shard, 1), commit=self.snap.commit,
            overlays=overlays or [], paths=paths, job="j1", shard=shard, max_file_bytes=2**20,
            max_total_bytes=2**30)

    def apply(self, commit: str, *, shard: str = "W", paths: list[str] | None = None, force: bool = False) -> dict:
        return results.apply_result(str(self.ws), self.bare, commit, job="j1", shard=shard,
                                    paths=paths or ["res"], force=force)

    def queue_apply(self, commit: str, *, diff: bool) -> tuple[int, str, bytes]:
        src = self.snap.manifest_source()
        src["writes"], src["writes_home"] = {"W": ["res"]}, {}
        job = {"id": "j1", "manifest": {"workspace": str(self.ws), "source": src, "shards": [
            {"id": "B", "kind": "build", "after": [], "writes": [str(self.ws / "out")]},
            {"id": "W", "kind": "task", "after": [], "writes": [str(self.ws / "res")]},
        ]}, "shards": [{"shard_id": "W", "state": "done", "result": {"commit": commit}}]}
        with tempfile.TemporaryDirectory(prefix="queue-apply-control-") as td:
            bare = results.reader(str(self.ws), td)
            args = argparse.Namespace(shard=[], force=False, diff=diff)
            out = mock.Mock(buffer=io.BytesIO(), flush=lambda: None)
            err = io.StringIO()
            with contextlib.redirect_stderr(err), mock.patch.object(sys, "stdout", out):
                rc = cli._apply_fetched(mock.Mock(), job, src, bare, self.bare, args)
        return rc, err.getvalue(), out.buffer.getvalue()

    def test_killed_apply_reports_each_leftover_for_apply_and_diff_without_touching_it(self) -> None:
        self.write(**{"res/b.txt": "b2"})
        got = self.result(["res"])
        src = str(Path(results.__file__).resolve().parents[2])
        child = subprocess.run([sys.executable, "-I", "-c", f"""
import os, signal, sys
sys.path.insert(0, {src!r})
from unittest import mock
from dasteam.queue import results
real_rename = results.os.rename
def kill_after_rename(*args, **kwargs):
    real_rename(*args, **kwargs)
    os.kill(os.getpid(), signal.SIGKILL)
with mock.patch.object(results.os, "rename", kill_after_rename):
    results.apply_result({str(self.ws)!r}, {self.bare!r}, {got['commit']!r},
                         job="j1", shard="W", paths=["res"])
"""], capture_output=True, text=True)
        self.assertLess(child.returncode, 0, child.stderr)
        leftovers = sorted((self.ws / "res").glob(".queue-apply-*"))
        self.assertEqual(len(leftovers), 2)
        before = {p: p.read_bytes() for p in leftovers}
        lines = []
        for p in leftovers:
            rel = p.relative_to(self.ws).as_posix()
            if "-old-" in p.name:
                lines.append(f"W: leftover {rel}: original file set aside by an interrupted apply; inspect it, "
                             "then rename it back to its target beside it or delete it yourself\n")
            else:
                lines.append(f"W: leftover {rel}: staged new file from an interrupted apply; inspect it, "
                             "then rename it to its target beside it or delete it yourself\n")
        expected = "".join(sorted(lines))
        rc, report, _ = self.queue_apply(got["commit"], diff=False)
        self.assertEqual((rc, report), (1, expected))
        rc, diff_report, patch = self.queue_apply(got["commit"], diff=True)
        self.assertEqual((rc, diff_report), (0, expected))
        self.assertIn(b"diff --git a/res/b.txt b/res/b.txt", patch)
        self.assertEqual({p: p.read_bytes() for p in leftovers}, before)
        self.assertFalse((self.ws / "res" / "b.txt").exists())

    def test_clean_apply_and_diff_report_no_leftovers(self) -> None:
        self.write(**{"res/new.txt": "new"})
        got = self.result(["res"])
        rc, report, _ = self.queue_apply(got["commit"], diff=False)
        self.assertEqual((rc, report), (0, ""))
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new")
        rc, report, patch = self.queue_apply(got["commit"], diff=True)
        self.assertEqual((rc, report), (0, ""))
        self.assertIn(b"diff --git a/res/new.txt b/res/new.txt", patch)

    def test_a_symbolic_link_in_a_parent_is_a_clash_even_forced_and_nothing_outside_is_touched(self) -> None:
        self.write(**{"res/b.txt": "b2"})
        (self.tree / "res" / "c.txt").unlink()
        got = self.result(["res"])
        outside = self.tmp / "outside"
        outside.mkdir()
        for name in ("b.txt", "c.txt", "tool.sh"):  # the base files, where the link points
            os.rename(self.ws / "res" / name, outside / name)
        (self.ws / "res").rmdir()
        os.symlink(outside, self.ws / "res")
        for force in (False, True):
            kept = self.apply(got["commit"], force=force)
            self.assertEqual((kept["state"], sorted(kept["clashes"])), ("kept", ["res/b.txt", "res/c.txt"]))
        self.assertEqual(sorted(x.name for x in outside.iterdir()), ["b.txt", "c.txt", "tool.sh"])
        self.assertEqual((outside / "b.txt").read_text(), "b1")

    def test_a_parent_that_becomes_a_symbolic_link_during_the_apply_is_not_followed(self) -> None:
        self.write(**{"res/b.txt": "b2"})
        got = self.result(["res"])
        outside = self.tmp / "outside"
        real = results._workspace_state

        def swap(*a: object) -> object:  # after the check, before the write
            state = real(*a)
            os.rename(self.ws / "res", outside)
            os.symlink(outside, self.ws / "res")
            return state
        with mock.patch.object(results, "_workspace_state", swap):
            with self.assertRaisesRegex(results.ResultError, "res in the workspace is no directory"):
                self.apply(got["commit"])
        self.assertEqual((outside / "b.txt").read_text(), "b1")
        self.assertEqual(sorted(x.name for x in outside.iterdir()), ["b.txt", "c.txt", "tool.sh"])

    def _between_check_and_write(self, change: callable) -> None:
        real = results._workspace_state

        def hooked(*a: object) -> object:
            state = real(*a)
            change()
            return state
        return mock.patch.object(results, "_workspace_state", hooked)

    def test_a_target_the_user_edits_after_the_check_is_kept_intact_and_the_result_kept(self) -> None:
        self.write(**{"res/b.txt": "b2", "res/new.txt": "n"})
        got = self.result(["res"])
        with self._between_check_and_write(lambda: (self.ws / "res" / "b.txt").write_text("the user's edit")):
            kept = self.apply(got["commit"])
        self.assertEqual((kept["state"], kept["clashes"]), ("kept", ["res/b.txt"]))
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "the user's edit")
        self.assertFalse((self.ws / "res" / "new.txt").exists())
        self.assertEqual([x.name for x in (self.ws / "res").iterdir() if x.name.startswith(".queue-apply-")], [])

    def test_a_target_the_user_creates_after_the_check_is_kept_intact_and_the_result_kept(self) -> None:
        self.write(**{"res/b.txt": "b2", "res/new.txt": "n"})
        got = self.result(["res"])
        with self._between_check_and_write(lambda: (self.ws / "res" / "new.txt").write_text("the user's file")):
            kept = self.apply(got["commit"])
        self.assertEqual((kept["state"], kept["clashes"]), ("kept", ["res/new.txt"]))
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "the user's file")
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b1")
        self.assertEqual([x.name for x in (self.ws / "res").iterdir() if x.name.startswith(".queue-apply-")], [])

    def test_a_file_system_that_refuses_hard_links_fails_the_apply_without_a_rename(self) -> None:
        self.write(**{"res/new.txt": "n"})
        got = self.result(["res"])

        def refused(*a: object, **k: object) -> None:
            raise PermissionError(errno.EPERM, "Operation not permitted")
        with mock.patch.object(results.os, "link", refused):
            with self.assertRaisesRegex(results.ResultError, "refuses a hard link for res/new.txt"):
                self.apply(got["commit"])
        self.assertEqual(sorted(x.name for x in (self.ws / "res").iterdir()), ["b.txt", "c.txt", "tool.sh"])

    def test_a_write_that_fails_midway_leaves_the_workspace_as_before(self) -> None:
        self.write(**{"res/b.txt": "b2", "res/new/n.txt": "n"})
        (self.tree / "src.txt").unlink()
        got = self.result(["res", "src.txt"])
        listing = lambda: sorted(str(x.relative_to(self.ws)) for x in self.ws.rglob("*") if ".git" not in x.parts)
        before = listing()
        os.chmod(self.ws, 0o555)  # res/b.txt is renamed aside, then src.txt cannot be
        try:
            with self.assertRaisesRegex(results.ResultError, "Permission denied"):
                self.apply(got["commit"], paths=["res", "src.txt"])
        finally:
            os.chmod(self.ws, 0o755)
        self.assertEqual(listing(), before)
        self.assertEqual(((self.ws / "res" / "b.txt").read_text(), (self.ws / "src.txt").read_text()), ("b1", "v1"))

    def test_a_write_that_fails_before_any_target_is_touched_leaves_the_workspace_as_before(self) -> None:
        self.write(**{"src.txt": "v2"})
        (self.tree / "res" / "c.txt").unlink()
        got = self.result(["res", "src.txt"])
        os.chmod(self.ws, 0o555)  # src.txt cannot be written beside: res/c.txt stays too
        try:
            with self.assertRaisesRegex(results.ResultError, "Permission denied"):
                self.apply(got["commit"], paths=["res", "src.txt"])
        finally:
            os.chmod(self.ws, 0o755)
        self.assertEqual(((self.ws / "res" / "c.txt").read_text(), (self.ws / "src.txt").read_text()), ("c1", "v1"))

    def test_a_result_that_is_not_the_expected_shards_is_refused_before_anything_is_written(self) -> None:
        self.write(**{"res/new.txt": "n", "src.txt": "forged"})
        got = self.result(["res", "src.txt"])  # its own record declares both
        with self.assertRaisesRegex(results.ResultError, "changes src.txt, outside the writes declared for W"):
            self.apply(got["commit"], paths=["res"])
        with self.assertRaisesRegex(results.ResultError, "is the result of j1/W, not of j1/X"):
            self.apply(got["commit"], shard="X", paths=["res", "src.txt"])
        self.assertFalse((self.ws / "res" / "new.txt").exists())
        self.assertEqual((self.ws / "src.txt").read_text(), "v1")

    def test_a_rejected_push_fails_at_once_and_a_transport_failure_is_tried_again(self) -> None:
        self.write(**{"res/new.txt": "n"})
        self.result(["res"])
        self.write(**{"res/new.txt": "other"})  # a result of another content to the same ref: rejected
        pushes, real = [], results.git

        def counted(*a: str, **k: object) -> bytes:
            if "push" in a:
                pushes.append(a)
            return real(*a, **k)
        with mock.patch.object(results, "git", counted), mock.patch.object(results.time, "sleep") as slept:
            with self.assertRaisesRegex(results.ResultError, "rejected"):
                self.result(["res"])
        self.assertEqual((len(pushes), slept.call_count), (1, 0))
        pushes.clear()

        def once(*a: str, **k: object) -> bytes:
            if "push" in a:
                pushes.append(a)
                if len(pushes) == 1:
                    raise results.GitError("fatal: the remote end hung up unexpectedly")
            return real(*a, **k)
        with mock.patch.object(results, "git", once), mock.patch.object(results.time, "sleep") as slept:
            got = self.result(["res"], shard="W2")
        self.assertEqual((len(pushes), slept.call_count, got["n_files"]), (2, 1, 1))

    def test_push_and_fetch_retry_across_empty_reply_store_restart(self) -> None:
        self.write(**{"res/restart.txt": "r"})
        pushes, real = [], results.git

        def empty_reply_then_ok(*a: str, **k: object) -> bytes:
            if "push" in a:
                pushes.append(a)
                if len(pushes) <= 3:
                    raise results.GitError(
                        "git push: fatal: unable to access 'http://127.0.0.1:7742/git/default/ee078be/': Empty reply from server"
                    )
            return real(*a, **k)

        with mock.patch.object(results, "git", empty_reply_then_ok), mock.patch.object(results.time, "sleep") as slept:
            got = self.result(["res"], shard="W3")
        self.assertEqual((len(pushes), got["n_files"]), (4, 1))
        self.assertEqual([c.args[0] for c in slept.call_args_list], [1.0, 2.0, 4.0])

        fetches = 0

        def fetch_503_then_ok(*a: str, **k: object) -> bytes:
            nonlocal fetches
            if "fetch" in a:
                fetches += 1
                if fetches == 1:
                    raise results.GitError(
                        "git fetch: fatal: unable to access 'http://127.0.0.1:7742/git/default/ee078be/': The requested URL returned error: 503"
                    )
            return b""

        with mock.patch.object(results, "git", fetch_503_then_ok), mock.patch.object(results.time, "sleep") as slept:
            results.fetch(str(self.bare), "http://127.0.0.1:7742/git/default/ee078be", got["commit"])
        self.assertEqual((fetches, [c.args[0] for c in slept.call_args_list]), (2, [1.0]))

        auth_pushes = 0

        def auth_fail(*a: str, **k: object) -> bytes:
            nonlocal auth_pushes
            if "push" in a:
                auth_pushes += 1
                raise results.GitError(
                    "git push: fatal: unable to access 'http://127.0.0.1:7742/git/default/ee078be/': The requested URL returned error: 403"
                )
            return real(*a, **k)

        with mock.patch.object(results, "git", auth_fail), mock.patch.object(results.time, "sleep") as slept:
            with self.assertRaisesRegex(results.ResultError, "403"):
                self.result(["res"], shard="W4")
        self.assertEqual((auth_pushes, slept.call_count), (1, 0))

    def test_only_the_declared_paths_are_in_the_result_binary_deleted_and_modes_kept(self) -> None:
        self.write(**{"res/new.txt": "n", "res/b.txt": "b2", "other.txt": "undeclared"})
        (self.tree / "res" / "c.txt").unlink()
        (self.tree / "res" / "bin.dat").write_bytes(BINARY)
        os.chmod(self.tree / "res" / "tool.sh", 0o755)
        os.symlink("new.txt", self.tree / "res" / "link")
        got = self.result(["res"])
        self.assertEqual(sorted(got["files"]), [["A", "res/bin.dat"], ["A", "res/link"], ["A", "res/new.txt"],
                                                ["D", "res/c.txt"], ["M", "res/b.txt"], ["M", "res/tool.sh"]])
        self.assertEqual(got["base"], self.snap.commit)
        before = _git_state(self.ws)
        applied = self.apply(got["commit"])
        self.assertEqual((applied["state"], applied["files"]), ("applied", 6))
        self.assertEqual((self.ws / "res" / "bin.dat").read_bytes(), BINARY)
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b2")
        self.assertFalse((self.ws / "res" / "c.txt").exists())
        self.assertTrue(os.stat(self.ws / "res" / "tool.sh").st_mode & stat.S_IXUSR)
        self.assertEqual(os.readlink(self.ws / "res" / "link"), "new.txt")
        self.assertFalse((self.ws / "other.txt").exists())  # not declared: never in the result
        self.assertEqual(_git_state(self.ws), before)  # index, HEAD, stash, branch untouched
        again = self.apply(got["commit"])  # a repeat is a no-op
        self.assertEqual((again["state"], again["files"], again["already"]), ("applied", 0, 6))

    def test_equal_inputs_give_equal_result_commits(self) -> None:
        self.write(**{"res/new.txt": "n"})
        first = self.result(["res"], shard="W")
        time.sleep(1.1)  # a commit date of now would differ
        again = results.make_result(
            str(self.tree), url=self.bare, ref=results.result_ref("j1", "W", 2), commit=self.snap.commit,
            overlays=[], paths=["res"], job="j1", shard="W", max_file_bytes=2**20, max_total_bytes=2**30)
        self.assertEqual(again["commit"], first["commit"])

    def test_ignored_files_under_a_declared_path_are_listed_not_returned(self) -> None:
        self.write(**{"res/new.txt": "n", "res/run.log": "ignored", "out/x": "a build output"})
        got = results.make_result(
            str(self.tree), url=self.bare, ref=results.result_ref("j1", "W", 1), commit=self.snap.commit,
            overlays=[], paths=["res"], job="j1", shard="W", max_file_bytes=2**20, max_total_bytes=2**30,
            outputs=["out"])
        self.assertEqual((got["files"], got["ignored"], got["n_ignored"]), ([["A", "res/new.txt"]], ["res/run.log"], 1))

    def test_a_clash_writes_nothing_and_names_the_file_and_force_overwrites_it(self) -> None:
        self.write(**{"res/new.txt": "n", "res/b.txt": "b2"})
        got = self.result(["res"])
        (self.ws / "res" / "b.txt").write_text("edited since submit")
        kept = self.apply(got["commit"])
        self.assertEqual((kept["state"], kept["clashes"]), ("kept", ["res/b.txt"]))
        self.assertFalse((self.ws / "res" / "new.txt").exists())  # all or nothing
        forced = self.apply(got["commit"], force=True)
        self.assertEqual((forced["state"], forced["overwritten"]), ("applied", ["res/b.txt"]))
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b2")

    def test_a_file_already_as_in_the_result_is_no_clash(self) -> None:
        self.write(**{"res/new.txt": "n"})
        got = self.result(["res"])
        (self.ws / "res" / "new.txt").write_text("n")  # another job wrote the same baseline
        done = self.apply(got["commit"])
        self.assertEqual((done["state"], done["already"]), ("applied", 1))

    def test_a_writer_after_a_writer_of_the_same_path_has_the_first_ones_result_as_its_base(self) -> None:
        self.write(**{"res/b.txt": "b2"})
        first = self.result(["res"], shard="W1")
        _git(self.tree, "fetch", "--quiet", self.bare, first["commit"])  # as a checkout fetches it
        results.apply_overlays(str(self.tree), [{"commit": first["commit"], "paths": ["res"]}])
        self.write(**{"res/b.txt": "b3"})
        second = self.result(["res"], overlays=[{"commit": first["commit"], "paths": ["res"]}], shard="W2")
        self.assertEqual(second["files"], [["M", "res/b.txt"]])
        self.assertEqual(self.apply(first["commit"], shard="W1")["state"], "applied")
        self.assertEqual(self.apply(second["commit"], shard="W2")["state"], "applied")
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b3")

    def test_undeclared_writes_are_listed_outside_the_declared_paths(self) -> None:
        self.write(**{"res/new.txt": "n", "stray.txt": "s", "src.txt": "edited"})
        (self.tree / "out").mkdir()
        (self.tree / "out" / "x").write_text("ignored")
        self.assertEqual(sorted(results.undeclared(str(self.tree), ["res"])), ["src.txt", "stray.txt"])

    def test_a_result_over_the_size_limit_is_refused(self) -> None:
        self.write(**{"res/new.txt": "x" * 100})
        with self.assertRaisesRegex(results.ResultError, "res/new.txt is 100 bytes, over the 10-byte limit"):
            results.make_result(str(self.tree), url=self.bare, ref=results.result_ref("j1", "W", 1),
                                commit=self.snap.commit, overlays=[], paths=["res"], job="j1", shard="W",
                                max_file_bytes=10, max_total_bytes=2**30)

    def test_classify_writes_names_outside_and_ignored_writes(self) -> None:
        manifest = {"workspace": str(self.ws), "source": self.snap.manifest_source(), "shards": [
            {"id": "W", "kind": "task", "writes": [str(self.ws / "res")]},
            {"id": "O", "kind": "task", "writes": [str(self.tmp / "elsewhere")]},
            {"id": "I", "kind": "task", "writes": [str(self.ws / "out" / "log")]},
            {"id": "B", "kind": "build", "writes": [str(self.ws / "out")]},
        ]}
        unreturned = results.classify_writes(manifest, self.snap.root)
        self.assertEqual(manifest["source"]["writes"], {"W": ["res"], "I": ["out/log"], "B": ["out"]})
        self.assertEqual(unreturned, {"O": "writes-outside", "I": "writes-ignored"})

    def test_rel_path_accepts_symlinked_repo_and_refuses_escaping_symlink(self) -> None:
        repo_link = self.tmp / "ws-link"
        os.symlink(self.ws, repo_link)
        outside = self.tmp / "outside"
        (outside / "sub").mkdir(parents=True)
        os.symlink(outside, self.ws / "escape")
        os.symlink(outside / "sub", self.ws / "escape-sub")
        self.assertEqual(results.rel_path(str(repo_link / "res" / "new.txt"), str(self.ws), self.snap.root),
                         "res/new.txt")
        self.assertIsNone(results.rel_path(str(self.ws / "escape" / "x"), str(self.ws), self.snap.root))
        self.assertIsNone(results.rel_path(str(self.ws / "escape"), str(self.ws), self.snap.root))
        self.assertIsNone(results.rel_path(str(self.ws / "escape-sub" / ".."), str(self.ws), self.snap.root))


# -- placement -----------------------------------------------------------------------------------

def _job(shards: list[dict], rows: list[dict] | None = None) -> dict:
    src = {"project": "p", "commit": "c" * 40, "tree": "t" * 40, "root": "/ws"}
    src["writes"] = {s["id"]: [os.path.relpath(w, "/ws") for w in s.get("writes") or []] for s in shards
                     if all(w.startswith("/ws") for w in s.get("writes") or [])}
    return {"id": "j1", "manifest": {"workspace": "/ws", "source": src, "shards": shards},
            "shards": rows if rows is not None else [{"shard_id": s["id"], "state": "pending"} for s in shards]}


SHARDS = [
    {"id": "B", "kind": "build", "writes": ["/ws/out"], "after": []},
    {"id": "W", "kind": "task", "writes": ["/ws/res"], "after": ["B"]},
    {"id": "S", "kind": "task", "writes": [], "after": ["W"]},
    {"id": "O", "kind": "task", "writes": ["/elsewhere"], "after": ["B"]},
    {"id": "P", "kind": "task", "writes": [], "after": ["O"]},
]


class TestPlacement(unittest.TestCase):
    def test_a_worker_without_checkouts_takes_no_shard(self) -> None:
        job = _job(SHARDS)
        specs = shard_specs(job)
        cand = CandidateShard(job_id="j1", shard_id="S", who="a", team="t", prio="medium", spec=specs["S"],
                              ready_at=0.0, bound_gib=0.5, need_cores=1.0, expected_s=1.0, has_commit=True)
        base = dict(name="m2", allow_exclusive=False,
                    cpu_budget=4.0, cpu_avail_raw=4.0, cpu_avail=4.0, avail_room_gib=10.0, load=_MemLoad(),
                    running=[], running_count=0, backpressure=None, max_starts=4)
        self.assertEqual(_WorkerState(**base, checkouts=False).ineligible_reason(cand, None), "no-checkouts")
        self.assertIsNone(_WorkerState(**base, checkouts=True).ineligible_reason(cand, None))

    def test_a_job_ends_only_once_its_apply_rows_have_ended(self) -> None:
        rows = [{"shard_id": s, "state": "done"} for s in ("B", "W", "S")]
        rows.append({"shard_id": apply_id("W", COORDINATOR), "state": "ready", "instance_of": "W"})
        job = _job(SHARDS[:3], rows)
        self.assertIsNone(job_terminal_state(job))
        rows[-1]["state"] = "done"
        self.assertEqual(job_terminal_state(job), "done")
        self.assertEqual(shard_specs(job)[apply_id("W", COORDINATOR)]["writes"], ["/ws/res"])


# -- end to end: a dispatcher and two workers with checkouts -------------------------------------

class _ResultsCase(_Case):
    """A dispatcher on a queue with a git server, the coordinator's build server (one core, so
    builds go to the workers; results are applied there, on the submitting machine), and
    workers m2 (16 cores, 10 GiB free) and m3 (8 cores, 40 GiB free), both with checkouts.
    A job: build B, writer W after it (declares `res`), and the `extra` shards."""

    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", _workspace_files())
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4,
                                                 cpu_limit_cores=1.0, git_root=str(self.git_root),
                                                 submit_untracked_max_mib=1.0)
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.tmp, lock=False)
        self.c.load[self.c.coordinator] = _metrics(16.0, 40.0)
        for name in ("m2", "m3"):  # each on its own machine, of its name
            worker_cfg = dataclasses.replace(self.cfg, machine=MachineConfig(remote=str(self.git_root), name=name))
            self.c.add_worker(name, cfg=worker_cfg, work_home=self.tmp / f"home-{name}",
                              checkouts_dir=self.tmp / f"checkouts-{name}")
        self.c.load.update({"m2": _metrics(16.0, 10.0), "m3": _metrics(8.0, 40.0)})

    @property
    def disp(self) -> Dispatcher:
        return self.c.disp

    @property
    def workers(self) -> dict[str, QueueWorker]:
        return self.c.workers

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        super().tearDown()

    def submit(self, job_id: str, extra: list[dict] | None = None, writer: str = WRITER,
               machine: str | None = None) -> dict:
        """`machine`: the machine it is submitted on (by default the dispatcher's)."""
        raw = {
            "workspace": str(self.ws),
            "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "cwd": ".",
                 "outputs": ["out"], "cores": 4, "mem_gib": 0.5, "expected_s": 30},
                {"id": "W", "kind": "task", "after": ["B"], "outputs": ["res"], "cores": 1, "mem_gib": 0.5,
                 "expected_s": 30, "idempotent": True, "cmd": [sys.executable, "-c", writer]},
                *(extra or []),
            ],
        }
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.cfg.queue_config("default"),
                                                                      cpu_limit_cores=None))
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        # As submit records it: its results are applied on that machine.
        manifest["source"] = {**snap.manifest_source(), "machine": machine or self.cfg.machine.name}
        results.classify_writes(manifest, snap.root)
        self.store.submit_job(job_id=job_id, queue_name="default", who="alice", team="default", prio="medium",
                              label="results", manifest=manifest)
        source.promote(self.git_root, snap, job_id)
        return manifest

    def tick(self) -> None:
        self.c.tick()

    def run_job(self, job_id: str, *, before: callable | None = None) -> dict:
        """Tick until the job ends; `before(job)` runs once, before every tick."""
        deadline = time.time() + 60.0
        while time.time() < deadline:
            if before is not None:
                before(self.store.get_job(job_id))
            self.tick()
            job = self.store.get_job(job_id)
            if job["state"] in ("done", "failed", "cancelled"):
                self.tick()
                return job
            time.sleep(0.05)
        self.fail(f"timed out: {json.dumps(self.store.get_job(job_id)['shards'])}")

    def start(self) -> None:
        self.tick()
        self.tick()  # registered

    def row(self, job: dict, sid: str) -> dict:
        return next(s for s in job["shards"] if s["shard_id"] == sid)

    def log(self, job: dict, sid: str) -> str:
        return shard_log(self.store, job, sid)

    def events(self, ev: str) -> list[dict]:
        return self.c.events(ev)


class TestResultsEndToEnd(_ResultsCase):
    def test_control_1_a_remote_writers_result_is_applied_to_the_workspace(self) -> None:
        self.start()
        self.submit("j1")
        before = _git_state(self.ws)
        job = self.run_job("j1")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        w = self.row(job, "W")
        self.assertEqual((w["tree"], w["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}m2"))
        self.assertIn("/.checkouts/", self.log(job, "W"))
        self.assertEqual((w["result"]["apply"]["state"], w["result"]["n_files"]), ("applied", 6))
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new from v1")
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b changed")
        self.assertEqual(self.row(job, apply_id("W", COORDINATOR))["state"], "done")
        self.assertEqual(_git_state(self.ws), before)  # the apply wrote no index, HEAD, stash or branch
        (applied,) = self.events("writes_applied")
        self.assertEqual(applied["shard"], "W")
        self.assertGreater(min(applied["fetch_s"], applied["write_s"]), 0)
        self.assertNotIn("steps", w["result"]["apply"])

    def test_control_2_a_clash_is_kept_and_reported_and_queue_apply_applies_it_later(self) -> None:
        self.start()
        self.submit("j2")
        (self.ws / "res" / "b.txt").write_text("edited after submit")
        job = self.run_job("j2")
        w = self.row(job, "W")
        self.assertEqual((w["result"]["apply"]["state"], w["result"]["apply"]["clashes"]), ("kept", ["res/b.txt"]))
        self.assertFalse((self.ws / "res" / "new.txt").exists())  # nothing of it was applied
        self.assertIn("kept: clash in res/b.txt (queue apply j2 --shard W)", "\n".join(results.summaries(job)))
        args = argparse.Namespace(job_id="j2", shard=["W"], force=False, diff=False)
        out = self._capture(lambda: self.assertEqual(cli._apply_results(self.store, str(self.git_root), args), 1))
        self.assertIn("W: still clashes: res/b.txt", out)
        (self.ws / "res" / "b.txt").write_text("b1")  # the edit reverted
        out = self._capture(lambda: self.assertEqual(cli._apply_results(self.store, str(self.git_root), args), 0))
        self.assertIn("W: applied 6 files", out)
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new from v1")
        self.assertEqual(self.row(self.store.get_job("j2"), "W")["result"]["apply"]["state"], "applied")

    def test_queue_apply_fetches_the_result_from_the_remote_of_the_submitters_machine(self) -> None:
        # The submitter's machine names the git server over ssh, at a path that is no directory
        # here, and its config has no `git_root`: `queue apply` fetches the result from there.
        self.start()
        self.submit("j2s")
        (self.ws / "res" / "b.txt").write_text("edited after submit")
        job = self.run_job("j2s")
        self.assertEqual(self.row(job, "W")["result"]["apply"]["state"], "kept")
        (self.ws / "res" / "b.txt").write_text("b1")  # the edit reverted
        before = (_git_state(self.ws), _git(self.ws, "count-objects", "-v"))
        with over_ssh(self.tmp, self.git_root) as (url, ssh_log):
            (self.tmp / "home1" / "config.toml").write_text(f'[machine]\nremote = "{url}"\n')
            out = self._capture(lambda: self.assertEqual(
                cli.run_cli(["--home", str(self.tmp / "home1"), "apply", "j2s"]), 0))
        self.assertIn("W: applied 6 files", out)
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new from v1")
        project = job["manifest"]["source"]["project"]
        served = url.removeprefix("ssh://coordinator")
        self.assertIn(f"coordinator git-upload-pack '{served}/{project}.git'", ssh_log.read_text().splitlines())
        # The workspace's index, HEAD, branch and object store are as before: only its files changed.
        self.assertEqual((_git_state(self.ws), _git(self.ws, "count-objects", "-v")), before)

    def test_a_result_is_applied_by_the_worker_of_the_machine_the_job_was_submitted_on(self) -> None:
        # Submitted on m3's machine (its workspace is there): W runs on m2, its apply on m3.
        self.start()
        self.submit("j5", machine="m3")
        job = self.run_job("j5")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertEqual(self.row(job, "W")["attempt_host"], f"{REMOTE_HOST_PREFIX}m2")
        ap = self.row(job, apply_id("W", "m3"))
        self.assertEqual((ap["state"], ap["attempt_host"], ap["tree"]), ("done", f"{REMOTE_HOST_PREFIX}m3", "home"))
        self.assertNotIn(apply_id("W", COORDINATOR), [s["shard_id"] for s in job["shards"]])
        self.assertEqual(self.row(job, "W")["result"]["apply"]["state"], "applied")
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new from v1")

    def test_a_result_of_a_machine_without_a_worker_online_is_kept_for_queue_apply_there(self) -> None:
        self.start()
        self.submit("j6", machine="laptop")
        job = self.run_job("j6")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertFalse([s for s in job["shards"] if s.get("instance_of") == "W"])  # no apply row
        self.assertFalse((self.ws / "res" / "new.txt").exists())
        self.assertIn("kept: no worker of machine laptop is online (queue apply j6 --shard W)",
                      "\n".join(results.summaries(job)))
        # `queue apply` on that machine takes the result the dispatcher kept.
        args = argparse.Namespace(job_id="j6", shard=[], force=False, diff=False)
        out = self._capture(lambda: self.assertEqual(cli._apply_results(self.store, str(self.git_root), args), 0))
        self.assertIn("W: applied 6 files", out)
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new from v1")
        self.assertEqual(self.row(self.store.get_job("j6"), "W")["result"]["apply"]["state"], "applied")

    def test_control_2_force_overwrites_the_clashing_files_and_names_them(self) -> None:
        self.start()
        self.submit("j2f")
        (self.ws / "res" / "b.txt").write_text("edited after submit")
        self.run_job("j2f")
        args = argparse.Namespace(job_id="j2f", shard=[], force=True, diff=False)
        out = self._capture(lambda: cli._apply_results(self.store, str(self.git_root), args))
        self.assertIn("W: applied 6 files; overwritten, their edits lost: res/b.txt", out)
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b changed")

    def test_a_late_apply_receipt_does_not_overwrite_a_queue_apply_since(self) -> None:
        self.start()
        self.submit("j11")
        (self.ws / "res" / "b.txt").write_text("edited after submit")
        job = self.run_job("j11")
        self.assertEqual(self.row(job, "W")["result"]["apply"]["state"], "kept")
        args = argparse.Namespace(job_id="j11", shard=[], force=True, diff=False)
        self._capture(lambda: cli._apply_results(self.store, str(self.git_root), args))
        # The apply row's receipt (kept) handled again, late: it holds no claim, so writes nothing.
        job = self.store.get_job("j11")
        updates: list[dict] = []
        aid = apply_id("W", COORDINATOR)
        self.disp._take_result(job, self.row(job, aid), {"id": aid, "instance_of": "W"},
                               {"apply": {"state": "kept", "clashes": ["res/b.txt"]}}, updates, time.time(),
                               worker=None, state="done")
        if updates:
            self.store.update_job_state(job_id="j11", shards=updates)
        self.assertEqual(self.row(self.store.get_job("j11"), "W")["result"]["apply"]["state"], "applied")
        # While one holds the claim, another is refused.
        self.assertIsNotNone(self.store.claim_result_apply("j11", "W", owner="one"))
        self.assertIsNone(self.store.claim_result_apply("j11", "W", owner="two"))
        out = self._capture(lambda: self.assertEqual(
            cli._apply_results(self.store, str(self.git_root), args), 1))
        self.assertEqual(out, "")

    def _capture(self, fn: callable) -> str:
        import contextlib
        import io
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            fn()
        return buf.getvalue()

    def test_control_3_a_shard_after_the_writer_sees_its_writes_on_another_host(self) -> None:
        self.start()
        # S may not run on m2 (a test's stand-in for a host that cannot take it): it runs on m3.
        self.submit("j3", extra=[
            {"id": "S", "kind": "task", "after": ["W"], "cores": 1, "mem_gib": 0.5, "expected_s": 30,
             "cmd": [sys.executable, "-c", READER]},
        ])
        real = _WorkerState.ineligible_reason

        def not_s_on_m2(w: _WorkerState, cand: CandidateShard, target: str | None) -> str | None:
            if (w.name, cand.shard_id) == ("m2", "S"):
                return "test:elsewhere"
            return real(w, cand, target)
        with mock.patch.object(_WorkerState, "ineligible_reason", not_s_on_m2):
            job = self.run_job("j3")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertEqual(self.row(job, "W")["attempt_host"], f"{REMOTE_HOST_PREFIX}m2")
        self.assertEqual(self.row(job, "S")["attempt_host"], f"{REMOTE_HOST_PREFIX}m3")
        sees = "sees new from v1 | b changed | False | new.txt | True | False\n"
        self.assertIn(sees, self.log(job, "S"))  # in m3's checkout, without the undeclared write
        self.assertIn("checkouts-m3/.checkouts/", self.log(job, "S"))

    def test_the_diff_of_a_result_and_the_sweep_of_its_refs(self) -> None:
        self.start()
        self.submit("j7")
        (self.ws / "res" / "b.txt").write_text("edited after submit")
        job = self.run_job("j7")
        args = argparse.Namespace(job_id="j7", shard=[], force=False, diff=True)
        import io
        buf = io.BytesIO()
        with mock.patch.object(sys, "stdout", mock.Mock(buffer=buf, flush=lambda: None)):
            cli._apply_results(self.store, str(self.git_root), args)
        self.assertIn(b"diff --git a/res/b.txt b/res/b.txt", buf.getvalue())
        self.assertIn(b"GIT binary patch", buf.getvalue())
        bare = source.bare_path(self.git_root, job["manifest"]["source"]["project"])
        refs = lambda: _git(bare, "for-each-ref", "--format=%(refname)", results.RESULT_REFS).split()
        self.assertEqual(refs(), ["refs/queue/results/j7/W.1"])
        now = time.time()
        self.disp._source_sweep_at = 0.0
        self.disp._sweep_sources(now)
        self.disp._source_sweep_thread.join(30.0)
        self.assertEqual(refs(), ["refs/queue/results/j7/W.1"])  # kept: it stays
        self.disp._source_sweep_at = 0.0
        self.disp._sweep_sources(now + results.RESULT_TTL_S + 1.0)
        self.disp._source_sweep_thread.join(30.0)
        self.assertEqual(refs(), [])  # expired

    def test_control_6_a_failing_writer_leaves_the_workspace_untouched_and_its_result_kept(self) -> None:
        self.start()
        self.submit("j8", writer=WRITER + "sys.exit(3)\n")
        job = self.run_job("j8")
        w = self.row(job, "W")
        self.assertEqual((job["state"], w["state"], w["attempt_host"]), ("failed", "failed", f"{REMOTE_HOST_PREFIX}m2"))
        self.assertEqual(w["result"]["apply"], {"state": "kept", "clashes": [], "reason": "the shard failed"})
        self.assertNotIn(apply_id("W", COORDINATOR), [s["shard_id"] for s in job["shards"]])
        self.assertFalse((self.ws / "res" / "new.txt").exists())
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b1")
        self.assertIn("writes of W: kept: the shard failed (queue apply j8 --shard W)", "\n".join(results.summaries(job)))
        args = argparse.Namespace(job_id="j8", shard=[], force=False, diff=False)
        out = self._capture(lambda: self.assertEqual(
            cli._apply_results(self.store, str(self.git_root), args), 0))
        self.assertIn("W: applied 6 files", out)  # on request it can still be taken

    def test_control_7_a_writer_preempted_once_applies_its_second_attempts_result_without_a_clash(self) -> None:
        self.start()
        # The first attempt writes partial files and ends as if the queue's cgroup ran out of memory
        # (its receipt says so): it is run again, its result is dropped; the second one's applies.
        partial = ("import os, pathlib, sys\n"
                   "if os.environ['QUEUE_ATTEMPT'] == '1':\n"
                   "    pathlib.Path('res/b.txt').write_text('partial')\n"
                   "    pathlib.Path('res/new.txt').write_text('partial')\n"
                   "    sys.exit(137)\n")
        manifest = self.submit("j9", writer=partial + WRITER)
        self.assertTrue(next(s for s in manifest["shards"] if s["id"] == "W").get("idempotent"))
        key = "worker:m2:state"
        tick = self.tick

        def oom_first_attempt() -> None:
            tick()
            st = self.store.get_queue_meta("default", key)
            for tok, rec in ((st or {}).get("receipts") or {}).items():
                if tok.startswith("j9-W-1-"):
                    rec.update(oom_killed=True, unit_oom=False)
                    self.store.set_queue_meta("default", key, st)
        with mock.patch.object(self, "tick", oom_first_attempt):
            job = self.run_job("j9")
        w = self.row(job, "W")
        self.assertEqual((job["state"], w["attempts"]), ("done", 2), json.dumps(job["shards"]))
        self.assertEqual([e["requeued"] for e in self.events("preempt")], [True])
        self.assertEqual((w["result"]["apply"]["state"], w["result"]["attempt"]), ("applied", 2))
        self.assertEqual(w["result"]["files"].count(["M", "res/b.txt"]), 1)
        self.assertEqual((self.ws / "res" / "b.txt").read_text(), "b changed")
        bare = source.bare_path(self.git_root, job["manifest"]["source"]["project"])
        refs = lambda: _git(bare, "for-each-ref", "--format=%(refname)", results.RESULT_REFS).split()
        self.assertEqual(refs(), ["refs/queue/results/j9/W.1", "refs/queue/results/j9/W.2"])
        self.disp._source_sweep_at = 0.0
        self.disp._sweep_sources(time.time())
        self.disp._source_sweep_thread.join(30.0)
        self.assertEqual(refs(), [])  # the job ended with every result applied: the dropped one goes too

    def test_ignored_files_written_under_a_declared_path_are_named_and_not_returned(self) -> None:
        self.start()
        self.submit("j10", writer=WRITER + "pathlib.Path('res/run.log').write_text('ignored')\n")
        job = self.run_job("j10")
        w = self.row(job, "W")
        self.assertEqual((w["result"]["ignored"], w["result"]["n_files"]), (["res/run.log"], 6))
        self.assertNotIn(["A", "res/run.log"], w["result"]["files"])
        self.assertFalse((self.ws / "res" / "run.log").exists())
        self.assertIn("1 not returned (ignored): res/run.log", "\n".join(results.summaries(job)))
        self.assertIn("ignored files under the declared writes, not returned: res/run.log", self.log(job, "W"))

    def test_control_4_an_undeclared_write_is_reported_and_not_applied(self) -> None:
        self.start()
        self.submit("j4")
        job = self.run_job("j4")
        w = self.row(job, "W")
        self.assertEqual(w["result"]["undeclared"], ["stray.txt"])
        self.assertFalse((self.ws / "stray.txt").exists())
        self.assertIn("undeclared writes not applied: stray.txt", "\n".join(results.summaries(job)))
        self.assertIn("undeclared writes in the checkout, not returned: stray.txt", self.log(job, "W"))

    def test_control_5_binary_deleted_executable_and_symbolic_link_round_trip(self) -> None:
        self.start()
        self.submit("j5")
        job = self.run_job("j5")
        w = self.row(job, "W")
        self.assertEqual(w["attempt_host"], f"{REMOTE_HOST_PREFIX}m2")  # through its result, not at home
        self.assertEqual(sorted(w["result"]["files"]), [["A", "res/bin.dat"], ["A", "res/link"], ["A", "res/new.txt"],
                                                        ["D", "res/c.txt"], ["M", "res/b.txt"], ["M", "res/tool.sh"]])
        self.assertEqual(w["result"]["apply"]["state"], "applied")
        self.assertEqual((self.ws / "res" / "bin.dat").read_bytes(), BINARY)
        self.assertFalse((self.ws / "res" / "c.txt").exists())
        self.assertTrue(os.stat(self.ws / "res" / "tool.sh").st_mode & stat.S_IXUSR)
        self.assertEqual(os.readlink(self.ws / "res" / "link"), "new.txt")

    def test_a_result_that_cannot_be_returned_fails_the_writer(self) -> None:
        self.start()
        self.submit("j6", writer=WRITER + "pathlib.Path('res/big').write_bytes(b'x' * (3 << 20))\n")
        job = self.run_job("j6")
        w = self.row(job, "W")
        self.assertEqual((job["state"], w["state"], w["exit_code"]), ("failed", "failed", results.RESULT_EXIT))
        self.assertIn("over the", w["result"]["error"])
        self.assertFalse((self.ws / "res" / "new.txt").exists())


class TestBrokenCheckout(_ResultsCase):
    """A shard whose writes did not come back because its checkout is broken is run again in
    another, the checkout is removed and the host's other shards are not placed in it; a failure of
    the shard's own is none of that."""

    def broken(self) -> list[dict]:
        return self.events("checkout_broken")

    def test_control_1_a_broken_checkout_is_removed_and_the_shard_runs_again_and_is_applied(self) -> None:
        self.start()
        self.submit("jb1", writer=_breaking() + WRITER)
        job = self.run_job("jb1")
        w = self.row(job, "W")
        [ev] = self.broken()
        self.assertEqual((job["state"], w["state"], w["exit_code"], ev["requeued"]), ("done", "done", 0, True),
                         json.dumps(job["shards"]))
        self.assertGreaterEqual(w["attempts"], 2)
        self.assertEqual((job["tree_unusable"], self.events("tree_unusable")), ([], []))  # no host given up
        self.assertEqual(w["result"]["apply"]["state"], "applied")
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new from v1")  # the second run's writes
        self.assertIn("git repository:", ev["reason"])
        # The checkout is removed (its row and its tree) and none is prepared in it afterwards.
        pool = self.workers[ev["worker"]].checkouts
        self.assertNotIn(ev["checkout"], [r["id"] for r in pool.rows()])
        self.assertEqual([p for p in pool.dir.glob(f"*/{ev['checkout']}")], [])
        later = [e for e in self.events("tree_preparation") if e["t"] > ev["t"]]
        self.assertTrue(later)
        self.assertEqual([e for e in later if ev["checkout"] in str(e.get("path"))], [])
        [alert] = [a for a in self.store.list_alerts(open_only=True, limit=50) if a["kind"] == "checkout_broken"]
        self.assertIn(ev["checkout"], alert["detail"])

    def test_control_2_a_command_that_exits_74_itself_is_a_failure_of_the_shard_not_of_a_checkout(self) -> None:
        self.start()
        self.submit("jb2", writer=WRITER + "sys.exit(74)\n")
        job = self.run_job("jb2")
        w = self.row(job, "W")
        self.assertEqual((job["state"], w["state"], w["exit_code"], w["attempts"]), ("failed", "failed", 74, 1))
        self.assertEqual(self.broken(), [])
        self.assertTrue(any(wk.checkouts.rows() for wk in self.workers.values()))  # nothing was removed

    def test_control_3_a_result_that_is_refused_leaves_a_sound_checkout_in_place(self) -> None:
        self.start()
        self.submit("jb3", writer=WRITER + "pathlib.Path('res/big').write_bytes(b'x' * (3 << 20))\n")
        job = self.run_job("jb3")
        w = self.row(job, "W")
        self.assertEqual((w["state"], w["exit_code"], w["attempts"]), ("failed", results.RESULT_EXIT, 1))
        self.assertEqual(self.broken(), [])
        self.assertIn(w["attempt_host"][len(REMOTE_HOST_PREFIX):], [n for n, wk in self.workers.items() if wk.checkouts.rows()])

    def test_control_4_a_shard_whose_checkouts_all_break_fails_on_its_own_reason_after_the_bound(self) -> None:
        self.start()
        self.submit("jb4", writer=_breaking(always=True) + WRITER)
        job = self.run_job("jb4")
        w = self.row(job, "W")
        evs = self.broken()
        self.assertEqual([e["requeued"] for e in evs], [True, True, True, False], json.dumps(job["shards"]))
        self.assertEqual((job["state"], w["state"], w["exit_code"]), ("failed", "failed", results.RESULT_EXIT))
        # Older git (e.g. 2.43 on Ubuntu) says 'not a git repository: .../nowhere'; newer git says
        # 'gitfile does not point to a valid repository'.
        self.assertRegex(w["result"]["error"], r"gitfile does not point to a valid repository|not a git repository:")
        hosts = [e["worker"] for e in evs]
        for host in {h for h in hosts if hosts.count(h) >= dispatcher.BROKEN_CHECKOUTS_PER_HOST}:
            self.assertIn(host, job["tree_unusable"])  # that host takes no more of the job's shards


def _writer_of(tag: str) -> str:
    """A writer that writes `res/new.txt` (as every job's writer here does) and a file of its own."""
    return ("import pathlib\n"
            f"pathlib.Path('res/new.txt').write_text('new from job {tag}')\n"
            f"pathlib.Path('res/only-{tag}.txt').write_text('only job {tag}')\n")


class TestTwoJobsApplyTheSamePath(_ResultsCase):
    def test_control_both_apply_rows_run_at_once_and_exactly_one_result_is_applied(self) -> None:
        # Two jobs submitted from one workspace (on m3's machine), each with a writer of
        # `res/new.txt`. Apply rows of different jobs do not exclude each other (a write scope is
        # one job's on one host): held until both writers are done, both start in one tick.
        self.c.load["m3"] = BUSY
        self.start()
        self.submit("ja", writer=_writer_of("a"), machine="m3")
        self.submit("jb", writer=_writer_of("b"), machine="m3")
        rows = {"ja": apply_id("W", "m3"), "jb": apply_id("W", "m3")}

        def both_ready() -> bool:
            jobs = {j: self.store.get_job(j) for j in rows}
            return all(self.row(jobs[j], "W")["state"] == "done" and rows[j] in [s["shard_id"] for s in jobs[j]["shards"]]
                       for j in rows)
        deadline = time.time() + 60.0
        while not both_ready():
            self.assertLess(time.time(), deadline, "the writers did not end")
            self.tick()
            time.sleep(0.05)
        self.c.load["m3"] = _metrics(8.0, 40.0)
        self.c.tick_workers()  # m3 has room again
        self.tick()
        self.assertEqual({j: self.row(self.store.get_job(j), rows[j])["state"] for j in rows},
                         {"ja": "running", "jb": "running"})  # at once, on the submitting machine
        jobs = {j: self.run_job(j) for j in rows}
        applied = {j: self.row(jobs[j], "W")["result"]["apply"] for j in rows}
        self.assertEqual(sorted(a["state"] for a in applied.values()), ["applied", "kept"], json.dumps(applied))
        [won] = [j for j, a in applied.items() if a["state"] == "applied"]
        [lost] = [j for j, a in applied.items() if a["state"] == "kept"]
        self.assertEqual(applied[lost]["clashes"], ["res/new.txt"])  # the clash is named
        self.assertIn(f"kept: clash in res/new.txt (queue apply {lost} --shard W)", "\n".join(results.summaries(jobs[lost])))
        tag, other = won[1], lost[1]
        # The applied result is whole; nothing of the kept one was written.
        self.assertEqual((self.ws / "res" / "new.txt").read_text(), f"new from job {tag}")
        self.assertEqual((self.ws / "res" / f"only-{tag}.txt").read_text(), f"only job {tag}")
        self.assertFalse((self.ws / "res" / f"only-{other}.txt").exists())
        self.assertEqual(sorted(p.name for p in (self.ws / "res").iterdir() if ".queue" in p.name), [])


if __name__ == "__main__":
    unittest.main()
