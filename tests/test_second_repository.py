"""A job's second repository (`queue.toml` `[repositories]`): its checkout, as it is at submit,
becomes a commit of its own; a worker runs the job against a checkout of each commit, the
variable naming the second one; its contents are part of a build's source identity."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue import cli as queue_cli
from dasteam.queue import gittree, source
from dasteam.queue.checkouts import CheckoutPool
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.graph import QueueGraph
from dasteam.queue.scheduler import home_reasons
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from test_git_source import _git, _repo
from test_job_env import _events, _metrics

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

QUEUE_TOML = '[env]\noptional = ["PAIRED_ROOT"]\n[repositories]\npaired = { env = "PAIRED_ROOT" }\n'
# What the shard saw: the variable, the second repository's files, and its own working directory.
READ = ("import json, os, sys; p = os.environ.get('PAIRED_ROOT', ''); "
        "json.dump({'root': p, 'lib': open(os.path.join(p, 'lib.txt')).read(), "
        "'new': open(os.path.join(p, 'new.txt')).read()}, open(sys.argv[1], 'w'))")


class _Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.home = self.root / "home"
        self.git_root = self.root / "git"
        self.ws = _repo(self.root / "ws", {"queue.toml": QUEUE_TOML})
        # The second repository, dirty: a tracked change and an untracked file.
        self.paired = _repo(self.root / "paired", {"lib.txt": "committed", ".gitignore": "target/\n"})
        (self.paired / "lib.txt").write_text("dirty")
        (self.paired / "new.txt").write_text("untracked")
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            f"[machine]\nremote = \"{self.git_root}\"\n[queues.default]\ngit_root = \"{self.git_root}\"\n")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues["default"] = QueueConfig(name="default", mem_reserve_gib=1.0, mem_kill_gib=0.5,
                                                 max_starts_per_tick=4, git_root=str(self.git_root))
        self.store = LocalStore(self.cfg)
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_")) and k != "PAIRED_ROOT"}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def submit(self, paired: Path | str, shards: list[dict[str, Any]] | None = None) -> tuple[str, str]:
        """An ad hoc job (by default one shard that reads the second repository), submitted with
        `PAIRED_ROOT=paired`; its id and the submit's notes."""
        rc, out, err = self.try_submit(paired, shards)
        self.assertEqual(rc, 0, err)
        return out.split()[0], err

    def try_submit(self, paired: Path | str, shards: list[dict[str, Any]] | None = None) -> tuple[int, str, str]:
        shards = shards or [{"id": "read", "kind": "task", "after": [], "cores": 1, "expected_s": 5, "mem_gib": 0.5,
                             "cmd": [sys.executable, "-c", READ, str(self.root / "seen.json")]}]
        mf = self.root / "job.json"
        mf.write_text(json.dumps({"version": 2, "workspace": str(self.ws), "shards": shards}))
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"PAIRED_ROOT": str(paired)}), contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            rc = queue_cli.run_cli(["--home", str(self.home), "submit", "--who", "Alice", "--no-notify",
                                    "--manifest", str(mf)])
        return rc, out.getvalue(), err.getvalue()

    def job(self, jid: str) -> dict[str, Any]:
        job = self.store.get_job(jid)
        assert job is not None
        return job


class TestSubmit(_Case):
    def test_the_second_repository_is_a_commit_of_its_own_as_it_is_and_untouched(self) -> None:
        status = _git(self.paired, "status", "--porcelain")
        jid, notes = self.submit(self.paired)
        self.assertEqual(notes, "")
        src = self.job(jid)["manifest"]["source"]
        paired = src["repositories"]["paired"]
        self.assertEqual((paired["env"], paired["root"]), ("PAIRED_ROOT", str(self.paired)))
        self.assertNotEqual(paired["project"], src["project"])  # a repository of its own on the git server
        bare = source.bare_path(self.git_root, paired["project"])
        self.assertEqual(_git(bare, "rev-parse", f"refs/queue/repos/paired/{jid}").strip(), paired["commit"])
        self.assertEqual(_git(bare, "show", f"{paired['commit']}:lib.txt"), "dirty")
        self.assertEqual(_git(bare, "show", f"{paired['commit']}:new.txt"), "untracked")
        self.assertEqual(_git(self.paired, "status", "--porcelain"), status)  # its index and files as they were

    def test_its_ref_goes_with_the_jobs(self) -> None:
        jid, _ = self.submit(self.paired)
        paired = self.job(jid)["manifest"]["source"]["repositories"]["paired"]
        bare = source.bare_path(self.git_root, paired["project"])
        ref = f"refs/queue/repos/paired/{jid}"
        source.sweep(self.git_root, lambda j: j == jid, time.time())
        self.assertIn(ref, _git(bare, "for-each-ref", "--format=%(refname)"))
        source.sweep(self.git_root, lambda j: False, time.time())
        self.assertNotIn(ref, _git(bare, "for-each-ref", "--format=%(refname)"))

    def test_a_second_repository_inside_the_workspace_leaves_the_job_without_a_commit(self) -> None:
        jid, notes = self.submit(self.ws)
        self.assertNotIn("source", self.job(jid)["manifest"])
        self.assertIn("repository paired (PAIRED_ROOT=", notes)
        self.assertIn("it runs only on the dispatcher's host", notes)

    def test_a_write_or_a_cwd_outside_the_jobs_repositories_keeps_the_shard_home_with_a_note(self) -> None:
        cache = self.root / "cache"
        shard = {"kind": "task", "after": [], "cores": 1, "expected_s": 5, "cmd": ["true"]}
        jid, notes = self.submit(self.paired, [
            {**shard, "id": "w", "outputs": [str(cache)]}, {**shard, "id": "c", "cwd": str(self.root)},
            # In the second repository it is the job's.
            {**shard, "id": "in", "kind": "build", "cwd": str(self.paired), "outputs": [str(self.paired / "target")]}])
        job = self.job(jid)
        self.assertIn("source", job["manifest"])
        for sid, where in (("w", f"a write {cache}"), ("c", f"its working directory {self.root}")):
            self.assertIn(f"shard {sid} runs only on the dispatcher's host: {where} lies outside the job's "
                          "repositories", notes)
        self.assertIn("[machine] env", notes)
        self.assertNotIn("shard in ", notes)
        self.assertEqual(home_reasons(job), {"w": "outside", "c": "outside"})

    def test_a_queue_toml_naming_a_variable_it_does_not_declare_is_refused(self) -> None:
        (self.root / "bad.toml").write_text('[env]\noptional = ["A"]\n[repositories]\npaired = { env = "B" }\n')
        with self.assertRaisesRegex(UsageError, r"\[repositories\] paired names B, which \[env\] does not declare"):
            QueueGraph.load(self.root / "bad.toml")


class TestOnAWorker(_Case):
    def run_on_worker(self, shards: list[dict[str, Any]] | None = None, after_submit: Any = None) -> tuple[str, Path]:
        """Submit a job (`submit`) and run it to its end on an in-process worker; its id and the
        worker's checkouts directory."""
        disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        checkouts = self.root / "w" / "checkouts"
        worker = QueueWorker(self.store, self.cfg, name="w2", queue_name="default",
                             qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                             containment=PosixPgidBackend(), work_home=self.root / "w", checkouts_dir=checkouts)
        disp._acquire_lock()
        try:
            # The dispatcher's host under swap backpressure: the shards go to the worker.
            with mock.patch.object(disp.sampler, "sample", return_value=_metrics(swap_out_mib_s=8.0)), \
                    mock.patch.object(worker.sampler, "sample", return_value=_metrics()):
                worker.tick()
                jid, _ = self.submit(self.paired, shards)
                if after_submit is not None:
                    after_submit()
                deadline = time.time() + 60.0
                while self.job(jid)["state"] not in ("done", "failed"):
                    self.assertLess(time.time(), deadline, "the job did not end")
                    disp.tick()
                    worker.tick()
                    time.sleep(0.1)
        finally:
            for p in [*disp._runner_procs, *worker._runner_procs]:
                p.wait(timeout=30.0)
            disp._reap_runners()
            disp._release_lock()
        self.assertEqual(self.job(jid)["state"], "done")
        self.assertEqual({e.get("worker") for e in _events(disp, "end")}, {"w2"})
        return jid, checkouts

    def test_a_build_in_the_second_repository_runs_on_a_worker_and_a_later_shard_reads_its_output(self) -> None:
        # As a Cargo build of the paired repository and a shard that runs the binary it made.
        build = ("import os; d = os.path.join(os.environ['PAIRED_ROOT'], 'target', 'ci'); os.makedirs(d, exist_ok=True); "
                 "open(os.path.join(d, 'move'), 'w').write('built from ' + open('lib.txt').read())")
        use = ("import json, os, sys; p = os.path.join(os.environ['PAIRED_ROOT'], 'target', 'ci', 'move'); "
               "json.dump({'path': p, 'text': open(p).read()}, open(sys.argv[1], 'w'))")
        shards = [{"id": "B", "kind": "build", "after": [], "cores": 1, "expected_s": 5, "cwd": str(self.paired),
                   "outputs": [str(self.paired / "target")], "cmd": [sys.executable, "-c", build]},
                  {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "expected_s": 5,
                   "cmd": [sys.executable, "-c", use, str(self.root / "used.json")]}]
        _, checkouts = self.run_on_worker(shards)
        used = json.loads((self.root / "used.json").read_text())
        self.assertEqual(used["text"], "built from dirty")
        self.assertTrue(used["path"].startswith(str(checkouts) + "/"), used["path"])
        self.assertFalse((self.paired / "target").exists())  # the submitter's checkout is not written

    def test_the_job_runs_against_the_second_repositorys_state_at_submit_in_a_checkout_of_it(self) -> None:
        disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        checkouts = self.root / "w" / "checkouts"
        worker = QueueWorker(self.store, self.cfg, name="w2", queue_name="default",
                             qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                             containment=PosixPgidBackend(), work_home=self.root / "w", checkouts_dir=checkouts)
        disp._acquire_lock()
        try:
            # The dispatcher's host under swap backpressure: the shard goes to the worker.
            with mock.patch.object(disp.sampler, "sample", return_value=_metrics(swap_out_mib_s=8.0)), \
                    mock.patch.object(worker.sampler, "sample", return_value=_metrics()):
                worker.tick()
                jid, _ = self.submit(self.paired)
                (self.paired / "lib.txt").write_text("after submit")  # not what the job runs against
                deadline = time.time() + 60.0
                while self.job(jid)["state"] not in ("done", "failed"):
                    self.assertLess(time.time(), deadline, "the job did not end")
                    disp.tick()
                    worker.tick()
                    time.sleep(0.1)
        finally:
            for p in [*disp._runner_procs, *worker._runner_procs]:
                p.wait(timeout=30.0)
            disp._reap_runners()
            disp._release_lock()
        self.assertEqual(self.job(jid)["state"], "done")
        self.assertEqual({e.get("worker") for e in _events(disp, "end")}, {"w2"})
        seen = json.loads((self.root / "seen.json").read_text())
        self.assertEqual((seen["lib"], seen["new"]), ("dirty", "untracked"))
        self.assertTrue(seen["root"].startswith(str(checkouts) + "/"), seen["root"])
        paired = self.job(jid)["manifest"]["source"]["repositories"]["paired"]
        rows = CheckoutPool(checkouts, str(self.git_root), 4).rows()  # one checkout of each repository's
        self.assertEqual(sorted(r.get("project") for r in rows), sorted([paired["project"], self.job(jid)["manifest"]["source"]["project"]]))


class TestSourceIdentity(unittest.TestCase):
    def test_a_builds_identity_names_every_repositorys_tree_and_is_unknown_with_any_unknown(self) -> None:
        self.assertEqual(gittree.joined_identity("t0", {}), "t0")
        self.assertEqual(gittree.joined_identity("t0", {"b": "t2", "a": "t1"}), "t0 a:t1 b:t2")
        self.assertNotEqual(gittree.joined_identity("t0", {"a": "t1"}), gittree.joined_identity("t0", {"a": "t9"}))
        self.assertIsNone(gittree.joined_identity("t0", {"a": None}))
        self.assertIsNone(gittree.joined_identity(None, {"a": "t1"}))


if __name__ == "__main__":
    unittest.main()
