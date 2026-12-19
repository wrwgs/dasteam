"""Archive transfer end to end (docs/queue.md, "Archive transfer"): a dispatcher and a worker
(`mac2`, with checkouts) on temporary stores, a shared directory and a Git workspace. The build B
runs on mac2 in a checkout of the job's commit; a writing task W of the job stays home and needs B's outputs
there, which come as the archive mac2 packs, not by building B again, when the home workspace,
dirty as it is, holds the same sources; when one source file differs, B is built at home, also
when that file is outside B's directory (in a path dependency of it)."""

from __future__ import annotations

import dataclasses
import json
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue import archive
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import LOCAL_HOST, TERMINAL_SHARD_STATES
from dasteam.queue.worker import WORKER_STALE_S, worker_state_key
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.util import now_ts

from cluster import Cluster
from test_archive import zstd_on_path
from test_git_source import submit_commit, worker_config
from test_host_trees import TempDirCase, _metrics

BUILD = (
    "import os, pathlib\n"
    "pathlib.Path('out').mkdir(exist_ok=True)\n"
    "pathlib.Path('out/x').write_text('built from ' + open('src.txt').read() + ' in ' + os.getcwd())\n"
)

READ = (
    "import pathlib, sys\n"
    "pathlib.Path('result').write_text(open('pkg/out/x').read())\n"
)


def _git(ws: Path, *args: str) -> None:
    subprocess.check_output(["git", "-C", str(ws), "-c", "user.name=Queue Test", "-c", "user.email=q@example.com",
                             "-c", "commit.gpgsign=false", *args], stderr=subprocess.STDOUT)


class TestArchiveTransfer(TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        self.ws.mkdir()
        self.git_root = self.tmp / "git"
        # B builds in pkg/; dep/ stands for a path dependency it reads (as verex-move reads verex-ir).
        (self.ws / "pkg").mkdir()
        (self.ws / "dep").mkdir()
        (self.ws / "pkg/src.txt").write_text("v0")
        (self.ws / "dep/lib.txt").write_text("lib")
        (self.ws / ".gitignore").write_text("out/\nresult\n")
        _git(self.ws, "init", "--quiet")
        _git(self.ws, "add", ".")
        _git(self.ws, "commit", "--quiet", "-m", "source")
        # Dirty: a tracked edit and an untracked file.
        (self.ws / "pkg/src.txt").write_text("v1")
        (self.ws / "notes.txt").write_text("untracked")
        self.remote = self.tmp / "remote"
        self.zstd = zstd_on_path()
        self.zstd.__enter__()
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.machine = dataclasses.replace(self.cfg.machine, exclusive=True)  # W's host (mac2's is not)
        # One core here, sixteen on mac2: B goes to mac2.
        self.qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4, cpu_limit_cores=1.0,
                                remote_dir=str(self.remote), archive_transfer=True)
        self.cfg.queues["default"] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.tmp, lock=False)
        self.worker = self.c.add_worker(
            "mac2", cfg=worker_config(self.cfg, self.git_root),
            qcfg=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, remote_dir=str(self.remote)),
            work_home=self.tmp / "home2", checkouts_dir=self.tmp / "checkouts", mirror_root=str(self.tmp / "mirror"))
        self.c.load = {self.c.coordinator: _metrics(), "mac2": _metrics()}

    @property
    def disp(self) -> Dispatcher:
        return self.c.disp

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        self.zstd.__exit__(None, None, None)
        super().tearDown()

    def submit(self) -> None:
        raw = {
            "workspace": str(self.ws),
            "shards": [
                # A build of 10 minutes by its declaration: fetching (60 + 30 s) is sooner.
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "cwd": "pkg", "outputs": ["pkg/out"],
                 "cores": 4, "mem_gib": 0.5, "expected_s": 600, "long": "a test build"},
                # Exclusive: it runs only on the dispatcher's host, whose machine allows it, and needs
                # B's outputs there.
                {"id": "W", "kind": "task", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 30, "outputs": ["result"],
                 "pools": {"exclusive": 1},
                 "cmd": [sys.executable, "-c", READ]},
            ],
        }
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.qcfg, cpu_limit_cores=None))
        submit_commit(self.store, self.git_root, manifest, job_id="j-at", queue_name="default", who="alice",
                      team="default", prio="medium", label="archive")

    def tick_until(self, cond, what: str, timeout: float = 60.0) -> dict:
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.c.tick()
            job = self.store.get_job("j-at")
            if cond(job):
                return job
            time.sleep(0.05)
        self.fail(f"timed out waiting for {what}: {json.dumps(self.store.get_job('j-at')['shards'])}")

    @staticmethod
    def row(job: dict, sid: str) -> dict:
        return next(s for s in job["shards"] if s["shard_id"] == sid)

    def events(self) -> list[dict]:
        return [json.loads(ln) for ln in self.disp.events.path.read_text().splitlines()]

    def run_job(self, between=None) -> dict:
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit()
            self.tick_until(lambda j: self.row(j, "B")["state"] == "done", "B")
            if between is not None:
                between()
            return self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")

    def test_a_dirty_workspace_ships_its_outputs(self) -> None:
        job = self.run_job()
        self.assertEqual(job["state"], "done")
        b = self.row(job, "B")
        self.assertEqual(b["tree"], "host")  # built on mac2, in its copy
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertEqual(rows[("B", LOCAL_HOST)]["via"], "fetch:mac2")
        self.assertEqual(rows[("B", LOCAL_HOST)]["state"], "done")
        self.assertEqual(rows[("B", LOCAL_HOST)]["source"], rows[("B", "mac2")]["source"])
        self.assertIsNotNone(rows[("B", "mac2")]["source"])
        # W read mac2's outputs, unpacked at home: B never ran here.
        self.assertIn("built from v1 in ", (self.ws / "result").read_text())
        self.assertIn(str(self.tmp / "checkouts"), (self.ws / "result").read_text())
        self.assertEqual((self.row(job, "B#pack@mac2")["state"], self.row(job, f"B@{LOCAL_HOST}")["state"]),
                         ("done", "done"))
        self.assertIn("unpacked", Path(self.row(job, f"B@{LOCAL_HOST}")["log_path"]).read_text())
        ev = [e["ev"] for e in self.events()]
        self.assertIn("archive_pack", ev)
        self.assertNotIn("archive_miss", ev)
        self.assertEqual(len(list((self.remote / "archives").glob("*.tar.zst"))), 1)

    def test_an_edit_in_a_path_dependency_builds_instead(self) -> None:
        # The edit is outside B's directory (pkg/), in dep/: B is built at home, not fetched.
        job = self.run_job(between=lambda: (self.ws / "dep/lib.txt").write_text("lib2"))
        self.assertEqual(job["state"], "done")
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertIsNone(rows[("B", LOCAL_HOST)]["via"])  # built here after the fetch refused
        self.assertEqual(rows[("B", LOCAL_HOST)]["state"], "done")
        self.assertEqual((self.ws / "result").read_text(), f"built from v1 in {self.ws / 'pkg'}")
        miss = [e for e in self.events() if e["ev"] == "archive_miss"]
        self.assertEqual([(e["shard"], e["exit"]) for e in miss], [(f"B@{LOCAL_HOST}", archive.ARCHIVE_MISS_EXIT)])

    def test_a_pack_that_fails_builds_instead(self) -> None:
        # The archive directory cannot be made (a file is in its place): the pack fails, the fetch
        # waiting for it does not run, and B is built at home.
        self.remote.mkdir()
        (self.remote / "archives").write_text("not a directory")
        job = self.run_job()
        self.assertEqual(job["state"], "done")
        self.assertEqual(self.row(job, "B#pack@mac2")["state"], "failed")
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertEqual((rows[("B", LOCAL_HOST)]["via"], rows[("B", LOCAL_HOST)]["state"]), (None, "done"))
        self.assertEqual((self.ws / "result").read_text(), f"built from v1 in {self.ws / 'pkg'}")
        miss = [e for e in self.events() if e["ev"] == "archive_miss"]
        self.assertEqual([(e["shard"], e["state"], e["reason"]) for e in miss],
                         [(f"B@{LOCAL_HOST}", "skipped", "the pack on mac2 failed")])

    def until(self, cond, what: str, worker: bool) -> dict:
        """Tick the dispatcher until `cond` holds of the job, the worker after it when `worker`
        (so that what the dispatcher started this tick has not started on the worker)."""
        deadline = time.time() + 60.0
        while time.time() < deadline:
            self.disp.tick()
            job = self.store.get_job("j-at")
            if cond(job):
                return job
            if worker:
                self.worker.tick()
            time.sleep(0.05)
        self.fail(f"timed out waiting for {what}: {json.dumps(self.store.get_job('j-at')['shards'])}")

    def offline_after(self, cond, what: str) -> dict:
        """Run the job until `cond`, then take mac2 offline (its state stale, no more ticks) and
        run the job to its end."""
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit()
            self.until(cond, what, worker=True)
            with self.store._tx(write=True) as conn:
                conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                             (now_ts() - (WORKER_STALE_S + 10.0), "default", worker_state_key("mac2")))
            return self.until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job", worker=False)

    def assert_built_home_after_loss(self, job: dict) -> None:
        """mac2's outputs went with it: B is built at home (a build, not a fetch, in the record and
        in an `archive_miss` event with that reason), W reads the home build, and no archive is made."""
        self.assertEqual(job["state"], "done")
        self.assertFalse([s["shard_id"] for s in job["shards"] if s["state"] not in TERMINAL_SHARD_STATES])
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertEqual((rows[("B", LOCAL_HOST)]["state"], rows[("B", LOCAL_HOST)]["via"]), ("done", None))
        self.assertNotIn(("B", "mac2"), rows)
        self.assertEqual((self.ws / "result").read_text(), f"built from v1 in {self.ws / 'pkg'}")
        self.assertFalse(list(self.remote.glob("archives/*.tar.zst")))
        miss = [e for e in self.events() if e["ev"] == "archive_miss"]
        self.assertEqual([(e["shard"], e["state"], e["reason"]) for e in miss],
                         [(f"B@{LOCAL_HOST}", "skipped", "the outputs on mac2 were lost")])

    def test_a_pack_on_a_worker_that_goes_offline_builds_instead(self) -> None:
        # mac2 built B and is asked to pack it, then goes offline before the pack starts.
        def asked(j: dict) -> bool:
            return self.row(j, "B")["state"] == "done" and any(
                s["shard_id"] == "B#pack@mac2" and s["state"] in ("pending", "ready") for s in j["shards"])

        job = self.offline_after(asked, "B done and its pack asked")
        self.assertEqual(self.row(job, "B#pack@mac2")["state"], "cancelled")
        self.assert_built_home_after_loss(job)

    def test_a_running_pack_on_a_worker_that_goes_offline_builds_instead(self) -> None:
        # The dispatcher has started B's pack on mac2 when mac2 goes offline (before it ticks
        # again: it never runs it): the pack ends as any shard of a lost worker, no tick fails.
        job = self.offline_after(lambda j: any(s["shard_id"] == "B#pack@mac2" and s["state"] == "running"
                                               for s in j["shards"]), "B's pack running on mac2")
        self.assertEqual(self.row(job, "B#pack@mac2")["state"], "failed")
        self.assertIn("lost", [e["ev"] for e in self.events() if e.get("shard") == "B#pack@mac2"])
        self.assert_built_home_after_loss(job)


class TestSchema46(TempDirCase):
    def test_upgrade_from_43_adds_how_and_from_what_outputs_came(self) -> None:
        cfg = load_config(home=self.tmp / "home43")
        LocalStore(cfg).close()
        conn = sqlite3.connect(cfg.db_path)
        conn.execute("ALTER TABLE build_hosts DROP COLUMN via")
        conn.execute("ALTER TABLE build_hosts DROP COLUMN source")
        conn.execute("ALTER TABLE shards DROP COLUMN archive_source")
        conn.execute("PRAGMA user_version = 43")
        conn.commit()
        conn.close()
        store = LocalStore(cfg)  # migrates
        try:
            self.assertEqual(store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest={"workspace": "/w", "shards": [{"id": "B", "kind": "build", "cmd": "x"}]})
            store.update_job_state(job_id="j1", build_hosts=[
                {"build_id": "B", "host": "mac2", "state": "done", "run": "B", "source": "t1"},
                {"build_id": "B", "host": LOCAL_HOST, "state": "pending", "run": "B@__local__", "via": "fetch:mac2"}])
            rows = {r["host"]: r for r in store.get_job("j1")["build_hosts"]}
            self.assertEqual((rows["mac2"]["via"], rows["mac2"]["source"]), (None, "t1"))
            self.assertEqual((rows[LOCAL_HOST]["via"], rows[LOCAL_HOST]["source"]), ("fetch:mac2", None))
            store.update_job_state(job_id="j1", instances=[{"shard_id": "B#pack@mac2", "instance_of": "B"}],
                                   shards=[{"shard_id": "B#pack@mac2", "state": "ready", "archive_source": "t1"}])
            pack = next(s for s in store.get_job("j1")["shards"] if s["shard_id"] == "B#pack@mac2")
            self.assertEqual((pack["state"], pack["archive_source"]), ("ready", "t1"))
        finally:
            store.close()


class TestNeedsZstd(TempDirCase):
    def test_the_dispatcher_does_not_start_without_zstd_and_names_it(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        cfg.queues["default"] = QueueConfig(remote_dir=str(self.tmp / "remote"), archive_transfer=True)
        store = LocalStore(cfg)
        try:
            with mock.patch("dasteam.queue.archive.shutil.which", return_value=None):
                with self.assertRaisesRegex(RuntimeError, "archive_transfer is on, but the zstd binary is not on PATH"):
                    Dispatcher(store, cfg, queue_name="default", containment=PosixPgidBackend())
        finally:
            store.close()
