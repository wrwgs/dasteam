"""Archive transfer end to end (docs/queue.md, "Archive transfer"): a dispatcher and a worker
(`mac2`, host trees) on temporary stores, a shared directory and a Git workspace. The build B runs
on mac2 in its copy of the workspace; a writing task W of the job stays home and needs B's outputs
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
from dasteam.queue.scheduler import LOCAL_HOST
from dasteam.queue.worker import WORKER_STALE_S, QueueWorker, worker_state_key
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.util import now_ts

from test_archive import zstd_on_path
from test_host_trees import BUILD, TempDirCase, _metrics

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
        # One core here, sixteen on mac2: B goes to mac2.
        self.qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4, cpu_limit_cores=1.0,
                                remote_dir=str(self.remote), archive_transfer=True)
        self.cfg.queues["default"] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        self.worker = QueueWorker(
            self.store, self.cfg, name="mac2", queue_name="default", accepts={"task"},
            qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, remote_dir=str(self.remote)),
            containment=PosixPgidBackend(), work_home=self.tmp / "home2", host_trees=self.tmp / "trees",
            mirror_root=str(self.tmp / "mirror"),
        )

    def tearDown(self) -> None:
        if self.worker._trash_thread is not None:
            self.worker._trash_thread.join(30.0)
        self.worker._release_lock()
        self.disp._release_lock()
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
                # It writes into the workspace: it runs home, and needs B's outputs there.
                {"id": "W", "kind": "task", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 30, "outputs": ["result"],
                 "cmd": [sys.executable, "-c", READ]},
            ],
        }
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.qcfg, cpu_limit_cores=None))
        self.store.submit_job(job_id="j-at", queue_name="default", who="alice", team="default", prio="medium",
                              label="archive", manifest=manifest)

    def tick_until(self, cond, what: str, timeout: float = 60.0) -> dict:
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.disp.tick()
            self.worker.tick()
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
        self.assertIn(str(self.tmp / "trees"), (self.ws / "result").read_text())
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
        self.assertEqual([(e["shard"], e["state"]) for e in miss], [(f"B@{LOCAL_HOST}", "skipped")])

    def test_a_pack_on_a_worker_that_goes_offline_builds_instead(self) -> None:
        # mac2 built B and is asked to pack it, then goes offline (its state stale, no more ticks)
        # before the pack starts: its outputs went with it, so the pack ends and the fetch waiting
        # for it is built at home.
        def until(cond, what: str, worker: bool) -> dict:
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

        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit()
            job = until(lambda j: self.row(j, "B")["state"] == "done", "B", worker=True)
            self.assertIn(self.row(job, "B#pack@mac2")["state"], ("pending", "ready"))  # asked, not started
            with self.store._tx(write=True) as conn:
                conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                             (now_ts() - (WORKER_STALE_S + 10.0), "default", worker_state_key("mac2")))
            job = until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job", worker=False)
        self.assertEqual(job["state"], "done")
        self.assertEqual(self.row(job, "B#pack@mac2")["state"], "cancelled")
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertEqual(rows[("B", LOCAL_HOST)]["state"], "done")
        self.assertNotIn(("B", "mac2"), rows)  # its outputs went with it
        self.assertEqual((self.ws / "result").read_text(), f"built from v1 in {self.ws / 'pkg'}")
        self.assertFalse(list(self.remote.glob("archives/*.tar.zst")))


class TestSchema46(TempDirCase):
    def test_upgrade_from_43_adds_how_and_from_what_outputs_came(self) -> None:
        cfg = load_config(home=self.tmp / "home43")
        LocalStore(cfg).close()
        conn = sqlite3.connect(cfg.db_path)
        conn.execute("ALTER TABLE build_hosts DROP COLUMN via")
        conn.execute("ALTER TABLE build_hosts DROP COLUMN source")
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
