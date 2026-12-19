"""Archive transfer end to end (docs/queue.md, "Archive transfer"): a dispatcher, the
coordinator's build server and a second one (`mac2`, whose machine names its ssh address), each
with its own checkouts, no directory shared between them, and a Git workspace. The build B runs on
mac2 in a checkout of the job's commit; a task W of the job runs only on the coordinator and needs
B's outputs there, which come as the archive mac2 packs and keeps, fetched from mac2 over
(stand-in) ssh, not by building B again."""

from __future__ import annotations

import dataclasses
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import archive
from dasteam.queue.archive import output_bytes
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import TERMINAL_SHARD_STATES, archive_row_spec
from dasteam.queue.worker import WORKER_STALE_S, worker_state_key
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.util import now_ts

from cluster import Cluster
from test_archive import ssh_on_path, zstd_on_path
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


COORDINATOR = "coordinator"  # the coordinator's build server (`Cluster`)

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
        (self.ws / ".gitignore").write_text("out/\n")
        _git(self.ws, "init", "--quiet")
        _git(self.ws, "add", ".")
        _git(self.ws, "commit", "--quiet", "-m", "source")
        # Dirty: a tracked edit and an untracked file.
        (self.ws / "pkg/src.txt").write_text("v1")
        (self.ws / "notes.txt").write_text("untracked")
        self.zstd = zstd_on_path()
        self.zstd.__enter__()
        self.ssh = ssh_on_path()
        self.ssh.__enter__()
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.machine = dataclasses.replace(self.cfg.machine, exclusive=True)  # W's host (mac2's is not)
        # One core here, sixteen on mac2: B goes to mac2.
        self.qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4, cpu_limit_cores=1.0,
                                archive_transfer=True, git_root=str(self.git_root))
        self.cfg.queues["default"] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.tmp, lock=False)
        mac2 = worker_config(self.cfg, self.git_root)
        mac2 = dataclasses.replace(mac2, machine=dataclasses.replace(mac2.machine, ssh="mac2.test"))
        self.worker = self.c.add_worker(
            "mac2", cfg=mac2, qcfg=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
            work_home=self.tmp / "home2", checkouts_dir=self.tmp / "checkouts", mirror_root=str(self.tmp / "mirror"))
        self.c.load = {self.c.coordinator: _metrics(), "mac2": _metrics()}

    @property
    def disp(self) -> Dispatcher:
        return self.c.disp

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        self.ssh.__exit__(None, None, None)
        self.zstd.__exit__(None, None, None)
        super().tearDown()

    def submit(self) -> None:
        raw = {
            "workspace": str(self.ws),
            "shards": [
                # A build of 10 minutes by its declaration: fetching (a pack and a fetch of a few
                # bytes, `archive.first_estimate_s`) is sooner.
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "cwd": "pkg", "outputs": ["pkg/out"],
                 "cores": 4, "mem_gib": 0.5, "expected_s": 600, "long": "a test build"},
                # Exclusive: it runs only on the coordinator, whose machine allows it, and needs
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
        with mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit()
            self.tick_until(lambda j: self.row(j, "B")["state"] == "done", "B")
            if between is not None:
                between()
            return self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")

    def test_a_dirty_workspace_ships_its_outputs(self) -> None:
        job = self.run_job()
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        b = self.row(job, "B")
        self.assertEqual(b["tree"], "host")  # built on mac2, in its copy
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertEqual(rows[("B", COORDINATOR)]["via"], "fetch:mac2")
        self.assertEqual(rows[("B", COORDINATOR)]["state"], "done")
        self.assertEqual(rows[("B", COORDINATOR)]["source"], rows[("B", "mac2")]["source"])
        self.assertIsNotNone(rows[("B", "mac2")]["source"])
        # The bytes of the outputs B made on mac2, recorded at its end, and carried by the pack
        # and fetch rows: their first estimates.
        made = len((self.ws / "result").read_bytes())
        self.assertEqual(rows[("B", "mac2")]["out_bytes"], made)
        self.assertEqual((self.row(job, "B#pack@mac2")["archive_bytes"], self.row(job, f"B@{COORDINATOR}")["archive_bytes"]),
                         (made, made))
        # W read mac2's outputs, fetched to the coordinator: B never ran there.
        self.assertIn("built from v1 in ", (self.ws / "result").read_text())
        self.assertIn(str(self.tmp / "checkouts"), (self.ws / "result").read_text())
        self.assertEqual((self.row(job, "B#pack@mac2")["state"], self.row(job, f"B@{COORDINATOR}")["state"]),
                         ("done", "done"))
        self.assertIn("fetched", Path(self.row(job, f"B@{COORDINATOR}")["log_path"]).read_text())
        ev = [e["ev"] for e in self.events()]
        self.assertIn("archive_pack", ev)
        self.assertNotIn("archive_miss", ev)
        # The archive is on mac2's own disk, and nowhere else.
        self.assertEqual(len(list((self.tmp / "checkouts" / ".archives").glob("*.tar.zst"))), 1)
        self.assertEqual(sorted(p.name for p in self.tmp.rglob("*.tar.zst")),
                         [p.name for p in (self.tmp / "checkouts" / ".archives").glob("*.tar.zst")])
        # mac2's worker keeps it under its own cap: at none, it goes once no row uses it.
        self.worker.qcfg = dataclasses.replace(self.worker.qcfg, archive_cache_gib=0.0)
        self.worker._archives_evicted_at = 0.0
        self.c.tick()
        self.assertFalse(list(self.tmp.rglob("*.tar.zst")))

    def test_a_server_whose_machine_names_no_address_is_fetched_from_by_none(self) -> None:
        # Without `[machine] ssh` no other server can reach mac2's archives: B is built again on
        # the coordinator, and mac2 packs nothing.
        self.worker.config = dataclasses.replace(
            self.worker.config, machine=dataclasses.replace(self.worker.config.machine, ssh=None))
        job = self.run_job()
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertNotIn("B#pack@mac2", [s["shard_id"] for s in job["shards"]])
        self.assert_built_on_the_coordinator()
        self.assertFalse(list(self.tmp.rglob("*.tar.zst")))

    def test_a_pack_that_fails_builds_instead(self) -> None:
        # mac2's archive directory cannot be made (a file is in its place): the pack fails, the
        # fetch waiting for it does not run, and B is built on the coordinator.
        (self.tmp / "checkouts").mkdir(parents=True, exist_ok=True)
        (self.tmp / "checkouts" / ".archives").write_text("not a directory")
        job = self.run_job()
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertEqual(self.row(job, "B#pack@mac2")["state"], "failed")
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertEqual((rows[("B", COORDINATOR)]["via"], rows[("B", COORDINATOR)]["state"]), (None, "done"))
        self.assert_built_on_the_coordinator()
        miss = [e for e in self.events() if e["ev"] == "archive_miss"]
        self.assertEqual([(e["shard"], e["state"], e["reason"]) for e in miss],
                         [(f"B@{COORDINATOR}", "skipped", "the pack on mac2 failed")])

    def until(self, cond, what: str, worker: bool) -> dict:
        """Tick the dispatcher and the coordinator until `cond` holds of the job, mac2 after them
        when `worker` (so that what the dispatcher started this tick has not started on mac2)."""
        deadline = time.time() + 60.0
        home = self.c.workers[COORDINATOR]
        while time.time() < deadline:
            self.disp.tick()
            with mock.patch.object(home.sampler, "sample", return_value=_metrics()):
                home.tick()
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
        with mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit()
            self.until(cond, what, worker=True)
            with self.store._tx(write=True) as conn:
                conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                             (now_ts() - (WORKER_STALE_S + 10.0), "default", worker_state_key("mac2")))
            return self.until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job", worker=False)

    def assert_built_on_the_coordinator(self) -> None:
        """W's result, applied to the workspace, read B's outputs as the coordinator built them in
        its checkout."""
        text = (self.ws / "result").read_text()
        self.assertTrue(text.startswith("built from v1 in "), text)
        self.assertIn(str(self.tmp / COORDINATOR / "checkouts"), text)

    def assert_built_home_after_loss(self, job: dict) -> None:
        """mac2's outputs went with it: B is built on the coordinator (a build, not a fetch, in the record and
        in an `archive_miss` event with that reason), W reads the home build, and no archive is made."""
        self.assertEqual(job["state"], "done")
        self.assertFalse([s["shard_id"] for s in job["shards"] if s["state"] not in TERMINAL_SHARD_STATES])
        rows = {(r["build_id"], r["host"]): r for r in job["build_hosts"]}
        self.assertEqual((rows[("B", COORDINATOR)]["state"], rows[("B", COORDINATOR)]["via"]), ("done", None))
        self.assertNotIn(("B", "mac2"), rows)
        self.assert_built_on_the_coordinator()
        self.assertFalse(list(self.tmp.rglob("*.tar.zst")))
        miss = [e for e in self.events() if e["ev"] == "archive_miss"]
        self.assertEqual([(e["shard"], e["state"], e["reason"]) for e in miss],
                         [(f"B@{COORDINATOR}", "skipped", "the outputs on mac2 were lost")])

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
                {"build_id": "B", "host": "mac3", "state": "pending", "run": "B@mac3", "via": "fetch:mac2"}])
            rows = {r["host"]: r for r in store.get_job("j1")["build_hosts"]}
            self.assertEqual((rows["mac2"]["via"], rows["mac2"]["source"]), (None, "t1"))
            self.assertEqual((rows["mac3"]["via"], rows["mac3"]["source"]), ("fetch:mac2", None))
            store.update_job_state(job_id="j1", instances=[{"shard_id": "B#pack@mac2", "instance_of": "B"}],
                                   shards=[{"shard_id": "B#pack@mac2", "state": "ready", "archive_source": "t1"}])
            pack = next(s for s in store.get_job("j1")["shards"] if s["shard_id"] == "B#pack@mac2")
            self.assertEqual((pack["state"], pack["archive_source"]), ("ready", "t1"))
        finally:
            store.close()


class TestFirstEstimate(unittest.TestCase):
    def test_a_first_pack_and_fetch_are_estimated_from_their_outputs_bytes(self) -> None:
        specs = {"B": {"id": "B", "kind": "build", "cmd": ["make"], "cwd": "/ws", "writes": ["/ws/out"]}}
        roots = {"self": "/ws"}
        for got, rate in ((archive_row_spec(specs, "B", "m2", "m2", roots, "t", out_bytes=9_280_000_000), 13.0),
                          (archive_row_spec(specs, "B", "m1", "m2", roots, "t", out_bytes=9_280_000_000), 7.5)):
            self.assertAlmostEqual(got["expected_s"], 1.0 + rate)
        small = archive_row_spec(specs, "B", "m2", "m2", roots, "t", out_bytes=1_000)
        self.assertLess(small["expected_s"], 1.01)
        # Outputs of unknown size count as the measured build's.
        self.assertAlmostEqual(archive_row_spec(specs, "B", "m2", "m2", roots, "t")["expected_s"], 14.0)

    def test_the_bytes_of_outputs_are_their_files(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            out = Path(d, "out")
            (out / "a").mkdir(parents=True)
            (out / "a/x").write_bytes(b"12345")
            (out / "y").write_bytes(b"123")
            os.symlink("/nowhere", out / "link")
            Path(d, "f").write_bytes(b"1")
            self.assertEqual(output_bytes([str(out), str(Path(d, "f")), str(Path(d, "missing"))]),
                             9 + len("/nowhere"))


class TestSchema49(TempDirCase):
    def test_upgrade_from_48_adds_the_bytes_of_outputs(self) -> None:
        cfg = load_config(home=self.tmp / "home48")
        LocalStore(cfg).close()
        conn = sqlite3.connect(cfg.db_path)
        conn.execute("ALTER TABLE build_hosts DROP COLUMN out_bytes")
        conn.execute("ALTER TABLE shards DROP COLUMN archive_bytes")
        conn.execute("PRAGMA user_version = 48")
        conn.commit()
        conn.close()
        store = LocalStore(cfg)  # migrates
        try:
            self.assertEqual(store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest={"workspace": "/w", "shards": [{"id": "B", "kind": "build", "cmd": "x"}]})
            store.update_job_state(job_id="j1", build_hosts=[
                {"build_id": "B", "host": "mac2", "state": "done", "run": "B", "source": "t1", "out_bytes": 42}],
                instances=[{"shard_id": "B#pack@mac2", "instance_of": "B"}],
                shards=[{"shard_id": "B#pack@mac2", "state": "ready", "archive_bytes": 42}])
            job = store.get_job("j1")
            self.assertEqual(job["build_hosts"][0]["out_bytes"], 42)
            self.assertEqual(next(s for s in job["shards"] if s["shard_id"] == "B#pack@mac2")["archive_bytes"], 42)
        finally:
            store.close()


class TestNeedsZstd(TempDirCase):
    def test_the_dispatcher_does_not_start_without_zstd_and_names_it(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        cfg.queues["default"] = QueueConfig(archive_transfer=True)
        store = LocalStore(cfg)
        try:
            with mock.patch("dasteam.queue.archive.shutil.which", return_value=None):
                with self.assertRaisesRegex(RuntimeError, "archive_transfer is on, but the zstd binary is not on PATH"):
                    Dispatcher(store, cfg, queue_name="default")
        finally:
            store.close()
