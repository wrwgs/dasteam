"""Placement is the queue's. Stage 1: the queue derives the host builds from the manifest (a build
run and writing only inside the workspace, whose ancestors are host builds; `per_host` is
ignored), and a test-only job (it names no build) gets a note at submit, the monitor's
`test_only_jobs` alert and its share on the dashboard and in `queue status`, keeping its
placement. Stage 2, off by default: with `test_only_home` a shard that reads home build output
(a test-only job's, or one after a build into the workspace that is not a host build) runs only
on the dispatcher host. Placement through the dispatcher's real ticks with a fake remote worker that has host
trees, under both positions of the switch."""

from __future__ import annotations

import contextlib
import io
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import TEST_ONLY_NOTE, validate_manifest
from dasteam.queue.scheduler import reads_home_build_output
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.tui.snapshot import collect as collect_snapshot
from dasteam.util import day_start, hour_of, now_ts
from test_instance_ticks import FakeTreeWorker

QUEUE = "default"
PASS = [sys.executable, "-c", "pass"]


def _metrics(headroom_gib: float) -> HostMetrics:
    return HostMetrics(
        cores_total=16, cores_effective=16.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=headroom_gib,
    )


# The dispatcher's host with room (0.3 GiB above its 1 GiB reserve) for the builds here (0.1 GiB)
# but not for the tasks (0.5 GiB): a task starts only on the worker, or not at all
TIGHT = _metrics(1.3)
ROOMY = _metrics(38.0)


class _Script(dict):
    """The fake worker's script: a shard it has no entry for runs until killed."""

    def __missing__(self, sid: str) -> list[tuple[int, dict | None]]:
        return [(0, None)] * 4


class _Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.home = self.root / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues[QUEUE] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()


class TestPlacement(_Case):
    def start(self, *, test_only_home: bool = False) -> None:
        """The dispatcher (`test_only_home` as given) and the worker mac2, online with host trees."""
        self.cfg.queues[QUEUE].test_only_home = test_only_home
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        self.addCleanup(self.disp._release_lock)
        self.worker = FakeTreeWorker(self.store, "mac2", _Script({"B@mac2": [(1, {})], "T": [(1, {})]}))
        self.worker.tick()

    def submit(self, shards: list[dict]) -> None:
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        queue_cfg=self.cfg.queue_config(QUEUE), check_paths=False)
        self.store.submit_job(job_id="j", queue_name=QUEUE, who="Hector", team="default", prio="medium",
                              label="j", manifest=manifest)

    def local_settled(self) -> bool:
        job = self.store.get_job("j")
        return all(self.disp._attempt_paths("j", s["shard_id"], int(s["attempts"]))[2].is_file()
                   for s in job["shards"]
                   if s["state"] == "running" and not str(s.get("attempt_host") or "").startswith(REMOTE_HOST_PREFIX))

    def ticks(self, n: int, metrics: HostMetrics, *, until_done: bool = False) -> dict:
        """`n` rounds of a dispatcher tick then a worker tick, each after the local shards have
        ended; with `until_done`, until the job ends instead."""
        for _ in range(n):
            deadline = time.time() + 30.0
            while not self.local_settled():
                self.assertLess(time.time(), deadline, "a local shard did not end")
                time.sleep(0.02)
            with mock.patch.object(self.disp.sampler, "sample", return_value=metrics):
                self.disp.tick()
            self.worker.tick()
            job = self.store.get_job("j")
            if until_done and job["state"] in ("done", "failed", "cancelled"):
                break
        return {s["shard_id"]: s for s in self.store.get_job("j")["shards"]}

    def assert_home(self, row: dict) -> None:
        self.assertEqual((row["state"], row["tree"]), ("done", "home"))
        self.assertFalse(str(row["attempt_host"]).startswith(REMOTE_HOST_PREFIX))

    def test_a_test_only_job_keeps_its_placement_with_test_only_home_off(self) -> None:
        """Stage 1 (the default): a test-only job may still run on the worker, in the workspace."""
        self.start()
        self.submit([{"id": "t", "cmd": PASS, "mem_gib": 0.5, "expected_s": 30}])
        rows = self.ticks(4, TIGHT)
        self.assertEqual(self.worker.started, ["t"])
        self.assertEqual((rows["t"]["tree"], rows["t"]["attempt_host"]), ("home", f"{REMOTE_HOST_PREFIX}mac2"))

    def test_a_test_only_job_runs_only_at_home_with_test_only_home_on(self) -> None:
        """Stage 2: the worker has room, but the job names no build for it."""
        self.start(test_only_home=True)
        self.submit([{"id": "t", "cmd": PASS, "mem_gib": 0.5, "expected_s": 30}])
        rows = self.ticks(4, TIGHT)
        self.assertEqual(self.worker.started, [])
        self.assertEqual(rows["t"]["state"], "ready")
        rows = self.ticks(40, ROOMY, until_done=True)
        self.assert_home(rows["t"])
        self.assertEqual(self.worker.started, [])

    # G builds into the workspace but runs outside it, so it is no host build: U reads its output,
    # which exists only at home
    def home_built(self) -> list[dict]:
        return [{"id": "G", "kind": "build", "cmd": PASS, "cwd": str(self.root), "outputs": [str(self.ws / "gen")],
                 "mem_gib": 0.1, "expected_s": 30},
                {"id": "U", "cmd": PASS, "after": ["G"], "mem_gib": 0.5, "expected_s": 30}]

    def test_a_task_after_a_home_only_build_keeps_its_placement_with_test_only_home_off(self) -> None:
        self.start()
        self.submit(self.home_built())
        rows = self.ticks(6, TIGHT)
        self.assertEqual(self.worker.started, ["U"])
        self.assertEqual((rows["U"]["tree"], rows["U"]["attempt_host"]), ("home", f"{REMOTE_HOST_PREFIX}mac2"))

    def test_a_task_after_a_home_only_build_runs_only_at_home_with_test_only_home_on(self) -> None:
        self.start(test_only_home=True)
        self.submit(self.home_built())
        rows = self.ticks(6, TIGHT)
        self.assertEqual(self.worker.started, [])
        self.assertEqual((rows["G"]["state"], rows["U"]["state"]), ("done", "ready"))
        rows = self.ticks(40, ROOMY, until_done=True)
        self.assert_home(rows["U"])
        self.assertEqual(self.worker.started, [])

    def test_a_reader_listed_before_its_home_only_build(self) -> None:
        """A stored manifest whose list names U before G (its `after` order is what counts):
        under `test_only_home` the tick decides U from its ancestors and keeps it home."""
        self.start(test_only_home=True)
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": self.home_built()}, base_dir=self.ws,
                                        queue_cfg=self.cfg.queue_config(QUEUE), check_paths=False)
        manifest["shards"].reverse()
        self.assertEqual([s["id"] for s in manifest["shards"]], ["U", "G"])
        self.assertEqual(reads_home_build_output(manifest), frozenset({"U"}))
        self.store.submit_job(job_id="j", queue_name=QUEUE, who="Hector", team="default", prio="medium",
                              label="j", manifest=manifest)
        rows = self.ticks(6, TIGHT)
        self.assertEqual(self.worker.started, [])
        self.assertEqual((rows["G"]["state"], rows["U"]["state"]), ("done", "ready"))
        rows = self.ticks(40, ROOMY, until_done=True)
        self.assert_home(rows["U"])

    def test_test_only_home_leaves_a_job_with_a_build_alone(self) -> None:
        """Stage 2 concerns test-only jobs only: a job with a host build runs its task in mac2's tree."""
        self.start(test_only_home=True)
        self.submit([{"id": "B", "kind": "build", "cmd": PASS, "outputs": ["out"], "mem_gib": 0.1, "expected_s": 30},
                     {"id": "T", "cmd": PASS, "after": ["B"], "mem_gib": 0.5, "expected_s": 30}])
        rows = self.ticks(6, TIGHT)
        self.assertEqual(self.worker.started, ["B@mac2", "T"])
        self.assertEqual(rows["T"]["tree"], "host")

    def test_the_queue_derives_a_host_build_without_a_flag(self) -> None:
        self.start()
        self.submit([{"id": "B", "kind": "build", "cmd": PASS, "outputs": ["out"], "mem_gib": 0.1, "expected_s": 30},
                     {"id": "T", "cmd": PASS, "after": ["B"], "mem_gib": 0.5, "expected_s": 30}])
        rows = self.ticks(6, TIGHT)
        self.assertEqual(self.worker.started, ["B@mac2", "T"])
        self.assertEqual((rows["B@mac2"]["state"], rows["T"]["tree"]), ("done", "host"))

    def test_a_build_writing_outside_stays_home_and_its_user_may_use_a_host_tree(self) -> None:
        """R writes outside the workspace (a target directory elsewhere): it runs only at home and
        gets no instance; T, which uses R and the host build B, runs in mac2's tree, reading R's
        outputs where they lie."""
        self.start()
        self.submit([{"id": "R", "kind": "build", "cmd": PASS, "outputs": [str(self.root / "target")],
                      "mem_gib": 0.1, "expected_s": 30},
                     {"id": "B", "kind": "build", "cmd": PASS, "outputs": ["out"], "mem_gib": 0.1, "expected_s": 30},
                     {"id": "T", "cmd": PASS, "after": ["R", "B"], "mem_gib": 0.5, "expected_s": 30}])
        rows = self.ticks(6, TIGHT)
        self.assertEqual(self.worker.started, ["B@mac2", "T"])
        self.assertNotIn("R@mac2", rows)
        self.assert_home(rows["R"])
        self.assertEqual((rows["T"]["tree"], rows["T"]["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}mac2"))


class TestSchema(_Case):
    def test_upgrade_from_26_adds_job_submits(self) -> None:
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("DROP TABLE job_submits")
        conn.execute("PRAGMA user_version = 26")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)  # migrates
        self.assertEqual((SCHEMA_VERSION, self.store.query_sql("PRAGMA user_version")[0]["user_version"]), (27, 27))
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": [{"id": "t", "cmd": ["true"]}]},
                                        base_dir=self.ws, check_paths=False)
        self.store.submit_job(job_id="j1", queue_name=QUEUE, who="Hector", team="t", prio="medium", label="x",
                              manifest=manifest)
        # A manifest that does not record it (stored before) adds no row
        self.store.submit_job(job_id="j0", queue_name=QUEUE, who="Hector", team="t", prio="medium", label="x",
                              manifest={"workspace": "/w", "shards": [{"id": "t", "cmd": "x"}]})
        rows = self.store.jobs_since(0.0)
        self.assertEqual([(r["id"], r["who"], r["team"], r["test_only"]) for r in rows], [("j1", "Hector", "t", 1)])


class TestSwitch(unittest.TestCase):
    def test_test_only_home_is_off_unless_configured(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            self.assertFalse(load_config(home=home).queue_config(QUEUE).test_only_home)
            (home / "config.toml").write_text("[queues.default]\ntest_only_home = true\n")
            self.assertTrue(load_config(home=home).queue_config(QUEUE).test_only_home)
            (home / "config.toml").write_text('[queues.default]\ntest_only_home = "yes"\n')
            with self.assertRaisesRegex(ValueError, "test_only_home must be true or false"):
                load_config(home=home)


class TestSubmitNote(_Case):
    def q(self, *argv: str) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), "submit", "--who", "Hector", "--no-notify", *argv])
        return rc, err.getvalue()

    def test_a_test_only_job_gets_one_line(self) -> None:
        rc, err = self.q("--no-writes", "--cwd", str(self.ws), "--", "true")
        self.assertEqual((rc, err.count(f"queue: {TEST_ONLY_NOTE}\n")), (0, 1), err)
        path = self.root / "m.json"
        path.write_text('{"shards": [{"id": "b", "kind": "build", "cmd": ["true"], "outputs": ["out"]},'
                        ' {"id": "t", "cmd": ["true"], "after": ["b"]}]}')
        rc, err = self.q("-m", str(path))
        self.assertEqual(rc, 0, err)
        self.assertNotIn(TEST_ONLY_NOTE, err)


class TestMonitorAndDashboard(_Case):
    def setUp(self) -> None:
        super().setUp()
        self.store.create_topic("t")
        self.store.join_session(session_id="m", agent="Priam", topics=["t"], role="manager")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="testing")
        self.cfg.monitor["disk_alert_gib"] = 0

    def submit(self, job_id: str, who: str, *, build: bool) -> None:
        shards: list[dict[str, Any]] = [{"id": "t", "cmd": ["true"]}]
        if build:
            shards = [{"id": "b", "kind": "build", "cmd": ["true"], "outputs": ["out"]}, {**shards[0], "after": ["b"]}]
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        check_paths=False)
        self.store.submit_job(job_id=job_id, queue_name=QUEUE, who=who, team="t", prio="medium", label=job_id,
                              manifest=manifest)

    def alerts(self, *, open_only: bool = True) -> list[dict]:
        return [a for a in self.store.list_alerts(open_only=open_only) if a["kind"] == "test_only_jobs"]

    def test_one_alert_per_member_and_day_naming_the_jobs(self) -> None:
        self.submit("j-1", "Hector", build=False)
        self.submit("j-2", "Hector", build=False)
        self.submit("j-3", "Hector", build=True)
        self.submit("j-4", "Priam", build=True)
        mon = TeamMonitor(self.store, self.cfg, manager="Priam", topic="t", mem_alert_gib=0.0)
        mon.check_once()
        [alert] = self.alerts()
        day, _ = day_start(now_ts(), self.cfg.timezone)
        self.assertEqual((alert["dedup_key"], alert["owner"], alert["topic"]), (f"test_only_jobs:hector:{day}", "Hector", "t"))
        self.assertIn("Hector submitted 2 test-only jobs today (j-1, j-2)", alert["detail"])
        self.submit("j-5", "Hector", build=False)
        mon.check_once()
        self.assertEqual([a["id"] for a in self.alerts()], [alert["id"]])  # one a day
        # The next day the alert resolves; that day's jobs raise the next day's alert
        later = now_ts() + 86400.0
        with mock.patch("dasteam.daemon.monitor.now_ts", return_value=later):
            mon.check_once()
        self.assertEqual(self.alerts(), [])

    def test_queue_status_shows_todays_share_by_hour(self) -> None:
        self.submit("j-1", "Hector", build=False)
        self.submit("j-2", "Hector", build=True)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = queue_cli(["--home", str(self.home), "status"])
        hour = hour_of(self.store.jobs_since(0.0)[0]["created_at"], self.cfg.timezone)
        day, _ = day_start(now_ts(), self.cfg.timezone)
        self.assertEqual((rc, out.getvalue()), (0, f"test-only jobs (they name no build) on {day}, by hour of submission:\n"
                                                   f"  {hour:02d}  1/2 (50%)\n  day 1/2 (50%)\n"))

    def test_the_dashboard_shows_the_last_hours_share(self) -> None:
        self.submit("j-1", "Hector", build=False)
        self.submit("j-2", "Hector", build=True)
        self.submit("j-3", "Priam", build=True)
        sampler = mock.Mock()
        sampler.sample.return_value = ROOMY
        snap = collect_snapshot(self.store, self.cfg, sampler, queue_name=QUEUE)
        self.assertEqual(snap["queue"]["test_only"], {"window_s": 3600.0, "jobs": 3, "test_only": 1})


if __name__ == "__main__":
    unittest.main()
