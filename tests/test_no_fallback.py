"""Test-only jobs (they name no build) made visible: a note at submit, the monitor's
`test_only_jobs` alert, the shares on the dashboard and in `queue status`, the `test_only_home`
switch's parsing, and schema 27 (`job_submits`). Their placement is in `test_job_placement`."""

from __future__ import annotations

import contextlib
import io
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.manifest import TEST_ONLY_NOTE, validate_manifest
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.tui.snapshot import collect as collect_snapshot
from dasteam.util import day_start, hour_of, now_ts

QUEUE = "default"


def _metrics(headroom_gib: float) -> HostMetrics:
    return HostMetrics(
        cores_total=16, cores_effective=16.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=headroom_gib,
    )


ROOMY = _metrics(38.0)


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


class TestSchema(_Case):
    def test_upgrade_from_26_adds_job_submits(self) -> None:
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("DROP TABLE job_submits")
        conn.execute("PRAGMA user_version = 26")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)  # migrates
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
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
