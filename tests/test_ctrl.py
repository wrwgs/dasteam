"""One monitor and one dispatcher: lock files naming their holder, and `dasteam_ctrl`."""

from __future__ import annotations

import importlib.util
import io
import os
import socket
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam import ctrl
from dasteam.config import load_config
from dasteam.platform import singleton
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import single_shard_manifest
from dasteam.store.db import LocalStore
os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


class TestSingleton(unittest.TestCase):
    def test_second_holder_refused_and_named(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "x.lock"
            self.assertIsNone(singleton.holder(path))
            fh = singleton.acquire(path)
            try:
                h = singleton.holder(path)
                self.assertEqual((h["host"], h["pid"]), (socket.gethostname(), os.getpid()))
                with self.assertRaises(singleton.AlreadyRunning) as cm:
                    singleton.acquire(path)
                self.assertIn(f"pid {os.getpid()} on {socket.gethostname()}", str(cm.exception))
            finally:
                singleton.release(fh)
            self.assertIsNone(singleton.holder(path))  # the file stays; no lock, no holder


class TestCtrl(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        self.env = mock.patch.dict(os.environ, {"DASTEAM_HOME": str(self.home), "DASTEAM_ALLOW_UNSAFE_FS": "1"})
        self.env.start()
        for var in ("DASTEAM_URL", "DASTEAM_TOKEN"):  # the store is this home, not an ambient daemon
            os.environ.pop(var, None)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)

    def tearDown(self) -> None:
        self.run_ctrl("down", "dispatcher", "--queue", "q")
        self.env.stop()
        self.tmp.cleanup()

    def run_ctrl(self, *argv: str) -> tuple[int, str]:
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            rc = ctrl.run_cli(list(argv))
        return rc, out.getvalue()

    def test_dispatcher_up_status_down(self) -> None:
        rc, out = self.run_ctrl("up", "dispatcher", "--queue", "q")
        self.assertEqual(rc, 0, out)
        self.assertIn("dispatcher: started, pid", out)
        rc, out = self.run_ctrl("up", "dispatcher", "--queue", "q")
        self.assertEqual(rc, 0)
        self.assertIn(f"on {socket.gethostname()} (here)", out)  # already running: not a second one
        rc, out = self.run_ctrl("restart", "dispatcher", "--queue", "q")
        self.assertEqual(rc, 0, out)
        self.assertIn("stopped pid", out)
        self.assertIn("started, pid", out)
        rc, out = self.run_ctrl("down", "dispatcher", "--queue", "q")
        self.assertEqual((rc, out.split(",")[0].split(" pid")[0]), (0, "dispatcher: stopped"))
        self.assertEqual(self.run_ctrl("status", "dispatcher", "--queue", "q"), (0, "dispatcher: not running\n"))

    def test_web_runs_by_default_unless_disabled(self) -> None:
        (self.home / "config.toml").write_text("[web]\nenabled = false\n", encoding="utf-8")
        rc, out = self.run_ctrl("up", "web")
        self.assertEqual(rc, 1)
        self.assertIn("enabled = false", out)
        self.assertEqual(self.run_ctrl("status")[1].count("\n"), 3)  # monitor, dispatcher, recovery: no web
        (self.home / "config.toml").write_text('[web]\nlisten = "127.0.0.1:0"\n', encoding="utf-8")
        rc, out = self.run_ctrl("up", "web")
        try:
            self.assertEqual(rc, 0, out)
            self.assertIn("web: started, pid", out)
            self.assertIn("web: running", self.run_ctrl("status")[1])
        finally:
            self.assertEqual(self.run_ctrl("down", "web")[0], 0)

    def test_trainer_runs_only_on_its_train_hosts(self) -> None:
        rc, out = self.run_ctrl("up", "trainer", "--queue", "q")
        self.assertEqual(rc, 1)
        self.assertIn(f"trainer: {socket.gethostname()} is not in train_hosts under [queues.q]", out)
        self.assertNotIn("trainer", self.run_ctrl("status", "--queue", "q")[1])  # unnamed: not on this host
        (self.home / "config.toml").write_text(f'[queues.q]\ntrain_hosts = ["{socket.gethostname()}"]\n', encoding="utf-8")
        c = ctrl.Ctrl(load_config(home=self.home, allow_unsafe_fs=True), "q")
        self.assertEqual(c.command("trainer")[-3:], ["--queue", "q", "train-serve"])
        self.assertEqual(c.lock_path("trainer"), self.home / "queue-q-train.lock")
        self.assertIn("trainer: not running", self.run_ctrl("status", "--queue", "q")[1])
        fh = singleton.acquire(c.lock_path("trainer"))  # as `queue train-serve` holds it
        try:
            self.assertIn(f"trainer: running, pid {os.getpid()} on {socket.gethostname()} (here)",
                          self.run_ctrl("status", "trainer", "--queue", "q")[1])
        finally:
            singleton.release(fh)

    @unittest.skipUnless(importlib.util.find_spec("torch") is not None, "PyTorch is not installed (extra dasteam[train])")
    def test_trainer_up_and_down(self) -> None:
        (self.home / "config.toml").write_text(f'[queues.q]\ntrain_hosts = ["{socket.gethostname()}"]\n', encoding="utf-8")
        with mock.patch.object(ctrl, "START_WAIT_S", 60.0):  # importing PyTorch takes its time
            rc, out = self.run_ctrl("up", "trainer", "--queue", "q")
        try:
            self.assertEqual(rc, 0, out)
            self.assertIn("trainer: started, pid", out)
        finally:
            rc, out = self.run_ctrl("down", "trainer", "--queue", "q")
        self.assertEqual(rc, 0, out)
        self.assertIn("trainer: stopped pid", out)

    def test_down_elsewhere_and_monitor_config(self) -> None:
        with mock.patch("dasteam.ctrl.singleton.holder", return_value={"host": "other", "pid": 7}):
            rc, out = self.run_ctrl("down", "monitor")
        self.assertEqual(rc, 1)
        self.assertIn("runs on other; run `dasteam_ctrl down monitor` there", out)
        self.assertEqual(self.run_ctrl("up", "bogus")[0], 64)
        (self.home / "config.toml").write_text('[monitor]\nmanager = "Priam"\ntopic = "t"\n', encoding="utf-8")
        self.assertEqual(load_config(home=self.home, allow_unsafe_fs=True).monitor, {"manager": "Priam", "topic": "t"})

    def test_dispatcher_refuses_shards_running_on_another_host(self) -> None:
        store = LocalStore(self.cfg)
        try:
            manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
            job = store.submit_job(job_id="j1", queue_name="q", who="Dev", team="t", prio="medium", label="b", manifest=manifest)
            sid = job["shards"][0]["shard_id"] if isinstance(job, dict) and job.get("shards") else \
                store.list_jobs(queue_name="q")[0]["shards"][0]["shard_id"]
            store.update_job_state(job_id="j1", state="running", shards=[
                {"shard_id": sid, "state": "running", "attempt_host": "elsewhere", "started_at": 1.0}])
            disp = Dispatcher(store, self.cfg, queue_name="q")
            with self.assertRaises(RuntimeError) as cm:
                disp.serve(once=True)
            self.assertIn("1 on elsewhere", str(cm.exception))
            self.assertIsNone(singleton.holder(self.home / "dispatcher-q.lock"))  # released on refusal
            with mock.patch.object(Dispatcher, "tick", return_value={"running_shards": 0}) as tick:
                self.assertEqual(Dispatcher(store, self.cfg, queue_name="q").serve(once=True, take_over=True), 0)
            tick.assert_called_once()
        finally:
            store.close()


class TestEventAlertsExpire(unittest.TestCase):
    def test_event_alerts_are_resolved_when_old(self) -> None:
        from dasteam.daemon.monitor import TeamMonitor
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            (home / "config.toml").write_text("[monitor]\ndisk_alert_gib = 0\n[monitor.alert_ttl_minutes]\nmem_kill = 0\nnote = 5\n", encoding="utf-8")
            cfg = load_config(home=home, allow_unsafe_fs=True)
            store = LocalStore(cfg)
            try:
                old = [store.create_alert(kind=k, detail=k) for k in ("swap_thrash", "mem_kill", "note", "queue_hold")]
                new = store.create_alert(kind="swap_thrash", detail="fresh")
                with store._tx(write=True) as conn:  # the first four are two hours old
                    conn.execute(f"UPDATE alerts SET created_at = created_at - 7200 WHERE id IN ({','.join(str(a['id']) for a in old)})")
                TeamMonitor(store, cfg, mem_alert_gib=0.0).check_once()
                left = sorted((a["kind"], a["detail"]) for a in store.list_alerts())
                # swap_thrash (default 5m) and note (configured 5m) went; mem_kill (0: by hand), queue_hold and the fresh one stay.
                self.assertEqual(left, [("mem_kill", "mem_kill"), ("queue_hold", "queue_hold"), ("swap_thrash", "fresh")])
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
