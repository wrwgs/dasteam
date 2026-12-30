# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""One monitor and one dispatcher: lock files naming their holder, and `dasteam up|down|restart|status`."""

from __future__ import annotations

import importlib.util
import contextlib
import io
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon import roles, serve
from dasteam.daemon.server import start_daemon
from dasteam.platform import singleton
from dasteam.store.db import LocalStore
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.store.client import open_store
from dasteam.util import UsageError, host_name
os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


class TestSingleton(unittest.TestCase):
    def test_second_holder_refused_and_named(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "x.lock"
            self.assertIsNone(singleton.holder(path))
            fh = singleton.acquire(path)
            try:
                h = singleton.holder(path)
                self.assertEqual((h["host"], h["pid"]), (host_name(), os.getpid()))
                with self.assertRaises(singleton.AlreadyRunning) as cm:
                    singleton.acquire(path)
                self.assertIn(f"pid {os.getpid()} on {host_name()}", str(cm.exception))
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
            rc = run_cli(list(argv))
        return rc, out.getvalue()

    def test_dispatcher_up_status_down(self) -> None:
        rc, out = self.run_ctrl("up", "dispatcher", "--queue", "q")
        self.assertEqual(rc, 0, out)
        self.assertIn("dispatcher: started, pid", out)
        rc, out = self.run_ctrl("up", "dispatcher", "--queue", "q")
        self.assertEqual(rc, 0)
        self.assertIn(f"on {host_name()} (here)", out)  # already running: not a second one
        rc, out = self.run_ctrl("restart", "dispatcher", "--queue", "q")
        self.assertEqual(rc, 0, out)
        self.assertIn("stopped pid", out)
        self.assertIn("started, pid", out)
        rc, out = self.run_ctrl("down", "dispatcher", "--queue", "q")
        self.assertEqual((rc, out.split(",")[0].split(" pid")[0]), (0, "dispatcher: stopped"))
        self.assertEqual(self.run_ctrl("status", "dispatcher", "--queue", "q"), (0, "dispatcher: not running\n"))

    def test_status_creates_nothing_in_an_empty_home(self) -> None:
        rc, out = self.run_ctrl("status")
        self.assertEqual(rc, 0, out)
        self.assertIn("serve: not running", out)
        self.assertEqual(list(self.home.iterdir()), [])

    def wait_for_holder(self, role: str, timeout: float = 30.0) -> dict | None:
        path = roles.Control(self.cfg, "default").lock_path(role)
        deadline = time.monotonic() + timeout
        while (h := singleton.holder(path)) is None and time.monotonic() < deadline:
            time.sleep(0.1)
        return h

    def test_web_is_a_role_of_serve_unless_disabled(self) -> None:
        (self.home / "config.toml").write_text("[web]\nenabled = false\n", encoding="utf-8")
        rc, out = self.run_ctrl("up", "web")
        self.assertEqual(rc, 64)
        self.assertIn("web runs inside `serve`: use `dasteam up serve`", out)
        # serve, its monitor, recovery and file-only bridge, the dispatcher: no web, no managed bridge
        self.assertEqual(self.run_ctrl("status")[1].splitlines(),
                         ["serve: not running", "monitor: not running", "recovery: not running",
                          "files: not running", "dispatcher: not running"])
        (self.home / "config.toml").write_text('[web]\nlisten = "127.0.0.1:0"\n[files]\nlisten = "127.0.0.1:0"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        rc, out = self.run_ctrl("up", "serve")
        try:
            self.assertEqual(rc, 0, out)
            self.assertIn("serve: started, pid", out)
            pid = int(out.split("pid ")[1].split(";")[0])
            for role in ("monitor", "recovery", "web"):  # each role takes its own lock in the serve process
                self.assertEqual(self.wait_for_holder(role)["pid"], pid, role)
            status = self.run_ctrl("status")[1]
            for role in ("serve", "monitor", "recovery", "web"):
                self.assertIn(f"{role}: running, pid {pid}", status)
        finally:
            rc, out = self.run_ctrl("down", "serve")
        self.assertEqual(rc, 0, out)
        for role in ("serve", "monitor", "recovery", "web"):  # SIGTERM stopped every role and released its lock
            self.assertIsNone(singleton.holder(roles.Control(self.cfg, "default").lock_path(role)), role)

    def test_trainer_runs_only_on_its_train_hosts(self) -> None:
        rc, out = self.run_ctrl("up", "trainer", "--queue", "q")
        self.assertEqual(rc, 1)
        self.assertIn(f"trainer: {host_name()} is not in train_hosts under [queues.q]", out)
        self.assertNotIn("trainer", self.run_ctrl("status", "--queue", "q")[1])  # unnamed: not on this host
        (self.home / "config.toml").write_text(f'[queues.q]\ntrain_hosts = ["{host_name()}"]\n', encoding="utf-8")
        c = roles.Control(load_config(home=self.home, allow_unsafe_fs=True), "q")
        self.assertEqual(c.command("trainer")[-3:], ["--queue", "q", "train-serve"])
        self.assertEqual(c.lock_path("trainer"), self.home / "queue-q-train.lock")
        self.assertIn("trainer: not running", self.run_ctrl("status", "--queue", "q")[1])
        fh = singleton.acquire(c.lock_path("trainer"))  # as `queue train-serve` holds it
        try:
            self.assertIn(f"trainer: running, pid {os.getpid()} on {host_name()} (here)",
                          self.run_ctrl("status", "trainer", "--queue", "q")[1])
        finally:
            singleton.release(fh)

    @unittest.skipUnless(importlib.util.find_spec("torch") is not None, "PyTorch is not installed (extra dasteam[train])")
    def test_trainer_up_and_down(self) -> None:
        (self.home / "config.toml").write_text(f'[queues.q]\ntrain_hosts = ["{host_name()}"]\n', encoding="utf-8")
        with mock.patch.object(roles, "START_WAIT_S", 60.0):  # importing PyTorch takes its time
            rc, out = self.run_ctrl("up", "trainer", "--queue", "q")
        try:
            self.assertEqual(rc, 0, out)
            self.assertIn("trainer: started, pid", out)
        finally:
            rc, out = self.run_ctrl("down", "trainer", "--queue", "q")
        self.assertEqual(rc, 0, out)
        self.assertIn("trainer: stopped pid", out)

    def test_down_elsewhere_and_monitor_config(self) -> None:
        with mock.patch("dasteam.daemon.roles.singleton.holder", return_value={"host": "other", "pid": 7}):
            rc, out = self.run_ctrl("down", "serve")
        self.assertEqual(rc, 1)
        self.assertIn("runs on other; run `dasteam down serve` there", out)
        for action in ("up", "down", "restart"):  # a role of serve is not a daemon of its own
            rc, out = self.run_ctrl(action, "monitor")
            self.assertEqual(rc, 64)
            self.assertEqual(out, f"dasteam: monitor runs inside `serve`: use `dasteam {action} serve`\n")
        self.assertEqual(self.run_ctrl("up", "bogus")[0], 64)
        (self.home / "config.toml").write_text('[monitor]\nmanager = "Priam"\ntopic = "t"\n', encoding="utf-8")
        self.assertEqual(load_config(home=self.home, allow_unsafe_fs=True).monitor, {"manager": "Priam", "topic": "t"})

    def test_unnamed_down_and_status_reach_a_running_daemon_not_wanted_here(self) -> None:
        c = roles.Control(self.cfg, "q")
        self.assertNotIn("trainer", self.run_ctrl("status", "--queue", "q")[1])  # not on this host's train_hosts
        fh = singleton.acquire(c.lock_path("trainer"))  # still running from before its host left train_hosts
        try:
            self.assertIn("trainer: running, pid", self.run_ctrl("status", "--queue", "q")[1])
        finally:
            singleton.release(fh)

    def test_a_failing_daemon_is_reported_and_the_others_still_act(self) -> None:
        with mock.patch.object(roles.Control, "bridges_here", side_effect=OSError("store unreachable")):
            rc, out = self.run_ctrl("status", "--queue", "q")
        self.assertEqual(rc, 1)
        self.assertIn("managed: store unreachable", out)
        self.assertIn("monitor: not running", out)
        self.assertIn("recovery: not running", out)

    def test_dasteam_ctrl_stub_names_the_new_command_and_does_not_forward(self) -> None:
        stub = Path(__file__).resolve().parents[1] / "bin" / "dasteam_ctrl"
        res = subprocess.run([sys.executable, str(stub), "up", "dispatcher"], capture_output=True, text=True, timeout=30)
        self.assertEqual(res.returncode, 64)
        self.assertEqual(res.stdout, "")
        self.assertIn("dasteam_ctrl was replaced by `dasteam up|down|restart|status", res.stderr)
        self.assertEqual(self.run_ctrl("status", "dispatcher", "--queue", "q"), (0, "dispatcher: not running\n"))

    def test_configured_worker_command_and_real_lifecycle(self) -> None:
        checkout = self.home / "checkout"
        (self.home / "bare").mkdir()
        self.run_ctrl("up", "worker")  # no worker table: explicit request names why
        self.assertIn("no worker configured under [queues.default.worker", self.run_ctrl("up", "worker")[1])
        (self.home / "config.toml").write_text(
            "[queues.q.worker]\n"
            f'checkouts = "{checkout}"\nname = "native"\n'
            f'cache_dirs = ["{self.home}/cache"]\n'
            "cache_cap = 1.5\ncheckout_limit = 2\n"
            "[queues.q]\nmem_kill_gib = 0.125\n[machine]\nexclusive = true\n"
            f'remote = "{self.home}/bare"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        wcfg = self.cfg.queue_config("q").worker
        self.assertTrue(wcfg.present)
        self.assertEqual([wcfg.checkouts, wcfg.name, wcfg.cache_cap, wcfg.checkout_limit],
                         [str(checkout), "native", 1.5, 2])
        c = roles.Control(self.cfg, "q")
        self.assertEqual(c.lock_path("worker"), self.home / "worker-q-native.lock")
        self.assertEqual(c.command("worker")[-3:], ["--queue", "q", "worker"])
        self.assertFalse(self.run_ctrl("down", "worker")[0] == 1)
        rc, out = self.run_ctrl("up", "worker")
        self.assertEqual(rc, 0, out)
        self.assertIn("worker: started, pid", out)
        self.assertIn("worker: running", self.run_ctrl("status", "worker")[1])
        rc, out = self.run_ctrl("up", "worker")
        self.assertEqual(rc, 0, out)
        self.assertIn("worker: running", out)
        rc, out = self.run_ctrl("restart", "worker")
        self.assertEqual(rc, 0, out)
        self.assertIn("worker: stopped pid", out)
        self.assertIn("worker: started, pid", out)
        self.assertEqual(self.run_ctrl("down", "worker")[0], 0)
        self.assertEqual(self.run_ctrl("status", "worker")[0], 0)

    def test_worker_table_reaches_queue_worker_with_cli_precedence(self) -> None:
        from dasteam.queue.worker import QueueWorker

        checkout = self.home / "checkout"
        (self.home / "bare").mkdir()
        (self.home / "cache").mkdir()
        flag_checkout = self.home / "flag-checkout"
        (self.home / "config.toml").write_text(
            "[queues.q.worker]\n"
            f'checkouts = "{checkout}"\nname = "configured"\n'
            f'cache_dirs = ["{self.home}/cache"]\n'
            "cache_cap = 1.5\ncheckout_limit = 2\n[machine]\nexclusive = true\n"
            f'remote = "{self.home}/bare"\n', encoding="utf-8")
        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        store = LocalStore(cfg)
        try:
            worker = QueueWorker(store, cfg, qcfg_override=cfg.queue_config("q"), work_home=self.home)
            self.assertEqual(worker.name, "configured")
            self.assertEqual(worker.checkouts.url, str(self.home / "bare"))
            self.assertEqual(worker.checkouts.limit, 2)
            self.assertIsNotNone(worker.cache_pruner)
            self.assertTrue(worker.config.machine.exclusive)
            flag = QueueWorker(store, cfg, name="flagged", checkouts_dir=flag_checkout,
                               cache_dirs=[],
                               qcfg_override=cfg.queue_config("q"), work_home=self.home)
            self.assertEqual(flag.name, "flagged")
            self.assertEqual(flag.checkouts.limit, 2)
            self.assertEqual(str(flag.checkouts.root), str(flag_checkout))
            self.assertIsNone(flag.cache_pruner)
            self.assertTrue(flag.config.machine.exclusive)
        finally:
            store.close()

    def test_worker_table_expands_home_and_cache_cap_flag_overrides_through_cli(self) -> None:
        from dasteam.queue.worker import QueueWorker

        (self.home / "bare").mkdir()
        (self.home / "config.toml").write_text(
            "[queues.q.worker]\n"
            f'checkouts = "~/checkouts"\nname = "configured"\n'
            "cache_dirs = [\"~/cache\"]\n"
            "cache_cap = 1.5\ncheckout_limit = 2\n"
            f'[machine]\nremote = "{self.home}/bare"\n', encoding="utf-8")
        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        settings = cfg.queue_config("q").worker
        self.assertEqual(settings.checkouts, os.path.expanduser("~/checkouts"))
        self.assertEqual(settings.cache_dirs, [os.path.expanduser("~/cache")])
        store = LocalStore(cfg)
        workers = []

        def remember(worker, *args, **kwargs):
            workers.append(worker)
            return original_init(worker, *args, **kwargs)

        original_init = QueueWorker.__init__
        try:
            with mock.patch.object(QueueWorker, "__init__", remember), mock.patch.object(QueueWorker, "serve", return_value=0):
                out = io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                    rc = queue_cli(["--home", str(self.home), "--queue", "q", "worker", "--once"])
                self.assertEqual(rc, 0, out.getvalue())
                out = io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                    rc = queue_cli(["--home", str(self.home), "--queue", "q", "worker", "--once", "--cache-cap", "2.5"])
                self.assertEqual(rc, 0, out.getvalue())
        finally:
            store.close()
        self.assertEqual(len(workers), 2)
        expected_checkouts = os.path.abspath(os.path.expanduser("~/checkouts"))
        for worker, cap in zip(workers, [1.5, 2.5]):
            self.assertIsNotNone(worker.cache_pruner)
            self.assertEqual(worker.cache_pruner.cap_bytes, int(cap * (1024 ** 3)))
            self.assertEqual(worker.checkouts_dir, Path(expected_checkouts))
            self.assertEqual(worker.cache_dirs, [os.path.expanduser("~/cache")])

    def test_a_worker_refuses_to_start_where_it_cannot_read_cpu_time(self) -> None:
        """macOS without psutil: every shard's CPU time would read 0."""
        from dasteam.platform import metrics
        (self.home / "bare").mkdir()
        (self.home / "config.toml").write_text(
            f'[queues.q.worker]\ncheckouts = "{self.home}/checkouts"\n[machine]\nremote = "{self.home}/bare"\n',
            encoding="utf-8")
        out = io.StringIO()
        with mock.patch.object(metrics, "psutil", None), mock.patch.object(sys, "platform", "darwin"), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            self.assertFalse(metrics.cpu_seconds_readable())
            rc = queue_cli(["--home", str(self.home), "--queue", "q", "worker", "--once"])
        self.assertEqual(rc, 64)
        self.assertIn("queue worker: this host gives no process CPU time without psutil (macOS)", out.getvalue())

    @unittest.skipUnless(sys.platform == "linux", "Linux reads process CPU time from /proc/self/stat")
    def test_linux_reads_cpu_time_from_proc_without_psutil(self) -> None:
        from dasteam.platform import metrics
        with mock.patch.object(metrics, "psutil", None):
            self.assertTrue(metrics.cpu_seconds_readable())

    def test_worker_table_options_are_strict_and_do_not_start_a_worker(self) -> None:
        for fragment, reason in [
            ("enabled = true", "unsupported key 'enabled'"),
            ("cache_cap = -1", "nonnegative finite number"),
            ("checkout_limit = -1", "nonnegative integer"),
            ("cache_dirs = [3]", "list of strings"),
        ]:
            with self.subTest(fragment=fragment):
                (self.home / "config.toml").write_text(f"[queues.q.worker]\ncheckouts = \"/tmp/checkouts\"\n{fragment}\n", encoding="utf-8")
                with self.assertRaises(ValueError) as error:
                    load_config(home=self.home, allow_unsafe_fs=True)
                self.assertIn(reason, str(error.exception))
        (self.home / "config.toml").write_text("", encoding="utf-8")
        self.assertIn("no worker configured under [queues.default.worker", self.run_ctrl("up", "worker")[1])
        self.assertNotIn("worker q", self.run_ctrl("status", "--queue", "q")[1])


class TestRemoteStore(unittest.TestCase):
    """A host whose store is remote (`url`, a home of its own): the daemons that are one per store
    run on the store's host, not here, and `status` here shows them as the store server reports them."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store_home = Path(tmp.name) / "store"
        self.home = Path(tmp.name) / "host"
        self.store_home.mkdir()
        self.home.mkdir()
        self.enterContext(mock.patch.dict(os.environ, {"DASTEAM_HOME": str(self.home), "DASTEAM_ALLOW_UNSAFE_FS": "1"}))
        for var in ("DASTEAM_URL", "DASTEAM_TOKEN"):
            os.environ.pop(var, None)
        self.srv, _ = start_daemon(load_config(home=self.store_home, allow_unsafe_fs=True),
                                   host="127.0.0.1", port=0, token="tok")
        self.thread = threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.thread.start()
        self.addCleanup(self.stop_server)
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"
        (self.home / "config.toml").write_text(
            f'url = "{self.url}"\ndaemon_token = "tok"\n'
            f'[queues.q]\ntrain_hosts = ["{host_name()}"]\n[daemon]\nlisten = "127.0.0.1:0"\n', encoding="utf-8")
        self.cfg = load_config(allow_unsafe_fs=True)
        # The store host's monitor and dispatcher, under their locks in the store's home.
        with mock.patch("dasteam.platform.singleton.host_name", return_value="storehost"), \
                mock.patch("dasteam.platform.singleton.code_commit", return_value=None):
            for name in ("monitor.lock", "dispatcher-q.lock"):
                fh = singleton.acquire(self.store_home / name)
                self.addCleanup(singleton.release, fh)
        self.addCleanup(self.run_ctrl, "down", "dispatcher", "--queue", "q")  # one started here, before the rule

    def stop_server(self) -> None:
        if self.thread.is_alive():
            self.srv.shutdown()
            self.srv.server_close()
            self.thread.join(timeout=2.0)

    def run_ctrl(self, *argv: str) -> tuple[int, str]:
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            rc = run_cli(list(argv))
        return rc, out.getvalue()

    def test_one_per_store_daemons_are_not_wanted_here(self) -> None:
        c = roles.Control(self.cfg, "q")
        for role in ("monitor", "dispatcher", "trainer", "daemon"):
            self.assertFalse(c.selected(roles.ROLES[role], "up"), role)
        self.assertTrue(c.selected(roles.ROLES["recovery"], "up"))
        rc, out = self.run_ctrl("up", "dispatcher", "--queue", "q")  # the store's: no second one under this home
        self.assertEqual((rc, out), (0, f"dispatcher: running, pid {os.getpid()} on storehost\n"))
        self.assertIsNone(singleton.holder(c.lock_path("dispatcher")))
        rc, out = self.run_ctrl("up", "trainer", "--queue", "q")  # on none: refused here all the same
        self.assertEqual((rc, out), (1, f"trainer: not on a host whose store is remote ({self.url}): one per store, "
                                        "it runs on the store's host\n"))
        self.assertIsNone(singleton.holder(c.lock_path("trainer")))
        lock, why = serve.RoleRunner(self.cfg, roles.Control(self.cfg, "default"), roles.ROLES["monitor"])._take()
        self.addCleanup(singleton.release, lock)
        self.assertIsNone(lock)
        self.assertEqual(why, f"not wanted here (monitor: not on a host whose store is remote ({self.url}): "
                              "one per store, it runs on the store's host)")

    def test_status_shows_the_stores_holders_or_that_it_cannot_see_them(self) -> None:
        rc, out = self.run_ctrl("status", "monitor", "dispatcher", "trainer", "--queue", "q")
        self.assertEqual(rc, 0, out)
        self.assertEqual(out.splitlines(), [f"monitor: running, pid {os.getpid()} on storehost",
                                            f"dispatcher: running, pid {os.getpid()} on storehost",
                                            "trainer: not running"])
        self.assertIn(f"dispatcher: running, pid {os.getpid()} on storehost",
                      self.run_ctrl("status", "--queue", "q")[1])  # unnamed: the store's holders are shown
        rc, out = self.run_ctrl("down", "dispatcher", "--queue", "q")
        self.assertEqual((rc, out), (1, "dispatcher: runs on storehost; run `dasteam down dispatcher` there\n"))
        with self.assertRaisesRegex(UsageError, "not a lock name: '../state.db'"):  # only lock files of its home
            open_store(self.cfg).lock_holders(names=["../state.db"])
        # Its host, pid and commit only: the recorded command line may carry a token.
        self.assertEqual(open_store(self.cfg).lock_holders(names=["monitor.lock", "trainer.lock"]),
                         {"monitor.lock": {"host": "storehost", "pid": os.getpid(), "commit": None},
                          "trainer.lock": None})
        self.stop_server()
        rc, out = self.run_ctrl("status", "monitor")
        self.assertEqual(rc, 1)
        self.assertTrue(out.startswith(f"monitor: cannot see its holder through the store server at {self.url} ("),
                        out)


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
