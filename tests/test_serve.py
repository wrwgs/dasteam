"""`dasteam serve`: the monitor, recovery, web and the managed bridge as roles of one process."""

from __future__ import annotations

import io
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon import roles, serve
from dasteam.daemon.monitor import TeamMonitor
from dasteam.platform import singleton
from dasteam.store.db import LocalStore

ROOT = Path(__file__).resolve().parents[1]


def wait_until(check: Any, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.02)
    return True


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class ServeCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name) / "home"
        self.home.mkdir()
        self.enterContext(mock.patch.dict(os.environ, {"DASTEAM_HOME": str(self.home), "DASTEAM_ALLOW_UNSAFE_FS": "1",
                                                       "DASTEAM_HOST_NAME": "serve-test"}))
        for var in ("DASTEAM_URL", "DASTEAM_TOKEN"):
            os.environ.pop(var, None)
        self.enterContext(mock.patch.object(serve, "POLL_S", 0.05))
        self.enterContext(mock.patch.object(serve, "BACKOFF_FIRST_S", 0.05))
        self.err = io.StringIO()

    def config(self, toml: str = "") -> Any:
        (self.home / "config.toml").write_text(toml, encoding="utf-8")
        return load_config(home=self.home, allow_unsafe_fs=True)

    def start(self, store: Any, cfg: Any, role_list: list[roles.Role] | None = None) -> threading.Event:
        """`serve` on a thread (signals stay the test's); the returned event stops it."""
        stop = threading.Event()

        def run() -> None:
            with redirect_stderr(self.err):
                serve.serve(store, cfg, stop=stop, roles=role_list)

        t = threading.Thread(target=run, daemon=True)
        t.start()

        def finish() -> None:
            stop.set()
            t.join(30)
            self.assertFalse(t.is_alive())
        self.addCleanup(finish)
        return stop

    def fake(self, name: str, body: Any) -> roles.Role:
        return roles.Role(name, False, lock=lambda c: c.config.home / f"{name}.lock", body=body)


class TestServeRoles(ServeCase):
    def test_a_role_that_raises_restarts_alone(self) -> None:
        cfg = self.config()
        starts = {"flaky": 0, "steady": 0}
        steady_stop: list[threading.Event] = []

        def flaky(store: Any, c: roles.Control, stop: threading.Event) -> None:
            starts["flaky"] += 1
            if starts["flaky"] == 1:
                raise RuntimeError("first run fails")
            stop.wait()

        def steady(store: Any, c: roles.Control, stop: threading.Event) -> None:
            starts["steady"] += 1
            steady_stop.append(stop)
            stop.wait()

        self.start(None, cfg, [self.fake("flaky", flaky), self.fake("steady", steady)])
        self.assertTrue(wait_until(lambda: starts["flaky"] == 2))
        self.assertTrue(wait_until(lambda: singleton.holder(self.home / "flaky.lock") is not None))
        self.assertEqual(starts["steady"], 1)  # the other role ran on, never restarted
        self.assertFalse(steady_stop[0].is_set())
        self.assertIn("RuntimeError: first run fails", self.err.getvalue())
        self.assertIn("flaky: raised; again in 0.05 s", self.err.getvalue())

    def test_a_standby_role_takes_the_lock_when_its_holder_exits(self) -> None:
        cfg = self.config()
        ran = threading.Event()
        holder = singleton.acquire(self.home / "monitor-like.lock")  # another serve's role
        try:
            self.start(None, cfg, [self.fake("monitor-like", lambda store, c, stop: (ran.set(), stop.wait()))])
            self.assertTrue(wait_until(lambda: "monitor-like: standby" in self.err.getvalue()))
            self.assertFalse(ran.wait(0.3))
        finally:
            singleton.release(holder)
        self.assertTrue(ran.wait(10))
        self.assertEqual(singleton.holder(self.home / "monitor-like.lock")["pid"], os.getpid())

    def test_web_and_bridge_serve_while_a_monitor_pass_runs(self) -> None:
        web_port, bridge_port = free_port(), free_port()
        cfg = self.config(f'[web]\nlisten = "127.0.0.1:{web_port}"\n'
                          f'[managed]\nlisten = "127.0.0.1:{bridge_port}"\n')
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        store.create_topic("t")
        store.create_managed_team(host="serve-test", topic="t", socket="dasteam-serve-test", bridge_token="token")
        in_pass, release = threading.Event(), threading.Event()

        def check_once(monitor: TeamMonitor) -> list[Any]:
            in_pass.set()
            release.wait(30)  # a long pass: the other roles must not wait for it
            return []

        with mock.patch.object(TeamMonitor, "check_once", check_once):
            self.start(store, cfg)
            self.addCleanup(release.set)  # before `serve` is stopped: end the pass
            self.assertTrue(in_pass.wait(20))

            def answers(url: str) -> int | None:
                try:
                    with urllib.request.urlopen(url, timeout=2) as r:
                        return r.status
                except urllib.error.HTTPError as e:
                    return e.code
                except OSError:
                    return None

            self.assertTrue(wait_until(lambda: answers(f"http://127.0.0.1:{web_port}/") == 200))
            self.assertTrue(wait_until(lambda: answers(f"http://127.0.0.1:{bridge_port}/state") == 403))  # no token
            self.assertFalse(release.is_set())  # the monitor's pass is still running
            for role in ("monitor", "web", "managed"):
                self.assertEqual(singleton.holder(roles.Control(cfg, "default").lock_path(role))["pid"], os.getpid())


class TestServeProcess(ServeCase):
    def test_sigterm_stops_every_role_and_releases_every_lock(self) -> None:
        cfg = self.config(f'[web]\nlisten = "127.0.0.1:{free_port()}"\n')
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env["PYTHONPATH"] = str(ROOT / "src")
        proc = subprocess.Popen([sys.executable, "-m", "dasteam.cli", "--home", str(self.home), "serve"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=env)
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        locks = {r: roles.Control(cfg, "default").lock_path(r) for r in ("serve", "monitor", "recovery", "web")}
        held = wait_until(lambda: all((singleton.holder(p) or {}).get("pid") == proc.pid for p in locks.values()), 30)
        proc.send_signal(signal.SIGTERM)
        _, err = proc.communicate(timeout=60)
        self.assertTrue(held, err)
        self.assertEqual(proc.returncode, 0, err)
        self.assertIn("dasteam serve: stopped", err)
        self.assertNotIn("still running", err)
        for role, path in locks.items():
            self.assertIsNone(singleton.holder(path), role)


if __name__ == "__main__":
    unittest.main()
