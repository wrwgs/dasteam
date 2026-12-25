# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam serve`: the monitor, recovery, web and the managed bridge as roles of one process."""

from __future__ import annotations

import contextlib
import io
import os
import signal
import socket
import socketserver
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


def answers(url: str) -> int | None:
    """The HTTP status `url` answers with; None when nothing answers."""
    try:
        with urllib.request.urlopen(url, timeout=2) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return None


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
        self.enterContext(mock.patch.object(serve, "TAKEOVER_GRACE_S", 0.3))
        self.err = io.StringIO()

    def config(self, toml: str = "") -> Any:
        (self.home / "config.toml").write_text(toml, encoding="utf-8")
        return load_config(home=self.home, allow_unsafe_fs=True)

    def start(self, cfg: Any, role_list: list[roles.Role] | None = None) -> threading.Event:
        """`serve` on a thread (signals stay the test's); the returned event stops it."""
        stop = threading.Event()

        def run() -> None:
            with redirect_stderr(self.err):
                serve.serve(cfg, stop=stop, roles=role_list)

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

        self.start(cfg, [self.fake("flaky", flaky), self.fake("steady", steady)])
        self.assertTrue(wait_until(lambda: starts["flaky"] == 2 and starts["steady"] == 1), self.err.getvalue())
        self.assertTrue(wait_until(lambda: singleton.holder(self.home / "flaky.lock") is not None))
        time.sleep(0.2)
        self.assertEqual(starts["steady"], 1)  # the other role ran on, never restarted
        self.assertFalse(steady_stop[0].is_set())
        self.assertIn("RuntimeError: first run fails", self.err.getvalue())
        self.assertIn("flaky: raised; again in 0.05 s", self.err.getvalue())

    def test_a_standby_role_takes_the_lock_when_its_holder_exits(self) -> None:
        cfg = self.config()
        ran = threading.Event()
        holder = singleton.acquire(self.home / "monitor-like.lock")  # another serve's role
        try:
            self.start(cfg, [self.fake("monitor-like", lambda store, c, stop: (ran.set(), stop.wait()))])
            self.assertTrue(wait_until(lambda: "monitor-like: standby" in self.err.getvalue()))
            self.assertFalse(ran.wait(0.3))
        finally:
            singleton.release(holder)
        self.assertTrue(ran.wait(10))
        self.assertEqual(singleton.holder(self.home / "monitor-like.lock")["pid"], os.getpid())

    def managed_team(self, cfg: Any) -> None:
        store = LocalStore(cfg)
        try:
            store.create_topic("t")
            store.create_managed_team(host="serve-test", topic="t", socket="dasteam-serve-test", bridge_token="token")
        finally:
            store.close()

    def web_and_bridge(self) -> tuple[Any, int, int]:
        web_port, bridge_port = free_port(), free_port()
        cfg = self.config(f'[web]\nlisten = "127.0.0.1:{web_port}"\n'
                          f'[managed]\nlisten = "127.0.0.1:{bridge_port}"\n')
        self.managed_team(cfg)
        return cfg, web_port, bridge_port

    def test_web_and_bridge_serve_while_a_monitor_pass_holds_a_store_call(self) -> None:
        cfg, web_port, bridge_port = self.web_and_bridge()
        in_pass, release = threading.Event(), threading.Event()
        others: list[tuple[str, int]] = []  # store calls of other roles that ended during the held call
        monitor_store: list[int] = []
        tx = LocalStore._tx

        @contextlib.contextmanager
        def held_tx(store: LocalStore, *, write: bool = True) -> Any:
            with tx(store, write=write) as conn:
                if threading.current_thread().name == "serve-monitor" and not write and not in_pass.is_set():
                    monitor_store.append(id(store))
                    in_pass.set()
                    release.wait(30)  # the monitor's pass holds its store call open
                yield conn
            if in_pass.is_set() and not release.is_set() and threading.current_thread().name != "serve-monitor":
                others.append((threading.current_thread().name, id(store)))

        with mock.patch.object(LocalStore, "_tx", held_tx):
            self.start(cfg)
            self.addCleanup(release.set)  # before `serve` is stopped: end the held call
            self.assertTrue(in_pass.wait(20), self.err.getvalue())
            self.assertTrue(wait_until(lambda: answers(f"http://127.0.0.1:{web_port}/api/snapshot") == 200), self.err.getvalue())
            self.assertTrue(wait_until(lambda: answers(f"http://127.0.0.1:{bridge_port}/state") == 403), self.err.getvalue())  # no token
            self.assertTrue(wait_until(lambda: {"dasteam-top-snapshots", "managed-state"} <= {n for n, _ in others}), self.err.getvalue())
            self.assertFalse(release.is_set())  # the monitor's store call is still open
            # each role reads and writes through a store of its own
            self.assertNotIn(monitor_store[0], {i for _, i in others})
            self.assertEqual(len({i for n, i in others if n in ("dasteam-top-snapshots", "managed-state")}), 2)
            for role in ("monitor", "web", "managed"):
                self.assertEqual(singleton.holder(roles.Control(cfg, "default").lock_path(role))["pid"], os.getpid())

    def test_a_web_or_bridge_server_that_raises_restarts(self) -> None:
        cfg, web_port, bridge_port = self.web_and_bridge()
        failed: set[str] = set()

        def service_actions(server: socketserver.BaseServer) -> None:
            owner = server.RequestHandlerClass.__module__  # the dashboard's or the bridge's
            if owner not in failed:  # the first server of each raises in its loop
                failed.add(owner)
                raise RuntimeError("the server's loop failed")

        with mock.patch.object(socketserver.BaseServer, "service_actions", service_actions):
            self.start(cfg, [roles.ROLES["web"], roles.ROLES["managed"]])
            self.assertTrue(wait_until(lambda: "web: raised" in self.err.getvalue()
                                       and "managed: raised" in self.err.getvalue()), self.err.getvalue())
            self.assertTrue(wait_until(lambda: answers(f"http://127.0.0.1:{web_port}/") == 200), self.err.getvalue())
            self.assertTrue(wait_until(lambda: answers(f"http://127.0.0.1:{bridge_port}/state") == 403))
        self.assertEqual(failed, {"dasteam.tui.web", "dasteam.managed.bridge"})  # each role's first server failed
        for role in ("web", "managed"):
            self.assertEqual(self.err.getvalue().count(f"{role}: running"), 2, self.err.getvalue())
            self.assertEqual(singleton.holder(roles.Control(cfg, "default").lock_path(role))["pid"], os.getpid())


class TestTakeover(ServeCase):
    """A standby takes a lock freed by a holder that is gone, not by one restarting."""

    def standby(self) -> threading.Event:
        ran = threading.Event()
        self.start(self.config(), [self.fake("monitor-like", lambda store, c, stop: (ran.set(), stop.wait()))])
        self.assertTrue(wait_until(lambda: "monitor-like: standby" in self.err.getvalue()))
        return ran

    def test_a_lock_freed_and_retaken_within_the_grace_stays_with_its_holder(self) -> None:
        holder = singleton.acquire(self.home / "monitor-like.lock")
        ran = self.standby()
        singleton.release(holder)  # the holder restarts ...
        time.sleep(0.1)
        holder = singleton.acquire(self.home / "monitor-like.lock")  # ... and takes its lock again
        try:
            self.assertFalse(ran.wait(3 * serve.TAKEOVER_GRACE_S))
        finally:
            singleton.release(holder)

    def test_a_lock_free_past_the_grace_is_taken(self) -> None:
        holder = singleton.acquire(self.home / "monitor-like.lock")
        ran = self.standby()
        freed = time.monotonic()
        singleton.release(holder)
        self.assertTrue(ran.wait(10))
        self.assertGreaterEqual(time.monotonic() - freed, serve.TAKEOVER_GRACE_S)
        self.assertEqual(singleton.holder(self.home / "monitor-like.lock")["pid"], os.getpid())

    def test_a_lock_free_at_the_start_is_taken_at_once(self) -> None:
        self.enterContext(mock.patch.object(serve, "TAKEOVER_GRACE_S", 60.0))  # a grace no wait below reaches
        ran = threading.Event()
        self.start(self.config(), [self.fake("monitor-like", lambda store, c, stop: (ran.set(), stop.wait()))])
        self.assertTrue(ran.wait(30), self.err.getvalue())


class TestServeProcess(ServeCase):
    def test_sigterm_stops_every_role_and_releases_every_lock(self) -> None:
        cfg = self.config(f'[web]\nlisten = "127.0.0.1:{free_port()}"\n[files]\nlisten = "127.0.0.1:{free_port()}"\n')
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
