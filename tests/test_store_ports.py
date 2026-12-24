# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Sockets piling up towards the store server: the count, the `store_ports` alert of `dasteam serve`
and `scripts/restart-store-container`, which does not leave a published port connected to itself."""

from __future__ import annotations

import contextlib
import io
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon import portwatch, serve
from dasteam.daemon.roles import Control
from dasteam.platform import ports
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from dasteam.workspace import restart

ROOT = Path(__file__).resolve().parents[1]
URL = "http://192.0.2.1:7742"


class TestCount(unittest.TestCase):
    def test_lsof_counts_each_client_connection_once(self) -> None:
        text = ("p967\nf164\nn10.0.0.1:7742\nf165\nn10.0.0.1:7742->10.0.0.1:50004\n"
                "f166\nn10.0.0.1:50004->10.0.0.1:7742\np12\nf3\nn10.0.0.1:50004->10.0.0.1:7742\n"
                "f4\nn[fe80::1]:50005->[fe80::1]:7742\nf5\nn10.0.0.1:50006->10.0.0.1:17742\n")
        self.assertEqual(ports.parse_lsof(text, 7742), 2)

    def test_proc_net_counts_the_remote_port_without_time_wait(self) -> None:
        text = ("  sl  local_address rem_address   st tx_queue\n"
                "   0: 0100000A:1E3E 00000000:0000 0A 0\n"
                "   1: 0100000A:C354 0100000A:1E3E 01 0\n"
                "   2: 0100000A:C355 0100000A:1E3E 08 0\n"
                "   3: 0100000A:C356 0100000A:1E3E 06 0\n"
                "   4: 0100000A:1E3E 0100000A:C354 01 0\n")
        self.assertEqual(ports.parse_proc_net(text, 7742), 2)

    def test_real_connections_are_counted(self) -> None:
        with socket.socket() as srv, contextlib.ExitStack() as held:
            srv.bind(("127.0.0.1", 0))
            srv.listen(8)
            port = srv.getsockname()[1]
            for _ in range(5):
                held.enter_context(socket.create_connection(("127.0.0.1", port)))
            self.assertEqual(ports.client_sockets(port), 5)
        self.assertGreater(ports.ephemeral_ports(), 1000)


class HomeCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name) / "home"
        self.home.mkdir()
        self.enterContext(mock.patch.dict(os.environ, {"DASTEAM_HOME": str(self.home), "DASTEAM_ALLOW_UNSAFE_FS": "1",
                                                       "DASTEAM_HOST_NAME": "ports-test"}))
        for var in ("DASTEAM_URL", "DASTEAM_TOKEN"):
            os.environ.pop(var, None)
        self.err = io.StringIO()
        self.enterContext(contextlib.redirect_stderr(self.err))


class TestAlert(HomeCase):
    def setUp(self) -> None:
        super().setUp()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("team")
        self.store.join_session(agent="Boss", topics=["team"], role="manager", cli="claude", session_id="s-boss")
        self.n: int | None = 0
        self.watch = portwatch.PortWatch(self.store, self.cfg, host="mac", port=7742, limit=100,
                                         count=lambda port, at_least: self.n)

    def open(self) -> list[dict[str, Any]]:
        return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "store_ports"]

    def mails(self) -> list[dict[str, Any]]:
        return [m for m in self.store.recent_messages() if "store_ports" in m["subject"]]

    def test_alert_at_the_limit_once_and_resolved_below_it(self) -> None:
        self.n = 99
        self.watch.check()
        self.assertEqual(self.open(), [])
        self.n = 100
        self.watch.check()
        self.n = 250
        self.watch.check()
        [alert] = self.open()
        self.assertIn("mac held 100 sockets", alert["detail"])
        self.assertEqual(len(self.mails()), 1)
        self.n = None  # not readable: no news
        self.watch.check()
        self.assertEqual(len(self.open()), 1)
        self.n = 3
        self.watch.check()
        self.assertEqual(self.open(), [])
        self.n = 100
        self.watch.check()
        self.assertEqual(len(self.mails()), 2)

    def test_a_pile_up_that_cut_the_store_off_is_told_after_it(self) -> None:
        self.n = 9000
        with mock.patch.object(self.watch, "store") as gone:
            gone.create_alert.side_effect = OSError(49, "Can't assign requested address")
            with self.assertRaises(OSError):
                self.watch.check()
        self.assertIn("9000 sockets to port 7742", self.err.getvalue())
        self.n = 5
        self.watch.check()
        self.assertEqual(self.open(), [])
        [mail] = self.mails()
        self.assertIn("9000", mail["subject"])

    def test_serve_watches_a_remote_store_only(self) -> None:
        for url, port in ((None, None), ("unix:///x.sock", None), (URL, 7742), ("https://h.test", 443)):
            self.assertEqual(portwatch.store_port(url), port)
        started: list[Any] = []

        class Watch:
            def __init__(self, store: Any, config: Any, *, host: str, port: int) -> None:
                started.append((type(store), host, port))

            def run(self, stop: threading.Event) -> None:
                stop.wait()

        stop = threading.Event()
        stop.set()
        with mock.patch.object(portwatch, "PortWatch", Watch):
            serve.serve(self.cfg, stop=stop, roles=[])
            self.assertEqual(started, [])
            serve.serve(load_config(home=self.home, url=URL, allow_unsafe_fs=True), stop=stop, roles=[])
        self.assertEqual(started, [(RemoteStore, Control(self.cfg, "default").host, 7742)])


class FakeHost:
    """A Docker host whose forward goes `lag` looks after the stop. A start before that leaves the
    forward connected to itself: connections are taken, the server never answers, sockets grow."""

    def __init__(self, lag: int, *, bad_starts: int = 0) -> None:
        self.lag, self.bad_starts = lag, bad_starts
        self.calls: list[str] = []
        self.left = 0
        self.looped = False
        self.sockets = 5
        self.now = 0.0

    def docker(self, *args: str) -> str:
        self.calls.append(args[0])
        if args[0] == "stop":
            self.left, self.looped = self.lag, False
        else:
            self.looped = self.left > 0 or self.bad_starts > 0
            self.bad_starts -= 1
        return ""

    def accepts(self, host: str, port: int) -> bool:
        self.left -= 1
        return self.left >= 0

    def count(self, port: int) -> int:
        self.sockets += 300 if self.looped else 0
        return self.sockets

    def sleep(self, s: float) -> None:
        self.now += s


class TestRestart(HomeCase):
    def run_on(self, host: FakeHost, *, answers: Any = None) -> int:
        clock = mock.Mock(monotonic=lambda: host.now, sleep=host.sleep)
        with (mock.patch.object(restart, "docker", host.docker), mock.patch.object(restart, "accepts", host.accepts),
              mock.patch.object(restart, "answers", answers or (lambda store: not host.looped)),
              mock.patch.object(restart.ports, "client_sockets", host.count), mock.patch.object(restart, "time", clock),
              contextlib.redirect_stdout(io.StringIO())):
            return restart.restart("store", RemoteStore(load_config(home=self.home, allow_unsafe_fs=True), URL))

    def test_it_starts_only_once_the_old_forward_is_gone(self) -> None:
        host = FakeHost(lag=8)
        self.assertEqual(self.run_on(host), 0)
        self.assertEqual(host.calls, ["stop", "start"])

    def test_a_forward_that_still_loops_is_restarted(self) -> None:
        host = FakeHost(lag=1, bad_starts=1)
        self.assertEqual(self.run_on(host), 0)
        self.assertEqual(host.calls, ["stop", "start"] * 2)
        self.assertIn("no answer within", self.err.getvalue())

    def test_growing_sockets_are_a_loop_even_when_it_answers(self) -> None:
        host = FakeHost(lag=1, bad_starts=9)
        self.assertEqual(self.run_on(host, answers=lambda store: True), 1)
        self.assertEqual(host.calls, ["stop", "start"] * restart.ATTEMPTS)
        self.assertIn("grew from", self.err.getvalue())

    def test_an_address_someone_else_serves_is_refused_and_the_container_runs_again(self) -> None:
        host = FakeHost(lag=10 ** 6)
        with self.assertRaisesRegex(UsageError, "another container's"):
            self.run_on(host)
        self.assertEqual(host.calls, ["stop", "start"])

    def test_no_ports_left_is_not_a_closed_address(self) -> None:
        for error, want in ((ConnectionRefusedError(), False), (OSError(49, "no address"), None), (TimeoutError(), None)):
            with mock.patch.object(restart.socket, "create_connection", side_effect=error):
                self.assertIs(restart.accepts("192.0.2.1", 7742), want)

    def test_launcher(self) -> None:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        proc = subprocess.run([sys.executable, str(ROOT / "scripts" / "restart-store-container"), "--help"],
                              capture_output=True, text=True, env=env, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("restart-store-container", proc.stdout)


if __name__ == "__main__":
    unittest.main()
