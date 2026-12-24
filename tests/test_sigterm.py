# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Supervised services end cleanly on SIGTERM: `docker stop`, `docker restart` and a supervisor's stop
send it, and a process that ignores it (Python as PID 1 has no default action) is killed after the
grace period. The dashboard (`dasteam top --http`), terminal bridge (`dasteam managed serve`) and
monitor (`dasteam monitor`) must end with exit 0 promptly, as on Ctrl-C."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

from dasteam.platform import singleton
from dasteam.util import serve_until_signalled

ROOT = Path(__file__).resolve().parent.parent
DASTEAM = ROOT / "bin" / "dasteam"
START_S = 30.0  # the service's ready line; a cold import on a loaded host takes a few seconds
STOP_S = 2.0  # what SIGTERM may take to end it
MONITOR_READY = """
from dasteam.daemon.monitor import TeamMonitor

def ready(self):
    print("dasteam monitor: ready", flush=True)
    return []

TeamMonitor.check_once = ready
from dasteam.cli import main
main()
"""


class TestSigterm(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name)

    def _ends_on_sigterm(self, args: list[str], banner: str, *, python_code: str | None = None,
                         lock_path: Path | None = None) -> None:
        env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
        env.update({"DASTEAM_HOME": str(self.home), "DASTEAM_ALLOW_UNSAFE_FS": "1"})
        cmd = [sys.executable, str(DASTEAM)]
        if python_code is not None:
            env["PYTHONPATH"] = str(ROOT / "src") + (
                os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
            cmd = [sys.executable, "-c", python_code]
        proc = subprocess.Popen([*cmd, "--home", str(self.home), *args], env=env,
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        assert proc.stdout is not None and proc.stderr is not None
        lines: list[str] = []
        started = threading.Event()

        def read() -> None:
            for line in proc.stdout:
                lines.append(line)
                if banner in line:
                    started.set()

        reader = threading.Thread(target=read, daemon=True)
        reader.start()
        code: int | None = None
        try:
            self.assertTrue(started.wait(START_S), f"{args} did not start: stdout {lines!r}")
            if lock_path is not None:
                self.assertIsNotNone(singleton.holder(lock_path))
            proc.send_signal(signal.SIGTERM)
            t0 = time.monotonic()
            try:
                code = proc.wait(STOP_S)
            except subprocess.TimeoutExpired:
                self.fail(f"{args} still ran {STOP_S} s after SIGTERM")
            self.assertLess(time.monotonic() - t0, STOP_S)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            reader.join()
            err = proc.stderr.read()
            proc.stdout.close()
            proc.stderr.close()
        self.assertEqual(code, 0, f"{args} ended with {code} after SIGTERM; stderr {err!r}")
        if lock_path is not None:
            self.assertIsNone(singleton.holder(lock_path))

    def test_dashboard_ends_with_exit_0_on_sigterm(self) -> None:
        self._ends_on_sigterm(["top", "--http", "127.0.0.1:0"], "dasteam top:")

    def test_bridge_ends_with_exit_0_on_sigterm(self) -> None:
        self._ends_on_sigterm(["managed", "serve", "--listen", "127.0.0.1:0"], "dasteam managed serve:")

    def test_monitor_ends_with_exit_0_and_releases_lock_on_sigterm(self) -> None:
        self._ends_on_sigterm(["monitor", "--no-github"], "dasteam monitor: ready", python_code=MONITOR_READY,
                              lock_path=self.home / "monitor.lock")


class TestServeUntilSignalled(unittest.TestCase):
    def test_restores_the_previous_handlers(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), lambda *a: None)
        self.addCleanup(server.server_close)
        before = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
        timer = threading.Timer(0.2, os.kill, (os.getpid(), signal.SIGTERM))
        timer.start()
        self.addCleanup(timer.cancel)
        serve_until_signalled(server, poll_interval=0.05)
        self.assertEqual({s: signal.getsignal(s) for s in before}, before)

    def test_a_signal_in_ready_stops_the_loop_once_it_runs(self) -> None:
        # `ready` is what the servers print their startup line from: a supervisor sends SIGTERM on reading
        # it, so the handlers must already be installed there (otherwise the default action kills the process).
        server = ThreadingHTTPServer(("127.0.0.1", 0), lambda *a: None)
        self.addCleanup(server.server_close)
        called: list[bool] = []

        def ready() -> None:
            called.append(True)
            os.kill(os.getpid(), signal.SIGTERM)

        before = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
        serve_until_signalled(server, poll_interval=0.05, ready=ready)
        self.assertEqual(called, [True])
        self.assertEqual({s: signal.getsignal(s) for s in before}, before)


if __name__ == "__main__":
    unittest.main()
