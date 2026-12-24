# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Keep-awake on macOS (`platform/keepawake.py`), `[machine] keep_awake`, `status`, and remote-store `up`."""

from __future__ import annotations

import io
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon import roles, serve
from dasteam.daemon.server import start_daemon
from dasteam.platform import keepawake, process
from dasteam.queue.worker import QueueWorker
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import host_name


class _FakeProc:
    def __init__(self, pid: int = 43210) -> None:
        self.pid = pid
        self.terminated = False
        self.waited = False
        self._rc: int | None = None

    def poll(self) -> int | None:
        return self._rc

    def terminate(self) -> None:
        self.terminated = True
        self._rc = -15

    def wait(self, timeout: float | None = None) -> int:
        self.waited = True
        if self._rc is None:
            self._rc = 0
        return self._rc


class TestKeepAwake(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
        env["XDG_CONFIG_HOME"] = str(Path(tmp.name) / "xdg")
        self.enterContext(mock.patch.dict(os.environ, env, clear=True))

    def test_command_line(self) -> None:
        self.assertEqual(
            keepawake.command(4242),
            ["/usr/bin/caffeinate", "-i", "-s", "-w", "4242"],
        )
        self.assertEqual(
            keepawake.command(),
            ["/usr/bin/caffeinate", "-i", "-s", "-w", str(os.getpid())],
        )

    def test_noop_on_non_darwin(self) -> None:
        with mock.patch.object(sys, "platform", "linux"), \
                mock.patch.object(subprocess, "Popen") as popen:
            with keepawake.KeepAwake(enabled=True, pid=1234) as ka:
                self.assertFalse(ka.active)
                self.assertIsNone(ka.helper_pid)
            popen.assert_not_called()
            self.assertIsNone(keepawake.active_pid(os.getpid()))

    def test_darwin_starts_and_stops_caffeinate(self) -> None:
        fake = _FakeProc(pid=54321)
        with mock.patch.object(sys, "platform", "darwin"), \
                mock.patch.object(Path, "is_file", return_value=True), \
                mock.patch.object(subprocess, "Popen", return_value=fake) as popen:
            with keepawake.KeepAwake(enabled=True, pid=9876) as ka:
                self.assertTrue(ka.active)
                self.assertEqual(ka.helper_pid, 54321)
                popen.assert_called_once_with(
                    ["/usr/bin/caffeinate", "-i", "-s", "-w", "9876"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    close_fds=True,
                )
            self.assertTrue(fake.terminated)
            self.assertTrue(fake.waited)
            self.assertFalse(ka.active)

    def test_disabled_toggle_and_config_parsing(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            self.assertTrue(load_config(home=home, allow_unsafe_fs=True).machine.keep_awake)
            (home / "config.toml").write_text("[machine]\nkeep_awake = false\n", encoding="utf-8")
            self.assertFalse(load_config(home=home, allow_unsafe_fs=True).machine.keep_awake)
            (home / "config.toml").write_text('[machine]\nkeep_awake = "no"\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "machine.keep_awake must be true or false"):
                load_config(home=home, allow_unsafe_fs=True)

        with mock.patch.object(sys, "platform", "darwin"), \
                mock.patch.object(Path, "is_file", return_value=True), \
                mock.patch.object(subprocess, "Popen") as popen:
            with keepawake.KeepAwake(enabled=False, pid=9876) as ka:
                self.assertFalse(ka.active)
            popen.assert_not_called()

    def test_active_pid_reads_caffeinate_child_on_darwin(self) -> None:
        with mock.patch.object(sys, "platform", "darwin"), \
                mock.patch.object(process, "children", return_value=[(101, "python3"), (202, "caffeinate")]):
            self.assertEqual(keepawake.active_pid(50), 202)
        with mock.patch.object(sys, "platform", "darwin"), \
                mock.patch.object(process, "children", return_value=[(101, "python3")]):
            self.assertIsNone(keepawake.active_pid(50))

    def test_serve_and_worker_wire_keep_awake(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            (home / "bare").mkdir()
            for enabled in (True, False):
                (home / "config.toml").write_text(
                    f"[machine]\nkeep_awake = {str(enabled).lower()}\nremote = \"{home}/bare\"\n"
                    f"[queues.q.worker]\ncheckouts = \"{home}/checkouts\"\n",
                    encoding="utf-8",
                )
                cfg = load_config(home=home, allow_unsafe_fs=True)

                # serve() wires KeepAwake with config.machine.keep_awake
                seen_serve: list[bool] = []
                real_ka = keepawake.KeepAwake

                def record_serve(*, enabled: bool = True, pid: int | None = None) -> keepawake.KeepAwake:
                    seen_serve.append(enabled)
                    return real_ka(enabled=False, pid=pid)

                stop = threading.Event()
                stop.set()
                with mock.patch.object(serve, "KeepAwake", side_effect=record_serve), \
                        redirect_stderr(io.StringIO()):
                    serve.serve(cfg, stop=stop, roles=[])
                self.assertEqual(seen_serve, [enabled])

                # QueueWorker.serve() wires KeepAwake (disabled for once=True, enabled=config for once=False)
                store = LocalStore(cfg)
                try:
                    with mock.patch("dasteam.queue.worker.cpu_seconds_readable", return_value=True):
                        wk = QueueWorker(store, cfg, queue_name="q", work_home=home)
                    seen_worker: list[bool] = []

                    def record_worker(*, enabled: bool = True, pid: int | None = None) -> keepawake.KeepAwake:
                        seen_worker.append(enabled)
                        return real_ka(enabled=False, pid=pid)

                    with mock.patch("dasteam.queue.worker.KeepAwake", side_effect=record_worker), \
                            mock.patch.object(wk, "tick", side_effect=lambda: setattr(wk, "_stop", True)), \
                            mock.patch.object(wk, "_start_sse_watcher"), \
                            redirect_stderr(io.StringIO()):
                        wk._stop = False
                        wk.serve(once=False)
                        wk._stop = False
                        wk.serve(once=True)
                    self.assertEqual(seen_worker, [enabled, False])
                finally:
                    store.close()

    def test_status_shows_keep_awake_only_for_local_serve_and_worker(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            cfg = load_config(home=Path(d), allow_unsafe_fs=True)
            c = roles.Control(cfg, "default")
            h_here = {"host": host_name(), "pid": 777, "commit": "abcdef1234567890"}
            h_other = {"host": "other-host", "pid": 777, "commit": "abcdef1234567890"}
            with mock.patch.object(keepawake, "active_pid", return_value=888):
                self.assertIn("keep-awake (pid 888)", c.describe(roles.ROLES["serve"], h_here))
                self.assertIn("keep-awake (pid 888)", c.describe(roles.ROLES["worker"], h_here))
                self.assertNotIn("keep-awake", c.describe(roles.ROLES["dispatcher"], h_here))
                self.assertNotIn("keep-awake", c.describe(roles.ROLES["serve"], h_other))
            with mock.patch.object(keepawake, "active_pid", return_value=None):
                self.assertNotIn("keep-awake", c.describe(roles.ROLES["serve"], h_here))
                self.assertNotIn("keep-awake", c.describe(roles.ROLES["worker"], h_here))

    def test_dasteam_up_exits_nonzero_when_remote_store_unreachable(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            store_home = Path(d) / "store"
            host_home = Path(d) / "host"
            store_home.mkdir()
            host_home.mkdir()
            srv, _ = start_daemon(load_config(home=store_home, allow_unsafe_fs=True),
                                  host="127.0.0.1", port=0, token="tok")
            t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            t.start()
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            (host_home / "config.toml").write_text(
                f'url = "{url}"\ndaemon_token = "tok"\n[web]\nenabled = false\n',
                encoding="utf-8",
            )
            try:
                cfg = load_config(home=host_home, allow_unsafe_fs=True)
                self.assertTrue(RemoteStore(cfg, url).health()["ok"])
            finally:
                srv.shutdown()
                srv.server_close()
                t.join(timeout=2.0)

            env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
            env["DASTEAM_HOME"] = str(host_home)
            env["DASTEAM_ALLOW_UNSAFE_FS"] = "1"
            env["XDG_CONFIG_HOME"] = str(Path(d) / "xdg")
            with mock.patch.dict(os.environ, env, clear=True):
                for argv in (["up"], ["up", "serve"]):
                    out = io.StringIO()
                    with redirect_stdout(out), redirect_stderr(out):
                        rc = run_cli(argv)
                    self.assertEqual(rc, 1, out.getvalue())
                    self.assertIn(f"store server at {url} is unreachable", out.getvalue())
                # Nothing was started while the store server was unreachable.
                from dasteam.platform import singleton
                self.assertIsNone(singleton.holder(roles.Control(cfg, "default").lock_path("serve")))


if __name__ == "__main__":
    unittest.main()
