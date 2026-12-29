# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Tests for #6689: HostBridge yield on last managed team destroy and Tmux.kill_server dead socket unlink."""

from __future__ import annotations

import http.client
import io
import json
import os
import shutil
import socket
import stat
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.parse
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon import roles, serve
from dasteam.managed import bridge as bridge_mod
from dasteam.managed.bridge import HostBridge, make_server, serve_bridge
from dasteam.managed.tmux import Tmux
from dasteam.platform import singleton
from dasteam.store.db import LocalStore

HAS_TMUX = shutil.which("tmux") is not None


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_until(check: Any, timeout: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.02)
    return True


def bridge_svc(store: LocalStore, host: str) -> dict[str, Any] | None:
    name = f"bridge:{host}"
    for svc in store.current_services(prefix=name):
        if svc.get("name") == name:
            return svc
    return None


def http_get_status(port: int, path: str, token: str | None = None) -> tuple[int | None, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        hdrs = {"Authorization": f"Bearer {token}"} if token else {}
        conn.request("GET", path, headers=hdrs)
        resp = conn.getresponse()
        return resp.status, resp.read()
    except OSError:
        return None, b""
    finally:
        conn.close()


class TestHostBridgeYield(unittest.TestCase):
    """HostBridge yields cleanly when the last managed team on its host is destroyed."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.home = self.root / "home"
        self.home.mkdir()
        self.files_root = self.root / "files"
        self.files_root.mkdir()
        (self.files_root / "note.txt").write_text("hello from files bridge\n", encoding="utf-8")
        self.enterContext(mock.patch.dict(os.environ, {
            "DASTEAM_HOME": str(self.home),
            "DASTEAM_ALLOW_UNSAFE_FS": "1",
        }))
        for var in ("DASTEAM_URL", "DASTEAM_TOKEN"):
            os.environ.pop(var, None)

    def _cfg(self, toml: str = "") -> Any:
        (self.home / "config.toml").write_text(toml, encoding="utf-8")
        return load_config(home=self.home, allow_unsafe_fs=True)

    def _start_host_bridge(self, store: LocalStore, cfg: Any, host: str, **kw: Any) -> tuple[HostBridge, Any, list[threading.Thread]]:
        hb = HostBridge(store, cfg, host=host, interval_s=0.05, **kw)
        srv = make_server(hb, "127.0.0.1:0")
        t_srv = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_pub = threading.Thread(target=hb.run_publisher, daemon=True)
        t_srv.start()
        t_pub.start()

        def cleanup() -> None:
            hb.stop.set()
            if t_srv.is_alive():
                srv.shutdown()
            srv.server_close()
            t_srv.join(10)
            t_pub.join(10)
            hb.clear_bridge_service()

        self.addCleanup(cleanup)
        return hb, srv, [t_srv, t_pub]

    def test_host_bridge_yields_when_last_managed_team_destroyed(self) -> None:
        cfg = self._cfg()
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        store.create_topic("alpha")
        store.create_topic("beta")
        store.create_managed_team(host="yield-host", topic="alpha", socket="dasteam-alpha", bridge_token="tok-a")
        store.create_managed_team(host="yield-host", topic="beta", socket="dasteam-beta", bridge_token="tok-b")

        with mock.patch("dasteam.managed.tmux.Tmux.running", return_value=False), \
             mock.patch("dasteam.managed.tmux.Tmux.panes", return_value={}):
            hb, _srv, threads = self._start_host_bridge(store, cfg, "yield-host")
            self.assertTrue(wait_until(lambda: set(hb.bridges) == {"alpha", "beta"}))
            svc = bridge_svc(store, "yield-host")
            self.assertIsNotNone(svc)
            assert svc is not None
            self.assertTrue(svc["managed"])

            # Destroying one of two teams drops only that team; HostBridge stays alive.
            store.delete_managed_team(host="yield-host", topic="alpha")
            self.assertTrue(wait_until(lambda: set(hb.bridges) == {"beta"}))
            time.sleep(0.15)
            self.assertFalse(hb.stop.is_set())
            self.assertTrue(all(t.is_alive() for t in threads))

            # Destroying the last team makes HostBridge yield cleanly (server + publisher both exit).
            store.delete_managed_team(host="yield-host", topic="beta")
            self.assertTrue(wait_until(lambda: hb.stop.is_set()), "HostBridge did not set stop on last team destroy")
            for t in threads:
                t.join(5)
                self.assertFalse(t.is_alive(), f"thread {t.name} stayed alive after HostBridge yielded")
            self.assertEqual(hb.bridges, {})

    def test_standalone_host_bridge_waits_before_first_team_then_yields_after_last_destroyed(self) -> None:
        cfg = self._cfg()
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        store.create_topic("alpha")

        with mock.patch("dasteam.managed.tmux.Tmux.running", return_value=False), \
             mock.patch("dasteam.managed.tmux.Tmux.panes", return_value={}):
            hb, _srv, threads = self._start_host_bridge(store, cfg, "standalone-host")
            # Started with 0 teams (standalone `dasteam managed serve`): stays up waiting for first team.
            time.sleep(0.2)
            self.assertFalse(hb.stop.is_set())
            self.assertTrue(all(t.is_alive() for t in threads))

            # First team created -> served.
            store.create_managed_team(host="standalone-host", topic="alpha", socket="dasteam-alpha", bridge_token="tok-a")
            self.assertTrue(wait_until(lambda: set(hb.bridges) == {"alpha"}))
            # The bridge is listed before its first refresh writes the team's URL.
            self.assertTrue(wait_until(lambda: store.managed_team(topic="alpha")["bridge_url"] == hb.url))

            # Last team destroyed -> yields cleanly.
            store.delete_managed_team(host="standalone-host", topic="alpha")
            self.assertTrue(wait_until(lambda: hb.stop.is_set()), "HostBridge did not yield after last team destroyed")
            for t in threads:
                t.join(5)
                self.assertFalse(t.is_alive())

    def test_serve_managed_yields_to_files_on_last_team_destroy_different_listen_addrs(self) -> None:
        """Reproduces #6689 on adagio: [files] listen differs from [managed] listen.
        Destroying the last managed team must yield Role('managed'), release managed-<host>.lock
        and bridge:<host>, and let Role('files') take over cleanly with zero collision alerts."""
        managed_port = free_port()
        files_port = free_port()
        self._verify_serve_handoff("adagio-sim", managed_port, files_port)

    def test_serve_managed_yields_to_files_on_same_listen_addr(self) -> None:
        """Same handoff when [files] and [managed] share the exact same listen address/port."""
        shared_port = free_port()
        self._verify_serve_handoff("shared-port-host", shared_port, shared_port)

    def _verify_serve_handoff(self, host: str, managed_port: int, files_port: int) -> None:
        cfg = self._cfg(
            f'[web]\nenabled = false\n'
            f'[managed]\nlisten = "127.0.0.1:{managed_port}"\n'
            f'[files]\nlisten = "127.0.0.1:{files_port}"\nroots = ["{self.files_root}"]\n'
        )
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        store.create_topic("alpha")
        store.create_topic("beta")
        store.create_managed_team(host=host, topic="alpha", socket="dasteam-alpha", bridge_token="tok-a")

        stop = threading.Event()
        err = io.StringIO()
        real_hb_init = HostBridge.__init__
        real_b_init = bridge_mod.Bridge.__init__

        def fast_hb_init(self_hb: HostBridge, *args: Any, **kwargs: Any) -> None:
            kwargs.setdefault("interval_s", 0.05)
            real_hb_init(self_hb, *args, **kwargs)

        def fast_b_init(self_b: bridge_mod.Bridge, *args: Any, **kwargs: Any) -> None:
            kwargs.setdefault("interval_s", 0.05)
            real_b_init(self_b, *args, **kwargs)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": host}), \
             mock.patch.object(serve, "POLL_S", 0.05), \
             mock.patch.object(serve, "BACKOFF_FIRST_S", 0.05), \
             mock.patch.object(serve, "BACKOFF_MAX_S", 0.1), \
             mock.patch.object(HostBridge, "__init__", fast_hb_init), \
             mock.patch.object(bridge_mod.Bridge, "__init__", fast_b_init), \
             mock.patch("dasteam.managed.tmux.Tmux.running", return_value=False), \
             mock.patch("dasteam.managed.tmux.Tmux.panes", return_value={}):
            ctrl = roles.Control(cfg, "default")
            managed_lock = ctrl.lock_path("managed")
            files_lock = ctrl.lock_path("files")

            def run() -> None:
                with redirect_stderr(err):
                    serve.serve(cfg, stop=stop, roles=[roles.ROLES["managed"], roles.ROLES["files"]])

            t = threading.Thread(target=run, daemon=True)
            t.start()
            self.addCleanup(lambda: (stop.set(), t.join(20)))

            # 1. Initially Role("managed") owns bridge:<host> and managed-<host>.lock.
            self.assertTrue(
                wait_until(lambda: (bridge_svc(store, host) or {}).get("url") == f"http://127.0.0.1:{managed_port}"),
                err.getvalue(),
            )
            self.assertTrue(bridge_svc(store, host)["managed"])
            self.assertIsNotNone(singleton.holder(managed_lock))
            self.assertIsNone(singleton.holder(files_lock))

            # 2. Destroy last managed team -> managed yields, releases lock + bridge:<host>, files takes over!
            store.delete_managed_team(host=host, topic="alpha")
            self.assertTrue(
                wait_until(lambda: singleton.holder(managed_lock) is None),
                f"managed lock still held after last team destroyed:\n{err.getvalue()}",
            )
            self.assertTrue(
                wait_until(
                    lambda: (svc := bridge_svc(store, host)) is not None
                    and svc.get("url") == f"http://127.0.0.1:{files_port}"
                    and svc.get("managed") is False
                ),
                f"files bridge did not take over bridge:{host}:\n{err.getvalue()}",
            )
            self.assertIsNotNone(singleton.holder(files_lock))
            if managed_port != files_port:
                self.assertIsNone(http_get_status(managed_port, "/state")[0])

            # File-only bridge serves configured roots cleanly.
            svc_files = bridge_svc(store, host)
            assert svc_files is not None
            q = urllib.parse.urlencode({"path": str(self.files_root / "note.txt")})
            status, body = http_get_status(files_port, f"/host/file?{q}", token=svc_files["token"])
            self.assertEqual(status, 200, body)
            self.assertEqual(json.loads(body)["text"], "hello from files bridge\n")

            # No bridge_name_collision alerts during managed -> files handoff!
            collisions = [a for a in store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
            self.assertEqual(collisions, [], f"unexpected bridge_name_collision alerts: {collisions}\n{err.getvalue()}")

            # 3. Create a new managed team -> files yields cleanly and managed takes back over!
            store.create_managed_team(host=host, topic="beta", socket="dasteam-beta", bridge_token="tok-b")
            self.assertTrue(
                wait_until(lambda: singleton.holder(files_lock) is None),
                f"files lock still held after new team created:\n{err.getvalue()}",
            )
            self.assertTrue(
                wait_until(
                    lambda: (svc := bridge_svc(store, host)) is not None
                    and svc.get("url") == f"http://127.0.0.1:{managed_port}"
                    and svc.get("managed") is True
                ),
                f"managed bridge did not resume after new team created:\n{err.getvalue()}",
            )
            self.assertIsNotNone(singleton.holder(managed_lock))
            collisions_after = [a for a in store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
            self.assertEqual(collisions_after, [], f"unexpected collision alerts on resume: {collisions_after}")

            stop.set()
            t.join(20)
            self.assertFalse(t.is_alive())
            self.assertIsNone(singleton.holder(managed_lock))
            self.assertIsNone(singleton.holder(files_lock))

    def test_serve_bridge_yield_when_empty_returns_immediately_when_no_teams(self) -> None:
        cfg = self._cfg()
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "empty-host"}):
            rc = serve_bridge(store, cfg, "127.0.0.1:0", yield_when_empty=True)
        self.assertEqual(rc, 0)
        self.assertIsNone(bridge_svc(store, "empty-host"))

    def test_serve_managed_yields_when_managed_disabled_in_config(self) -> None:
        managed_port = free_port()
        files_port = free_port()
        host = "disable-sim"
        cfg_path = self.home / "config.toml"
        cfg = self._cfg(
            f'[web]\nenabled = false\n'
            f'[managed]\nlisten = "127.0.0.1:{managed_port}"\n'
            f'[files]\nlisten = "127.0.0.1:{files_port}"\nroots = ["{self.files_root}"]\n'
        )
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        store.create_topic("alpha")
        store.create_managed_team(host=host, topic="alpha", socket="dasteam-alpha", bridge_token="tok-a")

        stop = threading.Event()
        err = io.StringIO()
        real_hb_init = HostBridge.__init__
        real_b_init = bridge_mod.Bridge.__init__

        def fast_hb_init(self_hb: HostBridge, *args: Any, **kwargs: Any) -> None:
            kwargs.setdefault("interval_s", 0.05)
            real_hb_init(self_hb, *args, **kwargs)

        def fast_b_init(self_b: bridge_mod.Bridge, *args: Any, **kwargs: Any) -> None:
            kwargs.setdefault("interval_s", 0.05)
            real_b_init(self_b, *args, **kwargs)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": host}), \
             mock.patch.object(serve, "POLL_S", 0.05), \
             mock.patch.object(serve, "BACKOFF_FIRST_S", 0.05), \
             mock.patch.object(serve, "BACKOFF_MAX_S", 0.1), \
             mock.patch.object(HostBridge, "__init__", fast_hb_init), \
             mock.patch.object(bridge_mod.Bridge, "__init__", fast_b_init), \
             mock.patch("dasteam.managed.tmux.Tmux.running", return_value=False), \
             mock.patch("dasteam.managed.tmux.Tmux.panes", return_value={}):
            ctrl = roles.Control(cfg, "default")
            managed_lock = ctrl.lock_path("managed")
            files_lock = ctrl.lock_path("files")

            def run() -> None:
                with redirect_stderr(err):
                    serve.serve(cfg, stop=stop, roles=[roles.ROLES["managed"], roles.ROLES["files"]])

            t = threading.Thread(target=run, daemon=True)
            t.start()
            self.addCleanup(lambda: (stop.set(), t.join(20)))

            self.assertTrue(
                wait_until(lambda: (bridge_svc(store, host) or {}).get("url") == f"http://127.0.0.1:{managed_port}"),
                err.getvalue(),
            )
            # Disable [managed] in config.toml while running -> managed yields, files takes over without collision.
            cfg_path.write_text(
                f'[web]\nenabled = false\n'
                f'[managed]\nenabled = false\nlisten = "127.0.0.1:{managed_port}"\n'
                f'[files]\nlisten = "127.0.0.1:{files_port}"\nroots = ["{self.files_root}"]\n',
                encoding="utf-8",
            )
            os.utime(cfg_path, (time.time() + 5, time.time() + 5))
            self.assertTrue(
                wait_until(lambda: singleton.holder(managed_lock) is None),
                f"managed lock still held after [managed] enabled=false:\n{err.getvalue()}",
            )
            self.assertTrue(
                wait_until(
                    lambda: (svc := bridge_svc(store, host)) is not None
                    and svc.get("url") == f"http://127.0.0.1:{files_port}"
                    and svc.get("managed") is False
                ),
                f"files bridge did not take over after [managed] enabled=false:\n{err.getvalue()}",
            )
            self.assertIsNotNone(singleton.holder(files_lock))
            collisions = [a for a in store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
            self.assertEqual(collisions, [])

            stop.set()
            t.join(20)
            self.assertFalse(t.is_alive())


class TestTmuxKillServerSocketUnlink(unittest.TestCase):
    """Tmux.kill_server() unlinks dead socket inodes without touching live servers or non-sockets."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.tmuxdir = Path(self.tmp.name) / "t"
        self.tmuxdir.mkdir()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("DASTEAM_", "TMUX"))}
        self.env["TMUX_TMPDIR"] = str(self.tmuxdir)

    def _tmux(self, name: str) -> Tmux:
        return Tmux(name, env=self.env)

    @unittest.skipUnless(HAS_TMUX, "needs tmux")
    def test_kill_server_unlinks_dead_socket_without_touching_other_live_team(self) -> None:
        alpha = self._tmux("dasteam-alpha")
        beta = self._tmux("dasteam-beta")
        self.addCleanup(alpha.kill_server)
        self.addCleanup(beta.kill_server)

        alpha.start_server()
        beta.start_server()
        self.assertTrue(alpha.running())
        self.assertTrue(beta.running())
        self.assertTrue(alpha.socket_path().exists())
        self.assertTrue(beta.socket_path().exists())

        alpha.kill_server()
        self.assertFalse(alpha.running())
        self.assertFalse(alpha.socket_path().exists(), f"dead socket inode left behind: {alpha.socket_path()}")
        self.assertTrue(beta.running(), "other team's tmux server must remain running")
        self.assertTrue(beta.socket_path().exists(), "other team's live socket must remain intact")

        beta.kill_server()
        self.assertFalse(beta.running())
        self.assertFalse(beta.socket_path().exists(), f"dead socket inode left behind: {beta.socket_path()}")

    def test_kill_server_unlinks_stale_dead_socket_left_on_disk(self) -> None:
        tm = self._tmux("dasteam-stale")
        path = tm.socket_path()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        # Create a real dead Unix domain socket inode (closed immediately, just like tmux 3.4 leaves behind).
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.bind(str(path))
        self.assertTrue(stat.S_ISSOCK(path.lstat().st_mode))

        fake_dead = subprocess.CompletedProcess([], 1, "", "error connecting (Connection refused)\n")
        with mock.patch.object(Tmux, "run", return_value=fake_dead):
            tm.kill_server()
        self.assertFalse(path.exists(), "dead socket inode was not unlinked by kill_server()")

    def test_kill_server_never_unlinks_live_server_socket(self) -> None:
        tm = self._tmux("dasteam-live")
        path = tm.socket_path()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.bind(str(path))
            s.listen(1)
            # Simulate kill-server failing to stop a still-live server (`running()` stays True).
            fake_ok = subprocess.CompletedProcess([], 0, "", "")
            with mock.patch.object(Tmux, "run", return_value=fake_ok):
                tm.kill_server()
            self.assertTrue(path.exists(), "live server socket must NEVER be unlinked")

    def test_kill_server_never_unlinks_regular_file_or_symlink(self) -> None:
        fake_dead = subprocess.CompletedProcess([], 1, "", "no server running\n")

        reg = self._tmux("dasteam-regular")
        reg_path = reg.socket_path()
        reg_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        reg_path.write_text("not a socket\n", encoding="utf-8")
        with mock.patch.object(Tmux, "run", return_value=fake_dead):
            reg.kill_server()
        self.assertTrue(reg_path.is_file(), "regular file must never be unlinked")

        target_sock = reg_path.parent / "real-other.sock"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.bind(str(target_sock))
        link = self._tmux("dasteam-link")
        link_path = link.socket_path()
        link_path.symlink_to(target_sock)
        with mock.patch.object(Tmux, "run", return_value=fake_dead):
            link.kill_server()
        self.assertTrue(link_path.is_symlink(), "symlink must never be unlinked")
        self.assertTrue(target_sock.exists(), "symlink target must never be unlinked")

    def test_kill_server_ignores_missing_socket_and_unlink_race(self) -> None:
        tm = self._tmux("dasteam-missing")
        fake_dead = subprocess.CompletedProcess([], 1, "", "no server running\n")
        with mock.patch.object(Tmux, "run", return_value=fake_dead):
            tm.kill_server()  # must not raise when socket does not exist

        # Also ignore FileNotFoundError if another process unlinked the socket in a race.
        path = tm.socket_path()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.bind(str(path))
        with mock.patch.object(Tmux, "run", return_value=fake_dead), \
             mock.patch.object(Path, "unlink", side_effect=FileNotFoundError("already gone")):
            tm.kill_server()


if __name__ == "__main__":
    unittest.main()
