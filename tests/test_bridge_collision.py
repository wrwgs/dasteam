# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Host-keyed file bridges (`bridge:<host>`), host-stamped links, legacy shared-worker resolution,
and same-host-name collision protection (#6575 / Venus #91629)."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
import socket
import tempfile
import threading
import time
import unittest
import urllib.parse
from contextlib import redirect_stderr
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.adapters.md_files_hook import evaluate_md_files
from dasteam.config import load_config
from dasteam.daemon import roles, serve
from dasteam.daemon.monitor import TeamMonitor
from dasteam.daemon.server import start_daemon
from dasteam.managed.bridge import Bridge, HostBridge, make_server
from dasteam.msg import cli as msg_cli
from dasteam.platform.metrics import HostSampler
from dasteam.queue import cli as queue_cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect as collect_snapshot
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from dasteam.util import Conflict

PNG_1X1 = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\x0bIDATx\x9cc`\x00\x00"
    b"\x00\x02\x00\x01\xe2!\xbc3\x00\x00\x00\x00IEND\xaeB`\x82"
)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_until(check, timeout: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.02)
    return True


def bridge_svc(store, host: str) -> dict | None:
    name = f"bridge:{host}"
    for svc in store.current_services(prefix=name):
        if svc.get("name") == name:
            return svc
    return None


class TestBridgeCollisionStore(unittest.TestCase):
    """Store-level ownership enforcement when two live hosts genuinely share the same `<host>` name."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.store_home = self.root / "store"
        self.store_home.mkdir()
        self.cfg = load_config(home=self.store_home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)

    def test_two_live_hosts_sharing_host_name_refused_without_overwrite(self) -> None:
        self.store.report_service(
            name="bridge:dup-node",
            data={
                "host": "dup-node",
                "machine": "shared-worker",
                "url": "http://10.0.0.5:8767",
                "token": "tok-a",
                "managed": False,
                "instance_id": "inst-a",
                "os_host": "vm-alpha",
                "managed_host": "dup-node",
                "boot_id": "boot-alpha",
                "home": "/home/u/.dasteam-a",
                "pid": 1001,
            },
            fresh_s=300.0,
        )

        with self.assertRaises(Conflict) as ctx:
            self.store.report_service(
                name="bridge:dup-node",
                data={
                    "host": "dup-node",
                    "machine": "shared-worker",
                    "url": "http://10.0.0.6:8767",
                    "token": "tok-b",
                    "managed": False,
                    "instance_id": "inst-b",
                    "os_host": "vm-beta",
                    "managed_host": "dup-node",
                    "boot_id": "boot-beta",
                    "home": "/home/u/.dasteam-b",
                    "pid": 2002,
                },
                fresh_s=300.0,
            )

        err = str(ctx.exception)
        self.assertIn("bridge:dup-node", err)
        self.assertIn("http://10.0.0.5:8767", err)
        self.assertIn("http://10.0.0.6:8767", err)
        self.assertIn("DASTEAM_HOST_NAME", err)

        svc = bridge_svc(self.store, "dup-node")
        assert svc is not None
        self.assertEqual(svc["url"], "http://10.0.0.5:8767")
        self.assertEqual(svc["token"], "tok-a")
        self.assertEqual(svc["instance_id"], "inst-a")

        # Visible alert was raised and deduplicates on repeated collision:
        alerts = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["dedup_key"], "bridge_name_collision:dup-node")

        with self.assertRaises(Conflict):
            self.store.report_service(
                name="bridge:dup-node",
                data={
                    "host": "dup-node",
                    "machine": "shared-worker",
                    "url": "http://10.0.0.6:8767",
                    "token": "tok-b",
                    "managed": False,
                    "instance_id": "inst-b",
                    "os_host": "vm-beta",
                    "managed_host": "dup-node",
                    "boot_id": "boot-beta",
                    "home": "/home/u/.dasteam-b",
                    "pid": 2002,
                },
                fresh_s=300.0,
            )
        alerts2 = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
        self.assertEqual(len(alerts2), 1)
        self.assertEqual(alerts2[0]["id"], alerts[0]["id"])

        # A third distinct VM colliding replaces the alert (items grew):
        with self.assertRaises(Conflict):
            self.store.report_service(
                name="bridge:dup-node",
                data={
                    "host": "dup-node",
                    "machine": "shared-worker",
                    "url": "http://10.0.0.7:8767",
                    "token": "tok-c",
                    "managed": False,
                    "instance_id": "inst-c",
                    "os_host": "vm-gamma",
                    "managed_host": "dup-node",
                    "boot_id": "boot-gamma",
                    "home": "/home/u/.dasteam-c",
                    "pid": 3003,
                },
                fresh_s=300.0,
            )
        alerts3 = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
        self.assertEqual(len(alerts3), 1)
        self.assertNotEqual(alerts3[0]["id"], alerts[0]["id"])

    def test_same_loopback_url_different_os_host_or_boot_id_collides_and_same_host_restarts(self) -> None:
        base = {
            "host": "loop-box",
            "machine": "shared-worker",
            "url": "http://127.0.0.1:8767",
            "token": "tok-1",
            "managed": False,
            "instance_id": "inst-1",
            "os_host": "vm-one",
            "managed_host": "loop-box",
            "boot_id": "boot-1",
            "home": "/home/u/.dasteam",
            "pid": 100,
        }
        self.store.report_service(name="bridge:loop-box", data=base, fresh_s=300.0)

        # Different OS hostname on same loopback URL -> Conflict:
        with self.assertRaises(Conflict):
            self.store.report_service(
                name="bridge:loop-box",
                data={**base, "token": "tok-2", "instance_id": "inst-2", "os_host": "vm-two"},
                fresh_s=300.0,
            )

        # Identical OS hostname + home + loopback URL, different boot_id (cloned VM) -> Conflict:
        with self.assertRaises(Conflict):
            self.store.report_service(
                name="bridge:loop-box",
                data={**base, "token": "tok-3", "instance_id": "inst-3", "boot_id": "boot-2"},
                fresh_s=300.0,
            )

        # Same host + same loopback URL + same boot_id (unclean restart after crash) -> Allowed:
        self.store.report_service(
            name="bridge:loop-box",
            data={**base, "token": "tok-restarted", "instance_id": "inst-4", "pid": 200},
            fresh_s=300.0,
        )
        svc = bridge_svc(self.store, "loop-box")
        assert svc is not None
        self.assertEqual(svc["token"], "tok-restarted")
        self.assertEqual(svc["instance_id"], "inst-4")

    def test_same_host_non_loopback_hard_reboot_allowed(self) -> None:
        base = {
            "host": "lan-box",
            "machine": "shared-worker",
            "url": "http://10.0.0.5:8767",
            "token": "tok-1",
            "managed": False,
            "instance_id": "inst-1",
            "os_host": "vm-one",
            "managed_host": "lan-box",
            "boot_id": "boot-before-reboot",
            "home": "/home/u/.dasteam",
            "pid": 100,
        }
        self.store.report_service(name="bridge:lan-box", data=base, fresh_s=300.0)

        self.store.report_service(
            name="bridge:lan-box",
            data={**base, "token": "tok-after-reboot", "instance_id": "inst-2", "boot_id": "boot-after-reboot"},
            fresh_s=300.0,
        )
        svc = bridge_svc(self.store, "lan-box")
        assert svc is not None
        self.assertEqual(svc["token"], "tok-after-reboot")

    def test_stale_takeover_and_non_owner_clear_refusal(self) -> None:
        self.store.report_service(
            name="bridge:takeover-box",
            data={
                "host": "takeover-box",
                "machine": "shared-worker",
                "url": "http://10.0.0.5:8767",
                "token": "tok-a",
                "managed": False,
                "instance_id": "inst-a",
                "os_host": "vm-alpha",
                "managed_host": "takeover-box",
                "boot_id": "boot-a",
                "home": "/home/u/.dasteam-a",
            },
            fresh_s=300.0,
        )

        # Non-owner clear (different instance_id, or legacy clear without instance_id) must be refused:
        for bad_clear in (
            {"host": "takeover-box", "url": "", "token": "", "managed": False, "offline": True, "instance_id": "inst-b"},
            {"host": "takeover-box", "url": "", "token": "", "managed": False, "offline": True},
        ):
            with self.assertRaises(Conflict):
                self.store.report_service(name="bridge:takeover-box", data=bad_clear, fresh_s=-1.0)
        self.assertEqual(bridge_svc(self.store, "takeover-box")["token"], "tok-a")

        # Legacy un-upgraded client with different URL is also refused:
        with self.assertRaises(Conflict):
            self.store.report_service(
                name="bridge:takeover-box",
                data={"host": "takeover-box", "url": "http://10.0.0.9:8767", "token": "tok-legacy", "managed": False},
                fresh_s=300.0,
            )
        self.assertEqual(bridge_svc(self.store, "takeover-box")["token"], "tok-a")

        # Simulate expiry of first bridge's heartbeat -> second VM takes over cleanly:
        with self.store._tx(write=True) as conn:
            conn.execute(
                "UPDATE service_status SET fresh_until = ? WHERE name = ?",
                (time.time() - 5.0, "bridge:takeover-box"),
            )

        self.store.report_service(
            name="bridge:takeover-box",
            data={
                "host": "takeover-box",
                "machine": "shared-worker",
                "url": "http://10.0.0.6:8767",
                "token": "tok-b",
                "managed": False,
                "instance_id": "inst-b",
                "os_host": "vm-beta",
                "managed_host": "takeover-box",
                "boot_id": "boot-b",
                "home": "/home/u/.dasteam-b",
            },
            fresh_s=300.0,
        )
        svc = bridge_svc(self.store, "takeover-box")
        assert svc is not None
        self.assertEqual(svc["url"], "http://10.0.0.6:8767")
        self.assertEqual(svc["token"], "tok-b")

        # Owner clear with matching instance_id succeeds:
        self.store.report_service(
            name="bridge:takeover-box",
            data={"host": "takeover-box", "url": "", "token": "", "managed": False, "offline": True, "instance_id": "inst-b"},
            fresh_s=-1.0,
        )
        self.assertIsNone(bridge_svc(self.store, "takeover-box"))

    def test_monitor_auto_resolves_bridge_collision_alert_when_cleared(self) -> None:
        self.store.report_service(
            name="bridge:mon-box",
            data={"host": "mon-box", "url": "http://10.0.0.5:8767", "token": "t1", "instance_id": "i1", "os_host": "vm1"},
            fresh_s=300.0,
        )
        with self.assertRaises(Conflict):
            self.store.report_service(
                name="bridge:mon-box",
                data={"host": "mon-box", "url": "http://10.0.0.6:8767", "token": "t2", "instance_id": "i2", "os_host": "vm2"},
                fresh_s=300.0,
            )

        mon = TeamMonitor(self.store, self.cfg)
        mon.check_once()
        open_alerts = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
        self.assertEqual(len(open_alerts), 1)

        with self.store._tx(write=True) as conn:
            conn.execute(
                "UPDATE service_status SET fresh_until = ? WHERE name = ?",
                (time.time() - 5.0, "bridge_collision:mon-box"),
            )
        mon.check_once()
        open_alerts_after = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
        self.assertEqual(open_alerts_after, [])


class TestHostKeyedBridgesStampingAndLegacyResolution(unittest.TestCase):
    """End-to-end tests for Venus #91629:
    1. Bridges register under `bridge:<host>` (`DASTEAM_HOST_NAME` / hostname) with `machine` metadata.
    2. `msg`, `queue`, and `md_files_hook` stamp with host name, never shared `[machine] name`.
    3. Machines card keeps `[machine] name`.
    4. Legacy shared worker-name links resolve iff 1 bridge has the path readable (0 -> 404, >1 -> 409 ambiguous).
    5. Genuine duplicate `<host>` collisions are still refused and alerted without overwriting the active owner.
    """

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()

        self.store_home = self.root / "store-home"
        self.home_a = self.root / "node-a-home"
        self.home_b = self.root / "node-b-home"
        self.home_dash = self.root / "dash-home"
        self.root_a = self.root / "files-a"
        self.root_b = self.root / "files-b"
        self.root_common = self.root / "files-common"
        for p in (self.store_home, self.home_a, self.home_b, self.home_dash, self.root_a, self.root_b, self.root_common):
            p.mkdir()

        (self.root_a / "only-a.md").write_text("from node a\n", encoding="utf-8")
        (self.root_a / "shot-a.png").write_bytes(PNG_1X1)
        (self.root_b / "only-b.md").write_text("from node b\n", encoding="utf-8")
        (self.root_common / "both.md").write_text("visible on both containers\n", encoding="utf-8")
        self.outside_file = self.root / "outside.md"
        self.outside_file.write_text("not in any root\n", encoding="utf-8")

        self.store_srv, _ = start_daemon(
            load_config(home=self.store_home, allow_unsafe_fs=True),
            host="127.0.0.1",
            port=0,
            token="store-tok",
        )
        self.store_thread = threading.Thread(
            target=self.store_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.store_thread.start()
        self.addCleanup(self._stop_server, self.store_srv, self.store_thread)
        self.store_url = f"http://127.0.0.1:{self.store_srv.server_address[1]}"

        (self.home_dash / "config.toml").write_text(
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            '[machine]\nname = "dash-worker"\n[web]\nlisten = "127.0.0.1:0"\n',
            encoding="utf-8",
        )
        self.cfg_dash = load_config(home=self.home_dash, allow_unsafe_fs=True)
        self.store_dash = RemoteStore(self.cfg_dash, self.store_url)
        self.dash = Dashboard(self.store_dash, self.cfg_dash, interval_s=0.5)
        self.dash_srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dash, LOCAL_HOSTS))
        self.dash_srv.daemon_threads = True
        self.dash_port = self.dash_srv.server_address[1]
        self.dash_thread = threading.Thread(
            target=self.dash_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.dash_thread.start()
        self.addCleanup(self._stop_server, self.dash_srv, self.dash_thread)
        self.addCleanup(self.dash.close)

    @staticmethod
    def _stop_server(srv: ThreadingHTTPServer, thread: threading.Thread) -> None:
        if thread.is_alive():
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=5.0)

    def dash_get(
        self, path: str, *, headers: dict[str, str] | None = None, with_token: bool = True
    ) -> tuple[int, http.client.HTTPMessage, bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.dash_port, timeout=5)
        hdrs = {"Host": f"localhost:{self.dash_port}"}
        if with_token:
            hdrs["X-Dasteam-Token"] = self.dash.token
        if headers:
            hdrs.update(headers)
        resp = None
        try:
            conn.request("GET", path, headers=hdrs)
            resp = conn.getresponse()
            return resp.status, resp.headers, resp.read()
        finally:
            if resp is not None:
                resp.close()
            conn.close()

    def dash_save(
        self, machine: str, path: Path, text: str, version: str
    ) -> tuple[int, http.client.HTTPMessage, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.dash_port, timeout=5)
        resp = None
        try:
            conn.request(
                "POST",
                f"/file/{machine}",
                body=json.dumps({"path": str(path), "text": text, "version": version}),
                headers={"Host": f"localhost:{self.dash_port}", "X-Dasteam-Token": self.dash.token},
            )
            resp = conn.getresponse()
            return resp.status, resp.headers, json.loads(resp.read())
        finally:
            if resp is not None:
                resp.close()
            conn.close()

    def _write_node_cfg(
        self,
        home: Path,
        worker_machine: str,
        roots: list[Path],
        *,
        listen: str | None = None,
        checkouts: Path | None = None,
    ) -> None:
        listen_line = f'listen = "{listen}"\n' if listen else ""
        checkouts_line = f'checkouts = "{checkouts}"\n' if checkouts else ""
        roots_toml = ", ".join(f'"{r}"' for r in roots)
        (home / "config.toml").write_text(
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            f'[machine]\nname = "{worker_machine}"\n{checkouts_line}'
            f'[web]\nenabled = false\n'
            f'[files]\n{listen_line}roots = [{roots_toml}]\n',
            encoding="utf-8",
        )

    def test_shared_worker_containers_register_by_host_and_legacy_worker_links_resolve_strictly(self) -> None:
        """Two containers (`node-a`, `node-b`) sharing `[machine] name = "shared-worker"`:
        - register distinct `bridge:node-a` and `bridge:node-b` services with `machine = "shared-worker"`
        - serve direct links (`/file/node-a`, `/file/node-b`) simultaneously with zero collision
        - resolve legacy `shared-worker:<path>` ONLY when exactly 1 bridge has it readable
          (0 readable -> 404; >1 readable -> 409 listing candidate host names)."""
        self._write_node_cfg(self.home_a, "shared-worker", [self.root_a, self.root_common])
        self._write_node_cfg(self.home_b, "shared-worker", [self.root_b, self.root_common])
        cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        cfg_b = load_config(home=self.home_b, allow_unsafe_fs=True)
        store_a = RemoteStore(cfg_a, self.store_url)
        store_b = RemoteStore(cfg_b, self.store_url)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "node-a"}):
            bridge_a = Bridge(store_a, cfg_a, file_only=True)
            srv_a = make_server(bridge_a, "127.0.0.1:0")
        t_a = threading.Thread(target=srv_a.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_a.start()
        self.addCleanup(self._stop_server, srv_a, t_a)
        self.addCleanup(bridge_a.clear_bridge_service)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "node-b"}):
            bridge_b = Bridge(store_b, cfg_b, file_only=True)
            srv_b = make_server(bridge_b, "127.0.0.1:0")
        t_b = threading.Thread(target=srv_b.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_b.start()
        self.addCleanup(self._stop_server, srv_b, t_b)
        self.addCleanup(bridge_b.clear_bridge_service)

        # 1. Separate host-keyed bridge registrations, both recording shared worker name:
        svc_a = bridge_svc(self.store_dash, "node-a")
        svc_b = bridge_svc(self.store_dash, "node-b")
        self.assertIsNotNone(svc_a)
        self.assertIsNotNone(svc_b)
        assert svc_a is not None and svc_b is not None
        self.assertEqual(svc_a["host"], "node-a")
        self.assertEqual(svc_a["machine"], "shared-worker")
        self.assertEqual(svc_a["url"], bridge_a.url)
        self.assertEqual(svc_b["host"], "node-b")
        self.assertEqual(svc_b["machine"], "shared-worker")
        self.assertEqual(svc_b["url"], bridge_b.url)
        self.assertIsNone(bridge_svc(self.store_dash, "shared-worker"))
        self.assertEqual(
            [a for a in self.store_dash.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"],
            [],
        )

        # Direct host links work unambiguously on each container:
        qa = urllib.parse.urlencode({"path": str(self.root_a / "only-a.md")})
        qb = urllib.parse.urlencode({"path": str(self.root_b / "only-b.md")})
        code_a, _, body_a = self.dash_get(f"/file/node-a?{qa}")
        self.assertEqual(code_a, 200, body_a)
        self.assertEqual(json.loads(body_a)["text"], "from node a\n")
        code_b, _, body_b = self.dash_get(f"/file/node-b?{qb}")
        self.assertEqual(code_b, 200, body_b)
        self.assertEqual(json.loads(body_b)["text"], "from node b\n")

        # 4. Legacy shared-worker name resolution:
        # (a) Unique match on node-a -> 200 + ETag 304 + raw image 200:
        code_la, hdrs_la, body_la = self.dash_get(f"/file/shared-worker?{qa}")
        self.assertEqual(code_la, 200, body_la)
        self.assertEqual(json.loads(body_la)["text"], "from node a\n")
        etag_la = hdrs_la.get("ETag")
        self.assertTrue(etag_la)
        code_304, _, _ = self.dash_get(f"/file/shared-worker?{qa}", headers={"If-None-Match": etag_la})
        self.assertEqual(code_304, 304)

        q_img = urllib.parse.urlencode({"path": str(self.root_a / "shot-a.png"), "token": self.dash.token})
        code_img, hdrs_img, body_img = self.dash_get(f"/raw/shared-worker?{q_img}", with_token=False)
        self.assertEqual(code_img, 200, body_img)
        self.assertEqual(hdrs_img.get("Content-Type"), "image/png")
        self.assertEqual(body_img, PNG_1X1)

        # (b) Unique match on node-b -> 200:
        code_lb, _, body_lb = self.dash_get(f"/file/shared-worker?{qb}")
        self.assertEqual(code_lb, 200, body_lb)
        self.assertEqual(json.loads(body_lb)["text"], "from node b\n")

        # (c) 0 bridges have path readable (missing or outside read roots) -> 404:
        for missing_path in (self.root_a / "does-not-exist.md", self.outside_file):
            with self.subTest(missing=missing_path):
                q_miss = urllib.parse.urlencode({"path": str(missing_path)})
                code_m, _, body_m = self.dash_get(f"/file/shared-worker?{q_miss}")
                self.assertEqual(code_m, 404, body_m)
                err_m = json.loads(body_m)["error"]
                self.assertIn("shared-worker", err_m)
                self.assertIn("node-a", err_m)
                self.assertIn("node-b", err_m)

        # (d) >1 bridges read the SAME file (a shared disk) -> one file, 200:
        q_both = urllib.parse.urlencode({"path": str(self.root_common / "both.md")})
        code_same, _, body_same = self.dash_get(f"/file/shared-worker?{q_both}")
        self.assertEqual(code_same, 200, body_same)

        q_dir = urllib.parse.urlencode({"path": str(self.root_common)})
        code_dir, _, body_dir = self.dash_get(f"/list/shared-worker?{q_dir}")
        self.assertEqual(code_dir, 200, body_dir)
        self.assertIn("both.md", [e["name"] for e in json.loads(body_dir)["entries"]])
        list_b = bridge_b.host_list
        bridge_b.host_list = lambda path: ("a separate copy", list_b(path)[1])
        code_dir, _, body_dir = self.dash_get(f"/list/shared-worker?{q_dir}")
        self.assertEqual(code_dir, 409, body_dir)
        self.assertIn(f"node-a:{self.root_common}", json.loads(body_dir)["error"])

        # (e) >1 bridges have DIFFERENT files at the path -> 409 ambiguous listing BOTH candidate host names:
        bridge_b.host_file_identity = lambda path: "a separate copy"
        code_amb, _, body_amb = self.dash_get(f"/file/shared-worker?{q_both}")
        self.assertEqual(code_amb, 409, body_amb)
        err_amb = json.loads(body_amb)["error"]
        self.assertIn("shared-worker", err_amb)
        self.assertIn("node-a", err_amb)
        self.assertIn("node-b", err_amb)
        self.assertIn(f"node-a:{self.root_common / 'both.md'}", err_amb)
        self.assertIn(f"node-b:{self.root_common / 'both.md'}", err_amb)

    def test_cross_machine_save_host_keyed_and_legacy_shared_worker_safety(self) -> None:
        """PR #377 cross-machine save + #6575 host-keyed bridges & legacy shared-worker safety:
        - POST /file/<host> saves directly on `bridge:<host>` with ETag/version/checkouts checks.
        - Legacy POST /file/<shared-worker> probes read-only first:
          * unique bridge -> saves cleanly & preserves ETag/version conflict + checkouts rules;
          * >1 bridge readable -> 409 listing candidate hosts, NEVER writes;
          * 0 bridges readable -> 404 listing checked hosts, NEVER writes;
          * unreachable sibling bridge -> 409 fail-closed, NEVER writes (while direct <host> works)."""
        checkouts_a = self.root / "checkouts-a"
        checkouts_a.mkdir()
        co_file = checkouts_a / "queue.log"
        co_file.write_text("checkout content\n", encoding="utf-8")

        self._write_node_cfg(
            self.home_a, "shared-worker", [self.root_a, self.root_common], checkouts=checkouts_a
        )
        self._write_node_cfg(self.home_b, "shared-worker", [self.root_b, self.root_common])
        cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        cfg_b = load_config(home=self.home_b, allow_unsafe_fs=True)
        store_a = RemoteStore(cfg_a, self.store_url)
        store_b = RemoteStore(cfg_b, self.store_url)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "node-a"}):
            bridge_a = Bridge(store_a, cfg_a, file_only=True)
            srv_a = make_server(bridge_a, "127.0.0.1:0")
        t_a = threading.Thread(target=srv_a.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_a.start()
        self.addCleanup(self._stop_server, srv_a, t_a)
        self.addCleanup(bridge_a.clear_bridge_service)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "node-b"}):
            bridge_b = Bridge(store_b, cfg_b, file_only=True)
            srv_b = make_server(bridge_b, "127.0.0.1:0")
        t_b = threading.Thread(target=srv_b.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_b.start()
        self.addCleanup(self._stop_server, srv_b, t_b)
        self.addCleanup(bridge_b.clear_bridge_service)

        self.dash.ui["as"] = "Owner"
        file_a = self.root_a / "only-a.md"
        file_b = self.root_b / "only-b.md"
        file_both = self.root_common / "both.md"

        # 1. Direct POST /file/<host> saves cleanly on bridge:<host>:
        qa = urllib.parse.urlencode({"path": str(file_a)})
        code, _, raw = self.dash_get(f"/file/node-a?{qa}")
        self.assertEqual(code, 200, raw)
        v1 = json.loads(raw)["version"]
        code_s, hdrs_s, saved = self.dash_save("node-a", file_a, "direct save on a\n", v1)
        self.assertEqual(code_s, 200, saved)
        self.assertEqual(file_a.read_text(encoding="utf-8"), "direct save on a\n")
        self.assertTrue(hdrs_s.get("ETag"))

        # 2. Legacy shared-worker POST /file/shared-worker on unique file -> resolves & saves cleanly:
        code_l, hdrs_l, saved_l = self.dash_save("shared-worker", file_a, "legacy unique save on a\n", saved["version"])
        self.assertEqual(code_l, 200, saved_l)
        self.assertEqual(file_a.read_text(encoding="utf-8"), "legacy unique save on a\n")
        code_poll, hdrs_poll, raw_poll = self.dash_get(f"/file/shared-worker?{qa}")
        self.assertEqual(code_poll, 200)
        self.assertEqual((hdrs_poll.get("ETag"), json.loads(raw_poll)["version"]), (hdrs_l.get("ETag"), saved_l["version"]))

        # Stale version conflict (409 from bridge) preserved through legacy fallback:
        code_stale, _, err_stale = self.dash_save("shared-worker", file_a, "stale overwrite\n", v1)
        self.assertEqual(code_stale, 409, err_stale)
        self.assertIn("changed since it was read", err_stale["error"])
        self.assertEqual(file_a.read_text(encoding="utf-8"), "legacy unique save on a\n")

        # Checkouts read-only rule (400 from bridge) preserved through legacy fallback:
        co_ver = hashlib.sha256(co_file.read_bytes()).hexdigest()
        code_co, _, err_co = self.dash_save("shared-worker", co_file, "no edit\n", co_ver)
        self.assertEqual(code_co, 400, err_co)
        self.assertIn("checkouts", err_co["error"])
        self.assertEqual(co_file.read_text(encoding="utf-8"), "checkout content\n")

        # 3. Shared-worker POST to a file both hosts share on one disk -> saves once:
        shared_ver = hashlib.sha256(file_both.read_bytes()).hexdigest()
        code_shared, _, saved_shared = self.dash_save("shared-worker", file_both, "saved on the shared disk\n", shared_ver)
        self.assertEqual(code_shared, 200, saved_shared)
        self.assertEqual(file_both.read_text(encoding="utf-8"), "saved on the shared disk\n")

        # Ambiguous shared-worker POST (different files at the path) -> 409 listing hosts, NEVER writes:
        bridge_b.host_file_identity = lambda path: "a separate copy"
        both_before = file_both.read_text(encoding="utf-8")
        both_ver = hashlib.sha256(both_before.encode("utf-8")).hexdigest()
        code_amb, _, err_amb = self.dash_save("shared-worker", file_both, "must not write\n", both_ver)
        self.assertEqual(code_amb, 409, err_amb)
        self.assertIn("node-a", err_amb["error"])
        self.assertIn("node-b", err_amb["error"])
        self.assertIn(f"node-a:{file_both}", err_amb["error"])
        self.assertIn(f"node-b:{file_both}", err_amb["error"])
        self.assertEqual(file_both.read_text(encoding="utf-8"), both_before)

        # 4. Zero bridges have path readable -> 404 listing checked hosts, NEVER writes:
        outside_before = self.outside_file.read_text(encoding="utf-8")
        outside_ver = hashlib.sha256(outside_before.encode("utf-8")).hexdigest()
        code_out, _, err_out = self.dash_save("shared-worker", self.outside_file, "must not write\n", outside_ver)
        self.assertEqual(code_out, 404, err_out)
        self.assertIn("shared-worker", err_out["error"])
        self.assertEqual(self.outside_file.read_text(encoding="utf-8"), outside_before)

        # 5. Unreachable sibling bridge on shared worker -> fail-closed 409 on legacy save, direct host save still works:
        dead_port = free_port()
        self.store_dash.report_service(
            name="bridge:node-c",
            data={
                "host": "node-c",
                "machine": "shared-worker",
                "url": f"http://127.0.0.1:{dead_port}",
                "token": "tok-c",
                "managed": False,
                "instance_id": "inst-c",
                "os_host": "vm-c",
            },
            fresh_s=300.0,
        )
        code_unreach, _, err_unreach = self.dash_save("shared-worker", file_a, "blocked save\n", saved_l["version"])
        self.assertEqual(code_unreach, 409, err_unreach)
        self.assertIn("node-c", err_unreach["error"])
        self.assertIn(f"node-a:{file_a}", err_unreach["error"])
        self.assertEqual(file_a.read_text(encoding="utf-8"), "legacy unique save on a\n")

        # Direct host save on node-b is unaffected by dead sibling node-c:
        qb = urllib.parse.urlencode({"path": str(file_b)})
        code_gb, _, raw_gb = self.dash_get(f"/file/node-b?{qb}")
        self.assertEqual(code_gb, 200, raw_gb)
        code_sb, _, saved_b = self.dash_save("node-b", file_b, "direct save on b\n", json.loads(raw_gb)["version"])
        self.assertEqual(code_sb, 200, saved_b)
        self.assertEqual(file_b.read_text(encoding="utf-8"), "direct save on b\n")

    def test_stamping_uses_host_name_while_machines_card_keeps_worker_machine_name(self) -> None:
        """Requirement 2 & 3: `msg`, `queue`, and `md_files_hook` stamp with `DASTEAM_HOST_NAME`
        (else OS hostname), NEVER `[machine] name`; Machines card keeps `[machine] name`."""
        self._write_node_cfg(self.home_a, "shared-worker", [self.root_a])
        cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        store_a = RemoteStore(cfg_a, self.store_url)
        store_a.create_topic(name="alpha")
        store_a.join_session(session_id="s-ada", agent="Ada", topics=["alpha"], cli="claude", host="node-a", role="manager")
        store_a.join_session(session_id="s-bob", agent="Bob", topics=["alpha"], cli="claude", host="node-b", role="developer")

        doc = self.root_a / "only-a.md"
        with mock.patch.dict(os.environ, {"DASTEAM_ALLOW_UNSAFE_FS": "1", "DASTEAM_HOST_NAME": "node-a"}):
            # msg send stamps with node-a (NOT shared-worker):
            out = io.StringIO()
            with mock.patch("sys.stdout", out):
                rc = msg_cli.run_cli([
                    "--home", str(self.home_a), "--as", "Ada", "--topic", "alpha", "--json",
                    "send", "--to", "Bob", "-s", "Report", f"Read {doc}#L1",
                ])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(out.getvalue())["body"], f"Read node-a:{doc}#L1")

            from dasteam.file_links import link_host

            self.assertEqual(link_host(), "node-a")

            # msg task add stamps brief with node-a (NOT shared-worker):
            out_t = io.StringIO()
            with mock.patch("sys.stdout", out_t):
                rc_t = msg_cli.run_cli([
                    "--home", str(self.home_a), "--as", "Ada", "--topic", "alpha", "--json",
                    "task", "add", "--title", "Check doc", "--to", "Bob",
                    "--goal", f"Inspect {doc}", "--done", "ok", "--cap", "30m",
                ])
            self.assertEqual(rc_t, 0)
            self.assertEqual(json.loads(out_t.getvalue())["brief"]["goal"], f"Inspect node-a:{doc}")

            # queue dispatcher mail result stamps with node-a (NOT shared-worker):
            disp = Dispatcher(store_a, cfg_a, queue_name="default")
            self.assertTrue(
                disp._mail_result(
                    "alpha", "Bob", kind="queue-result", subject="[queue done] j1",
                    body=f"log at {doc}", job_id=None, what="job j1",
                )
            )
            q_msg = next(m for m in store_a.recent_messages(topics=["alpha"], limit=10) if m["kind"] == "queue-result")
            self.assertEqual(q_msg["body"], f"log at node-a:{doc}")

            # md_files_hook records host name node-a (NOT shared-worker):
            recorded = evaluate_md_files(
                {
                    "session_id": "s-ada",
                    "cwd": str(self.root_a),
                    "tool_name": "Write",
                    "tool_input": {"file_path": str(doc)},
                    "tool_response": {"type": "create"},
                },
                cfg_a,
                "claude",
            )
            self.assertEqual(recorded, 1)
            md_rows = store_a.list_member_md_files(agent="Ada")
            self.assertEqual(md_rows[0]["machine"], "node-a")

            # Requirement 3: Machines card snapshot keeps config.machine.name ("shared-worker"):
            snap = collect_snapshot(store_a, cfg_a, HostSampler(), topics=["alpha"])
            self.assertEqual(snap["host"]["machine_name"], "shared-worker")

        # When DASTEAM_HOST_NAME is unset, stamping uses OS hostname, still NOT [machine] name:
        clean_env = {k: v for k, v in os.environ.items() if k != "DASTEAM_HOST_NAME"}
        with mock.patch.dict(os.environ, {**clean_env, "DASTEAM_ALLOW_UNSAFE_FS": "1"}, clear=True), \
             mock.patch("socket.gethostname", return_value="os-host-only"):
            self.assertEqual(link_host(), "os-host-only")
            out2 = io.StringIO()
            with mock.patch("sys.stdout", out2):
                rc2 = msg_cli.run_cli([
                    "--home", str(self.home_a), "--as", "Ada", "--topic", "alpha", "--json",
                    "send", "--to", "Bob", "-s", "OS host", f"See {doc}",
                ])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(out2.getvalue())["body"], f"See os-host-only:{doc}")

    def test_duplicate_host_name_collision_preserves_first_owner_and_roots(self) -> None:
        """If two live VMs genuinely share the SAME host name (`DASTEAM_HOST_NAME="dup-host"`),
        the second is refused with Conflict, cannot overwrite or clear the first, and alerts."""
        self._write_node_cfg(self.home_a, "shared-worker", [self.root_a])
        self._write_node_cfg(self.home_b, "shared-worker", [self.root_b])
        cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        cfg_b = load_config(home=self.home_b, allow_unsafe_fs=True)
        store_a = RemoteStore(cfg_a, self.store_url)
        store_b = RemoteStore(cfg_b, self.store_url)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "dup-host"}):
            bridge_a = Bridge(store_a, cfg_a, file_only=True)
            srv_a = make_server(bridge_a, "127.0.0.1:0")
        t_a = threading.Thread(target=srv_a.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_a.start()
        self.addCleanup(self._stop_server, srv_a, t_a)
        self.addCleanup(bridge_a.clear_bridge_service)

        qa = urllib.parse.urlencode({"path": str(self.root_a / "only-a.md")})
        qb = urllib.parse.urlencode({"path": str(self.root_b / "only-b.md")})
        code, _, body = self.dash_get(f"/file/dup-host?{qa}")
        self.assertEqual(code, 200, body)
        self.assertEqual(json.loads(body)["text"], "from node a\n")

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "dup-host"}):
            bridge_b = Bridge(store_b, cfg_b, file_only=True)
            with self.assertRaises(Conflict) as ctx:
                make_server(bridge_b, "127.0.0.1:0")
        self.assertIn("bridge:dup-host", str(ctx.exception))
        self.assertIsNone(bridge_b._server)

        # Rejected bridge clearing does NOT clear VM A:
        bridge_b.clear_bridge_service()
        svc = bridge_svc(self.store_dash, "dup-host")
        assert svc is not None
        self.assertEqual(svc["url"], bridge_a.url)
        self.assertEqual(svc["token"], bridge_a.bridge_token())

        code_a, _, body_a = self.dash_get(f"/file/dup-host?{qa}")
        self.assertEqual(code_a, 200, body_a)
        self.assertEqual(json.loads(body_a)["text"], "from node a\n")
        code_b, _, _ = self.dash_get(f"/file/dup-host?{qb}")
        self.assertEqual(code_b, 403)

        alerts = [a for a in self.store_dash.list_alerts(open_only=True) if a["kind"] == "bridge_name_collision"]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["dedup_key"], "bridge_name_collision:dup-host")

        # Clean restart on VM A succeeds seamlessly (even on a new port):
        bridge_a.clear_bridge_service()
        self._stop_server(srv_a, t_a)
        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "dup-host"}):
            bridge_a2 = Bridge(store_a, cfg_a, file_only=True)
            srv_a2 = make_server(bridge_a2, "127.0.0.1:0")
        t_a2 = threading.Thread(target=srv_a2.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_a2.start()
        self.addCleanup(self._stop_server, srv_a2, t_a2)
        self.addCleanup(bridge_a2.clear_bridge_service)

        svc2 = bridge_svc(self.store_dash, "dup-host")
        assert svc2 is not None
        self.assertEqual(svc2["url"], bridge_a2.url)

    def test_host_bridge_collision_keeps_managed_team_up(self) -> None:
        self._write_node_cfg(self.home_a, "shared-worker", [self.root_a])
        self._write_node_cfg(self.home_b, "shared-worker", [self.root_b])
        cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        cfg_b = load_config(home=self.home_b, allow_unsafe_fs=True)
        store_a = RemoteStore(cfg_a, self.store_url)
        store_b = RemoteStore(cfg_b, self.store_url)

        store_b.create_topic(name="beta")
        store_b.create_managed_team(host="dup-managed", topic="beta", socket="dasteam-beta", bridge_token="tok-beta")
        store_b.add_managed_member(topic="beta", name="Ada", cli="claude", role="developer", cwd=str(self.root_b))

        # VM A runs file-only ([managed] enabled = false) and owns bridge:dup-managed first:
        (self.home_a / "config.toml").write_text(
            (self.home_a / "config.toml").read_text(encoding="utf-8") + "[managed]\nenabled = false\n",
            encoding="utf-8",
        )
        cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        store_a = RemoteStore(cfg_a, self.store_url)

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "dup-managed"}):
            bridge_a = Bridge(store_a, cfg_a, file_only=True)
            srv_a = make_server(bridge_a, "127.0.0.1:0")
        t_a = threading.Thread(target=srv_a.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_a.start()
        self.addCleanup(self._stop_server, srv_a, t_a)
        self.addCleanup(bridge_a.clear_bridge_service)
        self.assertEqual(bridge_svc(self.store_dash, "dup-managed")["url"], bridge_a.url)

        err_buf = io.StringIO()
        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "dup-managed"}), redirect_stderr(err_buf):
            hb_b = HostBridge(store_b, cfg_b, host="dup-managed")
            srv_b = make_server(hb_b, "127.0.0.1:0")
        t_b = threading.Thread(target=srv_b.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t_b.start()
        self.addCleanup(self._stop_server, srv_b, t_b)
        self.addCleanup(hb_b.clear_bridge_service)

        self.assertIn("bridge:dup-managed", err_buf.getvalue())
        self.assertEqual(bridge_svc(self.store_dash, "dup-managed")["url"], bridge_a.url)
        self.assertEqual(store_b.managed_team(topic="beta")["bridge_url"], hb_b.url)

        with self.assertRaises(Conflict):
            hb_b.publish_bridge_service()

        hb_b.clear_bridge_service()
        self.assertEqual(bridge_svc(self.store_dash, "dup-managed")["url"], bridge_a.url)

    def test_dasteam_serve_files_role_collision_and_takeover_on_owner_stop(self) -> None:
        port_a = free_port()
        port_b = free_port()
        self._write_node_cfg(self.home_a, "shared-worker", [self.root_a], listen=f"127.0.0.1:{port_a}")
        self._write_node_cfg(self.home_b, "shared-worker", [self.root_b], listen=f"127.0.0.1:{port_b}")
        cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        cfg_b = load_config(home=self.home_b, allow_unsafe_fs=True)

        stop_a = threading.Event()
        stop_b = threading.Event()
        err_buf = io.StringIO()

        with mock.patch.object(serve, "POLL_S", 0.05), \
             mock.patch.object(serve, "BACKOFF_FIRST_S", 0.05), \
             mock.patch.object(serve, "BACKOFF_MAX_S", 0.1), \
             mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "serve-dup"}), \
             mock.patch("dasteam.managed.tmux.Tmux.running", side_effect=AssertionError("file-only must never touch tmux")), \
             redirect_stderr(err_buf):
            t_a = threading.Thread(
                target=serve.serve,
                args=(cfg_a,),
                kwargs={"stop": stop_a, "roles": [roles.ROLES["files"]]},
                daemon=True,
            )
            t_a.start()
            self.addCleanup(lambda: (stop_a.set(), t_a.join(timeout=10.0)))
            self.assertTrue(
                wait_until(lambda: (bridge_svc(self.store_dash, "serve-dup") or {}).get("url") == f"http://127.0.0.1:{port_a}"),
                err_buf.getvalue(),
            )

            t_b = threading.Thread(
                target=serve.serve,
                args=(cfg_b,),
                kwargs={"stop": stop_b, "roles": [roles.ROLES["files"]]},
                daemon=True,
            )
            t_b.start()
            self.addCleanup(lambda: (stop_b.set(), t_b.join(timeout=10.0)))
            self.assertTrue(
                wait_until(
                    lambda: any(a["kind"] == "bridge_name_collision" for a in self.store_dash.list_alerts(open_only=True))
                ),
                err_buf.getvalue(),
            )
            svc = bridge_svc(self.store_dash, "serve-dup")
            assert svc is not None
            self.assertEqual(svc["url"], f"http://127.0.0.1:{port_a}")

            # Once owner A stops cleanly, B takes over on its next retry:
            stop_a.set()
            t_a.join(timeout=10.0)
            self.assertTrue(
                wait_until(lambda: (bridge_svc(self.store_dash, "serve-dup") or {}).get("url") == f"http://127.0.0.1:{port_b}"),
                err_buf.getvalue(),
            )
            stop_b.set()
            t_b.join(timeout=10.0)


if __name__ == "__main__":
    unittest.main()
