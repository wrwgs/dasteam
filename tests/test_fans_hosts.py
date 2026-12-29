# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The fan service seen from the rest of dasteam (docs/fans.md, "From other machines"): the worker's
link to its socket, the setting in the store, `dasteam fans --host`, the monitor's alerts and the
machine card. The service is the real control code on the fake hwmon tree of `test_fans`, behind a
socket in a temporary directory; no test reaches a service of the host."""

from __future__ import annotations

import contextlib
import http.client
import io
import json
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon.monitor import FAN_DOWN_GRACE_S, FAN_DOWN_KIND, FAN_RULES, FAN_SAFETY_KIND, FAN_STALE_S, TeamMonitor
from dasteam.daemon.server import start_daemon
from dasteam.fans import cli as fans_cli
from dasteam.fans import client, fand
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.thermal import ThermalHistory
from dasteam.queue.worker import WORKER_STALE_S, QueueWorker, worker_state_key
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import remote_machines
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from dasteam.util import NotFound, UnknownMethod, UsageError, now_ts
from test_fans import CONFIG, Case
from test_worker import _fake_metrics, worker_config

PAGE = Path(__file__).resolve().parents[1] / "src" / "dasteam" / "tui" / "web_page.html"
START = "sudo systemctl enable --now dasteam-fand"


class _Service(Case):
    """A fan service that records the requests it gets, and a link to it."""

    def setUp(self) -> None:
        super().setUp()
        self.sock = self.tmp / "fand.sock"
        self.conf = self.tmp / "etc-fans.toml"
        self.said: list[str] = []
        self.link = client.FanLink(self.sock, self.conf, log=self.said.append)
        self.requests: list[dict[str, Any]] = []

    def serve(self, config: str = CONFIG, *, ticks: int = 1) -> fand.Service:
        """Start the service; it makes `ticks` control steps and then only answers."""
        self.conf.write_text(config, encoding="utf-8")
        service = self.service(config)
        for _ in range(ticks):
            service.tick()
        handle = service.handle

        def record(request: Any) -> dict[str, Any]:
            self.requests.append(request)
            return handle(request)

        service.handle = record  # type: ignore[method-assign]
        service.tick = lambda: None  # type: ignore[method-assign]
        listener = fand.bind_socket(self.sock, None)
        loop = fand.Loop(service, listener)
        thread = threading.Thread(target=loop.run)
        thread.start()
        ended = threading.Event()

        def stop() -> None:
            if not ended.is_set():
                ended.set()
                loop.stop()
                thread.join()
                listener.close()

        self.stop_service = stop
        self.addCleanup(stop)
        return service

    def poll(self, setting: dict[str, Any] | None = None, now: float = 100.0) -> dict[str, Any] | None:
        return self.link.poll(now, lambda: setting)

    def sent(self) -> list[dict[str, Any]]:
        """The requests since the last call that change something."""
        out = [r for r in self.requests if r["cmd"] != "status"]
        self.requests.clear()
        return out


class TestLink(_Service):
    def test_a_machine_without_the_service_has_no_block_and_no_log(self) -> None:
        def never() -> None:
            self.fail("the store is read only for a service that controls fans")

        self.assertIsNone(self.link.poll(100.0, never))
        self.assertEqual(self.said, [])

    def test_the_block_of_a_running_service(self) -> None:
        self.serve()
        fans = self.poll()
        assert fans is not None
        self.assertEqual((fans["running"], fans["mode"], fans["profile"]), (True, "control", "test"))
        self.assertEqual(fans["profiles"], ["quiet", "balanced", "cool", "test", "other"])
        self.assertEqual([(c["name"], c["rpm"], c["mode"], c["floor"]) for c in fans["channels"]],
                         [("cpu", 900, "curve", 30.0), ("case", 800, "curve", 40.0)])
        self.assertEqual(client.duties(fans), {c["name"]: c["duty"] for c in fans["channels"]})
        self.assertEqual((fans["alerts"], fans["last_event"]), ([], None))
        self.assertEqual(self.sent(), [])
        self.assertNotIn("wanted", fans)
        self.assertEqual(json.loads(json.dumps(fans)), fans)

    def test_the_profile_is_sent_once_and_again_when_the_service_lost_it(self) -> None:
        service = self.serve()
        want = {"profile": "other", "curves": {}}
        fans = self.poll(want)
        assert fans is not None
        self.assertEqual((fans["profile"], fans["wanted"], service.profile), ("other", "other", "other"))
        for _ in range(3):
            self.poll(want)
        self.assertEqual(self.sent(), [{"cmd": "profile", "name": "other"}])
        self.assertEqual(self.said, ["profile test -> other"])
        service.profile = "test"  # as after a restart
        self.poll(want)
        self.assertEqual(self.sent(), [{"cmd": "profile", "name": "other"}])

    def test_a_curve_that_the_service_clamps_is_sent_once(self) -> None:
        service = self.serve()
        want = {"profile": None, "curves": {"other": [[45.0, 10.0], [90.0, 120.0]]}}
        clamped = [[45.0, 30.0], [88.0, 100.0]]
        for _ in range(3):
            fans = self.poll(want)
            assert fans is not None
            self.assertEqual(fans["curves"], {"other": clamped})
        self.assertEqual([r["cmd"] for r in self.sent()], ["curve"])
        want["curves"]["other"] = [[45.0, 50.0], [80.0, 100.0]]
        self.poll(want)
        self.assertEqual(service.profiles["other"], ((45.0, 50.0), (80.0, 100.0)))
        self.assertEqual([r["cmd"] for r in self.sent()], ["curve"])
        service.profiles["other"] = ((40.0, 50.0),)  # a restart reads the config again
        self.poll(want)
        self.assertEqual([r["cmd"] for r in self.sent()], ["curve"])

    def test_points_come_before_the_profile_that_uses_them(self) -> None:
        self.serve()
        self.poll({"profile": "other", "curves": {"other": [[45, 50], [80, 100]]}})
        self.assertEqual([r["cmd"] for r in self.sent()], ["curve", "profile"])

    def test_a_refusal_is_reported_and_logged_once_and_stops_nothing_else(self) -> None:
        self.serve()
        want = {"profile": "other", "curves": {"gone": [[45, 50]]}}
        for _ in range(3):
            fans = self.poll(want)
            assert fans is not None
            self.assertRegex(fans["refused"], "^curve gone: no such profile")
            self.assertEqual(fans["profile"], "other")
        self.assertEqual([s for s in self.said if "gone" in s], [fans["refused"]])
        self.assertNotIn("refused", self.poll({"profile": "other", "curves": {}}, now=100.0 + client.SETTING_READ_S) or {})

    def test_the_setting_is_read_once_per_interval_and_a_change_or_a_clear_is_applied_at_the_next_read(self) -> None:
        service = self.serve()
        every = client.SETTING_READ_S
        self.assertEqual(every, 10.0)
        current: dict[str, Any] | None = None
        reads: list[float] = []
        clock = 100.0

        def read() -> dict[str, Any] | None:
            reads.append(clock)
            return current

        def beat(at: float) -> dict[str, Any] | None:
            nonlocal clock
            clock = at
            return self.link.poll(at, read)

        for at in (100.0, 102.0, 104.0, 106.0, 108.0, 109.9):  # one window: one read
            beat(at)
        self.assertEqual(reads, [100.0])
        current = {"profile": "other", "curves": {}}  # set during the window
        fans = beat(110.0)  # the first read after it
        self.assertEqual(reads, [100.0, 110.0])
        assert fans is not None
        self.assertEqual((fans["profile"], fans["wanted"], service.profile), ("other", "other", "other"))
        self.assertEqual(self.sent(), [{"cmd": "profile", "name": "other"}])
        service.profile = "test"  # a restart inside the window: the setting read last is applied again
        fans = beat(112.0)
        assert fans is not None
        self.assertEqual((fans["profile"], reads), ("other", [100.0, 110.0]))
        self.assertEqual(self.sent(), [{"cmd": "profile", "name": "other"}])
        current = None  # cleared during the window: still the setting until the next read
        beat(114.0)
        self.assertEqual(reads, [100.0, 110.0])
        fans = beat(120.0)
        self.assertEqual(reads, [100.0, 110.0, 120.0])
        assert fans is not None
        self.assertNotIn("wanted", fans)
        self.assertEqual(self.sent(), [])
        service.profile = "test"  # the service restarts after the clear: nothing is applied again
        for at in (122.0, 124.0, 130.0, 140.0):
            fans = beat(at)
            assert fans is not None
            self.assertEqual(fans["profile"], "test")
            self.assertNotIn("wanted", fans)
        self.assertEqual(self.sent(), [])
        self.assertEqual(reads, [100.0, 110.0, 120.0, 130.0, 140.0])

    def test_a_service_that_keeps_the_profile_after_a_clear_is_left_alone(self) -> None:
        service = self.serve()
        self.poll({"profile": "other", "curves": {}}, now=100.0)
        self.sent()
        for at in (110.0, 120.0, 130.0):
            fans = self.poll(None, now=at)
            assert fans is not None
            self.assertEqual((fans["profile"], service.profile), ("other", "other"))  # not reset, not set again
            self.assertNotIn("wanted", fans)
        self.assertEqual(self.sent(), [])

    def test_a_read_that_fails_is_tried_again_at_the_next_heartbeat_and_a_clock_that_goes_back_reads(self) -> None:
        self.serve()
        reads: list[float] = []
        broken = True

        def read() -> dict[str, Any] | None:
            reads.append(1.0)
            if broken:
                raise client.ServiceUnavailable("store down")
            return {"profile": "other", "curves": {}}

        fans = self.link.poll(100.0, read)
        assert fans is not None
        self.assertEqual((fans["running"], fans["error"]), (None, "store down"))
        broken = False
        fans = self.link.poll(102.0, read)  # not 10 s later
        assert fans is not None
        self.assertEqual((len(reads), fans["profile"]), (2, "other"))
        self.link.poll(103.0, read)
        self.assertEqual(len(reads), 2)
        self.link.poll(50.0, read)  # the clock went back: not 'recently read' for a long time
        self.assertEqual(len(reads), 3)

    def test_a_monitor_only_service_gets_no_setting(self) -> None:
        self.serve("".join(CONFIG.replace("pwm = 1\n", "").replace("pwm = 2\n", "")
                           .replace("floor = 30\n", "").replace("floor = 40\n", "")))
        fans = self.poll({"profile": "other", "curves": {}})
        assert fans is not None
        self.assertEqual((fans["mode"], fans["profile"]), ("monitor", None))
        self.assertEqual(self.sent(), [])
        self.assertEqual(client.duties(fans), {})

    def test_not_running_is_a_state_only_where_the_config_is(self) -> None:
        self.serve()
        self.poll()
        self.stop_service()
        self.assertEqual(self.poll(now=200.0), {"running": False, "since": 200.0})
        self.assertEqual(self.poll(now=230.0), {"running": False, "since": 200.0})
        self.serve()
        self.poll(now=250.0)
        self.stop_service()
        self.assertEqual(self.poll(now=300.0), {"running": False, "since": 300.0})
        self.assertEqual(self.said, [])
        self.conf.unlink()
        self.assertIsNone(self.poll(now=340.0))

    def answer_with(self, data: bytes) -> None:
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(listener.close)
        listener.bind(str(self.sock))
        listener.listen(8)

        def run() -> None:
            with contextlib.suppress(OSError):
                while True:
                    conn, _ = listener.accept()
                    with conn:
                        conn.recv(4096)
                        conn.sendall(data)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()

    def test_an_answer_that_is_not_understood_is_an_error_in_the_state(self) -> None:
        self.answer_with(b'{"ok": true, "mode": "control"}\n')
        for _ in range(2):
            fans = self.poll()
            assert fans is not None
            self.assertIsNone(fans["running"])
            self.assertIn("not understood", fans["error"])
        self.assertEqual(self.said, [fans["error"]])

    def test_a_service_that_hangs_costs_a_heartbeat_one_short_wait(self) -> None:
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(listener.close)
        listener.bind(str(self.sock))
        listener.listen(8)
        with mock.patch.object(client, "HEARTBEAT_TIMEOUT_S", 0.05):
            start = time.monotonic()
            fans = self.poll()
        self.assertLess(time.monotonic() - start, client.TIMEOUT_S)
        assert fans is not None
        self.assertIsNone(fans["running"])
        self.assertIn("timed out", fans["error"])

    def test_a_store_server_without_the_method_is_no_setting(self) -> None:
        def old() -> None:
            raise UnknownMethod("method not allowed: fan_setting")

        self.serve()
        fans = self.link.poll(100.0, old)
        assert fans is not None
        self.assertEqual((fans["running"], self.sent()), (True, []))

    def test_no_test_asks_a_service_of_the_host(self) -> None:
        self.assertNotEqual(client.default_socket(), fand.DEFAULT_SOCKET)


class TestWorker(_Service):
    def worker(self) -> QueueWorker:
        home = self.tmp / "home"
        cfg = load_config(home=home, allow_unsafe_fs=True)
        worker = QueueWorker(LocalStore(cfg), worker_config(cfg), name="box", containment=PosixPgidBackend(),
                             work_home=home, checkouts_dir=home / "checkouts")
        worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: _fake_metrics())  # type: ignore[assignment]
        self.tree.chip("hwmon0", "cputemp", temp1_label="Tctl", temp1_input=50000)
        worker.thermal = ThermalHistory(self.tree.root, sample_interval_s=0.0)
        worker.fans = self.link
        return worker

    def test_the_state_has_the_fans_and_the_duty_beside_the_curves(self) -> None:
        self.serve()
        worker = self.worker()
        state = worker.tick()
        self.assertEqual(state["fans"]["profile"], "test")
        self.assertEqual(state["thermal"]["h1"]["duty"], {c["name"]: [round(c["duty"])] for c in state["fans"]["channels"]})
        self.assertEqual(len(state["fans"]["channels"]), 2)
        self.assertEqual(worker.store.fan_states()[0]["fans"], state["fans"])
        worker.store.set_fan_setting(machine="box", profile="other")
        with mock.patch("dasteam.queue.worker.now_ts", return_value=now_ts() + client.SETTING_READ_S):
            self.assertEqual(worker.tick()["fans"]["profile"], "other")
        worker.tick()
        self.assertEqual(self.sent(), [{"cmd": "profile", "name": "other"}])

    def test_without_the_service_the_state_is_as_before(self) -> None:
        state = self.worker().tick()
        self.assertNotIn("fans", state)
        self.assertNotIn("duty", state["thermal"]["h1"])


class TestDutyHistory(unittest.TestCase):
    def test_duty_keeps_zero_and_survives_a_restart(self) -> None:
        hist = ThermalHistory(Path("/nonexistent"), sample_interval_s=0.0)
        hist.record(now=6000.0, sample={"cpu": 50}, duty={"cpu": 0.0, "case": 40.4})
        got = hist.record(now=6060.0, sample={"cpu": 50}, duty={"cpu": 0.0})
        assert got is not None
        self.assertEqual(got["h1"]["duty"], {"case": [40, None], "cpu": [0, 0]})
        again = ThermalHistory.from_payload(got, now=6060.0)
        self.assertEqual(again.snapshot(now=6060.0), {"h1": got["h1"], "h24": got["h24"]})
        for bad in ([1, 2], {"cpu": [1]}, {"cpu": ["1", 2]}, {"": [1, 2]}):
            payload = {"h1": {**got["h1"], "duty": bad}}
            self.assertIsNone(ThermalHistory.from_payload(payload, now=6060.0).snapshot(now=6060.0), bad)


def report(**fields: Any) -> dict[str, Any]:
    """The `fans` block of a running service that controls two fans."""
    return {
        "running": True, "mode": "control", "profile": "quiet", "profiles": ["quiet", "loud"],
        "temperature": {"source": "cputemp/Tctl", "raw": 61.0, "smoothed": 60.5},
        "limits": {"hot_c": 88.0, "hold_max_s": 600.0},
        "channels": [{"name": n, "duty": 45.1, "rpm": 900, "mode": "curve", "floor": 35.0, "hold_s": None} for n in ("cpu", "case")],
        "alerts": [], "last_event": None, **fields,
    }


class _Store(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name) / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text('[web]\nas = "Wolf"\n[monitor]\ndisk_alert_gib = 0\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)

    def publish(self, name: str, fans: dict[str, Any] | None, *, queue: str = "default", age: float = 0.0) -> None:
        state = {"t": 0, **({} if fans is None else {"fans": fans})}
        self.store.set_queue_meta(queue_name=queue, key=worker_state_key(name), value=state)
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                         (now_ts() - age, queue, worker_state_key(name)))


class TestStore(_Store):
    def test_a_setting_is_one_value_that_grows_by_parts(self) -> None:
        self.publish("box", report())
        self.assertIsNone(self.store.fan_setting("box"))
        self.store.set_fan_setting("box", profile="loud")
        self.store.set_fan_setting("box", curve={"profile": "quiet", "points": [[45, 35], [87, 100]]})
        self.store.set_fan_setting("box", curve={"profile": "loud", "points": [[45, 60]]})
        got = self.store.fan_setting("box")
        assert got is not None
        self.assertEqual((got["profile"], got["curves"]), ("loud", {"quiet": [[45, 35], [87, 100]], "loud": [[45, 60]]}))
        self.store.set_fan_setting("box", profile="firmware")
        self.assertEqual((self.store.fan_setting("box") or {})["profile"], "firmware")

    def test_a_machine_with_workers_of_two_queues_has_one_setting_and_its_newest_report(self) -> None:
        self.publish("box", report(profile="loud"), queue="a", age=5)
        self.publish("box", report(), queue="b", age=9)
        self.publish("another", None)
        self.assertEqual([(s["machine"], (s["fans"] or {}).get("profile")) for s in self.store.fan_states()],
                         [("another", None), ("box", "loud")])

    def test_what_is_refused_changes_nothing(self) -> None:
        self.publish("box", report())
        self.publish("plain", None)
        self.publish("watched", report(mode="monitor", profile=None))
        good = {"profile": "quiet", "points": [[45, 35]]}
        for args, error, text in (
            ({"machine": "nobody", "profile": "quiet"}, NotFound, "no worker reports"),
            ({"machine": "plain", "profile": "quiet"}, UsageError, "no fan service"),
            ({"machine": "watched", "profile": "quiet"}, UsageError, "monitored only"),
            ({"machine": "box"}, UsageError, "a profile, a curve, or both"),
            ({"machine": "box", "profile": "cool"}, UsageError, "there are quiet, loud, firmware"),
            ({"machine": "box", "profile": ["quiet"]}, UsageError, "no fan profile"),
            ({"machine": "box", "curve": {**good, "profile": "firmware"}}, UsageError, "with points; there are quiet, loud$"),
            ({"machine": "box", "curve": {"profile": "quiet"}}, UsageError, "a profile and its points"),
            ({"machine": "box", "curve": {**good, "points": []}}, UsageError, "1 to 16"),
            ({"machine": "box", "curve": {**good, "points": [[50, 40], [45, 50]]}}, UsageError, "must rise"),
            ({"machine": "box", "curve": {**good, "points": [[45, 40], [50, 30]]}}, UsageError, "must not fall"),
        ):
            with self.subTest(args=args), self.assertRaisesRegex(error, text):
                self.store.set_fan_setting(**args)  # type: ignore[arg-type]
        self.assertEqual([self.store.fan_setting(m) for m in ("nobody", "plain", "watched", "box")], [None] * 4)

    def test_a_stopped_service_takes_the_built_in_profiles(self) -> None:
        self.publish("box", {"running": False, "since": 1.0})
        self.store.set_fan_setting("box", profile="cool")
        with self.assertRaises(UsageError):
            self.store.set_fan_setting("box", profile="loud")

    def test_the_setting_follows_a_rename_and_goes_with_the_machine(self) -> None:
        self.publish("box", report())
        self.store.set_fan_setting("box", profile="loud")
        self.publish("box", report(), age=3600)
        done = self.store.rename_machine("box", "crate", now_ts())
        self.assertEqual(done["worker_keys_deleted"], ["default/worker:box:state"])
        self.assertIsNone(self.store.fan_setting("box"))
        self.assertEqual((self.store.fan_setting("crate") or {})["profile"], "loud")
        self.store.forget_machine("crate")
        self.assertIsNone(self.store.fan_setting("crate"))

    def test_a_clear_withdraws_the_setting_of_that_machine_alone(self) -> None:
        self.publish("box", report())
        self.publish("crate", report())
        self.store.set_fan_setting("box", profile="loud")
        self.store.set_fan_setting("crate", profile="loud")
        before = self.store.fan_states()
        self.assertEqual((self.store.clear_fan_setting("box") or {})["profile"], "loud")
        self.assertIsNone(self.store.fan_setting("box"))
        self.assertEqual((self.store.fan_setting("crate") or {})["profile"], "loud")
        self.assertEqual(self.store.fan_states(), before)  # its worker's report stays
        self.assertIsNone(self.store.clear_fan_setting("box"))  # nothing to withdraw, and no error
        self.store.set_fan_setting("box", profile="quiet")  # a new setting starts empty: no curve of the old one
        self.assertEqual((self.store.fan_setting("box") or {})["curves"], {})

    def test_a_clear_of_a_machine_nobody_knows_is_refused(self) -> None:
        self.publish("box", report())
        with self.assertRaisesRegex(NotFound, "no worker reports from a machine called 'nobody'"):
            self.store.clear_fan_setting("nobody")
        self.assertIsNone(self.store.clear_fan_setting("box"))  # known, without a setting

    def test_a_clear_after_a_rename_is_of_the_new_name(self) -> None:
        self.publish("box", report())
        self.store.set_fan_setting("box", profile="loud")
        self.publish("box", report(), age=3600)
        self.store.rename_machine("box", "crate", now_ts())
        with self.assertRaises(NotFound):
            self.store.clear_fan_setting("box")
        self.assertEqual((self.store.fan_setting("crate") or {})["profile"], "loud")
        self.assertEqual((self.store.clear_fan_setting("crate") or {})["profile"], "loud")
        self.assertIsNone(self.store.fan_setting("crate"))

    def test_the_methods_answer_over_the_store_server(self) -> None:
        self.publish("box", report())
        server, _ = start_daemon(self.cfg, host="127.0.0.1", port=0, token="tok")
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}"
            remote = RemoteStore(load_config(home=self.home / "r", url=url, allow_unsafe_fs=True), url)
            remote.config.daemon_token = "tok"
            remote.set_fan_setting(machine="box", profile="loud")
            self.assertEqual(remote.fan_setting(machine="box"), self.store.fan_setting("box"))
            self.assertEqual((remote.clear_fan_setting(machine="box") or {})["profile"], "loud")
            self.assertIsNone(self.store.fan_setting("box"))
            remote.set_fan_setting(machine="box", profile="loud")
            self.assertEqual(remote.fan_states(), self.store.fan_states())
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


class TestCommand(_Store):
    def cli(self, *argv: str) -> tuple[int, str]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            status = run_cli(["--home", str(self.home), "fans", *argv])
        return status, out.getvalue()

    def test_status_of_another_machine(self) -> None:
        self.publish("box", report(wanted="loud", alerts=[{"kind": "stall", "channel": "case", "detail": "0 rpm"}]))
        self.store.set_fan_setting("box", profile="loud")
        status, text = self.cli("--host", "box", "status")
        self.assertEqual(status, 0)
        self.assertIn("profile quiet  cputemp/Tctl 61 C", text)
        self.assertIn("ALERT stall case: 0 rpm", text)
        self.assertIn("not in effect yet: profile loud", text)
        self.assertNotIn("offline", text)
        self.publish("box", report(wanted="loud", refused="profile loud: no"), age=fans_cli.STALE_S + 60)
        status, text = self.cli("--host", "box", "status")
        self.assertIn("box is offline; this is its state 1m ago", text)
        self.assertIn("not in effect: profile loud: no", text)
        self.assertEqual(fans_cli.STALE_S, WORKER_STALE_S)

    def test_status_where_there_is_nothing_to_show(self) -> None:
        self.publish("plain", None)
        self.publish("box", {"running": False, "since": 1.0})
        self.publish("odd", {"running": None, "error": "timed out"})
        self.assertEqual(self.cli("--host", "plain", "status"), (69, "dasteam: plain has no fan service (docs/fans.md)\n"))
        self.assertEqual(self.cli("--host", "box", "status"),
                         (69, f"dasteam: the fan service of box does not run; start it there with `{START}`\n"))
        self.assertEqual(self.cli("--host", "odd", "status"), (69, "dasteam: odd: timed out\n"))
        status, text = self.cli("--host", "nobody", "status")
        self.assertEqual(status, 64)
        self.assertIn("there are box, odd, plain", text)

    def test_profile_and_curve_write_the_setting(self) -> None:
        self.publish("box", report())
        status, text = self.cli("--host", "box", "profile", "loud")
        self.assertEqual((status, text.partition(";")[0]), (0, "box: profile loud is set"))
        status, text = self.cli("--host", "box", "curve", "quiet", "45:35", "87:100")
        self.assertEqual((status, text.partition(";")[0]), (0, "box: curve quiet 45:35 87:100 is set"))
        got = self.store.fan_setting("box") or {}
        self.assertEqual((got["profile"], got["curves"]), ("loud", {"quiet": [[45, 35], [87, 100]]}))
        self.assertEqual(self.cli("--host", "box", "profile", "none")[0], 64)

    def test_a_clear_withdraws_the_setting_and_status_says_so(self) -> None:
        self.publish("box", report(wanted="loud"))
        self.publish("crate", report())
        self.store.set_fan_setting("box", profile="loud")
        self.store.set_fan_setting("crate", profile="loud")
        self.assertNotIn("no team setting", self.cli("--host", "box", "status")[1])
        status, text = self.cli("--host", "box", "clear")
        self.assertEqual((status, text.partition(";")[0]), (0, "box: the team's setting is withdrawn"))
        self.assertIn("the service keeps its profile until it restarts", text)
        self.assertIsNone(self.store.fan_setting("box"))
        self.assertEqual((self.store.fan_setting("crate") or {})["profile"], "loud")
        status, text = self.cli("--host", "box", "status")  # the worker's `wanted` is older than the clear
        self.assertEqual(status, 0)
        self.assertTrue(text.endswith("\nno team setting\n"), text)
        self.assertNotIn("not in effect", text)
        self.assertEqual(self.cli("--host", "box", "clear"), (0, "box: no team setting\n"))
        status, text = self.cli("--host", "nobody", "clear")
        self.assertEqual(status, 64)
        self.assertIn("no worker reports from a machine called 'nobody'", text)

    def test_a_clear_without_host_is_of_this_machine(self) -> None:
        (self.home / "config.toml").write_text('[machine]\nname = "box"\n[web]\nas = "Wolf"\n', encoding="utf-8")
        self.publish("box", report())
        self.publish("crate", report())
        self.store.set_fan_setting("box", profile="loud")
        self.store.set_fan_setting("crate", profile="loud")
        status, text = self.cli("--socket", str(self.home / "none.sock"), "clear")  # no service is asked
        self.assertEqual((status, text.partition(";")[0]), (0, "box: the team's setting is withdrawn"))
        self.assertIsNone(self.store.fan_setting("box"))
        self.assertEqual((self.store.fan_setting("crate") or {})["profile"], "loud")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run_cli(["--home", str(self.home), "--json", "fans", "clear"]), 0)
        self.assertEqual(json.loads(out.getvalue()), None)

    def test_hold_and_probe_stay_on_the_machine(self) -> None:
        self.publish("box", report())
        for argv in (("hold", "cpu", "60", "5m"), ("probe",)):
            status, text = self.cli("--host", "box", *argv)
            self.assertEqual(status, 64)
            self.assertIn(f"{argv[0]} works only on the machine itself", text)
        self.assertIsNone(self.store.fan_setting("box"))

    def test_a_service_that_does_not_run_here_says_how_to_start_it(self) -> None:
        status, text = self.cli("--socket", str(self.home / "none.sock"), "status")
        self.assertEqual(status, 69)
        self.assertIn(f"start it with `{START}`", text)


class TestAlerts(_Store):
    def setUp(self) -> None:
        super().setUp()
        self.store.create_topic("ops")
        self.store.join_session(session_id="m", agent="Chief", topics=["ops"], role="manager")
        self.monitor = TeamMonitor(self.store, self.cfg, mem_alert_gib=0, stall_s=0)

    def check(self) -> dict[str, str]:
        self.monitor.check_once()
        return {a["dedup_key"]: a["detail"] for a in self.store.list_alerts(open_only=True)
                if a["kind"] in (FAN_SAFETY_KIND, FAN_DOWN_KIND)}

    def mails(self) -> list[str]:
        return [m["subject"] for m in self.store.recent_messages() if "[monitor:fan_" in m["subject"]]

    def test_each_safety_rule_once_until_it_is_over(self) -> None:
        alerts = [{"kind": "hot", "channel": None, "detail": "91.0 C, the limit is 88 C"},
                  {"kind": "blind", "channel": None, "detail": "cannot be read"},
                  {"kind": "stall", "channel": "case", "detail": "0 rpm for 10 s above the floor"},
                  {"kind": "write", "channel": "cpu", "detail": "refused"},
                  {"kind": "writer", "channel": "cpu", "detail": "another program changes this fan"}]
        self.publish("box", report(alerts=alerts))
        found = self.check()
        self.assertEqual(sorted(found), ["fan_safety:box:blind", "fan_safety:box:hot", "fan_safety:box:stall:case",
                                         "fan_safety:box:write:cpu"])
        self.assertTrue(found["fan_safety:box:stall:case"].startswith("box: fan case stalled: 0 rpm for 10 s"))
        self.assertTrue(found["fan_safety:box:hot"].startswith("box: too hot: 91.0 C"))
        self.check()
        self.assertEqual(len(self.mails()), 4)
        self.publish("box", report(alerts=alerts[2:3]))
        self.assertEqual(sorted(self.check()), ["fan_safety:box:stall:case"])
        self.publish("box", report())
        self.assertEqual(self.check(), {})
        self.publish("box", report(alerts=alerts[:1]))
        self.check()
        self.assertEqual(len(self.mails()), 5)  # a new occurrence is a new alert

    def test_the_rules_are_the_services(self) -> None:
        source = Path(fand.__file__).read_text(encoding="utf-8")
        for kind in FAN_RULES:
            self.assertRegex(source, rf'_alert\(f?"{kind}[":]')

    def test_a_dismissed_alert_stays_dismissed_while_it_lasts(self) -> None:
        self.publish("box", report(alerts=[{"kind": "hot", "channel": None, "detail": "91 C"}]))
        self.check()
        alert = next(a for a in self.store.list_alerts(open_only=True) if a["kind"] == FAN_SAFETY_KIND)
        self.store.dismiss_alert(alert_id=alert["id"])
        self.check()
        self.assertEqual(len(self.mails()), 1)

    def test_a_service_that_does_not_run_after_a_grace(self) -> None:
        self.publish("box", {"running": False, "since": now_ts() - FAN_DOWN_GRACE_S + 20})
        self.assertEqual(self.check(), {})
        self.publish("box", {"running": False, "since": now_ts() - FAN_DOWN_GRACE_S - 1})
        found = self.check()
        self.assertEqual(list(found), ["fan_service_down:box"])
        self.assertIn(START, found["fan_service_down:box"])
        self.publish("box", {"running": False, "since": now_ts()})  # the worker restarted: still the same outage
        self.assertEqual(list(self.check()), ["fan_service_down:box"])
        self.assertEqual(len(self.mails()), 1)
        self.publish("box", report())
        self.assertEqual(self.check(), {})

    def test_an_alert_stays_while_the_machine_says_nothing(self) -> None:
        self.publish("box", report(alerts=[{"kind": "hot", "channel": None, "detail": "91 C"}]))
        self.check()
        self.publish("box", report(), age=FAN_STALE_S + 1)
        self.assertEqual(list(self.check()), ["fan_safety:box:hot"])
        self.publish("box", {"running": None, "error": "timed out"})
        self.assertEqual(list(self.check()), ["fan_safety:box:hot"])
        self.store.delete_queue_meta(queue_name="default", key=worker_state_key("box"))
        self.assertEqual(self.check(), {})
        self.publish("old", report(alerts=[{"kind": "hot", "channel": None, "detail": "91 C"}]), age=FAN_STALE_S + 1)
        self.assertEqual(self.check(), {})  # an old report raises none

    def test_a_store_server_without_the_method(self) -> None:
        def old() -> None:
            raise UnknownMethod("method not allowed: fan_states")

        with mock.patch.object(self.store, "fan_states", old):
            self.assertEqual(self.check(), {})


class TestDashboard(_Store):
    def test_the_card_gets_the_fans_of_an_online_machine(self) -> None:
        states = {"box": ({"host": "h", "fans": report()}, 995.0)}
        out = remote_machines({"workers": {"box": {}}}, states, "default", 1000.0)
        self.assertEqual(out[0]["fans"], report())
        out = remote_machines({"workers": {"box": {}}}, states, "default", 1100.0)
        self.assertNotIn("fans", out[0])

    def test_the_selector_writes_the_setting_as_the_owner(self) -> None:
        self.publish("box", report())
        dash = Dashboard(self.store, self.cfg, interval_s=0.25)
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(dash, LOCAL_HOSTS))
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()

        def post(body: dict[str, Any], token: str = dash.token) -> tuple[int, dict[str, Any]]:
            conn = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=5)
            try:
                conn.request("POST", "/api/fans/profile", body=json.dumps(body), headers={
                    "Host": f"localhost:{server.server_address[1]}", "Content-Type": "application/json", "X-Dasteam-Token": token})
                r = conn.getresponse()
                return r.status, json.loads(r.read())
            finally:
                conn.close()

        try:
            self.assertEqual(post({"machine": "box", "profile": "loud"}, token="old")[0], 403)
            self.assertIsNone(self.store.fan_setting("box"))
            self.assertEqual(post({"machine": "box", "profile": "loud"}), (200, {"machine": "box", "profile": "loud"}))
            self.assertEqual((self.store.fan_setting("box") or {})["profile"], "loud")
            self.assertEqual(post({"machine": "nobody", "profile": "loud"})[0], 404)
            for bad in ({"machine": "box", "profile": "none"}, {"machine": "box"}, {"machine": ["box"], "profile": "loud"}):
                self.assertEqual(post(bad)[0], 400)
            dash.ui["as"] = None
            status, res = post({"machine": "box", "profile": "quiet"})
            self.assertEqual(status, 400)
            self.assertIn("[web] as", res["error"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
            dash.close()

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_the_card(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const report = JSON.parse(process.argv[2]);
const src = page.slice(page.indexOf("const THERMAL_WIN = {};"), page.indexOf("const MEM_WORDS = "));
class N { constructor(tag) { this.tag = tag; this.attrs = {}; this.children = []; this.textContent = ""; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  append(...ks) { this.children.push(...ks.filter(k => k != null)); }
  all() { return [this, ...this.children.flatMap(c => c instanceof N ? c.all() : [])]; }
  text() { return [this.textContent, ...this.children.map(c => c instanceof N ? c.text() : c)].join("|"); } }
const document = { createElementNS: (ns, t) => new N(t) };
const el = (tag, attrs, ...kids) => { const n = new N(tag);
  for (const [k, v] of Object.entries(attrs || {})) { if (v == null || v === false) continue;
    if (k === "text") n.textContent = String(v); else if (k === "onclick") n.onclick = v; else n.setAttribute(k, v); }
  n.append(...kids.flat()); return n; };
const age = s => `${Math.floor(s / 60)}m`;
const snap = { t: 10000, token: "tok", ui: { as: "Wolf" } };
const sent = [], toasts = [];
let answer = { ok: true, status: 200, json: async () => ({}) };
const fetch = async (url, req) => { sent.push([url, JSON.parse(req.body), req.headers["X-Dasteam-Token"]]); return answer; };
const runBtn = async (btn, fn, o) => { try { await fn(); toasts.push(o.done()); } catch (e) { toasts.push(o.fail(e)); o.onError(e); } };
const { thermalCurves, fanControls, fanWanted } = new Function("document", "el", "age", "snap", "fetch", "runBtn",
  src + "\nreturn { thermalCurves, fanControls, fanWanted };")(document, el, age, snap, fetch, runBtn);
const box = (fans, more = {}) => ({ queue: "default", name: "box", online: true, fans, ...more });
const buttons = c => c.all().filter(n => n.tag === "button");
const on = c => buttons(c).filter(b => b.attrs["aria-checked"] === "true").map(b => b.textContent);

(async () => {
// The duty panel: a line per channel on the same axis, from 0 to 100 %, also for a fan at 0 %.
const thermal = { t: 1700000000, h1: { step: 60, t0: 1699999880, cpu: [50, 51, 52], fans: { fan1: [900, 900, 900] },
  duty: { cpu: [40, 50, 60], case: [0, 0, 0], gone: [null, null, null] } } };
const curves = thermalCurves(box({ channels: [{ name: "cpu", duty: 62.4 }] }, { thermal }));
const lines = curves.all().filter(n => n.tag === "polyline");
assert.equal(lines.length, 4, "CPU, one fan, two channels");
assert.deepEqual(lines.map(l => l.attrs.points.split(" ").map(p => p.split(",")[0]).join()).filter((x, i, a) => x !== a[0]), []);
const text = curves.text();
for (const part of ["cpu duty 62%", "case duty 0%", "100%", "0%", "duty"]) assert.ok(text.includes(part), part + " in " + text);
assert.ok(!text.includes("gone"), text);
const without = thermalCurves(box(null, { thermal: { ...thermal, h1: { ...thermal.h1, duty: undefined } } }));
assert.equal(without.all().filter(n => n.tag === "polyline").length, 2);
assert.ok(!without.text().includes("duty"));

// No fan service, or offline: nothing.
assert.equal(fanControls(box(undefined)), null);
assert.equal(fanControls(box(report, { online: false })), null);

// The selector: the profiles and `firmware`, the one in effect marked.
let c = fanControls(box(report));
assert.deepEqual(buttons(c).map(b => b.textContent), ["quiet", "loud", "firmware"]);
assert.deepEqual(on(c), ["quiet"]);
assert.ok(!/Applying|alert|event/i.test(c.text()), c.text());

// A click writes the wanted profile, which is marked before a report has it.
await buttons(c)[1].onclick({ stopPropagation() {}, currentTarget: buttons(c)[1] });
assert.deepEqual(sent, [["api/fans/profile", { machine: "box", profile: "loud" }, "tok"]]);
c = fanControls(box(report));
assert.deepEqual(on(c), ["loud"]);
assert.ok(c.text().includes("Applying loud; quiet is in effect."), c.text());
c = fanControls(box({ ...report, wanted: "loud", profile: "loud" }));
assert.deepEqual(on(c), ["loud"]);
assert.ok(!c.text().includes("Applying"));
assert.equal(fanWanted(box({ ...report, wanted: "quiet" })), "quiet", "a report with the click ends its mark");

// A refused click shows what the machine wants again.
answer = { ok: false, status: 400, json: async () => ({ error: "no" }) };
await buttons(fanControls(box(report)))[2].onclick({ stopPropagation() {}, currentTarget: null });
assert.equal(toasts.at(-1), "Could not set the fan profile. no");
assert.deepEqual(on(fanControls(box(report))), ["quiet"]);
// One that no report confirms ends after a time.
answer = { ok: true, json: async () => ({}) };
await buttons(fanControls(box(report)))[1].onclick({ stopPropagation() {}, currentTarget: null });
assert.equal(fanWanted(box(report), Date.now() + 1000), "loud");
assert.equal(fanWanted(box(report), Date.now() + 60000), "quiet");

// What is wrong: a refusal, each alert, the last event when it is over, a service that is not there.
assert.ok(fanControls(box({ ...report, wanted: "loud", refused: "profile loud: why" })).text().includes("Not in effect: profile loud: why"));
const stall = { kind: "stall", channel: "case", detail: "0 rpm" };
c = fanControls(box({ ...report, alerts: [stall], last_event: { ...stall, t: 9400 } }));
const alert = c.all().filter(n => (n.attrs.class || "").split(" ").includes("red"));
assert.deepEqual(alert.map(n => n.textContent), ["Fan alert: stalled (case): 0 rpm"]);
assert.ok(!c.text().includes("Last safety event"));
c = fanControls(box({ ...report, last_event: { kind: "write", channel: "cpu", detail: "x", t: 9400 } }));
assert.ok(c.text().includes("Last safety event: write failed (cpu), 10m ago"), c.text());
assert.ok(fanControls(box({ running: false, since: 1 })).text().includes("does not run"));
assert.ok(fanControls(box({ running: null, error: "timed out" })).text().includes("does not answer: timed out"));
c = fanControls(box({ ...report, mode: "monitor", profile: null }));
assert.equal(buttons(c).length, 0);
assert.ok(c.text().includes("monitored only") && !c.text().includes("Applying"), c.text());

// Only the person at the page sets a profile.
snap.ui.as = null;
assert.ok(buttons(fanControls(box(report))).every(b => b.attrs.disabled === "true"));
})().catch(e => { console.error(e); process.exit(1); });
"""
        subprocess.run(["node", "-e", script, str(PAGE), json.dumps(report())], check=True)
        self.assertIn("thermalCurves(w), fanControls(w)", PAGE.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
