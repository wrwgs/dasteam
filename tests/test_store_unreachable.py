# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Owner alerting when the store is unreachable for over 2 minutes (#6832):
monitor remote-store outage tracking, store-host daemon health check, remote-host
`dasteam serve` storewatch, dashboard SSE outage banner, and platform notifier."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon import serve
from dasteam.daemon.monitor import TeamMonitor
from dasteam.daemon.server import start_daemon
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui.web import Dashboard
from dasteam.util import StoreBusy, StoreUnavailable, UsageError

ROOT = Path(__file__).resolve().parents[1]
PAGE = ROOT / "src" / "dasteam" / "tui" / "web_page.html"


class FakeClock:
    def __init__(self, start_mono: float = 1000.0, start_wall: float = 1700000000.0) -> None:
        self.mono = start_mono
        self.wall = start_wall

    def monotonic(self) -> float:
        return self.mono

    def now_ts(self) -> float:
        return self.wall

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds


class SteppingStop:
    """Stop event stand-in for `TeamMonitor.run()` that advances a fake clock each pass."""

    def __init__(self, clock: FakeClock, steps: list[float]) -> None:
        self._clock = clock
        self._steps = list(steps)
        self._stopped = False

    def is_set(self) -> bool:
        return self._stopped

    def set(self) -> None:
        self._stopped = True

    def wait(self, _timeout: float | None = None) -> bool:
        if not self._steps:
            self._stopped = True
            return True
        self._clock.advance(self._steps.pop(0))
        return False


class TestTeamMonitorRemoteStoreUnreachable(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text('timezone = "UTC"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, url="http://127.0.0.1:17742", allow_unsafe_fs=True)
        self.cfg.monitor["disk_alert_gib"] = 0

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_remote_store_outage_over_2m_alerts_once_and_clears_on_recovery(self) -> None:
        clock = FakeClock()
        notices: list[tuple[str, str]] = []
        err_buf = io.StringIO()

        store = mock.MagicMock(spec=RemoteStore)
        store.url = "http://127.0.0.1:17742"
        store.config = self.cfg

        # Sequence of outcomes across monitor passes (times: 0, 60, 120, 125, 155, 185, 215, 245, 370):
        # 0s, 60s, 120s: failing (not yet > 120s -> NO alert)
        # 125s: failing (> 120s -> alert ONCE)
        # 155s, 185s: still failing (NO duplicate alert)
        # 215s: succeeds (recovered -> clears state)
        # 245s: new failure (elapsed 0s -> no alert yet)
        # 370s: still failing (elapsed 125s > 120s -> second alert ONCE)
        outcomes: list[BaseException | None] = [
            StoreUnavailable("connection refused"),
            StoreUnavailable("connection refused"),
            StoreUnavailable("connection refused"),
            StoreUnavailable("connection refused"),
            StoreUnavailable("connection refused"),
            StoreUnavailable("connection refused"),
            None,
            StoreUnavailable("reset by peer"),
            StoreUnavailable("reset by peer"),
        ]
        calls = 0

        def fake_check_once() -> list[dict[str, Any]]:
            nonlocal calls
            outcome = outcomes[calls]
            calls += 1
            if outcome is not None:
                raise outcome
            return []

        mon = TeamMonitor(
            store,
            self.cfg,
            mem_alert_gib=0.0,
            store_grace_s=120.0,
            _clock=clock.monotonic,
            _wall_clock=clock.now_ts,
            _notify_owner=lambda title, body: (notices.append((title, body)) or True),
        )
        stop = SteppingStop(clock, [60.0, 60.0, 5.0, 30.0, 30.0, 30.0, 30.0, 125.0])
        with mock.patch.object(mon, "check_once", side_effect=fake_check_once), contextlib.redirect_stderr(err_buf):
            rc = mon.run(interval_s=30.0, stop=stop)  # type: ignore[arg-type]

        self.assertEqual(rc, 0)
        self.assertEqual(calls, len(outcomes))
        self.assertEqual(len(notices), 2, notices)
        self.assertIn("http://127.0.0.1:17742", notices[0][1])
        self.assertIn("connection refused", notices[0][1])
        self.assertIn("reset by peer", notices[1][1])
        stderr = err_buf.getvalue()
        self.assertEqual(stderr.count("has been unreachable"), 2, stderr)
        self.assertEqual(stderr.count("reachable again"), 1, stderr)

    def test_default_monitor_survives_store_unavailable_without_crashing(self) -> None:
        """Even with default constructor args, `TeamMonitor.run()` catches `StoreUnavailable`
        and alerts after 2m rather than crashing."""
        clock = FakeClock()
        notices: list[tuple[str, str]] = []
        err_buf = io.StringIO()
        store = mock.MagicMock(spec=RemoteStore)
        store.url = "http://127.0.0.1:17742"
        store.config = self.cfg

        with mock.patch("dasteam.daemon.monitor.time.monotonic", side_effect=clock.monotonic), \
             mock.patch("dasteam.daemon.storewatch.time.monotonic", side_effect=clock.monotonic), \
             mock.patch("dasteam.daemon.monitor.notify_owner", side_effect=lambda t, b: (notices.append((t, b)) or True)):
            mon = TeamMonitor(store, self.cfg, mem_alert_gib=0.0)
            stop = SteppingStop(clock, [125.0])
            with mock.patch.object(mon, "check_once", side_effect=StoreUnavailable("down")), \
                 contextlib.redirect_stderr(err_buf):
                rc = mon.run(interval_s=30.0, stop=stop)  # type: ignore[arg-type]
        self.assertEqual(rc, 0)
        self.assertEqual(len(notices), 1)
        self.assertIn("has been unreachable", err_buf.getvalue())

    def test_brief_outage_under_or_at_2m_and_store_busy_do_not_alert(self) -> None:
        clock = FakeClock()
        notices: list[tuple[str, str]] = []
        err_buf = io.StringIO()

        store = mock.MagicMock(spec=RemoteStore)
        store.url = "http://127.0.0.1:17742"
        store.config = self.cfg

        outcomes: list[BaseException | None] = [
            StoreUnavailable("restarting"),
            StoreUnavailable("restarting"),  # at +120s (exactly 2m, not over 2m)
            None,                            # recovers before >2m
            StoreBusy("locked"),
            StoreBusy("locked"),             # busy for +180s -> never store_unreachable
        ]
        idx = 0

        def fake_check_once() -> list[dict[str, Any]]:
            nonlocal idx
            outcome = outcomes[idx]
            idx += 1
            if outcome is not None:
                raise outcome
            return []

        mon = TeamMonitor(
            store,
            self.cfg,
            mem_alert_gib=0.0,
            store_grace_s=120.0,
            _clock=clock.monotonic,
            _wall_clock=clock.now_ts,
            _notify_owner=lambda title, body: (notices.append((title, body)) or True),
        )
        stop = SteppingStop(clock, [120.0, 10.0, 10.0, 180.0])
        with mock.patch.object(mon, "check_once", side_effect=fake_check_once), contextlib.redirect_stderr(err_buf):
            rc = mon.run(interval_s=30.0, stop=stop)  # type: ignore[arg-type]

        self.assertEqual(rc, 0)
        self.assertEqual(notices, [])
        self.assertNotIn("store_unreachable", err_buf.getvalue())

    def test_once_mode_still_raises_store_unavailable(self) -> None:
        store = mock.MagicMock(spec=RemoteStore)
        store.url = "http://127.0.0.1:17742"
        store.config = self.cfg
        mon = TeamMonitor(store, self.cfg, mem_alert_gib=0.0)
        with mock.patch.object(mon, "check_once", side_effect=StoreUnavailable("down")):
            with self.assertRaises(StoreUnavailable):
                mon.run(once=True)


class TestTeamMonitorLocalDaemonUnreachable(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            'timezone = "UTC"\n[web]\nas = "Owner"\n[daemon]\nlisten = "0.0.0.0:17742"\n',
            encoding="utf-8",
        )
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.monitor["disk_alert_gib"] = 0
        self.store = LocalStore(self.cfg)
        self.store.create_topic("ops")
        self.store.join_session(session_id="m", agent="Mars", topics=["ops"], role="manager", status="managing")
        self.store.register_listener(listener_id="lm", agent="Mars", topics=["ops"], session_id="m", pid=os.getpid())

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_local_daemon_down_over_2m_alerts_owner_and_auto_resolves(self) -> None:
        clock = FakeClock()
        notices: list[tuple[str, str]] = []
        err_buf = io.StringIO()
        healthy = {"ok": False}

        def fake_probe(url: str) -> dict[str, Any]:
            self.assertEqual(url, "http://127.0.0.1:17742")
            if not healthy["ok"]:
                raise StoreUnavailable("connection refused")
            return {"ok": True}

        mon = TeamMonitor(
            self.store,
            self.cfg,
            mem_alert_gib=0.0,
            listener_grace_s=1e9,
            store_grace_s=120.0,
            _clock=clock.monotonic,
            _wall_clock=clock.now_ts,
            _notify_owner=lambda title, body: (notices.append((title, body)) or True),
        )
        with mock.patch.object(mon, "_probe_daemon_health", side_effect=fake_probe), contextlib.redirect_stderr(err_buf):
            # t=0 and t=120s: not over 2m yet -> no alert or owner question.
            mon.check_once()
            clock.advance(120.0)
            mon.check_once()
            self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "store_unreachable"], [])
            self.assertEqual(self.store.owner_questions(state="open"), [])
            self.assertEqual(notices, [])

            # t=125s (> 2m): fires alert (to Owner + Mars), optionless owner question, and out-of-band notice ONCE.
            clock.advance(5.0)
            mon.check_once()
            # Repeat check while still down: no duplicate notice, alert, or question; _managed_panes must NOT withdraw it.
            clock.advance(30.0)
            mon.check_once()

            alerts = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "store_unreachable"]
            self.assertEqual(len(alerts), 1)
            self.assertIn("http://127.0.0.1:17742", alerts[0]["detail"])
            self.assertEqual(len(notices), 1)

            msgs = [m for m in self.store.recent_messages(topics=["ops"]) if "store_unreachable" in m["subject"]]
            recipients = {(m["kind"], tuple(m["to"])) for m in msgs}
            self.assertIn(("block", ("Owner",)), recipients)
            self.assertIn(("alert", ("Mars",)), recipients)

            qs = self.store.owner_questions(state="open")
            self.assertEqual(len(qs), 1)
            self.assertEqual((qs[0]["asker"], qs[0]["owner"], qs[0]["options"]), ("dasteam.monitor", "Owner", []))
            self.assertIn("http://127.0.0.1:17742", qs[0]["text"])

            # Owner dismisses notice with OK while still down -> NOT re-filed on next pass.
            self.store.answer_owner_question(question_id=qs[0]["id"], by="Owner", choice="OK")
            clock.advance(30.0)
            mon.check_once()
            self.assertEqual(self.store.owner_questions(state="open"), [])

            # Recovery: auto-resolves alert cleanly.
            healthy["ok"] = True
            clock.advance(30.0)
            mon.check_once()
            self.assertEqual([a for a in self.store.list_alerts(open_only=True) if a["kind"] == "store_unreachable"], [])

            # A second outage > 2m files a new alert & owner question, which auto-withdraws on recovery.
            healthy["ok"] = False
            mon.check_once()
            clock.advance(125.0)
            mon.check_once()
            [q2] = self.store.owner_questions(state="open")
            self.assertNotEqual(q2["id"], qs[0]["id"])
            healthy["ok"] = True
            clock.advance(30.0)
            mon.check_once()
            self.assertEqual([a for a in self.store.list_alerts(open_only=True) if a["kind"] == "store_unreachable"], [])
            self.assertEqual(self.store.owner_questions(state="open"), [])
            [closed_q2] = self.store.owner_questions(state="all", ids=[q2["id"]])
            self.assertEqual((closed_q2["state"], closed_q2["closed_by"]), ("withdrawn", "dasteam.monitor"))

    def test_daemon_port_zero_is_not_probed(self) -> None:
        from dasteam.daemon import storewatch

        self.cfg.daemon = {"listen": "127.0.0.1:0"}
        self.assertIsNone(storewatch.daemon_health_url(self.cfg))


class TestServeStoreWatch(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text('timezone = "UTC"\n', encoding="utf-8")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_storewatch_alerts_once_after_threshold_and_recovers_against_real_daemon(self) -> None:
        from dasteam.daemon import storewatch

        srv, _ = start_daemon(load_config(home=self.home, allow_unsafe_fs=True), host="127.0.0.1", port=0)
        port = srv.server_address[1]
        url = f"http://127.0.0.1:{port}"
        t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t.start()
        try:
            cfg = load_config(home=self.home, url=url, allow_unsafe_fs=True)
            clock = FakeClock()
            notices: list[tuple[str, str]] = []
            err_buf = io.StringIO()
            watch = storewatch.StoreWatch(
                RemoteStore(cfg, url),
                cfg,
                host="mac-owner",
                threshold_s=120.0,
                clock=clock.monotonic,
                wall_clock=clock.now_ts,
                notify=lambda title, body: (notices.append((title, body)) or True),
            )
            with contextlib.redirect_stderr(err_buf):
                self.assertIsNone(watch.check())  # daemon up -> healthy
            srv.shutdown()
            srv.server_close()
            t.join(timeout=5.0)

            with contextlib.redirect_stderr(err_buf):
                self.assertIsNone(watch.check())  # t=0: first failure
                clock.advance(120.0)
                self.assertIsNone(watch.check())  # t=120: still not over 2m
                clock.advance(1.0)
                ev = watch.check()                # t=121: >2m -> alert!
                self.assertIsNotNone(ev)
                assert ev is not None
                self.assertTrue(ev["newly_alerted"])
                self.assertEqual(len(notices), 1)
                self.assertIn("mac-owner", notices[0][0])
                self.assertIn(url, notices[0][1])

                clock.advance(30.0)
                ev2 = watch.check()               # still down -> no second notice
                self.assertIsNotNone(ev2)
                assert ev2 is not None
                self.assertFalse(ev2["newly_alerted"])
                self.assertEqual(len(notices), 1)

            # Restart daemon on same port -> recovery clears state.
            srv2, _ = start_daemon(load_config(home=self.home, allow_unsafe_fs=True), host="127.0.0.1", port=port)
            t2 = threading.Thread(target=srv2.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            t2.start()
            try:
                clock.advance(15.0)
                with contextlib.redirect_stderr(err_buf):
                    rec = watch.check()
                self.assertIsNotNone(rec)
                assert rec is not None
                self.assertTrue(rec["recovered"])
                self.assertIn("reachable again", err_buf.getvalue())
            finally:
                srv2.shutdown()
                srv2.server_close()
                t2.join(timeout=5.0)
        finally:
            if t.is_alive():
                srv.shutdown()
                srv.server_close()
                t.join(timeout=5.0)

    def test_serve_starts_storewatch_only_for_remote_store(self) -> None:
        from dasteam.daemon import storewatch

        started: list[str] = []

        class FakeWatch:
            def __init__(self, store: Any, config: Any, *, host: str, **_: Any) -> None:
                started.append(f"{host}:{store.url}")

            def run(self, stop: threading.Event) -> None:
                stop.wait()

        local_cfg = load_config(home=self.home, allow_unsafe_fs=True)
        remote_cfg = load_config(home=self.home, url="http://192.0.2.1:7742", allow_unsafe_fs=True)
        unix_cfg = load_config(home=self.home, url="unix:///tmp/dasteam.sock", allow_unsafe_fs=True)
        stop = threading.Event()
        stop.set()
        with mock.patch.object(storewatch, "StoreWatch", FakeWatch), contextlib.redirect_stderr(io.StringIO()):
            serve.serve(local_cfg, stop=stop, roles=[])
            self.assertEqual(started, [])
            serve.serve(remote_cfg, stop=stop, roles=[])
            serve.serve(unix_cfg, stop=stop, roles=[])
        self.assertEqual(len(started), 2)
        self.assertTrue(started[0].endswith(":http://192.0.2.1:7742"))
        self.assertTrue(started[1].endswith(":unix:///tmp/dasteam.sock"))

    def test_invalid_store_grace_config_raises_usage_error(self) -> None:
        from dasteam.daemon import storewatch

        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        for bad in (-1, "abc", True, float("inf")):
            cfg.monitor["store_grace_s"] = bad
            with self.assertRaises(UsageError):
                storewatch.configured_store_grace_s(cfg)


class TestDashboardStoreOutage(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text('timezone = "UTC"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_dashboard_pushes_store_outage_after_2m_and_clears_on_recovery(self) -> None:
        clock = FakeClock()
        dash = Dashboard(
            self.store,
            self.cfg,
            interval_s=0.25,
            store_grace_s=120.0,
            _clock=clock.monotonic,
            _wall_clock=clock.now_ts,
        )
        # Initial healthy snapshot.
        dash.refresh()
        v0 = dash.version
        self.assertIsNone(json.loads(dash.payload)["store_outage"])

        # Simulate RemoteStore becoming unreachable.
        with mock.patch("dasteam.tui.web.collect", side_effect=StoreUnavailable("connection refused")):
            dash.refresh()  # t=0: starts timer, does not push outage yet
            self.assertEqual(dash.version, v0)
            clock.advance(120.0)
            dash.refresh()  # t=120s: still not >2m
            self.assertEqual(dash.version, v0)
            clock.advance(5.0)
            dash.refresh()  # t=125s: >2m -> pushes store_outage section!
            self.assertEqual(dash.version, v0 + 1)
            snap = json.loads(dash.payload)
            self.assertIsNotNone(snap["store_outage"])
            self.assertEqual(snap["store_outage"]["elapsed_s"], 125)
            self.assertIn("connection refused", snap["store_outage"]["error"])

            # Next refresh 1s later: throttled (no SSE spam).
            clock.advance(1.0)
            dash.refresh()
            self.assertEqual(dash.version, v0 + 1)

        # Store comes back -> next refresh clears store_outage and bumps version.
        clock.advance(10.0)
        dash.refresh()
        self.assertGreater(dash.version, v0 + 1)
        self.assertIsNone(json.loads(dash.payload)["store_outage"])

    def test_dashboard_startup_outage_pushes_banner_before_first_snapshot(self) -> None:
        clock = FakeClock()
        dash = Dashboard(
            self.store,
            self.cfg,
            interval_s=0.25,
            store_grace_s=120.0,
            _clock=clock.monotonic,
            _wall_clock=clock.now_ts,
        )
        with mock.patch("dasteam.tui.web.collect", side_effect=StoreUnavailable("still booting")):
            dash.refresh()
            clock.advance(125.0)
            dash.refresh()
        self.assertEqual(dash.version, 1)
        snap = json.loads(dash.payload)
        self.assertEqual(snap["store_outage"]["elapsed_s"], 125)
        self.assertIn("still booting", snap["store_outage"]["error"])

    def test_cli_monitor_store_grace_flag_parses(self) -> None:
        from dasteam.cli import build_parser

        args = build_parser().parse_args(["monitor", "--store-grace", "90"])
        self.assertEqual(args.store_grace, 90.0)
        args_off = build_parser().parse_args(["monitor", "--store-grace", "0"])
        self.assertEqual(args_off.store_grace, 0.0)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_web_page_renders_and_clears_store_outage_banner(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const nodes = {
  "store-outage": { hidden: true, textContent: "" },
  live: { className: "live on" },
  livetext: { textContent: "live" },
};
const document = { getElementById: id => nodes[id] };
const setText = (id, t) => { nodes[id].textContent = t; };
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
eval([fn("age"), fn("renderStoreOutage")].join("\n"));

renderStoreOutage({ store_outage: { elapsed_s: 135, url: "http://127.0.0.1:7742", error: "connection refused" } });
assert.equal(nodes["store-outage"].hidden, false);
assert.match(nodes["store-outage"].textContent, /Store unreachable/);
assert.match(nodes["store-outage"].textContent, /127\.0\.0\.1:7742/);
assert.equal(nodes.live.className, "live off");
assert.equal(nodes.livetext.textContent, "store unreachable");

renderStoreOutage({ store_outage: null });
assert.equal(nodes["store-outage"].hidden, true);
assert.equal(nodes["store-outage"].textContent, "");
assert.equal(nodes.live.className, "live on");
assert.equal(nodes.livetext.textContent, "live");
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)


class TestPlatformNotify(unittest.TestCase):
    def test_macos_and_linux_notification_commands_and_fail_open(self) -> None:
        from dasteam.platform import notify

        mac = notify.notification_command(
            'DasTeam "alert"',
            '-leading "quote"\nline2',
            platform="darwin",
            exists=lambda p: p == "/usr/bin/osascript",
        )
        self.assertIsNotNone(mac)
        assert mac is not None
        self.assertEqual(mac[0], "/usr/bin/osascript")
        self.assertIn("--", mac)
        idx = mac.index("--")
        self.assertEqual(mac[idx + 1 :], ['-leading "quote" line2', 'DasTeam "alert"'])

        linux = notify.notification_command(
            "DasTeam",
            "store down",
            platform="linux",
            env={"DISPLAY": ":0"},
            which=lambda name: "/usr/bin/notify-send" if name == "notify-send" else None,
        )
        self.assertEqual(linux, ["/usr/bin/notify-send", "-u", "critical", "--", "DasTeam", "store down"])

        # Headless Linux (no DISPLAY/WAYLAND_DISPLAY/DBUS) -> None.
        self.assertIsNone(
            notify.notification_command(
                "DasTeam",
                "store down",
                platform="linux",
                env={},
                which=lambda name: "/usr/bin/notify-send" if name == "notify-send" else None,
            )
        )

        # Fail-open when subprocess raises OSError.
        with mock.patch.object(notify, "notification_command", return_value=["/bin/false"]), \
             mock.patch.object(notify.subprocess, "run", side_effect=OSError("no exec")):
            self.assertFalse(notify.notify_owner("t", "b"))


if __name__ == "__main__":
    unittest.main()
