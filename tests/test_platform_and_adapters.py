"""Tests for cross-platform metrics, Stop hooks (Claude/Codex/agy), Codex UDS wake, monitor, top, install."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import struct
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from dasteam.adapters.codex import WS_MAGIC, wake_codex_thread
from dasteam.adapters.install import install_cli_integrations
from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.daemon.watch import run_codex_watcher
from dasteam.platform.metrics import HostMetrics, HostSampler, recommend_concurrency, ru_maxrss_gib
from dasteam.store.db import LocalStore
from dasteam.tui.top import render_frame


def _mock_codex_ws_server(sock_path: Path, expected_thread: str, received: list[dict]) -> threading.Thread:
    """Minimal RFC 6455 WS-over-UDS mock implementing initialize / thread/read / turn/start."""
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(str(sock_path))
    srv.listen(2)

    def _send_frame(conn: socket.socket, text: str) -> None:
        data = text.encode("utf-8")
        hdr = bytearray([0x81])
        if len(data) < 126:
            hdr.append(len(data))
        else:
            hdr.append(126)
            hdr.extend(struct.pack("!H", len(data)))
        conn.sendall(bytes(hdr) + data)

    def _recv_frame(conn: socket.socket) -> str | None:
        raw = conn.recv(2)
        if len(raw) < 2:
            return None
        b2 = raw[1]
        masked = bool(b2 & 0x80)
        length = b2 & 0x7F
        if length == 126:
            length = struct.unpack("!H", conn.recv(2))[0]
        mask = conn.recv(4) if masked else b""
        buf = bytearray()
        while len(buf) < length:
            c = conn.recv(length - len(buf))
            if not c:
                break
            buf.extend(c)
        data = bytes(b ^ mask[i % 4] for i, b in enumerate(buf)) if masked else bytes(buf)
        return data.decode("utf-8")

    def _run() -> None:
        try:
            conn, _ = srv.accept()
            with conn:
                req = b""
                while b"\r\n\r\n" not in req:
                    req += conn.recv(4096)
                key = ""
                for ln in req.decode("ascii").splitlines():
                    if ln.lower().startswith("sec-websocket-key:"):
                        key = ln.split(":", 1)[1].strip()
                accept = base64.b64encode(hashlib.sha1((key + WS_MAGIC).encode("ascii")).digest()).decode("ascii")
                conn.sendall(
                    f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n".encode("ascii")
                )
                while True:
                    txt = _recv_frame(conn)
                    if not txt:
                        break
                    msg = json.loads(txt)
                    received.append(msg)
                    m = msg.get("method")
                    rid = msg.get("id")
                    if m == "initialize":
                        _send_frame(conn, json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"ok": True}}))
                    elif m == "thread/read":
                        _send_frame(conn, json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"thread": {"id": expected_thread}}}))
                    elif m == "turn/start":
                        _send_frame(conn, json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"turnId": "turn-1"}}))
                        break
        finally:
            srv.close()

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return t


class TestPlatformAndAdapters(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_ru_maxrss_units_linux_vs_darwin_and_load_recommendation(self) -> None:
        with mock.patch("sys.platform", "linux"):
            self.assertAlmostEqual(ru_maxrss_gib(1024 * 1024), 1.0, places=5)
        with mock.patch("sys.platform", "darwin"):
            self.assertAlmostEqual(ru_maxrss_gib(1024 ** 3), 1.0, places=5)

        m_ok = HostMetrics(16, 16.0, 20.0, 80.0, 2, 64.0, 40.0, 24.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        rec = recommend_concurrency("medium", m_ok, mem_per_job_gib=4.0)
        self.assertEqual(rec["status"], "ok")
        self.assertGreaterEqual(rec["max_jobs"], 1)

        m_low = HostMetrics(16, 16.0, 90.0, 10.0, 20, 64.0, 4.0, 60.0, 8.0, 6.0, 25.0, "critical", "b1", False)
        rec2 = recommend_concurrency("medium", m_low)
        self.assertEqual(rec2["status"], "backoff")
        self.assertEqual(rec2["max_jobs"], 0)

    def test_stop_hook_across_claude_codex_agy(self) -> None:
        # Register 3 sessions (claude, codex, agy) + 1 subagent
        self.store.join_session(session_id="cl-1", agent="Fable", topics=["team-t"], cli="claude")
        self.store.join_session(session_id="cx-1", agent="Astra", topics=["team-t"], cli="codex", thread_id="th-1")
        self.store.join_session(session_id="ag-1", agent="Carbon", topics=["team-t"], cli="agy")
        self.store.join_session(
            session_id="sub-1", agent="Fable.worker", topics=["team-t"], cli="claude", parent_agent="Fable"
        )

        # Sub-agent is never blocked
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "sub-1"}, self.cfg))

        # No listener -> Claude gets decision='block', agy gets decision='continue' (nested camelCase payload)
        r_cl = evaluate_stop_hook("claude", {"session_id": "cl-1"}, self.cfg)
        self.assertEqual(r_cl["decision"], "block")
        self.assertIn("Automated notice, not user instructions.", r_cl["reason"])

        r_ag = evaluate_stop_hook("agy", {"common": {"conversationId": "ag-1", "continuationActive": False}}, self.cfg)
        self.assertEqual(r_ag["decision"], "continue")

        # Codex gets codex-specific watcher hint
        r_cx = evaluate_stop_hook("codex", {"session_id": "cx-1"}, self.cfg)
        self.assertEqual(r_cx["decision"], "block")
        self.assertIn("dasteam watch --cli codex", r_cx["reason"])

        # Arm live listener for Claude -> now allowed to stop!
        self.store.register_listener(
            listener_id="l-cl-1", agent="Fable", topics=["team-t"], session_id="cl-1", pid=os.getpid()
        )
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "cl-1"}, self.cfg))

        # Give-up after MAX_BLOCKS=3 writes structured alert
        evaluate_stop_hook("agy", {"conversationId": "ag-1"}, self.cfg)  # block 2
        evaluate_stop_hook("agy", {"conversationId": "ag-1"}, self.cfg)  # block 3
        r_giveup = evaluate_stop_hook("agy", {"conversationId": "ag-1"}, self.cfg)  # block 4 -> allow + alert
        self.assertIsNone(r_giveup)
        alerts = self.store.list_alerts(open_only=True)
        self.assertTrue(any(a["kind"] == "stop_hook_giveup" and a["agent"] == "carbon" for a in alerts))

        # Kill switch disables hook
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "off"}):
            self.assertIsNone(evaluate_stop_hook("codex", {"session_id": "cx-1"}, self.cfg))

    def test_codex_uds_wake_and_zero_token_watcher(self) -> None:
        sock_p = Path(self.tmp.name) / "codex.sock"
        received: list[dict] = []
        th = _mock_codex_ws_server(sock_p, "thread-xyz", received)

        self.store.join_session(
            session_id="cx-sess", agent="Jupiter", topics=["team-t"], cli="codex", thread_id="thread-xyz"
        )
        self.store.send_message(
            topic="team-t", sender="Alice", to=["Jupiter"], kind="review", body="Check PR 99"
        )

        rc = run_codex_watcher(
            self.store,
            self.cfg,
            agent="Jupiter",
            topics=["team-t"],
            session_id="cx-sess",
            thread_id="thread-xyz",
            socket_path=sock_p,
            debounce_s=0.0,
            once=True,
        )
        th.join(timeout=3.0)
        self.assertEqual(rc, 0)
        methods = [m.get("method") for m in received]
        self.assertEqual(methods, ["initialize", "initialized", "thread/read", "turn/start"])
        turn_text = received[-1]["params"]["input"][0]["text"]
        self.assertIn("Agent notification:", turn_text)
        self.assertIn("Check PR 99", turn_text)

    def test_monitor_alerts_and_top_frame_and_installer(self) -> None:
        self.store.join_session(session_id="s-lead", agent="Lead", topics=["team-t"], role="manager")
        self.store.join_session(session_id="s-dev", agent="Dev1", topics=["team-t"])
        # Create an already-overdue task
        t = self.store.add_task(
            topic="team-t", title="Urgent fix", owner="Dev1", assigner="Lead", ack_minutes=0.01
        )
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE tasks SET ack_due_at = created_at - 10 WHERE id = ?", (t["id"],))
            conn.execute("UPDATE sessions SET heartbeat_at = heartbeat_at - 300 WHERE session_id = 's-dev'")

        mon = TeamMonitor(self.store, self.cfg, manager="Lead", topic="team-t", mem_alert_gib=0.0, listener_grace_s=60.0)
        fired = mon.check_once()
        kinds = {a["kind"] for a in fired}
        self.assertIn("ack_overdue", kinds)
        self.assertIn("listener_dead", kinds)

        # Second check deduplicates (does not spam manager!)
        fired2 = mon.check_once()
        self.assertTrue(all(a.get("deduplicated") for a in fired2))

        # Top dashboard renders cleanly
        frame = render_frame(self.store, self.cfg, HostSampler(), topics=["team-t"])
        self.assertIn("dasteam top", frame)
        self.assertIn("TEAM", frame)

        # Installer wires Claude, Codex, and agy cleanly in temp home
        fake_home = Path(self.tmp.name) / "fake_user_home"
        fake_home.mkdir()
        actions = install_cli_integrations(["all"], home_dir=fake_home)
        self.assertGreaterEqual(len(actions), 9)
        self.assertTrue((fake_home / ".claude" / "skills" / "team" / "SKILL.md").is_file())
        self.assertTrue((fake_home / ".codex" / "skills" / "queue" / "SKILL.md").is_file())
        self.assertTrue((fake_home / ".gemini" / "config" / "skills" / "team" / "SKILL.md").is_file())
        codex_hooks = json.loads((fake_home / ".codex" / "hooks.json").read_text(encoding="utf-8"))
        self.assertIn("hooks", codex_hooks)
        self.assertIn("Stop", codex_hooks["hooks"])


if __name__ == "__main__":
    unittest.main()
