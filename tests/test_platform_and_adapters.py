# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tests for cross-platform metrics, Stop hooks (Claude/Codex/agy), Codex UDS wake, monitor, top, install."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import io
import json
import os
import re
import socket
import sqlite3
import struct
import sys
import tempfile
import threading
import unittest
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.adapters.base import CliSessionContext, detect_cli_session
from dasteam.adapters.codex import WS_MAGIC, wake_codex_thread
from dasteam.adapters.install import install_cli_integrations
from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.cli import run_cli as run_meta_cli
from dasteam.config import QueueConfig, load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.daemon.watch import run_codex_watcher
from dasteam.msg.cli import run_cli as run_msg_cli
from dasteam.platform import metrics as metrics_mod
from dasteam.platform.metrics import (
    DiskSpace,
    HostMetrics,
    HostSampler,
    boot_id,
    darwin_memory,
    is_container,
    _linux_cgroup_mem,
    linux_memory,
    recommend_concurrency,
    ru_maxrss_gib,
)
from dasteam.queue.cli import run_cli as run_queue_cli
from dasteam.store.db import LocalStore
from dasteam.queue.manifest import single_shard_manifest, validate_manifest
from dasteam.queue.scheduler import Accounts, History, plan
from cluster import worker_view
from dasteam.tui.top import SECTION_WEIGHTS, Style, _pr_watch_lines, _allocate_rows, _cut, _mem_tag, _visible_len, render_frame
from dasteam.util import UsageError, fmt_age_short, now_ts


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

    def test_monitor_flags_dead_dispatcher_and_resolves(self) -> None:
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        self.store.submit_job(
            job_id="j1", queue_name="q1", who="Dev1", team="default", prio="medium", label="x", manifest=manifest
        )
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, dispatcher_grace_s=60.0)

        def dispatcher_alerts() -> list[dict]:
            return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "dispatcher_dead"]

        mon.check_once()  # no lease at all
        self.assertEqual(len(dispatcher_alerts()), 1)
        self.store.set_queue_meta("q1", "dispatcher_lease", {"pid": 1, "host": "h", "t": now_ts() - 600})
        mon.check_once()  # stale lease: a dead dispatcher; supersedes the first alert
        self.assertEqual(["not renewed" in a["detail"] for a in dispatcher_alerts()], [True])
        self.store.set_queue_meta("q1", "dispatcher_lease", {"pid": 1, "host": "h", "t": now_ts()})
        mon.check_once()  # fresh lease resolves
        self.assertEqual(dispatcher_alerts(), [])

    def test_free_disk_header_and_manager_alert(self) -> None:
        gib = 1024 ** 3
        self.store.join_session(session_id="m", agent="Manager", topics=["team-t"], role="manager")
        mon = TeamMonitor(self.store, self.cfg)
        self.assertEqual(mon.disk_alert_gib, 150)
        self.cfg.monitor["disk_alert_gib"] = 160
        mon = TeamMonitor(self.store, self.cfg)
        with mock.patch.object(DiskSpace, "sample", return_value=DiskSpace(512 * gib, 2048 * gib)) as sample:
            frame = render_frame(self.store, self.cfg, HostSampler())
            self.assertLess(frame.index("DISK 512g/2t free"), frame.index("SWAP"))
            sample.assert_called_once_with(self.home)
            sample.return_value = DiskSpace(160 * gib - 1, 2048 * gib)
            mon.check_once()
            mon.check_once()
            sample.return_value = None  # unavailable reading cannot resolve a low-space alert
            mon.check_once()
            [alert] = [a for a in self.store.list_alerts() if a["kind"] == "host_low_disk"]
            [mail] = [m for m in self.store.recent_messages() if "host_low_disk" in m["subject"]]
            self.assertEqual((mail["to"], mail["priority"]), (["Manager"], "urgent"))
            self.assertIn(str(self.home), alert["detail"])
            sample.return_value = DiskSpace(160 * gib, 2048 * gib)
            mon.check_once()
            self.assertFalse(any(a["kind"] == "host_low_disk" for a in self.store.list_alerts()))
            sample.return_value = DiskSpace(0, 2048 * gib)
            mon.check_once()
            self.assertEqual(len([m for m in self.store.recent_messages() if "host_low_disk" in m["subject"]]), 2)

    def test_low_memory_alert_does_not_count_reclaimable_slab(self) -> None:
        # 48 GiB "available", 47.6 GiB of it reclaimable slab: headroom 0.4 GiB < 6 GiB alerts.
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=6.0)
        squeezed = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False,
                               mem_free_gib=0.4, mem_cache_gib=0.0, mem_slab_gib=47.6, mem_headroom_gib=0.4)
        mon.sampler = SimpleNamespace(sample=lambda interval_s=0.0: squeezed)  # type: ignore[assignment]
        mon.check_once()
        mon.check_once()  # second low sample in a row fires
        low = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "host_low_mem"]
        self.assertEqual(len(low), 1)
        self.assertIn("headroom low: 0.4G (avail 48.0G)", low[0]["detail"])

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

    def test_memory_breakdown_and_slab_free_headroom(self) -> None:
        mi = {"MemTotal": 78.0, "MemFree": 0.4, "MemAvailable": 48.0,
              "Active(file)": 3.0, "Inactive(file)": 6.0, "SReclaimable": 32.0}
        mem = linux_memory(mi, None)
        self.assertEqual(
            (mem["avail"], mem["free"], mem["cache"], mem["slab"], mem["headroom"]), (48.0, 0.4, 9.0, 32.0, 16.0)
        )
        # A limited cgroup reports its own free/cache/slab; its free memory caps avail and headroom.
        cg = {"limit": 20.0, "avail": 12.0, "cache": 2.0, "slab": 1.0}
        mem = linux_memory(mi, cg)
        self.assertEqual(
            (mem["total"], mem["avail"], mem["free"], mem["cache"], mem["slab"], mem["headroom"]),
            (20.0, 12.0, 0.4, 2.0, 1.0, 12.0),
        )
        # The kernel's own slab is kept beside the cgroup's, which may count none.
        self.assertEqual(linux_memory(mi, {**cg, "slab": 0.0})["kernel_slab"], 32.0)
        # Without SReclaimable (older kernels) headroom is MemAvailable.
        self.assertEqual(linux_memory({"MemTotal": 8.0, "MemAvailable": 5.0}, None)["headroom"], 5.0)

    def test_container_counts_clean_unmapped_file_cache_as_available(self) -> None:
        gib = 1 << 30
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "memory.max").write_text(f"{30 * gib}\n")
            (root / "memory.current").write_text(f"{25 * gib}\n")
            self.assertEqual(_linux_cgroup_mem(root)["avail"], 5.0)  # no memory.stat
            # Active or not does not matter; shmem, mapped, dirty and writeback pages are held.
            (root / "memory.stat").write_text(f"file {24 * gib}\ninactive_file {3 * gib}\nshmem {gib}\n"
                                              f"file_mapped {gib}\nfile_dirty {gib // 2}\nfile_writeback {gib // 2}\n")
            cg = _linux_cgroup_mem(root)
            self.assertEqual((cg["avail"], cg["free"]), (26.0, 5.0))  # 5 + (24 - 1 - 1 - 0.5 - 0.5)
            mem = linux_memory({"MemTotal": 60.0, "MemAvailable": 58.0, "MemFree": 22.0}, cg)
            self.assertEqual((mem["headroom"], mem["free"]), (26.0, 5.0))
            (root / "memory.stat").write_text(f"file {gib}\nfile_dirty {2 * gib}\n")
            self.assertEqual(_linux_cgroup_mem(root)["avail"], 5.0)

        m = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False,
                        mem_free_gib=0.4, mem_cache_gib=9.0, mem_slab_gib=32.0, mem_headroom_gib=16.0)
        self.assertEqual(m.mem_summary(), "48.0/78.0G avail free 0.4 cache 9.0 slab 32.0")
        rec = recommend_concurrency("medium", m, mem_per_job_gib=2.0)  # 16G headroom - 10G floor
        self.assertEqual((rec["status"], rec["max_jobs"]), ("ok", 3))
        self.assertEqual(recommend_concurrency("low", replace(m, mem_headroom_gib=15.0))["status"], "backoff")
        bare = HostMetrics(16, 16.0, 0.0, 100.0, 0, 64.0, 40.0, 24.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        self.assertEqual((bare.mem_headroom_gib, bare.mem_summary()), (40.0, "40.0/64.0G avail"))

    def test_darwin_memory_counts_active_file_backed_and_admits_second_shard(self) -> None:
        # Fixed 16 KiB page counts on a 96 GiB Mac with large active file-backed cache and small inactive.
        page_sz = 16384
        ppg = (1024 ** 3) // page_sz  # 65536 pages per GiB
        total_bytes = 96 * (1024 ** 3)
        free_nospec = int(0.5 * ppg)
        speculative = int(0.5 * ppg)
        free_count = free_nospec + speculative  # Mach free_count includes speculative
        active_file = 20 * ppg
        inactive_file = 2 * ppg
        external = active_file + inactive_file + speculative  # external_page_count includes speculative
        inactive_anon = 12 * ppg
        inactive_count = inactive_file + inactive_anon  # 14 GiB total inactive

        # Old psutil formula (free_nospec + inactive) = 14.5 GiB -> room 2.5 GiB at 12 GiB reserve:
        # admits only the first 4 GiB shard (w_count == 0 exception) and blocks the second on 'mem'.
        old_avail_gib = (free_nospec + inactive_count) * page_sz / (1024 ** 3)
        self.assertAlmostEqual(old_avail_gib, 14.5, places=6)

        # New formula: free_nospec (0.5) + external (22.5) + inactive_anon (12.0) = 35.0 GiB.
        # Speculative (0.5 GiB) is counted once (inside external), never twice.
        mem = darwin_memory(
            total_bytes=total_bytes,
            page_size=page_sz,
            free_count=free_count,
            speculative_count=speculative,
            inactive_count=inactive_count,
            external_page_count=external,
            inactive_internal_count=inactive_anon,
        )
        self.assertAlmostEqual(mem["total"], 96.0, places=6)
        self.assertAlmostEqual(mem["free"], 0.5, places=6)
        self.assertAlmostEqual(mem["cache"], 22.5, places=6)
        self.assertAlmostEqual(mem["avail"], 35.0, places=6)
        self.assertAlmostEqual(mem["headroom"], 35.0, places=6)
        self.assertAlmostEqual(mem["used"], 61.0, places=6)
        self.assertIsNone(mem["slab"])

        # Pre-REV6 fallback (no inactive_internal_count): zero-double-count lower bound
        # max(free_nospec + external, free_count + inactive_count) = 23.0 GiB.
        mem_fallback = darwin_memory(
            total_bytes=total_bytes,
            page_size=page_sz,
            free_count=free_count,
            speculative_count=speculative,
            inactive_count=inactive_count,
            external_page_count=external,
            inactive_internal_count=None,
        )
        self.assertAlmostEqual(mem_fallback["avail"], 23.0, places=6)
        self.assertAlmostEqual(mem_fallback["headroom"], 23.0, places=6)

        # Scheduler admission with reserve=12 GiB and two 4 GiB shards:
        # old formula starves the second shard on 'mem'; new formula (and fallback) admits both.
        qcfg = QueueConfig(name="default", target_cpu=1.0, mem_reserve_gib=12.0)
        m, _ = validate_manifest(
            {
                "version": 1,
                "workspace": str(self.home),
                "shards": [
                    {"id": "s0", "kind": "task", "cmd": ["true"], "cores": 1, "mem_gib": 4.0, "after": []},
                    {"id": "s1", "kind": "task", "cmd": ["true"], "cores": 1, "mem_gib": 4.0, "after": []},
                ],
            },
            queue_cfg=qcfg,
        )
        m["source"] = {"commit": "a" * 40}
        self.store.submit_job(job_id="j-darwin-mem", queue_name="default", who="Alice", team="t", prio="medium", label="mem", manifest=m)
        jobs = self.store.list_jobs(queue_name="default", active_only=True)

        def _plan_starts(headroom_gib: float):
            wv = worker_view(qcfg, "mac", cores_effective=8.0, outside_busy_cores=0.0, mem_headroom_gib=headroom_gib, running=[])
            return plan(jobs=jobs, running=[], accounts=Accounts(), history=History([]), cfg=qcfg, now=now_ts(), workers=[wv])

        pr_old = _plan_starts(old_avail_gib)
        self.assertEqual([s.shard_id for s in pr_old.starts], ["s0"])
        self.assertEqual(pr_old.blocked_reasons.get(("j-darwin-mem", "s1")), "mem")

        pr_new = _plan_starts(float(mem["headroom"]))
        self.assertEqual([s.shard_id for s in pr_new.starts], ["s0", "s1"])

        pr_fb = _plan_starts(float(mem_fallback["headroom"]))
        self.assertEqual([s.shard_id for s in pr_fb.starts], ["s0", "s1"])

    def test_darwin_vm_stat_ignores_psutil_and_uses_one_stdlib_measure(self) -> None:
        page_sz = 16384
        ppg = (1024 ** 3) // page_sz
        sample = {
            "total_bytes": 64 * (1024 ** 3),
            "page_size": page_sz,
            "free_count": 2 * ppg,
            "speculative_count": 1 * ppg,
            "inactive_count": 10 * ppg,
            "external_page_count": 18 * ppg,
            "inactive_internal_count": 6 * ppg,
            "compressor_page_count": 3 * ppg,
        }
        fake_psutil = SimpleNamespace(
            virtual_memory=mock.Mock(return_value=SimpleNamespace(total=64 * (1024 ** 3), available=5 * (1024 ** 3)))
        )
        with mock.patch.object(metrics_mod, "_darwin_host_vm_info64", return_value=sample):
            with mock.patch.object(metrics_mod, "psutil", None):
                without_psutil = metrics_mod._darwin_vm_stat()
            with mock.patch.object(metrics_mod, "psutil", fake_psutil):
                with_psutil = metrics_mod._darwin_vm_stat()
        self.assertEqual(without_psutil, with_psutil)
        self.assertEqual(without_psutil["compressor"], 3.0)
        fake_psutil.virtual_memory.assert_not_called()
        # 1 (free_nospec) + 18 (external) + 6 (inactive_anon) = 25 GiB
        self.assertAlmostEqual(without_psutil["avail"], 25.0, places=6)

        # Also verify the vm_stat fallback path when _darwin_host_vm_info64() is unavailable.
        vm_stat_text = (
            "Mach Virtual Memory Statistics: (page size of 16384 bytes)\n"
            "Pages free:                                    32768.\n"
            "Pages active:                                1500000.\n"
            "Pages inactive:                               917504.\n"
            "Pages speculative:                             32768.\n"
            "File-backed pages:                           1474560.\n"
        )
        with mock.patch.object(metrics_mod, "_darwin_host_vm_info64", return_value=None), \
                mock.patch.object(metrics_mod, "psutil", fake_psutil), \
                mock.patch.object(
                    metrics_mod.subprocess,
                    "check_output",
                    side_effect=[str(96 * (1024 ** 3)) + "\n", vm_stat_text],
                ):
            fb = metrics_mod._darwin_vm_stat()
        fake_psutil.virtual_memory.assert_not_called()
        # free_nospec=0.5G, spec=0.5G, inactive=14.0G, file-backed=22.5G -> 0.5 + 22.5 = 23.0G
        self.assertAlmostEqual(fb["avail"], 23.0, places=6)
        self.assertAlmostEqual(fb["free"], 0.5, places=6)
        self.assertAlmostEqual(fb["cache"], 22.5, places=6)

    def test_darwin_host_vm_info64_platform_contract(self) -> None:
        info = metrics_mod._darwin_host_vm_info64()
        if sys.platform != "darwin":
            self.assertIsNone(info)
            return
        self.assertIsNotNone(info)
        assert info is not None
        self.assertGreater(info["total_bytes"], 0)
        self.assertGreater(info["page_size"], 0)
        mem = darwin_memory(**info)
        self.assertGreater(mem["avail"], 0.0)
        self.assertLessEqual(mem["avail"], mem["total"])
        self.assertEqual(mem["headroom"], mem["avail"])
        self.assertIsNone(mem["slab"])

    def test_stop_hook_across_claude_codex_agy(self) -> None:
        # Register 3 sessions (claude, codex, agy) + 1 subagent
        self.store.join_session(session_id="cl-1", agent="Fable", topics=["team-t"], cli="claude")
        self.store.declare_free(agent="Fable", free=0, session_id="cl-1")
        self.store.join_session(session_id="cx-1", agent="Astra", topics=["team-t"], cli="codex", thread_id="th-1")
        self.store.join_session(session_id="ag-1", agent="Carbon", topics=["team-t"], cli="agy")
        self.store.join_session(
            session_id="sub-1", agent="Fable.worker", topics=["team-t"], cli="claude"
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

        # Past MAX_BLOCKS=3 a structured alert is written; a missing listener still blocks
        evaluate_stop_hook("agy", {"conversationId": "ag-1"}, self.cfg)  # block 2
        evaluate_stop_hook("agy", {"conversationId": "ag-1"}, self.cfg)  # block 3
        r_giveup = evaluate_stop_hook("agy", {"conversationId": "ag-1"}, self.cfg)  # block 4 + alert
        self.assertEqual(r_giveup["decision"], "continue")
        alerts = self.store.list_alerts(open_only=True)
        self.assertTrue(any(a["kind"] == "stop_hook_giveup" and a["agent"] == "carbon" for a in alerts))

        # Kill switch disables hook
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "off"}):
            self.assertIsNone(evaluate_stop_hook("codex", {"session_id": "cx-1"}, self.cfg))

    def test_grok_models_at_join_and_turn_end(self) -> None:
        def set_model(conversation, model):
            path = self.home / "agent-host" / "sessions" / conversation / "session.sqlite"
            path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE IF NOT EXISTS ItemTable (key TEXT PRIMARY KEY, value TEXT)")
                db.execute("INSERT OR REPLACE INTO ItemTable VALUES (?, ?)",
                           ("agentHost:turnModel", json.dumps({"modelId": model})))
                db.commit()

        for sid, agent, stored_sid, model in [
            ("root", "Probe", "root", "grok-4.7"),
            ("child", "Probe.Child", "child/child", "claude-sonnet-5-5-high"),
        ]:
            with self.subTest(agent=agent), mock.patch.dict(os.environ, {
                "GROK_HOME": str(self.home), "GROK_SESSION_ID": sid,
            }, clear=True), mock.patch("sys.stdout", new_callable=io.StringIO):
                set_model(sid, model)
                self.assertEqual(run_msg_cli(["--home", str(self.home), "join", "--as", agent,
                                              "-t", "team-t", "--status", "testing"]), 0)
                self.assertEqual(self.store.get_session(stored_sid)["model"], model)
                set_model(sid, "grok-4.7-medium")
                evaluate_stop_hook("grok", {"sessionId": sid, "reason": "end_turn"}, self.cfg)
                self.assertEqual(self.store.get_session(stored_sid)["model"], "grok-4.7-medium")

    def test_grok_session_and_stop_hook(self) -> None:
        with mock.patch.dict(os.environ, {"GROK_SESSION_ID": "gr-1", "CODEX_THREAD_ID": "outer"}, clear=True):
            self.assertEqual(detect_cli_session(), CliSessionContext("grok", "gr-1", None))
            with mock.patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(run_msg_cli(["--home", str(self.home), "join", "--as", "Grok", "-t", "team-t"]), 0)
            self.assertEqual(self.store.get_session(session_id="gr-1")["cli"], "grok")
            payload = {"sessionId": "gr-1", "reason": "end_turn", "stopHookActive": False}
            response = evaluate_stop_hook("grok", payload, self.cfg)
            self.assertEqual(response["decision"], "block")
            self.assertIn("block_until_ms", response["reason"])
            self.assertIsNone(evaluate_stop_hook("grok", {**payload, "reason": "shutdown"}, self.cfg))
            self.assertEqual(self.store.get_stop_hook_state("gr-1")["blocks"], 1)
            self.store.register_listener(listener_id="gr-listen", agent="Grok", topics=["team-t"], session_id="gr-1")
            self.assertIsNone(evaluate_stop_hook("grok", {**payload, "stopHookActive": True}, self.cfg))
            self.store.send_message(topic="team-t", sender="Peer", to=["Grok"], kind="request", body="private body")
            response = evaluate_stop_hook("grok", payload, self.cfg)
            self.assertIn("run `msg check`", response["reason"])
            self.assertNotIn("private body", response["reason"])

        # Grok imports Claude settings. A second handler must not consume the same Stop.
        hook_payload = json.dumps({"session_id": "gr-1", "reason": "end_turn"})
        with mock.patch.dict(os.environ, {"GROK_HOOK_EVENT": "stop"}, clear=True):
            with mock.patch("sys.stdin", io.StringIO(hook_payload)), mock.patch("sys.stdout", new_callable=io.StringIO) as out:
                self.assertEqual(run_meta_cli(["--home", str(self.home), "hook", "stop", "claude"]), 0)
                self.assertEqual(out.getvalue(), "")
        self.assertEqual(self.store.get_stop_hook_state("gr-1")["blocks"], 1)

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

        self.cfg.monitor["disk_alert_gib"] = 0
        mon = TeamMonitor(self.store, self.cfg, manager="Lead", topic="team-t", mem_alert_gib=0.0, listener_grace_s=60.0)
        fired = mon.check_once()
        kinds = {a["kind"] for a in fired}
        self.assertIn("ack_overdue", kinds)
        self.assertIn("listener_dead", kinds)

        # Second check deduplicates (does not spam manager!)
        fired2 = mon.check_once()
        self.assertTrue(all(a.get("deduplicated") for a in fired2))

        # Once Dev1 registers a live listener and acks the task, both alerts auto-resolve!
        self.store.register_listener(
            listener_id="l-dev1", agent="Dev1", topics=["team-t"], session_id="s-dev", pid=os.getpid()
        )
        self.store.update_task(task_id=t["id"], state="acked")
        mon.check_once()
        self.assertEqual(self.store.list_alerts(open_only=True), [])

        # Top dashboard renders cleanly
        frame = render_frame(self.store, self.cfg, HostSampler(), topics=["team-t"])
        self.assertIn("DasTeam top", frame)
        self.assertIn("TEAM", frame)

        # Installer wires Claude, Codex, and agy cleanly in temp home
        fake_home = Path(self.tmp.name) / "fake_user_home"
        fake_home.mkdir()
        # agy runs hooks only from ~/.gemini/config/hooks.json: an old entry elsewhere moves there.
        legacy = fake_home / ".gemini" / "antigravity-cli" / "hooks.json"
        legacy.parent.mkdir(parents=True)
        legacy.write_text(json.dumps({"mailbox-stop": {"Stop": [{"command": "/old/dasteam hook stop agy"}]},
                                      "mine": {"Stop": [{"command": "keep"}]}}), encoding="utf-8")
        actions = install_cli_integrations(["all"], home_dir=fake_home)
        self.assertEqual(json.loads(legacy.read_text(encoding="utf-8")), {"mine": {"Stop": [{"command": "keep"}]}})
        agy_hooks = json.loads((fake_home / ".gemini" / "config" / "hooks.json").read_text(encoding="utf-8"))
        self.assertTrue(agy_hooks["mailbox-stop"]["Stop"][0]["command"].endswith("hook stop agy"))
        self.assertGreaterEqual(len(actions), 9)
        self.assertTrue((fake_home / ".claude" / "skills" / "team" / "SKILL.md").is_file())
        self.assertTrue((fake_home / ".codex" / "skills" / "queue" / "SKILL.md").is_file())
        self.assertTrue((fake_home / ".gemini" / "config" / "skills" / "team" / "SKILL.md").is_file())
        codex_hooks = json.loads((fake_home / ".codex" / "hooks.json").read_text(encoding="utf-8"))
        self.assertIn("hooks", codex_hooks)
        self.assertIn("Stop", codex_hooks["hooks"])

    def test_top_lists_stretch_with_terminal_height(self) -> None:
        # Proportional to the weights when every list is long enough.
        many = {k: 1000 for k in SECTION_WEIGHTS}
        self.assertEqual(_allocate_rows(many, SECTION_WEIGHTS, 24), {"jobs": 6, "team": 12, "alerts": 3, "messages": 3})
        self.assertEqual(_allocate_rows(many, SECTION_WEIGHTS, 48), {"jobs": 12, "team": 24, "alerts": 6, "messages": 6})
        # A short list keeps only what it needs; the rest goes to the others.
        rows = _allocate_rows({"jobs": 2, "team": 5, "alerts": 0, "messages": 1000}, SECTION_WEIGHTS, 50)
        self.assertEqual(rows, {"jobs": 2, "team": 5, "alerts": 0, "messages": 43})
        # A tiny screen still gives each non-empty list a row first.
        self.assertEqual(_allocate_rows(many, SECTION_WEIGHTS, 3), {"jobs": 1, "team": 1, "alerts": 1, "messages": 0})

        for i in range(60):
            self.store.join_session(session_id=f"s{i}", agent=f"Dev{i}", topics=["team-t"])
            self.store.send_message(sender=f"Dev{i}", topic="team-t", to=["Dev0"], kind="info", body=f"m{i}")
        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        frames = {}
        for height in (36, 72):
            with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((110, height))):
                frames[height] = render_frame(self.store, self.cfg, SimpleNamespace(sample=lambda interval_s=0.0: m),
                                              topics=["team-t"]).splitlines()
            self.assertEqual(len(frames[height]), height - 1)
        def section_rows(frame: list[str], title: str) -> int:
            start = next(i for i, ln in enumerate(frame) if ln.startswith(title)) + 1
            return next((i for i in range(start, len(frame)) if frame[i] == ""), len(frame)) - start

        for title in ("TEAM", "RECENT MESSAGES"):
            self.assertGreater(section_rows(frames[72], title), section_rows(frames[36], title), title)
        self.assertTrue(any(ln.startswith("TEAM (") and "/60 shown" in ln for ln in frames[36]))

    def test_top_team_columns_are_compact(self) -> None:
        cases = {0: "0s", 59: "59s", 60: "1m", 5999: "99m", 6000: "1h", 359999: "99h", 360000: "4d", 10**9: "999d"}
        self.assertEqual({s: fmt_age_short(s) for s in cases}, cases)
        self.store.join_session(session_id="s1", agent="Ann", topics=["team-t"])
        self.store.register_listener(listener_id="l1", agent="Ann", topics=["team-t"], session_id="s1", pid=os.getpid())
        self.store.join_session(session_id="s2", agent="Bob", topics=["team-t"])
        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        frame = render_frame(self.store, self.cfg, SimpleNamespace(sample=lambda interval_s=0.0: m), topics=["team-t"])
        self.assertRegex(frame, r"\n  - Ann +0s li \[")
        self.assertRegex(frame, r"\n  - Bob +0s al \[")

    def test_top_marks_each_members_role(self) -> None:
        for sid, name, role in (("s1", "Priam", "architect"), ("s2", "Hermes", "manager"), ("s3", "Hector", "developer"),
                                ("s4", "Rev", "reviewer"), ("s5", "Op", "operator"), ("s6", "Max", "member")):
            self.store.join_session(session_id=sid, agent=name, topics=["team-t"], role=role)
        self.store.join_session(session_id="s7", agent="Hector.scout", topics=[], role="operator")
        with self.assertRaisesRegex(UsageError, "cannot be a manager"):
            self.store.join_session(session_id="s8", agent="Hector.boss", topics=[], role="manager")
        with self.assertRaisesRegex(UsageError, "invalid role"):
            self.store.join_session(session_id="s9", agent="X", topics=["team-t"], role="boss")
        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        sampler = SimpleNamespace(sample=lambda interval_s=0.0: m)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((100, 40))):
            glyph = render_frame(self.store, self.cfg, sampler, topics=["team-t"], style=Style(glyphs=True))
            plain = render_frame(self.store, self.cfg, sampler, topics=["team-t"])
        for mark, name in (("★", "Priam"), ("◆", "Hermes"), ("·", "Hector"), ("◇", "Rev"), ("▫", "Op"), (" ", "Max")):
            self.assertRegex(glyph, rf"\n  {mark} {name} ")
        self.assertRegex(glyph, r"\n    ▫ Hector\.scout ")
        for letter, name in (("A", "Priam"), ("M", "Hermes"), ("D", "Hector"), ("-", "Max")):
            self.assertRegex(plain, rf"\n  {letter} {name} ")

    def test_what_ready_shards_wait_for_is_a_glyph(self) -> None:
        from dasteam.queue import blocked
        from dasteam.queue.cli import _format_job_oneline
        self.assertEqual(blocked.describe("pool:gpu"), ("⊘", "pool gpu"))
        self.assertEqual(blocked.describe("brand-new"), ("·", "brand-new"))
        self.assertEqual(blocked.glyphs(["cpu", "cpu_throttled", "mem"]), "◔▤")
        self.store.join_session(session_id="s1", agent="Ann", topics=["team-t"])
        manifest = single_shard_manifest(cmd=["true"], cwd=Path(self.tmp.name))
        self.store.submit_job(job_id="j1", queue_name="default", who="Ann", team="team-t", prio="medium",
                              label="the gate", manifest=manifest)
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("UPDATE shards SET state = 'ready', blocked_why = 'mem' WHERE job_id = 'j1'")
        conn.commit()
        conn.close()
        [job] = self.store.list_jobs(active_only=True)
        self.assertTrue(_format_job_oneline(job).endswith("the gate ▤ wait=mem"))
        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        sampler = SimpleNamespace(sample=lambda interval_s=0.0: m)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((100, 40))):
            glyph = render_frame(self.store, self.cfg, sampler, topics=["team-t"], style=Style(glyphs=True))
            plain = render_frame(self.store, self.cfg, sampler, topics=["team-t"])
        self.assertIn("▤ the gate", glyph)
        self.assertIn("[wait=mem] the gate", plain)

    def test_top_glyphs_and_colour(self) -> None:
        self.store.join_session(session_id="s1", agent="Ann", topics=["team-t"], cli="claude")
        self.store.register_listener(listener_id="l1", agent="Ann", topics=["team-t"], session_id="s1", pid=os.getpid())
        self.store.join_session(session_id="s2", agent="Bob", topics=["team-t"], cli="codex")
        self.store.create_alert(kind="listener_dead", detail="x" * 300, topic="team-t", dedup_key="k")
        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "critical", "b1", False)
        sampler = SimpleNamespace(sample=lambda interval_s=0.0: m)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((80, 30))):
            glyph = render_frame(self.store, self.cfg, sampler, topics=["team-t"], style=Style(glyphs=True))
            color = render_frame(self.store, self.cfg, sampler, topics=["team-t"], style=Style(glyphs=True, color=True))
        self.assertRegex(glyph, r"\n    Ann +0s ● claude ▴\n")
        self.assertRegex(glyph, r"\n    Bob +0s ○ codex  ▴\n")
        self.assertIn("─" * 80, glyph)
        self.assertNotIn("\033[", glyph)
        # Colour adds escape codes only: stripped, the frame is the glyph frame, and no
        # line is wider than the terminal (the long alert is cut by visible columns).
        self.assertIn("\033[32m●\033[0m", color)
        self.assertIn("\033[31m[critical]\033[0m", color)
        plain = re.sub(r"\033\[[0-9;]*m", "", color)
        self.assertEqual(plain, glyph)
        self.assertTrue(all(_visible_len(ln) <= 80 for ln in color.splitlines()))
        self.assertEqual(_cut("\033[1mabcdefgh\033[0m", 5), "\033[1mabcd~\033[0m")
        # Detection: plain without a UTF-8 terminal, no colour under NO_COLOR or when piped.
        tty = SimpleNamespace(encoding="UTF-8", isatty=lambda: True)
        with mock.patch.dict(os.environ, {"TERM": "xterm-256color", "LANG": "en_US.UTF-8"}, clear=False):
            for k in ("NO_COLOR", "DASTEAM_PLAIN_BRAND", "NO_UNICODE", "LC_ALL", "LC_CTYPE"):
                os.environ.pop(k, None)
            self.assertEqual(Style.detect(tty), Style(glyphs=True, color=True, links=True, wordmark=True))
            self.assertEqual(Style.detect(tty, plain=True), Style())
            self.assertEqual(Style.detect(SimpleNamespace(encoding="ascii", isatty=lambda: False)), Style())
            with mock.patch.dict(os.environ, {"NO_COLOR": "1"}):
                self.assertEqual(Style.detect(tty), Style(glyphs=True, wordmark=True))

    def test_recent_messages_are_by_time_and_top_shows_the_newest(self) -> None:
        self.store.create_topic("other")
        for i in range(10):
            # Alternate topics so topic/seq order differs from time order.
            self.store.send_message(sender="Ann", topic=("team-t", "other")[i % 2], to=["Bob"], kind="info", body=f"m{i}")
        msgs = self.store.recent_messages(topics=["team-t", "other"], limit=6)
        self.assertEqual([m["body"] for m in msgs], [f"m{i}" for i in range(4, 10)])
        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((110, 14))):
            frame = render_frame(self.store, self.cfg, SimpleNamespace(sample=lambda interval_s=0.0: m),
                                 topics=["team-t", "other"]).splitlines()
        shown = [re.search(r"m\d$", ln).group() for ln in frame[frame.index(next(ln for ln in frame if ln.startswith("RECENT"))) + 1:]]
        self.assertGreater(len(shown), 1)
        self.assertEqual(shown, [f"m{i}" for i in range(9, 9 - len(shown), -1)])

    def test_top_shows_watched_prs_in_the_queue_space(self) -> None:
        rows = [{"repo": "o/verex", "number": n} for n in (186, 100, 158, 100)] + [
            {"repo": "o/dasteam", "number": 15}, {"repo": "p/dasteam", "number": 3}]
        self.assertEqual(_pr_watch_lines(rows, 80), [
            "  o/dasteam: #15", "  verex: #100 #158 #186", "  p/dasteam: #3"])
        self.assertEqual(_pr_watch_lines(rows[:3], 18), ["  verex: #100 #158", "         #186"])

        # State: colour (red failed, dim draft, green ready), stacked arrow, link; plain suffixes.
        def snap(draft: bool, verdict: str | None, stacked: bool) -> dict:
            return {"pr": {"draft": draft, "head": "h", "stacked": stacked}, "ci": {"sha": "h", "verdict": verdict}}
        states = [{"repo": "o/r", "number": 1, "snapshot": snap(False, "failed", False)},
                  {"repo": "o/r", "number": 2, "snapshot": snap(True, None, True)},
                  {"repo": "o/r", "number": 3, "snapshot": snap(False, "passed", False)},
                  {"repo": "o/r", "number": 4, "snapshot": None}]
        rich = _pr_watch_lines(states, 80, Style(glyphs=True, color=True, links=True))[0]
        link = "\033]8;;https://github.com/o/r/pull/{n}\033\\#{n}\033]8;;\033\\"
        self.assertIn(" \033[1m" + link.format(n=1) + "\033[0m\033[31m✗\033[0m ", rich)  # ready, required failed
        self.assertIn("\033[90m" + link.format(n=2) + "\033[0mᵈ↓ ", rich)  # draft, pending, stacked
        self.assertIn(" \033[1m" + link.format(n=3) + "\033[0m\033[32m✓\033[0m ", rich)  # ready, passed
        self.assertTrue(rich.endswith(" " + link.format(n=4)), rich)  # not polled yet
        self.assertEqual(re.sub(r"\033\[[0-9;]*m|\033\]8;[^\033]*\033\\", "", rich), "  r: #1✗ #2ᵈ↓ #3✓ #4")
        self.assertEqual(_pr_watch_lines(states, 80, Style(glyphs=True)), ["  r: #1✗ #2ᵈ↓ #3✓ #4"])
        self.assertEqual(_pr_watch_lines(states, 80), ["  r: #1! #2dv #3+ #4"])
        # Pending: a required check without a passing result, or (none required) a running check.
        def checks_snap(runs: list, required: list) -> dict:
            return {**snap(False, None, False), "checks": {"sha": "h", "runs": runs},
                    "protection": {"names": required}, "rules": {"names": []}}
        running = {"id": 1, "name": "build", "status": "in_progress", "conclusion": None}
        done = {"id": 1, "name": "build", "status": "completed", "conclusion": "success"}
        for runs, required, mark in (([running], [], "~"), ([done], [], ""), ([done], ["build", "e2e"], "~"),
                                     ([running], ["lint"], "~"), ([], [], "")):
            row = [{"repo": "o/r", "number": 6, "snapshot": checks_snap(runs, required)}]
            self.assertEqual(_pr_watch_lines(row, 80), [f"  r: #6{mark}"], (runs, required))
        yellow = _pr_watch_lines([{"repo": "o/r", "number": 6, "snapshot": checks_snap([running], [])}], 80,
                                 Style(glyphs=True, color=True))[0]
        self.assertTrue(yellow.endswith("\033[1m#6\033[0m\033[33m…\033[0m"), yellow)
        draft_green = [{"repo": "o/r", "number": 5, "snapshot": snap(True, "passed", False)}]
        self.assertEqual(_pr_watch_lines(draft_green, 80, Style(glyphs=True, color=True))[0],
                         "  r: \033[90m#5\033[0mᵈ\033[32m✓\033[0m")
        # Stacks: a PR follows the PR whose head branch it merges into; `↓` when it is not shown right after it.
        def stk(head: str, base: str) -> dict:
            return {"pr": {"draft": False, "head": "h", "head_ref": head, "base": base, "stacked": base != "main"}}
        stack = [{"repo": "o/r", "number": n, "snapshot": stk(h, b)} for n, h, b in (
            (31, "a", "main"), (32, "b", "a"), (34, "c", "b"), (30, "d", "main"), (35, "e", "d"),
            (36, "f", "a"), (40, "g", "gone"))]
        self.assertEqual(_pr_watch_lines(stack, 80), ["  r: #30 <- #35 #31 <- #32 <- #34 #36v #40v"])
        self.assertEqual(_pr_watch_lines(stack[:3], 80, Style(glyphs=True)), ["  r: #31 ← #32 ← #34"])
        self.assertEqual(_pr_watch_lines(stack[:3], 18), ["  r: #31 <- #32 <-", "     #34"])
        # Wrapping counts visible columns only.
        self.assertEqual(len(_pr_watch_lines(states, 22, Style(glyphs=True, color=True, links=True))), 1)
        self.assertEqual(_cut(link.format(n=12345), 5), link.format(n=12345)[:-len("\033]8;;\033\\")].replace("#12345", "#123~") + "\033]8;;\033\\")

        self.store.create_topic("other")
        self.store.join_session(session_id="s1", agent="Ann", topics=["team-t"])
        for n in (7, 9):
            self.store.add_pr_watch(repo="o/r", number=n, agent="Ann", topic="team-t")
        self.store.add_pr_watch(repo="o/x", number=1, agent="Ann", topic="other")
        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        sampler = SimpleNamespace(sample=lambda interval_s=0.0: m)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((80, 36))):
            frame = render_frame(self.store, self.cfg, sampler, topics=["team-t"]).splitlines()
            everyone = render_frame(self.store, self.cfg, sampler).splitlines()
        i = frame.index("PR WATCHES (2):")
        self.assertEqual(frame[i + 1], "  r: #7 #9")
        self.assertLess(i, next(k for k, ln in enumerate(frame) if ln.startswith("TEAM")))
        self.assertIn("PR WATCHES (3):", everyone)
        self.assertLessEqual(len(frame), 35)

    @mock.patch.object(DiskSpace, "sample", return_value=DiskSpace(512 * 1024 ** 3, 2 * 1024 ** 4))
    def test_top_header_fits_width_without_dropping_fields(self, _sample) -> None:
        # Wide values: every header field must survive, each line within the terminal width.
        m = HostMetrics(128, 128.0, 100.0, 0.0, 1024, 1024.0, 512.5, 511.5, 64.0, 32.0, 123.4, "critical", "b1", True,
                        mem_free_gib=100.4, mem_cache_gib=200.0, mem_slab_gib=320.0, mem_headroom_gib=192.5)
        fields = ["DasTeam top [container]", "CPU 100% busy (128c, runq=1024)", "MEM 512+320/1024G",
                  "DISK 512g/2t free", "SWAP 123.4 MiB/s [critical]"]
        for width, n_header in ((140, 1), (110, 2), (100, 2), (60, 3), (40, 4)):
            with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((width, 40))):
                frame = render_frame(self.store, self.cfg, SimpleNamespace(sample=lambda interval_s=0.0: m),
                                     topics=["team-t"])
            lines = frame.splitlines()
            header = lines[: lines.index("-" * min(width, 120))]
            self.assertEqual(len(header), n_header, (width, header))
            for f in fields:
                self.assertIn(f, frame, width)
            self.assertTrue(all(len(ln) <= width for ln in lines), width)
        # Normal pressure shows no tag; without a slab counter memory is used/total.
        quiet = replace(m, pressure_level="normal", mem_slab_gib=None, mem_headroom_gib=512.5)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((140, 40))):
            header = render_frame(self.store, self.cfg, SimpleNamespace(sample=lambda interval_s=0.0: quiet),
                                  topics=["team-t"]).splitlines()[0]
        self.assertTrue(header.endswith("| MEM 512/1024G | DISK 512g/2t free | SWAP 123.4 MiB/s"), header)
        # This VM's shape under pressure fits 140 columns on one line.
        vm = HostMetrics(30, 30.0, 87.0, 13.0, 18, 78.5, 48.0, 30.5, 8.0, 1.0, 16.5, "critical", "b1", True,
                         mem_free_gib=0.4, mem_cache_gib=9.0, mem_slab_gib=32.0, mem_headroom_gib=16.0)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((140, 40))):
            header = render_frame(self.store, self.cfg, SimpleNamespace(sample=lambda interval_s=0.0: vm),
                                  topics=["team-t"]).splitlines()[0]
        self.assertEqual(
            header, "DasTeam top [container] | CPU 87% busy (30c, runq=18) | MEM 30+32/78G | DISK 512g/2t free | SWAP 16.5 MiB/s [critical]"
        )

    def test_top_memory_figures_add_up_to_total_minus_headroom(self) -> None:
        def tag(mi: dict[str, float], cg: dict[str, float] | None) -> str:
            mem = linux_memory(mi, cg)
            m = HostMetrics(16, 16.0, 0.0, 100.0, 0, mem["total"], mem["avail"], mem["used"], 0.0, 0.0, 0.0,
                            "normal", "b1", cg is not None, mem_free_gib=mem["free"], mem_slab_gib=mem["slab"],
                            mem_headroom_gib=mem["headroom"])
            return _mem_tag(m)

        mi = {"MemTotal": 78.0, "MemFree": 40.0, "MemAvailable": 46.0, "SReclaimable": 13.0}
        self.assertEqual(tag(mi, None), "MEM 32+13/78G")  # used = total - available
        # A binding cgroup limit: 14 GiB charged, 3 of it reclaimable slab, counted once.
        self.assertEqual(tag(mi, {"limit": 20.0, "avail": 6.0, "slab": 3.0}), "MEM 11+3/20G")
        # The host binds inside a larger cgroup: still used + slab = total - headroom (60 - 33).
        self.assertEqual(tag(mi, {"limit": 60.0, "avail": 50.0, "slab": 3.0}), "MEM 24+3/60G")
        self.assertEqual(tag({"MemTotal": 8.0, "MemAvailable": 5.0}, None), "MEM 3/8G")

    def test_shared_prefix_install_across_containers(self) -> None:
        import subprocess

        shared_prefix = Path(self.tmp.name) / "shared-tools" / "dasteam"
        # 1. Stage shared prefix once (standalone copy, no repo needed at runtime)
        actions = install_cli_integrations([], prefix=shared_prefix)
        self.assertTrue((shared_prefix / "bin" / "dasteam").is_file())
        self.assertTrue((shared_prefix / "bin" / "msg").is_file())
        self.assertTrue((shared_prefix / "bin" / "queue").is_file())
        self.assertTrue((shared_prefix / "skills" / "team" / "SKILL.md").is_file())
        self.assertTrue((shared_prefix / "skills" / "queue" / "references" / "queue-toml.md").is_file())
        self.assertGreaterEqual(len(actions), 5)

        # 2. Verify launchers execute cleanly with empty PYTHONPATH
        clean_env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        clean_env.pop("GROK_HOME", None)
        for tool in ("dasteam", "msg", "queue"):
            proc = subprocess.run(
                [str(shared_prefix / "bin" / tool), "--help"],
                env=clean_env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"{tool} failed: {proc.stderr}")

        # 3. Simulate a container wiring itself to the shared prefix (with symlinked shared settings.json)
        container_home = Path(self.tmp.name) / "container-home"
        shared_claude_cfg = Path(self.tmp.name) / "shared-claude-settings.json"
        shared_claude_cfg.write_text("{}\n", encoding="utf-8")
        (container_home / ".claude").mkdir(parents=True)
        (container_home / ".claude" / "settings.json").symlink_to(shared_claude_cfg)
        container_bin = container_home / ".local" / "bin"

        proc2 = subprocess.run(
            [
                str(shared_prefix / "bin" / "dasteam"),
                "install",
                "--bin-dir",
                str(container_bin),
                "--cli",
                "all",
            ],
            env={**clean_env, "HOME": str(container_home)},
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc2.returncode, 0, proc2.stderr)
        # Binaries & skills point to shared_prefix
        self.assertEqual((container_bin / "msg").resolve(), (shared_prefix / "bin" / "msg").resolve())
        self.assertEqual(
            (container_home / ".claude" / "skills" / "team").resolve(),
            (shared_prefix / "skills" / "team").resolve(),
        )
        self.assertEqual(
            (container_home / ".gemini" / "config" / "skills" / "queue").resolve(),
            (shared_prefix / "skills" / "queue").resolve(),
        )
        # Symlinked settings.json was preserved and updated through the symlink
        self.assertTrue((container_home / ".claude" / "settings.json").is_symlink())
        claude_cfg = json.loads(shared_claude_cfg.read_text(encoding="utf-8"))
        cmd = claude_cfg["hooks"]["Stop"][0]["hooks"][0]["command"]
        self.assertEqual(cmd, f"{shared_prefix.resolve() / 'bin' / 'dasteam'} hook stop claude")

    def test_live_shared_checkout_install(self) -> None:
        import subprocess

        repo_root = Path(__file__).resolve().parents[1]
        container_home = Path(self.tmp.name) / "live-home"
        container_bin = container_home / ".local" / "bin"
        clean_env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        clean_env["HOME"] = str(container_home)
        clean_env.pop("GROK_HOME", None)

        proc = subprocess.run(
            [str(repo_root / "bin" / "dasteam"), "install", "--bin-dir", str(container_bin), "--cli", "all"],
            env=clean_env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        # Symlinks point directly into the live shared repo checkout (edits take effect immediately!)
        self.assertEqual((container_bin / "msg").resolve(), (repo_root / "bin" / "msg").resolve())
        self.assertEqual(
            (container_home / ".claude" / "skills" / "team").resolve(),
            (repo_root / "skills" / "team").resolve(),
        )
        self.assertEqual(
            (container_home / ".codex" / "skills" / "queue").resolve(),
            (repo_root / "skills" / "queue").resolve(),
        )
        self.assertEqual(
            (container_home / ".grok" / "skills" / "team").resolve(),
            (repo_root / "skills" / "team").resolve(),
        )
        # Running linked binary directly works without PYTHONPATH
        proc2 = subprocess.run([str(container_bin / "msg"), "--help"], env=clean_env, capture_output=True, text=True)
        self.assertEqual(proc2.returncode, 0, proc2.stderr)

    def test_grok_install_with_custom_home_and_shared_hook(self) -> None:
        grok_home = Path(self.tmp.name) / "grok-config"
        hooks = grok_home / "hooks"
        hooks.mkdir(parents=True)
        config_path = Path(self.tmp.name) / "shared.json"
        existing = {"hooks": {"Stop": [{"hooks": [{"command": "other-hook", "type": "command"}]}]}}
        config_path.write_text(json.dumps(existing), encoding="utf-8")
        (hooks / "dasteam.json").symlink_to(config_path)
        with mock.patch.dict(os.environ, {"GROK_HOME": str(grok_home)}, clear=True):
            self.assertIn("Stop hook added", install_cli_integrations(["grok"], dry_run=True)[-1])
            self.assertEqual(json.loads(config_path.read_text(encoding="utf-8")), existing)
            self.assertFalse((grok_home / "skills").exists())
            install_cli_integrations(["grok"])
            self.assertIn("Stop hook unchanged", install_cli_integrations(["grok"])[-1])
        self.assertTrue((hooks / "dasteam.json").is_symlink())
        stop_hooks = json.loads(config_path.read_text(encoding="utf-8"))["hooks"]["Stop"]
        self.assertEqual(stop_hooks[:1], existing["hooks"]["Stop"])
        self.assertEqual(len(stop_hooks), 2)
        self.assertTrue(stop_hooks[1]["hooks"][0]["command"].endswith(" hook stop grok"))
        for name in ("team", "queue"):
            self.assertTrue((grok_home / "skills" / name / "SKILL.md").is_file())

    def test_darwin_swap_uses_the_used_bytes_of_a_complete_reading(self) -> None:
        def sysctl(name, usage, size, *_):
            self.assertEqual(name, b"vm.swapusage")
            usage._obj.total, usage._obj.used = 8 << 30, 3 << 30
            return 0

        with mock.patch.object(metrics_mod, "_darwin_libsystem", return_value=SimpleNamespace(sysctlbyname=sysctl)):
            self.assertEqual(metrics_mod._darwin_swap(), (8, 3))

    def test_host_sampler_survives_sandbox_denied_syscalls(self) -> None:
        """HostSampler and boot_id degrade cleanly when sandbox denies Mach/ctypes, sysctl, psutil, or getloadavg."""
        for exc_cls in (PermissionError, SystemError):
            denied = mock.Mock(side_effect=exc_cls("Operation not permitted"))
            fake_psutil = SimpleNamespace(
                boot_time=denied,
                cpu_times=denied,
                cpu_percent=denied,
                virtual_memory=denied,
                swap_memory=denied,
            )
            with (
                mock.patch.object(metrics_mod, "psutil", fake_psutil),
                mock.patch.object(metrics_mod, "_darwin_libsystem", side_effect=exc_cls("libSystem denied")),
                mock.patch("subprocess.check_output", side_effect=PermissionError("sysctl denied")),
                mock.patch("os.getloadavg", side_effect=PermissionError("loadavg denied")),
            ):
                for plat in ("darwin", "linux", "freebsd"):
                    with mock.patch("sys.platform", plat):
                        if plat == "linux":
                            with mock.patch.object(Path, "read_text", side_effect=PermissionError("proc denied")), \
                                 mock.patch.object(Path, "exists", side_effect=PermissionError("stat denied")):
                                self.assertFalse(is_container())
                                self.assertEqual(boot_id(), "unknown")
                                sample = HostSampler().sample(0.0)
                        else:
                            self.assertEqual(boot_id(), "unknown")
                            sample = HostSampler().sample(0.0)
                        self.assertEqual(sample.boot_id, "unknown")
                        self.assertEqual(sample.runq, 0)
                        self.assertGreaterEqual(sample.mem_total_gib, 0.0)
                        self.assertGreaterEqual(sample.mem_avail_gib, 0.0)
                        self.assertEqual(sample.swap_total_gib, 0.0)
                        self.assertEqual(sample.swap_used_gib, None if plat == "darwin" else 0.0)

        # On macOS, denied Mach host_statistics64 falls back to vm_stat via darwin_memory() without touching psutil.
        vm_stat_out = (
            "Mach Virtual Memory Statistics: (page size of 16384 bytes)\n"
            "Pages free:                                1024.\n"
            "Pages inactive:                            2048.\n"
            "Pages speculative:                          512.\n"
            "Pages purgeable:                            512.\n"
            "File-backed pages:                         4096.\n"
        )

        def fake_check_output(cmd, **kwargs):
            if cmd == ["sysctl", "-n", "hw.memsize"]:
                return str(16 * 1024 ** 3) + "\n"
            if cmd == ["vm_stat"]:
                return vm_stat_out
            raise PermissionError("denied")

        fake_psutil = SimpleNamespace(virtual_memory=mock.Mock(side_effect=PermissionError("denied")))
        with (
            mock.patch.object(metrics_mod, "_darwin_libsystem", side_effect=PermissionError("mach denied")),
            mock.patch.object(metrics_mod, "psutil", fake_psutil),
            mock.patch("subprocess.check_output", side_effect=fake_check_output),
        ):
            mem = metrics_mod._darwin_vm_stat()
            self.assertAlmostEqual(mem["total"], 16.0, places=5)
            # darwin_memory fallback: free_nospec (1024) + external (4096) + max(0, 2048 - (4096 - 512)) = 5120 pages
            expected_avail = (1024 + 4096) * 16384 / (1024.0 ** 3)
            self.assertAlmostEqual(mem["avail"], expected_avail, places=5)
            fake_psutil.virtual_memory.assert_not_called()

    def test_queue_load_and_dasteam_load_survive_sandbox_denials(self) -> None:
        """`queue load` and `dasteam load` print host load even when store/config/psutil are sandbox-denied."""
        denied = mock.Mock(side_effect=PermissionError("Operation not permitted"))
        fake_psutil = SimpleNamespace(
            boot_time=denied,
            cpu_times=denied,
            cpu_percent=denied,
            virtual_memory=denied,
            swap_memory=denied,
        )

        def run_q(*argv: str) -> tuple[int, str, str]:
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = run_queue_cli(list(argv))
            return rc, out.getvalue(), err.getvalue()

        with (
            mock.patch.object(metrics_mod, "psutil", fake_psutil),
            mock.patch("os.getloadavg", side_effect=PermissionError("denied")),
        ):
            # 1) Local store blocked by sandbox (e.g. Seatbelt FileExistsError on mkdir / PermissionError on db).
            with mock.patch("dasteam.queue.cli.open_store", side_effect=FileExistsError(17, "File exists", "/denied")):
                rc, out, err = run_q("--home", str(self.home), "--queue", "default", "load", "--json")
                self.assertEqual(rc, 0, err)
                data = json.loads(out)
                self.assertIn("host", data)
                self.assertIsNone(data["tick"])

            # 2) Remote store socket connect blocked by sandbox (PermissionError on get_queue_meta).
            blocked_store = SimpleNamespace(get_queue_meta=mock.Mock(side_effect=PermissionError("Operation not permitted")))
            with mock.patch("dasteam.queue.cli.open_store", return_value=blocked_store):
                rc, out, err = run_q("--home", str(self.home), "--queue", "default", "load")
                self.assertEqual(rc, 0, err)
                self.assertIn("cpu busy=", out)
                self.assertNotIn("| queue=", out)

            # 3) Config file unreadable in sandbox.
            with mock.patch("dasteam.queue.cli.load_config", side_effect=PermissionError("config denied")):
                rc, out, err = run_q("--queue", "default", "load", "--json")
                self.assertEqual(rc, 0, err)
                self.assertIsNone(json.loads(out)["tick"])

            # 4) `dasteam load` also succeeds when config.toml is unreadable and psutil is denied.
            out_buf, err_buf = io.StringIO(), io.StringIO()
            with (
                mock.patch("dasteam.cli.load_config", side_effect=PermissionError("config denied")),
                contextlib.redirect_stdout(out_buf),
                contextlib.redirect_stderr(err_buf),
            ):
                rc = run_meta_cli(["--json", "load", "--sample", "0"])
            self.assertEqual(rc, 0, err_buf.getvalue())
            self.assertIn("status", json.loads(out_buf.getvalue()))

        # 5) Reachable store still reports last_tick cleanly (and closes its connection without ResourceWarning).
        tick = {"busy": {"waiting_core_h": 1.5, "busy": False, "updated_at": now_ts()}}
        self.store.set_queue_meta("default", "last_tick", tick)
        rc, out, err = run_q("--home", str(self.home), "--queue", "default", "load", "--json")
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out)["tick"], tick)
        rc, out, err = run_q("--home", str(self.home), "--queue", "default", "load")
        self.assertEqual(rc, 0, err)
        self.assertIn("| queue=default 1.5 core-h waiting", out)


if __name__ == "__main__":
    unittest.main()
