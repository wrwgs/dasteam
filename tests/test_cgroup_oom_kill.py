# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Kernel cgroup OOM kills report exit code 3 (`MEMORY_KILL_EXIT`) and raise a `mem_kill` alert.

Exercises both the real attempt runner against a synthetic cgroup v2 directory (verifying
`memory.events` is read before `cleanup_unit` removes the cgroup) and the dispatcher's receipt
handling for shard cap OOM, queue/parent OOM (failed vs preempted), and precedence controls.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.machine_names import MachineNames
from dasteam.platform.containment import CgroupV2Backend
from dasteam.queue import cli as queue_cli
from dasteam.queue import runner
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.mem_spread import KILL_HOST
from dasteam.queue.scheduler import MEMORY_KILL_EXIT, TIMEOUT_EXIT
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore

os.environ["DASTEAM_CGROUP"] = "off"  # tests never touch host cgroups

WS = "/tmp/ws-oom-test"


def _spec(sid: str, *, idempotent: bool = False, mem_cap_gib: float | None = 4.0) -> dict[str, Any]:
    return {
        "id": sid,
        "cmd": ["python3", "-c", "pass"],
        "cwd": WS,
        "cores": 1,
        "expected_s": 10.0,
        "mem_gib": 1.0,
        "mem_cap_gib": mem_cap_gib,
        "idempotent": idempotent,
        "after": [],
        "writes": [],
        "pools": {},
        "key_exact": f"k|{sid}",
        "key_family": "k|fam",
    }


def _worker_state(receipts: dict[str, Any]) -> dict[str, Any]:
    return {
        "t": time.time(),
        "cpu_budget": 8.0,
        "avail_room_gib": 16.0,
        "checkouts": {"url": "http://x"},
        "containment": "cgroupv2",
        "units": {},
        "receipts": receipts,
    }


class TestCgroupOomKillReporting(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.home = self.root / "home"
        self.home.mkdir()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="q")
        self.disp._sync_worker_events = lambda workers: None  # type: ignore[method-assign]

    def _start_running_job(
        self,
        job_id: str,
        *,
        idempotent: bool = False,
        mem_cap_gib: float | None = 4.0,
        cancel: bool = False,
    ) -> str:
        tok = f"{job_id}-s1-1"
        self.store.submit_job(
            queue_name="q",
            who="alice",
            team="default",
            prio="medium",
            job_id=job_id,
            manifest={"workspace": WS, "shards": [_spec("s1", idempotent=idempotent, mem_cap_gib=mem_cap_gib)]},
        )
        now = time.time()
        self.store.update_job_state(
            job_id=job_id,
            state="running",
            started_at=now - 5.0,
            shards=[{
                "shard_id": "s1",
                "state": "running",
                "attempts": 1,
                "attempt_host": "worker:w1",
                "attempt_token": tok,
                "started_at": now - 5.0,
                "tree": "host",
            }],
        )
        if cancel:
            self.store.request_cancel(job_id, by="alice")
        return tok

    def _events(self) -> list[dict[str, Any]]:
        path = self.cfg.logs_dir / "queue-q.jsonl"
        if not path.is_file():
            return []
        return [json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]

    def _series(self) -> list[dict[str, Any]]:
        path = self.cfg.logs_dir / "queue-q-series.jsonl"
        if not path.is_file():
            return []
        return [json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]

    def test_runner_and_dispatcher_report_kernel_cgroup_oom_as_rc3_and_alert(self) -> None:
        """End-to-end: runner reads memory.events before rmdir; dispatcher reports rc=3 + mem_kill."""
        qdir = self.root / "cgroup" / "dasteam" / "work" / "q-w-w1"
        qdir.mkdir(parents=True)
        backend = CgroupV2Backend(qdir)
        tok = self._start_running_job("j-oom-e2e", mem_cap_gib=1.0)
        unit = backend.create_unit(tok, mem_cap_gib=1.0, cores=1)
        cg = Path(unit["cgroup"])
        (cg / "memory.stat").write_text("anon 1073741824\nshmem 0\n", encoding="utf-8")
        (cg / "cpu.stat").write_text("usage_usec 250000\n", encoding="utf-8")
        (cg / "memory.events").write_text("low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n", encoding="utf-8")

        att_dir = self.root / "att"
        att_dir.mkdir()
        token_p = att_dir / "t.token.json"
        claim_p = att_dir / "t.claim.json"
        receipt_p = att_dir / "t.receipt.json"
        log_p = att_dir / "t.log"

        # Simulate kernel OOM killing the shard's cgroup: write memory.events and die with SIGKILL.
        script = (
            "import os, pathlib, signal\n"
            f"cg = pathlib.Path({str(cg)!r})\n"
            "(cg / 'memory.events').write_text("
            "'low 0\\nhigh 0\\nmax 1\\noom 1\\noom_kill 1\\noom_group_kill 1\\n', encoding='utf-8')\n"
            "os.kill(os.getpid(), signal.SIGKILL)\n"
        )
        spec = {
            "token": tok,
            "job_id": "j-oom-e2e",
            "shard_id": "s1",
            "attempt": 1,
            "cmd": [sys.executable, "-c", script],
            "cwd": str(self.root),
            "cores": 1,
            "nice": 0,
            "cap_gib": 1.0,
            "reap_grace_s": 0.2,
            "claim_path": str(claim_p),
            "receipt_path": str(receipt_p),
            "log_path": str(log_p),
            "unit": unit,
            "env": {},
        }
        token_p.write_text(json.dumps(spec), encoding="utf-8")

        # Simulate real cgroupfs rmdir deleting the cgroup directory and its virtual files during cleanup,
        # proving `runner.run_attempt` reads `memory.events` BEFORE `cleanup_unit` removes the cgroup.
        def _rmtree_cleanup(_self: CgroupV2Backend, u: dict[str, Any]) -> None:
            path = u.get("cgroup")
            if path and Path(path).exists():
                shutil.rmtree(path)

        with mock.patch.object(CgroupV2Backend, "cleanup_unit", _rmtree_cleanup):
            self.assertEqual(runner.run_attempt(token_p), 0)
        self.assertFalse(cg.exists())
        rec = json.loads(receipt_p.read_text(encoding="utf-8"))
        self.assertEqual(rec["exit_code"], -9)
        self.assertTrue(rec["unit_oom"])
        self.assertTrue(rec["oom_killed"])

        # Feed the runner receipt to the dispatcher.
        self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
        self.disp.tick()

        job = self.store.get_job(job_id="j-oom-e2e")
        assert job is not None
        sh = job["shards"][0]
        self.assertEqual(job["state"], "failed")
        self.assertEqual(sh["state"], "failed")
        self.assertEqual(sh["exit_code"], MEMORY_KILL_EXIT)
        self.assertIn("dasteam oom: killed by kernel OOM", log_p.read_text(encoding="utf-8"))

        alerts = self.store.list_alerts(open_only=False)
        mem_kills = [a for a in alerts if a["kind"] == "mem_kill"]
        self.assertEqual(len(mem_kills), 1)
        self.assertIn("j-oom-e2e/s1", mem_kills[0]["detail"])
        self.assertIn("w1", mem_kills[0]["detail"])
        # Shard's own cap OOM must NOT raise a queue-wide pressure incident.
        self.assertEqual([a for a in alerts if a["kind"] == "queue_memory_event"], [])

        end_evs = [e for e in self._events() if e.get("ev") == "end" and e.get("job") == "j-oom-e2e"]
        self.assertEqual(len(end_evs), 1)
        self.assertEqual(end_evs[0]["exit"], MEMORY_KILL_EXIT)
        self.assertTrue(end_evs[0]["oom_killed"])
        self.assertFalse(end_evs[0]["queue_oom"])

        series = [s for s in self._series() if s.get("job") == "j-oom-e2e"]
        if series:
            self.assertEqual(series[0]["exit"], MEMORY_KILL_EXIT)
            self.assertEqual(series[0]["state"], "failed")

        hist = self.store.load_shard_history(queue_name="q")
        self.assertEqual(len(hist), 1)
        self.assertEqual(hist[0]["exit_code"], MEMORY_KILL_EXIT)
        self.assertEqual(hist[0]["censored"], 1)

        # `queue wait` must also exit 3 for the kernel OOM-killed job.
        rc, _ = queue_cli._wait_for_job(
            self.store, "j-oom-e2e", names=MachineNames(), long_step_s=300.0, quiet=True
        )
        self.assertEqual(rc, MEMORY_KILL_EXIT)

    def test_non_idempotent_queue_oom_reports_rc3_and_alerts(self) -> None:
        tok = self._start_running_job("j-qoom-fail", idempotent=False, mem_cap_gib=8.0)
        rec = {
            "token": tok,
            "exit_code": -9,
            "timed_out": False,
            "unit_oom": False,
            "oom_killed": True,
            "wall_s": 12.0,
            "peak_gib": 1.5,
            "cpu_s": 10.0,
            "series": {"interval_s": 1.0, "mem_gib": [1.5], "cpu_cores": [1.0]},
        }
        self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
        self.disp.tick()

        job = self.store.get_job(job_id="j-qoom-fail")
        assert job is not None
        self.assertEqual(job["shards"][0]["state"], "failed")
        self.assertEqual(job["shards"][0]["exit_code"], MEMORY_KILL_EXIT)

        alerts = self.store.list_alerts(open_only=False)
        self.assertEqual(len([a for a in alerts if a["kind"] == "mem_kill"]), 1)
        self.assertEqual(len([a for a in alerts if a["kind"] == "queue_memory_event"]), 1)

        series = [s for s in self._series() if s.get("job") == "j-qoom-fail"]
        self.assertEqual(len(series), 1)
        self.assertEqual(series[0]["exit"], MEMORY_KILL_EXIT)

    def test_idempotent_queue_oom_preempts_without_mem_kill_alert(self) -> None:
        tok = self._start_running_job("j-qoom-preempt", idempotent=True, mem_cap_gib=8.0)
        rec = {
            "token": tok,
            "exit_code": -9,
            "timed_out": False,
            "unit_oom": False,
            "oom_killed": True,
            "wall_s": 12.0,
            "peak_gib": 1.5,
            "cpu_s": 10.0,
        }
        self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
        self.disp.tick()

        job = self.store.get_job(job_id="j-qoom-preempt")
        assert job is not None
        self.assertEqual(job["shards"][0]["state"], "ready")
        self.assertEqual(job["shards"][0]["blocked_why"], "preempted")
        alerts = self.store.list_alerts(open_only=False)
        self.assertEqual([a for a in alerts if a["kind"] == "mem_kill"], [])
        self.assertEqual(len([a for a in alerts if a["kind"] == "queue_memory_event"]), 1)

    def test_end_and_preempt_events_of_a_task_shard_carry_memory_v1(self) -> None:
        """The measured peaks reach the event log for every kind of shard, not only tagged builds."""
        memory_v1 = {"private_peak_gib": 1.2, "mapped_peak_gib": 0.3, "source": "rss_adjusted"}
        for job_id, idempotent, ev in (("j-mem-end", False, "end"), ("j-mem-preempt", True, "preempt")):
            with self.subTest(ev=ev):
                tok = self._start_running_job(job_id, idempotent=idempotent, mem_cap_gib=8.0)
                rec = {
                    "token": tok, "exit_code": -9, "timed_out": False, "unit_oom": False, "oom_killed": True,
                    "wall_s": 12.0, "peak_gib": 1.5, "cpu_s": 10.0, "memory_v1": memory_v1,
                }
                self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
                self.disp.tick()
                [event] = [e for e in self._events() if e.get("ev") == ev and e.get("job") == job_id]
                self.assertNotIn("kind", event)
                self.assertEqual(event["memory_v1"], memory_v1)

    def test_child_oom_with_exit_137_reports_rc3_and_alert(self) -> None:
        tok = self._start_running_job("j-child-oom", mem_cap_gib=2.0)
        rec = {
            "token": tok,
            "exit_code": 137,
            "timed_out": False,
            "unit_oom": True,
            "oom_killed": True,
            "wall_s": 8.0,
            "peak_gib": 2.0,
            "cpu_s": 6.0,
        }
        self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
        self.disp.tick()

        job = self.store.get_job(job_id="j-child-oom")
        assert job is not None
        self.assertEqual(job["shards"][0]["state"], "failed")
        self.assertEqual(job["shards"][0]["exit_code"], MEMORY_KILL_EXIT)
        mem_kills = [a for a in self.store.list_alerts(open_only=False) if a["kind"] == "mem_kill"]
        self.assertEqual(len(mem_kills), 1)
        self.assertIn("j-child-oom/s1", mem_kills[0]["detail"])

    def test_plain_sigkill_without_oom_event_stays_rc_minus_9_without_alert(self) -> None:
        tok = self._start_running_job("j-sigkill")
        rec = {
            "token": tok,
            "exit_code": -9,
            "timed_out": False,
            "unit_oom": False,
            "oom_killed": False,
            "wall_s": 5.0,
            "peak_gib": 0.5,
            "cpu_s": 1.0,
        }
        self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
        self.disp.tick()

        job = self.store.get_job(job_id="j-sigkill")
        assert job is not None
        self.assertEqual(job["shards"][0]["exit_code"], -9)
        self.assertEqual([a for a in self.store.list_alerts(open_only=False) if a["kind"] == "mem_kill"], [])

    def test_cancelled_timed_out_and_zero_exit_do_not_trigger_oom_rc3_or_alert(self) -> None:
        cases = [
            ("j-cancel", True, {"exit_code": -9, "timed_out": False, "unit_oom": True, "oom_killed": True}, "cancelled", -9),
            ("j-timeout", False, {"exit_code": TIMEOUT_EXIT, "timed_out": True, "unit_oom": True, "oom_killed": True}, "failed", TIMEOUT_EXIT),
            ("j-zero", False, {"exit_code": 0, "timed_out": False, "unit_oom": False, "oom_killed": True}, "done", 0),
        ]
        for jid, cancel, extra, want_state, want_rc in cases:
            with self.subTest(job=jid):
                tok = self._start_running_job(jid, cancel=cancel)
                rec = {"token": tok, "wall_s": 5.0, "peak_gib": 1.0, "cpu_s": 2.0, **extra}
                self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
                self.disp.tick()
                job = self.store.get_job(job_id=jid)
                assert job is not None
                self.assertEqual(job["shards"][0]["state"], want_state)
                self.assertEqual(job["shards"][0]["exit_code"], want_rc)
        # Timed-out host-pressure OOM still records KILL_HOST in history (no requeue, no alert, rc stays TIMEOUT_EXIT).
        tok = self._start_running_job("j-timeout-host-oom", idempotent=True, mem_cap_gib=8.0)
        rec = {
            "token": tok, "wall_s": 5.0, "peak_gib": 1.0, "cpu_s": 2.0,
            "exit_code": TIMEOUT_EXIT, "timed_out": True, "unit_oom": False, "oom_killed": True,
        }
        self.store.set_queue_meta("q", worker_state_key("w1"), _worker_state({tok: rec}))
        self.disp.tick()
        job = self.store.get_job(job_id="j-timeout-host-oom")
        assert job is not None
        self.assertEqual((job["shards"][0]["state"], job["shards"][0]["exit_code"]), ("failed", TIMEOUT_EXIT))
        hist = self.store.load_shard_history(queue_name="q")
        self.assertEqual(hist[-1]["censored"], KILL_HOST)
        self.assertEqual([a for a in self.store.list_alerts(open_only=False) if a["kind"] in ("mem_kill", "queue_memory_event")], [])


if __name__ == "__main__":
    unittest.main()
