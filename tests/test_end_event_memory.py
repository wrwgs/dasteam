# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What the end event and the kill line say of an attempt's memory (bug 8156): the unit cgroup's own
kernel peak (`cgroup_peak_gib`), the cap in force (also after a dispatcher restart), and the
sizes of a kill against the shard's own cap (`private X + mapped Y = total Z vs cap C GiB`)."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.platform.containment import ContainmentBackend, CgroupV2Backend, UnitStats
from dasteam.platform import metrics
from dasteam.queue import runner
from dasteam.queue.scheduler import shard_mem_cap_gib
from test_plan_estimates import Harness, FakeWorker, X_RECEIPT, x_shard

os.environ["DASTEAM_CGROUP"] = "off"  # tests never touch host cgroups

GIB = 1024 ** 3
# A receipt of X0 whose peak lies above the queue's cap ceiling: the cap a later X gets from the history is 37.5.
BIG_RECEIPT = {**X_RECEIPT, "peak_gib": 30.0}


def _end(h: Harness, shard: str) -> dict[str, Any]:
    [end] = [e for e in h.events() if e["ev"] == "end" and e["shard"] == shard]
    return end


class TestCgroupPeakInTheEndEvent(unittest.TestCase):
    def test_the_receipt_peak_reaches_the_end_event_and_none_is_never_zero(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = Harness(Path(td), QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5))
            h.workers["w1"] = FakeWorker(
                h.store, "w1", lambda sid, n: (1, {**X_RECEIPT, "cgroup_peak_gib": 5.5} if sid == "X0" else X_RECEIPT))
            try:
                h.workers["w1"].tick()
                h.submit("j-x", [x_shard("X0"), x_shard("X1")])
                for _ in range(5):
                    h.tick()
                self.assertEqual(h.store.get_job("j-x")["state"], "done")
                self.assertEqual(_end(h, "X0")["cgroup_peak_gib"], 5.5)
                self.assertNotIn("cgroup_peak_gib", _end(h, "X1"))  # the backend had none: no field, not 0
            finally:
                h.close()


class TestCapInForce(unittest.TestCase):
    def _run(self, receipt: dict[str, Any], *, restart: bool) -> tuple[dict[str, Any], dict[str, Any], float]:
        """X0 ends, then X1 ends with `receipt`, the dispatcher restarted between where `restart`:
        the end event of X1, its start event, and the cap its history would now recompute."""
        with tempfile.TemporaryDirectory() as td:
            h = Harness(Path(td), QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5), weights=True)
            h.workers["w1"] = FakeWorker(h.store, "w1", lambda sid, n: (1, BIG_RECEIPT) if sid == "X0" else (10**6, None))
            try:
                h.c.take_lock(h.err)
                h.workers["w1"].tick()
                h.submit("j-x", [x_shard("X0"), x_shard("X1")])
                h.tick()
                for _ in range(3):  # X0 ends: its 30 GiB peak enters the history X1's cap would be computed from
                    h.tick()
                self.assertEqual(h.store.get_job("j-x")["shards"][0]["state"], "done")
                start = next(e for e in h.events() if e["ev"] == "start" and e["shard"] == "X1")
                if restart:
                    h.c.restart(h.err)
                    h.tick()
                w1 = h.workers["w1"]
                tok = next(iter(w1.units))
                w1.units[tok].update(left=1, receipt=receipt)
                for _ in range(2):
                    h.tick()
                self.assertEqual(h.store.get_job("j-x")["state"], "done")
                recomputed = shard_mem_cap_gib(30.0, None, h.cfg.queue_config("default"))
                return _end(h, "X1"), start, recomputed
            finally:
                h.close()

    def test_the_end_event_after_a_restart_names_the_cap_the_start_gave(self) -> None:
        end, start, recomputed = self._run(X_RECEIPT, restart=True)
        self.assertNotEqual(start["cap_gib"], recomputed)  # the control: the history says another cap by now
        self.assertEqual(end["cap_gib"], start["cap_gib"])
        self.assertEqual(end["bound_gib"], start["est"]["bound"])

    def test_the_cap_the_worker_created_the_unit_with_is_the_one_reported(self) -> None:
        end, start, _ = self._run({**X_RECEIPT, "cap_gib": 7.0}, restart=True)
        self.assertNotEqual(start["cap_gib"], 7.0)
        self.assertEqual(end["cap_gib"], 7.0)


class TestKillLine(unittest.TestCase):
    def test_memory_sum_words(self) -> None:
        self.assertEqual(metrics.memory_sum_words(27.21, 2.09, 29.3), "private 27.21 + mapped 2.09 = total 29.30 vs cap 29.30 GiB")
        self.assertEqual(metrics.memory_sum_words(1.0, 0.5, None), "private 1.00 + mapped 0.50 = total 1.50")
        self.assertIsNone(metrics.memory_sum_words(1.0, None, 2.0))

    def test_the_unit_peak_is_memory_peak_and_none_where_unread(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cg = Path(td)
            backend = CgroupV2Backend(cg)
            unit = {"cgroup": str(cg)}
            self.assertIsNone(backend.unit_memory_peak_gib(unit))
            (cg / "memory.peak").write_text(f"{3 * GIB // 2}\n", encoding="utf-8")
            self.assertEqual(backend.unit_memory_peak_gib(unit), 1.5)
            self.assertIsNone(ContainmentBackend().unit_memory_peak_gib(unit))

    def _attempt(self, root: Path, *, peak_file: bool) -> tuple[dict[str, Any], str]:
        """The runner on a synthetic cgroup whose command is OOM-killed after 1 s, its sampled
        private memory 1 GiB and its mapped file pages 1.5 GiB, under a cap of 1 GiB."""
        qdir = root / "cgroup" / "dasteam" / "work" / "q-w-w1"
        qdir.mkdir(parents=True)
        backend = CgroupV2Backend(qdir)
        unit = backend.create_unit("tok", mem_cap_gib=1.0, cores=1)
        cg = Path(unit["cgroup"])
        (cg / "memory.stat").write_text("anon 1073741824\nshmem 0\n", encoding="utf-8")
        (cg / "cpu.stat").write_text("usage_usec 250000\n", encoding="utf-8")
        (cg / "memory.events").write_text("oom 0\noom_kill 0\n", encoding="utf-8")
        if peak_file:
            (cg / "memory.peak").write_text(str(int(2.5 * GIB)), encoding="utf-8")
        script = (
            "import os, pathlib, signal, time\n"
            "time.sleep(1.0)\n"
            f"(pathlib.Path({str(cg)!r}) / 'memory.events').write_text('oom 1\\noom_kill 1\\n', encoding='utf-8')\n"
            "os.kill(os.getpid(), signal.SIGKILL)\n"
        )
        att = root / "att"
        att.mkdir()
        spec = {
            "token": "tok", "job_id": "j", "shard_id": "s1", "attempt": 1, "cmd": [sys.executable, "-c", script],
            "cwd": str(root), "cores": 1, "nice": 0, "cap_gib": 1.0, "reap_grace_s": 0.2,
            "claim_path": str(att / "c.json"), "receipt_path": str(att / "r.json"), "log_path": str(att / "t.log"),
            "unit": unit, "env": {},
        }
        (att / "t.token.json").write_text(json.dumps(spec), encoding="utf-8")
        stats = UnitStats(pids=[os.getpid()], mem_gib=1.0, cpu_s=0.1, alive=True)
        with mock.patch.object(CgroupV2Backend, "unit_stats", return_value=stats), \
                mock.patch.object(CgroupV2Backend, "cleanup_unit", lambda self, u: None), \
                mock.patch.object(runner, "mapped_file_sample", return_value=(1.5, True)):
            self.assertEqual(runner.run_attempt(att / "t.token.json"), 0)
        return json.loads((att / "r.json").read_text(encoding="utf-8")), (att / "t.log").read_text(encoding="utf-8")

    def test_the_kill_line_says_private_plus_mapped_equals_total_vs_cap(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rec, log = self._attempt(Path(td).resolve(), peak_file=True)
        self.assertIn("dasteam oom: killed by kernel OOM (shard cgroup memory cap; "
                      "private 1.00 + mapped 1.50 = total 2.50 vs cap 1.00 GiB, exit -9)", log)
        self.assertEqual(rec["cgroup_peak_gib"], 2.5)
        self.assertEqual(rec["cap_gib"], 1.0)

    def test_a_backend_without_memory_peak_leaves_the_field_out(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rec, _ = self._attempt(Path(td).resolve(), peak_file=False)
        self.assertNotIn("cgroup_peak_gib", rec)


if __name__ == "__main__":
    unittest.main()
