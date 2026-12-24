# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A shard's receipt and its `end` event carry what the kernel recorded of its unit's CPU, where it
records it: `stall_us` (`cpu.pressure`, `some` total: runnable but not running), and from
`cpu.stat` `usage_us`, `nr_throttled` and `throttled_us`. Where a file is absent (POSIX units, no
PSI) its keys are, and nothing is printed (docs/queue.md, "CPU counters in the end event")."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import CPU_CONTENTION_KEYS, CgroupV2Backend, PosixPgidBackend
from dasteam.queue import runner
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from cluster import Cluster
from test_git_source import submit_commit

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

PRESSURE = "some avg10=12.50 avg60=3.00 avg300=1.00 total=7250000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
STAT = ("usage_usec 4100000\nuser_usec 4000000\nsystem_usec 100000\nnr_periods 40\n"
        "nr_throttled 3\nthrottled_usec 250000\nnr_bursts 0\nburst_usec 0\n")
COUNTERS = {"stall_us": 7250000, "usage_us": 4100000, "nr_throttled": 3, "throttled_us": 250000}


def _unit(root: Path, *, pressure: str | None, stat: str | None) -> dict[str, Any]:
    cg = root / "cg" / "dasteam" / "work" / "q" / "att-tok"
    cg.mkdir(parents=True)
    if pressure is not None:
        (cg / "cpu.pressure").write_text(pressure)
    if stat is not None:
        (cg / "cpu.stat").write_text(stat)
    return {"backend": "cgroupv2", "token": "tok", "cgroup": str(cg)}


class TestUnitCpuContention(unittest.TestCase):
    def test_reads_pressure_and_stat(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            unit = _unit(Path(td), pressure=PRESSURE, stat=STAT)
            self.assertEqual(CgroupV2Backend(Path(unit["cgroup"]).parent).unit_cpu_contention(unit), COUNTERS)

    def test_absent_files_give_no_keys(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            unit = _unit(Path(td), pressure=None, stat=None)
            self.assertEqual(CgroupV2Backend(Path(unit["cgroup"]).parent).unit_cpu_contention(unit), {})
        with tempfile.TemporaryDirectory() as td:  # a kernel without PSI: `cpu.stat` alone
            unit = _unit(Path(td), pressure=None, stat=STAT)
            self.assertEqual(CgroupV2Backend(Path(unit["cgroup"]).parent).unit_cpu_contention(unit),
                             {k: v for k, v in COUNTERS.items() if k != "stall_us"})
        self.assertEqual(PosixPgidBackend().unit_cpu_contention({}), {})

    def test_unreadable_values_give_no_keys(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            unit = _unit(Path(td), pressure="some avg10=1.00 total=x\n", stat="usage_usec 7\nnr_throttled y\n")
            self.assertEqual(CgroupV2Backend(Path(unit["cgroup"]).parent).unit_cpu_contention(unit), {"usage_us": 7})


def _spec(root: Path, unit: dict[str, Any]) -> dict[str, Any]:
    return {"token": "tok", "claim_path": str(root / "claim.json"), "receipt_path": str(root / "receipt.json"),
            "log_path": str(root / "log.txt"), "cmd": [sys.executable, "-c", "pass"], "cwd": str(root),
            "cores": 1, "unit": unit}


class TestRunnerReceipt(unittest.TestCase):
    def run_attempt(self, root: Path, unit: dict[str, Any]) -> dict[str, Any]:
        token = root / "token.json"
        token.write_text(json.dumps(_spec(root, unit)))
        # The fake cgroup holds no processes: the runner's reap of the unit has nothing to signal.
        with mock.patch.object(CgroupV2Backend, "kill_unit"):
            self.assertEqual(runner.run_attempt(token), 0)
        return json.loads((root / "receipt.json").read_text())

    def test_receipt_carries_the_units_counters(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            receipt = self.run_attempt(Path(td), _unit(Path(td), pressure=PRESSURE, stat=STAT))
            self.assertEqual({k: receipt.get(k) for k in COUNTERS}, COUNTERS)
            self.assertNotIn("dasteam", (Path(td) / "log.txt").read_text())

    def test_receipt_without_the_files_has_no_keys(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            receipt = self.run_attempt(Path(td), {})  # POSIX
            self.assertFalse(set(CPU_CONTENTION_KEYS) & set(receipt))
            self.assertEqual((Path(td) / "log.txt").read_text(), "")


class TestEndEvent(unittest.TestCase):
    def run_job(self, td: str, receipt_extra: dict[str, Any]) -> dict[str, Any]:
        ws = Path(td) / "ws"
        ws.mkdir()
        cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
        qcfg = QueueConfig(name="testq", git_root=str(Path(td) / "git"), mem_reserve_gib=0.0, mem_kill_gib=0.0)
        cfg.queues["testq"] = qcfg
        shard = {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "pass"], "cores": 1}
        m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=qcfg)
        store = LocalStore(cfg)
        submit_commit(store, Path(td) / "git", job_id="j", queue_name="testq", who="Alice", team="default",
                      prio="medium", label="j", manifest=m)
        deliver = QueueWorker._deliver

        def with_counters(worker: QueueWorker, job_id: str, shard_id: str, attempt: int, log_p: Path,
                          rec: dict[str, Any]) -> None:
            rec.update(receipt_extra)  # as a runner on a cgroup v2 host with PSI writes them
            deliver(worker, job_id, shard_id, attempt, log_p, rec)

        with mock.patch.object(QueueWorker, "_deliver", autospec=True, side_effect=with_counters), \
                Cluster(store, cfg, Path(td), queue_name="testq") as c:
            c.run("j")
        store.close()
        [end] = [json.loads(ln) for ln in c.disp.events.path.read_text().splitlines() if '"ev":"end"' in ln]
        return end

    def test_end_event_carries_the_receipts_counters(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            end = self.run_job(td, COUNTERS)
        self.assertEqual({k: end.get(k) for k in COUNTERS}, COUNTERS)

    def test_end_event_without_them_has_no_keys(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            end = self.run_job(td, {})
        self.assertFalse(set(CPU_CONTENTION_KEYS) & set(end))


if __name__ == "__main__":
    unittest.main()
