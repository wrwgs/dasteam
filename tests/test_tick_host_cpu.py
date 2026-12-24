# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The tick event keeps each worker's host CPU as the worker measured it: the host's busy cores,
the queue's, the CPU beside the queue and the throttled cores (docs/queue.md, "Host CPU in the tick
event")."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.worker import QueueWorker, worker_state_key
from dasteam.store.db import LocalStore
from test_git_source import worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


def _metrics(busy_cores: float, cores: int = 8) -> HostMetrics:
    pct = 100.0 * busy_cores / cores
    return HostMetrics(cores, float(cores), pct, 100.0 - pct, 0, 64.0, 48.0, 16.0, 0.0, 0.0, 0.0, "normal", "b1", False)


def _last_tick(disp: Dispatcher) -> dict[str, Any]:
    return [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"tick"' in ln][-1]


class TestWorkerHostCpuInTick(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.qcfg = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.cfg.queues["q"] = self.qcfg
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_worker_entry_of_the_tick_event_has_its_host_cpu(self) -> None:
        worker = QueueWorker(self.store, worker_config(self.cfg), name="w1", queue_name="q", qcfg_override=self.qcfg,
                             containment=PosixPgidBackend(), work_home=self.root / "w1", checkouts_dir=self.root / "w1" / "checkouts")
        with mock.patch.object(worker.sampler, "sample", return_value=_metrics(5.0)), \
                mock.patch.object(worker, "_cpu_throttled_cores", return_value=1.5):
            state = worker.tick()
        self.assertEqual(state["busy_cores"], 5.0)
        disp = Dispatcher(self.store, self.cfg, queue_name="q")
        disp.tick()
        entry = _last_tick(disp)["workers"]["w1"]
        self.assertEqual(entry["busy_cores"], 5.0)
        self.assertEqual(entry["queue_busy"], state["queue_busy_cores"])
        self.assertEqual(entry["outside_busy"], state["outside_busy_cores"])
        self.assertEqual(entry["cpu_throttled_cores"], 1.5)

    def test_what_a_managed_server_runs_is_the_queues_load(self) -> None:
        self.qcfg.managed_services = {"cc": {"cmd": ["ccserver"]}}
        worker = QueueWorker(self.store, worker_config(self.cfg), name="w1", queue_name="q", qcfg_override=self.qcfg,
                             containment=PosixPgidBackend(), work_home=self.root / "w1", checkouts_dir=self.root / "w1" / "checkouts")
        # A server detached into its own session, with a compiler under it; no shard runs.
        table = [(100, 1, 100, "ccserver"), (101, 100, 100, "rustc")]
        used = {"s": 0.0}
        with mock.patch.object(worker.sampler, "sample", return_value=_metrics(5.0)), \
                mock.patch.object(worker.services, "ensure"), \
                mock.patch("dasteam.queue.worker.process_table", return_value=table), \
                mock.patch("dasteam.platform.metrics.session_of", side_effect=lambda pid, pgid: pgid if pid != 1 else 1), \
                mock.patch("dasteam.queue.services.proc_cpu_seconds", side_effect=lambda pid, reaped: used["s"]), \
                mock.patch.object(worker.containment, "hold_services") as hold:
            worker.tick()
            used["s"] = 1e9
            state = worker.tick()
        self.assertEqual(state["outside_busy_cores"], 0.0)
        self.assertGreater(state["queue_busy_cores"], 5.0)
        # No shard is counted for it, so it is off the budget the shards are admitted to.
        self.assertGreater(state["services_busy_cores"], 5.0)
        self.assertEqual(state["cpu_budget"], 1.0)
        hold.assert_called_with({100, 101})
        disp = Dispatcher(self.store, self.cfg, queue_name="q")
        disp.tick()
        self.assertEqual(_last_tick(disp)["workers"]["w1"]["services_busy"], state["services_busy_cores"])

    def test_a_worker_that_does_not_report_them_has_none(self) -> None:
        worker = QueueWorker(self.store, worker_config(self.cfg), name="w1", queue_name="q", qcfg_override=self.qcfg,
                             containment=PosixPgidBackend(), work_home=self.root / "w1", checkouts_dir=self.root / "w1" / "checkouts")
        with mock.patch.object(worker.sampler, "sample", return_value=_metrics(5.0)):
            worker.tick()
        # A worker of an earlier version: its state has no host total.
        st = self.store.get_queue_meta("q", worker_state_key("w1"))
        st.pop("busy_cores", None)
        self.store.set_queue_meta("q", worker_state_key("w1"), st)
        disp = Dispatcher(self.store, self.cfg, queue_name="q")
        disp.tick()
        entry = _last_tick(disp)["workers"]["w1"]
        self.assertNotIn("busy_cores", entry)
        self.assertIn("queue_busy", entry)


if __name__ == "__main__":
    unittest.main()
