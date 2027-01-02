# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A worker measures the queue's own CPU over the host sample's interval, so shards that end
between two heartbeats are not booked as load beside the queue."""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, WorkerSettings, _merge_queue_cfg, load_config
from dasteam.platform.containment import CgroupV2Backend, PosixPgidBackend
from dasteam.platform import metrics as platform_metrics
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.queue_cpu import OUTSIDE_SMOOTH_S, OutsideLoad, QueueCpuMeter
from dasteam.queue.scheduler import host_capacity
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from test_git_source import worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

CORES = 8


def _metrics(busy_cores: float) -> HostMetrics:
    pct = 100.0 * busy_cores / CORES
    return HostMetrics(CORES, float(CORES), pct, 100.0 - pct, 0, 64.0, 48.0, 16.0, 0.0, 0.0, 0.0, "normal", "b1", False)


def _meter_at_host_samples(owner: Any, calls: list[float]) -> Any:
    """The queue's CPU meter of `owner` (a dispatcher or worker) told the time of the host sample
    it pairs with (`calls[-1]`, the meter's contract) instead of the later time the tick reads: a
    mocked counter frozen at the host sample then covers exactly the host's interval, however long
    the tick takes between the two."""
    meter = owner._queue_cpu
    sample = meter.sample
    return mock.patch.object(meter, "sample", side_effect=lambda _t: sample(calls[-1]))


def _last_tick(disp: Dispatcher) -> dict[str, Any]:
    return [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"tick"' in ln][-1]


class TestQueueCpuMeter(unittest.TestCase):
    def test_kernel_total_counts_shards_that_ended(self) -> None:
        total = [10.0]
        meter = QueueCpuMeter(lambda: total[0])
        meter.sample(100.0)
        self.assertIsNone(meter.busy_cores())  # no interval yet
        total[0] += 6.0  # a shard ran and ended: its cgroup is gone, its usage stays in the queue's
        meter.add(1.0)  # what the tick saw is not used where the kernel accounts the queue
        meter.sample(102.0)
        self.assertEqual(meter.busy_cores(), 3.0)

    def test_without_kernel_total_counts_what_shards_used_since_last_seen(self) -> None:
        meter = QueueCpuMeter(lambda: None)
        meter.sample(0.0)
        meter.add(5.0)  # a shard first seen: all it used so far
        self.assertIsNone(meter.busy_cores())
        meter.sample(2.0)
        meter.add(1.0)  # seen again: what it used since
        meter.add(3.0)  # one that ended: its receipt's rest
        self.assertEqual(meter.busy_cores(), 2.0)
        meter.sample(4.0)
        meter.add(-1.0)  # a receipt below what was seen counts nothing
        self.assertEqual(meter.busy_cores(), 0.0)


class TestOutsideBusy(unittest.TestCase):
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

    def test_worker_unit_that_ended_between_heartbeats_is_not_outside_load(self) -> None:
        qdir = self.root / "cg" / "dasteam" / "work" / "q-w-w1"
        qdir.mkdir(parents=True)
        stat = qdir / "cpu.stat"
        stat.write_text("usage_usec 0\n")
        worker = QueueWorker(self.store, worker_config(self.cfg), name="w1", queue_name="q", qcfg_override=self.qcfg,
                             containment=CgroupV2Backend(qdir), work_home=self.root / "w1", checkouts_dir=self.root / "w1" / "checkouts")
        calls: list[float] = []

        def sample(_interval: float = 0.0) -> HostMetrics:
            t = time.monotonic()
            calls.append(t)
            if len(calls) == 1:
                return _metrics(0.0)
            stat.write_text(f"usage_usec {int(3.0 * (t - calls[0]) * 1e6)}\n")
            return _metrics(3.0 + 2.0)

        with mock.patch.object(worker.sampler, "sample", side_effect=sample), _meter_at_host_samples(worker, calls):
            worker.tick()
            time.sleep(0.2)
            state = worker.tick()
        self.assertAlmostEqual(state["queue_busy_cores"], 3.0, delta=0.1)
        self.assertAlmostEqual(state["outside_busy_cores"], 2.0, delta=0.1)
        self.assertAlmostEqual(state["cpu_budget"], CORES - 2.0, delta=0.1)

    def _dynamic_worker(self, limit: float | None = 6.0, floor: float = 2.0, on: bool = True) -> QueueWorker:
        self.qcfg.cpu_limit_cores = limit
        self.qcfg.worker = WorkerSettings(present=True, dynamic_cores=on, dynamic_cores_floor=floor)
        return QueueWorker(self.store, worker_config(self.cfg), name="w1", queue_name="q", qcfg_override=self.qcfg,
                           containment=PosixPgidBackend(), work_home=self.root / "w1", checkouts_dir=self.root / "w1" / "checkouts")

    def _tick(self, worker: QueueWorker, busy: float, queue: float | None, cores: int | None = CORES) -> dict[str, Any]:
        """One tick on a machine with `busy` cores busy, `queue` of them the queue's."""
        with mock.patch.object(worker.sampler, "sample", return_value=_metrics(busy)), \
                mock.patch.object(worker._queue_cpu, "busy_cores", return_value=queue), \
                mock.patch("dasteam.queue.worker.shared_host_cores", return_value=cores):
            return worker.tick()

    def test_dynamic_cores_offers_the_limit_less_the_load_outside_the_queue(self) -> None:
        worker = self._dynamic_worker()
        state = self._tick(worker, busy=5.0, queue=3.0)
        self.assertAlmostEqual(state["cpu_budget"], 4.0, delta=0.01)  # 6 - (5 - 3); else min(6, 8 - 2)
        self.assertAlmostEqual(state["outside_smooth_cores"], 2.0, delta=0.01)
        # A burst right after it is smoothed away; the ordinary figure shows it.
        state = self._tick(worker, busy=8.0, queue=3.0)
        self.assertAlmostEqual(state["cpu_budget"], 4.0, delta=0.3)
        self.assertAlmostEqual(state["outside_busy_cores"], 5.0, delta=0.01)
        disp = Dispatcher(self.store, self.cfg, queue_name="q")
        disp.tick()
        entry = _last_tick(disp)["workers"]["w1"]
        self.assertEqual((entry["cpu_budget"], entry["outside_smooth"]), (state["cpu_budget"], state["outside_smooth_cores"]))

    def test_dynamic_cores_counts_the_protected_agents_and_the_whole_machine(self) -> None:
        worker = self._dynamic_worker()
        with mock.patch.object(worker, "_protected_busy_cores", return_value=2.0):
            state = self._tick(worker, busy=4.0, queue=2.0, cores=2 * CORES)  # a container limited to half the machine
        self.assertEqual(state["outside_busy_cores"], 0.0)
        self.assertAlmostEqual(state["outside_smooth_cores"], 6.0, delta=0.01)  # half of 16 cores, less the queue's 2
        self.assertEqual(state["cpu_budget"], 2.0)  # the floor

    def test_without_a_known_load_the_ordinary_budget_is_offered(self) -> None:
        for name, on, queue, cores in (("off", False, 3.0, CORES), ("no interval", True, None, CORES),
                                       ("unreadable", True, 3.0, None)):
            with self.subTest(name):
                state = self._tick(self._dynamic_worker(on=on), busy=5.0, queue=queue, cores=cores)
                self.assertNotIn("outside_smooth_cores", state)
                self.assertEqual(state["cpu_budget"], 3.0 if queue is None else 6.0)

    def test_a_falling_offer_kills_nothing(self) -> None:
        worker = self._dynamic_worker()
        worker._units["t"] = {"job_id": "j", "shard_id": "s", "attempt": 1, "unit": {"backend": "posix"}, "pid": os.getpid(),
                              "pgid": None, "cores": 6, "claim_path": str(self.root / "c"), "receipt_path": str(self.root / "r"),
                              "log_path": str(self.root / "l"), "token_path": str(self.root / "t"), "wreceipt_path": str(self.root / "w")}
        with mock.patch.object(worker, "_kill_unit_entry") as kill, mock.patch.object(worker, "_runner_runs", return_value=True):
            state = self._tick(worker, busy=8.0, queue=0.0)
        self.assertEqual(state["cpu_budget"], 2.0)
        self.assertIn("t", state["units"])
        self.assertIsNone(state["pressure_reason"])
        kill.assert_not_called()


class TestDynamicCores(unittest.TestCase):
    def test_the_offer_stays_between_the_floor_and_the_limit(self) -> None:
        def offer(outside: float, *, limit: float | None = 20.0, floor: float = 4.0, services: float = 0.0) -> float:
            cfg = QueueConfig(target_cpu=0.9, cpu_limit_cores=limit, worker=WorkerSettings(dynamic_cores_floor=floor))
            return host_capacity(cfg, cores_effective=24.0, outside_busy_cores=99.0, mem_headroom_gib=60.0,
                                 queue_mem_room_gib=None, services_busy_cores=services, dynamic_outside_cores=outside)[0]
        self.assertEqual(offer(0.0), 20.0)
        self.assertEqual(offer(7.0), 13.0)
        self.assertEqual(offer(7.0, services=3.0), 10.0)
        self.assertEqual(offer(30.0), 4.0)
        self.assertEqual(offer(30.0, limit=3.0), 3.0)  # a floor above the limit does not lift it
        self.assertAlmostEqual(offer(7.0, limit=None), 0.9 * 24 - 7.0)

    def test_the_load_is_smoothed_by_time(self) -> None:
        load = OutsideLoad()
        self.assertEqual(load.update(0.0, 2.0), 2.0)
        self.assertAlmostEqual(load.update(OUTSIDE_SMOOTH_S, 12.0) or 0.0, 2.0 + 10.0 * (1 - 1 / 2.718281828), places=5)
        steps = OutsideLoad()  # as many samples as one likes in the same time: the same
        steps.update(0.0, 2.0)
        for i in range(1, 61):
            got = steps.update(i * OUTSIDE_SMOOTH_S / 60, 12.0)
        self.assertAlmostEqual(got or 0.0, 2.0 + 10.0 * (1 - 1 / 2.718281828), places=5)
        self.assertIsNone(load.update(70.0, None))
        self.assertEqual(load.update(80.0, 1.0), 1.0)  # anew
        self.assertEqual(load.update(80.0, -3.0), 1.0)  # no time passed

    def test_config(self) -> None:
        self.assertFalse(_merge_queue_cfg("q", {"worker": {}}).worker.dynamic_cores)
        got = _merge_queue_cfg("q", {"worker": {"dynamic_cores": True, "dynamic_cores_floor": 6}}).worker
        self.assertEqual((got.dynamic_cores, got.dynamic_cores_floor), (True, 6.0))
        for bad in ({"dynamic_cores": 1}, {"dynamic_cores_floor": 0}, {"dynamic_cores_floor": "4"}, {"dynamic_cores_floor": True}):
            with self.subTest(bad), self.assertRaises(ValueError):
                _merge_queue_cfg("q", {"worker": bad})

    def test_busy_share_is_of_the_cpus_this_process_may_run_on(self) -> None:
        def stat(*busy: int) -> str:  # one line per CPU: `busy` user ticks, 1000 in all
            lines = [f"cpu{i} {b} 0 0 {1000 - b} 0 0 0 0" for i, b in enumerate(busy)]
            return "\n".join([f"cpu  {sum(busy)} 0 0 {1000 * len(busy) - sum(busy)} 0 0 0 0", *lines, "procs_running 1"])

        with mock.patch.object(platform_metrics.sys, "platform", "linux"):
            for own, want in (({0, 1}, {0, 1}), ({1, 2, 3}, {1, 2}), ({7}, {None}), (None, {0, 1, 2})):
                with self.subTest(own=own), mock.patch.object(platform_metrics, "_own_cpus", return_value=own), \
                        mock.patch.object(platform_metrics.Path, "read_text", return_value=stat(900, 100, 500)):
                    per_cpu, runq = platform_metrics._linux_proc_stat()
                    self.assertEqual((set(per_cpu), runq), (want, 1))

    def test_the_machines_cores_are_those_proc_stat_lists(self) -> None:
        stat = "cpu  1 2 3 4\ncpu0 1 2 3 4\ncpu1 1 2 3 4\nintr 5\nprocs_running 1\n"
        with mock.patch.object(platform_metrics.sys, "platform", "linux"):
            with mock.patch("builtins.open", mock.mock_open(read_data=stat)), \
                    mock.patch.object(platform_metrics, "_own_cpus", return_value=None):
                self.assertEqual(platform_metrics.shared_host_cores(), 2)
            with mock.patch("builtins.open", mock.mock_open(read_data=stat)), \
                    mock.patch.object(platform_metrics, "_own_cpus", return_value={1}):
                self.assertEqual(platform_metrics.shared_host_cores(), 1)
            with mock.patch("builtins.open", side_effect=PermissionError):
                self.assertIsNone(platform_metrics.shared_host_cores())
        with mock.patch.object(platform_metrics.sys, "platform", "darwin"):
            self.assertIsNone(platform_metrics.shared_host_cores())


if __name__ == "__main__":
    unittest.main()
