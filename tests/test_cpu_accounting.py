"""The queue's own CPU is measured over the host sample's interval, so shards that end between two
ticks are not booked as load beside the queue; `queue serve` ticks again soon after a shard ends."""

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

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import CgroupV2Backend, PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import MIN_REST_S, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.queue_cpu import QueueCpuMeter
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

    def test_cgroup_shard_that_ended_between_ticks_is_not_outside_load(self) -> None:
        qdir = self.root / "cg" / "dasteam" / "work" / "q"
        qdir.mkdir(parents=True)
        stat = qdir / "cpu.stat"
        stat.write_text("usage_usec 1000000\n")
        disp = Dispatcher(self.store, self.cfg, queue_name="q", containment=CgroupV2Backend(qdir))
        calls: list[float] = []

        def sample(_interval: float = 0.0) -> HostMetrics:
            t = time.monotonic()
            calls.append(t)
            if len(calls) == 1:
                return _metrics(0.0)
            # Between the samples a shard used 4 cores and ended: the host saw it, and so did the
            # queue's cgroup, while no shard of the queue runs now.
            used_s = 4.0 * (t - calls[0])
            stat.write_text(f"usage_usec {1000000 + int(used_s * 1e6)}\n")
            return _metrics(4.0 + 1.0)  # and one core of load beside the queue

        with mock.patch.object(disp.sampler, "sample", side_effect=sample), _meter_at_host_samples(disp, calls):
            disp.tick()
            time.sleep(0.2)
            disp.tick()
        tick = _last_tick(disp)
        self.assertAlmostEqual(tick["queue_busy"], 4.0, delta=0.1)
        self.assertAlmostEqual(tick["outside_busy"], 1.0, delta=0.1)
        self.assertAlmostEqual(tick["cpu_budget"], CORES - 1.0, delta=0.1)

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

    def test_posix_shard_that_ended_between_ticks_is_not_outside_load(self) -> None:
        ws = self.root / "ws"
        ws.mkdir()
        burn = "import time\nt = time.process_time()\nwhile time.process_time() - t < 0.3: pass\n"
        shard = {"id": "s", "kind": "task", "cmd": [sys.executable, "-c", burn], "cores": 1, "expected_s": 1.0, "after": []}
        m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=self.qcfg)
        self.store.submit_job(job_id="j", queue_name="q", who="Alice", team="default", prio="medium", label="burn",
                              manifest=m)
        disp = Dispatcher(self.store, self.cfg, queue_name="q", containment=PosixPgidBackend())
        receipt = disp._attempt_paths("j", "s", 1)[2]
        calls: list[float] = []

        def sample(_interval: float = 0.0) -> HostMetrics:
            t = time.monotonic()
            calls.append(t)
            if len(calls) == 1:
                return _metrics(0.0)
            # The shard ran and ended since: the host saw exactly its CPU over the interval.
            cpu_s = json.loads(receipt.read_text())["cpu_s"]
            return _metrics(cpu_s / (t - calls[0]))

        disp._acquire_lock()
        try:
            with mock.patch.object(disp.sampler, "sample", side_effect=sample), _meter_at_host_samples(disp, calls):
                disp.tick()  # starts the shard
                for _ in range(100):
                    if receipt.is_file():
                        break
                    time.sleep(0.05)
                disp.tick()  # finds its receipt: it was never seen running
        finally:
            disp._release_lock()
        self.assertEqual(self.store.get_job("j")["state"], "done")
        tick = _last_tick(disp)
        self.assertGreater(tick["queue_busy"], 0.0)
        self.assertLess(tick["outside_busy"], 0.05)


class TestRestBetweenTicks(unittest.TestCase):
    def test_rest_ends_soon_after_a_shard_ends(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["q"] = qcfg
            shard = {"id": "s", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(0.5)"],
                     "cores": 1, "expected_s": 1.0, "after": []}
            m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=qcfg)
            store = LocalStore(cfg)
            store.submit_job(job_id="j", queue_name="q", who="Alice", team="default", prio="medium", label="nap",
                             manifest=m)
            disp = Dispatcher(store, cfg, queue_name="q", containment=PosixPgidBackend())
            receipt = disp._attempt_paths("j", "s", 1)[2]
            disp._acquire_lock()
            try:
                t0 = time.monotonic()
                disp._rest(0.6)  # nothing runs: the whole interval
                self.assertGreaterEqual(time.monotonic() - t0, 0.6)
                disp.tick()  # starts the shard
                self.assertEqual(len(disp._runner_procs), 1)
                t0 = time.monotonic()
                disp._rest(30.0)
                rested = time.monotonic() - t0
                self.assertTrue(receipt.is_file())
                self.assertGreaterEqual(rested, MIN_REST_S)
                self.assertLess(rested, 10.0)
                disp.tick()
                self.assertEqual(store.get_job("j")["state"], "done")
                # its exit pipe is closed, and the runner reaped unless it was not quite gone yet
                self.assertTrue(all(fd is None for fd in disp._runner_procs.values()))
            finally:
                disp._release_lock()
                store.close()


if __name__ == "__main__":
    unittest.main()
