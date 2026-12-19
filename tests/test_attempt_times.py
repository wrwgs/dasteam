"""Each event that consumes an attempt's receipt (`end`, and `kill`, `preempt`, `tree_unusable`
where one does) logs `times`: when the runner saw the command exit, ended its reap and wrote the
receipt; on a worker, when the worker read the receipt and first published it; and when the
dispatcher took it (docs/queue.md, "Attempt times")."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue.manifest import single_shard_manifest, validate_manifest
from dasteam.queue.worker import QueueWorker, worker_state_key
from dasteam.store.db import LocalStore
from cluster import BUSY, Cluster
from test_git_source import submit_commit, worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

WORKER_START_KEYS = ["worker_received_at", "worker_launch_at"]
RUNNER_KEYS = ["runner_start_at", "exec_at", "exit_at", "reap_end_at", "receipt_at"]


class _Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.git_root = self.root / "git"
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4)
        self.cfg.queues["default"] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.root)

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        self.tmp.cleanup()

    def submit(self, job_id: str) -> None:
        m, _ = validate_manifest(
            single_shard_manifest(cmd=[sys.executable, "-c", "pass"], cwd=str(self.ws), cores=1, mem_gib=0.5,
                                  no_writes=True, after=[]),
            base_dir=self.ws, queue_cfg=self.qcfg)
        submit_commit(self.store, self.git_root, m, job_id=job_id, queue_name="default", who="alice", team="default",
                      prio="medium", label=job_id)

    def assert_ordered(self, times: dict[str, float], keys: list[str]) -> None:
        self.assertEqual(sorted(times), sorted(keys))
        values = [times[k] for k in keys]
        self.assertEqual(values, sorted(values), times)


class TestLocalAttemptTimes(_Case):
    def test_end_event_carries_runner_and_dispatcher_times(self) -> None:
        self.submit("j")
        self.c.tick()  # starts it
        self.c.settle("j")
        self.c.tick()  # takes its receipt
        self.assertEqual(self.store.get_job("j")["state"], "done")
        (end,) = self.c.events("end")
        (start,) = self.c.events("start")
        times = end["times"]
        # Its own host's clock: the runner's times follow the start, the dispatcher's the tick.
        self.assert_ordered(times, [*RUNNER_KEYS, "dispatcher_at"])
        self.assertLessEqual(start["t"], times["exit_at"])
        self.assertLessEqual(end["t"], times["dispatcher_at"])


class TestRemoteAttemptTimes(_Case):
    def test_end_event_carries_runner_worker_and_dispatcher_times(self) -> None:
        worker = self.c.add_worker("mac2", cfg=worker_config(self.cfg, self.git_root))
        self.c.load[self.c.coordinator] = BUSY  # the shard goes to mac2
        self.c.tick_workers()
        self.submit("j")
        self.c.tick()  # starts it
        deadline = time.time() + 30.0
        published: dict[str, Any] = {}
        while not published:
            self.assertLess(time.time(), deadline, "the shard did not end on mac2")
            time.sleep(0.05)
            self.c.tick_workers()
            published = (self.store.get_queue_meta("default", worker_state_key("mac2")) or {}).get("receipts") or {}
        first = dict(next(iter(published.values()))["times"])
        self.c.tick_workers()  # published again before the dispatcher acknowledges it: the first stays
        again = self.store.get_queue_meta("default", worker_state_key("mac2"))["receipts"]
        self.assertEqual(next(iter(again.values()))["times"], first)
        with mock.patch.object(worker, "tick"):  # the dispatcher alone: it takes the receipt
            self.c.tick()
        self.assertEqual(self.store.get_job("j")["state"], "done")
        (end,) = self.c.events("end")
        self.assertEqual(end["worker"], "mac2")
        # One clock in this test; across hosts the clocks differ by their skew.
        self.assert_ordered(end["times"], [*WORKER_START_KEYS, *RUNNER_KEYS, "worker_read_at", "worker_publish_at", "dispatcher_at"])
        self.assertEqual({k: end["times"][k] for k in first}, first)


class TestWorkerRunnerWake(unittest.TestCase):
    def test_runner_exit_wakes_a_long_rest(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, worker_config(cfg), name="mac2", queue_name="default", qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                                 containment=PosixPgidBackend(), work_home=Path(td) / "w", checkouts_dir=Path(td) / "w" / "checkouts")
            read_fd, write_fd = os.pipe()
            proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(0.1)"],
                                    pass_fds=(write_fd,), close_fds=True)
            os.close(write_fd)
            worker._runner_procs[proc] = read_fd
            try:
                start = time.monotonic()
                worker._rest(30.0)
                self.assertLess(time.monotonic() - start, 1.0)
                self.assertIsNone(worker._runner_procs[proc])
            finally:
                proc.wait(timeout=10.0)
                fd = worker._runner_procs.get(proc)
                if fd is not None:
                    os.close(fd)
                store.close()

    def test_command_event_wakes_a_long_rest(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, worker_config(cfg), name="mac2", queue_name="default", qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                                 containment=PosixPgidBackend(), work_home=Path(td) / "w", checkouts_dir=Path(td) / "w" / "checkouts")
            timer = threading.Timer(0.1, worker._wake_serve)
            timer.start()
            try:
                start = time.monotonic()
                worker._rest(30.0)
                self.assertLess(time.monotonic() - start, 1.0)
            finally:
                timer.join(timeout=2.0)
                store.close()


if __name__ == "__main__":
    unittest.main()
