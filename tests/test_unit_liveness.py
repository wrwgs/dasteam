# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A worker shows a unit alive while its runner runs, after the unit's processes have ended: the
runner returns the shard's result and writes the receipt only after the command (under its
checkout's lock, behind the job's other shards), and a unit shown dead then was given up as lost
by the dispatcher and forgotten by the worker (#6307). A worker restarted meanwhile knows the
runner by the pid and start time of its claim (#6312)."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import CgroupV2Backend
from dasteam.platform.metrics import HostMetrics
from dasteam.platform.process import started
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from test_git_source import worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # nothing here may move the test process into a real cgroup

_METRICS = HostMetrics(8, 8.0, 0.0, 100.0, 0, 64.0, 48.0, 16.0, 0.0, 0.0, 0.0, "normal", "b1", False)


class TestUnitRunsWhileItsRunnerDoes(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.qcfg = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.cfg.queues["q"] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.runners: list[subprocess.Popen[Any]] = []

    def tearDown(self) -> None:
        for p in self.runners:
            if p.poll() is None:
                p.kill()
                p.wait()
        self.store.close()
        self.tmp.cleanup()

    def worker(self) -> QueueWorker:
        qdir = self.root / "cg" / "dasteam" / "work" / "q-w-w1"
        if not qdir.is_dir():
            qdir.mkdir(parents=True)
            (qdir / "cpu.stat").write_text("usage_usec 0\n")
        return QueueWorker(self.store, worker_config(self.cfg), name="w1", queue_name="q", qcfg_override=self.qcfg,
                           containment=CgroupV2Backend(qdir), work_home=self.root / "w1",
                           checkouts_dir=self.root / "w1" / "checkouts")

    def spawn(self, worker: QueueWorker, t0: float) -> subprocess.Popen[Any]:
        """Start unit `tok` on `worker` with a runner past its command: the unit's cgroup holds no
        process, the runner still runs."""
        real_popen = subprocess.Popen

        def runner(*_args: Any, **kwargs: Any) -> subprocess.Popen[Any]:
            # A runner past its command: the unit's cgroup holds no process, the runner still runs.
            p = real_popen(["sleep", "120"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, pass_fds=kwargs.get("pass_fds", ()))
            self.runners.append(p)
            return p

        spec = {"token": "tok", "job_id": "j1", "shard_id": "s", "cmd": ["true"], "cwd": str(self.root), "env": {},
                "tree": "host", "source": {"project": "p", "commit": "0" * 40, "tree": "1" * 40, "root": str(self.root)}}
        with mock.patch("dasteam.queue.worker.subprocess.Popen", side_effect=runner):
            worker._spawn_attempt(spec, t0)
        [proc] = self.runners
        return proc

    @staticmethod
    def tick_at(worker: QueueWorker, t: float) -> dict[str, Any]:
        with mock.patch.object(worker.sampler, "sample", return_value=_METRICS), \
                mock.patch("dasteam.queue.worker.now_ts", return_value=t):
            return worker.tick()

    def test_unit_without_processes_runs_on_until_its_runner_ends(self) -> None:
        worker = self.worker()
        t0 = time.time()
        proc = self.spawn(worker, t0)
        # Past the 15 s after which a worker forgets a unit that is gone: the runner still runs.
        for dt in (1.0, 20.0):
            self.assertTrue(self.tick_at(worker, t0 + dt)["units"]["tok"]["alive"], dt)
        proc.kill()  # the runner ends without a receipt: the unit is gone
        proc.wait()
        self.assertFalse(self.tick_at(worker, t0 + 21.0)["units"]["tok"]["alive"])
        self.assertNotIn("tok", self.tick_at(worker, t0 + 40.0)["units"])

    def restarted(self, mark: Callable[[int], str | None], *, runner_ended: bool = False
                  ) -> tuple[QueueWorker, subprocess.Popen[Any], float]:
        """Unit `tok` started by one worker, its runner past its command, and a second worker that
        takes it over on a restart. The runner's claim is older than the minute a fresh claim is
        kept for and names it by pid and `mark(pid)`; with `runner_ended` it ends before the
        restart."""
        first = self.worker()
        t0 = time.time()
        proc = self.spawn(first, t0)
        claim_p = Path(first._units["tok"]["claim_path"])
        claim_p.parent.mkdir(parents=True, exist_ok=True)
        claim_p.write_text(json.dumps({"token": "tok", "runner_pid": proc.pid, "runner_started": mark(proc.pid),
                                       "child_pid": None, "pgid": None, "started_at": t0}))
        os.utime(claim_p, (t0 - 120.0, t0 - 120.0))
        if runner_ended:
            proc.kill()
            proc.wait()
        second = self.worker()
        second._rehydrate_existing()
        return second, proc, t0

    def test_restarted_worker_runs_a_unit_while_the_runner_its_claim_names_runs(self) -> None:
        worker, proc, t0 = self.restarted(started)
        for dt in (1.0, 20.0):
            self.assertTrue(self.tick_at(worker, t0 + dt)["units"]["tok"]["alive"], dt)
        proc.kill()  # the runner ends without a receipt: the unit is gone
        proc.wait()
        self.assertFalse(self.tick_at(worker, t0 + 21.0)["units"]["tok"]["alive"])
        self.assertNotIn("tok", self.tick_at(worker, t0 + 40.0)["units"])

    def test_restarted_worker_does_not_take_another_process_for_the_runner(self) -> None:
        # The claim's pid now names a process that started at another time: one the pid was given to.
        worker, _proc, t0 = self.restarted(lambda pid: f"{started(pid)}0")
        self.assertNotIn("tok", self.tick_at(worker, t0 + 1.0)["units"])

    def test_restarted_worker_drops_a_unit_whose_runner_ended(self) -> None:
        worker, _proc, t0 = self.restarted(started, runner_ended=True)
        self.assertNotIn("tok", self.tick_at(worker, t0 + 1.0)["units"])

    def test_process_start_names_one_process(self) -> None:
        proc = subprocess.Popen(["sleep", "120"], stdin=subprocess.DEVNULL)
        self.runners.append(proc)
        mark = started(proc.pid)
        self.assertIsNotNone(mark)
        self.assertEqual(mark, started(proc.pid))
        self.assertNotEqual(mark, started(os.getpid()))
        proc.kill()
        proc.wait()
        self.assertIsNone(started(proc.pid))

if __name__ == "__main__":
    unittest.main()
