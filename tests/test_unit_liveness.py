"""A worker shows a unit alive while its runner runs, after the unit's processes have ended: the
runner returns the shard's result and writes the receipt only after the command (under its
checkout's lock, behind the job's other shards), and a unit shown dead then was given up as lost
by the dispatcher and forgotten by the worker (#6307)."""

from __future__ import annotations

import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import CgroupV2Backend
from dasteam.platform.metrics import HostMetrics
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

    def test_unit_without_processes_runs_on_until_its_runner_ends(self) -> None:
        qdir = self.root / "cg" / "dasteam" / "work" / "q-w-w1"
        qdir.mkdir(parents=True)
        (qdir / "cpu.stat").write_text("usage_usec 0\n")
        worker = QueueWorker(self.store, worker_config(self.cfg), name="w1", queue_name="q", qcfg_override=self.qcfg,
                             containment=CgroupV2Backend(qdir), work_home=self.root / "w1",
                             checkouts_dir=self.root / "w1" / "checkouts")
        real_popen = subprocess.Popen

        def runner(*_args: Any, **kwargs: Any) -> subprocess.Popen[Any]:
            # A runner past its command: the unit's cgroup holds no process, the runner still runs.
            p = real_popen(["sleep", "120"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, pass_fds=kwargs.get("pass_fds", ()))
            self.runners.append(p)
            return p

        spec = {"token": "tok", "job_id": "j1", "shard_id": "s", "cmd": ["true"], "cwd": str(self.root), "env": {},
                "tree": "host", "source": {"project": "p", "commit": "0" * 40, "tree": "1" * 40, "root": str(self.root)}}
        t0 = time.time()
        with mock.patch("dasteam.queue.worker.subprocess.Popen", side_effect=runner):
            worker._spawn_attempt(spec, t0)

        def tick_at(dt: float) -> dict[str, Any]:
            with mock.patch.object(worker.sampler, "sample", return_value=_METRICS), \
                    mock.patch("dasteam.queue.worker.now_ts", return_value=t0 + dt):
                return worker.tick()

        # Past the 15 s after which a worker forgets a unit that is gone: the runner still runs.
        for dt in (1.0, 20.0):
            self.assertTrue(tick_at(dt)["units"]["tok"]["alive"], dt)
        [proc] = self.runners
        proc.kill()  # the runner ends without a receipt: the unit is gone
        proc.wait()
        self.assertFalse(tick_at(21.0)["units"]["tok"]["alive"])
        self.assertNotIn("tok", tick_at(40.0)["units"])


if __name__ == "__main__":
    unittest.main()
