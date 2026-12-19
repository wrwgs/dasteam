"""The queue keeps its cgroup limits: the dispatcher and each worker read them every tick and
write back one that something outside the queue changed (`ContainmentBackend.restore_limits`).

Every cgroup here is a directory in the test's own temporary directory, and every store and log
is under its own temporary home: nothing reaches the machine's cgroups or a live queue.
"""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

from dasteam.config import DasteamConfig, QueueConfig
from dasteam.platform.containment import CGROUP_MOUNT, GIB, CgroupV2Backend
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from test_git_source import worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # nothing here may detect, or move this process into, a real cgroup

LIMITS = ("cpu.max", "memory.max", "memory.high")
# The configured limits: 22 cores, 30 GiB with `memory.high` 2 GiB below.
SET = {"cpu.max": "2200000 100000", "memory.max": str(int(30 * GIB)), "memory.high": str(int(28 * GIB))}


class TestQueueKeepsItsCgroupLimits(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name).resolve()
        self.home = root / "home"
        self.cfg = DasteamConfig(home=self.home, allow_unsafe_fs=True, queues={"testq": QueueConfig(name="testq")})
        self.stores: list[LocalStore] = []

    def tearDown(self) -> None:
        for store in self.stores:
            store.close()
        self.tmp.cleanup()

    def _cgroup(self, name: str) -> CgroupV2Backend:
        """A queue cgroup in the test's temporary directory, with the configured limits set."""
        qdir = Path(self.tmp.name).resolve() / "cgroup" / "dasteam" / "work" / name
        qdir.mkdir(parents=True)
        self.assertFalse(qdir.is_relative_to(CGROUP_MOUNT), qdir)
        backend = CgroupV2Backend(qdir)
        backend.set_mem_limit(30.0, high_margin_gib=2.0)
        backend.set_cpu_limit(22.0)
        self.assertEqual(self._limits(backend), SET)
        return backend

    @staticmethod
    def _limits(backend: CgroupV2Backend) -> dict[str, str]:
        return {n: (backend.root / n).read_text(encoding="utf-8") for n in LIMITS}

    def _store(self) -> LocalStore:
        store = LocalStore(self.cfg)
        self.stores.append(store)
        return store

    def _events(self) -> list[dict[str, object]]:
        log = self.cfg.logs_dir / "queue-testq.jsonl"
        lines = log.read_text(encoding="utf-8").splitlines() if log.is_file() else []
        return [{k: v for k, v in e.items() if k != "t"} for e in map(json.loads, lines) if e["ev"] == "limits_restored"]

    def test_nothing_is_written_while_the_limits_hold(self) -> None:
        backend = self._cgroup("testq")
        with mock.patch.object(Path, "write_text") as write:
            self.assertEqual(backend.restore_limits(), [])
        write.assert_not_called()
        self.assertEqual(self._limits(backend), SET)

    def test_dispatcher_restores_a_changed_limit_at_its_next_tick(self) -> None:
        backend = self._cgroup("testq")
        disp = Dispatcher(self._store(), self.cfg, queue_name="testq", containment=backend)
        disp._acquire_lock()
        try:
            for n in LIMITS:  # unchanged files are not written: their times stay
                os.utime(backend.root / n, ns=(1_000_000_000, 1_000_000_000))
            disp.tick()
            self.assertEqual({n: (backend.root / n).stat().st_mtime_ns for n in LIMITS},
                             dict.fromkeys(LIMITS, 1_000_000_000))
            self.assertEqual(self._events(), [])
            # What a process outside the queue did to the live queue's cgroup.
            (backend.root / "cpu.max").write_text("max 100000", encoding="utf-8")
            (backend.root / "memory.high").write_text("max", encoding="utf-8")
            err = io.StringIO()
            with redirect_stderr(err):
                disp.tick()
            self.assertEqual(self._limits(backend), SET)
            self.assertEqual(self._events(), [
                {"ev": "limits_restored", "file": "memory.high", "old": "max", "new": SET["memory.high"]},
                {"ev": "limits_restored", "file": "cpu.max", "old": "max 100000", "new": SET["cpu.max"]},
            ])
            self.assertEqual(sum("restored to" in ln for ln in err.getvalue().splitlines()), 2, err.getvalue())
            disp.tick()
            self.assertEqual(len(self._events()), 2)
        finally:
            disp._release_lock()

    def test_worker_restores_a_changed_limit_and_the_dispatcher_logs_it_once(self) -> None:
        dbackend, wbackend = self._cgroup("testq"), self._cgroup("testq-w-w1")
        disp = Dispatcher(self._store(), self.cfg, queue_name="testq", containment=dbackend)
        worker = QueueWorker(self._store(), worker_config(self.cfg), name="w1", queue_name="testq",
                             qcfg_override=QueueConfig(name="testq"), containment=wbackend, work_home=self.home, checkouts_dir=self.home / "checkouts")
        disp._acquire_lock()
        try:
            self.assertEqual(worker.tick()["limits_restored"], {})
            (wbackend.root / "cpu.max").write_text("max 100000", encoding="utf-8")
            with redirect_stderr(io.StringIO()):
                restored = worker.tick()["limits_restored"]
            self.assertEqual(self._limits(wbackend), SET)
            self.assertEqual(list(restored.values()), [{"file": "cpu.max", "old": "max 100000", "new": SET["cpu.max"]}])
            disp.tick()
            want = [{"ev": "limits_restored", "worker": "w1", "file": "cpu.max", "old": "max 100000", "new": SET["cpu.max"]}]
            self.assertEqual(self._events(), want)
            cmd = disp.store.get_queue_meta(queue_name="testq", key="worker:w1:cmd")
            self.assertEqual(cmd["ack_limits"], list(restored))
            disp.tick()  # the worker has not yet seen the acknowledgement: logged once all the same
            self.assertEqual(self._events(), want)
            self.assertEqual(worker.tick()["limits_restored"], {})
            disp.tick()
            self.assertEqual(self._events(), want)
            self.assertEqual(disp.store.get_queue_meta(queue_name="testq", key="worker:w1:cmd")["ack_limits"], [])
        finally:
            disp._release_lock()


if __name__ == "__main__":
    unittest.main()
