"""`[machine] only = [<capability>...]`: the machine's worker publishes it, and the plan places on
that machine only the shards that require one of those capabilities, and the builds such a shard
needs there. A shard that requires none of them never goes there; when that machine is the only
one with room for it, its wait reason says so."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any

from cluster import Cluster
from dasteam.config import QueueConfig, load_config
from dasteam.queue.blocked import describe
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore
from test_git_source import worker_config
from test_job_placement import BUILD_JOB, NO_BUILD_JOB, PASS, QUEUE, _Blocked
from test_requires import FakeCapWorker, _CapCase

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


class FakeOnlyWorker(FakeCapWorker):
    """The fake worker of `test_requires`, which also publishes its machine's `only`."""

    def __init__(self, *a: Any, only: list[str], **kw: Any) -> None:
        super().__init__(*a, **kw)
        self.only = only

    def tick(self) -> None:
        super().tick()
        state = self.store.get_queue_meta(QUEUE, worker_state_key(self.name))
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), {**state, "only": self.only})


class _OnlyCase(_Blocked, _CapCase):
    """The coordinator (1 core) and mac2 (8 cores), which has `mac` and takes only shards that
    require it. Without `only`, a job of width 2 goes to mac2 (`TestOnlyTheCoordinatorHasIt`)."""

    def setUp(self) -> None:
        super().setUp()
        self.cfg.capabilities = {"mac": "exit 0"}
        self.c.restart()
        self.home = FakeCapWorker(self.store, self.c.coordinator, has=set())
        self.worker = FakeOnlyWorker(self.store, "mac2", cpu_budget=self.mac2_cores, has={"mac"}, only=["mac"])
        self.rounds(1)


class TestOnlyMachine(_OnlyCase):
    def test_a_job_requiring_nothing_never_goes_there(self) -> None:
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], self.worker.started), ("done", []))
        self.assertEqual(list(self.placed("j", "B")["finish_s"]), [self.c.coordinator])  # mac2 is not weighed

    def test_a_job_mixing_both_kinds(self) -> None:
        """Only T2 requires mac: B and T1 run on the coordinator, T2 on mac2 after B has run there
        too (`B@mac2`, a build a shard placed there needs)."""
        self.submit("j", self.requiring(BUILD_JOB, T2=["mac"]))
        job = self.ticks("j")
        rows = self.rows(job)
        self.assertEqual((job["state"], sorted(self.worker.started)), ("done", ["B@mac2", "T2"]))
        self.assertEqual((self.on_mac2(rows["B"]), self.on_mac2(rows["T1"]), self.on_mac2(rows["T2"])),
                         (False, False, True))

    def test_the_wait_reason_names_the_only_machine_with_room(self) -> None:
        self.blocker(cores=1, expected_s=600)  # the coordinator's one core is busy
        self.submit("j", NO_BUILD_JOB[:1])
        self.rounds(2)
        row = self.rows(self.store.get_job("j"))["t1"]
        self.assertEqual((row["state"], row["blocked_why"]), ("ready", "only:mac2:mac"))
        self.assertEqual(describe("only:mac2:mac")[1], "mac2, which has room, takes only shards that require mac")
        self.worker.script["F"] = [(10**6, {})]  # mac2 full too: the wait is the coordinator's CPU
        self.submit("f", [{"id": "F", "cmd": PASS, "cores": 8, "expected_s": 30, "after": [], "requires": ["mac"]}],
                    cores_budget=16)
        self.until(lambda: self.rows(self.store.get_job("f"))["F"]["state"] == "running")
        self.rounds(1)
        self.assertEqual(self.rows(self.store.get_job("j"))["t1"]["blocked_why"], "cpu")
        self.release()
        job = self.ticks("j")
        self.assertEqual((job["state"], self.on_mac2(self.rows(job)["t1"])), ("done", False))

    def test_queue_workers_shows_it(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli(["--home", str(self.root / "home"), "workers"]), 0)
        line = next(ln for ln in out.getvalue().splitlines() if ln.startswith("mac2"))
        self.assertIn(" only=mac", line)


class TestWorker(unittest.TestCase):
    def test_the_worker_publishes_its_machines_only(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            root = Path(os.path.realpath(d))
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            cfg.queues[QUEUE] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5)
            store = LocalStore(cfg)
            try:
                with Cluster(store, cfg, root, coordinator=False) as c:
                    wcfg = worker_config(cfg, root / "git")
                    c.add_worker("mac2", cfg=dataclasses.replace(wcfg, machine=dataclasses.replace(wcfg.machine,
                                                                                                    only=["mac"])))
                    c.tick_workers()
                    self.assertEqual(store.get_queue_meta(QUEUE, worker_state_key("mac2"))["only"], ["mac"])
            finally:
                store.close()


class TestConfig(unittest.TestCase):
    def test_only_is_a_list_of_names(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            (home / "config.toml").write_text('[machine]\nonly = ["mac", "gpu", "mac"]\n', encoding="utf-8")
            self.assertEqual(load_config(home=home, allow_unsafe_fs=True).machine.only, ["gpu", "mac"])
            (home / "config.toml").write_text('[machine]\nonly = "mac"\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "machine.only must be a list of capability names"):
                load_config(home=home, allow_unsafe_fs=True)
            (home / "config.toml").write_text("", encoding="utf-8")
            self.assertEqual(load_config(home=home, allow_unsafe_fs=True).machine.only, [])


if __name__ == "__main__":
    unittest.main()
