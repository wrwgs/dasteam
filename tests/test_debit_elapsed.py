# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A tick debits each running shard the time since the previous tick, not a fixed 5 s: a bell (a
receipt, a submit) brings ticks 0.3 s apart, and a shard running then is charged what it ran. A gap
is debited at most twice the interval. The dispatcher's own ticks run here at a stated clock,
against a worker whose state is written before each."""

from __future__ import annotations

import os
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore
from dasteam.util import StoreBusy
from test_host_waits import WS, _spec

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

T0 = 1_800_000_000.0
SOURCE = {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS, "writes": {"a": []}}


class _Ticks(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.now = T0
        patched = mock.patch.object(time, "time", lambda: self.now)
        patched.start()
        self.addCleanup(patched.stop)
        cfg = load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True)
        cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.store = LocalStore(cfg)
        self.addCleanup(self.store.close)
        self.disp = Dispatcher(self.store, cfg, queue_name="q")
        self.disp._sync_worker_events = lambda workers: None  # no worker daemon to reach
        self.units: dict[str, Any] = {}  # what the worker runs, by token
        self.used: list[dict[str, float]] = []  # the use by submitter in the accounts, each time they are stored
        store_meta = self.store.set_queue_meta

        def set_meta(queue_name: str, key: str, value: Any) -> None:
            store_meta(queue_name, key, value)
            if key == "accounts":
                self.used.append({})
                for e in value["entries"]:
                    self.used[-1][e["who"]] = self.used[-1].get(e["who"], 0.0) + e["s"]
        stored = mock.patch.object(self.store, "set_queue_meta", set_meta)
        stored.start()
        self.addCleanup(stored.stop)

    def submit(self, who: str) -> str:
        return self.store.submit_job(queue_name="q", who=who, team="default", prio="medium",
                                     manifest={"workspace": WS, "source": SOURCE, "shards": [_spec("a")]})["id"]

    def run_shard(self, who: str) -> str:
        """A job of `who` whose one shard has run on the worker for a minute; its id."""
        job = self.submit(who)
        self.store.update_job_state(job_id=job, state="running", started_at=self.now - 60.0, shards=[
            {"shard_id": "a", "state": "running", "attempts": 1, "attempt_host": "remote:w1",
             "attempt_token": f"tok-{who}", "started_at": self.now - 60.0, "tree": "host"}])
        self.units[f"tok-{who}"] = {"alive": True, "pid": 11, "pgid": 11, "mem_gib": 0.1, "cpu_s": 1.0,
                                    "cpu_used_s": 1.0, "ema_cores": 1.0, "meas_cores": 1.0}
        return job

    def end_shard(self, who: str, job: str) -> None:
        del self.units[f"tok-{who}"]
        self.store.update_job_state(job_id=job, state="done", ended_at=self.now, shards=[
            {"shard_id": "a", "state": "done", "exit_code": 0, "ended_at": self.now}])

    def tick(self, after: float = 0.0) -> None:
        """One tick, `after` seconds after the last."""
        self.now += after
        self.store.set_queue_meta("q", worker_state_key("w1"), {
            "cpu_budget": 8.0, "avail_room_gib": 16.0, "checkouts": {"url": "http://x"}, "containment": "cgroupv2",
            "max_starts_per_tick": 1, "units": self.units, "receipts": {}})
        self.disp.tick()

    def debits(self) -> dict[str, list[float]]:
        """What each tick added to a submitter's use, in order."""
        got: dict[str, list[float]] = {}
        for before, after in zip([{}, *self.used], self.used):
            for who, s in after.items():
                if s != before.get(who, 0.0):
                    got.setdefault(who, []).append(round(s - before.get(who, 0.0), 6))
        return got


class TestDebit(_Ticks):
    def test_ticks_close_together_debit_the_time_between_them(self) -> None:
        self.run_shard("alice")
        self.run_shard("bob")
        for after in (0.0, 0.3, 0.3):
            self.tick(after)
        self.assertEqual(self.debits(), {"alice": [5.0, 0.3, 0.3], "bob": [5.0, 0.3, 0.3]})

    def test_a_long_gap_debits_at_most_two_intervals(self) -> None:
        self.run_shard("alice")
        for after in (0.0, 9.0, 25.0):  # each within the time a worker counts as online
            self.tick(after)
        self.assertEqual(self.debits(), {"alice": [5.0, 9.0, 10.0]})

    def test_steady_ticks_debit_the_interval(self) -> None:
        self.run_shard("alice")
        for after in (0.0, 5.0, 5.0, 5.0):
            self.tick(after)
        self.assertEqual(self.debits(), {"alice": [5.0] * 4})

    def test_a_tick_that_failed_leaves_its_time_to_the_next(self) -> None:
        self.run_shard("alice")
        self.tick()
        with mock.patch.object(self.disp, "_plan_and_start", side_effect=StoreBusy("busy")):
            with self.assertRaises(StoreBusy):
                self.tick(1.0)
        self.tick(2.0)
        self.assertEqual(self.debits(), {"alice": [5.0, 3.0]})

    def test_a_clock_set_back_debits_nothing(self) -> None:
        self.run_shard("alice")
        for after in (0.0, -2.0, 1.0):
            self.tick(after)
        self.assertEqual(self.debits(), {"alice": [5.0, 1.0]})

    def test_the_interval_is_the_one_served_with(self) -> None:
        self.run_shard("alice")
        self.store.set_queue_meta("q", worker_state_key("w1"), {"units": self.units, "receipts": {}})
        self.disp.serve(interval_s=2.0, once=True)
        self.tick(25.0)
        self.assertEqual(self.debits(), {"alice": [2.0, 4.0]})


class TestOrder(_Ticks):
    def test_a_shard_run_through_a_burst_of_ticks_does_not_put_its_submitter_behind(self) -> None:
        """Bob's shard runs for a minute of steady ticks, then Alice's for 9 s in which a bell brings
        30 ticks. Then both have a shard ready and one may start: Alice's, who used less."""
        bob = self.run_shard("bob")
        for k in range(12):
            self.tick(5.0 if k else 0.0)
        self.end_shard("bob", bob)
        alice = self.run_shard("alice")
        for _ in range(30):
            self.tick(0.3)
        self.end_shard("alice", alice)
        used = {who: round(sum(s), 6) for who, s in self.debits().items()}
        jobs = {who: self.submit(who) for who in ("bob", "alice")}
        self.tick(5.0)
        states = {who: self.store.get_job(j)["shards"][0]["state"] for who, j in jobs.items()}
        self.assertEqual(states, {"alice": "running", "bob": "ready"})
        self.assertEqual(used, {"bob": 60.0, "alice": 9.0})


if __name__ == "__main__":
    unittest.main()
