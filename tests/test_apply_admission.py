# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The admission of apply rows (docs/scheduling.md, "CPU budget"): one counts `APPLY_CORES`, waits
for no core or CPU throttling, and at most `APPLIES_PER_HOST` run on a host at once; memory, write
locks, and memory reclaim, swapping and preemption backpressure hold it as any shard."""

from __future__ import annotations

import unittest
from dataclasses import replace
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import (
    APPLIES_PER_HOST, APPLY_CORES, APPLY_KEY, Accounts, History, PlanResult, RunningShardView, WorkerView, apply_id, plan,
)
from test_shard_placement import NOW, WS, _job, _running, _spec, _view

HOST = "h1"


def _history() -> History:
    """Applies as they measure: most of a core for a fraction of a second."""
    return History([{"key_exact": APPLY_KEY, "key_family": APPLY_KEY, "anon_gib": 0.03, "mean_gib": 0.01, "mean_cores": 0.7,
                     "wall_s": 0.4, "exit_code": 0, "cpu_contended": 0, "recorded_at": NOW - 100.0 + i} for i in range(20)])


def _writer_job(jid: str, writers: dict[str, str], *, ready_at: float = NOW - 1.0) -> dict[str, Any]:
    """A job whose `writers` (shard: the path it writes) are done, each with its apply row ready."""
    job = _job(jid, [_spec(w, writes=[f"{WS}/{path}"]) for w, path in writers.items()],
               {w: "done" for w in writers}, running=True)
    job["shards"] += [{"shard_id": apply_id(w, HOST), "instance_of": w, "state": "ready", "ready_at": ready_at}
                      for w in writers]
    return job


def _apply_running(i: int) -> RunningShardView:
    return replace(_running(HOST, 1, ends_in_s=5.0, cores=APPLY_CORES)[0], job_id=f"old{i}", shard_id=apply_id("W", HOST))


def _tick(jobs: list[dict[str, Any]], worker: WorkerView) -> PlanResult:
    return plan(jobs=jobs, running=worker.running, accounts=Accounts(), history=_history(),
                cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=[worker])


class ApplyAdmissionTest(unittest.TestCase):
    def full(self, **kw: Any) -> WorkerView:
        """A host whose CPU budget is used up."""
        return _view(HOST, 4.0, _running(HOST, 4, ends_in_s=600.0), **kw)

    def test_an_apply_starts_on_a_full_host_and_a_task_waits(self) -> None:
        res = _tick([_writer_job("a", {"W": "out"}), _job("t", [_spec("T")])], self.full())
        self.assertEqual([(c.job_id, c.shard_id, c.tree) for c in res.starts], [("a", apply_id("W", HOST), "home")])
        self.assertEqual(res.blocked_reasons[("t", "T")], "cpu")

    def test_it_counts_its_real_need_whatever_its_runs_measured(self) -> None:
        for factor in (0.0, 2.0):  # without and with a CPU limit per shard on the host
            with self.subTest(factor=factor):
                res = _tick([_writer_job("a", {"W": "out"})], self.full(shard_cpu_cap_factor=factor))
                start = res.starts[0]
                self.assertEqual(start.need_cores, APPLY_CORES)
                assert start.est is not None
                self.assertEqual((start.est.cores, start.est.over_cores), (APPLY_CORES, False))

    def test_a_host_runs_so_many_applies_at_once(self) -> None:
        jobs = [_writer_job(f"a{i}", {"W": "out"}) for i in range(APPLIES_PER_HOST + 3)]
        res = _tick(jobs, self.full())
        self.assertEqual(len(res.starts), APPLIES_PER_HOST)
        self.assertEqual(sorted(res.blocked_reasons.values()), ["applies"] * 3)
        running = [_apply_running(i) for i in range(APPLIES_PER_HOST - 1)]
        res = _tick(jobs, _view(HOST, 4.0, running))
        self.assertEqual(len(res.starts), 1)

    def test_other_shards_start_beside_the_most_applies(self) -> None:
        running = [_apply_running(i) for i in range(APPLIES_PER_HOST)]
        res = _tick([_writer_job("a", {"W": "out"}), _job("t", [_spec("T1"), _spec("T2"), _spec("T3")])],
                    _view(HOST, 4.0, running))
        self.assertEqual({c.shard_id for c in res.starts}, {"T1", "T2", "T3"})
        self.assertEqual(res.blocked_reasons, {("a", apply_id("W", HOST)): "applies"})

    def test_memory_and_non_throttle_backpressure_still_hold_it(self) -> None:
        for kw, why in (({"avail_room_gib": 0.1}, "mem"), ({"backpressure": "reclaim"}, "reclaim"),
                        ({"backpressure": "swap_out"}, "swap_out"), ({"backpressure": "preempted"}, "preempted")):
            with self.subTest(why=why):
                res = _tick([_writer_job("a", {"W": "out"})], self.full(**kw))
                self.assertEqual(res.starts, [])
                self.assertEqual(res.blocked_reasons[("a", apply_id("W", HOST))], why)

    def test_cpu_throttling_does_not_hold_it(self) -> None:
        res = _tick([_writer_job("a", {"W": "out"}), _job("t", [_spec("T")])],
                    self.full(backpressure="cpu_throttled"))
        self.assertEqual([(c.job_id, c.shard_id, c.tree) for c in res.starts], [("a", apply_id("W", HOST), "home")])
        self.assertEqual(res.blocked_reasons[("t", "T")], "cpu_throttled")

    def test_applies_to_one_path_of_a_workspace_run_one_after_the_other(self) -> None:
        res = _tick([_writer_job("a", {"V": "out", "W": "out/sub", "X": "other"})], self.full())
        self.assertEqual(len(res.starts), 2)
        self.assertEqual(list(res.blocked_reasons.values()), ["writes"])

    def test_cores_held_for_an_older_shard_do_not_hold_it(self) -> None:
        old = _job("old", [_spec("T", cores=4)])
        old["shards"][0]["ready_at"] = NOW - 10_000.0
        # The running shard is past its time, so the hold's shadow is short and no backfill passes it.
        worker = _view(HOST, 4.0, _running(HOST, 1, ends_in_s=-9.9))
        res = _tick([old, _writer_job("a", {"W": "out"}), _job("t", [_spec("S")])], worker)
        self.assertEqual(res.aged_hold_for, ("old", "T"))
        self.assertEqual([c.job_id for c in res.starts], ["a"])
        self.assertEqual(res.blocked_reasons[("t", "S")], "aged-hold")


if __name__ == "__main__":
    unittest.main()
