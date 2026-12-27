# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A build's instance row starts on half its cores, rounded up, and counts with all of its own (docs/scheduling.md,
"CPU budget"). Over 15 hours 80 rows waited more than a minute for cores, 46 of them for a run of
less than 10 s, while every shard placed there waited for them. On one free core, as they first
started, those that did build ran longer by more than the wait they saved (#9233)."""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import dispatcher, scheduler
from dasteam.queue.scheduler import (Accounts, CandidateShard, History, PlanEstimate, PlanResult, RunningShardView,
                                     _MemLoad, instance_id, plan)
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore
from test_shard_placement import NOW, _job, _spec, _view

HOST = "h"
CORES = 16.0
ROW_CORES = 6
CFG = QueueConfig(max_starts_per_tick=0)


def _estimate(c: CandidateShard, _worker: str | None) -> PlanEstimate:
    return PlanEstimate(cores=float(c.spec["cores"]), expected_s=30.0, typical_gib=2.0, bound_gib=2.0, mean_gib=2.0)


def _run(name: str, cores: float, *, over: bool = False) -> RunningShardView:
    return RunningShardView(job_id="busy", shard_id=name, who="bob", team="default", prio="medium", writes=[], pools={},
                            bound_gib=1.0, mem_gib=1.0, counted_cores=cores, started_at=NOW - 100.0, expected_s=600.0,
                            worker=HOST, over_cores=over)


def _rows(*builds: str) -> dict[str, Any]:
    """A job whose builds were made on another machine and are asked for on `HOST`."""
    job = _job("j", [_spec(b, kind="build", cores=ROW_CORES, writes=[f"/ws/{b}"]) for b in builds],
               states={b: "done" for b in builds}, running=True)
    for b in builds:
        job["shards"].append({"shard_id": instance_id(b, HOST), "instance_of": b, "state": "ready", "ready_at": NOW - 5.0})
    job["build_hosts"] = [{"build_id": b, "host": HOST, "run": instance_id(b, HOST), "state": "pending"} for b in builds]
    return job


ROW = instance_id("B", HOST)


def _plan(jobs: list[dict[str, Any]], running: list[RunningShardView], **host: Any) -> PlanResult:
    return plan(jobs=jobs, running=running, accounts=Accounts(), history=History(), cfg=CFG, now=NOW, estimate=_estimate,
                workers=[_view(HOST, CORES, running, **host)])


def _started(res: PlanResult) -> list[str]:
    return [c.shard_id for c in res.starts]


class TestPlan(unittest.TestCase):
    def test_a_row_starts_where_half_its_cores_are_free_and_counts_with_all_of_its_own(self) -> None:
        row = _plan([_rows("B")], [_run("r", CORES - ROW_CORES / 2)]).starts[0]
        self.assertEqual((row.shard_id, row.need_cores), (ROW, ROW_CORES))
        est = row.start_estimate(row.bound_gib)
        self.assertEqual((est.cores, est.over_cores), (ROW_CORES, True))
        self.assertEqual(PlanEstimate.from_event(est.to_event()), est)

    def test_one_with_all_its_cores_free_is_not_counted_as_one_of_them(self) -> None:
        for running in ([_run("r", CORES - ROW_CORES)], []):
            est = _plan([_rows("B")], running).starts[0].start_estimate(2.0)
            self.assertFalse(est.over_cores)
            self.assertNotIn("over_cores", est.to_event())

    def test_with_less_than_half_its_cores_free_it_waits(self) -> None:
        for free in (0.9, 1.0, ROW_CORES / 2 - 0.1):
            res = _plan([_rows("B")], [_run("r", CORES - free)])
            self.assertEqual((_started(res), res.blocked_reasons), ([], {("j", ROW): "cpu"}), free)

    def test_the_half_is_rounded_up_and_at_least_one_core(self) -> None:
        for cores, least in ((0.5, 1.0), (1.5, 1.0), (2.0, 1.0), (2.1, 2.0), (5.0, 3.0), (6.0, 3.0), (6.1, 4.0)):
            self.assertEqual(scheduler._row_start_cores(cores), least, cores)

    def test_any_other_shard_but_an_apply_waits_for_its_cores(self) -> None:
        running = [_run("r", CORES - 5.0)]
        for spec in (_spec("T", cores=ROW_CORES), _spec("T", kind="build", cores=ROW_CORES)):
            res = _plan([_job("k", [spec])], running)
            self.assertEqual((_started(res), res.blocked_reasons), ([], {("k", "T"): "cpu"}))
        for spec, why in (({"kind": "build", "instance_of": "B"}, None),
                          ({"kind": "build", "instance_of": "B", "archive": "fetch"}, "cpu"),
                          ({"kind": "task", "instance_of": "B", "apply": True}, None)):  # test_apply_admission.py
            c = CandidateShard("j", "x", "alice", "default", "medium", spec, NOW, 1.0, 6.0, 30.0,
                               est=PlanEstimate(1.0, 1.0, 1.0, 6.0, 30.0))
            self.assertEqual(scheduler._check_admission(
                c, cpu_avail=5.0, avail_room_gib=60.0, load=_MemLoad(), active_writes=[], running_pools={},
                total_running_count=1, cfg=CFG, cand_write_scope=c.write_scope(HOST), worker=HOST), why, spec)

    def test_two_of_them_run_on_a_host_at_a_time(self) -> None:
        two = [_run("a", 6.0, over=True), _run("b", 6.0, over=True)]
        res = _plan([_rows("B")], two)  # 4 cores are free
        self.assertEqual((_started(res), res.blocked_reasons), ([], {("j", ROW): "cpu"}))
        self.assertEqual(_started(_plan([_rows("B")], [two[0], replace(two[1], over_cores=False)])), [ROW])
        self.assertEqual(_started(_plan([_rows("B")], [_run("a", 5.0, over=True), _run("b", 5.0, over=True)])), [ROW])  # all 6 free

    def test_nothing_is_admitted_into_what_it_takes_too_much(self) -> None:
        tasks = _job("k", [_spec("T")])
        tasks["shards"][0]["ready_at"] = NOW
        res = _plan([_rows("B", "C"), tasks], [_run("r", CORES - 3.0)])  # 3 cores are free
        self.assertEqual(len(_started(res)), 1, "one of the rows, not the other nor the task")
        self.assertEqual(set(res.blocked_reasons.values()), {"cpu"})
        running = [_run("r", CORES - 3.0), _run("row", ROW_CORES, over=True)]  # as the next plan sees it
        self.assertEqual(_started(_plan([_rows("C"), tasks], running)), [])

    def test_its_memory_is_admitted_as_before(self) -> None:
        res = _plan([_rows("B")], [_run("r", CORES - ROW_CORES / 2)], avail_room_gib=1.0)
        self.assertEqual((_started(res), res.blocked_reasons), ([], {("j", ROW): "mem"}))

    def test_a_throttled_host_takes_none(self) -> None:
        res = _plan([_rows("B")], [_run("r", CORES - 5.0)], backpressure="cpu_throttled")
        self.assertEqual((_started(res), res.blocked_reasons), ([], {("j", ROW): "cpu_throttled"}))


class TestDispatcher(unittest.TestCase):
    def test_a_running_one_is_known_as_such_also_after_a_restart(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        cfg = load_config(home=td.name, allow_unsafe_fs=True)
        cfg.queues["q"] = QueueConfig(name="q")
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        now = dispatcher.now_ts()
        store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id="j", manifest={
            "workspace": "/ws", "source": {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": "/ws", "writes": {}},
            "shards": [_spec("a")]})
        store.update_job_state(job_id="j", state="running", started_at=now - 5.0, shards=[
            {"shard_id": "a", "state": "running", "attempts": 1, "attempt_host": "remote:w1", "attempt_token": "tok",
             "started_at": now - 5.0, "tree": "host"}])
        est = PlanEstimate(1.0, 2.0, 1.0, 6.0, 30.0, over_cores=True)
        first = dispatcher.Dispatcher(store, cfg, queue_name="q")
        first.events.event("start", now - 5.0, job="j", shard="a", attempt=1, worker="w1", est=est.to_event())
        unit = {"alive": True, "pid": 11, "pgid": 11, "mem_gib": 1.0, "cpu_s": 1.0, "cpu_used_s": 1.0, "ema_cores": 1.0, "meas_cores": 1.0}
        for units in ({}, {"tok": unit}):  # its worker has not shown it yet; it has
            with self.subTest(units=units):
                store.set_queue_meta("q", worker_state_key("w1"), {
                    "cpu_budget": 8.0, "avail_room_gib": 20.0, "checkouts": {"url": "http://x"}, "containment": "cgroupv2",
                    "units": units, "receipts": {}})
                disp = dispatcher.Dispatcher(store, cfg, queue_name="q")
                disp._sync_worker_events = lambda workers: None  # type: ignore[method-assign]  # no worker daemon to reach
                disp._open_run_store()  # as at its start: reads the log back
                assert disp.run_store is not None
                with mock.patch.object(dispatcher, "plan", wraps=plan) as planned:
                    disp.tick()
                [view] = planned.call_args.kwargs["running"]
                self.assertEqual((view.shard_id, view.over_cores, view.counted_cores), ("a", True, 6.0))
                disp.run_store.close()


if __name__ == "__main__":
    unittest.main()
