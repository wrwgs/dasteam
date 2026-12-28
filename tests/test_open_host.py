# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A machine opened for a backlog (docs/scheduling.md, "A machine opened for a backlog"): where the
builds missing cost less than the work the machine would take of a job's waiting shards, the shards
go there though each alone would not; and one shard, or a few, are placed as if there were no such rule."""

from __future__ import annotations

import itertools
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from build_churn_harness import make_job, make_running, make_spec, run_sim
from cluster import COORDINATOR
from dasteam.config import QueueConfig, load_config
from dasteam.queue import scheduler
from dasteam.queue.scheduler import (Accounts, CandidateShard, History, PlanEstimate, PlanResult, RunningShardView, WorkerView,
                                     instance_id, plan)
from test_shard_placement import NOW, _job, _running, _spec, _view

IDLE, THIRD = "w2", "w3"
CORES = 16.0


def estimate(c: CandidateShard, _worker: str | None) -> PlanEstimate:
    return PlanEstimate(typical_gib=0.1, bound_gib=0.1, mean_gib=None, cores=float(c.spec["cores"]),
                        expected_s=float(c.spec["expected_s"]))


def _backlog(n: int, *, builds: int = 25, build_s: float = 40.0, shard_s: float = 90.0, jid: str = "j") -> dict[str, Any]:
    """A job of `n` shards after a chain of `builds` builds, which the coordinator has."""
    chain = [_spec(f"B{i}", kind="build", expected_s=build_s, writes=[f"/ws/out{i}"], after=[f"B{i - 1}"] if i else [])
             for i in range(builds)]
    job = _job(jid, [*chain, *(_spec(f"T{i}", expected_s=shard_s, after=[f"B{builds - 1}"]) for i in range(n))],
               states={s["id"]: "done" for s in chain}, running=True)
    job["build_hosts"] = [{"build_id": s["id"], "host": COORDINATOR, "state": "done", "run": s["id"]} for s in chain]
    return job


def _runs_on(job: dict[str, Any], build: str, host: str, *, left_s: float) -> RunningShardView:
    """`build` of the job runs on `host` for another `left_s`, where the builds before it are done."""
    for sid in itertools.takewhile(lambda b: b != build, [r["build_id"] for r in job["build_hosts"] if r["host"] == COORDINATOR]):
        job["build_hosts"].append({"build_id": sid, "host": host, "state": "done", "run": instance_id(sid, host)})
    job["build_hosts"].append({"build_id": build, "host": host, "state": "running", "run": instance_id(build, host)})
    job["shards"].append({"shard_id": instance_id(build, host), "instance_of": build, "state": "running", "ready_at": 900.0})
    return RunningShardView(job_id=job["id"], shard_id=instance_id(build, host), who="alice", team="default", prio="medium",
                            writes=[], pools={}, bound_gib=0.1, mem_gib=0.1, counted_cores=1.0, started_at=NOW, expected_s=left_s,
                            worker=host)


def _ask(job: dict[str, Any], res: PlanResult) -> None:
    """What the dispatcher does with the builds a plan asks for: a pending row each."""
    for jid, b, host in res.host_builds:
        if jid == job["id"]:
            job["build_hosts"].append({"build_id": b, "host": host, "state": "pending", "run": instance_id(b, host)})
            job["shards"].append({"shard_id": instance_id(b, host), "instance_of": b, "state": "ready", "ready_at": 900.0})


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], *, cap: int | None = 1000000, now: float = NOW,
          last: PlanResult | None = None, est: Any = estimate, open_for_backlog: bool = True) -> PlanResult:
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], accounts=Accounts(), history=History(),
                cfg=QueueConfig(max_starts_per_tick=0, placement_touch_cap=cap, open_for_backlog=open_for_backlog), now=now, workers=workers, estimate=est,
                **({} if last is None else {"last_placed": last.waiting_on, "last_open": last.open_hosts}))


def _on(res: PlanResult, host: str) -> int:
    """How many shards of a job's own wait on `host`."""
    return sum(p["host"] == host and "@" not in sid for (_, sid), p in res.placed.items())


def _without_rule() -> Any:
    return mock.patch.object(scheduler._Placement, "_opened", lambda *_: frozenset())


class TestOpened(unittest.TestCase):
    def test_an_idle_host_is_opened_for_a_backlog(self) -> None:
        """300 shards of 90 s wait on the host with the 1,000 s chain; a second host of as many cores
        is idle. The first plan asks for its first build and has shards wait there, whether every plan
        places all or not, and the next one, which finds the build asked for, asks for nothing more."""
        for cap in (1000000, None):
            with self.subTest(cap=cap):
                job = _backlog(300)
                workers = [_view(COORDINATOR, CORES, _running(COORDINATOR, 16, ends_in_s=60.0)), _view(IDLE, CORES)]
                res = _plan([job], workers, cap=cap)
                self.assertEqual(res.host_builds, [("j", "B0", IDLE)])
                self.assertGreater(_on(res, IDLE), 50)
                self.assertGreater(_on(res, COORDINATOR), 150)
                [row] = res.opened
                self.assertEqual((row["host"], row["shards"], row["builds"], row["builds_core_s"]), (IDLE, 300, 25, 1000.0))
                self.assertGreater(row["takes_core_s"], 1000.0)
                _ask(job, res)
                res = _plan([job], workers, cap=cap, now=NOW + 5.0, last=res)
                self.assertEqual(res.host_builds, [])
                self.assertIn(("j", "B0", IDLE), res.wanted)
                self.assertGreater(_on(res, IDLE), 50)

    def test_a_started_chain_elsewhere_does_not_close_it(self) -> None:
        """A third host runs the first build: the idle one is opened for the backlog all the same, in
        each plan of a row, and asks for each build once."""
        job = _backlog(500)
        run = _runs_on(job, "B0", THIRD, left_s=40.0)
        workers = [_view(COORDINATOR, CORES, _running(COORDINATOR, 16, ends_in_s=60.0)), _view(IDLE, CORES), _view(THIRD, CORES, [run])]
        asked, last = [], None
        for n in range(20):
            res = _plan([job], workers, now=NOW + n, last=last)
            _ask(job, res)
            asked += [a for a in res.host_builds if a[2] == IDLE]
            last = res
            self.assertGreater(_on(res, IDLE), 50, n)
            self.assertGreater(_on(res, THIRD), 50, n)
        self.assertEqual(asked, [("j", "B0", IDLE)])

    def test_the_host_stays_open_while_it_makes_the_builds(self) -> None:
        """In the middle of its chain the rest is no charge there, so its shards stay."""
        job = _backlog(300)
        run = _runs_on(job, "B12", IDLE, left_s=40.0)
        workers = [_view(COORDINATOR, CORES, _running(COORDINATOR, 16, ends_in_s=60.0)), _view(IDLE, CORES, [run])]
        res = _plan([job], workers)
        self.assertGreater(_on(res, IDLE), 100)
        self.assertEqual(res.opened, [])  # the log names a host only until it has begun
        with _without_rule():
            self.assertLess(_on(_plan([job], workers), IDLE), _on(res, IDLE))

    def test_an_opened_host_stays_open_near_the_boundary(self) -> None:
        """Opened with 182 shards (`test_the_boundary`), then shards start elsewhere. With 177 left the
        host would not be opened anew: it takes 80 core-seconds of them and the 9 builds not asked for
        cost 90. It goes on as long as it takes any, but not without a build asked for, nor with
        150 left, which are done elsewhere before its builds are."""
        workers = [_view(COORDINATOR, CORES), _view(IDLE, CORES)]

        def job(n: int) -> dict[str, Any]:
            return _backlog(n, build_s=10.0, builds=10, shard_s=10.0)

        first = _plan([job(182)], workers)
        self.assertEqual(list(first.open_hosts.values()), [frozenset({IDLE})])
        for n, asked, last, opened in ((177, True, first, True), (177, True, None, False), (177, False, first, False), (150, True, first, False)):
            with self.subTest(shards=n, asked=asked, last=last is not None):
                now = job(n)
                if asked:
                    _ask(now, first)
                self.assertEqual([r["host"] for r in _plan([now], workers, last=last).opened], [IDLE] if opened else [])

    def test_what_was_open_stands_until_it_is_judged(self) -> None:
        """A plan that places none of the backlog anew keeps what the last one opened, until the job is gone."""
        job, other = _backlog(182, builds=1, build_s=100.0, shard_s=10.0), _job("k", [_spec("X")])
        first = _plan([job], [_view(COORDINATOR, CORES), _view(IDLE, CORES)])
        with mock.patch.object(scheduler._Placement, "_opened", lambda *_: frozenset()):
            self.assertEqual(_plan([job, other], [_view(COORDINATOR, CORES)], last=first).open_hosts, first.open_hosts)
            self.assertEqual(_plan([other], [_view(COORDINATOR, CORES)], last=first).open_hosts, {})

    def test_builds_run_once_and_for_shards(self) -> None:
        """Plans in a row with builds and shards that run: the opened host makes each build of the
        chain once, none is withdrawn, and by the shard's finish and replay alone no build is asked for."""
        builds = [make_spec(f"B{i}", kind="build", after=[f"B{i - 1}"] if i else [], expected_s=20.0, bound_outputs=True)
                  for i in range(10)]
        tasks = [make_spec(f"T{i}", after=["B9"], expected_s=20.0) for i in range(100)]
        job = make_job("j", [*builds, *tasks], done_on={b["id"]: "w1" for b in builds})
        names = {f"k:B{i}": 20.0 for i in range(10)} | {f"k:T{i}": 20.0 for i in range(100)}

        def workers(_tick: int, now: float) -> tuple[list[Any], list[Any]]:
            busy = make_running(scheduler, "w1", 2, ends_in_s=500.0, now=now)
            return [WorkerView("w1", True, True, 8.0, 2.0, 32.0, busy), WorkerView("w2", True, True, 8.0, 0.0, 32.0, [])], list(busy)

        got = run_sim([job], workers, names, 70, start_builds_after_ticks=0, start_non_instances=True)
        self.assertEqual((got["asked_by_host"], got["builds_started"], got["wd_total"]), ({"w2": 10}, 10, 0), got)
        with _without_rule():
            self.assertEqual(run_sim([job], workers, names, 70, start_builds_after_ticks=0, start_non_instances=True)["asked"], 0)


class TestOff(unittest.TestCase):
    """`open_for_backlog = false`: the plans are those made without the rule."""

    def test_the_plans_of_a_row_are_those_of_main(self) -> None:
        """The 70 plans of `test_builds_run_once_and_for_shards`, once with the setting off and once with
        the rule not taken at all: the same asks, starts and moves, and none of the rule's."""
        builds = [make_spec(f"B{i}", kind="build", after=[f"B{i - 1}"] if i else [], expected_s=20.0, bound_outputs=True)
                  for i in range(10)]
        tasks = [make_spec(f"T{i}", after=["B9"], expected_s=20.0) for i in range(100)]
        job = make_job("j", [*builds, *tasks], done_on={b["id"]: "w1" for b in builds})
        names = {f"k:B{i}": 20.0 for i in range(10)} | {f"k:T{i}": 20.0 for i in range(100)}

        def workers(_tick: int, now: float) -> tuple[list[Any], list[Any]]:
            busy = make_running(scheduler, "w1", 2, ends_in_s=500.0, now=now)
            return [WorkerView("w1", True, True, 8.0, 2.0, 32.0, busy), WorkerView("w2", True, True, 8.0, 0.0, 32.0, [])], list(busy)

        def run(**cfg: Any) -> dict[str, Any]:
            return run_sim([job], workers, names, 70, start_builds_after_ticks=0, start_non_instances=True,
                           cfg=QueueConfig(max_starts_per_tick=0, archive_transfer=True, **cfg))

        on, off = run(), run(open_for_backlog=False)
        self.assertEqual(on["asked_by_host"], {"w2": 10})
        with _without_rule():
            main = run()
        self.assertEqual(off, main)
        self.assertEqual(off["asked"], 0)

    def test_one_plan_is_that_of_main(self) -> None:
        """A backlog that would open the idle host (`test_an_idle_host_is_opened_for_a_backlog`) opens none."""
        job = _backlog(300)
        workers = [_view(COORDINATOR, CORES, _running(COORDINATOR, 16, ends_in_s=60.0)), _view(IDLE, CORES)]
        on, off = _plan([job], workers), _plan([job], workers, open_for_backlog=False)
        with _without_rule():
            main = _plan([job], workers)
        self.assertEqual(len(on.opened), 1)
        self.assertEqual((off.placed, off.host_builds, off.starts, off.opened, off.open_skipped, off.open_hosts),
                         (main.placed, main.host_builds, main.starts, [], 0, {}))
        self.assertNotEqual(on.placed, off.placed)


class TestSetting(unittest.TestCase):
    def load(self, line: str) -> QueueConfig:
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "config.toml").write_text(f"[queues.q]\n{line}\n", encoding="utf-8")
            env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
            with mock.patch.dict(os.environ, {**env, "XDG_CONFIG_HOME": tmp}, clear=True):
                return load_config(home=Path(tmp)).queues["q"]

    def test_the_default_is_on_and_a_bad_value_is_refused(self) -> None:
        self.assertIs(self.load("").open_for_backlog, True)
        self.assertIs(self.load("open_for_backlog = true").open_for_backlog, True)
        self.assertIs(self.load("open_for_backlog = false").open_for_backlog, False)
        for bad in ("0", "1", '"false"', "1.5"):
            with self.subTest(bad), self.assertRaisesRegex(ValueError, "open_for_backlog"):
                self.load(f"open_for_backlog = {bad}")


class TestNotOpened(unittest.TestCase):
    def test_the_boundary(self) -> None:
        """Two hosts of 16 cores, the one with the build free now, the other after its build of 100 s
        and one core. They share the work behind the largest shard, W: the second takes (W - 16 x 100) / 2,
        which is more than the build's 100 core-seconds from W = 1,800 on: 180 shards of 10 s and one."""
        for n, opened in ((20, False), (181, False), (182, True)):
            with self.subTest(shards=n):
                res = _plan([_backlog(n, builds=1, build_s=100.0, shard_s=10.0)], [_view(COORDINATOR, CORES), _view(IDLE, CORES)])
                self.assertEqual([r["host"] for r in res.opened], [IDLE] if opened else [])
                self.assertEqual(res.host_builds, [("j", "B0", IDLE)] if opened else [])

    def test_one_shard_or_a_few_are_placed_as_before(self) -> None:
        """They wait 1,500 s for the host that has the 1,000 s chain and would finish 470 s sooner on the
        idle one: less than the chain takes, so they stay; also when a third host makes the chain. A
        single shard is no backlog however long it runs."""
        for n, shard_s, third in ((1, 90.0, False), (1, 90.0, True), (5, 90.0, False), (5, 90.0, True), (1, 5000.0, False), (1, 5000.0, True)):
            with self.subTest(shards=n, shard_s=shard_s, third=third):
                job = _backlog(n, shard_s=shard_s)
                workers = [_view(COORDINATOR, CORES, _running(COORDINATOR, 16, ends_in_s=1500.0)), _view(IDLE, CORES)]
                if third:
                    workers.append(_view(THIRD, CORES, [_runs_on(job, "B0", THIRD, left_s=40.0)]))
                res = _plan([job], workers)
                self.assertEqual((res.opened, [b for b in res.host_builds if b[2] == IDLE], _on(res, IDLE)), ([], [], 0))
                with _without_rule():
                    plain = _plan([job], workers)
                self.assertEqual((res.placed, res.host_builds), (plain.placed, plain.host_builds))

    def test_another_host_is_opened_only_for_what_it_adds(self) -> None:
        """Beside the first idle host the second would take less work than its builds cost."""
        workers = [_view(COORDINATOR, CORES), _view(IDLE, CORES), _view(THIRD, CORES)]
        for n, hosts in ((190, [IDLE]), (600, [IDLE, THIRD])):
            res = _plan([_backlog(n, builds=1, build_s=100.0, shard_s=10.0)], workers)
            self.assertEqual([r["host"] for r in res.opened], hosts, n)

    def test_a_busy_host_is_not_opened(self) -> None:
        """What runs there takes the time in which it would take work of the backlog."""
        busy = _view(IDLE, CORES, _running(IDLE, 16, ends_in_s=2500.0))
        res = _plan([_backlog(300)], [_view(COORDINATOR, CORES), busy])
        self.assertEqual((res.opened, res.host_builds, _on(res, IDLE)), ([], [], 0))

    def test_shards_that_need_other_builds_are_another_backlog(self) -> None:
        jobs = [_backlog(100, builds=1, build_s=100.0, shard_s=10.0, jid=j) for j in ("a", "b")]
        res = _plan(jobs, [_view(COORDINATOR, 1000.0), _view(IDLE, CORES)])
        self.assertEqual((res.opened, res.host_builds), ([], []))

    def test_a_time_that_is_no_number_skips_the_backlog(self) -> None:
        def endless(c: CandidateShard, worker: str | None) -> PlanEstimate:
            e = estimate(c, worker)
            return PlanEstimate(0.1, 0.1, None, e.cores, float("inf")) if c.shard_id == "T7" else e

        workers = [_view(COORDINATOR, CORES), _view(IDLE, CORES)]
        res = _plan([_backlog(300)], workers, est=endless)
        self.assertEqual((res.opened, res.open_skipped), ([], 1))
        self.assertEqual(_plan([_backlog(300)], workers).open_skipped, 0)


class TestShare(unittest.TestCase):
    def test_all_work_until_the_same_time(self) -> None:
        share = scheduler._Placement._share
        self.assertEqual(share(100.0, [], (50.0, 4.0)), 100.0)
        self.assertEqual(share(100.0, [(0.0, 4.0)], (25.0, 4.0)), 0.0)  # done as it is free
        self.assertEqual(share(100.0, [(0.0, 4.0)], (0.0, 4.0)), 50.0)
        self.assertEqual(share(200.0, [(0.0, 4.0)], (10.0, 4.0)), 80.0)
        self.assertEqual(share(200.0, [(0.0, 4.0), (100.0, 4.0)], (10.0, 4.0)), 80.0)
        self.assertEqual(share(480.0, [(0.0, 4.0), (20.0, 8.0)], (10.0, 4.0)), 130.0)


if __name__ == "__main__":
    unittest.main()
