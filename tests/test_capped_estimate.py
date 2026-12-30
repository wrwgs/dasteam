# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A machine's `shard_cpu_cap_factor` in the plan and in the timeout (docs/scheduling.md, "CPU budget";
docs/queue.md, "A CPU limit per shard"): the worker publishes it where it can set the limit; a shard
estimated to use more cores than its limit there is planned with the limit's cores and as much longer,
and its timeout there is stretched by the same quotient. A worker that publishes no factor counts as
before.

The numbers are those of `test-library-verex-ir` on adagio, 2026-12-24: 17.69 cores measured, 8
declared (limit 12), about 590 s, machine factor 1.606. Two of three runs were killed at 900 s x 1.606,
after 1446 s and 1474 s."""

from __future__ import annotations

import dataclasses
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from cluster import COORDINATOR, Cluster
from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import CgroupV2Backend, ContainmentBackend, PosixPgidBackend
from dasteam.queue import speed
from dasteam.queue.dispatcher import cap_throttled
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import Accounts, History, PlanEstimate, PlanResult, plan
from dasteam.queue.worker import QueueWorker, worker_state_key
from dasteam.store.db import LocalStore
from test_git_source import submit_commit, worker_config
from test_same_plan import case, decided, plain_plan, same
from test_shard_placement import NOW, _job, _running, _spec, _view
from test_timeout_reference import REF, _Measured

os.environ["DASTEAM_CGROUP"] = "off"  # no worker here may move the test process into a real cgroup

CORES, DECLARED, BASE_S, SPEED, FACTOR = 17.69, 8, 590.0, 1.606, 1.5


class TestEstimate(unittest.TestCase):
    est = PlanEstimate(typical_gib=1.0, bound_gib=2.0, mean_gib=None, cores=CORES, expected_s=BASE_S * SPEED)

    def test_the_measured_case(self) -> None:
        got = self.est.cpu_capped(QueueConfig(shard_cpu_cap_factor=FACTOR).shard_cpu_cap(DECLARED))
        self.assertEqual(got.cores, 12.0)
        self.assertAlmostEqual(got.cpu_stretch, CORES / 12.0)
        self.assertTrue(1370.0 <= got.expected_s <= 1420.0, got.expected_s)
        self.assertAlmostEqual(got.cores * got.expected_s, self.est.cores * self.est.expected_s)  # the same CPU work
        self.assertEqual(got.cpu_capped(12.0), got)

    def test_a_limit_that_does_not_bind_changes_nothing(self) -> None:
        self.assertIs(self.est.cpu_capped(None), self.est)
        self.assertIs(self.est.cpu_capped(CORES), self.est)

    def test_the_start_event_keeps_it(self) -> None:
        got = self.est.cpu_capped(12.0)
        self.assertEqual(PlanEstimate.from_event(got.to_event()), got)
        self.assertNotIn("cpu_stretch", self.est.to_event())
        self.assertEqual(PlanEstimate.from_event(self.est.to_event()), self.est)


class TestTimeout(unittest.TestCase):
    def test_stretched_by_the_estimate_over_the_limit(self) -> None:
        t = speed.AttemptTimeout.place("adagio", 900.0, 900.0, 600.0, SPEED, "alo-dev2", CORES / 12.0)
        self.assertEqual((t.effective_s, t.prepare_s, t.planning_s()), (2130.8, 963.6, 2130.8))
        self.assertGreater(t.effective_s, 1474.0)
        self.assertEqual(t.words(), "timeout 900 s x1.61 x1.47 (CPU cap) = 2130.8 s on adagio")
        self.assertEqual(speed.AttemptTimeout.from_record(t.to_record()), t)
        self.assertTrue(speed.AttemptTimeout.place("ref", 900.0, 900.0, 600.0, 1.0, "ref", 1.5).scaled)

    def test_the_stretch_is_bounded_and_the_plans_is_not(self) -> None:
        est = dataclasses.replace(TestEstimate.est, cores=48.0).cpu_capped(12.0)
        self.assertEqual((est.cpu_stretch, est.expected_s), (4.0, 4.0 * BASE_S * SPEED))
        t = speed.AttemptTimeout.place("adagio", 900.0, 900.0, 600.0, 1.0, "alo-dev2", est.cpu_stretch)
        self.assertEqual((t.cpu_stretch, t.effective_s), (speed.CPU_STRETCH_MAX, 2700.0))
        self.assertEqual(speed.CPU_STRETCH_MAX, 3.0)
        self.assertEqual(t.words(), "timeout 900 s x1.00 x3.00 (CPU cap) = 2700 s on adagio")

    def test_without_a_binding_limit_as_before(self) -> None:
        t = speed.AttemptTimeout.place("adagio", 900.0, 900.0, 600.0, SPEED, "alo-dev2")
        self.assertEqual(t.effective_s, 1445.4)
        self.assertEqual(set(t.to_record()), {"machine", "base_s", "declared_s", "factor", "effective_s", "prepare_s",
                                              "reference"})  # also the record of an attempt placed before
        self.assertEqual(speed.AttemptTimeout.from_record(t.to_record()), t)


class TestPlan(unittest.TestCase):
    def planned(self, workers: list[Any], shards: int = 1, *, model: bool = True) -> PlanResult:
        """The plan of one job of `shards` shards that use 17.69 cores for 590 s, estimated by the
        predictor's estimate for each worker (`model`) or by the history's one estimate."""
        specs = [_spec(f"T{i}", cores=DECLARED, expected_s=BASE_S) for i in range(shards)]
        rows = [{"key_exact": "cmd:T", "key_family": "fam:T", "anon_gib": 0.5, "mean_cores": CORES, "wall_s": BASE_S,
                 "exit_code": 0, "cpu_contended": 0}] * 3
        est = PlanEstimate(typical_gib=0.5, bound_gib=0.5, mean_gib=None, cores=CORES, expected_s=BASE_S, src="model")
        return plan(jobs=[_job("j", specs)], running=[r for w in workers for r in w.running], accounts=Accounts(),
                    history=History(rows), cfg=QueueConfig(mem_reserve_gib=0.0), now=NOW, workers=workers,
                    estimate=(lambda c, worker: est) if model else None)

    def test_admission_counts_the_limited_cores(self) -> None:
        for model in (True, False):
            with self.subTest(model=model):
                busy = _running("adagio", 4, ends_in_s=500.0)
                got = self.planned([_view("adagio", 16.0, busy, shard_cpu_cap_factor=FACTOR)], model=model)
                [c] = got.starts
                self.assertEqual((c.need_cores, c.est.cores), (12.0, 12.0))
                self.assertAlmostEqual(c.expected_s, BASE_S * CORES / 12.0)
                self.assertAlmostEqual(c.start_estimate(0.5).cpu_stretch, CORES / 12.0)
                # The same host without a published factor: 17.69 cores do not fit beside 4.
                self.assertEqual(self.planned([_view("adagio", 16.0, busy)], model=model).starts, [])
                # The cores a start takes from the tick are the limited ones: two of 12 fit in 24.
                two = self.planned([_view("adagio", 24.0, shard_cpu_cap_factor=FACTOR)], shards=3, model=model)
                self.assertEqual(len(two.starts), 2)

    def test_archive_shards_are_planned_without_the_cap(self) -> None:
        for action in ("pack", "fetch"):
            with self.subTest(action=action):
                spec = {**_spec(action, cores=1, expected_s=20.0), "archive": action,
                        "key_exact": f"queue-archive:{action}", "key_family": f"queue-archive:{action}"}
                est = PlanEstimate(typical_gib=0.5, bound_gib=0.5, mean_gib=None, cores=6.0, expected_s=20.0,
                                   src="model")
                got = plan(jobs=[_job("j", [spec])], running=[], accounts=Accounts(), history=History([]),
                           cfg=QueueConfig(mem_reserve_gib=0.0), now=NOW,
                           workers=[_view("adagio", 16.0, shard_cpu_cap_factor=FACTOR)],
                           estimate=lambda c, worker: est)
                [c] = got.starts
                self.assertEqual((c.need_cores, c.est.cores, c.expected_s, c.est.cpu_stretch), (6.0, 6.0, 20.0, 1.0))

    def test_placement_weighs_the_longer_run(self) -> None:
        # Another host's cores are free in 200 s: 200 + 590 s there, against 590 x 1.47 = 870 s here.
        for model in (True, False):
            for factor, host in ((0.0, "adagio"), (FACTOR, "plain")):
                with self.subTest(model=model, factor=factor):
                    got = self.planned([_view("adagio", 24.0, shard_cpu_cap_factor=factor),
                                        _view("plain", 24.0, _running("plain", 8, ends_in_s=200.0))], model=model)
                    self.assertEqual([c.worker for c in got.starts], ["adagio"] if host == "adagio" else [])

    def test_a_factor_that_binds_nowhere_changes_no_plan(self) -> None:
        for seed in range(60):
            args = case(seed)
            args["workers"] = [dataclasses.replace(w, shard_cpu_cap_factor=1000.0) for w in args["workers"]]
            self.assertEqual(decided(plan(**args)), decided(plan(**case(seed))), seed)

    def test_the_placement_pass_is_exact_under_limits(self) -> None:
        differ = 0
        for seed in range(60):
            def capped() -> dict[str, Any]:
                args = case(seed)
                args["workers"] = [dataclasses.replace(w, shard_cpu_cap_factor=0.5 if i % 2 == 0 else 0.0)
                                   for i, w in enumerate(args["workers"])]
                return args
            got = decided(plan(**capped()))
            same(self, got, decided(plain_plan(**capped())), f"seed {seed}")
            differ += got != decided(plan(**case(seed)))
        self.assertGreater(differ, 0)  # the limits bind in these plans


class TestHistory(unittest.TestCase):
    """What a run its own limit throttled teaches: its cores were given, not measured as needed."""

    def cores(self, *runs: tuple[float, int]) -> float | None:
        """The measured cores after `runs`, each (mean cores, throttled 100 ms periods) of 100 s with
        a limit of 12 cores, recorded as the dispatcher does."""
        rows = [{"key_exact": "cmd:T", "key_family": "fam:T", "anon_gib": 0.5, "mean_cores": mean, "wall_s": 100.0,
                 "exit_code": 0, "cpu_contended": int(cap_throttled(
                     {"cap_cores": 12.0, "nr_throttled": n, "wall_s": 100.0}))} for mean, n in runs]
        return History(rows).measured_cores("cmd:T", "fam:T", DECLARED)

    def test_a_throttled_run_does_not_lower_the_estimate(self) -> None:
        self.assertEqual(self.cores((18.0, 0)), 18.0)
        self.assertEqual(self.cores((18.0, 0), *[(12.0, 980)] * 5), 18.0)
        self.assertEqual(self.cores((6.0, 0), (12.0, 980)), 12.0)  # it raises one below it

    def test_a_run_its_limit_left_alone_counts_as_before(self) -> None:
        self.assertEqual(self.cores((18.0, 0), (12.0, 0)), 15.0)
        self.assertEqual(self.cores((18.0, 0), (12.0, 499)), 15.0)
        self.assertEqual(self.cores((18.0, 0), (12.0, 500)), 18.0)  # from half of its periods on

    def test_only_its_own_limit_counts(self) -> None:
        for rec in ({"cap_cores": None, "nr_throttled": 980, "wall_s": 100.0}, {"nr_throttled": 980, "wall_s": 100.0},
                    {"cap_cores": 12.0, "wall_s": 100.0}, {"cap_cores": 12.0, "nr_throttled": 0, "wall_s": 0.0}):
            self.assertFalse(cap_throttled(rec), rec)


class TestPublished(unittest.TestCase):
    def published(self, backend: ContainmentBackend, line: str) -> Any:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "home").mkdir()
            (root / "home" / "config.toml").write_text(f"[queues.default]\n{line}\n", encoding="utf-8")
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, worker_config(cfg), name="w", containment=backend, work_home=root / "w",
                                 checkouts_dir=root / "w" / "checkouts")
            try:
                worker.tick()
                state = store.get_queue_meta(queue_name="default", key=worker_state_key("w"))
                self.assertIn("cpu_budget", state)
                return state.get("shard_cpu_cap_factor")
            finally:
                worker._release_lock()
                store.close()

    def test_only_where_the_worker_sets_the_limit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cgroup = CgroupV2Backend(Path(td) / "q")
            self.assertEqual(self.published(cgroup, "shard_cpu_cap_factor = 1.5"), 1.5)
            self.assertIsNone(self.published(cgroup, ""))
        self.assertIsNone(self.published(PosixPgidBackend(), "shard_cpu_cap_factor = 1.5"))


class TestEndToEnd(unittest.TestCase):
    """A shard that declares 1 core and has used 6 for 5 s, with a timeout of 100 s, on a machine of
    speed factor 1.5: limited to 2 cores, it is planned for 15 s and gets 100 x 1.5 x 3 s."""

    def run_one(self, factor: float) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        with tempfile.TemporaryDirectory() as td, mock.patch.object(PosixPgidBackend, "caps_unit_cpu", True):
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            cfg.queues["testq"] = QueueConfig(name="testq", git_root=str(Path(td) / "git"), mem_reserve_gib=0.0,
                                              mem_kill_gib=0.0, timeout_reference=REF, shard_cpu_cap_factor=factor)
            shard = {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "pass"], "cores": 1,
                     "expected_s": 5.0, "timeout_s": 100.0}
            m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]},
                                     queue_cfg=cfg.queue_config("testq"))
            store = LocalStore(cfg)
            try:
                store.set_queue_meta(queue_name="testq", key=speed.META_KEY,
                                     value=speed.SpeedTable({REF: {"bench_s": 0.2, "at": 1.0}}).to_record())
                [spec] = m["shards"]
                for _ in range(3):
                    store.record_shard_history(queue_name="testq", key_exact=spec["key_exact"],
                                               key_family=spec["key_family"], anon_gib=0.1, mean_cores=6.0, wall_s=5.0, exit_code=0, cpu_contended=False)
                submit_commit(store, Path(td) / "git", job_id="j", queue_name="testq", who="Alice", team="default",
                              prio="medium", label="j", manifest=m)
                with Cluster(store, cfg, Path(td), queue_name="testq") as c:
                    c.workers[COORDINATOR]._speed = _Measured(0.3, time.time())
                    c.tick_workers()
                    [job] = c.run("j")
                    [start] = c.events("start")
                    tick = next(t for t in c.events("tick") if t["workers"])
                return job["shards"][0]["attempt_timeout"], start["est"], tick["workers"][COORDINATOR]
            finally:
                store.close()

    def test_the_timeout_and_the_plan_agree(self) -> None:
        timeout, est, worker = self.run_one(1.5)
        self.assertEqual((est["cores"], est["expected_s"], est["cpu_stretch"]), (2.0, 15.0, 3.0))
        self.assertEqual((timeout["factor"], timeout["cpu_stretch"], timeout["effective_s"], timeout["prepare_s"]),
                         (1.5, 3.0, 450.0, 900.0))
        self.assertEqual(worker["shard_cpu_cap_factor"], 1.5)

    def test_without_a_factor_as_before(self) -> None:
        timeout, est, worker = self.run_one(0.0)
        self.assertEqual((est["cores"], est["expected_s"], timeout["effective_s"]), (6.0, 5.0, 150.0))
        for record in (timeout, est):
            self.assertNotIn("cpu_stretch", record)
        self.assertNotIn("shard_cpu_cap_factor", worker)


if __name__ == "__main__":
    unittest.main()
