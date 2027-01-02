# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Doubt runs (docs/prediction.md, "A command with few runs"): where the worker caps each shard's
memory, a command with few runs starts on a low reservation under a cap near it, and a kill there
runs it again on the cautious one."""

from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any

from dasteam.config import QueueConfig, load_config
from dasteam.queue import blocked
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.mem_spread import KILL_HOST, KILL_OWN
from dasteam.queue.outcomes import doubt_counts
from dasteam.queue.scheduler import (MEMORY_KILL_EXIT, Accounts, CandidateShard, History, PlanEstimate, WorkerView,
                                     _Plan, default_plan_estimate)
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore

WS = "/tmp/ws-doubt-test"
NOW = 1_000_000.0


def _run(i: int, key: str, family: str, size: float, *, kill: int = 0, build: bool = False,
         typ: float = 1.0) -> dict[str, Any]:
    return {"queue_name": "q", "key_exact": key, "key_family": family, "key_workload": None, "anon_gib": size,
            "mean_gib": None, "mean_cores": 1.0, "wall_s": 10.0, "exit_code": MEMORY_KILL_EXIT if kill else 0,
            "recorded_at": NOW - 10_000.0 + i, "typ_gib": typ, "censored": kill, "outputs_there": 0 if build else None}


def _others() -> list[dict[str, Any]]:
    """80 tasks of 1 GiB, one in four of 16 GiB (a wide global spread), and 40 builds of 1 to 3 GiB,
    each of a command and family of its own."""
    rows = [_run(i, f"o{i}", f"fo{i}", 16.0 if i % 4 == 0 else 1.0) for i in range(80)]
    return rows + [_run(100 + i, f"b{i}", f"fb{i}", 1.0 + 2.0 * (i % 5) / 4.0, build=True) for i in range(40)]


def _spec(**extra: Any) -> dict[str, Any]:
    return {"id": "a", "kind": "build", "cmd": ["tool"], "cwd": WS, "cores": 1, "expected_s": 10.0, "mem_gib": None,
            "mem_cap_gib": None, "idempotent": False, "after": [], "writes": [], "pools": {}, "key_exact": "k",
            "key_family": "f", **extra}


class DoubtEstimateTests(unittest.TestCase):
    def _est(self, rows: list[dict[str, Any]], *, capped: bool = True, mem_doubt: bool = True,
             model: bool = False, **spec: Any) -> tuple[PlanEstimate, PlanEstimate]:
        """The estimate the plan takes of the shard on a worker, and the one without any doubt."""
        cfg = QueueConfig(name="q", mem_doubt=mem_doubt)
        history, sp = History(rows, cfg), _spec(**spec)
        today = default_plan_estimate(history, sp)
        plan = _Plan.of(jobs=[], running=[], accounts=Accounts(), history=history, cfg=cfg, now=NOW,
                        workers=[WorkerView(name="capped", mem_capped=capped), WorkerView(name="plain")],
                        estimate=(lambda c, w: today) if model else None)
        cand = CandidateShard(job_id="j", shard_id="a", who="w", team="t", prio="medium", spec=sp, ready_at=0.0,
                              bound_gib=0.0, need_cores=1.0, expected_s=1.0, est=today)
        cand.estimator = plan._estimator(cand)
        self.assertEqual(cand.est_on("plain"), today)  # a worker without caps: as it was
        return cand.est_on("capped"), today

    def test_no_run_reserves_the_p90_of_its_kind(self) -> None:
        for model in (False, True):
            est, today = self._est(_others(), model=model)
            self.assertGreater(today.bound_gib, 7.0)
            self.assertEqual((est.src, est.bound_gib, est.doubt_cap_gib, est.cautious_gib),
                             ("doubt", 3.0, 7.0, today.bound_gib))

    def test_no_run_of_a_kind_hardly_seen_takes_all_runs(self) -> None:
        est, _ = self._est([r for r in _others() if r["outputs_there"] is None])
        self.assertNotEqual(est.bound_gib, 3.0)

    def test_one_to_four_runs_reserve_a_margin_over_the_largest(self) -> None:
        for n in (1, 4):
            own = [_run(200 + i, "k", "f", 4.0 if i == 0 else 2.0, build=True) for i in range(n)]
            est, today = self._est(_others() + own)
            self.assertEqual((est.src, est.bound_gib, est.doubt_cap_gib), ("doubt", 6.0, 12.0))
            self.assertLess(est.bound_gib, today.bound_gib)

    def test_five_runs_are_not_young(self) -> None:
        own = [_run(200 + i, "k", "f", 2.0, build=True) for i in range(5)]
        est, today = self._est(_others() + own)
        self.assertEqual(est, today)

    def test_a_kill_at_its_own_limit_ends_the_doubt_one_of_its_host_does_not(self) -> None:
        own = [_run(200, "k", "f", 2.0, build=True)]
        est, today = self._est(_others() + own + [_run(201, "k", "f", 7.0, kill=KILL_OWN, build=True)])
        self.assertEqual(est, today)
        self.assertGreaterEqual(est.bound_gib, 7.0)
        est, _ = self._est(_others() + own + [_run(201, "k", "f", 2.0, kill=KILL_HOST, build=True)])
        self.assertEqual(est.src, "doubt")

    def test_a_bound_of_the_family_stands(self) -> None:
        family = [_run(200 + i, f"s{i}", "f", 5.0, build=True, typ=2.0) for i in range(60)]
        est, today = self._est(_others() + family)
        self.assertEqual(est, today)

    def test_a_declared_size_stands(self) -> None:
        est, today = self._est(_others(), mem_gib=9.0)
        self.assertEqual((est, est.bound_gib), (today, 9.0))

    def test_only_what_may_run_again(self) -> None:
        est, today = self._est(_others(), kind="task")
        self.assertEqual(est, today)
        # A task's kind has a p90 of 16 GiB: nothing lower to try than the cautious bound or 16.
        est, today = self._est(_others() + [_run(300, "k", "f", 2.0)], kind="task", idempotent=True)
        self.assertEqual((est.src, est.bound_gib), ("doubt", 3.0))

    def test_no_caps_or_switched_off(self) -> None:
        for kw in ({"capped": False}, {"mem_doubt": False}):
            est, today = self._est(_others(), **kw)  # type: ignore[arg-type]
            self.assertEqual(est, today)

    def test_never_above_the_cautious_reservation_nor_the_shard_cap(self) -> None:
        est = PlanEstimate(typical_gib=1.0, bound_gib=5.0, mean_gib=None, cores=1.0, expected_s=1.0)
        self.assertIs(est.doubted(6.0, 30.0), est)
        self.assertEqual(est.doubted(4.0, 6.0).doubt_cap_gib, 6.0)

    def test_the_private_reservation_comes_down_with_the_combined_one(self) -> None:
        est = PlanEstimate(typical_gib=1.0, bound_gib=9.0, mean_gib=None, cores=1.0, expected_s=1.0, src="private",
                           combined_typical_gib=2.0, combined_bound_gib=20.0).doubted(4.0, 30.0)
        self.assertEqual((est.bound_gib, est.combined_bound_gib, est.doubt_cap_gib, est.cautious_gib),
                         (4.0, 4.0, 8.0, 20.0))

    def test_the_start_event_gives_it_back(self) -> None:
        est, _ = self._est(_others())
        self.assertEqual(PlanEstimate.from_event(json.loads(json.dumps(est.to_event()))), est)


class DoubtKillTests(unittest.TestCase):
    """Through the dispatcher's ticks: a start, its kill, and the run again."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name).resolve() / "home"
        home.mkdir()
        self.cfg = load_config(home=home, allow_unsafe_fs=True)
        self.cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        now = time.time()
        for i, r in enumerate(_others()):
            self.store.record_shard_history(
                queue_name="q", key_exact=r["key_exact"], key_family=r["key_family"], anon_gib=r["anon_gib"],
                mean_cores=1.0, wall_s=10.0, exit_code=0, typ_gib=1.0, recorded_at=now - 5000.0 + i,
                outputs_there=None if r["outputs_there"] is None else False)
        # The global fit is made up to a multiple of `GLOBAL_EVERY` ids.
        for i in range(120):
            r = _others()[i]
            self.store.record_shard_history(
                queue_name="q", key_exact=r["key_exact"], key_family=r["key_family"], anon_gib=r["anon_gib"],
                mean_cores=1.0, wall_s=10.0, exit_code=0, typ_gib=1.0, recorded_at=now - 4000.0 + i,
                outputs_there=None if r["outputs_there"] is None else False)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="q")
        self.disp._sync_worker_events = lambda workers: None  # type: ignore[method-assign]
        source = {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS, "writes": {}}
        self.store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id="j", manifest={
            "workspace": WS, "source": source, "shards": [_spec(kind="task", idempotent=True, key_exact="k")]})

    def _tick(self, **state: Any) -> None:
        self.store.set_queue_meta("q", worker_state_key("w1"), {
            "t": time.time(), "seen_cmd_t": time.time(), "cpu_budget": 8.0, "avail_room_gib": 60.0, "checkouts": {"url": "http://x"},
            "containment": "cgroupv2", "units": {}, "receipts": {}, **state})
        self.disp.tick()

    def _shard(self) -> dict[str, Any]:
        job = self.store.get_job(job_id="j")
        assert job is not None
        return job["shards"][0]

    def _events(self, ev: str) -> list[dict[str, Any]]:
        lines = (self.cfg.logs_dir / "queue-q.jsonl").read_text(encoding="utf-8").splitlines()
        return [e for e in map(json.loads, lines) if e["ev"] == ev]

    def _counts(self) -> dict[str, int]:
        return doubt_counts(self.cfg.logs_dir / "queue-q-outcomes.jsonl")

    def _start(self) -> tuple[str, dict[str, Any]]:
        """One run of 2 GiB of the command, then its start: a doubt run of 3 GiB with a cap of 7."""
        self.store.record_shard_history(queue_name="q", key_exact="k", key_family="f", anon_gib=2.0, mean_cores=1.0,
                                        wall_s=10.0, exit_code=0, typ_gib=1.0)
        self._tick()
        [start] = self._events("start")
        self.assertEqual((start["est"]["src"], start["est"]["bound"], start["cap_gib"]), ("doubt", 3.0, 7.0))
        token = self._shard()["attempt_token"]
        cmd = self.store.get_queue_meta(queue_name="q", key=worker_cmd_key("w1"))
        self.assertEqual(cmd["run"][token]["cap_gib"], 7.0)  # the worker sets `memory.max` from it
        return token, start

    def _own_rows(self) -> list[dict[str, Any]]:
        return [r for r in self.store.load_shard_history(queue_name="q") if r["key_exact"] == "k"]

    def _again(self, least_gib: float) -> None:
        """It starts once more, cautiously, and passes."""
        self._tick()
        start = self._events("start")[-1]
        self.assertEqual(start["attempt"], 2)
        self.assertNotEqual(start["est"]["src"], "doubt")
        self.assertGreaterEqual(start["est"]["bound"], least_gib)
        self.assertEqual(start["cap_gib"], 30.0)
        self._tick(receipts={self._shard()["attempt_token"]: {"exit_code": 0, "wall_s": 9.0, "peak_gib": 9.0, "cpu_s": 9.0}})
        self.assertEqual(self._shard()["state"], "done")
        self.assertEqual(self._counts(), {"start": 1, "kill": 1, "passed": 1})

    def _killed_at_its_cap(self, **killed: bool) -> None:
        token, start = self._start()
        self._tick(receipts={token: {"exit_code": MEMORY_KILL_EXIT, "wall_s": 5.0, "peak_gib": 7.1, "cpu_s": 5.0,
                                     "cap_gib": 7.0, "unit_oom": True, "oom_killed": True, **killed}})
        sh = self._shard()
        self.assertEqual(sh["state"], "ready")
        self.assertEqual(blocked.describe(sh["blocked_why"])[1],
                         f"killed at doubt cap 7.0G, retried at {start['est']['cautious']:.1f}G")
        [kill] = self._events("kill")
        self.assertEqual((kill["reason"], kill["requeued"]), ("doubt_cap", True))
        self.assertEqual([(r["anon_gib"], r["censored"]) for r in self._own_rows()], [(2.0, 0), (7.1, KILL_OWN)])
        self.assertEqual([a for a in self.store.list_alerts(open_only=False) if a["kind"] == "mem_kill"], [])
        self._again(7.1)

    def test_a_kill_by_the_worker_at_the_doubt_cap_runs_again_cautiously(self) -> None:
        self._killed_at_its_cap(cap_killed=True)

    def test_a_kill_by_the_kernel_at_the_doubt_cap_runs_again_cautiously(self) -> None:
        self._killed_at_its_cap()

    def test_a_kill_by_the_host_above_the_reservation_counts_the_same(self) -> None:
        token, _ = self._start()
        self._tick(units={token: {"alive": True, "pid": 1, "pgid": 1, "mem_gib": 5.0, "cpu_s": 3.0, "cpu_used_s": 3.0,
                                  "ema_cores": 1.0, "meas_cores": 1.0}},
                   pressure_reason="host_floor", mem_headroom_gib=0.5)
        self.assertEqual(self._shard()["state"], "ready")
        self.assertEqual([(r["anon_gib"], r["censored"]) for r in self._own_rows()], [(2.0, 0), (5.0, KILL_OWN)])
        self._tick()  # the worker confirms the kill
        self._again(5.0)

    def test_a_cancelled_one_is_not_run_again(self) -> None:
        token, _ = self._start()
        self.store.request_cancel("j", by="alice")
        self._tick(receipts={token: {"exit_code": MEMORY_KILL_EXIT, "wall_s": 5.0, "peak_gib": 7.1, "cpu_s": 5.0,
                                     "cap_gib": 7.0, "unit_oom": True, "oom_killed": True}})
        self.assertNotIn(self._shard()["state"], ("ready", "running"))
        self.assertEqual(self._counts()["kill"], 0)


class DoubtConfigTests(unittest.TestCase):
    def test_the_config_switch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            (home / "config.toml").write_text("[queues.q]\nmem_doubt = false\n", encoding="utf-8")
            self.assertFalse(load_config(home=home, allow_unsafe_fs=True).queues["q"].mem_doubt)
            (home / "config.toml").write_text("[queues.q]\nmem_doubt = 1\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                load_config(home=home, allow_unsafe_fs=True)
        self.assertTrue(QueueConfig().mem_doubt)


if __name__ == "__main__":
    unittest.main()
