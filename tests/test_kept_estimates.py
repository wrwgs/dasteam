# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What the planner keeps of a waiting shard from tick to tick, and what makes it read that again.

An estimate (`Estimator.estimate`) is kept while every input it was made from is the same: here each
input changes alone, and the estimate is read again exactly then (docs/scheduling.md, "What a plan
keeps"). Over random histories the kept estimates are those of the plain rule, which reads all of
them again whenever a margin moves. Of the builds before a shard nothing is kept: each plan finds
them once per set of builds and host."""

from __future__ import annotations

import collections
import contextlib
import io
import random
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.machine_names import MachineNames
from dasteam.queue import mem_spread, scheduler
from dasteam.queue.estimator import Estimator
from dasteam.queue.predictor import ModelPredictor
from dasteam.queue.scheduler import Accounts, CandidateShard, History, PlanEstimate, RunningShardView, WorkerView, instance_id, plan
from test_archive_placement import _backlog, _from_home, _plan as _archive_plan, _workers
from test_same_plan import QUEUE, PlainEstimates, decided, tiny_weights
from test_shard_placement import NOW, _job, _spec

T0 = 1_000_000.0
ROLL = (1.0, 2.0, 1.0, 2.0, 60.0, 120.0, 1.0, 2.0)


def shard_spec(command: str, family: str = "f0", **more: Any) -> dict[str, Any]:
    return {"id": command, "cmd": ["run", command], "key_exact": command, "key_family": family, "cores": 2, "expected_s": 30.0,
            "workspace": tempfile.gettempdir(), **more}


class Kept(unittest.TestCase):
    """An estimator with weights, 60 scored runs and a history of 400 runs of commands `c0`..`c7` in the
    families `f0` and `f1`, of which a private spread follows."""

    QCFG: dict[str, Any] = {"private_memory_admission": True, "memory_predictor": "history", "workload_identity": True}

    def setUp(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.rng = random.Random(10053)
        cfg = load_config(home=Path(td.name), allow_unsafe_fs=True)
        self.home = cfg.home
        self.qcfg = cfg.queues[QUEUE] = QueueConfig(predictor="model", **self.QCFG)
        tiny_weights(cfg.home, self.rng, 1)
        self.est = Estimator(cfg, self.qcfg, QUEUE, MachineNames())
        self.addCleanup(self.est.close)
        self.now, self.next_id = T0, 1
        self.score(60)
        self.history = History([self.run_of(f"c{i % 8}", at=T0 - 5000 + i) for i in range(400)], self.qcfg)
        self.attempts: dict[tuple[str, str], int] = {}
        self.reads: collections.Counter[str] = collections.Counter()
        for name in ("from_roll", "roll"):
            def counted(pred: Any, *a: Any, real: Any = getattr(ModelPredictor, name), name: str = name) -> Any:
                self.reads[name] += 1
                return real(pred, *a)
            patcher = mock.patch.object(ModelPredictor, name, counted)
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_of(self, command: str, *, at: float, family: str | None = None, **more: Any) -> dict[str, Any]:
        self.next_id += 1
        peak = self.rng.uniform(0.5, 4)
        return {"id": self.next_id, "key_exact": command, "key_family": family or f"f{int(command[1:]) % 2}", "anon_gib": peak,
                "mean_gib": 0.6 * peak, "typ_gib": 1.2, "mean_cores": self.rng.uniform(0.3, 3), "wall_s": self.rng.uniform(5, 200),
                "exit_code": 0, "recorded_at": at, "cpu_contended": 0, "private_peak_v1_gib": 0.7 * peak,
                "mapped_peak_v1_gib": 0.4, "private_source_v1": "rss_adjusted", **more}

    def score(self, n: int = 1, high: float = 2.0) -> None:
        """Runs whose outcome moves the calibrator's margins."""
        for _ in range(n):
            self.est.switch.calibrator.add(self.now - 1.0, ROLL, (self.rng.uniform(1, high), self.rng.uniform(1, high), 90.0))

    def cand(self, spec: dict[str, Any]) -> CandidateShard:
        return CandidateShard(job_id="j", shard_id=spec["id"], who="a", team="default", prio="medium", spec=spec, ready_at=0.0,
                              bound_gib=0.0, need_cores=0.0, expected_s=0.0)

    def tick(self, *specs: dict[str, Any], worker: str = "m0") -> tuple[int, int, list[PlanEstimate]]:
        """One tick that asks the estimate of each spec twice: how many were read against the history,
        and rolled, and the estimates."""
        self.reads.clear()
        self.now += 1.0
        for s in specs:
            self.attempts.setdefault(("j", s["id"]), 1)
        self.est.prepare(self.history, self.now, self.attempts, {})
        got = [self.est.estimate(self.cand(s), worker) for s in specs for _ in range(2)]
        self.assertEqual(got[::2], got[1::2])
        return self.reads["from_roll"], self.reads["roll"], got[::2]


class TestInputs(Kept):
    SPEC = shard_spec("c0")

    def setUp(self) -> None:
        super().setUp()
        self.first = self.tick(self.SPEC)
        self.assertEqual(self.first[:2], (1, 1))
        self.assertEqual(self.first[2][0].src, "private")
        self.assertEqual(self.tick(self.SPEC), (0, 0, self.first[2]))  # nothing changed: kept

    def advance(self, *rows: dict[str, Any], drop: int = 0) -> None:
        cutoff = self.history.rows[drop]["recorded_at"] if drop else 0.0
        self.assertTrue(self.history.advance(list(rows), cutoff))

    def again(self, reads: int = 1, rolls: int = 0, spec: dict[str, Any] = SPEC, **kw: Any) -> None:
        """The next tick reads the estimate again (`reads`), and later ones do not, but for one new roll
        where the default's estimate, an input of the roll, has moved."""
        self.assertEqual(self.tick(spec, **kw)[:2], (reads, rolls))
        self.assertIn(self.tick(spec, **kw)[:2], [(0, 0), (1, 1)])
        self.assertEqual(self.tick(spec, **kw)[:2], (0, 0))

    def test_a_run_of_its_command(self) -> None:
        self.advance(self.run_of("c0", at=self.now))
        self.again()

    def test_a_run_of_its_family(self) -> None:
        self.advance(self.run_of("c2", at=self.now))
        self.again()

    def test_a_run_of_its_workload(self) -> None:
        """A run of another command and family with the same workload, whose memory it is planned with."""
        spec = shard_spec("c0", key_workload="w")
        self.advance(self.run_of("c0", at=self.now, key_workload="w"))
        self.again(rolls=0, spec=spec)
        self.advance(self.run_of("c1", at=self.now, key_workload="w"))
        self.again(spec=spec)

    def test_a_run_of_neither(self) -> None:
        self.advance(self.run_of("c1", at=self.now))
        self.assertEqual(self.tick(self.SPEC), (0, 0, self.first[2]))

    def test_a_run_of_its_command_leaves_the_window(self) -> None:
        self.advance(drop=1)  # the first run held is one of `c0`
        self.again()

    def test_the_fit_of_all_runs(self) -> None:
        """It is made again once per `GLOBAL_EVERY` runs, here with none of the family among them."""
        before = self.history.shard_inputs_version(self.SPEC)
        self.advance(*(self.run_of("c1", at=self.now) for _ in range(200)))
        self.assertEqual(self.history.shard_inputs_version(self.SPEC)[:6], before[:6])
        self.again()

    def test_a_run_its_private_typicals_were_made_from_leaves_the_window(self) -> None:
        """The version may be the same then. Today's rule reads such an estimate with the next margin."""
        kept = self.est._memo[("j", "c0", 1, "m0")]
        self.assertIsNotNone(kept.rests)
        self.history._private.first = int(kept.rests[1]) + 1
        self.assertEqual(self.tick(self.SPEC)[:2], (0, 0))
        self.score(high=9.0)
        with mock.patch.object(History, "advance", side_effect=AssertionError):
            self.assertEqual(self.tick(self.SPEC)[:2], (1, 0))

    def test_the_margins(self) -> None:
        """They move the high peak alone: no estimate reads it whose memory comes from a spread."""
        before = self.est.switch.calibrator.margins(self.now)
        self.score(20, high=9.0)
        self.assertEqual(self.tick(self.SPEC), (0, 0, self.first[2]))
        self.assertNotEqual(self.est.switch.calibrator.margins(self.now), before)

    def test_the_margins_of_a_command_the_runs_of_all_stand_for(self) -> None:
        """A command without runs of its own or its family is planned with the runs of all, which its
        version leaves out: a margin that moves reads it again."""
        new = shard_spec("new", "none")
        self.tick(new)
        self.assertIsNone(self.est._memo[("j", "new", 1, "m0")].rests)
        self.score(20, high=9.0)
        self.again(spec=new)

    def test_another_history(self) -> None:
        """Built anew with the same runs, as after a run of the store was changed: read again with
        the next margin only, as before."""
        self.history = History(self.history.rows, self.qcfg)
        self.assertEqual(self.tick(self.SPEC)[:2], (0, 0))
        self.score(20, high=9.0)
        self.again()

    def test_the_attempt(self) -> None:
        self.attempts[("j", "c0")] = 2
        self.again(rolls=1)

    def test_the_machine(self) -> None:
        self.again(rolls=1, worker="m1")

    def test_the_weights(self) -> None:
        """New weights roll it again, the oldest rolls first (`REFRESH_ROLLS`)."""
        tiny_weights(self.home, self.rng, 2)
        self.again(rolls=1)

    def test_an_instance_row_keeps_no_more_than_before(self) -> None:
        """Its spec may change while it waits (built there, or fetched), so a margin reads it again."""
        row = shard_spec("c0", instance_of="B")
        row["id"] = "B@m0"
        self.tick(row)
        self.score(20, high=9.0)
        self.again(spec=row)

    def test_the_record_of_a_build(self) -> None:
        """`History.built_on` and the figures of a build are not kept: each call reads them."""
        spec = shard_spec("c0", kind="build", build_inputs="tree")
        self.assertFalse(self.tick(spec)[2][0].outputs_there)
        self.advance(self.run_of("c1", at=self.now, worker="m0", build_inputs="tree"))  # of another command
        reads, rolls, (est,) = self.tick(spec)
        self.assertEqual((reads, rolls, est.outputs_there), (0, 0, True))
        self.assertFalse(self.tick(spec, worker="m1")[2][0].outputs_there)


class TestMarginsThatCount(Kept):
    """Without a spread the model's high peak is the reservation, and the margins move it."""

    QCFG = {}

    def test_read_again(self) -> None:
        self.history = History([], self.qcfg)
        spec = shard_spec("c0")
        self.tick(spec)
        self.score(20, high=9.0)
        reads, rolls, (est,) = self.tick(spec)
        self.assertEqual((reads, rolls), (1, 0))
        self.score(60, high=99.0)
        self.assertGreater(self.tick(spec)[2][0].bound_gib, est.bound_gib)


class TestRandomHistories(Kept):
    """Runs of commands with and without runs before enter and leave a short window while the margins
    move: every tick each kept estimate is the plain rule's (`PlainEstimates`)."""

    def ticks(self, n: int) -> collections.Counter[str]:
        specs = [shard_spec(f"c{i}", f"f{i % 6}", key_workload=f"w{i % 5}", profile=f"p{i % 3}",
                            **({"mem_gib": 1.0} if i % 4 == 0 else {})) for i in range(12)]
        specs += [shard_spec(f"n{i}", f"rare{i % 2}") for i in range(3)]
        self.attempts = {("j", s["id"]): 1 for s in specs}
        plain, plain_estimate, met = PlainEstimates(self.est), None, collections.Counter()
        real = self.est._plan_estimator

        def both(pred: Any, src: str, history: History, attempts: Any, stats: Any) -> Any:
            nonlocal plain_estimate
            self.assertEqual(src, "model")
            plain_estimate = plain.tick(pred, history, attempts)
            return real(pred, src, history, attempts, stats)

        self.history = History([self.run_of(f"c{i}", at=T0 - 5000 + k, family=f"f{i % 6}", key_workload=f"w{i % 5}")
                                for k, i in enumerate(self.rng.choices(range(10), k=400))], self.qcfg)
        # The fit of all runs is of the last 100, so that runs before them, of which their typicals
        # were made, leave the window without a change of its version.
        with mock.patch.object(self.est, "_plan_estimator", both), mock.patch.object(mem_spread, "W_ALL", 100):
            for k in range(n):
                self.now += 10.0
                rows = [self.run_of(f"c{i}", at=self.now, family=f"f{i % 6}", key_workload=f"w{i % 5}",
                                    **({"censored": 1, "exit_code": 137} if self.rng.random() < 0.05 else {}),
                                    **({"private_source_v1": "sampled_only"} if self.rng.random() < 0.3 else {}))
                        for i in self.rng.choices(range(10), k=self.rng.choice([0, 0, 0, 1, 2]))]
                if self.rng.random() < 0.1:
                    rows.append(self.run_of("n0", at=self.now, family="rare0"))
                first = self.history.rows[0]["recorded_at"]
                self.assertTrue(self.history.advance(rows, first + self.rng.choice([0.0, 0.0, 0.0, 1.0])))
                if k % 3:
                    self.score(3, high=self.rng.uniform(1.5, 6.0))
                if k % 40 == 39:
                    self.history = History(self.history.rows, self.qcfg)
                self.est.prepare(self.history, self.now, self.attempts, {})
                for s in specs:
                    for m in ("m0", "m1"):
                        got, want = self.est.estimate(self.cand(s), m), plain_estimate(self.cand(s), m)
                        self.assertEqual(got, want, f"tick {k}: {s['id']} on {m}")
                        kept, there = self.est._memo[("j", s["id"], 1, m)], plain.memo[("j", s["id"], 1, m)]
                        self.assertEqual(kept._replace(rests=None), there)
                        met["rests on more"] += kept.rests is None
        met["read"], met["read by the plain rule"] = self.reads["from_roll"], plain.rolled + plain.read
        return met

    def test_the_plain_rules_estimates(self) -> None:
        met = self.ticks(400)
        self.assertLess(met["read"], 0.7 * met["read by the plain rule"], met)
        self.assertGreater(met["rests on more"], 100, met)

    def test_it_fails_without_the_run_the_typicals_rest_on(self) -> None:
        """The control: with every private typical taken to stand, a kept estimate is not the plain one."""
        with mock.patch.object(History, "holds_from", lambda self, oldest: True), self.assertRaises(AssertionError):
            self.ticks(400)


class TestRandomHistoriesOfTheModel(TestRandomHistories):
    QCFG = {"private_memory_admission": True, "workload_identity": True}


class TestLimitOfTheMachine(unittest.TestCase):
    def test_a_plan_applies_the_limit_as_it_is(self) -> None:
        """The CPU limit a worker sets is no input of the kept estimate: each plan applies it."""
        asked: collections.Counter[str] = collections.Counter()

        def estimate(c: Any, worker: str | None) -> PlanEstimate:
            asked[c.shard_id] += 1
            return PlanEstimate(typical_gib=1.0, bound_gib=1.0, mean_gib=None, cores=4.0, expected_s=100.0)

        def cores(factor: float) -> float:
            w = WorkerView(name="m0", checkouts=True, cpu_budget=16.0, avail_room_gib=60.0, shard_cpu_cap_factor=factor)
            res = plan(jobs=[_job("j", [_spec("T", expected_s=30.0)])], running=[], accounts=Accounts(), history=History(), now=NOW,
                       workers=[w], cfg=QueueConfig(), estimate=estimate)
            return res.starts[0].need_cores

        self.assertEqual([cores(f) for f in (0.0, 2.0, 3.0, 0.0)], [4.0, 2.0, 3.0, 4.0])


class TestBuildsOfAPlan(unittest.TestCase):
    HOSTS = ("m0", "m1")

    def plan(self, states: dict[tuple[str, str], str], *, shards: int = 40, ended: str | None = None) -> tuple[Any, int]:
        """A plan of `shards` tasks after the builds B0 and B1, whose rows are in `states`: its result
        and how often it looked up a build on a host."""
        job = _job("j", [_spec("B0", kind="build"), _spec("B1", kind="build", after=["B0"]),
                         *({**_spec(f"T{i}", after=["B1"]), "always": True} for i in range(shards))],
                   states={"B0": "done", "B1": ended or "done"})
        job["build_hosts"] = [{"build_id": b, "host": h, "run": instance_id(b, h), "state": st} for (b, h), st in states.items()]
        asked = 0
        real = scheduler.build_outputs

        def counted(*a: Any) -> Any:
            state = real(*a)

            def ask(*key: str) -> Any:
                nonlocal asked
                asked += 1
                return state(*key)
            return ask

        with mock.patch.object(scheduler, "build_outputs", counted):
            res = plan(jobs=[job], running=[], accounts=Accounts(), history=History(), now=NOW, cfg=QueueConfig(max_starts_per_tick=0),
                       workers=[WorkerView(name=h, checkouts=True, cpu_budget=8.0, avail_room_gib=60.0) for h in self.HOSTS],
                       estimate=lambda c, w: PlanEstimate(1.0, 1.0, None, 1.0, 400.0 if c.shard_id[0] == "B" else 20.0))
        return res, asked

    def test_each_plan_reads_the_rows(self) -> None:
        """A row of a build that changed is seen by the next plan: nothing of it is kept."""
        there = {("B0", "m0"): "done", ("B1", "m0"): "done"}
        self.assertEqual({p["host"] for p in self.plan(there)[0].placed.values()}, {"m0"})
        self.assertGreater(len({p["host"] for p in self.plan({**there, ("B0", "m1"): "done", ("B1", "m1"): "done"})[0].placed.values()}), 1)
        failed = self.plan({(b, h): "failed" for b in ("B0", "B1") for h in self.HOSTS})[0]
        self.assertEqual(len(failed.build_failed), 40)

    def test_a_build_that_ended_without_outputs_is_not_waited_for(self) -> None:
        """The builds before a shard are kept with the manifest, those that count are the plan's."""
        res, _ = self.plan({("B0", "m0"): "done"}, ended="failed")
        self.assertEqual(res.build_failed, [])
        self.assertTrue(res.starts)
        self.assertNotIn("host-build", res.blocked_reasons.values())

    def test_once_for_all_shards_with_the_same_builds(self) -> None:
        there = {(b, h): "done" for b in ("B0", "B1") for h in self.HOSTS}
        few, many = self.plan(there, shards=10)[1], self.plan(there, shards=200)[1]
        self.assertLessEqual(many, few + 2 * 200)  # `wanted`, one lookup of each build per placed shard
        self.assertLess(few, 4 * 10)


class TestAsksInTheLog(unittest.TestCase):
    """What a build asked for needs on its host, and why that host does not take it now."""

    def ask(self, *, busy: float = 0.5, **worker: Any) -> dict[str, Any]:
        job = _job("j", [_spec("B", kind="build"), _spec("T", after=["B"])], states={"B": "done"})
        job["build_hosts"] = []
        runs = RunningShardView(job_id="busy", shard_id="r", who="b", team="default", prio="medium", writes=[], pools={}, bound_gib=1.0,
                                mem_gib=1.0, counted_cores=busy, started_at=NOW - 5.0, expected_s=60.0, worker="m0")
        w = WorkerView(name="m0", checkouts=True, cpu_budget=8.0, cpu_used=busy, avail_room_gib=60.0, running=[runs], **worker)
        res = plan(jobs=[job], running=[runs], accounts=Accounts(), history=History(), now=NOW, workers=[w], cfg=QueueConfig(),
                   estimate=lambda c, _: PlanEstimate(3.0, 3.0, None, 3.0 if c.shard_id == "B" else 0.5, 60.0))
        self.assertEqual(res.placed_touched, 1)
        return res.asked_by[("j", "B", "m0")]

    def test_the_reason_is_the_rules(self) -> None:
        free = self.ask()
        self.assertEqual((free["need_cores"], free["not_now"]), (3.0, None))
        self.assertGreaterEqual(free["need_gib"], 3.0)
        self.assertEqual(self.ask(busy=7.9)["not_now"], "cpu")
        self.assertEqual(self.ask(backpressure="swapping")["not_now"], "swapping")

    NOTES = {"need_cores", "need_gib", "not_now"}

    def fetched(self, note_asks: Any) -> tuple[dict[str, Any], str]:
        """A plan of a backlog that has its build fetched to two machines, with `note_asks` as given:
        all it decided and reports, and what it printed."""
        said = io.StringIO()
        with mock.patch.object(scheduler._Placement, "note_asks", note_asks), contextlib.redirect_stderr(said):
            res = _archive_plan([_backlog(80)], _workers("mac2", "mac3"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(len(res.fetch), 2)
        self.assertEqual(res.asked_by.keys(), res.fetch.keys())
        return decided(res), said.getvalue()

    def test_notes_that_fail_do_not_fail_the_plan(self) -> None:
        """A field of the log is never worth a tick: the plan is the one without the notes."""
        real = scheduler._Placement.note_asks

        def without_sources(p: Any, *a: Any) -> None:
            p.sources.clear()  # a fetch that `_fetch_s` did not choose
            real(p, *a)

        def failing(p: Any, *a: Any) -> None:
            check = p.plan._aged_check

            def noted_then_failed(*b: Any) -> Any:
                check(*b)  # it leaves its reasons per host in `host_why`
                raise RuntimeError("no reason")
            p.sources.update({key: (src, 0.0) for key, src in p.plan.res.fetch.items()})
            with mock.patch.object(p.plan, "_aged_check", noted_then_failed):
                real(p, *a)

        self.enterContext(mock.patch.object(scheduler._Placement, "asks_failed", False))
        bare, _ = self.fetched(lambda p, *a: None)
        for by in bare["asked_by"].values():
            self.assertFalse(self.NOTES & by.keys())
        noted, said = self.fetched(real)
        self.assertEqual(said, "")
        for by in noted["asked_by"].values():
            self.assertEqual(by["not_now"], "host-build")
        self.assertEqual(self.fetched(without_sources), (bare, ""))
        got, said = self.fetched(failing)
        self.assertEqual(got, bare)
        self.assertEqual(said.count("\n"), 1)  # once, of two builds
        self.assertIn("RuntimeError('no reason')", said)
        self.assertEqual(self.fetched(failing), (bare, ""))  # nor by the next plan


if __name__ == "__main__":
    unittest.main()
