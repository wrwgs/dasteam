# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A hold lasts until its shard starts (docs/scheduling.md, "The scheduler"). It was chosen anew in
each plan: in the one that found the room it had freed its shard was no longer refused, so nobody
held, and the shards before it in the fair share took the room. One shard of 9.5 cores waited 100
minutes so, and passed its check 46 times. Plans over the ticks logged for it, over a simulated full
machine, single plans, and the dispatcher's ticks."""

from __future__ import annotations

import sys
import unittest
from dataclasses import replace
from typing import Any

from cluster import Cluster, git_workspace
from dasteam.config import QueueConfig, load_config
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import Accounts, AgedHold, History, PlanResult, RunningShardView, WorkerView, plan
from dasteam.store.db import LocalStore
from test_git_source import submit_commit
from test_host_build_wait import _estimate
from test_host_trees import TempDirCase
from test_shard_placement import NOW, _job, _spec, _view

CFG = QueueConfig(max_starts_per_tick=0, aging_s=180.0)
OLD = NOW - 2 * CFG.aging_s - 10.0


def _run(sid: str, *, cores: float = 1.0, left_s: float = 30.0, host: str = "h", now: float = NOW) -> RunningShardView:
    return RunningShardView(job_id="busy", shard_id=sid, who="bob", team="default", prio="medium", writes=[], pools={}, bound_gib=0.1,
                            mem_gib=0.1, counted_cores=cores, started_at=now - 10.0, expected_s=10.0 + left_s, worker=host)


def _waits(jid: str, shards: dict[str, tuple[float, float]], *, ready_at: float = OLD, prio: str = "medium",
           pin: str | None = "h", **spec: Any) -> dict[str, Any]:
    """A job of `shards` that wait since `ready_at`: by name, cores and seconds."""
    job = _job(jid, [{**_spec(sid, expected_s=s), "cores": cores, **spec} for sid, (cores, s) in shards.items()], running=True)
    job.update(prio=prio)
    if pin is not None:
        job["manifest"]["pin"] = {"host": pin, "reason": "test"}
    for sh in job["shards"]:
        sh["ready_at"] = ready_at
    return job


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], last: AgedHold | None = None, *, now: float = NOW,
          count: int = 1, cfg: QueueConfig = CFG) -> PlanResult:
    """`count`: the starts so far; the oldest starts by its age when it is a multiple of 10."""
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], accounts=Accounts(aged_dispatches=count),
                history=History(), cfg=cfg, now=now, workers=workers, estimate=_estimate, last_hold=last)


def _started(res: PlanResult) -> list[str]:
    return [c.shard_id for c in res.starts]


def _held(res: PlanResult) -> str | None:
    return res.aged_hold_for[1] if res.aged_hold_for else None


class TestTheLoggedTicks(unittest.TestCase):
    # The ticks from the first hold of `cli` on: the seconds since then, the free cores and the
    # core budget. In the last one 9.51 cores are free for the first time; nine others took them.
    TICKS = ((0.0, 8.86, 20.74), (2.08, 0.23, 19.92), (3.03, 5.41, 21.29), (3.6, 1.87, 20.72), (4.29, 3.41, 20.80), (5.21, 0.10, 15.95),
             (6.22, 8.22, 22.0), (7.22, 0.24, 18.24), (8.05, 1.70, 19.59), (9.12, 1.43, 16.98), (9.81, 11.11, 22.0))

    def test_the_holder_starts_in_the_tick_its_cores_are_free(self) -> None:
        # Older than `cli`: a shard of 1.82 cores, and a fixture suite that runs for minutes.
        older = _waits("older", {"step": (1.82, 51.0), **{f"fixture{i}": (1.01, 60.0 + i) for i in range(40)}}, ready_at=OLD - 100.0)
        jobs = [older, _waits("cli", {"cli": (9.51, 8.1)})]
        last, held, started = None, [], []
        for at_s, free, budget in self.TICKS:
            now = NOW + at_s
            n = int(budget - free)
            running = [_run(f"r{i}", cores=(budget - free) / n, left_s=3.0, now=now) for i in range(n)]
            # The first of them ends the hold's wait in the log: `cli` was the first in line refused then.
            waiting = jobs if last is not None else [jobs[1]]
            res = _plan(waiting, [_view("h", budget, running)], last, now=now, count=3)
            last = res.aged_hold
            held.append(_held(res))
            started.append(_started(res))
        self.assertEqual(held[:-1], ["cli"] * 10)
        self.assertEqual(started[:-1], [[]] * 10)
        self.assertEqual((started[-1][0], res.aged_hold_end), ("cli", "started"))
        self.assertEqual(held[-1], "step")  # and the oldest of those that now lack room holds


class TestOnAFullMachine(unittest.TestCase):
    CORES = 16

    def test_it_starts_among_older_shards_that_refill_the_machine(self) -> None:
        """Tasks of one core and 8 s, all older, take each core that comes free."""
        now, last, real_s = NOW, None, 8.0
        running = [_run(f"r{i}", left_s=real_s * i / self.CORES - 0.1) for i in range(self.CORES)]
        fresh = 0
        while now <= NOW + 300.0:
            running = [r for r in running if r.remaining_s(now, 0.0) > 0.0 and now < r.started_at + r.expected_s]
            tasks = {f"T{fresh + i}": (1.0, real_s) for i in range(2 * self.CORES)}
            res = _plan([_waits("tasks", tasks, ready_at=OLD - 100.0), _waits("j", {"big": (9.5, 60.0)})],
                        [_view("h", float(self.CORES), running)], last, now=now)
            if "big" in _started(res):
                break
            last = res.aged_hold
            running += [replace(_run(c.shard_id, now=now), started_at=now, expected_s=real_s) for c in res.starts]
            fresh += 2 * self.CORES
            now += 1.0
        self.assertLessEqual(now - NOW, real_s, "not started when ten of the running ones had ended")


class TestOnePlan(unittest.TestCase):
    """`big` (6 cores) held room on `h`, which has 8, in the last plan."""

    LAST = AgedHold("j", "big", "h", NOW + 5.0)

    def _big(self, **kw: Any) -> dict[str, Any]:
        return _waits("j", {"big": (6.0, 60.0)}, **kw)

    def _older(self, n: int = 8, **kw: Any) -> dict[str, Any]:
        return _waits("k", {f"T{i}": (1.0, 60.0) for i in range(n)}, ready_at=OLD - 100.0, **kw)

    def test_it_starts_whatever_the_count_of_starts(self) -> None:
        for count in (1, 10):
            older = _waits("k", {"T": (1.0, 40.0), "W": (2.0, 60.0)}, ready_at=OLD - 100.0)
            res = _plan([older, self._big()], [_view("h", 8.0, [_run("r", left_s=30.0)])], self.LAST, count=count)
            # The oldest that now lacks room holds next, until `r` has ended: `T` ends too late for it.
            self.assertEqual((_started(res), _held(res), res.aged_hold_end, res.shadow_s), (["big"], "W", "started", 30.0))
            self.assertEqual(res.blocked_reasons[("k", "T")], "aged-hold")

    def test_it_is_kept_while_refused_for_room(self) -> None:
        memory = _view("h", 8.0, [_run("r")], avail_room_gib=0.05)
        cores = _view("h", 8.0, [_run("r", cores=3.0)])
        for view, why in ((cores, "cpu"), (memory, "mem")):
            for count in (1, 10):  # the oldest does not start by its age against the hold
                res = _plan([self._older(), self._big()], [view], self.LAST, count=count)
                self.assertEqual((_held(res), res.aged_hold, _started(res)), ("big", self.LAST, []))
                self.assertEqual(res.blocked_reasons[("j", "big")], why)
                self.assertIsNone(res.aged_hold_end)

    def test_it_is_kept_while_its_host_is_under_backpressure(self) -> None:
        for pressure in ("cpu_throttled", "reclaim"):
            res = _plan([self._older(), self._big()], [_view("h", 8.0, [_run("r")], backpressure=pressure)], self.LAST)
            self.assertEqual((_held(res), res.aged_hold, _started(res)), ("big", self.LAST, []))

    def test_it_is_kept_while_its_build_is_not_there(self) -> None:
        job = _job("j", [_spec("B", kind="build", expected_s=9.0), {**_spec("big", after=["B"]), "cores": 6}], states={"B": "done"}, running=True)
        job["manifest"]["pin"] = {"host": "h", "reason": "test"}
        job["build_hosts"] = [{"build_id": "B", "host": "h", "run": "B@h", "state": "running"}]
        job["shards"][1]["ready_at"] = OLD
        build = replace(_run("B@h"), job_id="j")
        res = _plan([self._older(), job], [_view("h", 8.0, [build])], self.LAST)
        self.assertEqual((_held(res), res.aged_hold), ("big", self.LAST))
        self.assertLessEqual(len(res.starts), 1)  # what leaves it its six cores

    def test_it_ends_when_the_shard_waits_for_a_pool(self) -> None:
        res = _plan([self._older(), self._big(pools={"p": 1})], [_view("h", 8.0, [replace(_run("r"), pools={"p": 1})])], self.LAST)
        self.assertEqual((_held(res), res.aged_hold_end), (None, "pool:p"))
        self.assertEqual(len(res.starts), 7)

    def test_it_ends_when_the_shard_leaves_the_queue(self) -> None:
        full = _view("h", 8.0, [_run("r", cores=8.0)])
        shard_cancelled = {**self._big(), "cancel_shards": ["big"]}
        job_cancelled = {**self._big(), "cancel_requested": True}
        running = self._big()
        running["shards"][0]["state"] = "running"
        for jobs in ([shard_cancelled], [job_cancelled], [running], [], [self._big(prio="low")]):
            res = _plan([self._older(), *jobs], [full], self.LAST)
            assert res.aged_hold is not None
            self.assertEqual((_held(res), res.aged_hold.shard_id, res.aged_hold_end), ("T0", "T0", "gone"))

    def test_it_ends_when_its_host_is_gone(self) -> None:
        other = _view("g", 8.0, [_run("r", cores=8.0, host="g")])
        for pin, end in (("h", "gone"), (None, "host")):  # no host may run it; it is placed on `g`
            res = _plan([self._older(pin="g"), self._big(pin=pin)], [other], self.LAST)
            assert res.aged_hold is not None
            self.assertEqual((_held(res), res.aged_hold.host, res.aged_hold_end), ("T0", "g", end))

    def test_a_higher_class_that_has_to_hold_takes_over(self) -> None:
        for cores, count in ((7.5, 1), (7.5, 10)):
            high = _waits("hi", {"high": (cores, 60.0)}, ready_at=NOW - CFG.aging_s - 1.0, prio="high")
            res = _plan([self._older(), self._big(), high], [_view("h", 8.0, [_run("r")])], self.LAST, count=count)
            # There is room for `big`, but it would keep the high one waiting.
            self.assertEqual((_held(res), res.aged_hold_end, _started(res)), ("high", "class", []))

    def test_a_higher_class_that_may_start_goes_first(self) -> None:
        high = _waits("hi", {"high": (2.0, 60.0)}, ready_at=NOW, prio="high")
        res = _plan([self._older(), self._big(), high], [_view("h", 8.0, [_run("r")])], self.LAST)
        self.assertEqual((_started(res), _held(res), res.aged_hold), (["high"], "big", self.LAST))
        res = _plan([self._older(), self._big(), high], [_view("h", 9.0, [_run("r")])], self.LAST)
        self.assertEqual(_started(res), ["high", "big"])
        # One of a higher class that waits for something else does not keep it from its start.
        pooled = _waits("hi", {"high": (2.0, 60.0)}, ready_at=NOW, prio="high", pools={"p": 1})
        res = _plan([self._older(), self._big(), pooled], [_view("h", 8.0, [replace(_run("r"), pools={"p": 1})])], self.LAST)
        self.assertEqual(_started(res), ["big", "T0"])

    def test_after_a_start_by_age_another_holds(self) -> None:
        """The tick that starts the oldest by its age held for nobody."""
        jobs = [self._older(1), self._big(), _waits("new", {f"N{i}": (1.0, s) for i, s in enumerate((5.0, 60.0))}, ready_at=NOW)]
        res = _plan(jobs, [_view("h", 8.0, [_run("r", cores=1.5, left_s=10.0)])], count=10)
        # `big` fits when `r` has ended: the core `T0` takes in this plan is counted.
        self.assertEqual((_started(res), _held(res), res.shadow_s), (["T0", "N0"], "big", 10.0))
        self.assertEqual(res.blocked_reasons[("new", "N1")], "aged-hold")


class TestTheDispatcher(TempDirCase):
    def test_the_hold_is_kept_from_tick_to_tick(self) -> None:
        ws, go = git_workspace(self.tmp / "ws"), self.tmp / "go"
        cfg = load_config(home=self.tmp / "home", allow_unsafe_fs=True)
        qcfg = cfg.queues["default"] = QueueConfig(git_root=str(self.tmp / "git"), aging_s=0.0, aging_every=1000, mem_reserve_gib=1.0)
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        wait = f"import pathlib, time\nwhile not pathlib.Path({str(go)!r}).exists(): time.sleep(0.05)"
        with Cluster(store, cfg, self.tmp) as c:
            c.tick_workers()
            for jid, cores, code in (("busy", 4, wait), ("j", 6, "pass")):
                raw = {"workspace": str(ws), "shards": [
                    {"id": jid, "after": [], "cmd": [sys.executable, "-c", code], "cores": cores, "expected_s": 60, "no_writes": True}]}
                manifest, _ = validate_manifest(raw, base_dir=ws, cores_budget=8, queue_cfg=qcfg)
                submit_commit(store, self.tmp / "git", manifest, job_id=jid, queue_name="default", who="alice", team="default",
                              prio="medium", label=jid)
                c.tick()
            for _ in range(3):
                c.tick()
            go.touch()
            c.run(["busy", "j"])
            ticks = c.events("tick")
        held = [t for t in ticks if t["aged_hold"] is not None]
        self.assertGreaterEqual(len(held), 4)
        self.assertEqual({tuple(t["aged_hold"]) for t in held}, {("j", "j")})
        self.assertEqual(len({(t["aged_hold_on"]["host"], t["aged_hold_on"]["promised_at"]) for t in held}), 1)
        self.assertEqual([t["aged_hold_end"] for t in ticks if "aged_hold_end" in t], ["started"])


if __name__ == "__main__":
    unittest.main()
