# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What a plan places anew (docs/scheduling.md, "What a plan places anew"): of a long backlog the
first shards of each class, those that are always placed, and the ones left longest; the others
wait where an earlier plan placed them, are started from there, and count as work ahead."""

from __future__ import annotations

import dataclasses
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from cluster import COORDINATOR
from dasteam.config import QueueConfig, load_config
from dasteam.queue import scheduler
from dasteam.queue.scheduler import (Accounts, AgedHold, CandidateShard, History, PlanEstimate, PlanResult, WorkerView,
                                     instance_id, plan)
from test_same_plan import case
from test_shard_placement import NOW, _job, _running, _spec, _view

HOSTS = (COORDINATOR, "w2")


def estimate(c: CandidateShard, _worker: str | None) -> PlanEstimate:
    return PlanEstimate(typical_gib=0.5, bound_gib=0.5, mean_gib=None, cores=float(c.spec["cores"]),
                        expected_s=float(c.spec["expected_s"]))


class Plans:
    """Plans in a row, each going on from the placements of the one before."""

    def __init__(self, jobs: list[dict[str, Any]], *, cap: int | None = 1) -> None:
        self.jobs, self.cfg = jobs, QueueConfig(max_starts_per_tick=0, placement_touch_cap=cap)
        self.now, self.last, self.asked = NOW, {}, []

    def next(self, workers: list[WorkerView], **kw: Any) -> PlanResult:
        self.asked = []

        def counted(c: CandidateShard, worker: str | None) -> PlanEstimate:
            self.asked.append(c.shard_id)
            return estimate(c, worker)

        res = plan(jobs=self.jobs, running=[r for w in workers for r in w.running], accounts=Accounts(aged_dispatches=1),
                   history=History(), cfg=self.cfg, now=self.now, workers=workers, estimate=counted, last_placed=self.last, **kw)
        self.last = res.waiting_on
        self.now += 1.0
        return res


def _full(*names: str) -> list[WorkerView]:
    """Each host of `HOSTS` with 8 cores; no core is free on `names`, two are on the others."""
    return [_view(h, 8.0, _running(h, 8 if h in names else 6, ends_in_s=500.0)) for h in HOSTS]


def _big(n: int, jid: str = "big", **spec: Any) -> dict[str, Any]:
    """A job of `n` shards of 8 cores, the first in the order, that find no room."""
    job = _job(jid, [{**_spec(f"L{i}", expected_s=60.0), "cores": 8, **spec} for i in range(n)])
    for sh in job["shards"]:
        sh["ready_at"] = NOW - 100.0
    return job


def _small(sid: str = "X", **spec: Any) -> dict[str, Any]:
    job = _job("small", [{**_spec(sid, expected_s=20.0), **spec}])
    job["shards"][0]["ready_at"] = NOW - 50.0
    return job


class TestStarvation(unittest.TestCase):
    def test_a_shard_behind_the_cap_starts_on_the_host_that_gets_room(self) -> None:
        """300 shards that cannot start stand before X, which waits on one host while the other gets
        room for it: X is placed anew, and starts there, within `PLACED_WITHIN` plans."""
        plans = Plans([_big(300), _small()])
        first = plans.next(_full(*HOSTS))
        self.assertEqual(first.placed_touched, 301)  # a new shard is placed
        at = first.placed[("small", "X")]["host"]
        workers = _full(at)
        for n in range(1, scheduler.PLACED_WITHIN + 1):
            res = plans.next(workers)
            if res.starts:
                break
            self.assertIn(("small", "X"), res.left)
            self.assertLessEqual(res.placed_touched, 1 + 301 // scheduler.PLACED_WITHIN + 1)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("X", next(h for h in HOSTS if h != at))])
        self.assertGreater(n, 1)  # it was behind the cap

    def test_every_shard_is_placed_anew_in_one_of_so_many_plans(self) -> None:
        """Also while others come, each placed when it is new, and while the backlog gets shorter."""
        plans = Plans([_big(100)])
        workers = _full(*HOSTS)
        plans.next(workers)
        since = {f"L{i}": 0 for i in range(100)}
        for n in range(3 * scheduler.PLACED_WITHIN):
            if n % 5 == 0:
                plans.jobs.append(_big(7, f"new{n}"))
            if n == 30:
                plans.jobs[0]["shards"] = plans.jobs[0]["shards"][60:]
            res = plans.next(workers)
            for sid in [sh["shard_id"] for sh in plans.jobs[0]["shards"]]:
                since[sid] = since[sid] + 1 if ("big", sid) in res.left else 0
                self.assertLess(since[sid], scheduler.PLACED_WITHIN)

    def test_a_shard_left_starts_where_it_waits_as_soon_as_there_is_room(self) -> None:
        plans = Plans([_big(300), _small()])
        at = plans.next(_full(*HOSTS)).placed[("small", "X")]["host"]
        res = plans.next(_full(*(h for h in HOSTS if h != at)))
        self.assertIn(("small", "X"), res.left)
        [x] = res.starts
        self.assertEqual((x.shard_id, x.worker, x.placed["left"]), ("X", at, 1))
        self.assertNotIn(("small", "X"), res.waiting_on)

    def test_its_start_takes_its_estimate_anew(self) -> None:
        """Between the plans a run of X showed that it needs more than the room there is: the estimate
        it was placed with does not start it."""
        plans = Plans([_big(300), _small()])
        at = plans.next(_full(*HOSTS)).placed[("small", "X")]["host"]
        with mock.patch(f"{__name__}.estimate", lambda c, w: PlanEstimate(500.0, 500.0, None, 1.0, 20.0)):
            res = plans.next(_full(*(h for h in HOSTS if h != at)))
        self.assertIn("X", plans.asked)
        self.assertEqual((res.starts, res.blocked_reasons[("small", "X")]), ([], "mem"))


class TestAlwaysPlaced(unittest.TestCase):
    def test_the_holder_is_placed(self) -> None:
        plans = Plans([_big(100), _small()])
        at = plans.next(_full(*HOSTS)).placed[("small", "X")]["host"]
        res = plans.next(_full(*HOSTS), last_hold=AgedHold("small", "X", at, NOW, NOW))
        self.assertNotIn(("small", "X"), res.left)
        self.assertNotIn("left", res.placed[("small", "X")])

    def test_the_lead_of_a_drain_is_placed(self) -> None:
        plans = Plans([_big(100), _small("E", pools={"exclusive": 1})])
        plans.next(_full(*HOSTS))
        res = plans.next(_full(*HOSTS))
        self.assertEqual(res.draining, [COORDINATOR])
        self.assertIn(("small", "E"), res.placed)
        self.assertNotIn(("small", "E"), res.left)

    def test_a_build_asked_for_is_placed(self) -> None:
        """Its row, bound to its host, asks for the builds before it in every plan."""
        job = _job("built", [_spec("B", kind="build"), _spec("T", after=["B"])], states={"B": "done"})
        row = instance_id("B", "w2")
        job["build_hosts"] = [{"build_id": "B", "host": "w2", "run": row, "state": "pending"}]
        job["shards"].append({"shard_id": row, "instance_of": "B", "state": "ready", "ready_at": NOW - 5.0})
        plans = Plans([_big(100), job])
        plans.next(_full(*HOSTS))
        with mock.patch.object(scheduler._Placement, "_ready_s", autospec=True, side_effect=scheduler._Placement._ready_s) as placed:
            res = plans.next(_full(*HOSTS))
        self.assertIn(row, [call.args[1].shard_id for call in placed.call_args_list])
        self.assertNotIn(("built", row), res.left)

    def test_a_new_shard_and_a_new_attempt_are_placed(self) -> None:
        plans = Plans([_big(100)])
        plans.next(_full(*HOSTS))
        plans.jobs.append(_small())
        self.assertNotIn(("small", "X"), plans.next(_full(*HOSTS)).left)
        self.assertIn(("small", "X"), plans.next(_full(*HOSTS)).left)
        plans.jobs[-1]["shards"][0]["ready_at"] = NOW
        self.assertNotIn(("small", "X"), plans.next(_full(*HOSTS)).left)


class TestLeft(unittest.TestCase):
    def built(self, state: str) -> dict[str, Any]:
        """A shard after a build that is in `state` on w2 and nowhere else; its job runs only there."""
        job = _job("built", [_spec("B", kind="build"), _spec("T", after=["B"])], states={"B": "done"})
        job["manifest"]["pin"] = {"host": "w2", "reason": "test"}
        job["build_hosts"] = [{"build_id": "B", "host": "w2", "run": instance_id("B", "w2"), "state": state}]
        return job

    KEY = ("built", "T")

    def test_it_keeps_its_host_its_reason_and_its_build(self) -> None:
        big = _big(100)
        big["manifest"]["pin"] = {"host": "w2", "reason": "test"}
        plans = Plans([big, self.built("pending")])
        first = plans.next(_full(*HOSTS))
        res = plans.next(_full(*HOSTS))
        self.assertIn(self.KEY, res.left)
        self.assertEqual(res.placed[self.KEY], {**first.placed[self.KEY], "left": 1})
        self.assertEqual(res.blocked_reasons[self.KEY], first.blocked_reasons[self.KEY])
        self.assertEqual((res.wanted, res.wanted_since), (first.wanted, first.wanted_since))  # the build is not withdrawn
        self.assertIn(("built", "B", "w2"), res.wanted)
        self.assertNotIn("T", plans.asked)
        # Once the build is there it may start, though nothing placed it anew.
        plans.jobs[1] = self.built("done")
        res = plans.next(_full(COORDINATOR))
        self.assertEqual([c.shard_id for c in res.starts], ["T"])

    def test_it_is_placed_anew_when_its_host_or_build_is_lost(self) -> None:
        for state, lost in (("done", "failed"), ("done", "pending"), ("pending", "failed")):
            with self.subTest(state=state, lost=lost):
                big = _big(100)
                big["manifest"]["pin"] = {"host": "w2", "reason": "test"}
                plans = Plans([big, self.built(state)])
                plans.next(_full(*HOSTS))
                plans.jobs[1] = self.built(lost)
                res = plans.next(_full(*HOSTS))
                self.assertNotIn(self.KEY, res.left)
                self.assertEqual(res.build_failed, [self.KEY] if lost == "failed" else [])
        plans = Plans([_big(100), _small()])
        at = plans.next(_full(*HOSTS)).placed[("small", "X")]["host"]
        res = plans.next([w for w in _full(*HOSTS) if w.name != at])
        self.assertNotEqual(res.placed[("small", "X")]["host"], at)

    def test_the_work_left_on_a_host_is_ahead_of_what_is_placed(self) -> None:
        """200 shards wait on one host; one that may run on both and comes after them goes to the
        other, also in the plans that leave them where they are."""
        pinned = _big(200)
        pinned["manifest"]["pin"] = {"host": COORDINATOR, "reason": "test"}
        workers = [_view(COORDINATOR, 8.0, _running(COORDINATOR, 8, ends_in_s=50.0)),
                   _view("w2", 8.0, _running("w2", 8, ends_in_s=300.0))]
        plans = Plans([pinned])
        plans.next(workers)
        plans.jobs.append(_small())  # new: placed
        res = plans.next(workers)
        self.assertGreater(len(res.left), 150)
        self.assertEqual(res.placed[("small", "X")]["host"], "w2")
        self.assertGreater(res.placed[("small", "X")]["finish_s"][COORDINATOR], 5000.0)


class TestWhatIsPlaced(unittest.TestCase):
    def test_the_cap(self) -> None:
        """The first 64 of a class whatever the room; more while there is room, up to 4 for
        each core free; as many as the setting says where it is set; and each class by itself."""
        def touched(cap: int | None, workers: list[WorkerView], jobs: list[dict[str, Any]]) -> int:
            plans = Plans(jobs, cap=cap)
            plans.next(workers)
            with mock.patch.object(scheduler, "PLACED_WITHIN", 10**9):  # one a plan
                return plans.next(workers).placed_touched - 1

        full, idle = _full(*HOSTS), [_view(h, 40.0, [], avail_room_gib=1000.0) for h in HOSTS]
        self.assertEqual(touched(None, full, [_big(500)]), 64)
        self.assertEqual(touched(10, full, [_big(500)]), 10)
        self.assertEqual(touched(100, full, [_big(500)]), 100)  # as set, whatever the room
        tiny = {"cores": 0.01, "pools": {"none": 2}}  # there is room, and a pool that does not take them
        self.assertEqual(touched(None, idle, [_big(500, **tiny)]), 320)
        self.assertEqual(touched(100, idle, [_big(500, **tiny)]), 100)
        low = [_view(h, 40.0, [], avail_room_gib=0.0) for h in HOSTS]
        self.assertEqual(touched(None, low, [_big(500, **tiny)]), 64)  # cores, but no memory
        pinned = _big(500, "pinned")
        pinned["manifest"]["pin"] = {"host": "w2", "reason": "test"}
        self.assertEqual(touched(None, full, [_big(500), pinned]), 128)

    def test_the_setting_turns_the_bound_off(self) -> None:
        """With 1000000, which docs/queue.md names, every plan places every shard, on full machines too."""
        plans = Plans([_big(500)], cap=1000000)
        for _ in range(3):
            res = plans.next(_full(*HOSTS))
            self.assertEqual((res.placed_touched, res.left), (500, {}))

    def test_a_short_backlog_is_planned_as_if_all_were_placed(self) -> None:
        """Seeded plans with fewer shards than the cap: the last plan's placements change nothing."""
        met = 0
        for seed in range(150):
            first = plan(**case(seed))
            want = plan(**case(seed))
            with mock.patch.object(scheduler, "PLACE_LEAST", 200):  # more than any of them has
                got = plan(**case(seed), last_placed=first.waiting_on)
            self.assertEqual(got.left, {})
            met += len(first.waiting_on)
            for f in dataclasses.fields(PlanResult):
                if f.name != "starts":
                    self.assertEqual(getattr(got, f.name), getattr(want, f.name), f"{seed}: {f.name}")
            self.assertEqual([(c.job_id, c.shard_id, c.worker, c.placed) for c in got.starts],
                             [(c.job_id, c.shard_id, c.worker, c.placed) for c in want.starts], seed)
        self.assertGreater(met, 1000)


class TestSetting(unittest.TestCase):
    def load(self, line: str) -> QueueConfig:
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "config.toml").write_text(f"[queues.q]\n{line}\n", encoding="utf-8")
            env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
            with mock.patch.dict(os.environ, {**env, "XDG_CONFIG_HOME": tmp}, clear=True):
                return load_config(home=Path(tmp)).queues["q"]

    def test_the_cap_is_read(self) -> None:
        self.assertIsNone(self.load("").placement_touch_cap)
        self.assertEqual(self.load("placement_touch_cap = 200").placement_touch_cap, 200)
        for bad in ("0", "-1", "1.5", "true", '"64"'):
            with self.subTest(bad), self.assertRaisesRegex(ValueError, "placement_touch_cap"):
                self.load(f"placement_touch_cap = {bad}")


if __name__ == "__main__":
    unittest.main()
