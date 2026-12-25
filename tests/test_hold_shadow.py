# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A hold waits for the planned ends of the running shards (docs/scheduling.md, "The scheduler").
Placement takes no running shard to end in less than 5 s; with that in a hold's shadow time, every
shard of 5 s or less ended "before the held shard could start", in each tick anew, and a machine
full of them never freed the room held. Plans over a simulated full machine, and single plans."""

from __future__ import annotations

import dataclasses
import unittest
from typing import Any

from dasteam.queue.scheduler import RunningShardView
from test_host_build_wait import CFG, CORES, _full, _plan, _run
from test_shard_placement import NOW, _job, _spec

HELD_CORES = 6
OLD = NOW - 2 * CFG.aging_s - 10.0


def _held(cores: int = HELD_CORES) -> dict[str, Any]:
    job = _job("j", [_spec("big", cores=cores, expected_s=60.0)], running=True)
    job["shards"][0]["ready_at"] = OLD
    return job


def _tasks(n: int, planned_s: float, first: int = 0) -> dict[str, Any]:
    """Tasks of one core, ready after `big`."""
    job = _job("k", [_spec(f"T{first + i}", expected_s=planned_s) for i in range(n)], running=True)
    for sh in job["shards"]:
        sh["ready_at"] = NOW - 1.0
    return job


def _started_after(planned_s: float, real_s: float, most_s: float = 300.0) -> float | None:
    """A machine full of tasks that end one after another, refilled each second by more of them:
    when `big` starts, None when not in `most_s`."""
    now, fresh = NOW, 0
    running = [_run("old", f"r{i}", NOW - real_s * i / CORES, expected_s=planned_s) for i in range(CORES)]
    while now <= NOW + most_s:
        running = [r for r in running if now - r.started_at < real_s]
        res = _plan([_held(), _tasks(CORES + 4, planned_s, fresh)], running, now)
        for c in res.starts:
            if c.shard_id == "big":
                return now - NOW
            running.append(_run("k", c.shard_id, now, expected_s=planned_s))
        fresh += CORES + 4
        now += 1.0
    return None


class TestOnAFullMachine(unittest.TestCase):
    def test_short_tasks_do_not_pass_a_hold_for_ever(self) -> None:
        # Six of the sixteen end within 6/16 of their run; the tick after sees it.
        waited = _started_after(4.9, 4.9)
        assert waited is not None, "not started in 300 s"
        self.assertLessEqual(waited, 4.9 * HELD_CORES / CORES + 1.0)

    def test_nor_do_tasks_that_run_past_their_plan(self) -> None:
        waited = _started_after(4.9, 8.0)
        assert waited is not None, "not started in 300 s"
        self.assertLessEqual(waited, 8.0)  # what runs has ended; nothing took its place


class TestOnePlan(unittest.TestCase):
    def _shadow(self, running: list[RunningShardView], task_s: float) -> tuple[float | None, int]:
        res = _plan([_held(), _tasks(20, task_s)], running)
        self.assertEqual(res.aged_hold_for, ("j", "big"))
        return res.shadow_s, len(res.starts)

    def test_a_shorter_shard_still_starts_within_the_shadow(self) -> None:
        ends = [_run("old", f"r{i}", NOW, expected_s=3.0) for i in range(CORES - 2)]  # two cores are free
        self.assertEqual(self._shadow(ends, 2.9), (3.0, 2))
        self.assertEqual(self._shadow(ends, 3.1), (3.0, 0))

    def test_a_shard_past_its_plan_is_taken_to_end_now(self) -> None:
        late = [_run("old", f"r{i}", NOW - 50.0, expected_s=40.0) for i in range(CORES - 2)]
        self.assertEqual(self._shadow(late, 0.5), (0.0, 0))
        # What leaves `big` its room starts all the same.
        res = _plan([_held(cores=8), _tasks(20, 30.0)], late[:7])
        self.assertEqual({c.shard_id for c in res.starts} >= {"big"}, True)

    def test_a_timeout_ends_a_shard_before_its_plan(self) -> None:
        r = dataclasses.replace(_run("old", "r", NOW - 10.0, expected_s=60.0), timeout_s=30.0)
        self.assertEqual([r.planned_remaining_s(NOW + s) for s in (0.0, 19.0, 21.0)], [20.0, 1.0, 0.0])

    def test_placement_keeps_its_least_remaining_time(self) -> None:
        late = [_run("old", f"r{i}", NOW - 39.0, expected_s=40.0) for i in range(CORES)]
        self.assertEqual({r.remaining_s(NOW) for r in late}, {5.0})
        res = _plan([_held()], late)
        self.assertEqual((res.shadow_s, res.placed[("j", "big")]["start_s"]), (1.0, 5.0))
        self.assertEqual(_full(NOW)[0].remaining_s(NOW), _full(NOW)[0].planned_remaining_s(NOW))


if __name__ == "__main__":
    unittest.main()
