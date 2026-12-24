# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The work of one plan at a large backlog, counted and not timed: calls made and history rows read.

The planner was made fast several times and grew slow again each time on a path no test counted: the
placement's memory walk (2026-12-18), then the history lookups behind each estimate (2026-12-23: 18
to 30 s a tick with 800 shards waiting, each estimate reading all 21,000 runs of the family anew).
So these tests bound everything a plan does, whatever function does it, over the backlogs that were
slow: shards that wait for a machine that takes only them, for a pinned machine, for a build on
their host and for room, and a tick that starts hundreds. A count above its bound is a path whose
work grows with the backlog or the history; find it (`cProfile` over `plan`) before raising one."""

from __future__ import annotations

import sys
import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import (Accounts, CandidateShard, History, PlanEstimate, PlanResult, WorkerView,
                                     default_plan_estimate, plan)

NOW = 1_800_000_000.0
WS = "/ws"
READS = [0]


class Row(dict):
    """A run of the history that counts the reads of its fields."""

    def get(self, key: Any, default: Any = None) -> Any:
        READS[0] += 1
        return super().get(key, default)

    def __getitem__(self, key: Any) -> Any:
        READS[0] += 1
        return super().__getitem__(key)


def history(runs: int) -> History:
    """`runs` runs of one family, each of its own command, as a sweep over many inputs records them."""
    cfg = QueueConfig(private_memory_admission=True, memory_predictor="history", max_starts_per_tick=0)
    return History([Row(id=i + 1, key_exact=f"sweep {i}", key_family="sweep", anon_gib=1.0 + i % 7 / 10, mean_gib=0.5,
                        typ_gib=1.0, mean_cores=1.0, wall_s=30.0 + i % 5, exit_code=0, recorded_at=NOW - runs + i,
                        private_source_v1="rss_adjusted", private_peak_v1_gib=0.5 + i % 3 / 10, mapped_peak_v1_gib=0.4)
                    for i in range(runs)], cfg)


def job(jid: str, n: int, *, after_build: bool = False, **manifest: Any) -> dict[str, Any]:
    """A job of `n` ready shards, each of its own command without runs; `after_build`: after a build
    done on no machine that is online, so that they wait for it on their host."""
    def spec(sid: str, kind: str, after: list[str]) -> dict[str, Any]:
        return {"id": sid, "kind": kind, "cmd": ["sweep", jid, sid], "cwd": WS, "cores": 1, "expected_s": 30.0,
                "mem_gib": None, "writes": [f"{WS}/out"] if kind == "build" else [], "pools": {}, "after": after,
                "requires": list(manifest.get("requires") or []), "key_exact": f"{jid} {sid}", "key_family": "sweep"}

    shards = [spec("B", "build", [])] if after_build else []
    shards += [spec(f"T{i}", "task", ["B"] if after_build else []) for i in range(n)]
    source = {"project": "ws", "commit": "0" * 40, "tree": jid.ljust(40, "0"), "root": WS, "writes": {}}
    return {"id": jid, "state": "running", "prio": "medium", "who": "alice", "team": "default", "created_at": NOW - 60,
            "manifest": {"workspace": WS, "source": source, "shards": shards,
                         **({"pin": manifest["pin"]} if "pin" in manifest else {})},
            "shards": [{"shard_id": s["id"], "state": "done" if s["kind"] == "build" else "ready", "ready_at": NOW - 60}
                       for s in shards]}


def workers(cores: float, room_gib: float) -> list[WorkerView]:
    """Three machines for any shard and one, idle, that takes only what requires `lab`."""
    return [WorkerView(name=f"m{i}", checkouts=True, cpu_budget=cores, avail_room_gib=room_gib, max_starts=0)
            for i in range(3)] + [
        WorkerView(name="lab", checkouts=True, cpu_budget=16.0, avail_room_gib=60.0, max_starts=0,
                   capabilities=frozenset({"lab"}), only=frozenset({"lab"}))]


class Work:
    """What one plan of `jobs` did: `calls` made (of Python and C functions), history fields `reads`,
    `estimates` asked. Estimates are made per shard and machine, as the learned model's are."""

    def __init__(self, jobs: list[dict[str, Any]], hist: History, views: list[WorkerView]) -> None:
        self.calls = self.estimates = 0

        def estimate(c: CandidateShard, worker: str | None) -> PlanEstimate:
            self.estimates += 1
            return default_plan_estimate(hist, c.spec)

        def count(_frame: Any, event: str, _arg: Any) -> None:
            if event in ("call", "c_call"):
                self.calls += 1

        READS[0] = 0
        before = sys.getprofile()
        sys.setprofile(count)
        try:
            self.res: PlanResult = plan(jobs=jobs, running=[], accounts=Accounts(), history=hist, cfg=hist.cfg, now=NOW,
                                        workers=views, estimate=estimate)
        finally:
            sys.setprofile(before)
        self.reads = READS[0]

    def waits(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for why in self.res.blocked_reasons.values():
            out[why] = out.get(why, 0) + 1
        return out


def backlogs(n: int) -> dict[str, list[dict[str, Any]]]:
    """`n` waiting shards of each kind that was slow, and a mix."""
    return {
        "pinned to a machine that is away": [job("p", n, pin={"host": "away"})],
        "pinned to one busy machine": [job("q", n, pin={"host": "m0"})],
        "waiting for a build on their host": [job("b", n, after_build=True)],
        "waiting for room": [job("r", n)],
        "mixed": [job("p", n // 4, pin={"host": "away"}), job("q", n // 4, pin={"host": "m0"}),
                  job("b", n // 4, after_build=True), job("r", n // 4)],
    }


N = 800
# Python 3.13: 180 to 2,600 calls per shard. Older Pythons also count a call per comprehension.
CALLS_PER_SHARD = 3500


class TestPlanWork(unittest.TestCase):
    def test_a_plan_reads_the_history_once_not_once_per_shard(self) -> None:
        runs = 5000
        for what, jobs in backlogs(N).items():
            with self.subTest(what):
                work = Work(jobs, history(runs), workers(2.0, 8.0))
                self.assertGreater(sum(work.waits().values()), N * 0.9)
                # Each field of a run read a few times for the whole plan. One lookup that filters
                # the family's runs for each shard alone reads N * runs = 4,000,000.
                self.assertLess(work.reads, 40 * runs + 100 * N, f"{work.reads} reads, {work.estimates} estimates")

    def test_the_calls_of_a_plan_are_bounded_per_waiting_shard(self) -> None:
        for what, jobs in backlogs(N).items():
            with self.subTest(what):
                hist = history(100)
                Work(jobs, hist, workers(2.0, 8.0))  # the fits of the history are made once, not here
                work = Work(jobs, hist, workers(2.0, 8.0))
                self.assertGreater(sum(work.waits().values()), N * 0.9)
                self.assertLess(work.calls, CALLS_PER_SHARD * N, f"{work.calls / N:.0f} calls per shard")

    def test_the_calls_per_waiting_shard_hardly_grow_with_the_backlog(self) -> None:
        small, large = backlogs(N // 4), backlogs(N)
        for what in large:
            with self.subTest(what):
                hist = history(100)
                Work(small[what], hist, workers(2.0, 8.0))
                a = Work(small[what], hist, workers(2.0, 8.0)).calls / (N // 4)
                b = Work(large[what], hist, workers(2.0, 8.0)).calls / N
                # Four times the backlog: a search is two probes longer. Work per shard that is
                # linear in the backlog would be up to four times as much.
                self.assertLess(b, 1.6 * a, f"{a:.0f} calls per shard at {N // 4}, {b:.0f} at {N}")

    def test_a_plan_that_starts_hundreds_checks_each_shard_a_few_times(self) -> None:
        hist = history(100)
        jobs = [job("s", N)]
        Work(jobs, hist, workers(100.0, 4000.0))
        work = Work(jobs, hist, workers(100.0, 4000.0))
        self.assertEqual(len(work.res.starts), 300)
        self.assertLess(work.calls, CALLS_PER_SHARD * N, f"{work.calls / N:.0f} calls per shard")


if __name__ == "__main__":
    unittest.main()
