# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The memory tails of shards of one key family add linearly, across families in quadrature
(docs/prediction.md, "Admission"; bug 6900).

Twelve verify shards of one family were admitted at once on a host with room for eight of them,
because their tails, added as if independent, came to 7 GiB where they add to 24, and they then held 42-46 GiB:
shards of one family run the same command on the same fixtures and peak together."""

from __future__ import annotations

import math
import random
import unittest
from typing import Any

from cluster import COORDINATOR
from dasteam.config import QueueConfig
from dasteam.queue import scheduler
from dasteam.queue.scheduler import (Accounts, CandidateShard, History, PlanEstimate, PlanResult, RunningShardView,
                                     WorkerView, plan)
from test_shard_placement import NOW, _job, _spec, _view

# A heavy shard: it holds 2.4 GiB on average, peaks at 3.0 and is reserved 4.5, so it commits 4.5
# alone (2.4 growth and 2.1 tail), the room of a host is 37.
HEAVY = (0.0, 3.0, 4.5, 2.4)
ROOM = 37.0


def _heavy(cand: CandidateShard, worker: str | None) -> PlanEstimate:
    return PlanEstimate(typical_gib=HEAVY[1], bound_gib=HEAVY[2], mean_gib=HEAVY[3], cores=0.1, expected_s=60.0)


def _start(specs: list[dict[str, Any]], **view: Any) -> PlanResult:
    """The plan of one job of `specs` on one host of room `ROOM`, memory by `_heavy`."""
    workers = [_view(COORDINATOR, 64.0, avail_room_gib=ROOM, **view)]
    return plan(jobs=[_job("j", specs)], running=[], accounts=Accounts(), history=History(),
                cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers, estimate=_heavy)


def _families(res: PlanResult) -> dict[str, int]:
    out: dict[str, int] = {}
    for c in res.starts:
        out[c.spec["key_family"]] = out.get(c.spec["key_family"], 0) + 1
    return out


def reference(items: list[tuple[float, ...]], families: list[str | None], pf: float) -> float:
    """What the rule says, written out for items of 4 numbers: the shard's linear bound, its expected
    growth (`typical` over `mem`, or `mean` over `mem` when measured), tails added linearly per
    family and in quadrature across them and over the shards that have none."""
    linear = growth = 0.0
    tails: dict[str | int, float] = {}
    for i, ((mem, typical, bound, mean), family) in enumerate(zip(items, families)):
        top = max(bound, typical)
        level = typical if mean is None else min(mean, top)
        growth += pf * max(0.0, level - mem) if mean is None else max(0.0, level - mem)
        linear += max(0.0, top - mem)
        key: str | int = family if family else i
        tails[key] = tails.get(key, 0.0) + max(0.0, top - max(mem, level))
    return min(linear, growth + math.sqrt(sum(t * t for t in tails.values())))


class TestAdmission(unittest.TestCase):
    def test_twelve_shards_of_one_family_are_admitted_while_the_linear_sum_fits(self) -> None:
        res = _start([_spec(f"T{i}") for i in range(12)])
        # 8 x (2.4 + 2.1) = 36 <= 37 < 40.5; added in quadrature all twelve would commit 36.07.
        self.assertEqual(len(res.starts), 8)
        self.assertEqual(sum(r == "mem" for r in res.blocked_reasons.values()), 4)

    def test_twelve_shards_of_twelve_families_are_admitted_in_quadrature(self) -> None:
        res = _start([_spec(chr(ord("A") + i)) for i in range(12)])
        self.assertEqual(len(res.starts), 12)
        self.assertEqual(len({c.spec["key_family"] for c in res.starts}), 12)
        self.assertLessEqual(scheduler.committed_mem_gib([HEAVY] * 12)[0], ROOM)

    def test_shards_without_a_family_are_each_their_own(self) -> None:
        res = _start([{**_spec(f"T{i}"), "key_family": ""} for i in range(12)])
        self.assertEqual(len(res.starts), 12)

    def test_two_families_add_their_tails_linearly_each_and_in_quadrature_together(self) -> None:
        res = _start([_spec(f"{f}{i}") for i in range(6) for f in "AB"])
        # 9 admitted: 24 + 2.1 * sqrt(5^2 + 4^2) = 37.4... for 5 + 4, 21.6 + 14.35 = 35.95; a tenth
        # (5 + 5) commits 24 + 14.85 = 38.85.
        self.assertEqual(len(res.starts), 9)
        by_family = _families(res)
        self.assertEqual(sorted(by_family.values()), [4, 5])
        self.assertAlmostEqual(
            scheduler.committed_mem_gib([HEAVY] * 9, families=["A"] * 5 + ["B"] * 4)[0],
            2.4 * 9 + 2.1 * math.sqrt(25 + 16))

    def test_one_shard_commits_what_it_did(self) -> None:
        for item in (HEAVY, (0.0, 6.0, 12.0), (1.0, 2.0, 2.0, 0.5), (0.5, 0.5, 0.5)):
            alone = scheduler.committed_mem_gib([item])
            self.assertEqual(scheduler.committed_mem_gib([item], families=["f"]), alone)
            self.assertEqual(scheduler._MemLoad.one(item, (None, None, 0.0), 1.0, "f").committed_gib, alone[0])

    def test_the_pending_factor_scales_the_growth_and_not_the_tail(self) -> None:
        item = (0.0, 6.0, 12.0)
        for pf in (0.0, 0.5, 1.0):
            total, typical, tail = scheduler.committed_mem_gib([item] * 6, pending_factor=pf, families=["f"] * 6)
            self.assertAlmostEqual(typical, pf * 36.0)
            self.assertAlmostEqual(total, min(72.0, pf * 36.0 + 36.0))


class TestLoad(unittest.TestCase):
    @staticmethod
    def sets(seed: int) -> tuple[list[tuple[float, ...]], list[Any], list[str | None], float]:
        rng = random.Random(seed)
        items, parts, families = [], [], []
        for _ in range(rng.randrange(0, 14)):
            mem, typical = rng.uniform(0.0, 3.0), rng.uniform(0.0, 6.0)
            bound = typical + rng.uniform(0.0, 4.0)
            item: tuple[float, ...] = (mem, typical, bound, rng.choice([None, typical / 2.0]))
            if rng.random() < 0.4:  # private: with today's combined reservation
                item += (typical + 0.5, bound + rng.uniform(0.0, 3.0), rng.choice([None, typical]))
            items.append(item)
            parts.append(rng.choice([(None, None, 0.0), ("a", rng.uniform(0.0, 5.0), rng.uniform(0.0, 5.0)),
                                     ("b", rng.uniform(0.0, 5.0), 0.0)]))
            families.append(rng.choice(["x", "x", "y", "z", None, ""]))
        return items, parts, families, rng.choice([0.0, 0.7, 1.0])

    def test_a_load_commits_what_the_whole_list_does(self) -> None:
        """Added one shard at a time, from two parts and from the list, with the families of 400
        seeded sets (shared, single and none), private reservations and shared checkouts."""
        shared = splits = 0
        for seed in range(400):
            items, parts, families, pf = self.sets(seed)
            want = scheduler._committed_with_charge(items, parts, pf, families)
            cut = random.Random(seed).randrange(len(items) + 1)
            two = scheduler._MemLoad.of(items[:cut], parts[:cut], pf, families[:cut]).plus(
                scheduler._MemLoad.of(items[cut:], parts[cut:], pf, families[cut:]))
            with self.subTest(seed=seed):
                self.assertAlmostEqual(scheduler._MemLoad.of(items, parts, pf, families).committed_gib, want, places=9)
                self.assertAlmostEqual(two.committed_gib, want, places=9)
            shared += len([f for f in families if f]) > len({f for f in families if f})
            splits += any(len(i) >= 7 for i in items)
        self.assertGreater(shared, 100)
        self.assertGreater(splits, 100)

    def test_a_list_without_families_commits_what_it_did(self) -> None:
        """Every shard its own family: the quadrature of all the tails, as before."""
        for seed in range(100):
            items, parts, _, pf = self.sets(seed)
            items = [i[:4] for i in items]
            none: list[str | None] = [None] * len(items)
            want = reference(items, none, pf)
            self.assertAlmostEqual(scheduler.committed_mem_gib(items, pending_factor=pf)[0], want, places=9)
            self.assertAlmostEqual(
                scheduler.committed_mem_gib(items, pending_factor=pf, families=[""] * len(items))[0], want, places=9)

    def test_a_list_commits_what_the_rule_says(self) -> None:
        for seed in range(200):
            items, _, families, pf = self.sets(seed)
            items = [i[:4] for i in items]
            self.assertAlmostEqual(scheduler.committed_mem_gib(items, pending_factor=pf, families=families)[0],
                                   reference(items, families, pf), places=9)

    def test_the_host_takes_the_smaller_of_the_private_and_the_combined_side(self) -> None:
        """Both sides add the tails of a family linearly: the private reservations with the tree
        charge, the combined ones (item[4:7]) without."""
        items = [(0.0, 1.0, 2.0, 0.5, 3.0, 6.0, 1.0)] * 4
        parts = [("t", 3.0, 0.0)] * 4
        families: list[str | None] = ["f"] * 4
        private = reference([i[:4] for i in items], families, 1.0) + 3.0
        combined = reference([(0.0, i[4], i[5], i[6]) for i in items], families, 1.0)
        self.assertLess(private, combined)
        self.assertAlmostEqual(scheduler.host_commitment(items, parts, 1.0, families)[0], private)
        self.assertAlmostEqual(scheduler._MemLoad.of(items, parts, 1.0, families).committed_gib, private)
        # A smaller combined side: the host commits it.
        small = [(0.0, 1.0, 2.0, 0.5, 1.0, 1.0, 1.0)] * 4
        want = reference([(0.0, 1.0, 1.0, 1.0)] * 4, families, 1.0)
        self.assertLess(want, reference([i[:4] for i in small], families, 1.0) + 3.0)
        self.assertAlmostEqual(scheduler.host_commitment(small, parts, 1.0, families)[0], want)
        self.assertAlmostEqual(scheduler._MemLoad.of(small, parts, 1.0, families).committed_gib, want)

    def test_running_and_waiting_shards_of_a_family_count_together(self) -> None:
        """A running shard names its key family as a waiting one does (`spec`)."""
        run = RunningShardView(job_id="r", shard_id="s", who="b", team="default", prio="medium", writes=[], pools={},
                               bound_gib=4.5, typical_gib=3.0, mean_gib=2.4, mem_gib=0.0, counted_cores=0.1,
                               started_at=NOW, expected_s=60.0, worker=COORDINATOR, key_family="fam:T")
        workers = [WorkerView(name=COORDINATOR, allow_exclusive=True, checkouts=True, cpu_budget=64.0,
                              cpu_used=0.1, avail_room_gib=ROOM, running=[run], max_starts=0)]
        res = plan(jobs=[_job("j", [_spec(f"T{i}") for i in range(12)])], running=[run], accounts=Accounts(),
                   history=History(), cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers,
                   estimate=_heavy)
        self.assertEqual(len(res.starts), 7)  # 8 of the family in all

    def test_a_walk_of_many_chunks_counts_the_families_of_its_ends(self) -> None:
        """After 300 ends of five families (and none) added in no order, the load left at each step
        commits what the list of the ends left does, with the families, and not without them."""
        rng = random.Random(11)
        cfg = QueueConfig()
        walk = scheduler._MemWalk(3.0, [], cfg.mem_pending_factor)
        work: list[scheduler._WorkEnd] = []
        for _ in range(300):
            at_s = float(rng.randrange(120))
            end = scheduler._WorkEnd(at_s, (0.0, 3.0, 4.5, 2.4), (rng.choice([None, "a"]), 1.0, 0.0), 0.5,
                                     rng.choice(["f1", "f2", "f3", "f4", "f5", None]))
            walk.add(end)
            work = sorted([*work, end], key=lambda e: e.at_s)
        self.assertGreater(len(walk.chunks), 5)
        differ = 0
        for step in range(len(walk)):
            at_s, _, left, load = walk.step(step)
            rest = [e for e in work if e.at_s > at_s] if step else work
            self.assertEqual(left, len(rest))
            want = scheduler._MemLoad.of([e.mem_item for e in rest], [e.part for e in rest], cfg.mem_pending_factor,
                                         [e.family for e in rest])
            self.assertAlmostEqual(load.committed_gib, want.committed_gib)
            plain = scheduler._MemLoad.of([e.mem_item for e in rest], [e.part for e in rest], cfg.mem_pending_factor)
            differ += abs(plain.committed_gib - want.committed_gib) > 1e-6
        self.assertGreater(differ, 100)


if __name__ == "__main__":
    unittest.main()
