# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0
"""The private typicals and fits of a history that moves with its window: equal to those of a history
of the same runs built anew, after every step, and made again only as far as the runs that left the
window had a part in them. The dispatcher moves its history at every tick; a run that left used to
have every typical of the window (258,000 runs) and every fit made again, 0.5 to 1.5 s of a tick."""

from __future__ import annotations

import random
import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import History

CFG = QueueConfig(private_memory_admission=True, workload_identity=True)
# Of these profiles only p0 is keyed by the workload from its first run, the others from the fifth.
SOME = QueueConfig(private_memory_admission=True, workload_identity=True, workload_identity_profiles=["p0"])
READS = [0]


class Row(dict):
    """A run of the history that counts the reads of its fields."""

    def get(self, key: Any, default: Any = None) -> Any:
        READS[0] += 1
        return super().get(key, default)

    def __getitem__(self, key: Any) -> Any:
        READS[0] += 1
        return super().__getitem__(key)


def run(i: int, command: str, family: str, private: float | None, *, workload: str | None = None,
        source: str | None = "rss_adjusted", mapped: float | None = 0.4, censored: int = 0) -> Row:
    return Row(id=i, key_exact=f"{family}|{command}", key_family=family, key_workload=workload, anon_gib=2.0,
               mean_gib=1.0, typ_gib=1.0, mean_cores=1.0, wall_s=30.0, exit_code=0, recorded_at=float(i),
               censored=censored, private_source_v1=source, private_peak_v1_gib=private,
               mapped_peak_v1_gib=mapped if source == "rss_adjusted" else None)


def mixed(rng: random.Random, i: int, adjusted: float) -> Row:
    """A run of one of a few commands and families, some of a workload that two commands or two
    families have; `adjusted` is the share that has an adjusted mapped figure."""
    source = "rss_adjusted" if rng.random() < adjusted else rng.choice(["sampled_only", "rss_conservative", None])
    return run(i, f"c{rng.randrange(5)}", f"profile:p{rng.randrange(3)}", round(rng.uniform(0.3, 6.0), 3),
               workload=rng.choice([None, "workload:v1:a", "workload:v1:b"]), source=source,
               censored=int(rng.random() < 0.05))


def spec(row: dict[str, Any]) -> dict[str, Any]:
    return {"id": "s", "kind": "task", "profile": row["key_family"].removeprefix("profile:"), "cores": 1,
            "key_exact": row["key_exact"], "key_family": row["key_family"], "key_workload": row["key_workload"],
            "expected_s": 30.0, "mem_gib": None, "mem_cap_gib": None}


class MovedHistoryTest(unittest.TestCase):
    def check(self, hist: History, step: int) -> None:
        fresh = History(list(hist.rows), hist.cfg)
        for r in hist.rows:
            self.assertEqual(hist._private_typicals().typical(r), fresh._private_typicals().typical(r), (step, r["id"]))
        self.assertEqual(hist.private_spread.global_fit(hist.rows, hist._private_scored),
                         fresh.private_spread.global_fit(fresh.rows, fresh._private_scored), step)
        for s in {(r["key_exact"], r["key_workload"]): spec(r) for r in hist.rows}.values():
            self.assertEqual(hist.private_admission_profile(s), fresh.private_admission_profile(s), (step, s["key_exact"]))

    def test_every_step_equals_a_history_built_anew(self) -> None:
        for seed in range(4):
            # With few adjusted figures commands come to qualify and stop, and the window at times has none.
            for adjusted, cfg in ((0.7, CFG), (0.02, CFG), (0.7, SOME), (0.02, SOME)):
                with self.subTest(seed=seed, adjusted=adjusted, listed=cfg.workload_identity_profiles):
                    rng = random.Random(seed)
                    n = 220
                    hist = History([mixed(rng, i, adjusted) for i in range(1, n + 1)], cfg)
                    first = 1
                    for step in range(50):
                        self.check(hist, step)
                        add, drop = rng.randrange(6), rng.randrange(8)
                        first += drop
                        self.assertTrue(hist.advance([mixed(rng, n + 1 + k, adjusted) for k in range(add)], float(first)))
                        n += add

    def test_a_typical_is_made_again_when_a_run_of_another_family_it_was_made_from_left(self) -> None:
        """Two families share a workload, so a run of one is scored from peaks of the other: its own
        family's version stands when they leave, its fit does not."""
        a, b = "profile:a", "profile:b"
        other = [run(100 + i, f"o{i}", "profile:o", 1.0 + i % 5) for i in range(120)]
        shared = [run(1 + i, "a", a, 5.0, workload="workload:v1:w") for i in range(10)]
        shared += [run(20 + i, "b", b, 1.0 + i / 10, workload="workload:v1:w") for i in range(20)]
        hist = History([*shared, *other], CFG)
        s = spec(shared[-1])
        before = hist._private_spread(hist.memory_key(s), b)
        self.assertTrue(hist.advance([], 11.0))
        fresh = History(list(hist.rows), CFG)
        self.assertEqual(hist._private_spread(hist.memory_key(s), b), fresh._private_spread(hist.memory_key(s), b))
        self.assertNotEqual(hist._private_spread(hist.memory_key(s), b), before)


class MovedHistoryWorkTest(unittest.TestCase):
    def reads(self, runs: int) -> int:
        """The history fields read by a tick at which one run left the window and one was recorded."""
        def one(i: int) -> Row:
            return run(i, f"c{i % 50}", f"profile:p{i % 5}", 0.5 + i % 7 / 10)

        hist = History([one(i) for i in range(1, runs + 1)], CFG)
        specs = [spec(r) for r in hist.rows[-50:]]
        for s in specs:
            hist.private_admission_profile(s)
        self.assertNotEqual((runs + 1) // 200, runs // 200 + 1)  # the global fit is not due by its count
        self.assertTrue(hist.advance([one(runs + 1)], 2.0))
        self.assertEqual(len(hist.rows), runs)
        READS[0] = 0
        for s in specs:
            hist.private_admission_profile(s)
        return READS[0]

    def test_a_run_that_leaves_the_window_costs_no_pass_over_the_window(self) -> None:
        small, large = self.reads(5000), self.reads(20000)
        # The fits of the family that lost a run and of the one that gained one are made again, from
        # its last 200 runs and its commands' last 50. A pass over the window reads each run's fields.
        self.assertLess(large, 1.2 * small, f"{small} reads at 5,000 runs held, {large} at 20,000")
        self.assertLess(large, 20000, f"{large} reads")


if __name__ == "__main__":
    unittest.main()
