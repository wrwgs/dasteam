# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0
"""A `queue-apply` row follows the shard it applies, but is not a run of it: it has its own profile
and no workload key, and a stored row that carries the writer's key is not filed under it
(`History._exact_keys` asks what `History.memory_key` asks)."""

from __future__ import annotations

import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import APPLY_KEY, History, apply_spec

PROFILE = "e2e/verify-development"
WORKLOAD = "workload:v1:heavy"
RUNS = 12
HEAVY_GIB = 2.4
APPLY_GIB = 0.03


def writer() -> dict[str, Any]:
    return {"id": "w", "kind": "task", "profile": PROFILE, "key_exact": f"profile:{PROFILE}|run w",
            "key_family": f"profile:{PROFILE}", "key_workload": WORKLOAD, "workload": {"version": 1, "items": ["w"]},
            "cores": 4, "expected_s": 60, "mem_gib": 2.0, "mem_cap_gib": None}


def run_row(spec: dict[str, Any], gib: float, at: float) -> dict[str, Any]:
    """The row `Dispatcher._record_shard_history` stores for a run of `spec`."""
    return {"key_exact": spec["key_exact"], "key_family": spec["key_family"], "key_workload": spec.get("key_workload"),
            "anon_gib": gib, "mean_gib": gib, "typ_gib": gib, "mean_cores": 1.0, "wall_s": 30.0, "exit_code": 0,
            "recorded_at": at, "censored": 0}


def interleaved(apply: dict[str, Any]) -> list[dict[str, Any]]:
    """RUNS runs of the writer, each followed by its apply row (`apply`: the apply row's spec)."""
    rows = []
    for i in range(RUNS):
        rows.append(run_row(writer(), HEAVY_GIB, 2.0 * i))
        rows.append(run_row(apply, APPLY_GIB, 2.0 * i + 1))
    return rows


def applied() -> dict[str, Any]:
    return apply_spec(writer(), "/ws", "host")


def typical(hist: History) -> float:
    """The typical peak (GiB) the history plans the writer with, before any declared `mem_gib`."""
    return hist.mem_profile_gib(hist.memory_key(writer()), writer()["key_family"])[0]


class ApplyRowHistoryTest(unittest.TestCase):
    def test_apply_spec_has_no_workload_key_of_its_own_nor_the_writers(self) -> None:
        spec = applied()
        self.assertIsNone(spec["key_workload"])
        self.assertIsNone(spec["workload"])
        self.assertEqual((spec["key_exact"], spec["key_family"], spec["profile"]), (APPLY_KEY,) * 3)

    def test_the_apply_row_of_a_run_does_not_join_its_memory_history(self) -> None:
        cfg = QueueConfig(workload_identity=True, workload_identity_profiles=[PROFILE])
        hist = History(interleaved(applied()), cfg)
        key = hist.memory_key(writer())
        self.assertEqual(key, WORKLOAD)
        self.assertEqual(hist.mem_mean_gib(key, writer()["key_family"]), HEAVY_GIB)
        self.assertEqual(typical(hist), HEAVY_GIB)
        self.assertEqual(len(hist._by_exact[WORKLOAD]), RUNS)

    def test_the_apply_row_is_filed_under_its_own_profile(self) -> None:
        for cfg in (QueueConfig(workload_identity=True, workload_identity_profiles=[PROFILE]),
                    QueueConfig(workload_identity=True)):  # every tagged profile
            hist = History(interleaved(applied()), cfg)
            apply = applied()
            self.assertEqual(hist.memory_key(apply), APPLY_KEY)
            self.assertEqual(len(hist._by_exact[APPLY_KEY]), RUNS)
            self.assertEqual(len(hist._by_family[APPLY_KEY]), RUNS)
            self.assertEqual(typical(hist), HEAVY_GIB)

    def test_a_stored_apply_row_with_the_writers_key_does_not_pollute_it(self) -> None:
        stored = {**applied(), "key_workload": WORKLOAD}  # as rows were stored before the apply row had none
        cfg = QueueConfig(workload_identity=True, workload_identity_profiles=[PROFILE])
        hist = History(interleaved(stored), cfg)
        self.assertEqual(hist._exact_keys(run_row(stored, APPLY_GIB, 0.0)), (APPLY_KEY,))
        self.assertEqual(hist._by_exact[WORKLOAD], [r for r in hist.rows if r["key_exact"] != APPLY_KEY])
        self.assertEqual(hist.mem_mean_gib(WORKLOAD, writer()["key_family"]), HEAVY_GIB)
        self.assertEqual(typical(hist), HEAVY_GIB)

    def test_the_condition_of_the_workload_key_is_that_of_the_memory_key(self) -> None:
        row = run_row(writer(), HEAVY_GIB, 0.0)
        runs = [run_row(writer(), HEAVY_GIB, float(i)) for i in range(5)]  # enough for a profile not listed
        for cfg, enabled in ((QueueConfig(), False),
                             (QueueConfig(workload_identity=True), True),
                             (QueueConfig(workload_identity=True, workload_identity_profiles=[PROFILE]), True),
                             (QueueConfig(workload_identity=True, workload_identity_profiles=["other"]), True),
                             (QueueConfig(workload_identity=False, workload_identity_profiles=[PROFILE]), False)):
            hist = History(runs, cfg)
            self.assertEqual(hist.memory_key(writer()) == WORKLOAD, enabled)
            self.assertEqual(hist._exact_keys(row) == (row["key_exact"], WORKLOAD), enabled)
            self.assertEqual(WORKLOAD in hist._by_exact, enabled)

    def test_advance_files_and_drops_by_the_same_condition(self) -> None:
        cfg = QueueConfig(workload_identity=True, workload_identity_profiles=[PROFILE])
        rows = interleaved({**applied(), "key_workload": WORKLOAD})
        hist = History(rows[:4], cfg)
        self.assertTrue(hist.advance(rows[4:], cutoff=2.0 * 3))
        self.assertEqual(hist.mem_mean_gib(WORKLOAD, writer()["key_family"]), HEAVY_GIB)
        self.assertEqual(len(hist._by_exact[WORKLOAD]), RUNS - 3)


if __name__ == "__main__":
    unittest.main()
