# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The per-shard memory cap is made from the working set (private plus mapped), as the kernel
counts it against the shard's cgroup; the reservation does not read it."""

from __future__ import annotations

import unittest

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import History, shard_mem_cap_gib

KEY, FAM = "k|cmd", "k|fam"


def _run(anon: float, private: float | None = None, mapped: float | None = None, *,
         key: str = KEY, exit_code: int = 0) -> dict:
    """A run; with `private` and `mapped` it has the memory split of `memory_v1`, else none."""
    split = private is not None and mapped is not None
    return {
        "key_exact": key, "key_family": FAM, "anon_gib": anon,
        "private_peak_v1_gib": private if split else None,
        "mapped_peak_v1_gib": mapped if split else None,
        "private_source_v1": "rss_adjusted" if split else None,
        "mean_cores": 1.0, "wall_s": 30.0, "exit_code": exit_code,
    }


def _history(rows: list[dict]) -> History:
    for i, row in enumerate(rows):
        row["recorded_at"] = float(i) + 1.0
    return History(rows, QueueConfig())


def _split_rows() -> list[dict]:
    """Twenty runs of one command: private 10 with mapped 3, one of them at the largest private
    23.44 with mapped 2.99 (a working set of 26.43)."""
    return [_run(10.0, 10.0, 3.0) for _ in range(19)] + [_run(23.44, 23.44, 2.99)]


class WorkingSetCap(unittest.TestCase):
    def test_cap_is_made_from_private_plus_mapped(self) -> None:
        hist = _history(_split_rows())
        self.assertAlmostEqual(hist.mem_cap_gib(KEY, FAM), 1.25 * 26.43, places=3)  # was 1.25 x 23.44 = 29.30

    def test_a_run_whose_total_passed_its_private_cap_has_room(self) -> None:
        # A run whose private peak 27.21 was below its cap 29.30 and whose total 30.38 was above it.
        rows = [_run(23.44, 23.44, 2.99)] + [_run(10.0, 10.0, 3.0) for _ in range(19)]
        cap = _history(rows).mem_cap_gib(KEY, FAM)
        self.assertGreater(cap, 27.21 + 3.17)
        rows = [_run(27.21, 27.21, 3.17)] + [_run(10.0, 10.0, 3.0) for _ in range(19)]
        self.assertGreater(_history(rows).mem_cap_gib(KEY, FAM), 27.21 + 3.17)

    def test_a_run_without_the_split_keeps_its_peak(self) -> None:
        rows = [_run(26.0) for _ in range(20)]
        self.assertAlmostEqual(_history(rows).mem_cap_gib(KEY, FAM), 1.25 * 26.0, places=3)
        # A run whose peak was the processes' resident size holds its mapped pages already.
        rows = [_run(30.0, 1.0, 2.0) for _ in range(20)]
        self.assertAlmostEqual(_history(rows).mem_cap_gib(KEY, FAM), 1.25 * 30.0, places=3)

    def test_a_family_run_counts_as_it_does_for_its_command(self) -> None:
        rows = [_run(10.0, 20.0, 5.0, key=f"k|sib{i}") for i in range(3)]
        hist = _history(rows)
        self.assertEqual(hist.mem_peak_gib(KEY, FAM), (31.25, "family(3)"))  # 25.0 and the margin of few runs

    def test_the_floor_holds(self) -> None:
        rows = [_run(2.0, 2.0, 1.0) for _ in range(20)]
        hist = _history(rows)
        self.assertEqual(hist.mem_cap_gib(KEY, FAM), QueueConfig().max_shard_mem_cap_gib)
        self.assertEqual(shard_mem_cap_gib(hist.mem_peak_gib(KEY, FAM)[0], None, QueueConfig()), 30.0)

    def test_the_reservation_does_not_read_the_split(self) -> None:
        split = _history(_split_rows())
        plain = _history([_run(r["anon_gib"]) for r in _split_rows()])
        spec = {"key_exact": KEY, "key_family": FAM, "cores": 1, "expected_s": 30.0}
        self.assertEqual(split.mem_bound_gib(KEY, FAM), plain.mem_bound_gib(KEY, FAM))
        self.assertEqual(split.mem_profile_gib(KEY, FAM), plain.mem_profile_gib(KEY, FAM))
        self.assertEqual(split.shard_mem_profile_gib(spec), plain.shard_mem_profile_gib(spec))
        self.assertEqual(split.shard_reservation_gib(spec, 10.0), plain.shard_reservation_gib(spec, 10.0))


if __name__ == "__main__":
    unittest.main()
