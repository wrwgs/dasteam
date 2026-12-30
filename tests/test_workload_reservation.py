# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0
"""A workload with 5 measured runs reserves by its own runs, whatever else its command key stands for:
a shell wrapper (`... exit $rc`) is one command for hundreds of workloads, and the few heavy ones set
the reservation of all."""

from __future__ import annotations

import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.mem_spread import FEW_MIN, KILL_OWN
from dasteam.queue.scheduler import MEMORY_KILL_EXIT, History

FAMILY = "profile:lean"
WRAPPER = f"{FAMILY}|exit $rc"
HEAVY, LIGHT = 19.0, 0.3


def run(at: int, workload: str | None, gib: float, *, command: str = WRAPPER, kill: int = 0,
        source: str = "rss_adjusted") -> dict[str, Any]:
    return {"key_exact": command, "key_family": FAMILY, "key_workload": workload, "anon_gib": gib + 0.1,
            "mean_gib": gib, "typ_gib": LIGHT, "private_peak_v1_gib": gib, "mapped_peak_v1_gib": 0.1,
            "private_source_v1": source, "mean_cores": 1.0, "wall_s": 9.0, "recorded_at": float(at),
            "exit_code": MEMORY_KILL_EXIT if kill else 0, "censored": kill}


def spec(workload: str | None) -> dict[str, Any]:
    return {"id": "s", "kind": "task", "profile": "lean", "key_exact": WRAPPER, "key_family": FAMILY,
            "key_workload": workload, "cores": 1, "expected_s": 9.0, "mem_gib": None, "mem_cap_gib": None}


def history(*own: dict[str, Any], **cfg: Any) -> History:
    """The runs `own`, then 60 of the wrapper with a heavy one among every 20."""
    others = [run(1000 + i, f"o{i}", HEAVY if i % 20 == 0 else LIGHT) for i in range(60)]
    settings = {"private_memory_admission": True, "workload_identity": True, "workload_identity_profiles": ["other"], **cfg}
    return History([*own, *others], QueueConfig(**settings))


def light(n: int, **fields: Any) -> list[dict[str, Any]]:
    return [run(i, "w", LIGHT, **fields) for i in range(n)]


def reserved(hist: History, workload: str | None = "w") -> tuple[float, float]:
    """The private and the combined reservation of a shard of the wrapper."""
    private = hist.private_admission_profile(spec(workload))
    assert private is not None
    return private[1], hist.shard_mem_profile_gib(spec(workload))[1]


class WorkloadReservationTest(unittest.TestCase):
    def test_a_workload_with_enough_runs_is_not_reserved_by_the_heavy_ones_of_its_command(self) -> None:
        for size in reserved(history(*light(FEW_MIN))):
            self.assertLess(size, 1.5)

    def test_with_fewer_runs_it_keeps_the_reservation_of_its_command(self) -> None:
        few = history(*light(FEW_MIN - 1))
        self.assertEqual(few.memory_key(spec("w")), WRAPPER)
        self.assertEqual(reserved(few), reserved(few, None))
        self.assertGreaterEqual(reserved(few)[0], HEAVY)

    def test_a_heavy_workload_keeps_its_own_size(self) -> None:
        hist = history(*(run(i, "w", HEAVY + 2) for i in range(FEW_MIN)))
        self.assertGreaterEqual(min(reserved(hist)), HEAVY + 2)

    def test_runs_under_another_command_count(self) -> None:
        self.assertLess(reserved(history(*light(FEW_MIN, command=f"{FAMILY}|lean W.lean")))[0], 1.5)

    def test_only_measured_runs_count(self) -> None:
        """Not one a memory path ended, nor, under private admission, one without a private peak."""
        for last in (run(9, "w", LIGHT, kill=KILL_OWN), run(9, "w", LIGHT, source="rss_conservative")):
            self.assertEqual(history(*light(FEW_MIN - 1), last).memory_key(spec("w")), WRAPPER)
        combined = history(*light(FEW_MIN, source="rss_conservative"), private_memory_admission=False)
        self.assertEqual(combined.memory_key(spec("w")), "w")

    def test_a_kill_still_widens_the_workload(self) -> None:
        self.assertGreaterEqual(reserved(history(*light(FEW_MIN), run(9, "w", 25.0, kill=KILL_OWN)))[0], 25.0)

    def test_off_with_workload_identity(self) -> None:
        hist = history(*light(FEW_MIN), workload_identity=False)
        self.assertEqual(hist.memory_key(spec("w")), WRAPPER)
        self.assertNotIn("w", hist._by_exact)

    def test_the_fifth_run_changes_the_version_and_the_key(self) -> None:
        hist = history(*light(FEW_MIN - 1))
        before = hist.shard_inputs_version(spec("w"))
        self.assertTrue(hist.advance([run(2000, "w", LIGHT)], 0.0))
        self.assertNotEqual(hist.shard_inputs_version(spec("w")), before)
        self.assertEqual(hist.memory_key(spec("w")), "w")
        self.assertTrue(hist.advance([], 1.0))  # its first run leaves the window
        self.assertEqual(hist.memory_key(spec("w")), WRAPPER)

    def test_a_past_run_is_scored_against_the_key_that_would_have_planned_it(self) -> None:
        """The typical of its command until the workload had 5 runs, then the workload's."""
        others = [run(i, f"o{i}", 4.0) for i in range(30)]
        own = [run(100 + i, "w", 1.0) for i in range(FEW_MIN + 1)]
        hist = History([*others, *own], history().cfg)
        typical = hist._private_typicals().typical
        self.assertEqual([typical(r) for r in hist.rows[-2:]], [4.0, 1.0])


if __name__ == "__main__":
    unittest.main()
