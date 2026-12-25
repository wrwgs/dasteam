# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0
"""The private typical window of a stored run is keyed as the readers key a shard of its profile:
`History.row_memory_key` is the key `_exact_keys` files the run under (its last one) and the key
`_fold_private_rows` scores it against, so a run of a keyed profile is scored from its workload's
window, which `shard_private_profile` reads, not from its command's."""

from __future__ import annotations

import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import APPLY_KEY, History, apply_spec

PROFILE = "e2e/verify-development"
FAMILY = f"profile:{PROFILE}"
WORKLOAD = "workload:v1:heavy"
OLD, NEW = f"{FAMILY}|old", f"{FAMILY}|new"  # two commands of one workload
FIRST, SECOND = 5.0, 4.0  # private peaks (GiB) of the command that ran first, and of the next
PRIORS = 60  # other commands' rows, so that the private spread has a global fit


def run(key_exact: str, private: float, at: float, *, family: str = FAMILY,
        workload: str | None = WORKLOAD) -> dict[str, Any]:
    """The row `Dispatcher._record_shard_history` stores for an adjusted run with this private peak."""
    return {"key_exact": key_exact, "key_family": family, "key_workload": workload, "anon_gib": private + 2.0,
            "mean_gib": private + 2.0, "typ_gib": private, "private_peak_v1_gib": private,
            "mapped_peak_v1_gib": 2.0, "private_source_v1": "rss_adjusted", "mean_cores": 1.0, "wall_s": 30.0,
            "exit_code": 0, "recorded_at": at, "censored": 0}


def rows() -> list[dict[str, Any]]:
    """Other commands' runs, two runs of one command of the workload, then the first of another."""
    other = [run(f"other|{i}", 1.0, float(i), family="other|f", workload=None) for i in range(PRIORS)]
    return [*other, run(OLD, FIRST, PRIORS + 1.0), run(OLD, FIRST, PRIORS + 2.0), run(NEW, SECOND, PRIORS + 3.0)]


def spec_of(key_exact: str) -> dict[str, Any]:
    return {"id": "s", "kind": "task", "profile": PROFILE, "key_exact": key_exact, "key_family": FAMILY,
            "key_workload": WORKLOAD, "workload": {"version": 1, "items": ["s"]}, "cores": 1, "expected_s": 30.0,
            "mem_gib": None, "mem_cap_gib": None}


def history(cfg: QueueConfig, held: list[dict[str, Any]] | None = None) -> History:
    return History(rows() if held is None else held, cfg)


def typical(hist: History, row: dict[str, Any]) -> float | None:
    return hist._private_typicals().typical(row)


def peaks(hist: History) -> dict[str, list[float]]:
    """The private peaks held under each exact key."""
    return {key: held.peaks for key, held in hist._private_typicals()._exact.items()}


KEYED = (("profile listed", QueueConfig(private_memory_admission=True, workload_identity=True,
                                         workload_identity_profiles=[PROFILE])),
         ("every profile", QueueConfig(private_memory_admission=True, workload_identity=True)))


class PrivateWindowKeyTest(unittest.TestCase):
    def test_a_run_of_a_keyed_profile_is_scored_from_the_window_of_its_workload(self) -> None:
        for name, cfg in KEYED:
            with self.subTest(name):
                hist = history(cfg)
                new = hist.rows[-1]
                # the command has no run of its own and its family has two: only the workload's window
                self.assertEqual(typical(hist, new), FIRST)
                self.assertEqual(hist.row_memory_key(new), WORKLOAD)
                self.assertEqual(sorted(peaks(hist)[WORKLOAD]), sorted([FIRST, FIRST, SECOND]))

    def test_the_reader_of_a_spec_asks_the_key_the_run_was_scored_under(self) -> None:
        for name, cfg in KEYED:
            with self.subTest(name):
                hist = history(cfg)
                spec = spec_of(NEW)
                profile = hist.shard_private_profile(spec)
                assert profile is not None
                typical, _upper, source, _mapped = profile
                self.assertEqual((typical, source), (FIRST, "exact(3)"))
                self.assertEqual(hist.memory_key(spec), hist.row_memory_key(hist.rows[-1]))

    def test_a_run_of_an_unkeyed_profile_stays_under_its_command(self) -> None:
        for name, cfg in (("other profile listed", QueueConfig(private_memory_admission=True, workload_identity=True,
                                                               workload_identity_profiles=["other"])),
                          ("identity off", QueueConfig(private_memory_admission=True))):
            with self.subTest(name):
                hist = history(cfg)
                new = hist.rows[-1]
                self.assertIsNone(typical(hist, new))
                self.assertNotIn(WORKLOAD, peaks(hist))
                self.assertEqual(hist.row_memory_key(new), NEW)
                self.assertEqual(hist.memory_key(spec_of(NEW)), NEW)

    def test_the_key_of_a_run_is_the_last_it_is_filed_under(self) -> None:
        for _name, cfg in (*KEYED, ("identity off", QueueConfig()),
                           ("other profile listed", QueueConfig(workload_identity=True,
                                                                workload_identity_profiles=["other"]))):
            hist = history(cfg)
            for r in hist.rows:
                self.assertEqual(hist._exact_keys(r)[-1], hist.row_memory_key(r))

    def test_an_apply_row_updates_only_its_own_key(self) -> None:
        spec = apply_spec(spec_of(NEW), "/ws", "host")
        apply = run(APPLY_KEY, 0.03, 0.0, family=APPLY_KEY, workload=spec["key_workload"])
        stored = {**apply, "key_workload": WORKLOAD}  # as rows were stored before an apply row had none
        for (_name, cfg), rows_of in zip(KEYED, ((apply, stored), (apply,))):  # an empty list keys the stored ones
            for row in rows_of:
                hist = history(cfg, [*rows(), {**row, "recorded_at": PRIORS + 4.0}])
                last = hist.rows[-1]
                self.assertEqual(peaks(hist)[APPLY_KEY], [0.03])
                self.assertEqual(sorted(peaks(hist)[WORKLOAD]), sorted([FIRST, FIRST, SECOND]))
                self.assertEqual(hist.row_memory_key(last), APPLY_KEY)

    def test_advance_folds_a_keyed_run_under_the_same_key(self) -> None:
        for name, cfg in KEYED:
            with self.subTest(name):
                held = rows()
                hist = history(cfg, held[:-1])
                hist._private_typicals()  # built before the append
                self.assertTrue(hist.advance([held[-1]], cutoff=0.0))
                self.assertEqual(typical(hist, hist.rows[-1]), FIRST)
                self.assertEqual(sorted(peaks(hist)[WORKLOAD]), sorted([FIRST, FIRST, SECOND]))


if __name__ == "__main__":
    unittest.main()
