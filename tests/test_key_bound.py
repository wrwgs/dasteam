# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A key's memory reservation is capped by the order-statistic bound of its command or family,
and a kill for the pressure of its host does not widen it (`mem_spread.key_bound`,
`mem_spread.kill_widens`).

The histories have the shape of the live per-tag keys of a heavy command: a command of 50 recent
runs up to `FAMILY` GiB (its order-statistic bound), and tags of it with 30 runs and a kill, 31
runs and two kills, or 3 runs."""

from __future__ import annotations

import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.mem_spread import KILL_HOST, KILL_OWN
from dasteam.queue.scheduler import MEMORY_KILL_EXIT, History

FAMILY = 7.5  # the largest of the command's last 50 runs: its order-statistic bound
COMMAND = "profile:p|tool c"
FAM = "profile:p"
TYPICAL = 4.0


def _run(i: int, key: str | None, size: float, *, kill: int = 0, private: float | None = None) -> dict[str, Any]:
    """A run of the command `COMMAND`, of the tag `key` (None: untagged), recorded `i`-th (without
    an id, so that the global fit counts every scored run), that reached `size` GiB (`kill`: ended by a memory path, 0 not, else `KILL_OWN` or `KILL_HOST`)."""
    return {"queue_name": "q", "key_exact": COMMAND, "key_family": FAM, "key_workload": key,
            "anon_gib": size, "mean_gib": None, "mean_cores": 1.0, "wall_s": 10.0,
            "exit_code": MEMORY_KILL_EXIT if kill else 0, "recorded_at": 1000.0 + i, "typ_gib": TYPICAL,
            "censored": kill, "private_peak_v1_gib": private if private is not None else size * 0.65,
            "mapped_peak_v1_gib": 2.0, "private_source_v1": "rss_adjusted"}


def _tag(first: int, key: str, n: int, *, top: float = 6.0, kills: tuple[tuple[int, float], ...] = ()) -> list[dict[str, Any]]:
    """`n` runs of the tag `key` of 4 to `top` GiB, with `kills` as (kind, size) after them."""
    runs = [_run(first + i, key, 4.0 + (top - 4.0) * (i % 5) / 4.0) for i in range(n)]
    return runs + [_run(first + n + j, key, size, kill=kind) for j, (kind, size) in enumerate(kills)]


def _command(first: int, top: float = FAMILY) -> list[dict[str, Any]]:
    """The command's last 50 runs, untagged, of 5 to `top` GiB: its bound is `top`."""
    return [_run(first + i, None, 5.0 + (top - 5.0) * (i % 7) / 6.0) for i in range(50)]


def _elsewhere() -> list[dict[str, Any]]:
    """60 runs of another command in another family: the global fit, with no bound for this one."""
    return [{**_run(20_000 + i, None, 4.0), "key_exact": "o|c", "key_family": "profile:o"} for i in range(60)]


def _history(*tags: list[dict[str, Any]], command: list[dict[str, Any]] | None = None) -> History:
    rows = [r for tag in tags for r in tag]
    rows += _command(10_000) if command is None else command
    return History(rows, QueueConfig(name="q", workload_identity=True, private_memory_admission=True))


def _spec(key: str) -> dict[str, Any]:
    return {"key_exact": COMMAND, "key_family": FAM, "key_workload": key, "profile": "p", "cwd": "/tmp",
            "workspace": "/tmp", "cores": 1, "expected_s": 30.0}


def _combined(h: History, key: str) -> float:
    """The combined reservation of a run of the tag `key` planned at `TYPICAL` (with the floor of its kills)."""
    got = h.shard_reservation_gib(_spec(key), TYPICAL)
    assert got is not None
    return got


def _private(h: History, key: str) -> float:
    profile = h.private_admission_profile(_spec(key))
    assert profile is not None
    return profile[1]


class TestKeyCappedByCommandBound(unittest.TestCase):
    def test_a_the_command_bound_is_the_one_of_its_runs(self) -> None:
        h = _history(_tag(0, "w", 30))
        self.assertEqual(h.spread.key_bound("w", COMMAND, FAM, h._by_exact.get(COMMAND), h._by_family.get(FAM),
                                            h._valid_memory_sample), FAMILY)

    def test_b_three_runs_come_down_to_the_command_bound(self) -> None:
        h = _history(_tag(0, "w", 3))
        self.assertAlmostEqual(_combined(h, "w"), FAMILY)

    def test_c_a_key_without_runs_takes_the_command_bound_too(self) -> None:
        h = _history()
        self.assertAlmostEqual(_combined(h, "new"), FAMILY)

    def test_d_30_runs_and_a_host_kill_come_down(self) -> None:
        h = _history(_tag(0, "w", 30, kills=((KILL_HOST, 3.0),)))
        self.assertAlmostEqual(_combined(h, "w"), FAMILY)

    def test_e_31_runs_and_two_host_kills_come_down(self) -> None:
        h = _history(_tag(0, "w", 31, kills=((KILL_HOST, 3.0), (KILL_HOST, 5.0))))
        self.assertAlmostEqual(_combined(h, "w"), FAMILY)

    def test_f_30_runs_without_a_kill_keep_their_margin_where_it_is_below_the_bound(self) -> None:
        h = _history(_tag(0, "w", 30, top=5.0), command=_command(10_000, top=9.0))
        few = _combined(h, "w")
        self.assertGreater(few, 5.0)  # its largest, with the margin of 30 runs
        self.assertLess(few, 9.0)

    def test_g_a_key_whose_own_sizes_exceed_the_bound_keeps_them(self) -> None:
        h = _history(_tag(0, "w", 30, top=9.0))
        self.assertGreaterEqual(_combined(h, "w"), 9.0)

    def test_h_a_key_with_runs_of_its_own_to_the_order_statistic_is_unchanged(self) -> None:
        h = _history(_tag(0, "w", 50, top=6.0), command=_command(10_000, top=5.5))
        self.assertAlmostEqual(_combined(h, "w"), 6.0)  # its own bound, above the command's

    def test_i_a_command_without_50_runs_does_not_cap(self) -> None:
        h = _history(_tag(0, "w", 15), command=_command(10_000)[:30] + _elsewhere())  # 45 runs in the family
        self.assertGreater(_combined(h, "w"), FAMILY)

    def test_j_the_private_reservation_is_capped_too(self) -> None:
        h = _history(_tag(0, "w", 3))
        self.assertAlmostEqual(_private(h, "w"), FAMILY * 0.65, places=3)  # the bound of the command's private peaks


class TestKillCauses(unittest.TestCase):
    def test_a_a_host_kill_below_the_bound_does_not_widen(self) -> None:
        without = _history(_tag(0, "w", 30))
        killed = _history(_tag(0, "w", 30, kills=((KILL_HOST, 3.0),)))
        self.assertAlmostEqual(_combined(killed, "w"), _combined(without, "w"))
        self.assertAlmostEqual(_private(killed, "w"), _private(without, "w"))
        self.assertEqual(killed.censored_floor_gib(_spec("w")), 0.0)
        self.assertEqual(killed.censored_private_floor_gib(_spec("w")), 0.0)

    def test_b_a_host_kill_past_the_bound_widens(self) -> None:
        h = _history(_tag(0, "w", 30, kills=((KILL_HOST, 12.0),)))
        self.assertGreaterEqual(_combined(h, "w"), 12.0)  # the floor of the size it reached
        self.assertEqual(h.censored_floor_gib(_spec("w")), 12.0)

    def test_c_an_own_limit_kill_widens_also_past_the_bound(self) -> None:
        h = _history(_tag(0, "w", 30, kills=((KILL_OWN, 3.0),)))
        self.assertGreater(_combined(h, "w"), FAMILY)
        self.assertEqual(h.censored_floor_gib(_spec("w")), 3.0)

    def test_d_a_kill_of_unknown_cause_is_an_own_limit_kill(self) -> None:
        unknown = _history(_tag(0, "w", 30, kills=((1, 3.0),)))  # the value of every row recorded before the cause was
        own = _history(_tag(0, "w", 30, kills=((KILL_OWN, 3.0),)))
        self.assertEqual(_combined(unknown, "w"), _combined(own, "w"))
        self.assertEqual(KILL_OWN, 1)

    def test_e_a_host_kill_does_not_lift_a_command_with_no_bound(self) -> None:
        """No command or family of 50 runs: a host kill widens as every kill did."""
        h = _history(_tag(0, "w", 3, kills=((KILL_HOST, 3.0),)), command=_command(10_000)[:30] + _elsewhere())
        self.assertGreater(_combined(h, "w"), FAMILY)

    def test_f_a_kill_in_the_command_window_ends_its_bound(self) -> None:
        cmd = _command(10_000)
        cmd[-1] = _run(10_049, None, 3.0, kill=KILL_HOST)
        h = _history(_tag(0, "w", 3), command=cmd)
        self.assertGreater(_combined(h, "w"), FAMILY)  # the bound of the command is not defined with a kill: as before


if __name__ == "__main__":
    unittest.main()
