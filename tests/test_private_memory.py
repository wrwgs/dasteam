"""Private-memory admission: same-level bounds and one linear mapped charge per checkout."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue.dispatcher import _live_mapped_resident
from dasteam.queue.scheduler import (
    Accounts,
    History,
    PlanEstimate,
    RunningShardView,
    _committed_with_charge,
    checkout_root,
    committed_mem_gib,
    default_plan_estimate,
    mapped_tree_charge,
    model_plan_estimate,
    plan,
    running_charge,
    shard_mem_cap_gib,
)


def _row(
    key: str,
    family: str,
    *,
    anon: float,
    private: float | None,
    mapped: float | None,
    source: str | None,
) -> dict:
    return {
        "key_exact": key,
        "key_family": family,
        "anon_gib": anon,
        "private_peak_v1_gib": private,
        "mapped_peak_v1_gib": mapped,
        "private_source_v1": source,
        "mean_cores": 1.0,
        "wall_s": 30.0,
        "exit_code": 0,
    }


def _job(jid: str, cwd: str, *, key: str = "k|child") -> dict:
    now = 1_700_000_000.0
    return {
        "id": jid,
        "who": "t",
        "team": "default",
        "prio": "medium",
        "state": "queued",
        "created_at": now,
        "cancel_requested": False,
        "cancel_shards": [],
        "manifest": {"shards": [{
            "id": "s",
            "cores": 1,
            "expected_s": 30.0,
            "writes": [],
            "pools": {},
            "key_exact": key,
            "key_family": "k|f",
            "cwd": cwd,
        }]},
        "shards": [{"shard_id": "s", "state": "ready", "ready_at": now}],
    }


def _spec(cwd: str | None, *, key: str = "k|child") -> dict:
    return {"key_exact": key, "key_family": "k|f", "cwd": cwd, "cores": 1, "expected_s": 30.0}


class MappedCharge(unittest.TestCase):
    def test_one_maximum_per_checkout(self) -> None:
        same = [("tree", 2.33, 0.0), ("tree", 1.10, 0.0)]
        self.assertAlmostEqual(mapped_tree_charge(same), 2.33)
        self.assertAlmostEqual(mapped_tree_charge([("tree", 2.33, 2.0)]), 0.33)
        self.assertEqual(mapped_tree_charge([]), 0.0)
        self.assertAlmostEqual(mapped_tree_charge([("a", 2.33, 0.0), ("b", 1.50, 0.0)]), 3.83)
        self.assertEqual(mapped_tree_charge([(None, 2.33, 0.0), ("tree", None, 0.0)]), 0.0)

    def test_charge_is_linear_beside_the_quadrature(self) -> None:
        items = [(0.0, 1.0, 5.0), (0.0, 1.0, 5.0)]
        base, _, _ = committed_mem_gib(items, pending_factor=0.5)
        self.assertAlmostEqual(base, 6.656854, places=3)
        got = _committed_with_charge(items, [("tree", 2.33, 0.0)], 0.5)
        self.assertAlmostEqual(got, base + 2.33)
        folded, _, _ = committed_mem_gib(
            [(0.0, 1.0, 5.0 + 2.33), (0.0, 1.0, 5.0 + 2.33)], pending_factor=0.5,
        )
        self.assertNotAlmostEqual(got, folded, places=2)
        self.assertNotAlmostEqual(got, base + 2.33 * 0.5, places=2)

    def test_checkout_is_the_nearest_git_parent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / ".git").mkdir()
            nested = root / "pkg"
            nested.mkdir()
            self.assertEqual(checkout_root(str(nested)), os.path.realpath(tmp))
        self.assertIsNone(checkout_root("/no/such/checkout"))
        self.assertIsNone(checkout_root(None))

    def test_host_tree_copy_does_not_share_a_key(self) -> None:
        est = PlanEstimate(1.0, 1.0, None, 1.0, 30.0, mapped_gib=3.0, checkout="/src")
        self.assertEqual(running_charge(est, "job", private_copy=True, resident=1.0), ("job:/src", 3.0, 1.0))
        self.assertEqual(running_charge(est, "job", private_copy=False, resident=0.0), ("/src", 3.0, 0.0))
        plain = PlanEstimate(1.0, 1.0, None, 1.0, 30.0)
        self.assertEqual(running_charge(plain, "job", private_copy=True, resident=4.0), (None, None, 0.0))

    def test_event_omits_an_absent_charge(self) -> None:
        plain = PlanEstimate(1.0, 2.0, None, 1.0, 30.0)
        ev = plain.to_event()
        self.assertNotIn("mapped", ev)
        self.assertNotIn("checkout", ev)
        self.assertIsNone(PlanEstimate.from_event(ev).mapped_gib)
        charged = PlanEstimate(1.0, 1.0, None, 1.0, 30.0, mapped_gib=3.0, checkout="/src")
        back = PlanEstimate.from_event(charged.to_event())
        self.assertEqual((back.mapped_gib, back.checkout), (3.0, "/src"))

    def test_missing_live_sample_counts_as_no_resident(self) -> None:
        with mock.patch("dasteam.platform.metrics.proc_mapped_file_gib", side_effect=[1.5, None]), \
                mock.patch("dasteam.platform.metrics.proc_gone_or_zombie", return_value=False):
            self.assertEqual(_live_mapped_resident([1, 2]), 0.0)
        with mock.patch("dasteam.platform.metrics.proc_mapped_file_gib", side_effect=[1.5, None]), \
                mock.patch("dasteam.platform.metrics.proc_gone_or_zombie", return_value=True):
            self.assertEqual(_live_mapped_resident([1, 2]), 1.5)
        with mock.patch("dasteam.platform.metrics.proc_mapped_file_gib", return_value=1.5):
            self.assertEqual(_live_mapped_resident([1, 2]), 1.5)
        self.assertEqual(_live_mapped_resident([]), 0.0)


class PrivateProfile(unittest.TestCase):
    def _adjusted(self, n: int = 10, *, key: str = "k|child", anon: float = 4.0,
                  private: float = 1.0, mapped: float = 3.0) -> list[dict]:
        return [_row(key, "k|f", anon=anon, private=private, mapped=mapped, source="rss_adjusted") for _ in range(n)]

    def test_family_private_without_a_mapped_figure_stays_combined(self) -> None:
        rows = [
            _row("k|sib", "k|f", anon=4.0, private=0.1, mapped=None, source="sampled_only")
            for _ in range(3)
        ]
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(rows, cfg)
        spec = _spec("/no/such/checkout")
        self.assertIsNone(hist.shard_private_profile(spec))
        est = default_plan_estimate(hist, spec)
        self.assertIsNone(est.mapped_gib)
        self.assertEqual(est.bound_gib, hist.shard_mem_profile_gib(spec)[1])

    def test_exact_adjusted_row_reserves_private_and_mapped(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / ".git").mkdir()
            cfg = QueueConfig(private_memory_admission=True)
            hist = History(self._adjusted(), cfg)
            spec = _spec(str(root))
            est = default_plan_estimate(hist, spec)
            self.assertEqual(est.src, "private")
            self.assertEqual(est.bound_gib, 1.0)
            self.assertEqual(est.mapped_gib, 3.0)
            self.assertEqual(est.checkout, os.path.realpath(tmp))

    def test_no_checkout_keeps_the_combined_reservation(self) -> None:
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(self._adjusted(), cfg)
        spec = _spec("/no/such/checkout")
        self.assertIsNotNone(hist.shard_private_profile(spec))
        est = default_plan_estimate(hist, spec)
        self.assertIsNone(est.mapped_gib)
        self.assertIsNone(est.checkout)
        self.assertEqual(est.bound_gib, hist.shard_mem_profile_gib(spec)[1])

    def test_flag_off_ignores_the_split(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            hist = History(self._adjusted(), QueueConfig())
            spec = _spec(tmp)
            est = default_plan_estimate(hist, spec)
            self.assertIsNone(est.mapped_gib)
            self.assertEqual(est.bound_gib, hist.shard_mem_profile_gib(spec)[1])
            self.assertNotEqual(est.src, "private")

    def test_family_adjusted_figure_is_used_when_the_command_has_none(self) -> None:
        rows = self._adjusted(3, key="k|sib", anon=9.0, private=2.0, mapped=5.0)
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            hist = History(rows, QueueConfig(private_memory_admission=True))
            spec = _spec(tmp)
            est = default_plan_estimate(hist, spec)
            self.assertEqual(est.bound_gib, 2.5)
            self.assertEqual(est.mapped_gib, 5.0)
            self.assertGreater(hist.shard_mem_profile_gib(spec)[1], 11.0)

    def test_two_family_rows_do_not_qualify(self) -> None:
        rows = self._adjusted(2, key="k|sib", anon=9.0, private=2.0, mapped=5.0)
        hist = History(rows, QueueConfig(private_memory_admission=True))
        self.assertIsNone(hist.shard_private_profile(_spec(None)))

    def test_kill_cap_stays_on_the_combined_peak(self) -> None:
        rows = self._adjusted(anon=30.0, private=1.0, mapped=2.0)
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(rows, cfg)
        self.assertEqual(hist.mem_peak_gib("k|child", "k|f")[0], 30.0)
        self.assertEqual(hist.mem_cap_gib("k|child", "k|f"), shard_mem_cap_gib(30.0, None, cfg))
        self.assertEqual(shard_mem_cap_gib(1.0, None, cfg), 24.0)
        self.assertGreater(hist.mem_cap_gib("k|child", "k|f"), 24.0)

    def test_unqualified_shard_keeps_the_model_memory(self) -> None:
        rows = [
            _row("k|sib", "k|f", anon=4.0, private=0.1, mapped=None, source="sampled_only")
            for _ in range(3)
        ]
        hist = History(rows, QueueConfig(private_memory_admission=True))
        pred = [9.0, 9.0, 2.0, 2.0, 40.0, 40.0, 8.0, 12.0]
        est = model_plan_estimate(pred, pred, _spec("/no/such/checkout"), hist)
        self.assertEqual(est.src, "model")
        self.assertEqual(est.bound_gib, 12.0)
        self.assertEqual((est.cores, est.expected_s), (2.0, 40.0))
        self.assertIsNone(est.mapped_gib)

    def test_qualifying_shard_keeps_the_model_cores(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            hist = History(self._adjusted(), QueueConfig(private_memory_admission=True))
            pred = [9.0, 9.0, 2.0, 2.0, 40.0, 40.0, 8.0, 12.0]
            est = model_plan_estimate(pred, pred, _spec(tmp), hist)
            self.assertEqual(est.src, "private")
            self.assertEqual(est.bound_gib, 1.0)
            self.assertEqual(est.mapped_gib, 3.0)
            self.assertEqual((est.cores, est.expected_s), (2.0, 40.0))


class PrivateAdmission(unittest.TestCase):
    def _plan(self, jobs: list[dict], hist: History, *, room: float,
              running: list[RunningShardView] | None = None) -> list[str]:
        result = plan(
            jobs=jobs,
            running=running or [],
            cores_effective=8.0,
            outside_busy_cores=0.0,
            mem_headroom_gib=room,
            accounts=Accounts(),
            history=hist,
            cfg=hist.cfg,
            now=1_700_000_000.0,
        )
        return sorted(shard.job_id for shard in result.starts)

    def test_one_checkout_starts_both_shards_only_when_the_flag_is_on(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            rows = [
                _row("k|child", "k|f", anon=4.0, private=1.0, mapped=3.0, source="rss_adjusted")
                for _ in range(10)
            ]
            jobs = [_job("a", tmp), _job("b", tmp)]
            on = History(rows, QueueConfig(private_memory_admission=True, mem_reserve_gib=0.0))
            off = History(rows, QueueConfig(mem_reserve_gib=0.0))
            self.assertEqual(self._plan(jobs, on, room=6.0), ["a", "b"])
            self.assertEqual(self._plan(jobs, off, room=6.0), ["a"])

    def test_a_running_shard_shares_its_tree_charge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = os.path.realpath(tmp)
            (Path(tmp) / ".git").mkdir()
            rows = [
                _row("k|child", "k|f", anon=4.0, private=1.0, mapped=3.0, source="rss_adjusted")
                for _ in range(10)
            ]
            hist = History(rows, QueueConfig(private_memory_admission=True, mem_reserve_gib=0.0))
            running = [RunningShardView(
                job_id="live", shard_id="s", who="t", team="default", prio="medium",
                writes=[], pools={}, bound_gib=1.0, typical_gib=1.0, mem_gib=1.0,
                counted_cores=1.0, started_at=1_700_000_000.0 - 10, expected_s=30.0,
                checkout=root, mapped_gib=3.0, mapped_resident_gib=0.0,
            )]
            self.assertEqual(self._plan([_job("next", tmp)], hist, room=4.0, running=running), ["next"])


if __name__ == "__main__":
    unittest.main()
