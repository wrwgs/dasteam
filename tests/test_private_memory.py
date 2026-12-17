"""Private-memory admission: spread bounds and one linear mapped charge per checkout."""

from __future__ import annotations

import math
import os
import random
import statistics
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue.checkout import charge_key, checkout_root
from dasteam.queue.dispatcher import _live_mapped_resident
from dasteam.queue.mem_spread import MemSpread
from dasteam.queue.manifest import write_sets_overlap
from dasteam.queue.scheduler import (
    Accounts,
    CandidateShard,
    History,
    PlanEstimate,
    RunningShardView,
    _HostTimeline,
    _WorkerState,
    _check_admission,
    _committed_with_charge,
    _fits_beside,
    _mem_terms,
    _mem_total,
    _shadow_time,
    _worker_headroom_score,
    candidate_mapped,
    committed_mem_gib,
    default_plan_estimate,
    mapped_tree_charge,
    mem_model_summary,
    model_plan_estimate,
    own_host_tree,
    plan,
    running_charge,
    shard_mem_cap_gib,
)


def _stamp(rows: list[dict]) -> list[dict]:
    """Float `recorded_at` and no integer id, so the global fit counts every scored row.

    A missing `typ_gib` becomes that row's private peak. The combined spread still scores
    against `typ_gib`; the private spread reconstructs its own typical and does not read it."""
    for i, row in enumerate(rows):
        row["recorded_at"] = float(i) + 1.0
        if row.get("typ_gib") is None and row.get("private_peak_v1_gib") is not None:
            row["typ_gib"] = float(row["private_peak_v1_gib"])
    return rows


def _prior(n: int = 60) -> list[dict]:
    """Other commands' adjusted rows: a private spread prior, not this command's level.

    The first rows of a level have no prior private typical and are not scored, so the
    prior is longer than the global fit's minimum."""
    return [
        _row(f"other|{i}", "other|f", anon=1.0, private=1.0, mapped=1.0, source="rss_adjusted")
        for i in range(n)
    ]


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


def _varied_family(n: int = 80, seed: int = 0) -> list[dict]:
    """One sibling command's private peaks, lognormal, each planned at a combined typical of 30 GiB.

    The child `k|child` has no rows, so its reservation is the family fit: no floor and no
    order statistic. Scoring those peaks against 30 GiB makes every score negative."""
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        peak = round(math.exp(rng.gauss(0.0, 0.55)), 3)
        row = _row("k|sib", "k|f", anon=40.0, private=peak, mapped=1.0, source="rss_adjusted")
        row["typ_gib"] = 30.0
        row["recorded_at"] = float(i) + 1.0
        rows.append(row)
    return rows


def _empirical_floor(sizes: list[float], alpha: float) -> float:
    """The smallest size at most `floor(alpha * n)` of `sizes` exceed (the spread's floor)."""
    n = len(sizes)
    k = math.floor(alpha * n + 1e-9)
    return float(sorted(sizes)[n - 1 - k])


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

    def test_checkout_root_is_cached_per_cwd(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / ".git").mkdir()
            nested = root / "pkg"
            nested.mkdir()
            cache: dict[str, str | None] = {}
            calls = {"n": 0}
            real = os.path.realpath

            def counting(path: str) -> str:
                calls["n"] += 1
                return real(path)

            with mock.patch("dasteam.queue.checkout.os.path.realpath", side_effect=counting):
                first = checkout_root(str(nested), cache)
                seen = calls["n"]
                self.assertGreater(seen, 0)
                second = checkout_root(str(nested), cache)
                self.assertEqual(calls["n"], seen)
            self.assertEqual(first, second)
            self.assertEqual(first, os.path.realpath(tmp))

    def test_charge_key_is_the_workspace_outside_a_checkout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / ".git").mkdir()
            workspace = root / "job"
            workspace.mkdir()
            outside = "/no/such/checkout"
            git, key = charge_key(str(root / "missing-cwd-parent"), str(workspace))
            self.assertIsNone(git)
            self.assertEqual(key, os.path.realpath(workspace))
            git, key = charge_key(str(root), str(workspace))
            self.assertEqual((git, key), (os.path.realpath(tmp), os.path.realpath(tmp)))
            self.assertIsNone(charge_key(outside, None)[1])
            self.assertIsNone(charge_key(outside, str(workspace / "absent"))[1])
        with tempfile.TemporaryDirectory() as bare:
            cwd = Path(bare) / "cwd"
            job = Path(bare) / "job"
            cwd.mkdir()
            job.mkdir()
            git, key = charge_key(str(cwd), str(job))
            self.assertIsNone(git)
            self.assertEqual(key, os.path.realpath(job))

    def test_running_and_waiting_host_tree_shards_share_a_key(self) -> None:
        est = PlanEstimate(1.0, 1.0, None, 1.0, 30.0, mapped_gib=3.0, checkout="/src")
        cand = CandidateShard(
            "job", "s", "t", "default", "medium", {}, 0.0, 1.0, 1.0, 30.0,
            in_tree=True, est=est,
        )
        waiting = candidate_mapped(cand, worker="w", is_local=False, host_trees=True)
        running = running_charge(
            est, "job",
            private_copy=own_host_tree(is_local=False, in_tree=cand.in_tree, host_trees=True),
            resident=0.0,
        )
        self.assertEqual(waiting[0], "job:/src")
        self.assertEqual(running[0], waiting[0])
        shared_waiting = candidate_mapped(cand, worker="w", is_local=False, host_trees=False)
        shared_running = running_charge(
            est, "job",
            private_copy=own_host_tree(is_local=False, in_tree=cand.in_tree, host_trees=False),
            resident=0.0,
        )
        self.assertEqual(shared_waiting[0], "/src")
        self.assertEqual(shared_running[0], shared_waiting[0])

    def test_frozen_local_tree_gets_its_own_mapped_charge(self) -> None:
        est = PlanEstimate(1.0, 1.0, None, 1.0, 30.0, mapped_gib=3.0, checkout='/src')
        cand = CandidateShard('job', 's', 't', 'default', 'medium', {}, 0.0, 1.0, 1.0, 30.0,
                              in_tree=True, isolated_local=True, est=est)
        waiting = candidate_mapped(cand, worker=None, is_local=True, host_trees=False)
        running = running_charge(est, 'job', private_copy=True, resident=0.0)
        self.assertEqual(waiting[0], 'job:/src')
        self.assertEqual(running[0], waiting[0])

    def test_start_keeps_the_mapped_charge(self) -> None:
        est = PlanEstimate(1.0, 1.5, None, 1.0, 30.0, src="private", mapped_gib=3.0, checkout="/src")
        cand = CandidateShard(
            "job", "s", "t", "default", "medium", {}, 0.0,
            est.bound_gib, est.cores, est.expected_s, est=est,
        )
        started = cand.start_estimate(est.bound_gib)
        self.assertEqual((started.mapped_gib, started.checkout, started.src), (3.0, "/src", "private"))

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

    def _spread_upper(self, hist: History, spec: dict, peaks: list[float]) -> float:
        """The reservation `shard_private_profile` must return: the private spread, not p75."""
        typical = max(0.25, round(float(statistics.median(peaks)), 3))
        fit = hist._private_spread(hist.memory_key(spec), spec["key_family"])
        self.assertIsNotNone(fit)
        cap = hist.mem_cap_gib(spec["key_exact"], spec["key_family"], spec.get("mem_cap_gib"))
        assert fit is not None
        reserved = max(typical, min(hist.private_spread.reservation_gib(typical, fit), cap))
        return max(typical, round(reserved, 3))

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

    def test_three_private_runs_without_a_prior_stay_combined(self) -> None:
        peaks = [1.0, 2.0, 8.0]
        rows = [
            _row("k|child", "k|f", anon=4.0, private=peak, mapped=3.0, source="rss_adjusted")
            for peak in peaks
        ]
        hist = History(_stamp(rows), QueueConfig(private_memory_admission=True))
        spec = _spec("/tmp")
        self.assertIsNone(hist.shard_private_profile(spec))
        est = default_plan_estimate(hist, spec)
        self.assertIsNone(est.mapped_gib)
        self.assertEqual(est.bound_gib, hist.shard_mem_profile_gib(spec)[1])
        self.assertNotEqual(est.bound_gib, 10.0)

    def test_exact_adjusted_row_reserves_private_and_mapped(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / ".git").mkdir()
            cfg = QueueConfig(private_memory_admission=True)
            hist = History(_stamp(_prior() + self._adjusted()), cfg)
            spec = _spec(str(root))
            est = default_plan_estimate(hist, spec)
            self.assertEqual(est.src, "private")
            self.assertEqual(est.bound_gib, self._spread_upper(hist, spec, [1.0] * 10))
            self.assertNotEqual(est.bound_gib, 1.25)
            self.assertEqual(est.mapped_gib, 3.0)
            self.assertEqual(est.checkout, os.path.realpath(tmp))

    def test_no_checkout_keeps_the_combined_reservation(self) -> None:
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(_stamp(_prior() + self._adjusted()), cfg)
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
        peaks = [1.0, 2.0, 8.0]
        rows = _stamp(_prior() + [
            {
                **_row("k|sib", "k|f", anon=9.0, private=peak, mapped=5.0, source="rss_adjusted"),
                "typ_gib": 2.0,
            }
            for peak in peaks
        ])
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            hist = History(rows, QueueConfig(private_memory_admission=True))
            spec = _spec(tmp)
            est = default_plan_estimate(hist, spec)
            self.assertEqual(est.bound_gib, self._spread_upper(hist, spec, peaks))
            self.assertNotEqual(est.bound_gib, 10.0)
            self.assertEqual(est.mapped_gib, 5.0)
            self.assertGreater(hist.shard_mem_profile_gib(spec)[1], est.bound_gib)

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
            hist = History(_stamp(_prior() + self._adjusted()), QueueConfig(private_memory_admission=True))
            pred = [9.0, 9.0, 2.0, 2.0, 40.0, 40.0, 8.0, 12.0]
            spec = _spec(tmp)
            est = model_plan_estimate(pred, pred, spec, hist)
            self.assertEqual(est.src, "private")
            self.assertEqual(est.bound_gib, self._spread_upper(hist, spec, [1.0] * 10))
            self.assertEqual(est.mapped_gib, 3.0)
            self.assertEqual((est.cores, est.expected_s), (2.0, 40.0))

    def test_constant_private_peaks_reserve_the_typical(self) -> None:
        rows = _stamp([
            {
                **_row("k|child", "k|f", anon=4.0, private=1.0, mapped=1.0, source="rss_adjusted"),
                "typ_gib": 20.0,
            }
            for _ in range(60)
        ])
        hist = History(rows, QueueConfig(private_memory_admission=True))
        profile = hist.shard_private_profile(_spec(None))
        self.assertIsNotNone(profile)
        assert profile is not None
        typical, upper, source, _mapped = profile
        self.assertEqual(source[:5], "exact")
        self.assertEqual(typical, 1.0)
        self.assertEqual(upper, 1.0)

    def test_family_spread_covers_the_empirical_private_quantile(self) -> None:
        rows = _varied_family()
        hist = History(rows, QueueConfig(private_memory_admission=True))
        profile = hist.shard_private_profile(_spec(None))
        self.assertIsNotNone(profile)
        assert profile is not None
        typical, upper, source, _mapped = profile
        self.assertEqual(source[:6], "family")
        fit = hist._private_spread("k|child", "k|f")
        self.assertIsNotNone(fit)
        assert fit is not None
        self.assertIsNone(fit.floor_gib)
        self.assertIsNone(fit.rank_size_gib)
        scored = [float(r["private_peak_v1_gib"]) for r in rows
                  if hist._planned_private_typical(r) is not None]
        empirical = _empirical_floor(scored, hist.cfg.mem_exceed_target)
        self.assertGreater(empirical, typical)
        self.assertGreaterEqual(upper, empirical)

    def test_combined_typical_scoring_reserves_the_median(self) -> None:
        """The old score, private peak against the stored combined typical, has no positive tail.

        The family fit carries no floor, so that score reserves the median. The reconstructed
        private typical does not."""
        rows = _varied_family()
        hist = History(rows, QueueConfig(private_memory_admission=True))
        profile = hist.shard_private_profile(_spec(None))
        assert profile is not None
        typical, upper, _source, _mapped = profile
        old = MemSpread(hist.cfg.mem_exceed_target, peak="private_peak_v1_gib")
        global_fit = old.global_fit(hist.rows, hist._private_scored)
        family = old.family_fit("k|f", hist._by_family["k|f"], global_fit, hist._private_scored)
        fit = old.command_fit("k|child", None, family, hist._private_scored)
        assert fit is not None
        old_bound = old.reservation_gib(typical, fit)
        self.assertAlmostEqual(old_bound, typical)
        self.assertGreater(upper, old_bound)

    def test_private_bound_cannot_exceed_the_combined_bound(self) -> None:
        rows = _stamp(_prior() + [
            _row("k|child", "k|f", anon=0.4, private=20.0, mapped=1.0, source="rss_adjusted")
            for _ in range(10)
        ])
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            spec = _spec(tmp)
            on = History(rows, QueueConfig(private_memory_admission=True))
            off = History(rows)
            profile = on.shard_private_profile(spec)
            self.assertIsNotNone(profile)
            assert profile is not None
            combined = off.shard_mem_profile_gib(spec)[1]
            self.assertGreater(profile[1], combined)
            est = default_plan_estimate(on, spec)
            self.assertEqual(est.src, "private")
            self.assertEqual(est.bound_gib, combined)
            self.assertEqual(est.typical_gib, profile[0])
            self.assertEqual(est.mapped_gib, 1.0)
            cand = CandidateShard(
                "j", "s", "t", "default", "medium", spec, 0.0, est.bound_gib, 1.0, 30.0,
                typical_gib=est.typical_gib, est=est,
            )
            self.assertEqual(cand.mem_item[1], est.bound_gib)
            self.assertAlmostEqual(committed_mem_gib([cand.mem_item], pending_factor=1.0)[0], est.bound_gib)
            shadow = off.private_shadow(spec, combined, "history")
            self.assertEqual(shadow["status"], "reserved")
            self.assertEqual(shadow["bound_gib"], combined)
            self.assertEqual(shadow["typical_gib"], profile[0])
            pred = [0.4, 0.4, 1.0, 1.0, 30.0, 30.0, 0.4, 0.5]
            model_off = model_plan_estimate(pred, pred, spec, off)
            model_on = model_plan_estimate(pred, pred, spec, on)
            self.assertEqual(model_on.src, "private")
            self.assertEqual(model_on.bound_gib, model_off.bound_gib)
            self.assertLess(model_on.bound_gib, profile[1])
            self.assertEqual((model_on.cores, model_on.expected_s), (1.0, 30.0))
            self.assertEqual(est.combined_bound_gib, combined)
            back = PlanEstimate.from_event(est.to_event())
            self.assertEqual(back.combined_bound_gib, combined)
            charged = _committed_with_charge(
                [cand.mem_item], [(est.checkout, est.mapped_gib, 0.0)], 1.0,
            )
            self.assertAlmostEqual(charged, est.bound_gib)
            self.assertLess(charged, est.bound_gib + float(est.mapped_gib))

    def test_a_workspace_reserves_the_same_private_bound_as_a_checkout(self) -> None:
        rows = _stamp(_prior() + self._adjusted())
        cfg = QueueConfig(private_memory_admission=True)
        with tempfile.TemporaryDirectory() as bare:
            tree = Path(bare)
            (tree / "a").mkdir()
            (tree / "b").mkdir()
            spec_a = {**_spec(str(tree / "a")), "workspace": bare}
            spec_b = {**_spec(str(tree / "b")), "workspace": bare}
            free = History(rows, cfg)
            est_a = default_plan_estimate(free, spec_a)
            est_b = default_plan_estimate(free, spec_b)
            self.assertEqual(est_a.src, "private")
            self.assertEqual(est_b.src, "private")
            self.assertEqual((est_a.typical_gib, est_a.bound_gib, est_a.mapped_gib),
                             (est_b.typical_gib, est_b.bound_gib, est_b.mapped_gib))
            self.assertEqual(est_a.checkout, os.path.realpath(bare))
            self.assertEqual(est_b.checkout, est_a.checkout)
            one = mapped_tree_charge([
                (est_a.checkout, est_a.mapped_gib, 0.0),
                (est_b.checkout, est_b.mapped_gib, 0.0),
            ])
            self.assertEqual(one, est_a.mapped_gib)
            shadow = History(rows).private_shadow(spec_a, 40.0, "history")
            self.assertEqual(shadow["status"], "reserved")
            self.assertEqual(shadow["checkout"], os.path.realpath(bare))
            cand = CandidateShard(
                "job", "s", "t", "default", "medium", spec_a, 0.0, est_a.bound_gib, 1.0, 30.0,
                in_tree=True, est=est_a,
            )
            prefixed, mapped, _resident = candidate_mapped(
                cand, worker="moderato", is_local=False, host_trees=True)
            self.assertEqual(prefixed, f"job:{os.path.realpath(bare)}")
            self.assertEqual(mapped, est_a.mapped_gib)
            (tree / ".git").mkdir()
            git = History(rows, cfg)
            git_a = default_plan_estimate(git, spec_a)
            git_b = default_plan_estimate(git, spec_b)
            self.assertEqual(git_a.src, "private")
            self.assertEqual((git_a.typical_gib, git_a.bound_gib, git_a.mapped_gib),
                             (est_a.typical_gib, est_a.bound_gib, est_a.mapped_gib))
            self.assertEqual(git_b.bound_gib, est_b.bound_gib)
            self.assertEqual(git_a.checkout, os.path.realpath(bare))
            self.assertEqual(mapped_tree_charge([
                (git_a.checkout, git_a.mapped_gib, 0.0),
                (git_b.checkout, git_b.mapped_gib, 0.0),
            ]), one)

    def test_shadow_records_the_private_profile_while_the_flag_is_off(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            rows = _stamp(_prior() + self._adjusted())
            off = History(rows, QueueConfig())
            on = History(rows, QueueConfig(private_memory_admission=True))
            spec = _spec(tmp)
            self.assertIsNone(off.shard_private_profile(spec))
            shadow = off.private_shadow(spec, 4.0, "model")
            profile = on.shard_private_profile(spec)
            self.assertIsNotNone(profile)
            assert profile is not None
            self.assertEqual(shadow["status"], "reserved")
            self.assertEqual(
                (shadow["typical_gib"], shadow["bound_gib"], shadow["source"], shadow["mapped_gib"]),
                profile)
            self.assertEqual(shadow["checkout"], os.path.realpath(tmp))
            self.assertEqual((shadow["actual_bound_gib"], shadow["actual_src"]), (4.0, "model"))

    def test_shadow_without_a_checkout_names_the_profile_and_stays_unavailable(self) -> None:
        hist = History(_stamp(_prior() + self._adjusted()), QueueConfig())
        shadow = hist.private_shadow(_spec("/no/such/checkout"), 4.0, "model")
        self.assertEqual(shadow["status"], "unavailable")
        self.assertIsNotNone(shadow["typical_gib"])
        self.assertIsNone(shadow["checkout"])

    def test_shadow_is_unavailable_without_a_private_profile(self) -> None:
        rows = _stamp([
            _row("k|child", "k|f", anon=4.0, private=peak, mapped=3.0, source="rss_adjusted")
            for peak in (1.0, 2.0, 8.0)
        ])
        hist = History(rows, QueueConfig())
        shadow = hist.private_shadow(_spec("/tmp"), 4.0, "history")
        self.assertEqual(shadow["status"], "unavailable")
        self.assertIsNone(shadow["typical_gib"])
        self.assertIsNone(shadow["bound_gib"])
        self.assertIsNone(shadow["mapped_gib"])

    def test_appended_rows_fold_without_rebuilding_the_private_windows(self) -> None:
        rows = _stamp(_prior() + self._adjusted())
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(list(rows), cfg)
        spec = _spec(None)
        self.assertEqual(hist.shard_private_profile(spec), History(list(rows), cfg).shard_private_profile(spec))
        windows = hist._private_exact_peaks
        extra = _row("k|child", "k|f", anon=4.0, private=1.0, mapped=3.0, source="rss_adjusted")
        extra["recorded_at"] = rows[-1]["recorded_at"] + 1.0
        extra["typ_gib"] = 1.0
        self.assertTrue(hist.advance([extra], 0.0))
        fresh = History(rows + [extra], cfg)
        self.assertEqual(hist.shard_private_profile(spec), fresh.shard_private_profile(spec))
        self.assertIs(hist._private_exact_peaks, windows)
        self.assertEqual(hist._private_folded, len(hist.rows))

    def test_a_dropped_front_rebuilds_the_private_typicals(self) -> None:
        rows = _stamp(_prior() + self._adjusted())
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(list(rows), cfg)
        spec = _spec(None)
        hist.shard_private_profile(spec)
        windows = hist._private_exact_peaks
        cutoff = rows[10]["recorded_at"]
        self.assertTrue(hist.advance([], cutoff))
        fresh = History(rows[10:], cfg)
        self.assertEqual(hist.shard_private_profile(spec), fresh.shard_private_profile(spec))
        self.assertEqual(hist._private_spread("k|child", "k|f"), fresh._private_spread("k|child", "k|f"))
        self.assertIsNot(hist._private_exact_peaks, windows)

    def test_a_drop_without_a_private_sample_keeps_the_windows(self) -> None:
        plain = [
            _row(f"old|{i}", "old|f", anon=1.0, private=None, mapped=None, source=None)
            for i in range(12)
        ]
        plain.append(_row("old|c", "old|f", anon=1.0, private=2.0, mapped=None, source="rss_conservative"))
        rows = _stamp(plain + _prior() + self._adjusted())
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(list(rows), cfg)
        spec = _spec(None)
        hist.shard_private_profile(spec)
        view = hist.workload_view()
        view.private_admission_profile(spec)
        windows = hist._private_exact_peaks
        view_windows = view._private_exact_peaks
        cutoff = rows[len(plain)]["recorded_at"]
        self.assertTrue(hist.advance([], cutoff))
        kept = rows[len(plain):]
        fresh = History(kept, cfg)
        self.assertEqual(hist.shard_private_profile(spec), fresh.shard_private_profile(spec))
        self.assertEqual(hist._private_spread("k|child", "k|f"), fresh._private_spread("k|child", "k|f"))
        self.assertIs(hist._private_exact_peaks, windows)
        self.assertFalse(hist._private_dirty)
        self.assertIs(view._private_exact_peaks, view_windows)
        self.assertEqual(
            view.private_admission_profile(spec),
            History(kept, QueueConfig(workload_identity=True)).private_admission_profile(spec))

    def test_workload_view_keeps_its_private_spread(self) -> None:
        rows = _stamp(_prior() + self._adjusted())
        hist = History(list(rows), QueueConfig())
        first = hist.workload_view()
        second = hist.workload_view()
        self.assertIs(first, second)
        self.assertIsNot(first.private_spread, hist.private_spread)
        spec = _spec(None)
        self.assertEqual(first.private_admission_profile(spec), hist.private_admission_profile(spec))
        extra = _row("k|child", "k|f", anon=4.0, private=1.0, mapped=3.0, source="rss_adjusted")
        extra["recorded_at"] = rows[-1]["recorded_at"] + 1.0
        extra["typ_gib"] = 1.0
        self.assertTrue(hist.advance([extra], 0.0))
        kept = hist.workload_view()
        self.assertIs(kept, first)
        self.assertEqual(
            kept.private_admission_profile(spec),
            History(rows + [extra], QueueConfig(workload_identity=True)).private_admission_profile(spec))

    def test_a_kept_view_does_not_drop_a_fit_whose_version_stands(self) -> None:
        """An advance inside one global-fit bucket leaves that cached fit in place.

        The adjusted-figure flag is cleared on the view. The fit is not: its version
        still names the same runs, and dropping it would refit on the next lookup."""
        rows = _stamp(_prior() + self._adjusted(n=15))
        for i, row in enumerate(rows):
            row["id"] = i + 1
        hist = History(list(rows), QueueConfig())
        view = hist.workload_view()
        view.private_admission_profile(_spec(None))
        kept = view.private_spread._global
        self.assertIsNotNone(kept)
        extra = _row("k|sib", "k|f", anon=4.0, private=8.0, mapped=1.5, source="rss_adjusted")
        extra["id"] = rows[-1]["id"] + 1
        extra["recorded_at"] = rows[-1]["recorded_at"] + 1.0
        extra["typ_gib"] = 8.0
        self.assertEqual(extra["id"] // 200, rows[-1]["id"] // 200)
        self.assertTrue(hist.advance([extra], 0.0))
        self.assertIsNone(view._has_adjusted)
        self.assertIs(view.private_spread._global, kept)

    def test_a_kept_workload_view_matches_a_fresh_one_after_advance(self) -> None:
        """A view kept across ticks matches one built from the rows after the advance.

        The dropped rows and the appended rows each include a private peak and an
        adjusted mapped figure. The view was already queried, so its copied
        adjusted-figure flag is full when the parent advances."""
        sampled = [
            _row("k|samp", "k|f", anon=2.0, private=0.3, mapped=None, source="sampled_only")
            for _ in range(10)
        ]
        rows = _stamp(_prior() + self._adjusted(n=15) + sampled)
        cfg = QueueConfig(private_memory_admission=True)
        hist = History(list(rows), cfg)
        view = hist.workload_view()
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            specs = [
                _spec(tmp, key="k|child"),
                _spec(None, key="k|samp"),
                _spec(tmp, key="k|sib"),
            ]
            for spec in specs:
                view.shard_private_profile(spec)
                view.private_shadow(spec, 4.0, "model")
            self.assertTrue(view._has_adjusted)
            added = []
            for i in range(10):
                row = _row("k|sib", "k|f", anon=4.0, private=8.0, mapped=1.5, source="rss_adjusted")
                row["recorded_at"] = rows[-1]["recorded_at"] + float(i) + 1.0
                row["typ_gib"] = 8.0
                added.append(row)
            self.assertTrue(hist.advance(added, rows[10]["recorded_at"]))
            self.assertIsNone(view._has_adjusted)
            fresh = History(list(hist.rows), hist.cfg).workload_view()
            for spec in specs:
                self.assertEqual(view.shard_private_profile(spec), fresh.shard_private_profile(spec))
                self.assertEqual(view.private_shadow(spec, 4.0, "model"), fresh.private_shadow(spec, 4.0, "model"))
            self.assertIsNotNone(fresh.shard_private_profile(specs[0]))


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

    def _two(self, typical: float, bound: float, mapped: float | None) -> float:
        items = [(0.0, typical, bound, None), (0.0, typical, bound, None)]
        parts = [] if mapped is None else [( "tree", mapped, 0.0), ("tree", mapped, 0.0)]
        return _committed_with_charge(items, parts, 1.0)

    def _two_shard_job(self, bare: str) -> dict:
        (Path(bare) / "b").mkdir()
        job = _job("a", bare)
        job["manifest"]["workspace"] = bare
        second = dict(job["manifest"]["shards"][0])
        second["id"] = "t"
        second["cwd"] = str(Path(bare) / "b")
        job["manifest"]["shards"].append(second)
        job["shards"].append({"shard_id": "t", "state": "ready", "ready_at": job["created_at"]})
        return job

    def _started(self, job: dict, hist: History) -> list:
        result = plan(
            jobs=[job], running=[], cores_effective=8.0, outside_busy_cores=0.0,
            mem_headroom_gib=100.0, accounts=Accounts(), history=hist, cfg=hist.cfg,
            now=1_700_000_000.0,
        )
        self.assertEqual(sorted(s.shard_id for s in result.starts), ["s", "t"])
        ests = [s.est for s in result.starts]
        self.assertTrue(all(e is not None and e.src == "private" for e in ests))
        return ests

    def test_two_shards_share_one_charge_on_a_workspace_or_a_checkout(self) -> None:
        rows = _stamp(_prior() + [
            _row("k|child", "k|f", anon=4.0, private=1.0, mapped=3.0, source="rss_adjusted")
            for _ in range(10)
        ])
        cfg = QueueConfig(private_memory_admission=True, mem_reserve_gib=0.0)
        with tempfile.TemporaryDirectory() as bare:
            job = self._two_shard_job(bare)
            free = self._started(job, History(rows, cfg))
            self.assertEqual(free[0].checkout, free[1].checkout)
            self.assertEqual(free[0].bound_gib, free[1].bound_gib)
            one = mapped_tree_charge([(e.checkout, e.mapped_gib, 0.0) for e in free])
            self.assertEqual(one, free[0].mapped_gib)
            self.assertEqual(free[0].checkout, os.path.realpath(bare))
            (Path(bare) / ".git").mkdir()
            git = self._started(job, History(rows, cfg))
            self.assertEqual(
                [(e.typical_gib, e.bound_gib, e.mapped_gib) for e in git],
                [(e.typical_gib, e.bound_gib, e.mapped_gib) for e in free],
            )
            self.assertEqual(mapped_tree_charge([(e.checkout, e.mapped_gib, 0.0) for e in git]), one)

    def test_one_checkout_starts_both_shards_only_when_the_flag_is_on(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            rows = _stamp(_prior() + [
                _row("k|child", "k|f", anon=4.0, private=1.0, mapped=3.0, source="rss_adjusted")
                for _ in range(10)
            ])
            jobs = [_job("a", tmp), _job("b", tmp)]
            on = History(rows, QueueConfig(private_memory_admission=True, mem_reserve_gib=0.0))
            off = History(rows, QueueConfig(mem_reserve_gib=0.0))
            spec = _spec(tmp)
            priv = default_plan_estimate(on, spec)
            comb = default_plan_estimate(off, spec)
            two_on = self._two(priv.typical_gib, priv.bound_gib, priv.mapped_gib)
            two_off = self._two(comb.typical_gib, comb.bound_gib, None)
            self.assertLess(two_on, two_off)
            room = (two_on + two_off) / 2.0
            self.assertEqual(self._plan(jobs, on, room=room), ["a", "b"])
            self.assertEqual(self._plan(jobs, off, room=room), ["a"])

    def test_a_running_shard_shares_its_tree_charge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = os.path.realpath(tmp)
            (Path(tmp) / ".git").mkdir()
            rows = _stamp(_prior() + [
                _row("k|child", "k|f", anon=4.0, private=1.0, mapped=3.0, source="rss_adjusted")
                for _ in range(10)
            ])
            hist = History(rows, QueueConfig(private_memory_admission=True, mem_reserve_gib=0.0))
            est = default_plan_estimate(hist, _spec(tmp))
            assert est.mapped_gib is not None
            running = [RunningShardView(
                job_id="live", shard_id="s", who="t", team="default", prio="medium",
                writes=[], pools={}, bound_gib=est.bound_gib, typical_gib=est.typical_gib,
                mean_gib=est.mean_gib,
                mem_gib=0.0, counted_cores=1.0, started_at=1_700_000_000.0 - 10, expected_s=30.0,
                checkout=root, mapped_gib=est.mapped_gib, mapped_resident_gib=0.0,
                combined_typical_gib=est.combined_typical_gib,
                combined_bound_gib=est.combined_bound_gib,
                combined_mean_gib=est.combined_mean_gib,
            )]
            shared = self._two(est.typical_gib, est.bound_gib, est.mapped_gib)
            separate = _committed_with_charge(
                [(0.0, est.typical_gib, est.bound_gib, None), (0.0, est.typical_gib, est.bound_gib, None)],
                [(root, est.mapped_gib, 0.0), ("/other", est.mapped_gib, 0.0)],
                1.0,
            )
            self.assertLess(shared, separate)
            self.assertEqual(
                self._plan([_job("next", tmp)], hist, room=shared + 0.05, running=running), ["next"],
            )
            self.assertEqual(
                self._plan([_job("next", tmp)], hist, room=shared - 0.05, running=running), [],
            )

    def test_a_capped_bound_does_not_commit_the_charge_on_top(self) -> None:
        """A private bound already at the combined bound must not take the tree charge on top.

        The charge is shared, so capping each shard cannot remove it. The host commits
        today's combined quadrature instead."""
        rows = _stamp(_prior() + [
            _row("k|child", "k|f", anon=0.4, private=20.0, mapped=1.0, source="rss_adjusted")
            for _ in range(10)
        ])
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / ".git").mkdir()
            cfg = QueueConfig(private_memory_admission=True, mem_reserve_gib=0.0)
            hist = History(rows, cfg)
            est = default_plan_estimate(hist, _spec(tmp))
            self.assertEqual(est.src, "private")
            self.assertEqual(est.bound_gib, est.combined_bound_gib)
            filler = RunningShardView(
                job_id="live", shard_id="s", who="t", team="default", prio="medium",
                writes=[], pools={}, bound_gib=0.25, typical_gib=0.25,
                mem_gib=0.0, counted_cores=1.0, started_at=1_700_000_000.0 - 10, expected_s=30.0,
            )
            cand = CandidateShard(
                "j", "s", "t", "default", "medium", _spec(tmp), 0.0, est.bound_gib, 1.0, 30.0,
                typical_gib=est.typical_gib, mean_gib=est.mean_gib, est=est,
            )
            parts = [(est.checkout, est.mapped_gib, 0.0)]
            today = _committed_with_charge([filler.mem_item, cand.mem_item], parts, 1.0)
            stage2, _, _ = committed_mem_gib(
                [filler.mem_item, cand.mem_item[:4]], pending_factor=1.0,
            )
            stage2 += float(est.mapped_gib)
            self.assertLess(today, stage2)
            self.assertEqual(
                self._plan([_job("j", tmp)], hist, room=today + 0.05, running=[filler]), ["j"],
            )
            self.assertEqual(
                self._plan([_job("j", tmp)], hist, room=today - 0.05, running=[filler]), [],
            )


def _main_commitment(items: list[tuple], parts, pending_factor: float) -> float:
    """The commitment main computes: the quadrature plus the linear tree charge.

    No minimum. A flag-off shard has no combined bound beside its reservation, so
    this is the number every commitment site returned before the smaller-of-two rule."""
    total, _, _ = committed_mem_gib(items, pending_factor=pending_factor)
    return total + mapped_tree_charge(parts)


class FlagOffMatchesMain(unittest.TestCase):
    """With private admission off, a charge key does not switch on the minimum.

    The generated shards include mapped figures. Each commitment site is compared
    with the quadrature plus that linear charge, which is what main commits."""

    def setUp(self) -> None:
        self.now = 1_700_000_000.0
        self.cfg = QueueConfig(private_memory_admission=False, mem_pending_factor=0.7)
        self.pf = self.cfg.mem_pending_factor
        rows = (
            (0.4, 1.2, 3.0, 0.8, 1.0, 10.0, 40.0, "/trees/a", 1.5, 0.2, []),
            (1.1, 2.0, 4.5, None, 1.0, 20.0, 50.0, "/trees/a", 2.2, 0.0, []),
            (0.2, 0.5, 1.0, 0.4, 0.5, 8.0, 30.0, "/trees/b", 0.7, 0.7, ["out"]),
            (2.0, 3.0, 6.0, 2.5, 2.0, 15.0, 60.0, None, None, 0.0, []),
            (0.0, 0.3, 0.6, 0.3, 1.0, 5.0, 25.0, "/trees/b", 0.4, 0.1, []),
        )
        self.running = [
            RunningShardView(
                job_id=f"j{i % 3}", shard_id=f"s{i}", who="t", team="default", prio="medium",
                writes=list(writes), pools={}, bound_gib=bound, typical_gib=typical, mean_gib=mean,
                mem_gib=mem, counted_cores=cores, started_at=self.now - age, expected_s=expected,
                checkout=checkout, mapped_gib=mapped, mapped_resident_gib=resident,
            )
            for i, (mem, typical, bound, mean, cores, age, expected, checkout, mapped, resident, writes) in enumerate(rows)
        ]
        self.parts = [(r.checkout, r.mapped_gib, r.mapped_resident_gib) for r in self.running]
        self.items = [r.mem_item for r in self.running]
        self.cand = self._candidate("c", 1.0, 2.5, 0.9, 1.0, 1.8, "/trees/a", [])
        self.held = self._candidate("h", 0.4, 1.1, None, 1.0, 0.6, "/trees/c", ["out"])
        self.assertFalse(self.cfg.private_memory_admission)
        self.assertTrue(all(len(item) < 7 for item in self.items))
        self.assertGreater(mapped_tree_charge(self.parts), 0.0)
        self.assertGreater(
            _main_commitment(self.items, self.parts, self.pf),
            committed_mem_gib(self.items, pending_factor=self.pf)[0],
        )

    def _candidate(
        self, sid: str, typical: float, bound: float, mean: float | None, cores: float,
        mapped: float | None, checkout: str | None, writes: list[str],
    ) -> CandidateShard:
        est = PlanEstimate(
            typical, bound, mean, cores, 30.0, mapped_gib=mapped, checkout=checkout,
        )
        self.assertIsNone(est.combined_bound_gib)
        return CandidateShard(
            "job", sid, "t", "default", "medium",
            {"writes": writes, "pools": {}, "cores": cores},
            0.0, bound, cores, 30.0, typical_gib=typical, mean_gib=mean, est=est,
        )

    def _part(self, cand: CandidateShard):
        return candidate_mapped(cand, worker=None, is_local=True, host_trees=False)

    def test_flag_off_commitment_matches_main(self) -> None:
        summary = mem_model_summary(self.running, self.cfg)
        main_running = _main_commitment(self.items, self.parts, self.pf)
        self.assertEqual(summary["committed_gib"], round(main_running, 2))
        self.assertNotEqual(summary["committed_gib"], round(committed_mem_gib(self.items, pending_factor=self.pf)[0], 2))

        cand_part = self._part(self.cand)
        held_part = self._part(self.held)
        with_cand = _main_commitment(
            [*self.items, self.cand.item_on(None)], [*self.parts, cand_part], self.pf,
        )
        saw_mem = saw_fit = False
        for room in (with_cand - 0.05, with_cand + 0.05):
            got = _check_admission(
                self.cand, cpu_avail=100.0, avail_room_gib=room,
                active_mem_items=self.items, active_writes=[r.writes for r in self.running if r.writes],
                running_pools={}, total_running_count=len(self.running), cfg=self.cfg,
                mapped_parts=self.parts, cand_part=cand_part,
            )
            expect = "mem" if with_cand > room else None
            self.assertEqual(got, expect)
            saw_mem = saw_mem or expect == "mem"
            saw_fit = saw_fit or expect is None
        self.assertTrue(saw_mem and saw_fit)

        both = _main_commitment(
            [*self.items, self.cand.item_on(None), self.held.item_on(None)],
            [*self.parts, cand_part, held_part], self.pf,
        )
        for room, fits in ((both - 0.05, False), (both + 0.05, True)):
            self.assertEqual(
                _fits_beside(
                    self.cand, self.held, cpu_avail=100.0, avail_room_gib=room,
                    active_mem_items=self.items, running_pools={},
                    worker_running_count=len(self.running), worker_exclusive=0, cfg=self.cfg,
                    mapped_parts=self.parts, cand_part=cand_part, held_part=held_part,
                ),
                fits,
            )

        for room in (with_cand + 1.0, main_running):
            self.assertAlmostEqual(
                _shadow_time(
                    self.held, self.running, self.now, cpu_avail_raw=100.0,
                    avail_room_gib=room, cfg=self.cfg, held_part=held_part,
                ),
                self._main_shadow(room, held_part),
            )

        timeline = _HostTimeline(
            cpu_avail_raw=100.0 + sum(r.counted_cores for r in self.running),
            room_gib=main_running, pending_factor=self.pf,
        )
        for r in self.running:
            timeline.add(
                r.remaining_s(self.now), r.counted_cores, r.mem_gib, r.mem_item, r.writes,
                (r.checkout, r.mapped_gib, r.mapped_resident_gib),
            )
        self.assertFalse(timeline.has_split)
        held_item = self.held.item_on(None)
        self.assertAlmostEqual(
            timeline.wait_s(self.held.need_cores, held_item, self.held.spec["writes"], held_part),
            self._main_wait(main_running, held_item, held_part),
        )
        tiny = self._candidate("tiny", 0.15, 0.25, None, 1.0, 0.2, "/trees/d", [])
        tiny_item = tiny.item_on(None)
        tiny_part = self._part(tiny)
        bare, _, _ = committed_mem_gib([tiny_item], pending_factor=self.pf)
        full = bare + mapped_tree_charge([tiny_part])
        self.assertLess(bare, full)
        self.assertLess(full, 1.0)
        tight = _HostTimeline(cpu_avail_raw=4.0, room_gib=(bare + full) / 2.0, pending_factor=self.pf)
        wide = _HostTimeline(cpu_avail_raw=4.0, room_gib=full + 0.01, pending_factor=self.pf)
        self.assertFalse(tight.admits_when_empty(tiny_item, tiny_part))
        self.assertTrue(wide.admits_when_empty(tiny_item, tiny_part))

        ws = _WorkerState(
            name=None, accepts=frozenset(), accepts_any=True, allow_exclusive=True, is_local=True,
            cpu_budget=8.0, cpu_avail_raw=6.0, cpu_avail=6.0, avail_room_gib=40.0,
            active_mem_items=list(self.items), running=list(self.running),
            running_count=len(self.running), backpressure=None, max_starts=4,
            mapped_parts=list(self.parts),
        )
        score = _worker_headroom_score(ws, self.cand, self.cfg)
        placed = _main_commitment(
            [*self.items, self.cand.item_on(ws.name)],
            [*self.parts, candidate_mapped(self.cand, worker=ws.name, is_local=True, host_trees=False)],
            self.pf,
        )
        cpu_ratio = max(0.0, ws.cpu_avail - self.cand.need_cores) / ws.cpu_budget
        mem_ratio = max(0.0, ws.avail_room_gib - placed) / ws.avail_room_gib
        self.assertEqual(
            score,
            (round(min(cpu_ratio, mem_ratio), 6), round(cpu_ratio + mem_ratio, 6), 0),
        )

    def _main_shadow(self, room: float, held_part) -> float:
        pending = sorted(self.running, key=lambda r: r.remaining_s(self.now))
        held_writes = self.held.spec["writes"]
        mapped = held_part if held_part is not None else (None, None, 0.0)
        cpu, room_left, t = 100.0, room, 0.0
        for i, r in enumerate(pending):
            rem = [p.mem_item for p in pending[i:]]
            parts = [(p.checkout, p.mapped_gib, p.mapped_resident_gib) for p in pending[i:]]
            need = _main_commitment([*rem, self.held.item_on(None)], [*parts, mapped], self.pf)
            blocked = any(write_sets_overlap(p.writes, held_writes) for p in pending[i:] if p.writes)
            if self.held.need_cores <= cpu and need <= room_left and not blocked:
                break
            t = r.remaining_s(self.now)
            cpu += r.counted_cores
            room_left += r.mem_gib
        return t

    def _main_wait(self, room: float, mem_item: tuple, mapped) -> float:
        pf = self.pf
        order = sorted(self.running, key=lambda r: r.remaining_s(self.now))
        rows = []
        lin = typ = tsq = 0.0
        for r in order:
            terms = _mem_terms(r.mem_item, pf)
            rows.append((r.remaining_s(self.now), r.counted_cores, r.mem_gib, terms, r.writes,
                         (r.checkout, r.mapped_gib, r.mapped_resident_gib)))
            lin += terms[0]
            typ += terms[1]
            tsq += terms[2]
        extra_terms = _mem_terms(mem_item, pf)
        lin += extra_terms[0]
        typ += extra_terms[1]
        tsq += extra_terms[2]
        extra = mapped if mapped is not None else (None, None, 0.0)
        writes = self.held.spec["writes"]
        last_write = -1
        for i, row in enumerate(rows):
            if row[4] and write_sets_overlap(row[4], writes):
                last_write = i
        cpu, room_left, t = 100.0, room, 0.0
        for i, (end_s, cores, mem, terms, _, _) in enumerate(rows):
            charge = mapped_tree_charge([* (row[5] for row in rows[i:]), extra])
            if i > last_write and self.held.need_cores <= cpu and _mem_total(lin, typ, tsq) + charge <= room_left:
                return t
            t = end_s
            cpu += cores
            room_left += mem
            lin -= terms[0]
            typ -= terms[1]
            tsq -= terms[2]
        charge = mapped_tree_charge([extra])
        held = sum(r.mem_gib for r in self.running)
        empty_room = room + held
        admits = empty_room >= 1.0 or _mem_total(*_mem_terms(mem_item, pf)) + charge <= empty_room
        if self.held.need_cores <= cpu and _mem_total(lin, typ, tsq) + charge <= room_left or admits:
            return t
        return math.inf


if __name__ == "__main__":
    unittest.main()
