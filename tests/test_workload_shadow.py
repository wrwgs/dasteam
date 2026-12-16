"""Workload comparisons, production parity, and bounded shadow history."""

from unittest import TestCase, mock

from dasteam.config import QueueConfig
from dasteam.queue.calibration import Calibrator, calibrated
from dasteam.queue.predictor import DefaultPredictor, ModelPredictor
from dasteam.queue.scheduler import CandidateShard, History, model_plan_estimate
from dasteam.queue import workload_shadow
from dasteam.store.db import SHARD_HISTORY_WINDOW_S


NOW = 1_000_000.0
RAW = (0.5, 1.0, 1.0, 1.5, 12.0, 20.0, 1.0, 1.5)
SPEC = {"key_exact": "legacy", "key_family": "family", "key_workload": "workload:v1:test"}


def result(peak, censored=False):
    return dict(anon_gib=peak, typ_gib=1.0, mean_cores=1.0, wall_s=10.0,
                exit_code=137 if censored else 0, censored=censored)


def history():
    return History([
        dict(result(6.0 if i > 150 else 2.5), key_exact="legacy" if i > 150 else "other",
             key_family="family" if i > 100 else "other", id=i, recorded_at=NOW - 300 + i)
        for i in range(1, 201)
    ])


def candidate(hist, spec=SPEC, *, raw=RAW, margins=None):
    est = model_plan_estimate(calibrated(raw, margins), raw, spec, hist)
    return CandidateShard("job", "shard", "who", "team", "medium", spec, NOW,
                          est.bound_gib, 1.0, 10.0, est=est)


class WorkloadShadowTests(TestCase):
    def setUp(self):
        self.history = history()
        self.predictor = ModelPredictor(None, self.history, Calibrator(), NOW)
        self.shadow = workload_shadow.WorkloadReservationShadow()

    def compare(self, spec=SPEC):
        return self.shadow.tick(self.history, self.predictor, NOW).compare(candidate(self.history, spec))

    def observe(self, count, peak, censored=False):
        for i in range(count):
            self.shadow.observe(SPEC, NOW - 100 + i, result(peak, censored))

    def test_exact_threshold_and_censored_upper_tail(self):
        self.observe(48, 2.0)
        early = self.compare()
        self.assertFalse(early["rank_bound_active"])
        self.assertEqual(early["retained_rows"], 48)
        self.shadow.observe(SPEC, NOW - 2, result(2.0))
        exact = self.compare()
        self.assertTrue(exact["rank_bound_active"])
        self.assertEqual(exact["workload_bound_gib"], 2)
        self.assertEqual(exact["legacy_bound_gib"], exact["actual_bound_gib"])
        self.assertEqual(exact["actual_bound_gib"], 6)
        self.shadow.observe(SPEC, NOW - 1, result(5.0, censored=True))
        with_censor = self.compare()
        self.assertFalse(with_censor["rank_bound_active"])
        self.assertEqual(with_censor["retained_censored"], 1)
        self.assertGreater(with_censor["workload_bound_gib"], exact["workload_bound_gib"])
        self.assertEqual(self.history.exact_runs(SPEC["key_exact"]), 50)

    def test_family_and_global_fallback_keep_production_inputs(self):
        for family in ("family", "unseen"):
            spec = dict(SPEC, key_family=family, key_exact="new")
            with self.subTest(family=family):
                measured = self.compare(spec)
                self.assertEqual(measured["retained_rows"], 0)
                self.assertEqual(measured["workload_bound_gib"], measured["actual_bound_gib"])

    def test_fixed_model_prediction_and_legacy_parity_gate(self):
        margins = (0.3, 0.2, 0.1)
        self.history = History([])
        self.predictor = ModelPredictor(None, self.history, Calibrator(), NOW)
        cand = candidate(self.history, margins=margins)
        with mock.patch.object(self.predictor.calibrator, "margins", return_value=margins), \
                mock.patch.object(self.predictor, "roll", side_effect=AssertionError("an unexpected model roll")):
            measured = self.shadow.tick(self.history, self.predictor, NOW).compare(cand)
            self.assertEqual(measured["workload_bound_gib"], cand.bound_gib)
            cand.bound_gib += 1
            mismatch = self.shadow.tick(self.history, self.predictor, NOW).compare(cand)
        self.assertEqual(mismatch["status"], "legacy_mismatch")
        self.assertNotIn("workload_bound_gib", mismatch)

    def test_cap_and_declaration_remain_fixed_when_exact_peak_changes(self):
        self.history.cfg.max_shard_mem_cap_gib = 8
        self.observe(49, 38.0)
        measured = self.compare()
        self.assertEqual(measured["fixed_cap_gib"], 8)
        self.assertEqual(measured["workload_bound_gib"], 8)
        self.assertGreater(38.0 * self.history.cfg.shard_cap_margin, measured["fixed_cap_gib"])
        override = self.compare(dict(SPEC, mem_cap_gib=5.0, mem_gib=4.0))
        self.assertEqual(override["fixed_cap_gib"], 5)
        self.assertEqual(override["workload_bound_gib"], 4)
        self.assertEqual(override["actual_bound_gib"], 4)

    def test_expiration_same_tick_exclusion_and_new_view(self):
        self.shadow.observe(SPEC, NOW - SHARD_HISTORY_WINDOW_S, result(2.0))
        self.shadow.observe(SPEC, NOW, result(4.0))
        self.shadow.observe(SPEC, NOW + 100, result(8.0))
        tick = self.shadow.tick(self.history, self.predictor, NOW)
        cand = candidate(self.history)
        self.assertEqual(tick.compare(cand)["retained_rows"], 1)
        self.assertIs(tick.view.rows, self.history.rows)
        self.assertIs(tick.view._by_family, self.history._by_family)
        after = self.shadow.tick(self.history, self.predictor, NOW + 1)
        self.assertEqual(after.compare(cand)["retained_rows"], 1)
        self.assertEqual(after.view._by_exact[SPEC["key_workload"]][0]["anon_gib"], 4)
        self.assertIsNot(tick.view, after.view)

    def test_time_budget_allows_an_inflight_comparison_to_finish(self):
        tick = self.shadow.tick(self.history, self.predictor, NOW)
        cand = candidate(self.history)
        with mock.patch.object(workload_shadow, "perf_counter_ns",
                               side_effect=[0, workload_shadow.TICK_BUDGET_NS + 1]):
            self.assertEqual(tick.compare(cand)["status"], "compared")
            self.assertEqual(tick.compare(cand)["status"], "budget")

    def test_limits_and_default_source(self):
        with mock.patch.object(workload_shadow, "MAX_WORKLOADS", 2), \
                mock.patch.object(workload_shadow, "MAX_ROWS", 2), \
                mock.patch.object(workload_shadow, "MAX_CHECKS_PER_TICK", 1):
            self.observe(4, 2.0)
            self.assertEqual(len(self.shadow.recent[SPEC["key_workload"]]), 2)
            for key in ("other", "third"):
                self.shadow.observe(dict(SPEC, key_workload=key), NOW - 1, result(4.0))
            self.assertEqual(list(self.shadow.recent), ["other", "third"])
            cand = candidate(self.history)
            tick = self.shadow.tick(self.history, self.predictor, NOW)
            self.assertEqual(tick.compare(cand)["status"], "compared")
            self.assertEqual(tick.compare(cand)["status"], "budget")
            self.assertEqual(self.shadow.tick(self.history, DefaultPredictor(self.history), NOW).compare(cand),
                             {"status": "model_unavailable"})
