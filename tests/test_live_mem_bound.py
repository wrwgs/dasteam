# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tests for `live_mem_bound` (Venus ruling #172222)."""

from __future__ import annotations

import unittest

from dasteam.config import QueueConfig, _merge_queue_cfg
from dasteam.queue.scheduler import (
    Accounts,
    History,
    PlanEstimate,
    RunningShardView,
    committed_mem_gib,
    live_bound_gib,
    mem_model_summary,
    plan,
    running_mem_item,
)
from cluster import COMMIT, COORDINATOR, worker_view


def _running(
    *,
    mem_gib: float = 0.3,
    typical_gib: float | None = 0.25,
    bound_gib: float = 6.0,
    started_at: float = 0.0,
    expected_s: float = 200.0,
    mean_gib: float | None = None,
    combined_typical_gib: float | None = None,
    combined_bound_gib: float | None = None,
    combined_mean_gib: float | None = None,
    worker: str = "w1",
    job_id: str = "j1",
    shard_id: str = "s1",
) -> RunningShardView:
    return RunningShardView(
        job_id=job_id,
        shard_id=shard_id,
        who="alice",
        team="default",
        prio="medium",
        writes=[],
        pools={},
        bound_gib=bound_gib,
        typical_gib=typical_gib,
        mean_gib=mean_gib,
        combined_typical_gib=combined_typical_gib,
        combined_bound_gib=combined_bound_gib,
        combined_mean_gib=combined_mean_gib,
        mem_gib=mem_gib,
        counted_cores=1.0,
        started_at=started_at,
        expected_s=expected_s,
        worker=worker,
    )


class LiveMemBoundTest(unittest.TestCase):
    def test_config_default_and_parse(self) -> None:
        self.assertFalse(QueueConfig().live_mem_bound)
        self.assertFalse(_merge_queue_cfg("default", {}).live_mem_bound)
        self.assertTrue(_merge_queue_cfg("default", {"live_mem_bound": True}).live_mem_bound)
        self.assertFalse(_merge_queue_cfg("default", {"live_mem_bound": False}).live_mem_bound)
        with self.assertRaises(ValueError):
            _merge_queue_cfg("default", {"live_mem_bound": "yes"})

    def test_past_half_time_commits_1_5x_live_use(self) -> None:
        cfg = QueueConfig(live_mem_bound=True, mem_pending_factor=1.0)
        r = _running(mem_gib=0.3, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        now = 100.0  # exactly 0.5 * 200s (>= 60s)
        self.assertAlmostEqual(live_bound_gib(r, now), 0.45)
        item = running_mem_item(r, now, cfg)
        pending, _, _ = committed_mem_gib([item], pending_factor=cfg.mem_pending_factor)
        self.assertAlmostEqual(r.mem_gib + pending, 0.45)

    def test_before_threshold_keeps_start_bound(self) -> None:
        cfg = QueueConfig(live_mem_bound=True, mem_pending_factor=1.0)
        # Long shard: 59s < 100s (0.5 * 200s) and 99s < 100s
        r_long = _running(mem_gib=0.3, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        for now in (59.0, 99.9):
            self.assertEqual(live_bound_gib(r_long, now), 6.0)
            item = running_mem_item(r_long, now, cfg)
            pending, _, _ = committed_mem_gib([item], pending_factor=cfg.mem_pending_factor)
            self.assertAlmostEqual(r_long.mem_gib + pending, 6.0)

        # Short shard: expected_s=40s -> 0.5*40=20s, threshold is max(60s, 20s) = 60s
        r_short = _running(mem_gib=0.3, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=40.0)
        self.assertEqual(live_bound_gib(r_short, 30.0), 6.0)
        self.assertEqual(live_bound_gib(r_short, 59.9), 6.0)
        self.assertAlmostEqual(live_bound_gib(r_short, 60.0), 0.45)

    def test_rise_to_5_lifts_and_caps_at_start_bound(self) -> None:
        cfg = QueueConfig(live_mem_bound=True, mem_pending_factor=1.0)
        r_low = _running(mem_gib=0.3, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        self.assertAlmostEqual(live_bound_gib(r_low, 120.0), 0.45)

        r_high = _running(mem_gib=5.0, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        self.assertAlmostEqual(live_bound_gib(r_high, 120.0), 6.0)
        item = running_mem_item(r_high, 120.0, cfg)
        pending, _, _ = committed_mem_gib([item], pending_factor=cfg.mem_pending_factor)
        self.assertAlmostEqual(r_high.mem_gib + pending, 6.0)

        # Mid growth: 2.0 * 1.5 = 3.0
        r_mid = _running(mem_gib=2.0, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        self.assertAlmostEqual(live_bound_gib(r_mid, 120.0), 3.0)
        pending_mid, _, _ = committed_mem_gib([running_mem_item(r_mid, 120.0, cfg)], pending_factor=cfg.mem_pending_factor)
        self.assertAlmostEqual(r_mid.mem_gib + pending_mid, 3.0)

    def test_floored_at_typical_and_none_typical_keeps_bound(self) -> None:
        r_tiny = _running(mem_gib=0.1, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        self.assertAlmostEqual(live_bound_gib(r_tiny, 120.0), 0.25)

        r_no_typ = _running(mem_gib=0.1, typical_gib=None, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        self.assertAlmostEqual(live_bound_gib(r_no_typ, 120.0), 6.0)

    def test_flag_off_unchanged(self) -> None:
        cfg_off = QueueConfig(live_mem_bound=False, mem_pending_factor=1.0)
        r = _running(mem_gib=0.3, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        self.assertEqual(running_mem_item(r, 120.0, cfg_off), r.mem_item)
        summary_no_now = mem_model_summary([r], cfg_off)
        summary_with_now = mem_model_summary([r], cfg_off, now=120.0)
        self.assertEqual(summary_no_now, summary_with_now)
        self.assertNotIn("live_bound_sum_gib", summary_with_now)
        self.assertNotIn("live_bound_active", summary_with_now)
        self.assertAlmostEqual(summary_with_now["committed_gib"], 5.7)

    def test_mem_model_summary_reports_live_bound(self) -> None:
        cfg = QueueConfig(live_mem_bound=True, mem_pending_factor=1.0)
        r1 = _running(shard_id="s1", mem_gib=0.3, typical_gib=0.25, bound_gib=6.0, started_at=0.0, expected_s=200.0)
        r2 = _running(shard_id="s2", mem_gib=0.3, typical_gib=0.25, bound_gib=6.0, started_at=80.0, expected_s=200.0)
        summary = mem_model_summary([r1, r2], cfg, now=100.0)
        self.assertAlmostEqual(summary["live_bound_sum_gib"], 6.45)
        self.assertEqual(summary["live_bound_active"], 1)
        # Tails add in quadrature: sqrt(0.15^2 + 5.7^2) = 5.70197 -> 5.7
        self.assertAlmostEqual(summary["committed_gib"], 5.7)

    def test_split_private_combined_respects_live_bound(self) -> None:
        cfg = QueueConfig(live_mem_bound=True, mem_pending_factor=1.0)
        r = _running(
            mem_gib=0.3,
            typical_gib=0.25,
            bound_gib=6.0,
            combined_typical_gib=0.5,
            combined_bound_gib=7.0,
            started_at=0.0,
            expected_s=200.0,
        )
        item = running_mem_item(r, 120.0, cfg)
        self.assertEqual(len(item), 7)
        self.assertAlmostEqual(item[2], 0.45)
        self.assertAlmostEqual(item[5], 7.0)

    def test_plan_admission_uses_live_bound(self) -> None:
        now = 200.0
        r = _running(
            job_id="j_run", shard_id="r1", mem_gib=0.3, typical_gib=0.25, bound_gib=6.0,
            started_at=0.0, expected_s=200.0, worker=COORDINATOR,
        )
        spec = {
            "id": "c1",
            "cmd": ["echo", "hi"],
            "key_exact": "k1",
            "key_family": "kf1",
            "cores": 1,
            "mem_gib": 2.0,
            "expected_s": 30.0,
            "writes": [],
            "pools": {},
        }
        job = {
            "id": "j_wait",
            "state": "queued",
            "who": "bob",
            "team": "default",
            "prio": "medium",
            "manifest": {"source": {"commit": COMMIT}, "shards": [spec]},
            "shards": [{"shard_id": "c1", "state": "ready", "ready_at": 10.0}],
        }
        cfg_off = QueueConfig(live_mem_bound=False, mem_pending_factor=1.0, mem_reserve_gib=0.0)
        cfg_on = QueueConfig(live_mem_bound=True, mem_pending_factor=1.0, mem_reserve_gib=0.0)
        w_off = worker_view(cfg_off, COORDINATOR, cores_effective=4.0, outside_busy_cores=0.0, mem_headroom_gib=3.0, running=[r])
        w_on = worker_view(cfg_on, COORDINATOR, cores_effective=4.0, outside_busy_cores=0.0, mem_headroom_gib=3.0, running=[r])

        est = lambda _c, _w: PlanEstimate(typical_gib=2.0, bound_gib=2.0, mean_gib=None, cores=1.0, expected_s=30.0)

        # Flag off: r commits 5.7 pending -> 5.7 + 2.0 = 7.7 > 3.0 -> blocked on mem
        res_off = plan(
            jobs=[job], running=[r], accounts=Accounts(), history=History([], cfg=cfg_off),
            cfg=cfg_off, now=now, workers=[w_off], estimate=est,
        )
        self.assertEqual(res_off.starts, [])
        self.assertEqual(res_off.blocked_reasons.get(("j_wait", "c1")), "mem")

        # Flag on: r commits 0.15 pending -> 0.15 + 2.0 = 2.15 <= 3.0 -> starts!
        res_on = plan(
            jobs=[job], running=[r], accounts=Accounts(), history=History([], cfg=cfg_on),
            cfg=cfg_on, now=now, workers=[w_on], estimate=est,
        )
        self.assertEqual([(c.job_id, c.shard_id) for c in res_on.starts], [("j_wait", "c1")])


if __name__ == "__main__":
    unittest.main()
