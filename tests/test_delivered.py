"""Tests for delivered work: History standards, the per-shard credit, windows, and the dispatcher."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from dasteam.config import QueueConfig, load_config
from dasteam.queue.delivered import DeliveredWindows, ShardCredit
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import MEMORY_KILL_EXIT, History
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import _add_delivered
from dasteam.tui.top import _delivered_text

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


def _row(key: str, wall_s: float, cores: float = 1.0, rc: int = 0, family: str = "fam") -> dict:
    return {"key_exact": key, "key_family": family, "anon_gib": 1.0, "mean_cores": cores, "wall_s": wall_s,
            "exit_code": rc}


class TestStandards(unittest.TestCase):
    def test_p25_wall_and_median_cpu_of_successful_runs(self) -> None:
        h = History([_row("k", w, cores=c) for w, c in [(10.0, 2.0), (40.0, 1.0), (20.0, 1.0), (30.0, 2.0)]])
        self.assertEqual(h.standard_s("k", "fam"), 10.0)  # nearest rank: ceil(0.25 * 4) = 1st of 10, 20, 30, 40
        self.assertEqual(h.standard_cpu_s("k", "fam"), 30.0)  # median of 20, 40, 20, 60

    def test_fewer_than_three_runs_have_no_standards(self) -> None:
        h = History([_row("k", 10.0), _row("k", 12.0)])
        self.assertIsNone(h.standard_s("k", "fam"))
        self.assertIsNone(h.standard_cpu_s("k", "fam"))

    def test_failed_runs_are_excluded(self) -> None:
        rows = [_row("k", 10.0), _row("k", 12.0), _row("k", 1.0, rc=1), _row("k", 2.0, rc=MEMORY_KILL_EXIT)]
        self.assertIsNone(History(rows).standard_s("k", "fam"))
        rows.append(_row("k", 14.0))
        self.assertEqual(History(rows).standard_s("k", "fam"), 10.0)

    def test_family_when_the_command_has_no_successful_run(self) -> None:
        h = History([_row("a", 10.0), _row("b", 20.0), _row("c", 30.0), _row("k", 5.0, rc=1)])
        self.assertEqual(h.standard_s("k", "fam"), 10.0)
        self.assertEqual(h.standard_cpu_s("k", "fam"), 20.0)

    def test_no_cpu_standard_without_cpu(self) -> None:
        h = History([_row("k", 10.0, cores=0.0) for _ in range(3)])
        self.assertEqual(h.standard_s("k", "fam"), 10.0)
        self.assertIsNone(h.standard_cpu_s("k", "fam"))


STD = {"standard_s": 100.0, "standard_cpu_s": 50.0}
UNRATED = {"standard_s": None, "standard_cpu_s": None}


class TestShardCredit(unittest.TestCase):
    def test_progress_by_cpu_is_capped_at_one(self) -> None:
        c = ShardCredit()
        c.start("k", 0.0)
        self.assertEqual(c.observe("k", worker="local", now=5.0, cpu_s=10.0, **STD), (20.0, 0.0))
        self.assertEqual(c.observe("k", worker="local", now=10.0, cpu_s=30.0, **STD), (40.0, 0.0))
        self.assertEqual(c.observe("k", worker="local", now=15.0, cpu_s=80.0, **STD), (40.0, 0.0))  # capped
        self.assertEqual(c.observe("k", worker="local", now=20.0, cpu_s=90.0, **STD), (0.0, 0.0))
        self.assertEqual(c.observe("k", worker="local", now=25.0, cpu_s=5.0, **STD), (0.0, 0.0))  # never back

    def test_success_tops_up_to_the_standard(self) -> None:
        c = ShardCredit()
        c.start("k", 0.0)
        got = c.observe("k", worker="local", now=5.0, cpu_s=10.0, **STD)[0]
        got += c.end("k", worker="local", now=8.0, cpu_s=12.0, success=True, **STD)[0]
        self.assertEqual(got, 100.0)
        # a run that ends before it was ever observed is credited its whole standard
        c.start("j", 0.0)
        self.assertEqual(c.end("j", worker="w1", now=1.0, cpu_s=1.0, success=True, **STD), (100.0, 0.0))

    def test_failure_keeps_what_it_earned(self) -> None:
        c = ShardCredit()
        c.start("k", 0.0)
        got = c.observe("k", worker="local", now=5.0, cpu_s=10.0, **STD)[0]
        got += c.end("k", worker="local", now=8.0, cpu_s=15.0, success=False, **STD)[0]
        self.assertEqual(got, 30.0)  # 15 of 50 CPU seconds, no top-up
        # a run that ended without a receipt is dropped and earns nothing more
        c.start("j", 0.0)
        c.observe("j", worker="local", now=5.0, cpu_s=10.0, **STD)
        c.retain(set())
        self.assertEqual(c.end("j", worker="local", now=9.0, cpu_s=50.0, success=True, **STD), (0.0, 0.0))

    def test_unrated_runs_earn_wall_seconds(self) -> None:
        c = ShardCredit()
        c.start("k", 0.0)
        self.assertEqual(c.observe("k", worker="local", now=5.0, cpu_s=10.0, **UNRATED), (0.0, 5.0))
        self.assertEqual(c.observe("k", worker="local", now=7.0, cpu_s=10.0, **UNRATED), (0.0, 2.0))
        self.assertEqual(c.end("k", worker="local", now=8.5, cpu_s=10.0, success=True, **UNRATED), (0.0, 1.5))

    def test_standards_are_fixed_at_the_first_observation(self) -> None:
        c = ShardCredit()
        c.start("k", 0.0)
        c.observe("k", worker="local", now=5.0, cpu_s=10.0, **STD)
        self.assertEqual(c.observe("k", worker="local", now=10.0, cpu_s=20.0, **UNRATED), (20.0, 0.0))

    def test_a_shard_first_seen_running_is_not_credited_its_past(self) -> None:
        c = ShardCredit()  # a restarted dispatcher
        self.assertEqual(c.observe("k", worker="local", now=50.0, cpu_s=25.0, **STD), (0.0, 0.0))
        self.assertEqual(c.observe("k", worker="local", now=55.0, cpu_s=37.5, **STD), (25.0, 0.0))
        self.assertEqual(c.end("k", worker="local", now=60.0, cpu_s=40.0, success=True, **STD), (25.0, 0.0))
        self.assertEqual(c.observe("u", worker="local", now=50.0, cpu_s=0.0, **UNRATED), (0.0, 0.0))
        self.assertEqual(c.observe("u", worker="local", now=53.0, cpu_s=0.0, **UNRATED), (0.0, 3.0))
        # one that ended before this dispatcher saw it running earns nothing here
        self.assertEqual(c.end("x", worker="local", now=60.0, cpu_s=40.0, success=True, **STD), (0.0, 0.0))


class TestDeliveredWindows(unittest.TestCase):
    def test_trailing_sums_and_aligned_windows(self) -> None:
        w = DeliveredWindows(10.0)
        self.assertIsNone(w.add(101.0, {"local": (5.0, 1.0)}, 2))
        self.assertIsNone(w.add(105.0, {"local": (3.0, 0.0), "w1": (4.0, 0.0)}, 4))
        self.assertEqual(w.trailing(105.0), {"window_s": 10.0, "rated_s": 12.0, "unrated_s": 1.0, "by_worker": {
            "local": {"rated_s": 8.0, "unrated_s": 1.0}, "w1": {"rated_s": 4.0, "unrated_s": 0.0}}})
        closed = w.add(112.0, {"local": (1.0, 0.0)}, 1)
        self.assertEqual(closed, {"start": 100.0, "window_s": 10.0, "rated_s": 12.0, "unrated_s": 1.0, "by_worker": {
            "local": {"rated_s": 8.0, "unrated_s": 1.0}, "w1": {"rated_s": 4.0, "unrated_s": 0.0}},
            "running_mean": 3.0})
        # the trailing window drops the tick at 101 (at or before 112 - 10)
        self.assertEqual(w.trailing(112.0)["rated_s"], 8.0)
        self.assertEqual(w.trailing(125.0)["by_worker"], {"local": {"rated_s": 0.0, "unrated_s": 0.0}})
        self.assertEqual(w.add(131.0, {"local": (0.0, 0.0)}, 0)["start"], 110.0)

    def test_window_length_must_be_positive(self) -> None:
        with self.assertRaises(ValueError):
            DeliveredWindows(0.0)


class TestDeliveredDisplay(unittest.TestCase):
    def test_snapshot_sums_queues_and_skips_stale_ticks(self) -> None:
        lt = {"t": 100.0, "delivered": {"window_s": 300.0, "rated_s": 1240.0, "unrated_s": 80.0}}
        d = _add_delivered(None, lt, 150.0)
        self.assertEqual(d, {"window_s": 300.0, "rated_s": 1240.0, "unrated_s": 80.0})
        d = _add_delivered(d, {"t": 100.0, "delivered": {"window_s": 60.0, "rated_s": 10.0, "unrated_s": 0.0}}, 150.0)
        self.assertEqual(d, {"window_s": None, "rated_s": 1250.0, "unrated_s": 80.0})
        self.assertIsNone(_add_delivered(None, lt, 500.0))
        self.assertIsNone(_add_delivered(None, {"t": 100.0}, 150.0))

    def test_top_text(self) -> None:
        self.assertEqual(_delivered_text({"window_s": 300.0, "rated_s": 1240.4, "unrated_s": 80.0}),
                         "delivered 1,240 s / 5 min (+80 s unrated)")
        self.assertEqual(_delivered_text({"window_s": 90.0, "rated_s": 5.0, "unrated_s": 0.0}), "delivered 5 s / 90 s")


class TestDispatcherDelivers(unittest.TestCase):
    def _run(self, td: str, window_s: float, seed_runs: bool) -> tuple[Dispatcher, LocalStore, dict]:
        ws = Path(td) / "ws"
        ws.mkdir()
        cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
        qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0, delivered_window_s=window_s)
        cfg.queues["testq"] = qcfg
        shard = {"id": "s", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(1.3)"],
                 "cores": 1, "expected_s": 2.0, "after": []}
        m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=qcfg)
        spec = m["shards"][0]
        store = LocalStore(cfg)
        if seed_runs:
            for wall in (4.0, 5.0, 6.0):
                store.record_shard_history(queue_name="testq", key_exact=spec["key_exact"],
                                           key_family=spec["key_family"], anon_gib=0.1, mean_cores=0.5,
                                           wall_s=wall, exit_code=0)
        store.submit_job(job_id="job-d", queue_name="testq", who="Alice", team="default", prio="medium",
                         label="deliver", manifest=m)
        disp = Dispatcher(store, cfg, queue_name="testq")
        disp._acquire_lock()
        try:
            for _ in range(60):
                disp.tick()
                if store.get_job("job-d")["state"] == "done":
                    break
                time.sleep(0.2)
            disp.tick()
        finally:
            disp._release_lock()
        return disp, store, spec

    def test_a_rated_run_delivers_its_standard(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            disp, store, _ = self._run(td, 300.0, seed_runs=True)
            ticks = [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"tick"' in ln]
            d = ticks[-1]["delivered"]
            self.assertEqual(d["window_s"], 300.0)
            self.assertEqual(d["rated_s"], 4.0)  # the standard (25th percentile of 4, 5, 6), whole on success
            self.assertEqual(d["unrated_s"], 0.0)
            self.assertEqual(d["by_worker"]["local"]["rated_s"], 4.0)
            self.assertEqual(store.get_queue_meta(queue_name="testq", key="last_tick")["delivered"], d)

    def test_windows_close_with_unrated_work(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            disp, _, _ = self._run(td, 0.5, seed_runs=False)
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            windows = [e for e in events if e["ev"] == "window"]
            self.assertTrue(windows)
            for win in windows:
                self.assertEqual(win["window_s"], 0.5)
                self.assertEqual(win["start"] % 0.5, 0.0)
                self.assertLess(win["start"], win["t"])
                self.assertEqual(win["rated_s"], 0.0)
                self.assertIn("running_mean", win)
            self.assertGreater(sum(w["unrated_s"] for w in windows), 0.5)
            self.assertTrue(all(e["delivered"]["window_s"] == 0.5 for e in events if e["ev"] == "tick"))


if __name__ == "__main__":
    unittest.main()
