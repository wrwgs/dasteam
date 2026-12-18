"""The spread rule: each clause, its settings, the static eligibility and the replay's join."""
import gzip
import json
import tempfile
import unittest
from pathlib import Path

from dasteam.config import QueueConfig, _merge_queue_cfg
from dasteam.queue.spread import (ClosureSample, SpreadSettings, closure_key, decide, rebuild_p90,
                                  static_reason)
from dasteam.queue.spread_replay import estimated_saving, read_events, replay

ON = SpreadSettings(enabled=True)


def samples(host, closure, values):
    return [ClosureSample(f"j{i}", host, closure, v) for i, v in enumerate(values)]


def job(shards, workspace="/ws"):
    return {"id": "j", "state": "done", "manifest": {"workspace": workspace, "shards": shards}}


BUILD = {"id": "b", "kind": "build", "key_exact": "profile:build/b|lake build", "cwd": "/ws", "writes": ["/ws/.lake"]}
TASK = {"id": "t1", "kind": "task", "after": ["b"]}
TASK2 = {"id": "t2", "kind": "task", "after": ["b"]}


class TestRule(unittest.TestCase):
    def test_saving_above_twice_p90_plus_margin_spreads(self):
        d = decide(260.1, 100.0, ON)
        self.assertEqual((d.spread, d.reason, d.threshold_s), (True, "spread", 260.0))

    def test_saving_at_or_below_threshold_does_not_spread(self):
        for saving in (260.0, 100.0, -5.0):
            d = decide(saving, 100.0, ON)
            self.assertEqual((d.spread, d.reason), (False, "below-threshold"))

    def test_unknown_p90_is_not_eligible_whatever_the_saving(self):
        d = decide(1e9, None, ON)
        self.assertEqual((d.spread, d.reason, d.threshold_s), (False, "unknown-rebuild", None))

    def test_switch_off_never_spreads(self):
        self.assertEqual(decide(1e9, 1.0, SpreadSettings()), decide(1e9, 1.0, SpreadSettings(enabled=False)))
        self.assertEqual(decide(1e9, 1.0, SpreadSettings()).reason, "off")

    def test_no_saving_estimate_does_not_spread(self):
        self.assertEqual(decide(None, 10.0, ON).reason, "no-saving-estimate")
        self.assertEqual(decide(float("nan"), 10.0, ON).reason, "no-saving-estimate")

    def test_thresholds_are_the_settings(self):
        s = SpreadSettings(enabled=True, rebuild_factor=3.0, margin_s=0.0)
        self.assertFalse(decide(300.0, 100.0, s).spread)
        self.assertTrue(decide(300.5, 100.0, s).spread)


class TestRebuildP90(unittest.TestCase):
    def test_nearest_rank_p90_per_host_and_closure(self):
        rows = samples("m", "c", [10, 20, 30, 40, 50, 60, 70, 80, 90, 100]) + samples("a", "c", [1000] * 10) \
            + [ClosureSample("x", "m", "other", 5000.0)]
        self.assertEqual(rebuild_p90(rows, host="m", closure="c", min_samples=5), (90.0, 10))

    def test_too_few_samples_is_unknown(self):
        self.assertEqual(rebuild_p90(samples("m", "c", [1, 2, 3, 4]), host="m", closure="c", min_samples=5),
                         (None, 4))

    def test_one_job_is_one_sample_and_conflicts_drop(self):
        rows = samples("m", "c", [1, 2, 3, 4]) + [ClosureSample("j0", "m", "c", 1.0),
                                                   ClosureSample("j1", "m", "c", 99.0)]
        self.assertEqual(rebuild_p90(rows, host="m", closure="c", min_samples=1), (4.0, 3))


class TestSettings(unittest.TestCase):
    def test_defaults_off_with_ruled_thresholds(self):
        s = SpreadSettings.from_queue(QueueConfig())
        self.assertEqual(s, SpreadSettings(enabled=False, rebuild_factor=2.0, margin_s=60.0, min_samples=5))

    def test_config_keys_and_validation(self):
        qc = _merge_queue_cfg("default", {"spread_jobs": True, "spread_rebuild_factor": 3, "spread_margin_s": 30,
                                          "spread_min_samples": 8})
        self.assertEqual(SpreadSettings.from_queue(qc), SpreadSettings(True, 3.0, 30.0, 8))
        for raw in ({"spread_jobs": "yes"}, {"spread_rebuild_factor": -1}, {"spread_margin_s": float("inf")},
                    {"spread_min_samples": 0}):
            with self.assertRaises(ValueError):
                _merge_queue_cfg("default", raw)


class TestEligibility(unittest.TestCase):
    def test_reasons(self):
        self.assertIsNone(static_reason(job([BUILD, TASK])))
        self.assertEqual(static_reason(job([TASK])), "no-build")
        self.assertEqual(static_reason(job([BUILD])), "no-task")
        self.assertEqual(static_reason(job([BUILD, {**TASK, "writes": ["/ws/out"]}])), "task-writes")
        self.assertIsNone(static_reason(job([BUILD, {**TASK, "writes": ["/results/out"]}])))
        self.assertEqual(static_reason(job([{**BUILD, "after": ["t0"]}, {"id": "t0", "kind": "task"}])),
                         "build-after-task")
        self.assertEqual(static_reason(job([{**BUILD, "writes": ["/elsewhere"]}, TASK])), "build-outside")
        self.assertEqual(static_reason(job([BUILD, {**TASK, "pools": {"exclusive": 1}}])), "exclusive")

    def test_task_chain_behind_outside_writer(self):
        writer = {**TASK, "writes": ["/results/out"]}
        dependent = {**TASK2, "after": ["t1"]}
        self.assertEqual(static_reason(job([BUILD, writer, dependent])), "task-chain")

    def test_outside_writer_without_dependent_shard_is_eligible(self):
        writer = {**TASK, "writes": ["/results/out"]}
        self.assertIsNone(static_reason(job([BUILD, writer, TASK2])))

    def test_inside_writer_keeps_task_writes_reason(self):
        writer = {**TASK, "writes": ["/ws/out"]}
        dependent = {**TASK2, "after": ["t1"]}
        self.assertEqual(static_reason(job([BUILD, writer, dependent])), "task-writes")

    def test_closure_key_is_the_build_keys(self):
        other = {**BUILD, "id": "b2", "key_exact": "a|b"}
        self.assertEqual(closure_key(job([BUILD, other, TASK])["manifest"]),
                         closure_key(job([other, BUILD], workspace="/other")["manifest"]))
        self.assertIsNone(closure_key(job([TASK])["manifest"]))
        self.assertIsNone(closure_key(job([{**BUILD, "key_exact": None}])["manifest"]))


class TestReplay(unittest.TestCase):
    def test_estimate(self):
        self.assertEqual(estimated_saving(100.0, 10.0, 100.0), 0.0)
        self.assertEqual(estimated_saving(1000.0, 10.0, 100.0), 450.0)
        self.assertEqual(estimated_saving(1000.0, 800.0, 100.0), 200.0)

    def test_replay_uses_only_earlier_closures_of_other_hosts(self):
        jobs, events = {}, []
        for i in range(5):  # earlier closures on moderato
            jid = f"m{i}"
            jobs[jid] = {**job([BUILD, TASK]), "id": jid}
            events.append({"t": float(i), "ev": "build_closure", "job": jid, "host": "moderato",
                           "single_host": True, "elapsed_s": 10.0 * (i + 1)})
        jobs["late"] = {**job([BUILD, TASK]), "id": "late", "state": "cancelled"}
        jobs["x"] = {**job([BUILD, TASK, TASK2]), "id": "x"}
        events += [{"t": 100.0, "ev": "build_closure", "job": "x", "host": "allegro", "single_host": True,
                    "elapsed_s": 5.0},
                   {"t": 101.0, "ev": "build_closure", "job": "late", "host": "moderato", "single_host": True,
                    "elapsed_s": 1e6},
                   {"t": 600.0, "ev": "end", "job": "x", "shard": "t1", "state": "done", "wall_s": 500.0},
                   {"t": 1100.0, "ev": "end", "job": "x", "shard": "t2", "state": "done", "wall_s": 500.0}]
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "a.jsonl.gz"
            with gzip.open(log, "wt") as f:
                f.writelines(json.dumps(e, separators=(",", ":")) + "\n" for e in events)
            plain = Path(tmp) / "b.jsonl"
            plain.write_text(json.dumps(events[-1], separators=(",", ":")) + "\n")  # a rotated copy
            read = read_events([log, plain])
        self.assertEqual(len(read), len(events))
        r = replay(read, jobs, begin=50.0, end=2000.0, settings=ON)
        self.assertEqual((r.closures, r.eligible, r.spread), (2, 2, 1))
        row = next(row for row in r.rows if row["job"] == "x")
        # T = 1000, p90 of moderato's five earlier closures = 50, L = 500: saving 1000 - 525 = 475.
        self.assertEqual((row["p90_s"], row["saving_s"], row["threshold_s"], row["decision"]),
                         (50.0, 475.0, 160.0, "spread"))
        self.assertEqual(r.not_scorable, {"rebuild p90 unknown (fewer than 5 closures)": 1})


if __name__ == "__main__":
    unittest.main()
