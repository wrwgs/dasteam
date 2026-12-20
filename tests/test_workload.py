"""The optional workload contract preserves the command history keys."""

import hashlib
import random
import string
import tempfile
import unittest
from pathlib import Path

from dasteam.config import QueueConfig
from dasteam.queue.eventlog import QueueEventLog, QueueSeriesLog
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.mem_spread import GLOBAL_EVERY, GLOBAL_MIN
from dasteam.queue.rundata import NEIGHBOURS_MAX, NeighbourTracker, record_from_series, records_from_logs
from dasteam.queue.runrecord import Neighbour, RunRecord
from dasteam.queue.runstore import RunStoreWriter
from dasteam.queue.scheduler import History
from dasteam.queue.workload_model import identity, model_key, model_profile, model_tokens, shard_tokens
from dasteam.util import UsageError


class TestWorkload(unittest.TestCase):
    def setUp(self):
        self.workload = {
            "version": 1,
            "items": ["suite/é", "suite/b"],
            "categories": {"suite": "example"},
            "quantities": {"case_count": 2, "size_bytes": 0},
        }
        self.shard = {"id": "case", "cmd": ["example", "--out", "out"], "profile": "route", "after": []}

    def normalize(self, shard, root="/first"):
        manifest, _ = validate_manifest({"shards": [shard]}, base_dir=Path(root), check_paths=False)
        return manifest["shards"][0]

    def test_key_depends_only_on_profile_and_ordered_items(self):
        original = self.normalize(dict(self.shard, workload=self.workload))
        changed = dict(self.workload, categories={}, quantities={"case_count": 5})
        moved = self.normalize(dict(self.shard, id="moved", cmd=["example", "--out", "new-out"],
                                    workload=changed), root="/second")
        self.assertEqual(original["key_workload"], moved["key_workload"])
        self.assertEqual(original["key_workload"],
                         "workload:v1:" + hashlib.sha256(
                             '["route",["suite/é","suite/b"]]'.encode()).hexdigest())
        for items in (["suite/b", "suite/é"], ["suite/é", "suite/b", "suite/b"], ["suite/é", "suite/c"]):
            with self.subTest(items=items):
                other = self.normalize(dict(self.shard, workload=dict(self.workload, items=items)))
                self.assertNotEqual(original["key_workload"], other["key_workload"])
        other_profile = self.normalize(dict(self.shard, profile="other", workload=self.workload))
        self.assertNotEqual(original["key_workload"], other_profile["key_workload"])

    def test_metadata_is_optional_and_preserves_legacy_keys(self):
        plain = self.normalize(self.shard)
        tagged = self.normalize(dict(self.shard, workload=self.workload))
        for name in ("key_exact", "key_family"):
            self.assertEqual(plain[name], tagged[name])
        for name in ("key_workload", "workload"):
            self.assertNotIn(name, plain)
        self.assertEqual(tagged["workload"], self.workload)
        self.assertEqual(tagged["workload"]["quantities"]["size_bytes"], 0)
        self.assertNotIn("file_count", tagged["workload"]["quantities"])
        minimal = self.normalize(dict(self.shard, workload={"version": 1, "items": ["suite/a"]}))
        self.assertNotIn("quantities", minimal["workload"])
        self.assertNotIn("categories", minimal["workload"])

    def test_build_identity_keeps_preconditions_out_of_the_key(self):
        shard = dict(self.shard, kind="build", outputs=["target"], profile="lake/build")
        workload = {"version": 1, "items": ["lake", "VerexIR"]}
        fresh = self.normalize(dict(shard, workload=dict(
            workload, categories={"build_tree": "fresh", "artifact_cache": "disabled"})))
        reused = self.normalize(dict(shard, workload=dict(
            workload, categories={"build_tree": "reused", "artifact_cache": "enabled"})))
        self.assertEqual(fresh["key_workload"], reused["key_workload"])
        self.assertNotEqual(identity(fresh)["tokens"], identity(reused)["tokens"])
        for name, value in (("build_tree", "full"), ("artifact_cache", "/tmp/cache")):
            with self.subTest(name=name), self.assertRaisesRegex(UsageError, name):
                self.normalize(dict(shard, workload=dict(workload, categories={name: value})))

    def test_rejects_invalid_metadata(self):
        malformed = [
            None, [], {}, {"version": 1}, dict(self.workload, extra=True),
            *(dict(self.workload, version=v) for v in (True, 1.0, "1", 2)),
            *(dict(self.workload, items=v) for v in (
                [], "a", [False], [" "], ["a\n"], ["\ud800"], ["x" * 257], ["é" * 129], ["a"] * 129,
            )),
            *(dict(self.workload, categories=v) for v in (None, [], {"suite": False}, {"": "example"},
                                                          {str(i): "v" for i in range(33)})),
            *(dict(self.workload, quantities={"count": v}) for v in (
                -1, True, "2", float("inf"), float("nan"), 10 ** 400,
            )),
        ]
        for value in malformed:
            with self.subTest(value=value), self.assertRaisesRegex(UsageError, "shard case: 'workload'"):
                self.normalize(dict(self.shard, workload=value))
        with self.assertRaisesRegex(UsageError, "requires a printable profile"):
            self.normalize(dict(self.shard, profile=None, workload=self.workload))


    def test_model_features_ignore_paths_and_distinguish_workload(self):
        spec = self.normalize(dict(self.shard, workload=self.workload))
        moved = self.normalize(dict(self.shard, cmd=["example", "--out", "new-destination"],
                                    workload=self.workload), root="/second")
        self.assertNotEqual(spec["cmd"], moved["cmd"])
        self.assertEqual(identity(spec), identity(moved))
        for change in ({"profile": "other"}, {"workload": dict(self.workload, items=["new"])}):
            other = self.normalize({**self.shard, "workload": self.workload, **change})
            self.assertNotEqual(identity(spec), identity(other))

    def test_logical_dependency_relocation_and_same_basename(self):
        framework = dict(self.workload, items=["fixture", "dep:framework/modules/map"])
        initial = self.normalize(dict(self.shard, cmd=["example", "/one/modules/map"], workload=framework))
        moved = self.normalize(dict(self.shard, cmd=["example", "/two/modules/map"], workload=framework),
                               root="/relocated")
        changed = self.normalize(dict(self.shard, cmd=["example", "/other/modules/map"],
                                      workload=dict(framework, items=["fixture", "dep:stdlib/modules/map"])))
        self.assertEqual(identity(initial), identity(moved))
        self.assertNotEqual(initial["key_workload"], changed["key_workload"])
        self.assertNotEqual(identity(initial), identity(changed))

    def test_one_vocabulary_for_every_shard(self):
        # a tagged shard is known by its workload tokens and key, any other by `legacy:` and its
        # command tokens and its command key; the profile comes from that key by one rule
        tagged = self.normalize(dict(self.shard, profile="a|b", workload=self.workload))
        plain = self.normalize(dict(self.shard, cmd=["example", "|", "x"]))
        command = ["example", "--out", "out"]
        self.assertEqual(shard_tokens(tagged, command), model_tokens(tagged))
        self.assertEqual(shard_tokens(tagged, command)[0], tagged["key_workload"])
        self.assertEqual(shard_tokens(plain, command), ["legacy:example", "legacy:--out", "legacy:out"])
        self.assertEqual(model_key(tagged), f"profile:a|b|{tagged['key_workload']}")
        self.assertEqual(model_key(plain), plain["key_exact"])
        self.assertEqual(model_profile(tagged), "a|b")
        # a start event or series line carries the same fields as the spec, and gives the same
        start = {"ev": "start", "tokens": command,
                 **{k: tagged[k] for k in ("key_workload", "workload", "key_exact", "key_family")}}
        self.assertEqual((shard_tokens(start, start["tokens"]), model_key(start)),
                         (shard_tokens(tagged, command), model_key(tagged)))
        # a tag without its features is no tag
        self.assertEqual(shard_tokens({"key_workload": "workload:v1:x"}, ["a"]), ["legacy:a"])

    def test_versioned_training_uses_start_features_and_matching_attempt(self):
        spec = self.normalize(dict(self.shard, workload=self.workload))
        features = identity(spec)
        tracker = NeighbourTracker("local", workload=True)
        start = dict(ev="start", t=10, job="job", shard="case", worker="worker", attempt=2,
                     key_workload=spec["key_workload"], tokens=["legacy", "out"])
        line = dict(start, t=14, series={"mem_gib": [2], "cpu_cores": [1], "interval_s": 1},
                    key_exact=spec["key_exact"], wall_s=4, exit=0)
        tracker.observe(start)
        self.assertIsNone(record_from_series(line, tracker))
        tracker.observe(dict(start, workload_model={**features, "machine": "worker", "typical_gib": 2,
                                                   "bound_gib": 3, "need_cores": 1, "expected_s": 4}))
        self.assertIsNone(record_from_series(line, tracker))
        tracker.observe(dict(start, workload_model={**features, "neighbours": [], "machine": "worker", "typical_gib": 2, "bound_gib": 3,
                                                   "need_cores": 1, "expected_s": 4}))
        self.assertEqual(tracker.running("worker", ("", "")), [tuple(features["tokens"])])
        self.assertIsNone(record_from_series(dict(line, attempt=1), tracker))
        record = record_from_series(line, tracker)
        self.assertIsNotNone(record)
        self.assertEqual(record.tokens, tuple(features["tokens"]))
        self.assertEqual(record.key_exact, features["key_exact"])
        self.assertEqual(record.default, (2, 3, 1, 4))

    def test_training_neighbours_freeze_memoized_roll_across_event_boundaries(self):
        spec = self.normalize(dict(self.shard, workload=self.workload))
        features = {**identity(spec), "machine": "mac2", "neighbours": [["memoized"], ["second"]],
                    "typical_gib": 2, "bound_gib": 3, "need_cores": 1, "expected_s": 4}
        target = dict(job="job", shard="target", worker="mac2", attempt=1, key_workload=spec["key_workload"])
        events = [
            dict(ev="start", t=9, job="job", shard="build", worker="mac2", attempt=1, tokens=["built"]),
            dict(ev="end", t=10.001, job="job", shard="build", worker="mac2", attempt=1),
            dict(ev="start", t=10.001, **target, tokens=["command"], workload_model=features,
                 typical_gib=7, bound_gib=9, need_cores=3, expected_s=9),
            dict(ev="start", t=10.001, job="job", shard="tied", worker="mac2", attempt=1, tokens=["tied"]),
            dict(ev="start", t=11.25, job="job", shard="later", worker="mac2", attempt=1, tokens=["later"]),
            dict(ev="end", t=14, **target),
            dict(ev="start", t=14, job="job", shard="after", worker="mac2", attempt=1, tokens=["after"]),
        ]
        line = dict(t=14, **target, started_at=10.0006, wall_s=4, exit=0, tokens=["command"],
                    key_exact=spec["key_exact"], series={"mem_gib": [2], "cpu_cores": [1], "interval_s": 1})
        # The original legacy reconstruction sees both the rounded build end and the tied start.
        legacy = NeighbourTracker("local")
        online = NeighbourTracker("local", workload=True)
        for event in events[:-1]:
            online.observe(event)
            legacy.observe(event)
        base = record_from_series(line, legacy)
        self.assertIn(Neighbour(("legacy:built",), -1.001), base.neighbours)
        self.assertIn(Neighbour(("legacy:tied",), 0), base.neighbours)
        expected = (Neighbour(("memoized",), 0), Neighbour(("second",), 0))
        run = record_from_series(line, online)
        self.assertEqual(run.neighbours, expected)
        with tempfile.TemporaryDirectory() as td:
            event_log = QueueEventLog(Path(td), "default")
            series_log = QueueSeriesLog(Path(td), "default")
            for event in events:
                fields = {k: v for k, v in event.items() if k not in ("ev", "t")}
                event_log.event(event["ev"], event["t"], **fields)
            series_log.run(line["t"], **{k: v for k, v in line.items() if k != "t"})

            stats = {}
            [rebuilt] = records_from_logs([event_log.path], [series_log.path], "local", stats, workload=True)
            self.assertEqual(stats["workload_incompatible"], 0)
            self.assertEqual(rebuilt, run)
            [legacy_rebuilt] = records_from_logs([event_log.path], [series_log.path], "local")
            self.assertEqual(legacy_rebuilt, base)
            incompatible = {**line, "attempt": 2}
            series_log.run(line["t"] + 1, **{k: v for k, v in incompatible.items() if k != "t"})
            [rebuilt] = records_from_logs([event_log.path], [series_log.path], "local", stats, workload=True)
            self.assertEqual(stats["workload_incompatible"], 1)

    def test_workload_offline_terminal_ties_keep_retried_attempts_separate(self):
        spec = self.normalize(dict(self.shard, workload=self.workload))
        base = {**identity(spec), "machine": "mac2", "typical_gib": 2, "bound_gib": 3, "need_cores": 1, "expected_s": 4}
        fields = dict(job="job", shard="retry", worker="mac2", key_workload=spec["key_workload"])
        with tempfile.TemporaryDirectory() as td:
            event_log = QueueEventLog(Path(td), "default")
            series_log = QueueSeriesLog(Path(td), "default")
            for attempt in (1, 2):
                event_log.event("start", 10, **fields, attempt=attempt,
                                workload_model={**base, "neighbours": [[str(attempt)]]})
                event_log.event("end", 10, **fields, attempt=attempt)
                series_log.run(10, **fields, attempt=attempt, started_at=9.9998, wall_s=1, exit=0,
                               key_exact=spec["key_exact"],
                               series={"mem_gib": [2], "cpu_cores": [1], "interval_s": 1})
            rebuilt = list(records_from_logs([event_log.path], [series_log.path], "local", workload=True))
        self.assertEqual([run.neighbours for run in rebuilt],
                         [(Neighbour(("1",), 0),), (Neighbour(("2",), 0),)])

    def test_memory_history_fallback_expiration_and_rollback(self):
        spec = self.normalize(dict(self.shard, workload=self.workload))
        other = self.normalize(dict(self.shard, cmd=["example", "--out", "another-output"],
                                     workload=self.workload))
        self.assertNotEqual(spec["key_exact"], other["key_exact"])
        legacy = dict(spec, key_workload=None, anon_gib=6, mean_cores=3, wall_s=15, exit_code=0,
                      recorded_at=100)
        tagged = dict(other, anon_gib=2, mean_cores=1, wall_s=5, exit_code=0, recorded_at=101)
        hist = History([legacy], QueueConfig(workload_identity=True))
        self.assertEqual(hist.shard_mem_profile_gib(spec)[0], 2)
        self.assertEqual(hist.mem_peak_gib(spec["key_exact"], spec["key_family"])[0], 7.5)
        historical_version = hist.shard_inputs_version(spec)
        self.assertTrue(hist.advance([tagged], 99))
        self.assertNotEqual(hist.shard_inputs_version(spec), historical_version)
        self.assertEqual(hist.shard_mem_profile_gib(spec)[2], "exact(1)")
        self.assertEqual(hist.shard_estimate(spec), (15, 3))
        self.assertEqual(hist.mem_peak_gib(spec["key_exact"], spec["key_family"])[0], 7.5)
        disabled = History([legacy, tagged])
        self.assertEqual(disabled.shard_mem_profile_gib(spec)[0], 6)
        self.assertEqual(disabled.shard_estimate(spec), hist.shard_estimate(spec))
        other_profile = History([legacy, tagged], QueueConfig(workload_identity=True,
                                                               workload_identity_profiles=["another"]))
        self.assertEqual(other_profile.shard_mem_profile_gib(spec), disabled.shard_mem_profile_gib(spec))
        self.assertTrue(hist.advance([], 102))
        self.assertEqual(hist.shard_mem_profile_gib(spec)[2], "cold-default")


    def test_production_workload_rank_threshold_and_censored_peak(self):
        spec = self.normalize(dict(self.shard, workload=self.workload))
        def row(i, *, peak=2, censored=False, workload=None):
            return {"id": i + GLOBAL_EVERY - GLOBAL_MIN, "recorded_at": i, "key_exact": f"legacy:{i}",
                    "key_workload": workload, "key_family": spec["key_family"],
                    "anon_gib": peak, "typ_gib": 1, "wall_s": 10, "mean_cores": 1,
                    "censored": censored, "exit_code": 137 if censored else 0}

        key = spec["key_workload"]
        family = spec["key_family"]
        hist = History([row(i) for i in range(100)] + [row(i, workload=key) for i in range(100, 148)],
                       QueueConfig(workload_identity=True))
        self.assertIsNone(hist.mem_spread(key, family).rank_size_gib)
        self.assertTrue(hist.advance([row(148, workload=key)], 0))
        self.assertEqual(hist.mem_spread(key, family).rank_size_gib, 2)
        self.assertEqual(hist.shard_reservation_gib({**spec, "mem_cap_gib": 1.5}, 1), 1.5)
        self.assertTrue(hist.advance([row(149, peak=5, censored=True, workload=key)], 0))
        self.assertIsNone(hist.mem_spread(key, family).rank_size_gib)
        self.assertEqual(hist.shard_mem_profile_gib(spec)[0], 2)
        self.assertEqual(len(hist.rows), 150)
        self.assertEqual(hist.family_spread(family)[0], 150)

    def test_maximum_legal_input_and_neighbour_count_respect_ring_limit(self):
        rng = random.Random(7)
        names = ["".join(rng.choices(string.ascii_letters, k=256)) for _ in range(128)]
        workload = dict(self.workload, items=names)
        spec = self.normalize(dict(self.shard, workload=workload))
        tokens = tuple(identity(spec)["tokens"])
        neighbour = Neighbour(tokens=tokens, offset_s=0)
        record = RunRecord(tokens=tokens, key_exact=spec["key_workload"], machine="worker",
                           start=1, wall_s=2, status="done", exit_code=0, interval_s=1,
                           mem_gib=(1, 1), cpu_cores=(1, 1), neighbours=(neighbour,) * NEIGHBOURS_MAX)
        with tempfile.TemporaryDirectory() as directory:
            with RunStoreWriter(Path(directory) / "runs", sets=1, ways=1, ring=1) as writer:
                self.assertFalse(writer.append(record))
