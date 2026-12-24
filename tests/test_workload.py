# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The optional workload contract preserves the command history keys."""

import hashlib
import random
import string
import tempfile
import unittest
from pathlib import Path

from dasteam.machine_names import MachineNames
from dasteam.config import QueueConfig
from dasteam.queue.eventlog import QueueEventLog, QueueSeriesLog
from dasteam.queue.manifest import normalize_cmd_tokens, validate_manifest
from dasteam.queue.mem_spread import GLOBAL_EVERY, GLOBAL_MIN
from dasteam.queue.rundata import NEIGHBOURS_MAX, NeighbourTracker, record_from_series, records_from_logs
from dasteam.queue.runrecord import Neighbour, RunRecord
from dasteam.queue.runstore import RunStoreWriter, decode, encode
from dasteam.queue.predictor import ModelPredictor
from dasteam.queue.scheduler import History
from dasteam.queue.workload_model import VOCABULARY, model_key, model_profile, model_tokens, shard_tokens
from dasteam.util import UsageError


def identity(spec):
    """What the model knows a tagged shard by: its model tokens and key."""
    return model_tokens(spec), model_key(spec)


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
        self.assertNotEqual(model_tokens(fresh), model_tokens(reused))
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
        self.assertEqual(model_key(spec), model_key(moved))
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
        # command tokens and its command key; the profile is the declared one, from its family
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

    def test_a_tagged_runs_record_comes_from_the_logs_alone(self):
        # no payload in the start event: the run's tokens and key, and its neighbours', are derived
        # from the manifest fields its start event and series line carry, as the dispatcher rolls
        tagged = self.normalize(dict(self.shard, workload=self.workload))
        plain = self.normalize(dict(self.shard, id="plain", cmd=["other", "run"]))
        fields = {k: tagged[k] for k in ("key_workload", "workload", "key_exact", "key_family")}
        rolled = shard_tokens(tagged, normalize_cmd_tokens(tagged["cmd"]))
        events = [
            dict(ev="start", t=9, job="job", shard="plain", worker="w", attempt=1,
                 tokens=normalize_cmd_tokens(plain["cmd"]), typical_gib=1, bound_gib=1, need_cores=1, expected_s=9),
            dict(ev="start", t=10, job="job", shard="case", worker="w", attempt=1,
                 tokens=normalize_cmd_tokens(tagged["cmd"]), typical_gib=2, bound_gib=3, need_cores=1, expected_s=4,
                 **fields),
            dict(ev="end", t=14, job="job", shard="case", worker="w", attempt=1),
        ]
        line = dict(t=14, job="job", shard="case", worker="w", attempt=1, started_at=10, wall_s=4, exit=0,
                    tokens=normalize_cmd_tokens(tagged["cmd"]), series={"mem_gib": [2], "cpu_cores": [1], "interval_s": 1},
                    **fields)
        with tempfile.TemporaryDirectory() as td:
            event_log = QueueEventLog(Path(td), "default")
            series_log = QueueSeriesLog(Path(td), "default")
            for event in events:
                event_log.event(event["ev"], event["t"], **{k: v for k, v in event.items() if k not in ("ev", "t")})
            series_log.run(line["t"], **{k: v for k, v in line.items() if k != "t"})
            [record] = records_from_logs([event_log.path], [series_log.path], MachineNames(), "q")
        self.assertEqual(record.tokens, tuple(rolled))
        self.assertEqual(record.tokens[0], tagged["key_workload"])
        self.assertEqual(record.key_exact, model_key(tagged))
        self.assertEqual(record.default, (2, 3, 1, 4))
        self.assertEqual(record.neighbours, (Neighbour(tuple(shard_tokens(plain, normalize_cmd_tokens(plain["cmd"]))),
                                                       -1.0),))
        self.assertEqual(record.vocabulary, VOCABULARY)
        # the dispatcher's own record of the run, from the tracker it rolls with, is the same
        tracker = NeighbourTracker(MachineNames(), "q")
        for event in events[:2]:
            tracker.observe(event)
        self.assertEqual(tracker.running("w", ("job", "plain")), [tuple(rolled)])
        self.assertEqual(record_from_series(dict(line), tracker), record)

    def test_the_profile_is_the_declared_one_in_the_roll_and_in_the_record(self):
        # the profile is read from the shard's family, never parsed out of a key, where a command
        # token and a profile name may both hold `|`: the dispatcher's roll and the run record
        # built from the run's series line (and stored) name the declared profile, tagged or not
        class Weights:
            def roll(self, tokens, profile, *_):
                rolled.append(profile)
                return (0.0,) * 8

        predictor = ModelPredictor(Weights(), History([], QueueConfig()), None, 0.0)
        cases = {"a command with a `|` token": dict(self.shard, profile="smoke/fixtures/default",
                                                     cmd=["python3", "x.py", "--sep", "|"]),
                 "a profile name with a `|`": dict(self.shard, profile="a|b")}
        for name, shard in cases.items():
            for workload in (None, self.workload):
                with self.subTest(name, tagged=workload is not None):
                    spec = self.normalize(dict(shard, workload=workload) if workload else shard)
                    tokens = normalize_cmd_tokens(spec["cmd"])
                    rolled = []
                    predictor.roll(spec, shard_tokens(spec, tokens), "w", [], default=(1, 1, 1, 1))
                    fields = {k: spec[k] for k in ("key_workload", "workload", "key_exact", "key_family") if k in spec}
                    line = dict(t=14, job="job", shard="case", worker="w", attempt=1, started_at=10, wall_s=4,
                                exit=0, tokens=tokens, series={"mem_gib": [2], "cpu_cores": [1], "interval_s": 1},
                                **fields)
                    record = record_from_series(line, NeighbourTracker(MachineNames(), "q"))
                    self.assertEqual(rolled, [shard["profile"]])
                    self.assertEqual(record.profile, shard["profile"])
                    self.assertEqual(decode(encode(record)).profile, shard["profile"])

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
        tokens = tuple(model_tokens(spec))
        neighbour = Neighbour(tokens=tokens, offset_s=0)
        record = RunRecord(tokens=tokens, key_exact=spec["key_workload"], machine="worker",
                           start=1, wall_s=2, status="done", exit_code=0, interval_s=1,
                           mem_gib=(1, 1), cpu_cores=(1, 1), neighbours=(neighbour,) * NEIGHBOURS_MAX)
        with tempfile.TemporaryDirectory() as directory:
            with RunStoreWriter(Path(directory) / "runs", sets=1, ways=1, ring=1) as writer:
                self.assertFalse(writer.append(record))
