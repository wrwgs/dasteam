"""The optional workload contract preserves the command history keys."""

import hashlib
import unittest
from pathlib import Path

from dasteam.queue.manifest import validate_manifest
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
