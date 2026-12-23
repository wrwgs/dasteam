"""A build whose outputs are bound to the path they were built at (`bound_outputs`, a binary that
reads its build tree at run time): the manifest, written or compiled from a `queue.toml` node,
takes the property on a build only, keeps it, and leaves every other build's manifest as before;
the property is part of the build key, so such outputs and portable outputs of the same command
are never taken for each other; and the plan never counts a fetch for it
(tests/test_archive_placement.py)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from dasteam.queue import archive
from dasteam.queue.graph import QueueGraph
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import archive_key, outputs_travel
from dasteam.util import UsageError


def _validate(shard: dict) -> dict:
    with tempfile.TemporaryDirectory() as ws:
        raw = {"workspace": ws, "shards": [shard]}
        manifest, _ = validate_manifest(raw, base_dir=Path(ws), cores_budget=4, check_paths=False)
        return manifest["shards"][0]


BUILD = {"id": "b", "kind": "build", "cmd": ["cargo", "build"], "outputs": ["target"]}


class TestManifest(unittest.TestCase):
    def test_a_build_keeps_the_property(self) -> None:
        self.assertIs(_validate({**BUILD, "bound_outputs": True})["bound_outputs"], True)

    def test_a_build_without_it_is_as_before(self) -> None:
        for shard in (BUILD, {**BUILD, "bound_outputs": False}):
            self.assertNotIn("bound_outputs", _validate(shard))

    def test_a_task_or_a_value_that_is_no_boolean_is_refused(self) -> None:
        task = {"id": "t", "kind": "task", "cmd": ["true"], "after": [], "outputs": ["out"], "bound_outputs": True}
        with self.assertRaisesRegex(UsageError, "property of a build's outputs"):
            _validate(task)
        with self.assertRaisesRegex(UsageError, "must be true or false"):
            _validate({**BUILD, "bound_outputs": "yes"})


class TestQueueToml(unittest.TestCase):
    def test_a_node_carries_the_property_into_the_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "queue.toml"
            path.write_text('[nodes.b]\nkind = "build"\ncmd = ["cargo", "build"]\noutputs = ["target"]\n'
                            'bound_outputs = true\n'
                            '[nodes.c]\nkind = "build"\ncmd = ["cargo", "test"]\noutputs = ["target"]\nafter = ["b"]\n'
                            '[nodes.t]\nkind = "task"\ncmd = ["true"]\nafter = ["b"]\nbound_outputs = true\n'
                            '[recipes.both]\nnodes = ["b", "c"]\n', encoding="utf-8")
            graph = QueueGraph.load(path)
            manifest, _ = graph.compile_target("both", check_paths=False)
            shards = {s["id"]: s for s in manifest["shards"]}
            self.assertIs(shards["b"]["bound_outputs"], True)
            self.assertNotIn("bound_outputs", shards["c"])
            with self.assertRaisesRegex(UsageError, "property of a build's outputs"):
                graph.compile_target("t", check_paths=False)


class TestKey(unittest.TestCase):
    def test_bound_outputs_are_other_outputs_and_other_keys_are_unchanged(self) -> None:
        roots = {"self": "/w"}
        specs = {"b": {**BUILD, "cwd": "/w", "writes": ["/w/target"], "env": {}},
                 "c": {**BUILD, "cwd": "/w", "writes": ["/w/target"], "env": {}, "bound_outputs": True}}
        portable, bound = archive_key(specs, "b", roots, "tree"), archive_key(specs, "c", roots, "tree")
        self.assertNotEqual(portable, bound)
        self.assertEqual(portable, archive.build_key("tree", BUILD["cmd"], "/w", ["/w/target"], {}, roots))
        self.assertTrue(outputs_travel(specs["b"], roots))
        self.assertFalse(outputs_travel(specs["c"], roots))

    def test_a_whole_repository_does_not_travel_and_keeps_its_key(self) -> None:
        roots = {"self": "/w", "repos/lib": "/libs/lib"}
        for writes, travels in ((["/w"], False), (["/w/target", "/libs/lib"], False), (["/libs"], False),
                                (["/w/target", "/libs/lib/target"], True)):
            spec = {**BUILD, "cwd": "/w", "writes": writes, "env": {}}
            self.assertIs(outputs_travel(spec, roots), travels, writes)
            self.assertEqual(archive_key({"b": spec}, "b", roots, "tree"),
                             archive.build_key("tree", BUILD["cmd"], "/w", writes, {}, roots))


if __name__ == "__main__":
    unittest.main()
