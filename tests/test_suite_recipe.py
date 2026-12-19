"""The repository's full-suite queue recipes stay complete and runnable."""

import ast
import json
from pathlib import Path
import unittest

from dasteam.queue.graph import QueueGraph


ROOT = Path(__file__).resolve().parents[1]


def modules_in(shard: dict) -> list[str]:
    marker = shard["cmd"].index("--run")
    return shard["cmd"][marker + 1:]


def source_capabilities(module: str) -> set[str]:
    """Read the same skip conditions from the test source, independently of a shard."""
    path = ROOT / "tests" / f"{module}.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    capabilities = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import) and any(
                alias.name.partition(".")[0] == "torch" for alias in node.names):
            capabilities.add("torch")
        if isinstance(node, ast.ImportFrom) and (node.module or "").partition(".")[0] == "torch":
            capabilities.add("torch")
        if (isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant)
                and isinstance(node.func, ast.Attribute)):
            capability = node.args[0].value
            if node.func.attr == "which" and capability == "node":
                capabilities.add("node")
            if node.func.attr == "find_spec" and capability == "torch":
                capabilities.add("torch")
    return capabilities


class TestSuiteRecipe(unittest.TestCase):
    def sharded_manifest(self) -> dict:
        graph = QueueGraph.load(ROOT / "queue.toml")
        manifest, _ = graph.compile_target("dasteam-suite-shards")
        self.assertEqual(manifest["workspace"], str(ROOT))
        return manifest

    def test_dasteam_suite_recipe(self) -> None:
        root = Path(__file__).resolve().parents[1]
        graph = QueueGraph.load(root / "queue.toml")
        manifest, _ = graph.compile_target("dasteam-suite")

        self.assertEqual(manifest["workspace"], str(root))
        self.assertEqual(len(manifest["shards"]), 1)
        shard = manifest["shards"][0]
        self.assertEqual(shard["kind"], "task")
        self.assertEqual(shard["after"], [])
        self.assertEqual(shard["writes"], [])
        self.assertEqual(shard["cores"], 1)
        self.assertEqual(shard["requires"], ["node", "torch"])
        self.assertEqual(shard["long"], "full unittest suite")
        self.assertEqual(shard["env"]["PYTHONPATH"], "src")
        self.assertEqual(
            shard["cmd"],
            [
                "python3",
                "-W", "error::ResourceWarning",
                "-W", "error::RuntimeWarning",
                "-m", "unittest", "discover", "-s", "tests",
            ],
        )

    def test_shards_cover_every_module_exactly_once(self) -> None:
        shards = self.sharded_manifest()["shards"]
        self.assertGreater(len(shards), 1)
        covered = [module for shard in shards for module in modules_in(shard)]
        discovered = sorted(path.stem for path in (ROOT / "tests").glob("test_*.py"))
        self.assertEqual(len(covered), len(set(covered)), "a module occurs in more than one shard")
        self.assertEqual(set(covered), set(discovered))

    def test_shard_requirements_come_from_test_skips(self) -> None:
        for shard in self.sharded_manifest()["shards"]:
            group = modules_in(shard)
            expected = set().union(*(source_capabilities(module) for module in group))
            self.assertEqual(set(shard.get("requires", [])), expected, group)

    def test_sharded_discovery_count_equals_full_discovery(self) -> None:
        tests_dir = ROOT / "tests"
        loader = unittest.TestLoader()
        full = loader.discover(str(tests_dir), top_level_dir=str(tests_dir))
        sharded = unittest.TestSuite()
        for shard in self.sharded_manifest()["shards"]:
            for module in modules_in(shard):
                sharded.addTests(loader.discover(
                    str(tests_dir), pattern=f"{module}.py", top_level_dir=str(tests_dir)))
        self.assertGreater(full.countTestCases(), 0)
        self.assertEqual(sharded.countTestCases(), full.countTestCases())

    def test_durations_are_valid_and_only_describe_discovered_modules(self) -> None:
        document = json.loads((ROOT / "tests" / "suite-durations.json").read_text(encoding="utf-8"))
        self.assertEqual(document["version"], 1)
        discovered = {path.stem for path in (ROOT / "tests").glob("test_*.py")}
        self.assertLessEqual(set(document["modules"]), discovered)
        for module, record in document["modules"].items():
            self.assertGreaterEqual(record["seconds"], 0, module)
            self.assertGreater(record["tests"], 0, module)


if __name__ == "__main__":
    unittest.main()
