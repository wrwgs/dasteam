"""The repository's full-suite queue recipe stays complete and runnable."""

from pathlib import Path
import unittest

from dasteam.queue.graph import QueueGraph


class TestSuiteRecipe(unittest.TestCase):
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
        self.assertEqual(shard["cores"], 2)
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


if __name__ == "__main__":
    unittest.main()
