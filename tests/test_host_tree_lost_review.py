"""Review control for host trees (#2416, kept for one host per job, #2555, and for build outputs
per host): a shard of a job placed on a worker, whose tree is gone after a build of the job
finished in it (lost, removed, a failed disk), must not run in a freshly synced tree that holds
none of the job's builds. Its attempt exits TREE_UNUSABLE_EXIT, the job runs no more shards in a
tree on that worker and its outputs there are dropped, its build runs again here, and the job
ends done."""

from __future__ import annotations

import json
import os
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_host_trees as base  # noqa: E402

from dasteam.queue import mirror  # noqa: E402
from dasteam.queue.scheduler import LOCAL_HOST  # noqa: E402


class TestLostHostTree(base.TestEndToEndJobTree):
    # Only the control below; the base class's own test runs in its module.
    test_the_whole_job_runs_in_one_snapshot_of_its_tree = None  # type: ignore[assignment]

    def test_a_shard_never_runs_in_a_resynced_tree_without_its_builds(self) -> None:
        jdir = mirror.job_trees_dir(self.trees, "j-ht")
        with mock.patch.object(self.disp.sampler, "sample", return_value=base._metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=base._metrics()):
            self.worker.tick()
            self.submit()
            deadline = time.time() + 30.0
            # B's receipt is on the worker: drop the tree before the dispatcher reads it and
            # starts T1 there.
            while not any(r.get("exit_code") == 0 for r in self.worker._receipts.values()):
                self.assertLess(time.time(), deadline, "B did not end")
                self.disp.tick()
                self.worker.tick()
                time.sleep(0.05)
            mirror.remove_tree(jdir)
            job = self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")
        events = [json.loads(ln) for ln in self.disp.events.path.read_text().splitlines()]
        self.assertEqual((job["state"], job["tree_unusable"]), ("done", ["mac2"]))
        inst, t1 = self.row(job, f"B@{LOCAL_HOST}"), self.row(job, "T1")
        self.assertEqual((inst["state"], inst["tree"], t1["tree"]), ("done", "home", "home"))
        log = Path(t1["log_path"]).read_text()
        self.assertIn(f"read built from v1 in {self.ws}\n", log)  # B's output, built again at home
        self.assertEqual([(e["host"], e["why"]) for e in events if e["ev"] == "build_outputs_lost"],
                         [("mac2", "tree unusable")])
        self.assertTrue(any(e["ev"] == "tree_unusable" and e["shard"] == "T1" for e in events))


if __name__ == "__main__":
    unittest.main()
