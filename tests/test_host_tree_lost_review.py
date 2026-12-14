"""Review control for the worker half of per-host builds (#2416): a task placed on a host tree
whose tree is gone after its instance was built (lost, removed, a failed disk) must not run in a
freshly synced tree that holds none of its builds; it must use the home build (or the instance's
tree), and the job must end as the home build lets it end."""

from __future__ import annotations

import os
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_host_trees as base  # noqa: E402

from dasteam.queue import mirror  # noqa: E402


class TestLostHostTree(base.TestEndToEndHostTrees):
    # Only the control below; the base class's own tests run in their module.
    test_task_starts_on_the_host_tree_before_the_home_build_ends = None  # type: ignore[assignment]
    test_a_failed_instance_leaves_the_job_to_the_home_build = None  # type: ignore[assignment]

    def test_a_task_never_runs_in_a_resynced_tree_without_its_builds(self) -> None:
        jdir = mirror.job_trees_dir(self.trees, "j-ht")
        with mock.patch.object(self.disp.sampler, "sample", return_value=base._metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=base._metrics()):
            self.worker.tick()
            self.submit({})
            deadline = time.time() + 30.0
            # The instance's receipt is on the worker (the home build waits for the flag, so the
            # only attempt that can end is the instance): drop the tree before the dispatcher
            # reads the receipt and places the task there.
            while not any(r.get("exit_code") == 0 for r in self.worker._receipts.values()):
                self.assertLess(time.time(), deadline, "the instance did not end")
                self.disp.tick()
                self.worker.tick()
                time.sleep(0.05)
            mirror.remove_tree(jdir)
            deadline = time.time() + 10.0
            while time.time() < deadline:
                self.disp.tick()
                self.worker.tick()
                job = self.store.get_job("j-ht")
                if self.row(job, "T")["state"] in ("done", "failed") or job["state"] in ("failed", "cancelled"):
                    break
                time.sleep(0.05)
            self.flag.write_text("go")
            job = self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")
        t = self.row(job, "T")
        log = Path(t["log_path"]).read_text() if t.get("log_path") else ""
        self.assertEqual(job["state"], "done", log[-2000:])
        self.assertEqual(t["state"], "done")
        self.assertRegex(log, r"read built in ")


if __name__ == "__main__":
    unittest.main()
