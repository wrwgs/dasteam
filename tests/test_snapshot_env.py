# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Every shard gets its job's commit as `QUEUE_SNAPSHOT` and the real-history commit it was made
from as `QUEUE_SNAPSHOT_BASE` (`source.snapshot_env`): different for a workspace with changes,
equal for a clean one, absent for a job without a commit."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue import runner, source
from dasteam.queue.dispatcher import Dispatcher

from test_git_source import _git, _repo, coordinator

SNAPSHOT = "QUEUE_SNAPSHOT"
BASE = "QUEUE_SNAPSHOT_BASE"


def shard_env(job: dict[str, Any], spec: dict[str, Any] | None = None) -> dict[str, str]:
    """The environment the dispatcher builds for a shard of `job`."""
    cand = SimpleNamespace(spec={"cores": 1, "env": {}, **(spec or {})}, shard_id="s1")
    return Dispatcher._build_shard_env(SimpleNamespace(qcfg=QueueConfig()), job, cand, 1, "tok")


class TestSnapshotEnv(unittest.TestCase):
    def setUp(self) -> None:
        self.td = tempfile.TemporaryDirectory()
        self.addCleanup(self.td.cleanup)
        self.root = Path(self.td.name)
        self.ws = _repo(self.root / "ws", {"a.txt": "a\n"})
        self.head = _git(self.ws, "rev-parse", "HEAD").strip()

    def job(self) -> dict[str, Any]:
        """A job with the commit of the workspace as submit takes it."""
        snap, why = source.snapshot(self.ws, self.root / "git", ensure_project=coordinator(self.root / "git"),
                                    max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        self.snap = snap
        return {"id": "j1", "manifest": {"source": {**snap.manifest_source(), "machine": "m"}}}

    def test_a_workspace_with_changes_has_a_snapshot_that_differs_from_its_base(self) -> None:
        (self.ws / "a.txt").write_text("changed\n")
        (self.ws / "new.txt").write_text("untracked\n")
        env = shard_env(self.job())
        self.assertFalse(self.snap.clean)
        self.assertEqual(env[SNAPSHOT], self.snap.commit)
        self.assertEqual(env[BASE], self.head)  # the real history it was made from: HEAD
        self.assertNotEqual(env[SNAPSHOT], env[BASE])
        # The base is the snapshot's parent.
        bare = source.bare_path(self.root / "git", self.snap.project)
        self.assertEqual(_git(bare, "rev-parse", f"{env[SNAPSHOT]}^").strip(), env[BASE])

    def test_a_clean_workspace_has_a_snapshot_equal_to_its_base(self) -> None:
        env = shard_env(self.job())
        self.assertTrue(self.snap.clean)
        self.assertEqual((env[SNAPSHOT], env[BASE]), (self.head, self.head))

    def test_a_job_without_a_commit_has_neither(self) -> None:
        for job in ({"id": "j1", "manifest": {}}, {"id": "j1", "manifest": {"source": None}}):
            env = shard_env(job)
            self.assertNotIn(SNAPSHOT, env)
            self.assertNotIn(BASE, env)

    def test_a_manifest_from_before_the_base_was_recorded(self) -> None:
        (self.ws / "a.txt").write_text("changed\n")
        job = self.job()
        del job["manifest"]["source"]["base"]
        env = shard_env(job)
        self.assertEqual(env[SNAPSHOT], self.snap.commit)
        self.assertNotIn(BASE, env)  # absent, not empty: a snapshot's base is not known
        job["manifest"]["source"]["clean"] = True
        self.assertEqual(shard_env(job)[BASE], self.snap.commit)

    def test_an_apply_shard_is_built_as_the_others_are(self) -> None:
        # The dispatcher builds the environment of an apply shard with the same method; the runner
        # applies the result without running a command, so the variables are in its spec only.
        env = shard_env(self.job(), {"apply": {"paths": []}})
        self.assertEqual((env[SNAPSHOT], env[BASE]), (self.head, self.head))

    def test_a_shard_of_the_manifest_cannot_name_them(self) -> None:
        env = shard_env(self.job(), {"env": {SNAPSHOT: "mine", BASE: "mine"}})
        self.assertEqual((env[SNAPSHOT], env[BASE]), (self.head, self.head))

    def test_the_runner_does_not_inherit_them_from_the_process_that_runs_the_queue(self) -> None:
        ambient = {SNAPSHOT: "ambient", BASE: "ambient", "PATH": "/bin"}
        self.assertEqual(runner.inherited_env(ambient, {}), {"PATH": "/bin"})


if __name__ == "__main__":
    unittest.main()
