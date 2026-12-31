# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Two shards of a job whose Lake builds write one package's `.lake` at the same time, though their
declared writes differ (bug 8384): the one Lake refused a read-only file is run again, and not beside
the other. A failure that is no such collision stays a failure."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.dispatcher import COLLISION_REQUEUES
from dasteam.queue.scheduler import collided_paths
from test_job_placement import commit_of
from test_plan_estimates import FakeWorker, Harness, X_RECEIPT, x_shard

SHARED = "ir/.lake"


def _refused(ws: Path, path: str = f"{SHARED}/build/ir/A.c.o.export") -> dict[str, Any]:
    """The receipt of a Lake build that was refused `path` of the job's checkout."""
    entry = {"path": f"/w/.checkouts/{commit_of(ws)['project']}/0ebf/{path}", "mode": "0444", "nlink": 6}
    return {**X_RECEIPT, "exit_code": 1, "perm_denied": [entry]}


def _build(sid: str, out: str, **kw: Any) -> dict[str, Any]:
    return x_shard(sid, kind="build", outputs=[out], idempotent=False, **kw)


class TestCollision(unittest.TestCase):
    def setUp(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.h = Harness(Path(td.name), QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5))
        self.addCleanup(self.h.close)
        self.refused = _refused(self.h.ws)

    def run_job(self, shards: list[dict], script: Any, ticks: int = 30) -> dict[str, Any]:
        self.h.workers["w1"] = FakeWorker(self.h.store, "w1", script)
        self.h.workers["w1"].tick()
        self.h.submit("j-x", shards)
        for _ in range(ticks):
            self.h.tick()
        job = self.h.store.get_job("j-x")
        assert job is not None
        return job

    def collisions(self) -> list[dict[str, Any]]:
        return [e for e in self.h.events() if e["ev"] == "write_collision"]

    def together(self, *sids: str) -> list[bool]:
        """Of each plan with one of `sids` running, whether all of them ran."""
        runs = [set(sids) & set(p["running"]) for p in self.h.plans]
        return [r == set(sids) for r in runs if r]

    def two(self) -> list[dict]:
        return [_build("ir", SHARED), _build("move", "move/.lake", after=["ir"]), _build("rust", "rust/.lake", after=["ir"]),
                x_shard("T", after=["move", "rust"])]

    def test_both_builds_run_again_one_after_the_other(self) -> None:
        for longer in (2, 5):  # they end in one tick, or `rust` later
            with self.subTest(longer=longer):
                self.setUp()
                job = self.run_job(self.two(), lambda sid, n: (longer if sid == "rust" else 2, self.refused if n == 0 and sid in (
                    "move", "rust") else X_RECEIPT))
                rows = {s["shard_id"]: s for s in job["shards"]}
                self.assertEqual((job["state"], rows["move"]["attempts"], rows["rust"]["attempts"]), ("done", 2, 2))
                self.assertEqual([(e["paths"], e["requeued"]) for e in self.collisions()], [([f"self/{SHARED}"], True)] * 2)
                together = self.together("move", "rust")
                self.assertTrue(together[0])
                self.assertFalse(any(together[together.index(False):]))  # once one was refused, never again

    def test_the_run_again_waits_for_the_sibling_that_still_runs(self) -> None:
        job = self.run_job(self.two(), lambda sid, n: (8 if sid == "rust" else 1, self.refused if (sid, n) == ("move", 0) else X_RECEIPT))
        self.assertEqual(job["state"], "done")
        order = [(e["ev"], e["shard"]) for e in self.h.events() if e["ev"] in ("start", "end") and e["shard"] in ("move", "rust")]
        self.assertEqual(order[-3:], [("end", "rust"), ("start", "move"), ("end", "move")])

    def test_the_runs_again_are_bounded(self) -> None:
        job = self.run_job(self.two(), lambda sid, n: (30, X_RECEIPT) if sid == "rust" else (1, self.refused if sid == "move" else X_RECEIPT),
                           ticks=60)
        row = next(s for s in job["shards"] if s["shard_id"] == "move")
        self.assertEqual((job["state"], row["state"], row["attempts"]), ("failed", "failed", COLLISION_REQUEUES + 1))
        self.assertEqual([e["requeued"] for e in self.collisions()], [True] * COLLISION_REQUEUES + [False])

    def test_an_idempotent_task_runs_again_and_another_does_not(self) -> None:
        for idempotent, state in ((True, "done"), (False, "failed")):
            with self.subTest(idempotent=idempotent):
                self.setUp()
                job = self.run_job([x_shard("A", idempotent=idempotent), x_shard("B", idempotent=True)],
                                   lambda sid, n: (2, self.refused if (sid, n) == ("A", 0) else X_RECEIPT))
                self.assertEqual(job["state"], state)

    def test_a_refusal_with_no_shard_beside_it_or_outside_lake_is_a_failure(self) -> None:
        alone = [_build("move", "move/.lake")]
        for shards, receipt in ((alone, self.refused), (self.two(), _refused(self.h.ws, "ir/out/A.o"))):
            with self.subTest(shards=len(shards)):
                self.setUp()
                job = self.run_job(shards, lambda sid, n, r=receipt: (2, r if sid == "move" else X_RECEIPT))
                self.assertEqual((job["state"], self.collisions()), ("failed", []))


class TestCollidedPaths(unittest.TestCase):
    def test_the_lake_directory_is_named_by_its_repository(self) -> None:
        manifest = {"source": {"project": "p1", "repositories": {"core": {"project": "p2"}}}}
        recs = [{"path": p} for p in ("/x/.checkouts/p1/c/sub/ir/.lake/build/a", "/x/.checkouts/p1/c/sub/ir/.lake/build/b",
                                      "/x/.checkouts/p2/c/.lake/build/a", "/x/.checkouts/p3/c/.lake/a", "/x/ir/.lake/a",
                                      "/x/.checkouts/p1", "")]
        self.assertEqual(collided_paths(manifest, recs), ["repos/core/.lake", "self/sub/ir/.lake"])
        self.assertEqual(collided_paths({}, [*recs, "oops", {}]), [])
        self.assertEqual(collided_paths(manifest, None), [])


if __name__ == "__main__":
    unittest.main()
