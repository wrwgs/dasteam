# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Write sets conflict only in the tree where both runs land: one checkout on one host (Q2).

Runs in different checkouts, or on different hosts, may write the same submitted paths without
conflict. Runs in one checkout on one host still exclude each other: those of one job, and those
of the jobs of one source identity that share it (`checkout_key`).
"""

from __future__ import annotations

import unittest

from dasteam.queue.scheduler import RunningShardView, WorkerView, checkout_key, execution_writes
from test_shard_placement import COMMIT, _job, _plan, _running, _spec, _view
from cluster import COORDINATOR

WS = "/ws"
OUT = f"{WS}/out"


def _instance_job(jid: str, builds: list[str], host: str, *, prio: str = "medium", tree: str | None = None) -> dict:
    """A job whose builds run as instances on `host`; `tree`: its source identity, by default
    the one every job here has."""
    specs = [_spec(build, kind="build", writes=[OUT]) for build in builds]
    job = _job(jid, specs, states={build: "done" for build in builds})
    job["prio"] = prio
    if tree is not None:
        job["manifest"]["source"] = {**job["manifest"]["source"], "tree": tree}
    for build in builds:
        job["shards"].append({
            "shard_id": f"{build}@{host}", "instance_of": build, "state": "ready", "ready_at": 900.0,
        })
    return job


def _writer(worker: str, *, job_id: str = "writer", host_tree: bool = False, of: dict[str, Any] | None = None) -> RunningShardView:
    """A writer of `OUT` on `worker`, of job `of` (by default a job `job_id` of another source
    identity than the jobs' here), in that job's checkout there (`checkout_key`)."""
    run = _running(worker, 1, ends_in_s=500.0)[0]
    job = of or {"id": job_id, "manifest": {"workspace": WS, "source": {**COMMIT, "tree": "2" * 40}, "shards": []}}
    run.job_id = job["id"]
    run.writes = [OUT]
    run.checkout_key = checkout_key(job)
    run.writes = execution_writes(job, {"id": "r", "kind": "task", "writes": run.writes})
    if host_tree:
        run.tree = "host"
    return run


def _workers(running: list[RunningShardView] | None = None) -> list[WorkerView]:
    running = running or []
    return [
        _view(COORDINATOR, 4.0, [r for r in running if r.worker == COORDINATOR]),
        _view("m2", 4.0, [r for r in running if r.worker == "m2"]),
    ]


class TestWriteScope(unittest.TestCase):
    def test_local_writer_does_not_hold_instance_on_m2(self) -> None:
        # The d7e2 shape: identical paths, a writer in the submitter's workspace, and B@m2
        # writing in m2's host tree for its job.
        job = _instance_job("smoke", ["B"], "m2")
        res = _plan([job], _workers([_writer(COORDINATOR)]))
        key = ("smoke", "B@m2")
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("B@m2", "m2")])
        self.assertNotIn(key, res.blocked_reasons)

    def test_placement_does_not_delay_host_tree_for_workspace_writer(self) -> None:
        job = _job("placement", [_spec("B", kind="build", writes=[OUT])])
        res = _plan([job], _workers([_writer(COORDINATOR)]))
        placed = res.placed[("placement", "B")]
        self.assertEqual(placed["host"], "m2")
        self.assertEqual(placed["start_s"], 0.0)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("B", "m2")])

    def test_host_tree_writer_does_not_hold_local_writer(self) -> None:
        job = _instance_job("local", ["B"], COORDINATOR)
        running = _writer("m2", job_id="remote", host_tree=True)
        res = _plan([job], _workers([running]))
        key = ("local", f"B@{COORDINATOR}")
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [(f"B@{COORDINATOR}", COORDINATOR)])
        self.assertNotIn(key, res.blocked_reasons)

    def test_jobs_of_distinct_sources_on_one_worker_do_not_conflict(self) -> None:
        jobs = [_instance_job("one", ["B"], "m2"), _instance_job("two", ["B"], "m2", tree="3" * 40)]
        res = _plan(jobs, _workers())
        self.assertEqual({(c.job_id, c.shard_id, c.worker) for c in res.starts}, {
            ("one", "B@m2", "m2"), ("two", "B@m2", "m2"),
        })
        self.assertEqual(res.blocked_reasons, {})

    def test_jobs_of_one_source_on_one_worker_conflict(self) -> None:
        # They share the checkout of their source there: its writes are the same files.
        jobs = [_instance_job("one", ["B"], "m2"), _instance_job("two", ["B"], "m2")]
        res = _plan(jobs, _workers())
        self.assertEqual(len(res.starts), 1)
        self.assertEqual(list(res.blocked_reasons.values()), ["writes"])

    def test_same_snapshot_root_aliases_choose_one_start_in_one_tick(self) -> None:
        jobs = []
        for jid, root in (("one", "/submit-a"), ("two", "/submit-b")):
            job = _instance_job(jid, ["B"], "m2")
            job["manifest"]["workspace"] = root
            job["manifest"]["source"]["root"] = root
            for spec in job["manifest"]["shards"]:
                spec["cwd"] = root
                spec["writes"] = [f"{root}/out"]
            jobs.append(job)
        res = _plan(jobs, _workers())
        self.assertEqual(len(res.starts), 1, "both physical-checkout aliases must not restore together")
        self.assertEqual(list(res.blocked_reasons.values()), ["writes"])

    def test_writers_of_different_jobs_on_one_host_do_not_conflict(self) -> None:
        job = _instance_job("local", ["B"], COORDINATOR)
        res = _plan([job], _workers([_writer(COORDINATOR)]))
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [(f"B@{COORDINATOR}", COORDINATOR)])
        self.assertNotIn(("local", f"B@{COORDINATOR}"), res.blocked_reasons)

    def test_a_writer_of_the_same_job_on_its_host_conflicts(self) -> None:
        job = _instance_job("same", ["B"], COORDINATOR)
        res = _plan([job], _workers([_writer(COORDINATOR, of=job)]))
        self.assertEqual(res.starts, [])
        self.assertEqual(res.blocked_reasons[("same", f"B@{COORDINATOR}")], "writes")

    def test_writers_of_one_job_on_one_host_conflict(self) -> None:
        job = _instance_job("same", ["B1", "B2"], "m2")
        res = _plan([job], _workers())
        self.assertEqual(len(res.starts), 1)
        self.assertEqual(res.starts[0].worker, "m2")
        blocked = {key: why for key, why in res.blocked_reasons.items() if why == "writes"}
        self.assertEqual(len(blocked), 1)
        self.assertEqual(next(iter(blocked))[0], "same")

    def test_an_aged_hold_does_not_hold_another_jobs_writer(self) -> None:
        held = _instance_job("held", ["B"], COORDINATOR, prio="high")
        held["created_at"] = 0.0
        held["shards"][-1]["ready_at"] = 0.0
        remote = _instance_job("remote", ["B"], "m2")
        res = _plan([held, remote], _workers([_writer(COORDINATOR, of=held)]))
        self.assertEqual(res.aged_hold_for, ("held", f"B@{COORDINATOR}"))
        self.assertEqual([(c.job_id, c.worker) for c in res.starts], [("remote", "m2")])
        self.assertNotIn(("remote", "B@m2"), res.blocked_reasons)


if __name__ == "__main__":
    unittest.main()
