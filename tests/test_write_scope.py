"""Write sets conflict only in the tree where both runs land.

A run in the shared workspace and a build instance in a worker's per-job host tree may write the
same submitted paths without conflict. Runs in one host tree still exclude each other, as do runs
in the shared workspace.
"""

from __future__ import annotations

import unittest

from dasteam.queue.dispatcher import LOCAL_WORKER_NAME
from dasteam.queue.scheduler import LOCAL_HOST, RunningShardView, WorkerView
from test_shard_placement import _job, _plan, _running, _spec, _view

WS = "/ws"
OUT = f"{WS}/out"


def _instance_job(jid: str, builds: list[str], host: str, *, prio: str = "medium") -> dict:
    specs = [_spec(build, kind="build", writes=[OUT]) for build in builds]
    job = _job(jid, specs, states={build: "done" for build in builds})
    job["prio"] = prio
    for build in builds:
        job["shards"].append({
            "shard_id": f"{build}@{host}", "instance_of": build, "state": "ready", "ready_at": 900.0,
        })
    return job


def _writer(worker: str, *, job_id: str = "writer", host_tree: bool = False) -> RunningShardView:
    run = _running(worker, 1, ends_in_s=500.0)[0]
    run.job_id = job_id
    run.writes = [OUT]
    if host_tree:
        run.tree = "host"
    return run


def _workers(running: list[RunningShardView] | None = None) -> list[WorkerView]:
    running = running or []
    return [
        _view(LOCAL_WORKER_NAME, 4.0, [r for r in running if r.worker == LOCAL_WORKER_NAME]),
        _view("m2", 4.0, [r for r in running if r.worker == "m2"]),
    ]


class TestWriteScope(unittest.TestCase):
    def test_local_writer_does_not_hold_instance_on_m2(self) -> None:
        # The d7e2 shape: identical paths, a writer in the submitter's workspace, and B@m2
        # writing in m2's host tree for its job.
        job = _instance_job("smoke", ["B"], "m2")
        res = _plan([job], _workers([_writer(LOCAL_WORKER_NAME)]))
        key = ("smoke", "B@m2")
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("B@m2", "m2")])
        self.assertNotIn(key, res.blocked_reasons)

    def test_placement_does_not_delay_host_tree_for_workspace_writer(self) -> None:
        job = _job("placement", [_spec("B", kind="build", writes=[OUT])])
        res = _plan([job], _workers([_writer(LOCAL_WORKER_NAME)]))
        placed = res.placed[("placement", "B")]
        self.assertEqual(placed["host"], "m2")
        self.assertEqual(placed["start_s"], 0.0)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("B", "m2")])

    def test_host_tree_writer_does_not_hold_local_writer(self) -> None:
        job = _instance_job("local", ["B"], LOCAL_HOST)
        running = _writer("m2", job_id="remote", host_tree=True)
        res = _plan([job], _workers([running]))
        key = ("local", f"B@{LOCAL_HOST}")
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [(f"B@{LOCAL_HOST}", LOCAL_WORKER_NAME)])
        self.assertNotIn(key, res.blocked_reasons)

    def test_distinct_jobs_on_one_worker_do_not_conflict(self) -> None:
        jobs = [_instance_job("one", ["B"], "m2"), _instance_job("two", ["B"], "m2")]
        res = _plan(jobs, _workers())
        self.assertEqual({(c.job_id, c.shard_id, c.worker) for c in res.starts}, {
            ("one", "B@m2", "m2"), ("two", "B@m2", "m2"),
        })
        self.assertEqual(res.blocked_reasons, {})

    def test_local_writers_conflict(self) -> None:
        job = _instance_job("local", ["B"], LOCAL_HOST)
        res = _plan([job], _workers([_writer(LOCAL_WORKER_NAME)]))
        key = ("local", f"B@{LOCAL_HOST}")
        self.assertEqual(res.starts, [])
        self.assertEqual(res.blocked_reasons[key], "writes")

    def test_writers_of_one_job_on_one_host_conflict(self) -> None:
        job = _instance_job("same", ["B1", "B2"], "m2")
        res = _plan([job], _workers())
        self.assertEqual(len(res.starts), 1)
        self.assertEqual(res.starts[0].worker, "m2")
        blocked = {key: why for key, why in res.blocked_reasons.items() if why == "writes"}
        self.assertEqual(len(blocked), 1)
        self.assertEqual(next(iter(blocked))[0], "same")

    def test_aged_workspace_hold_does_not_hold_host_tree_writer(self) -> None:
        held = _instance_job("held", ["B"], LOCAL_HOST, prio="high")
        held["created_at"] = 0.0
        held["shards"][-1]["ready_at"] = 0.0
        remote = _instance_job("remote", ["B"], "m2")
        res = _plan([held, remote], _workers([_writer(LOCAL_WORKER_NAME)]))
        self.assertEqual(res.aged_hold_for, ("held", f"B@{LOCAL_HOST}"))
        self.assertEqual([(c.job_id, c.worker) for c in res.starts], [("remote", "m2")])
        self.assertNotIn(("remote", "B@m2"), res.blocked_reasons)

    def test_aged_workspace_hold_still_holds_workspace_writer(self) -> None:
        held = _instance_job("held", ["B"], LOCAL_HOST, prio="high")
        held["created_at"] = 0.0
        held["shards"][-1]["ready_at"] = 0.0
        local = _instance_job("local", ["B"], LOCAL_HOST)
        res = _plan([held, local], _workers([_writer(LOCAL_WORKER_NAME)]))
        self.assertEqual(res.aged_hold_for, ("held", f"B@{LOCAL_HOST}"))
        self.assertEqual(res.starts, [])
        self.assertEqual(res.blocked_reasons[("local", f"B@{LOCAL_HOST}")], "aged-hold-writes")


if __name__ == "__main__":
    unittest.main()
