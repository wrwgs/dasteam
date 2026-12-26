# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Every step of a job, from its submission to the reading of its result, is in the queue's event log
(docs/queue.md, "The life of a job in the log")."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.platform.containment import CgroupV2Backend, PosixPgidBackend
from dasteam.platform.metrics import add_run_delay
from dasteam.queue import eventlog
from dasteam.queue.eventlog import QueueEventLog
from dasteam.queue.scheduler import Accounts, History, PlanEstimate, PlanResult, RunningShardView, WorkerView, plan
from dasteam.util import EX_BUSY
from cluster import Cluster
from test_busy import _BusyCase
from test_job_placement import commit_of

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


class _Case(_BusyCase):
    def events(self, *names: str) -> list[dict[str, Any]]:
        path = self.cfg.logs_dir / "queue-default.jsonl"
        return [e for e in map(json.loads, path.read_text().splitlines()) if e["ev"] in names]

    def cluster(self) -> Cluster:
        c = Cluster(self.store, self.cfg, Path(self.tmp.name))
        self.addCleanup(c.close)
        c.tick_workers()
        return c

    def submit_shards(self, *shards: dict[str, Any]) -> str:
        path = Path(self.tmp.name) / "m.json"
        path.write_text(json.dumps({"version": 1, "workspace": str(self.ws), "shards": [
            {"cores": 1, "expected_s": 5, "no_writes": True, **s} for s in shards]}))
        rc, out, err = self.q("submit", "--who", "Hector", "--manifest", str(path))
        self.assertEqual(rc, 0, err)
        return out.split()[0]


class TestJobEvents(_Case):
    def test_a_failed_job_from_submission_to_the_reading_of_its_mail(self) -> None:
        c = self.cluster()
        jid = self.submit_shards({"id": "a", "after": [], "cmd": [sys.executable, "-c", "raise SystemExit(3)"]},
                                 {"id": "b", "after": ["a"], "cmd": ["true"]})
        self.assertEqual(c.run(jid)[0]["state"], "failed")
        mail = self.store.check_inbox(agent="Hector", topics=["t"], session_id="h", from_listener=True)["messages"]
        self.store.check_inbox(agent="Hector", topics=["t"], session_id="h")  # nothing new: not read again

        (sub,) = self.events("submitted")
        self.assertEqual((sub["job"], sub["who"], sub["shards"], sub["builds"], sub["approval"]), (jid, "Hector", 2, 0, None))
        self.assertEqual(sorted(sub["submit"]), ["at", "commit_s", "compile_s"])
        (start,), (end,) = self.events("start"), self.events("end")
        self.assertLessEqual(sub["submit"]["at"], start["ready_at"])
        self.assertNotIn("asked_at", start)
        times = end["times"]
        self.assertLessEqual(times["dispatcher_publish_at"], times["worker_received_at"])
        self.assertLessEqual(times["receipt_at"], times["writes_back_at"])
        self.assertLessEqual(times["writes_back_at"], times["worker_read_at"])
        (prep,) = self.events("tree_preparation")
        self.assertGreater(prep["switch_s"], 0)
        self.assertGreater(prep["fetch_s"], 0)
        self.assertLessEqual(prep["switch_s"] + prep["fetch_s"] + prep.get("lock_s", 0.0), prep["duration_s"])
        (skipped,), (job_end,) = self.events("skipped"), self.events("job_end")
        self.assertEqual((skipped["job"], skipped["shards"]), (jid, ["b"]))
        self.assertEqual((job_end["job"], job_end["state"]), (jid, "failed"))
        self.assertEqual(job_end["created_at"], self.store.get_job(jid)["created_at"])
        (mailed,), (read,) = self.events("result_mailed"), self.events("result_read")
        self.assertEqual((mailed["jobs"], mailed["to"], mailed["msg"]), ([jid], ["Hector"], mail[0]["id"]))
        self.assertNotIn("held_s", mailed)
        self.assertEqual((read["who"], read["msg"], read["job"], read["listener"]), ("hector", mail[0]["id"], jid, True))
        self.assertEqual(self.events("result_held"), [])

    def test_a_held_result(self) -> None:
        c = self.cluster()
        jid = self.submit_shards({"id": "a", "after": [], "cmd": ["true"]})
        self.store.update_job_state(job_id=jid)
        with mock.patch.dict(os.environ), self.store._tx(write=True) as conn:
            conn.execute("UPDATE jobs SET notify_on = 'batch' WHERE id = ?", (jid,))
        self.assertEqual(c.run(jid)[0]["state"], "done")
        c.tick()
        (held,), (mailed,) = self.events("result_held"), self.events("result_mailed")
        self.assertEqual((held["job"], mailed["jobs"]), (jid, [jid]))
        self.assertGreaterEqual(mailed["held_s"], 0.0)
        self.assertEqual(self.events("job_end")[0]["last"], "a")

    def test_the_recipe_of_queue_run(self) -> None:
        (self.ws / "queue.toml").write_text('queue = "default"\n[nodes.n]\ncmd = ["true"]\nafter = []\noutputs = []\n'
                                            '[recipes.quick]\nnodes = ["n"]\n')
        rc, _, err = self.q("run", "quick", "--file", str(self.ws / "queue.toml"), "--who", "Hector")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.events("submitted")[0]["submit"]["recipe"], "quick")

    def test_refusal_room_mail_and_approval(self) -> None:
        self.set_busy()
        self.assertEqual(self.submit("Hector", "--label", "suite")[0], EX_BUSY)
        (refused,) = self.events("refused")
        self.assertEqual((refused["who"], refused["label"], refused["waiting"]), ("Hector", "suite", False))
        self.cluster().disp._mail_room(0.0)
        (room,) = self.events("room_mailed")
        self.assertEqual((room["who"], room["refusals"], room["to"]), ("Hector", 1, ["Hector"]))
        self.set_busy(False)
        rc, out, err = self.submit("Hector", "--prio", "high", "--reason", "blocked")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.events("submitted")[0]["approval"], "pending")
        self.store.approve_job(job_id=out.split()[0], by="Priam")
        (ap,) = self.events("approval")
        self.assertEqual((ap["job"], ap["who"], ap["by"], ap["state"]), (out.split()[0], "Hector", "Priam", "approved"))

    def test_the_store_leaves_the_rotation_to_the_dispatcher(self) -> None:
        """The store has no archive: a rotation by it would drop the previous file."""
        logs = Path(self.tmp.name) / "logs"
        with mock.patch.object(eventlog, "ROTATE_BYTES", 10):
            for _ in range(3):
                QueueEventLog(logs, "q", rotates=False).event("submitted", 1.0, job="j")
            self.assertEqual([p.name for p in logs.iterdir()], ["queue-q.jsonl"])
            QueueEventLog(logs, "q").event("tick", 1.0)
            self.assertEqual(sorted(p.name for p in logs.iterdir()), ["queue-q.jsonl", "queue-q.jsonl.1"])


class TestWaitDuringADrain(unittest.TestCase):
    """`quiet` drains for an exclusive shard, `mac` takes only `mac` shards."""

    def plan(self, *hosts: str, tree_unusable: Sequence[str] = ()) -> PlanResult:
        """`a` of `J`, which requires nothing, beside the exclusive shard of `X`, on `hosts`."""
        def job(jid: str, prio: str, pools: dict[str, int]) -> dict[str, Any]:
            spec = {"id": "a", "kind": "task", "cmd": ["run", jid], "cwd": "/w", "cores": 1, "expected_s": 60.0, "writes": [],
                    "pools": pools, "after": [], "key_exact": f"c:{jid}", "key_family": f"f:{jid}"}
            return {"id": jid, "state": "queued", "prio": prio, "who": "alice", "team": "default", "created_at": 100.0,
                    "approval": "approved", "manifest": {"workspace": "/w", "source": commit_of("/w"), "shards": [spec]},
                    "shards": [{"shard_id": "a", "state": "ready", "ready_at": 100.0}]}

        def view(jid: str, worker: str, expected_s: float) -> RunningShardView:
            return RunningShardView(job_id=jid, shard_id="r", who="bob", team="default", prio="medium", writes=[], pools={},
                                    bound_gib=1.0, mem_gib=1.0, counted_cores=1.0, started_at=190.0, expected_s=expected_s,
                                    worker=worker)
        running = [view("R1", "big", 9000.0), view("R2", "quiet", 60.0)]
        workers = [
            WorkerView(name="big", allow_exclusive=False, checkouts=True, cpu_budget=1.0, cpu_used=1.0, avail_room_gib=40.0,
                       running=running[:1]),
            WorkerView(name="mac", allow_exclusive=False, checkouts=True, cpu_budget=8.0, avail_room_gib=40.0,
                       capabilities=frozenset({"mac"}), only=frozenset({"mac"})),
            WorkerView(name="quiet", allow_exclusive=True, checkouts=True, cpu_budget=8.0, cpu_used=1.0, avail_room_gib=40.0,
                       running=running[1:])]
        jobs = [job("J", "medium", {}), job("X", "medium", {"exclusive": 1})]
        jobs[0]["tree_unusable"] = list(tree_unusable)
        res = plan(jobs=jobs, running=[r for r in running if r.worker in hosts], accounts=Accounts(),
                   history=History(), cfg=QueueConfig(), now=200.0, workers=[w for w in workers if w.name in hosts],
                   estimate=lambda cand, worker: PlanEstimate(typical_gib=1.0, bound_gib=1.0, mean_gib=None, cores=1.0,
                                                              expected_s=60.0))
        self.assertEqual((res.starts, res.draining), ([], ["quiet"]))
        return res

    def test_a_shard_placed_on_a_draining_host_names_the_drain(self) -> None:
        """`big` is busy for long, so `a` is placed on `quiet` and waits for its drain (8463): not for
        `mac`, which never takes it, nor, without `mac`, for a worker."""
        for hosts in (("big", "mac", "quiet"), ("big", "quiet")):
            with self.subTest(hosts=hosts):
                res = self.plan(*hosts)
                self.assertEqual(res.placed[("J", "a")]["host"], "quiet")
                self.assertEqual((res.blocked_reasons[("J", "a")], res.only_hosts), ("drain-for-exclusive", {}))

    def test_a_shard_no_host_may_run_does_not_name_the_drain(self) -> None:
        """The checkout of `J` could not be used on `quiet`: `a` does not wait for the drain there."""
        res = self.plan("mac", "quiet", tree_unusable=["quiet"])
        self.assertEqual(res.blocked_reasons[("J", "a")], "only:mac:mac")
        self.assertEqual(res.only_hosts, {("J", "a"): {"mac": "only:mac:mac", "quiet": "tree-unusable"}})
        self.assertEqual(self.plan("quiet", tree_unusable=["quiet"]).blocked_reasons[("J", "a")], "no-worker")


class TestStallCounters(unittest.TestCase):
    def test_memory_counters_of_a_unit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            unit = {"backend": "cgroupv2", "cgroup": td}
            be = CgroupV2Backend(Path(td).parent)
            self.assertEqual(be.unit_mem_stall(unit), {})
            (Path(td) / "memory.stat").write_text("anon 5\nworkingset_refault_file 7\npgscan_direct 9\npgscan 11\n")
            self.assertEqual(be.unit_mem_stall(unit), {"refault_pages": 7, "direct_scan_pages": 9})  # no PSI
            (Path(td) / "memory.pressure").write_text("some avg10=0.00 avg60=0.00 avg300=0.00 total=42\n"
                                                      "full avg10=0.00 avg60=0.00 avg300=0.00 total=1\n")
            self.assertEqual(be.unit_mem_stall(unit)["mem_stall_us"], 42)
        self.assertEqual(PosixPgidBackend().unit_mem_stall({}), {})

    def test_run_delay_is_per_thread_and_outlives_it(self) -> None:
        got: dict[tuple[int, str], int] = {(1 << 30, "1"): 5}
        add_run_delay(got, [1 << 30])  # no such process
        self.assertEqual(got, {(1 << 30, "1"): 5})
        if not Path("/proc/self/schedstat").exists():
            return
        proc = subprocess.Popen(["sleep", "30"])
        try:
            add_run_delay(got, [proc.pid])
            self.assertGreaterEqual(got[(proc.pid, str(proc.pid))], 0)
        finally:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    unittest.main()
