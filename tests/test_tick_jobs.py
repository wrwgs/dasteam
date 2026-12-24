# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The jobs a dispatcher's tick works on (`LocalStore.tick_jobs`): every running job, however many
jobs are active, every job to cancel, and the first active ones by class, then age. A tick once took the newest 200 active jobs: a burst
of submits pushed the older running jobs out of it, and it had their shards killed as orphans
(#5503)."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cluster import Cluster
from dasteam.config import QueueConfig, load_config
from dasteam.queue import cli as queue_cli
from dasteam.queue.dispatcher import RESULT_BATCH_S
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import worker_cmd_key
from dasteam.store.db import LocalStore
from test_job_placement import QUEUE, FakeTreeWorker, with_commit

SERVERS = ("s0", "s1", "s2", "s3")
RUNNING = [f"r{j}" for j in range(4)]  # the jobs that run when the burst arrives, six shards each
BURST = 205


class TestTickJobs(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.cfg.queues[QUEUE] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.c = Cluster(self.store, self.cfg, self.root, queue_name=QUEUE, lock=False, coordinator=False)
        self.addCleanup(self.c.close)
        script = {f"{j}-{i}": [(1, None)] for j in RUNNING for i in range(6)}  # until killed
        self.servers = [FakeTreeWorker(self.store, name, script, cpu_budget=16.0, avail_room_gib=64.0) for name in SERVERS]
        for s in self.servers:
            s.tick()

    def submit(self, job_id: str, sids: list[str], prio: str = "medium", approval: str | None = None,
               **job: str) -> None:
        shards = [{"id": sid, "cmd": [sys.executable, "-c", "pass"], "cores": 1, "mem_gib": 0.5, "expected_s": 60, "after": []}
                  for sid in sids]
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        queue_cfg=self.cfg.queue_config(QUEUE))
        self.store.submit_job(job_id=job_id, queue_name=QUEUE, team="default", prio=prio, label=job_id,
                              manifest=with_commit(manifest, self.ws), approval=approval, **{"who": "alice", **job})

    def burst(self, prio: str = "medium") -> None:
        for i in range(BURST):
            self.submit(f"n{i}", [f"n{i}-0"], prio)

    def round(self) -> None:
        self.c.tick()
        for s in self.servers:
            s.tick()

    def run_24(self) -> None:
        """24 shards of the four jobs run."""
        for j in RUNNING:
            self.submit(j, [f"{j}-{i}" for i in range(6)])
        for _ in range(10):
            self.round()
            if sum(len(s.units) for s in self.servers) == 24:
                break
        self.c.tick()  # and the dispatcher has seen them
        self.assertEqual(sum(len(s.units) for s in self.servers), 24)

    def kills(self) -> set[str]:
        """The tokens the last commands tell the servers to kill."""
        return {tok for s in self.servers
                for tok in (self.store.get_queue_meta(QUEUE, worker_cmd_key(s.name)) or {}).get("kill") or []}

    def tokens(self, job_id: str) -> set[str]:
        return {tok for s in self.servers for tok, u in s.units.items() if u["shard"].startswith(f"{job_id}-")}

    def test_a_burst_of_jobs_leaves_the_running_shards_alone(self) -> None:
        self.run_24()
        self.burst()
        self.c.tick()
        self.assertEqual(self.kills(), set())
        for _ in range(3):
            for s in self.servers:
                s.tick()
            self.c.tick()
        self.assertEqual([s.killed for s in self.servers], [[], [], [], []])
        rows = [sh for j in RUNNING for sh in self.store.get_job(j)["shards"]]
        self.assertEqual([(sh["state"], sh["attempts"]) for sh in rows], [("running", 1)] * 24)

    def test_the_receipt_of_an_old_job_is_recorded_in_a_burst(self) -> None:
        self.run_24()
        self.burst()
        server = next(s for s in self.servers if self.tokens("r0") & set(s.units))
        unit = next(u for u in server.units.values() if u["shard"].startswith("r0-"))
        unit.update(left=1, receipt={})
        server.tick()
        self.c.tick()
        row = next(sh for sh in self.store.get_job("r0")["shards"] if sh["shard_id"] == unit["shard"])
        self.assertEqual((row["state"], row["exit_code"]), ("done", 0))

    def test_the_units_of_an_ended_job_and_of_no_job_are_killed_in_a_burst(self) -> None:
        self.run_24()
        self.burst()
        ended = self.tokens("r1")
        self.assertEqual(len(ended), 6)
        self.store.update_job_state(job_id="r1", state="cancelled")
        self.servers[0].units["stray"] = {"shard": "gone-0", "left": 1, "receipt": None}
        self.servers[0].tick()
        self.c.tick()
        self.assertEqual(self.kills(), ended | {"stray"})

    def started(self) -> set[str]:
        return {e["job"] for e in self.c.events("start")}

    def test_the_oldest_jobs_of_a_class_are_planned(self) -> None:
        self.burst()
        self.c.tick()
        self.assertTrue(self.started())
        self.assertLessEqual({f"n{i}" for i in range(5)}, self.started())
        self.assertFalse(self.started() & {f"n{i}" for i in range(200, BURST)})

    def new_job_in_burst(self, burst: str, prio: str) -> None:
        """A new job of class `prio` starts in the first tick after a burst of class `burst`."""
        self.burst(burst)
        self.submit("new", ["new-0"], prio)
        self.c.tick()
        self.assertIn("new", self.started())

    def test_a_new_high_job_is_planned_before_a_burst_of_medium(self) -> None:
        self.new_job_in_burst("medium", "high")

    def test_a_new_medium_job_is_planned_before_a_burst_of_low(self) -> None:
        self.new_job_in_burst("low", "medium")

    def test_a_cancel_beyond_the_planned_jobs_ends_in_the_tick(self) -> None:
        self.burst()
        self.submit("part", ["part-0", "part-1"])
        self.store.request_cancel(f"n{BURST - 1}")
        self.store.request_cancel("part", "part-0")
        self.c.tick()
        self.assertEqual(self.store.get_job(f"n{BURST - 1}")["state"], "cancelled")
        part = self.store.get_job("part")
        self.assertEqual((part["state"], [sh["state"] for sh in part["shards"]]), ("queued", ["cancelled", "ready"]))
        # Done with its cancel, it waits its turn again.
        self.assertNotIn("part", [j["id"] for j in self.store.tick_jobs(queue_name=QUEUE, limit=200)])

    def test_the_predictor_lists_the_running_shards_in_a_burst(self) -> None:
        self.run_24()
        self.burst()
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli.run_cli(["--home", str(self.cfg.home), "--queue", QUEUE, "predictor", "--json"]), 0)
        got = {(r["job"], r["shard"]) for r in json.loads(out.getvalue())["running"]}
        self.assertEqual(got, {(j, f"{j}-{i}") for j in RUNNING for i in range(6)})

    def hold_a_result_in_a_burst(self) -> None:
        """Bob's job `first` succeeds while his job `last` waits behind a burst of alice's."""
        self.store.join_session(session_id="b", agent="Bob", topics=["team-t"], create_topics=True)
        mail = {"who": "Bob", "notify_to": "Bob", "notify_topic": "team-t", "notify_on": "batch"}
        self.submit("first", ["first-0"], **mail)
        self.burst()
        self.submit("last", ["last-0"], **mail)
        self.assertNotIn("last", [j["id"] for j in self.store.tick_jobs(queue_name=QUEUE, limit=200)])
        self.store.update_job_state(job_id="first", state="running", shards=[{"shard_id": "first-0", "state": "done"}])
        self.c.tick()
        self.assertEqual(self.store.get_job("first")["state"], "done")

    def bobs_mail(self) -> list[str]:
        return [m["subject"] for m in self.store.check_inbox(agent="Bob", topics=["team-t"])["messages"]]

    def test_a_result_is_held_while_a_job_of_its_submitter_waits_beyond_the_planned_jobs(self) -> None:
        self.hold_a_result_in_a_burst()
        self.assertEqual(self.bobs_mail(), [])
        self.c.tick()
        self.assertEqual(self.bobs_mail(), [])
        # Alice's jobs hold nothing of Bob's: his last job ends, and his result comes.
        self.store.request_cancel("last")
        self.c.tick()
        self.assertEqual(self.store.get_job("last")["state"], "cancelled")
        self.assertIn("[queue done] first first (1/1)", self.bobs_mail())
        self.assertEqual(self.store.held_queue_results(queue_name=QUEUE), [])

    def test_a_held_result_comes_when_it_is_old_though_a_job_waits_beyond_the_planned_jobs(self) -> None:
        self.hold_a_result_in_a_burst()
        [held] = self.store.held_queue_results(queue_name=QUEUE)
        self.c.disp._flush_held_results(held["held_at"] + RESULT_BATCH_S - 1)
        self.assertEqual(self.bobs_mail(), [])
        self.c.disp._flush_held_results(held["held_at"] + RESULT_BATCH_S)
        self.assertEqual(self.bobs_mail(), ["[queue done] first first (1/1)"])

    def test_a_store_without_who_active_holds_a_result_until_it_is_old(self) -> None:
        self.hold_a_result_in_a_burst()
        [held] = self.store.held_queue_results(queue_name=QUEUE)
        older = [{k: v for k, v in held.items() if k != "who_active"}]
        with mock.patch.object(self.c.disp.store, "held_queue_results", return_value=older):
            self.c.disp._flush_held_results(held["held_at"] + RESULT_BATCH_S - 1)
            self.assertEqual(self.bobs_mail(), [])
            self.c.disp._flush_held_results(held["held_at"] + RESULT_BATCH_S)
        self.assertEqual(self.bobs_mail(), ["[queue done] first first (1/1)"])

    def test_which_jobs_newest_first(self) -> None:
        for i, (prio, approval) in enumerate([("medium", None), ("low", None), ("medium", None), ("low", None),
                                              ("high", "pending"), ("low", None), ("medium", None), ("high", "approved")]):
            self.submit(f"n{i}", ["a"], prio, approval)
        self.store.update_job_state(job_id="n0", state="done")
        self.store.update_job_state(job_id="n1", state="running")
        self.store.request_cancel("n5")

        def ids(limit: int, queue: str = QUEUE) -> list[str]:
            return [j["id"] for j in self.store.tick_jobs(queue_name=queue, limit=limit)]

        # The running one, the one to cancel, and by class, then age: n7; n2, n4 (unapproved), n6; n1, n3, n5.
        self.assertEqual(ids(0), ["n5", "n1"])
        self.assertEqual(ids(1), ["n7", "n5", "n1"])
        self.assertEqual(ids(3), ["n7", "n5", "n4", "n2", "n1"])
        self.assertEqual(ids(5), ["n7", "n6", "n5", "n4", "n2", "n1"])
        self.assertEqual(ids(6), ["n7", "n6", "n5", "n4", "n3", "n2", "n1"])
        self.assertEqual(ids(9, "other"), [])


if __name__ == "__main__":
    unittest.main()
