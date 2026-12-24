"""The jobs a dispatcher's tick works on (`LocalStore.tick_jobs`): every running job, however many
jobs are active, and the oldest active ones. A tick once took the newest 200 active jobs: a burst
of submits pushed the older running jobs out of it, and it had their shards killed as orphans
(#5503)."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

from cluster import Cluster
from dasteam.config import QueueConfig, load_config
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

    def submit(self, job_id: str, sids: list[str]) -> None:
        shards = [{"id": sid, "cmd": [sys.executable, "-c", "pass"], "cores": 1, "mem_gib": 0.5, "expected_s": 60, "after": []}
                  for sid in sids]
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        queue_cfg=self.cfg.queue_config(QUEUE))
        self.store.submit_job(job_id=job_id, queue_name=QUEUE, who="alice", team="default", prio="medium", label=job_id,
                              manifest=with_commit(manifest, self.ws))

    def burst(self) -> None:
        for i in range(BURST):
            self.submit(f"n{i}", [f"n{i}-0"])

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

    def test_the_oldest_jobs_are_planned(self) -> None:
        self.burst()
        self.c.tick()
        started = {e["job"] for e in self.c.events("start")}
        self.assertTrue(started)
        self.assertLessEqual({f"n{i}" for i in range(5)}, started)
        self.assertFalse(started & {f"n{i}" for i in range(200, BURST)})

    def test_the_running_jobs_and_the_oldest_newest_first(self) -> None:
        for i in range(6):
            self.submit(f"n{i}", ["a"])
        self.store.update_job_state(job_id="n0", state="done")
        self.store.update_job_state(job_id="n4", state="running")
        self.assertEqual([j["id"] for j in self.store.tick_jobs(queue_name=QUEUE, limit=2)], ["n4", "n2", "n1"])
        self.assertEqual(self.store.tick_jobs(queue_name="other", limit=2), [])


if __name__ == "__main__":
    unittest.main()
