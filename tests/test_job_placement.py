"""One host per job (#2555), through the dispatcher's real ticks with a fake remote worker that
has host trees: a job is placed the first tick it may start a shard, on the host with the most
free cores less the work placed there (a tie goes to the dispatcher host), whether or not that
host admits the shard in that tick (#2583), and all its shards run there; a job
with a build outside the workspace or an exclusive shard is placed home; a test-only job may go
to the worker (in the shared workspace) unless `test_only_home`; the placement survives a
dispatcher restart; a job whose worker is lost moves home, its done builds run again there and
its done tasks stay done."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import LOCAL_HOST, Accounts, History, PlanEstimate, WorkerView, plan
from dasteam.queue.worker import WORKER_STALE_S, worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore
from dasteam.util import now_ts

QUEUE = "default"
PASS = [sys.executable, "-c", "pass"]


def _metrics(headroom_gib: float = 38.0, busy_pct: float = 5.0) -> HostMetrics:
    return HostMetrics(
        cores_total=16, cores_effective=16.0, cpu_busy_pct=busy_pct, cpu_idle_pct=100.0 - busy_pct,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=headroom_gib,
    )


class FakeTreeWorker:
    """A remote worker with host trees, driven by a script: for each shard id, one entry per
    attempt, `(ticks, receipt)`: the attempt runs (an alive unit) for `ticks` of the worker's
    ticks after the one that started it, then ends with `receipt` (None: runs until killed); a
    shard the script does not name ends after one tick. It reads the dispatcher's command and
    publishes its state as `queue worker` does."""

    def __init__(self, store: LocalStore, name: str, script: dict[str, list[tuple[int, dict | None]]] | None = None,
                 *, cpu_budget: float = 8.0, accepts: tuple[str, ...] = ("task",)) -> None:
        self.store, self.name, self.script = store, name, script or {}
        self.cpu_budget, self.accepts = cpu_budget, accepts
        self.units: dict[str, dict[str, Any]] = {}  # token -> {shard, left, receipt}
        self.receipts: dict[str, dict[str, Any]] = {}
        self.seen: set[str] = set()
        self.attempts: dict[str, int] = {}
        self.started: list[str] = []
        self.runs: list[dict[str, Any]] = []
        self.killed: list[str] = []

    def tick(self) -> None:
        cmd = self.store.get_queue_meta(QUEUE, worker_cmd_key(self.name)) or {}
        for tok in cmd.get("ack_receipts") or []:
            self.receipts.pop(tok, None)
        for tok in cmd.get("kill") or []:
            if tok in self.units:
                self.killed.append(self.units.pop(tok)["shard"])
        for tok in list(self.units):
            u = self.units[tok]
            if u["receipt"] is None:
                continue
            u["left"] -= 1
            if u["left"] <= 0:
                self.receipts[tok] = {"exit_code": 0, "wall_s": 2.0, "peak_gib": 0.1, "cpu_s": 1.0, **u["receipt"]}
                del self.units[tok]
        for tok, run in sorted((cmd.get("run") or {}).items(), key=lambda kv: kv[1]["shard_id"]):
            if tok in self.seen:
                continue
            self.seen.add(tok)
            sid = str(run["shard_id"])
            n = self.attempts.get(sid, 0)
            self.attempts[sid] = n + 1
            ticks, receipt = (self.script.get(sid) or [(1, {})] * (n + 1))[n]
            self.units[tok] = {"shard": sid, "left": ticks, "receipt": receipt}
            self.started.append(sid)
            self.runs.append(run)
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), {
            "name": self.name, "t": time.time(), "seen_cmd_t": float(cmd.get("t") or 0.0),
            "accepts": list(self.accepts), "containment": "fake", "cpu_budget": self.cpu_budget,
            "mem_avail_gib": 20.0, "avail_room_gib": 20.0, "backpressure": None, "max_starts_per_tick": 4,
            "units": {tok: {"alive": True, "mem_gib": 0.1, "cpu_s": 0.5, "ema_cores": 1.0} for tok in self.units},
            "receipts": dict(self.receipts), "host_trees": f"/trees/{self.name}", "trees": {},
        })


class _Case(unittest.TestCase):
    """A dispatcher (its host limited to `local_cores`, of 16 cores `local_busy_pct` busy beside
    the queue) and the worker mac2 (`mac2_cores`)."""

    local_cores: float | None = 2.0
    local_busy_pct = 5.0
    mac2_cores = 8.0
    headroom_gib = 38.0  # the dispatcher host's memory headroom in the next ticks

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.cfg.queues[QUEUE] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8,
                                             cpu_limit_cores=self.local_cores)
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        self.worker = FakeTreeWorker(self.store, "mac2", cpu_budget=self.mac2_cores)
        self.worker.tick()  # online, with host trees

    def tearDown(self) -> None:
        self.disp._release_lock()
        self.store.close()
        self.tmp.cleanup()

    def submit(self, job_id: str, shards: list[dict], *, cores_budget: int | None = None) -> None:
        """`cores_budget`: the submitting host's, to which the declared cores are clamped (else
        the dispatcher host's `local_cores`)."""
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        queue_cfg=self.cfg.queue_config(QUEUE), check_paths=False,
                                        cores_budget=cores_budget)
        self.store.submit_job(job_id=job_id, queue_name=QUEUE, who="Hector", team="default", prio="medium",
                              label=job_id, manifest=manifest)

    def local_settled(self, job_id: str) -> bool:
        job = self.store.get_job(job_id)
        return all(self.disp._attempt_paths(job_id, s["shard_id"], int(s["attempts"]))[2].is_file()
                   for s in job["shards"]
                   if s["state"] == "running" and not str(s.get("attempt_host") or "").startswith(REMOTE_HOST_PREFIX))

    def ticks(self, job_id: str, n: int = 40, *, worker: bool = True) -> dict:
        """Rounds of a dispatcher tick then a worker tick, each after the local shards have ended,
        until the job ends (at most `n`)."""
        for _ in range(n):
            deadline = time.time() + 30.0
            while not self.local_settled(job_id):
                self.assertLess(time.time(), deadline, "a local shard did not end")
                time.sleep(0.02)
            sample = _metrics(self.headroom_gib, self.local_busy_pct)
            with mock.patch.object(self.disp.sampler, "sample", return_value=sample):
                self.disp.tick()
            if worker:
                self.worker.tick()
            if self.store.get_job(job_id)["state"] in ("done", "failed", "cancelled"):
                break
        return self.store.get_job(job_id)

    @staticmethod
    def rows(job: dict) -> dict[str, dict]:
        return {s["shard_id"]: s for s in job["shards"]}

    def events(self, ev: str) -> list[dict]:
        return [e for e in (json.loads(ln) for ln in self.disp.events.path.read_text().splitlines()) if e["ev"] == ev]

    def on_mac2(self, row: dict) -> bool:
        return str(row.get("attempt_host") or "").startswith(f"{REMOTE_HOST_PREFIX}mac2")


BUILD_JOB = [{"id": "B", "kind": "build", "cmd": PASS, "outputs": ["out"], "cores": 1, "expected_s": 30},
             {"id": "T1", "cmd": PASS, "after": ["B"], "cores": 1, "expected_s": 30},
             {"id": "T2", "cmd": PASS, "after": ["B"], "cores": 1, "expected_s": 30}]


class TestPlacement(_Case):
    def test_every_shard_of_a_job_runs_on_its_host_in_its_tree(self) -> None:
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"]), ("done", "mac2"))
        self.assertEqual(sorted(self.worker.started), ["B", "T1", "T2"])  # the build once, on mac2
        for sid, r in self.rows(job).items():
            self.assertEqual((self.on_mac2(r), r["tree"]), (True, "host"), sid)
        # The first shard syncs the job's tree; after B finished in it, T1 and T2 use that tree
        self.assertEqual([(r["shard_id"], r["tree"], r["tree_sync"]) for r in self.worker.runs],
                         [("B", "host", True), ("T1", "host", False), ("T2", "host", False)])
        [placed] = self.events("job_placed")
        self.assertEqual((placed["job"], placed["host"], placed["core_s"]), ("j", "mac2", 90.0))
        self.assertEqual(set(placed["scores"]), {"mac2", self.cfg.queue_local_name})

    def test_a_job_with_a_build_outside_the_workspace_is_placed_home(self) -> None:
        shards = [dict(BUILD_JOB[0], outputs=[str(self.root / "target")]), *BUILD_JOB[1:]]
        self.submit("j", shards)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", LOCAL_HOST, []))
        self.assertEqual(self.events("job_placed")[0]["scores"], {self.cfg.queue_local_name: 2.0})

    def test_a_job_with_an_exclusive_shard_is_placed_home(self) -> None:
        shards = [*BUILD_JOB, {"id": "E", "cmd": PASS, "after": ["B"], "pools": {"exclusive": 1}, "expected_s": 30}]
        self.submit("j", shards)
        job = self.ticks("j")
        self.assertEqual((job["host"], self.worker.started), (LOCAL_HOST, []))

    def test_a_test_only_job_may_go_to_the_worker_in_the_shared_workspace(self) -> None:
        self.submit("j", [{"id": "t", "cmd": PASS, "cores": 1, "expected_s": 30}])
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", "mac2", ["t"]))
        self.assertEqual(self.rows(job)["t"]["tree"], "home")
        self.assertNotIn("tree", self.worker.runs[0])

    def test_with_test_only_home_a_test_only_job_is_placed_home(self) -> None:
        """A job with a build is not affected: it is placed on mac2 as before."""
        self.disp._release_lock()
        self.cfg.queues[QUEUE].test_only_home = True
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        self.submit("j", [{"id": "t", "cmd": PASS, "cores": 1, "expected_s": 30}])
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", LOCAL_HOST, []))
        self.submit("k", BUILD_JOB)
        job = self.ticks("k")
        self.assertEqual((job["state"], job["host"], sorted(self.worker.started)), ("done", "mac2", ["B", "T1", "T2"]))

    def test_the_placement_survives_a_dispatcher_restart(self) -> None:
        self.worker.script = {"B": [(1, {})], "T1": [(0, None)], "T2": [(0, None)]}
        self.submit("j", BUILD_JOB[:2])
        self.ticks("j", 4)
        self.assertEqual(self.store.get_job("j")["host"], "mac2")
        self.disp._release_lock()
        self.cfg.queues[QUEUE].cpu_limit_cores = 64.0  # now the dispatcher's host has more room
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        self.submit("k", BUILD_JOB[:1])
        self.ticks("k", 6)
        self.assertEqual(self.store.get_job("k")["host"], LOCAL_HOST)  # a new job goes to the roomier host
        self.assertEqual(self.store.get_job("j")["host"], "mac2")
        self.assertEqual(self.worker.started, ["B", "T1"])


def _pspec(sid: str) -> dict:
    return {"id": sid, "kind": "task", "cmd": ["run", sid], "cwd": "/w", "cores": 1, "expected_s": 60.0,
            "mem_gib": 1.0, "writes": [], "pools": {}, "after": [], "key_exact": f"cmd:{sid}", "key_family": f"fam:{sid}"}


def _pjob(jid: str, rows: list[dict], *, host: str | None = None, placed_core_s: float | None = None) -> dict:
    return {"id": jid, "state": "running", "prio": "medium", "who": "alice", "team": "default", "created_at": 100.0,
            "host": host, "placed_core_s": placed_core_s,
            "manifest": {"workspace": "/w", "shards": [_pspec(r["shard_id"]) for r in rows]}, "shards": rows}


class TestPlacementEstimate(unittest.TestCase):
    WORKERS = [WorkerView(name=LOCAL_HOST, accepts=frozenset({"build", "task"}), allow_exclusive=True,
                          is_local=True, cpu_budget=4.0, avail_room_gib=20.0),
               WorkerView(name="mac2", accepts=frozenset({"task"}), host_trees=True, cpu_budget=8.0,
                          avail_room_gib=20.0)]

    def place(self, jobs: list[dict], estimate: Any = None) -> dict:
        res = plan(jobs=jobs, running=[], cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=20.0,
                   accounts=Accounts(), history=History(), cfg=QueueConfig(max_starts_per_tick=8), now=200.0,
                   workers=self.WORKERS, estimate=estimate)
        return res.placements

    def test_a_job_is_placed_by_the_plans_estimate(self) -> None:
        """Q's work is weighed at its placement by the plan's estimate (a stub predictor), not by
        the history: the job_placed core-seconds are the stub's."""
        def stub(cand: Any, worker: str | None) -> PlanEstimate:
            return PlanEstimate(typical_gib=1.0, bound_gib=1.0, mean_gib=None, cores=2.0, expected_s=500.0)

        q = _pjob("Q", [{"shard_id": "q1", "state": "ready", "ready_at": 100.0},
                        {"shard_id": "q2", "state": "pending"}])
        self.assertEqual(self.place([q])["Q"]["core_s"], 120.0)  # the history's default: 2 x 60 s x 1 core
        self.assertEqual(self.place([q], stub)["Q"]["core_s"], 2000.0)  # the stub's: 2 x 500 s x 2 cores

    def test_pinned_work_is_the_placed_work_less_the_started_shards_estimates(self) -> None:
        """P is placed on mac2 with 6000 core-s; p1 (start estimate 1000) is done, p2 (2000) runs,
        p3 was started (900) and requeued (`pending` again), p4 waits: mac2's pinned work is
        6000 - 3000 = 3000, so
        Q goes home (4 against 8 - 3000/600). No estimate is asked for P's shards."""
        p = _pjob("P", [{"shard_id": "p1", "state": "done", "start_core_s": 1000.0},
                        {"shard_id": "p2", "state": "running", "start_core_s": 2000.0},
                        {"shard_id": "p3", "state": "pending", "start_core_s": 900.0},
                        {"shard_id": "p4", "state": "pending"}], host="mac2", placed_core_s=6000.0)
        q = _pjob("Q", [{"shard_id": "q1", "state": "ready", "ready_at": 100.0}])
        asked: list[str] = []

        def counting(cand: Any, worker: str | None) -> PlanEstimate:
            asked.append(cand.job_id)
            return PlanEstimate(typical_gib=1.0, bound_gib=1.0, mean_gib=None, cores=1.0, expected_s=60.0)

        placed = self.place([p, q], counting)
        self.assertEqual(placed["Q"]["scores"], {LOCAL_HOST: 4.0, "mac2": 3.0})
        self.assertEqual(placed["Q"]["host"], LOCAL_HOST)
        self.assertNotIn("P", asked)  # the pinned work asks no estimate; Q's candidate and placement do
        self.assertIn("Q", asked)


class TestTie(_Case):
    local_cores = 8.0
    mac2_cores = 8.0

    def test_a_tie_goes_to_the_dispatcher_host(self) -> None:
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", LOCAL_HOST, []))
        [placed] = self.events("job_placed")
        self.assertEqual(placed["scores"], {"mac2": 8.0, self.cfg.queue_local_name: 8.0})

    def test_a_tie_goes_home_even_when_home_admits_nothing_yet(self) -> None:
        """Both hosts have 8 free cores; the dispatcher host has 0.6 GiB of memory room (less than
        the 1 GiB an empty host needs), so it admits no shard this tick, while mac2 would. The tie
        still goes home, where B waits on memory; once room frees there, the job runs home."""
        self.headroom_gib = 1.6
        self.submit("j", BUILD_JOB)
        job = self.ticks("j", 1)
        self.assertEqual((job["host"], self.rows(job)["B"]["state"], self.rows(job)["B"]["blocked_why"]),
                         (LOCAL_HOST, "ready", "mem"))
        [placed] = self.events("job_placed")
        self.assertEqual((placed["host"], placed["scores"]),
                         (self.cfg.queue_local_name, {"mac2": 8.0, self.cfg.queue_local_name: 8.0}))
        self.headroom_gib = 38.0
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", LOCAL_HOST, []))


class TestBestScoreWaits(_Case):
    """The job of #48618 (1214-212615-b4d9): its host by score has fewer free cores than its first
    shard needs; the dispatcher host, empty, would admit it now. The dispatcher host has 2 free
    cores (14 of its 16 busy beside the queue; no core limit, so shards are submitted from a
    host of 16 cores); filler F (3 cores) runs on mac2 for three of mac2's ticks, which leaves
    mac2 5 free cores."""

    local_cores = None
    local_busy_pct = 87.5

    def start_filler(self) -> None:
        self.worker.script = {"F": [(3, {})]}
        self.submit("f", [{"id": "F", "cmd": PASS, "cores": 3, "expected_s": 30}], cores_budget=16)
        f = self.ticks("f", 1)
        self.assertEqual((f["host"], self.rows(f)["F"]["state"], self.worker.started), ("mac2", "running", ["F"]))

    def place_waiting(self, cores: int) -> None:
        """J, a build of `cores` cores and two tasks after it, is placed on mac2 and B waits there
        on CPU; when F has ended, B starts on mac2, and the whole job runs there."""
        self.submit("j", [dict(BUILD_JOB[0], cores=cores), *BUILD_JOB[1:]], cores_budget=16)
        job = self.ticks("j", 1)
        self.assertEqual((job["host"], self.rows(job)["B"]["state"], self.rows(job)["B"]["blocked_why"]),
                         ("mac2", "ready", "cpu"))
        placed = self.events("job_placed")[-1]
        self.assertEqual((placed["job"], placed["host"], placed["scores"]),
                         ("j", "mac2", {"mac2": 5.0, self.cfg.queue_local_name: 2.0}))
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"]), ("done", "mac2"))
        self.assertEqual(self.worker.started, ["F", "B", "T1", "T2"])
        for sid, r in self.rows(job).items():
            self.assertTrue(self.on_mac2(r), sid)
        # B starts in the tick that sees F end (or later), not before
        b_start = next(e for e in self.events("start") if e.get("shard") == "B")
        self.assertGreaterEqual(b_start["t"], next(e for e in self.events("end") if e.get("shard") == "F")["t"])

    def test_the_best_score_host_takes_the_job_and_starts_it_when_room_frees(self) -> None:
        """B needs 6 cores: more than mac2's 5 free, within its budget of 8."""
        self.start_filler()
        self.place_waiting(6)

    def test_a_job_placed_on_a_worker_that_goes_away_before_any_start_moves_home(self) -> None:
        """J is placed on mac2 and B waits there; then mac2 goes away (its state ages past the
        stale limit) before anything of J has started. The next tick moves J home by the lost-host
        rule (`job_moved`, nothing to rebuild), and the whole job runs here."""
        self.start_filler()
        self.submit("j", [dict(BUILD_JOB[0], cores=6), *BUILD_JOB[1:]], cores_budget=16)
        job = self.ticks("j", 1)
        self.assertEqual((job["host"], self.rows(job)["B"]["state"]), ("mac2", "ready"))
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                         (now_ts() - (WORKER_STALE_S + 10.0), QUEUE, worker_state_key("mac2")))
        job = self.ticks("j", worker=False)
        self.assertEqual((job["state"], job["host"]), ("done", LOCAL_HOST))
        for sid, r in self.rows(job).items():
            self.assertEqual((self.on_mac2(r), r["tree"], r["attempts"]), (False, "home", 1), sid)
        self.assertEqual(self.worker.started, ["F"])
        [moved] = [e for e in self.events("job_moved") if e["job"] == "j"]  # the filler's job moves too
        self.assertEqual((moved["host_from"], moved["host"], moved["why"], moved["rebuilt"]),
                         ("mac2", self.cfg.queue_local_name, "worker offline", []))

    def test_a_need_above_the_hosts_whole_budget_still_starts_there(self) -> None:
        """B needs 12 cores, more than mac2's whole budget of 8: it starts on mac2 once nothing
        runs there, as admission admits any need on an empty host."""
        self.start_filler()
        self.place_waiting(12)


class TestLostWorker(_Case):
    def test_a_job_moves_home_when_its_worker_is_lost(self) -> None:
        """B and T1 are done on mac2, T2 runs there when mac2 goes away: the job moves home, B runs
        again here, T1 stays done, T2 (idempotent) runs again here after B."""
        shards = [BUILD_JOB[0], BUILD_JOB[1], dict(BUILD_JOB[2], after=["T1"], idempotent=True)]
        self.worker.script = {"T2": [(0, None)]}
        self.submit("j", shards)
        self.ticks("j", 8)
        rows = self.rows(self.store.get_job("j"))
        self.assertEqual({s: rows[s]["state"] for s in rows}, {"B": "done", "T1": "done", "T2": "running"})
        # mac2 goes away: no more ticks, and its state ages past the stale limit
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                         (now_ts() - (WORKER_STALE_S + 10.0), QUEUE, worker_state_key("mac2")))
        lost = self.disp._lost_since
        for _ in range(3):  # the lost-shard grace runs out (simulated)
            for key in list(lost):
                lost[key] = now_ts() - 6.0
            self.ticks("j", 1, worker=False)
        job = self.ticks("j", worker=False)
        rows = self.rows(job)
        self.assertEqual((job["state"], job["host"]), ("done", LOCAL_HOST))
        self.assertTrue(self.on_mac2(rows["T1"]))  # done on mac2, kept
        for sid in ("B", "T2"):
            self.assertFalse(self.on_mac2(rows[sid]), sid)
            self.assertEqual((rows[sid]["state"], rows[sid]["tree"]), ("done", "home"), sid)
        self.assertEqual(rows["B"]["attempts"], 2)
        [moved] = self.events("job_moved")
        self.assertEqual((moved["host_from"], moved["host"], moved["why"], moved["rebuilt"]),
                         ("mac2", self.cfg.queue_local_name, "worker offline", ["B"]))


if __name__ == "__main__":
    unittest.main()
