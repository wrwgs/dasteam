"""One host per job (#2555), bound late (#2646), through the dispatcher's real ticks with a fake
remote worker that has host trees: a job is bound to a host when its first shard starts, on the
host of its earliest predicted finish (when the host has room for its first shard, by the
predicted remaining time of the work there, plus its predicted duration there; a tie goes to the
dispatcher host), and all its shards run there; until then it waits unbound and is weighed again
each tick. A job with a build outside the workspace or an exclusive shard is bound home; a
job that names no build may go to the worker (in the shared workspace); the binding
survives a dispatcher restart; a job whose worker is lost moves home, its done builds run again
there and its done tasks stay done."""

from __future__ import annotations

import contextlib
import dataclasses
import io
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
from dasteam.queue.scheduler import (
    LOCAL_HOST,
    Accounts,
    CandidateShard,
    History,
    PlanEstimate,
    RunningShardView,
    WorkerView,
    default_plan_estimate,
    plan,
)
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
            "receipts": dict(self.receipts), "host_trees": f"/trees/{self.name}", "tree_file_limit": True, "trees": {},
        })


def _scaled_estimates(factors: dict[str, float]) -> Any:
    """A stand-in for `Dispatcher._plan_estimator`: the default's estimate with the declared cores
    (the default's for a command without history is 2), and its expected seconds scaled by
    `factors["mac2"]` on mac2 and by `factors["home"]` on the dispatcher host."""
    def make(self: Dispatcher, pred: Any, src: str, history: History, attempts: Any, stats: Any) -> Any:
        def est(cand: CandidateShard, worker: str | None) -> PlanEstimate:
            d = default_plan_estimate(history, cand.spec)
            return dataclasses.replace(d, cores=float(cand.spec["cores"]),
                                       expected_s=d.expected_s * factors["mac2" if worker == "mac2" else "home"])
        return est
    return make


class _Case(unittest.TestCase):
    """A dispatcher (its host limited to `local_cores`, of 16 cores `local_busy_pct` busy beside
    the queue) and the worker mac2 (`mac2_cores`); shards are estimated with their declared cores,
    slower or faster per host by `factors` (`_scaled_estimates`)."""

    local_cores: float | None = 1.0
    local_busy_pct = 5.0
    mac2_cores = 8.0
    headroom_gib = 38.0  # the dispatcher host's memory headroom in the next ticks
    factors: dict[str, float] = {"home": 1.0, "mac2": 1.0}

    def setUp(self) -> None:
        patcher = mock.patch.object(Dispatcher, "_plan_estimator", _scaled_estimates(self.factors))
        patcher.start()
        self.addCleanup(patcher.stop)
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
        qcfg = self.cfg.queue_config(QUEUE)
        if cores_budget is not None:
            qcfg = dataclasses.replace(qcfg, cpu_limit_cores=None)
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        queue_cfg=qcfg, check_paths=False, cores_budget=cores_budget)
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

    def rounds(self, n: int = 1, *, worker: bool = True) -> None:
        """`n` rounds of a dispatcher tick then a worker tick, not waiting for local shards."""
        for _ in range(n):
            with mock.patch.object(self.disp.sampler, "sample",
                                   return_value=_metrics(self.headroom_gib, self.local_busy_pct)):
                self.disp.tick()
            if worker:
                self.worker.tick()

    def until(self, done: Any, n: int = 60, *, worker: bool = True) -> None:
        """Rounds until `done()` holds (at most `n`)."""
        for _ in range(n):
            if done():
                return
            time.sleep(0.05)  # local shards end
            self.rounds(worker=worker)
        self.assertTrue(done(), "not reached")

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
    """The dispatcher host has 1 core, mac2 8: a job of width 2 finishes sooner on mac2."""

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
        # On mac2 the critical path (B, then T1 beside T2: 60 s); here the work over 1 core (90 s)
        [placed] = self.events("job_placed")
        self.assertEqual((placed["job"], placed["host"], placed["wait_s"], placed["run_s"], placed["finish_s"]),
                         ("j", "mac2", 0.0, 60.0, {"mac2": 60.0, self.cfg.queue_local_name: 90.0}))

    def test_a_job_with_a_build_outside_the_workspace_is_placed_home(self) -> None:
        shards = [dict(BUILD_JOB[0], outputs=[str(self.root / "target")]), *BUILD_JOB[1:]]
        self.submit("j", shards)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", LOCAL_HOST, []))
        self.assertEqual(self.events("job_placed")[0]["finish_s"], {self.cfg.queue_local_name: 90.0})

    def test_a_job_with_an_exclusive_shard_is_placed_home(self) -> None:
        shards = [*BUILD_JOB, {"id": "E", "cmd": PASS, "after": ["B"], "pools": {"exclusive": 1}, "expected_s": 30}]
        self.submit("j", shards)
        job = self.ticks("j")
        self.assertEqual((job["host"], self.worker.started), (LOCAL_HOST, []))

    def test_a_job_that_names_no_build_may_go_to_the_worker_in_the_shared_workspace(self) -> None:
        self.submit("j", NO_BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], sorted(self.worker.started)), ("done", "mac2", ["t1", "t2"]))
        self.assertEqual({r["tree"] for r in self.rows(job).values()}, {"home"})
        self.assertNotIn("tree", self.worker.runs[0])

    def test_the_binding_survives_a_dispatcher_restart(self) -> None:
        self.worker.script = {"B": [(1, {})], "T1": [(0, None)], "T2": [(0, None)]}
        self.submit("j", BUILD_JOB)
        self.ticks("j", 4)
        self.assertEqual(self.store.get_job("j")["host"], "mac2")
        self.disp._release_lock()
        self.cfg.queues[QUEUE].cpu_limit_cores = 64.0  # now the dispatcher's host has more room
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        self.submit("k", BUILD_JOB[:1])
        self.ticks("k", 6)
        self.assertEqual(self.store.get_job("k")["host"], LOCAL_HOST)  # a tie: home
        self.assertEqual(self.store.get_job("j")["host"], "mac2")
        self.assertEqual(self.worker.started, ["B", "T1", "T2"])

    def test_a_started_job_never_moves(self) -> None:
        """T1 and T2 (8 cores each) wait for each other on mac2, while the dispatcher host is
        empty (an empty host admits any need): T2 still runs on mac2."""
        self.worker.script = {"T1": [(3, {})]}
        shards = [BUILD_JOB[0], *(dict(t, cores=8) for t in BUILD_JOB[1:])]
        self.submit("j", shards, cores_budget=16)
        waited = False
        for _ in range(40):
            job = self.ticks("j", 1)
            t2 = self.rows(job)["T2"]
            waited = waited or (t2["state"], t2["blocked_why"]) == ("ready", "cpu")
            if job["state"] == "done":
                break
        self.assertEqual((job["state"], job["host"], waited), ("done", "mac2", True))
        self.assertEqual(sorted(self.worker.started), ["B", "T1", "T2"])


NO_BUILD_JOB = [{"id": "t1", "cmd": PASS, "cores": 1, "expected_s": 30, "after": []},
                {"id": "t2", "cmd": PASS, "cores": 1, "expected_s": 30, "after": []}]


def _pspec(sid: str, after: list[str] | None = None) -> dict:
    return {"id": sid, "kind": "task", "cmd": ["run", sid], "cwd": "/w", "cores": 1, "expected_s": 60.0,
            "mem_gib": 1.0, "writes": [], "pools": {}, "after": after or [], "key_exact": f"cmd:{sid}",
            "key_family": f"fam:{sid}"}


def _pjob(jid: str, rows: list[dict], *, host: str | None = None, after: dict[str, list[str]] | None = None) -> dict:
    return {"id": jid, "state": "running", "prio": "medium", "who": "alice", "team": "default", "created_at": 100.0,
            "host": host,
            "manifest": {"workspace": "/w", "shards": [_pspec(r["shard_id"], (after or {}).get(r["shard_id"]))
                                                       for r in rows]},
            "shards": rows}


class TestPredictedDuration(unittest.TestCase):
    """`plan()` alone, both hosts empty: a job's predicted duration on a host is the longer of its
    critical path and its work over the host's budget, by the plan's estimate there."""

    Q = _pjob("Q", [{"shard_id": "q1", "state": "ready", "ready_at": 100.0},
                    {"shard_id": "q2", "state": "pending"}, {"shard_id": "q3", "state": "pending"}],
              after={"q2": ["q1"], "q3": ["q1"]})

    def place(self, jobs: list[dict], local_cores: float, mac2_factor: float = 1.0) -> dict:
        asked: list[tuple[str, str | None]] = []

        def stub(cand: Any, worker: str | None) -> PlanEstimate:
            asked.append((cand.job_id, worker))
            return PlanEstimate(typical_gib=1.0, bound_gib=1.0, mean_gib=None, cores=1.0,
                                expected_s=100.0 * (mac2_factor if worker == "mac2" else 1.0))

        workers = [WorkerView(name=LOCAL_HOST, accepts=frozenset({"build", "task"}), allow_exclusive=True,
                              is_local=True, cpu_budget=local_cores, avail_room_gib=20.0),
                   WorkerView(name="mac2", accepts=frozenset({"task"}), host_trees=True, cpu_budget=8.0,
                              avail_room_gib=20.0)]
        res = plan(jobs=jobs, running=[], cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=20.0,
                   accounts=Accounts(), history=History(), cfg=QueueConfig(max_starts_per_tick=8), now=200.0,
                   workers=workers, estimate=stub)
        self.asked = asked
        return res.placements

    def test_the_critical_path_on_a_wide_host(self) -> None:
        """q1, then q2 beside q3: 200 s on both hosts (300 core-s over 4 cores is less): a tie, home."""
        placed = self.place([self.Q], 4.0)["Q"]
        self.assertEqual((placed["host"], placed["run_s"], placed["finish_s"]),
                         (LOCAL_HOST, 200.0, {LOCAL_HOST: 200.0, "mac2": 200.0}))

    def test_the_work_over_the_budget_on_a_narrow_host(self) -> None:
        """Over 1 core the work takes 300 s: mac2 (200 s) finishes sooner; twice slower there
        (400 s), it loses."""
        self.assertEqual(self.place([self.Q], 1.0)["Q"]["finish_s"], {LOCAL_HOST: 300.0, "mac2": 200.0})
        self.assertEqual(self.place([self.Q], 1.0)["Q"]["host"], "mac2")
        self.assertEqual(self.place([self.Q], 1.0, 2.0)["Q"]["host"], LOCAL_HOST)

    def test_a_bound_job_is_weighed_on_its_host_only(self) -> None:
        """P, bound to mac2, is not weighed for binding, but its work not started counts on mac2: it
        asks its estimates there only; Q asks one per shard and host."""
        p = _pjob("P", [{"shard_id": "p1", "state": "running"}, {"shard_id": "p2", "state": "pending"}],
                  host="mac2", after={"p2": ["p1"]})
        placed = self.place([p, self.Q], 4.0)
        self.assertEqual(set(placed), {"Q"})
        self.assertEqual(sorted(set(self.asked)), [("P", "mac2"), ("Q", LOCAL_HOST), ("Q", "mac2")])


class TestBackpressure(unittest.TestCase):
    """`plan()` alone. The dispatcher host (4 cores) runs p1 of P, bound there, whose p2 (4 cores,
    600 s) waits for it: 3 cores are free now, but the host is taken for 600 s. Q (2 cores, 60 s)
    is new. mac2 (8 cores) is under backpressure."""

    @staticmethod
    def spec(sid: str, cores: int, expected_s: float, after: list[str] | None = None) -> dict:
        return dict(_pspec(sid, after), cores=cores, expected_s=expected_s)

    def plan(self, mac2_backpressure: str, mac2_running: list[RunningShardView]) -> Any:
        p = {"id": "P", "state": "running", "prio": "medium", "who": "alice", "team": "default", "created_at": 100.0,
             "host": LOCAL_HOST, "manifest": {"workspace": "/w", "shards": [
                 self.spec("p1", 1, 600.0), self.spec("p2", 4, 600.0, ["p1"])]},
             "shards": [{"shard_id": "p1", "state": "running"}, {"shard_id": "p2", "state": "pending"}]}
        q = {"id": "Q", "state": "queued", "prio": "medium", "who": "alice", "team": "default", "created_at": 150.0,
             "host": None, "manifest": {"workspace": "/w", "shards": [self.spec("q1", 2, 60.0)]},
             "shards": [{"shard_id": "q1", "state": "ready", "ready_at": 150.0}]}
        p1 = RunningShardView(job_id="P", shard_id="p1", who="alice", team="default", prio="medium", writes=[],
                              pools={}, bound_gib=1.0, mem_gib=0.5, counted_cores=1.0, started_at=200.0,
                              expected_s=600.0)
        workers = [WorkerView(name=LOCAL_HOST, accepts=frozenset({"build", "task"}), allow_exclusive=True,
                              is_local=True, cpu_budget=4.0, cpu_used=1.0, avail_room_gib=20.0, running=[p1]),
                   WorkerView(name="mac2", accepts=frozenset({"task"}), host_trees=True, cpu_budget=8.0,
                              cpu_used=sum(r.counted_cores for r in mac2_running), avail_room_gib=20.0,
                              running=mac2_running, backpressure=mac2_backpressure)]
        return plan(jobs=[p, q], running=[p1, *mac2_running], cores_effective=16.0, outside_busy_cores=0.0,
                    mem_headroom_gib=20.0, accounts=Accounts(), history=History(),
                    cfg=QueueConfig(max_starts_per_tick=8), now=200.0, workers=workers)

    def test_a_throttled_host_is_chosen_when_its_load_ends_soon(self) -> None:
        """mac2 is throttled (CPU) by F, 8 cores ending in 20 s: Q's finish there (20 + 60 s) is
        sooner than here (after P's 600 s), so Q waits for mac2 rather than start here now."""
        f = RunningShardView(job_id="F", shard_id="f", who="bob", team="default", prio="medium", writes=[], pools={},
                             bound_gib=1.0, mem_gib=0.5, counted_cores=8.0, started_at=190.0, expected_s=30.0,
                             worker="mac2")
        res = self.plan("cpu_throttled", [f])
        self.assertEqual(res.starts, [])
        self.assertEqual(res.blocked_reasons[("Q", "q1")], "cpu_throttled")

    def test_a_host_under_pressure_from_outside_the_queue_is_never_chosen(self) -> None:
        """mac2 reclaims memory with nothing of the queue running there: no end of work there says
        when it admits again, so Q starts here now."""
        res = self.plan("reclaim", [])
        self.assertEqual([(c.job_id, c.worker) for c in res.starts], [("Q", LOCAL_HOST)])


class TestReservations(unittest.TestCase):
    """`plan()` alone, at 200 s. A job weighed onto a host holds its width there from its predicted
    start to its predicted finish, not from now; and its predicted start follows admission's
    writes rule: not before every running shard, on any host, whose writes overlap its first
    shard's has ended. The dispatcher host (16 cores) runs R, 8 cores until 790 s (590 s from
    now); mod (16 cores) is idle unless a test fills it."""

    NOW = 200.0

    @staticmethod
    def job(jid: str, ready_at: float, shards: list[dict], *, who: str = "alice", state: str = "queued",
            host: str | None = None) -> dict:
        rows = [{"shard_id": s["id"], "state": "running"} if state == "running" else
                ({"shard_id": s["id"], "state": "ready", "ready_at": ready_at} if not s["after"] else
                 {"shard_id": s["id"], "state": "pending"}) for s in shards]
        return {"id": jid, "state": state, "prio": "medium", "who": who, "team": "default", "created_at": ready_at,
                "host": host, "manifest": {"workspace": "/w", "shards": shards}, "shards": rows}

    @staticmethod
    def spec(sid: str, cores: int, expected_s: float, writes: list[str] | None = None,
             after: list[str] | None = None) -> dict:
        return dict(_pspec(sid, after), cores=cores, expected_s=expected_s, writes=writes or [])

    def plan(self, jobs: list[dict], r_writes: list[str], *, mod_factor: float = 1.0, mod: bool = True) -> Any:
        """Plan `jobs` beside R (writing `r_writes`), with mod online when `mod`; a shard runs
        `mod_factor` times its expected time on mod and twice it on the dispatcher host when
        `mod_factor` is below 1."""
        r = self.job("R", 90.0, [self.spec("r0", 8, 600.0, r_writes)], who="carol", state="running", host=LOCAL_HOST)
        r0 = RunningShardView(job_id="R", shard_id="r0", who="carol", team="default", prio="medium", writes=r_writes,
                              pools={}, bound_gib=1.0, mem_gib=0.5, counted_cores=8.0, started_at=190.0,
                              expected_s=600.0)
        self.assertEqual(r0.remaining_s(self.NOW), 590.0)

        def stub(c: Any, worker: str | None) -> PlanEstimate:
            factor = mod_factor if worker == "mod" else (2.0 if mod_factor < 1.0 else 1.0)
            return PlanEstimate(typical_gib=1.0, bound_gib=1.0, mean_gib=None, cores=float(c.spec["cores"]),
                                expected_s=float(c.spec["expected_s"]) * factor)

        workers = [WorkerView(name=LOCAL_HOST, accepts=frozenset({"build", "task"}), allow_exclusive=True,
                              is_local=True, cpu_budget=16.0, cpu_used=8.0, avail_room_gib=30.0, running=[r0]),
                   WorkerView(name="mod", accepts=frozenset({"task"}), host_trees=True, cpu_budget=16.0,
                              avail_room_gib=30.0)][:2 if mod else 1]
        return plan(jobs=[r, *jobs], running=[r0], cores_effective=32.0, outside_busy_cores=0.0,
                    mem_headroom_gib=30.0, accounts=Accounts(), history=History(),
                    cfg=QueueConfig(max_starts_per_tick=8), now=self.NOW, workers=workers, estimate=stub)

    def test_a_job_blocked_by_writes_does_not_take_an_idle_host(self) -> None:
        """The moderato idle (#4475): R writes /w/ir; A's first shard writes it too, so admission
        refuses A everywhere until R has ended, and A waits for R (`writes`). B (1 core, 5 s)
        finishes on idle mod in 5 s with A waiting as without it, A not holding mod meanwhile."""
        a = self.job("A", 100.0, [self.spec("a0", 1, 10.0, ["/w/ir"])]
                     + [self.spec(f"a{i}", 4, 100.0, after=["a0"]) for i in range(1, 21)])
        b = self.job("B", 150.0, [self.spec("b0", 1, 5.0)], who="bob")
        alone = self.plan([b], ["/w/ir"])
        beside = self.plan([a, b], ["/w/ir"])
        self.assertEqual(beside.blocked_reasons[("A", "a0")], "writes")
        self.assertEqual(alone.placements["B"]["finish_s"], {LOCAL_HOST: 5.0, "mod": 5.0})
        self.assertEqual(beside.placements["B"]["finish_s"], alone.placements["B"]["finish_s"])

    def test_writes_on_another_host_delay_the_predicted_start(self) -> None:
        """R writes /w/ir on the dispatcher host; A (1 core, 100 s on mod, 400 s here) writes it
        too, so it starts nowhere before R ends (590 s): it is weighed onto mod over [590, 690],
        not from now. B (16 cores, 1000 s on mod) then fits on mod only after A: 690 + 1000."""
        a = self.job("A", 100.0, [self.spec("a0", 1, 200.0, ["/w/ir"])])
        b = self.job("B", 150.0, [self.spec("b0", 16, 2000.0)], who="bob")
        res = self.plan([a, b], ["/w/ir"], mod_factor=0.5)
        self.assertEqual(res.blocked_reasons[("A", "a0")], "writes")
        self.assertEqual(res.placements["B"]["host"], "mod")
        self.assertEqual(res.placements["B"]["finish_s"], {LOCAL_HOST: 590.0 + 4000.0, "mod": 690.0 + 1000.0})

    def test_a_job_holds_its_host_from_its_predicted_start(self) -> None:
        """The dispatcher host alone. A (16 cores, 500 s) waits for R's end (590 s) and holds the
        host over [590, 1090]. B (8 cores) fits beside R before A starts when it ends before then
        (100 s: finish 100); one that would run into A's interval waits for A's end (600 s:
        finish 1090 + 600)."""
        a = self.job("A", 100.0, [self.spec("a0", 16, 500.0)])
        for b_s, finish in ((100.0, 100.0), (600.0, 1090.0 + 600.0)):
            b = self.job("B", 150.0, [self.spec("b0", 8, b_s)], who="bob")
            res = self.plan([a, b], [], mod=False)
            self.assertEqual(res.blocked_reasons[("A", "a0")], "cpu")
            self.assertEqual(res.placements["B"]["finish_s"], {LOCAL_HOST: finish}, b_s)


class TestTie(_Case):
    local_cores = 8.0
    mac2_cores = 8.0

    def test_a_tie_goes_to_the_dispatcher_host(self) -> None:
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", LOCAL_HOST, []))
        [placed] = self.events("job_placed")
        self.assertEqual(placed["finish_s"], {"mac2": 60.0, self.cfg.queue_local_name: 60.0})

    def test_a_host_without_memory_room_even_when_empty_is_not_chosen(self) -> None:
        """Both hosts are empty; the dispatcher host has 0.6 GiB of memory room (less than the 1 GiB
        an empty host needs), so it would not admit B even when all queue work there has ended:
        it never finishes the job, and mac2 takes it."""
        self.headroom_gib = 1.6
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], sorted(self.worker.started)), ("done", "mac2", ["B", "T1", "T2"]))
        [placed] = self.events("job_placed")
        self.assertEqual(placed["finish_s"], {"mac2": 60.0, self.cfg.queue_local_name: None})


class _Blocked(_Case):
    """`blocker` starts L, a shard that runs on the dispatcher host until `release` (a build with an
    output outside the workspace: its job is bound home)."""

    def blocker(self, cores: int, expected_s: float, after: list[dict] | None = None) -> None:
        """`after`: further shards of L's job, which wait for L (on the dispatcher host)."""
        flag, gone = self.root / "release", self.root / "ws"
        code = f"import os, time\nwhile not os.path.exists({str(flag)!r}) and os.path.isdir({str(gone)!r}): time.sleep(0.02)\n"
        self.flag = flag
        self.submit("l", [{"id": "L", "kind": "build", "cmd": [sys.executable, "-c", code], "cores": cores,
                           "expected_s": expected_s, "long": "holds the host", "outputs": [str(self.root / "l-out")]},
                          *(after or [])], cores_budget=16)
        self.until(lambda: self.rows(self.store.get_job("l"))["L"]["state"] == "running")
        self.assertEqual(self.store.get_job("l")["host"], LOCAL_HOST)

    def tearDown(self) -> None:
        if getattr(self, "flag", None) is not None:
            self.release()  # also when the test failed
        super().tearDown()

    def release(self) -> None:
        if self.store.get_job("l")["state"] != "done":
            self.flag.touch()
            self.until(lambda: self.store.get_job("l")["state"] == "done", 200)

    def filler(self, cores: int, worker_ticks: int = 3) -> None:
        """F runs on mac2 for `worker_ticks` of its ticks."""
        self.worker.script["F"] = [(worker_ticks, {})]
        self.submit("f", [{"after": [], "id": "F", "cmd": PASS, "cores": cores, "expected_s": 30}], cores_budget=16)
        self.rounds(1)
        f = self.store.get_job("f")
        self.assertEqual((f["host"], self.rows(f)["F"]["state"]), ("mac2", "running"))

    def unbound_waiting(self, job_id: str, sid: str) -> None:
        job = self.store.get_job(job_id)
        self.assertEqual((job["host"], self.rows(job)[sid]["state"], self.rows(job)[sid]["blocked_why"]),
                         (None, "ready", "cpu"), job_id)


class TestBacklogSpreads(_Blocked):
    """The 312/9 shape (#2646): both hosts full, the dispatcher host for long (L, 600 s), mac2 for
    a short while (F, 30 s). A backlog of jobs waits unbound and goes to mac2 as it frees, not
    to the host it would have been placed on at its first tick."""

    local_cores = 2.0

    def test_a_backlog_goes_to_the_host_that_frees_first(self) -> None:
        self.blocker(2, 600)
        self.filler(8)
        jobs = [f"j{k}" for k in range(4)]
        for k, jid in enumerate(jobs):
            self.submit(jid, [{"after": [], "id": f"X{k}", "cmd": PASS, "cores": 4, "expected_s": 60}], cores_budget=16)
        self.rounds(1)
        for k, jid in enumerate(jobs):
            self.unbound_waiting(jid, f"X{k}")
        self.until(lambda: all(self.store.get_job(j)["state"] == "done" for j in jobs))
        for jid in jobs:
            job = self.store.get_job(jid)
            self.assertEqual((job["host"], all(self.on_mac2(r) for r in job["shards"])), ("mac2", True), jid)
        self.assertEqual(self.rows(self.store.get_job("l"))["L"]["state"], "running")  # home still busy
        self.release()

    def test_a_need_above_the_hosts_whole_budget_starts_once_it_is_empty(self) -> None:
        """X needs 12 cores, more than mac2's whole budget of 8: it starts on mac2 when F has ended,
        as admission admits any need on an empty host."""
        self.blocker(2, 600)
        self.filler(8)
        self.submit("j", [{"after": [], "id": "X", "cmd": PASS, "cores": 12, "expected_s": 60}], cores_budget=16)
        self.rounds(1)
        self.unbound_waiting("j", "X")
        self.until(lambda: self.store.get_job("j")["state"] == "done")
        self.assertEqual(self.store.get_job("j")["host"], "mac2")
        self.release()

    def test_a_job_waiting_for_a_worker_that_goes_away_is_bound_home(self) -> None:
        """X waits unbound for mac2; mac2 goes away (its state ages past the stale limit): X is
        bound home, where it runs once L has ended, and was never bound to mac2 (no `job_moved`)."""
        self.blocker(2, 600)
        self.filler(8)
        self.submit("j", [{"after": [], "id": "X", "cmd": PASS, "cores": 2, "expected_s": 60}], cores_budget=16)
        self.rounds(1)
        self.unbound_waiting("j", "X")
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                         (now_ts() - (WORKER_STALE_S + 10.0), QUEUE, worker_state_key("mac2")))
        self.rounds(2, worker=False)
        self.assertIsNone(self.store.get_job("j")["host"])
        self.flag.touch()
        self.until(lambda: self.store.get_job("j")["state"] == "done", worker=False)
        self.assertEqual(self.store.get_job("j")["host"], LOCAL_HOST)
        self.assertNotIn("j", [e["job"] for e in self.events("job_moved")])


class TestBoundWork(_Blocked):
    """The work of a bound job that has not started counts on its host (#49331): the dispatcher
    host runs L (1 core of 4) of a job bound there whose 80 tasks wait for L (80 x 30 s: 600 s on
    4 cores); it has 3 cores free now. mac2 is busy with F (8 cores) for 30 s. X (2 cores, 60 s)
    would start here now, but finishes sooner on mac2 (90 s against 660 s)."""

    local_cores = 4.0

    def test_a_host_with_bound_work_waiting_is_not_free(self) -> None:
        tasks = [{"id": f"T{i}", "cmd": PASS, "after": ["L"], "cores": 1, "expected_s": 30} for i in range(80)]
        self.blocker(1, 30, tasks)
        self.filler(8)
        self.submit("j", [{"after": [], "id": "X", "cmd": PASS, "cores": 2, "expected_s": 60}], cores_budget=16)
        self.rounds(1)
        self.unbound_waiting("j", "X")
        self.until(lambda: self.store.get_job("j")["state"] == "done")
        self.assertEqual(self.store.get_job("j")["host"], "mac2")
        placed = next(e for e in self.events("job_placed") if e["job"] == "j")
        self.assertLess(placed["finish_s"]["mac2"], placed["finish_s"][self.cfg.queue_local_name])
        self.release()


class TestSoonerThoughSlower(_Blocked):
    """The b4d9 shape (#48618): the dispatcher host has more free cores (3 of 4 beside L) than
    mac2 (2 of 8 beside F), but X (4 cores) fits on mac2 when F ends (60 s) and here only when L
    ends (600 s). mac2 is twice as slow (X: 200 s there, 100 s here) and still finishes sooner."""

    local_cores = 4.0
    factors = {"home": 1.0, "mac2": 2.0}

    def test_the_slower_host_that_finishes_sooner_takes_the_job(self) -> None:
        self.blocker(1, 600)
        self.filler(6)
        self.submit("j", [{"after": [], "id": "X", "cmd": PASS, "cores": 4, "expected_s": 100}], cores_budget=16)
        self.rounds(1)
        self.unbound_waiting("j", "X")
        self.until(lambda: self.store.get_job("j")["state"] == "done")
        self.assertEqual(self.store.get_job("j")["host"], "mac2")
        placed = next(e for e in self.events("job_placed") if e["job"] == "j")
        self.assertEqual(placed["run_s"], 200.0)
        self.assertLess(placed["finish_s"]["mac2"], placed["finish_s"][self.cfg.queue_local_name])
        self.release()


class TestFastHostFreesSoon(_Blocked):
    """A slower host loses when the fast one frees soon: L holds the dispatcher host's 4 cores for
    60 s (by its start estimate here, half its declared 120 s); X (2 cores) takes 50 s here and
    140 s on mac2, which is empty. X waits unbound for this host (110 s against 140 s)."""

    local_cores = 4.0
    factors = {"home": 0.5, "mac2": 1.4}

    def test_the_fast_host_wins_when_it_frees_soon(self) -> None:
        self.blocker(4, 120)
        self.submit("j", [{"after": [], "id": "X", "cmd": PASS, "cores": 2, "expected_s": 100}], cores_budget=16)
        self.rounds(3)
        self.unbound_waiting("j", "X")
        self.release()
        self.until(lambda: self.store.get_job("j")["state"] == "done")
        self.assertEqual((self.store.get_job("j")["host"], self.worker.started), (LOCAL_HOST, []))

    def test_a_restarted_dispatcher_decides_the_same(self) -> None:
        """After a restart L's remaining time comes from its start estimate read back from the
        log (60 s), not from the default's (120 s, which would make mac2 finish sooner): X still
        waits for this host."""
        self.blocker(4, 120)
        self.submit("j", [{"after": [], "id": "X", "cmd": PASS, "cores": 2, "expected_s": 100}], cores_budget=16)
        self.rounds(1)
        self.unbound_waiting("j", "X")
        runners = list(self.disp._runner_procs)  # L's runner: waited for below
        self.disp._release_lock()
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        with contextlib.redirect_stderr(io.StringIO()):
            self.disp._acquire_lock()  # reads the starts back from the log
        self.rounds(3)
        self.assertEqual(self.disp._est_found, 1)
        self.unbound_waiting("j", "X")
        self.assertEqual(self.worker.started, [])
        self.release()
        self.until(lambda: self.store.get_job("j")["state"] == "done")
        self.assertEqual((self.store.get_job("j")["host"], self.worker.started), (LOCAL_HOST, []))
        for p in runners:
            p.wait(timeout=30.0)


class TestLostWorker(_Case):
    def test_a_job_moves_home_when_its_worker_is_lost(self) -> None:
        """B and T1 are done on mac2, T2 runs there when mac2 goes away: the job moves home, B runs
        again here, T1 stays done, T2 (idempotent) runs again here after B."""
        shards = [dict(BUILD_JOB[0], cores=2), BUILD_JOB[1], dict(BUILD_JOB[2], after=["T1"], idempotent=True)]
        self.worker.script = {"T2": [(0, None)]}
        self.submit("j", shards, cores_budget=16)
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
