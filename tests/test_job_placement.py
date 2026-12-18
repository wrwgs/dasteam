"""Placement through the dispatcher's real ticks with a fake remote worker that has host trees
(docs/queue.md, "Placement"). Each ready shard is placed on its own, on the host of its earliest
predicted finish (its start there by the work ahead of it over the host's cores, or later when the
build outputs it needs are not there, plus its predicted duration there; a tie goes to the host
with more free cores), and placed again each tick until it starts; nothing binds a job to a host.
A job whose shards all choose one host builds once and runs there; a build outside the workspace
and the shards after it stay home; a shard placed on a host its build outputs have not reached
waits there while they are built there (`build_hosts`, `B@H`). A lost worker's outputs are
dropped: its running shards run again elsewhere, and the builds they need are run where they go."""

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

    def placed(self, job_id: str, sid: str) -> dict:
        """The plan's placement of `sid` as its start event records it."""
        return next(e["placed"] for e in self.events("start") if e["job"] == job_id and e["shard"] == sid)

    def on_mac2(self, row: dict) -> bool:
        return str(row.get("attempt_host") or "").startswith(f"{REMOTE_HOST_PREFIX}mac2")


BUILD_JOB = [{"id": "B", "kind": "build", "cmd": PASS, "outputs": ["out"], "cores": 1, "expected_s": 30},
             {"id": "T1", "cmd": PASS, "after": ["B"], "cores": 1, "expected_s": 30},
             {"id": "T2", "cmd": PASS, "after": ["B"], "cores": 1, "expected_s": 30}]


class TestPlacement(_Case):
    """The dispatcher host has 1 core, mac2 8: a job of width 2 finishes sooner on mac2."""

    def test_a_job_whose_shards_all_choose_one_host_builds_once_and_runs_there(self) -> None:
        """The single-host case: B finishes at 30 s on both hosts, a tie, to mac2 (8 free cores
        against 1); T1 and T2 then finish sooner on mac2, where B's outputs are (30 s and 33.75 s),
        than here, where B would run first (60 s). No build runs a second time."""
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"]), ("done", None))
        self.assertEqual(sorted(self.worker.started), ["B", "T1", "T2"])  # the build once, on mac2
        for sid, r in self.rows(job).items():
            self.assertEqual((self.on_mac2(r), r["tree"]), (True, "host"), sid)
        # The first shard syncs the job's tree; after B finished in it, T1 and T2 use that tree
        self.assertEqual([(r["shard_id"], r["tree"], r["tree_sync"]) for r in self.worker.runs],
                         [("B", "host", True), ("T1", "host", False), ("T2", "host", False)])
        local = self.cfg.queue_local_name
        self.assertEqual(self.placed("j", "B")["finish_s"], {"mac2": 30.0, local: 30.0})
        self.assertEqual(self.placed("j", "T1")["finish_s"], {"mac2": 30.0, local: 60.0})
        self.assertEqual([(r["build_id"], r["host"], r["state"], r["run"]) for r in job["build_hosts"]],
                         [("B", "mac2", "done", "B")])
        self.assertEqual((self.events("host_build"), self.events("job_placed")), ([], []))

    def test_a_job_with_a_build_outside_the_workspace_is_placed_home(self) -> None:
        shards = [dict(BUILD_JOB[0], outputs=[str(self.root / "target")]), *BUILD_JOB[1:]]
        self.submit("j", shards)
        job = self.ticks("j")
        self.assertEqual((job["state"], self.worker.started), ("done", []))
        self.assertEqual(self.placed("j", "B")["finish_s"], {self.cfg.queue_local_name: 30.0})
        self.assertEqual([(r["build_id"], r["host"], r["state"]) for r in job["build_hosts"]],
                         [("B", LOCAL_HOST, "done")])

    def test_a_job_with_an_exclusive_shard_is_split_across_the_hosts(self) -> None:
        """B, T1 and T2 run on mac2 (above); E, exclusive, only here, so B runs here as well, once,
        as its instance `B@__local__`, and E starts after it."""
        shards = [*BUILD_JOB, {"id": "E", "cmd": PASS, "after": ["B"], "pools": {"exclusive": 1}, "expected_s": 30}]
        self.submit("j", shards)
        job = self.ticks("j")
        rows = self.rows(job)
        self.assertEqual((job["state"], job["host"], sorted(self.worker.started)), ("done", None, ["B", "T1", "T2"]))
        self.assertFalse(self.on_mac2(rows["E"]))
        inst = rows[f"B@{LOCAL_HOST}"]
        self.assertEqual((inst["instance_of"], inst["state"], inst["tree"], inst["attempts"]), ("B", "done", "home", 1))
        self.assertLessEqual(inst["ended_at"], rows["E"]["started_at"])
        self.assertEqual([(e["build"], e["host"]) for e in self.events("host_build")],
                         [("B", self.cfg.queue_local_name)])
        self.assertEqual(sorted((r["build_id"], r["host"], r["state"], r["run"]) for r in job["build_hosts"]),
                         [("B", LOCAL_HOST, "done", f"B@{LOCAL_HOST}"), ("B", "mac2", "done", "B")])

    def test_the_shards_of_a_job_that_names_no_build_are_placed_each_on_its_own(self) -> None:
        """t1 finishes at 30 s on both hosts: a tie, to mac2 (8 free cores against 1); t2 then has t1
        ahead of it on mac2 (30 core-s over 8 cores) and finishes sooner here. On mac2 t1 runs in the
        shared workspace; nothing binds the job."""
        self.submit("j", NO_BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], job["host"], self.worker.started), ("done", None, ["t1"]))
        self.assertEqual(self.placed("j", "t2")["finish_s"], {self.cfg.queue_local_name: 30.0, "mac2": 33.8})
        self.assertEqual({r["tree"] for r in self.rows(job).values()}, {"home"})
        self.assertNotIn("tree", self.worker.runs[0])

    def test_a_started_shard_never_moves(self) -> None:
        """T1 (8 cores) runs on mac2 for 3 of its ticks and T2 (8 cores) waits (`cpu`) while the
        dispatcher host is empty (an empty host admits any need): T1 runs to its end on mac2, once."""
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
        t1 = self.rows(job)["T1"]
        self.assertEqual((job["state"], self.on_mac2(t1), t1["attempts"], waited), ("done", True, 1, True))
        self.assertEqual(self.worker.started.count("T1"), 1)


NO_BUILD_JOB = [{"id": "t1", "cmd": PASS, "cores": 1, "expected_s": 30, "after": []},
                {"id": "t2", "cmd": PASS, "cores": 1, "expected_s": 30, "after": []}]


def _pspec(sid: str, after: list[str] | None = None, kind: str = "task") -> dict:
    return {"id": sid, "kind": kind, "cmd": ["run", sid], "cwd": "/w", "cores": 1, "expected_s": 60.0,
            "mem_gib": 1.0, "writes": [], "pools": {}, "after": after or [], "key_exact": f"cmd:{sid}",
            "key_family": f"fam:{sid}"}


def _pjob(jid: str, rows: list[dict], *, host: str | None = None, after: dict[str, list[str]] | None = None) -> dict:
    """Its first shard is a build: the job is placed as one unit."""
    return {"id": jid, "state": "running", "prio": "medium", "who": "alice", "team": "default", "created_at": 100.0,
            "host": host,
            "manifest": {"workspace": "/w", "shards": [
                _pspec(r["shard_id"], (after or {}).get(r["shard_id"]), "build" if i == 0 else "task")
                for i, r in enumerate(rows)]},
            "shards": rows}


class TestPredictedDuration(unittest.TestCase):
    """`plan()` alone, both hosts empty: a job with builds is placed as one unit, its predicted
    duration on a host the longer of its critical path and its work over the host's budget, by the
    plan's estimate there."""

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
        """q1, then q2 beside q3: 200 s on both hosts (300 core-s over 4 cores is less): a tie, to
        mac2, which has more free cores (8 against 4)."""
        placed = self.place([self.Q], 4.0)["Q"]
        self.assertEqual((placed["host"], placed["run_s"], placed["finish_s"]),
                         ("mac2", 200.0, {LOCAL_HOST: 200.0, "mac2": 200.0}))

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
    """`plan()` alone. The dispatcher host (4 cores) runs the build p1 of P, bound there, whose p2 (4 cores,
    600 s) waits for it: 3 cores are free now, but the host is taken for 600 s. Q (2 cores, 60 s)
    is new. mac2 (8 cores) is under backpressure."""

    @staticmethod
    def spec(sid: str, cores: int, expected_s: float, after: list[str] | None = None) -> dict:
        return dict(_pspec(sid, after), cores=cores, expected_s=expected_s)

    def plan(self, mac2_backpressure: str, mac2_running: list[RunningShardView]) -> Any:
        p = {"id": "P", "state": "running", "prio": "medium", "who": "alice", "team": "default", "created_at": 100.0,
             "host": LOCAL_HOST, "manifest": {"workspace": "/w", "shards": [
                 dict(self.spec("p1", 1, 600.0), kind="build"), self.spec("p2", 4, 600.0, ["p1"])]},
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


class TestTie(_Case):
    local_cores = 8.0
    mac2_cores = 8.0

    def test_a_tie_goes_to_the_dispatcher_host(self) -> None:
        """B: 30 s on both, with as many free cores: home; T1 and T2 then finish sooner here."""
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], self.worker.started), ("done", []))
        self.assertEqual(self.placed("j", "B")["finish_s"], {"mac2": 30.0, self.cfg.queue_local_name: 30.0})

    def test_a_host_without_memory_room_even_when_empty_is_not_chosen(self) -> None:
        """Both hosts are empty; the dispatcher host has 0.6 GiB of memory room (less than the 1 GiB
        an empty host needs), so it would not admit B even when all queue work there has ended:
        it never finishes the job, and mac2 takes it."""
        self.headroom_gib = 1.6
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], sorted(self.worker.started)), ("done", ["B", "T1", "T2"]))
        self.assertEqual(self.placed("j", "B")["finish_s"], {"mac2": 30.0, self.cfg.queue_local_name: None})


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
        self.assertFalse(self.on_mac2(self.rows(self.store.get_job("l"))["L"]))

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
        f = self.rows(self.store.get_job("f"))["F"]
        self.assertEqual((self.on_mac2(f), f["state"]), (True, "running"))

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
            self.assertEqual((job["host"], all(self.on_mac2(r) for r in job["shards"])), (None, True), jid)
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
        self.assertTrue(self.on_mac2(self.rows(self.store.get_job("j"))["X"]))
        self.release()

    def test_a_shard_waiting_for_a_worker_that_goes_away_runs_home(self) -> None:
        """X waits for mac2; mac2 goes away (its state ages past the stale limit): X runs home once
        L has ended (no `job_moved`: nothing bound it to mac2)."""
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
        self.assertFalse(self.on_mac2(self.rows(self.store.get_job("j"))["X"]))


class TestBoundWork(_Blocked):
    """The work that runs only on the dispatcher host and has not started counts there (#49331):
    the dispatcher host runs L (1 core of 4), a build outside the workspace, whose 80 tasks wait
    for it and run only there (80 x 30 s: 600 s on 4 cores); it has 3 cores free now. mac2 is busy with F (8 cores) for 30 s. X (2 cores, 60 s)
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
        self.assertTrue(self.on_mac2(self.rows(self.store.get_job("j"))["X"]))
        placed = self.placed("j", "X")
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
        self.assertTrue(self.on_mac2(self.rows(self.store.get_job("j"))["X"]))
        placed = self.placed("j", "X")
        self.assertEqual((placed["host"], placed["run_s"]), ("mac2", 200.0))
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
        self.assertEqual((self.placed("j", "X")["host"], self.worker.started), (self.cfg.queue_local_name, []))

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
        self.assertEqual((self.placed("j", "X")["host"], self.worker.started), (self.cfg.queue_local_name, []))
        for p in runners:
            p.wait(timeout=30.0)


class TestLostWorker(_Case):
    def lose_mac2(self, job_id: str) -> dict:
        """mac2 goes away (no more ticks, its state ages past the stale limit); the dispatcher ticks
        on until the job ends. Returns the job."""
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                         (now_ts() - (WORKER_STALE_S + 10.0), QUEUE, worker_state_key("mac2")))
        lost = self.disp._lost_since
        for _ in range(3):  # the lost-shard grace runs out (simulated)
            for key in list(lost):
                lost[key] = now_ts() - 6.0
            self.ticks(job_id, 1, worker=False)
        return self.ticks(job_id, worker=False)

    def test_a_lost_worker_with_done_outputs(self) -> None:
        """B and T1 are done on mac2, T2 runs there when mac2 goes away: B's outputs there are
        dropped, T2 (idempotent) is placed again, here, where B runs (once, as `B@__local__`)
        before it; B and T1 stay done."""
        shards = [dict(BUILD_JOB[0], cores=2), BUILD_JOB[1], dict(BUILD_JOB[2], after=["T1"], idempotent=True)]
        self.worker.script = {"T2": [(0, None)]}
        self.submit("j", shards, cores_budget=16)
        self.ticks("j", 8)
        rows = self.rows(self.store.get_job("j"))
        self.assertEqual({s: rows[s]["state"] for s in rows}, {"B": "done", "T1": "done", "T2": "running"})
        job = self.lose_mac2("j")
        rows = self.rows(job)
        self.assertEqual((job["state"], job["host"]), ("done", None))
        for sid in ("B", "T1"):  # done on mac2, kept
            self.assertEqual((self.on_mac2(rows[sid]), rows[sid]["attempts"]), (True, 1), sid)
        self.assertEqual((self.on_mac2(rows["T2"]), rows["T2"]["state"], rows["T2"]["tree"]), (False, "done", "home"))
        inst = rows[f"B@{LOCAL_HOST}"]
        self.assertEqual((inst["state"], inst["attempts"]), ("done", 1))
        self.assertLessEqual(inst["ended_at"], rows["T2"]["started_at"])
        [gone] = self.events("build_outputs_lost")
        self.assertEqual((gone["host"], gone["why"], gone["builds"]), ("mac2", "worker offline", ["B"]))
        self.assertEqual([(r["build_id"], r["host"], r["state"]) for r in job["build_hosts"]],
                         [("B", LOCAL_HOST, "done")])
        self.assertEqual(self.events("job_moved"), [])


class _Split(_Case):
    """The dispatcher host has 2 cores, mac2 8, where a shard takes twice as long: B (30 s here)
    runs here; of J's ten tasks (30 s here, each until `release` here) those placed while this
    host is full go to mac2, which runs B there first, as `B@mac2`."""

    local_cores = 2.0
    factors = {"home": 1.0, "mac2": 2.0}
    tasks = 10

    def setUp(self) -> None:
        super().setUp()
        self.flag = self.root / "release"
        code = f"import os, time\nwhile not os.path.exists({str(self.flag)!r}): time.sleep(0.02)\n"
        self.submit("j", [{"id": "B", "kind": "build", "cmd": PASS, "outputs": ["out"], "cores": 1, "expected_s": 30},
                          *({"id": f"T{i}", "cmd": [sys.executable, "-c", code], "after": ["B"], "cores": 1,
                             "expected_s": 30} for i in range(self.tasks))], cores_budget=16)

    def tearDown(self) -> None:
        self.flag.touch()
        deadline = time.time() + 30.0
        while not self.local_settled("j") and time.time() < deadline:
            time.sleep(0.02)
        super().tearDown()

    def started_on_mac2(self) -> list[str]:
        return [sid for sid in self.worker.started if sid.startswith("T")]

    def finish(self, *, worker: bool = True) -> dict:
        self.flag.touch()
        self.until(lambda: self.store.get_job("j")["state"] in ("done", "failed"), 120, worker=worker)
        return self.store.get_job("j")


class TestBuildsPerHost(_Split):
    def test_a_job_with_builds_is_split_and_each_host_builds_once(self) -> None:
        """Tasks run on both hosts; B runs once here (itself) and once on mac2 (`B@mac2`), however
        many tasks chose mac2 over the ticks; a task placed on mac2 waits for `B@mac2`
        (`host-build`), and every task there starts after it."""
        self.worker.script = {"B@mac2": [(2, {})]}
        waiting: set[str] = set()
        for _ in range(12):
            time.sleep(0.05)  # local shards end
            self.rounds(1)
            waiting |= {sid for sid, r in self.rows(self.store.get_job("j")).items()
                        if r["state"] == "ready" and r["blocked_why"] == "host-build"}
        job = self.finish()
        rows = self.rows(job)
        self.assertEqual(job["state"], "done")
        on_mac2 = self.started_on_mac2()
        home = [f"T{i}" for i in range(self.tasks) if not self.on_mac2(rows[f"T{i}"])]
        self.assertTrue(on_mac2 and home, (on_mac2, home))
        self.assertEqual(self.worker.started.count("B@mac2"), 1)
        self.assertEqual(self.worker.started[0], "B@mac2")  # before any task there
        self.assertFalse(self.on_mac2(rows["B"]))
        self.assertTrue(waiting and waiting <= set(on_mac2) | set(home), waiting)
        built = next(e["t"] for e in self.events("end") if e["shard"] == "B@mac2")
        self.assertTrue(all(e["t"] >= built for e in self.events("start") if e.get("worker") == "mac2"
                            and e["shard"].startswith("T")))
        self.assertEqual([(e["build"], e["host"]) for e in self.events("host_build")], [("B", "mac2")])
        self.assertEqual(sorted((r["build_id"], r["host"], r["state"], r["run"]) for r in job["build_hosts"]),
                         [("B", LOCAL_HOST, "done", "B"), ("B", "mac2", "done", "B@mac2")])
        # The tree on mac2 is synced by B@mac2, and used by the tasks after it
        self.assertEqual([(r["shard_id"], r["tree_sync"]) for r in self.worker.runs][:2],
                         [("B@mac2", True), (on_mac2[0], False)])

    def test_a_restarted_dispatcher_reads_the_build_rows_back(self) -> None:
        """The dispatcher restarts while `B@mac2` runs: it reads the row back (running), asks for
        no second build there, and the tasks placed on mac2 start after it."""
        self.worker.script = {"B@mac2": [(4, {})]}
        self.until(lambda: "B@mac2" in self.worker.started)
        self.assertEqual(self.store.get_job("j")["build_hosts"][-1]["state"], "running")
        runners = list(self.disp._runner_procs)
        self.disp._release_lock()
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        with contextlib.redirect_stderr(io.StringIO()):
            self.disp._acquire_lock()
        job = self.finish()
        self.assertEqual(job["state"], "done")
        self.assertTrue(self.started_on_mac2())
        self.assertEqual(self.worker.started.count("B@mac2"), 1)
        self.assertEqual(len(self.events("host_build")), 1)
        for p in runners:
            p.wait(timeout=30.0)


class TestLostWorkerWithARunningBuild(_Split):
    def test_no_shard_waits_for_the_build_of_a_lost_worker(self) -> None:
        """mac2 goes away while `B@mac2` runs, with tasks placed there waiting for it: its row is
        dropped, and they are placed again here, where B's outputs are; the job ends."""
        self.worker.script = {"B@mac2": [(0, None)]}
        self.until(lambda: "B@mac2" in self.worker.started
                   and any(r["blocked_why"] == "host-build" for r in self.store.get_job("j")["shards"]))
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                         (now_ts() - (WORKER_STALE_S + 10.0), QUEUE, worker_state_key("mac2")))
        for _ in range(3):  # the lost-shard grace runs out (simulated)
            for key in list(self.disp._lost_since):
                self.disp._lost_since[key] = now_ts() - 6.0
            self.rounds(1, worker=False)
        job = self.store.get_job("j")
        self.assertEqual([r["shard_id"] for r in job["shards"] if r["blocked_why"] == "host-build"], [])
        self.assertEqual([(r["build_id"], r["host"]) for r in job["build_hosts"]], [("B", LOCAL_HOST)])
        [gone] = self.events("build_outputs_lost")
        self.assertEqual((gone["host"], gone["builds"]), ("mac2", ["B"]))
        job = self.finish(worker=False)
        rows = self.rows(job)
        self.assertEqual((job["state"], self.started_on_mac2()), ("done", []))
        self.assertEqual(rows["B@mac2"]["state"], "failed")  # lost; an instance decides nothing
        self.assertTrue(all(not self.on_mac2(rows[f"T{i}"]) for i in range(self.tasks)))


if __name__ == "__main__":
    unittest.main()
