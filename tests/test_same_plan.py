# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The planner decides what its plain form decides (#6742).

Placing a backlog was made cheaper five times without a change of any decision: what an estimate
takes from the history is read once per shard and not once per machine; the wait for cores bisects
running sums; the search for memory stops where the other waits decide; what a host's waits are
computed from is kept until the next placement there (#9233); what a plan finds of the builds before
a shard is looked up once for all shards that need the same ones, and a moved margin of the
calibrator reads no estimate again that does not depend on it (#10053). The plain forms are kept
here as they were (`PlainPlacement`, `PlainEstimates`), and every result of a plan (starts,
placements, wait reasons, build requests, all fields) must be theirs: over seeded plans that hold
each kind of shard and host, and over the ticks of a dispatcher with the learned model. One thing
may differ: where the plan did not simulate the shards queued behind one host (its tail, #9335), a
predicted start is a lower bound and says so (`same`).

To change a decision on purpose, change its plain form here too, and say so in the PR."""

from __future__ import annotations

import collections
import copy
import dataclasses
import heapq
import math
import os
import random
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from cluster import Cluster
from dasteam.config import QueueConfig, load_config
from dasteam.machine_names import MachineNames
from dasteam.queue import dispatcher, estimator, scheduler
from dasteam.queue.calibration import calibrated
from dasteam.queue.build_estimates import is_build
from dasteam.queue.estimator import Estimator, _Kept, model_tokens
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.model_weights import Dims, write_weights
from dasteam.queue.predictor import ModelPredictor, default_estimate, weights_path
from dasteam.queue.scheduler import (Accounts, History, PlanEstimate, PlanResult, RunningShardView, WorkerView,
                                     instance_id, plan)
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore
from test_job_placement import with_commit
from test_shard_placement import NOW, WS, _job, _running, _spec, _view

# How often the plain placement met what the cheaper one could get wrong (`PlainPlacement`).
MET: collections.Counter[str] = collections.Counter()


class PlainPlacement(scheduler._Placement):
    """The placement pass with each wait computed by itself, in a plain walk, and no tail left unsimulated."""

    def _is_tail(self, w: Any) -> bool:
        return False

    def _cores_wait_s(self, w: Any, c: Any) -> float:
        placed = self.placed_cores.get(w.host, 0.0)
        if (w.running_count > 0 or placed > 0.0) and (c.spec.get("pools") or {}).get("exclusive", 0) > 0:
            events = self._core_ends(w)
            return max(0.0, events[-1][0]) if events else self._drain_s(w)
        need = c.est_on(w.name).cores
        if need <= w.cpu_avail - placed:
            return 0.0
        events = self._core_ends(w)
        if not events:
            return self._drain_s(w)
        free = w.cpu_avail_raw - placed
        i, n = 0, len(events)
        while i < n:
            t = events[i][0]
            while i < n and events[i][0] == t:
                free += events[i][1]
                i += 1
            if need != free and abs(need - free) < 1e-9:
                MET["cores fit but for rounding"] += 1
            if need <= free:
                return max(0.0, t)
        return max(events[-1][0], self._drain_s(w))

    def _floor_s(self, w: Any, c: Any) -> float:
        not_before = self.plan._writes_wait(c, w.host)
        ends = [r.remaining_s(self.plan.now) for r in w.running]
        if scheduler._backpressure_holds(w.backpressure, c):
            not_before = max(not_before, min(ends, default=math.inf))
        if w.exclusive_running > 0:
            return max(not_before, max(ends, default=0.0))
        if not self.plan._usable(w, c):
            return max(not_before, max(ends, default=0.0) + self.plan.drain_lead.est_on(w.name).expected_s)
        return not_before

    def _memory_wait(self, w: Any, c: Any) -> tuple[float, dict[int, bool]]:
        """The first end at which admission takes `c` for memory, and what it said at each asked."""
        walk = self._memory_walk(w)
        said: dict[int, bool] = {}
        low, high, first = 0, len(walk) - 1, math.inf
        while low <= high:
            mid = (low + high) // 2
            at_s, ok = self._admits(w, c, mid)
            said[mid] = ok
            if ok:
                first, high = at_s, mid - 1
            else:
                low = mid + 1
        return first, said

    def _admits(self, w: Any, c: Any, step: int) -> tuple[float, bool]:
        at_s, room, left, load = self._memory_walk(w)._step(step)
        return at_s, scheduler._check_admission(
            c, cpu_avail=math.inf, avail_room_gib=room, load=load, active_writes=[], cand_write_scope=c.write_scope(w.name),
            running_pools={}, total_running_count=left, worker_running_count=left, cfg=self.plan.cfg, worker=w.name,
            oversize=self.plan._oversize) is None

    def _start_s(self, w: Any, c: Any, ready_s: float) -> float:
        others_s = max(self._cores_wait_s(w, c), ready_s, self._floor_s(w, c))
        memory_s, _ = self._memory_wait(w, c)
        if others_s < memory_s < math.inf:
            MET["memory decides"] += 1
            # Taken at the others' start and refused later: the ends are not monotone here, and
            # checking that start first would give another answer than the search.
            step = max(i for i in range(len(self._memory_walk(w))) if self._memory_walk(w).step(i)[0] <= max(0.0, others_s))
            MET["admission not monotone"] += self._admits(w, c, step)[1]
        return max(others_s, memory_s)

    def _builds_before(self, job_id: str, sid: str) -> frozenset[str]:
        specs, builds, _ = self._facts(job_id)
        acc: set[str] = set()
        for d in specs[sid].get("after") or []:
            if d in specs:
                acc |= self._builds_before(job_id, d) | ({d} if d in builds else set())
        return frozenset(acc)

    def _builds_on(self, job_id: str, need: frozenset[str], host: str) -> Any:
        """As the placement of a shard read it: for that shard alone."""
        states = [(b, (self.host_builds(job_id, b, host) or (None,))[0]) for b in need]
        return scheduler._BuildsOn(
            all(st == "done" for _, st in states), any(st == "pending" for _, st in states),
            any(st in ("running", "done") and (self.build_rows.get((job_id, b, host)) or {}).get("via") != "key" for b, st in states), ())

    def _ready_s(self, c: Any, w: Any) -> tuple[float, dict[str, tuple[float, str | None]], float]:
        need = sorted(self._builds_before(c.job_id, c.shard_id), key=lambda b: (len(self._builds_before(c.job_id, b)), b))
        done_at: dict[str, float] = {}
        done: set[str] = set()
        missing: dict[str, tuple[float, str | None]] = {}
        replay_s = 0.0
        for b in need:
            o = self._shard_cand(c.job_id, b)
            state = self.host_builds(c.job_id, b, w.host)
            got = None if state is None else state[0]
            if got == "done":
                done_at[b] = 0.0
                done.add(b)
            elif got == "running" and state is not None and state[1] is not None:
                done_at[b] = max(0.0, float(state[1]))
            elif got == "failed":
                done_at[b] = math.inf
            elif (c.job_id, b, w.host) in self.in_flight:
                done_at[b] = self.in_flight[(c.job_id, b, w.host)]
            else:
                prereqs = self._builds_before(c.job_id, b)
                before = max((done_at[d] for d in prereqs), default=0.0)
                build_why = w.ineligible_reason(o, w.host)
                may_build = build_why is None and self._may_build(c, o, w)
                own_s = o.est_on(w.name).expected_s if may_build else math.inf
                done_at[b] = own_s + before
                src = None
                if got is None:
                    fetched = self._fetch_s(c.job_id, b, w.host)
                    if fetched is not None and max(before, fetched[1]) + fetched[2] < done_at[b]:
                        src = fetched[0]
                        done_at[b] = max(before, fetched[1]) + fetched[2]
                        own_s = fetched[2]
                    if math.isfinite(own_s):
                        replay_s += own_s
                    if all(d in done for d in prereqs) and math.isfinite(done_at[b]):
                        missing[b] = (done_at[b], src)
                elif got == "pending" and scheduler.fetch_source((self.build_rows.get((c.job_id, b, w.host)) or {}).get("via")):
                    fetched = self._fetch_s(c.job_id, b, w.host)
                    if fetched is not None:
                        done_at[b] = max(before, fetched[1]) + fetched[2]
        MET["builds partly there"] += 0 < len(done) < len(need)
        ready_s = max(done_at.values(), default=0.0)
        return max(ready_s, scheduler.NOT_THERE_S) if len(done) < len(need) else ready_s, missing, replay_s

    def _fetch_s(self, job_id: str, b: str, host: str) -> tuple[str, float, float] | None:
        got = self.sources[(job_id, b, host)] = self._source(job_id, b, host)  # `note_asks` reads it
        if got is None:
            return None
        src, packed_in = got
        if packed_in is None:
            packed_in = self.packs_in_flight.get((job_id, b, src))
            if packed_in is None:
                packed_in = self._pack_s(job_id, b, src)
        fetch_s = self._archive_s(job_id, b, host, src)
        if packed_in is None or fetch_s is None or math.isinf(packed_in):
            return None
        return src, max(0.0, float(packed_in)), fetch_s

    def _pack_s(self, job_id: str, b: str, src: str) -> float | None:
        pcand = self._archive_cand(job_id, b, src, src)
        if pcand is None:
            return None
        pack_s = pcand.est_on(src).expected_s
        src_w = self.workers_by_host.get(src)
        if src_w is None:
            return pack_s
        if src_w.ineligible_reason(pcand, src) is not None or not self.plan._admits_when_empty(pcand, src_w):
            return math.inf
        others_s = max(self._cores_wait_s(src_w, pcand), self._floor_s(src_w, pcand))
        memory_s, _ = self._memory_wait(src_w, pcand)
        MET["memory decides a pack"] += others_s < memory_s < math.inf
        return max(others_s, memory_s) + pack_s


def decided(res: PlanResult) -> dict[str, Any]:
    """All a plan decided and reports, but the count for the log of the ready times with a build missing,
    which the plain placement computes in its own way. Where a shard waits (`waiting_on`) is told without
    its row of `placed` and its reason, which are compared by themselves."""
    out = {f.name: getattr(res, f.name) for f in dataclasses.fields(res)}
    out["starts"] = [(c.job_id, c.shard_id, c.worker, c.est, c.placed) for c in res.starts]
    out["waiting_on"] = {k: (x.host, x.ready_at, x.builds_at, x.ests, x.plans) for k, x in res.waiting_on.items()}
    del out["ready_missing"]
    return out


def same(test: unittest.TestCase, got: dict[str, Any], want: dict[str, Any], msg: str = "") -> int:
    """Every result `got` is the plain `want`, but the predicted starts marked as lower bounds
    (`least`), which are none later. Returns how many placements were marked."""
    marked = 0

    def rows(placed: dict[str, Any], plain: dict[str, Any], key: Any) -> tuple[Any, Any]:
        nonlocal marked
        least = placed.get("least")
        if not least:
            return placed, plain
        marked += 1
        for h in least:
            a, b = placed["finish_s"][h], plain["finish_s"][h]
            test.assertTrue(b is None or (a is not None and a <= b), f"{msg}: {key} on {h}: {a} is no lower bound of {b}")
        bound = {"least"} | ({"start_s"} if placed["host"] in least else set())

        def rest(row: dict[str, Any]) -> dict[str, Any]:
            return {**{k: v for k, v in row.items() if k not in bound},
                    "finish_s": {h: v for h, v in row["finish_s"].items() if h not in least}}
        return rest(placed), rest(plain)

    test.assertEqual(got["placed"].keys(), want["placed"].keys(), msg)
    for key, plain in want["placed"].items():
        test.assertEqual(*rows(got["placed"][key], plain, key), f"{msg}: {key}")
    test.assertEqual([x[:4] for x in got["starts"]], [x[:4] for x in want["starts"]], msg)
    # What a shard in a tail waits for beside its builds is told by its lower bound.
    in_tail = {k for k, row in got["placed"].items() if row["host"] in row.get("least", ()) or "start_s" not in row}
    start_whys, other_why = {"cpu", "mem", "floor", "host-build"}, False
    for key, why in want["blocked_reasons"].items():
        if got["blocked_reasons"].get(key) != why:
            other_why = True
            test.assertIn(key, in_tail, f"{msg}: {key}: {got['blocked_reasons'].get(key)} for {why}")
            test.assertLessEqual({got["blocked_reasons"].get(key), why}, start_whys, f"{msg}: {key}")

    def waits(res: dict[str, Any]) -> dict[str, Any]:
        """The summary of the waits, those reasons counted as one when some differ."""
        if not other_why:
            return res["host_waits"]
        hosts = {h: {**e, "why": {k: v for k, v in e["why"].items() if k not in start_whys},
                     "start_whys": sum(v[0] for k, v in e["why"].items() if k in start_whys)}
                 for h, e in res["host_waits"]["hosts"].items()}
        return {**res["host_waits"], "hosts": hosts}

    test.assertEqual(waits(got), waits(want), msg)
    test.assertEqual(got["blocked_reasons"].keys(), want["blocked_reasons"].keys(), msg)
    test.assertEqual(got["asked_by"].keys(), want["asked_by"].keys(), msg)
    for ask, by in got["asked_by"].items():
        if not by.get("least"):
            test.assertEqual(by, want["asked_by"][ask], f"{msg}: {ask}")
    # a start's placement is its row of `placed`
    for what in want.keys() - {"placed", "starts", "blocked_reasons", "asked_by", "host_waits"}:
        test.assertEqual(got[what], want[what], f"{msg}: {what}")
    return marked


def plain_plan(**kw: Any) -> PlanResult:
    with mock.patch.object(scheduler, "_Placement", PlainPlacement):
        return plan(**kw)


# ------------------------------------------------------------------
# Seeded plans
# ------------------------------------------------------------------

HOSTS = ("m0", "m1", "m2", "m3")
CHECKOUTS = (None, "/c/a", "/c/b")


def memory(rng: random.Random) -> dict[str, Any]:
    """The memory of an estimate: alone, or a private reservation with its checkout's mapped files."""
    typical = rng.choice([0.5, 1.0, 2.0, round(rng.uniform(0.3, 6.0), 3)])
    bound = typical * rng.choice([1.0, 1.5, 2.5])
    out: dict[str, Any] = {"typical_gib": typical, "bound_gib": bound, "mean_gib": rng.choice([None, typical * 0.6])}
    checkout = rng.choice(CHECKOUTS)
    if checkout is not None:
        mapped = rng.choice([0.5, 2.0, 5.0])
        out.update(checkout=checkout, mapped_gib=mapped, combined_typical_gib=typical + mapped,
                   combined_bound_gib=bound + mapped, combined_mean_gib=out["mean_gib"])
    return out


def cores(rng: random.Random, whole: bool) -> float:
    return float(rng.choice([1, 1, 2, 4])) if whole else rng.choice([0.7, 1.1, 1.3, round(rng.uniform(0.25, 5.0), 3)])


def case(seed: int) -> dict[str, Any]:
    """The arguments of one plan. Made anew for each plan, so that no two share an object."""
    rng = random.Random(seed)
    whole = seed % 3 == 0  # whole cores wait for the ends of runs that count fractions: exact fits
    hosts = HOSTS[:rng.randint(1, 4)]
    workers, running = [], []
    for h in hosts:
        budget = float(rng.choice([4, 8, 16]))
        runs = [RunningShardView(
            job_id=f"busy{i % 2}", shard_id=f"{h}-{i}", who="bob", team=rng.choice(["default", "other"]), prio="medium",
            writes=[], pools={"exclusive": 1} if i == 0 and rng.random() < 0.05 else {},
            mem_gib=(mem := round(rng.uniform(0.2, 4.0), 3)), counted_cores=round(rng.uniform(0.05, 3.0), 4),
            started_at=NOW - rng.choice([10.0, 50.0]), expected_s=float(rng.choice([20, 60, 60, 120, 300])), worker=h,
            mapped_resident_gib=rng.choice([0.0, mem / 2, 4.0]), **memory(rng)) for i in range(rng.randint(0, 9))]
        if len(runs) > 2 and rng.random() < 0.3:
            # The run that holds the checkout's mapped files ends first and frees little: the others
            # are then charged for them, and what was admitted before that end is not after it.
            shared = {"checkout": "/c/a", "mapped_gib": 6.0, "typical_gib": 0.5, "bound_gib": 0.5, "mean_gib": None,
                      "combined_typical_gib": 6.5, "combined_bound_gib": 6.5, "combined_mean_gib": None}
            runs = [dataclasses.replace(r, **shared, mapped_resident_gib=0.0 if i else 6.0, mem_gib=0.2,
                                        started_at=NOW - 10.0, expected_s=11.0 + 20.0 * i) for i, r in enumerate(runs)]
        running += runs
        workers.append(WorkerView(
            name=h, allow_exclusive=rng.random() < 0.7, checkouts=rng.random() < 0.97, cpu_budget=budget,
            cpu_used=sum(r.counted_cores for r in runs), avail_room_gib=rng.choice([2.0, 8.0, 20.0, 60.0]), running=runs,
            backpressure="cpu" if rng.random() < 0.1 else None, max_starts=rng.choice([None, 0, 2]),
            capabilities=frozenset({"node"} if rng.random() < 0.6 else ()),
            only=frozenset({"node"} if rng.random() < 0.1 else ())))
    jobs = []
    for j in range(rng.randint(2, 7)):
        kind = rng.choice(["plain"] * 4 + ["build"] * 5 + ["pinned", "pinned", "writes", "writes", "needs", "exclusive"])
        shards = [_spec(f"T{i}", expected_s=30.0, after=["B"] if kind == "build" else None,
                        writes=[f"{WS}/out{i % 3}"] if kind == "writes" else None) for i in range(rng.randint(1, 24))]
        if kind == "exclusive":
            shards = [{**shards[0], "pools": {"exclusive": 1}}]
        if kind == "needs":
            shards = [{**s, "requires": ["node"]} for s in shards]
        if kind == "build":
            shards.insert(0, _spec("B", kind="build", writes=[f"{WS}/out"]))
        job = _job(f"j{j}", shards, states={"B": "done"})
        job.update(prio=rng.choice(["high", "medium", "medium", "low"]), who=rng.choice(["alice", "bob"]),
                   created_at=NOW - rng.randint(1, 500))
        if kind == "pinned":
            job["manifest"]["pin"] = {"host": rng.choice([*hosts, "away"]), "reason": "test"}
        if kind == "build":
            job["build_hosts"] = []
            for h in hosts:
                state = rng.choice(["done", "done", "running", "pending", "failed", None, None, None, None])
                if state is None:
                    continue
                iid = instance_id("B", h)
                job["build_hosts"].append({"build_id": "B", "host": h, "run": iid, "state": state,
                                           **({"source": "tree1", "out_bytes": 10**6} if state == "done" else {})})
                if state == "pending":  # asked for there: its row waits, bound to the host
                    job["shards"].append({"shard_id": iid, "instance_of": "B", "state": "ready", "ready_at": NOW - 5.0})
                if state == "running":
                    r = RunningShardView(job_id=job["id"], shard_id=iid, who=job["who"], team="default", prio=job["prio"],
                                         writes=[], pools={}, bound_gib=1.0, mem_gib=0.5, counted_cores=1.0,
                                         started_at=NOW - 5.0, expected_s=float(rng.choice([30, 200])), worker=h)
                    running.append(r)
                    next(w for w in workers if w.name == h).running.append(r)
        jobs.append(job)
    # Where a host may fetch a build's outputs from: one that has them, packed now, in 15 s, or not asked.
    done = {j["id"]: [r["host"] for r in j.get("build_hosts") or [] if r["state"] == "done"] for j in jobs}
    sources = {j["id"]: (rng.choice(done[j["id"]]), rng.choice([None, None, 0.0, 15.0])) for j in jobs if done[j["id"]]}

    def estimate(c: Any, worker: str | None) -> PlanEstimate:
        r = random.Random(f"{seed}/{c.job_id}/{c.shard_id}/{worker}")
        # A build takes long and its archive's rows do not, so a host may rather fetch what it lacks.
        expected_s = 400.0 if c.shard_id == "B" else 5.0 if "@" in c.shard_id else float(r.choice([5, 30, 30, 60, 300]))
        return PlanEstimate(cores=cores(r, whole), expected_s=expected_s, **memory(r))

    def fetch_from(job_id: str, _build: str, host: str) -> tuple[str, float | None] | None:
        src = sources.get(job_id)
        return None if src is None or src[0] == host else src

    return {"jobs": jobs, "running": running, "accounts": Accounts(aged_dispatches=1), "history": History(), "now": NOW, "workers": workers,
            "cfg": QueueConfig(max_starts_per_tick=0, job_cap=rng.choice([None, None, 3]), aging_s=rng.choice([180.0, 40.0])),
            "estimate": estimate,
            "fetch_from": fetch_from if seed % 2 else None}


def backlog(waiting: int) -> dict[str, Any]:
    """The arguments of a plan with `waiting` tasks ready on three hosts with some cores free. Half of
    the jobs' tasks come after a chain of builds made on one host, which the others may fetch."""
    rng = random.Random(9233)
    hosts, chain = HOSTS[:3], [f"B{b}" for b in range(6)]
    workers = []
    for h in hosts:
        runs = [RunningShardView(
            job_id="busy", shard_id=f"{h}-{i}", who="bob", team="default", prio="medium", writes=[], pools={},
            mem_gib=1.0, counted_cores=round(rng.uniform(0.3, 2.0), 4), started_at=NOW - rng.uniform(1.0, 60.0),
            expected_s=rng.uniform(20.0, 300.0), worker=h, **memory(rng)) for i in range(12)]
        workers.append(WorkerView(name=h, checkouts=True, cpu_budget=22.0, cpu_used=sum(r.counted_cores for r in runs),
                                  avail_room_gib=60.0, running=runs))
    jobs: list[dict[str, Any]] = []
    made_on: dict[str, str] = {}
    while waiting > 0:
        n, jid = min(waiting, rng.randint(20, 120)), f"j{len(jobs)}"
        waiting -= n
        builds = chain if len(jobs) % 2 else []
        job = _job(jid, [*(_spec(b, kind="build", writes=[f"{WS}/{b}"], after=chain[:i][-1:]) for i, b in enumerate(builds)),
                         *(_spec(f"T{i}", after=builds) for i in range(n))], states=dict.fromkeys(builds, "done"))
        job["created_at"] = NOW - rng.randint(1, 500)
        if builds:
            made_on[jid] = rng.choice(hosts)
            job["build_hosts"] = [{"build_id": b, "host": made_on[jid], "run": instance_id(b, made_on[jid]), "state": "done",
                                   "source": "tree1", "out_bytes": 10**6} for b in builds]
        jobs.append(job)

    def estimate(c: Any, worker: str | None) -> PlanEstimate:
        r = random.Random(f"{c.job_id}/{c.shard_id}/{worker}")
        return PlanEstimate(cores=cores(r, False), expected_s=r.uniform(5.0, 200.0), **memory(r))

    def fetch_from(job_id: str, _build: str, host: str) -> tuple[str, float | None] | None:
        return None if made_on[job_id] == host else (made_on[job_id], None)

    return {"jobs": jobs, "running": [r for w in workers for r in w.running], "accounts": Accounts(), "history": History(),
            "now": NOW, "workers": workers, "cfg": QueueConfig(max_starts_per_tick=0), "estimate": estimate,
            "fetch_from": fetch_from}


class TestBacklog(unittest.TestCase):
    WAITING = 2500

    def test_a_long_backlog_is_placed_as_the_plain_one_with_few_sums(self) -> None:
        """2,500 waiting: every result is the plain one. The cores of a host are summed again only
        after a placement there, not for each shard that asks: that made a tick quadratic (#9233)."""
        met: collections.Counter[str] = collections.Counter()

        class Counted(scheduler._Placement):
            def _free_cores(self, w: Any) -> list[float]:
                met["asked"] += 1
                met["summed"] += w.host not in self.free_cores
                return super()._free_cores(w)

            def _pack_end_s(self, job_id: str, b: str, src: str) -> float | None:
                met["packs"] += 1
                return super()._pack_end_s(job_id, b, src)

        with mock.patch.object(scheduler, "_Placement", Counted):
            got = decided(plan(**backlog(self.WAITING)))
        want = decided(plain_plan(**backlog(self.WAITING)))
        for what, value in want.items():
            self.assertEqual(got[what], value, what)
        self.assertGreaterEqual(len(want["placed"]), self.WAITING)
        self.assertGreater(len(want["starts"]), 3)
        self.assertGreater(met["packs"], 100)
        self.assertGreater(met["asked"], 2 * self.WAITING, dict(met))
        self.assertLessEqual(met["summed"], self.WAITING + 3, dict(met))


def one_host_backlog(waiting: int) -> dict[str, Any]:
    """The arguments of a plan of the shape of a measured one (#9335): 89 % of the waiting shards may run on
    one of three hosts only (their jobs are pinned to it), three jobs hold nearly all, each shard comes after two
    builds and is a command of its own, and some of the shards any host may run come between and after them."""
    kw = backlog(0)
    rng, hosts = random.Random(9335), HOSTS[:3]
    builds = ["B0", "B1"]
    free = waiting // 9
    for j, (n, pin) in enumerate([((waiting - free) * 58 // 100, "m0"), ((waiting - free) * 42 // 100, "m0"), (free, None)]):
        job = _job(f"big{j}", [*(_spec(b, kind="build", writes=[f"{WS}/{b}"], after=builds[:i]) for i, b in enumerate(builds)),
                               *({**_spec(f"T{i}", after=builds), "cmd": ["test", str(j), str(i)], "profile": f"suite{j}",
                                  "key_exact": f"cmd:{j}:{i}", "key_family": f"fam:{j}"} for i in range(n))],
                   states=dict.fromkeys(builds, "done"))
        job.update(created_at=NOW - 100.0, build_hosts=[
            {"build_id": b, "host": h, "run": instance_id(b, h), "state": "done", "source": "tree1", "out_bytes": 10**6}
            for b in builds for h in (hosts if pin is None else [pin])])
        if pin is not None:
            job["manifest"]["pin"] = {"host": pin, "reason": "test"}
        for sh in job["shards"]:
            sh["ready_at"] = NOW - rng.uniform(1.0, 100.0)
        kw["jobs"].append(job)
    kw["fetch_from"] = None
    return kw


class TestOneHostBacklog(unittest.TestCase):
    WAITING = 2500
    TICKS = 3

    def test_with_the_learned_model(self) -> None:
        """The same over ticks with the queue's own estimator: a warm memo, runs of half the commands in the
        history, new weights and moved margins each tick. The estimates kept for the next tick are the
        plain plan's too. Set `BENCH` to print the time of placement, plain and not."""
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        rng, spent = random.Random(9335), collections.defaultdict(list)
        cfg = load_config(home=Path(td.name), allow_unsafe_fs=True)
        qcfg = cfg.queues[QUEUE] = QueueConfig(predictor="model", ramp_s=0.0, max_starts_per_tick=0)
        kw = one_host_backlog(self.WAITING)
        history = History([
            {"key_exact": s["key_exact"], "key_family": s["key_family"], "anon_gib": rng.uniform(0.5, 4), "mean_gib": 0.8, "typ_gib": 1.2,
             "mean_cores": rng.uniform(0.3, 3), "wall_s": rng.uniform(5, 200), "exit_code": 0, "id": i, "recorded_at": NOW - 5000 + i}
            for i, s in enumerate(s for j in kw["jobs"] for s in j["manifest"]["shards"][::2])], qcfg)
        attempts = {(j["id"], s["shard_id"]): 1 for j in kw["jobs"] for s in j["shards"]}
        tiny_weights(cfg.home, rng, 1)
        ests = [Estimator(cfg, qcfg, QUEUE, MachineNames()) for _ in range(2)]
        for e in ests:
            self.addCleanup(e.close)
        marked = 0
        for tick in range(self.TICKS):
            scores = [(rng.uniform(1, 2), rng.uniform(1, 2), rng.uniform(60, 120)) for _ in range(60)]
            tiny_weights(cfg.home, rng, 2 + tick)
            results = []
            for name, e, planner in (("plain", ests[0], plain_plan), ("placed", ests[1], plan)):
                for i, score in enumerate(scores):
                    e.switch.calibrator.add(NOW - 300 + 60 * tick + i, (1.0, 2.0, 1.0, 2.0, 60.0, 120.0, 1.0, 2.0), score)
                fn_ms: dict[str, list[float]] = {}
                stats: dict[str, Any] = {}
                e.prepare(history, NOW, attempts, stats)
                self.assertEqual(stats["src"], "model")
                results.append(decided(planner(**{**one_host_backlog(self.WAITING), "history": history, "cfg": qcfg,
                                                  "estimate": e.estimate, "fn_ms": fn_ms})))
                spent[name].append(round(fn_ms["_Placement.run"][0]))
            marked += same(self, results[1], results[0], f"tick {tick}")
            self.assertEqual({k: v.est for k, v in ests[1]._memo.items()}, {k: v.est for k, v in ests[0]._memo.items()})
        self.assertGreater(marked, 0.5 * self.TICKS * self.WAITING)
        if os.environ.get("BENCH"):
            print(f"placement of {self.WAITING} waiting, ms by tick: {dict(spent)}")

    def test_the_tail_behind_one_host_is_not_simulated(self) -> None:
        """Most of a backlog waits for one host: what a plan decides is the plain one's, but only the first of
        those shards, `TAIL_S` of work, extend the host's memory and cores ahead (it was all of them)."""
        met: collections.Counter[str] = collections.Counter()

        class Counted(scheduler._Placement):
            def _record_end(self, w: Any, c: Any, start_s: float, run_s: float) -> None:
                met[w.host] += 1
                super()._record_end(w, c, start_s, run_s)

        with mock.patch.object(scheduler, "_Placement", Counted):
            got = decided(plan(**one_host_backlog(self.WAITING)))
        want = decided(plain_plan(**one_host_backlog(self.WAITING)))
        marked = same(self, got, want)
        on = collections.Counter(p["host"] for p in want["placed"].values())
        self.assertGreater(on["m0"], 0.85 * self.WAITING)
        self.assertGreater(on["m1"] + on["m2"], 100)
        self.assertGreater(len(want["starts"]), 3)
        self.assertGreater(marked, 0.5 * self.WAITING, dict(met))
        self.assertLess(met["m0"], 0.35 * self.WAITING, dict(met))


def chain_case(seed: int) -> dict[str, Any]:
    """Twelve shards behind a chain of two builds, of which each of four full hosts has none, one or both, with
    work bound to each host ahead of them: whether a host without the chain joins those that have some of it
    rests on finishes behind tails."""
    rng = random.Random(seed)
    workers = [_view(h, 8.0, _running(h, 8, ends_in_s=float(rng.choice([5, 20, 60, 100])))) for h in HOSTS]
    jobs = []
    for h in HOSTS:
        job = _job(f"on-{h}", [_spec(f"P{i}", expected_s=float(rng.choice([10, 30, 60]))) for i in range(rng.randint(0, 30))])
        job["manifest"]["pin"] = {"host": h, "reason": "test"}
        job["created_at"] = 800.0
        jobs.append(job)
    builds = [{**_spec(b, kind="build", expected_s=float(rng.choice([5, 20, 50])), writes=[f"{WS}/{b}"], after=after),
               "bound_outputs": True} for b, after in (("B1", []), ("B2", ["B1"]))]
    chain = _job("j", [*builds, *(_spec(f"T{i}", after=["B2"], expected_s=20.0) for i in range(12))],
                 states={"B1": "done", "B2": "done"})
    has = [rng.choice([0, 1, 2]) for _ in HOSTS]
    if 2 not in has:
        has[rng.randrange(len(HOSTS))] = 2
    chain["build_hosts"] = [{"build_id": b, "host": h, "state": "done", "run": instance_id(b, h)}
                            for h, n in zip(HOSTS, has) for b in ("B1", "B2")[:n]]
    return dict(jobs=[*jobs, chain], running=[r for w in workers for r in w.running], accounts=Accounts(), history=History(),
                cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers)


class TestSeededPlans(unittest.TestCase):
    def test_a_host_joins_a_chain_as_in_the_plain_plan(self) -> None:
        marked = joined = 0
        for seed in range(150):
            want = decided(plain_plan(**chain_case(seed)))
            with mock.patch.object(scheduler, "TAIL_S", 0.0), mock.patch.object(scheduler, "TAIL_STEP", 1):
                marked += same(self, decided(plan(**chain_case(seed))), want, f"seed {seed}")
            joined += any(b == "B1" for _, b, _ in want["host_builds"])
        self.assertGreater(marked, 1000)
        self.assertGreater(joined, 10)

    def test_every_plan_is_the_plain_one(self) -> None:
        seen: collections.Counter[str] = collections.Counter()
        MET.clear()
        for seed in range(400):
            got, want = decided(plan(**case(seed))), decided(plain_plan(**case(seed)))
            seen["marked"] += same(self, got, want, f"seed {seed}")
            # The same with a tail from the first shard placed on, simulated one at a time.
            with mock.patch.object(scheduler, "TAIL_S", 0.0), mock.patch.object(scheduler, "TAIL_STEP", 1):
                seen["marked at once"] += same(self, decided(plan(**case(seed))), want, f"seed {seed}, tail at once")
            seen.update({k: len(want[k]) for k in ("starts", "placed", "host_builds", "fetch", "packs", "wanted", "build_failed",
                                                   "draining")})
            seen.update(why.split(":")[0] for why in want["blocked_reasons"].values())
            seen["aged"] += want["aged_hold_for"] is not None
        # The plans held what they are to compare: each result, each kind of wait, and the fits and
        # memories on which a cheaper form could differ.
        seen.update(MET)
        few = {what: (seen[what], least) for what, least in {
            "starts": 500, "placed": 5000, "host_builds": 80, "fetch": 20, "packs": 10, "wanted": 100, "draining": 50, "aged": 10,
            "cpu": 100, "mem": 100, "host-build": 100, "pinned": 100, "writes": 50, "drain-for-exclusive": 100,
            "cores fit but for rounding": 20, "memory decides": 100, "memory decides a pack": 10,
            "admission not monotone": 1, "marked at once": 500}.items() if seen[what] < least}
        self.assertEqual(few, {}, dict(seen))

    def test_the_timers_change_no_plan(self) -> None:
        """A plan with its functions timed is the one without; each part's calls are what it did."""
        cases = [lambda seed=seed: case(seed) for seed in range(60)] + [lambda: one_host_backlog(600), lambda: backlog(300)]
        seen: collections.Counter[str] = collections.Counter()
        for i, make in enumerate(cases):
            fn_ms: dict[str, list[float]] = {}
            with self.subTest(case=i):
                self.assertEqual(decided(plan(**make(), fn_ms=fn_ms)), decided(plan(**make())))
            for name, (wall, cpu, calls) in fn_ms.items():
                self.assertGreaterEqual(min(wall, cpu), 0.0)
                seen[name] += int(calls)
        for name in ("estimates", "ready_times", "memory_walk", "core_sums", "memory_search", "tail", "tail_left"):
            self.assertGreater(seen[name], 0, name)

    def test_why_no_host_takes_a_shard_is_a_label_only(self) -> None:
        """What `_Plan._no_host_reason` says decides nothing: with any other word in its place, every
        other result is the same. A placed shard has a host that may run it, so it never waits for
        one (`only:<host>:<names>`, `no-worker`): where that host drains, it says so."""
        labels = {"blocked_reasons", "only_hosts", "host_waits"}
        seen: collections.Counter[str] = collections.Counter()
        for seed in range(400):
            got = decided(plan(**case(seed)))
            with mock.patch.object(scheduler._Plan, "_no_host_reason", lambda self, c: "a-label"):
                want = decided(plan(**case(seed)))
            for res in (got, want):  # why a build's host does not take it now is such a label too
                res["asked_by"] = {ask: {k: v for k, v in by.items() if k != "not_now"} for ask, by in res["asked_by"].items()}
            for what in got.keys() - labels:
                self.assertEqual(got[what], want[what], f"seed {seed}: {what}")
            self.assertEqual(got["blocked_reasons"].keys(), want["blocked_reasons"].keys(), f"seed {seed}")
            for key, why in got["blocked_reasons"].items():
                if want["blocked_reasons"][key] == "a-label":
                    placed = key in got["placed"]
                    seen[f"{why.split(':')[0]}, {'placed' if placed else 'not placed'}"] += 1
                    if placed:
                        self.assertEqual(why, "drain-for-exclusive", f"seed {seed}: {key}")
                else:
                    self.assertEqual(why, want["blocked_reasons"][key], f"seed {seed}: {key}")
        self.assertGreater(seen["drain-for-exclusive, placed"], 100, dict(seen))
        self.assertGreater(seen["drain-for-exclusive, not placed"], 100, dict(seen))
        self.assertGreater(seen["only, not placed"], 0, dict(seen))


# ------------------------------------------------------------------
# The ticks of a dispatcher with the learned model
# ------------------------------------------------------------------

QUEUE = "default"
TINY = Dims(buckets=16, embed=3, profiles=4, machines=4, machine_dim=2, hidden=5)
FAMILIES = ("lean", "suite", "bench")


def tiny_weights(home: Path, rng: random.Random, steps: int) -> None:
    """New weights of a tiny model, as the trainer writes them."""
    # the peak: 1.2 and 2 GiB, as differences to the history's 2 and 4 GiB of a new command
    out = {"b2": [math.log1p(v) for v in (0.8, 1.2, 1.0, 1.6, 60.0, 120.0, 1.2, 2.0)],
           "b3": [math.log1p(1.2) - math.log1p(2.0), math.log1p(2.0) - math.log1p(4.0)]}
    blocks: dict[str, list[float]] = {}
    for name, n in TINY.sections():
        blocks[name] = (blocks["w2"][6 * TINY.hidden:] if name == "w3"
                        else out.get(name) or [rng.uniform(-0.3, 0.3) for _ in range(n)])
    write_weights(weights_path(home, QUEUE), TINY, [v for b in blocks.values() for v in b], written_at=time.time(), steps=steps)


def plain_model_estimate(pred: Any, raw: Any, spec: dict[str, Any], history: History) -> PlanEstimate:
    """The plan estimate of a calibrated roll, everything read from the history for it alone."""
    if history.cfg.memory_predictor == "history":
        typical, bound, _ = history.shard_mem_profile_gib(spec)
        mean = history.mem_mean_gib(history.memory_key(spec), spec["key_family"])
        src = "model (history memory)"
    else:
        typical = max(0.25, float(pred[6]))
        reserved = history.shard_reservation_gib(spec, typical)
        bound = max(0.5, typical, float(pred[7]) if reserved is None else reserved)
        typical, bound, _ = scheduler.declared_mem_gib(typical, bound, "model", spec.get("mem_gib"))
        bound = max(bound, history.censored_floor_gib(spec))
        mean = float(pred[0])
        src = "model"
    combined = typical, bound, mean
    private = scheduler._private_plan_memory_with_level(history, spec, bound)
    if private is None:
        kept, mapped, charge, level = (None, None, None), None, None, None
    else:
        kept = combined
        typical, bound, mean, mapped, charge, level = private
        src = "private"
    measured = history.measured_cores(spec["key_exact"], spec["key_family"], spec["cores"]) or 0.0
    return PlanEstimate(typical_gib=typical, bound_gib=bound, mean_gib=mean, cores=max(float(pred[2]), measured),
                        expected_s=float(pred[4]), src=src, raw=tuple(float(v) for v in raw), mapped_gib=mapped,
                        checkout=charge, combined_typical_gib=kept[0], combined_bound_gib=kept[1], combined_mean_gib=kept[2],
                        level=level)


class PlainEstimates:
    """The estimates of the waiting shards by the learned model, each made for its machine alone. It
    keeps its own rolls from tick to tick, beside those of `est`, whose weights, margins and
    neighbours it reads."""

    def __init__(self, est: Estimator) -> None:
        self.est = est
        self.memo: dict[tuple[Any, ...], _Kept] = {}
        self.rolled = 0
        self.read = 0  # kept rolls read again

    def tick(self, pred: Any, history: History, attempts: dict[tuple[str, str], int]) -> Any:
        neighbours: dict[str, Any] = {}
        stamp = self.est.switch.weights_stamp
        memo = self.memo = {k: v for k, v in self.memo.items() if attempts.get((k[0], k[1])) == k[2]}
        old = [(v.made, k) for k, v in memo.items() if v.stale or v.stamp != stamp]
        refresh = {k for _, k in heapq.nsmallest(estimator.REFRESH_ROLLS, old, key=lambda x: x[0])}
        margins = pred.calibrator.margins(pred.now)

        def read(raw: Any, spec: dict[str, Any]) -> PlanEstimate:
            return plain_model_estimate(calibrated(raw, margins), raw, dict(spec), history)

        def estimate(cand: Any, worker: str | None) -> PlanEstimate:
            machine, spec = str(worker), cand.spec
            key = (cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), machine)
            version = history.shard_inputs_version(spec)
            got = memo.get(key)
            again = got is None or key in refresh
            if got is not None and not again and got.version == version and got.margins == margins:
                return got.est
            if got is not None and got.version == version and not got.stale:
                d = got.default
            else:
                d = default_estimate(history, spec)
            if got is not None and not again:
                memo[key] = got = got._replace(version=version, margins=margins, est=read(got.raw, spec), stale=got.default != d)
                self.read += 1
                return got.est
            if machine not in neighbours:
                neighbours[machine] = self.est.neighbours.running(machine, ("", ""))
            raw = pred.roll(spec, model_tokens(spec), machine, neighbours[machine], d)
            refresh.discard(key)
            self.rolled += 1
            memo[key] = _Kept(stamp, d, self.rolled, raw, version, margins, read(raw, spec), False)
            return memo[key].est

        return estimate


class Server:
    """A build server that runs what it is told; its longest run ends when `tick` says so."""

    def __init__(self, store: LocalStore, name: str, budget: float, room_gib: float, rng: random.Random) -> None:
        self.store, self.name, self.budget, self.room_gib, self.rng = store, name, budget, room_gib, rng
        self.runs: dict[str, dict[str, Any]] = {}
        self.receipts: dict[str, dict[str, Any]] = {}

    def tick(self, *, end: bool = False) -> None:
        cmd = self.store.get_queue_meta(QUEUE, worker_cmd_key(self.name)) or {}
        for tok in cmd.get("ack_receipts") or []:
            self.receipts.pop(tok, None)
        for tok, run in (cmd.get("run") or {}).items():
            if tok not in self.receipts:
                self.runs.setdefault(tok, run)
        self.runs = {t: r for t, r in self.runs.items() if t in (cmd.get("run") or {})}
        if end and self.runs:
            tok = next(iter(self.runs))
            del self.runs[tok]
            self.receipts[tok] = {"exit_code": 0, "wall_s": self.rng.uniform(5, 200), "cpu_s": self.rng.uniform(5, 300),
                                  "peak_gib": self.rng.uniform(0.5, 4), "mean_gib": self.rng.uniform(0.3, 2)}
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), {
            "name": self.name, "t": time.time(), "seen_cmd_t": float(cmd.get("t") or 0.0), "containment": "fake",
            "cpu_budget": self.budget, "mem_avail_gib": self.room_gib, "avail_room_gib": self.room_gib, "backpressure": None,
            "max_starts_per_tick": 0, "exclusive": self.name == "m0", "receipts": self.receipts,
            "checkouts": {"url": "ssh://coordinator/git"}, "trees": {},
            "units": {t: {"alive": True, "mem_gib": 0.7, "cpu_s": 5.0, "ema_cores": self.rng.uniform(0.3, 2.0)} for t in self.runs}})


class TestTicks(unittest.TestCase):
    TICKS = 14

    def run_ticks(self, runs: int = 4, **qcfg: Any) -> collections.Counter[str]:
        """A working queue: runs end, new weights come and jobs are submitted while others wait. Each
        tick's plan is compared with the plain one of the same store state and `PlainEstimates`, and
        so are the estimates kept for the next tick. `runs`: how often the commands with runs have run.
        Returns what was compared."""
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        root, rng = Path(td.name), random.Random(5)
        ws = root / "ws"
        ws.mkdir()
        cfg = load_config(home=root / "home", allow_unsafe_fs=True)
        cfg.queues[QUEUE] = QueueConfig(predictor="model", ramp_s=0.0, max_starts_per_tick=0, busy_core_h=1e9,
                                        pin_teams=["default"], **qcfg)
        cfg.home.mkdir(parents=True, exist_ok=True)

        def weights(steps: int) -> None:
            tiny_weights(cfg.home, rng, steps)

        weights(1)
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        t = time.time()
        c = Cluster(store, cfg, root, queue_name=QUEUE, lock=False, coordinator=False)
        self.addCleanup(c.close)
        est = c.disp.estimator
        self.addCleanup(est.close)
        for i in range(60):
            est.switch.calibrator.add(t - 3000 + i, (1.0, 2.0, 1.0, 2.0, 60.0, 120.0, 1.0, 2.0),
                                            (rng.uniform(1, 2), rng.uniform(1, 2), rng.uniform(60, 120)))
        servers = [Server(store, f"m{i}", b, r, rng) for i, (b, r) in enumerate([(8.0, 12.0), (6.0, 30.0), (4.0, 6.0)])]
        for s in servers:
            s.tick()

        def submit(jid: str, n: int, *, build: bool = False, **manifest: Any) -> None:
            shards: list[dict[str, Any]] = [{"id": "B", "kind": "build", "outputs": ["o"], "cmd": ["make", jid], "cores": 2,
                                             "expected_s": 60}] if build else []
            for i in range(n):
                fam = FAMILIES[i % 3]
                shards.append({"id": f"T{i}", "after": ["B"] if build else [], "cmd": ["run", fam, str(i % 40)], "profile": fam,
                               "cores": [1, 1, 2, 4][i % 4], "expected_s": [30, 60, 120][i % 3], "idempotent": True,
                               **({"mem_gib": 2.0} if i % 5 == 0 else {}),
                               **({"pools": {"exclusive": 1}} if manifest.get("exclusive") else {})})
            m, _ = validate_manifest({"workspace": str(ws), "shards": shards}, base_dir=ws, queue_cfg=cfg.queue_config(QUEUE))
            if "pin" in manifest:
                m["pin"] = {"host": manifest["pin"], "reason": "test"}
            store.submit_job(job_id=jid, queue_name=QUEUE, who=rng.choice(["alice", "bob"]), team="default",
                             prio=rng.choice(["medium", "low"]), label=jid, manifest=with_commit(m, ws))

        seen: collections.Counter[str] = collections.Counter()
        plain, plain_estimate = PlainEstimates(est), None
        real_read = ModelPredictor.from_roll

        def read(pred: Any, *a: Any) -> PlanEstimate:
            seen["read"] += 1
            return real_read(pred, *a)

        real_plan, real_estimator = scheduler.plan, est._plan_estimator

        def plan_estimator(pred: Any, src: str, history: History, attempts: Any, stats: Any) -> Any:
            nonlocal plain_estimate
            self.assertEqual(src, "model")
            predicted = plain.tick(pred, history, attempts)

            def estimate(c: Any, worker: str | None) -> Any:  # as `Estimator.estimate` gives a build's
                got = predicted(c, worker)
                return got.of_build(history, c.spec, worker) if is_build(c.spec) else got

            plain_estimate = estimate
            return real_estimator(pred, src, history, attempts, stats)

        def compared(**kw: Any) -> PlanResult:
            accounts = copy.deepcopy(kw["accounts"])
            res = real_plan(**kw)
            want, got = decided(plain_plan(**{**kw, "accounts": accounts, "estimate": plain_estimate})), decided(res)
            seen["marked"] += same(self, got, want)
            # The plain one reads an estimate again with each new margin, and gets the same.
            self.assertEqual(est._memo.keys(), plain.memo.keys())
            for key, kept in plain.memo.items():
                self.assertEqual(est._memo[key]._replace(rests=None), kept, key)
            seen.update(starts=len(want["starts"]), placed=len(want["placed"]), builds=len(want["host_builds"]), plans=1,
                        estimates=len(plain.memo), stale=sum(v.stale for v in plain.memo.values()))
            return res

        submit("j0", 40)
        # Runs of every other command of the shards; the others have none, some not even of their family.
        for i, spec in enumerate(store.get_job("j0")["manifest"]["shards"] * runs):
            if i % 2 == 0 and spec["profile"] != FAMILIES[2]:
                store.record_shard_history(
                    queue_name=QUEUE, key_exact=spec["key_exact"], key_family=spec["key_family"], anon_gib=rng.uniform(0.5, 4),
                    mean_cores=rng.uniform(0.3, 3), wall_s=rng.uniform(5, 200), exit_code=0, recorded_at=t - 5000 + i,
                    mean_gib=0.8, typ_gib=1.2, cpu_contended=False,
                    memory_v1={"private_peak_gib": rng.uniform(0.4, 2), "mapped_peak_gib": 0.4, "source": "rss_adjusted"})
        submit("j1", 30, build=True)
        submit("j2", 6, pin="m1")
        with mock.patch.object(dispatcher, "plan", compared), mock.patch.object(est, "_plan_estimator", plan_estimator), \
                mock.patch.object(estimator, "REFRESH_ROLLS", 40), mock.patch.object(ModelPredictor, "from_roll", read):
            for k in range(self.TICKS):
                if k == 3:
                    submit("j3", 1, exclusive=True)
                    submit("j4", 20, build=True)
                if k % 3 == 2:
                    weights(2 + k)
                for s in servers:
                    s.tick(end=k % 2 == 1)
                c.disp.tick()
        self.assertEqual(seen["plans"], self.TICKS)
        seen["rolls"] = plain.rolled
        seen["not read again"] = plain.rolled + plain.read - seen["read"]
        for what, least in {"starts": 20, "placed": 300, "builds": 1, "rolls": 300, "estimates": 1500, "stale": 10}.items():
            self.assertGreaterEqual(seen[what], least, f"{what}: {dict(seen)}")
        return seen

    def test_memory_from_the_model(self) -> None:
        with mock.patch.object(scheduler, "TAIL_S", 0.0):  # with a tail behind the pinned job's host
            self.assertGreater(self.run_ticks()["marked"], 10)

    def test_memory_from_the_history_with_private_admission(self) -> None:
        self.run_ticks(memory_predictor="history", private_memory_admission=True)

    def test_with_a_spread(self) -> None:
        """The commands have run often enough for a spread: their reservation comes from it, and a margin
        that moves changes no estimate of them."""
        for qcfg in ({}, {"private_memory_admission": True}, {"memory_predictor": "history", "private_memory_admission": True}):
            with self.subTest(**qcfg):
                self.assertGreater(self.run_ticks(runs=20, **qcfg)["not read again"], 100)


if __name__ == "__main__":
    unittest.main()
