# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Placement per shard, queue-aware (docs/scheduling.md, "Placement"): each ready shard goes to the host
where it would finish first, start = max(drain, ready) plus its predicted duration there, drain
being the core-seconds ahead of it on that host over the host's cores and ready the time until the
build outputs it needs are there; an exact tie goes to the host with more free cores; a shard is
placed again each tick until it starts, and a started one never moves; build times come from the
history of the command, whatever host ran it. Pure plans over the coordinator's worker and one
other."""

from __future__ import annotations

import math
import random
import unittest
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue import scheduler
from dasteam.queue.scheduler import (
    Accounts,
    CandidateShard,
    History,
    PlanEstimate,
    PlanResult,
    RunningShardView,
    WorkerView,
    instance_id,
    plan,
)
from cluster import COORDINATOR

NOW = 1000.0
WS = "/ws"
# The job's commit, as submit records it (`source.Snapshot.manifest_source`): a worker runs a
# shard only in a checkout of one.
COMMIT = {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS}


def _spec(sid: str, *, kind: str = "task", cores: int = 1, expected_s: float = 30.0,
          writes: list[str] | None = None, after: list[str] | None = None, cwd: str = WS) -> dict[str, Any]:
    if writes is None:
        writes = [WS] if kind == "build" else []
    return {"id": sid, "kind": kind, "cmd": ["echo", sid], "cwd": cwd, "cores": cores, "expected_s": expected_s,
            "mem_gib": 0.5, "writes": writes or [], "pools": {}, "after": after or [], "requires": [],
            "key_exact": f"cmd:{sid.rstrip('0123456789')}", "key_family": f"fam:{sid.rstrip('0123456789')}"}


def _source(specs: list[dict[str, Any]]) -> dict[str, Any]:
    """The job's commit as submit records it: with its writers' writes, which come back as results."""
    return {**COMMIT, "writes": {s["id"]: list(s["writes"]) for s in specs if s.get("kind") != "build" and s.get("writes")}}


def _job(jid: str, specs: list[dict[str, Any]], states: dict[str, str] | None = None,
         running: bool = False) -> dict[str, Any]:
    states = states or {}
    return {"id": jid, "state": "running" if running else "queued", "prio": "medium", "who": "alice",
            "team": "default", "created_at": 900.0,
            "manifest": {"workspace": WS, "source": _source(specs), "shards": specs},
            "shards": [{"shard_id": s["id"], "state": states.get(s["id"], "ready"), "ready_at": 900.0}
                       for s in specs]}


def _running(name: str, n: int, *, ends_in_s: float, cores: float = 1.0) -> list[RunningShardView]:
    return [RunningShardView(job_id="busy", shard_id=f"r{i}", who="bob", team="default", prio="medium",
                             writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=cores,
                             started_at=NOW - 10.0, expected_s=10.0 + ends_in_s, worker=name)
            for i in range(n)]


def _view(name: str, cores: float, running: list[RunningShardView] | None = None, **kw: Any) -> WorkerView:
    running = running or []
    args: dict[str, Any] = dict(
        name=name, allow_exclusive=name == COORDINATOR, checkouts=True, cpu_budget=cores,
        cpu_used=sum(r.counted_cores for r in running), avail_room_gib=60.0, running=running, max_starts=0)
    args.update(kw)
    return WorkerView(**args)


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], *, history: History | None = None,
          built: dict[str, float] | None = None) -> PlanResult:
    """`built`: where every build of the jobs has its outputs (`build_hosts`), by host: 0.0 done
    there, else the seconds its run there has left."""
    running = [r for w in workers for r in w.running]
    for job in jobs if built is not None else []:
        job["build_hosts"] = []
        for spec in job["manifest"]["shards"]:
            if spec.get("kind") != "build":
                continue
            for host, left in built.items():
                run = spec["id"] if left == 0.0 else f"{spec['id']}@{host}"
                job["build_hosts"].append({"build_id": spec["id"], "host": host, "run": run,
                                           "state": "done" if left == 0.0 else "running"})
                if left:
                    running.append(RunningShardView(
                        job_id=job["id"], shard_id=run, who="alice", team="default", prio="medium", writes=[],
                        pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0, started_at=NOW,
                        expected_s=left, worker=host))
    return plan(jobs=jobs, running=running, accounts=Accounts(), history=history or History(),
                cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers)


def _started_on(res: PlanResult) -> dict[str | None, int]:
    out: dict[str | None, int] = {}
    for c in res.starts:
        out[c.worker] = out.get(c.worker, 0) + 1
    return out


# Build outputs on the coordinator only.
BUILT_HOME = {COORDINATOR: 0.0}


def _history(build_s: float) -> History:
    """Runs of the build command `cmd:B` lasting `build_s` (the history has no host)."""
    rows = [{"key_exact": "cmd:B", "key_family": "fam:B", "anon_gib": 0.5, "mean_gib": None, "mean_cores": 1.0,
             "wall_s": build_s, "exit_code": 0, "recorded_at": NOW - 100.0 + i} for i in range(5)]
    return History(rows)


def _memory_candidate(
    cid: str,
    *,
    typical: float = 1.0,
    bound: float = 2.0,
    mean: float | None = 0.5,
    mapped: float | None = None,
    checkout: str | None = None,
    combined_typical: float | None = None,
    combined_bound: float | None = None,
    exclusive: bool = False,
) -> CandidateShard:
    spec = _spec(cid)
    spec["pools"] = {"exclusive": 1} if exclusive else {}
    est = PlanEstimate(
        typical_gib=typical, bound_gib=bound, mean_gib=mean, cores=0.0, expected_s=30.0,
        mapped_gib=mapped, checkout=checkout,
        combined_typical_gib=combined_typical, combined_bound_gib=combined_bound,
        combined_mean_gib=mean if combined_bound is not None else None,
    )
    return CandidateShard(
        job_id="candidate", shard_id=cid, who="alice", team="default", prio="medium", spec=spec,
        ready_at=NOW, bound_gib=bound, need_cores=0.0, expected_s=30.0, typical_gib=typical,
        mean_gib=mean, est=est,
    )


def _work_end(
    worker: WorkerView,
    at_s: float,
    *,
    freed: float,
    typical: float,
    bound: float,
    mean: float | None,
    checkout: str | None = None,
    mapped: float | None = None,
    resident: float = 0.0,
    combined_typical: float | None = None,
    combined_bound: float | None = None,
) -> scheduler._WorkEnd:
    r = _running(str(worker.name), 1, ends_in_s=at_s, cores=0.0)[0]
    r.mem_gib, r.typical_gib, r.bound_gib, r.mean_gib = freed, typical, bound, mean
    r.checkout, r.mapped_gib, r.mapped_resident_gib = checkout, mapped, resident
    r.combined_typical_gib = combined_typical
    r.combined_bound_gib = combined_bound
    r.combined_mean_gib = mean if combined_bound is not None else None
    return scheduler._WorkEnd(at_s, r.mem_item, (r.checkout, r.mapped_gib, r.mapped_resident_gib), r.mem_gib)


def _load(ends: list[scheduler._WorkEnd], cfg: QueueConfig) -> scheduler._MemLoad:
    return scheduler._MemLoad.of([e.mem_item for e in ends], [e.part for e in ends], cfg.mem_pending_factor)


def _binary_memory_s(
    w: WorkerView, c: CandidateShard, work: list[scheduler._WorkEnd], cfg: QueueConfig,
) -> float:
    """The production search, over a walk half of which is there from the start and half added end by end."""
    walk = scheduler._MemWalk(w.avail_room_gib, work[::2], cfg.mem_pending_factor)
    for end in work[1::2]:
        walk.add(end)
    return scheduler._memory_s(w, c, walk=walk, cfg=cfg)


def _linear_memory_s(
    w: WorkerView, c: CandidateShard, work: list[scheduler._WorkEnd], cfg: QueueConfig,
) -> float:
    """The original linear admission walk, independently retaining the first accepting end."""
    work = sorted(work, key=lambda end: end.at_s)
    write_scope = c.write_scope(str(w.name))
    room, i, t = w.avail_room_gib, 0, 0.0
    while True:
        active = work[i:]
        why = scheduler._check_admission(
            c,
            cpu_avail=math.inf,
            avail_room_gib=room,
            load=_load(active, cfg),
            active_writes=[],
            cand_write_scope=write_scope,
            running_pools={},
            total_running_count=len(active),
            worker_running_count=len(active),
            cfg=cfg,
            worker=w.name,
        )
        if why is None:
            return t
        if not active:
            return math.inf
        t = active[0].at_s
        while i < len(work) and work[i].at_s == t:
            room += work[i].freed_gib
            i += 1


class TestBacklog(unittest.TestCase):
    """2026-12-18 00:46 PST: 737 one-core shards waited for one host while the other had 15 free
    cores. Here the coordinator (22 cores) is full for 30 more minutes; mac2 has 16 cores, 1
    busy for a minute."""

    def workers(self) -> list[WorkerView]:
        return [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
                _view("mac2", 16.0, _running("mac2", 1, ends_in_s=60.0))]

    def test_a_backlog_of_a_job_without_builds_spreads_to_the_free_host(self) -> None:
        job = _job("j", [_spec(f"T{i}") for i in range(737)], running=True)
        res = _plan([job], self.workers())
        self.assertEqual(_started_on(res), {"mac2": 15})
        hosts = [p["host"] for p in res.placed.values()]
        # Until the coordinator frees, mac2 takes them all (737 x 30 s over 16 cores < 1800 s).
        self.assertEqual(hosts.count("mac2"), 737)

    def test_a_backlog_behind_a_build_goes_to_the_free_host_which_builds_once(self) -> None:
        # On mac2 (16 cores), B takes 600 s and 600 30 s tasks finish in 600 + 38*30 = 1740 s < 1800 s,
        # so all 600 go to mac2 which builds B once; none starts this tick.
        job = _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(600)]],
                   states={"B": "done"})
        res = _plan([job], self.workers(), history=_history(600.0), built=BUILT_HOME)
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.starts, [])
        self.assertEqual({p["host"] for p in res.placed.values()}, {"mac2"})
        # The first 16 wait for the build, those after them for the cores the first ones take.
        whys = [res.blocked_reasons[k] for k in sorted(res.placed, key=lambda k: res.placed[k]["start_s"])]
        self.assertEqual(whys, ["host-build"] * 16 + ["cpu"] * 584)
        # The first sees the build's whole time, the later ones the build in flight.
        self.assertEqual({p["ready_s"] for p in res.placed.values()}, {600.0})

        # With 737 tasks, mac2's post-build timeline passes 1800 s after 640 tasks (40 waves x 16),
        # so the tail splits back onto the coordinator once it frees at 1800 s with B already done.
        big = _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(737)]],
                   states={"B": "done"})
        res_big = _plan([big], self.workers(), history=_history(600.0), built=BUILT_HOME)
        self.assertEqual(res_big.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res_big.starts, [])
        self.assertEqual({res_big.placed[("j", f"T{i}")]["host"] for i in range(640)}, {"mac2"})
        self.assertIn(COORDINATOR, {res_big.placed[("j", f"T{i}")]["host"] for i in range(640, 737)})

    def test_tasks_that_finish_sooner_at_home_stay_home(self) -> None:
        # The coordinator frees in 10 s; a build on mac2 takes 600 s: nothing moves.
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=10.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(20)]],
                   states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0), built=BUILT_HOME)
        self.assertEqual(res.host_builds, [])
        self.assertEqual({p["host"] for p in res.placed.values()}, {COORDINATOR})


class TestDrain(unittest.TestCase):
    def test_a_later_job_sees_the_queue_of_the_one_ahead_of_it(self) -> None:
        # X's 32 one-core shards of 60 s, ready first, spread over both idle 4-core hosts (16
        # each: 240 s of work ahead on each); Y's shard then starts nowhere before 240 s.
        workers = [_view(COORDINATOR, 4.0), _view("mac2", 4.0)]
        x = _job("x", [_spec(f"X{i}", expected_s=60.0) for i in range(32)])
        y = dict(_job("y", [_spec("Y1", expected_s=60.0)]), created_at=950.0)
        y["shards"][0]["ready_at"] = 950.0
        res = _plan([x, y], workers)
        self.assertEqual(_started_on(res), {COORDINATOR: 4, "mac2": 4})
        self.assertNotIn("y", {c.job_id for c in res.starts})
        hosts = [res.placed[("x", f"X{i}")]["host"] for i in range(32)]
        self.assertEqual((hosts.count(COORDINATOR), hosts.count("mac2")), (16, 16))
        self.assertEqual(res.placed[("y", "Y1")]["start_s"], 240.0)
        self.assertEqual(res.placed[("y", "Y1")]["finish_s"], {COORDINATOR: 300.0, "mac2": 300.0})

    def test_running_work_counts_by_its_remaining_time_over_the_hosts_cores(self) -> None:
        # Here 4 one-core shards end in 100 s on 4 cores; mac2 is full with 8 one-core shards
        # ending in 50 s: the 30 s shard finishes sooner there.
        workers = [_view(COORDINATOR, 4.0, _running(COORDINATOR, 4, ends_in_s=100.0)),
                   _view("mac2", 8.0, _running("mac2", 8, ends_in_s=50.0))]
        res = _plan([_job("j", [_spec("T1")])], workers)
        self.assertEqual(res.placed[("j", "T1")]["finish_s"], {COORDINATOR: 130.0, "mac2": 80.0})
        self.assertEqual(res.starts, [])

    def test_free_cores_on_a_mostly_idle_host_give_zero_cores_wait(self) -> None:
        # Here 4 one-core shards end in 100 s on 4 cores; mac2 has 1 of 8 cores busy for 400 s
        # (7 cores free): T1's cores are free now, so start_s is 0.
        workers = [_view(COORDINATOR, 4.0, _running(COORDINATOR, 4, ends_in_s=100.0)),
                   _view("mac2", 8.0, _running("mac2", 1, ends_in_s=400.0))]
        res = _plan([_job("j", [_spec("T1")])], workers)
        placed = res.placed[("j", "T1")]
        self.assertEqual((placed["host"], placed["start_s"]), ("mac2", 0.0))
        self.assertEqual(placed["finish_s"], {COORDINATOR: 130.0, "mac2": 30.0})
        self.assertEqual(_started_on(res), {"mac2": 1})

    def test_mostly_idle_host_behind_long_shard_beats_full_host_with_shorter_drain(self) -> None:
        # Coordinator is full for 100 s; mac2 runs one 4-core shard for 400 s on 8 cores (4 free):
        # T1 fits in mac2's free cores now and starts there.
        workers = [_view(COORDINATOR, 4.0, _running(COORDINATOR, 4, ends_in_s=100.0)),
                   _view("mac2", 8.0, _running("mac2", 1, ends_in_s=400.0, cores=4.0))]
        res = _plan([_job("j", [_spec("T1")])], workers)
        placed = res.placed[("j", "T1")]
        self.assertEqual((placed["host"], placed["start_s"]), ("mac2", 0.0))
        self.assertEqual(placed["finish_s"], {COORDINATOR: 130.0, "mac2": 30.0})
        self.assertEqual(_started_on(res), {"mac2": 1})

    def test_timeline_cores_wait_uses_earliest_partial_release_not_full_drain(self) -> None:
        # mac2 (8 cores) is full: one 4-core 900 s shard plus four 1-core shards ending at 10, 20,
        # 30, 40 s (average drain 462.5 s). A 1-core shard waits only 10 s (earliest release), a
        # 2-core shard waits 20 s, and sequential 1-core placements step through 10 s and 20 s.
        mac2_run = [
            *_running("mac2", 1, ends_in_s=900.0, cores=4.0),
            RunningShardView(job_id="s10", shard_id="r", who="bg", team="bg", prio="medium", writes=[], pools={},
                             bound_gib=0.5, mem_gib=0.25, counted_cores=1.0, started_at=NOW, expected_s=10.0, worker="mac2"),
            RunningShardView(job_id="s20", shard_id="r", who="bg", team="bg", prio="medium", writes=[], pools={},
                             bound_gib=0.5, mem_gib=0.25, counted_cores=1.0, started_at=NOW, expected_s=20.0, worker="mac2"),
            RunningShardView(job_id="s30", shard_id="r", who="bg", team="bg", prio="medium", writes=[], pools={},
                             bound_gib=0.5, mem_gib=0.25, counted_cores=1.0, started_at=NOW, expected_s=30.0, worker="mac2"),
            RunningShardView(job_id="s40", shard_id="r", who="bg", team="bg", prio="medium", writes=[], pools={},
                             bound_gib=0.5, mem_gib=0.25, counted_cores=1.0, started_at=NOW, expected_s=40.0, worker="mac2"),
        ]
        workers = [_view(COORDINATOR, 4.0, _running(COORDINATOR, 4, ends_in_s=100.0)),
                   _view("mac2", 8.0, mac2_run)]
        res = _plan([_job("j", [_spec("T1", cores=1), _spec("T2", cores=2)])], workers)
        self.assertEqual((res.placed[("j", "T1")]["host"], res.placed[("j", "T1")]["start_s"]), ("mac2", 10.0))
        # After T1 takes the 10 s slot (ends at 40 s), T2 (2 cores) gets 2 cores at 30 s (20 s + 30 s).
        self.assertEqual((res.placed[("j", "T2")]["host"], res.placed[("j", "T2")]["start_s"]), ("mac2", 30.0))

    def test_multiple_placements_exhausting_free_cores_walk_placed_end_times(self) -> None:
        # mac2 has 4 of 8 cores free beside a 4-core 400 s shard: the first four 1-core 30 s shards
        # get 0 cores-wait (ending at 30 s), and the fifth starts at 30 s when they end (not 215 s drain).
        workers = [_view(COORDINATOR, 4.0, _running(COORDINATOR, 4, ends_in_s=1800.0)),
                   _view("mac2", 8.0, _running("mac2", 1, ends_in_s=400.0, cores=4.0))]
        res = _plan([_job("j", [_spec(f"T{i}") for i in range(5)])], workers)
        for i in range(4):
            placed = res.placed[("j", f"T{i}")]
            self.assertEqual((placed["host"], placed["start_s"], placed["finish_s"]["mac2"]), ("mac2", 0.0, 30.0), i)
        fifth = res.placed[("j", "T4")]
        self.assertEqual(fifth["host"], "mac2")
        self.assertEqual(fifth["start_s"], 30.0)
        self.assertEqual(fifth["finish_s"]["mac2"], 60.0)

    def test_exclusive_shard_waits_for_all_running_and_placed_ahead_ends(self) -> None:
        # Running shard: exclusive shard does not get 0 wait even with 7 cores free.
        running_workers = [_view(COORDINATOR, 8.0, _running(COORDINATOR, 1, ends_in_s=400.0))]
        excl = _job("e", [dict(_spec("E"), pools={"exclusive": 1})])
        res = _plan([excl], running_workers)
        self.assertEqual(res.placed[("e", "E")]["start_s"], 400.0)
        self.assertEqual(res.placed[("e", "E")]["finish_s"][COORDINATOR], 430.0)

        # Shard placed earlier in the same pass on an empty host: high-prio bound build instance
        # B@coordinator (1 core, 60 s) takes 1 core on the 16-core coordinator; medium-prio
        # exclusive E sees placed > 0 there, waits for B@coordinator's 60 s end (finish 90 s)
        # rather than 0, and chooses the empty 8-core mac2 so both start.
        empty_workers = [
            _view(COORDINATOR, 16.0),
            WorkerView(name="mac2", allow_exclusive=True, checkouts=True, cpu_budget=8.0,
                       cpu_used=0.0, avail_room_gib=20.0, running=[]),
        ]
        bound = dict(_job("h", [_spec("B", kind="build", expected_s=60.0)], states={"B": "done"}),
                     prio="high", created_at=800.0)
        bound["shards"].append({"shard_id": instance_id("B", COORDINATOR), "instance_of": "B",
                                "state": "ready", "ready_at": 800.0})
        res2 = _plan([bound, excl], empty_workers)
        placed_e = res2.placed[("e", "E")]
        self.assertEqual((placed_e["host"], placed_e["start_s"]), ("mac2", 0.0))
        self.assertEqual(placed_e["finish_s"], {COORDINATOR: 90.0, "mac2": 30.0})
        self.assertEqual(_started_on(res2), {COORDINATOR: 1, "mac2": 1})


class TestMemoryPlacement(unittest.TestCase):
    @staticmethod
    def blocker(name: str, *, ends_in_s: float) -> RunningShardView:
        """Six GiB in use, with another six reserved, but no cores occupied."""
        r = _running(name, 1, ends_in_s=ends_in_s, cores=0.0)[0]
        r.mem_gib, r.typical_gib, r.bound_gib = 6.0, 6.0, 12.0
        return r

    def test_free_cores_without_memory_go_to_the_other_host(self) -> None:
        workers = [
            _view(COORDINATOR, 4.0, [self.blocker(COORDINATOR, ends_in_s=100.0)],
                  avail_room_gib=2.0),
            _view("mac2", 4.0, avail_room_gib=2.0),
        ]
        res = _plan([_job("j", [_spec("T1")])], workers)
        placed = res.placed[("j", "T1")]
        self.assertEqual(placed["host"], "mac2")
        self.assertEqual(placed["finish_s"], {COORDINATOR: 130.0, "mac2": 30.0})
        self.assertEqual(_started_on(res), {"mac2": 1})

    def test_memory_freeing_first_predicts_the_earlier_start(self) -> None:
        workers = [
            _view(COORDINATOR, 4.0, [self.blocker(COORDINATOR, ends_in_s=40.0)],
                  avail_room_gib=2.0),
            _view("mac2", 4.0, [self.blocker("mac2", ends_in_s=80.0)], avail_room_gib=2.0),
        ]
        res = _plan([_job("j", [_spec("T1")])], workers)
        placed = res.placed[("j", "T1")]
        self.assertEqual((placed["host"], placed["start_s"]), (COORDINATOR, 40.0))
        self.assertEqual(placed["finish_s"], {COORDINATOR: 70.0, "mac2": 110.0})
        self.assertEqual(res.starts, [])

    def test_the_same_memory_facts_place_the_same_way_on_the_next_tick(self) -> None:
        workers = [
            _view(COORDINATOR, 4.0, [self.blocker(COORDINATOR, ends_in_s=100.0)],
                  avail_room_gib=2.0),
            _view("mac2", 4.0, avail_room_gib=2.0),
        ]
        job = _job("j", [_spec("T1")])
        first = _plan([job], workers)
        second = _plan([job], workers)
        self.assertEqual(first.placed, second.placed)
        self.assertEqual(first.placed[("j", "T1")]["host"], "mac2")
        self.assertEqual(_started_on(first), _started_on(second))
        self.assertEqual(_started_on(second), {"mac2": 1})

    def test_work_end_requires_nonnegative_freed_memory(self) -> None:
        """The memory walk's binary search relies on every end adding nonnegative room."""
        self.assertEqual(scheduler._WorkEnd(0.0, (), (None, None, 0.0)).freed_gib, 0.0)
        with self.assertRaisesRegex(ValueError, "freed_gib must be nonnegative"):
            scheduler._WorkEnd(0.0, (), (None, None, 0.0), freed_gib=-0.5)

    def test_memory_wait_matches_an_independent_linear_walk_on_seeded_timelines(self) -> None:
        """Exact waits on 300 reproducible timelines; every seventh timeline can never admit.

        Freed room is nonnegative, matching the running shard memory from which _WorkEnd is built.
        """
        comparisons = immediate = delayed = never = tied = mapped = 0
        for seed in range(300):
            rng = random.Random(seed)
            never_fits = seed % 7 == 0
            worker = _view(
                COORDINATOR, 4.0,
                avail_room_gib=0.0 if never_fits else rng.choice([0.25, 0.75, 1.0, 2.0, 4.0, 8.0, 20.0]),
            )
            ends = sorted(rng.choice([0.0, 1.0, 2.0, 3.0, 5.0, 8.0, 13.0])
                          for _ in range(rng.randrange(0, 16)))
            tied += len(set(ends)) < len(ends)
            work = []
            for at_s in ends:
                typical = rng.choice([0.0, 0.125, 0.5, 1.0, 2.0, 4.0, 8.0])
                bound = typical + rng.choice([0.0, 0.25, 1.0, 3.0])
                mean = None if rng.random() < 0.25 else typical / 2.0
                checkout = rng.choice([None, None, "alpha", "beta"])
                size = None if checkout is None else rng.choice([0.0, 0.5, 2.0, 5.0])
                resident = 0.0 if size is None else rng.choice([0.0, size / 2.0, size, size + 1.0])
                split = rng.random() < 0.35
                combined_typical = typical + 0.25 if split else None
                combined_bound = max(bound, typical + 1.0) if split else None
                work.append(_work_end(
                    worker, at_s,
                    freed=0.0 if never_fits else rng.choice([0.0, 0.25, 0.5, 1.0, 2.0, 4.0]),
                    typical=typical, bound=bound, mean=mean,
                    checkout=checkout, mapped=size, resident=resident,
                    combined_typical=combined_typical, combined_bound=combined_bound,
                ))
            cfg = QueueConfig(mem_pending_factor=rng.choice([1.0, 1.25, 1.5, 2.0]))
            for number in range(5):
                typical = rng.choice([0.125, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0])
                bound = typical + rng.choice([0.0, 0.5, 2.0, 5.0]) + (20.0 if never_fits else 0.0)
                checkout = rng.choice([None, "alpha", "beta", "candidate-only"])
                size = None if checkout is None else rng.choice([0.0, 0.5, 2.0, 5.0])
                split = rng.random() < 0.35
                candidate = _memory_candidate(
                    f"C{number}", typical=typical, bound=bound,
                    mean=None if rng.random() < 0.25 else typical / 2.0,
                    mapped=size, checkout=checkout,
                    combined_typical=typical + 0.25 if split else None,
                    combined_bound=max(bound, typical + 1.0) if split else None,
                )
                expected = _linear_memory_s(worker, candidate, work, cfg)
                got = _binary_memory_s(worker, candidate, work, cfg)
                with self.subTest(seed=seed, candidate=number):
                    self.assertEqual(
                        got, expected,
                        f"seed={seed}, candidate={number}, room={worker.avail_room_gib}, work={work!r}",
                    )
                comparisons += 1
                never += math.isinf(expected)
                immediate += expected == 0.0
                delayed += not math.isinf(expected) and expected > 0.0
                mapped += checkout is not None or any(end.part[0] is not None for end in work)
        self.assertEqual(comparisons, 1500)
        self.assertGreater(never, 0)
        self.assertGreater(immediate, 0)
        self.assertGreater(delayed, 0)
        self.assertGreater(tied, 0)
        self.assertGreater(mapped, 0)

    def test_a_load_commits_what_the_whole_list_does(self) -> None:
        """`_MemLoad`, summed one shard at a time or from two parts, against `host_commitment` over
        the list, on 400 seeded sets with private reservations, declared means and shared checkouts."""
        splits = charged = 0
        for seed in range(400):
            rng = random.Random(seed)
            items, parts = [], []
            for _ in range(rng.randrange(0, 12)):
                mem, typical = rng.uniform(0.0, 3.0), rng.uniform(0.0, 6.0)
                bound = typical + rng.uniform(0.0, 4.0)
                item = (mem, typical, bound, rng.choice([None, typical / 2.0]))
                if rng.random() < 0.4:
                    item += (typical + 0.5, bound + rng.uniform(0.0, 3.0), rng.choice([None, typical]))
                    splits += 1
                items.append(item)
                parts.append(rng.choice([(None, None, 0.0), ("a", rng.uniform(0.0, 5.0), rng.uniform(0.0, 5.0)),
                                         ("b", rng.uniform(0.0, 5.0), 0.0), ("b", None, 1.0)]))
            charged += scheduler.mapped_tree_charge(parts) > 0.0
            pf = rng.choice([0.0, 0.7, 1.0])
            want = scheduler._committed_with_charge(items, parts, pf)
            cut = rng.randrange(len(items) + 1)
            two = scheduler._MemLoad.of(items[:cut], parts[:cut], pf).plus(scheduler._MemLoad.of(items[cut:], parts[cut:], pf))
            with self.subTest(seed=seed):
                self.assertAlmostEqual(scheduler._MemLoad.of(items, parts, pf).committed_gib, want, places=9)
                self.assertAlmostEqual(two.committed_gib, want, places=9)
        self.assertGreater(splits, 0)
        self.assertGreater(charged, 0)

    def test_a_walk_of_many_chunks_is_the_walk_of_the_list(self) -> None:
        """After 500 ends added in no order, among them ties, each step's time, room, shards left and
        load are those of the sorted list."""
        rng = random.Random(7)
        worker, cfg = _view(COORDINATOR, 4.0, avail_room_gib=3.0), QueueConfig()
        walk = scheduler._MemWalk(3.0, [], cfg.mem_pending_factor)
        work: list[scheduler._WorkEnd] = []
        for n in range(500):
            end = _work_end(worker, float(rng.randrange(200)), freed=rng.choice([0.0, 0.5]), typical=rng.uniform(0.1, 2.0),
                            bound=3.0, mean=0.5, checkout=rng.choice([None, "a", "b"]), mapped=rng.uniform(0.0, 2.0))
            walk.add(end)
            work = sorted([*work, end], key=lambda e: e.at_s)
            if n in (0, 1, 63, 64, 65, 200, 499):
                times = sorted({e.at_s for e in work})
                self.assertEqual(len(walk), len(times) + 1)
                for step in range(len(walk)):
                    at_s, room, left, load = walk.step(step)
                    self.assertEqual(at_s, times[step - 1] if step else 0.0)
                    rest = [e for e in work if e.at_s > at_s] if step else work
                    self.assertEqual(left, len(rest))
                    self.assertAlmostEqual(room, 3.0 + sum(e.freed_gib for e in work) - sum(e.freed_gib for e in rest))
                    self.assertAlmostEqual(load.committed_gib, _load(rest, cfg).committed_gib)
        self.assertGreater(len(walk.chunks), 5)

    def test_memory_wait_search_observes_the_active_count_limit(self) -> None:
        worker = _view(COORDINATOR, 4.0, avail_room_gib=20.0)
        work = [_work_end(worker, 4.0, freed=1.0, typical=1.0, bound=1.0, mean=0.5) for _ in range(2)]
        candidate = _memory_candidate("exclusive", exclusive=True)
        with mock.patch.object(scheduler, "_check_admission", wraps=scheduler._check_admission) as check:
            expected = _linear_memory_s(worker, candidate, work, QueueConfig())
            got = _binary_memory_s(worker, candidate, work, QueueConfig())
        self.assertEqual((got, expected), (4.0, 4.0))
        self.assertGreaterEqual(check.call_count, 4)

    def test_memory_wait_differential_control_exposes_nonmonotone_admission(self) -> None:
        worker = _view(COORDINATOR, 4.0, avail_room_gib=20.0)
        work = [_work_end(worker, float(i), freed=1.0, typical=1.0, bound=1.0, mean=0.5)
                for i in range(1, 4)]
        candidate = _memory_candidate("counterexample")

        def nonmonotone(_candidate: CandidateShard, **kwargs: Any) -> str | None:
            return None if kwargs["worker_running_count"] in (1, 3) else "mem"

        with mock.patch.object(scheduler, "_check_admission", side_effect=nonmonotone):
            linear = _linear_memory_s(worker, candidate, work, QueueConfig())
            binary = _binary_memory_s(worker, candidate, work, QueueConfig())
        # Admission accepts now (three active), rejects after one end, then accepts after two.
        # The linear walk therefore returns 0; binary search finds only the later accepting point.
        self.assertEqual((linear, binary), (0.0, 2.0))

    def test_memory_wait_search_is_logarithmic_in_the_placed_work(self) -> None:
        # Every placement adds a predicted end. With four GiB on either host, later candidates
        # search many of those ends before admission accepts them. The old linear walk made
        # Theta(ready**2 * hosts) admission calls; the logarithmic search stays below 16 per shard.
        n = 128
        workers = [_view(COORDINATOR, 2.0, avail_room_gib=4.0),
                   _view("mac2", 2.0, avail_room_gib=4.0)]
        job = _job("j", [_spec(f"T{i}") for i in range(n)])
        with mock.patch.object(scheduler, "_check_admission", wraps=scheduler._check_admission) as check:
            res = _plan([job], workers)
        self.assertEqual(len(res.placed), n)
        self.assertLessEqual(check.call_count, 16 * n)


class TestBuildRows(unittest.TestCase):
    """The plan reads where build outputs are from the jobs' own `build_hosts` rows: there is no
    plan without them, in which a job with builds was placed as one unit."""

    def test_a_task_after_a_build_done_at_home_asks_for_it_where_it_goes(self) -> None:
        workers = [_view(COORDINATOR, 2.0, _running(COORDINATOR, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        job["build_hosts"] = [{"build_id": "B", "host": COORDINATOR, "state": "done", "run": "B"}]
        res = plan(jobs=[job], running=[r for w in workers for r in w.running], accounts=Accounts(), history=_history(600.0),
                   cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers)
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.starts, [])
        self.assertEqual(res.placed[("j", "T1")]["ready_s"], 600.0)

    def test_a_job_without_rows_has_its_builds_nowhere(self) -> None:
        # Its build B is done but recorded on no host: a task after it asks for it where it goes.
        workers = [_view(COORDINATOR, 2.0, _running(COORDINATOR, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertFalse(hasattr(res, "placements"))


class TestPooledHistory(unittest.TestCase):
    def test_a_host_without_runs_of_its_own_uses_the_build_time_of_the_others(self) -> None:
        # The build ran only on the coordinator, and the history has no host: on mac2 its time
        # is the command's, 600 s, and the task finishes there at 600 + 30 s.
        workers = [_view(COORDINATOR, 2.0, _running(COORDINATOR, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0), built=BUILT_HOME)
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        placed = res.placed[("j", "T1")]
        self.assertEqual(placed["host"], "mac2")
        self.assertEqual(placed["ready_s"], 600.0)
        self.assertEqual(placed["finish_s"]["mac2"], 630.0)

    def test_a_build_in_flight_counts_its_remaining_time(self) -> None:
        workers = [_view(COORDINATOR, 2.0, _running(COORDINATOR, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0),
                    built={COORDINATOR: 0.0, "mac2": 200.0})
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.placed[("j", "T1")]["ready_s"], 200.0)


class TestInFlightReadiness(unittest.TestCase):
    def test_each_missing_build_keeps_its_own_finish_time(self) -> None:
        workers = [_view(COORDINATOR, 2.0, _running(COORDINATOR, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        short = _spec("B1", kind="build", expected_s=100.0)
        long = _spec("B2", kind="build", expected_s=600.0)
        job = _job("j", [short, long, _spec("T1", after=["B1", "B2"]), _spec("T2", after=["B1"])],
                   states={"B1": "done", "B2": "done"})
        res = _plan([job], workers, built=BUILT_HOME)
        self.assertEqual(res.placed[("j", "T1")]["ready_s"], 600.0)
        self.assertEqual(res.placed[("j", "T2")]["ready_s"], 100.0)
        self.assertEqual(res.placed[("j", "T2")]["finish_s"][COORDINATOR], 5030.0)
        self.assertEqual(res.placed[("j", "T2")]["finish_s"]["mac2"], 130.0)


class TestEveryJobACommit(unittest.TestCase):
    def test_a_worker_takes_no_shard_of_a_job_without_a_commit(self) -> None:
        # The coordinator is full for 50 minutes, mac2 empty: a job with a commit goes there.
        def workers() -> list[WorkerView]:
            return [_view(COORDINATOR, 4.0, _running(COORDINATOR, 4, ends_in_s=3000.0)), _view("mac2", 8.0)]
        self.assertEqual(_started_on(_plan([_job("j", [_spec("T1")])], workers())), {"mac2": 1})
        # Without one no worker has a checkout to run it in: it is placed nowhere.
        job = _job("j", [_spec("T1")])
        del job["manifest"]["source"]
        res = _plan([job], workers())
        self.assertEqual(_started_on(res), {})
        self.assertNotIn(("j", "T1"), res.placed)
        for host in (COORDINATOR, "mac2"):
            self.assertEqual(res.host_waits["hosts"][host]["why"], {"no-commit": [1, 1.0]})


class TestTie(unittest.TestCase):
    def test_an_exact_tie_goes_to_the_host_with_more_free_cores(self) -> None:
        workers = [_view(COORDINATOR, 4.0), _view("mac2", 8.0)]
        res = _plan([_job("j", [_spec("T1")])], workers)
        self.assertEqual(_started_on(res), {"mac2": 1})
        placed = res.placed[("j", "T1")]
        self.assertEqual(placed["finish_s"], {COORDINATOR: 30.0, "mac2": 30.0})
        self.assertEqual(placed["host"], "mac2")


    def test_a_small_finish_difference_is_not_an_exact_tie(self) -> None:
        workers = [_view(COORDINATOR, 4.0), _view("mac2", 8.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan(
            [job], workers,
            built={COORDINATOR: 0.0, "mac2": 0.0004},
        )
        self.assertEqual(res.placed[("j", "T1")]["host"], COORDINATOR)
        self.assertEqual(_started_on(res), {COORDINATOR: 1})

    def test_ties_within_one_pass_use_remaining_free_cores_and_spread_across_equal_hosts(self) -> None:
        # Two identical idle 8-core hosts paced to 2 starts each: all 4 shards tie at start_s = 0,
        # and breaking ties by remaining free cores spreads them 2 and 2 so all 4 start this tick.
        workers = [_view(COORDINATOR, 8.0, max_starts=2), _view("mac2", 8.0, max_starts=2)]
        res = _plan([_job("j", [_spec(f"T{i}") for i in range(4)])], workers)
        for i in range(4):
            self.assertEqual(res.placed[("j", f"T{i}")]["start_s"], 0.0, i)
        self.assertEqual(_started_on(res), {COORDINATOR: 2, "mac2": 2})


class TestRevision(unittest.TestCase):
    def test_an_unstarted_shard_is_placed_again_and_a_started_one_never_moves(self) -> None:
        specs = [_spec("A", expected_s=1000.0), _spec("B", expected_s=1000.0)]
        # Tick 1: the coordinator is full, mac2 free but paced to one start: A starts on mac2,
        # B is placed there too and waits.
        workers = [_view(COORDINATOR, 4.0, _running(COORDINATOR, 4, ends_in_s=3000.0)),
                   _view("mac2", 8.0, max_starts=1)]
        res = _plan([_job("j", specs)], workers)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("A", "mac2")])
        tick1 = res
        # Tick 2: A runs on mac2, mac2 has filled up and the coordinator is free: B goes
        # home, A stays where it runs.
        a = RunningShardView(job_id="j", shard_id="A", who="alice", team="default", prio="medium", writes=[],
                             pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0, started_at=NOW,
                             expected_s=1000.0, worker="mac2")
        workers = [_view(COORDINATOR, 4.0),
                   _view("mac2", 8.0, [a, *_running("mac2", 7, ends_in_s=3000.0)])]
        res = _plan([_job("j", specs, states={"A": "running"}, running=True)], workers)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("B", COORDINATOR)])
        self.assertEqual(tick1.placed[("j", "B")]["host"], "mac2")
        self.assertNotIn(("j", "A"), res.placed)


if __name__ == "__main__":
    unittest.main()
