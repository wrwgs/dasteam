"""Placement per shard, queue-aware (docs/queue.md, "Placement"): each ready shard goes to the host
where it would finish first, start = max(drain, ready) plus its predicted duration there, drain
being the core-seconds ahead of it on that host over the host's cores and ready the time until the
build outputs it needs are there; an exact tie goes to the host with more free cores; a shard is
placed again each tick until it starts, and a started one never moves; writing tasks of a job with
builds, and the shards after them, stay home; build times come from the history of the command,
whatever host ran it. Pure plans over the dispatcher host and one worker."""

from __future__ import annotations

import math
import random
import unittest
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue import scheduler
from dasteam.queue.dispatcher import LOCAL_WORKER_NAME
from dasteam.queue.scheduler import (
    LOCAL_HOST,
    Accounts,
    CandidateShard,
    History,
    PlanEstimate,
    PlanResult,
    RunningShardView,
    WorkerView,
    home_reasons,
    plan,
)

NOW = 1000.0
WS = "/ws"
# The job's commit, as submit records it (`source.Snapshot.manifest_source`): a worker runs a
# shard only in a checkout of one.
COMMIT = {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS}


def _spec(sid: str, *, kind: str = "task", cores: int = 1, expected_s: float = 30.0,
          writes: list[str] | None = None, after: list[str] | None = None, cwd: str = WS) -> dict[str, Any]:
    return {"id": sid, "kind": kind, "cmd": ["echo", sid], "cwd": cwd, "cores": cores, "expected_s": expected_s,
            "mem_gib": 0.5, "writes": writes or [], "pools": {}, "after": after or [], "requires": [],
            "key_exact": f"cmd:{sid.rstrip('0123456789')}", "key_family": f"fam:{sid.rstrip('0123456789')}"}


def _job(jid: str, specs: list[dict[str, Any]], states: dict[str, str] | None = None,
         running: bool = False) -> dict[str, Any]:
    states = states or {}
    return {"id": jid, "state": "running" if running else "queued", "prio": "medium", "who": "alice",
            "team": "default", "created_at": 900.0,
            "manifest": {"workspace": WS, "source": COMMIT, "shards": specs},
            "shards": [{"shard_id": s["id"], "state": states.get(s["id"], "ready"), "ready_at": 900.0}
                       for s in specs]}


def _running(name: str, n: int, *, ends_in_s: float, cores: float = 1.0) -> list[RunningShardView]:
    return [RunningShardView(job_id="busy", shard_id=f"r{i}", who="bob", team="default", prio="medium",
                             writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=cores,
                             started_at=NOW - 10.0, expected_s=10.0 + ends_in_s, worker=name)
            for i in range(n)]


def _view(name: str, cores: float, running: list[RunningShardView] | None = None, **kw: Any) -> WorkerView:
    local = name == LOCAL_WORKER_NAME
    running = running or []
    args: dict[str, Any] = dict(
        name=name, allow_exclusive=local, is_local=local, checkouts=not local, cpu_budget=cores,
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
    return plan(jobs=jobs, running=running, cores_effective=32.0,
                outside_busy_cores=0.0, mem_headroom_gib=60.0, accounts=Accounts(), history=history or History(),
                cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers)


def _started_on(res: PlanResult) -> dict[str | None, int]:
    out: dict[str | None, int] = {}
    for c in res.starts:
        out[c.worker] = out.get(c.worker, 0) + 1
    return out


# Build outputs on the dispatcher host only.
BUILT_HOME = {LOCAL_HOST: 0.0}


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


def _test_memory_timeline(w: WorkerView, work: list[scheduler._WorkEnd]) -> list[tuple[int, float, float]]:
    """The room before each distinct end and after the last, independently of production's cache."""
    timeline = []
    room, i, at = w.avail_room_gib, 0, 0.0
    while i < len(work):
        timeline.append((i, at, room))
        at = work[i].at_s
        while i < len(work) and work[i].at_s == at:
            room += work[i].freed_gib
            i += 1
    timeline.append((len(work), at, room))
    return timeline


def _binary_memory_s(
    w: WorkerView, c: CandidateShard, work: list[scheduler._WorkEnd], cfg: QueueConfig,
) -> float:
    return scheduler._memory_s(w, c, work=work, timeline=_test_memory_timeline(w, work), cfg=cfg)


def _linear_memory_s(
    w: WorkerView, c: CandidateShard, work: list[scheduler._WorkEnd], cfg: QueueConfig,
) -> float:
    """The original linear admission walk, independently retaining the first accepting end."""
    work = sorted(work, key=lambda end: end.at_s)
    part = scheduler.candidate_mapped(c, worker=w.name, is_local=w.is_local)
    write_scope = c.write_scope(LOCAL_HOST if w.is_local else str(w.name))
    room, i, t = w.avail_room_gib, 0, 0.0
    while True:
        active = work[i:]
        why = scheduler._check_admission(
            c,
            cpu_avail=math.inf,
            avail_room_gib=room,
            active_mem_items=[end.mem_item for end in active],
            active_writes=[],
            cand_write_scope=write_scope,
            running_pools={},
            total_running_count=len(active),
            worker_running_count=len(active),
            cfg=cfg,
            worker=w.name,
            mapped_parts=[end.part for end in active],
            cand_part=part,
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
    cores. Here the dispatcher host (22 cores) is full for 30 more minutes; mac2 has 16 cores, 1
    busy for a minute."""

    def workers(self) -> list[WorkerView]:
        return [_view(LOCAL_WORKER_NAME, 22.0, _running(LOCAL_WORKER_NAME, 22, ends_in_s=1800.0)),
                _view("mac2", 16.0, _running("mac2", 1, ends_in_s=60.0))]

    def test_a_backlog_of_a_job_without_builds_spreads_to_the_free_host(self) -> None:
        job = _job("j", [_spec(f"T{i}") for i in range(737)], running=True)
        res = _plan([job], self.workers())
        self.assertEqual(_started_on(res), {"mac2": 15})
        hosts = [p["host"] for p in res.placed.values()]
        # Until the dispatcher host frees, mac2 takes them all (737 x 30 s over 16 cores < 1800 s).
        self.assertEqual(hosts.count("mac2"), 737)

    def test_a_backlog_behind_a_build_goes_to_the_free_host_which_builds_once(self) -> None:
        job = _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(737)]],
                   states={"B": "done"})
        res = _plan([job], self.workers(), history=_history(600.0), built=BUILT_HOME)
        # On mac2 the tasks wait for its build of B, asked once; none starts this tick.
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.starts, [])
        self.assertEqual({p["host"] for p in res.placed.values()}, {"mac2"})
        self.assertEqual({res.blocked_reasons[k] for k in res.placed}, {"host-build"})
        # The first sees the build's whole time, the later ones the build in flight.
        self.assertEqual({p["ready_s"] for p in res.placed.values()}, {600.0})

    def test_tasks_that_finish_sooner_at_home_stay_home(self) -> None:
        # The dispatcher host frees in 10 s; a build on mac2 takes 600 s: nothing moves.
        workers = [_view(LOCAL_WORKER_NAME, 22.0, _running(LOCAL_WORKER_NAME, 22, ends_in_s=10.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(20)]],
                   states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0), built=BUILT_HOME)
        self.assertEqual(res.host_builds, [])
        self.assertEqual({p["host"] for p in res.placed.values()}, {LOCAL_HOST})


class TestDrain(unittest.TestCase):
    def test_a_later_job_sees_the_queue_of_the_one_ahead_of_it(self) -> None:
        # X's 32 one-core shards of 60 s, ready first, spread over both idle 4-core hosts (16
        # each: 240 s of work ahead on each); Y's shard then starts nowhere before 240 s.
        workers = [_view(LOCAL_WORKER_NAME, 4.0), _view("mac2", 4.0)]
        x = _job("x", [_spec(f"X{i}", expected_s=60.0) for i in range(32)])
        y = dict(_job("y", [_spec("Y1", expected_s=60.0)]), created_at=950.0)
        y["shards"][0]["ready_at"] = 950.0
        res = _plan([x, y], workers)
        self.assertEqual(_started_on(res), {LOCAL_WORKER_NAME: 4, "mac2": 4})
        self.assertNotIn("y", {c.job_id for c in res.starts})
        hosts = [res.placed[("x", f"X{i}")]["host"] for i in range(32)]
        self.assertEqual((hosts.count(LOCAL_HOST), hosts.count("mac2")), (16, 16))
        self.assertEqual(res.placed[("y", "Y1")]["start_s"], 240.0)
        self.assertEqual(res.placed[("y", "Y1")]["finish_s"], {LOCAL_HOST: 300.0, "mac2": 300.0})

    def test_running_work_counts_by_its_remaining_time_over_the_hosts_cores(self) -> None:
        # Here 4 one-core shards end in 100 s on 4 cores (drain 100 s); mac2 has 1 of 8 cores
        # busy for 400 s (drain 50 s): the 30 s shard finishes sooner there.
        workers = [_view(LOCAL_WORKER_NAME, 4.0, _running(LOCAL_WORKER_NAME, 4, ends_in_s=100.0)),
                   _view("mac2", 8.0, _running("mac2", 1, ends_in_s=400.0))]
        res = _plan([_job("j", [_spec("T1")])], workers)
        self.assertEqual(res.placed[("j", "T1")]["finish_s"], {LOCAL_HOST: 130.0, "mac2": 80.0})
        self.assertEqual(_started_on(res), {"mac2": 1})

    def test_writes_held_on_another_host_delay_the_start_everywhere(self) -> None:
        # A running shard on mac2 writes /ws/out for 500 s more: a shard writing it starts nowhere
        # before then, and waits.
        r = _running("mac2", 1, ends_in_s=500.0)[0]
        r.writes = [f"{WS}/out"]
        workers = [_view(LOCAL_WORKER_NAME, 4.0), _view("mac2", 8.0, [r])]
        res = _plan([_job("j", [_spec("W", writes=[f"{WS}/out"])])], workers)
        self.assertEqual(res.placed[("j", "W")]["start_s"], 500.0)
        self.assertEqual(res.blocked_reasons[("j", "W")], "writes")


class TestMemoryPlacement(unittest.TestCase):
    @staticmethod
    def blocker(name: str, *, ends_in_s: float) -> RunningShardView:
        """Six GiB in use, with another six reserved, but no cores occupied."""
        r = _running(name, 1, ends_in_s=ends_in_s, cores=0.0)[0]
        r.mem_gib, r.typical_gib, r.bound_gib = 6.0, 6.0, 12.0
        return r

    def test_free_cores_without_memory_go_to_the_other_host(self) -> None:
        workers = [
            _view(LOCAL_WORKER_NAME, 4.0, [self.blocker(LOCAL_WORKER_NAME, ends_in_s=100.0)],
                  avail_room_gib=2.0),
            _view("mac2", 4.0, avail_room_gib=2.0),
        ]
        res = _plan([_job("j", [_spec("T1")])], workers)
        placed = res.placed[("j", "T1")]
        self.assertEqual(placed["host"], "mac2")
        self.assertEqual(placed["finish_s"], {LOCAL_HOST: 130.0, "mac2": 30.0})
        self.assertEqual(_started_on(res), {"mac2": 1})

    def test_memory_freeing_first_predicts_the_earlier_start(self) -> None:
        workers = [
            _view(LOCAL_WORKER_NAME, 4.0, [self.blocker(LOCAL_WORKER_NAME, ends_in_s=40.0)],
                  avail_room_gib=2.0),
            _view("mac2", 4.0, [self.blocker("mac2", ends_in_s=80.0)], avail_room_gib=2.0),
        ]
        res = _plan([_job("j", [_spec("T1")])], workers)
        placed = res.placed[("j", "T1")]
        self.assertEqual((placed["host"], placed["start_s"]), (LOCAL_HOST, 40.0))
        self.assertEqual(placed["finish_s"], {LOCAL_HOST: 70.0, "mac2": 110.0})
        self.assertEqual(res.starts, [])

    def test_the_same_memory_facts_place_the_same_way_on_the_next_tick(self) -> None:
        workers = [
            _view(LOCAL_WORKER_NAME, 4.0, [self.blocker(LOCAL_WORKER_NAME, ends_in_s=100.0)],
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
                LOCAL_WORKER_NAME, 4.0,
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

    def test_memory_wait_search_observes_the_active_count_limit(self) -> None:
        worker = _view(LOCAL_WORKER_NAME, 4.0, avail_room_gib=20.0)
        work = [_work_end(worker, 4.0, freed=1.0, typical=1.0, bound=1.0, mean=0.5) for _ in range(2)]
        candidate = _memory_candidate("exclusive", exclusive=True)
        with mock.patch.object(scheduler, "_check_admission", wraps=scheduler._check_admission) as check:
            expected = _linear_memory_s(worker, candidate, work, QueueConfig())
            got = _binary_memory_s(worker, candidate, work, QueueConfig())
        self.assertEqual((got, expected), (4.0, 4.0))
        self.assertGreaterEqual(check.call_count, 4)

    def test_memory_wait_differential_control_exposes_nonmonotone_admission(self) -> None:
        worker = _view(LOCAL_WORKER_NAME, 4.0, avail_room_gib=20.0)
        work = [_work_end(worker, float(i), freed=1.0, typical=1.0, bound=1.0, mean=0.5)
                for i in range(1, 4)]
        candidate = _memory_candidate("counterexample")

        def nonmonotone(_candidate: CandidateShard, **kwargs: Any) -> str | None:
            return None if len(kwargs["active_mem_items"]) in (1, 3) else "mem"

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
        workers = [_view(LOCAL_WORKER_NAME, 2.0, avail_room_gib=4.0),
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
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        job["build_hosts"] = [{"build_id": "B", "host": LOCAL_HOST, "state": "done", "run": "B"}]
        res = plan(jobs=[job], running=[r for w in workers for r in w.running], cores_effective=32.0,
                   outside_busy_cores=0.0, mem_headroom_gib=60.0, accounts=Accounts(), history=_history(600.0),
                   cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers)
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.starts, [])
        self.assertEqual(res.placed[("j", "T1")]["ready_s"], 600.0)

    def test_a_job_without_rows_has_its_builds_nowhere(self) -> None:
        # Its build B is done but recorded on no host: a task after it asks for it where it goes.
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertFalse(hasattr(res, "placements"))


class TestPooledHistory(unittest.TestCase):
    def test_a_host_without_runs_of_its_own_uses_the_build_time_of_the_others(self) -> None:
        # The build ran only on the dispatcher host, and the history has no host: on mac2 its time
        # is the command's, 600 s, and the task finishes there at 600 + 30 s.
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0), built=BUILT_HOME)
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        placed = res.placed[("j", "T1")]
        self.assertEqual(placed["host"], "mac2")
        self.assertEqual(placed["ready_s"], 600.0)
        self.assertEqual(placed["finish_s"]["mac2"], 630.0)

    def test_a_build_in_flight_counts_its_remaining_time(self) -> None:
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0),
                    built={LOCAL_HOST: 0.0, "mac2": 200.0})
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.placed[("j", "T1")]["ready_s"], 200.0)


class TestInFlightReadiness(unittest.TestCase):
    def test_each_missing_build_keeps_its_own_finish_time(self) -> None:
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        short = _spec("B1", kind="build", expected_s=100.0)
        long = _spec("B2", kind="build", expected_s=600.0)
        job = _job("j", [short, long, _spec("T1", after=["B1", "B2"]), _spec("T2", after=["B1"])],
                   states={"B1": "done", "B2": "done"})
        res = _plan([job], workers, built=BUILT_HOME)
        self.assertEqual(res.placed[("j", "T1")]["ready_s"], 600.0)
        self.assertEqual(res.placed[("j", "T2")]["ready_s"], 100.0)
        self.assertEqual(res.placed[("j", "T2")]["finish_s"][LOCAL_HOST], 5030.0)
        self.assertEqual(res.placed[("j", "T2")]["finish_s"]["mac2"], 130.0)


class TestBinding(unittest.TestCase):
    def test_a_writing_task_of_a_job_with_builds_stays_home(self) -> None:
        # Each shard on its own: the writer and the shard after it run home, the other task moves.
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"),
                         _spec("W", after=["B"], writes=[f"{WS}/out"]),
                         _spec("U", after=["W"]),
                         _spec("T", after=["B"])],
                   states={"B": "done", "U": "pending"})
        res = _plan([job], workers, history=_history(60.0), built=BUILT_HOME)
        self.assertEqual(res.placed[("j", "W")]["host"], LOCAL_HOST)
        self.assertEqual(res.placed[("j", "T")]["host"], "mac2")
        self.assertEqual(res.host_waits["hosts"]["mac2"]["why"].get("home-only"), [1, 1.0])

    def test_the_reasons_a_shard_stays_home(self) -> None:
        # A build stays home for no reason of its own: its outputs stay in the host's checkouts of
        # the job's repositories, wherever in them it writes (O, in a second repository). A shard
        # that runs or writes outside all of them stays home (X: a cache; Z: a cwd elsewhere).
        job = _job("j", [_spec("B", kind="build"), _spec("O", kind="build", cwd="/paired", writes=["/paired/target"]),
                         _spec("P", after=["O"]), _spec("W", after=["B"], writes=[f"{WS}/out"]),
                         _spec("U", after=["W"]), _spec("V", after=["U"]), _spec("T", after=["B"]),
                         _spec("X", kind="build", writes=["/cache/x"]), _spec("Y", after=["X"]), _spec("Z", cwd="/tmp")])
        job["manifest"]["source"] = {**COMMIT, "repositories": {"paired": {"env": "PAIRED_ROOT", "root": "/paired"}}}
        self.assertEqual(home_reasons(job), {"W": "writes", "U": "writes", "V": "writes",
                                             "X": "outside", "Y": "outside", "Z": "outside"})
        # Without builds too: no host runs a shard in the shared workspace, so a writer whose
        # writes do not come back as a result runs where they land.
        self.assertEqual(home_reasons(_job("k", [_spec("W", writes=[f"{WS}/out"])])), {"W": "writes"})

    def test_a_shard_outside_the_jobs_repositories_waits_for_the_dispatchers_host(self) -> None:
        # The dispatcher host is full for 50 minutes, mac2 empty: the shard inside goes there, the
        # build writing a cache outside waits for the dispatcher's host.
        workers = [_view(LOCAL_WORKER_NAME, 4.0, _running(LOCAL_WORKER_NAME, 4, ends_in_s=3000.0)), _view("mac2", 8.0)]
        res = _plan([_job("j", [_spec("I", kind="build"), _spec("X", kind="build", writes=["/cache/x"])])], workers)
        self.assertEqual(_started_on(res), {"mac2": 1})
        self.assertEqual(res.placed[("j", "X")]["host"], LOCAL_HOST)
        self.assertEqual(res.host_waits["hosts"]["mac2"]["why"], {"home-only": [1, 1.0]})


class TestEveryJobACommit(unittest.TestCase):
    def test_a_job_without_a_commit_runs_only_on_the_dispatchers_host(self) -> None:
        # The dispatcher host is full for 50 minutes, mac2 empty: a job with a commit goes there.
        def workers() -> list[WorkerView]:
            return [_view(LOCAL_WORKER_NAME, 4.0, _running(LOCAL_WORKER_NAME, 4, ends_in_s=3000.0)), _view("mac2", 8.0)]
        self.assertEqual(_started_on(_plan([_job("j", [_spec("T1")])], workers())), {"mac2": 1})
        # Without one a worker has no checkout to run it in: it waits for the dispatcher's host.
        job = _job("j", [_spec("T1")])
        del job["manifest"]["source"]
        res = _plan([job], workers())
        self.assertEqual(_started_on(res), {})
        self.assertEqual(res.placed[("j", "T1")]["host"], LOCAL_HOST)
        self.assertEqual(res.host_waits["hosts"]["mac2"]["why"], {"no-commit": [1, 1.0]})
        self.assertEqual(home_reasons(job), {"T1": "no-commit"})

    def test_the_pending_work_of_a_job_without_a_commit_counts_on_the_dispatchers_host(self) -> None:
        # K1 (4 cores, 3000 s) waits for K0 and will run only on the dispatcher's host: a shard
        # of another job finishes there after it, so it goes to mac2.
        workers = [_view(LOCAL_WORKER_NAME, 4.0), _view("mac2", 4.0)]
        k = _job("k", [_spec("K0"), _spec("K1", cores=4, expected_s=3000.0, after=["K0"])],
                 states={"K0": "done", "K1": "pending"})
        del k["manifest"]["source"]
        res = _plan([k, _job("j", [_spec("T1")])], workers)
        self.assertEqual(res.placed[("j", "T1")]["finish_s"], {LOCAL_HOST: 3030.0, "mac2": 30.0})


class TestTie(unittest.TestCase):
    def test_an_exact_tie_goes_to_the_host_with_more_free_cores(self) -> None:
        workers = [_view(LOCAL_WORKER_NAME, 4.0), _view("mac2", 8.0)]
        res = _plan([_job("j", [_spec("T1")])], workers)
        self.assertEqual(_started_on(res), {"mac2": 1})
        placed = res.placed[("j", "T1")]
        self.assertEqual(placed["finish_s"], {LOCAL_HOST: 30.0, "mac2": 30.0})
        self.assertEqual(placed["host"], "mac2")


    def test_a_small_finish_difference_is_not_an_exact_tie(self) -> None:
        workers = [_view(LOCAL_WORKER_NAME, 4.0), _view("mac2", 8.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan(
            [job], workers,
            built={LOCAL_HOST: 0.0, "mac2": 0.0004},
        )
        self.assertEqual(res.placed[("j", "T1")]["host"], LOCAL_HOST)
        self.assertEqual(_started_on(res), {LOCAL_WORKER_NAME: 1})


class TestRevision(unittest.TestCase):
    def test_an_unstarted_shard_is_placed_again_and_a_started_one_never_moves(self) -> None:
        specs = [_spec("A", expected_s=1000.0), _spec("B", expected_s=1000.0)]
        # Tick 1: the dispatcher host is full, mac2 free but paced to one start: A starts on mac2,
        # B is placed there too and waits.
        workers = [_view(LOCAL_WORKER_NAME, 4.0, _running(LOCAL_WORKER_NAME, 4, ends_in_s=3000.0)),
                   _view("mac2", 8.0, max_starts=1)]
        res = _plan([_job("j", specs)], workers)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("A", "mac2")])
        tick1 = res
        # Tick 2: A runs on mac2, mac2 has filled up and the dispatcher host is free: B goes
        # home, A stays where it runs.
        a = RunningShardView(job_id="j", shard_id="A", who="alice", team="default", prio="medium", writes=[],
                             pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0, started_at=NOW,
                             expected_s=1000.0, worker="mac2")
        workers = [_view(LOCAL_WORKER_NAME, 4.0),
                   _view("mac2", 8.0, [a, *_running("mac2", 7, ends_in_s=3000.0)])]
        res = _plan([_job("j", specs, states={"A": "running"}, running=True)], workers)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("B", LOCAL_WORKER_NAME)])
        self.assertEqual(tick1.placed[("j", "B")]["host"], "mac2")
        self.assertNotIn(("j", "A"), res.placed)


if __name__ == "__main__":
    unittest.main()
