"""Placement per shard, queue-aware (docs/queue.md, "Placement"): each ready shard goes to the host
where it would finish first, start = max(drain, ready) plus its predicted duration there, drain
being the core-seconds ahead of it on that host over the host's cores and ready the time until the
build outputs it needs are there; an exact tie goes to the host with more free cores; a shard is
placed again each tick until it starts, and a started one never moves; writing tasks of a job with
builds, and the shards after them, stay home; build times come from the history of the command,
whatever host ran it. Pure plans over the dispatcher host and one worker."""

from __future__ import annotations

import unittest
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue import scheduler
from dasteam.queue.dispatcher import LOCAL_WORKER_NAME
from dasteam.queue.scheduler import (
    LOCAL_HOST,
    Accounts,
    History,
    PlanResult,
    RunningShardView,
    WorkerView,
    home_reasons,
    plan,
)

NOW = 1000.0
WS = "/ws"


def _spec(sid: str, *, kind: str = "task", cores: int = 1, expected_s: float = 30.0,
          writes: list[str] | None = None, after: list[str] | None = None, cwd: str = WS) -> dict[str, Any]:
    return {"id": sid, "kind": kind, "cmd": ["echo", sid], "cwd": cwd, "cores": cores, "expected_s": expected_s,
            "mem_gib": 0.5, "writes": writes or [], "pools": {}, "after": after or [], "requires": [],
            "key_exact": f"cmd:{sid.rstrip('0123456789')}", "key_family": f"fam:{sid.rstrip('0123456789')}"}


def _job(jid: str, specs: list[dict[str, Any]], states: dict[str, str] | None = None,
         host: str | None = None) -> dict[str, Any]:
    states = states or {}
    return {"id": jid, "state": "running" if host else "queued", "prio": "medium", "who": "alice",
            "team": "default", "created_at": 900.0, "host": host,
            "manifest": {"workspace": WS, "shards": specs},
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
        name=name, accepts=frozenset({"build", "task"}) if local else frozenset({"task"}),
        allow_exclusive=local, is_local=local, host_trees=not local, cpu_budget=cores,
        cpu_used=sum(r.counted_cores for r in running), avail_room_gib=60.0, running=running, max_starts=0)
    args.update(kw)
    return WorkerView(**args)


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], *, history: History | None = None,
          host_builds: Any = None) -> PlanResult:
    more = {} if host_builds is None else {"host_builds": host_builds}
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], cores_effective=32.0,
                outside_busy_cores=0.0, mem_headroom_gib=60.0, accounts=Accounts(), history=history or History(),
                cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers, **more)


def _started_on(res: PlanResult) -> dict[str | None, int]:
    out: dict[str | None, int] = {}
    for c in res.starts:
        out[c.worker] = out.get(c.worker, 0) + 1
    return out


def _built_home(job_id: str, build: str, host: str) -> tuple[str, float] | None:
    """Build outputs on the dispatcher host only."""
    return ("done", 0.0) if host == LOCAL_HOST else None


def _history(build_s: float) -> History:
    """Runs of the build command `cmd:B` lasting `build_s` (the history has no host)."""
    rows = [{"key_exact": "cmd:B", "key_family": "fam:B", "anon_gib": 0.5, "mean_gib": None, "mean_cores": 1.0,
             "wall_s": build_s, "exit_code": 0, "recorded_at": NOW - 100.0 + i} for i in range(5)]
    return History(rows)


class TestBacklog(unittest.TestCase):
    """2026-12-18 00:46 PST: 737 one-core shards waited for allegro while moderato had 15 free
    cores. Here the dispatcher host (22 cores) is full for 30 more minutes; mac2 has 16 cores, 1
    busy for a minute."""

    def workers(self) -> list[WorkerView]:
        return [_view(LOCAL_WORKER_NAME, 22.0, _running(LOCAL_WORKER_NAME, 22, ends_in_s=1800.0)),
                _view("mac2", 16.0, _running("mac2", 1, ends_in_s=60.0))]

    def test_a_backlog_of_a_job_without_builds_spreads_to_the_free_host(self) -> None:
        # Bound to the dispatcher host by its first start, as one host per job did.
        job = _job("j", [_spec(f"T{i}") for i in range(737)], host=LOCAL_HOST)
        res = _plan([job], self.workers())
        self.assertEqual(_started_on(res), {"mac2": 15})
        self.assertEqual(res.placements, {})  # nothing binds the job
        hosts = [p["host"] for p in res.placed.values()]
        # Until the dispatcher host frees, mac2 takes them all (737 x 30 s over 16 cores < 1800 s).
        self.assertEqual(hosts.count("mac2"), 737)

    def test_a_backlog_behind_a_build_goes_to_the_free_host_which_builds_once(self) -> None:
        job = _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(737)]],
                   states={"B": "done"})
        res = _plan([job], self.workers(), history=_history(600.0), host_builds=_built_home)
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
        res = _plan([job], workers, history=_history(600.0), host_builds=_built_home)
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


class TestPooledHistory(unittest.TestCase):
    def test_a_host_without_runs_of_its_own_uses_the_build_time_of_the_others(self) -> None:
        # The build ran only on the dispatcher host, and the history has no host: on mac2 its time
        # is the command's, 600 s, and the task finishes there at 600 + 30 s.
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"), _spec("T1", after=["B"])], states={"B": "done"})
        res = _plan([job], workers, history=_history(600.0), host_builds=_built_home)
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
                    host_builds=lambda j, b, h: ("done", 0.0) if h == LOCAL_HOST else ("running", 200.0))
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
        res = _plan([job], workers, host_builds=_built_home)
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
        res = _plan([job], workers, history=_history(60.0), host_builds=_built_home)
        self.assertEqual(res.placed[("j", "W")]["host"], LOCAL_HOST)
        self.assertEqual(res.placed[("j", "T")]["host"], "mac2")
        self.assertEqual(res.host_waits["hosts"]["mac2"]["why"].get("home-only"), [1, 1.0])

    def test_a_job_with_builds_and_a_writing_task_is_placed_home_as_one_unit(self) -> None:
        # Build outputs cannot reach a second host: the job is one unit, and its writer runs home.
        workers = [_view(LOCAL_WORKER_NAME, 2.0, _running(LOCAL_WORKER_NAME, 2, ends_in_s=5000.0)),
                   _view("mac2", 16.0)]
        job = _job("j", [_spec("B", kind="build"),
                         _spec("W", after=["B"], writes=[f"{WS}/out"]),
                         _spec("T", after=["B"])],
                   states={"W": "pending", "T": "pending"})
        res = _plan([job], workers)
        self.assertEqual(_started_on(res), {})
        self.assertEqual(res.placed[("j", "B")]["host"], LOCAL_HOST)

    def test_the_reasons_a_shard_stays_home(self) -> None:
        job = _job("j", [_spec("B", kind="build"), _spec("O", kind="build", cwd="/elsewhere"),
                         _spec("P", after=["O"]), _spec("W", after=["B"], writes=[f"{WS}/out"]),
                         _spec("U", after=["W"]), _spec("V", after=["U"]), _spec("T", after=["B"])])
        self.assertEqual(home_reasons(job), {"O": "build-outside", "P": "build-outside", "W": "writes",
                                             "U": "writes", "V": "writes"})
        # Without builds a task runs in the shared workspace on any host: its writes land there.
        self.assertEqual(home_reasons(_job("k", [_spec("W", writes=[f"{WS}/out"])])), {})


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
            host_builds=lambda j, b, h: ("done", 0.0) if h == LOCAL_HOST else ("running", 0.0004),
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
        # Tick 2: A runs on mac2 (the job was bound there by one host per job), mac2 has filled up
        # and the dispatcher host is free: B goes home, A stays where it runs.
        a = RunningShardView(job_id="j", shard_id="A", who="alice", team="default", prio="medium", writes=[],
                             pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0, started_at=NOW,
                             expected_s=1000.0, worker="mac2")
        workers = [_view(LOCAL_WORKER_NAME, 4.0),
                   _view("mac2", 8.0, [a, *_running("mac2", 7, ends_in_s=3000.0)])]
        res = _plan([_job("j", specs, states={"A": "running"}, host="mac2")], workers)
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("B", LOCAL_WORKER_NAME)])
        self.assertEqual(tick1.placed[("j", "B")]["host"], "mac2")
        self.assertNotIn(("j", "A"), res.placed)


if __name__ == "__main__":
    unittest.main()
