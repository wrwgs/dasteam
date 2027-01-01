# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A shard starts where its memory fits (docs/scheduling.md, "Memory protection and preemption";
#7128). An empty host took any shard, whatever it reserved: a build that reserved 58 GiB started on
an empty host with 36 GiB while a larger one was busy, was ended by the host's memory at 44 GiB, and
started there again three times with the same estimate. Pure plans, the wait of such a shard over
simulated ticks, and what the dispatcher does after a kill."""

from __future__ import annotations

import tempfile
import time
import unittest
import unittest.mock
from pathlib import Path
from typing import Any

from dasteam.config import QueueConfig, _merge_queue_cfg, load_config
from dasteam.queue import dispatcher, scheduler
from dasteam.queue.blocked import describe
from dasteam.queue.mem_spread import KILL_HOST, KILL_OWN
from dasteam.queue.scheduler import (
    KILLED_RUNS_AGE_S, MEMORY_KILL_EXIT, Accounts, CandidateShard, History, PlanEstimate, PlanResult, RunningShardView, WorkerView, instance_id, plan)
from dasteam.queue.worker import WORKER_STALE_S, worker_state_key
from dasteam.store.db import LocalStore
from test_shard_placement import NOW, _job, _spec, _view

BIG_GIB = 58.0
CFG = QueueConfig(max_starts_per_tick=0)
BIG = ("j", "big")


def _estimate(c: CandidateShard, _worker: str | None) -> PlanEstimate:
    gib = float(c.spec.get("needs_gib", 0.5))
    return PlanEstimate(typical_gib=min(0.5, gib), bound_gib=gib, mean_gib=0.1, cores=1.0, expected_s=float(c.spec["expected_s"]))


def _big(gib: float = BIG_GIB, **kw: Any) -> dict[str, Any]:
    return {**_spec("big", **kw), "needs_gib": gib}


def _runs(host: str, n: int, *, ends_in_s: float = 100.0) -> list[RunningShardView]:
    """`n` one-core shards on `host` that hold 0.5 GiB each."""
    return [RunningShardView(job_id="o", shard_id=f"{host}{i}", who="bob", team="default", prio="medium", writes=[], pools={},
                             bound_gib=0.5, mem_gib=0.5, counted_cores=1.0, started_at=NOW - 10.0, expected_s=10.0 + ends_in_s,
                             worker=host) for i in range(n)]


def _host(name: str, total_gib: float, running: int = 0, **kw: Any) -> WorkerView:
    return _view(name, 16.0, _runs(name, running), avail_room_gib=total_gib - 0.5 * running, **kw)


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], *, now: float = NOW, **kw: Any) -> PlanResult:
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], accounts=Accounts(),
                history=kw.pop("history", None) or History(), cfg=CFG, now=now, workers=workers, estimate=_estimate, **kw)


def _started(res: PlanResult) -> list[tuple[str, str | None]]:
    return [(c.shard_id, c.worker) for c in res.starts]


class TestWhereItFits(unittest.TestCase):
    def test_it_waits_for_the_host_it_fits(self) -> None:
        res = _plan([_job("j", [_big()])], [_host("small", 36.0), _host("large", 60.0, 8)])
        self.assertEqual((_started(res), res.blocked_reasons[BIG], res.placed[BIG]["host"]), ([], "mem", "large"))

    def test_one_that_fits_nowhere_starts_on_the_empty_host_with_most_room(self) -> None:
        hosts = {"a": 36.0, "b": 42.0, "c": 40.0}
        self.assertEqual(_started(_plan([_job("j", [_big()])], [_host(h, g) for h, g in hosts.items()])), [("big", "b")])
        busy = _plan([_job("j", [_big()])], [_host(h, g, h == "b") for h, g in hosts.items()])
        self.assertEqual((_started(busy), busy.blocked_reasons[BIG], busy.placed[BIG]["host"]), ([], "mem", "b"))

    def test_a_host_that_may_not_run_it_does_not_count(self) -> None:
        res = _plan([_job("j", [_big()])], [_host("small", 36.0), _host("mac", 60.0, only=frozenset({"mac"}))])
        self.assertEqual(_started(res), [("big", "small")])

    def test_admission_and_placement_each_keep_to_it(self) -> None:
        """Either alone keeps the shard off a host it does not fit; each is asked here by itself."""
        def takes(small_gib: float, large_gib: float) -> tuple[bool, str | None]:
            views = [_host("small", small_gib), _host("large", large_gib)]
            p = scheduler._Plan.of(jobs=[_job("j", [_big()])], running=[], accounts=Accounts(), history=History(), cfg=CFG, now=NOW,
                                   workers=views, estimate=_estimate)
            p._candidates()
            (c,), small = p.candidates, p.worker_states[0]
            return p._admits_when_empty(c, small), scheduler._check_admission(
                c, cpu_avail=16.0, avail_room_gib=small_gib, load=scheduler._MemLoad(), active_writes=[], running_pools={},
                total_running_count=0, cfg=CFG, cand_write_scope=c.write_scope("small"), worker="small",
                oversize=p._oversize)

        self.assertEqual(takes(36.0, 60.0), (False, "mem"))
        self.assertEqual(takes(36.0, 40.0), (False, "mem"))
        self.assertEqual(takes(40.0, 36.0), (True, None))

    def test_a_build_is_not_asked_for_where_it_does_not_fit(self) -> None:
        def res(**task: Any) -> PlanResult:
            job = _job("j", [{**_big(), "kind": "build"}, {**_spec("t", after=["big"]), **task}], states={"big": "done"}, running=True)
            job["build_hosts"] = []  # its outputs were lost
            return _plan([job], [_host("small", 36.0, capabilities=frozenset({"x"})), _host("large", 60.0, 16)])

        self.assertEqual((res().placed[("j", "t")]["host"], res().wanted), ("large", {("j", "big", "large")}))
        self.assertEqual(res(requires=["x"]).host_builds, [("j", "big", "small")])  # `t` may run nowhere else


class TestPressure(unittest.TestCase):
    def test_only_new_admissions_use_reduced_room(self) -> None:
        for gib in (8.0, 12.0):
            host = _host("vm", 10, pressure_reserve_gib=4, allow_exclusive=True)
            large = {**_job("j", [{**_big(gib), "pools": {"exclusive": 1}}]), "prio": "high"}
            small = _job("s", [_spec("small")])
            res = _plan([large, small], [host], now=NOW + 3 * CFG.aging_s, reached={BIG: 8})
            self.assertEqual(_started(res), [("small", "vm")])
            self.assertEqual(res.blocked_reasons[BIG], "mem")
            self.assertEqual((res.draining, res.aged_hold_for, res.too_large), ([], None, []))
            self.assertEqual(_started(_plan([large], [host])), [])
            host.pressure_reserve_gib = 0
            self.assertEqual(_started(_plan([large], [host])), [("big", "vm")])

    def test_real_previous_excess_still_fails_against_physical_capacity(self) -> None:
        res = _plan([_job("j", [_big(12)])], [_host("vm", 10, pressure_reserve_gib=4)], reached={BIG: 11})
        self.assertEqual(res.too_large, [("j", "big", 11, 10)])

    def test_pressure_does_not_transfer_the_oversize_exception(self) -> None:
        hosts = [_host("vm", 10, pressure_reserve_gib=4), _host("other", 7)]
        for gib in (8, 12):
            self.assertEqual(_started(_plan([_job("j", [_big(gib)])], hosts)), [])
        self.assertEqual(_started(_plan([_job("j", [_big(7)])], hosts)), [("big", "other")])

    def test_build_dependency_waits_without_a_failure_or_hold(self) -> None:
        job = _job("j", [_big(8, kind="build"), _spec("t", after=["big"])], states={"big": "done"}, running=True)
        job["build_hosts"] = []
        host = _host("vm", 10, pressure_reserve_gib=4)
        res = _plan([job, _job("s", [_spec("small")])], [host], now=NOW + 3 * CFG.aging_s)
        self.assertEqual(_started(res), [("small", "vm")])
        self.assertEqual(res.blocked_reasons[("j", "t")], "mem")
        self.assertEqual((res.build_failed, res.aged_hold_for, res.host_builds), ([], None, []))
        self.assertEqual(_plan([job], [host, _host("other", 10)]).host_builds, [("j", "big", "other")])

    def test_configuration(self) -> None:
        self.assertEqual(QueueConfig().pressure_groups, {})
        group = dict(compressor_gib=10, swap_used_gib=2, reserves_gib={"vm": 4})
        for bad in (0, -1, True, float("inf"), float("nan"), "1"):
            for g in (dict(group, compressor_gib=bad), dict(group, reserves_gib={"vm": bad})):
                with self.assertRaises(ValueError):
                    _merge_queue_cfg("q", {"pressure_groups": {"mac": g}})
        with self.assertRaises(ValueError):
            _merge_queue_cfg("q", {"pressure_groups": {"mac": group, "other": group}})


class TestHold(unittest.TestCase):
    def test_an_old_high_one_starts_when_its_host_has_drained(self) -> None:
        """`large` is full of 1-core shards of 40 s, and more of them wait; `small` is empty."""
        big = {**_job("j", [_big()]), "prio": "high"}
        big["shards"][0]["ready_at"] = NOW
        done: set[str] = set()
        running = {f"r{i}": ("large", NOW - 2.0 * i) for i in range(16)}
        started = None
        for tick in range(120):
            now = NOW + 5.0 * tick
            for sid in [s for s, (_, t) in running.items() if now - t >= 40.0]:
                del running[sid]
                done.add(sid)
            tasks = _job("k", [_spec(f"T{i}", expected_s=40.0) for i in range(600)],
                         states={s: "running" if s in running else "done" for s in [*running, *done]}, running=True)
            views = []
            for h, total in {"small": 36.0, "large": 60.0}.items():
                here = [RunningShardView(job_id="k", shard_id=s, who="bob", team="default", prio="medium", writes=[], pools={},
                                         bound_gib=0.5, mem_gib=0.5, counted_cores=1.0, started_at=t, expected_s=40.0, worker=w)
                        for s, (w, t) in running.items() if w == h]
                views.append(_view(h, 16.0, here, avail_room_gib=total - 0.5 * len(here)))
            res = _plan([big, tasks], views, now=now)
            for c in res.starts:
                if c.shard_id == "big":
                    started = (now - NOW, c.worker, sum(w == "large" for w, _ in running.values()))
                else:
                    running[c.shard_id] = (str(c.worker), now)
            if started:
                break
            if now - NOW >= CFG.aging_s:
                self.assertEqual(res.aged_hold_for, BIG)
        assert started is not None
        waited, host, beside = started
        self.assertEqual(host, "large")
        self.assertLessEqual(beside, 4)  # what 60 GiB hold beside its 58
        self.assertLessEqual(waited, CFG.aging_s + 50.0)  # until it may hold, then one shard's time


class TestReached(unittest.TestCase):
    REACHED = {BIG: 44.0}

    def test_no_attempt_starts_with_less_room_than_one_reached(self) -> None:
        job = _job("j", [_big(1.0)])
        self.assertEqual(_started(_plan([job], [_host("a", 40.0), _host("b", 50.0, 14)])), [("big", "a")])
        res = _plan([job], [_host("a", 40.0), _host("b", 50.0, 14)], reached=self.REACHED)
        self.assertEqual((_started(res), res.placed[BIG]["host"]), ([], "b"))
        res = _plan([job], [_host("a", 40.0), _host("b", 50.0)], reached=self.REACHED)
        self.assertEqual([(c.worker, c.bound_gib) for c in res.starts], [("b", 44.0)])

    def test_it_counts_for_the_build_on_another_host(self) -> None:
        iid = instance_id("big", "a")
        job = _job("j", [{**_big(1.0), "kind": "build"}, _spec("t", after=["big"])], states={"big": "done"}, running=True)
        job["shards"].append({"shard_id": iid, "instance_of": "big", "state": "ready", "ready_at": NOW})
        job["build_hosts"] = [{"build_id": "big", "host": "a", "run": iid, "state": "pending"}]
        self.assertIn((iid, "a"), _started(_plan([job], [_host("a", 40.0)])))
        res = _plan([job], [_host("a", 40.0)], reached=self.REACHED)
        self.assertEqual(res.too_large, [("j", iid, 44.0, 40.0)])

    def test_one_no_host_can_hold_ends(self) -> None:
        res = _plan([_job("j", [_big()])], [_host("a", 40.0), _host("b", 42.0, 2)], reached=self.REACHED)
        self.assertEqual((res.too_large, res.blocked_reasons[BIG], res.starts), ([(*BIG, 44.0, 42.0)], "too-large", []))
        self.assertIn("outgrew", describe("too-large")[1])

    def test_a_host_short_of_room_only_now_is_waited_for_without_a_hold(self) -> None:
        old = {**_job("j", [_big()]), "prio": "high"}
        old["shards"][0]["ready_at"] = NOW - 10 * CFG.aging_s
        for running in (0, 2):
            with self.subTest(running=running):
                res = _plan([old], [_host("a", 40.0, running, max_room_gib=50.0)], reached=self.REACHED)
                self.assertEqual((res.too_large, res.blocked_reasons[BIG], res.aged_hold_for, res.starts), ([], "mem", None, []))


class TestCommandSizes(unittest.TestCase):
    """The last runs of the command say that no host can hold it (#7956): a build waited 31 minutes
    for an empty host, whose memory ended it after 45 s as it had ended its last runs."""

    HOSTS = {"a": 40.0, "b": 47.0}

    def _res(self, sizes: list[float], *, ago_s: float = 3600.0, busy: int = 0, spec: dict[str, Any] | None = None,
             ok: tuple[int, ...] = (), **kw: Any) -> PlanResult:
        """The plan of `big` after runs of `sizes` GiB, a minute apart, the newest `ago_s` ago; memory
        ended all but those at the places `ok`, which ended by themselves."""
        spec = spec or _big()
        rows = [{"key_exact": spec["key_exact"], "key_family": spec["key_family"], "anon_gib": gib, "mean_cores": 1.0, "wall_s": 45.0,
                 "exit_code": 0 if i in ok else MEMORY_KILL_EXIT, "censored": 0 if i in ok else (KILL_HOST, KILL_OWN)[i % 2],
                 "recorded_at": NOW - ago_s - 60.0 * (len(sizes) - 1 - i)}
                for i, gib in enumerate(sizes)]
        hosts = kw.pop("hosts", None) or [_host(h, gib, busy) for h, gib in self.HOSTS.items()]
        return _plan([_job("j", [spec])], hosts, history=History(rows), **{"rooms_watched": True, **kw})

    def test_one_whose_last_runs_all_outgrew_every_host_is_not_tried_nor_waits(self) -> None:
        for busy in (0, 2):
            with self.subTest(busy=busy):
                res = self._res([10.0, 50.0, 49.0, 52.0], busy=busy)
                self.assertEqual((res.too_large, res.blocked_reasons[BIG], res.starts), ([(*BIG, 49.0, 47.0)], "too-large", []))
                self.assertEqual([gib for _, gib in res.too_large_runs[BIG]], [50.0, 49.0, 52.0])

    def test_a_reservation_above_every_room_alone_waits_and_gets_its_try(self) -> None:
        for sizes in ([], [50.0, 52.0], [50.0, 46.0, 52.0], [50.0, 47.0, 52.0]):
            with self.subTest(sizes=sizes):
                busy = self._res(sizes, busy=2)
                self.assertEqual((busy.too_large, busy.blocked_reasons[BIG], busy.starts), ([], "mem", []))
                self.assertEqual(_started(self._res(sizes)), [("big", "b")])

    def test_one_whose_runs_ended_by_themselves_above_every_room_is_tried(self) -> None:
        """Three jobs of 12-16: the last runs of their command had ended OK at 30.3 GiB, no host had
        more than 28.6 GiB of room, and each of the three ended OK."""
        for sizes, room in (([30.3, 30.3, 30.3], 28.6), ([30.3, 30.3, 30.4], 28.4), ([30.3, 30.4, 30.5], 28.0)):
            for ok in ((0, 1, 2), (0,), (1,), (2,)):
                with self.subTest(sizes=sizes, ok=ok):
                    self.assertEqual(_started(self._res(sizes, ok=ok, hosts=[_host("a", room)])), [("big", "a")])
            self.assertTrue(self._res(sizes, hosts=[_host("a", room)]).too_large)

    def test_it_gets_a_try_once_the_newest_of_those_runs_is_old(self) -> None:
        sizes = [50.0, 49.0, 52.0]
        self.assertTrue(self._res(sizes, ago_s=KILLED_RUNS_AGE_S - 1.0).too_large)
        self.assertEqual(_started(self._res(sizes, ago_s=KILLED_RUNS_AGE_S)), [("big", "b")])

    def test_the_rooms_of_the_whole_hour_count_and_of_the_hosts_that_may_run_it(self) -> None:
        sizes = [50.0, 49.0, 52.0]
        self.assertEqual(self._res(sizes, busy=2, hosts=[_host("a", 40.0, 2, max_room_gib=49.5)]).too_large, [])
        for reached in ({}, {("j", "other"): 60.0}):
            self.assertEqual(self._res(sizes, rooms_watched=False, reached=reached).too_large, [])
        self.assertEqual(self._res(sizes, hosts_away=True).too_large, [])
        mac = _host("mac", 60.0, only=frozenset({"mac"}))
        self.assertEqual(self._res(sizes, hosts=[_host("a", 40.0), mac]).too_large, [(*BIG, 49.0, 40.0)])

    def test_the_runs_of_another_command_of_its_profile_say_nothing(self) -> None:
        """`lake build VerexRust` ended at 0.1 GiB minutes before `lake build VerexRustTests` was refused."""
        runs_of = {**_big(), "key_exact": "other"}
        rows_res = self._res([50.0, 49.0, 52.0], spec=runs_of)
        self.assertTrue(rows_res.too_large)
        history = History([{"key_exact": "other", "key_family": _big()["key_family"], "anon_gib": 50.0, "mean_cores": 1.0, "wall_s": 45.0,
                            "exit_code": MEMORY_KILL_EXIT, "censored": KILL_HOST, "recorded_at": NOW - 60.0}] * 3)
        self.assertEqual(_plan([_job("j", [_big()])], [_host("a", 40.0)], history=history, rooms_watched=True).too_large, [])


class TestDispatcher(unittest.TestCase):
    """Shard `a` of job `j`, killed by its host's memory at 20 GiB below its reservation."""

    def setUp(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        (Path(td.name) / "config.toml").write_text('timezone = "UTC"\n')
        cfg = load_config(home=td.name, allow_unsafe_fs=True)
        cfg.queues["q"] = QueueConfig(name="q", max_shard_mem_cap_gib=64.0)
        self.store = LocalStore(cfg)
        self.addCleanup(self.store.close)
        self.disp = dispatcher.Dispatcher(self.store, cfg, queue_name="q")
        self.disp._sync_worker_events = lambda workers: None  # type: ignore[method-assign]  # no worker daemon to reach
        self.events: list[tuple[str, dict[str, Any]]] = []
        log = self.disp.events.event

        def event(ev: str, t: float, **fields: Any) -> None:
            self.events.append((ev, fields))
            log(ev, t, **fields)

        self.disp.events.event = event  # type: ignore[method-assign]
        self.history: list[dict[str, Any]] = []
        record = self.store.record_shard_history

        def recorded(**kw: Any) -> Any:
            self.history.append(kw)
            return record(**kw)

        self.store.record_shard_history = recorded  # type: ignore[method-assign]

    def _run(self, *shards: str, idempotent: bool = True) -> None:
        now = dispatcher.now_ts()
        self.store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id="j", manifest={
            "workspace": "/ws", "source": {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": "/ws", "writes": {}},
            "shards": [{**_spec(s), "idempotent": idempotent} for s in shards]})
        self.store.update_job_state(job_id="j", state="running", started_at=now - 60.0, shards=[
            {"shard_id": s, "state": "running", "attempts": 1, "attempt_host": "remote:w1", "attempt_token": f"tok-{s}",
             "started_at": now - 60.0, "tree": "host"} for s in shards])

    def _worker(self, name: str, room_gib: float, **state: Any) -> None:
        self.store.set_queue_meta("q", worker_state_key(name), {
            "cpu_budget": 8.0, "avail_room_gib": room_gib, "checkouts": {"url": "http://x"}, "containment": "cgroupv2",
            "units": {}, "receipts": {}, **state})

    def _seen(self, room_gib: float, mem_gib: float) -> None:
        """A tick that sees `a` hold `mem_gib` on `w1`, which has `room_gib` beside it."""
        self._worker("w1", room_gib, units={"tok-a": {**self.UNIT, "mem_gib": mem_gib}})
        self.disp.tick()

    def _oom(self, peak_gib: float = 20.0, **units: dict[str, Any]) -> None:
        """`a`'s end arrives from `w1`: the kernel ended it for its host's memory."""
        self._worker("w1", 15.0, units=units, receipts={"tok-a": {
            "exit_code": 137, "oom_killed": True, "unit_oom": False, "peak_gib": peak_gib, "wall_s": 50.0, "cpu_s": 40.0}})

    def _row(self, sid: str = "a") -> dict[str, Any]:
        job = self.store.get_job("j")
        assert job is not None
        return next(s for s in job["shards"] if s["shard_id"] == sid)

    def _event(self, name: str) -> dict[str, Any]:
        return next(f for ev, f in self.events if ev == name)

    UNIT = {"alive": True, "pid": 11, "pgid": 11, "mem_gib": 3.0, "cpu_s": 30.0, "cpu_used_s": 30.0, "ema_cores": 1.0, "meas_cores": 1.0}

    def _censored(self) -> list[int]:
        return [int(r["censored"]) for r in self.store.load_shard_history(queue_name="q")]

    def test_a_kill_alone_that_took_most_of_the_room_is_the_shards_own_size(self) -> None:
        self._run("a")
        self._seen(7.0, 18.0)  # 25 GiB of room: 20 is 0.8 of it
        self._oom()
        self._worker("w2", 30.0)
        self.disp.tick()
        self.assertTrue(self._event("preempt")["alone"])
        self.assertEqual(self._censored(), [KILL_OWN])
        start = self._event("start")  # the retry goes where that size fits
        self.assertEqual((start["worker"], start["attempt"]), ("w2", 2))
        self.assertGreaterEqual(start["est"]["bound"], 20.0)

    def test_a_kill_alone_with_most_of_the_room_free_is_pressure_and_still_a_floor(self) -> None:
        """What took the memory was outside the queue (agents, builds by hand)."""
        self._run("a")
        self._seen(8.0, 18.0)  # 26 GiB
        self._oom()
        self._worker("w2", 30.0)
        self.disp.tick()
        self.assertTrue(self._event("preempt")["alone"])
        self.assertEqual(self._censored(), [KILL_HOST])
        self.assertEqual(self.disp._reached, {("j", "a"): 20.0})
        self.assertGreaterEqual(self._event("start")["est"]["bound"], 20.0)

    def test_a_kill_alone_with_no_room_known_is_pressure(self) -> None:
        self._run("a")
        self._oom()  # the first tick of this dispatcher
        self.disp.tick()
        self.assertTrue(self._event("preempt")["alone"])
        self.assertEqual(self._censored(), [KILL_HOST])

    def test_a_kill_beside_another_shard_is_pressure_and_still_a_floor(self) -> None:
        self._run("a", "b")
        self._seen(1.0, 19.0)
        self._oom(**{"tok-b": self.UNIT})
        self.disp.tick()
        self.assertFalse(self._event("preempt")["alone"])
        self.assertEqual(self._censored(), [KILL_HOST])
        self.assertEqual(self.disp._reached, {("j", "a"): 20.0})

    def test_one_no_host_can_hold_fails_at_once(self) -> None:
        self._run("a")
        self._oom()
        self.disp.tick()
        row = self._row()
        self.assertEqual((row["state"], row["exit_code"], row["blocked_why"], row["attempts"], row["peak_gib"]),
                         ("failed", MEMORY_KILL_EXIT, "too-large", 1, 20.0))
        self.assertEqual({k: self._event("too_large")[k] for k in ("reached_gib", "room_gib")}, {"reached_gib": 20.0, "room_gib": 15.0})
        self.assertIn("no host that may run it has had more than 15.0G", " ".join(a["detail"] for a in self.store.list_alerts()))
        self.disp.tick()
        job = self.store.get_job("j")
        assert job is not None
        self.assertEqual((job["state"], self.disp._reached), ("failed", {}))

    def test_pressure_crossings_are_per_reporter_and_stale_reports_clear(self) -> None:
        self.disp.qcfg.pressure_groups = _merge_queue_cfg("q", {"pressure_groups": {
            "mac": dict(compressor_gib=10, swap_used_gib=5, reserves_gib={"vm": 4, "peer": 1}),
            "second": dict(compressor_gib=9, swap_used_gib=3, reserves_gib={"other": 2}),
        }}).pressure_groups
        clock = [1_800_000_000.0]

        def tick(compressor: Any, swap: Any, *, stale: bool = False) -> list[float]:
            self._worker("mac", 20, compressor_gib=compressor, swap_used_gib=swap)
            if stale:
                clock[0] += WORKER_STALE_S + 1
            self._worker("second", 10, compressor_gib=0, swap_used_gib=3)
            for name in ("vm", "peer", "other"):
                self._worker(name, 10)
            st = self.disp._tick_inputs(False)
            views = {w.name: w for w in self.disp._worker_views(st)}
            self.assertEqual(views["vm"].max_room_gib, 10)
            for gib in (8, 12):
                starts = _started(_plan([_job("j", [_big(gib)])], [views["vm"]]))
                self.assertEqual(starts, [] if views["vm"].pressure_reserve_gib else [("big", "vm")])
            return [views[name].pressure_reserve_gib for name in ("vm", "peer", "other")]

        with unittest.mock.patch.object(time, "time", lambda: clock[0]):
            self.assertEqual(tick(10, 0), [4, 1, 2])
            self.assertEqual(tick(8, 0), [4, 1, 2])
            self.assertEqual(tick(7, 3), [0, 0, 2])
            self.assertEqual(tick(0, 5), [4, 1, 2])
            self.assertEqual(tick(10, 5, stale=True), [0, 0, 2])
            self.assertEqual(tick(9, 4), [0, 0, 2])
            for bad in (None, True, "1", -1):
                self.assertEqual(tick(10, bad), [0, 0, 2])

    def test_room_the_host_had_a_moment_ago_counts(self) -> None:
        self._run("a")
        self._worker("w1", 30.0, units={"tok-a": self.UNIT})
        self.disp.tick()
        self._oom()
        self.disp.tick()
        self.assertEqual((self._row()["state"], self._row()["attempts"]), ("ready", 1))
        with unittest.mock.patch.object(dispatcher, "ROOM_WINDOW_S", 0.0):
            self.disp.tick()
        self.assertEqual(self._row()["blocked_why"], "too-large")

    def test_an_eviction_is_judged_the_same(self) -> None:
        for before_gib, want in ((0.0, KILL_OWN), (5.0, KILL_HOST)):
            with self.subTest(before_gib=before_gib):
                self.setUp()
                self._run("a")
                self._seen(before_gib, 9.0)
                self._worker("w1", 1.0, units={"tok-a": {**self.UNIT, "mem_gib": 9.0}}, pressure_reason="host_floor")
                self.disp.tick()
                self.assertTrue(self._event("preempt")["alone"])
                self.assertEqual(self._censored(), [want])
                self.assertEqual(self.disp._reached, {("j", "a"): 9.0})

    def test_none_fails_while_a_host_seen_within_the_hour_is_away(self) -> None:
        """The 60 GiB host is restarted; `a` reached 50 GiB, and only the 36 GiB one is online."""
        clock = [1_800_000_000.0]
        with unittest.mock.patch.object(time, "time", lambda: clock[0]):
            self._run("a")
            self._worker("large", 60.0)
            clock[0] += WORKER_STALE_S + 1.0
            self._worker("w1", 36.0, receipts={"tok-a": {
                "exit_code": 137, "oom_killed": True, "unit_oom": False, "peak_gib": 50.0, "wall_s": 50.0, "cpu_s": 40.0}})
            for away_s, state in ((0.0, "ready"), (dispatcher.ROOM_WINDOW_S - 2 * WORKER_STALE_S, "ready"),
                                  (2 * WORKER_STALE_S, "failed")):
                clock[0] += away_s
                if away_s:
                    self._worker("w1", 36.0)
                self.disp.tick()
                self.disp.tick()
                self.assertEqual(self._row()["state"], state, away_s)
                self.assertEqual(self._row()["blocked_why"], "too-large" if state == "failed" else "mem")
            self.assertEqual([ev for ev, _ in self.events].count("too_large"), 1)

    def test_a_command_that_outgrew_every_host_is_refused_once_the_rooms_are_watched_for_an_hour(self) -> None:
        clock = [1_800_000_000.0]
        with unittest.mock.patch.object(time, "time", lambda: clock[0]):
            self._worker("w1", 47.0, units={"tok-b": self.UNIT})  # `b` keeps `w1` from being empty
            self._run("a", "b")
            self.store.update_job_state(job_id="j", shards=[{"shard_id": "a", "state": "ready", "attempts": 0, "ready_at": clock[0]}])
            spec = _spec("a")
            for gib in (51.0, 50.4, 52.0):
                self.store.record_shard_history(queue_name="q", key_exact=spec["key_exact"], key_family=spec["key_family"], anon_gib=gib,
                                                mean_cores=1.0, wall_s=45.0, exit_code=MEMORY_KILL_EXIT, censored=True, host_pressure=True)
            self.disp.tick()
            self.assertEqual((self._row()["state"], self._row()["blocked_why"]), ("ready", "mem"))
            clock[0] += dispatcher.ROOM_WINDOW_S
            self._worker("w1", 47.0, units={"tok-b": self.UNIT})
            self.disp.tick()
        row = self._row()
        self.assertEqual((row["state"], row["exit_code"], row["attempts"], row["peak_gib"]), ("failed", MEMORY_KILL_EXIT, 0, None))
        glyph, words = describe(row["blocked_why"])
        self.assertEqual(glyph, describe("too-large")[0])
        for part in ("51.0G 1.0 h ago, 50.4G 1.0 h ago, 52.0G 1.0 h ago", "more than 50.0G of room", "or after 2027-01-15 20:00 UTC"):
            self.assertIn(part, words)
        self.assertIn(words, " ".join(a["detail"] for a in self.store.list_alerts()))
        self.assertEqual([gib for _, gib in self._event("too_large")["runs"]], [51.0, 50.4, 52.0])

    def test_it_starts_on_the_host_that_comes_back(self) -> None:
        clock = [1_800_000_000.0]
        with unittest.mock.patch.object(time, "time", lambda: clock[0]):
            self._run("a")
            self._worker("large", 60.0)
            clock[0] += WORKER_STALE_S + 1.0
            self._oom(50.0)
            self.disp.tick()
            self.assertEqual(self._row()["state"], "ready")
            self._worker("large", 60.0)
            self.disp.tick()
        self.assertEqual(self._event("start")["worker"], "large")


if __name__ == "__main__":
    unittest.main()
