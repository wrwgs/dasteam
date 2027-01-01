# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A shard placed where a build it needs is not waits its turn like any other (docs/scheduling.md,
"Build outputs per machine"; #7092): it stays a candidate as old as it is, so it comes to hold room;
its build is asked for then, if not before, and the build's row is as old as the shard. Before, it
left the plan as soon as it was placed, and its build was asked for only while its cores were free:
on a full machine the shards behind it took each core that came free, for 23 minutes. Plans over a
simulated full machine, single plans, and the dispatcher's rows."""

from __future__ import annotations

import dataclasses
import sys
import unittest
from dataclasses import replace
from typing import Any

from cluster import Cluster
from dasteam.config import QueueConfig, load_config
from dasteam.queue.blocked import describe
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import (ROWS_OVER_CORES, Accounts, AgedHold, CandidateShard, History, PlanEstimate, PlanResult, RunningShardView,
                                     advance_dag, instance_id, plan)
from dasteam.store.db import LocalStore
from test_archive_transfer import _git
from test_git_source import submit_commit
from test_host_trees import TempDirCase
from test_shard_placement import NOW, _job, _spec, _view

HOST = "h"
CORES = 16
BIG_CORES = 8
TASK_S = 40.0  # on a full machine two of its cores come free per tick
TICK_S = 5.0
CFG = QueueConfig(max_starts_per_tick=0, aging_s=180.0)


def _estimate(c: CandidateShard, _worker: str | None) -> PlanEstimate:
    return PlanEstimate(cores=float(c.spec["cores"]), expected_s=c.spec["expected_s"], typical_gib=0.1, bound_gib=0.1, mean_gib=0.1)


def _big_job(ready_at: float, *, prio: str = "medium", writes: list[str] | None = None, build_cores: int = 1) -> dict[str, Any]:
    """`big` needs `B`, whose outputs are on no machine online."""
    job = _job("j", [_spec("B", kind="build", cores=build_cores, expected_s=1.0),
                     _spec("big", cores=BIG_CORES, expected_s=60.0, after=["B"], writes=writes)], states={"B": "done"}, running=True)
    job.update(prio=prio, build_hosts=[])
    job["shards"][1]["ready_at"] = ready_at
    return job


def _tasks(n: int, ready_at: float) -> dict[str, Any]:
    """A backlog of the same member's one-core tasks, ready later than `big`."""
    job = _job("k", [_spec(f"T{i}", expected_s=TASK_S) for i in range(n)], running=True)
    for i, sh in enumerate(job["shards"]):
        sh["ready_at"] = ready_at + i * 0.001
    return job


def _run(job: str, shard: str, started_at: float, *, cores: float = 1.0, expected_s: float = TASK_S) -> RunningShardView:
    return RunningShardView(job_id=job, shard_id=shard, who="alice", team="default", prio="medium", writes=[], pools={}, bound_gib=0.1,
                            mem_gib=0.1, counted_cores=cores, started_at=started_at, expected_s=expected_s, worker=HOST)


def _full(now: float) -> list[RunningShardView]:
    """The machine full of one-core tasks, which end one after another."""
    return [_run("old", f"r{i}", now - TASK_S * i / CORES) for i in range(CORES)]


def rows_over(running: list[RunningShardView]) -> list[RunningShardView]:
    """`running`, the first `ROWS_OVER_CORES` of them build rows that started on too few free cores:
    the next row waits for all of its own."""
    return [replace(r, over_cores=i < ROWS_OVER_CORES) for i, r in enumerate(running)]


def _plan(jobs: list[dict[str, Any]], running: list[RunningShardView], now: float = NOW) -> PlanResult:
    return plan(jobs=jobs, running=running, accounts=Accounts(aged_dispatches=1), history=History(), cfg=CFG, now=now,
                workers=[_view(HOST, float(CORES), running)], estimate=_estimate)


class FullMachine:
    """Ticks of one full machine: what a plan starts runs for its estimate; a build asked for gets
    its row, as `Dispatcher._ask_builds` makes it."""

    def __init__(self, ready_at: float) -> None:
        self.now = NOW
        self.big, self.tasks = _big_job(ready_at), _tasks(1000, NOW)
        self.running = _full(NOW)
        self.asked_at: float | None = None
        self.log: list[tuple[float, str]] = []

    def tick(self) -> None:
        jobs = {j["id"]: j for j in (self.big, self.tasks)}
        for r in [r for r in self.running if self.now - r.started_at >= r.expected_s]:
            self.running.remove(r)
            for sh in jobs[r.job_id]["shards"] if r.job_id in jobs else ():
                if sh["shard_id"] == r.shard_id:
                    sh["state"] = "done"
            for row in self.big["build_hosts"]:
                if row["run"] == r.shard_id:
                    row["state"] = "done"
        res = _plan([self.big, self.tasks], self.running, self.now)
        for c in res.starts:
            e = c.est_on(HOST)
            self.running.append(_run(c.job_id, c.shard_id, self.now, cores=e.cores, expected_s=e.expected_s))
            next(s for s in jobs[c.job_id]["shards"] if s["shard_id"] == c.shard_id)["state"] = "running"
            self.log.append((self.now, c.shard_id))
            for row in self.big["build_hosts"]:
                if row["run"] == c.shard_id:
                    row["state"] = "running"
        for _, b, h in res.host_builds:
            self.asked_at = self.now
            iid = instance_id(b, h)
            self.big["build_hosts"].append({"build_id": b, "host": h, "run": iid, "state": "pending"})
            self.big["shards"].append({"shard_id": iid, "instance_of": b, "state": "ready", "ready_at": res.wanted_since[("j", b, h)]})
        self.now += TICK_S

    def until_big_starts(self, most_s: float) -> tuple[float, list[str]]:
        """How long `big` waited from the first tick, and what started before it."""
        while not any(sid == "big" for _, sid in self.log):
            if self.now > NOW + most_s:
                raise AssertionError(f"not started in {most_s:.0f} s, its build asked for at {self.asked_at}; {len(self.log)} others started")
            self.tick()
        i = [sid for _, sid in self.log].index("big")
        return self.log[i][0] - NOW, [sid for _, sid in self.log[:i]]


class TestOnAFullMachine(unittest.TestCase):
    def test_an_old_shard_starts_before_those_behind_it(self) -> None:
        m = FullMachine(ready_at=NOW - 2 * CFG.aging_s)
        waited, before = m.until_big_starts(1200.0)
        self.assertLessEqual(waited, 6 * TICK_S)
        self.assertEqual(before, [instance_id("B", HOST)])
        self.assertEqual(m.asked_at, NOW)  # in the first plan, with no core free

    def test_a_young_one_waits_no_longer_than_its_age_to_hold(self) -> None:
        m = FullMachine(ready_at=NOW)
        waited, _ = m.until_big_starts(1200.0)
        self.assertLessEqual(waited, 2 * CFG.aging_s + 6 * TICK_S)
        assert m.asked_at is not None
        self.assertGreaterEqual(m.asked_at, NOW + 2 * CFG.aging_s)  # not while it holds nothing and has no cores


class TestHold(unittest.TestCase):
    OLD = NOW - 2 * CFG.aging_s

    def test_it_holds_and_asks_though_it_waits_for_cores(self) -> None:
        res = _plan([_big_job(self.OLD), _tasks(5, NOW)], _full(NOW))
        self.assertEqual(res.aged_hold_for, ("j", "big"))
        self.assertEqual(res.host_builds, [("j", "B", HOST)])
        self.assertEqual(res.wanted_since, {("j", "B", HOST): self.OLD})
        self.assertEqual(res.blocked_reasons[("j", "big")], "cpu")
        # Those behind it are short of cores as well: only one with room waits for the hold (below).
        self.assertEqual({why for (jid, _), why in res.blocked_reasons.items() if jid == "k"}, {"cpu"})
        by = res.asked_by[("j", "B", HOST)]
        self.assertEqual((by["asked_by"], by["waited_s"], by["start_why"]), ("big", NOW - self.OLD, "cpu"))
        self.assertLess(by["ready_s"], by["start_s"])

    def test_only_the_shard_that_holds_asks_without_cores(self) -> None:
        second = {**_big_job(self.OLD + 1.0), "id": "j2"}
        res = _plan([_big_job(self.OLD), second], _full(NOW))
        self.assertEqual(res.host_builds, [("j", "B", HOST)])
        self.assertEqual(res.blocked_reasons, {("j", "big"): "cpu", ("j2", "big"): "cpu"})
        for young in (_big_job(self.OLD + 1.0), _big_job(self.OLD, prio="low")):
            res = _plan([young], _full(NOW))
            self.assertEqual((res.aged_hold_for, res.host_builds), (None, []))
            self.assertEqual(res.blocked_reasons[("j", "big")], "cpu")

    def test_a_shard_waits_for_its_build_only_while_that_binds_its_start(self) -> None:
        """On a full machine a shard waits for cores, whether its build is asked for or not; on an idle
        one it waits for the build, which one of the two asked for."""
        job = _job("j", [
            _spec("B", kind="build", cores=1, expected_s=1.0),
            _spec("big", cores=BIG_CORES, expected_s=60.0, after=["B"]),
            _spec("sib", cores=BIG_CORES, expected_s=60.0, after=["B"]),
        ], states={"B": "done"}, running=True)
        job.update(prio="medium", build_hosts=[])
        job["shards"][1]["ready_at"] = self.OLD
        job["shards"][2]["ready_at"] = NOW
        res = _plan([job], _full(NOW))
        self.assertEqual(res.host_builds, [("j", "B", HOST)])
        self.assertEqual(res.blocked_reasons, {("j", "big"): "cpu", ("j", "sib"): "cpu"})
        res = _plan([job], [])
        self.assertEqual(res.host_builds, [("j", "B", HOST)])
        self.assertEqual(res.blocked_reasons, {("j", "big"): "host-build", ("j", "sib"): "host-build"})

        # The same when the build is already pending on the host.
        pending_job, _ = self._asked()
        pending_job["shards"][1]["ready_at"] = NOW
        self.assertEqual(_plan([pending_job], _full(NOW)).blocked_reasons[("j", "big")], "cpu")
        self.assertEqual(_plan([pending_job], []).blocked_reasons[("j", "big")], "host-build")

        self.assertEqual(describe("host-build"), ("⚒", "its builds are requested or running on its host"))

    def test_its_cores_stay_free_while_its_build_runs(self) -> None:
        job = _big_job(self.OLD)
        iid = instance_id("B", HOST)
        job["shards"].append({"shard_id": iid, "instance_of": "B", "state": "running", "ready_at": self.OLD})
        job["build_hosts"] = [{"build_id": "B", "host": HOST, "run": iid, "state": "running"}]
        running = [*_full(NOW)[:CORES - BIG_CORES - 1], _run("j", iid, NOW, expected_s=1.0)]
        res = _plan([job, _tasks(20, NOW)], running)  # its 8 cores are free, its build has 1 s left
        self.assertEqual((res.aged_hold_for, res.starts), (("j", "big"), []))
        self.assertEqual(res.blocked_reasons[("k", "T0")], "aged-hold")
        running[-1] = _run("j", iid, NOW, expected_s=TASK_S + 60.0)  # what ends before the outputs are there may start
        self.assertEqual(len(_plan([job, _tasks(20, NOW)], running).starts), BIG_CORES)

    def _asked(self, **big: Any) -> tuple[dict[str, Any], str]:
        """The job of an old `big` whose build has been asked for, and the build's row."""
        job, iid = _big_job(self.OLD, **big), instance_id("B", HOST)
        job["shards"].append({"shard_id": iid, "instance_of": "B", "state": "ready", "ready_at": self.OLD})
        job["build_hosts"] = [{"build_id": "B", "host": HOST, "run": iid, "state": "pending"}]
        return job, iid

    def test_a_build_larger_than_the_shard_holds_first(self) -> None:
        job, iid = self._asked(build_cores=BIG_CORES + 4)
        res = _plan([job, _tasks(20, NOW)], rows_over(_full(NOW)[:CORES - BIG_CORES]))
        self.assertEqual((res.aged_hold_for, res.starts), (("j", iid), []))

    def test_its_hold_is_not_against_its_build(self) -> None:
        # The build writes where the shard does: held against it, neither would ever start.
        job, iid = self._asked(writes=["/ws/out"])
        res = _plan([job, _tasks(20, NOW)], _full(NOW)[:CORES - BIG_CORES])
        self.assertEqual(res.aged_hold_for, ("j", "big"))
        self.assertEqual([c.shard_id for c in res.starts], [iid])

    def test_one_that_may_not_hold_does_not_stand_before_an_aged_start(self) -> None:
        # Between its age and twice that a medium shard holds nothing: the one free core goes to the
        # oldest that can start, though its member has used far more than the other.
        young = {**_job("o", [_spec("O")]), "who": "bob"}
        running = _full(NOW)[:CORES - 1]
        accounts = Accounts(aged_dispatches=0)
        accounts.debit(team="default", prio="medium", who="alice", shard_s=1000.0, now=NOW)
        res = plan(jobs=[_big_job(NOW - CFG.aging_s - 1.0), _tasks(1, NOW - CFG.aging_s), young], accounts=accounts, running=running,
                   history=History(), cfg=CFG, now=NOW, estimate=_estimate, workers=[_view(HOST, float(CORES), running)])
        self.assertEqual([c.shard_id for c in res.starts], ["T0"])

    def test_a_build_that_failed_on_every_machine_holds_nothing(self) -> None:
        job = _big_job(self.OLD)
        job["build_hosts"] = [{"build_id": "B", "host": HOST, "run": instance_id("B", HOST), "state": "failed"}]
        res = _plan([job, _tasks(5, NOW)], _full(NOW)[:CORES - 1])
        self.assertEqual((res.build_failed, res.aged_hold_for, res.host_builds), ([("j", "big")], None, []))
        self.assertEqual(res.blocked_reasons[("j", "big")], "host-build-failed")


class TestOnADrainedHost(unittest.TestCase):
    """`E` runs alone and needs `A` and then `B`, whose outputs are on `HOST`, which takes no exclusive shard;
    `quiet` does and drains for it. The older tasks fill `HOST`, are placed on `quiet` as well, and start there
    only after `E`. `wide` holds room on `HOST`, so `E` holds none (10760: `quiet` stood empty for 40 minutes)."""

    WIDE = AgedHold("w", "wide", HOST, NOW, NOW - 10.0)

    def _jobs(self, prio: str = "medium") -> list[dict[str, Any]]:
        lead = _job("j", [_spec("A", kind="build", expected_s=5.0), _spec("B", kind="build", expected_s=5.0, after=["A"]),
                          {**_spec("E", expected_s=60.0, after=["B"]), "pools": {"exclusive": 1}}],
                    states={"A": "done", "B": "done"}, running=True)
        lead.update(prio=prio, build_hosts=[{"build_id": b, "host": HOST, "run": b, "state": "done"} for b in "AB"])
        lead["shards"][2]["ready_at"] = NOW - 2 * CFG.aging_s
        wide = _job("w", [_spec("wide", cores=CORES)], running=True)
        wide["manifest"]["pin"] = {"host": HOST, "reason": "test"}
        wide["shards"][0]["ready_at"] = NOW - 3 * CFG.aging_s
        return [lead, _tasks(100, NOW - 2.5 * CFG.aging_s), wide]

    def _plan(self, jobs: list[dict[str, Any]], on_quiet: list[RunningShardView], now: float = NOW) -> PlanResult:
        full = [replace(r, started_at=now, expected_s=1000.0) for r in _full(now)]
        return plan(jobs=jobs, running=[*full, *on_quiet], accounts=Accounts(aged_dispatches=1), history=History(), cfg=CFG, now=now,
                    workers=[_view(HOST, float(CORES), full), _view("quiet", 22.0, on_quiet, allow_exclusive=True)],
                    estimate=_estimate, last_hold=self.WIDE)

    def test_its_builds_are_asked_for_there_and_it_starts(self) -> None:
        jobs = self._jobs()
        lead, started, now = jobs[0], [], NOW
        on_quiet: list[RunningShardView] = []
        while "E" not in started and now < NOW + 60.0:
            states = {r.shard_id: "done" for r in on_quiet if now - r.started_at >= r.expected_s}
            on_quiet = [r for r in on_quiet if r.shard_id not in states]
            res = self._plan(jobs, on_quiet, now)
            self.assertEqual((res.draining, res.aged_hold), (["quiet"], self.WIDE))
            for c in res.starts:
                self.assertEqual((c.job_id, c.worker), ("j", "quiet"))
                started.append(c.shard_id)
                states[c.shard_id] = "running"
                on_quiet.append(replace(_run("j", c.shard_id, now, expected_s=c.spec["expected_s"]), worker="quiet"))
            for sh in lead["shards"]:
                sh["state"] = states.get(sh["shard_id"], sh["state"])
            for row in lead["build_hosts"]:
                row["state"] = states.get(row["run"], row["state"])
            for _, b, h in res.host_builds:
                iid = instance_id(b, h)
                lead["build_hosts"].append({"build_id": b, "host": h, "run": iid, "state": "pending"})
                lead["shards"].append({"shard_id": iid, "instance_of": b, "state": "ready", "ready_at": now})
            now += TICK_S
        self.assertEqual(started, [instance_id("A", "quiet"), instance_id("B", "quiet"), "E"])

    def test_it_is_placed_before_what_its_drain_holds_back(self) -> None:
        for prio in ("medium", "low"):
            res = self._plan(self._jobs(prio), [])
            # Nothing of the tasks is ahead of a medium lead; a low one drains for no medium shard: they go first.
            first = prio == "medium"
            self.assertEqual(res.host_builds, [("j", "A", "quiet")] if first else [], prio)
            self.assertEqual(any(c.job_id == "k" and c.worker == "quiet" for c in res.starts), not first, prio)


class TestRowsAreAsOldAsTheirShard(TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        ws = self.tmp / "ws"
        ws.mkdir()
        (ws / "src.txt").write_text("v1")
        _git(ws, "init", "--quiet")
        _git(ws, "add", ".")
        _git(ws, "commit", "--quiet", "-m", "source")
        cfg = load_config(home=self.tmp / "home")
        qcfg = cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(self.tmp / "git"))
        self.store = LocalStore(cfg)
        self.c = Cluster(self.store, cfg, self.tmp, lock=False)
        self.addCleanup(self.c.close)
        raw = {"workspace": str(ws), "shards": [
            {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", "pass"], "outputs": ["built"], "cores": 1},
            {"id": "T", "after": ["B"], "cmd": [sys.executable, "-c", "pass"], "cores": 1}]}
        manifest, _ = validate_manifest(raw, base_dir=ws, cores_budget=16, queue_cfg=qcfg)
        self.job = "j"
        submit_commit(self.store, self.tmp / "git", manifest, job_id="j", queue_name="default", who="alice",
                      team="default", prio="medium", label="j")

    def _row(self, sid: str) -> dict[str, Any]:
        job = self.store.get_job(self.job)
        assert job is not None
        return next(s for s in job["shards"] if s["shard_id"] == sid)

    def _jobs(self) -> dict[str, dict[str, Any]]:
        job = self.store.get_job(self.job)
        assert job is not None
        return {self.job: job}

    def test_an_ask_a_withdrawal_and_another_ask(self) -> None:
        key, iid = (self.job, "B", "m"), instance_id("B", "m")
        disp = self.c.disp
        disp._ask_builds(self._jobs(), [key], 1000.0, since={key: 400.0})
        self.assertEqual((self._row(iid)["state"], self._row(iid)["ready_at"]), ("ready", 400.0))
        disp._withdraw_builds(self._jobs(), set(), set(), 1010.0)
        self.assertEqual(self._row(iid)["state"], "cancelled")
        disp._ask_builds(self._jobs(), [key], 1020.0, since={key: 400.0})
        self.assertEqual((self._row(iid)["state"], self._row(iid)["ready_at"]), ("ready", 400.0))

    def test_an_older_shard_that_comes_to_wait_for_it(self) -> None:
        key, iid = (self.job, "B", "m"), instance_id("B", "m")
        self.c.disp._ask_builds(self._jobs(), [key], 1000.0, since={key: 900.0})
        for since, ready_at in ((400.0, 400.0), (950.0, 400.0)):  # never younger again
            self.c.disp._withdraw_builds(self._jobs(), {key}, set(), 1010.0, {key: since})
            self.assertEqual((self._row(iid)["state"], self._row(iid)["ready_at"]), ("ready", ready_at))

    def test_a_row_that_waited_for_its_pack(self) -> None:
        specs = [_spec("B", kind="build"), _spec("T", after=["B"])]
        job = _job("j", specs, states={"B": "done", "T": "pending"})
        job["shards"].append({"shard_id": instance_id("B", "m"), "instance_of": "B", "state": "pending", "ready_at": 400.0})
        got = {u["shard_id"]: u["ready_at"] for u in advance_dag(job, 1000.0)}
        self.assertEqual(got, {"T": 1000.0, instance_id("B", "m"): 400.0})


class TestExclusiveHostBuildHold(unittest.TestCase):
    """Regression for #14192 (job 0101-093628-b9de): an aged shard waiting for an exclusive host
    build must never be placed on or aged-held on a worker without `exclusive = true`; when no
    online host qualifies, it fails in one tick with `no-exclusive`."""

    def _b9de_job(self, *, pending_on: str | None = None, ready_at: float = NOW - 600.0) -> dict[str, Any]:
        job = _job(
            "0101-093628-b9de",
            [
                {**_spec("fixtures-445", kind="build", cores=1, expected_s=60.0), "pools": {"exclusive": 1}},
                _spec("verdict", cores=1, expected_s=10.0, after=["fixtures-445"]),
            ],
            states={"fixtures-445": "done"},
            running=True,
        )
        job.update(prio="medium", build_hosts=[])
        job["shards"][1]["ready_at"] = ready_at
        if pending_on is not None:
            iid = instance_id("fixtures-445", pending_on)
            job["build_hosts"].append({"build_id": "fixtures-445", "host": pending_on, "run": iid, "state": "pending"})
            job["shards"].append({"shard_id": iid, "instance_of": "fixtures-445", "state": "ready", "ready_at": ready_at})
        return job

    def test_no_exclusive_worker_fails_in_one_tick_and_never_holds(self) -> None:
        workers = [
            replace(_view(h, 16.0, []), allow_exclusive=False)
            for h in ("adagio", "allegro", "alo-dev2", "mto-dev5", "presto")
        ]
        for pending_on in (None, "mto-dev5"):
            with self.subTest(pending_on=pending_on):
                job = self._b9de_job(pending_on=pending_on)
                res = plan(jobs=[job], running=[], accounts=Accounts(aged_dispatches=1), history=History(),
                           cfg=CFG, now=NOW, workers=workers, estimate=_estimate)
                self.assertIsNone(res.aged_hold_for)
                self.assertEqual(res.build_failed, [("0101-093628-b9de", "verdict")])
                self.assertEqual(res.blocked_reasons[("0101-093628-b9de", "verdict")], "no-exclusive")
                self.assertEqual(res.host_builds, [])

    def test_stale_hold_on_non_exclusive_worker_ends_in_one_tick(self) -> None:
        workers = [
            replace(_view(h, 16.0, []), allow_exclusive=False)
            for h in ("adagio", "alo-dev2", "mto-dev5", "presto")
        ]
        last = AgedHold("0101-093628-b9de", "verdict", "mto-dev5", promised_at=NOW - 30.0, since=NOW - 300.0)
        res = plan(jobs=[self._b9de_job(pending_on="mto-dev5")], running=[], accounts=Accounts(aged_dispatches=1),
                   history=History(), cfg=CFG, now=NOW, workers=workers, estimate=_estimate, last_hold=last)
        self.assertIsNone(res.aged_hold_for)
        self.assertEqual(res.aged_hold_end, "gone")
        self.assertEqual(res.build_failed, [("0101-093628-b9de", "verdict")])
        self.assertEqual(res.blocked_reasons[("0101-093628-b9de", "verdict")], "no-exclusive")

    def test_places_on_exclusive_worker_and_releases_non_exclusive_hold(self) -> None:
        busy_run = _run("other", "r0", NOW, cores=15.0, expected_s=300.0)
        excl = replace(_view("alo-dev2", 16.0, [replace(busy_run, worker="alo-dev2")]), allow_exclusive=True)
        non_excl = replace(_view("mto-dev5", 16.0, []), allow_exclusive=False)
        last = AgedHold("0101-093628-b9de", "verdict", "mto-dev5", promised_at=NOW - 30.0, since=NOW - 300.0)
        res = plan(jobs=[self._b9de_job(pending_on="mto-dev5")], running=list(excl.running),
                   accounts=Accounts(aged_dispatches=1), history=History(), cfg=CFG, now=NOW,
                   workers=[non_excl, excl], estimate=_estimate, last_hold=last)
        self.assertEqual(res.build_failed, [])
        self.assertEqual(res.placed[("0101-093628-b9de", "verdict")]["host"], "alo-dev2")
        self.assertEqual(res.aged_hold_end, "host")
        self.assertIsNotNone(res.aged_hold_moved)
        assert res.aged_hold_moved is not None
        self.assertEqual((res.aged_hold_moved["from"], res.aged_hold_moved["to"]), ("mto-dev5", "alo-dev2"))
        self.assertNotIn(("0101-093628-b9de", "fixtures-445", "mto-dev5"), res.wanted)

class TestExclusiveHostBuildHoldDispatcher(TempDirCase):
    def test_dispatcher_fails_verdict_with_no_exclusive_reason(self) -> None:
        ws = self.tmp / "ws"
        ws.mkdir()
        _git(ws, "init", "--quiet")
        _git(ws, "config", "user.email", "t@example.com")
        _git(ws, "config", "user.name", "t")
        (ws / "f").write_text("x\n")
        _git(ws, "add", ".")
        _git(ws, "commit", "--quiet", "-m", "init")
        cfg = load_config(home=self.tmp / "home")
        qcfg = cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(self.tmp / "git"))
        store = LocalStore(cfg)
        c = Cluster(store, cfg, self.tmp, lock=False)
        self.addCleanup(c.close)
        raw = {"workspace": str(ws), "shards": [
            {"id": "fixtures-445", "kind": "build", "cmd": [sys.executable, "-c", "pass"],
             "outputs": ["built"], "cores": 1, "pools": {"exclusive": 1}},
            {"id": "verdict", "after": ["fixtures-445"], "cmd": [sys.executable, "-c", "pass"], "cores": 1}]}
        manifest, _ = validate_manifest(raw, base_dir=ws, cores_budget=16, queue_cfg=qcfg)
        submit_commit(store, self.tmp / "git", manifest, job_id="b9de", queue_name="default",
                      who="alice", team="default", prio="medium", label="b9de")
        job = store.get_job("b9de")
        assert job is not None
        c.disp._fail_unbuildable({"b9de": job}, [("b9de", "verdict")], NOW, {("b9de", "verdict"): "no-exclusive"})
        after = store.get_job("b9de")
        assert after is not None
        verdict = next(s for s in after["shards"] if s["shard_id"] == "verdict")
        self.assertEqual((verdict["state"], verdict["blocked_why"]), ("failed", "no-exclusive"))


if __name__ == "__main__":
    unittest.main()
