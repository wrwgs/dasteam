# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Outputs fetched to a host are written by the builds that run after them (docs/scheduling.md, the
write sets of "The scheduler"): a build tool may not take them as its own and make them again, so two
such builds do not run together there, nor one of them beside a shard that reads those outputs, and
one that may start goes before new readers. Where the prerequisite was built nothing changes."""

from __future__ import annotations

import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue import checks
from dasteam.queue.blocked import describe
from dasteam.queue.scheduler import (Accounts, AgedHold, CandidateShard, History, PlanEstimate, PlanResult, RunningShardView,
                                     checkout_key, fetched_before, plan, run_files, shard_specs)
from test_shard_placement import NOW, WS, _job, _spec, _view

HOST = "m2"
FETCHED = "fetch:m1"
CFG = QueueConfig(max_starts_per_tick=0, aging_s=180.0)


def _estimate(c: CandidateShard, _worker: str | None) -> PlanEstimate:
    return PlanEstimate(cores=float(c.spec["cores"]), expected_s=c.spec["expected_s"], typical_gib=0.1, bound_gib=0.1, mean_gib=0.1)


def _dag(jid: str = "j", *, via: str | None = FETCHED, states: dict[str, str] | None = None, readers: int = 1,
         build_cores: int = 1, tree: str | None = None) -> dict[str, Any]:
    """The build `lib`, done and there on `HOST` (`via`), the builds `K1` and `K2` after it, and `readers`
    tasks `T<i>` that read its outputs, those after `T0` through it."""
    specs = [_spec("lib", kind="build", writes=[f"{WS}/lib/out"]),
             _spec("K1", kind="build", writes=[f"{WS}/k1/out"], after=["lib"], cores=build_cores),
             _spec("K2", kind="build", writes=[f"{WS}/k2/out"], after=["lib"], cores=build_cores),
             *(_spec(f"T{i}", after=["lib"]) for i in range(readers))]
    job = _job(jid, specs, states={"lib": "done", **{s["id"]: "pending" for s in specs[1:]}, **(states or {})}, running=True)
    job["build_hosts"] = [{"build_id": "lib", "host": HOST, "run": f"lib@{HOST}", "state": "done", "via": via}]
    if tree is not None:
        job["manifest"]["source"]["tree"] = tree
    return job


def _run(job: dict[str, Any], sid: str, *, started_at: float = NOW - 10.0, expected_s: float = 30.0) -> RunningShardView:
    """`sid` of `job` running on `HOST`, as the dispatcher shows it to the plan."""
    next(s for s in job["shards"] if s["shard_id"] == sid).update(state="running", attempt_host=f"worker:{HOST}")
    spec = shard_specs(job)[sid]
    return RunningShardView(
        job_id=job["id"], shard_id=sid, who="alice", team="default", prio="medium", **run_files(job, spec, HOST), pools={},
        bound_gib=0.1, mem_gib=0.1, counted_cores=float(spec["cores"]), started_at=started_at, expected_s=expected_s, worker=HOST,
        checkout_key=checkout_key(job))


def _plan(jobs: list[dict[str, Any]], running: list[RunningShardView] | None = None, *, now: float = NOW, cores: float = 16.0,
          last_hold: AgedHold | None = None, **view: Any) -> PlanResult:
    running = running or []
    return plan(jobs=jobs, running=running, accounts=Accounts(aged_dispatches=1), history=History(), cfg=CFG, now=now,
                workers=[_view(HOST, cores, running, **view)], estimate=_estimate, last_hold=last_hold)


def _started(res: PlanResult) -> list[str]:
    return sorted(c.shard_id for c in res.starts)


class TestTwoBuilds(unittest.TestCase):
    def test_two_builds_after_a_fetched_one_do_not_start_together(self) -> None:
        res = _plan([_dag(states={"K1": "ready", "K2": "ready"})])
        self.assertEqual(len(res.starts), 1)
        self.assertEqual(list(res.blocked_reasons.values()), ["writes"])

    def test_they_do_where_it_was_built(self) -> None:
        for via in (None, "key"):
            res = _plan([_dag(via=via, states={"K1": "ready", "K2": "ready"})])
            self.assertEqual((_started(res), res.blocked_reasons), (["K1", "K2"], {}), via)

    def test_one_waits_while_the_other_runs(self) -> None:
        job = _dag(states={"K2": "ready"})
        res = _plan([job], [_run(job, "K1")])
        self.assertEqual((_started(res), res.blocked_reasons), ([], {("j", "K2"): "writes"}))


class TestReaders(unittest.TestCase):
    def test_a_build_waits_for_a_running_reader(self) -> None:
        for via, starts, waits in ((FETCHED, [], {("j", "K1"): "outputs-read"}), (None, ["K1"], {})):
            job = _dag(via=via, states={"K1": "ready"})
            res = _plan([job], [_run(job, "T0")])
            self.assertEqual((_started(res), res.blocked_reasons), (starts, waits), via)

    def test_a_reader_waits_for_a_running_build(self) -> None:
        for via, starts, waits in ((FETCHED, [], {("j", "T0"): "outputs-written"}), (None, ["T0"], {})):
            job = _dag(via=via, states={"T0": "ready"})
            res = _plan([job], [_run(job, "K1")])
            self.assertEqual((_started(res), res.blocked_reasons), (starts, waits), via)

    def test_readers_run_together(self) -> None:
        job = _dag(states={"T1": "ready", "T2": "ready"}, readers=3)
        self.assertEqual(_started(_plan([job], [_run(job, "T0")])), ["T1", "T2"])

    def test_jobs_that_share_the_checkout_exclude_each_other_and_others_do_not(self) -> None:
        for tree, starts in ((None, []), ("3" * 40, ["K1"])):
            reads, builds = _dag("reads"), _dag("builds", states={"K1": "ready"}, tree=tree)
            self.assertEqual(_started(_plan([reads, builds], [_run(reads, "T0")])), starts, tree)

    def test_the_wait_has_words_and_names_the_shard(self) -> None:
        for runs, waits, why, does in (("T0", "K1", "outputs-read", "reads"), ("K1", "T0", "outputs-written", "may write"),
                                       ("K1", "K2", "writes", "may write")):
            job = _dag(states={waits: "ready"})
            res = _plan([job], [_run(job, runs)])
            self.assertEqual(res.blocked_reasons, {("j", waits): why})
            self.assertEqual(describe(why)[0], "✎")
            self.assertEqual(checks.writes_holder(job, waits), f"waits for {runs}, which {does} the outputs of lib fetched to {HOST}")


class TestTheBuildGoesFirst(unittest.TestCase):
    def _ticks(self, via: str | None) -> list[tuple[float, str]]:
        """What starts, and when, over ticks of 5 s: two readers of 20 s run, one is ready anew in every tick,
        older than `K1`, which is ready from the start and runs 20 s."""
        job = _dag(via=via, readers=40, states={"K1": "ready"})
        rows = {s["shard_id"]: s for s in job["shards"]}
        rows["K1"]["ready_at"] = NOW
        running = [_run(job, "T0", started_at=NOW - 15.0, expected_s=20.0), _run(job, "T1", started_at=NOW - 10.0, expected_s=20.0)]
        log: list[tuple[float, str]] = []
        for tick in range(12):
            now = NOW + 5.0 * tick
            for r in [r for r in running if now >= r.started_at + 20.0]:
                running.remove(r)
                rows[r.shard_id]["state"] = "done"
            rows[f"T{tick + 2}"].update(state="ready", ready_at=NOW - 60.0)
            for c in _plan([job], running, now=now).starts:
                running.append(_run(job, c.shard_id, started_at=now, expected_s=20.0))
                log.append((now - NOW, c.shard_id))
        return log

    def test_it_starts_when_the_running_readers_have_ended_and_no_new_one_started(self) -> None:
        log = self._ticks(FETCHED)
        self.assertEqual(log[0], (10.0, "K1"))  # T0 ends at 5 s, T1 at 10 s
        self.assertEqual({at for at, _ in log[1:]} & {15.0, 20.0, 25.0}, set())  # none beside it
        self.assertEqual({sid for at, sid in log if at == 30.0}, {f"T{i}" for i in range(2, 9)})  # those that waited

    def test_where_it_was_built_nothing_waits(self) -> None:
        self.assertEqual({(0.0, "K1"), (0.0, "T2"), (5.0, "T3")} - set(self._ticks(None)), set())

    def test_a_build_the_host_never_takes_keeps_no_reader(self) -> None:
        job = _dag(states={"K1": "ready", "T0": "ready"})
        big = lambda c, w: PlanEstimate(cores=1.0, expected_s=30.0, **dict.fromkeys(
            ("typical_gib", "bound_gib", "mean_gib"), 500.0 if c.is_build else 0.1))
        res = plan(jobs=[job], running=[], accounts=Accounts(), history=History(), cfg=CFG, now=NOW, estimate=big,
                   workers=[_view(HOST, 16.0)], reached={("j", "K1"): 400.0}, hosts_away=True)
        self.assertEqual((_started(res), res.blocked_reasons), (["T0"], {("j", "K1"): "outputs-read"}))

    def test_an_exclusive_reader_its_host_drains_for_starts(self) -> None:
        # The build may not start while the host drains for the reader: neither would start.
        job = _dag(states={"K1": "ready", "T0": "ready"})
        job["manifest"]["shards"][3]["pools"] = {"exclusive": 1}
        res = _plan([job], allow_exclusive=True)
        self.assertEqual((_started(res), res.blocked_reasons), (["T0"], {("j", "K1"): "drain-for-exclusive"}))


class TestAgedHold(unittest.TestCase):
    def _aged(self, sid: str, running: str, **kw: Any) -> tuple[dict[str, Any], PlanResult]:
        job = _dag(states={sid: "ready"}, **kw)
        next(s for s in job["shards"] if s["shard_id"] == sid)["ready_at"] = NOW - 900.0
        return job, _plan([job], [_run(job, running, expected_s=100.0)])

    def test_an_aged_build_holds_its_room_while_readers_run(self) -> None:
        _, res = self._aged("K1", "T0")
        self.assertEqual((res.aged_hold_for, res.shadow_s), (("j", "K1"), 90.0))  # when T0 ends

    def test_a_reader_that_waits_for_a_build_holds_nothing(self) -> None:
        _, res = self._aged("T0", "K1")
        self.assertEqual((res.blocked_reasons, res.aged_hold_for), ({("j", "T0"): "outputs-written"}, None))

    def test_a_held_reader_gives_way_to_a_build_that_became_ready(self) -> None:
        # The hold for T0 would refuse K1 its cores, and K1 keeps T0 from starting.
        job = _dag(states={"K1": "ready", "T0": "ready"}, build_cores=16)
        next(s for s in job["shards"] if s["shard_id"] == "T0")["ready_at"] = NOW - 900.0
        res = _plan([job], last_hold=AgedHold("j", "T0", HOST, NOW, NOW))
        self.assertEqual((_started(res), res.aged_hold_for, res.aged_hold_end), (["K1"], None, "outputs-written"))


class TestWhatCounts(unittest.TestCase):
    def test_only_builds_that_were_fetched_and_come_before(self) -> None:
        specs = [_spec("a", kind="build", writes=[f"{WS}/a"]), _spec("b", kind="build", writes=[f"{WS}/b"], after=["a"]),
                 _spec("t", after=["b"]), _spec("u", after=["t"]), _spec("free")]
        job = _job("j", specs)
        job["build_hosts"] = [{"build_id": "a", "host": "h1", "state": "done", "via": FETCHED},
                              {"build_id": "b", "host": "h1", "state": "done", "via": None},
                              {"build_id": "b", "host": "h2", "state": "done", "via": FETCHED}]
        by_id = {s["id"]: s for s in specs}
        a, b = by_id["a"]["writes"], by_id["b"]["writes"]
        names = lambda sid, **more: {h: len(ws) for h, ws in fetched_before(job, {**by_id[sid], **more}).items()}
        self.assertEqual(names("u"), {"h1": 1, "h2": 1})  # through `t`
        self.assertEqual((names("a"), names("b"), names("free")), ({}, {"h1": 1}, {}))
        self.assertEqual(names("b", id="b@h1", instance_of="b"), {"h1": 1})  # an instance comes after the same builds
        self.assertEqual(names("b", id="b@h1", instance_of="b", archive="fetch"), {})  # a fetch builds nothing
        self.assertEqual((len(a), len(b)), (1, 1))
        got = run_files(job, by_id["b"], "h1")
        self.assertEqual((len(got["writes"]), got["reads"], got["is_build"]), (2, [], True))
        self.assertEqual(len(run_files(job, by_id["b"], "h2")["writes"]), 1)


class TestFetchOverwritesLocalOutputs(unittest.TestCase):
    """A fetch writes directly into its build's output directory, unlinking and replacing files.
    Even when an upstream build sharing that directory was built locally (`via=None`), a fetch of
    another build targeting the same directory must not overlap shards downstream of it."""

    def _fetch_dag(self, jid: str = "j", *, states: dict[str, str] | None = None,
                   tree: str | None = None) -> dict[str, Any]:
        specs = [
            _spec("lib", kind="build", writes=[f"{WS}/lib/out"]),
            _spec("K1", kind="build", writes=[f"{WS}/k1/out"], after=["lib"]),
            _spec("K2", kind="build", writes=[f"{WS}/k2/out"], after=["lib"]),
            _spec("lib-extra", kind="build", writes=[f"{WS}/lib/out"], after=["lib"]),
            {**_spec("lib-extra#pack@m1", kind="task", writes=[f"{WS}/lib/out"], after=[]),
             "instance_of": "lib-extra", "archive": "pack"},
            {**_spec("lib-extra@m2", kind="build", writes=[f"{WS}/lib/out"], after=["lib-extra#pack@m1"]),
             "instance_of": "lib-extra", "archive": "fetch"},
        ]
        all_states = {
            "lib": "done",
            "K1": "pending",
            "K2": "pending",
            "lib-extra": "pending",
            "lib-extra#pack@m1": "done",
            "lib-extra@m2": "pending",
            **(states or {}),
        }
        job = _job(jid, specs, states=all_states, running=True)
        job["build_hosts"] = [
            {"build_id": "lib", "host": HOST, "run": f"lib@{HOST}", "state": "done", "via": None},
            {"build_id": "lib-extra", "host": HOST, "run": f"lib-extra@{HOST}", "state": "pending", "via": FETCHED},
        ]
        if tree is not None:
            job["manifest"]["source"]["tree"] = tree
        return job

    def test_fetch_waits_for_running_downstream_builds_of_local_lib(self) -> None:
        job = self._fetch_dag(states={"lib-extra@m2": "ready"})
        res = _plan([job], [_run(job, "K1"), _run(job, "K2")])
        self.assertEqual((_started(res), res.blocked_reasons), ([], {("j", "lib-extra@m2"): "outputs-read"}))

    def test_downstream_builds_wait_for_running_fetch_of_local_lib(self) -> None:
        job = self._fetch_dag(states={"K1": "ready", "K2": "ready"})
        res = _plan([job], [_run(job, "lib-extra@m2")])
        self.assertEqual(
            (_started(res), res.blocked_reasons),
            ([], {("j", "K1"): "outputs-written", ("j", "K2"): "outputs-written"}),
        )

    def test_all_three_ready_together_do_not_overlap(self) -> None:
        job = self._fetch_dag(states={"K1": "ready", "K2": "ready", "lib-extra@m2": "ready"})
        res = _plan([job])
        started = set(_started(res))
        self.assertEqual(started, {"lib-extra@m2"})
        self.assertEqual(res.blocked_reasons, {("j", "K1"): "outputs-written", ("j", "K2"): "outputs-written"})

    def test_fetch_in_different_checkout_does_not_block(self) -> None:
        reads = self._fetch_dag("reads")
        fetches = self._fetch_dag("fetches", states={"lib-extra@m2": "ready"}, tree="3" * 40)
        res = _plan([reads, fetches], [_run(reads, "K1"), _run(reads, "K2")])
        self.assertEqual((_started(res), res.blocked_reasons), (["lib-extra@m2"], {}))


if __name__ == "__main__":
    unittest.main()
