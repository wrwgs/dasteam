# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A build is asked for on a host only when its outputs bind the start of the shard placed there
(docs/scheduling.md, "Build outputs per machine"): a shard that waits there longer for the work ahead, a
core floor or memory may still be placed elsewhere, since placement is revised every tick. A
build asked for on a host that no shard placed in a tick needs there, not started, is withdrawn. And
a build whose own run made no outputs is asked for nowhere: an `always` shard after it runs without."""

from __future__ import annotations

import collections
import dataclasses
import json
import sys
import unittest
from types import SimpleNamespace
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import (
    CandidateShard,
    Accounts,
    AgedHold,
    History,
    PlanResult,
    RunningShardView,
    WorkerView,
    instance_id,
    pack_id,
    plan,
)
from dasteam.store.db import LocalStore

from cluster import COORDINATOR, Cluster, git_workspace
from test_archive_placement import _backlog, _from_home, _plan
from test_shard_placement import NOW, WS, _history, _job, _running, _spec, _view
from test_git_source import submit_commit
from test_host_trees import TempDirCase, _metrics
from test_archive_transfer import _git


class TestAskWhenTheOutputsBind(unittest.TestCase):
    def test_a_shard_that_waits_longer_for_the_work_ahead_asks_nothing_yet(self) -> None:
        # The coordinator, which has B's outputs, has 21/22 cores busy for 30 minutes (1 core free
        # for the pack, 2-core T0 waits 30 minutes); mac2 is full for 500 s, longer than a fetch of
        # B's outputs there: the shard is placed on mac2 and waits there for its cores, not for the
        # outputs, so nothing is asked yet; it still needs them there.
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 21, ends_in_s=1800.0)),
                   _view("mac2", 16.0, _running("mac2", 16, ends_in_s=500.0))]
        res = _plan([_backlog(1)], workers, build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.placed[("j", "T0")]["host"], "mac2")
        self.assertEqual((res.host_builds, res.fetch, res.packs), ([], {}, []))
        self.assertEqual(res.wanted, {("j", "B", "mac2")})
        self.assertEqual(res.blocked_reasons[("j", "T0")], "cpu")

    def test_a_shard_whose_start_the_outputs_bind_asks_for_them(self) -> None:
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 21, ends_in_s=1800.0)),
                   _view("mac2", 16.0, _running("mac2", 16, ends_in_s=5.0))]
        res = _plan([_backlog(1)], workers, build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {("j", "B", "mac2"): COORDINATOR})
        self.assertEqual(res.wanted, {("j", "B", "mac2")})
        self.assertEqual(res.blocked_reasons[("j", "T0")], "host-build")
        by = res.asked_by[("j", "B", "mac2")]
        self.assertEqual((by["asked_by"], by["start_why"], by["start_s"]), ("T0", "host-build", by["ready_s"]))
        self.assertGreaterEqual(by["waited_s"], 0.0)

    def _behind_one_long_shard(self, *jobs: dict[str, Any], **mac2: Any) -> PlanResult:
        """T0 (1 core) of `j` and `jobs`; the coordinator, which has B's outputs, is full for
        30 minutes, and mac2 runs one 4-core shard for 900 s on its 16 cores: 12 cores free."""
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
                   _view("mac2", 16.0, _running("mac2", 1, ends_in_s=900.0, cores=4.0), **mac2)]
        res = _plan([*jobs, _backlog(1, task_cores=1)], workers, build_s=8.0, fetch_from=None)
        self.assertEqual(res.placed[("j", "T0")]["host"], "mac2")
        self.assertEqual(res.wanted, {("j", "B", "mac2")})
        return res

    def test_a_shard_with_its_cores_free_on_a_mostly_idle_host_asks_for_its_builds(self) -> None:
        res = self._behind_one_long_shard()
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.placed[("j", "T0")]["start_s"], 8.0)
        self.assertEqual(res.placed[("j", "T0")]["finish_s"]["mac2"], 38.0)
        self.assertEqual(res.blocked_reasons[("j", "T0")], "host-build")

    def test_shards_placed_earlier_in_the_pass_take_the_free_cores(self) -> None:
        for n, asked, expected_start in ((11, [("j", "B", "mac2")], 8.0), (12, [], 30.0)):
            first = _job("first", [_spec(f"F{i}") for i in range(n)])
            first["created_at"] = 800.0
            for sh in first["shards"]:
                sh["ready_at"] = 800.0
            res = self._behind_one_long_shard(first)
            self.assertEqual({res.placed[("first", f"F{i}")]["host"] for i in range(n)}, {"mac2"})
            self.assertEqual(res.host_builds, asked, n)
            self.assertEqual(res.placed[("j", "T0")]["start_s"], expected_start, n)
            self.assertEqual(res.blocked_reasons[("j", "T0")],
                             "host-build" if asked else "cpu", n)

    def test_a_shard_with_free_cores_that_waits_longer_for_memory_asks_nothing_yet(self) -> None:
        res = self._behind_one_long_shard(avail_room_gib=0.2)
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.placed[("j", "T0")]["start_s"], 900.0)
        self.assertEqual(res.blocked_reasons[("j", "T0")], "mem")

    def test_a_shard_that_waits_longer_for_a_throttled_host_names_the_floor(self) -> None:
        res = self._behind_one_long_shard(backpressure="cpu_throttled")
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.blocked_reasons[("j", "T0")], "floor")

    def test_bound_instance_ahead_consumes_free_cores_for_both_start_and_ask(self) -> None:
        # A bound build instance on mac2 (12 cores, 60 s) placed earlier in the pass consumes mac2's
        # remaining 12 free cores and records its 60 s end time, so T0 waits 60 s (> 8 s) and asks nothing.
        bound = _job("early", [_spec("E", kind="build", cores=12, expected_s=60.0)], states={"E": "done"})
        bound["created_at"] = 800.0
        bound["shards"].append({"shard_id": instance_id("E", "mac2"), "instance_of": "E",
                                "state": "ready", "ready_at": 800.0})
        res = self._behind_one_long_shard(bound)
        self.assertEqual(res.placed[("j", "T0")]["start_s"], 60.0)
        self.assertEqual(res.host_builds, [])


class TestReplayCost(unittest.TestCase):
    """The host comparison charges `JOIN_GAIN_S` for a placement that would still have to ask for a
    build, so a build once asked for holds the shards that wait for it (docs/scheduling.md, "Placement")."""

    @staticmethod
    def _at(home_s: float, *rows: dict[str, Any], jobs: list[dict[str, Any]] | None = None,
            planned: dict[tuple[str, str], str] | None = None, mac2: list[RunningShardView] | None = None) -> PlanResult:
        """T0 (30 s) needs B (200 s), which the coordinator, full for `home_s`, has; mac2 is free but
        for `mac2`, and its `build_hosts` rows are `rows`."""
        job = _backlog(1)
        job["build_hosts"] += rows
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=home_s)), _view("mac2", 16.0, mac2)]
        return plan(jobs=[job, *(jobs or [])], running=[r for w in workers for r in w.running], accounts=Accounts(),
                    history=_history(200.0), cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers,
                    planned=planned)

    @staticmethod
    def _row(state: str) -> dict[str, Any]:
        return {"build_id": "B", "host": "mac2", "state": state, "run": instance_id("B", "mac2")}

    def test_a_new_build_must_save_more_than_its_charge(self) -> None:
        # mac2 would finish T0 in 230 s, its 200 s build there included, 20 s sooner than the coordinator.
        res = self._at(220.0)
        placed = res.placed[("j", "T0")]
        self.assertEqual((placed["host"], placed["finish_s"], placed["replay_s"]),
                         (COORDINATOR, {COORDINATOR: 250.0, "mac2": 230.0}, {"mac2": 200.0}))
        self.assertEqual((res.host_builds, res.wanted), ([], set()))
        # 40 s sooner: the build's own time, which the start there waits for, is not charged again.
        self.assertEqual(self._at(240.0).host_builds, [("j", "B", "mac2")])

    def test_a_build_asked_for_or_running_keeps_the_placement(self) -> None:
        # The same loads once B was asked for on mac2, or runs there: the shard stays, B is still wanted.
        run = RunningShardView(job_id="j", shard_id="B@mac2", who="alice", team="default", prio="medium", writes=[],
                               pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0, started_at=NOW,
                               expected_s=200.0, worker="mac2")
        for state, running in (("pending", None), ("running", [run])):
            res = self._at(220.0, self._row(state), mac2=running)
            self.assertEqual(res.placed[("j", "T0")]["host"], "mac2", state)
            self.assertNotIn("replay_s", res.placed[("j", "T0")], state)
            self.assertEqual((res.host_builds, res.wanted), ([], {("j", "B", "mac2")}), state)
        self.assertEqual(self._at(100.0, self._row("pending")).placed[("j", "T0")]["host"], COORDINATOR)

    def test_a_build_asked_for_in_this_pass_is_not_charged_again(self) -> None:
        job = _backlog(2)
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=450.0)), _view("mac2", 16.0)]
        res = _plan([job], workers, build_s=200.0, fetch_from=None)
        self.assertEqual(res.placed[("j", "T0")]["replay_s"], {"mac2": 200.0})
        self.assertEqual(res.placed[("j", "T1")]["host"], "mac2")
        self.assertNotIn("replay_s", res.placed[("j", "T1")])
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])

    def test_a_move_from_no_asked_or_running_build_is_counted_by_reason(self) -> None:
        key = ("j", "T0")

        def moves(home_s: float, last: str, *rows: dict[str, Any]) -> tuple[Any, Any]:
            res = self._at(home_s, *rows, planned={key: last})
            return res.replans, res.replans_other

        res = self._at(220.0)
        self.assertEqual((res.replans, res.replans_other), ([], {}))  # planned nowhere before
        self.assertEqual(moves(220.0, COORDINATOR), ([], {}))
        # B is done on the coordinator, not on mac2: neither way is a build asked for or running left.
        self.assertEqual(moves(450.0, COORDINATOR), ([], {"cpu": 1}))
        self.assertEqual(moves(220.0, "mac2"), ([], {"replay": 1}))
        self.assertEqual(moves(220.0, "mac2", self._row("failed")), ([], {"host-build-failed": 1}))
        self.assertEqual(moves(220.0, "away"), ([], {"gone": 1}))

    def test_a_move_from_an_asked_or_running_build_is_named_though_the_new_host_has_it(self) -> None:
        key = ("j", "T0")
        for state in ("pending", "running"):  # on mac2; B is done on the coordinator
            res = self._at(100.0, self._row(state), planned={key: "mac2"})
            self.assertEqual([r[:4] for r in res.replans], [(*key, "mac2", COORDINATOR)], state)
            self.assertEqual(res.replans_other, {}, state)


class TestWithdraw(TempDirCase):
    def test_a_build_asked_for_that_no_placed_shard_needs_is_withdrawn(self) -> None:
        ws = self.tmp / "ws"
        ws.mkdir()
        (ws / "src.txt").write_text("v1")
        _git(ws, "init", "--quiet")
        _git(ws, "add", ".")
        _git(ws, "commit", "--quiet", "-m", "source")
        git_root = self.tmp / "git"
        cfg = load_config(home=self.tmp / "home")
        qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(git_root), pin_teams=["default"])
        cfg.queues["default"] = qcfg
        store = LocalStore(cfg)
        c = Cluster(store, cfg, self.tmp, lock=False)
        c.load = {c.coordinator: _metrics()}
        try:
            raw = {"workspace": str(ws), "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", "open('built', 'w')"], "outputs": ["built"],
                 "cores": 1, "mem_gib": 0.5, "expected_s": 5},
                {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 5,
                 "cmd": [sys.executable, "-c", "pass"]}]}
            manifest, _ = validate_manifest(raw, base_dir=ws, cores_budget=16, queue_cfg=qcfg)
            # Pinned to a host that is not online: no shard of it is placed anywhere.
            manifest["pin"] = {"host": "away", "reason": "a placement test"}
            submit_commit(store, git_root, manifest, job_id="j", queue_name="default", who="alice", team="default",
                          prio="medium", label="j")
            # B asked for on the coordinator (by a placement of an earlier tick), not started.
            iid = instance_id("B", c.coordinator)
            store.update_job_state(job_id="j", instances=[{"shard_id": iid, "instance_of": "B"}],
                                   shards=[{"shard_id": iid, "state": "ready", "ready_at": 0.0}],
                                   build_hosts=[{"build_id": "B", "host": c.coordinator, "state": "pending", "run": iid}])
            c.tick()
            job = store.get_job("j")
            row = next(s for s in job["shards"] if s["shard_id"] == iid)
            self.assertEqual((row["state"], row["attempt_token"]), ("cancelled", None), json.dumps(job["shards"]))
            self.assertEqual(job["build_hosts"], [])
            self.assertEqual([e["shard"] for e in c.events("host_build_withdrawn")], [iid])

            # B, last planned on a host that is gone and had no build of it, is planned on this one: the
            # tick counts it. It starts there, so nothing of it is kept for the next plan.
            manifest.pop("pin")
            submit_commit(store, git_root, manifest, job_id="k", queue_name="default", who="alice", team="default",
                          prio="medium", label="k")
            c.disp._planned = {("k", "B"): "away", ("k", "T"): "away"}
            c.tick()
            self.assertEqual((c.events("replan"), c.events("tick")[-1]["replans"]), ([], {"gone": 1}))
            self.assertEqual(c.disp._planned, {})

            # The `replan` event, of a move the plan named.
            c.disp._log_replans(SimpleNamespace(  # type: ignore[arg-type]
                now=1.0, active_jobs=[], plan_res=PlanResult(replans=[("k", "T", "mac2", c.coordinator, "cpu")])), set())
            self.assertEqual([{k: e[k] for k in ("job", "shard", "from", "to", "reason")} for e in c.events("replan")],
                             [{"job": "k", "shard": "T", "from": "mac2", "to": c.coordinator, "reason": "cpu"}])
        finally:
            c.close()
            store.close()


class TestAfterABuildWithoutOutputs(TempDirCase):
    """An `always` shard after a build that failed (#8574). Before, the plan ran the failed build again
    with its whole chain on each other host, and then failed the shard, which never ran."""

    def _job(self, state: str = "failed", hosts: tuple[str, ...] = ("h1",)) -> dict[str, Any]:
        """`A` is done on h1; `B`, after it, ended as `state` on `hosts`; `T` runs whatever became of `B`."""
        specs = [_spec("A", kind="build", expected_s=5.0), _spec("B", kind="build", expected_s=5.0, after=["A"]),
                 {**_spec("T", after=["B"]), "always": True}]
        job = _job("j", specs, states={"A": "done", "B": state}, running=True)
        job["build_hosts"] = [{"build_id": "A", "host": "h1", "run": "A", "state": "done"},
                              *({"build_id": "B", "host": h, "run": "B" if h == "h1" else instance_id("B", h), "state": "failed"}
                                for h in hosts)]
        return job

    def _plan(self, job: dict[str, Any], running: list[RunningShardView] | None = None) -> PlanResult:
        return _plan([job], [_view("h1", 8.0, running), _view("h2", 8.0)], build_s=5.0, fetch_from=None)

    def test_it_starts_where_the_other_builds_are_and_nothing_runs_again(self) -> None:
        for state, hosts in (("failed", ("h1",)), ("failed", ("h1", "h2")), ("cancelled", ()), ("skipped", ())):
            with self.subTest(state=state, hosts=hosts):
                res = self._plan(self._job(state, hosts))
                self.assertEqual((res.host_builds, res.build_failed, res.wanted), ([], [], set()))
                self.assertEqual([(c.shard_id, c.target) for c in res.starts], [("T", "h1")])

    def test_placed_elsewhere_it_asks_for_the_done_build_alone(self) -> None:
        job, busy = self._job(), _running("h1", 8, ends_in_s=5000.0)
        res = self._plan(job, busy)
        self.assertEqual((res.host_builds, res.wanted), ([("j", "A", "h2")], {("j", "A", "h2")}))
        # Once `A` is there too, it starts there: `B` is not waited for.
        job["build_hosts"].append({"build_id": "A", "host": "h2", "run": instance_id("A", "h2"), "state": "done"})
        res = self._plan(job, busy)
        self.assertEqual((res.host_builds, [(c.shard_id, c.target) for c in res.starts]), ([], [("T", "h2")]))

    def test_a_row_asked_for_before_is_not_wanted(self) -> None:
        # Asked for by an older plan and not started: `_withdraw_builds` cancels what is not wanted.
        job, iid = self._job(), instance_id("B", "h2")
        job["shards"].append({"shard_id": iid, "instance_of": "B", "state": "ready", "ready_at": NOW})
        job["build_hosts"].append({"build_id": "B", "host": "h2", "run": iid, "state": "pending"})
        self.assertEqual(self._plan(job).wanted, set())

    def test_the_job_runs_it_and_fails_by_its_build(self) -> None:
        ws = git_workspace(self.tmp / "ws")
        cfg = load_config(home=self.tmp / "home")
        qcfg = cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(self.tmp / "git"))
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        c = Cluster(store, cfg, self.tmp, lock=False)
        self.addCleanup(c.close)
        c.add_worker("m", cfg=c.coordinator_config())
        raw = {"workspace": str(ws), "shards": [
            {"id": "A", "kind": "build", "cmd": [sys.executable, "-c", "open('a', 'w')"], "outputs": ["a"], "cores": 1},
            {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", "raise SystemExit(1)"], "outputs": ["b"], "cores": 1,
             "after": ["A"]},
            {"id": "T", "after": ["B"], "always": True, "cores": 1,
             "cmd": [sys.executable, "-c", "open('a')"]}]}
        manifest, _ = validate_manifest(raw, base_dir=ws, cores_budget=16, queue_cfg=qcfg)
        submit_commit(store, self.tmp / "git", manifest, job_id="j", queue_name="default", who="alice",
                      team="default", prio="medium", label="j")
        c.run("j")
        job = store.get_job("j")
        assert job is not None
        self.assertEqual({s["shard_id"]: s["state"] for s in job["shards"] if not s.get("instance_of")},
                         {"A": "done", "B": "failed", "T": "done"})
        self.assertEqual(job["state"], "failed")
        self.assertEqual([e for e in c.events("host_build") if e["build"] == "B"], [])
        self.assertEqual(c.events("host_build_failed"), [])


class TestOutputsNotThere(unittest.TestCase):
    """A build predicted to take no time on a host has still made no outputs there: the shards after
    it wait for it. Before, they started at once in whatever the host's checkout held."""

    def test_a_build_predicted_at_zero_is_waited_for(self) -> None:
        specs = [_spec("A", kind="build", expected_s=0.0), _spec("T", after=["A"])]
        job = _job("j", specs, states={"A": "done"}, running=True)
        job["build_hosts"] = [{"build_id": "A", "host": "h1", "run": "A", "state": "done"}]
        real = CandidateShard.est_on

        def no_time(cand: CandidateShard, host: str) -> Any:
            # As the learned model answers for a build it has only seen reuse everything.
            est = real(cand, host)
            return dataclasses.replace(est, expected_s=0.0) if cand.shard_id.startswith("A") else est

        with mock.patch.object(CandidateShard, "est_on", no_time):
            res = _plan([job], [_view("h1", 8.0, _running("h1", 8, ends_in_s=5000.0)), _view("h2", 8.0)],
                        build_s=0.0, fetch_from=None)
        self.assertEqual([c.shard_id for c in res.starts], [])
        self.assertEqual(res.host_builds, [("j", "A", "h2")])


class _ZeroRemainingRun(RunningShardView):
    """A running build whose predicted remaining time has hit 0.0 (overrunning), still not `done`."""

    def remaining_s(self, now: float) -> float:
        return 0.0


class TestFrontierBuildAsks(unittest.TestCase):
    """PR 3 (C): `_ready_s` asks only frontier builds (every prereq `done` on the host) while
    keeping full-chain `ready_s`, and `PlanResult.wanted` ignores bound build instances so an
    abandoned chain unwinds in one tick."""

    @staticmethod
    def _workers_home_full() -> list[Any]:
        return [
            _view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
            _view("mac2", 16.0),
        ]

    @staticmethod
    def _plan_raw(
        jobs: list[dict[str, Any]],
        workers: list[Any],
        *,
        extra_running: list[RunningShardView] | None = None,
        fetch_from: Any = None,
        learned: dict[str, float] | None = None,
    ) -> PlanResult:
        running = [r for w in workers for r in w.running] + list(extra_running or [])
        rows = [
            {"key_exact": k, "key_family": k, "anon_gib": 0.5, "mean_gib": None, "mean_cores": 1.0,
             "wall_s": s, "exit_code": 0, "recorded_at": NOW - 100.0 + i}
            for k, s in (learned or {}).items()
            for i in range(5)
        ]
        more: dict[str, Any] = {} if fetch_from is None else {"fetch_from": fetch_from}
        return plan(
            jobs=jobs,
            running=running,
            accounts=Accounts(),
            history=History(rows),
            cfg=QueueConfig(max_starts_per_tick=0, archive_transfer=fetch_from is not None),
            now=NOW,
            workers=workers,
            **more,
        )

    def test_serial_chain_asks_only_frontier_while_keeping_full_ready_s(self) -> None:
        # B1 (10 s) -> B2 (20 s) -> B3 (30 s) -> T: all done on coordinator, none on mac2.
        specs = [
            _spec("B1", kind="build", expected_s=10.0),
            _spec("B2", kind="build", expected_s=20.0, after=["B1"]),
            _spec("B3", kind="build", expected_s=30.0, after=["B2"]),
            _spec("T", expected_s=15.0, after=["B3"]),
        ]
        job = _job("j", specs, states={"B1": "done", "B2": "done", "B3": "done"})
        job["build_hosts"] = [
            {"build_id": b, "host": COORDINATOR, "state": "done", "run": b}
            for b in ("B1", "B2", "B3")
        ]

        # Tick 1: full chain ready_s == 60 s, but ONLY frontier B1 is asked.
        r1 = self._plan_raw([job], self._workers_home_full())
        self.assertEqual(r1.placed[("j", "T")]["host"], "mac2")
        self.assertEqual(r1.placed[("j", "T")]["ready_s"], 60.0)
        self.assertEqual(r1.host_builds, [("j", "B1", "mac2")])
        self.assertEqual(r1.wanted, {("j", "B1", "mac2"), ("j", "B2", "mac2"), ("j", "B3", "mac2")})

        # Tick 2: B1 finishes on mac2 -> ready_s == 50 s, ONLY B2 is asked.
        job["build_hosts"].append({"build_id": "B1", "host": "mac2", "state": "done", "run": instance_id("B1", "mac2")})
        r2 = self._plan_raw([job], self._workers_home_full())
        self.assertEqual(r2.placed[("j", "T")]["ready_s"], 50.0)
        self.assertEqual(r2.host_builds, [("j", "B2", "mac2")])
        self.assertEqual(r2.wanted, {("j", "B2", "mac2"), ("j", "B3", "mac2")})

        # Tick 3: B2 finishes on mac2 -> ready_s == 30 s, ONLY B3 is asked.
        job["build_hosts"].append({"build_id": "B2", "host": "mac2", "state": "done", "run": instance_id("B2", "mac2")})
        r3 = self._plan_raw([job], self._workers_home_full())
        self.assertEqual(r3.placed[("j", "T")]["ready_s"], 30.0)
        self.assertEqual(r3.host_builds, [("j", "B3", "mac2")])
        self.assertEqual(r3.wanted, {("j", "B3", "mac2")})

    def test_overrunning_running_prereq_with_zero_remaining_s_does_not_ask_dependent(self) -> None:
        # B1@mac2 is still running with remaining_s == 0.0 (overrunning); B2 must NOT be asked
        # until B1's build_hosts state is actually `done` (guards against `before == 0.0`).
        specs = [
            _spec("B1", kind="build", expected_s=10.0),
            _spec("B2", kind="build", expected_s=20.0, after=["B1"]),
            _spec("T", expected_s=15.0, after=["B2"]),
        ]
        b1_run = instance_id("B1", "mac2")
        job = _job("j", specs, states={"B1": "done", "B2": "done"})
        job["shards"].append({"shard_id": b1_run, "instance_of": "B1", "state": "running"})
        job["build_hosts"] = [
            {"build_id": "B1", "host": COORDINATOR, "state": "done", "run": "B1"},
            {"build_id": "B2", "host": COORDINATOR, "state": "done", "run": "B2"},
            {"build_id": "B1", "host": "mac2", "state": "running", "run": b1_run},
        ]
        overrunning = _ZeroRemainingRun(
            job_id="j", shard_id=b1_run, who="alice", team="default", prio="medium",
            writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
            started_at=NOW - 100.0, expected_s=10.0, worker="mac2",
        )
        workers = [
            _view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
            _view("mac2", 16.0, [overrunning]),
        ]
        res = self._plan_raw([job], workers)
        self.assertEqual(res.placed[("j", "T")]["host"], "mac2")
        self.assertEqual(res.placed[("j", "T")]["ready_s"], 20.0)
        self.assertEqual(res.host_builds, [])

    def test_parallel_frontier_asks_all_unblocked_roots_but_not_join(self) -> None:
        # B1 (10 s) and B2 (25 s) have no unmet prereqs -> B3 (30 s) -> T.
        specs = [
            _spec("B1", kind="build", expected_s=10.0),
            _spec("B2", kind="build", expected_s=25.0),
            _spec("B3", kind="build", expected_s=30.0, after=["B1", "B2"]),
            _spec("T", expected_s=15.0, after=["B3"]),
        ]
        job = _job("j", specs, states={"B1": "done", "B2": "done", "B3": "done"})
        job["build_hosts"] = [
            {"build_id": b, "host": COORDINATOR, "state": "done", "run": b}
            for b in ("B1", "B2", "B3")
        ]

        # Tick 1: both B1 and B2 are frontier; B3 is not; ready_s == max(10, 25) + 30 == 55 s.
        r1 = self._plan_raw([job], self._workers_home_full())
        self.assertEqual(r1.placed[("j", "T")]["ready_s"], 55.0)
        self.assertEqual(r1.host_builds, [("j", "B1", "mac2"), ("j", "B2", "mac2")])

        # Tick 2: B1 is done on mac2, B2 is running -> B3 still waits on B2, asks nothing.
        b2_run = instance_id("B2", "mac2")
        job["build_hosts"].extend([
            {"build_id": "B1", "host": "mac2", "state": "done", "run": instance_id("B1", "mac2")},
            {"build_id": "B2", "host": "mac2", "state": "running", "run": b2_run},
        ])
        b2_rv = RunningShardView(
            job_id="j", shard_id=b2_run, who="alice", team="default", prio="medium",
            writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
            started_at=NOW, expected_s=15.0, worker="mac2",
        )
        workers_b2 = [
            _view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
            _view("mac2", 16.0, [b2_rv]),
        ]
        r2 = self._plan_raw([job], workers_b2)
        self.assertEqual(r2.placed[("j", "T")]["ready_s"], 45.0)
        self.assertEqual(r2.host_builds, [])

        # Tick 3: both B1 and B2 are done on mac2 -> B3 is now frontier and asked.
        job["build_hosts"][-1]["state"] = "done"
        r3 = self._plan_raw([job], self._workers_home_full())
        self.assertEqual(r3.placed[("j", "T")]["ready_s"], 30.0)
        self.assertEqual(r3.host_builds, [("j", "B3", "mac2")])

    def test_non_frontier_portable_build_defers_fetch_and_pack_until_prereq_done(self) -> None:
        # B1 (bound, 20 s) -> B2 (portable, 600 s build vs 5 s pack + 5 s fetch) -> T.
        b1 = {**_spec("B1", kind="build", expected_s=20.0, writes=[f"{WS}/out1"]), "bound_outputs": True}
        b2 = _spec("B2", kind="build", expected_s=600.0, writes=[f"{WS}/out2"], after=["B1"])
        t = _spec("T", cores=2, expected_s=10.0, after=["B2"])
        job = _job("j", [b1, b2, t], states={"B1": "done", "B2": "done"})
        job["build_hosts"] = [
            {"build_id": "B1", "host": COORDINATOR, "state": "done", "run": "B1", "source": "tree1", "out_bytes": 1024},
            {"build_id": "B2", "host": COORDINATOR, "state": "done", "run": "B2", "source": "tree1", "out_bytes": 1024},
        ]
        # Coordinator has 1 free core for a 1-core pack while 2-core T waits 1800 s there.
        workers = [
            _view(COORDINATOR, 22.0, _running(COORDINATOR, 21, ends_in_s=1800.0)),
            _view("mac2", 16.0),
        ]
        learned = {"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0}

        # Tick 1: B1 is frontier (built locally); B2 is NOT frontier so no fetch/pack asked yet,
        # while ready_s still equals max(20, 5) + 5 = 25 s (full chain with B2's fetch estimate).
        r1 = self._plan_raw([job], workers, fetch_from=_from_home(None), learned=learned)
        self.assertEqual(r1.placed[("j", "T")]["host"], "mac2")
        self.assertEqual(r1.placed[("j", "T")]["ready_s"], 25.0)
        self.assertEqual(r1.host_builds, [("j", "B1", "mac2")])
        self.assertEqual((r1.fetch, r1.packs), ({}, []))

        # Tick 2: B1 is done on mac2 -> B2 is now frontier and asks fetch + pack.
        job["build_hosts"].append({"build_id": "B1", "host": "mac2", "state": "done", "run": instance_id("B1", "mac2")})
        r2 = self._plan_raw([job], workers, fetch_from=_from_home(None), learned=learned)
        self.assertEqual(r2.placed[("j", "T")]["ready_s"], 10.0)
        self.assertEqual(r2.host_builds, [("j", "B2", "mac2")])
        self.assertEqual(r2.fetch, {("j", "B2", "mac2"): COORDINATOR})
        self.assertEqual(r2.packs, [("j", "B2", COORDINATOR)])

    def test_non_instance_wanted_unwinds_preexisting_chain_in_one_tick(self) -> None:
        # Pre-existing unstarted B1@mac2 and B2@mac2 (ready) when T flips back to coordinator:
        # bound instances must NOT keep each other in `wanted`, so both drop out in one tick.
        specs = [
            _spec("B1", kind="build", expected_s=10.0),
            _spec("B2", kind="build", expected_s=20.0, after=["B1"]),
            _spec("T", expected_s=15.0, after=["B2"]),
        ]
        b1_i, b2_i = instance_id("B1", "mac2"), instance_id("B2", "mac2")
        job = _job("j", specs, states={"B1": "done", "B2": "done"})
        job["shards"].extend([
            {"shard_id": b1_i, "instance_of": "B1", "state": "ready", "ready_at": 900.0},
            {"shard_id": b2_i, "instance_of": "B2", "state": "ready", "ready_at": 900.0},
        ])
        job["build_hosts"] = [
            {"build_id": "B1", "host": COORDINATOR, "state": "done", "run": "B1"},
            {"build_id": "B2", "host": COORDINATOR, "state": "done", "run": "B2"},
            {"build_id": "B1", "host": "mac2", "state": "pending", "run": b1_i},
            {"build_id": "B2", "host": "mac2", "state": "pending", "run": b2_i},
        ]
        # Coordinator is free (where B1 & B2 are already done), so T places on coordinator.
        workers = [_view(COORDINATOR, 22.0), _view("mac2", 16.0)]
        res = self._plan_raw([job], workers)
        self.assertEqual(res.placed[("j", "T")]["host"], COORDINATOR)
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.wanted, set())
        # Verify both B1@mac2 and B2@mac2 were actually considered in placement (not silently skipped).
        self.assertIn(("j", b2_i), res.placed)
        # Keep-alive control: when T still places on mac2, BOTH B1 and B2 stay in `wanted`.
        res_keep = self._plan_raw([job], self._workers_home_full())
        self.assertEqual(res_keep.placed[("j", "T")]["host"], "mac2")
        self.assertEqual(res_keep.wanted, {("j", "B1", "mac2"), ("j", "B2", "mac2")})


class TestStartedChainStickiness(unittest.TestCase):
    """Cause 2 (#6105): keep started build chains on `built U started` hosts unless every started
    host is lost or a host without the chain finishes the shard sooner by more than `JOIN_GAIN_S`, and
    prefer a host with a pending build on an exact `finish_s` tie. In the dips here the unbuilt host
    is ahead by 20 s."""

    @staticmethod
    def _chain_job(*, build_hosts: list[dict[str, Any]], shards_extra: list[dict[str, Any]] | None = None,
                   tree_unusable: list[str] | None = None, task_mem_gib: float = 0.5) -> dict[str, Any]:
        b1 = {**_spec("B1", kind="build", expected_s=20.0, writes=[f"{WS}/out1"]), "bound_outputs": True}
        b2 = {**_spec("B2", kind="build", expected_s=20.0, writes=[f"{WS}/out2"], after=["B1"]), "bound_outputs": True}
        t = _spec("T", expected_s=15.0, after=["B2"])
        t["mem_gib"] = task_mem_gib
        job = _job("j", [b1, b2, t], states={"B1": "done", "B2": "done"})
        if shards_extra:
            job["shards"].extend(shards_extra)
        job["build_hosts"] = list(build_hosts)
        if tree_unusable:
            job["tree_unusable"] = list(tree_unusable)
        return job

    def test_running_chain_stays_on_started_host_under_budget_collapse_and_throttle(self) -> None:
        b1_run = instance_id("B1", "h1")
        for label, via, h1_view in (
            (
                "budget_collapse",
                None,
                _view("h1", 1.0, [
                    RunningShardView(
                        job_id="j", shard_id=b1_run, who="alice", team="default", prio="medium",
                        writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
                        started_at=NOW - 5.0, expected_s=20.0, worker="h1",
                    ),
                    *_running("h1", 2, ends_in_s=60.0, cores=1.0),
                ]),
            ),
            (
                "cpu_throttled",
                None,
                _view("h1", 16.0, [
                    RunningShardView(
                        job_id="j", shard_id=b1_run, who="alice", team="default", prio="medium",
                        writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
                        started_at=NOW - 50.0, expected_s=20.0, worker="h1",
                    ),
                    *_running("h1", 2, ends_in_s=60.0, cores=1.0),
                ], backpressure="cpu_throttled"),
            ),
            (
                "running_fetch_counts_as_started",
                "fetch:h0",
                _view("h1", 1.0, [
                    RunningShardView(
                        job_id="j", shard_id=b1_run, who="alice", team="default", prio="medium",
                        writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
                        started_at=NOW - 5.0, expected_s=20.0, worker="h1",
                    ),
                    *_running("h1", 2, ends_in_s=60.0, cores=1.0),
                ]),
            ),
        ):
            with self.subTest(case=label):
                job = self._chain_job(
                    build_hosts=[{"build_id": "B1", "host": "h1", "state": "running", "run": b1_run, "via": via}],
                    shards_extra=[{"shard_id": b1_run, "instance_of": "B1", "state": "running"}],
                )
                workers = [h1_view, _view("h2", 16.0), _view("h3", 16.0)]
                res = TestFrontierBuildAsks._plan_raw([job], workers)
                placed = res.placed[("j", "T")]
                self.assertEqual(placed["host"], "h1")
                # Observability: finish_s still records all eligible hosts.
                self.assertEqual(set(placed["finish_s"]), {"h1", "h2", "h3"})
                self.assertLess(placed["finish_s"]["h2"], placed["finish_s"]["h1"])
                self.assertEqual(res.host_builds, [])
                self.assertEqual(res.wanted, {("j", "B1", "h1"), ("j", "B2", "h1")})

    def test_partially_done_chain_stays_on_started_host_across_dip(self) -> None:
        # B1 is done on h1 (via=None), B2 still needed; h1 dips below idle unbuilt h2
        # (both via services_busy budget collapse and via cpu_throttled backpressure).
        for label, h1_view in (
            ("budget_collapse", _view("h1", 1.0, _running("h1", 3, ends_in_s=60.0, cores=1.0))),
            ("cpu_throttled", _view("h1", 16.0, _running("h1", 2, ends_in_s=60.0, cores=1.0), backpressure="cpu_throttled")),
        ):
            with self.subTest(case=label):
                job = self._chain_job(
                    build_hosts=[{"build_id": "B1", "host": "h1", "state": "done", "run": instance_id("B1", "h1"), "via": None}],
                )
                workers = [h1_view, _view("h2", 16.0)]
                res = TestFrontierBuildAsks._plan_raw([job], workers)
                self.assertEqual(res.placed[("j", "T")]["host"], "h1")
                self.assertEqual(res.host_builds, [])  # cores_wait/floor > ready_s on h1, zero asks on h2
                self.assertEqual(res.wanted, {("j", "B2", "h1")})

    def test_overrunning_running_build_counts_as_started_not_built(self) -> None:
        # Single build B1 -> T: B1@h1 is running with remaining_s == 0.0 (overrunning), so
        # ready_s == 0.0 on h1, yet state is "running" (not "done"). h1 must count as started,
        # not built, keeping T on h1 when h1 dips below idle unbuilt h2.
        b1 = {**_spec("B1", kind="build", expected_s=10.0, writes=[f"{WS}/out1"]), "bound_outputs": True}
        t = _spec("T", expected_s=15.0, after=["B1"])
        b1_run = instance_id("B1", "h1")
        job = _job("j", [b1, t], states={"B1": "done"})
        job["shards"].append({"shard_id": b1_run, "instance_of": "B1", "state": "running"})
        job["build_hosts"] = [{"build_id": "B1", "host": "h1", "state": "running", "run": b1_run, "via": None}]
        overrunning = _ZeroRemainingRun(
            job_id="j", shard_id=b1_run, who="alice", team="default", prio="medium",
            writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
            started_at=NOW - 100.0, expected_s=10.0, worker="h1",
        )
        workers = [
            _view("h1", 1.0, [overrunning, *_running("h1", 2, ends_in_s=30.0, cores=1.0)]),
            _view("h2", 16.0),
        ]
        res = TestFrontierBuildAsks._plan_raw([job], workers)
        self.assertEqual(res.placed[("j", "T")]["host"], "h1")
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.wanted, {("j", "B1", "h1")})

    def test_shared_key_row_does_not_count_as_started(self) -> None:
        # h2 only has B1 via "key" (shared from another job); h1 has B1 via "key" and B2 running
        # (non-key). When h1 dips, T must stay on h1 and not flip to h2.
        b2_run = instance_id("B2", "h1")
        job = self._chain_job(
            build_hosts=[
                {"build_id": "B1", "host": "h1", "state": "done", "run": "B1", "via": "key"},
                {"build_id": "B2", "host": "h1", "state": "running", "run": b2_run, "via": None},
                {"build_id": "B1", "host": "h2", "state": "done", "run": "B1", "via": "key"},
            ],
            shards_extra=[{"shard_id": b2_run, "instance_of": "B2", "state": "running"}],
        )
        b2_rv = RunningShardView(
            job_id="j", shard_id=b2_run, who="alice", team="default", prio="medium",
            writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
            started_at=NOW - 5.0, expected_s=20.0, worker="h1",
        )
        workers = [
            _view("h1", 1.0, [b2_rv, *_running("h1", 2, ends_in_s=40.0, cores=1.0)]),
            _view("h2", 16.0),
        ]
        res = TestFrontierBuildAsks._plan_raw([job], workers)
        self.assertEqual(res.placed[("j", "T")]["host"], "h1")
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.wanted, {("j", "B2", "h1")})

        # Converse: when ONLY h2 has B1 via "key" (no host has started non-key), started is empty,
        # so if h2 is saturated and unbuilt h1 finishes sooner, T may still choose h1.
        job_key_only = self._chain_job(
            build_hosts=[{"build_id": "B1", "host": "h2", "state": "done", "run": "B1", "via": "key"}],
        )
        workers_key_only = [
            _view("h1", 16.0),
            _view("h2", 4.0, _running("h2", 4, ends_in_s=180.0, cores=1.0)),
        ]
        res_key_only = TestFrontierBuildAsks._plan_raw([job_key_only], workers_key_only)
        self.assertEqual(res_key_only.placed[("j", "T")]["host"], "h1")
        self.assertEqual(res_key_only.host_builds, [("j", "B1", "h1")])

    def test_built_host_remains_selectable_and_overflow_resumes_when_chain_finishes(self) -> None:
        # h0 has all builds done (built); h1 has B1 running (started); h2 is unbuilt and idle.
        b1_run = instance_id("B1", "h1")
        b1_rv = RunningShardView(
            job_id="j", shard_id=b1_run, who="alice", team="default", prio="medium",
            writes=[], pools={}, bound_gib=0.5, mem_gib=0.5, counted_cores=1.0,
            started_at=NOW - 5.0, expected_s=20.0, worker="h1",
        )
        job = self._chain_job(
            build_hosts=[
                {"build_id": "B1", "host": "h0", "state": "done", "run": "B1", "via": None, "source": "tree1", "out_bytes": 1024},
                {"build_id": "B2", "host": "h0", "state": "done", "run": "B2", "via": None, "source": "tree1", "out_bytes": 1024},
                {"build_id": "B1", "host": "h1", "state": "running", "run": b1_run, "via": None},
            ],
            shards_extra=[{"shard_id": b1_run, "instance_of": "B1", "state": "running"}],
        )
        # Case A: h0 frees in 60 s, h1 dips to 180 s, unbuilt h2 would finish in 55 s.
        # pick_from = [h0, h1] -> built h0 is selectable and beats h1, staying off unbuilt h2.
        workers_a = [
            _view("h0", 4.0, _running("h0", 4, ends_in_s=60.0)),
            _view("h1", 1.0, [b1_rv, *_running("h1", 2, ends_in_s=180.0)]),
            _view("h2", 16.0),
        ]
        res_a = TestFrontierBuildAsks._plan_raw([job], workers_a)
        self.assertEqual(res_a.placed[("j", "T")]["host"], "h0")
        self.assertEqual(res_a.host_builds, [])

        # Case B: once h1 finishes both B1 and B2 (started empties), saturated h0 + h1 overflow
        # normally to unbuilt h2 (including archive fetch when outputs travel).
        b1 = _spec("B1", kind="build", expected_s=600.0, writes=[f"{WS}/out1"])
        b2 = _spec("B2", kind="build", expected_s=600.0, writes=[f"{WS}/out2"], after=["B1"])
        t = _spec("T", cores=2, expected_s=15.0, after=["B2"])
        job_done = _job("j", [b1, b2, t], states={"B1": "done", "B2": "done"})
        job_done["build_hosts"] = [
            {"build_id": "B1", "host": "h0", "state": "done", "run": "B1", "via": None, "source": "tree1", "out_bytes": 1024},
            {"build_id": "B2", "host": "h0", "state": "done", "run": "B2", "via": None, "source": "tree1", "out_bytes": 1024},
            {"build_id": "B1", "host": "h1", "state": "done", "run": instance_id("B1", "h1"), "via": None, "source": "tree1", "out_bytes": 1024},
            {"build_id": "B2", "host": "h1", "state": "done", "run": instance_id("B2", "h1"), "via": None, "source": "tree1", "out_bytes": 1024},
        ]
        workers_b = [
            _view("h0", 4.0, _running("h0", 3, ends_in_s=1800.0)),
            _view("h1", 4.0, _running("h1", 4, ends_in_s=1800.0)),
            _view("h2", 16.0),
        ]
        res_b = TestFrontierBuildAsks._plan_raw(
            [job_done],
            workers_b,
            fetch_from=lambda j, b, h: ("h0", None) if h != "h0" else None,
            learned={"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0},
        )
        self.assertEqual(res_b.placed[("j", "T")]["host"], "h2")
        self.assertEqual(res_b.host_builds, [("j", "B1", "h2")])
        self.assertEqual(res_b.fetch, {("j", "B1", "h2"): "h0"})

    def test_host_lost_fallbacks_move_cleanly_to_unbuilt_host(self) -> None:
        b1_done = {"build_id": "B1", "host": "h1", "state": "done", "run": instance_id("B1", "h1"), "via": None}
        cases = [
            (
                "offline",
                self._chain_job(build_hosts=[b1_done]),
                [_view("h2", 16.0)],
            ),
            (
                "tree_unusable",
                self._chain_job(build_hosts=[b1_done], tree_unusable=["h1"]),
                [_view("h1", 16.0), _view("h2", 16.0)],
            ),
            (
                "failed_build_in_need",
                self._chain_job(build_hosts=[
                    b1_done,
                    {"build_id": "B2", "host": "h1", "state": "failed", "run": instance_id("B2", "h1"), "via": None},
                ]),
                [_view("h1", 16.0), _view("h2", 16.0)],
            ),
            (
                "not_admits_when_empty",
                self._chain_job(build_hosts=[b1_done], task_mem_gib=0.8),
                [_view("h1", 16.0, avail_room_gib=0.2), _view("h2", 16.0)],
            ),
            (
                "outside_backpressure_with_nothing_running",
                self._chain_job(build_hosts=[b1_done]),
                [_view("h1", 16.0, backpressure="cpu_throttled"), _view("h2", 16.0)],
            ),
        ]
        for label, job, workers in cases:
            with self.subTest(case=label):
                res = TestFrontierBuildAsks._plan_raw([job], workers)
                self.assertEqual(res.placed[("j", "T")]["host"], "h2")
                self.assertEqual(res.host_builds, [("j", "B1", "h2")])
                self.assertEqual(res.wanted, {("j", "B1", "h2"), ("j", "B2", "h2")})

    def test_pending_build_wins_exact_finish_tie_but_not_slower_host(self) -> None:
        b1 = {**_spec("B1", kind="build", expected_s=20.0, writes=[f"{WS}/out1"]), "bound_outputs": True}
        t = _spec("T", expected_s=15.0, after=["B1"])
        b1_i = instance_id("B1", "h1")
        job = _job("j", [b1, t], states={"B1": "done"})
        job["shards"].append({"shard_id": b1_i, "instance_of": "B1", "state": "ready", "ready_at": 900.0})
        job["build_hosts"] = [{"build_id": "B1", "host": "h1", "state": "pending", "run": b1_i, "via": None}]

        # Exact finish_s tie (35.0 on both): h1 has 4 free cores + pending B1, h2 has 16 free cores.
        # Pending build must win ahead of free-core tie-breaking.
        workers_tie = [
            _view("h1", 8.0, _running("h1", 4, ends_in_s=50.0)),
            _view("h2", 16.0),
        ]
        res_tie = TestFrontierBuildAsks._plan_raw([job], workers_tie)
        self.assertEqual(res_tie.placed[("j", "T")]["finish_s"], {"h1": 35.0, "h2": 35.0})
        self.assertEqual(res_tie.placed[("j", "T")]["host"], "h1")
        self.assertEqual(res_tie.host_builds, [])
        self.assertEqual(res_tie.wanted, {("j", "B1", "h1")})

        # The same with B2 after B1, still to be asked for on both, so that both are charged for a new build.
        chain = self._chain_job(build_hosts=[{"build_id": "B1", "host": "h1", "state": "pending", "run": b1_i, "via": None}],
                                shards_extra=[{"shard_id": b1_i, "instance_of": "B1", "state": "ready", "ready_at": 900.0}])
        res_chain = TestFrontierBuildAsks._plan_raw([chain], workers_tie)
        self.assertEqual(res_chain.placed[("j", "T")]["finish_s"], {"h1": 55.0, "h2": 55.0})
        self.assertEqual(res_chain.placed[("j", "T")]["host"], "h1")

        # When h1 is genuinely slower (full for 60 s -> finish_s 75.0 > 35.0), T moves to h2.
        workers_slow = [
            _view("h1", 8.0, _running("h1", 8, ends_in_s=60.0)),
            _view("h2", 16.0),
        ]
        res_slow = TestFrontierBuildAsks._plan_raw([job], workers_slow)
        self.assertEqual(res_slow.placed[("j", "T")]["host"], "h2")
        self.assertEqual(res_slow.host_builds, [("j", "B1", "h2")])
        self.assertEqual(res_slow.wanted, {("j", "B1", "h2")})

        # When need is empty, free-core tie-breaking is unchanged (h2 with 16 free beats h1 with 4).
        no_build_job = _job("j2", [_spec("T0", expected_s=15.0)])
        res_plain = TestFrontierBuildAsks._plan_raw([no_build_job], workers_tie)
        self.assertEqual(res_plain.placed[("j2", "T0")]["host"], "h2")


class TestIdleHostJoinsAChain(unittest.TestCase):
    """A host with none of a started chain takes its shards once it finishes them sooner, its builds
    there included, by more than `JOIN_GAIN_S`: an idle machine beside long tails is not left idle."""

    BUILT, IDLE = ("h1", "h2", "h3"), "idle"

    def _backlog_plan(self, n: int, *, there: int = 3, idle: WorkerView | None = None, build_s: float = 160.0,
                      busy_s: float = 0.0, more: tuple[WorkerView, ...] = (), **kw: Any) -> PlanResult:
        """`n` shards of 30 s need B2, after B1 (`build_s` each). The first `there` of `BUILT` (16 cores each)
        have both, the others B1 alone, with nothing running or asked for, and all three are full for `busy_s`;
        `idle` (32 cores) has neither."""
        specs = [{**_spec("B1", kind="build", expected_s=build_s, writes=[f"{WS}/out1"]), "bound_outputs": True},
                 {**_spec("B2", kind="build", expected_s=build_s, writes=[f"{WS}/out2"], after=["B1"]), "bound_outputs": True},
                 *(_spec(f"T{i}", after=["B2"]) for i in range(n))]
        job = _job("j", specs, states={"B1": "done", "B2": "done"})
        job["build_hosts"] = [{"build_id": b, "host": h, "state": "done", "run": b if h == "h1" else instance_id(b, h)}
                              for i, h in enumerate(self.BUILT) for b in ("B1", "B2") if b == "B1" or i < there]
        workers = [*(_view(h, 16.0, _running(h, 16 if busy_s else 0, ends_in_s=busy_s)) for h in self.BUILT),
                   idle or _view(self.IDLE, 32.0), *more]
        return plan(jobs=[job], running=[r for w in workers for r in w.running], accounts=Accounts(), history=History(),
                    cfg=QueueConfig(max_starts_per_tick=0), now=NOW, workers=workers, **kw)

    def _on(self, res: PlanResult) -> dict[str, int]:
        return dict(collections.Counter(res.placed[key]["host"] for key in res.placed if key[1].startswith("T")))

    def test_an_idle_host_takes_part_of_a_long_backlog(self) -> None:
        # The builds are there on three hosts, or on one with the others at a finished part of the chain,
        # which holds that chain started with nothing in flight. 1,000 shards of 30 s keep the three busy
        # for 10 minutes; the idle host has made both builds in half of that.
        for there in (3, 1):
            with self.subTest(there=there):
                res = self._backlog_plan(1000, there=there)
                self.assertGreater(self._on(res).get(self.IDLE, 0), 100)
                self.assertIn(("j", "B1", self.IDLE), res.host_builds)

    def test_no_shard_moves_for_a_gain_under_the_margin(self) -> None:
        # The three hosts are full for 240 s: they finish the shard in 270 s. The idle one makes both
        # builds first and finishes it in 2 x `build_s` + 30 s: 20 s, 30 s or 40 s sooner.
        for there in (3, 1, 0):
            for build_s, moved in ((110.0, False), (105.0, False), (100.0, True)):
                with self.subTest(there=there, build_s=build_s):
                    if there == 3 and build_s == 105.0:
                        continue  # no chain only started: at exactly the margin the free cores decide
                    res = self._backlog_plan(1, there=there, busy_s=240.0, build_s=build_s)
                    self.assertEqual(res.placed[("j", "T0")]["finish_s"]["h1"], 270.0)
                    self.assertEqual(self._on(res).get(self.IDLE, 0) > 0, moved)
                    self.assertEqual(res.host_builds, [("j", "B1", self.IDLE)] if moved else [])

    def test_a_host_that_never_takes_the_shard_never_joins(self) -> None:
        # Too little memory for the shard even when empty; pressure from outside with nothing running there.
        for label, idle in (("memory", _view(self.IDLE, 32.0, avail_room_gib=0.2)),
                            ("floor", _view(self.IDLE, 32.0, backpressure="cpu_throttled"))):
            for there in (3, 1):
                with self.subTest(case=label, there=there):
                    res = self._backlog_plan(1000, there=there, idle=idle)
                    self.assertEqual(self._on(res).get(self.IDLE, 0), 0)
                    self.assertFalse([a for a in res.host_builds if a[2] == self.IDLE])

    def test_the_shard_room_is_held_for_stays_though_a_host_would_join(self) -> None:
        free = self._backlog_plan(1000, there=1)
        key = max((k for k in free.placed if free.placed[k]["host"] == self.IDLE), key=lambda k: int(k[1][1:]))
        held = self._backlog_plan(1000, there=1, last_hold=AgedHold(*key, "h1", NOW, NOW))
        self.assertEqual(held.placed[key]["host"], "h1")

    def test_a_move_between_hosts_that_join_is_not_logged_as_barred(self) -> None:
        # Both hosts without the chain finish the shard far sooner than the others; the one it was planned on
        # is full for longer than the other makes the builds.
        idle = _view(self.IDLE, 32.0, _running(self.IDLE, 32, ends_in_s=500.0))
        res = self._backlog_plan(1, there=1, busy_s=2000.0, idle=idle, more=(_view("idle2", 32.0),),
                                 planned={("j", "T0"): self.IDLE})
        self.assertEqual(res.placed[("j", "T0")]["host"], "idle2")
        self.assertEqual(res.replans_other, {"cpu": 1})


if __name__ == "__main__":
    unittest.main()
