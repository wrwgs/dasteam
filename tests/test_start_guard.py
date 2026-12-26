# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""No shard starts on a host that lacks the outputs of a build it needs, whatever the plan took them
for (docs/scheduling.md, "Build outputs per machine"): the dispatcher reads the `build_hosts` rows
again where a planned start becomes a real one. The plans here are wrong on purpose: `NOT_THERE_S`
is 0, so the plan starts a shard as soon as it predicts no wait for the outputs, or it was made
before a row went."""

from __future__ import annotations

import dataclasses
import sys
import unittest
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import dispatcher, scheduler
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import CandidateShard, RunningShardView, builds_not_there, instance_id
from dasteam.store.db import LocalStore

from cluster import BUSY, Cluster, git_workspace
from test_git_source import submit_commit
from test_host_trees import TempDirCase
from test_shard_placement import _job, _spec

HOST = "m"  # the free host; the coordinator, where the job's own builds ran, starts nothing


def _row(build: str, host: str, state: str, run: str | None = None, via: str | None = None) -> dict[str, Any]:
    return {"build_id": build, "host": host, "state": state, "run": run or build, "via": via}


class StartCase(TempDirCase):
    """A cluster whose free host `HOST` lacks what the job's own builds made on the coordinator."""

    def setUp(self) -> None:
        super().setUp()
        self.ws = git_workspace(self.tmp / "ws")
        self.flag = self.tmp / "go"  # a build runs until it is there
        cfg = load_config(home=self.tmp / "home")
        self.qcfg = cfg.queues["default"] = QueueConfig(
            mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(self.tmp / "git"))
        self.store = LocalStore(cfg)
        self.c = Cluster(self.store, cfg, self.tmp, lock=False)
        self.c.add_worker(HOST, cfg=self.c.coordinator_config())
        self.c.load[self.c.coordinator] = BUSY
        self.c.tick_workers()

    def tearDown(self) -> None:
        self.flag.touch()  # `close` waits for the runners
        self.c.close()
        self.store.close()
        super().tearDown()

    def _submit(self, shards: list[dict[str, Any]], ended: dict[str, str], rows: list[dict[str, Any]]) -> None:
        """Job `j`, whose builds `ended` as given in earlier ticks, their outputs where `rows` say."""
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        cores_budget=16, queue_cfg=self.qcfg)
        submit_commit(self.store, self.tmp / "git", manifest, job_id="j", queue_name="default", who="alice",
                      team="default", prio="medium", label="j")
        self.store.update_job_state(
            job_id="j", state="running", started_at=1.0, build_hosts=rows,
            shards=[{"shard_id": s, "state": st, "ended_at": 1.0} for s, st in ended.items()])

    def _build(self, sid: str = "B", **kw: Any) -> dict[str, Any]:
        wait = f"import os, time\nwhile not os.path.exists({str(self.flag)!r}): time.sleep(0.02)\nopen({sid!r}, 'w')"
        return {"id": sid, "kind": "build", "cmd": [sys.executable, "-c", wait], "outputs": [sid], "cores": 1,
                "mem_gib": 0.5, **kw}

    @staticmethod
    def _test(sid: str, after: str, **kw: Any) -> dict[str, Any]:
        return {"id": sid, "after": [after], "cmd": [sys.executable, "-c", "pass"], "cores": 1, "mem_gib": 0.5,
                "no_writes": True, **kw}

    def _tick(self, *patches: Any) -> dict[str, Any]:
        """One tick of the dispatcher alone, under `patches`, with the plan's own least wait off;
        its `tick` event."""
        with mock.patch.object(scheduler, "NOT_THERE_S", 0.0):
            for p in patches:
                p.start()
            try:
                self.c.disp.tick()
            finally:
                for p in patches:
                    p.stop()
        return self.c.events("tick")[-1]

    @staticmethod
    def _no_time() -> Any:
        """Every build is predicted to take no time."""
        real = CandidateShard.est_on

        def est_on(cand: CandidateShard, host: str) -> Any:
            est = real(cand, host)
            return dataclasses.replace(est, expected_s=0.0) if cand.spec.get("kind") == "build" else est

        return mock.patch.object(CandidateShard, "est_on", est_on)

    def _started(self) -> list[tuple[str, str]]:
        return [(e["shard"], e["worker"]) for e in self.c.events("start")]

    def _refused(self) -> list[dict[str, Any]]:
        return [{k: v for k, v in e.items() if k not in ("t", "ev")} for e in self.c.events("start_refused")]

    def _shard(self, sid: str) -> dict[str, Any]:
        job = self.store.get_job("j")
        assert job is not None
        return next(s for s in job["shards"] if s["shard_id"] == sid)


class TestStartGuard(StartCase):
    def _assert_waits(self, tick: dict[str, Any], *sids: str) -> None:
        """`sids` wait for their builds, in the store and in the tick's counts, and count as no start."""
        for sid in sids:
            row = self._shard(sid)
            self.assertEqual((row["state"], row["blocked_why"], row["attempts"]), ("ready", "host-build", 0), sid)
        self.assertEqual(tick["waits"].get("host-build"), len(sids), tick["waits"])
        self.assertEqual(tick["waiting"], len(sids))

    def test_a_build_predicted_to_take_no_time(self) -> None:
        # B ran on the coordinator; its tests are planned to start at once on a host that has nothing.
        self._submit([self._build(), self._test("T0", "B"), self._test("T1", "B")], {"B": "done"},
                     [_row("B", self.c.coordinator, "done")])
        tick = self._tick(self._no_time())
        self.assertEqual(self._started(), [])
        self.assertEqual(self._refused(), [{"job": "j", "who": "alice", "shard": s, "host": HOST, "builds": {"B": None}}
                                           for s in ("T0", "T1")])
        self._assert_waits(tick, "T0", "T1")
        self.assertEqual(tick["started"], 0)
        self.assertEqual([e["shard"] for e in self.c.events("host_build")], [instance_id("B", HOST)])  # the tick went on

        # B is made there, and the tests run after it.
        self.flag.touch()
        self.c.run("j")
        self.assertEqual(self._started()[0], (instance_id("B", HOST), HOST))
        self.assertEqual(sorted(self._started()[1:]), [("T0", HOST), ("T1", HOST)])
        job = self.store.get_job("j")
        self.assertEqual(job and job["state"], "done")

    def test_a_build_running_past_its_estimate(self) -> None:
        self._submit([self._build(), self._test("T", "B")], {"B": "done"}, [_row("B", self.c.coordinator, "done")])
        iid = instance_id("B", HOST)
        self.c.run([], until=lambda: any(s["shard_id"] == iid and s["state"] == "running"
                                         for s in (self.store.get_job("j") or {})["shards"]))
        self.c.tick()  # its worker reports it running
        no_time_left = mock.patch.object(RunningShardView, "remaining_s", lambda _run, _now: 0.0)
        for _ in range(3):  # the same refusal each tick is logged once
            tick = self._tick(no_time_left)
            self.assertEqual(self._started(), [(iid, HOST)])
            self._assert_waits(tick, "T")
        self.assertEqual(self._refused(), [
            {"job": "j", "who": "alice", "shard": "T", "host": HOST, "builds": {"B": "running"}}])

        self.flag.touch()
        self.c.run("j")
        self.assertEqual(self._started(), [(iid, HOST), ("T", HOST)])

    def test_a_build_row_gone_after_the_plan(self) -> None:
        iid = instance_id("B", HOST)
        self._submit([self._build(), self._test("T", "B")], {"B": "done"},
                     [_row("B", self.c.coordinator, "done"), _row("B", HOST, "done", iid)])
        planned: list[tuple[str, str | None]] = []

        def then_gone(**kw: Any) -> Any:
            res = scheduler.plan(**kw)
            planned.extend((c.shard_id, c.worker) for c in res.starts)
            for job in kw["jobs"]:
                job["build_hosts"] = [r for r in job["build_hosts"] if r["host"] != HOST]
            return res

        tick = self._tick(mock.patch.object(dispatcher, "plan", then_gone))
        self.assertEqual(planned, [("T", HOST)])
        self.assertEqual(self._started(), [])
        self.assertEqual(self._refused(), [{"job": "j", "who": "alice", "shard": "T", "host": HOST, "builds": {"B": None}}])
        self._assert_waits(tick, "T")

    def test_an_always_shard_after_a_failed_build(self) -> None:
        # A is done and B, after it, failed: T runs whatever became of B, and needs A alone.
        self._submit([self._build("A"), self._build("B", after=["A"]), self._test("T", "B", always=True)],
                     {"A": "done", "B": "failed"},
                     [_row("A", self.c.coordinator, "done"), _row("B", self.c.coordinator, "failed")])
        self._assert_waits(self._tick(self._no_time()), "T")
        self.assertEqual([r["builds"] for r in self._refused()], [{"A": None}])

        iid = instance_id("A", HOST)  # asked for by that tick, and now done
        self.store.update_job_state(job_id="j", shards=[{"shard_id": iid, "state": "done", "ended_at": 2.0}],
                                    build_hosts=[_row("A", HOST, "done", iid)])
        self._tick(self._no_time())
        self.assertEqual(self._started(), [("T", HOST)])
        self.assertEqual(len(self._refused()), 1)

    def test_a_shard_starts_where_its_build_is_done(self) -> None:
        self._submit([self._build(), self._test("T", "B")], {"B": "done"},
                     [_row("B", self.c.coordinator, "done"), _row("B", HOST, "done", instance_id("B", HOST))])
        tick = self._tick()
        self.assertEqual((self._started(), self._refused(), tick["started"]), ([("T", HOST)], [], 1))


class TestBuildsNotThere(unittest.TestCase):
    """What the guard reads: the rows alone."""

    SPECS = [_spec("A", kind="build"), _spec("B", kind="build", after=["A"]), _spec("M", after=["B"]), _spec("T", after=["M"])]

    def _missing(self, *rows: dict[str, Any], states: dict[str, str] | None = None, sid: str = "T") -> dict[str, str | None]:
        job = _job("j", self.SPECS, states={"A": "done", "B": "done", "M": "done", **(states or {})}, running=True)
        job["build_hosts"] = list(rows)
        return builds_not_there(job, next(s for s in self.SPECS if s["id"] == sid), "h")

    def test_each_way_the_outputs_come_counts(self) -> None:
        a = _row("A", "h", "done")
        for b in (_row("B", "h", "done"), _row("B", "h", "done", "B@h"), _row("B", "h", "done", "B@h", "fetch:g"),
                  _row("B", "h", "done", via="key")):
            self.assertEqual(self._missing(a, b), {}, b)

    def test_only_done_on_that_host_counts(self) -> None:
        a = _row("A", "h", "done")
        for state in ("pending", "running", "failed"):
            self.assertEqual(self._missing(a, _row("B", "h", state)), {"B": state})
        self.assertEqual(self._missing(a, _row("B", "g", "done")), {"B": None})
        self.assertEqual(self._missing(), {"A": None, "B": None})  # also through the task between them

    def test_what_a_shard_does_not_need(self) -> None:
        self.assertEqual(self._missing(sid="A"), {})
        for state in ("failed", "cancelled", "skipped"):
            self.assertEqual(self._missing(_row("A", "h", "done"), states={"B": state}), {}, state)


if __name__ == "__main__":
    unittest.main()
