# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Regression tests for fetch-amnesia (A1) and cancelled-pack blacklist (A2) bugs,
plus multi-tick replay harness controls (S2a, S2b, and sanitized capacity trace).
"""

from __future__ import annotations

import dataclasses
import sys
import types
import unittest
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import instance_id, pack_id
from dasteam.store.db import LocalStore

from build_churn_harness import (
    load_trace,
    make_job,
    make_running,
    make_spec,
    run_sim,
    scenario_s1a,
    scenario_s1b,
    scenario_s2a,
    scenario_s2b,
    scenario_s3,
    scenario_s4b,
    scenario_s5,
    scenario_trace,
)
from dasteam.queue import scheduler as default_scheduler
from cluster import COORDINATOR, Cluster
from test_archive_placement import _backlog, _from_home, _plan, _workers
from test_archive_transfer import _git
from test_git_source import submit_commit, worker_config
from test_host_trees import TempDirCase, _metrics


class TestPendingFetchEstimate(unittest.TestCase):
    """A1: `_Placement._ready_s` preserves fetch time for a `pending` fetch row."""

    def test_pending_fetch_keeps_fetch_ready_estimate(self) -> None:
        job = _backlog(1, out_bytes=5_000_000)
        # Tick 0 asked for a fetch on w2 (from coordinator), leaving a pending build_hosts row.
        iid = instance_id("B", "w2")
        pid = pack_id("B", COORDINATOR)
        job["shards"].extend([
            {"shard_id": pid, "instance_of": "B", "state": "ready", "ready_at": 900.0,
             "archive_source": "tree1", "archive_bytes": 5_000_000},
            {"shard_id": iid, "instance_of": "B", "state": "pending", "ready_at": None,
             "archive_source": "tree1", "archive_bytes": 5_000_000},
        ])
        job["build_hosts"].append({
            "build_id": "B", "host": "w2", "state": "pending", "run": iid, "via": f"fetch:{COORDINATOR}",
        })
        res = _plan(
            [job], _workers("w2"), build_s=600.0, fetch_from=_from_home(None),
            learned={"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0},
        )
        self.assertEqual(res.placed[("j", "T0")]["host"], "w2")
        # Must keep the 10 s fetch estimate (pack 5 s + fetch 5 s), not jump to 600 s rebuild.
        self.assertEqual(res.placed[("j", "T0")]["ready_s"], 10.0)
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.wanted, {("j", "B", "w2")})

    def test_pending_fetch_tracks_running_and_done_pack_remaining_time(self) -> None:
        for packed_in, expected_ready in ((3.0, 8.0), (0.0, 5.0)):
            with self.subTest(packed_in=packed_in):
                job = _backlog(1, out_bytes=5_000_000)
                iid = instance_id("B", "w2")
                job["build_hosts"].append({
                    "build_id": "B", "host": "w2", "state": "pending", "run": iid, "via": f"fetch:{COORDINATOR}",
                })
                res = _plan(
                    [job], _workers("w2"), build_s=600.0, fetch_from=_from_home(packed_in),
                    learned={"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0},
                )
                self.assertEqual(res.placed[("j", "T0")]["ready_s"], expected_ready)
                self.assertEqual(res.host_builds, [])
                self.assertEqual(res.wanted, {("j", "B", "w2")})

    def test_pending_fetch_falls_back_to_build_estimate_without_source(self) -> None:
        job = _backlog(1, out_bytes=5_000_000)
        iid = instance_id("B", "w2")
        job["build_hosts"].append({
            "build_id": "B", "host": "w2", "state": "pending", "run": iid, "via": f"fetch:{COORDINATOR}",
        })
        res = _plan(
            [job], _workers("w2"), build_s=600.0, fetch_from=lambda j, b, h: None,
            learned={"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0},
        )
        self.assertEqual(res.placed[("j", "T0")]["ready_s"], 600.0)
        self.assertEqual(res.host_builds, [])

    def test_pending_plain_build_still_uses_build_estimate(self) -> None:
        job = _backlog(1, out_bytes=5_000_000)
        iid = instance_id("B", "w2")
        job["build_hosts"].append({
            "build_id": "B", "host": "w2", "state": "pending", "run": iid, "via": None,
        })
        res = _plan(
            [job], _workers("w2"), build_s=600.0, fetch_from=_from_home(None),
            learned={"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0},
        )
        self.assertEqual(res.placed[("j", "T0")]["ready_s"], 600.0)
        self.assertEqual(res.host_builds, [])


class TestCancelledPackReusable(unittest.TestCase):
    """A2: a withdrawn (`cancelled`/`skipped`) pack stays reusable; a `failed` pack stays rejected."""

    def test_fetch_from_offers_cancelled_and_skipped_pack_but_rejects_failed(self) -> None:
        stub = types.SimpleNamespace(qcfg=QueueConfig(archive_transfer=True))
        online = {
            "w1": {"archive": {"ssh": "w1.test"}, "platform": "linux-x86_64"},
            "w2": {"archive": {"ssh": "w2.test"}, "platform": "linux-x86_64"},
        }
        for state, expected in (
            ("cancelled", ("w1", None)),
            ("skipped", ("w1", None)),
            ("pending", ("w1", None)),
            ("ready", ("w1", None)),
            ("done", ("w1", 0.0)),
            ("failed", None),
        ):
            with self.subTest(state=state):
                job = {
                    "id": "j",
                    "shards": [{"shard_id": pack_id("B", "w1"), "instance_of": "B", "state": state}],
                    "build_hosts": [{"build_id": "B", "host": "w1", "state": "done", "source": "tree1"}],
                }
                fn = Dispatcher._fetch_from(stub, [job], {}, online)
                assert fn is not None
                self.assertEqual(fn("j", "B", "w2"), expected)

    def test_plan_reasks_cancelled_or_skipped_pack_once_across_hosts(self) -> None:
        for state in ("cancelled", "skipped"):
            with self.subTest(state=state):
                job = _backlog(80, out_bytes=5_000_000)
                job["shards"].append({
                    "shard_id": pack_id("B", COORDINATOR),
                    "instance_of": "B",
                    "state": state,
                    "ready_at": 900.0,
                    "ended_at": 905.0,
                })
                res = _plan(
                    [job], _workers("w2", "w3"), build_s=600.0, fetch_from=_from_home(None),
                    learned={"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0},
                )
                self.assertEqual(res.fetch, {("j", "B", "w2"): COORDINATOR, ("j", "B", "w3"): COORDINATOR})
                # Pack is recorded once in `res.packs` so `packs_in_flight` deduplicates across hosts.
                self.assertEqual(res.packs, [("j", "B", COORDINATOR)])


class TestClusterCancelledPackReopen(TempDirCase):
    """End-to-end `Cluster` check for A2: withdrawn pack re-opens to `ready`, failed pack stays rejected."""

    def _make_cluster(self) -> tuple[LocalStore, Cluster, Any, Any]:
        ws = self.tmp / "ws"
        ws.mkdir()
        (ws / "src.txt").write_text("v1")
        _git(ws, "init", "--quiet")
        _git(ws, "add", ".")
        _git(ws, "commit", "--quiet", "-m", "source")
        git_root = self.tmp / "git"
        cfg = load_config(home=self.tmp / "home1")
        qcfg = QueueConfig(
            mem_reserve_gib=1.0,
            mem_kill_gib=0.5,
            max_starts_per_tick=0,
            archive_transfer=True,
            git_root=str(git_root),
            pin_teams=["default"],
        )
        cfg.queues["default"] = qcfg
        store = LocalStore(cfg)
        c = Cluster(store, cfg, self.tmp, lock=False)
        w2_cfg = worker_config(cfg, git_root)
        w2_cfg = dataclasses.replace(w2_cfg, machine=dataclasses.replace(w2_cfg.machine, ssh="w2.test"))
        w2 = c.add_worker(
            "w2",
            cfg=w2_cfg,
            qcfg=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
            work_home=self.tmp / "home2",
            checkouts_dir=self.tmp / "checkouts",
        )
        c.load = {c.coordinator: _metrics(), "w2": _metrics()}
        return store, c, w2, (ws, git_root, qcfg)

    def _submit_with_b_done_on_w2(self, store: LocalStore, ws: Any, git_root: Any, qcfg: QueueConfig, job_id: str) -> None:
        raw = {
            "workspace": str(ws),
            "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", "open('out', 'w')"], "outputs": ["out"],
                 "cores": 1, "mem_gib": 0.5, "expected_s": 600, "long": "slow build"},
                {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 10,
                 "no_writes": True, "cmd": [sys.executable, "-c", "pass"]},
            ],
        }
        manifest, _ = validate_manifest(raw, base_dir=ws, cores_budget=16, queue_cfg=qcfg)
        # Pin T (and the job) to the coordinator so T places on coordinator and needs B there.
        manifest["pin"] = {"host": COORDINATOR, "reason": "test cancelled pack reopen"}
        submit_commit(
            store, git_root, manifest, job_id=job_id, queue_name="default",
            who="alice", team="default", prio="medium", label=job_id,
        )
        store.update_job_state(
            job_id=job_id,
            shards=[{"shard_id": "B", "state": "done", "ended_at": 1.0, "exit_code": 0}],
            build_hosts=[{
                "build_id": "B", "host": "w2", "state": "done", "run": "B",
                "source": "tree1", "out_bytes": 1024, "via": None,
            }],
        )

    def test_withdrawn_pack_reopens_to_ready_and_failed_pack_stays_rejected(self) -> None:
        store, c, w2, (ws, git_root, qcfg) = self._make_cluster()
        try:
            with mock.patch.object(w2.sampler, "sample", return_value=_metrics()):
                # Publish both workers' states (same platform, w2 publishes ssh address).
                w2.tick()
                home = c.workers[COORDINATOR]
                with mock.patch.object(home.sampler, "sample", return_value=_metrics()):
                    home.tick()

                # Job 1: B#pack@w2 was previously withdrawn (`cancelled`).
                self._submit_with_b_done_on_w2(store, ws, git_root, qcfg, "j-cancelled")
                pid = pack_id("B", "w2")
                store.update_job_state(
                    job_id="j-cancelled",
                    instances=[{"shard_id": pid, "instance_of": "B"}],
                    shards=[{"shard_id": pid, "state": "cancelled", "ended_at": 2.0, "archive_source": "tree1"}],
                )

                # Job 2: B#pack@w2 previously `failed` — must NOT be offered or re-opened.
                self._submit_with_b_done_on_w2(store, ws, git_root, qcfg, "j-failed")
                store.update_job_state(
                    job_id="j-failed",
                    instances=[{"shard_id": pid, "instance_of": "B"}],
                    shards=[{"shard_id": pid, "state": "failed", "ended_at": 2.0, "exit_code": 1, "archive_source": "tree1"}],
                )

                # Run one dispatcher tick (max_starts_per_tick=0 so shards stay ready/pending for inspection).
                c.disp.tick()

                j1 = store.get_job("j-cancelled")
                j1_shards = {s["shard_id"]: s for s in j1["shards"]}
                j1_bh = {(r["build_id"], r["host"]): r for r in j1["build_hosts"]}
                self.assertEqual(j1_shards[pid]["state"], "ready")
                self.assertEqual(j1_shards[instance_id("B", COORDINATOR)]["state"], "pending")
                self.assertEqual(j1_bh[("B", COORDINATOR)]["via"], "fetch:w2")

                j2 = store.get_job("j-failed")
                j2_shards = {s["shard_id"]: s for s in j2["shards"]}
                j2_bh = {(r["build_id"], r["host"]): r for r in j2["build_hosts"]}
                self.assertEqual(j2_shards[pid]["state"], "failed")
                self.assertEqual(j2_shards[instance_id("B", COORDINATOR)]["state"], "ready")
                self.assertIsNone(j2_bh[("B", COORDINATOR)]["via"])
        finally:
            c.close()
            store.close()


class TestMultiTickReplayControls(unittest.TestCase):
    """Multi-tick controls for A1+A2, B (timeline `_cores_wait_s`), D (source pack wait),
    and the sanitized capacity trace replay."""

    def test_s1a_near_full_host_stability(self) -> None:
        # On 1ede5a1 (PR 307): 6/6 withdrawals and 11 flips over 12 ticks due to the 0->drain cliff.
        # Under timeline `_cores_wait_s` (B): 0 asked, 0 withdrawn, 0 flips.
        r = scenario_s1a()
        self.assertEqual((r["asked"], r["wd_inst"], r["wd_total"], r["flips"]), (0, 0, 0, 0), r)

    def test_s1b_one_tick_dip_chain_stability(self) -> None:
        # On 1ede5a1 (PR 307): 4/8 withdrawals on an 8-build chain after a 1-tick dip.
        # Under timeline `_cores_wait_s` (B): 0 asked, 0 withdrawn, 0 flips.
        r = scenario_s1b()
        self.assertEqual((r["asked"], r["wd_inst"], r["wd_total"], r["flips"]), (0, 0, 0, 0), r)

    def test_s3_throttled_source_builds_locally_without_pack_withdrawal(self) -> None:
        # On PR 1 / 1ede5a1: asks for a pack on throttled w1 that sits blocked and withdraws.
        # With source wait in `_fetch_s` (D): builds locally on w2 with 0 packs and 0 withdrawals.
        r = scenario_s3()
        self.assertEqual((r["asked_build"], r["asked_fetch"], r["packs_asked"]), (1, 0, 0), r)
        self.assertEqual((r["wd_inst"], r["wd_pack"], r["wd_total"]), (0, 0, 0), r)
        self.assertEqual((r["builds_started"], r["flips"]), (1, 0), r)

    def test_s2b_fetch_amnesia_control(self) -> None:
        # On S2b, w1 is 16/16 full for 40 s so pack wait (D) keeps T on w1 (0 asked, 0 withdrawn).
        r = scenario_s2b()
        self.assertEqual((r["asked"], r["packs_asked"]), (0, 0), r)
        self.assertEqual((r["wd_inst"], r["wd_pack"], r["wd_total"]), (0, 0, 0), r)
        self.assertEqual(r["flips"], 0, r)

        # When w1 has 1 free core for the 1-core pack while 2-core T waits 40 s there, T asks
        # once for a fetch on w2 and keeps it stably for all 12 ticks (A1 control under B+D).
        specs = [make_spec("B", kind="build", expected_s=120.0),
                 make_spec("T", cores=2, after=["B"], expected_s=20.0)]
        jobs = [make_job("j", specs, done_on={"B": "w1"})]
        # Omit k:T from history so T keeps its declared 2 cores (make_history sets mean_cores=1.0).
        durations = {"k:B": 120.0, "queue-archive:pack": 5.0, "queue-archive:fetch": 5.0}

        def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
            w1_run = make_running(default_scheduler, "w1", 15, ends_in_s=40.0, cores=1.0, now=now, prefix="w1bg")
            ws = [
                default_scheduler.WorkerView("w1", True, True, 16.0, 15.0, 32.0, w1_run),
                default_scheduler.WorkerView("w2", True, True, 16.0, 0.0, 32.0, []),
            ]
            return ws, w1_run

        r_fetch = run_sim(jobs, workers_fn, durations, n_ticks=12, cancelled_pack_reusable=True)
        self.assertEqual((r_fetch["asked"], r_fetch["packs_asked"]), (1, 1), r_fetch)
        self.assertEqual((r_fetch["wd_inst"], r_fetch["wd_pack"], r_fetch["wd_total"]), (0, 0, 0), r_fetch)
        self.assertEqual(r_fetch["flips"], 0, r_fetch)

    def test_s2a_fetch_amnesia_with_real_fetch_from(self) -> None:
        # With B (free cores = 0 wait), w1's 12 free cores keep T home on w1: 0 asked, 0 withdrawn.
        r = scenario_s2a()
        self.assertEqual((r["asked"], r["packs_asked"]), (0, 0), r)
        self.assertEqual((r["wd_inst"], r["wd_pack"], r["wd_total"]), (0, 0, 0), r)
        self.assertEqual(r["flips"], 0, r)

    def test_trace_replay_without_and_with_live_execution(self) -> None:
        trace = load_trace()
        self.assertGreaterEqual(len(trace), 20)
        no_exec = scenario_trace(trace, execute_builds=False)
        live_exec = scenario_trace(trace, execute_builds=True)
        # Under B+D, j_fetch and j_chain stay on w1 (zero rebuilds, zero packs, zero withdrawals),
        # and total withdrawals drop sharply vs PR 1 (14 -> 3 no-exec) and 1ede5a1 (33 -> 3, 12 -> 1).
        # j_direct's 15 s build is worth a replay at the trace's loads (one of 25 s is not, once the
        # replay is charged); without the charge it is asked 3 times and withdrawn 2.
        self.assertEqual(no_exec["by_job"].get("j_fetch", {}).get("asked_build", 0), 0, no_exec)
        self.assertEqual(no_exec["packs_asked"], 0, no_exec)
        self.assertLessEqual(no_exec["wd_total"], 3, no_exec)
        self.assertEqual(live_exec["by_job"].get("j_fetch", {}).get("asked_build", 0), 0, live_exec)
        self.assertEqual(live_exec["packs_asked"], 0, live_exec)
        self.assertLessEqual(live_exec["wd_total"], 1, live_exec)
        self.assertGreater(live_exec["builds_started"], 0, live_exec)

    def test_s4b_deep_chain_flip_drops_domino_withdrawals(self) -> None:
        # Live build execution: on PR 2 main, tick 0 asks all 8 builds and domino-unwinds with
        # 4 wasted build starts + 4 withdrawals; with PR 3 (C), only frontier B1 is asked (0 wd).
        live = scenario_s4b(start_builds_after_ticks=1)
        self.assertEqual((live["asked"], live["wd_inst"], live["wd_total"], live["builds_started"]), (1, 0, 0, 1), live)

        # Without build starts: on PR 2 main, 8 asked + 8 domino withdrawals across 8 ticks;
        # with PR 3 (C), 1 frontier ask + 1 single-tick withdrawal.
        no_exec = scenario_s4b(start_builds_after_ticks=999)
        self.assertEqual((no_exec["asked"], no_exec["wd_inst"], no_exec["wd_total"]), (1, 1, 1), no_exec)

        # Pre-existing unstarted 3-build chain (e.g. across upgrade) unwinds all 3 in ONE tick.
        specs = [
            make_spec("B1", kind="build", expected_s=4.0, bound_outputs=True),
            make_spec("B2", kind="build", after=["B1"], expected_s=4.0, bound_outputs=True),
            make_spec("B3", kind="build", after=["B2"], expected_s=4.0, bound_outputs=True),
            make_spec("T", after=["B3"], expected_s=10.0),
        ]
        job = make_job("j", specs, done_on={"B1": "w1", "B2": "w1", "B3": "w1"})
        for b in ("B1", "B2", "B3"):
            iid = instance_id(b, "w2")
            job["shards"].append({"shard_id": iid, "instance_of": b, "state": "ready", "ready_at": 900.0})
            job["build_hosts"].append({"build_id": b, "host": "w2", "state": "pending", "run": iid, "via": None})
        durations = {"k:B1": 4.0, "k:B2": 4.0, "k:B3": 4.0, "k:T": 10.0}

        def idle_workers(tick: int, now: float) -> tuple[list[Any], list[Any]]:
            ws = [
                default_scheduler.WorkerView("w1", True, True, 12.0, 0.0, 32.0, []),
                default_scheduler.WorkerView("w2", True, True, 16.0, 0.0, 32.0, []),
            ]
            return ws, []

        one_tick = run_sim([job], idle_workers, durations, n_ticks=1, start_builds_after_ticks=999)
        self.assertEqual((one_tick["asked"], one_tick["wd_inst"], one_tick["wd_total"]), (0, 3, 3), one_tick)

    def test_s5_started_chain_stickiness_control(self) -> None:
        # 3-host Cause 2 control: deep chain started on w2 under services_busy/cpu_throttled dips
        # beside unbuilt idle w1/w3 -> 0 flips off w2, 0 withdrawals, 0 asks on w1/w3.
        r = scenario_s5()
        self.assertEqual(r["flips"], 0, r)
        self.assertEqual((r["wd_inst"], r["wd_pack"], r["wd_total"]), (0, 0, 0), r)
        self.assertEqual(r["asked_by_host"].get("w1", 0), 0, r)
        self.assertEqual(r["asked_by_host"].get("w3", 0), 0, r)
        self.assertGreaterEqual(r["builds_started"], 2, r)


if __name__ == "__main__":
    unittest.main()
