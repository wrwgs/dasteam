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
    scenario_s2a,
    scenario_s2b,
    scenario_trace,
)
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
    """Multi-tick controls for A1+A2 and the sanitized capacity trace replay."""

    def test_s2b_fetch_amnesia_control(self) -> None:
        # On main: 12 withdrawn (6 inst + 6 pack) of 6+6 asked over 12 ticks.
        # After A1: 0 withdrawn of 1+1 asked, 0 host flips.
        r = scenario_s2b()
        self.assertEqual((r["asked"], r["packs_asked"]), (1, 1), r)
        self.assertEqual((r["wd_inst"], r["wd_pack"], r["wd_total"]), (0, 0, 0), r)
        self.assertEqual(r["flips"], 0, r)

    def test_s2a_fetch_amnesia_with_real_fetch_from(self) -> None:
        r = scenario_s2a()
        self.assertEqual((r["asked"], r["packs_asked"]), (1, 1), r)
        self.assertEqual((r["wd_inst"], r["wd_pack"], r["wd_total"]), (0, 0, 0), r)
        self.assertEqual(r["flips"], 0, r)

    def test_trace_replay_without_and_with_live_execution(self) -> None:
        trace = load_trace()
        self.assertGreaterEqual(len(trace), 20)
        no_exec = scenario_trace(trace, execute_builds=False)
        live_exec = scenario_trace(trace, execute_builds=True)
        # In the no-exec replay, `j_fetch` never falls back to a full rebuild after a
        # load-reversal withdrawal: the cancelled pack stays reusable (A2) and pending
        # fetches keep their fetch estimate (A1).
        j_fetch_no_exec = no_exec["by_job"]["j_fetch"]
        self.assertGreaterEqual(j_fetch_no_exec["asked_fetch"], 1, no_exec)
        self.assertEqual(j_fetch_no_exec["asked_build"], 0, no_exec)
        # In the live-exec replay, builds and packs execute cleanly with zero withdrawals.
        j_fetch_live = live_exec["by_job"]["j_fetch"]
        self.assertEqual(j_fetch_live["asked_build"], 0, live_exec)
        self.assertEqual((j_fetch_live["wd_inst"], j_fetch_live["wd_pack"]), (0, 0), live_exec)
        self.assertEqual(live_exec["wd_total"], 0, live_exec)
        self.assertGreater(live_exec["builds_started"], 0, live_exec)
        self.assertGreater(live_exec["packs_started"], 0, live_exec)


if __name__ == "__main__":
    unittest.main()
