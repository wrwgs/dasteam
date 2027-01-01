# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tests for multi-host remote queue workers (`queue worker`), daemon auth, and multi-worker scheduling."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.machine_names import MachineNames
from dasteam.config import DasteamConfig, QueueConfig, load_config
from dasteam.daemon.server import start_daemon
from dasteam.platform.metrics import HostSampler
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import attempt_files
from dasteam.queue.cli import run_cli
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import normalize_cmd_tokens, single_shard_manifest, size_inputs, validate_manifest
from dasteam.queue.rundata import records_from_logs
from dasteam.queue.runstore import RunStoreReader, runs_path
from dasteam.queue.workload_model import model_key, shard_tokens
from dasteam.queue.predictor import PredictorSwitch
from dasteam.queue.scheduler import (
    Accounts,
    History,
    PlanResult,
    ReclaimStreak,
    RunningShardView,
    ThrottleSignal,
    WorkerView,
    extract_error_lines,
    plan,
)
from dasteam.queue.worker import (
    WORKER_STALE_S,
    QueueWorker,
    worker_cmd_key,
    worker_state_key,
)
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect as collect_snapshot
from dasteam.tui.top import Style, _delivered_text, render_frame
from dasteam.util import now_ts
from test_git_source import submit_commit, worker_config
from cluster import COORDINATOR


def _fake_metrics(
    *,
    cores: float = 16.0,
    cpu_busy_pct: float = 10.0,
    mem_avail_gib: float = 32.0,
    mem_headroom_gib: float = 30.0,
    swap_out_mib_s: float = 0.0,
) -> HostMetrics:
    return HostMetrics(
        cores_total=int(cores),
        cores_effective=cores,
        cpu_busy_pct=cpu_busy_pct,
        cpu_idle_pct=max(0.0, 100.0 - cpu_busy_pct),
        runq=1,
        mem_total_gib=64.0,
        mem_avail_gib=mem_avail_gib,
        mem_used_gib=max(0.0, 64.0 - mem_avail_gib),
        swap_total_gib=0.0,
        swap_used_gib=0.0,
        swap_out_mib_s=swap_out_mib_s,
        pressure_level="normal",
        boot_id="test-boot",
        is_container=False,
        mem_slab_gib=0.0,
        mem_headroom_gib=mem_headroom_gib,
    )


class TestDaemonAuthAndMetaRPC(unittest.TestCase):
    def test_bearer_token_auth_list_queue_meta_and_sse_key(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=td)
            srv, _ = start_daemon(cfg, host="127.0.0.1", port=0, token="secret-token-123")
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            t.start()
            try:
                url = f"http://127.0.0.1:{port}"
                no_auth = RemoteStore(DasteamConfig(home=Path(td), url=url), url)
                bad_auth = RemoteStore(DasteamConfig(home=Path(td), url=url, daemon_token="wrong"), url)
                good_auth = RemoteStore(DasteamConfig(home=Path(td), url=url, daemon_token="secret-token-123"), url)

                with self.assertRaisesRegex(RuntimeError, "unauthorized"):
                    no_auth.list_queue_meta(queue_name="default", prefix="worker:")
                with self.assertRaisesRegex(RuntimeError, "unauthorized"):
                    bad_auth.list_queue_meta(queue_name="default", prefix="worker:")

                good_auth.set_queue_meta(queue_name="default", key="worker:mac2:state", value={"t": 1.0})
                good_auth.set_queue_meta(queue_name="default", key="worker:mac2:cmd", value={"run": {}})
                good_auth.set_queue_meta(queue_name="default", key="other:key", value={"x": 1})

                rows = good_auth.list_queue_meta(queue_name="default", prefix="worker:")
                keys = [r["key"] for r in rows]
                self.assertEqual(keys, ["worker:mac2:cmd", "worker:mac2:state"])

                # Unauthorized SSE stream returns immediately with no events
                self.assertEqual(list(no_auth.stream_events(timeout=0.5)), [])

                # Authorized SSE stream receives set_queue_meta with its key
                got: list[dict] = []
                connected = threading.Event()

                def _listen() -> None:
                    for ev in good_auth.stream_events(timeout=2.0, on_connect=connected.set):
                        got.append(ev)
                        break

                lt = threading.Thread(target=_listen, daemon=True)
                lt.start()
                self.assertTrue(connected.wait(timeout=2.0), "SSE subscription did not become ready")
                good_auth.set_queue_meta(queue_name="default", key="worker:mac2:cmd", value={"run": {"a": 1}})
                lt.join(timeout=2.0)
                self.assertTrue(got)
                self.assertEqual(got[0].get("method"), "set_queue_meta")
                self.assertEqual(got[0].get("key"), "worker:mac2:cmd")
                self.assertEqual(got[0].get("queue_name"), "default")
            finally:
                srv.shutdown()
                srv.server_close()
                t.join(timeout=2.0)


class TestMultiWorkerScheduler(unittest.TestCase):
    def _make_job(
        self,
        jid: str,
        sid: str,
        *,
        kind: str = "task",
        cores: int = 2,
        mem_gib: float = 2.0,
        writes: list[str] | None = None,
        pools: dict[str, int] | None = None,
        prio: str = "medium",
        ready_at: float = 100.0,
    ) -> dict:
        if writes is None and kind == "build":
            writes = ["/ws"]
        spec = {
            "id": sid,
            "kind": kind,
            "cmd": ["echo", sid],
            "cwd": "/ws",
            "cores": cores,
            "expected_s": 60.0,
            "mem_gib": mem_gib,
            "writes": writes or [],
            "pools": pools or {},
            "after": [],
            "key_exact": f"cmd:{sid}",
            "key_family": f"fam:{sid}",
        }
        return {
            "id": jid,
            "state": "queued",
            "prio": prio,
            "who": "alice",
            "team": "default",
            "created_at": ready_at,
            # Its commit, as submit records it: a worker runs a shard only in a checkout of one.
            "manifest": {"shards": [spec], "source": {"project": "ws", "commit": "0" * 40, "tree": "1" * 40,
                                                      "root": "/ws"},
                         # A build's job is pinned to the dispatcher's host (its placement name): only it runs it.
                         **({"pin": {"host": COORDINATOR, "reason": "test"}} if kind == "build" else {})},
            "shards": [{"shard_id": sid, "state": "ready", "ready_at": ready_at}],
        }

    def test_build_stays_local_and_task_balances_to_remote(self) -> None:
        cfg = QueueConfig(max_starts_per_tick=4)
        local = WorkerView(
            name=COORDINATOR,
            checkouts=True,
            allow_exclusive=True,
            cpu_budget=10.0,
            cpu_used=8.0,  # 2 cores free: the build takes them, the task would wait here
            avail_room_gib=10.0,
        )
        remote = WorkerView(
            name="mac2",
            allow_exclusive=False,
            checkouts=True,
            cpu_budget=16.0,
            cpu_used=0.0,
            avail_room_gib=24.0,
        )
        jobs = [
            self._make_job("j1", "b1", kind="build", cores=2, mem_gib=2.0),
            self._make_job("j2", "t1", kind="task", cores=2, mem_gib=2.0),
        ]
        res = plan(
            jobs=jobs,
            running=[],
            accounts=Accounts(),
            history=History(),
            cfg=cfg,
            now=110.0,
            workers=[local, remote]
        )
        placed = {(c.job_id, c.shard_id): c.worker for c in res.starts}
        self.assertEqual(placed[("j1", "b1")], COORDINATOR)
        self.assertEqual(placed[("j2", "t1")], "mac2")

    def _local(self, running: list[RunningShardView] | None = None, **kw) -> WorkerView:
        running = running or []
        args = dict(
            name=COORDINATOR,
            allow_exclusive=True,
            checkouts=True,
            cpu_budget=16.0,
            cpu_used=sum(r.counted_cores for r in running),
            avail_room_gib=24.0,
            running=running,
        )
        args.update(kw)
        return WorkerView(**args)

    def _remote(self, running: list[RunningShardView] | None = None, **kw) -> WorkerView:
        running = running or []
        args = dict(
            name="mac2",
            allow_exclusive=False,
            checkouts=True,
            cpu_budget=16.0,
            cpu_used=sum(r.counted_cores for r in running),
            avail_room_gib=24.0,
            running=running,
        )
        args.update(kw)
        return WorkerView(**args)

    def _running(self, jid: str, worker: str | None, *, pools: dict[str, int] | None = None,
                 writes: list[str] | None = None) -> RunningShardView:
        return RunningShardView(
            job_id=jid, shard_id="r", who="bob", team="default", prio="medium",
            writes=writes or [], pools=pools or {}, bound_gib=2.0, mem_gib=1.0, counted_cores=2.0,
            started_at=90.0, expected_s=60.0, worker=worker,
        )

    def _plan(self, jobs: list[dict], running: list[RunningShardView], workers: list[WorkerView]):
        return plan(
            jobs=jobs,
            running=running,
            accounts=Accounts(),
            history=History(),
            cfg=QueueConfig(max_starts_per_tick=8),
            now=110.0,
            workers=workers
        )

    def test_writes_in_a_checkout_hold_only_it_and_exclusive_is_per_host(self) -> None:
        remote_running = self._running("j0", "mac2", writes=["/ws/shared_out"])
        workers = [self._local(), self._remote([remote_running])]
        jobs = [
            self._make_job("j_ex", "ex1", kind="task", pools={"exclusive": 1}),
            self._make_job("j_wr", "wr1", kind="task", writes=["/ws/shared_out/file"]),
            self._make_job("j_ok", "ok1", kind="task"),
        ]
        res = self._plan(jobs, [remote_running], workers)
        # The exclusive shard needs only its own host empty: a shard running on the remote worker
        # does not hold it back, and the drain of the local host leaves the remote worker running.
        # The writer runs in its own job's checkout on mac2: the write lock j0 holds in its
        # checkout there does not hold it.
        placed = {(c.job_id, c.shard_id): c.worker for c in res.starts}
        self.assertEqual(placed, {("j_ex", "ex1"): COORDINATOR, ("j_wr", "wr1"): "mac2", ("j_ok", "ok1"): "mac2"})

    def test_waiting_exclusive_drains_only_its_host(self) -> None:
        local_busy = self._running("j0", COORDINATOR)
        jobs = [
            self._make_job("j_ex", "ex1", kind="task", pools={"exclusive": 1}),
            self._make_job("j_t", "t1", kind="task"),
            self._make_job("j_b", "b1", kind="build"),
            self._make_job("j_hi", "hi1", kind="build", prio="high"),
        ]
        res = self._plan(jobs, [local_busy], [self._local([local_busy]), self._remote()])
        placed = {(c.job_id, c.shard_id): c.worker for c in res.starts}
        # A task of the lead's class moves to the remote worker; a strictly higher class still
        # starts on the draining host.
        self.assertEqual(placed, {("j_t", "t1"): "mac2", ("j_hi", "hi1"): COORDINATOR})
        self.assertEqual(res.blocked_reasons[("j_ex", "ex1")], "pool:exclusive")
        self.assertEqual(res.blocked_reasons[("j_b", "b1")], "drain-for-exclusive")

    def test_running_exclusive_blocks_only_its_host(self) -> None:
        local_ex = self._running("j0", COORDINATOR, pools={"exclusive": 1})
        jobs = [
            self._make_job("j_t", "t1", kind="task"),
            self._make_job("j_b", "b1", kind="build", prio="high"),
        ]
        res = self._plan(jobs, [local_ex], [self._local([local_ex]), self._remote()])
        self.assertEqual([(c.job_id, c.worker) for c in res.starts], [("j_t", "mac2")])
        self.assertEqual(res.blocked_reasons[("j_b", "b1")], "pool:exclusive")
        # With no room on the remote worker now (a shard there holds the memory for 10 s more), the
        # task does not fall back to the exclusive host: it waits for the remote one, which frees
        # sooner (in 10 s) than the exclusive shard ends (in 40 s).
        remote_full = RunningShardView(
            job_id="jr", shard_id="r", who="bob", team="default", prio="medium", writes=[], pools={},
            bound_gib=4.0, mem_gib=4.0, counted_cores=2.0, started_at=90.0, expected_s=30.0, worker="mac2")
        res = self._plan(jobs[:1], [local_ex, remote_full],
                         [self._local([local_ex]), self._remote([remote_full], avail_room_gib=0.5)])
        self.assertEqual(res.starts, [])
        self.assertEqual(res.blocked_reasons[("j_t", "t1")], "mem")

    def test_exclusive_starts_on_empty_local_beside_remote_shards(self) -> None:
        remote_running = self._running("j0", "mac2")
        jobs = [
            self._make_job("j_ex", "ex1", kind="task", pools={"exclusive": 1}),
            self._make_job("j_hi", "hi1", kind="build", prio="high"),
        ]
        res = self._plan(jobs, [remote_running], [self._local(), self._remote([remote_running])])
        # The local host is empty, so either the exclusive shard or the higher-class build starts
        # there; a start committed this tick counts against the host, so not both.
        self.assertEqual([c.worker for c in res.starts], [COORDINATOR])
        (waiting,) = {("j_ex", "ex1"), ("j_hi", "hi1")} - {(c.job_id, c.shard_id) for c in res.starts}
        self.assertEqual(res.blocked_reasons[waiting], "pool:exclusive")
        res = self._plan(jobs[:1], [remote_running], [self._local(), self._remote([remote_running])])
        self.assertEqual([(c.job_id, c.worker) for c in res.starts], [("j_ex", COORDINATOR)])

    def test_single_host_exclusive_drains_the_whole_queue(self) -> None:
        busy = self._running("j0", COORDINATOR)
        jobs = [
            self._make_job("j_ex", "ex1", kind="task", pools={"exclusive": 1}),
            self._make_job("j_t", "t1", kind="task"),
            self._make_job("j_lo", "lo1", kind="task", prio="low"),
            self._make_job("j_hi", "hi1", kind="task", prio="high"),
        ]
        res = self._plan(jobs, [busy], [self._local([busy])])
        self.assertEqual([(c.job_id, c.shard_id) for c in res.starts], [("j_hi", "hi1")])
        self.assertEqual(res.blocked_reasons[("j_ex", "ex1")], "pool:exclusive")
        self.assertEqual(res.blocked_reasons[("j_t", "t1")], "drain-for-exclusive")
        self.assertEqual(res.blocked_reasons[("j_lo", "lo1")], "drain-for-exclusive")
        # A running exclusive shard holds every candidate, of any class, ahead of a write lock.
        ex = self._running("j0", COORDINATOR, pools={"exclusive": 1}, writes=["/tmp/x"])
        jobs = [*jobs[1:], self._make_job("j_w", "w1", kind="task", writes=["/tmp/x/y"])]
        res = self._plan(jobs, [ex], [self._local([ex])])
        self.assertEqual(res.starts, [])
        for key in (("j_t", "t1"), ("j_lo", "lo1"), ("j_hi", "hi1"), ("j_w", "w1")):
            self.assertEqual(res.blocked_reasons[key], "pool:exclusive")

    def test_local_backpressure_and_build_aged_hold_do_not_stall_remote_tasks(self) -> None:
        cfg = QueueConfig(aging_s=100.0, max_starts_per_tick=4)
        # Local has backpressure -> build waits on reclaim, task runs on healthy remote
        local_bp = WorkerView(
            name=COORDINATOR,
            checkouts=True,
            allow_exclusive=True,
            cpu_budget=16.0,
            cpu_used=0.0,
            avail_room_gib=20.0,
            backpressure="reclaim",
        )
        remote_ok = WorkerView(
            name="mac2",
            allow_exclusive=False,
            checkouts=True,
            cpu_budget=16.0,
            cpu_used=0.0,
            avail_room_gib=20.0,
        )
        jobs = [
            self._make_job("jb", "b1", kind="build", cores=2, mem_gib=2.0),
            self._make_job("jt", "t1", kind="task", cores=2, mem_gib=2.0),
        ]
        res = plan(
            jobs=jobs,
            running=[],
            accounts=Accounts(),
            history=History(),
            cfg=cfg,
            now=110.0,
            workers=[local_bp, remote_ok]
        )
        self.assertEqual([(c.job_id, c.worker) for c in res.starts], [("jt", "mac2")])
        self.assertEqual(res.blocked_reasons[("jb", "b1")], "reclaim")

        # Aged high-prio build waiting for local RAM must not block a task shard on remote mac2. The
        # task (5 GiB) does not fit beside j_old in the 4 GiB room here, nor beside the build once
        # j_old ends (150 s), so it cannot backfill here before the build: it runs on mac2.
        res2 = self._plan_aged_hold(task_mem_gib=5.0)
        self.assertEqual(res2.aged_hold_for, ("jb_aged", "b_aged"))
        self.assertEqual([(c.job_id, c.worker) for c in res2.starts], [("jt2", "mac2")])

    def test_a_task_behind_the_aged_build_goes_to_the_empty_host(self) -> None:
        # Here the task (2 GiB, 60 s) has j_old (4 cores x 150 s) and the aged build ahead of it
        # (2 cores x 60 s) over 16 cores. Its memory fits beside that build only once j_old ends
        # at 150 s, so it would finish at 210 s; on the empty mac2 at 60 s. It goes to mac2.
        res = self._plan_aged_hold(task_mem_gib=2.0)
        self.assertEqual(res.aged_hold_for, ("jb_aged", "b_aged"))
        self.assertEqual(res.shadow_s, 150.0)
        self.assertEqual(res.placed[("jt2", "t2")]["finish_s"], {COORDINATOR: 210.0, "mac2": 60.0})
        self.assertEqual([(c.job_id, c.worker) for c in res.starts], [("jt2", "mac2")])

    def _plan_aged_hold(self, *, task_mem_gib: float) -> PlanResult:
        """The dispatcher host runs j_old (8 GiB, 4 cores, ending in 150 s) with 4 GiB of room
        beside it; a high-prio build (10 GiB, here only) has aged into a hold waiting for that
        room; a low-prio task (2 cores, 60 s, `task_mem_gib`) is new; mac2 is empty."""
        cfg = QueueConfig(aging_s=100.0, max_starts_per_tick=4)
        remote_ok = WorkerView(
            name="mac2",
            allow_exclusive=False,
            checkouts=True,
            cpu_budget=16.0,
            cpu_used=0.0,
            avail_room_gib=20.0,
        )
        local_busy = RunningShardView(
            job_id="j_old", shard_id="o1", who="bob", team="default", prio="medium",
            writes=[], pools={}, bound_gib=8.0, mem_gib=8.0, counted_cores=4.0,
            started_at=100.0, expected_s=300.0, worker=None,
        )
        local_tight = WorkerView(
            name=COORDINATOR,
            checkouts=True,
            allow_exclusive=True,
            cpu_budget=16.0,
            cpu_used=4.0,
            avail_room_gib=4.0,
            running=[local_busy],
        )
        jobs = [
            self._make_job("jb_aged", "b_aged", kind="build", cores=2, mem_gib=10.0, prio="high", ready_at=10.0),
            self._make_job("jt2", "t2", kind="task", cores=2, mem_gib=task_mem_gib, prio="low", ready_at=200.0),
        ]
        return plan(
            jobs=jobs,
            running=[local_busy],
            accounts=Accounts(),
            history=History(),
            cfg=cfg,
            now=250.0,
            workers=[local_tight, remote_ok]
        )


class TestWorkerMemoryPressure(unittest.TestCase):
    def test_reclaim_admission_requires_sustained_pressure_and_corroboration(self) -> None:
        class FakeContainment(PosixPgidBackend):
            room = 20.0
            psi = {"some10": 1.0, "full10": 0.0}

            def queue_mem_room_gib(self) -> float | None:
                return self.room

            def queue_mem_pressure(self) -> dict[str, float] | None:
                return dict(self.psi)

        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            cfg = load_config(home=home, allow_unsafe_fs=True)
            qcfg = QueueConfig(mem_reserve_gib=3.0, mem_kill_gib=2.0, mem_cgroup_reserve_gib=6.0)
            fake = FakeContainment()
            worker = QueueWorker(LocalStore(cfg), worker_config(cfg), name="mac2", qcfg_override=qcfg,
                                 containment=fake, work_home=home, checkouts_dir=home / "checkouts")
            worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: _fake_metrics())  # type: ignore[assignment]
            rates = [(20.0, 0.0)]
            worker._reclaim_rates = lambda now: rates[0]  # type: ignore[method-assign]
            self.assertIsNone(worker.tick()["backpressure"])
            calm = worker.tick()
            self.assertIsNone(calm["backpressure"])
            self.assertEqual(calm["refault_mib_s"], 20.0)
            self.assertEqual(calm["scan_mib_s"], 0.0)
            self.assertEqual(calm["mem_psi"]["full10"], 0.0)

            fake.room = 5.0
            self.assertEqual(worker.tick()["backpressure"], "reclaim")
            rates[0] = (0.0, 0.0)
            self.assertEqual(worker.tick()["backpressure"], "reclaim")  # one quiet sample keeps it
            self.assertIsNone(worker.tick()["backpressure"])  # the second leaves
            fake.room = 20.0
            fake.psi["full10"] = 12.0
            rates[0] = (20.0, 0.0)
            self.assertIsNone(worker.tick()["backpressure"])
            self.assertEqual(worker.tick()["backpressure"], "reclaim")

    def _worker_with_throttle(self, td: str, rates: list[float]) -> QueueWorker:
        home = Path(td) / "home"
        cfg = load_config(home=home, allow_unsafe_fs=True)
        worker = QueueWorker(LocalStore(cfg), worker_config(cfg), name="mac2", containment=PosixPgidBackend(),
                             work_home=home, checkouts_dir=home / "checkouts")
        worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: _fake_metrics())  # type: ignore[assignment]
        worker._reclaim_rates = lambda now: (0.0, 0.0)  # type: ignore[method-assign]
        worker._cpu_throttled_cores = lambda now: rates.pop(0)  # type: ignore[method-assign]
        return worker

    def test_darwin_heartbeat_preserves_missing_swap_reading(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            worker = self._worker_with_throttle(td, [0.0, 0.0])
            metrics = _fake_metrics()
            metrics.compressor_gib, metrics.swap_used_gib = 3.5, None
            worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
            with mock.patch("dasteam.queue.worker.sys", SimpleNamespace(**{**vars(sys), "platform": "darwin"})):
                first = worker.tick()
                self.assertEqual((first["compressor_gib"], first["swap_used_gib"]), (3.5, None))
                metrics.swap_used_gib = 0.0
                self.assertEqual(worker.tick()["swap_used_gib"], 0.0)

    def test_one_tick_throttle_bursts_never_enter_backpressure(self) -> None:
        rates = [1.5 if i % 8 == 0 else 0.0 for i in range(40)]
        with tempfile.TemporaryDirectory() as td:
            worker = self._worker_with_throttle(td, rates)
            states = [worker.tick()["backpressure"] for _ in range(40)]
        self.assertEqual(states, [None] * 40)

    def test_real_oversubscription_enters_on_the_first_ticks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            worker = self._worker_with_throttle(td, [3.0, 3.0])
            states = [worker.tick()["backpressure"] for _ in range(2)]
        self.assertEqual(states[0], "cpu_throttled")
        self.assertEqual(states[1], "cpu_throttled")

    def test_sustained_throttle_of_one_core_enters_within_four_ticks_and_leaves_within_five(self) -> None:
        sig = ThrottleSignal()
        entered_at = next(i for i in range(1, 20) if sig.update(1.0))
        self.assertLessEqual(entered_at, 4)
        for _ in range(30):  # a steady state
            sig.update(1.0)
        left_after = next(i for i in range(1, 20) if not sig.update(0.0))
        self.assertLessEqual(left_after, 5)

    def test_throttle_thresholds_are_separate(self) -> None:
        # An average between 0.25 and 0.5 keeps the state it has.
        out = ThrottleSignal()
        for _ in range(40):
            self.assertFalse(out.update(0.4))
        self.assertAlmostEqual(out.avg, 0.4, places=3)
        held = ThrottleSignal()
        for _ in range(3):
            held.update(3.0)
        self.assertTrue(held.entered)
        for _ in range(40):
            self.assertTrue(held.update(0.4))
        # Below 0.25 it leaves, and then 0.4 does not enter again.
        for _ in range(40):
            held.update(0.0)
        self.assertFalse(held.entered)
        for _ in range(40):
            self.assertFalse(held.update(0.4))

    def test_reclaim_streak_enters_after_two_active_and_leaves_after_two_quiet_samples(self) -> None:
        streak = ReclaimStreak()
        self.assertEqual([streak.update(a) for a in (True, False, True)], [1, 0, 1])  # entry needs successive
        self.assertEqual(streak.update(True), 2)
        self.assertEqual(streak.update(False), 2)  # one quiet sample keeps the entry
        self.assertEqual(streak.update(False), 0)  # two leave
        self.assertEqual([streak.update(a) for a in (True, True, False, True)], [1, 2, 2, 3])

    def test_cgroup_thrash_needs_refaults_scanning_and_short_memory(self) -> None:
        class FakeReclaimContainment(PosixPgidBackend):
            def __init__(self) -> None:
                self.room = 20.0
                self.stats = {"pgscan_direct": 0, "refault_file": 0}
                self.step = {"pgscan_direct": 0, "refault_file": 0}

            def queue_mem_room_gib(self) -> float | None:
                return self.room

            def queue_reclaim_stats(self) -> dict[str, int] | None:
                for k, v in self.step.items():
                    self.stats[k] += v
                return dict(self.stats)

        pages = 10**9  # per tick: far above both thrash rates
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            cfg = load_config(home=home, allow_unsafe_fs=True)
            qcfg = QueueConfig(mem_reserve_gib=3.0, mem_kill_gib=2.0, mem_cgroup_reserve_gib=6.0)
            fake_cg = FakeReclaimContainment()
            worker = QueueWorker(
                LocalStore(cfg), worker_config(cfg), name="mac2", qcfg_override=qcfg, containment=fake_cg, work_home=home, checkouts_dir=home / "checkouts",
            )
            worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: _fake_metrics())  # type: ignore[assignment]

            def reasons(room: float, *, refault: bool, scan: bool) -> set[str | None]:
                fake_cg.room = room
                fake_cg.step = {"refault_file": pages if refault else 0, "pgscan_direct": pages if scan else 0}
                seen = set()
                for _ in range(3):
                    time.sleep(0.02)
                    seen.add(worker.tick()["pressure_reason"])
                return seen

            ample_room, short_room = 20.0, 5.0
            for room, refault, scan in [
                (ample_room, True, False),
                (ample_room, False, True),
                (ample_room, True, True),
                (short_room, True, False),
                (short_room, False, True),
            ]:
                self.assertEqual(reasons(room, refault=refault, scan=scan), {None}, f"{room} {refault} {scan}")
            self.assertIn("cgroup_thrash", reasons(short_room, refault=True, scan=True))


class TestEndToEndRemoteWorker(unittest.TestCase):
    def test_e2e_http_worker_dag_and_cli(self) -> None:
        self._run_workload_worker()

    def test_remote_worker_delivery(self) -> None:
        self._run_workload_worker(restart_dispatcher=False)

    def test_restart_and_failing_outcome_prediction(self) -> None:
        failures = []

        def fail_prediction(switch, *args, **kwargs):
            failures.append(True)
            raise RuntimeError("injected failure of the logged prediction")

        # a logged prediction that fails gives none: the shards start and run
        with mock.patch.object(PredictorSwitch, "outcome_weights", fail_prediction):
            self._run_workload_worker()
        self.assertTrue(failures)

    def _run_workload_worker(self, *, restart_dispatcher: bool = True) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            home1 = root / "home1"
            home2 = root / "home2"
            work_dir = root / "repo"
            work_dir.mkdir(parents=True)
            (work_dir / "fixture.txt").touch()

            cfg1 = load_config(home=home1)
            cfg1.queues["default"] = QueueConfig(
                mem_reserve_gib=1.0,
                mem_kill_gib=0.5,
                max_starts_per_tick=4,
                workload_identity=True,
            )
            home1.mkdir(parents=True, exist_ok=True)
            store1 = LocalStore(cfg1)

            srv, _ = start_daemon(cfg1, host="127.0.0.1", port=0, token="tok-e2e")
            port = srv.server_address[1]
            st = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            st.start()
            try:
                url = f"http://127.0.0.1:{port}"
                cfg2 = DasteamConfig(home=home2, url=url, daemon_token="tok-e2e")
                rstore = RemoteStore(cfg2, url)

                disp = Dispatcher(store1, cfg1, queue_name="default")
                worker = QueueWorker(
                    rstore,
                    worker_config(cfg2, root / "git"),
                    name="mac2",
                    queue_name="default",
                    qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                    containment=PosixPgidBackend(),
                    work_home=home2,
                    checkouts_dir=root / "checkouts",
                )

                # The dispatcher host has 0.3 GiB of memory room beside the reserve, too little for
                # a shard of 0.5 GiB even when it is empty: the job is bound to mac2
                with mock.patch.object(
                    worker.sampler, "sample", return_value=_fake_metrics(cores=16.0, cpu_busy_pct=5.0, mem_avail_gib=40.0, mem_headroom_gib=38.0)
                ):
                    worker.tick()

                    # Submit DAG: build -> task; the job is bound to mac2 and runs there whole, in
                    # mac2's copy of the workspace
                    raw = {
                        "label": "build-then-task",
                        "workspace": str(work_dir),
                        "shards": [
                            {
                                "id": "build1",
                                "kind": "build",
                                "cmd": ["python3", "-c", "print('built')"],
                                "cwd": str(work_dir),
                                "cores": 1,
                                "mem_gib": 0.5,
                            },
                            {
                                "id": "task1",
                                "profile": "example",
                                "workload": {
                                    "version": 1, "items": ["fixture/a (variant)", "fixture/b"],
                                    "categories": {"suite": "fixtures"}, "quantities": {"case_count": 2},
                                },
                                "kind": "task",
                                "inputs": ["fixture.txt"],
                                "after": ["build1"],
                                "cmd": [
                                    "python3",
                                    "-c",
                                    "import os, pathlib, time; "
                                    "time.sleep(0.3); "  # long enough for the runner to sample it
                                    "(pathlib.Path(os.environ['QUEUE_OUT']) / 'outcome.json').write_text('{\"version\":1,\"work_done\":false}'); "
                                    "p = pathlib.Path(os.environ['QUEUE_OUT']) / 'artifact.txt'; "
                                    "p.write_text('from:' + os.environ.get('QUEUE_WORKER', '')); "
                                    "print('ran on', os.environ.get('QUEUE_WORKER'))",
                                ],
                                "cwd": str(work_dir),
                                "cores": 1,
                                "mem_gib": 0.5,
                                "after": [],
                            },
                        ],
                    }
                    manifest, _ = validate_manifest(raw, base_dir=work_dir, queue_cfg=cfg1.queue_config("default"))
                    size_inputs(manifest)
                    task_spec = next(s for s in manifest["shards"] if s["id"] == "task1")
                    submit_commit(
                        rstore, root / "git", manifest,
                        job_id="j-e2e",
                        queue_name="default",
                        who="alice",
                        team="default",
                        prio="medium",
                        label="build-then-task",
                    )

                    # Tick until job completes
                    deadline = time.time() + 15.0
                    saw_remote_running = False
                    saw_cpu_used = False
                    while time.time() < deadline:
                        disp.tick()
                        worker.tick()
                        w_units = (store1.get_queue_meta("default", worker_state_key("mac2")) or {}).get("units") or {}
                        if w_units:
                            self.assertTrue(all("cpu_used_s" in u for u in w_units.values()))
                            saw_cpu_used = True
                        job = store1.get_job("j-e2e")
                        assert job is not None
                        tsh = next(s for s in job["shards"] if s["shard_id"] == "task1")
                        if tsh["state"] == "running" and tsh.get("attempt_host") == f"{REMOTE_HOST_PREFIX}mac2":
                            if not saw_remote_running:
                                remote_manifest = rstore.get_job(job_id="j-e2e")["manifest"]
                                self.assertEqual(next(s for s in remote_manifest["shards"] if s["id"] == "task1"),
                                                 task_spec)
                                if restart_dispatcher:
                                    # Restore the attempt while the worker still owns it.
                                    disp._release_lock()
                                    disp = Dispatcher(store1, cfg1, queue_name="default")
                                    disp._acquire_lock()
                                other_tokens = disp.estimator.neighbours.running("mac2", ("j-e2e", "build1"))
                                self.assertIn(task_spec["key_workload"],
                                              [tokens[0] for tokens in other_tokens if tokens])
                            saw_remote_running = True
                        if job["state"] in ("done", "failed", "cancelled"):
                            break
                        time.sleep(0.1)

                    # One more tick pair so ack_receipts propagates cleanly
                    disp.tick()
                    worker.tick()

                    job = store1.get_job("j-e2e")
                    assert job is not None
                    self.assertEqual(job["state"], "done", json.dumps(
                        [job["shards"], job.get("tree_unusable"),
                         [e for e in map(json.loads, disp.events.path.read_text().splitlines())
                          if e.get("ev") in ("tree_unusable", "tree_preparation", "end", "lost", "start")]]))
                    bsh = next(s for s in job["shards"] if s["shard_id"] == "build1")
                    tsh = next(s for s in job["shards"] if s["shard_id"] == "task1")
                    self.assertEqual((bsh["attempt_host"], tsh["attempt_host"]),
                                     (f"{REMOTE_HOST_PREFIX}mac2", f"{REMOTE_HOST_PREFIX}mac2"))
                    self.assertTrue(saw_remote_running)
                    self.assertTrue(saw_cpu_used)
                    if not restart_dispatcher:
                        # An uninterrupted dispatcher credits completed unrated remote work. A restarted
                        # one may legitimately have observed only a receipt and have no stretch to credit.
                        delivered = store1.get_queue_meta("default", "last_tick")["delivered"]
                        self.assertGreater(delivered["by_worker"]["mac2"]["unrated_s"], 0.0)
                    # The worker delivered the log to the coordinator (`attempt_files`)
                    self.assertIn("ran on mac2", attempt_files.log_text(store1, tsh["job_id"], tsh) or "")
                    # Receipt was acknowledged and cleared from worker state
                    wstate = store1.get_queue_meta("default", worker_state_key("mac2"))
                    self.assertEqual(wstate["receipts"], {})
                    # History was recorded for the remote shard too
                    hist_rows = store1.load_shard_history(queue_name="default")
                    self.assertGreaterEqual(len(hist_rows), 2)
                    remote_key = task_spec["key_exact"]
                    self.assertEqual([r["work_done"] for r in hist_rows if r["key_exact"] == remote_key], [0])
                    # The remote shard's resource series reached the dispatcher's series log
                    runs = [json.loads(ln) for ln in disp.series_log.path.read_text(encoding="utf-8").splitlines()]
                    [remote_run] = [r for r in runs if r["shard"] == "task1"]
                    self.assertEqual(remote_run["worker"], "mac2")
                    self.assertTrue(remote_run["series"]["mem_gib"])
                    events = [json.loads(line) for line in disp.events.path.read_text().splitlines()]
                    [closure] = [event for event in events if event["ev"] == "build_closure"]
                    self.assertEqual((closure["host"], closure["single_host"], closure["build_shards"]),
                                     ("mac2", True, 1))
                    [tree_prep] = [event for event in events if event.get("shard") == "build1"
                                   and event["ev"] == "tree_preparation"]
                    self.assertTrue(tree_prep["ok"])
                    # task1, which runs after nothing, may have prepared mac2's checkout first.
                    self.assertIn(tree_prep["action"], {"added", "reused"})
                    self.assertGreaterEqual(tree_prep["duration_s"], 0)
                    [start, end] = [event for event in events if event.get("shard") == "task1"
                                    and event["ev"] in {"start", "end"}]
                    self.assertEqual([start["ev"], end["ev"]], ["start", "end"])
                    expected = task_spec
                    for record in (start, end, remote_run):
                        self.assertEqual((record["job"], record["shard"], record["attempt"], record["worker"]),
                                         ("j-e2e", "task1", 1, "mac2"))
                        for field in ("key_workload", "workload", "key_exact", "key_family", "inputs_size"):
                            self.assertEqual(record[field], expected[field])
                    for event in events:
                        if event.get("shard") == "build1":
                            self.assertNotIn("key_workload", event)
                            self.assertNotIn("workload", event)
                    [tagged_history] = [row for row in hist_rows if row["key_exact"] == expected["key_exact"]]
                    self.assertEqual(tagged_history["key_workload"], expected["key_workload"])
                    self.assertEqual(start["est"]["src"], "default")  # the queue's predictor setting
                    self.assertNotIn("workload_model", start)  # the start event carries no model payload
                    self.assertEqual(start["tokens"], remote_run["tokens"])
                    if restart_dispatcher:  # the dispatcher holding its lock writes the run-data file
                        # the run's record, in the one run-data file, has the model tokens it was rolled with
                        with RunStoreReader(runs_path(home1, "default")) as reader:
                            trained = {r.key_exact: r for r in reader}[model_key(expected)]
                        self.assertEqual(trained.tokens,
                                         tuple(shard_tokens(expected, normalize_cmd_tokens(expected["cmd"]))))
                        self.assertEqual(trained.tokens[0], expected["key_workload"])
                        self.assertEqual(trained.machine, "mac2")
                        rebuilt = {r.key_exact: r for r in records_from_logs(
                            [disp.events.path], [disp.series_log.path],
                            MachineNames.from_record(disp.store.machine_names()), disp.queue_name)}
                        self.assertEqual(rebuilt[model_key(expected)], trained)

                    # Smoke-test `queue workers` CLI over HTTP+token
                    buf = io.StringIO()
                    with redirect_stdout(buf):
                        rc = run_cli(["workers", "--url", url, "--token", "tok-e2e", "--home", str(home2)])
                    self.assertEqual(rc, 0)
                    self.assertIn("mac2", buf.getvalue())
                    self.assertIn("online", buf.getvalue())

                    # Dashboard snapshot & terminal `dasteam top` surface remote worker summary & @mac2 tag
                    snap = collect_snapshot(store1, cfg1, HostSampler(), queue_name="default")
                    self.assertEqual([w["name"] for w in snap["queue"]["workers"]], ["mac2"])
                    frame = render_frame(store1, cfg1, HostSampler(), queue_name="default", style=Style())
                    self.assertIn("workers: @mac2 ", frame)
                    self.assertEqual(snap["queue"]["delivered"]["window_s"], 300.0)
                    # Roll back workload identity against the same durable keys.
                    disp._release_lock()
                    cfg1.queues["default"].workload_identity = False
                    disp = Dispatcher(store1, cfg1, queue_name="default")
                    disp._acquire_lock()
                    self.assertEqual(disp._current_history(time.time()).memory_key(expected), expected["key_exact"])
                    # Whatever this run delivered: the "unrated" part depends on how long the shards took.
                    self.assertIn(_delivered_text(snap["queue"]["delivered"]), frame)
            finally:
                if worker._trash_thread is not None:
                    worker._trash_thread.join(30.0)
                worker._release_lock()
                disp._release_lock()
                srv.shutdown()
                srv.server_close()
                st.join(timeout=2.0)

    def test_remote_fallback_log_tail_cancel_preempt_and_stale_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            home1 = root / "home1"
            home2 = root / "home2"
            work_dir = root / "repo"
            work_dir.mkdir(parents=True)

            cfg1 = load_config(home=home1)
            cfg1.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4)
            store1 = LocalStore(cfg1)
            disp = Dispatcher(store1, cfg1, queue_name="default")
            worker = QueueWorker(
                store1,
                worker_config(cfg1, root / "git"),
                name="mac2",
                queue_name="default",
                qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                containment=PosixPgidBackend(),
                work_home=home2, checkouts_dir=home2 / "checkouts",
            )

            # Force all task shards onto mac2 by putting local under swap_out backpressure
            local_bp_metrics = _fake_metrics(cores=8.0, mem_avail_gib=20.0, mem_headroom_gib=18.0, swap_out_mib_s=8.0)
            remote_ok_metrics = _fake_metrics(cores=16.0, mem_avail_gib=32.0, mem_headroom_gib=30.0)

            with mock.patch.object(
                worker.sampler, "sample", return_value=remote_ok_metrics
            ):
                worker.tick()

                # 1. A failing shard's log reaches the coordinator, so extract_error_lines works
                m_fail, _ = validate_manifest(
                    single_shard_manifest(
                        cmd=["python3", "-c", "import sys; print('FATAL: boom on remote'); sys.exit(7)"],
                        cwd=str(work_dir),
                        cores=1,
                        mem_gib=0.5,
                        no_writes=True,
                        after=[],
                    ),
                    base_dir=work_dir,
                    queue_cfg=cfg1.queue_config("default"),
                )
                submit_commit(store1, root / "git", m_fail, job_id="j-fail", queue_name="default", who="alice", team="default", prio="medium", label="fail")
                deadline = time.time() + 10.0
                while time.time() < deadline:
                    disp.tick()
                    worker.tick()
                    j = store1.get_job("j-fail")
                    if j and j["state"] == "failed":
                        break
                    time.sleep(0.1)
                j_fail = store1.get_job("j-fail")
                assert j_fail is not None
                self.assertEqual(j_fail["state"], "failed")
                sh_fail = j_fail["shards"][0]
                self.assertEqual(sh_fail["exit_code"], 7)
                errs = extract_error_lines(attempt_files.log_text(store1, "j-fail", sh_fail))
                self.assertTrue(any("FATAL: boom on remote" in ln for ln in errs), errs)

                # 2. Remote cancellation kills the process on the worker cleanly
                m_sleep, _ = validate_manifest(
                    single_shard_manifest(
                        cmd=["python3", "-c", "import time; time.sleep(60)"],
                        cwd=str(work_dir),
                        cores=1,
                        mem_gib=0.5,
                        no_writes=True,
                        after=[],
                    ),
                    base_dir=work_dir,
                    queue_cfg=cfg1.queue_config("default"),
                )
                submit_commit(store1, root / "git", m_sleep, job_id="j-can", queue_name="default", who="alice", team="default", prio="medium", label="can")
                deadline = time.time() + 10.0
                while time.time() < deadline:
                    disp.tick()
                    worker.tick()
                    if len(worker._units) == 1:
                        break
                    time.sleep(0.05)
                self.assertEqual(len(worker._units), 1)
                store1.request_cancel(job_id="j-can")
                disp.tick()
                worker.tick()
                self.assertEqual(len(worker._units), 0)
                j_can = store1.get_job("j-can")
                assert j_can is not None
                self.assertEqual(j_can["state"], "cancelled")

                # 3. Remote memory pressure preempts idempotent shard and re-queues it
                m_idemp, _ = validate_manifest(
                    single_shard_manifest(
                        cmd=["python3", "-c", "import time; time.sleep(60)"],
                        cwd=str(work_dir),
                        cores=1,
                        mem_gib=0.5,
                        no_writes=True,
                        idempotent=True,
                        after=[],
                    ),
                    base_dir=work_dir,
                    queue_cfg=cfg1.queue_config("default"),
                )
                submit_commit(store1, root / "git", m_idemp, job_id="j-pre", queue_name="default", who="alice", team="default", prio="low", label="pre")
                deadline = time.time() + 10.0
                while time.time() < deadline:
                    disp.tick()
                    worker.tick()
                    if len(worker._units) == 1:
                        break
                    time.sleep(0.05)
                self.assertEqual(len(worker._units), 1)

                # Simulate mac2 falling below its host_floor
                with mock.patch.object(
                    worker.sampler,
                    "sample",
                    return_value=_fake_metrics(cores=16.0, mem_avail_gib=0.3, mem_headroom_gib=0.2),
                ):
                    worker.tick()
                # A loaded worker may report that its unit died while its pressure signal is fresh.
                # The dispatcher must retain the idempotent shard's kill target during lost-unit grace.
                wstate = store1.get_queue_meta("default", worker_state_key("mac2"))
                [unit] = wstate["units"].values()
                unit["alive"] = False
                store1.set_queue_meta("default", worker_state_key("mac2"), wstate)
                disp.tick()
                # Before mac2 executes kill, shard is marked ready/preempted with cleared attempt_host
                # and MUST NOT be re-dispatched yet (zero double-execution).
                j_pre_mid = store1.get_job("j-pre")
                assert j_pre_mid is not None
                self.assertEqual(j_pre_mid["shards"][0]["state"], "ready")
                self.assertEqual(j_pre_mid["shards"][0]["blocked_why"], "preempted")
                self.assertIsNone(j_pre_mid["shards"][0]["attempt_host"])
                self.assertEqual(len(disp._pending_remote_kills), 1)
                worker.tick()
                self.assertEqual(len(worker._units), 0)

                # 4. Stale worker (> WORKER_STALE_S by DB updated_at) recovers running idempotent shard after 5s grace
                worker.tick()  # worker healthy again & confirms kill via seen_cmd_t
                disp.tick()  # clears pending kill and re-dispatches j-pre to mac2
                deadline = time.time() + 10.0
                while time.time() < deadline:
                    worker.tick()
                    disp.tick()
                    j_pre = store1.get_job("j-pre")
                    if j_pre and j_pre["shards"][0]["state"] == "running":
                        break
                    time.sleep(0.05)
                j_pre = store1.get_job("j-pre")
                assert j_pre is not None
                self.assertEqual(j_pre["shards"][0]["state"], "running")
                stale_tok = j_pre["shards"][0]["attempt_token"]
                # Kill worker process locally without notifying dispatcher and age DB updated_at
                for entry in list(worker._units.values()):
                    worker._kill_unit_entry(entry, grace_s=2.0)
                worker._units.clear()
                old_ts = now_ts() - (WORKER_STALE_S + 10.0)
                with store1._tx(write=True) as conn:
                    conn.execute(
                        "UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                        (old_ts, "default", worker_state_key("mac2")),
                    )

                # First tick starts the 5s lost grace window; second tick (simulated 6s later) recovers
                # and records stale_tok in cmd["kill"] so a reconnecting worker kills any survivor.
                disp.tick()
                key = ("j-pre", j_pre["shards"][0]["shard_id"])
                disp._lost_since[key] = now_ts() - 6.0
                disp.tick()
                j_pre = store1.get_job("j-pre")
                assert j_pre is not None
                self.assertEqual(j_pre["shards"][0]["state"], "ready")
                self.assertIsNone(j_pre["shards"][0]["attempt_host"])
                cmd_after_stale = store1.get_queue_meta("default", worker_cmd_key("mac2"))
                self.assertIn(stale_tok, cmd_after_stale["kill"])
            worker._release_lock()
            disp._release_lock()


if __name__ == "__main__":
    unittest.main()
