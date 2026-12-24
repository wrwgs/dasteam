# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam top` shows each job's measured CPU in cores, split by host, and a row for each worker;
a shard counts once it has a measured rate. The scheduler's own CPU numbers do not change."""

from __future__ import annotations

import contextlib
import io
import os
import socket
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import QueueWorker, worker_state_key
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect
from dasteam.tui.top import Style, _format_workers_line, _job_worker_tag, fmt_cores, render_frame
from dasteam.util import host_name
from cluster import Cluster, metrics
from test_git_source import submit_commit, worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

SLEEP = [sys.executable, "-c", "import time; time.sleep(60)"]


def _metrics(cores: int, busy_pct: float = 0.0, avail_gib: float = 48.0) -> HostMetrics:
    return HostMetrics(cores, float(cores), busy_pct, 100.0 - busy_pct, 0, 64.0, avail_gib, 16.0, 0.0, 0.0, 0.0,
                       "normal", "b1", False)


def _sampler(m: HostMetrics) -> Any:
    return SimpleNamespace(sample=lambda interval_s=0.0: m)


class TestLocalName(unittest.TestCase):
    def test_defaults_to_the_short_host_name_and_is_configurable(self) -> None:
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(os.environ, {"XDG_CONFIG_HOME": td}):
            home = Path(td) / "home"
            self.assertEqual(load_config(home=home).machine.name, socket.gethostname().split(".")[0])
            home.mkdir()
            (home / "config.toml").write_text('[queue]\nlocal_name = "presto"\n')
            self.assertEqual(load_config(home=home).machine.name, "presto")


class TestFormatting(unittest.TestCase):
    def test_cores(self) -> None:
        self.assertEqual([fmt_cores(c) for c in (0.0, 8.64, 12.0)], ["0.0c", "8.6c", "12.0c"])

    def test_job_on_several_hosts_shows_each_hosts_shards_and_cpu(self) -> None:
        job = {"workers": {"moderato": 50, "presto": 47}, "cpu_by_host": {"presto": 8.6, "moderato": 3.6}}
        self.assertEqual(_job_worker_tag(job, Style(glyphs=True)), "[@moderato×50 3.6c+@presto×47 8.6c] ")
        self.assertEqual(_job_worker_tag(job, Style()), "[@moderatox50 3.6c+@prestox47 8.6c] ")
        self.assertEqual(_job_worker_tag({"workers": {"moderato": 2}, "cpu_by_host": {"moderato": 1.0}}, Style()), "@moderato ")

    def test_workers_line_marks_exclusive_hosts(self) -> None:
        hosts = [
            {"name": "presto", "running": 0, "cpu_meas": 0.0, "cpu_budget": 30.0, "draining": True},
            {"name": "moderato", "running": 9, "cpu_meas": 4.2, "cpu_budget": 14.0, "exclusive": True},
            {"name": "lento", "running": 1, "cpu_budget": 4.0},  # an older dispatcher: no measured CPU
        ]
        self.assertEqual(_format_workers_line(hosts, Style(glyphs=True)),
                         "  workers: @presto◇ 0r 0.0/30.0c | @moderato◆ 9r 4.2/14.0c | @lento 1r –/4.0c")
        self.assertEqual(_format_workers_line(hosts, Style()),
                         "  workers: @presto [drain] 0r 0.0/30.0c | @moderato [excl] 9r 4.2/14.0c | @lento 1r -/4.0c")


class TestSnapshot(unittest.TestCase):
    """A synthetic dispatcher tick: the snapshot and the terminal take what it measured."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def submit(self, job_id: str, hosts: list[str]) -> None:
        shards = [{"id": f"s{i}", "kind": "task", "cmd": ["true"], "cores": 1, "after": []} for i in range(len(hosts))]
        m, _ = validate_manifest({"version": 2, "workspace": str(self.root), "shards": shards},
                                 queue_cfg=self.cfg.queue_config("default"))
        self.store.submit_job(job_id=job_id, queue_name="default", who="Alice", team="default", prio="medium",
                              label=f"label-{job_id}", manifest=m)
        self.store.update_job_state(job_id=job_id, state="running", shards=[
            {"shard_id": f"s{i}", "state": "running", "started_at": time.time(),
             "attempt_host": f"worker:{h}"} for i, h in enumerate(hosts)])

    def test_measured_cores_by_host_and_a_row_per_worker(self) -> None:
        self.submit("j-split", ["presto", "presto", "moderato"])
        self.submit("j-fresh", ["presto"])
        self.store.set_queue_meta("default", "last_tick", {
            "t": time.time(),
            "job_cpu_by_host": {"j-split": {"moderato": 3.6, "presto": 8.6}, "j-fresh": {"presto": 0.0}},
            "workers": {"presto": {"running": 3, "cpu_meas": 8.6, "cpu_used": 9.0, "cpu_budget": 30.0,
                                   "mem_avail_gib": 40.0, "avail_room_gib": 32.0, "draining": True, "exclusive": False},
                        "moderato": {"running": 1, "cpu_meas": 3.6, "cpu_used": 1.0, "cpu_budget": 14.0}},
        })
        snap = collect(self.store, self.cfg, _sampler(_metrics(32)))
        split, fresh = snap["jobs"]  # both running and medium: the older first
        self.assertEqual((split["id"], split["cpu_cores"], split["cpu_by_host"]),
                         ("j-split", 12.2, {"presto": 8.6, "moderato": 3.6}))
        self.assertEqual(list(split["cpu_by_host"]), ["presto", "moderato"])  # largest first
        self.assertEqual((fresh["cpu_cores"], fresh["workers"]), (0.0, {"presto": 1}))
        self.assertNotIn("cpu_pct", split)
        self.assertEqual([w["name"] for w in snap["queue"]["workers"]], ["moderato", "presto"])

        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((160, 40))):
            frame = render_frame(self.store, self.cfg, _sampler(_metrics(32)), style=Style(glyphs=True))
        lines = frame.splitlines()
        self.assertIn("  workers: @moderato 1r 3.6/14.0c | @presto◇ 3r 8.6/30.0c 40.0G(32G)", lines)
        [row] = [ln for ln in lines if ln.endswith("label-j-split")]
        self.assertTrue(row.startswith("  12.2c · r3 s0/3 "), row)
        self.assertIn(" [@moderato 3.6c+@presto×2 8.6c] label-j-split", row)
        [row] = [ln for ln in lines if ln.endswith("label-j-fresh")]
        self.assertTrue(row.startswith("   0.0c · r1 s0/1 "), row)


class _QueueCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.cfg.machine.name = "presto"
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.git_root = self.root / "git"
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def submit(self, job_id: str, cores: int = 1, **spec: Any) -> None:
        shard = {"id": "s", "kind": "task", "cmd": SLEEP, "cores": cores, "no_writes": True, "after": [], **spec}
        m, _ = validate_manifest({"version": 2, "workspace": str(self.ws), "shards": [shard]},
                                 queue_cfg=self.cfg.queue_config("q"))
        submit_commit(self.store, self.git_root, m, job_id=job_id, queue_name="q", who="Alice", team="default",
                      prio="medium", label=job_id)

    def tick(self) -> dict[str, Any]:
        self.disp.tick()
        return self.store.get_queue_meta("q", "last_tick")

    def cancel(self, *job_ids: str, worker: QueueWorker | None = None) -> None:
        for jid in job_ids:
            self.store.request_cancel(jid)
        for _ in range(50):
            self.disp.tick()
            if worker is not None:
                worker.tick()
            if all(self.store.get_job(j)["state"] == "cancelled" for j in job_ids) and not (worker and worker._units):
                break
            time.sleep(0.05)

    def finish(self, worker: QueueWorker) -> None:
        """Wait for the worker's runners of the cancelled shards to end: a runner writes its
        receipt in this test's directory, which `tearDown` removes."""
        for proc in worker._runner_procs:
            proc.wait(timeout=20)


class TestRemoteShardCpu(_QueueCase):
    def setUp(self) -> None:
        super().setUp()
        # No memory room on the dispatcher's host: the shard runs on the worker.
        self.cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=1.0, mem_kill_gib=0.0)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="q")
        self.sampler = _sampler(_metrics(8, avail_gib=0.5))
        self.worker = QueueWorker(self.store, worker_config(self.cfg, self.git_root), name="moderato", queue_name="q", qcfg_override=QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0),
                                  containment=PosixPgidBackend(), work_home=self.root / "w", checkouts_dir=self.root / "w" / "checkouts")
        self.worker.sampler = _sampler(_metrics(16))

    def units(self) -> dict[str, dict[str, Any]]:
        return (self.store.get_queue_meta("q", worker_state_key("moderato")) or {}).get("units") or {}

    def test_worker_reports_measured_cpu_apart_from_its_seeded_ema(self) -> None:
        self.worker.tick()
        self.submit("j")
        self.disp._acquire_lock()
        try:
            self.disp.tick()  # dispatches the shard to the worker
            self.worker.tick()  # starts it
            [unit] = self.units().values()
            self.assertEqual(unit["ema_cores"], 1.0)  # seeded from the declared cores
            self.assertNotIn("meas_cores", unit)
            tick = self.tick()
            self.assertEqual(tick["job_cpu_by_host"], {"j": {"moderato": 0.0}})
            self.assertEqual((tick["workers"]["moderato"]["cpu_meas"], tick["workers"]["moderato"]["cpu_used"]), (0.0, 1.0))

            for _ in range(100):  # until the worker has measured its live unit
                time.sleep(0.05)
                self.worker.tick()
                [unit] = self.units().values()
                if unit["alive"] and "meas_cores" in unit:
                    break
            self.assertIn("meas_cores", unit)
            tick = self.tick()
            self.assertEqual(tick["job_cpu_by_host"], {"j": {"moderato": unit["meas_cores"]}})
            self.assertEqual(tick["workers"]["moderato"]["cpu_used"], 1.0)  # scheduling: its expectation in the ramp

            # An older worker reports no measured rate: it shows nothing, not its seeded EMA.
            state = self.store.get_queue_meta("q", worker_state_key("moderato"))
            for u in state["units"].values():
                u.pop("meas_cores", None)
            self.store.set_queue_meta("q", worker_state_key("moderato"), state)
            tick = self.tick()
            self.assertEqual(tick["job_cpu_by_host"], {"j": {"moderato": 0.0}})
            self.assertEqual(tick["workers"]["moderato"]["cpu_used"], 1.0)
            self.cancel("j", worker=self.worker)
            self.finish(self.worker)
            # The worker's runner writes its receipt in this test's directory: it has ended too.
            self.assertEqual([p.poll() is None for p in self.worker._runner_procs], [False])
        finally:
            self.disp._release_lock()

    def test_machine_cards_from_a_real_tick(self) -> None:
        # The machine cards' data from a real dispatcher and worker: the worker's CPU limit, swap
        # and host from its heartbeat, and the job running on it with its memory there.
        self.worker.tick()
        self.submit("j")
        self.disp._acquire_lock()
        try:
            self.disp.tick()  # dispatches the shard to the worker
            self.worker.tick()  # starts it
            self.tick()
            [moderato] = collect(self.store, self.cfg, self.sampler, queue_name="q")["queue"]["workers"]
            self.assertEqual((moderato["name"], moderato["online"], moderato["host"], moderato["cores_effective"],
                              moderato["swap_out_mib_s"]), ("moderato", True, host_name(), 16.0, 0.0))
            [unit] = self.units().values()
            self.assertEqual(moderato["jobs"], [{"id": "j", "label": "j", "shards": 1, "cores": 0.0, "mem_gib": unit["mem_gib"]}])
            self.cancel("j", worker=self.worker)
            self.finish(self.worker)
        finally:
            self.disp._release_lock()


class TestStatusHeader(unittest.TestCase):
    def test_the_header_counts_the_workers_capacity_and_no_host_of_the_dispatchers(self) -> None:
        # The coordinator's worker (8 cores) and m2 (16 cores); the dispatcher's own machine runs
        # no shard, so `queue list` shows the cores and memory of the workers together.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(os.path.realpath(tmp))
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(root / "git"))
            store = LocalStore(cfg)
            try:
                with Cluster(store, cfg, root, lock=False) as c:
                    c.add_worker("m2", cfg=c.coordinator_config())
                    c.load["m2"] = metrics(cores=16)
                    c.tick_workers()
                    c.tick()
                    states = [store.get_queue_meta("default", worker_state_key(n)) for n in (c.coordinator, "m2")]
                    budget = sum(float(st["cpu_budget"]) for st in states)
                    avail = sum(float(st["mem_avail_gib"]) for st in states)
                    out = io.StringIO()
                    with contextlib.redirect_stdout(out):
                        self.assertEqual(cli.run_cli(["--home", str(root / "home"), "list"]), 0)
                header = out.getvalue().splitlines()[0]
                self.assertGreater(budget, 0.0)
                self.assertIn(f"| cpu 0.0/{budget:.1f} | mem {avail:.1f}G avail | workers=2", header)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
