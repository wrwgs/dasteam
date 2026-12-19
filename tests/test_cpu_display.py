"""`dasteam top` shows each job's measured CPU in cores, split by host, and a row for the local host;
a shard counts once it has a measured rate. The scheduler's own CPU numbers do not change."""

from __future__ import annotations

import dataclasses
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
from dasteam.platform.containment import PosixPgidBackend, UnitStats
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import QueueWorker, worker_state_key
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect
from dasteam.tui.top import Style, _format_workers_line, _job_worker_tag, fmt_cores, render_frame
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
            self.assertEqual(load_config(home=home).queue_local_name, socket.gethostname().split(".")[0])
            home.mkdir()
            (home / "config.toml").write_text('[queue]\nlocal_name = "presto"\n')
            self.assertEqual(load_config(home=home).queue_local_name, "presto")


class TestFormatting(unittest.TestCase):
    def test_cores(self) -> None:
        self.assertEqual([fmt_cores(c) for c in (0.0, 8.64, 12.0)], ["0.0c", "8.6c", "12.0c"])

    def test_job_on_several_hosts_shows_each_hosts_shards_and_cpu(self) -> None:
        job = {"workers": {"moderato": 50}, "local_running": 47, "local_name": "presto",
               "cpu_by_host": {"presto": 8.6, "moderato": 3.6}}
        self.assertEqual(_job_worker_tag(job, Style(glyphs=True)), "[@moderato×50 3.6c+@presto×47 8.6c] ")
        self.assertEqual(_job_worker_tag(job, Style()), "[@moderatox50 3.6c+@prestox47 8.6c] ")
        # Before the dispatcher names its host, the local part stays `loc` without a figure.
        self.assertEqual(_job_worker_tag({**job, "local_name": None}, Style(glyphs=True)), "[@moderato×50 3.6c+loc×47] ")
        self.assertEqual(_job_worker_tag({"workers": {"moderato": 2}, "cpu_by_host": {"moderato": 1.0}}, Style()), "@moderato ")

    def test_workers_line_marks_exclusive_hosts(self) -> None:
        hosts = [
            {"name": "presto", "local": True, "running": 0, "cpu_meas": 0.0, "cpu_budget": 30.0, "draining": True},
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

    def submit(self, job_id: str, hosts: list[str | None]) -> None:
        shards = [{"id": f"s{i}", "kind": "task", "cmd": ["true"], "cores": 1, "after": []} for i in range(len(hosts))]
        m, _ = validate_manifest({"version": 2, "workspace": str(self.root), "shards": shards},
                                 queue_cfg=self.cfg.queue_config("default"))
        self.store.submit_job(job_id=job_id, queue_name="default", who="Alice", team="default", prio="medium",
                              label=f"label-{job_id}", manifest=m)
        self.store.update_job_state(job_id=job_id, state="running", shards=[
            {"shard_id": f"s{i}", "state": "running", "started_at": time.time(),
             "attempt_host": f"worker:{h}" if h else socket.gethostname()} for i, h in enumerate(hosts)])

    def test_measured_cores_by_host_and_a_local_row(self) -> None:
        self.submit("j-split", [None, None, "moderato"])
        self.submit("j-fresh", [None])
        self.store.set_queue_meta("default", "last_tick", {
            "t": time.time(),
            "job_cpu_by_host": {"j-split": {"moderato": 3.6, "presto": 8.6}, "j-fresh": {"presto": 0.0}},
            "local": {"name": "presto", "running": 3, "cpu_meas": 8.6, "cpu_used": 9.0, "cpu_budget": 30.0,
                      "mem_avail_gib": 40.0, "avail_room_gib": 32.0, "draining": True, "exclusive": False},
            "workers": {"moderato": {"running": 1, "cpu_meas": 3.6, "cpu_used": 1.0, "cpu_budget": 14.0}},
        })
        snap = collect(self.store, self.cfg, _sampler(_metrics(32)))
        split, fresh = snap["jobs"]  # both running and medium: the older first
        self.assertEqual((split["id"], split["cpu_cores"], split["cpu_by_host"]),
                         ("j-split", 12.2, {"presto": 8.6, "moderato": 3.6}))
        self.assertEqual(list(split["cpu_by_host"]), ["presto", "moderato"])  # largest first
        self.assertEqual((fresh["cpu_cores"], fresh["local_name"]), (0.0, "presto"))
        self.assertNotIn("cpu_pct", split)
        self.assertEqual([(w["name"], w["local"]) for w in snap["queue"]["workers"]],
                         [("presto", True), ("moderato", False)])

        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((160, 40))):
            frame = render_frame(self.store, self.cfg, _sampler(_metrics(32)), style=Style(glyphs=True))
        lines = frame.splitlines()
        self.assertIn("  workers: @presto◇ 3r 8.6/30.0c 40.0G(32G) | @moderato 1r 3.6/14.0c", lines)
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
        self.cfg.queue_local_name = "presto"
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

    def finish(self, worker: QueueWorker | None = None) -> None:
        """Wait for the runners of the cancelled shards to end, the worker's too: a runner writes
        its receipt in this test's directory, which `tearDown` removes."""
        for proc in [*self.disp._runner_procs, *(worker._runner_procs if worker is not None else [])]:
            proc.wait(timeout=20)
        self.disp._reap_runners()


class TestLocalShardCpu(_QueueCase):
    def setUp(self) -> None:
        super().setUp()
        self.cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="q", containment=PosixPgidBackend())
        self.disp.sampler = _sampler(_metrics(32))

    def test_a_shard_counts_once_measured_and_scheduling_keeps_its_expectation(self) -> None:
        self.submit("j", cores=4)
        clock = [time.time()]
        cpu = [0.0]
        real_stats = self.disp.containment.unit_stats

        def stats(unit: dict[str, Any], *, pid: int | None = None, pgid: int | None = None) -> UnitStats:
            st = real_stats(unit, pid=pid, pgid=pgid)
            return UnitStats(pids=st.pids, mem_gib=st.mem_gib, cpu_s=cpu[0], alive=st.alive)

        key = ("j", "s")
        self.disp._acquire_lock()
        try:
            with mock.patch("dasteam.queue.dispatcher.now_ts", side_effect=lambda: clock[0]), \
                    mock.patch.object(self.disp.containment, "unit_stats", side_effect=stats):
                for _ in range(100):  # until the dispatcher first sees the shard live
                    tick = self.tick()
                    if key in self.disp._live_cpu_prev:
                        break
                    time.sleep(0.05)
                # Seen once: no rate yet. Scheduling counts the expected 4 cores; the display nothing.
                self.assertEqual(self.disp._live_cpu_ema[key], 4.0)
                self.assertEqual(tick["job_cpu_by_host"], {"j": {"presto": 0.0}})
                self.assertEqual((tick["local"]["cpu_meas"], tick["local"]["cpu_used"], tick["cpu_used"]), (0.0, 4.0, 4.0))
                [job] = collect(self.store, self.cfg, self.disp.sampler, queue_name="q")["jobs"]
                self.assertEqual((job["cpu_cores"], job["cpu_by_host"]), (0.0, {"presto": 0.0}))

                # 10 CPU seconds over 5 s: 2 cores measured; the scheduling EMA still blends in its seed.
                clock[0] += 5.0
                cpu[0] = 10.0
                tick = self.tick()
                self.assertAlmostEqual(self.disp._live_cpu_ema[key], 3.0)
                self.assertEqual(tick["job_cpu_by_host"], {"j": {"presto": 2.0}})
                self.assertEqual((tick["local"]["cpu_meas"], tick["cpu_used"]), (2.0, 4.0))  # in its ramp
                self.assertEqual((tick["local"]["running"], tick["local"]["name"]), (1, "presto"))
                [job] = collect(self.store, self.cfg, self.disp.sampler, queue_name="q")["jobs"]
                self.assertEqual(job["cpu_cores"], 2.0)
            self.cancel("j")
            self.finish()
        finally:
            self.disp._release_lock()

    def test_local_row_marks_a_drain_for_an_exclusive_job_and_its_hold(self) -> None:
        self.cfg.machine = dataclasses.replace(self.cfg.machine, exclusive=True)  # this host takes exclusive shards
        self.submit("busy")
        self.disp._acquire_lock()
        try:
            for _ in range(100):
                tick = self.tick()
                if ("busy", "s") in self.disp._live_cpu_prev:
                    break
                time.sleep(0.05)
            self.submit("excl", pools={"exclusive": 1})
            tick = self.tick()
            self.assertEqual((tick["local"]["draining"], tick["local"]["exclusive"]), (True, False))
            frame = render_frame(self.store, self.cfg, self.disp.sampler, queue_name="q", style=Style(glyphs=True))
            self.assertIn("  workers: @presto◇ 1r ", frame)
            self.assertIn("  workers: @presto [drain] 1r ",
                          render_frame(self.store, self.cfg, self.disp.sampler, queue_name="q", style=Style()))

            self.cancel("busy")
            for _ in range(20):  # the emptied host starts the exclusive shard
                tick = self.tick()
                if tick["local"]["exclusive"]:
                    break
                time.sleep(0.05)
            self.assertEqual((tick["local"]["draining"], tick["local"]["exclusive"]), (False, True))
            frame = render_frame(self.store, self.cfg, self.disp.sampler, queue_name="q", style=Style(glyphs=True))
            self.assertIn("  workers: @presto◆ 1r ", frame)
            self.cancel("excl")
            self.finish()
        finally:
            self.disp._release_lock()


class TestRemoteShardCpu(_QueueCase):
    def setUp(self) -> None:
        super().setUp()
        # No memory room on the dispatcher's host: the shard runs on the worker.
        self.cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=1.0, mem_kill_gib=0.0)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="q", containment=PosixPgidBackend())
        self.disp.sampler = _sampler(_metrics(8, avail_gib=0.5))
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
            self.assertEqual(tick["local"]["running"], 0)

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
        # The machine cards' data from a real dispatcher and worker: each host's CPU limit and swap
        # (the local host's from the dispatcher's tick, the worker's from its heartbeat), the
        # heartbeat's time, and the job running on the worker with its memory there.
        self.worker.tick()
        self.submit("j")
        self.disp._acquire_lock()
        try:
            self.disp.tick()  # dispatches the shard to the worker
            self.worker.tick()  # starts it
            tick = self.tick()
            self.assertEqual((tick["local"]["cores_effective"], tick["local"]["swap_out_mib_s"]), (8.0, 0.0))
            presto, moderato = collect(self.store, self.cfg, self.disp.sampler, queue_name="q")["queue"]["workers"]
            self.assertEqual((presto["name"], presto["online"], presto["seen_t"], presto["cores_effective"], presto["jobs"]),
                             ("presto", True, tick["t"], 8.0, []))
            self.assertEqual((moderato["name"], moderato["online"], moderato["host"], moderato["cores_effective"],
                              moderato["swap_out_mib_s"]), ("moderato", True, socket.gethostname(), 16.0, 0.0))
            [unit] = self.units().values()
            self.assertEqual(moderato["jobs"], [{"id": "j", "label": "j", "shards": 1, "cores": 0.0, "mem_gib": unit["mem_gib"]}])
            self.cancel("j", worker=self.worker)
            self.finish(self.worker)
        finally:
            self.disp._release_lock()


if __name__ == "__main__":
    unittest.main()
