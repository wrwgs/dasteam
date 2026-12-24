# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""One cluster in process for the tests (docs/workers.md): a store, its dispatcher and the build
servers on it (in-process `QueueWorker`s with checkouts), ticked together. A test names hosts by
name and states their load through `metrics`; where a shard ran it reads from the events. The
coordinator runs a build server of its own, named `coordinator`, as every machine that runs
shards does: the dispatcher only places."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any, Callable, Iterable
from unittest import mock

from dasteam.config import DasteamConfig, QueueConfig
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import attempt_files
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.scheduler import RunningShardView, WorkerView, host_capacity
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore

TERMINAL = ("done", "failed", "cancelled")
COORDINATOR = "coordinator"  # the coordinator's build server
# A job's commit as submit records it (`source.Snapshot.manifest_source`), for a job given to
# `plan` directly: a worker runs a shard only in a checkout of one.
COMMIT = {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": "/ws"}
GIT_ENV = {"GIT_AUTHOR_NAME": "T", "GIT_AUTHOR_EMAIL": "t@example.com",
           "GIT_COMMITTER_NAME": "T", "GIT_COMMITTER_EMAIL": "t@example.com"}


def git_server_toml(git_root: Path, queue: str = "default", queue_lines: str = "") -> str:
    """The config (TOML) of a machine that submits to the coordinator's git server `git_root`, on
    the coordinator itself (`[machine] remote`, `[queues.<queue>] git_root`), with `queue_lines`
    in the queue's table: a job runs from a commit of its workspace (docs/deployment.md, "Git server and checkouts")."""
    return (f'[machine]\nremote = "{git_root}"\n[queues.{queue}]\ngit_root = "{git_root}"\n'
            + (queue_lines.rstrip("\n") + "\n" if queue_lines else ""))


def git_workspace(ws: Path) -> Path:
    """`ws` made a Git checkout of its files (created when missing), with one commit: submit takes
    the job's commit from it."""
    ws.mkdir(parents=True, exist_ok=True)
    if not (ws / ".git").exists():
        env = {**{k: v for k, v in os.environ.items() if not k.startswith("GIT_")}, **GIT_ENV}
        for args in (("init", "--quiet", "-b", "main"), ("add", "-A"), ("commit", "--quiet", "--allow-empty", "-m", "c1")):
            subprocess.run(
                ["git", "-C", str(ws), "-c", "commit.gpgsign=false",
                 "-c", "maintenance.auto=false", "-c", "gc.auto=0", *args],
                env=env, check=True, capture_output=True)
    return ws


def metrics(*, swap_out_mib_s: float = 0.0, headroom_gib: float = 38.0, busy_pct: float = 5.0,
            cores: int = 8) -> HostMetrics:
    """A host's sample: `cores` cores `busy_pct` busy, 64 GiB with `headroom_gib` of headroom,
    swapping out at `swap_out_mib_s` (8 puts it under backpressure: it starts nothing)."""
    return HostMetrics(
        cores_total=cores, cores_effective=float(cores), cpu_busy_pct=busy_pct, cpu_idle_pct=100.0 - busy_pct,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0, swap_used_gib=0.0,
        swap_out_mib_s=swap_out_mib_s, pressure_level="normal", boot_id="test-boot", is_container=False,
        mem_slab_gib=0.0, mem_headroom_gib=headroom_gib)


BUSY = metrics(swap_out_mib_s=8.0)  # a host that starts nothing


def worker_view(cfg: QueueConfig, name: str = "h", *, cores_effective: float, outside_busy_cores: float = 0.0,
                mem_headroom_gib: float = 0.0, queue_mem_room_gib: float | None = None,
                running: Iterable[RunningShardView] = (), capabilities: Iterable[str] = (),
                allow_exclusive: bool = True, backpressure: str | None = None) -> WorkerView:
    """The dispatcher's view of build server `name` (with checkouts) whose worker measured this
    load, as it publishes it (`host_capacity`), running `running` (views naming it), for `plan`
    without a cluster."""
    running = list(running)
    assert all(r.worker == name for r in running), "a running view names the worker it runs on"
    budget, room = host_capacity(cfg, cores_effective=cores_effective, outside_busy_cores=outside_busy_cores,
                                 mem_headroom_gib=mem_headroom_gib, queue_mem_room_gib=queue_mem_room_gib)
    return WorkerView(name=name, allow_exclusive=allow_exclusive, checkouts=True, cpu_budget=budget,
                      cpu_used=sum(r.counted_cores for r in running), avail_room_gib=room, running=running,
                      backpressure=backpressure, max_starts=cfg.start_limit(queue_mem_room_gib),
                      capabilities=frozenset(capabilities))



def shard_log(store: LocalStore, job: dict[str, Any], sid: str) -> str:
    """The log of shard `sid`'s last attempt of `job` as the coordinator keeps it (delivered by
    its worker, `attempt_files`); "" when none was."""
    row = next(s for s in job["shards"] if s["shard_id"] == sid)
    return attempt_files.log_text(store, job["id"], row) or ""

class Cluster:
    """The dispatcher of `queue_name` on `store`, the coordinator's build server `coordinator`
    (unless `coordinator` is False) and the build servers `add_worker` adds, under `root`. Use as
    a context manager, or call `close`. `lock`: the dispatcher holds its queue's lock, as a
    serving one does (it reads its state back when it takes it)."""

    def __init__(self, store: LocalStore, cfg: DasteamConfig, root: Path, *, queue_name: str = "default",
                 lock: bool = True, coordinator: bool = True, **dispatcher: Any) -> None:
        self.store, self.cfg, self.root, self.queue_name = store, cfg, root, queue_name
        self._dispatcher = dispatcher
        self.disp = Dispatcher(store, cfg, queue_name=queue_name, **dispatcher)
        if lock:
            self.disp._acquire_lock()
        self.coordinator = COORDINATOR
        self.workers: dict[str, QueueWorker] = {}
        self.load: dict[str, HostMetrics] = {}
        if coordinator:
            self.add_worker(self.coordinator, cfg=self.coordinator_config(), qcfg=cfg.queue_config(queue_name))

    def coordinator_config(self) -> DasteamConfig:
        """The config of the coordinator's build server: its machine's, whose git server is the
        coordinator's own (the queue's `git_root`) unless `[machine] remote` names one."""
        if self.cfg.machine.remote:
            return self.cfg
        git_root = self.cfg.queue_config(self.queue_name).git_root
        if not git_root:
            raise AssertionError(f"queue {self.queue_name} has no git_root: the coordinator's build server "
                                 "runs shards in checkouts from the coordinator's git server")
        return dataclasses.replace(self.cfg, machine=dataclasses.replace(self.cfg.machine, remote=git_root))

    def __enter__(self) -> Cluster:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def take_lock(self, stderr: Any = None) -> None:
        """The dispatcher takes its queue's lock and reads its state back, its notes to `stderr`
        (else dropped)."""
        with contextlib.redirect_stderr(stderr if stderr is not None else io.StringIO()):
            self.disp._acquire_lock()

    def restart(self, stderr: Any = None) -> None:
        """The dispatcher restarts: a new one on the same store takes the lock and reads its state
        back, its notes to `stderr` (else dropped); the shards on the build servers run on."""
        self.disp._release_lock()  # its shutdown, lock held or not
        self.disp = Dispatcher(self.store, self.cfg, queue_name=self.queue_name, **self._dispatcher)
        self.take_lock(stderr)

    def add_worker(self, name: str, *, cfg: DasteamConfig | None = None, qcfg: QueueConfig | None = None,
                   **kw: Any) -> QueueWorker:
        """A build server `name` (its home and checkouts under `root/name` unless `kw` names
        them), online after its first tick."""
        kw.setdefault("containment", PosixPgidBackend())
        kw.setdefault("work_home", self.root / name)
        kw.setdefault("checkouts_dir", self.root / name / "checkouts")
        w = QueueWorker(self.store, cfg or self.cfg, name=name, queue_name=self.queue_name,
                        qcfg_override=qcfg or QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5), **kw)
        self.workers[name] = w
        self.load[name] = metrics()
        return w

    def tick(self, **kw: Any) -> dict[str, Any]:
        """One dispatcher tick, then one tick of each build server, each sampled as `load` says;
        the dispatcher's result."""
        got = self.disp.tick(**kw)
        for name, w in self.workers.items():
            with mock.patch.object(w.sampler, "sample", return_value=self.load[name]):
                w.tick()
        return got

    def tick_workers(self) -> None:
        """One tick of each build server alone (it comes online, or publishes its receipts)."""
        for name, w in self.workers.items():
            with mock.patch.object(w.sampler, "sample", return_value=self.load[name]):
                w.tick()

    def run(self, job_ids: str | list[str], timeout_s: float = 60.0,
            until: Callable[[], bool] | None = None, interval_s: float = 0.1) -> list[dict[str, Any]]:
        """Tick every `interval_s`, as a serving dispatcher does, until each job ended (or `until`
        holds); the jobs."""
        ids = [job_ids] if isinstance(job_ids, str) else job_ids
        deadline = time.time() + timeout_s
        while True:
            jobs = [self.store.get_job(j) for j in ids]
            if until() if until is not None else all(j is not None and j["state"] in TERMINAL for j in jobs):
                return [j for j in jobs if j is not None]
            if time.time() > deadline:
                raise AssertionError(f"not ended in {timeout_s:.0f} s: {[(j['id'], j['state']) for j in jobs if j]}")
            self.tick()
            time.sleep(interval_s)

    def events(self, ev: str) -> list[dict[str, Any]]:
        """The dispatcher's events named `ev`, in order."""
        path = self.disp.events.path
        lines = path.read_text().splitlines() if path.exists() else []
        return [d for d in (json.loads(ln) for ln in lines) if d.get("ev") == ev]

    def ran_on(self) -> set[str | None]:
        """The build servers the ended attempts ran on (`end` events)."""
        return {e.get("worker") for e in self.events("end")}

    def close(self) -> None:
        """Wait for every build server's runners (each exits right after its receipt), so none
        outlives the test, then shut every host down."""
        try:
            for p in [p for w in self.workers.values() for p in w._runner_procs]:
                p.wait(timeout=30.0)
        finally:
            for w in self.workers.values():
                if w._gc_thread is not None:
                    w._gc_thread.join(60.0)
                if w._trash_thread is not None:
                    w._trash_thread.join(30.0)
                w._release_lock()  # its shutdown, lock held or not
            if self.disp._source_sweep_thread is not None:  # the git server's sweep and gc
                self.disp._source_sweep_thread.join(60.0)
            self.disp._release_lock()
