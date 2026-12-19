"""One cluster in process for the tests (docs/machines.md): a store, its dispatcher and the build
servers on it (in-process `QueueWorker`s with checkouts), ticked together. A test names hosts by
name and states their load through `metrics`; where a shard ran it reads from the events. The
dispatcher's host is `coordinator`: until it runs a worker of its own, the dispatcher runs its
shards itself, and the fixture waits for their receipts before each tick."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any, Callable
from unittest import mock

from dasteam.config import DasteamConfig, QueueConfig
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.scheduler import LOCAL_HOST
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore

TERMINAL = ("done", "failed", "cancelled")
GIT_ENV = {"GIT_AUTHOR_NAME": "T", "GIT_AUTHOR_EMAIL": "t@example.com",
           "GIT_COMMITTER_NAME": "T", "GIT_COMMITTER_EMAIL": "t@example.com"}


def git_server_toml(git_root: Path, queue: str = "default", queue_lines: str = "") -> str:
    """The config (TOML) of a machine that submits to the coordinator's git server `git_root`, on
    the coordinator itself (`[machine] remote`, `[queues.<queue>] git_root`), with `queue_lines`
    in the queue's table: a job runs from a commit of its workspace (docs/machines.md)."""
    return (f'[machine]\nremote = "{git_root}"\n[queues.{queue}]\ngit_root = "{git_root}"\n'
            + (queue_lines.rstrip("\n") + "\n" if queue_lines else ""))


def git_workspace(ws: Path) -> Path:
    """`ws` made a Git checkout of its files (created when missing), with one commit: submit takes
    the job's commit from it."""
    ws.mkdir(parents=True, exist_ok=True)
    if not (ws / ".git").exists():
        env = {**{k: v for k, v in os.environ.items() if not k.startswith("GIT_")}, **GIT_ENV}
        for args in (("init", "--quiet", "-b", "main"), ("add", "-A"), ("commit", "--quiet", "--allow-empty", "-m", "c1")):
            subprocess.run(["git", "-C", str(ws), *args], env=env, check=True, capture_output=True)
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


class Cluster:
    """The dispatcher of `queue_name` on `store` and the build servers `add_worker` adds, under
    `root`. Use as a context manager, or call `close`. `lock`: the dispatcher holds its queue's
    lock, as a serving one does (it reads its state back when it takes it)."""

    def __init__(self, store: LocalStore, cfg: DasteamConfig, root: Path, *, queue_name: str = "default",
                 lock: bool = True, **dispatcher: Any) -> None:
        self.store, self.cfg, self.root, self.queue_name = store, cfg, root, queue_name
        dispatcher.setdefault("containment", PosixPgidBackend())
        self._dispatcher = dispatcher
        self.disp = Dispatcher(store, cfg, queue_name=queue_name, **dispatcher)
        if lock:
            self.disp._acquire_lock()
        self._outlived: list[Any] = []  # runners of dispatchers before a restart
        self.coordinator = LOCAL_HOST
        self.workers: dict[str, QueueWorker] = {}
        self.load: dict[str, HostMetrics] = {self.coordinator: metrics()}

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
        back, its notes to `stderr` (else dropped); the old one's runners outlive it, and `close`
        waits for them."""
        self._outlived += list(self.disp._runner_procs)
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
        """One dispatcher tick, then one tick of each build server, each host sampled as `load`
        says; the dispatcher's result."""
        with mock.patch.object(self.disp.sampler, "sample", return_value=self.load[self.coordinator]):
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

    def settled(self, job_id: str) -> bool:
        """Whether every attempt of the job running on the dispatcher's host has its receipt."""
        job = self.store.get_job(job_id)
        assert job is not None
        return all(self.disp._attempt_paths(job_id, s["shard_id"], int(s["attempts"]))[2].is_file()
                   for s in job["shards"]
                   if s["state"] == "running" and not str(s.get("attempt_host") or "").startswith(REMOTE_HOST_PREFIX))

    def settle(self, job_id: str, timeout_s: float = 30.0) -> None:
        deadline = time.time() + timeout_s
        while not self.settled(job_id):
            if time.time() > deadline:
                raise AssertionError(f"a shard of {job_id} on the dispatcher's host did not end")
            time.sleep(0.02)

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
        """The hosts the ended attempts ran on (`end` events: a build server's name, None for the
        dispatcher's host)."""
        return {e.get("worker") for e in self.events("end")}

    def close(self) -> None:
        """Wait for every runner (each exits right after its receipt), so none outlives the test,
        then shut every host down."""
        try:
            for p in [*self._outlived, *self.disp._runner_procs, *(p for w in self.workers.values() for p in w._runner_procs)]:
                p.wait(timeout=30.0)
            self.disp._reap_runners()
        finally:
            for w in self.workers.values():
                if w._trash_thread is not None:
                    w._trash_thread.join(30.0)
                w._release_lock()  # its shutdown, lock held or not
            if self.disp._source_sweep_thread is not None:  # the git server's sweep and gc
                self.disp._source_sweep_thread.join(60.0)
            self.disp._release_lock()
