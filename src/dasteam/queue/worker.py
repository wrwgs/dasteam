# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Headless remote queue worker (`queue worker`) for multi-host execution.

Connects to the authoritative dispatcher's store (typically over `DASTEAM_URL` HTTP/SSE
against `dasteam daemon`), publishes local host + cgroup capacity & running-unit telemetry
to `worker:<name>:state`, and executes declarative `run` / `kill` / `ack_receipts` /
`ack_limits` / `ack_services` instructions from `worker:<name>:cmd`. It starts and keeps the
shared services of its machine's config (`services.py`).

The dispatcher remains the single scheduler and SQLite writer; workers never mutate
job/shard tables directly.
"""

from __future__ import annotations

import json
import os
import re
import selectors
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from ..config import DasteamConfig, QueueConfig
from ..fans.client import FanLink, duties
from ..platform import singleton
from ..platform.keepawake import KeepAwake
from ..platform.containment import ContainmentBackend, backend_for_unit, select_containment_backend
from ..platform.metrics import (DiskSpace, HostSampler, boot_id, cpu_seconds_readable, machine_metric_fields,
                                mapped_file_sample, platform_id, process_table, shared_host_cores)
from ..platform.process import started as process_started
from ..platform.thermal import ThermalHistory
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, UsageError, atomic_write_text, code_commit, host_name, now_ts
from . import archive, archive_link, attempt_files, cache_prune, checkouts, gittree, source
from .bell import Bell, dispatcher_bell, ring, worker_bell
from .capabilities import Prober
from .queue_cpu import OutsideLoad, QueueCpuMeter
from .runner import secret_env
from .services import MachineServices
from .speed import SpeedProbe
from .scheduler import (MEMORY_KILL_EXIT, host_capacity, memory_short, reclaim_admission_backpressure,
                        reclaim_thrashing, ReclaimStreak, ThrottleSignal)

WORKER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
WORKER_STALE_S = 30.0
MAX_LOG_TAIL_BYTES = 16384
# How often the worker runs git's garbage collection of its checkout mirrors (`_collect_host_volume`).
GC_EVERY_S = 3600.0
# How long a stopping worker waits for that collection, and for the removal of old trees.
BACKGROUND_JOIN_S = 30.0


def _mapped_by_tree(units: dict[str, dict[str, Any]]) -> dict[str, float | None]:
    """Largest per-process mapped sample per tree; unknown stays unknown."""
    out: dict[str, float | None] = {}
    for tok, item in units.items():
        tree = item.get("tree_v1") or f"unknown:{tok}"
        value = item.get("mapped_v1_gib")
        if tree not in out:
            out[tree] = value
        elif value is None or out[tree] is None:
            out[tree] = None
        else:
            out[tree] = max(out[tree], value)
    return out


def validate_worker_name(name: str) -> str:
    clean = (name or "").strip()
    if not clean or not WORKER_NAME_RE.match(clean):
        raise UsageError(f"invalid worker name {name!r}: use 1-64 chars of [A-Za-z0-9._-]")
    return clean


# The directory of a worker's build archives, under its checkouts directory (`archive`).
ARCHIVES = ".archives"
ARCHIVE_EVICT_EVERY_S = 60.0


def worker_state_key(name: str) -> str:
    return f"worker:{name}:state"


def worker_cmd_key(name: str) -> str:
    return f"worker:{name}:cmd"


def worker_receipt_key(name: str) -> str:
    """The small post-state-write event that tells the dispatcher new receipts are durable."""
    return f"worker:{name}:receipt"


def _read_log_tail(path: Path, max_bytes: int = MAX_LOG_TAIL_BYTES) -> str:
    if not path.is_file():
        return ""
    try:
        size = path.stat().st_size
        with path.open("rb") as fh:
            if size > max_bytes:
                fh.seek(size - max_bytes)
            raw = fh.read(max_bytes)
        return raw.decode("utf-8", errors="replace")
    except OSError:
        return ""


def runner_runs(pid: Any, started: Any) -> bool:
    """Whether the runner a claim names (`runner_pid`, `runner_started`) still runs: its pid is a
    live process that started when the runner did, not a later one the pid was given to. A claim
    without them (being written, or from an older runner) names none."""
    return isinstance(pid, int) and pid > 0 and isinstance(started, str) and process_started(pid) == started


def note_time(rec: dict[str, Any], key: str, t: float) -> None:
    """Add `key` at `t` to a receipt's `times` (`docs/queue.md`, "Attempt times")."""
    times = rec.get("times")
    if not isinstance(times, dict):
        times = rec["times"] = {}
    times[key] = round(t, 3)


class QueueWorker:
    """Remote shard execution daemon driven by a dispatcher's `worker:<name>:cmd` state."""

    def __init__(
        self,
        store: LocalStore | RemoteStore,
        config: DasteamConfig,
        *,
        name: str | None = None,
        queue_name: str = "default",
        qcfg_override: QueueConfig | None = None,
        containment: ContainmentBackend | None = None,
        work_home: Path | None = None,
        stop_shards_on_exit: bool = False,
        checkouts_dir: str | Path | None = None,
        cache_dirs: list[str] | None = None,
        cache_cap_gib: float | None = None,
        host_cgroups: bool = False,
        checkout_limit: int | None = None,
    ) -> None:
        """Host cgroup ownership: `[local] host_cgroups` from home or `queue worker --host-cgroups`.
        Worker-local overrides come from `[queues.<queue>.worker]`, with each CLI flag taking
        precedence individually. A worker needs that table's `checkouts` directory, whether given
        as `checkouts` or `--checkouts`, and `[machine] remote`, because every shard runs in a
        checkout of its job's commit. `--checkout-limit` bounds ready checkouts, not queue admission.
        """
        self.store = store
        self.config = config
        self.queue_name = queue_name
        self.qcfg: QueueConfig = qcfg_override or config.queue_config(queue_name)
        worker_cfg = self.qcfg.worker
        if name is None:
            name = worker_cfg.name
        if checkouts_dir is None:
            checkouts_dir = worker_cfg.checkouts
        if cache_dirs is None:
            cache_dirs = worker_cfg.cache_dirs
        if cache_cap_gib is None:
            cache_cap_gib = worker_cfg.cache_cap
        if checkout_limit is None:
            checkout_limit = worker_cfg.checkout_limit
        self.name = validate_worker_name(name or config.machine.name)
        if not cpu_seconds_readable():  # every shard's CPU would read 0: placement and history would learn it
            raise UsageError("queue worker: this host gives no process CPU time without psutil (macOS): "
                             "install it (dasteam's `metrics` extra, `pip install psutil`)")
        self.platform = platform_id()  # published: archives come only from workers of the same
        self.containment = containment or select_containment_backend(
            prefer_cgroup=host_cgroups or config.local.host_cgroups,
            queue=f"{queue_name}-w-{self.name}",
            mem_limit_gib=self.qcfg.mem_limit_gib,
            mem_high_margin_gib=self.qcfg.mem_cgroup_reserve_gib,
            cpu_limit_cores=self.qcfg.cpu_limit_cores,
        )
        # The shared services of this machine's config (`services.py`): this worker starts and
        # keeps them, and no shard owns them.
        self.services = MachineServices(self.qcfg)
        self.containment.shared_services = self.services.process_names()
        self.work_home = (work_home or config.home).expanduser()
        self.attempts_dir = self.work_home / "worker-attempts" / queue_name / self.name
        self.attempts_dir.mkdir(parents=True, exist_ok=True)
        self.stop_shards_on_exit = stop_shards_on_exit
        # Checkout pools (`checkouts`): every shard runs in a checkout of its job's commit, fetched
        # from the git server of this machine's config (`[machine] remote`); at most
        # `checkout_limit` ready ones are kept.
        remote = config.machine.remote
        if not checkouts_dir or not remote:
            raise UsageError("a worker runs every shard in a checkout of its job's commit: it needs --checkouts DIR "
                             "and the git server of its machine's config ([machine] remote)")
        if checkout_limit is not None and checkout_limit < 0:
            raise UsageError("--checkout-limit takes a count of 0 or more")
        self.checkouts_dir = Path(os.path.abspath(os.path.expanduser(str(checkouts_dir))))
        self.checkouts_dir.mkdir(parents=True, exist_ok=True)
        kept = self.qcfg.checkout_limit if checkout_limit is None else checkout_limit
        self.checkouts = checkouts.CheckoutPool(self.checkouts_dir, remote, kept, token=config.daemon_token)
        # The build archives this server packs, kept on its own disk and fetched from it by other
        # servers over ssh (`archive`); evicted here under `archive_cache_gib`, never one the
        # dispatcher lists as in use (`archives_in_use` of its command).
        self.archive_dir = self.checkouts_dir / ARCHIVES
        archive_link.publish(self.archive_dir, config.machine.archive_tcp, config.machine.archive_tcp_bind)
        self._archives_evicted_at = 0.0
        # `cache_dirs`: this host's Lake caches, pruned under `cache_cap_gib` (`cache_prune`).
        self.cache_dirs = [str(d) for d in (cache_dirs or [])]
        cache_cap_gib = cache_prune.DEFAULT_CAP_GIB if cache_cap_gib is None else cache_cap_gib
        if not 0 <= cache_cap_gib < float("inf"):
            raise UsageError("--cache-cap must be a nonnegative number of GiB")
        self._last_prune: list[dict[str, Any]] = []
        self.cache_pruner = cache_prune.CachePruner(
            self.cache_dirs, int(cache_cap_gib * cache_prune.GIB),
            log_path=config.logs_dir / f"lake-cache-prune-{self.name}.log",
            name=f"queue worker {self.name}") if self.cache_dirs else None
        self._gc_thread: threading.Thread | None = None
        self._gc_at = 0.0
        self._trash_thread: threading.Thread | None = None

        self.sampler = HostSampler()
        self.thermal = self._load_thermal_history()
        self.fans = FanLink(log=lambda text: print(f"queue worker {self.name}: fans: {text}", file=sys.stderr, flush=True))
        self._lock_fh: Any = None
        self._runner_procs: dict[subprocess.Popen[Any], int | None] = {}
        # token -> its runner, for a unit this worker started: the attempt runs while it does, since
        # the runner exits only after writing the receipt (its unit's processes may end before that).
        self._runner_of: dict[str, subprocess.Popen[Any]] = {}
        # token -> runtime metadata
        self._units: dict[str, dict[str, Any]] = {}
        # token -> unacknowledged receipt dict
        self._receipts: dict[str, dict[str, Any]] = {}
        # the receipts a state write carried: the first such write is their `worker_publish_at`
        self._receipts_published: set[str] = set()
        self._last_state: dict[str, Any] | None = None  # as last published (`_beat`)
        # The receipt tokens whose post-state-write arrival notification succeeded. A failed
        # notification is retried without changing the first-publish timestamps.
        self._receipts_notified: set[str] = set()
        # token -> attempt control files to clean up once dispatcher acks the receipt
        self._receipt_files: dict[str, list[Path]] = {}
        # tokens we already handled (killed or acked) so stale cmd entries never re-launch
        self._done_tokens: set[str] = set()
        self._dead_since: dict[str, float] = {}
        self._cpu_prev: dict[str, tuple[float, float, dict[int, float] | None]] = {}
        self._cpu_ema: dict[str, float] = {}
        # Each unit's measured CPU rate (an EMA of its CPU deltas, absent until it has one), for
        # display only: unlike `_cpu_ema` it is never seeded from the declared cores.
        self._cpu_meas: dict[str, float] = {}
        # CPU seconds each unit has used so far, summed from the per-heartbeat deltas (so a
        # process that exited keeps counting); published as `cpu_used_s`.
        self._cpu_used: dict[str, float] = {}
        self._prev_psi_full_total: float | None = None
        self._last_psi_evict_t: float = 0.0
        self._prev_throttled: tuple[float, float] | None = None
        self._prev_reclaim: tuple[float, dict[str, int]] | None = None
        self._cg_thrash_streak = 0
        self._reclaim_streak = ReclaimStreak()
        self._throttle = ThrottleSignal()
        self._last_thrash_evict_t: float = 0.0
        self._protected_prev: tuple[float, float] | None = None
        self._queue_cpu = QueueCpuMeter(self.containment.queue_cpu_s)
        self._outside_load = OutsideLoad()  # for `dynamic_cores`
        # Limits of this worker's queue cgroup it restored, by id, until the dispatcher, which logs
        # them as events, acknowledges them (`ack_limits`); ids are unique across restarts.
        self._limits_restored: dict[str, dict[str, str]] = {}
        self._limits_run = uuid.uuid4().hex[:8]
        self._limits_n = 0
        self._stop = False
        self._wake = threading.Event()
        # `serve` selects the read end with the runners' exit pipes. The pair lives for the
        # process lifetime: the daemon SSE thread can outlive one `serve` call during shutdown.
        self._wake_read: int | None = None
        self._wake_write: int | None = None
        self._bell: Bell | None = None  # rung by the dispatcher of this host (`bell`)
        self._sse_thread: threading.Thread | None = None
        self._events_ready = threading.Event()
        # Capabilities (`capabilities.py`): the dispatcher's probes, from its command (never this
        # host's config), run once on the prober's thread when this worker first sees them, and
        # again only when they change; their result is published in the state (`capabilities`).
        self._prober = Prober()
        # This machine's single-thread speed (`speed.py`), measured at the start of `serve` and
        # every 30 min until its end on a thread of its own; the last measurement is published in
        # the state (`bench_s`, `bench_at`, `bench_identity`).
        self._speed = SpeedProbe()

    def _load_thermal_history(self) -> ThermalHistory:
        try:
            prev_state = self.store.get_queue_meta(queue_name=self.queue_name, key=worker_state_key(self.name))
        except Exception:
            return ThermalHistory()
        if not isinstance(prev_state, dict):
            return ThermalHistory()
        return ThermalHistory.from_payload(prev_state.get("thermal"))

    def _acquire_lock(self) -> None:
        lock_p = self.work_home / f"worker-{self.queue_name}-{self.name}.lock"
        try:
            self._lock_fh = singleton.acquire(lock_p)
        except singleton.AlreadyRunning as e:
            raise RuntimeError(f"worker {self.name!r} for queue {self.queue_name!r} is already running: {e}") from e
        if not isinstance(self.store, RemoteStore):  # else the store server's events wake it
            self._bell = Bell(worker_bell(self.config.home, self.queue_name, self.name))

    def _release_lock(self) -> None:
        """Release this worker's resources after its background checkout writers have stopped."""
        if self._bell is not None:
            self._bell.close()
            self._bell = None
        for thread in (self._gc_thread, self._trash_thread):
            if thread is None:
                continue
            thread.join(timeout=BACKGROUND_JOIN_S)
            if thread.is_alive():  # a daemon thread: the exit does not wait for it either
                print(f"queue worker {self.name}: {thread.name} still runs after {BACKGROUND_JOIN_S:.0f} s; "
                      "stopping without it", file=sys.stderr, flush=True)
        self._gc_thread = self._trash_thread = None
        for p, exit_fd in self._runner_procs.items():
            if p.poll() is None:
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    pass
            if exit_fd is not None:
                os.close(exit_fd)
        self._runner_procs.clear()
        try:
            singleton.release(self._lock_fh)
        except Exception:
            pass
        self._lock_fh = None

    def _reap_runners(self) -> None:
        """Forget exited runners and close the pipe that announced each exit."""
        for proc, exit_fd in list(self._runner_procs.items()):
            if proc.poll() is not None:
                if exit_fd is not None:
                    os.close(exit_fd)
                del self._runner_procs[proc]

    def _wake_serve(self) -> None:
        """Wake `serve` from the SSE thread or a signal handler, if it is resting."""
        self._wake.set()
        if self._wake_write is not None:
            try:
                os.write(self._wake_write, b"w")
            except (BlockingIOError, OSError):
                # A full pipe already announces a wake; a closed one belongs to a past serve.
                pass

    def _rest(self, interval_s: float) -> None:
        """Rest until a command event or runner exit, with the heartbeat as the fallback."""
        if self._wake_read is None:
            read_fd, write_fd = os.pipe()
            os.set_blocking(read_fd, False)
            os.set_blocking(write_fd, False)
            self._wake_read, self._wake_write = read_fd, write_fd
            if self._wake.is_set():
                self._wake_serve()
        wake_read = self._wake_read
        with selectors.DefaultSelector() as sel:
            sel.register(wake_read, selectors.EVENT_READ)
            if self._bell is not None and (bell_fd := self._bell.fileno()) is not None:
                sel.register(bell_fd, selectors.EVENT_READ, self._bell)
            for proc, exit_fd in self._runner_procs.items():
                if exit_fd is not None:
                    sel.register(exit_fd, selectors.EVENT_READ, proc)
            ended = sel.select(max(0.25, interval_s))
        for key, _ in ended:
            if isinstance(key.data, Bell):
                key.data.silence()
                continue
            if key.data is None:
                try:
                    while os.read(wake_read, 4096):
                        pass
                except (BlockingIOError, OSError):
                    pass
                self._wake.clear()
                continue
            proc = key.data
            exit_fd = self._runner_procs.get(proc)
            if exit_fd is not None:
                os.close(exit_fd)
                self._runner_procs[proc] = None

    def _protected_busy_cores(self, now: float) -> float:
        used = self.containment.protected_cpu_s()
        if used is None:
            self._protected_prev = None
            return 0.0
        prev, self._protected_prev = self._protected_prev, (now, used)
        if prev is None or now <= prev[0]:
            return 0.0
        return max(0.0, (used - prev[1]) / (now - prev[0]))

    def _dynamic_outside(self, t: float, busy_pct: float, queue_busy: float | None, services_busy: float) -> float | None:
        """The smoothed cores busy outside the queue, with `dynamic_cores` set: everything on the
        machine but the queue's shards and services, the protected agents too, which share its cores.
        None, so that the ordinary budget holds, where it is off or the load is not known."""
        if not self.qcfg.worker.dynamic_cores:
            return None
        cores = shared_host_cores()
        known = cores is not None and queue_busy is not None
        return self._outside_load.update(t, busy_pct / 100.0 * cores - queue_busy - services_busy if known else None)

    def _cpu_throttled_cores(self, now: float) -> float:
        used = self.containment.queue_cpu_throttled_s()
        if used is None:
            self._prev_throttled = None
            return 0.0
        prev, self._prev_throttled = self._prev_throttled, (now, used)
        if prev is None or now <= prev[0]:
            return 0.0
        return max(0.0, (used - prev[1]) / (now - prev[0]))

    def _reclaim_rates(self, now: float) -> tuple[float, float]:
        cur = self.containment.queue_reclaim_stats()
        if cur is None:
            self._prev_reclaim = None
            return (0.0, 0.0)
        prev, self._prev_reclaim = self._prev_reclaim, (now, cur)
        if prev is None or now <= prev[0]:
            return (0.0, 0.0)
        dt = now - prev[0]
        page_sz = os.sysconf("SC_PAGE_SIZE") if hasattr(os, "sysconf") else 4096
        mib = 1024.0 * 1024.0
        d_refault = max(0, cur.get("refault_file", 0) - prev[1].get("refault_file", 0))
        d_scan = max(0, cur.get("pgscan_direct", 0) - prev[1].get("pgscan_direct", 0))
        return ((d_refault * page_sz) / mib / dt, (d_scan * page_sz) / mib / dt)

    def _local_attempt_paths(
        self, job_id: str, shard_id: str, attempt_n: int, token: str
    ) -> tuple[Path, Path, Path, Path, Path, Path]:
        safe_sh = "".join(c if c.isalnum() or c in "-_." else "_" for c in shard_id)
        safe_tok = "".join(c if c.isalnum() or c in "-_." else "_" for c in token)[-12:]
        base = self.attempts_dir / job_id
        token_p = base / f"{safe_sh}.{attempt_n}.{safe_tok}.token.json"
        claim_p = base / f"{safe_sh}.{attempt_n}.{safe_tok}.claim.json"
        receipt_p = base / f"{safe_sh}.{attempt_n}.{safe_tok}.receipt.json"
        wreceipt_p = base / f"{safe_sh}.{attempt_n}.{safe_tok}.wreceipt.json"
        log_p = base / f"{safe_sh}.{attempt_n}.{safe_tok}.log"
        out_dir = base / f"{safe_sh}.{attempt_n}.{safe_tok}.out"
        return token_p, claim_p, receipt_p, wreceipt_p, log_p, out_dir

    @staticmethod
    def _unlink_quiet(paths: list[Path]) -> None:
        for p in paths:
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass

    def _spawn_attempt(self, spec: dict[str, Any], now: float) -> None:
        token = str(spec["token"])
        job_id = str(spec["job_id"])
        shard_id = str(spec["shard_id"])
        attempt_n = int(spec.get("attempt", 1))
        cwd = str(spec.get("cwd") or os.getcwd())
        cap_gib = float(spec.get("cap_gib", self.qcfg.max_shard_mem_cap_gib))

        token_p, claim_p, receipt_p, wreceipt_p, log_p, out_dir = self._local_attempt_paths(
            job_id, shard_id, attempt_n, token
        )
        tree: dict[str, Any] | None = None
        src = spec.get("source") if isinstance(spec.get("source"), dict) else None
        apply = spec.get("apply") if isinstance(spec.get("apply"), dict) else None
        if apply is not None:
            # An apply row of a job submitted on this machine: it runs in the submitter's workspace,
            # with the result fetched from this machine's git server (`results`).
            if not self.config.machine.remote:
                apply = None
            else:
                spec = {**spec, "apply": {**apply, "bare": None,
                                          "url": source.project_url(self.config.machine.remote, str(apply["project"]))}}
        if apply is None and (spec.get("tree") != "host" or src is None):
            self._receipts[token] = {
                "token": token, "exit_code": 127, "timed_out": False, "unit_oom": False, "oom_killed": False,
                "wall_s": 0.01, "peak_gib": 0.0, "cpu_s": 0.0, "ended_at": now,
                "log_tail": f"queue worker {self.name}: runs a shard only in a checkout of its job's commit, "
                            "and this run names none\n",
            }
            self._done_tokens.add(token)
            return
        if apply is None:
            # The runner leases and prepares the job's checkout (`checkouts`), which needs the
            # commit fetched first, and maps the checkout root into the run there.
            tree = {"checkout": True, "checkouts": str(self.checkouts_dir), "url": self.checkouts.url,
                    "limit": self.checkouts.limit, "source": src, "job": job_id,
                    "sync": bool(spec.get("tree_sync")), "snapshot": spec.get("snapshot"), "path": None,
                    # Shared with the other jobs of its key (`source`: `lease`), and the build outputs it
                    # relies on there (`checkouts`).
                    "share": bool(spec.get("share_checkout")), "need_keys": list(spec.get("need_keys") or []),
                    "repository_need_keys": {str(n): list(ks) for n, ks
                                             in (spec.get("repository_need_keys") or {}).items()}}
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
            log_p.parent.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            self._receipts[token] = {
                "token": token,
                "exit_code": 127,
                "timed_out": False,
                "unit_oom": False,
                "oom_killed": False,
                "wall_s": 0.01,
                "peak_gib": 0.0,
                "cpu_s": 0.0,
                "ended_at": now,
                "log_tail": f"queue worker {self.name}: cannot create log/out dir: {e}\n",
            }
            self._done_tokens.add(token)
            return

        # Its CPU share on a full machine: what it was admitted with, and at least one core's, times
        # its class's share (`QueueConfig.class_cpu_share`; an older dispatcher sends none).
        share = max(1.0, float(spec.get("admitted_cores") or spec.get("cores", 1))) * float(spec.get("class_share", 1.0))
        # Its own CPU limit, where this machine's config sets one, is by the cores it declared.
        # Archive pack/fetch shards run a bounded pool of our own (`archive_parts.workers()`), so
        # `cores = 1` must not cap them at the 2-core floor.
        cpu_cap = None if spec.get("archive") else self.qcfg.shard_cpu_cap(float(spec.get("cores", 1)))
        unit = self.containment.create_unit(token, mem_cap_gib=cap_gib, cores=share, cpu_cap_cores=cpu_cap)
        shard_env = self.shard_env(spec, out_dir)

        token_payload = {
            "token": token,
            "job_id": job_id,
            "shard_id": shard_id,
            "attempt": attempt_n,
            "cmd": spec["cmd"],
            "cwd": cwd,
            "cores": int(spec.get("cores", 1)),
            "nice": int(spec.get("nice", 12)),
            "timeout_s": spec.get("timeout_s"),
            "tree_prepare_timeout_s": spec.get("tree_prepare_timeout_s", 600.0),
            # How its timeout was scaled (`speed.AttemptTimeout`), which a timeout's kill names.
            **({"timeout": spec["timeout"]} if isinstance(spec.get("timeout"), dict) else {}),
            # Archive transfer (`archive`): that the runner records the tree's source identity,
            # and a pack or fetch row's action and archive directory (mapped into the checkout by
            # the runner).
            **{k: spec[k] for k in ("source_identity", "source_root", "source_repositories", "archive", "archive_from", "output_paths") if k in spec},
            **({"archive_dir": str(self.archive_dir)} if spec.get("archive") == "pack" else {}),
            # A build's key and the checkouts its outputs lie in, recorded there once it made them.
            **({"build_key": spec["build_key"], "build_key_checkouts": list(spec.get("build_key_checkouts") or [""])}
               if spec.get("build_key") else {}),
            # A shard of a job with a commit in a checkout: the results it brings in and returns (`results`).
            **({"writes_back": spec["writes_back"]} if tree is not None and tree.get("checkout")
               and isinstance(spec.get("writes_back"), dict) else {}),
            **({"apply": spec["apply"]} if apply is not None else {}),
            "reap_grace_s": float(spec.get("reap_grace_s", self.qcfg.reap_grace_s)),
            "cap_gib": cap_gib,
            "started_at": now,
            "who": spec.get("who"),
            "env": shard_env,
            "unset_env": [str(k) for k in (spec.get("unset_env") or [])],
            "drop_env": self.config.machine.drop_env,
            "pass_env": self.config.machine.pass_env,
            "claim_path": str(claim_p),
            "receipt_path": str(receipt_p),
            "wreceipt_path": str(wreceipt_p),
            "log_path": str(log_p),
            "unit": unit,
            "times": {
                "worker_received_at": round(float(spec.get("worker_received_at") or now_ts()), 3),
                "worker_launch_at": round(now_ts(), 3),
            },
        }
        if tree is not None:
            token_payload["tree"] = tree
        atomic_write_text(token_p, json.dumps(token_payload))

        spawn_env = self._runner_env()
        # The runner exits just after durably writing its receipt. Its inherited write end then
        # closes, so `_rest` can wake on EOF instead of waiting for the next receipt poll.
        exit_r, exit_w = os.pipe()
        try:
            proc = subprocess.Popen(
                [sys.executable, "-m", "dasteam.queue.runner", "_run", str(token_p)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=spawn_env,
                start_new_session=True,
                close_fds=True,
                pass_fds=(exit_w,),
            )
        except BaseException:
            os.close(exit_r)
            raise
        finally:
            os.close(exit_w)
        self._runner_procs[proc] = exit_r
        self._runner_of[token] = proc
        self._units[token] = {
            "token": token,
            "job_id": job_id,
            "shard_id": shard_id,
            "attempt": attempt_n,
            "cores": float(spec.get("cores", 1)),
            "cap_gib": cap_gib,
            "reap_grace_s": float(spec.get("reap_grace_s", self.qcfg.reap_grace_s)),
            "unit": unit,
            "token_path": str(token_p),
            "claim_path": str(claim_p),
            "receipt_path": str(receipt_p),
            "wreceipt_path": str(wreceipt_p),
            "log_path": str(log_p),
            "started_at": now,
            "pid": None,
            "pgid": None,
            "tree_path": tree["path"] if tree is not None else None,
            "checkout": bool(tree and tree.get("checkout")),
        }

    def _deliver(self, job_id: str, shard_id: str, attempt: int, log_p: Path, rec: dict[str, Any]) -> None:
        """Deliver the attempt's log and `$QUEUE_OUT` files (beside the log, `.out`) to the
        coordinator before its receipt is published (`attempt_files`), and note what it kept in
        the receipt (`delivered`)."""
        rec["delivered"] = attempt_files.deliver(
            self.store, job_id, shard_id, attempt, log_p, log_p.with_suffix(".out"),
            file_cap=int(self.qcfg.attempt_file_cap_mib * attempt_files.MIB), beat=self._beat)

    def _beat(self) -> None:
        """Publish the last state again with the time now: the heartbeat while a tick is held up
        delivering files. Nothing else happens here; a store that cannot be reached is left to the
        tick."""
        if self._last_state is None:
            return
        try:
            self.store.set_queue_meta(queue_name=self.queue_name, key=worker_state_key(self.name),
                                      value={**self._last_state, "t": now_ts()})
        except Exception:  # noqa: BLE001 - the delivery goes on
            pass

    def _runner_env(self) -> dict[str, str]:
        """The environment a runner process starts with: the worker's own (the runner gives the
        command what `runner.inherited_env` keeps of it), and for its git commands against an
        http(s) git server the store server's token (`gittree.GIT_TOKEN_ENV`), which no shard gets."""
        env = dict(os.environ)
        env.pop(gittree.GIT_TOKEN_ENV, None)
        if self.config.daemon_token and self.checkouts.url.startswith(("http://", "https://")):
            env[gittree.GIT_TOKEN_ENV] = self.config.daemon_token
        pkg_src = str(Path(__file__).resolve().parents[2])
        pp_parts = [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p]
        if pkg_src not in pp_parts:
            env["PYTHONPATH"] = os.pathsep.join([pkg_src, *pp_parts]) if pp_parts else pkg_src
        return env

    def shard_env(self, spec: dict[str, Any], out_dir: Path) -> dict[str, str]:
        """The environment a run gets on top of the worker's: the run spec's, its machine's
        variables (`[machine] env`, which win), its output directory and this worker's name."""
        env = {str(k): str(v) for k, v in (spec.get("env") or {}).items()}
        env.update(self.config.machine.env)
        env["QUEUE_OUT"] = str(out_dir)
        env["VQ_OUT"] = str(out_dir)
        env["QUEUE_WORKER"] = self.name
        return env

    def _kill_unit_entry(self, entry: dict[str, Any], *, grace_s: float | None = None) -> None:
        unit = entry["unit"]
        pid = entry.get("pid")
        pgid = entry.get("pgid")
        if (not pid or not pgid) and Path(entry["claim_path"]).is_file():
            try:
                cd = json.loads(Path(entry["claim_path"]).read_text(encoding="utf-8"))
                pid = cd.get("child_pid")
                pgid = cd.get("pgid")
            except Exception:
                pass
        be = backend_for_unit(unit, self.containment)
        be.kill_unit(unit, pid=pid, pgid=pgid, grace_s=grace_s if grace_s is not None else float(entry.get("reap_grace_s", 5.0)))
        be.cleanup_unit(unit)

    def _runner_runs(self, token: str, entry: dict[str, Any]) -> bool:
        """Whether the runner of unit `token` still runs: the one this worker started, else (a unit
        it took over on a restart) the process its claim names, while that is still the process
        that wrote the claim (`runner_runs`)."""
        proc = self._runner_of.get(token)
        if proc is not None:
            return proc.poll() is None
        return runner_runs(entry.get("runner_pid"), entry.get("runner_started"))

    def _rehydrate_existing(self) -> None:
        """Reload any in-flight attempts on restart so running shards survive worker restarts."""
        if not self.attempts_dir.is_dir():
            return
        for tok_p in sorted(self.attempts_dir.glob("*/*.token.json")):
            try:
                data = json.loads(tok_p.read_text(encoding="utf-8"))
            except Exception:
                continue
            token = str(data.get("token") or "")
            if not token or token in self._units or token in self._receipts:
                continue
            claim_p = Path(str(data.get("claim_path") or ""))
            receipt_p = Path(str(data.get("receipt_path") or ""))
            wreceipt_p = Path(str(data.get("wreceipt_path") or tok_p.with_name(tok_p.name.replace(".token.json", ".wreceipt.json"))))
            log_p = Path(str(data.get("log_path") or ""))
            cap_gib = float(data.get("cap_gib", self.qcfg.max_shard_mem_cap_gib))
            started_at = float(data.get("started_at", now_ts()))
            unit = data.get("unit") or {"backend": "posix", "token": token}
            ctrl_files = [tok_p, claim_p, receipt_p, wreceipt_p]

            # Prefer worker-synthesized cap_killed receipt over runner receipt
            src_receipt = wreceipt_p if wreceipt_p.is_file() else (receipt_p if receipt_p.is_file() else None)
            if src_receipt is not None:
                try:
                    if time.time() - src_receipt.stat().st_mtime > 3600.0:
                        self._unlink_quiet(ctrl_files)
                        continue
                    rec = json.loads(src_receipt.read_text(encoding="utf-8"))
                    note_time(rec, "worker_read_at", now_ts())
                    if "log_tail" not in rec:
                        rec["log_tail"] = _read_log_tail(log_p)
                    if "delivered" not in rec:
                        self._deliver(str(data.get("job_id") or ""), str(data.get("shard_id") or ""),
                                      int(data.get("attempt", 1)), log_p, rec)
                    self._receipts[token] = rec
                    self._receipt_files[token] = ctrl_files
                    self._done_tokens.add(token)
                except Exception:
                    continue
                continue

            pid = pgid = runner_pid = runner_started = None
            if claim_p.is_file():
                try:
                    cd = json.loads(claim_p.read_text(encoding="utf-8"))
                    pid = cd.get("child_pid")
                    pgid = cd.get("pgid")
                    runner_pid = cd.get("runner_pid")
                    runner_started = cd.get("runner_started")
                except Exception:
                    pass
            st = backend_for_unit(unit, self.containment).unit_stats(unit, pid=pid, pgid=pgid)
            recent_claim = claim_p.is_file() and (time.time() - claim_p.stat().st_mtime) < 60.0
            if st.alive or recent_claim or runner_runs(runner_pid, runner_started):
                self._units[token] = {
                    "token": token,
                    "job_id": str(data.get("job_id") or ""),
                    "shard_id": str(data.get("shard_id") or ""),
                    "attempt": int(data.get("attempt", 1)),
                    "cores": float(data.get("cores", 1)),
                    "cap_gib": cap_gib,
                    "reap_grace_s": float(data.get("reap_grace_s", self.qcfg.reap_grace_s)),
                    "unit": unit,
                    "token_path": str(tok_p),
                    "claim_path": str(claim_p),
                    "receipt_path": str(receipt_p),
                    "wreceipt_path": str(wreceipt_p),
                    "log_path": str(log_p),
                    "started_at": started_at,
                    "pid": pid,
                    "pgid": pgid,
                    "runner_pid": runner_pid,
                    "runner_started": runner_started,
                    "tree_path": (data.get("tree") or {}).get("path"),
                    "checkout": bool((data.get("tree") or {}).get("checkout")),
                }
            elif claim_p.is_file():
                # Old dead claim without receipt: prevent re-spawn on stale cmd
                self._done_tokens.add(token)
                self._unlink_quiet(ctrl_files)

    def _restore_limits(self) -> None:
        """Put back the limits of this worker's queue cgroup that something outside the queue
        changed (`ContainmentBackend.restore_limits`): one log line each, and each kept in the
        state for the dispatcher to log as a `limits_restored` event."""
        for name, old, new in self.containment.restore_limits():
            print(f"queue worker {self.name}: {name} of the queue's cgroup was {old!r}, restored to {new!r}",
                  file=sys.stderr, flush=True)
            self._limits_n += 1
            self._limits_restored[f"{self._limits_run}.{self._limits_n}"] = {"file": name, "old": old, "new": new}

    def _evict_archives(self, in_use: set[str], now: float) -> None:
        """Keep this server's archives under `archive_cache_gib`, least recently used out first,
        never one a pack or fetch row of an active job has yet to use (`in_use`, the
        dispatcher's list), once a minute."""
        if now - self._archives_evicted_at < ARCHIVE_EVICT_EVERY_S:
            return
        self._archives_evicted_at = now
        try:
            gone = archive.evict(self.archive_dir, int(self.qcfg.archive_cache_gib * 2**30), in_use)
        except OSError as e:
            print(f"queue worker {self.name}: archive eviction failed: {e}", file=sys.stderr, flush=True)
            return
        if gone:
            print(f"queue worker {self.name}: archives evicted: {', '.join(gone)}", file=sys.stderr, flush=True)

    def tick(self) -> dict[str, Any]:
        """Run one worker reconciliation & heartbeat tick and publish `worker:<name>:state`."""
        self._reap_runners()
        now = now_ts()
        self._restore_limits()
        metrics = self.sampler.sample(0.0)
        # The queue's own CPU and the protected CPU, over the same interval as the host's.
        sample_t = time.monotonic()
        self._queue_cpu.sample(sample_t)
        protected_busy = self._protected_busy_cores(sample_t)
        services_busy = 0.0
        if self.services.managed:
            services_busy = self.services.busy_cores(
                process_table(), {int(e["pgid"]) for e in self._units.values() if e.get("pgid")}, sample_t)
            self.containment.hold_services(self.services.server_pids)
        throttled_cores = self._cpu_throttled_cores(now)
        refault_mib_s, scan_mib_s = self._reclaim_rates(now)

        # 1. Read declarative command from dispatcher
        cmd = self.store.get_queue_meta(queue_name=self.queue_name, key=worker_cmd_key(self.name)) or {}
        worker_received_at = now_ts()
        seen_cmd_t = float(cmd.get("t") or 0.0)
        ack_tokens = set(cmd.get("ack_receipts") or [])
        for tok in ack_tokens:
            self._receipts.pop(tok, None)
            self._unlink_quiet(self._receipt_files.pop(tok, []))
            self._done_tokens.add(tok)
        for rid in cmd.get("ack_limits") or []:
            self._limits_restored.pop(str(rid), None)
        if "archives_in_use" in cmd:
            self._evict_archives(set(cmd.get("archives_in_use") or []), now)
        for rid in cmd.get("ack_services") or []:
            self.services.restarted.pop(str(rid), None)
        probes = cmd.get("capabilities")
        probes = {str(k): str(v) for k, v in probes.items()} if isinstance(probes, dict) else None
        if probes:
            self._prober.start(probes)

        kill_tokens = set(cmd.get("kill") or [])
        for tok in kill_tokens:
            self._done_tokens.add(tok)
            entry = self._units.pop(tok, None)
            if entry is not None:
                self._kill_unit_entry(entry, grace_s=5.0)
                self._unlink_quiet([
                    Path(entry["token_path"]),
                    Path(entry["claim_path"]),
                    Path(entry["receipt_path"]),
                    Path(entry["wreceipt_path"]),
                    Path(str(entry["receipt_path"]) + ".tree-prep"),
                ])
                self._cpu_prev.pop(tok, None)
                self._cpu_ema.pop(tok, None)
                self._cpu_meas.pop(tok, None)
                self._cpu_used.pop(tok, None)
                self._dead_since.pop(tok, None)
            # Drop any pending receipt for a token explicitly killed by dispatcher
            self._receipts.pop(tok, None)
            self._unlink_quiet(self._receipt_files.pop(tok, []))

        if "tree_jobs" in cmd:
            self._release_checkouts(set(cmd.get("tree_jobs") or []))
        self._collect_host_volume(now)
        self._prune_caches()

        # 2. Reconcile running units: claims, receipts, runaway caps, live telemetry
        units_pub: dict[str, dict[str, Any]] = {}
        queue_ema_cores = 0.0  # the running units' CPU EMAs summed
        for tok in list(self._units.keys()):
            entry = self._units[tok]
            claim_p = Path(entry["claim_path"])
            receipt_p = Path(entry["receipt_path"])
            log_p = Path(entry["log_path"])
            unit = entry["unit"]

            if (not entry.get("pid") or not entry.get("pgid")) and claim_p.is_file():
                try:
                    cd = json.loads(claim_p.read_text(encoding="utf-8"))
                    entry["pid"] = cd.get("child_pid")
                    entry["pgid"] = cd.get("pgid")
                    entry["runner_pid"] = cd.get("runner_pid")
                    entry["runner_started"] = cd.get("runner_started")
                except Exception:
                    pass

            pid = entry.get("pid")
            pgid = entry.get("pgid")
            be = backend_for_unit(unit, self.containment)

            if receipt_p.is_file():
                try:
                    rec = json.loads(receipt_p.read_text(encoding="utf-8"))
                except Exception:
                    rec = {"token": tok, "exit_code": 1, "wall_s": 1.0, "peak_gib": 0.0, "cpu_s": 0.0}
                # Then the worker's own reap (`kill_unit`), before its next state write publishes it.
                note_time(rec, "worker_read_at", now_ts())
                # What it used since it was last seen (all of it if it never was)
                self._queue_cpu.add(float(rec.get("cpu_s") or 0.0) - self._cpu_used.get(tok, 0.0))
                be.kill_unit(unit, pid=pid, pgid=pgid, grace_s=float(entry.get("reap_grace_s", 5.0)))
                be.cleanup_unit(unit)
                rec["log_tail"] = _read_log_tail(log_p)
                self._deliver(str(entry["job_id"]), str(entry["shard_id"]), int(entry["attempt"]), log_p, rec)
                if entry.get("checkout"):  # the runner's record names the commit it ran at
                    rec["snapshot"] = self._prep_record(receipt_p).get("snapshot")
                self._receipts[tok] = rec
                self._receipt_files[tok] = [
                    Path(entry["token_path"]),
                    claim_p,
                    receipt_p,
                    Path(entry["wreceipt_path"]),
                    Path(str(receipt_p) + ".tree-prep"),
                ]
                self._done_tokens.add(tok)
                self._units.pop(tok, None)
                self._cpu_prev.pop(tok, None)
                self._cpu_ema.pop(tok, None)
                self._cpu_meas.pop(tok, None)
                self._cpu_used.pop(tok, None)
                self._dead_since.pop(tok, None)
                continue

            st = be.unit_stats(unit, pid=pid, pgid=pgid)
            # Its runner outlives the unit's processes: after the command it reaps the unit,
            # returns the shard's result (under its checkout's lock, behind the job's other shards)
            # and only then writes the receipt. Until then the attempt runs.
            alive = st.alive or self._runner_runs(tok, entry)
            if not alive:
                dead_t = self._dead_since.setdefault(tok, now)
                if (now - dead_t) >= 15.0:
                    # Runner disappeared without ever flushing receipt_p; clean up unit to avoid leaking cgroups
                    be.cleanup_unit(unit)
                    self._unlink_quiet([
                        Path(entry["token_path"]),
                        claim_p,
                        receipt_p,
                        Path(entry["wreceipt_path"]),
                    ])
                    self._done_tokens.add(tok)
                    self._units.pop(tok, None)
                    self._cpu_prev.pop(tok, None)
                    self._cpu_ema.pop(tok, None)
                    self._cpu_meas.pop(tok, None)
                    self._cpu_used.pop(tok, None)
                    self._dead_since.pop(tok, None)
                    continue
            else:
                self._dead_since.pop(tok, None)

            cap_gib = float(entry.get("cap_gib", self.qcfg.max_shard_mem_cap_gib))
            if st.alive and st.mem_gib > cap_gib:
                self._kill_unit_entry(entry, grace_s=5.0)
                wall_s = max(1.0, now - float(entry.get("started_at") or now))
                rec = {
                    "token": tok,
                    "exit_code": MEMORY_KILL_EXIT,
                    "timed_out": False,
                    "unit_oom": True,
                    "oom_killed": True,
                    "cap_killed": True,
                    "wall_s": round(wall_s, 3),
                    "peak_gib": round(st.mem_gib, 4),
                    "cpu_s": round(st.cpu_s, 3),
                    "ended_at": now,
                }
                rec["log_tail"] = _read_log_tail(log_p)
                self._deliver(str(entry["job_id"]), str(entry["shard_id"]), int(entry["attempt"]), log_p, rec)
                self._queue_cpu.add(st.cpu_s - self._cpu_used.get(tok, 0.0))
                wreceipt_p = Path(entry["wreceipt_path"])
                try:
                    atomic_write_text(wreceipt_p, json.dumps(rec))
                except OSError:
                    pass
                self._receipts[tok] = rec
                self._receipt_files[tok] = [
                    Path(entry["token_path"]),
                    claim_p,
                    receipt_p,
                    wreceipt_p,
                ]
                self._done_tokens.add(tok)
                self._units.pop(tok, None)
                self._cpu_prev.pop(tok, None)
                self._cpu_ema.pop(tok, None)
                self._cpu_meas.pop(tok, None)
                self._cpu_used.pop(tok, None)
                self._dead_since.pop(tok, None)
                continue

            # Update per-unit CPU EMA
            prev = self._cpu_prev.get(tok)
            delta_cpu = 0.0
            if prev is not None and now > prev[0]:
                prev_t, prev_total, prev_pids = prev
                if st.pid_cpu_s is not None and prev_pids is not None:
                    delta_cpu = sum(max(0.0, c - prev_pids.get(p, 0.0)) for p, c in st.pid_cpu_s.items())
                else:
                    delta_cpu = max(0.0, st.cpu_s - prev_total)
                inst_cores = delta_cpu / (now - prev_t)
                ema = 0.5 * inst_cores + 0.5 * self._cpu_ema.get(tok, inst_cores)
                self._cpu_meas[tok] = 0.5 * inst_cores + 0.5 * self._cpu_meas.get(tok, inst_cores)
            else:
                ema = float(entry.get("cores", 1.0))
            self._cpu_prev[tok] = (now, st.cpu_s, st.pid_cpu_s)
            self._cpu_ema[tok] = ema
            seen = self._cpu_used.get(tok)
            self._cpu_used[tok] = st.cpu_s if seen is None else seen + delta_cpu
            self._queue_cpu.add(self._cpu_used[tok] - (seen or 0.0))
            if st.alive:
                queue_ema_cores += ema

            mapped_gib, mapped_complete = mapped_file_sample(st.pids)
            if not mapped_complete:
                mapped_gib = None
            units_pub[tok] = {
                "job_id": entry["job_id"],
                "shard_id": entry["shard_id"],
                "attempt": entry["attempt"],
                "alive": alive,
                "mem_gib": round(st.mem_gib, 4),
                "mapped_v1_gib": None if mapped_gib is None else round(mapped_gib, 4),
                "tree_v1": entry.get("tree_path"),
                "cpu_s": round(st.cpu_s, 3),
                "cpu_used_s": round(self._cpu_used[tok], 3),
                "ema_cores": round(ema, 3),
                "pid": pid,
                "pgid": pgid,
            }
            if tok in self._cpu_meas:
                units_pub[tok]["meas_cores"] = round(self._cpu_meas[tok], 3)

        # 3. Spawn any newly assigned tokens in cmd["run"]
        run_map = cmd.get("run") or {}
        if isinstance(run_map, dict):
            for tok, spec in run_map.items():
                if tok in self._units or tok in self._receipts or tok in self._done_tokens or tok in kill_tokens:
                    continue
                if not isinstance(spec, dict):
                    continue
                shared = (cmd.get("job_writes") or {}).get(str(spec.get("job_id")))
                if shared and isinstance(spec.get("writes_back"), dict):
                    spec = {**spec, "writes_back": {**shared, **spec["writes_back"]}}
                self._spawn_attempt({**spec, "worker_received_at": worker_received_at}, now)
                if tok in self._units:
                    e = self._units[tok]
                    units_pub[tok] = {
                        "job_id": e["job_id"],
                        "shard_id": e["shard_id"],
                        "attempt": e["attempt"],
                        "alive": True,
                        "mem_gib": 0.0,
                        "cpu_s": 0.0,
                        "cpu_used_s": 0.0,
                        "ema_cores": float(e.get("cores", 1.0)),
                        "pid": e.get("pid"),
                        "pgid": e.get("pgid"),
                    }

        # A runner is known only as long as its unit (ended, killed or given up above).
        for tok in [t for t in self._runner_of if t not in self._units]:
            del self._runner_of[tok]

        # 4. Compute worker host/cgroup capacity, backpressure, and memory pressure signal
        total_busy_cores = (metrics.cpu_busy_pct / 100.0) * metrics.cores_effective
        # The queue's own CPU over the host sample's interval, units that ended in it included
        # (before there is an interval, the running units' rates).
        queue_busy = self._queue_cpu.busy_cores()
        queue_busy_cores = queue_ema_cores if queue_busy is None else queue_busy
        # What this worker's managed servers run is the queue's load too, though in no shard.
        queue_busy_cores += services_busy
        outside_busy = max(0.0, total_busy_cores - queue_busy_cores - protected_busy)
        dynamic_outside = self._dynamic_outside(sample_t, metrics.cpu_busy_pct, queue_busy, services_busy)
        headroom = float(metrics.mem_headroom_gib or 0.0)
        queue_mem_room = self.containment.queue_mem_room_gib()
        queue_working_set = self.containment.queue_working_set_gib()
        queue_priv = self.containment.queue_mem_priv_gib()
        if queue_priv is None:
            queue_priv = sum(float(u["mem_gib"]) for u in units_pub.values())
        cpu_budget, avail_room = host_capacity(self.qcfg, cores_effective=metrics.cores_effective,
                                               outside_busy_cores=outside_busy, mem_headroom_gib=headroom,
                                               queue_mem_room_gib=queue_mem_room, services_busy_cores=services_busy,
                                               dynamic_outside_cores=dynamic_outside)

        mem_psi = self.containment.queue_mem_pressure()
        cg_kill_floor = min(self.qcfg.mem_kill_gib, 2.0, self.qcfg.mem_cgroup_reserve_gib * 0.5)
        psi_growing = False
        if mem_psi is not None:
            full_total = mem_psi.get("full_total")
            if full_total is None:
                psi_growing = True
            else:
                psi_growing = self._prev_psi_full_total is not None and full_total > self._prev_psi_full_total
                self._prev_psi_full_total = full_total
        else:
            self._prev_psi_full_total = None

        if reclaim_thrashing(refault_mib_s, scan_mib_s, headroom, queue_mem_room, self.qcfg):
            self._cg_thrash_streak += 1
        else:
            self._cg_thrash_streak = 0

        pressure_reason: str | None = None
        pressure_detail: str | None = None
        if headroom < self.qcfg.mem_kill_gib:
            pressure_reason = "host_floor"
            pressure_detail = f"worker {self.name} headroom {headroom:.1f}G < {self.qcfg.mem_kill_gib:.1f}G (avail {metrics.mem_avail_gib:.1f}G)"
        elif queue_mem_room is not None and cg_kill_floor > 0.0 and queue_mem_room < cg_kill_floor:
            pressure_reason = "cgroup_floor"
            pressure_detail = f"worker {self.name} cgroup room {queue_mem_room:.1f}G < {cg_kill_floor:.1f}G"
        elif self._cg_thrash_streak >= 2 and (now - self._last_thrash_evict_t) >= 10.0:
            pressure_reason = "cgroup_thrash"
            pressure_detail = f"worker {self.name} cgroup reclaim thrash (refault {refault_mib_s:.1f} MiB/s, scan {scan_mib_s:.1f} MiB/s)"
            self._last_thrash_evict_t = now
            self._cg_thrash_streak = 0
        elif (
            mem_psi is not None
            and psi_growing
            and mem_psi.get("full10", 0.0) >= 10.0
            and (now - self._last_psi_evict_t) >= 10.0
            and memory_short(headroom, queue_mem_room, self.qcfg)
        ):
            pressure_reason = "cgroup_psi"
            pressure_detail = f"worker {self.name} cgroup memory PSI full10={mem_psi.get('full10', 0.0):.1f}%"
            self._last_psi_evict_t = now

        backpressure: str | None = None
        reclaim_streak = self._reclaim_streak.update(refault_mib_s >= 10.0 or scan_mib_s >= 50.0)
        cpu_throttled = self._throttle.update(throttled_cores)
        if metrics.swap_out_mib_s >= 4.0:
            backpressure = "swap_out"
        elif reclaim_admission_backpressure(reclaim_streak, headroom, queue_mem_room,
                                            mem_psi, self.qcfg):
            backpressure = "reclaim"
        elif cpu_throttled:
            backpressure = "cpu_throttled"

        # Bound _done_tokens memory growth
        if len(self._done_tokens) > 2000:
            active_cmd_tokens = set(run_map.keys()) if isinstance(run_map, dict) else set()
            self._done_tokens = self._done_tokens & (active_cmd_tokens | kill_tokens | set(self._receipts.keys()))

        # 5. This machine's services: started again when gone, measured outside the shards.
        shard_pgids = {int(e["pgid"]) for e in self._units.values() if e.get("pgid")}
        table = process_table() if self.services.names else []
        self.services.ensure(table, shard_pgids, now)

        state: dict[str, Any] = {
            **machine_metric_fields(metrics, DiskSpace.sample(self.config.home)),
            "mapped_v1_by_tree": _mapped_by_tree(units_pub),
            "name": self.name,
            "host": host_name(),
            "boot": boot_id(),
            "pid": os.getpid(),
            "commit": code_commit(),  # of the dasteam code it runs (`queue workers`)
            "platform": self.platform,  # archives are fetched only between workers of the same (`queue workers`)
            "t": now,
            "seen_cmd_t": seen_cmd_t,
            **({"cache_prune": self._last_prune} if self._last_prune else {}),
            "containment": self.containment.name,
            "cores_effective": round(metrics.cores_effective, 2),
            "cpu_budget": round(cpu_budget, 2),
            # The CPU limit it sets each shard, by its declared cores (`config.shard_cpu_cap`), which the
            # scheduler plans with; absent where no shard gets one.
            **({"shard_cpu_cap_factor": self.qcfg.shard_cpu_cap_factor}
               if self.qcfg.shard_cpu_cap_factor > 0 and self.containment.caps_unit_cpu else {}),
            "exclusive": self.config.machine.exclusive,  # it takes exclusive shards (`[machine]`)
            "job_writes": True,  # its command may name a job's writes once (`dispatcher.job_writes`)
            "only": self.config.machine.only,  # it takes only shards that require one of these (`[machine]`)
            "machine": self.config.machine.name,  # the jobs submitted here are applied here
            # How many variables of its environment its shards do not get as secrets; never which.
            "secret_env": len(secret_env(os.environ, self.config.machine.drop_env, self.config.machine.pass_env)),
            "busy_cores": round(total_busy_cores, 2),  # the host's, the queue's included
            "outside_busy_cores": round(outside_busy, 2),
            # What `dynamic_cores` took off the core limit; absent while the ordinary budget holds.
            **({} if dynamic_outside is None else {"outside_smooth_cores": round(dynamic_outside, 2)}),
            "queue_busy_cores": round(queue_busy_cores, 2),
            "services_busy_cores": round(services_busy, 2),  # of the queue's: its managed servers'
            "throttled_cores": round(throttled_cores, 2),
            "mem_avail_gib": round(metrics.mem_avail_gib, 2),
            "mem_headroom_gib": round(headroom, 2),
            "queue_mem_room_gib": None if queue_mem_room is None else round(queue_mem_room, 2),
            "queue_working_set_v1_gib": None if queue_working_set is None else round(queue_working_set, 2),
            "queue_priv_gib": round(queue_priv, 2),
            "avail_room_gib": round(avail_room, 2),
            **({"compressor_gib": metrics.compressor_gib, "swap_used_gib": metrics.swap_used_gib}
               if sys.platform == "darwin" else {}),
            "swap_out_mib_s": round(metrics.swap_out_mib_s, 2),
            "refault_mib_s": round(refault_mib_s, 2),
            "scan_mib_s": round(scan_mib_s, 2),
            "mem_psi": None if mem_psi is None else {k: v for k, v in mem_psi.items() if k in ("some10", "full10")},
            "backpressure": backpressure,
            "pressure_reason": pressure_reason,
            "pressure_detail": pressure_detail,
            "max_starts_per_tick": self.qcfg.start_limit(queue_mem_room),
            "units": units_pub,
            "receipts": dict(self._receipts),
            "limits_restored": dict(self._limits_restored),
            "services_mem_gib": self.services.mem_gib(table, shard_pgids),
            "services_restarted": dict(self.services.restarted),
        }
        if self.config.machine.ssh:
            # Where other servers fetch this one's archives from (`archive.source_command`).
            state["archive"] = {"ssh": self.config.machine.ssh, "dir": str(self.archive_dir),
                                "python": sys.executable, "path": str(Path(archive.__file__).resolve().parents[2]),
                                "serve": True}
        if (isinstance(self.store, RemoteStore) and self._events_ready.is_set() and self.config.url
                and self.config.url.startswith(("http://", "https://"))):
            # Advertise only once the event stream is connected: an earlier command push would be
            # missed until the next poll. A worker-local Unix socket is not a dispatcher endpoint.
            state["events_url"] = self.config.url
        state["trees"] = self.checkouts.snapshots()  # by job: the commit its checkout is at
        state["checkouts"] = self.checkouts.summary()
        # The build keys whose outputs a job may use here (`checkouts.CheckoutPool.keys`): a build
        # runs once per key per server.
        state["build_keys"] = self.checkouts.keys()
        state["checkout_keys"] = self.checkouts.keys_by_checkout()
        state["leases"] = self.checkouts.leases()  # by job: which checkout it holds (`Dispatcher._note_held`)
        state["repository_leases"] = self.checkouts.repository_leases()  # and of its second repositories
        if probes == {}:  # the dispatcher defines no capabilities
            state["capabilities"] = {"probes": {}, "has": [], "absent": {}}
        elif probes:
            probed = self._prober.result()
            if probed is not None:  # absent while the probes run: the empty set
                state["capabilities"] = probed.to_dict()
        speed = self._speed.result()
        if speed is not None:  # its timeout factor's input (`speed.py`); absent until measured
            state["bench_s"], state["bench_at"], state["bench_identity"] = speed
        fans = self.fans.poll(now, lambda: self.store.fan_setting(machine=self.name))
        if fans is not None:  # absent on a machine without the fan service (docs/fans.md)
            state["fans"] = fans
        thermal = self.thermal.record(now, load_pct=metrics.cpu_busy_pct, duty=duties(fans))
        if thermal is not None:
            state["thermal"] = thermal
        self._receipts_published.intersection_update(self._receipts)
        publish_at = now_ts()
        for tok, rec in self._receipts.items():
            if tok not in self._receipts_published:
                note_time(rec, "worker_publish_at", publish_at)
        self.store.set_queue_meta(queue_name=self.queue_name, key=worker_state_key(self.name), value=state)
        self._last_state = state
        self._receipts_published.update(self._receipts)
        self._receipts_notified.intersection_update(self._receipts)
        notify = set(self._receipts) - self._receipts_notified
        if notify:
            # The state write is durable first. This small write exists for its daemon event;
            # receipt payloads and idempotent acknowledgement stay in the ordinary worker state.
            self.store.set_queue_meta(queue_name=self.queue_name, key=worker_receipt_key(self.name),
                                      value={"t": publish_at, "tokens": sorted(notify)})
            if not isinstance(self.store, RemoteStore):  # no store server announces that write
                ring(dispatcher_bell(self.config.home, self.queue_name))
            self._receipts_notified.update(notify)
        return state

    def _release_checkouts(self, keep_jobs: set[str]) -> None:
        """Release the checkouts of the jobs the dispatcher no longer lists (`tree_jobs`: their
        jobs ended), unless a unit of the job still runs here (`CheckoutPool.release`)."""
        try:
            self.checkouts.release(set(keep_jobs) | {str(e["job_id"]) for e in self._units.values()}, time.time())
        except (OSError, checkouts.CheckoutError) as e:
            print(f"queue worker {self.name}: cannot release checkouts: {e}", file=sys.stderr, flush=True)
        self._empty_trash()

    def _empty_trash(self) -> None:
        """Remove the checkouts put aside (`.trash-*`) in a background thread."""
        if self._trash_thread is not None and self._trash_thread.is_alive():
            return
        trash = sorted(self.checkouts_dir.glob(".trash-*"))
        if not trash:
            return

        def _remove() -> None:
            for d in trash:
                try:
                    shutil.rmtree(d)
                except OSError as e:
                    print(f"queue worker {self.name}: cannot remove checkout {d}: {e}", file=sys.stderr, flush=True)

        self._trash_thread = threading.Thread(target=_remove, name=f"worker-trash-{self.name}", daemon=True)
        self._trash_thread.start()

    @staticmethod
    def _prep_record(receipt_p: Path) -> dict[str, Any]:
        """The runner's tree-preparation record of an attempt (`runner`), or {}."""
        try:
            rec = json.loads(Path(str(receipt_p) + ".tree-prep").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        return rec if isinstance(rec, dict) else {}

    def _collect_host_volume(self, now: float) -> None:
        """Every `GC_EVERY_S`, run git's garbage collection of the checkout pool's mirrors
        (`CheckoutPool.gc`), in the background (the heartbeat does not wait for it)."""
        if now - self._gc_at < GC_EVERY_S:
            return
        if self._gc_thread is not None and self._gc_thread.is_alive():
            return
        self._gc_at = now
        pool = self.checkouts

        def _log(line: str) -> None:
            print(f"queue worker {self.name}: {line}", file=sys.stderr, flush=True)

        def _collect() -> None:
            try:
                pool.gc(_log)
            except Exception as e:
                _log(f"git gc of the checkout mirrors failed: {e}")

        self._gc_thread = threading.Thread(target=_collect, name=f"worker-gc-{self.name}", daemon=True)
        self._gc_thread.start()

    def _prune_caches(self) -> None:
        """Start a pruning run of this host's Lake caches when one is due (on the pruner's thread),
        and record the results of one that finished: one alert per cache it could not bring under
        its cap, resolved by a run that does."""
        if self.cache_pruner is None:
            return
        results = self.cache_pruner.poll()
        if not results:
            return
        # Keep the last completed pass between polls, even if reporting alerts fails.
        at = now_ts()
        self._last_prune = [
            {"cache": r.cache, "at": at, "size_gib": None if r.error else r.size / cache_prune.GIB,
             "cap_gib": r.cap / cache_prune.GIB, "removed": r.removed, "freed_gib": r.freed / cache_prune.GIB,
             "error": r.error or (r.failures[0] if r.failures else None)}
            for r in results
        ]
        try:
            open_alerts = {a.get("dedup_key"): a for a in self.store.list_alerts(open_only=True, limit=200)
                           if a.get("kind") == cache_prune.ALERT_KIND}
            for r in results:
                key = f"{cache_prune.ALERT_KIND}:{self.name}:{r.cache}"
                if r.over:
                    self.store.create_alert(kind=cache_prune.ALERT_KIND, dedup_key=key,
                                            detail=cache_prune.alert_detail(r, f" on {self.name}"))
                elif r.error is None and key in open_alerts:
                    self.store.resolve_alert(alert_id=open_alerts[key]["id"])
        except Exception as e:  # the heartbeat goes on; the next run reports again
            print(f"queue worker {self.name}: cannot record the cache pruning: {e}", file=sys.stderr, flush=True)

    def _on_events_connect(self) -> None:
        """Publish a newly connected event stream without waiting out the current heartbeat."""
        self._events_ready.set()
        self._wake_serve()

    def _start_sse_watcher(self) -> None:
        if not isinstance(self.store, RemoteStore):
            return
        cmd_k = worker_cmd_key(self.name)

        def _loop() -> None:
            while not self._stop:
                try:
                    for ev in self.store.stream_events(timeout=20.0, on_connect=self._on_events_connect):  # type: ignore[union-attr]
                        if self._stop:
                            return
                        if ev.get("method") == "set_queue_meta" and ev.get("key") in (None, cmd_k):
                            self._wake_serve()
                except Exception:
                    pass
                self._events_ready.clear()
                if not self._stop:
                    self._wake.wait(timeout=2.0)

        self._sse_thread = threading.Thread(target=_loop, name=f"worker-sse-{self.name}", daemon=True)
        self._sse_thread.start()

    def serve(self, *, interval_s: float = 2.0, once: bool = False) -> int:
        self._acquire_lock()
        keep_awake = KeepAwake(enabled=self.config.machine.keep_awake and not once)
        keep_awake.start()
        try:
            self._speed.start()
            self.services.start_all()
            print(f"queue worker {self.name}: containment {self.containment.name}", file=sys.stderr, flush=True)
            for note in self.config.machine.notes:
                print(f"queue worker {self.name}: {note}", file=sys.stderr, flush=True)
            if self.qcfg.shard_cpu_cap_factor > 0 and not self.containment.caps_unit_cpu:
                print(f"queue worker {self.name}: shard_cpu_cap_factor = {self.qcfg.shard_cpu_cap_factor:g} is ignored: "
                      f"{self.containment.name} containment cannot limit a shard's CPU (cgroup v2 only)",
                      file=sys.stderr, flush=True)
            self._rehydrate_existing()
            if not once:
                self._start_sse_watcher()

            def _on_sig(_s: int, _f: Any) -> None:
                self._stop = True
                self._wake_serve()

            prev_term = signal.getsignal(signal.SIGTERM)
            prev_int = signal.getsignal(signal.SIGINT)
            try:
                signal.signal(signal.SIGTERM, _on_sig)
                signal.signal(signal.SIGINT, _on_sig)
            except ValueError:
                pass

            try:
                while not self._stop:
                    try:
                        self.tick()
                    except (StoreBusy, RuntimeError, OSError) as e:
                        if once:
                            raise
                        print(f"queue worker {self.name}: transient store error, retrying: {e}", file=sys.stderr, flush=True)
                    if once:
                        return 0
                    self._rest(interval_s)
                return 0
            finally:
                self._stop = True
                self._wake_serve()
                try:
                    signal.signal(signal.SIGTERM, prev_term)
                    signal.signal(signal.SIGINT, prev_int)
                except ValueError:
                    pass
                if self.stop_shards_on_exit:
                    for entry in list(self._units.values()):
                        try:
                            self._kill_unit_entry(entry, grace_s=3.0)
                        except Exception:
                            pass
                    self._units.clear()
                if not self._units and not self._receipts:
                    try:
                        self.store.delete_queue_meta(queue_name=self.queue_name, key=worker_state_key(self.name))
                    except Exception:
                        pass
        finally:
            self._speed.stop()
            keep_awake.stop()
            self._release_lock()
