"""Single-writer `queue serve` dispatcher: DB state machine, memory protection, services, notifications."""

from __future__ import annotations

import dataclasses
import json
import math
import os
import selectors
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from ..config import DasteamConfig, QueueConfig
from ..platform.containment import ContainmentBackend, backend_for_unit, select_containment_backend
from .checks import result_hints
from .delivered import LOCAL as DELIVERED_LOCAL
from .delivered import DeliveredWindows, ShardCredit
from .eventlog import LogArchive, QueueEventLog, QueueSeriesLog, QueueShadowLog
from .manifest import no_build_job, normalize_cmd_tokens
from .rundata import CLOSE_EVS, START_EV, NeighbourTracker, log_files, record_from_series, run_events
from .calibration import Calibrator
from . import capabilities as caps
from . import collection_window, source, workload_model
from .predictor import ModelPredictor, Predictor, PredictorSwitch, default_estimate, weights_path
from .runstore import RunStoreError, RunStoreWriter, runs_path
from .shadow import ShadowRecorder
from .workload_shadow import WorkloadReservationShadow
from .queue_cpu import QueueCpuMeter
from ..platform import singleton
from ..platform.local_guard import LocalServerGuard
from ..platform.metrics import (
    HostSampler,
    NfsSampler,
    boot_id,
    linux_mem_breakdown,
    mapped_file_sample,
    named_tree_private_gib,
    process_table,
)
from ..store.client import RemoteStore
from ..store.db import SHARD_HISTORY_WINDOW_S, LocalStore
from ..util import StoreBusy, atomic_write_text, day_start, now_ts
from . import archive, results
from .graph import QueueGraph
from .scheduler import (
    MEMORY_KILL_EXIT,
    REMOTE_HOST_PREFIX,
    TERMINAL_SHARD_STATES,
    TREE_UNUSABLE_EXIT,
    Accounts,
    CandidateShard,
    History,
    PlanEstimate,
    RunningShardView,
    WorkerView,
    advance_dag,
    busy_after,
    default_plan_estimate,
    effective_prio,
    LOCAL_HOST,
    extract_error_lines,
    PACK_MARK,
    APPLY_MARK,
    after_closure,
    apply_id,
    result_writers,
    instance_host,
    instance_id,
    pack_id,
    job_terminal_state,
    memory_short,
    reclaim_admission_backpressure,
    pick_memory_victim,
    plan,
    mem_model_summary,
    own_host_tree,
    running_charge,
    reclaim_thrashing,
    run_host,
    planning_spec,
    shard_mem_cap_gib,
    shard_specs,
    waiting_core_s,
)
from .worker import WORKER_STALE_S, worker_cmd_key

LOCAL_WORKER_NAME = LOCAL_HOST
# A tick whose estimates (the model's rolls) take longer than this raises one alert.
EST_ALERT_MS = 1000.0
# The `host_waits` event is logged when it differs from the last one logged, at most once per this
# many ticks (docs/queue.md, "Why a host takes no work").
HOST_WAITS_EVERY_TICKS = 6


def _combined_view_fields(est: PlanEstimate) -> dict[str, Any]:
    """The running view's combined reservation, when admission holds the private one.

    Absent, the view's bound is the combined reservation and the tree charge stands."""
    if est.combined_bound_gib is None:
        return {}
    return {
        "combined_typical_gib": est.combined_typical_gib,
        "combined_bound_gib": est.combined_bound_gib,
        "combined_mean_gib": est.combined_mean_gib,
    }


def _mapped_fields(
    est: PlanEstimate, job_id: str, *, private_copy: bool, resident: float,
) -> dict[str, Any]:
    """The running view's checkout key, expected mapped size and resident mapped size.

    A missing sample is resident 0, which over-charges the tree rather than dropping it."""
    checkout, mapped, res = running_charge(est, job_id, private_copy=private_copy, resident=resident)
    return {"checkout": checkout, "mapped_gib": mapped, "mapped_resident_gib": res}


def _live_mapped_resident(pids: list[int]) -> float:
    """Largest file-backed resident size of the live pids.

    A vanished or zombie pid is skipped, as the worker's sample skips it. An unreadable
    live pid, or no measurement, counts as resident 0, which over-charges the tree."""
    mapped, complete = mapped_file_sample(pids)
    if not complete or mapped is None:
        return 0.0
    return float(mapped)

DEFAULT_THREAD_ENV_VARS = (
    "RAYON_NUM_THREADS",
    "CARGO_BUILD_JOBS",
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "TOKIO_WORKER_THREADS",
    "GOMAXPROCS",
)



# A managed service found not running is started again at most this often.
SERVICE_RESTART_S = 60.0
# How often the dispatcher deletes the git server's refs of ended jobs (`source.sweep`).
SOURCE_SWEEP_S = 3600.0

# A successful result held for a batch (notify policy `batch`) is mailed at the latest this long
# after it was held, even while its submitter still has jobs in the queue.
RESULT_BATCH_S = 300.0

# Below this many cores (EMA) a running shard counts as idle: no progress, whatever it waits on.
STALL_CORES = 0.02

# `queue serve` rests at least this long between ticks, also when shards end sooner after one.
MIN_REST_S = 0.5

# Admission ignores a busy flag (`last_tick.busy`) from a tick older than this: with the
# dispatcher down, a stale flag must not refuse every submission.
BUSY_STALE_S = 60.0


def _nfs_fields(rec: dict[str, Any]) -> dict[str, Any]:
    """A receipt's NFS metadata figures for the run's host (`runner.run_attempt`), for its `end`
    event and series line; empty when the host had no NFS metadata ops during the run."""
    return {k: rec[k] for k in ("nfs_meta_ops_s", "nfs_meta_exec_ms") if rec.get(k) is not None}


# Each worker's host CPU in the tick event (its `workers` entry), by the names the tick event gives
# the dispatcher host's, from the worker state's keys.
WORKER_CPU_FIELDS = (
    ("busy_cores", "busy_cores"),
    ("queue_busy", "queue_busy_cores"),
    ("outside_busy", "outside_busy_cores"),
    ("cpu_throttled_cores", "throttled_cores"),
)


def _receipt_times(rec: dict[str, Any]) -> dict[str, float]:
    """The attempt's times its receipt carries (the runner's, and a worker's), with `dispatcher_at`:
    when this tick took the receipt; logged as `times` by the event that consumes the receipt
    (`docs/queue.md`, "Attempt times")."""
    times = rec.get("times")
    got = {str(k): v for k, v in times.items() if isinstance(v, (int, float))} if isinstance(times, dict) else {}
    got["dispatcher_at"] = round(now_ts(), 3)
    return got


def track_idle(
    idle_since: dict[tuple[str, str], float], key: tuple[str, str], ema: float, elapsed: float, ramp_s: float, now: float
) -> bool:
    """Record whether a running shard is idle and return it. Idle starts at the first tick
    after its ramp with an EMA below STALL_CORES and ends at the first tick above it."""
    if elapsed >= ramp_s and ema < STALL_CORES:
        idle_since.setdefault(key, now)
        return True
    idle_since.pop(key, None)
    return False

class Dispatcher:
    def __init__(
        self,
        store: LocalStore,
        config: DasteamConfig,
        *,
        queue_name: str = "default",
        graph: QueueGraph | None = None,
        containment: ContainmentBackend | None = None,
    ) -> None:
        self.store = store
        self.config = config
        self.queue_name = queue_name
        self.qcfg: QueueConfig = config.queue_config(queue_name)
        if self.qcfg.archive_transfer and (missing := archive.zstd_missing()):
            # Archives are tar.zst (docs/queue.md, "Archive transfer"): no start without zstd.
            raise RuntimeError(f"queue {queue_name}: archive_transfer is on, but {missing} "
                               f"(install {archive.ZSTD} or turn archive_transfer off)")
        self.graph = graph
        self.containment = containment or select_containment_backend(
            prefer_cgroup=config.local.host_cgroups,
            queue=queue_name,
            mem_limit_gib=self.qcfg.mem_limit_gib,
            mem_high_margin_gib=self.qcfg.mem_cgroup_reserve_gib,
            cpu_limit_cores=self.qcfg.cpu_limit_cores,
        )
        # Shared services by name -> their process names: the project's declared services
        # (their `procs`, by default their command's name) and the queue config's `services`
        # (running outside the queue). No shard owns them (see ContainmentBackend.shared_services).
        # Managed services (started and kept running by `queue serve`): the project's, then
        # the queue config's (machine-wide), the latter winning on a name clash.
        self._managed: dict[str, dict[str, Any]] = {**(graph.services if graph else {}), **self.qcfg.managed_services}
        self._service_started_at: dict[str, float] = {}
        # Servers agents run outside the queue whose session has no live listener (orphans);
        # each listener guards its own (see daemon/local_guard.py).
        self._local_guard = LocalServerGuard(store, config.local, orphans=True, sender=f"queue.{queue_name}")
        self._service_names: dict[str, set[str]] = {}
        for sname, sspec in self._managed.items():
            cmd = list(sspec.get("cmd") or [])
            names = set(sspec.get("procs") or ([os.path.basename(str(cmd[0]))] if cmd else []))
            if names:
                self._service_names[sname] = names
        for name in self.qcfg.services:
            if not any(name in names for names in self._service_names.values()):
                self._service_names[name] = {name}
        self.containment.shared_services = frozenset(n for names in self._service_names.values() for n in names)
        self.sampler = HostSampler()
        self.nfs_sampler = NfsSampler()
        self.attempts_dir = config.home / "attempts" / queue_name
        self.logs_dir = config.logs_dir / queue_name
        archive_bytes = int(self.qcfg.log_archive_gib * 2**30)
        self.log_archive = LogArchive(config.logs_dir, queue_name, archive_bytes) if archive_bytes > 0 else None
        # The runs on each machine, from the event log as it is written, for the neighbours of
        # each run record; the run-data file is opened with the dispatcher's lock.
        self._neighbours = NeighbourTracker(config.queue_local_name)
        self._workload_neighbours: NeighbourTracker | None = None
        self._workload_failures: set[str] = set()
        self.events = QueueEventLog(config.logs_dir, queue_name, self.log_archive, observer=self._observe_live_event)
        self.series_log = QueueSeriesLog(config.logs_dir, queue_name, self.log_archive)
        self.run_store: RunStoreWriter | None = None
        self._run_store_failed = False
        self._source_sweep_at = 0.0  # the last sweep of the git server's job refs (`_sweep_sources`)
        self._source_sweep_thread: threading.Thread | None = None
        self._workload_run_store: RunStoreWriter | None = None
        self._workload_run_store_failed = False
        # The model's predictions beside the default's, logged with each outcome (`shadow.py`).
        # One calibrator for both: the shadow adds the runs it scores, both apply its margins.
        shadow_log = QueueShadowLog(config.logs_dir, queue_name)
        self._predictor_switch = PredictorSwitch(self.qcfg, weights_path(config.home, queue_name),
                                                 lambda line: print(line, file=sys.stderr, flush=True),
                                                 Calibrator(source=shadow_log.path))
        self._shadow = ShadowRecorder(self.qcfg, self._predictor_switch, shadow_log)
        self._workload_switch = None
        self._workload_model_shadow = None
        self._collection_window = None
        if self.qcfg.workload_identity or self.qcfg.workload_model_collect:
            self._collection_window = collection_window.CollectionWindow(
                collection_window.permit_path(config.home, queue_name))
            self._init_workload_model()
        self._workload_est_memo: dict[tuple[Any, ...], Any] = {}
        self._workload_reservation_shadow: WorkloadReservationShadow | None = None
        if self.qcfg.workload_reservation_shadow and not self.qcfg.workload_identity:
            try:
                self._workload_reservation_shadow = WorkloadReservationShadow()
            except Exception as exc:
                self._disable_workload_shadow(exc)
        for key, why in sorted(self.qcfg.ignored.items()):
            print(f"queue {queue_name}: setting {key} is not read ({why})", file=sys.stderr, flush=True)
        self.attempts_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self._lock_fh: Any = None
        self._live_units: dict[tuple[str, str], dict[str, Any]] = {}
        # The source identity a build run reported with its receipt, until its row is written.
        self._run_sources: dict[tuple[str, str], dict[str, str] | None] = {}
        self._archive_evicted_at = 0.0
        # Each running shard's estimate as made at its start, with its attempt: what the scheduler
        # plans it with for as long as it runs (the start event's `est`).
        self._start_est: dict[tuple[str, str], tuple[int, PlanEstimate]] = {}
        # Read back from the event log at the start (`_open_run_store`), until the first tick takes
        # them: per shard whose start the log holds without its end, (attempt, machine, `est`,
        # `shadow`) of that start; None when nothing was read back.
        self._restored: dict[tuple[str, str], tuple[int, str, PlanEstimate | None, dict[str, Any] | None]] | None = None
        self._est_found = 0  # of the running shards the first tick after the read-back met, how many it restored
        # The plan's estimates of waiting shards by (weights version, job, shard, attempt, machine or
        # the default's source, history version): kept from tick to tick while the shard waits in
        # that attempt (`_plan_estimator`); the model's with its raw roll and the margins applied.
        self._est_memo: dict[tuple[Any, ...], Any] = {}
        self._roll_failed: str | None = None
        # The history of finished runs the ticks estimate from, kept from tick to tick
        # (`_current_history`), and what it was read up to: (the table's last id, its count of
        # deleted or changed rows, the cutoff of the window); None before the first tick.
        self._history: History | None = None
        self._history_mark: tuple[int, int, float] | None = None
        # Runners this dispatcher started -> the read end of each one's exit pipe, until it is
        # found at its end (see `_rest`).
        self._runner_procs: dict[subprocess.Popen[Any], int | None] = {}
        # Remote workers advertise their daemon's HTTP endpoint. Commands written through it
        # generate the worker's SSE event; its receipt-notification events wake this dispatcher.
        self._event_stores: dict[str, RemoteStore] = {}
        self._worker_event_stores: dict[str, RemoteStore] = {}
        self._event_threads: dict[str, threading.Thread] = {}
        self._wake = threading.Event()
        self._wake_read: int | None = None
        self._wake_write: int | None = None
        self._live_cpu_prev: dict[tuple[str, str], tuple[float, float, dict[int, float] | None]] = {}
        self._live_cpu_ema: dict[tuple[str, str], float] = {}
        # Each local running shard's measured CPU rate (an EMA of its CPU deltas, absent until it
        # has one), for display only: unlike `_live_cpu_ema` it is never seeded from history.
        self._live_cpu_meas: dict[tuple[str, str], float] = {}
        # CPU seconds each local running shard has used so far, summed from the per-tick deltas
        # (so a process that exited keeps counting); for its delivered-work progress.
        self._live_cpu_used: dict[tuple[str, str], float] = {}
        self._credit = ShardCredit()
        self._delivered = DeliveredWindows(self.qcfg.delivered_window_s)
        # Since when each running shard has used next to no CPU (after its ramp); see track_idle.
        self._idle_since: dict[tuple[str, str], float] = {}
        self._lost_since: dict[tuple[str, str], float] = {}
        self._preemptions: dict[tuple[str, str], int] = {}
        self._last_worker_pressure_t: dict[str, float] = {}
        self._pending_remote_kills: dict[tuple[str, str], tuple[str, str]] = {}
        self._prev_psi_full_total: float | None = None
        self._last_psi_evict_t: float = 0.0
        self._prev_throttled: tuple[float, float] | None = None  # (time, throttled_s)
        self._prev_reclaim: tuple[float, dict[str, int]] | None = None  # (time, reclaim_stats)
        self._cg_thrash_streak = 0
        self._reclaim_admission_streak = 0
        self._last_thrash_evict_t: float = 0.0
        self._thrash_streak = 0
        # The last `host_waits` logged, and the ticks since.
        self._host_waits_logged: dict[str, Any] | None = None
        self._host_waits_ticks = HOST_WAITS_EVERY_TICKS
        self._stop = False
        self._protected_prev: tuple[float, float] | None = None  # (time, protected_cpu_s)
        self._queue_cpu = QueueCpuMeter(self.containment.queue_cpu_s)
        # Admission control state (`last_tick.busy`, see `_admission`); read from the last tick
        # published before this dispatcher started, so a restart keeps the episode and the counts.
        self._busy: dict[str, Any] | None = None
        # Per worker, the ids of its restored limits (its state's `limits_restored`) already
        # logged as events: each stays in its state until the worker sees it acknowledged.
        self._limits_logged: dict[str, set[str]] = {}
        # Capabilities (`capabilities.py`): the probes of `[capabilities]`, which this host runs
        # once, on the prober's thread, from the first tick, and which every worker gets in its
        # command; what was last published in the queue's `capabilities` key.
        self._probes: dict[str, str] = dict(config.capabilities)
        self._prober = caps.Prober()
        self._caps_published: dict[str, Any] | None = None

    def _local_capabilities(self) -> tuple[frozenset[str], dict[str, Any] | None]:
        """This host's capabilities (empty while its probes run) and its probe result, if any;
        publishes the probes and the result in the queue's `capabilities` key when they change."""
        if self._probes:
            self._prober.start(self._probes)  # once: the same probes are not probed again
        probed = self._prober.result()
        published = probed.to_dict() if probed is not None else None
        if not self._probes:
            published = {"probes": {}, "has": [], "absent": {}}
        value = {"probes": dict(self._probes), "local": {"name": self.config.queue_local_name, "probed": published}}
        if value != self._caps_published:
            self.store.set_queue_meta(self.queue_name, caps.META_KEY, value)
            self._caps_published = value
        return caps.host_set(published, self._probes), published

    def _restore_limits(self, now: float) -> None:
        """Put back the queue's limits that something outside the queue changed
        (`ContainmentBackend.restore_limits`): one log line and one `limits_restored` event each."""
        for name, old, new in self.containment.restore_limits():
            print(f"queue {self.queue_name}: {name} of the queue's cgroup was {old!r}, restored to {new!r}",
                  file=sys.stderr, flush=True)
            self.events.event("limits_restored", now, file=name, old=old, new=new)

    def _worker_limits_restored(self, worker_states: dict[str, dict[str, Any]], now: float) -> dict[str, list[str]]:
        """Log each limit a worker restored (its state's `limits_restored`, by id) as one
        `limits_restored` event with the worker's name, once, and return the ids to acknowledge
        to each worker (`ack_limits` of its command), after which it drops them."""
        acks: dict[str, list[str]] = {}
        for wname, wstate in worker_states.items():
            restored = wstate.get("limits_restored") or {}
            if not isinstance(restored, dict) or not restored:
                continue
            logged = self._limits_logged.get(wname, set())
            for rid, r in restored.items():
                if rid not in logged and isinstance(r, dict):
                    self.events.event("limits_restored", now, worker=wname, file=r.get("file"), old=r.get("old"),
                                      new=r.get("new"))
            self._limits_logged[wname] = set(restored)
            acks[wname] = sorted(restored)
        for wname in [w for w in self._limits_logged if w not in acks]:
            del self._limits_logged[wname]
        return acks

    def _protected_busy_cores(self, now: float) -> float:
        """Cores used since the last tick by processes the kernel prefers to the shards."""
        used = self.containment.protected_cpu_s()
        if used is None:
            self._protected_prev = None
            return 0.0
        prev, self._protected_prev = self._protected_prev, (now, used)
        if prev is None or now <= prev[0]:
            return 0.0
        return max(0.0, (used - prev[1]) / (now - prev[0]))

    def _cpu_throttled_cores(self, now: float) -> float:
        """Core-equivalents of runnable queue threads throttled by `cpu.max` since the last tick."""
        used = self.containment.queue_cpu_throttled_s()
        if used is None:
            self._prev_throttled = None
            return 0.0
        prev, self._prev_throttled = self._prev_throttled, (now, used)
        if prev is None or now <= prev[0]:
            return 0.0
        return max(0.0, (used - prev[1]) / (now - prev[0]))

    def _reclaim_rates(self, now: float) -> tuple[float, float]:
        """Return `(refault_mib_s, scan_mib_s)` from cgroup `memory.stat` deltas since the last tick."""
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

    def _acquire_lock(self) -> None:
        try:
            self._lock_fh = singleton.acquire(self.config.home / f"dispatcher-{self.queue_name}.lock")
        except singleton.AlreadyRunning as e:
            raise RuntimeError(f"another dispatcher is already running for queue {self.queue_name!r}: {e}") from e
        self._write_lease()
        self._open_run_store()

    def _init_workload_model(self) -> None:
        try:
            workload_cfg = dataclasses.replace(
                self.qcfg, predictor_shadow=self.qcfg.predictor_shadow or self.qcfg.workload_model_collect)
            workload_log = QueueShadowLog(self.config.logs_dir / workload_model.NAMESPACE, self.queue_name)
            self._workload_neighbours = NeighbourTracker(self.config.queue_local_name, workload=True)
            self._workload_switch = PredictorSwitch(
                workload_cfg, weights_path(self.config.home / workload_model.NAMESPACE, self.queue_name),
                lambda line: print(f"{workload_model.NAMESPACE}: {line}", file=sys.stderr, flush=True),
                Calibrator(source=workload_log.path), workload_v2=True,
            )
            self._workload_model_shadow = ShadowRecorder(workload_cfg, self._workload_switch, workload_log)
        except Exception as exc:
            self._workload_switch = None
            self._workload_model_shadow = None
            self._note_workload_failure("initialize", exc)

    def _collection_open(self) -> bool:
        window = self._collection_window
        if window is not None and window.allows_start():
            return True
        if window is not None:
            self._note_workload_failure("collect new starts: " + (window.closed_reason or "closed"), ValueError())
        return False

    def _check_collection_at_start(self, default: dict[str, Any]) -> None:
        if "workload_model" in default and not self._collection_open():
            default.pop("workload_model")

    def _open_run_store(self) -> None:
        """Open the run-data file as its writer and replay the event log (current and previous
        file) into the neighbour tracker, so runs that started before this dispatcher get their
        neighbours, and read back the estimate and shadow predictions each start recorded of the
        runs without an end (`_restored`, taken by the first tick); without the file (network
        filesystem, another writer) runs go to the logs only, said once."""
        restored: dict[tuple[str, str], tuple[int, str, PlanEstimate | None, dict[str, Any] | None]] = {}
        workload_open: dict[tuple[str, str], Any] = {}
        for rec in run_events(log_files(self.events.path, self.config.logs_dir / "archive")[-2:]):
            self._observe_run_event(rec)
            ev, job, shard = rec.get("ev"), rec.get("job"), rec.get("shard")
            if job is None or shard is None:
                continue
            key = (str(job), str(shard))
            if ev == START_EV:
                shadow = rec.get("shadow")
                try:
                    attempt = int(rec.get("attempt") or 0)
                except (TypeError, ValueError):
                    continue
                restored[key] = (attempt, self._neighbours.machine(rec.get("worker")),
                                 PlanEstimate.from_event(rec.get("est")), shadow if isinstance(shadow, dict) else None)
                workload_open.pop(key, None)
                payload = rec.get("workload_model")
                if isinstance(payload, dict) and payload.get("version") == workload_model.VERSION:
                    workload_open[key] = rec
            elif ev in CLOSE_EVS:
                restored.pop(key, None)
                workload_open.pop(key, None)
        if workload_open and self._workload_neighbours is None:
            # Both flags may have been switched off since these starts. Keep receipt handling alive.
            self._init_workload_model()
            if self._workload_neighbours is not None:
                for rec in workload_open.values():
                    self._observe_workload_event(rec)
        for key, rec in workload_open.items():
            attempt, machine, _, _ = restored[key]
            self._hold_workload_shadow(key, attempt, machine, rec["workload_model"])
        self._restored = restored
        if self.log_archive is not None:
            self.log_archive.kick()
        try:
            self.run_store = RunStoreWriter(runs_path(self.config.home, self.queue_name))
        except (RunStoreError, OSError) as e:
            print(f"queue: run-data file not written: {e}", file=sys.stderr, flush=True)

        if self._workload_neighbours is not None:
            try:
                self._workload_run_store = RunStoreWriter(
                    runs_path(self.config.home / workload_model.NAMESPACE, self.queue_name))
            except Exception as exc:
                self._note_workload_failure("open training store", exc)

    def _observe_run_event(self, rec: dict[str, Any]) -> None:
        self._neighbours.observe(rec)
        self._observe_workload_event(rec)

    def _observe_live_event(self, rec: dict[str, Any]) -> None:
        """Record memory incidents for the monitor, without replaying them on restart."""
        self._observe_run_event(rec)
        ev, reason = rec.get("ev"), rec.get("reason")
        pressure = {"cgroup_oom", "host_floor", "cgroup_floor", "cgroup_thrash", "cgroup_psi"}
        if not ((ev in {"preempt", "kill"} and reason in pressure)
                or (ev == "end" and rec.get("queue_oom"))):
            return
        try:
            job, shard = rec.get("job"), rec.get("shard")
            host = rec.get("worker") or "local"
            reservation = rec.get("bound_gib")
            peak = rec.get("peak_gib")
            observed = rec.get("mem_gib")
            detail = (f"queue {self.queue_name}: {reason or 'queue_oom'} {job}/{shard} on {host}; "
                      f"reservation={reservation} GiB, peak={peak} GiB, current={observed} GiB")
            key = f"queue_memory_event:{self.queue_name}:{job}:{shard}:{rec.get('t')}:{ev}"
            self.store.create_alert(kind="queue_memory_event", dedup_key=key, detail=detail)
        except Exception as exc:
            print(f"queue {self.queue_name}: could not record memory incident: {exc}", file=sys.stderr, flush=True)

    def _observe_workload_event(self, rec: dict[str, Any]) -> None:
        if self._workload_neighbours is not None:
            try:
                # Workload admission may use this neighbour even when its training snapshot
                # was withheld. Use the validated manifest fields already in the start event.
                tokens = None
                if self.qcfg.workload_identity and rec.get("ev") == START_EV and rec.get("key_workload"):
                    profile = str(rec.get("key_family", "")).removeprefix("profile:")
                    if self.qcfg.workload_enabled(profile):
                        tokens = workload_model.model_tokens(rec)
                self._workload_neighbours.observe(rec, workload_tokens=tokens)
            except Exception as exc:
                self._note_workload_failure("observe start or outcome", exc)

    def _hold_workload_shadow(self, key: tuple[str, str], attempt: int, machine: str, payload: Any) -> None:
        if (self._workload_model_shadow is not None and isinstance(payload, dict)
                and payload.get("version") == workload_model.VERSION):
            prediction = payload.get("shadow")
            if isinstance(prediction, dict):
                try:
                    self._workload_model_shadow.hold(key, attempt, machine, prediction)
                except Exception as exc:
                    self._note_workload_failure("retain prediction", exc)

    def _end_model_shadows(self, key: tuple[str, str], attempt: int, **result: Any) -> None:
        self._shadow.end(key, attempt, **result)
        if self._workload_model_shadow is not None:
            try:
                self._workload_model_shadow.end(key, attempt, **result)
            except Exception as exc:
                self._note_workload_failure("score outcome", exc)

    def _store_run(self, line: dict[str, Any]) -> None:
        """Store the finished run in each enabled training stream."""
        if self.run_store is not None:
            self._append_run(self.run_store, self._neighbours, line, "_run_store_failed")
        if (self._workload_run_store is not None and self._workload_neighbours is not None
                and self._workload_neighbours.has_workload_start(line)):
            try:
                self._append_run(self._workload_run_store, self._workload_neighbours, line,
                                 "_workload_run_store_failed")
            except Exception as exc:
                self._note_workload_failure("write training record", exc)

    def _append_run(self, writer: RunStoreWriter, tracker: NeighbourTracker, line: dict[str, Any],
                    failure_attr: str) -> None:
        rec = record_from_series(line, tracker)
        if rec is None:
            if tracker.workload:
                self.events.event("workload_training_drop", float(line["t"]), job=line["job"], shard=line["shard"],
                                  attempt=line["attempt"], reason="missing compatible start or series")
            return
        try:
            stored = writer.append(rec)
            if tracker.workload and not stored:
                self.events.event("workload_training_drop", float(line["t"]), job=line["job"], shard=line["shard"],
                                  attempt=line["attempt"], reason="run-store slot capacity")
            setattr(self, failure_attr, False)
        except OSError as e:
            if not getattr(self, failure_attr):
                print(f"queue: run-data file write failed: {e}", file=sys.stderr, flush=True)
            setattr(self, failure_attr, True)

    @staticmethod
    def _tokens(spec: dict[str, Any]) -> list[str]:
        """The shard command's full normalized tokens, for its `start` event and series line."""
        return normalize_cmd_tokens(spec["cmd"])

    def foreign_running_shards(self) -> dict[str, int]:
        """Running shards started by a dispatcher on another host, by host. This dispatcher
        cannot see their processes and would take them for lost. Remote `queue worker` shards
        (`worker:<name>`) are owned by this dispatcher and excluded."""
        here = socket.gethostname()
        hosts: dict[str, int] = {}
        for job in self.store.list_jobs(queue_name=self.queue_name, active_only=True, limit=10000):
            for sh in job.get("shards") or []:
                host = sh.get("attempt_host")
                if (
                    sh.get("state") == "running"
                    and host
                    and host != here
                    and not str(host).startswith(REMOTE_HOST_PREFIX)
                ):
                    hosts[host] = hosts.get(host, 0) + 1
        return hosts

    def _write_lease(self) -> None:
        self.store.set_queue_meta(
            self.queue_name,
            "dispatcher_lease",
            {
                "host": socket.gethostname(),
                "boot": boot_id(),
                "pid": os.getpid(),
                "containment": self.containment.name,
                "t": now_ts(),
            },
        )

    def _wake_serve(self) -> None:
        """Wake the dispatcher for a remote receipt, or its own shutdown."""
        self._wake.set()
        if self._wake_write is not None:
            try:
                os.write(self._wake_write, b"w")
            except (BlockingIOError, OSError):
                pass

    def _event_store(self, url: str) -> RemoteStore:
        client = self._event_stores.get(url)
        if client is None:
            config = dataclasses.replace(self.config, url=url)
            client = self._event_stores[url] = RemoteStore(config, url)
        return client

    def _sync_worker_events(self, workers: dict[str, dict[str, Any]]) -> None:
        """Track each online worker's event daemon and subscribe once per distinct endpoint."""
        current: dict[str, RemoteStore] = {}
        for wname, state in workers.items():
            url = state.get("events_url")
            if not isinstance(url, str) or not url.startswith(("http://", "https://")):
                continue
            client = self._event_store(url)
            current[wname] = client
            if url in self._event_threads:
                continue

            def _watch(remote: RemoteStore = client, endpoint: str = url) -> None:
                failed = False

                def connected() -> None:
                    nonlocal failed
                    failed = False
                    self._wake_serve()

                while not self._stop:
                    try:
                        # Connecting also reconciles durable receipts whose event preceded the
                        # subscription; a receipt-bearing next tick is never missed on reconnect.
                        for ev in remote.stream_events(timeout=20.0, on_connect=connected):
                            if self._stop:
                                return
                            key = ev.get("key")
                            if (ev.get("method") == "set_queue_meta" and isinstance(key, str)
                                    and ev.get("queue_name") in (None, self.queue_name)
                                    and key.startswith(REMOTE_HOST_PREFIX) and key.endswith(":receipt")):
                                self._wake_serve()
                        failed = False
                    except Exception as exc:
                        # A dead endpoint fails every reconnect. Report the first failure of each
                        # connected period, without replacing the durable heartbeat fallback.
                        if not failed:
                            failed = True
                            try:
                                print(f"queue {self.queue_name}: receipt event stream {endpoint} failed; "
                                      f"reconnecting: {exc!r}", file=sys.stderr, flush=True)
                            except (OSError, ValueError):
                                pass
                    if not self._stop:
                        time.sleep(2.0)

            thread = threading.Thread(target=_watch, name=f"dispatcher-receipts-{len(self._event_threads)}", daemon=True)
            self._event_threads[url] = thread
            thread.start()
        self._worker_event_stores = current

    def _set_worker_cmd(self, wname: str, cmd: dict[str, Any]) -> None:
        """Persist and announce a command through its worker's daemon when one is advertised."""
        event_store = self._worker_event_stores.get(wname)
        if event_store is not None:
            try:
                event_store.set_queue_meta(queue_name=self.queue_name, key=worker_cmd_key(wname), value=cmd)
                return
            except (StoreBusy, RuntimeError, OSError):
                # The ordinary state write remains authoritative if event delivery is unavailable;
                # the worker's heartbeat still reconciles it. Repeating the same value is idempotent
                # if the daemon wrote it but its response was lost.
                pass
        self.store.set_queue_meta(queue_name=self.queue_name, key=worker_cmd_key(wname), value=cmd)

    def _reap_runners(self) -> None:
        """Forget runners that exited (reaping them), closing their exit pipes."""
        for p, exit_fd in list(self._runner_procs.items()):
            if p.poll() is not None:
                if exit_fd is not None:
                    os.close(exit_fd)
                del self._runner_procs[p]

    def _rest(self, interval_s: float) -> None:
        """Wait for a local runner exit, a remote receipt event, or the tick fallback."""
        start = time.monotonic()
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
            for p, exit_fd in self._runner_procs.items():
                if exit_fd is not None:
                    sel.register(exit_fd, selectors.EVENT_READ, p)
            ended = sel.select(max(MIN_REST_S, interval_s))
        local_ended = False
        for key, _ in ended:
            if key.data is None:
                try:
                    while os.read(wake_read, 4096):
                        pass
                except (BlockingIOError, OSError):
                    pass
                self._wake.clear()
                continue
            local_ended = True
            exit_fd = self._runner_procs.get(key.data)
            if exit_fd is not None:
                os.close(exit_fd)
                self._runner_procs[key.data] = None
        if local_ended:
            time.sleep(max(0.0, MIN_REST_S - (time.monotonic() - start)))

    def _release_lock(self) -> None:
        for p in self._runner_procs:
            if p.poll() is None:
                try:
                    p.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    pass
        for exit_fd in self._runner_procs.values():
            if exit_fd is not None:
                os.close(exit_fd)
        self._runner_procs.clear()
        if self.run_store is not None:
            self.run_store.close()
            self.run_store = None
        if self._workload_run_store is not None:
            try:
                self._workload_run_store.close()
            except Exception as exc:
                self._note_workload_failure("close training store", exc)
            self._workload_run_store = None
        self._predictor_switch.close()
        if self._workload_switch is not None:
            try:
                self._workload_switch.close()
            except Exception as exc:
                self._note_workload_failure("close weights", exc)
        try:
            self.store.delete_queue_meta(self.queue_name, "dispatcher_lease")
        except Exception:
            pass
        try:
            singleton.release(self._lock_fh)
        except Exception:
            pass
        self._lock_fh = None

    def _start_service(self, sname: str, sspec: dict[str, Any]) -> bool:
        """Run a managed service's start command outside every shard; True if it ran."""
        cmd = [str(c) for c in (sspec.get("cmd") or [])]
        if not cmd:
            return False
        env = dict(os.environ)
        for k in (self.graph.dispatcher_unset_env() if self.graph else []):
            env.pop(k, None)
        for k, v in (sspec.get("env") or {}).items():
            env[str(k)] = str(v)
        self._service_started_at[sname] = time.time()
        try:
            subprocess.run(
                cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                start_new_session=True, timeout=10.0, check=False,
            )
            return True
        except Exception:
            return False

    def _start_managed_services(self) -> None:
        """Start the managed services (project-declared and queue-config ones) outside shard containment."""
        for sname, sspec in self._managed.items():
            if not self._start_service(sname, sspec) and not sspec.get("optional", True):
                raise RuntimeError(f"failed to start required queue service {sname!r}")

    def _ensure_services(self, table: list[tuple[int, int, int, str]], shard_pgids: set[int], now: float) -> None:
        """Start a managed service again when no process of it runs outside the shards (a
        shard's clients of the same name do not count), at most once a minute, with an alert."""
        for sname, sspec in self._managed.items():
            names = self._service_names.get(sname)
            if not names or now - self._service_started_at.get(sname, 0.0) < SERVICE_RESTART_S:
                continue
            want = {n[:15] for n in names}
            if any(comm[:15] in want and pgid not in shard_pgids for _, _, pgid, comm in table):
                continue
            self._start_service(sname, sspec)
            self.store.create_alert(
                kind="service_restarted",
                dedup_key=f"service_restarted:{self.queue_name}:{sname}:{int(now // 600)}",
                detail=f"queue {self.queue_name!r}: service {sname!r} was not running; started it again",
            )

    def _services_mem_gib(self, table: list[tuple[int, int, int, str]], shard_pgids: set[int]) -> dict[str, float]:
        """Current private memory of each shared service with everything it runs (a compile
        server's compilers count here, not in any shard). Processes inside running shards are
        skipped, since a service's clients run there under the same name."""
        return {
            sname: round(named_tree_private_gib(names, exclude_pgids=shard_pgids, table=table), 3)
            for sname, names in self._service_names.items()
        }

    @staticmethod
    def _workload_fields(spec: dict[str, Any], *, attempt: int | None = None) -> dict[str, Any]:
        if "key_workload" not in spec:
            return {}
        fields = {name: spec[name] for name in ("key_workload", "workload", "key_exact", "key_family")}
        if attempt is not None:
            fields["attempt"] = attempt
        if "inputs_size" in spec:
            fields["inputs_size"] = spec["inputs_size"]
        return fields

    @staticmethod
    def _build_completion_fields(
        spec: dict[str, Any], rec: dict[str, Any], *, success: bool,
    ) -> dict[str, Any]:
        if spec.get("kind") != "build":
            return {}
        fields = {}
        if success and type(rec.get("work_done")) is bool:
            fields["work_done"] = rec["work_done"]
        if spec.get("key_workload"):
            fields["censored"] = not success
            if isinstance(rec.get("memory_v1"), dict):
                fields["memory_v1"] = rec["memory_v1"]
            if success:
                for key in ("build_mode", "built_modules"):
                    if key in rec:
                        fields[key] = rec[key]
        return fields

    def _log_series(
        self,
        now: float,
        job: dict[str, Any],
        sh: dict[str, Any],
        spec: dict[str, Any],
        attempt: int,
        rec: dict[str, Any],
        *,
        worker: str | None,
        rc: int,
        state: str,
        wall_s: float,
        peak_gib: float,
    ) -> None:
        """Write a finished run's resource series (from its receipt) to the series log and its
        record to the run-data file; the series goes nowhere else (neither the event log nor
        the store)."""
        series = rec.get("series")
        if not isinstance(series, dict):
            return
        fields: dict[str, Any] = {"key_exact": spec["key_exact"], "key_family": spec["key_family"]}
        if spec.get("inputs_size"):
            fields["inputs_size"] = spec["inputs_size"]
        fields.update(self._workload_fields(spec))
        if spec.get("kind") == "build":
            fields.update(self._build_completion_fields(spec, rec, success=state == "done" and rc == 0))
        elif type(rec.get("work_done")) is bool and rc == 0:
            fields["work_done"] = rec["work_done"]
        if isinstance(rec.get("memory_v1"), dict):
            fields["memory_v1"] = rec["memory_v1"]
        line = self.series_log.run(
            now, job=job["id"], shard=sh["shard_id"], attempt=attempt, worker=worker, who=job["who"],
            kind=spec.get("kind"), cores=spec["cores"],
            wall_s=round(wall_s, 3), exit=rc, state=state, peak_gib=round(peak_gib, 4), mean_gib=rec.get("mean_gib"),
            peak_at_s=rec.get("peak_at_s"),
            started_at=sh.get("started_at"), series=series, tokens=self._tokens(spec), **_nfs_fields(rec),
            **fields,
        )
        self._store_run(line)

    def _attempt_paths(self, job_id: str, shard_id: str, attempt_n: int) -> tuple[Path, Path, Path, Path]:
        safe_sh = "".join(c if c.isalnum() or c in "-_." else "_" for c in shard_id)
        base = self.attempts_dir / job_id
        token_p = base / f"{safe_sh}.{attempt_n}.token.json"
        claim_p = base / f"{safe_sh}.{attempt_n}.claim.json"
        receipt_p = base / f"{safe_sh}.{attempt_n}.receipt.json"
        log_p = self.logs_dir / job_id / f"{safe_sh}.{attempt_n}.log"
        return token_p, claim_p, receipt_p, log_p

    def _build_shard_env(
        self, job: dict[str, Any], cand: CandidateShard, attempt_n: int, token: str, out_dir: Path | None
    ) -> dict[str, str]:
        shard_env = dict(cand.spec.get("env") or {})
        jobs_s = str(cand.spec["cores"])
        # Default runtime thread-pool hints from declared cores so shards do not spawn
        # full-host thread pools (explicit shard `env` overrides always win).
        for var in DEFAULT_THREAD_ENV_VARS:
            shard_env.setdefault(var, jobs_s)
        shard_env.update({
            "QUEUE_ID": job["id"],
            "QUEUE_SHARD": cand.shard_id,
            "QUEUE_ATTEMPT": str(attempt_n),
            "QUEUE_JOBS": jobs_s,
            "QUEUE_TOKEN": token,
            # Legacy env aliases for scripts expecting VQ_*
            "VQ_ID": job["id"],
            "VQ_SHARD": cand.shard_id,
            "VQ_JOBS": jobs_s,
        })
        if out_dir is not None:
            shard_env["QUEUE_OUT"] = str(out_dir)
            shard_env["VQ_OUT"] = str(out_dir)
        return shard_env

    def _spawn_shard(self, job: dict[str, Any], cand: CandidateShard, bound_gib: float, now: float,
                     shadow: dict[str, Any] | None, default: dict[str, Any], history: History, *,
                     bind_host: str | None = None) -> None:
        """Start a shard on the local host. `bind_host`: the host the job is bound to by this start,
        its first (`jobs.host`)."""
        sh_row = next(s for s in job["shards"] if s["shard_id"] == cand.shard_id)
        attempt_n = int(sh_row["attempts"]) + 1
        token = f"{job['id']}-{cand.shard_id}-{attempt_n}-{uuid.uuid4().hex[:6]}"
        token_p, claim_p, receipt_p, log_p = self._attempt_paths(job["id"], cand.shard_id, attempt_n)
        out_dir = token_p.parent / f"{cand.shard_id}.{attempt_n}.out"
        out_dir.mkdir(parents=True, exist_ok=True)
        log_p.parent.mkdir(parents=True, exist_ok=True)

        cap_gib = shard_mem_cap_gib(cand.peak_gib, cand.spec.get("mem_cap_gib"), self.qcfg)
        unit = self.containment.create_unit(token, mem_cap_gib=cap_gib, cores=float(cand.spec["cores"]))
        shard_env = self._build_shard_env(job, cand, attempt_n, token, out_dir)

        token_payload = {
            "token": token,
            "job_id": job["id"],
            "shard_id": cand.shard_id,
            "attempt": attempt_n,
            "cmd": cand.spec["cmd"],
            "cwd": cand.spec["cwd"],
            "cores": cand.spec["cores"],
            "nice": self.qcfg.nice_by_prio.get(effective_prio(job), 12),
            "timeout_s": self.qcfg.shard_timeout_s(cand.spec.get("timeout_s")),
            "tree_prepare_timeout_s": self.qcfg.tree_prepare_timeout_s,
            "tree_max_files": self.qcfg.tree_max_files,
            **self._archive_fields(job, cand.spec),
            **self._writes_back_fields(job, cand.spec, attempt_n, home=True),
            "reap_grace_s": self.qcfg.reap_grace_s,
            "who": job["who"],
            "env": shard_env,
            "unset_env": list(cand.spec.get("unset_env") or []),
            "claim_path": str(claim_p),
            "receipt_path": str(receipt_p),
            "log_path": str(log_p),
            "unit": unit,
        }
        atomic_write_text(token_p, json.dumps(token_payload))

        spawn_env = dict(os.environ)
        if self.graph:
            for k in self.graph.dispatcher_unset_env():
                spawn_env.pop(k, None)
        pkg_src = str(Path(__file__).resolve().parents[2])
        existing_pp = spawn_env.get("PYTHONPATH", "")
        pp_parts = [p for p in existing_pp.split(os.pathsep) if p]
        if pkg_src not in pp_parts:
            spawn_env["PYTHONPATH"] = os.pathsep.join([pkg_src, *pp_parts]) if pp_parts else pkg_src

        # The runner keeps the write end of its exit pipe open until it exits (see `_rest`).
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

        self._check_collection_at_start(default)
        self.events.event(
            "start", now, job=job["id"], shard=cand.shard_id, attempt=attempt_n, who=job["who"],
            team=job.get("team", "default"), prio=effective_prio(job), cores=cand.spec["cores"],
            **default, cap_gib=round(cap_gib, 2),
            waited_s=round(max(0.0, now - cand.ready_at), 1),
            unprofiled=bool(cand.spec.get("unprofiled")), backend=self.containment.name,
            tokens=self._tokens(cand.spec), tree="home",
            **self._start_fields(cand, bound_gib, attempt_n, shadow, history),
        )
        self._credit.start((job["id"], cand.shard_id), now)
        self._live_cpu_used.pop((job["id"], cand.shard_id), None)
        self._live_cpu_meas.pop((job["id"], cand.shard_id), None)
        self._live_units[(job["id"], cand.shard_id)] = {
            "unit": unit,
            "typical_gib": cand.typical_gib,
            "bound_gib": bound_gib,
            "cap_gib": cap_gib,
            "token": token,
            "claim_path": str(claim_p),
            "receipt_path": str(receipt_p),
            "log_path": str(log_p),
            "attempt": attempt_n,
        }

        self.store.update_job_state(
            job_id=job["id"],
            state="running",
            started_at=now,
            host=bind_host,
            shards=[{
                "shard_id": cand.shard_id,
                "state": "running",
                "attempts": attempt_n,
                "log_path": str(log_p),
                "started_at": now,
                "blocked_why": None,
                "attempt_token": token,
                "attempt_host": socket.gethostname(),
                "tree": "home",
            }],
            build_hosts=[r for r in [self._build_row(job, cand.shard_id, "running", LOCAL_HOST, now, "home")] if r],
        )

    def _dispatch_remote_shard(
        self,
        job: dict[str, Any],
        cand: CandidateShard,
        bound_gib: float,
        worker_name: str,
        worker_state: dict[str, Any],
        now: float,
        shadow: dict[str, Any] | None,
        default: dict[str, Any],
        history: History,
        *,
        bind_host: str | None = None,
    ) -> dict[str, Any]:
        """Assign a shard to a remote `queue worker` and return its declarative `run` spec.
        `bind_host`: the host the job is bound to by this start, its first (`jobs.host`)."""
        sh_row = next(s for s in job["shards"] if s["shard_id"] == cand.shard_id)
        attempt_n = int(sh_row["attempts"]) + 1
        token = f"{job['id']}-{cand.shard_id}-{attempt_n}-{uuid.uuid4().hex[:6]}"
        safe_sh = "".join(c if c.isalnum() or c in "-_." else "_" for c in cand.shard_id)

        if self.qcfg.remote_dir:
            rbase = Path(self.qcfg.remote_dir).expanduser()
            log_p = rbase / "logs" / self.queue_name / job["id"] / f"{safe_sh}.{attempt_n}.log"
            out_dir: Path | None = rbase / "out" / self.queue_name / job["id"] / f"{safe_sh}.{attempt_n}.out"
            shared_io = True
        else:
            _, _, _, log_p = self._attempt_paths(job["id"], cand.shard_id, attempt_n)
            out_dir = None
            shared_io = False

        cap_gib = shard_mem_cap_gib(cand.peak_gib, cand.spec.get("mem_cap_gib"), self.qcfg)
        shard_env = self._build_shard_env(job, cand, attempt_n, token, out_dir)
        run_spec: dict[str, Any] = {
            "token": token,
            "job_id": job["id"],
            "shard_id": cand.shard_id,
            "attempt": attempt_n,
            "cmd": cand.spec["cmd"],
            "cwd": cand.spec["cwd"],
            "cores": cand.spec["cores"],
            "nice": self.qcfg.nice_by_prio.get(effective_prio(job), 12),
            "timeout_s": self.qcfg.shard_timeout_s(cand.spec.get("timeout_s")),
            "tree_prepare_timeout_s": self.qcfg.tree_prepare_timeout_s,
            "tree_max_files": self.qcfg.tree_max_files,
            **self._archive_fields(job, cand.spec),
            "reap_grace_s": self.qcfg.reap_grace_s,
            "cap_gib": cap_gib,
            "who": job["who"],
            "env": shard_env,
            # The project's variables the submitter did not have: the worker's own never reach the job.
            "unset_env": list(cand.spec.get("unset_env") or []),
            "shared_io": shared_io,
            "log_path": str(log_p) if shared_io else None,
            "out_dir": str(out_dir) if (shared_io and out_dir is not None) else None,
        }
        snapshot = None
        if cand.tree == "host":
            # The worker runs it in its copy of the workspace (`workspace` mapped to its host tree).
            run_spec["tree"] = "host"
            run_spec["workspace"] = str(job["manifest"].get("workspace") or "")
            snapshot = (worker_state.get("trees") or {}).get(job["id"])
            # One snapshot per job and host: the tree is synced (or reused, `mirror.ensure_tree`)
            # until a build of the job has finished in it (`build_hosts`: its outputs are there);
            # after that a shard uses that tree and snapshot or none (a lost tree is never synced
            # afresh under the outputs recorded there: the attempt exits TREE_UNUSABLE_EXIT, the
            # outputs there are dropped, and the next build there syncs it again).
            run_spec["tree_sync"] = not any(
                r["state"] == "done" and r["host"] == worker_name for r in job.get("build_hosts") or [])
            run_spec["snapshot"] = snapshot
            if isinstance(job["manifest"].get("source"), dict):  # a worker with a git URL runs it in a checkout
                run_spec["source"] = {k: v for k, v in job["manifest"]["source"].items()
                                      if k in ("project", "commit", "tree", "root")}
                run_spec.update(self._writes_back_fields(job, cand.spec, attempt_n, home=False))
            if job["manifest"].get("persistent_tree"):  # the worker may run it in a generation (`generations`)
                run_spec["persistent_tree"] = {
                    "packages": sorted({str(s["cwd"]) for s in job["manifest"]["shards"] if s.get("kind") == "build"}),
                    "queue_env": [v for v in DEFAULT_THREAD_ENV_VARS if v not in (cand.spec.get("env") or {})],
                }

        self._check_collection_at_start(default)
        self.events.event(
            "start", now, job=job["id"], shard=cand.shard_id, attempt=attempt_n, who=job["who"],
            team=job.get("team", "default"), prio=effective_prio(job), cores=cand.spec["cores"],
            **default, cap_gib=round(cap_gib, 2),
            waited_s=round(max(0.0, now - cand.ready_at), 1),
            unprofiled=bool(cand.spec.get("unprofiled")), backend=str(worker_state.get("containment") or "remote"), worker=worker_name,
            tokens=self._tokens(cand.spec), tree=cand.tree, snapshot=snapshot,
            **self._start_fields(cand, bound_gib, attempt_n, shadow, history),
        )
        self._credit.start((job["id"], cand.shard_id), now)
        self._live_units[(job["id"], cand.shard_id)] = {
            "unit": {"backend": "remote", "token": token, "worker": worker_name},
            "typical_gib": cand.typical_gib,
            "bound_gib": bound_gib,
            "cap_gib": cap_gib,
            "token": token,
            "log_path": str(log_p),
            "attempt": attempt_n,
            "worker": worker_name,
        }
        self.store.update_job_state(
            job_id=job["id"],
            state="running",
            started_at=now,
            host=bind_host,
            shards=[{
                "shard_id": cand.shard_id,
                "state": "running",
                "attempts": attempt_n,
                "log_path": str(log_p),
                "started_at": now,
                "blocked_why": None,
                "attempt_token": token,
                "attempt_host": f"{REMOTE_HOST_PREFIX}{worker_name}",
                "tree": cand.tree,
            }],
            build_hosts=[r for r in [self._build_row(job, cand.shard_id, "running", worker_name, now, cand.tree)] if r],
        )
        return run_spec

    def _record_shard_history(self, spec: dict[str, Any], now: float, **result: Any) -> None:
        self.store.record_shard_history(
            queue_name=self.queue_name, key_exact=spec["key_exact"], key_family=spec["key_family"],
            key_workload=spec.get("key_workload"), **result,
        )
        if self._workload_reservation_shadow is not None:
            try:
                self._workload_reservation_shadow.observe(spec, now, result)
            except Exception as exc:
                self._disable_workload_shadow(exc)

    def _note_workload_failure(self, operation: str, exc: Exception) -> None:
        if operation in self._workload_failures:
            return
        self._workload_failures.add(operation)
        try:
            print(f"queue {self.queue_name}: workload model could not {operation} ({type(exc).__name__})",
                  file=sys.stderr, flush=True)
        except (OSError, ValueError):
            pass

    def _disable_workload_shadow(self, exc: Exception) -> None:
        self._workload_reservation_shadow = None
        try:
            print(f"queue {self.queue_name}: workload reservation shadow disabled ({type(exc).__name__})",
                  file=sys.stderr, flush=True)
        except (OSError, ValueError):
            pass  # The diagnostic must not interrupt a production transition.

    @staticmethod
    def _default_event(history: History, spec: dict[str, Any]) -> dict[str, Any]:
        """The `start` event's fields of the default's estimate for `spec`, whatever the scheduler
        planned with: the model's training input (`RunRecord.default`, `predictor.default_estimate`)."""
        typical, bound, cores, exp_s = default_estimate(history, spec)
        return {"need_cores": cores, "typical_gib": typical, "bound_gib": bound, "expected_s": exp_s,
                "mean_gib": history.mem_mean_gib(history.memory_key(spec), spec["key_family"])}

    def _plan_estimator(self, pred: Predictor, src: str, history: History, attempts: dict[tuple[str, str], int],
                        stats: dict[str, Any], *, workload: bool = False) -> Any:
        """The estimate of a shard not started yet on a worker for `plan()` this tick, from `pred`
        (source `src`), made once per shard and worker while the shard waits (`_est_memo`): kept
        under the shard, its attempt, the machine, the weights' version and the version of the
        history it is made from (`History.inputs_version`), so that a tick estimates only the
        shards new to it (or in a new attempt, or whose command or family has new runs) and all
        after new weights. The default is the same on every worker. The model rolls beside the
        shards running on the worker in the tick of the roll; the calibrator's margins are applied
        after the memo (a change of them recalibrates the kept roll, without a new roll). A roll
        that raises gives that shard the default's estimate (`default (error)`), said once.
        `stats` counts the rolls, the memo's hits and the milliseconds the rolls took. Running
        shards are not estimated: their remaining time is the one their start estimate gives
        (`RunningShardView.remaining_s`). Work per (shard, worker) asked: one history version and
        one dictionary lookup; a roll only on a miss."""
        local_name = self.config.queue_local_name
        neighbours: dict[str, list[tuple[str, ...]]] = {}
        switch = self._workload_switch if workload else self._predictor_switch
        assert switch is not None
        stamp = switch.weights_stamp
        tracker = self._workload_neighbours if workload else self._neighbours
        assert tracker is not None
        old_memo = self._workload_est_memo if workload else self._est_memo
        # Keep the estimates of the shards that still wait, in their attempt, under these weights.
        memo = {k: v for k, v in old_memo.items()
                if k[0] == stamp and attempts.get((k[1], k[2])) == k[3]}
        if workload:
            self._workload_est_memo = memo
        else:
            self._est_memo = memo

        def estimate_spec(cand: CandidateShard) -> dict[str, Any]:
            if not workload and history.memory_key(cand.spec) != cand.spec["key_exact"]:
                return {**cand.spec, "key_workload": None}
            return cand.spec

        def default_of(cand: CandidateShard, why: str) -> PlanEstimate:
            spec = estimate_spec(cand)
            key = (stamp, cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), why,
                   history.shard_inputs_version(spec))
            got = memo.get(key)
            if got is None:
                got = default_plan_estimate(history, spec)
                if why != "default":
                    got = dataclasses.replace(got, src=why)
                memo[key] = got
            return got

        if not isinstance(pred, ModelPredictor):
            return lambda cand, worker: default_of(cand, src)
        margins = pred.calibrator.margins(pred.now)

        def estimate(cand: CandidateShard, worker: str | None) -> PlanEstimate:
            machine = local_name if worker in (None, LOCAL_WORKER_NAME) else str(worker)
            spec = estimate_spec(cand)
            key = (stamp, cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), machine,
                   history.shard_inputs_version(spec))
            try:
                got = memo.get(key)
                if got is not None:
                    stats["memo_hits"] += 1
                    raw, at_margins, est = got
                    if at_margins != margins:
                        calibrated = pred.from_roll(raw, spec)
                        est = dataclasses.replace(calibrated, roll_neighbours=est.roll_neighbours) if workload else calibrated
                        memo[key] = (raw, margins, est)
                    return est
                if machine not in neighbours:
                    neighbours[machine] = tracker.running(machine, ("", ""))
                model_spec = workload_model.default_spec(spec) if workload else spec
                d = default_estimate(history, model_spec)
                t0 = time.perf_counter()
                try:
                    tokens = workload_model.identity(spec)["tokens"] if workload else self._tokens(spec)
                    raw = pred.roll(spec, tokens, machine, neighbours[machine], d)
                finally:
                    stats["rolls"] += 1
                    stats["ms"] += (time.perf_counter() - t0) * 1000.0
                est = pred.from_roll(raw, spec)
                if workload:
                    est = dataclasses.replace(est, roll_neighbours=tuple(neighbours[machine]))
                memo[key] = (raw, margins, est)
                return est
            except Exception as e:  # never fail a tick over a prediction
                if str(e) != self._roll_failed:
                    print(f"queue {self.queue_name}: model estimate failed, the default applies: {e!r}",
                          file=sys.stderr, flush=True)
                self._roll_failed = str(e)
                return default_of(cand, "default (error)")

        return estimate

    def _workload_start_payload(
        self, history: History, cand: CandidateShard, machine: str, key: tuple[str, str], now: float,
        tagged: bool, legacy_estimate: Any, workload_estimate: Any,
    ) -> dict[str, Any] | None:
        """Collect canonical training and optional scoring for a selected start."""
        try:
            canonical = workload_model.default_spec(cand.spec)
            payload = {**workload_model.identity(cand.spec), **self._default_event(history, canonical),
                       "history_rows": history.exact_runs(cand.spec["key_workload"]), "machine": machine}
        except Exception as exc:
            self._note_workload_failure("collect training inputs", exc)
            return None

        legacy = cand.start_estimate(cand.bound_gib)
        payload["legacy_est"] = legacy.to_event()
        workload_raw = None
        roll_neighbours = None
        try:
            if tagged:
                legacy = legacy_estimate(cand, cand.worker)
                payload["legacy_est"] = legacy.to_event()
            if workload_estimate is not None:
                proposed = workload_estimate(cand, cand.worker)
                payload["workload_est"] = dataclasses.replace(
                    proposed, cores=legacy.cores, expected_s=legacy.expected_s,
                ).to_event()
                workload_raw = proposed.raw
                roll_neighbours = proposed.roll_neighbours
        except Exception as exc:
            self._note_workload_failure("compare planned reservations", exc)
        try:
            assert self._workload_neighbours is not None and self._workload_model_shadow is not None
            if workload_raw is None:
                roll_neighbours = tuple(self._workload_neighbours.running(machine, key))
            if roll_neighbours is not None:
                payload["neighbours"] = roll_neighbours
                prediction = self._workload_model_shadow.predict(
                    machine, cand.spec, payload["tokens"], roll_neighbours,
                    history, now, raw=workload_raw, default_spec=canonical,
                )
                if prediction is not None:
                    payload["shadow"] = prediction
        except Exception as exc:
            self._note_workload_failure("collect shadow prediction", exc)
        return payload

    def _start_fields(self, cand: CandidateShard, bound_gib: float, attempt: int,
                      shadow: dict[str, Any] | None, history: History) -> dict[str, Any]:
        """Freeze the estimate `cand` starts with (`_start_est`) and give the `start` event's fields
        that record it: `est`, `private_shadow` (the private reservation, flag or not), and `shadow`
        when the model shadow predicted for this start."""
        est = cand.start_estimate(bound_gib)
        self._start_est[(cand.job_id, cand.shard_id)] = (attempt, est)
        out: dict[str, Any] = {"est": est.to_event(), **self._workload_fields(cand.spec),
                               "private_shadow": self._private_shadow_event(history, cand, bound_gib)}
        if cand.spec.get("key_workload") and cand.spec.get("kind") == "build":
            out["kind"] = "build"
        if cand.pin is not None:  # its job's pin: the only host it may be placed on
            out["pin"] = self._host_label(cand.pin)
        if cand.placed is not None:  # the plan's choice of its host (`scheduler.plan`, placement)
            out["placed"] = {**cand.placed, "host": self._host_label(cand.placed["host"]),
                             "finish_s": {self._host_label(h): v for h, v in cand.placed["finish_s"].items()}}
        if shadow is not None:
            out["shadow"] = shadow
        return out

    def _private_shadow_event(self, history: History, cand: CandidateShard, bound_gib: float) -> dict[str, Any]:
        """The private profile beside the reservation this start used. A failure is recorded
        and does not stop the start."""
        src = cand.est.src if cand.est is not None else None
        try:
            return history.private_shadow(cand.spec, bound_gib, src)
        except Exception as exc:
            return {"status": "error", "error_type": type(exc).__name__,
                    "typical_gib": None, "bound_gib": None, "source": None, "checkout": None,
                    "mapped_gib": None, "actual_bound_gib": bound_gib, "actual_src": src}

    def _running_est(self, key: tuple[str, str], attempt: int, spec: dict[str, Any], history: History) -> PlanEstimate:
        """The estimate a running shard's attempt started with: frozen at its start, read back after
        a restart, else (a start the log does not hold) the default's, frozen from now."""
        got = self._start_est.get(key)
        if got is not None and got[0] == attempt:
            return got[1]
        back = self._restored.pop(key, None) if self._restored is not None else None
        if back is not None and back[0] == attempt:
            attempt_n, machine, est, shadow = back
            if shadow is not None:
                self._shadow.hold(key, attempt_n, machine, shadow)
            if est is not None:
                self._est_found += 1
                self._start_est[key] = (attempt, est)
                return est
        est = default_plan_estimate(history, spec)
        self._start_est[key] = (attempt, est)
        return est

    def _load_workers(
        self, now: float
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        """Return `(all_worker_states, online_worker_states, prev_worker_cmds)`."""
        all_states: dict[str, dict[str, Any]] = {}
        prev_cmds: dict[str, dict[str, Any]] = {}
        for row in self.store.list_queue_meta(self.queue_name, prefix="worker:"):
            k = str(row.get("key") or "")
            val = row.get("value")
            if not isinstance(val, dict):
                continue
            parts = k.split(":")
            if len(parts) != 3 or parts[0] != "worker":
                continue
            wname, suffix = parts[1], parts[2]
            if suffix == "state":
                st_copy = dict(val)
                st_copy["_updated_at"] = float(row.get("updated_at") or val.get("t") or 0.0)
                all_states[wname] = st_copy
            elif suffix == "cmd":
                prev_cmds[wname] = val
        online = {
            w: st for w, st in all_states.items() if (now - float(st.get("_updated_at") or 0.0)) <= WORKER_STALE_S
        }
        return all_states, online, prev_cmds

    @staticmethod
    def _run_host(sh: dict[str, Any]) -> str:
        """The host a shard row's attempt runs or ran on: LOCAL_HOST or a worker's name."""
        return run_host(sh.get("attempt_host"))

    def _outputs_lost(self, job: dict[str, Any], host: str, why: str, now: float) -> list[dict[str, Any]]:
        """The build outputs of `job` on `host` are gone (its worker is lost, or its tree could not
        be used): its `build_hosts` rows there are dropped, so a shard placed there asks for them
        again and none waits for outputs that will not come. Returns the rows to delete."""
        lost = [r for r in job.get("build_hosts") or [] if r["host"] == host]
        if not lost:
            return []
        job["build_hosts"] = [r for r in job["build_hosts"] if r["host"] != host]
        self.events.event("build_outputs_lost", now, job=job["id"], who=job["who"], host=self._host_label(host),
                          why=why, builds=sorted(r["build_id"] for r in lost))
        return [{"build_id": r["build_id"], "host": host, "state": None} for r in lost]

    def _ask_builds(self, jobs_by_id: dict[str, dict[str, Any]], asked: list[tuple[str, str, str]],
                    now: float, fetch: dict[tuple[str, str, str], str] | None = None) -> None:
        """Run each build a placement needs on a host that has not got its outputs (the plan's
        `host_builds`) there: its instance row `B@H` is made ready (added, or, after an earlier run
        whose outputs are gone, ready again), to start like any shard on that host, and its
        `build_hosts` row is `pending` until it starts. One the plan fetches (`fetch`: from the
        archive another host packs) is made `via` `fetch:<host>` and waits (`pending`) for that
        host's pack row `B#pack@S`, which is made ready once per (job, build, source host). Both
        rows carry the source identity of the outputs on S (`archive_source`): their specs do not
        depend on S's `build_hosts` row (`shard_specs`)."""
        fetch = fetch or {}
        by_job: dict[str, list[tuple[str, str]]] = {}
        for job_id, build, host in asked:
            by_job.setdefault(job_id, []).append((build, host))
        for job_id, wanted in by_job.items():
            job = jobs_by_id[job_id]
            rows = {s["shard_id"]: s for s in job["shards"]}
            instances: list[dict[str, Any]] = []
            shards: list[dict[str, Any]] = []
            builds: list[dict[str, Any]] = []
            for build, host in wanted:
                iid = instance_id(build, host)
                src = fetch.get((job_id, build, host))
                # The sources of the outputs on `src` (`fetch_from` chose it for them).
                src_ident = None if src is None else next(
                    (r.get("source") for r in job.get("build_hosts") or [] if (r["build_id"], r["host"]) == (build, src)),
                    None)
                if src is not None:
                    pid = pack_id(build, src)
                    prow = rows.get(pid)
                    if prow is None or prow["state"] in ("cancelled", "skipped"):
                        if prow is None:
                            instances.append({"shard_id": pid, "instance_of": build})
                            prow = rows[pid] = {"shard_id": pid, "instance_of": build, "attempts": 0}
                            job["shards"].append(prow)
                        prow.update(state="ready", ready_at=now, archive_source=src_ident)
                        shards.append({"shard_id": pid, "state": "ready", "ready_at": now, "ended_at": None,
                                       "exit_code": None, "blocked_why": None, "attempt_host": None,
                                       "attempt_token": None, "attempt_pid": None, "attempt_pgid": None,
                                       "archive_source": src_ident})
                        self.events.event("archive_pack", now, job=job_id, who=job["who"], build=build,
                                          host=self._host_label(src), shard=pid)
                row = rows.get(iid)
                if row is None:
                    instances.append({"shard_id": iid, "instance_of": build})
                    row = rows[iid] = {"shard_id": iid, "instance_of": build, "state": "pending", "attempts": 0}
                    job["shards"].append(row)
                elif row["state"] not in TERMINAL_SHARD_STATES:
                    # It waits to run there already (its row was dropped while its host was away).
                    got = self._build_row(job, iid, "pending", host, now) if row["state"] != "running" else None
                    if got is not None:
                        builds.append(got)
                    continue
                # A fetch waits for its pack (its `after`, `advance_dag`); a build is ready.
                got = self._build_row(job, iid, "pending", host, now, via=None if src is None else f"fetch:{src}")
                st = "ready" if src is None else "pending"
                row.update(state=st, ready_at=now if src is None else None, archive_source=src_ident)
                shards.append({"shard_id": iid, "state": st, "ready_at": row["ready_at"], "ended_at": None,
                               "exit_code": None, "blocked_why": None, "attempt_host": None,
                               "attempt_token": None, "attempt_pid": None, "attempt_pgid": None,
                               "archive_source": src_ident})
                if got is not None:
                    builds.append(got)
                self.events.event("host_build", now, job=job_id, who=job["who"], build=build,
                                  host=self._host_label(host), shard=iid,
                                  **({"via": f"fetch:{self._host_label(src)}"} if src is not None else {}))
            if shards or builds:
                self.store.update_job_state(job_id=job_id, instances=instances, shards=shards, build_hosts=builds)

    def _fail_unbuildable(self, jobs_by_id: dict[str, dict[str, Any]], keys: list[tuple[str, str]],
                          now: float) -> None:
        """A ready shard a build of which failed on every host that may run it can never start
        (the plan's `build_failed`): it fails, so that nothing waits for outputs that will not come."""
        for job_id, sid in keys:
            job = jobs_by_id[job_id]
            sh = next(s for s in job["shards"] if s["shard_id"] == sid)
            sh.update(state="failed", ended_at=now, blocked_why="host-build-failed")
            self.events.event("host_build_failed", now, job=job_id, who=job["who"], shard=sid)
            builds = []
            if sh.get("instance_of"):
                got = self._build_row(job, sid, "failed", instance_host(sid), now)
                if got is not None:
                    builds.append(got)
            self.store.update_job_state(job_id=job_id, shards=[{
                "shard_id": sid, "state": "failed", "ended_at": now, "blocked_why": "host-build-failed"}],
                build_hosts=builds)

    def _end_instances(self, job: dict[str, Any], now: float) -> list[dict[str, Any]]:
        """Once every shard of the job's own has ended, its instance rows (builds run again on a
        second host) have no use: one not started is cancelled, a running one is stopped where it
        runs (asked as a cancel, taken at the next tick). Returns the shard updates."""
        own = [s for s in job["shards"] if not s.get("instance_of")]
        if not own or not all(s["state"] in TERMINAL_SHARD_STATES for s in own):
            return []
        updates: list[dict[str, Any]] = []
        for sh in job["shards"]:
            if not sh.get("instance_of") or sh["state"] in TERMINAL_SHARD_STATES or APPLY_MARK in sh["shard_id"]:
                continue
            if sh["state"] == "running":
                if sh["shard_id"] not in (job.get("cancel_shards") or []):
                    self.store.request_cancel(job["id"], sh["shard_id"])
                    job.setdefault("cancel_shards", []).append(sh["shard_id"])
                continue
            sh["state"], sh["ended_at"] = "cancelled", now
            updates.append({"shard_id": sh["shard_id"], "state": "cancelled", "ended_at": now})
        return updates

    def _build_row(self, job: dict[str, Any], sid: str, state: str | None, host: str, now: float,
                   tree: str | None = None, *, via: str | None | bool = False,
                   source: dict[str, str] | None | bool = False) -> dict[str, Any] | None:
        """The `build_hosts` row of the build run `sid` (a build, or an instance `B@H`) of `job` in
        `state` on `host` (`state` None: deleted), kept in `job["build_hosts"]` too; None when `sid`
        runs no build. `via` and `source` (archive transfer): given, written; else kept."""
        spec = shard_specs(job).get(sid)
        if spec is None or spec.get("kind") != "build":
            return None
        build = str(spec.get("instance_of") or sid)
        rows = [r for r in job.get("build_hosts") or [] if (r["build_id"], r["host"]) != (build, host)]
        row: dict[str, Any] = {"build_id": build, "host": host, "state": state}
        if state is not None:
            old = next((r for r in job.get("build_hosts") or [] if (r["build_id"], r["host"]) == (build, host)), {})
            row.update(run=sid, tree=tree if tree is not None else old.get("tree"),
                       started_at=now if state == "running" else old.get("started_at"),
                       ended_at=now if state in ("done", "failed") else None,
                       via=old.get("via") if via is False else via,
                       source=old.get("source") if source is False else source)
            rows.append(row)
        job["build_hosts"] = rows
        return row

    def _archive_miss_reason(self, job: dict[str, Any], spec: dict[str, Any], sh: dict[str, Any], state: str) -> str:
        """Why fetch row `sh` (spec `spec`), ended `state`, could not unpack: its unpack refused, or
        its pack `B#pack@S` did not give the archive (the outputs on S were lost, it failed, it did
        not run)."""
        if state == "failed":
            return f"the unpack refused (exit {sh.get('exit_code')}; its log says why)"
        pid = str((spec.get("after") or [""])[0])
        src = instance_host(pid)
        if not any((r["build_id"], r["host"]) == (spec["instance_of"], src) for r in job.get("build_hosts") or []):
            return f"the outputs on {self._host_label(src)} were lost"
        pstate = next((x["state"] for x in job["shards"] if x["shard_id"] == pid), None)
        return f"the pack on {self._host_label(src)} {'failed' if pstate == 'failed' else 'did not run'}"

    def _writes_back_fields(self, job: dict[str, Any], spec: dict[str, Any], attempt: int, *,
                            home: bool) -> dict[str, Any]:
        """What a run of a job with a commit carries for its writes (`results`, docs/queue.md
        "Writes and results back"). A writer whose writes come back (`result_writers`): its
        declared paths, the ref of its result, the job's commit and the results of the writers it
        runs after (`overlays`, in order: its base, and in a checkout what is applied there before
        it starts); on the dispatcher's host also the repository root and the git server. A
        shard in a checkout that writes nothing it declared: the overlays and the job's declared
        writes (`job_paths`: what is no undeclared write). An apply row: the result it applies.
        Nothing for a job without results, nor at home for a shard that is no writer."""
        src = job["manifest"].get("source")
        if (not isinstance(src, dict) or not isinstance(src.get("writes"), dict) or not self.qcfg.git_root
                or no_build_job(job["manifest"].get("shards") or [])):
            return {}
        writers = result_writers(job)
        bare = str(source.bare_path(self.qcfg.git_root, str(src["project"])))
        sid = str(spec["id"])
        if APPLY_MARK in sid:
            w = str(spec["instance_of"])
            res = next((x.get("result") for x in job["shards"] if x["shard_id"] == w), None) or {}
            # What the result must be (the manifest's, not the commit's): `results.apply_result`.
            return {"apply": {"root": str(src["root"]), "bare": bare, "commit": res.get("commit"), "shard": w,
                              "job": str(job["id"]), "paths": list(writers.get(w) or [])}}
        if spec.get("instance_of"):
            return {}
        paths = writers.get(sid) or []
        if home and not paths:
            return {}
        rows = {x["shard_id"]: x for x in job["shards"]}
        overlays = []
        for w in after_closure(shard_specs(job), sid):
            res = (rows.get(w) or {}).get("result")
            if w in writers and isinstance(res, dict) and res.get("commit"):
                overlays.append({"shard": w, "commit": res["commit"], "paths": writers[w]})
        wb: dict[str, Any] = {
            "paths": paths, "commit": str(src["commit"]), "overlays": overlays,
            "ref": results.result_ref(job["id"], sid, attempt) if paths else None,
            "max_file_bytes": int(self.qcfg.submit_untracked_max_mib * 2**20),
            "max_total_bytes": int(self.qcfg.submit_untracked_total_mib * 2**20),
        }
        if home:
            wb.update(home=True, root=str(src["root"]), url=bare)
        else:
            wb["job_paths"] = sorted({p for ps in (src.get("writes") or {}).values() for p in ps})
            # The builds' outputs: ignored files under a declared path that are none of them are
            # reported as not returned (`results.make_result`).
            builds = {s["id"] for s in job["manifest"].get("shards") or [] if s.get("kind") == "build"}
            wb["build_paths"] = sorted({p for b, ps in (src.get("writes") or {}).items() if b in builds for p in ps})
        return {"writes_back": wb}

    def _take_result(self, job: dict[str, Any], sh: dict[str, Any], spec: dict[str, Any], rec: dict[str, Any],
                     shard_updates: list[dict[str, Any]], now: float, *, worker: str | None, state: str) -> None:
        """What the receipt of a shard's final attempt (`state`: done, failed, cancelled) says of
        its writes (`results`): a writer's result (or why it did not come back) and the undeclared
        writes in its checkout, kept on the shard's row (`result`); an apply row's outcome, kept on
        its writer's row. Logged as events. Only a done writer's result from another host is
        applied (`_apply_rows`): a writer that failed or was cancelled leaves its result kept, for
        `queue apply`. An attempt that is run again (preempted, its tree unusable) never comes
        here (its receipt's paths `continue` before): its result is dropped, and its ref goes at
        the sweep."""
        sid = sh["shard_id"]
        if APPLY_MARK in sid:
            w = str(spec.get("instance_of"))
            wrow = next((x for x in job["shards"] if x["shard_id"] == w), None)
            if wrow is None or not isinstance(wrow.get("result"), dict):
                return
            got = rec.get("apply") if isinstance(rec.get("apply"), dict) else {
                "state": "error", "error": f"the apply ended without an outcome (exit {rec.get('exit_code')})"}
            if got.get("state") not in ("applied", "kept"):
                got = {**got, "state": "error"}
            # Written only while this row holds the claim it took (`_apply_rows`): an outcome of
            # `queue apply` since is not overwritten.
            stored = self.store.record_result_apply(job["id"], w, got, owner=sid)
            if stored is not None:
                wrow["result"] = stored
            self.events.event("writes_applied" if got["state"] == "applied" else "writes_kept", now,
                              job=job["id"], who=job["who"], shard=w, commit=wrow["result"].get("commit"),
                              files=got.get("files"), clashes=got.get("clashes") or None, error=got.get("error"),
                              recorded=stored is not None)
            return
        if spec.get("instance_of") or not any(k in rec for k in ("result", "result_error", "undeclared")):
            return
        res: dict[str, Any] = dict(rec["result"]) if isinstance(rec.get("result"), dict) else {}
        if rec.get("result_error"):
            res = {"error": str(rec["result_error"])}
        und = rec.get("undeclared") if isinstance(rec.get("undeclared"), dict) else None
        if und:
            res.update(undeclared=list(und.get("paths") or []), n_undeclared=und.get("n"),
                       undeclared_beside=list(und.get("beside") or []))
        if res.get("home") or (res.get("commit") is None and not res.get("error")):
            res["apply"] = {"state": "applied", "files": int(res.get("n_files") or 0), "where": "home"
                            if res.get("home") else "none"}
        elif res.get("commit") and state != "done":
            res["apply"] = {"state": "kept", "clashes": [], "reason": f"the shard {state}"}
        res["attempt"] = sh.get("attempts")
        sh["result"] = res
        shard_updates.append({"shard_id": sid, "result": res})
        self.events.event("writes_result", now, job=job["id"], who=job["who"], shard=sid,
                          worker=worker, commit=res.get("commit"), files=res.get("n_files"),
                          bytes=res.get("bytes"), error=res.get("error"), undeclared=res.get("n_undeclared"))

    def _apply_rows(self, job: dict[str, Any], now: float, *, unstored: set[str]) -> list[dict[str, Any]]:
        """The apply row `W#apply@__local__` of each done writer whose result came from another
        host and has no apply state yet: it claims the result (`claim_result_apply`, so that a
        `queue apply` meanwhile is refused, and one before it wins) and is added ready, on the
        dispatcher's host (`results`). One that ended without an outcome (cancelled with its job,
        its runner lost) leaves the result with an error, for `queue apply`. A result taken in this
        pass (`unstored`: in the shard updates still to be written) is claimed in the next, once
        it is in the store; the job waits for it (`job_terminal_state`). Returns the shard
        updates."""
        rows = {x["shard_id"]: x for x in job["shards"]}
        instances, updates = [], []
        for sh in list(job["shards"]):
            res = sh.get("result")
            if (sh.get("instance_of") or sh["state"] != "done" or not isinstance(res, dict) or not res.get("commit")
                    or sh["shard_id"] in unstored):
                continue  # only a done writer's stored result is applied (`_take_result`)
            aid = apply_id(sh["shard_id"])
            ap = res.get("apply")
            if ap and not (ap.get("state") == "applying" and ap.get("owner") == aid):
                continue  # it has its outcome, or `queue apply` holds it
            row = rows.get(aid)
            if row is not None:
                if row["state"] in TERMINAL_SHARD_STATES:
                    stored = self.store.record_result_apply(
                        job["id"], sh["shard_id"], {"state": "error", "error": f"its apply was {row['state']}"},
                        owner=aid)
                    if stored is not None:
                        sh["result"] = stored
                continue
            if not ap:
                claimed = self.store.claim_result_apply(job["id"], sh["shard_id"], owner=aid)
                if claimed is None:
                    continue
                sh["result"] = claimed
            instances.append({"shard_id": aid, "instance_of": sh["shard_id"]})
            row = rows[aid] = {"shard_id": aid, "instance_of": sh["shard_id"], "attempts": 0}
            job["shards"].append(row)
            row.update(state="ready", ready_at=now, ended_at=None)
            updates.append({"shard_id": aid, "state": "ready", "ready_at": now, "ended_at": None})
        if instances:
            self.store.update_job_state(job_id=job["id"], instances=instances)
        return updates

    def _archive_dir(self) -> Path | None:
        """Where build outputs travel between hosts as archives (`archive`): `<remote_dir>/archives`
        when archive transfer is on and the queue has a shared directory, else None."""
        if not self.qcfg.archive_transfer or not self.qcfg.remote_dir:
            return None
        return Path(self.qcfg.remote_dir).expanduser() / "archives"

    def _archive_fields(self, job: dict[str, Any], spec: dict[str, Any]) -> dict[str, Any]:
        """What a run of a job with builds carries for archive transfer: that the runner records the
        source identity of its tree (`source_identity`, `source_root`), and for a pack or fetch row
        its action and the archive directory. Nothing when transfer is off."""
        adir = self._archive_dir()
        shards = job["manifest"].get("shards") or []
        if adir is None or no_build_job(shards) or spec.get("apply"):  # an apply row reads no build
            return {}
        out: dict[str, Any] = {"source_identity": True, "source_root": str(job["manifest"].get("workspace") or "")}
        if spec.get("archive"):
            out.update(archive=spec["archive"], archive_dir=str(adir))
        return out

    def _fetch_from(self, jobs: list[dict[str, Any]], remaining: dict[tuple[str, str], float]):
        """The plan's `fetch_from` (archive transfer): for a build whose outputs a host lacks, a
        host that has them made from known sources, and when their archive is packed there (0
        packed, a running pack's remaining time, None not started: the plan takes the pack's own
        estimate); a host whose pack failed is none. None when transfer is off."""
        if self._archive_dir() is None:
            return None
        by_id = {j["id"]: j for j in jobs}

        def fetch_from(job_id: str, build: str, host: str) -> tuple[str, float | None] | None:
            job = by_id.get(job_id)
            if job is None:
                return None
            rows = {s["shard_id"]: s for s in job["shards"]}
            best: tuple[float, str, float | None] | None = None
            for r in job.get("build_hosts") or []:
                if r["build_id"] != build or r["host"] == host or r["state"] != "done" or not r.get("source"):
                    continue
                pack = rows.get(pack_id(build, r["host"]))
                if pack is None:
                    packed_in: float | None = None
                elif pack["state"] == "done":
                    packed_in = 0.0
                elif pack["state"] == "running":
                    packed_in = remaining.get((job_id, pack["shard_id"]))
                elif pack["state"] in ("pending", "ready"):
                    packed_in = None
                else:
                    continue  # its pack failed: none from there
                order = math.inf if packed_in is None else packed_in
                if best is None or (order, r["host"]) < (best[0], best[1]):
                    best = (order, r["host"], packed_in)
            return None if best is None else (best[1], best[2])

        return fetch_from

    def _evict_archives(self, jobs: list[dict[str, Any]], now: float) -> None:
        """Keep the archives under `archive_cache_gib`, least recently used out first, never one a
        pack or fetch row of an active job has yet to use (once a minute)."""
        adir = self._archive_dir()
        if adir is None or now - self._archive_evicted_at < 60.0:
            return
        self._archive_evicted_at = now
        in_use: set[str] = set()
        for job in jobs:
            specs = shard_specs(job)
            for sh in job["shards"]:
                sp = specs.get(sh["shard_id"]) or {}
                if sp.get("archive") and sh["state"] not in TERMINAL_SHARD_STATES:
                    cmd = list(sp.get("cmd") or [])
                    in_use.add(str(cmd[cmd.index("--key") + 1]))
        try:
            gone = archive.evict(adir, int(self.qcfg.archive_cache_gib * 2**30), in_use)
        except OSError as e:
            self.events.event("archive_evict_failed", now, error=str(e)[:200])
            return
        if gone:
            self.events.event("archives_evicted", now, keys=gone)

    def _host_label(self, host: str | None) -> str | None:
        """A placement's host as people read it: the dispatcher's host by its configured name."""
        return self.config.queue_local_name if host == LOCAL_HOST else host

    @staticmethod
    def _requeue_state(spec_by_id: dict[str, dict[str, Any]], rows: dict[str, dict[str, Any]], sid: str) -> str:
        """The state a shard to run again returns to: `ready` when its prerequisites are done, else
        `pending` (its job moved home, and they run again)."""
        deps = spec_by_id[sid].get("after") or []
        return "ready" if all((rows.get(d) or {}).get("state") == "done" for d in deps) else "pending"

    def _notify_job_terminal(self, job: dict[str, Any], final_state: str) -> None:
        """Mail a finished job's result to its recipient. A success under notify policy `batch`
        is held instead and mailed with the submitter's other results (`_flush_held_results`).
        A failure is plain direct mail: it wakes its recipient, not the team's managers."""
        to = job.get("notify_to")
        topic = job.get("notify_topic")
        notify_on = job.get("notify_on") or "terminal"
        if not to or not topic or notify_on == "never":
            return
        if notify_on == "fail" and final_state == "done":
            return

        own = [s for s in job["shards"] if not s.get("instance_of")]  # nor instance rows (a build run again elsewhere)
        total = len(own)
        done_n = sum(1 for s in own if s["state"] == "done")
        failed = [s for s in own if s["state"] == "failed"]
        dur = (job.get("ended_at") or now_ts()) - (job.get("started_at") or job["created_at"])

        lines = [f"queue job {job['id']} ({job['label']}): {final_state} {done_n}/{total} in {dur:.0f}s"]
        for fs in failed[:3]:
            errs = extract_error_lines(fs.get("log_path"), max_lines=4)
            lines.append(f"  fail shard={fs['shard_id']} rc={fs.get('exit_code')} log={fs.get('log_path')}")
            for el in errs:
                lines.append(f"    {el}")
        lines.extend(result_hints(job, self.qcfg.long_step_s))
        lines.extend(f"  {ln}" for ln in results.summaries(job))
        subject = f"[queue {final_state}] {job['id']} {job['label']} ({done_n}/{total})"
        if final_state == "done" and notify_on == "batch":
            try:
                self.store.hold_queue_result(job_id=job["id"], queue_name=self.queue_name, who=job["who"],
                                             notify_to=to, notify_topic=topic, subject=subject, line=lines[0])
                return
            except Exception as e:
                print(f"queue: result of job {job['id']} not held, mailing it now: {e}", file=sys.stderr, flush=True)
        self._mail_result(topic, to, kind="queue-result" if final_state == "done" else "queue-fail",
                          subject=subject, body="\n".join(lines), job_id=job["id"], what=f"job {job['id']}")

    def _mail_result(self, topic: str, to: str, *, kind: str, subject: str, body: str, job_id: str | None, what: str) -> bool:
        """Mail a result to `to` (comma-separated) in `topic`; False when it could not be sent
        (try again later), True when it was, or when it reaches nobody."""
        try:
            # Resolved now: a submitter that has gone (a retired sub-agent) is represented.
            route = self.store.route_recipients(topic=topic, agents=[x.strip() for x in to.split(",") if x.strip()])
            if not route["to"]:
                print(f"queue: result of {what} reaches nobody in {topic}", file=sys.stderr, flush=True)
                return True
            self.store.send_message(topic=topic, sender=f"queue.{self.queue_name}", to=route["to"], kind=kind,
                                    subject=subject, body=body, job_id=job_id)
            return True
        except Exception as e:
            print(f"queue: result of {what} not delivered: {e}", file=sys.stderr, flush=True)
            return False

    def _flush_held_results(self, jobs: list[dict[str, Any]], now: float) -> None:
        """Mail the held results (see `_notify_job_terminal`) of each submitter with no job in
        `jobs` (this tick's, with their new states) still queued or running, or whose oldest is
        RESULT_BATCH_S old: one mail per recipient and team, one line per job. A lone result
        keeps the format of a single result. Held results outlive a dispatcher restart."""
        held = self.store.held_queue_results(queue_name=self.queue_name)
        if not held:
            return
        active = {str(j["who"]).lower() for j in jobs if j["state"] in ("queued", "running")}
        by_who: dict[str, list[dict[str, Any]]] = {}
        for h in held:
            by_who.setdefault(str(h["who"]).lower(), []).append(h)
        for who, rows in by_who.items():
            if who in active and now - min(float(r["held_at"]) for r in rows) < RESULT_BATCH_S:
                continue
            by_dest: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for r in rows:
                by_dest.setdefault((r["notify_to"], r["notify_topic"]), []).append(r)
            for (to, topic), batch in by_dest.items():
                ids = [r["job_id"] for r in batch]
                if len(batch) == 1:
                    subject, body, job_id = batch[0]["subject"], batch[0]["line"], ids[0]
                else:
                    subject = f"[queue done] {len(batch)} jobs of {batch[0]['who']}"
                    body, job_id = "\n".join(r["line"] for r in batch), None
                if self._mail_result(topic, to, kind="queue-result", subject=subject, body=body, job_id=job_id,
                                     what=f"jobs {', '.join(ids)}"):
                    self.store.release_queue_results(job_ids=ids)

    @staticmethod
    def _standards(history: History, spec: dict[str, Any]) -> dict[str, float | None]:
        """A command's standards for delivered-work credit (see `delivered.py`)."""
        return {
            "standard_s": history.standard_s(spec["key_exact"], spec["key_family"]),
            "standard_cpu_s": history.standard_cpu_s(spec["key_exact"], spec["key_family"]),
        }

    @staticmethod
    def _add_credit(credits: dict[str, list[float]], worker: str, earned: tuple[float, float]) -> None:
        acc = credits.setdefault(worker, [0.0, 0.0])
        acc[0] += earned[0]
        acc[1] += earned[1]

    def _admission(self, jobs: list[dict[str, Any]], history: History, started: set[tuple[str, str]],
                   now: float) -> dict[str, Any]:
        """Admission control (`queue busy`, `QueueConfig.busy_core_h`): measure the work the
        admitted jobs have not started (`waiting_core_s`, the scheduler's estimate), move between
        busy and room with the hysteresis of `busy_after`, and while the queue has room mail each
        submitter it refused once (`_mail_room`). Returns the record published as `last_tick.busy`:
        `active`, `since`, `waiting_core_h`, the thresholds, and today's `episodes`, `refusals`,
        `rerefusals` (refused again after a room mail) and the `waiters` subscribed now. The
        dispatcher is its only writer; `queue submit` reads it."""
        cfg = self.qcfg
        waiting_h = waiting_core_s(jobs, history, started) / 3600.0
        rec = self._busy
        if rec is None:
            prev = (self.store.get_queue_meta(self.queue_name, "last_tick") or {}).get("busy")
            rec = dict(prev) if isinstance(prev, dict) else {}
        day, since_midnight = day_start(now, self.config.timezone)
        if rec.get("day") != day:
            rec["day"], rec["episodes"] = day, 0
        was = bool(rec.get("active"))
        active = busy_after(was, waiting_h, cfg)
        if active and not was:
            rec["since"] = now
            rec["episodes"] = int(rec.get("episodes") or 0) + 1
            self.events.event("busy", now, waiting_core_h=round(waiting_h, 2))
        elif was and not active:
            busy_s = now - float(rec.get("since") or now)
            self.events.event("room", now, waiting_core_h=round(waiting_h, 2), busy_s=round(busy_s, 1))
            rec["since"] = None
        rec.update(active=active, on=cfg.busy_core_h > 0, waiting_core_h=round(waiting_h, 2),
                   busy_core_h=cfg.busy_core_h, room_core_h=cfg.room_threshold_core_h())
        if not active:
            self._mail_room(waiting_h)
        rec.update(self.store.room_refusal_counts(queue_name=self.queue_name, since=since_midnight))
        self._busy = rec
        return dict(rec)

    def _mail_room(self, waiting_h: float) -> None:
        """Mail each submitter the busy queue refused (`room_waiters`) one `queue_room` mail; one
        that could not be sent is tried again next tick. Called while the queue has room, every tick,
        so a refusal that raced the end of an episode is answered too."""
        for w in self.store.room_waiters(queue_name=self.queue_name):
            n = int(w["refusals"])
            labels = ", ".join(x for x in str(w.get("labels") or "").split(",") if x)
            body = (f"queue {self.queue_name} has room again ({waiting_h:.1f} core-h waiting). It refused "
                    f"{n} job{'' if n == 1 else 's'} of yours" + (f" ({labels})" if labels else "")
                    + f": submit {'it' if n == 1 else 'them'} once now, together with anything else you held back, as one manifest.")
            if self._mail_result(w["topic"], w["who"], kind="queue_room",
                                 subject=f"[queue room] {self.queue_name} has room again", body=body,
                                 job_id=None, what=f"the room mail to {w['who']}"):
                self.store.mark_room_mailed(queue_name=self.queue_name, who=w["who"], upto=float(w["last_at"]))

    def _current_history(self, now: float) -> History:
        """The history of the runs of the last `SHARD_HISTORY_WINDOW_S` seconds before `now`, the
        same as one built from `load_shard_history` (rows and order, so `History.inputs_version` and
        every estimate): the one of the last tick moved forward by the runs recorded since
        (`History.advance`), or built anew from the whole window when the store shows a run deleted
        or changed or its last id gone back, a new run was recorded before one the history holds,
        or the window's start went back (a clock set back). Work per tick: the runs recorded since
        the last (k) and those leaving the window (d), O(k + d); O(n) for the n runs of the window
        only at the first tick and on a rebuild. The history is changed in place: nothing keeps it
        from one tick to the next but this."""
        cutoff = now - SHARD_HISTORY_WINDOW_S
        history, mark = self._history, self._history_mark
        if history is not None and mark is not None and cutoff >= mark[2]:
            got = self.store.shard_history_after(queue_name=self.queue_name, cutoff=cutoff,
                                                 after_id=mark[0], rewrites=mark[1])
            if not got["full"] and not history.advance(got["rows"], cutoff):
                got = self.store.shard_history_after(queue_name=self.queue_name, cutoff=cutoff)
        else:
            got = self.store.shard_history_after(queue_name=self.queue_name, cutoff=cutoff)
        if history is None or got["full"]:
            history = self._history = History(got["rows"], self.qcfg)
        self._history_mark = (int(got["last_id"]), int(got["rewrites"]), cutoff)
        return history

    def _sweep_sources(self, now: float) -> None:
        """Every `SOURCE_SWEEP_S`, on a thread of its own (one run at a time; the tick does not
        wait for it): delete the git server's refs of jobs that ended, stale incoming refs,
        expired history-base refs and the result refs no longer needed (`source.sweep`), then run git's garbage collection of every
        bare repository in the foreground (`source.gc`), one log line per repository. A failure
        is logged and retried at the next sweep."""
        if not self.qcfg.git_root or now - self._source_sweep_at < SOURCE_SWEEP_S:
            return
        if self._source_sweep_thread is not None and self._source_sweep_thread.is_alive():
            return
        self._source_sweep_at = now
        git_root = self.qcfg.git_root

        def active(job_id: str) -> bool:
            job = self.store.get_job(job_id=job_id)
            return job is not None and job.get("state") in ("queued", "running")

        def results_kept(job_id: str) -> bool:
            """Whether the job's results must stay: it runs, or a result of it is not applied and
            its job ended less than `results.RESULT_TTL_S` ago."""
            job = self.store.get_job(job_id=job_id)
            if job is None:
                return False
            if job.get("state") in ("queued", "running"):
                return True
            open_ = any(isinstance(x.get("result"), dict) and x["result"].get("commit")
                        and (x["result"].get("apply") or {}).get("state") != "applied" for x in job["shards"])
            return open_ and now - float(job.get("ended_at") or now) < results.RESULT_TTL_S

        def log(line: str) -> None:
            print(f"queue: {line}", file=sys.stderr, flush=True)

        def run() -> None:
            try:
                deleted = source.sweep(git_root, active, now, results_kept=results_kept)
            except Exception as e:  # git, the file system or the store: the next sweep retries
                log(f"git server sweep failed: {e}")
            else:
                if deleted:
                    self.events.event("source_sweep", now, deleted=deleted)
            try:
                source.gc(git_root, log)
            except Exception as e:
                log(f"git server gc failed: {e}")

        self._source_sweep_thread = threading.Thread(target=run, name=f"dispatcher-source-sweep-{self.queue_name}",
                                                     daemon=True)
        self._source_sweep_thread.start()

    def tick(self, *, drain: bool = False) -> dict[str, Any]:
        """Run one scheduling & monitoring tick."""
        # Reap finished runner wrapper handles to avoid zombie PIDs / ResourceWarnings
        self._reap_runners()
        now = now_ts()
        self._write_lease()
        self._restore_limits(now)
        metrics = self.sampler.sample(0.0)
        # The queue's own CPU and the protected CPU, over the same interval as the host's.
        sample_t = time.monotonic()
        self._queue_cpu.sample(sample_t)
        protected_busy = self._protected_busy_cores(sample_t)
        nfs = self.nfs_sampler.sample()
        history = self._current_history(now)
        accounts = Accounts.from_dict(self.store.get_queue_meta(self.queue_name, "accounts"))
        hold_meta = self.store.get_queue_meta(self.queue_name, "hold")
        hold_allow: set[str] | None = None
        if hold_meta and hold_meta.get("active"):
            hold_allow = set(hold_meta.get("allow") or [])

        jobs = self.store.list_jobs(queue_name=self.queue_name, active_only=True, limit=200)
        self._sweep_sources(now)
        worker_states, online_workers, prev_cmds = self._load_workers(now)
        next_runs: dict[str, dict[str, dict[str, Any]]] = {}
        next_kills: dict[str, set[str]] = {}
        next_acks: dict[str, set[str]] = {}
        active_remote_tokens: dict[str, set[str]] = {}
        for wname, pcmd in prev_cmds.items():
            wstate = worker_states.get(wname)
            w_units = (wstate.get("units") or {}) if isinstance(wstate, dict) else {}
            seen_cmd_t = float(wstate.get("seen_cmd_t") or 0.0) if isinstance(wstate, dict) else 0.0
            cmd_t = float(pcmd.get("t") or 0.0)
            for ktok in pcmd.get("kill") or []:
                # Keep kill instruction until the worker confirms seeing cmd_t AND the unit is gone
                # (uses dispatcher's own cmd_t echoed by worker, immune to cross-host clock skew).
                if ktok in w_units or seen_cmd_t < cmd_t:
                    next_kills.setdefault(wname, set()).add(str(ktok))

        running_views: list[RunningShardView] = []
        queue_ema_cores = 0.0  # local host shards only: their CPU EMAs summed
        # Measured CPU (cores) of each job's running shards by host (the local name or a worker's),
        # for display only: a shard counts once it has a measured rate, until then as 0.
        job_cpu_by_host: dict[str, dict[str, float]] = {}
        local_name = self.config.queue_local_name

        def add_job_cpu(job_id: str, host: str, cores: float) -> None:
            by_host = job_cpu_by_host.setdefault(job_id, {})
            by_host[host] = by_host.get(host, 0.0) + cores

        stalled: list[dict[str, Any]] = []  # running shards using next to no CPU, for the monitor
        job_mem_gib: dict[str, float] = {}  # current private memory of each job's running shards
        shard_pgids: set[int] = set()  # local host shards only
        # What the host/cgroup memory pressure loop needs to find and update a victim shard.
        kill_targets: dict[tuple[str, str], tuple[dict[str, Any], int | None, int | None, dict[str, Any], dict[str, Any]]] = {}
        remote_kill_targets: dict[tuple[str, str], tuple[str, str, dict[str, Any], dict[str, Any]]] = {}
        local_preempted = False
        worker_preempted: set[str] = set()
        preempted_keys: set[tuple[str, str]] = set()
        throttled_cores = self._cpu_throttled_cores(now)
        refault_mib_s, scan_mib_s = self._reclaim_rates(now)
        # Delivered work credited this tick, by worker: [rated_s, unrated_s] (see delivered.py).
        credits: dict[str, list[float]] = {DELIVERED_LOCAL: [0.0, 0.0]}

        # Per worker with host trees: the jobs whose trees it keeps (`tree_jobs` of its command).
        tree_jobs: dict[str, set[str]] = {w: set() for w, st in online_workers.items() if st.get("host_trees")}

        # 1. Reconcile running shards, receipts, cancellations, and runaway caps (local & remote workers)
        running_seen = 0
        for job in jobs:
            spec_by_id = shard_specs(job)
            rows_by_id = {s["shard_id"]: s for s in job["shards"]}
            cancel_all = bool(job.get("cancel_requested"))
            cancel_shards = set(job.get("cancel_shards") or [])
            shard_updates: list[dict[str, Any]] = []
            tree_unusable: list[str] | None = None  # changed this tick (`jobs.tree_unusable`)
            # Where its build runs ran before this tick's changes (`_build_row`).
            run_hosts = {sh["shard_id"]: self._run_host(sh) for sh in job["shards"] if sh["state"] == "running"}
            # The build outputs on a worker that is gone are lost with it (`_outputs_lost`).
            build_updates: list[dict[str, Any]] = []
            for host in sorted({r["host"] for r in job.get("build_hosts") or []}):
                if host != LOCAL_HOST and host not in online_workers:
                    build_updates.extend(self._outputs_lost(job, host, "worker offline", now))

            for sh in job["shards"]:
                sid = sh["shard_id"]
                if sid not in spec_by_id:  # an instance row of a job from before #2555: nothing runs it
                    continue
                spec = planning_spec(spec_by_id[sid], str(job["manifest"].get("workspace") or ""))
                key = (job["id"], sid)

                if sh["state"] in ("pending", "ready") and (cancel_all or sid in cancel_shards):
                    sh["state"] = "cancelled"
                    sh["ended_at"] = now
                    shard_updates.append({"shard_id": sid, "state": "cancelled", "ended_at": now})
                    continue

                if sh["state"] != "running":
                    continue

                att_n = max(1, int(sh["attempts"]))
                live = self._live_units.get(key)
                # The estimate made at its start, for as long as it runs (the cap is containment).
                est = self._running_est(key, att_n, spec, history)
                running_seen += 1
                typical_gib, bound_gib, mean_gib = est.typical_gib, est.bound_gib, est.mean_gib
                if live:
                    cap_gib = float(live["cap_gib"])
                else:
                    peak_gib = history.mem_peak_gib(spec["key_exact"], spec["key_family"])[0]
                    cap_gib = shard_mem_cap_gib(peak_gib, spec.get("mem_cap_gib"), self.qcfg)

                sh_host = str(sh.get("attempt_host") or "")
                if sh_host.startswith(REMOTE_HOST_PREFIX):
                    wname = sh_host[len(REMOTE_HOST_PREFIX) :]
                    tok = str(sh.get("attempt_token") or "")
                    wstate = worker_states.get(wname)
                    remote_private = own_host_tree(
                        is_local=False,
                        in_tree=not no_build_job(job["manifest"]["shards"]),
                        host_trees=bool(wstate.get("host_trees")) if isinstance(wstate, dict) else False,
                    )
                    w_online = wname in online_workers
                    w_receipts = (wstate.get("receipts") or {}) if isinstance(wstate, dict) else {}
                    w_units = (wstate.get("units") or {}) if isinstance(wstate, dict) else {}
                    started_at = float(sh.get("started_at") or now)

                    # 1a. Remote receipt arrived
                    if tok and tok in w_receipts:
                        rec = w_receipts[tok]
                        next_acks.setdefault(wname, set()).add(tok)
                        times = _receipt_times(rec)
                        prep = rec.get("tree_preparation")
                        if isinstance(prep, dict):
                            self.events.event("tree_preparation", now, worker=wname, job=job["id"], shard=sid,
                                              attempt=att_n, **prep)
                        else:
                            prep = {}
                        log_tail = rec.get("log_tail")
                        if log_tail and sh.get("log_path"):
                            lp = Path(str(sh["log_path"]))
                            if not lp.is_file():
                                try:
                                    lp.parent.mkdir(parents=True, exist_ok=True)
                                    atomic_write_text(lp, str(log_tail))
                                except OSError:
                                    pass
                        rc = int(rec.get("exit_code", 1))
                        wall_s = max(0.1, float(rec.get("wall_s", 1.0)))
                        peak_gib = float(rec.get("peak_gib", 0.0))
                        cpu_s = float(rec.get("cpu_s", 0.0))
                        unit_oom = bool(rec.get("unit_oom", False))
                        oom_killed = bool(rec.get("oom_killed", False))
                        cap_killed = bool(rec.get("cap_killed", False))
                        mean_cores = cpu_s / wall_s if wall_s > 0 else 0.0
                        self._add_credit(credits, wname, self._credit.end(
                            key, worker=wname, now=min(now, started_at + wall_s), cpu_s=cpu_s,
                            success=rc == 0 and not cap_killed and not (cancel_all or sid in cancel_shards),
                            **self._standards(history, spec),
                        ))

                        if cap_killed:
                            self.events.event(
                                "kill", now, reason="cap", worker=wname, job=job["id"], shard=sid, attempt=att_n,
                                who=job["who"], mem_gib=round(peak_gib, 2), cap_gib=round(cap_gib, 2),
                                bound_gib=round(bound_gib, 2), ran_s=round(wall_s, 1), times=times,
                                **self._workload_fields(spec),
                            )
                            self._record_shard_history(spec, now,
                                anon_gib=peak_gib,
                                mean_cores=max(mean_cores, float(spec["cores"])),
                                wall_s=wall_s,
                                exit_code=MEMORY_KILL_EXIT,
                                typ_gib=typical_gib,
                                censored=True,
                            )
                            self.store.create_alert(
                                kind="mem_kill",
                                detail=f"shard {job['id']}/{sid} on worker {wname} killed: {peak_gib:.1f}G > cap {cap_gib:.1f}G",
                            )
                            sh["state"] = "failed"
                            sh["exit_code"] = MEMORY_KILL_EXIT
                            sh["peak_gib"] = peak_gib
                            sh["cpu_s"] = cpu_s
                            sh["wall_s"] = wall_s
                            sh["ended_at"] = now
                            shard_updates.append({
                                "shard_id": sid,
                                "state": "failed",
                                "exit_code": MEMORY_KILL_EXIT,
                                "peak_gib": peak_gib,
                                "cpu_s": cpu_s,
                                "wall_s": wall_s,
                                "ended_at": now,
                            })
                            self._live_units.pop(key, None)
                            self._lost_since.pop(key, None)
                            self._preemptions.pop(key, None)
                            continue

                        if (rc == TREE_UNUSABLE_EXIT and sh.get("tree") == "host"
                                and not (cancel_all or sid in cancel_shards)):
                            # Its host tree could not be used: the job runs no more shards in a
                            # copy of its workspace on that worker (`jobs.tree_unusable`), its build
                            # outputs there are lost, and the shard is placed again (an instance
                            # there ends). Never a failure of the shard or the job.
                            self.events.event("tree_unusable", now, worker=wname, job=job["id"], shard=sid,
                                              attempt=att_n, reason=(prep or {}).get("reason", "tree unusable"),
                                              times=times, **self._workload_fields(spec))
                            if wname not in job["tree_unusable"]:
                                job["tree_unusable"] = [*job["tree_unusable"], wname]
                                tree_unusable = job["tree_unusable"]
                            build_updates.extend(self._outputs_lost(job, wname, "tree unusable", now))
                            if spec.get("instance_of"):
                                sh["state"], sh["ended_at"] = "cancelled", now
                            else:
                                sh["state"] = self._requeue_state(spec_by_id, rows_by_id, sid)
                            sh["ready_at"] = now
                            shard_updates.append({
                                "shard_id": sid, "state": sh["state"], "ready_at": now, "attempt_pid": None,
                                "attempt_pgid": None, "attempt_host": None, "attempt_token": None,
                                **({"ended_at": now} if sh["state"] == "cancelled" else {}),
                            })
                            self._live_units.pop(key, None)
                            self._lost_since.pop(key, None)
                            continue

                        is_queue_oom = (
                            oom_killed
                            and not unit_oom
                            and rc != 0
                            and peak_gib < cap_gib * 0.9
                            and not (cancel_all or sid in cancel_shards)
                        )
                        if is_queue_oom and bool(spec.get("idempotent")) and self._preemptions.get(key, 0) < self.qcfg.max_preemptions:
                            self._preemptions[key] = self._preemptions.get(key, 0) + 1
                            worker_preempted.add(wname)
                            preempted_keys.add(key)
                            self._record_shard_history(spec, now,
                                anon_gib=peak_gib, memory_v1=rec.get("memory_v1"),
                                mean_cores=mean_cores,
                                wall_s=wall_s,
                                exit_code=MEMORY_KILL_EXIT,
                                typ_gib=typical_gib,
                                censored=True,
                            )
                            self.events.event(
                                "preempt", now, reason="cgroup_oom", worker=wname, requeued=True, job=job["id"], shard=sid,
                                attempt=att_n, who=job["who"], prio=effective_prio(job), mem_gib=round(peak_gib, 2),
                                bound_gib=round(bound_gib, 2), cap_gib=round(cap_gib, 2), ran_s=round(wall_s, 1), times=times,
                                **self._build_completion_fields(spec, rec, success=False),
                                **self._workload_fields(spec),
                            )
                            sh["state"] = self._requeue_state(spec_by_id, rows_by_id, sid)
                            sh["blocked_why"] = "preempted"
                            shard_updates.append({
                                "shard_id": sid,
                                "state": sh["state"],
                                "blocked_why": "preempted",
                                "attempt_pid": None,
                                "attempt_pgid": None,
                                "attempt_host": None,
                                "attempt_token": None,
                            })
                            self._live_units.pop(key, None)
                            self._lost_since.pop(key, None)
                            continue

                        self._record_shard_history(spec, now,
                            anon_gib=peak_gib, work_done=rec.get("work_done"), memory_v1=rec.get("memory_v1"),
                            mean_gib=rec.get("mean_gib"),
                            mean_cores=mean_cores,
                            wall_s=wall_s,
                            exit_code=MEMORY_KILL_EXIT if oom_killed else rc,
                            typ_gib=typical_gib,
                            censored=oom_killed,
                        )
                        final_sh_state = (
                            "cancelled" if (cancel_all or sid in cancel_shards) else ("done" if rc == 0 else "failed")
                        )
                        if "source_ident" in rec and spec.get("kind") == "build":
                            self._run_sources[(job["id"], sid)] = rec.get("source_ident")
                        self._take_result(job, sh, spec, rec, shard_updates, now, worker=wname, state=final_sh_state)
                        self.events.event(
                            "end", now, worker=wname, job=job["id"], shard=sid, attempt=att_n, who=job["who"], prio=effective_prio(job),
                            state=final_sh_state, exit=rc, wall_s=round(wall_s, 1), cpu_s=round(cpu_s, 1),
                            mean_cores=round(mean_cores, 2), cores=spec["cores"], peak_gib=round(peak_gib, 2),
                            mean_gib=rec.get("mean_gib"), peak_at_s=rec.get("peak_at_s"),
                            bound_gib=round(bound_gib, 2), cap_gib=round(cap_gib, 2), oom_killed=oom_killed,
                            queue_oom=is_queue_oom,
                            backend=str((wstate or {}).get("containment") or "remote"), times=times,
                            **_nfs_fields(rec),
                            **self._build_completion_fields(
                                spec, rec, success=final_sh_state == "done" and rc == 0 and not oom_killed),
                            **self._workload_fields(spec),
                            **({"tree": "host", "snapshot": rec.get("snapshot")} if sh.get("tree") == "host" else {}),
                        )
                        self._end_model_shadows((job["id"], sid), att_n, state=final_sh_state, wall_s=wall_s,
                                          mem_mean_gib=rec.get("mean_gib"), mem_peak_gib=peak_gib, cores=mean_cores, now=now)
                        self._log_series(now, job, sh, spec, att_n, rec, worker=wname, rc=rc, state=final_sh_state, wall_s=wall_s,
                                         peak_gib=peak_gib)
                        sh["state"] = final_sh_state
                        sh["exit_code"] = rc
                        sh["peak_gib"] = peak_gib
                        sh["cpu_s"] = cpu_s
                        sh["wall_s"] = wall_s
                        sh["ended_at"] = now
                        shard_updates.append({
                            "shard_id": sid,
                            "state": final_sh_state,
                            "exit_code": rc,
                            "peak_gib": peak_gib,
                            "cpu_s": cpu_s,
                            "wall_s": wall_s,
                            "ended_at": now,
                        })
                        self._live_units.pop(key, None)
                        self._lost_since.pop(key, None)
                        self._preemptions.pop(key, None)
                        continue

                    # 1b. Cancel remote running shard
                    if cancel_all or sid in cancel_shards:
                        self.events.event(
                            "cancel", now, worker=wname, job=job["id"], shard=sid, attempt=att_n, who=job["who"],
                            ran_s=round(now - started_at, 1), **self._workload_fields(spec),
                        )
                        if tok:
                            next_kills.setdefault(wname, set()).add(tok)
                        sh["state"] = "cancelled"
                        sh["ended_at"] = now
                        shard_updates.append({"shard_id": sid, "state": "cancelled", "ended_at": now})
                        self._live_units.pop(key, None)
                        self._lost_since.pop(key, None)
                        self._preemptions.pop(key, None)
                        continue

                    # 1c. Remote live telemetry or lost-worker / missing-unit recovery
                    u = w_units.get(tok) if (w_online and tok) else None
                    prev_run_spec = ((prev_cmds.get(wname) or {}).get("run") or {}).get(tok)
                    expected_cores = est.cores
                    elapsed = max(0.0, now - started_at)

                    if u is not None and bool(u.get("alive", False)):
                        self._lost_since.pop(key, None)
                        if prev_run_spec:
                            next_runs.setdefault(wname, {})[tok] = prev_run_spec
                        active_remote_tokens.setdefault(wname, set()).add(tok)
                        r_pid = u.get("pid")
                        r_pgid = u.get("pgid")
                        if (r_pid and not sh.get("attempt_pid")) or (r_pgid and not sh.get("attempt_pgid")):
                            shard_updates.append({"shard_id": sid, "attempt_pid": r_pid, "attempt_pgid": r_pgid})
                        r_mem = float(u.get("mem_gib") or 0.0)
                        r_cpu = float(u.get("cpu_s") or 0.0)
                        # Older workers report only the CPU of the shard's live processes.
                        r_cpu_used = float(u.get("cpu_used_s") if u.get("cpu_used_s") is not None else r_cpu)
                        self._add_credit(credits, wname, self._credit.observe(
                            key, worker=wname, now=now, cpu_s=r_cpu_used, **self._standards(history, spec),
                        ))
                        r_ema = float(u.get("ema_cores") if u.get("ema_cores") is not None else expected_cores)
                        w_throttled = float((wstate or {}).get("throttled_cores") or 0.0)
                        if elapsed < self.qcfg.ramp_s:
                            counted_cores = expected_cores
                        elif w_throttled >= 0.1:
                            counted_cores = max(r_ema, expected_cores)
                        else:
                            counted_cores = r_ema
                        job_mem_gib[job["id"]] = job_mem_gib.get(job["id"], 0.0) + r_mem
                        # Measured only: an older worker without `meas_cores` adds nothing.
                        add_job_cpu(job["id"], wname, float(u.get("meas_cores") or 0.0))
                        if track_idle(self._idle_since, key, r_ema, elapsed, self.qcfg.ramp_s, now):
                            stalled.append({
                                "job_id": job["id"], "shard_id": sid, "who": job["who"],
                                "team": job.get("team", "default"), "label": str(job.get("label") or ""),
                                "idle_since": self._idle_since[key], "mem_gib": round(r_mem, 2),
                                "bound_gib": round(bound_gib, 2), "worker": wname,
                            })
                        overrun = max(1.0, r_ema / max(0.5, float(spec["cores"]))) if elapsed >= self.qcfg.ramp_s else 1.0
                        accounts.debit(
                            team=job.get("team", "default"),
                            prio=effective_prio(job),
                            who=job["who"],
                            shard_s=5.0 * overrun,
                            now=now,
                        )
                        remote_kill_targets[key] = (wname, tok, job, spec)
                        running_views.append(
                            RunningShardView(
                                job_id=job["id"],
                                shard_id=sid,
                                who=job["who"],
                                team=job.get("team", "default"),
                                prio=effective_prio(job),
                                writes=list(spec.get("writes") or []),
                                pools=dict(spec.get("pools") or {}),
                                bound_gib=bound_gib,
                                typical_gib=typical_gib,
                                mean_gib=mean_gib,
                                **_combined_view_fields(est),
                                mem_gib=r_mem,
                                counted_cores=counted_cores,
                                started_at=started_at,
                                expected_s=est.expected_s,
                                timeout_s=spec.get("timeout_s"),
                                idempotent=bool(spec.get("idempotent")),
                                worker=wname,
                                tree=str(sh.get("tree") or "home"),
                                **_mapped_fields(
                                    est, job["id"], private_copy=remote_private,
                                    resident=float(u["mapped_v1_gib"]) if u.get("mapped_v1_gib") is not None else 0.0,
                                ),
                            )
                        )
                        prev_peak = float(sh.get("peak_gib") or 0.0)
                        prev_cpu = float(sh.get("cpu_s") or 0.0)
                        if r_mem > prev_peak or r_cpu > prev_cpu + 0.1:
                            shard_updates.append({
                                "shard_id": sid,
                                "peak_gib": round(max(prev_peak, r_mem), 4),
                                "cpu_s": round(r_cpu, 3),
                            })
                        continue

                    # Worker hasn't picked up freshly dispatched token yet (<= 15s startup grace while online)
                    if w_online and u is None and elapsed <= 15.0:
                        if prev_run_spec:
                            next_runs.setdefault(wname, {})[tok] = prev_run_spec
                        active_remote_tokens.setdefault(wname, set()).add(tok)
                        remote_kill_targets[key] = (wname, tok, job, spec)
                        running_views.append(
                            RunningShardView(
                                job_id=job["id"],
                                shard_id=sid,
                                who=job["who"],
                                team=job.get("team", "default"),
                                prio=effective_prio(job),
                                writes=list(spec.get("writes") or []),
                                pools=dict(spec.get("pools") or {}),
                                bound_gib=bound_gib,
                                typical_gib=typical_gib,
                                mean_gib=mean_gib,
                                **_combined_view_fields(est),
                                mem_gib=0.0,
                                counted_cores=expected_cores,
                                started_at=started_at,
                                expected_s=est.expected_s,
                                timeout_s=spec.get("timeout_s"),
                                idempotent=bool(spec.get("idempotent")),
                                worker=wname,
                                tree=str(sh.get("tree") or "home"),
                                **_mapped_fields(est, job["id"], private_copy=remote_private, resident=0.0),
                            )
                        )
                        continue

                    # Lost remote shard (unit dead without receipt, or worker stale > WORKER_STALE_S)
                    lost_t = self._lost_since.setdefault(key, now)
                    if (not w_online and (now - lost_t) >= 5.0) or (w_online and elapsed > 5.0 and (now - lost_t) >= 5.0):
                        retry = bool(spec.get("idempotent") and att_n < self.qcfg.max_attempts)
                        self.events.event(
                            "lost", now, worker=wname, reason="worker_stale" if not w_online else "unit_gone",
                            job=job["id"], shard=sid, attempt=att_n, who=job["who"],
                            ran_s=round(elapsed, 1), retry=retry, **self._workload_fields(spec),
                        )
                        if tok:
                            next_kills.setdefault(wname, set()).add(tok)
                        if retry:
                            sh["state"] = self._requeue_state(spec_by_id, rows_by_id, sid)
                            sh["ready_at"] = now
                            shard_updates.append({
                                "shard_id": sid,
                                "state": sh["state"],
                                "ready_at": now,
                                "attempt_pid": None,
                                "attempt_pgid": None,
                                "attempt_host": None,
                                "attempt_token": None,
                            })
                            if w_online and tok:
                                self._pending_remote_kills[key] = (wname, tok)
                        else:
                            sh["state"] = "failed"
                            sh["exit_code"] = 137
                            sh["ended_at"] = now
                            shard_updates.append({"shard_id": sid, "state": "failed", "exit_code": 137, "ended_at": now})
                            self._preemptions.pop(key, None)
                        self._live_units.pop(key, None)
                        self._lost_since.pop(key, None)
                    else:
                        # Keep write/pool locks held during the 5s lost grace window
                        if prev_run_spec and w_online:
                            next_runs.setdefault(wname, {})[tok] = prev_run_spec
                        active_remote_tokens.setdefault(wname, set()).add(tok)
                        # A fresh pressure signal may still preempt this attempt during grace.
                        remote_kill_targets[key] = (wname, tok, job, spec)
                        running_views.append(
                            RunningShardView(
                                job_id=job["id"],
                                shard_id=sid,
                                who=job["who"],
                                team=job.get("team", "default"),
                                prio=effective_prio(job),
                                writes=list(spec.get("writes") or []),
                                pools=dict(spec.get("pools") or {}),
                                bound_gib=bound_gib,
                                typical_gib=typical_gib,
                                mean_gib=mean_gib,
                                **_combined_view_fields(est),
                                mem_gib=float(sh.get("peak_gib") or 0.0),
                                counted_cores=expected_cores,
                                started_at=started_at,
                                expected_s=est.expected_s,
                                timeout_s=spec.get("timeout_s"),
                                idempotent=bool(spec.get("idempotent")),
                                worker=wname,
                                tree=str(sh.get("tree") or "home"),
                                **_mapped_fields(est, job["id"], private_copy=remote_private, resident=0.0),
                            )
                        )
                    continue

                _, claim_p, receipt_p, _ = self._attempt_paths(job["id"], sid, att_n)
                unit = live["unit"] if live else {"backend": "posix", "token": sh.get("attempt_token")}

                # Read claim if not yet recorded
                pid = sh.get("attempt_pid")
                pgid = sh.get("attempt_pgid")
                if (not pid or not pgid) and claim_p.is_file():
                    try:
                        cd = json.loads(claim_p.read_text(encoding="utf-8"))
                        pid = cd.get("child_pid")
                        pgid = cd.get("pgid")
                        shard_updates.append({"shard_id": sid, "attempt_pid": pid, "attempt_pgid": pgid})
                    except Exception:
                        pass
                kill_targets[key] = (unit, pid, pgid, job, spec)

                # Check receipt first
                if receipt_p.is_file():
                    try:
                        rec = json.loads(receipt_p.read_text(encoding="utf-8"))
                    except Exception:
                        rec = {"exit_code": 1, "wall_s": 1.0, "peak_gib": 0.0, "cpu_s": 0.0}
                    times = _receipt_times(rec)
                    rc = int(rec.get("exit_code", 1))
                    wall_s = max(0.1, float(rec.get("wall_s", 1.0)))
                    peak_gib = float(rec.get("peak_gib", 0.0))
                    cpu_s = float(rec.get("cpu_s", 0.0))
                    unit_oom = bool(rec.get("unit_oom", False))
                    oom_killed = bool(rec.get("oom_killed", False))
                    mean_cores = cpu_s / wall_s if wall_s > 0 else 0.0
                    # What it used since it was last seen (all of it if it never was)
                    self._queue_cpu.add(cpu_s - self._live_cpu_used.get(key, 0.0))
                    self._add_credit(credits, DELIVERED_LOCAL, self._credit.end(
                        key, worker=DELIVERED_LOCAL, now=min(now, float(sh.get("started_at") or now) + wall_s),
                        cpu_s=cpu_s, success=rc == 0 and not (cancel_all or sid in cancel_shards),
                        **self._standards(history, spec),
                    ))

                    # Reap any lingering survivors
                    backend_for_unit(unit, self.containment).kill_unit(unit, pid=pid, pgid=pgid, grace_s=self.qcfg.reap_grace_s)
                    backend_for_unit(unit, self.containment).cleanup_unit(unit)

                    # Distinguish queue-level cgroup OOM (aggregate pressure: unit_oom is False and
                    # shard stayed under its own cap) from a per-shard cap OOM: re-queue if idempotent.
                    is_queue_oom = (
                        oom_killed
                        and not unit_oom
                        and rc != 0
                        and peak_gib < cap_gib * 0.9
                        and not (cancel_all or sid in cancel_shards)
                    )
                    if is_queue_oom and bool(spec.get("idempotent")) and self._preemptions.get(key, 0) < self.qcfg.max_preemptions:
                        self._preemptions[key] = self._preemptions.get(key, 0) + 1
                        local_preempted = True
                        preempted_keys.add(key)
                        # A run ended by a memory path is recorded censored (its peak a lower bound), also below its bound
                        self._record_shard_history(spec, now,
                            anon_gib=peak_gib, memory_v1=rec.get("memory_v1"),
                            mean_cores=mean_cores,
                            wall_s=wall_s,
                            exit_code=MEMORY_KILL_EXIT,
                            typ_gib=typical_gib,
                            censored=True,
                        )
                        self.events.event(
                            "preempt", now, reason="cgroup_oom", requeued=True, job=job["id"], shard=sid,
                            attempt=att_n, who=job["who"], prio=effective_prio(job), mem_gib=round(peak_gib, 2),
                            bound_gib=round(bound_gib, 2), cap_gib=round(cap_gib, 2), ran_s=round(wall_s, 1), times=times,
                            **self._build_completion_fields(spec, rec, success=False),
                            **self._workload_fields(spec),
                        )
                        sh["state"] = "ready"
                        sh["blocked_why"] = "preempted"
                        shard_updates.append({
                            "shard_id": sid,
                            "state": "ready",
                            "blocked_why": "preempted",
                            "attempt_pid": None,
                            "attempt_pgid": None,
                        })
                        self._live_units.pop(key, None)
                        self._live_cpu_prev.pop(key, None)
                        self._live_cpu_ema.pop(key, None)
                        self._live_cpu_meas.pop(key, None)
                        self._lost_since.pop(key, None)
                        continue

                    # Record history (even on memory kill so bound adjusts immediately)
                    self._record_shard_history(spec, now,
                        anon_gib=peak_gib, work_done=rec.get("work_done"), memory_v1=rec.get("memory_v1"),
                        mean_gib=rec.get("mean_gib"),
                        mean_cores=mean_cores,
                        wall_s=wall_s,
                        exit_code=MEMORY_KILL_EXIT if oom_killed else rc,
                        typ_gib=typical_gib,
                        censored=oom_killed,
                    )
                    final_sh_state = (
                        "cancelled" if (cancel_all or sid in cancel_shards) else ("done" if rc == 0 else "failed")
                    )
                    if "source_ident" in rec and spec.get("kind") == "build":
                        self._run_sources[(job["id"], sid)] = rec.get("source_ident")
                    self._take_result(job, sh, spec, rec, shard_updates, now, worker=None, state=final_sh_state)
                    self.events.event(
                        "end", now, job=job["id"], shard=sid, attempt=att_n, who=job["who"], prio=effective_prio(job),
                        state=final_sh_state, exit=rc, wall_s=round(wall_s, 1), cpu_s=round(cpu_s, 1),
                        mean_cores=round(mean_cores, 2), cores=spec["cores"], peak_gib=round(peak_gib, 2),
                        mean_gib=rec.get("mean_gib"), peak_at_s=rec.get("peak_at_s"),
                        bound_gib=round(bound_gib, 2), cap_gib=round(cap_gib, 2), oom_killed=oom_killed,
                        queue_oom=is_queue_oom,
                        backend=unit.get("backend", "posix"), times=times, **_nfs_fields(rec),
                        **self._build_completion_fields(
                                spec, rec, success=final_sh_state == "done" and rc == 0 and not oom_killed),
                        **self._workload_fields(spec),
                    )
                    self._end_model_shadows((job["id"], sid), att_n, state=final_sh_state, wall_s=wall_s,
                                      mem_mean_gib=rec.get("mean_gib"), mem_peak_gib=peak_gib, cores=mean_cores, now=now)
                    self._log_series(now, job, sh, spec, att_n, rec, worker=None, rc=rc, state=final_sh_state, wall_s=wall_s,
                                     peak_gib=peak_gib)
                    sh["state"] = final_sh_state
                    sh["exit_code"] = rc
                    sh["peak_gib"] = peak_gib
                    sh["cpu_s"] = cpu_s
                    sh["wall_s"] = wall_s
                    sh["ended_at"] = now
                    shard_updates.append({
                        "shard_id": sid,
                        "state": final_sh_state,
                        "exit_code": rc,
                        "peak_gib": peak_gib,
                        "cpu_s": cpu_s,
                        "wall_s": wall_s,
                        "ended_at": now,
                    })
                    self._live_units.pop(key, None)
                    self._live_cpu_prev.pop(key, None)
                    self._live_cpu_ema.pop(key, None)
                    self._live_cpu_meas.pop(key, None)
                    self._lost_since.pop(key, None)
                    self._preemptions.pop(key, None)
                    continue

                # Cancel running shard if requested, once its runner has recorded the command's
                # process group: before that there is nothing to stop, and the runner starts the
                # command right after, so the cancel waits for the claim (or the runner's loss).
                if (cancel_all or sid in cancel_shards) and pid and pgid:
                    self.events.event("cancel", now, job=job["id"], shard=sid, attempt=att_n, who=job["who"],
                                      ran_s=round(now - float(sh.get("started_at") or now), 1), **self._workload_fields(spec))
                    backend_for_unit(unit, self.containment).kill_unit(unit, pid=pid, pgid=pgid, grace_s=self.qcfg.reap_grace_s)
                    backend_for_unit(unit, self.containment).cleanup_unit(unit)
                    sh["state"] = "cancelled"
                    sh["ended_at"] = now
                    shard_updates.append({"shard_id": sid, "state": "cancelled", "ended_at": now})
                    self._live_units.pop(key, None)
                    self._lost_since.pop(key, None)
                    self._preemptions.pop(key, None)
                    continue

                # Live telemetry
                st = backend_for_unit(unit, self.containment).unit_stats(unit, pid=pid, pgid=pgid)
                started_at = float(sh.get("started_at") or now)

                # Detect lost runner (wait >= 5s AFTER processes disappear without receipt so normal
                # child exit right before runner flushes receipt_p never false-fails as rc=137)
                if not st.alive and not receipt_p.is_file():
                    lost_t = self._lost_since.setdefault(key, now)
                    if (now - started_at) > 5.0 and (now - lost_t) >= 5.0:
                        retry = bool(spec.get("idempotent") and att_n < self.qcfg.max_attempts)
                        self.events.event("lost", now, job=job["id"], shard=sid, attempt=att_n, who=job["who"],
                                          ran_s=round(now - started_at, 1), retry=retry, **self._workload_fields(spec))
                        if retry:
                            sh["state"] = "ready"
                            sh["ready_at"] = now
                            shard_updates.append({"shard_id": sid, "state": "ready", "ready_at": now})
                        else:
                            sh["state"] = "failed"
                            sh["exit_code"] = 137
                            sh["ended_at"] = now
                            shard_updates.append({"shard_id": sid, "state": "failed", "exit_code": 137, "ended_at": now})
                            self._preemptions.pop(key, None)
                        self._live_units.pop(key, None)
                        self._lost_since.pop(key, None)
                        continue
                    # Not seen (just claimed, its command not yet started, or between processes):
                    # until it is declared lost it holds its place, its expected cores and its pools
                    # (an exclusive shard waits for it), as a remote shard its worker has not yet
                    # picked up does.
                    running_views.append(
                        RunningShardView(
                            job_id=job["id"],
                            shard_id=sid,
                            who=job["who"],
                            team=job.get("team", "default"),
                            prio=effective_prio(job),
                            writes=list(spec.get("writes") or []),
                            pools=dict(spec.get("pools") or {}),
                            bound_gib=bound_gib,
                            typical_gib=typical_gib,
                            mean_gib=mean_gib,
                            **_combined_view_fields(est),
                            mem_gib=0.0,
                            counted_cores=est.cores,
                            started_at=started_at,
                            expected_s=est.expected_s,
                            timeout_s=spec.get("timeout_s"),
                            idempotent=bool(spec.get("idempotent")),
                            **_mapped_fields(est, job["id"], private_copy=False, resident=0.0),
                        )
                    )
                    continue
                self._lost_since.pop(key, None)

                # Per-shard runaway memory cap kill
                if st.mem_gib > cap_gib:
                    self.events.event("kill", now, reason="cap", job=job["id"], shard=sid, attempt=att_n,
                                      who=job["who"], mem_gib=round(st.mem_gib, 2), cap_gib=round(cap_gib, 2),
                                      bound_gib=round(bound_gib, 2), ran_s=round(now - started_at, 1), **self._workload_fields(spec))
                    backend_for_unit(unit, self.containment).kill_unit(unit, pid=pid, pgid=pgid, grace_s=5.0)
                    backend_for_unit(unit, self.containment).cleanup_unit(unit)
                    self._record_shard_history(spec, now,
                        anon_gib=st.mem_gib,
                        mean_cores=float(spec["cores"]),
                        wall_s=max(1.0, now - started_at),
                        exit_code=MEMORY_KILL_EXIT,
                        typ_gib=typical_gib,
                        censored=True,
                    )
                    self.store.create_alert(
                        kind="mem_kill",
                        detail=f"shard {job['id']}/{sid} killed: {st.mem_gib:.1f}G > cap {cap_gib:.1f}G",
                    )
                    sh["state"] = "failed"
                    sh["exit_code"] = MEMORY_KILL_EXIT
                    sh["peak_gib"] = st.mem_gib
                    sh["ended_at"] = now
                    shard_updates.append({
                        "shard_id": sid,
                        "state": "failed",
                        "exit_code": MEMORY_KILL_EXIT,
                        "peak_gib": st.mem_gib,
                        "ended_at": now,
                    })
                    self._live_units.pop(key, None)
                    self._preemptions.pop(key, None)
                    continue

                # Update live CPU EMA (per-PID delta on POSIX so exited children never erase live CPU)
                prev = self._live_cpu_prev.get(key)
                delta_cpu = 0.0
                if prev is not None and now > prev[0]:
                    prev_t, prev_total = prev[0], prev[1]
                    prev_pids = prev[2] if len(prev) > 2 else None
                    if st.pid_cpu_s is not None and prev_pids is not None:
                        delta_cpu = sum(
                            max(0.0, c - prev_pids.get(p, 0.0)) for p, c in st.pid_cpu_s.items()
                        )
                    else:
                        delta_cpu = max(0.0, st.cpu_s - prev_total)
                    inst_cores = delta_cpu / (now - prev_t)
                    ema = 0.5 * inst_cores + 0.5 * self._live_cpu_ema.get(key, inst_cores)
                    self._live_cpu_meas[key] = 0.5 * inst_cores + 0.5 * self._live_cpu_meas.get(key, inst_cores)
                else:
                    ema = est.cores
                self._live_cpu_prev[key] = (now, st.cpu_s, st.pid_cpu_s)
                self._live_cpu_ema[key] = ema
                seen = self._live_cpu_used.get(key)
                used = st.cpu_s if seen is None else seen + delta_cpu
                self._live_cpu_used[key] = used
                self._queue_cpu.add(used - (seen or 0.0))
                self._add_credit(credits, DELIVERED_LOCAL, self._credit.observe(
                    key, worker=DELIVERED_LOCAL, now=now, cpu_s=used, **self._standards(history, spec),
                ))

                job_mem_gib[job["id"]] = job_mem_gib.get(job["id"], 0.0) + st.mem_gib
                if sh.get("attempt_pgid"):
                    shard_pgids.add(int(sh["attempt_pgid"]))
                elapsed = now - started_at
                if track_idle(self._idle_since, key, ema, elapsed, self.qcfg.ramp_s, now):
                    stalled.append({
                        "job_id": job["id"], "shard_id": sid, "who": job["who"],
                        "team": job.get("team", "default"), "label": str(job.get("label") or ""),
                        "idle_since": self._idle_since[key], "mem_gib": round(st.mem_gib, 2),
                        "bound_gib": round(bound_gib, 2),
                    })
                expected_cores = est.cores
                if elapsed < self.qcfg.ramp_s:
                    counted_cores = expected_cores
                elif throttled_cores >= 0.1:
                    # Under cgroup CPU throttling, never let depressed EMA make running shards look
                    # cheaper than their unthrottled demand (prevents over-packing spirals).
                    counted_cores = max(ema, expected_cores)
                else:
                    counted_cores = ema
                queue_ema_cores += ema
                add_job_cpu(job["id"], local_name, self._live_cpu_meas.get(key, 0.0))

                # Debit fair-share accounts (with overrun penalty after ramp)
                overrun = max(1.0, ema / max(0.5, float(spec["cores"]))) if elapsed >= self.qcfg.ramp_s else 1.0
                dt_debit = min(10.0, max(0.0, now - prev[0])) if prev else 5.0
                accounts.debit(
                    team=job.get("team", "default"),
                    prio=effective_prio(job),
                    who=job["who"],
                    shard_s=dt_debit * overrun,
                    now=now,
                )

                running_views.append(
                    RunningShardView(
                        job_id=job["id"],
                        shard_id=sid,
                        who=job["who"],
                        team=job.get("team", "default"),
                        prio=effective_prio(job),
                        writes=list(spec.get("writes") or []),
                        pools=dict(spec.get("pools") or {}),
                        bound_gib=bound_gib,
                        typical_gib=typical_gib,
                        mean_gib=mean_gib,
                        **_combined_view_fields(est),
                        mem_gib=st.mem_gib,
                        counted_cores=counted_cores,
                        started_at=started_at,
                        expected_s=est.expected_s,
                        timeout_s=spec.get("timeout_s"),
                        idempotent=bool(spec.get("idempotent")),
                        **_mapped_fields(
                            est, job["id"], private_copy=False, resident=_live_mapped_resident(st.pids),
                        ),
                    )
                )
                prev_peak = float(sh.get("peak_gib") or 0.0)
                prev_cpu = float(sh.get("cpu_s") or 0.0)
                if st.mem_gib > prev_peak or st.cpu_s > prev_cpu + 0.1:
                    shard_updates.append({
                        "shard_id": sid,
                        "peak_gib": round(max(prev_peak, st.mem_gib), 4),
                        "cpu_s": round(st.cpu_s, 3),
                    })

            # A writer's result from another host is applied home (`results`); then the DAG advances.
            shard_updates.extend(self._apply_rows(job, now, unstored={
                u["shard_id"] for u in shard_updates if "result" in u}))
            # Advance DAG & check job terminal state
            shard_updates.extend(advance_dag(job, now))
            if job["state"] in ("queued", "running"):
                shard_updates.extend(self._end_instances(job, now))
            # An instance waiting on a worker the job's tree is unusable on ends; so does a pack
            # waiting on a worker that is gone (its outputs went with it): the fetch waiting for
            # it is built instead (`archive_miss`).
            for sh in job["shards"]:
                if (sh.get("instance_of") and sh["state"] in ("pending", "ready")
                        and (instance_host(sh["shard_id"]) in (job.get("tree_unusable") or ())
                             or (PACK_MARK in sh["shard_id"] and instance_host(sh["shard_id"]) != LOCAL_HOST
                                 and instance_host(sh["shard_id"]) not in online_workers))):
                    sh["state"], sh["ended_at"] = "cancelled", now
                    shard_updates.append({"shard_id": sh["shard_id"], "state": "cancelled", "ended_at": now})
            # The build runs that ended or went back to wait this tick (`build_hosts`).
            ended: dict[str, str] = {}
            for u in shard_updates:
                if "state" in u:
                    ended[u["shard_id"]] = u["state"]
            spec_by_id = shard_specs(job)  # with the rows made this tick (instances, `via`)
            for sid, state in list(ended.items()):
                # A fetch that could not unpack (no archive, other sources, its pack failed or did
                # not run) is built there instead: never a wait for outputs that will not come.
                spec = spec_by_id.get(sid) or {}
                if spec.get("archive") != "unpack" or state not in ("failed", "skipped"):
                    continue
                host = instance_host(sid)
                if host != LOCAL_HOST and host not in online_workers:
                    continue
                sh = next(x for x in job["shards"] if x["shard_id"] == sid)
                self.events.event("archive_miss", now, job=job["id"], who=job["who"], shard=sid,
                                  host=self._host_label(host), exit=sh.get("exit_code"), state=state,
                                  reason=self._archive_miss_reason(job, spec, sh, state))
                sh.update(state="ready", ready_at=now, ended_at=None, archive_source=None)
                shard_updates.append({"shard_id": sid, "state": "ready", "ready_at": now, "ended_at": None,
                                      "archive_source": None})
                row = self._build_row(job, sid, "pending", host, now, via=None)
                if row is not None:
                    build_updates.append(row)
                ended[sid] = "ready"
            spec_by_id = shard_specs(job)
            for sid, state in ended.items():
                spec = spec_by_id.get(sid) or {}
                if spec.get("kind") != "build" or state == "running":
                    continue
                if spec.get("instance_of"):
                    host = instance_host(sid)
                elif sid in run_hosts:
                    host = run_hosts[sid]
                else:
                    continue
                lost_host = host != LOCAL_HOST and host not in online_workers
                if state == "done" and not lost_host:
                    # Its outputs' sources (archive transfer): what its run reported, else unknown.
                    row = self._build_row(job, sid, "done", host, now,
                                          source=self._run_sources.pop((job["id"], sid), None))
                elif state == "failed" and not lost_host:
                    row = self._build_row(job, sid, "failed", host, now)
                elif state in ("ready", "pending") and spec_by_id.get(sid, {}).get("instance_of") and not lost_host:
                    row = self._build_row(job, sid, "pending", host, now)  # an instance waits to run again
                else:
                    row = self._build_row(job, sid, None, host, now)
                if row is not None:
                    build_updates.append(row)
            build_ids = {sid for sid, spec in spec_by_id.items()
                         if spec.get("kind") == "build" and not spec.get("instance_of")}
            newly_done = {u["shard_id"] for u in shard_updates if u.get("state") == "done"} & build_ids
            build_rows = [sh for sh in job["shards"] if sh["shard_id"] in build_ids]
            if newly_done and build_rows and all(sh.get("state") == "done" and sh.get("started_at") is not None
                                                and sh.get("ended_at") is not None for sh in build_rows):
                hosts = {self._run_host(sh) for sh in build_rows}
                starts = [float(sh["started_at"]) for sh in build_rows]
                ends = [float(sh["ended_at"]) for sh in build_rows]
                single_host = len(hosts) == 1
                self.events.event("build_closure", now, job=job["id"],
                                  host=self._host_label(next(iter(hosts))) if single_host else None,
                                  single_host=single_host, build_shards=len(build_rows),
                                  elapsed_s=round(max(ends) - min(starts), 3),
                                  shard_wall_s=round(sum(float(sh.get("wall_s") or 0.0) for sh in build_rows), 3))
            term = job_terminal_state(job)
            if term:
                job["state"] = term
                job["ended_at"] = now
                self.store.update_job_state(
                    job_id=job["id"], state=term, ended_at=now, shards=shard_updates, build_hosts=build_updates,
                    tree_unusable=tree_unusable,
                )
                self._notify_job_terminal(job, term)
            elif shard_updates or build_updates or tree_unusable is not None:
                self.store.update_job_state(job_id=job["id"], shards=shard_updates, build_hosts=build_updates,
                                            tree_unusable=tree_unusable)
            if not term:  # a worker keeps the tree of a job while it has its outputs or runs a shard in it
                for host in {r["host"] for r in job.get("build_hosts") or []} | {
                        self._run_host(sh) for sh in job["shards"] if sh["state"] == "running" and sh.get("tree") == "host"}:
                    if host in tree_jobs:
                        tree_jobs[host].add(job["id"])
        self._flush_held_results(jobs, now)
        # Shards that ended without a receipt (cancelled, lost, killed) keep what they earned.
        running_keys = {(j["id"], sh["shard_id"]) for j in jobs for sh in j["shards"] if sh["state"] == "running"}
        self._credit.retain(running_keys)
        self._neighbours.retain(running_keys)
        if self._workload_neighbours is not None:
            try:
                self._workload_neighbours.retain(running_keys)
            except Exception as exc:
                self._note_workload_failure("expire neighbours", exc)
        for k in [k for k in self._start_est if k not in running_keys]:
            del self._start_est[k]
        if self._restored is not None:  # the first tick after the read-back
            if running_seen:
                print(f"queue {self.queue_name}: est_restored {self._est_found}/{running_seen}", file=sys.stderr, flush=True)
            self._restored = None
        for k in [k for k in self._live_cpu_used if k not in running_keys]:
            del self._live_cpu_used[k]
        for k in [k for k in self._live_cpu_meas if k not in running_keys]:
            del self._live_cpu_meas[k]

        # Acknowledge orphaned receipts and kill orphaned units on workers for tokens no longer running
        for wname, wstate in worker_states.items():
            active_toks = active_remote_tokens.get(wname, set())
            for rtok in (wstate.get("receipts") or {}).keys():
                if rtok not in active_toks:
                    next_acks.setdefault(wname, set()).add(str(rtok))
            for utok in (wstate.get("units") or {}).keys():
                if utok not in active_toks:
                    next_kills.setdefault(wname, set()).add(str(utok))

        # Prune completed remote kills; while an online worker still has a pending kill for a
        # requeued shard, keep that shard from re-launching on any host until confirmed dead.
        for pk_key in list(self._pending_remote_kills.keys()):
            pk_w, pk_tok = self._pending_remote_kills[pk_key]
            w_units = ((worker_states.get(pk_w) or {}).get("units") or {})
            if pk_w not in online_workers or (pk_tok not in next_kills.get(pk_w, set()) and pk_tok not in w_units):
                self._pending_remote_kills.pop(pk_key, None)

        # 2. Host & cgroup memory pressure response (local host, then each online remote worker)
        headroom = float(metrics.mem_headroom_gib or 0.0)
        queue_mem_room = self.containment.queue_mem_room_gib()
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
        if headroom < self.qcfg.mem_kill_gib:
            pressure_reason = "host_floor"
        elif queue_mem_room is not None and cg_kill_floor > 0.0 and queue_mem_room < cg_kill_floor:
            pressure_reason = "cgroup_floor"
        elif self._cg_thrash_streak >= 2 and (now - self._last_thrash_evict_t) >= 10.0:
            pressure_reason = "cgroup_thrash"
        elif (
            mem_psi is not None
            and psi_growing
            and mem_psi.get("full10", 0.0) >= 10.0
            and (now - self._last_psi_evict_t) >= 10.0
            and memory_short(headroom, queue_mem_room, self.qcfg)
        ):
            pressure_reason = "cgroup_psi"

        local_running = [r for r in running_views if r.worker is None]
        if pressure_reason and local_running:
            victim = pick_memory_victim([
                {
                    "job_id": r.job_id,
                    "shard_id": r.shard_id,
                    "prio": r.prio,
                    "mem_gib": r.mem_gib,
                    "bound_gib": r.bound_gib,
                    "typical_gib": r.typical_gib,
                    "started_at": r.started_at,
                    "idempotent": r.idempotent,
                }
                for r in local_running
            ])
            if victim:
                local_preempted = True
                if pressure_reason == "cgroup_psi":
                    self._last_psi_evict_t = now
                elif pressure_reason == "cgroup_thrash":
                    self._last_thrash_evict_t = now
                    self._cg_thrash_streak = 0
                vkey = (victim["job_id"], victim["shard_id"])
                target = kill_targets.get(vkey)
                vspec: dict[str, Any] = {}
                vjob: dict[str, Any] = {}
                if target:
                    vunit, vpid, vpgid, vjob, vspec = target
                    backend_for_unit(vunit, self.containment).kill_unit(vunit, pid=vpid, pgid=vpgid, grace_s=5.0)
                    backend_for_unit(vunit, self.containment).cleanup_unit(vunit)
                ran_s = max(1.0, now - float(victim["started_at"]))
                if vspec:
                    self._record_shard_history(vspec, now,
                        anon_gib=float(victim["mem_gib"]),
                        mean_cores=float(vspec.get("cores", 1.0)),
                        wall_s=ran_s,
                        exit_code=MEMORY_KILL_EXIT,
                        typ_gib=victim["typical_gib"],
                        censored=True,
                    )
                can_requeue = (
                    bool(vspec.get("idempotent"))
                    and self._preemptions.get(vkey, 0) < self.qcfg.max_preemptions
                )
                workload_fields = {}
                if "key_workload" in vspec:
                    attempt = next(row["attempts"] for row in vjob["shards"] if row["shard_id"] == vkey[1])
                    workload_fields = {
                        **self._workload_fields(vspec, attempt=int(attempt)),
                        **self._build_completion_fields(vspec, {}, success=False),
                    }
                if can_requeue:
                    self._preemptions[vkey] = self._preemptions.get(vkey, 0) + 1
                    preempted_keys.add(vkey)
                    self.events.event(
                        "preempt", now, reason=pressure_reason, requeued=True,
                        job=victim["job_id"], shard=victim["shard_id"], who=vjob.get("who"),
                        prio=victim["prio"], mem_gib=round(victim["mem_gib"], 2),
                        bound_gib=round(victim["bound_gib"], 2), ran_s=round(ran_s, 1),
                        headroom_gib=round(headroom, 2),
                        queue_mem_room_gib=None if queue_mem_room is None else round(queue_mem_room, 2),
                        floor_gib=cg_kill_floor if pressure_reason == "cgroup_floor" else self.qcfg.mem_kill_gib,
                        **workload_fields,
                    )
                    self.store.update_job_state(
                        job_id=victim["job_id"],
                        shards=[{
                            "shard_id": victim["shard_id"],
                            "state": "ready",
                            "blocked_why": "preempted",
                            "attempt_pid": None,
                            "attempt_pgid": None,
                        }],
                    )
                else:
                    self.events.event(
                        "kill", now, reason=pressure_reason, job=victim["job_id"], shard=victim["shard_id"],
                        mem_gib=round(victim["mem_gib"], 2), bound_gib=round(victim["bound_gib"], 2),
                        headroom_gib=round(headroom, 2),
                        queue_mem_room_gib=None if queue_mem_room is None else round(queue_mem_room, 2),
                        floor_gib=cg_kill_floor if pressure_reason == "cgroup_floor" else self.qcfg.mem_kill_gib,
                        **workload_fields,
                    )
                    if pressure_reason == "host_floor":
                        detail = (
                            f"host mem headroom {headroom:.1f}G < {self.qcfg.mem_kill_gib:.1f}G "
                            f"(avail {metrics.mem_avail_gib:.1f}G); "
                            f"killed {victim['job_id']}/{victim['shard_id']} ({victim['mem_gib']:.1f}G)"
                        )
                    elif pressure_reason == "cgroup_floor":
                        detail = (
                            f"queue cgroup room {queue_mem_room:.1f}G < {cg_kill_floor:.1f}G; "
                            f"killed {victim['job_id']}/{victim['shard_id']} ({victim['mem_gib']:.1f}G)"
                        )
                    elif pressure_reason == "cgroup_thrash":
                        detail = (
                            f"queue cgroup reclaim thrash (refault {refault_mib_s:.1f} MiB/s, "
                            f"scan {scan_mib_s:.1f} MiB/s); "
                            f"killed {victim['job_id']}/{victim['shard_id']} ({victim['mem_gib']:.1f}G)"
                        )
                    else:
                        detail = (
                            f"queue cgroup memory PSI full10={(mem_psi or {}).get('full10', 0.0):.1f}%; "
                            f"killed {victim['job_id']}/{victim['shard_id']} ({victim['mem_gib']:.1f}G)"
                        )
                    self.store.create_alert(kind="mem_kill", detail=detail)
                    self.store.update_job_state(
                        job_id=victim["job_id"],
                        shards=[{
                            "shard_id": victim["shard_id"],
                            "state": "failed",
                            "exit_code": MEMORY_KILL_EXIT,
                            "peak_gib": victim["mem_gib"],
                            "ended_at": now,
                        }],
                    )
                    self._preemptions.pop(vkey, None)
                self._live_units.pop(vkey, None)
                self._live_cpu_prev.pop(vkey, None)
                self._live_cpu_ema.pop(vkey, None)
                self._live_cpu_meas.pop(vkey, None)
                self._lost_since.pop(vkey, None)
                running_views = [r for r in running_views if (r.job_id, r.shard_id) != vkey]

        # 2b. Remote worker memory pressure response (strictly scoped to each pressured worker;
        # at most one eviction per fresh worker state snapshot and never while a kill is in flight)
        for wname, wstate in sorted(online_workers.items()):
            w_reason = wstate.get("pressure_reason")
            w_updated_at = float(wstate.get("_updated_at") or 0.0)
            w_running = [r for r in running_views if r.worker == wname]
            if (
                not w_reason
                or not w_running
                or next_kills.get(wname)
                or w_updated_at <= self._last_worker_pressure_t.get(wname, 0.0)
            ):
                continue
            victim = pick_memory_victim([
                {
                    "job_id": r.job_id,
                    "shard_id": r.shard_id,
                    "prio": r.prio,
                    "mem_gib": r.mem_gib,
                    "bound_gib": r.bound_gib,
                    "typical_gib": r.typical_gib,
                    "started_at": r.started_at,
                    "idempotent": r.idempotent,
                }
                for r in w_running
            ])
            if not victim:
                continue
            self._last_worker_pressure_t[wname] = w_updated_at
            worker_preempted.add(wname)
            vkey = (victim["job_id"], victim["shard_id"])
            rtarget = remote_kill_targets.get(vkey)
            vspec = {}
            vjob = {}
            vtok = ""
            if rtarget:
                _, vtok, vjob, vspec = rtarget
                if vtok:
                    next_kills.setdefault(wname, set()).add(vtok)
                    if wname in next_runs:
                        next_runs[wname].pop(vtok, None)
            ran_s = max(1.0, now - float(victim["started_at"]))
            if vspec:
                self._record_shard_history(vspec, now,
                    anon_gib=float(victim["mem_gib"]),
                    mean_cores=float(vspec.get("cores", 1.0)),
                    wall_s=ran_s,
                    exit_code=MEMORY_KILL_EXIT,
                    typ_gib=victim["typical_gib"],
                    censored=True,
                )
            can_requeue = (
                bool(vspec.get("idempotent"))
                and self._preemptions.get(vkey, 0) < self.qcfg.max_preemptions
            )
            workload_fields = {}
            if "key_workload" in vspec:
                attempt = next(row["attempts"] for row in vjob["shards"] if row["shard_id"] == vkey[1])
                workload_fields = {
                    **self._workload_fields(vspec, attempt=int(attempt)),
                    **self._build_completion_fields(vspec, {}, success=False),
                }
            if can_requeue:
                self._preemptions[vkey] = self._preemptions.get(vkey, 0) + 1
                preempted_keys.add(vkey)
                if vtok:
                    self._pending_remote_kills[vkey] = (wname, vtok)
                self.events.event(
                    "preempt", now, worker=wname, reason=w_reason, requeued=True,
                    job=victim["job_id"], shard=victim["shard_id"], who=vjob.get("who"),
                    prio=victim["prio"], mem_gib=round(victim["mem_gib"], 2),
                    bound_gib=round(victim["bound_gib"], 2), ran_s=round(ran_s, 1),
                    headroom_gib=wstate.get("mem_headroom_gib"),
                    queue_mem_room_gib=wstate.get("queue_mem_room_gib"),
                    **workload_fields,
                )
                self.store.update_job_state(
                    job_id=victim["job_id"],
                    shards=[{
                        "shard_id": victim["shard_id"],
                        "state": "ready",
                        "blocked_why": "preempted",
                        "attempt_pid": None,
                        "attempt_pgid": None,
                        "attempt_host": None,
                        "attempt_token": None,
                    }],
                )
                # Keep victim in running_views this tick so its write/pool locks hold until kill is confirmed
            else:
                self.events.event(
                    "kill", now, worker=wname, reason=w_reason, job=victim["job_id"], shard=victim["shard_id"],
                    mem_gib=round(victim["mem_gib"], 2), bound_gib=round(victim["bound_gib"], 2),
                    headroom_gib=wstate.get("mem_headroom_gib"),
                    queue_mem_room_gib=wstate.get("queue_mem_room_gib"),
                    **workload_fields,
                )
                detail = (
                    f"{wstate.get('pressure_detail') or f'worker {wname} {w_reason}'}; "
                    f"killed {victim['job_id']}/{victim['shard_id']} ({victim['mem_gib']:.1f}G)"
                )
                self.store.create_alert(kind="mem_kill", detail=detail)
                self.store.update_job_state(
                    job_id=victim["job_id"],
                    shards=[{
                        "shard_id": victim["shard_id"],
                        "state": "failed",
                        "exit_code": MEMORY_KILL_EXIT,
                        "peak_gib": victim["mem_gib"],
                        "ended_at": now,
                    }],
                )
                self._preemptions.pop(vkey, None)
                running_views = [r for r in running_views if (r.job_id, r.shard_id) != vkey]
            self._live_units.pop(vkey, None)
            self._lost_since.pop(vkey, None)

        # Track swap thrash streak
        if metrics.swap_out_mib_s >= 16.0:
            self._thrash_streak += 1
            if self._thrash_streak == 3:
                self.store.create_alert(
                    kind="swap_thrash",
                    detail=f"sustained swap-out {metrics.swap_out_mib_s:.1f} MiB/s (avail {metrics.mem_avail_gib:.1f}G)",
                )
        else:
            self._thrash_streak = 0

        # 3. Run pure 4-stage planner across local host + online remote workers and launch admitted shards
        total_busy_cores = (metrics.cpu_busy_pct / 100.0) * metrics.cores_effective
        # The queue's own CPU over the host sample's interval, shards that ended in it included
        # (before there is an interval, the running shards' rates).
        queue_busy = self._queue_cpu.busy_cores()
        queue_busy_cores = queue_ema_cores if queue_busy is None else queue_busy
        # CPU used beside the queue is left free, except what the kernel already gives priority
        # over the shards (the agents, under cgroup weights): they get it back under contention.
        outside_busy = max(0.0, total_busy_cores - queue_busy_cores - protected_busy)
        local_running = [r for r in running_views if r.worker is None]
        queue_priv = self.containment.queue_mem_priv_gib()
        if queue_priv is None:
            queue_priv = sum(r.mem_gib for r in local_running)

        backpressure: str | None = None
        if refault_mib_s >= 10.0 or scan_mib_s >= 50.0:
            self._reclaim_admission_streak += 1
        else:
            self._reclaim_admission_streak = 0
        if metrics.swap_out_mib_s >= 4.0:
            backpressure = "swap_out"
        elif reclaim_admission_backpressure(self._reclaim_admission_streak, headroom, queue_mem_room,
                                            mem_psi, self.qcfg):
            backpressure = "reclaim"
        elif throttled_cores >= 0.5:
            backpressure = "cpu_throttled"

        local_cpu_budget = max(1.0, self.qcfg.target_cpu * metrics.cores_effective - max(0.0, outside_busy))
        if self.qcfg.cpu_limit_cores is not None and self.qcfg.cpu_limit_cores > 0:
            local_cpu_budget = min(local_cpu_budget, float(self.qcfg.cpu_limit_cores))
        host_avail = headroom - self.qcfg.mem_reserve_gib
        local_avail_room = (
            min(host_avail, queue_mem_room - self.qcfg.mem_cgroup_reserve_gib)
            if queue_mem_room is not None
            else host_avail
        )

        local_caps, local_probed = self._local_capabilities()
        # Each online worker's capabilities: what it found by the current probes (else none yet).
        worker_caps = {w: caps.host_set(st.get("capabilities"), self._probes) for w, st in online_workers.items()}
        worker_views: list[WorkerView] = [
            WorkerView(
                name=LOCAL_WORKER_NAME,
                accepts=frozenset({"build", "task"}),
                allow_exclusive=True,
                is_local=True,
                cpu_budget=local_cpu_budget,
                cpu_used=sum(r.counted_cores for r in local_running),
                avail_room_gib=local_avail_room,
                running=local_running,
                backpressure=backpressure or ("preempted" if local_preempted else None),
                max_starts=self.qcfg.start_limit(queue_mem_room),
                capabilities=local_caps,
            )
        ]
        for wname, wstate in sorted(online_workers.items()):
            w_running = [r for r in running_views if r.worker == wname]
            w_bp = wstate.get("backpressure") or ("preempted" if wname in worker_preempted else None)
            w_ms = wstate.get("max_starts_per_tick")
            worker_views.append(
                WorkerView(
                    name=wname,
                    accepts=frozenset(wstate.get("accepts") or ["task"]),
                    allow_exclusive=False,
                    is_local=False,
                    host_trees=bool(wstate.get("host_trees") and wstate.get("tree_file_limit")),
                    checkouts=bool((wstate.get("checkouts") or {}).get("url")),
                    cpu_budget=float(wstate.get("cpu_budget") or 1.0),
                    cpu_used=sum(r.counted_cores for r in w_running),
                    avail_room_gib=float(wstate.get("avail_room_gib") or 0.0),
                    running=w_running,
                    backpressure=w_bp,
                    max_starts=int(w_ms) if w_ms is not None else self.qcfg.start_limit(),
                    capabilities=worker_caps[wname],
                )
            )

        active_jobs = self.store.list_jobs(queue_name=self.queue_name, active_only=True, limit=200)
        plan_jobs = active_jobs
        if self._pending_remote_kills:
            plan_jobs = []
            for j in active_jobs:
                if any((j["id"], s["shard_id"]) in self._pending_remote_kills for s in j["shards"]):
                    j_copy = dict(j)
                    j_copy["shards"] = [
                        s for s in j["shards"] if (j["id"], s["shard_id"]) not in self._pending_remote_kills
                    ]
                    plan_jobs.append(j_copy)
                else:
                    plan_jobs.append(j)
            preempted_keys.update(self._pending_remote_kills.keys())
        # The tick plans on one source (`PredictorSwitch.plan_predictor`).
        predictor, est_src = self._predictor_switch.plan_predictor(history, now)
        est_stats: dict[str, Any] = {"src": est_src, "rolls": 0, "memo_hits": 0, "ms": 0.0}
        plan_attempts = {(j["id"], s["shard_id"]): int(s["attempts"]) + 1 for j in plan_jobs for s in j["shards"]}
        legacy_estimate = self._plan_estimator(predictor, est_src, history, plan_attempts, est_stats)
        def prepare_workload_estimate(stats: dict[str, Any]) -> Any:
            if self._workload_switch is None:
                return None
            try:
                comparison_history = history.workload_view()
                model, source = self._workload_switch.plan_predictor(comparison_history, now)
                return self._plan_estimator(model, source, comparison_history, plan_attempts, stats, workload=True)
            except Exception as exc:
                self._note_workload_failure("prepare estimate", exc)
                return None

        workload_estimate = prepare_workload_estimate(est_stats) if self.qcfg.workload_identity else None

        def estimate(cand: CandidateShard, worker: str | None) -> PlanEstimate:
            legacy = legacy_estimate(cand, worker)
            if workload_estimate is None or history.memory_key(cand.spec) == cand.spec["key_exact"]:
                return legacy
            try:
                workload = workload_estimate(cand, worker)
                return dataclasses.replace(workload, cores=legacy.cores, expected_s=legacy.expected_s,
                                           src=f"{workload_model.NAMESPACE} {workload.src}")
            except Exception as exc:
                self._note_workload_failure("estimate for admission", exc)
                return legacy

        # Where each job's build outputs are (`build_hosts`), for placement: a running build by its
        # predicted remaining time, as the running shard that builds them counts it.
        remaining = {(r.job_id, r.shard_id): r.remaining_s(now) for r in running_views}
        outputs = {(j["id"], r["build_id"], r["host"]): r for j in plan_jobs for r in j.get("build_hosts") or []}

        def host_builds(job_id: str, build: str, host: str) -> tuple[str, float | None] | None:
            row = outputs.get((job_id, build, host))
            if row is None:
                return None
            if row["state"] == "running":
                left = remaining.get((job_id, row["run"]))
                return ("running", left) if left is not None else ("pending", None)
            return (row["state"], 0.0 if row["state"] == "done" else None)

        plan_res = plan(
            jobs=plan_jobs,
            running=running_views,
            cores_effective=metrics.cores_effective,
            outside_busy_cores=outside_busy,
            mem_headroom_gib=headroom,
            accounts=accounts,
            history=history,
            cfg=self.qcfg,
            now=now,
            hold_allow=hold_allow if not drain else set(),
            queue_mem_room_gib=queue_mem_room,
            workers=worker_views,
            estimate=estimate,
            host_builds=host_builds,
            fetch_from=self._fetch_from(plan_jobs, remaining),
            local_name=self.config.queue_local_name,
        )
        est_stats["ms"] = round(est_stats["ms"], 1)
        if est_stats["ms"] > EST_ALERT_MS:
            self.store.create_alert(
                kind="est_slow", dedup_key=f"est_slow:{self.queue_name}",
                detail=(f"queue {self.queue_name}: the model's estimates took {est_stats['ms']:.0f} ms in one tick "
                        f"({est_stats['rolls']} rolls)"))

        skip_starts = drain
        waits: dict[str, int] = {}
        for why in plan_res.blocked_reasons.values():
            waits[why] = waits.get(why, 0) + 1
        mem_detail: dict[str, float] = {}
        host_bd = linux_mem_breakdown()
        if host_bd:
            mem_detail.update(host_bd)
        cg_bd = self.containment.cgroup_mem_breakdown()
        if cg_bd:
            mem_detail.update(cg_bd)

        jobs_by_id = {j["id"]: j for j in active_jobs}
        started_n = 0
        workload_comparisons = {}
        if self._workload_reservation_shadow is not None and not skip_starts and plan_res.starts:
            try:
                workload_tick = self._workload_reservation_shadow.tick(history, predictor, now)
                workload_comparisons = workload_tick.compare_plan(plan_res.starts)
            except Exception as exc:
                self._disable_workload_shadow(exc)
        if self.qcfg.workload_model_collect and not self.qcfg.workload_identity and not skip_starts:
            if any(cand.spec.get("key_workload") and self.qcfg.workload_collects(cand.spec.get("profile"))
                   for cand in plan_res.starts) and self._collection_open():
                workload_estimate = prepare_workload_estimate({"rolls": 0, "memo_hits": 0, "ms": 0.0})
        if not skip_starts:
            for cand in plan_res.starts:
                j = jobs_by_id[cand.job_id]
                # The first start of a job binds it to its host, in the start's transaction.
                bind = plan_res.placements.get(cand.job_id) if not j.get("host") else None
                if bind is not None:
                    j["host"] = bind["host"]
                    self.events.event(
                        "job_placed", now, job=j["id"], who=j["who"], host=self._host_label(bind["host"]),
                        wait_s=bind["wait_s"], run_s=bind["run_s"],
                        finish_s={self._host_label(h): v for h, v in bind["finish_s"].items()})
                attempt_n = int(next(s for s in j["shards"] if s["shard_id"] == cand.shard_id)["attempts"]) + 1
                key = (j["id"], cand.shard_id)
                local = cand.worker in (None, LOCAL_WORKER_NAME)
                machine = local_name if local else str(cand.worker)
                # The shadow predicts before the start event, which records its predictions; the
                # model's roll the shard was planned with is its own (no second roll).
                tagged = history.memory_key(cand.spec) != cand.spec["key_exact"]
                legacy_spec = {**cand.spec, "key_workload": None} if tagged else cand.spec
                raw = cand.est.raw if cand.est is not None else None
                shadow = self._shadow.predict(machine, legacy_spec, self._tokens(cand.spec),
                                              self._neighbours.running(machine, key), history, now,
                                              raw=None if tagged else raw)
                default = self._default_event(history, legacy_spec)
                if (self._workload_neighbours is not None and self._workload_model_shadow is not None
                        and cand.spec.get("key_workload") and self.qcfg.workload_collects(cand.spec.get("profile"))
                        and self._collection_open()):
                    payload = self._workload_start_payload(
                        history, cand, machine, key, now, tagged, legacy_estimate, workload_estimate)
                    if payload is not None:
                        default["workload_model"] = payload
                bind_host = None if bind is None else bind["host"]
                comparison = workload_comparisons.get(key)
                if local:
                    self._spawn_shard(j, cand, cand.bound_gib, now, shadow, default, history, bind_host=bind_host)
                else:
                    spec_run = self._dispatch_remote_shard(
                        j, cand, cand.bound_gib, machine, online_workers[machine], now, shadow, default,
                        history, bind_host=bind_host)
                    next_runs.setdefault(machine, {})[spec_run["token"]] = spec_run
                    if cand.tree == "host" and machine in tree_jobs:
                        tree_jobs[machine].add(j["id"])
                if comparison is not None:
                    try:
                        self.events.event("workload_reservation_shadow", now, job=j["id"], shard=cand.shard_id,
                                          attempt=attempt_n, worker=machine, key_workload=cand.spec["key_workload"],
                                          **comparison)
                    except Exception as exc:
                        self._disable_workload_shadow(exc)
                        workload_comparisons.clear()
                if shadow is not None:
                    self._shadow.hold(key, attempt_n, machine, shadow)
                self._hold_workload_shadow(key, attempt_n, machine, default.get("workload_model"))
                accounts.aged_dispatches += 1
                started_n += 1
            self._ask_builds(jobs_by_id, plan_res.host_builds, now, plan_res.fetch)
        self._fail_unbuildable(jobs_by_id, plan_res.build_failed, now)
        self._evict_archives(plan_jobs, now)
        limit_acks = self._worker_limits_restored(worker_states, now)
        self._sync_worker_events(online_workers)
        # Publish declarative `worker:<name>:cmd` only when changed (avoids idle DB/SSE churn)
        all_cmd_workers = set(worker_states.keys()) | set(prev_cmds.keys()) | set(next_runs.keys()) | set(next_kills.keys()) | set(next_acks.keys())
        for wname in sorted(all_cmd_workers):
            new_run = next_runs.get(wname, {})
            new_kill = sorted(next_kills.get(wname, set()))
            new_ack = sorted(next_acks.get(wname, set()))
            new_limit_ack = limit_acks.get(wname, [])
            # A worker with host trees removes the trees of jobs not listed (and not running there).
            new_trees = sorted(tree_jobs[wname]) if wname in tree_jobs else None
            pcmd = prev_cmds.get(wname) or {}
            # The git server this worker fetches commits from (`[queues.<q>.workers.<name>]
            # git_url`, else `git_root`); a worker started with `--git-url` keeps its own.
            git_url = self.qcfg.worker_git_url(wname)
            if (
                (pcmd.get("run") or {}) != new_run
                or sorted(pcmd.get("kill") or []) != new_kill
                or sorted(pcmd.get("ack_receipts") or []) != new_ack
                or sorted(pcmd.get("ack_limits") or []) != new_limit_ack
                or pcmd.get("tree_jobs") != new_trees
                or (pcmd.get("capabilities") or {}) != self._probes
                or pcmd.get("git_url") != git_url
            ):
                new_cmd: dict[str, Any] = {
                    "t": now,
                    "dispatcher_host": socket.gethostname(),
                    "run": new_run,
                    "kill": new_kill,
                    "ack_receipts": new_ack,
                    "ack_limits": new_limit_ack,
                    # The probes of the capabilities, which the worker runs (`capabilities.py`).
                    "capabilities": dict(self._probes),
                    "git_url": git_url,
                }
                if new_trees is not None:
                    new_cmd["tree_jobs"] = new_trees
                self._set_worker_cmd(wname, new_cmd)

        busy = self._admission(
            active_jobs, history, set() if skip_starts else {(c.job_id, c.shard_id) for c in plan_res.starts}, now)

        # Each host for the dashboard: its measured CPU (`cpu_meas`, the sum of its shards' in
        # `job_cpu_by_host`) beside the scheduler's counted cores (`cpu_used`), and whether an
        # exclusive shard holds it or it drains for a waiting one.
        started = [] if skip_starts else plan_res.starts

        def host_cpu_meas(host: str) -> float:
            return round(sum((by_host.get(host, 0.0) for by_host in job_cpu_by_host.values()), 0.0), 2)

        def holds_exclusive(running: list[RunningShardView], starts: list[CandidateShard]) -> bool:
            return any(r.pools.get("exclusive", 0) > 0 for r in running) or any(
                (c.spec.get("pools") or {}).get("exclusive", 0) > 0 for c in starts)

        local_started = [c for c in started if c.worker in (None, LOCAL_WORKER_NAME)]
        local_summary: dict[str, Any] = {
            "name": local_name,
            "running": len(local_running) + len(local_started),
            "cpu_meas": host_cpu_meas(local_name),
            "cpu_used": round(sum(r.counted_cores for r in local_running), 2),
            "cpu_budget": round(local_cpu_budget, 2),
            "mem_avail_gib": round(metrics.mem_avail_gib, 2),
            "avail_room_gib": round(local_avail_room, 2),
            # The host's cores (its CPU limit) and swap, for its machine card (as a worker's heartbeat has them).
            "cores_effective": round(metrics.cores_effective, 2),
            "swap_out_mib_s": round(metrics.swap_out_mib_s, 2),
            "containment": self.containment.name,
            "backpressure": backpressure or ("preempted" if local_preempted else None),
            "exclusive": holds_exclusive(local_running, local_started),
            "draining": LOCAL_WORKER_NAME in plan_res.draining,
            # Its capabilities; None while its probes run.
            "capabilities": None if local_probed is None else sorted(local_caps),
        }
        if nfs is not None:
            local_summary["nfs"] = nfs
        workers_summary: dict[str, dict[str, Any]] = {}
        for wname, wstate in sorted(online_workers.items()):
            w_running = [r for r in running_views if r.worker == wname]
            w_starts = [c for c in started if c.worker == wname]
            workers_summary[wname] = {
                "running": len(w_running) + len(w_starts),
                "cpu_meas": host_cpu_meas(wname),
                "cpu_used": round(sum(r.counted_cores for r in w_running), 2),
                "cpu_budget": round(float(wstate.get("cpu_budget") or 0.0), 2),
                "mem_avail_gib": wstate.get("mem_avail_gib"),
                "avail_room_gib": wstate.get("avail_room_gib"),
                "queue_working_set_v1_gib": wstate.get("queue_working_set_v1_gib"),
                "queue_priv_gib": wstate.get("queue_priv_gib"),
                "mapped_v1_by_tree": wstate.get("mapped_v1_by_tree"),
                "accepts": wstate.get("accepts") or ["task"],
                "containment": wstate.get("containment"),
                "backpressure": wstate.get("backpressure"),
                "refault_mib_s": wstate.get("refault_mib_s"),
                "scan_mib_s": wstate.get("scan_mib_s"),
                "mem_psi": wstate.get("mem_psi"),
                "mem_model": mem_model_summary(w_running, self.qcfg),
                "exclusive": holds_exclusive(w_running, w_starts),
                "draining": wname in plan_res.draining,
                "capabilities": (None if self._probes and (wstate.get("capabilities") or {}).get("probes") != self._probes
                                 else sorted(worker_caps[wname])),
            }
            if wstate.get("nfs"):
                workers_summary[wname]["nfs"] = wstate["nfs"]
            # Its host's CPU as the worker measured it, under the names of the local host's in the
            # tick event; absent what a worker of an earlier version does not report.
            for key, wkey in WORKER_CPU_FIELDS:
                if wstate.get(wkey) is not None:
                    workers_summary[wname][key] = wstate[wkey]

        tick_ev: dict[str, Any] = {
            "running": len(running_views),
            "started": started_n,
            "waiting": len(plan_res.blocked_reasons),
            "waits": waits,
            "cpu_budget": plan_res.cpu_budget,
            "cpu_used": plan_res.cpu_used,
            "busy_cores": round(total_busy_cores, 2),
            "queue_busy": round(queue_busy_cores, 2),
            "outside_busy": round(outside_busy, 2),
            "protected_busy": round(protected_busy, 2),
            "cores": round(metrics.cores_effective, 2),
            "mem_avail_gib": round(metrics.mem_avail_gib, 2),
            "headroom_gib": round(headroom, 2),
            "queue_priv_gib": round(queue_priv, 2),
            "queue_mem_room_gib": None if queue_mem_room is None else round(queue_mem_room, 2),
            "mem_room_gib": plan_res.mem_room_gib,
            "mem_room_raw_gib": plan_res.mem_room_raw_gib,
            "committed_typ_gib": plan_res.committed_typ_gib,
            "committed_tail_gib": plan_res.committed_tail_gib,
            "mem_model": mem_model_summary([r for r in running_views if r.worker is None], self.qcfg),
            "swap_out_mib_s": round(metrics.swap_out_mib_s, 2),
            "aged_hold": list(plan_res.aged_hold_for) if plan_res.aged_hold_for else None,
            "shadow_s": plan_res.shadow_s,
            "hold": hold_allow is not None,
            "drain": drain,
            "waiting_core_h": busy["waiting_core_h"],
            "busy": busy["active"],
            "est": est_stats,
        }
        if backpressure is not None:
            tick_ev["backpressure"] = backpressure
        if throttled_cores > 0.0:
            tick_ev["cpu_throttled_cores"] = round(throttled_cores, 2)
        if refault_mib_s > 0.0 or scan_mib_s > 0.0:
            tick_ev["cg_refault_mib_s"] = round(refault_mib_s, 2)
            tick_ev["cg_scan_mib_s"] = round(scan_mib_s, 2)
        if mem_psi is not None:
            psi_log = {k: v for k, v in mem_psi.items() if k in ("some10", "full10")}
            if psi_log:
                tick_ev["mem_psi"] = psi_log
        if mem_detail:
            tick_ev["mem_detail"] = mem_detail
        if nfs is not None:
            tick_ev["nfs"] = nfs
        if workers_summary:
            tick_ev["workers"] = workers_summary
        closed = self._delivered.add(now, {w: (r, u) for w, (r, u) in credits.items()}, len(running_views))
        if closed is not None:
            self.events.event("window", now, **closed)
        delivered = self._delivered.trailing(now)
        tick_ev["delivered"] = delivered
        self.events.event("tick", now, **tick_ev)
        self._log_host_waits(now, plan_res.host_waits, local_name)

        # Log each change of a waiting shard's reason (the persisted one is the last tick's), so waits
        # can be attributed afterwards; a shard that starts ends its wait with the `start` event.
        started_keys = set() if skip_starts else {(c.job_id, c.shard_id) for c in plan_res.starts}
        for j in active_jobs:
            for sh in j["shards"]:
                key = (j["id"], sh["shard_id"])
                new_why = plan_res.blocked_reasons.get(key)
                if (sh["state"] == "ready" and new_why is not None and new_why != sh.get("blocked_why")
                        and key not in preempted_keys and key not in started_keys):
                    self.events.event("wait", now, job=j["id"], shard=sh["shard_id"], old=sh.get("blocked_why"), new=new_why)

        # Persist blocked_why annotations for `queue list` (keep `"preempted"` on freshly preempted shards)
        blocked_by_job: dict[str, list[dict[str, Any]]] = {}
        for (jid, sid), why in plan_res.blocked_reasons.items():
            if (jid, sid) in preempted_keys:
                continue
            blocked_by_job.setdefault(jid, []).append({"shard_id": sid, "blocked_why": why})
        for jid, upd in blocked_by_job.items():
            self.store.update_job_state(job_id=jid, shards=upd)

        self.store.set_queue_meta(self.queue_name, "accounts", accounts.to_dict())
        table = process_table() if (self._service_names or self._local_guard.enabled) else []
        if not drain:
            self._ensure_services(table, shard_pgids, now)
        if self._local_guard.enabled:
            self._local_guard.check(now=now, table=table, exclude_pgids=shard_pgids)
        tick_summary: dict[str, Any] = {
            "t": now,
            "running_shards": len(running_views) + started_n,
            "started": started_n,
            "cpu_budget": plan_res.cpu_budget,
            "cpu_used": plan_res.cpu_used,
            "mem_avail_gib": round(metrics.mem_avail_gib, 2),
            "mem_slab_gib": None if metrics.mem_slab_gib is None else round(metrics.mem_slab_gib, 2),
            "mem_room_gib": plan_res.mem_room_gib,
            "hold": bool(hold_allow is not None),
            "containment": self.containment.name,
            "job_cpu_by_host": {j: {h: round(c, 3) for h, c in by_host.items()} for j, by_host in job_cpu_by_host.items()},
            "local": local_summary,
            "stalled": stalled,
            "job_mem_gib": {k: round(v, 3) for k, v in job_mem_gib.items()},
            "local_shards_mem_gib": round(sum(r.mem_gib for r in local_running), 3),
            "services_mem_gib": self._services_mem_gib(table, shard_pgids),
            "delivered": delivered,
            "busy": busy,
            "model": self._predictor_switch.info(now),
        }
        if workers_summary:
            tick_summary["workers"] = workers_summary
        # Forget shards that are no longer running.
        live_stalled = {(x["job_id"], x["shard_id"]) for x in stalled}
        for k in [k for k in self._idle_since if k not in live_stalled]:
            del self._idle_since[k]
        self.store.set_queue_meta(self.queue_name, "last_tick", tick_summary)
        return tick_summary

    def _log_host_waits(self, now: float, host_waits: dict[str, Any], local_name: str) -> None:
        """Log the plan's `host_waits` (the local host under its name) when it differs from the
        last one logged and at least `HOST_WAITS_EVERY_TICKS` ticks have passed since."""
        self._host_waits_ticks += 1
        got = {**host_waits, "hosts": {local_name if h == LOCAL_WORKER_NAME else h: e
                                       for h, e in (host_waits.get("hosts") or {}).items()}}
        if got != self._host_waits_logged and self._host_waits_ticks >= HOST_WAITS_EVERY_TICKS:
            self.events.event("host_waits", now, **got)
            self._host_waits_logged = got
            self._host_waits_ticks = 0

    def serve(self, *, interval_s: float = 5.0, once: bool = False, drain: bool = False, take_over: bool = False) -> int:
        self._acquire_lock()
        foreign = self.foreign_running_shards()
        if foreign and not take_over:
            self._release_lock()
            where = ", ".join(f"{n} on {h}" for h, n in sorted(foreign.items()))
            raise RuntimeError(
                f"running shards were started on another host ({where}): run the dispatcher there, "
                "or let them finish there first (`queue serve --drain`); `--take-over` counts them as lost")
        self._start_managed_services()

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
                    summary = self.tick(drain=drain)
                except StoreBusy as e:
                    if once:
                        raise
                    # Transient; a retried tick reconciles like a dispatcher restart.
                    print(f"queue serve: store busy, retrying next tick: {e}", file=sys.stderr, flush=True)
                    time.sleep(max(0.5, interval_s))
                    continue
                if once:
                    return 0
                if drain and summary["running_shards"] == 0:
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
            self._release_lock()
