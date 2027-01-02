# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Single-writer `queue serve` dispatcher: DB state machine, placement, notifications."""

from __future__ import annotations

import dataclasses
import ipaddress
import math
import os
import selectors
import signal
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from ..config import DasteamConfig, QueueConfig, shard_cpu_cap
from ..file_links import link_host, stamp_local_paths
from ..machine_names import MachineNames
from .checks import result_hints
from .delivered import DeliveredWindows, ShardCredit
from .eventlog import LogArchive, QueueEventLog, QueueSeriesLog
from .manifest import no_build_job, normalize_cmd_tokens
from .runner import PERM_DENIED_MAX_PATHS
from .rundata import CLOSE_EVS, START_EV, log_files, record_from_series, run_events
from . import capabilities as caps
from . import speed
from . import source
from .bell import Bell, dispatcher_bell, ring, worker_bell
from .runstore import RunStoreError, RunStoreWriter, rebuild_owed, runs_path
from ..platform import singleton
from ..platform.containment import CPU_CONTENTION_KEYS, CPU_MAX_PERIOD_US, MEM_STALL_KEYS, CgroupV2Backend
from ..platform.metrics import boot_id, memory_sum_words
from ..store.client import RemoteStore
from ..store.common import SHARD_HISTORY_WINDOW_S
from ..store.db import LocalStore
from ..util import StoreBusy, atomic_write_text, day_start, fmt_ts, host_name, now_ts
from . import archive, attempt_files, blocked, results
from .build_estimates import TIMEOUT_FACTOR, inputs_of, is_build
from .estimator import Estimator
from .scheduler import (
    KILLED_RUNS_AGE_S,
    MEMORY_KILL_EXIT,
    REMOTE_HOST_PREFIX,
    TERMINAL_SHARD_STATES,
    TREE_UNUSABLE_EXIT,
    KEYS_GONE_EXIT,
    Accounts,
    AgedHold,
    CandidateShard,
    History,
    PlanEstimate,
    LastPlacement,
    PlanResult,
    RunningShardView,
    WorkerView,
    advance_dag,
    builds_not_there,
    host_cpu_used,
    busy_after,
    busy_limit_after,
    default_plan_estimate,
    effective_prio,
    extract_error_lines,
    PACK_MARK,
    APPLY_KEY,
    APPLY_MARK,
    after_closure,
    collided_paths,
    apply_id,
    is_apply_of,
    result_writers,
    JobKeys,
    job_keys,
    source_identity,
    output_checkouts,
    instance_host,
    instance_id,
    pack_id,
    run_files,
    job_terminal_state,
    pick_memory_victim,
    plan,
    _timed,
    mem_model_summary,
    running_charge,
    run_host,
    runs_again,
    planning_spec,
    shard_mem_cap_gib,
    shard_specs,
    size_key,
    waiting_core_s,
)
from .worker import WORKER_STALE_S, worker_cmd_key, worker_state_key

# A tick whose estimates (the model's rolls) take longer than this raises one alert.
EST_ALERT_MS = 1000.0
# A longer tick logs the times of all parts of `plan_and_start` (`fn_ms`), any other only these.
SLOW_TICK_MS = 1000.0
FN_MS_ALWAYS = frozenset({"_Placement.run", "_aged_hold", "_fair_share"})
# The `host_waits` event is logged when it differs from the last one logged, at most once per this
# many ticks (docs/scheduling.md, "Why a machine takes no work").
HOST_WAITS_EVERY_TICKS = 6
# How long the most room a machine has had counts as what it can hold (`Dispatcher._most_room`).
ROOM_WINDOW_S = 3600.0
# A shard that its machine's memory ended while alone there had reached at least this share of the
# most room of that window, or what ended it was outside the queue (`Dispatcher._own_size`).
OWN_SIZE_SHARE = 0.8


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
    est: PlanEstimate, job_id: str, *, resident: float,
) -> dict[str, Any]:
    """The running view's checkout key, expected mapped size and resident mapped size.

    A missing sample is resident 0, which over-charges the tree rather than dropping it."""
    checkout, mapped, res = running_charge(est, job_id, resident=resident)
    return {"checkout": checkout, "mapped_gib": mapped, "mapped_resident_gib": res}


# The runtime thread-pool hints a shard gets from its declared cores: the variable and its value's
# form (`{n}` is the declared cores), as the variable's reader takes it. A shard's own `env` wins.
DEFAULT_THREAD_ENV_VARS = {
    "RAYON_NUM_THREADS": "{n}",
    "CARGO_BUILD_JOBS": "{n}",
    "OMP_NUM_THREADS": "{n}",
    "OPENBLAS_NUM_THREADS": "{n}",
    "MKL_NUM_THREADS": "{n}",
    "NUMEXPR_NUM_THREADS": "{n}",
    "TOKIO_WORKER_THREADS": "{n}",
    "GOMAXPROCS": "{n}",
    "MAKEFLAGS": "-j{n}",
}

# How often the dispatcher deletes the git server's refs of ended jobs (`source.sweep`).
SOURCE_SWEEP_S = 3600.0

# A successful result held for a batch (notify policy `batch`) is mailed at the latest this long
# after it was held, even while its submitter still has jobs in the queue.
RESULT_BATCH_S = 60.0

# Queue meta key holding active job IDs whose first failed build was already mailed
# (`Dispatcher._notify_early_build_failure`), so later build failures or restarts never re-mail.
BUILD_FAIL_MAILED_KEY = "build_fail_mailed"
# A pin costs when a shard has waited this long for its pinned host while another had room for it
# throughout: its submitter and their managers get one mail for the job (`_mail_pin_cost`).
PIN_COST_S = 600.0
PIN_COST_MAILED_KEY = "pin_cost_mailed"

# The time between two ticks of `queue serve` when nothing wakes it (its `interval_s`).
TICK_INTERVAL_S = 5.0

# A tick debits a running shard at most this many intervals of fair share (`Dispatcher._debit_s`).
# A tick that follows a full rest, its own work included, comes well within two. A longer gap is
# one in which the dispatcher did not run (a machine asleep, the clock set): it is not charged to
# whoever has a shard running at its end.
MAX_DEBIT_INTERVALS = 2

# Below this many cores (EMA) a running shard counts as idle: no progress, whatever it waits on.
STALL_CORES = 0.02

# The active jobs a tick works on beside the running ones and those to cancel: this many, by
# class, then the oldest (`tick_jobs`). A job beyond them waits, its shards unplanned. The limit
# bounds the tick: each job costs about 0.7 ms and each waiting shard at least 0.25 ms.
TICK_JOBS = 200

# `queue serve` rests at least this long between ticks.
MIN_REST_S = 0.5
# Wait between reconnect attempts of a remote receipt-event watcher.
EVENT_RECONNECT_S = 2.0

# After a tick that changed a row only the next tick acts on (`Dispatcher._tick_again`) the next
# one follows at once, without the rest: at most this many in a row, so that rows that keep
# changing (two rules that undo each other) cost this many ticks per rest and never a busy loop.
# A chain needs one per row, and the end of the row itself wakes the dispatcher.
MAX_IMMEDIATE_TICKS = 8

# Admission ignores a busy flag (`last_tick.busy`) from a tick older than this: with the
# dispatcher down, a stale flag must not refuse every submission.
BUSY_STALE_S = 60.0

# How long a run is held that a stale worker had, and one that an online worker does not show: a
# worker or a store under load reports late, and a run given up too soon is done twice.
LOST_STALE_S = 5.0
LOST_UNSEEN_S = 60.0
# After this many losses by online workers a shard fails, with its own reason (`lost:<n>`, `blocked`).
LOST_UNSEEN_MAX = 5
# How long a given-up run is remembered, for its receipt or unit to show up (a worker keeps a receipt
# an hour at most).
GIVEN_UP_KEEP_S = 3600.0

# A shard whose checkout was found broken (`checkouts.broken`) is run again in another, up to this
# many times; the next time it fails with the checkout's own reason (exit `results.RESULT_EXIT`).
# After this many broken checkouts of one job on one worker, the job runs no more shards there
# (`jobs.tree_unusable`).
BROKEN_CHECKOUT_REQUEUES = 3
BROKEN_CHECKOUTS_PER_HOST = 2

# A shard that failed on a file another shard of its job wrote at the same time (`collided_paths`) is
# run again up to this many times, then fails as any other.
COLLISION_REQUEUES = 2


# A machine with at least this share of its cores busy is full (`cpu_contended`): above the default
# `target_cpu`, and below what a machine reaches whose container may not use all of its cores.
CPU_FULL = 0.92

# Each worker's host CPU in the tick event (its `workers` entry): the tick event's names, from the
# worker state's keys.
WORKER_CPU_FIELDS = (
    ("busy_cores", "busy_cores"),
    ("queue_busy", "queue_busy_cores"),
    ("services_busy", "services_busy_cores"),
    ("outside_busy", "outside_busy_cores"),
    ("outside_smooth", "outside_smooth_cores"),
    ("cpu_throttled_cores", "throttled_cores"),
)


def reachable_event_urls(workers: dict[str, dict[str, Any]], here: str) -> dict[str, str]:
    """By worker, the event server (`events_url`) the dispatcher on host `here` writes its commands
    through. A loopback address names the worker's own machine (its end of a tunnel), so of a worker
    on another host it is not used: such a worker gets the address another worker advertises, the
    first by name, or none when there is no other. Every advertised server serves this queue's
    store, since the workers' states came through it. A worker that reports no host keeps its own."""
    urls: dict[str, str] = {}
    behind: list[str] = []
    for wname, state in sorted(workers.items()):
        url = state.get("events_url")
        if not isinstance(url, str) or not url.startswith(("http://", "https://")):
            continue
        if _is_loopback(url) and state.get("host") not in (None, here):
            behind.append(wname)
        else:
            urls[wname] = url
    shared = next(iter(urls.values()), None)
    if shared is not None:
        urls.update(dict.fromkeys(behind, shared))
    return urls


def _is_loopback(url: str) -> bool:
    try:
        name = urlsplit(url).hostname or ""
        return name == "localhost" or ipaddress.ip_address(name).is_loopback
    except ValueError:  # a host name
        return False


def cpu_contended(wstate: dict[str, Any]) -> bool:
    """Whether the machine's CPU is full or the queue's throttled, by its worker's state: its
    shards' measured CPU is then what they were given, not what they need."""
    if float(wstate.get("throttled_cores") or 0.0) >= 0.1:
        return True
    cores = float(wstate.get("cores_effective") or 0.0)
    return cores > 0 and float(wstate.get("busy_cores") or 0.0) >= CPU_FULL * cores


def cap_throttled(rec: dict[str, Any]) -> bool:
    """Whether a run's own CPU limit (its receipt's `cap_cores`) throttled it in at least half of the
    periods of its run: its measured CPU is then what the limit gave it, not what it needs."""
    if rec.get("cap_cores") is None:
        return False
    return 2 * int(rec.get("nr_throttled") or 0) * CPU_MAX_PERIOD_US >= float(rec.get("wall_s") or 0.0) * 1e6 > 0


def job_writes(job: dict[str, Any]) -> dict[str, list[str]]:
    """What every run of a job with a commit is told of the whole job's writes (`writes_back`):
    its declared ones (`job_paths`) and those of its builds (`build_paths`). They follow from the
    manifest alone. A job of 700 writers has 280 KB of them, so a worker that takes them so
    (its state's `job_writes`) gets them once per job in its command, not in each run."""
    writes = job["manifest"]["source"].get("writes") or {}
    builds = {s["id"] for s in job["manifest"].get("shards") or [] if s.get("kind") == "build"}
    return {"job_paths": sorted({p for ps in writes.values() for p in ps}),
            "build_paths": sorted({p for b, ps in writes.items() if b in builds for p in ps})}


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

@dataclass
class TickState:
    """One tick's state (`Dispatcher.tick`): what its inputs gave and what its phases hand on, in
    their order: `_tick_inputs`, `_reconcile`, `_memory_pressure`, `_plan_and_start`,
    `_publish_commands`, `_summaries`. A field is set by the phase that names it and read by those
    after it."""

    # The tick's time, and whether it only drains (starts nothing).
    now: float
    drain: bool
    # The history of finished runs (`_current_history`): the running shards' estimates and caps, the
    # plan, the waiting work of admission control.
    history: History
    # The fair-share accounts, debited for each running shard (reconcile) and stored at the end.
    accounts: Accounts
    # The jobs a hold lets start (the queue's `hold`), None without a hold: for the plan.
    hold_allow: set[str] | None
    # The jobs reconcile reconciles, as they were at the tick's start (`tick_jobs`): every running
    # job, those to cancel, and the first `TICK_JOBS` active ones. A unit of none of them is an orphan.
    jobs: list[dict[str, Any]]
    # Every worker's state, those online (`_load_workers`), and each worker's last command.
    worker_states: dict[str, dict[str, Any]]
    online_workers: dict[str, dict[str, Any]]
    prev_cmds: dict[str, dict[str, Any]]
    # Each worker's next command: the runs it keeps or starts, the units it kills, the receipts it
    # may drop. Kills carried over from its last command first, then reconcile, memory pressure and
    # the starts add to them; publish sends them.
    next_runs: dict[str, dict[str, dict[str, Any]]]
    next_kills: dict[str, set[str]]
    next_acks: dict[str, set[str]]
    # Per worker: the jobs whose checkouts it keeps (`tree_jobs` of its command).
    tree_jobs: dict[str, set[str]]
    # The shards running after reconcile, as the plan sees them (memory pressure drops a killed one).
    running_views: list[RunningShardView] = field(default_factory=list)
    # Measured CPU (cores) of each job's running shards by worker, for display only: a shard
    # counts once it has a measured rate, until then as 0.
    job_cpu_by_host: dict[str, dict[str, float]] = field(default_factory=dict)
    # Running shards using next to no CPU, for the monitor.
    stalled: list[dict[str, Any]] = field(default_factory=list)
    # Current private memory of each job's running shards.
    job_mem_gib: dict[str, float] = field(default_factory=dict)
    # What the memory pressure loop needs to find and update a victim shard: per running shard,
    # (worker, token, job, spec).
    remote_kill_targets: dict[tuple[str, str], tuple[str, str, dict[str, Any], dict[str, Any]]] = field(
        default_factory=dict)
    # The workers that preempted a shard this tick (backpressure for the plan), and the shards
    # preempted (their wait is `preempted`, not the plan's).
    worker_preempted: set[str] = field(default_factory=set)
    preempted_keys: set[tuple[str, str]] = field(default_factory=set)
    # Of the shards to run again, the doubt runs killed past their reservation (`_note_doubt_kill`): this
    # tick's history does not hold the kill yet, so they are planned from the next tick on.
    doubt_killed: set[tuple[str, str]] = field(default_factory=set)
    # By shard, the worker of each that ran when the tick began (`Dispatcher._was_alone`).
    ran_on: dict[tuple[str, str], str] = field(default_factory=dict)
    # Delivered work credited this tick, by worker: [rated_s, unrated_s] (see delivered.py).
    credits: dict[str, list[float]] = field(default_factory=dict)
    # The fair share each running shard is debited this tick, in seconds, before its CPU overrun:
    # the time since the last debit (`Dispatcher._debit_s`).
    debit_s: float = TICK_INTERVAL_S
    # Set by `_plan_and_start`: the same jobs read again after reconcile, those the plan saw (less the
    # shards withheld), its result, each online worker's capabilities, the estimates' statistics,
    # and the number of shards started.
    active_jobs: list[dict[str, Any]] = field(default_factory=list)
    plan_jobs: list[dict[str, Any]] = field(default_factory=list)
    plan_res: PlanResult = field(default_factory=PlanResult)
    worker_caps: dict[str, frozenset[str]] = field(default_factory=dict)
    pressure: dict[str, dict[str, Any]] = field(default_factory=dict)
    est_stats: dict[str, Any] = field(default_factory=dict)
    started_n: int = 0

    def add_job_cpu(self, job_id: str, host: str, cores: float) -> None:
        by_host = self.job_cpu_by_host.setdefault(job_id, {})
        by_host[host] = by_host.get(host, 0.0) + cores

    def remote_tokens(self) -> dict[str, set[str]]:
        """The tokens of the shards that still run, by worker: those reconcile kept
        (`remote_kill_targets`; each branch that keeps a shard's token sets its target). Read by
        reconcile's orphan sweep, before memory pressure: once that phase kills a victim, the
        victim's target stays here though its shard no longer runs."""
        tokens: dict[str, set[str]] = {}
        for wname, tok, _, _ in self.remote_kill_targets.values():
            tokens.setdefault(wname, set()).add(tok)
        return tokens


@dataclass
class _JobRec:
    """One job as reconcile goes through its shards (`Dispatcher._reconcile_job`)."""

    job: dict[str, Any]
    spec_by_id: dict[str, dict[str, Any]]
    rows_by_id: dict[str, dict[str, Any]]
    # Whether the whole job is cancelled, and the shards cancelled.
    cancel_all: bool
    cancel_shards: set[str]
    # Its rows' changes, written at the end (`_settle_job`).
    shard_updates: list[dict[str, Any]]
    # Its hosts whose checkout is unusable, when changed this tick (`jobs.tree_unusable`).
    tree_unusable: list[str] | None
    # Where its build runs ran before this tick's changes (`_build_row`).
    run_hosts: dict[str, str]
    # Its build outputs' rows' changes (`build_hosts`).
    build_updates: list[dict[str, Any]]


@dataclass
class _GivenUp:
    """The attempt of a shard that was given up as lost and requeued (`Dispatcher._late`)."""

    worker: str
    token: str
    attempt: int
    started_at: float
    host: str  # its `attempt_host`
    t: float  # when it was given up
    unit_logged: bool = False  # its unit was seen alive and a `late` event written


@dataclass
class _ShardRec:
    """One running shard as reconcile sees it (`Dispatcher._reconcile_shard`)."""

    sh: dict[str, Any]
    sid: str
    spec: dict[str, Any]
    key: tuple[str, str]
    att_n: int
    # The estimate made at its start, for as long as it runs, and its reservation; its memory cap.
    est: PlanEstimate
    typical_gib: float
    bound_gib: float
    mean_gib: float | None
    cap_gib: float
    # Its worker, its attempt's token, the worker's state, whether it is online, its receipts and units.
    wname: str
    tok: str
    wstate: dict[str, Any] | None
    w_online: bool
    w_receipts: dict[str, Any]
    w_units: dict[str, Any]
    started_at: float
    # Its unit on the worker (None: not seen), its run in the worker's last command, and its time
    # since its start.
    u: dict[str, Any] | None
    prev_run_spec: dict[str, Any] | None
    elapsed: float


class Dispatcher:
    def __init__(
        self,
        store: LocalStore,
        config: DasteamConfig,
        *,
        queue_name: str = "default",
    ) -> None:
        self.store = store
        self.config = config
        self.queue_name = queue_name
        self.qcfg: QueueConfig = config.queue_config(queue_name)
        if self.qcfg.archive_transfer and (missing := archive.zstd_missing()):
            # Archives are tar.zst (docs/scheduling.md, "Archive transfer"): no start without zstd.
            raise RuntimeError(f"queue {queue_name}: archive_transfer is on, but {missing} "
                               f"(install {archive.ZSTD} or turn archive_transfer off)")
        self.logs_dir = config.logs_dir / queue_name
        archive_bytes = int(self.qcfg.log_archive_gib * 2**30)
        self.log_archive = LogArchive(config.logs_dir, queue_name, archive_bytes) if archive_bytes > 0 else None
        # The predictors, the outcome log and the neighbours their rolls and run records read
        # (`estimator.py`); the run-data file is opened with the dispatcher's lock.
        self.estimator = Estimator(config, self.qcfg, queue_name, MachineNames.from_record(store.machine_names()))
        self.events = QueueEventLog(config.logs_dir, queue_name, self.log_archive, observer=self._observe_live_event)
        self.series_log = QueueSeriesLog(config.logs_dir, queue_name, self.log_archive)
        self.run_store: RunStoreWriter | None = None
        self._run_store_failed = False
        self._source_sweep_at = 0.0  # the last sweep of the git server's job refs (`_sweep_sources`)
        self._source_sweep_thread: threading.Thread | None = None
        for key, why in sorted(self.qcfg.ignored.items()):
            print(f"queue {queue_name}: setting {key} is not read ({why})", file=sys.stderr, flush=True)
        for note in config.machine.notes:
            print(f"queue {queue_name}: {note}", file=sys.stderr, flush=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self._lock_fh: Any = None
        self._live_units: dict[tuple[str, str], dict[str, Any]] = {}
        # The source identity a build run reported with its receipt, until its row is written.
        self._run_sources: dict[tuple[str, str], dict[str, str] | None] = {}
        # The bytes of the outputs each such run made (`output_bytes` of its receipt), likewise.
        self._run_bytes: dict[tuple[str, str], int | None] = {}
        self._build_fail_mailed: set[str] | None = None
        self._pin_mailed: set[str] | None = None
        # Since when each pinned shard has waited, and each other host has had room for its job.
        self._pin_waiting: dict[tuple[str, str], float] = {}
        self._pin_room: dict[str, dict[str, float]] = {}
        self._keys_of: dict[str, JobKeys] = {}  # `_job_keys`, cleared each tick
        # Each running shard's estimate as made at its start, with its attempt: what the scheduler
        # plans it with for as long as it runs (the start event's `est`).
        self._start_est: dict[tuple[str, str], tuple[int, PlanEstimate]] = {}
        # Likewise its memory cap in force (the start event's `cap_gib`, which the worker created
        # its unit with), with its attempt: what its `kill`, `preempt` and `end` events report.
        self._start_cap: dict[tuple[str, str], tuple[int, float]] = {}
        # Read back from the event log at the start (`_open_run_store`), until the first tick takes
        # them: per shard whose start the log holds without its end, (attempt, machine, `est`,
        # `predicted`, `cap_gib`) of that start; None when nothing was read back.
        self._restored: dict[
            tuple[str, str], tuple[int, str, PlanEstimate | None, dict[str, Any] | None, float | None]] | None = None
        self._est_found = 0  # of the running shards the first tick after the read-back met, how many it restored
        # The history of finished runs the ticks estimate from, kept from tick to tick
        # (`_current_history`), and what it was read up to: (the table's last id, its count of
        # deleted or changed rows, the cutoff of the window); None before the first tick.
        self._history: History | None = None
        self._history_mark: tuple[int, int, float] | None = None
        # Remote workers advertise their daemon's HTTP endpoint. Commands written through it
        # generate the worker's SSE event; its receipt-notification events wake this dispatcher.
        self._event_stores: dict[str, RemoteStore] = {}
        self._worker_event_stores: dict[str, RemoteStore] = {}
        self._event_threads: dict[str, threading.Thread] = {}
        self._event_subs: dict[str, tuple[threading.Event, Any]] = {}
        self._retiring_event_threads: list[threading.Thread] = []
        self._event_thread_seq = 0
        self._wake = threading.Event()
        self._wake_read: int | None = None
        self._wake_write: int | None = None
        self._bell: Bell | None = None  # rung by the worker of this host (`bell`)
        self._credit = ShardCredit()
        # The time of the last tick whose debits were stored, None before the first, and the time
        # between ticks (`serve`): what a tick debits (`_debit_s`).
        self._debited_at: float | None = None
        self._interval_s = TICK_INTERVAL_S
        self._delivered = DeliveredWindows(self.qcfg.delivered_window_s)
        # Since when each running shard has used next to no CPU (after its ramp); see track_idle.
        self._idle_since: dict[tuple[str, str], float] = {}
        # The host each waiting shard was last placed on, for the log only (`_log_replans`). In memory: the
        # first plan after a restart logs none.
        self._planned: dict[tuple[str, str], str] = {}
        # Where the last plan had each waiting shard wait (`plan(last_placed=...)`); in memory only: the
        # first plan after a restart places every shard.
        self._last_placed: dict[tuple[str, str], LastPlacement] = {}
        # The shard the last plan holds room for (`plan(last_hold=...)`). In memory: the first plan after
        # a restart chooses one anew.
        self._aged_hold: AgedHold | None = None
        # For the log only, in memory (a restart forgets them): when each build waiting on a second host
        # was asked for there, by (job, row); and when each running attempt's command was published, by token.
        self._asked_at: dict[tuple[str, str], float] = {}
        self._published_at: dict[str, float] = {}
        self._lost_since: dict[tuple[str, str], float] = {}
        self._preemptions: dict[tuple[str, str], int] = {}
        # How often each shard's doubt run was killed past its reservation and run again, at most
        # `max_attempts` times. In memory, while the job is active: a restart starts the count again.
        self._doubt_kills: dict[tuple[str, str], int] = {}
        # By job, the checkouts found broken while its shards brought their writes back, as
        # `(shard, worker, checkout)`: what bounds the runs again (`BROKEN_CHECKOUT_REQUEUES`,
        # `BROKEN_CHECKOUTS_PER_HOST`). In memory: a dispatcher restart starts the count again.
        self._broken_checkouts: dict[str, list[tuple[str, str, str]]] = {}
        # By job and shard (of an instance, its build), the paths it wrote beside its declared ones when
        # it collided with another (`_collided`): they count as its writes (`scheduler.collided_writes`).
        # And how often each row was run again for it (0: it ran beside one that was). In memory, while
        # the job is active.
        self._collided_writes: dict[str, dict[str, list[str]]] = {}
        self._collisions: dict[tuple[str, str], int] = {}
        # For the tick event only: the tick thread's CPU time (ns) at the tick's start and at the end of
        # each phase, and the times of the plan's functions (`plan(fn_ms=...)`).
        self._tick_cpu_ns: dict[str, int] = {}
        self._fn_ms: dict[str, list[float]] = {}
        # By `size_key`, the largest size an attempt had reached when its host's memory ended it, while
        # its job is active: a floor of what the next attempts reserve (`plan(reached=...)`).
        self._reached: dict[tuple[str, str], float] = {}
        # Per worker, `(time, room with nothing of the queue running)`: the falling maxima of the last
        # `ROOM_WINDOW_S` (`_most_room`).
        self._rooms: dict[str, list[tuple[float, float]]] = {}
        self._pressured: set[str] = set()  # Native reporters over threshold, until both signals clear.
        self._rooms_since: float | None = None  # when `_rooms` began: this dispatcher's first plan
        # The attempts of each shard that an online worker lost sight of: not counted in `max_attempts`.
        self._unseen_losses: dict[tuple[str, str], int] = {}
        # The attempt of each shard given up as lost and run again, until its receipt shows up or
        # `GIVEN_UP_KEEP_S` passes (`_late`). In memory: a restart forgets them, and a late report
        # after it is an orphan's, as before.
        self._given_up: dict[tuple[str, str], _GivenUp] = {}
        # Of each running shard's attempt: its ticks, and those its machine's CPU was contended.
        self._cpu_ticks: dict[tuple[str, str], tuple[int, int, int]] = {}
        self._last_worker_pressure_t: dict[str, float] = {}
        self._pending_remote_kills: dict[tuple[str, str], tuple[str, str]] = {}
        # The last `host_waits` logged, and the ticks since.
        self._host_waits_logged: dict[str, Any] | None = None
        self._host_waits_ticks = HOST_WAITS_EVERY_TICKS
        # The starts the last tick refused (`_refuses_start`): the host, and the builds not there.
        self._refused_starts: dict[tuple[str, str], tuple[str, dict[str, str | None]]] = {}
        self._stop = False
        # Whether this tick changed a row that only the next tick acts on: made ready or asked for
        # after the plan, or ended after the job's DAG was advanced. Nobody rings for the
        # dispatcher's own writes, so `serve` then ticks again at once. Set where a row changes,
        # never by a row that merely waits.
        self._tick_again = False
        # Admission control state (`last_tick.busy`, see `_admission`); read from the last tick
        # published before this dispatcher started, so a restart keeps the episode and the counts.
        self._busy: dict[str, Any] | None = None
        # Per worker, the ids of its restored limits (its state's `limits_restored`) already
        # logged as events: each stays in its state until the worker sees it acknowledged.
        self._limits_logged: dict[str, set[str]] = {}
        # Per worker, the ids of its services' restarts (its state's `services_restarted`)
        # already alerted: each stays in its state until the worker sees it acknowledged.
        self._restarts_alerted: dict[str, set[str]] = {}
        # Capabilities (`capabilities.py`): the probes of `[capabilities]`, which every worker
        # gets in its command and runs; what was last published in the queue's `capabilities` key.
        self._probes: dict[str, str] = dict(config.capabilities)
        self._caps_published: dict[str, Any] | None = None
        # Each machine's measured speed (`speed.SpeedTable`, the queue's `machine_speed`
        # key), read every tick (`_record_speeds`): the input of its timeout factor.
        self._speeds = speed.SpeedTable({})

    def _publish_probes(self) -> None:
        """Publish the probes of `[capabilities]` in the queue's `capabilities` key when they
        change (`queue submit` checks a job's `requires` against them)."""
        value = {"probes": dict(self._probes)}
        if value != self._caps_published:
            self.store.set_queue_meta(self.queue_name, caps.META_KEY, value)
            self._caps_published = value

    def _record_speeds(self, worker_states: dict[str, dict[str, Any]]) -> None:
        """Read the stored speed table and record in it each worker's measurement taken since
        (`bench_s` at `bench_at` on `bench_identity`): a machine's speed is the minimum of its
        window (`speed.SpeedTable.with_measurement`). A minimum that moved by more than
        `speed.ALERT_CHANGE` (a faster measurement, the old minimum's expiry, other hardware)
        raises one alert (`speed.ALERT_KIND`, per machine); a slower measurement moves nothing."""
        table = speed.SpeedTable.from_record(self.store.get_queue_meta(self.queue_name, speed.META_KEY))
        ref = self.qcfg.timeout_reference
        changed = table.reference != ref  # the record names the reference this dispatcher scales by
        table = dataclasses.replace(table, reference=ref)
        for wname, st in sorted(worker_states.items()):
            try:
                identity = st.get("bench_identity")
                new = speed.Measurement(float(st["bench_s"]), float(st["bench_at"]),
                                        None if identity is None else str(identity))
            except (KeyError, TypeError, ValueError):
                continue  # not measured yet, or a worker from before the measurement
            if new.bench_s <= 0:
                continue
            new_table = table.with_measurement(wname, new)
            if new_table is table:
                continue
            old_bench, bench = table.bench(wname), new_table.bench(wname)
            if old_bench is not None and abs(bench / old_bench - 1.0) > speed.ALERT_CHANGE:
                moved = (bench / old_bench - 1.0) * 100.0
                if ref and wname == ref:
                    effect = "it is the timeout reference: every machine's timeout factor moves with it"
                else:
                    effect = (f"timeout factor x{table.factor(wname, ref):.2f} -> x{new_table.factor(wname, ref):.2f}"
                              + (f" against {ref}" if ref else " (no timeout_reference: factor 1)"))
                self.store.create_alert(
                    kind=speed.ALERT_KIND, dedup_key=f"{speed.ALERT_KIND}:{self.queue_name}:{wname}",
                    detail=(f"machine {wname}: single-thread time, the minimum of 7 days, moved {moved:+.0f}% "
                            f"(bench {old_bench:.3f} s -> {bench:.3f} s); {effect}"),
                )
            table, changed = new_table, True
        if changed:
            self.store.set_queue_meta(self.queue_name, speed.META_KEY, table.to_record())
        self._speeds = table

    def _attempt_timeout(self, spec: dict[str, Any], machine: str, cpu_stretch: float = 1.0,
                         cap_factor: float = 0.0) -> speed.AttemptTimeout:
        """The timeout of an attempt of `spec` placed on `machine` (`speed.AttemptTimeout`): the
        declared timeout under the ceiling, in seconds of the queue's reference machine, scaled by
        `machine`'s factor and by the `cpu_stretch` its estimate there has (`PlanEstimate`); the
        checkout preparation's limit by the factor. A build's declared timeout is raised to
        `TIMEOUT_FACTOR` times the p90 of its runs that did work, under the ceiling, and its stretch is at
        least that of the cores its runs measured under `machine`'s CPU limit (`cap_factor`): one that is
        expected to find its outputs there, and must build after all, keeps the time to do so."""
        declared = spec.get("timeout_s")
        ref = self.qcfg.timeout_reference
        base, raised_for = self.qcfg.shard_timeout_s(declared), None
        if is_build(spec) and self._history is not None:
            p90 = self._history.build_p90_s(spec)
            if p90 is not None and (more := min(self.qcfg.max_shard_s, TIMEOUT_FACTOR * p90[0])) > base:
                base, raised_for = more, p90
            cap = shard_cpu_cap(cap_factor, spec["cores"])
            if cap is not None:
                cpu_stretch = max(cpu_stretch, self._history.mean_cores(spec["key_exact"], spec["key_family"], spec["cores"]) / cap)
        return speed.AttemptTimeout.place(
            machine, base, declared, self.qcfg.tree_prepare_timeout_s,
            self._speeds.factor(machine, ref), ref, cpu_stretch, raised_for)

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

    def _worker_services_restarted(self, worker_states: dict[str, dict[str, Any]]) -> dict[str, list[str]]:
        """Raise a `service_restarted` alert for each restart of a service a worker reports (its
        state's `services_restarted`, by id: the worker starts and keeps its machine's services),
        once, and return the ids to acknowledge to each worker (`ack_services` of its command)."""
        acks: dict[str, list[str]] = {}
        for wname, wstate in worker_states.items():
            restarted = wstate.get("services_restarted") or {}
            if not isinstance(restarted, dict) or not restarted:
                continue
            alerted = self._restarts_alerted.get(wname, set())
            for rid, r in restarted.items():
                if rid not in alerted and isinstance(r, dict):
                    sname, t = str(r.get("service")), float(r.get("t") or 0.0)
                    self.store.create_alert(
                        kind="service_restarted",
                        dedup_key=f"service_restarted:{self.queue_name}:{wname}:{sname}:{int(t // 600)}",
                        detail=f"queue {self.queue_name!r}: service {sname!r} on {wname} was not running; "
                               "its worker started it again",
                    )
            self._restarts_alerted[wname] = set(restarted)
            acks[wname] = sorted(restarted)
        for wname in [w for w in self._restarts_alerted if w not in acks]:
            del self._restarts_alerted[wname]
        return acks

    def _acquire_lock(self) -> None:
        try:
            self._lock_fh = singleton.acquire(self.config.home / f"dispatcher-{self.queue_name}.lock")
        except singleton.AlreadyRunning as e:
            raise RuntimeError(f"another dispatcher is already running for queue {self.queue_name!r}: {e}") from e
        self._bell = Bell(dispatcher_bell(self.config.home, self.queue_name))
        self._write_lease()
        self._open_run_store()

    def _open_run_store(self) -> None:
        """Open the run-data file as its writer and replay the event log (current and previous
        file) into the neighbour tracker, so runs that started before this dispatcher get their
        neighbours, and read back the estimate and predictions each start recorded of the
        runs without an end (`_restored`, taken by the first tick); without the file (network
        filesystem, another writer, or a file made before the newest machine rename, which
        `queue run-data rebuild` replaces: `rebuild_owed`) runs go to the logs only, said once. First it records this
        machine as the queue's coordinator when the queue has none (`record_coordinator`: the
        machine of the runs logged without a worker) and reads the machine names again."""
        names = MachineNames.from_record(
            self.store.record_coordinator(queue_name=self.queue_name, machine=self.config.machine.name))
        self.estimator.neighbours.names = names
        restored: dict[tuple[str, str], tuple[int, str, PlanEstimate | None, dict[str, Any] | None, float | None]] = {}
        for rec in run_events(log_files(self.events.path, self.config.logs_dir / "archive")[-2:]):
            self.estimator.observe(rec)
            ev, job, shard = rec.get("ev"), rec.get("job"), rec.get("shard")
            if job is None or shard is None:
                continue
            key = (str(job), str(shard))
            if ev == START_EV:
                predicted = rec.get("predicted")
                cap = rec.get("cap_gib")
                try:
                    attempt = int(rec.get("attempt") or 0)
                except (TypeError, ValueError):
                    continue
                restored[key] = (attempt, self.estimator.neighbours.machine(rec.get("worker"), float(rec["t"])),
                                 PlanEstimate.from_event(rec.get("est")),
                                 predicted if isinstance(predicted, dict) else None,
                                 cap if isinstance(cap, (int, float)) and not isinstance(cap, bool) else None)
            elif ev in CLOSE_EVS:
                restored.pop(key, None)
        self._restored = restored
        if self.log_archive is not None:
            self.log_archive.kick()
        path = runs_path(self.config.home, self.queue_name)
        try:
            owed = rebuild_owed(path, names.newest_at())
            if owed is not None:  # its records carry the names from before the rename: not appended to
                print(f"queue: run-data file not written: {owed}", file=sys.stderr, flush=True)
                return
            self.run_store = RunStoreWriter(path, names_at=names.newest_at())
        except (RunStoreError, OSError) as e:
            print(f"queue: run-data file not written: {e}", file=sys.stderr, flush=True)

    def _observe_live_event(self, rec: dict[str, Any]) -> None:
        """Record memory incidents for the monitor, without replaying them on restart."""
        self.estimator.observe(rec)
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

    def _store_run(self, line: dict[str, Any]) -> None:
        """Store the finished run's record (`record_from_series`, with the neighbours the tracker
        knows now) in the run-data file."""
        if self.run_store is None:
            return
        rec = record_from_series(line, self.estimator.neighbours)
        if rec is None:
            return
        try:
            self.run_store.append(rec)
            self._run_store_failed = False
        except OSError as e:
            if not self._run_store_failed:
                print(f"queue: run-data file write failed: {e}", file=sys.stderr, flush=True)
            self._run_store_failed = True

    @staticmethod
    def _tokens(spec: dict[str, Any]) -> list[str]:
        """The shard command's full normalized tokens, for its `start` event and series line."""
        return normalize_cmd_tokens(spec["cmd"])

    def _write_lease(self) -> None:
        self.store.set_queue_meta(
            self.queue_name,
            "dispatcher_lease",
            {
                "host": host_name(),
                "boot": boot_id(),
                "pid": os.getpid(),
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

    def _reap_event_threads(self, *, join_timeout: float = 0.0) -> None:
        """Reap retired receipt-event watcher threads that have exited."""
        deadline = time.monotonic() + join_timeout if join_timeout > 0.0 else 0.0
        alive: list[threading.Thread] = []
        for thread in self._retiring_event_threads:
            if join_timeout > 0.0:
                thread.join(timeout=max(0.0, deadline - time.monotonic()))
            elif not thread.is_alive():
                thread.join(timeout=0.0)
            if thread.is_alive():
                alive.append(thread)
        self._retiring_event_threads = alive

    def _retire_event_subscription(self, url: str) -> None:
        """Stop and remove the receipt-event subscription for `url`."""
        sub = self._event_subs.pop(url, None)
        store = self._event_stores.pop(url, None)
        if sub is not None:
            stop, remote = sub
            stop.set()
            close = getattr(remote, "close", None)
            if close is not None:
                close()
        if store is not None and (sub is None or store is not sub[1]):
            close = getattr(store, "close", None)
            if close is not None:
                close()
        thread = self._event_threads.pop(url, None)
        if thread is not None:
            if thread.is_alive():
                self._retiring_event_threads.append(thread)
            else:
                thread.join(timeout=0.0)

    def _stop_worker_events(self, *, join_timeout: float = 2.0) -> None:
        """Retire all active receipt-event subscriptions and wait briefly for them to exit."""
        urls = list(self._event_threads)
        urls.extend(u for u in self._event_stores if u not in self._event_threads)
        for url in urls:
            self._retire_event_subscription(url)
        self._worker_event_stores = {}
        self._reap_event_threads(join_timeout=join_timeout)

    def _sync_worker_events(self, workers: dict[str, dict[str, Any]]) -> None:
        """Track each online worker's event daemon, subscribing once per active endpoint and retiring stale ones."""
        self._reap_event_threads()
        active_urls: dict[str, list[str]] = {}
        for wname, url in reachable_event_urls(workers, host_name()).items():
            active_urls.setdefault(url, []).append(wname)

        stale_urls = [url for url in self._event_threads if url not in active_urls]
        stale_urls.extend(url for url in self._event_stores if url not in active_urls and url not in self._event_threads)
        for url in stale_urls:
            self._retire_event_subscription(url)
        self._reap_event_threads()

        current: dict[str, RemoteStore] = {}
        for url, wnames in active_urls.items():
            existing = self._event_threads.get(url)
            if existing is not None and not existing.is_alive():
                existing.join(timeout=0.0)
                self._retire_event_subscription(url)
                existing = None
            client = self._event_store(url)
            for wname in wnames:
                current[wname] = client
            if existing is not None:
                continue

            stop = threading.Event()
            self._event_subs[url] = (stop, client)

            def _watch(remote: RemoteStore = client, endpoint: str = url,
                       sub_stop: threading.Event = stop) -> None:
                failed = False

                def connected() -> None:
                    nonlocal failed
                    failed = False
                    if not (self._stop or sub_stop.is_set()):
                        self._wake_serve()

                while not (self._stop or sub_stop.is_set()):
                    try:
                        # Connecting also reconciles durable receipts whose event preceded the
                        # subscription; a receipt-bearing next tick is never missed on reconnect.
                        for ev in remote.stream_events(timeout=20.0, on_connect=connected):
                            if self._stop or sub_stop.is_set():
                                return
                            key = ev.get("key")
                            if (ev.get("method") == "set_queue_meta" and isinstance(key, str)
                                    and ev.get("queue_name") in (None, self.queue_name)
                                    and key.startswith(REMOTE_HOST_PREFIX) and key.endswith(":receipt")):
                                self._wake_serve()
                        failed = False
                    except Exception as exc:
                        if sub_stop.is_set():
                            return
                        # A dead endpoint fails every reconnect. Report the first failure of each
                        # connected period, without replacing the durable heartbeat fallback.
                        if not failed:
                            failed = True
                            try:
                                print(f"queue {self.queue_name}: receipt event stream {endpoint} failed; "
                                      f"reconnecting: {exc!r}", file=sys.stderr, flush=True)
                            except (OSError, ValueError):
                                pass
                    if not (self._stop or sub_stop.is_set()):
                        sub_stop.wait(EVENT_RECONNECT_S)

            self._event_thread_seq += 1
            thread = threading.Thread(target=_watch, name=f"dispatcher-receipts-{self._event_thread_seq}", daemon=True)
            self._event_threads[url] = thread
            thread.start()
        self._worker_event_stores = current

    def _set_worker_cmd(self, wname: str, cmd: dict[str, Any]) -> None:
        """Persist and announce a command: through its worker's daemon when one is advertised, else
        by the bell a worker of this host listens to."""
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
        ring(worker_bell(self.config.home, self.queue_name, wname))

    def _rest(self, interval_s: float) -> None:
        """Wait for a worker's receipt event or the tick fallback."""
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
                sel.register(bell_fd, selectors.EVENT_READ)
            woken = sel.select(max(MIN_REST_S, interval_s))
        if self._bell is not None:
            self._bell.silence()
        if woken:
            try:
                while os.read(wake_read, 4096):
                    pass
            except (BlockingIOError, OSError):
                pass
            self._wake.clear()

    def _release_lock(self) -> None:
        """Release this dispatcher's resources after its source writer has stopped."""
        self._stop_worker_events()
        if self._bell is not None:
            self._bell.close()
            self._bell = None
        if self._source_sweep_thread is not None:
            self._source_sweep_thread.join()
            self._source_sweep_thread = None
        if self.run_store is not None:
            self.run_store.close()
            self.run_store = None
        self.estimator.close()
        try:
            self.store.delete_queue_meta(self.queue_name, "dispatcher_lease")
        except Exception:
            pass
        try:
            singleton.release(self._lock_fh)
        except Exception:
            pass
        self._lock_fh = None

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
            if success and "build_mode" in rec:
                fields["build_mode"] = rec["build_mode"]
        return fields

    @staticmethod
    def _work_fields(rec: dict[str, Any]) -> dict[str, Any]:
        """The quantities the command measured (`outcome.json`), of any attempt that has them."""
        return {"work": rec["work"]} if isinstance(rec.get("work"), dict) and rec["work"] else {}

    @staticmethod
    def _oom_sizes(rec: dict[str, Any], peak_gib: float, cap_gib: float) -> str:
        """The sizes of a kernel OOM kill of a shard's own cap: `private X + mapped Y = total Z vs
        cap C GiB` where the receipt has the mapped peak (`memory.max` counts both), else the sampled peak."""
        mem = rec.get("memory_v1")
        mapped = mem.get("mapped_peak_gib") if isinstance(mem, dict) else None
        private = mem.get("private_peak_gib") if isinstance(mem, dict) else None
        if type(mapped) in (int, float) and type(private) in (int, float):
            words = memory_sum_words(float(private), float(mapped), cap_gib)
            if words is not None:
                return words
        return f"{peak_gib:.1f}G (cap {cap_gib:.1f}G)"

    @staticmethod
    def _memory_fields(rec: dict[str, Any]) -> dict[str, Any]:
        """The attempt's measured private and mapped peaks, and its unit cgroup's own kernel peak
        (`cgroup_peak_gib`, anonymous and file pages), of any attempt that has them."""
        out: dict[str, Any] = {"memory_v1": rec["memory_v1"]} if isinstance(rec.get("memory_v1"), dict) else {}
        if type(rec.get("cgroup_peak_gib")) in (int, float):
            out["cgroup_peak_gib"] = round(float(rec["cgroup_peak_gib"]), 2)
        return out

    @staticmethod
    def _perm_denied_fields(rec: dict[str, Any]) -> dict[str, Any]:
        """The state the runner recorded of the files a Lake `permission denied (error code: 13)`
        named (`perm_denied`, at most 8 entries), of a failed attempt that has them."""
        entries = rec.get("perm_denied")
        if not isinstance(entries, list):
            return {}
        kept = [e for e in entries if isinstance(e, dict)][:PERM_DENIED_MAX_PATHS]
        return {"perm_denied": kept} if kept else {}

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
        fields.update(self._memory_fields(rec))
        fields.update(self._work_fields(rec))
        line = self.series_log.run(
            now, job=job["id"], shard=sh["shard_id"], attempt=attempt, worker=worker, who=job["who"],
            kind=spec.get("kind"), cores=spec["cores"],
            wall_s=round(wall_s, 3), exit=rc, state=state, peak_gib=round(peak_gib, 4), mean_gib=rec.get("mean_gib"),
            peak_at_s=rec.get("peak_at_s"),
            started_at=sh.get("started_at"), series=series, tokens=self._tokens(spec),
            **fields,
        )
        self._store_run(line)


    def _build_shard_env(
        self, job: dict[str, Any], cand: CandidateShard, attempt_n: int, token: str
    ) -> dict[str, str]:
        shard_env = dict(cand.spec.get("env") or {})
        jobs_s = str(cand.spec["cores"])
        # Default runtime thread-pool hints from declared cores so shards do not spawn
        # full-host thread pools (explicit shard `env` overrides always win).
        for var, form in DEFAULT_THREAD_ENV_VARS.items():
            shard_env.setdefault(var, form.format(n=jobs_s))
        # The queue's `core_env` variables: the declared cores rounded up; a shard's own `env` wins.
        for var, value in self.qcfg.core_env_values(float(cand.spec["cores"])).items():
            shard_env.setdefault(var, value)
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
            # The job's commit and its real-history base (`source.snapshot_env`): none without a commit.
            **source.snapshot_env(job["manifest"].get("source")),
        })
        return shard_env

    def _dispatch_remote_shard(
        self,
        job: dict[str, Any],
        cand: CandidateShard,
        bound_gib: float,
        worker_name: str,
        worker_state: dict[str, Any],
        now: float,
        predicted: dict[str, Any] | None,
        default: dict[str, Any],
    ) -> dict[str, Any]:
        """Assign a shard to a remote `queue worker` and return its declarative `run` spec."""
        sh_row = next(s for s in job["shards"] if s["shard_id"] == cand.shard_id)
        attempt_n = int(sh_row["attempts"]) + 1
        token = f"{job['id']}-{cand.shard_id}-{attempt_n}-{uuid.uuid4().hex[:6]}"
        cap_gib = shard_mem_cap_gib(cand.peak_gib, cand.spec.get("mem_cap_gib"), self.qcfg)
        if cand.est is not None and cand.est.doubt_cap_gib is not None:
            cap_gib = min(cap_gib, cand.est.doubt_cap_gib)
        shard_env = self._build_shard_env(job, cand, attempt_n, token)
        # Its timeout there, fixed now and recorded on the attempt (`speed.py`).
        timeout = self._attempt_timeout(cand.spec, worker_name, 1.0 if cand.est is None else cand.est.cpu_stretch,
                                        float(worker_state.get("shard_cpu_cap_factor") or 0.0))
        run_spec: dict[str, Any] = {
            "token": token,
            "job_id": job["id"],
            "shard_id": cand.shard_id,
            "attempt": attempt_n,
            "cmd": cand.spec["cmd"],
            "cwd": cand.spec["cwd"],
            "cores": cand.spec["cores"],
            "admitted_cores": round(cand.need_cores, 3),
            "nice": self.qcfg.nice_by_prio.get(effective_prio(job), 12),
            "class_share": self.qcfg.class_cpu_share(effective_prio(job)),
            "timeout_s": timeout.effective_s,
            "tree_prepare_timeout_s": timeout.prepare_s,
            "timeout": timeout.to_record(),  # what a timeout's kill names
            **self._archive_fields(job, cand.spec),
            "reap_grace_s": self.qcfg.reap_grace_s,
            "cap_gib": cap_gib,
            "who": job["who"],
            "env": shard_env,
            # The project's variables the submitter did not have: the worker's own never reach the job.
            "unset_env": list(cand.spec.get("unset_env") or []),
        }
        snapshot = None
        if cand.tree == "host":
            # The worker runs it in a checkout of the job's commit (`checkouts`; placement puts no
            # shard of a job without one on a worker).
            run_spec["tree"] = "host"
            run_spec["workspace"] = str(job["manifest"].get("workspace") or "")
            snapshot = (worker_state.get("trees") or {}).get(job["id"])
            # One checkout per job and host: it is leased and prepared until a build of the job
            # has finished in it (`build_hosts`: its outputs are there); after that a shard uses
            # that checkout or none (a lost one is never prepared afresh under the outputs
            # recorded there: the attempt exits TREE_UNUSABLE_EXIT, the outputs there are dropped,
            # and the next build there prepares it again).
            run_spec["tree_sync"] = not any(
                r["state"] == "done" and r["host"] == worker_name and r.get("via") != "key"
                for r in job.get("build_hosts") or [])
            # The checkout of its key (`checkout_key`), shared with the other jobs of it there, and the
            # outputs of builds of other jobs it relies on there (`_shared_builds`), by the
            # checkouts they lie in: the workspace's (`need_keys`) and each second repository's
            # (`repository_need_keys`).
            keys = self._job_keys(job).builds
            specs = {s["id"]: s for s in job["manifest"].get("shards") or []}
            run_spec["share_checkout"] = self._job_keys(job).shares
            need: dict[str, set[str]] = {}
            for r in job.get("build_hosts") or []:
                if (r["host"] == worker_name and r.get("via") == "key" and r["state"] == "done"
                        and r["build_id"] in keys):
                    for repo in output_checkouts(job["manifest"], specs[r["build_id"]]):
                        need.setdefault(repo, set()).add(keys[r["build_id"]])
            run_spec["need_keys"] = sorted(need.pop("", set()))
            run_spec["repository_need_keys"] = {n: sorted(ks) for n, ks in sorted(need.items())}
            build = str(cand.spec.get("instance_of") or cand.shard_id)
            if build in keys and cand.spec.get("kind") == "build" and not cand.spec.get("archive"):
                run_spec["build_key"] = keys[build]
                # Recorded on the checkouts its outputs lie in, once it has made them.
                run_spec["build_key_checkouts"] = output_checkouts(job["manifest"], specs[build])
            run_spec["snapshot"] = snapshot
            run_spec["source"] = {k: v for k, v in job["manifest"]["source"].items()
                                  if k in ("project", "commit", "tree", "root", "repositories")}
            if run_spec["share_checkout"]:  # which checkout: its lease is of this (`checkouts`)
                run_spec["source"]["lease"] = self._job_keys(job).lease
            # The second repositories leased by their own tree and builds, shared whatever the job does.
            run_spec["source"]["repository_leases"] = dict(self._job_keys(job).repositories.leases)
            if cand.spec.get("kind") == "build" and not cand.spec.get("archive"):
                # The repository a build is rooted in: it runs without the others (`runner.run_gate`).
                run_spec["source"]["rooted_in"] = self._job_keys(job).repositories.rooted.get(build)
            run_spec.update(self._writes_back_fields(job, cand.spec, attempt_n,
                                                     once_per_job=bool(worker_state.get("job_writes"))))
        elif cand.spec.get("apply"):
            # An apply row runs in the submitter's workspace on its machine, which fetches the
            # result from its own git server (`results`, `QueueWorker`).
            run_spec["workspace"] = str(job["manifest"].get("workspace") or "")
            run_spec.update(self._writes_back_fields(job, cand.spec, attempt_n))

        self.events.event(
            "start", now, job=job["id"], shard=cand.shard_id, attempt=attempt_n, who=job["who"],
            team=job.get("team", "default"), prio=effective_prio(job), cores=cand.spec["cores"],
            **default, cap_gib=round(cap_gib, 2),
            waited_s=round(max(0.0, now - cand.ready_at), 1), ready_at=round(cand.ready_at, 3),
            **({"asked_at": round(asked, 3)} if (asked := self._asked_at.pop((job["id"], cand.shard_id), None)) else {}),
            unprofiled=bool(cand.spec.get("unprofiled")), backend=str(worker_state.get("containment") or "remote"), worker=worker_name,
            tokens=self._tokens(cand.spec), tree=cand.tree, snapshot=snapshot, timeout=timeout.to_record(),
            **self._start_fields(cand, bound_gib, attempt_n, predicted),
        )
        self._credit.start((job["id"], cand.shard_id), now)
        self._start_cap[(job["id"], cand.shard_id)] = (attempt_n, cap_gib)
        self._live_units[(job["id"], cand.shard_id)] = {
            "unit": {"backend": "remote", "token": token, "worker": worker_name},
            "typical_gib": cand.typical_gib,
            "bound_gib": bound_gib,
            "cap_gib": cap_gib,
            "token": token,
            "attempt": attempt_n,
            "worker": worker_name,
        }
        self.store.update_job_state(
            job_id=job["id"],
            state="running",
            started_at=now,
            shards=[{
                "shard_id": cand.shard_id,
                "state": "running",
                "attempts": attempt_n,
                "started_at": now,
                "blocked_why": None,
                "attempt_token": token,
                "attempt_host": f"{REMOTE_HOST_PREFIX}{worker_name}",
                "tree": cand.tree,
                "attempt_timeout": timeout.to_record(),
            }],
            build_hosts=[r for r in [self._build_row(job, cand.shard_id, "running", worker_name, now, cand.tree)] if r],
        )
        return run_spec

    def _was_contended(self, sr: _ShardRec, rec: dict[str, Any]) -> bool:
        """Whether the run that ended with receipt `rec` used the CPU it was given rather than what
        it needs, for at least half of it: its own limit throttled it (`cap_throttled`), or the CPU
        of its machine was contended in the ticks its attempt was seen running (now, for one that
        ended before it was seen)."""
        if cap_throttled(rec):
            return True
        att, ticks, held = self._cpu_ticks.get(sr.key, (sr.att_n, 0, 0))
        return 2 * held >= ticks if att == sr.att_n and ticks else cpu_contended(sr.wstate or {})

    def _record_shard_history(self, spec: dict[str, Any], worker: str, est: PlanEstimate | None, **result: Any) -> None:
        """Store a run of `spec` on `worker` that started with the estimate `est` (None: unknown)."""
        self.store.record_shard_history(
            queue_name=self.queue_name, key_exact=spec["key_exact"], key_family=spec["key_family"],
            key_workload=spec.get("key_workload"), worker=worker, build_inputs=inputs_of(spec),
            outputs_there=None if est is None else est.outputs_there, **result,
        )

    def _start_fields(self, cand: CandidateShard, bound_gib: float, attempt: int,
                      predicted: dict[str, Any] | None) -> dict[str, Any]:
        """Freeze the estimate `cand` starts with (`_start_est`) and give the `start` event's fields
        that record it: `est`, and `predicted`, the predictions the outcome log takes (`outcomes.py`)."""
        est = cand.start_estimate(bound_gib)
        self._start_est[(cand.job_id, cand.shard_id)] = (attempt, est)
        out: dict[str, Any] = {"est": est.to_event(), **self._workload_fields(cand.spec)}
        for name in ("key_exact", "key_family"):
            if name in cand.spec and name not in out:
                out[name] = cand.spec[name]
        if cand.spec.get("key_workload") and cand.spec.get("kind") == "build":
            out["kind"] = "build"
        if cand.pin is not None:  # its job's pin: the only host it may be placed on
            out["pin"] = cand.pin
        if cand.placed is not None:  # the plan's choice of its host (`scheduler.plan`, placement)
            out["placed"] = cand.placed
        if predicted is not None:
            out["predicted"] = predicted
        return out

    def _running_est(self, key: tuple[str, str], attempt: int, spec: dict[str, Any], history: History) -> PlanEstimate:
        """The estimate a running shard's attempt started with: frozen at its start, read back after
        a restart, else (a start the log does not hold) the default's, frozen from now."""
        got = self._start_est.get(key)
        if got is not None and got[0] == attempt:
            return got[1]
        self._restore_start(key, attempt)
        got = self._start_est.get(key)
        if got is not None and got[0] == attempt:
            return got[1]
        est = default_plan_estimate(history, spec)
        self._start_est[key] = (attempt, est)
        return est

    def _restore_start(self, key: tuple[str, str], attempt: int) -> None:
        """Take what the start event of a running attempt recorded and the dispatcher no longer
        holds after a restart (`_restored`): its predictions, its estimate and its cap."""
        back = self._restored.pop(key, None) if self._restored is not None else None
        if back is None or back[0] != attempt:
            return
        attempt_n, machine, est, predicted, cap = back
        if predicted is not None:
            self.estimator.outcomes.hold(key, attempt_n, machine, predicted)
        if est is not None:
            self._est_found += 1
            self._start_est[key] = (attempt, est)
        if cap is not None:
            self._start_cap[key] = (attempt, cap)

    def _running_cap(self, key: tuple[str, str], attempt: int, spec: dict[str, Any], history: History) -> float:
        """The memory cap in force for a running shard's attempt: the one its start gave it, frozen
        (as `_running_est` does for the estimate) and read back after a restart; recomputed from the
        history only for a start the log does not hold (the cap then may differ from the one in force)."""
        self._restore_start(key, attempt)
        got = self._start_cap.get(key)
        if got is not None and got[0] == attempt:
            return got[1]
        peak_gib = history.mem_peak_gib(spec["key_exact"], spec["key_family"])[0]
        return shard_mem_cap_gib(peak_gib, spec.get("mem_cap_gib"), self.qcfg)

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
        """The worker a shard row's attempt runs or ran on."""
        return run_host(sh.get("attempt_host"))

    def _outputs_lost(self, job: dict[str, Any], host: str, why: str, now: float) -> list[dict[str, Any]]:
        """The build outputs of `job` on `host` are gone (its worker is lost, or its tree could not
        be used): its `build_hosts` rows there are dropped, so a shard placed there asks for them
        again and none waits for outputs that will not come. Returns the rows to delete."""
        lost = [r for r in job.get("build_hosts") or [] if r["host"] == host]
        if not lost:
            return []
        job["build_hosts"] = [r for r in job["build_hosts"] if r["host"] != host]
        self.events.event("build_outputs_lost", now, job=job["id"], who=job["who"], host=host,
                          why=why, builds=sorted(r["build_id"] for r in lost))
        return [{"build_id": r["build_id"], "host": host, "state": None} for r in lost]

    def _ask_builds(self, jobs_by_id: dict[str, dict[str, Any]], asked: list[tuple[str, str, str]],
                    now: float, fetch: dict[tuple[str, str, str], str] | None = None,
                    since: dict[tuple[str, str, str], float] | None = None,
                    asked_by: dict[tuple[str, str, str], dict[str, Any]] | None = None) -> None:
        """Run each build a placement needs on a host that has not got its outputs (the plan's
        `host_builds`) there: its instance row `B@H` is made ready (added, or, after an earlier run
        whose outputs are gone, ready again), to start like any shard on that host, and its
        `build_hosts` row is `pending` until it starts. One the plan fetches (`fetch`: from the
        archive another host packs) is made `via` `fetch:<host>` and waits (`pending`) for that
        host's pack row `B#pack@S`, which is made ready once per (job, build, source host). Both
        rows carry the source identity of the outputs on S (`archive_source`): their specs do not
        depend on S's `build_hosts` row (`shard_specs`). Each is as old as the oldest shard that
        waits for it (`since`, the plan's `wanted_since`), not as this ask: it is ordered and ages
        as that shard, also after it was withdrawn and asked for again. `asked_by`: for the log only,
        the plan's."""
        asks = asked_by or {}
        fetch, since = fetch or {}, since or {}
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
                ready_at = min(now, since.get((job_id, build, host), now))
                # The sources of the outputs on `src` (`fetch_from` chose it for them).
                src_row = None if src is None else next(
                    (r for r in job.get("build_hosts") or [] if (r["build_id"], r["host"]) == (build, src)), None)
                src_ident = (src_row or {}).get("source")
                src_bytes = (src_row or {}).get("out_bytes")  # their size, as their build recorded it
                if src is not None:
                    pid = pack_id(build, src)
                    prow = rows.get(pid)
                    if prow is None or prow["state"] in ("cancelled", "skipped"):
                        if prow is None:
                            instances.append({"shard_id": pid, "instance_of": build})
                            prow = rows[pid] = {"shard_id": pid, "instance_of": build, "attempts": 0}
                            job["shards"].append(prow)
                        prow.update(state="ready", ready_at=ready_at, archive_source=src_ident, archive_bytes=src_bytes)
                        shards.append({"shard_id": pid, "state": "ready", "ready_at": ready_at, "ended_at": None,
                                       "exit_code": None, "blocked_why": None, "attempt_host": None,
                                       "attempt_token": None, "attempt_pid": None, "attempt_pgid": None,
                                       "archive_source": src_ident, "archive_bytes": src_bytes})
                        self.events.event("archive_pack", now, job=job_id, who=job["who"], build=build,
                                          host=src, shard=pid)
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
                row.update(state=st, ready_at=ready_at, archive_source=src_ident, archive_bytes=src_bytes)
                shards.append({"shard_id": iid, "state": st, "ready_at": ready_at, "ended_at": None,
                               "exit_code": None, "blocked_why": None, "attempt_host": None,
                               "attempt_token": None, "attempt_pid": None, "attempt_pgid": None,
                               "archive_source": src_ident, "archive_bytes": src_bytes})
                if got is not None:
                    builds.append(got)
                self._asked_at[(job_id, iid)] = now
                self.events.event("host_build", now, job=job_id, who=job["who"], build=build,
                                  host=host, shard=iid,
                                  **({"via": f"fetch:{src}"} if src is not None else {}),
                                  **asks.get((job_id, build, host), {}))
            if shards or builds:
                self.store.update_job_state(job_id=job_id, instances=instances, shards=shards, build_hosts=builds)
                self._tick_again = True  # the next plan starts them

    def _fail_unbuildable(self, jobs_by_id: dict[str, dict[str, Any]], keys: list[tuple[str, str]],
                          now: float) -> None:
        """A ready shard a build of which failed on every host that may run it can never start
        (the plan's `build_failed`): it fails, so that nothing waits for outputs that will not come."""
        for job_id, sid in keys:
            job = jobs_by_id[job_id]
            self.events.event("host_build_failed", now, job=job_id, who=job["who"], shard=sid)
            self._fail_ready(job, sid, "host-build-failed", now)

    def _fail_too_large(self, jobs_by_id: dict[str, dict[str, Any]], res: PlanResult, now: float) -> None:
        """A ready shard an attempt of which, or each of the last runs of its command, outgrew every
        host that may run it (the plan's `too_large`, `too_large_runs`) fails at once: another
        attempt would end the same way."""
        for job_id, sid, reached_gib, room_gib in res.too_large:
            job, sizes = jobs_by_id[job_id], res.too_large_runs.get((job_id, sid), ())
            res.blocked_reasons.pop((job_id, sid), None)  # it waits no more: its row's reason is the one it fails with
            self.events.event("too_large", now, job=job_id, who=job["who"], shard=sid,
                              reached_gib=round(reached_gib, 2), room_gib=round(room_gib, 2),
                              **({"runs": [[t, round(gib, 2)] for t, gib in sizes]} if sizes else {}))
            if sizes:
                said = ", ".join(f"{gib:.1f}G {(now - t) / 3600.0:.1f} h ago" for t, gib in sizes)
                why = (f"not tried: the last {len(sizes)} runs of its command were ended by memory at {said}, and no host that may run it has had "
                       f"more than {room_gib:.1f}G of room for it in the last hour; submit it again when a host has more, or after "
                       f"{fmt_ts(sizes[-1][0] + KILLED_RUNS_AGE_S, self.config.timezone)}, when it gets a try all the same")
                self.store.create_alert(kind="mem_kill", detail=f"shard {job_id}/{sid} {why}")
                self._fail_ready(job, sid, f"too-large:{why}", now, exit_code=MEMORY_KILL_EXIT)
                continue
            self.store.create_alert(kind="mem_kill", detail=(
                f"shard {job_id}/{sid} not tried again: an attempt was ended by its host's memory at {reached_gib:.1f}G, "
                f"and no host that may run it has had more than {room_gib:.1f}G of room for it"))
            self._fail_ready(job, sid, "too-large", now, exit_code=MEMORY_KILL_EXIT, peak_gib=reached_gib)

    def _fail_ready(self, job: dict[str, Any], sid: str, why: str, now: float, **fields: Any) -> None:
        """End the ready shard `sid` as failed, for the reason `why`."""
        sh = next(s for s in job["shards"] if s["shard_id"] == sid)
        sh.update(state="failed", ended_at=now, blocked_why=why, **fields)
        builds = []
        if sh.get("instance_of"):
            got = self._build_row(job, sid, "failed", instance_host(sid), now)
            if got is not None:
                builds.append(got)
        self.store.update_job_state(job_id=job["id"], shards=[{
            "shard_id": sid, "state": "failed", "ended_at": now, "blocked_why": why, **fields}], build_hosts=builds)
        self._tick_again = True  # the shards after it, and its job's end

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
                    self._tick_again = True  # it is stopped there, and the job ends
                continue
            sh["state"], sh["ended_at"] = "cancelled", now
            updates.append({"shard_id": sh["shard_id"], "state": "cancelled", "ended_at": now})
        return updates

    def _withdraw_builds(self, jobs_by_id: dict[str, dict[str, Any]], wanted: set[tuple[str, str, str]],
                         started: set[tuple[str, str]], now: float,
                         since: dict[tuple[str, str, str], float] | None = None) -> None:
        """A build asked for on a host (an instance `B@H`, built or fetched) that no shard placed
        this tick needs there (`PlanResult.wanted`) and that has not started (nor this tick,
        `started`) is withdrawn: its row
        cancelled (asked again when a shard placed there needs it, `_ask_builds`) and its
        `build_hosts` row dropped; so is a pack not started that no fetch waits for any more
        (`host_build_withdrawn` events). One that stays becomes as old as the oldest shard that now
        waits for it (`since`, as in `_ask_builds`)."""
        since = since or {}
        for job in jobs_by_id.values():
            shards: list[dict[str, Any]] = []
            builds: list[dict[str, Any]] = []
            gone: list[str] = []
            for sh in job["shards"]:
                sid, base = sh["shard_id"], sh.get("instance_of")
                if (not base or APPLY_MARK in sid or PACK_MARK in sid or sh["state"] not in ("pending", "ready")
                        or sh.get("attempt_token") or (job["id"], sid) in started):
                    continue
                key = (job["id"], base, instance_host(sid))
                if key in wanted:
                    if sh.get("ready_at") is not None and since.get(key, math.inf) < sh["ready_at"]:
                        sh["ready_at"] = since[key]
                        shards.append({"shard_id": sid, "ready_at": since[key]})
                    continue
                gone.append(sid)
            if gone:
                live = {s["shard_id"] for s in job["shards"]
                        if s.get("instance_of") and s["shard_id"] not in gone and s["state"] not in TERMINAL_SHARD_STATES}
                specs = shard_specs(job)
                for sh in job["shards"]:
                    sid = sh["shard_id"]
                    if (PACK_MARK in sid and sh["state"] in ("pending", "ready") and not sh.get("attempt_token")
                            and (job["id"], sid) not in started and not any(sid in ((specs.get(f) or {}).get("after") or []) for f in live)):
                        gone.append(sid)
            for sid in gone:
                sh = next(s for s in job["shards"] if s["shard_id"] == sid)
                sh.update(state="cancelled", ended_at=now)
                self._asked_at.pop((job["id"], sid), None)
                shards.append({"shard_id": sid, "state": "cancelled", "ended_at": now, "blocked_why": None})
                if PACK_MARK not in sid:
                    row = self._build_row(job, sid, None, instance_host(sid), now)
                    if row is not None:
                        builds.append(row)
                self.events.event("host_build_withdrawn", now, job=job["id"], who=job["who"], shard=sid,
                                  host=instance_host(sid))
            if shards:
                self.store.update_job_state(job_id=job["id"], shards=shards, build_hosts=builds)
            if gone:
                self._tick_again = True  # the next plan places the rest without them

    def _build_row(self, job: dict[str, Any], sid: str, state: str | None, host: str, now: float,
                   tree: str | None = None, *, via: str | None | bool = False,
                   source: dict[str, str] | None | bool = False,
                   out_bytes: int | None | bool = False) -> dict[str, Any] | None:
        """The `build_hosts` row of the build run `sid` (a build, or an instance `B@H`) of `job` in
        `state` on `host` (`state` None: deleted), kept in `job["build_hosts"]` too; None when `sid`
        runs no build. `via`, `source` and `out_bytes` (archive transfer): given, written; else kept."""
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
                       source=old.get("source") if source is False else source,
                       out_bytes=old.get("out_bytes") if out_bytes is False else out_bytes)
            rows.append(row)
        job["build_hosts"] = rows
        return row

    def _archive_miss_reason(self, job: dict[str, Any], spec: dict[str, Any], sh: dict[str, Any], state: str) -> str:
        """Why fetch row `sh` (spec `spec`), ended `state`, did not fetch: its fetch refused, or
        its pack `B#pack@S` did not give the archive (the outputs on S were lost, it failed, it did
        not run)."""
        if state == "failed":
            return f"the fetch refused (exit {sh.get('exit_code')}; its log says why)"
        pid = str((spec.get("after") or [""])[0])
        src = instance_host(pid)
        if not any((r["build_id"], r["host"]) == (spec["instance_of"], src) for r in job.get("build_hosts") or []):
            return f"the outputs on {src} were lost"
        pstate = next((x["state"] for x in job["shards"] if x["shard_id"] == pid), None)
        return f"the pack on {src} {'failed' if pstate == 'failed' else 'did not run'}"

    def _writes_back_fields(self, job: dict[str, Any], spec: dict[str, Any], attempt: int,
                            *, once_per_job: bool = False) -> dict[str, Any]:
        """What a run of a job with a commit carries for its writes (`results`, docs/queue.md
        "Writes and results back"). A writer whose writes come back (`result_writers`): its
        declared paths, the ref of its result, the job's commit and the results of the writers it
        runs after (`overlays`, in order: its base, and what is applied in its checkout before it
        starts; a worker pushes to its own `[machine] remote`, a submitter's `queue apply` fetches
        from its own). A shard that writes nothing it declared: the overlays and the job's
        declared writes (`job_paths`: what is no undeclared write). An apply row: the result it
        applies. Nothing for a job without results. `once_per_job`: without the job's own part
        (`job_writes`), which the worker's command then holds."""
        src = job["manifest"].get("source")
        if not isinstance(src, dict) or not isinstance(src.get("writes"), dict) or not self.qcfg.git_root:
            return {}
        writers = result_writers(job)
        bare = str(source.bare_path(self.qcfg.git_root, str(src["project"])))
        sid = str(spec["id"])
        if APPLY_MARK in sid:
            w = str(spec["instance_of"])
            res = next((x.get("result") for x in job["shards"] if x["shard_id"] == w), None) or {}
            # What the result must be (the manifest's, not the commit's): `results.apply_result`.
            return {"apply": {"root": str(src["root"]), "bare": bare, "commit": res.get("commit"), "shard": w,
                              "job": str(job["id"]), "paths": list(writers.get(w) or []),
                              "project": str(src["project"])}}
        if spec.get("instance_of"):
            return {}
        paths = writers.get(sid) or []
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
        # Of the builds' outputs: ignored files under a declared path that are none of them are
        # reported as not returned (`results.make_result`).
        if not once_per_job:
            wb.update(job_writes(job))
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
            got = dict(rec["apply"]) if isinstance(rec.get("apply"), dict) else {
                "state": "error", "error": f"the apply ended without an outcome (exit {rec.get('exit_code')})"}
            steps = got.pop("steps", None)  # for the log only: `fetch_s`, `write_s`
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
                              recorded=stored is not None, **(steps if isinstance(steps, dict) else {}))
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

    def _apply_host(self, job: dict[str, Any], online_workers: dict[str, dict[str, Any]]) -> str | None:
        """Where the job's results are applied: the host of the machine that holds its workspace,
        the one it was submitted on (`source["machine"]`): the online worker that publishes that
        machine; None when none is online."""
        machine = str((job["manifest"].get("source") or {}).get("machine") or "")
        return next((w for w, st in sorted(online_workers.items()) if st.get("machine") == machine), None)

    def _apply_rows(self, job: dict[str, Any], now: float, online_workers: dict[str, dict[str, Any]], *,
                    unstored: set[str]) -> list[dict[str, Any]]:
        """The apply row `W#apply@<host>` of each done writer whose result came from another host
        and has no apply state yet: it claims the result (`claim_result_apply`, so that a `queue
        apply` meanwhile is refused, and one before it wins) and is added ready, on the host of
        the machine that holds the job's workspace (`_apply_host`, `results`). When no worker of
        that machine is online the result is kept, for `queue apply` there. One that ended
        without an outcome (cancelled with its job, its runner lost) leaves the result with an
        error, for `queue apply`. A result taken in this pass (`unstored`: in the shard updates
        still to be written) is claimed in the next, once it is in the store; the job waits for it
        (`job_terminal_state`). Returns the shard updates."""
        rows = {x["shard_id"]: x for x in job["shards"]}
        instances, updates = [], []
        for sh in list(job["shards"]):
            res = sh.get("result")
            if sh.get("instance_of") or sh["state"] != "done" or not isinstance(res, dict) or not res.get("commit"):
                continue  # only a done writer's result is applied (`_take_result`)
            ap = res.get("apply")
            if ap and not (ap.get("state") == "applying" and is_apply_of(ap.get("owner"), sh["shard_id"])):
                continue  # it has its outcome, or `queue apply` holds it
            if sh["shard_id"] in unstored:
                self._tick_again = True  # stored at the end of this pass, claimed in the next
                continue
            aid = str(ap["owner"]) if ap else None
            if aid is None:
                host = self._apply_host(job, online_workers)
                if host is None:  # kept, under the claim of the dispatcher (`APPLY_KEY`)
                    machine = (job["manifest"].get("source") or {}).get("machine")
                    if self.store.claim_result_apply(job["id"], sh["shard_id"], owner=APPLY_KEY) is None:
                        continue
                    stored = self.store.record_result_apply(job["id"], sh["shard_id"], {
                        "state": "kept", "clashes": [], "reason": f"no worker of machine {machine} is online"},
                        owner=APPLY_KEY)
                    if stored is not None:
                        sh["result"] = stored
                    continue
                aid = apply_id(sh["shard_id"], host)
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

    def _job_keys(self, job: dict[str, Any]) -> JobKeys:
        """Job `job`'s checkout and build keys (`scheduler.job_keys`), once per tick."""
        got = self._keys_of.get(job["id"])
        if got is None:
            got = self._keys_of[job["id"]] = job_keys(job)
        return got

    @staticmethod
    def _note_held(jobs: list[dict[str, Any]], worker_states: dict[str, dict[str, Any]]) -> None:
        """Note on each job the checkout it holds on a build server (`held_checkout`, by which
        `checkout_key` names its checkout), as the workers publish their leases (`leases`): a job
        keeps its checkout until it ends, over a restart of the dispatcher and over a change of the
        rule that names it. A lease of an identity alone comes from before build recipes; so does
        every lease of a worker that publishes none (older code: `trees` alone). Where a job's
        leases differ, that one goes first: the others in that checkout exclude its writes."""
        held: dict[str, set[str]] = {}
        old: set[str] = set()
        for wstate in worker_states.values():
            leases = wstate.get("leases")
            if leases is None:
                old.update(str(j) for j in wstate.get("trees") or {})
            else:
                for j, lease in leases.items():
                    held.setdefault(str(j), set()).add(str(lease))
        for job in jobs:
            ident = source_identity(job["manifest"]) if job["id"] in held or job["id"] in old else None
            if ident is None:
                continue
            # Of its identity only, which every lease of a sharing job is; the identity alone sorts first.
            got = {x for x in held.get(job["id"], ()) if x == ident or x.startswith(f"{ident} recipe:")}
            job["held_checkout"] = ident if job["id"] in old else min(got, default=None)
        # The names its second repositories' checkouts are held by (`repository_keys`).
        held_repos: dict[str, dict[str, str]] = {}
        for wstate in worker_states.values():
            for j, names in (wstate.get("repository_leases") or {}).items():
                for name, lease in names.items():
                    # Two servers' differ: a name no rule gives, so the job keeps its own key.
                    if held_repos.setdefault(str(j), {}).setdefault(str(name), str(lease)) != str(lease):
                        held_repos[str(j)][str(name)] = ""
        for job in jobs:
            if job["id"] in held_repos:
                job["held_repositories"] = held_repos[job["id"]]

    def _shared_builds(self, jobs: list[dict[str, Any]], online: dict[str, dict[str, Any]], now: float) -> set[tuple[str, str]]:
        """A build runs once per build key per checkout (docs/scheduling.md, "Build outputs per
        machine"), across the jobs of one source identity and build recipe, which share one there
        (`checkout_key`). For each such job, before the plan: a build has outputs on every online
        server that holds its key in a checkout of the job's (`checkout_keys` of its state; a row
        `via` `key`), and such a row of a server that holds it no longer, where the job holds no
        checkout, goes; its own build shard, ready, is done without running when its outputs are
        on a server, and waits (`same-key-build`) while another job of its checkout builds that
        key on one. Updates `jobs` in place; returns the build shards that wait (left out of the
        plan)."""
        # By server: the keys per checkout; None from an older worker, whose `build_keys` name no checkout.
        by_checkout = {w: st.get("checkout_keys") for w, st in online.items()}
        any_checkout = {w: set(st.get("build_keys") or []) for w, st in online.items()}
        trees_on = {w: set((st.get("trees") or {}).keys()) for w, st in online.items()}
        keyed = {j["id"]: self._job_keys(j).builds for j in jobs}
        # The builds of one key running in one checkout: a ready build of that key waits for one
        # of them (of the ready ones, the plan starts one per tick in its own order,
        # `CandidateShard.build_key`).
        building: dict[tuple[str, str, str], str] = {}  # (checkout, key, host) -> the job building it there
        for job in jobs:
            keys = keyed.get(job["id"])
            for r in job.get("build_hosts") or [] if keys else []:
                if r["state"] == "running" and r.get("via") != "key" and keys.get(r["build_id"]):
                    building[(self._job_keys(job).lease_of(r["build_id"]), keys[r["build_id"]], r["host"])] = job["id"]
        held: set[tuple[str, str]] = set()
        for job in jobs:
            keys = keyed.get(job["id"])
            if not keys:
                continue
            jk = self._job_keys(job)
            ident = source_identity(job["manifest"])
            # By build: the servers that hold its key in the checkout its outputs lie in.
            on = {b: {w for w, by in by_checkout.items()
                      if key in (any_checkout[w] if by is None else by.get(jk.lease_of(b)) or [])}
                  for b, key in keys.items()}
            builds: list[dict[str, Any]] = []
            shards: list[dict[str, Any]] = []
            rows = {(r["build_id"], r["host"]): r for r in job.get("build_hosts") or []}
            for (b, host), r in rows.items():
                if (r.get("via") == "key" and host in online and host not in on.get(b, ())
                        and job["id"] not in trees_on[host]):
                    builds.append({"build_id": b, "host": host, "state": None})
                    job["build_hosts"] = [x for x in job["build_hosts"] if (x["build_id"], x["host"]) != (b, host)]
            usable: dict[str, list[str]] = {}  # for the log only: by host, the builds that became usable now
            for b in sorted(keys):
                for host in sorted(on[b]):
                    if (rows.get((b, host)) or {}).get("state") not in ("done", "running"):
                        row = self._build_row(job, b, "done", host, now, "host", via="key", source=ident)
                        if row is not None:
                            builds.append(row)
                            usable.setdefault(host, []).append(b)
            if usable:
                self.events.event("build_usable", now, job=job["id"], who=job["who"], builds=usable)
            have = {r["build_id"] for r in job.get("build_hosts") or [] if r["state"] == "done" and r.get("via") == "key"}
            for sh in job["shards"]:
                sid = sh["shard_id"]
                if sh["state"] != "ready" or sh.get("instance_of") or sid not in keys:
                    continue
                if sid in have:
                    host = next(r["host"] for r in job["build_hosts"] if r["build_id"] == sid and r["state"] == "done"
                                and r.get("via") == "key")
                    sh.update(state="done", exit_code=0, ended_at=now, tree="host")
                    shards.append({"shard_id": sid, "state": "done", "exit_code": 0, "ended_at": now,
                                   "blocked_why": None, "tree": "host"})
                    self.events.event("build_shared", now, job=job["id"], who=job["who"], shard=sid, host=host,
                                      key=keys[sid])
                    self._tick_again = True  # the shards after it: the DAG was advanced before
                    continue
                other = next((j for (c, k, _h), j in sorted(building.items()) if c == jk.lease_of(sid) and k == keys[sid]
                              and j != job["id"]), None)
                if other is not None:
                    held.add((job["id"], sid))
                    why = "same-key-build"
                    if sh.get("blocked_why") != why:
                        sh["blocked_why"] = why
                        shards.append({"shard_id": sid, "blocked_why": why})
            if builds or shards:
                self.store.update_job_state(job_id=job["id"], shards=shards, build_hosts=builds)
        return held

    def _archive_fields(self, job: dict[str, Any], spec: dict[str, Any]) -> dict[str, Any]:
        """What a run of a job with builds carries for archive transfer: that the runner records the
        source identity of its tree (`source_identity`, `source_root`, `source_repositories`), and for a pack or fetch row
        its action, and for a fetch where it fetches from (`archive_from`: what the packing
        server's worker publishes, `archive.source_command`). Nothing when transfer is off."""
        shards = job["manifest"].get("shards") or []
        if not self.qcfg.archive_transfer or no_build_job(shards) or spec.get("apply"):  # an apply row reads no build
            return {}
        out: dict[str, Any] = {"source_identity": True, "source_root": str(job["manifest"].get("workspace") or "")}
        if spec.get("kind") == "build" and not spec.get("archive"):  # their bytes, at its end
            out["output_paths"] = [str(w) for w in spec.get("writes") or []]
        src = job["manifest"].get("source")
        repos = (src.get("repositories") or {}) if isinstance(src, dict) else {}
        if repos:  # their contents are part of what a build read (`gittree.joined_identity`)
            out["source_repositories"] = {str(n): str(r.get("root")) for n, r in repos.items()}
        if spec.get("archive"):
            out["archive"] = spec["archive"]
        if spec.get("archive") == "fetch":
            wstate = self.store.get_queue_meta(self.queue_name, worker_state_key(str(spec["archive_host"]))) or {}
            out["archive_from"] = wstate.get("archive") or {}
        return out

    def _fetch_from(self, jobs: list[dict[str, Any]], remaining: dict[tuple[str, str], float],
                    online: dict[str, dict[str, Any]]):
        """The plan's `fetch_from` (archive transfer): for a build whose outputs a host lacks, a
        host that has them made from known sources and that other servers can fetch from (its
        worker online and publishing its address, `[machine] ssh`) and of the same platform as the
        host (both publish it: outputs built on another system or architecture serve nothing
        there, which builds them instead), and when their archive is
        packed there (0 packed, a running pack's remaining time, None not started: the plan takes
        the pack's own estimate); a host whose pack failed is none. None when transfer is off.
        A host that has them as another job's build of the same key (a row `via` `key`) is a
        source too: the job's pack runs there in the checkout that holds them (`need_keys`)."""
        if not self.qcfg.archive_transfer:
            return None
        by_id = {j["id"]: j for j in jobs}
        sources = {name for name, st in online.items() if (st or {}).get("archive")}
        rows_of: dict[str, dict[str, dict[str, Any]]] = {}  # job id -> its rows by shard id, once per plan

        def fetch_from(job_id: str, build: str, host: str) -> tuple[str, float | None] | None:
            job = by_id.get(job_id)
            if job is None:
                return None
            rows = rows_of.get(job_id)
            if rows is None:
                rows = rows_of[job_id] = {s["shard_id"]: s for s in job["shards"]}
            best: tuple[float, str, float | None] | None = None
            like = (online.get(host) or {}).get("platform")
            for r in job.get("build_hosts") or []:
                if (r["build_id"] != build or r["host"] == host or r["state"] != "done" or not r.get("source")
                        or r["host"] not in sources or like is None or online[r["host"]].get("platform") != like):
                    continue
                pack = rows.get(pack_id(build, r["host"]))
                if pack is None:
                    packed_in: float | None = None
                elif pack["state"] == "done":
                    packed_in = 0.0
                elif pack["state"] == "running":
                    packed_in = remaining.get((job_id, pack["shard_id"]))
                elif pack["state"] in ("pending", "ready", "cancelled", "skipped"):
                    packed_in = None
                else:
                    continue  # its pack failed: none from there
                order = math.inf if packed_in is None else packed_in
                if best is None or (order, r["host"]) < (best[0], best[1]):
                    best = (order, r["host"], packed_in)
            return None if best is None else (best[1], best[2])

        return fetch_from

    def _archives_in_use(self, jobs: list[dict[str, Any]]) -> list[str]:
        """The archives a pack or fetch row of an active job has yet to use: no worker evicts them
        (`archives_in_use` of its command). Empty when transfer is off."""
        if not self.qcfg.archive_transfer:
            return []
        in_use: set[str] = set()
        for job in jobs:
            specs = shard_specs(job)
            for sh in job["shards"]:
                sp = specs.get(sh["shard_id"]) or {}
                if sp.get("archive") and sh["state"] not in TERMINAL_SHARD_STATES:
                    cmd = list(sp.get("cmd") or [])
                    in_use.add(str(cmd[cmd.index("--key") + 1]))
        return sorted(in_use)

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
            errs = extract_error_lines(attempt_files.log_text(self.store, job["id"], fs), max_lines=4)
            lines.append(f"  fail shard={fs['shard_id']} rc={fs.get('exit_code')} "
                         f"(`queue show {job['id']}/{fs['shard_id']}`)")
            for el in errs:
                lines.append(f"    {el}")
        lines.extend(result_hints(job, self.qcfg.long_step_s))
        lines.extend(f"  {ln}" for ln in results.summaries(job))
        subject = f"[queue {final_state}] {job['id']} {job['label']} ({done_n}/{total})"
        if final_state == "done" and notify_on == "batch":
            try:
                self.store.hold_queue_result(job_id=job["id"], queue_name=self.queue_name, who=job["who"],
                                             notify_to=to, notify_topic=topic, subject=subject, line=lines[0])
                self.events.event("result_held", now_ts(), job=job["id"], who=job["who"])
                self._flush_held_results(now_ts())
                return
            except Exception as e:
                print(f"queue: result of job {job['id']} not held, mailing it now: {e}", file=sys.stderr, flush=True)
        self._mail_result(topic, to, kind="queue-result" if final_state == "done" else "queue-fail",
                          subject=subject, body="\n".join(lines), job_id=job["id"], what=f"job {job['id']}",
                          log=("result_mailed", {"jobs": [job["id"]]}))

    def _pin_mailed_ids(self) -> set[str]:
        if self._pin_mailed is None:
            raw = self.store.get_queue_meta(self.queue_name, PIN_COST_MAILED_KEY)
            self._pin_mailed = {str(x) for x in raw} if isinstance(raw, list) else set()
        return self._pin_mailed

    def _save_pin_mailed(self) -> None:
        try:
            self.store.set_queue_meta(self.queue_name, PIN_COST_MAILED_KEY, sorted(self._pin_mailed_ids()))
        except Exception as e:
            print(f"queue: pin-cost mail state not saved: {e}", file=sys.stderr, flush=True)

    def _note_pin_waits(self, jobs_by_id: dict[str, dict[str, Any]],
                        pin_waits: dict[str, tuple[list[str], list[str]]], now: float) -> None:
        """Keep since when each pinned shard of `PlanResult.pin_waits` has waited and each host has
        had room, forgetting what did not hold this tick, and mail the jobs whose pin costs."""
        waiting: dict[tuple[str, str], float] = {}
        room: dict[str, dict[str, float]] = {}
        for job_id, (sids, hosts) in pin_waits.items():
            for sid in sids:
                waiting[(job_id, sid)] = self._pin_waiting.get((job_id, sid), now)
            had = self._pin_room.get(job_id, {})
            room[job_id] = {h: had.get(h, now) for h in hosts}
        self._pin_waiting, self._pin_room = waiting, room
        for job_id, (sids, _) in pin_waits.items():
            since, sid = min((waiting[(job_id, s)], s) for s in sids)
            hosts = sorted((t, h) for h, t in room[job_id].items() if now - t >= PIN_COST_S)
            if now - since >= PIN_COST_S and hosts:
                self._mail_pin_cost(jobs_by_id[job_id], sid, now - since, hosts[0][1], now)

    def _mail_pin_cost(self, job: dict[str, Any], sid: str, waited_s: float, host: str, now: float) -> None:
        """Mail the submitter of a pinned `job` and its team's managers that the pin costs, once;
        one that could not be sent is tried again next tick. Nothing is unpinned."""
        job_id, who, topic = str(job["id"]), str(job["who"]), str(job.get("team") or "default")
        pin = job["manifest"]["pin"]
        body = (f"job {job_id} ({job['label']}) is pinned to {pin['host']}: {pin['reason']}\n"
                f"shard {sid} has waited {waited_s / 60:.0f} min for cores or memory there, "
                f"while {host} had room for it throughout.\n"
                f"If the reason no longer holds: `queue unpin {job_id}`. Nothing is unpinned by itself.")
        try:
            route = self.store.route_recipients(topic=topic, agents=[who], managers=True)
            sent = None
            if route["to"]:
                sent = self.store.send_message(
                    topic=topic, sender=f"queue.{self.queue_name}", to=route["to"], kind="queue-pin-cost",
                    subject=f"[queue] the pin of job {job_id} to {pin['host']} costs: {host} has room",
                    body=stamp_local_paths(body, link_host()), job_id=job_id)
        except Exception as e:
            print(f"queue: pin-cost mail of job {job_id} not delivered: {e}", file=sys.stderr, flush=True)
            return
        self.events.event("pin_cost", now, job=job_id, who=who, shard=sid, pin=pin["host"], reason=pin["reason"],
                          room=host, waited_s=round(waited_s, 1), to=route["to"], msg=(sent or {}).get("id"))
        self._pin_mailed_ids().add(job_id)
        self._save_pin_mailed()

    def _build_fail_mailed_ids(self) -> set[str]:
        if self._build_fail_mailed is None:
            raw = self.store.get_queue_meta(self.queue_name, BUILD_FAIL_MAILED_KEY)
            self._build_fail_mailed = {str(x) for x in raw} if isinstance(raw, list) else set()
        return self._build_fail_mailed

    def _save_build_fail_mailed(self) -> None:
        if self._build_fail_mailed is None:
            return
        try:
            self.store.set_queue_meta(self.queue_name, BUILD_FAIL_MAILED_KEY, sorted(self._build_fail_mailed))
        except Exception as e:
            print(f"queue: build-fail mail state not saved: {e}", file=sys.stderr, flush=True)

    def _forget_build_fail_mailed(self, job_id: str) -> None:
        mailed = self._build_fail_mailed_ids()
        if job_id in mailed:
            mailed.discard(job_id)
            self._save_build_fail_mailed()

    def _notify_early_build_failure(self, job: dict[str, Any], build_ids: set[str]) -> None:
        """Mail the submitter once when a job's first build shard fails and other own shards are
        still running or waiting, so they can cancel early instead of waiting for the rest."""
        if not build_ids:
            return
        to = job.get("notify_to")
        topic = job.get("notify_topic")
        notify_on = job.get("notify_on") or "terminal"
        if not to or not topic or notify_on == "never":
            return
        job_id = str(job["id"])
        mailed = self._build_fail_mailed_ids()
        if job_id in mailed:
            return
        own = [s for s in job["shards"] if not s.get("instance_of")]
        failed_builds = [s for s in own if s["shard_id"] in build_ids and s["state"] == "failed"]
        if not failed_builds:
            return
        left = sum(1 for s in own if s["state"] not in TERMINAL_SHARD_STATES)
        if left <= 0:
            return
        fs = failed_builds[0]
        sid = fs["shard_id"]
        plural = "" if left == 1 else "s"
        lines = [f"build {sid} failed, job continues, {left} shard{plural} left; queue cancel {job_id} to stop"]
        errs = extract_error_lines(attempt_files.log_text(self.store, job_id, fs), max_lines=4)
        lines.append(f"  fail shard={sid} rc={fs.get('exit_code')} (`queue show {job_id}/{sid}`)")
        for el in errs:
            lines.append(f"    {el}")
        subject = f"[queue build-fail] {job_id} {job['label']}: build {sid} failed ({left} left)"
        if self._mail_result(topic, to, kind="queue-fail", subject=subject, body="\n".join(lines),
                             job_id=job_id, what=f"early build failure of job {job_id}"):
            mailed.add(job_id)
            self._save_build_fail_mailed()

    def _mail_result(self, topic: str, to: str, *, kind: str, subject: str, body: str, job_id: str | None, what: str,
                     log: tuple[str, dict[str, Any]] | None = None) -> bool:
        """Mail a result to `to` (comma-separated) in `topic`; False when it could not be sent
        (try again later), True when it was, or when it reaches nobody. `log`: the event of the
        mail and its fields, logged with the recipients and the message's id once it is sent."""
        try:
            # Resolved now: a submitter that has gone (a retired sub-agent) is represented.
            route = self.store.route_recipients(topic=topic, agents=[x.strip() for x in to.split(",") if x.strip()])
            if not route["to"]:
                print(f"queue: result of {what} reaches nobody in {topic}", file=sys.stderr, flush=True)
                return True
            sent = self.store.send_message(topic=topic, sender=f"queue.{self.queue_name}", to=route["to"], kind=kind,
                                           subject=subject, body=stamp_local_paths(body, link_host()),
                                           job_id=job_id)
        except Exception as e:
            print(f"queue: result of {what} not delivered: {e}", file=sys.stderr, flush=True)
            return False
        if log is not None:
            self.events.event(log[0], now_ts(), **log[1], to=route["to"], msg=(sent or {}).get("id"))
        return True

    def _flush_held_results(self, now: float) -> None:
        """Mail the held results (see `_notify_job_terminal`) of each submitter with no job still
        queued or running in the queue (`who_active`: of all its jobs in the store, not only this
        tick's), or whose oldest is RESULT_BATCH_S old: one mail per recipient and team, one line
        per job. A lone result keeps the format of a single result. Held results outlive a
        dispatcher restart. A store that does not name `who_active` (an older store server) holds each result
        until RESULT_BATCH_S, as for an active submitter."""
        held = self.store.held_queue_results(queue_name=self.queue_name)
        if not held:
            return
        by_who: dict[str, list[dict[str, Any]]] = {}
        for h in held:
            by_who.setdefault(str(h["who"]).lower(), []).append(h)
        for rows in by_who.values():
            if rows[0].get("who_active", True) and now - min(float(r["held_at"]) for r in rows) < RESULT_BATCH_S:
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
                                     what=f"jobs {', '.join(ids)}",
                                     log=("result_mailed", {"jobs": ids, "held_s": round(max(
                                         0.0, now - min(float(r["held_at"]) for r in batch)), 1)})):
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
                   now: float, waiting_n: int) -> dict[str, Any]:
        """Admission control (`queue busy`, `QueueConfig.busy_core_h` and `busy_shards`): measure
        the work the admitted jobs have not started (`waiting_core_s`) and take the blocked ready
        shard count (`waiting_n`, `len(plan_res.blocked_reasons)`, the same count as
        `tick.waiting`), move between busy and room with independent hysteresis per limit
        (`busy_limit_after`), and while the queue has room mail each submitter it refused once
        (`_mail_room`). Returns the record published as `last_tick.busy`: `active`,
        `active_core_h`, `active_shards`, `since`, `waiting_core_h`, `waiting_shards`, the
        thresholds, and today's `episodes`, `refusals`, `rerefusals` (refused again after a room
        mail) and the `waiters` subscribed now. The dispatcher is its only writer; `queue submit`
        reads it."""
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
        was_core_h = bool(rec.get("active_core_h", was and cfg.busy_core_h > 0))
        was_shards = bool(rec.get("active_shards", False))
        active_core_h = busy_limit_after(was_core_h, waiting_h, cfg.busy_core_h, cfg.room_threshold_core_h())
        active_shards = busy_limit_after(was_shards, waiting_n, cfg.busy_shards, cfg.room_threshold_shards())
        active = active_core_h or active_shards
        if active and not was:
            rec["since"] = now
            rec["episodes"] = int(rec.get("episodes") or 0) + 1
            self.events.event("busy", now, waiting_core_h=round(waiting_h, 2), waiting_shards=waiting_n)
        elif was and not active:
            busy_s = now - float(rec.get("since") or now)
            self.events.event("room", now, waiting_core_h=round(waiting_h, 2), waiting_shards=waiting_n,
                              busy_s=round(busy_s, 1))
            rec["since"] = None
        rec.update(
            active=active,
            active_core_h=active_core_h,
            active_shards=active_shards,
            on=cfg.busy_core_h > 0 or cfg.busy_shards > 0,
            waiting_core_h=round(waiting_h, 2),
            busy_core_h=cfg.busy_core_h,
            room_core_h=cfg.room_threshold_core_h(),
            waiting_shards=waiting_n,
            busy_shards=cfg.busy_shards,
            room_shards=cfg.room_threshold_shards(),
        )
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
                                 job_id=None, what=f"the room mail to {w['who']}",
                                 log=("room_mailed", {"who": w["who"], "refusals": n})):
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
        bare repository in the foreground (`source.gc`), one log line per repository, then remove
        the attempt files of jobs that ended more than `attempt_keep_days` ago
        (`sweep_attempt_files`). A failure is logged and retried at the next sweep."""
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
            try:  # the attempt files of jobs that ended longer ago than they are kept (`attempt_files`)
                swept = self.store.sweep_attempt_files(now - self.qcfg.attempt_keep_days * 86400.0)
            except Exception as e:
                log(f"attempt files sweep failed: {e}")
            else:
                if swept:
                    self.events.event("attempt_files_swept", now, jobs=swept)

        self._source_sweep_thread = threading.Thread(target=run, name=f"dispatcher-source-sweep-{self.queue_name}",
                                                     daemon=True)
        self._source_sweep_thread.start()

    def tick(self, *, drain: bool = False) -> dict[str, Any]:
        """Run one scheduling & monitoring tick: its phases (below) over one state (`TickState`)."""
        started_ns = time.monotonic_ns()
        # The whole tick runs in this thread: its own CPU time against the elapsed time says how long it
        # waited (for a core, the interpreter's lock, the disk, the store), which the process's would
        # not, since it counts the event and sweep threads as well.
        cpu_ns = self._tick_cpu_ns = {"start": time.thread_time_ns()}
        self._fn_ms = {}
        st = self._tick_inputs(drain)
        ends = {"inputs": time.monotonic_ns()}
        cpu_ns["inputs"] = time.thread_time_ns()
        self._reconcile(st)
        ends["reconcile"] = time.monotonic_ns()
        cpu_ns["reconcile"] = time.thread_time_ns()
        self._memory_pressure(st)
        ends["memory_pressure"] = time.monotonic_ns()
        cpu_ns["memory_pressure"] = time.thread_time_ns()
        self._plan_and_start(st)
        ends["plan_and_start"] = time.monotonic_ns()
        cpu_ns["plan_and_start"] = time.thread_time_ns()
        self._publish_commands(st)
        ends["publish"] = time.monotonic_ns()
        cpu_ns["publish"] = time.thread_time_ns()
        return self._summaries(st, started_ns, ends)

    def _debit_s(self, now: float) -> float:
        """The fair share a tick at `now` debits each running shard, in seconds: the time since the
        last tick that debited (a bell brings ticks far closer than the interval), at most
        `MAX_DEBIT_INTERVALS` intervals. The first tick debits one interval."""
        if self._debited_at is None:
            return self._interval_s
        return min(max(0.0, now - self._debited_at), MAX_DEBIT_INTERVALS * self._interval_s)

    def _tick_inputs(self, drain: bool) -> TickState:
        """The tick's inputs: its time, the history, the accounts, the hold, the active jobs, the
        workers and their commands (kills carried over from the last one); and a sweep of the git
        server, when due."""
        now = now_ts()
        self._tick_again = False
        self._keys_of = {}  # each job's keys, once this tick (`_job_keys`)
        self._write_lease()
        history = self._current_history(now)
        accounts = Accounts.from_dict(self.store.get_queue_meta(self.queue_name, "accounts"))
        hold_meta = self.store.get_queue_meta(self.queue_name, "hold")
        hold_allow: set[str] | None = None
        if hold_meta and hold_meta.get("active"):
            hold_allow = set(hold_meta.get("allow") or [])

        jobs = self.store.tick_jobs(queue_name=self.queue_name, limit=TICK_JOBS)
        self._note_collided_writes(jobs)
        self._sweep_sources(now)
        worker_states, online_workers, prev_cmds = self._load_workers(now)
        self._record_speeds(worker_states)
        self._note_held(jobs, worker_states)
        next_runs: dict[str, dict[str, dict[str, Any]]] = {}
        next_kills: dict[str, set[str]] = {}
        next_acks: dict[str, set[str]] = {}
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

        ran_on = {(j["id"], sh["shard_id"]): self._run_host(sh) for j in jobs for sh in j["shards"] if sh["state"] == "running"}
        ran_on.update({k: w for k, (w, _) in self._pending_remote_kills.items()})  # evicted, not gone yet
        # Per worker: the jobs whose checkouts it keeps (`tree_jobs` of its command).
        tree_jobs: dict[str, set[str]] = {w: set() for w in online_workers}
        return TickState(now=now, drain=drain, history=history, accounts=accounts, hold_allow=hold_allow, jobs=jobs,
                         worker_states=worker_states, online_workers=online_workers, prev_cmds=prev_cmds,
                         next_runs=next_runs, next_kills=next_kills, next_acks=next_acks, tree_jobs=tree_jobs,
                         debit_s=self._debit_s(now), ran_on=ran_on)

    def _reconcile(self, st: TickState) -> None:
        """1. Reconcile running shards, receipts, cancellations, and runaway caps (the workers): each
        job (`_reconcile_job`); then the shards that ended without a receipt, the orphaned receipts
        and units, and the pending kills."""
        running_seen = 0
        self._given_up = {k: g for k, g in self._given_up.items() if st.now - g.t <= GIVEN_UP_KEEP_S}
        for job in st.jobs:
            running_seen += self._reconcile_job(st, job)
        self._flush_held_results(st.now)
        # Shards that ended without a receipt (cancelled, lost, killed) keep what they earned.
        running_keys = {(j["id"], sh["shard_id"]) for j in st.jobs for sh in j["shards"] if sh["state"] == "running"}
        self._credit.retain(running_keys)
        self.estimator.retain(running_keys)
        for k in [k for k in self._start_est if k not in running_keys]:
            del self._start_est[k]
        for k in [k for k in self._start_cap if k not in running_keys]:
            del self._start_cap[k]
        active = {j["id"] for j in st.jobs}
        for k in [k for k in self._asked_at if k[0] not in active]:
            del self._asked_at[k]
        for k in [k for k in self._cpu_ticks if k not in running_keys]:
            del self._cpu_ticks[k]
        if self._restored is not None:  # the first tick after the read-back
            if running_seen:
                print(f"queue {self.queue_name}: est_restored {self._est_found}/{running_seen}", file=sys.stderr, flush=True)
            self._restored = None

        active_remote_tokens = st.remote_tokens()
        # Acknowledge orphaned receipts and kill orphaned units on workers for tokens no longer running
        for wname, wstate in st.worker_states.items():
            active_toks = active_remote_tokens.get(wname, set())
            for rtok in (wstate.get("receipts") or {}).keys():
                if rtok not in active_toks:
                    st.next_acks.setdefault(wname, set()).add(str(rtok))
            for utok in (wstate.get("units") or {}).keys():
                if utok not in active_toks:
                    st.next_kills.setdefault(wname, set()).add(str(utok))

        # Prune completed remote kills; while an online worker still has a pending kill for a
        # requeued shard, keep that shard from re-launching on any host until confirmed dead.
        for pk_key in list(self._pending_remote_kills.keys()):
            pk_w, pk_tok = self._pending_remote_kills[pk_key]
            w_units = ((st.worker_states.get(pk_w) or {}).get("units") or {})
            if pk_w not in st.online_workers or (pk_tok not in st.next_kills.get(pk_w, set()) and pk_tok not in w_units):
                self._pending_remote_kills.pop(pk_key, None)

    def _reconcile_job(self, st: TickState, job: dict[str, Any]) -> int:
        """Reconcile one job: each of its shards (`_reconcile_shard`), then what follows of them
        (`_settle_job`). The number of its shards that run."""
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
            if host not in st.online_workers:
                build_updates.extend(self._outputs_lost(job, host, "worker offline", st.now))
        jr = _JobRec(job=job, spec_by_id=spec_by_id, rows_by_id=rows_by_id, cancel_all=cancel_all,
                     cancel_shards=cancel_shards, shard_updates=shard_updates, tree_unusable=tree_unusable,
                     run_hosts=run_hosts, build_updates=build_updates)
        running = 0
        for sh in job["shards"]:
            if self._reconcile_shard(st, jr, sh):
                running += 1
        self._settle_job(st, jr)
        return running

    def _reconcile_shard(self, st: TickState, jr: _JobRec, sh: dict[str, Any]) -> bool:
        """Reconcile one shard row: cancel it while it waits; while it runs, by what its worker
        shows (one method each): its receipt, its cancel, its telemetry, its start not seen yet, or
        its loss. Whether it runs."""
        sid = sh["shard_id"]
        if sid not in jr.spec_by_id:  # an instance row of a job from before #2555: nothing runs it
            return False
        spec = planning_spec(jr.spec_by_id[sid], str(jr.job["manifest"].get("workspace") or ""))
        key = (jr.job["id"], sid)

        if sh["state"] in ("pending", "ready") and (jr.cancel_all or sid in jr.cancel_shards):
            sh["state"] = "cancelled"
            sh["ended_at"] = st.now
            jr.shard_updates.append({"shard_id": sid, "state": "cancelled", "ended_at": st.now})
            return False

        self._late(st, jr, sh)
        if sh["state"] != "running":
            return False

        att_n = max(1, int(sh["attempts"]))
        # The estimate and the cap made at its start, for as long as it runs.
        est = self._running_est(key, att_n, spec, st.history)
        typical_gib, bound_gib, mean_gib = est.typical_gib, est.bound_gib, est.mean_gib
        cap_gib = self._running_cap(key, att_n, spec, st.history)

        sh_host = str(sh.get("attempt_host") or "")
        wname = sh_host[len(REMOTE_HOST_PREFIX) :]
        tok = str(sh.get("attempt_token") or "")
        wstate = st.worker_states.get(wname)
        w_online = wname in st.online_workers
        w_receipts = (wstate.get("receipts") or {}) if isinstance(wstate, dict) else {}
        w_units = (wstate.get("units") or {}) if isinstance(wstate, dict) else {}
        started_at = float(sh.get("started_at") or st.now)
        u = w_units.get(tok) if (w_online and tok) else None
        prev_run_spec = ((st.prev_cmds.get(wname) or {}).get("run") or {}).get(tok)
        elapsed = max(0.0, st.now - started_at)
        sr = _ShardRec(sh=sh, sid=sid, spec=spec, key=key, att_n=att_n, est=est, typical_gib=typical_gib,
                       bound_gib=bound_gib, mean_gib=mean_gib, cap_gib=cap_gib, wname=wname, tok=tok, wstate=wstate,
                       w_online=w_online, w_receipts=w_receipts, w_units=w_units, started_at=started_at, u=u,
                       prev_run_spec=prev_run_spec, elapsed=elapsed)

        # 1a. Remote receipt arrived
        if tok and tok in w_receipts:
            self._shard_receipt(st, jr, sr)
        # 1b. Cancel remote running shard
        elif jr.cancel_all or sid in jr.cancel_shards:
            self._shard_cancel(st, jr, sr)
        # 1c. Remote live telemetry or lost-worker / missing-unit recovery
        elif u is not None and bool(u.get("alive", False)):
            self._shard_live(st, jr, sr)
        # Worker hasn't picked up freshly dispatched token yet (<= 15s startup grace while online)
        elif w_online and u is None and elapsed <= 15.0:
            self._shard_starting(st, jr, sr)
        # Lost remote shard (unit dead without receipt, or worker stale > WORKER_STALE_S)
        else:
            self._shard_lost(st, jr, sr)
        return True

    def _shard_receipt(self, st: TickState, jr: _JobRec, sr: _ShardRec) -> None:
        """1a. Its receipt arrived: it ended (killed at its cap, its build keys gone, its tree
        unusable, preempted by an OOM of the queue's, or done, failed or cancelled)."""
        rec = sr.w_receipts[sr.tok]
        st.next_acks.setdefault(sr.wname, set()).add(sr.tok)
        # The cap its unit was created with, where the worker says (else the start's).
        if type(rec.get("cap_gib")) in (int, float) and rec["cap_gib"] > 0:
            sr.cap_gib = float(rec["cap_gib"])
        times = _receipt_times(rec)
        if sr.tok in self._published_at:
            times["dispatcher_publish_at"] = round(self._published_at[sr.tok], 3)
        prep = rec.get("tree_preparation")
        if isinstance(prep, dict):
            self.events.event("tree_preparation", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid,
                              attempt=sr.att_n, **prep)
        else:
            prep = {}
        for note in (rec.get("delivered") or {}).get("notes") or []:
            # What its worker did not deliver of the attempt as it is (`attempt_files`).
            self.events.event("attempt_files", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid,
                              attempt=sr.att_n, note=str(note))
        rc = int(rec.get("exit_code", 1))
        wall_s = max(0.1, float(rec.get("wall_s", 1.0)))
        peak_gib = float(rec.get("peak_gib", 0.0))
        cpu_s = float(rec.get("cpu_s", 0.0))
        unit_oom = bool(rec.get("unit_oom", False))
        oom_killed = bool(rec.get("oom_killed", False))
        cap_killed = bool(rec.get("cap_killed", False))
        mean_cores = cpu_s / wall_s if wall_s > 0 else 0.0
        self._add_credit(st.credits, sr.wname, self._credit.end(
            sr.key, worker=sr.wname, now=min(st.now, sr.started_at + wall_s), cpu_s=cpu_s,
            success=rc == 0 and not cap_killed and not (jr.cancel_all or sr.sid in jr.cancel_shards),
            **self._standards(st.history, sr.spec),
        ))

        if ((cap_killed or (unit_oom and oom_killed and rc != 0 and not rec.get("timed_out")))
                and not (jr.cancel_all or sr.sid in jr.cancel_shards)
                and self._doubt_again(st, jr, sr, rec, wall_s, peak_gib, mean_cores, times)):
            return

        if cap_killed:
            self.events.event(
                "kill", st.now, reason="cap", worker=sr.wname, job=jr.job["id"], shard=sr.sid, attempt=sr.att_n,
                who=jr.job["who"], mem_gib=round(peak_gib, 2), cap_gib=round(sr.cap_gib, 2),
                bound_gib=round(sr.bound_gib, 2), ran_s=round(wall_s, 1), times=times,
                **self._workload_fields(sr.spec),
            )
            self._record_shard_history(sr.spec, sr.wname, sr.est,
                anon_gib=peak_gib,
                mean_cores=max(mean_cores, float(sr.spec["cores"])),
                wall_s=wall_s,
                exit_code=MEMORY_KILL_EXIT,
                typ_gib=sr.typical_gib,
                censored=True,
            )
            self.store.create_alert(
                kind="mem_kill",
                detail=f"shard {jr.job['id']}/{sr.sid} on worker {sr.wname} killed: {peak_gib:.1f}G > cap {sr.cap_gib:.1f}G",
            )
            sr.sh["state"] = "failed"
            sr.sh["exit_code"] = MEMORY_KILL_EXIT
            sr.sh["peak_gib"] = peak_gib
            sr.sh["cpu_s"] = cpu_s
            sr.sh["wall_s"] = wall_s
            sr.sh["ended_at"] = st.now
            jr.shard_updates.append({
                "shard_id": sr.sid,
                "state": "failed",
                "exit_code": MEMORY_KILL_EXIT,
                "peak_gib": peak_gib,
                "cpu_s": cpu_s,
                "wall_s": wall_s,
                "ended_at": st.now,
            })
            self._live_units.pop(sr.key, None)
            self._lost_since.pop(sr.key, None)
            self._preemptions.pop(sr.key, None)
            self._unseen_losses.pop(sr.key, None)
            return

        if (rc == KEYS_GONE_EXIT and sr.sh.get("tree") == "host"
                and not (jr.cancel_all or sr.sid in jr.cancel_shards)):
            # The outputs other jobs' builds left on that worker (rows `via` `key`)
            # are gone: a miss, like a refused fetch. The rows go, the shard is placed
            # again and its builds are built there. Never a failure of the shard or the job.
            self.events.event("build_keys_lost", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid,
                              attempt=sr.att_n, reason=(prep or {}).get("reason", "keys gone"))
            for r in [r for r in jr.job.get("build_hosts") or [] if r["host"] == sr.wname and r.get("via") == "key"]:
                row = self._build_row(jr.job, r["build_id"], None, sr.wname, st.now)
                if row is not None:
                    jr.build_updates.append(row)
            if sr.spec.get("instance_of"):
                sr.sh["state"], sr.sh["ended_at"] = "cancelled", st.now
            else:
                sr.sh["state"] = self._requeue_state(jr.spec_by_id, jr.rows_by_id, sr.sid)
            sr.sh["ready_at"] = st.now
            jr.shard_updates.append({
                "shard_id": sr.sid, "state": sr.sh["state"], "ready_at": st.now, "attempt_pid": None,
                "attempt_pgid": None, "attempt_host": None, "attempt_token": None,
                **({"ended_at": st.now} if sr.sh["state"] == "cancelled" else {}),
            })
            self._live_units.pop(sr.key, None)
            self._lost_since.pop(sr.key, None)
            return

        if (rc == TREE_UNUSABLE_EXIT and sr.sh.get("tree") == "host"
                and not (jr.cancel_all or sr.sid in jr.cancel_shards)):
            # Its checkout could not be used: the job runs no more shards on that
            # worker (`jobs.tree_unusable`), its build
            # outputs there are lost, and the shard is placed again (an instance
            # there ends). Never a failure of the shard or the job.
            self.events.event("tree_unusable", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid,
                              attempt=sr.att_n, reason=(prep or {}).get("reason", "tree unusable"),
                              times=times, **self._workload_fields(sr.spec))
            if sr.wname not in jr.job["tree_unusable"]:
                jr.job["tree_unusable"] = [*jr.job["tree_unusable"], sr.wname]
                jr.tree_unusable = jr.job["tree_unusable"]
            jr.build_updates.extend(self._outputs_lost(jr.job, sr.wname, "tree unusable", st.now))
            if sr.spec.get("instance_of"):
                sr.sh["state"], sr.sh["ended_at"] = "cancelled", st.now
            else:
                sr.sh["state"] = self._requeue_state(jr.spec_by_id, jr.rows_by_id, sr.sid)
            sr.sh["ready_at"] = st.now
            jr.shard_updates.append({
                "shard_id": sr.sid, "state": sr.sh["state"], "ready_at": st.now, "attempt_pid": None,
                "attempt_pgid": None, "attempt_host": None, "attempt_token": None,
                **({"ended_at": st.now} if sr.sh["state"] == "cancelled" else {}),
            })
            self._live_units.pop(sr.key, None)
            self._lost_since.pop(sr.key, None)
            return

        cancelled = jr.cancel_all or sr.sid in jr.cancel_shards
        timed_out = bool(rec.get("timed_out", False))
        host_oom = (
            oom_killed
            and not unit_oom
            and rc != 0
            and peak_gib < sr.cap_gib * 0.9
            and not cancelled
        )
        is_queue_oom = host_oom and not timed_out
        alone = host_oom and self._was_alone(st, sr.key)
        outgrew = host_oom and sr.est.outgrew_doubt(peak_gib)
        own = outgrew or (alone and self._own_size(sr.wname, peak_gib, st.now))
        doubt_again = is_queue_oom and outgrew and self._may_doubt_again(sr.key, sr.spec)
        if doubt_again or (is_queue_oom and bool(sr.spec.get("idempotent"))
                           and self._preemptions.get(sr.key, 0) < self.qcfg.max_preemptions):
            if doubt_again:
                self._note_doubt_kill(st, sr.key, sr.att_n, sr.wname, sr.est, peak_gib)
            else:
                self._preemptions[sr.key] = self._preemptions.get(sr.key, 0) + 1
            st.worker_preempted.add(sr.wname)
            st.preempted_keys.add(sr.key)
            self._note_reached(sr.key, sr.spec, peak_gib)
            self._record_shard_history(sr.spec, sr.wname, sr.est,
                anon_gib=peak_gib, memory_v1=rec.get("memory_v1"),
                mean_cores=mean_cores,
                wall_s=wall_s,
                exit_code=MEMORY_KILL_EXIT,
                typ_gib=sr.typical_gib,
                censored=True,
                host_pressure=not own,
                cpu_contended=self._was_contended(sr, rec),
            )
            self.events.event(
                "preempt", st.now, reason="cgroup_oom", worker=sr.wname, requeued=True, job=jr.job["id"], shard=sr.sid,
                attempt=sr.att_n, who=jr.job["who"], prio=effective_prio(jr.job), mem_gib=round(peak_gib, 2),
                bound_gib=round(sr.bound_gib, 2), cap_gib=round(sr.cap_gib, 2), alone=alone, ran_s=round(wall_s, 1), times=times,
                **self._build_completion_fields(sr.spec, rec, success=False),
                **self._memory_fields(rec),
                **self._work_fields(rec),
                **self._workload_fields(sr.spec),
            )
            sr.sh["state"] = self._requeue_state(jr.spec_by_id, jr.rows_by_id, sr.sid)
            sr.sh["blocked_why"] = "preempted"
            jr.shard_updates.append({
                "shard_id": sr.sid,
                "state": sr.sh["state"],
                "blocked_why": "preempted",
                "attempt_pid": None,
                "attempt_pgid": None,
                "attempt_host": None,
                "attempt_token": None,
            })
            self._live_units.pop(sr.key, None)
            self._lost_since.pop(sr.key, None)
            return

        broken = rec.get("checkout_broken")
        if isinstance(broken, dict) and sr.sh.get("tree") == "host" and not cancelled:
            # Its worker could not bring the shard's writes back and found its checkout broken
            # (`checkouts.broken`), and removed it: the shard, whose command may have passed, runs
            # again in another checkout, here or elsewhere, without a failure and without a
            # retry (`max_attempts`) used. Bounded: the shard fails on its own reason once it has
            # been run again `BROKEN_CHECKOUT_REQUEUES` times, and a worker with
            # `BROKEN_CHECKOUTS_PER_HOST` broken checkouts of the job takes no more of its shards.
            cid = str(broken.get("id") or "")
            reason = str(broken.get("reason") or "broken")
            seen = self._broken_checkouts.setdefault(jr.job["id"], [])
            again = sum(1 for shard, _, _ in seen if shard == sr.sid) < BROKEN_CHECKOUT_REQUEUES
            seen.append((sr.sid, sr.wname, cid))
            self.events.event("checkout_broken", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid,
                              attempt=sr.att_n, checkout=cid, reason=reason, requeued=again, times=times,
                              **self._workload_fields(sr.spec))
            self.store.create_alert(
                kind="checkout_broken", dedup_key=f"checkout_broken:{sr.wname}:{cid}",
                detail=(f"checkout {cid} on worker {sr.wname} is broken ({reason}) and was removed; shard "
                        f"{jr.job['id']}/{sr.sid} "
                        + ("runs again in another" if again else
                           f"failed: {BROKEN_CHECKOUT_REQUEUES} runs again found a broken checkout")))
            jr.build_updates.extend(self._outputs_lost(jr.job, sr.wname, "checkout broken", st.now))
            if (len({c for _, w, c in seen if w == sr.wname}) >= BROKEN_CHECKOUTS_PER_HOST
                    and sr.wname not in jr.job["tree_unusable"]):
                jr.job["tree_unusable"] = [*jr.job["tree_unusable"], sr.wname]
                jr.tree_unusable = jr.job["tree_unusable"]
            if again:
                if sr.spec.get("instance_of"):
                    sr.sh["state"], sr.sh["ended_at"] = "cancelled", st.now
                else:
                    sr.sh["state"] = self._requeue_state(jr.spec_by_id, jr.rows_by_id, sr.sid)
                sr.sh["ready_at"] = st.now
                jr.shard_updates.append({
                    "shard_id": sr.sid, "state": sr.sh["state"], "ready_at": st.now, "attempt_pid": None,
                    "attempt_pgid": None, "attempt_host": None, "attempt_token": None,
                    **({"ended_at": st.now} if sr.sh["state"] == "cancelled" else {}),
                })
                self._live_units.pop(sr.key, None)
                self._lost_since.pop(sr.key, None)
                return

        if rc != 0 and not (cancelled or timed_out or oom_killed) and self._collided(st, jr, sr, rec, times):
            return

        final_sh_state = "cancelled" if cancelled else ("done" if rc == 0 else "failed")
        oom_fail = oom_killed and final_sh_state == "failed" and not timed_out
        reported_rc = MEMORY_KILL_EXIT if oom_fail else rc
        if oom_fail:
            detail = (
                f"worker {sr.wname} cgroup OOM killed {jr.job['id']}/{sr.sid} ({peak_gib:.1f}G, cap {sr.cap_gib:.1f}G)"
                if is_queue_oom else
                f"shard {jr.job['id']}/{sr.sid} on worker {sr.wname} killed by kernel OOM: "
                + self._oom_sizes(rec, peak_gib, sr.cap_gib)
            )
            self.store.create_alert(kind="mem_kill", detail=detail)
        self._record_shard_history(sr.spec, sr.wname, sr.est,
            anon_gib=peak_gib, work_done=rec.get("work_done"), memory_v1=rec.get("memory_v1"),
            mean_gib=rec.get("mean_gib"),
            mean_cores=mean_cores,
            wall_s=wall_s,
            exit_code=MEMORY_KILL_EXIT if oom_killed else rc,
            typ_gib=sr.typical_gib,
            censored=oom_killed,
            host_pressure=host_oom and not own,
            cpu_contended=self._was_contended(sr, rec),
        )
        if "source_ident" in rec and sr.spec.get("kind") == "build":
            self._run_sources[(jr.job["id"], sr.sid)] = rec.get("source_ident")
            self._run_bytes[(jr.job["id"], sr.sid)] = rec.get("output_bytes")
        self._take_result(jr.job, sr.sh, sr.spec, rec, jr.shard_updates, st.now, worker=sr.wname, state=final_sh_state)
        self.events.event(
            "end", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid, attempt=sr.att_n, who=jr.job["who"],
            prio=effective_prio(jr.job),
            state=final_sh_state, exit=reported_rc, wall_s=round(wall_s, 1), cpu_s=round(cpu_s, 1),
            **{k: rec[k] for k in (*CPU_CONTENTION_KEYS, "run_delay_us", *MEM_STALL_KEYS) if type(rec.get(k)) is int},
            cap_cores=rec.get("cap_cores"),
            mean_cores=round(mean_cores, 2), cores=sr.spec["cores"], peak_gib=round(peak_gib, 2),
            mean_gib=rec.get("mean_gib"), peak_at_s=rec.get("peak_at_s"),
            bound_gib=round(sr.bound_gib, 2), cap_gib=round(sr.cap_gib, 2), oom_killed=oom_killed,
            queue_oom=is_queue_oom, **({"alone": alone} if host_oom else {}),
            backend=str((sr.wstate or {}).get("containment") or "remote"), times=times,
            **self._build_completion_fields(
                sr.spec, rec, success=final_sh_state == "done" and rc == 0 and not oom_killed),
            **self._memory_fields(rec),
            **self._perm_denied_fields(rec),
            **self._work_fields(rec),
            **self._workload_fields(sr.spec),
            **({"tree": "host", "snapshot": rec.get("snapshot")} if sr.sh.get("tree") == "host" else {}),
            # A timeout's kill: the timeout it had there (`speed.AttemptTimeout`), both numbers.
            **({"timeout": sr.sh.get("attempt_timeout")} if timed_out else {}),
        )
        if self._doubt_kills.pop(sr.key, None) and final_sh_state == "done":
            self.estimator.outcomes.doubt("passed", sr.key, sr.att_n, sr.wname, st.now, mem_gib=peak_gib,
                                          bound_gib=sr.est.reserved_gib)
        self.estimator.on_end((jr.job["id"], sr.sid), sr.att_n, state=final_sh_state, wall_s=wall_s,
                          mem_mean_gib=rec.get("mean_gib"), mem_peak_gib=peak_gib, cores=mean_cores, now=st.now)
        self._log_series(st.now, jr.job, sr.sh, sr.spec, sr.att_n, rec, worker=sr.wname, rc=reported_rc,
                         state=final_sh_state, wall_s=wall_s, peak_gib=peak_gib)
        sr.sh["state"] = final_sh_state
        sr.sh["exit_code"] = reported_rc
        sr.sh["peak_gib"] = peak_gib
        sr.sh["cpu_s"] = cpu_s
        sr.sh["wall_s"] = wall_s
        sr.sh["ended_at"] = st.now
        jr.shard_updates.append({
            "shard_id": sr.sid,
            "state": final_sh_state,
            "exit_code": reported_rc,
            "peak_gib": peak_gib,
            "cpu_s": cpu_s,
            "wall_s": wall_s,
            "ended_at": st.now,
        })
        self._live_units.pop(sr.key, None)
        self._lost_since.pop(sr.key, None)
        self._preemptions.pop(sr.key, None)
        self._unseen_losses.pop(sr.key, None)

    def _collided(self, st: TickState, jr: _JobRec, sr: _ShardRec, rec: dict[str, Any], times: dict[str, Any]) -> bool:
        """Whether the failed attempt is run again because it collided: Lake was refused a read-only
        file (`perm_denied`) in a `.lake` of its checkout while another shard ran there on the same
        host (in this job, or in another job sharing the checkout). Each Lake build also restores or
        builds what is missing in the packages it depends on, which its declared writes do not say,
        so two at once write one file and the later one fails. The `.lake` counts from now on as
        written by this shard and by every shard that ran beside it (whatever its kind or declared
        writes), so that they exclude each other. A task that is not idempotent is not run again."""
        paths = collided_paths(jr.job["manifest"], rec.get("perm_denied"))
        if not paths or not (sr.spec.get("kind") == "build" or sr.spec.get("idempotent")):
            return False
        sr_host = sr.sh.get("attempt_host")
        sr_scope = self._job_keys(jr.job).scope(sr.spec)
        beside: list[tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None]] = []
        for other in st.jobs:
            same_job = other["id"] == jr.job["id"]
            overlapping = [
                s for s in other["shards"]
                if not (same_job and s["shard_id"] == sr.sid)
                and s.get("attempt_host") == sr_host
                and s.get("started_at") and s["started_at"] < st.now
                and (s["state"] == "running" or (s.get("ended_at") or 0.0) > sr.started_at)
            ]
            if not overlapping:
                continue
            other_specs = jr.spec_by_id if same_job else shard_specs(other)
            other_keys = None if same_job else self._job_keys(other)
            for s in overlapping:
                bspec = other_specs.get(s["shard_id"])
                if not same_job and (bspec is None or other_keys.scope(bspec) != sr_scope):
                    continue
                beside.append((other, s, bspec))
        # One that collided beside this shard and waits to run again has no attempt any more: it noted this one.
        if not (beside or sr.key in self._collisions):
            return False
        n = self._collisions.get(sr.key, 0)
        again = n < COLLISION_REQUEUES
        beside_labels = sorted(
            s["shard_id"] if other["id"] == jr.job["id"] else f"{other['id']}/{s['shard_id']}"
            for other, s, _ in beside
        )[:8]
        self.events.event("write_collision", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid,
                          attempt=sr.att_n, paths=paths, beside=beside_labels,
                          requeued=again, times=times, **self._perm_denied_fields(rec),
                          **self._workload_fields(sr.spec))
        if not again:
            return False
        self._collisions[sr.key] = n + 1
        for other, s, _ in beside:
            self._collisions.setdefault((other["id"], s["shard_id"]), 0)
        for target_job, spec in [(jr.job, sr.spec), *((other, bspec) for other, _, bspec in beside if bspec is not None)]:
            noted = self._collided_writes.setdefault(target_job["id"], {})
            sid = str(spec.get("instance_of") or spec["id"])
            noted[sid] = sorted({*noted.get(sid, []), *paths})
            target_job["collided_writes"] = noted
        self._run_again(st, jr, sr)
        return True

    def _run_again(self, st: TickState, jr: _JobRec, sr: _ShardRec) -> None:
        """Queue the shard of an ended attempt again, without a failure. An instance row ends instead,
        and its build's row on that host goes: the plan asks for it again where it needs it."""
        row = self._build_row(jr.job, sr.sid, None, sr.wname, st.now)
        if row is not None:
            jr.build_updates.append(row)
        if sr.spec.get("instance_of"):
            sr.sh["state"], sr.sh["ended_at"] = "cancelled", st.now
        else:
            sr.sh["state"] = self._requeue_state(jr.spec_by_id, jr.rows_by_id, sr.sid)
        sr.sh["ready_at"] = st.now
        jr.shard_updates.append({
            "shard_id": sr.sid, "state": sr.sh["state"], "ready_at": st.now, "attempt_pid": None,
            "attempt_pgid": None, "attempt_host": None, "attempt_token": None,
            **({"ended_at": st.now} if sr.sh["state"] == "cancelled" else {}),
        })
        self._live_units.pop(sr.key, None)
        self._lost_since.pop(sr.key, None)

    def _may_doubt_again(self, key: tuple[str, str], spec: dict[str, Any]) -> bool:
        return runs_again(spec) and self._doubt_kills.get(key, 0) < self.qcfg.max_attempts

    def _note_doubt_kill(self, st: TickState, key: tuple[str, str], attempt: int, worker: str, est: PlanEstimate,
                         gib: float) -> None:
        """A doubt run was killed past its reservation, having reached `gib`, and runs again."""
        self._doubt_kills[key] = self._doubt_kills.get(key, 0) + 1
        st.doubt_killed.add(key)
        self._tick_again = True  # the next tick plans it
        self.estimator.outcomes.doubt("kill", key, attempt, worker, st.now, mem_gib=gib, bound_gib=est.reserved_gib,
                                      cap_gib=float(est.doubt_cap_gib or 0.0))

    def _doubt_again(self, st: TickState, jr: _JobRec, sr: _ShardRec, rec: dict[str, Any], wall_s: float,
                     peak_gib: float, mean_cores: float, times: dict[str, Any]) -> bool:
        """Whether the attempt killed at its memory cap is run again because that cap was a doubt run's
        (`PlanEstimate.doubted`), below the one the shard has otherwise: the low reservation was the
        queue's guess, so the kill is no failure of the shard. Its run is recorded as killed at its
        own limit, so its command is not young any more and reserves as ever from the next tick on."""
        cap = st.history.mem_cap_gib(sr.spec["key_exact"], sr.spec["key_family"], sr.spec.get("mem_cap_gib"))
        if sr.est.doubt_cap_gib is None or sr.cap_gib >= cap or not self._may_doubt_again(sr.key, sr.spec):
            return False
        again_gib = max(peak_gib, sr.est.cautious_gib or 0.0)
        why = f"doubt:{sr.cap_gib:.1f}:{again_gib:.1f}"
        self.events.event(
            "kill", st.now, reason="doubt_cap", requeued=True, detail=blocked.describe(why)[1], worker=sr.wname,
            job=jr.job["id"], shard=sr.sid, attempt=sr.att_n, who=jr.job["who"], mem_gib=round(peak_gib, 2),
            cap_gib=round(sr.cap_gib, 2), bound_gib=round(sr.bound_gib, 2), cautious_gib=round(again_gib, 2),
            ran_s=round(wall_s, 1), times=times, **self._memory_fields(rec), **self._workload_fields(sr.spec),
        )
        self._record_shard_history(sr.spec, sr.wname, sr.est,
            anon_gib=peak_gib, memory_v1=rec.get("memory_v1"),
            mean_cores=max(mean_cores, float(sr.spec["cores"])),
            wall_s=wall_s,
            exit_code=MEMORY_KILL_EXIT,
            typ_gib=sr.typical_gib,
            censored=True,
        )
        self._note_doubt_kill(st, sr.key, sr.att_n, sr.wname, sr.est, peak_gib)
        self._run_again(st, jr, sr)
        if sr.sh["state"] == "ready":
            sr.sh["blocked_why"] = why
            jr.shard_updates[-1]["blocked_why"] = why
        return True

    def _note_collided_writes(self, jobs: list[dict[str, Any]]) -> None:
        """Give each active job the writes its collisions showed (`collided_writes`); forget the others'."""
        active = {j["id"] for j in jobs}
        self._collided_writes = {k: v for k, v in self._collided_writes.items() if k in active}
        self._collisions = {k: n for k, n in self._collisions.items() if k[0] in active}
        for j in jobs:
            if (noted := self._collided_writes.get(j["id"])) is not None:
                j["collided_writes"] = noted

    def _shard_cancel(self, st: TickState, jr: _JobRec, sr: _ShardRec) -> None:
        """1b. Cancelled while it runs: its unit is killed."""
        self.events.event(
            "cancel", st.now, worker=sr.wname, job=jr.job["id"], shard=sr.sid, attempt=sr.att_n, who=jr.job["who"],
            ran_s=round(st.now - sr.started_at, 1), **self._workload_fields(sr.spec),
        )
        if sr.tok:
            st.next_kills.setdefault(sr.wname, set()).add(sr.tok)
        sr.sh["state"] = "cancelled"
        sr.sh["ended_at"] = st.now
        jr.shard_updates.append({"shard_id": sr.sid, "state": "cancelled", "ended_at": st.now})
        self._live_units.pop(sr.key, None)
        self._lost_since.pop(sr.key, None)
        self._preemptions.pop(sr.key, None)
        self._unseen_losses.pop(sr.key, None)

    def _shard_live(self, st: TickState, jr: _JobRec, sr: _ShardRec) -> None:
        """1c. Its unit is alive: its telemetry, credit and debit; it runs on."""
        self._lost_since.pop(sr.key, None)
        if sr.prev_run_spec:
            st.next_runs.setdefault(sr.wname, {})[sr.tok] = sr.prev_run_spec
        r_pid = sr.u.get("pid")
        r_pgid = sr.u.get("pgid")
        if (r_pid and not sr.sh.get("attempt_pid")) or (r_pgid and not sr.sh.get("attempt_pgid")):
            jr.shard_updates.append({"shard_id": sr.sid, "attempt_pid": r_pid, "attempt_pgid": r_pgid})
        r_mem = float(sr.u.get("mem_gib") or 0.0)
        r_cpu = float(sr.u.get("cpu_s") or 0.0)
        # Older workers report only the CPU of the shard's live processes.
        r_cpu_used = float(sr.u.get("cpu_used_s") if sr.u.get("cpu_used_s") is not None else r_cpu)
        self._add_credit(st.credits, sr.wname, self._credit.observe(
            sr.key, worker=sr.wname, now=st.now, cpu_s=r_cpu_used, **self._standards(st.history, sr.spec),
        ))
        r_ema = float(sr.u.get("ema_cores") if sr.u.get("ema_cores") is not None else sr.est.cores)
        contended = cpu_contended(sr.wstate or {})
        att, ticks, held = self._cpu_ticks.get(sr.key, (sr.att_n, 0, 0))
        if att != sr.att_n:
            ticks = held = 0
        self._cpu_ticks[sr.key] = (sr.att_n, ticks + 1, held + contended)
        if sr.elapsed < self.qcfg.ramp_s:
            counted_cores = sr.est.cores
        elif contended:
            counted_cores = max(r_ema, sr.est.cores)
        else:
            counted_cores = r_ema
        st.job_mem_gib[jr.job["id"]] = st.job_mem_gib.get(jr.job["id"], 0.0) + r_mem
        # Measured only: an older worker without `meas_cores` adds nothing.
        st.add_job_cpu(jr.job["id"], sr.wname, float(sr.u.get("meas_cores") or 0.0))
        if track_idle(self._idle_since, sr.key, r_ema, sr.elapsed, self.qcfg.ramp_s, st.now):
            st.stalled.append({
                "job_id": jr.job["id"], "shard_id": sr.sid, "who": jr.job["who"],
                "team": jr.job.get("team", "default"), "label": str(jr.job.get("label") or ""),
                "idle_since": self._idle_since[sr.key], "mem_gib": round(r_mem, 2),
                "bound_gib": round(sr.bound_gib, 2), "worker": sr.wname,
            })
        overrun = max(1.0, r_ema / max(0.5, float(sr.spec["cores"]))) if sr.elapsed >= self.qcfg.ramp_s else 1.0
        st.accounts.debit(
            team=jr.job.get("team", "default"),
            prio=effective_prio(jr.job),
            who=jr.job["who"],
            shard_s=st.debit_s * overrun,
            now=st.now,
        )
        st.remote_kill_targets[sr.key] = (sr.wname, sr.tok, jr.job, sr.spec)
        st.running_views.append(
            RunningShardView(
                job_id=jr.job["id"],
                shard_id=sr.sid,
                who=jr.job["who"],
                checkout_key=self._job_keys(jr.job).scope(sr.spec),
                team=jr.job.get("team", "default"),
                prio=effective_prio(jr.job),
                **run_files(jr.job, sr.spec, sr.wname),
                pools=dict(sr.spec.get("pools") or {}),
                bound_gib=sr.bound_gib,
                typical_gib=sr.typical_gib,
                mean_gib=sr.mean_gib,
                **_combined_view_fields(sr.est),
                mem_gib=r_mem,
                counted_cores=counted_cores,
                admitted_cores=sr.est.cores,
                over_cores=sr.est.over_cores,
                started_at=sr.started_at,
                expected_s=sr.est.expected_s,
                timeout_s=speed.planning_timeout_s(sr.sh, sr.spec),
                idempotent=bool(sr.spec.get("idempotent")),
                worker=sr.wname,
                key_family=sr.spec.get("key_family") or None,
                **_mapped_fields(
                    sr.est, jr.job["id"],
                    resident=float(sr.u["mapped_v1_gib"]) if sr.u.get("mapped_v1_gib") is not None else 0.0,
                ),
            )
        )
        prev_peak = float(sr.sh.get("peak_gib") or 0.0)
        prev_cpu = float(sr.sh.get("cpu_s") or 0.0)
        if r_mem > prev_peak or r_cpu > prev_cpu + 0.1:
            jr.shard_updates.append({
                "shard_id": sr.sid,
                "peak_gib": round(max(prev_peak, r_mem), 4),
                "cpu_s": round(r_cpu, 3),
            })

    def _shard_starting(self, st: TickState, jr: _JobRec, sr: _ShardRec) -> None:
        """Its worker has not shown its unit yet, within the startup grace: it runs on."""
        if sr.prev_run_spec:
            st.next_runs.setdefault(sr.wname, {})[sr.tok] = sr.prev_run_spec
        st.remote_kill_targets[sr.key] = (sr.wname, sr.tok, jr.job, sr.spec)
        st.running_views.append(
            RunningShardView(
                job_id=jr.job["id"],
                shard_id=sr.sid,
                who=jr.job["who"],
                checkout_key=self._job_keys(jr.job).scope(sr.spec),
                team=jr.job.get("team", "default"),
                prio=effective_prio(jr.job),
                **run_files(jr.job, sr.spec, sr.wname),
                pools=dict(sr.spec.get("pools") or {}),
                bound_gib=sr.bound_gib,
                typical_gib=sr.typical_gib,
                mean_gib=sr.mean_gib,
                **_combined_view_fields(sr.est),
                mem_gib=0.0,
                counted_cores=sr.est.cores,
                over_cores=sr.est.over_cores,
                started_at=sr.started_at,
                expected_s=sr.est.expected_s,
                timeout_s=speed.planning_timeout_s(sr.sh, sr.spec),
                idempotent=bool(sr.spec.get("idempotent")),
                worker=sr.wname,
                key_family=sr.spec.get("key_family") or None,
                **_mapped_fields(sr.est, jr.job["id"], resident=0.0),
            )
        )

    def _late(self, st: TickState, jr: _JobRec, sh: dict[str, Any]) -> None:
        """1d. A run given up as lost reports after all (`_given_up`): its receipt is the shard's,
        however the run again stands (`late` event), if it succeeded (exit 0: our own queued kill of its token
        may have ended it, and a failed run has nothing the copy needs: dropped, the copy untouched). The shard is put back to that attempt and
        reconcile goes on with it as a run that ended: a copy not started never starts, a copy that
        runs is killed (`superseded`: the orphan kill), a copy that ended first keeps its result and
        the receipt is dropped. Its unit alive again, before the copy starts and before its worker
        read the kill, is taken back."""
        key = (jr.job["id"], sh["shard_id"])
        g = self._given_up.get(key)
        if g is None:
            return
        ws = st.worker_states.get(g.worker) or {}
        open_ = sh["state"] in ("pending", "ready") or (sh["state"] == "running" and sh.get("attempt_token") != g.token)
        copy = "running" if sh["state"] == "running" else "ready" if open_ else "ended"
        fields = {"worker": g.worker, "job": jr.job["id"], "shard": sh["shard_id"], "attempt": g.attempt,
                  "after_s": round(st.now - g.t, 1), "copy": copy}
        rec = (ws.get("receipts") or {}).get(g.token)
        if rec is not None:
            del self._given_up[key]
            rc = int(rec.get("exit_code", 1))
            # Only a run that succeeded is taken: our own queued kill of this token (`_shard_lost`) may be what
            # ended it, and a failed run has nothing the running copy needs. The copy goes on untouched.
            why = "copy_ended" if not open_ else f"exit:{rc}" if rc != 0 else None
            self.events.event("late", st.now, kind="receipt", outcome="dropped" if why else "taken",
                              **({"reason": why, "exit": rc} if why else {}), **fields)
            if why:
                return  # the receipt is acked as an orphan's
            if copy == "running":
                self.events.event("kill", st.now, reason="superseded", worker=self._run_host(sh), job=jr.job["id"],
                                  shard=sh["shard_id"], attempt=sh["attempts"], who=jr.job["who"])
            self._restore(sh, g, jr)
        elif g.token in (ws.get("units") or {}) and g.worker in st.online_workers:
            seen = float(ws.get("seen_cmd_t") or 0.0) >= float((st.prev_cmds.get(g.worker) or {}).get("t") or 0.0)
            if copy == "ready" and not seen:
                del self._given_up[key]
                self.events.event("late", st.now, kind="unit", outcome="adopted", **fields)
                st.next_kills.get(g.worker, set()).discard(g.token)
                self._restore(sh, g, jr)
            elif not g.unit_logged:
                g.unit_logged = True
                self.events.event("late", st.now, kind="unit", outcome="killed", **fields)

    def _restore(self, sh: dict[str, Any], g: _GivenUp, jr: _JobRec) -> None:
        """The shard row runs the given-up attempt again, in memory and as this tick's update."""
        back = {"state": "running", "attempts": g.attempt, "started_at": g.started_at, "attempt_token": g.token,
                "attempt_host": g.host}
        sh.update(back)
        jr.shard_updates.append({"shard_id": sh["shard_id"], **back})
        self._pending_remote_kills.pop((jr.job["id"], sh["shard_id"]), None)

    def _shard_lost(self, st: TickState, jr: _JobRec, sr: _ShardRec) -> None:
        """Its unit is gone without a receipt (`LOST_UNSEEN_S`), or its worker is stale
        (`LOST_STALE_S`): after that grace it is lost (run again or failed); within it, it runs on.
        A run an online worker lost sight of did not fail: it uses up no attempt, but the shard
        fails at its `LOST_UNSEEN_MAX`th such loss, without an exit code."""
        lost_t = self._lost_since.setdefault(sr.key, st.now)
        if st.now - lost_t >= (LOST_UNSEEN_S if sr.w_online else LOST_STALE_S):
            unseen = self._unseen_losses.get(sr.key, 0) + (1 if sr.w_online else 0)
            self._unseen_losses[sr.key] = unseen
            again = bool(sr.spec.get("idempotent"))
            why = f"lost:{unseen}" if again and sr.w_online and unseen >= LOST_UNSEEN_MAX else None
            retry = again and why is None and (sr.w_online or sr.att_n - unseen < self.qcfg.max_attempts)
            self.events.event(
                "lost", st.now, worker=sr.wname, reason="worker_stale" if not sr.w_online else "unit_gone",
                job=jr.job["id"], shard=sr.sid, attempt=sr.att_n, who=jr.job["who"],
                ran_s=round(sr.elapsed, 1), retry=retry, **self._workload_fields(sr.spec),
            )
            if sr.tok:
                st.next_kills.setdefault(sr.wname, set()).add(sr.tok)
            if retry:
                sr.sh["state"] = self._requeue_state(jr.spec_by_id, jr.rows_by_id, sr.sid)
                sr.sh["ready_at"] = st.now
                jr.shard_updates.append({
                    "shard_id": sr.sid,
                    "state": sr.sh["state"],
                    "ready_at": st.now,
                    "attempt_pid": None,
                    "attempt_pgid": None,
                    "attempt_host": None,
                    "attempt_token": None,
                })
                if sr.w_online and sr.tok:
                    self._pending_remote_kills[sr.key] = (sr.wname, sr.tok)
                if sr.tok:
                    self._given_up[sr.key] = _GivenUp(sr.wname, sr.tok, sr.att_n, sr.started_at,
                                                      str(sr.sh.get("attempt_host") or ""), st.now)
            else:
                ended = {"state": "failed", "exit_code": 137, "ended_at": st.now}
                if why is not None:
                    ended.update(exit_code=None, blocked_why=why)
                sr.sh.update(ended)
                jr.shard_updates.append({"shard_id": sr.sid, **ended})
                self._preemptions.pop(sr.key, None)
                self._unseen_losses.pop(sr.key, None)
            self._live_units.pop(sr.key, None)
            self._lost_since.pop(sr.key, None)
        else:
            # Keep write/pool locks held during the grace
            if sr.prev_run_spec and sr.w_online:
                st.next_runs.setdefault(sr.wname, {})[sr.tok] = sr.prev_run_spec
            # A fresh pressure signal may still preempt this attempt during grace.
            st.remote_kill_targets[sr.key] = (sr.wname, sr.tok, jr.job, sr.spec)
            st.running_views.append(
                RunningShardView(
                    job_id=jr.job["id"],
                    shard_id=sr.sid,
                    who=jr.job["who"],
                    checkout_key=self._job_keys(jr.job).scope(sr.spec),
                    team=jr.job.get("team", "default"),
                    prio=effective_prio(jr.job),
                    **run_files(jr.job, sr.spec, sr.wname),
                    pools=dict(sr.spec.get("pools") or {}),
                    bound_gib=sr.bound_gib,
                    typical_gib=sr.typical_gib,
                    mean_gib=sr.mean_gib,
                    **_combined_view_fields(sr.est),
                    mem_gib=float(sr.sh.get("peak_gib") or 0.0),
                    counted_cores=sr.est.cores,
                    started_at=sr.started_at,
                    expected_s=sr.est.expected_s,
                    timeout_s=speed.planning_timeout_s(sr.sh, sr.spec),
                    idempotent=bool(sr.spec.get("idempotent")),
                    worker=sr.wname,
                    key_family=sr.spec.get("key_family") or None,
                    **_mapped_fields(sr.est, jr.job["id"], resident=0.0),
                )
            )

    def _settle_job(self, st: TickState, jr: _JobRec) -> None:
        """What follows of the job's reconciled shards: results applied home, the DAG advanced,
        instances ended, fetches built instead, the build rows, the job's end or its rows' changes
        written, and the trees its workers keep."""
        # A writer's result from another host is applied home (`results`); then the DAG advances.
        jr.shard_updates.extend(self._apply_rows(jr.job, st.now, st.online_workers, unstored={
            u["shard_id"] for u in jr.shard_updates if "result" in u}))
        # Advance DAG & check job terminal state
        advanced = advance_dag(jr.job, st.now)
        jr.shard_updates.extend(advanced)
        if skipped := [u["shard_id"] for u in advanced if u["state"] == "skipped"]:
            self.events.event("skipped", st.now, job=jr.job["id"], who=jr.job["who"], shards=skipped)
        if jr.job["state"] in ("queued", "running"):
            jr.shard_updates.extend(self._end_instances(jr.job, st.now))
        # An instance waiting on a worker the job's tree is unusable on ends; so does a pack
        # waiting on a worker that is gone (its outputs went with it): the fetch waiting for
        # it is built instead (`archive_miss`).
        for sh in jr.job["shards"]:
            if (sh.get("instance_of") and sh["state"] in ("pending", "ready")
                    and (instance_host(sh["shard_id"]) in (jr.job.get("tree_unusable") or ())
                         or (PACK_MARK in sh["shard_id"] and instance_host(sh["shard_id"]) not in st.online_workers))):
                sh["state"], sh["ended_at"] = "cancelled", st.now
                jr.shard_updates.append({"shard_id": sh["shard_id"], "state": "cancelled", "ended_at": st.now})
                if PACK_MARK in sh["shard_id"]:
                    self._tick_again = True  # the fetch that waits for it: the DAG was advanced before
        # The build runs that ended or went back to wait this tick (`build_hosts`).
        ended: dict[str, str] = {}
        for u in jr.shard_updates:
            if "state" in u:
                ended[u["shard_id"]] = u["state"]
        spec_by_id = shard_specs(jr.job)  # with the rows made this tick (instances, `via`)
        for sid, state in list(ended.items()):
            # A fetch that did not fetch (no archive, other sources, its server went away, its
            # pack failed or did not run) is built there instead: never a wait for outputs
            # that will not come.
            spec = spec_by_id.get(sid) or {}
            if spec.get("archive") != "fetch" or state not in ("failed", "skipped"):
                continue
            host = instance_host(sid)
            if host not in st.online_workers:
                continue
            sh = next(x for x in jr.job["shards"] if x["shard_id"] == sid)
            self.events.event("archive_miss", st.now, job=jr.job["id"], who=jr.job["who"], shard=sid,
                              host=host, exit=sh.get("exit_code"), state=state,
                              reason=self._archive_miss_reason(jr.job, spec, sh, state))
            ready_at = st.now if sh.get("ready_at") is None else sh["ready_at"]  # as old as before (`_ask_builds`)
            sh.update(state="ready", ready_at=ready_at, ended_at=None, archive_source=None)
            jr.shard_updates.append({"shard_id": sid, "state": "ready", "ready_at": ready_at, "ended_at": None,
                                  "archive_source": None})
            row = self._build_row(jr.job, sid, "pending", host, st.now, via=None)
            if row is not None:
                jr.build_updates.append(row)
            ended[sid] = "ready"
        spec_by_id = shard_specs(jr.job)
        for sid, state in ended.items():
            spec = spec_by_id.get(sid) or {}
            if spec.get("kind") != "build" or state == "running":
                continue
            if spec.get("instance_of"):
                host = instance_host(sid)
            elif sid in jr.run_hosts:
                host = jr.run_hosts[sid]
            else:
                continue
            lost_host = host not in st.online_workers
            if state == "done" and not lost_host:
                # Its outputs' sources (archive transfer): what its run reported, else unknown.
                row = self._build_row(jr.job, sid, "done", host, st.now,
                                      source=self._run_sources.pop((jr.job["id"], sid), None),
                                      out_bytes=self._run_bytes.pop((jr.job["id"], sid), None))
            elif state == "failed" and not lost_host:
                row = self._build_row(jr.job, sid, "failed", host, st.now)
            elif state in ("ready", "pending") and spec_by_id.get(sid, {}).get("instance_of") and not lost_host:
                row = self._build_row(jr.job, sid, "pending", host, st.now)  # an instance waits to run again
            else:
                row = self._build_row(jr.job, sid, None, host, st.now)
            if row is not None:
                jr.build_updates.append(row)
        build_ids = {sid for sid, spec in spec_by_id.items()
                     if spec.get("kind") == "build" and not spec.get("instance_of")}
        newly_done = {u["shard_id"] for u in jr.shard_updates if u.get("state") == "done"} & build_ids
        build_rows = [sh for sh in jr.job["shards"] if sh["shard_id"] in build_ids]
        if newly_done and build_rows and all(sh.get("state") == "done" and sh.get("started_at") is not None
                                            and sh.get("ended_at") is not None for sh in build_rows):
            hosts = {self._run_host(sh) for sh in build_rows}
            starts = [float(sh["started_at"]) for sh in build_rows]
            ends = [float(sh["ended_at"]) for sh in build_rows]
            single_host = len(hosts) == 1
            self.events.event("build_closure", st.now, job=jr.job["id"],
                              host=next(iter(hosts)) if single_host else None,
                              single_host=single_host, build_shards=len(build_rows),
                              elapsed_s=round(max(ends) - min(starts), 3),
                              shard_wall_s=round(sum(float(sh.get("wall_s") or 0.0) for sh in build_rows), 3))
        term = job_terminal_state(jr.job)
        if term:
            jr.job["state"] = term
            jr.job["ended_at"] = st.now
            if jr.job.get("approval") == "pending":
                jr.job["approval"] = "lapsed"
            self.store.update_job_state(
                job_id=jr.job["id"], state=term, ended_at=st.now, shards=jr.shard_updates, build_hosts=jr.build_updates,
                tree_unusable=jr.tree_unusable,
            )
            # The shard that ended last, an apply of its results included (not a build run again elsewhere).
            last = max((sh for sh in jr.job["shards"] if not sh.get("instance_of") or APPLY_MARK in sh["shard_id"]),
                       key=lambda sh: float(sh.get("ended_at") or 0.0), default={})
            self.events.event("job_end", st.now, job=jr.job["id"], who=jr.job["who"], state=term,
                              last=last.get("shard_id"), created_at=jr.job.get("created_at"))
            self._forget_build_fail_mailed(str(jr.job["id"]))
            if jr.job["manifest"].get("pin") and str(jr.job["id"]) in self._pin_mailed_ids():
                self._pin_mailed_ids().discard(str(jr.job["id"]))
                self._save_pin_mailed()
            self._notify_job_terminal(jr.job, term)
        elif jr.shard_updates or jr.build_updates or jr.tree_unusable is not None:
            self.store.update_job_state(job_id=jr.job["id"], shards=jr.shard_updates, build_hosts=jr.build_updates,
                                        tree_unusable=jr.tree_unusable)
            self._notify_early_build_failure(jr.job, build_ids)
        if not term:  # a worker keeps the tree of a job while it has its outputs or runs a shard in it
            for host in {r["host"] for r in jr.job.get("build_hosts") or []} | {
                    self._run_host(sh) for sh in jr.job["shards"] if sh["state"] == "running" and sh.get("tree") == "host"}:
                if host in st.tree_jobs:
                    st.tree_jobs[host].add(jr.job["id"])

    def _was_alone(self, st: TickState, key: tuple[str, str]) -> bool:
        """Whether the shard `key`, ended by its host's memory, was the only one of the queue there:
        when this tick began it ran on its worker and no other did (one whose end arrives in the
        same tick, or that was evicted and is not gone yet, counts as running). False when its row
        did not say where it ran."""
        worker = st.ran_on.get(key)
        return worker is not None and not any(w == worker for k, w in st.ran_on.items() if k != key)

    def _own_size(self, worker: str, gib: float, now: float) -> bool:
        """Whether a shard that `worker`'s memory ended at `gib` while it ran alone there was ended by
        what it needs itself: it had reached most of the room the worker has had lately. Below that,
        what is outside the queue took the memory (agents, builds by hand), which says nothing of the
        shard's command: the kill counts as pressure, as when no room of the worker is known yet."""
        rooms = [r for t, r in self._rooms.get(worker, []) if t > now - ROOM_WINDOW_S]
        return bool(rooms) and gib >= OWN_SIZE_SHARE * max(rooms)

    def _note_reached(self, key: tuple[str, str], spec: dict[str, Any], gib: float) -> None:
        k = size_key(*key, spec)
        self._reached[k] = max(self._reached.get(k, 0.0), gib)

    def _most_room(self, worker: str, room_gib: float, now: float) -> float:
        """The most room `worker` has had within `ROOM_WINDOW_S` with nothing of the queue running,
        given what it has now: what runs outside the queue takes and returns memory, so one tick's
        room does not say what the machine can hold."""
        seen = [(t, r) for t, r in self._rooms.get(worker, []) if t > now - ROOM_WINDOW_S and r > room_gib]
        self._rooms[worker] = [*seen, (now, room_gib)]
        return self._rooms[worker][0][1]

    def _memory_pressure(self, st: TickState) -> None:
        # 2. Memory pressure response (strictly scoped to each pressured worker;
        # at most one eviction per fresh worker state snapshot and never while a kill is in flight)
        for wname, wstate in sorted(st.online_workers.items()):
            w_reason = wstate.get("pressure_reason")
            w_updated_at = float(wstate.get("_updated_at") or 0.0)
            w_running = [r for r in st.running_views if r.worker == wname]
            if (
                not w_reason
                or not w_running
                or st.next_kills.get(wname)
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
            st.worker_preempted.add(wname)
            vkey = (victim["job_id"], victim["shard_id"])
            rtarget = st.remote_kill_targets.get(vkey)
            vspec = {}
            vjob = {}
            vtok = ""
            if rtarget:
                _, vtok, vjob, vspec = rtarget
                if vtok:
                    st.next_kills.setdefault(wname, set()).add(vtok)
                    if wname in st.next_runs:
                        st.next_runs[wname].pop(vtok, None)
            ran_s = max(1.0, st.now - float(victim["started_at"]))
            alone = self._was_alone(st, vkey)
            vest = self._start_est.get(vkey)
            outgrew = vest is not None and vest[1].outgrew_doubt(float(victim["mem_gib"]))
            if vspec:
                self._note_reached(vkey, vspec, float(victim["mem_gib"]))
                self._record_shard_history(vspec, wname, None if vest is None else vest[1],
                    anon_gib=float(victim["mem_gib"]),
                    mean_cores=float(vspec.get("cores", 1.0)),
                    wall_s=ran_s,
                    exit_code=MEMORY_KILL_EXIT,
                    typ_gib=victim["typical_gib"],
                    censored=True,
                    host_pressure=not (outgrew or (alone and self._own_size(wname, float(victim["mem_gib"]), st.now))),
                )
            doubt_again = outgrew and self._may_doubt_again(vkey, vspec)
            can_requeue = doubt_again or (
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
                if doubt_again:
                    assert vest is not None
                    self._note_doubt_kill(st, vkey, vest[0], wname, vest[1], float(victim["mem_gib"]))
                else:
                    self._preemptions[vkey] = self._preemptions.get(vkey, 0) + 1
                st.preempted_keys.add(vkey)
                if vtok:
                    self._pending_remote_kills[vkey] = (wname, vtok)
                self.events.event(
                    "preempt", st.now, worker=wname, reason=w_reason, requeued=True,
                    job=victim["job_id"], shard=victim["shard_id"], who=vjob.get("who"),
                    prio=victim["prio"], mem_gib=round(victim["mem_gib"], 2),
                    bound_gib=round(victim["bound_gib"], 2), alone=alone, ran_s=round(ran_s, 1),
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
                    "kill", st.now, worker=wname, reason=w_reason, job=victim["job_id"], shard=victim["shard_id"],
                    mem_gib=round(victim["mem_gib"], 2), bound_gib=round(victim["bound_gib"], 2), alone=alone,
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
                        "ended_at": st.now,
                    }],
                )
                self._preemptions.pop(vkey, None)
                self._unseen_losses.pop(vkey, None)
                st.running_views = [r for r in st.running_views if (r.job_id, r.shard_id) != vkey]
            self._live_units.pop(vkey, None)
            self._lost_since.pop(vkey, None)

    def _refuses_start(self, st: TickState, job: dict[str, Any], cand: CandidateShard,
                       refused: dict[tuple[str, str], tuple[str, dict[str, str | None]]]) -> bool:
        """Whether the planned start of `cand` is refused: outputs of a build it needs are not on its
        host now (`builds_not_there`), whatever the plan took them for. It would run in whatever the
        checkout there holds, and its result would mean nothing. It waits on (`host-build`), and the
        next tick plans it again. `refused` collects this tick's; one is logged (`start_refused`)
        when it differs from the last tick's of that shard."""
        host = str(cand.worker)
        missing = builds_not_there(job, cand.spec, host)
        if not missing:
            return False
        key = (cand.job_id, cand.shard_id)
        refused[key] = (host, missing)
        st.plan_res.blocked_reasons[key] = "host-build"
        if self._refused_starts.get(key) != refused[key]:
            self.events.event("start_refused", st.now, job=job["id"], who=job["who"], shard=cand.shard_id,
                              host=host, builds=missing)
        return True

    def _start_planned(self, st: TickState, jobs_by_id: dict[str, dict[str, Any]]) -> None:
        """Start what the plan admits, but the starts refused (`_refuses_start`)."""
        # Every start passes here. The plan's `starts` become those not refused: the rest of
        # the tick (withdrawals, waits, counts) sees a refused one as waiting.
        planned, st.plan_res.starts = st.plan_res.starts, []
        refused: dict[tuple[str, str], tuple[str, dict[str, str | None]]] = {}
        for cand in planned:
            j = jobs_by_id[cand.job_id]
            if self._refuses_start(st, j, cand, refused):
                continue
            st.plan_res.starts.append(cand)
            attempt_n = int(next(s for s in j["shards"] if s["shard_id"] == cand.shard_id)["attempts"]) + 1
            key = (j["id"], cand.shard_id)
            machine = str(cand.worker)
            predicted, default = self.estimator.on_start(st.history, cand, key, st.now)
            spec_run = self._dispatch_remote_shard(
                j, cand, cand.bound_gib, machine, st.online_workers[machine], st.now, predicted, default)
            st.next_runs.setdefault(machine, {})[spec_run["token"]] = spec_run
            if cand.tree == "host" and machine in st.tree_jobs:
                st.tree_jobs[machine].add(j["id"])
            self.estimator.started(key, attempt_n, machine, predicted)
            if cand.est is not None and cand.est.doubt_cap_gib is not None:
                self.estimator.outcomes.doubt("start", key, attempt_n, machine, st.now, bound_gib=cand.est.reserved_gib,
                                              cap_gib=spec_run["cap_gib"], cautious_gib=float(cand.est.cautious_gib or 0.0))
            st.accounts.aged_dispatches += 1
            st.started_n += 1
        self._refused_starts = refused

    def _pressure_reserves(self, st: TickState) -> dict[str, float]:
        """Per-worker reserves. _load_workers already dropped stale heartbeats."""
        reserves: dict[str, float] = {}
        for reporter, group in self.qcfg.pressure_groups.items():
            report = st.online_workers.get(reporter, {})
            compressor, swap = report.get("compressor_gib"), report.get("swap_used_gib")
            if not all(type(x) in (float, int) and 0 <= x < math.inf for x in (compressor, swap)):
                self._pressured.discard(reporter)
                continue
            if compressor >= group.compressor_gib or swap >= group.swap_used_gib:
                self._pressured.add(reporter)
            elif compressor < 0.8 * group.compressor_gib and swap < 0.8 * group.swap_used_gib:
                self._pressured.discard(reporter)
            for worker, reserve in group.reserves_gib.items():
                reserves[worker] = reserve if reporter in self._pressured else 0.0
                st.pressure[worker] = {"reporter": reporter, "compressor_gib": compressor,
                                       "swap_used_gib": swap, "reserve_gib": reserves[worker]}
        return reserves

    def _worker_views(self, st: TickState) -> list[WorkerView]:
        """The online workers as the plan sees them; their capabilities also in `st.worker_caps`."""
        # Each online worker's capabilities: what it found by the current probes (else none yet).
        st.worker_caps = {w: caps.host_set(st.get("capabilities"), self._probes) for w, st in st.online_workers.items()}
        worker_views: list[WorkerView] = []
        reserves = self._pressure_reserves(st)
        if self._rooms_since is None:
            self._rooms_since = st.now
        for wname, wstate in sorted(st.online_workers.items()):
            w_running = [r for r in st.running_views if r.worker == wname]
            w_bp = wstate.get("backpressure") or ("preempted" if wname in st.worker_preempted else None)
            w_ms = wstate.get("max_starts_per_tick")
            w_room = float(wstate.get("avail_room_gib") or 0.0)
            reserve = reserves.get(wname, 0.0)
            if wname in st.pressure:
                st.pressure[wname]["effective_room_gib"] = w_room - reserve
            worker_views.append(
                WorkerView(
                    name=wname,
                    allow_exclusive=bool(wstate.get("exclusive")),
                    checkouts=bool((wstate.get("checkouts") or {}).get("url")),
                    cpu_budget=float(wstate.get("cpu_budget") or 1.0),
                    shard_cpu_cap_factor=float(wstate.get("shard_cpu_cap_factor") or 0.0),
                    cpu_used=host_cpu_used(w_running),
                    avail_room_gib=w_room,
                    pressure_reserve_gib=reserve,
                    max_room_gib=self._most_room(wname, w_room + sum(r.mem_gib for r in w_running), st.now),
                    running=w_running,
                    backpressure=w_bp,
                    max_starts=int(w_ms) if w_ms is not None else self.qcfg.start_limit(),
                    capabilities=st.worker_caps[wname],
                    only=frozenset(wstate.get("only") or ()),
                    mem_capped=wstate.get("containment") == CgroupV2Backend.name,
                )
            )
        return worker_views

    def _plan_and_start(self, st: TickState) -> None:
        """3. The plan over the online workers, and the starts it admits."""
        with self.events.timed(self._fn_ms.setdefault("events", [0.0, 0.0, 0])):
            self._plan_and_start_timed(st)

    def _plan_and_start_timed(self, st: TickState) -> None:
        """`_plan_and_start`; its parts are timed for the tick event (`_fn_ms`)."""
        # 3. Run the pure 4-stage planner across the online workers and launch admitted shards
        fn_ms = self._fn_ms
        _timed(fn_ms, "probes", self._publish_probes)
        worker_views = _timed(fn_ms, "worker_views", self._worker_views, st)
        st.active_jobs = _timed(fn_ms, "read_jobs", self.store.tick_jobs, queue_name=self.queue_name, limit=TICK_JOBS)
        self._note_collided_writes(st.active_jobs)
        self._note_held(st.active_jobs, st.worker_states)
        active = {j["id"] for j in st.active_jobs}
        self._reached = {k: gib for k, gib in self._reached.items() if k[0] in active}
        self._doubt_kills = {k: n for k, n in self._doubt_kills.items() if k[0] in active}
        same_key_held = _timed(fn_ms, "shared_builds", self._shared_builds, st.active_jobs, st.online_workers, st.now)
        st.plan_jobs = st.active_jobs
        withheld = set(self._pending_remote_kills) | st.doubt_killed | same_key_held
        if withheld:
            st.plan_jobs = []
            for j in st.active_jobs:
                if any((j["id"], s["shard_id"]) in withheld for s in j["shards"]):
                    j_copy = dict(j)
                    j_copy["shards"] = [s for s in j["shards"] if (j["id"], s["shard_id"]) not in withheld]
                    st.plan_jobs.append(j_copy)
                else:
                    st.plan_jobs.append(j)
            st.preempted_keys.update(self._pending_remote_kills.keys(), st.doubt_killed)
        # The tick plans on one source per predictor (`Estimator.prepare`).
        st.est_stats = {}
        plan_attempts = {(j["id"], s["shard_id"]): int(s["attempts"]) + 1 for j in st.plan_jobs for s in j["shards"]}
        _timed(fn_ms, "estimator", self.estimator.prepare, st.history, st.now, plan_attempts, st.est_stats)

        # A running build's predicted remaining time, as the running shard that builds it counts it.
        remaining = {(r.job_id, r.shard_id): r.remaining_s(st.now) for r in st.running_views}
        st.plan_res = plan(
            jobs=st.plan_jobs,
            running=st.running_views,
            accounts=st.accounts,
            history=st.history,
            cfg=self.qcfg,
            now=st.now,
            hold_allow=st.hold_allow if not st.drain else set(),
            workers=worker_views,
            estimate=self.estimator.estimate,
            fetch_from=_timed(fn_ms, "fetch_sources", self._fetch_from, st.plan_jobs, remaining, st.online_workers),
            reached=self._reached,
            hosts_away=any(w not in st.online_workers and st.now - float(ws.get("_updated_at") or 0.0) <= ROOM_WINDOW_S
                           for w, ws in st.worker_states.items()),
            rooms_watched=st.now - self._rooms_since >= ROOM_WINDOW_S,
            last_hold=self._aged_hold,
            planned=self._planned,
            last_placed=self._last_placed,
            fn_ms=fn_ms,
            # Read from the store only when a job is pinned.
            pin_told=self._pin_mailed_ids() if any((j["manifest"] or {}).get("pin") for j in st.plan_jobs) else (),
        )
        self._aged_hold = st.plan_res.aged_hold
        self._last_placed = st.plan_res.waiting_on
        _timed(fn_ms, "rolls_left", self.estimator.roll_left, st.plan_res.left)
        st.est_stats["ms"] = round(st.est_stats["ms"], 1)
        for cut in self.estimator.take_clamped():
            self.events.event("est_clamped", st.now, **cut)
        if st.est_stats["ms"] > EST_ALERT_MS:
            self.store.create_alert(
                kind="est_slow", dedup_key=f"est_slow:{self.queue_name}",
                detail=(f"queue {self.queue_name}: the model's estimates took {st.est_stats['ms']:.0f} ms in one tick "
                        f"({st.est_stats['rolls']} rolls)"))


        jobs_by_id = {j["id"]: j for j in st.active_jobs}
        st.started_n = 0
        if not st.drain:
            _timed(fn_ms, "starts", self._start_planned, st, jobs_by_id)
            _timed(fn_ms, "asks", self._ask_builds, jobs_by_id, st.plan_res.host_builds, st.now, st.plan_res.fetch,
                   st.plan_res.wanted_since, st.plan_res.asked_by)
            _timed(fn_ms, "withdrawals", self._withdraw_builds, jobs_by_id, st.plan_res.wanted,
                   {(c.job_id, c.shard_id) for c in st.plan_res.starts}, st.now, st.plan_res.wanted_since)
        _timed(fn_ms, "failures", self._fail_unbuildable, jobs_by_id, st.plan_res.build_failed, st.now)
        _timed(fn_ms, "failures", self._fail_too_large, jobs_by_id, st.plan_res, st.now)
        self._note_pin_waits(jobs_by_id, st.plan_res.pin_waits, st.now)

    def _publish_commands(self, st: TickState) -> None:
        """Each worker's command, published when it changed."""
        archives_in_use = self._archives_in_use(st.plan_jobs)
        limit_acks = self._worker_limits_restored(st.worker_states, st.now)
        service_acks = self._worker_services_restarted(st.worker_states)
        self._sync_worker_events(st.online_workers)
        # Publish declarative `worker:<name>:cmd` only when changed (avoids idle DB/SSE churn)
        all_cmd_workers = (set(st.worker_states.keys()) | set(st.prev_cmds.keys()) | set(st.next_runs.keys())
                           | set(st.next_kills.keys()) | set(st.next_acks.keys()))
        for wname in sorted(all_cmd_workers):
            new_run = st.next_runs.get(wname, {})
            new_kill = sorted(st.next_kills.get(wname, set()))
            new_ack = sorted(st.next_acks.get(wname, set()))
            new_limit_ack = limit_acks.get(wname, [])
            new_service_ack = service_acks.get(wname, [])
            # A worker releases the checkouts of jobs not listed (and not running there).
            new_trees = sorted(st.tree_jobs[wname]) if wname in st.tree_jobs else None
            pcmd = st.prev_cmds.get(wname) or {}
            if (
                (pcmd.get("run") or {}) != new_run
                or sorted(pcmd.get("kill") or []) != new_kill
                or sorted(pcmd.get("ack_receipts") or []) != new_ack
                or sorted(pcmd.get("ack_limits") or []) != new_limit_ack
                or sorted(pcmd.get("ack_services") or []) != new_service_ack
                or pcmd.get("tree_jobs") != new_trees
                or (pcmd.get("capabilities") or {}) != self._probes
                or pcmd.get("archives_in_use") != archives_in_use
            ):
                new_cmd: dict[str, Any] = {
                    "t": st.now,
                    "dispatcher_host": host_name(),
                    "run": new_run,
                    "kill": new_kill,
                    "ack_receipts": new_ack,
                    "ack_limits": new_limit_ack,
                    "ack_services": new_service_ack,
                    # The probes of the capabilities, which the worker runs (`capabilities.py`).
                    "capabilities": dict(self._probes),
                    "archives_in_use": archives_in_use,
                }
                if new_trees is not None:
                    new_cmd["tree_jobs"] = new_trees
                if by_job := self._job_writes(st, new_run, pcmd.get("job_writes") or {}):
                    new_cmd["job_writes"] = by_job
                self._set_worker_cmd(wname, new_cmd)
                at = now_ts()
                for tok in new_run:
                    self._published_at.setdefault(tok, at)
        live = {tok for runs in st.next_runs.values() for tok in runs}
        self._published_at = {tok: at for tok, at in self._published_at.items() if tok in live}

    @staticmethod
    def _job_writes(st: TickState, runs: dict[str, dict[str, Any]],
                    before: dict[str, dict[str, list[str]]]) -> dict[str, dict[str, list[str]]]:
        """`job_writes` of each job with a run in `runs` that goes without them, by job id: as the
        last command had them (`before`), else from the job."""
        ids = {str(r["job_id"]) for r in runs.values()
               if isinstance(r.get("writes_back"), dict) and "job_paths" not in r["writes_back"]}
        jobs = {j["id"]: j for j in st.active_jobs if j["id"] in ids and j["id"] not in before}
        return {i: before[i] if i in before else job_writes(jobs[i]) for i in sorted(ids) if i in before or i in jobs}

    def _summaries(self, st: TickState, started_ns: int, ends: dict[str, int]) -> dict[str, Any]:
        """Admission control, the tick's event and summary, the waits, the accounts."""
        waits: dict[str, int] = {}
        for why in st.plan_res.blocked_reasons.values():
            waits[why] = waits.get(why, 0) + 1

        busy = self._admission(
            st.active_jobs, st.history, set() if st.drain else {(c.job_id, c.shard_id) for c in st.plan_res.starts},
            st.now, len(st.plan_res.blocked_reasons))

        # Each host for the dashboard: its measured CPU (`cpu_meas`, the sum of its shards' in
        # `job_cpu_by_host`) beside the scheduler's counted cores (`cpu_used`), and whether an
        # exclusive shard holds it or it drains for a waiting one.
        started = [] if st.drain else st.plan_res.starts

        def host_cpu_meas(host: str) -> float:
            return round(sum((by_host.get(host, 0.0) for by_host in st.job_cpu_by_host.values()), 0.0), 2)

        def holds_exclusive(running: list[RunningShardView], starts: list[CandidateShard]) -> bool:
            return any(r.pools.get("exclusive", 0) > 0 for r in running) or any(
                (c.spec.get("pools") or {}).get("exclusive", 0) > 0 for c in starts)

        workers_summary: dict[str, dict[str, Any]] = {}
        for wname, wstate in sorted(st.online_workers.items()):
            w_running = [r for r in st.running_views if r.worker == wname]
            w_starts = [c for c in started if c.worker == wname]
            workers_summary[wname] = {
                "running": len(w_running) + len(w_starts),
                "cpu_meas": host_cpu_meas(wname),
                "cpu_used": round(sum(r.counted_cores for r in w_running), 2),
                "cpu_admitted": round(sum(r.admitted_cores or r.counted_cores for r in w_running), 2),
                "cpu_budget": round(float(wstate.get("cpu_budget") or 0.0), 2),
                **({"shard_cpu_cap_factor": f} if (f := wstate.get("shard_cpu_cap_factor")) else {}),
                "mem_avail_gib": wstate.get("mem_avail_gib"),
                "avail_room_gib": wstate.get("avail_room_gib"),
                **({"pressure": st.pressure[wname]} if wname in st.pressure else {}),
                "queue_working_set_v1_gib": wstate.get("queue_working_set_v1_gib"),
                "queue_priv_gib": wstate.get("queue_priv_gib"),
                "mapped_v1_by_tree": wstate.get("mapped_v1_by_tree"),
                "containment": wstate.get("containment"),
                "backpressure": wstate.get("backpressure"),
                "refault_mib_s": wstate.get("refault_mib_s"),
                "scan_mib_s": wstate.get("scan_mib_s"),
                "mem_psi": wstate.get("mem_psi"),
                # Its machine's services, by name (the worker measures them outside its shards).
                "services_mem_gib": wstate.get("services_mem_gib"),
                "mem_model": mem_model_summary(w_running, self.qcfg, now=st.now),
                "exclusive": holds_exclusive(w_running, w_starts),
                "draining": wname in st.plan_res.draining,
                "capabilities": (None if self._probes and (wstate.get("capabilities") or {}).get("probes") != self._probes
                                 else sorted(st.worker_caps[wname])),
            }
            # Its host's CPU as the worker measured it (`WORKER_CPU_FIELDS`); absent what a worker of
            # an earlier version does not report.
            for key, wkey in WORKER_CPU_FIELDS:
                if wstate.get(wkey) is not None:
                    workers_summary[wname][key] = wstate[wkey]

        tick_ev: dict[str, Any] = {
            "running": len(st.running_views),
            "started": st.started_n,
            "waiting": len(st.plan_res.blocked_reasons),
            "waits": waits,
            "aged_hold": list(st.plan_res.aged_hold_for) if st.plan_res.aged_hold_for else None,
            "shadow_s": st.plan_res.shadow_s,
            "hold": st.hold_allow is not None,
            "drain": st.drain,
            "waiting_core_h": busy["waiting_core_h"],
            "waiting_shards": busy["waiting_shards"],
            "busy": busy["active"],
            "est": st.est_stats,
        }
        if st.plan_res.aged_hold is not None:
            tick_ev["aged_hold_on"] = {"host": st.plan_res.aged_hold.host,
                                       "promised_at": round(st.plan_res.aged_hold.promised_at, 1)}
        if st.plan_res.aged_hold_end is not None:
            tick_ev["aged_hold_end"] = st.plan_res.aged_hold_end
        if st.plan_res.aged_hold_moved is not None:
            tick_ev["aged_hold_moved"] = st.plan_res.aged_hold_moved
        if st.plan_res.placed_touched:
            tick_ev["placed_touched"], tick_ev["placed_started"] = st.plan_res.placed_touched, len(st.plan_res.starts)
            tick_ev["placed_left"], tick_ev["ready_missing"] = len(st.plan_res.left), st.plan_res.ready_missing
            tick_ev["placed_unknown"] = st.plan_res.placed_unknown
        if st.plan_res.mem_waits:
            tick_ev["mem_waits"] = st.plan_res.mem_waits
        if st.plan_res.replans_other:
            tick_ev["replans"] = st.plan_res.replans_other
        if workers_summary:
            tick_ev["workers"] = workers_summary
        closed = self._delivered.add(st.now, {w: (r, u) for w, (r, u) in st.credits.items()}, len(st.running_views))
        if closed is not None:
            self.events.event("window", st.now, **closed)
        delivered = self._delivered.trailing(st.now)
        tick_ev["delivered"] = delivered
        self._log_host_waits(st.now, st.plan_res.host_waits)

        # Log each change of a waiting shard's reason (the persisted one is the last tick's), so waits
        # can be attributed afterwards; a shard that starts ends its wait with the `start` event.
        started_keys = set() if st.drain else {(c.job_id, c.shard_id) for c in st.plan_res.starts}
        with self.events.batch():
            self._log_replans(st, started_keys)
            for j in st.active_jobs:
                for sh in j["shards"]:
                    key = (j["id"], sh["shard_id"])
                    new_why = st.plan_res.blocked_reasons.get(key)
                    if (sh["state"] == "ready" and new_why is not None and new_why != sh.get("blocked_why")
                            and key not in st.preempted_keys and key not in started_keys):
                        # The host it is to start on: where it was placed, or the one its row names.
                        host = (st.plan_res.placed.get(key) or {}).get("host") or (
                            instance_host(sh["shard_id"]) if sh.get("instance_of") else None)
                        hosts = st.plan_res.only_hosts.get(key) if new_why.startswith("only:") else None
                        self.events.event("wait", st.now, job=j["id"], shard=sh["shard_id"],
                                          old=sh.get("blocked_why"), new=new_why,
                                          **({"host": host} if host else {}), **({"hosts": hosts} if hosts else {}))

        # Persist blocked_why annotations for `queue list` (keep `"preempted"` on freshly preempted shards)
        blocked_by_job: dict[str, list[dict[str, Any]]] = {}
        for (jid, sid), why in st.plan_res.blocked_reasons.items():
            if (jid, sid) in st.preempted_keys:
                continue
            blocked_by_job.setdefault(jid, []).append({"shard_id": sid, "blocked_why": why})
        for jid, upd in blocked_by_job.items():
            self.store.update_job_state(job_id=jid, shards=upd)

        self.store.set_queue_meta(self.queue_name, "accounts", st.accounts.to_dict())
        self._debited_at = st.now
        tick_summary: dict[str, Any] = {
            "t": st.now,
            "running_shards": len(st.running_views) + st.started_n,
            "started": st.started_n,
            "hold": bool(st.hold_allow is not None),
            "job_cpu_by_host": {j: {h: round(c, 3) for h, c in by_host.items()}
                                for j, by_host in st.job_cpu_by_host.items()},
            "stalled": st.stalled,
            "job_mem_gib": {k: round(v, 3) for k, v in st.job_mem_gib.items()},
            "delivered": delivered,
            "busy": busy,
            "model": self.estimator.switch.info(st.now),
            # The queued and running pinned jobs, with who pinned each where and why (`queue load`).
            "pinned": [{"job": j["id"], "who": j["who"], "host": pin["host"], "reason": pin["reason"]}
                       for j in st.active_jobs if (pin := (j.get("manifest") or {}).get("pin"))],
        }
        if workers_summary:
            tick_summary["workers"] = workers_summary
        # Forget shards that are no longer running.
        live_stalled = {(x["job_id"], x["shard_id"]) for x in st.stalled}
        for k in [k for k in self._idle_since if k not in live_stalled]:
            del self._idle_since[k]
        self.store.set_queue_meta(self.queue_name, "last_tick", tick_summary)
        ends["summaries"] = time.monotonic_ns()
        self._tick_cpu_ns["summaries"] = time.thread_time_ns()
        tick_ev["duration_ms"] = (ends["summaries"] - started_ns) / 1_000_000
        phase_ms = {}
        previous = started_ns
        for phase, end in ends.items():
            phase_ms[phase] = (end - previous) / 1_000_000
            previous = end
        tick_ev["phase_ms"] = phase_ms
        cpu = list(self._tick_cpu_ns.items())
        tick_ev["phase_cpu_ms"] = {phase: (end - before) / 1_000_000 for (_, before), (phase, end) in zip(cpu, cpu[1:])}
        slow = tick_ev["duration_ms"] > SLOW_TICK_MS
        tick_ev["fn_ms"] = {name: [round(wall, 3), round(cpu_ms, 3), calls]
                            for name, (wall, cpu_ms, calls) in self._fn_ms.items() if slow or name in FN_MS_ALWAYS}
        self.events.event("tick", st.now, **tick_ev)
        return tick_summary

    def _log_replans(self, st: TickState, started: set[tuple[str, str]]) -> None:
        """Log each shard the plan placed on another host than the last plan that placed it did and
        away from a build asked for or running there (`replan`; the tick event counts the
        others), and keep where each one still waiting is placed for the next plan."""
        for job_id, sid, last, host, why in st.plan_res.replans:
            self.events.event("replan", st.now, job=job_id, shard=sid, **{"from": last, "to": host}, reason=why)
        waiting = {(j["id"], s["shard_id"]) for j in st.active_jobs for s in j["shards"]
                   if s["state"] == "ready" and not s.get("instance_of")} - started
        placed = {k: str(p["host"]) for k, p in st.plan_res.placed.items()}
        self._planned = {k: h for k, h in {**self._planned, **placed}.items() if k in waiting}

    def _log_host_waits(self, now: float, host_waits: dict[str, Any]) -> None:
        """Log the plan's `host_waits` when it differs from the last one logged and at least
        `HOST_WAITS_EVERY_TICKS` ticks have passed since."""
        self._host_waits_ticks += 1
        got = host_waits
        if got != self._host_waits_logged and self._host_waits_ticks >= HOST_WAITS_EVERY_TICKS:
            self.events.event("host_waits", now, **got)
            self._host_waits_logged = got
            self._host_waits_ticks = 0

    def serve(self, *, interval_s: float = TICK_INTERVAL_S, once: bool = False, drain: bool = False) -> int:
        self._interval_s = interval_s
        self._acquire_lock()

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

        immediate = 0  # the ticks since the last rest that followed at once (`_tick_again`)
        try:
            while not self._stop:
                try:
                    summary = self.tick(drain=drain)
                except StoreBusy as e:
                    if once:
                        raise
                    immediate = 0
                    # Transient; a retried tick reconciles like a dispatcher restart.
                    print(f"queue serve: store busy, retrying next tick: {e}", file=sys.stderr, flush=True)
                    time.sleep(max(0.5, interval_s))
                    continue
                if once:
                    return 0
                if drain and summary["running_shards"] == 0:
                    return 0
                if self._tick_again and immediate < MAX_IMMEDIATE_TICKS:
                    immediate += 1
                    continue
                immediate = 0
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
