"""Headless remote queue worker (`queue worker`) for multi-host execution.

Connects to the authoritative dispatcher's store (typically over `DASTEAM_URL` HTTP/SSE
against `dasteam daemon`), publishes local host + cgroup capacity & running-unit telemetry
to `worker:<name>:state`, and executes declarative `run` / `kill` / `ack_receipts` /
`ack_limits` instructions from `worker:<name>:cmd`.

The dispatcher remains the single scheduler and SQLite writer; workers never mutate
job/shard tables directly.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from ..config import DasteamConfig, QueueConfig
from ..platform import singleton
from ..platform.containment import ContainmentBackend, backend_for_unit, select_containment_backend
from ..platform.metrics import HostSampler, NfsSampler, boot_id, mapped_file_sample
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, UsageError, atomic_write_text, now_ts
from . import cache_prune, mirror
from .capabilities import Prober
from .queue_cpu import QueueCpuMeter
from .persistent_pool import HeldCgroup, PersistentTreePool, persistent_attachment_evidence
from .environment_identity import queue_origin_environment_identity
from .shard_environment import dispatcher_queue_environment, runner_process_environment, effective_shard_environment
from .runner import persist_persistent_stop
from .scheduler import MEMORY_KILL_EXIT, TREE_UNUSABLE_EXIT, memory_short, reclaim_admission_backpressure, reclaim_thrashing

WORKER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
WORKER_STALE_S = 30.0
MAX_LOG_TAIL_BYTES = 16384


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


def worker_state_key(name: str) -> str:
    return f"worker:{name}:state"


def worker_cmd_key(name: str) -> str:
    return f"worker:{name}:cmd"


def rewrite_run_spec(spec: dict[str, Any], workspace: str, tree: str) -> dict[str, Any]:
    """`spec` for a run in the host tree `tree`: the workspace prefix, as given and as its real path,
    replaced by the tree's path (at path boundaries, `mirror.rewrite_prefix`) in its `cwd`, its env
    values and its command. A run that would still name a path in the workspace (`path_residue`)
    is refused (`MirrorError`): in the tree it would read or write the workspace the home build is
    building, so it runs on the home build instead."""
    forms = [os.path.normpath(workspace)]
    real = os.path.realpath(workspace)
    if real not in forms:
        forms.append(real)

    def rw(v: str) -> str:
        for form in forms:
            v = mirror.rewrite_prefix(v, form, tree)
        left = next((f for f in forms if mirror.path_residue(v.replace(tree, ""), f)), None)
        if left is not None:
            raise mirror.MirrorError(f"{v!r} still names a path in the workspace {left}")
        return v

    out = dict(spec)
    out["cwd"] = rw(str(spec.get("cwd") or ""))
    out["env"] = {str(k): rw(str(v)) for k, v in (spec.get("env") or {}).items()}
    cmd = spec.get("cmd")
    out["cmd"] = rw(cmd) if isinstance(cmd, str) else [rw(str(c)) for c in cmd or []]
    return out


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


class QueueWorker:
    """Remote shard execution daemon driven by a dispatcher's `worker:<name>:cmd` state."""

    def __init__(
        self,
        store: LocalStore | RemoteStore,
        config: DasteamConfig,
        *,
        name: str | None = None,
        queue_name: str = "default",
        accepts: set[str] | frozenset[str] | list[str] | None = None,
        qcfg_override: QueueConfig | None = None,
        containment: ContainmentBackend | None = None,
        work_home: Path | None = None,
        stop_shards_on_exit: bool = False,
        host_trees: str | Path | None = None,
        mirror_root: str | None = None,
        cache_dirs: list[str] | None = None,
        cache_cap_gib: float = cache_prune.DEFAULT_CAP_GIB,
        tree_env: dict[str, str] | None = None,
        host_cgroups: bool = False,
    ) -> None:
        """`host_cgroups` (`queue worker --host-cgroups`): this worker owns its host's queue
        cgroups, as `[local] host_cgroups` in its home's config says (either suffices)."""
        self.store = store
        self.config = config
        # A default container hostname may change on restart and orphan an
        # otherwise bounded pool, so persistent support requires an explicit name.
        self._persistent_stable_name = bool(name)
        self.name = validate_worker_name(name or socket.gethostname())
        self.queue_name = queue_name
        self.accepts = sorted({str(a).strip() for a in (accepts or {"task"}) if str(a).strip()})
        if not self.accepts:
            raise UsageError("worker must accept at least one shard kind (e.g. task)")
        self.qcfg: QueueConfig = qcfg_override or config.queue_config(queue_name)
        self._persistent_retry_at = 0.0
        self._persistent_pool = None
        self._persistent_reservation_cursor = 0
        self._persistent_release_cursor = 0
        self._persistent_recovery_cursor = 0
        self._persistent_recovery_thread: threading.Thread | None = None
        self._persistent_recovery_at = 0.0
        self._persistent_maintenance_thread: threading.Thread | None = None
        self._persistent_maintenance_retry_at = 0.0
        self._persistent_size_retry_at = 0.0
        self._persistent_eviction_retry_at = 0.0
        self._persistent_reservation_results: dict[str, tuple[str | None, dict[str, Any]]] = {}
        self.containment = containment or select_containment_backend(
            prefer_cgroup=host_cgroups or config.local.host_cgroups,
            queue=f"{queue_name}-w-{self.name}",
            mem_limit_gib=self.qcfg.mem_limit_gib,
            mem_high_margin_gib=self.qcfg.mem_cgroup_reserve_gib,
            cpu_limit_cores=self.qcfg.cpu_limit_cores,
        )
        self.work_home = (work_home or config.home).expanduser()
        self.attempts_dir = self.work_home / "worker-attempts" / queue_name / self.name
        self.attempts_dir.mkdir(parents=True, exist_ok=True)
        self.stop_shards_on_exit = stop_shards_on_exit
        # Host trees: per-job copies of workspaces on this host's local disk, synced from the
        # mirror store (`mirror_root`, on the same filesystem), where shards placed on a host tree
        # run.
        self.host_trees = Path(os.path.abspath(os.path.expanduser(str(host_trees)))) if host_trees else None
        root = mirror_root if mirror_root is not None else os.environ.get(mirror.ROOT_ENV, "")
        self.mirror_root = root or None
        if self.host_trees is not None:
            if not self.mirror_root:
                raise UsageError(f"--host-trees needs a mirror store (--mirror-root or ${mirror.ROOT_ENV})")
            self.host_trees.mkdir(parents=True, exist_ok=True)
        # `cache_dirs`: this host's Lake caches, pruned under `cache_cap_gib` (`cache_prune`).
        self.cache_dirs = [str(d) for d in (cache_dirs or [])]
        if not 0 <= cache_cap_gib < float("inf"):
            raise UsageError("--cache-cap must be a nonnegative number of GiB")
        self.cache_pruner = cache_prune.CachePruner(
            self.cache_dirs, int(cache_cap_gib * cache_prune.GIB),
            log_path=config.logs_dir / f"lake-cache-prune-{self.name}.log",
            name=f"queue worker {self.name}") if self.cache_dirs else None
        # Environment for runs in a host tree only (a tool cache on the host-trees volume, which a
        # run in the workspace over the network could not hard-link into); it wins over the run's.
        self.tree_env = {str(k): str(v) for k, v in (tree_env or {}).items()}
        if self.tree_env and self.host_trees is None:
            raise UsageError("--tree-env is for runs in host trees: give --host-trees too")
        self._gc_thread: threading.Thread | None = None
        self._gc_at = 0.0
        self._trash_thread: threading.Thread | None = None

        self.sampler = HostSampler()
        self.nfs_sampler = NfsSampler()
        self._lock_fh: Any = None
        self._runner_procs: list[subprocess.Popen[Any]] = []
        # token -> runtime metadata
        self._units: dict[str, dict[str, Any]] = {}
        # token -> unacknowledged receipt dict
        self._receipts: dict[str, dict[str, Any]] = {}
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
        self._reclaim_admission_streak = 0
        self._last_thrash_evict_t: float = 0.0
        self._protected_prev: tuple[float, float] | None = None
        self._queue_cpu = QueueCpuMeter(self.containment.queue_cpu_s)
        # Limits of this worker's queue cgroup it restored, by id, until the dispatcher, which logs
        # them as events, acknowledges them (`ack_limits`); ids are unique across restarts.
        self._limits_restored: dict[str, dict[str, str]] = {}
        self._limits_run = uuid.uuid4().hex[:8]
        self._limits_n = 0
        self._stop = False
        self._wake = threading.Event()
        self._sse_thread: threading.Thread | None = None
        # Capabilities (`capabilities.py`): the dispatcher's probes, from its command (never this
        # host's config), run once on the prober's thread when this worker first sees them, and
        # again only when they change; their result is published in the state (`capabilities`).
        self._prober = Prober()

    def _acquire_lock(self) -> None:
        lock_p = self.work_home / f"worker-{self.queue_name}-{self.name}.lock"
        try:
            self._lock_fh = singleton.acquire(lock_p)
        except singleton.AlreadyRunning as e:
            raise RuntimeError(f"worker {self.name!r} for queue {self.queue_name!r} is already running: {e}") from e

    def _release_lock(self) -> None:
        for p in self._runner_procs:
            if p.poll() is None:
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    pass
        self._runner_procs.clear()
        try:
            singleton.release(self._lock_fh)
        except Exception:
            pass
        self._lock_fh = None

    def _protected_busy_cores(self, now: float) -> float:
        used = self.containment.protected_cpu_s()
        if used is None:
            self._protected_prev = None
            return 0.0
        prev, self._protected_prev = self._protected_prev, (now, used)
        if prev is None or now <= prev[0]:
            return 0.0
        return max(0.0, (used - prev[1]) / (now - prev[0]))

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

    def _get_persistent_pool(self, *, create: bool):
        if self._persistent_pool is not None:
            return self._persistent_pool
        if self.host_trees is None:
            return None
        # All workers sharing this local tree parent share one bounded pool;
        # changing a worker alias must not silently orphan another pool.
        root = self.host_trees.parent / '.dasteam-persistent'
        if not create and not os.path.lexists(root):
            return None
        self._persistent_pool = PersistentTreePool(root, max_trees=self.qcfg.persistent_tree_limit)
        return self._persistent_pool

    def _persistent_owner(self) -> str:
        return json.dumps([self.queue_name, self.name], separators=(',', ':'))

    def _persistent_reservations(self, requests: object) -> dict[str, dict[str, Any]]:
        """Process at most one declarative lease request per heartbeat.

        Leases are never automatically released when a request disappears.
        """
        if (not self.qcfg.persistent_trees_enabled or self.containment.name != 'cgroupv2'
                or not isinstance(requests, dict) or len(requests) > 64):
            self._persistent_reservation_results.clear()
            return {}
        keys = sorted(key for key in requests if isinstance(key, str) and 0 < len(key) <= 256)
        self._persistent_reservation_results = {key: value for key, value in self._persistent_reservation_results.items()
                                                if key in keys}
        if not keys:
            return {}
        def fingerprint(value: object) -> str | None:
            if not isinstance(value, dict) or set(value) != {'job', 'checkout', 'compatibility', 'host', 'boot'}:
                return None
            limits = {'job': 256, 'checkout': 4096, 'compatibility': 69, 'host': 256, 'boot': 128}
            if any(not isinstance(value[key], str) or not 0 < len(value[key]) <= limit
                   for key, limit in limits.items()):
                return None
            return json.dumps(value, sort_keys=True, separators=(',', ':'))

        key = keys[self._persistent_reservation_cursor % len(keys)]
        self._persistent_reservation_cursor += 1
        req = requests[key]
        try:
            digest = fingerprint(req)
            if (digest is None or not self._persistent_stable_name or self.host_trees is None
                    or req.get('host') != socket.gethostname() or req.get('boot') != boot_id()
                    or not isinstance(req.get('job'), str) or not 0 < len(req['job']) <= 256
                    or not isinstance(req.get('checkout'), str) or len(req['checkout']) > 4096
                    or not os.path.isabs(req['checkout'])
                    or not isinstance(req.get('compatibility'), str)
                    or not re.fullmatch(r'lake:[0-9a-f]{64}', req['compatibility'])):
                raise UsageError('invalid or unqualified persistent reservation')
            pool = self._get_persistent_pool(create=True)
            assert pool is not None
            # A missing key cannot be recreated once a generation exists.
            # Initialize it while the pool is still empty, before reserving.
            pool.environment_key(boot=boot_id())
            checkout = os.path.realpath(req['checkout'])
            row = pool.reserve(checkout=checkout, compatibility=req['compatibility'], owner=self._persistent_owner(),
                               job=req['job'], token=key, boot=boot_id())
            if row is None:
                self._start_persistent_maintenance(pool, checkout=checkout, compatibility=req['compatibility'])
            response = {'state': 'waiting'} if row is None else {
                'state': 'leased', 'generation': row['id'], 'checkout': checkout,
                'compatibility': req['compatibility'], 'lease_token': key,
                'job': req['job'], 'host': socket.gethostname(), 'boot': boot_id(),
            }
        except (OSError, ValueError, TypeError, UsageError, sqlite3.Error) as exc:
            digest = fingerprint(req)
            code = getattr(exc, 'sqlite_errorcode', 0) or 0
            if isinstance(exc, sqlite3.OperationalError) and ((code & 0xff) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                                                              or 'locked' in str(exc).lower() or 'busy' in str(exc).lower()):
                response = {'state': 'waiting'}
            else:
                response = {'state': 'rejected', 'reason': str(exc)}
        self._persistent_reservation_results[key] = (digest, response)
        # A response belongs only to its exact request; do not publish a cached
        # success if a command with the same token was changed.
        out: dict[str, dict[str, Any]] = {}
        for request_id in keys:
            cached = self._persistent_reservation_results.get(request_id)
            if cached is None:
                continue
            current = fingerprint(requests[request_id])
            if cached[0] == current:
                if cached[1].get('state') == 'leased' and (
                        cached[1].get('host') != socket.gethostname() or cached[1].get('boot') != boot_id()):
                    continue
                out[request_id] = cached[1]
        return out

    def _start_persistent_maintenance(self, pool: Any, *, checkout: str | None = None,
                                      compatibility: str | None = None) -> None:
        """Run one eviction or one logical-size scan away from the heartbeat."""
        if self._persistent_maintenance_thread and self._persistent_maintenance_thread.is_alive():
            return
        if time.monotonic() < self._persistent_maintenance_retry_at:
            return
        if checkout is None and time.monotonic() < self._persistent_size_retry_at:
            return
        if checkout is not None and time.monotonic() < self._persistent_eviction_retry_at:
            return
        def maintain() -> None:
            try:
                if checkout is not None:
                    if not pool.evict_for_capacity(checkout=checkout, boot=boot_id(), compatibility=compatibility):
                        self._persistent_eviction_retry_at = time.monotonic() + 5.0
                else:
                    if pool.evict_for_capacity(checkout=None, boot=boot_id()):
                        return
                    generation = pool.next_unmeasured_ready()
                    if generation is None or not pool.measure_ready_size(generation=generation):
                        self._persistent_size_retry_at = time.monotonic() + 30.0
            except (OSError, ValueError, UsageError, sqlite3.Error) as exc:
                self._persistent_maintenance_retry_at = time.monotonic() + 30.0
                print(f'queue worker: persistent maintenance deferred: {exc}', file=sys.stderr, flush=True)
        self._persistent_maintenance_thread = threading.Thread(target=maintain,
                                                               name=f'worker-persistent-{self.name}', daemon=True)
        self._persistent_maintenance_thread.start()

    def _spawn_attempt(self, spec: dict[str, Any], now: float) -> None:
        token = str(spec["token"])
        job_id = str(spec["job_id"])
        shard_id = str(spec["shard_id"])
        attempt_n = int(spec.get("attempt", 1))
        cwd = str(spec.get("cwd") or os.getcwd())
        cap_gib = float(spec.get("cap_gib", self.qcfg.max_shard_mem_cap_gib))
        shared_io = bool(spec.get("shared_io", False))
        unset_env = [str(k) for k in (spec.get("unset_env") or [])]

        token_p, claim_p, receipt_p, wreceipt_p, local_log_p, local_out_dir = self._local_attempt_paths(
            job_id, shard_id, attempt_n, token
        )
        tree: dict[str, Any] | None = None
        persistent = spec.get('persistent_tree')
        if persistent is not None and spec.get('tree') != 'host':
            self._receipts[token] = {
                'token': token, 'exit_code': TREE_UNUSABLE_EXIT, 'timed_out': False,
                'unit_oom': False, 'oom_killed': False, 'wall_s': 0.01, 'peak_gib': 0.0,
                'cpu_s': 0.0, 'ended_at': now, 'log_tail': 'queue worker: persistent trees are unavailable\n',
            }
            self._done_tokens.add(token)
            return
        frozen_fields = ('frozen_source', 'frozen_snapshot', 'frozen_tree_id')
        if spec.get('tree') != 'host' and any(key in spec for key in frozen_fields):
            self._receipts[token] = {
                'token': token, 'exit_code': TREE_UNUSABLE_EXIT, 'timed_out': False,
                'unit_oom': False, 'oom_killed': False, 'wall_s': 0.01, 'peak_gib': 0.0,
                'cpu_s': 0.0, 'ended_at': now, 'log_tail': 'queue worker: frozen source needs a host tree\n',
            }
            self._done_tokens.add(token)
            return
        if spec.get("tree") == "host":
            workspace = str(spec.get("workspace") or "")
            frozen_source = spec.get('frozen_source')
            generation = spec.get('frozen_tree_id')
            tree_owner = job_id
            if any(key in spec for key in frozen_fields) and not all(
                    isinstance(value, str) and value for value in
                    (frozen_source, generation, spec.get('frozen_snapshot'), tree_owner)):
                self._receipts[token] = {
                    "token": token, "exit_code": TREE_UNUSABLE_EXIT, "timed_out": False,
                    "unit_oom": False, "oom_killed": False, "wall_s": 0.01, "peak_gib": 0.0,
                    "cpu_s": 0.0, "ended_at": now, "log_tail": "queue worker: incomplete frozen source\n",
                }
                self._done_tokens.add(token)
                return
            if self.host_trees is None or not workspace:
                why = "this worker has no host trees" if self.host_trees is None else "the run names no workspace"
                self._receipts[token] = {
                    "token": token, "exit_code": 127, "timed_out": False, "unit_oom": False, "oom_killed": False,
                    "wall_s": 0.01, "peak_gib": 0.0, "cpu_s": 0.0, "ended_at": now,
                    "log_tail": f"queue worker {self.name}: cannot run on a host tree: {why}\n",
                }
                self._done_tokens.add(token)
                return
            tree_path_obj = mirror.job_tree_path(self.host_trees, tree_owner, workspace)
            if persistent is not None:
                if time.monotonic() < self._persistent_retry_at:
                    return
                try:
                    if (not isinstance(persistent, dict) or not frozen_source or not spec.get('frozen_snapshot')
                            or not self._persistent_stable_name
                            or not isinstance(persistent.get('compatibility'), str)
                            or not persistent['compatibility'].startswith('lake:')
                            or persistent['compatibility'] == 'lake:'
                            or persistent.get('checkout') != os.path.realpath(workspace)
                            or persistent.get('host') != socket.gethostname()
                            or persistent.get('boot') != boot_id()):
                        raise UsageError('incomplete or unqualified persistent tree')
                    # Turning the switch off prevents new reservations, but
                    # already leased jobs must retain their frozen tree.
                    pool = self._get_persistent_pool(create=self.qcfg.persistent_trees_enabled)
                    if pool is None:
                        raise UsageError('persistent tree pool is unavailable')
                    if not pool.is_leased(generation=persistent.get('generation'), checkout=persistent['checkout'],
                                            compatibility=persistent['compatibility'], owner=self._persistent_owner(),
                                            job=tree_owner, token=persistent.get('lease_token'), boot=boot_id(), attempt_token=token):
                        raise UsageError('persistent tree lease is unavailable')
                    tree_path_obj = pool.root / persistent['generation']
                except (OSError, ValueError, UsageError, sqlite3.Error) as e:
                    code = getattr(e, 'sqlite_errorcode', 0) or 0
                    if (isinstance(e, sqlite3.OperationalError)
                            and ((code & 0xff) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                                 or 'locked' in str(e).lower() or 'busy' in str(e).lower())):
                        # The dispatcher will resend the still-unacknowledged
                        # attempt. Limit a busy registry to one short wait per
                        # tick instead of failing or blocking the heartbeat.
                        self._persistent_retry_at = time.monotonic() + 1.0
                        return
                    self._receipts[token] = {
                        'token': token, 'exit_code': TREE_UNUSABLE_EXIT, 'timed_out': False,
                        'unit_oom': False, 'oom_killed': False, 'wall_s': 0.01, 'peak_gib': 0.0,
                        'cpu_s': 0.0, 'ended_at': now, 'log_tail': f'queue worker: persistent tree refused: {e}\n',
                    }
                    self._done_tokens.add(token)
                    return
            elif generation:
                # Keep all generations under the job's GC directory while never
                # reusing a lost generation's writable path.
                suffix = hashlib.sha256(str(generation).encode()).hexdigest()[:20]
                tree_path_obj = tree_path_obj.with_name(tree_path_obj.name + '-frozen-' + suffix)
            tree_path = str(tree_path_obj)
            try:
                spec = rewrite_run_spec(spec, workspace, tree_path)
            except mirror.MirrorError as e:
                self._receipts[token] = {
                    "token": token, "exit_code": TREE_UNUSABLE_EXIT, "timed_out": False, "unit_oom": False,
                    "oom_killed": False, "wall_s": 0.01, "peak_gib": 0.0, "cpu_s": 0.0, "ended_at": now,
                    "log_tail": f"queue worker {self.name}: cannot run on a host tree: {e}\n",
                }
                self._done_tokens.add(token)
                return
            cwd = str(spec.get("cwd") or tree_path)
            frozen = spec.get('frozen_source')
            tree = {"root": self.mirror_root, "workspace": str(frozen or workspace), "path": tree_path, "job": tree_owner,
                    "sync": bool(spec.get("tree_sync")), "snapshot": spec.get("snapshot")}
            if frozen:
                tree['frozen_snapshot'] = spec.get('frozen_snapshot')
                tree['source_tree'] = spec.get('frozen_source_tree')
            if persistent is not None:
                tree['persistent'] = True
                tree['snapshot'] = spec.get('frozen_snapshot')
                tree['compatibility'] = persistent['compatibility']
                tree['persistent_lease'] = {
                    'generation': persistent['generation'], 'owner': self._persistent_owner(),
                    'job': tree_owner, 'token': persistent['lease_token'], 'attempt_token': token,
                    'boot': boot_id(),
                }
        if tree is None and not Path(cwd).is_dir():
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
                "log_tail": f"queue worker {self.name}: working directory not found on worker: {cwd}\n",
            }
            self._done_tokens.add(token)
            return

        if shared_io and spec.get("log_path") and spec.get("out_dir"):
            log_p = Path(str(spec["log_path"]))
            out_dir = Path(str(spec["out_dir"]))
        else:
            log_p = local_log_p
            out_dir = local_out_dir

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

        unit = self.containment.create_unit(token, mem_cap_gib=cap_gib, cores=float(spec.get("cores", 1)))
        shard_env = self.shard_env(spec, out_dir, in_tree=tree is not None)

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
            "tree_max_files": spec.get("tree_max_files", 60000),
            "reap_grace_s": float(spec.get("reap_grace_s", self.qcfg.reap_grace_s)),
            "cap_gib": cap_gib,
            "shared_io": shared_io,
            "started_at": now,
            "who": spec.get("who"),
            "env": shard_env,
            "claim_path": str(claim_p),
            "receipt_path": str(receipt_p),
            "wreceipt_path": str(wreceipt_p),
            "log_path": str(log_p),
            "unit": unit,
        }
        if tree is not None:
            token_payload["tree"] = tree
        held_cgroup = None
        if persistent is not None:
            held_cgroup = HeldCgroup.open(unit)
            if held_cgroup is None:
                self.containment.cleanup_unit(unit)
                self._receipts[token] = {
                    'token': token, 'exit_code': TREE_UNUSABLE_EXIT, 'timed_out': False,
                    'unit_oom': False, 'oom_killed': False, 'wall_s': 0.01, 'peak_gib': 0.0,
                    'cpu_s': 0.0, 'ended_at': now, 'log_tail': 'queue worker: cannot hold persistent cgroup\n',
                }
                self._done_tokens.add(token)
                return
        try:
            pkg_src = str(Path(__file__).resolve().parents[2])
            spawn_env = runner_process_environment(os.environ, unset=unset_env, package_source=pkg_src)
            if persistent is not None:
                try:
                    source = tree.get('source_tree')
                    origin = self.queue_environment_origin(spec, out_dir, in_tree=True, source_tree=source)
                    if origin is None:
                        raise UsageError('cannot establish queue environment origin')
                    effective = effective_shard_environment(spawn_env, who=spec.get('who'), explicit=shard_env,
                                                            source_tree=mirror.source_tree_id(source))
                    key = pool.environment_key(boot=boot_id())
                    tree['environment_proof'] = {'origin': origin,
                        'identity': queue_origin_environment_identity(effective, key=key, injected=origin),
                        'pool_limit': self.qcfg.persistent_tree_limit}
                except (OSError, ValueError, UsageError, mirror.MirrorError, sqlite3.Error) as exc:
                    self._close_held_cgroup({'held_cgroup': held_cgroup})
                    self.containment.cleanup_unit(unit)
                    self._receipts[token] = {'token': token, 'exit_code': TREE_UNUSABLE_EXIT, 'timed_out': False,
                        'unit_oom': False, 'oom_killed': False, 'wall_s': 0.01, 'peak_gib': 0.0,
                        'cpu_s': 0.0, 'ended_at': now, 'log_tail': f'queue worker: environment refused: {exc}\n'}
                    self._done_tokens.add(token)
                    return
            if persistent is not None:
                tree["cgroup_identity"] = held_cgroup.identity
                try:
                    pinned = pool.pin_attempt(
                        generation=persistent["generation"], checkout=persistent["checkout"],
                        compatibility=persistent["compatibility"], owner=self._persistent_owner(),
                        job=tree_owner, token=persistent["lease_token"], attempt_token=token, boot=boot_id(), fresh=True,
                    )
                except (UsageError, sqlite3.Error):
                    self._close_held_cgroup({"held_cgroup": held_cgroup})
                    # A previous incarnation may have started this token. It owns
                    # the unit; leave its cgroup and files intact for reconciliation.
                    self._persistent_retry_at = time.monotonic() + 1.0
                    return
                if not pinned:
                    self._close_held_cgroup({"held_cgroup": held_cgroup})
                    return
            atomic_write_text(token_p, json.dumps(token_payload))
            proc = subprocess.Popen(
                [sys.executable, "-m", "dasteam.queue.runner", "_run", str(token_p)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=spawn_env,
                start_new_session=True,
                close_fds=True,
            )
        except BaseException:
            self._close_held_cgroup({'held_cgroup': held_cgroup})
            raise
        self._runner_procs.append(proc)
        self._units[token] = {
            "token": token,
            "job_id": job_id,
            "shard_id": shard_id,
            "attempt": attempt_n,
            "cores": float(spec.get("cores", 1)),
            "cap_gib": cap_gib,
            "reap_grace_s": float(spec.get("reap_grace_s", self.qcfg.reap_grace_s)),
            "shared_io": shared_io,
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
            "tree_job": tree["job"] if tree is not None else job_id,
            "persistent_lease": tree.get('persistent_lease') if tree is not None else None,
            "held_cgroup": held_cgroup,
            "runner_proc": proc if persistent is not None else None,
        }

    def shard_env(self, spec: dict[str, Any], out_dir: Path, *, in_tree: bool) -> dict[str, str]:
        """The environment a run gets on top of the worker's: the run spec's, its output directory
        and this worker's name, and for a run in a host tree the worker's `tree_env`."""
        env = {str(k): str(v) for k, v in (spec.get("env") or {}).items()}
        if in_tree:
            env.update(self.tree_env)
        env["QUEUE_OUT"] = str(out_dir)
        env["VQ_OUT"] = str(out_dir)
        env["QUEUE_WORKER"] = self.name
        return env

    def queue_environment_origin(self, spec: dict[str, Any], out_dir: Path, *, in_tree: bool,
                                 source_tree: object) -> dict[str, str] | None:
        """Derive queue-provided values, retaining any later host overrides.

        This is a preview from the dispatcher's run spec. Authentication and
        a comparison with the gated process remain necessary before reuse.
        """
        try:
            if type(in_tree) is not bool or not isinstance(spec.get('env'), dict):
                return None
            job = spec['job_id']
            shard, token, attempt, cores = spec['shard_id'], spec['token'], spec['attempt'], spec['cores']
            if (not all(isinstance(value, str) and value for value in (job, shard, token))
                    or type(attempt) is not int or attempt < 1 or type(cores) is not int or cores < 1):
                return None
            original = dispatcher_queue_environment(job=job, shard=shard, attempt=attempt,
                                                    token=token, jobs=str(cores), out=None)
            if any(spec['env'].get(name) != value for name, value in original.items()):
                return None
            overwritten = self.tree_env if in_tree else {}
            injected = {name: value for name, value in original.items() if name not in overwritten}
            injected.update({'QUEUE_OUT': str(out_dir), 'VQ_OUT': str(out_dir), 'QUEUE_WORKER': self.name})
            # QUEUE_WHO reflects the submitter: keep it in the fingerprint.
            source = mirror.source_tree_id(source_tree) if in_tree else None
            if source is not None:
                injected[mirror.SOURCE_TREE_ENV] = source
            return injected
        except (KeyError, TypeError, ValueError):
            return None

    @staticmethod
    def _close_held_cgroup(entry: dict[str, Any]) -> None:
        held = entry.pop('held_cgroup', None)
        if held is not None:
            try:
                held.close()
            except OSError as exc:
                print(f'queue worker: cannot close persistent cgroup handle: {exc}', file=sys.stderr, flush=True)

    def _unpin_completed_attempt(self, entry: dict[str, Any], receipt: object) -> bool:
        """Fence a trusted attempt by its exited runner and empty held cgroup."""
        lease, held, proc, unit = (entry.get('persistent_lease'), entry.get('held_cgroup'),
                                   entry.get('runner_proc'), entry.get('unit'))
        if (not isinstance(lease, dict) or held is None or proc is None or proc.poll() is None
                or not isinstance(receipt, dict) or receipt.get('token') != entry.get('token')):
            return False
        preparation = receipt.get('tree_preparation')
        evidence = preparation.get('persistent_attachment') if isinstance(preparation, dict) else None
        attachment = evidence.get('cgroup_identity') if isinstance(evidence, dict) else None
        expected = persistent_attachment_evidence(unit, entry.get('token'), lease, attachment)
        if expected is None or evidence != expected or not held.stopped(attachment=attachment):
            return False
        try:
            pool = self._get_persistent_pool(create=False)
            return bool(pool and pool.unpin_attempt(generation=lease['generation'], owner=lease['owner'],
                        token=lease['token'], attempt_token=lease['attempt_token'], boot=lease['boot']))
        except (KeyError, OSError, ValueError, UsageError, sqlite3.Error):
            return False

    def _start_persistent_recovery(self) -> None:
        if self.host_trees is None:
            return
        now = time.monotonic()
        if now < self._persistent_recovery_at or (
            self._persistent_recovery_thread is not None and self._persistent_recovery_thread.is_alive()
        ):
            return
        self._persistent_recovery_at = now + 5.0
        active = {entry["persistent_lease"]["generation"] for entry in self._units.values()
                  if entry.get("persistent_lease")}
        self._persistent_recovery_thread = threading.Thread(
            target=self._recover_persistent_lease, args=(active,),
            name=f"worker-persistent-recovery-{self.name}", daemon=True,
        )
        self._persistent_recovery_thread.start()

    def _recover_persistent_lease(self, active: set[str]) -> None:
        """Review one durable lease; missing same-boot stop proof never frees a pin."""
        try:
            pool = self._get_persistent_pool(create=False)
            if pool is None:
                return
            owner, boot = self._persistent_owner(), boot_id()
            rows = [row for row in pool.list() if row["lease_owner"] == owner and row["id"] not in active]
            if not rows:
                return
            row = rows[self._persistent_recovery_cursor % len(rows)]
            self._persistent_recovery_cursor += 1
            job = self.store.get_job(job_id=row["lease_job"])
            if (not isinstance(job, dict) or job.get("queue_name") != self.queue_name
                    or job.get("state") not in ("done", "failed", "cancelled")):
                return
            if row["boot"] != boot:
                pool.fence_old_boot(generation=row["id"], owner=owner, token=row["lease_token"], boot=boot)
            else:
                pool.quarantine_terminal_if_unproven(
                    generation=row["id"], owner=owner, job=row["lease_job"], token=row["lease_token"], boot=boot,
                )
        except (OSError, ValueError, UsageError, sqlite3.Error, StoreBusy, RuntimeError):
            return


    def _release_terminal_persistent_lease(self) -> None:
        """Reconcile at most one of this worker's leases per heartbeat."""
        try:
            pool = self._get_persistent_pool(create=False)
            if pool is None:
                return
            owner, boot = self._persistent_owner(), boot_id()
            leases = [row for row in pool.list() if row.get('state') == 'leased'
                      and row.get('lease_owner') == owner and row.get('boot') == boot]
            if not leases:
                return
            row = leases[self._persistent_release_cursor % len(leases)]
            self._persistent_release_cursor += 1
            job = self.store.get_job(job_id=row['lease_job'])
            if (not isinstance(job, dict) or job.get('queue_name') != self.queue_name
                    or job.get('state') not in ('done', 'failed', 'cancelled')):
                return
            released = pool.release(generation=row['id'], owner=owner, job=row['lease_job'],
                                    token=row['lease_token'], boot=boot, valid=True, size_bytes=0)
            if not released:
                # Dirty or missing evidence is quarantined; live pins still prevent release.
                pool.release(generation=row['id'], owner=owner, job=row['lease_job'],
                             token=row['lease_token'], boot=boot, valid=False, size_bytes=0)
        except Exception:
            # Failure or uncertain state leaves the lease pinned for recovery.
            return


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
        self._close_held_cgroup(entry)
        if not entry.get("persistent_lease"):
            be.cleanup_unit(unit)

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
            lease = (data.get("tree") or {}).get("persistent_lease")
            if isinstance(lease, dict) and lease.get("boot") != boot_id():
                self._done_tokens.add(token)
                continue
            claim_p = Path(str(data.get("claim_path") or ""))
            receipt_p = Path(str(data.get("receipt_path") or ""))
            wreceipt_p = Path(str(data.get("wreceipt_path") or tok_p.with_name(tok_p.name.replace(".token.json", ".wreceipt.json"))))
            log_p = Path(str(data.get("log_path") or ""))
            shared_io = bool(data.get("shared_io", False))
            cap_gib = float(data.get("cap_gib", self.qcfg.max_shard_mem_cap_gib))
            started_at = float(data.get("started_at", now_ts()))
            unit = data.get("unit") or {"backend": "posix", "token": token}
            ctrl_files = [tok_p, claim_p, receipt_p, wreceipt_p]

            # Prefer worker-synthesized cap_killed receipt over runner receipt
            src_receipt = wreceipt_p if wreceipt_p.is_file() else (receipt_p if receipt_p.is_file() else None)
            if src_receipt is not None:
                try:
                    rec = json.loads(src_receipt.read_text(encoding="utf-8"))
                    # Before discarding or acknowledging an older runner's final
                    # receipt, recover its stop proof if the original cgroup remains.
                    if (isinstance(lease, dict) and src_receipt == receipt_p and rec.get("token") == token
                            and persist_persistent_stop(data, rec.get("tree_preparation"))):
                        backend_for_unit(unit, self.containment).cleanup_unit(unit)
                    if time.time() - src_receipt.stat().st_mtime > 3600.0:
                        self._unlink_quiet(ctrl_files)
                        continue
                    if not shared_io and "log_tail" not in rec:
                        rec["log_tail"] = _read_log_tail(log_p)
                    self._receipts[token] = rec
                    self._receipt_files[token] = ctrl_files
                    self._done_tokens.add(token)
                except Exception:
                    continue
                continue

            pid = pgid = None
            if claim_p.is_file():
                try:
                    cd = json.loads(claim_p.read_text(encoding="utf-8"))
                    pid = cd.get("child_pid")
                    pgid = cd.get("pgid")
                except Exception:
                    pass
            st = backend_for_unit(unit, self.containment).unit_stats(unit, pid=pid, pgid=pgid)
            recent_claim = claim_p.is_file() and (time.time() - claim_p.stat().st_mtime) < 60.0
            if st.alive or recent_claim:
                self._units[token] = {
                    "token": token,
                    "job_id": str(data.get("job_id") or ""),
                    "shard_id": str(data.get("shard_id") or ""),
                    "attempt": int(data.get("attempt", 1)),
                    "cores": float(data.get("cores", 1)),
                    "cap_gib": cap_gib,
                    "reap_grace_s": float(data.get("reap_grace_s", self.qcfg.reap_grace_s)),
                    "shared_io": shared_io,
                    "unit": unit,
                    "token_path": str(tok_p),
                    "claim_path": str(claim_p),
                    "receipt_path": str(receipt_p),
                    "wreceipt_path": str(wreceipt_p),
                    "log_path": str(log_p),
                    "started_at": started_at,
                    "pid": pid,
                    "pgid": pgid,
                    "tree_path": (data.get("tree") or {}).get("path"),
                    "tree_job": (data.get("tree") or {}).get("job") or str(data.get("job_id") or ""),
                    "persistent_lease": (data.get("tree") or {}).get('persistent_lease'),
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

    def tick(self) -> dict[str, Any]:
        """Run one worker reconciliation & heartbeat tick and publish `worker:<name>:state`."""
        self._runner_procs = [p for p in self._runner_procs if p.poll() is None]
        now = now_ts()
        self._restore_limits()
        metrics = self.sampler.sample(0.0)
        # The queue's own CPU and the protected CPU, over the same interval as the host's.
        sample_t = time.monotonic()
        self._queue_cpu.sample(sample_t)
        protected_busy = self._protected_busy_cores(sample_t)
        nfs = self.nfs_sampler.sample()
        throttled_cores = self._cpu_throttled_cores(now)
        refault_mib_s, scan_mib_s = self._reclaim_rates(now)

        # 1. Read declarative command from dispatcher
        cmd = self.store.get_queue_meta(queue_name=self.queue_name, key=worker_cmd_key(self.name)) or {}
        seen_cmd_t = float(cmd.get("t") or 0.0)
        persistent_reservations = self._persistent_reservations(cmd.get('persistent_reserve'))
        ack_tokens = set(cmd.get("ack_receipts") or [])
        for tok in ack_tokens:
            self._receipts.pop(tok, None)
            self._unlink_quiet(self._receipt_files.pop(tok, []))
            self._done_tokens.add(tok)
        for rid in cmd.get("ack_limits") or []:
            self._limits_restored.pop(str(rid), None)
        probes = cmd.get("capabilities")
        probes = {str(k): str(v) for k, v in probes.items()} if isinstance(probes, dict) else None
        if probes:
            self._prober.start(probes)

        kill_tokens = set(cmd.get("kill") or [])
        for tok in kill_tokens:
            self._done_tokens.add(tok)
            entry = self._units.pop(tok, None)
            if entry is not None:
                try:
                    self._kill_unit_entry(entry, grace_s=5.0)
                finally:
                    self._close_held_cgroup(entry)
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

        if self.host_trees is not None and "tree_jobs" in cmd:
            self._remove_job_trees(set(cmd.get("tree_jobs") or []))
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
                runner_proc = entry.get('runner_proc')
                if entry.get('persistent_lease') and runner_proc is not None and runner_proc.poll() is None:
                    continue
                # What it used since it was last seen (all of it if it never was)
                self._queue_cpu.add(float(rec.get("cpu_s") or 0.0) - self._cpu_used.get(tok, 0.0))
                be.kill_unit(unit, pid=pid, pgid=pgid, grace_s=float(entry.get("reap_grace_s", 5.0)))
                if entry.get('persistent_lease'):
                    self._unpin_completed_attempt(entry, rec)
                self._close_held_cgroup(entry)
                be.cleanup_unit(unit)
                if not entry.get("shared_io"):
                    rec["log_tail"] = _read_log_tail(log_p)
                if entry.get("tree_path"):
                    rec["snapshot"] = (mirror.tree_record(entry["tree_path"]) or {}).get("snapshot")
                self._receipts[tok] = rec
                self._receipt_files[tok] = [
                    Path(entry["token_path"]),
                    claim_p,
                    receipt_p,
                    Path(entry["wreceipt_path"]),
                    Path(str(receipt_p) + ".tree-prep"),
                ]
                self._done_tokens.add(tok)
                self._close_held_cgroup(entry)
                self._units.pop(tok, None)
                self._cpu_prev.pop(tok, None)
                self._cpu_ema.pop(tok, None)
                self._cpu_meas.pop(tok, None)
                self._cpu_used.pop(tok, None)
                self._dead_since.pop(tok, None)
                continue

            st = be.unit_stats(unit, pid=pid, pgid=pgid)
            if not st.alive:
                dead_t = self._dead_since.setdefault(tok, now)
                if (now - dead_t) >= 15.0:
                    # Runner disappeared without ever flushing receipt_p; clean up unit to avoid leaking cgroups
                    self._close_held_cgroup(entry)
                    if not entry.get("persistent_lease"):
                        be.cleanup_unit(unit)
                    self._unlink_quiet([
                        Path(entry["token_path"]),
                        claim_p,
                        receipt_p,
                        Path(entry["wreceipt_path"]),
                    ])
                    self._done_tokens.add(tok)
                    self._close_held_cgroup(entry)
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
                if not entry.get("shared_io"):
                    rec["log_tail"] = _read_log_tail(log_p)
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
                self._close_held_cgroup(entry)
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
                "alive": bool(st.alive),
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
                self._spawn_attempt(spec, now)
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

        # 4. Compute worker host/cgroup capacity, backpressure, and memory pressure signal
        total_busy_cores = (metrics.cpu_busy_pct / 100.0) * metrics.cores_effective
        # The queue's own CPU over the host sample's interval, units that ended in it included
        # (before there is an interval, the running units' rates).
        queue_busy = self._queue_cpu.busy_cores()
        queue_busy_cores = queue_ema_cores if queue_busy is None else queue_busy
        outside_busy = max(0.0, total_busy_cores - queue_busy_cores - protected_busy)
        cpu_budget = max(1.0, self.qcfg.target_cpu * metrics.cores_effective - outside_busy)
        if self.qcfg.cpu_limit_cores is not None and self.qcfg.cpu_limit_cores > 0:
            cpu_budget = min(cpu_budget, float(self.qcfg.cpu_limit_cores))

        headroom = float(metrics.mem_headroom_gib or 0.0)
        queue_mem_room = self.containment.queue_mem_room_gib()
        queue_working_set = self.containment.queue_working_set_gib()
        queue_priv = self.containment.queue_mem_priv_gib()
        if queue_priv is None:
            queue_priv = sum(float(u["mem_gib"]) for u in units_pub.values())
        host_avail = headroom - self.qcfg.mem_reserve_gib
        avail_room = (
            min(host_avail, queue_mem_room - self.qcfg.mem_cgroup_reserve_gib)
            if queue_mem_room is not None
            else host_avail
        )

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

        # Bound _done_tokens memory growth
        if len(self._done_tokens) > 2000:
            active_cmd_tokens = set(run_map.keys()) if isinstance(run_map, dict) else set()
            self._done_tokens = self._done_tokens & (active_cmd_tokens | kill_tokens | set(self._receipts.keys()))

        self._release_terminal_persistent_lease()
        self._start_persistent_recovery()
        if self.qcfg.persistent_trees_enabled and self._persistent_pool is not None:
            self._start_persistent_maintenance(self._persistent_pool)
        state: dict[str, Any] = {
            "mapped_v1_by_tree": _mapped_by_tree(units_pub),
            "name": self.name,
            "host": socket.gethostname(),
            "boot": boot_id(),
            "pid": os.getpid(),
            "t": now,
            "seen_cmd_t": seen_cmd_t,
            "accepts": self.accepts,
            "containment": self.containment.name,
            "cores_effective": round(metrics.cores_effective, 2),
            "cpu_budget": round(cpu_budget, 2),
            "outside_busy_cores": round(outside_busy, 2),
            "queue_busy_cores": round(queue_busy_cores, 2),
            "throttled_cores": round(throttled_cores, 2),
            "mem_avail_gib": round(metrics.mem_avail_gib, 2),
            "mem_headroom_gib": round(headroom, 2),
            "queue_mem_room_gib": None if queue_mem_room is None else round(queue_mem_room, 2),
            "queue_working_set_v1_gib": None if queue_working_set is None else round(queue_working_set, 2),
            "queue_priv_gib": round(queue_priv, 2),
            "avail_room_gib": round(avail_room, 2),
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
        }
        if self.qcfg.persistent_trees_enabled and isinstance(cmd.get('persistent_reserve'), dict):
            state['persistent_reservations'] = persistent_reservations
        if self.qcfg.persistent_trees_enabled and self._persistent_pool is not None:
            try:
                state['persistent_pool'] = self._persistent_pool.size_summary()
            except (OSError, ValueError, UsageError, sqlite3.Error):
                pass
        if (self.qcfg.persistent_trees_enabled and self._persistent_stable_name and self.host_trees is not None
                and self.containment.name == 'cgroupv2' and state['host'].strip() == state['host'] and state['host']
                and state['boot'].strip() == state['boot'] and state['boot'].casefold() not in ('', 'unknown', 'none', 'null')):
            state['persistent_trees'] = True
        if nfs is not None:
            state["nfs"] = nfs
        if self.host_trees is not None:
            state["host_trees"] = str(self.host_trees)
            state["tree_file_limit"] = True
            state["trees"] = self._tree_snapshots()
        if probes == {}:  # the dispatcher defines no capabilities
            state["capabilities"] = {"probes": {}, "has": [], "absent": {}}
        elif probes:
            probed = self._prober.result()
            if probed is not None:  # absent while the probes run: the empty set
                state["capabilities"] = probed.to_dict()
        self.store.set_queue_meta(queue_name=self.queue_name, key=worker_state_key(self.name), value=state)
        return state

    def _remove_job_trees(self, keep_jobs: set[str]) -> None:
        """Remove the host trees of the jobs the dispatcher no longer lists (`tree_jobs`: their
        jobs ended), unless a unit of the job still runs here."""
        assert self.host_trees is not None
        keep = {mirror.job_trees_dir(self.host_trees, j).name for j in keep_jobs}
        keep |= {mirror.job_trees_dir(self.host_trees, str(e["job_id"])).name for e in self._units.values()}
        keep |= {mirror.job_trees_dir(self.host_trees, str(e.get("tree_job") or e["job_id"])).name
                 for e in self._units.values()}
        for d in sorted(self.host_trees.iterdir()):
            if d.name in keep or d.name.startswith(".") or not d.is_dir() or d.is_symlink():
                continue
            try:  # gone under its name at once; removed off the heartbeat (a built tree is large)
                os.rename(d, self.host_trees / f".trash-{d.name}-{os.urandom(4).hex()}")
            except OSError as e:
                print(f"queue worker {self.name}: cannot remove host tree {d}: {e}", file=sys.stderr, flush=True)
        self._empty_trash()

    def _empty_trash(self) -> None:
        """Remove the host trees put aside (`.trash-*`) in a background thread."""
        assert self.host_trees is not None
        if self._trash_thread is not None and self._trash_thread.is_alive():
            return
        trash = sorted(self.host_trees.glob(".trash-*"))
        if not trash:
            return

        def _remove() -> None:
            for d in trash:
                try:
                    mirror.remove_tree(d)
                except OSError as e:
                    print(f"queue worker {self.name}: cannot remove host tree {d}: {e}", file=sys.stderr, flush=True)

        self._trash_thread = threading.Thread(target=_remove, name=f"worker-trash-{self.name}", daemon=True)
        self._trash_thread.start()

    def _tree_snapshots(self) -> dict[str, str]:
        """The snapshot of each job's synced host tree, by job id (for the dispatcher's `start` events)."""
        out: dict[str, str] = {}
        assert self.host_trees is not None
        for marker in sorted(self.host_trees.glob("*/*.json")):
            rec = mirror.tree_record(marker.with_suffix(""))
            if rec and rec.get("job") and rec.get("snapshot"):
                out[str(rec["job"])] = str(rec["snapshot"])
        if self.host_trees is not None:
            try:
                pool = self._get_persistent_pool(create=False)
                rows = pool.list() if pool is not None else ()
                for row in rows:
                    if (row['state'] != 'leased' or row['lease_owner'] != self._persistent_owner()
                            or row['boot'] != boot_id() or not isinstance(row['id'], str)
                            or not re.fullmatch(r'[0-9a-f]{32}', row['id'])
                            or not isinstance(row['lease_job'], str) or not row['lease_job']):
                        continue
                    path = pool.root / row['id']
                    rec = mirror.tree_record(path) or {}
                    if (not path.is_symlink() and path.is_dir()
                            and not os.path.lexists(pool.root / f".{row['id']}.dirty")
                            and rec.get('job') == row['lease_job']
                            and rec.get('compatibility') == row['compatibility']
                            and isinstance(rec.get('snapshot'), str) and rec['snapshot']):
                        out[str(row['lease_job'])] = str(rec['snapshot'])
            except (OSError, UsageError, sqlite3.Error):
                # A missing or busy registry must not invent a tree snapshot.
                pass
        return out

    def _collect_host_volume(self, now: float) -> None:
        """Every `mirror.GC_EVERY_S`, collect the mirror store in the background (the heartbeat
        does not wait for it)."""
        if self.host_trees is None or now - self._gc_at < mirror.GC_EVERY_S:
            return
        if self._gc_thread is not None and self._gc_thread.is_alive():
            return
        self._gc_at = now
        root = self.mirror_root

        def _collect() -> None:
            try:
                if root:
                    mirror.MirrorStore(root).collect(wait=False)
            except Exception as e:
                print(f"queue worker {self.name}: collection failed: {e}", file=sys.stderr, flush=True)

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

    def _start_sse_watcher(self) -> None:
        if not isinstance(self.store, RemoteStore):
            return
        cmd_k = worker_cmd_key(self.name)

        def _loop() -> None:
            while not self._stop:
                try:
                    for ev in self.store.stream_events(timeout=20.0):  # type: ignore[union-attr]
                        if self._stop:
                            return
                        if ev.get("method") == "set_queue_meta" and ev.get("key") in (None, cmd_k):
                            self._wake.set()
                except Exception:
                    pass
                if not self._stop:
                    self._wake.wait(timeout=2.0)

        self._sse_thread = threading.Thread(target=_loop, name=f"worker-sse-{self.name}", daemon=True)
        self._sse_thread.start()

    def serve(self, *, interval_s: float = 2.0, once: bool = False) -> int:
        self._acquire_lock()
        print(f"queue worker {self.name}: containment {self.containment.name}", file=sys.stderr, flush=True)
        self._rehydrate_existing()
        if not once:
            self._start_sse_watcher()

        def _on_sig(_s: int, _f: Any) -> None:
            self._stop = True
            self._wake.set()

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
                self._wake.wait(timeout=max(0.25, interval_s))
                self._wake.clear()
            return 0
        finally:
            self._stop = True
            self._wake.set()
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
                    finally:
                        self._close_held_cgroup(entry)
                self._units.clear()
            else:
                for entry in self._units.values():
                    self._close_held_cgroup(entry)
            if not self._units and not self._receipts:
                try:
                    self.store.delete_queue_meta(queue_name=self.queue_name, key=worker_state_key(self.name))
                except Exception:
                    pass
            self._release_lock()
