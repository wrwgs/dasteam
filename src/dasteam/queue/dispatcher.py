"""Single-writer `queue serve` dispatcher: DB state machine, memory protection, services, notifications."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from ..config import DasteamConfig, QueueConfig
from ..platform.containment import ContainmentBackend, backend_for_unit, select_containment_backend
from .eventlog import QueueEventLog
from ..platform import singleton
from ..platform.local_guard import LocalServerGuard
from ..platform.metrics import HostSampler, boot_id, linux_mem_breakdown, named_tree_private_gib, process_table
from ..store.db import LocalStore
from ..util import StoreBusy, atomic_write_text, now_ts
from .graph import QueueGraph
from .scheduler import (
    MEMORY_KILL_EXIT,
    Accounts,
    CandidateShard,
    History,
    RunningShardView,
    advance_dag,
    extract_error_lines,
    job_terminal_state,
    pick_memory_victim,
    plan,
    shard_mem_cap_gib,
)



# A managed service found not running is started again at most this often.
SERVICE_RESTART_S = 60.0

# Below this many cores (EMA) a running shard counts as idle: no progress, whatever it waits on.
STALL_CORES = 0.02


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
        self.graph = graph
        self.containment = containment or select_containment_backend(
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
        self.attempts_dir = config.home / "attempts" / queue_name
        self.logs_dir = config.logs_dir / queue_name
        self.events = QueueEventLog(config.logs_dir, queue_name)
        self.attempts_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self._lock_fh: Any = None
        self._live_units: dict[tuple[str, str], dict[str, Any]] = {}
        self._runner_procs: list[subprocess.Popen[Any]] = []
        self._live_cpu_prev: dict[tuple[str, str], tuple[float, float, dict[int, float] | None]] = {}
        self._live_cpu_ema: dict[tuple[str, str], float] = {}
        # Since when each running shard has used next to no CPU (after its ramp); see track_idle.
        self._idle_since: dict[tuple[str, str], float] = {}
        self._lost_since: dict[tuple[str, str], float] = {}
        self._preemptions: dict[tuple[str, str], int] = {}
        self._prev_psi_full_total: float | None = None
        self._last_psi_evict_t: float = 0.0
        self._thrash_streak = 0
        self._stop = False
        self._protected_prev: tuple[float, float] | None = None  # (time, protected_cpu_s)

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

    def _acquire_lock(self) -> None:
        try:
            self._lock_fh = singleton.acquire(self.config.home / f"dispatcher-{self.queue_name}.lock")
        except singleton.AlreadyRunning as e:
            raise RuntimeError(f"another dispatcher is already running for queue {self.queue_name!r}: {e}") from e
        self._write_lease()

    def foreign_running_shards(self) -> dict[str, int]:
        """Running shards started by a dispatcher on another host, by host. This dispatcher
        cannot see their processes and would take them for lost."""
        here = socket.gethostname()
        hosts: dict[str, int] = {}
        for job in self.store.list_jobs(queue_name=self.queue_name, active_only=True, limit=10000):
            for sh in job.get("shards") or []:
                host = sh.get("attempt_host")
                if sh.get("state") == "running" and host and host != here:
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

    def _release_lock(self) -> None:
        for p in self._runner_procs:
            if p.poll() is None:
                try:
                    p.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    pass
        self._runner_procs.clear()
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

    def _attempt_paths(self, job_id: str, shard_id: str, attempt_n: int) -> tuple[Path, Path, Path, Path]:
        safe_sh = "".join(c if c.isalnum() or c in "-_." else "_" for c in shard_id)
        base = self.attempts_dir / job_id
        token_p = base / f"{safe_sh}.{attempt_n}.token.json"
        claim_p = base / f"{safe_sh}.{attempt_n}.claim.json"
        receipt_p = base / f"{safe_sh}.{attempt_n}.receipt.json"
        log_p = self.logs_dir / job_id / f"{safe_sh}.{attempt_n}.log"
        return token_p, claim_p, receipt_p, log_p

    def _spawn_shard(self, job: dict[str, Any], cand: CandidateShard, bound_gib: float, now: float) -> None:
        sh_row = next(s for s in job["shards"] if s["shard_id"] == cand.shard_id)
        attempt_n = int(sh_row["attempts"]) + 1
        token = f"{job['id']}-{cand.shard_id}-{attempt_n}-{uuid.uuid4().hex[:6]}"
        token_p, claim_p, receipt_p, log_p = self._attempt_paths(job["id"], cand.shard_id, attempt_n)
        out_dir = token_p.parent / f"{cand.shard_id}.{attempt_n}.out"
        out_dir.mkdir(parents=True, exist_ok=True)
        log_p.parent.mkdir(parents=True, exist_ok=True)

        cap_gib = shard_mem_cap_gib(cand.peak_gib, cand.spec.get("mem_cap_gib"), self.qcfg)
        unit = self.containment.create_unit(token, mem_cap_gib=cap_gib, cores=float(cand.spec["cores"]))

        shard_env = dict(cand.spec.get("env") or {})
        shard_env.update({
            "QUEUE_ID": job["id"],
            "QUEUE_SHARD": cand.shard_id,
            "QUEUE_ATTEMPT": str(attempt_n),
            "QUEUE_JOBS": str(cand.spec["cores"]),
            "QUEUE_OUT": str(out_dir),
            "QUEUE_TOKEN": token,
            # Legacy env aliases for scripts expecting VQ_*
            "VQ_ID": job["id"],
            "VQ_SHARD": cand.shard_id,
            "VQ_JOBS": str(cand.spec["cores"]),
            "VQ_OUT": str(out_dir),
        })

        token_payload = {
            "token": token,
            "job_id": job["id"],
            "shard_id": cand.shard_id,
            "attempt": attempt_n,
            "cmd": cand.spec["cmd"],
            "cwd": cand.spec["cwd"],
            "cores": cand.spec["cores"],
            "nice": self.qcfg.nice_by_prio.get(job["prio"], 12),
            "timeout_s": self.qcfg.shard_timeout_s(cand.spec.get("timeout_s")),
            "reap_grace_s": self.qcfg.reap_grace_s,
            "env": shard_env,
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

        proc = subprocess.Popen(
            [sys.executable, "-m", "dasteam.queue.runner", "_run", str(token_p)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=spawn_env,
            start_new_session=True,
            close_fds=True,
        )
        self._runner_procs.append(proc)

        self.events.event(
            "start", now, job=job["id"], shard=cand.shard_id, attempt=attempt_n, who=job["who"],
            team=job.get("team", "default"), prio=job["prio"], cores=cand.spec["cores"],
            need_cores=round(cand.need_cores, 2), typical_gib=round(cand.typical_gib, 2),
            bound_gib=round(bound_gib, 2), cap_gib=round(cap_gib, 2),
            expected_s=round(cand.expected_s, 1), waited_s=round(max(0.0, now - cand.ready_at), 1),
            backend=self.containment.name,
        )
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
            shards=[{
                "shard_id": cand.shard_id,
                "state": "running",
                "attempts": attempt_n,
                "log_path": str(log_p),
                "started_at": now,
                "blocked_why": None,
                "attempt_token": token,
                "attempt_host": socket.gethostname(),
            }],
        )

    def _notify_job_terminal(self, job: dict[str, Any], final_state: str) -> None:
        to = job.get("notify_to")
        topic = job.get("notify_topic")
        notify_on = job.get("notify_on") or "terminal"
        if not to or not topic or notify_on == "never":
            return
        if notify_on == "fail" and final_state == "done":
            return

        total = len(job["shards"])
        done_n = sum(1 for s in job["shards"] if s["state"] == "done")
        failed = [s for s in job["shards"] if s["state"] == "failed"]
        dur = (job.get("ended_at") or now_ts()) - (job.get("started_at") or job["created_at"])

        lines = [f"queue job {job['id']} ({job['label']}): {final_state} {done_n}/{total} in {dur:.0f}s"]
        for fs in failed[:3]:
            errs = extract_error_lines(fs.get("log_path"), max_lines=4)
            lines.append(f"  fail shard={fs['shard_id']} rc={fs.get('exit_code')} log={fs.get('log_path')}")
            for el in errs:
                lines.append(f"    {el}")
        try:
            # Resolved now: a submitter that has gone (a retired sub-agent) is represented.
            route = self.store.route_recipients(topic=topic, agents=[x.strip() for x in to.split(",") if x.strip()])
            if not route["to"]:
                print(f"queue: result of job {job['id']} reaches nobody in {topic}", file=sys.stderr, flush=True)
                return
            self.store.send_message(
                topic=topic,
                sender=f"queue.{self.queue_name}",
                to=route["to"],
                kind="queue-result" if final_state == "done" else "queue-fail",
                priority="urgent" if final_state == "failed" else "normal",
                subject=f"[queue {final_state}] {job['id']} {job['label']} ({done_n}/{total})",
                body="\n".join(lines),
                job_id=job["id"],
            )
        except Exception as e:
            print(f"queue: result of job {job['id']} not delivered: {e}", file=sys.stderr, flush=True)

    def tick(self, *, drain: bool = False) -> dict[str, Any]:
        """Run one scheduling & monitoring tick."""
        # Reap finished runner wrapper handles to avoid zombie PIDs / ResourceWarnings
        self._runner_procs = [p for p in self._runner_procs if p.poll() is None]
        now = now_ts()
        self._write_lease()
        metrics = self.sampler.sample(0.0)
        history = History(self.store.load_shard_history(queue_name=self.queue_name))
        accounts = Accounts.from_dict(self.store.get_queue_meta(self.queue_name, "accounts"))
        hold_meta = self.store.get_queue_meta(self.queue_name, "hold")
        hold_allow: set[str] | None = None
        if hold_meta and hold_meta.get("active"):
            hold_allow = set(hold_meta.get("allow") or [])

        jobs = self.store.list_jobs(queue_name=self.queue_name, active_only=True, limit=200)
        running_views: list[RunningShardView] = []
        queue_busy_cores = 0.0
        job_cpu_cores: dict[str, float] = {}
        stalled: list[dict[str, Any]] = []  # running shards using next to no CPU, for the monitor
        job_mem_gib: dict[str, float] = {}  # current private memory of each job's running shards
        shard_pgids: set[int] = set()
        # What the host/cgroup memory pressure loop needs to find and update a victim shard.
        kill_targets: dict[tuple[str, str], tuple[dict[str, Any], int | None, int | None, dict[str, Any], dict[str, Any]]] = {}
        preempted_this_tick = False
        preempted_keys: set[tuple[str, str]] = set()

        # 1. Reconcile running shards, receipts, cancellations, and runaway caps
        for job in jobs:
            spec_by_id = {s["id"]: s for s in job["manifest"]["shards"]}
            cancel_all = bool(job.get("cancel_requested"))
            cancel_shards = set(job.get("cancel_shards") or [])
            shard_updates: list[dict[str, Any]] = []

            for sh in job["shards"]:
                sid = sh["shard_id"]
                spec = spec_by_id[sid]
                key = (job["id"], sid)

                if sh["state"] in ("pending", "ready") and (cancel_all or sid in cancel_shards):
                    sh["state"] = "cancelled"
                    sh["ended_at"] = now
                    shard_updates.append({"shard_id": sid, "state": "cancelled", "ended_at": now})
                    continue

                if sh["state"] != "running":
                    continue

                att_n = max(1, int(sh["attempts"]))
                _, claim_p, receipt_p, _ = self._attempt_paths(job["id"], sid, att_n)
                live = self._live_units.get(key)
                unit = live["unit"] if live else {"backend": "posix", "token": sh.get("attempt_token")}
                if live:
                    typical_gib = float(live.get("typical_gib", live["bound_gib"]))
                    bound_gib = float(live["bound_gib"])
                    cap_gib = float(live["cap_gib"])
                else:
                    typical_gib, bound_gib, _ = history.shard_mem_profile_gib(spec)
                    peak_gib = history.mem_peak_gib(spec["key_exact"], spec["key_family"])[0]
                    cap_gib = shard_mem_cap_gib(peak_gib, spec.get("mem_cap_gib"), self.qcfg)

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
                    rc = int(rec.get("exit_code", 1))
                    wall_s = max(0.1, float(rec.get("wall_s", 1.0)))
                    peak_gib = float(rec.get("peak_gib", 0.0))
                    cpu_s = float(rec.get("cpu_s", 0.0))
                    unit_oom = bool(rec.get("unit_oom", False))
                    oom_killed = bool(rec.get("oom_killed", False))
                    mean_cores = cpu_s / wall_s if wall_s > 0 else 0.0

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
                        preempted_this_tick = True
                        preempted_keys.add(key)
                        # Only record upward signal so truncated early evictions don't pull bounds down
                        if peak_gib > bound_gib:
                            self.store.record_shard_history(
                                queue_name=self.queue_name,
                                key_exact=spec["key_exact"],
                                key_family=spec["key_family"],
                                anon_gib=peak_gib,
                                mean_cores=mean_cores,
                                wall_s=wall_s,
                                exit_code=MEMORY_KILL_EXIT,
                            )
                        self.events.event(
                            "preempt", now, reason="cgroup_oom", requeued=True, job=job["id"], shard=sid,
                            attempt=att_n, who=job["who"], prio=job["prio"], mem_gib=round(peak_gib, 2),
                            bound_gib=round(bound_gib, 2), cap_gib=round(cap_gib, 2), ran_s=round(wall_s, 1),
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
                        self._lost_since.pop(key, None)
                        continue

                    # Record history (even on memory kill so bound adjusts immediately)
                    self.store.record_shard_history(
                        queue_name=self.queue_name,
                        key_exact=spec["key_exact"],
                        key_family=spec["key_family"],
                        anon_gib=peak_gib,
                        mean_cores=mean_cores,
                        wall_s=wall_s,
                        exit_code=MEMORY_KILL_EXIT if oom_killed else rc,
                    )
                    final_sh_state = (
                        "cancelled" if (cancel_all or sid in cancel_shards) else ("done" if rc == 0 else "failed")
                    )
                    self.events.event(
                        "end", now, job=job["id"], shard=sid, attempt=att_n, who=job["who"], prio=job["prio"],
                        state=final_sh_state, exit=rc, wall_s=round(wall_s, 1), cpu_s=round(cpu_s, 1),
                        mean_cores=round(mean_cores, 2), cores=spec["cores"], peak_gib=round(peak_gib, 2),
                        bound_gib=round(bound_gib, 2), cap_gib=round(cap_gib, 2), oom_killed=oom_killed,
                        backend=unit.get("backend", "posix"),
                    )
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
                    self._lost_since.pop(key, None)
                    self._preemptions.pop(key, None)
                    continue

                # Cancel running shard if requested
                if cancel_all or sid in cancel_shards:
                    self.events.event("cancel", now, job=job["id"], shard=sid, attempt=att_n, who=job["who"],
                                      ran_s=round(now - float(sh.get("started_at") or now), 1))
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
                                          ran_s=round(now - started_at, 1), retry=retry)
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
                self._lost_since.pop(key, None)

                # Per-shard runaway memory cap kill
                if st.mem_gib > cap_gib:
                    self.events.event("kill", now, reason="cap", job=job["id"], shard=sid, attempt=att_n,
                                      who=job["who"], mem_gib=round(st.mem_gib, 2), cap_gib=round(cap_gib, 2),
                                      bound_gib=round(bound_gib, 2), ran_s=round(now - started_at, 1))
                    backend_for_unit(unit, self.containment).kill_unit(unit, pid=pid, pgid=pgid, grace_s=5.0)
                    backend_for_unit(unit, self.containment).cleanup_unit(unit)
                    self.store.record_shard_history(
                        queue_name=self.queue_name,
                        key_exact=spec["key_exact"],
                        key_family=spec["key_family"],
                        anon_gib=st.mem_gib,
                        mean_cores=float(spec["cores"]),
                        wall_s=max(1.0, now - started_at),
                        exit_code=MEMORY_KILL_EXIT,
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
                else:
                    ema = history.mean_cores(spec["key_exact"], spec["key_family"], spec["cores"])
                self._live_cpu_prev[key] = (now, st.cpu_s, st.pid_cpu_s)
                self._live_cpu_ema[key] = ema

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
                counted_cores = (
                    ema if elapsed >= self.qcfg.ramp_s else history.mean_cores(spec["key_exact"], spec["key_family"], spec["cores"])
                )
                queue_busy_cores += ema
                job_cpu_cores[job["id"]] = job_cpu_cores.get(job["id"], 0.0) + ema

                # Debit fair-share accounts (with overrun penalty after ramp)
                overrun = max(1.0, ema / max(0.5, float(spec["cores"]))) if elapsed >= self.qcfg.ramp_s else 1.0
                dt_debit = min(10.0, max(1.0, now - prev[0])) if prev else 5.0
                accounts.debit(
                    team=job.get("team", "default"),
                    prio=job["prio"],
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
                        prio=job["prio"],
                        writes=list(spec.get("writes") or []),
                        pools=dict(spec.get("pools") or {}),
                        bound_gib=bound_gib,
                        typical_gib=typical_gib,
                        mem_gib=st.mem_gib,
                        counted_cores=counted_cores,
                        started_at=started_at,
                        expected_s=history.expected_s(spec["key_exact"], spec["key_family"], spec["expected_s"]),
                        timeout_s=spec.get("timeout_s"),
                        idempotent=bool(spec.get("idempotent")),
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

            # Advance DAG & check job terminal state
            shard_updates.extend(advance_dag(job, now))
            term = job_terminal_state(job)
            if term:
                job["state"] = term
                job["ended_at"] = now
                self.store.update_job_state(
                    job_id=job["id"], state=term, ended_at=now, shards=shard_updates
                )
                self._notify_job_terminal(job, term)
            elif shard_updates:
                self.store.update_job_state(job_id=job["id"], shards=shard_updates)

        # 2. Host & cgroup memory pressure response: preempt 1 victim if host headroom falls
        # below mem_kill_gib, queue cgroup room falls below cg_kill_floor (strictly below
        # mem_cgroup_reserve_gib so memory.high engages first with no admit/evict oscillation),
        # or cgroup PSI full10 is actively growing >= 10% near a limit (with a 10s cooldown).
        # Idempotent shards are re-queued cleanly (preserving ready_at); non-idempotent fail.
        headroom = float(metrics.mem_headroom_gib or 0.0)
        queue_mem_room = self.containment.queue_mem_room_gib()
        mem_psi = self.containment.queue_mem_pressure()
        cg_kill_floor = min(self.qcfg.mem_kill_gib, self.qcfg.mem_cgroup_reserve_gib * 0.5)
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

        pressure_reason: str | None = None
        if headroom < self.qcfg.mem_kill_gib:
            pressure_reason = "host_floor"
        elif queue_mem_room is not None and cg_kill_floor > 0.0 and queue_mem_room < cg_kill_floor:
            pressure_reason = "cgroup_floor"
        elif (
            mem_psi is not None
            and psi_growing
            and mem_psi.get("full10", 0.0) >= 10.0
            and (now - self._last_psi_evict_t) >= 10.0
            and (
                headroom < self.qcfg.mem_reserve_gib
                or (queue_mem_room is not None and queue_mem_room < self.qcfg.mem_cgroup_reserve_gib + 2.0)
            )
        ):
            pressure_reason = "cgroup_psi"

        if pressure_reason and running_views:
            victim = pick_memory_victim([
                {
                    "job_id": r.job_id,
                    "shard_id": r.shard_id,
                    "prio": r.prio,
                    "mem_gib": r.mem_gib,
                    "bound_gib": r.bound_gib,
                    "started_at": r.started_at,
                    "idempotent": r.idempotent,
                }
                for r in running_views
            ])
            if victim:
                preempted_this_tick = True
                if pressure_reason == "cgroup_psi":
                    self._last_psi_evict_t = now
                vkey = (victim["job_id"], victim["shard_id"])
                target = kill_targets.get(vkey)
                vspec: dict[str, Any] = {}
                vjob: dict[str, Any] = {}
                if target:
                    vunit, vpid, vpgid, vjob, vspec = target
                    backend_for_unit(vunit, self.containment).kill_unit(vunit, pid=vpid, pgid=vpgid, grace_s=5.0)
                    backend_for_unit(vunit, self.containment).cleanup_unit(vunit)
                ran_s = max(1.0, now - float(victim["started_at"]))
                # Record history only when the victim exceeded its bound (upward signal);
                # never record a truncated early-ramp snapshot below bound_gib.
                if vspec and float(victim["mem_gib"]) > float(victim["bound_gib"]):
                    self.store.record_shard_history(
                        queue_name=self.queue_name,
                        key_exact=vspec["key_exact"],
                        key_family=vspec["key_family"],
                        anon_gib=float(victim["mem_gib"]),
                        mean_cores=float(vspec.get("cores", 1.0)),
                        wall_s=ran_s,
                        exit_code=MEMORY_KILL_EXIT,
                    )
                can_requeue = (
                    bool(vspec.get("idempotent"))
                    and self._preemptions.get(vkey, 0) < self.qcfg.max_preemptions
                )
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
                self._lost_since.pop(vkey, None)
                running_views = [r for r in running_views if (r.job_id, r.shard_id) != vkey]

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

        # 3. Run pure 4-stage planner and launch admitted shards
        total_busy_cores = (metrics.cpu_busy_pct / 100.0) * metrics.cores_effective
        # CPU used beside the queue is left free, except what the kernel already gives priority
        # over the shards (the agents, under cgroup weights): they get it back under contention.
        protected_busy = self._protected_busy_cores(now)
        outside_busy = max(0.0, total_busy_cores - queue_busy_cores - protected_busy)
        queue_priv = self.containment.queue_mem_priv_gib()
        if queue_priv is None:
            queue_priv = sum(r.mem_gib for r in running_views)

        active_jobs = self.store.list_jobs(queue_name=self.queue_name, active_only=True, limit=200)
        plan_res = plan(
            jobs=active_jobs,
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
        )
        skip_starts = drain or preempted_this_tick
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
        tick_ev: dict[str, Any] = {
            "running": len(running_views),
            "started": 0 if skip_starts else len(plan_res.starts),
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
            "swap_out_mib_s": round(metrics.swap_out_mib_s, 2),
            "aged_hold": list(plan_res.aged_hold_for) if plan_res.aged_hold_for else None,
            "shadow_s": plan_res.shadow_s,
            "hold": hold_allow is not None,
            "drain": drain,
        }
        if mem_psi is not None:
            psi_log = {k: v for k, v in mem_psi.items() if k in ("some10", "full10")}
            if psi_log:
                tick_ev["mem_psi"] = psi_log
        if mem_detail:
            tick_ev["mem_detail"] = mem_detail
        self.events.event("tick", now, **tick_ev)

        jobs_by_id = {j["id"]: j for j in active_jobs}
        if not skip_starts:
            for cand in plan_res.starts:
                j = jobs_by_id[cand.job_id]
                self._spawn_shard(j, cand, cand.bound_gib, now)
                accounts.aged_dispatches += 1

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
        tick_summary = {
            "t": now,
            "running_shards": len(running_views) + (0 if skip_starts else len(plan_res.starts)),
            "started": 0 if skip_starts else len(plan_res.starts),
            "cpu_budget": plan_res.cpu_budget,
            "cpu_used": plan_res.cpu_used,
            "mem_avail_gib": round(metrics.mem_avail_gib, 2),
            "mem_slab_gib": None if metrics.mem_slab_gib is None else round(metrics.mem_slab_gib, 2),
            "mem_room_gib": plan_res.mem_room_gib,
            "hold": bool(hold_allow is not None),
            "containment": self.containment.name,
            "job_cpu_cores": {k: round(v, 3) for k, v in job_cpu_cores.items()},
            "stalled": stalled,
            "job_mem_gib": {k: round(v, 3) for k, v in job_mem_gib.items()},
            "services_mem_gib": self._services_mem_gib(table, shard_pgids),
        }
        # Forget shards that are no longer running.
        live = {(x["job_id"], x["shard_id"]) for x in stalled}
        for k in [k for k in self._idle_since if k not in live]:
            del self._idle_since[k]
        self.store.set_queue_meta(self.queue_name, "last_tick", tick_summary)
        return tick_summary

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
                time.sleep(max(0.5, interval_s))
            return 0
        finally:
            try:
                signal.signal(signal.SIGTERM, prev_term)
                signal.signal(signal.SIGINT, prev_int)
            except ValueError:
                pass
            self._release_lock()
