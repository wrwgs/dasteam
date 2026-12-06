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
from ..platform.containment import ContainmentBackend, select_containment_backend
from ..platform import singleton
from ..platform.local_guard import LocalServerGuard
from ..platform.metrics import HostSampler, boot_id, named_tree_private_gib, process_table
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
        self.containment = containment or select_containment_backend()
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
        self._thrash_streak = 0
        self._stop = False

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
        unit = self.containment.create_unit(token, mem_cap_gib=cap_gib)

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

        self._live_units[(job["id"], cand.shard_id)] = {
            "unit": unit,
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
        # What the host-wide memory kill below needs to find a running shard's processes. The
        # unit alone is enough for cgroups, but the POSIX backend needs the pid and pgid.
        kill_targets: dict[tuple[str, str], tuple[dict[str, Any], int | None, int | None]] = {}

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
                bound_gib = (
                    live["bound_gib"]
                    if live
                    else history.shard_bound_gib(spec)[0]
                )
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
                kill_targets[key] = (unit, pid, pgid)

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
                    mean_cores = cpu_s / wall_s if wall_s > 0 else 0.0

                    # Reap any lingering survivors
                    self.containment.kill_unit(unit, pid=pid, pgid=pgid, grace_s=self.qcfg.reap_grace_s)
                    self.containment.cleanup_unit(unit)

                    # Record history (even on memory kill so bound adjusts immediately)
                    self.store.record_shard_history(
                        queue_name=self.queue_name,
                        key_exact=spec["key_exact"],
                        key_family=spec["key_family"],
                        anon_gib=peak_gib,
                        mean_cores=mean_cores,
                        wall_s=wall_s,
                        exit_code=rc,
                    )
                    final_sh_state = (
                        "cancelled" if (cancel_all or sid in cancel_shards) else ("done" if rc == 0 else "failed")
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
                    continue

                # Cancel running shard if requested
                if cancel_all or sid in cancel_shards:
                    self.containment.kill_unit(unit, pid=pid, pgid=pgid, grace_s=self.qcfg.reap_grace_s)
                    self.containment.cleanup_unit(unit)
                    sh["state"] = "cancelled"
                    sh["ended_at"] = now
                    shard_updates.append({"shard_id": sid, "state": "cancelled", "ended_at": now})
                    self._live_units.pop(key, None)
                    self._lost_since.pop(key, None)
                    continue

                # Live telemetry
                st = self.containment.unit_stats(unit, pid=pid, pgid=pgid)
                started_at = float(sh.get("started_at") or now)

                # Detect lost runner (wait >= 5s AFTER processes disappear without receipt so normal
                # child exit right before runner flushes receipt_p never false-fails as rc=137)
                if not st.alive and not receipt_p.is_file():
                    lost_t = self._lost_since.setdefault(key, now)
                    if (now - started_at) > 5.0 and (now - lost_t) >= 5.0:
                        if spec.get("idempotent") and att_n < self.qcfg.max_attempts:
                            sh["state"] = "ready"
                            sh["ready_at"] = now
                            shard_updates.append({"shard_id": sid, "state": "ready", "ready_at": now})
                        else:
                            sh["state"] = "failed"
                            sh["exit_code"] = 137
                            sh["ended_at"] = now
                            shard_updates.append({"shard_id": sid, "state": "failed", "exit_code": 137, "ended_at": now})
                        self._live_units.pop(key, None)
                        self._lost_since.pop(key, None)
                    continue
                self._lost_since.pop(key, None)

                # Per-shard runaway memory cap kill
                if st.mem_gib > cap_gib:
                    self.containment.kill_unit(unit, pid=pid, pgid=pgid, grace_s=5.0)
                    self.containment.cleanup_unit(unit)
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
                eff_bound = max(bound_gib, st.mem_gib)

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
                        bound_gib=eff_bound,
                        mem_gib=st.mem_gib,
                        counted_cores=counted_cores,
                        started_at=started_at,
                        expected_s=history.expected_s(spec["key_exact"], spec["key_family"], spec["expected_s"]),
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

        # 2. Host-wide memory floor protection: kill 1 victim if headroom (available memory
        # without reclaimable slab, the same figure admission uses) < mem_kill_gib
        headroom = float(metrics.mem_headroom_gib or 0.0)
        if headroom < self.qcfg.mem_kill_gib and running_views:
            victim = pick_memory_victim([
                {
                    "job_id": r.job_id,
                    "shard_id": r.shard_id,
                    "prio": r.prio,
                    "mem_gib": r.mem_gib,
                    "bound_gib": r.bound_gib,
                    "started_at": r.started_at,
                }
                for r in running_views
            ])
            if victim:
                vkey = (victim["job_id"], victim["shard_id"])
                target = kill_targets.get(vkey)
                if target:
                    vunit, vpid, vpgid = target
                    self.containment.kill_unit(vunit, pid=vpid, pgid=vpgid, grace_s=5.0)
                    self.containment.cleanup_unit(vunit)
                self.store.create_alert(
                    kind="mem_kill",
                    detail=(
                        f"host mem headroom {headroom:.1f}G < {self.qcfg.mem_kill_gib:.1f}G "
                        f"(avail {metrics.mem_avail_gib:.1f}G); "
                        f"killed {victim['job_id']}/{victim['shard_id']} ({victim['mem_gib']:.1f}G)"
                    ),
                )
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
                self._live_units.pop(vkey, None)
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
        outside_busy = max(0.0, total_busy_cores - queue_busy_cores)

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
        )

        jobs_by_id = {j["id"]: j for j in active_jobs}
        if not drain:
            for cand in plan_res.starts:
                j = jobs_by_id[cand.job_id]
                self._spawn_shard(j, cand, cand.bound_gib, now)
                accounts.aged_dispatches += 1

        # Persist blocked_why annotations for `queue list`
        blocked_by_job: dict[str, list[dict[str, Any]]] = {}
        for (jid, sid), why in plan_res.blocked_reasons.items():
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
            "running_shards": len(running_views) + (0 if drain else len(plan_res.starts)),
            "started": len(plan_res.starts) if not drain else 0,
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
