"""Two-phase crash-safe attempt runner (`_run` + `_gate`) with portable nice, timeout, and containment."""

from __future__ import annotations

import json
import os
import resource
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from ..platform.containment import ContainmentBackend, apply_process_nice, backend_for_unit
from ..platform.metrics import ru_maxrss_gib
from ..util import atomic_write_text, now_ts
from .scheduler import TIMEOUT_EXIT


def _backend_from_unit(unit: dict[str, Any]) -> ContainmentBackend:
    return backend_for_unit(unit)


def _substitute_jobs(cmd: list[str] | str, cores: int) -> list[str]:
    if isinstance(cmd, str):
        rendered = cmd.replace("{jobs}", str(cores))
        return ["bash", "-c", rendered]
    return [c.replace("{jobs}", str(cores)) for c in cmd]


def run_gate(argv: list[str]) -> int:
    """Wait for 1-byte release signal on fd 3 (or stdin), apply nice/cgroup, then exec target command."""
    if len(argv) < 2:
        return 64
    spec_path = Path(argv[0])
    spec = json.loads(spec_path.read_text(encoding="utf-8"))

    # Wait for parent to durably record claim before running user code
    gate_byte = os.read(0, 1)
    if gate_byte != b"g":
        return 125

    # Redirect stdin to /dev/null for the real command
    devnull = os.open(os.devnull, os.O_RDONLY)
    os.dup2(devnull, 0)
    os.close(devnull)

    apply_process_nice(int(spec.get("nice", 12)))
    unit = spec.get("unit") or {}
    backend = _backend_from_unit(unit)
    backend.attach_current_process(unit)

    cwd = spec.get("cwd") or os.getcwd()
    os.chdir(cwd)
    cmd = _substitute_jobs(spec["cmd"], int(spec.get("cores", 1)))
    env = dict(os.environ)
    for k, v in (spec.get("env") or {}).items():
        env[str(k)] = str(v)
    os.execvpe(cmd[0], cmd, env)
    return 127  # unreachable


def run_attempt(token_path: str | Path) -> int:
    """Claim attempt atomically, spawn gated child, monitor timeout/rusage, write receipt."""
    tpath = Path(token_path)
    spec = json.loads(tpath.read_text(encoding="utf-8"))
    claim_path = Path(spec["claim_path"])
    receipt_path = Path(spec["receipt_path"])
    log_path = Path(spec["log_path"])
    unit = spec.get("unit") or {}
    backend = _backend_from_unit(unit)

    # Atomic exclusive claim (prevents duplicate runner execution)
    claim_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(str(claim_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        os.close(fd)
    except FileExistsError:
        return 0

    log_path.parent.mkdir(parents=True, exist_ok=True)
    r_pipe, w_pipe = os.pipe()
    os.set_inheritable(r_pipe, True)

    start_ts = now_ts()
    start_mono = time.monotonic()
    timeout_s = spec.get("timeout_s")
    timed_out = False

    with log_path.open("wb") as logf:
        child = subprocess.Popen(
            [sys.executable, "-m", "dasteam.queue.runner", "_gate", str(tpath), "--"],
            stdin=r_pipe,
            stdout=logf,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            close_fds=True,
        )
    os.close(r_pipe)

    pgid = child.pid  # start_new_session=True makes pid == pgid == sid
    claim_data = {
        "token": spec["token"],
        "runner_pid": os.getpid(),
        "child_pid": child.pid,
        "pgid": pgid,
        "host": socket.gethostname(),
        "started_at": start_ts,
    }
    atomic_write_text(claim_path, json.dumps(claim_data))

    # Release gate
    try:
        os.write(w_pipe, b"g")
    finally:
        os.close(w_pipe)

    peak_gib = 0.0
    peak_at_s: float | None = None  # when the sampled peak was reached
    mem_gib_s = 0.0  # memory held, integrated over the run
    last_sample = start_mono
    cpu_s = 0.0
    exit_code = 1

    try:
        while True:
            rc = child.poll()
            if rc is not None:
                exit_code = int(rc)
                break
            st = backend.unit_stats(unit, pid=child.pid, pgid=pgid)
            if st.mem_gib > peak_gib:
                peak_gib = st.mem_gib
                peak_at_s = time.monotonic() - start_mono
            sampled = time.monotonic()
            mem_gib_s += st.mem_gib * (sampled - last_sample)
            last_sample = sampled
            if st.cpu_s > cpu_s:
                cpu_s = st.cpu_s
            if timeout_s is not None and (time.monotonic() - start_mono) >= float(timeout_s):
                timed_out = True
                backend.kill_unit(unit, pid=child.pid, pgid=pgid, grace_s=5.0)
                try:
                    child.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                exit_code = TIMEOUT_EXIT
                break
            time.sleep(0.25)
    finally:
        wall_s = max(0.01, time.monotonic() - start_mono)
        try:
            ru = resource.getrusage(resource.RUSAGE_CHILDREN)
            ru_gib = ru_maxrss_gib(ru.ru_maxrss)
            if ru_gib > peak_gib:
                peak_gib = ru_gib
            ru_cpu = float(ru.ru_utime + ru.ru_stime)
            if ru_cpu > cpu_s:
                cpu_s = ru_cpu
        except Exception:
            pass

        # Reap any detached survivors and inspect OOM events before cleaning up the cgroup
        backend.kill_unit(unit, pid=child.pid, pgid=pgid, grace_s=float(spec.get("reap_grace_s", 10.0)))
        unit_oom, oom_killed = backend.unit_oom_events(unit)
        backend.cleanup_unit(unit)

        sampled_s = last_sample - start_mono
        receipt = {
            "token": spec["token"],
            "exit_code": exit_code,
            "timed_out": timed_out,
            "unit_oom": unit_oom,
            "oom_killed": oom_killed,
            "wall_s": round(wall_s, 3),
            "peak_gib": round(peak_gib, 4),
            # averaged over the sampled time; a run too short for a sample has none
            "mean_gib": round(min(peak_gib, mem_gib_s / sampled_s), 4) if sampled_s > 0 else None,
            "peak_at_s": None if peak_at_s is None else round(peak_at_s, 2),
            "cpu_s": round(cpu_s, 3),
            "ended_at": now_ts(),
        }
        atomic_write_text(receipt_path, json.dumps(receipt))

    return 0


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "_gate":
        raise SystemExit(run_gate(sys.argv[2:]))
    if len(sys.argv) >= 3 and sys.argv[1] == "_run":
        raise SystemExit(run_attempt(sys.argv[2]))
    raise SystemExit(64)
