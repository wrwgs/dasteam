"""Two-phase crash-safe attempt runner (`_run` + `_gate`) with portable nice, timeout, and containment."""

from __future__ import annotations

import json
import os
import resource
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from ..platform.containment import (
    ContainmentBackend,
    apply_process_nice,
    backend_for_unit,
    disable_transparent_hugepages,
)
from ..platform.metrics import NfsSampler, boot_id, mapped_file_sample, nfs_meta_overall, ru_maxrss_gib
from ..util import UsageError, atomic_write_text, now_ts
from . import mirror, persistent_pool
from .persistent_lake import lake_environment_allowed, lake_source_identity
from .persistent_pool import HeldCgroup, PersistentTreePool, persistent_attachment_evidence
from .scheduler import TIMEOUT_EXIT, TREE_UNUSABLE_EXIT
from .shard_environment import SHARD_ENV, effective_shard_environment


class RunSeries:
    """A run's resource use over time, in at most `cap` slots of `interval_s` seconds each.

    A slot holds the largest memory sampled in it and the CPU seconds used in it (a sample's CPU
    since the one before is spread evenly over that time). When the run outgrows `cap` slots,
    adjacent pairs merge (memory: max, CPU: summed, i.e. their mean in cores) and the interval
    doubles, so a run of any length takes between `cap / 2` and `cap` slots. A slot no sample
    fell in (the sampler stalled) takes the memory of the sample that ends the gap.
    """

    def __init__(self, interval_s: float = 1.0, cap: int = 240) -> None:
        if interval_s <= 0 or cap < 2:
            raise ValueError("RunSeries needs interval_s > 0 and cap >= 2")
        self.interval_s = float(interval_s)
        self.cap = int(cap)
        self._mem: list[float] = []
        self._cpu: list[float] = []  # CPU seconds used in each slot
        self._last_t = 0.0  # time of the last sample, seconds since the run started
        self._last_cpu_s = 0.0
        self._last_pid_cpu_s: dict[int, float] | None = None

    def add(self, t: float, mem_gib: float, cpu_s: float, pid_cpu_s: dict[int, float] | None = None) -> None:
        """One sample `t` seconds into the run: private memory and cumulative CPU seconds of the
        unit. With per-process CPU (`pid_cpu_s`) a process that exits does not hide the CPU the
        others used since the last sample; without it, a drop of the total counts as no CPU."""
        t = max(t, self._last_t)
        if pid_cpu_s is not None and self._last_pid_cpu_s is not None:
            used = sum(max(0.0, c - self._last_pid_cpu_s.get(p, 0.0)) for p, c in pid_cpu_s.items())
        else:
            used = max(0.0, cpu_s - self._last_cpu_s)
        slot = int(t // self.interval_s)
        while slot >= self.cap:
            self._merge()
            slot = int(t // self.interval_s)
        while len(self._mem) <= slot:
            self._mem.append(mem_gib)
            self._cpu.append(0.0)
        self._mem[slot] = max(self._mem[slot], mem_gib)
        self._spread_cpu(self._last_t, t, used)
        self._last_t = t
        self._last_cpu_s = cpu_s
        self._last_pid_cpu_s = pid_cpu_s

    def _spread_cpu(self, t0: float, t1: float, used: float) -> None:
        if used <= 0.0:
            return
        if t1 <= t0:
            self._cpu[int(t1 // self.interval_s)] += used
            return
        rate = used / (t1 - t0)
        slot = int(t0 // self.interval_s)
        while True:
            end = min(t1, (slot + 1) * self.interval_s)
            self._cpu[slot] += rate * (end - max(t0, slot * self.interval_s))
            if end >= t1:
                break
            slot += 1

    def _merge(self) -> None:
        self._mem = [max(self._mem[i : i + 2]) for i in range(0, len(self._mem), 2)]
        self._cpu = [sum(self._cpu[i : i + 2]) for i in range(0, len(self._cpu), 2)]
        self.interval_s *= 2.0

    def to_json(self) -> dict[str, Any] | None:
        """`{"interval_s", "mem_gib", "cpu_cores"}`, rounded; the last slot may be partial (its
        CPU is averaged over the part sampled). None without a sample."""
        if not self._mem:
            return None
        n = len(self._mem)
        last_len = self._last_t - (n - 1) * self.interval_s
        cores = [c / self.interval_s for c in self._cpu[:-1]]
        cores.append(self._cpu[-1] / last_len if last_len > 0 else 0.0)
        return {
            "interval_s": round(self.interval_s, 3),
            "mem_gib": [round(m, 3) for m in self._mem],
            "cpu_cores": [round(c, 3) for c in cores],
        }


def _backend_from_unit(unit: dict[str, Any]) -> ContainmentBackend:
    return backend_for_unit(unit)


def _substitute_jobs(cmd: list[str] | str, cores: int) -> list[str]:
    if isinstance(cmd, str):
        rendered = cmd.replace("{jobs}", str(cores))
        return ["bash", "-c", rendered]
    return [c.replace("{jobs}", str(cores)) for c in cmd]


def _persistent_environment_matches(spec: dict[str, Any], inherited: dict[str, str]) -> bool:
    """Check the gated environment and bind it before touching a generation."""
    from ..util import UsageError
    from .environment_identity import queue_origin_environment_identity
    from .persistent_pool import PersistentTreePool
    from ..platform.metrics import boot_id
    import sqlite3
    tree = spec.get('tree') or {}
    lease = tree.get('persistent_lease') or {}
    proof = tree.get('environment_proof') or {}
    try:
        if (not isinstance(proof, dict) or set(proof) != {'origin', 'identity', 'pool_limit'}
                or type(proof['pool_limit']) is not int or proof['pool_limit'] < 1
                or not isinstance(lease, dict) or lease.get('boot') != boot_id()
                or lease.get('attempt_token') != spec.get('token')):
            return False
        generation = lease['generation']
        path = Path(tree['path'])
        if path.name != generation or not path.is_absolute():
            return False
        root = path.parent
        if not root.is_dir() or root.is_symlink() or not (root / 'pool.sqlite3').is_file():
            return False
        pool = PersistentTreePool(root, max_trees=proof['pool_limit'])
        key = pool.environment_key(boot=boot_id())
        effective = effective_shard_environment(inherited, who=spec.get('who'), explicit=spec.get('env') or {},
                                                source_tree=mirror.source_tree_id(tree.get('source_tree')))
        identity = queue_origin_environment_identity(effective, key=key, injected=proof['origin'])
        if identity != proof['identity']:
            return False
        return pool.bind_environment(generation=generation, owner=lease['owner'], job=lease['job'],
                                     token=lease['token'], boot=lease['boot'], identity=identity)
    except (KeyError, OSError, TypeError, ValueError, UsageError, mirror.MirrorError, sqlite3.Error):
        return False


def run_gate(argv: list[str]) -> int:
    """Wait for 1-byte release signal on fd 3 (or stdin), apply nice/cgroup/THP, then exec target command."""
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
    attachment_identity = None
    if (spec.get('tree') or {}).get('persistent'):
        attachment_identity = persistent_pool.cgroup_process_attachment(unit, os.getpid())
        expected_identity = (spec.get('tree') or {}).get('cgroup_identity')
        if attachment_identity is None or (expected_identity is not None and attachment_identity != expected_identity):
            print('dasteam tree: persistent shard containment could not be verified', flush=True)
            return TREE_UNUSABLE_EXIT
    # The shard and everything it starts run without transparent huge pages: Lean's allocator
    # asks for huge pages on its arenas, and the kernel's synchronous compaction for them (which
    # mostly fails) cost the shard kernel time. The flag survives the exec below and is inherited
    # by the shard's children. A failure is reported once in the shard's log and the shard runs.
    thp_err = disable_transparent_hugepages()
    if thp_err is not None:
        print(f"dasteam thp: cannot disable transparent huge pages: {thp_err}", flush=True)

    tree = spec.get("tree")
    tree_prep_record = None
    source_tree = None
    if tree:
        prep_start = time.monotonic()
        prep_path = Path(str(spec["receipt_path"]) + ".tree-prep")
        if tree.get('persistent'):
            if not lake_environment_allowed(os.environ, spec.get('env') or {}):
                reason = 'Lake toolchain override is not qualified for reuse'
                print(f'dasteam tree: {reason}', flush=True)
                atomic_write_text(prep_path, json.dumps({'duration_s': round(time.monotonic() - prep_start, 3),
                                  'file_count': None, 'reason': reason, 'ok': False}))
                return TREE_UNUSABLE_EXIT
            if not _persistent_environment_matches(spec, dict(os.environ)):
                reason = 'persistent environment could not be verified'
                print(f'dasteam tree: {reason}', flush=True)
                atomic_write_text(prep_path, json.dumps({'duration_s': round(time.monotonic() - prep_start, 3),
                                  'file_count': None, 'reason': reason, 'ok': False}))
                return TREE_UNUSABLE_EXIT
        # A shard of a job placed on this worker runs in its per-job copy of the workspace. Until
        # a shard of the job has finished in it, a shard syncs it or reuses it; after that it must
        # be the tree its job's shards ran in,
        # with the snapshot they saw.
        if tree.get("sync"):
            try:
                if tree.get("persistent") or tree.get("frozen_snapshot"):
                    with mirror.read_frozen_source(tree["workspace"]):
                        if tree.get("persistent"):
                            if lake_source_identity(tree["workspace"]) != tree.get("compatibility"):
                                raise mirror.MirrorError("Lake source toolchain identity does not match the lease")
                            rec = mirror.refresh_persistent_source(
                                tree["root"], tree["workspace"], tree["path"], job=str(tree.get("job") or ""),
                                snapshot=str(tree["frozen_snapshot"]), compatibility=str(tree.get("compatibility") or ""),
                                max_files=int(spec.get("tree_max_files", 60000)))
                        else:
                            rec = mirror.materialize_frozen_source(
                                tree["root"], tree["workspace"], tree["path"], job=str(tree.get("job") or ""),
                                snapshot=str(tree["frozen_snapshot"]), max_files=int(spec.get("tree_max_files", 60000)))
                else:
                    rec = mirror.ensure_tree(tree["root"], tree["workspace"], tree["path"], job=tree.get("job"),
                                             max_files=int(spec.get("tree_max_files", 60000)))
            except Exception as e:
                print(f"dasteam tree: cannot sync {tree.get('workspace')} to {tree.get('path')}: {e}", flush=True)
                atomic_write_text(prep_path, json.dumps({"duration_s": round(time.monotonic() - prep_start, 3),
                                  "file_count": None, "reason": str(e), "ok": False}))
                return TREE_UNUSABLE_EXIT
            how = "reused" if rec["reused"] else "synced"
        else:
            rec = mirror.tree_record(tree["path"]) or {}
            want = tree.get("snapshot")
            persistent_bad = bool(tree.get('persistent') and (
                rec.get('job') != tree.get('job') or not want
                or tree.get('frozen_snapshot') != want
                or not isinstance(tree.get('compatibility'), str)
                or not tree['compatibility'].startswith('lake:')
                or rec.get('compatibility') != tree.get('compatibility')
                or os.path.lexists(Path(tree['path']).parent / f".{Path(tree['path']).name}.dirty")))
            if not os.path.isdir(tree["path"]) or not rec or (want and rec.get("snapshot") != want) or persistent_bad:
                print(f"dasteam tree: {tree['path']} is not the tree its job's shards ran in "
                      f"(snapshot {rec.get('snapshot')}, expected {want})", flush=True)
                atomic_write_text(prep_path, json.dumps({"duration_s": round(time.monotonic() - prep_start, 3),
                                  "file_count": None, "reason": "expected host tree unavailable", "ok": False}))
                return TREE_UNUSABLE_EXIT
            how = "used"
        source_tree = mirror.source_tree_id(tree.get("source_tree") if tree.get("frozen_snapshot")
                                            else rec.get("source_tree"))
        print(f"dasteam tree: {tree['path']} snapshot {rec['snapshot']} {how}", flush=True)
        tree_prep_record = {"duration_s": round(time.monotonic() - prep_start, 3),
                            "file_count": rec.get("file_count"), "action": how, "ok": True,
                            "source_tree": source_tree,
                            "snapshot_bytes": rec.get("snapshot_bytes"),
                            "source_bytes_copied": rec.get("source_bytes_copied") if how == "synced" else 0}
        if tree.get('persistent'):
            attachment = persistent_attachment_evidence(unit, spec.get('token'), tree.get('persistent_lease'),
                                                         attachment_identity)
            if attachment is not None:
                tree_prep_record['persistent_attachment'] = attachment

    cwd = spec.get("cwd") or os.getcwd()
    os.chdir(cwd)
    cmd = _substitute_jobs(spec["cmd"], int(spec.get("cores", 1)))
    # The job is not the agent session that started the dispatcher: what it submits is credited to
    # the job's submitter (a token from before the spec carried one has none to set). The shard's
    # own queue variables come from its spec only (`SHARD_ENV`).
    env = effective_shard_environment(os.environ, who=spec.get('who'),
                                      explicit=spec.get('env') or {}, source_tree=source_tree)
    if tree_prep_record is not None:
        tree_prep_record["command_start_mono"] = time.monotonic()
        atomic_write_text(prep_path, json.dumps(tree_prep_record))
    os.execvpe(cmd[0], cmd, env)
    return 127  # unreachable


def _read_work_outcome(path: Path) -> tuple[dict[str, Any], str | None]:
    """Read the versioned recipe outcome; absent or invalid is unknown (treated as work)."""
    try:
        if path.stat().st_size > 65536:
            return {}, "outcome.json exceeds 64 KiB"
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}, None
    except (OSError, UnicodeError, ValueError) as exc:
        return {}, f"invalid outcome.json: {exc}"
    if not isinstance(data, dict) or type(data.get("version")) is not int or data["version"] != 1:
        return {}, "invalid outcome.json: unknown or missing version"
    if type(data.get("work_done")) is not bool:
        return {}, "invalid outcome.json: work_done must be a boolean"
    work_done = data["work_done"]
    outcome = {"work_done": work_done}
    if "build_mode" in data:
        mode = data["build_mode"]
        if mode not in ("full", "incremental", "unknown") or (mode != "unknown" and not work_done):
            return {}, "invalid outcome.json: build_mode must be full, incremental or unknown, and known mode requires work_done"
        outcome["build_mode"] = mode
    if "built_modules" in data:
        count = data["built_modules"]
        if type(count) is not int or count < 0 or (count and not work_done):
            return {}, "invalid outcome.json: built_modules must be a nonnegative integer, zero for no work"
        outcome["built_modules"] = count
    return outcome, None


def persist_persistent_stop(spec: dict[str, Any], preparation: object) -> bool:
    """Persist an exact stop proof after the gate has been reaped.

    Callers must have either reaped the gate or read the runner's final receipt,
    which it writes after its last access to the build tree.
    """
    tree, unit = spec["tree"], spec.get("unit")
    lease = tree.get("persistent_lease")
    if not isinstance(lease, dict) or lease.get("boot") != boot_id():
        return False
    attachment = tree.get("cgroup_identity")
    if attachment is None:
        # Older workers only recorded the attachment once source preparation completed.
        evidence = preparation.get("persistent_attachment") if isinstance(preparation, dict) else None
        attachment = evidence.get("cgroup_identity") if isinstance(evidence, dict) else None
        if evidence != persistent_attachment_evidence(unit, spec.get("token"), lease, attachment):
            return False
    if persistent_attachment_evidence(unit, spec.get("token"), lease, attachment) is None:
        return False
    try:
        proof = tree["environment_proof"]
        dest = Path(tree["path"])
        if dest.name != lease["generation"]:
            return False
        held = HeldCgroup.open(unit)
        if held is None:
            return False
        with held:
            if not held.stopped(attachment=attachment):
                return False
            pool = PersistentTreePool(dest.parent, max_trees=proof["pool_limit"])
            return pool.unpin_attempt(generation=lease["generation"], owner=lease["owner"],
                                      token=lease["token"], attempt_token=spec["token"], boot=lease["boot"])
    except (KeyError, OSError, ValueError, UsageError, sqlite3.Error):
        return False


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
    out_dir = (spec.get("env") or {}).get("QUEUE_OUT")
    outcome_path = Path(out_dir) / "outcome.json" if out_dir else None
    outcome_error = None
    if outcome_path is not None:
        try:
            outcome_path.unlink(missing_ok=True)
        except OSError as exc:
            # An old result could otherwise be mistaken for this attempt's outcome.
            outcome_error = f"cannot clear outcome.json: {exc}"
            outcome_path = None
    r_pipe, w_pipe = os.pipe()
    os.set_inheritable(r_pipe, True)

    # This host's NFS client counters at the start, to attribute its metadata latency to the run
    nfs = NfsSampler()
    nfs.sample()
    start_ts = now_ts()
    start_mono = time.monotonic()
    timeout_s = spec.get("timeout_s")
    timed_out = False
    prep_path = Path(str(receipt_path) + ".tree-prep")
    tree_preparation = None
    command_start_mono = None if spec.get("tree") else start_mono
    prep_limit = float(spec.get("tree_prepare_timeout_s", 600.0))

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
    mapped_peak_gib = 0.0
    mapped_complete = True
    mapped_sampled = False
    peak_at_s: float | None = None  # when the sampled peak was reached
    mem_gib_s = 0.0  # memory held, integrated over the run
    last_sample = start_mono
    series = RunSeries()
    cpu_s = 0.0
    exit_code = 1

    try:
        while True:
            if spec.get("tree") and tree_preparation is None:
                try:
                    tree_preparation = json.loads(prep_path.read_text(encoding="utf-8"))
                    command_start_mono = tree_preparation.pop("command_start_mono", None)
                except (OSError, ValueError):
                    pass
            rc = child.poll()
            if rc is not None:
                exit_code = int(rc)
                break
            st = backend.unit_stats(unit, pid=child.pid, pgid=pgid)
            if st.mem_gib > peak_gib:
                peak_gib = st.mem_gib
                peak_at_s = time.monotonic() - start_mono
            if st.pids:
                mapped, complete = mapped_file_sample(st.pids)
                mapped_complete = mapped_complete and complete
                if mapped is not None:
                    mapped_sampled = True
                    mapped_peak_gib = max(mapped_peak_gib, mapped)
            sampled = time.monotonic()
            mem_gib_s += st.mem_gib * (sampled - last_sample)
            last_sample = sampled
            series.add(sampled - start_mono, st.mem_gib, st.cpu_s, st.pid_cpu_s)
            if st.cpu_s > cpu_s:
                cpu_s = st.cpu_s
            if spec.get("tree") and tree_preparation is None and (time.monotonic() - start_mono) >= prep_limit:
                tree_preparation = {"duration_s": round(time.monotonic() - start_mono, 3),
                                    "file_count": None, "ok": False,
                                    "reason": f"tree preparation exceeded {prep_limit:g}s limit"}
                backend.kill_unit(unit, pid=child.pid, pgid=pgid, grace_s=5.0)
                try:
                    child.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                exit_code = TREE_UNUSABLE_EXIT
                break
            if timeout_s is not None and command_start_mono is not None and (time.monotonic() - command_start_mono) >= float(timeout_s):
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
        private_peak_gib = peak_gib
        rss_available = False
        try:
            ru = resource.getrusage(resource.RUSAGE_CHILDREN)
            ru_gib = ru_maxrss_gib(ru.ru_maxrss)
            rss_available = True
            # If mapped memory is unavailable, count all RSS as private: it is conservative.
            private_peak_gib = max(private_peak_gib, ru_gib - mapped_peak_gib
                                   if mapped_sampled and mapped_complete else ru_gib)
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
        # Persistent attempts need the worker to inspect the held cgroup after
        # the runner exits. The worker owns cleanup, even if the attempt fails.
        if not (spec.get('tree') or {}).get('persistent'):
            backend.cleanup_unit(unit)

        sampled_s = last_sample - start_mono
        outcome: dict[str, Any] = {}
        if outcome_path is not None:
            outcome, outcome_error = _read_work_outcome(outcome_path)
        if exit_code != 0 or timed_out or unit_oom or oom_killed:
            outcome.clear()
        if outcome_error:
            try:
                with log_path.open("a", encoding="utf-8") as log:
                    log.write(f"dasteam: {outcome_error}\n")
            except OSError:
                pass
        receipt = {
            "token": spec["token"],
            "work_done": None,
            **outcome,
            "exit_code": exit_code,
            "timed_out": timed_out,
            "unit_oom": unit_oom,
            "oom_killed": oom_killed,
            "wall_s": round(wall_s, 3),
            "peak_gib": round(peak_gib, 4),
            "memory_v1": {"private_peak_gib": round(private_peak_gib, 4),
                          "mapped_peak_gib": round(mapped_peak_gib, 4) if mapped_sampled and mapped_complete else None,
                          "source": ("sampled_only" if not rss_available else
                                     "rss_adjusted" if mapped_sampled and mapped_complete else "rss_conservative")},
            # averaged over the sampled time; a run too short for a sample has none
            "mean_gib": round(min(peak_gib, mem_gib_s / sampled_s), 4) if sampled_s > 0 else None,
            "peak_at_s": None if peak_at_s is None else round(peak_at_s, 2),
            "cpu_s": round(cpu_s, 3),
            "ended_at": now_ts(),
        }
        if spec.get("tree"):
            if tree_preparation is None:
                try:
                    tree_preparation = json.loads(prep_path.read_text(encoding="utf-8"))
                    tree_preparation.pop("command_start_mono", None)
                except (OSError, ValueError):
                    tree_preparation = {"duration_s": round(wall_s, 3), "file_count": None,
                                        "ok": False, "reason": "tree preparation ended without a result"}
            receipt["tree_preparation"] = tree_preparation
        nfs_meta = nfs_meta_overall(nfs.sample())
        if nfs_meta is not None:
            receipt["nfs_meta_ops_s"], receipt["nfs_meta_exec_ms"] = nfs_meta
        series_json = series.to_json()
        if series_json is not None:
            receipt["series"] = series_json
        # All work in the tree is finished. The durable unpin precedes the receipt
        # so a worker restart or receipt acknowledgement cannot lose the stop proof.
        if ((spec.get("tree") or {}).get("persistent") and child.returncode is not None
                and persist_persistent_stop(spec, tree_preparation)):
            backend.cleanup_unit(unit)
        atomic_write_text(receipt_path, json.dumps(receipt))

    return 0


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "_gate":
        raise SystemExit(run_gate(sys.argv[2:]))
    if len(sys.argv) >= 3 and sys.argv[1] == "_run":
        raise SystemExit(run_attempt(sys.argv[2]))
    raise SystemExit(64)
