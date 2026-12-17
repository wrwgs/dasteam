"""Cross-platform host & process metrics (macOS + Linux, native + container cgroup-aware)."""

from __future__ import annotations

import ctypes
import os
import re
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

try:
    import psutil  # type: ignore
except ImportError:  # pragma: no cover
    psutil = None

GIB = 1024.0 ** 3
MIB = 1024.0 ** 2
KIB = 1024.0

# 3-tier non-queue machine sharing floors (from skills/container -> skills/queue)
TIER_FLOORS: dict[str, tuple[float, float, int]] = {
    # tier: (idle_cpu_floor_pct, mem_headroom_floor_gib, starting_nice)
    "high": (25.0, 6.0, 0),
    "medium": (45.0, 10.0, 10),
    "low": (65.0, 16.0, 19),
}


@dataclass(frozen=True)
class DiskSpace:
    free: int
    total: int

    @classmethod
    def sample(cls, path: Path) -> DiskSpace | None:
        """Space available to the current user on the filesystem containing path."""
        try:
            usage = shutil.disk_usage(path)
        except OSError:
            return None
        return cls(usage.free, usage.total) if usage.total > 0 else None

    def summary(self) -> str:
        def size(n: int) -> str:
            if n >= 1024 ** 4:
                return f"{round(n / 1024 ** 4, 1):g}t"
            return f"{n / GIB:.0f}g"

        return f"{size(self.free)}/{size(self.total)} free"


@dataclass
class HostMetrics:
    cores_total: int
    cores_effective: float
    cpu_busy_pct: float
    cpu_idle_pct: float
    runq: int
    mem_total_gib: float
    mem_avail_gib: float
    mem_used_gib: float
    swap_total_gib: float
    swap_used_gib: float
    swap_out_mib_s: float
    pressure_level: str
    boot_id: str
    is_container: bool
    # Breakdown of memory beyond "available" (None where the platform does not expose it):
    # truly free memory, file-content page cache, and reclaimable kernel slab.
    mem_free_gib: float | None = None
    mem_cache_gib: float | None = None
    mem_slab_gib: float | None = None
    # Memory admission may count on: available memory without reclaimable slab, which the
    # kernel may give back far slower than page cache. Defaults to mem_avail_gib.
    mem_headroom_gib: float | None = None

    def __post_init__(self) -> None:
        if self.mem_headroom_gib is None:
            self.mem_headroom_gib = self.mem_avail_gib

    def mem_summary(self) -> str:
        """Compact memory line: `avail/total` plus whatever breakdown the platform exposes."""
        parts = [f"{self.mem_avail_gib:.1f}/{self.mem_total_gib:.1f}G avail"]
        for label, val in (("free", self.mem_free_gib), ("cache", self.mem_cache_gib), ("slab", self.mem_slab_gib)):
            if val is not None:
                parts.append(f"{label} {val:.1f}")
        return " ".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "cores_total": self.cores_total,
            "cores_effective": round(self.cores_effective, 2),
            "cpu_busy_pct": round(self.cpu_busy_pct, 1),
            "cpu_idle_pct": round(self.cpu_idle_pct, 1),
            "runq": self.runq,
            "mem_total_gib": round(self.mem_total_gib, 2),
            "mem_avail_gib": round(self.mem_avail_gib, 2),
            "mem_used_gib": round(self.mem_used_gib, 2),
            "swap_total_gib": round(self.swap_total_gib, 2),
            "swap_used_gib": round(self.swap_used_gib, 2),
            "swap_out_mib_s": round(self.swap_out_mib_s, 2),
            "pressure_level": self.pressure_level,
            "boot_id": self.boot_id,
            "is_container": self.is_container,
            "mem_free_gib": _round_opt(self.mem_free_gib),
            "mem_cache_gib": _round_opt(self.mem_cache_gib),
            "mem_slab_gib": _round_opt(self.mem_slab_gib),
            "mem_headroom_gib": _round_opt(self.mem_headroom_gib),
        }


def _round_opt(v: float | None) -> float | None:
    return None if v is None else round(v, 2)


def is_container() -> bool:
    if sys.platform != "linux":
        return False
    if Path("/.dockerenv").exists() or Path("/run/.containerenv").exists():
        return True
    try:
        cg = Path("/proc/1/cgroup").read_text(encoding="utf-8", errors="replace")
        return any(tok in cg for tok in ("docker", "containerd", "kubepods", "lxc", "podman"))
    except OSError:
        return False


def boot_id() -> str:
    if sys.platform == "linux":
        p = Path("/proc/sys/kernel/random/boot_id")
        try:
            return p.read_text(encoding="utf-8").strip()
        except OSError:
            pass
    elif sys.platform == "darwin":
        try:
            out = subprocess.check_output(
                ["sysctl", "-n", "kern.bootsessionuuid"], text=True, stderr=subprocess.DEVNULL
            ).strip()
            if out:
                return out
        except Exception:
            pass
    if psutil is not None:
        return f"boot-{int(psutil.boot_time())}"
    return "unknown"


def ru_maxrss_gib(ru_maxrss: int | float) -> float:
    """Convert resource.getrusage().ru_maxrss to GiB (bytes on macOS, KiB on Linux)."""
    if sys.platform == "darwin":
        return float(ru_maxrss) / GIB
    return float(ru_maxrss) / (1024.0 * 1024.0)


def _linux_cgroup_cpu_quota(cores_total: int) -> float:
    p = Path("/sys/fs/cgroup/cpu.max")
    try:
        parts = p.read_text(encoding="utf-8").strip().split()
        if len(parts) == 2 and parts[0] != "max":
            quota = int(parts[0])
            period = int(parts[1])
            if quota > 0 and period > 0:
                return min(float(cores_total), quota / period)
    except OSError:
        pass
    return float(cores_total)


def _linux_cgroup_mem() -> dict[str, float] | None:
    """Return the container's cgroup v2 memory view if it has a finite memory.max, else None.

    Keys: `limit`, `avail` (memory.max - memory.current, which charges the cgroup's own page
    cache and slab as used), and, from memory.stat, `cache` (file) and `slab` (slab_reclaimable).
    """
    root = Path("/sys/fs/cgroup")
    try:
        max_s = (root / "memory.max").read_text(encoding="utf-8").strip()
        if max_s == "max":
            return None
        lim = int(max_s) / GIB
        cur = int((root / "memory.current").read_text(encoding="utf-8").strip()) / GIB
    except (OSError, ValueError):
        return None
    out = {"limit": lim, "avail": max(0.0, lim - cur)}
    try:
        for line in (root / "memory.stat").read_text(encoding="utf-8").splitlines():
            k, _, v = line.partition(" ")
            if k == "file":
                out["cache"] = int(v) / GIB
            elif k == "slab_reclaimable":
                out["slab"] = int(v) / GIB
    except (OSError, ValueError):
        pass
    return out


def linux_memory(mi: dict[str, float], cg: dict[str, float] | None) -> dict[str, float | None]:
    """Combine /proc/meminfo (GiB) and an optional cgroup view into the HostMetrics memory fields.

    `headroom` is MemAvailable without SReclaimable: the kernel counts reclaimable slab as
    available, but under pressure it gives slab back far slower than page cache, so admitting
    work against it lets free memory reach zero. A cgroup's `avail` already charges its own
    cache and slab as used, so it caps both `avail` and `headroom` unchanged.
    """
    tot = mi.get("MemTotal", 0.0)
    avail = mi.get("MemAvailable", mi.get("MemFree", 0.0))
    free = mi.get("MemFree")
    cache: float | None = None
    if "Active(file)" in mi and "Inactive(file)" in mi:
        cache = mi["Active(file)"] + mi["Inactive(file)"]
    slab = mi.get("SReclaimable")
    headroom = max(0.0, avail - (slab or 0.0))
    if cg is not None:
        tot = min(tot, cg["limit"]) if tot else cg["limit"]
        avail = min(avail, cg["avail"])
        headroom = min(headroom, cg["avail"])
        free = min(free, cg["avail"]) if free is not None else cg["avail"]
        cache = cg.get("cache")
        slab = cg.get("slab")
    return {
        "total": tot,
        "avail": avail,
        "used": max(0.0, tot - avail),
        "free": free,
        "cache": cache,
        "slab": slab,
        "headroom": headroom,
    }


def _linux_proc_stat() -> tuple[int, int, int]:
    """Return (busy_ticks, total_ticks, procs_running) from /proc/stat."""
    busy = 0
    total = 0
    runq = 0
    try:
        for line in Path("/proc/stat").read_text(encoding="utf-8").splitlines():
            if line.startswith("cpu "):
                vals = [int(x) for x in line.split()[1:9]]
                while len(vals) < 8:
                    vals.append(0)
                idle = vals[3] + vals[4]
                total = sum(vals)
                busy = total - idle
            elif line.startswith("procs_running "):
                runq = int(line.split()[1])
    except OSError:
        pass
    return busy, total, runq


def _linux_meminfo() -> dict[str, float]:
    out: dict[str, float] = {}
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if len(parts) >= 2:
                k = parts[0].rstrip(":")
                out[k] = float(parts[1]) / (1024.0 * 1024.0)  # KiB -> GiB
    except OSError:
        pass
    return out


def linux_mem_breakdown() -> dict[str, float] | None:
    """Detailed host memory breakdown (GiB) from /proc/meminfo on Linux, or None elsewhere."""
    if sys.platform != "linux":
        return None
    mi = _linux_meminfo()
    if not mi:
        return None
    out: dict[str, float] = {}
    if "AnonPages" in mi:
        out["anon"] = round(mi["AnonPages"], 2)
    if "Active(file)" in mi and "Inactive(file)" in mi:
        out["file"] = round(mi["Active(file)"] + mi["Inactive(file)"], 2)
    if "Mapped" in mi:
        out["mapped"] = round(mi["Mapped"], 2)
    if "SReclaimable" in mi:
        out["slab_recl"] = round(mi["SReclaimable"], 2)
    if "SUnreclaim" in mi:
        out["slab_unrecl"] = round(mi["SUnreclaim"], 2)
    if "PageTables" in mi:
        out["pagetables"] = round(mi["PageTables"], 2)
    if "SwapTotal" in mi and "SwapFree" in mi:
        out["swap_used"] = round(max(0.0, mi["SwapTotal"] - mi["SwapFree"]), 2)
    return out or None


def _linux_pswpout_bytes() -> float:
    page_sz = os.sysconf("SC_PAGE_SIZE") if hasattr(os, "sysconf") else 4096
    try:
        for line in Path("/proc/vmstat").read_text(encoding="utf-8").splitlines():
            if line.startswith("pswpout "):
                return float(line.split()[1]) * page_sz
    except OSError:
        pass
    return 0.0


def _linux_psi_level() -> str:
    p = Path("/proc/pressure/memory")
    try:
        text = p.read_text(encoding="utf-8")
        m = re.search(r"some\s+avg10=([0-9.]+)", text)
        if m:
            v = float(m.group(1))
            if v >= 20.0:
                return "critical"
            if v >= 5.0:
                return "warn"
            return "normal"
    except OSError:
        pass
    return "normal"


def _darwin_vm_stat() -> dict[str, float | None]:
    """Return macOS memory fields (GiB) via sysctl + vm_stat (psutil for `avail` when present).

    `free` is free + speculative pages and `cache` is file-backed pages; macOS has no
    reclaimable-slab counter, so `slab` is None and `headroom` equals `avail`.
    """
    total_b = 0
    try:
        total_b = int(
            subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True).strip()
        )
    except Exception:
        pass
    total_gib = total_b / GIB if total_b else 0.0
    pages: dict[str, int] = {}
    page_sz = 16384
    try:
        out = subprocess.check_output(["vm_stat"], text=True)
        m_ps = re.search(r"page size of (\d+) bytes", out)
        page_sz = int(m_ps.group(1)) if m_ps else page_sz
        for line in out.splitlines():
            m = re.match(r"Pages\s+([^:]+):\s+(\d+)\.", line.strip())
            if m:
                pages[m.group(1).strip().lower()] = int(m.group(2))
            m = re.match(r"File-backed pages:\s+(\d+)\.", line.strip())
            if m:
                pages["file-backed"] = int(m.group(1))
    except Exception:
        pass

    def _gib(*keys: str) -> float:
        return sum(pages.get(k, 0) for k in keys) * page_sz / GIB

    free = _gib("free", "speculative") if pages else None
    cache = _gib("file-backed") if "file-backed" in pages else None
    if psutil is not None:
        vm = psutil.virtual_memory()
        total_gib, avail_gib = vm.total / GIB, vm.available / GIB
    elif pages:
        avail_gib = _gib("free", "inactive", "speculative", "purgeable")
    else:
        avail_gib = 0.0
    return {
        "total": total_gib,
        "avail": avail_gib,
        "used": max(0.0, total_gib - avail_gib),
        "free": free,
        "cache": cache,
        "slab": None,
        "headroom": avail_gib,
    }


def _darwin_pressure_level() -> str:
    try:
        out = subprocess.check_output(
            ["sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        lvl = int(out)
        if lvl >= 4:
            return "critical"
        if lvl >= 2:
            return "warn"
        return "normal"
    except Exception:
        return "normal"


class HostSampler:
    """Stateful sampler computing accurate CPU busy % and swap-out MiB/s across ticks."""

    def __init__(self) -> None:
        self._prev_t: float | None = None
        self._prev_busy: float = 0.0
        self._prev_total: float = 0.0
        self._prev_sout: float = 0.0
        self._boot_id = boot_id()
        self._container = is_container()

    def _read_cpu_raw(self) -> tuple[float, float, int]:
        if sys.platform == "linux":
            b, t, rq = _linux_proc_stat()
            if t > 0:
                return float(b), float(t), rq
        if psutil is not None:
            ct = psutil.cpu_times()
            idle = float(getattr(ct, "idle", 0.0)) + float(getattr(ct, "iowait", 0.0))
            tot = sum(float(v) for v in ct)
            rq = int(round(os.getloadavg()[0])) if hasattr(os, "getloadavg") else 0
            return max(0.0, tot - idle), tot, rq
        rq = int(round(os.getloadavg()[0])) if hasattr(os, "getloadavg") else 0
        return 0.0, 0.0, rq

    def _read_sout_bytes(self) -> float:
        if sys.platform == "linux":
            return _linux_pswpout_bytes()
        if psutil is not None:
            try:
                return float(psutil.swap_memory().sout)
            except Exception:
                return 0.0
        return 0.0

    def sample(self, interval_s: float = 0.0) -> HostMetrics:
        if self._prev_t is None or interval_s > 0:
            self._prev_busy, self._prev_total, _ = self._read_cpu_raw()
            self._prev_sout = self._read_sout_bytes()
            self._prev_t = time.monotonic()
            if interval_s > 0:
                time.sleep(interval_s)

        now = time.monotonic()
        dt = max(0.05, now - (self._prev_t or now))
        busy, total, runq = self._read_cpu_raw()
        sout = self._read_sout_bytes()

        d_tot = total - self._prev_total
        d_busy = busy - self._prev_busy
        if d_tot > 0:
            busy_pct = max(0.0, min(100.0, 100.0 * d_busy / d_tot))
        elif psutil is not None:
            busy_pct = float(psutil.cpu_percent(interval=None))
        else:
            busy_pct = 0.0
        idle_pct = max(0.0, 100.0 - busy_pct)

        sout_mib_s = max(0.0, (sout - self._prev_sout) / MIB / dt)

        self._prev_busy, self._prev_total, self._prev_sout, self._prev_t = busy, total, sout, now

        cores_total = os.cpu_count() or 1
        cores_eff = _linux_cgroup_cpu_quota(cores_total) if sys.platform == "linux" else float(cores_total)

        mem: dict[str, float | None] = {"free": None, "cache": None, "slab": None, "headroom": None}
        if sys.platform == "linux":
            mi = _linux_meminfo()
            mem = linux_memory(mi, _linux_cgroup_mem())
            swap_tot = mi.get("SwapTotal", 0.0)
            swap_used = max(0.0, swap_tot - mi.get("SwapFree", 0.0))
            pressure = _linux_psi_level()
        elif sys.platform == "darwin":
            mem = _darwin_vm_stat()
            if psutil is not None:
                sm = psutil.swap_memory()
                swap_tot, swap_used = sm.total / GIB, sm.used / GIB
            else:
                swap_tot, swap_used = 0.0, 0.0
            pressure = _darwin_pressure_level()
        else:
            if psutil is not None:
                vm = psutil.virtual_memory()
                sm = psutil.swap_memory()
                mem.update(total=vm.total / GIB, avail=vm.available / GIB, used=(vm.total - vm.available) / GIB)
                swap_tot, swap_used = sm.total / GIB, sm.used / GIB
            else:
                mem.update(total=0.0, avail=0.0, used=0.0)
                swap_tot = swap_used = 0.0
            pressure = "normal"

        if sout_mib_s >= 16.0 and pressure == "normal":
            pressure = "warn"

        return HostMetrics(
            cores_total=cores_total,
            cores_effective=cores_eff,
            cpu_busy_pct=busy_pct,
            cpu_idle_pct=idle_pct,
            runq=runq,
            mem_total_gib=float(mem["total"] or 0.0),
            mem_avail_gib=float(mem["avail"] or 0.0),
            mem_used_gib=float(mem["used"] or 0.0),
            swap_total_gib=swap_tot,
            swap_used_gib=swap_used,
            swap_out_mib_s=sout_mib_s,
            pressure_level=pressure,
            boot_id=self._boot_id,
            is_container=self._container,
            mem_free_gib=mem["free"],
            mem_cache_gib=mem["cache"],
            mem_slab_gib=mem["slab"],
            mem_headroom_gib=mem["headroom"],
        )


# ------------------------------------------------------------------
# NFS client per-op latency (Linux /proc/self/mountstats)
# ------------------------------------------------------------------

MOUNTSTATS_PATH = Path("/proc/self/mountstats")
NFS_FSTYPES = frozenset({"nfs", "nfs4"})
# Op groups summarized per mount, in output order: `read` and `write` are the data transfer ops
# (`NFS_DATA_OPS`); `meta` is every other op except `NFS_UNGROUPED_OPS`, i.e. the namespace,
# attribute, open/close and session ops a process start or `git status` waits on. Defined by
# complement because op names differ across NFS v3, v4 and v4.2 (OPEN_NOATTR, LOOKUPP, ...).
NFS_OP_GROUPS: tuple[str, ...] = ("meta", "read", "write")
NFS_DATA_OPS: dict[str, str] = {"READ": "read", "READ_PLUS": "read", "WRITE": "write", "COMMIT": "write"}
NFS_UNGROUPED_OPS = frozenset({"NULL"})  # the no-op ping, not work any process waits on


def nfs_op_group(op: str) -> str | None:
    """The `NFS_OP_GROUPS` group an NFS client op counts toward, or None for an ungrouped op."""
    if op in NFS_UNGROUPED_OPS:
        return None
    return NFS_DATA_OPS.get(op, "meta")


# Per-op counter columns kept: ops trans timeouts bytes_sent bytes_recv queue_ms rtt_ms execute_ms
_NFS_COLS = 8
_NFS_OPS, _NFS_RTT, _NFS_EXEC = 0, 6, 7
_NFS_OP_LINE = re.compile(r"([A-Z][A-Z0-9_]*):\s+(.*)")
_MOUNT_ESCAPE = re.compile(r"\\([0-7]{3})")

# mount point -> op name -> cumulative counters (the first `_NFS_COLS` columns)
NfsCounters = dict[str, dict[str, tuple[int, ...]]]


def parse_mountstats(text: str) -> NfsCounters | None:
    """Cumulative per-op NFS client counters by mount point from `/proc/self/mountstats` text.

    Only nfs/nfs4 mounts are kept; the errors column of newer kernels is dropped. A mount whose
    counters equal an earlier mount's (a bind mount of the same superblock) is listed once, under
    the first mount point. None when the text has no `device` line or an op line does not parse."""
    mounts: list[tuple[str, dict[str, tuple[int, ...]]]] = []
    any_device = False
    ops: dict[str, tuple[int, ...]] | None = None  # the current NFS mount's ops
    in_ops = False
    for line in text.splitlines():
        if line.startswith("device "):
            any_device = True
            in_ops = False
            ops = None
            # device <dev> mounted on <mount point> with fstype <type> [statvers=<v>]
            parts = line.split()
            if len(parts) < 8 or parts[2:4] != ["mounted", "on"] or parts[5:7] != ["with", "fstype"]:
                return None
            if parts[7] in NFS_FSTYPES:
                ops = {}
                mounts.append((_MOUNT_ESCAPE.sub(lambda m: chr(int(m.group(1), 8)), parts[4]), ops))
            continue
        if ops is None:
            continue
        s = line.strip()
        if s == "per-op statistics":
            in_ops = True
            continue
        if not in_ops or not s:
            continue
        m = _NFS_OP_LINE.fullmatch(s)
        if m is None:
            return None
        vals = m.group(2).split()
        if len(vals) < _NFS_COLS or not all(v.isdigit() for v in vals[:_NFS_COLS]):
            return None
        ops[m.group(1)] = tuple(int(v) for v in vals[:_NFS_COLS])
    if not any_device:
        return None
    out: NfsCounters = {}
    seen: set[tuple[tuple[str, tuple[int, ...]], ...]] = set()
    for mp, mops in mounts:
        key = tuple(sorted(mops.items()))
        if mops and key in seen:
            continue
        seen.add(key)
        out.setdefault(mp, mops)
    return out


def _nfs_op_deltas(
    prev: dict[str, tuple[int, ...]], cur: dict[str, tuple[int, ...]]
) -> dict[str, tuple[int, ...]] | None:
    """Per-op counter increase; None when any counter went backwards (the mount was replaced)."""
    out: dict[str, tuple[int, ...]] = {}
    zero = (0,) * _NFS_COLS
    for op, c in cur.items():
        d = tuple(a - b for a, b in zip(c, prev.get(op, zero)))
        if any(x < 0 for x in d):
            return None
        out[op] = d
    return out


def nfs_interval_summary(prev: NfsCounters, cur: NfsCounters, dt_s: float) -> dict[str, dict[str, Any]] | None:
    """NFS client activity between two snapshots, per mount point: `ops_s` (all ops per second)
    and, for each group of `NFS_OP_GROUPS` (`nfs_op_group`) with ops in the interval, `{ops_s, rtt_ms, exec_ms}`:
    its ops per second and the mean round-trip and execute (queue + round trip: what the
    calling process waits) milliseconds per op. Mounts new since `prev`, whose counters went
    backwards, or without ops in the interval are skipped; None when none is left."""
    if dt_s <= 0:
        return None
    out: dict[str, dict[str, Any]] = {}
    for mp, ops in cur.items():
        if mp not in prev:
            continue
        d = _nfs_op_deltas(prev[mp], ops)
        if d is None:
            continue
        total = sum(v[_NFS_OPS] for v in d.values())
        if total <= 0:
            continue
        entry: dict[str, Any] = {"ops_s": round(total / dt_s, 2)}
        sums: dict[str, list[int]] = {}  # group -> [ops, rtt_ms, execute_ms]
        for op, v in d.items():
            group = nfs_op_group(op)
            if group is not None:
                acc = sums.setdefault(group, [0, 0, 0])
                acc[0] += v[_NFS_OPS]
                acc[1] += v[_NFS_RTT]
                acc[2] += v[_NFS_EXEC]
        for group in NFS_OP_GROUPS:
            n, rtt, exe = sums.get(group, (0, 0, 0))
            if n <= 0:
                continue
            entry[group] = {"ops_s": round(n / dt_s, 2), "rtt_ms": round(rtt / n, 2), "exec_ms": round(exe / n, 2)}
        out[mp] = entry
    return out or None


def nfs_meta_overall(summary: dict[str, dict[str, Any]] | None) -> tuple[float, float] | None:
    """Metadata ops per second summed over all mounts of an `nfs_interval_summary` and their mean
    execute milliseconds (weighted by ops), or None without metadata ops."""
    if not summary:
        return None
    ops_s = 0.0
    weighted = 0.0
    for entry in summary.values():
        meta = entry.get("meta") if isinstance(entry, dict) else None
        if not isinstance(meta, dict):
            continue
        n = float(meta.get("ops_s") or 0.0)
        ops_s += n
        weighted += n * float(meta.get("exec_ms") or 0.0)
    if ops_s <= 0.0:
        return None
    return round(ops_s, 2), round(weighted / ops_s, 2)


class NfsSampler:
    """Stateful NFS client sampler: each `sample()` summarizes the ops since the previous one
    (`nfs_interval_summary`). None on the first call, off Linux, and when mountstats is missing
    or does not parse; it never raises. `path` and `clock` are for tests."""

    def __init__(self, path: Path | None = None, clock: Callable[[], float] = time.monotonic) -> None:
        self._path = path
        self._clock = clock
        self._prev: tuple[float, NfsCounters] | None = None

    def read(self) -> NfsCounters | None:
        if self._path is None and sys.platform != "linux":
            return None
        try:
            text = (self._path or MOUNTSTATS_PATH).read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None
        return parse_mountstats(text)

    def sample(self) -> dict[str, dict[str, Any]] | None:
        cur = self.read()
        now = self._clock()
        prev = self._prev
        self._prev = None if cur is None else (now, cur)
        if cur is None or prev is None:
            return None
        return nfs_interval_summary(prev[1], cur, now - prev[0])


# ------------------------------------------------------------------
# Per-process private memory footprint (Linux RssAnon+Shmem+Swap; macOS ri_phys_footprint)
# ------------------------------------------------------------------

class _RusageInfoV4(ctypes.Structure):
    # macOS <sys/resource.h> struct rusage_info_v4 (296 bytes on 64-bit)
    _fields_ = [
        ("ri_uuid", ctypes.c_uint8 * 16),
        ("ri_user_time", ctypes.c_uint64),
        ("ri_system_time", ctypes.c_uint64),
        ("ri_pkg_idle_wkups", ctypes.c_uint64),
        ("ri_interrupt_wkups", ctypes.c_uint64),
        ("ri_pageins", ctypes.c_uint64),
        ("ri_wired_size", ctypes.c_uint64),
        ("ri_resident_size", ctypes.c_uint64),
        ("ri_phys_footprint", ctypes.c_uint64),
        ("ri_proc_start_abstime", ctypes.c_uint64),
        ("ri_proc_exit_abstime", ctypes.c_uint64),
        ("ri_child_user_time", ctypes.c_uint64),
        ("ri_child_system_time", ctypes.c_uint64),
        ("ri_child_pkg_idle_wkups", ctypes.c_uint64),
        ("ri_child_interrupt_wkups", ctypes.c_uint64),
        ("ri_child_pageins", ctypes.c_uint64),
        ("ri_child_elapsed_abstime", ctypes.c_uint64),
        ("ri_diskio_bytesread", ctypes.c_uint64),
        ("ri_diskio_byteswritten", ctypes.c_uint64),
        ("ri_cpu_time_qos_default", ctypes.c_uint64),
        ("ri_cpu_time_qos_maintenance", ctypes.c_uint64),
        ("ri_cpu_time_qos_background", ctypes.c_uint64),
        ("ri_cpu_time_qos_utility", ctypes.c_uint64),
        ("ri_cpu_time_qos_legacy", ctypes.c_uint64),
        ("ri_cpu_time_qos_user_initiated", ctypes.c_uint64),
        ("ri_cpu_time_qos_user_interactive", ctypes.c_uint64),
        ("ri_billed_system_time", ctypes.c_uint64),
        ("ri_serviced_system_time", ctypes.c_uint64),
        ("ri_logical_writes", ctypes.c_uint64),
        ("ri_lifetime_max_phys_footprint", ctypes.c_uint64),
        ("ri_instructions", ctypes.c_uint64),
        ("ri_cycles", ctypes.c_uint64),
        ("ri_billed_energy", ctypes.c_uint64),
        ("ri_serviced_energy", ctypes.c_uint64),
        ("ri_interval_max_phys_footprint", ctypes.c_uint64),
        ("ri_runnable_time", ctypes.c_uint64),
    ]


_LIBPROC: Any = None


def _darwin_phys_footprint_gib(pid: int) -> float | None:
    global _LIBPROC
    if sys.platform != "darwin":
        return None
    try:
        if _LIBPROC is None:
            _LIBPROC = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
            _LIBPROC.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
            _LIBPROC.proc_pid_rusage.restype = ctypes.c_int
        info = _RusageInfoV4()
        rc = _LIBPROC.proc_pid_rusage(int(pid), 4, ctypes.byref(info))
        if rc == 0:
            return float(info.ri_phys_footprint) / GIB
    except Exception:
        pass
    return None


def proc_mapped_file_gib(pid: int) -> float | None:
    """File-backed resident memory of one Linux process, or None when unavailable.

    A missing measurement is not zero: the caller must retain a conservative fallback.
    """
    if sys.platform != "linux":
        return None
    try:
        for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("RssFile:"):
                return float(line.split()[1]) / (1024.0 * 1024.0)
    except (OSError, ValueError, IndexError):
        pass
    return None


def _status_has_no_address_space(pid: int) -> bool:
    """True when `/proc/<pid>/status` is readable and carries no memory fields.

    The kernel omits those fields when the task has no mm: it has dropped its address
    space on the way out, or it is a kernel thread. Either maps no files. A failed or
    empty read does not prove that, so it is not this case.
    """
    try:
        lines = Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return False
    saw_task = False
    for line in lines:
        if line.startswith(("Vm", "Rss")):
            return False
        if line.startswith(("Name:", "State:")):
            saw_task = True
    return saw_task


def proc_gone_or_zombie(pid: int) -> bool:
    """True when a pid needs no mapped sample.

    That is a process which no longer exists, a zombie, or a live task whose status is
    readable and has no memory fields. The last has no address space, so it maps no
    files and is skipped like a zombie. A failed read is not this case: the process
    may still map files.
    """
    if sys.platform == "linux":
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
            end = stat.rfind(")")
            if end >= 0:
                fields = stat[end + 1 :].split()
                if fields and fields[0] in ("Z", "X"):
                    return True
        except OSError:
            pass
        if _status_has_no_address_space(pid):
            return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except (PermissionError, OSError):
        pass
    return False


def mapped_file_sample(pids: list[int]) -> tuple[float | None, bool]:
    """Largest mapped sample and completeness.

    A pid that is gone, a zombie, or has no address space needs no sample. An
    inaccessible live process makes the sample incomplete. An empty or entirely
    skipped set is complete but supplies no measurement.
    """
    largest: float | None = None
    for pid in pids:
        value = proc_mapped_file_gib(pid)
        if value is None:
            if proc_gone_or_zombie(pid):
                continue
            return None, False
        largest = value if largest is None else max(largest, value)
    return largest, True


def proc_private_gib(pid: int) -> float:
    """Measure private anonymous (+shmem+swap/compressed) footprint of one PID in GiB."""
    if sys.platform == "linux":
        try:
            text = Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace")
            kib = 0.0
            found = False
            for line in text.splitlines():
                if line.startswith(("RssAnon:", "RssShmem:", "VmSwap:")):
                    parts = line.split()
                    if len(parts) >= 2:
                        kib += float(parts[1])
                        found = True
            if found:
                return kib / (1024.0 * 1024.0)
        except OSError:
            return 0.0
    elif sys.platform == "darwin":
        fp = _darwin_phys_footprint_gib(pid)
        if fp is not None:
            return fp

    if psutil is not None:
        try:
            p = psutil.Process(pid)
            try:
                return float(p.memory_full_info().uss) / GIB
            except (psutil.AccessDenied, AttributeError):
                return float(p.memory_info().rss) / GIB
        except Exception:
            return 0.0
    return 0.0


def _linux_proc_table() -> list[tuple[int, int, int, str]] | None:
    """Zero-fork `(pid, ppid, pgid, comm)` scan from `/proc/<pid>/stat` on Linux, or None."""
    proc = Path("/proc")
    if sys.platform != "linux" or not proc.is_dir():
        return None
    rows: list[tuple[int, int, int, str]] = []
    try:
        entries = list(proc.iterdir())
    except OSError:
        return None
    for entry in entries:
        name = entry.name
        if not name.isdigit():
            continue
        try:
            raw = (entry / "stat").read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        lp = raw.find("(")
        rp = raw.rfind(")")
        if lp < 0 or rp <= lp:
            continue
        comm = raw[lp + 1 : rp]
        rest = raw[rp + 2 :].split()
        if len(rest) >= 3:
            try:
                rows.append((int(name), int(rest[1]), int(rest[2]), comm))
            except ValueError:
                continue
    return rows


def process_table() -> list[tuple[int, int, int, str]]:
    """(pid, ppid, pgid, command name) of every visible process (zero-fork /proc on Linux, `ps` elsewhere)."""
    linux_rows = _linux_proc_table()
    if linux_rows is not None:
        return linux_rows
    try:
        out = subprocess.check_output(["ps", "-axo", "pid=,ppid=,pgid=,comm="], text=True, stderr=subprocess.DEVNULL, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return []
    rows = []
    for line in out.splitlines():
        parts = line.split(None, 3)
        if len(parts) == 4 and parts[0].isdigit() and parts[1].isdigit() and parts[2].isdigit():
            rows.append((int(parts[0]), int(parts[1]), int(parts[2]), os.path.basename(parts[3].strip())))
    return rows


def named_tree_pids(
    names: set[str], *, exclude_pgids: set[int] | None = None, table: list[tuple[int, int, int, str]] | None = None
) -> set[int]:
    """The processes named `names` and all their descendants, skipping processes in
    `exclude_pgids` (with their subtrees). Linux truncates command names to 15 characters,
    so names compare on their first 15."""
    if not names:
        return set()
    rows = process_table() if table is None else table
    want = {n[:15] for n in names}
    excluded = exclude_pgids or set()
    children: dict[int, list[int]] = {}
    for pid, ppid, _, _ in rows:
        children.setdefault(ppid, []).append(pid)
    pgid_of = {pid: pgid for pid, _, pgid, _ in rows}
    seen: set[int] = set()
    stack = [pid for pid, _, pgid, comm in rows if comm[:15] in want and pgid not in excluded]
    while stack:
        pid = stack.pop()
        if pid in seen or pgid_of.get(pid) in excluded:
            continue
        seen.add(pid)
        stack.extend(children.get(pid, []))
    return seen


def named_process_trees(
    names: set[str], *, exclude_pgids: set[int] | None = None, table: list[tuple[int, int, int, str]] | None = None
) -> dict[int, set[int]]:
    """Each process named `names` whose ancestors are not also named, with all its descendants
    (one entry per server), skipping processes in `exclude_pgids`."""
    rows = process_table() if table is None else table
    want = {n[:15] for n in names}
    excluded = exclude_pgids or set()
    parent = {pid: ppid for pid, ppid, _, _ in rows}
    named = {pid for pid, _, pgid, comm in rows if comm[:15] in want and pgid not in excluded}

    def has_named_ancestor(pid: int) -> bool:
        seen: set[int] = set()
        cur = parent.get(pid)
        while cur and cur not in seen:
            if cur in named:
                return True
            seen.add(cur)
            cur = parent.get(cur)
        return False

    trees: dict[int, set[int]] = {}
    for root in sorted(p for p in named if not has_named_ancestor(p)):
        trees[root] = _descendants_of(root, rows, excluded)
    return trees


def _descendants_of(root: int, rows: list[tuple[int, int, int, str]], excluded: set[int]) -> set[int]:
    children: dict[int, list[int]] = {}
    pgid_of = {pid: pgid for pid, _, pgid, _ in rows}
    for pid, ppid, _, _ in rows:
        children.setdefault(ppid, []).append(pid)
    out: set[int] = set()
    stack = [root]
    while stack:
        pid = stack.pop()
        if pid in out or pgid_of.get(pid) in excluded:
            continue
        out.add(pid)
        stack.extend(children.get(pid, []))
    return out


def named_tree_private_gib(
    names: set[str], *, exclude_pgids: set[int] | None = None, table: list[tuple[int, int, int, str]] | None = None
) -> float:
    """Private memory of the processes `named_tree_pids` finds."""
    return sum(proc_private_gib(pid) for pid in named_tree_pids(names, exclude_pgids=exclude_pgids, table=table))


def proc_cpu_seconds(pid: int) -> float:
    if psutil is not None:
        try:
            t = psutil.Process(pid).cpu_times()
            return float(t.user + t.system)
        except Exception:
            return 0.0
    if sys.platform == "linux":
        try:
            st = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
            rparen = st.rfind(")")
            fields = st[rparen + 2 :].split()
            utime = int(fields[11])
            stime = int(fields[12])
            ticks = os.sysconf("SC_CLK_TCK")
            return (utime + stime) / float(ticks)
        except Exception:
            return 0.0
    return 0.0


def recommend_concurrency(
    tier: str, metrics: HostMetrics, *, mem_per_job_gib: float = 2.0
) -> dict[str, Any]:
    """Portable 3-tier sizing for work outside a project queue (`dasteam load --tier`)."""
    t = tier.lower()
    if t not in TIER_FLOORS:
        raise ValueError(f"invalid tier {tier!r} (expected high|medium|low)")
    idle_floor, mem_floor, nice_val = TIER_FLOORS[t]
    reasons: list[str] = []
    headroom = float(metrics.mem_headroom_gib or 0.0)
    if headroom < mem_floor:
        reasons.append(f"mem headroom {headroom:.1f}G < {mem_floor:.0f}G")
    if metrics.pressure_level == "critical" or metrics.swap_out_mib_s >= 16.0:
        reasons.append(f"swap/pressure ({metrics.pressure_level}, {metrics.swap_out_mib_s:.1f} MiB/s)")
    if metrics.cpu_idle_pct < idle_floor:
        reasons.append(f"idle {metrics.cpu_idle_pct:.0f}% < {idle_floor:.0f}%")

    if reasons:
        return {
            "status": "backoff",
            "tier": t,
            "max_jobs": 0,
            "nice": nice_val,
            "reasons": reasons,
            "metrics": metrics.to_dict(),
        }

    cpu_spare = max(1, int((metrics.cpu_idle_pct - idle_floor) * metrics.cores_effective / 100.0))
    mem_spare = max(1, int((headroom - mem_floor) / max(0.5, mem_per_job_gib)))
    max_jobs = max(1, min(cpu_spare, mem_spare))
    return {
        "status": "ok",
        "tier": t,
        "max_jobs": max_jobs,
        "nice": nice_val,
        "reasons": [],
        "metrics": metrics.to_dict(),
    }
