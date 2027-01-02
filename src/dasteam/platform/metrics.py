# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Cross-platform host & process metrics (macOS + Linux, native + container cgroup-aware)."""

from __future__ import annotations

import ctypes
import os
import platform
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
    swap_used_gib: float | None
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
    # The kernel's own reclaimable slab, shown only. A container's cgroup counts none where the kernel
    # does not account its memory per cgroup (`cgroup.memory=nokmem`), so this is the whole kernel's.
    mem_kernel_slab_gib: float | None = None
    compressor_gib: float | None = None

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
            "swap_used_gib": _round_opt(self.swap_used_gib),
            "compressor_gib": _round_opt(self.compressor_gib),
            "swap_out_mib_s": round(self.swap_out_mib_s, 2),
            "pressure_level": self.pressure_level,
            "boot_id": self.boot_id,
            "is_container": self.is_container,
            "mem_free_gib": _round_opt(self.mem_free_gib),
            "mem_cache_gib": _round_opt(self.mem_cache_gib),
            "mem_slab_gib": _round_opt(self.mem_slab_gib),
            "mem_headroom_gib": _round_opt(self.mem_headroom_gib),
            "mem_kernel_slab_gib": _round_opt(self.mem_kernel_slab_gib),
        }


def _round_opt(v: float | None) -> float | None:
    return None if v is None else round(v, 2)


def machine_metric_fields(metrics: HostMetrics, disk: DiskSpace | None) -> dict[str, Any]:
    """One machine's dashboard/host and worker-heartbeat metrics, with the same meanings and rounding.

    `mem_used_gib` excludes reclaimable slab, as the host's existing memory breakdown does. A disk that
    cannot be sampled is unavailable, not free space zero. Offline filtering decides later what is stale.
    """
    headroom = metrics.mem_headroom_gib if metrics.mem_headroom_gib is not None else metrics.mem_avail_gib
    return {
        "cpu_busy_pct": round(metrics.cpu_busy_pct, 1),
        "cores_effective": round(metrics.cores_effective, 2),
        "runq": metrics.runq,
        "mem_used_gib": round(max(0.0, metrics.mem_total_gib - headroom - (metrics.mem_slab_gib or 0.0)), 2),
        "mem_total_gib": round(metrics.mem_total_gib, 2),
        "mem_avail_gib": round(metrics.mem_avail_gib, 2),
        "mem_headroom_gib": round(headroom, 2),
        "mem_slab_gib": _round_opt(metrics.mem_slab_gib),
        "mem_kernel_slab_gib": _round_opt(metrics.mem_kernel_slab_gib),
        "swap_out_mib_s": round(metrics.swap_out_mib_s, 2),
        "disk_free_bytes": disk.free if disk else None,
        "disk_total_bytes": disk.total if disk else None,
        "disk_summary": disk.summary() if disk else None,
    }


def is_container() -> bool:
    if sys.platform != "linux":
        return False
    try:
        if Path("/.dockerenv").exists() or Path("/run/.containerenv").exists():
            return True
    except OSError:
        pass
    try:
        cg = Path("/proc/1/cgroup").read_text(encoding="utf-8", errors="replace")
        return any(tok in cg for tok in ("docker", "containerd", "kubepods", "lxc", "podman"))
    except OSError:
        return False


def platform_id() -> str:
    """The system and machine architecture this process runs on (`Linux-x86_64`, `Darwin-arm64`):
    build outputs made on one platform serve only another of the same."""
    return f"{platform.system()}-{platform.machine()}"


def cpu_model() -> str | None:
    """The CPU's model name (`/proc/cpuinfo` on Linux, `machdep.cpu.brand_string` on macOS); None
    where the system names none (Linux on arm64)."""
    if sys.platform == "linux":
        try:
            with open("/proc/cpuinfo", encoding="utf-8", errors="replace") as f:
                for line in f:
                    key, _, value = line.partition(":")
                    if key.strip() == "model name":
                        return value.strip() or None
        except OSError:
            return None
    if sys.platform == "darwin":
        try:
            buf = ctypes.create_string_buffer(256)
            size = ctypes.c_size_t(ctypes.sizeof(buf))
            if _darwin_libsystem().sysctlbyname(b"machdep.cpu.brand_string", buf, ctypes.byref(size), None, 0) == 0:
                return buf.value.decode("utf-8", errors="replace").strip() or None
        except (OSError, AttributeError):
            return None
    return None


def machine_identity() -> str:
    """The hardware a speed was measured on: platform, logical CPUs and, where known, the CPU model
    (`Linux-x86_64, 32 CPUs, <model>`)."""
    model = cpu_model()
    return f"{platform_id()}, {os.cpu_count() or 1} CPUs" + (f", {model}" if model else "")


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
        try:
            return f"boot-{int(psutil.boot_time())}"
        except Exception:
            pass
    return "unknown"


def memory_sum_words(private_gib: float, mapped_gib: float | None, cap_gib: float | None) -> str | None:
    """What a memory kill against `memory.max` (private plus mapped file pages) reads as:
    `private X + mapped Y = total Z vs cap C GiB`, the cap left out where it is not known; None
    where the mapped peak is not (the sum is then not what the limit counted)."""
    if mapped_gib is None:
        return None
    words = f"private {private_gib:.2f} + mapped {mapped_gib:.2f} = total {private_gib + mapped_gib:.2f}"
    return words if cap_gib is None else f"{words} vs cap {cap_gib:.2f} GiB"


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


def _linux_cgroup_mem(root: Path = Path("/sys/fs/cgroup")) -> dict[str, float] | None:
    """Return the container's cgroup v2 memory view if it has a finite memory.max, else None.

    Keys: `limit`, `free` (memory.max - memory.current), `avail` (`free` plus the file cache the
    kernel drops on demand, active or not: `file` without shmem, mapped, dirty and writeback pages;
    slab stays counted as used), and, from memory.stat, `cache` (file) and `slab`
    (slab_reclaimable).
    """
    try:
        max_s = (root / "memory.max").read_text(encoding="utf-8").strip()
        if max_s == "max":
            return None
        lim = int(max_s) / GIB
        cur = int((root / "memory.current").read_text(encoding="utf-8").strip()) / GIB
    except (OSError, ValueError):
        return None
    out = {"limit": lim, "free": max(0.0, lim - cur)}
    stat: dict[str, int] = {}
    try:
        for line in (root / "memory.stat").read_text(encoding="utf-8").splitlines():
            k, _, v = line.partition(" ")
            if k in ("shmem", "file_mapped", "file_dirty", "file_writeback"):
                stat[k] = int(v)
            elif k == "file":
                stat[k] = int(v)
                out["cache"] = int(v) / GIB
            elif k == "slab_reclaimable":
                out["slab"] = int(v) / GIB
    except (OSError, ValueError):
        pass
    held = ("shmem", "file_mapped", "file_dirty", "file_writeback")
    back = max(0, stat.get("file", 0) - sum(stat.get(k, 0) for k in held))
    out["avail"] = min(lim, out["free"] + back / GIB)
    return out


def linux_memory(mi: dict[str, float], cg: dict[str, float] | None) -> dict[str, float | None]:
    """Combine /proc/meminfo (GiB) and an optional cgroup view into the HostMetrics memory fields.

    `headroom` is MemAvailable without SReclaimable: the kernel counts reclaimable slab as
    available, but under pressure it gives slab back far slower than page cache, so admitting
    work against it lets free memory reach zero. A cgroup's `avail` counts only its clean unmapped
    file cache as available, never its slab, so it caps both `avail` and `headroom` unchanged.
    """
    tot = mi.get("MemTotal", 0.0)
    avail = mi.get("MemAvailable", mi.get("MemFree", 0.0))
    free = mi.get("MemFree")
    cache: float | None = None
    if "Active(file)" in mi and "Inactive(file)" in mi:
        cache = mi["Active(file)"] + mi["Inactive(file)"]
    slab = mi.get("SReclaimable")
    headroom = max(0.0, avail - (slab or 0.0))
    kernel_slab = slab
    if cg is not None:
        tot = min(tot, cg["limit"]) if tot else cg["limit"]
        avail = min(avail, cg["avail"])
        headroom = min(headroom, cg["avail"])
        cg_free = cg.get("free", cg["avail"])
        free = min(free, cg_free) if free is not None else cg_free
        cache = cg.get("cache")
        slab = cg.get("slab")
    return {
        "total": tot,
        "avail": avail,
        "used": max(0.0, tot - avail),
        "free": free,
        "cache": cache,
        "slab": slab,
        "kernel_slab": kernel_slab,
        "headroom": headroom,
    }


def _own_cpus() -> set[int] | None:
    """The CPUs this process may run on (a container's cpuset), read at every call so that a change
    is followed live. None where it cannot be read."""
    try:
        return set(os.sched_getaffinity(0)) or None
    except (AttributeError, OSError):
        return None


def _linux_proc_stat() -> tuple[dict[int | None, tuple[int, int]], int]:
    """({cpu: (busy_ticks, total_ticks)}, procs_running) from /proc/stat, of the CPUs this process may
    run on: in a container /proc/stat lists the whole machine's, and load on CPUs outside its cpuset
    is not its competition. Without a line for any of them, the aggregate line under the key None."""
    per_cpu: dict[int | None, tuple[int, int]] = {}
    aggregate: tuple[int, int] | None = None
    runq = 0
    own = _own_cpus()
    try:
        for line in Path("/proc/stat").read_text(encoding="utf-8").splitlines():
            if line.startswith("cpu"):
                name, *fields = line.split()
                vals = [int(x) for x in fields[:8]]
                vals += [0] * (8 - len(vals))
                total = sum(vals)
                ticks = (total - vals[3] - vals[4], total)
                if name == "cpu":
                    aggregate = ticks
                elif own is None or int(name[3:]) in own:
                    per_cpu[int(name[3:])] = ticks
            elif line.startswith("procs_running "):
                runq = int(line.split()[1])
    except OSError:
        pass
    if not per_cpu and aggregate is not None:
        per_cpu[None] = aggregate
    return per_cpu, runq


def shared_host_cores() -> int | None:
    """The CPUs whose time the host's busy share (`HostMetrics.cpu_busy_pct`) is of: those `/proc/stat`
    lists that this process may run on (`_own_cpus`), also under a CPU quota of its own.
    None off Linux or where it cannot be read: the load beside this process's cgroup is then unknown."""
    if sys.platform != "linux":
        return None
    try:
        with open("/proc/stat", encoding="utf-8") as f:
            listed = {int(line.split()[0][3:]) for line in f if line.startswith("cpu") and line[3:4].isdigit()}
    except (OSError, ValueError):
        return None
    own = _own_cpus()
    return len(listed & own if own else listed) or len(listed) or None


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


# Mach host_statistics64(HOST_VM_INFO64) layout from <mach/vm_statistics.h> (up through REV6).
_HOST_VM_INFO64 = 4
_VM_STAT64_REV1_COUNT = 38  # integer_t count through external/internal/compressor fields
_VM_STAT64_INACTIVE_SPLIT_COUNT = 86  # integer_t count through active/inactive internal/external split


class _VMStatistics64(ctypes.Structure):
    _fields_ = [
        ("free_count", ctypes.c_uint32),
        ("active_count", ctypes.c_uint32),
        ("inactive_count", ctypes.c_uint32),
        ("wire_count", ctypes.c_uint32),
        ("zero_fill_count", ctypes.c_uint64),
        ("reactivations", ctypes.c_uint64),
        ("pageins", ctypes.c_uint64),
        ("pageouts", ctypes.c_uint64),
        ("faults", ctypes.c_uint64),
        ("cow_faults", ctypes.c_uint64),
        ("lookups", ctypes.c_uint64),
        ("hits", ctypes.c_uint64),
        ("purges", ctypes.c_uint64),
        ("purgeable_count", ctypes.c_uint32),
        ("speculative_count", ctypes.c_uint32),
        ("decompressions", ctypes.c_uint64),
        ("compressions", ctypes.c_uint64),
        ("swapins", ctypes.c_uint64),
        ("swapouts", ctypes.c_uint64),
        ("compressor_page_count", ctypes.c_uint32),
        ("throttled_count", ctypes.c_uint32),
        ("external_page_count", ctypes.c_uint32),
        ("internal_page_count", ctypes.c_uint32),
        ("total_uncompressed_pages_in_compressor", ctypes.c_uint64),
        ("swapped_count", ctypes.c_uint64),
        ("total_tag_storage_pages", ctypes.c_uint64),
        ("nontag_pageable_tag_storage_pages", ctypes.c_uint64),
        ("nontag_wired_tag_storage_pages", ctypes.c_uint64),
        ("free_tag_storage_pages", ctypes.c_uint64),
        ("tag_storing_tag_storage_pages", ctypes.c_uint64),
        ("total_tagged_pages", ctypes.c_uint64),
        ("resident_tagged_pages", ctypes.c_uint64),
        ("compressed_tagged_pages", ctypes.c_uint64),
        ("tagged_compressions", ctypes.c_uint64),
        ("tagged_decompressions", ctypes.c_uint64),
        ("compressed_tag_storage_bytes", ctypes.c_uint64),
        ("speculative_pages_created", ctypes.c_uint64),
        ("speculative_pages_activated", ctypes.c_uint64),
        ("swap_count", ctypes.c_uint64),
        ("empty_tag_storing_tag_storage_pages", ctypes.c_uint64),
        ("executable_count", ctypes.c_uint64),
        ("shared_region_count", ctypes.c_uint64),
        ("boot_stolen_count", ctypes.c_uint64),
        ("secluded_count", ctypes.c_uint64),
        ("active_internal_count", ctypes.c_uint64),
        ("inactive_internal_count", ctypes.c_uint64),
        ("active_external_count", ctypes.c_uint64),
        ("inactive_external_count", ctypes.c_uint64),
        ("purgeable_pageable_count", ctypes.c_uint64),
        ("purgeable_wired_count", ctypes.c_uint64),
        ("background_internal_count", ctypes.c_uint64),
        ("background_external_count", ctypes.c_uint64),
        ("donated_count", ctypes.c_uint64),
        ("realtime_count", ctypes.c_uint64),
        ("max_mem_count", ctypes.c_uint64),
        ("phantom_ghosts_found", ctypes.c_uint64),
        ("phantom_ghosts_added", ctypes.c_uint64),
    ]


_VM_STAT64_COUNT = ctypes.sizeof(_VMStatistics64) // 4
_LIBSYSTEM: Any = None


def _darwin_libsystem() -> Any:
    global _LIBSYSTEM
    if _LIBSYSTEM is None:
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        lib.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        lib.proc_pid_rusage.restype = ctypes.c_int
        lib.mach_host_self.argtypes = []
        lib.mach_host_self.restype = ctypes.c_uint32
        lib.host_page_size.argtypes = [ctypes.c_uint32, ctypes.POINTER(ctypes.c_size_t)]
        lib.host_page_size.restype = ctypes.c_int
        lib.host_statistics64.argtypes = [
            ctypes.c_uint32,
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint32),
        ]
        lib.host_statistics64.restype = ctypes.c_int
        lib.mach_port_deallocate.argtypes = [ctypes.c_uint32, ctypes.c_uint32]
        lib.mach_port_deallocate.restype = ctypes.c_int
        lib.sysctlbyname.argtypes = [
            ctypes.c_char_p,
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_size_t),
            ctypes.c_void_p,
            ctypes.c_size_t,
        ]
        lib.sysctlbyname.restype = ctypes.c_int
        _LIBSYSTEM = lib
    return _LIBSYSTEM


def darwin_memory(
    *,
    total_bytes: int,
    page_size: int,
    free_count: int,
    speculative_count: int,
    inactive_count: int,
    external_page_count: int,
    inactive_internal_count: int | None = None,
    compressor_page_count: int | None = None,
) -> dict[str, float | None]:
    """Compute macOS HostMetrics memory fields (GiB) from Mach VM page counters.

    Available memory is what the kernel can hand out without taking active application pages:
    truly free pages (`free_count - speculative_count`), all file-backed pages
    (`external_page_count`, which already holds speculative, active file-backed, and inactive
    file-backed pages), and inactive anonymous pages (`inactive_internal_count`). No page is
    counted twice: `free_count` and `external_page_count` both include `speculative_count`, so
    `free_count - speculative_count` removes the overlap; purgeable pages are omitted because
    XNU does not split purgeable pageable pages between active and inactive, so adding them
    would double-count inactive purgeable pages.

    On macOS kernels before `HOST_VM_INFO64_REV6` (or the `vm_stat` fallback) where
    `inactive_internal_count` is unavailable, inactive anonymous is bounded below by
    `max(0, inactive_count - max(0, external_page_count - speculative_count))`, which preserves
    zero double-counting and equals `max(free_nospec + external, free_count + inactive_count)`.
    macOS has no reclaimable-slab counter, so `slab` is None and `headroom` equals `avail`.
    """
    total_gib = total_bytes / GIB if total_bytes > 0 else 0.0
    if page_size <= 0:
        return {
            "total": total_gib,
            "avail": 0.0,
            "used": total_gib,
            "free": None,
            "cache": None,
            "slab": None,
            "headroom": 0.0,
        }
    free_nospec = max(0, free_count - speculative_count)
    ext = max(0, external_page_count)
    if inactive_internal_count is not None:
        inactive_anon = max(0, inactive_internal_count)
    else:
        ext_non_spec = max(0, ext - max(0, speculative_count))
        inactive_anon = max(0, inactive_count - ext_non_spec)
    avail_pages = free_nospec + ext + inactive_anon
    avail_gib = avail_pages * page_size / GIB
    if total_gib > 0.0:
        avail_gib = min(avail_gib, total_gib)
    return {
        "total": total_gib,
        "avail": avail_gib,
        "used": max(0.0, total_gib - avail_gib),
        "free": free_nospec * page_size / GIB,
        "compressor": None if compressor_page_count is None else compressor_page_count * page_size / GIB,
        "cache": ext * page_size / GIB,
        "slab": None,
        "headroom": avail_gib,
    }


def _darwin_host_vm_info64() -> dict[str, int | None] | None:
    """Read macOS Mach `vm_statistics64` and `hw.memsize` directly through stdlib `ctypes`."""
    if sys.platform != "darwin":
        return None
    try:
        lib = _darwin_libsystem()
        memsize = ctypes.c_uint64(0)
        sz = ctypes.c_size_t(ctypes.sizeof(memsize))
        total_b = (
            int(memsize.value)
            if lib.sysctlbyname(b"hw.memsize", ctypes.byref(memsize), ctypes.byref(sz), None, 0) == 0
            else 0
        )
        task_self = ctypes.c_uint32.in_dll(lib, "mach_task_self_").value
        host = lib.mach_host_self()
        try:
            page_sz = ctypes.c_size_t(0)
            if lib.host_page_size(host, ctypes.byref(page_sz)) != 0 or page_sz.value <= 0:
                return None
            st = _VMStatistics64()
            count = ctypes.c_uint32(_VM_STAT64_COUNT)
            if lib.host_statistics64(host, _HOST_VM_INFO64, ctypes.byref(st), ctypes.byref(count)) != 0:
                return None
        finally:
            lib.mach_port_deallocate(task_self, host)
        if count.value < _VM_STAT64_REV1_COUNT:
            return None
        page_size = int(page_sz.value)
        if total_b <= 0 and count.value >= _VM_STAT64_COUNT and st.max_mem_count > 0:
            total_b = int(st.max_mem_count) * page_size
        inactive_internal = (
            int(st.inactive_internal_count) if count.value >= _VM_STAT64_INACTIVE_SPLIT_COUNT else None
        )
        return {
            "total_bytes": total_b,
            "page_size": page_size,
            "free_count": int(st.free_count),
            "speculative_count": int(st.speculative_count),
            "inactive_count": int(st.inactive_count),
            "external_page_count": int(st.external_page_count),
            "inactive_internal_count": inactive_internal,
            "compressor_page_count": int(st.compressor_page_count),
        }
    except Exception:
        return None


def _darwin_vm_stat() -> dict[str, float | None]:
    """Return macOS memory fields (GiB) from kernel VM counters via stdlib (independent of psutil).

    Reads Mach `host_statistics64(HOST_VM_INFO64)` directly via `ctypes`, falling back to
    `sysctl` + `vm_stat` if the Mach call is unavailable; both feed `darwin_memory()`.
    """
    info = _darwin_host_vm_info64()
    if info is not None:
        return darwin_memory(**info)
    total_b = 0
    try:
        total_b = int(
            subprocess.check_output(
                ["sysctl", "-n", "hw.memsize"], text=True, stderr=subprocess.DEVNULL
            ).strip()
        )
    except Exception:
        pass
    pages: dict[str, int] = {}
    page_sz = 16384
    try:
        out = subprocess.check_output(["vm_stat"], text=True, stderr=subprocess.DEVNULL)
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
    if not pages:
        total_gib = total_b / GIB if total_b > 0 else 0.0
        return {
            "total": total_gib,
            "avail": 0.0,
            "used": total_gib,
            "free": None,
            "cache": None,
            "slab": None,
            "headroom": 0.0,
        }
    spec = pages.get("speculative", 0)
    # `vm_stat`'s "Pages free" is already `free_count - speculative_count`; reconstruct Mach `free_count`.
    return darwin_memory(
        total_bytes=total_b,
        page_size=page_sz,
        free_count=pages.get("free", 0) + spec,
        speculative_count=spec,
        inactive_count=pages.get("inactive", 0),
        external_page_count=pages.get("file-backed", 0),
        inactive_internal_count=None,
        compressor_page_count=pages.get("occupied by compressor"),
    )


class _SwapUsage(ctypes.Structure):
    # Darwin's struct xsw_usage (sys/sysctl.h).
    _fields_ = [("total", ctypes.c_uint64), ("avail", ctypes.c_uint64), ("used", ctypes.c_uint64),
                ("pagesize", ctypes.c_uint32), ("encrypted", ctypes.c_int32)]


def _darwin_swap() -> tuple[float, float | None]:
    """A failed reading must not be mistaken for zero swap in pressure decisions."""
    usage = _SwapUsage()
    size = ctypes.c_size_t(ctypes.sizeof(usage))
    try:
        if (_darwin_libsystem().sysctlbyname(b"vm.swapusage", ctypes.byref(usage), ctypes.byref(size), None, 0) == 0
                and size.value == ctypes.sizeof(usage)):
            return usage.total / GIB, usage.used / GIB
    except (OSError, SystemError, AttributeError, ctypes.ArgumentError):
        pass
    return 0.0, None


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


def thread_core_wait_s() -> float | None:
    """How long the calling thread has been ready to run but waited for a core, in total; None where
    the system does not say (only Linux does). A VM does not see the waits of its own cores for the
    host's."""
    if sys.platform != "linux":
        return None
    try:
        fd = os.open("/proc/thread-self/schedstat", os.O_RDONLY)
        try:
            return int(os.read(fd, 128).split()[1]) / 1e9
        finally:
            os.close(fd)
    except (OSError, ValueError, IndexError):
        return None


def _loadavg_runq() -> int:
    if not hasattr(os, "getloadavg"):
        return 0
    try:
        return int(round(os.getloadavg()[0]))
    except (OSError, SystemError):
        return 0


class HostSampler:
    """Stateful sampler computing accurate CPU busy % and swap-out MiB/s across ticks."""

    def __init__(self) -> None:
        self._prev_t: float | None = None
        self._prev_cpu: dict[int | None, tuple[float, float]] = {}  # by CPU; None: all together
        self._prev_sout: float = 0.0
        self._boot_id = boot_id()
        self._container = is_container()

    def _read_cpu_raw(self) -> tuple[dict[int | None, tuple[float, float]], int]:
        if sys.platform == "linux":
            per_cpu, rq = _linux_proc_stat()
            if per_cpu:
                return per_cpu, rq
        rq = _loadavg_runq()
        if psutil is not None:
            try:
                ct = psutil.cpu_times()
                idle = float(getattr(ct, "idle", 0.0)) + float(getattr(ct, "iowait", 0.0))
                tot = sum(float(v) for v in ct)
                return {None: (max(0.0, tot - idle), tot)}, rq
            except Exception:
                pass
        return {}, rq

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
            self._prev_cpu, _ = self._read_cpu_raw()
            self._prev_sout = self._read_sout_bytes()
            self._prev_t = time.monotonic()
            if interval_s > 0:
                time.sleep(interval_s)

        now = time.monotonic()
        dt = max(0.05, now - (self._prev_t or now))
        cpu, runq = self._read_cpu_raw()
        sout = self._read_sout_bytes()

        # Only CPUs in both samples: a cpuset changed between them gives no spike.
        both = cpu.keys() & self._prev_cpu.keys()
        d_busy = sum(cpu[c][0] - self._prev_cpu[c][0] for c in both)
        d_tot = sum(cpu[c][1] - self._prev_cpu[c][1] for c in both)
        if d_tot > 0:
            busy_pct = max(0.0, min(100.0, 100.0 * d_busy / d_tot))
        elif psutil is not None:
            try:
                busy_pct = float(psutil.cpu_percent(interval=None))
            except Exception:
                busy_pct = 0.0
        else:
            busy_pct = 0.0
        idle_pct = max(0.0, 100.0 - busy_pct)

        sout_mib_s = max(0.0, (sout - self._prev_sout) / MIB / dt)

        self._prev_cpu, self._prev_sout, self._prev_t = cpu, sout, now

        cores_total = os.cpu_count() or 1
        if sys.platform == "linux":
            own = _own_cpus()
            cores_eff = _linux_cgroup_cpu_quota(min(cores_total, len(own)) if own else cores_total)
        else:
            cores_eff = float(cores_total)

        mem: dict[str, float | None] = {"free": None, "cache": None, "slab": None, "headroom": None}
        if sys.platform == "linux":
            mi = _linux_meminfo()
            mem = linux_memory(mi, _linux_cgroup_mem())
            swap_tot = mi.get("SwapTotal", 0.0)
            swap_used = max(0.0, swap_tot - mi.get("SwapFree", 0.0))
            pressure = _linux_psi_level()
        elif sys.platform == "darwin":
            mem = _darwin_vm_stat()
            swap_tot, swap_used = _darwin_swap()
            pressure = _darwin_pressure_level()
        else:
            mem.update(total=0.0, avail=0.0, used=0.0)
            swap_tot = swap_used = 0.0
            if psutil is not None:
                try:
                    vm = psutil.virtual_memory()
                    mem.update(total=vm.total / GIB, avail=vm.available / GIB, used=(vm.total - vm.available) / GIB)
                except Exception:
                    pass
                try:
                    sm = psutil.swap_memory()
                    swap_tot, swap_used = sm.total / GIB, sm.used / GIB
                except Exception:
                    pass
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
            mem_kernel_slab_gib=mem.get("kernel_slab"),
            compressor_gib=mem.get("compressor"),
        )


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


def _darwin_phys_footprint_gib(pid: int) -> float | None:
    if sys.platform != "darwin":
        return None
    try:
        lib = _darwin_libsystem()
        info = _RusageInfoV4()
        rc = lib.proc_pid_rusage(int(pid), 4, ctypes.byref(info))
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


def add_run_delay(into: dict[tuple[int, str], int], pids: list[int]) -> None:
    """Set in `into`, per thread of `pids`, the nanoseconds it has been runnable but not running
    (Linux, `/proc/<pid>/task/<tid>/schedstat`); a thread that is gone keeps its last value.
    Nothing where the system has no such file."""
    if sys.platform != "linux":
        return
    for pid in pids:
        try:
            tids = os.listdir(f"/proc/{pid}/task")
        except OSError:
            continue
        for tid in tids:
            try:
                with open(f"/proc/{pid}/task/{tid}/schedstat", encoding="ascii") as f:
                    into[(pid, tid)] = int(f.read().split()[1])
            except (OSError, ValueError, IndexError):
                continue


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


def session_of(pid: int, pgid: int) -> int:
    """The session of process `pid`; its process group `pgid` when the session cannot be read (the
    process ended, or its session is outside this pid namespace)."""
    try:
        return os.getsid(pid) or pgid
    except OSError:
        return pgid


def named_tree_pids(
    names: set[str], *, exclude_pgids: set[int] | None = None, table: list[tuple[int, int, int, str]] | None = None,
    daemons: bool = False,
) -> set[int]:
    """The processes named `names` and all their descendants, skipping processes in
    `exclude_pgids` (with their subtrees) and named ones in a session of that number: a shard leads
    its session, and its command may run a client in another process group (`timeout` does).
    `daemons`: of the named ones only those in another session than their parent's, as a server that
    detached itself is and a client that a build runs is not. Linux truncates command names to 15
    characters, so names compare on their first 15."""
    if not names:
        return set()
    rows = process_table() if table is None else table
    want = {n[:15] for n in names}
    excluded = exclude_pgids or set()
    children: dict[int, list[int]] = {}
    for pid, ppid, _, _ in rows:
        children.setdefault(ppid, []).append(pid)
    pgid_of = {pid: pgid for pid, _, pgid, _ in rows}

    def wanted(pid: int, ppid: int, pgid: int) -> bool:
        if pgid in excluded:
            return False
        session = session_of(pid, pgid)
        if session in excluded:
            return False
        return not daemons or ppid not in pgid_of or session_of(ppid, pgid_of[ppid]) != session

    seen: set[int] = set()
    stack = [pid for pid, ppid, pgid, comm in rows if comm[:15] in want and wanted(pid, ppid, pgid)]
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


def cpu_seconds_readable() -> bool:
    """Whether `proc_cpu_seconds` can read a process's CPU time here: with psutil, else from
    /proc on Linux. Not on macOS without psutil, where it would read 0 for every process."""
    return psutil is not None or (sys.platform == "linux" and Path("/proc/self/stat").exists())


def proc_cpu_seconds(pid: int, *, reaped: bool = False) -> float:
    """CPU seconds process `pid` has used; with `reaped` also those of the children it waited for
    (not on macOS, where they read 0)."""
    if psutil is not None:
        try:
            t = psutil.Process(pid).cpu_times()
            children = getattr(t, "children_user", 0.0) + getattr(t, "children_system", 0.0) if reaped else 0.0
            return float(t.user + t.system + children)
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
            children = int(fields[13]) + int(fields[14]) if reaped else 0
            return (utime + stime + children) / float(ticks)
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
