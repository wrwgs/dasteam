# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Cross-platform process containment & reaping: Linux cgroup v2 or POSIX process-group.

cgroup v2 is used only where it is set up for dasteam and usable by this user, and the POSIX
backend otherwise (see `CgroupV2Backend.detect`); `DASTEAM_CGROUP=off` forces the latter.
"""

from __future__ import annotations

import ctypes
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .metrics import GIB, named_tree_pids, proc_cpu_seconds, proc_private_gib

CGROUP_MOUNT = Path("/sys/fs/cgroup")
DELEGATED = "dasteam"  # <mount>/dasteam: `ctl` holds the dispatchers (and services), `work/<queue>` a cgroup per shard
CONTROLLERS = ("cpu", "memory", "pids")
PR_SET_THP_DISABLE = 41  # <linux/prctl.h>
# The unit's CPU counters a receipt and its `end` event carry where the kernel has them
# (`ContainmentBackend.unit_cpu_contention`).
CPU_CONTENTION_KEYS = ("stall_us", "usage_us", "nr_throttled", "throttled_us")
# Likewise its memory's (`ContainmentBackend.unit_mem_stall`).
MEM_STALL_KEYS = ("mem_stall_us", "refault_pages", "direct_scan_pages")
CPU_MAX_PERIOD_US = 100_000  # the period of every `cpu.max` written here, in which `nr_throttled` counts

try:
    import psutil  # type: ignore
except ImportError:  # pragma: no cover
    psutil = None


@dataclass
class UnitStats:
    pids: list[int]
    mem_gib: float
    cpu_s: float
    alive: bool
    pid_cpu_s: dict[int, float] | None = None


class ContainmentBackend:
    name: str = "posix"
    # Whether `create_unit` can hold one shard to a number of cores (`cpu_cap_cores`).
    caps_unit_cpu: bool = False
    # Process names of shared services (e.g. a compile server). A shard that starts one
    # leaves it running with the shard's environment; it still belongs to no shard, so the
    # backend neither counts nor kills it (or what it runs) as the shard's. A unit records them
    # (`shared_services`), so that the runner, which kills the shard's processes when it ends,
    # spares them too (`backend_for_unit`).
    shared_services: frozenset[str] = frozenset()

    def _shared_field(self) -> dict[str, Any]:
        """The unit's record of the shared services (`shared_services`), when there are any."""
        return {"shared_services": sorted(self.shared_services)} if self.shared_services else {}

    def create_unit(self, token: str, *, mem_cap_gib: float | None = None, cores: float | None = None,
                    cpu_cap_cores: float | None = None) -> dict[str, Any]:
        """A unit for one shard attempt: `mem_cap_gib` caps its memory and `cores` (what it was
        admitted with, scaled by its priority class) sets its share of the CPU when the machine is
        contended, where the backend can.
        `cpu_cap_cores` limits its CPU even on an idle machine (None: no limit), where the backend
        can (`caps_unit_cpu`); the unit then records the limit in force as `cap_cores`."""
        raise NotImplementedError

    def attach_current_process(self, unit: dict[str, Any]) -> None:
        """Optionally move current child process into unit before exec."""

    def unit_stats(self, unit: dict[str, Any], *, pid: int | None = None, pgid: int | None = None) -> UnitStats:
        raise NotImplementedError

    def kill_unit(
        self,
        unit: dict[str, Any],
        *,
        pid: int | None = None,
        pgid: int | None = None,
        grace_s: float = 10.0,
    ) -> None:
        raise NotImplementedError

    def cleanup_unit(self, unit: dict[str, Any]) -> None:
        pass

    def hold_services(self, pids: set[int]) -> None:
        """Keep the managed shared services (`pids`: the servers and everything they run) to a
        share of the CPU below the shards' when the machine is contended, where the backend can."""

    def protected_cpu_s(self) -> float | None:
        """CPU seconds used so far by the processes the kernel prefers to the queue's shards
        (cgroups weighted above the queue's), or None where nothing protects them: the queue
        then leaves CPU for whatever runs beside it."""
        return None

    def restore_limits(self) -> list[tuple[str, str, str]]:
        """Write back each limit of the queue's shards together that no longer holds the value
        the backend set (cgroup v2: `cpu.max`, `memory.max`, `memory.high`), and return
        `(file, old, new)` for each one written. The dispatcher and each worker call it every
        tick: a process outside the queue can rewrite the queue's cgroup, and the limits are
        only the queue's while it keeps them. Nothing to restore here."""
        return []

    def queue_mem_room_gib(self) -> float | None:
        """Memory left under the kernel's limit for all the queue's shards together, or None
        where there is no such limit."""
        return None

    def queue_mem_priv_gib(self) -> float | None:
        """Current private memory of all this queue's shards from cgroup accounting, or None."""
        return None

    def queue_working_set_gib(self) -> float | None:
        """Actual queue working set, including resident mapped pages, or None if unavailable."""
        return None

    def queue_mem_pressure(self) -> dict[str, float] | None:
        """Cgroup v2 memory PSI (`some10`, `full10` percentages), or None where unavailable."""
        return None

    def queue_reclaim_stats(self) -> dict[str, int] | None:
        """Cumulative cgroup reclaim/thrash counters (`pgscan_direct`, `refault_file`, `high`, `max`), or None."""
        return None

    def queue_cpu_throttled_s(self) -> float | None:
        """Cumulative CPU seconds throttled by `cpu.max` on this queue's cgroup, or None."""
        return None

    def queue_cpu_s(self) -> float | None:
        """Cumulative CPU seconds used by all this queue's shards, ended ones included, or None
        where the backend does not account them together."""
        return None

    def unit_oom_events(self, unit: dict[str, Any]) -> tuple[bool, bool]:
        """Return `(unit_oom, oom_killed)` read from cgroup `memory.events` before cleanup:
        `unit_oom` is True if this unit's own `memory.max` fired (`oom > 0`); `oom_killed` is
        True if any process in the unit was OOM-killed (`oom_kill > 0` or `oom_group_kill > 0`)."""
        return (False, False)

    def unit_memory_peak_gib(self, unit: dict[str, Any]) -> float | None:
        """The unit's own kernel peak (`memory.peak`: anonymous and file pages together, the
        quantity its `memory.max` limits), read before cleanup, or None where the backend has no
        such counter (never 0)."""
        return None

    def unit_cpu_contention(self, unit: dict[str, Any]) -> dict[str, int]:
        """What the kernel recorded of the unit's CPU so far, read before its reap: `stall_us`, the
        microseconds some of its tasks were runnable but not running (`cpu.pressure`, `some`
        total), and from `cpu.stat` `usage_us`, `nr_throttled` and `throttled_us`. A key is absent
        where its file or line is (no cgroup v2, no PSI)."""
        return {}

    def unit_mem_stall(self, unit: dict[str, Any]) -> dict[str, int]:
        """What the kernel recorded of the unit's waits for memory so far, read before its reap:
        `mem_stall_us`, the microseconds some of its tasks were stalled on memory (`memory.pressure`,
        `some` total), and from `memory.stat`, where a kernel without PSI has it too, `refault_pages`
        (file pages read again after their reclaim) and `direct_scan_pages` (pages its tasks scanned
        to reclaim memory themselves). A key is absent where its file or line is."""
        return {}

    def cgroup_mem_breakdown(self) -> dict[str, float] | None:
        """Private memory (GiB) of `init`, `ctl`, and `work/<queue>` cgroups, or None."""
        return None


class CgroupV2Backend(ContainmentBackend):
    """Linux cgroup v2 per-attempt containment: exact memory, a kernel memory cap, a CPU share by
    admitted cores (`cpu.weight`: a shard may use idle cores, and under contention gets CPU in
    proportion to what it was admitted with, scaled by its priority class), where asked a CPU limit of the shard's own
    (`cpu.max`, `cpu_cap_cores`), and a kill that nothing escapes.

    It needs the cgroup `<mount>/dasteam` delegated to this user, with the cpu, memory and pids
    controllers, and permission to move this process into it (`detect`). Each queue's shards
    share `dasteam/work/<queue>`, which holds the queue's memory limit; no shard swaps."""

    name = "cgroupv2"
    caps_unit_cpu = True

    # The `cpu.weight` of the managed services' cgroup, beside 100 for all the shards together:
    # under contention a compile server gets at most a third of the queue's CPU.
    SERVICES_WEIGHT = 50

    def __init__(self, root: Path) -> None:
        self.root = root  # <mount>/dasteam/work/<queue>: the shards' cgroups
        self.top = next((p for p in (root, *root.parents) if p.name == DELEGATED), root.parent)
        self.services = self.top / "ctl"  # where shared services started by a shard are moved
        self.mem_limit_gib: float | None = None
        self.mem_high_margin_gib = 2.0
        self.cpu_limit_cores: float | None = None
        # The value each queue limit file was set to (`set_mem_limit`, `set_cpu_limit`), as the
        # kernel reads it back: what `restore_limits` keeps there.
        self._limits: dict[str, str] = {}

    def protected_cpu_s(self) -> float | None:
        """The usage of `dasteam`'s sibling cgroups weighted above it (`init`, with the agents,
        after `dasteam-cgroup-setup`), and of the managed sessions' cgroup where it is weighted
        above `work`: under contention the kernel gives them their CPU first, so the queue need
        not hold CPU back for them."""
        top = self.top
        try:
            own = int((top / "cpu.weight").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        total, any_protected = 0.0, False
        for sib in top.parent.iterdir():
            if sib == top or not (sib / "cpu.weight").is_file():
                continue
            try:
                if int((sib / "cpu.weight").read_text(encoding="utf-8")) <= own:
                    continue
                for ln in (sib / "cpu.stat").read_text(encoding="utf-8").splitlines():
                    if ln.startswith("usage_usec "):
                        total += int(ln.split()[1]) / 1_000_000.0
                        any_protected = True
            except (OSError, ValueError):
                continue
        try:
            sessions = top / "sessions"
            if int((sessions / "cpu.weight").read_text(encoding="utf-8")) > int(
                    (top / "work" / "cpu.weight").read_text(encoding="utf-8")):
                stat = dict(ln.split() for ln in (sessions / "cpu.stat").read_text(encoding="utf-8").splitlines())
                total += int(stat["usage_usec"]) / 1_000_000.0
                any_protected = True
        except (OSError, ValueError, KeyError):
            pass  # no managed session has a cgroup
        return total if any_protected else None

    def hold_services(self, pids: set[int]) -> None:
        """Moves the managed services into `dasteam/services`, weighted `SERVICES_WEIGHT`, out of
        `ctl`, whose worker and runners must not wait behind compilers. What a server starts later
        is born there, so a tick normally only reads the list."""
        if not pids:
            return
        cg = self.top / "services"
        weight = str(self.SERVICES_WEIGHT)
        try:
            cg.mkdir(exist_ok=True)
            if (cg / "cpu.weight").read_text(encoding="utf-8").strip() != weight:
                (cg / "cpu.weight").write_text(weight, encoding="utf-8")
        except OSError:
            return
        for p in sorted(pids - set(self._pids(cg))):
            try:
                (cg / "cgroup.procs").write_text(str(p), encoding="utf-8")
            except OSError:
                pass  # it ended

    @classmethod
    def detect(
        cls,
        mount: Path = CGROUP_MOUNT,
        *,
        queue: str = "default",
        mem_limit_gib: float | None = None,
        mem_high_margin_gib: float = 2.0,
        cpu_limit_cores: float | None = None,
    ) -> CgroupV2Backend | None:
        """The backend for `queue` when `mount/dasteam` is set up and usable here, or this process
        runs in a delegated systemd unit (`_enter_delegated_unit`: `<unit>/dasteam`), else None.
        Moves this process (a dispatcher) into `dasteam/ctl`: its shards' cgroups go under
        `dasteam/work/<queue>`, and a process can move them there only from inside `dasteam`.
        `mem_limit_gib` caps the queue's shards together (None: no cap), without swap."""
        if sys.platform != "linux" or os.environ.get("DASTEAM_CGROUP", "").lower() in ("off", "0", "false"):
            return None
        top: Path | None = mount / DELEGATED
        try:
            if not (mount / "cgroup.controllers").is_file():
                return None
            if not top.is_dir():
                top = _enter_delegated_unit(mount)
                if top is None:
                    return None
            ctl, work = top / "ctl", top / "work"
            ctl.mkdir(exist_ok=True)
            work.mkdir(exist_ok=True)
            if not set(CONTROLLERS) <= set((work / "cgroup.controllers").read_text(encoding="utf-8").split()):
                return None  # not delegated with the controllers: no caps or shares possible
            qdir = work / "".join(c if c.isalnum() or c in "-_." else "_" for c in queue)
            for d in (work, qdir):
                d.mkdir(exist_ok=True)
                _enable_controllers(d)
            own = _own_cgroup(mount)
            # Started from a managed session, it leaves that session's cgroup and limits.
            if not own.is_relative_to(top) or own.is_relative_to(top / "sessions"):
                (ctl / "cgroup.procs").write_text(str(os.getpid()), encoding="utf-8")
            probe = qdir / f".probe-{os.getpid()}"
            probe.mkdir(exist_ok=True)
            try:
                usable = (probe / "cpu.weight").is_file() and (probe / "memory.max").is_file()
            finally:
                probe.rmdir()
            if not usable:
                return None
            backend = cls(qdir)
            backend.set_mem_limit(mem_limit_gib, high_margin_gib=mem_high_margin_gib)
            backend.set_cpu_limit(cpu_limit_cores)
            return backend
        except OSError:
            return None

    def set_mem_limit(self, gib: float | None, *, high_margin_gib: float = 2.0) -> None:
        """Cap the memory of all this queue's shards together (None: no cap), without swap.
        Also sets `memory.high` (`gib - min(high_margin_gib, 2.0)`) as a clean-cache reclaim
        cushion close to `memory.max` (keeping wider `high_margin_gib` for admission headroom)."""
        eff_margin = min(float(high_margin_gib), 2.0)
        self._limits["memory.max"] = _mem_value(gib)
        self._limits["memory.high"] = _mem_value(gib - eff_margin if gib and eff_margin > 0 and gib > eff_margin else None)
        (self.root / "memory.max").write_text(self._limits["memory.max"], encoding="utf-8")
        try:
            (self.root / "memory.high").write_text(self._limits["memory.high"], encoding="utf-8")
        except OSError:
            pass
        _no_swap(self.root)
        self.mem_limit_gib = gib
        self.mem_high_margin_gib = high_margin_gib

    def set_cpu_limit(self, cores: float | None) -> None:
        """Hard kernel CPU quota for all this queue's shards together (`cpu.max`, 100ms period; None: unlimited)."""
        limit = float(cores) if cores and cores > 0 else None
        self._limits["cpu.max"] = _cpu_max(limit)
        try:
            (self.root / "cpu.max").write_text(self._limits["cpu.max"], encoding="utf-8")
            self.cpu_limit_cores = limit
        except OSError:
            self.cpu_limit_cores = None

    def restore_limits(self) -> list[tuple[str, str, str]]:
        """Each tick reads the limit files the backend set (three small reads) and writes only one
        whose value differs from the one set; a file it cannot read or write is left as it is."""
        restored: list[tuple[str, str, str]] = []
        for name, want in self._limits.items():
            path = self.root / name
            try:
                have = path.read_text(encoding="utf-8").strip()
                if have == want:
                    continue
                path.write_text(want, encoding="utf-8")
            except OSError:
                continue
            restored.append((name, have, want))
        return restored

    def queue_mem_priv_gib(self) -> float | None:
        try:
            return _private_gib(self.root)
        except (OSError, ValueError):
            return None

    def queue_working_set_gib(self) -> float | None:
        try:
            return _working_set_gib(self.root)
        except (OSError, ValueError):
            return None

    def queue_mem_room_gib(self) -> float | None:
        """Room under `mem_limit_gib` against working-set memory (`anon + shmem + file_mapped + swap`).
        Mapped binaries/libraries/data files cannot be evicted without refault thrashing."""
        if not self.mem_limit_gib:
            return None
        try:
            # The limit in force, at most the configured one (`restore_limits` puts that back).
            raw = (self.root / "memory.max").read_text(encoding="utf-8").strip()
            limit = self.mem_limit_gib if raw == "max" else min(self.mem_limit_gib, int(raw) / GIB)
            ws = _working_set_gib(self.root)
        except (OSError, ValueError):
            return None
        return max(0.0, limit - ws)

    def queue_reclaim_stats(self) -> dict[str, int] | None:
        out: dict[str, int] = {}
        try:
            for ln in (self.root / "memory.stat").read_text(encoding="utf-8").splitlines():
                parts = ln.split()
                if len(parts) >= 2:
                    if parts[0] == "pgscan_direct":
                        out["pgscan_direct"] = int(parts[1])
                    elif parts[0] == "workingset_refault_file":
                        out["refault_file"] = int(parts[1])
        except (OSError, ValueError):
            pass
        try:
            for ln in (self.root / "memory.events").read_text(encoding="utf-8").splitlines():
                parts = ln.split()
                if len(parts) >= 2 and parts[0] in ("high", "max"):
                    out[parts[0]] = int(parts[1])
        except (OSError, ValueError):
            pass
        return out or None

    def queue_cpu_throttled_s(self) -> float | None:
        try:
            for ln in (self.root / "cpu.stat").read_text(encoding="utf-8").splitlines():
                if ln.startswith("throttled_usec "):
                    return int(ln.split()[1]) / 1_000_000.0
        except (OSError, ValueError):
            pass
        return None

    def queue_cpu_s(self) -> float | None:
        """The queue cgroup's `usage_usec`: a shard cgroup's usage stays in it after removal."""
        try:
            for ln in (self.root / "cpu.stat").read_text(encoding="utf-8").splitlines():
                if ln.startswith("usage_usec "):
                    return int(ln.split()[1]) / 1_000_000.0
        except (OSError, ValueError):
            pass
        return None

    def queue_mem_pressure(self) -> dict[str, float] | None:
        """Parse cgroup v2 `memory.pressure` for 10s PSI averages (`some10`, `full10`) and
        cumulative stall microseconds (`full_total`)."""
        try:
            text = (self.root / "memory.pressure").read_text(encoding="utf-8")
        except OSError:
            return None
        out: dict[str, float] = {}
        for ln in text.splitlines():
            parts = ln.split()
            if not parts or parts[0] not in ("some", "full"):
                continue
            for tok in parts[1:]:
                if tok.startswith("avg10="):
                    try:
                        out[f"{parts[0]}10"] = round(float(tok.split("=", 1)[1]), 2)
                    except ValueError:
                        pass
                elif parts[0] == "full" and tok.startswith("total="):
                    try:
                        out["full_total"] = float(tok.split("=", 1)[1])
                    except ValueError:
                        pass
        return out or None

    def unit_oom_events(self, unit: dict[str, Any]) -> tuple[bool, bool]:
        cg = unit.get("cgroup")
        if not cg:
            return (False, False)
        try:
            text = (Path(cg) / "memory.events").read_text(encoding="utf-8")
        except OSError:
            return (False, False)
        unit_oom = False
        oom_killed = False
        for ln in text.splitlines():
            parts = ln.split()
            if len(parts) < 2:
                continue
            try:
                val = int(parts[1])
            except ValueError:
                continue
            if parts[0] == "oom" and val > 0:
                unit_oom = True
            elif parts[0] in ("oom_kill", "oom_group_kill") and val > 0:
                oom_killed = True
        return (unit_oom, oom_killed)

    def unit_memory_peak_gib(self, unit: dict[str, Any]) -> float | None:
        cg = unit.get("cgroup")
        if not cg:
            return None
        try:
            return int((Path(cg) / "memory.peak").read_text(encoding="utf-8").strip()) / GIB
        except (OSError, ValueError):
            return None

    def unit_cpu_contention(self, unit: dict[str, Any]) -> dict[str, int]:
        cg = unit.get("cgroup")
        if not cg:
            return {}
        out: dict[str, int] = {}
        try:
            for ln in (Path(cg) / "cpu.pressure").read_text(encoding="utf-8").splitlines():
                parts = ln.split()
                if parts and parts[0] == "some":
                    for tok in parts[1:]:
                        if tok.startswith("total="):
                            try:
                                out["stall_us"] = int(tok.split("=", 1)[1])
                            except ValueError:
                                pass
        except OSError:
            pass
        names = {"usage_usec": "usage_us", "nr_throttled": "nr_throttled", "throttled_usec": "throttled_us"}
        try:
            for ln in (Path(cg) / "cpu.stat").read_text(encoding="utf-8").splitlines():
                parts = ln.split()
                if len(parts) == 2 and parts[0] in names:
                    try:
                        out[names[parts[0]]] = int(parts[1])
                    except ValueError:
                        pass
        except OSError:
            pass
        return out

    def unit_mem_stall(self, unit: dict[str, Any]) -> dict[str, int]:
        cg = unit.get("cgroup")
        if not cg:
            return {}
        out: dict[str, int] = {}
        try:
            for ln in (Path(cg) / "memory.pressure").read_text(encoding="utf-8").splitlines():
                if ln.startswith("some ") and "total=" in ln:
                    out["mem_stall_us"] = int(ln.rsplit("total=", 1)[1])
        except (OSError, ValueError):
            pass
        names = {"workingset_refault_file": "refault_pages", "pgscan_direct": "direct_scan_pages"}
        try:
            for ln in (Path(cg) / "memory.stat").read_text(encoding="utf-8").splitlines():
                name, _, value = ln.partition(" ")
                if name in names:
                    out[names[name]] = int(value)
        except (OSError, ValueError):
            pass
        return out

    def cgroup_mem_breakdown(self) -> dict[str, float] | None:
        out: dict[str, float] = {}
        for key, path in (
            ("init_priv", self.top.parent / "init"),
            ("ctl_priv", self.services),
            ("work_priv", self.root),
        ):
            try:
                if (path / "memory.stat").is_file():
                    out[key] = round(_private_gib(path), 2)
            except (OSError, ValueError):
                pass
        return out or None

    def create_unit(self, token: str, *, mem_cap_gib: float | None = None, cores: float | None = None,
                    cpu_cap_cores: float | None = None) -> dict[str, Any]:
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in token)
        cg = self.root / f"att-{safe}"
        cg.mkdir(parents=True, exist_ok=True)
        if mem_cap_gib is not None and mem_cap_gib > 0:
            try:
                (cg / "memory.max").write_text(str(int(mem_cap_gib * GIB)), encoding="utf-8")
                (cg / "memory.oom.group").write_text("1", encoding="utf-8")
            except OSError:
                pass
        _no_swap(cg)
        if cores is not None and cores > 0:
            try:  # the default weight, 100, is one core's share in the medium class
                (cg / "cpu.weight").write_text(str(max(1, min(10000, round(100 * cores)))), encoding="utf-8")
            except OSError:
                pass
        capped: dict[str, Any] = {}
        if cpu_cap_cores is not None and cpu_cap_cores > 0:
            try:
                (cg / "cpu.max").write_text(_cpu_max(cpu_cap_cores), encoding="utf-8")
                capped["cap_cores"] = round(cpu_cap_cores, 3)  # in force: the receipt says so
            except OSError:
                pass
        return {"backend": self.name, "token": token, "cgroup": str(cg), **capped, **self._shared_field()}

    def attach_current_process(self, unit: dict[str, Any]) -> None:
        cg = unit.get("cgroup")
        if not cg:
            return
        try:
            (Path(cg) / "cgroup.procs").write_text(str(os.getpid()), encoding="utf-8")
        except OSError:
            pass

    def _pids(self, cg: Path) -> list[int]:
        try:
            return [int(ln) for ln in (cg / "cgroup.procs").read_text(encoding="utf-8").split() if ln.isdigit()]
        except OSError:
            return []

    def _shard_pids(self, cg: Path, pgid: int | None, own: frozenset[int] = frozenset()) -> list[int]:
        """The processes in the shard's cgroup, after moving the shared services (see
        ContainmentBackend.shared_services) it started out of it, into `ctl`, so its end neither
        counts nor kills them. The shard's own clients of the same name stay: they run in its
        session, which `pgid` leads, or in their parent's. Nothing moves when `pgid` is unknown,
        since a client whose parent ended then looks like a server, nor any process in `own`."""
        pids = self._pids(cg)
        if not self.shared_services or not pids or not pgid:
            return pids
        shared = named_tree_pids(set(self.shared_services), exclude_pgids={pgid}, daemons=True) & (set(pids) - own)
        for p in shared:
            try:
                (self.services / "cgroup.procs").write_text(str(p), encoding="utf-8")
            except OSError:
                pass
        return [p for p in pids if p not in shared] if shared else pids

    def unit_stats(self, unit: dict[str, Any], *, pid: int | None = None, pgid: int | None = None) -> UnitStats:
        cg = Path(unit["cgroup"])
        pids = self._shard_pids(cg, pgid)
        try:
            mem_gib = _private_gib(cg)
        except (OSError, ValueError):
            mem_gib = sum(proc_private_gib(p) for p in pids)
        cpu_s = 0.0
        try:
            for ln in (cg / "cpu.stat").read_text(encoding="utf-8").splitlines():
                if ln.startswith("usage_usec "):
                    cpu_s = int(ln.split()[1]) / 1_000_000.0
                    break
        except (OSError, ValueError):
            cpu_s = sum(proc_cpu_seconds(p) for p in pids)
        return UnitStats(pids=pids, mem_gib=mem_gib, cpu_s=cpu_s, alive=len(pids) > 0)

    def kill_unit(
        self,
        unit: dict[str, Any],
        *,
        pid: int | None = None,
        pgid: int | None = None,
        grace_s: float = 10.0,
    ) -> None:
        cg = Path(unit["cgroup"])
        # What is the shard's now stays the shard's: SIGTERM may end a client's parent, not the client.
        own = frozenset(self._shard_pids(cg, pgid))
        for p in own:
            try:
                os.kill(p, signal.SIGTERM)
            except OSError:
                pass
        deadline = time.monotonic() + max(0.2, grace_s)
        while time.monotonic() < deadline:
            if not self._shard_pids(cg, pgid, own):
                return
            time.sleep(0.2)
        kill_file = cg / "cgroup.kill"
        if kill_file.exists():
            try:
                kill_file.write_text("1", encoding="utf-8")
                return
            except OSError:
                pass
        for p in self._shard_pids(cg, pgid, own):
            try:
                os.kill(p, signal.SIGKILL)
            except OSError:
                pass

    def cleanup_unit(self, unit: dict[str, Any]) -> None:
        cg = unit.get("cgroup")
        if cg:
            try:
                Path(cg).rmdir()
            except OSError:
                pass


class PosixPgidBackend(ContainmentBackend):
    """Portable POSIX process-group/tree containment (macOS & unprivileged Linux containers)."""

    name = "posix"

    def create_unit(self, token: str, *, mem_cap_gib: float | None = None, cores: float | None = None,
                    cpu_cap_cores: float | None = None) -> dict[str, Any]:
        return {"backend": self.name, "token": token, "mem_cap_gib": mem_cap_gib, **self._shared_field()}

    def _descendants(self, root_pid: int | None, pgid: int | None, token: str | None) -> list[int]:
        """The shard's processes without any shared service it started (see shared_services):
        such a server runs in its own session, while the shard's own clients of the same name run
        in the shard's or in their parent's."""
        found = self._unit_pids(root_pid, pgid, token)
        if found and self.shared_services:
            shared = named_tree_pids(set(self.shared_services), exclude_pgids={pgid} if pgid else set(), daemons=True)
            found = [p for p in found if p not in shared]
        return found

    def _unit_pids(self, root_pid: int | None, pgid: int | None, token: str | None) -> list[int]:
        found: set[int] = set()
        if psutil is not None:
            if root_pid:
                try:
                    root = psutil.Process(root_pid)
                    if root.is_running() and root.status() != psutil.STATUS_ZOMBIE:
                        found.add(root.pid)
                        for ch in root.children(recursive=True):
                            if ch.is_running() and ch.status() != psutil.STATUS_ZOMBIE:
                                found.add(ch.pid)
                except Exception:
                    pass
            if pgid:
                for p in psutil.process_iter(["pid"]):
                    try:
                        if os.getpgid(p.pid) == pgid:
                            found.add(p.pid)
                    except OSError:
                        continue
            # Processes that escaped the group (setsid), found by the QUEUE_TOKEN in their
            # environment: psutil reads it on Linux and, for this user's processes, on macOS.
            if token:
                for p in psutil.process_iter(["pid"]):
                    if p.pid in found:
                        continue
                    try:
                        if p.environ().get("QUEUE_TOKEN") == token:
                            found.add(p.pid)
                    # psutil on macOS can raise SystemError over a denied sysctl.
                    except (psutil.Error, OSError, SystemError):
                        continue
            return sorted(found)

        # Pure-stdlib fallback via `ps` (works on macOS and Linux)
        try:
            out = subprocess.check_output(
                ["ps", "-axo", "pid=,ppid=,pgid="], text=True, stderr=subprocess.DEVNULL
            )
            children_map: dict[int, list[int]] = {}
            all_pids: set[int] = set()
            for ln in out.splitlines():
                parts = ln.split()
                if len(parts) < 3:
                    continue
                p, pp, pg = int(parts[0]), int(parts[1]), int(parts[2])
                all_pids.add(p)
                children_map.setdefault(pp, []).append(p)
                if pgid and pg == pgid:
                    found.add(p)
            if root_pid and root_pid in all_pids:
                stack = [root_pid]
                while stack:
                    cur = stack.pop()
                    if cur not in found:
                        found.add(cur)
                        stack.extend(children_map.get(cur, []))
        except Exception:
            if root_pid:
                try:
                    os.kill(root_pid, 0)
                    found.add(root_pid)
                except OSError:
                    pass
        return sorted(found)

    def unit_stats(self, unit: dict[str, Any], *, pid: int | None = None, pgid: int | None = None) -> UnitStats:
        pids = self._descendants(pid, pgid, unit.get("token"))
        mem_gib = sum(proc_private_gib(p) for p in pids)
        pid_cpu_s = {p: proc_cpu_seconds(p) for p in pids}
        cpu_s = sum(pid_cpu_s.values())
        return UnitStats(pids=pids, mem_gib=mem_gib, cpu_s=cpu_s, alive=len(pids) > 0, pid_cpu_s=pid_cpu_s)

    def kill_unit(
        self,
        unit: dict[str, Any],
        *,
        pid: int | None = None,
        pgid: int | None = None,
        grace_s: float = 10.0,
    ) -> None:
        if pgid and pgid > 0:
            try:
                os.killpg(pgid, signal.SIGTERM)
            except OSError:
                pass
        for p in self._descendants(pid, pgid, unit.get("token")):
            try:
                os.kill(p, signal.SIGTERM)
            except OSError:
                pass
        deadline = time.monotonic() + max(0.2, grace_s)
        while time.monotonic() < deadline:
            if not self._descendants(pid, pgid, unit.get("token")):
                return
            time.sleep(0.2)
        if pgid and pgid > 0:
            try:
                os.killpg(pgid, signal.SIGKILL)
            except OSError:
                pass
        for p in self._descendants(pid, pgid, unit.get("token")):
            try:
                os.kill(p, signal.SIGKILL)
            except OSError:
                pass


def _private_gib(cg: Path) -> float:
    """A cgroup's private memory, as the POSIX backend measures a process tree's: anonymous and
    shared memory and swap, not the page cache that `memory.current` also counts."""
    stat = dict(ln.split()[:2] for ln in (cg / "memory.stat").read_text(encoding="utf-8").splitlines() if " " in ln)
    swap = cg / "memory.swap.current"
    swap_b = int(swap.read_text(encoding="utf-8").strip()) if swap.is_file() else 0
    return (int(stat.get("anon", 0)) + int(stat.get("shmem", 0)) + swap_b) / GIB


def _working_set_gib(cg: Path) -> float:
    """A queue cgroup's non-evictable working set: private memory plus `file_mapped` (executables,
    shared libraries, and memory-mapped data files whose eviction triggers refault thrashing)."""
    stat = dict(ln.split()[:2] for ln in (cg / "memory.stat").read_text(encoding="utf-8").splitlines() if " " in ln)
    swap = cg / "memory.swap.current"
    swap_b = int(swap.read_text(encoding="utf-8").strip()) if swap.is_file() else 0
    return (int(stat.get("anon", 0)) + int(stat.get("shmem", 0)) + int(stat.get("file_mapped", 0)) + swap_b) / GIB


def _mem_value(gib: float | None) -> str:
    """A cgroup memory limit of `gib` (None: no limit) as the kernel reads it back: in bytes,
    rounded down to whole pages, as the kernel stores it."""
    if not gib:
        return "max"
    page = os.sysconf("SC_PAGE_SIZE") if hasattr(os, "sysconf") else 4096
    return str(int(gib * GIB) // page * page)


def _cpu_max(cores: float | None) -> str:
    """A cgroup's `cpu.max` for `cores` cores (None: no limit), over periods of 100 ms."""
    quota = "max" if cores is None else str(max(1000, int(round(cores * CPU_MAX_PERIOD_US))))
    return f"{quota} {CPU_MAX_PERIOD_US}"


def _no_swap(cg: Path) -> None:
    """No swap for the cgroup: at its memory limit it is stopped, not slowed to a crawl."""
    try:
        (cg / "memory.swap.max").write_text("0", encoding="utf-8")
    except OSError:
        pass  # no swap accounting: nothing to bar


def _own_cgroup(mount: Path, proc_cgroup: Path = Path("/proc/self/cgroup")) -> Path:
    """This process's cgroup directory (cgroup v2: the `0::` line, relative to the mount)."""
    for line in proc_cgroup.read_text(encoding="utf-8").splitlines():
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0":
            return mount / parts[2].lstrip("/")
    return mount


def _enable_controllers(cg: Path) -> None:
    """Hand the controllers to the children of `cg`, which must hold no process itself."""
    control = cg / "cgroup.subtree_control"
    if not set(CONTROLLERS) <= set(control.read_text(encoding="utf-8").split()):
        control.write_text(" ".join(f"+{c}" for c in CONTROLLERS), encoding="utf-8")


def _is_delegated(cg: Path) -> bool:
    """Whether systemd delegated `cg` (`Delegate=yes`): it marks such a unit's cgroup, and
    leaves everything below it to the unit's processes."""
    try:
        return os.getxattr(cg, "user.delegate") == b"1"
    except (OSError, AttributeError):  # no such mark, or a platform without xattrs
        return False


def _delegated_unit(mount: Path, own: Path | None = None) -> Path | None:
    """The cgroup of the delegated systemd service this process runs in, else None. The process is
    in the unit's `DelegateSubgroup=`, or already below its `dasteam`. In the unit's cgroup itself
    it is refused: once that hands controllers to its children, systemd cannot start the service
    again while a shard of the previous worker still runs in it (`219/CGROUP`). Never a user
    manager's (`user@<uid>.service`), delegated to `systemd --user`, which owns what is below it;
    never the root cgroup, which is all a container's process sees of its own. `own` is the
    process's cgroup where it is not read from `/proc/self/cgroup`."""
    rel = (own or _own_cgroup(mount)).relative_to(mount).parts
    if ".." in rel:  # outside this cgroup namespace
        return None
    # What is above `dasteam` or, before this process moved there, above its subgroup.
    above = rel[: rel.index(DELEGATED)] if DELEGATED in rel[:-1] else rel[:-1]
    if above and above[-1].endswith(".service") and rel[-1] != DELEGATED:
        unit = mount.joinpath(*above)
        if not _is_delegated(unit):
            return None
        if unit.name.startswith("user@"):
            print(f"dasteam containment: {unit.name} is delegated to the user's systemd, not to this process: "
                  "shards run in process groups, without memory caps", file=sys.stderr, flush=True)
            return None
        return unit
    if rel and rel[-1].endswith(".service") and _is_delegated(mount.joinpath(*rel)):
        print(f"dasteam containment: {rel[-1]} has Delegate= but no DelegateSubgroup= (systemd 254 or newer): "
              "shards run in process groups, without memory caps", file=sys.stderr, flush=True)
    return None


def _enter_delegated_unit(mount: Path) -> Path | None:
    """Set up `<unit>/dasteam` in the delegated systemd unit this process runs in, as
    `dasteam-cgroup-setup` does `<mount>/dasteam` for a host, and return it (None: no such unit).
    A cgroup with processes cannot hand controllers to its children, so this process, and any an
    earlier worker of the unit left there, first move into `dasteam/ctl`. Nothing outside the
    unit's cgroup is written."""
    unit = _delegated_unit(mount)
    if unit is None:
        return None
    top = unit / DELEGATED
    procs = top / "ctl" / "cgroup.procs"
    procs.parent.mkdir(parents=True, exist_ok=True)
    if not _own_cgroup(mount).is_relative_to(top):
        procs.write_text(str(os.getpid()), encoding="utf-8")
    for pid in (unit / "cgroup.procs").read_text(encoding="utf-8").split():
        try:
            procs.write_text(pid, encoding="utf-8")
        except OSError:
            pass  # it ended; one that stays makes the next step fail
    _enable_controllers(unit)
    _enable_controllers(top)
    return top


def backend_for_unit(unit: dict[str, Any], current: ContainmentBackend | None = None) -> ContainmentBackend:
    """The backend that handles `unit`: the one that made it (`current` when it did). A shard
    started before a dispatcher switched backends stays with the one it started under. Its shared
    services are `current`'s, else those the unit records (the runner's case)."""
    if current is not None and unit.get("backend", "posix") == current.name:
        return current
    if unit.get("backend") == "cgroupv2" and unit.get("cgroup"):
        backend: ContainmentBackend = CgroupV2Backend(Path(unit["cgroup"]).parent)
    else:
        backend = PosixPgidBackend()
    if current is not None:
        backend.shared_services = current.shared_services
    else:
        backend.shared_services = frozenset(str(n) for n in unit.get("shared_services") or ())
    return backend


def select_containment_backend(
    *,
    prefer_cgroup: bool = True,
    queue: str = "default",
    mem_limit_gib: float | None = None,
    mem_high_margin_gib: float = 2.0,
    cpu_limit_cores: float | None = None,
) -> ContainmentBackend:
    if prefer_cgroup:
        cg = CgroupV2Backend.detect(
            queue=queue,
            mem_limit_gib=mem_limit_gib,
            mem_high_margin_gib=mem_high_margin_gib,
            cpu_limit_cores=cpu_limit_cores,
        )
        if cg is not None:
            return cg
    return PosixPgidBackend()


def apply_process_nice(nice_val: int) -> None:
    """Best-effort in-process CPU (+ macOS/Linux low-prio IO) priority adjustment."""
    try:
        cur = os.nice(0)
        delta = int(nice_val) - cur
        if delta != 0:
            os.nice(delta)
    except OSError:
        pass


def _libc_prctl(option: int, arg2: int) -> int:
    """`prctl(option, arg2, 0, 0, 0)` through the C library: 0, or the `errno` of its failure."""
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(option, arg2, 0, 0, 0) == 0:
        return 0
    return ctypes.get_errno()


def disable_transparent_hugepages(platform: str = sys.platform) -> str | None:
    """Disable transparent huge pages for this process and every process it execs or forks
    (`PR_SET_THP_DISABLE`, kept across `fork` and `execve`). Linux only: elsewhere nothing is
    called. Returns None on success or when skipped, else why it failed (the caller reports it);
    a failure changes nothing else."""
    if platform != "linux":
        return None
    try:
        err = _libc_prctl(PR_SET_THP_DISABLE, 1)
    except (OSError, AttributeError) as e:  # no C library, or one without `prctl`
        return str(e)
    if err == 0:
        return None
    return f"prctl(PR_SET_THP_DISABLE): {os.strerror(err)}"
