"""Cross-platform process containment & reaping: Linux cgroup v2 or POSIX process-group."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .metrics import GIB, named_tree_pids, proc_cpu_seconds, proc_private_gib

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
    # Process names of shared services (e.g. a compile server). A shard that starts one
    # leaves it running with the shard's environment; it still belongs to no shard, so the
    # backend neither counts nor kills it (or what it runs) as the shard's.
    shared_services: frozenset[str] = frozenset()

    def create_unit(self, token: str, *, mem_cap_gib: float | None = None) -> dict[str, Any]:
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


class CgroupV2Backend(ContainmentBackend):
    """Linux cgroup v2 per-attempt containment (exact memory, kernel OOM cap, zero-escape kill)."""

    name = "cgroupv2"

    def __init__(self, root: Path) -> None:
        self.root = root

    @classmethod
    def detect(cls) -> CgroupV2Backend | None:
        if sys.platform != "linux":
            return None
        cg_base = Path("/sys/fs/cgroup")
        if not (cg_base / "cgroup.controllers").is_file():
            return None
        # Find current process's cgroup path
        rel = ""
        try:
            for line in Path("/proc/self/cgroup").read_text(encoding="utf-8").splitlines():
                parts = line.split(":", 2)
                if len(parts) == 3 and parts[0] == "0":
                    rel = parts[2].lstrip("/")
                    break
        except OSError:
            return None
        parent = cg_base / rel if rel else cg_base
        work_root = parent / "dasteam-work"
        try:
            work_root.mkdir(exist_ok=True)
            probe = work_root / f".probe-{os.getpid()}"
            probe.mkdir(exist_ok=True)
            probe.rmdir()
            # Verify memory controller can be delegated if possible
            return cls(work_root)
        except OSError:
            return None

    def create_unit(self, token: str, *, mem_cap_gib: float | None = None) -> dict[str, Any]:
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in token)
        cg = self.root / f"att-{safe}"
        cg.mkdir(parents=True, exist_ok=True)
        if mem_cap_gib is not None and mem_cap_gib > 0:
            try:
                (cg / "memory.max").write_text(str(int(mem_cap_gib * GIB)), encoding="utf-8")
                (cg / "memory.oom.group").write_text("1", encoding="utf-8")
            except OSError:
                pass
        return {"backend": self.name, "token": token, "cgroup": str(cg)}

    def attach_current_process(self, unit: dict[str, Any]) -> None:
        cg = unit.get("cgroup")
        if not cg:
            return
        try:
            (Path(cg) / "cgroup.procs").write_text(str(os.getpid()), encoding="utf-8")
        except OSError:
            pass

    def unit_stats(self, unit: dict[str, Any], *, pid: int | None = None, pgid: int | None = None) -> UnitStats:
        cg = Path(unit["cgroup"])
        pids: list[int] = []
        try:
            for ln in (cg / "cgroup.procs").read_text(encoding="utf-8").splitlines():
                if ln.strip().isdigit():
                    pids.append(int(ln.strip()))
        except OSError:
            pass
        mem_gib = 0.0
        try:
            mem_gib = int((cg / "memory.current").read_text(encoding="utf-8").strip()) / GIB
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
        stats = self.unit_stats(unit)
        for p in stats.pids:
            try:
                os.kill(p, signal.SIGTERM)
            except OSError:
                pass
        deadline = time.monotonic() + max(0.2, grace_s)
        while time.monotonic() < deadline:
            if not self.unit_stats(unit).alive:
                return
            time.sleep(0.2)
        kill_file = cg / "cgroup.kill"
        if kill_file.exists():
            try:
                kill_file.write_text("1", encoding="utf-8")
                return
            except OSError:
                pass
        for p in self.unit_stats(unit).pids:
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

    def create_unit(self, token: str, *, mem_cap_gib: float | None = None) -> dict[str, Any]:
        return {"backend": self.name, "token": token, "mem_cap_gib": mem_cap_gib}

    def _descendants(self, root_pid: int | None, pgid: int | None, token: str | None) -> list[int]:
        """The shard's processes without any shared service it started (see shared_services):
        such a server runs in its own process group, while the shard's own clients of the same
        name stay in the shard's."""
        found = self._unit_pids(root_pid, pgid, token)
        if found and self.shared_services:
            shared = named_tree_pids(set(self.shared_services), exclude_pgids={pgid} if pgid else set())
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
            # On Linux only, optionally catch setsid-escaped orphans tagged with QUEUE_TOKEN
            if sys.platform == "linux" and token:
                for p in psutil.process_iter(["pid"]):
                    if p.pid in found:
                        continue
                    try:
                        env_b = Path(f"/proc/{p.pid}/environ").read_bytes()
                        if f"QUEUE_TOKEN={token}".encode("utf-8") in env_b:
                            found.add(p.pid)
                    except OSError:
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


def select_containment_backend(*, prefer_cgroup: bool = True) -> ContainmentBackend:
    if prefer_cgroup:
        cg = CgroupV2Backend.detect()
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
