# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A process's parent, name, start and command line, on Linux (`/proc`) and macOS (psutil, else `ps`)."""

from __future__ import annotations

import os
import select
import stat
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

try:
    import psutil  # type: ignore
except ImportError:  # pragma: no cover
    psutil = None

# Interpreters a hook command line passes through on its way from the CLI to dasteam.
SHELLS = frozenset({"sh", "bash", "dash", "zsh", "ksh", "fish", "env"})


def parent_and_name(pid: int) -> tuple[int, str] | None:
    """`(parent pid, command name)` of process `pid`; None when it is gone or unreadable."""
    if sys.platform.startswith("linux") and Path("/proc").is_dir():
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None
        # `pid (comm) state ppid ...`; comm may hold spaces and parentheses.
        head, _, rest = stat.rpartition(")")
        fields = rest.split()
        if not head or len(fields) < 2:
            return None
        return int(fields[1]), head.split("(", 1)[1] if "(" in head else ""
    try:
        out = subprocess.run(["ps", "-o", "ppid=", "-o", "comm=", "-p", str(pid)], capture_output=True, text=True,
                             timeout=2).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    ppid, _, comm = out.partition(" ")
    try:
        return int(ppid), os.path.basename(comm.strip())
    except ValueError:
        return None


def started(pid: int) -> str | None:
    """When process `pid` started, as a mark that a later process given the same pid does not
    share: this boot's id and the start in clock ticks since boot on Linux (`/proc`), the start
    time elsewhere (psutil, else `ps`). Compared only with a mark from this function. None when the
    process is gone, a zombie or unreadable."""
    if sys.platform.startswith("linux") and Path("/proc").is_dir():
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
            boot = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()
        except OSError:
            return None
        # `pid (comm) state ppid ... starttime` (field 22); comm may hold spaces and parentheses.
        fields = stat.rpartition(")")[2].split()
        if len(fields) < 20 or fields[0] in ("Z", "X"):
            return None
        return f"{boot}:{fields[19]}"
    if psutil is not None:
        try:
            p = psutil.Process(pid)
            if p.status() == psutil.STATUS_ZOMBIE:
                return None
            return repr(p.create_time())
        # psutil on macOS can raise SystemError over a denied sysctl.
        except (psutil.Error, OSError, SystemError):
            return None
    try:
        out = subprocess.run(["ps", "-o", "stat=", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True,
                             timeout=2).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    state, _, start = out.partition(" ")
    return None if not start or state.startswith("Z") else " ".join(start.split())


def cmdline(pid: int) -> list[str] | None:
    """The command line (argv) of process `pid`; None when it is gone or unreadable."""
    if sys.platform.startswith("linux") and Path("/proc").is_dir():
        try:
            raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        except OSError:
            return None
        args = raw.decode("utf-8", errors="replace").split("\0")
        if args and args[-1] == "":
            args.pop()
        return args or None
    if psutil is not None:  # the argv itself: an argument holding a space stays one
        try:
            return psutil.Process(pid).cmdline() or None
        except (psutil.Error, OSError):
            return None
    try:  # `ps` joins the argv with spaces: split back, an argument holding one is split too
        out = subprocess.run(["ps", "-o", "args=", "-p", str(pid)], capture_output=True, text=True,
                             timeout=2).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    return out.split() or None


def environ(pid: int) -> dict[str, str] | None:
    """The environment of process `pid`: from `/proc` on Linux, else through psutil (macOS lets
    a process read those of its own user); None when it is gone or unreadable."""
    if sys.platform.startswith("linux") and Path("/proc").is_dir():
        try:
            raw = Path(f"/proc/{pid}/environ").read_bytes().decode("utf-8", "replace")
        except OSError:
            return None
        return dict(kv.split("=", 1) for kv in raw.split("\0") if "=" in kv)
    if psutil is None:
        return None
    try:
        return dict(psutil.Process(pid).environ())
    # psutil on macOS can raise SystemError over a denied sysctl.
    except (psutil.Error, OSError, SystemError):
        return None


def children(pid: int) -> list[tuple[int, str]]:
    """`(pid, command name)` of each child process of `pid`, in pid order; empty when it has none
    or it is gone."""
    found: list[tuple[int, str]] = []
    if sys.platform.startswith("linux") and Path("/proc").is_dir():
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            info = parent_and_name(int(entry.name))
            if info is not None and info[0] == pid:
                found.append((int(entry.name), info[1]))
        return sorted(found)
    try:
        out = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "ppid=", "-o", "comm="], capture_output=True, text=True,
                             timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return []
    for line in out.splitlines():
        parts = line.split(None, 2)
        if len(parts) == 3 and parts[0].isdigit() and parts[1] == str(pid):
            found.append((int(parts[0]), os.path.basename(parts[2].strip())))
    return sorted(found)


def cli_process(start: int | None = None, *, helpers: frozenset[str] = frozenset(), depth: int = 6,
                shared: Callable[[int], bool] | None = None) -> int | None:
    """The agent CLI process that runs this process, a hook or a tool command such as `msg wait`:
    the first ancestor from `start` (default this process's parent) that is not a shell, Python
    (the hook's launcher) or one of the CLI's `helpers`, the processes it runs its hooks and tool
    commands in (see `CliAdapter.helpers`). None when that process is `shared` (see
    `CliAdapter.is_shared_server`): a server many sessions run in is not the CLI of this one."""
    pid = start if start is not None else os.getppid()
    for _ in range(depth):
        if pid <= 1:
            return None
        info = parent_and_name(pid)
        if info is None:
            return None
        ppid, name = info
        base = name.lower()
        if base not in SHELLS and base not in helpers and not base.startswith("python"):
            return None if shared is not None and shared(pid) else pid
        pid = ppid
    return None


def pipe_read_end_closed(fd: int) -> bool:
    """True when `fd` is a pipe (FIFO) whose read end is closed so no reader can consume writes.

    On Linux `poll(fd, 0)` reports `POLLERR` once the read end closes, whereas on macOS/BSD
    `poll` is backed by kqueue and registers no filter for `events == 0`, returning no events even
    after `PIPE_EOF`. Requesting `POLLOUT` registers the write filter on both OSes (`POLLHUP` on
    macOS, `POLLERR` on Linux) without false positives while a reader remains open (empty or full
    buffer). Falls back to `select.kqueue` (`KQ_FILTER_WRITE` / `KQ_EV_EOF`) if `select.poll` is
    absent.
    """
    try:
        if not stat.S_ISFIFO(os.fstat(fd).st_mode):
            return False
    except OSError:
        return False
    if hasattr(select, "poll"):
        try:
            poller = select.poll()
            poller.register(fd, select.POLLOUT)
            events = poller.poll(0)
            return bool(events and (events[0][1] & (select.POLLERR | select.POLLHUP | select.POLLNVAL)))
        except OSError:
            return False
    if hasattr(select, "kqueue"):
        try:
            kq = select.kqueue()
        except OSError:
            return False
        try:
            ev = select.kevent(fd, filter=select.KQ_FILTER_WRITE, flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT)
            events = kq.control([ev], 1, 0)
            return bool(events and (events[0].flags & (select.KQ_EV_EOF | select.KQ_EV_ERROR)))
        except OSError:
            return False
        finally:
            kq.close()
    return False
