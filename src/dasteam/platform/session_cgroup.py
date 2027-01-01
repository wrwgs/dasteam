# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A cgroup per managed session, `dasteam/sessions/<topic>.<member>` beside the queue's `dasteam/work`
(docs/managed.md, "A session's cgroup"): the member's CLI and everything it starts stay in it, its
memory is read from it, and `memory.high` and `cpu.max` hold it back. Never `memory.max`: the kernel
would choose what to kill, and could choose the CLI. At `memory.high` everything in the session hangs,
the CLI too; `relieve` ends the largest process that is not the CLI's.

The one server that all sessions of a CLI share on a host (Codex's) gets such a cgroup too, `SERVER`:
it runs their tool commands, and nothing starts it from here, so `hold` moves it in.

Linux with cgroup v2 set up by `dasteam-cgroup-setup` only; elsewhere every function here does nothing."""

from __future__ import annotations

import os
import select
import signal
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

from . import containment
from .metrics import proc_private_gib, process_table
from .process import SHELLS, environ

SESSIONS = "sessions"
SERVER = "_codex-server"  # the shared server's cgroup: a session's name has a dot and starts with no `_`
MEMBER_ENV = "DASTEAM_MANAGED"  # whose session a process is of, `<topic>/<member>` (`managed.team.MANAGED_ENV`)
# `cpu.weight` of all the sessions together, beside 100 for the queue's shards: 4:1, as
# `dasteam-cgroup-setup` weights the agents it leaves in `init`.
SESSIONS_WEIGHT = 400
# From this share of its `memory.high` on, a session's largest process is looked up, for the alert.
ALERT_SHARE = 0.6
# A session is at its limit from this share of it on (`held_gib`), while the kernel throttles it.
FULL_SHARE = 0.9
# What must be ended to make a difference, as a share of the limit, where the CLI's own children hold more.
WORTH_SHARE = 0.05
# How long a process has to exit after SIGTERM, before SIGKILL.
TERM_GRACE_S = 10.0
PROC = Path("/proc")


def _top(mount: Path) -> Path | None:
    """`<mount>/dasteam` where it is set up, else None. None also inside a queue shard: nothing leaves a
    shard's cgroup, and a test's `serve` in one must not act on the host's live sessions."""
    if sys.platform != "linux" or os.environ.get("DASTEAM_CGROUP", "").lower() in ("off", "0", "false"):
        return None
    top = mount / containment.DELEGATED
    if not (mount / "cgroup.controllers").is_file() or not top.is_dir():
        return None
    return None if containment._own_cgroup(mount).is_relative_to(top / "work") else top


def available(mount: Path | None = None) -> bool:
    """Whether sessions started here get a cgroup."""
    return _top(mount or containment.CGROUP_MOUNT) is not None


def enter(topic: str, member: str, *, mem_high_gib: float | None = None, cpu_max_cores: float | None = None,
          mount: Path | None = None) -> Path | None:
    """Move this process, which becomes the member's CLI, into the member's cgroup with these limits
    (None: none), and return it. What an earlier session of the member left running there counts with
    it. None where there are no cgroups, and inside a queue shard.
    Raises OSError when the cgroup cannot be made, limited or entered."""
    mount = mount or containment.CGROUP_MOUNT
    top = _top(mount)
    if top is None:
        return None
    cg = _limited(top, f"{topic}.{member}", mem_high_gib, cpu_max_cores)
    (cg / "cgroup.procs").write_text(str(os.getpid()), encoding="utf-8")
    return cg


def _limited(top: Path, name: str, mem_high_gib: float | None, cpu_max_cores: float | None) -> Path:
    """The cgroup `sessions/<name>`, made when it is not there, with these limits; also without one, since
    an earlier session may have had it."""
    sessions = top / SESSIONS
    sessions.mkdir(exist_ok=True)
    _set(sessions / "cpu.weight", str(SESSIONS_WEIGHT))
    containment._enable_controllers(sessions)
    cg = sessions / name
    cg.mkdir(exist_ok=True)
    _set(cg / "memory.high", containment._mem_value(mem_high_gib))
    try:  # with a limit no swap: a session swapping past it would pause the queue's starts on the whole host
        _set(cg / "memory.swap.max", "0" if mem_high_gib else "max")
    except OSError:
        pass  # no swap accounting: nothing to bar
    _set(cg / "cpu.max", containment._cpu_max(cpu_max_cores))
    return cg


def _set(path: Path, value: str) -> None:
    if path.read_text(encoding="utf-8").strip() != value:
        path.write_text(value, encoding="utf-8")


def hold(is_server: Callable[[int, str], bool], *, mem_high_gib: float | None = None,
         cpu_max_cores: float | None = None, mount: Path | None = None) -> None:
    """Move the shared server's processes (`is_server`, by pid and command name) and all they started into
    `SERVER`, with these limits. What they start later is born there, so a pass normally only reads. Left
    where it is: what runs in the rest of `dasteam`, services and shards. The memory a process already
    has stays charged to the cgroup it came from. Raises OSError when the cgroup cannot be made."""
    mount = mount or containment.CGROUP_MOUNT
    top = _top(mount)
    if top is None:
        return
    children: dict[int, list[int]] = {}
    look: list[int] = []
    for pid, parent, _group, name in process_table():
        children.setdefault(parent, []).append(pid)
        if is_server(pid, name):
            look.append(pid)
    if not look:
        return
    cg = _limited(top, SERVER, mem_high_gib, cpu_max_cores)
    there = set(_pids(cg))
    seen: set[int] = set()
    while look:
        pid = look.pop()
        if pid in seen:
            continue
        seen.add(pid)
        look += children.get(pid, [])
        if pid in there:
            continue
        try:
            own = containment._own_cgroup(mount, PROC / str(pid) / "cgroup")
            if not own.is_relative_to(top) or own.is_relative_to(top / SESSIONS):
                (cg / "cgroup.procs").write_text(str(pid), encoding="utf-8")
        except OSError:
            continue  # it ended, or is another user's


def leave(mount: Path | None = None) -> None:
    """Move this process from a session's cgroup to `dasteam/ctl`, before it starts a service or a tmux
    server: those outlive the session and must not share its limits. Nothing when it is in none."""
    mount = mount or containment.CGROUP_MOUNT
    top = _top(mount)
    try:
        if top is not None and containment._own_cgroup(mount).is_relative_to(top / SESSIONS):
            ctl = top / "ctl"
            ctl.mkdir(exist_ok=True)
            (ctl / "cgroup.procs").write_text(str(os.getpid()), encoding="utf-8")
    except OSError as e:
        print(f"dasteam: could not leave the session's cgroup: {e}", file=sys.stderr, flush=True)


def _largest(pids: list[int], proc: Path = PROC) -> dict[str, Any] | None:
    """The process with the most private memory: its `pid`, its command's name (never its arguments,
    which can hold secrets), its working directory, its GiB, and the member it runs for (`of`:
    `<topic>/<member>`, None when its environment names none)."""
    gib, pid = max(((proc_private_gib(p), p) for p in pids), default=(0.0, 0))
    if gib <= 0:
        return None
    try:
        command = (proc / str(pid) / "comm").read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return None  # it ended
    try:
        cwd = os.readlink(proc / str(pid) / "cwd")
    except OSError:
        cwd = None
    return {"pid": pid, "command": command, "cwd": cwd, "gib": round(gib, 2), "of": (environ(pid) or {}).get(MEMBER_ENV)}


class _Proc(NamedTuple):
    parent: int
    group: int
    session: int
    tty: int
    name: str


def _table(pids: list[int], proc: Path = PROC) -> dict[int, _Proc]:
    out = {}
    for pid in pids:
        try:
            head, _, rest = (proc / str(pid) / "stat").read_text(encoding="utf-8", errors="replace").rpartition(")")
            f = rest.split()  # after `pid (comm)`: state ppid pgrp session tty_nr ...
            out[pid] = _Proc(int(f[1]), int(f[2]), int(f[3]), int(f[4]), head.partition("(")[2])
        except (OSError, ValueError, IndexError):
            continue  # it ended
    return out


def _clis(procs: dict[int, _Proc], cli_pid: int | None, helpers: frozenset[str]) -> tuple[set[int], set[int]]:
    """Which of a session's processes are its CLI, and which may be ended.

    The CLI: the pane's process (it leads a session with a terminal, and its parent, tmux or sshd, is
    outside), the recorded CLI process `cli_pid` with its ancestors, and the CLI's `helpers`, which run
    its tool commands. Where no recorded process is there, a launcher may run the CLI as its child, so
    the pane's whole process group counts.

    What a tool command started may be ended: the CLI's child it descends from is a shell or a helper,
    or the process it descends from has lost its parent. Any other child of the CLI, such as a language
    or MCP server, and what that started is the CLI's own. Nothing may be ended when no CLI can be told."""
    panes = {p for p, s in procs.items() if s.session == p and s.tty and s.parent not in procs}
    known = cli_pid is not None and cli_pid in procs
    if not panes and not known:
        return set(procs), set()
    cli = set(panes)
    pid = cli_pid if known else None
    while pid is not None and pid in procs:
        cli.add(pid)
        pid = procs[pid].parent
    if not known:
        cli |= {p for p, s in procs.items() if s.group in panes}
    helping: set[int] = set()
    look = list(cli) if helpers else []
    while look:
        parent = look.pop()
        for p, s in procs.items():
            if s.parent == parent and p not in cli:
                if s.name in helpers:
                    helping.add(p)
                elif s.name in SHELLS:
                    look.append(p)
    endable = set()
    for p in procs.keys() - cli - helping:
        first = p  # the process it descends from that the CLI started, or that has lost its parent
        while procs[first].parent in procs and procs[first].parent not in cli:
            first = procs[first].parent
        if procs[first].parent not in procs or (first != p and (first in helping or procs[first].name in SHELLS)):
            endable.add(p)
    return cli | helping, endable


def _end(pid: int, cg: Path, grace_s: float = TERM_GRACE_S) -> str | None:
    """End process `pid` of `cg`: SIGTERM, and SIGKILL when it is still there after `grace_s`. The
    signal it took, None when it had ended by itself. The pidfd holds on to the process, so that no
    later one with its pid is signalled."""
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return None
    try:
        if pid not in _pids(cg):
            return None
        poller = select.poll()
        poller.register(fd, select.POLLIN)  # readable once the process has ended
        signal.pidfd_send_signal(fd, signal.SIGTERM)
        if poller.poll(grace_s * 1000):
            return "SIGTERM"
        signal.pidfd_send_signal(fd, signal.SIGKILL)
        poller.poll(5000)
        return "SIGKILL"
    except ProcessLookupError:
        return "SIGTERM"  # it ended between the two
    finally:
        os.close(fd)


def relieve(name: str, *, cli_pid: int | None, helpers: frozenset[str] = frozenset(),
            mount: Path | None = None) -> dict[str, Any] | None:
    """End the largest process of the session cgroup `name` (`<topic>.<member>`, or `SERVER`) that may be
    ended (`_clis`; of the shared server's, all but Codex's own) and return it as `_largest` does, with
    the `signal` it took. Nothing is ended, and the largest process is returned with `signal` None, when
    that is the CLI or the server, or when it is the CLI's own child and no other process holds
    `WORTH_SHARE` of the limit. None when nothing was found, or it ended by itself. Raises OSError when
    it cannot be ended."""
    top = _top(mount or containment.CGROUP_MOUNT)
    if top is None:
        return None
    cg = top / SESSIONS / name
    pids = _pids(cg)
    big = _largest(pids)
    if big is None:
        return None
    procs = _table(pids)
    if name == SERVER:
        cli = {p for p, s in procs.items() if s.name.startswith("codex")}
        endable = procs.keys() - cli
    else:
        cli, endable = _clis(procs, cli_pid, helpers)
    if big["pid"] not in endable:
        next_big = _largest(sorted(endable))
        if big["pid"] in cli or next_big is None or next_big["gib"] < WORTH_SHARE * _high_gib(cg):
            return {**big, "signal": None}
        big = next_big
    took = _end(big["pid"], cg)
    return {**big, "signal": took} if took else None


def _high_gib(cg: Path) -> float:
    high = (cg / "memory.high").read_text(encoding="utf-8").strip()
    return 0.0 if high == "max" else int(high) / containment.GIB


def _pids(cg: Path) -> list[int]:
    try:
        return [int(p) for p in (cg / "cgroup.procs").read_text(encoding="utf-8").split()]
    except OSError:
        return []


def sessions(mount: Path | None = None) -> list[dict[str, Any]]:
    """The sessions' cgroups on this host that hold a process: `topic`, `member`, private memory
    `mem_gib` (anonymous, shared and swapped: page cache is not counted, since the kernel drops it
    first), the limits in force `high_gib` and `cpu_cores` (None: none), and, from `ALERT_SHARE` of
    `high_gib` on, the `largest` process. `full`: it holds `FULL_SHARE` of its memory limit in what the
    kernel cannot just drop (with the mapped files: programs, libraries, data), and `high_events`: how
    often the kernel has throttled it at the limit. The shared server's has the topic ""."""
    top = _top(mount or containment.CGROUP_MOUNT)
    try:
        dirs = sorted(d for d in (top / SESSIONS).iterdir() if d.is_dir()) if top is not None else []
    except OSError:
        return []  # no session has started yet
    out: list[dict[str, Any]] = []
    for cg in dirs:
        topic, _, member = cg.name.rpartition(".")  # a member's name has no dot; a topic may
        try:
            pids = _pids(cg)
            if not pids or not (topic or cg.name == SERVER):
                continue
            mem = containment._private_gib(cg)
            high = (cg / "memory.high").read_text(encoding="utf-8").strip()
            quota, period = (cg / "cpu.max").read_text(encoding="utf-8").split()
            held = containment._working_set_gib(cg)
            events = dict(ln.split() for ln in (cg / "memory.events").read_text(encoding="utf-8").splitlines())
        except (OSError, ValueError):
            continue
        high_gib = None if high == "max" else int(high) / containment.GIB
        row: dict[str, Any] = {
            "topic": topic, "member": member, "mem_gib": round(mem, 2),
            "high_gib": None if high_gib is None else round(high_gib, 2),
            "cpu_cores": None if quota == "max" else round(int(quota) / int(period), 2),
            "full": high_gib is not None and held >= FULL_SHARE * high_gib, "high_events": int(events.get("high", 0))}
        if high_gib and mem > ALERT_SHARE * high_gib:
            row["largest"] = _largest(pids)
        out.append(row)
    return out


__all__ = ["ALERT_SHARE", "SERVER", "available", "enter", "hold", "leave", "relieve", "sessions"]
