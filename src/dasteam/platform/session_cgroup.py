# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A cgroup per managed session, `dasteam/sessions/<topic>.<member>` beside the queue's `dasteam/work`
(docs/managed.md, "A session's cgroup"): the member's CLI and everything it starts stay in it, its
memory is read from it, and `memory.high` and `cpu.max` hold it back. Never `memory.max`: a CLI that
stalls is seen and recovered, one that is killed loses work.

Linux with cgroup v2 set up by `dasteam-cgroup-setup` only; elsewhere every function here does nothing."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

from . import containment
from .metrics import proc_private_gib

SESSIONS = "sessions"
# `cpu.weight` of all the sessions together, beside 100 for the queue's shards: 4:1, as
# `dasteam-cgroup-setup` weights the agents it leaves in `init`.
SESSIONS_WEIGHT = 400
# From this share of its `memory.high` on, a session's largest process is looked up, for the alert.
ALERT_SHARE = 0.6


def _top(mount: Path) -> Path | None:
    """`<mount>/dasteam` where it is set up, else None."""
    if sys.platform != "linux" or os.environ.get("DASTEAM_CGROUP", "").lower() in ("off", "0", "false"):
        return None
    top = mount / containment.DELEGATED
    return top if (mount / "cgroup.controllers").is_file() and top.is_dir() else None


def available(mount: Path | None = None) -> bool:
    """Whether sessions started here get a cgroup."""
    return _top(mount or containment.CGROUP_MOUNT) is not None


def enter(topic: str, member: str, *, mem_high_gib: float | None = None, cpu_max_cores: float | None = None,
          mount: Path | None = None) -> Path | None:
    """Move this process, which becomes the member's CLI, into the member's cgroup with these limits
    (None: none), and return it. What an earlier session of the member left running there counts with
    it. None where there are no cgroups, and inside a queue shard, whose cgroup nothing may leave.
    Raises OSError when the cgroup cannot be made, limited or entered."""
    mount = mount or containment.CGROUP_MOUNT
    top = _top(mount)
    if top is None or containment._own_cgroup(mount).is_relative_to(top / "work"):
        return None
    sessions = top / SESSIONS
    sessions.mkdir(exist_ok=True)
    (sessions / "cpu.weight").write_text(str(SESSIONS_WEIGHT), encoding="utf-8")
    containment._enable_controllers(sessions)
    cg = sessions / f"{topic}.{member}"
    cg.mkdir(exist_ok=True)
    # Before the CLI is in it, and also without a limit: an earlier session may have had one.
    (cg / "memory.high").write_text(containment._mem_value(mem_high_gib), encoding="utf-8")
    try:  # with a limit no swap: a session swapping past it would pause the queue's starts on the whole host
        (cg / "memory.swap.max").write_text("0" if mem_high_gib else "max", encoding="utf-8")
    except OSError:
        pass  # no swap accounting: nothing to bar
    (cg / "cpu.max").write_text(containment._cpu_max(cpu_max_cores), encoding="utf-8")
    (cg / "cgroup.procs").write_text(str(os.getpid()), encoding="utf-8")
    return cg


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


def _largest(pids: list[int], proc: Path = Path("/proc")) -> dict[str, Any] | None:
    """The process with the most private memory: its command's name (never its arguments, which can
    hold secrets), its working directory and its GiB."""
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
    return {"command": command, "cwd": cwd, "gib": round(gib, 2)}


def sessions(mount: Path | None = None) -> list[dict[str, Any]]:
    """The sessions' cgroups on this host that hold a process: `topic`, `member`, private memory
    `mem_gib` (anonymous, shared and swapped: page cache is not counted, since the kernel drops it
    first), the limits in force `high_gib` and `cpu_cores` (None: none), and, from `ALERT_SHARE` of
    `high_gib` on, the `largest` process."""
    top = _top(mount or containment.CGROUP_MOUNT)
    try:
        dirs = sorted(d for d in (top / SESSIONS).iterdir() if d.is_dir()) if top is not None else []
    except OSError:
        return []  # no session has started yet
    out: list[dict[str, Any]] = []
    for cg in dirs:
        topic, _, member = cg.name.rpartition(".")  # a member's name has no dot; a topic may
        try:
            pids = [int(p) for p in (cg / "cgroup.procs").read_text(encoding="utf-8").split()]
            if not topic or not pids:
                continue
            mem = containment._private_gib(cg)
            high = (cg / "memory.high").read_text(encoding="utf-8").strip()
            quota, period = (cg / "cpu.max").read_text(encoding="utf-8").split()
        except (OSError, ValueError):
            continue
        high_gib = None if high == "max" else int(high) / containment.GIB
        row: dict[str, Any] = {
            "topic": topic, "member": member, "mem_gib": round(mem, 2),
            "high_gib": None if high_gib is None else round(high_gib, 2),
            "cpu_cores": None if quota == "max" else round(int(quota) / int(period), 2)}
        if high_gib and mem > ALERT_SHARE * high_gib:
            row["largest"] = _largest(pids)
        out.append(row)
    return out


__all__ = ["ALERT_SHARE", "available", "enter", "leave", "sessions"]
