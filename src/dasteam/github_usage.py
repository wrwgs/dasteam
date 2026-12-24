# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam github-usage`: who spends the account's GitHub quota, from the call logs.

The call log directory holds two kinds of JSON-lines files, one per host:

- `<host>.jsonl`, written by the `gh` wrapper: one line per `gh` invocation (`t`, `args`, `exit`,
  `cwd`, `chain`, `claude_session`, `codex_session`, `queue_who`). An invocation may make several
  requests, REST or GraphQL; the wrapper cannot tell which.
- `daemon-<host>.jsonl`, written by the monitor's `GitHubClient`: one line per REST request
  (`t`, `path`, `status`, `remaining`, `used`, `reset`, `serving`: the pull request or run and
  its watchers, `watches`: their ids). A `304` is free.

The report gives `gh` invocations per hour by caller (the member whose session ran it, from the
sessions table, with the scratch tree it ran in; else the queue identity; else host and process
chain), the top `gh` commands, the daemon's counted (not `304`) requests per hour by pull request, and for
each quota window (by its reset) the quota's `Used` as the daemon last saw it beside the daemon's
own counted requests up to then: the rest was spent by other clients of the account (`gh`, MCP
servers, apps acting as the user).
"""

from __future__ import annotations

import json
import os
import re
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable

from .util import UsageError

LOG_DIR_ENV = "GITHUB_CALL_LOG_DIR"
DAEMON_PREFIX = "daemon-"
_SINCE_RE = re.compile(r"^(\d+(?:\.\d+)?)([smhd]?)$")
_UNIT_S = {"": 1.0, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}


def parse_since(text: str) -> float:
    """`90m`, `1h`, `2d` or seconds -> seconds."""
    m = _SINCE_RE.match(text.strip())
    if not m:
        raise UsageError(f"--since takes a duration such as 30m, 1h or 2d, not {text!r}")
    return float(m.group(1)) * _UNIT_S[m.group(2)]


def log_dir(explicit: str | None, monitor_config: dict[str, Any]) -> Path:
    """`--dir`, else `GITHUB_CALL_LOG_DIR`, else `[monitor] github_call_log`."""
    d = explicit or os.environ.get(LOG_DIR_ENV) or monitor_config.get("github_call_log")
    if not d:
        raise UsageError(f"no GitHub call log directory: pass --dir, set {LOG_DIR_ENV} or [monitor] github_call_log")
    return Path(d)


def read_logs(directory: Path, since: float) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(gh wrapper records, daemon records) at or after `since`, each in time order. Lines that
    are not JSON objects with a time are skipped (a write cut off by a crash)."""
    gh: list[dict[str, Any]] = []
    daemon: list[dict[str, Any]] = []
    for f in sorted(directory.glob("*.jsonl")):
        out = daemon if f.name.startswith(DAEMON_PREFIX) else gh
        with f.open(encoding="utf-8", errors="replace") as fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                    t = float(rec["t"])
                except (ValueError, KeyError, TypeError):
                    continue
                if t >= since:
                    out.append(rec)
    gh.sort(key=lambda r: r["t"])
    daemon.sort(key=lambda r: r["t"])
    return gh, daemon


class Callers:
    """Names the caller of a `gh` record: member, scratch tree, queue identity, or host and chain."""

    def __init__(self, sessions: Iterable[dict[str, Any]], scratch_root: Path | None) -> None:
        self.member: dict[str, str] = {}
        for s in sessions:
            for key in (s.get("session_id"), s.get("thread_id")):
                if key:
                    self.member[str(key)] = str(s["agent_disp"])
        self.scratch_root = str(scratch_root).rstrip("/") + "/" if scratch_root else None

    def tree(self, cwd: str) -> str | None:
        if self.scratch_root and cwd.startswith(self.scratch_root):
            return cwd[len(self.scratch_root):].split("/", 1)[0] or None
        return None

    def of(self, rec: dict[str, Any]) -> str:
        session = rec.get("claude_session") or rec.get("codex_session")
        who = self.member.get(str(session)) if session else None
        who = who or rec.get("queue_who")
        if not who:
            who = f"{rec.get('host', '?')}:{rec.get('chain') or '?'}"
            if session:
                who += f" (session {str(session)[:8]})"
        tree = self.tree(str(rec.get("cwd") or ""))
        return f"{who} [{tree}]" if tree else who


def command(args: list[str]) -> str:
    """The `gh` command of an invocation: its first two words that are not options."""
    words = [a for a in args if not a.startswith("-")]
    return " ".join(words[:2]) or "(none)"


def hour(t: float) -> str:
    return time.strftime("%m-%d %H:00", time.localtime(t))


def counted(rec: dict[str, Any]) -> bool:
    """Whether a daemon request counts against the quota: every answer but a `304` (a request
    that got no answer is not known to have counted)."""
    return rec.get("status") is not None and rec.get("status") != 304


def report(gh: list[dict[str, Any]], daemon: list[dict[str, Any]], callers: Callers, top: int = 10) -> dict[str, Any]:
    by_hour: dict[str, Counter[str]] = defaultdict(Counter)
    commands: Counter[str] = Counter()
    for r in gh:
        by_hour[hour(r["t"])][callers.of(r)] += 1
        commands[command(list(r.get("args") or []))] += 1
    daemon_hours: dict[str, dict[str, Any]] = {}
    for r in daemon:
        h = daemon_hours.setdefault(hour(r["t"]), {"requests": 0, "counted": 0, "by_watch": Counter()})
        h["requests"] += 1
        if counted(r):
            h["counted"] += 1
            h["by_watch"][r.get("serving") or "(none)"] += 1
    # Per quota window (its reset): the largest `Used` the daemon saw and its own counted
    # requests up to that response; `Used` counts the calls of every client of the account.
    windows: dict[int, dict[str, Any]] = {}
    for r in daemon:
        reset = r.get("reset")
        if reset is None:
            continue
        w = windows.setdefault(int(reset), {"used": None, "seen": None, "daemon": 0, "daemon_at_used": 0})
        if counted(r):
            w["daemon"] += 1
        used = r.get("used")
        if used is not None and (w["used"] is None or used >= w["used"]):
            w["used"], w["seen"], w["daemon_at_used"] = int(used), r["t"], w["daemon"]
    return {
        "gh_by_hour": {h: dict(c.most_common()) for h, c in sorted(by_hour.items())},
        "gh_commands": dict(commands.most_common(top)),
        "gh_total": len(gh),
        "daemon_by_hour": {
            h: {"requests": v["requests"], "counted": v["counted"], "by_watch": dict(v["by_watch"].most_common())}
            for h, v in sorted(daemon_hours.items())
        },
        "quota_windows": [
            {"reset": reset, "used": w["used"], "seen": w["seen"], "daemon_counted": w["daemon_at_used"],
             "others": None if w["used"] is None else w["used"] - w["daemon_at_used"]}
            for reset, w in sorted(windows.items())
        ],
    }


def render(rep: dict[str, Any], *, directory: Path, since: float, top: int = 5) -> str:
    clock = lambda t: time.strftime("%H:%M %Z", time.localtime(t))  # noqa: E731
    lines = [f"GitHub calls since {time.strftime('%m-%d', time.localtime(since))} {clock(since)} in {directory}"]
    lines.append(f"gh invocations by hour and caller ({rep['gh_total']}; each may make several requests, REST or GraphQL):")
    for h, c in rep["gh_by_hour"].items():
        parts = [f"{who} {n}" for who, n in list(c.items())[:top]]
        more = f", +{len(c) - top} more" if len(c) > top else ""
        lines.append(f"  {h}  {sum(c.values()):4d}  " + ", ".join(parts) + more)
    if rep["gh_commands"]:
        lines.append("top gh commands:")
        lines.extend(f"  {n:4d}  gh {cmd}" for cmd, n in rep["gh_commands"].items())
    lines.append("daemon REST requests by hour (counted = not 304), counted by pull request and its watchers:")
    for h, v in rep["daemon_by_hour"].items():
        parts = [f"{w} {n}" for w, n in list(v["by_watch"].items())[:top]]
        more = f", +{len(v['by_watch']) - top} more" if len(v["by_watch"]) > top else ""
        lines.append(f"  {h}  {v['requests']:4d} requests, {v['counted']:4d} counted" + (": " + ", ".join(parts) + more if parts else ""))
    if rep["quota_windows"]:
        lines.append("REST quota by window (Used as the daemon last saw it; others = Used - daemon's counted requests):")
        for w in rep["quota_windows"]:
            if w["used"] is None:
                lines.append(f"  resets {clock(w['reset'])}: Used not reported")
                continue
            lines.append(f"  resets {clock(w['reset'])}: Used {w['used']} at {clock(w['seen'])}, "
                         f"daemon {w['daemon_counted']}, others {w['others']}")
    return "\n".join(lines)
