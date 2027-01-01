# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The managed sessions' cgroups (`platform/session_cgroup.py`) in the store: each host's `dasteam serve`
publishes what the sessions that run there use, also the host that only runs members over SSH; the
monitor, `dasteam top`, the dashboard and `dasteam managed list` read it. The same pass lets a session
that hangs at its memory limit go on (`Relief`)."""

from __future__ import annotations

import sys
import threading
from collections.abc import Mapping
from typing import Any

from ..adapters.launch import ADAPTERS
from ..config import DasteamConfig
from ..platform import session_cgroup
from ..platform.process import cmdline
from ..util import StoreBusy, host_name, now_ts

PREFIX = "sessions:"
INTERVAL_S = 15.0
FRESH_S = 90.0
# How long a session may sit at its memory limit before its largest process is ended, and how long
# that is published, for the alert.
FULL_S = 60.0
ENDED_SHOWN_S = 900.0


def session_limits(managed: Mapping[str, Any]) -> tuple[float | None, float | None, list[str]]:
    """`[managed] session_mem_high_gib` and `session_cpu_max_cores` (None: no limit), and what is wrong
    with a value that is not used."""
    found: list[float | None] = []
    wrong: list[str] = []
    for key in ("session_mem_high_gib", "session_cpu_max_cores"):
        v = managed.get(key)
        ok = isinstance(v, (int, float)) and not isinstance(v, bool) and 0 < v < float("inf")
        found.append(float(v) if ok else None)
        if v is not None and not ok:
            wrong.append(f"[managed] {key} = {v!r} is not a positive number: no limit")
    return found[0], found[1], wrong


def _name(r: Mapping[str, Any]) -> str:
    """The name of a row's cgroup."""
    return f"{r['topic']}.{r['member']}" if r["topic"] else str(r["member"])


def is_codex_server(pid: int, name: str) -> bool:
    """Whether `pid` is of the Codex server that all sessions of this host share, or of the daemon that
    updates it: not a short-lived `codex app-server`, nor one that a gateway session runs for itself."""
    if not name.startswith("codex") or not ADAPTERS["codex"].is_shared_server(pid):
        return False
    argv = cmdline(pid) or []
    return "daemon" in argv or "--managed-daemon" in argv or any(a.startswith("unix:") for a in argv)


def hold_codex_server(managed: Mapping[str, Any]) -> None:
    """Keep the host's shared Codex server in a cgroup of its own, at twice a session's limits as
    configured now: it runs the tool commands of every Codex member here."""
    mem, cpu, _ = session_limits(managed)
    session_cgroup.hold(is_codex_server, mem_high_gib=mem and 2 * mem, cpu_max_cores=cpu and 2 * cpu)


class Relief:
    """Ends the largest process of each session that has sat at its memory limit for `FULL_S`: full at
    every look, and throttled again since the look before. Never the CLI or its own children (see
    `session_cgroup.relieve`): when they hold the memory, the session is only reported. One process each
    time, then the clock starts again.

    `look` adds to a session's row what it did, for the alert: `ended`, the processes ended in the last
    `ENDED_SHOWN_S` (`session_cgroup.relieve`, with `at` and `limit_gib`), and `stuck`, the process
    of the CLI it left alone, while the session stays at the limit."""

    def __init__(self, store: Any) -> None:
        self.store = store
        self._events: dict[str, int] = {}
        self._since: dict[str, float] = {}
        self._ended: dict[str, list[dict[str, Any]]] = {}
        self._stuck: dict[str, dict[str, Any]] = {}

    def look(self, rows: list[dict[str, Any]], now: float) -> None:
        events = {_name(r): r["high_events"] for r in rows}
        for r in rows:
            name = _name(r)
            if not r["full"]:
                self._since.pop(name, None)
                self._stuck.pop(name, None)
            elif name not in self._since or events[name] <= self._events.get(name, events[name]):
                self._since[name] = now  # not at the limit before, or not throttled since the last look
            elif now - self._since[name] >= FULL_S:
                self._since[name] = now
                self._relieve(name, r, now)
            self._ended[name] = [e for e in self._ended.get(name, []) if now - e["at"] < ENDED_SHOWN_S]
            r["ended"] = self._ended[name]
            r["stuck"] = self._stuck.get(name)
        self._events = events
        for kept in (self._since, self._ended, self._stuck):
            for name in [n for n in kept if n not in events]:
                del kept[name]

    def _relieve(self, name: str, r: dict[str, Any], now: float) -> None:
        cli_pid, helpers = self._cli(r["topic"], r["member"]) if r["topic"] else (None, frozenset())
        try:
            done = session_cgroup.relieve(name, cli_pid=cli_pid, helpers=helpers)
        except OSError as e:
            print(f"dasteam managed serve: {name} is at its memory limit, and its largest process could not be ended: {e}",
                  file=sys.stderr, flush=True)
            return
        if done is None:
            return
        if done["signal"] is None:
            self._stuck[name] = done
            return
        self._stuck.pop(name, None)
        self._ended.setdefault(name, []).append({**done, "at": now, "limit_gib": r["high_gib"]})
        print(f"dasteam managed serve: {name} was at its {r['high_gib']:g} GiB memory limit: ended {done['command']} "
              f"(pid {done['pid']}, {done['gib']:.1f} GiB, {done['signal']})", file=sys.stderr, flush=True)

    def _cli(self, topic: str, member: str) -> tuple[int | None, frozenset[str]]:
        """The member's CLI process, as its session recorded it on this host, and the CLI's helpers."""
        try:
            m = self.store.managed_member(topic=topic, name=member)
            if m is None:
                return None, frozenset()
            last = self.store.cli_session(agent=member, cli=m["cli"]) or {}
            pid = int(last.get("cli_pid") or 0) if last.get("host") == host_name() else 0
            return pid or None, ADAPTERS[m["cli"]].helpers
        except Exception as e:  # the store is away: the session goes on all the same
            print(f"dasteam managed serve: {member}'s CLI process is not known: {e}", file=sys.stderr, flush=True)
            return None, frozenset()


def publish_sessions(store: Any, host: str, relief: Relief | None = None) -> None:
    rows = session_cgroup.sessions()
    if relief is not None:
        relief.look(rows, now_ts())
    store.report_service(name=PREFIX + host, fresh_s=FRESH_S, data={
        "host": host, "available": session_cgroup.available(), "rows": [r for r in rows if r["topic"]],
        "codex_server": next((r for r in rows if not r["topic"]), None)})


def run_publisher(store: Any, host: str, config: DasteamConfig, stop: threading.Event) -> None:
    relief = Relief(store)
    while not stop.is_set():
        try:
            hold_codex_server(config.managed)
        except OSError as e:
            print(f"dasteam managed serve: the shared Codex server has no cgroup of its own: {e}", file=sys.stderr, flush=True)
        try:
            publish_sessions(store, host, relief)
        except StoreBusy:
            pass
        except Exception as e:  # never let one bad pass end the publisher
            print(f"dasteam managed serve: session memory: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
        stop.wait(INTERVAL_S)


def published_sessions(store: Any) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[str, bool]]:
    """Each session's row by (topic, member in lower case), with its `host`, and the hosts that
    report now, with whether a session started there gets a cgroup. A member that moved may have left
    processes on its old host: the larger row counts."""
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    hosts: dict[str, bool] = {}
    for service in store.current_services(prefix=PREFIX):
        host = str(service.get("host"))
        hosts[host] = bool(service.get("available"))
        for r in service.get("rows") or []:
            key = (str(r["topic"]), str(r["member"]).lower())
            if key not in rows or r["mem_gib"] > rows[key]["mem_gib"]:
                rows[key] = {**r, "host": host}
    return rows, hosts


def published_codex_servers(store: Any) -> list[dict[str, Any]]:
    """The row of each host's shared Codex server, with its `host`."""
    return [{**s["codex_server"], "host": str(s.get("host"))} for s in store.current_services(prefix=PREFIX)
            if s.get("codex_server")]


__all__ = ["PREFIX", "Relief", "hold_codex_server", "publish_sessions", "published_codex_servers", "published_sessions",
           "run_publisher", "session_limits"]
