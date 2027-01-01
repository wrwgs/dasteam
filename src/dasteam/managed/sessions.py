# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The managed sessions' cgroups (`platform/session_cgroup.py`) in the store: each host's `dasteam serve`
publishes what the sessions that run there use, also the host that only runs members over SSH; the
monitor, `dasteam top`, the dashboard and `dasteam managed list` read it."""

from __future__ import annotations

import sys
import threading
from collections.abc import Mapping
from typing import Any

from ..platform import session_cgroup
from ..util import StoreBusy

PREFIX = "sessions:"
INTERVAL_S = 15.0
FRESH_S = 90.0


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


def publish_sessions(store: Any, host: str) -> None:
    store.report_service(name=PREFIX + host, fresh_s=FRESH_S, data={
        "host": host, "available": session_cgroup.available(), "rows": session_cgroup.sessions()})


def run_publisher(store: Any, host: str, stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            publish_sessions(store, host)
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


__all__ = ["PREFIX", "publish_sessions", "published_sessions", "run_publisher", "session_limits"]
