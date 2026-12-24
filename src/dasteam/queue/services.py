# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The shared services of one machine (docs/scheduling.md, "Shared services and local servers"): a
compile server such as sccache is a process of the machine, shared by the shards that run there.
The machine's worker starts and keeps the managed ones of its machine's config
(`[queues.<q>.services.<name>]`), finds every one (`services = [...]` names those that run outside
the queue) by its process names outside its own shards' sessions, and measures their
memory with everything they run; no shard owns them (`ContainmentBackend.shared_services`)."""

from __future__ import annotations

import os
import subprocess
import time
import uuid
from typing import Any

from ..config import QueueConfig
from ..platform.metrics import named_tree_pids, named_tree_private_gib, proc_cpu_seconds, session_of

# A managed service found not running is started again at most this often.
SERVICE_RESTART_S = 60.0

ProcessTable = list[tuple[int, int, int, str]]


class MachineServices:
    """The services of one machine's queue config `qcfg`: by name, the process names that find it
    (a managed service's `procs`, by default its command's name; a listed one's own name)."""

    def __init__(self, qcfg: QueueConfig) -> None:
        self.managed: dict[str, dict[str, Any]] = dict(qcfg.managed_services)
        self.names: dict[str, set[str]] = {}
        for sname, sspec in self.managed.items():
            cmd = list(sspec.get("cmd") or [])
            names = set(sspec.get("procs") or ([os.path.basename(str(cmd[0]))] if cmd else []))
            if names:
                self.names[sname] = names
        for name in qcfg.services:
            if not any(name in names for names in self.names.values()):
                self.names[name] = {name}
        self.started_at: dict[str, float] = {}
        # The sessions of the running shards, and of ended ones while a process of a service's name
        # is still in them: a client that outlived its shard is not the service.
        self._shard_sessions: set[int] = set()
        # Each time a service was found gone and started again, by an id unique across restarts:
        # the worker's state reports it until the dispatcher, which raises the alert, acknowledges
        # it (`ack_services` of the worker's command).
        self.restarted: dict[str, dict[str, Any]] = {}
        # Each managed server's tree's CPU seconds at the last `busy_cores`, by the server's pid.
        self._cpu_prev: tuple[float, dict[int, float]] | None = None
        # The managed servers and everything they ran at the last `busy_cores`.
        self.server_pids: set[int] = set()
        self._run = uuid.uuid4().hex[:8]
        self._n = 0

    def process_names(self) -> frozenset[str]:
        """Every process name of a service (the containment's `shared_services`)."""
        return frozenset(n for names in self.names.values() for n in names)

    def start(self, sname: str) -> bool:
        """Run the managed service's start command outside every shard (its own session, the
        worker's environment with the service's `env`); True if it ran."""
        sspec = self.managed[sname]
        cmd = [str(c) for c in (sspec.get("cmd") or [])]
        if not cmd:
            return False
        env = {**os.environ, **{str(k): str(v) for k, v in (sspec.get("env") or {}).items()}}
        self.started_at[sname] = time.time()
        try:
            subprocess.run(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           start_new_session=True, timeout=10.0, check=False)
            return True
        except (OSError, subprocess.SubprocessError):
            return False

    def start_all(self) -> None:
        """Start every managed service; a required one (`optional = false`) that cannot is an error."""
        for sname, sspec in self.managed.items():
            if not self.start(sname) and not sspec.get("optional", True):
                raise RuntimeError(f"failed to start required queue service {sname!r}")

    def ensure(self, table: ProcessTable, shard_pgids: set[int], now: float) -> list[str]:
        """Start a managed service again when no server of it runs, at most once every
        `SERVICE_RESTART_S`; the names started again. A client of the same name is not a server: it
        runs in the session of a shard (`shard_pgids`, or one that ended since), or in its parent's."""
        every = {n[:15] for names in self.names.values() for n in names}
        self._shard_sessions &= {session_of(pid, pgid) for pid, _, pgid, comm in table if comm[:15] in every}
        self._shard_sessions |= shard_pgids
        again: list[str] = []
        for sname in self.managed:
            names = self.names.get(sname)
            if not names or now - self.started_at.get(sname, 0.0) < SERVICE_RESTART_S:
                continue
            if named_tree_pids(names, exclude_pgids=self._shard_sessions, table=table, daemons=True):
                continue
            self.start(sname)
            self._n += 1
            self.restarted[f"{self._run}-{self._n}"] = {"service": sname, "t": now}
            again.append(sname)
        return again

    def busy_cores(self, table: ProcessTable, shard_pgids: set[int], t: float) -> float:
        """Cores the managed servers and everything they run used since the previous call, at
        monotonic time `t`: the queue's own load (a compile server compiles for its shards). The
        CPU of compilers that ended is in their parent's. A server first seen counts from now."""
        names = {n for sname in self.managed for n in self.names.get(sname, ())}
        pids = named_tree_pids(names, exclude_pgids=self._shard_sessions | shard_pgids, table=table, daemons=True)
        self.server_pids = set(pids)
        parent = {pid: ppid for pid, ppid, _, _ in table}
        trees: dict[int, float] = {}
        for pid in pids:
            top = pid
            while parent.get(top) in pids:
                top = parent[top]
            trees[top] = trees.get(top, 0.0) + proc_cpu_seconds(pid, reaped=True)
        prev, self._cpu_prev = self._cpu_prev, (t, trees)
        if prev is None or t <= prev[0]:
            return 0.0
        return sum(max(0.0, used - prev[1][top]) for top, used in trees.items() if top in prev[1]) / (t - prev[0])

    def mem_gib(self, table: ProcessTable, shard_pgids: set[int]) -> dict[str, float]:
        """Current private memory of each service with everything it runs (a compile server's
        compilers count here, not in any shard); the processes in the shards' sessions
        `shard_pgids` are skipped, since a service's clients run there under the same name."""
        return {sname: round(named_tree_private_gib(names, exclude_pgids=shard_pgids, table=table), 3)
                for sname, names in self.names.items()}
