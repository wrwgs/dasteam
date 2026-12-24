# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Capabilities: named installed software a shard `requires`, and the set each host has.

The names are defined once, in the dispatcher's config (`[capabilities]`,
`config.parse_capabilities`), each by a probe command whose exit 0 means the software is present
(`torch = "python3 -c 'import torch'"`). The dispatcher publishes the probes in its queue's `capabilities` meta key and in every remote
worker's command (`worker:<name>:cmd`, key `capabilities`); a worker never reads its own config
for them. Every host runs the probes once at its start, off its heartbeat (`Prober`, one thread):
the dispatcher for its own host, each worker for its host when it first sees the probes (again
only when the dispatcher's probes change). A host publishes what it found (`Probed.to_dict`:
the probes it ran, the names present, each absent name with its reason); until then it has the
empty set. Placement considers only hosts whose set holds every name a job's shards require
(`scheduler.plan`); a name that is not defined is refused at submit (`manifest.validate_manifest`
with the published names).

A probe runs in its own session under `PROBE_TIMEOUT_S`; its failure (nonzero exit, a command that
cannot start) or its timeout (its process group is killed) means absent, with the reason recorded.
"""

from __future__ import annotations

import os
import signal
import subprocess
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

PROBE_TIMEOUT_S = 60.0
META_KEY = "capabilities"


def run_probe(cmd: str, timeout_s: float = PROBE_TIMEOUT_S) -> str | None:
    """None when the probe exits 0 within `timeout_s`, else why the capability is absent."""
    try:
        proc = subprocess.Popen(cmd, shell=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, start_new_session=True)
    except OSError as e:
        return f"cannot run the probe: {e}"
    try:
        rc = proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            pass
        proc.wait()
        return f"the probe timed out after {timeout_s:g} s"
    return None if rc == 0 else f"the probe exited {rc}"


@dataclass
class Probed:
    """One host's probe results: the probes it ran (the dispatcher's at the time), the names
    present and each absent name's reason."""

    probes: dict[str, str]
    has: list[str] = field(default_factory=list)
    absent: dict[str, str] = field(default_factory=dict)
    t: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"probes": dict(self.probes), "has": list(self.has), "absent": dict(self.absent), "t": self.t}


def host_set(published: Any, probes: dict[str, str]) -> frozenset[str]:
    """The capabilities a host has, from what it published (`Probed.to_dict`): its names present,
    when it probed the dispatcher's current `probes`; else (not probed yet, or probed an earlier
    set) the empty set."""
    if not isinstance(published, dict) or published.get("probes") != probes:
        return frozenset()
    return frozenset(str(n) for n in published.get("has") or [] if n in probes)


class Prober:
    """Runs a host's probes once per probe set, in one background thread, so that no heartbeat
    or dispatcher tick waits for them; `result()` is None until they have all run."""

    def __init__(self, timeout_s: float = PROBE_TIMEOUT_S) -> None:
        self.timeout_s = timeout_s
        self._lock = threading.Lock()
        self._probes: dict[str, str] | None = None
        self._result: Probed | None = None
        self._thread: threading.Thread | None = None

    def start(self, probes: dict[str, str]) -> None:
        """Probe `probes`, unless it is the set already probed or being probed."""
        probes = dict(probes)
        with self._lock:
            if self._probes == probes:
                return
            self._probes, self._result = probes, None
        th = threading.Thread(target=self._run, args=(probes,), name="capability-probes", daemon=True)
        self._thread = th
        th.start()

    def _run(self, probes: dict[str, str]) -> None:
        got = Probed(probes=probes)
        for name, cmd in sorted(probes.items()):
            why = run_probe(cmd, self.timeout_s)
            if why is None:
                got.has.append(name)
            else:
                got.absent[name] = why
        got.t = time.time()
        with self._lock:
            if self._probes == probes:
                self._result = got

    def result(self) -> Probed | None:
        with self._lock:
            return self._result

    def wait(self, timeout_s: float | None = None) -> Probed | None:
        """The result once the current probes have run (for tests and one-shot commands)."""
        th = self._thread
        if th is not None:
            th.join(timeout_s)
        return self.result()


def needs_reason(requires: frozenset[str], host_sets: Iterable[frozenset[str]]) -> str | None:
    """Why a job requiring `requires` has no host, when no online host has every name; None when
    one does. `needs:<names>`: the names no online host has; `needs-all:<names>`: each is on some
    host, but no host has them all (`blocked.describe` words them)."""
    sets = list(host_sets)
    if not requires or any(requires <= s for s in sets):
        return None
    missing = sorted(n for n in requires if not any(n in s for s in sets))
    if missing:
        return "needs:" + ",".join(missing)
    return "needs-all:" + ",".join(sorted(requires))
