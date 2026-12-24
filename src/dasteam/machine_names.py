# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Machine names across time: the dated rename table and the coordinator of each queue.

A machine name (`[machine] name`, a worker's name) is not an identity across time: `dasteam
rename-machine OLD NEW` gives a machine a new name, and a later rename may give the old name to
another machine. The logs are history and keep the names they were written with; every reader
that draws a conclusion from a logged machine name reads it through `MachineNames.machine_at`
at the record's time.

The table lives in the store (`machine_names`, one row, written only by `rename-machine` and
`forget-machine`, read by `LocalStore.machine_names` and by RemoteStore over the same RPC):

    {"renames": [{"from": OLD, "to": NEW, "at": <epoch s>}, ...],   # in increasing `at`
     "coordinators": {"<queue>": "<machine>"}}                      # renamed with the machine

`coordinators` holds, per queue, the machine of the queue's coordinator (its dispatcher) under
its current name: the machine of the queue's logged runs without a `worker` (written when the
dispatcher ran shards itself). The dispatcher records it at start when the queue has none
(`record_coordinator`); without it such a run reads as `LOCAL`, never as the reader's own
machine.

A store daemon from before the table has no `machine_names` RPC (deploy the store server before
its readers). A reader that draws a conclusion from a logged name (`queue run-data rebuild`, the
trainer's commands, the predictor's accuracy by machine) reads through `read_names`, which refuses
then with one line naming the restart. A reader that only displays a name (the dashboard, `queue
wait`, `run --wait`, `submit --wait`, `list`, `show`) reads through `display_names`, which shows the
names as stored with one line on stderr: at a deploy the checkout is new before the daemon is
restarted, and a wait in that window must not fail.

Work: `machine_at` is O(r) for r renames (a handful); nothing here does I/O but the one call of
the store `read_names` and `display_names` are given, and `display_names`'s line.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .util import UnknownMethod, UsageError

LOCAL = "local"  # the machine of a worker-less run of a queue without a recorded coordinator


@dataclass(frozen=True)
class Rename:
    old: str
    new: str
    at: float


@dataclass(frozen=True)
class MachineNames:
    """The store's machine-name record (module doc)."""

    renames: tuple[Rename, ...] = ()
    coordinators: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def from_record(cls, rec: Any) -> MachineNames:
        """The record as the store returns it (`machine_names()`); None or `{}`: no rename."""
        if not isinstance(rec, Mapping):
            return cls()
        renames = tuple(sorted(
            (Rename(str(e["from"]), str(e["to"]), float(e["at"])) for e in rec.get("renames") or ()),
            key=lambda r: r.at,
        ))
        coords = rec.get("coordinators") or {}
        return cls(renames, {str(q): str(m) for q, m in coords.items()})

    def to_record(self) -> dict[str, Any]:
        return {"renames": [{"from": r.old, "to": r.new, "at": r.at} for r in self.renames],
                "coordinators": dict(sorted(self.coordinators.items()))}

    def machine_at(self, name: str, t: float) -> str:
        """The current name of the machine that was called `name` at time `t`: the renames later
        than `t` applied forward in time, one at a time, each only to the name it then has. A
        rename at `at` applies to records older than `at`."""
        for r in self.renames:
            if r.at > t and r.old == name:
                name = r.new
        return name

    def run_machine(self, queue: str, worker: Any, t: float) -> str:
        """The machine a logged run of `queue` at time `t` ran on: its worker's name read at
        `t`, or, for a run without a worker, the queue's coordinator (`LOCAL` without one)."""
        if worker:
            return self.machine_at(str(worker), t)
        return self.coordinators.get(queue, LOCAL)

    def newest_at(self) -> float:
        """The time of the newest rename, 0 without one."""
        return self.renames[-1].at if self.renames else 0.0


def read_names(store: Any) -> MachineNames:
    """The store's machine names (`machine_names`), refused with one line by a store daemon from
    before them (module doc)."""
    try:
        return MachineNames.from_record(store.machine_names())
    except UnknownMethod:
        raise UsageError("the store daemon has no machine_names (machine names across renames): restart it on "
                         "the current dasteam; the store server is deployed before its readers") from None


def display_names(store: Any, reader: str, said: set[str] | None = None) -> MachineNames:
    """The store's machine names for a reader that only displays a name (module doc): from a store
    daemon from before them (it holds no rename, as the store server is deployed before its
    readers) the names as stored, said on stderr in one line headed `reader`; with `said`, once per
    store (its URL) for a reader that reads them again."""
    try:
        return MachineNames.from_record(store.machine_names())
    except UnknownMethod as e:
        key = str(getattr(store, "url", ""))
        if said is None or key not in said:
            if said is not None:
                said.add(key)
            print(f"{reader}: {e}: machine names shown as stored; restart the store daemon on the current dasteam",
                  file=sys.stderr, flush=True)
        return MachineNames()
