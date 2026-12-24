# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The trainer's status file `<home>/queue-<name>-train-status.json`: what the current weights
learned from, for the dashboard's Model card and `queue predictor`.

The trainer (`queue train-init`, `queue train-serve`) is its one writer: it replaces the file
atomically each time it writes the weights (train-serve: once per poll that learned from a run,
at most once per `--interval`; train-init: once, with the weights). Fields:

    {"version", "written_at", "born",            # when the current weights were made
     "runs", "by_machine", "excluded",           # runs learned from (in total, per machine), runs left out
     "exclude",                                  # the queue's train_exclude: machine -> bound (None: all)
     "first_start", "last_start",                # the earliest and latest start of a run learned from
     "steps", "last_step_at", "loss",            # the weights' steps, the last step's time, the last loss
     "loss_hourly",                              # [hour start, loss sum, runs] of the last LOSS_HOURS hours
     "half_life_h",                              # the queue's train_half_life_h, when it has one
     "recovered"}                                # where counts from before the file came from, if anywhere

A trainer resuming from weights continues the file when its steps do not exceed the weights'.
Without such a file (weights trained before the file existed) it recovers what the trainer's
log (`eventlog.QueueTrainLog`) still holds: the last first pass's counts, the event log's start
as the earliest start, and the online lines after it (their runs in the total, their losses by
hour); machines of those online runs are not recorded there, so `by_machine` then covers the
first pass only, and `recovered` says so.

Cost, from the construction: per run learned, a few dict updates; per weights write, one file
of about 1-2 KiB written and renamed; per reader (the dashboard's snapshot), one `stat` and,
when the file changed, one read of it.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

from ..machine_names import MachineNames
from ..util import atomic_write_text

STATUS_VERSION = 1
LOSS_HOURS = 24
HOUR = 3600.0


def status_path(home: Path, queue_name: str) -> Path:
    """The queue's trainer status file, in the state directory beside the weights."""
    return Path(home) / f"queue-{queue_name}-train-status.json"


def _hour(t: float) -> float:
    return float(int(t // HOUR) * HOUR)


@dataclass
class TrainStatus:
    """What the current weights learned from (see the module docstring for the fields)."""

    born: float | None = None
    runs: int = 0
    by_machine: dict[str, int] = field(default_factory=dict)
    excluded: dict[str, int] = field(default_factory=dict)
    exclude: dict[str, float | None] = field(default_factory=dict)
    first_start: float | None = None
    last_start: float | None = None
    steps: int = 0
    last_step_at: float | None = None
    loss: float | None = None
    loss_hourly: list[list[float]] = field(default_factory=list)
    half_life_h: float | None = None
    recovered: str | None = None

    def learned(self, machine: str, start: float, loss: float, now: float) -> None:
        """A run learned from: counted for its machine, its start widening the window, its loss
        in the hour of `now`."""
        self.runs += 1
        self.by_machine[machine] = self.by_machine.get(machine, 0) + 1
        self.first_start = start if self.first_start is None else min(self.first_start, start)
        self.last_start = start if self.last_start is None else max(self.last_start, start)
        self.add_loss(now, loss, 1)

    def left_out(self, machine: str) -> None:
        """A run `train_exclude` left out."""
        self.excluded[machine] = self.excluded.get(machine, 0) + 1

    def add_loss(self, now: float, loss: float, runs: int) -> None:
        """`runs` runs of mean loss `loss` in the hour of `now`; hours older than LOSS_HOURS dropped."""
        h = _hour(now)
        if self.loss_hourly and self.loss_hourly[-1][0] == h:
            self.loss_hourly[-1][1] += loss * runs
            self.loss_hourly[-1][2] += runs
        else:
            self.loss_hourly.append([h, loss * runs, float(runs)])
        self.loss_hourly = [b for b in self.loss_hourly if b[0] > h - LOSS_HOURS * HOUR]

    def saved(self, steps: int, now: float, loss: float | None) -> None:
        """The weights were written at `now` with `steps` steps, the last loss `loss`."""
        if self.born is None:
            self.born = now
        self.steps = steps
        self.last_step_at = now
        if loss is not None:
            self.loss = round(loss, 5)

    def to_dict(self, now: float) -> dict[str, Any]:
        return {"version": STATUS_VERSION, "written_at": round(now, 3), "born": self.born, "runs": self.runs,
                "by_machine": dict(sorted(self.by_machine.items())), "excluded": dict(sorted(self.excluded.items())),
                "exclude": dict(sorted(self.exclude.items())), "first_start": self.first_start,
                "last_start": self.last_start, "steps": self.steps, "last_step_at": self.last_step_at, "loss": self.loss,
                "loss_hourly": [[b[0], round(b[1], 5), int(b[2])] for b in self.loss_hourly],
                "half_life_h": self.half_life_h, "recovered": self.recovered}

    def write(self, path: Path, now: float) -> None:
        """Replace the status file atomically."""
        atomic_write_text(Path(path), json.dumps(self.to_dict(now), separators=(",", ":")) + "\n")

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "TrainStatus":
        def num(k: str) -> float | None:
            v = d.get(k)
            return None if v is None else float(v)

        return cls(born=num("born"), runs=int(d.get("runs") or 0),
                   by_machine={str(k): int(v) for k, v in (d.get("by_machine") or {}).items()},
                   excluded={str(k): int(v) for k, v in (d.get("excluded") or {}).items()},
                   exclude={str(k): (None if v is None else float(v)) for k, v in (d.get("exclude") or {}).items()},
                   first_start=num("first_start"), last_start=num("last_start"), steps=int(d.get("steps") or 0),
                   last_step_at=num("last_step_at"), loss=num("loss"),
                   loss_hourly=[[float(b[0]), float(b[1]), float(b[2])] for b in (d.get("loss_hourly") or [])],
                   half_life_h=num("half_life_h"), recovered=d.get("recovered"))


def read_status(path: Path) -> dict[str, Any] | None:
    """The status file as written, None when absent, unreadable or of another version."""
    try:
        d = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return d if isinstance(d, dict) and d.get("version") == STATUS_VERSION else None


class StatusReader:
    """The status file for a long-running reader: one `stat` per call, a read only when the file
    changed (its inode, modification time or size)."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._stamp: tuple[int, int, int] | None = None
        self._status: dict[str, Any] | None = None

    def __call__(self) -> dict[str, Any] | None:
        try:
            st = os.stat(self.path)
        except OSError:
            self._stamp, self._status = None, None
            return None
        stamp = (st.st_ino, st.st_mtime_ns, st.st_size)
        if stamp != self._stamp:
            self._stamp, self._status = stamp, read_status(self.path)
        return self._status


def _train_log_lines(logs_dir: Path, queue_name: str) -> list[dict[str, Any]]:
    """The trainer's log, the previous file first (at most TRAIN_ROTATE_BYTES each)."""
    base = Path(logs_dir) / f"queue-{queue_name}-train.jsonl"
    out: list[dict[str, Any]] = []
    for p in (base.with_name(base.name + ".1"), base):
        try:
            data = p.read_bytes()
        except OSError:
            continue
        for raw in data.splitlines():
            try:
                x = json.loads(raw)
            except ValueError:
                continue
            if isinstance(x, dict):
                out.append(x)
    return out


def _counts_at(counts: Any, names: MachineNames, t: float) -> dict[str, int]:
    """Counts by machine logged at `t`, by the machines' current names (`machine_at`)."""
    out: dict[str, int] = {}
    for k, v in (counts or {}).items():
        m = names.machine_at(str(k), t)
        out[m] = out.get(m, 0) + int(v)
    return out


def recover_from_train_log(logs_dir: Path, queue_name: str, steps: int, names: MachineNames) -> TrainStatus | None:
    """What the trainer's log holds of the weights at `steps` steps: the last first pass (`queue
    train-init`) that ended at or below `steps`, then the online lines after it. None when the log
    holds no such first pass. The first pass's machines are read through the machine names
    `names` at its end."""
    lines = _train_log_lines(logs_dir, queue_name)
    end = None
    for i, x in enumerate(lines):
        if x.get("phase") == "init" and x.get("event") == "end" and int(x.get("steps") or 0) <= steps:
            end = i
    if end is None:
        return None
    e = lines[end]
    start = next((x for x in reversed(lines[:end]) if x.get("phase") == "init" and x.get("event") == "start"), {})
    at = float(e["t"])
    used = _counts_at(e.get("used"), names, at)
    st = TrainStatus(born=at, runs=sum(used.values()), by_machine=used,
                     excluded=_counts_at(e.get("excluded"), names, at),
                     first_start=start.get("covered_from"), steps=int(e.get("steps") or 0), last_step_at=float(e["t"]),
                     recovered="trainer log")
    for x in lines[end + 1:]:
        if x.get("phase") != "online" or x.get("loss") is None:
            continue
        runs = int(x.get("runs") or 0)
        st.runs += runs
        st.steps = int(x.get("steps") or st.steps)
        st.last_step_at = float(x["t"])
        st.loss = float(x["loss"])
        st.add_loss(float(x["t"]), float(x["loss"]), runs)
    return st
