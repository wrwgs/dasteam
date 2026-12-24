# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Delivered work: how many standard shard-seconds the queue delivers per window, per machine
and in total, to judge the scheduler by.

A command's standards (`History.standard_s`, `History.standard_cpu_s`) are its undisturbed
duration and the CPU seconds a run of it takes. A running shard of a rated command (one with
both standards) is credited as it progresses: its progress is the share of the standard CPU it
has used (capped at 1), and each observation credits the progress made since the last one
times the standard duration. A run that ends successfully is topped up to exactly its standard
duration; one that fails, is cancelled, preempted or killed keeps what it earned. A shard of an
unrated command is credited the wall seconds it runs, counted apart (`unrated_s`).

`ShardCredit` keeps each running shard's progress in memory only: a shard first seen running
(after a dispatcher restart) starts from what it has used so far, without crediting the past.
`DeliveredWindows` sums the credits over the trailing window and closes windows aligned to
multiples of the window length in epoch time.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Hashable
from dataclasses import dataclass
from typing import Any


@dataclass
class _Run:
    worker: str
    last_t: float  # unrated: credited up to this time
    standard_s: float | None
    standard_cpu_s: float | None
    progress: float = 0.0  # rated: the share of the standard credited so far

    @property
    def rated(self) -> bool:
        return self.standard_s is not None and self.standard_cpu_s is not None and self.standard_cpu_s > 0

    def progress_at(self, cpu_s: float) -> float:
        assert self.standard_cpu_s is not None
        return max(self.progress, min(1.0, max(0.0, cpu_s) / self.standard_cpu_s))


class ShardCredit:
    """Per running shard progress (keyed like the dispatcher's live units) and the credit it earns."""

    def __init__(self) -> None:
        self._runs: dict[Hashable, _Run] = {}
        self._started: dict[Hashable, float] = {}  # started here, not yet observed

    def start(self, key: Hashable, now: float) -> None:
        """A shard started by this dispatcher: it is credited from nothing."""
        self._runs.pop(key, None)
        self._started[key] = now

    def _run(self, key: Hashable, worker: str, now: float, cpu_s: float,
             standard_s: float | None, standard_cpu_s: float | None) -> tuple[_Run, bool]:
        """The run of `key`, created at its first observation with its standards fixed; the
        flag says whether it is new and was not started here (to be taken as is, uncredited)."""
        run = self._runs.get(key)
        if run is not None:
            run.worker = worker
            return run, False
        started = self._started.pop(key, None)
        run = _Run(worker=worker, last_t=now if started is None else started,
                   standard_s=standard_s, standard_cpu_s=standard_cpu_s)
        self._runs[key] = run
        if started is None:
            if run.rated:
                run.progress = run.progress_at(cpu_s)
            return run, True
        return run, False

    def observe(self, key: Hashable, *, worker: str, now: float, cpu_s: float,
                standard_s: float | None, standard_cpu_s: float | None) -> tuple[float, float]:
        """A running shard has used `cpu_s` CPU seconds so far: (rated_s, unrated_s) earned since
        the last observation."""
        run, baseline = self._run(key, worker, now, cpu_s, standard_s, standard_cpu_s)
        if baseline:
            return 0.0, 0.0
        if run.rated:
            assert run.standard_s is not None
            p = run.progress_at(cpu_s)
            credit = (p - run.progress) * run.standard_s
            run.progress = p
            return credit, 0.0
        dt = max(0.0, now - run.last_t)
        run.last_t = max(run.last_t, now)
        return 0.0, dt

    def end(self, key: Hashable, *, worker: str, now: float, cpu_s: float, success: bool,
            standard_s: float | None, standard_cpu_s: float | None) -> tuple[float, float]:
        """A shard's run ended at `now` having used `cpu_s`: the credit of its last stretch, and
        for a successful rated run the top-up to its standard duration."""
        if key not in self._runs and key not in self._started:
            return 0.0, 0.0  # never seen running here: nothing of it is ours to credit
        run, baseline = self._run(key, worker, now, cpu_s, standard_s, standard_cpu_s)
        del self._runs[key]
        if baseline:
            return 0.0, 0.0
        if run.rated and success:
            assert run.standard_s is not None
            return (1.0 - run.progress) * run.standard_s, 0.0
        if run.rated:
            assert run.standard_s is not None
            return (run.progress_at(cpu_s) - run.progress) * run.standard_s, 0.0
        return 0.0, max(0.0, now - run.last_t)

    def retain(self, keys: set[Any]) -> None:
        """Forget every shard not in `keys` (it ended without a receipt: no top-up)."""
        for k in [k for k in self._runs if k not in keys]:
            del self._runs[k]
        for k in [k for k in self._started if k not in keys]:
            del self._started[k]


def _rounded(by_worker: dict[str, list[float]]) -> dict[str, dict[str, float]]:
    return {w: {"rated_s": round(r, 1), "unrated_s": round(u, 1)} for w, (r, u) in sorted(by_worker.items())}


class DeliveredWindows:
    """Credits per tick, summed over the trailing window, and the aligned windows they close."""

    def __init__(self, window_s: float) -> None:
        if not window_s > 0:
            raise ValueError(f"delivered_window_s must be positive, not {window_s}")
        self.window_s = float(window_s)
        self._ticks: deque[tuple[float, dict[str, tuple[float, float]]]] = deque()
        self._win: int | None = None  # index of the open aligned window
        self._win_by_worker: dict[str, list[float]] = {}
        self._win_running: list[int] = []

    def add(self, now: float, credits: dict[str, tuple[float, float]], running: int) -> dict[str, Any] | None:
        """One tick's credits by worker ((rated_s, unrated_s)) and its number of running shards;
        returns the aligned window this tick closed, if it closed one."""
        idx = int(now // self.window_s)
        closed = None
        if self._win is not None and idx != self._win:
            closed = self._closed()
        if self._win != idx:
            self._win, self._win_by_worker, self._win_running = idx, {}, []
        for w, (r, u) in credits.items():
            acc = self._win_by_worker.setdefault(w, [0.0, 0.0])
            acc[0] += r
            acc[1] += u
        self._win_running.append(running)
        self._ticks.append((now, dict(credits)))
        while self._ticks and self._ticks[0][0] <= now - self.window_s:
            self._ticks.popleft()
        return closed

    def _closed(self) -> dict[str, Any]:
        assert self._win is not None
        by = self._win_by_worker
        return {
            "start": self._win * self.window_s,
            "window_s": self.window_s,
            "rated_s": round(sum(r for r, _ in by.values()), 1),
            "unrated_s": round(sum(u for _, u in by.values()), 1),
            "by_worker": _rounded(by),
            "running_mean": round(sum(self._win_running) / len(self._win_running), 2) if self._win_running else 0.0,
        }

    def trailing(self, now: float) -> dict[str, Any]:
        """The credits of the ticks in the trailing window (now - window_s, now]."""
        by: dict[str, list[float]] = {}
        for t, credits in self._ticks:
            if t <= now - self.window_s:
                continue
            for w, (r, u) in credits.items():
                acc = by.setdefault(w, [0.0, 0.0])
                acc[0] += r
                acc[1] += u
        return {
            "window_s": self.window_s,
            "rated_s": round(sum(r for r, _ in by.values()), 1),
            "unrated_s": round(sum(u for _, u in by.values()), 1),
            "by_worker": _rounded(by),
        }
