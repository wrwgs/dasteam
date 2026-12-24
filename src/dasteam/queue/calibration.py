# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Calibration of the model's high estimates: split conformal on a trailing window.

The model's high estimate of the peak memory, the CPU and the remaining time is moved by its
margin, in `log1p` units: the margin that would have made the high estimate cover `CAL_LEVEL`
(90%) of the runs scored in the last `CAL_WINDOW_S` seconds before now (the
`ceil((n + 1) * 0.9)`-th smallest of the scores `log1p(outcome) - log1p(raw high)` of those n
runs; negative when the raw high estimate covered more), with none before `CAL_MIN_RUNS` runs.
A run is scored by the raw (uncalibrated) roll at its start (`ModelWeights.roll`) against its
outcome, as the outcome log records both (`outcomes.py`).

One `Calibrator` per dispatcher, held by its `PredictorSwitch`: the outcome log adds each scored run
when its line is written, and both the log and the model predictor (`ModelPredictor`) apply
its margins at the tick's time, so the two calibrate by the same window. Given the outcome log
as its `source`, it reads the window back from the log once, at its first use (a dispatcher's
restart, `queue predictor`); `queue train-eval` fills one in its replay of the history.

Stdlib only.
"""

from __future__ import annotations

import json
import math
from collections import deque
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

CAL_WINDOW_S = 7200.0
CAL_MIN_RUNS = 50
CAL_LEVEL = 0.9
# The high estimates calibrated: (name, index of the high value in a prediction P, index of the
# outcome in (peak, CPU, wall s)).
CAL_OUTPUTS: tuple[tuple[str, int, int], ...] = (("peak", 7, 0), ("cpu", 3, 1), ("rem", 5, 2))
SCORED_STATES = frozenset({"done", "failed"})


def _log1p(v: float) -> float:
    return math.log1p(max(0.0, float(v)))


def calibrated(raw: Sequence[float], margins: Sequence[float] | None) -> tuple[float, ...]:
    """The prediction `raw` (a P) with each calibrated high estimate (`CAL_OUTPUTS`) moved by its
    margin in `log1p` units, never below its typical value; `raw` itself without margins."""
    out = [float(v) for v in raw]
    if margins is None:
        return tuple(out)
    for (_, hi, _), m in zip(CAL_OUTPUTS, margins):
        out[hi] = max(out[hi - 1], math.expm1(max(0.0, _log1p(out[hi]) + m)))
    return tuple(out)


class Calibrator:
    """Split conformal calibration of the model's high estimates (see the module docstring): a
    window of the scored runs that ended in the last `window_s` seconds, each with the score
    `log1p(outcome) - log1p(raw high)` per calibrated output, and the margin per output that
    makes `level` of them covered. `add` takes a run when its end has passed; `margins(now)`
    counts only the runs that ended at or before `now` and after `now - window_s`. With a
    `source` (the outcome log), the first `add` or `margins` reads the window back from it."""

    def __init__(self, window_s: float = CAL_WINDOW_S, min_runs: int = CAL_MIN_RUNS, level: float = CAL_LEVEL,
                 source: Path | None = None) -> None:
        self.window_s = window_s
        self.min_runs = max(1, int(min_runs))
        self.level = level
        self._source = source  # read back once, then None
        self._runs: deque[tuple[float, tuple[float, ...]]] = deque()  # (end, scores), in end order
        self._margins: tuple[float, ...] | None = None
        self._key: tuple[int, int, int] | None = None  # (runs added, runs aged out, runs counted) of `_margins`
        self._added = 0
        self._aged = 0

    def __len__(self) -> int:
        return len(self._runs)

    def _read_back(self, now: float) -> None:
        if self._source is not None:
            source, self._source = self._source, None
            window_from_lines(self, read_lines(source), now)

    def add(self, t_end: float, raw: Sequence[float], outcome: Sequence[float]) -> None:
        """A scored run that ended at `t_end`: its raw prediction (a P) and its outcome (peak GiB,
        mean cores, wall s). Runs are added in the order they end (a later one never before)."""
        self._read_back(t_end)
        scores = tuple(_log1p(outcome[k]) - _log1p(raw[hi]) for _, hi, k in CAL_OUTPUTS)
        if self._runs and t_end < self._runs[-1][0]:
            t_end = self._runs[-1][0]  # out of order by a clock step: kept in order
        self._runs.append((float(t_end), scores))
        self._added += 1

    def margins(self, now: float) -> tuple[float, ...] | None:
        """The margin per calibrated output from the runs that ended in `(now - window_s, now]`,
        None with fewer than `min_runs` of them. Recomputed only when the window changed."""
        self._read_back(now)
        while self._runs and self._runs[0][0] <= now - self.window_s:
            self._runs.popleft()
            self._aged += 1
        n = len(self._runs)
        while n and self._runs[n - 1][0] > now:  # ended after `now`: not yet known at `now`
            n -= 1
        key = (self._added, self._aged, n)
        if key == self._key:
            return self._margins
        self._key = key
        if n < self.min_runs:
            self._margins = None
            return None
        k = min(n, math.ceil((n + 1) * self.level))  # the k-th smallest score covers k of n + 1
        runs = list(self._runs)[:n]
        self._margins = tuple(sorted(r[1][i] for r in runs)[k - 1] for i in range(len(CAL_OUTPUTS)))
        return self._margins

    def count(self, now: float) -> int:
        """The number of scored runs in `(now - window_s, now]`."""
        self.margins(now)
        return self._key[2] if self._key is not None else 0

    def apply(self, raw: Sequence[float], now: float) -> tuple[float, ...]:
        """`raw` calibrated with the margins at `now`."""
        return calibrated(raw, self.margins(now))


def window_from_lines(cal: Calibrator, lines: Iterable[Mapping[str, Any]], now: float) -> None:
    """Fill `cal` from outcome lines (in log order): each scored run of the window before `now`
    with its raw prediction (`raw`; in a line written before calibration, `model`, which was
    the raw one) and its outcome."""
    for x in lines:
        try:
            t = float(x["t"])
            if x.get("state") not in SCORED_STATES or t <= now - cal.window_s or t > now:
                continue
            raw = [float(v) for v in (x.get("raw") or x["model"])]
            _, peak, cpu, wall = (float(v) for v in x["actual"])
        except (KeyError, TypeError, ValueError):
            continue
        if len(raw) >= 8:
            cal.add(t, raw, (peak, cpu, wall))


def read_lines(path: Path) -> Iterable[dict[str, Any]]:
    """The lines of the outcome log, the previous file first, skipping what does not parse."""
    for p in (path.with_name(path.name + ".1"), path):
        try:
            with p.open("rb") as f:
                for raw in f:
                    try:
                        x = json.loads(raw)
                    except ValueError:
                        continue
                    if isinstance(x, dict):
                        yield x
        except OSError:
            continue
