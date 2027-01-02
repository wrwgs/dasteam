# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The outcome log: the model's and the default's predictions beside each outcome.

Whenever valid weights exist, whatever predictor is in force, the dispatcher has both predictors
predict each shard it starts, with the shards then running on its machine as its neighbours, and
writes, when the shard ends, one line to the outcome log (`eventlog.QueueOutcomeLog`):

    {"t", "job", "shard", "attempt", "machine", "state", "steps",
     "actual": [memory mean, memory peak, CPU, wall s],
     "model": P, "raw": P, "default": P, "model_version": 8}

where a prediction P is [memory, memory high, CPU, CPU high, remaining s, remaining high s,
peak, peak high]: for the model, `ModelWeights.roll` (memory: the mean of its median over the
run and the largest of its high quantile; CPU: the means of its median and high quantile; the
remaining time and the peak memory over the run at the start, median and high; the default's
estimate at the start, `predictor.default_estimate`, and the shard's input size from its
spec, `model_weights.input_size`, among its inputs); for the
default, `DefaultPredictor` at the start (memory at the level a run holds and its bound; its
mean cores, also as the high value; its expected time, also as the high value; its typical peak
and its bound). So a line has the model's peak (`raw`, and calibrated `model`: the history's estimate
moved by the learned difference, `model_weights.from_history`) and the history's (`default`) side by
side at the indices 6 and 7, typical and high, whichever of them admission reserves by. `model_version`
is the version of the model the prediction was made by (`model_weights.FORMAT_VERSION`); a line
without one was written before version 8, when the model's peak was not a difference to the
history's. `steps` is the weights' training steps. With `predictor = model` the model's roll
is the one the scheduler planned the start with (`Estimator._plan_estimator`), taken, not rolled
again; else it is rolled at the start (its neighbours then also the shards started earlier in the
tick). The calibrator, `queue predictor`, the dashboard's Model card and `model_status` read the
log; `queue train-eval` scores held-out runs the same way (`train.holdout`).

Calibration (`calibration.Calibrator`, split conformal on a trailing window): `raw` is the
model's roll, and `model` the same with each high estimate of the peak, the CPU and the remaining
time moved by the margin of the window at the start. Only runs that ended before the start enter
the window. The calibrator is the dispatcher's one (`PredictorSwitch.calibrator`), which the model
predictor applies too: the recorder adds a run to it when the run's line is written, and it reads
its window back from this log at its first use.

Work, from the construction: at a shard's start one `stat` of the weights file (mapped once per
version), the model's roll unless the scheduler planned with it (a token sum for each of the shards running on the machine, one first
layer of `hidden x inputs` = 48 x 45 products, then 16 points of 48 + 6 x 48, and 2 x 48 for the peak), the default's
history lookups (for its prediction and for the model's input), and the margins: three sorts of
the window's scores, once per change of the window (runs added or aged out), else three
additions; at its end one line of about 400 bytes and one entry of three scores in the window,
which holds the runs of the last CAL_WINDOW_S seconds (about 2,300 runs an hour at the load of
12-13). The window is read back from the log once, at its first use after the dispatcher starts
(at most OUTCOME_ROTATE_BYTES and one previous file, its lines of the last CAL_WINDOW_S seconds
kept).
The predictions made at a shard's start are recorded in its `start` event (`predicted`: `steps`,
`model`, `raw`, `default`, `model_version`), so a restarted dispatcher reads them back (`Dispatcher._open_run_store`)
and still writes the line of a shard that ends after the restart.
Beside these, a doubt run (docs/prediction.md, "A command with few runs") writes a line at each of its
steps, with or without weights: `{"t", "job", "shard", "attempt", "machine", "state": "doubt", "doubt":
"start" | "kill" | "passed", ...}` (`OutcomeRecorder.doubt`), counted by `doubt_counts`.
The predictions wait in a map of at most PENDING_MAX shards (a shard that never ends with a
receipt is dropped oldest first). The log is bounded: OUTCOME_ROTATE_BYTES and one previous file.
"""

from __future__ import annotations

import json
import sys
from collections import deque
from pathlib import Path
from typing import Any, Mapping, Sequence

from ..machine_names import MachineNames
from .calibration import SCORED_STATES, read_lines
from .eventlog import QueueOutcomeLog
from .model_weights import FORMAT_VERSION, PEAK, input_size
from .predictor import DefaultPredictor, PredictorSwitch, ShardQuery, default_estimate
from .scheduler import History
from .workload_model import model_profile

PENDING_MAX = 4096
DOUBT_STATE = "doubt"  # the `state` of a line of `OutcomeRecorder.doubt`


def _r(v: float | None) -> float | None:
    return None if v is None else round(float(v), 4)


class OutcomeRecorder:
    """The dispatcher's predictions for the outcome log: `predict` when a shard starts, `end` when
    it ends."""

    def __init__(self, switch: PredictorSwitch, log: QueueOutcomeLog) -> None:
        self.switch = switch
        self.calibrator = switch.calibrator  # the one the model predictor applies too
        self.log = log
        self._pending: dict[tuple[str, str], tuple[int, str, int, list[float | None], list[float | None],
                                                   list[float | None], int | None]] = {}
        self._failed: str | None = None

    def predict(self, machine: str, spec: Mapping[str, Any], tokens: Sequence[str],
                neighbours: Sequence[Sequence[str]], history: History, now: float,
                raw: Sequence[float] | None = None) -> dict[str, Any] | None:
        """The predictions for a shard about to start on `machine` beside `neighbours`, as its
        `start` event records them (`predicted`: `steps`, `model`, `raw`, `default`, `model_version`); None without
        valid weights, or when the prediction fails (said once). `raw`: the model's roll the
        scheduler planned the start with, taken instead of a second roll."""
        try:
            weights = self.switch.outcome_weights(now)
            if weights is None:
                return None
            if raw is None:
                raw = weights.roll(tokens, model_profile(spec), neighbours, machine,
                                   default_estimate(history, spec), input_size(spec.get("inputs_size")))
            model = self.calibrator.apply(raw, now)
            d = DefaultPredictor(history).shard_need(ShardQuery(spec, tuple(tokens), 0.0))
            default = (d.mem_gib, d.mem_hi_gib, d.cores, d.cores_hi, d.remaining_s, d.remaining_hi_s, d.peak_gib,
                       d.peak_hi_gib)
        except Exception as e:  # never fail a tick over a logged prediction
            if str(e) != self._failed:
                print(f"queue: model prediction for the outcome log failed: {e!r}", file=sys.stderr, flush=True)
            self._failed = str(e)
            return None
        return {"steps": weights.steps, "model": [_r(v) for v in model], "raw": [_r(v) for v in raw],
                "default": [_r(v) for v in default], "model_version": FORMAT_VERSION}

    def hold(self, key: tuple[str, str], attempt: int, machine: str, pred: Mapping[str, Any]) -> None:
        """Keep `pred` (`predict`'s, or a `start` event's `predicted` read back after a restart) for
        the shard's attempt on `machine` until it ends."""
        try:
            version = pred.get("model_version")  # None: predicted before the lines carried it
            entry = (int(attempt), str(machine), int(pred["steps"]), [_r(v) for v in pred["model"]],
                     [_r(v) for v in pred["raw"]], [_r(v) for v in pred["default"]],
                     None if version is None else int(version))
        except (AttributeError, KeyError, TypeError, ValueError):
            return
        self._pending.pop(key, None)
        self._pending[key] = entry
        while len(self._pending) > PENDING_MAX:
            del self._pending[next(iter(self._pending))]

    def end(self, key: tuple[str, str], attempt: int, *, state: str, wall_s: float, mem_mean_gib: float | None,
            mem_peak_gib: float, cores: float, now: float) -> None:
        got = self._pending.pop(key, None)
        if got is None or got[0] != attempt:
            return
        _, machine, steps, model, raw, default, version = got
        if state in SCORED_STATES:  # the window takes the line's numbers, as when read back
            try:  # before the line is written: a first read-back here must not count the run twice
                self.calibrator.add(now, raw, (_r(mem_peak_gib), _r(cores), _r(wall_s)))
            except Exception as e:  # never fail a tick over the calibration
                if str(e) != self._failed:
                    print(f"queue: calibration failed: {e!r}", file=sys.stderr, flush=True)
                self._failed = str(e)
        self.log.line(now, job=key[0], shard=key[1], attempt=attempt, machine=machine, state=state, steps=steps,
                      actual=[_r(mem_mean_gib), _r(mem_peak_gib), _r(cores), _r(wall_s)], model=model, raw=raw,
                      default=default, model_version=version)

    def doubt(self, what: str, key: tuple[str, str], attempt: int, machine: str, now: float, **fields: float) -> None:
        """Log one step of a doubt run (`scheduler.PlanEstimate.doubted`): `start`, `kill` (it outgrew
        its reservation and was killed for it) or `passed` (a shard killed so has run again and
        succeeded). Their counts are `doubt_counts`; no score reads these lines."""
        self.log.line(now, job=key[0], shard=key[1], attempt=attempt, machine=machine, state=DOUBT_STATE, doubt=what,
                      **{k: _r(v) for k, v in fields.items()})

    def pending(self) -> int:
        return len(self._pending)


def doubt_counts(path: Path) -> dict[str, int]:
    """How many doubt runs the outcome log `path` holds (`OutcomeRecorder.doubt`), by step."""
    counts = {"start": 0, "kill": 0, "passed": 0}
    for x in read_lines(path):
        if x.get("state") == DOUBT_STATE and x.get("doubt") in counts:
            counts[x["doubt"]] += 1
    return counts


# --- the model's accuracy, scored from the outcome log ----------------------------------------

METRICS = ("peak", "cpu", "rem")  # peak memory over the run (GiB), CPU (cores), remaining time (s)
WINDOWS = (("hour", 3600.0), ("day", 86400.0))
RECOMPUTE_S = 60.0


def score_line(x: Mapping[str, Any], names: MachineNames) -> tuple[float, str, tuple[float, ...], tuple[bool, ...]] | None:
    """An outcome line's errors: (t, machine, absolute errors, coverage), the machine its logged
    name read through the machine names `names` at the line's time, errors and coverage as
    (model peak, CPU, remaining; default peak, CPU, remaining), each error that of the median
    prediction and each coverage whether the outcome stayed at or below the high one: the peak
    memory's against the run's peak, CPU's against its mean cores, remaining time's against its
    wall time. None for a line not scored (a cancelled run, one without its outcome, or one
    written before the predictions carried the peak, whose memory is another quantity)."""
    try:
        if x.get("state") not in SCORED_STATES:
            return None
        _, peak, cpu, wall = (float(v) for v in x["actual"])
        errs: list[float] = []
        covs: list[bool] = []
        for name in ("model", "default"):
            p = [float(v) for v in x[name]]
            if len(p) < 8:
                return None
            errs += [abs(p[PEAK] - peak), abs(p[2] - cpu), abs(p[4] - wall)]
            covs += [peak <= p[PEAK + 1], cpu <= p[3], wall <= p[5]]
        t = float(x["t"])
        machine = str(x.get("machine") or "")
        return t, names.machine_at(machine, t) if machine else "", tuple(errs), tuple(covs)
    except (KeyError, TypeError, ValueError):
        return None


def _median(v: list[float]) -> float:
    s = sorted(v)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def summarize(entries: Sequence[tuple[float, str, tuple[float, ...], tuple[bool, ...]]], now: float) -> dict[str, Any]:
    """Per window (`WINDOWS`) and per machine (and `all`): the number of runs scored and, for the
    model and the default, per metric the median and mean absolute error and the coverage of the
    high prediction (the share of outcomes at or below it; near its quantile, 0.9, for the model)."""
    out: dict[str, Any] = {}
    for wname, span in WINDOWS:
        groups: dict[str, list[tuple[tuple[float, ...], tuple[bool, ...]]]] = {}
        for t, machine, errs, covs in entries:
            if t >= now - span:
                groups.setdefault("all", []).append((errs, covs))
                groups.setdefault(machine, []).append((errs, covs))
        win: dict[str, Any] = {}
        for g, rows in sorted(groups.items(), key=lambda kv: (kv[0] != "all", kv[0])):
            res: dict[str, Any] = {"n": len(rows)}
            for i, pred in enumerate(("model", "default")):
                res[pred] = {}
                for j, metric in enumerate(METRICS):
                    k = 3 * i + j
                    errs = [r[0][k] for r in rows]
                    res[pred][metric] = {"median": round(_median(errs), 4), "mean": round(sum(errs) / len(errs), 4),
                                         "cov": round(sum(1 for r in rows if r[1][k]) / len(rows), 4)}
            win[g] = res
        out[wname] = win
    return out


HOURS = 24
HOUR = 3600.0


def hourly(entries: Sequence[tuple[float, str, tuple[float, ...], tuple[bool, ...]]], now: float,
           hours: int = HOURS) -> list[dict[str, Any]]:
    """The coverage of the high prediction by clock hour over the last `hours` hours (all machines),
    oldest first, the current hour last: per hour its start `t`, the runs scored `n`, and for the
    model and the default the share per metric (`METRICS` order), None for an hour without runs.
    One pass over the entries."""
    last = int(now // HOUR)
    first = last - hours + 1
    n = [0] * hours
    hits = [[0] * 6 for _ in range(hours)]
    for t, _machine, _errs, covs in entries:
        i = int(t // HOUR) - first
        if 0 <= i < hours:
            n[i] += 1
            row = hits[i]
            for k in range(6):
                if covs[k]:
                    row[k] += 1
    out = []
    for i in range(hours):
        share = [round(h / n[i], 4) for h in hits[i]] if n[i] else None
        out.append({"t": (first + i) * HOUR, "n": n[i], "model": share[:3] if share else None,
                    "default": share[3:] if share else None})
    return out


class OutcomeScore:
    """The model's accuracy from the outcome log at `path`, kept current by reading only what was
    appended since the last call (following a rotation into the previous file): the scored runs
    of the last `keep_s` seconds are held (a tuple of 14 numbers each), and `summary`
    recomputes the windows, the hourly coverage (`hourly`) and the time the current weights'
    first scored run was logged (`live_since`) at most every RECOMPUTE_S seconds (one pass over
    the held runs, sorting each window's errors). The first call reads the log whole (at most
    OUTCOME_ROTATE_BYTES and one previous file). Machines are read through `names`."""

    def __init__(self, path: Path, names: MachineNames, keep_s: float = WINDOWS[-1][1]) -> None:
        self.path = Path(path)
        self.names = names
        self.keep_s = keep_s
        self._entries: deque[tuple[float, str, tuple[float, ...], tuple[bool, ...]]] = deque()
        self._ino: int | None = None
        self._off = 0
        self._summary: dict[str, Any] | None = None
        self._hourly: list[dict[str, Any]] = []
        self._live_since: float | None = None
        self._born: float | None = None
        self._at = 0.0

    def _consume(self, p: Path, off: int) -> int:
        """Score the complete lines of `p` from byte `off`; the offset after the last of them."""
        try:
            with p.open("rb") as f:
                f.seek(off)
                data = f.read()
        except OSError:
            return off
        end = data.rfind(b"\n") + 1
        for raw in data[:end].splitlines():
            try:
                x = json.loads(raw)
            except ValueError:
                continue
            got = score_line(x, self.names) if isinstance(x, dict) else None
            if got is not None:
                self._entries.append(got)
        return off + end

    def refresh(self, now: float) -> None:
        prev = self.path.with_name(self.path.name + ".1")
        try:
            ino: int | None = self.path.stat().st_ino
        except OSError:
            ino = None
        if ino is None or ino != self._ino:
            try:
                prev_ino: int | None = prev.stat().st_ino
            except OSError:
                prev_ino = None
            if self._ino is None and prev_ino is not None:
                self._consume(prev, 0)  # first read: the previous file whole
            elif self._ino is not None and prev_ino == self._ino:
                self._consume(prev, self._off)  # rotated since: the rest of what was current
            self._ino, self._off = ino, 0
        if ino is not None:
            self._off = self._consume(self.path, self._off)
        while self._entries and self._entries[0][0] < now - self.keep_s:
            self._entries.popleft()

    def summary(self, now: float, *, max_age_s: float = RECOMPUTE_S, born: float | None = None) -> dict[str, Any]:
        """The windows' scores (`summarize`); `born`, when the current weights were made, for
        `live_since` (a change of it recomputes at once)."""
        self.refresh(now)
        if self._summary is None or now - self._at >= max_age_s or born != self._born:
            self._summary = summarize(self._entries, now)
            self._hourly = hourly(self._entries, now)
            self._born = born
            self._live_since = (None if born is None or born < now - self.keep_s
                                else min((e[0] for e in self._entries if e[0] >= born), default=None))
            self._at = now
        return self._summary

    def hourly(self) -> list[dict[str, Any]]:
        """The hourly coverage as of the last `summary`."""
        return self._hourly

    def live_since(self) -> float | None:
        """As of the last `summary`: when the first scored run at or after its `born` was logged;
        None without `born`, for a `born` older than the runs held (`keep_s`), or before such a run."""
        return self._live_since


def accuracy_text(win: Mapping[str, Any]) -> str:
    """One window's scores for one group, model|default: `812 runs: peak 0.21|0.35G ≤hi 87|62% ·
    cpu 0.30|0.41c 91|40% · left 12|20s 88|55%` (median absolute error; share at or below the
    high prediction)."""
    unit = {"peak": "G", "cpu": "c", "rem": "s"}
    label = {"peak": "peak", "cpu": "cpu", "rem": "left"}
    parts = []
    for m in METRICS:
        a, b = win["model"][m], win["default"][m]
        fmt = "{:.0f}" if m == "rem" else "{:.2f}"
        parts.append(f"{label[m]} {fmt.format(a['median'])}|{fmt.format(b['median'])}{unit[m]} "
                     f"≤hi {a['cov'] * 100:.0f}|{b['cov'] * 100:.0f}%")
    return f"{win['n']} runs: " + " · ".join(parts)


def accuracy_lines(summary: Mapping[str, Any]) -> list[str]:
    """The model's accuracy as lines: all machines, then each machine, each with its last hour
    and last day (model|default: median absolute error, share at or below the high prediction)."""
    groups: list[str] = []
    for w in summary.values():
        groups += [g for g in w if g not in groups]
    lines = []
    for g in groups:
        parts = [f"{wname} {accuracy_text(summary[wname][g])}" for wname, _ in WINDOWS
                 if g in summary.get(wname, {})]
        lines.append(f"{g}: " + "; ".join(parts))
    return lines


def memory_line(summary: Mapping[str, Any], memory_predictor: str) -> str | None:
    """The model's peak memory beside the history's, all machines: `memory: shadow, history
    reserves; model (history + learned difference)|history: hour median 0.06|0.14G mean 0.38|0.42G
    ≤hi 91|97%; day ...` (absolute errors; share at or below the high prediction). None without scores."""
    parts = []
    for wname, _ in WINDOWS:
        win = summary.get(wname, {}).get("all")
        if win:
            a, b = win["model"]["peak"], win["default"]["peak"]
            parts.append(f"{wname} median {a['median']:.2f}|{b['median']:.2f}G mean {a['mean']:.2f}|{b['mean']:.2f}G "
                         f"≤hi {a['cov'] * 100:.0f}|{b['cov'] * 100:.0f}%")
    if not parts:
        return None
    role = "shadow, history reserves" if memory_predictor == "history" else "the model's typical peak plans"
    return f"memory: {role}; model (history + learned difference)|history: " + "; ".join(parts)
