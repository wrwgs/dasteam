"""Shadow predictions: the learned model beside the default predictor, deciding nothing.

With the queue's `predictor_shadow` on and valid weights, the dispatcher asks both predictors
about each shard it starts, with the shards then running on its machine as its neighbours, and
writes, when the shard ends, one line to the shadow log (`eventlog.QueueShadowLog`):

    {"t", "job", "shard", "attempt", "machine", "state", "steps",
     "actual": [memory mean, memory peak, CPU, wall s],
     "model": P, "raw": P, "default": P}

where a prediction P is [memory, memory high, CPU, CPU high, remaining s, remaining high s,
peak, peak high]: for the model, `ModelWeights.roll` (memory: the mean of its median over the
run and the largest of its high quantile; CPU: the means of its median and high quantile; the
remaining time and the peak memory over the run at the start, median and high; the default's
estimate at the start, `predictor.default_estimate`, among its inputs); for the
default, `DefaultPredictor` at the start (memory at the level a run holds and its bound; its
mean cores, also as the high value; its expected time, also as the high value; its typical peak
and its bound). `steps` is the weights' training steps. Neither prediction enters `plan()`.

Calibration (`Calibrator`, split conformal on a trailing window): `raw` is the model's roll, and
`model` the same with each high estimate of the peak, the CPU and the remaining time moved by
its margin, in `log1p` units: the margin that would have made the high estimate cover
`CAL_LEVEL` (90%) of the runs scored in the last `CAL_WINDOW_S` seconds before the start (the
`ceil((n + 1) * 0.9)`-th smallest of the scores `log1p(outcome) - log1p(raw high)` of those n
runs; negative when the raw high estimate covered more), with none before `CAL_MIN_RUNS` runs.
Only runs that ended before the start enter the window: the dispatcher adds a run when its
shadow line is written (and reads the window back from the log when it starts), `queue
train-eval` when the run's end has passed in its replay of the history, by the same class.

Work, from the construction: at a shard's start one `stat` of the weights file (mapped once per
version), the model's roll (a token sum for each of the shards running on the machine, one first
layer of `hidden x inputs` = 48 x 42 products, then 16 points of 48 + 8 x 48), the default's
history lookups (for its prediction and for the model's input), and the margins: three sorts of
the window's scores, once per change of the window (runs added or aged out), else three
additions; at its end one line of about 400 bytes and one entry of three scores in the window,
which holds the runs of the last CAL_WINDOW_S seconds (about 2,300 runs an hour at the load of
12-13). The window is read back from the log once when the dispatcher starts (at most
SHADOW_ROTATE_BYTES and one previous file, its lines of the last CAL_WINDOW_S seconds kept).
The predictions wait in a map of at most PENDING_MAX shards (a shard that never ends with a
receipt is dropped oldest first). The log is bounded: SHADOW_ROTATE_BYTES and one previous file.
"""

from __future__ import annotations

import json
import math
import sys
from collections import deque
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from ..config import QueueConfig
from .eventlog import QueueShadowLog
from .predictor import DefaultPredictor, PredictorSwitch, ShardQuery, default_estimate
from .scheduler import History

PENDING_MAX = 4096
CAL_WINDOW_S = 7200.0
CAL_MIN_RUNS = 50
CAL_LEVEL = 0.9
# The high estimates calibrated: (name, index of the high value in a prediction P, index of the
# outcome in (peak, CPU, wall s)).
CAL_OUTPUTS: tuple[tuple[str, int, int], ...] = (("peak", 7, 0), ("cpu", 3, 1), ("rem", 5, 2))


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
    counts only the runs that ended at or before `now` and after `now - window_s`."""

    def __init__(self, window_s: float = CAL_WINDOW_S, min_runs: int = CAL_MIN_RUNS, level: float = CAL_LEVEL) -> None:
        self.window_s = window_s
        self.min_runs = max(1, int(min_runs))
        self.level = level
        self._runs: deque[tuple[float, tuple[float, ...]]] = deque()  # (end, scores), in end order
        self._margins: tuple[float, ...] | None = None
        self._key: tuple[int, int, int] | None = None  # (runs added, runs aged out, runs counted) of `_margins`
        self._added = 0
        self._aged = 0

    def __len__(self) -> int:
        return len(self._runs)

    def add(self, t_end: float, raw: Sequence[float], outcome: Sequence[float]) -> None:
        """A scored run that ended at `t_end`: its raw prediction (a P) and its outcome (peak GiB,
        mean cores, wall s). Runs are added in the order they end (a later one never before)."""
        scores = tuple(_log1p(outcome[k]) - _log1p(raw[hi]) for _, hi, k in CAL_OUTPUTS)
        if self._runs and t_end < self._runs[-1][0]:
            t_end = self._runs[-1][0]  # out of order by a clock step: kept in order
        self._runs.append((float(t_end), scores))
        self._added += 1

    def margins(self, now: float) -> tuple[float, ...] | None:
        """The margin per calibrated output from the runs that ended in `(now - window_s, now]`,
        None with fewer than `min_runs` of them. Recomputed only when the window changed."""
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

    def apply(self, raw: Sequence[float], now: float) -> tuple[float, ...]:
        """`raw` calibrated with the margins at `now`."""
        return calibrated(raw, self.margins(now))


def window_from_lines(cal: Calibrator, lines: Iterable[Mapping[str, Any]], now: float) -> None:
    """Fill `cal` from shadow lines (in log order): each scored run of the window before `now`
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
    """The lines of the shadow log, the previous file first, skipping what does not parse."""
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


def _r(v: float | None) -> float | None:
    return None if v is None else round(float(v), 4)


class ShadowRecorder:
    """The dispatcher's shadow predictions: `start` when a shard starts, `end` when it ends."""

    def __init__(self, cfg: QueueConfig, switch: PredictorSwitch, log: QueueShadowLog,
                 calibrator: Calibrator | None = None) -> None:
        self.cfg = cfg
        self.switch = switch
        self.log = log
        self.calibrator = calibrator if calibrator is not None else Calibrator()
        self._window_read = False
        self._pending: dict[tuple[str, str], tuple[int, str, int, list[float | None], list[float | None],
                                                   list[float | None]]] = {}
        self._failed: str | None = None

    def _read_window(self, now: float) -> None:
        """The calibration window from the log, once: the runs scored before this dispatcher."""
        if not self._window_read:
            self._window_read = True
            window_from_lines(self.calibrator, read_lines(self.log.path), now)

    def start(self, key: tuple[str, str], attempt: int, machine: str, spec: Mapping[str, Any],
              tokens: Sequence[str], neighbours: Sequence[Sequence[str]], history: History, now: float) -> None:
        if not self.cfg.predictor_shadow:
            return
        try:
            weights = self.switch.shadow_weights(now)
            if weights is None:
                return
            self._read_window(now)
            raw = weights.roll(tokens, spec.get("profile") or None, neighbours, machine,
                               default_estimate(history, spec))
            model = self.calibrator.apply(raw, now)
            d = DefaultPredictor(history).shard_need(ShardQuery(spec, tuple(tokens), 0.0))
            default = (d.mem_gib, d.mem_hi_gib, d.cores, d.cores_hi, d.remaining_s, d.remaining_hi_s, d.peak_gib,
                       d.peak_hi_gib)
        except Exception as e:  # never fail a tick over a shadow prediction
            if str(e) != self._failed:
                print(f"queue: shadow prediction failed: {e!r}", file=sys.stderr, flush=True)
            self._failed = str(e)
            return
        self._pending.pop(key, None)
        self._pending[key] = (attempt, machine, weights.steps, [_r(v) for v in model], [_r(v) for v in raw],
                              [_r(v) for v in default])
        while len(self._pending) > PENDING_MAX:
            del self._pending[next(iter(self._pending))]

    def end(self, key: tuple[str, str], attempt: int, *, state: str, wall_s: float, mem_mean_gib: float | None,
            mem_peak_gib: float, cores: float, now: float) -> None:
        got = self._pending.pop(key, None)
        if got is None or got[0] != attempt:
            return
        _, machine, steps, model, raw, default = got
        self.log.line(now, job=key[0], shard=key[1], attempt=attempt, machine=machine, state=state, steps=steps,
                      actual=[_r(mem_mean_gib), _r(mem_peak_gib), _r(cores), _r(wall_s)], model=model, raw=raw,
                      default=default)
        if state in SCORED_STATES:  # the window takes the line's numbers, as when read back
            try:
                self.calibrator.add(now, raw, (_r(mem_peak_gib), _r(cores), _r(wall_s)))
            except Exception as e:  # never fail a tick over a shadow prediction
                if str(e) != self._failed:
                    print(f"queue: shadow calibration failed: {e!r}", file=sys.stderr, flush=True)
                self._failed = str(e)

    def pending(self) -> int:
        return len(self._pending)


# --- the model's accuracy, scored from the shadow log ----------------------------------------

METRICS = ("peak", "cpu", "rem")  # peak memory over the run (GiB), CPU (cores), remaining time (s)
WINDOWS = (("hour", 3600.0), ("day", 86400.0))
SCORED_STATES = frozenset({"done", "failed"})
RECOMPUTE_S = 60.0


def score_line(x: Mapping[str, Any]) -> tuple[float, str, tuple[float, ...], tuple[bool, ...]] | None:
    """A shadow line's errors: (t, machine, absolute errors, coverage), errors and coverage as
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
            errs += [abs(p[6] - peak), abs(p[2] - cpu), abs(p[4] - wall)]
            covs += [peak <= p[7], cpu <= p[3], wall <= p[5]]
        return float(x["t"]), str(x.get("machine") or ""), tuple(errs), tuple(covs)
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


class ShadowScore:
    """The model's accuracy from the shadow log at `path`, kept current by reading only what was
    appended since the last call (following a rotation into the previous file): the scored runs
    of the last `keep_s` seconds are held (a tuple of 14 numbers each), and `summary`
    recomputes the windows, the hourly coverage (`hourly`) and the time the current weights'
    first scored run was logged (`live_since`) at most every RECOMPUTE_S seconds (one pass over
    the held runs, sorting each window's errors). The first call reads the log whole (at most
    SHADOW_ROTATE_BYTES and one previous file)."""

    def __init__(self, path: Path, keep_s: float = WINDOWS[-1][1]) -> None:
        self.path = Path(path)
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
            got = score_line(x) if isinstance(x, dict) else None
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
