# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`queue train-eval`: how a training setting predicts the later hours of a queue's history.

Read-only and in memory, as `queue train-init` builds its runs (`rundata.records_from_logs`; the
weights file and the run-data file of the queue are not touched; `--logs` reads a frozen copy of
the logs instead of the queue's): the runs train-init would use are ordered by start and split
in time, never at random: the runs that started at or after the cutoff (`--cutoff`, else the
start of the most recent `holdout` fraction of them) are scored, the earlier ones train. The
model is trained as train-init would at the cutoff (on the runs finished by then, fading by the
half-life measured from the newest of them), and then follows the rest of the history as
`queue train-serve` does: a poll every `interval_s` of history, the runs finished by then
written to a run-data file in a temporary directory (the store the replay draws from, holding
the runs of the history already finished) and learned from with the given replay. Each scored
run is scored at its start as the outcome log scores a shard the dispatcher starts
(`outcomes.OutcomeRecorder`): the model by `ModelWeights.roll` on the weights written at the last
poll before it, with the runs then running on its machine as its neighbours, calibrated by
`calibration.Calibrator` on the scored runs that ended before its start (`raw`: uncalibrated),
and the default by the estimate its `start` event recorded (`RunRecord.default`: what the history of the runs
finished before it gave). Scores, for the model and the default, of the peak memory over the run,
the CPU (the run's mean cores) and the remaining time at the start: coverage of the high estimate
(the share of runs at or below it) and the median absolute error of the typical one; for all
machines, per machine, and for the commands no training run had, by how many runs of the
command the model had learned from online before the run's start; and the owner's switch rule
on all machines (`switch_rule`): whether the model is better than the default.

Cost: the used runs of the logs in memory (as many as train-init's first pass uses), a model and
its training as in train-init and train-serve, the weights written once per poll in which the
model stepped before a scored run's start, one roll per scored run (a token sum per
neighbour, one first layer, 16 points), and the calibration's margins (three sorts of the
window, at most once per scored run; the window holds the scored runs of the last
`CAL_WINDOW_S` seconds).
"""

from __future__ import annotations

import heapq
import json
import random
import sys
import tempfile
import time
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Sequence

from ..config import QueueConfig
from ..machine_names import MachineNames
from ..queue.calibration import Calibrator
from ..queue.eventlog import QueueTrainLog
from ..queue.model_weights import Dims, ModelWeights
from ..queue.runrecord import RunRecord
from ..queue.rundata import first_t, log_files, records_from_logs
from ..queue.runstore import RunStoreWriter
from ..queue.scheduler import expected_remaining_s
from .init import BATCH, EPOCHS, SHUFFLE, selected, train_init
from .model import Trainer
from .serve import ReplayPool, StoreFollower, limit_resources, serve

HOLDOUT = 0.2
INTERVAL_S = 10.0
# Runs of a new command learned from before a scored run's start, as table rows.
SEEN_BINS: tuple[tuple[int, int | None, str], ...] = ((0, 0, "0"), (1, 1, "1"), (2, 4, "2-4"), (5, 16, "5-16"),
                                                      (17, None, "17+"))
# A prediction P, as the outcome log's: memory, memory high, CPU, CPU high, remaining s, remaining
# high s, peak, peak high. The metrics scored: (name, index of the typical value in P, unit).
METRICS: tuple[tuple[str, int, str], ...] = (("peak", 6, "G"), ("cpu", 2, "c"), ("rem", 4, "s"))
PREDICTORS = ("model", "raw", "default")  # raw: the model before calibration
SWITCH_COVERAGE = 90.0  # the switch rule's coverage of the high estimate, %


@dataclass(frozen=True)
class Scored:
    """One scored run at its start: the outcome and the predictions (each a P)."""

    machine: str
    start: float
    wall_s: float
    peak_gib: float
    cores: float  # the run's mean cores
    model: tuple[float, ...]  # calibrated
    default: tuple[float, ...] | None  # None: its start event recorded no default estimate
    seen: int | None  # runs of its command learned from online before it; None: known at train-init
    raw: tuple[float, ...] | None = None  # the model before calibration

    def actual(self, metric: str) -> float:
        return {"peak": self.peak_gib, "cpu": self.cores, "rem": self.wall_s}[metric]


def actual_peak(rec: RunRecord) -> float:
    """The run's peak memory: its receipt's, else the largest slot."""
    return float(rec.peak_gib) if rec.peak_gib is not None else max((float(v) for v in rec.mem_gib), default=0.0)


def mean_cores(rec: RunRecord) -> float:
    """The run's mean cores over its wall time, from its CPU series (the last slot partial)."""
    n = len(rec.cpu_cores)
    if n == 0 or rec.wall_s <= 0:
        return 0.0
    last = max(0.0, rec.wall_s - (n - 1) * rec.interval_s)
    used = sum(float(c) for c in rec.cpu_cores[:-1]) * rec.interval_s + float(rec.cpu_cores[-1]) * min(last, rec.interval_s)
    return used / rec.wall_s


def default_prediction(rec: RunRecord) -> tuple[float, ...] | None:
    """The default predictor's P at the run's start from the estimate its start event recorded,
    as `DefaultPredictor.shard_need` gives it (memory: its typical peak and high peak; CPU and
    remaining time: one value, also as the high one; remaining time without the shard's timeout,
    which the record does not hold)."""
    if rec.default is None:
        return None
    typical, high, cores, exp_s = rec.default
    rem = expected_remaining_s(0.0, exp_s, None)
    return (typical, high, cores, cores, rem, rem, typical, high)


def model_prediction(weights: ModelWeights, rec: RunRecord) -> tuple[float, ...]:
    """The model's P at the run's start as the outcome log has it (`ModelWeights.roll`), with the
    runs running beside it then (started at or before it) as its neighbours, the default's
    estimate its start event recorded (the runs train-init uses all have one) and its input size."""
    nbs = [nb.tokens for nb in rec.neighbours if nb.offset_s <= 0.0]
    assert rec.default is not None
    return weights.roll(rec.tokens, rec.profile, nbs, rec.machine, rec.default, rec.input_size)


def evaluate(runs: Sequence[RunRecord], trainer: Trainer, workdir: Path, *, half_life_h: float, replay: int,
             cutoff: float | None = None, holdout: float = HOLDOUT, epochs: int = EPOCHS, batch: int = BATCH,
             shuffle: int = SHUFFLE, seed: int = 0, interval_s: float = INTERVAL_S,
             calibrator: Calibrator | None = None, switch: bool = False,
             say: Callable[[str], None] = lambda _l: None) -> list[Scored]:
    """Train `trainer` as train-init at the cutoff (`cutoff`, else the start of the most recent
    `holdout` fraction of the runs), follow the history as train-serve with `replay`, and score
    the runs started at or after the cutoff (see the module docstring). `runs` are the runs
    train-init would use; `workdir` is a temporary directory for the store and weights;
    `calibrator` has the live one's settings (`calibration.Calibrator()`) unless given; with
    `switch` the trainer, machine-generic up to the cutoff, goes per machine there
    (`Trainer.switch_per_machine`), as a live one restarted with the setting changed."""
    order = sorted(runs, key=lambda r: r.start)
    if cutoff is None:
        cutoff = order[min(len(order) - 1, int(len(order) * (1.0 - holdout)))].start
    held = [r for r in order if r.start >= cutoff]
    t_cut = float(cutoff)
    by_end = sorted(order, key=lambda r: r.start + r.wall_s)
    initial = [r for r in by_end if r.start + r.wall_s <= t_cut]
    later = [r for r in by_end if r.start + r.wall_s > t_cut]
    known = {r.key_exact for r in initial}
    newest = max((r.start for r in initial), default=t_cut)
    say(f"{len(order)} runs: train-init on {len(initial)} finished by {_when(t_cut)}, {len(held)} scored")

    def records(stats: dict[str, float]) -> Iterator[RunRecord]:
        stats["newest_start"] = newest
        return iter(initial)

    train_init(trainer, records, None, QueueTrainLog(workdir, "eval"), epochs=epochs, batch=batch, shuffle=shuffle,
               half_life_h=half_life_h, include_unmatched=True, seed=seed, say=say)
    say(f"train-init: {trainer.steps} steps")
    if switch:
        trainer.switch_per_machine()

    store = workdir / "runs.bin"
    pool = (ReplayPool(lambda r: trainer.trains_on(r) and bool(r.mem_gib) and bool(r.cpu_cores), half_life_h,
                       random.Random(seed)) if replay > 0 else None)
    scored: list[Scored] = []
    learned: Counter[str] = Counter()
    current: dict[str, Any] = {"weights": None, "steps": -1}
    cal = calibrator if calibrator is not None else Calibrator()
    ended: list[tuple[float, int, tuple[float, ...], tuple[float, float, float]]] = []  # heap by end

    def score_at_start(w: ModelWeights, rec: RunRecord) -> Scored:
        """The run scored at its start; the scored runs that ended by then enter the window first."""
        while ended and ended[0][0] <= rec.start:
            t_end, _, raw_p, outcome = heapq.heappop(ended)
            cal.add(t_end, raw_p, outcome)
        raw = model_prediction(w, rec)
        got = Scored(rec.machine, rec.start, rec.wall_s, actual_peak(rec), mean_cores(rec), cal.apply(raw, rec.start),
                     default_prediction(rec), None if rec.key_exact in known else learned[rec.key_exact], raw)
        heapq.heappush(ended, (rec.start + rec.wall_s, len(scored), raw, (got.peak_gib, got.cores, got.wall_s)))
        return got

    def weights_at(t: float) -> ModelWeights:
        """The weights as train-serve would have written them by `t` (written once per step count)."""
        if current["steps"] != trainer.steps:
            if current["weights"] is not None:
                current["weights"].close()
            trainer.save(t)
            current["weights"], current["steps"] = ModelWeights(trainer.weights_path), trainer.steps
        return current["weights"]

    with RunStoreWriter(store) as writer:
        for rec in initial:
            writer.append(rec)
        writer.flush()
        follower = StoreFollower(store, pool=pool)
        follower.skip_to_end()
        state = {"t": t_cut, "held": 0, "later": 0}

        def poll() -> list[RunRecord]:
            t = state["t"] = state["t"] + interval_s
            i = int(state["held"])
            j = i
            while j < len(held) and held[j].start < t:
                j += 1
            if j > i:
                w = weights_at(t - interval_s)
                for rec in held[i:j]:
                    scored.append(score_at_start(w, rec))
                state["held"] = j
            k = int(state["later"])
            while k < len(later) and later[k].start + later[k].wall_s <= t:
                writer.append(later[k])
                k += 1
            if k > state["later"]:
                writer.flush()
                state["later"] = k
            new = follower()
            for rec in new:
                if trainer.trains_on(rec):
                    learned[rec.key_exact] += 1
            return new

        try:
            serve(trainer, poll, interval_s=interval_s, stop=lambda: state["held"] >= len(held),
                  sleep=lambda _s: None, replay=(lambda: follower.sample(replay)) if pool is not None else None)
        finally:
            follower.close()
            if current["weights"] is not None:
                current["weights"].close()
    say(f"followed: {trainer.steps} steps")
    return scored


def _when(t: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(t))


def _median(v: list[float]) -> float | None:
    if not v:
        return None
    s = sorted(v)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def score(rows: Sequence[Scored]) -> dict[str, Any]:
    """`n`, and for the model (calibrated), the raw model and the default (each over the runs
    with its prediction: `n` of its own) per metric (`METRICS`) the coverage of the high estimate `cov` (%) and the median absolute
    error of the typical one `err`."""

    def metrics(pairs: list[tuple[Scored, tuple[float, ...]]]) -> dict[str, Any]:
        out: dict[str, Any] = {"n": len(pairs)}
        for name, i, _ in METRICS:
            cov = sum(1 for r, p in pairs if r.actual(name) <= p[i + 1])
            med = _median([abs(p[i] - r.actual(name)) for r, p in pairs])
            out[name] = {"cov": round(100.0 * cov / len(pairs), 1) if pairs else None,
                         "err": None if med is None else round(med, 3)}
        return out

    return {"n": len(rows), "model": metrics([(r, r.model) for r in rows]),
            "raw": metrics([(r, r.raw) for r in rows if r.raw is not None]),
            "default": metrics([(r, r.default) for r in rows if r.default is not None])}


def summary(rows: Sequence[Scored]) -> dict[str, Any]:
    """The scores for all scored runs, per machine, and the new commands' by runs seen."""
    machines: dict[str, list[Scored]] = defaultdict(list)
    for r in rows:
        machines[r.machine].append(r)
    new = [r for r in rows if r.seen is not None]
    bins = {}
    for lo, hi, label in SEEN_BINS:
        bins[label] = score([r for r in new if r.seen is not None and r.seen >= lo and (hi is None or r.seen <= hi)])
    return {"all": score(rows), "machines": {m: score(v) for m, v in sorted(machines.items())},
            "new_commands": score(new), "new_by_seen": bins}


def switch_rule(x: dict[str, Any]) -> dict[str, Any]:
    """The owner's switch rule on scores (`score`): the queue moves to the model only when it is
    better than the default, which is, on every metric (`METRICS`), the calibrated model's
    coverage of the high estimate at least `SWITCH_COVERAGE` and its error of the typical
    estimate at most the default's. `better`, and `fails`: each condition that does not hold
    (a metric without a score fails it)."""
    fails: list[str] = []
    for metric, _, unit in METRICS:
        m, d = x["model"][metric], x["default"][metric]
        if m["cov"] is None or m["cov"] < SWITCH_COVERAGE:
            fails.append(f"{metric} coverage {'-' if m['cov'] is None else format(m['cov'], '.1f')}% < "
                         f"{SWITCH_COVERAGE:g}%")
        if m["err"] is None or d["err"] is None or m["err"] > d["err"]:
            fails.append(f"{metric} error {'-' if m['err'] is None else format(m['err'], '.3g')}{unit} > the default's "
                         f"{'-' if d['err'] is None else format(d['err'], '.3g')}{unit}")
    return {"better": not fails, "fails": fails}


def summary_lines(s: dict[str, Any]) -> list[str]:
    """A row per group: n, then per metric the model's (calibrated), the raw model's and the
    default's coverage of the high estimate and median error (model|raw|default)."""

    def fmt(v: float | None, spec: str) -> str:
        return "-" if v is None else format(v, spec)

    def row(name: str, x: dict[str, Any]) -> str:
        parts = []
        for metric, _, unit in METRICS:
            got = [x[pred][metric] for pred in PREDICTORS]
            parts.append(f"{metric} ≤hi {'|'.join(fmt(g['cov'], '.1f') for g in got)}% "
                         f"err {'|'.join(fmt(g['err'], '.3g') for g in got)}{unit}")
        return f"{name:<14} n {x['n']:>6}  " + " · ".join(parts)

    out = [f"{'':<14} {'':>8}  model|raw|default"]
    out += [row("all", s["all"])] + [row(m, x) for m, x in s["machines"].items()]
    out.append(row("new commands", s["new_commands"]))
    out += [row(f"  seen {label}", x) for label, x in s["new_by_seen"].items()]
    rule = switch_rule(s["all"])
    out.append("switch rule (on every metric: coverage >= 90%, error <= the default's): model "
               + ("better than the default" if rule["better"] else "not better: " + "; ".join(rule["fails"])))
    return out


def run_train_eval(logs_dir: Path, queue_name: str, names: MachineNames, qcfg: QueueConfig, *, half_life_h: float,
                   replay: int, cutoff: float | None = None, holdout: float = HOLDOUT, epochs: int = EPOCHS,
                   batch: int = BATCH, shuffle: int = SHUFFLE, lr: float = 1e-3, seed: int = 0,
                   include_unmatched: bool = False, machine_vectors: str = "config", as_json: bool = False) -> int:
    """`queue train-eval`: the scores of a half-life and replay on the later hours of the queue's logs
    (their machines read through the machine names `names`).
    `machine_vectors`: `off` (machine-generic), `on` (per machine from the start), `switch`
    (machine-generic up to the cutoff, per machine from there), `config` (the queue's setting)."""
    if not 0.0 < holdout < 1.0 or half_life_h < 0.0 or replay < 0 or min(epochs, batch, shuffle) < 1:
        print("queue: train-eval: --holdout in (0, 1), --half-life >= 0, --replay >= 0, and --epochs, --batch, "
              "--shuffle at least 1", file=sys.stderr)
        return 64
    say = lambda line: print(f"queue {queue_name}: train-eval: {line}", file=sys.stderr, flush=True)  # noqa: E731
    per_machine = qcfg.predictor_per_machine if machine_vectors == "config" else machine_vectors == "on"
    limit_resources(qcfg)
    archive = logs_dir / "archive"
    events = log_files(logs_dir / f"queue-{queue_name}.jsonl", archive)
    series = log_files(logs_dir / f"queue-{queue_name}-series.jsonl", archive)
    with tempfile.TemporaryDirectory(prefix="dasteam-train-eval-") as td:
        work = Path(td)
        trainer = Trainer(work / "weights.bin", Dims(per_machine=per_machine),
                          exclude=qcfg.train_exclude, lr=lr, seed=seed)
        runs = list(selected(records_from_logs(events, series, names, queue_name), trainer, first_t(events),
                             include_unmatched, None))
        if len(runs) < 2 or cutoff is not None and (all(r.start >= cutoff for r in runs)
                                                    or all(r.start < cutoff for r in runs)):
            say(f"{len(runs)} runs to learn from: none on one side of the cutoff")
            return 1
        rows = evaluate(runs, trainer, work, half_life_h=half_life_h, replay=replay, cutoff=cutoff, holdout=holdout,
                        epochs=epochs, batch=batch, shuffle=shuffle, seed=seed,
                        switch=machine_vectors == "switch", say=say)
    first = min(r.start for r in runs)
    t_cut = min(r.start for r in rows) if cutoff is None else cutoff
    last = max(r.start for r in rows)
    window = {"train_from": first, "cutoff": t_cut, "scored_to": last,
              "text": f"trains on runs started {_when(first)} .. {_when(t_cut)} (finished by then); scores runs "
                      f"started {_when(t_cut)} .. {_when(last)}"}
    result = {"half_life_h": half_life_h, "replay": replay, "holdout": None if cutoff is not None else holdout,
              "epochs": epochs, "batch": batch, "seed": seed, "machine_vectors": machine_vectors,
              "window": window, **summary(rows)}
    result["switch"] = switch_rule(result["all"])
    if as_json:
        print(json.dumps(result, indent=2))
    else:
        print(f"half-life {half_life_h:g} h, replay {replay}: {window['text']}")
        for line in summary_lines(result):
            print(line)
    return 0
