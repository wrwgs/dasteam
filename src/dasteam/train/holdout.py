"""`queue train-eval`: how a training setting predicts the most recent runs of a queue's history.

Read-only and in memory, as `queue train-init` builds its runs (`rundata.records_from_logs`; the
weights file and the run-data file of the queue are not touched): the runs train-init would use
are ordered by start and the most recent `holdout` fraction of them is held out. The model is
trained as train-init would at the first held-out run's start (on the runs finished by then,
fading by the half-life measured from the newest of them), and then follows the rest of the
history as `queue train-serve` does: a poll every `interval_s` of history, the runs finished by
then written to a run-data file in a temporary directory (the store the replay draws from,
holding the runs of the history already finished) and learned from with the given replay. Each
held-out run is scored at its start, as the shadow log scores a shard the dispatcher starts,
with the weights of the last poll before it: the remaining time and the peak memory over the
run, median error of the 0.5 quantile and coverage of the 0.9 quantile, for all machines and
per machine (an evaluation split; the model is one model). A held-out run whose command (its
`key_exact`: project and first eight tokens) no train-init run had is also counted by how many
runs of its command the model had learned from online before its start.

Cost: the used runs of the logs in memory (as many as train-init's first pass uses), a model and
its training as in train-init and train-serve, one forward pass per held-out run.
"""

from __future__ import annotations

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

import torch

from ..config import QueueConfig
from ..queue.eventlog import QueueTrainLog
from ..queue.model_weights import Dims
from ..queue.runrecord import RunRecord
from ..queue.rundata import first_t, log_files, records_from_logs
from ..queue.runstore import RunStoreWriter
from .init import BATCH, EPOCHS, SHUFFLE, selected, train_init
from .model import Trainer
from .serve import ReplayPool, StoreFollower, limit_resources, serve

HOLDOUT = 0.2
INTERVAL_S = 10.0
# Runs of a new command learned from before a held-out run's start, as table rows.
SEEN_BINS: tuple[tuple[int, int | None, str], ...] = ((0, 0, "0"), (1, 1, "1"), (2, 4, "2-4"), (5, 16, "5-16"),
                                                      (17, None, "17+"))


@dataclass(frozen=True)
class Scored:
    """One held-out run at its start: the outcome and the model's predictions."""

    machine: str
    wall_s: float
    peak_gib: float
    rem: float  # remaining time at the start, 0.5 and 0.9 quantiles
    rem_hi: float
    peak: float  # peak memory over the run, 0.5 and 0.9 quantiles
    peak_hi: float
    seen: int | None  # runs of its command learned from online before it; None: known at train-init


def actual_peak(rec: RunRecord) -> float:
    """The run's peak memory: its receipt's, else the largest slot."""
    return float(rec.peak_gib) if rec.peak_gib is not None else max((float(v) for v in rec.mem_gib), default=0.0)


def predict_at_start(trainer: Trainer, recs: Sequence[RunRecord]) -> list[tuple[float, float, float, float]]:
    """(remaining, remaining high, peak, peak high) at each run's start, in their units, each pair
    put in order (as `ModelWeights.predict`)."""
    with torch.no_grad():
        y = torch.expm1(trainer.model.start_outputs(recs).clamp(min=0.0))
    out = []
    for row in y.tolist():
        r_lo, r_hi = sorted(row[4:6])
        p_lo, p_hi = sorted(row[6:8])
        out.append((r_lo, r_hi, p_lo, p_hi))
    return out


def evaluate(runs: Sequence[RunRecord], trainer: Trainer, workdir: Path, *, half_life_h: float, replay: int,
             holdout: float = HOLDOUT, epochs: int = EPOCHS, batch: int = BATCH, shuffle: int = SHUFFLE,
             seed: int = 0, interval_s: float = INTERVAL_S,
             say: Callable[[str], None] = lambda _l: None) -> list[Scored]:
    """Train `trainer` as train-init at the first held-out run's start, follow the history as
    train-serve with `replay`, and score the held-out runs (see the module docstring). `runs` are
    the runs train-init would use; `workdir` is a temporary directory for the store and weights."""
    order = sorted(runs, key=lambda r: r.start)
    cut = min(len(order) - 1, int(len(order) * (1.0 - holdout)))
    held = order[cut:]
    t_cut = held[0].start
    by_end = sorted(order, key=lambda r: r.start + r.wall_s)
    initial = [r for r in by_end if r.start + r.wall_s <= t_cut]
    later = [r for r in by_end if r.start + r.wall_s > t_cut]
    known = {r.key_exact for r in initial}
    newest = max((r.start for r in initial), default=t_cut)
    say(f"{len(order)} runs: train-init on {len(initial)} finished by "
        f"{time.strftime('%Y-%m-%d %H:%M:%S %Z', time.localtime(t_cut))}, {len(held)} held out")

    def records(stats: dict[str, float]) -> Iterator[RunRecord]:
        stats["newest_start"] = newest
        return iter(initial)

    train_init(trainer, records, None, QueueTrainLog(workdir, "eval"), epochs=epochs, batch=batch, shuffle=shuffle,
               half_life_h=half_life_h, include_unmatched=True, seed=seed, say=say)
    say(f"train-init: {trainer.steps} steps")

    store = workdir / "runs.bin"
    pool = (ReplayPool(lambda r: trainer.trains_on(r) and bool(r.mem_gib) and bool(r.cpu_cores), half_life_h,
                       random.Random(seed)) if replay > 0 else None)
    scored: list[Scored] = []
    learned: Counter[str] = Counter()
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
                for rec, p in zip(held[i:j], predict_at_start(trainer, held[i:j])):
                    scored.append(Scored(rec.machine, rec.wall_s, actual_peak(rec), *p,
                                         None if rec.key_exact in known else learned[rec.key_exact]))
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
    say(f"followed: {trainer.steps} steps")
    return scored


def _median(v: list[float]) -> float | None:
    if not v:
        return None
    s = sorted(v)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def score(rows: Sequence[Scored]) -> dict[str, Any]:
    """n, coverage of the 0.9 quantile (%) and median error of the 0.5 quantile, for the remaining
    time (s) and the peak memory (GiB)."""
    n = len(rows)

    def pct(k: int) -> float | None:
        return round(100.0 * k / n, 1) if n else None

    def med(v: list[float]) -> float | None:
        m = _median(v)
        return None if m is None else round(m, 3)

    return {
        "n": n,
        "rem_cov": pct(sum(1 for r in rows if r.wall_s <= r.rem_hi)),
        "rem_err_s": med([abs(r.rem - r.wall_s) for r in rows]),
        "peak_cov": pct(sum(1 for r in rows if r.peak_gib <= r.peak_hi)),
        "peak_err_gib": med([abs(r.peak - r.peak_gib) for r in rows]),
    }


def summary(rows: Sequence[Scored]) -> dict[str, Any]:
    """The scores for all held-out runs, per machine, and the new commands' by runs seen."""
    machines: dict[str, list[Scored]] = defaultdict(list)
    for r in rows:
        machines[r.machine].append(r)
    new = [r for r in rows if r.seen is not None]
    bins = {}
    for lo, hi, label in SEEN_BINS:
        bins[label] = score([r for r in new if r.seen is not None and r.seen >= lo and (hi is None or r.seen <= hi)])
    return {"all": score(rows), "machines": {m: score(v) for m, v in sorted(machines.items())},
            "new_commands": score(new), "new_by_seen": bins}


def summary_lines(s: dict[str, Any]) -> list[str]:
    def row(name: str, x: dict[str, Any]) -> str:
        return (f"{name:<14} n {x['n']:>6}  remaining cov {x['rem_cov']}% err {x['rem_err_s']} s  "
                f"peak cov {x['peak_cov']}% err {x['peak_err_gib']} G")

    out = [row("all", s["all"])] + [row(m, x) for m, x in s["machines"].items()]
    out.append(row("new commands", s["new_commands"]))
    out += [row(f"  seen {label}", x) for label, x in s["new_by_seen"].items()]
    return out


def run_train_eval(logs_dir: Path, queue_name: str, local_name: str, qcfg: QueueConfig, *, half_life_h: float,
                   replay: int, holdout: float = HOLDOUT, epochs: int = EPOCHS, batch: int = BATCH,
                   shuffle: int = SHUFFLE, lr: float = 1e-3, seed: int = 0, include_unmatched: bool = False,
                   as_json: bool = False) -> int:
    """`queue train-eval`: the held-out scores of a half-life and replay on the queue's logs."""
    if not 0.0 < holdout < 1.0 or half_life_h < 0.0 or replay < 0 or min(epochs, batch, shuffle) < 1:
        print("queue: train-eval: --holdout in (0, 1), --half-life >= 0, --replay >= 0, and --epochs, --batch, "
              "--shuffle at least 1", file=sys.stderr)
        return 64
    say = lambda line: print(f"queue {queue_name}: train-eval: {line}", file=sys.stderr, flush=True)  # noqa: E731
    limit_resources(qcfg)
    archive = logs_dir / "archive"
    events = log_files(logs_dir / f"queue-{queue_name}.jsonl", archive)
    series = log_files(logs_dir / f"queue-{queue_name}-series.jsonl", archive)
    with tempfile.TemporaryDirectory(prefix="dasteam-train-eval-") as td:
        work = Path(td)
        trainer = Trainer(work / "weights.bin", Dims(per_machine=qcfg.predictor_per_machine),
                          exclude=qcfg.train_exclude, lr=lr, seed=seed)
        runs = list(selected(records_from_logs(events, series, local_name), trainer, first_t(events),
                             include_unmatched, None))
        if len(runs) < 2:
            say(f"{len(runs)} runs to learn from: nothing to hold out")
            return 1
        rows = evaluate(runs, trainer, work, half_life_h=half_life_h, replay=replay, holdout=holdout, epochs=epochs,
                        batch=batch, shuffle=shuffle, seed=seed, say=say)
    result = {"half_life_h": half_life_h, "replay": replay, "holdout": holdout, "epochs": epochs, "batch": batch,
              "seed": seed, **summary(rows)}
    if as_json:
        print(json.dumps(result, indent=2))
    else:
        print(f"half-life {half_life_h:g} h, replay {replay}: held-out {holdout:g} of the runs")
        for line in summary_lines(result):
            print(line)
    return 0
