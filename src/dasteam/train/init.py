# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`queue train-init`: the first training of a queue's model on its history.

Builds the run records from the event and series logs (archive, previous and current files)
read-only, in memory, by the code the rebuild uses (`rundata.records_from_logs`; never into the
run-data file, which belongs to the dispatcher), takes `epochs` passes over them in shuffled
batches, and writes a new weights file (the trainer is its one writer: atomic replace) and the
trainer's status file (`queue.train_status`: the runs used, by machine, and their window). The
loss over time goes to stderr and to the trainer's log (`eventlog.QueueTrainLog`). `queue train-serve`
then resumes from the weights and follows the runs that finish from then on.

Fading: each run's loss is weighted by 2^(-age / `half_life_h`), its age measured from the
newest run's start in the series log (`records_from_logs` gives it before the first record), so
the weights do not depend on when train-init runs; a half-life of 0 weighs every run 1. The
loss logged over time is the runs' unweighted mean.

Runs used: finished (`done`, `failed`), with a series, not excluded by the queue's
`train_exclude`, with the default's estimate its `start` event recorded (an input of the model),
and started at or after the first record of the event log read: a run that
started before it has neighbours the log does not show and would be learned as if it ran alone.
`include_unmatched` lets those runs pass the bound, with no neighbours; without a start event
they have no default's estimate either, so they are counted under it and not learned from. (The series lines also carry each
run's start, end and worker, so the older runs' neighbours could be rebuilt from overlapping
intervals; not done here.)

Memory, from the construction: the shuffle buffer (`shuffle` records, each at most 240 slots of
memory and CPU and at most `NEIGHBOURS_MAX` neighbours, whose token tuples it shares with the
neighbour tracker), the rebuild's state (the tracker's retained runs and a map of the series
lines without token lists), the model (about 20,000 parameters, with gradients and Adam's two
moments four times that) and one batch's graph (`batch` runs x at most 240 slots x the network's
activations: 42 inputs, 2 x 48 hidden, 8 outputs). Threads: the queue's `train_threads`; niceness: its low class's.
"""

from __future__ import annotations

import math
import random
import sys
import time
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from ..config import QueueConfig, exclusion_text
from ..machine_names import MachineNames
from ..queue.eventlog import QueueTrainLog
from ..queue.model_weights import FORMAT_VERSION, OUTPUTS, Dims, WeightsInvalid, replace_weights, with_limits
from ..queue.predictor import weights_path
from ..queue.runrecord import RunRecord
from ..queue.rundata import first_t, log_files, records_from_logs
from ..queue.train_status import TrainStatus, status_path
from .model import TRAINED_STATUSES, Exclusion, Trainer, decay_weight, run_limits
from .serve import TrainerLock, TrainerRunning, limit_resources, lock_path

EPOCHS = 3
BATCH = 32
SHUFFLE = 4096
LOG_EVERY = 100  # batches between loss lines


@dataclass
class Counts:
    """Runs of the logs by machine: used, and not used by reason."""

    used: Counter[str] = field(default_factory=Counter)
    unmatched: Counter[str] = field(default_factory=Counter)  # started before the event log
    excluded: Counter[str] = field(default_factory=Counter)  # by train_exclude
    unfinished: Counter[str] = field(default_factory=Counter)  # cancelled, or without a series
    no_default: Counter[str] = field(default_factory=Counter)  # its start event recorded no default estimate
    key_tokens: int = 0  # runs of the logs without a full token list (key_exact's eight tokens)
    first_start: float | None = None  # the earliest and latest start of a run used
    last_start: float | None = None
    loss: float | None = None  # the mean loss of the last pass's last stretch (its last loss line)

    def summary(self) -> str:
        machines = sorted(set(self.used) | set(self.unmatched) | set(self.excluded) | set(self.unfinished)
                          | set(self.no_default))
        parts = [f"{m}: {self.used[m]} used, {self.unmatched[m]} before the event log, {self.excluded[m]} excluded, "
                 f"{self.unfinished[m]} cancelled or without series, {self.no_default[m]} without the default's "
                 f"estimate" for m in machines]
        return "; ".join(parts) + f"; {self.key_tokens} runs of the logs with key_exact's eight tokens only"

    def as_dict(self) -> dict[str, object]:
        return {"used": dict(self.used), "unmatched": dict(self.unmatched), "excluded": dict(self.excluded),
                "unfinished": dict(self.unfinished), "no_default": dict(self.no_default), "key_tokens": self.key_tokens}


def selected(records: Iterator[RunRecord], trainer: Trainer | Exclusion, covered_from: float | None,
             include_unmatched: bool, counts: Counts | None) -> Iterator[RunRecord]:
    """The runs the first pass learns from (see the module docstring; `trainer` or the queue's
    `Exclusion` says which are excluded), counted into `counts`."""
    for rec in records:
        if trainer.excluded(rec):
            reason = "excluded"
        elif rec.status not in TRAINED_STATUSES or not rec.mem_gib or not rec.cpu_cores:
            reason = "unfinished"
        elif not include_unmatched and (covered_from is None or rec.start < covered_from):
            reason = "unmatched"
        elif rec.default is None:
            reason = "no_default"
        else:
            reason = "used"
        if counts is not None:
            getattr(counts, reason)[rec.machine] += 1
            if reason == "used":
                counts.first_start = rec.start if counts.first_start is None else min(counts.first_start, rec.start)
                counts.last_start = rec.start if counts.last_start is None else max(counts.last_start, rec.start)
        if reason == "used":
            yield rec


def shuffled(records: Iterator[RunRecord], size: int, rng: random.Random) -> Iterator[RunRecord]:
    """`records` in an order shuffled within a buffer of `size` (bounded memory)."""
    buf: list[RunRecord] = []
    for rec in records:
        buf.append(rec)
        if len(buf) >= size:
            i = rng.randrange(len(buf))
            buf[i], buf[-1] = buf[-1], buf[i]
            yield buf.pop()
    rng.shuffle(buf)
    yield from buf


def train_init(trainer: Trainer, records: Callable[[dict[str, float]], Iterator[RunRecord]],
               covered_from: float | None, log: QueueTrainLog, *, epochs: int = EPOCHS, batch: int = BATCH,
               shuffle: int = SHUFFLE, half_life_h: float = 0.0, include_unmatched: bool = False, seed: int = 0,
               log_every: int = LOG_EVERY, clock: Callable[[], float] = time.time,
               say: Callable[[str], None] = lambda _l: None) -> Counts:
    """`epochs` passes over the runs `records()` gives (called once per pass, with a stats dict
    it fills; with a `half_life_h` it must put `newest_start` there before its first record, as
    `records_from_logs` does), in shuffled batches, each run's loss weighted by `decay_weight`;
    a loss line every `log_every` batches and at each pass's end. Returns the first pass's
    counts; the caller saves the weights."""
    counts = Counts()
    log.line(clock(), phase="init", event="start", epochs=epochs, batch=batch, shuffle=shuffle,
             half_life_h=half_life_h, covered_from=covered_from, include_unmatched=include_unmatched)
    for epoch in range(1, epochs + 1):
        stats: dict[str, float] = {}
        first = epoch == 1
        runs = shuffled(selected(records(stats), trainer, covered_from, include_unmatched, counts if first else None),
                        shuffle, random.Random(seed + epoch))
        n_runs = n_batches = 0
        acc = acc_runs = 0.0
        pending: list[RunRecord] = []

        def flush() -> None:
            nonlocal acc, acc_runs, n_batches
            weights = None
            if half_life_h > 0.0:
                if "newest_start" not in stats:
                    raise ValueError("train-init: the runs' source gives no newest_start to measure ages from")
                newest = stats["newest_start"]
                weights = [decay_weight(newest - r.start, half_life_h) for r in pending]
            loss = trainer.step_batch(pending, weights)
            if loss is not None:
                acc += loss * len(pending)
                acc_runs += len(pending)
            n_batches += 1
            pending.clear()

        def line() -> None:
            nonlocal acc, acc_runs
            if acc_runs:
                rec = log.line(clock(), phase="init", epoch=epoch, runs=n_runs, steps=trainer.steps,
                               loss=round(acc / acc_runs, 5))
                counts.loss = rec["loss"]
                say(f"epoch {epoch} runs {n_runs} steps {trainer.steps} loss {rec['loss']}")
            acc = acc_runs = 0.0

        for rec in runs:
            pending.append(rec)
            n_runs += 1
            if len(pending) >= batch:
                flush()
                if n_batches % log_every == 0:
                    line()
        if pending:
            flush()
        line()
        if first:
            counts.key_tokens = int(stats.get("key_tokens", 0))
    log.line(clock(), phase="init", event="end", steps=trainer.steps, **counts.as_dict())
    return counts


def status_of(counts: Counts, trainer: Trainer, now: float, half_life_h: float = 0.0) -> TrainStatus:
    """The trainer's status (`queue.train_status`) of weights a first pass wrote at `now`: the
    runs it used and left out, by machine, their window, its steps and last loss, and its
    half-life (None without fading)."""
    st = TrainStatus(born=now, runs=sum(counts.used.values()), by_machine=dict(counts.used),
                     excluded=dict(counts.excluded), exclude=dict(trainer.exclude), first_start=counts.first_start,
                     last_start=counts.last_start, half_life_h=half_life_h or None)
    st.saved(trainer.steps, now, counts.loss)
    if counts.loss is not None:
        st.add_loss(now, counts.loss, st.runs)
    return st


def run_train_init(home: Path, logs_dir: Path, queue_name: str, names: MachineNames, qcfg: QueueConfig, *,
                   epochs: int = EPOCHS, batch: int = BATCH, shuffle: int = SHUFFLE, lr: float = 1e-3,
                   include_unmatched: bool = False, seed: int = 0) -> int:
    """`queue train-init`: under the queue's trainer lock (refused while `train-serve` runs),
    train afresh on the logs (their machines read through the machine names `names`) and write
    the weights file."""
    if min(epochs, batch, shuffle) < 1:
        print("queue: train-init: --epochs, --batch and --shuffle must be at least 1", file=sys.stderr)
        return 64
    say = lambda line: print(f"queue {queue_name}: train-init: {line}", file=sys.stderr, flush=True)  # noqa: E731
    try:
        with TrainerLock(lock_path(home, queue_name)):
            limit_resources(qcfg)
            archive = logs_dir / "archive"
            events = log_files(logs_dir / f"queue-{queue_name}.jsonl", archive)
            series = log_files(logs_dir / f"queue-{queue_name}-series.jsonl", archive)
            covered_from = first_t(events)
            wpath = weights_path(home, queue_name)
            trainer = Trainer(wpath, Dims(per_machine=qcfg.predictor_per_machine), exclude=qcfg.train_exclude,
                              lr=lr, seed=seed)
            say(f"{len(events)} event and {len(series)} series log files; event log from "
                f"{time.strftime('%Y-%m-%d %H:%M:%S %Z', time.localtime(covered_from)) if covered_from else 'nowhere'}"
                + (f"; excluding {exclusion_text(qcfg.train_exclude)}" if qcfg.train_exclude else "")
                + (f"; half-life {qcfg.train_half_life_h:g} h" if qcfg.train_half_life_h > 0 else "; no fading"))

            def records(stats: dict[str, float]) -> Iterator[RunRecord]:
                return records_from_logs(events, series, names, queue_name, stats)

            counts = train_init(trainer, records, covered_from, QueueTrainLog(logs_dir, queue_name), epochs=epochs,
                                batch=batch, shuffle=shuffle, half_life_h=qcfg.train_half_life_h,
                                include_unmatched=include_unmatched, seed=seed, say=say)
            if not trainer.steps:
                say(f"no run to learn from ({counts.summary()}); weights not written")
                return 1
            now = time.time()
            trainer.save(now)
            status_of(counts, trainer, now, qcfg.train_half_life_h).write(status_path(home, queue_name), now)
            say(f"{counts.summary()}")
            say(f"weights {wpath}: {trainer.steps} steps")
    except TrainerRunning as e:
        print(f"queue: {e}", file=sys.stderr)
        return 1
    return 0


def run_train_range(home: Path, logs_dir: Path, queue_name: str, names: MachineNames, qcfg: QueueConfig) -> int:
    """`queue train-range`: give the queue's weights the trained range of the runs `train-init` would
    learn from in its logs (`selected`, as `train-init` reads them), without training: the file is
    rewritten as a version 9 file whose parameters, machine names, step count and time are byte for
    byte those it had (`with_limits`), and whose limits are the largest `log1p` target of each output
    over those runs (`run_limits`). For weights of version 8, which has no range and whose trainer
    would keep it unbounded for ever, and to take the range anew. Under the queue's trainer lock
    (refused while `train-serve` runs); reads the logs read-only. Prints the limits and what they are
    in each quantity's units."""
    say = lambda line: print(f"queue {queue_name}: train-range: {line}", file=sys.stderr, flush=True)  # noqa: E731
    wpath = weights_path(home, queue_name)
    try:
        with TrainerLock(lock_path(home, queue_name)):
            limit_resources(qcfg)
            if not wpath.exists():
                print(f"queue: train-range: no weights at {wpath}: nothing to give a range", file=sys.stderr)
                return 1
            try:
                archive = logs_dir / "archive"
                events = log_files(logs_dir / f"queue-{queue_name}.jsonl", archive)
                series = log_files(logs_dir / f"queue-{queue_name}-series.jsonl", archive)
                covered_from = first_t(events)
                counts = Counts()
                limits = [0.0] * OUTPUTS
                for rec in selected(records_from_logs(events, series, names, queue_name), Exclusion(qcfg.train_exclude),
                                    covered_from, False, counts):
                    got = run_limits(rec)
                    if got is not None:
                        limits = [max(a, b) for a, b in zip(limits, got)]
                if not sum(counts.used.values()):
                    print(f"queue: train-range: no run to take a range from ({counts.summary()}); weights not changed",
                          file=sys.stderr)
                    return 1
                replace_weights(wpath, with_limits(wpath, limits))
            except (WeightsInvalid, ValueError) as e:
                print(f"queue: train-range: weights {wpath}: {e}; not changed", file=sys.stderr)
                return 1
            say(f"{counts.summary()}")
            say(f"weights {wpath}: version {FORMAT_VERSION} with the range of {sum(counts.used.values())} runs: "
                + ", ".join(f"{name} {math.expm1(limits[i]):.4g}" for i, name in
                            ((0, "memory GiB"), (2, "cores"), (4, "remaining s"), (6, "peak GiB"))))
    except TrainerRunning as e:
        print(f"queue: {e}", file=sys.stderr)
        return 1
    return 0
