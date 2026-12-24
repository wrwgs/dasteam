# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`queue train-serve`: one trainer per queue, stepping as runs finish and writing the weights
(and, with them, the trainer's status file: `queue.train_status`).

With the queue's `train_replay` = k > 0 each step takes the runs finished since the last poll
(at most `ONLINE_BATCH` a step) plus k older stored runs, a replay sample drawn from the run-data
file without replacement with probability by the fading weight 2^(-age / `train_half_life_h`)
(uniform for a half-life of 0), so rare commands keep being learned and the distant past does
not dominate. With k = 0 it takes one step per finished run, as before.

Work of the replay, from the construction, per step: a draw over the replay pool (`ReplayPool`:
one entry per stored run the trainer learns from, at most the store's shards x ring = 2,048 x 16
= 32,768) of one weight and one Gumbel key per entry, a heap over them and k pops (O(N + k log
N), N <= 32,768); k slot reads from the mapped store, each one slot of at most 8 KiB
decompressed and decoded; then the forward and backward pass over k more runs (each at most
240 slots). The pool takes a tuple of three numbers per entry (a few MB at most); it is filled
by the follower's reads, which already decode every stored run once at start and each new run
once.
"""

from __future__ import annotations

import heapq
import math
import os
import random
import signal
import sys
import time
from pathlib import Path
from typing import IO, Any, Callable, Iterable

import torch

from ..config import QueueConfig, exclusion_text
from ..machine_names import MachineNames
from ..queue.eventlog import QueueTrainLog
from ..platform import singleton
from ..queue.predictor import train_lock_path, weights_path
from ..queue.runrecord import RunRecord
from ..queue.runstore import RunStoreReader, runs_path
from ..queue.train_status import TrainStatus, read_status, recover_from_train_log, status_path
from .model import Trainer

ONLINE_BATCH = 32  # new runs at most in one online step with replay


class TrainerRunning(Exception):
    """Another trainer holds the queue's lock."""


def lock_path(home: Path, queue_name: str) -> Path:
    """The lock that keeps one trainer per queue, in the state directory."""
    return train_lock_path(home, queue_name)


class TrainerLock:
    """Held for as long as the trainer runs (`platform.singleton`: a `flock` released by the
    kernel when its process ends, naming its host and pid); a second trainer for the same queue
    gets `TrainerRunning`."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._fh: IO[str] | None = None

    def __enter__(self) -> "TrainerLock":
        try:
            self._fh = singleton.acquire(self.path)
        except singleton.AlreadyRunning as e:
            where = f" (pid {e.holder.get('pid')} on {e.holder.get('host')})" if e.holder else ""
            raise TrainerRunning(f"another trainer holds {self.path}{where}") from None
        return self

    def __exit__(self, *exc: Any) -> None:
        singleton.release(self._fh)
        self._fh = None


def limit_resources(qcfg: QueueConfig) -> None:
    """Run the trainer with the queue's `train_threads` PyTorch threads, at the niceness of its
    low class."""
    torch.set_num_threads(max(1, int(qcfg.train_threads)))
    target = int(qcfg.nice_by_prio.get("low", 19))
    current = os.nice(0)
    if target > current:
        os.nice(target - current)


def serve(trainer: Trainer, poll: Callable[[], Iterable[RunRecord]], *, interval_s: float = 10.0,
          stop: Callable[[], bool] = lambda: False, clock: Callable[[], float] = time.time,
          sleep: Callable[[float], None] = time.sleep, log: QueueTrainLog | None = None,
          replay: Callable[[], list[RunRecord]] | None = None, status: TrainStatus | None = None,
          status_file: Path | None = None) -> None:
    """Until `stop()`: learn from the runs `poll()` returns (the runs finished since its last
    call) and, when any step was taken, write the weights once (and a loss line to `log`, and
    `status` to `status_file`); then wait `interval_s`. Without `replay`, a step on each run;
    with it, a step on each batch of at most `ONLINE_BATCH` of the runs the trainer learns from
    together with the runs `replay()` draws for it (the line's loss is then the steps' mean over
    both). `status` counts the new runs learned (with the loss of their step) and those
    `train_exclude` left out, not the replayed ones."""
    while not stop():
        now = clock()
        runs = list(poll())
        losses: list[float] = []
        learned = replayed = 0
        if status is not None:
            for rec in runs:
                if trainer.excluded(rec):
                    status.left_out(rec.machine)
        if replay is None:
            for rec in runs:
                loss = trainer.step(rec)
                if loss is not None:
                    losses.append(loss)
                    if status is not None:
                        status.learned(rec.machine, rec.start, loss, now)
            learned = len(losses)
        else:
            new = [rec for rec in runs if trainer.trains_on(rec)]
            for i in range(0, len(new), ONLINE_BATCH):
                chunk = new[i:i + ONLINE_BATCH]
                sample = replay()
                loss = trainer.step_batch(chunk + sample)
                if loss is not None:
                    losses.append(loss)
                    learned += len(chunk)
                    replayed += len(sample)
                    if status is not None:
                        for rec in chunk:
                            status.learned(rec.machine, rec.start, loss, now)
        if losses:
            now = clock()
            trainer.save(now)
            mean = sum(losses) / len(losses)
            if log is not None:
                extra = {"replayed": replayed} if replay is not None else {}
                log.line(now, phase="online", runs=learned, steps=trainer.steps, loss=round(mean, 5), **extra)
            if status is not None and status_file is not None:
                status.saved(trainer.steps, now, mean)
                status.write(status_file, now)
        if stop():
            break
        sleep(interval_s)


def resumed_status(trainer: Trainer, path: Path, logs_dir: Path, qcfg: QueueConfig, names: MachineNames) -> TrainStatus:
    """The status of the weights the trainer starts with: afresh, an empty one (born at its first
    save); resumed, the status file when its steps do not exceed the weights', else what the
    trainer's log holds (`recover_from_train_log`, through the machine names `names`), else an
    empty one of unknown birth; the
    queue's `train_exclude` and `train_half_life_h` as now configured."""
    st: TrainStatus | None = None
    if trainer.steps > 0:
        d = read_status(path)
        if d is not None and int(d.get("steps") or 0) <= trainer.steps:
            st = TrainStatus.from_dict(d)
        else:
            st = recover_from_train_log(logs_dir, qcfg.name, trainer.steps, names)
        if st is None:
            st = TrainStatus(recovered="none: weights trained before the status file", steps=trainer.steps)
    st = st or TrainStatus()
    st.exclude = dict(trainer.exclude)
    st.half_life_h = float(qcfg.train_half_life_h) if qcfg.train_half_life_h else None
    return st


def weighted_sample(entries: list[tuple[float, Any]], k: int, rng: random.Random,
                    valid: Callable[[Any], bool] = lambda _x: True) -> list[Any]:
    """Up to `k` items of `entries` (pairs of log weight and item) drawn without replacement, each
    draw with probability proportional to the weight among those left (the Gumbel top-k: the k
    largest of log weight + Gumbel noise); an item `valid` refuses is skipped (as if absent)."""
    if k <= 0 or not entries:
        return []
    heap = []
    for i, (logw, item) in enumerate(entries):
        u = rng.random() or 5e-324  # in (0, 1)
        heap.append((math.log(-math.log(u)) - logw, i, item))  # minus (log weight + Gumbel noise)
    heapq.heapify(heap)
    out: list[Any] = []
    while heap and len(out) < k:
        _, _, item = heapq.heappop(heap)
        if valid(item):
            out.append(item)
    return out


class ReplayPool:
    """The stored runs a replay sample is drawn from: those the trainer learns from, by where
    the store holds them (shard entry, ring position), with their write sequence and start. A
    new run stored in a slot replaces the slot's entry; a draw skips (and forgets) an entry whose
    slot no longer holds its run."""

    def __init__(self, accept: Callable[[RunRecord], bool], half_life_h: float, rng: random.Random) -> None:
        self.accept = accept
        self.half_life_s = max(0.0, half_life_h) * 3600.0
        self.rng = rng
        self._entries: dict[tuple[int, int], tuple[int, float]] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def clear(self) -> None:
        self._entries.clear()

    def add(self, seq: int, idx: int, pos: int, rec: RunRecord) -> None:
        if self.accept(rec):
            self._entries[(idx, pos)] = (seq, rec.start)
        else:
            self._entries.pop((idx, pos), None)

    def draw(self, k: int, upto_seq: int, fetch: Callable[[int, int, int], RunRecord | None]) -> list[RunRecord]:
        """`k` runs written at or before `upto_seq`, without replacement, each with probability
        by its weight 2^(-(newest start - start) / half-life) (uniform for a half-life of 0);
        `fetch(entry, pos, seq)` reads a run from the store, None when its slot was reused."""
        cands = [(loc, seq, start) for loc, (seq, start) in self._entries.items() if seq <= upto_seq]
        if not cands:
            return []
        newest = max(start for _, _, start in cands)
        scale = math.log(2.0) / self.half_life_s if self.half_life_s > 0 else 0.0
        got: dict[tuple[int, int], RunRecord] = {}

        def valid(c: tuple[tuple[int, int], int, float]) -> bool:
            rec = fetch(c[0][0], c[0][1], c[1])
            if rec is None:
                self._entries.pop(c[0], None)
                return False
            got[c[0]] = rec
            return True

        chosen = weighted_sample([(scale * (c[2] - newest), c) for c in cands], k, self.rng, valid)
        return [got[c[0]] for c in chosen]


class StoreFollower:
    """Called, the runs the dispatcher wrote to the queue's run store since the last call (the
    first call: all stored runs after `since_seq`). A store not created yet gives none; a rebuilt
    store (`replaced`) is reopened and followed from its start. With a `pool`, every run it reads
    goes to the pool, and `sample(k)` draws a replay sample from the runs stored before the last
    call's."""

    def __init__(self, path: Path, since_seq: int = 0, pool: ReplayPool | None = None) -> None:
        self.path = Path(path)
        self.seq = since_seq
        self.pool = pool
        self._before = since_seq  # `seq` before the last call: the replay draws from runs up to it
        self._reader: RunStoreReader | None = None

    def last_seq(self) -> int:
        """The sequence number of the newest stored run (0 without a store)."""
        return max((seq for seq, _, _, _ in self._located(0)), default=0)

    def skip_to_end(self) -> int:
        """Follow from the newest stored run on (the runs stored so far go to the pool only, read
        one shard's ring at a time); its sequence number."""
        self.seq = self._before = max((seq for seq, _, _, _ in self._located(0)), default=0)
        return self.seq

    def __call__(self) -> list[RunRecord]:
        before = self.seq
        rows = sorted(self._located(self.seq), key=lambda row: row[0])
        self._before = min(before, self.seq)  # a reopened store starts again from 0
        if rows:
            self.seq = rows[-1][0]
        return [rec for _, _, _, rec in rows]

    def sample(self, k: int) -> list[RunRecord]:
        """A replay sample of `k` stored runs from before the last call's (none without a pool)."""
        if self.pool is None or self._reader is None:
            return []
        reader = self._reader
        return self.pool.draw(k, self._before, reader.record_at)

    def _located(self, since: int) -> Iterable[tuple[int, int, int, RunRecord]]:
        if self._reader is not None and self._reader.replaced():
            self.close()
            self.seq = since = 0
            if self.pool is not None:
                self.pool.clear()
        if self._reader is None:
            try:
                self._reader = RunStoreReader(self.path)
            except FileNotFoundError:
                return
        for row in self._reader.located(since):
            if self.pool is not None:
                self.pool.add(*row)
            yield row

    def close(self) -> None:
        if self._reader is not None:
            self._reader.close()
            self._reader = None


def run_train_serve(home: Path, logs_dir: Path, qcfg: QueueConfig, names: MachineNames, *,
                    interval_s: float = 10.0) -> int:
    """`queue train-serve`: under the queue's lock, train on the runs as they finish and write the
    weights file. A trainer starting afresh learns from every stored run first; one resuming
    from its weights follows the runs that finish from now on. Stops on SIGTERM or SIGINT."""
    queue_name = qcfg.name
    try:
        with TrainerLock(lock_path(home, queue_name)):
            limit_resources(qcfg)
            wpath = weights_path(home, queue_name)
            trainer = Trainer(wpath, per_machine=qcfg.predictor_per_machine, exclude=qcfg.train_exclude)
            pool = None
            if qcfg.train_replay > 0:
                pool = ReplayPool(lambda r: trainer.trains_on(r) and bool(r.mem_gib) and bool(r.cpu_cores),
                                  qcfg.train_half_life_h, random.Random())
            follower = StoreFollower(runs_path(home, queue_name), pool=pool)
            if trainer.steps > 0:
                follower.skip_to_end()
            stopping: list[int] = []
            for sig in (signal.SIGTERM, signal.SIGINT):
                signal.signal(sig, lambda signum, _frame: stopping.append(signum))
            excluded = f"; excluding {exclusion_text(trainer.exclude)}" if trainer.exclude else ""
            replay = (f"; replay {qcfg.train_replay} runs a step, half-life "
                      + (f"{qcfg.train_half_life_h:g} h" if qcfg.train_half_life_h > 0 else "none")
                      if pool is not None else "; no replay")
            print(f"queue {queue_name}: trainer: {trainer.resume_note}; weights {wpath}{excluded}{replay}",
                  file=sys.stderr)
            spath = status_path(home, queue_name)
            status = resumed_status(trainer, spath, logs_dir, qcfg, names)
            if trainer.switched:  # the predictor refuses the machine-generic file from now on
                trainer.save(time.time())
            try:
                serve(trainer, follower, interval_s=interval_s, stop=lambda: bool(stopping),
                      log=QueueTrainLog(logs_dir, queue_name),
                      replay=(lambda: follower.sample(qcfg.train_replay)) if pool is not None else None,
                      status=status, status_file=spath)
            finally:
                follower.close()
    except TrainerRunning as e:
        print(f"queue: {e}", file=sys.stderr)
        return 1
    return 0
