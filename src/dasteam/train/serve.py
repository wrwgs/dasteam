"""`queue train-serve`: one trainer per queue, stepping as runs finish and writing the weights
(and, with them, the trainer's status file: `queue.train_status`)."""

from __future__ import annotations

import os
import signal
import sys
import time
from pathlib import Path
from typing import IO, Any, Callable, Iterable

import torch

from ..config import QueueConfig, exclusion_text
from ..queue.eventlog import QueueTrainLog
from ..platform import singleton
from ..queue.predictor import train_lock_path, weights_path
from ..queue.runrecord import RunRecord
from ..queue.runstore import RunStoreReader, runs_path
from ..queue.train_status import TrainStatus, read_status, recover_from_train_log, status_path
from .model import Trainer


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
          status: TrainStatus | None = None, status_file: Path | None = None) -> None:
    """Until `stop()`: take a step on each run `poll()` returns (the runs finished since its last
    call) and, when any step was taken, write the weights once (and a loss line to `log`, and
    `status` to `status_file`); then wait `interval_s`."""
    while not stop():
        now = clock()
        losses = []
        for rec in poll():
            loss = trainer.step(rec)
            if loss is not None:
                losses.append(loss)
                if status is not None:
                    status.learned(rec.machine, rec.start, loss, now)
            elif status is not None and trainer.excluded(rec):
                status.left_out(rec.machine)
        if losses:
            now = clock()
            trainer.save(now)
            mean = sum(losses) / len(losses)
            if log is not None:
                log.line(now, phase="online", runs=len(losses), steps=trainer.steps, loss=round(mean, 5))
            if status is not None and status_file is not None:
                status.saved(trainer.steps, now, mean)
                status.write(status_file, now)
        if stop():
            break
        sleep(interval_s)


def resumed_status(trainer: Trainer, path: Path, logs_dir: Path, qcfg: QueueConfig) -> TrainStatus:
    """The status of the weights the trainer starts with: afresh, an empty one (born at its first
    save); resumed, the status file when its steps do not exceed the weights', else what the
    trainer's log holds (`recover_from_train_log`), else an empty one of unknown birth; the
    queue's `train_exclude` as now configured. (`half_life_h` stays None until the queue has a
    recency setting, dasteam task #2388, which sets it here.)"""
    st: TrainStatus | None = None
    if trainer.steps > 0:
        d = read_status(path)
        if d is not None and int(d.get("steps") or 0) <= trainer.steps:
            st = TrainStatus.from_dict(d)
        else:
            st = recover_from_train_log(logs_dir, qcfg.name, trainer.steps)
        if st is None:
            st = TrainStatus(recovered="none: weights trained before the status file", steps=trainer.steps)
    st = st or TrainStatus()
    st.exclude = dict(trainer.exclude)
    return st


class StoreFollower:
    """Called, the runs the dispatcher wrote to the queue's run store since the last call (the
    first call: all stored runs after `since_seq`). A store not created yet gives none; a rebuilt
    store (`replaced`) is reopened and followed from its start."""

    def __init__(self, path: Path, since_seq: int = 0) -> None:
        self.path = Path(path)
        self.seq = since_seq
        self._reader: RunStoreReader | None = None

    def last_seq(self) -> int:
        """The sequence number of the newest stored run (0 without a store)."""
        rows = self._records(0)
        return rows[-1][0] if rows else 0

    def __call__(self) -> list[RunRecord]:
        rows = self._records(self.seq)
        if rows:
            self.seq = rows[-1][0]
        return [rec for _, rec in rows]

    def _records(self, since: int) -> list[tuple[int, RunRecord]]:
        if self._reader is not None and self._reader.replaced():
            self.close()
            self.seq = since = 0
        if self._reader is None:
            try:
                self._reader = RunStoreReader(self.path)
            except FileNotFoundError:
                return []
        return self._reader.records(since)

    def close(self) -> None:
        if self._reader is not None:
            self._reader.close()
            self._reader = None


def run_train_serve(home: Path, logs_dir: Path, qcfg: QueueConfig, *, interval_s: float = 10.0) -> int:
    """`queue train-serve`: under the queue's lock, train on the runs as they finish and write the
    weights file. A trainer starting afresh learns from every stored run first; one resuming
    from its weights follows the runs that finish from now on. Stops on SIGTERM or SIGINT."""
    queue_name = qcfg.name
    try:
        with TrainerLock(lock_path(home, queue_name)):
            limit_resources(qcfg)
            wpath = weights_path(home, queue_name)
            trainer = Trainer(wpath, per_machine=qcfg.predictor_per_machine, exclude=qcfg.train_exclude)
            follower = StoreFollower(runs_path(home, queue_name))
            if trainer.steps > 0:
                follower.seq = follower.last_seq()
            stopping: list[int] = []
            for sig in (signal.SIGTERM, signal.SIGINT):
                signal.signal(sig, lambda signum, _frame: stopping.append(signum))
            excluded = f"; excluding {exclusion_text(trainer.exclude)}" if trainer.exclude else ""
            print(f"queue {queue_name}: trainer: {trainer.resume_note}; weights {wpath}{excluded}", file=sys.stderr)
            spath = status_path(home, queue_name)
            status = resumed_status(trainer, spath, logs_dir, qcfg)
            try:
                serve(trainer, follower, interval_s=interval_s, stop=lambda: bool(stopping),
                      log=QueueTrainLog(logs_dir, queue_name), status=status, status_file=spath)
            finally:
                follower.close()
    except TrainerRunning as e:
        print(f"queue: {e}", file=sys.stderr)
        return 1
    return 0
