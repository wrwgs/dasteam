"""The estimates the dispatcher plans and starts shards with (`Estimator`).

Two predictors, the default and the learned model, the model behind its `PredictorSwitch` and
beside its `OutcomeRecorder`, and the neighbour tracker its rolls read. One model decides for
every shard, tagged or not: memory, CPU and remaining time, each shard known by its model
tokens (`workload_model.shard_tokens`). The default's estimate the model takes as input and the
`start` event records is the default's own, on the shard's memory key (`History.memory_key`),
computed once (`default_event`). The dispatcher's tick asks four things of it: `prepare` (this
tick's estimator), `estimate` (a shard on a worker, for `plan()`), `on_start` (the `start`
event's estimate fields and the predictions logged with the outcome) and `on_end` (log it).
"""

from __future__ import annotations

import dataclasses
import sys
import time
from typing import Any

from ..config import DasteamConfig, QueueConfig
from ..machine_names import MachineNames
from . import workload_model
from .calibration import Calibrator
from .eventlog import QueueOutcomeLog
from .manifest import normalize_cmd_tokens
from .predictor import ModelPredictor, Predictor, PredictorSwitch, default_estimate, weights_path
from .rundata import NeighbourTracker
from .scheduler import CandidateShard, History, PlanEstimate, default_plan_estimate
from .outcomes import OutcomeRecorder


def model_tokens(spec: dict[str, Any]) -> list[str]:
    """A shard's model tokens from its spec (`workload_model.shard_tokens`)."""
    return workload_model.shard_tokens(spec, normalize_cmd_tokens(spec["cmd"]))


class Estimator:
    def __init__(self, config: DasteamConfig, qcfg: QueueConfig, queue_name: str, names: MachineNames) -> None:
        self.config = config
        self.qcfg = qcfg
        self.queue_name = queue_name
        # The runs on each machine, from the event log as it is written, for the neighbours of
        # each run record and roll, each run's machine read through the store's machine names.
        self.neighbours = NeighbourTracker(names, queue_name)
        # The model's and the default's predictions, logged with each outcome (`outcomes.py`).
        # One calibrator for the plan and the log: the log adds the runs it scores, both apply
        # its margins.
        outcome_log = QueueOutcomeLog(config.logs_dir, queue_name)
        self.switch = PredictorSwitch(qcfg, weights_path(config.home, queue_name),
                                      lambda line: print(line, file=sys.stderr, flush=True),
                                      Calibrator(source=outcome_log.path))
        self.outcomes = OutcomeRecorder(self.switch, outcome_log)
        # The plan's estimates of waiting shards by (weights version, job, shard, attempt, machine or
        # the default's source): kept from tick to tick while the shard waits in that attempt, each
        # with the version of the history it was made from (`_plan_estimator`), one per key; the
        # model's with its raw roll, the default's estimate rolled from and the margins applied.
        self._memo: dict[tuple[Any, ...], Any] = {}
        self._roll_failed: str | None = None
        self._plan: Any = None  # this tick's estimator (`prepare`)

    def observe(self, rec: dict[str, Any]) -> None:
        """A start or an outcome from the event log, for the neighbours of later rolls and records."""
        self.neighbours.observe(rec)

    def retain(self, running_keys: set[tuple[str, str]]) -> None:
        """Forget the neighbours that no longer run."""
        self.neighbours.retain(running_keys)

    def prepare(self, history: History, now: float, attempts: dict[tuple[str, str], int],
                stats: dict[str, Any]) -> None:
        """This tick's estimator, on one source (`PredictorSwitch.plan_predictor`); `stats` gets
        the source and counts the rolls, the memo's hits and their milliseconds."""
        predictor, est_src = self.switch.plan_predictor(history, now)
        stats.update({"src": est_src, "rolls": 0, "memo_hits": 0, "ms": 0.0})
        self._plan = self._plan_estimator(predictor, est_src, history, attempts, stats)

    def estimate(self, cand: CandidateShard, worker: str | None) -> PlanEstimate:
        """The estimate `plan()` admits `cand` on `worker` with."""
        return self._plan(cand, worker)

    def on_start(self, history: History, cand: CandidateShard, key: tuple[str, str],
                 now: float) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        """The predictions for a start, logged with its outcome, and the `start` event's default
        fields. They are made before the start event, which records them; the model's roll the
        shard was planned with is taken (no second roll)."""
        machine = str(cand.worker)
        raw = cand.est.raw if cand.est is not None else None
        predicted = self.outcomes.predict(machine, cand.spec, model_tokens(cand.spec),
                                          self.neighbours.running(machine, key), history, now, raw=raw)
        return predicted, self.default_event(history, cand.spec)

    def started(self, key: tuple[str, str], attempt: int, machine: str, predicted: dict[str, Any] | None) -> None:
        """Hold the predictions of a start the dispatcher made, to log with its outcome (`on_end`)."""
        if predicted is not None:
            self.outcomes.hold(key, attempt, machine, predicted)

    def on_end(self, key: tuple[str, str], attempt: int, **result: Any) -> None:
        self.outcomes.end(key, attempt, **result)

    def close(self) -> None:
        """Close the weights file."""
        self.switch.close()

    @staticmethod
    def default_event(history: History, spec: dict[str, Any]) -> dict[str, Any]:
        """The `start` event's fields of the default's estimate for `spec`, whatever the scheduler
        planned with: the model's training input (`RunRecord.default`, `predictor.default_estimate`)."""
        typical, bound, cores, exp_s = default_estimate(history, spec)
        return {"need_cores": cores, "typical_gib": typical, "bound_gib": bound, "expected_s": exp_s,
                "mean_gib": history.mem_mean_gib(history.memory_key(spec), spec["key_family"])}

    def _plan_estimator(self, pred: Predictor, src: str, history: History, attempts: dict[tuple[str, str], int],
                        stats: dict[str, Any]) -> Any:
        """The estimate of a shard not started yet on a worker for `plan()` this tick, from `pred`
        (source `src`), made once per shard and worker while the shard waits (`_memo`): kept
        under the shard, its attempt, the machine and the weights' version, and made again when
        the version of the history it is made from changes (`History.shard_inputs_version`), so
        that a tick estimates only the shards new to it (or in a new attempt, or whose command or
        family has new runs) and all after new weights. New runs roll the model again only when
        they change its input, the default's estimate; else the kept roll is read against the
        new history. The default is the same on every worker. The model rolls beside
        the shards running on the worker in the tick of the roll; the calibrator's margins are
        applied after the memo (a change of them recalibrates the kept roll, without a new
        roll). A roll that raises gives that shard the default's estimate (`default (error)`),
        said once. `stats` counts the rolls, the memo's hits and the milliseconds the rolls took.
        Running shards are not estimated: their remaining time is the one their start estimate
        gives (`RunningShardView.remaining_s`). Work per (shard, worker) asked: one history
        version and one dictionary lookup; a roll only on a miss."""
        neighbours: dict[str, list[tuple[str, ...]]] = {}
        stamp = self.switch.weights_stamp
        # Keep the estimates of the shards that still wait, in their attempt, under these weights.
        memo = self._memo = {k: v for k, v in self._memo.items()
                             if k[0] == stamp and attempts.get((k[1], k[2])) == k[3]}

        def default_of(cand: CandidateShard, why: str) -> PlanEstimate:
            key = (stamp, cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), ("default", why))
            version = history.shard_inputs_version(cand.spec)
            got = memo.get(key)
            if got is None or got[0] != version:
                est = default_plan_estimate(history, cand.spec)
                if why != "default":
                    est = dataclasses.replace(est, src=why)
                got = memo[key] = (version, est)
            return got[1]

        if not isinstance(pred, ModelPredictor):
            return lambda cand, worker: default_of(cand, src)
        margins = pred.calibrator.margins(pred.now)

        def estimate(cand: CandidateShard, worker: str | None) -> PlanEstimate:
            machine = str(worker)
            spec = cand.spec
            key = (stamp, cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), machine)
            try:
                version = history.shard_inputs_version(spec)
                got = memo.get(key)
                if got is not None and got[0] == version and got[1] == margins:
                    stats["memo_hits"] += 1
                    return got[4]
                d = got[2] if got is not None and got[0] == version else default_estimate(history, spec)
                if got is not None and got[2] == d:
                    stats["memo_hits"] += 1
                    raw = got[3]
                else:
                    if machine not in neighbours:
                        neighbours[machine] = self.neighbours.running(machine, ("", ""))
                    t0 = time.perf_counter()
                    try:
                        raw = pred.roll(spec, model_tokens(spec), machine, neighbours[machine], d)
                    finally:
                        stats["rolls"] += 1
                        stats["ms"] += (time.perf_counter() - t0) * 1000.0
                est = pred.from_roll(raw, spec)
                memo[key] = (version, margins, d, raw, est)
                return est
            except Exception as e:  # never fail a tick over a prediction
                if str(e) != self._roll_failed:
                    print(f"queue {self.queue_name}: model estimate failed, the default applies: {e!r}",
                          file=sys.stderr, flush=True)
                self._roll_failed = str(e)
                return default_of(cand, "default (error)")

        return estimate
