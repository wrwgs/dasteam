"""The estimates the dispatcher plans and starts shards with (`Estimator`).

Three predictors (the default, the learned model and the workload model, `workload_model.py`),
each model behind its `PredictorSwitch` and beside its `ShadowRecorder`, and the neighbour
trackers their rolls read. The dispatcher's
tick asks four things of them: `prepare` (this tick's estimators), `estimate` (a shard on a
worker, for `plan()`), `on_start` (the `start` event's estimate fields and shadow predictions)
and `on_end` (score an outcome). Every failure of the workload model is noted once
(`note_failure`) and never fails a tick.
"""

from __future__ import annotations

import dataclasses
import sys
import time
from typing import Any

from ..config import DasteamConfig, QueueConfig
from . import workload_model
from .calibration import Calibrator
from .eventlog import QueueShadowLog
from .manifest import normalize_cmd_tokens
from .predictor import ModelPredictor, Predictor, PredictorSwitch, default_estimate, weights_path
from .rundata import NeighbourTracker
from .scheduler import CandidateShard, History, PlanEstimate, default_plan_estimate
from .shadow import ShadowRecorder


def model_tokens(spec: dict[str, Any]) -> list[str]:
    """A shard's model tokens from its spec (`workload_model.shard_tokens`)."""
    return workload_model.shard_tokens(spec, normalize_cmd_tokens(spec["cmd"]))


class Estimator:
    def __init__(self, config: DasteamConfig, qcfg: QueueConfig, queue_name: str) -> None:
        self.config = config
        self.qcfg = qcfg
        self.queue_name = queue_name
        # The runs on each machine, from the event log as it is written, for the neighbours of
        # each run record and roll; the workload model's tracker exists while it does.
        self.neighbours = NeighbourTracker(config.machine.name)
        self._failures: set[str] = set()
        # The model's predictions beside the default's, logged with each outcome (`shadow.py`).
        # One calibrator for both: the shadow adds the runs it scores, both apply its margins.
        shadow_log = QueueShadowLog(config.logs_dir, queue_name)
        self.switch = PredictorSwitch(qcfg, weights_path(config.home, queue_name),
                                      lambda line: print(line, file=sys.stderr, flush=True),
                                      Calibrator(source=shadow_log.path))
        self.shadow = ShadowRecorder(qcfg, self.switch, shadow_log)
        self.workload_switch: PredictorSwitch | None = None
        self.workload_shadow: ShadowRecorder | None = None
        if qcfg.workload_identity:
            self.init_workload()
        # The plan's estimates of waiting shards by (weights version, job, shard, attempt, machine or
        # the default's source, history version): kept from tick to tick while the shard waits in
        # that attempt (`_plan_estimator`); the model's with its raw roll and the margins applied.
        self._memo: dict[tuple[Any, ...], Any] = {}
        self._workload_memo: dict[tuple[Any, ...], Any] = {}
        # The workload model's prediction for the start `on_start` was last asked about, held by `started`.
        self._workload_prediction: tuple[tuple[str, str], dict[str, Any]] | None = None
        self._roll_failed: str | None = None
        # This tick's estimators (`prepare`).
        self._legacy: Any = None
        self._workload: Any = None
        self._history: History | None = None

    def observe(self, rec: dict[str, Any]) -> None:
        """A start or an outcome from the event log, for the neighbours of later rolls and records."""
        self.neighbours.observe(rec)

    def retain(self, running_keys: set[tuple[str, str]]) -> None:
        """Forget the neighbours that no longer run."""
        self.neighbours.retain(running_keys)

    def prepare(self, history: History, now: float, attempts: dict[tuple[str, str], int],
                stats: dict[str, Any]) -> None:
        """This tick's estimators, on one source each (`PredictorSwitch.plan_predictor`); `stats`
        gets the source and counts the rolls, the memo's hits and their milliseconds."""
        predictor, est_src = self.switch.plan_predictor(history, now)
        stats.update({"src": est_src, "rolls": 0, "memo_hits": 0, "ms": 0.0})
        self._history = history
        self._legacy = self._plan_estimator(predictor, est_src, history, attempts, stats)
        self._workload = None
        if self.qcfg.workload_identity and self.workload_switch is not None:
            try:
                model, source = self.workload_switch.plan_predictor(history, now)
                self._workload = self._plan_estimator(model, source, history, attempts, stats, workload=True)
            except Exception as exc:
                self.note_failure("prepare estimate", exc)

    def estimate(self, cand: CandidateShard, worker: str | None) -> PlanEstimate:
        """The estimate `plan()` admits `cand` on `worker` with: the workload model's memory for a
        tagged shard, with the legacy predictor's cores and time; else the legacy predictor's."""
        assert self._history is not None
        legacy = self._legacy(cand, worker)
        if self._workload is None or self._history.memory_key(cand.spec) == cand.spec["key_exact"]:
            return legacy
        try:
            workload = self._workload(cand, worker)
            return dataclasses.replace(workload, cores=legacy.cores, expected_s=legacy.expected_s,
                                       src=f"{workload_model.NAMESPACE} {workload.src}")
        except Exception as exc:
            self.note_failure("estimate for admission", exc)
            return legacy

    def on_start(self, history: History, cand: CandidateShard, key: tuple[str, str],
                 now: float) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        """The shadow's predictions for a start and the `start` event's default fields. The shadow
        predicts before the start event, which records its predictions; the model's roll the shard
        was planned with is its own (no second roll)."""
        machine = str(cand.worker)
        tagged = history.memory_key(cand.spec) != cand.spec["key_exact"]
        legacy_spec = {**cand.spec, "key_workload": None} if tagged else cand.spec
        raw = cand.est.raw if cand.est is not None else None
        shadow = self.shadow.predict(machine, cand.spec, model_tokens(cand.spec),
                                     self.neighbours.running(machine, key), history, now,
                                     raw=None if tagged else raw, default_spec=legacy_spec)
        default = self.default_event(history, legacy_spec)
        self._workload_prediction = None
        if self.workload_shadow is not None and tagged:
            try:
                planned = self._workload(cand, cand.worker) if self._workload is not None else None
                prediction = self.workload_shadow.predict(
                    machine, cand.spec, model_tokens(cand.spec), self.neighbours.running(machine, key), history, now,
                    raw=planned.raw if planned is not None else None, default_spec=workload_model.default_spec(cand.spec))
                if prediction is not None:
                    self._workload_prediction = (key, prediction)
            except Exception as exc:
                self.note_failure("collect shadow prediction", exc)
        return shadow, default

    def started(self, key: tuple[str, str], attempt: int, machine: str, shadow: dict[str, Any] | None,
                default: dict[str, Any]) -> None:
        """Hold the predictions of a start the dispatcher made, to score at its end (`on_end`)."""
        if shadow is not None:
            self.shadow.hold(key, attempt, machine, shadow)
        got, self._workload_prediction = self._workload_prediction, None
        if self.workload_shadow is not None and got is not None and got[0] == key:
            try:
                self.workload_shadow.hold(key, attempt, machine, got[1])
            except Exception as exc:
                self.note_failure("retain prediction", exc)

    def close(self) -> None:
        """Close the weights files."""
        self.switch.close()
        if self.workload_switch is not None:
            try:
                self.workload_switch.close()
            except Exception as exc:
                self.note_failure("close weights", exc)

    def init_workload(self) -> None:
        try:
            workload_log = QueueShadowLog(self.config.logs_dir / workload_model.NAMESPACE, self.queue_name)
            self.workload_switch = PredictorSwitch(
                self.qcfg, weights_path(self.config.home / workload_model.NAMESPACE, self.queue_name),
                lambda line: print(f"{workload_model.NAMESPACE}: {line}", file=sys.stderr, flush=True),
                Calibrator(source=workload_log.path),
            )
            self.workload_shadow = ShadowRecorder(self.qcfg, self.workload_switch, workload_log)
        except Exception as exc:
            self.workload_switch = None
            self.workload_shadow = None
            self.note_failure("initialize", exc)

    def on_end(self, key: tuple[str, str], attempt: int, **result: Any) -> None:
        self.shadow.end(key, attempt, **result)
        if self.workload_shadow is not None:
            try:
                self.workload_shadow.end(key, attempt, **result)
            except Exception as exc:
                self.note_failure("score outcome", exc)

    def note_failure(self, operation: str, exc: Exception) -> None:
        if operation in self._failures:
            return
        self._failures.add(operation)
        try:
            print(f"queue {self.queue_name}: workload model could not {operation} ({type(exc).__name__})",
                  file=sys.stderr, flush=True)
        except (OSError, ValueError):
            pass

    @staticmethod
    def default_event(history: History, spec: dict[str, Any]) -> dict[str, Any]:
        """The `start` event's fields of the default's estimate for `spec`, whatever the scheduler
        planned with: the model's training input (`RunRecord.default`, `predictor.default_estimate`)."""
        typical, bound, cores, exp_s = default_estimate(history, spec)
        return {"need_cores": cores, "typical_gib": typical, "bound_gib": bound, "expected_s": exp_s,
                "mean_gib": history.mem_mean_gib(history.memory_key(spec), spec["key_family"])}

    def _plan_estimator(self, pred: Predictor, src: str, history: History, attempts: dict[tuple[str, str], int],
                        stats: dict[str, Any], *, workload: bool = False) -> Any:
        """The estimate of a shard not started yet on a worker for `plan()` this tick, from `pred`
        (source `src`), made once per shard and worker while the shard waits (`_memo`): kept
        under the shard, its attempt, the machine, the weights' version and the version of the
        history it is made from (`History.inputs_version`), so that a tick estimates only the
        shards new to it (or in a new attempt, or whose command or family has new runs) and all
        after new weights. The default is the same on every worker. The model rolls beside the
        shards running on the worker in the tick of the roll; the calibrator's margins are applied
        after the memo (a change of them recalibrates the kept roll, without a new roll). A roll
        that raises gives that shard the default's estimate (`default (error)`), said once.
        `stats` counts the rolls, the memo's hits and the milliseconds the rolls took. Running
        shards are not estimated: their remaining time is the one their start estimate gives
        (`RunningShardView.remaining_s`). Work per (shard, worker) asked: one history version and
        one dictionary lookup; a roll only on a miss."""
        neighbours: dict[str, list[tuple[str, ...]]] = {}
        switch = self.workload_switch if workload else self.switch
        assert switch is not None
        stamp = switch.weights_stamp
        tracker = self.neighbours
        old_memo = self._workload_memo if workload else self._memo
        # Keep the estimates of the shards that still wait, in their attempt, under these weights.
        memo = {k: v for k, v in old_memo.items()
                if k[0] == stamp and attempts.get((k[1], k[2])) == k[3]}
        if workload:
            self._workload_memo = memo
        else:
            self._memo = memo

        def estimate_spec(cand: CandidateShard) -> dict[str, Any]:
            if not workload and history.memory_key(cand.spec) != cand.spec["key_exact"]:
                return {**cand.spec, "key_workload": None}
            return cand.spec

        def default_of(cand: CandidateShard, why: str) -> PlanEstimate:
            spec = estimate_spec(cand)
            key = (stamp, cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), why,
                   history.shard_inputs_version(spec))
            got = memo.get(key)
            if got is None:
                got = default_plan_estimate(history, spec)
                if why != "default":
                    got = dataclasses.replace(got, src=why)
                memo[key] = got
            return got

        if not isinstance(pred, ModelPredictor):
            return lambda cand, worker: default_of(cand, src)
        margins = pred.calibrator.margins(pred.now)

        def estimate(cand: CandidateShard, worker: str | None) -> PlanEstimate:
            machine = str(worker)
            spec = estimate_spec(cand)
            key = (stamp, cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), machine,
                   history.shard_inputs_version(spec))
            try:
                got = memo.get(key)
                if got is not None:
                    stats["memo_hits"] += 1
                    raw, at_margins, est = got
                    if at_margins != margins:
                        est = pred.from_roll(raw, spec)
                        memo[key] = (raw, margins, est)
                    return est
                if machine not in neighbours:
                    neighbours[machine] = tracker.running(machine, ("", ""))
                model_spec = workload_model.default_spec(spec) if workload else spec
                d = default_estimate(history, model_spec)
                t0 = time.perf_counter()
                try:
                    tokens = model_tokens(cand.spec)
                    raw = pred.roll(spec if workload else cand.spec, tokens, machine, neighbours[machine], d)
                finally:
                    stats["rolls"] += 1
                    stats["ms"] += (time.perf_counter() - t0) * 1000.0
                est = pred.from_roll(raw, spec)
                memo[key] = (raw, margins, est)
                return est
            except Exception as e:  # never fail a tick over a prediction
                if str(e) != self._roll_failed:
                    print(f"queue {self.queue_name}: model estimate failed, the default applies: {e!r}",
                          file=sys.stderr, flush=True)
                self._roll_failed = str(e)
                return default_of(cand, "default (error)")

        return estimate
