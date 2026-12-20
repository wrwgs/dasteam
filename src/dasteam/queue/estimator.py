"""The estimates the dispatcher plans and starts shards with (`Estimator`).

Three predictors (the default, the learned model and the workload model, `workload_model.py`),
each model behind its `PredictorSwitch` and beside its `ShadowRecorder`, the neighbour trackers
their rolls read, and the collection window that gates new workload records. The dispatcher's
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
from . import collection_window, workload_model
from .calibration import Calibrator
from .eventlog import QueueShadowLog
from .manifest import normalize_cmd_tokens
from .predictor import ModelPredictor, Predictor, PredictorSwitch, default_estimate, weights_path
from .rundata import START_EV, NeighbourTracker
from .scheduler import CandidateShard, History, PlanEstimate, default_plan_estimate
from .shadow import ShadowRecorder


class Estimator:
    def __init__(self, config: DasteamConfig, qcfg: QueueConfig, queue_name: str) -> None:
        self.config = config
        self.qcfg = qcfg
        self.queue_name = queue_name
        # The runs on each machine, from the event log as it is written, for the neighbours of
        # each run record and roll; the workload model's tracker exists while it does.
        self.neighbours = NeighbourTracker(config.queue_local_name)
        self.workload_neighbours: NeighbourTracker | None = None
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
        self.collection_window: collection_window.CollectionWindow | None = None
        if qcfg.workload_identity:
            self.collection_window = collection_window.CollectionWindow(
                collection_window.permit_path(config.home, queue_name))
            self.init_workload()
        # The plan's estimates of waiting shards by (weights version, job, shard, attempt, machine or
        # the default's source, history version): kept from tick to tick while the shard waits in
        # that attempt (`_plan_estimator`); the model's with its raw roll and the margins applied.
        self._memo: dict[tuple[Any, ...], Any] = {}
        self._workload_memo: dict[tuple[Any, ...], Any] = {}
        self._roll_failed: str | None = None
        # This tick's estimators (`prepare`).
        self._legacy: Any = None
        self._workload: Any = None
        self._history: History | None = None

    def observe(self, rec: dict[str, Any]) -> None:
        """A start or an outcome from the event log, for the neighbours of later rolls and records."""
        self.neighbours.observe(rec)
        self._observe_workload(rec)

    def retain(self, running_keys: set[tuple[str, str]]) -> None:
        """Forget the neighbours that no longer run."""
        self.neighbours.retain(running_keys)
        if self.workload_neighbours is not None:
            try:
                self.workload_neighbours.retain(running_keys)
            except Exception as exc:
                self.note_failure("expire neighbours", exc)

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
        """The shadow's predictions for a start and the `start` event's default fields (with the
        workload model's record where it collects). The shadow predicts before the start event,
        which records its predictions; the model's roll the shard was planned with is its own (no
        second roll)."""
        machine = str(cand.worker)
        tagged = history.memory_key(cand.spec) != cand.spec["key_exact"]
        legacy_spec = {**cand.spec, "key_workload": None} if tagged else cand.spec
        raw = cand.est.raw if cand.est is not None else None
        shadow = self.shadow.predict(machine, legacy_spec, normalize_cmd_tokens(cand.spec["cmd"]),
                                     self.neighbours.running(machine, key), history, now,
                                     raw=None if tagged else raw)
        default = self.default_event(history, legacy_spec)
        if (self.workload_neighbours is not None and self.workload_shadow is not None
                and cand.spec.get("key_workload") and self.qcfg.workload_enabled(cand.spec.get("profile"))
                and self.collection_open()):
            payload = self._workload_start_payload(
                history, cand, machine, key, now, tagged, self._legacy, self._workload)
            if payload is not None:
                default["workload_model"] = payload
        return shadow, default

    def started(self, key: tuple[str, str], attempt: int, machine: str, shadow: dict[str, Any] | None,
                default: dict[str, Any]) -> None:
        """Hold the predictions of a start the dispatcher made, to score at its end (`on_end`)."""
        if shadow is not None:
            self.shadow.hold(key, attempt, machine, shadow)
        self.hold_workload(key, attempt, machine, default.get("workload_model"))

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
            self.workload_neighbours = NeighbourTracker(self.config.queue_local_name, workload=True)
            self.workload_switch = PredictorSwitch(
                self.qcfg, weights_path(self.config.home / workload_model.NAMESPACE, self.queue_name),
                lambda line: print(f"{workload_model.NAMESPACE}: {line}", file=sys.stderr, flush=True),
                Calibrator(source=workload_log.path), workload_v2=True,
            )
            self.workload_shadow = ShadowRecorder(self.qcfg, self.workload_switch, workload_log)
        except Exception as exc:
            self.workload_switch = None
            self.workload_shadow = None
            self.note_failure("initialize", exc)

    def collection_open(self) -> bool:
        window = self.collection_window
        if window is not None and window.allows_start():
            return True
        if window is not None:
            self.note_failure("collect new starts: " + (window.closed_reason or "closed"), ValueError())
        return False

    def check_collection_at_start(self, default: dict[str, Any]) -> None:
        if "workload_model" in default and not self.collection_open():
            default.pop("workload_model")

    def _observe_workload(self, rec: dict[str, Any]) -> None:
        if self.workload_neighbours is not None:
            try:
                # Workload admission may use this neighbour even when its training snapshot
                # was withheld. Use the validated manifest fields already in the start event.
                tokens = None
                if self.qcfg.workload_identity and rec.get("ev") == START_EV and rec.get("key_workload"):
                    profile = str(rec.get("key_family", "")).removeprefix("profile:")
                    if self.qcfg.workload_enabled(profile):
                        tokens = workload_model.model_tokens(rec)
                self.workload_neighbours.observe(rec, workload_tokens=tokens)
            except Exception as exc:
                self.note_failure("observe start or outcome", exc)

    def hold_workload(self, key: tuple[str, str], attempt: int, machine: str, payload: Any) -> None:
        if (self.workload_shadow is not None and isinstance(payload, dict)
                and payload.get("version") == workload_model.VERSION):
            prediction = payload.get("shadow")
            if isinstance(prediction, dict):
                try:
                    self.workload_shadow.hold(key, attempt, machine, prediction)
                except Exception as exc:
                    self.note_failure("retain prediction", exc)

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
        tracker = self.workload_neighbours if workload else self.neighbours
        assert tracker is not None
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
                        calibrated = pred.from_roll(raw, spec)
                        est = dataclasses.replace(calibrated, roll_neighbours=est.roll_neighbours) if workload else calibrated
                        memo[key] = (raw, margins, est)
                    return est
                if machine not in neighbours:
                    neighbours[machine] = tracker.running(machine, ("", ""))
                model_spec = workload_model.default_spec(spec) if workload else spec
                d = default_estimate(history, model_spec)
                t0 = time.perf_counter()
                try:
                    tokens = workload_model.identity(spec)["tokens"] if workload else normalize_cmd_tokens(spec["cmd"])
                    raw = pred.roll(spec, tokens, machine, neighbours[machine], d)
                finally:
                    stats["rolls"] += 1
                    stats["ms"] += (time.perf_counter() - t0) * 1000.0
                est = pred.from_roll(raw, spec)
                if workload:
                    est = dataclasses.replace(est, roll_neighbours=tuple(neighbours[machine]))
                memo[key] = (raw, margins, est)
                return est
            except Exception as e:  # never fail a tick over a prediction
                if str(e) != self._roll_failed:
                    print(f"queue {self.queue_name}: model estimate failed, the default applies: {e!r}",
                          file=sys.stderr, flush=True)
                self._roll_failed = str(e)
                return default_of(cand, "default (error)")

        return estimate

    def _workload_start_payload(
        self, history: History, cand: CandidateShard, machine: str, key: tuple[str, str], now: float,
        tagged: bool, legacy_estimate: Any, workload_estimate: Any,
    ) -> dict[str, Any] | None:
        """Collect canonical training and optional scoring for a selected start."""
        try:
            canonical = workload_model.default_spec(cand.spec)
            payload = {**workload_model.identity(cand.spec), **self.default_event(history, canonical),
                       "history_rows": history.exact_runs(cand.spec["key_workload"]), "machine": machine}
        except Exception as exc:
            self.note_failure("collect training inputs", exc)
            return None

        legacy = cand.start_estimate(cand.bound_gib)
        payload["legacy_est"] = legacy.to_event()
        workload_raw = None
        roll_neighbours = None
        try:
            if tagged:
                legacy = legacy_estimate(cand, cand.worker)
                payload["legacy_est"] = legacy.to_event()
            if workload_estimate is not None:
                proposed = workload_estimate(cand, cand.worker)
                payload["workload_est"] = dataclasses.replace(
                    proposed, cores=legacy.cores, expected_s=legacy.expected_s,
                ).to_event()
                workload_raw = proposed.raw
                roll_neighbours = proposed.roll_neighbours
        except Exception as exc:
            self.note_failure("compare planned reservations", exc)
        try:
            assert self.workload_neighbours is not None and self.workload_shadow is not None
            if workload_raw is None:
                roll_neighbours = tuple(self.workload_neighbours.running(machine, key))
            if roll_neighbours is not None:
                payload["neighbours"] = roll_neighbours
                prediction = self.workload_shadow.predict(
                    machine, cand.spec, payload["tokens"], roll_neighbours,
                    history, now, raw=workload_raw, default_spec=canonical,
                )
                if prediction is not None:
                    payload["shadow"] = prediction
        except Exception as exc:
            self.note_failure("collect shadow prediction", exc)
        return payload
