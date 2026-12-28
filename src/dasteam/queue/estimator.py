# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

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
import heapq
import sys
import time
from typing import Any, Mapping, NamedTuple

from ..config import DasteamConfig, QueueConfig
from ..machine_names import MachineNames
from . import workload_model
from .build_estimates import clamped_s, finite, is_build
from .calibration import Calibrator
from .eventlog import QueueOutcomeLog
from .manifest import normalize_cmd_tokens
from .predictor import ModelPredictor, Predictor, PredictorSwitch, default_estimate, weights_path
from .rundata import NeighbourTracker
from .scheduler import CandidateShard, History, HistoryPart, PlanEstimate, default_plan_estimate
from .outcomes import OutcomeRecorder
from .speed import FACTOR_MAX


# The most kept rolls one tick makes again (`Estimator._plan_estimator`): about 40 ms of them.
REFRESH_ROLLS = 100


class _Kept(NamedTuple):
    """A waiting shard's model estimate on a machine, as the memo keeps it: the roll `raw` with what
    it was made from (the weights' `stamp` and the default's estimate `default`) and its place in
    the order of all rolls (`made`); `est` is that roll read against the history of `version` with
    `margins`. `stale`: the default's estimate has moved since the roll."""

    stamp: Any
    default: Any
    made: int
    raw: Any
    version: Any
    margins: Any
    est: PlanEstimate
    stale: bool
    # What `est` rests on beside `version` (`History.rests_on`) in the history it was read from
    # (`Estimator._histories`); None when that may be more: then it stands only with `margins`.
    rests: tuple[int, float] | None = None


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
        # The plan's estimates of waiting shards by (job, shard, attempt, machine or the default's
        # source): kept from tick to tick while the shard waits in that attempt, one per key; the
        # default's with the version of the history it was made from, the model's as `_Kept`.
        self._memo: dict[tuple[Any, ...], Any] = {}
        self._rolled = 0  # rolls made so far: `_Kept.made`
        self._roll_failed: str | None = None
        self._plan: Any = None  # this tick's estimator (`prepare`)
        self._history = History()  # and its history
        self._histories = 0  # how many histories it had: one is moved forward in place, or built anew
        # No run lasts longer than the ceiling on the slowest machine, so no estimate does.
        self._most_s = qcfg.max_shard_s * FACTOR_MAX
        # The estimates cut to it since the last `take_clamped`, one per attempt of a shard (`_clamped`).
        self._clamped: set[tuple[str, str, int]] = set()
        self._clamps: list[dict[str, Any]] = []
        self._attempts: dict[tuple[str, str], int] = {}
        self._refresh: set[tuple[Any, ...]] = set()  # this tick's refresh of the memo, less the rolls made

    def observe(self, rec: dict[str, Any]) -> None:
        """A start or an outcome from the event log, for the neighbours of later rolls and records."""
        self.neighbours.observe(rec)

    def retain(self, running_keys: set[tuple[str, str]]) -> None:
        """Forget the neighbours that no longer run."""
        self.neighbours.retain(running_keys)

    def prepare(self, history: History, now: float, attempts: dict[tuple[str, str], int],
                stats: dict[str, Any]) -> None:
        """This tick's estimator, on one source (`PredictorSwitch.plan_predictor`); `stats` gets
        the source and counts the rolls and their milliseconds, the memo's hits, and of these the
        estimates read again (`reread`)."""
        predictor, est_src = self.switch.plan_predictor(history, now)
        stats.update({"src": est_src, "rolls": 0, "memo_hits": 0, "reread": 0, "ms": 0.0})
        self._histories += history is not self._history
        self._plan = self._plan_estimator(predictor, est_src, history, attempts, stats)
        self._history, self._attempts = history, attempts
        self._clamped = {k for k in self._clamped if attempts.get(k[:2]) == k[2]}

    def estimate(self, cand: CandidateShard, worker: str | None) -> PlanEstimate:
        """The estimate `plan()` admits `cand` on `worker` with: the predictor's; for a build, with
        the seconds and cores of its runs that found its outputs there, or that had to build
        (`PlanEstimate.of_build`). Never longer than a run may last (`_most_s`)."""
        est: PlanEstimate = self._plan(cand, worker)
        if not est.expected_s <= self._most_s:  # also one that is not a number
            key = (cand.job_id, cand.shard_id, self._attempts.get((cand.job_id, cand.shard_id), 1))
            if key not in self._clamped:
                self._clamped.add(key)
                self._clamps.append({"job": cand.job_id, "shard": cand.shard_id, "worker": worker, "src": est.src,
                                     "expected_s": finite(est.expected_s), "limit_s": self._most_s})
            est = dataclasses.replace(est, expected_s=clamped_s(est.expected_s, self._most_s))
        return est.of_build(self._history, cand.spec, worker) if is_build(cand.spec) else est

    def roll_left(self, left: Mapping[tuple[str, str], CandidateShard]) -> None:
        """Make the rolls due this tick of the shards the plan left where they were
        (`PlanResult.left`), whose estimates it did not ask: so every kept roll is made again in its
        turn, however few shards a plan places anew."""
        for job_id, sid, _, machine in list(self._refresh):
            if (cand := left.get((job_id, sid))) is not None:
                self._plan(cand, machine)

    def take_clamped(self) -> list[dict[str, Any]]:
        """The estimates cut to the longest a run may last since the last call, for the log."""
        out, self._clamps = self._clamps, []
        return out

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
        under the shard, its attempt and the machine, and read against the history again when the
        version of what it is made from changes (`History.shard_inputs_version`).

        A shard new to the plan (or in a new attempt) is rolled at once. A kept roll is made again
        when the weights are new or runs have moved its input, the default's estimate, but at most
        `REFRESH_ROLLS` a tick, the oldest first: the trainer replaces the weights every few seconds
        and a run ends as often, and each would else roll every waiting shard again in one tick.
        Until its turn a shard plans on its last roll, of weights at most waiting rolls /
        `REFRESH_ROLLS` ticks old. What bounds its memory does not wait: the floors, spreads and
        private sizes of the history are read anew with every new run (`Predictor.from_roll`).

        The default is the same on every worker. The model rolls beside
        the shards running on the worker in the tick of the roll; the calibrator's margins are
        applied after the memo (a change of them recalibrates the kept roll, without a new
        roll), and only where they count: they move in about every second tick, and an estimate whose
        reservation comes from the history rests on its version and the runs held alone (`_Kept.rests`).
        A roll that raises gives that shard the default's estimate (`default (error)`),
        said once. What a shard's estimates take from the history is the same on every machine and is
        read once per shard and tick (`defaults`, `parts`): a run that ends has the estimates of most
        waiting shards read anew, each on every machine. It is not kept for the next tick: the
        version leaves out the runs of other families, which a command without runs is estimated from.
        `stats` counts the rolls and the milliseconds they took, the memo's hits, and of these the rolls
        read against the history again since a run was recorded or scored (`reread`).
        Running shards are not estimated: their remaining time is the one their start estimate
        gives (`RunningShardView.remaining_s`). Work per (shard, worker) asked: one history
        version and one dictionary lookup; a roll only for a new shard or a refresh. Per tick also
        one pass over the kept estimates."""
        neighbours: dict[str, list[tuple[str, ...]]] = {}
        stamp = self.switch.weights_stamp
        by_model = isinstance(pred, ModelPredictor)
        # Keep the estimates of the shards that still wait, in their attempt; no roll outlives a
        # tick planned on the default.
        memo = self._memo = {k: v for k, v in self._memo.items()
                             if attempts.get((k[0], k[1])) == k[2] and (by_model or not isinstance(v, _Kept))}
        old = [(v.made, k) for k, v in memo.items() if isinstance(v, _Kept) and (v.stale or v.stamp != stamp)]
        refresh = self._refresh = {k for _, k in heapq.nsmallest(REFRESH_ROLLS, old, key=lambda x: x[0])}

        def default_of(cand: CandidateShard, why: str) -> PlanEstimate:
            key = (cand.job_id, cand.shard_id, attempts.get((cand.job_id, cand.shard_id), 1), ("default", why))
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

        # By shard, this tick's: the default's estimate, an input of its rolls, and what each roll is
        # read against (`from_roll`).
        defaults: dict[tuple[str, str], tuple[float, ...]] = {}
        parts: dict[tuple[str, str], HistoryPart] = {}
        rests: dict[tuple[str, str], tuple[int, float] | None] = {}
        made_of = self._histories

        def read(raw: Any, cand: CandidateShard, shard: tuple[str, str], part: HistoryPart) -> dict[str, Any]:
            """The estimate of a roll read against the history now, and what it rests on, which is the
            same on every machine. The spec of an instance row may change while the shard waits."""
            est = pred.from_roll(raw, cand.spec, part)
            if shard not in rests:
                oldest = None if cand.spec.get("instance_of") else history.rests_on(cand.spec)
                rests[shard] = None if oldest is None else (made_of, oldest)
            return {"est": est, "margins": margins, "rests": rests[shard]}

        def stands(key: tuple[Any, ...], got: _Kept) -> bool:
            """Whether the kept estimate, of this version, is what reading its roll again would give:
            also with new margins, which it then has, as if it had been read."""
            if got.margins == margins:
                return True
            if got.rests is None or got.rests[0] != made_of or not history.holds_from(got.rests[1]):
                return False
            memo[key] = got._replace(margins=margins)
            return True

        def estimate(cand: CandidateShard, worker: str | None) -> PlanEstimate:
            machine = str(worker)
            spec = cand.spec
            shard = (cand.job_id, cand.shard_id)
            key = (*shard, attempts.get(shard, 1), machine)
            try:
                version = history.shard_inputs_version(spec)
                got = memo.get(key)
                again = got is None or key in refresh
                if got is not None and not again and got.version == version and stands(key, got):
                    stats["memo_hits"] += 1
                    return got.est
                if got is not None and got.version == version and not got.stale:
                    d = got.default
                elif (d := defaults.get(shard)) is None:
                    d = defaults[shard] = default_estimate(history, spec)
                if (part := parts.get(shard)) is None:
                    part = parts[shard] = HistoryPart.of(history, spec)
                if got is not None and not again:
                    stats["memo_hits"] += 1
                    stats["reread"] += 1
                    memo[key] = got = got._replace(version=version, stale=got.default != d, **read(got.raw, cand, shard, part))
                    return got.est
                if machine not in neighbours:
                    neighbours[machine] = self.neighbours.running(machine, ("", ""))
                t0 = time.perf_counter()
                try:
                    raw = pred.roll(spec, model_tokens(spec), machine, neighbours[machine], d)
                finally:
                    stats["rolls"] += 1
                    stats["ms"] += (time.perf_counter() - t0) * 1000.0
                refresh.discard(key)
                self._rolled += 1
                memo[key] = got = _Kept(stamp, d, self._rolled, raw, version, stale=False, **read(raw, cand, shard, part))
                return got.est
            except Exception as e:  # never fail a tick over a prediction
                if str(e) != self._roll_failed:
                    print(f"queue {self.queue_name}: model estimate failed, the default applies: {e!r}",
                          file=sys.stderr, flush=True)
                self._roll_failed = str(e)
                return default_of(cand, "default (error)")

        return estimate
