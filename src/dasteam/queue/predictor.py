# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The predictor: what a set of shards will need on a machine over the next minutes.

A queue's `predictor` setting picks the implementation: `default` answers from the measured
history exactly as the scheduler estimates today (`History`), `model` from the learned model's
weights file (`model_weights`), with the default applying while there are no valid weights;
the model's high estimates calibrated by the margins of the queue's one `Calibrator`
(`calibration.py`), the same the outcome log applies, except the high peak: with either predictor the
reservation of a shard's peak is its command's spread on its typical peak
(`History.mem_reservation_gib`, `mem_spread.py`), the calibrated high peak only while the history has
no spread. `plan()` plans with the predictor's `plan_estimate` (`PlanEstimate`),
per shard and worker; `PredictorSwitch.plan_predictor` gives the one a tick plans on.

Stdlib only: the core never imports the trainer or PyTorch.
"""

from __future__ import annotations

import dataclasses
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol, Sequence

from ..config import QueueConfig
from .calibration import Calibrator, calibrated
from .model_weights import ModelWeights, WeightsInvalid, input_size
from .workload_model import model_profile
from .scheduler import (History, HistoryPart, PlanEstimate, default_plan_estimate, expected_remaining_s,
                        model_plan_estimate)


@dataclass(frozen=True)
class ShardQuery:
    """One shard of the set asked about: its manifest `spec` (`key_exact`, `key_family`,
    `expected_s`, `cores`, and optionally `mem_gib`, `profile`, `timeout_s`, its workload tag), its
    model tokens (`workload_model.shard_tokens`), and how long it has run (0 for one not started)."""

    spec: Mapping[str, Any]
    tokens: tuple[str, ...] = ()
    elapsed_s: float = 0.0


@dataclass(frozen=True)
class ShardNeed:
    """What one shard is expected to need over the next interval: memory (GiB) and CPU (cores)
    at a typical and a high level, and the time it runs still (s), typical and late; and the peak
    memory (GiB) it reaches over the rest of its run, typical and high: what admission plans with."""

    mem_gib: float
    mem_hi_gib: float
    cores: float
    cores_hi: float
    remaining_s: float
    remaining_hi_s: float
    peak_gib: float
    peak_hi_gib: float


class Predictor(Protocol):
    name: str

    def need(self, shards: Sequence[ShardQuery], machine: str) -> list[ShardNeed]:
        """What each of `shards`, running together on `machine`, will need over the next
        minutes; one answer per shard, in order."""
        ...

    def plan_estimate(self, spec: Mapping[str, Any], tokens: Sequence[str], machine: str,
                      neighbours: Sequence[Sequence[str]], now: float) -> PlanEstimate:
        """What the scheduler plans a shard of `spec` (model `tokens`) with when it would start
        on `machine` beside `neighbours` (the token lists of the shards running there)."""
        ...


def default_estimate(history: History, spec: Mapping[str, Any]) -> tuple[float, float, float, float]:
    """The default predictor's estimate for a shard from `history` (the runs finished so far):
    its typical and high peak memory (GiB), its mean cores and its expected seconds, rounded as
    the dispatcher's `start` event records them (`typical_gib`, `bound_gib`, `need_cores`,
    `expected_s`; `runrecord.DEFAULT_FIELDS`), which the scheduler computes by the same calls.
    The model takes it as an input (`model_weights.default_inputs`): at a shard's start in the
    dispatcher from this, in training from the start event of each run."""
    typical, bound, _ = history.shard_mem_profile_gib(dict(spec))
    exp_s, cores = history.shard_estimate(dict(spec))
    return (round(typical, 2), round(max(bound, typical), 2), round(cores, 2), round(exp_s, 1))


class DefaultPredictor:
    """Today's estimates from the measured history, the numbers admission plans with: memory
    at the level a run holds (its measured mean, else its typical peak) up to its reservation,
    its mean cores, its expected remaining time, and as its peak its typical peak and its
    reservation. Machine and neighbours do not enter."""

    name = "default"

    def __init__(self, history: History) -> None:
        self.history = history

    def need(self, shards: Sequence[ShardQuery], machine: str) -> list[ShardNeed]:
        return [self.shard_need(q) for q in shards]

    def plan_estimate(self, spec: Mapping[str, Any], tokens: Sequence[str], machine: str,
                      neighbours: Sequence[Sequence[str]], now: float) -> PlanEstimate:
        """The History lookups the scheduler has always planned with; machine and neighbours do
        not enter."""
        return default_plan_estimate(self.history, dict(spec))

    def shard_need(self, q: ShardQuery) -> ShardNeed:
        spec = q.spec
        typical, bound, _ = self.history.shard_mem_profile_gib(dict(spec))
        mean = self.history.mem_mean_gib(self.history.memory_key(spec), spec["key_family"])
        hi = max(bound, typical)
        level = min(mean, hi) if mean is not None else typical
        exp_s, cores = self.history.shard_estimate(dict(spec))
        rem = expected_remaining_s(max(0.0, q.elapsed_s), exp_s, spec.get("timeout_s"))
        return ShardNeed(mem_gib=level, mem_hi_gib=hi, cores=cores, cores_hi=cores,
                         remaining_s=rem, remaining_hi_s=rem, peak_gib=typical, peak_hi_gib=hi)


class ModelPredictor:
    """The learned model's answer (`ModelWeights.predict`): each shard with the others of the
    set as its neighbours, the vector of its declared profile, if any
    (`workload_model.model_profile`; none otherwise: a shard is known by its model tokens alone,
    never by its history key), the default's estimate for it from `history` (`default_estimate`)
    and the size of its named inputs its spec carries from its submit (`inputs_size`;
    `model_weights.input_size`); its high estimates of the peak, the CPU and the remaining time
    moved by `calibrator`'s margins at `now` (`calibration.calibrated`), the
    margins the outcome log applies at that time (none before the calibrator has enough runs).

    Work beyond the forward pass, per call: the margins (cached by the calibrator, recomputed
    only when its window changed), then per shard three `log1p` and three `expm1`."""

    name = "model"

    def __init__(self, weights: ModelWeights, history: History, calibrator: Calibrator, now: float) -> None:
        self.weights = weights
        self.history = history
        self.calibrator = calibrator
        self.now = now

    def need(self, shards: Sequence[ShardQuery], machine: str) -> list[ShardNeed]:
        rows = self.weights.predict(
            [(q.tokens, model_profile(q.spec), q.elapsed_s, default_estimate(self.history, q.spec),
              input_size(q.spec.get("inputs_size"))) for q in shards], machine)
        margins = self.calibrator.margins(self.now)
        out = []
        for q, r in zip(shards, rows):
            need = ShardNeed(*calibrated(r, margins))
            if self.history.cfg.memory_predictor == "history":
                spec = dict(q.spec)
                typical, bound, _ = self.history.shard_mem_profile_gib(spec)
                mean = self.history.mem_mean_gib(self.history.memory_key(spec), spec["key_family"])
                out.append(dataclasses.replace(need, mem_gib=mean if mean is not None else typical,
                                               mem_hi_gib=bound, peak_gib=typical, peak_hi_gib=bound))
            else:
                reserved = self.history.shard_reservation_gib(dict(q.spec), max(0.25, need.peak_gib))
                out.append(need if reserved is None else dataclasses.replace(need, peak_hi_gib=reserved))
        return out

    def roll(self, spec: Mapping[str, Any], tokens: Sequence[str], machine: str,
             neighbours: Sequence[Sequence[str]], default: Sequence[float] | None = None) -> tuple[float, ...]:
        """The model's raw roll for a shard starting on `machine` beside `neighbours`
        (`ModelWeights.roll`, with the default's estimate `default`, else from the history, and
        the spec's input size among its inputs): what the calibrator is fitted on and the outcome
        log scores."""
        return self.weights.roll(tokens, model_profile(spec), neighbours, machine,
                                 default_estimate(self.history, spec) if default is None else default,
                                 input_size(spec.get("inputs_size")))

    def from_roll(self, raw: Sequence[float], spec: Mapping[str, Any], part: HistoryPart | None = None) -> PlanEstimate:
        """The plan estimate from a raw roll: calibrated by the margins at `now`, the reservation
        from the command's spread in the history (`model_plan_estimate`, which takes `part`). An output
        of the raw roll above the range the model was fitted to (`ModelWeights.answered`) is no
        answer: its figure is the history's."""
        return model_plan_estimate(calibrated(raw, self.calibrator.margins(self.now)), raw, dict(spec), self.history, part,
                                   self.weights.answered(raw))

    def plan_estimate(self, spec: Mapping[str, Any], tokens: Sequence[str], machine: str,
                      neighbours: Sequence[Sequence[str]], now: float) -> PlanEstimate:
        return self.from_roll(self.roll(spec, tokens, machine, neighbours), spec)


@dataclass
class PredictorSwitch:
    """A queue's `predictor` setting, held for as long as its holder runs: gives the predictor
    in force for a tick's history. With `model` the weights file is mapped once per version of
    it (one `stat` per call to see a new one); without valid weights (absent, stale, bad
    checksum, unknown format version, trained per machine for a machine-generic queue or the
    other way round) the default applies, and each change of that reason is logged (`log`) once.
    `calibrator` is the queue's one calibrator (`calibration.py`): the model predictor applies its
    margins and the outcome log (`outcomes.OutcomeRecorder`) both applies them and adds the runs it scores;
    given the outcome log as its source it reads its window back from it at its first use."""

    cfg: QueueConfig
    weights_path: Path
    log: Callable[[str], None]
    calibrator: Calibrator = field(default_factory=Calibrator)
    _reason: str | None = field(default=None, init=False)
    _stamp: tuple[int, int, int] | None = field(default=None, init=False)
    _weights: ModelWeights | None = field(default=None, init=False)
    _invalid: str | None = field(default=None, init=False)  # why the file of `_stamp` is unusable
    _outcome_reason: str | None = field(default="", init=False)
    _plan_reason: str | None = field(default=None, init=False)  # why a valid model does not plan (uncalibrated)

    def predictor(self, history: History, now: float) -> Predictor:
        if self.cfg.predictor != "model":
            return DefaultPredictor(history)
        weights, reason = self._current(now)
        if weights is None:
            self._note(reason)
            return DefaultPredictor(history)
        self._note(None)
        return ModelPredictor(weights, history, self.calibrator, now)

    def _cal_reason(self, now: float) -> str | None:
        """Why the calibrator does not yet give margins at `now`; None once calibrated."""
        if self.calibrator.margins(now) is not None:
            return None
        return f"uncalibrated: {self.calibrator.count(now)} of {self.calibrator.min_runs} runs"

    def plan_predictor(self, history: History, now: float) -> tuple[Predictor, str]:
        """The predictor a tick plans on and its source as the tick event records it (`est.src`):
        the model with valid weights and a calibrated high estimate (`model`); else the default,
        `default` when the setting is `default`, `default (<why>)` otherwise (no valid weights, or
        a calibrator with fewer runs in its window than it needs: an uncalibrated high estimate is
        not the 90% one the reservation is designed around)."""
        pred = self.predictor(history, now)
        if not isinstance(pred, ModelPredictor):
            return pred, ("default" if self.cfg.predictor != "model" else f"default ({self._reason})")
        why = self._cal_reason(now)
        if why is not None:
            if why != self._plan_reason:
                self.log(f"queue {self.cfg.name}: predictor model: the scheduler plans on the default ({why})")
            self._plan_reason = why
            return DefaultPredictor(history), f"default ({why})"
        if self._plan_reason is not None:
            self.log(f"queue {self.cfg.name}: predictor model: the scheduler plans on the model")
        self._plan_reason = None
        return pred, "model"

    @property
    def weights_stamp(self) -> tuple[int, int, int] | None:
        """The version of the weights file in use (inode, mtime, size), None without one."""
        return self._stamp

    def outcome_weights(self, now: float) -> ModelWeights | None:
        """The valid weights for the predictions of the outcome log (`outcomes.py`), whatever predictor is in force;
        None without them, each change of the reason logged once."""
        weights, reason = self._current(now)
        why = None if weights is not None else reason
        if why != self._outcome_reason:
            self._outcome_reason = why
            self.log(f"queue {self.cfg.name}: model predictions " + ("logged" if why is None else f"not logged ({why})"))
        return weights

    def info(self, now: float) -> dict[str, Any]:
        """The predictor in force and its weights, as plain data (the dispatcher's last tick):
        `predictor` (`default`, or `model` when valid weights are calibrated and planning), `setting`,
        `memory_predictor`, `per_machine`, and the weights' `steps`, `written_at` and
        `weights_per_machine`, or `reason` (also set when valid weights are not yet calibrated
        under `setting = model`)."""
        weights, reason = self._current(now)
        cal_reason = self._cal_reason(now) if self.cfg.predictor == "model" and weights is not None else None
        planning = self.cfg.predictor == "model" and weights is not None and cal_reason is None
        out: dict[str, Any] = {"setting": self.cfg.predictor, "memory_predictor": self.cfg.memory_predictor,
                               "per_machine": self.cfg.predictor_per_machine,
                               "predictor": "model" if planning else "default"}
        if weights is None:
            out["reason"] = reason
        else:
            out.update(steps=weights.steps, written_at=weights.written_at, weights_per_machine=weights.dims.per_machine)
            if cal_reason is not None:
                out["reason"] = cal_reason
        return out

    def status(self, now: float) -> str:
        """One line: the predictor in force and, for `model`, whether it plans now, its weights,
        or why the default applies."""
        if self.cfg.predictor != "model":
            return "default"
        weights, reason = self._current(now)
        if weights is None:
            return f"model: default applies ({reason})"
        d = weights.dims
        desc = (f"model: weights v{weights.version} {_kind(d.per_machine)}, {d.buckets}x{d.embed} tokens, hidden {d.hidden}, "
                f"{d.param_count} parameters, {weights.steps} steps, written {max(0.0, now - weights.written_at):.0f}s ago")
        cal_reason = self._cal_reason(now)
        if cal_reason is not None:
            return f"{desc}; default applies ({cal_reason})"
        if self.cfg.memory_predictor == "history":
            return f"{desc}; planning (history memory)"
        return f"{desc}; planning"

    def close(self) -> None:
        self._stamp = None
        if self._weights is not None:
            self._weights.close()
            self._weights = None

    def _current(self, now: float) -> tuple[ModelWeights | None, str]:
        try:
            st = os.stat(self.weights_path)
        except FileNotFoundError:
            self.close()
            self._stamp = None
            return None, f"weights absent: {self.weights_path}"
        except OSError as e:
            return None, f"weights unreadable: {e}"
        stamp = (st.st_ino, st.st_mtime_ns, st.st_size)
        if stamp != self._stamp:
            self.close()
            self._stamp, self._invalid = stamp, None
            try:
                self._weights = ModelWeights(self.weights_path)
            except WeightsInvalid as e:
                self._invalid = str(e)
            except OSError as e:
                self._stamp, self._invalid = None, f"unreadable: {e}"
        if self._weights is None:
            return None, f"weights invalid: {self._invalid}"
        if self._weights.dims.per_machine != self.cfg.predictor_per_machine:
            return None, (f"weights invalid: trained {_kind(self._weights.dims.per_machine)}, "
                          f"the queue predicts {_kind(self.cfg.predictor_per_machine)}")
        age = now - self._weights.written_at
        if age > self.cfg.predictor_max_age_s:
            return None, f"weights stale: written more than {self.cfg.predictor_max_age_s:.0f}s ago"
        return self._weights, ""

    def _note(self, reason: str | None) -> None:
        if reason == self._reason:
            return
        self._reason = reason
        if reason is None:
            self.log(f"queue {self.cfg.name}: predictor model: weights valid, model applies")
        else:
            self.log(f"queue {self.cfg.name}: predictor model: default applies ({reason})")


def _kind(per_machine: bool) -> str:
    return "per machine" if per_machine else "machine-generic"


def weights_path(home: Path, queue_name: str) -> Path:
    """The queue's weights file, in the state directory (the trainer its one writer)."""
    return Path(home) / f"queue-{queue_name}-weights.bin"


def train_lock_path(home: Path, queue_name: str) -> Path:
    """The lock that keeps one trainer per queue (`queue train-serve`, `queue train-init`), in the
    state directory; it names its holder (`platform.singleton`), so `dasteam status` sees it."""
    return Path(home) / f"queue-{queue_name}-train.lock"

