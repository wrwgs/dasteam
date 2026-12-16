"""Read-only reservation comparisons using bounded, dispatcher-local workload observations."""

from __future__ import annotations

from collections import OrderedDict, deque
from collections.abc import Sequence
import math
from random import Random
from time import perf_counter_ns
from typing import Any

from ..store.db import SHARD_HISTORY_WINDOW_S
from .calibration import calibrated
from .mem_spread import Fit
from .predictor import ModelPredictor, Predictor
from .scheduler import CandidateShard, History, model_plan_estimate

MAX_WORKLOADS = 512
MAX_SELECTION_KEYS = 2048
MAX_ROWS = 64
MAX_CHECKS_PER_TICK = 8
TICK_BUDGET_NS = 4_000_000


class _WorkloadHistory(History):
    """Own command rows and caches, with borrowed read-only production family/global inputs."""

    def __init__(self, production: History) -> None:
        super().__init__(cfg=production.cfg)
        self.production = production
        self.rows = production.rows
        self._by_family = production._by_family
        self._caps: dict[str, float] = {}

    def _family_spread(self, key_family: str) -> tuple[tuple[Any, ...], Fit | None]:
        return self.production._family_spread(key_family)

    def use_exact(self, key: str, rows: list[dict[str, Any]], cap: float) -> None:
        self._by_exact[key] = rows
        self._caps[key] = cap

    def mem_cap_gib(self, key_exact: str, key_family: str, override_gib: float | None = None) -> float:
        return self._caps[key_exact]


class WorkloadReservationShadow:
    """Keep only directly observed writes. Restart and eviction lose exact workload coverage."""

    def __init__(self) -> None:
        self.recent: OrderedDict[str, deque[dict[str, Any]]] = OrderedDict()
        self.first_observation: float | None = None
        self.evicted_workloads = 0
        self.overwritten_rows = 0
        self.selection_age: OrderedDict[str, int] = OrderedDict()
        self.selection_round = 0

    def observe(self, spec: dict[str, Any], now: float, row: dict[str, Any]) -> None:
        key = spec.get("key_workload")
        if not isinstance(key, str) or not History._valid_mem_row(row):
            return
        if self.first_observation is None:
            self.first_observation = now
        recent = self.recent.get(key)
        if recent is None:
            if len(self.recent) >= MAX_WORKLOADS:
                self.recent.popitem(last=False)
                self.evicted_workloads += 1
            recent = self.recent[key] = deque(maxlen=MAX_ROWS)
        self.recent.move_to_end(key)
        if len(recent) == MAX_ROWS:
            self.overwritten_rows += 1
        # The tick timestamp makes same-tick completions ineligible, just as
        # they are in the production History fetched at the top of the tick.
        recent.append({**row, "recorded_at": now})

    def tick(self, history: History, predictor: Predictor, now: float) -> WorkloadShadowTick:
        return WorkloadShadowTick(self, history, predictor, now)


class WorkloadShadowTick:
    def __init__(self, shadow: WorkloadReservationShadow, history: History, predictor: Predictor, now: float) -> None:
        self.shadow, self.history, self.predictor, self.now = shadow, history, predictor, now
        self.view: _WorkloadHistory | None = None
        self.checks = 0
        self.elapsed_ns = 0

    def compare_plan(self, starts: Sequence[CandidateShard]) -> dict[tuple[str, str], dict[str, Any]]:
        """Rotate comparison opportunities without mutating or reordering the production plan."""
        result: dict[tuple[str, str], dict[str, Any]] = {}
        eligible: list[tuple[int, str, CandidateShard]] = []
        ages = self.shadow.selection_age
        self.shadow.selection_round += 1
        offered_age = 2 * self.shadow.selection_round
        for candidate in starts:
            key = candidate.spec.get("key_workload")
            if not isinstance(key, str):
                continue
            if not isinstance(self.predictor, ModelPredictor) or candidate.est is None or candidate.est.raw is None:
                result[(candidate.job_id, candidate.shard_id)] = {"status": "model_unavailable"}
                continue
            age = ages.setdefault(key, offered_age)
            ages.move_to_end(key)
            if len(ages) > MAX_SELECTION_KEYS:
                ages.popitem(last=False)
            eligible.append((age, key, candidate))
        if not eligible:
            return result
        # Give distinct identities the first opportunities. Shuffle before the
        # stable age sort so each round breaks ties and picks representatives
        # independently of where they appeared in the production plan.
        Random(self.shadow.selection_round).shuffle(eligible)
        first: dict[str, tuple[int, str, CandidateShard]] = {}
        repeated = []
        for entry in eligible:
            key = entry[1]
            if key in first:
                repeated.append(entry)
            else:
                first[key] = entry
        ordered = sorted(first.values(), key=lambda entry: entry[0])
        ordered.extend(sorted(repeated, key=lambda entry: entry[0]))
        for _, key, candidate in ordered:
            before = self.checks
            fields = self.compare(candidate)
            if fields is not None:
                result[(candidate.job_id, candidate.shard_id)] = fields
            if self.checks > before and key in ages:
                ages[key] = offered_age + 1
        return result

    def compare(self, candidate: CandidateShard) -> dict[str, Any] | None:
        key = candidate.spec.get("key_workload")
        if not isinstance(key, str):
            return None
        estimate = candidate.est
        if not isinstance(self.predictor, ModelPredictor) or estimate is None or estimate.raw is None:
            return {"status": "model_unavailable"}
        if self.checks >= MAX_CHECKS_PER_TICK or self.elapsed_ns >= TICK_BUDGET_NS:
            return {"status": "budget"}
        self.checks += 1
        started = perf_counter_ns()
        try:
            fields = self._compare(candidate, key, estimate.raw, self.predictor)
        except Exception as exc:  # a shadow failure must not stop the dispatcher
            fields = {"status": "error", "error_type": type(exc).__name__}
        elapsed = perf_counter_ns() - started
        self.elapsed_ns += elapsed
        return {**fields, "elapsed_us": elapsed / 1000}

    def _compare(self, candidate: CandidateShard, key: str, raw: tuple[float, ...],
                 predictor: ModelPredictor) -> dict[str, Any]:
        spec = candidate.spec
        prediction = calibrated(raw, predictor.calibrator.margins(predictor.now))
        legacy = model_plan_estimate(prediction, raw, spec, self.history)
        fields: dict[str, Any] = {"actual_bound_gib": candidate.bound_gib, "legacy_bound_gib": legacy.bound_gib}
        if not math.isclose(legacy.bound_gib, candidate.bound_gib, rel_tol=1e-12, abs_tol=1e-9):
            return {**fields, "status": "legacy_mismatch"}
        if self.view is None:
            self.view = _WorkloadHistory(self.history)
        available = self.shadow.recent.get(key, ())
        cutoff = self.now - SHARD_HISTORY_WINDOW_S
        rows = [r for r in available if cutoff <= r["recorded_at"] < self.now]
        cap = self.history.mem_cap_gib(spec["key_exact"], spec["key_family"], spec.get("mem_cap_gib"))
        self.view.use_exact(key, rows, cap)
        changed = model_plan_estimate(prediction, raw, dict(spec, key_exact=key), self.view)
        fit = self.view.mem_spread(key, spec["key_family"])
        return {**fields, "status": "compared", "workload_bound_gib": changed.bound_gib,
                "fixed_cap_gib": cap, "retained_rows": len(rows), "retained_censored": sum(bool(r.get("censored")) for r in rows),
                "rank_bound_active": fit is not None and fit.rank_size_gib is not None,
                "observations_since": self.shadow.first_observation,
                "evicted_workloads": self.shadow.evicted_workloads, "overwritten_rows": self.shadow.overwritten_rows}
