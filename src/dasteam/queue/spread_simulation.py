"""A bounded counterfactual for independent, equally sized task slots.

Inputs must already be scoped to one eligible job and one second host. The
caller supplies only slots that meet the scheduler's capability, memory,
pool, and backpressure checks, and durations from comparable observations.
This model cannot prove those inputs or run work.
"""
from __future__ import annotations

from dataclasses import dataclass
import math

from .spread import SpreadEstimate, cold_rebuild_p90, worthwhile


@dataclass(frozen=True)
class TaskDuration:
    shard_id: str
    primary_s: float
    secondary_s: float


def simulate(primary_slots: list[float], secondary_slots: list[float], tasks: list[TaskDuration], *,
             snapshot_s: float, cold_samples: list[dict], host: str, closure: str,
             margin_s: float = 60.0) -> SpreadEstimate | None:
    """Predict two makespans from now, or return None for insufficient inputs.

    Slot entries are their predicted availability in seconds. Each represents
    enough resources for one independent task. On the bound host, longest
    processing time first is used; the spread plan greedily chooses whichever
    host finishes each task first after the snapshot and the cold closure.
    Snapshot cost is charged only to the spread plan. A cold rebuild occupies
    one secondary slot, and no spread task may use that host until it finishes.
    These are estimates, not proof of placement or guaranteed wall-time saving.
    """
    if (not isinstance(primary_slots, list) or not isinstance(secondary_slots, list)
            or not isinstance(tasks, list) or not isinstance(cold_samples, list)
            or not primary_slots or not secondary_slots or len(tasks) < 2):
        return None
    if any(not isinstance(t, TaskDuration) or not isinstance(t.shard_id, str) or not t.shard_id for t in tasks):
        return None
    if len({t.shard_id for t in tasks}) != len(tasks):
        return None
    values = [snapshot_s, margin_s, *primary_slots, *secondary_slots,
              *(v for task in tasks for v in (task.primary_s, task.secondary_s))]
    try:
        invalid = any(type(value) not in (int, float) or not math.isfinite(value) or value < 0 for value in values)
    except OverflowError:
        return None
    if invalid:
        return None
    if any(task.primary_s == 0 or task.secondary_s == 0 for task in tasks):
        return None
    try:
        cold, sample_count = cold_rebuild_p90(cold_samples, host=host, closure=closure)
    except (OverflowError, TypeError, ValueError):
        return None
    if cold is None:
        return None

    baseline = list(primary_slots)
    baseline_end = 0.0
    for task in sorted(tasks, key=lambda t: (-t.primary_s, t.shard_id)):
        i = min(range(len(baseline)), key=baseline.__getitem__)
        baseline[i] += task.primary_s
        baseline_end = max(baseline_end, baseline[i])

    primary = [max(slot, snapshot_s) for slot in primary_slots]
    secondary = [max(slot, snapshot_s) for slot in secondary_slots]
    rebuild_start = min(secondary)
    ready = rebuild_start + cold
    secondary = [max(slot, ready) for slot in secondary]
    spread_end = ready
    for task in sorted(tasks, key=lambda t: (-max(t.primary_s, t.secondary_s), t.shard_id)):
        pi = min(range(len(primary)), key=primary.__getitem__)
        si = min(range(len(secondary)), key=secondary.__getitem__)
        if primary[pi] + task.primary_s <= secondary[si] + task.secondary_s:
            primary[pi] += task.primary_s
            spread_end = max(spread_end, primary[pi])
        else:
            secondary[si] += task.secondary_s
            spread_end = max(spread_end, secondary[si])
    if not math.isfinite(baseline_end) or not math.isfinite(spread_end):
        return None
    return SpreadEstimate(baseline_end, spread_end, cold, sample_count)


def qualifies(primary_slots: list[float], secondary_slots: list[float], tasks: list[TaskDuration], *,
              snapshot_s: float, cold_samples: list[dict], host: str, closure: str,
              margin_s: float = 60.0) -> bool:
    estimate = simulate(primary_slots, secondary_slots, tasks, snapshot_s=snapshot_s,
                        cold_samples=cold_samples, host=host, closure=closure, margin_s=margin_s)
    return estimate is not None and worthwhile(estimate, margin_s=margin_s)
