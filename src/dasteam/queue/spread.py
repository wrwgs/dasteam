"""The spread rule: whether a job bound to one host is worth spreading to a second host.

Spreading runs some of a bound job's remaining tasks on a second host, which first builds the
job's build closure in a host tree of its own. That rebuild is the cost; the job's earlier finish
is the saving. The rule (docs/queue.md, "Spreading") spreads only when the estimated saving
exceeds `spread_rebuild_factor` times the p90 of the second host's recorded build-closure time
for the job's build closure, plus `spread_margin_s`. Below `spread_min_samples` recorded closures
that p90 is unknown and the job is not eligible: the rule never substitutes a guess.

The functions here are pure: they read a manifest, recorded closure samples and the settings,
and start nothing. Preparing a host tree is not a cost term: one sync and each use cost seconds
(measured for persistent generations), negligible beside a build closure.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import math
from typing import Any, Iterable

from .manifest import paths_inside
from .scheduler import home_reason

# The rebuild cost is this quantile of the recorded build-closure times (nearest rank).
REBUILD_QUANTILE = 0.9


@dataclass(frozen=True)
class SpreadSettings:
    """The rule's thresholds, from the queue config (`spread_*`); `enabled` is off by default."""
    enabled: bool = False
    rebuild_factor: float = 2.0
    margin_s: float = 60.0
    min_samples: int = 5

    @classmethod
    def from_queue(cls, qc: Any) -> SpreadSettings:
        return cls(enabled=qc.spread_jobs, rebuild_factor=qc.spread_rebuild_factor,
                   margin_s=qc.spread_margin_s, min_samples=qc.spread_min_samples)


@dataclass(frozen=True)
class ClosureSample:
    """One recorded build closure (a `build_closure` event whose build shards all ran on one host,
    joined with its job's closure key)."""
    job: str
    host: str
    closure: str
    elapsed_s: float


@dataclass(frozen=True)
class SpreadDecision:
    """`reason`: `off` (switch off), `unknown-rebuild` (too few recorded closures: not eligible),
    `no-saving-estimate`, `below-threshold`, or `spread`. `threshold_s` is the saving the rule
    requires, when the rebuild p90 is known."""
    spread: bool
    reason: str
    threshold_s: float | None = None


def closure_key(manifest: dict[str, Any]) -> str | None:
    """The identity of a job's build closure: its build shards' history keys (`key_exact`), sorted.
    Two jobs of one recipe share it whatever their tree; None for a job without builds or with a
    build lacking a key."""
    keys = []
    for s in manifest.get("shards") or []:
        if s.get("kind") != "build":
            continue
        key = s.get("key_exact")
        if not isinstance(key, str) or not key:
            return None
        keys.append(key)
    return json.dumps(sorted(keys)) if keys else None


def static_reason(job: dict[str, Any]) -> str | None:
    """Why a job cannot be spread whatever its costs, or None. Beyond what keeps a job on the
    dispatcher's host (`home_reason`): the job needs a build closure to replicate (`no-build`)
    made of builds alone (`build-after-task`), tasks to share (`no-task`), and tasks that write
    nothing into the workspace, since such outputs stay in the tree of the host that ran them and a
    later shard on the other host would not see them (`task-writes`). For the same reason, no
    shard may depend on a task with declared writes (`task-chain`), wherever that task writes.
    Writes outside the workspace are where they are for a job on one remote host too when no
    shard depends on the writer."""
    why = home_reason(job)
    if why is not None:
        return why
    shards = job["manifest"].get("shards") or []
    kind = {s.get("id"): s.get("kind") for s in shards}
    builds = [s for s in shards if s.get("kind") == "build"]
    tasks = [s for s in shards if s.get("kind") != "build"]
    if not builds:
        return "no-build"
    if any(kind.get(dep) != "build" for s in builds for dep in s.get("after") or []):
        return "build-after-task"
    if not tasks:
        return "no-task"
    ws = str(job["manifest"].get("workspace") or "")
    if any(paths_inside(str(w), ws) for s in tasks for w in s.get("writes") or []):
        return "task-writes"
    writing_tasks = {s.get("id") for s in tasks if s.get("writes")}
    if any(dep in writing_tasks for s in shards for dep in s.get("after") or []):
        return "task-chain"
    return None


def rebuild_p90(samples: Iterable[ClosureSample], *, host: str, closure: str,
                min_samples: int) -> tuple[float | None, int]:
    """Nearest-rank p90 of the recorded build-closure times of `closure` on `host`, and the number
    of jobs it rests on. One job is one sample (a repeated equal record counts once; conflicting
    records of one job are dropped); below `min_samples` jobs the p90 is None (unknown)."""
    by_job: dict[str, set[float]] = {}
    for s in samples:
        if s.host == host and s.closure == closure and math.isfinite(s.elapsed_s) and s.elapsed_s >= 0:
            by_job.setdefault(s.job, set()).add(float(s.elapsed_s))
    values = sorted(next(iter(v)) for v in by_job.values() if len(v) == 1)
    if len(values) < max(1, min_samples):
        return None, len(values)
    return values[math.ceil(REBUILD_QUANTILE * len(values)) - 1], len(values)


def decide(saving_s: float | None, rebuild_p90_s: float | None, settings: SpreadSettings) -> SpreadDecision:
    """The spread rule: spread when the switch is on, the second host's rebuild p90 is known and
    the estimated saving exceeds `rebuild_factor * p90 + margin_s`."""
    if not settings.enabled:
        return SpreadDecision(False, "off")
    if rebuild_p90_s is None or not math.isfinite(rebuild_p90_s) or rebuild_p90_s < 0:
        return SpreadDecision(False, "unknown-rebuild")
    threshold = settings.rebuild_factor * rebuild_p90_s + settings.margin_s
    if saving_s is None or not math.isfinite(saving_s):
        return SpreadDecision(False, "no-saving-estimate", threshold)
    if saving_s > threshold:
        return SpreadDecision(True, "spread", threshold)
    return SpreadDecision(False, "below-threshold", threshold)
