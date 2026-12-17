"""Conservative decision inputs for placing a job on a second host.

This module does not start work: a caller must first prove eligibility, prepare
the second host's build closure, and preserve the dispatcher's shard claims.
"""
from __future__ import annotations

from dataclasses import dataclass
import math

from .persistent_lake import manifest_eligible


@dataclass(frozen=True)
class SpreadEstimate:
    """Comparable wall times and cold-build estimate for one job and host.

    Both finish estimates include the hosts' other work and normal admission.
    The spread estimate includes preparation, rebuild, and the candidate's
    remaining work; a raw sum of waiting shard seconds is not a finish time.
    """
    bound_finish_s: float
    spread_finish_s: float
    cold_rebuild_p90_s: float
    cold_samples: int


def distinct_host_sessions(primary: dict, secondary: dict) -> bool:
    """Reject aliases and unknown machine identities before spreading.

    A hostname and boot identity are necessary evidence, not a guarantee that
    separate virtual machines do not share underlying physical hardware.
    """
    if not isinstance(primary, dict) or not isinstance(secondary, dict):
        return False
    identity = []
    for record in (primary, secondary):
        host, boot = record.get('host'), record.get('boot')
        if not isinstance(host, str) or not isinstance(boot, str):
            return False
        host, boot = host.strip().casefold(), boot.strip().casefold()
        if not host or not boot or host == 'unknown' or boot == 'unknown':
            return False
        identity.append((host, boot))
    return identity[0][0] != identity[1][0] and identity[0][1] != identity[1][1]


def cold_rebuild_p90(samples: list[dict], *, host: str, closure: str,
                     minimum_samples: int = 5) -> tuple[float | None, int]:
    """Nearest-rank p90 of distinct, explicitly cold completed build closures.

    The caller provides the target host and a stable fingerprint for the build
    closure and its relevant environment. Observations from any other scope,
    unknown cache mode, incomplete or mixed-host closures and repeated
    measurements of the same job cannot establish an independent cold cost.
    """
    if (not isinstance(samples, list) or not isinstance(host, str) or not host
            or not isinstance(closure, str) or not closure or type(minimum_samples) is not int or minimum_samples < 1):
        return None, 0
    by_job: dict[str, list[float]] = {}
    for sample in samples:
        if not isinstance(sample, dict):
            continue
        job = sample.get('job')
        duration = sample.get('duration_s')
        try:
            valid_duration = type(duration) in (int, float) and math.isfinite(duration) and duration >= 0
        except OverflowError:
            valid_duration = False
        if (not isinstance(job, str) or not job or sample.get('host') != host or sample.get('closure') != closure
                or sample.get('cold') is not True
                or sample.get('success') is not True or sample.get('single_host') is not True
                or not valid_duration):
            continue
        by_job.setdefault(job, []).append(float(duration))
    # Ambiguous duplicate closures from one job cannot be treated as independent.
    values = sorted(v[0] for v in by_job.values() if len(v) == 1)
    if len(values) < minimum_samples:
        return None, len(values)
    return values[math.ceil(.9 * len(values)) - 1], len(values)


def preparation_worth_considering(ready_seconds: list[float], *, margin_s: float = 60.0) -> bool:
    """Cheap necessary size gate before queuing an immutable snapshot.

    At least two remaining task shards and aggregate predicted shard-seconds exceeding
    the configured margin are needed. This is deliberately only a necessary
    precondition: shard-seconds are not wall-time savings. A later comparison
    must include available parallelism, snapshot and rebuild cost.
    """
    if len(ready_seconds) < 2 or not math.isfinite(margin_s) or margin_s < 0:
        return False
    if any(not math.isfinite(value) or value <= 0 for value in ready_seconds):
        return False
    total = sum(ready_seconds)
    return math.isfinite(total) and total > margin_s


def build_closure(manifest: dict, shard_id: str) -> frozenset[str] | None:
    """Transitive builds required by a task, or None for a malformed graph.

    Walk the submitted dependency graph once. Callers still check non-build
    prerequisite completion against the original job's global shard states.
    """
    shards = manifest.get('shards')
    if not isinstance(shards, list) or not all(isinstance(s, dict) and isinstance(s.get('id'), str) for s in shards):
        return None
    specs = {s['id']: s for s in shards}
    if len(specs) != len(shards) or shard_id not in specs:
        return None
    state: dict[str, int] = {}
    builds: set[str] = set()
    stack = [(shard_id, False)]
    while stack:
        sid, leaving = stack.pop()
        if leaving:
            state[sid] = 2
            continue
        if state.get(sid) == 2:
            continue
        if state.get(sid) == 1 or sid not in specs:
            return None
        state[sid] = 1
        stack.append((sid, True))
        spec = specs[sid]
        if sid != shard_id and spec.get('kind') == 'build':
            builds.add(sid)
        deps = spec.get('after') or []
        if not isinstance(deps, list) or any(not isinstance(d, str) for d in deps):
            return None
        stack.extend((dep, False) for dep in reversed(deps))
    return frozenset(builds)


def host_closure_ready(required: frozenset[str], records: list[dict], *, host: str, snapshot: str, tree: str) -> bool:
    """Require a successful build on this host and this exact source snapshot.

    Missing or duplicate records fail closed. A caller must independently
    establish that the immutable snapshot and host tree still exist.
    """
    if not host or not snapshot or not tree:
        return False
    matched: dict[str, list[dict]] = {}
    for record in records:
        if record.get('host') == host and record.get('build_id') in required:
            matched.setdefault(record['build_id'], []).append(record)
    return all(len(matched.get(build, [])) == 1
               and matched[build][0].get('state') == 'done'
               and matched[build][0].get('snapshot') == snapshot
               and matched[build][0].get('tree') == tree for build in required)


def worthwhile(estimate: SpreadEstimate, *, minimum_samples: int = 5, margin_s: float = 60.0) -> bool:
    """Require saving over twice the p90 cold cost plus a one-minute margin.

    Unknown, non-finite, negative, or insufficient data fail closed. A caller
    also requires repeated qualifying plans, cooldown and safe eligibility.
    """
    values = (estimate.bound_finish_s, estimate.spread_finish_s, estimate.cold_rebuild_p90_s, margin_s)
    if minimum_samples < 1 or estimate.cold_samples < minimum_samples:
        return False
    if any(not math.isfinite(v) or v < 0 for v in values):
        return False
    return estimate.bound_finish_s - estimate.spread_finish_s > 2 * estimate.cold_rebuild_p90_s + margin_s


class SpreadGate:
    """Confirm two consecutive plans and suppress repeated starts for a cooldown.

    Tick numbers are consecutive dispatcher plan generations. A restart clears
    this in-memory gate, so it requires two fresh plans. The caller must recover
    durable host-tree state and pass whether a secondary is already active.
    Once this gate authorizes a host, the caller must release the reservation
    after an aborted start or retired tree; otherwise it intentionally remains
    closed to all further hosts for that job.
    """

    def __init__(self, *, cooldown_s: float = 300.0) -> None:
        if type(cooldown_s) not in (int, float) or not math.isfinite(cooldown_s) or cooldown_s <= 0:
            raise ValueError('cooldown must be finite and positive')
        self.cooldown_s = float(cooldown_s)
        self._last: dict[tuple[str, str], int] = {}
        self._cooldown: dict[str, float] = {}
        self._active: set[str] = set()

    def consider(self, job: str, host: str, *, tick: int, now: float, estimate: SpreadEstimate,
                 active_secondary: bool, margin_s: float = 60.0) -> bool:
        if not isinstance(job, str) or not job or not isinstance(host, str) or not host:
            return False
        key = (job, host)
        if active_secondary is True or job in self._active:
            # Another host's old qualifying plan must not survive an interval
            # in which a secondary is active.
            for seen in [seen for seen in self._last if seen[0] == job]:
                del self._last[seen]
            return False
        try:
            valid = (type(active_secondary) is bool and not active_secondary
                     and type(tick) is int and tick >= 0 and type(now) in (int, float) and math.isfinite(now)
                     and now >= 0 and isinstance(estimate, SpreadEstimate) and worthwhile(estimate, margin_s=margin_s))
        except (TypeError, ValueError, OverflowError):
            valid = False
        if not valid or now < self._cooldown.get(job, 0.0):
            self._last.pop(key, None)
            return False
        previous = self._last.get(key)
        if previous == tick:
            return False  # repeated calls within one plan are not consecutive plans
        self._last[key] = tick
        if previous != tick - 1:
            return False
        self._last.pop(key, None)
        self._active.add(job)
        self._cooldown[job] = now + self.cooldown_s
        return True

    def release(self, job: str) -> None:
        """Release an aborted or retired secondary, retaining the cooldown."""
        self._active.discard(job)
        for key in [key for key in self._last if key[0] == job]:
            del self._last[key]

    def forget(self, job: str) -> None:
        """Discard state when a job terminates."""
        self.release(job)
        self._cooldown.pop(job, None)
