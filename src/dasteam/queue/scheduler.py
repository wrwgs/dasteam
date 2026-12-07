"""Pure, I/O-free scheduling core for `queue` (decomposed 4-stage planner + History + Accounts).

Core invariants:
- Online measured memory distribution learning (typical median + upper tail); a declared `mem_gib`
  can only lower the reservation
- Statistical memory admission: expected growth adds linearly, tail variance adds in quadrature
- Hierarchical weighted fair-share (team -> priority class [6:3:1] -> member) with overrun penalty
- Starvation aging, priority-scoped aged holds (never blocking higher priority), EASY shadow-time
  backfilling on unclamped deficits, and per-tick start pacing
- Job-cap draining (higher class waiting stops lower class from starting new shards)
- Write-set conflict locking + named resource pools (including `exclusive`, whose shards wait for
  an architect's approval while their job's `approval` is `pending`)
- Priority-aware memory pressure victim selection & per-shard runaway cap
"""

from __future__ import annotations

import math
import re
import statistics
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..config import QueueConfig
from .manifest import write_sets_overlap

PRIO_RANK = {"high": 0, "medium": 1, "low": 2}
TERMINAL_SHARD_STATES = frozenset({"done", "failed", "skipped", "cancelled"})
MEMORY_KILL_EXIT = 3
TIMEOUT_EXIT = 124

# Error-line extractor tuned to skip common false positives ('0 failed', '0 errors', '... ok')
ERROR_RE = re.compile(r"\b(error|fail(?:ed|ure)?|panic|exception|traceback|abort(?:ed)?|killed|fatal)\b", re.I)
BENIGN_RE = re.compile(
    r"(\b0\s+(?:errors?|failed|failures?)\b|\bok\s*$|\bpassed\b|warning:\s+.*error)", re.I
)


# ------------------------------------------------------------------
# Online Resource History Learner
# ------------------------------------------------------------------

class History:
    """Learns memory bounds, mean cores, and median wall durations from measured runs."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = list(rows or [])
        self._by_exact: dict[str, list[dict[str, Any]]] = {}
        self._by_family: dict[str, list[dict[str, Any]]] = {}
        for r in self.rows:
            self._by_exact.setdefault(r["key_exact"], []).append(r)
            self._by_family.setdefault(r["key_family"], []).append(r)

    def shard_bound_gib(self, spec: dict[str, Any]) -> tuple[float, str]:
        """Memory to reserve for a shard: the lower of what it declares (`mem_gib`) and what
        runs of this command measured. Without a measurement of its own the declaration stands."""
        bound, source = self.mem_bound_gib(spec["key_exact"], spec["key_family"])
        declared = spec.get("mem_gib")
        if declared is None:
            return bound, source
        measured = source.startswith(("exact", "family"))
        if measured and bound <= float(declared):
            return bound, source
        return float(declared), "declared"

    @staticmethod
    def _valid_mem_row(r: dict[str, Any]) -> bool:
        """Keep normal runs, memory kills, and partial runs >= 2s; drop instant non-OOM crashes."""
        raw_rc = r.get("exit_code")
        rc = 0 if raw_rc is None else int(raw_rc)
        if rc in (0, MEMORY_KILL_EXIT):
            return True
        return float(r.get("wall_s") or 0.0) >= 2.0

    def _recent(self, key_exact: str, key_family: str) -> tuple[list[float], str]:
        """Sorted peaks of the last runs of this command, else of its family (3 or more)."""
        exact = [r for r in self._by_exact.get(key_exact, []) if self._valid_mem_row(r)][-20:]
        if exact:
            return sorted(float(r["anon_gib"]) for r in exact), f"exact({len(exact)})"
        fam = [r for r in self._by_family.get(key_family, []) if self._valid_mem_row(r)][-20:]
        if len(fam) >= 3:
            return sorted(float(r["anon_gib"]) for r in fam), f"family({len(fam)})"
        return [], ""

    def mem_peak_gib(self, key_exact: str, key_family: str) -> tuple[float, str]:
        """The largest recent peak (with a margin while there are few runs): what kill
        thresholds are measured against."""
        peaks, source = self._recent(key_exact, key_family)
        if peaks:
            margin = 1.25 if len(peaks) < 10 else 1.0
            return max(0.5, round(peaks[-1] * margin, 3)), source
        return self.mem_bound_gib(key_exact, key_family)

    def mem_bound_gib(self, key_exact: str, key_family: str) -> tuple[float, str]:
        """Return (reserved_gib, source_tag) purely from measured runs: the 75th percentile
        of the recent peaks plus 25%, never above `mem_peak_gib`."""
        peaks, source = self._recent(key_exact, key_family)
        if peaks:
            p75 = peaks[max(0, math.ceil(0.75 * len(peaks)) - 1)]
            margin = 1.25 if len(peaks) < 10 else 1.0
            return max(0.5, round(min(p75 * 1.25, peaks[-1] * margin), 3)), source

        valid = [r for r in self.rows if self._valid_mem_row(r)][-200:]
        if len(valid) >= 20:
            vals = sorted(float(r["anon_gib"]) for r in valid)
            p95 = vals[min(len(vals) - 1, int(math.ceil(0.95 * len(vals))) - 1)]
            return max(2.0, round(p95, 3)), "global-p95"
        return 4.0, "cold-default"

    def mem_profile_gib(self, key_exact: str, key_family: str) -> tuple[float, float, str]:
        """Return (typical_gib, upper_gib, source_tag) from measured runs for statistical admission.

        `typical_gib` is the median peak; `upper_gib` is the upper bound (`mem_bound_gib`).
        Cold commands without exact/family history fall back to the recent global (p50, p90)
        distribution rather than treating every new command as global p95.
        """
        peaks, source = self._recent(key_exact, key_family)
        if peaks:
            typical = max(0.25, round(float(statistics.median(peaks)), 3))
            upper, _ = self.mem_bound_gib(key_exact, key_family)
            return typical, max(typical, upper), source

        valid = [r for r in self.rows if self._valid_mem_row(r)][-200:]
        if len(valid) >= 20:
            vals = sorted(float(r["anon_gib"]) for r in valid)
            p50 = vals[len(vals) // 2]
            p90 = vals[min(len(vals) - 1, int(math.ceil(0.90 * len(vals))) - 1)]
            typical = max(1.0, round(p50, 3))
            upper = max(typical, round(p90, 3))
            return typical, upper, "global-dist"
        return 2.0, 4.0, "cold-default"

    def shard_mem_profile_gib(self, spec: dict[str, Any]) -> tuple[float, float, str]:
        """Return (typical_gib, upper_gib, source_tag) for a shard, honoring declared `mem_gib`
        when it is lower than a noisy family/cold estimate."""
        typical, upper, source = self.mem_profile_gib(spec["key_exact"], spec["key_family"])
        declared = spec.get("mem_gib")
        if declared is None:
            return typical, upper, source
        decl = float(declared)
        measured = source.startswith(("exact", "family"))
        if measured and upper <= decl:
            return typical, upper, source
        return (min(typical, decl) if measured else decl), decl, "declared"

    def expected_s(self, key_exact: str, key_family: str, declared_s: float) -> float:
        exact_ok = [float(r["wall_s"]) for r in self._by_exact.get(key_exact, [])[-20:] if int(r["exit_code"]) == 0]
        if exact_ok:
            return max(1.0, float(statistics.median(exact_ok)))
        fam_ok = [float(r["wall_s"]) for r in self._by_family.get(key_family, [])[-20:] if int(r["exit_code"]) == 0]
        if len(fam_ok) >= 3:
            return max(1.0, float(statistics.median(fam_ok)))
        return max(1.0, float(declared_s))

    def mean_cores(self, key_exact: str, key_family: str, declared_cores: float) -> float:
        exact = [float(r["mean_cores"]) for r in self._by_exact.get(key_exact, [])[-20:] if float(r["mean_cores"]) > 0]
        if exact:
            return max(0.25, float(statistics.mean(exact)))
        fam = [float(r["mean_cores"]) for r in self._by_family.get(key_family, [])[-20:] if float(r["mean_cores"]) > 0]
        if len(fam) >= 3:
            return max(0.25, float(statistics.mean(fam)))
        return max(0.25, float(declared_cores))


# ------------------------------------------------------------------
# Hierarchical Weighted Fair-Share Accounts
# ------------------------------------------------------------------

class Accounts:
    """30-minute rolling window accounting for team -> class [6:3:1] -> member fair shares."""

    WINDOW_S = 1800.0

    def __init__(self, entries: list[dict[str, Any]] | None = None, aged_dispatches: int = 0) -> None:
        self.entries: list[dict[str, Any]] = list(entries or [])
        self.aged_dispatches = int(aged_dispatches)

    def prune(self, now: float) -> None:
        cutoff = now - self.WINDOW_S
        self.entries = [e for e in self.entries if float(e["t"]) >= cutoff]

    def debit(self, *, team: str, prio: str, who: str, shard_s: float, now: float) -> None:
        if shard_s <= 0:
            return
        self.entries.append({"t": now, "team": team, "prio": prio, "who": who.lower(), "s": float(shard_s)})

    def totals(self, now: float) -> dict[str, dict[str, float]]:
        self.prune(now)
        by_team: dict[str, float] = {}
        by_class: dict[str, float] = {}
        by_member: dict[str, float] = {}
        for e in self.entries:
            s = float(e["s"])
            t = e["team"]
            c = f"{t}|{e['prio']}"
            m = f"{c}|{e['who']}"
            by_team[t] = by_team.get(t, 0.0) + s
            by_class[c] = by_class.get(c, 0.0) + s
            by_member[m] = by_member.get(m, 0.0) + s
        return {"team": by_team, "class": by_class, "member": by_member}

    def fair_key(
        self,
        *,
        team: str,
        prio: str,
        who: str,
        cfg: QueueConfig,
        totals: dict[str, dict[str, float]],
        provisional: dict[str, float],
    ) -> tuple[float, float, float]:
        team_w = float((cfg.teams.get(team) or {}).get("weight", 1.0))
        class_w = float(cfg.class_weights.get(prio, 1.0))
        c_key = f"{team}|{prio}"
        m_key = f"{c_key}|{who.lower()}"
        t_usage = (totals["team"].get(team, 0.0) + provisional.get(f"t:{team}", 0.0)) / max(0.01, team_w)
        c_usage = (totals["class"].get(c_key, 0.0) + provisional.get(f"c:{c_key}", 0.0)) / max(0.01, class_w)
        m_usage = totals["member"].get(m_key, 0.0) + provisional.get(f"m:{m_key}", 0.0)
        return (round(t_usage, 6), round(c_usage, 6), round(m_usage, 6))

    def to_dict(self) -> dict[str, Any]:
        return {"entries": self.entries[-5000:], "aged_dispatches": self.aged_dispatches}

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> Accounts:
        if not data:
            return cls()
        return cls(
            entries=list(data.get("entries") or []),
            aged_dispatches=int(data.get("aged_dispatches", 0)),
        )


# ------------------------------------------------------------------
# DAG Advancement & Memory Containment Policy
# ------------------------------------------------------------------

def advance_dag(job: dict[str, Any], now: float) -> list[dict[str, Any]]:
    """Advance pending shards to ready or skipped based on prerequisite states. Returns shard updates."""
    spec_by_id = {s["id"]: s for s in job["manifest"]["shards"]}
    st_by_id = {s["shard_id"]: s for s in job["shards"]}
    updates: list[dict[str, Any]] = []

    for sid, sh in st_by_id.items():
        if sh["state"] != "pending":
            continue
        spec = spec_by_id[sid]
        deps = spec.get("after") or []
        dep_states = [st_by_id[d]["state"] for d in deps]
        if not all(s in TERMINAL_SHARD_STATES for s in dep_states):
            continue
        all_ok = all(s == "done" for s in dep_states)
        if all_ok or spec.get("always", False):
            sh["state"] = "ready"
            sh["ready_at"] = now
            updates.append({"shard_id": sid, "state": "ready", "ready_at": now})
        else:
            sh["state"] = "skipped"
            sh["ended_at"] = now
            updates.append({"shard_id": sid, "state": "skipped", "ended_at": now})
    return updates


def job_terminal_state(job: dict[str, Any]) -> str | None:
    """Return terminal job state if all shards are terminal, else None."""
    states = [s["state"] for s in job["shards"]]
    if not all(s in TERMINAL_SHARD_STATES for s in states):
        return None
    if any(s == "failed" for s in states):
        return "failed"
    if any(s == "cancelled" for s in states) or job.get("cancel_requested"):
        return "cancelled"
    return "done"


def shard_mem_cap_gib(peak_gib: float, override_gib: float | None, cfg: QueueConfig) -> float:
    """The absolute size at which one running shard is killed however much memory is free.
    Growing past its reservation or declaration is allowed; when the host runs short, the
    memory floor picks its victim by that overshoot. A command measured above the ceiling
    keeps its measured size plus margin, and an explicit `mem_cap_gib` replaces both."""
    if override_gib is not None:
        return min(float(override_gib), cfg.max_shard_mem_cap_gib)
    return max(cfg.max_shard_mem_cap_gib, peak_gib * cfg.shard_cap_margin)


def committed_mem_gib(
    items: list[tuple[float, float, float]],
    *,
    pending_factor: float = 1.0,
    tail_k: float = 1.25,
) -> tuple[float, float, float]:
    """Statistical uncommitted memory reservation for a set of shards `(mem_gib, typical_gib, bound_gib)`.

    Uncommitted expected growth (`typical - mem`) adds linearly scaled by `pending_factor`
    (peak-to-mean concurrency duty cycle; `1.0` = simultaneous peaks, `< 1.0` under cgroups +
    graceful preemption); tail uncertainty (`bound - max(mem, typical)`) adds in quadrature,
    never exceeding the deterministic linear sum so a single shard is never charged more than
    its own `bound_gib`.

    Returns `(total_committed, typical_pending, tail_pending)`.
    """
    pf = max(0.0, pending_factor)
    tk = max(0.0, tail_k)
    linear = 0.0
    typ_sum = 0.0
    tail_sq = 0.0
    for mem, typical, bound in items:
        eff_bound = max(bound, typical)
        linear += max(0.0, eff_bound - mem)
        typ_sum += pf * max(0.0, typical - mem)
        tail = max(0.0, eff_bound - max(mem, typical))
        tail_sq += tail * tail
    quad = typ_sum + tk * math.sqrt(tail_sq)
    total = min(linear, quad)
    return total, typ_sum, max(0.0, total - typ_sum)


def pick_memory_victim(running: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Pick 1 running shard to preempt/kill when host or queue memory falls below the floor.

    Severe overshooters (`mem > bound + max(1.0, 0.5 * bound)`) go first; otherwise lowest
    priority, preferring `idempotent` shards (which can be re-queued cleanly) and newest
    (least sunk work).
    """
    if not running:
        return None

    def _key(r: dict[str, Any]) -> tuple[int, float, int, int, float]:
        mem = float(r.get("mem_gib", 0.0))
        bound = float(r.get("bound_gib", 0.0))
        overshoot = mem - bound
        severe = 1 if overshoot > max(1.0, 0.5 * bound) else 0
        prio_rank = PRIO_RANK.get(str(r.get("prio", "medium")), 1)  # higher number = lower prio
        idemp = 1 if r.get("idempotent") else 0
        started_at = float(r.get("started_at", 0.0))
        return (severe, overshoot if severe else 0.0, prio_rank, idemp, started_at)

    return max(running, key=_key)


# ------------------------------------------------------------------
# 4-Stage Planner
# ------------------------------------------------------------------

@dataclass
class RunningShardView:
    job_id: str
    shard_id: str
    who: str
    team: str
    prio: str
    writes: list[str]
    pools: dict[str, int]
    bound_gib: float
    mem_gib: float
    counted_cores: float
    started_at: float
    expected_s: float
    timeout_s: float | None = None
    typical_gib: float | None = None
    idempotent: bool = False

    @property
    def eff_typical_gib(self) -> float:
        if self.typical_gib is None:
            return self.bound_gib
        return min(self.typical_gib, self.bound_gib)

    def remaining_s(self, now: float) -> float:
        """The time it is expected to run still. One already past its expected time is taken to
        run as long again as it has so far (a shard that overran its history says little about
        when it ends), and never past its timeout."""
        elapsed = max(0.0, now - self.started_at)
        total = self.expected_s if elapsed < self.expected_s else 2.0 * elapsed
        if self.timeout_s:
            total = min(total, float(self.timeout_s))
        return max(5.0, total - elapsed)


@dataclass
class CandidateShard:
    job_id: str
    shard_id: str
    who: str
    team: str
    prio: str
    spec: dict[str, Any]
    ready_at: float
    bound_gib: float
    need_cores: float
    expected_s: float
    peak_gib: float = 0.0
    typical_gib: float = 0.0


@dataclass
class PlanResult:
    starts: list[CandidateShard] = field(default_factory=list)
    blocked_reasons: dict[tuple[str, str], str] = field(default_factory=dict)
    aged_hold_for: tuple[str, str] | None = None
    shadow_s: float | None = None  # under an aged hold: when the held shard is expected to fit
    cpu_budget: float = 0.0
    cpu_used: float = 0.0
    mem_room_gib: float = 0.0
    mem_room_raw_gib: float = 0.0
    committed_typ_gib: float = 0.0
    committed_tail_gib: float = 0.0


def _pool_conflict(
    cand_pools: dict[str, int],
    running_pools: dict[str, int],
    total_running_count: int,
    cfg: QueueConfig,
) -> str | None:
    # Exclusive pool cannot coexist with ANY running shard
    if cand_pools.get("exclusive", 0) > 0 and total_running_count > 0:
        return "pool:exclusive"
    if running_pools.get("exclusive", 0) > 0:
        return "pool:exclusive"
    for pname, need in cand_pools.items():
        cap = cfg.pools.get(pname, 1)
        if running_pools.get(pname, 0) + need > cap:
            return f"pool:{pname}"
    return None


def _check_admission(
    cand: CandidateShard,
    *,
    cpu_avail: float,
    avail_room_gib: float,
    active_mem_items: list[tuple[float, float, float]],
    active_writes: list[list[str]],
    running_pools: dict[str, int],
    total_running_count: int,
    cfg: QueueConfig,
) -> str | None:
    pool_why = _pool_conflict(cand.spec.get("pools") or {}, running_pools, total_running_count, cfg)
    if pool_why:
        return pool_why
    if cand.spec.get("writes"):
        for ws in active_writes:
            if write_sets_overlap(cand.spec["writes"], ws):
                return "writes"
    new_committed, _, _ = committed_mem_gib(
        [*active_mem_items, (0.0, cand.typical_gib, cand.bound_gib)],
        pending_factor=cfg.mem_pending_factor,
        tail_k=cfg.mem_tail_k,
    )
    if new_committed > avail_room_gib:
        if total_running_count > 0:
            return "mem"
        cur_committed, _, _ = committed_mem_gib(
            active_mem_items, pending_factor=cfg.mem_pending_factor, tail_k=cfg.mem_tail_k
        )
        if (avail_room_gib - cur_committed) < 1.0:
            return "mem"
    if cand.need_cores > cpu_avail and total_running_count > 0:
        return "cpu"
    return None


def _fits_beside(
    cand: CandidateShard,
    held: CandidateShard,
    *,
    cpu_avail: float,
    avail_room_gib: float,
    active_mem_items: list[tuple[float, float, float]],
    running_pools: dict[str, int],
    total_running_count: int,
    cfg: QueueConfig,
) -> bool:
    """Whether `held` would still find its CPU, memory and pools with `cand` running."""
    pools_after = dict(running_pools)
    for name, need in (cand.spec.get("pools") or {}).items():
        pools_after[name] = pools_after.get(name, 0) + need
    both_committed, _, _ = committed_mem_gib(
        [
            *active_mem_items,
            (0.0, cand.typical_gib, cand.bound_gib),
            (0.0, held.typical_gib, held.bound_gib),
        ],
        pending_factor=cfg.mem_pending_factor,
        tail_k=cfg.mem_tail_k,
    )
    return (
        cand.need_cores + held.need_cores <= cpu_avail
        and both_committed <= avail_room_gib
        and _pool_conflict(held.spec.get("pools") or {}, pools_after, total_running_count + 1, cfg) is None
    )


def _shadow_time(
    held: CandidateShard,
    running: list[RunningShardView],
    now: float,
    *,
    cpu_avail_raw: float,
    avail_room_gib: float,
    cfg: QueueConfig,
) -> float:
    """EASY shadow time: how long until enough running shards have ended for `held` to start,
    using unclamped CPU/memory deficits and the same statistical commitment model as admission."""
    if not running:
        return 30.0
    pending = sorted(running, key=lambda r: r.remaining_s(now))
    held_writes = held.spec.get("writes") or []
    cpu, room, t = cpu_avail_raw, avail_room_gib, 0.0
    for i, r in enumerate(pending):
        rem_items = [(p.mem_gib, p.eff_typical_gib, p.bound_gib) for p in pending[i:]]
        need_committed, _, _ = committed_mem_gib(
            [*rem_items, (0.0, held.typical_gib, held.bound_gib)],
            pending_factor=cfg.mem_pending_factor,
            tail_k=cfg.mem_tail_k,
        )
        if (
            held.need_cores <= cpu
            and need_committed <= room
            and not any(held_writes and write_sets_overlap(p.writes, held_writes) for p in pending[i:])
        ):
            break
        t = r.remaining_s(now)
        cpu += r.counted_cores
        room += r.mem_gib
    return t


def _at_job_cap(running_jobs: set[str], cfg: QueueConfig) -> bool:
    return cfg.job_cap is not None and len(running_jobs) >= cfg.job_cap


def _stage1_jobcap_filter(
    candidates: list[CandidateShard],
    running: list[RunningShardView],
    cfg: QueueConfig,
) -> tuple[list[CandidateShard], dict[tuple[str, str], str]]:
    """Stage 1: Enforce job_cap and class-priority draining."""
    blocked: dict[tuple[str, str], str] = {}
    running_jobs = {r.job_id for r in running}
    highest_waiting_prio = min((PRIO_RANK[c.prio] for c in candidates), default=2)

    admissible: list[CandidateShard] = []
    for c in candidates:
        # If a higher-priority job is waiting and queue is at/above job_cap, drain lower-prio jobs
        if _at_job_cap(running_jobs, cfg):
            if c.job_id not in running_jobs:
                blocked[(c.job_id, c.shard_id)] = "jobcap"
                continue
            if PRIO_RANK[c.prio] > highest_waiting_prio:
                blocked[(c.job_id, c.shard_id)] = "drain-for-higher-prio"
                continue
        admissible.append(c)
    return admissible, blocked


def plan(
    *,
    jobs: list[dict[str, Any]],
    running: list[RunningShardView],
    cores_effective: float,
    outside_busy_cores: float,
    mem_headroom_gib: float,
    accounts: Accounts,
    history: History,
    cfg: QueueConfig,
    now: float,
    hold_allow: set[str] | None = None,
    queue_mem_room_gib: float | None = None,
) -> PlanResult:
    """Pure 4-stage scheduling planner returning shards to start and per-shard wait reasons.
    `queue_mem_room_gib`: memory left under the kernel's limit for the queue's shards, if any."""
    cpu_budget = max(1.0, cfg.target_cpu * cores_effective - max(0.0, outside_busy_cores))
    if cfg.cpu_limit_cores is not None and cfg.cpu_limit_cores > 0:
        cpu_budget = min(cpu_budget, float(cfg.cpu_limit_cores))
    cpu_used = sum(r.counted_cores for r in running)
    cpu_avail_raw = cpu_budget - cpu_used
    cpu_avail = max(0.0, cpu_avail_raw)

    # Available memory room (unclamped, may be negative): tighter of host headroom - reserve
    # and the queue's cgroup memory headroom - cgroup cushion.
    host_avail = mem_headroom_gib - cfg.mem_reserve_gib
    if queue_mem_room_gib is not None:
        avail_room = min(host_avail, queue_mem_room_gib - cfg.mem_cgroup_reserve_gib)
    else:
        avail_room = host_avail

    active_mem_items: list[tuple[float, float, float]] = [
        (r.mem_gib, r.eff_typical_gib, r.bound_gib) for r in running
    ]
    committed, typ_pend, tail_pend = committed_mem_gib(
        active_mem_items, pending_factor=cfg.mem_pending_factor, tail_k=cfg.mem_tail_k
    )
    mem_room_raw = avail_room - committed

    res = PlanResult(
        cpu_budget=round(cpu_budget, 2),
        cpu_used=round(cpu_used, 2),
        mem_room_gib=round(max(0.0, mem_room_raw), 2),
        mem_room_raw_gib=round(mem_room_raw, 2),
        committed_typ_gib=round(typ_pend, 2),
        committed_tail_gib=round(tail_pend, 2),
    )

    # Build ready candidate list
    candidates: list[CandidateShard] = []
    for job in jobs:
        if job["state"] not in ("queued", "running") or job.get("cancel_requested"):
            continue
        if hold_allow is not None and job["id"] not in hold_allow:
            for sh in job["shards"]:
                if sh["state"] == "ready":
                    res.blocked_reasons[(job["id"], sh["shard_id"])] = "hold"
            continue
        spec_by_id = {s["id"]: s for s in job["manifest"]["shards"]}
        cancel_shards = set(job.get("cancel_shards") or [])
        for sh in job["shards"]:
            if sh["state"] != "ready" or sh["shard_id"] in cancel_shards:
                continue
            spec = spec_by_id[sh["shard_id"]]
            if job.get("approval") == "pending" and (spec.get("pools") or {}).get("exclusive", 0) > 0:
                res.blocked_reasons[(job["id"], sh["shard_id"])] = "approval"  # an architect decides
                continue
            typical, bound, _ = history.shard_mem_profile_gib(spec)
            need_cores = history.mean_cores(spec["key_exact"], spec["key_family"], spec["cores"])
            exp_s = history.expected_s(spec["key_exact"], spec["key_family"], spec["expected_s"])
            candidates.append(
                CandidateShard(
                    job_id=job["id"],
                    shard_id=sh["shard_id"],
                    who=job["who"],
                    team=job.get("team", "default"),
                    prio=job["prio"],
                    spec=spec,
                    ready_at=float(sh.get("ready_at") or job["created_at"]),
                    bound_gib=bound,
                    typical_gib=typical,
                    peak_gib=history.mem_peak_gib(spec["key_exact"], spec["key_family"])[0],
                    need_cores=need_cores,
                    expected_s=exp_s,
                )
            )

    if not candidates:
        return res

    # Stage 1: Job-cap & class draining
    pool_cands, stage1_blocked = _stage1_jobcap_filter(candidates, running, cfg)
    res.blocked_reasons.update(stage1_blocked)

    # Track mutable resources as we commit starts in this tick
    active_writes = [r.writes for r in running if r.writes]
    running_pools: dict[str, int] = {}
    for r in running:
        for pk, pv in r.pools.items():
            running_pools[pk] = running_pools.get(pk, 0) + pv
    running_jobs = {r.job_id for r in running}
    running_count = len(running)
    totals = accounts.totals(now)
    provisional: dict[str, float] = {}

    def _commit(c: CandidateShard) -> None:
        nonlocal cpu_avail, running_count
        res.starts.append(c)
        cpu_avail = max(0.0, cpu_avail - c.need_cores)
        active_mem_items.append((0.0, c.typical_gib, c.bound_gib))
        if c.spec.get("writes"):
            active_writes.append(c.spec["writes"])
        for pk, pv in (c.spec.get("pools") or {}).items():
            running_pools[pk] = running_pools.get(pk, 0) + pv
        running_jobs.add(c.job_id)
        running_count += 1
        # Provisional debit (~1 tick) so one member doesn't grab all slots in one tick
        c_key = f"{c.team}|{c.prio}"
        m_key = f"{c_key}|{c.who.lower()}"
        provisional[f"t:{c.team}"] = provisional.get(f"t:{c.team}", 0.0) + 5.0
        provisional[f"c:{c_key}"] = provisional.get(f"c:{c_key}", 0.0) + 5.0
        provisional[f"m:{m_key}"] = provisional.get(f"m:{m_key}", 0.0) + 5.0

    # Stage 2: Starvation aging + priority-scoped aged hold & EASY backfill shadow time.
    # High priority may establish a hold after `aging_s`; medium after `2 * aging_s` (and
    # only blocking medium/low, never high); low never holds.
    aged = sorted(
        [c for c in pool_cands if (now - c.ready_at) >= cfg.aging_s],
        key=lambda c: (PRIO_RANK[c.prio], c.ready_at),
    )
    held: CandidateShard | None = None
    shadow_time = 0.0
    if aged:
        oldest = aged[0]
        why = _check_admission(
            oldest,
            cpu_avail=cpu_avail,
            avail_room_gib=avail_room,
            active_mem_items=active_mem_items,
            active_writes=active_writes,
            running_pools=running_pools,
            total_running_count=running_count,
            cfg=cfg,
        )
        if why is None and (accounts.aged_dispatches % max(1, cfg.aging_every) == 0 or len(running) == 0):
            _commit(oldest)
            pool_cands = [c for c in pool_cands if (c.job_id, c.shard_id) != (oldest.job_id, oldest.shard_id)]
        else:
            # Find highest-priority aged shard eligible to hold (high >= aging_s, medium >= 2*aging_s)
            # that is actually blocked on cpu/mem/writes (a pool-blocked shard must not mask others).
            for holder in aged:
                if not (
                    holder.prio == "high"
                    or (holder.prio == "medium" and (now - holder.ready_at) >= 2.0 * cfg.aging_s)
                ):
                    continue
                h_why = why if holder is oldest else _check_admission(
                    holder,
                    cpu_avail=cpu_avail,
                    avail_room_gib=avail_room,
                    active_mem_items=active_mem_items,
                    active_writes=active_writes,
                    running_pools=running_pools,
                    total_running_count=running_count,
                    cfg=cfg,
                )
                if h_why in ("cpu", "mem", "writes"):
                    res.aged_hold_for = (holder.job_id, holder.shard_id)
                    held = holder
                    shadow_time = _shadow_time(
                        holder,
                        running,
                        now,
                        cpu_avail_raw=cpu_avail_raw,
                        avail_room_gib=avail_room,
                        cfg=cfg,
                    )
                    res.shadow_s = round(shadow_time, 1)
                    break

    # Stage 3 & 4: Fair-share picking + priority-scoped EASY backfill + start pacing + wait attribution
    remaining = list(pool_cands)
    while remaining:
        if cfg.max_starts_per_tick > 0 and len(res.starts) >= cfg.max_starts_per_tick:
            for c in remaining:
                res.blocked_reasons.setdefault((c.job_id, c.shard_id), "pace")
            break
        # Re-rank by fair-share deficit (lower usage/weight ratio first, then priority, then ready_at)
        remaining.sort(
            key=lambda c: (
                accounts.fair_key(
                    team=c.team, prio=c.prio, who=c.who, cfg=cfg, totals=totals, provisional=provisional
                ),
                PRIO_RANK[c.prio],
                c.ready_at,
            )
        )
        picked: CandidateShard | None = None
        for c in remaining:
            if _at_job_cap(running_jobs, cfg) and c.job_id not in running_jobs:
                res.blocked_reasons[(c.job_id, c.shard_id)] = "jobcap"
                continue
            # Priority-scoped EASY backfill: an aged hold only blocks same-or-lower priority
            # shards (never higher priority), and only when they would delay the held shard.
            if (
                held is not None
                and (c.job_id, c.shard_id) != res.aged_hold_for
                and PRIO_RANK[c.prio] >= PRIO_RANK[held.prio]
            ):
                held_writes = held.spec.get("writes") or []
                if held_writes and write_sets_overlap(c.spec.get("writes") or [], held_writes):
                    res.blocked_reasons[(c.job_id, c.shard_id)] = "aged-hold-writes"
                    continue
                if c.expected_s > shadow_time and not _fits_beside(
                    c,
                    held,
                    cpu_avail=cpu_avail,
                    avail_room_gib=avail_room,
                    active_mem_items=active_mem_items,
                    running_pools=running_pools,
                    total_running_count=running_count,
                    cfg=cfg,
                ):
                    res.blocked_reasons[(c.job_id, c.shard_id)] = "aged-hold"
                    continue
            why = _check_admission(
                c,
                cpu_avail=cpu_avail,
                avail_room_gib=avail_room,
                active_mem_items=active_mem_items,
                active_writes=active_writes,
                running_pools=running_pools,
                total_running_count=running_count,
                cfg=cfg,
            )
            if why is None:
                picked = c
                break
            res.blocked_reasons[(c.job_id, c.shard_id)] = why

        if picked is None:
            break
        _commit(picked)
        remaining = [c for c in remaining if (c.job_id, c.shard_id) != (picked.job_id, picked.shard_id)]

    return res


def extract_error_lines(log_path: str | Path | None, *, max_lines: int = 8, max_chars: int = 140) -> list[str]:
    """Extract focused, deduplicated error lines from a shard log, skipping benign lines like '0 failed'."""
    if not log_path:
        return []
    p = Path(log_path)
    if not p.is_file():
        return []
    try:
        lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []

    hits: list[str] = []
    seen: set[str] = set()
    for ln in lines:
        s = ln.strip()
        if not s:
            continue
        if ERROR_RE.search(s) and not BENIGN_RE.search(s):
            cut = s[: max_chars - 1] + "~" if len(s) > max_chars else s
            if cut not in seen:
                seen.add(cut)
                hits.append(cut)
                if len(hits) >= max_lines:
                    break
    if not hits:
        # Fall back to last few non-empty lines
        tail = [ln.strip() for ln in lines if ln.strip()][-min(4, max_lines) :]
        hits = [s[: max_chars - 1] + "~" if len(s) > max_chars else s for s in tail]
    return hits
