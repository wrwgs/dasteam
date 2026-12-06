"""Pure, I/O-free scheduling core for `queue` (decomposed 4-stage planner + History + Accounts).

Preserves all proven vq2 invariants:
- Online measured memory learning; a declared `mem_gib` can only lower the reservation
- Hierarchical weighted fair-share (team -> priority class [6:3:1] -> member) with overrun penalty
- Starvation aging (every Nth dispatch after aging_s), aged holds, EASY shadow-time backfilling
- Job-cap draining (higher class waiting stops lower class from starting new shards)
- Write-set conflict locking + named resource pools (including `exclusive`, whose shards wait for
  an architect's approval while their job's `approval` is `pending`)
- Active memory floor victim selection & per-shard runaway cap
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

    def _recent(self, key_exact: str, key_family: str) -> tuple[list[float], str]:
        """Sorted peaks of the last runs of this command, else of its family (3 or more)."""
        exact = self._by_exact.get(key_exact, [])[-20:]
        if exact:
            return sorted(float(r["anon_gib"]) for r in exact), f"exact({len(exact)})"
        fam = self._by_family.get(key_family, [])[-20:]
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

        if len(self.rows) >= 20:
            vals = sorted(float(r["anon_gib"]) for r in self.rows[-200:])
            p95 = vals[min(len(vals) - 1, int(math.ceil(0.95 * len(vals))) - 1)]
            return max(2.0, round(p95, 3)), "global-p95"
        return 4.0, "cold-default"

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


def pick_memory_victim(running: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Pick 1 running shard to kill when host memory falls below kill floor.

    Largest overshoot over its learned bound first; otherwise lowest priority + newest.
    """
    if not running:
        return None

    def _key(r: dict[str, Any]) -> tuple[int, float, int, float]:
        overshoot = float(r.get("mem_gib", 0.0)) - float(r.get("bound_gib", 0.0))
        has_over = 1 if overshoot > 0.25 else 0
        prio_rank = PRIO_RANK.get(str(r.get("prio", "medium")), 1)  # higher number = lower prio
        started_at = float(r.get("started_at", 0.0))
        return (has_over, overshoot if has_over else 0.0, prio_rank, started_at)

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

    def remaining_s(self, now: float) -> float:
        return max(5.0, self.expected_s - max(0.0, now - self.started_at))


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


@dataclass
class PlanResult:
    starts: list[CandidateShard] = field(default_factory=list)
    blocked_reasons: dict[tuple[str, str], str] = field(default_factory=dict)
    aged_hold_for: tuple[str, str] | None = None
    cpu_budget: float = 0.0
    cpu_used: float = 0.0
    mem_room_gib: float = 0.0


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
    mem_room_gib: float,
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
    if cand.bound_gib > mem_room_gib and total_running_count > 0:
        return "mem"
    if cand.bound_gib > mem_room_gib and mem_room_gib < 1.0:
        return "mem"
    if cand.need_cores > cpu_avail and total_running_count > 0:
        return "cpu"
    return None


def _fits_beside(
    cand: CandidateShard,
    held: CandidateShard,
    *,
    cpu_avail: float,
    mem_room_gib: float,
    running_pools: dict[str, int],
    total_running_count: int,
    cfg: QueueConfig,
) -> bool:
    """Whether `held` would still find its CPU, memory and pools with `cand` running."""
    pools_after = dict(running_pools)
    for name, need in (cand.spec.get("pools") or {}).items():
        pools_after[name] = pools_after.get(name, 0) + need
    return (
        cand.need_cores + held.need_cores <= cpu_avail
        and cand.bound_gib + held.bound_gib <= mem_room_gib
        and _pool_conflict(held.spec.get("pools") or {}, pools_after, total_running_count + 1, cfg) is None
    )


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
) -> PlanResult:
    """Pure 4-stage scheduling planner returning shards to start and per-shard wait reasons."""
    cpu_budget = max(1.0, cfg.target_cpu * cores_effective - max(0.0, outside_busy_cores))
    cpu_used = sum(r.counted_cores for r in running)
    cpu_avail = max(0.0, cpu_budget - cpu_used)

    # Reserve memory: account for unallocated headroom of running shards (bound - current_mem)
    pending_claim = sum(max(0.0, r.bound_gib - r.mem_gib) for r in running)
    mem_room = max(0.0, mem_headroom_gib - cfg.mem_reserve_gib - pending_claim)

    res = PlanResult(cpu_budget=round(cpu_budget, 2), cpu_used=round(cpu_used, 2), mem_room_gib=round(mem_room, 2))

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
            bound, _ = history.shard_bound_gib(spec)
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
        nonlocal cpu_avail, mem_room, running_count
        res.starts.append(c)
        cpu_avail = max(0.0, cpu_avail - c.need_cores)
        mem_room = max(0.0, mem_room - c.bound_gib)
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

    # Stage 2: Starvation aging + aged hold & EASY backfill shadow time
    aged = sorted(
        [c for c in pool_cands if (now - c.ready_at) >= cfg.aging_s],
        key=lambda c: c.ready_at,
    )
    held: CandidateShard | None = None
    shadow_time = 0.0
    if aged:
        # A low-priority shard never holds others back: it takes the aged turn only when no
        # other shard has aged, and a blocked one just waits for room.
        oldest = next((c for c in aged if c.prio != "low"), aged[0])
        why = _check_admission(
            oldest,
            cpu_avail=cpu_avail,
            mem_room_gib=mem_room,
            active_writes=active_writes,
            running_pools=running_pools,
            total_running_count=running_count,
            cfg=cfg,
        )
        if why is None and (accounts.aged_dispatches % max(1, cfg.aging_every) == 0 or len(running) == 0):
            _commit(oldest)
            pool_cands = [c for c in pool_cands if (c.job_id, c.shard_id) != (oldest.job_id, oldest.shard_id)]
        elif why in ("cpu", "mem", "writes") and oldest.prio != "low":
            # Establish an aged hold + EASY shadow time (earliest time current running finishes enough to fit)
            res.aged_hold_for = (oldest.job_id, oldest.shard_id)
            held = oldest
            rem_times = sorted(r.remaining_s(now) for r in running)
            shadow_time = rem_times[0] if rem_times else 30.0

    # Stage 3 & 4: Fair-share picking + EASY backfill + wait attribution
    remaining = list(pool_cands)
    while remaining:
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
            # EASY backfill: under an aged hold, a shard starts only if it cannot delay the held one: it
            # writes nothing the held shard writes, and it ends before shadow_time or leaves room for it.
            if held is not None and (c.job_id, c.shard_id) != res.aged_hold_for:
                held_writes = held.spec.get("writes") or []
                if held_writes and write_sets_overlap(c.spec.get("writes") or [], held_writes):
                    res.blocked_reasons[(c.job_id, c.shard_id)] = "aged-hold-writes"
                    continue
                if c.expected_s > shadow_time and not _fits_beside(
                    c,
                    held,
                    cpu_avail=cpu_avail,
                    mem_room_gib=mem_room,
                    running_pools=running_pools,
                    total_running_count=running_count,
                    cfg=cfg,
                ):
                    res.blocked_reasons[(c.job_id, c.shard_id)] = "aged-hold"
                    continue
            why = _check_admission(
                c,
                cpu_avail=cpu_avail,
                mem_room_gib=mem_room,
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
