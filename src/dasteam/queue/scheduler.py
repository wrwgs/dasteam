"""Pure, I/O-free scheduling core for `queue` (decomposed 4-stage planner + History + Accounts).

Core invariants:
- Online measured memory distribution learning (typical median + upper tail); a declared `mem_gib`
  can only lower the reservation
- Statistical memory admission: expected growth adds linearly, tail variance adds in quadrature
- Hierarchical weighted fair-share (team -> priority class [6:3:1] -> member) with overrun penalty
- Starvation aging, priority-scoped aged holds (never blocking higher priority), EASY shadow-time
  backfilling on unclamped deficits, and per-tick start pacing
- Job-cap draining (higher class waiting stops lower class from starting new shards)
- Exclusive draining (an approved exclusive shard waiting stops its own and lower classes from
  starting new shards on the hosts that may run it, so its host empties; remote workers continue)
- Write-set conflict locking in each landing tree (the shared workspace or one job's tree on one
  worker) + named resource pools (including `exclusive`, whose shards run alone on their host and
  wait for an architect's approval while their job's `approval` is `pending`)
- A `high` job is scheduled as `medium` until an architect approves it (`effective_prio`); one
  admitted while the queue was busy (`busy_admission = admitted`) starts nothing until then
- Priority-aware memory pressure victim selection & per-shard runaway cap
- Placement per shard, queue-aware: each tick every ready shard not bound goes to the host where
  it would finish first, start = max(drain, ready, memory) plus its predicted duration there;
  drain is the core-seconds ahead of it on that host (running, bound, and placed earlier in the
  tick, in stage 3's order) over the host's cores, ready the time until the build outputs it needs
  are there, and memory the first predicted end at which admission accepts its memory there; an
  exact tie goes to the host with more free cores. It is placed again each tick until
  it starts. `home_reasons` keeps a shard on the local host: a build outside the workspace, in a
  job with builds a task that declares writes, and the shards after those. On a remote worker a
  job with builds runs in that worker's per-job copy of the workspace (its host tree); a job that
  names no build runs in the shared workspace.
- Build outputs per host (`plan(host_builds=...)`, the dispatcher's `build_hosts`): a shard placed
  where the outputs of the builds before it are not waits (`host-build`) while they are built
  there; `PlanResult.host_builds` asks for each once per (job, build, host), and the build's
  instance row `B@H` (`instance_of`), bound to H, runs it there like any shard. Without
  `host_builds` (outputs cannot reach a second host) a job with builds is placed as one unit by
  the same rule and bound to its host at its first start (`jobs.host`)
- Capabilities: a shard is placed only on a host whose capabilities (the installed software its
  probes found, `capabilities.py`) hold every name it `requires` (a job placed as one unit: every
  name its shards require); while no online host has them, it waits with the reason
  `needs:<names>` (`needs_reason`). A shard that requires nothing is placed as before
- Pin: a job that names a host (`manifest["pin"]`, `plan(local_name=...)` resolving the
  dispatcher's own name) is placed only there, by the same filter (`ineligible_reason`); while
  that host is offline its shards wait (`pinned:<host>`), and while it may not run one whatever
  the load, with its reason there (`pinned:<host>:<reason>`)
"""

from __future__ import annotations

import functools
import copy
import math
import os
import re
import statistics
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from ..config import QueueConfig
from .archive import FETCH_FIRST_S, PACK_FIRST_S, build_key
from .capabilities import needs_reason
from .checkout import charge_key
from .manifest import no_build_job, paths_inside, write_sets_overlap
from .mem_spread import W_ALL, Fit, MemSpread, run_id

PRIO_RANK = {"high": 0, "medium": 1, "low": 2}


def effective_prio(job: dict[str, Any]) -> str:
    """The class a job is scheduled in. `high` needs an architect's approval: while it is pending,
    or after a denial, the job runs as `medium`. A job without a recorded approval keeps its class."""
    prio = str(job.get("prio") or "medium")
    if prio == "high" and job.get("approval") in ("pending", "denied"):
        return "medium"
    return prio
TERMINAL_SHARD_STATES = frozenset({"done", "failed", "skipped", "cancelled"})
# The states of a shard whose current attempt has started (a requeued one is `ready` or `pending`)
STARTED_SHARD_STATES = frozenset({"running", "done", "failed", "cancelled"})
# The local host (the dispatcher's) in the plan's worker list and in a job's placement (`jobs.host`).
LOCAL_HOST = "__local__"
# Where a write set lands: the shared workspace, or one job's tree on one worker. Paths in different
# host trees, or in the workspace and a host tree, are not the same files.
WriteScope = tuple[str, str, str]
WORKSPACE_WRITE_SCOPE: WriteScope = ("workspace", "", "")


def _write_sets_conflict(
    scope_a: WriteScope, writes_a: list[str], scope_b: WriteScope, writes_b: list[str],
) -> bool:
    """Whether two declared write sets name files in the same landing tree."""
    return scope_a == scope_b and write_sets_overlap(writes_a, writes_b)


# A shard row's `attempt_host` of an attempt on a worker is this prefix and the worker's name; one on
# the dispatcher's host is that host's own name.
REMOTE_HOST_PREFIX = "worker:"


def run_host(attempt_host: str | None) -> str:
    """The host a shard row's attempt runs or ran on, from its `attempt_host`: LOCAL_HOST or a
    worker's name."""
    h = str(attempt_host or "")
    return h[len(REMOTE_HOST_PREFIX):] if h.startswith(REMOTE_HOST_PREFIX) else LOCAL_HOST


MEMORY_KILL_EXIT = 3
TIMEOUT_EXIT = 124
# An attempt that could not use its host tree (the sync failed, the tree is gone, a path into the
# workspace would survive the rewrite): EX_UNAVAILABLE.
TREE_UNUSABLE_EXIT = 69
# Queue cgroup reclaim rates that, together in one tick, count as reclaim thrash.
THRASH_REFAULT_MIB_S = 40.0
THRASH_SCAN_MIB_S = 100.0

# Error-line extractor tuned to skip common false positives ('0 failed', '0 errors', '... ok')
ERROR_RE = re.compile(r"\b(error|fail(?:ed|ure)?|panic|exception|traceback|abort(?:ed)?|killed|fatal)\b", re.I)
BENIGN_RE = re.compile(
    r"(\b0\s+(?:errors?|failed|failures?)\b|\bok\s*$|\bpassed\b|warning:\s+.*error)", re.I
)


# ------------------------------------------------------------------
# Online Resource History Learner
# ------------------------------------------------------------------

def declared_mem_gib(typical: float, upper: float, source: str, declared: Any) -> tuple[float, float, str]:
    """A shard's (typical, upper, source) memory after its declared `mem_gib`, if any: a measured
    estimate (`source` `exact`, `family` or `model`) is capped by the declaration; any other
    (`global-dist`, `cold-default`) is replaced by it. The floors of the estimate come before, so a
    declaration may go below them."""
    if declared is None:
        return typical, upper, source
    decl = float(declared)
    measured = source.startswith(("exact", "family", "model"))
    if measured and upper <= decl:
        return typical, upper, source
    return (min(typical, decl) if measured else decl), decl, "declared"


def own_host_tree(*, is_local: bool, in_tree: bool, host_trees: bool) -> bool:
    """Whether the shard runs in its own per-job copy of the workspace.

    A remote worker that keeps host trees does, for a job that has a build. The dispatcher
    host, a worker without host trees, and a job with no build do not. A running shard and a
    waiting shard of one job use this same predicate, so they share one charge key."""
    return (not is_local) and in_tree and host_trees


def mapped_tree_charge(parts: Any) -> float:
    """Mapped files still to load, in GiB, added linearly beside `committed_mem_gib`.

    Each part is `(checkout, expected_gib, resident_gib)`. A part with no checkout or no expected
    size contributes nothing. Per checkout the charge is the largest expected size among its
    shards minus the largest size resident in one of them, and at least zero. It is not scaled
    by the pending factor and it does not enter the quadrature of the private tails. The maximum
    is an assumption: shards of one checkout that map disjoint libraries (two packages) can need
    more than it. Two checkouts that share files are both charged."""
    acc: dict[str, list[float]] = {}
    for checkout, expected, resident in parts:
        if not checkout or expected is None:
            continue
        slot = acc.get(checkout)
        exp, res = float(expected), float(resident or 0.0)
        if slot is None:
            acc[checkout] = [exp, res]
        else:
            if exp > slot[0]:
                slot[0] = exp
            if res > slot[1]:
                slot[1] = res
    return sum(max(0.0, exp - res) for exp, res in acc.values())


def candidate_mapped(
    cand: "CandidateShard", *, worker: str | None, is_local: bool, host_trees: bool,
) -> tuple[str | None, float | None, float]:
    """The candidate's part of `mapped_tree_charge` on `worker`. A job that runs in a per-job
    host tree maps its own copy, so its checkout does not share a charge with another job."""
    est = cand.est_on(worker)
    if est.mapped_gib is None or not est.checkout:
        return (None, None, 0.0)
    private_copy = own_host_tree(is_local=is_local, in_tree=cand.in_tree, host_trees=host_trees)
    key = f"{cand.job_id}:{est.checkout}" if private_copy else est.checkout
    return (key, float(est.mapped_gib), 0.0)


def running_charge(
    est: "PlanEstimate", job_id: str, *, private_copy: bool, resident: float,
) -> tuple[str | None, float | None, float]:
    """A running shard's `(checkout, expected mapped, resident mapped)` from the estimate recorded
    at its start. No expected mapped: it stays on the combined reservation and adds no charge."""
    if est.mapped_gib is None or not est.checkout:
        return (None, None, 0.0)
    key = f"{job_id}:{est.checkout}" if private_copy else est.checkout
    return (key, float(est.mapped_gib), max(0.0, float(resident)))


class History:
    """Learns memory bounds, mean cores, and median wall durations from measured runs.

    A run ended by a memory path (`censored`) gives a lower bound of its peak: it widens its
    command's spread (`mem_spread.py`) and stays out of the typical values (the median peak, the
    mean memory and cores). A run that failed otherwise is an ordinary run for memory. `cfg` gives the exceedance target of the reservations
    (`mem_exceed_target`) and the per-shard cap they stay under; None: the defaults."""

    def __init__(self, rows: list[dict[str, Any]] | None = None, cfg: QueueConfig | None = None) -> None:
        self.rows = list(rows or [])
        self.cfg = cfg if cfg is not None else QueueConfig()
        self.spread = MemSpread(self.cfg.mem_exceed_target)
        self._identity_views: dict[tuple[str, ...], History] = {}
        self._reset_private_windows()
        self.private_spread = MemSpread(
            self.cfg.mem_exceed_target, peak="private_peak_v1_gib",
            typical=self._planned_private_typical)
        self._checkout_cache: dict[str, str | None] = {}
        self._has_adjusted: bool | None = None
        self._peaks: dict[str, tuple[tuple[Any, ...], float]] = {}  # key_exact -> (version, `mem_peak_gib`)
        self._by_exact: dict[str, list[dict[str, Any]]] = {}
        self._by_family: dict[str, list[dict[str, Any]]] = {}
        for r in self.rows:
            for key in self._exact_keys(r):
                self._by_exact.setdefault(key, []).append(r)
            self._by_family.setdefault(r["key_family"], []).append(r)

    def _exact_keys(self, row: dict[str, Any]) -> tuple[str, ...]:
        workload = row.get("key_workload") if (self.cfg.workload_identity or self.cfg.workload_model_collect) else None
        return (row["key_exact"], workload) if workload else (row["key_exact"],)

    def workload_view(self) -> History:
        """Share the current rows and fits while selecting workload memory keys for comparisons.

        One view per identity selection, kept across ticks. Its private windows follow the
        shared rows; they are not the production history's, because the identity changes
        which key a row is filed under."""
        if self.cfg.workload_identity:
            return self
        key = tuple(self.cfg.workload_identity_profiles)
        view = self._identity_views.get(key)
        if view is not None:
            return view
        view = copy.copy(self)
        view.cfg = copy.copy(self.cfg)
        view.cfg.workload_identity = True
        view._identity_views = {}
        view._reset_private_windows()
        view.private_spread = MemSpread(
            view.cfg.mem_exceed_target, peak="private_peak_v1_gib",
            typical=view._planned_private_typical)
        self._identity_views[key] = view
        return view

    def memory_key(self, spec: dict[str, Any]) -> str:
        if self.cfg.workload_enabled(spec.get("profile")):
            return spec.get("key_workload") or spec["key_exact"]
        return spec["key_exact"]

    def shard_inputs_version(self, spec: dict[str, Any]) -> tuple[Any, ...]:
        legacy = self.inputs_version(spec["key_exact"], spec["key_family"])
        memory = self.memory_key(spec)
        if memory == spec["key_exact"]:
            return legacy
        return (*legacy, memory, *self.inputs_version(memory, spec["key_family"]))

    def advance(self, new_rows: list[dict[str, Any]], cutoff: float) -> bool:
        """Move this history to what a history of the same runs built now holds: drop the runs
        recorded before `cutoff` and append `new_rows` (runs recorded since this one was read, in the
        order they were recorded: by id). The history's rows are in the order of `recorded_at`, so
        that holds only while no new run was recorded before the last one held (or the one before it
        among `new_rows`); otherwise it returns False and changes nothing, and the caller builds the
        history anew. Work: O(d + k) for d runs dropped and k appended, plus moving the remaining
        entries of each list that lost runs at its front."""
        last = self.rows[-1]["recorded_at"] if self.rows else None
        for r in new_rows:
            t = r["recorded_at"]
            if last is not None and t < last:
                return False
            last = t
        drop = 0
        while drop < len(self.rows) and self.rows[drop]["recorded_at"] < cutoff:
            drop += 1
        dropped_rows = self.rows[:drop] if drop else []
        if drop:
            gone_exact: dict[str, int] = {}
            gone_family: dict[str, int] = {}
            for r in dropped_rows:
                for key in self._exact_keys(r):
                    gone_exact[key] = gone_exact.get(key, 0) + 1
                gone_family[r["key_family"]] = gone_family.get(r["key_family"], 0) + 1
            del self.rows[:drop]
            for by, gone in ((self._by_exact, gone_exact), (self._by_family, gone_family)):
                for key, n in gone.items():
                    if n == len(by[key]):
                        del by[key]
                    else:
                        del by[key][:n]
            gone_keys = [k for k in gone_exact if k not in self._by_exact]
            dropped_families = [k for k in gone_family if k not in self._by_family]
            self.spread.forget(gone_keys, dropped_families)
            self.private_spread.forget(gone_keys, dropped_families)
            self._forget_adjusted_flag()
            for k in gone_keys:
                self._peaks.pop(k, None)
        appended: list[dict[str, Any]] = []
        for r in new_rows:
            if r["recorded_at"] < cutoff:
                continue
            self.rows.append(r)
            appended.append(r)
            for key in self._exact_keys(r):
                self._by_exact.setdefault(key, []).append(r)
            self._by_family.setdefault(r["key_family"], []).append(r)
        if new_rows:
            self._forget_adjusted_flag()
        if dropped_rows or appended:
            self._advance_private(dropped_rows, appended)
        return True

    def inputs_version(self, key_exact: str, key_family: str) -> tuple[Any, ...]:
        """What a shard's estimate from this history depends on, in O(1): for its command's runs and
        its family's (in the order they were recorded), how many and the first and the last
        recorded, and the version of the global spread (`MemSpread.global_fit`, made again when
        due). Equal for two histories when they hold the same runs of both and the same global
        spread, as the window of the history only adds runs at its end and drops them at its start."""
        out: list[Any] = []
        for rows in (self._by_exact.get(key_exact), self._by_family.get(key_family)):
            out.extend((len(rows), rows[0].get("recorded_at"), rows[-1].get("recorded_at")) if rows else (0, None, None))
        out.append(self._global_spread()[0])
        if self.cfg.private_memory_admission:
            out.append(self.private_spread.global_fit(self.rows, self._private_scored)[0])
        return tuple(out)

    @staticmethod
    def _censored(r: dict[str, Any]) -> bool:
        """Whether a run was ended by a memory path, its peak a lower bound: the dispatcher's
        `censored` (a cap kill, a kernel OOM kill, a cgroup OOM preemption, an eviction by the
        host or cgroup floor, thrash or PSI). A run that failed otherwise (its exit code, a
        timeout, a tool error) completed its peak: an ordinary run for memory."""
        return bool(r.get("censored"))

    def censored_floor_gib(self, spec: dict[str, Any]) -> float:
        """The largest size a run of this command reached when a memory path ended it: a lower
        bound of its peak, which floors the combined reservation."""
        rows = self._by_exact.get(self.memory_key(spec), [])
        return max((float(r.get("anon_gib") or 0.0) for r in rows if self._censored(r)), default=0.0)

    def censored_private_floor_gib(self, spec: dict[str, Any]) -> float:
        """The private floor from this command's runs ended by a memory path: the largest of
        their private peaks, where a run has a private/mapped split, and of their total sizes,
        where it has none (the total it reached is an upper bound on its private size)."""
        floor = 0.0
        for row in self._by_exact.get(self.memory_key(spec), []):
            if not self._censored(row):
                continue
            private = self._private_peak(row)
            split = private is not None and self._adjusted_mapped(row) is not None
            floor = max(floor, float(private) if split else float(row.get("anon_gib") or 0.0))  # type: ignore[arg-type]
        return floor

    def _global_spread(self) -> tuple[tuple[Any, ...], Fit | None]:
        return self.spread.global_fit(self.rows, self._valid_memory_sample)

    def _family_spread(self, key_family: str) -> tuple[tuple[Any, ...], Fit | None]:
        global_fit = self._global_spread()
        if global_fit[1] is None:
            return global_fit
        return self.spread.family_fit(key_family, self._by_family.get(key_family), global_fit, self._valid_memory_sample)

    def mem_spread(self, key_exact: str, key_family: str) -> Fit | None:
        """The fitted spread of this command's peaks above their planned typical (`mem_spread.py`:
        its own runs shrunk to its family's, the family's to the global one); None while the
        global fit has too few scored runs. O(1) while none of its inputs changed."""
        family = self._family_spread(key_family)
        if family[1] is None:
            return None
        return self.spread.command_fit(key_exact, self._by_exact.get(key_exact), family, self._valid_memory_sample)

    def mem_cap_gib(self, key_exact: str, key_family: str, override_gib: float | None = None) -> float:
        """The per-shard cap of a run of this command (`shard_mem_cap_gib`, with its manifest's
        `mem_cap_gib` as `override_gib`). Its largest recent peak is kept under the version of the
        command's and family's runs, so a lookup with none of them changed is O(1)."""
        version = tuple(
            (len(rows), rows[0].get("recorded_at"), rows[-1].get("recorded_at")) if rows else (0, None, None)
            for rows in (self._by_exact.get(key_exact), self._by_family.get(key_family)))
        got = self._peaks.get(key_exact)
        if got is None or got[0] != (key_family, version):
            got = self._peaks[key_exact] = ((key_family, version), self.mem_peak_gib(key_exact, key_family)[0])
        return shard_mem_cap_gib(got[1], override_gib, self.cfg)

    def mem_reservation_gib(self, key_exact: str, key_family: str, typical_gib: float,
                            override_cap_gib: float | None = None, *, cap_key: str | None = None) -> float | None:
        """The reservation of a run of this command planned at `typical_gib`: its peak's quantile at
        `1 - mem_exceed_target` under the command's spread (`mem_spread`) and at least the
        command's floor (`mem_spread.floor_gib`: the size at most that share of its recent runs
        went above), never below the typical nor above the shard's cap; None while there is no
        spread (the predictor's own high estimate applies)."""
        f = self.mem_spread(key_exact, key_family)
        if f is None:
            return None
        cap = self.mem_cap_gib(cap_key or key_exact, key_family, override_cap_gib)
        return max(float(typical_gib), min(self.spread.reservation_gib(typical_gib, f), cap))

    def shard_reservation_gib(self, spec: dict[str, Any], typical_gib: float) -> float | None:
        """`mem_reservation_gib` for the shard `spec` (its cap override)."""
        estimate = self.mem_reservation_gib(self.memory_key(spec), spec["key_family"], typical_gib,
                                            spec.get("mem_cap_gib"), cap_key=spec["key_exact"])
        floor = self.censored_floor_gib(spec)
        return max(estimate or 0.0, floor) if floor else estimate

    def shard_bound_gib(self, spec: dict[str, Any]) -> tuple[float, str]:
        """Memory to reserve for a shard: the lower of what it declares (`mem_gib`) and what
        runs of this command measured. Without a measurement of its own the declaration stands."""
        bound, source = self.mem_bound_gib(self.memory_key(spec), spec["key_family"])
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

    def _valid_memory_sample(self, r: dict[str, Any]) -> bool:
        """Skip successful reported no-ops only for memory; failures remain evidence."""
        noop = (self.cfg.exclude_noop_build_memory and r.get("work_done") is not None
                and r.get("work_done") == 0 and r.get("exit_code") == 0 and not self._censored(r))
        return self._valid_mem_row(r) and not noop

    def _typical_row(self, r: dict[str, Any]) -> bool:
        """A run its command's typical values are measured on: a valid one not ended by a memory
        path (whose measurements stop at the kill)."""
        return self._valid_memory_sample(r) and not self._censored(r)

    def _recent(self, key_exact: str, key_family: str, *, typical: bool = False) -> tuple[list[float], str]:
        """Sorted peaks of the last runs of this command, else of its family (3 or more); with
        `typical`, of the runs not ended by a memory path only (`_typical_row`)."""
        keep = self._typical_row if typical else self._valid_memory_sample
        exact = [r for r in self._by_exact.get(key_exact, []) if keep(r)][-20:]
        if exact:
            return sorted(float(r["anon_gib"]) for r in exact), f"exact({len(exact)})"
        fam = [r for r in self._by_family.get(key_family, []) if keep(r)][-20:]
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
        of the recent peaks plus 25%, never above their largest (with its margin while there are
        few runs); of the runs not ended by a memory path. The reservation while the history has
        no spread (`mem_reservation_gib`)."""
        peaks, source = self._recent(key_exact, key_family, typical=True)
        if peaks:
            p75 = peaks[max(0, math.ceil(0.75 * len(peaks)) - 1)]
            margin = 1.25 if len(peaks) < 10 else 1.0
            return max(0.5, round(min(p75 * 1.25, peaks[-1] * margin), 3)), source

        valid = [r for r in self.rows if self._valid_memory_sample(r)][-200:]
        if len(valid) >= 20:
            vals = sorted(float(r["anon_gib"]) for r in valid)
            p95 = vals[min(len(vals) - 1, int(math.ceil(0.95 * len(vals))) - 1)]
            return max(2.0, round(p95, 3)), "global-p95"
        return 4.0, "cold-default"

    def mem_profile_gib(self, key_exact: str, key_family: str, *, cap_key: str | None = None) -> tuple[float, float, str]:
        """Return (typical_gib, upper_gib, source_tag) from measured runs for statistical admission.

        `typical_gib` is the median peak of the runs not ended by a memory path; cold commands
        without exact/family history take the recent global median. `upper_gib` is the
        reservation of the command's spread (`mem_reservation_gib`) on that typical value; while
        there is no spread, the measured upper bound (`mem_bound_gib`; for a cold command the
        recent global p90).
        """
        peaks, source = self._recent(key_exact, key_family, typical=True)
        if peaks:
            typical = max(0.25, round(float(statistics.median(peaks)), 3))
            upper, _ = self.mem_bound_gib(key_exact, key_family)
        else:
            valid = [r for r in self.rows if self._typical_row(r)][-200:]
            if len(valid) >= 20:
                vals = sorted(float(r["anon_gib"]) for r in valid)
                p50 = vals[len(vals) // 2]
                p90 = vals[min(len(vals) - 1, int(math.ceil(0.90 * len(vals))) - 1)]
                typical = max(1.0, round(p50, 3))
                upper, source = round(p90, 3), "global-dist"
            else:
                typical, upper, source = 2.0, 4.0, "cold-default"
        reserved = self.mem_reservation_gib(key_exact, key_family, typical, cap_key=cap_key)
        if reserved is not None:
            upper = round(reserved, 3)
        return typical, max(typical, upper), source

    def mem_mean_gib(self, key_exact: str, key_family: str) -> float | None:
        """The memory a run of this command holds averaged over its time (median of the recent
        runs that measured it, 3 or more), or None. A command at its peak only briefly has a
        mean far below it; a steady one has a mean close to it."""
        rows = [r for r in self._by_exact.get(key_exact, []) if self._typical_row(r)][-20:]
        if not rows:
            rows = [r for r in self._by_family.get(key_family, []) if self._typical_row(r)][-20:]
        means = [float(r["mean_gib"]) for r in rows if r.get("mean_gib") is not None]
        if len(means) < 3:
            return None
        return max(0.05, round(float(statistics.median(means)), 3))

    def shard_mem_profile_gib(self, spec: dict[str, Any]) -> tuple[float, float, str]:
        """Return (typical_gib, upper_gib, source_tag) for a shard, honoring declared `mem_gib`
        when it is lower than a noisy family/cold estimate."""
        typical, upper, source = self.mem_profile_gib(self.memory_key(spec), spec["key_family"], cap_key=spec["key_exact"])
        if spec.get("mem_cap_gib") is not None:
            upper = max(typical, min(upper, self.mem_cap_gib(spec["key_exact"], spec["key_family"], spec["mem_cap_gib"])))
        typical, upper, source = declared_mem_gib(typical, upper, source, spec.get("mem_gib"))
        return typical, max(upper, self.censored_floor_gib(spec)), source

    @staticmethod
    def _adjusted_mapped(r: dict[str, Any]) -> float | None:
        """An `rss_adjusted` row's mapped peak, or None. `rss_conservative` stores `ru_maxrss`
        in the private field and a null mapped peak, so it is not a split measurement."""
        if r.get("private_source_v1") != "rss_adjusted":
            return None
        mapped = r.get("mapped_peak_v1_gib")
        return None if mapped is None else float(mapped)

    @staticmethod
    def _private_peak(r: dict[str, Any]) -> float | None:
        """A row's private peak when the source is adjusted or sampled-only. A sampled-only peak
        is usable only at a level that also has an adjusted mapped figure (the caller checks)."""
        if r.get("private_source_v1") not in ("rss_adjusted", "sampled_only"):
            return None
        peak = r.get("private_peak_v1_gib")
        return None if peak is None else float(peak)

    def _forget_adjusted_flag(self) -> None:
        """Drop the cached adjusted-figure flag on this history and on each workload view.

        The flag is a bool. A view is a shallow copy, so it keeps whatever value it had
        when the parent advances unless this clears it too. The view's private fits stay:
        a fit is rebuilt when the version of the runs it was made from changes, and a fit
        whose runs did not change is left. `_peaks` and `_checkout_cache` are the parent's
        dicts; the copy does not own them."""
        self._has_adjusted = None
        for view in self._identity_views.values():
            view._has_adjusted = None

    def _history_has_adjusted(self) -> bool:
        """Whether this history holds an `rss_adjusted` mapped figure.

        A `sampled_only` private peak is scored only then. Cleared when rows are appended or
        dropped (`advance`)."""
        if self._has_adjusted is None:
            self._has_adjusted = any(self._adjusted_mapped(r) is not None for r in self.rows)
        return self._has_adjusted

    def _private_scored(self, r: dict[str, Any]) -> bool:
        """A row the private spread scores: a valid sample with a private peak.

        `sampled_only` counts only once the history holds an adjusted mapped figure.
        `rss_conservative` and a row with no private peak do not."""
        if not self._valid_memory_sample(r) or self._private_peak(r) is None:
            return False
        if r.get("private_source_v1") == "sampled_only" and not self._history_has_adjusted():
            return False
        return True

    def _reset_private_windows(self) -> None:
        """Empty the private-typical windows. The next lookup rebuilds them from `rows`."""
        self._private_exact_peaks: dict[str, deque[float]] = {}
        self._private_exact_mapped: dict[str, bool] = {}
        self._private_fam_peaks: dict[str, deque[float]] = {}
        self._private_fam_mapped: dict[str, bool] = {}
        self._private_typ: dict[int, float | None] = {}
        self._private_anchor: int | None = None
        self._private_folded = 0
        self._private_dirty = False
        self._global_private: tuple[tuple[Any, ...], tuple[float, int, float] | None] | None = None

    def _fold_private_rows(self, rows: list[dict[str, Any]]) -> None:
        """Fold `rows` into the private windows, in order, each scored from the rows before it.

        The same rule as `shard_private_profile`: the memory key's own last 20 non-censored
        private peaks when that key already has an adjusted mapped figure, else the family's
        when it has one and at least three such peaks, else none (the row is not scored).
        The median is floored at 0.25 GiB and rounded to 3 decimals, as the planned typical is.
        A row filed under both an exact key and a workload key updates both. `typ_gib` is
        left alone: it is the combined reservation's planned typical."""
        exact_peaks = self._private_exact_peaks
        exact_mapped = self._private_exact_mapped
        fam_peaks = self._private_fam_peaks
        fam_mapped = self._private_fam_mapped
        out = self._private_typ
        for r in rows:
            key = self.memory_key(r)
            fam = r["key_family"]
            ep = exact_peaks.get(key)
            if exact_mapped.get(key) and ep:
                typical: float | None = max(0.25, round(float(statistics.median(ep)), 3))
            else:
                fp = fam_peaks.get(fam)
                if fam_mapped.get(fam) and fp is not None and len(fp) >= 3:
                    typical = max(0.25, round(float(statistics.median(fp)), 3))
                else:
                    typical = None
            out[id(r)] = typical
            peak, mapped = self._private_contribution(r)
            if peak is None and not mapped:
                continue
            for k in self._exact_keys(r):
                if peak is not None:
                    exact_peaks.setdefault(k, deque(maxlen=20)).append(peak)
                if mapped:
                    exact_mapped[k] = True
            if peak is not None:
                fam_peaks.setdefault(fam, deque(maxlen=20)).append(peak)
            if mapped:
                fam_mapped[fam] = True

    def _rebuild_private_typicals(self) -> None:
        """Rebuild the private windows from every current row."""
        self._private_exact_peaks = {}
        self._private_exact_mapped = {}
        self._private_fam_peaks = {}
        self._private_fam_mapped = {}
        self._private_typ = {}
        self._fold_private_rows(self.rows)
        self._private_anchor = id(self.rows[0]) if self.rows else None
        self._private_folded = len(self.rows)
        self._private_dirty = False
        self.private_spread.clear()

    def _private_contribution(self, r: dict[str, Any]) -> tuple[float | None, bool]:
        """The peak and adjusted-mapped bit this row adds to a private window.

        A row that is not a valid sample, a censored peak, and a source other than
        adjusted or sampled-only add nothing. Dropping such a row leaves every later
        typical as a history of the rows still held would plan it."""
        if not self._valid_memory_sample(r):
            return None, False
        peak = None if self._censored(r) else self._private_peak(r)
        return peak, self._adjusted_mapped(r) is not None

    def _advance_private(self, dropped: list[dict[str, Any]], appended: list[dict[str, Any]]) -> None:
        """Fold `appended` and release `dropped` on this history and on each kept identity view.

        A dropped row that added a private peak or an adjusted mapped figure was in the
        prior of later rows, so the next lookup rebuilds. Any other drop leaves the windows."""
        self._advance_private_self(dropped, appended)
        for view in self._identity_views.values():
            view._advance_private_self(dropped, appended)

    def _advance_private_self(self, dropped: list[dict[str, Any]], appended: list[dict[str, Any]]) -> None:
        if self._private_anchor is None:
            return
        expected = len(self.rows) - len(appended) + len(dropped)
        contributed = any(self._private_contribution(r) != (None, False) for r in dropped)
        if contributed or self._private_folded != expected:
            # A contributing row was in the prior of later rows. Their typicals are not
            # the ones a history of the rows still held would plan, so the windows are rebuilt.
            self._private_dirty = True
            return
        for r in dropped:
            self._private_typ.pop(id(r), None)
        if appended:
            self._fold_private_rows(appended)
        self._private_folded = len(self.rows)
        self._private_anchor = id(self.rows[0]) if self.rows else None

    def _sync_private_typicals(self) -> None:
        """Rebuild when a drop invalidated the windows. An append was folded in `advance`."""
        rows = self.rows
        if (self._private_dirty or self._private_anchor is None
                or self._private_folded != len(rows)
                or (rows and self._private_anchor != id(rows[0]))):
            self._rebuild_private_typicals()

    def _planned_private_typical(self, row: dict[str, Any]) -> float | None:
        """The private typical reconstructed for `row` (`MemSpread`'s score baseline).

        New rows are folded when they are appended. A drop of a row that added a private
        peak or an adjusted mapped figure rebuilds on the next lookup; a drop of any other
        row leaves the windows. A row with no prior typical returns None and is not scored."""
        self._sync_private_typicals()
        return self._private_typ.get(id(row))

    def _private_spread(self, key_exact: str, key_family: str) -> Fit | None:
        """The private-peak spread, the same chain as `mem_spread`: the command shrunk to its
        family, the family to the global private fit. None while that global fit has too few
        scored runs. The global fit is the shrinkage prior only; it does not qualify a shard."""
        global_fit = self.private_spread.global_fit(self.rows, self._private_scored)
        if global_fit[1] is None:
            return None
        family = self.private_spread.family_fit(
            key_family, self._by_family.get(key_family), global_fit, self._private_scored)
        if family[1] is None:
            return None
        return self.private_spread.command_fit(
            key_exact, self._by_exact.get(key_exact), family, self._private_scored)

    def _level_private(self, rows: list[dict[str, Any]]) -> tuple[list[float], float] | None:
        """The last 20 non-censored private peaks of one level and that level's largest adjusted
        mapped size, or None when the level has no adjusted mapped figure or no such peak."""
        valid = [r for r in rows if self._valid_memory_sample(r)]
        mapped = [m for r in valid if (m := self._adjusted_mapped(r)) is not None]
        if not mapped:
            return None
        peaks = [p for r in valid if not self._censored(r) and (p := self._private_peak(r)) is not None]
        if not peaks:
            return None
        return peaks[-20:], max(mapped)

    def _global_private_level(self) -> tuple[float, int, float] | None:
        """The global private level `(typical, n, mapped)`: of the last `W_ALL` non-censored
        private peaks of all commands (rows the private spread scores, `_private_scored`), `n`
        of them, the median (floored at 0.25 GiB and rounded to 3 decimals, as a level's typical
        is), and the largest adjusted mapped size of the rows read; None with fewer than three
        such peaks or no adjusted mapped figure among them.

        Read up to the run the global private fit was made at (`MemSpread.global_fit`) and
        kept under that fit's version, so it is made again with the fit, once per
        `GLOBAL_EVERY` runs recorded: a scan back from that run to its `W_ALL`-th peak."""
        version = self.private_spread.global_fit(self.rows, self._private_scored)[0]
        got = self._global_private
        if got is not None and got[0] == version:
            return got[1]
        upto = version[0]
        peaks: list[float] = []
        mapped: float | None = None
        for r in reversed(self.rows):
            if upto is not None and run_id(r) > upto:
                continue
            if not self._private_scored(r):
                continue
            m = self._adjusted_mapped(r)
            if m is not None and (mapped is None or m > mapped):
                mapped = m
            if not self._censored(r):
                peaks.append(float(self._private_peak(r)))  # type: ignore[arg-type]
                if len(peaks) >= W_ALL:
                    break
        level = (None if mapped is None or len(peaks) < 3
                 else (max(0.25, round(float(statistics.median(peaks)), 3)), len(peaks), mapped))
        self._global_private = (version, level)
        return level

    def shard_private_profile(self, spec: dict[str, Any]) -> tuple[float, float, str, float] | None:
        """`(typical, upper, source, mapped)` when private admission can reserve this shard,
        else None (keep today's combined reservation and add no tree charge).

        Off unless `private_memory_admission` is set. The profile itself is
        `private_admission_profile`, which a start records even then."""
        if not self.cfg.private_memory_admission:
            return None
        return self.private_admission_profile(spec)

    def private_admission_profile(self, spec: dict[str, Any]) -> tuple[float, float, str, float] | None:
        """`(typical, upper, source, mapped)` for `spec`, whether or not admission uses it.

        The levels are ordered, exact > family > global, and the first that qualifies is the
        command's, whether or not it has a completed run of its own. The private typical and
        the mapped expectation come from the same level: the command's own runs when those include an adjusted mapped figure, else its family's when the family
        has one and at least three private peaks, else the global level's
        (`_global_private_level`). The upper bound is that typical under the
        private spread (`_private_spread`): the same exceedance target as the combined
        reservation, with the order statistic only once the command's own window defines one.
        For a command with no scored run of its own or of its family that spread is the global
        private fit. Each past run is scored against the private typical that the exact or
        family rule would have planned from earlier peaks, not against the stored combined
        `typ_gib`. No private spread fit, and the profile is None. The bound is at least the
        command's censored private floor (`censored_private_floor_gib`), whichever level
        qualifies."""
        key = self.memory_key(spec)
        exact = self._level_private(self._by_exact.get(key, []))
        family = None if exact is not None else self._level_private(self._by_family.get(spec["key_family"], []))
        if exact is not None or (family is not None and len(family[0]) >= 3):
            peaks, mapped = exact if exact is not None else family  # type: ignore[misc]
            typical = max(0.25, round(float(statistics.median(sorted(peaks))), 3))
            source = f"{'exact' if exact is not None else 'family'}({len(peaks)})"
        else:
            level = self._global_private_level()
            if level is None:
                return None
            typical, n, mapped = level
            source = f"global({n})"
        fit = self._private_spread(key, spec["key_family"])
        if fit is None:
            return None
        cap = self.mem_cap_gib(spec["key_exact"], spec["key_family"], spec.get("mem_cap_gib"))
        reserved = max(typical, min(self.private_spread.reservation_gib(typical, fit), cap))
        return typical, max(typical, round(reserved, 3), self.censored_private_floor_gib(spec)), source, mapped

    def private_shadow(self, spec: dict[str, Any], actual_bound_gib: float,
                       actual_src: str | None) -> dict[str, Any]:
        """The private reservation a start would have used, beside the one it did use.

        Recorded on every start while `private_memory_admission` is off, so a replay can see
        the decision admission did not apply. `status` is `reserved` when the level qualifies
        and there is a charge key (`checkout.charge_key`: the git checkout, else the job
        workspace); otherwise `unavailable`. `checkout` records that key. A missing profile
        leaves the private numbers None; no charge key leaves `checkout` None. The flag does
        not change this. `bound_gib` is the private spread capped by `actual_bound_gib`: a
        private peak cannot exceed the overall peak, and the reservation this start used
        is an upper bound on that peak. The typical is the private median, not that cap."""
        profile = self.private_admission_profile(spec)
        _git, checkout = charge_key(spec.get("cwd"), spec.get("workspace"), self._checkout_cache)
        typical = bound = source = mapped = None
        if profile is not None:
            typical, bound, source, mapped = profile
            bound = min(float(bound), float(actual_bound_gib))
        return {
            "status": "reserved" if profile is not None and checkout is not None else "unavailable",
            "typical_gib": typical,
            "bound_gib": bound,
            "source": source,
            "checkout": checkout,
            "mapped_gib": mapped,
            "actual_bound_gib": actual_bound_gib,
            "actual_src": actual_src,
        }

    def typical_s(self, key_exact: str, key_family: str) -> float | None:
        """Median wall time of the last successful runs of this command, else of its family
        (3 or more); None without such history."""
        exact_ok = [float(r["wall_s"]) for r in self._by_exact.get(key_exact, [])[-20:] if int(r["exit_code"]) == 0]
        if exact_ok:
            return max(1.0, float(statistics.median(exact_ok)))
        fam_ok = [float(r["wall_s"]) for r in self._by_family.get(key_family, [])[-20:] if int(r["exit_code"]) == 0]
        if len(fam_ok) >= 3:
            return max(1.0, float(statistics.median(fam_ok)))
        return None

    def _standard_rows(self, key_exact: str, key_family: str) -> list[dict[str, Any]]:
        """The last successful runs of this command, else of its family, when there are 3 or
        more of them; the runs its standards are measured on."""
        rows = [r for r in self._by_exact.get(key_exact, []) if int(r["exit_code"]) == 0][-20:]
        if not rows:
            rows = [r for r in self._by_family.get(key_family, []) if int(r["exit_code"]) == 0][-20:]
        return rows if len(rows) >= 3 else []

    def standard_s(self, key_exact: str, key_family: str) -> float | None:
        """The command's undisturbed duration: the 25th percentile of the wall time of its
        recent successful runs (see `_standard_rows`), or None."""
        walls = sorted(float(r["wall_s"]) for r in self._standard_rows(key_exact, key_family))
        if not walls:
            return None
        return walls[max(0, math.ceil(0.25 * len(walls)) - 1)]

    def standard_cpu_s(self, key_exact: str, key_family: str) -> float | None:
        """The CPU seconds a run of the command takes: the median of `mean_cores * wall_s` over
        the runs `standard_s` is measured on, or None (also when it is not positive)."""
        rows = self._standard_rows(key_exact, key_family)
        if not rows:
            return None
        cpu = float(statistics.median(float(r["mean_cores"]) * float(r["wall_s"]) for r in rows))
        return cpu if cpu > 0 else None

    def expected_s(self, key_exact: str, key_family: str, declared_s: float) -> float:
        learned = self.typical_s(key_exact, key_family)
        return learned if learned is not None else max(1.0, float(declared_s))

    def mean_cores(self, key_exact: str, key_family: str, declared_cores: float) -> float:
        exact = [float(r["mean_cores"]) for r in self._by_exact.get(key_exact, [])[-20:] if float(r["mean_cores"]) > 0]
        if exact:
            return max(0.25, float(statistics.mean(exact)))
        fam = [float(r["mean_cores"]) for r in self._by_family.get(key_family, [])[-20:] if float(r["mean_cores"]) > 0]
        if len(fam) >= 3:
            return max(0.25, float(statistics.mean(fam)))
        return max(0.25, float(declared_cores))

    def shard_estimate(self, spec: dict[str, Any]) -> tuple[float, float]:
        """(expected seconds, cores) of a run of the shard `spec`: what its history says, with
        the declared values for a command without one. The scheduler plans a candidate with it and
        the dispatcher sums the waiting work with it (`queue busy`): one estimate for both."""
        return (self.expected_s(spec["key_exact"], spec["key_family"], spec["expected_s"]),
                self.mean_cores(spec["key_exact"], spec["key_family"], spec["cores"]))

    def exact_runs(self, key_exact: str) -> int:
        """How many runs of this command the history holds."""
        return len(self._by_exact.get(key_exact, []))

    def family_spread(self, key_family: str) -> tuple[int, int]:
        """How many runs of this family the history holds, and under how many distinct commands."""
        rows = self._by_family.get(key_family, [])
        return len(rows), len({r["key_exact"] for r in rows})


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
# Admission control (`queue busy`)
# ------------------------------------------------------------------

def waiting_core_s(jobs: list[dict[str, Any]], history: History,
                   started: set[tuple[str, str]] | frozenset[tuple[str, str]] = frozenset()) -> float:
    """The work admitted jobs have not started, in core-seconds: expected seconds x cores
    (`History.shard_estimate`) summed over every shard of a queued or running job that waits on
    `after` (`pending`) or is `ready`. Shards
    in `started` (begun this tick), cancelled shards and the shards of a job being cancelled do
    not count."""
    total = 0.0
    for job in jobs:
        if job["state"] not in ("queued", "running") or job.get("cancel_requested"):
            continue
        specs = shard_specs(job)
        cancel_shards = set(job.get("cancel_shards") or [])
        for sh in job["shards"]:
            sid = sh["shard_id"]
            if sh["state"] not in ("pending", "ready") or sid in cancel_shards or (job["id"], sid) in started:
                continue
            exp_s, cores = history.shard_estimate(specs[sid])
            total += exp_s * cores
    return total


def busy_after(active: bool, waiting_core_h: float, cfg: QueueConfig) -> bool:
    """Whether the queue is busy after a tick that finds `waiting_core_h` of waiting work, given
    whether it was (`active`): it becomes busy above `busy_core_h` and has room again at or below
    `room_threshold_core_h()`, so that one crossing makes one transition. Never with
    `busy_core_h` 0 (off)."""
    if cfg.busy_core_h <= 0:
        return False
    return waiting_core_h > (cfg.room_threshold_core_h() if active else cfg.busy_core_h)


# ------------------------------------------------------------------
# DAG Advancement & Memory Containment Policy
# ------------------------------------------------------------------

# ------------------------------------------------------------------
# Job placement: one host per job
# ------------------------------------------------------------------

def instance_id(build: str, host: str) -> str:
    """The shard row that runs build `build` again on `host` (LOCAL_HOST or a worker's name) for a
    shard placed there: `B@H` (`@` is in no shard id and no worker name)."""
    return f"{build}@{host}"


def instance_host(shard_id: str) -> str:
    """The host an instance row's id names."""
    return shard_id.rsplit("@", 1)[1]


# An instance row that packs build `B`'s outputs on host `H` as an archive: `B#pack@H` (`#` is in
# no shard id; `instance_host` reads it like any instance's).
PACK_MARK = "#pack@"


def pack_id(build: str, host: str) -> str:
    """The row that packs build `build`'s outputs on `host` (docs/queue.md, "Archive transfer")."""
    return f"{build}{PACK_MARK}{host}"


# An instance row that applies writer `W`'s result to the submitter's workspace, on the dispatcher's
# host: `W#apply@__local__` (docs/queue.md, "Writes and results back"; `instance_host` reads it).
APPLY_MARK = "#apply@"
APPLY_KEY = "queue-apply"


def apply_id(shard: str) -> str:
    """The row that applies writer `shard`'s result to the submitter's workspace."""
    return f"{shard}{APPLY_MARK}{LOCAL_HOST}"


def apply_spec(base: dict[str, Any], workspace: str) -> dict[str, Any]:
    """The spec of writer `base`'s apply row: one core on the dispatcher's host, the writer's
    writes as its writes (in the workspace, so it never runs beside a writer of the same paths
    there), its own command key."""
    return {**base, "id": apply_id(base["id"]), "instance_of": base["id"], "kind": "task", "after": [],
            "apply": True, "cmd": ["dasteam-apply", base["id"]], "cwd": workspace, "cores": 1,
            "expected_s": 2.0, "timeout_s": None, "long": None, "requires": [], "pools": {}, "mem_gib": 0.25,
            "mem_cap_gib": None, "idempotent": True,
            "key_exact": APPLY_KEY, "key_family": APPLY_KEY, "profile": APPLY_KEY, "workload": None}


def result_writers(job: dict[str, Any]) -> dict[str, list[str]]:
    """The shards of a job with a commit whose declared writes come back as a result
    (`results`), each with those writes relative to the repository root: the tasks that declare
    writes, all inside the repository and none ignored. Empty for a job without a commit, one
    submitted before results (no `source["writes"]`), or one without builds (its writers run in
    the shared workspace)."""
    manifest = job["manifest"]
    src = manifest.get("source")
    shards = manifest.get("shards") or []
    if not isinstance(src, dict) or not isinstance(src.get("writes"), dict) or no_build_job(shards):
        return {}
    home = src.get("writes_home") or {}
    return {s["id"]: list(src["writes"][s["id"]]) for s in shards
            if s.get("kind") != "build" and s.get("writes") and s["id"] in src["writes"] and s["id"] not in home}


def after_closure(specs: dict[str, dict[str, Any]], sid: str) -> list[str]:
    """The shards `sid` comes after, directly or through others, in an order in which each comes
    after the ones it comes after (the manifest's `after` is acyclic)."""
    seen: set[str] = set()
    order: list[str] = []

    def visit(x: str) -> None:
        for d in specs.get(x, {}).get("after") or []:
            if d not in seen and d in specs:
                seen.add(d)
                visit(d)
                order.append(d)
    visit(sid)
    return order


def writes_home_wait(job: dict[str, Any], specs: dict[str, dict[str, Any]], sid: str) -> str | None:
    """Why shard `sid` may not start in the submitter's workspace yet, None when it may: a writer
    it comes after ran elsewhere and its result is not applied there (`writes-applying:W` while
    its apply row has not ended, `writes-kept:W` when it was kept: the shard runs in a checkout,
    or waits until `queue apply`)."""
    writers = result_writers(job)
    if not writers:
        return None
    rows = {s["shard_id"]: s for s in job["shards"]}
    for w in after_closure(specs, sid):
        if w not in writers:
            continue
        res = (rows.get(w) or {}).get("result")
        if not isinstance(res, dict) or not res.get("commit") or res.get("home"):
            continue
        state = (res.get("apply") or {}).get("state")
        if state == "applied":
            continue
        return f"writes-kept:{w}" if state in ("kept", "error") else f"writes-applying:{w}"
    return None


def needs_checkout(job: dict[str, Any], specs: dict[str, dict[str, Any]], sid: str) -> bool:
    """Whether shard `sid` runs on a remote host only in a checkout: it is a writer whose writes
    come back as a result, or comes after one (it sees that result applied there)."""
    writers = result_writers(job)
    return bool(writers) and (sid in writers or any(w in writers for w in after_closure(specs, sid)))


def fetch_source(via: str | None) -> str | None:
    """The host a `build_hosts` row's outputs are fetched from (`via` `fetch:<host>`), or None
    when they are built there."""
    return via[len("fetch:"):] if via and via.startswith("fetch:") else None


def archive_key(specs: dict[str, dict[str, Any]], build: str, workspace: str, source: str) -> str:
    """The archive key of build `build` made from sources of identity `source` (`archive.build_key`)."""
    sp = specs[build]
    return build_key(source, sp.get("cmd"), str(sp.get("cwd") or workspace), sp.get("writes") or [],
                     {str(k): str(v) for k, v in (sp.get("env") or {}).items()}, workspace)


def _archive_spec(base: dict[str, Any], sid: str, action: str, key: str, workspace: str,
                  **more: Any) -> dict[str, Any]:
    """The spec of a pack or fetch row of build `base` (`archive`): one core, its own command key
    (its history is its own, not the build's), the build's outputs as its writes."""
    cmd = ["dasteam-archive", action, "--key", key, "--root", workspace]
    if action == "pack":
        cmd += ["--built-from", str(more.pop("built_from")), "--",
                *sorted(os.path.relpath(os.path.normpath(w), os.path.normpath(workspace)) for w in base.get("writes") or [])]
    return {**base, "id": sid, "instance_of": base["id"], "archive": action, "cmd": cmd, "cores": 1,
            "expected_s": PACK_FIRST_S if action == "pack" else FETCH_FIRST_S, "timeout_s": None, "long": None,
            "key_exact": f"queue-archive:{action}", "key_family": f"queue-archive:{action}",
            "profile": f"queue-archive/{action}", "workload": None, **more}


def archive_row_spec(specs: dict[str, dict[str, Any]], build: str, host: str, src_host: str, workspace: str,
                     source: str) -> dict[str, Any]:
    """The row that packs build `build`'s outputs made from sources of identity `source` on
    `src_host` (`host` is `src_host`: `B#pack@S`), or that fetches them from there to `host`
    (`B@H`, after that pack)."""
    key = archive_key(specs, build, workspace, source)
    if host == src_host:
        return _archive_spec(specs[build], pack_id(build, host), "pack", key, workspace,
                             kind="task", after=[], built_from=source)
    return _archive_spec(specs[build], instance_id(build, host), "unpack", key, workspace,
                         after=[pack_id(build, src_host)])


def builds_before(specs: dict[str, dict[str, Any]], sid: str) -> frozenset[str]:
    """The builds shard `sid` comes after, directly or through other shards of any kind (`specs`:
    `shard_specs`): the outputs it needs."""
    acc: set[str] = set()
    todo = list(specs[sid].get("after") or [])
    while todo:
        d = todo.pop()
        if d in acc or d not in specs:
            continue
        if specs[d].get("kind") == "build":
            acc.add(d)
        todo.extend(specs[d].get("after") or [])
    return frozenset(acc)


def shard_specs(job: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Each of the job's shards by id: the manifest's, and the spec of each instance row `B@H`
    (`instance_of` `B`): build `B`'s, run on host `H` after the same builds (`after`). An archive
    row's spec comes from its own records alone: a pack `B#pack@H`'s from its `archive_source`, a
    fetch's from its host's `build_hosts` row (`via` `fetch:<S>`) and its `archive_source`; never
    from the source host's row, which goes when that host's outputs are lost (a pack running there
    then ends like any shard of a lost worker, and the fetch after it is built instead)."""
    specs = {s["id"]: s for s in job["manifest"]["shards"]}
    ws = str(job["manifest"].get("workspace") or "")
    rows = {(r["build_id"], r["host"]): r for r in job.get("build_hosts") or []}
    for sh in job["shards"]:
        base = sh.get("instance_of")
        if base and base in specs and APPLY_MARK in sh["shard_id"]:
            specs[sh["shard_id"]] = apply_spec(specs[base], ws)
            continue
        if not (base and base in specs and specs[base].get("kind") == "build"):
            continue
        sid, host = sh["shard_id"], instance_host(sh["shard_id"])
        src = sh.get("archive_source")
        if PACK_MARK in sid:  # it packs the outputs the build made on its host
            if src:
                specs[sid] = archive_row_spec(specs, base, host, host, ws, src)
            continue
        src_host = fetch_source((rows.get((base, host)) or {}).get("via"))
        if src_host and src:  # it fetches them from the archive `src_host` packs
            specs[sid] = archive_row_spec(specs, base, host, src_host, ws, src)
        else:
            specs[sid] = {**specs[base], "id": sid, "instance_of": base}
    return specs


def planning_spec(spec: dict[str, Any], workspace: str) -> dict[str, Any]:
    """The spec an estimate sees: the manifest shard, plus the job's workspace.

    The workspace is the mapped charge key when `cwd` is outside a checkout
    (`checkout.charge_key`). A shard that already names one is unchanged, and
    the manifest shard is not mutated."""
    if not workspace or spec.get("workspace"):
        return spec
    return {**spec, "workspace": workspace}


def home_reasons(job: dict[str, Any]) -> dict[str, str]:
    """The shards of a job that run only on the dispatcher host, by id, each with the reason: a
    build that runs or writes outside the workspace (`build-outside`: a host's copy of the
    workspace cannot hold its outputs, a Cargo target elsewhere, an artifact cache); in a job with
    builds, a shard that is no build and declares writes: in a job with a commit only one whose
    writes cannot come back as a result (`writes-outside`: a write outside the repository;
    `writes-ignored`: one the checkout's ignore rules exclude), else every one (`writes`: it runs
    where its writes land, the submitter's workspace, not a host's copy of it); and every shard
    after one of those, directly or through others (its inputs are where that one ran). A writer
    whose writes come back (`result_writers`) runs on any host with checkouts. An exclusive shard is not
    among them: only hosts that allow exclusive shards take it (`ineligible_reason`)."""
    manifest = job["manifest"]
    shards = manifest.get("shards") or []
    ws = str(manifest.get("workspace") or "")
    in_tree = not no_build_job(shards)
    src = manifest.get("source")
    by_result = isinstance(src, dict) and isinstance(src.get("writes"), dict)
    writes_home = (src.get("writes_home") or {}) if by_result else {}
    why: dict[str, str] = {}
    for s in shards:
        if s.get("kind") == "build":
            if not (paths_inside(str(s.get("cwd") or ws), ws)
                    and all(paths_inside(w, ws) for w in s.get("writes") or [])):
                why[s["id"]] = "build-outside"
        elif in_tree and s.get("writes"):
            if not by_result:
                why[s["id"]] = "writes"
            elif s["id"] in writes_home or s["id"] not in src["writes"]:
                why[s["id"]] = str(writes_home.get(s["id"]) or "writes-outside")
    by_id = {s["id"]: s for s in shards}
    changed = True
    while changed:  # the manifest's `after` is acyclic: the fixpoint is reached
        changed = False
        for s in shards:
            if s["id"] in why:
                continue
            dep = next((d for d in s.get("after") or [] if d in why and d in by_id), None)
            if dep is not None:
                why[s["id"]] = why[dep]
                changed = True
    return why


def advance_dag(job: dict[str, Any], now: float) -> list[dict[str, Any]]:
    """Advance pending shards to ready or skipped based on prerequisite states. Returns shard
    updates."""
    spec_by_id = shard_specs(job)
    st_by_id = {s["shard_id"]: s for s in job["shards"]}
    updates: list[dict[str, Any]] = []

    for sid, sh in st_by_id.items():
        if sh["state"] != "pending" or sid not in spec_by_id:
            continue
        spec = spec_by_id[sid]
        deps = spec.get("after") or []
        # A dependency without a row (a pack row of an archive fetch never made) did not run.
        dep_states = [st_by_id[d]["state"] if d in st_by_id else "skipped" for d in deps]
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


def _apply_due(sh: dict[str, Any]) -> bool:
    """Whether done writer `sh`'s result from another host waits for its apply row (`results`):
    it has no apply state yet, or the row's claim."""
    res = sh.get("result")
    if sh.get("instance_of") or sh["state"] != "done" or not isinstance(res, dict) or not res.get("commit"):
        return False
    ap = res.get("apply") or {}
    return not ap or (ap.get("state") == "applying" and ap.get("owner") == apply_id(sh["shard_id"]))


def job_terminal_state(job: dict[str, Any]) -> str | None:
    """Return terminal job state if all shards are terminal, else None. Only the manifest's own
    shards decide a job's state; an instance row (a build run again on a second host) does not,
    but a job ends only once none of them runs (the dispatcher stops them when the rest ended)."""
    states = [s["state"] for s in job["shards"] if not s.get("instance_of")]
    if not all(s in TERMINAL_SHARD_STATES for s in states):
        return None
    if any(s.get("instance_of") and s["state"] == "running" for s in job["shards"]):
        return None
    # A done writer's result is applied to the submitter's workspace before its job ends: its apply
    # row is still to come (its result is not yet claimed) or has not ended.
    if any(APPLY_MARK in s["shard_id"] and s["state"] not in TERMINAL_SHARD_STATES for s in job["shards"]):
        return None
    if any(_apply_due(s) for s in job["shards"]):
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
    items: list[tuple[float, ...]],
    *,
    pending_factor: float = 1.0,
) -> tuple[float, float, float]:
    """Statistical uncommitted memory reservation for a set of shards `(mem_gib, typical_gib, bound_gib)`
    or `(mem_gib, typical_gib, bound_gib, mean_gib)`.

    What the shards are expected to hold together is the sum of what each holds on average over
    its run. With a measured `mean_gib` that is the level expected (growth `mean - mem` adds
    linearly) and the distance from it to the bound is tail. Without one the mean is estimated
    from the typical peak, as below.

    Uncommitted expected growth (`typical - mem`) adds linearly scaled by `pending_factor`
    (peak-to-mean concurrency duty cycle; `1.0` = simultaneous peaks, `< 1.0` under cgroups +
    graceful preemption); tail uncertainty (`bound - max(mem, typical)`) adds in quadrature,
    never exceeding the deterministic linear sum so a single shard is never charged more than
    its own `bound_gib`. Each bound is its shard's peak at one quantile (`1 - mem_exceed_target`,
    `mem_spread.py`), so for independent shards the quadrature of the tails is the sum's tail at
    that quantile: the tails add with factor 1.

    Returns `(total_committed, typical_pending, tail_pending)`.
    """
    pf = max(0.0, pending_factor)
    linear = typ_sum = tail_sq = 0.0
    for item in items:
        lin_i, typ_i, tail_sq_i = _mem_terms(item, pf)
        linear += lin_i
        typ_sum += typ_i
        tail_sq += tail_sq_i
    total = _mem_total(linear, typ_sum, tail_sq)
    return total, typ_sum, max(0.0, total - typ_sum)


def _mem_terms(item: tuple[float, ...], pf: float) -> tuple[float, float, float]:
    """One shard's terms of `committed_mem_gib` (its linear bound, its expected growth and its
    squared tail), which add over shards."""
    mem, typical, bound = item[0], item[1], item[2]
    mean = item[3] if len(item) > 3 else None
    eff_bound = max(bound, typical)
    if mean is not None:
        level = min(float(mean), eff_bound)
        typ = max(0.0, level - mem)
    else:
        level = typical
        typ = pf * max(0.0, typical - mem)
    tail = max(0.0, eff_bound - max(mem, level))
    return max(0.0, eff_bound - mem), typ, tail * tail


def _mem_total(linear: float, typ_sum: float, tail_sq: float) -> float:
    """`committed_mem_gib`'s total from the summed terms."""
    return min(linear, typ_sum + math.sqrt(max(0.0, tail_sq)))


def mem_model_summary(running: list["RunningShardView"], cfg: QueueConfig) -> dict[str, Any]:
    """What admission assumed about `running` (one machine's shards), for the event log, to set
    against the memory actually in use: `used_gib` now, `peak_sum_gib` if all were at their
    typical peak at once, `mean_sum_gib` over the `mean_known` shards with a measured mean, and
    the reservation for growth (`committed_gib`)."""
    committed = _committed_with_charge(
        [r.mem_item for r in running],
        ((r.checkout, r.mapped_gib, r.mapped_resident_gib) for r in running),
        cfg.mem_pending_factor,
    )
    known = [r for r in running if r.mean_gib is not None]
    return {
        "shards": len(running),
        "used_gib": round(sum(r.mem_gib for r in running), 2),
        "peak_sum_gib": round(sum(r.eff_typical_gib for r in running), 2),
        "mean_sum_gib": round(sum(min(float(r.mean_gib), r.bound_gib) for r in known), 2),
        "mean_known": len(known),
        "committed_gib": round(committed, 2),
    }


def memory_short(headroom_gib: float, queue_mem_room_gib: float | None, cfg: QueueConfig) -> bool:
    """Whether the host or the queue's cgroup is close enough to its limit that evicting a shard
    relieves it."""
    return headroom_gib < cfg.mem_reserve_gib or (
        queue_mem_room_gib is not None and queue_mem_room_gib < cfg.mem_cgroup_reserve_gib + 2.0
    )


def reclaim_admission_backpressure(
    streak: int, headroom_gib: float, queue_mem_room_gib: float | None,
    mem_psi: dict[str, float] | None, cfg: QueueConfig,
) -> bool:
    """Gate sustained reclaim on memory shortage or sustained memory stalls.

    A file refault alone is common when reading cold mapped files and does not
    establish that admission must stop. Require two successive reclaim samples
    and either the existing low-memory signal or substantial full memory PSI.
    """
    return streak >= 2 and (
        memory_short(headroom_gib, queue_mem_room_gib, cfg)
        or (mem_psi is not None and mem_psi.get("full10", 0.0) >= 10.0)
    )


def reclaim_thrashing(
    refault_mib_s: float,
    scan_mib_s: float,
    headroom_gib: float,
    queue_mem_room_gib: float | None,
    cfg: QueueConfig,
) -> bool:
    """Whether one tick shows reclaim thrash: memory is short, reclaim is scanning for pages to
    drop, and pages it dropped are being read back. None of the three is thrash alone. A refault is
    counted when an evicted page is read back, however long ago it was evicted, so a new process
    reading cold files refaults on an idle machine; reclaim without refaults drops pages nobody
    needs again."""
    return (
        refault_mib_s >= THRASH_REFAULT_MIB_S
        and scan_mib_s >= THRASH_SCAN_MIB_S
        and memory_short(headroom_gib, queue_mem_room_gib, cfg)
    )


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

def expected_remaining_s(elapsed_s: float, expected_s: float, timeout_s: float | None) -> float:
    """The time a run `elapsed_s` into its expected `expected_s` is expected to run still. One
    already past its expected time is taken to run as long again as it has so far (a shard that
    overran its history says little about when it ends), and never past its timeout."""
    total = expected_s if elapsed_s < expected_s else 2.0 * elapsed_s
    if timeout_s:
        total = min(total, float(timeout_s))
    return max(5.0, total - elapsed_s)


@dataclass(frozen=True)
class PlanEstimate:
    """What the scheduler plans a shard with, from the queue's predictor (`Predictor.plan_estimate`):
    its typical and reserved (`bound_gib`) peak memory, the memory it holds averaged over its run
    (None: unknown), its cores and its expected seconds; `src` names the source (`default`,
    `model`, or `default (<why the model does not apply>)`) and `raw` is the model's raw roll
    (`ModelWeights.roll`) it was made from, None for the default. A running shard keeps the one
    made at its start (`Dispatcher._start_est`)."""

    typical_gib: float
    bound_gib: float
    mean_gib: float | None
    cores: float
    expected_s: float
    src: str = "default"
    raw: tuple[float, ...] | None = None
    roll_neighbours: tuple[tuple[str, ...], ...] | None = None  # workload model input, retained with the memo
    # Mapped charge when the level qualifies: the expected mapped size and the charge key
    # (the git checkout, or the job workspace when `cwd` is outside one). Both None: the
    # combined reservation, no tree charge. `src` `private` is that capped reservation,
    # used for either kind of charge key.
    mapped_gib: float | None = None
    checkout: str | None = None
    # The combined reservation this private one replaced. None: `bound_gib` is that
    # reservation (the flag is off, the level does not qualify, or there is no charge
    # key). Set, the host commits the smaller of this quadrature and the private one
    # plus the tree charge (`host_commitment`).
    combined_typical_gib: float | None = None
    combined_bound_gib: float | None = None
    combined_mean_gib: float | None = None

    def to_event(self) -> dict[str, Any]:
        """As the `start` event's `est` records it."""
        ev: dict[str, Any] = {"src": self.src, "typical": self.typical_gib, "bound": self.bound_gib,
                              "mean": self.mean_gib, "cores": self.cores, "expected_s": self.expected_s,
                              "raw": None if self.raw is None else list(self.raw)}
        if self.mapped_gib is not None:
            ev["mapped"] = self.mapped_gib
        if self.checkout is not None:
            ev["checkout"] = self.checkout
        if self.combined_bound_gib is not None:
            ev["combined_typical"] = self.combined_typical_gib
            ev["combined_bound"] = self.combined_bound_gib
            ev["combined_mean"] = self.combined_mean_gib
        return ev

    @classmethod
    def from_event(cls, est: Any) -> PlanEstimate | None:
        """The estimate a `start` event's `est` recorded, None for one that does not parse."""
        try:
            mean, raw, mapped = est.get("mean"), est.get("raw"), est.get("mapped")
            combined_bound, combined_mean = est.get("combined_bound"), est.get("combined_mean")
            combined_typical = est.get("combined_typical")
            return cls(typical_gib=float(est["typical"]), bound_gib=float(est["bound"]),
                       mean_gib=None if mean is None else float(mean), cores=float(est["cores"]),
                       expected_s=float(est["expected_s"]), src=str(est.get("src") or "default"),
                       raw=None if raw is None else tuple(float(v) for v in raw),
                       mapped_gib=None if mapped is None else float(mapped),
                       checkout=None if est.get("checkout") is None else str(est.get("checkout")),
                       combined_typical_gib=None if combined_typical is None else float(combined_typical),
                       combined_bound_gib=None if combined_bound is None else float(combined_bound),
                       combined_mean_gib=None if combined_mean is None else float(combined_mean))
        except (AttributeError, KeyError, TypeError, ValueError):
            return None


def _apply_private_plan(
    history: History, spec: dict[str, Any], typical: float, bound: float,
    mean: float | None, src: str,
) -> tuple[float, float, float | None, str, float | None, str | None]:
    """`(typical, bound, mean, src, mapped, charge key)` after private admission.

    The combined numbers stand when the flag is off, the level does not qualify, or
    there is no charge key. A qualifying level with a charge key (the git checkout,
    else the job workspace) takes the private reservation, capped by this combined
    `bound`, and the tree charge on that key. The kind of key does not change the rule."""
    private = private_plan_memory(history, spec, bound)
    if private is None:
        return typical, bound, mean, src, None, None
    p_typical, p_bound, p_mean, mapped, charge = private
    return p_typical, p_bound, p_mean, "private", mapped, charge


def model_plan_estimate(pred: Any, raw: Any, spec: dict[str, Any], history: History) -> PlanEstimate:
    """The plan estimate from the model's calibrated roll `pred` (a P: memory, memory high, CPU, CPU
    high, remaining s, remaining high s, peak, peak high) made of its raw roll `raw`: the typical
    peak P[6] and as the reservation the command's spread on it (`History.shard_reservation_gib`;
    the calibrated high peak P[7] while `history` has no spread), floored as History floors them
    (typical >= 0.25, reservation >= max(0.5, typical)), then the declaration (`declared_mem_gib`,
    a measured estimate); the mean memory P[0], the cores P[2] and the expected seconds P[4].
    Private admission, when the level qualifies and there is a charge key, replaces those
    memory numbers and caps that reservation by this combined bound: the model was fitted
    to combined peaks, and a private peak cannot exceed the overall peak. The charge key is
    the git checkout, or the job workspace when `cwd` is outside one. Cores and expected
    seconds stay the model's."""
    if history.cfg.memory_predictor == "history":
        typical, bound, _ = history.shard_mem_profile_gib(spec)
        mean = history.mem_mean_gib(history.memory_key(spec), spec["key_family"])
        src = "model (history memory)"
    else:
        typical = max(0.25, float(pred[6]))
        reserved = history.shard_reservation_gib(spec, typical)
        bound = max(0.5, typical, float(pred[7]) if reserved is None else reserved)
        typical, bound, _ = declared_mem_gib(typical, bound, "model", spec.get("mem_gib"))
        bound = max(bound, history.censored_floor_gib(spec))
        mean = float(pred[0])
        src = "model"
    combined_typical, combined_bound, combined_mean = typical, bound, mean
    typical, bound, mean, src, mapped, charge = _apply_private_plan(
        history, spec, typical, bound, mean, src)
    split = src == "private"
    return PlanEstimate(typical_gib=typical, bound_gib=bound, mean_gib=mean, cores=float(pred[2]),
                        expected_s=float(pred[4]), src=src, raw=tuple(float(v) for v in raw),
                        mapped_gib=mapped, checkout=charge,
                        combined_typical_gib=combined_typical if split else None,
                        combined_bound_gib=combined_bound if split else None,
                        combined_mean_gib=combined_mean if split else None)


def private_plan_memory(
    history: History, spec: dict[str, Any], combined_bound_gib: float,
) -> tuple[float, float, float | None, float, str] | None:
    """Private admission for one start, or None when it does not apply.

    Returns `(typical, bound, mean, mapped, charge_key)` when the flag is on, the
    level qualifies, and there is a charge key. The key is the git checkout of `cwd`,
    or the job workspace when `cwd` is outside one (`checkout.charge_key`). `bound` is
    the private spread after the shard's declaration, then the minimum of that and
    `combined_bound_gib` (the combined reservation of this same start). The caller
    reserves that bound and charges `mapped` once on `charge_key`. None keeps the
    combined reservation and adds no tree charge: the flag is off, the level does
    not qualify, or there is neither a checkout nor a workspace."""
    profile = history.shard_private_profile(spec)
    if profile is None:
        return None
    typical, upper, source, mapped = profile
    _git, charge = charge_key(spec.get("cwd"), spec.get("workspace"), history._checkout_cache)
    if charge is None:
        return None
    typical, bound, _ = declared_mem_gib(typical, upper, source, spec.get("mem_gib"))
    bound = max(bound, history.censored_private_floor_gib(spec))
    bound = min(bound, float(combined_bound_gib))
    mean = history.mem_mean_gib(history.memory_key(spec), spec["key_family"])
    return typical, bound, mean, mapped, charge


def default_plan_estimate(history: History, spec: dict[str, Any]) -> PlanEstimate:
    """The default predictor's plan estimate: the History lookups the scheduler has always planned
    with (`shard_mem_profile_gib`, `mem_mean_gib`, `shard_estimate`). With private admission on
    and a charge key, the memory fields are that level's private reservation capped by this
    combined bound, and the mapped files are charged once on the key."""
    exp_s, cores = history.shard_estimate(spec)
    typical, bound, _ = history.shard_mem_profile_gib(spec)
    mean = history.mem_mean_gib(history.memory_key(spec), spec["key_family"])
    combined_typical, combined_bound, combined_mean = typical, bound, mean
    typical, bound, mean, src, mapped, charge = _apply_private_plan(
        history, spec, typical, bound, mean, "default")
    split = src == "private"
    return PlanEstimate(typical_gib=typical, bound_gib=bound, mean_gib=mean, cores=cores,
                        expected_s=exp_s, src=src, mapped_gib=mapped, checkout=charge,
                        combined_typical_gib=combined_typical if split else None,
                        combined_bound_gib=combined_bound if split else None,
                        combined_mean_gib=combined_mean if split else None)


def _mem_commitment_item(
    mem: float, typical: float, bound: float, mean: float | None,
    combined_typical: float | None, combined_bound: float | None, combined_mean: float | None,
) -> tuple[float, ...]:
    """One shard for `host_commitment`.

    The first four fields are the reservation admission holds (the private one when
    it replaced the combined). The typical is `min(typical, bound)`, so a cap below
    the median is not lifted by `max(bound, typical)`. When `combined_bound` is set,
    the next three are today's combined reservation of the same start."""
    priv_typ = min(typical, bound)
    if combined_bound is None:
        return (mem, priv_typ, bound, mean)
    comb_typ = typical if combined_typical is None else combined_typical
    return (mem, priv_typ, bound, mean, min(comb_typ, combined_bound), combined_bound, combined_mean)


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
    worker: str | None = None
    mean_gib: float | None = None  # measured time-averaged memory of this command, if known
    # Private admission: the charge key (git checkout, or the job workspace when cwd is
    # outside one; already prefixed for a host-tree copy), the expected mapped size frozen
    # at start, and the largest mapped size resident now. `mapped_gib` None: no tree charge.
    checkout: str | None = None
    mapped_gib: float | None = None
    mapped_resident_gib: float = 0.0
    # The combined reservation, when `bound_gib` is the private one. None: `bound_gib`
    # is the combined reservation.
    combined_typical_gib: float | None = None
    combined_bound_gib: float | None = None
    combined_mean_gib: float | None = None
    # Where this run's writes land: the shared workspace (`home`) or its job's tree on `worker`.
    tree: str = "home"

    @property
    def eff_typical_gib(self) -> float:
        if self.typical_gib is None:
            return self.bound_gib
        return min(self.typical_gib, self.bound_gib)

    @property
    def mem_item(self) -> tuple[float, ...]:
        """This shard for `host_commitment`."""
        return _mem_commitment_item(
            self.mem_gib, self.eff_typical_gib, self.bound_gib, self.mean_gib,
            self.combined_typical_gib, self.combined_bound_gib, self.combined_mean_gib,
        )

    def remaining_s(self, now: float) -> float:
        """The time it is expected to run still (`expected_remaining_s`)."""
        return expected_remaining_s(max(0.0, now - self.started_at), self.expected_s, self.timeout_s)

    def write_scope(self) -> WriteScope:
        """The tree this running shard writes, including the identity of a private host-tree copy."""
        if self.tree == "host" and self.worker is not None:
            return ("host", self.job_id, self.worker)
        return WORKSPACE_WRITE_SCOPE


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
    worker: str | None = None
    mean_gib: float | None = None  # measured time-averaged memory of this command, if known
    # The host it may start on (LOCAL_HOST or a worker's name): its job's when the job is bound
    # (`jobs.host`), else None until the plan's placement pass sets the host it chose this tick.
    target: str | None = None
    # Why it may run only on the local host (`home_reasons`), or None.
    home: str | None = None
    # Why it may not start on the local host yet (`writes_home_wait`), or None.
    home_wait: str | None = None
    # It runs on a remote host only in a checkout (`needs_checkout`).
    needs_checkout: bool = False
    # On a remote worker it runs in that worker's copy of the workspace (its job has builds); the
    # shard of a job that names no build runs in the shared workspace.
    in_tree: bool = True
    # The capabilities it requires (its `requires`): it runs only on a host that has every one.
    requires: frozenset[str] = frozenset()
    # The host its job is pinned to (`manifest["pin"]`, as a placement name: `LOCAL_HOST` for the
    # dispatcher's), or None: it is placed only there.
    pin: str | None = None
    # The workers whose copy of its job's workspace could not be used (`jobs.tree_unusable`).
    tree_unusable: frozenset[str] = frozenset()
    # The placement pass's choice for it, for the start event: host, predicted start, run and
    # finish there, and each eligible host's predicted finish.
    placed: dict[str, Any] | None = field(default=None, repr=False, compare=False)
    tree: str = "home"  # where it runs once placed: `home` (the workspace) or `host`
    est: PlanEstimate | None = None  # the estimate its fields hold, which its start records
    # The estimate on each worker (by name), asked lazily at its first use and kept for the plan:
    # None, the one `est` for every worker.
    estimator: Callable[[str | None], PlanEstimate] | None = field(default=None, repr=False, compare=False)
    _on: dict[str | None, PlanEstimate] = field(default_factory=dict, repr=False, compare=False)

    @property
    def mem_item(self) -> tuple[float, ...]:
        """This shard, not yet started, for `host_commitment`.

        The typical commitment sees is `min(typical, bound)`, as a running shard's
        `eff_typical_gib`. The private reservation can cap the bound below the private
        median; commitment must not lift it back with `max(bound, typical)`."""
        est = self.est
        return _mem_commitment_item(
            0.0, self.typical_gib, self.bound_gib, self.mean_gib,
            None if est is None else est.combined_typical_gib,
            None if est is None else est.combined_bound_gib,
            None if est is None else est.combined_mean_gib,
        )

    def est_on(self, worker: str | None) -> PlanEstimate:
        """Its estimate on `worker`."""
        if self.estimator is None:
            assert self.est is not None
            return self.est
        got = self._on.get(worker)
        if got is None:
            got = self._on[worker] = self.estimator(worker)
        return got

    def item_on(self, worker: str | None) -> tuple[float, ...]:
        """This shard, not yet started on `worker`, for `host_commitment`."""
        e = self.est_on(worker)
        return _mem_commitment_item(
            0.0, e.typical_gib, e.bound_gib, e.mean_gib,
            e.combined_typical_gib, e.combined_bound_gib, e.combined_mean_gib,
        )

    def write_scope(self, host: str | None = None) -> WriteScope:
        """Where this candidate writes on `host` (its placement when omitted)."""
        landing = self.target if host is None else host
        if self.in_tree and landing not in (None, LOCAL_HOST):
            return ("host", self.job_id, landing)
        return WORKSPACE_WRITE_SCOPE

    def place(self, worker: str | None) -> None:
        """Hold its estimate on `worker` in its fields: it starts there."""
        e = self.est_on(worker)
        self.est = e
        self.typical_gib, self.bound_gib, self.mean_gib = e.typical_gib, e.bound_gib, e.mean_gib
        self.need_cores, self.expected_s = e.cores, e.expected_s

    def start_estimate(self, bound_gib: float) -> PlanEstimate:
        """The estimate it starts with: its fields, reserving `bound_gib`, from the source of `est`.

        The mapped size and checkout come from `est` as well, so a started shard keeps the tree
        charge frozen at admission."""
        est = self.est
        return PlanEstimate(typical_gib=self.typical_gib, bound_gib=bound_gib, mean_gib=self.mean_gib,
                            cores=self.need_cores, expected_s=self.expected_s,
                            src=est.src if est is not None else "default",
                            raw=est.raw if est is not None else None,
                            mapped_gib=None if est is None else est.mapped_gib,
                            checkout=None if est is None else est.checkout,
                            combined_typical_gib=None if est is None else est.combined_typical_gib,
                            combined_bound_gib=None if est is None else est.combined_bound_gib,
                            combined_mean_gib=None if est is None else est.combined_mean_gib)


@dataclass
class WorkerView:
    """Capacity snapshot of one execution host (local dispatcher or a remote `queue worker`)."""

    name: str
    accepts: frozenset[str] = frozenset({"task"})
    allow_exclusive: bool = False
    is_local: bool = False
    host_trees: bool = False  # it keeps per-job copies of the workspace (`queue worker --host-trees`)
    checkouts: bool = False  # it runs a job with a commit in a checkout of it (a git URL, `checkouts`)
    cpu_budget: float = 1.0
    cpu_used: float = 0.0
    avail_room_gib: float = 0.0
    running: list[RunningShardView] = field(default_factory=list)
    backpressure: str | None = None
    max_starts: int | None = None  # None => inherit cfg.max_starts_per_tick; 0 => unlimited
    # The capabilities its probes found (`capabilities.host_set`); empty until they have run.
    capabilities: frozenset[str] = frozenset()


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
    # The hosts (worker names) draining for a waiting exclusive shard this tick.
    draining: list[str | None] = field(default_factory=list)
    # The jobs bound this tick (a shard of theirs starts in it; only a job placed as one unit):
    # job id -> {"host", "wait_s" and "run_s" (its predicted start and duration there),
    # "finish_s" (each eligible host's)}.
    placements: dict[str, dict[str, Any]] = field(default_factory=dict)
    # For the log only (no decision reads it): per host, the ready shards it could take, and why
    # each of the others did not start there (`_host_waits_summary`).
    host_waits: dict[str, Any] = field(default_factory=dict)
    # The builds this tick's placements need on a host that has not got their outputs and is not
    # building them (only with `plan(host_builds=...)`): each `(job id, build shard id, host)` once.
    host_builds: list[tuple[str, str, str]] = field(default_factory=list)
    # The ready shards that can never start: a build they need failed on every host that may run
    # them (`host_builds` "failed"); each `(job id, shard id)`, its reason `host-build-failed`.
    build_failed: list[tuple[str, str]] = field(default_factory=list)
    # Of `host_builds`, those that come by archive (only with `plan(fetch_from=...)`): `(job id,
    # build shard id, host)` -> the host whose outputs are packed. Not named: built there.
    fetch: dict[tuple[str, str, str], str] = field(default_factory=dict)
    # The packs this tick's fetches need that are not packed nor asked for: each `(job id, build
    # shard id, source host)` once.
    packs: list[tuple[str, str, str]] = field(default_factory=list)
    # Each ready shard placed this tick: (job id, shard id) -> its placement (`CandidateShard.placed`,
    # or its unit's for a job placed as one unit).
    placed: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)


def _pool_conflict(
    cand_pools: dict[str, int],
    running_pools: dict[str, int],
    cfg: QueueConfig,
    *,
    host_running_count: int | None = None,
    host_exclusive: int = 0,
) -> str | None:
    """Pool conflict of a candidate. Named pools are global (`running_pools` sums all workers);
    `exclusive` is per host: given the considered worker's running shard count and its running
    exclusive units, an exclusive shard needs that host empty and a running one blocks only its
    own host. With `host_running_count` omitted, only the global pools are checked."""
    if host_running_count is not None:
        if cand_pools.get("exclusive", 0) > 0 and host_running_count > 0:
            return "pool:exclusive"
        if host_exclusive > 0:
            return "pool:exclusive"
    for pname, need in cand_pools.items():
        if pname == "exclusive":
            continue
        cap = cfg.pools.get(pname, 1)
        if running_pools.get(pname, 0) + need > cap:
            return f"pool:{pname}"
    return None


def _item_sides(item: tuple[float, ...]) -> tuple[tuple[float, ...], tuple[float, ...], bool]:
    """`(stage-2 item, today's combined item, split)`.

    A short item is both: it is the combined reservation, or a private one whose
    combined bound was not recorded. The split is what lets the host take the minimum."""
    if len(item) >= 7:
        return (item[0], item[1], item[2], item[3]), (item[0], item[4], item[5], item[6]), True
    return item, item, False


def _smaller_commitment(today: float, stage2: float, *, split: bool) -> float:
    """The memory the host commits.

    Without a private split, `stage2` is the reservation plus the tree charge.
    With a split, `today` is the quadrature of the combined reservations (no tree
    charge: that bound already contains the mapped files) and `stage2` is the
    quadrature of the private reservations plus one charge per key. Both are upper
    bounds of the same host memory, so the host takes the smaller and stage 2
    never commits more than today."""
    if not split:
        return stage2
    return min(today, stage2)


def host_commitment(
    items: list[tuple[float, ...]],
    parts: Any,
    pending_factor: float,
) -> tuple[float, float, float]:
    """`(committed, typical pending, tail pending)` from `_smaller_commitment`.

    The pending pair is the side the host committed. The tree charge is in
    `committed` only, as `mapped_tree_charge` adds it, and is not scaled by
    `pending_factor`."""
    stage2_items: list[tuple[float, ...]] = []
    today_items: list[tuple[float, ...]] = []
    split = False
    for item in items:
        stage2, today, item_split = _item_sides(item)
        stage2_items.append(stage2)
        today_items.append(today)
        split = split or item_split
    stage2, stage2_typ, stage2_tail = committed_mem_gib(stage2_items, pending_factor=pending_factor)
    stage2 += mapped_tree_charge(parts)
    if not split:
        return stage2, stage2_typ, stage2_tail
    today, today_typ, today_tail = committed_mem_gib(today_items, pending_factor=pending_factor)
    if stage2 < today:
        return stage2, stage2_typ, stage2_tail
    return today, today_typ, today_tail


def _committed_with_charge(
    items: list[tuple[float, ...]],
    parts: Any,
    pending_factor: float,
) -> float:
    """`host_commitment`'s committed memory."""
    return host_commitment(items, parts, pending_factor)[0]


def _check_admission(
    cand: CandidateShard,
    *,
    cpu_avail: float,
    avail_room_gib: float,
    active_mem_items: list[tuple[float, ...]],
    active_writes: list[tuple[WriteScope, list[str]]],
    running_pools: dict[str, int],
    total_running_count: int,
    cfg: QueueConfig,
    cand_write_scope: WriteScope,
    worker_running_count: int | None = None,
    worker_exclusive: int = 0,
    worker: str | None = None,
    mapped_parts: list[tuple[str | None, float | None, float]] | None = None,
    cand_part: tuple[str | None, float | None, float] | None = None,
) -> str | None:
    """Why `cand` may not start on `worker` (its estimate there), None when it may.
    The mapped charge of `mapped_parts` plus `cand_part` is added to the committed memory,
    linearly, and is not scaled by the pending factor."""
    w_count = total_running_count if worker_running_count is None else worker_running_count
    pool_why = _pool_conflict(
        cand.spec.get("pools") or {},
        running_pools,
        cfg,
        host_running_count=w_count,
        host_exclusive=worker_exclusive,
    )
    if pool_why:
        return pool_why
    if cand.spec.get("writes"):
        for scope, ws in active_writes:
            if _write_sets_conflict(cand_write_scope, cand.spec["writes"], scope, ws):
                return "writes"
    parts = [*(mapped_parts or []), cand_part if cand_part is not None else (None, None, 0.0)]
    new_committed = _committed_with_charge(
        [*active_mem_items, cand.item_on(worker)], parts, cfg.mem_pending_factor,
    )
    if new_committed > avail_room_gib:
        if w_count > 0:
            return "mem"
        cur_committed = _committed_with_charge(
            active_mem_items, mapped_parts or [], cfg.mem_pending_factor,
        )
        if (avail_room_gib - cur_committed) < 1.0:
            return "mem"
    if cand.est_on(worker).cores > cpu_avail and w_count > 0:
        return "cpu"
    return None


def _fits_beside(
    cand: CandidateShard,
    held: CandidateShard,
    *,
    cpu_avail: float,
    avail_room_gib: float,
    active_mem_items: list[tuple[float, ...]],
    running_pools: dict[str, int],
    worker_running_count: int,
    worker_exclusive: int,
    cfg: QueueConfig,
    worker: str | None = None,
    mapped_parts: list[tuple[str | None, float | None, float]] | None = None,
    cand_part: tuple[str | None, float | None, float] | None = None,
    held_part: tuple[str | None, float | None, float] | None = None,
) -> bool:
    """Whether `held` would still find its CPU, memory and pools on this worker (`worker`, by which
    both are estimated) with `cand` running there (`worker_running_count` / `worker_exclusive`: the
    worker's running shards and exclusive units)."""
    pools_after = dict(running_pools)
    for name, need in (cand.spec.get("pools") or {}).items():
        pools_after[name] = pools_after.get(name, 0) + need
    both_committed = _committed_with_charge(
        [
            *active_mem_items,
            cand.item_on(worker),
            held.item_on(worker),
        ],
        [*(mapped_parts or []), cand_part if cand_part is not None else (None, None, 0.0),
         held_part if held_part is not None else (None, None, 0.0)],
        cfg.mem_pending_factor,
    )
    return (
        cand.est_on(worker).cores + held.est_on(worker).cores <= cpu_avail
        and both_committed <= avail_room_gib
        and _pool_conflict(
            held.spec.get("pools") or {},
            pools_after,
            cfg,
            host_running_count=worker_running_count + 1,
            host_exclusive=worker_exclusive + (cand.spec.get("pools") or {}).get("exclusive", 0),
        )
        is None
    )


def _shadow_time(
    held: CandidateShard,
    running: list[RunningShardView],
    now: float,
    *,
    cpu_avail_raw: float,
    avail_room_gib: float,
    cfg: QueueConfig,
    worker: str | None = None,
    held_part: tuple[str | None, float | None, float] | None = None,
    held_write_scope: WriteScope,
) -> float:
    """EASY shadow time: how long until enough running shards have ended for `held` to start on
    `worker` (its estimate there), using unclamped CPU/memory deficits and the same statistical
    commitment model as admission."""
    if not running:
        return 30.0
    pending = sorted(running, key=lambda r: r.remaining_s(now))
    held_writes = held.spec.get("writes") or []
    held_mapped = held_part if held_part is not None else (None, None, 0.0)
    cpu, room, t = cpu_avail_raw, avail_room_gib, 0.0
    for i, r in enumerate(pending):
        rem_items = [p.mem_item for p in pending[i:]]
        parts = [(p.checkout, p.mapped_gib, p.mapped_resident_gib) for p in pending[i:]]
        need_committed = _committed_with_charge(
            [*rem_items, held.item_on(worker)], [*parts, held_mapped], cfg.mem_pending_factor,
        )
        if (
            held.est_on(worker).cores <= cpu
            and need_committed <= room
            and not any(
                held_writes and _write_sets_conflict(held_write_scope, held_writes, p.write_scope(), p.writes)
                for p in pending[i:]
            )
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


@dataclass
class _WorkerState:
    name: str | None
    accepts: frozenset[str]
    accepts_any: bool
    allow_exclusive: bool
    is_local: bool
    cpu_budget: float
    cpu_avail_raw: float
    cpu_avail: float
    avail_room_gib: float
    active_mem_items: list[tuple[float, ...]]
    running: list[RunningShardView]
    running_count: int
    backpressure: str | None
    max_starts: int
    mapped_parts: list[tuple[str | None, float | None, float]] = field(default_factory=list)
    exclusive_running: int = 0  # exclusive pool units running here, incl. starts this tick
    draining: bool = False  # may run the waiting lead exclusive shard: drains for it
    starts: int = 0
    host_trees: bool = False
    checkouts: bool = False
    capabilities: frozenset[str] = frozenset()

    @property
    def host(self) -> str:
        """Its name in a job's placement."""
        return LOCAL_HOST if self.is_local else str(self.name)

    def admits_when_empty(self, cand: CandidateShard, cfg: QueueConfig) -> bool:
        """Whether this host admits `cand` once its running shards have ended: its memory fits the
        room then, or the room is at least the 1 GiB on which admission admits any need on an
        empty host (`_check_admission`)."""
        room = self.avail_room_gib + sum(r.mem_gib for r in self.running)
        if room >= 1.0:
            return True
        part = candidate_mapped(cand, worker=self.name, is_local=self.is_local, host_trees=self.host_trees)
        return _committed_with_charge([cand.item_on(self.name)], [part], cfg.mem_pending_factor) <= room

    def eligible(self, cand: CandidateShard) -> bool:
        return self.ineligible_reason(cand, cand.target) is None

    def ineligible_reason(self, cand: CandidateShard, target: str | None) -> str | None:
        """Why `cand`, to start on `target` (None: anywhere), may not start here whatever the
        load, None when it may (the reasons `PlanResult.host_waits` counts)."""
        # Even a bound job cannot start a host-tree shard on an old worker
        # that cannot enforce the file limit.
        if cand.in_tree and not self.is_local and not self.host_trees:
            return "no-host-trees"
        if cand.in_tree and not self.is_local and self.host in cand.tree_unusable:
            return "tree-unusable"
        if self.is_local and cand.home_wait is not None:
            return cand.home_wait
        if cand.needs_checkout and not self.is_local and not self.checkouts:
            return "no-checkouts"
        if not cand.requires <= self.capabilities:  # one set inclusion
            return "needs:" + ",".join(sorted(cand.requires - self.capabilities))
        if (cand.spec.get("pools") or {}).get("exclusive", 0) > 0 and not self.allow_exclusive:
            return "no-exclusive"
        if target is not None:
            return None if self.host == target else "bound-to-other-host"
        if cand.pin is not None and self.host != cand.pin:
            return "pinned-to-other-host"
        return self.placement_reason(cand)

    def placement_reason(self, cand: CandidateShard) -> str | None:
        """Why `cand`, not placed yet, may not be placed here, None when it may: the local host
        takes any shard; a remote worker takes none that runs only at home (`home_reasons`), one
        of a job with builds only into its host trees, one of a job that names no build only if it
        accepts its kind (it runs in the shared workspace)."""
        if self.is_local or self.accepts_any:
            return None
        if cand.home is not None:
            return "home-only"
        if cand.in_tree:
            return None if self.host_trees else "no-host-trees"
        return None if str(cand.spec.get("kind") or "task") in self.accepts else "kind-not-accepted"


@dataclass(frozen=True)
class _WorkEnd:
    """One predicted end in a host's memory walk. `freed_gib` is the measured memory a running
    shard returns to the host's room; work placed earlier in the pass has not used host memory yet.
    Nonnegative freed memory keeps the room monotone for the binary search in `_memory_s`."""
    at_s: float
    mem_item: tuple[float, ...]
    part: tuple[str | None, float | None, float]
    freed_gib: float = 0.0

    def __post_init__(self) -> None:
        if not self.freed_gib >= 0.0:
            raise ValueError("freed_gib must be nonnegative")


def _memory_s(
    w: _WorkerState | WorkerView,
    c: CandidateShard,
    *,
    work: list[_WorkEnd],
    timeline: list[tuple[int, float, float]],
    cfg: QueueConfig,
) -> float:
    """The first predicted end at which admission accepts `c` on `w` for memory, or 0 if it does
    now. Core drain supplies the CPU term separately; the memory check is admission's own.

    Removing ended work cannot increase either commitment side or its mapped charge, and frees
    room, so admission is monotone over the timeline. Binary search makes O(log W) admission
    checks instead of O(W); each check still aggregates at most W items. The end-time groups and
    their room are cached per host and work version, so the search does not scan to find them."""
    part = candidate_mapped(c, worker=w.name, is_local=w.is_local, host_trees=w.host_trees)
    write_scope = c.write_scope(LOCAL_HOST if w.is_local else str(w.name))
    low, high, first = 0, len(timeline) - 1, math.inf
    while low <= high:
        mid = (low + high) // 2
        i, t, room = timeline[mid]
        active = work[i:]
        why = _check_admission(
            c,
            cpu_avail=math.inf,
            avail_room_gib=room,
            active_mem_items=[o.mem_item for o in active],
            active_writes=[],
            cand_write_scope=write_scope,
            running_pools={},
            total_running_count=len(active),
            worker_running_count=len(active),
            cfg=cfg,
            worker=w.name,
            mapped_parts=[o.part for o in active],
            cand_part=part,
        )
        if why is None:
            first, high = t, mid - 1
        else:
            low = mid + 1
    return first


def _exclusive_units(running: list[RunningShardView]) -> int:
    return sum(r.pools.get("exclusive", 0) for r in running)


def _secs(s: float) -> float | None:
    """Seconds as the plan reports them: rounded, None for never (infinity)."""
    return None if math.isinf(s) else round(s, 1)


def _critical_path(shards: list[CandidateShard], worker: str | None) -> tuple[float, float]:
    """A job's predicted duration on `worker` from now and its work there in core-seconds, over its
    shards not started yet (`shards`, a ready shard's own candidate among them): the longest chain
    of `after` among them by each one's estimate there (`est_on`), and the sum of its expected
    seconds x cores. A dependency that is not among them (done, or running) adds nothing."""
    by_id = {c.shard_id: c for c in shards}
    finish: dict[str, float] = {}
    core_s = 0.0
    for c in _dag_order(shards):
        e = c.est_on(worker)
        core_s += e.expected_s * e.cores
        finish[c.shard_id] = e.expected_s + max(
            (finish[d] for d in c.spec.get("after") or [] if d in by_id), default=0.0)
    return max(finish.values(), default=0.0), core_s


def _dag_order(shards: list[CandidateShard]) -> list[CandidateShard]:
    """`shards` with each after its dependencies among them (the manifest's `after` is acyclic)."""
    by_id = {c.shard_id: c for c in shards}
    order: list[CandidateShard] = []
    seen: set[str] = set()
    for root in shards:
        stack = [(root, False)]
        while stack:
            c, expanded = stack.pop()
            if c.shard_id in seen:
                continue
            if expanded:
                seen.add(c.shard_id)
                order.append(c)
                continue
            stack.append((c, True))
            stack.extend((by_id[d], False) for d in c.spec.get("after") or [] if d in by_id and d not in seen)
    return order


def _worker_headroom_score(ws: _WorkerState, cand: CandidateShard, cfg: QueueConfig) -> tuple[float, float, int]:
    """Higher score = better host to place `cand` (balances proportional CPU & RAM slack)."""
    cpu_after = max(0.0, ws.cpu_avail - cand.est_on(ws.name).cores)
    cpu_ratio = cpu_after / max(1.0, ws.cpu_budget)
    part = candidate_mapped(cand, worker=ws.name, is_local=ws.is_local, host_trees=ws.host_trees)
    new_comm = _committed_with_charge(
        [*ws.active_mem_items, cand.item_on(ws.name)],
        [*ws.mapped_parts, part],
        cfg.mem_pending_factor,
    )
    mem_after = max(0.0, ws.avail_room_gib - new_comm)
    mem_ratio = mem_after / max(1.0, ws.avail_room_gib)
    # On exact ties, slightly prefer remote workers so the local host keeps headroom for builds & agents.
    return (round(min(cpu_ratio, mem_ratio), 6), round(cpu_ratio + mem_ratio, 6), 0 if ws.is_local else 1)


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
    workers: list[WorkerView] | None = None,
    estimate: Callable[[CandidateShard, str | None], PlanEstimate] | None = None,
    capabilities: frozenset[str] = frozenset(),
    host_builds: Callable[[str, str, str], tuple[str, float] | None] | None = None,
    fetch_from: Callable[[str, str, str], tuple[str, float | None] | None] | None = None,
    local_name: str | None = None,
) -> PlanResult:
    """Pure 4-stage scheduling planner returning shards to start and per-shard wait reasons.
    `queue_mem_room_gib`: memory left under the kernel's limit for the queue's shards, if any.
    `workers`: optional per-worker capacity views (local + remote `queue worker`s); when omitted,
    plans against the single local host described by the scalar arguments.
    `estimate`: a candidate's estimate on a worker (by name), the queue's predictor's
    (`Predictor.plan_estimate`), asked at its first use for that pair; when omitted, the default's
    from `history` (`default_plan_estimate`), one for every worker. `history` also gives the
    measured peak a started shard's kill cap is set from (containment, not planning).
    `capabilities`: the local host's, when `workers` is omitted (else each view's own).
    `local_name`: the dispatcher host's name, which a job's pin (`manifest["pin"]`) may name.
    `host_builds`: where a job's build outputs are, `(job id, build shard id, host)` -> `("done",
    0.0)`, `("running", its remaining seconds)`, `("pending", None)` (asked for there, not started:
    its predicted duration there after its own builds), `("failed", None)` (it failed there: never)
    or None (not there); given, a second host may build them (`ready_s`), each shard is placed on
    its own and `PlanResult.host_builds` names the builds a placement needs on a host. None: build
    outputs cannot reach a second host, so a job with builds is placed as one unit.
    `fetch_from` (with `host_builds`; archive transfer, docs/queue.md): for a build whose outputs
    host h lacks, `(job id, build shard id, h)` -> `(source host, seconds until its archive is
    packed: 0.0 packed, the remaining time of a pack running, None not started)` when another host
    may ship them, else None. A missing build then comes by archive when that is done sooner than
    building it there, by the pack's and the fetch's own estimates on their hosts (`PlanResult.fetch`;
    a pack the job has no row for is asked once, `PlanResult.packs`)."""
    worker_states: list[_WorkerState] = []
    if workers is None:
        cpu_budget = max(1.0, cfg.target_cpu * cores_effective - max(0.0, outside_busy_cores))
        if cfg.cpu_limit_cores is not None and cfg.cpu_limit_cores > 0:
            cpu_budget = min(cpu_budget, float(cfg.cpu_limit_cores))
        cpu_used = sum(r.counted_cores for r in running)
        cpu_avail_raw = cpu_budget - cpu_used
        host_avail = mem_headroom_gib - cfg.mem_reserve_gib
        avail_room = (
            min(host_avail, queue_mem_room_gib - cfg.mem_cgroup_reserve_gib)
            if queue_mem_room_gib is not None
            else host_avail
        )
        worker_states.append(
            _WorkerState(
                name=None,
                accepts=frozenset(),
                accepts_any=True,
                allow_exclusive=True,
                is_local=True,
                cpu_budget=cpu_budget,
                cpu_avail_raw=cpu_avail_raw,
                cpu_avail=max(0.0, cpu_avail_raw),
                avail_room_gib=avail_room,
                active_mem_items=[r.mem_item for r in running],
                mapped_parts=[(r.checkout, r.mapped_gib, r.mapped_resident_gib) for r in running],
                running=list(running),
                running_count=len(running),
                backpressure=None,
                max_starts=cfg.start_limit(queue_mem_room_gib),
                exclusive_running=_exclusive_units(running),
                capabilities=frozenset(capabilities),
            )
        )
        primary = worker_states[0]
    else:
        for w in workers:
            c_avail_raw = float(w.cpu_budget) - float(w.cpu_used)
            worker_states.append(
                _WorkerState(
                    name=w.name,
                    accepts=frozenset(w.accepts),
                    accepts_any=False,
                    allow_exclusive=bool(w.allow_exclusive),
                    is_local=bool(w.is_local),
                    cpu_budget=max(1.0, float(w.cpu_budget)),
                    cpu_avail_raw=c_avail_raw,
                    cpu_avail=max(0.0, c_avail_raw),
                    avail_room_gib=float(w.avail_room_gib),
                    active_mem_items=[r.mem_item for r in w.running],
                    mapped_parts=[(r.checkout, r.mapped_gib, r.mapped_resident_gib) for r in w.running],
                    running=list(w.running),
                    running_count=len(w.running),
                    backpressure=w.backpressure,
                    max_starts=w.max_starts if w.max_starts is not None else cfg.start_limit(),
                    exclusive_running=_exclusive_units(w.running),
                    host_trees=bool(w.host_trees),
                    checkouts=bool(w.checkouts),
                    capabilities=frozenset(w.capabilities),
                )
            )
        primary = next((w for w in worker_states if w.is_local), worker_states[0] if worker_states else None)

    if primary is not None:
        committed, typ_pend, tail_pend = host_commitment(
            primary.active_mem_items, primary.mapped_parts, cfg.mem_pending_factor,
        )
        mem_room_raw = primary.avail_room_gib - committed
        p_cpu_budget = primary.cpu_budget
        p_cpu_used = primary.cpu_budget - primary.cpu_avail_raw
    else:
        typ_pend = tail_pend = mem_room_raw = p_cpu_budget = p_cpu_used = 0.0

    res = PlanResult(
        cpu_budget=round(p_cpu_budget, 2),
        cpu_used=round(p_cpu_used, 2),
        mem_room_gib=round(max(0.0, mem_room_raw), 2),
        mem_room_raw_gib=round(mem_room_raw, 2),
        committed_typ_gib=round(typ_pend, 2),
        committed_tail_gib=round(tail_pend, 2),
    )

    jobs_by_id = {job["id"]: job for job in jobs}

    def _pin(job: dict[str, Any]) -> str | None:
        """The host the job is pinned to as a placement name (`LOCAL_HOST` for the dispatcher's)."""
        host = (job["manifest"].get("pin") or {}).get("host")
        return None if host is None else LOCAL_HOST if host == local_name else str(host)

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
        spec_by_id = shard_specs(job)
        cancel_shards = set(job.get("cancel_shards") or [])
        in_tree = not no_build_job(job["manifest"]["shards"])
        # Without a way to bring build outputs to a second host, a job with builds is one unit:
        # all its shards run on its host, which binds it at its first start (`jobs.host`).
        job_host = job.get("host") if in_tree and host_builds is None else None
        home = home_reasons(job)
        for sh in job["shards"]:
            sid = sh["shard_id"]
            if sid in cancel_shards or sid not in spec_by_id or sh["state"] != "ready":
                continue
            spec = planning_spec(spec_by_id[sid], str(job["manifest"].get("workspace") or ""))
            ready_at = float(sh.get("ready_at") or job["created_at"])
            if job.get("approval") == "pending" and (
                    job.get("busy_admission") == "admitted" or (spec.get("pools") or {}).get("exclusive", 0) > 0):
                # An architect decides: on exclusive shards, and on every shard of a job admitted
                # only because it asked for high while the queue was busy.
                res.blocked_reasons[(job["id"], sh["shard_id"])] = "approval"
                continue
            est = default_plan_estimate(history, spec) if estimate is None else PlanEstimate(0.0, 0.0, None, 0.0, 0.0)
            candidates.append(
                CandidateShard(
                    job_id=job["id"],
                    shard_id=sh["shard_id"],
                    who=job["who"],
                    team=job.get("team", "default"),
                    prio=effective_prio(job),
                    spec=spec,
                    ready_at=ready_at,
                    bound_gib=est.bound_gib,
                    typical_gib=est.typical_gib,
                    peak_gib=history.mem_peak_gib(spec["key_exact"], spec["key_family"])[0],
                    mean_gib=est.mean_gib,
                    need_cores=est.cores,
                    expected_s=est.expected_s,
                    est=est if estimate is None else None,
                    # An instance row runs its build on the host it names.
                    target=instance_host(sid) if spec.get("instance_of") else job_host,
                    home=home.get(sid),
                    home_wait=writes_home_wait(job, spec_by_id, sid),
                    needs_checkout=needs_checkout(job, spec_by_id, sid),
                    in_tree=in_tree,
                    requires=frozenset(spec.get("requires") or ()),
                    pin=_pin(job),
                    tree_unusable=frozenset(job.get("tree_unusable") or ()),
                )
            )

    ready_cands = list(candidates)
    # Each candidate's reason per host from its last admission check (`_pick_worker`), for the log.
    host_why: dict[tuple[str, str], dict[str, str]] = {}
    if not candidates:
        res.host_waits = _host_waits_summary(ready_cands, worker_states, res, {}, host_why, lambda w, c: True)
        return res
    if estimate is not None:
        for c in candidates:
            c.estimator = functools.partial(estimate, c)
    by_job: dict[str, list[CandidateShard]] = {}
    for c in candidates:
        by_job.setdefault(c.job_id, []).append(c)

    # Exclusive drain: an approved exclusive shard runs only on an empty host, so while one waits
    # nothing of its own class or a lower one starts on a host that may run it (`draining`);
    # otherwise a busy host never empties and the shard waits forever. Such shards still start on
    # other workers, and a strictly higher class starts anywhere. Without a host that may run the
    # lead no worker drains, else the drain would never end.
    drain_lead: CandidateShard | None = None
    lead_builds: frozenset[str] = frozenset()  # the instance rows of the builds the lead needs
    excl = [c for c in candidates if (c.spec.get("pools") or {}).get("exclusive", 0) > 0]
    if excl:
        drain_lead = min(excl, key=lambda c: (PRIO_RANK[c.prio], c.ready_at))
        lead_specs = shard_specs(jobs_by_id[drain_lead.job_id])
        before = builds_before(lead_specs, drain_lead.shard_id)
        lead_builds = frozenset(sid for sid, sp in lead_specs.items() if sp.get("instance_of") in before)
        for w in worker_states:
            w.draining = w.allow_exclusive and w.eligible(drain_lead)
        res.draining = [w.name for w in worker_states if w.draining]

    def _usable(w: _WorkerState, c: CandidateShard) -> bool:
        """Whether `c` may start on `w`: eligible there, and `w` is not draining for an exclusive
        shard of `c`'s class or a higher one."""
        if not w.eligible(c):
            return False
        return not (
            w.draining
            and drain_lead is not None
            and c is not drain_lead
            and not (c.job_id == drain_lead.job_id and c.shard_id in lead_builds)  # the lead waits for them
            and PRIO_RANK[c.prio] >= PRIO_RANK[drain_lead.prio]
        )

    def _host_reason(c: CandidateShard) -> str | None:
        """Why no host may run `c` whatever the load, None when one may: its pinned host offline
        (`pinned:<host>`) or not taking it (`pinned:<host>:<its reason there>`), else the
        capabilities no online host has (`needs_reason`)."""
        if c.pin is not None:
            pinned = next((w for w in worker_states if w.host == c.pin), None)
            name = str(jobs_by_id[c.job_id]["manifest"]["pin"]["host"])
            if pinned is None:
                return f"pinned:{name}"
            why = pinned.ineligible_reason(c, c.target)
            return None if why is None else f"pinned:{name}:{why}"
        return needs_reason(c.requires, (w.capabilities for w in worker_states))

    def _no_host_reason(c: CandidateShard) -> str:
        """Why no host is eligible for `c` (`_host_reason`), else no worker."""
        return _host_reason(c) or "no-worker"

    if any(w.draining for w in worker_states):
        kept: list[CandidateShard] = []
        for c in candidates:
            if any(_usable(w, c) for w in worker_states):
                kept.append(c)
            else:
                res.blocked_reasons[(c.job_id, c.shard_id)] = _host_reason(c) or "drain-for-exclusive"
        candidates = kept

    # Stage 1: Job-cap & class draining (global)
    pool_cands, stage1_blocked = _stage1_jobcap_filter(candidates, running, cfg)
    res.blocked_reasons.update(stage1_blocked)

    # Track mutable global resources as we commit starts in this tick
    active_writes = [(r.write_scope(), r.writes) for r in running if r.writes]
    running_pools: dict[str, int] = {}
    for r in running:
        for pk, pv in r.pools.items():
            running_pools[pk] = running_pools.get(pk, 0) + pv
    running_jobs = {r.job_id for r in running}
    running_count = len(running)
    totals = accounts.totals(now)
    provisional: dict[str, float] = {}

    def _fair_order(c: CandidateShard) -> tuple[Any, ...]:
        """Stage 3's order: lower usage/weight ratio first, then priority, then ready_at."""
        return (
            accounts.fair_key(team=c.team, prio=c.prio, who=c.who, cfg=cfg, totals=totals, provisional=provisional),
            PRIO_RANK[c.prio],
            c.ready_at,
        )

    def _writes_wait(cand: CandidateShard, host: str | None) -> float:
        """How long writers in `cand`'s landing tree on `host` hold its start, by their predicted
        remaining time. Writers in another job's tree, or in the shared workspace when `cand` writes
        in a host tree, do not delay it."""
        writes = cand.spec.get("writes") or []
        scope = cand.write_scope(host)
        return max(
            (r.remaining_s(now) for r in running
             if writes and r.writes and _write_sets_conflict(scope, writes, r.write_scope(), r.writes)),
            default=0.0,
        )

    # Placement (docs/queue.md, "Placement"): each tick, in stage 3's order, every ready shard that
    # may start (it passed stage 1) and is not bound chooses the host where it would finish first,
    # and may start this tick only there, by the admission rules. On host h it would start at
    #   start = max(drain(h), ready(h), memory(h)),
    #   drain(h) = (core-seconds ahead of it on h) / cores(h),
    # the work ahead being h's running shards for their predicted remaining time, the not-started
    # work of the jobs bound to h, and the shards placed on h earlier in this pass (all jobs, in
    # this order); ready(h) is the time until the build outputs it needs are on h (`_ready_s`), and
    # memory(h) is the first predicted end at which admission's memory check admits it (`_memory_s`).
    # It finishes at start + its predicted duration there; the least finish wins, an exact tie
    # the host with more free cores (then the dispatcher's host). Nothing of it is kept: an
    # unstarted shard is placed again next tick, a started one never moves.
    # Admission's own facts bound the start from below: a shard waits until no running shard writes
    # what it writes in the same landing tree (`_writes_wait`); a host under backpressure (CPU
    # throttling, memory reclaim, swapping, preemption) admits nothing before the first predicted end of its
    # running shards, never while nothing of the queue runs there (the pressure comes from
    # outside); one running an exclusive shard, nothing before its running shards have ended; one
    # draining for an exclusive shard ahead of it, nothing before that shard has run there too. A
    # host that would not admit it even when empty is never chosen.
    # Without `host_builds` a job with builds is one unit (its target is its host once bound):
    # placed as a whole by the same rule, its duration there the longer of its critical path
    # (`_critical_path`) and its work over the host's cores; its work holds that host from then.
    ahead: dict[str, float] = {}  # per host: the core-seconds ahead (above)
    memory_ends: dict[str, list[_WorkEnd]] = {}  # running and earlier placements, by predicted end
    # Per host and work version: (start index, logical time, room) for each distinct end, then empty.
    memory_timelines: dict[str, list[tuple[int, float, float]]] = {}
    targets: dict[tuple[str, str], dict[str, Any]] = {}  # the placement of each candidate placed
    unit_targets: dict[str, dict[str, Any]] = {}  # the placement of each job placed as one unit
    shard_cands: dict[tuple[str, str], CandidateShard] = {(c.job_id, c.shard_id): c for c in candidates}
    not_started: dict[str, list[CandidateShard]] = {}
    in_flight: dict[tuple[str, str, str], float] = {}  # builds requested in this pass, by when done
    packs_in_flight: dict[tuple[str, str, str], float] = {}  # packs asked in this pass, by when done
    home_waiting: dict[str, float] = {}  # per job: its waiting work that runs only home (`_home_waiting`)
    before_memo: dict[tuple[str, str], frozenset[str]] = {}  # (`_builds_before`)
    job_facts: dict[str, tuple[dict[str, dict[str, Any]], dict[str, str], frozenset[str]]] = {}

    def _facts(job_id: str) -> tuple[dict[str, dict[str, Any]], dict[str, str], frozenset[str]]:
        """The job's shard specs by id, its `home_reasons` and its build shards, once per plan."""
        got = job_facts.get(job_id)
        if got is None:
            job = jobs_by_id[job_id]
            specs = shard_specs(job)
            got = job_facts[job_id] = (specs, home_reasons(job),
                                       frozenset(sid for sid, s in specs.items() if s.get("kind") == "build"))
        return got

    def _shard_cand(job_id: str, sid: str, spec: dict[str, Any] | None = None) -> CandidateShard:
        """Shard `sid` of the job (of spec `spec`, by default its own) as a candidate, for its
        estimates: a ready shard's own, any other made once, so that each asks its estimate on a
        host once."""
        got = shard_cands.get((job_id, sid))
        if got is None:
            job = jobs_by_id[job_id]
            specs, home, _ = _facts(job_id)
            spec = planning_spec(specs[sid] if spec is None else spec, str(job["manifest"].get("workspace") or ""))
            got = shard_cands[(job_id, sid)] = CandidateShard(
                job_id=job_id, shard_id=sid, who=job["who"], team=job.get("team", "default"),
                prio=effective_prio(job), spec=spec, ready_at=0.0, bound_gib=0.0, need_cores=0.0,
                expected_s=0.0, est=default_plan_estimate(history, spec) if estimate is None else None,
                home=home.get(sid), home_wait=writes_home_wait(job, specs, sid),
                needs_checkout=needs_checkout(job, specs, sid), in_tree=not no_build_job(job["manifest"]["shards"]),
                requires=frozenset(spec.get("requires") or ()),
                pin=_pin(job), tree_unusable=frozenset(job.get("tree_unusable") or ()))
            if estimate is not None:
                got.estimator = functools.partial(estimate, got)
        return got

    def _not_started(job_id: str) -> list[CandidateShard]:
        """The job's shards not started yet (pending or ready, not cancelled) as candidates."""
        got = not_started.get(job_id)
        if got is None:
            job = jobs_by_id[job_id]
            specs = _facts(job_id)[0]
            cancel_shards = set(job.get("cancel_shards") or [])
            got = not_started[job_id] = [
                _shard_cand(job_id, sh["shard_id"]) for sh in job["shards"]
                if sh["shard_id"] not in cancel_shards and sh["shard_id"] in specs
                and sh["state"] in ("pending", "ready")]
        return got

    def _duration(shards: list[CandidateShard], w: _WorkerState) -> tuple[float, float]:
        """A unit's predicted duration on `w` over its shards not started yet, and its work there in
        core-seconds: at least its critical path, and at least its work spread over all the host's
        cores (the two lower bounds of a schedule's length); never ending (infinity) on a host that
        does not admit one of its shards even when empty."""
        path_s, core_s = _critical_path(shards, w.name)
        if not all(w.admits_when_empty(o, cfg) for o in shards):
            return math.inf, core_s
        return max(path_s, core_s / w.cpu_budget), core_s

    def _memory_work(w: _WorkerState) -> list[_WorkEnd]:
        """The work ahead on `w` for placement's memory walk, initialized from what runs there and
        extended by each placement on it earlier in this pass."""
        got = memory_ends.get(w.host)
        if got is None:
            got = memory_ends[w.host] = sorted(
                (_WorkEnd(r.remaining_s(now), r.mem_item,
                          (r.checkout, r.mapped_gib, r.mapped_resident_gib), r.mem_gib)
                 for r in w.running),
                key=lambda e: e.at_s,
            )
        return got

    def _memory_timeline(w: _WorkerState) -> list[tuple[int, float, float]]:
        """The distinct ends of this work version and the room at each, computed once per host."""
        got = memory_timelines.get(w.host)
        if got is not None:
            return got
        work = _memory_work(w)
        got = []
        room, i, at = w.avail_room_gib, 0, 0.0
        while i < len(work):
            got.append((i, at, room))
            at = work[i].at_s
            while i < len(work) and work[i].at_s == at:
                room += work[i].freed_gib
                i += 1
        got.append((len(work), at, room))
        memory_timelines[w.host] = got
        return got

    def _memory_wait(w: _WorkerState, c: CandidateShard) -> float:
        return _memory_s(w, c, work=_memory_work(w), timeline=_memory_timeline(w), cfg=cfg)

    def _record_end(w: _WorkerState, c: CandidateShard, start_s: float, run_s: float) -> None:
        """Record one chosen placement once, for the candidates placed after it. A unit uses its
        first ready shard's memory item, as it does for its placement estimate."""
        end_s = start_s + run_s
        if math.isinf(end_s):
            return
        work = _memory_work(w)
        work.append(_WorkEnd(
            end_s, c.item_on(w.name),
            candidate_mapped(c, worker=w.name, is_local=w.is_local, host_trees=w.host_trees),
        ))
        work.sort(key=lambda e: e.at_s)
        memory_timelines.pop(w.host, None)

    def _ahead(w: _WorkerState) -> float:
        got = ahead.get(w.host)
        if got is None:
            got = sum(r.counted_cores * r.remaining_s(now) for r in w.running)
            if host_builds is None:  # the not-started work of the jobs bound here
                for job in jobs:
                    if (job.get("host") == w.host and job["state"] in ("queued", "running")
                            and not job.get("cancel_requested") and not no_build_job(job["manifest"]["shards"])):
                        shards = _not_started(job["id"])
                        if shards:
                            got += _duration(shards, w)[1]
            elif w.is_local:  # the work that runs only here and waits for its `after` (`_home_waiting`)
                got += sum(_home_waiting(job["id"], w) for job in jobs)
            ahead[w.host] = got
        return got

    def _home_waiting(job_id: str, w: _WorkerState) -> float:
        """The core-seconds of the job's shards that run only on the local host `w`
        (`home_reasons`) and wait for their `after` (`pending`): work bound there, as a bound
        job's is. A shard does not count its own job's (they wait for it, or for its builds)."""
        got = home_waiting.get(job_id)
        if got is None:
            job = jobs_by_id[job_id]
            home = _facts(job_id)[1]
            got = 0.0
            if job["state"] in ("queued", "running") and not job.get("cancel_requested") and home:
                cancel_shards = set(job.get("cancel_shards") or [])
                pending = [_shard_cand(job_id, sh["shard_id"]) for sh in job["shards"]
                           if sh["state"] == "pending" and sh["shard_id"] in home and sh["shard_id"] not in cancel_shards]
                got = _duration(pending, w)[1] if pending else 0.0
            home_waiting[job_id] = got
        return got

    def _drain_s(w: _WorkerState, c: CandidateShard) -> float:
        """The work ahead of `c` on `w` over its cores (`_ahead`), less its own job's waiting there."""
        own = _home_waiting(c.job_id, w) if host_builds is not None and w.is_local else 0.0
        return max(0.0, _ahead(w) - own) / w.cpu_budget

    def _floor_s(w: _WorkerState, c: CandidateShard) -> float:
        """The earliest start admission allows `c` on `w` (above)."""
        not_before = _writes_wait(c, w.host)
        ends = [r.remaining_s(now) for r in w.running]
        if w.backpressure is not None:
            not_before = max(not_before, min(ends, default=math.inf))
        if w.exclusive_running > 0:
            return max(not_before, max(ends, default=0.0))
        if not _usable(w, c):  # draining for an exclusive shard ahead of `c`
            assert drain_lead is not None
            return max(not_before, max(ends, default=0.0) + drain_lead.est_on(w.name).expected_s)
        return not_before

    def _builds_before(job_id: str, sid: str) -> frozenset[str]:
        """The builds shard `sid` comes after, directly or through other shards of any kind: the
        outputs it needs (a task after a task after a build needs that build's outputs too)."""
        got = before_memo.get((job_id, sid))
        if got is None:
            specs, _, builds = _facts(job_id)
            acc: set[str] = set()
            for d in specs[sid].get("after") or []:
                if d in specs:
                    acc |= _builds_before(job_id, d) | ({d} if d in builds else set())
            got = before_memo[(job_id, sid)] = frozenset(acc)
        return got

    def _ready_s(c: CandidateShard, w: _WorkerState) -> tuple[float, dict[str, tuple[float, str | None]]]:
        """When the outputs of the builds `c` needs (`_builds_before`) are on `w`, and each build
        `w` lacks and is not building with its own finish time: 0 for those it has, the remaining
        time of one it runs, never for one that failed there, else its predicted duration there
        after the builds before it there (a second host builds them), or, sooner, after them and
        its archive's pack, its fetch there (`_fetch_s`). Each missing one maps to its finish and
        the host it is fetched from (None: built there). Without `host_builds` the plan places a
        job with builds as one unit: 0."""
        if host_builds is None:
            return 0.0, {}
        need = sorted(_builds_before(c.job_id, c.shard_id), key=lambda b: (len(_builds_before(c.job_id, b)), b))
        done_at: dict[str, float] = {}
        missing: dict[str, tuple[float, str | None]] = {}
        for b in need:  # each after the builds before it
            o = _shard_cand(c.job_id, b)
            state = host_builds(c.job_id, b, w.host)
            got = None if state is None else state[0]
            if got == "done":
                done_at[b] = 0.0
            elif got == "running" and state is not None and state[1] is not None:
                done_at[b] = max(0.0, float(state[1]))
            elif got == "failed":
                done_at[b] = math.inf
            elif (c.job_id, b, w.host) in in_flight:
                done_at[b] = in_flight[(c.job_id, b, w.host)]
            else:  # not there: built after its own builds there (asked for already, or now)
                before = max((done_at[d] for d in _builds_before(c.job_id, b)), default=0.0)
                done_at[b] = o.est_on(w.name).expected_s + before
                src = None
                if got is None:
                    fetched = _fetch_s(c.job_id, b, w.host)
                    if fetched is not None and max(before, fetched[1]) + fetched[2] < done_at[b]:
                        src = fetched[0]
                        done_at[b] = max(before, fetched[1]) + fetched[2]
                    missing[b] = (done_at[b], src)
        return max(done_at.values(), default=0.0), missing

    def _archive_s(job_id: str, b: str, host: str, src: str) -> float | None:
        """The predicted duration of the row that packs build `b`'s outputs on `src` (`host` is
        `src`) or fetches them from there to `host`, on its host: its own estimate there, from its
        history (`queue-archive:pack`, `queue-archive:unpack`), `PACK_FIRST_S` or `FETCH_FIRST_S`
        before its first run (`archive_row_spec`). None without the identity of the sources `b`
        was built from on `src`."""
        specs = _facts(job_id)[0]
        sid = pack_id(b, src) if host == src else instance_id(b, host)
        spec = specs.get(sid)
        if spec is None or spec.get("archive") is None:
            row = next((r for r in jobs_by_id[job_id].get("build_hosts") or []
                        if r["build_id"] == b and r["host"] == src), None)
            if row is None or not row.get("source"):
                return None
            spec = archive_row_spec(specs, b, host, src, str(jobs_by_id[job_id]["manifest"].get("workspace") or ""),
                                    str(row["source"]))
        return _shard_cand(job_id, sid, spec).est_on(host).expected_s

    def _fetch_s(job_id: str, b: str, host: str) -> tuple[str, float, float] | None:
        """The host build `b`'s outputs may be fetched from to `host`, when their archive is
        packed (0 packed, a running pack's remaining time, else the pack's estimate, `_archive_s`)
        and the fetch's estimate on `host`; None when none may."""
        if fetch_from is None:
            return None
        got = fetch_from(job_id, b, host)
        if got is None:
            return None
        src, packed_in = got
        if packed_in is None:
            packed_in = packs_in_flight.get((job_id, b, src))
            if packed_in is None:
                packed_in = _archive_s(job_id, b, src, src)
        fetch_s = _archive_s(job_id, b, host, src)
        if packed_in is None or fetch_s is None:
            return None
        return src, max(0.0, float(packed_in)), fetch_s

    def _best(hosts: list[_WorkerState], finish: dict[str, float]) -> _WorkerState:
        return min(hosts, key=lambda w: (finish[w.host], -w.cpu_avail, not w.is_local))

    def _ask(c: CandidateShard, host: str, missing: dict[str, tuple[float, str | None]]) -> None:
        """Ask for the builds `c` needs on `host` that are not there and not asked for: each once
        per (job, build, host) in this pass, which the placements after it see in flight; one
        fetched from a host whose archive is neither packed, packing nor asked for (no row
        `B#pack@S`) asks that pack once."""
        for b, (done_at, src) in missing.items():
            in_flight[(c.job_id, b, host)] = done_at
            res.host_builds.append((c.job_id, b, host))
            if src is None:
                continue
            res.fetch[(c.job_id, b, host)] = src
            pk = (c.job_id, b, src)
            if (pk not in packs_in_flight and fetch_from is not None and fetch_from(c.job_id, b, host) == (src, None)
                    and not any(sh["shard_id"] == pack_id(b, src) for sh in jobs_by_id[c.job_id]["shards"])):
                pack_s = _archive_s(c.job_id, b, src, src)
                assert pack_s is not None  # `_fetch_s` chose this source with it
                packs_in_flight[pk] = pack_s
                res.packs.append(pk)

    unplaceable: set[tuple[str, str]] = set()
    for c in sorted(pool_cands, key=_fair_order):
        key = (c.job_id, c.shard_id)
        if key in targets:
            continue
        if c.target is not None:
            # Bound to its host (an instance row): its work holds that host from here in this
            # order, and it waits there for the builds it needs (an instance's builds before it).
            bound = next((w for w in worker_states if w.host == c.target), None)
            if host_builds is not None and bound is not None and bound.ineligible_reason(c, c.target) is None:
                e = c.est_on(bound.name)
                ahead[bound.host] = _ahead(bound) + e.cores * e.expected_s
                ready_s, missing = _ready_s(c, bound)
                _ask(c, bound.host, missing)
                if math.isinf(ready_s):
                    res.build_failed.append(key)
                    res.blocked_reasons[key] = "host-build-failed"
                    unplaceable.add(key)
                elif ready_s > 0:
                    targets[key] = {"host": bound.host, "ready_s": _secs(ready_s)}
                    c.placed = targets[key]
            continue
        if c.in_tree and host_builds is None:  # a job with builds, placed as one unit
            shards = _not_started(c.job_id)
            hosts = [w for w in worker_states if all(w.ineligible_reason(o, None) is None for o in shards)]
            if not hosts:
                unplaceable.update((o.job_id, o.shard_id) for o in by_job[c.job_id])
                continue
            pred: dict[str, tuple[float, float, float]] = {}
            for w in hosts:
                run_s, core_s = _duration(shards, w)
                pred[w.host] = (max(_ahead(w) / w.cpu_budget, _floor_s(w, c), _memory_wait(w, c)),
                                run_s, core_s)
            best = _best(hosts, {h: v[0] + v[1] for h, v in pred.items()})
            start_s, run_s, core_s = pred[best.host]
            ahead[best.host] = _ahead(best) + core_s
            _record_end(best, c, start_s, run_s)
            placed = {"host": best.host, "wait_s": _secs(start_s), "run_s": _secs(run_s),
                      "finish_s": {h: _secs(v[0] + v[1]) for h, v in pred.items()}}
            unit_targets[c.job_id] = placed
            for o in by_job[c.job_id]:
                o.target = best.host
                targets[(o.job_id, o.shard_id)] = placed
            continue
        hosts = [w for w in worker_states if w.ineligible_reason(c, None) is None]
        if not hosts:
            unplaceable.add(key)
            continue
        options: dict[str, tuple[float, float, float, dict[str, float]]] = {}
        for w in hosts:
            run_s = c.est_on(w.name).expected_s if w.admits_when_empty(c, cfg) else math.inf
            ready_s, missing = _ready_s(c, w)
            options[w.host] = (
                max(_drain_s(w, c), ready_s, _floor_s(w, c), _memory_wait(w, c)),
                run_s, ready_s, missing,
            )
        if all(math.isinf(v[2]) for v in options.values()):
            res.build_failed.append(key)
            res.blocked_reasons[key] = "host-build-failed"
            unplaceable.add(key)
            continue
        best = _best(hosts, {h: v[0] + v[1] for h, v in options.items()})
        start_s, run_s, ready_s, missing = options[best.host]
        e = c.est_on(best.name)
        ahead[best.host] = _ahead(best) + e.cores * e.expected_s
        _record_end(best, c, start_s, run_s)
        _ask(c, best.host, missing)
        c.target = best.host
        c.placed = targets[key] = {
            "host": best.host, "start_s": _secs(start_s), "run_s": _secs(run_s),
            **({"ready_s": _secs(ready_s)} if ready_s > 0 else {}),
            "finish_s": {h: _secs(v[0] + v[1]) for h, v in options.items()}}
    res.placed = targets
    # A shard placed on a host its build outputs have not reached waits there for them.
    for c in pool_cands:
        if c.placed is not None and "ready_s" in c.placed:  # None: never (it failed there)
            res.blocked_reasons[(c.job_id, c.shard_id)] = "host-build"
            unplaceable.add((c.job_id, c.shard_id))
    if unplaceable:
        # No host may run it (or, for a unit, all of its shards): when no online host has every
        # capability it requires, it waits for one (`needs_reason`).
        for c in pool_cands:
            if (c.job_id, c.shard_id) in unplaceable and (c.job_id, c.shard_id) not in res.blocked_reasons:
                res.blocked_reasons[(c.job_id, c.shard_id)] = _no_host_reason(c)
        pool_cands = [c for c in pool_cands if (c.job_id, c.shard_id) not in unplaceable]

    def _pick_worker(
        cand: CandidateShard,
        *,
        held_cand: CandidateShard | None = None,
        held_shadow: float = 0.0,
    ) -> tuple[_WorkerState | None, str | None]:
        """Choose the best usable worker that can admit `cand`, or return `(None, block_why)`."""
        noted = host_why[(cand.job_id, cand.shard_id)] = {}  # this check's reasons per host
        cand_pools = cand.spec.get("pools") or {}
        pool_why = _pool_conflict(cand_pools, running_pools, cfg)
        if pool_why:
            return None, pool_why
        # Per-host exclusive conflicts rank with the pools: before writes, and before each host's
        # backpressure, pacing and holds.
        elig = [w for w in worker_states if _usable(w, cand)]
        excl_whys = [
            _pool_conflict(
                cand_pools,
                running_pools,
                cfg,
                host_running_count=w.running_count,
                host_exclusive=w.exclusive_running,
            )
            for w in elig
        ]
        if elig and all(excl_whys):
            return None, excl_whys[0]
        if cand.spec.get("writes"):
            cand_scope = cand.write_scope()
            for scope, ws in active_writes:
                if _write_sets_conflict(cand_scope, cand.spec["writes"], scope, ws):
                    return None, "writes"
        if not elig:
            return None, _no_host_reason(cand)

        admitting: list[_WorkerState] = []
        reasons: list[str] = []

        def refuse(w: _WorkerState, why: str) -> None:
            reasons.append(why)
            noted[w.host] = why

        for w, excl_why in zip(elig, excl_whys):
            if excl_why:
                refuse(w, excl_why)
                continue
            if w.backpressure is not None:
                refuse(w, w.backpressure)
                continue
            if w.max_starts > 0 and w.starts >= w.max_starts:
                refuse(w, "pace")
                continue
            # Priority-scoped EASY backfill check only applies on workers also eligible for `held_cand`.
            if (
                held_cand is not None
                and (cand.job_id, cand.shard_id) != (held_cand.job_id, held_cand.shard_id)
                and PRIO_RANK[cand.prio] >= PRIO_RANK[held_cand.prio]
                and _usable(w, held_cand)
                and cand.est_on(w.name).expected_s > held_shadow
                and not _fits_beside(
                    cand,
                    held_cand,
                    cpu_avail=w.cpu_avail,
                    avail_room_gib=w.avail_room_gib,
                    active_mem_items=w.active_mem_items,
                    running_pools=running_pools,
                    worker_running_count=w.running_count,
                    worker_exclusive=w.exclusive_running,
                    cfg=cfg,
                    worker=w.name,
                    mapped_parts=w.mapped_parts,
                    cand_part=candidate_mapped(
                        cand, worker=w.name, is_local=w.is_local, host_trees=w.host_trees),
                    held_part=candidate_mapped(
                        held_cand, worker=w.name, is_local=w.is_local, host_trees=w.host_trees),
                )
            ):
                refuse(w, "aged-hold")
                continue
            why = _check_admission(
                cand,
                cpu_avail=w.cpu_avail,
                avail_room_gib=w.avail_room_gib,
                active_mem_items=w.active_mem_items,
                active_writes=active_writes,
                cand_write_scope=cand.write_scope(w.host),
                running_pools=running_pools,
                total_running_count=running_count,
                worker_running_count=w.running_count,
                worker_exclusive=w.exclusive_running,
                cfg=cfg,
                worker=w.name,
                mapped_parts=w.mapped_parts,
                cand_part=candidate_mapped(
                    cand, worker=w.name, is_local=w.is_local, host_trees=w.host_trees),
            )
            if why is None:
                admitting.append(w)
            else:
                refuse(w, why)

        if admitting:
            best = max(admitting, key=lambda w: _worker_headroom_score(w, cand, cfg))
            return best, None
        for pref in ("aged-hold", "mem", "cpu", "pace"):
            if pref in reasons:
                return None, pref
        return None, (reasons[0] if reasons else "no-worker")

    def _commit(c: CandidateShard, w: _WorkerState) -> None:
        nonlocal running_count
        c.place(w.name)
        c.worker = w.name
        c.tree = "host" if (not w.is_local and c.in_tree) else "home"
        res.starts.append(c)
        w.cpu_avail = max(0.0, w.cpu_avail - c.need_cores)
        w.active_mem_items.append(c.mem_item)
        w.mapped_parts.append(candidate_mapped(
            c, worker=w.name, is_local=w.is_local, host_trees=w.host_trees))
        w.running_count += 1
        w.exclusive_running += (c.spec.get("pools") or {}).get("exclusive", 0)
        w.starts += 1
        if c.spec.get("writes"):
            active_writes.append((c.write_scope(w.host), c.spec["writes"]))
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

    def _shadow_time_multi(holder: CandidateShard) -> float:
        elig = [w for w in worker_states if _usable(w, holder)]
        if not elig:
            return max(30.0, _writes_wait(holder, holder.target))
        return min(
            max(
                _writes_wait(holder, w.host),
                _shadow_time(
                    holder,
                    w.running,
                    now,
                    cpu_avail_raw=w.cpu_avail_raw,
                    avail_room_gib=w.avail_room_gib,
                    cfg=cfg,
                    worker=w.name,
                    held_part=candidate_mapped(
                        holder, worker=w.name, is_local=w.is_local, host_trees=w.host_trees),
                    held_write_scope=holder.write_scope(w.host),
                ),
            )
            for w in elig
        )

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
        w_old, why = _pick_worker(oldest)
        if w_old is not None and (accounts.aged_dispatches % max(1, cfg.aging_every) == 0 or len(running) == 0):
            _commit(oldest, w_old)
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
                if holder is oldest:
                    h_why = why
                else:
                    _, h_why = _pick_worker(holder)
                if h_why in ("cpu", "mem", "writes"):
                    res.aged_hold_for = (holder.job_id, holder.shard_id)
                    held = holder
                    shadow_time = _shadow_time_multi(holder)
                    res.shadow_s = round(shadow_time, 1)
                    break

    # Stage 3 & 4: Fair-share picking + priority-scoped EASY backfill + start pacing + wait attribution
    remaining = list(pool_cands)
    while remaining:
        # Re-rank by fair-share deficit (lower usage/weight ratio first, then priority, then ready_at)
        remaining.sort(key=_fair_order)
        picked: tuple[CandidateShard, _WorkerState] | None = None
        for c in remaining:
            if _at_job_cap(running_jobs, cfg) and c.job_id not in running_jobs:
                res.blocked_reasons[(c.job_id, c.shard_id)] = "jobcap"
                host_why.pop((c.job_id, c.shard_id), None)
                continue
            # A write conflict with an aged hold blocks same-or-lower priority in that landing tree.
            if (
                held is not None
                and (c.job_id, c.shard_id) != res.aged_hold_for
                and PRIO_RANK[c.prio] >= PRIO_RANK[held.prio]
            ):
                held_writes = held.spec.get("writes") or []
                if held_writes and _write_sets_conflict(
                    c.write_scope(), c.spec.get("writes") or [], held.write_scope(), held_writes,
                ):
                    res.blocked_reasons[(c.job_id, c.shard_id)] = "aged-hold-writes"
                    host_why.pop((c.job_id, c.shard_id), None)
                    continue
            chosen, why = _pick_worker(c, held_cand=held, held_shadow=shadow_time)
            if chosen is not None:
                res.blocked_reasons.pop((c.job_id, c.shard_id), None)
                picked = (c, chosen)
                break
            if why == "pace":
                res.blocked_reasons.setdefault((c.job_id, c.shard_id), "pace")
            else:
                res.blocked_reasons[(c.job_id, c.shard_id)] = why or "no-worker"

        if picked is None:
            break
        _commit(picked[0], picked[1])
        remaining = [c for c in remaining if (c.job_id, c.shard_id) != (picked[0].job_id, picked[0].shard_id)]

    for c in res.starts:
        if c.job_id in unit_targets:
            res.placements.setdefault(c.job_id, unit_targets[c.job_id])
    res.host_waits = _host_waits_summary(ready_cands, worker_states, res, targets, host_why, _usable)
    return res


def _host_waits_summary(
    cands: list[CandidateShard],
    worker_states: list[_WorkerState],
    res: PlanResult,
    targets: dict[tuple[str, str], dict[str, Any]],
    host_why: dict[tuple[str, str], dict[str, str]],
    usable: Callable[[_WorkerState, CandidateShard], bool],
) -> dict[str, Any]:
    """`PlanResult.host_waits`, for the log only: over the plan's ready candidates (not held, not
    waiting for approval), each as `[count, estimated cores]`: the plan's `PlanEstimate.cores`
    on the relevant host where it has one, else the declared cores. `ready` counts all of them,
    `untargeted` those without a host to start on this tick (not bound and not placed); and per
    host (`LOCAL_HOST` or a worker's name), `eligible` those it could take (bound to it, or not
    bound and allowed here whatever the load), `target` those bound or placed onto it, `started`
    those planned to start there, and `why` every other one by the reason it did not start there:
    why it could not run there whatever the load (`ineligible_reason`), else `target-other-host`
    when it was placed onto another host this tick, else this host's last admission check of it (`_pick_worker`), else
    `drain-for-exclusive`, else its wait reason."""
    def add(into: dict[str, Any], key: str, cores: float) -> None:
        n, sum_cores = into.get(key, (0, 0.0))
        into[key] = [n + 1, sum_cores + cores]

    def planned_cores(c: CandidateShard, worker: str | None) -> float:
        """The estimate the plan already holds on `worker`; never ask for a new one for the log."""
        est = c.est if c.estimator is None else c._on.get(worker)
        return est.cores if est is not None else float(c.spec.get("cores") or 0.0)

    started = {(c.job_id, c.shard_id): c.worker for c in res.starts}
    totals: dict[str, Any] = {"ready": [0, 0.0], "untargeted": [0, 0.0]}
    hosts: dict[str, dict[str, Any]] = {}
    for c in cands:
        key = (c.job_id, c.shard_id)
        cores = planned_cores(c, c.worker or c.target)
        add(totals, "ready", cores)
        if c.target is None:
            add(totals, "untargeted", cores)
        for w in worker_states:
            cores = planned_cores(c, w.name)
            entry = hosts.setdefault(w.host, {"why": {}})
            # A shard placed this tick is not bound: the placement pass weighed it where it may run.
            weighed = targets.get(key)
            why = w.ineligible_reason(c, None if weighed is not None else c.target)
            if why is None and weighed is not None and weighed["host"] != w.host:
                why = "target-other-host"
            if why is None or why == "target-other-host":
                add(entry, "eligible", cores)
            if why is None:
                if c.target == w.host:
                    add(entry, "target", cores)
                if key in started and started[key] == w.name:
                    add(entry, "started", cores)
                    continue
                why = (host_why.get(key, {}).get(w.host)
                       or (None if usable(w, c) else "drain-for-exclusive")
                       or res.blocked_reasons.get(key) or "no-worker")
            add(entry["why"], why, cores)

    def rounded(counts: dict[str, Any]) -> dict[str, Any]:
        return {k: [v[0], round(v[1], 2)] for k, v in sorted(counts.items())}

    return {
        **rounded(totals),
        "hosts": {h: {**rounded({k: v for k, v in e.items() if k != "why"}), "why": rounded(e["why"])}
                  for h, e in sorted(hosts.items())},
    }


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
